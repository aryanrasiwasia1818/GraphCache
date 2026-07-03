// Package shard implements one shard of the graph: a single writer
// (the leader) in front of the shard's storage engine, plus N follower
// cache tiers that receive the leader's changes asynchronously.
//
// This is TAO's replication model in miniature:
//
//   - All writes for a shard go through its leader. The leader applies
//     the write to the backing store, updates its own cache
//     (write-through), stamps the write with a monotonically increasing
//     shard version, and fans the change out to followers.
//   - Followers apply changes to their local caches asynchronously — so
//     a follower can serve slightly stale data (eventual consistency).
//     Each follower publishes the last version it applied; the routing
//     layer compares that against a session's write watermark to give
//     clients read-your-writes semantics (see package cluster).
//   - An optional artificial replication delay makes the consistency
//     window observable in demos and benchmarks instead of being
//     microseconds wide on a single machine.
package shard

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"graphcache/internal/cache"
	"graphcache/internal/model"
	"graphcache/internal/storage"
)

const replicationBuffer = 8192 // events buffered per follower before writes backpressure

// eventOp enumerates replicated mutations.
type eventOp uint8

const (
	evObjectPut eventOp = iota + 1
	evObjectDelete
	evAssocPut
	evAssocDelete
)

// event is one replicated change, stamped with the shard version.
type event struct {
	version uint64
	op      eventOp
	obj     model.Object
	objID   model.ObjectID
	assoc   model.Assoc
	id1     model.ObjectID
	atype   model.AssocType
	id2     model.ObjectID
	arrived time.Time
}

// Replica is a readable copy of the shard: its cache tier plus the
// bookkeeping the router needs (applied version, in-flight reads).
type Replica struct {
	Name     string
	IsLeader bool
	tier     *cache.Tier
	applied  atomic.Uint64
	inflight atomic.Int64
}

// Tier exposes the replica's cache for reads.
func (r *Replica) Tier() *cache.Tier { return r.tier }

// Applied returns the newest shard version this replica has applied.
func (r *Replica) Applied() uint64 { return r.applied.Load() }

// Inflight returns the current number of reads being served.
func (r *Replica) Inflight() int64 { return r.inflight.Load() }

// Acquire/Release bracket one read for least-busy routing.
func (r *Replica) Acquire() { r.inflight.Add(1) }
func (r *Replica) Release() { r.inflight.Add(-1) }

// Shard is one leader plus its followers over a single storage engine.
type Shard struct {
	id      int
	engine  storage.Engine
	leader  *Replica
	follows []*Replica
	chans   []chan event
	delay   time.Duration

	// keyLocks serialize writes per row (object id / association list),
	// so independent writes overlap in the engine while writes to the
	// same key stay strictly ordered. The engine round-trip — the slow
	// part — happens under the key lock only, never under mu.
	keyLocks [64]sync.Mutex

	mu      sync.Mutex // orders commits: version assignment == fan-out order
	version uint64
	closed  bool
	wg      sync.WaitGroup
}

// Config for one shard.
type Config struct {
	ID               int
	Engine           storage.Engine
	Followers        int
	CacheConfig      cache.Config
	ReplicationDelay time.Duration // artificial lag before followers apply
}

// New builds the shard and starts follower apply loops.
func New(cfg Config) *Shard {
	s := &Shard{
		id:     cfg.ID,
		engine: cfg.Engine,
		delay:  cfg.ReplicationDelay,
		leader: &Replica{
			Name:     fmt.Sprintf("shard%d/leader", cfg.ID),
			IsLeader: true,
			tier:     cache.New(cfg.Engine, cfg.CacheConfig),
		},
	}
	for i := 0; i < cfg.Followers; i++ {
		f := &Replica{
			Name: fmt.Sprintf("shard%d/follower%d", cfg.ID, i),
			tier: cache.New(cfg.Engine, cfg.CacheConfig),
		}
		ch := make(chan event, replicationBuffer)
		s.follows = append(s.follows, f)
		s.chans = append(s.chans, ch)
		s.wg.Add(1)
		go s.applyLoop(f, ch)
	}
	return s
}

// applyLoop consumes the replication stream for one follower. Events are
// applied in order; the artificial delay shifts application time, not
// ordering, exactly like a laggy but FIFO replication channel.
func (s *Shard) applyLoop(f *Replica, ch chan event) {
	defer s.wg.Done()
	for ev := range ch {
		if s.delay > 0 {
			if wait := time.Until(ev.arrived.Add(s.delay)); wait > 0 {
				time.Sleep(wait)
			}
		}
		switch ev.op {
		case evObjectPut:
			f.tier.ApplyObjectPut(ev.obj)
		case evObjectDelete:
			f.tier.ApplyObjectDelete(ev.objID)
		case evAssocPut:
			f.tier.ApplyAssocPut(ev.assoc)
		case evAssocDelete:
			f.tier.ApplyAssocDelete(ev.id1, ev.atype, ev.id2)
		}
		f.applied.Store(ev.version)
	}
}

// ID returns the shard's index within the cluster.
func (s *Shard) ID() int { return s.id }

// Leader returns the leader replica (always fully up to date).
func (s *Shard) Leader() *Replica { return s.leader }

// Followers returns the follower replicas.
func (s *Shard) Followers() []*Replica { return s.follows }

// Replicas returns leader + followers.
func (s *Shard) Replicas() []*Replica {
	out := make([]*Replica, 0, len(s.follows)+1)
	out = append(out, s.follows...)
	return append(out, s.leader)
}

// Version returns the newest committed write version.
func (s *Shard) Version() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.version
}

// MaxLag reports the widest follower staleness, in versions.
func (s *Shard) MaxLag() uint64 {
	head := s.Version()
	var lag uint64
	for _, f := range s.follows {
		if d := head - f.Applied(); d > lag {
			lag = d
		}
	}
	return lag
}

// commit runs one write. Structure:
//
//  1. Take the row's key lock: writes to the same key are strictly
//     ordered, writes to different keys proceed in parallel.
//  2. Perform the engine write (the slow, possibly-networked part)
//     WITHOUT holding the shard-wide lock.
//  3. Briefly take the shard lock to assign the next version, apply to
//     the leader cache, and fan out to followers — so cache state and
//     the replication stream see commits in exactly version order.
func (s *Shard) commit(lockKey uint64, engineWrite func() error, cacheApply func(), ev event) (uint64, error) {
	kl := &s.keyLocks[lockKey&uint64(len(s.keyLocks)-1)]
	kl.Lock()
	defer kl.Unlock()

	// Fast-fail without paying for an engine write after shutdown.
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return 0, model.ErrShardClosed
	}

	if err := engineWrite(); err != nil {
		return 0, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, model.ErrShardClosed
	}
	s.version++
	ev.version = s.version
	ev.arrived = time.Now()
	cacheApply()
	s.leader.applied.Store(s.version)
	for _, ch := range s.chans {
		ch <- ev // blocks when a follower is saturated: backpressure, not loss
	}
	return s.version, nil
}

// lockKeyFor mixes an id into a key-lock slot.
func lockKeyFor(id model.ObjectID, at model.AssocType) uint64 {
	h := uint64(id) * 0x9e3779b97f4a7c15
	for i := 0; i < len(at); i++ {
		h = (h ^ uint64(at[i])) * 0x100000001b3
	}
	return h
}

// ObjectPut writes an object through leader + store, returning the shard
// version of the write.
func (s *Shard) ObjectPut(obj model.Object) (uint64, error) {
	return s.commit(lockKeyFor(obj.ID, ""),
		func() error { return s.engine.ObjectPut(obj) },
		func() { s.leader.tier.ApplyObjectPut(obj) },
		event{op: evObjectPut, obj: obj})
}

// ObjectDelete removes an object.
func (s *Shard) ObjectDelete(id model.ObjectID) (uint64, error) {
	return s.commit(lockKeyFor(id, ""),
		func() error { return s.engine.ObjectDelete(id) },
		func() { s.leader.tier.ApplyObjectDelete(id) },
		event{op: evObjectDelete, objID: id})
}

// AssocPut writes one edge.
func (s *Shard) AssocPut(a model.Assoc) (uint64, error) {
	return s.commit(lockKeyFor(a.ID1, a.Type),
		func() error { return s.engine.AssocPut(a) },
		func() { s.leader.tier.ApplyAssocPut(a) },
		event{op: evAssocPut, assoc: a})
}

// AssocDelete removes one edge; existed=false means nothing changed (and
// no version was consumed).
func (s *Shard) AssocDelete(id1 model.ObjectID, at model.AssocType, id2 model.ObjectID) (version uint64, existed bool, err error) {
	version, err = s.commit(lockKeyFor(id1, at),
		func() error {
			ok, derr := s.engine.AssocDelete(id1, at, id2)
			if derr != nil {
				return derr
			}
			if !ok {
				return errNoop
			}
			return nil
		},
		func() { s.leader.tier.ApplyAssocDelete(id1, at, id2) },
		event{op: evAssocDelete, id1: id1, atype: at, id2: id2})
	if err == errNoop {
		return s.Version(), false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return version, true, nil
}

var errNoop = fmt.Errorf("shard: write was a no-op")

// Close stops replication and closes the engine.
func (s *Shard) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	for _, ch := range s.chans {
		close(ch)
	}
	s.mu.Unlock()
	s.wg.Wait()
	return s.engine.Close()
}
