// Package cluster assembles shards into one queryable graph store and
// implements the routing brain:
//
//   - Placement: objects and association lists shard by hashing id
//     (association lists live with their source object id1, so a range
//     query always touches exactly one shard).
//   - Writes: routed to the owning shard's leader. Association types
//     with an inverse (friend, like, ...) trigger a second write on
//     id2's shard — two independent shard writes, no distributed
//     transaction, exactly TAO's trade-off (brief asymmetry is possible
//     and repaired by the next write; readers tolerate it).
//   - Reads: routed to the least-busy replica of the owning shard whose
//     applied version satisfies the caller's session watermark
//     (read-your-writes); sessionless reads take the least-busy replica
//     outright. Followers are preferred so the leader keeps headroom
//     for writes.
package cluster

import (
	"fmt"
	"sync/atomic"
	"time"

	"graphcache/internal/cache"
	"graphcache/internal/model"
	"graphcache/internal/shard"
	"graphcache/internal/storage"
	"graphcache/internal/storage/latency"
)

// Config assembles a cluster.
type Config struct {
	// Shards is the number of shards (default 4).
	Shards int
	// FollowersPerShard is the follower cache count per shard (default 2).
	FollowersPerShard int
	// NewEngine builds the backing store for one shard. Required.
	NewEngine func(shardID int) (storage.Engine, error)
	// CacheConfig sizes each cache tier (leader and follower alike).
	CacheConfig cache.Config
	// ReplicationDelay artificially delays follower application, making
	// the eventual-consistency window visible. 0 = as fast as possible.
	ReplicationDelay time.Duration
	// DBLatency simulates the network round-trip to a real backing
	// database (e.g. ~1ms to a MySQL/Postgres primary). 0 = raw engine.
	DBLatency time.Duration
}

func (c Config) withDefaults() Config {
	if c.Shards <= 0 {
		c.Shards = 4
	}
	if c.FollowersPerShard < 0 {
		c.FollowersPerShard = 0
	} else if c.FollowersPerShard == 0 {
		c.FollowersPerShard = 2
	}
	return c
}

// Cluster is the top-level store: the only type callers need.
type Cluster struct {
	cfg     Config
	shards  []*shard.Shard
	engines []*latency.Engine
	nextID  atomic.Uint64

	followerReads atomic.Uint64
	leaderReads   atomic.Uint64
}

// New builds and starts a cluster.
func New(cfg Config) (*Cluster, error) {
	cfg = cfg.withDefaults()
	if cfg.NewEngine == nil {
		return nil, fmt.Errorf("cluster: Config.NewEngine is required")
	}
	c := &Cluster{cfg: cfg}
	var maxID model.ObjectID
	for i := 0; i < cfg.Shards; i++ {
		raw, err := cfg.NewEngine(i)
		if err != nil {
			c.Close()
			return nil, fmt.Errorf("cluster: engine for shard %d: %w", i, err)
		}
		eng := latency.Wrap(raw, cfg.DBLatency)
		id, err := eng.MaxObjectID()
		if err != nil {
			c.Close()
			return nil, err
		}
		if id > maxID {
			maxID = id
		}
		c.engines = append(c.engines, eng)
		c.shards = append(c.shards, shard.New(shard.Config{
			ID:               i,
			Engine:           eng,
			Followers:        cfg.FollowersPerShard,
			CacheConfig:      cfg.CacheConfig,
			ReplicationDelay: cfg.ReplicationDelay,
		}))
	}
	c.nextID.Store(uint64(maxID))
	return c, nil
}

// NewSession starts a read-your-writes session.
func (c *Cluster) NewSession() *Session { return NewSession() }

// NumShards returns the shard count.
func (c *Cluster) NumShards() int { return len(c.shards) }

// SetDBLatency changes the simulated backing-store latency at runtime
// (benchmarks seed with 0, then measure with a realistic value).
func (c *Cluster) SetDBLatency(d time.Duration) {
	for _, e := range c.engines {
		e.SetDelay(d)
	}
}

// shardFor places an id: splitmix64 finalizer then modulo. The finalizer
// shatters sequential ids across shards evenly.
func (c *Cluster) shardFor(id model.ObjectID) *shard.Shard {
	x := uint64(id)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return c.shards[x%uint64(len(c.shards))]
}

// pickReplica implements the routing policy: among replicas that satisfy
// the session watermark, take the least busy, preferring followers.
// The leader always satisfies any watermark, so a read never fails for
// consistency reasons — it just pays leader contention.
func (c *Cluster) pickReplica(sh *shard.Shard, sess *Session) *shard.Replica {
	need := sess.watermark(sh.ID())
	var best *shard.Replica
	var bestScore int64
	for _, r := range sh.Replicas() {
		if r.Applied() < need {
			continue // stale for this session
		}
		score := r.Inflight()
		if r.IsLeader {
			score++ // soft bias: keep read load on followers
		}
		if best == nil || score < bestScore {
			best, bestScore = r, score
		}
	}
	if best == nil {
		best = sh.Leader()
	}
	if best.IsLeader {
		c.leaderReads.Add(1)
	} else {
		c.followerReads.Add(1)
	}
	return best
}

// ---------------------------------------------------------------------------
// Object API
// ---------------------------------------------------------------------------

// ObjectAdd creates a new object of the given type and returns it.
func (c *Cluster) ObjectAdd(sess *Session, typ model.ObjectType, data map[string]string) (model.Object, error) {
	now := model.Now()
	obj := model.Object{
		ID:        model.ObjectID(c.nextID.Add(1)),
		Type:      typ,
		Data:      data,
		CreatedAt: now,
		UpdatedAt: now,
	}
	sh := c.shardFor(obj.ID)
	v, err := sh.ObjectPut(obj)
	if err != nil {
		return model.Object{}, err
	}
	sess.observe(sh.ID(), v)
	return obj, nil
}

// ObjectUpdate replaces an object's data.
func (c *Cluster) ObjectUpdate(sess *Session, id model.ObjectID, data map[string]string) (model.Object, error) {
	sh := c.shardFor(id)
	// Read through the leader so the update bases on the newest version.
	obj, ok, err := sh.Leader().Tier().ObjectGet(id)
	if err != nil {
		return model.Object{}, err
	}
	if !ok {
		return model.Object{}, model.ErrNotFound
	}
	obj.Data = data
	obj.UpdatedAt = model.Now()
	v, err := sh.ObjectPut(obj)
	if err != nil {
		return model.Object{}, err
	}
	sess.observe(sh.ID(), v)
	return obj, nil
}

// ObjectDelete removes an object.
func (c *Cluster) ObjectDelete(sess *Session, id model.ObjectID) error {
	sh := c.shardFor(id)
	v, err := sh.ObjectDelete(id)
	if err != nil {
		return err
	}
	sess.observe(sh.ID(), v)
	return nil
}

// ObjectGet reads an object honoring the session's consistency needs.
func (c *Cluster) ObjectGet(sess *Session, id model.ObjectID) (model.Object, bool, error) {
	sh := c.shardFor(id)
	r := c.pickReplica(sh, sess)
	r.Acquire()
	defer r.Release()
	return r.Tier().ObjectGet(id)
}

// ObjectGetStalest reads from the most-lagged follower, bypassing all
// consistency machinery. Demo/testing aid: makes eventual consistency
// observable on demand.
func (c *Cluster) ObjectGetStalest(id model.ObjectID) (model.Object, bool, error) {
	sh := c.shardFor(id)
	replicas := sh.Followers()
	if len(replicas) == 0 {
		return sh.Leader().Tier().ObjectGet(id)
	}
	stalest := replicas[0]
	for _, r := range replicas[1:] {
		if r.Applied() < stalest.Applied() {
			stalest = r
		}
	}
	return stalest.Tier().ObjectGet(id)
}

// ---------------------------------------------------------------------------
// Association API
// ---------------------------------------------------------------------------

// AssocAdd writes edge (id1 -type-> id2) at the given time (0 = now).
// If the type has an inverse, the mirror edge is written to id2's shard.
func (c *Cluster) AssocAdd(sess *Session, id1 model.ObjectID, at model.AssocType, id2 model.ObjectID, t int64, data map[string]string) error {
	if t == 0 {
		t = model.Now()
	}
	a := model.Assoc{ID1: id1, Type: at, ID2: id2, Time: t, Data: data}
	sh := c.shardFor(id1)
	v, err := sh.AssocPut(a)
	if err != nil {
		return err
	}
	sess.observe(sh.ID(), v)

	if inv, ok := model.Inverses[at]; ok && !(id1 == id2 && inv == at) {
		mirror := model.Assoc{ID1: id2, Type: inv, ID2: id1, Time: t, Data: data}
		sh2 := c.shardFor(id2)
		v2, err := sh2.AssocPut(mirror)
		if err != nil {
			// The primary edge committed; the pair is now asymmetric until
			// a retry. Deliberate TAO-style trade-off: no cross-shard
			// transactions on the hot write path.
			return fmt.Errorf("cluster: inverse write failed (primary committed): %w", err)
		}
		sess.observe(sh2.ID(), v2)
	}
	return nil
}

// AssocDelete removes an edge (and its inverse, if the type has one).
func (c *Cluster) AssocDelete(sess *Session, id1 model.ObjectID, at model.AssocType, id2 model.ObjectID) (bool, error) {
	sh := c.shardFor(id1)
	v, existed, err := sh.AssocDelete(id1, at, id2)
	if err != nil {
		return false, err
	}
	if existed {
		sess.observe(sh.ID(), v)
	}
	if inv, ok := model.Inverses[at]; ok && !(id1 == id2 && inv == at) {
		sh2 := c.shardFor(id2)
		v2, existed2, err := sh2.AssocDelete(id2, inv, id1)
		if err != nil {
			return existed, fmt.Errorf("cluster: inverse delete failed: %w", err)
		}
		if existed2 {
			sess.observe(sh2.ID(), v2)
		}
	}
	return existed, nil
}

// AssocGet fetches a single edge.
func (c *Cluster) AssocGet(sess *Session, id1 model.ObjectID, at model.AssocType, id2 model.ObjectID) (model.Assoc, bool, error) {
	sh := c.shardFor(id1)
	r := c.pickReplica(sh, sess)
	r.Acquire()
	defer r.Release()
	return r.Tier().AssocGet(id1, at, id2)
}

// AssocRange lists edges of (id1, at) newest-first.
func (c *Cluster) AssocRange(sess *Session, id1 model.ObjectID, at model.AssocType, offset, limit int) ([]model.Assoc, error) {
	sh := c.shardFor(id1)
	r := c.pickReplica(sh, sess)
	r.Acquire()
	defer r.Release()
	return r.Tier().AssocRange(id1, at, offset, limit)
}

// AssocTimeRange lists edges with Time in [tmin, tmax], newest-first.
func (c *Cluster) AssocTimeRange(sess *Session, id1 model.ObjectID, at model.AssocType, tmin, tmax int64, limit int) ([]model.Assoc, error) {
	sh := c.shardFor(id1)
	r := c.pickReplica(sh, sess)
	r.Acquire()
	defer r.Release()
	return r.Tier().AssocTimeRange(id1, at, tmin, tmax, limit)
}

// AssocCount returns the size of the association list (id1, at).
func (c *Cluster) AssocCount(sess *Session, id1 model.ObjectID, at model.AssocType) (int, error) {
	sh := c.shardFor(id1)
	r := c.pickReplica(sh, sess)
	r.Acquire()
	defer r.Release()
	return r.Tier().AssocCount(id1, at)
}

// ---------------------------------------------------------------------------
// Introspection
// ---------------------------------------------------------------------------

// Stats aggregates cluster-wide health and cache effectiveness.
type Stats struct {
	Shards        int            `json:"shards"`
	Followers     int            `json:"followers_per_shard"`
	Cache         cache.Snapshot `json:"cache"`
	DBReads       uint64         `json:"db_reads"`
	DBWrites      uint64         `json:"db_writes"`
	FollowerReads uint64         `json:"follower_reads"`
	LeaderReads   uint64         `json:"leader_reads"`
	MaxLag        uint64         `json:"max_replication_lag_versions"`
	Version       uint64         `json:"total_writes_committed"`
}

// Stats sums per-tier snapshots and engine counters.
func (c *Cluster) Stats() Stats {
	st := Stats{Shards: len(c.shards), Followers: c.cfg.FollowersPerShard}
	for i, sh := range c.shards {
		for _, r := range sh.Replicas() {
			st.Cache = st.Cache.Add(r.Tier().Snapshot())
		}
		reads, writes := c.engines[i].Stats()
		st.DBReads += reads
		st.DBWrites += writes
		if lag := sh.MaxLag(); lag > st.MaxLag {
			st.MaxLag = lag
		}
		st.Version += sh.Version()
	}
	st.FollowerReads = c.followerReads.Load()
	st.LeaderReads = c.leaderReads.Load()
	return st
}

// Close shuts down every shard.
func (c *Cluster) Close() error {
	var first error
	for _, sh := range c.shards {
		if err := sh.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}
