package cluster

import "sync"

// Session gives one client read-your-writes semantics on top of an
// eventually consistent replica set — the exact trick TAO and many
// Meta services use instead of paying for synchronous replication.
//
// Every acknowledged write records (shard, version) in the session.
// On a read, the router only considers replicas whose applied version has
// caught up to the session's watermark for that shard; if no follower
// qualifies, the read falls back to the always-current leader. Clients
// without a session accept eventual consistency and get the fastest
// replica.
//
// A Session is cheap: a small map, no server-side coordination, safe for
// concurrent use.
type Session struct {
	mu    sync.Mutex
	marks map[int]uint64 // shard id -> minimum acceptable version
}

// NewSession returns an empty session.
func NewSession() *Session {
	return &Session{marks: make(map[int]uint64)}
}

// observe records that this session's write reached version v on shard.
func (s *Session) observe(shard int, v uint64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	if v > s.marks[shard] {
		s.marks[shard] = v
	}
	s.mu.Unlock()
}

// watermark returns the minimum version this session may read on shard.
func (s *Session) watermark(shard int) uint64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	v := s.marks[shard]
	s.mu.Unlock()
	return v
}
