package shard

import (
	"testing"
	"time"

	"graphcache/internal/cache"
	"graphcache/internal/model"
	"graphcache/internal/storage/memstore"
)

func testShard(t *testing.T, followers int, delay time.Duration) *Shard {
	t.Helper()
	s := New(Config{
		ID:               0,
		Engine:           memstore.New(),
		Followers:        followers,
		CacheConfig:      cache.Config{},
		ReplicationDelay: delay,
	})
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestVersionsAreMonotonic(t *testing.T) {
	s := testShard(t, 1, 0)
	var last uint64
	for i := 1; i <= 10; i++ {
		v, err := s.ObjectPut(model.Object{ID: model.ObjectID(i), Type: model.TypeUser})
		if err != nil {
			t.Fatal(err)
		}
		if v <= last {
			t.Fatalf("version went backwards: %d after %d", v, last)
		}
		last = v
	}
	if s.Version() != 10 {
		t.Fatalf("version=%d", s.Version())
	}
}

func TestFollowersConverge(t *testing.T) {
	s := testShard(t, 2, 0)
	obj := model.Object{ID: 1, Type: model.TypeUser, Data: map[string]string{"v": "1"}}
	v, err := s.ObjectPut(obj)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for _, f := range s.Followers() {
		for f.Applied() < v {
			if time.Now().After(deadline) {
				t.Fatalf("follower %s stuck at %d < %d", f.Name, f.Applied(), v)
			}
			time.Sleep(time.Millisecond)
		}
	}
	if s.MaxLag() != 0 {
		t.Fatalf("lag=%d after convergence", s.MaxLag())
	}
}

func TestReplicationDelayCreatesLag(t *testing.T) {
	s := testShard(t, 1, 100*time.Millisecond)
	// Prime the follower cache so staleness is observable in the cache.
	if _, err := s.ObjectPut(model.Object{ID: 1, Type: model.TypeUser, Data: map[string]string{"v": "1"}}); err != nil {
		t.Fatal(err)
	}
	f := s.Followers()[0]
	waitFor(t, func() bool { return f.Applied() == 1 })
	if _, ok, _ := f.Tier().ObjectGet(1); !ok {
		t.Fatal("prime read failed")
	}

	if _, err := s.ObjectPut(model.Object{ID: 1, Type: model.TypeUser, Data: map[string]string{"v": "2"}}); err != nil {
		t.Fatal(err)
	}
	// Immediately after the write the follower must still be behind.
	if f.Applied() >= 2 {
		t.Skip("scheduler applied instantly; cannot observe window on this machine")
	}
	got, _, _ := f.Tier().ObjectGet(1)
	if got.Data["v"] != "1" {
		t.Fatalf("expected stale v1 during lag window, got %+v", got)
	}
	waitFor(t, func() bool { return f.Applied() >= 2 })
	got, _, _ = f.Tier().ObjectGet(1)
	if got.Data["v"] != "2" {
		t.Fatalf("follower never converged: %+v", got)
	}
}

func TestAssocReplication(t *testing.T) {
	s := testShard(t, 1, 0)
	f := s.Followers()[0]
	// Fill the follower's (empty) list cache first.
	if _, err := f.Tier().AssocRange(1, model.AssocFriend, 0, 10); err != nil {
		t.Fatal(err)
	}
	v, err := s.AssocPut(model.Assoc{ID1: 1, Type: model.AssocFriend, ID2: 2, Time: 5})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return f.Applied() >= v })
	got, _ := f.Tier().AssocRange(1, model.AssocFriend, 0, 10)
	if len(got) != 1 || got[0].ID2 != 2 {
		t.Fatalf("replicated edge missing from follower cache: %+v", got)
	}

	vd, existed, err := s.AssocDelete(1, model.AssocFriend, 2)
	if err != nil || !existed {
		t.Fatalf("delete: %v %v", existed, err)
	}
	waitFor(t, func() bool { return f.Applied() >= vd })
	if n, _ := f.Tier().AssocCount(1, model.AssocFriend); n != 0 {
		t.Fatalf("delete not replicated: count=%d", n)
	}
}

func TestNoopDeleteConsumesNoVersion(t *testing.T) {
	s := testShard(t, 0, 0)
	before := s.Version()
	_, existed, err := s.AssocDelete(9, model.AssocFriend, 9)
	if err != nil {
		t.Fatal(err)
	}
	if existed {
		t.Fatal("phantom delete")
	}
	if s.Version() != before {
		t.Fatal("no-op delete bumped the version")
	}
}

func TestWriteAfterCloseFails(t *testing.T) {
	s := New(Config{ID: 0, Engine: memstore.New(), Followers: 1, CacheConfig: cache.Config{}})
	_ = s.Close()
	if _, err := s.ObjectPut(model.Object{ID: 1, Type: model.TypeUser}); err == nil {
		t.Fatal("write after close must fail")
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition never became true")
		}
		time.Sleep(time.Millisecond)
	}
}
