package cluster

import (
	"testing"
	"time"

	"graphcache/internal/cache"
	"graphcache/internal/model"
	"graphcache/internal/storage"
	"graphcache/internal/storage/memstore"
)

func testCluster(t *testing.T, cfg Config) *Cluster {
	t.Helper()
	if cfg.NewEngine == nil {
		cfg.NewEngine = func(int) (storage.Engine, error) { return memstore.New(), nil }
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestObjectLifecycle(t *testing.T) {
	c := testCluster(t, Config{Shards: 4})
	sess := c.NewSession()
	obj, err := c.ObjectAdd(sess, model.TypeUser, map[string]string{"name": "grace"})
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := c.ObjectGet(sess, obj.ID)
	if err != nil || !ok || got.Data["name"] != "grace" {
		t.Fatalf("get: %v %v %+v", ok, err, got)
	}
	if _, err := c.ObjectUpdate(sess, obj.ID, map[string]string{"name": "hopper"}); err != nil {
		t.Fatal(err)
	}
	got, _, _ = c.ObjectGet(sess, obj.ID)
	if got.Data["name"] != "hopper" {
		t.Fatalf("update lost: %+v", got)
	}
	if err := c.ObjectDelete(sess, obj.ID); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := c.ObjectGet(sess, obj.ID); ok {
		t.Fatal("session read must observe own delete")
	}
}

func TestIDsSpreadAcrossShards(t *testing.T) {
	c := testCluster(t, Config{Shards: 8})
	counts := make(map[int]int)
	for i := 0; i < 4000; i++ {
		obj, err := c.ObjectAdd(nil, model.TypeUser, nil)
		if err != nil {
			t.Fatal(err)
		}
		counts[c.shardFor(obj.ID).ID()]++
	}
	for id, n := range counts {
		if n < 300 || n > 700 { // fair-ish split of 4000 over 8
			t.Fatalf("shard %d got %d of 4000 — placement skewed", id, n)
		}
	}
}

func TestInverseAssocWritten(t *testing.T) {
	c := testCluster(t, Config{Shards: 4})
	sess := c.NewSession()
	u1, _ := c.ObjectAdd(sess, model.TypeUser, nil)
	post, _ := c.ObjectAdd(sess, model.TypePost, nil)
	if err := c.AssocAdd(sess, u1.ID, model.AssocLike, post.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	// Forward edge.
	if _, ok, _ := c.AssocGet(sess, u1.ID, model.AssocLike, post.ID); !ok {
		t.Fatal("forward edge missing")
	}
	// Inverse edge, possibly on another shard.
	likers, err := c.AssocRange(sess, post.ID, model.AssocLikedBy, 0, 10)
	if err != nil || len(likers) != 1 || likers[0].ID2 != u1.ID {
		t.Fatalf("inverse edge wrong: %v %+v", err, likers)
	}
	// Delete removes both.
	if _, err := c.AssocDelete(sess, u1.ID, model.AssocLike, post.ID); err != nil {
		t.Fatal(err)
	}
	if n, _ := c.AssocCount(sess, post.ID, model.AssocLikedBy); n != 0 {
		t.Fatalf("inverse survived delete: %d", n)
	}
}

func TestReadYourWritesUnderReplicationLag(t *testing.T) {
	c := testCluster(t, Config{
		Shards:            2,
		FollowersPerShard: 2,
		ReplicationDelay:  150 * time.Millisecond,
	})
	sess := c.NewSession()
	obj, _ := c.ObjectAdd(sess, model.TypeUser, map[string]string{"v": "1"})

	// Warm every follower cache with v1 (sessionless reads may land anywhere).
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if o, ok, _ := c.ObjectGetStalest(obj.ID); ok && o.Data["v"] == "1" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if _, err := c.ObjectUpdate(sess, obj.ID, map[string]string{"v": "2"}); err != nil {
		t.Fatal(err)
	}

	// The writer's session must see v2 immediately, every time.
	for i := 0; i < 20; i++ {
		got, ok, err := c.ObjectGet(sess, obj.ID)
		if err != nil || !ok {
			t.Fatal(err)
		}
		if got.Data["v"] != "2" {
			t.Fatalf("read-your-writes violated on attempt %d: %+v", i, got)
		}
	}

	// The stalest follower is allowed to say v1 during the lag window —
	// that's eventual consistency working as designed.
	if o, ok, _ := c.ObjectGetStalest(obj.ID); ok && o.Data["v"] == "1" {
		t.Log("observed the expected stale read on a lagging follower")
	}

	// And after the window, everyone converges.
	time.Sleep(300 * time.Millisecond)
	if o, ok, _ := c.ObjectGetStalest(obj.ID); !ok || o.Data["v"] != "2" {
		t.Fatalf("follower never converged: %v %+v", ok, o)
	}
}

func TestSessionlessReadsAreServed(t *testing.T) {
	c := testCluster(t, Config{Shards: 2})
	obj, _ := c.ObjectAdd(nil, model.TypeUser, nil)
	// nil session must never panic and must find committed data via
	// read-through even on lagging followers.
	if _, ok, err := c.ObjectGet(nil, obj.ID); err != nil || !ok {
		t.Fatalf("sessionless read: %v %v", ok, err)
	}
}

func TestFollowersAbsorbReads(t *testing.T) {
	c := testCluster(t, Config{Shards: 2, FollowersPerShard: 2, CacheConfig: cache.Config{}})
	sess := c.NewSession()
	obj, _ := c.ObjectAdd(sess, model.TypeUser, nil)
	for i := 0; i < 200; i++ {
		_, _, _ = c.ObjectGet(nil, obj.ID)
	}
	st := c.Stats()
	if st.FollowerReads == 0 {
		t.Fatal("no reads went to followers")
	}
	if st.FollowerReads < st.LeaderReads {
		t.Fatalf("routing bias broken: followers=%d leader=%d", st.FollowerReads, st.LeaderReads)
	}
}

func TestMaxObjectIDResume(t *testing.T) {
	engines := map[int]storage.Engine{}
	cfg := Config{
		Shards: 2,
		NewEngine: func(id int) (storage.Engine, error) {
			if e, ok := engines[id]; ok {
				return e, nil
			}
			e := memstore.New()
			engines[id] = e
			return e, nil
		},
	}
	c := testCluster(t, cfg)
	var lastID model.ObjectID
	for i := 0; i < 10; i++ {
		obj, _ := c.ObjectAdd(nil, model.TypeUser, nil)
		lastID = obj.ID
	}
	_ = c.Close()

	// "Restart" over the same engines: allocation must not reuse IDs.
	c2 := testCluster(t, cfg)
	obj, _ := c2.ObjectAdd(nil, model.TypeUser, nil)
	if obj.ID <= lastID {
		t.Fatalf("ID reuse after restart: %d <= %d", obj.ID, lastID)
	}
}

func TestStatsAggregate(t *testing.T) {
	c := testCluster(t, Config{Shards: 2, DBLatency: 0})
	sess := c.NewSession()
	u, _ := c.ObjectAdd(sess, model.TypeUser, nil)
	for i := 0; i < 10; i++ {
		_, _, _ = c.ObjectGet(sess, u.ID)
	}
	st := c.Stats()
	if st.Cache.Hits() == 0 {
		t.Fatal("no cache hits recorded")
	}
	if st.Version == 0 {
		t.Fatal("no writes recorded")
	}
	if st.Shards != 2 {
		t.Fatalf("shards=%d", st.Shards)
	}
}

func BenchmarkCachedObjectGet(b *testing.B) {
	c, _ := New(Config{Shards: 4, NewEngine: func(int) (storage.Engine, error) { return memstore.New(), nil }})
	defer c.Close()
	obj, _ := c.ObjectAdd(nil, model.TypeUser, map[string]string{"name": "bench"})
	_, _, _ = c.ObjectGet(nil, obj.ID) // warm
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _, _ = c.ObjectGet(nil, obj.ID)
		}
	})
}
