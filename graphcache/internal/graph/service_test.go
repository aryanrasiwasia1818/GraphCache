package graph

import (
	"testing"

	"graphcache/internal/cluster"
	"graphcache/internal/model"
	"graphcache/internal/storage"
	"graphcache/internal/storage/memstore"
)

func testService(t *testing.T) (*Service, *cluster.Session) {
	t.Helper()
	c, err := cluster.New(cluster.Config{
		Shards:    4,
		NewEngine: func(int) (storage.Engine, error) { return memstore.New(), nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return New(c), c.NewSession()
}

func TestFriendshipSymmetry(t *testing.T) {
	svc, sess := testService(t)
	a, _ := svc.CreateUser(sess, "a")
	b, _ := svc.CreateUser(sess, "b")
	if err := svc.Friend(sess, a.ID, b.ID); err != nil {
		t.Fatal(err)
	}
	ok, _ := svc.AreFriends(sess, a.ID, b.ID)
	ok2, _ := svc.AreFriends(sess, b.ID, a.ID)
	if !ok || !ok2 {
		t.Fatalf("friendship not symmetric: %v %v", ok, ok2)
	}
	if _, err := svc.Unfriend(sess, b.ID, a.ID); err != nil {
		t.Fatal(err)
	}
	ok, _ = svc.AreFriends(sess, a.ID, b.ID)
	if ok {
		t.Fatal("unfriend must remove both directions")
	}
}

func TestLikersAndCounts(t *testing.T) {
	svc, sess := testService(t)
	author, _ := svc.CreateUser(sess, "author")
	post, _ := svc.CreatePost(sess, author.ID, "hi")
	var fans []model.ObjectID
	for i := 0; i < 5; i++ {
		u, _ := svc.CreateUser(sess, "fan")
		fans = append(fans, u.ID)
		if err := svc.Like(sess, u.ID, post.ID); err != nil {
			t.Fatal(err)
		}
	}
	n, _ := svc.LikeCount(sess, post.ID)
	if n != 5 {
		t.Fatalf("likes=%d", n)
	}
	likers, _ := svc.Likers(sess, post.ID, 0, 10)
	if len(likers) != 5 {
		t.Fatalf("likers=%d", len(likers))
	}
	// Newest-first: the last fan appears first.
	if likers[0].ID2 != fans[4] {
		t.Fatalf("order wrong: %+v", likers[0])
	}
	if _, err := svc.Unlike(sess, fans[0], post.ID); err != nil {
		t.Fatal(err)
	}
	if n, _ := svc.LikeCount(sess, post.ID); n != 4 {
		t.Fatalf("likes after unlike=%d", n)
	}
}

// TestFriendsOfFriends checks the 2-hop traversal on a known topology:
//
//	a — b — d
//	|       |
//	c ————— d   (c-d edge)
//	c — e       (e only reachable via c)
//
// fof(a) = {d (via b and c => 2 mutual), e (via c => 1 mutual)}
func TestFriendsOfFriends(t *testing.T) {
	svc, sess := testService(t)
	ids := map[string]model.ObjectID{}
	for _, n := range []string{"a", "b", "c", "d", "e"} {
		u, _ := svc.CreateUser(sess, n)
		ids[n] = u.ID
	}
	for _, p := range [][2]string{{"a", "b"}, {"a", "c"}, {"b", "d"}, {"c", "d"}, {"c", "e"}} {
		if err := svc.Friend(sess, ids[p[0]], ids[p[1]]); err != nil {
			t.Fatal(err)
		}
	}
	got, err := svc.FriendsOfFriends(sess, ids["a"], 50, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("fof size=%d want 2: %+v", len(got), got)
	}
	if got[0].ID != ids["d"] || got[0].Mutual != 2 {
		t.Fatalf("top suggestion wrong: %+v", got[0])
	}
	if got[1].ID != ids["e"] || got[1].Mutual != 1 {
		t.Fatalf("second suggestion wrong: %+v", got[1])
	}
	// Direct friends and self are never suggested.
	for _, r := range got {
		if r.ID == ids["a"] || r.ID == ids["b"] || r.ID == ids["c"] {
			t.Fatalf("suggested a direct friend or self: %+v", r)
		}
	}
}

func TestFriendCountConsistentWithRange(t *testing.T) {
	svc, sess := testService(t)
	hub, _ := svc.CreateUser(sess, "hub")
	for i := 0; i < 37; i++ {
		u, _ := svc.CreateUser(sess, "x")
		if err := svc.Friend(sess, hub.ID, u.ID); err != nil {
			t.Fatal(err)
		}
	}
	n, _ := svc.FriendCount(sess, hub.ID)
	edges, _ := svc.Friends(sess, hub.ID, 0, 1000)
	if n != 37 || len(edges) != 37 {
		t.Fatalf("count=%d range=%d", n, len(edges))
	}
}
