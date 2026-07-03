package main

import (
	"flag"
	"fmt"
	"time"

	"graphcache/internal/graph"
	"graphcache/internal/model"
)

// cmdDemo is a narrated tour of the three ideas that make GraphCache
// (and TAO) work: read-through caching, asynchronous replication, and
// read-your-writes sessions.
func cmdDemo(args []string) error {
	fs := flag.NewFlagSet("demo", flag.ExitOnError)
	var f clusterFlags
	registerClusterFlags(fs, &f, "memory", 2*time.Millisecond)
	if err := fs.Parse(args); err != nil {
		return err
	}
	// Make the consistency window big enough to observe.
	if f.replDelay == 0 {
		f.replDelay = 300 * time.Millisecond
	}

	c, err := buildCluster(&f)
	if err != nil {
		return err
	}
	defer c.Close()
	svc := graph.New(c)

	section := func(title string) { fmt.Printf("\n— %s —\n", title) }
	fmt.Println("GraphCache demo: objects + associations, cache-first")
	fmt.Printf("(%d shards, %d followers each, %s simulated DB latency, %s replication delay)\n",
		f.shards, f.followers, f.dbLatency, f.replDelay)

	// --- build a tiny social graph ---
	section("1. Writing the graph (write-through)")
	sess := c.NewSession()
	names := []string{"alice", "bob", "carol", "dave", "erin", "frank"}
	users := map[string]model.ObjectID{}
	for _, n := range names {
		u, err := svc.CreateUser(sess, n)
		if err != nil {
			return err
		}
		users[n] = u.ID
	}
	pairs := [][2]string{{"alice", "bob"}, {"alice", "carol"}, {"bob", "dave"}, {"carol", "dave"}, {"carol", "erin"}, {"dave", "frank"}}
	for _, p := range pairs {
		if err := svc.Friend(sess, users[p[0]], users[p[1]]); err != nil {
			return err
		}
	}
	post, err := svc.CreatePost(sess, users["alice"], "hello graph!")
	if err != nil {
		return err
	}
	for _, n := range []string{"bob", "carol", "dave"} {
		if err := svc.Like(sess, users[n], post.ID); err != nil {
			return err
		}
	}
	fmt.Printf("created %d users, %d friendships, 1 post, 3 likes\n", len(names), len(pairs))
	fmt.Println("every write hit: WAL/engine -> leader cache -> async fan-out to followers")

	// --- cache demonstration ---
	section("2. Read-through caching")
	before := c.Stats()
	t0 := time.Now()
	if _, err := svc.Friends(nil, users["carol"], 0, 10); err != nil {
		return err
	}
	cold := time.Since(t0)
	t0 = time.Now()
	for i := 0; i < 99; i++ {
		if _, err := svc.Friends(nil, users["carol"], 0, 10); err != nil {
			return err
		}
	}
	warm := time.Since(t0) / 99
	after := c.Stats()
	fmt.Printf("first read of carol's friends (cache miss, hits store): %s\n", cold.Round(time.Microsecond))
	fmt.Printf("next 99 reads (cache hits, no store access):        avg %.1fµs\n", float64(warm.Nanoseconds())/1e3)
	fmt.Printf("store reads during those 100 queries: %d — the cache absorbed the rest\n", after.DBReads-before.DBReads)

	// --- graph queries ---
	section("3. Graph queries")
	n, _ := svc.FriendCount(nil, users["carol"])
	fmt.Printf("friend count(carol) = %d\n", n)
	likers, _ := svc.Likers(nil, post.ID, 0, 10)
	fmt.Printf("who liked alice's post? %d users (via the liked_by inverse edge)\n", len(likers))
	fof, err := svc.FriendsOfFriends(sess, users["alice"], 50, 5)
	if err != nil {
		return err
	}
	fmt.Print("friends-of-friends(alice), ranked by mutual friends: ")
	for i, r := range fof {
		if i > 0 {
			fmt.Print(", ")
		}
		obj, _, _ := c.ObjectGet(sess, r.ID)
		fmt.Printf("%s(%d mutual)", obj.Data["name"], r.Mutual)
	}
	fmt.Println()

	// --- consistency demonstration ---
	section("4. Eventual consistency vs read-your-writes")
	fmt.Printf("followers apply the leader's changes after ~%s. watch a profile update propagate:\n", f.replDelay)
	writer := c.NewSession()
	obj, err := c.ObjectAdd(writer, model.TypeUser, map[string]string{"status": "v1: hello"})
	if err != nil {
		return err
	}
	// Read once from every follower so all caches hold v1.
	_, _, _ = c.ObjectGetStalest(obj.ID)
	if _, _, err := c.ObjectGet(nil, obj.ID); err != nil {
		return err
	}
	time.Sleep(f.replDelay + 50*time.Millisecond) // let v1 replication settle
	if _, err := c.ObjectUpdate(writer, obj.ID, map[string]string{"status": "v2: updated!"}); err != nil {
		return err
	}
	fresh, _, _ := c.ObjectGet(writer, obj.ID) // session routes around stale followers
	stale, _, _ := c.ObjectGetStalest(obj.ID)  // deliberately read the laggiest follower's cache
	fmt.Printf("  writer's session sees:        %q  (watermark forced a caught-up replica)\n", fresh.Data["status"])
	fmt.Printf("  stalest follower cache sees:  %q  (change not applied there yet)\n", stale.Data["status"])
	time.Sleep(f.replDelay + 50*time.Millisecond)
	late, _, _ := c.ObjectGetStalest(obj.ID)
	fmt.Printf("  same follower moments later:  %q  (eventually consistent)\n", late.Data["status"])

	// --- stats ---
	section("5. Cluster metrics")
	st := c.Stats()
	fmt.Printf("cache hit-rate: %.1f%%   db reads: %d   db writes: %d\n", st.Cache.HitRate()*100, st.DBReads, st.DBWrites)
	fmt.Printf("reads served by followers: %d, by leaders: %d\n", st.FollowerReads, st.LeaderReads)
	fmt.Println("\nnext: `graphcache bench` for the full numbers, `graphcache serve` for the HTTP API")
	return nil
}
