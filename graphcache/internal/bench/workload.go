package bench

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"graphcache/internal/cluster"
	"graphcache/internal/graph"
	"graphcache/internal/model"
)

// RunConfig shapes the measured workload.
type RunConfig struct {
	Duration    time.Duration // measured phase (default 20s)
	Warmup      time.Duration // untimed cache-warming phase (default 3s)
	Concurrency int           // parallel clients (default 64)
	ReadRatio   float64       // fraction of ops that are reads (default 0.998 ≈ 500:1)
	FoFPercent  float64       // fraction of reads that are 2-hop traversals (default 0.005)
	HotKey      bool          // aim a large share of reads at one hot user
	HotFraction float64       // share of reads on the hot key when HotKey (default 0.5)
	ZipfS       float64       // read-popularity skew (default 1.07)
	Seed        int64
	// NoPrime skips the pre-measurement cache sweep. By default the
	// working set is primed first, modeling steady state: production
	// caches are never cold, and new TAO followers are warmed before
	// they take traffic. Set NoPrime to measure cold-start behavior.
	NoPrime bool
	// DBLatency is the simulated store round-trip to restore after the
	// prime sweep (the sweep itself runs at raw engine speed).
	DBLatency time.Duration
}

func (r RunConfig) withDefaults() RunConfig {
	if r.Duration <= 0 {
		r.Duration = 20 * time.Second
	}
	if r.Warmup < 0 {
		r.Warmup = 0
	} else if r.Warmup == 0 {
		r.Warmup = 3 * time.Second
	}
	if r.Concurrency <= 0 {
		r.Concurrency = 64
	}
	if r.ReadRatio <= 0 || r.ReadRatio > 1 {
		r.ReadRatio = 0.998
	}
	if r.FoFPercent < 0 {
		r.FoFPercent = 0
	} else if r.FoFPercent == 0 {
		r.FoFPercent = 0.005
	}
	if r.HotFraction <= 0 || r.HotFraction > 1 {
		r.HotFraction = 0.5
	}
	if r.ZipfS <= 1 {
		r.ZipfS = 1.07
	}
	if r.Seed == 0 {
		r.Seed = 1337
	}
	return r
}

// opClass buckets operations for separate latency reporting.
type opClass int

const (
	opRead opClass = iota
	opWrite
	opFoF
	numOpClasses
)

var opClassNames = [numOpClasses]string{"reads", "writes", "fof (2-hop)"}

// Result is everything the report needs.
type Result struct {
	Cfg                     RunConfig
	Graph                   *Graph
	Elapsed                 time.Duration
	Ops                     uint64
	Errors                  uint64
	Hists                   [numOpClasses]*histogram
	StatsBefore, StatsAfter cluster.Stats
	DBLatency               time.Duration
}

// Run drives the mixed read/write workload and measures latency per op.
//
// Read mix (within ReadRatio): 45% friend-list ranges, 20% object gets,
// 20% assoc counts, 10% point edge checks, 5% post-liker ranges — the
// canonical TAO query mix — plus FoFPercent 2-hop traversals.
// Write mix: 60% likes, 30% new friendships, 10% unfriends.
func Run(svc *graph.Service, g *Graph, cfg RunConfig, progress func(string)) (*Result, error) {
	cfg = cfg.withDefaults()
	c := svc.Cluster()
	res := &Result{Cfg: cfg, Graph: g, DBLatency: 0}
	for i := range res.Hists {
		res.Hists[i] = &histogram{}
	}

	say := func(format string, args ...any) {
		if progress != nil {
			progress(fmt.Sprintf(format, args...))
		}
	}

	runPhase := func(ctx context.Context, measure bool) error {
		var wg sync.WaitGroup
		var firstErr atomic.Value
		for w := 0; w < cfg.Concurrency; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(cfg.Seed + int64(w)*104729))
				zipfUsers := rand.NewZipf(rng, cfg.ZipfS, 1, uint64(len(g.Users)-1))
				var zipfPosts *rand.Zipf
				if len(g.Posts) > 0 {
					zipfPosts = rand.NewZipf(rng, cfg.ZipfS, 1, uint64(len(g.Posts)-1))
				}
				sess := c.NewSession() // each client gets read-your-writes
				for ctx.Err() == nil {
					class, err := doOne(svc, c, g, cfg, rng, zipfUsers, zipfPosts, sess, measure, res)
					if err != nil {
						if measure {
							atomic.AddUint64(&res.Errors, 1)
						}
						firstErr.CompareAndSwap(nil, err)
						return
					}
					_ = class
				}
			}(w)
		}
		wg.Wait()
		if err := firstErr.Load(); err != nil {
			return err.(error)
		}
		return nil
	}

	if !cfg.NoPrime {
		say("priming caches (steady-state warm, like production)...")
		c.SetDBLatency(0)
		if err := primeCaches(svc, g); err != nil {
			return nil, err
		}
		c.SetDBLatency(cfg.DBLatency)
	}

	if cfg.Warmup > 0 {
		say("warmup %s...", cfg.Warmup)
		ctx, cancel := context.WithTimeout(context.Background(), cfg.Warmup)
		err := runPhase(ctx, false)
		cancel()
		if err != nil {
			return nil, err
		}
	}

	say("measuring for %s with %d concurrent clients...", cfg.Duration, cfg.Concurrency)
	res.StatsBefore = c.Stats()
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), cfg.Duration)
	err := runPhase(ctx, true)
	cancel()
	res.Elapsed = time.Since(start)
	res.StatsAfter = c.Stats()
	if err != nil {
		return nil, err
	}
	return res, nil
}

// primeCaches sweeps the working set through every replica's cache: for
// each user its object, friend list and count; for each post its likers.
// Multiple passes are needed because least-busy routing spreads
// consecutive reads across a shard's replicas.
func primeCaches(svc *graph.Service, g *Graph) error {
	c := svc.Cluster()
	passes := 3 // leader + default two followers
	for p := 0; p < passes; p++ {
		if err := parallel(len(g.Users), func(_, i int) error {
			id := g.Users[i]
			if _, _, err := c.ObjectGet(nil, id); err != nil {
				return err
			}
			if _, err := svc.Friends(nil, id, 0, 20); err != nil {
				return err
			}
			_, err := svc.FriendCount(nil, id)
			return err
		}); err != nil {
			return err
		}
		if err := parallel(len(g.Posts), func(_, i int) error {
			_, err := svc.Likers(nil, g.Posts[i], 0, 20)
			return err
		}); err != nil {
			return err
		}
	}
	return nil
}

// doOne executes a single operation drawn from the workload mix.
func doOne(svc *graph.Service, c *cluster.Cluster, g *Graph, cfg RunConfig,
	rng *rand.Rand, zipfUsers, zipfPosts *rand.Zipf, sess *cluster.Session,
	measure bool, res *Result) (opClass, error) {

	pickUser := func() model.ObjectID {
		if cfg.HotKey && rng.Float64() < cfg.HotFraction {
			return g.HotUser
		}
		return g.Users[int(zipfUsers.Uint64())]
	}

	isRead := rng.Float64() < cfg.ReadRatio
	class := opRead
	var op func() error

	switch {
	case isRead && rng.Float64() < cfg.FoFPercent:
		class = opFoF
		u := pickUser()
		op = func() error {
			_, err := svc.FriendsOfFriends(sess, u, 50, 10)
			return err
		}
	case isRead:
		r := rng.Float64()
		switch {
		case r < 0.45: // friend-list range: the bread-and-butter query
			u := pickUser()
			op = func() error {
				_, err := svc.Friends(sess, u, 0, 20)
				return err
			}
		case r < 0.65: // object fetch
			u := pickUser()
			op = func() error {
				_, _, err := c.ObjectGet(sess, u)
				return err
			}
		case r < 0.85: // count: "how many friends does X have"
			u := pickUser()
			op = func() error {
				_, err := svc.FriendCount(sess, u)
				return err
			}
		case r < 0.95 || zipfPosts == nil: // point check: "are A and B friends?"
			// Mostly check people you actually interact with (recent
			// friends — cache-resident), sometimes a random stranger.
			a := pickUser()
			b := g.Users[int(zipfUsers.Uint64())]
			if rng.Float64() < 0.7 {
				if recent, err := svc.Friends(sess, a, 0, 10); err == nil && len(recent) > 0 {
					b = recent[rng.Intn(len(recent))].ID2
				}
			}
			op = func() error {
				_, err := svc.AreFriends(sess, a, b)
				return err
			}
		default: // "who liked post Y"
			p := g.Posts[int(zipfPosts.Uint64())]
			op = func() error {
				_, err := svc.Likers(sess, p, 0, 20)
				return err
			}
		}
	default:
		class = opWrite
		r := rng.Float64()
		switch {
		case r < 0.6 && zipfPosts != nil: // like something
			u, p := pickUser(), g.Posts[int(zipfPosts.Uint64())]
			op = func() error { return svc.Like(sess, u, p) }
		case r < 0.9: // make a friend
			a, b := pickUser(), g.Users[int(zipfUsers.Uint64())]
			if a == b {
				b = g.Users[(int(zipfUsers.Uint64())+1)%len(g.Users)]
			}
			op = func() error { return svc.Friend(sess, a, b) }
		default: // lose a friend
			a := pickUser()
			friends, err := svc.Friends(sess, a, 0, 1)
			if err != nil || len(friends) == 0 {
				return class, err
			}
			op = func() error {
				_, err := svc.Unfriend(sess, a, friends[0].ID2)
				return err
			}
		}
	}

	t0 := time.Now()
	err := op()
	if measure && err == nil {
		res.Hists[class].record(time.Since(t0))
		atomic.AddUint64(&res.Ops, 1)
	}
	return class, err
}
