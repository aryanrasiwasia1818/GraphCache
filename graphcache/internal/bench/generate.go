package bench

import (
	"fmt"
	"math"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"graphcache/internal/graph"
	"graphcache/internal/model"
)

// GenConfig shapes the synthetic social graph.
type GenConfig struct {
	Users    int     // number of user objects
	MinDeg   int     // minimum friends per user
	Alpha    float64 // power-law exponent for out-degree (2 < alpha <= 3.5)
	MaxDeg   int     // out-degree cap
	Posts    int     // number of post objects
	AvgLikes int     // average likes per post
	ZipfS    float64 // popularity skew for choosing friend/like targets
	Seed     int64
}

func (g GenConfig) withDefaults() GenConfig {
	if g.Users <= 0 {
		g.Users = 100_000
	}
	if g.MinDeg <= 0 {
		g.MinDeg = 7
	}
	if g.Alpha <= 2 {
		g.Alpha = 2.5
	}
	if g.MaxDeg <= 0 {
		g.MaxDeg = min(g.Users/2, 20_000)
	}
	if g.Posts < 0 {
		g.Posts = 0
	} else if g.Posts == 0 {
		g.Posts = g.Users / 5
	}
	if g.AvgLikes <= 0 {
		g.AvgLikes = 10
	}
	if g.ZipfS <= 1 {
		g.ZipfS = 1.07 // YCSB-style skew: hot minority, long tail
	}
	if g.Seed == 0 {
		g.Seed = 42
	}
	return g
}

// Graph is the generated topology handed to the workload driver.
type Graph struct {
	Users   []model.ObjectID
	Posts   []model.ObjectID
	Cfg     GenConfig
	Edges   int64
	Likes   int64
	LoadDur time.Duration
	// HotUser is the most popular user (rank 0 of the Zipf order) — the
	// natural hot key for hot-key experiments.
	HotUser model.ObjectID
}

// Generate builds a power-law social graph through the full write path
// (cluster -> shard leader -> WAL/engine + caches + replication), which
// doubles as a bulk write benchmark. The DB latency simulation should be
// disabled by the caller while loading.
func Generate(svc *graph.Service, cfg GenConfig, progress func(string)) (*Graph, error) {
	cfg = cfg.withDefaults()
	c := svc.Cluster()
	start := time.Now()
	say := func(format string, args ...any) {
		if progress != nil {
			progress(fmt.Sprintf(format, args...))
		}
	}

	g := &Graph{Cfg: cfg}

	// --- users ---
	say("creating %d users...", cfg.Users)
	g.Users = make([]model.ObjectID, cfg.Users)
	if err := parallel(cfg.Users, func(w, i int) error {
		u, err := svc.CreateUser(nil, fmt.Sprintf("user-%d", i))
		if err != nil {
			return err
		}
		g.Users[i] = u.ID
		return nil
	}); err != nil {
		return nil, err
	}
	// Zipf rank r targets Users[r]: rank 0 is the celebrity.
	g.HotUser = g.Users[0]

	// --- friendships (power-law out-degree, Zipf-popular targets) ---
	say("wiring friendships (power-law, alpha=%.2f)...", cfg.Alpha)
	var edges atomic.Int64
	// Assoc times strictly increase so engine list inserts stay O(1)
	// appends. Start the synthetic clock well in the past so that live
	// benchmark writes (stamped with the real wall clock) always sort
	// after every seeded edge — keeping the hot append-path hot.
	var clock atomic.Int64
	clock.Store(model.Now() - int64(30*24*time.Hour/time.Microsecond))

	if err := parallelSeeded(cfg.Users, cfg.Users, cfg.Seed, func(rng *rand.Rand, zipf *rand.Zipf, i int) error {
		deg := powerLawDegree(rng, cfg.MinDeg, cfg.MaxDeg, cfg.Alpha)
		for d := 0; d < deg; d++ {
			t := int(zipf.Uint64())
			if t == i {
				continue
			}
			if err := c.AssocAdd(nil, g.Users[i], model.AssocFriend, g.Users[t], clock.Add(1), nil); err != nil {
				return err
			}
			edges.Add(2) // symmetric: both directions written
		}
		return nil
	}); err != nil {
		return nil, err
	}
	g.Edges = edges.Load()

	// --- posts + likes ---
	if cfg.Posts > 0 {
		say("creating %d posts with ~%d likes each...", cfg.Posts, cfg.AvgLikes)
		g.Posts = make([]model.ObjectID, cfg.Posts)
		if err := parallelSeeded(cfg.Posts, cfg.Users, cfg.Seed+1, func(rng *rand.Rand, zipf *rand.Zipf, i int) error {
			author := g.Users[int(zipf.Uint64())]
			p, err := svc.CreatePost(nil, author, fmt.Sprintf("post-%d", i))
			if err != nil {
				return err
			}
			g.Posts[i] = p.ID
			return nil
		}); err != nil {
			return nil, err
		}
		var likes atomic.Int64
		if err := parallelSeeded(cfg.Posts, cfg.Users, cfg.Seed+2, func(rng *rand.Rand, zipf *rand.Zipf, i int) error {
			// Popular posts (low index) collect more likes.
			n := likeCount(rng, i, cfg.Posts, cfg.AvgLikes)
			for l := 0; l < n; l++ {
				user := g.Users[int(zipf.Uint64())]
				if err := svc.Like(nil, user, g.Posts[i]); err != nil {
					return err
				}
				likes.Add(1)
			}
			return nil
		}); err != nil {
			return nil, err
		}
		g.Likes = likes.Load()
	}

	g.LoadDur = time.Since(start)
	say("loaded %d users, %d friend edges, %d posts, %d likes in %s",
		cfg.Users, g.Edges, len(g.Posts), g.Likes, g.LoadDur.Round(time.Millisecond))
	return g, nil
}

// powerLawDegree samples an out-degree via inverse-transform sampling of
// a Pareto distribution: P(deg > x) ~ (x/min)^-(alpha-1).
func powerLawDegree(rng *rand.Rand, minDeg, maxDeg int, alpha float64) int {
	u := rng.Float64()
	if u < 1e-12 {
		u = 1e-12
	}
	d := int(float64(minDeg) * math.Pow(u, -1.0/(alpha-1)))
	if d > maxDeg {
		d = maxDeg
	}
	if d < minDeg {
		d = minDeg
	}
	return d
}

// likeCount gives popular posts (low rank) more likes, roughly Zipf.
func likeCount(rng *rand.Rand, rank, total, avg int) int {
	// Normalize rank to (0,1]; popularity ~ 1/sqrt(rank fraction).
	frac := (float64(rank) + 1) / float64(total)
	n := int(float64(avg) * 0.35 / math.Sqrt(frac))
	if n < 1 {
		n = 1
	}
	if n > avg*100 {
		n = avg * 100
	}
	// jitter ±25%
	return n - n/4 + rng.Intn(n/2+1)
}

// parallel fans i=0..n-1 across a worker pool.
func parallel(n int, fn func(worker, i int) error) error {
	workers := runtime.GOMAXPROCS(0)
	var wg sync.WaitGroup
	var firstErr atomic.Value
	next := atomic.Int64{}
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= n || firstErr.Load() != nil {
					return
				}
				if err := fn(w, i); err != nil {
					firstErr.CompareAndSwap(nil, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	if err := firstErr.Load(); err != nil {
		return err.(error)
	}
	return nil
}

// parallelSeeded is parallel() with a per-worker deterministic RNG and a
// Zipf sampler over [0, zipfN).
func parallelSeeded(n, zipfN int, seed int64, fn func(rng *rand.Rand, zipf *rand.Zipf, i int) error) error {
	workers := runtime.GOMAXPROCS(0)
	var wg sync.WaitGroup
	var firstErr atomic.Value
	next := atomic.Int64{}
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed + int64(w)*7919))
			zipf := rand.NewZipf(rng, 1.07, 1, uint64(max(zipfN-1, 1)))
			for {
				i := int(next.Add(1)) - 1
				if i >= n || firstErr.Load() != nil {
					return
				}
				if err := fn(rng, zipf, i); err != nil {
					firstErr.CompareAndSwap(nil, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	if err := firstErr.Load(); err != nil {
		return err.(error)
	}
	return nil
}
