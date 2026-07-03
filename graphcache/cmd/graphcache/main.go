// Command graphcache is the entry point: an HTTP server, an interactive
// demo, and a benchmark driver over the same cluster code.
//
//	graphcache serve  — run the HTTP API
//	graphcache demo   — guided tour: caching, replication, consistency
//	graphcache bench  — load a power-law graph and measure QPS/latency
package main

import (
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"graphcache/internal/bench"
	"graphcache/internal/cache"
	"graphcache/internal/cluster"
	"graphcache/internal/graph"
	"graphcache/internal/server"
	"graphcache/internal/storage"
	"graphcache/internal/storage/disklog"
	"graphcache/internal/storage/memstore"
)

const version = "1.0.0"

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "serve":
		err = cmdServe(os.Args[2:])
	case "demo":
		err = cmdDemo(os.Args[2:])
	case "bench":
		err = cmdBench(os.Args[2:])
	case "version", "-v", "--version":
		fmt.Println("graphcache", version)
	case "help", "-h", "--help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Print(`graphcache — a TAO-style cache-first social graph store

Usage:
  graphcache serve [flags]   start the HTTP API server
  graphcache demo  [flags]   guided demo of caching + consistency
  graphcache bench [flags]   benchmark a synthetic power-law graph
  graphcache version         print version

Run any command with -h for its flags.
`)
}

// clusterFlags are shared across commands.
type clusterFlags struct {
	shards     int
	followers  int
	engine     string
	dataDir    string
	dbLatency  time.Duration
	replDelay  time.Duration
	objCache   int
	assocCache int
}

func registerClusterFlags(fs *flag.FlagSet, f *clusterFlags, defEngine string, defDBLat time.Duration) {
	fs.IntVar(&f.shards, "shards", 4, "number of shards")
	fs.IntVar(&f.followers, "followers", 2, "follower cache replicas per shard")
	fs.StringVar(&f.engine, "engine", defEngine, "backing store: memory | disklog")
	fs.StringVar(&f.dataDir, "data", "./data", "data directory (disklog engine)")
	fs.DurationVar(&f.dbLatency, "db-latency", defDBLat, "simulated round-trip to the backing DB (0 = raw)")
	fs.DurationVar(&f.replDelay, "repl-delay", 0, "artificial replication delay to followers")
	fs.IntVar(&f.objCache, "obj-cache", 100_000, "object cache entries per replica tier")
	fs.IntVar(&f.assocCache, "assoc-cache", 50_000, "association-list cache entries per replica tier")
}

func buildCluster(f *clusterFlags) (*cluster.Cluster, error) {
	var newEngine func(int) (storage.Engine, error)
	switch f.engine {
	case "memory":
		newEngine = func(int) (storage.Engine, error) { return memstore.New(), nil }
	case "disklog":
		dir := f.dataDir
		newEngine = func(id int) (storage.Engine, error) {
			return disklog.Open(filepath.Join(dir, fmt.Sprintf("shard-%d", id)), disklog.Options{})
		}
	default:
		return nil, fmt.Errorf("unknown engine %q (want memory or disklog)", f.engine)
	}
	return cluster.New(cluster.Config{
		Shards:            f.shards,
		FollowersPerShard: f.followers,
		NewEngine:         newEngine,
		CacheConfig:       cache.Config{ObjCapacity: f.objCache, AssocCapacity: f.assocCache},
		ReplicationDelay:  f.replDelay,
		DBLatency:         f.dbLatency,
	})
}

func cmdServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	var f clusterFlags
	registerClusterFlags(fs, &f, "disklog", 0)
	addr := fs.String("addr", ":8080", "listen address")
	if err := fs.Parse(args); err != nil {
		return err
	}

	c, err := buildCluster(&f)
	if err != nil {
		return err
	}
	defer c.Close()

	srv := &http.Server{Addr: *addr, Handler: server.New(graph.New(c)).Handler()}
	errCh := make(chan error, 1)
	go func() { errCh <- srv.ListenAndServe() }()

	fmt.Printf("graphcache %s serving on %s\n", version, *addr)
	fmt.Printf("  engine=%s shards=%d followers/shard=%d db-latency=%s repl-delay=%s\n",
		f.engine, f.shards, f.followers, f.dbLatency, f.replDelay)
	fmt.Println("  try: curl -s localhost:8080/metrics | python3 -m json.tool")

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	select {
	case s := <-sig:
		fmt.Printf("\nreceived %s, shutting down...\n", s)
		return srv.Close()
	case err := <-errCh:
		return err
	}
}

func cmdBench(args []string) error {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	var f clusterFlags
	registerClusterFlags(fs, &f, "memory", time.Millisecond)
	users := fs.Int("users", 100_000, "users in the synthetic graph (try 1000000)")
	posts := fs.Int("posts", -1, "posts (-1 = users/5)")
	duration := fs.Duration("duration", 20*time.Second, "measured duration")
	warmup := fs.Duration("warmup", 3*time.Second, "cache warmup before measuring")
	concurrency := fs.Int("concurrency", 64, "concurrent clients")
	readRatio := fs.Float64("read-ratio", 0.998, "fraction of reads (0.998 = 500:1)")
	fofPct := fs.Float64("fof", 0.005, "fraction of reads that are 2-hop traversals")
	hotkey := fs.Bool("hotkey", false, "hot-key mode: hammer one user")
	hotFrac := fs.Float64("hot-frac", 0.5, "share of reads on the hot key in hotkey mode")
	jsonOut := fs.Bool("json", false, "emit JSON instead of the text report")
	seed := fs.Int64("seed", 42, "deterministic graph seed")
	cold := fs.Bool("cold", false, "skip cache priming: measure cold-start behavior")
	if err := fs.Parse(args); err != nil {
		return err
	}

	c, err := buildCluster(&f)
	if err != nil {
		return err
	}
	defer c.Close()
	svc := graph.New(c)

	progress := func(msg string) {
		if !*jsonOut {
			fmt.Println("»", msg)
		}
	}

	// Seed at engine speed; measure with the configured DB latency.
	c.SetDBLatency(0)
	pcount := *posts
	if pcount < 0 {
		pcount = *users / 5
	}
	g, err := bench.Generate(svc, bench.GenConfig{Users: *users, Posts: pcount, Seed: *seed}, progress)
	if err != nil {
		return err
	}
	c.SetDBLatency(f.dbLatency)

	res, err := bench.Run(svc, g, bench.RunConfig{
		Duration:    *duration,
		Warmup:      *warmup,
		Concurrency: *concurrency,
		ReadRatio:   *readRatio,
		FoFPercent:  *fofPct,
		HotKey:      *hotkey,
		HotFraction: *hotFrac,
		Seed:        *seed,
		NoPrime:     *cold,
		DBLatency:   f.dbLatency,
	}, progress)
	if err != nil {
		return err
	}
	res.DBLatency = f.dbLatency

	if *jsonOut {
		out, err := res.JSON()
		if err != nil {
			return err
		}
		fmt.Println(string(out))
		return nil
	}
	fmt.Print(res.Report())
	return nil
}
