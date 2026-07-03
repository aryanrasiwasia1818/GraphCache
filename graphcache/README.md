# GraphCache

**A TAO-style, cache-first distributed social-graph store in pure Go.**

GraphCache is a working miniature of [TAO](https://www.usenix.org/system/files/conference/atc13/atc13-bronson.pdf), the system that serves Meta's social graph at billions of queries per second. It implements TAO's exact abstractions — typed **objects** (users, posts) and typed, time-ordered **associations** (friend, like, comment) — behind a read-through/write-through cache tier, sharded across leader/follower replicas with eventual consistency plus **read-your-writes** sessions.

The design goal is the same one TAO solves for real: a social workload is overwhelmingly reads (~500:1 read:write), so **hot reads must never touch the database**.

```
Measured on a 4-core arm64 container (3 GB RAM), 500:1 read:write mix,
1 ms simulated DB round-trip, 64 concurrent clients:

  throughput:   945,000 – 1,320,000 ops/s
  read latency: p50 ≈ 0.5 µs, p99 ≈ 18 µs (99.3% cache hit-rate)
  hot-key mode: 1,016,000 ops/s at 98.9% hit-rate, p50 347 ns
  db absorbed:  ~99% of reads never reach the backing store
```

---

## Quick start (60 seconds)

**Prerequisite:** Go ≥ 1.22 ([go.dev/dl](https://go.dev/dl/)). That's the only dependency — GraphCache is 100% Go standard library: no Docker, no external database, no third-party modules.

```bash
git clone <your-fork-url> graphcache && cd graphcache
./install.sh          # checks Go, builds ./bin/graphcache, runs the test suite
```

`install.sh` does the entire local setup in one shot. If you prefer manual steps:

```bash
go build -o bin/graphcache ./cmd/graphcache   # build
go test ./...                                 # test
```

Then:

```bash
./bin/graphcache demo    # 90-second guided tour: caching, replication, consistency
./bin/graphcache bench   # load a power-law graph, print QPS / p99 / hit-rate
./bin/graphcache serve   # HTTP API on :8080
```

> **Windows note:** run `go build -o bin/graphcache.exe ./cmd/graphcache` directly, or use WSL for `install.sh`.

### Try the HTTP API

```bash
./bin/graphcache serve &

# create two users (the X-Session-Token header gives you read-your-writes)
curl -s -X POST localhost:8080/objects -H 'X-Session-Token: me' \
     -d '{"type":"user","data":{"name":"aryan"}}'
curl -s -X POST localhost:8080/objects -H 'X-Session-Token: me' \
     -d '{"type":"user","data":{"name":"priya"}}'

# make them friends (the symmetric inverse edge is written automatically)
curl -s -X POST localhost:8080/assocs -H 'X-Session-Token: me' \
     -d '{"id1":1,"type":"friend","id2":2}'

curl -s 'localhost:8080/graph/friends?id=1'        # {"count":1,"friends":[2]}
curl -s 'localhost:8080/assocs/count?id1=2&type=friend'   # {"count":1}  ← inverse
curl -s 'localhost:8080/graph/fof?id=1'            # friends-of-friends suggestions
curl -s localhost:8080/metrics                      # hit-rate, lag, routing stats
```

`serve` uses the durable `disklog` engine by default — kill the server, restart it, and your data is still there (`./data`).

---

## The benchmark

```bash
./bin/graphcache bench                       # 100k users  (needs ~4 GB RAM)
./bin/graphcache bench -users 30000          # small machines / containers
./bin/graphcache bench -users 1000000        # the full 1M-user graph (~16 GB+ RAM)
./bin/graphcache bench -hotkey               # aim 50% of reads at one celebrity
./bin/graphcache bench -cold                 # skip cache priming: cold-start behavior
./bin/graphcache bench -engine disklog       # measure over the durable engine
./bin/graphcache bench -json                 # machine-readable output
```

What it does:

1. **Generates a power-law social graph** — out-degrees follow a Pareto distribution (α = 2.5), friend/like targets follow a Zipf popularity law (s = 1.07, YCSB-style), so a small celebrity minority attracts a huge share of edges and traffic, exactly like a real social network.
2. **Primes the caches** (production caches are never cold; disable with `-cold`).
3. **Drives a 500:1 read:write mix** with 64 concurrent clients, each holding a read-your-writes session: friend-list ranges (45%), object fetches (20%), counts (20%), point edge-checks (10%), post-liker lists (5%), plus 0.5% full 2-hop friends-of-friends traversals and a 0.2% write stream (likes, friendings, unfriendings).
4. **Reports** QPS, p50/p90/p99/p99.9 per op class, cache hit-rate, reads absorbed vs. reads that reached the store, follower/leader routing split, replication lag, and thundering-herd fills collapsed by single-flight.

Representative results from this repository's CI-grade container (4 arm64 cores, 3 GB RAM — expect substantially higher numbers on a modern laptop):

| scenario | throughput | read p50 | read p99 | hit-rate | reads reaching DB |
|---|---|---|---|---|---|
| 30k users / 1.2M edges | 945k ops/s | 547 ns | 18.4 µs | 99.32% | 0.88% |
| 50k users / 2.0M edges | 1.32M ops/s | 686 ns | 1.09 ms | 99.18% | 1.07% |
| hot-key (50% on 1 user) | 1.02M ops/s | 347 ns | 1.09 ms | 98.90% | 1.25% |
| durable engine (disklog) | 1.19M ops/s | 547 ns | 36.3 µs | 99.38% | 0.84% |

Why the hot-key run gets *faster*: a single hot key concentrates perfectly in every replica's cache, and least-busy routing spreads it across all three replicas of its shard — the leader soaks up overflow. This is the TAO answer to celebrity traffic.

---

## Architecture

```
                          ┌────────────────────────────┐
        writes            │          Cluster           │        reads
   ──────────────────────▶│  hash(id) → shard          │◀──────────────────
                          │  session watermarks (RYW)  │
                          └─────────────┬──────────────┘
                                        │ least-busy replica whose
                                        │ version ≥ session watermark
              ┌─────────────────────────┼─────────────────────────┐
              ▼                         ▼                         ▼
      ┌──────────────┐         ┌──────────────┐          ┌──────────────┐
      │   Shard 0    │         │   Shard 1    │   ...    │   Shard N    │
      │ ┌──────────┐ │         │              │          │              │
      │ │  Leader  │─┼─ async ─┼─▶ Follower caches       │              │
      │ │  cache   │ │  repl.  │   (apply changesets,    │              │
      │ └────┬─────┘ │  stream │    publish version)     │              │
      │      │ write-through   │                         │              │
      │ ┌────▼─────┐ │         │                         │              │
      │ │ Storage  │ │         │                         │              │
      │ │ Engine   │ │  WAL + snapshots (disklog)        │              │
      │ └──────────┘ │  or in-memory (memstore)          │              │
      └──────────────┘         └──────────────┘          └──────────────┘
```

**Layers** (each is one package with one job; every layer depends only on interfaces of the layer below):

| package | role |
|---|---|
| `internal/model` | Objects, associations, inverse-type registry — the TAO data model |
| `internal/storage` | `Engine` interface: the pluggable persistence contract |
| `internal/storage/memstore` | striped in-memory engine (tests, benchmarks, disklog's index) |
| `internal/storage/disklog` | durable engine: CRC-framed WAL, snapshots, compaction, torn-write recovery |
| `internal/storage/latency` | decorator that simulates a networked DB round-trip + counts ops |
| `internal/cache` | the cache tier: object LRU + association-list LRU, negative caching, single-flight |
| `internal/shard` | leader/follower replication: versioned changesets, ordered async apply |
| `internal/cluster` | routing: id → shard, least-busy replica, read-your-writes sessions |
| `internal/graph` | product API: users, posts, friends, likes, 2-hop friends-of-friends |
| `internal/server` | JSON/HTTP endpoints |
| `internal/bench` | power-law generator, workload driver, lock-free latency histograms |

### The TAO API

```
Objects:       obj_get(id) · obj_add(type, data) · obj_update(id, data) · obj_delete(id)
Associations:  assoc_add(id1, type, id2, time, data) · assoc_delete(id1, type, id2)
               assoc_get(id1, type, id2)        — "are A and B friends?"
               assoc_range(id1, type, off, lim) — "friends of X", newest first
               assoc_time_range(id1, type, t1, t2, lim)
               assoc_count(id1, type)           — "how many likes does Y have?"
```

Association types can declare an **inverse** (`like` ↔ `liked_by`, `friend` ↔ `friend`): writing one edge automatically writes its mirror on the other endpoint's shard, so both directions are queryable in one shard-local hop.

### Design decisions & trade-offs (the interview section)

- **Cache-first, write-through.** Reads are served from the replica's cache; misses read through to the store and populate the cache (with negative caching for absent objects). Writes go store-first, then update the leader cache in place — hot lists stay hot across writes instead of being invalidated and refetched.
- **Association lists are the unit of caching.** Each cached list holds the newest window of edges (capped at 6,000 — TAO's actual cap) *plus the true total count*, so `assoc_range` and `assoc_count` — the dominant social reads — are pure cache hits. Queries reaching past the window fall through to the store without disturbing the hot window. Writes that would make a partial window ambiguous *invalidate rather than guess*.
- **Single leader per shard, async follower fan-out.** All writes for a shard flow through its leader, which assigns a monotonically increasing shard version and streams changesets to follower caches. Followers apply in order and publish their applied version. That is the whole consistency mechanism — no consensus protocol on the hot path, which is precisely TAO's bet.
- **Read-your-writes via session watermarks, not synchronous replication.** A session records (shard → version) for every write it makes. Reads only consider replicas that have caught up to the watermark; the leader always qualifies, so consistency never blocks a read — it just costs leader locality. Sessionless readers get eventual consistency and the fastest replica. This is the classic trade-off discussion: strong-for-you, eventual-for-everyone-else.
- **No cross-shard transactions.** An edge and its inverse live on different shards and are written as two independent writes — a crash in between leaves a brief asymmetry (TAO makes the same trade and repairs asynchronously). The alternative (2PC on the write path) would destroy write latency for a failure mode that's rare and tolerable in a social graph.
- **Thundering-herd protection.** Concurrent misses on one key collapse into a single store read (single-flight). When a celebrity's list gets evicted and 500 readers ask at once, the store sees one query.
- **Per-key write locks, shard-wide commit order.** The slow engine write happens under a per-row lock so independent writes overlap; only version assignment + cache apply + fan-out (microseconds) happen under the shard lock. Same-key writes stay strictly ordered.
- **Why the store is pluggable and why the built-ins exist.** The cache tier talks to a 10-method `storage.Engine` interface. `disklog` (WAL + snapshot + CRC recovery) keeps the project zero-dependency and instant to run; a Postgres/MySQL adapter is an afternoon of work and no changes above the interface — which is the point: TAO is a *cache architecture over* a database, not a database.

### What this deliberately does not do

Single-process (shards are goroutine-backed, not networked nodes), no leader failover/Raft, no cross-region tiers, sessions are per-process. Each is called out in code comments as the "next step" — they're the natural follow-on interview discussion, not accidental gaps.

---

## Testing

```bash
go test ./...          # unit + integration: 40+ tests
go test -race ./...    # everything is race-clean
go vet ./...
```

Covered: storage engines (ordering, time-ranges, WAL recovery from torn writes, compaction), cache tier (read-through, negative caching, window overflow, ambiguous-write invalidation, single-flight dedupe, eviction), shard replication (version monotonicity, follower convergence, observable lag windows), cluster (read-your-writes under replication lag, inverse edges across shards, ID resume after restart, routing bias), and graph queries (FoF correctness on a known topology).

## Project layout

```
graphcache/
├── install.sh              one-command local setup
├── OVERVIEW.md             plain-English explanation + workflow diagram
├── cmd/graphcache/         CLI: serve | demo | bench
└── internal/               (see architecture table above)
```

## Configuration

Every knob is a flag on all three commands — `-shards`, `-followers`, `-engine memory|disklog`, `-data <dir>`, `-db-latency 1ms`, `-repl-delay 0`, `-obj-cache`, `-assoc-cache`. Run `graphcache bench -h` for the workload knobs (`-users`, `-duration`, `-read-ratio`, `-hotkey`, `-fof`, `-cold`, `-json`, `-seed`).

## Built in reference to

Bronson et al., **"TAO: Facebook's Distributed Data Store for the Social Graph"**, USENIX ATC 2013 — the data model, the cache-first architecture, the leader/follower tiers, the 6,000-edge list cap, and the read-your-writes-over-eventual-consistency trade-off all come from there.
