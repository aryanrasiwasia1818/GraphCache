# GraphCache — Plain-English Overview

This document explains the project in simple terms: what it does, how it works end to end, who it's for, and why each technology was chosen. (For setup and benchmarks, see [README.md](README.md).)

---

## 1. What this project does

Think about opening a social app. Almost everything on the screen is a **read from a social graph**: your friend list, who liked a post, comment counts, "people you may know". For every one write (you like something), the system serves roughly **500 reads**. And a database alone cannot survive that read volume.

GraphCache is a small but complete implementation of the industry's answer to this problem — the architecture behind Meta's TAO. It stores a social network as:

- **Objects** — the "things": users, posts. Each has an ID, a type, and a small bag of key/value data.
- **Associations** — the "arrows between things": user →friend→ user, user →like→ post. Each arrow has a timestamp, so "newest first" queries are natural.

And it answers questions like *"who are X's friends?"*, *"who liked post Y?"*, *"how many likes?"*, *"are A and B friends?"*, and *"who might X know?"* (a 2-hop friends-of-friends traversal) — at around **a million queries per second on a laptop-class machine**, because almost no query ever touches the database. A cache layer in front absorbs them.

## 2. How it works, end to end

The system is organized in layers. Data is split across **shards** (by hashing the object ID). Each shard has one **leader** (handles all writes) and several **followers** (help serve reads). Leader and followers each hold their own in-memory cache in front of one shared storage engine.

### Case 1: A read that hits the cache (the common case — ~99%)

1. You ask: "friends of user 42, newest 20".
2. The **router** hashes 42 → shard 3, and picks the least-busy replica of shard 3.
3. That replica's **cache** already holds user 42's friend list (the newest window of it, plus the true total count).
4. Answer returned. Time: **under a microsecond**. The database never hears about it.

### Case 2: A read that misses the cache

1. Same question, but the cache has nothing for user 42.
2. The cache **reads through** to the storage engine (the slow part — on a real deployment that's a network hop to a database), stores the result, then answers.
3. Every later read is Case 1. If the user doesn't exist at all, that fact is *also* cached ("negative caching"), so repeatedly asking for a deleted account stays cheap.
4. If 500 requests miss on the *same* key at the same instant (a celebrity's list just got evicted), they are collapsed into **one** database read that all 500 share — "single-flight".

### Case 3: A write

1. You ask: "make users 42 and 99 friends."
2. The router sends the write to the **leader** of user 42's shard.
3. The leader: writes to the **storage engine first** (source of truth), updates **its own cache** in place, stamps the write with the shard's next **version number** (1, 2, 3, ...), and puts the change on each follower's **replication queue**.
4. Because "friend" is symmetric, the same thing happens for the mirror edge 99 →friend→ 42 on user 99's shard (two independent writes — no cross-shard transaction; a crash in between can leave a brief one-way friendship, which is the same trade-off TAO accepts).

### Case 4: Replication catches followers up

Each follower consumes its queue **in order**, applies each change to its own cache, and publishes "I have applied up to version N". The gap between the leader's version and a follower's is the **replication lag** — normally versions apply within microseconds, but the system makes no timing promise: this is **eventual consistency**.

### Case 5: Reading your own write (the consistency trick)

Problem: you rename yourself, refresh, and a lagging follower still shows the old name — awful UX. Classic fix: make every write wait for all replicas (slow). TAO's fix, implemented here:

1. Every client can hold a **session**. Each write records "shard 3 is now at version 17" in the session.
2. On a read, the router only considers replicas that have **applied ≥ 17**. If no follower has caught up, the read goes to the leader — which is always current.
3. So *you* always see your own writes, while everyone else enjoys fast, eventually-consistent reads. Nobody waits for replication on the write path.

### Case 6: A hot key (celebrity traffic)

Millions of reads slam one user. The hot key is in **every replica's cache**, so the load spreads across all of them; the 6,000-edge cache window keeps memory bounded no matter how big the celebrity's list is; single-flight protects the database if the entry ever drops. In the included benchmark, hot-key mode actually gets *faster* than the normal mix.

### Case 7: A crash (durability)

The durable engine writes every change to a **write-ahead log** before applying it. On restart it replays the log (plus the latest snapshot). If the process died mid-write, the half-written last record is detected by checksum and safely discarded. Periodically the log is **compacted** into a snapshot so recovery stays fast.

## 3. Use cases and target users

The architecture (not this demo project itself) is what you'd reach for whenever **reads massively outnumber writes and the data is a graph**:

- social networks: friend/follow graphs, likes, comments, feeds
- marketplaces: users ↔ listings ↔ sellers ("people also viewed")
- recommendations: "friends of friends", "customers who bought X"
- any "count + latest N" surface: notification badges, like counters, activity streams

Target users of this repository: **engineers studying distributed systems** (each concept — cache tiers, sharding, replication, consistency models, WALs — is a small readable package with tests), **interview preparation** (this is the "design Facebook's social graph" question, implemented and measured), and **anyone needing an embeddable graph cache** for a demo or prototype (single binary, HTTP API, zero dependencies).

## 4. Tech stack: what, why, and the alternatives

| choice | why | alternatives & why not |
|---|---|---|
| **Go** | The natural language for this system: goroutines and channels map directly onto replication streams and concurrent clients; a single static binary makes "runs on your machine in 60 seconds" true; it's fast enough to demonstrate ~1M ops/s honestly. | **C++** (what TAO actually is): faster ceiling, but much slower to build/read and painful setup. **Java**: fine, but heavier toolchain and more boilerplate for the same design. **Python/Node**: could express the architecture but not credibly demonstrate microsecond latencies at high QPS. |
| **Zero third-party dependencies** (pure standard library) | Instant, unbreakable setup (`go build` needs nothing but Go); also proves the interesting parts — LRU, single-flight, WAL, histograms — rather than importing them. | Redis for the cache tier: an operational dependency, and it would outsource exactly the layer this project exists to demonstrate; also used already in my RULS project — this shows the layer *under* Redis. |
| **Custom WAL engine (`disklog`)** for persistence | Durability with crash recovery in ~400 readable lines; keeps setup instant; shows storage-engine fundamentals (append-only logs, checksums, snapshots, compaction). | **Postgres/MySQL** (TAO's real backing store): production-realistic but requires Docker/installed servers — kept as a documented adapter point behind the `Engine` interface instead. **RocksDB/SQLite**: excellent, but CGO/bindings break the zero-dep instant install and hide the fundamentals. |
| **Simulated DB latency decorator** (~1 ms per store op) | The built-in engines answer in nanoseconds, which would make cache hit-rate look irrelevant. Injecting a realistic network round-trip on every store access makes the benchmark honest about what the cache is saving. Tunable/disable-able via `-db-latency`. | Benchmarking against a real networked DB: more realistic, but setup-heavy and noisy; the decorator makes the experiment reproducible anywhere. |
| **HTTP + JSON API** | Demoable with `curl`; zero client tooling. | gRPC: better for a real service, but adds codegen + dependency; nothing about the architecture changes. |
| **In-process "cluster"** (shards as goroutine-backed units, not separate servers) | Keeps the focus on the interesting logic (routing, replication, consistency) and lets the whole thing run with one command; the interfaces are drawn exactly where network boundaries would go. | Real multi-node deployment with RPC + service discovery: the natural next step, but it multiplies setup cost without adding conceptual content. |

## 5. Workflow diagram

End-to-end flow of the three request kinds (GitHub renders this Mermaid diagram automatically):

```mermaid
flowchart TD
    C["Client (HTTP or CLI)\noptional session token"] --> R{"Router\nhash(id) → shard"}

    %% READ PATH
    R -- "READ friends of 42" --> P{"pick replica:\nleast-busy AND\nversion ≥ session watermark"}
    P -- "eligible follower" --> FC["Follower cache"]
    P -- "none caught up" --> LC["Leader cache\n(always current)"]
    FC --> H{"cache hit?"}
    H -- "hit (~99%)" --> RESP1["respond in ~1 µs\nDB never touched"]
    H -- miss --> SF["single-flight:\ncollapse concurrent misses"]
    SF --> ENG["storage engine\n(~1 ms round-trip)"]
    ENG --> FILL["fill cache window\n+ true count\n(negative-cache if absent)"]
    FILL --> RESP2[respond]

    %% WRITE PATH
    R -- "WRITE friend(42,99)" --> L["shard leader"]
    L --> W1["1. write-ahead log + engine\n(source of truth)"]
    W1 --> W2["2. update leader cache in place"]
    W2 --> W3["3. stamp shard version N\nrecord N in writer's session"]
    W3 --> Q1["follower queue"] & Q2["follower queue"]
    Q1 --> A1["apply in order,\npublish 'applied ≤ N'"]
    Q2 --> A2["apply in order,\npublish 'applied ≤ N'"]
    L -. "inverse edge friend(99,42)\nsecond independent write\non 99's shard" .-> R

    %% CONSISTENCY LOOP
    A1 -. "session watermark compares\nagainst applied version" .-> P
```

**Reading the diagram:** the left spine is the read path (hit → microseconds; miss → one collapsed engine trip, then cached). The right spine is the write path (log → leader cache → versioned fan-out). The dotted edges are the two ideas that make it *consistent enough*: inverse edges are mirrored as a second write, and session watermarks steer your reads to replicas that have seen your writes.
