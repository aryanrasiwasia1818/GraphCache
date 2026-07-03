package bench

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"graphcache/internal/cluster"
)

// clusterStats keeps report signatures short.
type clusterStats = cluster.Stats

// Report renders a Result as a human-readable summary.
func (r *Result) Report() string {
	var b strings.Builder
	w := func(format string, args ...any) { fmt.Fprintf(&b, format, args...) }

	qps := float64(r.Ops) / r.Elapsed.Seconds()

	// Cache behavior during the measured window only.
	d := diffStats(r.StatsBefore, r.StatsAfter)

	w("\n================ GraphCache benchmark ================\n")
	w("graph:        %d users, %d friend edges, %d posts, %d likes (power-law, alpha=%.2f)\n",
		len(r.Graph.Users), r.Graph.Edges, len(r.Graph.Posts), r.Graph.Likes, r.Graph.Cfg.Alpha)
	w("workload:     %d clients, %.1f%% reads (%.0f:1 read:write), %.2f%% 2-hop",
		r.Cfg.Concurrency, r.Cfg.ReadRatio*100, r.Cfg.ReadRatio/(1-r.Cfg.ReadRatio), r.Cfg.FoFPercent*100)
	if r.Cfg.HotKey {
		w(", HOT-KEY: %.0f%% of reads on one user", r.Cfg.HotFraction*100)
	}
	w("\nmeasured:     %s (after %s warmup)\n\n", r.Elapsed.Round(time.Millisecond), r.Cfg.Warmup)

	w("throughput:   %s ops/s (%d ops total, %d errors)\n\n", commas(uint64(qps)), r.Ops, r.Errors)

	w("%-14s %10s %10s %10s %10s %10s %12s\n", "latency", "p50", "p90", "p99", "p99.9", "max", "count")
	for i := 0; i < int(numOpClasses); i++ {
		h := r.Hists[i]
		if h.count() == 0 {
			continue
		}
		w("%-14s %10s %10s %10s %10s %10s %12s\n",
			opClassNames[i],
			fmtDur(h.percentile(0.50)), fmtDur(h.percentile(0.90)),
			fmtDur(h.percentile(0.99)), fmtDur(h.percentile(0.999)),
			fmtDur(h.max()), commas(h.count()))
	}

	hits, misses := d.Cache.Hits(), d.Cache.Misses()
	w("\ncache:        %.2f%% hit-rate (%s hits, %s misses+overflow)\n",
		d.Cache.HitRate()*100, commas(hits), commas(misses))
	w("db absorbed:  %s reads served by cache; only %s reached the store (%.2f%%)\n",
		commas(hits), commas(d.DBReads),
		pct(d.DBReads, hits+d.DBReads))
	w("db writes:    %s (write-through)\n", commas(d.DBWrites))
	w("routing:      %s follower reads / %s leader reads\n", commas(d.FollowerReads), commas(d.LeaderReads))
	w("replication:  max follower lag %d versions (at snapshot)\n", r.StatsAfter.MaxLag)
	w("dedup:        %s thundering-herd fills collapsed by single-flight\n", commas(d.Cache.FlightShared))
	w("======================================================\n")
	return b.String()
}

// JSON renders the Result for machines.
func (r *Result) JSON() ([]byte, error) {
	d := diffStats(r.StatsBefore, r.StatsAfter)
	type latencies struct {
		P50   float64 `json:"p50_us"`
		P90   float64 `json:"p90_us"`
		P99   float64 `json:"p99_us"`
		P999  float64 `json:"p999_us"`
		Max   float64 `json:"max_us"`
		Count uint64  `json:"count"`
	}
	out := map[string]any{
		"users":          len(r.Graph.Users),
		"friend_edges":   r.Graph.Edges,
		"posts":          len(r.Graph.Posts),
		"likes":          r.Graph.Likes,
		"clients":        r.Cfg.Concurrency,
		"read_ratio":     r.Cfg.ReadRatio,
		"hot_key":        r.Cfg.HotKey,
		"elapsed_sec":    r.Elapsed.Seconds(),
		"ops":            r.Ops,
		"errors":         r.Errors,
		"qps":            float64(r.Ops) / r.Elapsed.Seconds(),
		"cache_hit_rate": d.Cache.HitRate(),
		"db_reads":       d.DBReads,
		"db_writes":      d.DBWrites,
		"follower_reads": d.FollowerReads,
		"leader_reads":   d.LeaderReads,
		"sf_collapsed":   d.Cache.FlightShared,
	}
	for i := 0; i < int(numOpClasses); i++ {
		h := r.Hists[i]
		if h.count() == 0 {
			continue
		}
		key := strings.Fields(opClassNames[i])[0]
		out["latency_"+key] = latencies{
			P50:   us(h.percentile(0.50)),
			P90:   us(h.percentile(0.90)),
			P99:   us(h.percentile(0.99)),
			P999:  us(h.percentile(0.999)),
			Max:   us(h.max()),
			Count: h.count(),
		}
	}
	return json.MarshalIndent(out, "", "  ")
}

// diffStats subtracts snapshots so reports only reflect the measured window.
func diffStats(before, after clusterStats) clusterStats {
	after.Cache.ObjHits -= before.Cache.ObjHits
	after.Cache.ObjMisses -= before.Cache.ObjMisses
	after.Cache.NegHits -= before.Cache.NegHits
	after.Cache.AssocHits -= before.Cache.AssocHits
	after.Cache.AssocMisses -= before.Cache.AssocMisses
	after.Cache.AssocOverflow -= before.Cache.AssocOverflow
	after.Cache.Fills -= before.Cache.Fills
	after.Cache.FlightShared -= before.Cache.FlightShared
	after.Cache.Invalidations -= before.Cache.Invalidations
	after.Cache.ObjEvictions -= before.Cache.ObjEvictions
	after.Cache.AssocEvictions -= before.Cache.AssocEvictions
	after.DBReads -= before.DBReads
	after.DBWrites -= before.DBWrites
	after.FollowerReads -= before.FollowerReads
	after.LeaderReads -= before.LeaderReads
	return after
}

func fmtDur(d time.Duration) string {
	switch {
	case d < time.Microsecond:
		return fmt.Sprintf("%dns", d.Nanoseconds())
	case d < time.Millisecond:
		return fmt.Sprintf("%.1fµs", float64(d.Nanoseconds())/1e3)
	case d < time.Second:
		return fmt.Sprintf("%.2fms", float64(d.Nanoseconds())/1e6)
	default:
		return fmt.Sprintf("%.2fs", d.Seconds())
	}
}

func us(d time.Duration) float64 { return float64(d.Nanoseconds()) / 1e3 }

func pct(part, whole uint64) float64 {
	if whole == 0 {
		return 0
	}
	return float64(part) * 100 / float64(whole)
}

func commas(n uint64) string {
	s := fmt.Sprintf("%d", n)
	if len(s) <= 3 {
		return s
	}
	var b strings.Builder
	pre := len(s) % 3
	if pre > 0 {
		b.WriteString(s[:pre])
		if len(s) > pre {
			b.WriteByte(',')
		}
	}
	for i := pre; i < len(s); i += 3 {
		b.WriteString(s[i : i+3])
		if i+3 < len(s) {
			b.WriteByte(',')
		}
	}
	return b.String()
}
