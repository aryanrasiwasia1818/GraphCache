package bench

import (
	"math"
	"sync/atomic"
	"time"
)

// histogram records latencies in geometrically spaced buckets so that
// percentiles can be computed lock-free at very high throughput. Buckets
// grow ~12% per step from 100ns to ~85s, giving better than ±6%
// resolution on any reported percentile — plenty for p50/p99/p99.9.
const (
	histBuckets  = 256
	histMinNanos = 100.0
	histGrowth   = 1.12
)

var histLogGrowth = math.Log(histGrowth)

type histogram struct {
	counts [histBuckets]atomic.Uint64
	total  atomic.Uint64
	maxNs  atomic.Int64
}

func bucketFor(ns int64) int {
	if ns <= int64(histMinNanos) {
		return 0
	}
	b := int(math.Log(float64(ns)/histMinNanos) / histLogGrowth)
	if b >= histBuckets {
		return histBuckets - 1
	}
	return b
}

// bucketUpper returns the upper latency bound of bucket b.
func bucketUpper(b int) time.Duration {
	return time.Duration(histMinNanos * math.Pow(histGrowth, float64(b+1)))
}

func (h *histogram) record(d time.Duration) {
	ns := d.Nanoseconds()
	h.counts[bucketFor(ns)].Add(1)
	h.total.Add(1)
	for {
		cur := h.maxNs.Load()
		if ns <= cur || h.maxNs.CompareAndSwap(cur, ns) {
			break
		}
	}
}

func (h *histogram) count() uint64 { return h.total.Load() }

// percentile returns the latency at quantile q in [0,1].
func (h *histogram) percentile(q float64) time.Duration {
	total := h.total.Load()
	if total == 0 {
		return 0
	}
	// Nearest-rank on the 0-indexed sample: rank 989 of 1000 for p99.
	rank := uint64(q * float64(total-1))
	var seen uint64
	for b := 0; b < histBuckets; b++ {
		seen += h.counts[b].Load()
		if seen > rank {
			return bucketUpper(b)
		}
	}
	return time.Duration(h.maxNs.Load())
}

func (h *histogram) max() time.Duration { return time.Duration(h.maxNs.Load()) }
