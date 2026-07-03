package bench

import (
	"testing"
	"time"
)

func TestHistogramPercentiles(t *testing.T) {
	h := &histogram{}
	// 1000 samples: 900 at ~1µs, 90 at ~100µs, 10 at ~10ms.
	for i := 0; i < 900; i++ {
		h.record(time.Microsecond)
	}
	for i := 0; i < 90; i++ {
		h.record(100 * time.Microsecond)
	}
	for i := 0; i < 10; i++ {
		h.record(10 * time.Millisecond)
	}
	if h.count() != 1000 {
		t.Fatalf("count=%d", h.count())
	}
	if p := h.percentile(0.5); p < 500*time.Nanosecond || p > 2*time.Microsecond {
		t.Fatalf("p50=%v want ~1µs", p)
	}
	if p := h.percentile(0.99); p < 50*time.Microsecond || p > 200*time.Microsecond {
		t.Fatalf("p99=%v want ~100µs", p)
	}
	if p := h.percentile(0.999); p < 5*time.Millisecond || p > 20*time.Millisecond {
		t.Fatalf("p99.9=%v want ~10ms", p)
	}
	if h.max() != 10*time.Millisecond {
		t.Fatalf("max=%v", h.max())
	}
}

func TestPowerLawDegreesAreSkewed(t *testing.T) {
	cfg := GenConfig{}.withDefaults()
	// Sanity check on the degree sampler: heavy tail, bounded, min respected.
	rng := newTestRand()
	total, maxSeen := 0, 0
	n := 200_000
	for i := 0; i < n; i++ {
		d := powerLawDegree(rng, cfg.MinDeg, cfg.MaxDeg, cfg.Alpha)
		if d < cfg.MinDeg || d > cfg.MaxDeg {
			t.Fatalf("degree %d out of [%d,%d]", d, cfg.MinDeg, cfg.MaxDeg)
		}
		total += d
		if d > maxSeen {
			maxSeen = d
		}
	}
	mean := float64(total) / float64(n)
	// Pareto with alpha=2.5: mean = min*(alpha-1)/(alpha-2) = 3*min.
	if mean < 2*float64(cfg.MinDeg) || mean > 5*float64(cfg.MinDeg) {
		t.Fatalf("mean degree %.1f suspicious for min=%d", mean, cfg.MinDeg)
	}
	if maxSeen < cfg.MinDeg*20 {
		t.Fatalf("no heavy tail: max=%d", maxSeen)
	}
}
