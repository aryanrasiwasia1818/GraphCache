package cache

import "sync/atomic"

// Stats holds the tier's atomic counters. Hot-path increments are
// lock-free; Snapshot() copies them for reporting.
type Stats struct {
	ObjHits   atomic.Uint64
	ObjMisses atomic.Uint64
	NegHits   atomic.Uint64 // subset of ObjHits answered "not found"

	AssocHits     atomic.Uint64
	AssocMisses   atomic.Uint64
	AssocOverflow atomic.Uint64 // cached, but query reached past the window

	Fills         atomic.Uint64 // storage reads that populated the cache
	FlightShared  atomic.Uint64 // misses that piggybacked on another fill
	Invalidations atomic.Uint64 // entries dropped due to ambiguous writes

	ObjEvictions   atomic.Uint64
	AssocEvictions atomic.Uint64
}

// Snapshot is a point-in-time copy of Stats, safe to serialize.
type Snapshot struct {
	ObjHits        uint64 `json:"obj_hits"`
	ObjMisses      uint64 `json:"obj_misses"`
	NegHits        uint64 `json:"neg_hits"`
	AssocHits      uint64 `json:"assoc_hits"`
	AssocMisses    uint64 `json:"assoc_misses"`
	AssocOverflow  uint64 `json:"assoc_overflow"`
	Fills          uint64 `json:"fills"`
	FlightShared   uint64 `json:"flight_shared"`
	Invalidations  uint64 `json:"invalidations"`
	ObjEvictions   uint64 `json:"obj_evictions"`
	AssocEvictions uint64 `json:"assoc_evictions"`
}

// Snapshot copies the current counters.
func (t *Tier) Snapshot() Snapshot {
	s := &t.stats
	return Snapshot{
		ObjHits:        s.ObjHits.Load(),
		ObjMisses:      s.ObjMisses.Load(),
		NegHits:        s.NegHits.Load(),
		AssocHits:      s.AssocHits.Load(),
		AssocMisses:    s.AssocMisses.Load(),
		AssocOverflow:  s.AssocOverflow.Load(),
		Fills:          s.Fills.Load(),
		FlightShared:   s.FlightShared.Load(),
		Invalidations:  s.Invalidations.Load(),
		ObjEvictions:   s.ObjEvictions.Load(),
		AssocEvictions: s.AssocEvictions.Load(),
	}
}

// Add accumulates another snapshot into this one (for cluster totals).
func (s Snapshot) Add(o Snapshot) Snapshot {
	s.ObjHits += o.ObjHits
	s.ObjMisses += o.ObjMisses
	s.NegHits += o.NegHits
	s.AssocHits += o.AssocHits
	s.AssocMisses += o.AssocMisses
	s.AssocOverflow += o.AssocOverflow
	s.Fills += o.Fills
	s.FlightShared += o.FlightShared
	s.Invalidations += o.Invalidations
	s.ObjEvictions += o.ObjEvictions
	s.AssocEvictions += o.AssocEvictions
	return s
}

// Hits returns total cache hits (object + association).
func (s Snapshot) Hits() uint64 { return s.ObjHits + s.AssocHits }

// Misses returns total cache misses. Overflow reads are counted as
// misses for hit-rate purposes: they did go to the backing store.
func (s Snapshot) Misses() uint64 { return s.ObjMisses + s.AssocMisses + s.AssocOverflow }

// HitRate is hits / (hits + misses), in [0, 1]; 0 when idle.
func (s Snapshot) HitRate() float64 {
	total := s.Hits() + s.Misses()
	if total == 0 {
		return 0
	}
	return float64(s.Hits()) / float64(total)
}
