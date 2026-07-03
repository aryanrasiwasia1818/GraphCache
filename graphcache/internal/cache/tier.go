// Package cache implements GraphCache's in-memory cache tier: a
// read-through, write-through layer that sits between query routing and
// the storage engine and absorbs the read side of the social workload.
//
// Two caches live in a Tier, mirroring TAO's split:
//
//   - an object cache (id -> object), with negative caching so repeated
//     lookups of nonexistent ids also skip the store, and
//   - an association-list cache ((id1, type) -> the newest edges of the
//     list, plus its total count), so range and count queries — the
//     dominant social-graph reads — are served without touching storage.
//
// Cached lists are capped at MaxListLen entries (TAO caps at 6,000).
// Queries that reach past the cached window fall through to the engine.
// Concurrent misses on the same key are collapsed to a single storage
// read (see singleflight.go). All fast paths take one striped RWMutex.
package cache

import (
	"sync"

	"graphcache/internal/model"
	"graphcache/internal/storage"
)

const (
	tierStripes = 64 // power of two

	// DefaultMaxListLen bounds how many edges of one association list are
	// cached — the same cap TAO uses for its association lists.
	DefaultMaxListLen = 6000
)

// Config sizes a Tier.
type Config struct {
	ObjCapacity   int // max cached objects
	AssocCapacity int // max cached association lists
	MaxListLen    int // max edges cached per list (default 6000)
}

func (c Config) withDefaults() Config {
	if c.ObjCapacity <= 0 {
		c.ObjCapacity = 100_000
	}
	if c.AssocCapacity <= 0 {
		c.AssocCapacity = 50_000
	}
	if c.MaxListLen <= 0 {
		c.MaxListLen = DefaultMaxListLen
	}
	return c
}

// Tier is one cache instance (a leader or a follower owns exactly one).
type Tier struct {
	cfg Config

	objStripes   [tierStripes]objStripe
	assocStripes [tierStripes]assocStripe

	objFlight   *group[model.ObjectID, objEntry]
	assocFlight *group[model.AssocKey, *listEntry]

	stats Stats

	engine storage.Engine
}

type objStripe struct {
	mu  sync.RWMutex
	lru *lru[model.ObjectID, objEntry]
}

type assocStripe struct {
	mu  sync.RWMutex
	lru *lru[model.AssocKey, *listEntry]
}

// objEntry is a cached object or a negative entry (object known absent).
type objEntry struct {
	obj      model.Object
	negative bool
}

// listEntry caches the newest window of one association list, ascending
// by (Time, ID2) — the same layout as the engine, so serving descending
// results means walking backwards from the tail.
//
//	items:    up to MaxListLen newest edges
//	count:    the TOTAL list size in the backing store
//	complete: items holds the entire list (no older edges exist)
type listEntry struct {
	items    []model.Assoc
	count    int
	complete bool
}

// New builds a Tier over engine.
func New(engine storage.Engine, cfg Config) *Tier {
	cfg = cfg.withDefaults()
	t := &Tier{
		cfg:         cfg,
		objFlight:   newGroup[model.ObjectID, objEntry](),
		assocFlight: newGroup[model.AssocKey, *listEntry](),
		engine:      engine,
	}
	objCap := max(cfg.ObjCapacity/tierStripes, 8)
	assocCap := max(cfg.AssocCapacity/tierStripes, 8)
	for i := range t.objStripes {
		t.objStripes[i].lru = newLRU[model.ObjectID, objEntry](objCap, func(model.ObjectID, objEntry) {
			t.stats.ObjEvictions.Add(1)
		})
	}
	for i := range t.assocStripes {
		t.assocStripes[i].lru = newLRU[model.AssocKey, *listEntry](assocCap, func(model.AssocKey, *listEntry) {
			t.stats.AssocEvictions.Add(1)
		})
	}
	return t
}

func (t *Tier) objStripe(id model.ObjectID) *objStripe {
	return &t.objStripes[uint64(id)&(tierStripes-1)]
}

func (t *Tier) assocStripe(k model.AssocKey) *assocStripe {
	// ID1 and Type mix; FNV-ish fold of the type keeps different lists of
	// the same object off the same stripe.
	h := uint64(k.ID1) * 0x9e3779b97f4a7c15
	for i := 0; i < len(k.Type); i++ {
		h = (h ^ uint64(k.Type[i])) * 0x100000001b3
	}
	return &t.assocStripes[h&(tierStripes-1)]
}

// ---------------------------------------------------------------------------
// Read path (read-through)
// ---------------------------------------------------------------------------

// ObjectGet serves from cache, filling from the engine on a miss.
// Nonexistent objects are cached negatively.
func (t *Tier) ObjectGet(id model.ObjectID) (model.Object, bool, error) {
	st := t.objStripe(id)
	st.mu.Lock()
	e, ok := st.lru.Get(id)
	st.mu.Unlock()
	if ok {
		t.stats.ObjHits.Add(1)
		if e.negative {
			t.stats.NegHits.Add(1)
			return model.Object{}, false, nil
		}
		return e.obj, true, nil
	}

	t.stats.ObjMisses.Add(1)
	e, err, shared := t.objFlight.Do(id, func() (objEntry, error) {
		obj, found, err := t.engine.ObjectGet(id)
		if err != nil {
			return objEntry{}, err
		}
		ent := objEntry{obj: obj, negative: !found}
		st.mu.Lock()
		st.lru.Put(id, ent)
		st.mu.Unlock()
		t.stats.Fills.Add(1)
		return ent, nil
	})
	if err != nil {
		return model.Object{}, false, err
	}
	if shared {
		t.stats.FlightShared.Add(1)
	}
	if e.negative {
		return model.Object{}, false, nil
	}
	return e.obj, true, nil
}

// AssocRange returns up to limit edges newest-first, skipping offset.
func (t *Tier) AssocRange(id1 model.ObjectID, at model.AssocType, offset, limit int) ([]model.Assoc, error) {
	if offset < 0 || limit < 0 {
		return nil, model.ErrInvalidArg
	}
	k := model.AssocKey{ID1: id1, Type: at}
	st := t.assocStripe(k)

	st.mu.Lock()
	e, ok := st.lru.Get(k)
	var out []model.Assoc
	var served bool
	if ok && (e.complete || offset+limit <= len(e.items)) {
		out = sliceDesc(e.items, offset, limit)
		served = true
	}
	st.mu.Unlock()
	if served {
		t.stats.AssocHits.Add(1)
		return out, nil
	}

	if ok {
		// Cached, but the query reaches past the cached window — serve the
		// deep read from the engine without disturbing the hot window.
		t.stats.AssocOverflow.Add(1)
		return t.engine.AssocRange(id1, at, offset, limit)
	}

	t.stats.AssocMisses.Add(1)
	if _, err := t.fillList(k); err != nil {
		return nil, err
	}
	st.mu.Lock()
	if e, ok = st.lru.Get(k); ok && (e.complete || offset+limit <= len(e.items)) {
		out = sliceDesc(e.items, offset, limit)
		served = true
	}
	st.mu.Unlock()
	if served {
		return out, nil
	}
	t.stats.AssocOverflow.Add(1)
	return t.engine.AssocRange(id1, at, offset, limit)
}

// AssocTimeRange returns edges with Time in [tmin, tmax], newest first.
func (t *Tier) AssocTimeRange(id1 model.ObjectID, at model.AssocType, tmin, tmax int64, limit int) ([]model.Assoc, error) {
	if limit < 0 || tmin > tmax {
		return nil, model.ErrInvalidArg
	}
	k := model.AssocKey{ID1: id1, Type: at}
	st := t.assocStripe(k)

	st.mu.Lock()
	e, ok := st.lru.Get(k)
	var out []model.Assoc
	var served bool
	if ok && (e.complete || (len(e.items) > 0 && tmin >= e.items[0].Time)) {
		// The cached window covers everything at or after items[0].Time,
		// so a range bounded below by tmin inside the window is complete.
		out = timeSliceDesc(e.items, tmin, tmax, limit)
		served = true
	}
	st.mu.Unlock()
	if served {
		t.stats.AssocHits.Add(1)
		return out, nil
	}
	if ok {
		t.stats.AssocOverflow.Add(1)
	} else {
		t.stats.AssocMisses.Add(1)
		if _, err := t.fillList(k); err != nil {
			return nil, err
		}
	}
	return t.engine.AssocTimeRange(id1, at, tmin, tmax, limit)
}

// AssocCount returns the total size of the list.
func (t *Tier) AssocCount(id1 model.ObjectID, at model.AssocType) (int, error) {
	k := model.AssocKey{ID1: id1, Type: at}
	st := t.assocStripe(k)
	st.mu.Lock()
	e, ok := st.lru.Get(k)
	var count int
	if ok {
		count = e.count
	}
	st.mu.Unlock()
	if ok {
		t.stats.AssocHits.Add(1)
		return count, nil
	}
	t.stats.AssocMisses.Add(1)
	e, err := t.fillList(k)
	if err != nil {
		return 0, err
	}
	st.mu.Lock()
	count = e.count
	st.mu.Unlock()
	return count, nil
}

// AssocGet fetches one specific edge.
func (t *Tier) AssocGet(id1 model.ObjectID, at model.AssocType, id2 model.ObjectID) (model.Assoc, bool, error) {
	k := model.AssocKey{ID1: id1, Type: at}
	st := t.assocStripe(k)
	st.mu.Lock()
	e, ok := st.lru.Get(k)
	if ok {
		for i := len(e.items) - 1; i >= 0; i-- {
			if e.items[i].ID2 == id2 {
				a := e.items[i]
				st.mu.Unlock()
				t.stats.AssocHits.Add(1)
				return a, true, nil
			}
		}
		complete := e.complete
		st.mu.Unlock()
		if complete {
			t.stats.AssocHits.Add(1)
			return model.Assoc{}, false, nil // definitively absent
		}
		t.stats.AssocOverflow.Add(1)
		return t.engine.AssocGet(id1, at, id2)
	}
	st.mu.Unlock()
	t.stats.AssocMisses.Add(1)
	if _, err := t.fillList(k); err != nil {
		return model.Assoc{}, false, err
	}
	return t.AssocGet(id1, at, id2) // now cached; recurse once
}

// fillList loads the newest window of a list plus its count from the
// engine, deduplicating concurrent fills of the same key.
func (t *Tier) fillList(k model.AssocKey) (*listEntry, error) {
	e, err, shared := t.assocFlight.Do(k, func() (*listEntry, error) {
		items, err := t.engine.AssocRange(k.ID1, k.Type, 0, t.cfg.MaxListLen)
		if err != nil {
			return nil, err
		}
		count, err := t.engine.AssocCount(k.ID1, k.Type)
		if err != nil {
			return nil, err
		}
		reverseInPlace(items) // engine returns desc; cache stores asc
		ent := &listEntry{items: items, count: count, complete: count <= len(items)}
		st := t.assocStripe(k)
		st.mu.Lock()
		st.lru.Put(k, ent)
		st.mu.Unlock()
		t.stats.Fills.Add(1)
		return ent, nil
	})
	if shared {
		t.stats.FlightShared.Add(1)
	}
	return e, err
}

// ---------------------------------------------------------------------------
// Write path (write-through / replication apply)
// ---------------------------------------------------------------------------
// The shard leader calls these after the engine write succeeds; followers
// call them when applying the replication stream. Either way the cache is
// updated in place — hot lists stay hot across writes instead of being
// invalidated and refetched.

// ApplyObjectPut installs the new object version.
func (t *Tier) ApplyObjectPut(obj model.Object) {
	st := t.objStripe(obj.ID)
	st.mu.Lock()
	st.lru.Put(obj.ID, objEntry{obj: obj})
	st.mu.Unlock()
}

// ApplyObjectDelete records a tombstone (negative entry), so subsequent
// reads of the deleted id are cache hits that answer "not found".
func (t *Tier) ApplyObjectDelete(id model.ObjectID) {
	st := t.objStripe(id)
	st.mu.Lock()
	st.lru.Put(id, objEntry{negative: true})
	st.mu.Unlock()
}

// ApplyAssocPut merges one new/updated edge into the cached list, if the
// list is cached. Uncached lists stay uncached (fill happens lazily on
// the next read).
func (t *Tier) ApplyAssocPut(a model.Assoc) {
	k := model.AssocKey{ID1: a.ID1, Type: a.Type}
	st := t.assocStripe(k)
	st.mu.Lock()
	defer st.mu.Unlock()
	e, ok := st.lru.Peek(k)
	if !ok {
		return
	}
	// Replace in-window occurrence of id2, if any.
	for i := len(e.items) - 1; i >= 0; i-- {
		if e.items[i].ID2 == a.ID2 {
			e.items = removeAt(e.items, i)
			e.count--
			break
		}
	}
	if !e.complete && len(e.items) > 0 && a.Time < e.items[0].Time {
		// The edge belongs before the cached window; we cannot know whether
		// it replaces an older uncached edge, so the honest move is to drop
		// the entry and let the next read refill from the store.
		st.lru.Delete(k)
		t.stats.Invalidations.Add(1)
		return
	}
	e.items = insertAsc(e.items, a)
	e.count++
	if len(e.items) > t.cfg.MaxListLen {
		e.items = e.items[1:] // shed the oldest edge; window is now partial
		e.complete = false
	}
}

// ApplyAssocDelete removes one edge from the cached list, if cached.
func (t *Tier) ApplyAssocDelete(id1 model.ObjectID, at model.AssocType, id2 model.ObjectID) {
	k := model.AssocKey{ID1: id1, Type: at}
	st := t.assocStripe(k)
	st.mu.Lock()
	defer st.mu.Unlock()
	e, ok := st.lru.Peek(k)
	if !ok {
		return
	}
	for i := len(e.items) - 1; i >= 0; i-- {
		if e.items[i].ID2 == id2 {
			e.items = removeAt(e.items, i)
			e.count--
			return
		}
	}
	if !e.complete {
		// The edge may live in the uncached tail — drop and refill lazily.
		st.lru.Delete(k)
		t.stats.Invalidations.Add(1)
	}
	// If complete and not found, the delete was a no-op; nothing to do.
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

// sliceDesc reads (offset, limit) newest-first out of an ascending slice.
func sliceDesc(items []model.Assoc, offset, limit int) []model.Assoc {
	n := len(items)
	if offset >= n || limit == 0 {
		return nil
	}
	count := min(limit, n-offset)
	out := make([]model.Assoc, 0, count)
	for i := n - 1 - offset; i >= 0 && len(out) < count; i-- {
		out = append(out, items[i])
	}
	return out
}

func timeSliceDesc(items []model.Assoc, tmin, tmax int64, limit int) []model.Assoc {
	var out []model.Assoc
	for i := len(items) - 1; i >= 0 && len(out) < limit; i-- {
		if items[i].Time > tmax {
			continue
		}
		if items[i].Time < tmin {
			break
		}
		out = append(out, items[i])
	}
	return out
}

func insertAsc(items []model.Assoc, a model.Assoc) []model.Assoc {
	pos := len(items)
	for pos > 0 {
		it := items[pos-1]
		if it.Time < a.Time || (it.Time == a.Time && it.ID2 < a.ID2) {
			break
		}
		pos--
	}
	items = append(items, model.Assoc{})
	copy(items[pos+1:], items[pos:])
	items[pos] = a
	return items
}

func removeAt(items []model.Assoc, i int) []model.Assoc {
	copy(items[i:], items[i+1:])
	return items[:len(items)-1]
}

func reverseInPlace(items []model.Assoc) {
	for i, j := 0, len(items)-1; i < j; i, j = i+1, j-1 {
		items[i], items[j] = items[j], items[i]
	}
}
