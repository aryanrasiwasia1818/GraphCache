// Package memstore is a fast, striped, in-memory implementation of
// storage.Engine. It is the source-of-truth store used in tests and
// benchmarks, and it also serves as the in-memory index for the durable
// disklog engine (composition over inheritance: disklog embeds a Store
// and adds a write-ahead log around it).
package memstore

import (
	"hash/maphash"
	"sort"
	"sync"

	"graphcache/internal/model"
)

const numStripes = 64 // power of two; lock striping keeps writers from serializing

// Store implements storage.Engine entirely in memory.
type Store struct {
	seed    maphash.Seed
	objects [numStripes]objectStripe
	assocs  [numStripes]assocStripe
}

type objectStripe struct {
	mu sync.RWMutex
	m  map[model.ObjectID]model.Object
}

type assocStripe struct {
	mu sync.RWMutex
	m  map[model.AssocKey]*assocList
}

// assocList holds one association list sorted by (Time, ID2) ASCENDING.
// Ascending order makes the common write pattern — appending an edge with
// the newest timestamp — an O(1) append instead of an O(n) prepend.
// Queries want newest-first, so readers walk the slice backwards.
type assocList struct {
	items []model.Assoc
	index map[model.ObjectID]int // id2 -> position in items
}

// New creates an empty in-memory store.
func New() *Store {
	s := &Store{seed: maphash.MakeSeed()}
	for i := range s.objects {
		s.objects[i].m = make(map[model.ObjectID]model.Object)
	}
	for i := range s.assocs {
		s.assocs[i].m = make(map[model.AssocKey]*assocList)
	}
	return s
}

func (s *Store) objStripe(id model.ObjectID) *objectStripe {
	return &s.objects[uint64(id)&(numStripes-1)]
}

func (s *Store) assocStripe(k model.AssocKey) *assocStripe {
	var h maphash.Hash
	h.SetSeed(s.seed)
	_, _ = h.WriteString(k.String())
	return &s.assocs[h.Sum64()&(numStripes-1)]
}

// --- objects ---

func (s *Store) ObjectGet(id model.ObjectID) (model.Object, bool, error) {
	st := s.objStripe(id)
	st.mu.RLock()
	obj, ok := st.m[id]
	st.mu.RUnlock()
	return obj, ok, nil
}

func (s *Store) ObjectPut(obj model.Object) error {
	st := s.objStripe(obj.ID)
	st.mu.Lock()
	st.m[obj.ID] = obj
	st.mu.Unlock()
	return nil
}

func (s *Store) ObjectDelete(id model.ObjectID) error {
	st := s.objStripe(id)
	st.mu.Lock()
	delete(st.m, id)
	st.mu.Unlock()
	return nil
}

// --- associations ---

func (s *Store) AssocPut(a model.Assoc) error {
	k := model.AssocKey{ID1: a.ID1, Type: a.Type}
	st := s.assocStripe(k)
	st.mu.Lock()
	defer st.mu.Unlock()
	l, ok := st.m[k]
	if !ok {
		l = &assocList{index: make(map[model.ObjectID]int)}
		st.m[k] = l
	}
	l.put(a)
	return nil
}

func (s *Store) AssocDelete(id1 model.ObjectID, at model.AssocType, id2 model.ObjectID) (bool, error) {
	k := model.AssocKey{ID1: id1, Type: at}
	st := s.assocStripe(k)
	st.mu.Lock()
	defer st.mu.Unlock()
	l, ok := st.m[k]
	if !ok {
		return false, nil
	}
	removed := l.remove(id2)
	if removed && len(l.items) == 0 {
		delete(st.m, k)
	}
	return removed, nil
}

func (s *Store) AssocGet(id1 model.ObjectID, at model.AssocType, id2 model.ObjectID) (model.Assoc, bool, error) {
	k := model.AssocKey{ID1: id1, Type: at}
	st := s.assocStripe(k)
	st.mu.RLock()
	defer st.mu.RUnlock()
	l, ok := st.m[k]
	if !ok {
		return model.Assoc{}, false, nil
	}
	pos, ok := l.index[id2]
	if !ok {
		return model.Assoc{}, false, nil
	}
	return l.items[pos], true, nil
}

func (s *Store) AssocRange(id1 model.ObjectID, at model.AssocType, offset, limit int) ([]model.Assoc, error) {
	if offset < 0 || limit < 0 {
		return nil, model.ErrInvalidArg
	}
	k := model.AssocKey{ID1: id1, Type: at}
	st := s.assocStripe(k)
	st.mu.RLock()
	defer st.mu.RUnlock()
	l, ok := st.m[k]
	if !ok {
		return nil, nil
	}
	n := len(l.items)
	if offset >= n {
		return nil, nil
	}
	count := min(limit, n-offset)
	out := make([]model.Assoc, 0, count)
	// items are ascending; serve newest-first by walking backwards.
	for i := n - 1 - offset; i >= 0 && len(out) < count; i-- {
		out = append(out, l.items[i])
	}
	return out, nil
}

func (s *Store) AssocTimeRange(id1 model.ObjectID, at model.AssocType, tmin, tmax int64, limit int) ([]model.Assoc, error) {
	if limit < 0 || tmin > tmax {
		return nil, model.ErrInvalidArg
	}
	k := model.AssocKey{ID1: id1, Type: at}
	st := s.assocStripe(k)
	st.mu.RLock()
	defer st.mu.RUnlock()
	l, ok := st.m[k]
	if !ok {
		return nil, nil
	}
	// Binary search the first index with Time > tmax, then walk backwards.
	hi := sort.Search(len(l.items), func(i int) bool { return l.items[i].Time > tmax })
	var out []model.Assoc
	for i := hi - 1; i >= 0 && l.items[i].Time >= tmin && len(out) < limit; i-- {
		out = append(out, l.items[i])
	}
	return out, nil
}

func (s *Store) AssocCount(id1 model.ObjectID, at model.AssocType) (int, error) {
	k := model.AssocKey{ID1: id1, Type: at}
	st := s.assocStripe(k)
	st.mu.RLock()
	defer st.mu.RUnlock()
	l, ok := st.m[k]
	if !ok {
		return 0, nil
	}
	return len(l.items), nil
}

func (s *Store) MaxObjectID() (model.ObjectID, error) {
	var maxID model.ObjectID
	for i := range s.objects {
		st := &s.objects[i]
		st.mu.RLock()
		for id := range st.m {
			if id > maxID {
				maxID = id
			}
		}
		st.mu.RUnlock()
	}
	return maxID, nil
}

func (s *Store) Close() error { return nil }

// --- assocList internals (caller holds the stripe lock) ---

func (l *assocList) put(a model.Assoc) {
	if pos, ok := l.index[a.ID2]; ok {
		// Replace an existing edge; position may change if Time changed.
		if l.items[pos].Time == a.Time {
			l.items[pos] = a
			return
		}
		l.removeAt(pos)
	}
	pos := l.insertPos(a)
	l.items = append(l.items, model.Assoc{})
	copy(l.items[pos+1:], l.items[pos:])
	l.items[pos] = a
	// Reindex shifted entries.
	for i := pos; i < len(l.items); i++ {
		l.index[l.items[i].ID2] = i
	}
}

// insertPos finds the ascending (Time, ID2) insertion point. The common
// case — newest timestamp — lands at the end and costs O(log n) + O(1).
func (l *assocList) insertPos(a model.Assoc) int {
	return sort.Search(len(l.items), func(i int) bool {
		it := l.items[i]
		if it.Time != a.Time {
			return it.Time > a.Time
		}
		return it.ID2 > a.ID2
	})
}

func (l *assocList) remove(id2 model.ObjectID) bool {
	pos, ok := l.index[id2]
	if !ok {
		return false
	}
	l.removeAt(pos)
	return true
}

func (l *assocList) removeAt(pos int) {
	delete(l.index, l.items[pos].ID2)
	copy(l.items[pos:], l.items[pos+1:])
	l.items = l.items[:len(l.items)-1]
	for i := pos; i < len(l.items); i++ {
		l.index[l.items[i].ID2] = i
	}
}

// --- iteration (used by disklog snapshots) ---

// ForEachObject calls fn for every object until fn returns false.
// The snapshot taken is per-stripe consistent, not globally consistent —
// sufficient for compaction because the WAL is quiesced by the caller.
func (s *Store) ForEachObject(fn func(model.Object) bool) {
	for i := range s.objects {
		st := &s.objects[i]
		st.mu.RLock()
		for _, o := range st.m {
			if !fn(o) {
				st.mu.RUnlock()
				return
			}
		}
		st.mu.RUnlock()
	}
}

// ForEachAssoc calls fn for every association until fn returns false.
func (s *Store) ForEachAssoc(fn func(model.Assoc) bool) {
	for i := range s.assocs {
		st := &s.assocs[i]
		st.mu.RLock()
		for _, l := range st.m {
			for _, a := range l.items {
				if !fn(a) {
					st.mu.RUnlock()
					return
				}
			}
		}
		st.mu.RUnlock()
	}
}
