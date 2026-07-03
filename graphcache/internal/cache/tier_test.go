package cache

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"graphcache/internal/model"
	"graphcache/internal/storage"
	"graphcache/internal/storage/memstore"
)

func seeded(t *testing.T, cfg Config) (*Tier, storage.Engine) {
	t.Helper()
	eng := memstore.New()
	_ = eng.ObjectPut(model.Object{ID: 1, Type: model.TypeUser, Data: map[string]string{"name": "ada"}})
	for i := 2; i <= 11; i++ {
		_ = eng.AssocPut(model.Assoc{ID1: 1, Type: model.AssocFriend, ID2: model.ObjectID(i), Time: int64(i)})
	}
	return New(eng, cfg), eng
}

func TestReadThroughAndHit(t *testing.T) {
	tier, _ := seeded(t, Config{})
	if _, ok, _ := tier.ObjectGet(1); !ok {
		t.Fatal("miss fill failed")
	}
	if _, ok, _ := tier.ObjectGet(1); !ok {
		t.Fatal("hit failed")
	}
	s := tier.Snapshot()
	if s.ObjMisses != 1 || s.ObjHits != 1 {
		t.Fatalf("stats: %+v", s)
	}
}

func TestNegativeCaching(t *testing.T) {
	tier, _ := seeded(t, Config{})
	for i := 0; i < 3; i++ {
		if _, ok, _ := tier.ObjectGet(999); ok {
			t.Fatal("phantom object")
		}
	}
	s := tier.Snapshot()
	if s.ObjMisses != 1 {
		t.Fatalf("only the first lookup should miss, got %d", s.ObjMisses)
	}
	if s.NegHits != 2 {
		t.Fatalf("want 2 negative hits, got %d", s.NegHits)
	}
	// A write must overwrite the tombstone.
	tier.ApplyObjectPut(model.Object{ID: 999, Type: model.TypeUser})
	if _, ok, _ := tier.ObjectGet(999); !ok {
		t.Fatal("tombstone survived a write")
	}
}

func TestAssocRangeCaching(t *testing.T) {
	tier, eng := seeded(t, Config{})
	got, err := tier.AssocRange(1, model.AssocFriend, 0, 5)
	if err != nil || len(got) != 5 || got[0].ID2 != 11 {
		t.Fatalf("first range: %v %+v", err, got)
	}
	// Mutate the engine behind the cache's back; a hit must not see it.
	_ = eng.AssocPut(model.Assoc{ID1: 1, Type: model.AssocFriend, ID2: 99, Time: 99})
	got, _ = tier.AssocRange(1, model.AssocFriend, 0, 5)
	if got[0].ID2 == 99 {
		t.Fatal("read did not come from cache")
	}
	s := tier.Snapshot()
	if s.AssocMisses != 1 || s.AssocHits != 1 {
		t.Fatalf("stats: %+v", s)
	}
	// Counts served from cache too.
	if n, _ := tier.AssocCount(1, model.AssocFriend); n != 10 {
		t.Fatalf("count=%d want 10 (cached at fill time)", n)
	}
}

func TestWriteThroughUpdatesCachedList(t *testing.T) {
	tier, _ := seeded(t, Config{})
	if _, err := tier.AssocRange(1, model.AssocFriend, 0, 5); err != nil {
		t.Fatal(err)
	}
	tier.ApplyAssocPut(model.Assoc{ID1: 1, Type: model.AssocFriend, ID2: 50, Time: 50})
	got, _ := tier.AssocRange(1, model.AssocFriend, 0, 3)
	if got[0].ID2 != 50 {
		t.Fatalf("write-through missed: head=%d", got[0].ID2)
	}
	if n, _ := tier.AssocCount(1, model.AssocFriend); n != 11 {
		t.Fatalf("count=%d want 11", n)
	}
	tier.ApplyAssocDelete(1, model.AssocFriend, 50)
	if n, _ := tier.AssocCount(1, model.AssocFriend); n != 10 {
		t.Fatalf("count after delete=%d want 10", n)
	}
}

func TestWindowCapAndOverflow(t *testing.T) {
	eng := memstore.New()
	for i := 1; i <= 100; i++ {
		_ = eng.AssocPut(model.Assoc{ID1: 5, Type: model.AssocLikedBy, ID2: model.ObjectID(i), Time: int64(i)})
	}
	tier := New(eng, Config{MaxListLen: 10})
	// Fill caches only the newest 10 of 100.
	got, _ := tier.AssocRange(5, model.AssocLikedBy, 0, 10)
	if len(got) != 10 || got[0].ID2 != 100 {
		t.Fatalf("window fill wrong: %+v", got)
	}
	if n, _ := tier.AssocCount(5, model.AssocLikedBy); n != 100 {
		t.Fatalf("count=%d want 100 (true total, not window size)", n)
	}
	// Deep read falls through to the engine.
	deep, _ := tier.AssocRange(5, model.AssocLikedBy, 50, 5)
	if len(deep) != 5 || deep[0].ID2 != 50 {
		t.Fatalf("deep read wrong: %+v", deep)
	}
	s := tier.Snapshot()
	if s.AssocOverflow == 0 {
		t.Fatal("expected an overflow read")
	}
}

func TestAmbiguousWriteInvalidates(t *testing.T) {
	eng := memstore.New()
	for i := 1; i <= 100; i++ {
		_ = eng.AssocPut(model.Assoc{ID1: 5, Type: model.AssocLikedBy, ID2: model.ObjectID(i), Time: int64(i)})
	}
	tier := New(eng, Config{MaxListLen: 10})
	_, _ = tier.AssocRange(5, model.AssocLikedBy, 0, 10) // fill partial window
	// A write with a timestamp older than the cached window is ambiguous.
	// (In the real write path the engine write always precedes the apply.)
	old := model.Assoc{ID1: 5, Type: model.AssocLikedBy, ID2: 200, Time: 1}
	_ = eng.AssocPut(old)
	tier.ApplyAssocPut(old)
	if tier.Snapshot().Invalidations != 1 {
		t.Fatal("expected an invalidation")
	}
	// Next read refills with correct data.
	if n, _ := tier.AssocCount(5, model.AssocLikedBy); n != 101 {
		t.Fatalf("count=%d want 101", n)
	}
}

// countingEngine tracks reads to prove single-flight dedupes them.
type countingEngine struct {
	storage.Engine
	objReads atomic.Int64
}

func (e *countingEngine) ObjectGet(id model.ObjectID) (model.Object, bool, error) {
	e.objReads.Add(1)
	time.Sleep(5 * time.Millisecond) // widen the race window
	return e.Engine.ObjectGet(id)
}

func TestSingleFlightCollapsesMisses(t *testing.T) {
	inner := memstore.New()
	_ = inner.ObjectPut(model.Object{ID: 7, Type: model.TypeUser})
	eng := &countingEngine{Engine: inner}
	tier := New(eng, Config{})

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, ok, err := tier.ObjectGet(7); !ok || err != nil {
				t.Errorf("get failed: %v %v", ok, err)
			}
		}()
	}
	wg.Wait()
	if n := eng.objReads.Load(); n != 1 {
		t.Fatalf("thundering herd hit the store %d times, want 1", n)
	}
	if tier.Snapshot().FlightShared == 0 {
		t.Fatal("expected shared flights")
	}
}

func TestLRUEviction(t *testing.T) {
	eng := memstore.New()
	for i := 1; i <= 100_000; i++ {
		_ = eng.ObjectPut(model.Object{ID: model.ObjectID(i), Type: model.TypeUser})
	}
	tier := New(eng, Config{ObjCapacity: 64}) // tiny: 1 entry per stripe
	for i := 1; i <= 10_000; i++ {
		_, _, _ = tier.ObjectGet(model.ObjectID(i))
	}
	s := tier.Snapshot()
	if s.ObjEvictions == 0 {
		t.Fatal("expected evictions with a tiny cache")
	}
}
