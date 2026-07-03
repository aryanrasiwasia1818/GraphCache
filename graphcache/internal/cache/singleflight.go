package cache

import "sync"

// group deduplicates concurrent identical cache-miss fills ("thundering
// herd" protection). When a hot key misses — say a celebrity's friend
// list was just evicted and 500 goroutines ask for it at once — only one
// goroutine performs the expensive backing-store read; the rest block
// briefly and share its result. This is the same idea TAO uses to protect
// MySQL from miss storms on hot objects.
type group[K comparable, V any] struct {
	mu    sync.Mutex
	calls map[K]*call[V]
}

type call[V any] struct {
	wg     sync.WaitGroup
	val    V
	err    error
	shared bool // true if at least one other goroutine joined
}

func newGroup[K comparable, V any]() *group[K, V] {
	return &group[K, V]{calls: make(map[K]*call[V])}
}

// Do executes fn once per key at a time; joiners share the leader's
// result. shared reports whether this goroutine was a joiner.
func (g *group[K, V]) Do(key K, fn func() (V, error)) (v V, err error, shared bool) {
	g.mu.Lock()
	if c, ok := g.calls[key]; ok {
		c.shared = true
		g.mu.Unlock()
		c.wg.Wait()
		return c.val, c.err, true
	}
	c := new(call[V])
	c.wg.Add(1)
	g.calls[key] = c
	g.mu.Unlock()

	c.val, c.err = fn()

	g.mu.Lock()
	delete(g.calls, key)
	g.mu.Unlock()
	c.wg.Done()
	return c.val, c.err, false
}
