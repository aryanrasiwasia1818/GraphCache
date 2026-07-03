// Package latency wraps any storage.Engine and injects a configurable
// artificial delay per operation.
//
// Why it exists: the built-in engines answer from local memory in
// nanoseconds, but the system GraphCache models (TAO) sits in front of
// MySQL reached over a network — every cache miss costs a real
// round-trip. Wrapping the engine with ~1ms of latency reproduces that
// cost, which is what makes cache hit-rate visible in the benchmark
// numbers instead of hidden by an unrealistically fast "database".
//
// It also counts every operation, so reports can show exactly how many
// reads the cache absorbed versus how many fell through to the store.
// The wrapper is a plain decorator: it implements storage.Engine and can
// wrap any other Engine, including a future Postgres adapter.
package latency

import (
	"sync/atomic"
	"time"

	"graphcache/internal/model"
	"graphcache/internal/storage"
)

// Engine decorates an inner storage.Engine with delay + op counters.
type Engine struct {
	inner  storage.Engine
	delay  atomic.Int64 // nanoseconds per op; 0 = disabled
	reads  atomic.Uint64
	writes atomic.Uint64
}

var _ storage.Engine = (*Engine)(nil)

// Wrap decorates inner. delay <= 0 disables the artificial latency.
func Wrap(inner storage.Engine, delay time.Duration) *Engine {
	e := &Engine{inner: inner}
	e.SetDelay(delay)
	return e
}

// SetDelay changes the simulated round-trip cost at runtime. Bulk loaders
// disable it during seeding, then restore it for the measured phase.
func (e *Engine) SetDelay(d time.Duration) { e.delay.Store(int64(d)) }

// Delay reports the currently configured per-op delay.
func (e *Engine) Delay() time.Duration { return time.Duration(e.delay.Load()) }

// Stats returns cumulative (reads, writes) served by the backing store.
func (e *Engine) Stats() (reads, writes uint64) {
	return e.reads.Load(), e.writes.Load()
}

func (e *Engine) pause() {
	if d := e.delay.Load(); d > 0 {
		time.Sleep(time.Duration(d))
	}
}

func (e *Engine) read()  { e.reads.Add(1); e.pause() }
func (e *Engine) write() { e.writes.Add(1); e.pause() }

func (e *Engine) ObjectGet(id model.ObjectID) (model.Object, bool, error) {
	e.read()
	return e.inner.ObjectGet(id)
}

func (e *Engine) ObjectPut(obj model.Object) error {
	e.write()
	return e.inner.ObjectPut(obj)
}

func (e *Engine) ObjectDelete(id model.ObjectID) error {
	e.write()
	return e.inner.ObjectDelete(id)
}

func (e *Engine) AssocPut(a model.Assoc) error {
	e.write()
	return e.inner.AssocPut(a)
}

func (e *Engine) AssocDelete(id1 model.ObjectID, at model.AssocType, id2 model.ObjectID) (bool, error) {
	e.write()
	return e.inner.AssocDelete(id1, at, id2)
}

func (e *Engine) AssocGet(id1 model.ObjectID, at model.AssocType, id2 model.ObjectID) (model.Assoc, bool, error) {
	e.read()
	return e.inner.AssocGet(id1, at, id2)
}

func (e *Engine) AssocRange(id1 model.ObjectID, at model.AssocType, offset, limit int) ([]model.Assoc, error) {
	e.read()
	return e.inner.AssocRange(id1, at, offset, limit)
}

func (e *Engine) AssocTimeRange(id1 model.ObjectID, at model.AssocType, tmin, tmax int64, limit int) ([]model.Assoc, error) {
	e.read()
	return e.inner.AssocTimeRange(id1, at, tmin, tmax, limit)
}

func (e *Engine) AssocCount(id1 model.ObjectID, at model.AssocType) (int, error) {
	e.read()
	return e.inner.AssocCount(id1, at)
}

func (e *Engine) MaxObjectID() (model.ObjectID, error) {
	return e.inner.MaxObjectID()
}

func (e *Engine) Close() error { return e.inner.Close() }
