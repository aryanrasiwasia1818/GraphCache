// Package storage defines the Engine interface — the contract between
// GraphCache's cache/shard layers and any backing store.
//
// The cache tier only ever talks to this interface, so backends are fully
// pluggable: the built-in engines are a striped in-memory store (memstore)
// and a durable write-ahead-log engine (disklog). A Postgres or MySQL
// adapter is a matter of implementing these ~10 methods; nothing above
// this layer would change. This mirrors TAO, which is a caching layer
// over sharded MySQL.
package storage

import "graphcache/internal/model"

// Engine is the persistence contract. Implementations must be safe for
// concurrent use.
//
// Ordering contract: AssocRange and AssocTimeRange return associations
// sorted by (Time, ID2) descending — newest first — which is the order
// social queries want ("latest likes", "recent comments").
type Engine interface {
	// ObjectGet returns the object, or ok=false if it does not exist.
	ObjectGet(id model.ObjectID) (obj model.Object, ok bool, err error)
	// ObjectPut inserts or replaces an object.
	ObjectPut(obj model.Object) error
	// ObjectDelete removes an object. Deleting a missing object is a no-op.
	ObjectDelete(id model.ObjectID) error

	// AssocPut inserts or replaces the edge (a.ID1, a.Type, a.ID2).
	AssocPut(a model.Assoc) error
	// AssocDelete removes an edge; ok reports whether it existed.
	AssocDelete(id1 model.ObjectID, at model.AssocType, id2 model.ObjectID) (ok bool, err error)
	// AssocGet fetches a specific edge.
	AssocGet(id1 model.ObjectID, at model.AssocType, id2 model.ObjectID) (a model.Assoc, ok bool, err error)
	// AssocRange returns up to limit edges of the list (id1, at),
	// newest first, skipping offset edges.
	AssocRange(id1 model.ObjectID, at model.AssocType, offset, limit int) ([]model.Assoc, error)
	// AssocTimeRange returns up to limit edges with Time in [tmin, tmax],
	// newest first.
	AssocTimeRange(id1 model.ObjectID, at model.AssocType, tmin, tmax int64, limit int) ([]model.Assoc, error)
	// AssocCount returns the size of the list (id1, at).
	AssocCount(id1 model.ObjectID, at model.AssocType) (int, error)

	// MaxObjectID returns the highest object ID ever stored (0 if none).
	// The cluster uses it to resume ID allocation after a restart.
	MaxObjectID() (model.ObjectID, error)

	// Close flushes and releases resources.
	Close() error
}
