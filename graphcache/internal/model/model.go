// Package model defines the core data model of GraphCache: typed objects
// (the nodes of the social graph) and typed, directed associations (the
// edges). This is TAO's exact abstraction — everything in the graph is
// either an object or an association between two objects.
package model

import (
	"errors"
	"fmt"
	"time"
)

// ObjectID uniquely identifies an object across the whole cluster.
// IDs are assigned by the cluster and embed no shard information;
// placement is derived by hashing the ID (see cluster.Router).
type ObjectID uint64

// ObjectType classifies an object ("user", "post", "comment", ...).
type ObjectType string

// AssocType classifies a directed edge ("friend", "like", "authored", ...).
type AssocType string

// Well-known object types used by the graph service and the demo data set.
const (
	TypeUser ObjectType = "user"
	TypePost ObjectType = "post"
)

// Well-known association types. Each type may declare an inverse: writing
// A --like--> B also writes B --liked_by--> A so both directions of a
// relationship can be queried efficiently (exactly as TAO does).
const (
	AssocFriend     AssocType = "friend"   // symmetric: inverse is itself
	AssocLike       AssocType = "like"     // user -> post
	AssocLikedBy    AssocType = "liked_by" // post -> user
	AssocAuthored   AssocType = "authored" // user -> post
	AssocAuthoredBy AssocType = "authored_by"
	AssocComment    AssocType = "comment" // user -> post
	AssocCommentBy  AssocType = "commented_by"
	AssocFollow     AssocType = "follows"
	AssocFollowedBy AssocType = "followed_by"
)

// Inverses maps an association type to its inverse type. Types missing
// from this map are written in one direction only.
var Inverses = map[AssocType]AssocType{
	AssocFriend:     AssocFriend, // friendship is symmetric
	AssocLike:       AssocLikedBy,
	AssocLikedBy:    AssocLike,
	AssocAuthored:   AssocAuthoredBy,
	AssocAuthoredBy: AssocAuthored,
	AssocComment:    AssocCommentBy,
	AssocCommentBy:  AssocComment,
	AssocFollow:     AssocFollowedBy,
	AssocFollowedBy: AssocFollow,
}

// Object is a node in the graph: a typed record with a small key/value
// payload. Payload maps are treated as immutable once stored — writers
// always attach a fresh map — so readers may share them without locking.
type Object struct {
	ID        ObjectID          `json:"id"`
	Type      ObjectType        `json:"type"`
	Data      map[string]string `json:"data,omitempty"`
	CreatedAt int64             `json:"created_at"` // unix microseconds
	UpdatedAt int64             `json:"updated_at"` // unix microseconds
}

// Assoc is a directed edge (id1) --type--> (id2). Time orders an
// association list; range queries return newest-first, which is why hot
// queries like "most recent likes on this post" are cheap.
type Assoc struct {
	ID1  ObjectID          `json:"id1"`
	Type AssocType         `json:"type"`
	ID2  ObjectID          `json:"id2"`
	Time int64             `json:"time"` // unix microseconds
	Data map[string]string `json:"data,omitempty"`
}

// AssocKey identifies one association list: every edge that starts at ID1
// with type Type. Association lists are the unit of caching and of range
// queries ("friends of X" is the list {X, friend}).
type AssocKey struct {
	ID1  ObjectID
	Type AssocType
}

func (k AssocKey) String() string {
	return fmt.Sprintf("%d/%s", k.ID1, k.Type)
}

// Now returns the current time in unix microseconds, the timestamp
// resolution used throughout GraphCache.
func Now() int64 {
	return time.Now().UnixMicro()
}

// Sentinel errors shared across layers.
var (
	ErrNotFound    = errors.New("graphcache: not found")
	ErrInvalidArg  = errors.New("graphcache: invalid argument")
	ErrShardClosed = errors.New("graphcache: shard is shut down")
)
