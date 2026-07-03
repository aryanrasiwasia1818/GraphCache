// Package graph is the product-facing API: typed social operations
// (users, posts, friendships, likes) expressed as object and association
// calls against the cluster. It contains zero storage or caching logic —
// it demonstrates how a product team would build on the TAO API, and it
// hosts the multi-hop queries (friends-of-friends) that fan out across
// shards.
package graph

import (
	"sort"
	"sync"

	"graphcache/internal/cluster"
	"graphcache/internal/model"
)

// fofFanout bounds the parallel second-hop expansions per traversal.
const fofFanout = 8

// Service wraps a cluster with social-graph verbs.
type Service struct {
	c *cluster.Cluster
}

// New builds the service.
func New(c *cluster.Cluster) *Service { return &Service{c: c} }

// Cluster exposes the underlying cluster (for benchmarks and metrics).
func (s *Service) Cluster() *cluster.Cluster { return s.c }

// CreateUser adds a user object.
func (s *Service) CreateUser(sess *cluster.Session, name string) (model.Object, error) {
	return s.c.ObjectAdd(sess, model.TypeUser, map[string]string{"name": name})
}

// CreatePost adds a post object and wires authored/authored_by edges.
func (s *Service) CreatePost(sess *cluster.Session, author model.ObjectID, text string) (model.Object, error) {
	post, err := s.c.ObjectAdd(sess, model.TypePost, map[string]string{"text": text})
	if err != nil {
		return model.Object{}, err
	}
	if err := s.c.AssocAdd(sess, author, model.AssocAuthored, post.ID, 0, nil); err != nil {
		return model.Object{}, err
	}
	return post, nil
}

// Friend records a (symmetric) friendship.
func (s *Service) Friend(sess *cluster.Session, a, b model.ObjectID) error {
	return s.c.AssocAdd(sess, a, model.AssocFriend, b, 0, nil)
}

// Unfriend removes a friendship (both directions).
func (s *Service) Unfriend(sess *cluster.Session, a, b model.ObjectID) (bool, error) {
	return s.c.AssocDelete(sess, a, model.AssocFriend, b)
}

// Like records user -> post (and the liked_by inverse).
func (s *Service) Like(sess *cluster.Session, user, post model.ObjectID) error {
	return s.c.AssocAdd(sess, user, model.AssocLike, post, 0, nil)
}

// Unlike removes a like.
func (s *Service) Unlike(sess *cluster.Session, user, post model.ObjectID) (bool, error) {
	return s.c.AssocDelete(sess, user, model.AssocLike, post)
}

// Friends returns the newest-first friend edges of a user.
func (s *Service) Friends(sess *cluster.Session, id model.ObjectID, offset, limit int) ([]model.Assoc, error) {
	return s.c.AssocRange(sess, id, model.AssocFriend, offset, limit)
}

// FriendCount returns |friends(id)|.
func (s *Service) FriendCount(sess *cluster.Session, id model.ObjectID) (int, error) {
	return s.c.AssocCount(sess, id, model.AssocFriend)
}

// Likers returns who liked a post, newest first ("who liked post Y").
func (s *Service) Likers(sess *cluster.Session, post model.ObjectID, offset, limit int) ([]model.Assoc, error) {
	return s.c.AssocRange(sess, post, model.AssocLikedBy, offset, limit)
}

// LikeCount returns how many likes a post has.
func (s *Service) LikeCount(sess *cluster.Session, post model.ObjectID) (int, error) {
	return s.c.AssocCount(sess, post, model.AssocLikedBy)
}

// AreFriends checks a single edge.
func (s *Service) AreFriends(sess *cluster.Session, a, b model.ObjectID) (bool, error) {
	_, ok, err := s.c.AssocGet(sess, a, model.AssocFriend, b)
	return ok, err
}

// FoFResult is one friends-of-friends candidate.
type FoFResult struct {
	ID     model.ObjectID `json:"id"`
	Mutual int            `json:"mutual_friends"`
}

// FriendsOfFriends runs the classic 2-hop traversal: gather up to perHop
// newest friends, expand each, and rank candidates by how many mutual
// friends connect them to the source. Direct friends and the source are
// excluded. Every hop is an association range query, so with a warm
// cache the whole traversal usually touches no storage at all.
func (s *Service) FriendsOfFriends(sess *cluster.Session, id model.ObjectID, perHop, topK int) ([]FoFResult, error) {
	if perHop <= 0 {
		perHop = 100
	}
	if topK <= 0 {
		topK = 10
	}
	firstHop, err := s.Friends(sess, id, 0, perHop)
	if err != nil {
		return nil, err
	}
	direct := make(map[model.ObjectID]struct{}, len(firstHop))
	for _, a := range firstHop {
		direct[a.ID2] = struct{}{}
	}

	// Expand the second hop in parallel (bounded fan-out): each expansion
	// is an independent single-shard range query, so this is the same
	// scatter-gather a TAO client would issue.
	var (
		mu       sync.Mutex
		mutual   = make(map[model.ObjectID]int)
		wg       sync.WaitGroup
		firstErr error
		sem      = make(chan struct{}, fofFanout)
	)
	for _, f := range firstHop {
		wg.Add(1)
		sem <- struct{}{}
		go func(fid model.ObjectID) {
			defer func() { <-sem; wg.Done() }()
			second, err := s.Friends(sess, fid, 0, perHop)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
				return
			}
			for _, a := range second {
				if a.ID2 == id {
					continue
				}
				if _, isDirect := direct[a.ID2]; isDirect {
					continue
				}
				mutual[a.ID2]++
			}
		}(f.ID2)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	out := make([]FoFResult, 0, len(mutual))
	for cand, n := range mutual {
		out = append(out, FoFResult{ID: cand, Mutual: n})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Mutual != out[j].Mutual {
			return out[i].Mutual > out[j].Mutual
		}
		return out[i].ID < out[j].ID
	})
	if len(out) > topK {
		out = out[:topK]
	}
	return out, nil
}
