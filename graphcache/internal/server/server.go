// Package server exposes GraphCache over a small JSON/HTTP API.
//
// Consistency is opt-in per client: send an `X-Session-Token` header
// (any string you choose) and all requests carrying that token share one
// read-your-writes session — you will always see your own writes.
// Requests without the header get eventually consistent reads from the
// fastest replica.
package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"sync"

	"graphcache/internal/cluster"
	"graphcache/internal/graph"
	"graphcache/internal/model"
)

// Server routes HTTP requests to the cluster and graph service.
type Server struct {
	svc *graph.Service
	c   *cluster.Cluster

	mu       sync.RWMutex
	sessions map[string]*cluster.Session
}

// New builds the HTTP server around a graph service.
func New(svc *graph.Service) *Server {
	return &Server{svc: svc, c: svc.Cluster(), sessions: make(map[string]*cluster.Session)}
}

// Handler returns the fully-routed http.Handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /metrics", s.handleMetrics)

	mux.HandleFunc("POST /objects", s.handleObjectCreate)
	mux.HandleFunc("GET /objects/{id}", s.handleObjectGet)
	mux.HandleFunc("PUT /objects/{id}", s.handleObjectUpdate)
	mux.HandleFunc("DELETE /objects/{id}", s.handleObjectDelete)

	mux.HandleFunc("POST /assocs", s.handleAssocAdd)
	mux.HandleFunc("DELETE /assocs", s.handleAssocDelete)
	mux.HandleFunc("GET /assocs/range", s.handleAssocRange)
	mux.HandleFunc("GET /assocs/timerange", s.handleAssocTimeRange)
	mux.HandleFunc("GET /assocs/count", s.handleAssocCount)
	mux.HandleFunc("GET /assocs/get", s.handleAssocGet)

	mux.HandleFunc("GET /graph/friends", s.handleFriends)
	mux.HandleFunc("GET /graph/fof", s.handleFoF)
	mux.HandleFunc("GET /graph/likers", s.handleLikers)

	return mux
}

// session resolves the caller's read-your-writes session, if any.
func (s *Server) session(r *http.Request) *cluster.Session {
	token := r.Header.Get("X-Session-Token")
	if token == "" {
		return nil // sessionless: eventually consistent reads
	}
	s.mu.RLock()
	sess, ok := s.sessions[token]
	s.mu.RUnlock()
	if ok {
		return sess
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if sess, ok = s.sessions[token]; !ok {
		sess = s.c.NewSession()
		s.sessions[token] = sess
	}
	return sess
}

// --- objects ---

type objectRequest struct {
	Type model.ObjectType  `json:"type"`
	Data map[string]string `json:"data"`
}

func (s *Server) handleObjectCreate(w http.ResponseWriter, r *http.Request) {
	var req objectRequest
	if !decodeBody(w, r, &req) {
		return
	}
	if req.Type == "" {
		writeErr(w, http.StatusBadRequest, "type is required")
		return
	}
	obj, err := s.c.ObjectAdd(s.session(r), req.Type, req.Data)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, obj)
}

func (s *Server) handleObjectGet(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	obj, found, err := s.c.ObjectGet(s.session(r), id)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !found {
		writeErr(w, http.StatusNotFound, "object not found")
		return
	}
	writeJSON(w, http.StatusOK, obj)
}

func (s *Server) handleObjectUpdate(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	var req objectRequest
	if !decodeBody(w, r, &req) {
		return
	}
	obj, err := s.c.ObjectUpdate(s.session(r), id, req.Data)
	if errors.Is(err, model.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "object not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, obj)
}

func (s *Server) handleObjectDelete(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	if err := s.c.ObjectDelete(s.session(r), id); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// --- associations ---

type assocRequest struct {
	ID1  model.ObjectID    `json:"id1"`
	Type model.AssocType   `json:"type"`
	ID2  model.ObjectID    `json:"id2"`
	Time int64             `json:"time,omitempty"`
	Data map[string]string `json:"data,omitempty"`
}

func (s *Server) handleAssocAdd(w http.ResponseWriter, r *http.Request) {
	var req assocRequest
	if !decodeBody(w, r, &req) {
		return
	}
	if req.ID1 == 0 || req.ID2 == 0 || req.Type == "" {
		writeErr(w, http.StatusBadRequest, "id1, id2 and type are required")
		return
	}
	if err := s.c.AssocAdd(s.session(r), req.ID1, req.Type, req.ID2, req.Time, req.Data); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"status": "created"})
}

func (s *Server) handleAssocDelete(w http.ResponseWriter, r *http.Request) {
	id1, at, ok := queryList(w, r)
	if !ok {
		return
	}
	id2, ok := queryID(w, r, "id2")
	if !ok {
		return
	}
	existed, err := s.c.AssocDelete(s.session(r), id1, at, id2)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !existed {
		writeErr(w, http.StatusNotFound, "assoc not found")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleAssocRange(w http.ResponseWriter, r *http.Request) {
	id1, at, ok := queryList(w, r)
	if !ok {
		return
	}
	offset := queryInt(r, "offset", 0)
	limit := queryInt(r, "limit", 50)
	assocs, err := s.c.AssocRange(s.session(r), id1, at, offset, limit)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"assocs": assocs, "count": len(assocs)})
}

func (s *Server) handleAssocTimeRange(w http.ResponseWriter, r *http.Request) {
	id1, at, ok := queryList(w, r)
	if !ok {
		return
	}
	tmin := queryInt64(r, "tmin", 0)
	tmax := queryInt64(r, "tmax", int64(1)<<62)
	limit := queryInt(r, "limit", 50)
	assocs, err := s.c.AssocTimeRange(s.session(r), id1, at, tmin, tmax, limit)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"assocs": assocs, "count": len(assocs)})
}

func (s *Server) handleAssocCount(w http.ResponseWriter, r *http.Request) {
	id1, at, ok := queryList(w, r)
	if !ok {
		return
	}
	n, err := s.c.AssocCount(s.session(r), id1, at)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"count": n})
}

func (s *Server) handleAssocGet(w http.ResponseWriter, r *http.Request) {
	id1, at, ok := queryList(w, r)
	if !ok {
		return
	}
	id2, ok := queryID(w, r, "id2")
	if !ok {
		return
	}
	a, found, err := s.c.AssocGet(s.session(r), id1, at, id2)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if !found {
		writeErr(w, http.StatusNotFound, "assoc not found")
		return
	}
	writeJSON(w, http.StatusOK, a)
}

// --- graph queries ---

func (s *Server) handleFriends(w http.ResponseWriter, r *http.Request) {
	id, ok := queryID(w, r, "id")
	if !ok {
		return
	}
	assocs, err := s.svc.Friends(s.session(r), id, queryInt(r, "offset", 0), queryInt(r, "limit", 50))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	ids := make([]model.ObjectID, len(assocs))
	for i, a := range assocs {
		ids[i] = a.ID2
	}
	writeJSON(w, http.StatusOK, map[string]any{"friends": ids, "count": len(ids)})
}

func (s *Server) handleFoF(w http.ResponseWriter, r *http.Request) {
	id, ok := queryID(w, r, "id")
	if !ok {
		return
	}
	res, err := s.svc.FriendsOfFriends(s.session(r), id, queryInt(r, "per_hop", 100), queryInt(r, "topk", 10))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"suggestions": res})
}

func (s *Server) handleLikers(w http.ResponseWriter, r *http.Request) {
	id, ok := queryID(w, r, "id")
	if !ok {
		return
	}
	assocs, err := s.svc.Likers(s.session(r), id, queryInt(r, "offset", 0), queryInt(r, "limit", 50))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	ids := make([]model.ObjectID, len(assocs))
	for i, a := range assocs {
		ids[i] = a.ID2
	}
	writeJSON(w, http.StatusOK, map[string]any{"likers": ids, "count": len(ids)})
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.c.Stats())
}

// --- plumbing ---

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func decodeBody(w http.ResponseWriter, r *http.Request, v any) bool {
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return false
	}
	return true
}

func pathID(w http.ResponseWriter, r *http.Request) (model.ObjectID, bool) {
	n, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid object id")
		return 0, false
	}
	return model.ObjectID(n), true
}

func queryID(w http.ResponseWriter, r *http.Request, key string) (model.ObjectID, bool) {
	n, err := strconv.ParseUint(r.URL.Query().Get(key), 10, 64)
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid or missing "+key)
		return 0, false
	}
	return model.ObjectID(n), true
}

// queryList extracts the (id1, type) pair naming an association list.
func queryList(w http.ResponseWriter, r *http.Request) (model.ObjectID, model.AssocType, bool) {
	id1, ok := queryID(w, r, "id1")
	if !ok {
		return 0, "", false
	}
	at := model.AssocType(r.URL.Query().Get("type"))
	if at == "" {
		writeErr(w, http.StatusBadRequest, "type is required")
		return 0, "", false
	}
	return id1, at, true
}

func queryInt(r *http.Request, key string, def int) int {
	if v := r.URL.Query().Get(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func queryInt64(r *http.Request, key string, def int64) int64 {
	if v := r.URL.Query().Get(key); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return n
		}
	}
	return def
}
