package sessions

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Hebi8/hebi8XC/internal/link"
)

// PeerRoutes adds what this node offers other nodes: its feed and the
// messages of its sessions. The mux must only be reachable by nodes in the
// roster.
func (s *Service) PeerRoutes(mux *http.ServeMux) {
	s.searchRoute(mux, true)
	mux.HandleFunc("GET /v1/sessions", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		after, _ := strconv.ParseInt(q.Get("after"), 10, 64)
		pg, err := s.LocalChanges(r.Context(), after, limitParam(q.Get("limit"), MaxPage))
		answer(w, pg, err)
	})
	mux.HandleFunc("GET /v1/sessions/messages", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		after, _ := strconv.ParseInt(q.Get("after"), 10, 64)
		limit := limitParam(q.Get("limit"), MaxPage)
		archive, _ := strconv.ParseBool(q.Get("archive"))
		var pg messagesPage
		var err error
		if archive {
			ifLastID, _ := strconv.ParseInt(q.Get("if_last_id"), 10, 64)
			ifHash := q.Get("if_prefix_hash")
			if after == 0 && ifLastID > 0 && ifHash != "" {
				pg, err = s.LocalArchiveMessagesIfMatch(r.Context(), q.Get("key"), limit, ifLastID, ifHash)
			} else {
				pg, err = s.LocalArchiveMessages(r.Context(), q.Get("key"), after, limit)
			}
		} else {
			pg, err = s.LocalMessages(r.Context(), q.Get("key"), after, limit)
		}
		answer(w, pg, err)
	})
	mux.HandleFunc("GET /v1/archive/sessions", func(w http.ResponseWriter, r *http.Request) {
		if !s.Archive {
			http.NotFound(w, r)
			return
		}
		q := r.URL.Query()
		after, _ := strconv.ParseInt(q.Get("after"), 10, 64)
		pg, err := s.ArchiveChanges(r.Context(), after, limitParam(q.Get("limit"), MaxPage))
		answer(w, pg, err)
	})
	mux.HandleFunc("GET /v1/archive/messages", func(w http.ResponseWriter, r *http.Request) {
		if !s.Archive {
			http.NotFound(w, r)
			return
		}
		q := r.URL.Query()
		after, _ := strconv.ParseInt(q.Get("after"), 10, 64)
		pg, err := s.ArchiveMessages(r.Context(), q.Get("node"), q.Get("key"), after, limitParam(q.Get("limit"), MaxPage))
		answer(w, pg, err)
	})
	mux.HandleFunc("GET /v1/archive/search", func(w http.ResponseWriter, r *http.Request) {
		if !s.Archive {
			http.NotFound(w, r)
			return
		}
		uq := r.URL.Query()
		nodeID := uq.Get("node")
		if nodeID == "" {
			http.Error(w, "node is required", http.StatusBadRequest)
			return
		}
		goneOnly := false
		if uq.Has("gone_only") {
			b, err := strconv.ParseBool(uq.Get("gone_only"))
			if err != nil {
				http.Error(w, "gone_only must be boolean", http.StatusBadRequest)
				return
			}
			goneOnly = b
		}
		q, err := ParseSearch(uq)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
		defer cancel()
		pg, err := s.ArchiveSearch(ctx, nodeID, q, goneOnly)
		answer(w, pg, err)
	})
	mux.HandleFunc("POST /v1/archive/forget", func(w http.ResponseWriter, r *http.Request) {
		uq := r.URL.Query()
		nodeID, key := uq.Get("node"), uq.Get("key")
		if nodeID == "" || key == "" {
			http.Error(w, "node and key are required", http.StatusBadRequest)
			return
		}
		if !s.Archive && nodeID != s.Self.ID {
			http.NotFound(w, r)
			return
		}
		if err := s.ForgetLocal(r.Context(), nodeID, key); err != nil {
			answer(w, nil, err)
			return
		}
		answer(w, map[string]bool{"ok": true}, nil)
	})
	mux.HandleFunc("GET /v1/archive/push/state", func(w http.ResponseWriter, r *http.Request) {
		caller, ok := s.pushCaller(w, r)
		if !ok {
			return
		}
		var after *pushCursor
		q := r.URL.Query()
		if q.Has("after_key") || q.Has("after_updated_at") {
			key := q.Get("after_key")
			if key == "" {
				answerPush(w, nil, pushBadRequestError{"after_key is required with after_updated_at"})
				return
			}
			var updatedAt int64
			if raw := q.Get("after_updated_at"); raw != "" {
				var err error
				updatedAt, err = strconv.ParseInt(raw, 10, 64)
				if err != nil {
					answerPush(w, nil, pushBadRequestError{"after_updated_at is not an integer"})
					return
				}
			}
			after = &pushCursor{UpdatedAt: updatedAt, Key: key}
		}
		callerFidelity := copyFidelityWire
		if v, err := strconv.Atoi(q.Get("fidelity")); err == nil && v >= copyFidelityArchive {
			callerFidelity = copyFidelityArchive
		}
		rep, err := s.pushStateWithFidelity(r.Context(), caller, after, callerFidelity)
		answerPush(w, rep, err)
	})
	mux.HandleFunc("POST /v1/archive/push/sessions", func(w http.ResponseWriter, r *http.Request) {
		caller, ok := s.pushCaller(w, r)
		if !ok {
			return
		}
		var req pushSessionsRequest
		if err := decodePushJSON(w, r, &req); err != nil {
			return
		}
		rep, err := s.AcceptPushSessions(r.Context(), caller, req)
		answerPush(w, rep, err)
	})
	mux.HandleFunc("POST /v1/archive/push/messages", func(w http.ResponseWriter, r *http.Request) {
		caller, ok := s.pushCaller(w, r)
		if !ok {
			return
		}
		var req pushMessagesRequest
		if err := decodePushJSON(w, r, &req); err != nil {
			return
		}
		rep, err := s.AcceptPushMessages(r.Context(), caller, req)
		answerPush(w, rep, err)
	})
}

func (s *Service) pushCaller(w http.ResponseWriter, r *http.Request) (Peer, bool) {
	if !s.Archive {
		http.NotFound(w, r)
		return Peer{}, false
	}
	if s.PeerByKey == nil {
		http.Error(w, "say hello first", http.StatusConflict)
		return Peer{}, false
	}
	key := link.PeerKey(r)
	if len(key) == 0 {
		http.Error(w, "say hello first", http.StatusConflict)
		return Peer{}, false
	}
	caller, ok := s.PeerByKey(key)
	if !ok || caller.ID == "" {
		http.Error(w, "say hello first", http.StatusConflict)
		return Peer{}, false
	}
	if caller.ID == s.Self.ID || (caller.Protocol != 0 && s.Protocol != 0 && caller.Protocol != s.Protocol) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return Peer{}, false
	}
	return caller, true
}

func decodePushJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	err := json.NewDecoder(r.Body).Decode(dst)
	if err == nil {
		return nil
	}
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
		return err
	}
	http.Error(w, "bad request: "+err.Error(), http.StatusBadRequest)
	return err
}

func answerPush(w http.ResponseWriter, v any, err error) {
	var bad pushBadRequestError
	switch {
	case err == nil:
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(v)
	case errors.As(err, &bad):
		http.Error(w, bad.Error(), http.StatusBadRequest)
	case errors.Is(err, ErrFeedChanged):
		http.Error(w, err.Error(), http.StatusConflict)
	default:
		answer(w, v, err)
	}
}

// ControlRoutes adds what the node's own tools ask it: the sessions of the
// whole network, and a session to read.
func (s *Service) ControlRoutes(mux *http.ServeMux) {
	s.ReadRoutes(mux)
	if s.WebchatIngest {
		mux.HandleFunc("POST /v1/sessions/webchat", s.receiveWebchat)
	}
	mux.HandleFunc("POST /v1/sessions/forget", func(w http.ResponseWriter, r *http.Request) {
		uq := r.URL.Query()
		key := uq.Get("key")
		if key == "" {
			http.Error(w, "key is required", http.StatusBadRequest)
			return
		}
		res, err := s.Forget(r.Context(), uq.Get("node"), key)
		answer(w, res, err)
	})
	mux.HandleFunc("GET /v1/sessions/purged", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		pg, err := s.Purged(r.Context(), q.Get("after"), limitParam(q.Get("limit"), MaxPage))
		answer(w, pg, err)
	})
	mux.HandleFunc("GET /v1/sessions/export", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		after, _ := strconv.ParseInt(q.Get("after"), 10, 64)
		options := ExportOptions{Epoch: q.Get("epoch"), After: after, Limit: limitParam(q.Get("limit"), 100)}
		for name, dst := range map[string]**int64{"ack": &options.Ack, "since": &options.Since} {
			if q.Has(name) {
				n, err := strconv.ParseInt(q.Get(name), 10, 64)
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				*dst = &n
			}
		}
		pg, err := s.Export(r.Context(), options)
		answer(w, pg, err)
	})

}

// ReadRoutes exposes only listing and reading, also used by the web interface.
func (s *Service) ReadRoutes(mux *http.ServeMux) {
	s.searchRoute(mux, false)
	mux.HandleFunc("GET /v1/sessions", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		since, _ := strconv.ParseInt(q.Get("since"), 10, 64)
		limit, _ := strconv.Atoi(q.Get("limit"))
		list, err := s.List(r.Context(), Query{
			Node: q.Get("node"), Agent: q.Get("agent"), Project: q.Get("project"),
			Since: since, Text: q["text"], Limit: limit, After: q.Get("after"),
		})
		answer(w, list, err)
	})
	mux.HandleFunc("GET /v1/sessions/messages", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		after, _ := strconv.ParseInt(q.Get("after"), 10, 64)
		ctx := r.Context()
		var reading Reading
		var err error
		if q.Has("around") {
			var id int64
			var before, following int
			var rev *int64
			id, err = strconv.ParseInt(q.Get("around"), 10, 64)
			before, following = 8, 2
			if err == nil && q.Has("before") {
				before, err = strconv.Atoi(q.Get("before"))
			}
			if err == nil && q.Has("after") {
				following, err = strconv.Atoi(q.Get("after"))
			}
			if err == nil && q.Has("rev") {
				var n int64
				n, err = strconv.ParseInt(q.Get("rev"), 10, 64)
				rev = &n
			}
			if err != nil || id < 1 || before < 0 || following < 0 || before >= MaxPage || following > MaxPage-1-before {
				http.Error(w, "around requires a positive id and a window of at most 500 messages", http.StatusBadRequest)
				return
			}
			reading, err = s.Around(ctx, q.Get("node"), q.Get("key"), id, before, following, rev)
		} else {
			reading, err = s.Read(ctx, q.Get("node"), q.Get("key"), after, limitParam(q.Get("limit"), 50))
		}
		if code := Code(err); code != "" {
			w.Header().Set(ErrorHeader, code)
		}
		answer(w, reading, err)
	})
}

func answer(w http.ResponseWriter, v any, err error) {
	var notCached *NotCachedError
	switch {
	case err == nil:
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(v)
	case errors.Is(err, ErrNotFound), errors.Is(err, ErrNoIndex):
		http.Error(w, err.Error(), http.StatusNotFound)
	case errors.As(err, &notCached):
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
	case strings.HasPrefix(err.Error(), "after is not"), strings.HasPrefix(err.Error(), "no node "),
		strings.HasPrefix(err.Error(), "several nodes"):
		http.Error(w, err.Error(), http.StatusBadRequest)
	default:
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (s *Service) searchRoute(mux *http.ServeMux, local bool) {
	mux.HandleFunc("GET /v1/sessions/search", func(w http.ResponseWriter, r *http.Request) {
		q, err := ParseSearch(r.URL.Query())
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		if local {
			pc, stop := context.WithTimeout(ctx, 4*time.Second)
			defer stop()
			pg, err := s.LocalSearch(pc, q)
			answer(w, pg, err)
		} else {
			pg, err := s.Search(ctx, q)
			answer(w, pg, err)
		}
	})
}
