package sessions

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/Hebi8/hebi8XC/internal/link"
)

const (
	pushDraftTTL  = 10 * time.Minute
	maxPushDrafts = 256
	maxPushResets = 8
)

// Variables so deterministic tests can exercise batching and pacing bounds.
var (
	maxPushBatch           = 64
	maxPushPerRound        = 50
	maxPushBatchesPerRound = 4
	pushRoundBudget        = 20 * time.Second
)

type pushCursor struct {
	UpdatedAt int64  `json:"updated_at"`
	Key       string `json:"key"`
}

type pushCursorEntry struct {
	cursor  pushCursor
	savedAt time.Time
}

func cursorAfter(a, b pushCursor) bool {
	return a.UpdatedAt < b.UpdatedAt || (a.UpdatedAt == b.UpdatedAt && a.Key > b.Key)
}

func pushStatePath(after *pushCursor) string {
	if after == nil || after.Key == "" {
		return "/v1/archive/push/state"
	}
	return "/v1/archive/push/state?after_updated_at=" + strconv.FormatInt(after.UpdatedAt, 10) +
		"&after_key=" + url.QueryEscape(after.Key)
}

type pushCandidate struct {
	Key       string `json:"key"`
	Rev       int64  `json:"rev"`
	UpdatedAt int64  `json:"updated_at,omitempty"`
}

type pushStateReply struct {
	Epoch          string          `json:"epoch"`
	Cursor         int64           `json:"cursor"`
	Synced         bool            `json:"synced"`
	Paged          bool            `json:"paged,omitempty"`
	Candidates     []pushCandidate `json:"candidates"`
	MoreCandidates bool            `json:"more_candidates,omitempty"`
	Next           *pushCursor     `json:"next,omitempty"`
}

type pushSessionsRequest struct {
	Epoch   string   `json:"epoch"`
	After   int64    `json:"after"`
	Reset   bool     `json:"reset,omitempty"`
	Changes []Change `json:"changes"`
	More    bool     `json:"more"`
}

type pushSessionsReply struct {
	Epoch  string `json:"epoch"`
	Cursor int64  `json:"cursor"`
	Reset  bool   `json:"reset,omitempty"`
}

type pushMessagesRequest struct {
	Key            string    `json:"key"`
	Page           int       `json:"page"`
	Gen            int64     `json:"gen,omitempty"`
	Epoch          string    `json:"epoch"`
	Rev            int64     `json:"rev"`
	Format         int       `json:"format,omitempty"`
	StructureLevel *int      `json:"structure_level,omitempty"`
	Messages       []Message `json:"messages"`
	More           bool      `json:"more"`
}

type pushMessagesReply struct {
	OK           bool  `json:"ok"`
	Gen          int64 `json:"gen,omitempty"`
	Done         bool  `json:"done"`
	AlreadyFresh bool  `json:"already_fresh,omitempty"`
}

type pushDraft struct {
	gen          int64
	page         int
	epoch        string
	rev          int64
	lastID       int64
	format       int
	level        *int
	size         int
	writtenBytes int64
	updatedAt    time.Time
}

type expiredDraft struct {
	key [2]string
	gen int64
}

type pushBadRequestError struct {
	msg string
}

func (e pushBadRequestError) Error() string { return e.msg }

type pushLocalError struct {
	err error
}

func (e *pushLocalError) Error() string { return e.err.Error() }
func (e *pushLocalError) Unwrap() error { return e.err }

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// PushMore reports whether the last Round left more outbound archive push work
// pending so the caller can schedule a short continuation round.
func (s *Service) PushMore() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pushMore
}

func (s *Service) setPushMore(more bool) {
	s.mu.Lock()
	s.pushMore = more
	s.mu.Unlock()
}

func (s *Service) getPushCursor(peerID string) *pushCursor {
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.pushCursors[peerID]
	if !ok || now.Sub(entry.savedAt) >= Interval {
		delete(s.pushCursors, peerID)
		return nil
	}
	c := entry.cursor
	return &c
}

func (s *Service) setPushCursor(peerID string, c pushCursor) {
	now := s.now()
	s.mu.Lock()
	if s.pushCursors == nil {
		s.pushCursors = make(map[string]pushCursorEntry)
	}
	s.pushCursors[peerID] = pushCursorEntry{cursor: c, savedAt: now}
	s.mu.Unlock()
}

func (s *Service) clearPushCursor(peerID string) {
	s.mu.Lock()
	delete(s.pushCursors, peerID)
	s.mu.Unlock()
}

func (s *Service) setProbed(node, key string, rev int64) {
	s.mu.Lock()
	if s.probed == nil {
		s.probed = map[[2]string]int64{}
	}
	s.probed[[2]string{node, key}] = rev
	s.mu.Unlock()
}

func (s *Service) updatePushProbed(node, key string, rev int64, format int, level *int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if format < 1 || level == nil {
		if s.probed == nil {
			s.probed = map[[2]string]int64{}
		}
		s.probed[[2]string{node, key}] = rev
	} else {
		delete(s.probed, [2]string{node, key})
	}
}

func (s *Service) sweepPushDraftsLocked(now time.Time) []expiredDraft {
	var expired []expiredDraft
	for k, d := range s.pushDrafts {
		if now.Sub(d.updatedAt) > pushDraftTTL {
			delete(s.pushDrafts, k)
			expired = append(expired, expiredDraft{key: k, gen: d.gen})
		}
	}
	return expired
}

// dropDrafts removes uncommitted staged message rows for expired or evicted
// drafts. When the caller already holds lockCopy for heldKey, that key is
// dropped directly; all other keys use non-blocking tryLockEvict so active
// writers and readers are never disturbed.
func (s *Service) dropDrafts(ctx context.Context, heldKey [2]string, drafts []expiredDraft) {
	if len(drafts) == 0 || s.Store == nil {
		return
	}
	dropCtx := context.WithoutCancel(ctx)
	for _, d := range drafts {
		if heldKey[0] != "" && d.key == heldKey {
			_ = s.Store.DropStagedCopy(dropCtx, d.key[0], d.key[1], d.gen)
			continue
		}
		unlock, ok := s.tryLockEvict(d.key[0], d.key[1])
		if !ok {
			continue
		}
		_ = s.Store.DropStagedCopy(dropCtx, d.key[0], d.key[1], d.gen)
		unlock()
	}
}

func (s *Service) sweepExpiredPushDrafts(ctx context.Context) {
	now := s.now()
	s.mu.Lock()
	expired := s.sweepPushDraftsLocked(now)
	s.mu.Unlock()
	s.dropDrafts(ctx, [2]string{}, expired)
}

// hasActivePushDraft reports whether a non-expired multi-page push draft is
// staged for (node, key). Caller must hold lockCopy(node, key).
func (s *Service) hasActivePushDraft(ctx context.Context, node, key string) bool {
	k := [2]string{node, key}
	now := s.now()
	s.mu.Lock()
	expired := s.sweepPushDraftsLocked(now)
	_, ok := s.pushDrafts[k]
	s.mu.Unlock()
	s.dropDrafts(ctx, k, expired)
	return ok
}

func (s *Service) getPushDraft(ctx context.Context, k [2]string) (pushDraft, bool) {
	now := s.now()
	s.mu.Lock()
	expired := s.sweepPushDraftsLocked(now)
	d, ok := s.pushDrafts[k]
	if ok {
		d.level = cloneIntPtr(d.level)
	}
	s.mu.Unlock()
	s.dropDrafts(ctx, k, expired)
	return d, ok
}

func (s *Service) savePushDraft(ctx context.Context, k [2]string, d pushDraft) {
	now := s.now()
	s.mu.Lock()
	if s.pushDrafts == nil {
		s.pushDrafts = make(map[[2]string]pushDraft)
	}
	removed := s.sweepPushDraftsLocked(now)
	if _, exists := s.pushDrafts[k]; !exists {
		for len(s.pushDrafts) >= maxPushDrafts {
			var oldestKey [2]string
			var oldestTime time.Time
			var oldestGen int64
			first := true
			for dk, dv := range s.pushDrafts {
				if first || dv.updatedAt.Before(oldestTime) {
					oldestKey, oldestTime, oldestGen, first = dk, dv.updatedAt, dv.gen, false
				}
			}
			delete(s.pushDrafts, oldestKey)
			removed = append(removed, expiredDraft{key: oldestKey, gen: oldestGen})
		}
	}
	d.level = cloneIntPtr(d.level)
	s.pushDrafts[k] = d
	s.mu.Unlock()
	s.dropDrafts(ctx, k, removed)
}

// discardPushDraft abandons any unfinished draft for k and drops its staged
// rows. Caller must hold lockCopy(k[0], k[1]).
func (s *Service) discardPushDraft(ctx context.Context, k [2]string) {
	s.mu.Lock()
	d, ok := s.pushDrafts[k]
	if ok {
		delete(s.pushDrafts, k)
	}
	s.mu.Unlock()
	if ok {
		s.dropDrafts(ctx, k, []expiredDraft{{key: k, gen: d.gen}})
	}
}

func (s *Service) deletePushDraft(k [2]string) {
	s.mu.Lock()
	delete(s.pushDrafts, k)
	s.mu.Unlock()
}

func (s *Service) deletePushDraftsForNode(node string) {
	s.mu.Lock()
	for k := range s.pushDrafts {
		if k[0] == node {
			delete(s.pushDrafts, k)
		}
	}
	s.mu.Unlock()
}

func cloneIntPtr(p *int) *int {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// PushState serves GET /v1/archive/push/state on an archive node for the
// authenticated calling peer.
func (s *Service) PushState(ctx context.Context, caller Peer, after *pushCursor) (pushStateReply, error) {
	if !s.Archive {
		return pushStateReply{}, ErrNotFound
	}
	if caller.ID == "" || caller.ID == s.Self.ID {
		return pushStateReply{}, pushBadRequestError{"invalid caller"}
	}
	s.sweepExpiredPushDrafts(ctx)
	feed, rows, err := s.Store.PushState(ctx, caller.ID, after)
	if err != nil {
		return pushStateReply{}, err
	}

	s.mu.Lock()
	var probed map[string]int64
	if len(s.probed) > 0 {
		probed = make(map[string]int64)
		for k, rev := range s.probed {
			if k[0] == caller.ID {
				probed[k[1]] = rev
			}
		}
	}
	s.mu.Unlock()

	batch := maxPushBatch
	if batch < 1 {
		batch = 1
	}
	cands := make([]pushCandidate, 0, min(len(rows), batch))
	more := false
	for _, r := range rows {
		epochMismatch := r.NodeEpoch != "" && r.CopyEpoch != r.NodeEpoch
		fresh := r.HasCopy && r.CopyRev >= r.Rev && !epochMismatch
		probedRev, wasProbed := probed[r.Key]
		needsFormat := r.HasCopy && (r.Format < 1 || r.StructureLevel == nil) && (!wasProbed || probedRev != r.Rev)
		if fresh && !needsFormat {
			continue
		}
		if len(cands) >= batch {
			more = true
			break
		}
		cands = append(cands, pushCandidate{Key: r.Key, Rev: r.Rev, UpdatedAt: r.UpdatedAt})
	}
	var next *pushCursor
	if more && len(cands) > 0 {
		last := cands[len(cands)-1]
		next = &pushCursor{UpdatedAt: last.UpdatedAt, Key: last.Key}
	}
	return pushStateReply{
		Epoch:          feed.Epoch,
		Cursor:         feed.Cursor,
		Synced:         !feed.SyncedAt.IsZero(),
		Paged:          true,
		Candidates:     cands,
		MoreCandidates: more,
		Next:           next,
	}, nil
}

// AcceptPushSessions serves POST /v1/archive/push/sessions on an archive node.
// Caller identity is strictly bound to caller.ID from mTLS PeerByKey.
func (s *Service) AcceptPushSessions(ctx context.Context, caller Peer, req pushSessionsRequest) (pushSessionsReply, error) {
	if !s.Archive {
		return pushSessionsReply{}, ErrNotFound
	}
	if caller.ID == "" || caller.ID == s.Self.ID {
		return pushSessionsReply{}, pushBadRequestError{"invalid caller"}
	}
	if req.Epoch == "" || req.After < 0 || len(req.Changes) > MaxPage || (req.Reset && req.After != 0) {
		return pushSessionsReply{}, pushBadRequestError{"the request is not a valid page of a session feed"}
	}
	next := req.After
	for _, c := range req.Changes {
		if c.Key == "" {
			return pushSessionsReply{}, pushBadRequestError{"feed change is missing key"}
		}
		if c.Rev <= next {
			return pushSessionsReply{}, pushBadRequestError{"the feed does not go forward"}
		}
		next = c.Rev
	}

	s.pulling.Lock()
	defer s.pulling.Unlock()

	feed, err := s.Store.Feed(ctx, caller.ID)
	if err != nil {
		return pushSessionsReply{}, err
	}
	forceReset := false
	if req.Epoch != feed.Epoch {
		s.deletePushDraftsForNode(caller.ID)
		if req.After != 0 {
			if feed.Cursor != 0 || feed.Epoch != "" {
				if err := s.Store.applyRemote(ctx, caller.ID, caller.Name, req.Epoch, nil, 0, false, true, false); err != nil {
					return pushSessionsReply{}, err
				}
				if err := s.Store.EnsureArchiveRevs(ctx, s.Self.ID); err != nil {
					return pushSessionsReply{}, err
				}
				return pushSessionsReply{Epoch: req.Epoch, Cursor: 0, Reset: true}, nil
			}
			return pushSessionsReply{Epoch: feed.Epoch, Cursor: 0, Reset: true}, nil
		}
	} else if req.Reset {
		s.deletePushDraftsForNode(caller.ID)
		forceReset = true
	} else if req.After != feed.Cursor {
		return pushSessionsReply{Epoch: feed.Epoch, Cursor: feed.Cursor, Reset: true}, nil
	}

	done := !req.More || len(req.Changes) == 0
	if err := s.Store.applyRemote(ctx, caller.ID, caller.Name, req.Epoch, req.Changes, next, done, true, forceReset); err != nil {
		return pushSessionsReply{}, err
	}
	if err := s.Store.EnsureArchiveRevs(ctx, s.Self.ID); err != nil {
		return pushSessionsReply{}, err
	}
	return pushSessionsReply{Epoch: req.Epoch, Cursor: next}, nil
}

// AcceptPushMessages serves POST /v1/archive/push/messages on an archive node.
// Multi-page copies stream one page at a time under a per-key lock without
// holding locks across HTTP requests.
func (s *Service) AcceptPushMessages(ctx context.Context, caller Peer, req pushMessagesRequest) (pushMessagesReply, error) {
	if !s.Archive {
		return pushMessagesReply{}, ErrNotFound
	}
	if caller.ID == "" || caller.ID == s.Self.ID {
		return pushMessagesReply{}, pushBadRequestError{"invalid caller"}
	}
	if req.Key == "" || req.Epoch == "" || req.Rev <= 0 || req.Page < 0 || req.Page >= maxCopyPages || len(req.Messages) > MaxPage {
		return pushMessagesReply{}, pushBadRequestError{"the request is not a valid page of a session"}
	}
	if req.Page > 0 && req.Gen <= 0 {
		return pushMessagesReply{}, pushBadRequestError{"missing generation on continuation page"}
	}

	defer s.lockCopy(caller.ID, req.Key)()
	draftKey := [2]string{caller.ID, req.Key}

	if req.Page == 0 {
		s.discardPushDraft(ctx, draftKey)
		live, msgCount, err := s.Store.liveInEpoch(ctx, caller.ID, req.Key, req.Epoch)
		if err != nil {
			return pushMessagesReply{}, err
		}
		if !live {
			return pushMessagesReply{}, ErrFeedChanged
		}
		have, cached, err := s.Store.Cached(ctx, caller.ID, req.Key)
		if err != nil {
			return pushMessagesReply{}, err
		}
		// Never overwrite an existing non-empty copy with a 0-message push when
		// the session on record still reports messages > 0 (e.g. origin source
		// cleaned up the session before its next feed sync).
		if len(req.Messages) == 0 && !req.More && cached && msgCount > 0 {
			nonEmpty, err := s.Store.hasCopyMessages(ctx, caller.ID, req.Key, have.gen)
			if err != nil {
				return pushMessagesReply{}, err
			}
			if nonEmpty {
				return pushMessagesReply{}, ErrFeedChanged
			}
		}
		noUpgrade := req.Format <= have.Format &&
			(have.StructureLevel != nil || req.StructureLevel == nil) &&
			(have.StructureLevel == nil || req.StructureLevel == nil || *req.StructureLevel <= *have.StructureLevel)
		if cached && have.Epoch == req.Epoch && (have.Rev > req.Rev || (have.Rev == req.Rev && have.Complete && noUpgrade)) {
			if have.Format < 1 || have.StructureLevel == nil {
				s.setProbed(caller.ID, req.Key, req.Rev)
			}
			return pushMessagesReply{OK: true, Done: true, AlreadyFresh: true}, nil
		}

		gen, err := s.Store.NewCopy(ctx, caller.ID, req.Key)
		if err != nil {
			return pushMessagesReply{}, err
		}
		var lastID int64
		size := 0
		writtenBytes := int64(0)
		cutAtMax := false
		keep := make([]Message, 0, len(req.Messages))
		for _, m := range req.Messages {
			if m.ID <= lastID {
				s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, gen)
				return pushMessagesReply{}, pushBadRequestError{"the session does not go forward"}
			}
			lastID = m.ID
			m = clampMessage(m)
			ms := MessageSize(m)
			if size += ms; size > maxCopyBytes {
				cutAtMax = true
				break
			}
			writtenBytes += int64(ms)
			keep = append(keep, m)
		}
		if len(keep) > 0 {
			if err := s.Store.AddToCopy(ctx, caller.ID, req.Key, gen, keep); err != nil {
				s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, gen)
				return pushMessagesReply{}, err
			}
		}

		done := !req.More || len(req.Messages) == 0 || cutAtMax || req.Page == maxCopyPages-1
		if done {
			complete := !cutAtMax && (!req.More || len(req.Messages) == 0)
			if err := s.Store.useCopy(ctx, caller.ID, req.Key, req.Epoch, gen, req.Rev, complete, req.Format, req.StructureLevel, writtenBytes, false); err != nil {
				s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, gen)
				return pushMessagesReply{}, err
			}
			s.updatePushProbed(caller.ID, req.Key, req.Rev, req.Format, req.StructureLevel)
			return pushMessagesReply{OK: true, Gen: gen, Done: true}, nil
		}

		s.savePushDraft(ctx, draftKey, pushDraft{
			gen:          gen,
			page:         0,
			epoch:        req.Epoch,
			rev:          req.Rev,
			lastID:       lastID,
			format:       req.Format,
			level:        cloneIntPtr(req.StructureLevel),
			size:         size,
			writtenBytes: writtenBytes,
			updatedAt:    s.now(),
		})
		return pushMessagesReply{OK: true, Gen: gen, Done: false}, nil
	}

	// Continuation page (req.Page > 0).
	draft, ok := s.getPushDraft(ctx, draftKey)
	if !ok || draft.gen != req.Gen || req.Page != draft.page+1 || draft.epoch != req.Epoch || draft.rev != req.Rev {
		if ok && draft.gen == req.Gen {
			s.deletePushDraft(draftKey)
			s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, draft.gen)
		}
		return pushMessagesReply{}, ErrFeedChanged
	}
	live, _, err := s.Store.liveInEpoch(ctx, caller.ID, req.Key, draft.epoch)
	if err != nil {
		return pushMessagesReply{}, err
	}
	valid := false
	if live {
		valid, err = s.Store.stagedCopyValid(ctx, caller.ID, req.Key, draft.gen, draft.lastID)
		if err != nil {
			return pushMessagesReply{}, err
		}
	}
	if !live || !valid {
		s.deletePushDraft(draftKey)
		s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, draft.gen)
		return pushMessagesReply{}, ErrFeedChanged
	}

	lastID := draft.lastID
	size := draft.size
	writtenBytes := draft.writtenBytes
	cutAtMax := false
	keep := make([]Message, 0, len(req.Messages))
	for _, m := range req.Messages {
		if m.ID <= lastID {
			s.deletePushDraft(draftKey)
			s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, draft.gen)
			return pushMessagesReply{}, pushBadRequestError{"the session does not go forward"}
		}
		lastID = m.ID
		m = clampMessage(m)
		ms := MessageSize(m)
		if size += ms; size > maxCopyBytes {
			cutAtMax = true
			break
		}
		writtenBytes += int64(ms)
		keep = append(keep, m)
	}
	if len(keep) > 0 {
		if err := s.Store.AddToCopy(ctx, caller.ID, req.Key, draft.gen, keep); err != nil {
			s.deletePushDraft(draftKey)
			s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, draft.gen)
			return pushMessagesReply{}, err
		}
	}

	format := min(draft.format, req.Format)
	var level *int
	if draft.level != nil && req.StructureLevel != nil {
		v := min(*draft.level, *req.StructureLevel)
		level = &v
	}

	done := !req.More || len(req.Messages) == 0 || cutAtMax || req.Page == maxCopyPages-1
	if done {
		s.deletePushDraft(draftKey)
		complete := !cutAtMax && (!req.More || len(req.Messages) == 0)
		if err := s.Store.useCopy(ctx, caller.ID, req.Key, draft.epoch, draft.gen, draft.rev, complete, format, level, writtenBytes, false); err != nil {
			s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, draft.gen)
			return pushMessagesReply{}, err
		}
		s.updatePushProbed(caller.ID, req.Key, draft.rev, format, level)
		return pushMessagesReply{OK: true, Gen: draft.gen, Done: true}, nil
	}

	draft.page = req.Page
	draft.lastID = lastID
	draft.format = format
	draft.level = level
	draft.size = size
	draft.writtenBytes = writtenBytes
	draft.updatedAt = s.now()
	s.savePushDraft(ctx, draftKey, draft)
	return pushMessagesReply{OK: true, Gen: draft.gen, Done: false}, nil
}

func isPushUnsupported(err error) bool {
	var st *link.StatusError
	return (errors.As(err, &st) && st.Status == http.StatusNotFound) || errors.Is(err, ErrNotFound)
}

// PushArchive incrementally pushes this node's local feed and unmirrored or
// updated session transcripts to an online compatible archive peer. It returns
// more=true when additional sessions remain for a quick continuation round.
// If an older archive peer returns 404 on /v1/archive/push/state, PushArchive
// treats push as unsupported and returns (false, nil).
func (s *Service) PushArchive(ctx context.Context, p Peer) (bool, error) {
	if s.Source == nil || s.Post == nil {
		return false, nil
	}
	localEpoch, err := s.Store.Epoch()
	if err != nil {
		return false, err
	}
	localMaxRev, err := s.Store.MaxRev(ctx, s.Self.ID)
	if err != nil {
		return false, err
	}

	cur := s.getPushCursor(p.ID)
	var state pushStateReply
	if err := s.Fetch(ctx, p, pushStatePath(cur), &state); err != nil {
		if isPushUnsupported(err) {
			s.clearPushCursor(p.ID)
			return false, nil
		}
		return false, err
	}

	feedPushed := false
	needReset := state.Epoch == localEpoch && localMaxRev < state.Cursor
	needFeed := state.Epoch != localEpoch || !state.Synced || state.Cursor < localMaxRev || needReset
	if needFeed {
		cursor := state.Cursor
		sendReset := false
		if state.Epoch != localEpoch {
			cursor = 0
			cur = nil
			s.clearPushCursor(p.ID)
		} else if needReset {
			cursor = 0
			sendReset = true
			cur = nil
			s.clearPushCursor(p.ID)
		}
		feedMore := false
		resets := 0
		for range maxPullPages {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			pg, err := s.LocalChanges(ctx, cursor, MaxPage)
			if err != nil {
				return false, err
			}
			if pg.Epoch != localEpoch {
				s.clearPushCursor(p.ID)
				return true, nil
			}
			req := pushSessionsRequest{
				Epoch:   pg.Epoch,
				After:   cursor,
				Reset:   sendReset,
				Changes: pg.Changes,
				More:    pg.More,
			}
			sendReset = false
			var rep pushSessionsReply
			if err := s.Post(ctx, p, "/v1/archive/push/sessions", req, &rep); err != nil {
				if isPushUnsupported(err) {
					s.clearPushCursor(p.ID)
					return false, nil
				}
				return false, err
			}
			feedPushed = true
			if rep.Reset {
				resets++
				if resets > maxPushResets {
					return false, errors.New("archive push reset loop")
				}
				if rep.Epoch != "" && rep.Epoch != localEpoch {
					cursor = 0
				} else {
					cursor = rep.Cursor
				}
				feedMore = true
				continue
			}
			resets = 0
			cursor = rep.Cursor
			if !pg.More || len(pg.Changes) == 0 {
				feedMore = false
				break
			}
			feedMore = true
		}
		if feedMore {
			return true, nil
		}
	}

	if feedPushed {
		if err := s.Fetch(ctx, p, pushStatePath(cur), &state); err != nil {
			if isPushUnsupported(err) {
				s.clearPushCursor(p.ID)
				return false, nil
			}
			return false, err
		}
	}

	pushed := 0
	attempted := 0
	start := s.now()
	maxBatches := maxPushBatchesPerRound
	if maxBatches < 1 {
		maxBatches = 1
	}
	for batch := 0; ; batch++ {
		if len(state.Candidates) == 0 {
			s.clearPushCursor(p.ID)
			return false, nil
		}
		for i, cand := range state.Candidates {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			if pushed >= maxPushPerRound || (attempted > 0 && pushRoundBudget > 0 && s.now().Sub(start) >= pushRoundBudget) {
				if state.Paged {
					nextCur := cur
					if i > 0 {
						prev := state.Candidates[i-1]
						c := pushCursor{UpdatedAt: prev.UpdatedAt, Key: prev.Key}
						nextCur = &c
					}
					if nextCur != nil && (cur == nil || i == 0 || cursorAfter(*nextCur, *cur)) {
						s.setPushCursor(p.ID, *nextCur)
						return true, nil
					}
				}
				s.clearPushCursor(p.ID)
				return pushed > 0, nil
			}
			attempted++
			alreadyFresh, err := s.pushOneSession(ctx, p, cand)
			if err != nil {
				if errors.Is(err, ErrNotFound) || errors.Is(err, ErrFeedChanged) {
					continue
				}
				var st *link.StatusError
				if errors.As(err, &st) {
					switch st.Status {
					case http.StatusNotFound:
						s.clearPushCursor(p.ID)
						return false, nil
					case http.StatusConflict:
						continue
					case http.StatusBadRequest, http.StatusRequestEntityTooLarge:
						s.say(slog.LevelWarn, "push "+p.ID+" "+cand.Key, fmt.Sprintf("push %s to %s failed: %v", cand.Key, p.Name, err))
						continue
					}
				}
				var localErr *pushLocalError
				if errors.As(err, &localErr) {
					s.say(slog.LevelWarn, "push "+p.ID+" "+cand.Key, fmt.Sprintf("push %s to %s failed: %v", cand.Key, p.Name, err))
					continue
				}
				return false, err
			}
			s.say(slog.LevelInfo, "push "+p.ID+" "+cand.Key, "")
			if !alreadyFresh {
				pushed++
			}
		}

		if !state.MoreCandidates {
			s.clearPushCursor(p.ID)
			return false, nil
		}
		if !state.Paged || state.Next == nil || (cur != nil && !cursorAfter(*state.Next, *cur)) {
			s.clearPushCursor(p.ID)
			return pushed > 0, nil
		}
		nextCur := *state.Next
		cur = &nextCur
		if pushed >= maxPushPerRound || batch+1 >= maxBatches || (pushRoundBudget > 0 && s.now().Sub(start) >= pushRoundBudget) {
			s.setPushCursor(p.ID, nextCur)
			return true, nil
		}
		if err := s.Fetch(ctx, p, pushStatePath(cur), &state); err != nil {
			if isPushUnsupported(err) {
				s.clearPushCursor(p.ID)
				return false, nil
			}
			return false, err
		}
	}
}

func (s *Service) pushOneSession(ctx context.Context, p Peer, cand pushCandidate) (bool, error) {
	if cand.Rev > 0 {
		_, localRev, ok, err := s.Store.Lookup(ctx, s.Self.ID, cand.Key)
		if err != nil {
			return false, &pushLocalError{err: err}
		}
		if !ok {
			return false, ErrNotFound
		}
		if cand.Rev > localRev {
			return true, nil
		}
	}
	var after, gen, rev int64
	var epoch string
	for page := 0; page < maxCopyPages; page++ {
		pg, err := s.LocalMessages(ctx, cand.Key, after, MaxPage)
		if err != nil {
			return false, &pushLocalError{err: err}
		}
		if page == 0 {
			if cand.Rev > pg.Rev {
				return true, nil
			}
			epoch = pg.Epoch
			rev = pg.Rev
		} else if pg.Epoch != epoch {
			return false, ErrFeedChanged
		}
		req := pushMessagesRequest{
			Key:            cand.Key,
			Page:           page,
			Gen:            gen,
			Epoch:          epoch,
			Rev:            rev,
			Format:         pg.Format,
			StructureLevel: pg.StructureLevel,
			Messages:       pg.Messages,
			More:           pg.More,
		}
		var rep pushMessagesReply
		if err := s.Post(ctx, p, "/v1/archive/push/messages", req, &rep); err != nil {
			return false, err
		}
		if rep.Done || !pg.More || len(pg.Messages) == 0 {
			return rep.AlreadyFresh, nil
		}
		gen = rep.Gen
		after = pg.Messages[len(pg.Messages)-1].ID
	}
	return false, nil
}
