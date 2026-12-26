package sessions

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Hebi8/hebi8XC/internal/link"
)

const (
	pushDraftTTL               = 10 * time.Minute
	pushYieldWindow            = 2 * Interval
	maxPushResets              = 8
	maxConsecutivePushFailures = 2
	degradedProbeBaseCooldown  = Interval
	degradedProbeMaxCooldown   = 16 * Interval
)

// Variables so deterministic tests can exercise batching, draft cap, and pacing bounds.
var (
	maxPushDrafts          = 256
	maxPushBatch           = 64
	maxPushPerRound        = 50
	maxPushBatchesPerRound = 4
	pushRoundBudget        = 20 * time.Second
)

type pushCursor struct {
	UpdatedAt int64  `json:"updated_at"`
	Key       string `json:"key"`
}

func cursorAfter(a, b pushCursor) bool {
	return a.UpdatedAt < b.UpdatedAt || (a.UpdatedAt == b.UpdatedAt && a.Key > b.Key)
}

func pushStatePath(after *pushCursor) string {
	if after == nil || after.Key == "" {
		return "/v1/archive/push/state?fidelity=1"
	}
	return "/v1/archive/push/state?fidelity=1&after_updated_at=" + strconv.FormatInt(after.UpdatedAt, 10) +
		"&after_key=" + url.QueryEscape(after.Key)
}

type pushCandidate struct {
	Key            string `json:"key"`
	Rev            int64  `json:"rev"`
	UpdatedAt      int64  `json:"updated_at,omitempty"`
	HaveGen        int64  `json:"have_gen,omitempty"`
	HaveLastID     int64  `json:"have_last_id,omitempty"`
	HavePrefixHash string `json:"have_prefix_hash,omitempty"`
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
	Changes []Change `json:"changes"`
	More    bool     `json:"more"`
}

type pushSessionsReply struct {
	Epoch  string `json:"epoch"`
	Cursor int64  `json:"cursor"`
	Reset  bool   `json:"reset,omitempty"`
}

type pushMessagesRequest struct {
	Key             string    `json:"key"`
	Page            int       `json:"page"`
	Gen             int64     `json:"gen,omitempty"`
	Epoch           string    `json:"epoch"`
	Rev             int64     `json:"rev"`
	Format          int       `json:"format,omitempty"`
	StructureLevel  *int      `json:"structure_level,omitempty"`
	ArchiveFidelity bool      `json:"archive_fidelity,omitempty"`
	Messages        []Message `json:"messages"`
	More            bool      `json:"more"`
	AppendBaseGen   int64     `json:"append_base_gen,omitempty"`
	AppendAfterID   int64     `json:"append_after_id,omitempty"`
	AppendBaseHash  string    `json:"append_base_hash,omitempty"`
}

func pushPageArchiveFidelity(req pushMessagesRequest) bool {
	if req.ArchiveFidelity {
		return true
	}
	for _, m := range req.Messages {
		if m.CallsDropped > 0 {
			return false
		}
		for _, c := range m.Calls {
			if c.Truncated {
				return false
			}
		}
	}
	return true
}

type pushMessagesReply struct {
	OK           bool  `json:"ok"`
	Gen          int64 `json:"gen,omitempty"`
	Done         bool  `json:"done"`
	AlreadyFresh bool  `json:"already_fresh,omitempty"`
}

// pushDraft is immutable once stored in s.pushDrafts so pointer identity
// prevents ABA races during two-phase TTL/cap sweeps.
type pushDraft struct {
	gen            int64
	page           int
	epoch          string
	rev            int64
	lastID         int64
	format         int
	level          *int
	fidelity       int
	size           int
	prefixHash     string
	appendBaseGen  int64
	appendAfterID  int64
	appendBaseHash string
	updatedAt      time.Time
}

type draftCand struct {
	key   [2]string
	draft *pushDraft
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
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.pushCursors[peerID]
	if !ok {
		return nil
	}
	return &c
}

func (s *Service) setPushCursor(peerID string, c pushCursor) {
	s.mu.Lock()
	if s.pushCursors == nil {
		s.pushCursors = make(map[string]pushCursor)
	}
	s.pushCursors[peerID] = c
	s.mu.Unlock()
}

func (s *Service) clearPushCursor(peerID string) {
	s.mu.Lock()
	delete(s.pushCursors, peerID)
	s.mu.Unlock()
}

type probedKey struct {
	provider string
	node     string
	key      string
}

type probedState struct {
	rev      int64
	fidelity int
	retryAt  time.Time // zero means permanent for this rev; non-zero means degraded backoff expiry
	attempts int
}

func pushProvider(peerID string) string { return "push:" + peerID }

func (s *Service) isProbed(provider, node, key string, rev int64) bool {
	s.mu.Lock()
	st, ok := s.probed[probedKey{provider: provider, node: node, key: key}]
	s.mu.Unlock()
	if !ok || st.rev != rev {
		return false
	}
	if !st.retryAt.IsZero() && !s.now().Before(st.retryAt) {
		return false
	}
	return true
}

func (s *Service) setProbed(provider, node, key string, rev int64) {
	s.setProbedFidelity(provider, node, key, rev, copyFidelityArchive)
}

func (s *Service) setProbedFidelity(provider, node, key string, rev int64, fidelity int) {
	s.mu.Lock()
	if s.probed == nil {
		s.probed = map[probedKey]probedState{}
	}
	s.probed[probedKey{provider: provider, node: node, key: key}] = probedState{rev: rev, fidelity: fidelity}
	s.mu.Unlock()
}

func (s *Service) setDegradedProbed(provider, node, key string, rev int64, fidelity int) {
	now := s.now()
	pk := probedKey{provider: provider, node: node, key: key}
	s.mu.Lock()
	if s.probed == nil {
		s.probed = map[probedKey]probedState{}
	}
	attempts := 1
	if prev, ok := s.probed[pk]; ok && prev.rev == rev && !prev.retryAt.IsZero() {
		attempts = prev.attempts + 1
	}
	cooldown := degradedProbeBaseCooldown
	for i := 1; i < attempts && cooldown < degradedProbeMaxCooldown; i++ {
		cooldown = min(cooldown*2, degradedProbeMaxCooldown)
	}
	s.probed[pk] = probedState{
		rev:      rev,
		fidelity: fidelity,
		retryAt:  now.Add(cooldown),
		attempts: attempts,
	}
	s.mu.Unlock()
}

// setProbeNoUpgrade records probe suppression when a source returns no upgrade:
// if this key is already under degraded-copy backoff (or holds preserved
// structured chunks beneath a degraded copy level), it extends bounded
// exponential backoff so recovery at the same rev is still picked up;
// otherwise it suppresses permanently for this rev and fidelity.
func (s *Service) setProbeNoUpgrade(ctx context.Context, provider, node, key string, rev int64, have Cached, fidelity int) {
	pk := probedKey{provider: provider, node: node, key: key}
	s.mu.Lock()
	prev, hadPrev := s.probed[pk]
	s.mu.Unlock()
	if hadPrev && prev.rev == rev && !prev.retryAt.IsZero() {
		s.setDegradedProbed(provider, node, key, rev, fidelity)
		return
	}
	if have.gen > 0 && levelRank(have.StructureLevel) < supportedStructureLevel && s.Store != nil {
		if hasStruct, err := s.Store.copyHasFlag(ctx, node, key, have.gen, flagHasStructured); err == nil && hasStruct {
			s.setDegradedProbed(provider, node, key, rev, fidelity)
			return
		}
	}
	s.setProbedFidelity(provider, node, key, rev, fidelity)
}

func (s *Service) clearProbed(provider, node, key string) {
	s.mu.Lock()
	delete(s.probed, probedKey{provider: provider, node: node, key: key})
	s.mu.Unlock()
}

func (s *Service) recordPushSeen(peerID string) {
	if peerID == "" {
		return
	}
	s.mu.Lock()
	if s.lastPushSeen == nil {
		s.lastPushSeen = make(map[string]time.Time)
	}
	s.lastPushSeen[peerID] = s.now()
	s.mu.Unlock()
}

func (s *Service) pushRecentlyActive(peerID string) bool {
	s.mu.Lock()
	t, ok := s.lastPushSeen[peerID]
	s.mu.Unlock()
	if !ok {
		return false
	}
	elapsed := s.now().Sub(t)
	return elapsed >= 0 && elapsed < pushYieldWindow
}

func (s *Service) updateProbed(provider, node, key string, rev int64, format int, level *int) {
	s.updateProbedWithFidelity(provider, node, key, rev, format, level, copyFidelityArchive, false)
}

func (s *Service) updateProbedWithFidelity(provider, node, key string, rev int64, format int, level *int, fidelity int, wantArchiveFidelity bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pk := probedKey{provider: provider, node: node, key: key}
	if needsCopyUpgrade(format, level, fidelity, wantArchiveFidelity) {
		if s.probed == nil {
			s.probed = map[probedKey]probedState{}
		}
		s.probed[pk] = probedState{rev: rev, fidelity: fidelity}
	} else {
		delete(s.probed, pk)
	}
}

func (s *Service) sweepExpiredPushDrafts(ctx context.Context) {
	s.sweepPushDrafts(ctx, [2]string{})
}

// sweepPushDrafts performs a two-phase sweep of TTL-expired drafts:
//  1. Collect expired draft candidates under s.mu without removing them yet.
//  2. For each candidate, acquire tryLockEvict (unless caller already holds
//     lockCopy for heldKey), re-verify under s.mu that the exact same draft
//     pointer is still present and expired, delete it, and drop its staged
//     SQLite rows while holding the lock. Busy keys stay in s.pushDrafts so a
//     later sweep (or NewCopy) cleans them up.
func (s *Service) sweepPushDrafts(ctx context.Context, heldKey [2]string) {
	now := s.now()
	s.mu.Lock()
	var cands []draftCand
	for k, d := range s.pushDrafts {
		if now.Sub(d.updatedAt) > pushDraftTTL {
			cands = append(cands, draftCand{key: k, draft: d})
		}
	}
	s.mu.Unlock()
	if len(cands) == 0 {
		return
	}
	dropCtx := context.WithoutCancel(ctx)
	for _, c := range cands {
		var unlock func()
		if heldKey[0] == "" || c.key != heldKey {
			var ok bool
			unlock, ok = s.tryLockEvict(c.key[0], c.key[1])
			if !ok {
				continue
			}
		}
		s.mu.Lock()
		cur := s.pushDrafts[c.key]
		drop := cur == c.draft && now.Sub(cur.updatedAt) > pushDraftTTL
		if drop {
			delete(s.pushDrafts, c.key)
		}
		s.mu.Unlock()
		if drop && s.Store != nil {
			_ = s.Store.DropStagedCopy(dropCtx, c.key[0], c.key[1], c.draft.gen)
		}
		if unlock != nil {
			unlock()
		}
	}
}

// hasActivePushDraft reports whether a non-expired multi-page push draft is
// staged for (node, key). Caller must hold lockCopy(node, key).
func (s *Service) hasActivePushDraft(ctx context.Context, node, key string) bool {
	k := [2]string{node, key}
	s.sweepPushDrafts(ctx, k)
	now := s.now()
	s.mu.Lock()
	d, ok := s.pushDrafts[k]
	active := ok && now.Sub(d.updatedAt) <= pushDraftTTL
	s.mu.Unlock()
	return active
}

func (s *Service) getPushDraft(ctx context.Context, k [2]string) (pushDraft, bool) {
	s.sweepPushDrafts(ctx, k)
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	dp, ok := s.pushDrafts[k]
	if !ok || now.Sub(dp.updatedAt) > pushDraftTTL {
		return pushDraft{}, false
	}
	d := *dp
	d.level = cloneIntPtr(d.level)
	return d, true
}

// savePushDraft stores d for k (caller must hold lockCopy(k[0], k[1])),
// sweeping expired drafts and safely cap-evicting oldest idle drafts using
// the same two-phase tryLockEvict protocol.
func (s *Service) savePushDraft(ctx context.Context, k [2]string, d pushDraft) {
	s.sweepPushDrafts(ctx, k)

	s.mu.Lock()
	var evict []draftCand
	if _, exists := s.pushDrafts[k]; !exists && len(s.pushDrafts) >= maxPushDrafts {
		evict = make([]draftCand, 0, len(s.pushDrafts))
		for dk, dv := range s.pushDrafts {
			if dk != k {
				evict = append(evict, draftCand{key: dk, draft: dv})
			}
		}
	}
	s.mu.Unlock()

	if len(evict) > 0 {
		slices.SortFunc(evict, func(a, b draftCand) int {
			if a.draft.updatedAt.Before(b.draft.updatedAt) {
				return -1
			}
			if a.draft.updatedAt.After(b.draft.updatedAt) {
				return 1
			}
			if c := cmp.Compare(a.key[0], b.key[0]); c != 0 {
				return c
			}
			return cmp.Compare(a.key[1], b.key[1])
		})
		dropCtx := context.WithoutCancel(ctx)
		for _, c := range evict {
			s.mu.Lock()
			need := len(s.pushDrafts) >= maxPushDrafts
			s.mu.Unlock()
			if !need {
				break
			}
			unlock, ok := s.tryLockEvict(c.key[0], c.key[1])
			if !ok {
				continue
			}
			s.mu.Lock()
			drop := len(s.pushDrafts) >= maxPushDrafts && s.pushDrafts[c.key] == c.draft
			if drop {
				delete(s.pushDrafts, c.key)
			}
			s.mu.Unlock()
			if drop && s.Store != nil {
				_ = s.Store.DropStagedCopy(dropCtx, c.key[0], c.key[1], c.draft.gen)
			}
			unlock()
		}
	}

	d.level = cloneIntPtr(d.level)
	cp := d
	s.mu.Lock()
	if s.pushDrafts == nil {
		s.pushDrafts = make(map[[2]string]*pushDraft)
	}
	s.pushDrafts[k] = &cp
	s.mu.Unlock()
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
	if ok && s.Store != nil {
		_ = s.Store.DropStagedCopy(context.WithoutCancel(ctx), k[0], k[1], d.gen)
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
	return s.pushStateWithFidelity(ctx, caller, after, copyFidelityArchive)
}

func (s *Service) pushStateWithFidelity(ctx context.Context, caller Peer, after *pushCursor, callerFidelity int) (pushStateReply, error) {
	if !s.Archive {
		return pushStateReply{}, ErrNotFound
	}
	if caller.ID == "" || caller.ID == s.Self.ID {
		return pushStateReply{}, pushBadRequestError{"invalid caller"}
	}
	s.recordPushSeen(caller.ID)
	s.sweepExpiredPushDrafts(ctx)

	now := s.now()
	s.mu.Lock()
	var probed map[string]int64
	if len(s.probed) > 0 {
		wantProvider := pushProvider(caller.ID)
		probed = make(map[string]int64)
		for k, st := range s.probed {
			if k.provider != wantProvider || k.node != caller.ID {
				continue
			}
			if !st.retryAt.IsZero() && !now.Before(st.retryAt) {
				continue
			}
			if st.fidelity < callerFidelity {
				continue
			}
			probed[k.key] = st.rev
		}
	}
	s.mu.Unlock()

	batch := maxPushBatch
	if batch < 1 {
		batch = 1
	}
	feed, rows, err := s.Store.PushState(ctx, caller.ID, after, probed, batch+1)
	if err != nil {
		return pushStateReply{}, err
	}

	more := false
	if len(rows) > batch {
		more = true
		rows = rows[:batch]
	}
	cands := make([]pushCandidate, 0, len(rows))
	for _, r := range rows {
		epochMismatch := r.NodeEpoch != "" && r.CopyEpoch != r.NodeEpoch
		cand := pushCandidate{Key: r.Key, Rev: r.Rev, UpdatedAt: r.UpdatedAt}
		// Rolling-upgrade invariant: older archive builds never emit have_prefix_hash
		// in /v1/archive/push/state, so its presence proves to Origin that this
		// archive understands AppendBaseGen/AppendAfterID/AppendBaseHash.
		if r.HasCopy && r.Complete && !epochMismatch && r.Format >= 1 && r.StructureLevel != nil &&
			r.Gen > 0 && r.LastID > 0 && r.PrefixHash != "" {
			cand.HaveGen = r.Gen
			cand.HaveLastID = r.LastID
			cand.HavePrefixHash = r.PrefixHash
		}
		cands = append(cands, cand)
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
	s.recordPushSeen(caller.ID)
	if req.Epoch == "" || req.After < 0 || len(req.Changes) > MaxPage {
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
	if req.Epoch != feed.Epoch {
		s.deletePushDraftsForNode(caller.ID)
		if req.After != 0 {
			if feed.Cursor != 0 || feed.Epoch != "" {
				if err := s.Store.applyRemote(ctx, caller.ID, caller.Name, req.Epoch, nil, 0, false, true); err != nil {
					return pushSessionsReply{}, err
				}
				if err := s.Store.EnsureArchiveRevs(ctx, s.Self.ID); err != nil {
					return pushSessionsReply{}, err
				}
				return pushSessionsReply{Epoch: req.Epoch, Cursor: 0, Reset: true}, nil
			}
			return pushSessionsReply{Epoch: feed.Epoch, Cursor: 0, Reset: true}, nil
		}
	} else if req.After != feed.Cursor {
		return pushSessionsReply{Epoch: feed.Epoch, Cursor: feed.Cursor, Reset: true}, nil
	}

	done := !req.More || len(req.Changes) == 0
	if err := s.Store.applyRemote(ctx, caller.ID, caller.Name, req.Epoch, req.Changes, next, done, true); err != nil {
		return pushSessionsReply{}, err
	}
	if err := s.Store.EnsureArchiveRevs(ctx, s.Self.ID); err != nil {
		return pushSessionsReply{}, err
	}
	return pushSessionsReply{Epoch: req.Epoch, Cursor: next}, nil
}

func minLevelPtr(a, b *int) *int {
	if a == nil || b == nil {
		return nil
	}
	v := min(*a, *b)
	return &v
}

// AcceptPushMessages serves POST /v1/archive/push/messages on an archive node.
// Multi-page copies stream one page at a time under a per-key lock without
// holding locks across HTTP requests. Supports both full replacement pushes
// and append-delta pushes (when AppendBaseGen/AppendAfterID/AppendBaseHash are set).
func (s *Service) AcceptPushMessages(ctx context.Context, caller Peer, req pushMessagesRequest) (pushMessagesReply, error) {
	if !s.Archive {
		return pushMessagesReply{}, ErrNotFound
	}
	if caller.ID == "" || caller.ID == s.Self.ID {
		return pushMessagesReply{}, pushBadRequestError{"invalid caller"}
	}
	s.recordPushSeen(caller.ID)
	if req.Key == "" || req.Epoch == "" || req.Rev <= 0 || req.Page < 0 || req.Page >= maxCopyPages || len(req.Messages) > MaxPage {
		return pushMessagesReply{}, pushBadRequestError{"the request is not a valid page of a session"}
	}
	isAppend := req.AppendBaseGen != 0 || req.AppendAfterID != 0 || req.AppendBaseHash != ""
	if isAppend {
		if req.AppendBaseGen <= 0 || req.AppendAfterID <= 0 || req.AppendBaseHash == "" {
			return pushMessagesReply{}, pushBadRequestError{"incomplete append-delta parameters"}
		}
		if req.Page > 0 && req.Gen >= 0 {
			return pushMessagesReply{}, pushBadRequestError{"missing staged append generation on continuation page"}
		}
	} else if req.Page > 0 && req.Gen <= 0 {
		return pushMessagesReply{}, pushBadRequestError{"missing generation on continuation page"}
	}

	defer s.lockCopy(caller.ID, req.Key)()
	draftKey := [2]string{caller.ID, req.Key}

	if isAppend {
		return s.acceptAppendPushLocked(ctx, caller, draftKey, req)
	}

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
		pageFidelity := copyFidelityWire
		if pushPageArchiveFidelity(req) {
			pageFidelity = copyFidelityArchive
		}
		noUpgrade := noCopyUpgrade(have.Format, have.StructureLevel, have.Fidelity, req.Format, req.StructureLevel, pageFidelity, true)
		if cached && have.Epoch == req.Epoch && (have.Rev > req.Rev || (have.Rev == req.Rev && have.Complete && noUpgrade)) {
			if needsCopyUpgrade(have.Format, have.StructureLevel, have.Fidelity, true) {
				s.setProbeNoUpgrade(ctx, pushProvider(caller.ID), caller.ID, req.Key, req.Rev, have, pageFidelity)
			}
			return pushMessagesReply{OK: true, Done: true, AlreadyFresh: true}, nil
		}

		gen, err := s.Store.NewCopy(ctx, caller.ID, req.Key)
		if err != nil {
			return pushMessagesReply{}, err
		}
		ing := newCopyIngester(clampArchiveMessage, 0, 0, "")
		keep, err := ing.ingestPage(req.Messages)
		if err != nil {
			s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, gen)
			if errors.Is(err, errSessionNotForward) {
				return pushMessagesReply{}, pushBadRequestError{err.Error()}
			}
			return pushMessagesReply{}, err
		}
		if len(keep) > 0 {
			if err := s.Store.addEncodedToCopy(ctx, caller.ID, req.Key, gen, keep); err != nil {
				s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, gen)
				return pushMessagesReply{}, err
			}
		}

		done := !req.More || len(req.Messages) == 0 || ing.cutAtMax || req.Page == maxCopyPages-1
		if done {
			complete := !ing.cutAtMax && (!req.More || len(req.Messages) == 0)
			rec, err := s.maybeReconcileDegradedCopy(ctx, caller.ID, req.Key, req.Epoch, have, cached, gen, complete, req.Format, req.StructureLevel, pageFidelity, ing.prefixHash)
			if err != nil {
				s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, gen)
				return pushMessagesReply{}, err
			}
			if rec.rejected {
				s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, gen)
				s.setDegradedProbed(pushProvider(caller.ID), caller.ID, req.Key, req.Rev, pageFidelity)
				return pushMessagesReply{OK: true, Gen: have.gen, Done: true, AlreadyFresh: true}, nil
			}
			if err := s.Store.useCopy(ctx, caller.ID, req.Key, req.Epoch, rec.gen, req.Rev, rec.complete, rec.format, rec.level, rec.fidelity, rec.prefixHash, false); err != nil {
				s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, rec.gen)
				if errors.Is(err, errIncompleteDowngrade) || errors.Is(err, errFidelityDowngrade) {
					s.setProbeNoUpgrade(ctx, pushProvider(caller.ID), caller.ID, req.Key, req.Rev, have, pageFidelity)
					return pushMessagesReply{OK: true, Gen: have.gen, Done: true, AlreadyFresh: true}, nil
				}
				return pushMessagesReply{}, err
			}
			if rec.merged && needsCopyUpgrade(rec.format, rec.level, rec.fidelity, true) {
				s.setDegradedProbed(pushProvider(caller.ID), caller.ID, req.Key, req.Rev, rec.fidelity)
			} else {
				s.updateProbedWithFidelity(pushProvider(caller.ID), caller.ID, req.Key, req.Rev, rec.format, rec.level, rec.fidelity, true)
			}
			return pushMessagesReply{OK: true, Gen: rec.gen, Done: true}, nil
		}

		s.savePushDraft(ctx, draftKey, pushDraft{
			gen:        gen,
			page:       0,
			epoch:      req.Epoch,
			rev:        req.Rev,
			lastID:     ing.lastID,
			format:     req.Format,
			level:      cloneIntPtr(req.StructureLevel),
			fidelity:   pageFidelity,
			size:       ing.size,
			prefixHash: ing.prefixHash,
			updatedAt:  s.now(),
		})
		return pushMessagesReply{OK: true, Gen: gen, Done: false}, nil
	}

	// Continuation page (req.Page > 0).
	draft, ok := s.getPushDraft(ctx, draftKey)
	if !ok || draft.gen != req.Gen || draft.appendBaseGen != 0 || req.Page != draft.page+1 || draft.epoch != req.Epoch || draft.rev != req.Rev {
		if ok && draft.gen == req.Gen {
			s.deletePushDraft(draftKey)
			s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, draft.gen)
		}
		return pushMessagesReply{}, ErrFeedChanged
	}
	// Every source determines More via lookahead, so an empty continuation page
	// means the session vanished or truncated on origin mid-push; abort instead
	// of committing a truncated copy.
	if len(req.Messages) == 0 {
		s.deletePushDraft(draftKey)
		s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, draft.gen)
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

	ing := newCopyIngester(clampArchiveMessage, draft.lastID, draft.size, draft.prefixHash)
	keep, err := ing.ingestPage(req.Messages)
	if err != nil {
		s.deletePushDraft(draftKey)
		s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, draft.gen)
		if errors.Is(err, errSessionNotForward) {
			return pushMessagesReply{}, pushBadRequestError{err.Error()}
		}
		return pushMessagesReply{}, err
	}
	if len(keep) > 0 {
		if err := s.Store.addEncodedToCopy(ctx, caller.ID, req.Key, draft.gen, keep); err != nil {
			s.deletePushDraft(draftKey)
			s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, draft.gen)
			return pushMessagesReply{}, err
		}
	}

	format := min(draft.format, req.Format)
	level := minLevelPtr(draft.level, req.StructureLevel)
	pageFidelity := copyFidelityWire
	if pushPageArchiveFidelity(req) {
		pageFidelity = copyFidelityArchive
	}
	fidelity := min(draft.fidelity, pageFidelity)

	done := !req.More || ing.cutAtMax || req.Page == maxCopyPages-1
	if done {
		s.deletePushDraft(draftKey)
		complete := !ing.cutAtMax && !req.More
		have, cached, err := s.Store.Cached(ctx, caller.ID, req.Key)
		if err != nil {
			s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, draft.gen)
			return pushMessagesReply{}, err
		}
		rec, err := s.maybeReconcileDegradedCopy(ctx, caller.ID, req.Key, draft.epoch, have, cached, draft.gen, complete, format, level, fidelity, ing.prefixHash)
		if err != nil {
			s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, draft.gen)
			return pushMessagesReply{}, err
		}
		if rec.rejected {
			s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, draft.gen)
			s.setDegradedProbed(pushProvider(caller.ID), caller.ID, req.Key, draft.rev, fidelity)
			return pushMessagesReply{OK: true, Gen: have.gen, Done: true, AlreadyFresh: true}, nil
		}
		if err := s.Store.useCopy(ctx, caller.ID, req.Key, draft.epoch, rec.gen, draft.rev, rec.complete, rec.format, rec.level, rec.fidelity, rec.prefixHash, false); err != nil {
			s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, rec.gen)
			if errors.Is(err, errIncompleteDowngrade) || errors.Is(err, errFidelityDowngrade) {
				s.setProbeNoUpgrade(ctx, pushProvider(caller.ID), caller.ID, req.Key, draft.rev, have, fidelity)
				return pushMessagesReply{OK: true, Gen: have.gen, Done: true, AlreadyFresh: true}, nil
			}
			return pushMessagesReply{}, err
		}
		if rec.merged && needsCopyUpgrade(rec.format, rec.level, rec.fidelity, true) {
			s.setDegradedProbed(pushProvider(caller.ID), caller.ID, req.Key, draft.rev, rec.fidelity)
		} else {
			s.updateProbedWithFidelity(pushProvider(caller.ID), caller.ID, req.Key, draft.rev, rec.format, rec.level, rec.fidelity, true)
		}
		return pushMessagesReply{OK: true, Gen: rec.gen, Done: true}, nil
	}

	draft.page = req.Page
	draft.lastID = ing.lastID
	draft.format = format
	draft.level = level
	draft.fidelity = fidelity
	draft.size = ing.size
	draft.prefixHash = ing.prefixHash
	draft.updatedAt = s.now()
	s.savePushDraft(ctx, draftKey, draft)
	return pushMessagesReply{OK: true, Gen: draft.gen, Done: false}, nil
}

func (s *Service) acceptAppendPushLocked(ctx context.Context, caller Peer, draftKey [2]string, req pushMessagesRequest) (pushMessagesReply, error) {
	if req.Page == 0 {
		s.discardPushDraft(ctx, draftKey)
		live, _, err := s.Store.liveInEpoch(ctx, caller.ID, req.Key, req.Epoch)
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
		if !cached || have.Epoch != req.Epoch || !have.Complete ||
			have.gen != req.AppendBaseGen || have.LastID != req.AppendAfterID || have.PrefixHash != req.AppendBaseHash {
			return pushMessagesReply{}, ErrFeedChanged
		}
		pageFidelity := copyFidelityWire
		if req.ArchiveFidelity || (have.Fidelity >= copyFidelityArchive && pushPageArchiveFidelity(req)) {
			pageFidelity = copyFidelityArchive
		}
		noUpgrade := noCopyUpgrade(have.Format, have.StructureLevel, have.Fidelity, req.Format, req.StructureLevel, pageFidelity, true)
		if have.Rev > req.Rev || (have.Rev == req.Rev && have.Complete && noUpgrade) {
			if needsCopyUpgrade(have.Format, have.StructureLevel, have.Fidelity, true) {
				s.setProbeNoUpgrade(ctx, pushProvider(caller.ID), caller.ID, req.Key, req.Rev, have, pageFidelity)
			}
			return pushMessagesReply{OK: true, Gen: have.gen, Done: true, AlreadyFresh: true}, nil
		}

		format := req.Format
		level := cloneIntPtr(req.StructureLevel)

		// Metadata-only revision bump: zero chunk writes.
		if len(req.Messages) == 0 {
			if req.More {
				return pushMessagesReply{}, pushBadRequestError{"empty append page with more=true"}
			}
			bumpFormat := max(have.Format, format)
			bumpLevel := maxLevelPtr(have.StructureLevel, level)
			if err := s.Store.BumpCopyRev(ctx, caller.ID, req.Key, req.Epoch, have.gen, req.Rev, bumpFormat, bumpLevel, pageFidelity, req.AppendBaseHash); err != nil {
				return pushMessagesReply{}, err
			}
			s.updateProbedWithFidelity(pushProvider(caller.ID), caller.ID, req.Key, req.Rev, bumpFormat, bumpLevel, max(have.Fidelity, pageFidelity), true)
			return pushMessagesReply{OK: true, Gen: have.gen, Done: true}, nil
		}

		existingBytes, err := s.Store.copyRawBytes(ctx, caller.ID, req.Key, have.gen)
		if err != nil {
			return pushMessagesReply{}, err
		}
		ing := newCopyIngester(clampArchiveMessage, req.AppendAfterID, int(existingBytes), req.AppendBaseHash)
		keep, err := ing.ingestPage(req.Messages)
		if err != nil {
			if errors.Is(err, errSessionNotForward) {
				return pushMessagesReply{}, pushBadRequestError{err.Error()}
			}
			return pushMessagesReply{}, err
		}

		done := !req.More || ing.cutAtMax || req.Page == maxCopyPages-1
		if done {
			complete := !ing.cutAtMax && !req.More
			if err := s.Store.appendEncodedToCopy(ctx, caller.ID, req.Key, req.Epoch, have.gen, req.Rev, complete, format, level, pageFidelity, req.AppendBaseHash, keep, ing.prefixHash); err != nil {
				if errors.Is(err, errIncompleteDowngrade) {
					s.setProbeNoUpgrade(ctx, pushProvider(caller.ID), caller.ID, req.Key, req.Rev, have, pageFidelity)
					return pushMessagesReply{OK: true, Gen: have.gen, Done: true, AlreadyFresh: true}, nil
				}
				return pushMessagesReply{}, err
			}
			s.updateProbedWithFidelity(pushProvider(caller.ID), caller.ID, req.Key, req.Rev, format, level, max(have.Fidelity, pageFidelity), true)
			return pushMessagesReply{OK: true, Gen: have.gen, Done: true}, nil
		}

		// Multi-page delta: stage delta chunks under negative staging gen so
		// concurrent readers of active have.gen never see partial delta chunks.
		stagedGen, err := s.Store.NewAppendCopy(ctx, caller.ID, req.Key, have.gen)
		if err != nil {
			return pushMessagesReply{}, err
		}
		if len(keep) > 0 {
			if err := s.Store.addEncodedToCopy(ctx, caller.ID, req.Key, stagedGen, keep); err != nil {
				s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, stagedGen)
				return pushMessagesReply{}, err
			}
		}
		s.savePushDraft(ctx, draftKey, pushDraft{
			gen:            stagedGen,
			page:           0,
			epoch:          req.Epoch,
			rev:            req.Rev,
			lastID:         ing.lastID,
			format:         format,
			level:          level,
			fidelity:       pageFidelity,
			size:           ing.size,
			prefixHash:     ing.prefixHash,
			appendBaseGen:  have.gen,
			appendAfterID:  req.AppendAfterID,
			appendBaseHash: req.AppendBaseHash,
			updatedAt:      s.now(),
		})
		return pushMessagesReply{OK: true, Gen: stagedGen, Done: false}, nil
	}

	// Multi-page append-delta continuation (req.Page > 0).
	draft, ok := s.getPushDraft(ctx, draftKey)
	if !ok || draft.gen != req.Gen || draft.gen >= 0 || req.Page != draft.page+1 ||
		draft.epoch != req.Epoch || draft.rev != req.Rev ||
		draft.appendBaseGen != req.AppendBaseGen || draft.appendAfterID != req.AppendAfterID || draft.appendBaseHash != req.AppendBaseHash {
		if ok && draft.gen == req.Gen {
			s.deletePushDraft(draftKey)
			s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, draft.gen)
		}
		return pushMessagesReply{}, ErrFeedChanged
	}
	if len(req.Messages) == 0 {
		s.deletePushDraft(draftKey)
		s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, draft.gen)
		return pushMessagesReply{}, ErrFeedChanged
	}
	live, _, err := s.Store.liveInEpoch(ctx, caller.ID, req.Key, draft.epoch)
	if err != nil {
		return pushMessagesReply{}, err
	}
	valid := false
	if live {
		valid, err = s.Store.stagedAppendValid(ctx, caller.ID, req.Key, draft.appendBaseGen, draft.appendBaseHash, draft.gen, draft.lastID)
		if err != nil {
			return pushMessagesReply{}, err
		}
	}
	if !live || !valid {
		s.deletePushDraft(draftKey)
		s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, draft.gen)
		return pushMessagesReply{}, ErrFeedChanged
	}

	ing := newCopyIngester(clampArchiveMessage, draft.lastID, draft.size, draft.prefixHash)
	keep, err := ing.ingestPage(req.Messages)
	if err != nil {
		s.deletePushDraft(draftKey)
		s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, draft.gen)
		if errors.Is(err, errSessionNotForward) {
			return pushMessagesReply{}, pushBadRequestError{err.Error()}
		}
		return pushMessagesReply{}, err
	}
	if len(keep) > 0 {
		if err := s.Store.addEncodedToCopy(ctx, caller.ID, req.Key, draft.gen, keep); err != nil {
			s.deletePushDraft(draftKey)
			s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, draft.gen)
			return pushMessagesReply{}, err
		}
	}

	format := min(draft.format, req.Format)
	level := minLevelPtr(draft.level, req.StructureLevel)
	pageFidelity := copyFidelityWire
	if pushPageArchiveFidelity(req) {
		pageFidelity = copyFidelityArchive
	}
	fidelity := min(draft.fidelity, pageFidelity)

	done := !req.More || ing.cutAtMax || req.Page == maxCopyPages-1
	if done {
		s.deletePushDraft(draftKey)
		complete := !ing.cutAtMax && !req.More
		if err := s.Store.CommitAppendCopy(ctx, caller.ID, req.Key, draft.epoch, draft.appendBaseGen, draft.gen, draft.rev, complete, format, level, fidelity, draft.appendBaseHash, ing.prefixHash); err != nil {
			s.Store.DropStagedCopy(context.WithoutCancel(ctx), caller.ID, req.Key, draft.gen)
			if errors.Is(err, errIncompleteDowngrade) {
				have, _, _ := s.Store.Cached(ctx, caller.ID, req.Key)
				s.setProbeNoUpgrade(ctx, pushProvider(caller.ID), caller.ID, req.Key, draft.rev, have, fidelity)
				return pushMessagesReply{OK: true, Gen: draft.appendBaseGen, Done: true, AlreadyFresh: true}, nil
			}
			return pushMessagesReply{}, err
		}
		s.updateProbedWithFidelity(pushProvider(caller.ID), caller.ID, req.Key, draft.rev, format, level, fidelity, true)
		return pushMessagesReply{OK: true, Gen: draft.appendBaseGen, Done: true}, nil
	}

	draft.page = req.Page
	draft.lastID = ing.lastID
	draft.format = format
	draft.level = level
	draft.fidelity = fidelity
	draft.size = ing.size
	draft.prefixHash = ing.prefixHash
	draft.updatedAt = s.now()
	s.savePushDraft(ctx, draftKey, draft)
	return pushMessagesReply{OK: true, Gen: draft.gen, Done: false}, nil
}

func isPushUnsupported(err error) bool {
	var st *link.StatusError
	return (errors.As(err, &st) && st.Status == http.StatusNotFound) || errors.Is(err, ErrNotFound)
}

func isPushAuthError(err error) bool {
	if errors.Is(err, link.ErrRejected) || errors.Is(err, link.ErrWrongPeer) {
		return true
	}
	var untrusted *link.UntrustedError
	if errors.As(err, &untrusted) {
		return true
	}
	var st *link.StatusError
	return errors.As(err, &st) && (st.Status == http.StatusUnauthorized || st.Status == http.StatusForbidden)
}

func isPushTransientError(err error) bool {
	if err == nil || isPushAuthError(err) || errors.Is(err, context.Canceled) {
		return false
	}
	var st *link.StatusError
	if errors.As(err, &st) {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, net.ErrClosed) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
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
	localEpoch, err := s.Store.FeedEpoch()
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

	// If Archive holds the same feed epoch with a cursor higher than our local
	// max revision, this node's sessions.db regressed (e.g. restored from an
	// older backup). Rotate additive meta["feed_epoch"] (leaving meta["epoch"]
	// untouched for local export) so Archive and downstream light nodes perform
	// a clean cross-epoch transition without same-epoch revision collisions.
	if state.Epoch == localEpoch && localMaxRev < state.Cursor {
		rotated, err := s.Store.RotateFeedEpoch(ctx)
		if err != nil {
			return false, err
		}
		localEpoch = rotated
	}

	feedPushed := false
	needFeed := state.Epoch != localEpoch || !state.Synced || state.Cursor < localMaxRev
	if needFeed {
		cursor := state.Cursor
		if state.Epoch != localEpoch {
			cursor = 0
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
				Changes: pg.Changes,
				More:    pg.More,
			}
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
	consecutiveNetFailures := 0
	overrunProbes := 0
	var lastTransportErr error
	start := s.now()
	maxBatches := maxPushBatchesPerRound
	if maxBatches < 1 {
		maxBatches = 1
	}
	for batch := 0; ; batch++ {
		if len(state.Candidates) == 0 {
			s.clearPushCursor(p.ID)
			if pushed == 0 && lastTransportErr != nil {
				return false, lastTransportErr
			}
			return false, nil
		}
		for i, cand := range state.Candidates {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			budgetReached := attempted > 0 && pushRoundBudget > 0 && s.now().Sub(start) >= pushRoundBudget
			// A single per-session upload timeout exceeds pushRoundBudget (20s).
			// Allow one bounded probe past the budget after an isolated transport
			// error so this round either pushes a healthy sibling or confirms
			// peer unreachability via consecutive failures instead of stalling.
			allowOverrun := budgetReached && consecutiveNetFailures > 0 && consecutiveNetFailures < maxConsecutivePushFailures && overrunProbes == 0
			if pushed >= maxPushPerRound || (budgetReached && !allowOverrun) {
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
				if pushed == 0 && lastTransportErr != nil {
					return false, lastTransportErr
				}
				return pushed > 0, nil
			}
			if allowOverrun {
				overrunProbes++
			}
			attempted++
			alreadyFresh, err := s.pushOneSession(ctx, p, cand)
			if err != nil {
				if ctx.Err() != nil {
					return false, ctx.Err()
				}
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
						consecutiveNetFailures = 0
						continue
					case http.StatusBadRequest, http.StatusRequestEntityTooLarge:
						consecutiveNetFailures = 0
						s.say(slog.LevelWarn, "push "+p.ID+" "+cand.Key, fmt.Sprintf("push %s to %s failed: %v", cand.Key, p.Name, err))
						continue
					default:
						s.clearPushCursor(p.ID)
						return false, err
					}
				}
				var localErr *pushLocalError
				if errors.As(err, &localErr) {
					s.say(slog.LevelWarn, "push "+p.ID+" "+cand.Key, fmt.Sprintf("push %s to %s failed: %v", cand.Key, p.Name, err))
					continue
				}
				if isPushTransientError(err) {
					consecutiveNetFailures++
					lastTransportErr = err
					if consecutiveNetFailures >= maxConsecutivePushFailures {
						s.clearPushCursor(p.ID)
						return false, err
					}
					s.say(slog.LevelWarn, "push "+p.ID+" "+cand.Key, fmt.Sprintf("push %s to %s failed: %v", cand.Key, p.Name, err))
					continue
				}
				s.clearPushCursor(p.ID)
				return false, err
			}
			consecutiveNetFailures = 0
			s.say(slog.LevelInfo, "push "+p.ID+" "+cand.Key, "")
			if !alreadyFresh {
				pushed++
			}
		}

		if !state.MoreCandidates {
			s.clearPushCursor(p.ID)
			if pushed == 0 && lastTransportErr != nil {
				return false, lastTransportErr
			}
			return false, nil
		}
		if !state.Paged || state.Next == nil || (cur != nil && !cursorAfter(*state.Next, *cur)) {
			s.clearPushCursor(p.ID)
			if pushed == 0 && lastTransportErr != nil {
				return false, lastTransportErr
			}
			return pushed > 0, nil
		}
		nextCur := *state.Next
		cur = &nextCur
		batchBudgetReached := pushRoundBudget > 0 && s.now().Sub(start) >= pushRoundBudget
		allowBatchOverrun := batchBudgetReached && consecutiveNetFailures > 0 && consecutiveNetFailures < maxConsecutivePushFailures && overrunProbes == 0
		if pushed >= maxPushPerRound || batch+1 >= maxBatches || (batchBudgetReached && !allowBatchOverrun) {
			s.setPushCursor(p.ID, nextCur)
			return true, nil
		}
		if err := s.Fetch(ctx, p, pushStatePath(cur), &state); err != nil {
			if isPushUnsupported(err) {
				s.clearPushCursor(p.ID)
				return false, nil
			}
			s.clearPushCursor(p.ID)
			return false, err
		}
	}
}

func isPushConflict(err error) bool {
	if errors.Is(err, ErrFeedChanged) {
		return true
	}
	var st *link.StatusError
	return errors.As(err, &st) && st.Status == http.StatusConflict
}

func (s *Service) verifyLocalPrefix(ctx context.Context, cand pushCandidate) (matched, alreadyFresh bool, epoch string, rev int64, format int, level *int, err error) {
	var after int64
	prefixHash := ""
	size := 0
	for page := 0; page < maxCopyPages; page++ {
		pg, err := s.LocalArchiveMessages(ctx, cand.Key, after, MaxPage)
		if err != nil {
			return false, false, "", 0, 0, nil, &pushLocalError{err: err}
		}
		if page == 0 {
			if cand.Rev > pg.Rev {
				return false, true, "", 0, 0, nil, nil
			}
			epoch = pg.Epoch
			rev = pg.Rev
			format = pg.Format
			level = pg.StructureLevel
		} else {
			if pg.Epoch != epoch || (strings.HasPrefix(cand.Key, "webchat:") && pg.Rev != rev) {
				return false, false, "", 0, 0, nil, ErrFeedChanged
			}
			format = min(format, pg.Format)
			level = minLevelPtr(level, pg.StructureLevel)
		}
		if format < 1 || level == nil {
			return false, false, "", 0, 0, nil, nil
		}
		for _, m := range pg.Messages {
			if m.ID > cand.HaveLastID {
				return false, false, "", 0, 0, nil, nil
			}
			em, err := encodeMessage(m)
			if err != nil {
				return false, false, "", 0, 0, nil, err
			}
			size += em.size()
			if size > maxCopyBytes {
				return false, false, "", 0, 0, nil, nil
			}
			prefixHash = nextPrefixHashRaw(prefixHash, em.raw)
			if m.ID == cand.HaveLastID {
				if prefixHash == cand.HavePrefixHash {
					return true, false, epoch, rev, format, level, nil
				}
				return false, false, "", 0, 0, nil, nil
			}
			after = m.ID
		}
		if !pg.More || len(pg.Messages) == 0 {
			return false, false, "", 0, 0, nil, nil
		}
	}
	return false, false, "", 0, 0, nil, nil
}

func (s *Service) pushDeltaSession(ctx context.Context, p Peer, cand pushCandidate, epoch string, rev int64, prefixFormat int, prefixLevel *int) (alreadyFresh, fallback bool, err error) {
	after := cand.HaveLastID
	var gen int64
	for page := 0; page < maxCopyPages; page++ {
		pg, err := s.LocalArchiveMessages(ctx, cand.Key, after, MaxPage)
		if err != nil {
			return false, false, &pushLocalError{err: err}
		}
		if pg.Epoch != epoch || (strings.HasPrefix(cand.Key, "webchat:") && pg.Rev != rev) {
			return false, false, ErrFeedChanged
		}
		format := prefixFormat
		level := prefixLevel
		if len(pg.Messages) > 0 {
			format = min(prefixFormat, pg.Format)
			level = minLevelPtr(prefixLevel, pg.StructureLevel)
		}
		req := pushMessagesRequest{
			Key:             cand.Key,
			Page:            page,
			Gen:             gen,
			Epoch:           epoch,
			Rev:             rev,
			Format:          format,
			StructureLevel:  level,
			ArchiveFidelity: true,
			Messages:        pg.Messages,
			More:            pg.More,
			AppendBaseGen:   cand.HaveGen,
			AppendAfterID:   cand.HaveLastID,
			AppendBaseHash:  cand.HavePrefixHash,
		}
		var rep pushMessagesReply
		if err := s.Post(ctx, p, "/v1/archive/push/messages", req, &rep); err != nil {
			if page == 0 && isPushConflict(err) {
				// Base copy may have changed concurrently; fall back to a full page=0 push.
				return false, true, nil
			}
			return false, false, err
		}
		if rep.Done || !pg.More || len(pg.Messages) == 0 {
			return rep.AlreadyFresh, false, nil
		}
		gen = rep.Gen
		after = pg.Messages[len(pg.Messages)-1].ID
	}
	return false, false, nil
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
	// Rolling-upgrade invariant: Origin ONLY attempts append-delta mode when the
	// archive explicitly advertised have_prefix_hash in /v1/archive/push/state.
	// Older archive builds never emit have_prefix_hash and thus always receive
	// full page=0 pushes starting from id=0, preventing data loss.
	if cand.HaveGen > 0 && cand.HaveLastID > 0 && cand.HavePrefixHash != "" {
		matched, alreadyFresh, epoch, rev, prefixFormat, prefixLevel, err := s.verifyLocalPrefix(ctx, cand)
		if err != nil {
			return false, err
		}
		if alreadyFresh {
			return true, nil
		}
		if matched {
			af, fallback, err := s.pushDeltaSession(ctx, p, cand, epoch, rev, prefixFormat, prefixLevel)
			if err != nil {
				return false, err
			}
			if !fallback {
				return af, nil
			}
		}
	}
	var after, gen, rev int64
	var epoch string
	for page := 0; page < maxCopyPages; page++ {
		pg, err := s.LocalArchiveMessages(ctx, cand.Key, after, MaxPage)
		if err != nil {
			return false, &pushLocalError{err: err}
		}
		if page == 0 {
			if cand.Rev > pg.Rev {
				return true, nil
			}
			epoch = pg.Epoch
			rev = pg.Rev
		} else if pg.Epoch != epoch || (strings.HasPrefix(cand.Key, "webchat:") && pg.Rev != rev) {
			return false, ErrFeedChanged
		}
		req := pushMessagesRequest{
			Key:             cand.Key,
			Page:            page,
			Gen:             gen,
			Epoch:           epoch,
			Rev:             rev,
			Format:          pg.Format,
			StructureLevel:  pg.StructureLevel,
			ArchiveFidelity: true,
			Messages:        pg.Messages,
			More:            pg.More,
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
