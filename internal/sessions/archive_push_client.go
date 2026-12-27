package sessions

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/Hebi8/hebi8XC/internal/link"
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
