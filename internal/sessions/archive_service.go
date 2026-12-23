package sessions

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Hebi8/hebi8XC/internal/link"
)

const (
	siblingMissBaseCooldown = 15 * Interval
	siblingMissMaxCooldown  = 6 * time.Hour
)

// Variable so deterministic tests can bound fidelity-only mirror upgrades per round.
var maxMirrorFidelityUpgradesPerRound = 50

// errArchiveNotNewer indicates an archive peer holds a copy no newer or richer
// than the copy already cached on this node.
var errArchiveNotNewer = errors.New("archive copy is not newer than local cache")

// ForgetResult is the answer of POST /v1/sessions/forget on the control socket.
type ForgetResult struct {
	Ref     string   `json:"ref"`
	NodeID  string   `json:"node_id"`
	Node    string   `json:"node"`
	Key     string   `json:"key"`
	Pending []string `json:"pending,omitempty"`
	Errors  []string `json:"errors,omitempty"`
}

// PurgedPage is the answer of GET /v1/sessions/purged on the control socket.
type PurgedPage struct {
	Sessions []PurgedEntry `json:"sessions"`
	Next     string        `json:"next,omitempty"`
}

type purgedCursor struct {
	Node string `json:"n"`
	Key  string `json:"k"`
}

func (c purgedCursor) String() string {
	raw, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(raw)
}

func parsePurgedCursor(text string) (purgedCursor, error) {
	var c purgedCursor
	raw, err := base64.RawURLEncoding.DecodeString(text)
	if err == nil {
		err = json.Unmarshal(raw, &c)
	}
	if err != nil || c.Node == "" || c.Key == "" {
		return purgedCursor{}, errors.New("after is not a valid cursor")
	}
	return c, nil
}

func (s *Service) copyEvictionEnabled() bool {
	return !s.Archive && s.CopyCacheBytes > 0
}

// evictCopies trims cached remote message copies on light nodes to CopyCacheBytes.
// Each candidate is exclusively try-locked around its SQLite DELETE so concurrent
// readers and copy writers can never have their active generation deleted mid-flight.
func (s *Service) evictCopies(ctx context.Context, keepNode, keepKey string) {
	if !s.copyEvictionEnabled() {
		return
	}
	s.evictMu.Lock()
	defer s.evictMu.Unlock()
	total, list, err := s.Store.EvictionPlan(ctx, s.CopyCacheBytes)
	if err != nil {
		s.Log.Warn("evicting cached copies failed", "err", err)
		return
	}
	for _, c := range list {
		if total <= s.CopyCacheBytes || ctx.Err() != nil {
			break
		}
		if c.Node == keepNode && c.Key == keepKey {
			continue
		}
		unlock, ok := s.tryLockEvict(c.Node, c.Key)
		if !ok {
			continue
		}
		freed, evicted, err := s.Store.EvictOneCopy(ctx, c.Node, c.Key)
		unlock()
		if err != nil {
			s.Log.Warn("evicting cached copies failed", "err", err)
			return
		}
		if evicted {
			total -= freed
		}
	}
}

// mirror eagerly mirrors all online compatible peers' non-gone sessions on an
// archive node, sequentially with lockCopy, and then backfills any still-missing
// or stale copies (including gone sessions and offline origins) from online
// sibling archive peers. One failing session logs a warning via say and never
// blocks mirroring the rest.
func (s *Service) mirror(ctx context.Context) {
	s.mirrorWithSkip(ctx, nil)
}

func (s *Service) mirrorWithSkip(ctx context.Context, skipSiblings map[string]bool) {
	s.sweepExpiredPushDrafts(ctx)
	if err := s.Store.EnsureArchiveRevs(ctx, s.Self.ID); err != nil {
		s.say(slog.LevelWarn, "archive-revs", "assigning archive revisions failed: "+err.Error())
	} else {
		s.say(slog.LevelInfo, "archive-revs", "")
	}
	peers := s.Peers()
	var online []Peer
	onlineByID := make(map[string]bool, len(peers))
	for _, p := range peers {
		if p.Online && p.Addr != "" && p.Protocol == s.Protocol {
			online = append(online, p)
			onlineByID[p.ID] = true
		}
	}
	slices.SortFunc(online, func(a, b Peer) int { return cmp.Compare(a.ID, b.ID) })

	for _, p := range online {
		if ctx.Err() != nil {
			return
		}
		if s.pushRecentlyActive(p.ID) {
			continue
		}
		cands, err := s.Store.MirrorCandidates(ctx, p.ID)
		if err != nil {
			s.say(slog.LevelWarn, "mirror "+p.ID, fmt.Sprintf("listing sessions to mirror from %s: %v", p.Name, err))
			continue
		}
		s.say(slog.LevelInfo, "mirror "+p.ID, "")
		fidelityUpgrades := 0
		for _, cand := range cands {
			if ctx.Err() != nil {
				return
			}
			if cand.FidelityOnly && maxMirrorFidelityUpgradesPerRound > 0 && fidelityUpgrades >= maxMirrorFidelityUpgradesPerRound {
				break
			}
			if s.mirrorOne(ctx, p, cand) && cand.FidelityOnly {
				fidelityUpgrades++
			}
		}
	}

	s.backfillFromSiblings(ctx, s.archivePeers(peers, s.Self.ID), onlineByID, skipSiblings)
}

func (s *Service) isSiblingMissing(siblingID, node, key, epoch string, rev int64) bool {
	s.mu.Lock()
	st, ok := s.siblingMissing[probedKey{provider: siblingID, node: node, key: key}]
	s.mu.Unlock()
	if !ok || st.epoch != epoch || st.rev != rev {
		return false
	}
	return s.now().Before(st.retryAt)
}

func (s *Service) setSiblingMissing(siblingID, node, key, epoch string, rev int64) {
	now := s.now()
	k := probedKey{provider: siblingID, node: node, key: key}
	s.mu.Lock()
	if s.siblingMissing == nil {
		s.siblingMissing = make(map[probedKey]siblingMissState)
	}
	misses := 1
	if prev, ok := s.siblingMissing[k]; ok && prev.epoch == epoch && prev.rev == rev {
		misses = prev.misses + 1
	}
	cooldown := siblingMissBaseCooldown
	for i := 1; i < misses && cooldown < siblingMissMaxCooldown; i++ {
		cooldown = min(cooldown*2, siblingMissMaxCooldown)
	}
	s.siblingMissing[k] = siblingMissState{
		epoch:   epoch,
		rev:     rev,
		retryAt: now.Add(cooldown),
		misses:  misses,
	}
	s.mu.Unlock()
}

func (s *Service) clearSiblingMissing(siblingID, node, key string) {
	s.mu.Lock()
	delete(s.siblingMissing, probedKey{provider: siblingID, node: node, key: key})
	s.mu.Unlock()
}

func (s *Service) clearSiblingMissingForPeer(siblingID string) {
	s.mu.Lock()
	for k := range s.siblingMissing {
		if k.provider == siblingID {
			delete(s.siblingMissing, k)
		}
	}
	s.mu.Unlock()
}

func (s *Service) backfillFromSiblings(ctx context.Context, siblings []Peer, onlineByID, skipSiblings map[string]bool) {
	if len(siblings) == 0 {
		return
	}
	failedSiblings := make(map[string]bool, len(skipSiblings))
	for id, skip := range skipSiblings {
		if skip {
			failedSiblings[id] = true
		}
	}
	activeSiblings := make([]Peer, 0, len(siblings))
	for _, ap := range siblings {
		if !failedSiblings[ap.ID] {
			activeSiblings = append(activeSiblings, ap)
		}
	}
	if len(activeSiblings) == 0 {
		return
	}
	cands, err := s.Store.ArchiveBackfillCandidates(ctx, s.Self.ID)
	if err != nil {
		s.say(slog.LevelWarn, "archive-backfill", "listing backfill candidates failed: "+err.Error())
		return
	}
	s.say(slog.LevelInfo, "archive-backfill", "")
	for _, cand := range cands {
		if ctx.Err() != nil {
			return
		}
		if !cand.Gone && onlineByID[cand.Node] && s.pushRecentlyActive(cand.Node) {
			continue
		}
		s.backfillOne(ctx, activeSiblings, cand, failedSiblings)
	}
}

func (s *Service) backfillOne(ctx context.Context, siblings []Peer, cand backfillCandidate, failedSiblings map[string]bool) {
	anyEligible := false
	for _, ap := range siblings {
		if ap.ID == cand.Node || failedSiblings[ap.ID] {
			continue
		}
		if !s.isSiblingMissing(ap.ID, cand.Node, cand.Key, cand.NodeEpoch, cand.ExpectedRev) {
			anyEligible = true
			break
		}
	}
	if !anyEligible {
		return
	}

	defer s.lockCopy(cand.Node, cand.Key)()
	if s.hasActivePushDraft(ctx, cand.Node, cand.Key) {
		return
	}
	have, cached, err := s.Store.Cached(ctx, cand.Node, cand.Key)
	if err != nil {
		return
	}
	satisfied := func(cp Cached, ok bool) bool {
		if !ok || !cp.Complete {
			return false
		}
		if cand.NodeEpoch != "" && cp.Epoch != cand.NodeEpoch {
			return false
		}
		if cand.ExpectedRev > 0 && cp.Rev < cand.ExpectedRev {
			return false
		}
		if cand.Messages == 0 {
			return cp.Fidelity >= copyFidelityArchive
		}
		return !needsCopyUpgrade(cp.Format, cp.StructureLevel, cp.Fidelity, true)
	}
	if satisfied(have, cached) {
		return
	}

	for _, ap := range siblings {
		if ctx.Err() != nil {
			return
		}
		if ap.ID == cand.Node || failedSiblings[ap.ID] {
			continue
		}
		if s.isSiblingMissing(ap.ID, cand.Node, cand.Key, cand.NodeEpoch, cand.ExpectedRev) {
			continue
		}
		made, _, err := s.fetchCopyFromArchive(ctx, ap, cand.Node, cand.Key, cand.NodeEpoch, have, cached)
		if err != nil {
			var statusErr *link.StatusError
			switch {
			case isPushUnsupported(err) || errors.Is(err, errArchiveNotNewer) || errors.Is(err, ErrFeedChanged) ||
				errors.Is(err, errFidelityDowngrade) || errors.Is(err, errIncompleteDowngrade) || errors.Is(err, errDegradedCopyRejected):
				s.setSiblingMissing(ap.ID, cand.Node, cand.Key, cand.NodeEpoch, cand.ExpectedRev)
			case errors.As(err, &statusErr):
				// HTTP status error (e.g. 5xx on a head session): back off only
				// this key so healthy sessions behind it on the same sibling are
				// never starved.
				s.setSiblingMissing(ap.ID, cand.Node, cand.Key, cand.NodeEpoch, cand.ExpectedRev)
				s.say(slog.LevelWarn, "backfill "+ap.ID+" "+cand.Node+" "+cand.Key,
					fmt.Sprintf("backfill %s/%s from %s failed: %v", cand.Node, cand.Key, ap.Name, err))
			case ctx.Err() != nil:
				return
			default:
				// Connection/transport failure: skip this sibling for the
				// remainder of this round instead of failing on every candidate.
				failedSiblings[ap.ID] = true
				s.say(slog.LevelWarn, "backfill "+ap.ID,
					fmt.Sprintf("backfill from %s failed (%s/%s): %v", ap.Name, cand.Node, cand.Key, err))
			}
			continue
		}
		s.say(slog.LevelInfo, "backfill "+ap.ID, "")
		s.say(slog.LevelInfo, "backfill "+ap.ID+" "+cand.Node+" "+cand.Key, "")
		have, cached = made, true
		if satisfied(have, cached) {
			return
		}
		s.setSiblingMissing(ap.ID, cand.Node, cand.Key, cand.NodeEpoch, cand.ExpectedRev)
	}
}

func (s *Service) mirrorOne(ctx context.Context, p Peer, cand mirrorCandidate) bool {
	if s.pushRecentlyActive(p.ID) {
		return false
	}
	defer s.lockCopy(p.ID, cand.Key)()
	if s.hasActivePushDraft(ctx, p.ID, cand.Key) {
		return false
	}
	have, cached, err := s.Store.Cached(ctx, p.ID, cand.Key)
	if err != nil {
		s.say(slog.LevelWarn, "mirror "+p.ID+" "+cand.Key, fmt.Sprintf("mirror %s/%s failed: %v", p.Name, cand.Key, err))
		return false
	}
	epochMismatch := cand.NodeEpoch != "" && have.Epoch != cand.NodeEpoch
	if cached && !epochMismatch && s.isProbed(p.ID, p.ID, cand.Key, cand.Rev) {
		return false
	}
	fresh := cached && have.Rev >= cand.Rev && !epochMismatch

	needsUpgrade := cached && needsCopyUpgrade(have.Format, have.StructureLevel, have.Fidelity, s.Archive)
	if fresh && !needsUpgrade {
		return false
	}
	if fresh && needsUpgrade {
		var probe messagesPage
		path := "/v1/sessions/messages?key=" + url.QueryEscape(cand.Key) + "&after=0&limit=1"
		if s.Archive {
			path += "&archive=1"
			if have.Complete && have.LastID > 0 && have.PrefixHash != "" {
				path += "&if_last_id=" + strconv.FormatInt(have.LastID, 10) + "&if_prefix_hash=" + url.QueryEscape(have.PrefixHash)
			}
		}
		if err := s.Fetch(ctx, p, path, &probe); err != nil {
			s.say(slog.LevelWarn, "mirror "+p.ID+" "+cand.Key, fmt.Sprintf("mirror %s/%s failed: %v", p.Name, cand.Key, err))
			return true
		}
		if s.Archive && probe.Unchanged && probe.ArchiveFidelity &&
			(probe.Epoch == "" || have.Epoch == "" || probe.Epoch == have.Epoch) {
			bumpEpoch := have.Epoch
			if bumpEpoch == "" {
				bumpEpoch = cand.NodeEpoch
			}
			if bumpEpoch == "" {
				bumpEpoch = probe.Epoch
			}
			bumpRev := max(have.Rev, probe.Rev)
			bumpFormat := max(have.Format, probe.Format)
			bumpLevel := maxLevelPtr(have.StructureLevel, probe.StructureLevel)
			err := s.Store.BumpCopyFidelity(ctx, p.ID, cand.Key, bumpEpoch, have.gen, bumpRev, bumpFormat, bumpLevel, have.PrefixHash)
			if err == nil {
				s.updateProbedWithFidelity(p.ID, p.ID, cand.Key, cand.Rev, bumpFormat, bumpLevel, copyFidelityArchive, true)
				s.say(slog.LevelInfo, "mirror "+p.ID+" "+cand.Key, "")
				return true
			}
			if !errors.Is(err, ErrFeedChanged) {
				s.say(slog.LevelWarn, "mirror "+p.ID+" "+cand.Key, fmt.Sprintf("mirror %s/%s failed: %v", p.Name, cand.Key, err))
				return true
			}
		}
		probeFidelity := copyFidelityWire
		if s.Archive && probe.ArchiveFidelity {
			probeFidelity = copyFidelityArchive
		}
		if noCopyUpgrade(have.Format, have.StructureLevel, have.Fidelity, probe.Format, probe.StructureLevel, probeFidelity, s.Archive) ||
			(have.Complete && have.Rev == cand.Rev && probeFidelity < have.Fidelity && noStructureUpgrade(have.Format, have.StructureLevel, probe.Format, probe.StructureLevel)) {
			s.setProbeNoUpgrade(ctx, p.ID, p.ID, cand.Key, cand.Rev, have, probeFidelity)
			s.say(slog.LevelInfo, "mirror "+p.ID+" "+cand.Key, "")
			return true
		}
	}
	made, reconciled, err := s.fetchCopyWithReconcile(ctx, p, cand.Key)
	if err != nil {
		if errors.Is(err, errFidelityDowngrade) || errors.Is(err, errIncompleteDowngrade) {
			s.setProbeNoUpgrade(ctx, p.ID, p.ID, cand.Key, cand.Rev, have, copyFidelityWire)
			s.say(slog.LevelInfo, "mirror "+p.ID+" "+cand.Key, "")
			return true
		}
		if errors.Is(err, errDegradedCopyRejected) {
			s.say(slog.LevelInfo, "mirror "+p.ID+" "+cand.Key, "")
			return true
		}
		s.say(slog.LevelWarn, "mirror "+p.ID+" "+cand.Key, fmt.Sprintf("mirror %s/%s failed: %v", p.Name, cand.Key, err))
		return true
	}
	if !reconciled && made.Complete && made.Rev >= cand.Rev {
		s.updateProbedWithFidelity(p.ID, p.ID, cand.Key, cand.Rev, made.Format, made.StructureLevel, made.Fidelity, s.Archive)
	}
	s.say(slog.LevelInfo, "mirror "+p.ID+" "+cand.Key, "")
	return true
}

// ArchiveChanges serves GET /v1/archive/sessions on an archive node.
func (s *Service) ArchiveChanges(ctx context.Context, after int64, limit int) (archiveChangesPage, error) {
	if !s.Archive {
		return archiveChangesPage{}, ErrNotFound
	}
	if err := s.Store.EnsureArchiveRevs(ctx, s.Self.ID); err != nil {
		return archiveChangesPage{}, err
	}
	epoch, err := s.Store.Epoch()
	if err != nil {
		return archiveChangesPage{}, err
	}
	changes, err := s.Store.ArchiveChanges(ctx, s.Self.ID, after, limit+1)
	if err != nil {
		return archiveChangesPage{}, err
	}
	changes, more := page(changes, limit)
	if changes == nil {
		changes = []archiveChange{}
	}
	return archiveChangesPage{Epoch: epoch, Changes: changes, More: more}, nil
}

// ArchiveMessages serves GET /v1/archive/messages on an archive node from a
// single read-only SQLite snapshot so concurrent mirrorOne replacements cannot
// tear generation reads.
func (s *Service) ArchiveMessages(ctx context.Context, node, key string, after int64, limit int) (messagesPage, error) {
	if !s.Archive || node == "" || key == "" {
		return messagesPage{}, ErrNotFound
	}
	return s.Store.ArchiveMessagesPage(ctx, node, key, after, limit, PageBudget)
}

// ArchiveSearch serves GET /v1/archive/search on an archive node.
func (s *Service) ArchiveSearch(ctx context.Context, node string, q SearchQuery, goneOnly bool) (LocalSearchResult, error) {
	if !s.Archive || node == "" {
		return LocalSearchResult{}, ErrNotFound
	}
	r, held, err := s.Store.SearchArchive(ctx, node, q, goneOnly)
	if err != nil {
		return LocalSearchResult{}, err
	}
	if !held {
		return LocalSearchResult{}, ErrNotFound
	}
	return r, nil
}

// PullArchive reads new archive feed entries from an archive peer into this
// node's store, tracking progress per archive peer in archive_cursors.
func (s *Service) PullArchive(ctx context.Context, p Peer) error {
	s.pulling.Lock()
	defer s.pulling.Unlock()
	cur, err := s.Store.archiveCursor(ctx, p.ID)
	if err != nil {
		return err
	}
	cursor, epoch := cur.Cursor, cur.Epoch
	for range maxPullPages {
		var pg archiveChangesPage
		path := "/v1/archive/sessions?after=" + strconv.FormatInt(cursor, 10) + "&limit=" + strconv.Itoa(MaxPage)
		if err := s.Fetch(ctx, p, path, &pg); err != nil {
			return err
		}
		if pg.Epoch == "" || len(pg.Changes) > MaxPage {
			return errors.New("the answer is not a page of an archive feed")
		}
		if pg.Epoch != epoch {
			s.clearSiblingMissingForPeer(p.ID)
			if cursor != 0 {
				cursor, epoch = 0, pg.Epoch
				if err := s.Store.applyArchive(ctx, s.Self.ID, p.ID, epoch, nil, 0, false, s.Archive); err != nil {
					return err
				}
				continue
			}
			epoch = pg.Epoch
		}
		next := cursor
		for _, c := range pg.Changes {
			if c.ArchiveRev <= next {
				return errors.New("the archive feed does not go forward")
			}
			next = c.ArchiveRev
		}
		done := !pg.More || len(pg.Changes) == 0
		if err := s.Store.applyArchive(ctx, s.Self.ID, p.ID, epoch, pg.Changes, next, done, s.Archive); err != nil {
			return err
		}
		for _, c := range pg.Changes {
			s.clearSiblingMissing(p.ID, c.Node, c.Key)
		}
		cursor = next
		if done {
			return nil
		}
	}
	return nil
}

// fetchCopyFromArchive downloads a session's messages from an archive peer into
// the local store. Caller must hold lockCopy(targetNode, key).
func (s *Service) fetchCopyFromArchive(ctx context.Context, archivePeer Peer, targetNode, key, targetEpoch string, have Cached, cached bool) (made Cached, archiveStale bool, err error) {
	s.deletePushDraft([2]string{targetNode, key})
	gen, err := s.Store.NewCopy(ctx, targetNode, key)
	if err != nil {
		return Cached{}, false, err
	}
	dropGen := gen
	defer func() {
		if err != nil {
			s.Store.DropCopy(context.WithoutCancel(ctx), targetNode, key, dropGen)
		}
	}()

	var copyEpoch string
	var rev int64
	format := 0
	var level *int
	complete, sourceIncomplete := false, false
	sawNonEmpty := false
	allNonEmptyArchiveFidelity := true
	emptyArchiveFidelity := false
	ing := newCopyIngester(clampArchiveMessage, 0, 0, "")
	for n := 0; n < maxCopyPages; n++ {
		var pg messagesPage
		path := "/v1/archive/messages?node=" + url.QueryEscape(targetNode) +
			"&key=" + url.QueryEscape(key) +
			"&after=" + strconv.FormatInt(ing.lastID, 10) + "&limit=" + strconv.Itoa(MaxPage)
		if err := s.Fetch(ctx, archivePeer, path, &pg); err != nil {
			return Cached{}, false, err
		}
		if len(pg.Messages) > MaxPage {
			return Cached{}, false, errors.New("the answer is not a page of a session")
		}
		if pg.Incomplete {
			sourceIncomplete = true
		}
		if pg.Stale {
			archiveStale = true
		}
		if len(pg.Messages) > 0 {
			sawNonEmpty = true
			if !pg.ArchiveFidelity {
				allNonEmptyArchiveFidelity = false
			}
		} else if !sawNonEmpty && !pg.More {
			emptyArchiveFidelity = pg.ArchiveFidelity
		}
		if n == 0 {
			copyEpoch = pg.Epoch
			rev = pg.Rev
			format = pg.Format
			level = pg.StructureLevel
			if targetEpoch != "" && copyEpoch != "" && copyEpoch != targetEpoch {
				return Cached{}, false, ErrFeedChanged
			}
			pageFidelity := copyFidelityWire
			if pg.ArchiveFidelity {
				pageFidelity = copyFidelityArchive
			}
			if cached && (copyEpoch == "" || have.Epoch == copyEpoch) {
				if rev < have.Rev {
					return Cached{}, false, errArchiveNotNewer
				}
				if rev == have.Rev {
					if have.Complete && pg.Incomplete {
						return Cached{}, false, errArchiveNotNewer
					}
					if (have.Complete || pg.Incomplete) &&
						noCopyUpgrade(have.Format, have.StructureLevel, have.Fidelity, format, level, pageFidelity, s.Archive) {
						return Cached{}, false, errArchiveNotNewer
					}
				}
			}
		} else {
			if (copyEpoch != "" && pg.Epoch != "" && pg.Epoch != copyEpoch) || (strings.HasPrefix(key, "webchat:") && pg.Rev != rev) {
				return Cached{}, false, ErrFeedChanged
			}
			format = min(format, pg.Format)
			if level == nil || pg.StructureLevel == nil {
				level = nil
			} else {
				v := min(*level, *pg.StructureLevel)
				level = &v
			}
		}

		keep, err := ing.ingestPage(pg.Messages)
		if err != nil {
			return Cached{}, false, err
		}
		if err := s.Store.addEncodedToCopy(ctx, targetNode, key, gen, keep); err != nil {
			return Cached{}, false, err
		}
		if ing.cutAtMax {
			break
		}
		if !pg.More || len(pg.Messages) == 0 {
			complete = !sourceIncomplete
			break
		}
	}
	fidelity := copyFidelityWire
	if (sawNonEmpty && allNonEmptyArchiveFidelity) || (!sawNonEmpty && emptyArchiveFidelity) {
		fidelity = copyFidelityArchive
	}
	rec, err := s.maybeReconcileDegradedCopy(ctx, targetNode, key, copyEpoch, have, cached, gen, complete, format, level, fidelity, ing.prefixHash)
	if err != nil {
		return Cached{}, false, err
	}
	if rec.rejected {
		s.setDegradedProbed(archivePeer.ID, targetNode, key, rev, fidelity)
		return Cached{}, false, errArchiveNotNewer
	}
	dropGen = rec.gen
	if err := s.Store.useCopy(ctx, targetNode, key, copyEpoch, rec.gen, rev, rec.complete, rec.format, rec.level, rec.fidelity, rec.prefixHash, true); err != nil {
		if errors.Is(err, errIncompleteDowngrade) || errors.Is(err, errFidelityDowngrade) {
			return Cached{}, false, errArchiveNotNewer
		}
		return Cached{}, false, err
	}
	if rec.merged && needsCopyUpgrade(rec.format, rec.level, rec.fidelity, s.Archive) {
		s.setDegradedProbed(archivePeer.ID, targetNode, key, rev, rec.fidelity)
	} else if rec.complete {
		s.updateProbedWithFidelity(archivePeer.ID, targetNode, key, rev, rec.format, rec.level, rec.fidelity, s.Archive)
	} else {
		s.clearProbed(archivePeer.ID, targetNode, key)
	}
	made, _, err = s.Store.Cached(ctx, targetNode, key)
	return made, archiveStale, err
}

// archivePeers returns online compatible archive peers (excluding self and
// excludeID), sorted deterministically by peer ID.
func (s *Service) archivePeers(peers []Peer, excludeID string) []Peer {
	var out []Peer
	for _, p := range peers {
		if p.Archive && p.Online && p.Addr != "" && p.Protocol == s.Protocol && p.ID != excludeID && p.ID != s.Self.ID {
			out = append(out, p)
		}
	}
	slices.SortFunc(out, func(a, b Peer) int { return cmp.Compare(a.ID, b.ID) })
	return out
}

// ForgetLocal purges (node, key) in this node's own store (used by both local
// Forget and peer POST /v1/archive/forget).
func (s *Service) ForgetLocal(ctx context.Context, node, key string) error {
	if node == "" || key == "" {
		return errors.New("forget requires node and key")
	}
	if !s.Archive && node != s.Self.ID {
		return ErrNotFound
	}
	defer s.lockCopy(node, key)()
	s.deletePushDraft([2]string{node, key})
	return s.Store.Forget(ctx, s.Self.ID, node, key, s.Archive)
}

// forgetTargets returns every peer ID that must confirm POST /v1/archive/forget
// for a session belonging to targetNodeID: targetNodeID itself (when not self)
// plus all known archive peers.
func (s *Service) forgetTargets(ctx context.Context, targetNodeID string, peers []Peer) []string {
	set := make(map[string]bool)
	if targetNodeID != "" && targetNodeID != s.Self.ID {
		set[targetNodeID] = true
	}
	for _, p := range peers {
		if p.Archive && p.ID != "" && p.ID != s.Self.ID {
			set[p.ID] = true
		}
	}
	if curNodes, err := s.Store.ArchiveCursorNodes(ctx); err == nil {
		for _, id := range curNodes {
			if id != "" && id != s.Self.ID {
				set[id] = true
			}
		}
	}
	out := make([]string, 0, len(set))
	for id := range set {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

// Forget resolves [node]/key, purges it locally, and forwards
// POST /v1/archive/forget to the target origin peer (if not self) and all
// known archive peers. Explicit NODE/KEY retries are accepted even if already
// marked purged locally; any peer that is offline or fails is persisted as
// pending_forget=1 and retried automatically in Round(ctx).
func (s *Service) Forget(ctx context.Context, nodeName, key string) (ForgetResult, error) {
	if key == "" {
		return ForgetResult{}, errors.New("missing session key")
	}
	nodes, err := s.nodes(ctx, false)
	if err != nil {
		return ForgetResult{}, err
	}
	explicitNode := nodeName != ""
	if !explicitNode {
		ids, err := s.Store.ResolveKeyNodes(ctx, key)
		if err != nil {
			return ForgetResult{}, err
		}
		if len(ids) == 0 {
			return ForgetResult{}, fmt.Errorf("%w: key %q", ErrNotFound, key)
		}
		if len(ids) > 1 {
			refs := make([]string, 0, len(ids))
			for _, id := range ids {
				n := nodes[id]
				if n == nil {
					n = &Node{ID: id}
				}
				refs = append(refs, ref(n, nodes, key))
			}
			return ForgetResult{}, fmt.Errorf("several nodes have this key; use one of: %s", strings.Join(refs, ", "))
		}
		nodeName = ids[0]
	}
	n, err := resolve(nodes, nodeName)
	if err != nil {
		return ForgetResult{}, err
	}
	_, _, _, ok, err := s.Store.LookupAny(ctx, n.ID, key)
	if err != nil {
		return ForgetResult{}, err
	}
	if !ok {
		if explicitNode {
			purged, err := s.Store.IsPurged(ctx, n.ID, key)
			if err != nil {
				return ForgetResult{}, err
			}
			ok = purged
		}
		if !ok {
			return ForgetResult{}, fmt.Errorf("%w %q on %s", ErrNotFound, key, n.Name)
		}
	}

	allPeers := s.Peers()
	peersByID := make(map[string]Peer, len(allPeers))
	for _, p := range allPeers {
		peersByID[p.ID] = p
	}
	var targets []string
	if s.Post != nil {
		targets = s.forgetTargets(ctx, n.ID, allPeers)
	}

	unlock := s.lockCopy(n.ID, key)
	s.deletePushDraft([2]string{n.ID, key})
	err = s.Store.forget(ctx, s.Self.ID, n.ID, key, s.Archive, s.Post != nil, targets)
	unlock()
	if err != nil {
		return ForgetResult{}, err
	}

	res := ForgetResult{Ref: ref(n, nodes, key), NodeID: n.ID, Node: n.Name, Key: key}
	path := "/v1/archive/forget?node=" + url.QueryEscape(n.ID) + "&key=" + url.QueryEscape(key)
	for _, peerID := range targets {
		p, known := peersByID[peerID]
		label := peerID
		if known && p.Name != "" {
			label = p.Name
		} else if nd := nodes[peerID]; nd != nil && nd.Name != "" {
			label = nd.Name
		}
		if s.Post != nil && known && p.Online && p.Addr != "" && p.Protocol == s.Protocol && (p.Archive || peerID == n.ID) {
			var ack struct {
				OK bool `json:"ok"`
			}
			if err := s.Post(ctx, p, path, nil, &ack); err != nil {
				s.Log.Warn("forwarding forget to peer failed", "peer", label, "node", n.ID, "key", key, "err", err)
				res.Errors = append(res.Errors, fmt.Sprintf("%s: %v", label, err))
				res.Pending = append(res.Pending, label)
			} else if err := s.Store.AckPendingForget(context.WithoutCancel(ctx), n.ID, key, peerID); err != nil {
				s.Log.Warn("acknowledging pending forget failed", "peer", label, "node", n.ID, "key", key, "err", err)
				res.Errors = append(res.Errors, fmt.Sprintf("%s: %v", label, err))
				res.Pending = append(res.Pending, label)
			}
			continue
		}
		if s.Post != nil {
			res.Pending = append(res.Pending, label)
		}
	}
	return res, nil
}

// retryPendingForgets delivers any queued POST /v1/archive/forget requests to
// peers that are now online and compatible, clearing pending_forget once all
// target peers have acknowledged.
func (s *Service) retryPendingForgets(ctx context.Context, peers []Peer) {
	if s.Post == nil {
		return
	}
	items, err := s.Store.PendingForgets(ctx)
	if err != nil {
		s.say(slog.LevelWarn, "pending-forgets", "reading pending forgets failed: "+err.Error())
		return
	}
	s.say(slog.LevelInfo, "pending-forgets", "")
	if len(items) == 0 {
		return
	}
	peersByID := make(map[string]Peer, len(peers))
	for _, p := range peers {
		peersByID[p.ID] = p
	}
	for _, pf := range items {
		if ctx.Err() != nil {
			return
		}
		if pf.Peer == "" {
			targets := s.forgetTargets(ctx, pf.Node, peers)
			if err := s.Store.SetPendingForget(ctx, pf.Node, pf.Key, targets); err != nil {
				continue
			}
			for _, peerID := range targets {
				s.deliverPendingForget(ctx, pf.Node, pf.Key, peerID, peersByID)
			}
			continue
		}
		s.deliverPendingForget(ctx, pf.Node, pf.Key, pf.Peer, peersByID)
	}
}

func (s *Service) deliverPendingForget(ctx context.Context, node, key, peerID string, peersByID map[string]Peer) {
	p, ok := peersByID[peerID]
	if !ok || !p.Online || p.Addr == "" || p.Protocol != s.Protocol || (!p.Archive && peerID != node) {
		return
	}
	path := "/v1/archive/forget?node=" + url.QueryEscape(node) + "&key=" + url.QueryEscape(key)
	var ack struct {
		OK bool `json:"ok"`
	}
	subject := "forget " + peerID + " " + node + " " + key
	if err := s.Post(ctx, p, path, nil, &ack); err != nil {
		s.say(slog.LevelWarn, subject, fmt.Sprintf("retrying forget %s/%s on %s failed: %v", node, key, p.Name, err))
		return
	}
	s.say(slog.LevelInfo, subject, "")
	if err := s.Store.AckPendingForget(context.WithoutCancel(ctx), node, key, peerID); err != nil {
		s.Log.Warn("acknowledging pending forget failed", "peer", p.Name, "node", node, "key", key, "err", err)
	}
}

// Purged returns a keyset-paginated page of explicit forget tombstones
// (purged=1 or pending_forget=1) recorded in this node's store, ordered by
// (node_id ASC, key ASC).
func (s *Service) Purged(ctx context.Context, after string, limit int) (PurgedPage, error) {
	var afterNode, afterKey string
	if after != "" {
		c, err := parsePurgedCursor(after)
		if err != nil {
			return PurgedPage{}, err
		}
		afterNode, afterKey = c.Node, c.Key
	}
	if limit < 1 {
		limit = MaxPage
	}
	limit = min(limit, MaxPage)
	entries, err := s.Store.PurgedSessions(ctx, afterNode, afterKey, limit+1)
	if err != nil {
		return PurgedPage{}, err
	}
	next := ""
	if len(entries) > limit {
		entries = entries[:limit]
		last := entries[len(entries)-1]
		next = purgedCursor{Node: last.NodeID, Key: last.Key}.String()
	}
	if entries == nil {
		entries = []PurgedEntry{}
	}
	var peerNames map[string]string
	for i := range entries {
		if entries[i].Node != "" {
			continue
		}
		if entries[i].NodeID == s.Self.ID {
			entries[i].Node = s.Self.Name
			continue
		}
		if s.Peers != nil {
			if peerNames == nil {
				peers := s.Peers()
				peerNames = make(map[string]string, len(peers))
				for _, p := range peers {
					if p.ID != "" && p.Name != "" {
						peerNames[p.ID] = p.Name
					}
				}
			}
			entries[i].Node = peerNames[entries[i].NodeID]
		}
	}
	return PurgedPage{Sessions: entries, Next: next}, nil
}
