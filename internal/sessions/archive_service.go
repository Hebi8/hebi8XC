package sessions

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

// errArchiveNotNewer indicates an archive peer holds a copy no newer or richer
// than the copy already cached on this node.
var errArchiveNotNewer = errors.New("archive copy is not newer than local cache")

// ForgetResult is the answer of POST /v1/sessions/forget on the control socket.
type ForgetResult struct {
	Ref    string   `json:"ref"`
	NodeID string   `json:"node_id"`
	Node   string   `json:"node"`
	Key    string   `json:"key"`
	Errors []string `json:"errors,omitempty"`
}

func (s *Service) beginReading(node, key string) {
	s.mu.Lock()
	if s.reading == nil {
		s.reading = make(map[[2]string]int)
	}
	s.reading[[2]string{node, key}]++
	s.mu.Unlock()
}

func (s *Service) endReading(node, key string) {
	s.mu.Lock()
	k := [2]string{node, key}
	if s.reading[k]--; s.reading[k] <= 0 {
		delete(s.reading, k)
	}
	s.mu.Unlock()
}

// evictCopies trims cached remote message copies on light nodes to CopyCacheBytes,
// preserving any copy currently locked or being read, plus (keepNode, keepKey).
func (s *Service) evictCopies(ctx context.Context, keepNode, keepKey string) {
	if s.Archive || s.CopyCacheBytes <= 0 {
		return
	}
	skip := make(map[[2]string]bool)
	if keepNode != "" && keepKey != "" {
		skip[[2]string{keepNode, keepKey}] = true
	}
	s.mu.Lock()
	for name := range s.copying {
		if node, key, ok := strings.Cut(name, "\x00"); ok {
			skip[[2]string{node, key}] = true
		}
	}
	for k := range s.reading {
		skip[k] = true
	}
	s.mu.Unlock()
	if _, err := s.Store.EvictCopies(ctx, s.CopyCacheBytes, skip); err != nil {
		s.Log.Warn("evicting cached copies failed", "err", err)
	}
}

// mirror eagerly mirrors all online compatible peers' non-gone sessions on an
// archive node, sequentially with lockCopy. One failing session logs a warning
// via say and never blocks mirroring the rest.
func (s *Service) mirror(ctx context.Context) {
	if err := s.Store.EnsureArchiveRevs(ctx, s.Self.ID); err != nil {
		s.say(slog.LevelWarn, "archive-revs", "assigning archive revisions failed: "+err.Error())
	} else {
		s.say(slog.LevelInfo, "archive-revs", "")
	}
	var online []Peer
	for _, p := range s.Peers() {
		if p.Online && p.Addr != "" && p.Protocol == s.Protocol {
			online = append(online, p)
		}
	}
	slices.SortFunc(online, func(a, b Peer) int { return cmp.Compare(a.ID, b.ID) })

	for _, p := range online {
		if ctx.Err() != nil {
			return
		}
		cands, err := s.Store.MirrorCandidates(ctx, p.ID)
		if err != nil {
			s.say(slog.LevelWarn, "mirror "+p.ID, fmt.Sprintf("listing sessions to mirror from %s: %v", p.Name, err))
			continue
		}
		s.say(slog.LevelInfo, "mirror "+p.ID, "")
		for _, cand := range cands {
			if ctx.Err() != nil {
				return
			}
			s.mirrorOne(ctx, p, cand)
		}
	}
}

func (s *Service) mirrorOne(ctx context.Context, p Peer, cand mirrorCandidate) {
	defer s.lockCopy(p.ID, cand.Key)()
	have, cached, err := s.Store.Cached(ctx, p.ID, cand.Key)
	if err != nil {
		s.say(slog.LevelWarn, "mirror "+p.ID+" "+cand.Key, fmt.Sprintf("mirror %s/%s failed: %v", p.Name, cand.Key, err))
		return
	}
	epochMismatch := cand.CopyEpoch != "" && cand.NodeEpoch != "" && cand.CopyEpoch != cand.NodeEpoch
	fresh := cached && have.Rev >= cand.Rev && !epochMismatch

	s.mu.Lock()
	probedRev, probed := s.probed[[2]string{p.ID, cand.Key}]
	s.mu.Unlock()
	needsFormat := cached && (have.Format < 1 || have.StructureLevel == nil) && (!probed || probedRev != cand.Rev)
	if fresh && !needsFormat {
		return
	}
	if fresh && needsFormat {
		var probe messagesPage
		path := "/v1/sessions/messages?key=" + url.QueryEscape(cand.Key) + "&after=0&limit=1"
		if err := s.Fetch(ctx, p, path, &probe); err != nil {
			s.say(slog.LevelWarn, "mirror "+p.ID+" "+cand.Key, fmt.Sprintf("mirror %s/%s failed: %v", p.Name, cand.Key, err))
			return
		}
		if probe.Format <= have.Format && (have.StructureLevel != nil || probe.StructureLevel == nil) {
			s.mu.Lock()
			if s.probed == nil {
				s.probed = map[[2]string]int64{}
			}
			s.probed[[2]string{p.ID, cand.Key}] = cand.Rev
			s.mu.Unlock()
			s.say(slog.LevelInfo, "mirror "+p.ID+" "+cand.Key, "")
			return
		}
	}
	if _, err := s.fetchCopy(ctx, p, cand.Key); err != nil {
		s.say(slog.LevelWarn, "mirror "+p.ID+" "+cand.Key, fmt.Sprintf("mirror %s/%s failed: %v", p.Name, cand.Key, err))
		return
	}
	s.say(slog.LevelInfo, "mirror "+p.ID+" "+cand.Key, "")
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

// ArchiveMessages serves GET /v1/archive/messages on an archive node.
func (s *Service) ArchiveMessages(ctx context.Context, node, key string, after int64, limit int) (messagesPage, error) {
	if !s.Archive || node == "" || key == "" {
		return messagesPage{}, ErrNotFound
	}
	purged, err := s.Store.IsPurged(ctx, node, key)
	if err != nil {
		return messagesPage{}, err
	}
	if purged {
		return messagesPage{}, ErrNotFound
	}
	if _, _, _, ok, err := s.Store.LookupAny(ctx, node, key); err != nil {
		return messagesPage{}, err
	} else if !ok {
		return messagesPage{}, ErrNotFound
	}
	cp, ok, err := s.Store.Cached(ctx, node, key)
	if err != nil {
		return messagesPage{}, err
	}
	if !ok {
		return messagesPage{}, ErrNotFound
	}
	msgs, more, err := s.Store.CachedMessages(ctx, node, key, cp, after, limit, PageBudget)
	if err != nil {
		return messagesPage{}, err
	}
	if msgs == nil {
		msgs = []Message{}
	}
	nodeEpoch, err := s.Store.CopyEpoch(ctx, node, key)
	if err != nil {
		return messagesPage{}, err
	}
	return messagesPage{
		Epoch:          nodeEpoch,
		Rev:            cp.Rev,
		Format:         cp.Format,
		StructureLevel: cp.StructureLevel,
		Messages:       msgs,
		More:           more,
	}, nil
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

// PullArchive reads new archive feed entries from an archive peer into a light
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
			if cursor != 0 {
				cursor, epoch = 0, pg.Epoch
				if err := s.Store.ApplyArchive(ctx, s.Self.ID, p.ID, epoch, nil, 0, false); err != nil {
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
		if err := s.Store.ApplyArchive(ctx, s.Self.ID, p.ID, epoch, pg.Changes, next, done); err != nil {
			return err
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
func (s *Service) fetchCopyFromArchive(ctx context.Context, archivePeer Peer, targetNode, key string, have Cached, cached bool) (made Cached, err error) {
	gen, err := s.Store.NewCopy(ctx, targetNode, key)
	if err != nil {
		return Cached{}, err
	}
	defer func() {
		if err != nil {
			s.Store.DropCopy(context.WithoutCancel(ctx), targetNode, key, gen)
		}
	}()

	var copyEpoch string
	var rev, after int64
	format := 0
	var level *int
	size, writtenBytes, complete := 0, int64(0), false
pages:
	for n := 0; n < maxCopyPages; n++ {
		var pg messagesPage
		path := "/v1/archive/messages?node=" + url.QueryEscape(targetNode) +
			"&key=" + url.QueryEscape(key) +
			"&after=" + strconv.FormatInt(after, 10) + "&limit=" + strconv.Itoa(MaxPage)
		if err := s.Fetch(ctx, archivePeer, path, &pg); err != nil {
			return Cached{}, err
		}
		if len(pg.Messages) > MaxPage {
			return Cached{}, errors.New("the answer is not a page of a session")
		}
		if n == 0 {
			copyEpoch = pg.Epoch
			rev = pg.Rev
			format = pg.Format
			level = pg.StructureLevel
			if cached && (rev < have.Rev || (rev == have.Rev && format <= have.Format && (have.StructureLevel != nil || level == nil))) {
				return Cached{}, errArchiveNotNewer
			}
		} else {
			if copyEpoch != "" && pg.Epoch != "" && pg.Epoch != copyEpoch {
				return Cached{}, ErrFeedChanged
			}
			format = min(format, pg.Format)
			if level == nil || pg.StructureLevel == nil {
				level = nil
			} else {
				v := min(*level, *pg.StructureLevel)
				level = &v
			}
		}

		keep := pg.Messages[:0]
		for _, m := range pg.Messages {
			if m.ID <= after {
				return Cached{}, errors.New("the session does not go forward")
			}
			after = m.ID
			m = clampMessage(m)
			ms := MessageSize(m)
			if size += ms; size > maxCopyBytes {
				if err := s.Store.AddToCopy(ctx, targetNode, key, gen, keep); err != nil {
					return Cached{}, err
				}
				break pages
			}
			writtenBytes += int64(ms)
			keep = append(keep, m)
		}
		if err := s.Store.AddToCopy(ctx, targetNode, key, gen, keep); err != nil {
			return Cached{}, err
		}
		if !pg.More || len(pg.Messages) == 0 {
			complete = true
			break
		}
	}
	if err := s.Store.useCopy(ctx, targetNode, key, copyEpoch, gen, rev, complete, format, level, writtenBytes, true); err != nil {
		return Cached{}, err
	}
	s.mu.Lock()
	delete(s.probed, [2]string{targetNode, key})
	s.mu.Unlock()
	made, _, err = s.Store.Cached(ctx, targetNode, key)
	return made, err
}

// archivePeers returns online compatible archive peers (excluding excludeID),
// sorted deterministically by peer ID.
func (s *Service) archivePeers(peers []Peer, excludeID string) []Peer {
	var out []Peer
	for _, p := range peers {
		if p.Archive && p.Online && p.Addr != "" && p.Protocol == s.Protocol && p.ID != excludeID {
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
	return s.Store.Forget(ctx, s.Self.ID, node, key, s.Archive)
}

// Forget resolves [node]/key, purges it locally, and forwards
// POST /v1/archive/forget to the online target peer (if not self) and all
// online compatible archive peers.
func (s *Service) Forget(ctx context.Context, nodeName, key string) (ForgetResult, error) {
	if key == "" {
		return ForgetResult{}, errors.New("missing session key")
	}
	nodes, err := s.nodes(ctx)
	if err != nil {
		return ForgetResult{}, err
	}
	if nodeName == "" {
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
	if _, _, _, ok, err := s.Store.LookupAny(ctx, n.ID, key); err != nil {
		return ForgetResult{}, err
	} else if !ok {
		return ForgetResult{}, fmt.Errorf("%w %q on %s", ErrNotFound, key, n.Name)
	}

	unlock := s.lockCopy(n.ID, key)
	err = s.Store.Forget(ctx, s.Self.ID, n.ID, key, s.Archive)
	unlock()
	if err != nil {
		return ForgetResult{}, err
	}

	res := ForgetResult{Ref: ref(n, nodes, key), NodeID: n.ID, Node: n.Name, Key: key}
	if s.Post == nil {
		return res, nil
	}
	path := "/v1/archive/forget?node=" + url.QueryEscape(n.ID) + "&key=" + url.QueryEscape(key)
	sent := make(map[string]bool)
	for _, p := range s.Peers() {
		if !p.Online || p.Addr == "" || p.Protocol != s.Protocol || sent[p.ID] {
			continue
		}
		if (!n.Self && p.ID == n.ID) || p.Archive {
			sent[p.ID] = true
			var ack struct {
				OK bool `json:"ok"`
			}
			if err := s.Post(ctx, p, path, nil, &ack); err != nil {
				s.Log.Warn("forwarding forget to peer failed", "peer", p.Name, "node", n.ID, "key", key, "err", err)
				res.Errors = append(res.Errors, fmt.Sprintf("%s: %v", p.Name, err))
			}
		}
	}
	return res, nil
}
