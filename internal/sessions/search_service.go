package sessions

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"
)

func (s *Service) LocalSearch(ctx context.Context, q SearchQuery) (out LocalSearchResult, err error) {
	defer func() {
		if err != nil {
			if SearchInterrupted(ctx, err) {
				out.Bound(0, true)
				err = nil
			} else if errors.Is(err, ErrNoIndex) {
				err = ErrNoIndex
			} else {
				slog.WarnContext(ctx, "local search failed", "err", err)
				out.Partial = true
				out.Note = JoinNote(out.Note, searchSourceUnavailableNote)
				err = nil
			}
		}
		out = FinishSearch(out, q)
	}()
	if s.Source == nil {
		if s.Archive {
			return LocalSearchResult{Hits: []SearchHit{}}, nil
		}
		return LocalSearchResult{}, ErrNoIndex
	}
	// Snapshot the published key/revision set before limiting either source.
	rows, err := s.Store.db.QueryContext(ctx, "SELECT "+sessionColumns+",rev FROM sessions WHERE node=? AND deleted=0", s.Self.ID)
	if err != nil {
		return LocalSearchResult{}, err
	}
	q.AllowedKeys = map[string]int64{}
	q.LocalSessions = []Session{}
	for rows.Next() {
		var rev int64
		sess, e := scanSession(rows.Scan, &rev)
		if e != nil {
			err = e
			break
		}
		q.AllowedKeys[sess.Key] = rev
		q.LocalSessions = append(q.LocalSessions, sess)
	}
	re := rows.Err()
	rows.Close()
	if err != nil {
		return LocalSearchResult{}, err
	}
	if re != nil {
		return LocalSearchResult{}, re
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	r, err := searchSource(ctx, s.Source, q)
	if err != nil {
		if SearchInterrupted(ctx, err) {
			r.Bound(0, true)
			err = nil
		} else if errors.Is(err, ErrNoIndex) {
			if s.Archive {
				hasMatching := false
				for _, sess := range q.LocalSessions {
					if q.SessionMatch(sess) && (q.Since == 0 || sess.UpdatedAt >= q.Since) && (q.Until == 0 || sess.CreatedAt <= q.Until) {
						hasMatching = true
						break
					}
				}
				if !hasMatching {
					return LocalSearchResult{Hits: []SearchHit{}}, nil
				}
			}
			return r, ErrNoIndex
		} else {
			slog.WarnContext(ctx, "local search source failed", "err", err)
			r.Partial = true
			r.Note = JoinNote(r.Note, searchSourceUnavailableNote)
			err = nil
		}
	}
	for i := range r.Hits {
		h := &r.Hits[i]
		h.Rev = q.AllowedKeys[h.Key]
		h.NodeID = s.Self.ID
		h.Node = s.Self.Name
		h.Ref = s.Self.ID + "/" + h.Key
	}
	for i := range r.Sessions {
		g := &r.Sessions[i]
		g.Rev = q.AllowedKeys[g.Key]
		g.NodeID = s.Self.ID
		g.Node = s.Self.Name
		g.Ref = s.Self.ID + "/" + g.Key
	}
	return FinishSearch(r, q), nil
}

// Search takes a validated query, fans out in parallel, then searches held copies.
// PeerSearchContext is injectable so tests can expire deadlines without sleeping.
func (s *Service) Search(ctx context.Context, q SearchQuery) (SearchResult, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	nodes, err := s.nodes(ctx, false)
	if err != nil {
		if SearchInterrupted(ctx, err) {
			r := LocalSearchResult{}
			r.Bound(0, true)
			return SearchResult{Hits: []SearchHit{}, Nodes: []SearchNode{{ID: s.Self.ID, Name: s.Self.Name, Searched: "none", Partial: true, Note: "could not read the node list; " + r.Note}}}, nil
		}
		slog.WarnContext(ctx, "search node list failed", "err", err)
		return SearchResult{Hits: []SearchHit{}, Nodes: []SearchNode{{ID: s.Self.ID, Name: s.Self.Name, Searched: "none", Partial: true, Note: searchSourceUnavailableNote}}}, nil
	}

	if q.Node != "" {
		n, e := resolve(nodes, q.Node)
		if e != nil {
			return SearchResult{}, e
		}
		q.Node = n.ID
	}
	peerList := s.Peers()
	peers := map[string]Peer{}
	for _, p := range peerList {
		peers[p.ID] = p
	}
	archivePeersList := s.archivePeers(peerList, s.Self.ID)
	queryArchive := func(targetID string, goneOnly bool) (LocalSearchResult, bool) {
		timeout := s.PeerSearchContext
		if timeout == nil {
			timeout = context.WithTimeout
		}
		av := q.Values()
		av.Set("node", targetID)
		if goneOnly {
			av.Set("gone_only", "true")
		}
		path := "/v1/archive/search?" + av.Encode()
		for _, ap := range archivePeersList {
			if ap.ID == targetID {
				continue
			}
			pc, stop := timeout(ctx, 5*time.Second)
			var ar LocalSearchResult
			e := s.Fetch(pc, ap, path, &ar)
			stop()
			if e == nil && len(ar.Hits) <= MaxPage && len(ar.Sessions) <= MaxPage {
				if purged, pe := s.Store.PurgedKeys(ctx, targetID); pe == nil && len(purged) > 0 {
					filterPurgedSearchResult(&ar, purged)
				}
				return ar, true
			}
		}
		return LocalSearchResult{}, false
	}
	mergeGone := func(n *Node, dst *LocalSearchResult, ar LocalSearchResult) {
		liveKeys, _ := s.Store.LiveKeys(ctx, n.ID)
		if liveKeys == nil {
			liveKeys = map[string]bool{}
		}
		for i := range dst.Hits {
			dst.Hits[i].NodeID = n.ID
			liveKeys[dst.Hits[i].Key] = true
		}
		for i := range dst.Sessions {
			dst.Sessions[i].NodeID = n.ID
			liveKeys[dst.Sessions[i].Key] = true
		}
		for _, h := range ar.Hits {
			if liveKeys[h.Key] {
				continue
			}
			h.NodeID = n.ID
			dst.Hits = append(dst.Hits, h)
		}
		for _, g := range ar.Sessions {
			if liveKeys[g.Key] {
				continue
			}
			g.NodeID = n.ID
			dst.Sessions = append(dst.Sessions, g)
		}
		dst.Partial = dst.Partial || ar.Partial
		dst.More = dst.More || ar.More
		dst.ScannedSince = max(dst.ScannedSince, ar.ScannedSince)
		dst.Note = JoinNote(dst.Note, ar.Note)
		*dst = FinishSearch(*dst, q)
	}
	type answer struct {
		node SearchNode
		r    LocalSearchResult
	}
	answers := make(chan answer, len(nodes))
	for _, n := range nodes {
		if q.Node != "" && n.ID != q.Node {
			continue
		}
		go func(n *Node) {
			a := answer{node: SearchNode{ID: n.ID, Name: n.Name, Searched: "none"}}
			if n.Self {
				r, e := s.LocalSearch(ctx, q)
				a.r = r
				if e == nil {
					a.node.Searched = "live"
					if hasGone, _ := s.Store.HasGone(ctx, n.ID); hasGone {
						if s.Archive {
							ar, covered, held, se := s.Store.SearchArchivedSelf(ctx, n.ID, q, true)
							if se == nil && held {
								if ar.Partial {
									if sib, ok := queryArchive(n.ID, true); ok {
										mergeSiblingArchiveResult(n.ID, &ar, sib, covered, q)
									}
								}
								mergeGone(n, &a.r, ar)
							} else if sib, ok := queryArchive(n.ID, true); ok {
								mergeGone(n, &a.r, sib)
							} else {
								a.node.Partial = true
								a.node.Note = JoinNote(a.node.Note, "archived sessions unavailable")
							}
						} else if ar, ok := queryArchive(n.ID, true); ok {
							mergeGone(n, &a.r, ar)
						} else if ar, _, held, se := s.Store.SearchArchivedSelf(ctx, n.ID, q, false); se == nil && held {
							mergeGone(n, &a.r, ar)
							a.node.Partial = true
							a.node.Note = JoinNote(a.node.Note, "searched held copies; archived sessions unavailable")
						} else {
							a.node.Partial = true
							a.node.Note = JoinNote(a.node.Note, "archived sessions unavailable")
						}
					}
				} else if errors.Is(e, ErrNoIndex) {
					// A fixed fact about this machine, not an internal error.
					a.node.Partial = true
					a.node.Note = JoinNote(a.node.Note, ErrNoIndex.Error())
				} else {
					a.node.Partial = true
					slog.WarnContext(ctx, "search source failed", "err", e)
					a.node.Note = JoinNote(a.node.Note, searchSourceUnavailableNote)
				}
			} else {
				copyCtx, stopCopy := context.WithTimeout(ctx, 8*time.Second)
				defer stopCopy()
				type copyAnswer struct {
					r       LocalSearchResult
					covered map[string]bool
					held    bool
					err     error
				}
				copies := make(chan copyAnswer, 1)
				if s.Archive {
					go func() {
						r, cov, held, e := s.Store.SearchArchiveWithCoverage(copyCtx, n.ID, q, false)
						copies <- copyAnswer{r, cov, held, e}
					}()
				} else {
					go func() {
						r, held, e := s.Store.SearchCopies(copyCtx, n.ID, q)
						copies <- copyAnswer{r: r, held: held, err: e}
					}()
				}
				p := peers[n.ID]
				live := false
				peerFailed := false
				if p.Online && p.Addr != "" && p.Protocol == s.Protocol {
					timeout := s.PeerSearchContext
					if timeout == nil {
						timeout = context.WithTimeout
					}
					pc, stop := timeout(ctx, 5*time.Second)
					e := s.Fetch(pc, p, "/v1/sessions/search?"+q.Values().Encode(), &a.r)
					stop()
					live = e == nil && len(a.r.Hits) <= MaxPage && len(a.r.Sessions) <= MaxPage
					if live {
						if purged, pe := s.Store.PurgedKeys(ctx, n.ID); pe == nil && len(purged) > 0 {
							filterPurgedSearchResult(&a.r, purged)
						}
						a.node.Searched = "live"
						if hasGone, _ := s.Store.HasGone(ctx, n.ID); hasGone {
							if s.Archive {
								ar, covered, held, e := s.Store.SearchArchiveWithCoverage(copyCtx, n.ID, q, true)
								if e == nil && held {
									if ar.Partial {
										if sib, ok := queryArchive(n.ID, true); ok {
											mergeSiblingArchiveResult(n.ID, &ar, sib, covered, q)
										}
									}
									mergeGone(n, &a.r, ar)
								} else if sib, ok := queryArchive(n.ID, true); ok {
									mergeGone(n, &a.r, sib)
								} else {
									a.node.Partial = true
									a.node.Note = JoinNote(a.node.Note, "archived sessions unavailable")
								}
							} else if ar, ok := queryArchive(n.ID, true); ok {
								mergeGone(n, &a.r, ar)
							} else {
								a.node.Partial = true
								a.node.Note = JoinNote(a.node.Note, "archived sessions unavailable")
							}
						}
					} else {
						peerFailed = true
					}
				}
				if !live {
					if s.Archive {
						copied := <-copies
						r, covered, held, e := copied.r, copied.covered, copied.held, copied.err
						if e == nil && held {
							a.r = r
							a.node.Searched = "archive"
							if r.Partial {
								if sib, ok := queryArchive(n.ID, false); ok {
									mergeSiblingArchiveResult(n.ID, &a.r, sib, covered, q)
								}
							}
						} else if !held {
							if sib, ok := queryArchive(n.ID, false); ok {
								a.r = sib
								a.node.Searched = "archive"
							} else {
								a.r = r
								if peerFailed {
									a.node.Note = JoinNote(a.node.Note, "peer search unavailable")
								}
								if e != nil {
									a.node.Partial = true
									slog.WarnContext(ctx, "search source failed", "err", e)
									a.node.Note = JoinNote(a.node.Note, searchSourceUnavailableNote)
									if SearchInterrupted(ctx, e) {
										a.r.Bound(0, true)
									}
								}
							}
						} else {
							a.r = r
							a.node.Searched = "archive"
							a.node.Partial = true
							slog.WarnContext(ctx, "search source failed", "err", e)
							a.node.Note = JoinNote(a.node.Note, searchSourceUnavailableNote)
							if SearchInterrupted(ctx, e) {
								a.r.Bound(0, true)
							}
						}
					} else if ar, ok := queryArchive(n.ID, false); ok {
						a.r = ar
						a.node.Searched = "archive"
						if ar.Partial {
							// Merge hits/groups from concurrent local SearchCopies so
							// newer or unmirrored locally cached messages are kept
							// when the archive answer is partial.
							copied := <-copies
							if copied.err == nil && copied.held {
								mergeArchiveAndLocalCopies(n.ID, &a.r, copied.r, q)
							}
						}
					} else {
						if peerFailed {
							a.node.Note = JoinNote(a.node.Note, "peer search unavailable")
						}
						copied := <-copies
						r, held, e := copied.r, copied.held, copied.err
						a.r = r
						if held {
							a.node.Searched = "copies"
							a.node.Note = JoinNote(a.node.Note, "searched held copies")
						}
						if e != nil {
							a.node.Partial = true
							slog.WarnContext(ctx, "search source failed", "err", e)
							a.node.Note = JoinNote(a.node.Note, searchSourceUnavailableNote)
							if SearchInterrupted(ctx, e) {
								a.r.Bound(0, true)
							}
						}
					}
				}
			}
			a.node.ScannedSince = a.r.ScannedSince
			a.node.Partial = a.node.Partial || a.r.Partial
			if a.r.Note != "" {
				a.node.Note = JoinNote(a.node.Note, a.r.Note)
			}
			a.node.Note = partialNote(a.node.Note, a.node.Partial)
			for i := range a.r.Hits {
				h := &a.r.Hits[i]
				h.NodeID = n.ID
				h.Node = n.Name
				h.Ref = ref(n, nodes, h.Key)
				h.Snippet = Snippet(h.Snippet, nil)
			}
			for i := range a.r.Sessions {
				g := &a.r.Sessions[i]
				g.NodeID = n.ID
				g.Node = n.Name
				g.Ref = ref(n, nodes, g.Key)
			}
			answers <- a
		}(n)
	}
	out := SearchResult{Hits: []SearchHit{}, Nodes: []SearchNode{}}
	pending := map[string]*Node{}
	for _, n := range nodes {
		if q.Node == "" || q.Node == n.ID {
			pending[n.ID] = n
		}
	}
	for len(pending) > 0 {
		select {
		case a := <-answers:
			delete(pending, a.node.ID)
			out.Nodes = append(out.Nodes, a.node)
			out.Hits = append(out.Hits, a.r.Hits...)
			out.Sessions = append(out.Sessions, a.r.Sessions...)
			out.More = out.More || a.r.More
		case <-ctx.Done():
			for _, n := range pending {
				out.Nodes = append(out.Nodes, SearchNode{ID: n.ID, Name: n.Name, Searched: "none", Partial: true, Note: searchTimeNote})
			}
			pending = nil
		}
	}
	SortHits(out.Hits)
	if len(out.Hits) > q.Limit {
		out.Hits = out.Hits[:q.Limit]
		out.More = true
	}
	if n := fit(out.Hits); n < len(out.Hits) {
		out.Hits = out.Hits[:n]
		out.More = true
	}
	slices.SortFunc(out.Nodes, func(a, b SearchNode) int { return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID)) })
	if q.BySession {
		slices.SortFunc(out.Sessions, func(a, b SearchSession) int {
			return cmp.Or(cmp.Compare(b.UpdatedAt, a.UpdatedAt), cmp.Compare(a.NodeID, b.NodeID), cmp.Compare(a.Key, b.Key))
		})
		if len(out.Sessions) > q.Limit {
			out.Sessions = out.Sessions[:q.Limit]
			out.More = true
		}
		if n := fit(out.Sessions); n < len(out.Sessions) {
			out.Sessions = out.Sessions[:n]
			out.More = true
		}
	}

	return out, nil
}

// Around walks bounded pages, retaining only the requested preceding window.
// ID is a cursor, not an array index: Wake IDs may contain large gaps.
func (s *Service) Around(ctx context.Context, node, key string, id int64, before, after int, rev *int64) (Reading, error) {
	nodes, err := s.nodes(ctx, false)
	if err != nil {
		return Reading{}, err
	}
	if node == "" {
		ids, e := s.Store.ResolveKeyNodes(ctx, key)
		if e != nil {
			return Reading{}, e
		}
		if len(ids) == 0 {
			return Reading{}, fmt.Errorf("%w: key %q", ErrNotFound, key)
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
			return Reading{}, fmt.Errorf("several nodes have this key; use one of: %s", strings.Join(refs, ", "))
		}
		node = ids[0]
	}
	n, err := resolve(nodes, node)
	if err != nil {
		return Reading{}, err
	}
	meta, ok, err := s.Store.lookupMeta(ctx, n.ID, key)
	if err != nil {
		return Reading{}, err
	}
	if !ok {
		return Reading{}, fmt.Errorf("%w %q on %s", ErrNotFound, key, n.Name)
	}

	window := []Message{}
	tail := []Message{}
	var cursor int64
	var firstID int64
	wantRev := int64(0)
	if rev != nil {
		wantRev = *rev
	}
	found, moved := false, false
	remaining := after
	var firstFrom string
	expectedRev := meta.expectedRev()
	firstRev := expectedRev
	out := Reading{Session: entry(meta.Session, n, nodes, meta.Gone), Rev: expectedRev, Messages: []Message{}}

	var useCached bool
	var cp Cached
	var releaseRead func()
	if !n.Self || meta.Gone {
		useCached = true
		downgrade, unlock := s.lockCopyForRead(n.ID, key)
		cp, err = s.copyOfLocked(ctx, n, key, max(expectedRev, wantRev), meta.Epoch, meta.Gone, &out)
		if err != nil {
			unlock()
			return Reading{}, err
		}
		downgrade()
		releaseRead = unlock
		defer unlock()
		out.Format = cp.Format
		out.StructureLevel = cp.StructureLevel
		out.CopyRev = cp.Rev
		out.Rev = cp.Rev
		firstRev = cp.Rev
		firstFrom = out.From
		// Jump directly to the chunk window preceding id using message_chunks_span
		// metadata without decompressing earlier chunks.
		if fID, startAfter, e := s.Store.CachedAroundStart(ctx, n.ID, key, cp, id, before, after); e == nil && fID != 0 {
			firstID = fID
			cursor = startAfter
		} else if e != nil {
			return Reading{}, e
		}
	} else {
		if s.Source == nil {
			return Reading{}, ErrNoIndex
		}
		out.From = "local"
	}

	finish := func(partial bool) (Reading, error) {
		if releaseRead != nil {
			releaseRead()
			s.evictCopies(ctx, n.ID, key)
		}
		if !found && len(window) == 0 {
			window = tail
		}
		if firstFrom == "archive" || firstFrom == "peer" {
			out.From = firstFrom
		}
		out.Messages = window
		out.Partial = partial
		out.HasBefore = len(window) > 0 && firstID != 0 && window[0].ID != firstID
		out.Moved = moved || (!found && !partial) || (rev != nil && out.Rev != 0 && *rev != out.Rev)
		if partial {
			out.Note = JoinNote(out.Note, "anchor scan stopped at its budget; the returned window is partial; choose a nearer message id or read ordinary pages without --around")
		}
		out = fitAround(out, id)
		if !useCached {
			out.Format = messageFormat(out.Messages)
			out.StructureLevel = structureLevel(meta.Session, out.Messages)
		}
		return out, nil
	}
	touched := false
	if !useCached {
		if starter, ok := s.Source.(AroundStarter); ok {
			// Ensure enough messages precede id for the requested before window,
			// and when before == 0 also enough for the tail fallback
			// (max(1, after+1)) if id lies past the end of the session.
			needBefore := before
			if needBefore <= 0 {
				needBefore = max(1, after+1)
			}
			fID, startAfter, ok, e := starter.AroundStart(ctx, key, id, needBefore)
			if e != nil {
				if ctx.Err() != nil {
					return finish(true)
				}
				return out, e
			}
			if ok && fID != 0 {
				firstID = fID
				cursor = startAfter
			}
		}
	}
	for scanned, pages := 0, 0; scanned < SearchCandidates; pages++ {
		var pageMsgs []Message
		var pageNext int64
		if useCached {
			touch := s.copyEvictionEnabled() && !touched
			msgs, more, e := s.Store.cachedMessages(ctx, n.ID, key, cp, cursor, MaxPage, PageBudget, touch)
			if e != nil {
				if ctx.Err() != nil {
					return finish(true)
				}
				return out, e
			}
			if touch {
				touched = true
			}
			pageMsgs = msgs
			if more && len(msgs) > 0 {
				pageNext = msgs[len(msgs)-1].ID
			}
		} else {
			if pages > 0 {
				curMeta, ok, e := s.Store.lookupMeta(ctx, n.ID, key)
				if e != nil {
					if ctx.Err() != nil {
						return finish(true)
					}
					return out, e
				}
				if !ok {
					return out, fmt.Errorf("%w %q on %s", ErrNotFound, key, n.Name)
				}
				meta = curMeta
				curRev := meta.expectedRev()
				out.Session = entry(meta.Session, n, nodes, meta.Gone)
				out.Rev = curRev
				if firstRev != curRev {
					moved = true
				}
			}
			if meta.Gone {
				pg, e := s.read(ctx, n.ID, key, cursor, MaxPage, wantRev)
				if e != nil {
					if ctx.Err() != nil {
						return finish(true)
					}
					return out, e
				}
				out = pg
				if firstRev != pg.Rev {
					moved = true
				}
				pageMsgs = pg.Messages
				pageNext = pg.Next
			} else {
				msgs, more, e := s.Source.Messages(ctx, key, cursor, MaxPage, PageBudget)
				if e != nil {
					if ctx.Err() != nil {
						return finish(true)
					}
					return out, e
				}
				pageMsgs = msgs
				if more && len(msgs) > 0 {
					pageNext = msgs[len(msgs)-1].ID
				}
			}
		}
		for _, m := range pageMsgs {
			if scanned >= SearchCandidates {
				out.Next = cursor
				return finish(true)
			}
			scanned++
			if firstID == 0 {
				firstID = m.ID
			}
			cursor = m.ID
			tail = append(tail, m)
			if len(tail) > max(1, before+after+1) {
				tail = tail[1:]
			}
			if !found && m.ID < id {
				window = append(window, m)
				if len(window) > before {
					window = window[1:]
				}
				continue
			}
			if !found {
				found = true
				moved = moved || m.ID != id
				window = append(window, m)
				continue
			}
			if remaining == 0 {
				out.Next = window[len(window)-1].ID
				return finish(false)
			}
			window = append(window, m)
			remaining--
		}
		if pageNext == 0 {
			out.Next = 0
			return finish(false)
		}
		if ctx.Err() != nil {
			return finish(true)
		}
	}
	return finish(true)
}

// Keep the anchor when the byte budget cannot hold the entire requested window.
func fitAround(r Reading, id int64) Reading {
	if r.Messages == nil {
		r.Messages = []Message{}
	}
	size := 0
	anchor := len(r.Messages) - 1
	for i, m := range r.Messages {
		size += MessageSize(m)
		if m.ID >= id && anchor == len(r.Messages)-1 {
			anchor = i
		}
	}
	for size > PageBudget && anchor > 0 {
		size -= MessageSize(r.Messages[0])
		r.Messages = r.Messages[1:]
		r.HasBefore = true
		anchor--
	}
	if n := fit(r.Messages); n < len(r.Messages) {
		r.Messages = r.Messages[:n]
		r.Next = r.Messages[n-1].ID
	}
	return r
}

// mergeArchiveAndLocalCopies merges a partial archive search result with local
// copy search results for the same node. Flat hits deduplicate by
// (key, message id, call index) so newer messages in a locally cached session
// survive when the archive copy of that same session is lagging; grouped
// session entries take the richer hit count and span.
func mergeArchiveAndLocalCopies(nodeID string, dst *LocalSearchResult, local LocalSearchResult, q SearchQuery) {
	type hitKey struct {
		key     string
		id      int64
		callIdx int
	}
	keyOf := func(h SearchHit) hitKey {
		ci := -1
		if h.Call != nil {
			ci = *h.Call
		}
		return hitKey{key: h.Key, id: h.ID, callIdx: ci}
	}

	changed := false
	seenHits := make(map[hitKey]int, len(dst.Hits))
	for i := range dst.Hits {
		dst.Hits[i].NodeID = nodeID
		seenHits[keyOf(dst.Hits[i])] = i
	}
	for _, h := range local.Hits {
		h.NodeID = nodeID
		k := keyOf(h)
		if idx, ok := seenHits[k]; ok {
			if h.Rev > dst.Hits[idx].Rev {
				dst.Hits[idx] = h
				changed = true
			}
			continue
		}
		seenHits[k] = len(dst.Hits)
		dst.Hits = append(dst.Hits, h)
		changed = true
	}

	groupPos := make(map[string]int, len(dst.Sessions))
	for i := range dst.Sessions {
		dst.Sessions[i].NodeID = nodeID
		groupPos[dst.Sessions[i].Key] = i
	}
	for _, g := range local.Sessions {
		g.NodeID = nodeID
		if idx, ok := groupPos[g.Key]; ok {
			v := &dst.Sessions[idx]
			if g.Rev > v.Rev {
				v.Rev = g.Rev
				if g.Title != "" {
					v.Title = g.Title
				}
				if g.Project != "" {
					v.Project = g.Project
				}
			}
			v.UpdatedAt = max(v.UpdatedAt, g.UpdatedAt)
			v.Hits = max(v.Hits, g.Hits)
			if v.First == 0 || (g.First > 0 && g.First < v.First) {
				v.First = g.First
			}
			v.Last = max(v.Last, g.Last)
			changed = true
			continue
		}
		groupPos[g.Key] = len(dst.Sessions)
		dst.Sessions = append(dst.Sessions, g)
		changed = true
	}

	dst.More = dst.More || local.More
	dst.Partial = dst.Partial || local.Partial
	dst.ScannedSince = max(dst.ScannedSince, local.ScannedSince)
	if local.Note != "" {
		dst.Note = JoinNote(dst.Note, local.Note)
	}
	if changed {
		*dst = FinishSearch(*dst, q)
	}
}

func filterPurgedSearchResult(r *LocalSearchResult, purged map[string]bool) {
	if len(purged) == 0 {
		return
	}
	if len(r.Hits) > 0 {
		kept := r.Hits[:0]
		for _, h := range r.Hits {
			if !purged[h.Key] {
				kept = append(kept, h)
			}
		}
		r.Hits = kept
	}
	if len(r.Sessions) > 0 {
		kept := r.Sessions[:0]
		for _, g := range r.Sessions {
			if !purged[g.Key] {
				kept = append(kept, g)
			}
		}
		r.Sessions = kept
	}
}

// mergeSiblingArchiveResult supplements a partial local archive search result
// with hits and grouped session entries from a sibling archive, keeping only
// keys not already fully covered by this archive's snapshot for query q while
// always preserving sibling pagination, bound, and partiality metadata.
func mergeSiblingArchiveResult(nodeID string, dst *LocalSearchResult, sib LocalSearchResult, coveredKeys map[string]bool, q SearchQuery) {
	filtered := LocalSearchResult{
		More:         sib.More,
		Partial:      sib.Partial,
		ScannedSince: sib.ScannedSince,
		Note:         sib.Note,
	}
	for _, h := range sib.Hits {
		if coveredKeys[h.Key] {
			continue
		}
		filtered.Hits = append(filtered.Hits, h)
	}
	for _, g := range sib.Sessions {
		if coveredKeys[g.Key] {
			continue
		}
		filtered.Sessions = append(filtered.Sessions, g)
	}
	mergeArchiveAndLocalCopies(nodeID, dst, filtered, q)
}
