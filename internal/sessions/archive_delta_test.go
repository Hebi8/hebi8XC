package sessions

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func recordPushMessages(m *machine) *[]pushMessagesRequest {
	var reqs []pushMessagesRequest
	origPost := m.Post
	m.Post = func(ctx context.Context, p Peer, path string, in, out any) error {
		if path == "/v1/archive/push/messages" {
			if req, ok := in.(pushMessagesRequest); ok {
				reqs = append(reqs, req)
			}
		}
		return origPost(ctx, p, path, in, out)
	}
	return &reqs
}

func listChunkIDs(t *testing.T, m *machine, node, key string) []int64 {
	t.Helper()
	rows, err := m.Store.db.Query(`SELECT chunk_id FROM message_chunks WHERE node=? AND key=? ORDER BY first_id ASC`, node, key)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	return ids
}

func TestAppendDeltaArchivePushAllCases(t *testing.T) {
	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.machine("a1", "archive")
	setOneWayArchive(net, arch)
	wireReqs := recordPushMessages(desk)

	initial := make([]string, 40)
	for i := range initial {
		initial[i] = fmt.Sprintf("msg %02d", i+1)
	}
	desk.src.putStructured("claude:delta", "Delta Session", 10000, initial...)
	desk.Round(ctx)

	cp1, ok, err := arch.Store.Cached(ctx, "d1", "claude:delta")
	if err != nil || !ok || cp1.gen != 1 || cp1.LastID != 40 || cp1.MsgCount != 40 || cp1.PrefixHash == "" {
		t.Fatalf("initial push Cached = %+v ok=%v err=%v", cp1, ok, err)
	}
	ids1 := listChunkIDs(t, arch, "d1", "claude:delta")
	if len(ids1) != 2 {
		t.Fatalf("initial chunk count = %d, want 2", len(ids1))
	}

	// Case (a): Append 3 messages -> delta of 3 msgs, gen=1, chunk 1 untouched, chunk 2 coalesced.
	*wireReqs = nil
	desk.src.addStructured("claude:delta", "msg 41", "msg 42", "msg 43")
	desk.Round(ctx)
	if len(*wireReqs) != 1 || len((*wireReqs)[0].Messages) != 3 || (*wireReqs)[0].Messages[0].ID != 41 ||
		(*wireReqs)[0].AppendBaseGen != 1 || (*wireReqs)[0].AppendAfterID != 40 || (*wireReqs)[0].AppendBaseHash != cp1.PrefixHash {
		t.Fatalf("Case (a) delta wire reqs = %+v", *wireReqs)
	}
	cp2, _, err := arch.Store.Cached(ctx, "d1", "claude:delta")
	if err != nil || cp2.gen != 1 || cp2.LastID != 43 || cp2.MsgCount != 43 || cp2.PrefixHash == cp1.PrefixHash {
		t.Fatalf("Case (a) Cached = %+v err=%v", cp2, err)
	}
	if ids2 := listChunkIDs(t, arch, "d1", "claude:delta"); len(ids2) != 2 || ids2[0] != ids1[0] {
		t.Fatalf("Case (a) chunk coalescing failed: before=%v after=%v", ids1, ids2)
	}

	// Append 1 message 10 times (44..53) -> coalescing prevents 1-message chunk explosion.
	for i := 44; i <= 53; i++ {
		desk.src.addStructured("claude:delta", fmt.Sprintf("msg %02d", i))
		desk.Round(ctx)
	}
	idsCoal := listChunkIDs(t, arch, "d1", "claude:delta")
	if len(idsCoal) > 3 || idsCoal[0] != ids1[0] {
		t.Fatalf("sequential 1-msg appends did not coalesce: chunkIDs=%v", idsCoal)
	}
	cpCoal, _, _ := arch.Store.Cached(ctx, "d1", "claude:delta")
	if cpCoal.gen != 1 || cpCoal.MsgCount != 53 || cpCoal.LastID != 53 {
		t.Fatalf("after sequential appends Cached = %+v", cpCoal)
	}

	// Case (b): Metadata-only revision bump -> 0 messages transferred, 0 chunk writes.
	*wireReqs = nil
	sd := desk.src.sessions["claude:delta"]
	sd.Title = "Delta Session Renamed"
	desk.src.sessions["claude:delta"] = sd
	desk.Round(ctx)
	if len(*wireReqs) != 1 || len((*wireReqs)[0].Messages) != 0 || (*wireReqs)[0].AppendBaseGen != 1 || (*wireReqs)[0].AppendAfterID != 53 {
		t.Fatalf("Case (b) metadata-only bump wire reqs = %+v", *wireReqs)
	}
	if idsBump := listChunkIDs(t, arch, "d1", "claude:delta"); !slices.Equal(idsBump, idsCoal) {
		t.Fatalf("Case (b) metadata-only bump rewrote chunks: %v -> %v", idsCoal, idsBump)
	}
	cpBump, _, _ := arch.Store.Cached(ctx, "d1", "claude:delta")
	if cpBump.gen != 1 || cpBump.Rev <= cpCoal.Rev || cpBump.Format != 1 || cpBump.StructureLevel == nil || *cpBump.StructureLevel != 2 {
		t.Fatalf("Case (b) Cached after metadata bump = %+v", cpBump)
	}

	// Case (c): Prefix mutation -> falls back to full gen+1 replacement.
	*wireReqs = nil
	desk.src.messages["claude:delta"][1].Text = "msg 02 EDITED"
	sd = desk.src.sessions["claude:delta"]
	sd.Stamp += ":edited"
	desk.src.sessions["claude:delta"] = sd
	desk.Round(ctx)
	if len(*wireReqs) != 1 || (*wireReqs)[0].AppendBaseGen != 0 || (*wireReqs)[0].AppendBaseHash != "" || len((*wireReqs)[0].Messages) != 53 {
		t.Fatalf("Case (c) prefix mutation should fall back to full push: %+v", *wireReqs)
	}
	cpMut, _, _ := arch.Store.Cached(ctx, "d1", "claude:delta")
	if cpMut.gen != 2 || cpMut.MsgCount != 53 {
		t.Fatalf("Case (c) Cached = %+v, want gen=2", cpMut)
	}
	if pgCheck, err := arch.ArchiveMessages(ctx, "d1", "claude:delta", 0, 5); err != nil || len(pgCheck.Messages) < 2 || pgCheck.Messages[1].Text != "msg 02 EDITED" {
		t.Fatalf("Case (c) edited message not replaced: %+v %v", pgCheck, err)
	}

	// Case (d): Multi-page append delta (aborted staging cleanup + real 2-page commit).
	feedEpoch, _ := desk.Store.FeedEpoch()
	caller, lvl := Peer{ID: "d1", Name: "desk", Protocol: 1}, 2
	for range 8 {
		desk.src.addStructured("claude:delta", strings.Repeat("M", 180_000))
	}
	desk.SyncLocal(ctx)
	feedPg, _ := desk.LocalChanges(ctx, 0, MaxPage)
	archFeed, _ := arch.Store.Feed(ctx, "d1")
	var newChanges []Change
	for _, c := range feedPg.Changes {
		if c.Rev > archFeed.Cursor {
			newChanges = append(newChanges, c)
		}
	}
	if _, err := arch.AcceptPushSessions(ctx, caller, pushSessionsRequest{Epoch: feedEpoch, After: archFeed.Cursor, Changes: newChanges}); err != nil {
		t.Fatal(err)
	}
	_, latestRev, _, _ := desk.Store.Lookup(ctx, "d1", "claude:delta")
	r0, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:delta", Page: 0, Epoch: feedEpoch, Rev: latestRev, Format: 1, StructureLevel: &lvl,
		Messages:      []Message{{ID: 54, Seq: 54, Role: "assistant", Kind: "text", Text: "aborted_staged_delta_sentinel"}},
		More:          true,
		AppendBaseGen: cpMut.gen, AppendAfterID: cpMut.LastID, AppendBaseHash: cpMut.PrefixHash,
	})
	if err != nil || r0.Done || r0.Gen >= 0 {
		t.Fatalf("Case (d) stage multi-page append = %+v, %v", r0, err)
	}
	if pgBeforeAbort, err := arch.ArchiveMessages(ctx, "d1", "claude:delta", 50, 10); err != nil || len(pgBeforeAbort.Messages) != 3 || pgBeforeAbort.Messages[len(pgBeforeAbort.Messages)-1].ID != 53 {
		t.Fatalf("Case (d) active reader saw staged delta: %+v, %v", pgBeforeAbort, err)
	}
	_, err = arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:delta", Page: 1, Gen: r0.Gen, Epoch: feedEpoch, Rev: latestRev, Format: 1, StructureLevel: &lvl,
		Messages: []Message{}, More: false, AppendBaseGen: cpMut.gen, AppendAfterID: cpMut.LastID, AppendBaseHash: cpMut.PrefixHash,
	})
	if !errors.Is(err, ErrFeedChanged) {
		t.Fatalf("Case (d) abort err = %v, want ErrFeedChanged", err)
	}
	negLeft := arch.queryInt(`
		SELECT (SELECT count(*) FROM message_chunks WHERE gen < 0) +
		       (SELECT count(*) FROM chunk_index WHERE gen < 0) +
		       (SELECT count(*) FROM search_files WHERE gen < 0)`)
	abortedGrams := strings.Join(queryGrams(SearchQuery{Terms: []string{"aborted_staged_delta_sentinel"}}), " AND ")
	if negLeft != 0 || arch.queryInt(`SELECT count(*) FROM chunk_fts WHERE chunk_fts MATCH ?`, abortedGrams) != 0 {
		t.Fatalf("Case (d) aborted delta left staged rows/FTS: negLeft=%d", negLeft)
	}
	if cpAfterAbort, _, _ := arch.Store.Cached(ctx, "d1", "claude:delta"); cpAfterAbort.gen != cpMut.gen || cpAfterAbort.LastID != 53 || cpAfterAbort.PrefixHash != cpMut.PrefixHash {
		t.Fatalf("Case (d) aborted delta altered active copy: %+v", cpAfterAbort)
	}

	*wireReqs = nil
	desk.Round(ctx)
	if len(*wireReqs) != 2 || (*wireReqs)[0].Page != 0 || !(*wireReqs)[0].More || (*wireReqs)[0].AppendBaseGen != cpMut.gen ||
		(*wireReqs)[1].Page != 1 || (*wireReqs)[1].More || (*wireReqs)[1].Gen >= 0 || (*wireReqs)[1].AppendBaseGen != cpMut.gen {
		t.Fatalf("Case (d) multi-page delta wire reqs = %+v", *wireReqs)
	}
	cpMulti, _, _ := arch.Store.Cached(ctx, "d1", "claude:delta")
	if cpMulti.gen != cpMut.gen || cpMulti.LastID != 61 || cpMulti.MsgCount != 61 || arch.queryInt(`SELECT count(*) FROM message_chunks WHERE gen < 0`) != 0 {
		t.Fatalf("Case (d) committed multi-page delta Cached = %+v", cpMulti)
	}

	// Case (e): Rolling upgrade against older archive omitting have_prefix_hash.
	origFetch := desk.Fetch
	desk.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if err := origFetch(ctx, p, path, out); err != nil {
			return err
		}
		if strings.HasPrefix(path, "/v1/archive/push/state") {
			if st, ok := out.(*pushStateReply); ok {
				for i := range st.Candidates {
					st.Candidates[i].HaveGen, st.Candidates[i].HaveLastID, st.Candidates[i].HavePrefixHash = 0, 0, ""
				}
			}
		}
		return nil
	}
	*wireReqs = nil
	desk.src.addStructured("claude:delta", "msg 62 rolling upgrade")
	desk.Round(ctx)
	if len(*wireReqs) == 0 || (*wireReqs)[0].AppendBaseGen != 0 || (*wireReqs)[0].AppendAfterID != 0 || (*wireReqs)[0].AppendBaseHash != "" || (*wireReqs)[0].Messages[0].ID != 1 {
		t.Fatalf("Case (e) old archive build MUST receive full page=0 starting at ID 1, got %+v", *wireReqs)
	}
	if cpRoll, _, _ := arch.Store.Cached(ctx, "d1", "claude:delta"); cpRoll.gen != cpMulti.gen+1 || cpRoll.MsgCount != 62 || cpRoll.LastID != 62 {
		t.Fatalf("Case (e) rolling upgrade Cached = %+v", cpRoll)
	}
}

func TestAppendDeltaStructureLevelUpgrade(t *testing.T) {
	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.machine("a1", "archive")
	setOneWayArchive(net, arch)
	wireReqs := recordPushMessages(desk)

	// Initial session at Structure = 1 (calls without file records).
	desk.src.put("claude:up", "Upgrade Structure", 10000, "ran tool")
	s := desk.src.sessions["claude:up"]
	s.Structure = 1
	desk.src.sessions["claude:up"] = s
	m := &desk.src.messages["claude:up"][0]
	m.Role, m.Kind, m.Structure = "assistant", "text", 1
	m.Calls = []Call{{Call: "c1", Tool: "Bash", Input: "ls"}}
	desk.Round(ctx)

	cp1, ok, err := arch.Store.Cached(ctx, "d1", "claude:up")
	if err != nil || !ok || cp1.gen != 1 || cp1.StructureLevel == nil || *cp1.StructureLevel != 1 {
		t.Fatalf("initial copy = %+v ok=%v err=%v, want level=1", cp1, ok, err)
	}
	qFile := SearchQuery{File: "anything.go", Limit: 10}
	qFile.Validate()
	if rBefore, _, err := arch.Store.SearchArchive(ctx, "d1", qFile, false); err != nil || !rBefore.Partial || !strings.Contains(rBefore.Note, "file records unavailable") {
		t.Fatalf("level=1 file search should report missing file records: %+v err=%v", rBefore, err)
	}

	// Upgrade origin Structure 1 -> 2 without changing message JSON (stamp bump).
	*wireReqs = nil
	s = desk.src.sessions["claude:up"]
	s.Structure = 2
	s.Stamp += ":structure=2"
	desk.src.sessions["claude:up"] = s
	desk.src.messages["claude:up"][0].Structure = 2
	desk.Round(ctx)

	if len(*wireReqs) != 1 || (*wireReqs)[0].AppendBaseGen != 1 || len((*wireReqs)[0].Messages) != 0 ||
		(*wireReqs)[0].StructureLevel == nil || *(*wireReqs)[0].StructureLevel != 2 {
		t.Fatalf("expected append-delta level upgrade with 0 messages, got %+v", *wireReqs)
	}
	cp2, ok, err := arch.Store.Cached(ctx, "d1", "claude:up")
	if err != nil || !ok || cp2.gen != 1 || cp2.StructureLevel == nil || *cp2.StructureLevel != 2 {
		t.Fatalf("upgraded copy = %+v ok=%v err=%v, want gen=1 level=2", cp2, ok, err)
	}
	if rAfter, _, err := arch.Store.SearchArchive(ctx, "d1", qFile, false); err != nil || rAfter.Partial {
		t.Fatalf("level=2 file search should NOT be partial: %+v err=%v", rAfter, err)
	}
}

func TestCopyRawBytesExactMaxCopyBytesAlignment(t *testing.T) {
	origMaxCopyBytes := maxCopyBytes
	t.Cleanup(func() { maxCopyBytes = origMaxCopyBytes })

	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	archAppend, archFull := net.machine("a1", "archive-append"), net.machine("a2", "archive-full")

	initial := make([]string, 40)
	for i := range initial {
		initial[i] = fmt.Sprintf("budget-msg-%02d", i+1)
	}
	desk.src.putStructured("claude:budget", "Budget Alignment", 10000, initial...)
	var sum40 int
	for _, m := range desk.src.messages["claude:budget"] {
		sum40 += MessageSize(clampArchiveMessage(m))
	}

	setOneWayArchive(net, archAppend)
	desk.Round(ctx)

	cp40, ok, err := archAppend.Store.Cached(ctx, "d1", "claude:budget")
	if err != nil || !ok || cp40.MsgCount != 40 || !cp40.Complete {
		t.Fatalf("initial 40-msg copy = %+v ok=%v err=%v", cp40, ok, err)
	}
	if rawBytes, err := archAppend.Store.copyRawBytes(ctx, "d1", "claude:budget", cp40.gen); err != nil || int(rawBytes) != sum40 {
		t.Fatalf("copyRawBytes = %d (%v), want exact sum40 = %d", rawBytes, err, sum40)
	}

	// Exact boundary: sum40 + MessageSize(m41).
	desk.src.addStructured("claude:budget", "exact-boundary-41")
	sum41 := sum40 + MessageSize(clampArchiveMessage(desk.src.messages["claude:budget"][40]))
	maxCopyBytes = sum41
	archFull.Archive, archFull.Self.Archive = true, true
	desk.Round(ctx)

	if cp, _, err := archAppend.Store.Cached(ctx, "d1", "claude:budget"); err != nil || cp.gen != 1 || cp.MsgCount != 41 || !cp.Complete {
		t.Fatalf("append push at exact boundary = %+v (%v)", cp, err)
	}
	if cp, _, err := archFull.Store.Cached(ctx, "d1", "claude:budget"); err != nil || cp.MsgCount != 41 || !cp.Complete {
		t.Fatalf("full push at exact boundary = %+v (%v)", cp, err)
	}

	// 1 byte short of m42: BOTH append push and full push truncate at 41 with Complete=false.
	desk.src.addStructured("claude:budget", "one-byte-over-42")
	maxCopyBytes = sum41 + MessageSize(clampArchiveMessage(desk.src.messages["claude:budget"][41])) - 1
	archFullCut := net.archive("a3", "archive-full-cut")
	desk.Round(ctx)

	if cp, _, err := archAppend.Store.Cached(ctx, "d1", "claude:budget"); err != nil || cp.MsgCount != 41 || cp.Complete {
		t.Fatalf("append push 1 byte over = %+v (%v)", cp, err)
	}
	if cp, _, err := archFullCut.Store.Cached(ctx, "d1", "claude:budget"); err != nil || cp.MsgCount != 41 || cp.Complete {
		t.Fatalf("full push 1 byte over = %+v (%v)", cp, err)
	}
}
