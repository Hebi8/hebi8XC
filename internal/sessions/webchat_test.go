package sessions

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func sampleWebchatReq() WebchatRequest {
	spawned := true
	return WebchatRequest{
		Key: "webchat:gemini:c_demo123", Agent: "webchat:gemini", App: "spine-client",
		Title: "Star chart plan", Model: "gemini-3-pro", Project: "hebi8", ProjectPath: "/workspace/hebi8",
		Parent: "webchat:gemini:c_parent01", Spawned: &spawned,
		Messages: []WebchatMessage{
			{TurnKey: "t1", Seq: 1, Role: "user", Text: "Keep the star chart updated", Time: flexTime(1700000001000)},
			{
				TurnKey: "t2", Seq: 2, Role: "assistant", Text: "Plan drafted", Thinking: "Verify constellation labels first",
				Calls:     []Call{{Call: "call-1", Tool: "search_web", Input: "constellation index", Output: "ok", Files: []File{{Path: "chart.md", Op: "change"}}}},
				Artifacts: []WebArtifact{{ID: "art-1", Kind: "markdown", Title: "Chart Spec", Content: "Include Polaris azimuth legend"}},
				Sidechain: true, Model: "gemini-3-pro", Time: flexTime(1700000002000),
			},
		},
	}
}

func newWebchatDesk(t *testing.T) *machine {
	t.Helper()
	desk, _, _ := pair(t)
	desk.Source = &Combined{Wake: desk.src, Web: NewWebIndex(desk.Store, desk.Self.ID)}
	desk.WebchatIngest = true
	return desk
}

func postWebchat(t *testing.T, svc *Service, req any, wantStatus int) WebchatResponse {
	t.Helper()
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	svc.ControlRoutes(mux)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/sessions/webchat", bytes.NewReader(raw)))
	if rec.Code != wantStatus {
		t.Fatalf("status %d, want %d: %s", rec.Code, wantStatus, rec.Body.String())
	}
	var resp WebchatResponse
	if wantStatus == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil || !resp.OK || resp.Rev <= 0 {
			t.Fatalf("unexpected response %+v: %v", resp, err)
		}
	}
	return resp
}

func assertTableZero(t *testing.T, db *sql.DB, where string, args []any, tables ...string) {
	t.Helper()
	for _, tbl := range tables {
		var n int
		if err := db.QueryRow("SELECT count(*) FROM "+tbl+where, args...).Scan(&n); err != nil || n != 0 {
			t.Fatalf("%s non-zero: n=%d err=%v", tbl, n, err)
		}
	}
}

func TestWebchatSnapshotIngestAndForget(t *testing.T) {
	desk, ctx := newWebchatDesk(t), t.Context()

	desk.WebchatIngest = false
	postWebchat(t, desk.Service, sampleWebchatReq(), http.StatusNotFound)
	desk.WebchatIngest = true

	req := sampleWebchatReq()
	first := postWebchat(t, desk.Service, req, http.StatusOK)
	if !first.Changed || first.Count != 2 {
		t.Fatalf("first ingest: %+v", first)
	}
	if same := postWebchat(t, desk.Service, req, http.StatusOK); same.Changed || same.Rev != first.Rev {
		t.Fatalf("idempotent repost: %+v", same)
	}

	req.Title = "Star chart plan v2"
	req.Messages[1].Text = "Plan finalized"
	req.Messages[1].Artifacts[0].Content = "Include Polaris azimuth legend and Crux"
	req.Messages = append(req.Messages, WebchatMessage{TurnKey: "t3", Seq: 3, Role: "user", Text: "Add southern sky", Time: flexTime(1700000003000)})
	if grown := postWebchat(t, desk.Service, req, http.StatusOK); !grown.Changed || grown.Rev <= first.Rev || grown.Count != 3 {
		t.Fatalf("grown ingest: %+v", grown)
	}

	rd, err := desk.Read(ctx, "desk", req.Key, 0, 10)
	if err != nil || rd.Session.Agent != "webchat:gemini" || rd.Session.App != "spine-client" || rd.Session.ProjectPath != "/workspace/hebi8" || !rd.Session.Spawned || rd.Session.Parent != req.Parent {
		t.Fatalf("session metadata: %+v err=%v", rd.Session, err)
	}
	if len(rd.Messages) != 3 || rd.Messages[1].ID != 2 || rd.Messages[1].Text != "Plan finalized" || rd.Messages[1].Sidechain != "subagent" || rd.Messages[1].Structure != 2 || rd.StructureLevel == nil || *rd.StructureLevel != 2 || len(rd.Messages[1].Artifacts) != 1 {
		t.Fatalf("messages mismatch: %+v level=%v", rd.Messages, rd.StructureLevel)
	}
	if ar, err := desk.Around(ctx, "desk", req.Key, 2, 1, 1, nil); err != nil || len(ar.Messages) != 3 || ar.Messages[0].ID != 1 {
		t.Fatalf("around seek: %+v err=%v", ar, err)
	}

	// Omitted seq replay keeps rev stable; explicit empty snapshot clears turns.
	noSeq := map[string]any{"key": "webchat:gemini:replay-1", "title": "Replay", "messages": []map[string]any{
		{"turn_key": "a", "role": "user", "text": "Alpha", "time": 1700000001000},
		{"turn_key": "c", "role": "assistant", "text": "Gamma", "time": 1700000003000},
	}}
	r1 := postWebchat(t, desk.Service, noSeq, http.StatusOK)
	if r2 := postWebchat(t, desk.Service, noSeq, http.StatusOK); r2.Changed || r2.Rev != r1.Rev {
		t.Fatalf("omitted-seq replay bumped rev: r1=%+v r2=%+v", r1, r2)
	}
	if cleared := postWebchat(t, desk.Service, map[string]any{"key": "webchat:gemini:replay-1", "mode": "snapshot", "messages": []any{}}, http.StatusOK); !cleared.Changed || cleared.Count != 0 {
		t.Fatalf("explicit empty snapshot: %+v", cleared)
	}

	// Forget wipes turns + gen=0 chunks, hides self Read, and blocks resurrection with 410.
	if _, err := desk.Forget(ctx, "desk", req.Key); err != nil {
		t.Fatal(err)
	}
	if _, err := desk.Read(ctx, "desk", req.Key, 0, 5); !errors.Is(err, ErrNotFound) {
		t.Fatalf("forgotten self Read = %v", err)
	}
	postWebchat(t, desk.Service, req, http.StatusGone)
	assertTableZero(t, desk.Store.db, " WHERE key=?", []any{req.Key}, "webchat_turns", "message_chunks", "chunk_index", "search_files")
}

func TestWebchatBoundariesClampingAndBudget(t *testing.T) {
	desk, ctx := newWebchatDesk(t), t.Context()

	for _, register := range []func(*http.ServeMux){desk.PeerRoutes, desk.ReadRoutes} {
		mux := http.NewServeMux()
		register(mux)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/sessions/webchat", nil))
		if rec.Code != http.StatusNotFound {
			t.Fatalf("expected 404 on non-control route, got %d", rec.Code)
		}
	}
	for _, bad := range []map[string]any{
		{"key": "codex:123", "messages": []any{}},
		{"key": "webchat:../escape", "messages": []any{}},
		{"node_id": "other", "key": "webchat:ok", "messages": []any{}},
		{"key": "webchat:ok", "agent": "codex", "messages": []any{}},
		{"key": "webchat:ok", "mode": "upsert", "messages": []any{}},
		{"key": "webchat:ok", "mode": "append", "messages": []any{}},
		{"key": "webchat:ok", "title": "missing messages"},
		{"key": "webchat:ok", "title": "null messages", "messages": nil},
		{"key": "webchat:ok", "messages": []any{map[string]any{"role": "bogus", "text": "x"}}},
		{"key": "webchat:ok", "messages": []any{map[string]any{"turn_key": "x", "seq": 7, "role": "user", "text": "X"}, map[string]any{"turn_key": "y", "seq": 7, "role": "assistant", "text": "Y"}}},
	} {
		postWebchat(t, desk.Service, bad, http.StatusBadRequest)
	}

	bigArts := slices.Repeat([]WebArtifact{{Kind: "doc", Content: strings.Repeat("A", 160_000)}}, 30)
	postWebchat(t, desk.Service, map[string]any{"key": "webchat:gemini:big-1", "messages": []map[string]any{{"turn_key": "big", "role": "assistant", "text": "huge", "artifacts": bigArts}}}, http.StatusRequestEntityTooLarge)

	longCJK, cKey := strings.Repeat("星", 2000), "webchat:gemini:clamp-1"
	cPayload := map[string]any{"key": cKey, "title": longCJK, "app": longCJK, "model": longCJK, "project": longCJK, "messages": []map[string]any{{"turn_key": "a", "role": "user", "text": "hi"}}}
	c1 := postWebchat(t, desk.Service, cPayload, http.StatusOK)
	if err := desk.RefreshLocal(ctx); err != nil {
		t.Fatal(err)
	}
	if c2 := postWebchat(t, desk.Service, cPayload, http.StatusOK); c2.Changed || c2.Rev != c1.Rev {
		t.Fatalf("clamped metadata ping-ponged rev: c1=%+v c2=%+v", c1, c2)
	}
	if rd, err := desk.Read(ctx, "desk", cKey, 0, 5); err != nil || len(rd.Session.Title) > maxField || !utf8.ValidString(rd.Session.Title) || len(rd.Session.Model) > maxField || !utf8.ValidString(rd.Session.Model) {
		t.Fatalf("invalid clamped metadata: %+v err=%v", rd.Session, err)
	}
}

func TestWebchatIncrementalChunks(t *testing.T) {
	desk, ctx := newWebchatDesk(t), t.Context()
	chunkRows := func(k string) (out [][3]int64) {
		rows, err := desk.Store.db.QueryContext(ctx, `SELECT chunk_id, first_id, last_id FROM message_chunks WHERE node=? AND key=? AND gen=0 ORDER BY first_id`, desk.Self.ID, k)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			var r [3]int64
			_ = rows.Scan(&r[0], &r[1], &r[2])
			out = append(out, r)
		}
		return out
	}

	// Seed bigKey BEFORE inc-1 so max(chunk_id) > bigKey chunk 1; editing msg 2 would allocate a higher chunk_id if chunk 1 were rewritten.
	bigKey := "webchat:gemini:inc-big-prefix"
	bigReq := WebchatRequest{Key: bigKey, Title: "Big middle", Messages: []WebchatMessage{
		{TurnKey: "t1", Seq: 1, Role: "user", Text: "short prefix", Time: flexTime(1700000001000)},
		{TurnKey: "t2", Seq: 2, Role: "assistant", Text: "large reply v1", Time: flexTime(1700000002000), Artifacts: []WebArtifact{{ID: "a1", Kind: "doc", Content: strings.Repeat("B", 100<<10)}}},
		{TurnKey: "t3", Seq: 3, Role: "user", Text: "short tail", Time: flexTime(1700000003000)},
	}}
	postWebchat(t, desk.Service, bigReq, http.StatusOK)
	bigBefore := chunkRows(bigKey)

	key := "webchat:gemini:inc-1"
	makeMsgs := func(n int) []WebchatMessage {
		out := make([]WebchatMessage, n)
		for i := range n {
			role := []string{"user", "assistant"}[i%2]
			out[i] = WebchatMessage{TurnKey: fmt.Sprintf("turn-%03d", i+1), Seq: int64(i + 1), Role: role, Text: fmt.Sprintf("TURN_TOKEN_%03d body", i+1), Time: flexTime(1700000000000 + int64(i+1)*1000)}
		}
		return out
	}

	req := WebchatRequest{Key: key, Title: "Incremental", Messages: makeMsgs(40)}
	r1 := postWebchat(t, desk.Service, req, http.StatusOK)
	c1 := chunkRows(key)
	if len(c1) != 2 || c1[0][1] != 1 || c1[0][2] != 32 || c1[1][1] != 33 || c1[1][2] != 40 {
		t.Fatalf("initial chunks: %v", c1)
	}
	assertTableZero(t, desk.Store.db, " WHERE node=? AND key=?", []any{desk.Self.ID, key}, "content", "copy_meta")

	if rSame := postWebchat(t, desk.Service, req, http.StatusOK); rSame.Changed || rSame.Rev != r1.Rev || !reflect.DeepEqual(chunkRows(key), c1) {
		t.Fatalf("idempotent repost mutated store: %+v", rSame)
	}
	req.Title = "Incremental renamed"
	if rMeta := postWebchat(t, desk.Service, req, http.StatusOK); !rMeta.Changed || !reflect.DeepEqual(chunkRows(key), c1) {
		t.Fatalf("meta-only update rewrote chunks: %+v", rMeta)
	}

	// Pure append (+2) coalesces tail; edit msg 37 preserves chunk 1 & boundary prefix 33..36, updates FTS & Around.
	req.Messages = makeMsgs(42)
	postWebchat(t, desk.Service, req, http.StatusOK)
	if cApp := chunkRows(key); len(cApp) != 2 || cApp[0] != c1[0] || cApp[1][1] != 33 || cApp[1][2] != 42 {
		t.Fatalf("append chunks: %v", cApp)
	}
	req.Messages[36].Text = "EDITED_TOKEN_037 updated body"
	postWebchat(t, desk.Service, req, http.StatusOK)
	if cEdit := chunkRows(key); len(cEdit) != 2 || cEdit[0] != c1[0] || cEdit[1][1] != 33 || cEdit[1][2] != 42 {
		t.Fatalf("edit chunks: %v", cEdit)
	}
	if sr, err := desk.LocalSearch(ctx, SearchQuery{Terms: []string{"TURN_TOKEN_037"}, Limit: 10}); err != nil || len(sr.Hits) != 0 {
		t.Fatalf("stale FTS hit: %+v err=%v", sr, err)
	}
	if sr, err := desk.LocalSearch(ctx, SearchQuery{Terms: []string{"EDITED_TOKEN_037"}, Limit: 10}); err != nil || len(sr.Hits) != 1 || sr.Hits[0].ID != 37 {
		t.Fatalf("edited FTS hit: %+v err=%v", sr, err)
	}
	if ar, err := desk.Around(ctx, "desk", key, 37, 2, 2, nil); err != nil || len(ar.Messages) != 5 || ar.Messages[0].ID != 35 || ar.Messages[2].Text != "EDITED_TOKEN_037 updated body" || !ar.HasBefore {
		t.Fatalf("around seek: %+v err=%v", ar, err)
	}

	// Editing >64 KiB middle turn preserves prefix chunk 1 (chunk_id invariant).
	bigReq.Messages[1].Text = "large reply v2"
	postWebchat(t, desk.Service, bigReq, http.StatusOK)
	if bigAfter := chunkRows(bigKey); len(bigBefore) < 2 || len(bigAfter) < 2 || bigAfter[0] != bigBefore[0] || bigAfter[1][0] == bigBefore[1][0] {
		t.Fatalf("big middle edit rewrote prefix chunk: before=%v after=%v", bigBefore, bigAfter)
	}

	// Mid-chunk shrink (35), exact boundary shrink (32), and empty clear (0).
	req.Messages = req.Messages[:35]
	postWebchat(t, desk.Service, req, http.StatusOK)
	if cShrink := chunkRows(key); len(cShrink) != 2 || cShrink[0] != c1[0] || cShrink[1][1] != 33 || cShrink[1][2] != 35 {
		t.Fatalf("shrink chunks: %v", cShrink)
	}
	if sr, err := desk.LocalSearch(ctx, SearchQuery{Terms: []string{"EDITED_TOKEN_037"}, Limit: 10}); err != nil || len(sr.Hits) != 0 {
		t.Fatalf("shrunk message still in FTS: %+v err=%v", sr, err)
	}
	req.Messages = req.Messages[:32]
	postWebchat(t, desk.Service, req, http.StatusOK)
	if c32 := chunkRows(key); len(c32) != 1 || c32[0] != c1[0] {
		t.Fatalf("boundary shrink chunks: %v", c32)
	}
	req.Messages = []WebchatMessage{}
	if rEmpty := postWebchat(t, desk.Service, req, http.StatusOK); !rEmpty.Changed || rEmpty.Count != 0 || len(chunkRows(key)) != 0 {
		t.Fatalf("empty snapshot: %+v chunks=%v", rEmpty, chunkRows(key))
	}
}

func TestWebchatGen0Survival(t *testing.T) {
	desk, ctx := newWebchatDesk(t), t.Context()
	req := sampleWebchatReq()
	postWebchat(t, desk.Service, req, http.StatusOK)

	genCount := func(q interface{ QueryRow(string, ...any) *sql.Row }, gen int64) (n int) {
		_ = q.QueryRow("SELECT count(*) FROM message_chunks WHERE node=? AND key=? AND gen=?", desk.Self.ID, req.Key, gen).Scan(&n)
		return n
	}
	withTx := func(commit bool, fn func(*sql.Tx) error) {
		t.Helper()
		tx, err := desk.Store.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if err := fn(tx); err != nil {
			t.Fatal(err)
		}
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		}
	}
	insertCopy := func(gen int64, withContent bool) {
		withTx(true, func(tx *sql.Tx) error {
			if _, err := insertChunkInTx(ctx, tx, desk.Self.ID, req.Key, gen, []Message{{ID: 1, Seq: 1, Role: "user", Text: "copied"}}); err != nil {
				return err
			}
			if withContent {
				_, _ = tx.ExecContext(ctx, `INSERT OR REPLACE INTO content VALUES (?, ?, ?, 1, 1, 1000, 1, 1, 1, '', 1)`, desk.Self.ID, req.Key, gen)
				_, _ = tx.ExecContext(ctx, `INSERT OR REPLACE INTO copy_meta VALUES (?, ?, 128, 1000)`, desk.Self.ID, req.Key)
			}
			return nil
		})
	}

	for _, tc := range []struct {
		name               string
		setup              func()
		run                func(*sql.Tx) error
		commit             bool
		wantGone, wantKept int64
	}{
		{"deleteCopyOtherGensInTx", func() { insertCopy(1, true); insertCopy(2, false) }, func(tx *sql.Tx) error { return deleteCopyOtherGensInTx(ctx, tx, desk.Self.ID, req.Key, 1) }, true, 2, 1},
		{"deleteNodeOrphanedCopiesInTx", func() { insertCopy(2, false) }, func(tx *sql.Tx) error { return deleteNodeOrphanedCopiesInTx(ctx, tx, desk.Self.ID) }, true, 2, 0},
		{"deleteCopyAllGensInTx", func() { insertCopy(1, true) }, func(tx *sql.Tx) error { return deleteCopyAllGensInTx(ctx, tx, desk.Self.ID, req.Key) }, true, 1, 0},
		{"deleteNodeNonGoneCopiesInTx", func() { insertCopy(1, true) }, func(tx *sql.Tx) error { return deleteNodeNonGoneCopiesInTx(ctx, tx, desk.Self.ID) }, false, 1, 0},
	} {
		tc.setup()
		withTx(tc.commit, func(tx *sql.Tx) error {
			if err := tc.run(tx); err != nil {
				return err
			}
			if genCount(tx, 0) == 0 || genCount(tx, tc.wantGone) != 0 || (tc.wantKept > 0 && genCount(tx, tc.wantKept) == 0) {
				t.Fatalf("%s: g0=%d gone=%d kept=%d", tc.name, genCount(tx, 0), genCount(tx, tc.wantGone), genCount(tx, tc.wantKept))
			}
			return nil
		})
	}
	insertCopy(1, true)
	if _, evicted, err := desk.Store.EvictOneCopy(ctx, desk.Self.ID, req.Key); err != nil || !evicted || genCount(desk.Store.db, 0) == 0 || genCount(desk.Store.db, 1) != 0 {
		t.Fatalf("EvictOneCopy: evicted=%v err=%v g0=%d g1=%d", evicted, err, genCount(desk.Store.db, 0), genCount(desk.Store.db, 1))
	}

	// applyArchiveSelf purge wipes both webchat_turns and gen=0 chunks.
	insertCopy(1, true)
	withTx(true, func(tx *sql.Tx) error {
		return desk.Store.applyArchiveSelf(ctx, tx, desk.Self.ID, "arch-node", archiveChange{Key: req.Key, Deleted: true, Purged: true})
	})
	assertTableZero(t, desk.Store.db, " WHERE node=? AND key=?", []any{desk.Self.ID, req.Key}, "webchat_turns", "message_chunks")
}

func TestWebchatSearchAndFileTools(t *testing.T) {
	desk, ctx := newWebchatDesk(t), t.Context()

	// Plain text-only chat stays Structure=2 so --file searches stay partial=false.
	postWebchat(t, desk.Service, WebchatRequest{Key: "webchat:gemini:plain-1", Title: "Plain", Messages: []WebchatMessage{
		{TurnKey: "u1", Role: "user", Text: "Just talking", Time: flexTime(1700000001000)},
		{TurnKey: "a1", Role: "assistant", Text: "No tools", Time: flexTime(1700000002000)},
	}}, http.StatusOK)

	projDir, fileKey := filepath.Join(t.TempDir(), "proj"), "webchat:gemini:files-1"
	var calls []Call
	for i, c := range []struct {
		tool, input string
		err         bool
	}{
		{"view_file", `{"AbsolutePath":"src/view.go"}`, false},
		{"read_file", `{"path":"src/read.go"}`, false},
		{"client_view_file", `{"absolute_path":"src/cview.go"}`, false},
		{"write_to_file", `{"TargetFile":"src/wrote.go"}`, false},
		{"replace_file_content", `{"TargetFile":"\"src/replaced.go\""}`, false},
		{"multi_replace_file_content", `{"TargetFile":"src/multi.go"}`, false},
		{"write_file", `{"Path":"src/wf.go"}`, false},
		{"edit_file", `{"path":"src/ef.go"}`, false},
		{"client_create_file", `{"target_file":"src/cc.go"}`, false},
		{"client_edit_file", `{"target_file":"src/ce.go"}`, false},
		{"write_file", `{"Path":"src/failed.go"}`, true},
	} {
		calls = append(calls, Call{Call: fmt.Sprintf("c%d", i+1), Tool: c.tool, Input: c.input, Error: c.err})
	}
	postWebchat(t, desk.Service, WebchatRequest{Key: fileKey, Agent: "webchat:gemini", Project: "alpha", ProjectPath: projDir, Messages: []WebchatMessage{
		{TurnKey: "u1", Role: "user", Text: "Patch", Time: flexTime(1700000010000)},
		{TurnKey: "a1", Role: "assistant", Text: "Updated", Time: flexTime(1700000011000), Calls: calls},
	}}, http.StatusOK)

	uniKey := "webchat:gemini:unicode-proj"
	postWebchat(t, desk.Service, WebchatRequest{Key: uniKey, Project: "CAFÉ", ProjectPath: "/workspace/CAFÉ", Messages: []WebchatMessage{
		{TurnKey: "u1", Role: "user", Text: "ESPRESSO_TOKEN brewed", Time: flexTime(1700000020000)},
	}}, http.StatusOK)

	rd, err := desk.Read(ctx, "desk", fileKey, 0, 10)
	if err != nil || rd.StructureLevel == nil || *rd.StructureLevel != 2 {
		t.Fatalf("read files-1: level=%v err=%v", rd.StructureLevel, err)
	}
	for _, rel := range []string{"src/wrote.go", "src/replaced.go", "src/multi.go", "src/wf.go", "src/ef.go", "src/cc.go", "src/ce.go"} {
		if !slices.Contains(rd.Session.Files, filepath.Join(projDir, rel)) {
			t.Fatalf("session files missing %s: %v", rel, rd.Session.Files)
		}
	}
	for _, rel := range []string{"src/view.go", "src/read.go", "src/failed.go"} {
		if slices.Contains(rd.Session.Files, filepath.Join(projDir, rel)) {
			t.Fatalf("session files unexpectedly contained %s", rel)
		}
	}

	for _, tc := range []struct {
		q        SearchQuery
		wantHits int
		wantKey  string
	}{
		{SearchQuery{File: "src/ef.go", Limit: 10}, 1, fileKey},
		{SearchQuery{File: "src/view.go", Op: "read", Limit: 10}, 1, fileKey},
		{SearchQuery{File: "src/read.go", Op: "read", Limit: 10}, 1, fileKey},
		{SearchQuery{File: "src/cview.go", Op: "read", Limit: 10}, 1, fileKey},
		{SearchQuery{File: "src/failed.go", Limit: 10}, 0, ""},
		{SearchQuery{File: "src/failed.go", Failed: true, Limit: 10}, 1, fileKey},
		{SearchQuery{Project: "café", Terms: []string{"ESPRESSO_TOKEN"}, Limit: 10}, 1, uniKey},
	} {
		q := tc.q
		_ = q.Validate()
		if sr, err := desk.LocalSearch(ctx, q); err != nil || sr.Partial || len(sr.Hits) != tc.wantHits || (tc.wantKey != "" && sr.Hits[0].Key != tc.wantKey) {
			t.Fatalf("search %+v = %+v err=%v", tc.q, sr, err)
		}
	}
}

func TestWebchatLegacyMigration(t *testing.T) {
	dir, ctx := t.TempDir(), t.Context()
	dbPath, projDir := filepath.Join(dir, "sessions.db"), filepath.Join(dir, "workspace")
	now := func() time.Time { return time.UnixMilli(1700000100000) }
	selfID, remoteID := "desk-id", "peer-id"
	liveKey, emptyKey, purgedKey, remoteKey := "webchat:gemini:legacy-1", "webchat:gemini:legacy-empty", "webchat:gemini:legacy-purged", "webchat:gemini:remote-empty"

	st, err := OpenStore(dbPath, now)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = st.db.Exec(`CREATE TABLE webchat_messages (node TEXT NOT NULL, key TEXT NOT NULL, id INTEGER NOT NULL, seq INTEGER NOT NULL, turn_key TEXT NOT NULL, payload BLOB NOT NULL, PRIMARY KEY (node, key, id)) WITHOUT ROWID;`)
	tx, _ := st.db.Begin()
	liveSess := Session{Key: liveKey, Agent: "webchat:gemini", Title: "Legacy", Project: "proj", ProjectPath: projDir, CreatedAt: 1700000001000, UpdatedAt: 1700000040000, Messages: 35, App: "webchat", Reader: "webchat"}
	_ = upsert(ctx, tx, selfID, liveSess, 10, fingerprint(liveSess))
	for i := range 35 {
		id, seq := int64(i*2+2), int64(i*3+5)
		m := Message{ID: id, Seq: seq, Role: "assistant", Time: 1700000001000 + int64(i)*1000, Text: fmt.Sprintf("LEGACY_MSG_%02d text", i)}
		if i == 0 {
			m.Role, m.Kind = "user", "text"
		} else if i == 1 {
			m.Calls = []Call{
				{Call: "c1", Tool: "edit_file", Input: `{"path":"app/main.go"}`},
				{Call: "c2", Tool: "read_file", Input: `{"path":"app/readme.md"}`},
				{Call: "c3", Tool: "write_file", Input: `{"path":"app/fail.go"}`, Error: true},
			}
			m.Artifacts = []WebArtifact{{ID: "a1", Kind: "markdown", Title: "Legacy Spec", Content: "LEGACY_ARTIFACT_NEEDLE"}}
		}
		raw, _ := json.Marshal(m)
		_, _ = tx.Exec(`INSERT INTO webchat_messages VALUES (?, ?, ?, ?, ?, ?)`, selfID, liveKey, id, seq, fmt.Sprintf("tk-%d", i), raw)
	}
	emptySess := Session{Key: emptyKey, Agent: "webchat", Title: "Empty", CreatedAt: 1700000001000, UpdatedAt: 1700000001000, App: "webchat", Reader: "webchat"}
	_ = upsert(ctx, tx, selfID, emptySess, 11, fingerprint(emptySess))
	_, _ = tx.Exec(`INSERT INTO sessions(node, key, rev, deleted, agent) VALUES (?, ?, 12, 1, 'webchat')`, selfID, purgedKey)
	_, _ = tx.Exec(`INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, live_rev) VALUES (?, ?, 0, 1, 0, '', '', 0)`, selfID, purgedKey)
	orphRaw, _ := json.Marshal(Message{ID: 1, Seq: 1, Role: "user", Text: "DO_NOT_RESURRECT"})
	_, _ = tx.Exec(`INSERT INTO webchat_messages VALUES (?, ?, 1, 1, 't1', ?)`, selfID, purgedKey, orphRaw)
	_, _ = tx.Exec(`INSERT INTO nodes(node, name, epoch, cursor, synced_at) VALUES (?, 'peer', 'ep1', 5, 1000)`, remoteID)
	_ = upsert(ctx, tx, remoteID, Session{Key: remoteKey, Agent: "webchat", Title: "Remote Empty", CreatedAt: 1700000001000, UpdatedAt: 1700000001000, App: "webchat", Reader: "webchat"}, 5, "")
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	st.Close()

	st2, err := OpenStore(dbPath, now)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	if has, err := sqliteHasTable(st2.db, "webchat_messages"); err != nil || has {
		t.Fatalf("webchat_messages not dropped: has=%v err=%v", has, err)
	}
	if s, rev, ok, err := st2.Lookup(ctx, selfID, liveKey); err != nil || !ok || s.Structure != 2 || rev <= 12 || !reflect.DeepEqual(s.Files, []string{filepath.Join(projDir, "app/main.go")}) {
		t.Fatalf("migrated live = %+v rev=%d ok=%v err=%v", s, rev, ok, err)
	}
	if s, rev, ok, err := st2.Lookup(ctx, selfID, emptyKey); err != nil || !ok || s.Structure != 2 || rev <= 12 {
		t.Fatalf("migrated empty = %+v rev=%d ok=%v err=%v", s, rev, ok, err)
	}
	if s, rev, ok, err := st2.Lookup(ctx, remoteID, remoteKey); err != nil || !ok || s.Structure != 0 || rev != 5 {
		t.Fatalf("remote row modified: %+v rev=%d ok=%v err=%v", s, rev, ok, err)
	}

	wi := NewWebIndex(st2, selfID)
	msgs, more, err := wi.Messages(ctx, liveKey, 0, 50, PageBudget)
	if err != nil || more || len(msgs) != 35 {
		t.Fatalf("migrated messages: len=%d more=%v err=%v", len(msgs), more, err)
	}
	for i, m := range msgs {
		if m.ID != int64(i*2+2) || m.Seq != int64(i*3+5) || m.Structure != 2 || m.Kind == "" {
			t.Fatalf("msg[%d] mismatch: %+v", i, m)
		}
	}
	for _, tc := range []struct {
		q        SearchQuery
		wantHits int
	}{
		{SearchQuery{Terms: []string{"LEGACY_ARTIFACT_NEEDLE"}, Limit: 10}, 1},
		{SearchQuery{Terms: []string{"LEGACY_MSG_34"}, Limit: 10}, 1},
		{SearchQuery{File: "app/main.go", Limit: 10}, 1},
		{SearchQuery{File: "app/readme.md", Op: "read", Limit: 10}, 1},
		{SearchQuery{Terms: []string{"DO_NOT_RESURRECT"}, Limit: 10}, 0},
	} {
		q := tc.q
		_ = q.Validate()
		if sr, err := wi.Search(ctx, q); err != nil || sr.Partial || len(sr.Hits) != tc.wantHits {
			t.Fatalf("migrated search %+v = %+v err=%v", tc.q, sr, err)
		}
	}
	assertTableZero(t, st2.db, "", nil, "content", "copy_meta")
}

func TestArtifactsClampingIdempotency(t *testing.T) {
	longField, longContent := strings.Repeat("星", 2000), strings.Repeat("汉", 30_000)
	checkParity := func(m Message) Message {
		t.Helper()
		cp, ca := clampMessage(m), clampArchiveMessage(m)
		if !reflect.DeepEqual(cp, ca) {
			t.Fatalf("peer vs archive clamp diverged")
		}
		if cp2 := clampMessage(cp); !reflect.DeepEqual(cp, cp2) || nextPrefixHash("", cp) != nextPrefixHash("", cp2) {
			t.Fatalf("clamp not idempotent or prefix hash drifted")
		}
		return cp
	}

	m1 := Message{ID: 1, Seq: 1, Role: "assistant", Text: "ok", Kind: "text", Artifacts: []WebArtifact{{ID: longField, Kind: longField, Title: longField, Content: longContent}}}
	if MessageSize(m1) <= len(longContent) {
		t.Fatalf("MessageSize excluded Artifacts: %d", MessageSize(m1))
	}
	c1 := checkParity(m1)
	a := c1.Artifacts[0]
	if c1.Truncated || c1.CallsDropped != 0 || c1.ArtifactsDropped != 0 || !a.Truncated || len(a.Content) > maxArtifactBytes || !utf8.ValidString(a.Content) || len(a.ID) > maxField || !utf8.ValidString(a.ID) || len(a.Kind) > maxField || len(a.Title) > maxField {
		t.Fatalf("invalid single artifact clamp: %+v", c1)
	}

	arts := make([]WebArtifact, 6)
	for i := range arts {
		arts[i] = WebArtifact{ID: fmt.Sprintf("a%d", i), Kind: "doc", Title: "doc", Content: strings.Repeat("a", 60<<10)}
	}
	if c2 := checkParity(Message{ID: 2, Seq: 2, Role: "assistant", Text: "many", Kind: "text", Artifacts: arts}); len(c2.Artifacts) != 4 || c2.ArtifactsDropped != 2 {
		t.Fatalf("budget clamp: kept=%d dropped=%d", len(c2.Artifacts), c2.ArtifactsDropped)
	}

	// Exact 256 KiB JSON array boundary keeps all 4; +1 byte drops the 4th.
	emptyRaw, _ := json.Marshal(WebArtifact{Kind: "doc"})
	baseLen := (maxArtifactsBudget - 5 - 4*len(emptyRaw)) / 4
	exactArts := slices.Repeat([]WebArtifact{{Kind: "doc", Content: strings.Repeat("a", baseLen)}}, 3)
	prefixRaw, _ := json.Marshal(exactArts)
	exactArts = append(exactArts, WebArtifact{Kind: "doc", Content: strings.Repeat("a", maxArtifactsBudget-len(prefixRaw)-1-len(emptyRaw))})
	if raw, _ := json.Marshal(exactArts); len(raw) != maxArtifactsBudget {
		t.Fatalf("fixture len=%d, want %d", len(raw), maxArtifactsBudget)
	}
	if cExact := checkParity(Message{ID: 3, Seq: 3, Role: "assistant", Text: "exact", Kind: "text", Artifacts: exactArts}); len(cExact.Artifacts) != 4 || cExact.ArtifactsDropped != 0 {
		t.Fatalf("exact 256 KiB dropped item: kept=%d dropped=%d", len(cExact.Artifacts), cExact.ArtifactsDropped)
	}
	overArts := slices.Clone(exactArts)
	overArts[3].Content += "b"
	if cOver := checkParity(Message{ID: 4, Seq: 4, Role: "assistant", Text: "over", Kind: "text", Artifacts: overArts}); len(cOver.Artifacts) != 3 || cOver.ArtifactsDropped != 1 {
		t.Fatalf("256 KiB + 1 byte did not drop 4th: kept=%d dropped=%d", len(cOver.Artifacts), cOver.ArtifactsDropped)
	}
}
