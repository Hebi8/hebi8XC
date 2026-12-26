package sessions

import (
	"bytes"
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
		Key:         "webchat:gemini:c_demo123",
		Agent:       "webchat:gemini",
		App:         "spine-client",
		Title:       "Star chart plan",
		Model:       "gemini-3-pro",
		Project:     "hebi8",
		ProjectPath: "/workspace/hebi8",
		Parent:      "webchat:gemini:c_parent01",
		Spawned:     &spawned,
		Messages: []WebchatMessage{
			{TurnKey: "t1", Seq: 1, Role: "user", Text: "Keep the star chart updated", Time: flexTime(1700000001000)},
			{
				TurnKey: "t2", Seq: 2, Role: "assistant",
				Text:     "Plan drafted",
				Thinking: "Verify constellation labels first",
				Calls:    []Call{{Call: "call-1", Tool: "search_web", Input: "constellation index", Output: "ok", Files: []File{{Path: "chart.md", Op: "change"}}}},
				Artifacts: []WebArtifact{
					{ID: "art-1", Kind: "markdown", Title: "Chart Spec", Content: "Include Polaris azimuth legend"},
				},
				Sidechain: true,
				Model:     "gemini-3-pro",
				Time:      flexTime(1700000002000),
			},
		},
	}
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
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		if !resp.OK || resp.Rev <= 0 {
			t.Fatalf("unexpected response: %+v", resp)
		}
	}
	return resp
}

func TestWebchatSnapshotIngestAndForget(t *testing.T) {
	desk, _, _ := pair(t)
	ctx := t.Context()
	desk.Source = &Combined{Wake: desk.src, Web: NewWebIndex(desk.Store, desk.Self.ID)}

	// Disabled returns 404 on control socket.
	desk.WebchatIngest = false
	postWebchat(t, desk.Service, sampleWebchatReq(), http.StatusNotFound)

	// Enable and ingest initial snapshot.
	desk.WebchatIngest = true
	req := sampleWebchatReq()
	first := postWebchat(t, desk.Service, req, http.StatusOK)
	if !first.Changed || first.Count != 2 {
		t.Fatalf("first ingest: %+v", first)
	}

	// Identical re-POST is idempotent (changed=false, same rev).
	same := postWebchat(t, desk.Service, req, http.StatusOK)
	if same.Changed || same.Rev != first.Rev {
		t.Fatalf("idempotent repost: got %+v, want rev=%d changed=false", same, first.Rev)
	}

	// Growth via snapshot appends turn and preserves ProjectPath/metadata/created_at.
	req.Title = "Star chart plan v2"
	req.Messages[1].Text = "Plan finalized"
	req.Messages[1].Thinking = "Verified all labels"
	req.Messages[1].Artifacts[0].Content = "Include Polaris azimuth legend and Crux"
	req.Messages = append(req.Messages, WebchatMessage{
		TurnKey: "t3", Seq: 3, Role: "user", Text: "Add southern sky", Time: flexTime(1700000003000),
	})
	grown := postWebchat(t, desk.Service, req, http.StatusOK)
	if !grown.Changed || grown.Rev <= first.Rev || grown.Count != 3 {
		t.Fatalf("grown ingest: %+v", grown)
	}

	rd, err := desk.Read(ctx, "desk", req.Key, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if rd.Session.Agent != "webchat:gemini" || rd.Session.App != "spine-client" ||
		rd.Session.Project != "hebi8" || rd.Session.ProjectPath != "/workspace/hebi8" ||
		!rd.Session.Spawned || rd.Session.Parent != req.Parent {
		t.Fatalf("session metadata lost: %+v", rd.Session)
	}
	if len(rd.Messages) != 3 || rd.Messages[1].ID != 2 || rd.Messages[1].Text != "Plan finalized" || rd.Messages[1].Sidechain != "subagent" {
		t.Fatalf("messages mismatch: %+v", rd.Messages)
	}
	if rd.Messages[1].Structure != 2 || rd.StructureLevel == nil || *rd.StructureLevel != 2 {
		t.Fatalf("expected structure level 2, msg=%d page=%v", rd.Messages[1].Structure, rd.StructureLevel)
	}
	if len(rd.Messages[1].Artifacts) != 1 || rd.Messages[1].Artifacts[0].ID != "art-1" {
		t.Fatalf("artifacts missing: %+v", rd.Messages[1].Artifacts)
	}

	// Around seek works directly via WebIndex.
	ar, err := desk.Around(ctx, "desk", req.Key, 2, 1, 1, nil)
	if err != nil || len(ar.Messages) != 3 || ar.Messages[0].ID != 1 {
		t.Fatalf("around seek: %+v err=%v", ar, err)
	}

	// Snapshot replay with omitted seq MUST NOT bump rev.
	noSeq := map[string]any{
		"key":   "webchat:gemini:replay-1",
		"title": "Replay test",
		"messages": []map[string]any{
			{"turn_key": "a", "role": "user", "text": "Alpha", "time": 1700000001000},
			{"turn_key": "c", "role": "assistant", "text": "Gamma", "time": 1700000003000},
		},
	}
	r1 := postWebchat(t, desk.Service, noSeq, http.StatusOK)
	r2 := postWebchat(t, desk.Service, noSeq, http.StatusOK)
	if r2.Changed || r2.Rev != r1.Rev {
		t.Fatalf("replay with omitted seq bumped rev: r1=%+v r2=%+v", r1, r2)
	}

	// Explicit empty snapshot clears turns.
	cleared := postWebchat(t, desk.Service, map[string]any{"key": "webchat:gemini:replay-1", "mode": "snapshot", "messages": []any{}}, http.StatusOK)
	if !cleared.Changed || cleared.Count != 0 {
		t.Fatalf("explicit empty snapshot failed: %+v", cleared)
	}

	// Forget deletes webchat_turns and gen=0 chunks, returns ErrNotFound on self Read, and blocks resurrection with 410 Gone.
	if _, err := desk.Forget(ctx, "desk", req.Key); err != nil {
		t.Fatal(err)
	}
	if _, err := desk.Read(ctx, "desk", req.Key, 0, 5); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for forgotten self session, got %v", err)
	}
	postWebchat(t, desk.Service, req, http.StatusGone)
	for _, q := range []string{
		"SELECT count(*) FROM webchat_turns WHERE key=?",
		"SELECT count(*) FROM message_chunks WHERE key=? AND gen=0",
		"SELECT count(*) FROM chunk_index WHERE key=? AND gen=0",
		"SELECT count(*) FROM search_files WHERE key=? AND gen=0",
	} {
		var n int
		if err := desk.Store.db.QueryRow(q, req.Key).Scan(&n); err != nil || n != 0 {
			t.Fatalf("%s not wiped: n=%d err=%v", q, n, err)
		}
	}
}

func TestWebchatBoundariesClampingAndBudget(t *testing.T) {
	desk, _, _ := pair(t)
	ctx := t.Context()
	desk.Source = &Combined{Wake: desk.src, Web: NewWebIndex(desk.Store, desk.Self.ID)}
	desk.WebchatIngest = true

	// Never exposed on PeerRoutes or ReadRoutes.
	for _, register := range []func(*http.ServeMux){desk.PeerRoutes, desk.ReadRoutes} {
		mux := http.NewServeMux()
		register(mux)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/sessions/webchat", nil))
		if rec.Code != http.StatusNotFound {
			t.Fatalf("expected 404 on non-control route, got %d", rec.Code)
		}
	}

	// Reject bad keys, node, agent, role, non-snapshot modes (incl. upsert), omitted/null messages, duplicate seq.
	bad := []map[string]any{
		{"key": "codex:123", "messages": []any{}},
		{"key": "webchat:../escape", "messages": []any{}},
		{"node_id": "other", "key": "webchat:ok", "messages": []any{}},
		{"key": "webchat:ok", "agent": "codex", "messages": []any{}},
		{"key": "webchat:ok", "mode": "upsert", "messages": []any{}},
		{"key": "webchat:ok", "mode": "append", "messages": []any{}},
		{"key": "webchat:ok", "title": "missing messages"},
		{"key": "webchat:ok", "title": "null messages", "messages": nil},
		{"key": "webchat:ok", "messages": []any{map[string]any{"role": "bogus", "text": "x"}}},
		{"key": "webchat:ok", "messages": []any{
			map[string]any{"turn_key": "x", "seq": 7, "role": "user", "text": "X"},
			map[string]any{"turn_key": "y", "seq": 7, "role": "assistant", "text": "Y"},
		}},
	}
	for _, b := range bad {
		postWebchat(t, desk.Service, b, http.StatusBadRequest)
	}

	// Reject oversized message exceeding protocol wire budget with 413.
	chunk := strings.Repeat("A", 160_000)
	bigArts := make([]WebArtifact, 30)
	for i := range bigArts {
		bigArts[i] = WebArtifact{Kind: "doc", Content: chunk}
	}
	postWebchat(t, desk.Service, map[string]any{
		"key": "webchat:gemini:big-1", "messages": []map[string]any{{"turn_key": "big", "role": "assistant", "text": "huge", "artifacts": bigArts}},
	}, http.StatusRequestEntityTooLarge)

	// UTF-8 CJK clamping parity across ingest & RefreshLocal (title/app/model/project > 4096 bytes).
	longCJK := strings.Repeat("星", 2000) // 6000 bytes
	cKey := "webchat:gemini:clamp-1"
	cPayload := map[string]any{
		"key": cKey, "title": longCJK, "app": longCJK, "model": longCJK, "project": longCJK,
		"messages": []map[string]any{{"turn_key": "a", "role": "user", "text": "hi"}},
	}
	c1 := postWebchat(t, desk.Service, cPayload, http.StatusOK)
	if err := desk.RefreshLocal(ctx); err != nil {
		t.Fatal(err)
	}
	if c2 := postWebchat(t, desk.Service, cPayload, http.StatusOK); c2.Changed || c2.Rev != c1.Rev {
		t.Fatalf("clamped metadata ping-ponged rev: c1=%+v c2=%+v", c1, c2)
	}
	rdC, err := desk.Read(ctx, "desk", cKey, 0, 5)
	if err != nil || len(rdC.Session.Title) > maxField || !utf8.ValidString(rdC.Session.Title) || len(rdC.Session.Model) > maxField || !utf8.ValidString(rdC.Session.Model) {
		t.Fatalf("invalid clamped metadata: %+v err=%v", rdC.Session, err)
	}
}

func TestWebchatIncrementalChunks(t *testing.T) {
	desk, _, _ := pair(t)
	ctx := t.Context()
	desk.Source = &Combined{Wake: desk.src, Web: NewWebIndex(desk.Store, desk.Self.ID)}
	desk.WebchatIngest = true

	key := "webchat:gemini:inc-1"
	makeMsgs := func(n int) []WebchatMessage {
		out := make([]WebchatMessage, n)
		for i := range n {
			role := "user"
			if i%2 == 1 {
				role = "assistant"
			}
			out[i] = WebchatMessage{
				TurnKey: fmt.Sprintf("turn-%03d", i+1),
				Seq:     int64(i + 1),
				Role:    role,
				Text:    fmt.Sprintf("TURN_TOKEN_%03d message body", i+1),
				Time:    flexTime(1700000000000 + int64(i+1)*1000),
			}
		}
		return out
	}
	chunkRows := func() [][3]int64 {
		t.Helper()
		rows, err := desk.Store.db.QueryContext(ctx, `
			SELECT chunk_id, first_id, last_id FROM message_chunks
			WHERE node=? AND key=? AND gen=0 ORDER BY first_id ASC`, desk.Self.ID, key)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var out [][3]int64
		for rows.Next() {
			var r [3]int64
			if err := rows.Scan(&r[0], &r[1], &r[2]); err != nil {
				t.Fatal(err)
			}
			out = append(out, r)
		}
		return out
	}

	// 40 messages -> chunk 1 (1..32) + chunk 2 (33..40).
	req := WebchatRequest{Key: key, Title: "Incremental", Messages: makeMsgs(40)}
	r1 := postWebchat(t, desk.Service, req, http.StatusOK)
	if !r1.Changed || r1.Count != 40 {
		t.Fatalf("initial ingest: %+v", r1)
	}
	c1 := chunkRows()
	if len(c1) != 2 || c1[0][1] != 1 || c1[0][2] != 32 || c1[1][1] != 33 || c1[1][2] != 40 {
		t.Fatalf("unexpected initial chunks: %v", c1)
	}
	// No fake content/copy_meta rows for gen=0.
	for _, table := range []string{"content", "copy_meta"} {
		var n int
		if err := desk.Store.db.QueryRow("SELECT count(*) FROM "+table+" WHERE node=? AND key=?", desk.Self.ID, key).Scan(&n); err != nil || n != 0 {
			t.Fatalf("%s unexpectedly populated for webchat: n=%d err=%v", table, n, err)
		}
	}

	// Identical re-POST: 0 writes, same rev and chunk IDs.
	rSame := postWebchat(t, desk.Service, req, http.StatusOK)
	if rSame.Changed || rSame.Rev != r1.Rev || !reflect.DeepEqual(chunkRows(), c1) {
		t.Fatalf("idempotent repost mutated store: resp=%+v chunks=%v", rSame, chunkRows())
	}

	// Metadata-only edit: bumps rev without rewriting chunks.
	req.Title = "Incremental renamed"
	rMeta := postWebchat(t, desk.Service, req, http.StatusOK)
	if !rMeta.Changed || rMeta.Rev <= r1.Rev || !reflect.DeepEqual(chunkRows(), c1) {
		t.Fatalf("meta-only update rewrote chunks: resp=%+v chunks=%v", rMeta, chunkRows())
	}

	// Pure append of 2 messages: chunk 1 stays untouched, tail chunk coalesces to 33..42.
	req.Messages = makeMsgs(42)
	rApp := postWebchat(t, desk.Service, req, http.StatusOK)
	if !rApp.Changed || rApp.Count != 42 {
		t.Fatalf("append failed: %+v", rApp)
	}
	cApp := chunkRows()
	if len(cApp) != 2 || cApp[0] != c1[0] || cApp[1][1] != 33 || cApp[1][2] != 42 {
		t.Fatalf("append did not preserve chunk 1 / coalesce tail: before=%v after=%v", c1, cApp)
	}

	// Mid-session edit at message 37: chunk 1 stays untouched, boundary prefix 33..36 preserved, FTS updated.
	req.Messages[36].Text = "EDITED_TOKEN_037 updated body"
	rEdit := postWebchat(t, desk.Service, req, http.StatusOK)
	if !rEdit.Changed || rEdit.Count != 42 {
		t.Fatalf("mid-session edit failed: %+v", rEdit)
	}
	cEdit := chunkRows()
	if len(cEdit) != 2 || cEdit[0] != c1[0] || cEdit[1][1] != 33 || cEdit[1][2] != 42 {
		t.Fatalf("mid-session edit rewrote chunk 1: before=%v after=%v", c1, cEdit)
	}
	if sr, err := desk.LocalSearch(ctx, SearchQuery{Terms: []string{"TURN_TOKEN_037"}, Limit: 10}); err != nil || len(sr.Hits) != 0 {
		t.Fatalf("stale FTS hit survived mid-session edit: %+v err=%v", sr, err)
	}
	if sr, err := desk.LocalSearch(ctx, SearchQuery{Terms: []string{"EDITED_TOKEN_037"}, Limit: 10}); err != nil || len(sr.Hits) != 1 || sr.Hits[0].ID != 37 {
		t.Fatalf("edited FTS hit missing: %+v err=%v", sr, err)
	}
	// Around seek across chunks locates edited message 37 accurately.
	ar, err := desk.Around(ctx, "desk", key, 37, 2, 2, nil)
	if err != nil || len(ar.Messages) != 5 || ar.Messages[0].ID != 35 || ar.Messages[2].Text != "EDITED_TOKEN_037 updated body" || !ar.HasBefore {
		t.Fatalf("around seek across chunks failed: %+v err=%v", ar, err)
	}

	// Mid-chunk shrink to 35 messages: chunk 1 stays untouched, 33..35 kept, 36..42 dropped.
	req.Messages = req.Messages[:35]
	rShrink := postWebchat(t, desk.Service, req, http.StatusOK)
	if !rShrink.Changed || rShrink.Count != 35 {
		t.Fatalf("shrink failed: %+v", rShrink)
	}
	cShrink := chunkRows()
	if len(cShrink) != 2 || cShrink[0] != c1[0] || cShrink[1][1] != 33 || cShrink[1][2] != 35 {
		t.Fatalf("shrink chunks mismatch: before=%v after=%v", c1, cShrink)
	}
	if sr, err := desk.LocalSearch(ctx, SearchQuery{Terms: []string{"EDITED_TOKEN_037"}, Limit: 10}); err != nil || len(sr.Hits) != 0 {
		t.Fatalf("shrunk message still in FTS: %+v err=%v", sr, err)
	}

	// Shrink to exact chunk boundary (32 messages): chunk 1 untouched, chunk 2 deleted.
	req.Messages = req.Messages[:32]
	postWebchat(t, desk.Service, req, http.StatusOK)
	if c32 := chunkRows(); len(c32) != 1 || c32[0] != c1[0] {
		t.Fatalf("boundary shrink chunks mismatch: %v", c32)
	}

	// Empty snapshot wipes all chunks and turns.
	req.Messages = []WebchatMessage{}
	rEmpty := postWebchat(t, desk.Service, req, http.StatusOK)
	if !rEmpty.Changed || rEmpty.Count != 0 || len(chunkRows()) != 0 {
		t.Fatalf("empty snapshot failed: %+v chunks=%v", rEmpty, chunkRows())
	}

	// Regression: editing msg 2 (with a 100 KiB artifact sealed in its own chunk)
	// MUST NOT delete or rewrite the small unchanged prefix chunk (first_id = 1).
	bigKey := "webchat:gemini:inc-big-prefix"
	bigReq := WebchatRequest{
		Key:   bigKey,
		Title: "Big middle chunk",
		Messages: []WebchatMessage{
			{TurnKey: "t1", Seq: 1, Role: "user", Text: "short prefix turn", Time: flexTime(1700000001000)},
			{
				TurnKey: "t2", Seq: 2, Role: "assistant", Text: "large middle reply v1", Time: flexTime(1700000002000),
				Artifacts: []WebArtifact{{ID: "a1", Kind: "doc", Title: "Large", Content: strings.Repeat("B", 100<<10)}},
			},
			{TurnKey: "t3", Seq: 3, Role: "user", Text: "short tail turn", Time: flexTime(1700000003000)},
		},
	}
	postWebchat(t, desk.Service, bigReq, http.StatusOK)
	var prefixChunkID int64
	if err := desk.Store.db.QueryRowContext(ctx,
		`SELECT chunk_id FROM message_chunks WHERE node=? AND key=? AND gen=0 AND first_id=1`,
		desk.Self.ID, bigKey).Scan(&prefixChunkID); err != nil {
		t.Fatalf("load prefix chunk id: %v", err)
	}
	if _, err := desk.Store.db.ExecContext(ctx, `
		CREATE TEMP TABLE deleted_chunk_first_ids (first_id INTEGER NOT NULL);
		CREATE TEMP TRIGGER track_deleted_chunks AFTER DELETE ON message_chunks BEGIN
			INSERT INTO deleted_chunk_first_ids(first_id) VALUES (old.first_id);
		END;`); err != nil {
		t.Fatal(err)
	}
	bigReq.Messages[1].Text = "large middle reply v2"
	postWebchat(t, desk.Service, bigReq, http.StatusOK)

	var afterPrefixChunkID int64
	if err := desk.Store.db.QueryRowContext(ctx,
		`SELECT chunk_id FROM message_chunks WHERE node=? AND key=? AND gen=0 AND first_id=1`,
		desk.Self.ID, bigKey).Scan(&afterPrefixChunkID); err != nil {
		t.Fatalf("reload prefix chunk id: %v", err)
	}
	if afterPrefixChunkID != prefixChunkID {
		t.Fatalf("small unchanged prefix chunk was rewritten: before=%d after=%d", prefixChunkID, afterPrefixChunkID)
	}
	drows, err := desk.Store.db.QueryContext(ctx, `SELECT first_id FROM deleted_chunk_first_ids ORDER BY rowid`)
	if err != nil {
		t.Fatal(err)
	}
	var deletedFirstIDs []int64
	for drows.Next() {
		var fid int64
		if err := drows.Scan(&fid); err != nil {
			drows.Close()
			t.Fatal(err)
		}
		deletedFirstIDs = append(deletedFirstIDs, fid)
	}
	drows.Close()
	if slices.Contains(deletedFirstIDs, int64(1)) {
		t.Fatalf("mid-session edit deleted unchanged prefix chunk 1: deleted first_ids=%v", deletedFirstIDs)
	}
}

func TestWebchatGen0Survival(t *testing.T) {
	desk, _, _ := pair(t)
	ctx := t.Context()
	desk.Source = &Combined{Wake: desk.src, Web: NewWebIndex(desk.Store, desk.Self.ID)}
	desk.WebchatIngest = true

	req := sampleWebchatReq()
	postWebchat(t, desk.Service, req, http.StatusOK)

	genCount := func(gen int64) int {
		var n int
		if err := desk.Store.db.QueryRow(
			"SELECT count(*) FROM message_chunks WHERE node=? AND key=? AND gen=?",
			desk.Self.ID, req.Key, gen).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	insertFakeCopyGen := func(gen int64, withContent bool) {
		tx, err := desk.Store.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := insertChunkInTx(ctx, tx, desk.Self.ID, req.Key, gen, []Message{{ID: 1, Seq: 1, Role: "user", Text: "copied"}}); err != nil {
			t.Fatal(err)
		}
		if withContent {
			if _, err := tx.ExecContext(ctx, `
				INSERT OR REPLACE INTO content(node, key, gen, rev, complete, fetched_at, format, last_id, msg_count, prefix_hash, fidelity)
				VALUES (?, ?, ?, 1, 1, 1000, 1, 1, 1, '', 1)`, desk.Self.ID, req.Key, gen); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT OR REPLACE INTO copy_meta(node, key, bytes, last_read_at) VALUES (?, ?, 128, 1000)`,
				desk.Self.ID, req.Key); err != nil {
				t.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}

	// 1. deleteCopyOtherGensInTx preserves gen=0 while removing stale gen=2.
	insertFakeCopyGen(1, true)
	insertFakeCopyGen(2, false)
	tx, err := desk.Store.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := deleteCopyOtherGensInTx(ctx, tx, desk.Self.ID, req.Key, 1); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if genCount(0) == 0 || genCount(1) == 0 || genCount(2) != 0 {
		t.Fatalf("deleteCopyOtherGensInTx wrong counts: g0=%d g1=%d g2=%d", genCount(0), genCount(1), genCount(2))
	}

	// 2. EvictOneCopy removes gen=1 copy without touching gen=0.
	if _, evicted, err := desk.Store.EvictOneCopy(ctx, desk.Self.ID, req.Key); err != nil || !evicted {
		t.Fatalf("EvictOneCopy: evicted=%v err=%v", evicted, err)
	}
	if genCount(0) == 0 || genCount(1) != 0 {
		t.Fatalf("EvictOneCopy touched gen=0: g0=%d g1=%d", genCount(0), genCount(1))
	}

	// 3. deleteNodeOrphanedCopiesInTx removes orphaned gen=2 without touching gen=0.
	insertFakeCopyGen(2, false)
	tx, err = desk.Store.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := deleteNodeOrphanedCopiesInTx(ctx, tx, desk.Self.ID); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if genCount(0) == 0 || genCount(2) != 0 {
		t.Fatalf("deleteNodeOrphanedCopiesInTx touched gen=0: g0=%d g2=%d", genCount(0), genCount(2))
	}

	// 4. deleteCopyAllGensInTx removes gen=1 without touching gen=0.
	insertFakeCopyGen(1, true)
	tx, err = desk.Store.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := deleteCopyAllGensInTx(ctx, tx, desk.Self.ID, req.Key); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if genCount(0) == 0 || genCount(1) != 0 {
		t.Fatalf("deleteCopyAllGensInTx touched gen=0: g0=%d g1=%d", genCount(0), genCount(1))
	}

	// 5. deleteNodeNonGoneCopiesInTx removes gen=1 chunks without touching gen=0 chunks.
	insertFakeCopyGen(1, true)
	tx, err = desk.Store.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := deleteNodeNonGoneCopiesInTx(ctx, tx, desk.Self.ID); err != nil {
		t.Fatal(err)
	}
	// Rollback so sessions row remains for step 6, after checking counts inside tx.
	var g0InTx, g1InTx int
	_ = tx.QueryRow("SELECT count(*) FROM message_chunks WHERE node=? AND key=? AND gen=0", desk.Self.ID, req.Key).Scan(&g0InTx)
	_ = tx.QueryRow("SELECT count(*) FROM message_chunks WHERE node=? AND key=? AND gen=1", desk.Self.ID, req.Key).Scan(&g1InTx)
	tx.Rollback()
	if g0InTx == 0 || g1InTx != 0 {
		t.Fatalf("deleteNodeNonGoneCopiesInTx touched gen=0: g0=%d g1=%d", g0InTx, g1InTx)
	}

	// 6. applyArchiveSelf purge DOES wipe webchat_turns AND gen=0 chunks.
	tx, err = desk.Store.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := desk.Store.applyArchiveSelf(ctx, tx, desk.Self.ID, "arch-node", archiveChange{
		Key: req.Key, Deleted: true, Purged: true,
	}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var turns int
	_ = desk.Store.db.QueryRow("SELECT count(*) FROM webchat_turns WHERE node=? AND key=?", desk.Self.ID, req.Key).Scan(&turns)
	if genCount(0) != 0 || genCount(1) != 0 || turns != 0 {
		t.Fatalf("applyArchiveSelf purge left webchat data: g0=%d g1=%d turns=%d", genCount(0), genCount(1), turns)
	}
}

func TestWebchatSearchAndFileTools(t *testing.T) {
	desk, _, _ := pair(t)
	ctx := t.Context()
	desk.Source = &Combined{Wake: desk.src, Web: NewWebIndex(desk.Store, desk.Self.ID)}
	desk.WebchatIngest = true

	// Plain text-only webchat session MUST still report Structure=2 so --file searches stay partial=false.
	postWebchat(t, desk.Service, WebchatRequest{
		Key:   "webchat:gemini:plain-1",
		Title: "Plain chat",
		Messages: []WebchatMessage{
			{TurnKey: "u1", Role: "user", Text: "Just talking", Time: flexTime(1700000001000)},
			{TurnKey: "a1", Role: "assistant", Text: "No tool calls here", Time: flexTime(1700000002000)},
		},
	}, http.StatusOK)

	// Session exercising all explicit file tool extractors (relative, absolute, double-JSON, read, change, failed).
	projDir := filepath.Join(t.TempDir(), "proj")
	fileKey := "webchat:gemini:files-1"
	postWebchat(t, desk.Service, WebchatRequest{
		Key:         fileKey,
		Agent:       "webchat:gemini",
		Project:     "alpha",
		ProjectPath: projDir,
		Messages: []WebchatMessage{
			{TurnKey: "u1", Role: "user", Text: "Inspect and patch files", Time: flexTime(1700000010000)},
			{
				TurnKey: "a1", Role: "assistant", Text: "Updated modules", Time: flexTime(1700000011000),
				Calls: []Call{
					{Call: "c1", Tool: "view_file", Input: `{"AbsolutePath":"src/view.go"}`},
					{Call: "c2", Tool: "read_file", Input: `{"path":"src/read.go"}`},
					{Call: "c3", Tool: "client_view_file", Input: `{"absolute_path":"src/cview.go"}`},
					{Call: "c4", Tool: "write_to_file", Input: `{"TargetFile":"src/wrote.go"}`},
					{Call: "c5", Tool: "replace_file_content", Input: `{"TargetFile":"\"src/replaced.go\""}`},
					{Call: "c6", Tool: "multi_replace_file_content", Input: `{"TargetFile":"src/multi.go"}`},
					{Call: "c7", Tool: "write_file", Input: `{"Path":"src/wf.go"}`},
					{Call: "c8", Tool: "edit_file", Input: `{"path":"src/ef.go"}`},
					{Call: "c9", Tool: "client_create_file", Input: `{"target_file":"src/cc.go"}`},
					{Call: "c10", Tool: "client_edit_file", Input: `{"target_file":"src/ce.go"}`},
					{Call: "c11", Tool: "write_file", Input: `{"Path":"src/failed.go"}`, Error: true},
				},
			},
		},
	}, http.StatusOK)

	rd, err := desk.Read(ctx, "desk", fileKey, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if rd.StructureLevel == nil || *rd.StructureLevel != 2 {
		t.Fatalf("expected structure_level=2, got %v", rd.StructureLevel)
	}
	for _, want := range []string{
		filepath.Join(projDir, "src/wrote.go"),
		filepath.Join(projDir, "src/replaced.go"),
		filepath.Join(projDir, "src/multi.go"),
		filepath.Join(projDir, "src/wf.go"),
		filepath.Join(projDir, "src/ef.go"),
		filepath.Join(projDir, "src/cc.go"),
		filepath.Join(projDir, "src/ce.go"),
	} {
		if !slices.Contains(rd.Session.Files, want) {
			t.Fatalf("session files missing %q: %v", want, rd.Session.Files)
		}
	}
	for _, unwanted := range []string{
		filepath.Join(projDir, "src/view.go"),
		filepath.Join(projDir, "src/read.go"),
		filepath.Join(projDir, "src/failed.go"),
	} {
		if slices.Contains(rd.Session.Files, unwanted) {
			t.Fatalf("session files unexpectedly contained %q: %v", unwanted, rd.Session.Files)
		}
	}

	// File search over all local sessions MUST have partial == false!
	q := SearchQuery{File: "src/ef.go", Limit: 10}
	if err := q.Validate(); err != nil {
		t.Fatal(err)
	}
	sr, err := desk.LocalSearch(ctx, q)
	if err != nil || sr.Partial || len(sr.Hits) != 1 || sr.Hits[0].Key != fileKey {
		t.Fatalf("file change search: %+v err=%v", sr, err)
	}

	// Read-op search finds view_file / read_file / client_view_file with partial == false.
	for _, rf := range []string{"src/view.go", "src/read.go", "src/cview.go"} {
		rq := SearchQuery{File: rf, Op: "read", Limit: 10}
		if err := rq.Validate(); err != nil {
			t.Fatal(err)
		}
		res, err := desk.LocalSearch(ctx, rq)
		if err != nil || res.Partial || len(res.Hits) != 1 || res.Hits[0].Key != fileKey {
			t.Fatalf("file read search %q: %+v err=%v", rf, res, err)
		}
	}

	// Failed file call hidden by default, shown with Failed=true.
	fq := SearchQuery{File: "src/failed.go", Limit: 10}
	_ = fq.Validate()
	if res, err := desk.LocalSearch(ctx, fq); err != nil || res.Partial || len(res.Hits) != 0 {
		t.Fatalf("failed file should be excluded by default: %+v err=%v", res, err)
	}
	fq.Failed = true
	if res, err := desk.LocalSearch(ctx, fq); err != nil || res.Partial || len(res.Hits) != 1 {
		t.Fatalf("failed file missing with Failed=true: %+v err=%v", res, err)
	}

	// Regression: Unicode case-insensitive project filtering matches ScanSearch (CAFÉ vs café).
	uniKey := "webchat:gemini:unicode-proj"
	postWebchat(t, desk.Service, WebchatRequest{
		Key:         uniKey,
		Project:     "CAFÉ",
		ProjectPath: "/workspace/CAFÉ",
		Messages: []WebchatMessage{
			{TurnKey: "u1", Role: "user", Text: "ESPRESSO_TOKEN brewed", Time: flexTime(1700000020000)},
		},
	}, http.StatusOK)
	uq := SearchQuery{Project: "café", Terms: []string{"ESPRESSO_TOKEN"}, Limit: 10}
	if err := uq.Validate(); err != nil {
		t.Fatal(err)
	}
	if res, err := desk.LocalSearch(ctx, uq); err != nil || res.Partial || len(res.Hits) != 1 || res.Hits[0].Key != uniKey {
		t.Fatalf("unicode case-insensitive project search failed: %+v err=%v", res, err)
	}
}

func TestWebchatLegacyMigration(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "sessions.db")
	now := func() time.Time { return time.UnixMilli(1700000100000) }
	projDir := filepath.Join(dir, "workspace")

	st, err := OpenStore(dbPath, now)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a v0.2.4 database that still has webchat_messages and structure < 2.
	if _, err := st.db.Exec(`
		CREATE TABLE webchat_messages (
			node TEXT NOT NULL,
			key TEXT NOT NULL,
			id INTEGER NOT NULL,
			seq INTEGER NOT NULL,
			turn_key TEXT NOT NULL,
			payload BLOB NOT NULL,
			PRIMARY KEY (node, key, id)
		) WITHOUT ROWID;`); err != nil {
		t.Fatal(err)
	}
	selfID := "desk-id"
	remoteID := "peer-id"
	liveKey := "webchat:gemini:legacy-1"
	emptyKey := "webchat:gemini:legacy-empty"
	purgedKey := "webchat:gemini:legacy-purged"
	remoteKey := "webchat:gemini:remote-empty"

	tx, err := st.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	// Insert live webchat session with structure=0 and 35 messages (spanning 2 chunks) with non-contiguous IDs/Seqs.
	liveSess := Session{
		Key: liveKey, Agent: "webchat:gemini", Title: "Legacy Chat",
		Project: "proj", ProjectPath: projDir, CreatedAt: 1700000001000, UpdatedAt: 1700000040000,
		Messages: 35, App: "webchat", Reader: "webchat", Structure: 0,
	}
	if err := upsert(t.Context(), tx, selfID, liveSess, 10, fingerprint(liveSess)); err != nil {
		t.Fatal(err)
	}
	for i := range 35 {
		id := int64(i*2 + 2)
		seq := int64(i*3 + 5)
		m := Message{
			ID: id, Seq: seq, Role: "assistant", Time: 1700000001000 + int64(i)*1000,
			Text: fmt.Sprintf("LEGACY_MSG_%02d text", i),
		}
		if i == 0 {
			m.Role = "user"
			m.Kind = "text"
		}
		if i == 1 {
			m.Calls = []Call{
				{Call: "c1", Tool: "edit_file", Input: `{"path":"app/main.go"}`},
				{Call: "c2", Tool: "read_file", Input: `{"path":"app/readme.md"}`},
				{Call: "c3", Tool: "write_file", Input: `{"path":"app/fail.go"}`, Error: true},
			}
			m.Artifacts = []WebArtifact{{ID: "a1", Kind: "markdown", Title: "Legacy Spec", Content: "LEGACY_ARTIFACT_NEEDLE"}}
		}
		raw, _ := json.Marshal(m)
		if _, err := tx.Exec(
			`INSERT INTO webchat_messages(node, key, id, seq, turn_key, payload) VALUES (?, ?, ?, ?, ?, ?)`,
			selfID, liveKey, id, seq, fmt.Sprintf("tk-%d", i), raw); err != nil {
			t.Fatal(err)
		}
	}
	// Empty local webchat session with structure=0.
	emptySess := Session{
		Key: emptyKey, Agent: "webchat", Title: "Empty Legacy",
		CreatedAt: 1700000001000, UpdatedAt: 1700000001000, Messages: 0, App: "webchat", Reader: "webchat", Structure: 0,
	}
	if err := upsert(t.Context(), tx, selfID, emptySess, 11, fingerprint(emptySess)); err != nil {
		t.Fatal(err)
	}
	// Purged webchat session with orphaned webchat_messages row (must NOT resurrect).
	if _, err := tx.Exec(`INSERT INTO sessions(node, key, rev, deleted, agent) VALUES (?, ?, 12, 1, 'webchat')`, selfID, purgedKey); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, live_rev) VALUES (?, ?, 0, 1, 0, '', '', 0)`, selfID, purgedKey); err != nil {
		t.Fatal(err)
	}
	orphRaw, _ := json.Marshal(Message{ID: 1, Seq: 1, Role: "user", Text: "DO_NOT_RESURRECT"})
	if _, err := tx.Exec(`INSERT INTO webchat_messages(node, key, id, seq, turn_key, payload) VALUES (?, ?, 1, 1, 't1', ?)`, selfID, purgedKey, orphRaw); err != nil {
		t.Fatal(err)
	}
	// Remote peer empty webchat session (must NOT be modified by local migration).
	if _, err := tx.Exec(`INSERT INTO nodes(node, name, epoch, cursor, synced_at) VALUES (?, 'peer', 'ep1', 5, 1000)`, remoteID); err != nil {
		t.Fatal(err)
	}
	remoteSess := Session{
		Key: remoteKey, Agent: "webchat", Title: "Remote Empty",
		CreatedAt: 1700000001000, UpdatedAt: 1700000001000, Messages: 0, App: "webchat", Reader: "webchat", Structure: 0,
	}
	if err := upsert(t.Context(), tx, remoteID, remoteSess, 5, ""); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen: migration must run, populate gen=0 chunks + webchat_turns, upgrade structure & files, and drop webchat_messages.
	st2, err := OpenStore(dbPath, now)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()

	if has, err := sqliteHasTable(st2.db, "webchat_messages"); err != nil || has {
		t.Fatalf("webchat_messages was not dropped: has=%v err=%v", has, err)
	}
	ctx := t.Context()
	gotSess, gotRev, ok, err := st2.Lookup(ctx, selfID, liveKey)
	if err != nil || !ok {
		t.Fatalf("lookup live migrated session: ok=%v err=%v", ok, err)
	}
	if gotSess.Structure != 2 || gotRev <= 12 {
		t.Fatalf("expected structure=2 and bumped rev (>12), got struct=%d rev=%d", gotSess.Structure, gotRev)
	}
	wantFile := filepath.Join(projDir, "app/main.go")
	if !reflect.DeepEqual(gotSess.Files, []string{wantFile}) {
		t.Fatalf("migrated session files = %v, want [%s]", gotSess.Files, wantFile)
	}
	gotEmpty, emptyRev, ok, err := st2.Lookup(ctx, selfID, emptyKey)
	if err != nil || !ok || gotEmpty.Structure != 2 || emptyRev <= 12 {
		t.Fatalf("empty local webchat not upgraded: sess=%+v rev=%d ok=%v err=%v", gotEmpty, emptyRev, ok, err)
	}
	gotRemote, remoteRev, ok, err := st2.Lookup(ctx, remoteID, remoteKey)
	if err != nil || !ok || gotRemote.Structure != 0 || remoteRev != 5 {
		t.Fatalf("remote webchat row should stay untouched: sess=%+v rev=%d", gotRemote, remoteRev)
	}

	// Messages preserve exact ID/Seq and report Structure=2.
	wi := NewWebIndex(st2, selfID)
	msgs, more, err := wi.Messages(ctx, liveKey, 0, 50, PageBudget)
	if err != nil || more || len(msgs) != 35 {
		t.Fatalf("migrated messages: len=%d more=%v err=%v", len(msgs), more, err)
	}
	for i, m := range msgs {
		if m.ID != int64(i*2+2) || m.Seq != int64(i*3+5) || m.Structure != 2 || m.Kind == "" {
			t.Fatalf("msg[%d] mismatch: id=%d seq=%d struct=%d kind=%q", i, m.ID, m.Seq, m.Structure, m.Kind)
		}
	}

	// Search works via chunk_fts and search_files with partial=false, and purged session never resurrected.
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
		sr, err := wi.Search(ctx, q)
		if err != nil || sr.Partial || len(sr.Hits) != tc.wantHits {
			t.Fatalf("migrated search %+v: got %+v err=%v", tc.q, sr, err)
		}
	}

	// Verify no fake content or copy_meta rows were created during migration.
	for _, table := range []string{"content", "copy_meta"} {
		var n int
		if err := st2.db.QueryRow("SELECT count(*) FROM " + table).Scan(&n); err != nil || n != 0 {
			t.Fatalf("migration created fake rows in %s: n=%d err=%v", table, n, err)
		}
	}
}

func TestArtifactsClampingIdempotency(t *testing.T) {
	longField := strings.Repeat("星", 2000)     // 6000 bytes > maxField (4096)
	longContent := strings.Repeat("汉", 30_000) // 90,000 bytes > maxArtifactBytes (64 KiB)

	// 1. Single artifact content truncation + field clamping, preserving Message.Truncated & CallsDropped.
	m1 := Message{
		ID: 1, Seq: 1, Role: "assistant", Text: "ok", Kind: "text",
		Artifacts: []WebArtifact{{
			ID:      longField,
			Kind:    longField,
			Title:   longField,
			Content: longContent,
		}},
	}
	if MessageSize(m1) <= len(longContent) {
		t.Fatalf("MessageSize did not include Artifacts: %d <= %d", MessageSize(m1), len(longContent))
	}
	cPeer := clampMessage(m1)
	cArch := clampArchiveMessage(m1)
	if !reflect.DeepEqual(cPeer, cArch) {
		t.Fatalf("single-tier artifact clamp diverged between peer and archive")
	}
	if cPeer.Truncated || cPeer.CallsDropped != 0 || cPeer.ArtifactsDropped != 0 || len(cPeer.Artifacts) != 1 {
		t.Fatalf("unexpected message flags: %+v", cPeer)
	}
	a := cPeer.Artifacts[0]
	if !a.Truncated || len(a.Content) > maxArtifactBytes || !utf8.ValidString(a.Content) ||
		len(a.ID) > maxField || !utf8.ValidString(a.ID) ||
		len(a.Kind) > maxField || !utf8.ValidString(a.Kind) ||
		len(a.Title) > maxField || !utf8.ValidString(a.Title) {
		t.Fatalf("invalid clamped artifact: id=%d kind=%d title=%d content=%d trunc=%v",
			len(a.ID), len(a.Kind), len(a.Title), len(a.Content), a.Truncated)
	}
	// Idempotency and prefix hash parity across push/pull.
	cPeer2 := clampMessage(cPeer)
	if !reflect.DeepEqual(cPeer, cPeer2) {
		t.Fatalf("clampMessage not idempotent")
	}
	if nextPrefixHash("", cPeer) != nextPrefixHash("", cPeer2) {
		t.Fatalf("prefix hash drifted across repeated clamp")
	}

	// 2. Cumulative 256 KiB budget drops tail artifacts and sets ArtifactsDropped idempotently.
	art60k := strings.Repeat("a", 60<<10)
	arts := make([]WebArtifact, 6)
	for i := range arts {
		arts[i] = WebArtifact{ID: fmt.Sprintf("a%d", i), Kind: "doc", Title: "doc", Content: art60k}
	}
	m2 := Message{ID: 2, Seq: 2, Role: "assistant", Text: "many", Kind: "text", Artifacts: arts}
	cm := clampMessage(m2)
	ca := clampArchiveMessage(m2)
	if !reflect.DeepEqual(cm, ca) {
		t.Fatalf("budget clamp diverged between peer and archive")
	}
	if len(cm.Artifacts) != 4 || cm.ArtifactsDropped != 2 {
		t.Fatalf("expected 4 kept + 2 dropped, got kept=%d dropped=%d", len(cm.Artifacts), cm.ArtifactsDropped)
	}
	cm2 := clampMessage(cm)
	if !reflect.DeepEqual(cm, cm2) || nextPrefixHash("", cm) != nextPrefixHash("", cm2) {
		t.Fatalf("budget clamp not idempotent: cm=%d/%d cm2=%d/%d",
			len(cm.Artifacts), cm.ArtifactsDropped, len(cm2.Artifacts), cm2.ArtifactsDropped)
	}

	// 3. Exact 256 KiB JSON array boundary keeps all 4 artifacts; +1 byte drops the 4th.
	emptyRaw, _ := json.Marshal(WebArtifact{Kind: "doc"})
	// 4 elements in JSON array: "[" + 4*(len(emptyRaw)+contentLen) + 3 commas + "]" = maxArtifactsBudget.
	// Adjust final element content length to hit maxArtifactsBudget exactly.
	baseContentLen := (maxArtifactsBudget - 2 - 3 - 4*len(emptyRaw)) / 4
	exactArts := make([]WebArtifact, 4)
	for i := range 3 {
		exactArts[i] = WebArtifact{Kind: "doc", Content: strings.Repeat("a", baseContentLen)}
	}
	prefixRaw, _ := json.Marshal(exactArts[:3])
	// Remaining bytes for "," + elem4: maxArtifactsBudget - len(prefixRaw) - 1 (comma) = len(emptyRaw) + lastLen.
	lastLen := maxArtifactsBudget - len(prefixRaw) - 1 - len(emptyRaw)
	exactArts[3] = WebArtifact{Kind: "doc", Content: strings.Repeat("a", lastLen)}
	exactJSON, _ := json.Marshal(exactArts)
	if len(exactJSON) != maxArtifactsBudget {
		t.Fatalf("test fixture setup error: exactJSON len=%d want=%d", len(exactJSON), maxArtifactsBudget)
	}
	cExact := clampMessage(Message{ID: 3, Seq: 3, Role: "assistant", Text: "exact", Kind: "text", Artifacts: exactArts})
	if len(cExact.Artifacts) != 4 || cExact.ArtifactsDropped != 0 {
		t.Fatalf("exact 256 KiB artifacts array dropped item: kept=%d dropped=%d", len(cExact.Artifacts), cExact.ArtifactsDropped)
	}
	overArts := slices.Clone(exactArts)
	overArts[3].Content += "b"
	cOver := clampMessage(Message{ID: 4, Seq: 4, Role: "assistant", Text: "over", Kind: "text", Artifacts: overArts})
	if len(cOver.Artifacts) != 3 || cOver.ArtifactsDropped != 1 {
		t.Fatalf("256 KiB + 1 byte artifacts array did not drop 4th item: kept=%d dropped=%d", len(cOver.Artifacts), cOver.ArtifactsDropped)
	}
}
