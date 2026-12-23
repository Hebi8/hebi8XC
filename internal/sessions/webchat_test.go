package sessions

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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

	// Forget deletes webchat_messages, returns ErrNotFound on self Read, and blocks resurrection with 410 Gone.
	if _, err := desk.Forget(ctx, "desk", req.Key); err != nil {
		t.Fatal(err)
	}
	if _, err := desk.Read(ctx, "desk", req.Key, 0, 5); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for forgotten self session, got %v", err)
	}
	postWebchat(t, desk.Service, req, http.StatusGone)
	var n int
	if err := desk.Store.db.QueryRow("SELECT count(*) FROM webchat_messages WHERE key=?", req.Key).Scan(&n); err != nil || n != 0 {
		t.Fatalf("webchat_messages not wiped: n=%d err=%v", n, err)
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
