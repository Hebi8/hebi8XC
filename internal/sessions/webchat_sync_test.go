package sessions

import (
	"net/http"
	"strings"
	"testing"
)

func TestWebchatSyncExportAndSearch(t *testing.T) {
	desk, peer, network := pair(t)
	ctx := t.Context()
	desk.Source = &Combined{Wake: desk.src, Web: NewWebIndex(desk.Store, desk.Self.ID)}
	desk.WebchatIngest = true

	req := sampleWebchatReq()
	first := postWebchat(t, desk.Service, req, http.StatusOK)
	if !first.Changed {
		t.Fatalf("expected changed=true: %+v", first)
	}

	// Local search matches text, thinking, artifacts, and 64 KiB call output.
	longOut := strings.Repeat("x", 24<<10) + " NEEDLE_64K " + strings.Repeat("y", 1024)
	sKey := "webchat:gemini:search-64k"
	postWebchat(t, desk.Service, map[string]any{
		"key": sKey,
		"messages": []map[string]any{
			{"turn_key": "s1", "role": "assistant", "text": "ran tool",
				"calls": []Call{{Call: "c1", Tool: "run", Output: longOut}}},
		},
	}, http.StatusOK)
	for _, tc := range []struct{ term, key string }{
		{"drafted", req.Key},
		{"Verify", req.Key},
		{"Polaris", req.Key},
		{"NEEDLE_64K", sKey},
	} {
		sr, err := desk.LocalSearch(ctx, SearchQuery{Terms: []string{tc.term}, Limit: 10})
		if err != nil || len(sr.Hits) != 1 || sr.Hits[0].Key != tc.key {
			t.Fatalf("local search %q: %+v err=%v", tc.term, sr, err)
		}
	}

	// Tool-filtered search matches artifact-only hit on a tool-calling message.
	msg := Message{
		ID: 1, Role: "assistant", Text: "done",
		Calls:     []Call{{Call: "c1", Tool: "write_file", Input: "foo.go"}},
		Artifacts: []WebArtifact{{Kind: "spec", Title: "Plan", Content: "ARTIFACT_TOKEN_99"}},
	}
	if hits := MatchMessage(SearchQuery{Tool: "write_file", Terms: []string{"ARTIFACT_TOKEN_99"}}, Session{Key: req.Key, Agent: "webchat"}, msg); len(hits) != 1 || !strings.Contains(hits[0].Snippet, "ARTIFACT_TOKEN_99") {
		t.Fatalf("tool-filtered search dropped artifact hit: %+v", hits)
	}

	// Sync to peer and verify offline copy keeps full metadata, thinking, calls, and artifacts.
	network.sync()
	if _, _, err := peer.readAll("desk", req.Key, 10); err != nil {
		t.Fatalf("peer readAll failed: %v", err)
	}
	desk.online = false
	off, err := peer.Read(ctx, "desk", req.Key, 0, 10)
	if err != nil {
		t.Fatalf("offline peer read failed: %v", err)
	}
	if off.Session.Agent != "webchat:gemini" || off.Session.ProjectPath != "/workspace/hebi8" || !off.Session.Spawned || off.Session.Parent != req.Parent {
		t.Fatalf("peer session metadata lost: %+v", off.Session)
	}
	if len(off.Messages) != 2 || len(off.Messages[1].Artifacts) != 1 || off.Messages[1].Thinking == "" || len(off.Messages[1].Calls) != 1 {
		t.Fatalf("peer rich message fields lost: %+v", off.Messages)
	}
	if sr, err := peer.Search(ctx, SearchQuery{Terms: []string{"Polaris"}, Limit: 10}); err != nil || len(sr.Hits) != 1 {
		t.Fatalf("offline peer artifact search failed: %+v err=%v", sr, err)
	}

	// Reconnect, rotate feed epoch, and verify readWebchatSnapshot reflects the new epoch.
	desk.online = true
	newEpoch, err := desk.Store.RotateFeedEpoch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if ep, _, ok, _, _, err := desk.Store.readWebchatSnapshot(ctx, desk.Self.ID, req.Key, 0, 10, PageBudget); err != nil || !ok || ep != newEpoch {
		t.Fatalf("readWebchatSnapshot epoch=%q want=%q ok=%v err=%v", ep, newEpoch, ok, err)
	}

	// Forget cascades to peer.
	if _, err := desk.Forget(ctx, "desk", req.Key); err != nil {
		t.Fatal(err)
	}
	network.sync()
	if _, err := peer.Read(ctx, "desk", req.Key, 0, 5); err == nil {
		t.Fatal("expected forgotten webchat session to be unavailable on peer")
	}
}

func TestWebchatArchiveShrinkAndLastForgetTombstone(t *testing.T) {
	origin, archive, network := pair(t)
	ctx := t.Context()
	// Wake-less origin node with ONLY WebIndex configured.
	origin.Source = &Combined{Web: NewWebIndex(origin.Store, origin.Self.ID)}
	origin.WebchatIngest = true
	archive.Archive = true

	key := "webchat:gemini:arch-1"
	postWebchat(t, origin.Service, map[string]any{
		"key": key, "title": "Archive test",
		"messages": []map[string]any{
			{"turn_key": "a", "seq": 1, "role": "user", "text": "Alpha", "time": 1700000001000},
			{"turn_key": "c", "seq": 2, "role": "assistant", "text": "Gamma", "time": 1700000003000,
				"calls": []Call{{Call: "c1", Tool: "edit", Files: []File{{Path: "main.go", Op: "change"}}}}},
		},
	}, http.StatusOK)
	network.sync()

	// Insert B between A and C; verify archive peer replaces snapshot accurately.
	postWebchat(t, origin.Service, map[string]any{
		"key": key, "title": "Archive test v2",
		"messages": []map[string]any{
			{"turn_key": "a", "seq": 1, "role": "user", "text": "Alpha", "time": 1700000001000},
			{"turn_key": "b", "seq": 2, "role": "user", "text": "Beta inserted", "time": 1700000002000},
			{"turn_key": "c", "seq": 3, "role": "assistant", "text": "Gamma shifted", "time": 1700000004000},
		},
	}, http.StatusOK)
	network.sync()
	if _, _, err := archive.readAll("desk", key, 10); err != nil {
		t.Fatalf("archive pull replaced snapshot: %v", err)
	}
	origin.online = false
	rd2, err := archive.Read(ctx, "desk", key, 0, 10)
	if err != nil || len(rd2.Messages) != 3 || rd2.Messages[1].Text != "Beta inserted" || rd2.Messages[2].Text != "Gamma shifted" {
		t.Fatalf("archive replacement mismatch: %+v err=%v", rd2.Messages, err)
	}

	// Snapshot shrink MUST bump export generation g so stale seq disappears downstream.
	origin.online = true
	exp1, err := origin.Export(ctx, ExportOptions{Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	var gen1 int64
	for _, it := range exp1.Items {
		if it.Key == key {
			gen1 = max(gen1, it.G)
		}
	}
	postWebchat(t, origin.Service, map[string]any{
		"key": key,
		"messages": []map[string]any{
			{"turn_key": "a", "seq": 1, "role": "user", "text": "Alpha shrunk"},
		},
	}, http.StatusOK)
	network.sync()
	exp2, err := origin.Export(ctx, ExportOptions{Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	var gen2 int64
	sawEdit := false
	for _, it := range exp2.Items {
		if it.Key == key {
			gen2 = max(gen2, it.G)
			if it.Message != nil && it.Message.Text == "Alpha shrunk" {
				sawEdit = true
			}
		}
	}
	if gen2 <= gen1 || !sawEdit {
		t.Fatalf("snapshot shrink did not bump generation or export edit: gen1=%d gen2=%d sawEdit=%v", gen1, gen2, sawEdit)
	}

	// Forget the ONLY webchat session on Wake-less origin; tombstone MUST reach archive peer.
	if _, err := origin.Forget(ctx, "desk", key); err != nil {
		t.Fatal(err)
	}
	network.sync()
	exp3, err := origin.Export(ctx, ExportOptions{Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	sawTombstone := false
	for _, it := range exp3.Items {
		if it.Key == key && it.Deleted {
			sawTombstone = true
			break
		}
	}
	if !sawTombstone {
		t.Fatalf("deletion tombstone stranded on Wake-less origin: %+v", exp3.Items)
	}
	if _, err := archive.Read(ctx, "desk", key, 0, 5); err == nil {
		t.Fatal("expected archive peer to purge forgotten webchat session")
	}
}
