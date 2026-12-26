package sessions

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/link"
)

func TestPushArchiveOneWayFullLifecycle(t *testing.T) {
	net := newNetwork(t)
	desk, laptop, arch := net.machine("d1", "desk"), net.machine("l1", "laptop"), net.machine("a1", "archive")
	setOneWayArchive(net, arch)
	laptop.setPeers(arch)
	desk.setPeers(arch)

	chunk := strings.Repeat("m", MaxText-10)
	multiTexts := make([]string, 0, 13)
	for i := 1; i <= 12; i++ {
		multiTexts = append(multiTexts, chunk+"-p"+strconv.Itoa(i))
	}
	multiTexts = append(multiTexts, "tail structured answer")
	desk.src.putStructured("codex:multi", "Multi-page structured work", 4000, multiTexts...)
	sMulti := desk.src.sessions["codex:multi"]
	sMulti.Files = []string{"/home/alice/proj/main.go"}
	desk.src.sessions["codex:multi"] = sMulti
	lastMsg := &desk.src.messages["codex:multi"][len(desk.src.messages["codex:multi"])-1]
	lastMsg.Thinking = "verify push streaming"
	lastMsg.Calls = []Call{{
		Call: "c1", Tool: "Bash", Input: "go test ./...", Output: "PASS: push_output_needle_771",
		Files: []File{{Path: "/home/alice/proj/main.go", Op: "change"}},
	}}
	desk.src.putStructured("claude:old30", "Soon expired 30-day session", 3000, "remembered thirty day content")
	desk.src.putStructured("claude:kept", "Survives epoch rebuild", 2000, "e1 kept body")

	e1, err := desk.Store.Epoch()
	if err != nil {
		t.Fatal(err)
	}
	var pushMsgPages int
	net.before = func(path string) {
		if path == "POST /v1/archive/push/messages" {
			pushMsgPages++
		}
	}
	desk.Round(ctx)
	net.before = nil
	if pushMsgPages < 4 {
		t.Fatalf("expected multi-page push (>=4 POSTs across multi+old30+kept), got %d", pushMsgPages)
	}

	al := arch.list(Query{})
	var deskNode *Node
	for i := range al.Nodes {
		if al.Nodes[i].ID == "d1" {
			deskNode = &al.Nodes[i]
		}
	}
	if deskNode == nil || deskNode.SyncedAt == nil || deskNode.Sessions != 3 {
		t.Fatalf("archive desk node after push = %+v, want SyncedAt!=nil and 3 sessions", deskNode)
	}
	if cp, ok, err := arch.Store.Cached(ctx, "d1", "codex:multi"); err != nil || !ok || !cp.Complete || cp.Format != 1 || cp.StructureLevel == nil || *cp.StructureLevel != 2 || cp.Epoch != e1 {
		t.Fatalf("archive cached multi-page copy = %+v ok=%v err=%v", cp, ok, err)
	}
	if archSr, err := arch.ArchiveSearch(ctx, "d1", SearchQuery{Terms: []string{"push_output_needle_771"}, Tool: "Bash", Limit: 50}, false); err != nil || archSr.Partial || len(archSr.Hits) != 1 || archSr.Hits[0].Key != "codex:multi" || archSr.Hits[0].Call == nil || *archSr.Hits[0].Call != 0 {
		t.Fatalf("ArchiveSearch call output after push = %+v, %v", archSr, err)
	}

	net.resetRequests()
	desk.Round(ctx)
	for _, req := range net.snapshotRequests() {
		if strings.HasPrefix(req, "POST /v1/archive/push/") {
			t.Fatalf("idle round sent redundant push POST: %v", net.requests)
		}
	}

	// 30-day origin deletion preserved as gone on archive and archived_self on desk.
	net.now = net.now.Add(time.Minute)
	desk.src.remove("claude:old30")
	desk.Round(ctx)
	if m, ok, err := arch.Store.lookupMeta(ctx, "d1", "claude:old30"); err != nil || !ok || !m.Gone {
		t.Fatalf("archive did not preserve 30-day deleted session as gone: meta=%+v ok=%v err=%v", m, ok, err)
	}
	if m, ok, err := desk.Store.lookupMeta(ctx, "d1", "claude:old30"); err != nil || !ok || !m.Gone {
		t.Fatalf("desk did not retain own gone session in archived_self: meta=%+v ok=%v err=%v", m, ok, err)
	}

	// Origin epoch rebuild: desk loses sessions.db (E2), drops codex:multi, updates kept, adds newE2.
	net.now = net.now.Add(2 * time.Minute)
	desk.rebuildDB()
	desk.setPeers(arch)
	desk.src.remove("codex:multi")
	desk.src.putStructured("claude:kept", "E2 kept updated", 6000, "e2 updated kept body")
	desk.src.putStructured("claude:newE2", "E2 brand new", 7000, "e2 brand new text")
	e2, err := desk.Store.Epoch()
	if err != nil || e2 == e1 {
		t.Fatalf("expected new epoch: e1=%q e2=%q err=%v", e1, e2, err)
	}
	desk.Round(ctx)

	if m, ok, err := arch.Store.lookupMeta(ctx, "d1", "codex:multi"); err != nil || !ok || !m.Gone || m.Epoch != e1 {
		t.Fatalf("codex:multi after E2 rebuild = %+v ok=%v err=%v, want Gone in E1", m, ok, err)
	}
	if cp, ok, err := arch.Store.Cached(ctx, "d1", "claude:kept"); err != nil || !ok || cp.Epoch != e2 {
		t.Fatalf("claude:kept copy after E2 push = %+v ok=%v err=%v, want epoch=%q", cp, ok, err, e2)
	}

	// Desk offline: laptop reads E2 live, E1 gone multi-page, and searches both via archive.
	desk.online = false
	laptop.Round(ctx)
	if texts, r, err := laptop.readAll("desk", "claude:newE2", 10); err != nil || r.From != "archive" || r.Stale || !slices.Equal(texts, []string{"e2 brand new text"}) {
		t.Fatalf("laptop read newE2 via archive: texts=%v from=%q stale=%v err=%v", texts, r.From, r.Stale, err)
	}
	if rFirst, err := laptop.Read(ctx, "desk", "codex:multi", 0, 20); err != nil || rFirst.From != "archive" || rFirst.Stale || len(rFirst.Messages) == 0 || rFirst.Next == 0 {
		t.Fatalf("laptop first page of gone multi-page: %+v err=%v", rFirst, err)
	}
	if texts, r, err := laptop.readAll("desk", "codex:multi", 20); err != nil || r.Stale || len(texts) != 13 || texts[12] != "tail structured answer" {
		t.Fatalf("laptop readAll gone multi-page: len=%d stale=%v err=%v", len(texts), r.Stale, err)
	}
	if lsr, err := laptop.Search(ctx, SearchQuery{Node: "desk", Terms: []string{"push_output_needle_771"}, Tool: "Bash", Limit: 50}); err != nil || len(lsr.Nodes) != 1 || lsr.Nodes[0].Searched != "archive" || lsr.Nodes[0].Partial || len(lsr.Hits) != 1 || lsr.Hits[0].Key != "codex:multi" {
		t.Fatalf("laptop search gone call output via archive = %+v, %v", lsr, err)
	}
	if lsr2, err := laptop.Search(ctx, SearchQuery{Node: "desk", Terms: []string{"e2 brand new"}, Limit: 50}); err != nil || len(lsr2.Nodes) != 1 || lsr2.Nodes[0].Searched != "archive" || lsr2.Nodes[0].Partial || len(lsr2.Hits) != 1 || lsr2.Hits[0].Key != "claude:newE2" {
		t.Fatalf("laptop search E2 via archive = %+v, %v", lsr2, err)
	}
}

func TestPushArchiveEmptyOriginIdleRounds(t *testing.T) {
	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	net.resetRequests()
	desk.Round(ctx)
	if feed, err := arch.Store.Feed(ctx, "d1"); err != nil || feed.SyncedAt.IsZero() || feed.Epoch == "" || feed.Name != "desk" {
		t.Fatalf("archive feed for 0-session origin = %+v, %v", feed, err)
	}
	if !slices.Contains(net.snapshotRequests(), "POST /v1/archive/push/sessions") {
		t.Fatalf("first round for 0-session origin did not POST feed: %v", net.requests)
	}
	net.resetRequests()
	desk.Round(ctx)
	for _, req := range net.snapshotRequests() {
		if strings.HasPrefix(req, "POST /v1/archive/push/") {
			t.Fatalf("idle 0-session round sent redundant POST: %v", net.requests)
		}
	}
}

func TestPushArchiveCallerIdentityAndNamespaceIsolation(t *testing.T) {
	net := newNetwork(t)
	desk, laptop, arch := net.machine("d1", "desk"), net.machine("l1", "laptop"), net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	pushRoutes := []struct{ method, path string }{
		{"GET", "/v1/archive/push/state"},
		{"POST", "/v1/archive/push/sessions"},
		{"POST", "/v1/archive/push/messages"},
	}

	lightMux := http.NewServeMux()
	laptop.PeerRoutes(lightMux)
	for _, tc := range pushRoutes {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader("{}"))
		req = req.WithContext(link.WithPeerKey(req.Context(), desk.pub))
		lightMux.ServeHTTP(w, req)
		if w.Code != http.StatusNotFound {
			t.Fatalf("light peer %s %s = %d, want 404", tc.method, tc.path, w.Code)
		}
	}

	archMux := http.NewServeMux()
	arch.PeerRoutes(archMux)
	unknownPub, _, _ := ed25519.GenerateKey(nil)
	for _, tc := range pushRoutes {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader("{}"))
		req = req.WithContext(link.WithPeerKey(req.Context(), unknownPub))
		archMux.ServeHTTP(w, req)
		if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "say hello first") {
			t.Fatalf("unknown key %s %s = %d %q, want 409", tc.method, tc.path, w.Code, w.Body.String())
		}
	}

	w := httptest.NewRecorder()
	archMux.ServeHTTP(w, httptest.NewRequest("GET", "/v1/archive/push/state", nil))
	if w.Code != http.StatusConflict {
		t.Fatalf("missing PeerKey = %d, want 409", w.Code)
	}

	savedPeerByKey := arch.PeerByKey
	arch.PeerByKey = func(ed25519.PublicKey) (Peer, bool) {
		return Peer{ID: arch.Self.ID, Name: "archive", Protocol: 1}, true
	}
	w = httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/v1/archive/push/state", nil)
	req = req.WithContext(link.WithPeerKey(req.Context(), desk.pub))
	archMux.ServeHTTP(w, req)
	if w.Code != http.StatusForbidden {
		t.Fatalf("self caller = %d, want 403", w.Code)
	}
	arch.PeerByKey = savedPeerByKey

	// Namespace isolation: laptop passes ?node=d1, must only write under l1.
	desk.src.putText("claude:shared", "Desk original", 2000, "desk private message")
	desk.Round(ctx)

	laptopEpoch, _ := laptop.Store.Epoch()
	body, _ := json.Marshal(pushSessionsRequest{
		Epoch: laptopEpoch, After: 0,
		Changes: []Change{{Rev: 1, Session: Session{Key: "claude:shared", Agent: "claude", Title: "Laptop spoof attempt", UpdatedAt: 9000, CreatedAt: 8000, Messages: 1}}},
	})
	w = httptest.NewRecorder()
	req = httptest.NewRequest("POST", "/v1/archive/push/sessions?node=d1", bytes.NewReader(body))
	req = req.WithContext(link.WithPeerKey(req.Context(), laptop.pub))
	archMux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("laptop push sessions = %d %s", w.Code, w.Body.String())
	}
	lvl := 2
	mBody, _ := json.Marshal(pushMessagesRequest{
		Key: "claude:shared", Page: 0, Epoch: laptopEpoch, Rev: 1, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 1, Seq: 1, Role: "assistant", Kind: "text", Text: "laptop spoof body"}},
	})
	w = httptest.NewRecorder()
	req = httptest.NewRequest("POST", "/v1/archive/push/messages?node=d1", bytes.NewReader(mBody))
	req = req.WithContext(link.WithPeerKey(req.Context(), laptop.pub))
	archMux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("laptop push messages = %d %s", w.Code, w.Body.String())
	}

	if s, _, ok, err := arch.Store.Lookup(ctx, "d1", "claude:shared"); err != nil || !ok || s.Title != "Desk original" {
		t.Fatalf("desk session overwritten by laptop: %+v ok=%v err=%v", s, ok, err)
	}
	if pg, err := arch.ArchiveMessages(ctx, "d1", "claude:shared", 0, 10); err != nil || len(pg.Messages) != 1 || pg.Messages[0].Text != "desk private message" {
		t.Fatalf("desk messages overwritten by laptop: %+v, %v", pg, err)
	}
	if s, _, ok, err := arch.Store.Lookup(ctx, "l1", "claude:shared"); err != nil || !ok || s.Title != "Laptop spoof attempt" {
		t.Fatalf("laptop session not stored under l1: %+v ok=%v err=%v", s, ok, err)
	}
}

func TestPushArchiveLegacyTextOnlyNoLoop(t *testing.T) {
	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	chunk := strings.Repeat("t", MaxText-10)
	legacyTexts := make([]string, 8)
	for i := range legacyTexts {
		legacyTexts[i] = chunk + "-" + strconv.Itoa(i+1)
	}
	desk.src.put("claude:legacy", "Legacy text only", 2000, legacyTexts...)

	countMsgPosts := func() int {
		n := 0
		for _, r := range net.snapshotRequests() {
			if r == "POST /v1/archive/push/messages" {
				n++
			}
		}
		return n
	}

	net.resetRequests()
	desk.Round(ctx)
	if firstPosts := countMsgPosts(); firstPosts < 2 {
		t.Fatalf("expected multi-page first push of legacy session, got %d POSTs", firstPosts)
	}
	if cp, ok, err := arch.Store.Cached(ctx, "d1", "claude:legacy"); err != nil || !ok || cp.Format != 0 {
		t.Fatalf("cached legacy copy = %+v ok=%v err=%v, want Format=0", cp, ok, err)
	}

	net.resetRequests()
	desk.Round(ctx)
	if countMsgPosts() != 0 {
		t.Fatalf("legacy text-only session re-pushed on round 2: %v", net.requests)
	}

	// Simulate archive restart: page 0 is probed once and short-circuits, then stays quiet.
	arch.mu.Lock()
	arch.probed = nil
	arch.mu.Unlock()
	net.resetRequests()
	desk.Round(ctx)
	if n := countMsgPosts(); n != 1 {
		t.Fatalf("after archive restart, legacy probe sent %d POSTs, want 1", n)
	}
	net.resetRequests()
	desk.Round(ctx)
	if countMsgPosts() != 0 {
		t.Fatalf("legacy session re-pushed on round 4: %v", net.requests)
	}

	// StructureLevel == nil session pushed once must not be re-listed on PushState.
	desk.src.put("claude:nilstruct", "Unknown struct", 3000, "plain text")
	desk.SyncLocal(ctx)
	deskEpoch, _ := desk.Store.Epoch()
	_, rev, ok, _ := desk.Store.Lookup(ctx, "d1", "claude:nilstruct")
	if !ok {
		t.Fatal("missing claude:nilstruct")
	}
	deskCaller := Peer{ID: "d1", Name: "desk", Protocol: 1}
	pg, _ := desk.LocalChanges(ctx, 1, MaxPage)
	if _, err := arch.AcceptPushSessions(ctx, deskCaller, pushSessionsRequest{Epoch: deskEpoch, After: 1, Changes: pg.Changes}); err != nil {
		t.Fatal(err)
	}
	if rep, err := arch.AcceptPushMessages(ctx, deskCaller, pushMessagesRequest{
		Key: "claude:nilstruct", Page: 0, Epoch: deskEpoch, Rev: rev, Format: 1, StructureLevel: nil,
		Messages: []Message{{ID: 1, Seq: 1, Role: "assistant", Kind: "text", Text: "plain text"}},
	}); err != nil || !rep.Done {
		t.Fatalf("AcceptPushMessages(nil level) = %+v, %v", rep, err)
	}
	st, err := arch.PushState(ctx, deskCaller, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range st.Candidates {
		if c.Key == "claude:nilstruct" {
			t.Fatalf("StructureLevel==nil session re-listed as candidate: %+v", st.Candidates)
		}
	}
}

func TestPushArchiveOneWayForgetWhileOriginOffline(t *testing.T) {
	net := newNetwork(t)
	desk, laptop, arch := net.machine("d1", "desk"), net.machine("l1", "laptop"), net.machine("a1", "archive")
	setOneWayArchive(net, arch)
	desk.setPeers(arch)

	desk.src.putText("claude:secret", "Top secret", 3000, "secret password text")
	desk.src.putText("claude:keep", "Public work", 2000, "public work text")
	desk.Round(ctx)
	laptop.Round(ctx)

	desk.online = false
	desk.src.addText("claude:secret", "offline edit on secret")
	fres, err := laptop.Forget(ctx, "desk", "claude:secret")
	if err != nil || !slices.Contains(fres.Pending, "desk") {
		t.Fatalf("laptop Forget = %+v, %v", fres, err)
	}
	if _, _, _, ok, _ := arch.Store.LookupAny(ctx, "d1", "claude:secret"); ok {
		t.Fatal("archive still has forgotten session")
	}

	laptop.online = false
	desk.online = true
	desk.Round(ctx)

	if purged, err := desk.Store.IsPurged(ctx, "d1", "claude:secret"); err != nil || !purged {
		t.Fatalf("desk did not mark forgotten session purged: purged=%v err=%v", purged, err)
	}
	if _, _, _, ok, _ := desk.Store.LookupAny(ctx, "d1", "claude:secret"); ok {
		t.Fatal("desk still lists forgotten session after PullArchive")
	}
	if _, _, _, ok, _ := arch.Store.LookupAny(ctx, "d1", "claude:secret"); ok {
		t.Fatal("archive resurrected forgotten session during PushArchive")
	}

	desk.SyncLocal(ctx)
	desk.Round(ctx)
	if _, _, _, ok, _ := desk.Store.LookupAny(ctx, "d1", "claude:secret"); ok {
		t.Fatal("SetLocal resurrected forgotten session on desk")
	}
	if _, _, _, ok, _ := arch.Store.LookupAny(ctx, "d1", "claude:secret"); ok {
		t.Fatal("PushArchive resurrected forgotten session on archive")
	}

	net.resetRequests()
	desk.Round(ctx)
	for _, r := range net.snapshotRequests() {
		if strings.HasPrefix(r, "POST /v1/archive/push/") {
			t.Fatalf("forget convergence loop did not settle: %v", net.requests)
		}
	}
	if _, _, _, ok, _ := arch.Store.LookupAny(ctx, "d1", "claude:keep"); !ok {
		t.Fatal("unrelated session claude:keep disappeared from archive")
	}
}

func TestPushArchiveRollingUpgrade404Fallback(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	net.archive("a1", "archive")
	logs := &logCollector{}
	desk.Log = slog.New(logs)
	desk.src.put("claude:a", "Session A", 2000, "hello")
	desk.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if p.ID == "a1" && strings.HasPrefix(path, "/v1/archive/push/") {
			return &link.StatusError{Status: http.StatusNotFound, Message: "404 page not found"}
		}
		return desk.fetch(ctx, p, path, out)
	}
	desk.Round(ctx)
	desk.Round(ctx)
	if desk.PushMore() {
		t.Fatal("PushMore should be false when archive peer returns 404")
	}
	if warns := logs.warns(); len(warns) != 0 {
		t.Fatalf("rolling-upgrade 404 logged warnings: %v", warns)
	}
}

func TestPushArchiveConflictsDraftTTLAndCursorReset(t *testing.T) {
	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.archive("a1", "archive")

	desk.src.putText("claude:a", "Session A", 1000, "m1", "m2")
	desk.src.putText("claude:b", "Session B", 2000, "b1", "b2")
	desk.SyncLocal(ctx)
	deskEpoch, _ := desk.Store.Epoch()
	caller := Peer{ID: "d1", Name: "desk", Protocol: 1}

	if err := arch.Pull(ctx, desk.peer()); err != nil {
		t.Fatal(err)
	}
	pg, _ := desk.LocalChanges(ctx, 0, MaxPage)
	if rep, err := arch.AcceptPushSessions(ctx, caller, pushSessionsRequest{Epoch: deskEpoch, After: 0, Changes: pg.Changes}); err != nil || !rep.Reset || rep.Cursor != 2 || rep.Epoch != deskEpoch {
		t.Fatalf("stale after cursor = %+v, %v", rep, err)
	}

	// Stage page 0, concurrent mirror commits claude:a -> page 1 returns ErrFeedChanged without corrupting copy.
	lvl := 2
	m0, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:a", Page: 0, Epoch: deskEpoch, Rev: 1, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "staged p0"}}, More: true,
	})
	if err != nil || m0.Done || m0.Gen <= 0 {
		t.Fatalf("stage page 0 = %+v, %v", m0, err)
	}
	if _, err := arch.fetchCopy(ctx, desk.peer(), "claude:a"); err != nil {
		t.Fatal(err)
	}
	if _, err = arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:a", Page: 1, Gen: m0.Gen, Epoch: deskEpoch, Rev: 1, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 2, Seq: 2, Role: "assistant", Kind: "text", Text: "stale p1"}}, More: false,
	}); !errors.Is(err, ErrFeedChanged) {
		t.Fatalf("page 1 after concurrent mirror err = %v, want ErrFeedChanged", err)
	}
	if gotPg, err := arch.ArchiveMessages(ctx, "d1", "claude:a", 0, 10); err != nil || len(gotPg.Messages) != 2 || gotPg.Messages[0].Text != "m1" || gotPg.Messages[1].Text != "m2" {
		t.Fatalf("committed copy corrupted: %+v, %v", gotPg, err)
	}

	// Draft TTL expiry cleans uncommitted staged rows while keeping committed copies intact.
	b0, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:b", Page: 0, Epoch: deskEpoch, Rev: 2, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "b1"}}, More: true,
	})
	if err != nil || b0.Done {
		t.Fatalf("stage b page 0 = %+v, %v", b0, err)
	}
	desk.src.putText("claude:c", "Session C", 3000, "c1", "c2")
	desk.SyncLocal(ctx)
	if err := arch.Pull(ctx, desk.peer()); err != nil {
		t.Fatal(err)
	}
	c0, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:c", Page: 0, Epoch: deskEpoch, Rev: 3, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "c1"}}, More: true,
	})
	if err != nil || c0.Done {
		t.Fatalf("stage c page 0 = %+v, %v", c0, err)
	}
	countStaged := func(key string, gen int64) int64 {
		return arch.queryInt(`SELECT COALESCE(SUM(msg_count), 0) FROM message_chunks WHERE node='d1' AND key=? AND gen=?`, key, gen)
	}
	if countStaged("claude:b", b0.Gen) != 1 || countStaged("claude:c", c0.Gen) != 1 {
		t.Fatalf("expected staged rows before expiry: b=%d c=%d", countStaged("claude:b", b0.Gen), countStaged("claude:c", c0.Gen))
	}
	net.now = net.now.Add(pushDraftTTL + time.Minute)
	if _, err = arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:b", Page: 1, Gen: b0.Gen, Epoch: deskEpoch, Rev: 2, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 2, Seq: 2, Role: "assistant", Kind: "text", Text: "b2"}}, More: false,
	}); !errors.Is(err, ErrFeedChanged) {
		t.Fatalf("expired draft page 1 err = %v, want ErrFeedChanged", err)
	}
	if countStaged("claude:b", b0.Gen) != 0 || countStaged("claude:c", c0.Gen) != 0 {
		t.Fatalf("expired draft staged rows not cleaned: b=%d c=%d", countStaged("claude:b", b0.Gen), countStaged("claude:c", c0.Gen))
	}
	if gotPg, err := arch.ArchiveMessages(ctx, "d1", "claude:a", 0, 10); err != nil || len(gotPg.Messages) != 2 {
		t.Fatalf("committed copy claude:a harmed by draft cleanup: %+v, %v", gotPg, err)
	}
}

func TestPushArchiveCleanupRacePreservesNonEmptyCopy(t *testing.T) {
	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	desk.src.putText("claude:raced", "Raced session", 2000, "msg one", "msg two")
	desk.Round(ctx)
	if pg, err := arch.ArchiveMessages(ctx, "d1", "claude:raced", 0, 10); err != nil || len(pg.Messages) != 2 {
		t.Fatalf("initial archive copy = %+v, %v", pg, err)
	}

	desk.src.addText("claude:raced", "msg three")
	failSrc := &failSetSource{Source: desk.src, fail: map[string]error{}}
	desk.Source = failSrc
	net.before = func(path string) {
		if path == "POST /v1/archive/push/sessions" {
			desk.src.remove("claude:raced")
			failSrc.fail["claude:raced"] = ErrNotFound
		}
	}
	desk.Round(ctx)
	net.before = nil

	if pg, err := arch.ArchiveMessages(ctx, "d1", "claude:raced", 0, 10); err != nil || len(pg.Messages) != 2 || pg.Messages[0].Text != "msg one" {
		t.Fatalf("copy overwritten during source cleanup race: %+v, %v", pg, err)
	}
	deskEpoch, _ := desk.Store.Epoch()
	caller := Peer{ID: "d1", Name: "desk", Protocol: 1}
	if _, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:raced", Page: 0, Epoch: deskEpoch, Rev: 2, Messages: []Message{}, More: false,
	}); !errors.Is(err, ErrFeedChanged) {
		t.Fatalf("empty push over non-empty copy err = %v, want ErrFeedChanged", err)
	}
	if pg, err := arch.ArchiveMessages(ctx, "d1", "claude:raced", 0, 10); err != nil || len(pg.Messages) != 2 {
		t.Fatalf("copy overwritten despite empty-push guard: %+v, %v", pg, err)
	}

	delete(failSrc.fail, "claude:raced")
	desk.Round(ctx)
	if meta, ok, err := arch.Store.lookupMeta(ctx, "d1", "claude:raced"); err != nil || !ok || !meta.Gone {
		t.Fatalf("expected raced session preserved as gone=1: meta=%+v ok=%v err=%v", meta, ok, err)
	}
	if pg, err := arch.ArchiveMessages(ctx, "d1", "claude:raced", 0, 10); err != nil || len(pg.Messages) != 2 {
		t.Fatalf("gone copy lost messages: %+v, %v", pg, err)
	}

	desk.src.put("claude:empty", "Empty session", 3000)
	desk.Round(ctx)
	if !arch.hasCopy("d1", "claude:empty") {
		t.Fatal("legitimately empty session failed to push")
	}
}

func TestPushArchiveMirrorOneSkipsActivePushDraft(t *testing.T) {
	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.archive("a1", "archive")

	desk.src.putText("codex:multi", "Multi-page", 2000, "p0", "p1")
	desk.SyncLocal(ctx)
	deskEpoch, _ := desk.Store.Epoch()
	caller := Peer{ID: "d1", Name: "desk", Protocol: 1}
	pg, _ := desk.LocalChanges(ctx, 0, MaxPage)
	if _, err := arch.AcceptPushSessions(ctx, caller, pushSessionsRequest{Epoch: deskEpoch, After: 0, Changes: pg.Changes}); err != nil {
		t.Fatal(err)
	}

	lvl := 2
	r0, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "codex:multi", Page: 0, Epoch: deskEpoch, Rev: 1, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "p0"}}, More: true,
	})
	if err != nil || r0.Done || r0.Gen <= 0 {
		t.Fatalf("stage page 0 = %+v, %v", r0, err)
	}
	fetchAttempts := 0
	arch.Fetch = func(context.Context, Peer, string, any) error {
		fetchAttempts++
		return errors.New("unreachable old callback addr")
	}
	arch.mirror(ctx)
	if fetchAttempts != 0 {
		t.Fatalf("mirrorOne dialed origin while push draft was active (%d fetches)", fetchAttempts)
	}

	if r1, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "codex:multi", Page: 1, Gen: r0.Gen, Epoch: deskEpoch, Rev: 1, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 2, Seq: 2, Role: "assistant", Kind: "text", Text: "p1"}}, More: false,
	}); err != nil || !r1.Done {
		t.Fatalf("page 1 after mirror = %+v, %v", r1, err)
	}
	if got, err := arch.ArchiveMessages(ctx, "d1", "codex:multi", 0, 10); err != nil || len(got.Messages) != 2 || got.Messages[0].Text != "p0" || got.Messages[1].Text != "p1" {
		t.Fatalf("committed multi-page copy = %+v, %v", got, err)
	}
}

func TestPushArchiveEmptyContinuationPageAborts(t *testing.T) {
	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	desk.src.putText("claude:trunc", "Will truncate", 1000, "m1", "m2")
	desk.Round(ctx)

	desk.src.addText("claude:trunc", "m3")
	desk.SyncLocal(ctx)
	feedEpoch, _ := desk.Store.FeedEpoch()
	caller := Peer{ID: "d1", Name: "desk", Protocol: 1}
	pg, _ := desk.LocalChanges(ctx, 1, MaxPage)
	if _, err := arch.AcceptPushSessions(ctx, caller, pushSessionsRequest{Epoch: feedEpoch, After: 1, Changes: pg.Changes}); err != nil {
		t.Fatal(err)
	}

	lvl := 2
	r0, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:trunc", Page: 0, Epoch: feedEpoch, Rev: 2, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "partial only"}}, More: true,
	})
	if err != nil || r0.Done || r0.Gen <= 0 {
		t.Fatalf("stage page 0 = %+v, %v", r0, err)
	}
	if _, err = arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:trunc", Page: 1, Gen: r0.Gen, Epoch: feedEpoch, Rev: 2, Format: 1, StructureLevel: &lvl,
		Messages: []Message{}, More: false,
	}); !errors.Is(err, ErrFeedChanged) {
		t.Fatalf("empty continuation page err = %v, want ErrFeedChanged", err)
	}
	if staged := arch.queryInt(`SELECT COUNT(*) FROM message_chunks WHERE node='d1' AND key='claude:trunc' AND gen=?`, r0.Gen); staged != 0 {
		t.Fatalf("aborted empty continuation left %d staged rows", staged)
	}
	if got, err := arch.ArchiveMessages(ctx, "d1", "claude:trunc", 0, 10); err != nil || len(got.Messages) != 2 || got.Messages[0].Text != "m1" || got.Messages[1].Text != "m2" {
		t.Fatalf("committed copy corrupted by empty continuation page: %+v, %v", got, err)
	}
}
