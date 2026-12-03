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
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/link"
)

type logCollector struct {
	mu   sync.Mutex
	msgs []string
}

func (c *logCollector) Enabled(context.Context, slog.Level) bool { return true }
func (c *logCollector) WithAttrs([]slog.Attr) slog.Handler       { return c }
func (c *logCollector) WithGroup(string) slog.Handler            { return c }
func (c *logCollector) Handle(_ context.Context, r slog.Record) error {
	c.mu.Lock()
	c.msgs = append(c.msgs, r.Level.String()+": "+r.Message)
	c.mu.Unlock()
	return nil
}

func (c *logCollector) warns() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, m := range c.msgs {
		if strings.HasPrefix(m, "WARN:") || strings.HasPrefix(m, "ERROR:") {
			out = append(out, m)
		}
	}
	return out
}

// setOneWayArchive configures arch as an archive node that CANNOT dial desk or
// laptop (simulating a one-way firewall where arch only receives inbound calls,
// so peers have Addr == "" on arch and any outbound Fetch from arch fails).
func setOneWayArchive(net *network, arch *machine) {
	arch.Archive = true
	arch.Self.Archive = true
	arch.Peers = func() []Peer {
		var out []Peer
		for id, m := range net.machines {
			if id != arch.Self.ID {
				out = append(out, Peer{ID: id, Name: m.Self.Name, Online: m.online, Addr: "", Protocol: m.protocol, Archive: m.Archive})
			}
		}
		return out
	}
	arch.Fetch = func(context.Context, Peer, string, any) error {
		return errors.New("one-way firewall blocks outbound dial from archive")
	}
}

func TestPushArchiveOneWayFullLifecycle(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")
	arch := net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	// Laptop cannot dial desk directly either; both talk outbound to archive only.
	laptop.Peers = func() []Peer {
		return []Peer{{ID: "a1", Name: "archive", Online: arch.online, Addr: "a1", Protocol: 1, Archive: true}}
	}
	desk.Peers = func() []Peer {
		return []Peer{{ID: "a1", Name: "archive", Online: arch.online, Addr: "a1", Protocol: 1, Archive: true}}
	}

	// Build a multi-page structured session (spans 3 PageBudget pages: 12 * ~200 KiB > 2 MiB)
	// plus a regular session that will later undergo 30-day origin deletion.
	chunk := strings.Repeat("m", MaxText-10)
	multiTexts := make([]string, 0, 13)
	for i := 1; i <= 12; i++ {
		multiTexts = append(multiTexts, chunk+"-p"+strconv.Itoa(i))
	}
	multiTexts = append(multiTexts, "tail structured answer")
	desk.src.put("codex:multi", "Multi-page structured work", 4000, multiTexts...)
	sMulti := desk.src.sessions["codex:multi"]
	sMulti.Structure = 2
	sMulti.Files = []string{"/home/alice/proj/main.go"}
	desk.src.sessions["codex:multi"] = sMulti
	for i := range desk.src.messages["codex:multi"] {
		m := &desk.src.messages["codex:multi"][i]
		m.Role = "assistant"
		m.Kind = "text"
		m.Structure = 2
	}
	lastMsg := &desk.src.messages["codex:multi"][len(desk.src.messages["codex:multi"])-1]
	lastMsg.Thinking = "verify push streaming"
	lastMsg.Calls = []Call{{
		Call:   "c1",
		Tool:   "Bash",
		Input:  "go test ./...",
		Output: "PASS: push_output_needle_771",
		Files:  []File{{Path: "/home/alice/proj/main.go", Op: "change"}},
	}}

	desk.src.put("claude:old30", "Soon expired 30-day session", 3000, "remembered thirty day content")
	sOld := desk.src.sessions["claude:old30"]
	sOld.Structure = 2
	desk.src.sessions["claude:old30"] = sOld
	desk.src.messages["claude:old30"][0].Role = "assistant"
	desk.src.messages["claude:old30"][0].Kind = "text"
	desk.src.messages["claude:old30"][0].Structure = 2

	desk.src.put("claude:kept", "Survives epoch rebuild", 2000, "e1 kept body")
	sKept := desk.src.sessions["claude:kept"]
	sKept.Structure = 2
	desk.src.sessions["claude:kept"] = sKept
	desk.src.messages["claude:kept"][0].Role = "assistant"
	desk.src.messages["claude:kept"][0].Kind = "text"
	desk.src.messages["claude:kept"][0].Structure = 2

	e1, err := desk.Store.Epoch()
	if err != nil {
		t.Fatal(err)
	}

	// Track multi-page push requests.
	var pushMsgPages int
	origBefore := net.before
	net.before = func(path string) {
		if path == "POST /v1/archive/push/messages" {
			pushMsgPages++
		}
		if origBefore != nil {
			origBefore(path)
		}
	}

	// Only desk runs Round; arch never dials desk!
	desk.Round(ctx)
	if pushMsgPages < 4 {
		t.Fatalf("expected multi-page push (>=4 POSTs across multi+old30+kept), got %d", pushMsgPages)
	}

	// Archive has desk's feed synced (not "not read yet") and complete structured copy.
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
	cp, ok, err := arch.Store.Cached(ctx, "d1", "codex:multi")
	if err != nil || !ok || !cp.Complete || cp.Format != 1 || cp.StructureLevel == nil || *cp.StructureLevel != 2 || cp.Epoch != e1 {
		t.Fatalf("archive cached multi-page copy = %+v ok=%v err=%v", cp, ok, err)
	}

	// calls[].output search on archive finds the needle in the last pushed page.
	archSr, err := arch.ArchiveSearch(ctx, "d1", SearchQuery{Terms: []string{"push_output_needle_771"}, Tool: "Bash", Limit: 50}, false)
	if err != nil || archSr.Partial || len(archSr.Hits) != 1 || archSr.Hits[0].Key != "codex:multi" || archSr.Hits[0].Call == nil || *archSr.Hits[0].Call != 0 {
		t.Fatalf("ArchiveSearch call output after push = %+v, %v", archSr, err)
	}

	// Idle round on desk makes ZERO write POSTs (only lightweight GET push/state).
	net.requests = nil
	desk.Round(ctx)
	for _, req := range net.requests {
		if strings.HasPrefix(req, "POST /v1/archive/push/") {
			t.Fatalf("idle round sent redundant push POST: %v", net.requests)
		}
	}

	// 30-day origin deletion: remove claude:old30 on desk, push to archive.
	net.now = net.now.Add(time.Minute)
	desk.src.remove("claude:old30")
	desk.Round(ctx)
	oldMeta, oldOK, err := arch.Store.lookupMeta(ctx, "d1", "claude:old30")
	if err != nil || !oldOK || !oldMeta.Gone {
		t.Fatalf("archive did not preserve 30-day deleted session as gone: meta=%+v ok=%v err=%v", oldMeta, oldOK, err)
	}
	// Desk also pulled its own gone session into archived_self in the same Round.
	selfMeta, selfOK, err := desk.Store.lookupMeta(ctx, "d1", "claude:old30")
	if err != nil || !selfOK || !selfMeta.Gone {
		t.Fatalf("desk did not retain own gone session in archived_self: meta=%+v ok=%v err=%v", selfMeta, selfOK, err)
	}

	// Origin epoch rebuild: desk loses sessions.db (new epoch E2), drops codex:multi,
	// updates claude:kept, and adds claude:newE2.
	net.now = net.now.Add(2 * time.Minute)
	desk.Store.Close()
	if err := os.Remove(filepath.Join(desk.dir, "sessions.db")); err != nil {
		t.Fatal(err)
	}
	desk.open("d1", "desk")
	desk.Peers = func() []Peer {
		return []Peer{{ID: "a1", Name: "archive", Online: arch.online, Addr: "a1", Protocol: 1, Archive: true}}
	}
	desk.src.remove("codex:multi")
	desk.src.put("claude:kept", "E2 kept updated", 6000, "e2 updated kept body")
	desk.src.messages["claude:kept"][0].Role = "assistant"
	desk.src.messages["claude:kept"][0].Kind = "text"
	desk.src.messages["claude:kept"][0].Structure = 2
	sk := desk.src.sessions["claude:kept"]
	sk.Structure = 2
	desk.src.sessions["claude:kept"] = sk

	desk.src.put("claude:newE2", "E2 brand new", 7000, "e2 brand new text")
	desk.src.messages["claude:newE2"][0].Role = "assistant"
	desk.src.messages["claude:newE2"][0].Kind = "text"
	desk.src.messages["claude:newE2"][0].Structure = 2
	sn := desk.src.sessions["claude:newE2"]
	sn.Structure = 2
	desk.src.sessions["claude:newE2"] = sn

	e2, err := desk.Store.Epoch()
	if err != nil || e2 == e1 {
		t.Fatalf("expected new epoch: e1=%q e2=%q err=%v", e1, e2, err)
	}
	desk.Round(ctx)

	// Archive must now hold E2 for kept/newE2 AND preserve E1 gone copies for codex:multi & claude:old30!
	multiMeta, multiOK, err := arch.Store.lookupMeta(ctx, "d1", "codex:multi")
	if err != nil || !multiOK || !multiMeta.Gone || multiMeta.Epoch != e1 {
		t.Fatalf("codex:multi after E2 rebuild = %+v ok=%v err=%v, want Gone in E1", multiMeta, multiOK, err)
	}
	keptCopy, ok, err := arch.Store.Cached(ctx, "d1", "claude:kept")
	if err != nil || !ok || keptCopy.Epoch != e2 {
		t.Fatalf("claude:kept copy after E2 push = %+v ok=%v err=%v, want epoch=%q", keptCopy, ok, err, e2)
	}

	// Shut desk down completely; laptop connects only to archive, reads and searches desk!
	desk.online = false
	laptop.Round(ctx)

	// Laptop reads E2 live session from archive.
	texts, r, err := laptop.readAll("desk", "claude:newE2", 10)
	if err != nil || r.From != "archive" || r.Stale || !slices.Equal(texts, []string{"e2 brand new text"}) {
		t.Fatalf("laptop read newE2 via archive: texts=%v from=%q stale=%v err=%v", texts, r.From, r.Stale, err)
	}
	// Laptop reads E1 gone multi-page session (page 1 fetches from archive; all 13 messages intact!).
	rFirst, err := laptop.Read(ctx, "desk", "codex:multi", 0, 20)
	if err != nil || rFirst.From != "archive" || rFirst.Stale || len(rFirst.Messages) == 0 || rFirst.Next == 0 {
		t.Fatalf("laptop first page of gone multi-page session via archive: from=%q stale=%v msgs=%d next=%d err=%v",
			rFirst.From, rFirst.Stale, len(rFirst.Messages), rFirst.Next, err)
	}
	texts, r, err = laptop.readAll("desk", "codex:multi", 20)
	if err != nil || r.Stale || len(texts) != 13 || texts[12] != "tail structured answer" {
		t.Fatalf("laptop readAll gone multi-page session via archive: len=%d stale=%v err=%v", len(texts), r.Stale, err)
	}
	// Laptop searches desk via archive (including calls[].output in gone multi-page session).
	lsr, err := laptop.Search(ctx, SearchQuery{Node: "desk", Terms: []string{"push_output_needle_771"}, Tool: "Bash", Limit: 50})
	if err != nil || len(lsr.Nodes) != 1 || lsr.Nodes[0].Searched != "archive" || lsr.Nodes[0].Partial || len(lsr.Hits) != 1 || lsr.Hits[0].Key != "codex:multi" {
		t.Fatalf("laptop search gone call output via archive = %+v, %v", lsr, err)
	}
	lsr2, err := laptop.Search(ctx, SearchQuery{Node: "desk", Terms: []string{"e2 brand new"}, Limit: 50})
	if err != nil || len(lsr2.Nodes) != 1 || lsr2.Nodes[0].Searched != "archive" || lsr2.Nodes[0].Partial || len(lsr2.Hits) != 1 || lsr2.Hits[0].Key != "claude:newE2" {
		t.Fatalf("laptop search E2 via archive = %+v, %v", lsr2, err)
	}
}

func TestPushArchiveEmptyOriginIdleRounds(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	// Desk has 0 local sessions. Round 1 pushes once to establish synced_at.
	net.requests = nil
	desk.Round(ctx)
	feed, err := arch.Store.Feed(ctx, "d1")
	if err != nil || feed.SyncedAt.IsZero() || feed.Epoch == "" || feed.Name != "desk" {
		t.Fatalf("archive feed for 0-session origin = %+v, %v, want non-zero SyncedAt", feed, err)
	}
	if !slices.Contains(net.requests, "POST /v1/archive/push/sessions") {
		t.Fatalf("first round for 0-session origin did not POST feed: %v", net.requests)
	}

	// Round 2: idle 0-session origin must send 1 GET push/state and 0 POSTs.
	net.requests = nil
	desk.Round(ctx)
	for _, req := range net.requests {
		if strings.HasPrefix(req, "POST /v1/archive/push/") {
			t.Fatalf("idle 0-session round sent redundant POST: %v", net.requests)
		}
	}
}

func TestPushArchiveCallerIdentityAndNamespaceIsolation(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")
	arch := net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	// Non-archive node returns 404 on all three push routes.
	lightMux := http.NewServeMux()
	laptop.PeerRoutes(lightMux)
	for _, tc := range []struct{ method, path string }{
		{"GET", "/v1/archive/push/state"},
		{"POST", "/v1/archive/push/sessions"},
		{"POST", "/v1/archive/push/messages"},
	} {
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

	// Unknown caller key -> 409 Conflict ("say hello first").
	unknownPub, _, _ := ed25519.GenerateKey(nil)
	for _, tc := range []struct{ method, path string }{
		{"GET", "/v1/archive/push/state"},
		{"POST", "/v1/archive/push/sessions"},
		{"POST", "/v1/archive/push/messages"},
	} {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader("{}"))
		req = req.WithContext(link.WithPeerKey(req.Context(), unknownPub))
		archMux.ServeHTTP(w, req)
		if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "say hello first") {
			t.Fatalf("unknown key %s %s = %d %q, want 409 say hello first", tc.method, tc.path, w.Code, w.Body.String())
		}
	}

	// Missing PeerKey in context -> 409 Conflict.
	w := httptest.NewRecorder()
	archMux.ServeHTTP(w, httptest.NewRequest("GET", "/v1/archive/push/state", nil))
	if w.Code != http.StatusConflict {
		t.Fatalf("missing PeerKey = %d, want 409", w.Code)
	}

	// PeerByKey returning self ID -> 403 Forbidden.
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

	// Namespace isolation: desk pushes claude:shared, then laptop tries to push
	// claude:shared while passing ?node=d1 in the query string!
	desk.src.put("claude:shared", "Desk original", 2000, "desk private message")
	desk.src.messages["claude:shared"][0].Kind = "text"
	desk.Round(ctx)

	laptopEpoch, _ := laptop.Store.Epoch()
	body, _ := json.Marshal(pushSessionsRequest{
		Epoch: laptopEpoch,
		After: 0,
		Changes: []Change{{
			Rev: 1,
			Session: Session{
				Key: "claude:shared", Agent: "claude", Title: "Laptop spoof attempt",
				UpdatedAt: 9000, CreatedAt: 8000, Messages: 1,
			},
		}},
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
		Key:            "claude:shared",
		Page:           0,
		Epoch:          laptopEpoch,
		Rev:            1,
		Format:         1,
		StructureLevel: &lvl,
		Messages:       []Message{{ID: 1, Seq: 1, Role: "assistant", Kind: "text", Text: "laptop spoof body"}},
	})
	w = httptest.NewRecorder()
	req = httptest.NewRequest("POST", "/v1/archive/push/messages?node=d1", bytes.NewReader(mBody))
	req = req.WithContext(link.WithPeerKey(req.Context(), laptop.pub))
	archMux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("laptop push messages = %d %s", w.Code, w.Body.String())
	}

	// Desk's namespace MUST be completely untouched; laptop's push went into l1 only.
	deskSess, _, ok, err := arch.Store.Lookup(ctx, "d1", "claude:shared")
	if err != nil || !ok || deskSess.Title != "Desk original" {
		t.Fatalf("desk session overwritten by laptop: %+v ok=%v err=%v", deskSess, ok, err)
	}
	deskPg, err := arch.ArchiveMessages(ctx, "d1", "claude:shared", 0, 10)
	if err != nil || len(deskPg.Messages) != 1 || deskPg.Messages[0].Text != "desk private message" {
		t.Fatalf("desk messages overwritten by laptop: %+v, %v", deskPg, err)
	}
	lapSess, _, ok, err := arch.Store.Lookup(ctx, "l1", "claude:shared")
	if err != nil || !ok || lapSess.Title != "Laptop spoof attempt" {
		t.Fatalf("laptop session not stored under l1: %+v ok=%v err=%v", lapSess, ok, err)
	}
}

func TestPushArchiveLegacyTextOnlyNoLoop(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	// Multi-page legacy text-only session (Kind == "", Format == 0, Structure == 0; 8 * ~200 KiB > PageBudget).
	chunk := strings.Repeat("t", MaxText-10)
	legacyTexts := make([]string, 8)
	for i := range legacyTexts {
		legacyTexts[i] = chunk + "-" + strconv.Itoa(i+1)
	}
	desk.src.put("claude:legacy", "Legacy text only", 2000, legacyTexts...)

	// Round 1: pushed once.
	net.requests = nil
	desk.Round(ctx)
	var firstPosts int
	for _, r := range net.requests {
		if r == "POST /v1/archive/push/messages" {
			firstPosts++
		}
	}
	if firstPosts < 2 {
		t.Fatalf("expected multi-page first push of legacy session, got %d POSTs", firstPosts)
	}
	cp, ok, err := arch.Store.Cached(ctx, "d1", "claude:legacy")
	if err != nil || !ok || cp.Format != 0 {
		t.Fatalf("cached legacy copy = %+v ok=%v err=%v, want Format=0", cp, ok, err)
	}

	// Round 2: must NOT re-push legacy session!
	net.requests = nil
	desk.Round(ctx)
	for _, r := range net.requests {
		if r == "POST /v1/archive/push/messages" {
			t.Fatalf("legacy text-only session re-pushed on round 2: %v", net.requests)
		}
	}

	// Simulate archive restart (in-memory probed map cleared, SQLite retained).
	arch.mu.Lock()
	arch.probed = nil
	arch.mu.Unlock()

	// Round 3: page 0 is probed once and short-circuits (done: true) without sending page 1+!
	net.requests = nil
	desk.Round(ctx)
	var probePosts int
	for _, r := range net.requests {
		if r == "POST /v1/archive/push/messages" {
			probePosts++
		}
	}
	if probePosts != 1 {
		t.Fatalf("after archive restart, legacy probe sent %d POSTs, want exactly 1 (page 0 short-circuit)", probePosts)
	}

	// Round 4: probed again, so 0 message POSTs!
	net.requests = nil
	desk.Round(ctx)
	for _, r := range net.requests {
		if r == "POST /v1/archive/push/messages" {
			t.Fatalf("legacy session re-pushed on round 4 after restart probe: %v", net.requests)
		}
	}

	// Also test a session pushed with StructureLevel == nil (unknown structure):
	// pushed once via AcceptPushMessages -> must NOT be re-requested on PushState!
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
	rep, err := arch.AcceptPushMessages(ctx, deskCaller, pushMessagesRequest{
		Key: "claude:nilstruct", Page: 0, Epoch: deskEpoch, Rev: rev,
		Format: 1, StructureLevel: nil,
		Messages: []Message{{ID: 1, Seq: 1, Role: "assistant", Kind: "text", Text: "plain text"}},
	})
	if err != nil || !rep.Done {
		t.Fatalf("AcceptPushMessages(nil level) = %+v, %v", rep, err)
	}
	st, err := arch.PushState(ctx, deskCaller)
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
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")
	arch := net.machine("a1", "archive")
	setOneWayArchive(net, arch)
	desk.Peers = func() []Peer {
		return []Peer{{ID: "a1", Name: "archive", Online: arch.online, Addr: "a1", Protocol: 1, Archive: true}}
	}

	desk.src.put("claude:secret", "Top secret", 3000, "secret password text")
	desk.src.messages["claude:secret"][0].Kind = "text"
	desk.src.put("claude:keep", "Public work", 2000, "public work text")
	desk.src.messages["claude:keep"][0].Kind = "text"

	// Desk pushes both sessions to archive; laptop pulls via archive.
	desk.Round(ctx)
	laptop.Round(ctx)

	// Desk goes offline; while offline, desk's source still has claude:secret (and even modifies it!).
	desk.online = false
	desk.src.add("claude:secret", "offline edit on secret")
	desk.src.messages["claude:secret"][1].Kind = "text"

	// Laptop runs h8c forget desk/claude:secret -> purges on laptop and archive.
	fres, err := laptop.Forget(ctx, "desk", "claude:secret")
	if err != nil {
		t.Fatalf("laptop Forget: %v", err)
	}
	if !slices.Contains(fres.Pending, "desk") {
		t.Fatalf("expected desk pending while offline, got %+v", fres)
	}
	if _, _, _, ok, _ := arch.Store.LookupAny(ctx, "d1", "claude:secret"); ok {
		t.Fatal("archive still has forgotten session")
	}

	// Laptop now goes offline permanently BEFORE desk comes back!
	laptop.online = false

	// Desk comes back online behind one-way firewall (can only talk to archive).
	desk.online = true
	desk.Round(ctx)

	// After Round (PushArchive + PullArchive), claude:secret MUST be purged on BOTH desk and archive!
	if purged, err := desk.Store.IsPurged(ctx, "d1", "claude:secret"); err != nil || !purged {
		t.Fatalf("desk did not mark forgotten session purged: purged=%v err=%v", purged, err)
	}
	if _, _, _, ok, _ := desk.Store.LookupAny(ctx, "d1", "claude:secret"); ok {
		t.Fatal("desk still lists forgotten session after PullArchive")
	}
	if _, _, _, ok, _ := arch.Store.LookupAny(ctx, "d1", "claude:secret"); ok {
		t.Fatal("archive resurrected forgotten session during PushArchive")
	}

	// Subsequent SyncLocal + Round on desk must NOT re-import or re-push claude:secret,
	// even though desk.src still contains it!
	desk.SyncLocal(ctx)
	desk.Round(ctx)
	if _, _, _, ok, _ := desk.Store.LookupAny(ctx, "d1", "claude:secret"); ok {
		t.Fatal("SetLocal resurrected forgotten session on desk")
	}
	if _, _, _, ok, _ := arch.Store.LookupAny(ctx, "d1", "claude:secret"); ok {
		t.Fatal("PushArchive resurrected forgotten session on archive")
	}

	// Convergence check: one more Round should be completely idle (zero push POSTs).
	net.requests = nil
	desk.Round(ctx)
	for _, r := range net.requests {
		if strings.HasPrefix(r, "POST /v1/archive/push/") {
			t.Fatalf("forget convergence loop did not settle: %v", net.requests)
		}
	}

	// Unrelated claude:keep remains intact and readable.
	if _, _, _, ok, _ := arch.Store.LookupAny(ctx, "d1", "claude:keep"); !ok {
		t.Fatal("unrelated session claude:keep disappeared from archive")
	}
}

func TestPushArchiveRollingUpgrade404Fallback(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	logs := &logCollector{}
	desk.Log = slog.New(logs)
	desk.src.put("claude:a", "Session A", 2000, "hello")

	// Simulate an older --archive peer that does not serve /v1/archive/push/* (returns 404).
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

func TestPushArchivePacingBatchCapBudgetAndFaultIsolation(t *testing.T) {
	origBatch, origPerRound, origBudget := maxPushBatch, maxPushPerRound, pushRoundBudget
	t.Cleanup(func() {
		maxPushBatch, maxPushPerRound, pushRoundBudget = origBatch, origPerRound, origBudget
	})
	maxPushBatch = 5
	maxPushPerRound = 3
	pushRoundBudget = 20 * time.Second

	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	// 7 sessions ordered by UpdatedAt 1000..7000.
	for i := 1; i <= 7; i++ {
		key := "claude:s" + strconv.Itoa(i)
		desk.src.put(key, "Session "+strconv.Itoa(i), int64(i*1000), "body "+strconv.Itoa(i))
		desk.src.messages[key][0].Kind = "text"
	}

	// Round 1: pushes the 3 NEWEST sessions (s7, s6, s5) and sets PushMore=true.
	desk.Round(ctx)
	if !desk.PushMore() {
		t.Fatal("round 1: PushMore = false, want true")
	}
	for i := 1; i <= 7; i++ {
		key := "claude:s" + strconv.Itoa(i)
		_, ok, _ := arch.Store.Cached(ctx, "d1", key)
		want := i >= 5
		if ok != want {
			t.Fatalf("round 1: cached(%s) = %v, want %v", key, ok, want)
		}
	}

	// Round 2: pushes next 3 (s4, s3, s2), still PushMore=true.
	desk.Round(ctx)
	if !desk.PushMore() {
		t.Fatal("round 2: PushMore = false, want true")
	}
	for i := 1; i <= 7; i++ {
		key := "claude:s" + strconv.Itoa(i)
		_, ok, _ := arch.Store.Cached(ctx, "d1", key)
		want := i >= 2
		if ok != want {
			t.Fatalf("round 2: cached(%s) = %v, want %v", key, ok, want)
		}
	}

	// Round 3: pushes remaining s1 and clears PushMore=false!
	desk.Round(ctx)
	if desk.PushMore() {
		t.Fatal("round 3: PushMore = true, want false")
	}
	if _, ok, _ := arch.Store.Cached(ctx, "d1", "claude:s1"); !ok {
		t.Fatal("round 3: claude:s1 was not pushed")
	}

	// Time budget test: add 2 more sessions and advance fake clock past pushRoundBudget
	// after the first push POST so the second session defers with PushMore=true.
	desk.src.put("claude:t1", "Timed 1", 9000, "t1")
	desk.src.messages["claude:t1"][0].Kind = "text"
	desk.src.put("claude:t2", "Timed 2", 8000, "t2")
	desk.src.messages["claude:t2"][0].Kind = "text"
	advanced := false
	net.before = func(path string) {
		if path == "POST /v1/archive/push/messages" && !advanced {
			advanced = true
			net.now = net.now.Add(pushRoundBudget)
		}
	}
	desk.Round(ctx)
	net.before = nil
	if !desk.PushMore() {
		t.Fatal("budget stop: PushMore = false, want true")
	}
	_, okT1, _ := arch.Store.Cached(ctx, "d1", "claude:t1")
	_, okT2, _ := arch.Store.Cached(ctx, "d1", "claude:t2")
	if !okT1 || okT2 {
		t.Fatalf("budget stop: cached t1=%v t2=%v, want true/false", okT1, okT2)
	}
	desk.Round(ctx)
	if desk.PushMore() {
		t.Fatal("after finishing t2: PushMore = true, want false")
	}
	if _, ok, _ := arch.Store.Cached(ctx, "d1", "claude:t2"); !ok {
		t.Fatal("t2 not pushed on continuation round")
	}

	// Fault isolation + no busy-loop when 0 sessions succeed:
	// make source fail for one session while succeeding for another, then leave only failing.
	desk.src.put("claude:good", "Good", 11000, "good")
	desk.src.messages["claude:good"][0].Kind = "text"
	desk.src.put("claude:broken", "Broken", 12000, "broken")
	desk.src.messages["claude:broken"][0].Kind = "text"
	desk.Source = &failKeySource{Source: desk.src, failKey: "claude:broken"}
	desk.Round(ctx)
	if _, ok, _ := arch.Store.Cached(ctx, "d1", "claude:good"); !ok {
		t.Fatal("broken sibling blocked claude:good from pushing")
	}
	if _, ok, _ := arch.Store.Cached(ctx, "d1", "claude:broken"); ok {
		t.Fatal("broken session unexpectedly cached")
	}
	// Next round only claude:broken remains (0 pushed) -> PushMore must stay false!
	desk.Round(ctx)
	if desk.PushMore() {
		t.Fatal("PushMore = true when 0 sessions succeeded (risk of busy loop)")
	}
}

type failKeySource struct {
	Source
	failKey string
}

func (f *failKeySource) Messages(ctx context.Context, key string, after int64, limit, budget int) ([]Message, bool, error) {
	if key == f.failKey {
		return nil, false, errors.New("corrupted local session file")
	}
	return f.Source.Messages(ctx, key, after, limit, budget)
}

func TestPushArchiveConflictsDraftTTLAndCursorReset(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	desk.src.put("claude:a", "Session A", 1000, "m1", "m2")
	desk.src.messages["claude:a"][0].Kind = "text"
	desk.src.messages["claude:a"][1].Kind = "text"
	desk.src.put("claude:b", "Session B", 2000, "b1", "b2")
	desk.src.messages["claude:b"][0].Kind = "text"
	desk.src.messages["claude:b"][1].Kind = "text"
	desk.SyncLocal(ctx)
	deskEpoch, _ := desk.Store.Epoch()
	caller := Peer{ID: "d1", Name: "desk", Protocol: 1}

	// Cursor reset: archive pulls ahead to rev 2; origin tries pushing from after=0 -> reset:true, cursor:2!
	if err := arch.Pull(ctx, Peer{ID: "d1", Name: "desk", Online: true, Addr: "d1", Protocol: 1}); err != nil {
		t.Fatal(err)
	}
	pg, _ := desk.LocalChanges(ctx, 0, MaxPage)
	rep, err := arch.AcceptPushSessions(ctx, caller, pushSessionsRequest{Epoch: deskEpoch, After: 0, Changes: pg.Changes})
	if err != nil || !rep.Reset || rep.Cursor != 2 || rep.Epoch != deskEpoch {
		t.Fatalf("stale after cursor = %+v, %v, want Reset=true Cursor=2", rep, err)
	}

	// Multi-page conflict: stage page 0 of claude:a, then mirror/fetchCopy commits claude:a
	// before page 1 arrives -> page 1 must fail with ErrFeedChanged without corrupting copy!
	lvl := 2
	m0, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:a", Page: 0, Epoch: deskEpoch, Rev: 1, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "staged p0"}},
		More:     true,
	})
	if err != nil || m0.Done || m0.Gen <= 0 {
		t.Fatalf("stage page 0 = %+v, %v", m0, err)
	}
	// Concurrent mirror commits real copy from desk!
	if _, err := arch.fetchCopy(ctx, Peer{ID: "d1", Name: "desk", Online: true, Addr: "d1", Protocol: 1}, "claude:a"); err != nil {
		t.Fatal(err)
	}
	// Stale page 1 must be rejected with ErrFeedChanged.
	_, err = arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:a", Page: 1, Gen: m0.Gen, Epoch: deskEpoch, Rev: 1, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 2, Seq: 2, Role: "assistant", Kind: "text", Text: "stale p1"}},
		More:     false,
	})
	if !errors.Is(err, ErrFeedChanged) {
		t.Fatalf("page 1 after concurrent mirror err = %v, want ErrFeedChanged", err)
	}
	// Verify committed copy is intact (not overwritten or dropped!).
	gotPg, err := arch.ArchiveMessages(ctx, "d1", "claude:a", 0, 10)
	if err != nil || len(gotPg.Messages) != 2 || gotPg.Messages[0].Text != "m1" || gotPg.Messages[1].Text != "m2" {
		t.Fatalf("committed copy corrupted after rejected stale page 1: %+v, %v", gotPg, err)
	}

	// Draft TTL expiry: stage page 0 of claude:b, advance clock past pushDraftTTL, page 1 rejected!
	b0, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:b", Page: 0, Epoch: deskEpoch, Rev: 2, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "b1"}},
		More:     true,
	})
	if err != nil || b0.Done {
		t.Fatalf("stage b page 0 = %+v, %v", b0, err)
	}
	net.now = net.now.Add(pushDraftTTL + time.Minute)
	_, err = arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:b", Page: 1, Gen: b0.Gen, Epoch: deskEpoch, Rev: 2, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 2, Seq: 2, Role: "assistant", Kind: "text", Text: "b2"}},
		More:     false,
	})
	if !errors.Is(err, ErrFeedChanged) {
		t.Fatalf("expired draft page 1 err = %v, want ErrFeedChanged", err)
	}
}
