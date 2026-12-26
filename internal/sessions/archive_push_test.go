package sessions

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"io"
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

	// Draft TTL expiry: stage page 0 of claude:b and claude:c, advance clock past
	// pushDraftTTL -> expired drafts are rejected and their uncommitted SQLite
	// staged message rows are deleted while committed copies remain intact.
	b0, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:b", Page: 0, Epoch: deskEpoch, Rev: 2, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "b1"}},
		More:     true,
	})
	if err != nil || b0.Done {
		t.Fatalf("stage b page 0 = %+v, %v", b0, err)
	}
	desk.src.put("claude:c", "Session C", 3000, "c1", "c2")
	desk.src.messages["claude:c"][0].Kind = "text"
	desk.src.messages["claude:c"][1].Kind = "text"
	desk.SyncLocal(ctx)
	if err := arch.Pull(ctx, Peer{ID: "d1", Name: "desk", Online: true, Addr: "d1", Protocol: 1}); err != nil {
		t.Fatal(err)
	}
	c0, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:c", Page: 0, Epoch: deskEpoch, Rev: 3, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "c1"}},
		More:     true,
	})
	if err != nil || c0.Done {
		t.Fatalf("stage c page 0 = %+v, %v", c0, err)
	}
	countStaged := func(key string, gen int64) int {
		var n int
		if err := arch.Store.db.QueryRow(`SELECT COALESCE(SUM(msg_count), 0) FROM message_chunks WHERE node='d1' AND key=? AND gen=?`, key, gen).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if countStaged("claude:b", b0.Gen) != 1 || countStaged("claude:c", c0.Gen) != 1 {
		t.Fatalf("expected staged rows before expiry: b=%d c=%d", countStaged("claude:b", b0.Gen), countStaged("claude:c", c0.Gen))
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
	if countStaged("claude:b", b0.Gen) != 0 || countStaged("claude:c", c0.Gen) != 0 {
		t.Fatalf("expired draft staged SQLite rows not cleaned up: b=%d c=%d", countStaged("claude:b", b0.Gen), countStaged("claude:c", c0.Gen))
	}
	// Committed copy of claude:a must remain intact after expired draft sweep.
	gotPg, err = arch.ArchiveMessages(ctx, "d1", "claude:a", 0, 10)
	if err != nil || len(gotPg.Messages) != 2 {
		t.Fatalf("committed copy claude:a harmed by draft cleanup: %+v, %v", gotPg, err)
	}
}

type failSetSource struct {
	Source
	fail map[string]error
}

func (f *failSetSource) Messages(ctx context.Context, key string, after int64, limit, budget int) ([]Message, bool, error) {
	if err, ok := f.fail[key]; ok {
		return nil, false, err
	}
	return f.Source.Messages(ctx, key, after, limit, budget)
}

// Regression 1: Source cleanup racing between feed push and transcript push
// must not overwrite archive's existing non-empty copy with 0 messages, both
// when Source.Messages returns ErrNotFound and via the AcceptPushMessages guard.
func TestPushArchiveCleanupRacePreservesNonEmptyCopy(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	desk.src.put("claude:raced", "Raced session", 2000, "msg one", "msg two")
	desk.src.messages["claude:raced"][0].Kind = "text"
	desk.src.messages["claude:raced"][1].Kind = "text"
	desk.Round(ctx)

	pgBefore, err := arch.ArchiveMessages(ctx, "d1", "claude:raced", 0, 10)
	if err != nil || len(pgBefore.Messages) != 2 {
		t.Fatalf("initial archive copy = %+v, %v", pgBefore, err)
	}

	// Origin updates session (rev 2, messages=3), pushes feed rev 2, and right
	// before LocalMessages runs the source removes the session (returning ErrNotFound).
	desk.src.add("claude:raced", "msg three")
	desk.src.messages["claude:raced"][2].Kind = "text"
	failSrc := &failSetSource{Source: desk.src, fail: map[string]error{}}
	desk.Source = failSrc
	net.before = func(path string) {
		if path == "POST /v1/archive/push/sessions" {
			// Source deletes session after SyncLocal already recorded rev 2.
			desk.src.remove("claude:raced")
			failSrc.fail["claude:raced"] = ErrNotFound
		}
	}
	desk.Round(ctx)
	net.before = nil

	// Existing 2-message copy on archive must still be intact.
	pgAfterRace, err := arch.ArchiveMessages(ctx, "d1", "claude:raced", 0, 10)
	if err != nil || len(pgAfterRace.Messages) != 2 || pgAfterRace.Messages[0].Text != "msg one" {
		t.Fatalf("copy overwritten during source cleanup race: %+v, %v", pgAfterRace, err)
	}

	// Belt-and-suspenders guard: even if an origin sends an empty page=0, more=false
	// for a session that still has messages > 0 on record and a non-empty cached copy,
	// AcceptPushMessages refuses it with ErrFeedChanged.
	deskEpoch, _ := desk.Store.Epoch()
	caller := Peer{ID: "d1", Name: "desk", Protocol: 1}
	_, err = arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:raced", Page: 0, Epoch: deskEpoch, Rev: 2, Messages: []Message{}, More: false,
	})
	if !errors.Is(err, ErrFeedChanged) {
		t.Fatalf("empty push over non-empty copy err = %v, want ErrFeedChanged", err)
	}
	pgAfterGuard, err := arch.ArchiveMessages(ctx, "d1", "claude:raced", 0, 10)
	if err != nil || len(pgAfterGuard.Messages) != 2 {
		t.Fatalf("copy overwritten despite empty-push guard: %+v, %v", pgAfterGuard, err)
	}

	// Next round SyncLocal observes deletion -> archive preserves copy as gone=1.
	delete(failSrc.fail, "claude:raced")
	desk.Round(ctx)
	meta, ok, err := arch.Store.lookupMeta(ctx, "d1", "claude:raced")
	if err != nil || !ok || !meta.Gone {
		t.Fatalf("expected raced session preserved as gone=1: meta=%+v ok=%v err=%v", meta, ok, err)
	}
	pgGone, err := arch.ArchiveMessages(ctx, "d1", "claude:raced", 0, 10)
	if err != nil || len(pgGone.Messages) != 2 {
		t.Fatalf("gone copy lost messages: %+v, %v", pgGone, err)
	}

	// Legitimately empty session (messages=0) still pushes cleanly.
	desk.src.put("claude:empty", "Empty session", 3000)
	desk.Round(ctx)
	if _, ok, err := arch.Store.Cached(ctx, "d1", "claude:empty"); err != nil || !ok {
		t.Fatalf("legitimately empty session failed to push: ok=%v err=%v", ok, err)
	}
}

// Regression 2: Multi-page cross-epoch feed push must clear nodes.synced_at
// until done==true and hold back live archive_rev entries so a light node
// pulling archive between Page 1 and Page 2 never skips Page 1 permanently.
func TestPushArchiveMultiPageEpochRebuildNoLightSkip(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")
	arch := net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	desk.src.put("claude:old", "E1 mirrored", 1000, "e1 old body")
	desk.src.messages["claude:old"][0].Kind = "text"
	desk.src.put("claude:e1only", "E1 live", 1500, "e1 live body")
	desk.src.messages["claude:e1only"][0].Kind = "text"

	// t = 90: archive syncs E1 via push.
	net.now = time.UnixMilli(90_000)
	desk.Round(ctx)
	// t = 100: laptop syncs E1 directly from desk (node_direct[d1] = (E1, 100_000)).
	net.now = time.UnixMilli(100_000)
	laptop.Round(ctx)
	// Now disconnect desk from laptop so laptop only talks to archive.
	laptop.Peers = func() []Peer {
		return []Peer{{ID: "a1", Name: "archive", Online: arch.online, Addr: "a1", Protocol: 1, Archive: true}}
	}

	// t = 200: desk rebuilds with epoch E2 spanning 2 feed pages (p1 on page 1, p2 on page 2).
	net.now = time.UnixMilli(200_000)
	caller := Peer{ID: "d1", Name: "desk", Protocol: 1}
	e2 := "epoch-e2-rebuilt"
	rep1, err := arch.AcceptPushSessions(ctx, caller, pushSessionsRequest{
		Epoch: e2, After: 0, More: true,
		Changes: []Change{{
			Rev:     1,
			Session: Session{Key: "claude:p1", Agent: "claude", Title: "E2 Page 1", UpdatedAt: 200_000, Messages: 1},
		}},
	})
	if err != nil || rep1.Reset || rep1.Cursor != 1 {
		t.Fatalf("E2 page 1 push = %+v, %v", rep1, err)
	}
	feedMid, err := arch.Store.Feed(ctx, "d1")
	if err != nil || feedMid.Epoch != e2 || !feedMid.SyncedAt.IsZero() {
		t.Fatalf("mid-rebuild archive feed = %+v, %v, want epoch=%s SyncedAt=zero", feedMid, err, e2)
	}

	// Laptop pulls archive BEFORE Page 2 arrives!
	if err := laptop.PullArchive(ctx, Peer{ID: "a1", Name: "archive", Online: true, Addr: "a1", Protocol: 1, Archive: true}); err != nil {
		t.Fatalf("mid-rebuild PullArchive: %v", err)
	}
	if _, _, _, ok, _ := laptop.Store.LookupAny(ctx, "d1", "claude:p1"); ok {
		t.Fatal("laptop should not observe incomplete E2 page 1 before done=true")
	}

	// Now Page 2 arrives with More=false (done=true).
	rep2, err := arch.AcceptPushSessions(ctx, caller, pushSessionsRequest{
		Epoch: e2, After: 1, More: false,
		Changes: []Change{{
			Rev:     2,
			Session: Session{Key: "claude:p2", Agent: "claude", Title: "E2 Page 2", UpdatedAt: 200_500, Messages: 1},
		}},
	})
	if err != nil || rep2.Reset || rep2.Cursor != 2 {
		t.Fatalf("E2 page 2 push = %+v, %v", rep2, err)
	}
	feedDone, err := arch.Store.Feed(ctx, "d1")
	if err != nil || feedDone.SyncedAt.IsZero() {
		t.Fatalf("completed E2 archive feed = %+v, %v, want non-zero SyncedAt", feedDone, err)
	}

	// Laptop pulls archive after Page 2 completes: MUST receive BOTH claude:p1 and claude:p2!
	if err := laptop.PullArchive(ctx, Peer{ID: "a1", Name: "archive", Online: true, Addr: "a1", Protocol: 1, Archive: true}); err != nil {
		t.Fatalf("post-rebuild PullArchive: %v", err)
	}
	for _, wantKey := range []string{"claude:p1", "claude:p2"} {
		m, ok, err := laptop.Store.lookupMeta(ctx, "d1", wantKey)
		if err != nil || !ok || m.Epoch != e2 || m.Gone {
			t.Fatalf("laptop missing %s after E2 rebuild: meta=%+v ok=%v err=%v", wantKey, m, ok, err)
		}
	}
	// Retained E1 gone copy claude:old must still be present on laptop.
	oldMeta, oldOK, err := laptop.Store.lookupMeta(ctx, "d1", "claude:old")
	if err != nil || !oldOK || !oldMeta.Gone {
		t.Fatalf("laptop lost E1 gone session claude:old: meta=%+v ok=%v err=%v", oldMeta, oldOK, err)
	}
}

// Regression 3: A failed reverse mirrorOne must not clobber an active
// in-flight multi-page push draft when archive still remembers an unreachable Addr.
func TestPushArchiveMirrorOneSkipsActivePushDraft(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	desk.src.put("codex:multi", "Multi-page", 2000, "p0", "p1")
	desk.src.messages["codex:multi"][0].Kind = "text"
	desk.src.messages["codex:multi"][1].Kind = "text"
	desk.SyncLocal(ctx)
	deskEpoch, _ := desk.Store.Epoch()
	caller := Peer{ID: "d1", Name: "desk", Protocol: 1}
	pg, _ := desk.LocalChanges(ctx, 0, MaxPage)
	if _, err := arch.AcceptPushSessions(ctx, caller, pushSessionsRequest{Epoch: deskEpoch, After: 0, Changes: pg.Changes}); err != nil {
		t.Fatal(err)
	}

	// Stage Page 0 on archive.
	lvl := 2
	r0, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "codex:multi", Page: 0, Epoch: deskEpoch, Rev: 1, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "p0"}},
		More:     true,
	})
	if err != nil || r0.Done || r0.Gen <= 0 {
		t.Fatalf("stage page 0 = %+v, %v", r0, err)
	}

	// Archive has an unreachable remembered Addr for desk; mirrorOne runs mid-push!
	fetchAttempts := 0
	arch.Fetch = func(context.Context, Peer, string, any) error {
		fetchAttempts++
		return errors.New("unreachable old callback addr")
	}
	arch.mirror(ctx)
	if fetchAttempts != 0 {
		t.Fatalf("mirrorOne dialed origin while push draft was active (%d fetches)", fetchAttempts)
	}

	// Page 1 completes cleanly without 409!
	r1, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "codex:multi", Page: 1, Gen: r0.Gen, Epoch: deskEpoch, Rev: 1, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 2, Seq: 2, Role: "assistant", Kind: "text", Text: "p1"}},
		More:     false,
	})
	if err != nil || !r1.Done {
		t.Fatalf("page 1 after mirror = %+v, %v", r1, err)
	}
	got, err := arch.ArchiveMessages(ctx, "d1", "codex:multi", 0, 10)
	if err != nil || len(got.Messages) != 2 || got.Messages[0].Text != "p0" || got.Messages[1].Text != "p1" {
		t.Fatalf("committed multi-page copy = %+v, %v", got, err)
	}
}

// Regression 4: Keyset pagination on /v1/archive/push/state prevents failing
// newest candidates from starving older sessions, both within a round and
// across 500ms continuation rounds, and resets to head on periodic rounds.
func TestPushArchiveKeysetPaginationAvoidsHeadStarvation(t *testing.T) {
	origBatch, origPerRound, origBatches := maxPushBatch, maxPushPerRound, maxPushBatchesPerRound
	t.Cleanup(func() {
		maxPushBatch, maxPushPerRound, maxPushBatchesPerRound = origBatch, origPerRound, origBatches
	})
	maxPushBatch = 3
	maxPushPerRound = 2
	maxPushBatchesPerRound = 2

	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	// 10 sessions s1..s10 (UpdatedAt 1000..10000). Newest 7 (s10..s4) fail locally;
	// oldest 3 (s3, s2, s1) are healthy and sit behind > maxPushBatch broken heads.
	broken := make(map[string]error)
	for i := 1; i <= 10; i++ {
		key := "claude:s" + strconv.Itoa(i)
		desk.src.put(key, "Session "+strconv.Itoa(i), int64(i*1000), "body "+strconv.Itoa(i))
		desk.src.messages[key][0].Kind = "text"
		if i >= 4 {
			broken[key] = errors.New("corrupt local session")
		}
	}
	desk.Source = &failSetSource{Source: desk.src, fail: broken}

	// Round 1: scans batch 1 (s10, s9, s8) and batch 2 (s7, s6, s5) within one round,
	// hits maxPushBatchesPerRound=2, saves continuation cursor at s5, sets PushMore=true.
	desk.Round(ctx)
	if !desk.PushMore() {
		t.Fatal("round 1: PushMore = false, want true to continue past broken head")
	}

	// Continuation round 2 after a slow Pull (> Interval elapsed): cursor MUST
	// NOT expire on wall-clock time; resumes after s5, skips s4, pushes s3 & s2
	// (maxPushPerRound=2), saves cursor at s2, sets PushMore=true.
	net.now = net.now.Add(2 * Interval)
	desk.Round(ctx)
	if !desk.PushMore() {
		t.Fatal("round 2: PushMore = false, want true for remaining s1")
	}
	for _, k := range []string{"claude:s3", "claude:s2"} {
		if _, ok, _ := arch.Store.Cached(ctx, "d1", k); !ok {
			t.Fatalf("round 2: %s was starved after >Interval delay (cursor expired prematurely)", k)
		}
	}
	if _, ok, _ := arch.Store.Cached(ctx, "d1", "claude:s1"); ok {
		t.Fatal("round 2: s1 pushed despite maxPushPerRound=2")
	}

	// Continuation round 3 (+500ms): pushes s1, reaches tail, clears cursor & PushMore=false!
	net.now = net.now.Add(500 * time.Millisecond)
	desk.Round(ctx)
	if desk.PushMore() {
		t.Fatal("round 3: PushMore = true after reaching tail")
	}
	if _, ok, _ := arch.Store.Cached(ctx, "d1", "claude:s1"); !ok {
		t.Fatal("round 3: s1 was not pushed")
	}

	// Next round after reaching tail wraps back to head; heal s10 and verify it is retried!
	delete(broken, "claude:s10")
	net.now = net.now.Add(500 * time.Millisecond)
	desk.Round(ctx)
	if _, ok, _ := arch.Store.Cached(ctx, "d1", "claude:s10"); !ok {
		t.Fatal("round after tail wrap did not reset cursor to head to retry healed s10")
	}

	// Finish walking remaining 6 broken sessions (s9..s4): must terminate with PushMore=false!
	rounds := 0
	for desk.PushMore() && rounds < 5 {
		net.now = net.now.Add(500 * time.Millisecond)
		desk.Round(ctx)
		rounds++
	}
	if desk.PushMore() {
		t.Fatalf("all-broken tail walk did not terminate after %d continuation rounds", rounds)
	}
}

// Regression 5: A single large Change (> 2 MiB, <= 8 MiB, e.g. 500 long escaped
// file paths) must push cleanly without wedging the feed with HTTP 413.
func TestPushArchiveSingleLargeChangeOver2MiB(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	// Build 500 distinct long paths containing quotes/backslashes whose JSON
	// representation exceeds 2 MiB while staying under 8 MiB (MaxPushMessage).
	longSeg := strings.Repeat(`a\"`, 1000) // ~3000 raw bytes -> ~5000 JSON-escaped bytes
	files := make([]string, 500)
	for i := range files {
		files[i] = "/home/alice/proj/" + strconv.Itoa(i) + "/" + longSeg
	}
	desk.src.put("codex:bigchange", "Huge file list", 2000, "big change body")
	sBig := desk.src.sessions["codex:bigchange"]
	sBig.Files = files
	sBig.Structure = 2
	desk.src.sessions["codex:bigchange"] = sBig
	desk.src.messages["codex:bigchange"][0].Kind = "text"
	// SyncLocal first so codex:bigchange deterministically gets rev=1 (no map-order flake).
	desk.SyncLocal(ctx)

	desk.src.put("claude:afterbig", "After big", 3000, "after big body")
	desk.src.messages["claude:afterbig"][0].Kind = "text"
	desk.SyncLocal(ctx)
	pg1, err := desk.LocalChanges(ctx, 0, MaxPage)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(pushSessionsRequest{Epoch: pg1.Epoch, After: 0, Changes: pg1.Changes, More: pg1.More})
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) <= 2<<20 || len(raw) > link.MaxPushMessage {
		t.Fatalf("test fixture single-Change push size = %d bytes, want in (2 MiB, %d]", len(raw), link.MaxPushMessage)
	}

	desk.Round(ctx)
	for _, key := range []string{"codex:bigchange", "claude:afterbig"} {
		if _, _, ok, err := arch.Store.Lookup(ctx, "d1", key); err != nil || !ok {
			t.Fatalf("archive missing %s after >2 MiB Change push: ok=%v err=%v", key, ok, err)
		}
		if _, ok, err := arch.Store.Cached(ctx, "d1", key); err != nil || !ok {
			t.Fatalf("archive missing transcript for %s: ok=%v err=%v", key, ok, err)
		}
	}
}

// Regression 6: Same-epoch cursor regression (origin restored from older
// sessions.db backup) rotates additive meta["feed_epoch"] (leaving meta["epoch"]
// untouched for local Export), reconciles Archive & downstream Light nodes
// across epochs even when later edits reuse rev numbers, and never spins.
func TestPushArchiveSameEpochCursorRegressionNoLoop(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")
	arch := net.machine("a1", "archive")
	setOneWayArchive(net, arch)
	laptop.Peers = func() []Peer {
		return []Peer{{ID: "a1", Name: "archive", Online: arch.online, Addr: "a1", Protocol: 1, Archive: true}}
	}

	// Step 1: desk has s1 (rev 1), take backup of desk's sessions.db at rev 1.
	desk.src.put("claude:s1", "S1 backup", 1000, "s1 backup body")
	desk.src.messages["claude:s1"][0].Kind = "text"
	s1BackupSess := desk.src.sessions["claude:s1"]
	s1BackupMsgs := slices.Clone(desk.src.messages["claude:s1"])
	desk.Round(ctx)

	origEpoch, err := desk.Store.Epoch()
	if err != nil {
		t.Fatal(err)
	}
	// Close briefly to copy a clean SQLite backup snapshot of desk at rev=1.
	desk.Store.Close()
	backupDB, err := os.ReadFile(filepath.Join(desk.dir, "sessions.db"))
	if err != nil {
		t.Fatal(err)
	}
	desk.open("d1", "desk")
	desk.Peers = func() []Peer {
		return []Peer{{ID: "a1", Name: "archive", Online: arch.online, Addr: "a1", Protocol: 1, Archive: true}}
	}

	// Step 2: advance desk to rev 4 (add s2 mirrored, s3 unmirrored, edit s1) and push to archive.
	desk.src.put("claude:s2", "S2 mirrored", 2000, "s2 mirrored body")
	desk.src.messages["claude:s2"][0].Kind = "text"
	desk.src.put("claude:s3", "S3 unmirrored", 3000, "s3 unmirrored body")
	desk.src.messages["claude:s3"][0].Kind = "text"
	desk.src.add("claude:s1", "s1 pre-restore edit")
	desk.src.messages["claude:s1"][1].Kind = "text"
	desk.Source = &failKeySource{Source: desk.src, failKey: "claude:s3"} // keep s3 unmirrored on archive
	desk.Round(ctx)
	laptop.Round(ctx)

	feedBefore, err := arch.Store.Feed(ctx, "d1")
	if err != nil || feedBefore.Epoch != origEpoch || feedBefore.Cursor != 4 {
		t.Fatalf("archive feed before backup restore = %+v, %v, want epoch=%s cursor=4", feedBefore, err, origEpoch)
	}

	// Step 3: restore desk's older sessions.db backup (SAME meta["epoch"], localMaxRev=1 < archive cursor=4)
	// and restore desk's source to match the backup (only s1).
	net.now = net.now.Add(time.Minute)
	desk.Store.Close()
	for _, suf := range []string{"", "-wal", "-shm"} {
		_ = os.Remove(filepath.Join(desk.dir, "sessions.db"+suf))
	}
	if err := os.WriteFile(filepath.Join(desk.dir, "sessions.db"), backupDB, 0o600); err != nil {
		t.Fatal(err)
	}
	desk.src.remove("claude:s2")
	desk.src.remove("claude:s3")
	desk.src.sessions["claude:s1"] = s1BackupSess
	desk.src.messages["claude:s1"] = s1BackupMsgs
	desk.open("d1", "desk")
	desk.Peers = func() []Peer {
		return []Peer{{ID: "a1", Name: "archive", Online: arch.online, Addr: "a1", Protocol: 1, Archive: true}}
	}

	desk.Round(ctx)
	if desk.PushMore() {
		t.Fatal("PushMore = true after backup-restore feed_epoch rotation")
	}

	// meta["epoch"] (used by local Export) MUST remain unchanged while meta["feed_epoch"] rotated!
	exportEpochAfter, err := desk.Store.Epoch()
	if err != nil || exportEpochAfter != origEpoch {
		t.Fatalf("meta[epoch] changed on backup restore: got %q, want %q (err=%v)", exportEpochAfter, origEpoch, err)
	}
	newFeedEpoch, err := desk.Store.FeedEpoch()
	if err != nil || newFeedEpoch == "" || newFeedEpoch == origEpoch {
		t.Fatalf("meta[feed_epoch] did not rotate: got %q (orig %q, err=%v)", newFeedEpoch, origEpoch, err)
	}

	feedAfter, err := arch.Store.Feed(ctx, "d1")
	if err != nil || feedAfter.Epoch != newFeedEpoch || feedAfter.Cursor != 1 || feedAfter.SyncedAt.IsZero() {
		t.Fatalf("archive feed after rotation = %+v, %v, want epoch=%s cursor=1 synced", feedAfter, err, newFeedEpoch)
	}
	// s2 (mirrored) must be preserved as gone=1 in origEpoch; s3 (unmirrored) must be deleted;
	// s1 is re-mirrored under newFeedEpoch.
	s2Meta, s2OK, err := arch.Store.lookupMeta(ctx, "d1", "claude:s2")
	if err != nil || !s2OK || !s2Meta.Gone || s2Meta.Epoch != origEpoch {
		t.Fatalf("mirrored s2 after rotation = %+v ok=%v err=%v, want Gone=true in %s", s2Meta, s2OK, err, origEpoch)
	}
	if _, _, _, s3OK, _ := arch.Store.LookupAny(ctx, "d1", "claude:s3"); s3OK {
		t.Fatal("unmirrored s3 survived backup-restore rotation")
	}

	// Step 4: Now edit s1 on desk with NEW title & transcript so it reuses rev=2
	// under newFeedEpoch (colliding numerically with the old epoch's revs 2..4!).
	// Both Archive and Light node MUST adopt the new content without skipping!
	net.now = net.now.Add(time.Minute)
	s1Edited := desk.src.sessions["claude:s1"]
	s1Edited.Title = "S1 post-restore new title"
	s1Edited.UpdatedAt = 5000
	desk.src.sessions["claude:s1"] = s1Edited
	desk.src.add("claude:s1", "s1 post-restore distinct text")
	desk.src.messages["claude:s1"][1].Kind = "text"
	desk.Round(ctx)
	laptop.Round(ctx)

	archPg, err := arch.ArchiveMessages(ctx, "d1", "claude:s1", 0, 10)
	if err != nil || len(archPg.Messages) != 2 || archPg.Messages[1].Text != "s1 post-restore distinct text" {
		t.Fatalf("archive did not update s1 at reused rev=2: %+v, %v", archPg, err)
	}
	lapMeta, lapOK, err := laptop.Store.lookupMeta(ctx, "d1", "claude:s1")
	if err != nil || !lapOK || lapMeta.Epoch != newFeedEpoch || lapMeta.Session.Title != "S1 post-restore new title" {
		t.Fatalf("laptop did not adopt post-restore s1 edit: meta=%+v ok=%v err=%v", lapMeta, lapOK, err)
	}
	lapTexts, lapR, err := laptop.readAll("desk", "claude:s1", 10)
	if err != nil || lapR.From != "archive" || !slices.Equal(lapTexts, []string{"s1 backup body", "s1 post-restore distinct text"}) {
		t.Fatalf("laptop read post-restore s1 via archive: texts=%v from=%q err=%v", lapTexts, lapR.From, err)
	}
	// Laptop also retained s2 as gone=1 from origEpoch.
	lapS2, lapS2OK, err := laptop.Store.lookupMeta(ctx, "d1", "claude:s2")
	if err != nil || !lapS2OK || !lapS2.Gone {
		t.Fatalf("laptop lost gone s2 after rotation: meta=%+v ok=%v err=%v", lapS2, lapS2OK, err)
	}

	// Next round must be completely idle (zero push POSTs, PushMore=false).
	net.requests = nil
	desk.Round(ctx)
	if desk.PushMore() {
		t.Fatal("PushMore = true on idle round after feed_epoch rotation")
	}
	for _, r := range net.requests {
		if strings.HasPrefix(r, "POST /v1/archive/push/") {
			t.Fatalf("idle round after rotation sent POST: %v", net.requests)
		}
	}

	// Verify AcceptPushMessages returns AlreadyFresh=true when archive holds >= req.Rev,
	// and an origin talking to an older unpaginated archive (Paged=false, MoreCandidates=true)
	// that returns AlreadyFresh=true or cand.Rev > localRev does NOT spin PushMore=true!
	caller := Peer{ID: "d1", Name: "desk", Protocol: 1}
	afRep, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:s1", Page: 0, Epoch: newFeedEpoch, Rev: 2, Format: 1,
		Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "s1 backup body"}},
	})
	if err != nil || !afRep.Done || !afRep.AlreadyFresh {
		t.Fatalf("AcceptPushMessages stale rev = %+v, %v, want Done=true AlreadyFresh=true", afRep, err)
	}

	origPost := desk.Post
	desk.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if strings.HasPrefix(path, "/v1/archive/push/state") {
			raw, _ := json.Marshal(pushStateReply{
				Epoch: newFeedEpoch, Cursor: 2, Synced: true, Paged: false, MoreCandidates: true,
				Candidates: []pushCandidate{
					{Key: "claude:s1", Rev: 2},  // archive replies AlreadyFresh=true
					{Key: "claude:s1", Rev: 99}, // cand.Rev > localRev skipped locally
				},
			})
			return json.Unmarshal(raw, out)
		}
		return desk.fetch(ctx, p, path, out)
	}
	desk.Post = origPost
	net.requests = nil
	desk.Round(ctx)
	if desk.PushMore() {
		t.Fatal("PushMore = true when unpaginated archive returned only AlreadyFresh/higher-rev candidates")
	}
	var msgPosts int
	for _, r := range net.requests {
		if r == "POST /v1/archive/push/messages" {
			msgPosts++
		}
	}
	if msgPosts != 1 {
		t.Fatalf("expected 1 message POST (for rev 2 only, skipping rev 99 > localRev), got %d", msgPosts)
	}
}

// Regression 7: An empty continuation page (req.Page > 0 && len(req.Messages) == 0)
// aborts the draft and drops staged rows instead of committing a truncated copy.
func TestPushArchiveEmptyContinuationPageAborts(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	desk.src.put("claude:trunc", "Will truncate", 1000, "m1", "m2")
	desk.src.messages["claude:trunc"][0].Kind = "text"
	desk.src.messages["claude:trunc"][1].Kind = "text"
	desk.Round(ctx)

	// Bump rev to 2 on archive so a new copy upload can start.
	desk.src.add("claude:trunc", "m3")
	desk.src.messages["claude:trunc"][2].Kind = "text"
	desk.SyncLocal(ctx)
	feedEpoch, _ := desk.Store.FeedEpoch()
	caller := Peer{ID: "d1", Name: "desk", Protocol: 1}
	pg, _ := desk.LocalChanges(ctx, 1, MaxPage)
	if _, err := arch.AcceptPushSessions(ctx, caller, pushSessionsRequest{Epoch: feedEpoch, After: 1, Changes: pg.Changes}); err != nil {
		t.Fatal(err)
	}

	// Page 0 stages 1 message with More=true.
	lvl := 2
	r0, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:trunc", Page: 0, Epoch: feedEpoch, Rev: 2, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "partial only"}},
		More:     true,
	})
	if err != nil || r0.Done || r0.Gen <= 0 {
		t.Fatalf("stage page 0 = %+v, %v", r0, err)
	}

	// Page 1 arrives empty (simulating an older origin hitting Wake cleanup mid-push).
	_, err = arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:trunc", Page: 1, Gen: r0.Gen, Epoch: feedEpoch, Rev: 2, Format: 1, StructureLevel: &lvl,
		Messages: []Message{},
		More:     false,
	})
	if !errors.Is(err, ErrFeedChanged) {
		t.Fatalf("empty continuation page err = %v, want ErrFeedChanged", err)
	}

	// Staged gen rows must be cleaned up AND the committed 2-message rev-1 copy must remain intact!
	var staged int
	if err := arch.Store.db.QueryRow(`SELECT COUNT(*) FROM message_chunks WHERE node='d1' AND key='claude:trunc' AND gen=?`, r0.Gen).Scan(&staged); err != nil {
		t.Fatal(err)
	}
	if staged != 0 {
		t.Fatalf("aborted empty continuation left %d staged rows", staged)
	}
	got, err := arch.ArchiveMessages(ctx, "d1", "claude:trunc", 0, 10)
	if err != nil || len(got.Messages) != 2 || got.Messages[0].Text != "m1" || got.Messages[1].Text != "m2" {
		t.Fatalf("committed copy corrupted by empty continuation page: %+v, %v", got, err)
	}
}

// Regression 8: Two-phase draft TTL & cap eviction sweep retains busy drafts
// until locks clear, never drops a concurrent page=0 retry reusing the same
// generation, and skips locked drafts during cap eviction.
func TestPushArchiveDraftSweepTwoPhaseSafety(t *testing.T) {
	origCap := maxPushDrafts
	t.Cleanup(func() { maxPushDrafts = origCap })
	maxPushDrafts = 2

	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	for i, key := range []string{"claude:busy", "claude:idle", "claude:third", "claude:retry"} {
		desk.src.put(key, "Sess "+key, int64((i+1)*1000), "p0", "p1")
		desk.src.messages[key][0].Kind = "text"
		desk.src.messages[key][1].Kind = "text"
		desk.SyncLocal(ctx)
	}
	feedEpoch, _ := desk.Store.FeedEpoch()
	caller := Peer{ID: "d1", Name: "desk", Protocol: 1}
	pg, _ := desk.LocalChanges(ctx, 0, MaxPage)
	if _, err := arch.AcceptPushSessions(ctx, caller, pushSessionsRequest{Epoch: feedEpoch, After: 0, Changes: pg.Changes}); err != nil {
		t.Fatal(err)
	}

	countStaged := func(key string, gen int64) int {
		var n int
		if err := arch.Store.db.QueryRow(`SELECT COALESCE(SUM(msg_count), 0) FROM message_chunks WHERE node='d1' AND key=? AND gen=?`, key, gen).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	// Subtest A (Bug B): Busy reader lock prevents premature map removal; once
	// reader unlocks, subsequent sweep removes both map entry and staged SQLite rows.
	lvl := 2
	rBusy, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:busy", Page: 0, Epoch: feedEpoch, Rev: 1, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "busy p0"}},
		More:     true,
	})
	if err != nil || rBusy.Done {
		t.Fatalf("stage busy = %+v, %v", rBusy, err)
	}
	net.now = net.now.Add(pushDraftTTL + time.Minute)

	downgrade, unlockRead := arch.lockCopyForRead("d1", "claude:busy")
	downgrade()
	arch.sweepExpiredPushDrafts(ctx)
	arch.mu.Lock()
	_, stillTracked := arch.pushDrafts[[2]string{"d1", "claude:busy"}]
	arch.mu.Unlock()
	if !stillTracked || countStaged("claude:busy", rBusy.Gen) != 1 {
		unlockRead()
		t.Fatalf("sweep dropped busy draft while reader held lock: tracked=%v staged=%d", stillTracked, countStaged("claude:busy", rBusy.Gen))
	}
	unlockRead()

	// After reader releases lock, next sweep cleans up both map entry and staged SQLite rows.
	arch.sweepExpiredPushDrafts(ctx)
	arch.mu.Lock()
	_, stillTracked = arch.pushDrafts[[2]string{"d1", "claude:busy"}]
	arch.mu.Unlock()
	if stillTracked || countStaged("claude:busy", rBusy.Gen) != 0 {
		t.Fatalf("expired draft not cleaned up after reader unlocked: tracked=%v staged=%d", stillTracked, countStaged("claude:busy", rBusy.Gen))
	}

	// Subtest B (Cap eviction): Hold read lock on oldest draft (claude:busy),
	// stage claude:idle (2nd), then stage claude:third (3rd > maxPushDrafts=2).
	// Eviction must skip locked claude:busy and evict idle claude:idle (and its SQLite row).
	rBusy2, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:busy", Page: 0, Epoch: feedEpoch, Rev: 1, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "busy cap p0"}},
		More:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	net.now = net.now.Add(time.Second)
	rIdle, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:idle", Page: 0, Epoch: feedEpoch, Rev: 2, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "idle cap p0"}},
		More:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	net.now = net.now.Add(time.Second)

	dg, ul := arch.lockCopyForRead("d1", "claude:busy")
	dg()
	rThird, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:third", Page: 0, Epoch: feedEpoch, Rev: 3, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "third cap p0"}},
		More:     true,
	})
	ul()
	if err != nil || rThird.Done {
		t.Fatalf("stage third = %+v, %v", rThird, err)
	}
	if countStaged("claude:busy", rBusy2.Gen) != 1 {
		t.Fatal("cap eviction wiped locked oldest draft claude:busy")
	}
	if countStaged("claude:idle", rIdle.Gen) != 0 {
		t.Fatal("cap eviction did not drop idle draft claude:idle staged rows")
	}

	// Subtest C (Bug A): Concurrent sweep vs page=0 retry reusing the same gen=1
	// must never wipe the fresh page=0 staged rows.
	maxPushDrafts = 256
	rRetry0, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:retry", Page: 0, Epoch: feedEpoch, Rev: 4, Format: 1, StructureLevel: &lvl,
		Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "stale retry p0"}},
		More:     true,
	})
	if err != nil || rRetry0.Done {
		t.Fatalf("stage retry = %+v, %v", rRetry0, err)
	}
	net.now = net.now.Add(pushDraftTTL + time.Minute)

	// Simulate an in-flight sweep racing with a concurrent page=0 retry:
	// hold lockCopy while a background sweep collects the expired draft in Phase 1
	// and skips it on tryLockEvict, AND also run rapid concurrent sweeps alongside
	// page=0 -> page=1 retries to verify under -race that fresh staged rows survive.
	var wg sync.WaitGroup
	stopSweep := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopSweep:
				return
			default:
				arch.sweepExpiredPushDrafts(ctx)
			}
		}
	}()
	for attempt := range 5 {
		more := attempt < 4 // keep gen=1 uncommitted on attempts 0..3 so retries reuse the same gen
		rNew0, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
			Key: "claude:retry", Page: 0, Epoch: feedEpoch, Rev: 4, Format: 1, StructureLevel: &lvl,
			Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "fresh p0 #" + strconv.Itoa(attempt)}},
			More:     true,
		})
		if err != nil || rNew0.Done || rNew0.Gen != rRetry0.Gen {
			close(stopSweep)
			wg.Wait()
			t.Fatalf("attempt %d page 0 = %+v (want gen=%d), %v", attempt, rNew0, rRetry0.Gen, err)
		}
		rNew1, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
			Key: "claude:retry", Page: 1, Gen: rNew0.Gen, Epoch: feedEpoch, Rev: 4, Format: 1, StructureLevel: &lvl,
			Messages: []Message{{ID: 2, Seq: 2, Role: "assistant", Kind: "text", Text: "fresh p1 #" + strconv.Itoa(attempt)}},
			More:     more,
		})
		if err != nil || rNew1.Done != !more {
			close(stopSweep)
			wg.Wait()
			t.Fatalf("attempt %d page 1 = %+v, %v (concurrent sweep clobbered fresh staged copy!)", attempt, rNew1, err)
		}
	}
	close(stopSweep)
	wg.Wait()
	gotRetry, err := arch.ArchiveMessages(ctx, "d1", "claude:retry", 0, 10)
	if err != nil || len(gotRetry.Messages) != 2 || gotRetry.Messages[1].Text != "fresh p1 #4" {
		t.Fatalf("committed retry copy = %+v, %v", gotRetry, err)
	}
}

func TestPushStateBoundedScanAndEmptySessionSkip(t *testing.T) {
	origScan, origBatch := pushStateScanBatch, maxPushBatch
	t.Cleanup(func() {
		pushStateScanBatch, maxPushBatch = origScan, origBatch
	})
	pushStateScanBatch = 4
	maxPushBatch = 3

	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	// 1. Empty 0-message session is synced once on initial c.node IS NULL, then NOT
	//    re-selected by PushState or MirrorCandidates even after restart (probed=nil).
	desk.src.put("codex:empty", "Empty session", 50000) // 0 messages
	desk.Round(ctx)
	if _, ok, err := arch.Store.Cached(ctx, "d1", "codex:empty"); err != nil || !ok {
		t.Fatalf("empty session should still be initially cached: ok=%v err=%v", ok, err)
	}
	arch.probed = nil // simulate archive restart
	deskCaller := Peer{ID: "d1", Name: "desk", Online: true, Protocol: 1}
	st, err := arch.PushState(ctx, deskCaller, nil)
	if err != nil || len(st.Candidates) != 0 {
		t.Fatalf("PushState after restart re-listed 0-message empty session: %+v (%v)", st.Candidates, err)
	}
	mc, err := arch.Store.MirrorCandidates(ctx, "d1")
	if err != nil || len(mc) != 0 {
		t.Fatalf("MirrorCandidates re-listed 0-message empty session: %+v (%v)", mc, err)
	}

	// Adding a message (rev advances, messages > 0) immediately re-selects the session.
	desk.src.add("codex:empty", "first real message")
	desk.src.messages["codex:empty"][0].Kind = "text"
	desk.Round(ctx)
	gotEmpty, err := arch.ArchiveMessages(ctx, "d1", "codex:empty", 0, 10)
	if err != nil || len(gotEmpty.Messages) != 1 || gotEmpty.Messages[0].Text != "first real message" {
		t.Fatalf("empty session update did not sync: %+v (%v)", gotEmpty, err)
	}

	// 2. Bounded scan advances keyset cursor across multiple LIMIT=4 SQL batches past
	//    10 probed text-only sessions to collect exactly maxPushBatch+1 (4) unprobed rows.
	for i := 1; i <= 10; i++ {
		pad := strconv.Itoa(i)
		if i < 10 {
			pad = "0" + pad
		}
		key := "codex:probed" + pad
		desk.src.put(key, "Probed "+strconv.Itoa(i), int64(20000+i*100), "plain text")
	}
	desk.Round(ctx) // pushes & records probed for all 10 text-only sessions
	for i := 1; i <= 5; i++ {
		key := "codex:new0" + strconv.Itoa(i)
		desk.src.put(key, "New "+strconv.Itoa(i), int64(10000+i*100), "new body")
	}
	desk.SyncLocal(ctx)
	// Sync only metadata to archive (no copies yet for new01..new05).
	feedEpoch, _ := desk.Store.FeedEpoch()
	archFeed, err := arch.Store.Feed(ctx, "d1")
	if err != nil {
		t.Fatal(err)
	}
	changes, err := desk.Store.Changes(ctx, "d1", archFeed.Cursor, MaxPage)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := arch.AcceptPushSessions(ctx, deskCaller, pushSessionsRequest{
		Epoch: feedEpoch, After: archFeed.Cursor, Changes: changes, More: false,
	}); err != nil {
		t.Fatal(err)
	}

	stPage1, err := arch.PushState(ctx, deskCaller, nil)
	if err != nil || len(stPage1.Candidates) != 3 || !stPage1.MoreCandidates || stPage1.Next == nil {
		t.Fatalf("page 1 bounded PushState = %+v (%v), want 3 candidates + MoreCandidates", stPage1, err)
	}
	if stPage1.Candidates[0].Key != "codex:new05" || stPage1.Candidates[2].Key != "codex:new03" {
		t.Fatalf("page 1 candidate order = %+v", stPage1.Candidates)
	}
	stPage2, err := arch.PushState(ctx, deskCaller, stPage1.Next)
	if err != nil || len(stPage2.Candidates) != 2 || stPage2.MoreCandidates || stPage2.Next != nil {
		t.Fatalf("page 2 bounded PushState = %+v (%v), want 2 candidates + !MoreCandidates", stPage2, err)
	}
	if stPage2.Candidates[0].Key != "codex:new02" || stPage2.Candidates[1].Key != "codex:new01" {
		t.Fatalf("page 2 candidate order = %+v", stPage2.Candidates)
	}
}

func TestPushArchiveHeadOfLineSkipAndConsecutiveAbort(t *testing.T) {
	t.Run("isolated transport timeout skips failing head past budget and pushes healthy sibling", func(t *testing.T) {
		net := newNetwork(t)
		desk := net.machine("d1", "desk")
		arch := net.machine("a1", "archive")
		setOneWayArchive(net, arch)
		logs := &logCollector{}
		desk.Log = slog.New(logs)

		desk.src.put("claude:s1", "Healthy older", 1000, "healthy older body")
		desk.src.messages["claude:s1"][0].Kind = "text"
		desk.src.put("claude:s2", "Failing huge head", 2000, "huge head body")
		desk.src.messages["claude:s2"][0].Kind = "text"

		failHead := true
		origPost := desk.Post
		desk.Post = func(ctx context.Context, p Peer, path string, in, out any) error {
			if path == "/v1/archive/push/messages" && failHead {
				if req, ok := in.(pushMessagesRequest); ok && req.Key == "claude:s2" {
					// Simulate a per-request timeout exceeding the 20s pushRoundBudget!
					net.now = net.now.Add(pushRoundBudget + 15*time.Second)
					return context.DeadlineExceeded
				}
			}
			return origPost(ctx, p, path, in, out)
		}

		// Round 1: claude:s2 fails past pushRoundBudget, is skipped (not marked
		// fresh/probed), and healthy sibling claude:s1 still gets pushed!
		desk.Round(ctx)
		if _, ok, _ := arch.Store.Cached(ctx, "d1", "claude:s1"); !ok {
			t.Fatal("healthy sibling claude:s1 was blocked behind failing claude:s2")
		}
		if _, ok, _ := arch.Store.Cached(ctx, "d1", "claude:s2"); ok {
			t.Fatal("failing claude:s2 unexpectedly marked cached")
		}
		_, s2Rev, ok, err := desk.Store.Lookup(ctx, "d1", "claude:s2")
		if err != nil || !ok {
			t.Fatalf("lookup claude:s2 = ok:%v err:%v", ok, err)
		}
		if arch.isProbed(pushProvider("d1"), "d1", "claude:s2", s2Rev) {
			t.Fatal("failing claude:s2 was wrongly marked probed")
		}
		if len(logs.warns()) == 0 {
			t.Fatal("expected warning logged for skipped claude:s2")
		}

		// Round 2: only claude:s2 remains failing (0 pushed) -> MUST NOT set PushMore
		// (no 500ms busy loop) and must clear pushCursor.
		archPeer := Peer{ID: "a1", Name: "archive", Online: true, Addr: "a1", Protocol: 1, Archive: true}
		more, err := desk.PushArchive(ctx, archPeer)
		if more || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("only-failing PushArchive = (more=%v, err=%v), want (false, DeadlineExceeded)", more, err)
		}
		if cur := desk.getPushCursor("a1"); cur != nil {
			t.Fatalf("pushCursor not cleared after only-failing round: %+v", cur)
		}
		desk.Round(ctx)
		if desk.PushMore() {
			t.Fatal("PushMore = true when only failing session remains (risk of 500ms spin)")
		}

		// Round 3: once claude:s2 heals, it pushes cleanly.
		failHead = false
		desk.Round(ctx)
		if _, ok, _ := arch.Store.Cached(ctx, "d1", "claude:s2"); !ok {
			t.Fatal("healed claude:s2 did not push")
		}
		if desk.PushMore() {
			t.Fatal("PushMore = true after all sessions pushed")
		}
	})

	t.Run("two consecutive transport failures abort immediately", func(t *testing.T) {
		net := newNetwork(t)
		desk := net.machine("d1", "desk")
		arch := net.machine("a1", "archive")
		setOneWayArchive(net, arch)

		desk.src.put("claude:s1", "Healthy third", 1000, "s1")
		desk.src.messages["claude:s1"][0].Kind = "text"
		desk.src.put("claude:s2", "Failing second", 2000, "s2")
		desk.src.messages["claude:s2"][0].Kind = "text"
		desk.src.put("claude:s3", "Failing first", 3000, "s3")
		desk.src.messages["claude:s3"][0].Kind = "text"

		var attempted []string
		origPost := desk.Post
		desk.Post = func(ctx context.Context, p Peer, path string, in, out any) error {
			if path == "/v1/archive/push/messages" {
				if req, ok := in.(pushMessagesRequest); ok {
					attempted = append(attempted, req.Key)
					switch req.Key {
					case "claude:s3":
						net.now = net.now.Add(pushRoundBudget + 10*time.Second)
						return io.EOF
					case "claude:s2":
						return io.ErrUnexpectedEOF
					}
				}
			}
			return origPost(ctx, p, path, in, out)
		}

		desk.Round(ctx)
		if !slices.Equal(attempted, []string{"claude:s3", "claude:s2"}) {
			t.Fatalf("attempted = %v, want abort after 2 consecutive transport failures", attempted)
		}
		if _, ok, _ := arch.Store.Cached(ctx, "d1", "claude:s1"); ok {
			t.Fatal("claude:s1 pushed despite 2 consecutive transport failures")
		}
		if desk.PushMore() {
			t.Fatal("PushMore = true after consecutive-failure abort")
		}
		if cur := desk.getPushCursor("a1"); cur != nil {
			t.Fatalf("pushCursor not cleared on consecutive-failure abort: %+v", cur)
		}
	})

	t.Run("parent cancel and auth or identity errors abort on first failure", func(t *testing.T) {
		cases := []struct {
			name      string
			err       error
			cancelCtx bool
		}{
			{"rejected", link.ErrRejected, false},
			{"untrusted", &link.UntrustedError{}, false},
			{"wrong peer", link.ErrWrongPeer, false},
			{"http 403", &link.StatusError{Status: http.StatusForbidden, Message: "forbidden"}, false},
			{"parent cancel", context.Canceled, true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				net := newNetwork(t)
				desk := net.machine("d1", "desk")
				arch := net.machine("a1", "archive")
				setOneWayArchive(net, arch)

				desk.src.put("claude:s1", "Sibling", 1000, "s1")
				desk.src.messages["claude:s1"][0].Kind = "text"
				desk.src.put("claude:s2", "Head", 2000, "s2")
				desk.src.messages["claude:s2"][0].Kind = "text"
				desk.SyncLocal(ctx)

				runCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				var attempted []string
				origPost := desk.Post
				desk.Post = func(c context.Context, p Peer, path string, in, out any) error {
					if path == "/v1/archive/push/messages" {
						if req, ok := in.(pushMessagesRequest); ok {
							attempted = append(attempted, req.Key)
							if tc.cancelCtx {
								cancel()
							}
							return tc.err
						}
					}
					return origPost(c, p, path, in, out)
				}

				archPeer := Peer{ID: "a1", Name: "archive", Online: true, Addr: "a1", Protocol: 1, Archive: true}
				more, err := desk.PushArchive(runCtx, archPeer)
				if more || err == nil {
					t.Fatalf("PushArchive = (more=%v, err=%v), want (false, non-nil)", more, err)
				}
				if !slices.Equal(attempted, []string{"claude:s2"}) {
					t.Fatalf("attempted = %v, want immediate abort on first candidate", attempted)
				}
			})
		}
	})

	t.Run("overrun saves cursor after healthy sibling and wraps cleanly at tail", func(t *testing.T) {
		net := newNetwork(t)
		desk := net.machine("d1", "desk")
		arch := net.machine("a1", "archive")
		setOneWayArchive(net, arch)

		desk.src.put("claude:s1", "Oldest healthy", 1000, "s1")
		desk.src.messages["claude:s1"][0].Kind = "text"
		desk.src.put("claude:s2", "Middle healthy", 2000, "s2")
		desk.src.messages["claude:s2"][0].Kind = "text"
		desk.src.put("claude:s3", "Failing head", 3000, "s3")
		desk.src.messages["claude:s3"][0].Kind = "text"

		failHead := true
		origPost := desk.Post
		desk.Post = func(ctx context.Context, p Peer, path string, in, out any) error {
			if path == "/v1/archive/push/messages" && failHead {
				if req, ok := in.(pushMessagesRequest); ok && req.Key == "claude:s3" {
					net.now = net.now.Add(pushRoundBudget + 5*time.Second)
					return io.EOF
				}
			}
			return origPost(ctx, p, path, in, out)
		}

		// Round 1: s3 fails past budget -> overrun pushes s2 -> budget stops before s1
		// and advances pushCursor to s2 with PushMore=true.
		desk.Round(ctx)
		if _, ok, _ := arch.Store.Cached(ctx, "d1", "claude:s2"); !ok {
			t.Fatal("round 1 did not push healthy sibling claude:s2")
		}
		if _, ok, _ := arch.Store.Cached(ctx, "d1", "claude:s1"); ok {
			t.Fatal("round 1 pushed s1 despite budget already exhausted after s2")
		}
		if !desk.PushMore() {
			t.Fatal("round 1: PushMore = false, want true to finish remaining s1")
		}
		if cur := desk.getPushCursor("a1"); cur == nil || cur.Key != "claude:s2" {
			t.Fatalf("round 1 pushCursor = %+v, want claude:s2", cur)
		}

		// Round 2 (continuation): resumes after s2, pushes s1, hits tail, clears cursor & PushMore=false!
		desk.Round(ctx)
		if _, ok, _ := arch.Store.Cached(ctx, "d1", "claude:s1"); !ok {
			t.Fatal("round 2 did not push remaining claude:s1")
		}
		if desk.PushMore() {
			t.Fatal("round 2: PushMore = true after reaching tail")
		}
		if cur := desk.getPushCursor("a1"); cur != nil {
			t.Fatalf("round 2 did not clear pushCursor at tail: %+v", cur)
		}

		// Round 3 wraps back to head; only failing s3 remains -> PushMore=false (no spin)!
		desk.Round(ctx)
		if desk.PushMore() {
			t.Fatal("round 3: PushMore = true when only failing s3 remains after wrap")
		}

		// Round 4: unpaginated older archive returning only failing candidate -> (false, io.EOF).
		origFetch := desk.Fetch
		desk.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
			if strings.HasPrefix(path, "/v1/archive/push/state") {
				var st pushStateReply
				if err := origFetch(ctx, p, path, &st); err != nil {
					return err
				}
				if len(st.Candidates) != 1 || st.Candidates[0].Key != "claude:s3" {
					t.Fatalf("unexpected real push/state candidates = %+v, want [claude:s3]", st.Candidates)
				}
				st.Paged = false
				st.MoreCandidates = true
				st.Next = nil
				raw, _ := json.Marshal(st)
				return json.Unmarshal(raw, out)
			}
			return origFetch(ctx, p, path, out)
		}
		archPeer := Peer{ID: "a1", Name: "archive", Online: true, Addr: "a1", Protocol: 1, Archive: true}
		more, err := desk.PushArchive(ctx, archPeer)
		if more || !errors.Is(err, io.EOF) {
			t.Fatalf("unpaginated only-failing PushArchive = (more=%v, err=%v), want (false, EOF)", more, err)
		}
	})
}
