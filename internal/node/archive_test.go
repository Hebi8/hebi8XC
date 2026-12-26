package node

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/control"
	"github.com/Hebi8/hebi8XC/internal/identity"
	"github.com/Hebi8/hebi8XC/internal/link"
	"github.com/Hebi8/hebi8XC/internal/roster"
	"github.com/Hebi8/hebi8XC/internal/sessions"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake/waketest"
)

func TestArchiveNodeEndToEndOfflineRelayAndForget(t *testing.T) {
	c := newClock()
	ctx := context.Background()

	desk := sessionNode(t, c, "desk")
	laptop := sessionNode(t, c, "laptop")
	laptop.web = true
	laptop.restart()

	// Pure archive node with no Wake database on disk (ErrNoIndex).
	arch := &testNode{t: t, dir: t.TempDir(), clock: c, name: "archive", logs: make(chan string, 128)}
	archStore, err := sessions.OpenStore(filepath.Join(arch.dir, SessionsFile), c.now)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { archStore.Close() })
	arch.boot("127.0.0.1:0")
	// Attach pure-archive service with missing Wake db path and restart cleanly.
	missingWake := wake.Open(filepath.Join(arch.dir, "missing-wake.db"))
	t.Cleanup(missingWake.Close)
	arch.sessions = &sessions.Service{
		Self:    sessions.Peer{ID: arch.id.ID, Name: "archive", Archive: true},
		Archive: true,
		Store:   archStore,
		Source:  &sessions.Combined{Wake: missingWake},
		Now:     c.now,
		Log:     arch.logger(),
	}
	arch.restart()

	// Trust pairwise: desk <-> archive, laptop <-> archive (laptop never trusts/contacts desk directly!).
	desk.trust(arch)
	arch.trust(desk)
	laptop.trust(arch)
	arch.trust(laptop)

	desk.wake.Put(waketest.Session{Key: "claude:work", Agent: "claude", Title: "Offline work", Project: "core",
		Path: "/home/alice/src/core", UpdatedAt: 1791803600000},
		waketest.Message{Role: "user", Text: "investigate the archive relay", Time: 1791803500000},
		waketest.Message{Role: "assistant", Text: "fixed the archive relay bug", Time: 1791803600000})
	desk.wake.Put(waketest.Session{Key: "claude:secret", Agent: "claude", Title: "Private draft", Project: "notes",
		Path: "/home/alice/notes", UpdatedAt: 1791803700000},
		waketest.Message{Role: "user", Text: "secret password draft", Time: 1791803700000})

	// Check hello JSON: light node omits "archive", archive node includes "archive":true.
	lightHello, _ := json.Marshal(desk.info())
	if strings.Contains(string(lightHello), `"archive"`) {
		t.Fatalf("light node hello contains archive field: %s", lightHello)
	}
	archHello, _ := json.Marshal(arch.info())
	if !strings.Contains(string(archHello), `"archive":true`) {
		t.Fatalf("archive node hello lacks archive:true: %s", archHello)
	}

	// Connect desk <-> archive and mirror eagerly over mTLS.
	arch.static = []string{desk.addr}
	arch.round()
	desk.round()
	desk.sessions.Round(ctx)
	arch.sessions.Round(ctx)

	if st := arch.status(); !st.Archive {
		t.Fatalf("archive status = %+v", st)
	}
	if p := desk.peer(arch); !p.Archive {
		t.Fatalf("desk did not record archive role of peer: %+v", p)
	}
	// Pure archive node has 0 local sessions and no unshared note.
	al := arch.listing("")
	for _, n := range al.Nodes {
		if n.Self && (n.Note != "" || n.Sessions != 0 || !n.Archive) {
			t.Fatalf("pure archive self listing = %+v", n)
		}
	}

	// Shut desk down completely BEFORE laptop ever joins!
	desk.Close()

	// Connect laptop <-> archive only.
	laptop.static = []string{arch.addr}
	laptop.round()
	arch.round()
	laptop.sessions.Round(ctx)

	// Laptop lists desk's sessions via archive relay.
	ll := laptop.listing("")
	gotRefs := refs(ll)
	if !slices.Contains(gotRefs, "desk/claude:work offline") || !slices.Contains(gotRefs, "desk/claude:secret offline") {
		t.Fatalf("laptop listing via archive = %v", gotRefs)
	}

	// Laptop reads desk/claude:work via archive relay over mTLS.
	var reading sessions.Reading
	if err := laptop.control("/v1/sessions/messages?node=desk&key=claude:work", &reading); err != nil {
		t.Fatalf("laptop read via archive: %v", err)
	}
	if reading.From != "archive" || len(reading.Messages) != 2 || reading.Messages[1].Text != "fixed the archive relay bug" {
		t.Fatalf("reading via archive = %+v", reading)
	}

	// Laptop searches desk via archive relay over mTLS.
	var sr sessions.SearchResult
	if err := laptop.control("/v1/sessions/search?q=relay&node=desk", &sr); err != nil {
		t.Fatalf("laptop search via archive: %v", err)
	}
	if len(sr.Hits) != 2 || len(sr.Nodes) != 1 || sr.Nodes[0].Searched != "archive" || sr.Nodes[0].Partial {
		t.Fatalf("search via archive = %+v", sr)
	}

	// Web interface must reject forget (not exposed on ReadRoutes; POST is 405).
	webClient := &http.Client{}
	req, _ := http.NewRequest(http.MethodPost, "http://"+laptop.webAddr()+"/api/v1/sessions/forget?node=desk&key=claude:secret", nil)
	req.Header.Set("Authorization", "Bearer "+webTestToken)
	resp, err := webClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("web POST forget status = %d, want 405", resp.StatusCode)
	}

	// Control socket POST /v1/sessions/forget purges claude:secret on laptop and forwards to archive over mTLS!
	var fres sessions.ForgetResult
	if err := control.Dial(filepath.Join(laptop.dir, ControlSocket)).PostJSON(ctx, "/v1/sessions/forget?key=claude:secret", &fres); err != nil {
		t.Fatalf("control forget: %v", err)
	}
	if fres.Ref != "desk/claude:secret" || len(fres.Errors) != 0 {
		t.Fatalf("forget result = %+v", fres)
	}
	for _, tn := range []*testNode{laptop, arch} {
		if got := refs(tn.listing("")); slices.Contains(got, "desk/claude:secret offline") {
			t.Fatalf("%s still lists forgotten session: %v", tn.id.Name, got)
		}
	}
}

func startPureArchiveNode(t *testing.T, c *clock, name string) *testNode {
	t.Helper()
	arch := &testNode{t: t, dir: t.TempDir(), clock: c, name: name, logs: make(chan string, 128)}
	archStore, err := sessions.OpenStore(filepath.Join(arch.dir, SessionsFile), c.now)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { archStore.Close() })
	arch.boot("127.0.0.1:0")
	missingWake := wake.Open(filepath.Join(arch.dir, "missing-wake.db"))
	t.Cleanup(missingWake.Close)
	arch.sessions = &sessions.Service{
		Self:    sessions.Peer{ID: arch.id.ID, Name: name, Archive: true},
		Archive: true,
		Store:   archStore,
		Source:  &sessions.Combined{Wake: missingWake},
		Now:     c.now,
		Log:     arch.logger(),
	}
	arch.restart()
	return arch
}

func TestOneWayFirewalledArchivePushEndToEnd(t *testing.T) {
	c := newClock()
	ctx := context.Background()

	desk := sessionNode(t, c, "desk")
	laptop := sessionNode(t, c, "laptop")
	noHello := startNode(t, c)
	arch := startPureArchiveNode(t, c, "archive")

	// Pairwise trust with archive only (laptop never trusts/dials desk).
	desk.trust(arch)
	arch.trust(desk)
	laptop.trust(arch)
	arch.trust(laptop)
	noHello.trust(arch)
	arch.trust(noHello)

	// A trusted node that has NOT sent POST /v1/hello yet must get 409 "say hello first".
	var probeState map[string]any
	_, err := noHello.client.Get(ctx, arch.addr, "/v1/archive/push/state", &probeState, sessions.MaxReply)
	var st *link.StatusError
	if !errors.As(err, &st) || st.Status != http.StatusConflict || !strings.Contains(st.Message, "say hello first") {
		t.Fatalf("push/state before hello = %v, want 409 say hello first", err)
	}

	// Put a large (>64 KiB, multi-message) structured Wake session with tool call output
	// AND a plain text-only session on desk.
	bigText := strings.Repeat("x", 90<<10) // > link.MaxMessage (64 KiB) to exercise MaxPushMessage!
	desk.wake.Put(waketest.Session{Key: "codex:pushwork", Agent: "codex", Title: "One-way push work", Project: "core",
		Path: "/home/alice/src/core", UpdatedAt: 1791804000000},
		waketest.Message{Role: "user", Text: "run checks across the one-way firewall", Time: 1791803900000},
		waketest.Message{Role: "assistant", Text: bigText, Time: 1791804000000})
	desk.wake.Structure("codex:pushwork", 1, sessions.Message{Text: "run checks across the one-way firewall"})
	desk.wake.Structure("codex:pushwork", 2, sessions.Message{
		Text:     bigText,
		Thinking: "pushing structured output",
		Calls: []sessions.Call{{
			Call:   "c1",
			Tool:   "Bash",
			Input:  "go test ./...",
			Output: "OK: oneway_mtls_output_sentinel",
			Files:  []sessions.File{{Path: "/home/alice/src/core/push.go", Op: "change"}},
		}},
	})
	desk.wake.Put(waketest.Session{Key: "claude:plain", Agent: "claude", Title: "Legacy plain", Project: "notes",
		Path: "/home/alice/notes", UpdatedAt: 1791803800000},
		waketest.Message{Role: "user", Text: "plain text only", Time: 1791803800000})

	// One-way connectivity: ONLY desk dials archive! Archive never dials desk,
	// so arch's peer table records desk as Online with zero reachable Addrs.
	desk.static = []string{arch.addr}
	desk.round()

	pDesk := arch.peer(desk)
	if !pDesk.Online || len(pDesk.Addrs) != 0 {
		t.Fatalf("archive peer view of one-way desk = %+v, want Online=true Addrs=[]", pDesk)
	}

	// Desk pushes feed & transcripts outbound to archive over real mTLS.
	desk.sessions.Round(ctx)

	// Archive now lists desk as synced (not "not read yet") with both sessions!
	al := arch.listing("")
	var deskNode *sessions.Node
	for i := range al.Nodes {
		if al.Nodes[i].ID == desk.id.ID {
			deskNode = &al.Nodes[i]
		}
	}
	if deskNode == nil || !deskNode.Online || deskNode.SyncedAt == nil || deskNode.Sessions != 2 {
		t.Fatalf("archive node entry for one-way desk = %+v, want Online=true SyncedAt!=nil Sessions=2", deskNode)
	}

	// Shut desk down before laptop connects!
	desk.Close()

	// Laptop connects only to archive, pulls archive feed, reads and searches desk!
	laptop.static = []string{arch.addr}
	laptop.round()
	laptop.sessions.Round(ctx)

	var reading sessions.Reading
	if err := laptop.control("/v1/sessions/messages?node=desk&key=codex:pushwork", &reading); err != nil {
		t.Fatalf("laptop read pushed session via archive: %v", err)
	}
	if reading.From != "archive" || reading.Stale || len(reading.Messages) != 2 || len(reading.Messages[1].Text) != len(bigText) ||
		len(reading.Messages[1].Calls) != 1 || reading.Messages[1].Calls[0].Output != "OK: oneway_mtls_output_sentinel" {
		t.Fatalf("laptop reading via archive = from:%q stale:%v msgs:%d len1:%d calls:%+v",
			reading.From, reading.Stale, len(reading.Messages), len(reading.Messages[1].Text), reading.Messages[1].Calls)
	}

	// calls[].output search on laptop via archive relay over real mTLS!
	var sr sessions.SearchResult
	if err := laptop.control("/v1/sessions/search?q=oneway_mtls_output_sentinel&node=desk&tool=Bash", &sr); err != nil {
		t.Fatalf("laptop search pushed call output via archive: %v", err)
	}
	if len(sr.Hits) != 1 || sr.Hits[0].Key != "codex:pushwork" || len(sr.Nodes) != 1 || sr.Nodes[0].Searched != "archive" || sr.Nodes[0].Partial {
		t.Fatalf("laptop search via archive = %+v", sr)
	}
}

func TestArchivePushRollingUpgrade404OverMTLS(t *testing.T) {
	c := newClock()
	ctx := context.Background()

	desk := sessionNode(t, c, "desk")
	desk.logs = make(chan string, 128)
	desk.restart()

	// Stand up a fake older --archive server over real mTLS: advertises archive:true
	// in /v1/hello and serves /v1/archive/sessions, but returns 404 on /v1/archive/push/*.
	oldID, err := identity.Load(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	oldID.Name = "old-archive"
	if _, err := desk.roster.Add(oldID.Public(), oldID.Name); err != nil {
		t.Fatal(err)
	}
	trusted, err := roster.OpenFile(filepath.Join(t.TempDir(), "trusted_keys"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := trusted.Add(desk.id.Public(), desk.id.Name); err != nil {
		t.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/hello", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(Info{ID: oldID.ID, Name: oldID.Name, Port: 4892, Protocol: Protocol, Archive: true})
	})
	mux.HandleFunc("GET /v1/sessions", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"epoch":"oldarch","changes":[],"more":false}`))
	})
	mux.HandleFunc("GET /v1/archive/sessions", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"epoch":"oldarch","changes":[],"more":false}`))
	})
	srv, err := link.NewServer(&link.Auth{Key: oldID.Key, Roster: trusted, User: "me"}, mux)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.ServeTLS(ln, "", "")
	t.Cleanup(func() { srv.Close() })

	desk.wake.Put(waketest.Session{Key: "claude:s1", Agent: "claude", Title: "Work", Project: "core",
		Path: "/home/alice/core", UpdatedAt: 1791803600000},
		waketest.Message{Role: "user", Text: "hello", Time: 1791803600000})

	desk.static = []string{ln.Addr().String()}
	desk.round()
	// Drain initial "peer online" / "sharing" info logs before checking push rounds.
	for len(desk.logs) > 0 {
		<-desk.logs
	}

	desk.sessions.Round(ctx)
	desk.sessions.Round(ctx)
	if desk.sessions.PushMore() {
		t.Fatal("PushMore = true against 404 old archive peer")
	}
	for len(desk.logs) > 0 {
		if msg := <-desk.logs; strings.Contains(msg, "push") || strings.Contains(msg, "404") {
			t.Fatalf("old archive 404 logged unexpectedly: %s", msg)
		}
	}
}

func TestSessionsLoopContinuationDelayOnPushMore(t *testing.T) {
	c := newClock()
	desk := sessionNode(t, c, "desk")
	arch := startPureArchiveNode(t, c, "archive")
	desk.trust(arch)
	arch.trust(desk)

	// Put 55 sessions on desk (> default 50 per-round push cap) so round 1 sets PushMore=true.
	for i := range 55 {
		key := "claude:s" + string(rune('a'+i/26)) + string(rune('a'+i%26))
		desk.wake.Put(waketest.Session{Key: key, Agent: "claude", Title: key, Project: "p",
			Path: "/home/alice/p", UpdatedAt: int64(1791800000000 + i*1000)},
			waketest.Message{Role: "user", Text: "body " + key, Time: int64(1791800000000 + i*1000)})
	}
	desk.static = []string{arch.addr}
	desk.round()

	afterCalls := make(chan time.Duration, 4)
	release := make(chan time.Time, 4)
	desk.after = func(d time.Duration) <-chan time.Time {
		afterCalls <- d
		return release
	}
	roundDone := make(chan struct{}, 4)
	origFetch := desk.sessions.Fetch
	desk.sessions.Fetch = func(ctx context.Context, p sessions.Peer, path string, out any) error {
		err := origFetch(ctx, p, path, out)
		if strings.HasPrefix(path, "/v1/archive/sessions") {
			roundDone <- struct{}{}
		}
		return err
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		desk.sessionsLoop(ctx)
	}()

	// Round 1 finishes with PushMore=true and requests n.after(pushContinueDelay).
	<-roundDone
	select {
	case d := <-afterCalls:
		if d != pushContinueDelay {
			cancel()
			<-done
			t.Fatalf("continuation delay = %v, want %v", d, pushContinueDelay)
		}
	case <-time.After(10 * time.Second):
		cancel()
		<-done
		t.Fatal("timed out waiting for sessionsLoop continuation timer")
	}

	// Firing the continuation timer runs round 2, which pushes the remaining 5 sessions
	// and clears PushMore=false without requesting another continuation timer.
	release <- c.now()
	select {
	case <-roundDone:
	case <-time.After(10 * time.Second):
		cancel()
		<-done
		t.Fatal("timed out waiting for continuation round to complete")
	}
	cancel()
	<-done

	if desk.sessions.PushMore() {
		t.Fatal("PushMore = true after continuation round pushed remaining sessions")
	}
	if _, ok, err := arch.sessions.Store.Cached(context.Background(), desk.id.ID, "claude:saa"); err != nil || !ok {
		t.Fatalf("oldest session claude:saa not cached after continuation round: ok=%v err=%v", ok, err)
	}
	if len(afterCalls) != 0 {
		t.Fatalf("unexpected extra continuation timer scheduled after completion")
	}
}

// If an archive's address passes to another trusted archive node that has not
// received hello yet, the new peer answers 409 "say hello first" after TLS
// authentication. fetchFromPeer and postToPeer must report ErrWrongPeer rather
// than letting HTTP 409 mask the identity mismatch and causing PushArchive to
// keep pushing and return (false, nil).
func TestArchivePushAddressTakeoverReturnsWrongPeer(t *testing.T) {
	c := newClock()
	ctx := context.Background()

	desk := sessionNode(t, c, "desk")
	arch1 := startPureArchiveNode(t, c, "archive-1")
	arch2 := startPureArchiveNode(t, c, "archive-2")

	// Mutual trust between desk and both archive nodes (same user roster).
	for _, arch := range []*testNode{arch1, arch2} {
		desk.trust(arch)
		arch.trust(desk)
	}

	desk.wake.Put(waketest.Session{Key: "claude:s1", Agent: "claude", Title: "First", Project: "p",
		Path: "/home/alice/p", UpdatedAt: 1791803600000},
		waketest.Message{Role: "user", Text: "first body", Time: 1791803600000})
	desk.wake.Put(waketest.Session{Key: "claude:s2", Agent: "claude", Title: "Second", Project: "p",
		Path: "/home/alice/p", UpdatedAt: 1791803700000},
		waketest.Message{Role: "user", Text: "second body", Time: 1791803700000})
	desk.sessions.SyncLocal(ctx)

	// Desk only exchanges hello with arch1; arch2 has never seen desk's hello
	// and therefore replies 409 "say hello first" to /v1/archive/push/*.
	desk.static = []string{arch1.addr}
	desk.round()

	moved := sessions.Peer{
		ID:       arch1.id.ID,
		Name:     arch1.id.Name,
		Online:   true,
		Addr:     arch2.addr,
		Protocol: Protocol,
		Archive:  true,
	}

	// Direct GET and POST to the taken-over address must both surface ErrWrongPeer
	// even though arch2 answers HTTP 409 after the mTLS handshake.
	var stateOut map[string]any
	if err := desk.fetchFromPeer(ctx, moved, "/v1/archive/push/state", &stateOut); !errors.Is(err, link.ErrWrongPeer) {
		t.Fatalf("fetchFromPeer on moved archive = %v, want ErrWrongPeer", err)
	}
	var msgOut map[string]any
	if err := desk.postToPeer(ctx, moved, "/v1/archive/push/messages", map[string]any{}, &msgOut); !errors.Is(err, link.ErrWrongPeer) {
		t.Fatalf("postToPeer on moved archive = %v, want ErrWrongPeer", err)
	}

	// Simulate takeover happening mid-PushArchive right after arch1 accepted the
	// feed: /v1/archive/push/messages hits arch2 over real loopback mTLS!
	origPost := desk.sessions.Post
	var msgPosts int
	desk.sessions.Post = func(ctx context.Context, p sessions.Peer, path string, in, out any) error {
		if path == "/v1/archive/push/messages" {
			msgPosts++
			p.Addr = arch2.addr
		}
		return origPost(ctx, p, path, in, out)
	}
	t.Cleanup(func() { desk.sessions.Post = origPost })

	arch1Peer := sessions.Peer{
		ID:       arch1.id.ID,
		Name:     arch1.id.Name,
		Online:   true,
		Addr:     arch1.addr,
		Protocol: Protocol,
		Archive:  true,
	}
	more, err := desk.sessions.PushArchive(ctx, arch1Peer)
	if more || !errors.Is(err, link.ErrWrongPeer) {
		t.Fatalf("PushArchive after address takeover = (more=%v, err=%v), want (false, ErrWrongPeer)", more, err)
	}
	if msgPosts != 1 {
		t.Fatalf("message POST attempts after takeover = %d, want immediate abort on 1st attempt", msgPosts)
	}

	// Pre-handshake dial errors (no peer key) must remain transport errors, not ErrWrongPeer.
	dead := newDeadEnd(t)
	unreachable := arch1Peer
	unreachable.Addr = dead.ln.Addr().String()
	if err := desk.fetchFromPeer(ctx, unreachable, "/v1/archive/push/state", &stateOut); err == nil || errors.Is(err, link.ErrWrongPeer) {
		t.Fatalf("fetchFromPeer on dead listener = %v, want transport error (not ErrWrongPeer)", err)
	}
}
