package node

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/link"
	"github.com/Hebi8/hebi8XC/internal/sessions"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake/waketest"
)

// Two machines, each with its own agent sessions: either lists and reads
// the sessions of both, over the link, and keeps what it read for when the
// other one is switched off.
func TestSessionsOfAnotherNode(t *testing.T) {
	c := newClock()
	desk, laptop := sessionNode(t, c, "desk"), sessionNode(t, c, "laptop")
	desk.trustBoth(laptop)
	desk.wake.Put(waketest.Session{Key: "claude:a1", Agent: "claude", Title: "Fix the parser", Project: "parser",
		Path: "/home/alice/src/parser", UpdatedAt: 3000},
		waketest.Message{Role: "user", Text: "the parser drops the last token"},
		waketest.Message{Role: "assistant", Text: "found it: an off-by-one in the loop"})
	desk.wake.Put(waketest.Session{Key: "codex:b2", Agent: "codex", Title: "Write the docs", Project: "docs", UpdatedAt: 2000},
		waketest.Message{Role: "user", Text: "document the flags"})
	// Wake on desk also mirrors a third machine over SSH. That is not desk's to share.
	desk.wake.Put(waketest.Session{Key: "claude:otherbox:c3", Agent: "claude", Title: "From elsewhere", Host: "otherbox",
		UpdatedAt: 9000}, waketest.Message{Role: "user", Text: "not desk's session"})
	laptop.wake.Put(waketest.Session{Key: "claude:d4", Agent: "claude", Title: "Plan the trip", Project: "notes", UpdatedAt: 1000},
		waketest.Message{Role: "user", Text: "tickets"})

	laptop.static = []string{desk.addr}
	laptop.round()
	desk.round()
	ctx := context.Background()
	desk.sessions.Round(ctx)
	laptop.sessions.Round(ctx)
	desk.sessions.Round(ctx)

	want := []string{"desk/claude:a1 online", "desk/codex:b2 online", "laptop/claude:d4 online"}
	for _, n := range []*testNode{desk, laptop} {
		if got := refs(n.listing("")); !slices.Equal(got, want) {
			t.Errorf("%s lists %v, want %v", n.name, got, want)
		}
	}
	if got := refs(laptop.listing("node=desk&agent=claude&text=parser")); !slices.Equal(got, want[:1]) {
		t.Errorf("filtered listing = %v", got)
	}

	var r sessions.Reading
	if err := laptop.control("/v1/sessions/messages?node=desk&key=claude:a1", &r); err != nil {
		t.Fatal(err)
	}
	if r.From != "peer" || len(r.Messages) != 2 || r.Messages[1].Text != "found it: an off-by-one in the loop" ||
		r.Session.Title != "Fix the parser" || r.Session.ProjectPath != "/home/alice/src/parser" {
		t.Fatalf("reading over the link = %+v", r)
	}
	if err := desk.control("/v1/sessions/messages?node=desk&key=claude:a1&limit=1", &r); err != nil || r.From != "local" ||
		len(r.Messages) != 1 || r.Next == 0 {
		t.Errorf("desk reading its own session = %+v, %v", r, err)
	}

	// desk is switched off.
	synced := c.now()
	desk.Close()
	c.advance(OfflineAfter + time.Second)
	laptop.round()
	laptop.sessions.Round(ctx)

	l := laptop.listing("")
	if got := refs(l); !slices.Equal(got, []string{"desk/claude:a1 offline", "desk/codex:b2 offline", "laptop/claude:d4 online"}) {
		t.Errorf("with desk off, laptop lists %v", got)
	}
	for _, n := range l.Nodes {
		if n.Name == "desk" && (n.Online || n.SyncedAt == nil || !n.SyncedAt.Equal(synced) || n.Sessions != 2) {
			t.Errorf("desk in the listing = %+v, want offline and as of %v", n, synced)
		}
	}
	r = sessions.Reading{}
	if err := laptop.control("/v1/sessions/messages?node=desk&key=claude:a1", &r); err != nil {
		t.Fatal(err)
	}
	if r.From != "cache" || len(r.Messages) != 2 || r.CachedAt == nil || !r.CachedAt.Equal(synced) {
		t.Errorf("reading with desk off = from %q, %d messages, cached at %v", r.From, len(r.Messages), r.CachedAt)
	}
	err := laptop.control("/v1/sessions/messages?node=desk&key=codex:b2", &r)
	if err == nil || !strings.Contains(err.Error(), "desk is offline") ||
		!strings.Contains(err.Error(), "has not been read on this machine before") {
		t.Errorf("reading what was never read, with desk off: %v", err)
	}
	if strings.HasPrefix(err.Error(), "GET ") {
		t.Errorf("the error is not in plain words: %v", err)
	}
}

// Only nodes in the roster get at the sessions, and only at those of the
// machine itself.
func TestSessionsAreForRosterMembersOnly(t *testing.T) {
	c := newClock()
	desk, laptop, stranger := sessionNode(t, c, "desk"), sessionNode(t, c, "laptop"), sessionNode(t, c, "stranger")
	desk.trustBoth(laptop)
	stranger.trust(desk) // the stranger would like to; desk does not know it
	desk.wake.Put(waketest.Session{Key: "claude:a1", Agent: "claude", Title: "Private", UpdatedAt: 1},
		waketest.Message{Role: "user", Text: "private text"})
	desk.wake.Put(waketest.Session{Key: "claude:otherbox:c3", Agent: "claude", Host: "otherbox", UpdatedAt: 2},
		waketest.Message{Role: "user", Text: "mirrored text"})
	ctx := context.Background()
	desk.sessions.SyncLocal(ctx)

	for _, path := range []string{"/v1/sessions?after=0", "/v1/sessions/messages?key=claude:a1"} {
		var out json.RawMessage
		if _, err := stranger.client.Get(ctx, desk.addr, path, &out, sessions.MaxReply); !errors.Is(err, link.ErrRejected) {
			t.Errorf("stranger GET %s: err = %v, answer %s; want ErrRejected", path, err, out)
		}
		if _, err := laptop.client.Get(ctx, desk.addr, path, &out, sessions.MaxReply); err != nil ||
			!strings.Contains(string(out), "claude:a1") && !strings.Contains(string(out), "private text") {
			t.Errorf("laptop GET %s: %v, %s", path, err, out)
		}
		if strings.Contains(string(out), "otherbox") {
			t.Errorf("GET %s shows a session desk only mirrors: %s", path, out)
		}
	}

	// Not even a roster member reads what is not in the feed.
	for _, key := range []string{"claude:otherbox:c3", "claude:nope", "../../etc/passwd", "claude:a1' OR '1'='1"} {
		var out json.RawMessage
		_, err := laptop.client.Get(ctx, desk.addr, "/v1/sessions/messages?key="+url.QueryEscape(key), &out, sessions.MaxReply)
		var status *link.StatusError
		if !errors.As(err, &status) || status.Status != 404 {
			t.Errorf("key %q: err = %v, answer %s; want 404", key, err, out)
		}
	}

	// The control socket's routes are not on the link.
	var out json.RawMessage
	if _, err := laptop.client.Get(ctx, desk.addr, "/v1/peers", &out, sessions.MaxReply); err == nil {
		t.Errorf("the link answered a control route: %s", out)
	}
}

// An index this version cannot read turns the session module off for this
// machine, says so, and leaves the node as it is.
func TestUnknownIndexOnlyTurnsLocalSessionsOff(t *testing.T) {
	c := newClock()
	desk, laptop := sessionNode(t, c, "desk"), sessionNode(t, c, "laptop")
	desk.trustBoth(laptop)
	desk.wake.Put(waketest.Session{Key: "claude:a1", Agent: "claude", Title: "Unreadable here", UpdatedAt: 1})
	desk.wake.Exec(`ALTER TABLE sessions RENAME COLUMN host TO origin`) // a Wake from the future
	laptop.wake.Put(waketest.Session{Key: "claude:d4", Agent: "claude", Title: "Plan the trip", UpdatedAt: 2})

	laptop.static = []string{desk.addr}
	laptop.round()
	desk.round()
	if !desk.peer(laptop).Online || !laptop.peer(desk).Online {
		t.Fatal("the nodes are not connected")
	}
	ctx := context.Background()
	for range 2 {
		laptop.sessions.Round(ctx)
		desk.sessions.Round(ctx)
	}

	said := false
	for len(desk.logs) > 0 {
		if msg := <-desk.logs; strings.Contains(msg, "cannot make out the structure of the Wake index") {
			if said {
				t.Error("the same complaint was logged twice")
			}
			said = true
		}
	}
	if !said {
		t.Error("desk did not say that it cannot read its index")
	}
	for _, n := range []*testNode{desk, laptop} {
		if got := refs(n.listing("")); !slices.Equal(got, []string{"laptop/claude:d4 online"}) {
			t.Errorf("%s lists %v", n.name, got)
		}
	}
}

// An address may pass to another node of the same user. What comes from it
// then is not filed under the node that used to be there.
func TestSessionsFromTheWrongNodeAreRefused(t *testing.T) {
	c := newClock()
	desk, laptop, third := sessionNode(t, c, "desk"), sessionNode(t, c, "laptop"), sessionNode(t, c, "third")
	laptop.trustBoth(desk)
	laptop.trustBoth(third)
	third.wake.Put(waketest.Session{Key: "claude:t1", Agent: "claude", Title: "Third's", UpdatedAt: 1})
	laptop.static = []string{desk.addr, third.addr}
	laptop.round()
	ctx := context.Background()
	third.sessions.SyncLocal(ctx)

	var out json.RawMessage
	moved := sessions.Peer{ID: desk.id.ID, Name: "desk", Online: true, Addr: third.addr}
	if err := laptop.fetchFromPeer(ctx, moved, "/v1/sessions?after=0", &out); err == nil ||
		!strings.Contains(err.Error(), "another node") {
		t.Errorf("err = %v, want the answer refused", err)
	}
	right := sessions.Peer{ID: third.id.ID, Name: "third", Online: true, Addr: third.addr}
	if err := laptop.fetchFromPeer(ctx, right, "/v1/sessions?after=0", &out); err != nil {
		t.Errorf("fetching from the right node: %v", err)
	}
}

// The session module is told as soon as a peer can be read, and not again
// while nothing changes. A peer that called first cannot be read until its
// address is known, one round later.
func TestSessionRoundStartsWhenAPeerBecomesReadable(t *testing.T) {
	c := newClock()
	desk, laptop := sessionNode(t, c, "desk"), sessionNode(t, c, "laptop")
	desk.trustBoth(laptop)

	laptop.static = []string{desk.addr}
	laptop.round()
	if !laptop.kicked() {
		t.Error("laptop reached desk and its session module was not told")
	}
	if !desk.peer(laptop).Online || desk.kicked() {
		t.Error("desk only got a call; it has no address to read laptop's sessions from yet")
	}
	desk.round() // desk calls back
	if !desk.kicked() {
		t.Error("desk reached laptop and its session module was not told")
	}

	c.advance(Interval)
	laptop.round()
	desk.round()
	if laptop.kicked() || desk.kicked() {
		t.Error("told again although nothing changed")
	}

	desk.Close()
	c.advance(OfflineAfter + time.Second)
	laptop.round()
	c.advance(time.Hour)
	desk.boot(desk.addr)
	laptop.round()
	if !laptop.kicked() {
		t.Error("desk came back and laptop's session module was not told")
	}
}

// wake-cli hangs on one machine. It is stopped, the node says so, and the
// sessions of that machine and of its peers are read all the same.
func TestHangingWakeCLIDoesNotStopTheSessionRound(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the fake wake-cli is a shell script")
	}
	c := newClock()
	desk, laptop := sessionNode(t, c, "desk"), sessionNode(t, c, "laptop")
	desk.trustBoth(laptop)
	desk.wake.Put(waketest.Session{Key: "claude:a1", Agent: "claude", Title: "On desk", UpdatedAt: 2})
	laptop.wake.Put(waketest.Session{Key: "claude:d4", Agent: "claude", Title: "On the laptop", UpdatedAt: 1})

	bin := filepath.Join(t.TempDir(), "wake-cli")
	if err := os.WriteFile(bin, []byte("#!/bin/sh\nexec sleep 5\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	desk.sessions.Refresh = wake.CLI{Bin: bin, DB: desk.wake.Path, RefreshTimeout: 20 * time.Millisecond}.Refresh

	desk.static = []string{laptop.addr}
	desk.round()
	ctx := context.Background()
	laptop.sessions.SyncLocal(ctx)
	desk.sessions.Round(ctx)

	stopped := false
	for len(desk.logs) > 0 {
		if msg := <-desk.logs; strings.Contains(msg, "wake-cli refresh did not finish within 20ms") {
			stopped = true
		}
	}
	if !stopped {
		t.Error("desk did not say that it stopped wake-cli")
	}
	if got := refs(desk.listing("")); !slices.Equal(got, []string{"desk/claude:a1 online", "laptop/claude:d4 online"}) {
		t.Errorf("desk lists %v", got)
	}
}

// The page in a browser on this machine: nothing without the link from
// "h8c web"; with it, the same sessions the command line shows, of this
// machine and of its peers, and nothing else of the node.
func TestWebInterface(t *testing.T) {
	c := newClock()
	desk, addr := webNode(t, c, "desk")
	laptop := sessionNode(t, c, "laptop")
	desk.trustBoth(laptop)
	desk.wake.Put(waketest.Session{Key: "claude:a1", Agent: "claude", Title: "Fix the parser", Project: "parser",
		Path: "/home/alice/src/parser", UpdatedAt: 3000},
		waketest.Message{Role: "user", Text: "the parser drops the last token", Time: 2500},
		waketest.Message{Role: "assistant", Text: "found it"})
	laptop.wake.Put(waketest.Session{Key: "claude:d4", Agent: "claude", Title: "Plan the trip", Project: "notes", UpdatedAt: 1000},
		waketest.Message{Role: "user", Text: "tickets"})
	desk.static = []string{laptop.addr}
	desk.round()
	laptop.round()
	ctx := context.Background()
	laptop.sessions.Round(ctx)
	desk.sessions.Round(ctx)
	base := "http://" + addr

	// A browser that never got the link.
	stranger := browser(t)
	if code, body, _ := get(t, stranger, base+"/"); code != 401 || !strings.Contains(body, "h8c web") || strings.Contains(body, "parser") {
		t.Errorf("GET / without the link: %d\n%s", code, body)
	}
	for _, path := range []string{"/api/v1/sessions", "/api/v1/sessions/messages?node=desk&key=claude:a1"} {
		if code, body, _ := get(t, stranger, base+path); code != 401 || strings.Contains(body, "parser") {
			t.Errorf("GET %s without the link: %d %s", path, code, body)
		}
	}

	// The link from "h8c web".
	b := browser(t)
	code, _, head := get(t, b, base+"/?token="+webTestToken)
	if code != 303 || head.Get("Location") != "/" {
		t.Fatalf("opening the link: %d, Location %q", code, head.Get("Location"))
	}
	if code, body, _ := get(t, b, base+"/"); code != 200 || !strings.Contains(body, "/app.js") {
		t.Fatalf("the page after the link: %d", code)
	}

	// What the page asks.
	code, body, head := get(t, b, base+"/api/v1/sessions?limit=1")
	if code != 200 || !strings.HasPrefix(head.Get("Content-Type"), "application/json") {
		t.Fatalf("GET /api/v1/sessions: %d %s %s", code, head.Get("Content-Type"), body)
	}
	var l struct {
		Nodes    []map[string]any `json:"nodes"`
		Sessions []map[string]any `json:"sessions"`
		Next     string           `json:"next"`
	}
	if err := json.Unmarshal([]byte(body), &l); err != nil {
		t.Fatal(err)
	}
	if len(l.Nodes) != 2 || len(l.Sessions) != 1 || l.Next == "" {
		t.Fatalf("listing: %s", body)
	}
	for _, field := range []string{"id", "name", "online", "sessions", "protocol", "version"} {
		if _, ok := l.Nodes[1][field]; !ok {
			t.Errorf("a node lacks %q: %v", field, l.Nodes[1])
		}
	}
	if l.Nodes[0]["self"] != true || l.Nodes[1]["synced_at"] == nil {
		t.Errorf("nodes = %v", l.Nodes)
	}
	for _, field := range []string{"ref", "node_id", "node", "online", "key", "agent", "title", "project",
		"project_path", "created_at", "updated_at", "messages"} {
		if _, ok := l.Sessions[0][field]; !ok {
			t.Errorf("a session lacks %q: %v", field, l.Sessions[0])
		}
	}
	if l.Sessions[0]["title"] != "Fix the parser" {
		t.Errorf("first session = %v", l.Sessions[0])
	}
	code, body, _ = get(t, b, base+"/api/v1/sessions?limit=1&after="+l.Next)
	if code != 200 || !strings.Contains(body, "Plan the trip") || strings.Contains(body, "Fix the parser") {
		t.Errorf("the next page: %d %s", code, body)
	}

	code, body, _ = get(t, b, base+"/api/v1/sessions/messages?node="+desk.id.ID+"&key=claude:a1&limit=1")
	var r struct {
		Session  map[string]any   `json:"session"`
		Messages []map[string]any `json:"messages"`
		Next     float64          `json:"next"`
		From     string           `json:"from"`
	}
	if err := json.Unmarshal([]byte(body), &r); err != nil || code != 200 {
		t.Fatalf("reading: %d %s", code, body)
	}
	if r.From != "local" || len(r.Messages) != 1 || r.Next == 0 || r.Session["title"] != "Fix the parser" {
		t.Errorf("reading = %s", body)
	}
	for _, field := range []string{"id", "seq", "role", "time", "text"} {
		if _, ok := r.Messages[0][field]; !ok {
			t.Errorf("a message lacks %q: %v", field, r.Messages[0])
		}
	}
	// A session of the peer, over the link between the nodes.
	if code, body, _ := get(t, b, base+"/api/v1/sessions/messages?node="+laptop.id.ID+"&key=claude:d4"); code != 200 ||
		!strings.Contains(body, `"from":"peer"`) || !strings.Contains(body, "tickets") {
		t.Errorf("reading a session of the peer: %d %s", code, body)
	}
	// What cannot be read says why, in words.
	if code, body, _ := get(t, b, base+"/api/v1/sessions/messages?node=desk&key=claude:nope"); code != 404 ||
		!strings.Contains(body, "no such session") {
		t.Errorf("a session that is not there: %d %s", code, body)
	}

	// The control socket has more than the page gets.
	for _, path := range []string{"/api/v1/sessions/export", "/api/v1/status", "/api/v1/peers", "/api/v1/refresh", "/api/v1/roster/refresh", "/v1/sessions", "/v1/hello"} {
		if code, body, _ := get(t, b, base+path); code != 404 {
			t.Errorf("GET %s: %d %s", path, code, body)
		}
	}
	resp, err := b.Post(base+"/api/v1/sessions", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("POST: %d", resp.StatusCode)
	}

	// The peer link does not serve the page, and the page's port is not a peer link.
	var out json.RawMessage
	if _, err := laptop.client.Get(ctx, desk.addr, "/api/v1/sessions", &out, sessions.MaxReply); err == nil {
		t.Errorf("the peer link answered a page request: %s", out)
	}
}

func TestNodeWithoutWebInterface(t *testing.T) {
	a := sessionNode(t, newClock(), "desk")
	if st := a.status(); st.Web != "" {
		t.Errorf("status says the web interface is at %q", st.Web)
	}
}

func TestDarkWakeInboundHelloDoesNotExposeStaleAddr(t *testing.T) {
	c := newClock()
	desk, laptop := sessionNode(t, c, "desk"), sessionNode(t, c, "laptop")
	desk.trustBoth(laptop)
	laptop.wake.Put(waketest.Session{Key: "claude:s1", Agent: "claude", Title: "Sleepy work", UpdatedAt: 1000},
		waketest.Message{Role: "user", Text: "hello before sleep"})

	// Outbound probe remembers laptop's address in peers.json and exposes it to sessions.
	desk.static = []string{laptop.addr}
	desk.round()
	if !desk.kicked() {
		t.Fatal("initial outbound probe did not wake sessions")
	}
	if sp := desk.sessionPeers(); len(sp) != 1 || !sp[0].Online || sp[0].Addr != laptop.addr {
		t.Fatalf("after initial probe: sessionPeers = %+v", sp)
	}

	// Restart desk with persisted peers.json; DarkWake inbound-only hello keeps
	// Online=true and historical Addrs, but MUST NOT expose stale Addr, kick sessions, or dial.
	laptop.Close()
	desk.static = nil
	desk.restart()
	deadPort := newDeadEnd(t).port()
	laptop.boot("127.0.0.1:0")
	laptop.sendHello(desk, deadPort)
	desk.noteReadable()

	if p := desk.peer(laptop); !p.Online || len(p.Addrs) != 1 {
		t.Fatalf("after DarkWake hello: peer = %+v, want Online=true with historical addr", p)
	}
	if sp := desk.sessionPeers(); len(sp) != 1 || !sp[0].Online || sp[0].Addr != "" {
		t.Fatalf("after DarkWake hello: sessionPeers = %+v, want Online=true Addr=\"\"", sp)
	}
	if desk.kicked() {
		t.Fatal("DarkWake inbound-only hello erroneously fired sessionsKick")
	}
	var dialed int
	origFetch := desk.sessions.Fetch
	desk.sessions.Fetch = func(ctx context.Context, p sessions.Peer, path string, out any) error {
		dialed++
		return origFetch(ctx, p, path, out)
	}
	desk.sessions.Round(context.Background())
	desk.sessions.Fetch = origFetch
	if dialed != 0 {
		t.Fatalf("sessions.Round dialed %d times for inbound-only DarkWake peer", dialed)
	}

	// Advertising a reachable port and completing an outbound probe restores Addr & sessionsKick.
	_, portStr, _ := net.SplitHostPort(laptop.addr)
	laptopPort, _ := strconv.Atoi(portStr)
	laptop.sendHello(desk, laptopPort)
	desk.round()
	if sp := desk.sessionPeers(); len(sp) != 1 || !sp[0].Online || sp[0].Addr != laptop.addr || !desk.kicked() {
		t.Fatalf("after outbound probe: sessionPeers = %+v, want Addr=%s and sessionsKick", sp, laptop.addr)
	}
}
