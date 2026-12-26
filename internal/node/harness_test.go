package node

import (
	"context"
	"crypto/ed25519"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/cookiejar"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/control"
	"github.com/Hebi8/hebi8XC/internal/discovery"
	"github.com/Hebi8/hebi8XC/internal/github"
	"github.com/Hebi8/hebi8XC/internal/github/githubtest"
	"github.com/Hebi8/hebi8XC/internal/identity"
	"github.com/Hebi8/hebi8XC/internal/peers"
	"github.com/Hebi8/hebi8XC/internal/roster"
	"github.com/Hebi8/hebi8XC/internal/sessions"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake/waketest"
)

const webTestToken = "feedfacefeedfacefeedfacefeedfacefeedfacefeedfacefeedfacefeedface"

// clock is the only source of time in these tests: nothing sleeps, rounds
// are run by hand and time moves when a test says so.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock {
	return &clock{t: time.Date(2026, 10, 11, 12, 0, 0, 0, time.UTC)}
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// testNode is a node on loopback with its own data directory. static is
// its list of manually entered addresses and may change between rounds.
type testNode struct {
	*Node
	t      *testing.T
	dir    string
	clock  *clock
	addr   string
	id     *identity.Identity
	roster *roster.File
	static []string
	extra  []discovery.Source

	// A node that is logged in to GitHub has an account on a fake GitHub
	// and the remote roster that reads from it.
	github  *githubtest.Server
	account int64
	login   string
	remote  *roster.GitHub

	logs chan string // messages the node logs, if a test wants to follow them

	// A node with a session index has a fake Wake database and the
	// session module that reads it.
	name     string // instead of the host name
	wake     *waketest.DB
	sessions *sessions.Service
	web      bool // with the web interface, opened by webTestToken
}

func startNode(t *testing.T, c *clock, extra ...discovery.Source) *testNode {
	t.Helper()
	tn := &testNode{t: t, dir: t.TempDir(), clock: c, extra: extra}
	tn.boot("127.0.0.1:0")
	return tn
}

// sessionNode starts a node called name whose machine has a Wake index.
func sessionNode(t *testing.T, c *clock, name string) *testNode {
	t.Helper()
	tn := &testNode{t: t, dir: t.TempDir(), clock: c, name: name, logs: make(chan string, 256)}
	tn.wake = waketest.New(t, t.TempDir())
	tn.boot("127.0.0.1:0")
	return tn
}

// webNode starts a node with a session index and the web interface on a
// port of its own, and returns the address of the interface.
func webNode(t *testing.T, c *clock, name string) (*testNode, string) {
	t.Helper()
	tn := &testNode{t: t, dir: t.TempDir(), clock: c, name: name, logs: make(chan string, 256), web: true}
	tn.wake = waketest.New(t, t.TempDir())
	tn.boot("127.0.0.1:0")
	return tn, tn.status().Web
}

// boot starts the node from whatever its data directory holds.
func (tn *testNode) boot(listen string) {
	t := tn.t
	t.Helper()
	var err error
	if tn.id, err = identity.Load(tn.dir); err != nil {
		t.Fatal(err)
	}
	if tn.name != "" {
		tn.id.Name = tn.name
	}
	if tn.wake != nil {
		store, err := sessions.OpenStore(filepath.Join(tn.dir, SessionsFile), tn.clock.now)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { store.Close() })
		index := wake.Open(tn.wake.Path)
		index.Log = tn.logger()
		t.Cleanup(index.Close)
		tn.sessions = &sessions.Service{
			Self:   sessions.Peer{ID: tn.id.ID, Name: tn.id.Name},
			Store:  store,
			Source: index,
			Now:    tn.clock.now,
			Log:    tn.logger(),
		}
	}
	if tn.roster, err = roster.OpenFile(filepath.Join(tn.dir, RosterFile)); err != nil {
		t.Fatal(err)
	}
	table, err := peers.Load(filepath.Join(tn.dir, PeersFile), tn.clock.now, OfflineAfter)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		t.Fatal(err)
	}
	ctl, err := control.Listen(filepath.Join(tn.dir, ControlSocket))
	if err != nil {
		t.Fatal(err)
	}
	tn.addr = ln.Addr().String()
	cfg := Config{User: "me"}
	if tn.github != nil {
		tn.remote, err = roster.OpenGitHub(filepath.Join(tn.dir, GitHubRosterFile), tn.github.Client(), tn.login, tn.clock.now)
		if err != nil {
			t.Fatal(err)
		}
		cfg = Config{User: github.Account{ID: tn.account}.User(), Remote: tn.remote}
	}
	var webLn net.Listener
	if tn.web {
		if webLn, err = net.Listen("tcp", "127.0.0.1:0"); err != nil {
			t.Fatal(err)
		}
	}
	tn.Node, err = New(Config{
		Web:      webLn,
		WebToken: webTestToken,
		Identity: tn.id,
		User:     cfg.User,
		Local:    tn.roster,
		Remote:   cfg.Remote,
		Sessions: tn.sessions,
		Table:    table,
		Sources: append([]discovery.Source{
			discovery.Func(discovery.Remembered, table.Addrs),
			discovery.Func(discovery.Static, func() []string { return tn.static }),
		}, tn.extra...),
		Listener: ln,
		Control:  ctl,
		Now:      tn.clock.now,
		Log:      tn.logger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	tn.Start()
	t.Cleanup(tn.Close)
}

func (tn *testNode) logger() *slog.Logger {
	if tn.logs == nil {
		return slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return slog.New(logToChan(tn.logs))
}

// logToChan is a log handler that hands every message from Info up to a test.
type logToChan chan string

func (h logToChan) Enabled(_ context.Context, level slog.Level) bool { return level >= slog.LevelInfo }
func (h logToChan) WithAttrs([]slog.Attr) slog.Handler               { return h }
func (h logToChan) WithGroup(string) slog.Handler                    { return h }
func (h logToChan) Handle(_ context.Context, r slog.Record) error {
	h <- r.Message
	return nil
}

func (tn *testNode) restart() {
	tn.Close()
	tn.boot(tn.addr)
}

func (tn *testNode) trust(other *testNode) {
	tn.t.Helper()
	if _, err := tn.roster.Add(other.id.Public(), other.id.Name); err != nil {
		tn.t.Fatal(err)
	}
}

func (tn *testNode) trustBoth(other *testNode) {
	tn.t.Helper()
	tn.trust(other)
	other.trust(tn)
}

func (tn *testNode) round() { tn.Round(context.Background()) }

// control asks the node what a tool on its machine would ask it.
func (tn *testNode) control(path string, out any) error {
	return control.Dial(filepath.Join(tn.dir, ControlSocket)).Get(context.Background(), path, out)
}

// peers asks the node the way the CLI does, through the control socket.
func (tn *testNode) peers() []peers.Peer {
	tn.t.Helper()
	var list []peers.Peer
	if err := tn.control("/v1/peers", &list); err != nil {
		tn.t.Fatal(err)
	}
	return list
}

func (tn *testNode) peer(other *testNode) peers.Peer {
	tn.t.Helper()
	list := tn.peers()
	if len(list) != 1 || list[0].ID != other.id.ID {
		tn.t.Fatalf("peers = %+v, want exactly node %s", list, other.id.ID)
	}
	return list[0]
}

func (tn *testNode) listing(query string) sessions.Listing {
	tn.t.Helper()
	var l sessions.Listing
	if err := tn.control("/v1/sessions?"+query, &l); err != nil {
		tn.t.Fatal(err)
	}
	return l
}

func (tn *testNode) sendHello(to *testNode, port int) {
	tn.t.Helper()
	var reply Info
	info := Info{ID: tn.id.ID, Name: tn.id.Name, Port: port, Protocol: Protocol}
	if _, err := tn.client.Call(context.Background(), to.addr, http.MethodPost, "/v1/hello", info, &reply); err != nil {
		tn.t.Fatalf("hello(port=%d) to %s failed: %v", port, to.id.Name, err)
	}
}

func (tn *testNode) kicked() bool {
	select {
	case <-tn.sessionsKick:
		return true
	default:
		return false
	}
}

func pair(t *testing.T) (a, b *testNode, c *clock) {
	t.Helper()
	c = newClock()
	a, b = startNode(t, c), startNode(t, c)
	a.trustBoth(b)
	return a, b, c
}

func refs(l sessions.Listing) []string {
	var out []string
	for _, s := range l.Sessions {
		state := "online"
		if !s.Online {
			state = "offline"
		}
		out = append(out, s.Ref+" "+state)
	}
	slices.Sort(out)
	return out
}

// deadEnd is an address that accepts connections and hangs up, like a
// machine that runs something else on the port. It counts the attempts.
type deadEnd struct {
	ln    net.Listener
	count atomic.Int32
}

func newDeadEnd(t *testing.T) *deadEnd {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	d := &deadEnd{ln: ln}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			// Count before hanging up: the prober only sees the failure
			// after the close, so its round ends after the count is in.
			d.count.Add(1)
			conn.Close()
		}
	}()
	t.Cleanup(func() { ln.Close() })
	return d
}

func (d *deadEnd) port() int {
	return d.ln.Addr().(*net.TCPAddr).Port
}

// browser is an HTTP client that keeps cookies and does not follow
// redirects by itself, to look at each step.
func browser(t *testing.T) *http.Client {
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	return &http.Client{Jar: jar, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
}

func get(t *testing.T, c *http.Client, url string) (int, string, http.Header) {
	t.Helper()
	resp, err := c.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(body), resp.Header
}

type blockingSessionsSource struct {
	syncStarted    chan struct{}
	releaseSync    chan struct{}
	syncDone       atomic.Bool
	msgStarted     chan struct{}
	msgCtxCanceled chan struct{}
	releaseMsg     chan struct{}
	msgDone        atomic.Bool
	syncOnce       sync.Once
}

func newBlockingSessionsSource() *blockingSessionsSource {
	return &blockingSessionsSource{
		syncStarted:    make(chan struct{}),
		releaseSync:    make(chan struct{}),
		msgStarted:     make(chan struct{}),
		msgCtxCanceled: make(chan struct{}),
		releaseMsg:     make(chan struct{}),
	}
}

func (b *blockingSessionsSource) Sessions(ctx context.Context) ([]sessions.Session, error) {
	b.syncOnce.Do(func() {
		close(b.syncStarted)
		<-b.releaseSync
		b.syncDone.Store(true)
	})
	return []sessions.Session{{Key: "codex:s1", Agent: "codex", Title: "T", UpdatedAt: 1000, CreatedAt: 1000, Messages: 1}}, nil
}

func (b *blockingSessionsSource) Messages(ctx context.Context, key string, after int64, limit, budget int) ([]sessions.Message, bool, error) {
	close(b.msgStarted)
	<-ctx.Done()
	close(b.msgCtxCanceled)
	<-b.releaseMsg
	b.msgDone.Store(true)
	return nil, false, ctx.Err()
}

type blockingRemoteRoster struct {
	started chan struct{}
	release chan struct{}
	done    atomic.Bool
	once    sync.Once
}

func (r *blockingRemoteRoster) Keys(string) ([]ed25519.PublicKey, error) { return nil, nil }
func (r *blockingRemoteRoster) Refresh(ctx context.Context, _ string) error {
	r.once.Do(func() {
		close(r.started)
		<-r.release
		r.done.Store(true)
	})
	return nil
}

// newBlockingNode builds an unstarted Node wired to a blocking sessions source
// and optional remote roster for testing Run/Close graceful shutdown.
func newBlockingNode(t *testing.T, c *clock, src sessions.Source, rem roster.Roster) (*Node, string) {
	t.Helper()
	dir := t.TempDir()
	id, err := identity.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	store, err := sessions.OpenStore(filepath.Join(dir, SessionsFile), c.now)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	if _, err := store.SetLocal(context.Background(), id.ID, []sessions.Session{
		{Key: "codex:s1", Agent: "codex", Title: "T", UpdatedAt: 1000, CreatedAt: 1000, Messages: 1},
	}); err != nil {
		t.Fatal(err)
	}
	localRoster, err := roster.OpenFile(filepath.Join(dir, RosterFile))
	if err != nil {
		t.Fatal(err)
	}
	table, err := peers.Load(filepath.Join(dir, PeersFile), c.now, OfflineAfter)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctl, err := control.Listen(filepath.Join(dir, ControlSocket))
	if err != nil {
		t.Fatal(err)
	}
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))
	nd, err := New(Config{
		Identity: id,
		User:     "alice",
		Local:    localRoster,
		Remote:   rem,
		Table:    table,
		Sessions: &sessions.Service{
			Self:   sessions.Peer{ID: id.ID, Name: id.Name},
			Store:  store,
			Source: src,
			Now:    c.now,
			Log:    discard,
		},
		Listener: ln,
		Control:  ctl,
		Now:      c.now,
		Log:      discard,
	})
	if err != nil {
		t.Fatal(err)
	}
	return nd, dir
}
