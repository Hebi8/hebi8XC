package node

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/control"
	"github.com/Hebi8/hebi8XC/internal/discovery"
	"github.com/Hebi8/hebi8XC/internal/github"
	"github.com/Hebi8/hebi8XC/internal/github/githubtest"
	"github.com/Hebi8/hebi8XC/internal/identity"
	"github.com/Hebi8/hebi8XC/internal/link"
	"github.com/Hebi8/hebi8XC/internal/peers"
	"github.com/Hebi8/hebi8XC/internal/roster"
	"github.com/Hebi8/hebi8XC/internal/sessions"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake/waketest"
	"github.com/Hebi8/hebi8XC/internal/sshkey"
)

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

func (tn *testNode) round() { tn.Round(context.Background()) }

// peers asks the node the way the CLI does, through the control socket.
func (tn *testNode) peers() []peers.Peer {
	tn.t.Helper()
	var list []peers.Peer
	err := control.Dial(filepath.Join(tn.dir, ControlSocket)).Get(context.Background(), "/v1/peers", &list)
	if err != nil {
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

func pair(t *testing.T) (a, b *testNode, c *clock) {
	t.Helper()
	c = newClock()
	a, b = startNode(t, c), startNode(t, c)
	a.trust(b)
	b.trust(a)
	return a, b, c
}

// The end-to-end case: two nodes with separate data directories and ports,
// pointed at each other by hand, end up in each other's node list.
func TestTwoNodesFindEachOther(t *testing.T) {
	a, b, _ := pair(t)
	a.static = []string{b.addr}
	b.static = []string{a.addr}
	a.round()
	b.round()

	for _, tc := range []struct{ self, other *testNode }{{a, b}, {b, a}} {
		p := tc.self.peer(tc.other)
		if !p.Online || p.Name != tc.other.id.Name {
			t.Errorf("peer = %+v, want online and named %s", p, tc.other.id.Name)
		}
		if len(p.Addrs) != 1 || p.Addrs[0].Addr != tc.other.addr {
			t.Errorf("addrs = %+v, want %s", p.Addrs, tc.other.addr)
		}
		if !slices.Contains(p.Sources, discovery.Static) {
			t.Errorf("sources = %v, want static", p.Sources)
		}
	}

	var st Status
	if err := control.Dial(filepath.Join(a.dir, ControlSocket)).Get(context.Background(), "/v1/status", &st); err != nil {
		t.Fatal(err)
	}
	if st.ID != a.id.ID || st.Listen != a.addr || st.NetworkTag != discovery.NetworkTag("me") {
		t.Errorf("status = %+v", st)
	}
}

// Only a knows where b is. b learns about a from a's hello and finds its
// address by calling back.
func TestOneAddressIsEnoughForBothSides(t *testing.T) {
	a, b, _ := pair(t)
	a.static = []string{b.addr}
	a.round()

	p := b.peer(a)
	if !p.Online || len(p.Addrs) != 0 || !slices.Equal(p.Sources, []string{discovery.Inbound}) {
		t.Fatalf("after a's hello, b has %+v; want a online via inbound with no address yet", p)
	}

	b.round()
	p = b.peer(a)
	if len(p.Addrs) != 1 || p.Addrs[0].Addr != a.addr {
		t.Errorf("b did not learn a's address by calling back: %+v", p.Addrs)
	}
}

func TestStrangersDoNotBecomePeers(t *testing.T) {
	c := newClock()
	a, b := startNode(t, c), startNode(t, c)
	a.static = []string{b.addr}
	b.static = []string{a.addr}
	a.round()
	b.round()
	if len(a.peers()) != 0 || len(b.peers()) != 0 {
		t.Errorf("nodes without each other's key became peers: %+v / %+v", a.peers(), b.peers())
	}
}

// a trusts b but b does not trust a: neither side lists the other, until b
// adds a's key. No restart is needed; the next round reads the roster again.
func TestOneWayTrustIsNotEnough(t *testing.T) {
	c := newClock()
	a, b := startNode(t, c), startNode(t, c)
	a.trust(b)
	a.static = []string{b.addr}
	b.static = []string{a.addr}
	a.round()
	b.round()
	if len(a.peers()) != 0 || len(b.peers()) != 0 {
		t.Fatalf("one-way trust produced peers: %+v / %+v", a.peers(), b.peers())
	}

	b.trust(a)
	a.round()
	b.round()
	if !a.peer(b).Online || !b.peer(a).Online {
		t.Error("nodes did not connect after trust became mutual")
	}
}

func TestPeerGoesOfflineAndRecovers(t *testing.T) {
	a, b, c := pair(t)
	a.static = []string{b.addr}
	a.round()
	seen := c.now()

	b.Close()
	c.advance(OfflineAfter)
	a.round()
	if !a.peer(b).Online {
		t.Fatal("peer went offline before OfflineAfter had passed")
	}
	c.advance(time.Second)
	a.round()
	p := a.peer(b)
	if p.Online || !p.LastSeen.Equal(seen) || len(p.Addrs) != 1 {
		t.Fatalf("want b offline but kept, last seen %v: %+v", seen, p)
	}

	c.advance(time.Hour)
	b.boot(b.addr)
	a.round()
	p = a.peer(b)
	if !p.Online || !p.LastSeen.Equal(c.now()) {
		t.Errorf("b did not come back: %+v", p)
	}
}

// After a restart the node list is still there, and the remembered address
// alone is enough to reconnect.
func TestRestartReconnectsFromRememberedAddress(t *testing.T) {
	a, b, _ := pair(t)
	a.static = []string{b.addr}
	a.round()
	idBefore := a.id.ID

	a.static = nil
	a.restart()
	if a.id.ID != idBefore {
		t.Fatal("node id changed across restart")
	}
	p := a.peer(b)
	if p.Online {
		t.Fatal("peer is online right after restart, before any contact")
	}

	a.round()
	p = a.peer(b)
	if !p.Online || !slices.Equal(p.Addrs[0].Sources, []string{discovery.Static}) {
		t.Errorf("want b online again with its address still attributed to static: %+v", p)
	}
}

func TestNodeIgnoresItself(t *testing.T) {
	a := startNode(t, newClock())
	if _, err := a.roster.Add(a.id.Public(), "self"); err != nil {
		t.Fatal(err)
	}
	a.static = []string{a.addr}
	a.round()
	if list := a.peers(); len(list) != 0 {
		t.Errorf("node listed itself: %+v", list)
	}
}

// stuckSource holds a round inside source collection until released.
type stuckSource struct {
	entered chan struct{}
	release chan struct{}
}

func (s *stuckSource) Name() string { return "stuck" }

func (s *stuckSource) Candidates(context.Context) ([]discovery.Candidate, error) {
	s.entered <- struct{}{}
	<-s.release
	return nil, nil
}

// h8c trust remove must cut a key off by the time it returns, even while
// the node is in the middle of a round that will not finish soon.
func TestRemovedKeyIsRefusedBeforeTheRoundEnds(t *testing.T) {
	c := newClock()
	stuck := &stuckSource{entered: make(chan struct{}), release: make(chan struct{})}
	a, b := startNode(t, c, stuck), startNode(t, c)
	a.trust(b)
	b.trust(a)
	ctx := context.Background()
	if _, _, err := b.hello(ctx, a.addr); err != nil {
		t.Fatalf("hello while trusted: %v", err)
	}

	roundDone := make(chan struct{})
	go func() {
		a.round()
		close(roundDone)
	}()
	<-stuck.entered // a has refreshed its roster and now waits on the source

	// What "h8c trust remove" does: change the file through its own handle,
	// then tell the running node.
	cli, err := roster.OpenFile(filepath.Join(a.dir, RosterFile))
	if err != nil {
		t.Fatal(err)
	}
	if n, err := cli.Remove(b.id.Name); err != nil || n != 1 {
		t.Fatalf("Remove = %d, %v", n, err)
	}
	if err := control.Dial(filepath.Join(a.dir, ControlSocket)).Post(ctx, "/v1/refresh"); err != nil {
		t.Fatal(err)
	}

	if _, _, err := b.hello(ctx, a.addr); !errors.Is(err, link.ErrRejected) {
		t.Errorf("hello after removal: err = %v, want ErrRejected", err)
	}

	close(stuck.release)
	<-roundDone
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

func TestSilentAddressIsProbedLessAndLess(t *testing.T) {
	c := newClock()
	a := startNode(t, c)
	dead := newDeadEnd(t)
	a.static = []string{dead.ln.Addr().String()}

	// One round every Interval, as Run does. An address that never answers
	// is probed after 0, 20, 60, 140, 300 seconds and then every 5 minutes.
	var probedAt []time.Duration
	start := c.now()
	for c.now().Sub(start) <= 15*time.Minute {
		before := dead.count.Load()
		a.round()
		if dead.count.Load() != before {
			probedAt = append(probedAt, c.now().Sub(start))
		}
		c.advance(Interval)
	}
	want := []time.Duration{0, 20 * time.Second, 60 * time.Second, 140 * time.Second,
		300 * time.Second, 600 * time.Second, 900 * time.Second}
	if !slices.Equal(probedAt, want) {
		t.Errorf("probed at %v, want %v", probedAt, want)
	}
}

// Once a backed-off address answers, it is back on the normal beat.
func TestAnsweringAddressReturnsToTheNormalPace(t *testing.T) {
	a, b, c := pair(t)
	a.static = []string{b.addr}
	a.round()

	b.Close()
	for range 6 { // fail at 10s and 30s; the next probe is due at 70s
		c.advance(Interval)
		a.round()
	}
	if a.peer(b).Online {
		t.Fatal("b should be offline by now")
	}

	b.boot(b.addr)
	a.round() // 60s: still backing off
	if a.peer(b).Online {
		t.Fatal("a probed b before the backoff was over")
	}
	c.advance(Interval)
	a.round() // 70s: due, and b answers
	if !a.peer(b).Online {
		t.Fatal("b did not come back at the first probe that was due")
	}
	for range 3 {
		c.advance(Interval)
		a.round()
		if p := a.peer(b); !p.LastSeen.Equal(c.now()) {
			t.Fatalf("after recovery b was not probed in the round at %v (last seen %v)", c.now(), p.LastSeen)
		}
	}
}

// A peer that comes back and calls us is probed at once, whatever backoff
// its address had built up.
func TestHelloFromAPeerEndsItsBackoff(t *testing.T) {
	a, b, c := pair(t)
	a.static = []string{b.addr}
	a.round()

	b.Close()
	for range 6 {
		c.advance(Interval)
		a.round()
	}
	b.boot(b.addr)
	b.static = []string{a.addr}
	b.round() // b says hello; a learns b is up

	a.round() // 60s: would still be backing off
	if p := a.peer(b); !p.Online || len(p.Addrs) != 1 || !p.Addrs[0].LastOK.Equal(c.now()) {
		t.Errorf("a did not probe b right after b's hello: %+v", p)
	}
}

// loggedInNode starts a node that is logged in to account on the fake
// GitHub, with its key registered there the way h8c login registers it.
func loggedInNode(t *testing.T, c *clock, fake *githubtest.Server, account int64, login string) *testNode {
	t.Helper()
	tn := &testNode{t: t, dir: t.TempDir(), clock: c, github: fake, account: account, login: login}
	tn.boot("127.0.0.1:0")
	fake.AddKey(account, roster.KeyTitle(tn.id.Name, tn.id.ID), sshkey.Marshal(tn.id.Public()))
	return tn
}

func (tn *testNode) refreshRemote() {
	tn.t.Helper()
	if err := tn.RefreshRemote(context.Background()); err != nil {
		tn.t.Fatal(err)
	}
}

// Two machines logged in to the same GitHub account connect without anyone
// copying a key. Taking a machine's key off the account cuts it off at the
// next refresh of the others.
func TestNodesOfOneGitHubAccountFindEachOther(t *testing.T) {
	c := newClock()
	fake := githubtest.New(t)
	fake.AddAccount(4242, "alice")
	a, b := loggedInNode(t, c, fake, 4242, "alice"), loggedInNode(t, c, fake, 4242, "alice")
	if len(a.roster.Entries()) != 0 || len(b.roster.Entries()) != 0 {
		t.Fatal("the local rosters should be empty in this test")
	}
	a.static = []string{b.addr}

	a.round()
	if len(a.peers()) != 0 {
		t.Fatal("nodes connected before either had read the roster")
	}

	a.refreshRemote()
	b.refreshRemote()
	a.round()
	b.round()
	if !a.peer(b).Online || !b.peer(a).Online {
		t.Fatal("nodes of the same account did not connect")
	}

	// a's key is deleted on GitHub. b learns of it through "h8c roster
	// refresh", which is this call on the control socket.
	fake.RemoveKey(4242, sshkey.Marshal(a.id.Public()))
	ctx := context.Background()
	if _, _, err := a.hello(ctx, b.addr); err != nil {
		t.Fatalf("hello before b refreshed: %v", err)
	}
	if err := control.Dial(filepath.Join(b.dir, ControlSocket)).Post(ctx, "/v1/roster/refresh"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := a.hello(ctx, b.addr); !errors.Is(err, link.ErrRejected) {
		t.Errorf("hello after b refreshed: err = %v, want ErrRejected", err)
	}
}

func TestNodeOfAnotherGitHubAccountIsRefused(t *testing.T) {
	c := newClock()
	fake := githubtest.New(t)
	fake.AddAccount(4242, "alice")
	fake.AddAccount(7, "bob")
	a, b := loggedInNode(t, c, fake, 4242, "alice"), loggedInNode(t, c, fake, 7, "bob")
	a.static = []string{b.addr}
	b.static = []string{a.addr}
	a.refreshRemote()
	b.refreshRemote()
	a.round()
	b.round()
	if len(a.peers()) != 0 || len(b.peers()) != 0 {
		t.Errorf("nodes of different accounts became peers: %+v / %+v", a.peers(), b.peers())
	}
	if a.status().NetworkTag == b.status().NetworkTag {
		t.Error("different accounts share a network tag")
	}
}

// A machine without internet access is added by hand on the others, and it
// adds them by hand: the local file and the GitHub roster are one roster.
func TestLocalKeysAndGitHubKeysAreBothTrusted(t *testing.T) {
	c := newClock()
	fake := githubtest.New(t)
	fake.AddAccount(4242, "alice")
	online, offline := loggedInNode(t, c, fake, 4242, "alice"), loggedInNode(t, c, fake, 4242, "alice")
	fake.RemoveKey(4242, sshkey.Marshal(offline.id.Public())) // it never got to register
	online.refreshRemote()
	fake.SetDown(true)
	if err := offline.RefreshRemote(context.Background()); err == nil {
		t.Fatal("refresh succeeded without GitHub")
	}

	offline.static = []string{online.addr}
	offline.round()
	if len(offline.peers()) != 0 {
		t.Fatal("connected before the keys were added by hand")
	}
	online.trust(offline)
	offline.trust(online)
	offline.round()
	online.round()
	if !offline.peer(online).Online || !online.peer(offline).Online {
		t.Error("hand-added keys were not enough next to the GitHub roster")
	}
}

// When GitHub cannot be reached the node keeps working from the cache, and
// the refresh says so instead of pretending.
func TestRemoteRosterFailureKeepsPeers(t *testing.T) {
	c := newClock()
	fake := githubtest.New(t)
	fake.AddAccount(4242, "alice")
	a, b := loggedInNode(t, c, fake, 4242, "alice"), loggedInNode(t, c, fake, 4242, "alice")
	a.static = []string{b.addr}
	a.refreshRemote()
	b.refreshRemote()

	fake.SetDown(true)
	ctx := context.Background()
	err := control.Dial(filepath.Join(a.dir, ControlSocket)).Post(ctx, "/v1/roster/refresh")
	if err == nil || !strings.Contains(err.Error(), "using the 2 keys fetched") {
		t.Fatalf("refresh without GitHub: err = %v, want a failure that names the cache", err)
	}
	a.restart() // the cache file carries the keys over
	a.round()
	if !a.peer(b).Online {
		t.Error("peers were lost while GitHub was unreachable")
	}
}

func TestRemoteRefreshNeedsALogin(t *testing.T) {
	a := startNode(t, newClock())
	err := control.Dial(filepath.Join(a.dir, ControlSocket)).Post(context.Background(), "/v1/roster/refresh")
	if err == nil || !strings.Contains(err.Error(), ErrNoRemote.Error()) {
		t.Errorf("err = %v, want %v", err, ErrNoRemote)
	}
}

// firstStart is a logged-in node a about to run for real, next to a peer b
// of the same account that already has the roster. GitHub answers a's
// roster fetch only when the test says so, and the test owns the timer of
// a's wait for that fetch.
type firstStart struct {
	a, b     *testNode
	fetching chan struct{}      // a's fetch has reached GitHub
	answer   func()             // lets GitHub answer it
	waiting  chan time.Duration // a started waiting for its first fetch
	timeout  chan time.Time     // send to end that wait
}

func newFirstStart(t *testing.T, cached bool) *firstStart {
	t.Helper()
	c := newClock()
	fake := githubtest.New(t)
	fake.AddAccount(4242, "alice")
	answered := make(chan struct{})
	s := &firstStart{
		fetching: make(chan struct{}),
		answer:   sync.OnceFunc(func() { close(answered) }),
		waiting:  make(chan time.Duration, 1),
		timeout:  make(chan time.Time),
	}
	s.a = &testNode{t: t, dir: t.TempDir(), clock: c, github: fake, account: 4242, login: "alice", logs: make(chan string, 64)}
	s.a.boot("127.0.0.1:0")
	fake.AddKey(4242, roster.KeyTitle(s.a.id.Name, s.a.id.ID), sshkey.Marshal(s.a.id.Public()))
	s.b = loggedInNode(t, c, fake, 4242, "alice")
	s.b.refreshRemote()
	s.a.static = []string{s.b.addr}
	if cached {
		s.a.refreshRemote()
	}

	fake.Before("GET /users/{login}/ssh_signing_keys", func() {
		select {
		case s.fetching <- struct{}{}:
			<-answered
		case <-answered:
		}
	})
	s.a.after = func(d time.Duration) <-chan time.Time {
		s.waiting <- d
		return s.timeout
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		s.a.run(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		s.answer() // a test that failed early must not leave GitHub hanging
		cancel()
		<-done
	})
	return s
}

const (
	strangerWarning = "found a node whose key is not in the roster"
	startedWaiting  = "(waiting for the first fetch)"
)

// next returns what a does next: its next log message about a peer, or
// startedWaiting when it begins to wait for its first roster fetch.
func (s *firstStart) next() string {
	for {
		select {
		case msg := <-s.a.logs:
			if msg == "peer online" || strings.HasPrefix(msg, strangerWarning) {
				return msg
			}
		case d := <-s.waiting:
			if d != firstRemoteWait {
				s.a.t.Errorf("waits %v, want %v", d, firstRemoteWait)
			}
			return startedWaiting
		}
	}
}

// On the very first start there is no roster cache. The first round waits
// for the first fetch, so a peer of the same account is never reported as
// a stranger just because the roster had not arrived yet.
func TestFirstStartWaitsForTheRoster(t *testing.T) {
	s := newFirstStart(t, false)

	if got := s.next(); got != startedWaiting {
		t.Fatalf("the node went ahead without the roster: %q", got)
	}
	<-s.fetching
	if len(s.a.peers()) != 0 {
		t.Fatal("a peer was recorded while the roster was still being fetched")
	}

	s.answer()
	if got := s.next(); got != "peer online" {
		t.Fatalf("first message about the peer is %q, want it online", got)
	}
	if !s.a.peer(s.b).Online {
		t.Error("the peer is not online after the first round")
	}
}

// The wait is bounded: with GitHub silent the node starts its rounds
// anyway, and catches up when the roster does arrive.
func TestFirstStartDoesNotWaitForever(t *testing.T) {
	s := newFirstStart(t, false)
	if got := s.next(); got != startedWaiting {
		t.Fatalf("the node went ahead without the roster: %q", got)
	}
	<-s.fetching

	s.timeout <- time.Time{}
	if got := s.next(); !strings.HasPrefix(got, strangerWarning) {
		t.Fatalf("after the wait ran out: %q, want a round without the roster", got)
	}

	s.answer()
	if got := s.next(); got != "peer online" {
		t.Fatalf("after the roster arrived: %q, want the peer online", got)
	}
}

// With keys in the cache a start does not wait for GitHub at all.
func TestStartWithACachedRosterDoesNotWait(t *testing.T) {
	s := newFirstStart(t, true)

	if got := s.next(); got != "peer online" {
		t.Fatalf("the node's first step is %q, want the peer online from the cache", got)
	}
	<-s.fetching // the fetch is still unanswered: the round did not need it
}

// sessionNode starts a node called name whose machine has a Wake index.
func sessionNode(t *testing.T, c *clock, name string) *testNode {
	t.Helper()
	tn := &testNode{t: t, dir: t.TempDir(), clock: c, name: name, logs: make(chan string, 256)}
	tn.wake = waketest.New(t, t.TempDir())
	tn.boot("127.0.0.1:0")
	return tn
}

// control asks the node what a tool on its machine would ask it.
func (tn *testNode) control(path string, out any) error {
	return control.Dial(filepath.Join(tn.dir, ControlSocket)).Get(context.Background(), path, out)
}

func (tn *testNode) listing(query string) sessions.Listing {
	tn.t.Helper()
	var l sessions.Listing
	if err := tn.control("/v1/sessions?"+query, &l); err != nil {
		tn.t.Fatal(err)
	}
	return l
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

// Two machines, each with its own agent sessions: either lists and reads
// the sessions of both, over the link, and keeps what it read for when the
// other one is switched off.
func TestSessionsOfAnotherNode(t *testing.T) {
	c := newClock()
	desk, laptop := sessionNode(t, c, "desk"), sessionNode(t, c, "laptop")
	desk.trust(laptop)
	laptop.trust(desk)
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
	desk.trust(laptop)
	laptop.trust(desk)
	stranger.trust(desk) // the stranger would like to; desk does not know it
	desk.wake.Put(waketest.Session{Key: "claude:a1", Agent: "claude", Title: "Private", UpdatedAt: 1},
		waketest.Message{Role: "user", Text: "private text"})
	desk.wake.Put(waketest.Session{Key: "claude:otherbox:c3", Agent: "claude", Host: "otherbox", UpdatedAt: 2},
		waketest.Message{Role: "user", Text: "mirrored text"})
	ctx := context.Background()
	desk.sessions.SyncLocal(ctx)

	paths := []string{"/v1/sessions?after=0", "/v1/sessions/messages?key=claude:a1"}
	for _, path := range paths {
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
	desk.trust(laptop)
	laptop.trust(desk)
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
	for _, n := range []*testNode{desk, third} {
		laptop.trust(n)
		n.trust(laptop)
	}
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
	desk.trust(laptop)
	laptop.trust(desk)
	told := func(n *testNode) bool {
		select {
		case <-n.sessionsKick:
			return true
		default:
			return false
		}
	}

	laptop.static = []string{desk.addr}
	laptop.round()
	if !told(laptop) {
		t.Error("laptop reached desk and its session module was not told")
	}
	if !desk.peer(laptop).Online || told(desk) {
		t.Error("desk only got a call; it has no address to read laptop's sessions from yet")
	}
	desk.round() // desk calls back
	if !told(desk) {
		t.Error("desk reached laptop and its session module was not told")
	}

	c.advance(Interval)
	laptop.round()
	desk.round()
	if told(laptop) || told(desk) {
		t.Error("told again although nothing changed")
	}

	desk.Close()
	c.advance(OfflineAfter + time.Second)
	laptop.round()
	c.advance(time.Hour)
	desk.boot(desk.addr)
	laptop.round()
	if !told(laptop) {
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
	desk.trust(laptop)
	laptop.trust(desk)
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

// webNode starts a node with a session index and the web interface on a
// port of its own, and returns the address of the interface.
func webNode(t *testing.T, c *clock, name string) (*testNode, string) {
	t.Helper()
	tn := &testNode{t: t, dir: t.TempDir(), clock: c, name: name, logs: make(chan string, 256), web: true}
	tn.wake = waketest.New(t, t.TempDir())
	tn.boot("127.0.0.1:0")
	return tn, tn.status().Web
}

const webTestToken = "feedfacefeedfacefeedfacefeedfacefeedfacefeedfacefeedfacefeedface"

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

// The page in a browser on this machine: nothing without the link from
// "h8c web"; with it, the same sessions the command line shows, of this
// machine and of its peers, and nothing else of the node.
func TestWebInterface(t *testing.T) {
	c := newClock()
	desk, addr := webNode(t, c, "desk")
	laptop := sessionNode(t, c, "laptop")
	desk.trust(laptop)
	laptop.trust(desk)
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

func TestNodeRunWaitsForBackgroundLoopsAndInFlightHTTP(t *testing.T) {
	c := newClock()
	dir := t.TempDir()
	id, err := identity.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	store, err := sessions.OpenStore(filepath.Join(dir, SessionsFile), c.now)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.SetLocal(context.Background(), id.ID, []sessions.Session{
		{Key: "codex:s1", Agent: "codex", Title: "T", UpdatedAt: 1000, CreatedAt: 1000, Messages: 1},
	}); err != nil {
		t.Fatal(err)
	}

	src := &blockingSessionsSource{
		syncStarted:    make(chan struct{}),
		releaseSync:    make(chan struct{}),
		msgStarted:     make(chan struct{}),
		msgCtxCanceled: make(chan struct{}),
		releaseMsg:     make(chan struct{}),
	}
	rem := &blockingRemoteRoster{
		started: make(chan struct{}),
		release: make(chan struct{}),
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
	svc := &sessions.Service{
		Self:   sessions.Peer{ID: id.ID, Name: id.Name},
		Store:  store,
		Source: src,
		Now:    c.now,
		Log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	nd, err := New(Config{
		Identity: id,
		User:     "alice",
		Local:    localRoster,
		Remote:   rem,
		Table:    table,
		Sessions: svc,
		Listener: ln,
		Control:  ctl,
		Now:      c.now,
		Log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	// Do not block awaitFirstRoster waiting on rem.
	nd.after = func(time.Duration) <-chan time.Time {
		ch := make(chan time.Time, 1)
		ch <- time.Time{}
		return ch
	}

	runCtx, cancel := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() {
		nd.Run(runCtx)
		close(runDone)
	}()

	// Wait for both background goroutines to enter their in-flight work.
	<-src.syncStarted
	<-rem.started

	// Launch an in-flight control HTTP request reading from the source.
	httpDone := make(chan struct{})
	go func() {
		var out json.RawMessage
		_ = control.Dial(filepath.Join(dir, ControlSocket)).Get(context.Background(), "/v1/sessions/messages?key=codex:s1", &out)
		close(httpDone)
	}()
	<-src.msgStarted

	// Cancel Run(ctx): in-flight HTTP request's context must be canceled by BaseContext,
	// and Run must NOT return until keepRemoteFresh, sessionsLoop, and the HTTP handler exit.
	cancel()

	select {
	case <-src.msgCtxCanceled:
	case <-time.After(2 * time.Second):
		close(src.releaseSync)
		close(rem.release)
		close(src.releaseMsg)
		t.Fatal("in-flight HTTP request context was not canceled on shutdown")
	}

	checkNotDone := func(stage string) {
		t.Helper()
		for range 50 {
			runtime.Gosched()
		}
		select {
		case <-runDone:
			t.Fatalf("Node.Run returned early at %s (syncDone=%v remoteDone=%v msgDone=%v)",
				stage, src.syncDone.Load(), rem.done.Load(), src.msgDone.Load())
		default:
		}
	}

	checkNotDone("before releasing any in-flight work")
	close(src.releaseSync)
	checkNotDone("while keepRemoteFresh and HTTP handler still in flight")
	close(rem.release)
	checkNotDone("while HTTP handler still in flight")
	close(src.releaseMsg)

	select {
	case <-runDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Node.Run did not exit after in-flight work completed")
	}
	<-httpDone
	if !src.syncDone.Load() || !rem.done.Load() || !src.msgDone.Load() {
		t.Fatalf("work incomplete on Run return: syncDone=%v remoteDone=%v msgDone=%v",
			src.syncDone.Load(), rem.done.Load(), src.msgDone.Load())
	}
}

func TestSteadyStateInboundHelloPreservesProbeBackoff(t *testing.T) {
	arch, nat, c := pair(t)

	// Start two dummy TCP listeners that immediately close accepted connections
	// so every callback probe from arch fails fast and is deterministically counted.
	newProbeCounter := func() (int, *atomic.Int32) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		var count atomic.Int32
		go func() {
			for {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				count.Add(1)
				conn.Close()
			}
		}()
		t.Cleanup(func() { ln.Close() })
		return ln.Addr().(*net.TCPAddr).Port, &count
	}

	deadPort1, probes1 := newProbeCounter()
	deadPort2, probes2 := newProbeCounter()

	sendHello := func(port int) {
		t.Helper()
		var reply Info
		info := Info{ID: nat.id.ID, Name: nat.id.Name, Port: port, Protocol: Protocol}
		if _, err := nat.client.Call(context.Background(), arch.addr, http.MethodPost, "/v1/hello", info, &reply); err != nil {
			t.Fatalf("hello to arch failed: %v", err)
		}
	}

	// First hello: nat comes online (cameOnline=true); arch probes deadPort1 once and enters 20s backoff.
	sendHello(deadPort1)
	arch.round()
	if got := probes1.Load(); got != 1 {
		t.Fatalf("initial probe count = %d, want 1", got)
	}

	// Steady-state 10s heartbeat with same callback must NOT clear backoff!
	c.advance(Interval)
	sendHello(deadPort1)
	arch.round()
	if got := probes1.Load(); got != 1 {
		t.Fatalf("at 10s after steady-state hello: probe count = %d, want 1 (still in 20s backoff)", got)
	}

	// At 20s backoff expires -> 2nd probe fails -> 40s backoff (next at 55s).
	c.advance(Interval)
	sendHello(deadPort1)
	arch.round()
	if got := probes1.Load(); got != 2 {
		t.Fatalf("at 20s: probe count = %d, want 2", got)
	}

	// At 30s, 40s, 50s: steady-state hellos keep nat online while backoff prevents probing.
	for step := 30; step <= 50; step += 10 {
		c.advance(Interval)
		sendHello(deadPort1)
		arch.round()
		if !arch.peer(nat).Online {
			t.Fatalf("at %ds: nat should remain online via inbound heartbeats", step)
		}
		if got := probes1.Load(); got != 2 {
			t.Fatalf("at %ds: probe count = %d, want 2 (40s backoff)", step, got)
		}
	}

	// Changing callback port clears backoff for the new callback and probes it immediately.
	sendHello(deadPort2)
	arch.round()
	if got := probes2.Load(); got != 1 {
		t.Fatalf("after callback port change: probes2 = %d, want 1", got)
	}
}

func TestNodeCloseWaitsForHandlerPastShutdownTimeout(t *testing.T) {
	c := newClock()
	dir := t.TempDir()
	id, err := identity.Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	store, err := sessions.OpenStore(filepath.Join(dir, SessionsFile), c.now)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.SetLocal(context.Background(), id.ID, []sessions.Session{
		{Key: "codex:s1", Agent: "codex", Title: "T", UpdatedAt: 1000, CreatedAt: 1000, Messages: 1},
	}); err != nil {
		t.Fatal(err)
	}

	src := &blockingSessionsSource{
		syncStarted:    make(chan struct{}),
		releaseSync:    make(chan struct{}),
		msgStarted:     make(chan struct{}),
		msgCtxCanceled: make(chan struct{}),
		releaseMsg:     make(chan struct{}),
	}
	close(src.releaseSync)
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
	svc := &sessions.Service{
		Self:   sessions.Peer{ID: id.ID, Name: id.Name},
		Store:  store,
		Source: src,
		Now:    c.now,
		Log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	nd, err := New(Config{
		Identity: id,
		User:     "alice",
		Local:    localRoster,
		Table:    table,
		Sessions: svc,
		Listener: ln,
		Control:  ctl,
		Now:      c.now,
		Log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	// Short shutdown timeout so Shutdown times out and falls back to Close while handler is still finishing.
	nd.shutdownTimeout = 20 * time.Millisecond

	runCtx, cancel := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() {
		nd.Run(runCtx)
		close(runDone)
	}()

	<-src.syncStarted
	httpDone := make(chan struct{})
	go func() {
		var out json.RawMessage
		_ = control.Dial(filepath.Join(dir, ControlSocket)).Get(context.Background(), "/v1/sessions/messages?key=codex:s1", &out)
		close(httpDone)
	}()
	<-src.msgStarted

	cancel()
	<-src.msgCtxCanceled
	// Waiting on httpDone deterministically proves Shutdown timed out and s.Close() severed the socket
	// while the handler goroutine is still blocked waiting on src.releaseMsg.
	select {
	case <-httpDone:
	case <-time.After(2 * time.Second):
		close(src.releaseMsg)
		t.Fatal("control HTTP client connection was not closed after shutdownTimeout")
	}

	for range 50 {
		runtime.Gosched()
	}
	select {
	case <-runDone:
		close(src.releaseMsg)
		t.Fatalf("Node.Run returned before in-flight HTTP handler finished after shutdownTimeout (msgDone=%v)", src.msgDone.Load())
	default:
	}

	close(src.releaseMsg)
	select {
	case <-runDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Node.Run did not return after in-flight handler finished")
	}
	if !src.msgDone.Load() {
		t.Fatal("in-flight HTTP handler had not exited when Node.Run returned")
	}
}

func TestDarkWakeInboundHelloDoesNotExposeStaleAddr(t *testing.T) {
	c := newClock()
	desk, laptop := sessionNode(t, c, "desk"), sessionNode(t, c, "laptop")
	desk.trust(laptop)
	laptop.trust(desk)
	laptop.wake.Put(waketest.Session{Key: "claude:s1", Agent: "claude", Title: "Sleepy work", UpdatedAt: 1000},
		waketest.Message{Role: "user", Text: "hello before sleep"})

	told := func(n *testNode) bool {
		select {
		case <-n.sessionsKick:
			return true
		default:
			return false
		}
	}

	// Both nodes connect so desk remembers laptop's address in peers.json.
	desk.static = []string{laptop.addr}
	desk.round()
	if !told(desk) {
		t.Fatal("initial outbound probe did not wake sessions")
	}
	if sp := desk.sessionPeers(); len(sp) != 1 || !sp[0].Online || sp[0].Addr != laptop.addr {
		t.Fatalf("after initial probe: sessionPeers = %+v", sp)
	}

	// Simulate laptop sleeping and desk restarting with historical peers.json.
	laptop.Close()
	desk.static = nil
	desk.restart()
	if p := desk.peer(laptop); p.Online || len(p.Addrs) != 1 {
		t.Fatalf("after restart: peer = %+v, want offline with historical addr", p)
	}

	// DarkWake: laptop wakes briefly and sends an inbound-only POST /v1/hello
	// advertising a closed/unreachable port; desk keeps historical Addrs on disk
	// but MUST NOT expose them to sessions or fire sessionsKick!
	dead := newDeadEnd(t)
	deadPort := dead.ln.Addr().(*net.TCPAddr).Port
	laptop.boot("127.0.0.1:0")
	var reply Info
	if _, err := laptop.client.Call(context.Background(), desk.addr, http.MethodPost, "/v1/hello",
		Info{ID: laptop.id.ID, Name: laptop.id.Name, Port: deadPort, Protocol: Protocol}, &reply); err != nil {
		t.Fatalf("DarkWake inbound hello failed: %v", err)
	}
	desk.noteReadable()

	if p := desk.peer(laptop); !p.Online || len(p.Addrs) != 1 {
		t.Fatalf("after DarkWake hello: peer = %+v, want Online=true with historical addr retained", p)
	}
	if sp := desk.sessionPeers(); len(sp) != 1 || !sp[0].Online || sp[0].Addr != "" {
		t.Fatalf("after DarkWake hello: sessionPeers = %+v, want Online=true Addr=\"\"", sp)
	}
	if told(desk) {
		t.Fatal("DarkWake inbound-only hello erroneously fired sessionsKick")
	}

	// Service.Round must NOT dial the stale historical address either.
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

	// Once laptop advertises its real port and desk probes it outbound, it becomes readable.
	_, laptopPortStr, _ := net.SplitHostPort(laptop.addr)
	laptopPort, _ := strconv.Atoi(laptopPortStr)
	if _, err := laptop.client.Call(context.Background(), desk.addr, http.MethodPost, "/v1/hello",
		Info{ID: laptop.id.ID, Name: laptop.id.Name, Port: laptopPort, Protocol: Protocol}, &reply); err != nil {
		t.Fatalf("real hello failed: %v", err)
	}
	desk.round()
	if sp := desk.sessionPeers(); len(sp) != 1 || !sp[0].Online || sp[0].Addr != laptop.addr {
		t.Fatalf("after outbound probe: sessionPeers = %+v, want Addr=%s", sp, laptop.addr)
	}
	if !told(desk) {
		t.Fatal("outbound verification did not fire sessionsKick")
	}

	// After OfflineAfter elapses without outbound verification, an inbound-only
	// heartbeat keeps Online=true while clearing sessionPeers Addr again.
	c.advance(OfflineAfter + time.Second)
	if _, err := laptop.client.Call(context.Background(), desk.addr, http.MethodPost, "/v1/hello",
		Info{ID: laptop.id.ID, Name: laptop.id.Name, Port: deadPort, Protocol: Protocol}, &reply); err != nil {
		t.Fatalf("inbound heartbeat failed: %v", err)
	}
	if sp := desk.sessionPeers(); len(sp) != 1 || !sp[0].Online || sp[0].Addr != "" {
		t.Fatalf("after OfflineAfter expiry with inbound-only hello: sessionPeers = %+v, want Online=true Addr=\"\"", sp)
	}
}

func TestPostTimeoutAndRemoteIntervalDefaults(t *testing.T) {
	if got := postTimeout("/v1/archive/push/messages"); got != archivePushMessageTimeout {
		t.Fatalf("postTimeout(push/messages) = %v, want %v", got, archivePushMessageTimeout)
	}
	for _, path := range []string{"/v1/archive/push/sessions", "/v1/archive/forget?node=a&key=b", "/v1/hello"} {
		if got := postTimeout(path); got != sessionFetchTimeout {
			t.Fatalf("postTimeout(%q) = %v, want %v", path, got, sessionFetchTimeout)
		}
	}
	if RemoteInterval != time.Hour {
		t.Fatalf("RemoteInterval = %v, want 1h", RemoteInterval)
	}
}
