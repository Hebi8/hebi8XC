package node

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/control"
	"github.com/Hebi8/hebi8XC/internal/discovery"
	"github.com/Hebi8/hebi8XC/internal/github/githubtest"
	"github.com/Hebi8/hebi8XC/internal/link"
	"github.com/Hebi8/hebi8XC/internal/roster"
	"github.com/Hebi8/hebi8XC/internal/sshkey"
)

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
	a.trustBoth(b)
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
	online.trustBoth(offline)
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
	err := control.Dial(filepath.Join(a.dir, ControlSocket)).Post(context.Background(), "/v1/roster/refresh")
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
