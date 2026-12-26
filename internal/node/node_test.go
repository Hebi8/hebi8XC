package node

import (
	"context"
	"encoding/json"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/control"
	"github.com/Hebi8/hebi8XC/internal/discovery"
)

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
	if err := a.control("/v1/status", &st); err != nil {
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

func TestSteadyStateInboundHelloPreservesProbeBackoff(t *testing.T) {
	arch, nat, c := pair(t)
	dead1, dead2 := newDeadEnd(t), newDeadEnd(t)

	// First hello: nat comes online (cameOnline=true); arch probes dead1 once and enters 20s backoff.
	nat.sendHello(arch, dead1.port())
	arch.round()
	if got := dead1.count.Load(); got != 1 {
		t.Fatalf("initial probe count = %d, want 1", got)
	}

	// Steady-state 10s heartbeat with same callback must NOT clear backoff.
	c.advance(Interval)
	nat.sendHello(arch, dead1.port())
	arch.round()
	if got := dead1.count.Load(); got != 1 {
		t.Fatalf("at 10s after steady-state hello: probe count = %d, want 1 (still in 20s backoff)", got)
	}

	// At 20s backoff expires -> 2nd probe fails -> 40s backoff (next at 60s).
	c.advance(Interval)
	nat.sendHello(arch, dead1.port())
	arch.round()
	if got := dead1.count.Load(); got != 2 {
		t.Fatalf("at 20s: probe count = %d, want 2", got)
	}

	// At 30s, 40s, 50s: steady-state hellos keep nat online while backoff prevents probing.
	for step := 30; step <= 50; step += 10 {
		c.advance(Interval)
		nat.sendHello(arch, dead1.port())
		arch.round()
		if !arch.peer(nat).Online {
			t.Fatalf("at %ds: nat should remain online via inbound heartbeats", step)
		}
		if got := dead1.count.Load(); got != 2 {
			t.Fatalf("at %ds: probe count = %d, want 2 (40s backoff)", step, got)
		}
	}

	// Changing callback port clears backoff for the new callback and probes it immediately.
	nat.sendHello(arch, dead2.port())
	arch.round()
	if got := dead2.count.Load(); got != 1 {
		t.Fatalf("after callback port change: probes2 = %d, want 1", got)
	}
}

func TestNodeRunWaitsForBackgroundLoopsAndInFlightHTTP(t *testing.T) {
	c := newClock()
	src := newBlockingSessionsSource()
	rem := &blockingRemoteRoster{started: make(chan struct{}), release: make(chan struct{})}
	nd, dir := newBlockingNode(t, c, src, rem)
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

func TestNodeCloseWaitsForHandlerPastShutdownTimeout(t *testing.T) {
	c := newClock()
	src := newBlockingSessionsSource()
	close(src.releaseSync)
	nd, dir := newBlockingNode(t, c, src, nil)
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
