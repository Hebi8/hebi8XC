package sessions

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func (m *machine) cachedRows() int {
	m.t.Helper()
	return int(m.queryInt(`SELECT COALESCE(SUM(msg_count), 0) FROM message_chunks`))
}

func longSession(desk *machine, key string) (texts []string) {
	for i := range 3 * PageBudget / MaxText {
		texts = append(texts, fmt.Sprintf("%d:%s", i, strings.Repeat("x", MaxText-8)))
	}
	texts = append(texts, "end")
	desk.src.put(key, "Long", 1000, texts...)
	return texts
}

func TestUpdatedSessionReachesThePeerAndReplacesItsCopy(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.putStructured("claude:a", "Fix the parser", 1000, "one", "two")
	net.sync()

	texts, r, err := laptop.readAll("desk", "claude:a", 10)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(texts, []string{"one", "two"}) || r.From != "peer" || r.Session.Title != "Fix the parser" {
		t.Fatalf("first reading: %v from %q", texts, r.From)
	}
	net.resetRequests()
	if _, r, _ = laptop.readAll("desk", "claude:a", 10); r.From != "cache" || r.Stale || r.Note != "" || len(net.snapshotRequests()) != 0 {
		t.Errorf("second reading: from %q, stale %v, note %q, requests %v", r.From, r.Stale, r.Note, net.snapshotRequests())
	}

	desk.src.put("claude:a", "Fix the parser, again", 2000, "one", "two", "three")
	net.sync()
	if got := titles(laptop.list(Query{})); !slices.Equal(got, []string{"desk/claude:a=Fix the parser, again"}) {
		t.Errorf("laptop lists %v", got)
	}
	texts, r, err = laptop.readAll("desk", "claude:a", 10)
	if err != nil || !slices.Equal(texts, []string{"one", "two", "three"}) || r.From != "peer" || r.Session.Messages != 3 {
		t.Errorf("reading after the update: %v from %q, %v", texts, r.From, err)
	}
}

func TestRemovedSessionLeavesThePeersCache(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("claude:a", "Stays", 1000, "kept")
	desk.src.put("claude:b", "Goes", 2000, "secret text")
	net.sync()
	if _, _, err := laptop.readAll("desk", "claude:b", 10); err != nil {
		t.Fatal(err)
	}

	desk.src.remove("claude:b")
	net.sync()
	if got := titles(laptop.list(Query{})); !slices.Equal(got, []string{"desk/claude:a=Stays"}) {
		t.Errorf("laptop lists %v", got)
	}
	if _, _, err := laptop.readAll("desk", "claude:b", 10); !errors.Is(err, ErrNotFound) {
		t.Errorf("reading the removed session: err = %v, want ErrNotFound", err)
	}
	left := laptop.queryInt(`SELECT (SELECT COUNT(*) FROM message_chunks WHERE key = 'claude:b') +
		(SELECT COUNT(*) FROM chunk_index WHERE key = 'claude:b') +
		(SELECT COUNT(*) FROM search_files WHERE key = 'claude:b') +
		(SELECT COUNT(*) FROM content WHERE key = 'claude:b')`)
	if left != 0 {
		t.Errorf("%d rows of the removed session are still cached", left)
	}

	desk.src.put("claude:c", "Short-lived", 3000)
	net.sync()
	laptop.online = false
	desk.src.remove("claude:c")
	net.sync()
	laptop.online = true
	net.sync()
	if got := titles(laptop.list(Query{})); !slices.Equal(got, []string{"desk/claude:a=Stays"}) {
		t.Errorf("laptop lists %v after coming back", got)
	}
}

func TestOfflineNodeIsListedAndReadFromTheCopy(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("claude:read", "Was read", 1000, "one", "two", "three")
	desk.src.put("claude:unread", "Never read", 2000, "four")
	net.sync()
	synced := net.now
	if _, _, err := laptop.readAll("desk", "claude:read", 2); err != nil {
		t.Fatal(err)
	}

	desk.online = false
	net.now = net.now.Add(3 * time.Hour)
	net.sync()

	l := laptop.list(Query{})
	if len(l.Sessions) != 2 || l.Sessions[0].Online || l.Sessions[1].Online {
		t.Fatalf("laptop lists %+v", l.Sessions)
	}
	if n := l.Nodes[1]; n.Online || n.SyncedAt == nil || !n.SyncedAt.Equal(synced) || n.Sessions != 2 {
		t.Errorf("desk while offline = %+v, want offline, as of %v", n, synced)
	}

	texts, r, err := laptop.readAll("desk", "claude:read", 2)
	if err != nil || !slices.Equal(texts, []string{"one", "two", "three"}) {
		t.Fatalf("reading the copy: %v, %v", texts, err)
	}
	if r.From != "cache" || r.CachedAt == nil || !r.CachedAt.Equal(synced) || r.Stale {
		t.Errorf("reading = from %q, cached at %v, stale %v", r.From, r.CachedAt, r.Stale)
	}

	_, _, err = laptop.readAll("desk", "claude:unread", 2)
	var notCached *NotCachedError
	if !errors.As(err, &notCached) || !strings.Contains(err.Error(), "desk is offline") ||
		!strings.Contains(err.Error(), "has not been read on this machine") || Code(err) != CodeOffline {
		t.Errorf("reading what was never read: err = %v, code %q", err, Code(err))
	}

	mux := http.NewServeMux()
	laptop.ControlRoutes(mux)
	ask := func(path string) (int, string, string) {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		return w.Code, w.Header().Get(ErrorHeader), strings.TrimSpace(w.Body.String())
	}
	if status, code, said := ask("/v1/sessions/messages?node=desk&key=claude:unread"); status != http.StatusServiceUnavailable || code != "offline-not-read" || said != err.Error() {
		t.Errorf("what was never read: %d, code %q, %q", status, code, said)
	}
	if status, code, said := ask("/v1/sessions/messages?node=desk&key=claude:gone"); status != http.StatusNotFound || code != "not-found" || !strings.Contains(said, "no such session") {
		t.Errorf("what does not exist: %d, code %q, %q", status, code, said)
	}
	if status, code, _ := ask("/v1/sessions/messages?node=desk&key=claude:read"); status != http.StatusOK || code != "" {
		t.Errorf("what can be read: %d, code %q", status, code)
	}
	if status, code, _ := ask("/v1/sessions/messages?node=nobody&key=claude:read"); status != http.StatusBadRequest || code != "" {
		t.Errorf("an unknown node: %d, code %q", status, code)
	}
}

// The copy is older than the session and the node cannot be asked: the copy is shown and marked stale.
func TestStaleCopyIsShownAndMarked(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("claude:a", "A", 1000, "one")
	net.sync()
	if _, _, err := laptop.readAll("desk", "claude:a", 10); err != nil {
		t.Fatal(err)
	}
	desk.src.add("claude:a", "two")
	net.sync()

	desk.src.err = errors.New("index is being rebuilt")
	texts, r, err := laptop.readAll("desk", "claude:a", 10)
	if err != nil || !slices.Equal(texts, []string{"one"}) {
		t.Fatalf("reading: %v, %v", texts, err)
	}
	if r.From != "cache" || !r.Stale || !strings.Contains(r.Note, "did not answer") || r.Session.Messages != 2 {
		t.Errorf("reading = from %q, stale %v, note %q, msgs %d", r.From, r.Stale, r.Note, r.Session.Messages)
	}

	desk.src.err = nil
	if texts, r, _ = laptop.readAll("desk", "claude:a", 10); !slices.Equal(texts, []string{"one", "two"}) || r.Stale {
		t.Errorf("after desk recovered: %v, stale %v", texts, r.Stale)
	}
}

// A copy that fails halfway does not replace the one in use.
func TestFailedCopyKeepsTheOldOne(t *testing.T) {
	desk, laptop, net := pair(t)
	texts := make([]string, 0, 3*PageBudget/MaxText+1)
	for range 3 * PageBudget / MaxText {
		texts = append(texts, strings.Repeat("x", MaxText))
	}
	texts = append(texts, "end")
	desk.src.put("claude:a", "A", 1000, texts...)
	net.sync()
	if _, _, err := laptop.readAll("desk", "claude:a", 10); err != nil {
		t.Fatal(err)
	}
	desk.src.add("claude:a", "newer")
	net.sync()

	asked := 0
	net.before = func(path string) {
		if strings.HasPrefix(path, "/v1/sessions/messages") {
			if asked++; asked == 2 {
				desk.online = false
			}
		}
	}
	got, r, err := laptop.readAll("desk", "claude:a", 10)
	if err != nil || len(got) != len(texts) || got[len(got)-1] != "end" || !r.Stale || r.From != "cache" {
		t.Fatalf("reading during the failure: %d messages, stale %v, from %q, %v", len(got), r.Stale, r.From, err)
	}
	if asked < 2 {
		t.Fatalf("the copy was made in %d requests; the test needs several", asked)
	}
	if copies := laptop.queryInt(`SELECT COUNT(DISTINCT gen) FROM message_chunks`); copies != 1 {
		t.Errorf("%d copies are stored, want only the one in use", copies)
	}

	net.before, desk.online = nil, true
	if got, _, _ = laptop.readAll("desk", "claude:a", 10); len(got) != len(texts)+1 || got[len(got)-1] != "newer" {
		t.Errorf("after desk came back: %d messages", len(got))
	}
}

func TestLongSessionsAndLongMessagesStayWithinTheLimits(t *testing.T) {
	desk, laptop, net := pair(t)
	long := strings.Repeat("é", MaxText+10)
	texts := make([]string, 0, 42)
	for i := range 40 {
		texts = append(texts, strings.Repeat(string(rune('a'+i%26)), PageBudget/8))
	}
	texts = append(texts, long, "<end & done>")
	desk.src.put("claude:big", "Big", 1000, texts...)
	net.sync()

	net.resetRequests()
	got, r, err := laptop.readAll("desk", "claude:big", MaxPage)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(texts) || got[41] != "<end & done>" || got[0] != texts[0] {
		t.Fatalf("read %d messages, want %d", len(got), len(texts))
	}
	if n := len([]rune(got[40])); n != MaxText {
		t.Errorf("the long message has %d characters, want %d", n, MaxText)
	}
	if r.Incomplete || net.messageRequests() < 6 {
		t.Errorf("incomplete=%v, messageRequests=%d", r.Incomplete, net.messageRequests())
	}
	local, err := desk.Read(ctx, "desk", "claude:big", 0, MaxPage)
	if err != nil || len(local.Messages) >= len(texts) || local.Next == 0 || local.From != "local" {
		t.Errorf("local reading: %d messages, next %d, from %q, %v", len(local.Messages), local.Next, local.From, err)
	}
}

// Two readers open the same session at the same moment; the second waits for the first's copy.
func TestConcurrentReadersShareOneCopy(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.putStructured("claude:a", "A", 1000, "one", "two", "three")
	net.sync()

	firstAsked, letFirst, firstDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var secondAsked atomic.Bool
	asked := 0
	net.before = func(path string) {
		if !strings.HasPrefix(path, "/v1/sessions/messages") {
			return
		}
		if asked++; asked == 1 {
			close(firstAsked)
			<-letFirst
			return
		}
		secondAsked.Store(true)
		<-firstDone
		desk.online = false
	}

	type result struct {
		texts []string
		err   error
	}
	read := func(out chan<- result) {
		texts, _, err := laptop.readAll("desk", "claude:a", 10)
		out <- result{texts, err}
	}
	first, second := make(chan result, 1), make(chan result, 1)
	go read(first)
	<-firstAsked
	go read(second)
	for !secondAsked.Load() {
		laptop.mu.Lock()
		queued := 0
		for _, l := range laptop.copying {
			queued = l.waiting
		}
		laptop.mu.Unlock()
		if queued == 2 {
			break
		}
		runtime.Gosched()
	}
	close(letFirst)
	if r := <-first; r.err != nil || len(r.texts) != 3 {
		t.Fatalf("first reader: %v, %v", r.texts, r.err)
	}
	close(firstDone)
	if r := <-second; r.err != nil || len(r.texts) != 3 {
		t.Errorf("second reader: %v, %v", r.texts, r.err)
	}

	net.before, desk.online = nil, true
	if secondAsked.Load() {
		t.Error("the second reader made a copy of its own")
	}
	if rows := laptop.cachedRows(); rows != 3 {
		t.Errorf("the copy in use has %d messages, want 3", rows)
	}
	if texts, r, err := laptop.readAll("desk", "claude:a", 10); err != nil || len(texts) != 3 || r.From != "cache" {
		t.Errorf("reading afterwards: %v from %q, %v", texts, r.From, err)
	}
	if len(laptop.copying) != 0 {
		t.Errorf("%d copy locks were left behind", len(laptop.copying))
	}
}

// While a session is being copied, its node starts a new feed: the half-made copy is thrown away.
func TestCopyIsDroppedWhenTheFeedStartsOver(t *testing.T) {
	desk, laptop, net := pair(t)
	texts := longSession(desk, "claude:a")
	for i := range 40 {
		desk.src.put("claude:other", "Edit", int64(i))
		desk.SyncLocal(ctx)
	}
	net.sync()

	asked := 0
	net.before = func(path string) {
		if strings.HasPrefix(path, "/v1/sessions/messages") {
			if asked++; asked == 2 {
				desk.rebuildDB()
				desk.SyncLocal(ctx)
				if err := laptop.Pull(ctx, desk.peer()); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	_, _, err := laptop.readAll("desk", "claude:a", 10)
	if !errors.Is(err, ErrFeedChanged) || !strings.Contains(err.Error(), "desk restarted its session feed") || Code(err) != CodeFeedRestarted {
		t.Fatalf("reading across the restart: err = %v, want ErrFeedChanged", err)
	}
	if rows := laptop.cachedRows(); rows != 0 {
		t.Errorf("%d messages of the abandoned copy were kept", rows)
	}

	net.before = nil
	first, err := laptop.Read(ctx, "desk", "claude:a", 0, 10)
	if err != nil || first.From != "peer" {
		t.Fatalf("reading after the restart: from %q, %v; want a new copy", first.From, err)
	}
	got, r, err := laptop.readAll("desk", "claude:a", 10)
	if err != nil || !slices.Equal(got, texts) || r.Stale || r.Incomplete {
		t.Errorf("reading after the restart: %d of %d messages, stale %v, incomplete %v, %v",
			len(got), len(texts), r.Stale, r.Incomplete, err)
	}
}

// The session is deleted on its machine while it is being copied here.
func TestCopyOfAVanishedSessionIsNotKept(t *testing.T) {
	desk, laptop, net := pair(t)
	longSession(desk, "claude:a")
	net.sync()

	asked := 0
	net.before = func(path string) {
		if strings.HasPrefix(path, "/v1/sessions/messages") {
			if asked++; asked == 3 {
				desk.src.remove("claude:a")
				desk.SyncLocal(ctx)
				if err := laptop.Pull(ctx, desk.peer()); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if _, _, err := laptop.readAll("desk", "claude:a", 10); err == nil {
		t.Fatal("a session that was deleted meanwhile was read")
	}
	net.before = nil
	if rows := laptop.cachedRows(); rows != 0 {
		t.Errorf("%d messages of the deleted session were kept", rows)
	}
	if copies := laptop.queryInt(`SELECT COUNT(*) FROM content`); copies != 0 {
		t.Errorf("%d copies are on record", copies)
	}
}

// A copy stops at its size limit (counting whole messages) and stays cached until the session changes.
func TestCopyStopsAtTheSizeLimit(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.putStructured("claude:a", "A", 1000, make([]string, 100)...)
	net.sync()
	limits(t, 2000, maxCopyPages)

	got, r, err := laptop.readAll("desk", "claude:a", MaxPage)
	if err != nil || !r.Incomplete || r.From != "peer" || len(got) == 0 || len(got) >= 100 {
		t.Fatalf("reading: %d messages, incomplete %v, from %q, %v", len(got), r.Incomplete, r.From, err)
	}
	stored := 0
	for _, m := range desk.src.messages["claude:a"][:len(got)] {
		stored += MessageSize(m)
	}
	if stored > maxCopyBytes {
		t.Errorf("the copy holds %d bytes, over the limit of %d", stored, maxCopyBytes)
	}

	net.resetRequests()
	again, r, err := laptop.readAll("desk", "claude:a", MaxPage)
	if err != nil || len(again) != len(got) || !r.Incomplete || r.From != "cache" || net.messageRequests() != 0 {
		t.Errorf("second reading: %d messages, incomplete %v, from %q, %d requests, %v",
			len(again), r.Incomplete, r.From, net.messageRequests(), err)
	}
	desk.src.add("claude:a", "more")
	net.sync()
	net.resetRequests()
	if _, r, _ = laptop.readAll("desk", "claude:a", MaxPage); r.From != "peer" || net.messageRequests() == 0 {
		t.Errorf("reading after a change: from %q, %d requests", r.From, net.messageRequests())
	}
}

// A copy also stops after a number of answers, however little is in them.
func TestCopyStopsAfterSoManyAnswers(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("claude:a", "A", 1000, "x")
	net.sync()
	limits(t, maxCopyBytes, 5)

	epoch, _ := desk.Store.Epoch()
	served := 0
	laptop.Fetch = func(_ context.Context, _ Peer, _ string, out any) error {
		served++
		raw, _ := json.Marshal(messagesPage{
			Epoch: epoch, Rev: 1, More: served < 50,
			Messages: []Message{{ID: int64(served), Seq: int64(served)}},
		})
		return json.Unmarshal(raw, out)
	}
	got, r, err := laptop.readAll("desk", "claude:a", MaxPage)
	if err != nil || served != 5 || len(got) != 5 || !r.Incomplete {
		t.Errorf("%d answers were fetched, %d messages kept, incomplete %v, %v; want stop at 5",
			served, len(got), r.Incomplete, err)
	}
}

// A page is cut while it is read, not afterwards: the index is not asked for extra messages.
func TestPageOfALongSessionReadsOnlyWhatItSends(t *testing.T) {
	desk, laptop, net := pair(t)
	texts := make([]string, 300)
	for i := range texts {
		texts[i] = strings.Repeat("y", MaxText/2)
	}
	desk.src.put("claude:a", "A", 1000, texts...)
	net.sync()

	desk.src.read = 0
	pg, err := desk.LocalMessages(ctx, "claude:a", 0, MaxPage)
	if err != nil || !pg.More || len(pg.Messages) == 0 || len(pg.Messages) > 2*PageBudget/(MaxText/2) {
		t.Fatalf("page: %d messages, more %v, %v", len(pg.Messages), pg.More, err)
	}
	if desk.src.read != len(pg.Messages) {
		t.Errorf("the index handed out %d messages for a page of %d", desk.src.read, len(pg.Messages))
	}
	if got, _, err := laptop.readAll("desk", "claude:a", MaxPage); err != nil || len(got) != len(texts) {
		t.Errorf("read %d of %d messages, %v", len(got), len(texts), err)
	}
}
