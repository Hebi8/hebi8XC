package sessions

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// captureDefaultSlog redirects slog.Default() into a buffer for serial tests
// covering code paths that log via slog.WarnContext.
func captureDefaultSlog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return &logs
}

func TestSearchCopies404AndTimeout(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.putText("codex:example", "Example", 1000, "reason before change", "edited parser", "after")
	desk.src.messages["codex:example"][1].Calls = []Call{{Call: "edit-1", Tool: "edit", Input: "needle", Files: []File{{Path: "/home/alice/project/sessions/store.go", Op: "change"}}}}
	net.sync()
	if _, _, e := laptop.readAll("desk", "codex:example", 50); e != nil {
		t.Fatal(e)
	}
	server := httptest.NewServer(http.NotFoundHandler())
	defer server.Close()
	laptop.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		req, _ := http.NewRequestWithContext(ctx, "GET", server.URL+path, nil)
		resp, e := server.Client().Do(req)
		if e != nil {
			return e
		}
		defer resp.Body.Close()
		if resp.StatusCode != 404 {
			t.Fatal(resp.StatusCode)
		}
		return errors.New("HTTP 404")
	}
	q := SearchQuery{File: "sessions/store.go", Node: "desk", Since: 500, BySession: true, Limit: 50}
	r, e := laptop.Search(ctx, q)
	if e != nil || len(r.Sessions) != 1 || r.Sessions[0].Hits != 1 || r.Nodes[0].Searched != "copies" {
		t.Fatal(r, e)
	}
	if r.Sessions[0].Ref != "desk/codex:example" || r.Sessions[0].Rev == 0 || r.Sessions[0].First == 0 {
		t.Fatal("missing anchor", r)
	}
	// Inject an expired peer deadline. No wall time or sleep is needed.
	laptop.PeerSearchContext = func(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
		if d != 5*time.Second {
			t.Fatal(d)
		}
		return context.WithDeadline(ctx, time.Unix(0, 0))
	}
	laptop.Fetch = func(ctx context.Context, p Peer, path string, out any) error { <-ctx.Done(); return ctx.Err() }
	r, e = laptop.Search(ctx, q)
	if e != nil || len(r.Sessions) != 1 || r.Nodes[0].Searched != "copies" {
		t.Fatal(r, e)
	}
	desk.online = false
	reading, e := laptop.Around(ctx, "desk", "codex:example", 2, 1, 1, new(int64))
	if e != nil || len(reading.Messages) != 3 || !reading.Moved || reading.Rev == 0 {
		t.Fatal(reading, e)
	}
}

func TestSearchCopyFormatsAndMaintenance(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("codex:plain", "Plain", 1000, "quotes AND NEAR -- 中文 js")
	net.sync()
	if _, _, e := laptop.readAll("desk", "codex:plain", 50); e != nil {
		t.Fatal(e)
	}
	desk.online = false
	for _, term := range []string{"AND", "中文", "js"} {
		r, e := laptop.Search(ctx, SearchQuery{Terms: []string{term}, Node: "desk", Limit: 50})
		if e != nil || len(r.Hits) != 1 || r.Nodes[0].Partial {
			t.Fatal(r, e)
		}
	}
	r, e := laptop.Search(ctx, SearchQuery{Kind: "text", Node: "desk", Limit: 50})
	if e != nil || len(r.Hits) != 0 || !r.Nodes[0].Partial {
		t.Fatal(r, e)
	}
	// Replacing or evicting a copy updates chunk_index and message_chunks cleanly.
	gen, e := laptop.Store.NewCopy(ctx, desk.Self.ID, "codex:plain")
	if e != nil {
		t.Fatal(e)
	}
	if e := laptop.Store.AddToCopy(ctx, desk.Self.ID, "codex:plain", gen, []Message{{ID: 1, Seq: 1, Role: "user", Time: 1000, Text: "replacement"}}); e != nil {
		t.Fatal(e)
	}
	feed, _ := laptop.Store.Feed(ctx, desk.Self.ID)
	if e := laptop.Store.UseCopy(ctx, desk.Self.ID, "codex:plain", feed.Epoch, gen, 2, true, 0, nil); e != nil {
		t.Fatal(e)
	}
	r, e = laptop.Search(ctx, SearchQuery{Terms: []string{"replacement"}, Node: "desk", Limit: 50})
	if e != nil || len(r.Hits) != 1 {
		t.Fatal(r, e)
	}
	if _, evicted, e := laptop.Store.EvictOneCopy(ctx, desk.Self.ID, "codex:plain"); e != nil || !evicted {
		t.Fatal(evicted, e)
	}
	if n := laptop.queryInt(`SELECT (SELECT count(*) FROM message_chunks WHERE key='codex:plain') + (SELECT count(*) FROM chunk_index WHERE key='codex:plain')`); n != 0 {
		t.Fatal(n)
	}
}

func TestSearchSchema3IdempotentReopen(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("codex:plain", "Plain", 1000, "backfill needle")
	net.sync()
	laptop.readAll("desk", "codex:plain", 50)
	if e := laptop.Store.migrateStructure(); e != nil {
		t.Fatal(e)
	}
	if e := laptop.Store.migrateExport(); e != nil {
		t.Fatal(e)
	}
	r, held, e := laptop.Store.SearchCopies(ctx, desk.Self.ID, SearchQuery{Terms: []string{"needle"}, Limit: 50})
	if e != nil || !held || len(r.Hits) != 1 {
		t.Fatal(r, held, e)
	}
	path := laptop.Store.path
	laptop.Store.Close()
	reopened, e := OpenStore(path, func() time.Time { return net.now })
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { reopened.Close() })
	laptop.Store = reopened
	r, held, e = laptop.Store.SearchCopies(ctx, desk.Self.ID, SearchQuery{Terms: []string{"needle"}, Limit: 50})
	if e != nil || !held || len(r.Hits) != 1 {
		t.Fatal(r, held, e)
	}
}

func TestSearchAPIAndAround(t *testing.T) {
	desk, _, net := pair(t)
	desk.src.put("codex:example", "Example", 1000, "before", "needle", "after")
	net.sync()
	mux := http.NewServeMux()
	desk.ControlRoutes(mux)
	for _, path := range []string{"/v1/sessions/search?q=needle&node=desk", "/v1/sessions/messages?node=desk&key=codex:example&around=2&before=1&after=1&rev=0"} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
		var raw map[string]any
		if e := json.Unmarshal(w.Body.Bytes(), &raw); e != nil {
			t.Fatal(e)
		}
		if strings.Contains(path, "around") && raw["moved"] != true {
			t.Fatal(raw)
		}
	}
	for _, query := range []string{"q=" + strings.Repeat("x&q=", 100), "op=bad", "since=tomorrow"} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", "/v1/sessions/search?"+query, nil))
		if w.Code != 400 {
			t.Fatal(w.Code, w.Body.String())
		}
	}
}

func TestGroupCountsBeforeLimit(t *testing.T) {
	src := newSource()
	texts := make([]string, 60)
	for i := range texts {
		texts[i] = "needle"
	}
	src.put("codex:many", "Many", 1000, texts...)
	r, e := ScanSearch(ctx, src, SearchQuery{Terms: []string{"needle"}, BySession: true, Limit: 1})
	if e != nil || len(r.Sessions) != 1 || r.Sessions[0].Hits != 60 || r.Sessions[0].First != 1 || r.Sessions[0].Last != 60 {
		t.Fatal(r, e)
	}
}

type blockedSearchSource struct {
	Source
	release chan struct{}
}

func (s blockedSearchSource) Sessions(ctx context.Context) ([]Session, error) {
	<-s.release
	return s.Source.Sessions(ctx)
}

func (s blockedSearchSource) Search(ctx context.Context, q SearchQuery) (LocalSearchResult, error) {
	<-s.release
	return ScanSearch(ctx, s.Source, q)
}

func TestSearchHTTPDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		desk, _, _ := pair(t)
		release := make(chan struct{})
		desk.Source = blockedSearchSource{desk.Source, release}
		mux := http.NewServeMux()
		desk.ReadRoutes(mux)
		w := httptest.NewRecorder()
		start := time.Now()
		mux.ServeHTTP(w, httptest.NewRequest("GET", "/v1/sessions/search?node=desk", nil))
		close(release)
		if w.Code != http.StatusOK || time.Since(start) != 10*time.Second {
			t.Fatal(w.Code, time.Since(start))
		}
	})
}

func TestPeerSearchFiveSecondClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		desk, laptop, net := pair(t)
		desk.src.put("codex:example", "Example", 1000, "needle")
		net.sync()
		if _, _, e := laptop.readAll("desk", "codex:example", 50); e != nil {
			t.Fatal(e)
		}
		laptop.Fetch = func(ctx context.Context, _ Peer, _ string, _ any) error { <-ctx.Done(); return ctx.Err() }
		start := time.Now()
		r, e := laptop.Search(ctx, SearchQuery{Node: "desk", Terms: []string{"needle"}, Limit: 50})
		if e != nil || len(r.Hits) != 1 || r.Nodes[0].Searched != "copies" || time.Since(start) != 5*time.Second {
			t.Fatal(r, e, time.Since(start))
		}
	})
}

func TestSearchCopiesCallOutputAndUpgradeBackfill(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.putStructured("codex:out", "Output test", 2000, "ran tool")
	desk.src.messages["codex:out"][0].Calls = []Call{
		{Call: "c0", Tool: "read", Input: "alpha in", Output: "beta out ok"},
		{Call: "c1", Tool: "Bash", Input: "go test", Output: "FAIL: panic trace err77 中文", Error: true},
		{Call: "c2", Tool: "Bash", Input: "bothmark in", Output: "bothmark out"},
		{Call: "c3", Tool: "Bash", Input: "long", Output: strings.Repeat("a", 4090) + "TAILBEYOND4K"},
	}
	net.sync()
	if _, _, e := laptop.readAll("desk", "codex:out", 50); e != nil {
		t.Fatal(e)
	}
	desk.online = false

	for _, terms := range [][]string{{"panic trace"}, {"panic trace", "err77"}, {"中文"}, {"panic trace", "中文"}} {
		r, e := laptop.Search(ctx, SearchQuery{Node: "desk", Terms: terms, Tool: "Bash", Errors: true, Limit: 50})
		if e != nil || len(r.Hits) != 1 || r.Hits[0].Call == nil || *r.Hits[0].Call != 1 || !strings.Contains(r.Hits[0].Snippet, "panic trace") {
			t.Fatalf("copies output terms=%v: %+v, %v", terms, r, e)
		}
		rg, e := laptop.Search(ctx, SearchQuery{Node: "desk", Terms: terms, Tool: "Bash", Errors: true, BySession: true, Limit: 50})
		if e != nil || len(rg.Sessions) != 1 || rg.Sessions[0].Hits != 1 {
			t.Fatalf("copies output grouped terms=%v: %+v, %v", terms, rg, e)
		}
	}
	if r, e := laptop.Search(ctx, SearchQuery{Node: "desk", Terms: []string{"beta"}, Tool: "Bash", Limit: 50}); e != nil || len(r.Hits) != 0 {
		t.Fatalf("copies cross-call false match = %+v, %v", r, e)
	}
	for _, bySession := range []bool{false, true} {
		if r, e := laptop.Search(ctx, SearchQuery{Node: "desk", Terms: []string{"alpha", "beta"}, BySession: bySession, Limit: 50}); e != nil || len(r.Hits) != 0 || len(r.Sessions) != 0 {
			t.Fatalf("copies split input/output bySession=%v = %+v, %v", bySession, r, e)
		}
	}
	if r, e := laptop.Search(ctx, SearchQuery{Node: "desk", Terms: []string{"bothmark"}, Limit: 50}); e != nil || len(r.Hits) != 1 || r.Hits[0].Call == nil || *r.Hits[0].Call != 2 || !strings.Contains(r.Hits[0].Snippet, "bothmark in") {
		t.Fatalf("copies both input+output = %+v, %v", r, e)
	}
	if r, e := laptop.Search(ctx, SearchQuery{Node: "desk", Terms: []string{"bothmark"}, BySession: true, Limit: 50}); e != nil || len(r.Sessions) != 1 || r.Sessions[0].Hits != 1 {
		t.Fatalf("copies both input+output grouped = %+v, %v", r, e)
	}
	if r, e := laptop.Search(ctx, SearchQuery{Node: "desk", Terms: []string{"TAILBEYOND4K"}, Limit: 50}); e != nil || len(r.Hits) != 0 {
		t.Fatalf("beyond-4k output matched = %+v, %v", r, e)
	}

	var schemaVer string
	if e := laptop.Store.db.QueryRow(`SELECT v FROM meta WHERE k='schema'`).Scan(&schemaVer); e != nil || schemaVer != "3" {
		t.Fatalf("meta.schema = %q (%v), want 3", schemaVer, e)
	}
	if legacyTables := laptop.queryInt(`SELECT count(*) FROM sqlite_master WHERE name IN ('messages','search_docs','search_fts')`); legacyTables != 0 {
		t.Fatalf("legacy tables present = %d, want 0", legacyTables)
	}
	gen, e := laptop.Store.NewCopy(ctx, desk.Self.ID, "codex:out")
	if e != nil {
		t.Fatal(e)
	}
	updated := Message{ID: 1, Seq: 1, Role: "assistant", Kind: "text", Time: 2000, Text: "ran tool", Calls: []Call{{Call: "c9", Tool: "Bash", Output: "updated_out_trigger"}}}
	if e := laptop.Store.AddToCopy(ctx, desk.Self.ID, "codex:out", gen, []Message{updated}); e != nil {
		t.Fatal(e)
	}
	feed, _ := laptop.Store.Feed(ctx, desk.Self.ID)
	if e := laptop.Store.UseCopy(ctx, desk.Self.ID, "codex:out", feed.Epoch, gen, 2, true, 1, ptrLevel(2)); e != nil {
		t.Fatal(e)
	}
	if lr, held, e := laptop.Store.SearchCopies(ctx, desk.Self.ID, SearchQuery{Terms: []string{"updated_out_trigger"}, Limit: 50}); e != nil || !held || len(lr.Hits) != 1 || lr.Hits[0].Call == nil || *lr.Hits[0].Call != 0 {
		t.Fatalf("post-update output hit = %+v held=%v err=%v", lr, held, e)
	}
}

func TestSearchCopiesCallOutputNULBytes(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.putStructured("codex:nul", "NUL output", 2000, "git diff -z")
	desk.src.messages["codex:nul"][0].Calls = []Call{
		{Call: "c0", Tool: "Bash", Input: "git diff --name-only -z", Output: "first\x00second"},
	}
	net.sync()
	if _, _, e := laptop.readAll("desk", "codex:nul", 50); e != nil {
		t.Fatal(e)
	}
	desk.online = false

	for _, bySession := range []bool{false, true} {
		r, e := laptop.Search(ctx, SearchQuery{Node: "desk", Terms: []string{"second"}, BySession: bySession, Limit: 50})
		if e != nil || (bySession && (len(r.Sessions) != 1 || r.Sessions[0].Hits != 1)) || (!bySession && (len(r.Hits) != 1 || r.Hits[0].Call == nil || *r.Hits[0].Call != 0)) {
			t.Fatalf("copies NUL second (bySession=%v) = %+v, %v", bySession, r, e)
		}
		r, e = laptop.Search(ctx, SearchQuery{Node: "desk", Terms: []string{"firstsecond"}, BySession: bySession, Limit: 50})
		if e != nil || len(r.Hits) != 0 || len(r.Sessions) != 0 {
			t.Fatalf("copies NUL firstsecond false match (bySession=%v) = %+v, %v", bySession, r, e)
		}
	}
}

func TestUnreadableSessionDoesNotDiscardSourceOrLeak(t *testing.T) {
	logs := captureDefaultSlog(t)
	src := newSource()
	src.put("codex:bad", "Bad", 2000, "needle")
	src.put("codex:good", "Good", 1000, "needle")
	wrapped := &failSetSource{Source: src, fail: map[string]error{"codex:bad": errors.New("private-path-marker")}}
	r, e := ScanSearch(ctx, wrapped, SearchQuery{Terms: []string{"needle"}, Limit: 50})
	if e != nil || len(r.Hits) != 1 || r.Hits[0].Key != "codex:good" || !r.Partial || !strings.Contains(r.Note, "session unreadable in 1 matching session(s), newest ") || strings.Contains(r.Note, "private-path-marker") || !strings.Contains(logs.String(), "private-path-marker") {
		t.Fatal(r, e, logs.String())
	}
}

type failingSearch struct{ Source }

func (s failingSearch) Search(context.Context, SearchQuery) (LocalSearchResult, error) {
	return LocalSearchResult{}, errors.New("private-source-marker")
}

func TestSourceErrorsStayInLocalLogs(t *testing.T) {
	logs := captureDefaultSlog(t)
	desk, _, _ := pair(t)
	desk.src.put("codex:example", "Example", 1000, "text")
	desk.SyncLocal(ctx)
	desk.Source = failingSearch{desk.Source}
	for _, peer := range []bool{false, true} {
		mux := http.NewServeMux()
		if peer {
			desk.PeerRoutes(mux)
		} else {
			desk.ReadRoutes(mux)
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", "/v1/sessions/search?node=desk", nil))
		if w.Code != 200 || strings.Contains(w.Body.String(), "private-source-marker") || !strings.Contains(w.Body.String(), searchSourceUnavailableNote) {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	combined := Combined{Wake: desk.Source}
	r, e := combined.Search(ctx, SearchQuery{Limit: 50})
	if e != nil || strings.Contains(r.Note, "private-source-marker") || !strings.Contains(logs.String(), "private-source-marker") {
		t.Fatal(r, e)
	}
}

func TestPartialRemovesCompleteTextClaim(t *testing.T) {
	r := LocalSearchResult{}
	r.SideCoverage(1000)
	r.Missing(2, 2000, MissingReason(SearchQuery{File: "store.go"}, false), false)
	r = FinishSearch(r, SearchQuery{Limit: 50})
	if !r.Partial || strings.Contains(r.Note, "message text searched completely") || !strings.Contains(r.Note, "thinking and full tool inputs") || !strings.Contains(r.Note, "file records unavailable in 2 matching session(s), newest ") || strings.Contains(r.Note, "refresh") {
		t.Fatal(r)
	}
	r = LocalSearchResult{}
	r.Missing(1, 2000, MissingReason(SearchQuery{}, true), true)
	if !strings.Contains(r.Note, "incomplete copies") || !strings.Contains(r.Note, "refresh the copies") {
		t.Fatal(r)
	}
}

func TestBusySearchStillReportsCopies(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("codex:example", "Example", 1000, "text")
	net.sync()
	laptop.readAll("desk", "codex:example", 50)
	lockExclusive := func() {
		t.Helper()
		if _, e := laptop.Store.db.Exec("PRAGMA locking_mode=EXCLUSIVE"); e != nil {
			t.Fatal(e)
		}
		if _, e := laptop.Store.db.Exec("BEGIN EXCLUSIVE"); e != nil {
			t.Fatal(e)
		}
		if _, e := laptop.Store.db.Exec("UPDATE meta SET v=v WHERE k='schema'"); e != nil {
			t.Fatal(e)
		}
	}
	unlockExclusive := func() {
		t.Helper()
		_, _ = laptop.Store.db.Exec("ROLLBACK")
		_, _ = laptop.Store.db.Exec("PRAGMA locking_mode=NORMAL")
		_, _ = laptop.Store.db.Exec("SELECT 1 FROM meta LIMIT 1")
	}
	lockExclusive()
	defer unlockExclusive()
	laptop.Store.searchBusyTimeout = time.Millisecond
	r, held, e := laptop.Store.SearchCopies(ctx, desk.Self.ID, SearchQuery{Terms: []string{"text"}, Limit: 50})
	if e != nil || !held || !r.Partial || !strings.Contains(r.Note, "waited for a writer") || strings.Contains(r.Note, "database is locked") {
		raw, _ := json.Marshal(r)
		t.Fatal(held, e, string(raw))
	}
	unlockExclusive()
	peers := laptop.Peers
	calls := 0
	laptop.Peers = func() []Peer {
		calls++
		if calls == 2 {
			lockExclusive()
		}
		return peers()
	}
	laptop.Fetch = func(context.Context, Peer, string, any) error { return errors.New("unavailable") }
	answer, e := laptop.Search(ctx, SearchQuery{Node: "desk", Terms: []string{"text"}, Limit: 50})
	if e != nil || len(answer.Nodes) != 1 || answer.Nodes[0].Searched != "copies" || !answer.Nodes[0].Partial || !strings.Contains(answer.Nodes[0].Note, "waited for a writer") {
		t.Fatal(answer, e)
	}
}

func TestNoIndexKeepsItsNote(t *testing.T) {
	logs := captureDefaultSlog(t)
	desk, _, _ := pair(t)
	desk.Source = nil
	mux := http.NewServeMux()
	desk.ReadRoutes(mux)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", "/v1/sessions/search?node=desk", nil))
	if w.Code != 200 || !strings.Contains(w.Body.String(), ErrNoIndex.Error()) || strings.Contains(w.Body.String(), searchSourceUnavailableNote) || strings.Contains(logs.String(), "search source failed") {
		t.Fatal(w.Code, w.Body.String(), logs.String())
	}
}
