package wake_test

import (
	"context"
	"database/sql/driver"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/sessions"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake/waketest"
	"modernc.org/sqlite"
)

func TestSearchLiteralFTSAndFiles(t *testing.T) {
	d := waketest.New(t, t.TempDir())
	literal := `quotes "hello" AND NEAR * : ^ -- DROP TABLE messages; 中文测试 js`
	d.Put(waketest.Session{Key: "codex:example", Agent: "codex", Project: "parser", UpdatedAt: 100}, waketest.Message{Role: "assistant", Text: literal, Time: 100})
	d.Structure("codex:example", 1, sessions.Message{Thinking: "hidden rationale", Calls: []sessions.Call{
		{Call: "a", Tool: "edit", Input: "complete needle", Files: []sessions.File{{Path: "/home/alice/project/sessions/store.go", Op: "change"}}},
		{Call: "b", Tool: "read", Input: "reading", Files: []sessions.File{{Path: "/home/alice/project/store.go", Op: "read"}}},
		{Call: "c", Tool: "edit", Input: "failed", Error: true, Files: []sessions.File{{Path: "/home/alice/project/store.go", Op: "delete"}}},
	}})
	x := wake.Open(d.Path)
	t.Cleanup(x.Close)
	for _, term := range []string{`"hello"`, "AND", "NEAR", "*", ":", "^", "--", "中文", "中文测试", "js", "rationale", "needle"} {
		q := sessions.SearchQuery{Terms: []string{term}, Limit: 50}
		r, e := x.Search(context.Background(), q)
		if e != nil || len(r.Hits) != 1 {
			t.Fatalf("term %q: hits=%d err=%v", term, len(r.Hits), e)
		}
		if term == "AND" && r.Hits[0].Snippet != literal {
			t.Fatal("literal text changed")
		}
	}
	for _, tt := range []struct {
		file, op string
		failed   bool
		want     int
	}{{"sessions/store.go", "", false, 1}, {"store.go", "", false, 1}, {"xstore.go", "any", true, 0}, {"store.go", "read", false, 1}, {"store.go", "any", false, 2}, {"store.go", "any", true, 3}, {"store.go", "", true, 2}, {"/else/store.go", "any", true, 0}} {
		r, e := x.Search(context.Background(), sessions.SearchQuery{File: tt.file, Op: tt.op, Failed: tt.failed, Limit: 50})
		if e != nil || len(r.Hits) != tt.want || r.Partial {
			t.Fatalf("%+v: %+v %v", tt, r, e)
		}
	}
	for _, tt := range []struct {
		q    sessions.SearchQuery
		want int
	}{
		{sessions.SearchQuery{Agent: "other"}, 0}, {sessions.SearchQuery{Project: "missing"}, 0},
		{sessions.SearchQuery{Since: 101}, 0}, {sessions.SearchQuery{Until: 99}, 0},
		{sessions.SearchQuery{Kind: "meta"}, 0}, {sessions.SearchQuery{Tool: "read"}, 1},
		{sessions.SearchQuery{File: "store.go", Errors: true, Failed: true}, 1},
	} {
		tt.q.Limit = 50
		r, e := x.Search(context.Background(), tt.q)
		if e != nil || len(r.Hits) != tt.want {
			t.Fatalf("filters %+v: %+v %v", tt, r, e)
		}
	}
	// FTS must stay in step through append, replacement and deletion.
	d.Append("codex:example", waketest.Message{Text: "appendix 中文"})
	r, e := x.Search(context.Background(), sessions.SearchQuery{Terms: []string{"appendix"}, Limit: 50})
	if e != nil || len(r.Hits) != 1 {
		t.Fatal(r, e)
	}
	d.Put(waketest.Session{Key: "codex:example"}, waketest.Message{Text: "replacement"})
	r, e = x.Search(context.Background(), sessions.SearchQuery{Terms: []string{"appendix"}, Limit: 50})
	if e != nil || len(r.Hits) != 0 {
		t.Fatal(r, e)
	}
	d.Delete("codex:example")
	r, e = x.Search(context.Background(), sessions.SearchQuery{Terms: []string{"中文"}, Limit: 50})
	if e != nil || len(r.Hits) != 0 {
		t.Fatal(r, e)
	}
}

func TestSearchFormatAndBounds(t *testing.T) {
	d := waketest.New(t, t.TempDir())
	d.Put(waketest.Session{Key: "codex:old"}, waketest.Message{Text: "hello world"})
	d.StructureV1("codex:old", 1, sessions.Message{})
	x := wake.Open(d.Path)
	defer x.Close()
	r, e := x.Search(context.Background(), sessions.SearchQuery{File: "store.go", Limit: 50})
	if e != nil || !r.Partial || len(r.Hits) != 0 {
		t.Fatal(r, e)
	}
	d.Exec(`DROP TABLE messages_fts`)
	_, e = x.Search(context.Background(), sessions.SearchQuery{Terms: []string{"hello"}, Limit: 50})
	if e == nil || !strings.Contains(e.Error(), "trigram") {
		t.Fatal(e)
	}
	q := sessions.SearchQuery{Terms: strings.Fields(strings.Repeat("term ", 100))}
	if q.Validate() == nil {
		t.Fatal("100 terms allowed")
	}
}

func TestSearchCJKBackfillAndBoundedShortScan(t *testing.T) {
	d := waketest.New(t, t.TempDir())
	d.Put(waketest.Session{Key: "codex:example", Agent: "codex", UpdatedAt: 1000}, waketest.Message{Text: "测试 js"})
	d.Exec("INSERT INTO schema_meta VALUES('cjk_backfill','1')")
	d.Exec("DELETE FROM messages_cjk")
	x := wake.Open(d.Path)
	defer x.Close()
	r, e := x.Search(context.Background(), sessions.SearchQuery{Terms: []string{"测试"}, Limit: 50})
	if e != nil || len(r.Hits) != 1 {
		t.Fatal(r, e)
	}
	d.Exec(`WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM n WHERE x<20050) INSERT INTO messages(session_key,seq,role,ts,text) SELECT 'codex:example',x+1,'user',1000+x,'js' FROM n`)
	r, e = x.Search(context.Background(), sessions.SearchQuery{Terms: []string{"js"}, Limit: 50})
	if e != nil || len(r.Hits) != 50 || !r.Partial || !strings.Contains(r.Note, "through") {
		t.Fatal(len(r.Hits), r.Partial, r.Note, e)
	}
	r, e = x.Search(context.Background(), sessions.SearchQuery{File: "store.go", Since: 10000, Limit: 50})
	if e != nil || r.Partial {
		t.Fatal(r, e)
	}
}

func TestSQLFileFiltersAndErrors(t *testing.T) {
	d := waketest.New(t, t.TempDir())
	d.Put(waketest.Session{Key: "codex:example", Agent: "codex", UpdatedAt: 1000}, waketest.Message{Text: "test", Time: 1000})
	d.Structure("codex:example", 1, sessions.Message{Calls: []sessions.Call{{Tool: "Bash", Error: true, Files: []sessions.File{{Path: `C:\project\store.go`, Op: "change"}}}, {Tool: "read", Files: []sessions.File{{Path: "/project/xstore.go", Op: "read"}}}}})
	x := wake.Open(d.Path)
	defer x.Close()
	for _, q := range []sessions.SearchQuery{{File: "store.go", Errors: true, Tool: "Bash", Kind: "text", Agent: "codex", Since: 999, Until: 1001, Limit: 50}, {File: `././c:\project\store.go`, Failed: true, Limit: 50}} {
		if e := q.Validate(); e != nil {
			t.Fatal(e)
		}
		r, e := x.Search(context.Background(), q)
		if e != nil || len(r.Hits) != 1 {
			t.Fatal(r, e)
		}
	}
	r, e := x.Search(context.Background(), sessions.SearchQuery{File: "store.go", Op: "read", Limit: 50})
	if e != nil || len(r.Hits) != 0 {
		t.Fatal(r, e)
	}
}

func TestSearchCallOutput(t *testing.T) {
	d := waketest.New(t, t.TempDir())
	d.Put(waketest.Session{Key: "codex:out", Agent: "codex", Project: "parser", UpdatedAt: 2000},
		waketest.Message{Role: "assistant", Text: "checked build", Time: 2000})
	d.Structure("codex:out", 1, sessions.Message{Calls: []sessions.Call{
		{Call: "c0", Tool: "read", Input: "read alpha", Output: "output beta token123"},
		{Call: "c1", Tool: "Bash", Input: "go test", Output: "FAIL: nil pointer err42", Error: true},
		{Call: "c2", Tool: "Bash", Input: "bothmark in", Output: "bothmark out"},
	}})
	x := wake.Open(d.Path)
	defer x.Close()

	r, e := x.Search(context.Background(), sessions.SearchQuery{Terms: []string{"nil pointer", "err42"}, Limit: 50})
	if e != nil || len(r.Hits) != 1 || r.Hits[0].Call == nil || *r.Hits[0].Call != 1 || r.Hits[0].Tool != "Bash" || !strings.Contains(r.Hits[0].Snippet, "nil pointer") {
		t.Fatalf("multi-term output hit = %+v, %v", r, e)
	}
	r, e = x.Search(context.Background(), sessions.SearchQuery{Terms: []string{"err42"}, Tool: "Bash", Errors: true, Limit: 50})
	if e != nil || len(r.Hits) != 1 || r.Hits[0].Call == nil || *r.Hits[0].Call != 1 {
		t.Fatalf("output + tool + errors = %+v, %v", r, e)
	}
	r, e = x.Search(context.Background(), sessions.SearchQuery{Terms: []string{"token123"}, Tool: "Bash", Limit: 50})
	if e != nil || len(r.Hits) != 0 {
		t.Fatalf("cross-call tool/output false match = %+v, %v", r, e)
	}
	for _, bySession := range []bool{false, true} {
		r, e = x.Search(context.Background(), sessions.SearchQuery{Terms: []string{"alpha", "beta"}, BySession: bySession, Limit: 50})
		if e != nil || len(r.Hits) != 0 || len(r.Sessions) != 0 {
			t.Fatalf("split input/output bySession=%v false match = %+v, %v", bySession, r, e)
		}
	}
	r, e = x.Search(context.Background(), sessions.SearchQuery{Terms: []string{"bothmark"}, Limit: 50})
	if e != nil || len(r.Hits) != 1 || r.Hits[0].Call == nil || *r.Hits[0].Call != 2 || !strings.Contains(r.Hits[0].Snippet, "bothmark in") {
		t.Fatalf("both input+output hit = %+v, %v", r, e)
	}
	r, e = x.Search(context.Background(), sessions.SearchQuery{Terms: []string{"bothmark"}, BySession: true, Limit: 50})
	if e != nil || len(r.Sessions) != 1 || r.Sessions[0].Hits != 1 {
		t.Fatalf("both input+output by-session = %+v, %v", r, e)
	}
}

func TestSearchCallOutputNULBytes(t *testing.T) {
	d := waketest.New(t, t.TempDir())
	d.Put(waketest.Session{Key: "codex:nul", Agent: "codex", Project: "parser", UpdatedAt: 2000},
		waketest.Message{Role: "assistant", Text: "git diff -z", Time: 2000})
	d.Structure("codex:nul", 1, sessions.Message{Calls: []sessions.Call{
		{Call: "c0", Tool: "Bash", Input: "git diff --name-only -z", Output: "first\x00second"},
	}})
	x := wake.Open(d.Path)
	defer x.Close()

	for _, bySession := range []bool{false, true} {
		r, e := x.Search(context.Background(), sessions.SearchQuery{Terms: []string{"second"}, BySession: bySession, Limit: 50})
		if e != nil || (bySession && (len(r.Sessions) != 1 || r.Sessions[0].Hits != 1)) || (!bySession && (len(r.Hits) != 1 || r.Hits[0].Call == nil || *r.Hits[0].Call != 0)) {
			t.Fatalf("wake NUL second (bySession=%v) = %+v, %v", bySession, r, e)
		}
		r, e = x.Search(context.Background(), sessions.SearchQuery{Terms: []string{"firstsecond"}, BySession: bySession, Limit: 50})
		if e != nil || len(r.Hits) != 0 || len(r.Sessions) != 0 {
			t.Fatalf("wake NUL firstsecond false match (bySession=%v) = %+v, %v", bySession, r, e)
		}
	}
}

var cancelFunctionID atomic.Int64

func cancelOnText(t *testing.T, cancel context.CancelFunc) string {
	t.Helper()
	name := fmt.Sprintf("cancel_search_%d", cancelFunctionID.Add(1))
	if e := sqlite.RegisterScalarFunction(name, 1, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		if s, ok := args[0].(string); ok && strings.Contains(s, "cancel") {
			cancel()
		}
		return args[0], nil
	}); e != nil {
		t.Fatal(e)
	}
	return name
}

func TestFilteredCancellationRetainsCompletedSessions(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fn := cancelOnText(t, cancel)
	d := waketest.New(t, t.TempDir())
	for i := 0; i < 16; i++ {
		key := fmt.Sprintf("codex:%02d", i)
		text := "ok"
		if i == 8 {
			text = "cancel"
		}
		d.Put(waketest.Session{Key: key, UpdatedAt: int64(2000 - i)}, waketest.Message{Role: "assistant", Text: text, Time: int64(2000 - i)})
		d.Structure(key, 1, sessions.Message{Calls: []sessions.Call{{Tool: "Bash", Input: "command"}}})
	}
	d.Exec(`ALTER TABLE messages RENAME TO raw_messages`)
	d.Exec(`CREATE VIEW messages AS SELECT id,session_key,sidechain_id,seq,role,ts,` + fn + `(text) text FROM raw_messages`)
	x := wake.Open(d.Path)
	defer x.Close()
	r, e := x.Search(ctx, sessions.SearchQuery{Tool: "Bash", Limit: 50})
	if e != nil || !r.Partial || len(r.Hits) != 8 || !strings.Contains(r.Note, "messages examined through "+time.UnixMilli(1994).UTC().Format(time.RFC3339Nano)) {
		t.Fatal(len(r.Hits), r.Partial, r.Note, e)
	}
}

func TestFilteredOrderingUsesSessionUpperBound(t *testing.T) {
	d := waketest.New(t, t.TempDir())
	for i := 0; i < 16; i++ {
		key := fmt.Sprintf("codex:%02d", i)
		at := int64(50)
		if i == 8 {
			at = 1900
		}
		d.Put(waketest.Session{Key: key, UpdatedAt: int64(2000 - i)}, waketest.Message{Role: "assistant", Text: "text", Time: at})
		d.Structure(key, 1, sessions.Message{Calls: []sessions.Call{{Tool: "Bash"}}})
	}
	x := wake.Open(d.Path)
	defer x.Close()
	r, e := x.Search(context.Background(), sessions.SearchQuery{Tool: "Bash", Limit: 1})
	if e != nil || r.Partial || len(r.Hits) != 1 || r.Hits[0].Key != "codex:08" {
		t.Fatal(r, e)
	}
}

func TestSideCancellationKeepsCompleteIndexedBody(t *testing.T) {
	for _, term := range []string{"needle", "js"} {
		t.Run(term, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			fn := cancelOnText(t, cancel)
			d := waketest.New(t, t.TempDir())
			d.Put(waketest.Session{Key: "codex:example", UpdatedAt: 2000}, waketest.Message{Role: "assistant", Text: term, Time: 1000}, waketest.Message{Role: "assistant", Text: "other", Time: 1900})
			d.Structure("codex:example", 1, sessions.Message{})
			d.Structure("codex:example", 2, sessions.Message{Thinking: "cancel " + term})
			d.Exec(`ALTER TABLE message_extras RENAME TO raw_extras`)
			d.Exec(`CREATE VIEW message_extras AS SELECT session_key,seq,kind,` + fn + `(thinking) thinking,model,full_text,input_tokens,output_tokens,cache_read_tokens,cache_write_tokens FROM raw_extras`)
			x := wake.Open(d.Path)
			defer x.Close()
			r, e := x.Search(ctx, sessions.SearchQuery{Terms: []string{term}, Limit: 50})
			if e != nil {
				t.Fatal(e)
			}
			if term == "needle" {
				if r.Partial || len(r.Hits) != 1 || r.ScannedSince == 0 {
					t.Fatal(r)
				}
			} else if !r.Partial {
				t.Fatal("short-word body was incomplete", r)
			}
		})
	}
}

// Grouped filter batches take every remaining candidate, so they stay at
// eight sessions: 24 sessions of 500 calls each fill ten groups in two such
// batches (8,000 candidates), while a doubled second batch of 16 sessions would
// need 8,000 of the 6,000 left and stop at the candidate limit.
func TestGroupedFilterBatchesStayWithinCandidates(t *testing.T) {
	d := waketest.New(t, t.TempDir())
	for i := 0; i < 24; i++ {
		d.Put(waketest.Session{Key: fmt.Sprintf("codex:%02d", i), UpdatedAt: int64(100000 - i)})
	}
	d.Exec(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<500)
 INSERT INTO messages(session_key, seq, role, ts, text) SELECT s.key, n.i, 'assistant', s.updated_at-501+n.i, 'call' FROM sessions s, n`)
	d.Exec(`UPDATE sessions SET message_count=(SELECT count(*) FROM messages WHERE session_key=sessions.key)`)
	d.Exec(waketest.StructureSchema)
	d.Exec(`INSERT INTO tool_calls SELECT session_key, seq, 0, 'c'||id, 'Bash', NULL, NULL, 0, NULL FROM messages`)
	for i := 0; i < 24; i++ {
		d.SealStructure(fmt.Sprintf("codex:%02d", i))
	}
	x := wake.Open(d.Path)
	defer x.Close()
	r, e := x.Search(context.Background(), sessions.SearchQuery{Tool: "Bash", BySession: true, Limit: 10})
	if e != nil || r.Partial || len(r.Sessions) != 10 || r.Sessions[0].Key != "codex:00" {
		t.Fatal(len(r.Sessions), r.Partial, r.Note, e)
	}
}
