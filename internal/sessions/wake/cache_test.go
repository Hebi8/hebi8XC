package wake

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/Hebi8/hebi8XC/internal/sessions"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake/waketest"
)

func byKey(list []sessions.Session) map[string]sessions.Session {
	m := make(map[string]sessions.Session, len(list))
	for _, s := range list {
		m[s.Key] = s
	}
	return m
}

func TestSessionsCacheFastPathAndIncrementalUpdate(t *testing.T) {
	ctx := context.Background()
	d := waketest.New(t, t.TempDir())
	d.Put(waketest.Session{Key: "claude:one", Agent: "claude", UpdatedAt: 1000},
		waketest.Message{Role: "user", Text: "start one"},
		waketest.Message{Role: "assistant", Text: "reply one"})
	d.Structure("claude:one", 2, sessions.Message{
		Usage: &sessions.Usage{Input: 10, Output: 5, CacheRead: 2, CacheWrite: 1},
		Calls: []sessions.Call{{
			Call: "c1", Tool: "edit", Output: "ok",
			Files: []sessions.File{{Path: "/proj/a.go", Op: "change"}},
		}},
	})
	d.Put(waketest.Session{Key: "codex:two", Agent: "codex", UpdatedAt: 2000},
		waketest.Message{Role: "user", Text: "start two"},
		waketest.Message{Role: "assistant", Text: "reply two"})
	d.Structure("codex:two", 2, sessions.Message{
		Usage: &sessions.Usage{Input: 20, Output: 8},
		Calls: []sessions.Call{
			{Call: "c2", Tool: "bash", Output: "err", Error: true},
			{Call: "c3", Tool: "edit", Output: "ok", Files: []sessions.File{{Path: "/proj/b.go", Op: "change"}}},
		},
	})
	d.Put(waketest.Session{Key: "claude:three", Agent: "claude", UpdatedAt: 3000},
		waketest.Message{Role: "user", Text: "start three"},
		waketest.Message{Role: "assistant", Text: "reply three"})
	d.Structure("claude:three", 2, sessions.Message{
		Usage: &sessions.Usage{Input: 3, Output: 2},
		Calls: []sessions.Call{{Call: "c0", Tool: "edit", Output: "ok"}},
	})

	x := Open(d.Path)
	defer x.Close()

	var fastHits int
	var queried []string
	x.onFastPathHit = func() { fastHits++ }
	x.onDetailQuery = func(key string) { queried = append(queried, key) }

	// First call populates all three sessions.
	first, err := x.Sessions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(queried)
	if fastHits != 0 || !slices.Equal(queried, []string{"claude:one", "claude:three", "codex:two"}) {
		t.Fatalf("first call: fastHits=%d queried=%v", fastHits, queried)
	}

	// Mutating returned slices/pointers must not corrupt cached entries.
	m1 := byKey(first)
	*m1["claude:one"].ToolCalls = 999
	*m1["claude:one"].Tokens.Input = 999
	m1["claude:one"].Files[0] = "/mutated"

	// Second call with unchanged DB hits the snapshot fast path.
	queried = nil
	second, err := x.Sessions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if fastHits != 1 || len(queried) != 0 {
		t.Fatalf("second call: fastHits=%d queried=%v, want fast path hit with 0 detail queries", fastHits, queried)
	}
	m2 := byKey(second)
	if *m2["claude:one"].ToolCalls != 1 || *m2["claude:one"].Tokens.Input != 10 || !reflect.DeepEqual(m2["claude:one"].Files, []string{"/proj/a.go"}) {
		t.Fatalf("cache was mutated by caller: %+v", m2["claude:one"])
	}

	// Update only claude:one; non-highest unchanged codex:two must NOT be re-queried
	// (only updated claude:one and at most the 1 highest-rowid claude:three may refresh).
	d.Append("claude:one", waketest.Message{Role: "assistant", Text: "more"})
	d.Structure("claude:one", 3, sessions.Message{
		Usage: &sessions.Usage{Input: 30, Output: 15, CacheRead: 3, CacheWrite: 4},
		Calls: []sessions.Call{
			{Call: "c4", Tool: "edit", Output: "ok", Files: []sessions.File{{Path: "/proj/c.go", Op: "change"}}},
			{Call: "c5", Tool: "bash", Output: "fail", Error: true},
		},
	})
	queried = nil
	third, err := x.Sessions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(queried)
	if fastHits != 1 || !slices.Contains(queried, "claude:one") || slices.Contains(queried, "codex:two") {
		t.Fatalf("after updating one session: fastHits=%d queried=%v, want claude:one without codex:two", fastHits, queried)
	}
	m3 := byKey(third)
	one := m3["claude:one"]
	if *one.ToolCalls != 3 || *one.ToolErrors != 1 || *one.Tokens.Input != 40 || *one.Tokens.Output != 20 || !reflect.DeepEqual(one.Files, []string{"/proj/a.go", "/proj/c.go"}) {
		t.Fatalf("updated claude:one = %+v", one)
	}
	two := m3["codex:two"]
	if *two.ToolCalls != 2 || *two.ToolErrors != 1 || *two.Tokens.Input != 20 || !reflect.DeepEqual(two.Files, []string{"/proj/b.go"}) {
		t.Fatalf("unchanged codex:two = %+v", two)
	}

	// Deleting codex:two prunes it from the session cache while older claude:three hits cache.
	d.Delete("codex:two")
	queried = nil
	fourth, err := x.Sessions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(fourth) != 2 || slices.Contains(queried, "claude:three") {
		t.Fatalf("after delete: len=%d queried=%v", len(fourth), queried)
	}
	x.mu.Lock()
	_, stillCached := x.sessCache["codex:two"]
	x.mu.Unlock()
	if stillCached {
		t.Fatal("deleted session remained in sessCache")
	}
}

func TestSessionsCacheInvalidatesOnStockReparseAndFormatChange(t *testing.T) {
	ctx := context.Background()
	d := waketest.New(t, t.TempDir())
	total := int64(500)
	d.Put(waketest.Session{Key: "codex:one", Agent: "codex", UpdatedAt: 1000, Tokens: &total},
		waketest.Message{Role: "assistant", Text: "first"})
	d.Structure("codex:one", 1, sessions.Message{
		Usage: &sessions.Usage{Input: 7, Output: 3},
		Calls: []sessions.Call{{Call: "c1", Tool: "edit", Output: "ok", Files: []sessions.File{{Path: "/p/x.go", Op: "change"}}}},
	})
	d.Put(waketest.Session{Key: "codex:two", Agent: "codex", UpdatedAt: 2000},
		waketest.Message{Role: "assistant", Text: "second"})
	d.Structure("codex:two", 1, sessions.Message{
		Usage: &sessions.Usage{Input: 9, Output: 4},
		Calls: []sessions.Call{{Call: "c2", Tool: "edit", Output: "ok", Files: []sessions.File{{Path: "/p/y.go", Op: "change"}}}},
	})
	d.Put(waketest.Session{Key: "codex:tail", Agent: "codex", UpdatedAt: 3000},
		waketest.Message{Role: "assistant", Text: "tail"})
	d.Structure("codex:tail", 1, sessions.Message{
		Usage: &sessions.Usage{Input: 1, Output: 1},
		Calls: []sessions.Call{{Call: "c3", Tool: "edit", Output: "ok"}},
	})

	x := Open(d.Path)
	defer x.Close()
	var logBuf bytes.Buffer
	x.Log = slog.New(slog.NewTextHandler(&logBuf, nil))

	var queried []string
	x.onDetailQuery = func(key string) { queried = append(queried, key) }

	list, err := x.Sessions(ctx)
	if err != nil || len(list) != 3 {
		t.Fatalf("initial: %d %v", len(list), err)
	}

	// Simulate stock Wake writer inserting a message row without updating file_mtime/file_size/structure_sessions.
	d.Exec(`INSERT INTO messages(session_key,seq,role,text) VALUES ('codex:one',2,'assistant','stock reparse')`)
	queried = nil
	list, err = x.Sessions(ctx)
	if err != nil || len(list) != 3 {
		t.Fatalf("after stock reparse: %d %v", len(list), err)
	}
	if slices.Contains(queried, "codex:one") || slices.Contains(queried, "codex:two") {
		t.Fatalf("neither stale codex:one nor older unchanged codex:two should query detail tables, got %v", queried)
	}
	m := byKey(list)
	one := m["codex:one"]
	if one.Structure != 0 || one.ToolCalls != nil || one.ToolErrors != nil || len(one.Files) != 0 {
		t.Fatalf("stale session retained structure: %+v", one)
	}
	if one.Tokens == nil || one.Tokens.Total == nil || *one.Tokens.Total != 500 || one.Tokens.Input != nil {
		t.Fatalf("stale session tokens fallback = %+v", one.Tokens)
	}
	if m["codex:two"].Structure != 2 || *m["codex:two"].ToolCalls != 1 {
		t.Fatalf("unrelated session affected: %+v", m["codex:two"])
	}
	if strings.Count(logBuf.String(), "Wake session structure is stale; showing text only") != 1 {
		t.Fatalf("expected one-time stale note, got: %s", logBuf.String())
	}

	// Another call while still stale must not log again.
	if _, err := x.Sessions(ctx); err != nil {
		t.Fatal(err)
	}
	if strings.Count(logBuf.String(), "Wake session structure is stale; showing text only") != 1 {
		t.Fatalf("stale note repeated: %s", logBuf.String())
	}

	// Downgrading structure_format invalidates cached structure_format=2 entries.
	d.Exec(`UPDATE schema_meta SET value='1' WHERE key='structure_format'; UPDATE structure_sessions SET format='1' WHERE session_key='codex:two'`)
	queried = nil
	list, err = x.Sessions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(queried, []string{"codex:two"}) {
		t.Fatalf("format downgrade should re-query valid codex:two only, got %v", queried)
	}
	two := byKey(list)["codex:two"]
	if two.Structure != 1 || *two.ToolCalls != 1 || two.Tokens != nil || len(two.Files) != 0 {
		t.Fatalf("downgraded codex:two = %+v", two)
	}

	// fail() resets both the snapshot and per-session caches.
	x.mu.Lock()
	db := x.db
	x.mu.Unlock()
	x.fail(db)
	queried = nil
	list, err = x.Sessions(ctx)
	if err != nil || len(list) != 3 {
		t.Fatalf("after fail(): %d %v", len(list), err)
	}
	if !slices.Equal(queried, []string{"codex:two"}) {
		t.Fatalf("after fail() expected detail query for valid codex:two, got %v", queried)
	}
}

func TestSessionsCacheRefreshesSoleSessionRowIDReuse(t *testing.T) {
	ctx := context.Background()
	d := waketest.New(t, t.TempDir())
	d.Put(waketest.Session{Key: "claude:sole", Agent: "claude", UpdatedAt: 1000},
		waketest.Message{Role: "assistant", Text: "sole message"})
	d.Structure("claude:sole", 1, sessions.Message{
		Usage: &sessions.Usage{Input: 10, Output: 5},
		Calls: []sessions.Call{{
			Call: "c1", Tool: "edit", Output: "ok", Error: false,
			Files: []sessions.File{{Path: "/proj/sole.go", Op: "change"}},
		}},
	})

	x := Open(d.Path)
	defer x.Close()

	var fastHits int
	var queried []string
	x.onFastPathHit = func() { fastHits++ }
	x.onDetailQuery = func(key string) { queried = append(queried, key) }

	list, err := x.Sessions(ctx)
	if err != nil || len(list) != 1 {
		t.Fatalf("initial: %d %v", len(list), err)
	}
	if list[0].ToolErrors == nil || *list[0].ToolErrors != 0 {
		t.Fatalf("initial ToolErrors = %v, want 0", list[0].ToolErrors)
	}

	// Unchanged DB still takes the snapshot fast path with 0 detail queries.
	queried = nil
	if _, err := x.Sessions(ctx); err != nil {
		t.Fatal(err)
	}
	if fastHits != 1 || len(queried) != 0 {
		t.Fatalf("second call: fastHits=%d queried=%v, want fast path hit", fastHits, queried)
	}

	// Rebuild structure_sessions (DELETE + INSERT reusing st.rowid == 1) and flip
	// tool_calls.is_error 0 -> 1 while keeping file_mtime, file_size, rows, format identical.
	d.Exec(`
		DELETE FROM tool_calls WHERE session_key = 'claude:sole';
		INSERT INTO tool_calls(session_key, seq, idx, call_id, name, input, output, is_error, child_id)
		VALUES ('claude:sole', 1, 0, 'c1', 'edit', '', 'failed', 1, '');
		CREATE TEMP TABLE saved_st AS SELECT * FROM structure_sessions WHERE session_key = 'claude:sole';
		DELETE FROM structure_sessions WHERE session_key = 'claude:sole';
		INSERT INTO structure_sessions SELECT * FROM saved_st;
		DROP TABLE saved_st;
	`)

	var rowid int64
	if err := x.db.QueryRowContext(ctx, `SELECT rowid FROM structure_sessions WHERE session_key = 'claude:sole'`).Scan(&rowid); err != nil || rowid != 1 {
		t.Fatalf("expected reused st.rowid == 1, got %d (%v)", rowid, err)
	}

	queried = nil
	refreshed, err := x.Sessions(ctx)
	if err != nil || len(refreshed) != 1 {
		t.Fatalf("after sole reparse: %d %v", len(refreshed), err)
	}
	if !slices.Equal(queried, []string{"claude:sole"}) {
		t.Fatalf("sole session reparse did not re-query detail tables: queried=%v", queried)
	}
	if refreshed[0].ToolErrors == nil || *refreshed[0].ToolErrors != 1 {
		t.Fatalf("refreshed ToolErrors = %v, want 1", refreshed[0].ToolErrors)
	}
}

func TestSessionsCacheConcurrentCalls(t *testing.T) {
	ctx := context.Background()
	d := waketest.New(t, t.TempDir())
	d.Put(waketest.Session{Key: "claude:c1", Agent: "claude", UpdatedAt: 1000},
		waketest.Message{Role: "assistant", Text: "hi"})
	d.Structure("claude:c1", 1, sessions.Message{
		Usage: &sessions.Usage{Input: 5, Output: 5},
		Calls: []sessions.Call{{Call: "c", Tool: "edit", Files: []sessions.File{{Path: "/a", Op: "change"}}}},
	})
	x := Open(d.Path)
	defer x.Close()

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 5 {
				list, err := x.Sessions(ctx)
				if err != nil {
					errs <- err
					return
				}
				if len(list) != 1 || list[0].ToolCalls == nil || *list[0].ToolCalls != 1 || len(list[0].Files) != 1 || list[0].Files[0] != "/a" {
					errs <- fmt.Errorf("unexpected session: %+v", list)
					return
				}
				// Mutate returned session to verify isolation under -race.
				*list[0].ToolCalls = 42
				list[0].Files[0] = "/race"
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
}
