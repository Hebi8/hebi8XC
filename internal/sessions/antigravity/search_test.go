package antigravity

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Hebi8/hebi8XC/internal/sessions"
	"github.com/Hebi8/hebi8XC/internal/sessions/antigravity/acptest"
)

func TestSearchACPTextThinkingAndFiles(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "conversations")
	if e := os.Mkdir(dir, 0700); e != nil {
		t.Fatal(e)
	}
	d := acptest.New(t, dir, "example")
	d.Put(0, "user", `"quoted" AND NEAR * : ^ -- 中文测试 js`, "", "", 1000)
	d.Put(1, "assistant", "answer", "", "", 2000)
	d.Transcript(map[string]any{"step_index": 1, "type": "PLANNER_RESPONSE", "thinking": "hidden rationale", "tool_calls": []any{map[string]any{"name": "write_to_file", "args": map[string]any{"TargetFile": "/home/alice/project/sessions/store.go", "CodeContent": "needle"}}}}, map[string]any{"step_index": 2, "type": "TOOL_RESULT", "content": "done", "status": "DONE"})
	x := Open(dir)
	for _, term := range []string{"quoted", "AND", "NEAR", "*", ":", "^", "--", "中文", "中文测试", "js", "rationale", "needle"} {
		r, e := sessions.ScanSearch(ctx, x, sessions.SearchQuery{Terms: []string{term}, Limit: 50})
		if e != nil || len(r.Hits) < 1 {
			t.Fatal(term, len(r.Hits), e)
		}
	}
	r, e := sessions.ScanSearch(ctx, x, sessions.SearchQuery{File: "sessions/store.go", Limit: 50})
	if e != nil || len(r.Hits) != 1 || r.Hits[0].Call == nil {
		t.Fatal(r, e)
	}
	r, e = sessions.ScanSearch(ctx, x, sessions.SearchQuery{File: "xstore.go", Limit: 50})
	if e != nil || len(r.Hits) != 0 {
		t.Fatal(r, e)
	}
}

func TestSearchACPCallOutput(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "conversations")
	if e := os.Mkdir(dir, 0700); e != nil {
		t.Fatal(e)
	}
	d := acptest.New(t, dir, "acpout")
	d.Put(0, "user", "run tests", "", "", 1000)
	d.Put(1, "assistant", "running commands", "", "", 2000)
	d.Transcript(
		map[string]any{"step_index": 0, "type": "USER_INPUT", "content": "run tests"},
		map[string]any{"step_index": 1, "type": "PLANNER_RESPONSE", "tool_calls": []any{
			map[string]any{"name": "view_file", "args": map[string]any{"AbsolutePath": "/home/alice/p/a.go", "note": "alpha"}},
			map[string]any{"name": "run_command", "args": map[string]any{"command": "go test"}},
			map[string]any{"name": "run_command", "args": map[string]any{"command": "bothmark in"}},
		}},
		map[string]any{"step_index": 2, "type": "VIEW_FILE", "content": "beta viewout", "status": "DONE"},
		map[string]any{"step_index": 3, "type": "RUN_COMMAND", "content": "FAIL: panic trace err99", "status": "ERROR", "exit_code": 1},
		map[string]any{"step_index": 4, "type": "RUN_COMMAND", "content": "bothmark out", "status": "DONE"},
	)
	x := Open(dir)

	// Multi-term match in output combined with --tool and --errors.
	r, e := sessions.ScanSearch(ctx, x, sessions.SearchQuery{Terms: []string{"panic trace", "err99"}, Tool: "run_command", Errors: true, Limit: 50})
	if e != nil || len(r.Hits) != 1 || r.Hits[0].Call == nil || *r.Hits[0].Call != 1 || !strings.Contains(r.Hits[0].Snippet, "panic trace") {
		t.Fatalf("acp output hit = %+v, %v", r, e)
	}
	// Cross-call filter must not match view_file output under run_command filter.
	r, e = sessions.ScanSearch(ctx, x, sessions.SearchQuery{Terms: []string{"viewout"}, Tool: "run_command", Limit: 50})
	if e != nil || len(r.Hits) != 0 {
		t.Fatalf("acp cross-call false match = %+v, %v", r, e)
	}
	// Split terms across input vs output must not match.
	r, e = sessions.ScanSearch(ctx, x, sessions.SearchQuery{Terms: []string{"alpha", "beta"}, Limit: 50})
	if e != nil || len(r.Hits) != 0 {
		t.Fatalf("acp split input/output false match = %+v, %v", r, e)
	}
	// Both input and output matching counts once in by-session and prefers input snippet.
	r, e = sessions.ScanSearch(ctx, x, sessions.SearchQuery{Terms: []string{"bothmark"}, Limit: 50})
	if e != nil || len(r.Hits) != 1 || r.Hits[0].Call == nil || *r.Hits[0].Call != 2 || !strings.Contains(r.Hits[0].Snippet, "bothmark in") {
		t.Fatalf("acp both input+output = %+v, %v", r, e)
	}
	r, e = sessions.ScanSearch(ctx, x, sessions.SearchQuery{Terms: []string{"bothmark"}, BySession: true, Limit: 50})
	if e != nil || len(r.Sessions) != 1 || r.Sessions[0].Hits != 1 {
		t.Fatalf("acp both input+output by-session = %+v, %v", r, e)
	}
}

func TestSearchACPCallInputOutputBound16KiB(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "conversations")
	if e := os.Mkdir(dir, 0700); e != nil {
		t.Fatal(e)
	}
	d := acptest.New(t, dir, "acpbound")
	d.Put(0, "user", "big step", "", "", 1000)
	d.Put(1, "assistant", "checked", "", "", 2000)
	longIn := "IN_WITHIN_16K " + strings.Repeat("x", 16<<10) + " IN_BEYOND_16K"
	longOut := "OUT_WITHIN_16K " + strings.Repeat("y", 16<<10) + " OUT_BEYOND_16K"
	d.Transcript(
		map[string]any{"step_index": 0, "type": "USER_INPUT", "content": "big step"},
		map[string]any{"step_index": 1, "type": "PLANNER_RESPONSE", "tool_calls": []any{
			map[string]any{"name": "run_command", "args": map[string]any{"command": longIn}},
		}},
		map[string]any{"step_index": 2, "type": "RUN_COMMAND", "content": longOut, "status": "DONE"},
	)
	x := Open(dir)

	for _, term := range []string{"IN_WITHIN_16K", "OUT_WITHIN_16K"} {
		r, e := sessions.ScanSearch(ctx, x, sessions.SearchQuery{Terms: []string{term}, Limit: 50})
		if e != nil || len(r.Hits) != 1 || r.Hits[0].Call == nil || *r.Hits[0].Call != 0 {
			t.Fatalf("within-16k %s = %+v, %v", term, r, e)
		}
	}
	for _, term := range []string{"IN_BEYOND_16K", "OUT_BEYOND_16K"} {
		r, e := sessions.ScanSearch(ctx, x, sessions.SearchQuery{Terms: []string{term}, Limit: 50})
		if e != nil || len(r.Hits) != 0 {
			t.Fatalf("beyond-16k %s unexpectedly matched = %+v, %v", term, r, e)
		}
	}
}
