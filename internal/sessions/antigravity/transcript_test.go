package antigravity

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/sessions"
	"github.com/Hebi8/hebi8XC/internal/sessions/antigravity/acptest"
)

func TestTranscriptStructureKeepsDatabaseText(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "conversations")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	d := acptest.New(t, dir, "example")
	full := strings.Repeat("full database text ", 20000)
	d.Put(0, "user", "question", "", "", 1700000000000)
	d.Put(1, "assistant", full, "", "model-x", 1700000001000)
	d.Put(2, "assistant", "", "", "model-x", 1700000002000)
	d.Exec("INSERT INTO steps VALUES (3,21,3,X'',X'')")
	x := Open(dir)
	plain, err := x.Sessions(ctx)
	if err != nil || plain[0].Messages != 2 {
		t.Fatal(err)
	}
	write := func(result string) {
		d.Transcript(
			map[string]any{"step_index": 0, "type": "USER_INPUT", "content": "wrapped question"},
			map[string]any{"step_index": 1, "type": "PLANNER_RESPONSE", "content": "truncated transcript", "thinking": "reason", "input_tokens": 7, "output_tokens": 5, "cache_read_tokens": 3},
			map[string]any{"step_index": 2, "type": "PLANNER_RESPONSE", "tool_calls": []any{map[string]any{"name": "shell", "args": map[string]any{"command": "false"}}}},
			map[string]any{"step_index": 3, "type": "RUN_COMMAND", "content": result, "status": "ERROR", "exit_code": 1, "error": "failed"},
		)
	}
	write("failed")
	list, err := x.Sessions(ctx)
	if err != nil || list[0].Messages != 3 || list[0].Stamp == plain[0].Stamp || *list[0].ToolCalls != 1 || *list[0].ToolErrors != 1 {
		t.Fatal("metadata", err)
	}
	msgs, more, err := x.Messages(ctx, "antigravity-acp:example", 0, 10, sessions.PageBudget)
	if err != nil || more || len(msgs) != 3 {
		t.Fatalf("read %d %v %v", len(msgs), more, err)
	}
	if msgs[1].Text != full || msgs[1].Truncated || msgs[1].Thinking != "reason" || msgs[1].Usage == nil || *msgs[1].Usage != (sessions.Usage{Input: 7, Output: 5, CacheRead: 3}) {
		t.Fatal("text/thinking/usage")
	}
	if msgs[2].Text != "" || msgs[2].ID != 3 || msgs[2].Seq != 2 || len(msgs[2].Calls) != 1 || !msgs[2].Calls[0].Error || msgs[2].Calls[0].Output != "failed" {
		t.Fatal("empty host/results")
	}
	write("completed with a longer error")
	next, err := x.Sessions(ctx)
	if err != nil || next[0].Stamp == list[0].Stamp {
		t.Fatal("transcript change did not invalidate stamp", err)
	}
	if err := os.Remove(transcriptPath(d.Path)); err != nil {
		t.Fatal(err)
	}
	msgs, _, err = x.Messages(ctx, "antigravity-acp:example", 0, 10, sessions.PageBudget)
	if err != nil || len(msgs) != 2 || msgs[1].Kind != "" || msgs[1].Usage != nil || len(msgs[1].Calls) != 0 {
		t.Fatal("no transcript fallback", err)
	}
}

func TestBadTranscriptLinesKeepSession(t *testing.T) {
	for name, bad := range map[string]string{
		"partial tail":     `{"step_index":2,"type":`,
		"empty line":       "\n",
		"string exit code": "{\"step_index\":2,\"type\":\"RUN_COMMAND\",\"exit_code\":\"1\"}\n",
		"object content":   "{\"step_index\":2,\"type\":\"RUN_COMMAND\",\"content\":{}}\n",
	} {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "conversations")
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
			d := acptest.New(t, dir, "example")
			d.Put(0, "user", "database question", "", "", 1700000000000)
			d.Put(1, "assistant", "database answer", "", "", 1700000001000)
			d.Transcript(map[string]any{"step_index": 1, "type": "PLANNER_RESPONSE", "thinking": "valid structure"})
			store, err := sessions.OpenStore(filepath.Join(t.TempDir(), "sessions.db"), func() time.Time { return time.Unix(1700000000, 0) })
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			x := Open(dir)
			list, err := x.Sessions(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.SetLocal(ctx, "desk", list); err != nil {
				t.Fatal(err)
			}
			f, err := os.OpenFile(transcriptPath(d.Path), os.O_APPEND|os.O_WRONLY, 0600)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteString(bad); err != nil {
				t.Fatal(err)
			}
			f.Close()
			// The cached reader and a fresh reader after restart must both retain it.
			for _, reader := range []*Index{x, Open(dir)} {
				list, err := reader.Sessions(ctx)
				if err != nil || len(list) != 1 {
					t.Fatalf("sessions: %v %v", list, err)
				}
				if _, err := store.SetLocal(ctx, "desk", list); err != nil {
					t.Fatal(err)
				}
				_, _, ok, err := store.Lookup(ctx, "desk", "antigravity-acp:example")
				if err != nil || !ok {
					t.Fatal("session deleted after bad transcript", err)
				}
				msgs, more, err := reader.Messages(ctx, "antigravity-acp:example", 0, 10, sessions.PageBudget)
				if err != nil || more || len(msgs) != 2 || msgs[0].Text != "database question" || msgs[1].Text != "database answer" || msgs[1].Thinking != "valid structure" {
					t.Fatalf("messages: %+v %v %v", msgs, more, err)
				}
			}
		})
	}
}

func TestTranscriptCountsOnlyDatabaseSteps(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "conversations")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	d := acptest.New(t, dir, "example")
	d.Put(0, "assistant", "database answer", "", "", 1700000000000)
	d.Exec("INSERT INTO steps VALUES (2,21,3,X'',X'')")
	call := []any{map[string]any{"name": "shell", "args": "false"}}
	d.Transcript(
		map[string]any{"step_index": 0, "type": "PLANNER_RESPONSE", "tool_calls": call, "status": "ERROR"},
		map[string]any{"step_index": 1, "type": "PLANNER_RESPONSE", "tool_calls": call, "status": "ERROR"},
		map[string]any{"step_index": 2, "type": "PLANNER_RESPONSE", "tool_calls": call, "status": "ERROR"},
	)
	x := Open(dir)
	list, err := x.Sessions(ctx)
	if err != nil || len(list) != 1 || *list[0].ToolCalls != 1 || *list[0].ToolErrors != 1 {
		t.Fatalf("counts: %+v %v", list, err)
	}
	msgs, _, err := x.Messages(ctx, "antigravity-acp:example", 0, 10, sessions.PageBudget)
	if err != nil || len(msgs) != 1 || len(msgs[0].Calls) != 1 || !msgs[0].Calls[0].Error {
		t.Fatalf("messages: %+v %v", msgs, err)
	}
}

// appendTranscript adds raw lines, which d.Transcript would have encoded.
func appendTranscript(t *testing.T, path, lines string) {
	t.Helper()
	f, err := os.OpenFile(transcriptPath(path), os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(lines); err != nil {
		t.Fatal(err)
	}
}

func TestDamagedTranscriptStepKeepsItsPlace(t *testing.T) {
	const (
		twoCalls = `{"step_index":1,"type":"PLANNER_RESPONSE","tool_calls":[{"name":"first","args":"a"},{"name":"second","args":"b"}]}` + "\n"
		oneCall  = `{"step_index":1,"type":"PLANNER_RESPONSE","tool_calls":[{"name":"earlier","args":"a"}]}` + "\n"
	)
	for name, tc := range map[string]struct {
		lines string
		want  []sessions.Call
	}{
		"mistyped result": {
			twoCalls + `{"step_index":2,"type":"RUN_COMMAND","exit_code":"1","content":"first output"}` + "\n" +
				`{"step_index":3,"type":"RUN_COMMAND","content":"second output"}` + "\n",
			[]sessions.Call{{Call: "step-1-0", Tool: "first", Input: "a"}, {Call: "step-1-1", Tool: "second", Input: "b", Output: "second output"}},
		},
		"mistyped planner": {
			oneCall + `{"step_index":2,"type":"PLANNER_RESPONSE","content":{}}` + "\n" +
				`{"step_index":3,"type":"RUN_COMMAND","status":"ERROR","content":"belongs to the lost step"}` + "\n",
			[]sessions.Call{{Call: "step-1-0", Tool: "earlier", Input: "a"}},
		},
		"valid steps after a line that is not JSON": {
			twoCalls + "{\"step_index\":2,\"type\":\n" + `{"step_index":3,"type":"RUN_COMMAND","content":"first output"}` + "\n",
			[]sessions.Call{{Call: "step-1-0", Tool: "first", Input: "a", Output: "first output"}, {Call: "step-1-1", Tool: "second", Input: "b"}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "conversations")
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
			d := acptest.New(t, dir, "example")
			d.Put(0, "user", "question", "", "", 1700000000000)
			d.Put(1, "assistant", "answer", "", "", 1700000001000)
			d.Transcript()
			appendTranscript(t, d.Path, tc.lines)
			msgs, _, err := Open(dir).Messages(ctx, "antigravity-acp:example", 0, 10, sessions.PageBudget)
			if err != nil || len(msgs) != 2 || !reflect.DeepEqual(msgs[1].Calls, tc.want) {
				t.Fatalf("messages: %+v %v, want calls %+v", msgs, err, tc.want)
			}
		})
	}
}

func TestUnreadableTranscriptLeavesDatabaseText(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "conversations")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	d := acptest.New(t, dir, "example")
	d.Put(0, "user", "question", "", "", 1700000000000)
	// A directory opens and then fails to read, on every platform.
	if err := os.MkdirAll(transcriptPath(d.Path), 0700); err != nil {
		t.Fatal(err)
	}
	x := Open(dir)
	list, err := x.Sessions(ctx)
	if err != nil || len(list) != 1 {
		t.Fatalf("sessions: %+v %v", list, err)
	}
	msgs, _, err := x.Messages(ctx, "antigravity-acp:example", 0, 10, sessions.PageBudget)
	if err != nil || len(msgs) != 1 || msgs[0].Text != "question" {
		t.Fatalf("messages: %+v %v", msgs, err)
	}
}

func TestExplicitToolFiles(t *testing.T) {
	cwd := filepath.Join(t.TempDir(), "project")
	absolute := filepath.Join(cwd, "absolute.go")
	for _, tc := range []struct{ tool, field, op string }{
		{"client_create_file", "target_file", "change"},
		{"client_edit_file", "target_file", "change"},
		{"write_to_file", "TargetFile", "change"},
		{"replace_file_content", "TargetFile", "change"},
		{"write_file", "Path", "change"},
		{"edit_file", "Path", "change"},
		{"client_view_file", "absolute_path", "read"},
		{"view_file", "AbsolutePath", "read"},
		{"view_file", "absolute_path", "read"},
		{"read_file", "Path", "read"},
	} {
		t.Run(tc.tool+tc.field, func(t *testing.T) {
			for _, path := range []string{"src/../main.go", absolute} {
				raw, _ := json.Marshal(map[string]string{tc.field: path})
				want := path
				if !filepath.IsAbs(path) {
					want = filepath.Join(cwd, path)
				}
				got := toolFiles(tc.tool, string(raw), cwd)
				if !reflect.DeepEqual(got, []sessions.File{{Path: want, Op: tc.op}}) {
					t.Fatalf("files: %+v", got)
				}
			}
		})
	}
	for _, tc := range []struct{ tool, input, cwd string }{
		{"run_command", `{"command":"rm main.go","TargetFile":"main.go"}`, cwd},
		{"call_mcp_tool", `{"TargetFile":"main.go"}`, cwd},
		{"unknown_edit", `{"TargetFile":"main.go"}`, cwd},
		{"write_to_file", `{"TargetFile":123}`, cwd},
		{"write_to_file", `{"TargetFile":""}`, cwd},
		{"write_to_file", `not json`, cwd},
	} {
		if got := toolFiles(tc.tool, tc.input, tc.cwd); len(got) != 0 {
			t.Fatalf("unexpected files: %+v", got)
		}
	}
}

func TestTranscriptSessionTokensAndFiles(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "conversations")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	d := acptest.New(t, dir, "example")
	cwd := filepath.Join(t.TempDir(), "project")
	d.CWD(cwd)
	d.Put(0, "assistant", "answer", "", "", 1700000000000)
	d.Put(7, "assistant", "another answer", "", "", 1700000007000)
	d.Exec("INSERT INTO steps VALUES (8,21,3,X'',X'')")
	call := func(name, field, path string) map[string]any {
		return map[string]any{"name": name, "args": map[string]any{field: path}}
	}
	d.Transcript(
		map[string]any{"step_index": 0, "type": "PLANNER_RESPONSE", "input_tokens": 7, "output_tokens": 5, "cache_read_tokens": 3, "tool_calls": []any{
			call("client_create_file", "target_file", "a.go"),
			call("client_edit_file", "target_file", "a.go"),
			call("replace_file_content", "TargetFile", "failed.go"),
			call("view_file", "AbsolutePath", "read.go"),
			call("run_command", "command", "touch shell.go"),
			call("write_to_file", "TargetFile", "pending.go"),
		}},
		map[string]any{"step_index": 1, "type": "CODE_ACTION", "content": "created", "status": "DONE"},
		map[string]any{"step_index": 2, "type": "CODE_ACTION", "content": "edited", "status": "DONE"},
		map[string]any{"step_index": 3, "type": "CODE_ACTION", "content": "failure", "exit_code": 1},
		map[string]any{"step_index": 4, "type": "VIEW_FILE", "content": "text"},
		map[string]any{"step_index": 5, "type": "RUN_COMMAND", "content": "done"},
		// The pending call has no result before the next planner step.
		map[string]any{"step_index": 7, "type": "PLANNER_RESPONSE", "input_tokens": 11, "output_tokens": 2, "cache_read_tokens": 4, "tool_calls": []any{
			map[string]any{"name": "write_to_file", "args": `{"TargetFile":"b.go"}`},
		}},
		map[string]any{"step_index": 8, "type": "CODE_ACTION", "content": "written"},
		// Orphan and non-message transcript rows do not contribute usage.
		map[string]any{"step_index": 9, "type": "PLANNER_RESPONSE", "input_tokens": 999},
	)
	x := Open(dir)
	list, err := x.Sessions(ctx)
	if err != nil || len(list) != 1 {
		t.Fatalf("sessions: %+v %v", list, err)
	}
	s := list[0]
	if s.Tokens == nil || s.Tokens.Total != nil || *s.Tokens.Input != 18 || *s.Tokens.Output != 7 || *s.Tokens.CacheRead != 7 || s.Tokens.CacheWrite != nil {
		t.Fatalf("tokens: %+v", s.Tokens)
	}
	if !reflect.DeepEqual(s.Files, []string{filepath.Join(cwd, "a.go"), filepath.Join(cwd, "pending.go"), filepath.Join(cwd, "b.go")}) {
		t.Fatalf("files: %v", s.Files)
	}
	msgs, _, err := x.Messages(ctx, "antigravity-acp:example", 0, 10, sessions.PageBudget)
	if err != nil || len(msgs) != 2 || len(msgs[0].Calls) != 6 || len(msgs[0].Calls[2].Files) != 1 || !msgs[0].Calls[2].Error || msgs[0].Calls[3].Files[0].Op != "read" || len(msgs[0].Calls[4].Files) != 0 || len(msgs[1].Calls[0].Files) != 1 {
		t.Fatalf("messages: %+v %v", msgs, err)
	}
	// A cwd-only change invalidates both the metadata and relative file paths.
	nextCWD := filepath.Join(cwd, "nested")
	d.CWD(nextCWD)
	list, err = x.Sessions(ctx)
	if err != nil || list[0].Stamp == s.Stamp || list[0].Files[0] != filepath.Join(nextCWD, "a.go") {
		t.Fatalf("cwd update: %+v %v", list, err)
	}
	if err := os.Remove(transcriptPath(d.Path)); err != nil {
		t.Fatal(err)
	}
	list, err = x.Sessions(ctx)
	if err != nil || list[0].Tokens != nil || len(list[0].Files) != 0 {
		t.Fatalf("no transcript: %+v %v", list, err)
	}
}

func TestTranscriptFileCapAndKnownZeroUsage(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "conversations")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	d := acptest.New(t, dir, "example")
	cwd := filepath.Join(t.TempDir(), "project")
	d.CWD(cwd)
	d.Put(0, "assistant", "answer", "", "", 1700000000000)
	var calls []any
	for i := 0; i < 505; i++ {
		calls = append(calls, map[string]any{"name": "client_create_file", "args": map[string]any{"target_file": fmt.Sprintf("file-%03d", i)}})
	}
	steps := []any{map[string]any{"step_index": 0, "type": "PLANNER_RESPONSE", "input_tokens": 0, "tool_calls": calls}}
	for i := 0; i < 505; i++ {
		steps = append(steps, map[string]any{"step_index": i + 1, "type": "CODE_ACTION", "content": "done"})
	}
	d.Transcript(steps...)
	list, err := Open(dir).Sessions(ctx)
	if err != nil || len(list) != 1 || len(list[0].Files) != 500 || list[0].Files[499] != filepath.Join(cwd, "file-499") || list[0].Tokens == nil || *list[0].Tokens.Input != 0 {
		t.Fatalf("cap/zero: %+v %v", list, err)
	}
}

func TestRelativeFileWithoutCWD(t *testing.T) {
	for _, cwd := range []string{"", "relative/project"} {
		got := toolFiles("write_to_file", `{"TargetFile":"../main.go"}`, cwd)
		if !reflect.DeepEqual(got, []sessions.File{{Path: "../main.go", Op: "change"}}) {
			t.Fatalf("files: %+v", got)
		}
	}
}

func TestTranscriptDoubleEncodedFileArguments(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "conversations")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	d := acptest.New(t, dir, "example")
	cwd := filepath.Join(t.TempDir(), "project")
	d.CWD(cwd)
	d.Put(0, "assistant", "edited", "", "", 1000)
	d.Transcript(map[string]any{"step_index": 0, "type": "PLANNER_RESPONSE", "tool_calls": []any{
		map[string]any{"name": "write_to_file", "args": map[string]any{"TargetFile": `"/home/alice/src/a.go"`}},
		map[string]any{"name": "client_edit_file", "args": map[string]any{"target_file": `"b.go"`}},
	}})
	x := Open(dir)
	list, err := x.Sessions(ctx)
	if err != nil || len(list) != 1 || !reflect.DeepEqual(list[0].Files, []string{"/home/alice/src/a.go", filepath.Join(cwd, "b.go")}) {
		t.Fatalf("file paths: %+v %v", list, err)
	}
	msgs, _, err := x.Messages(ctx, "antigravity-acp:example", 0, 10, sessions.PageBudget)
	if err != nil || msgs[0].Calls[0].Files[0].Path != "/home/alice/src/a.go" {
		t.Fatal("quoted call path", err)
	}
}

func TestTranscriptCacheReusesAcrossPagesAndInvalidates(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "conversations")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	cwd1 := filepath.Join(t.TempDir(), "ws1")
	cwd2 := filepath.Join(t.TempDir(), "ws2")

	d := acptest.New(t, dir, "s0")
	d.CWD(cwd1)
	for step := int64(0); step < 6; step++ {
		d.Put(step, "assistant", fmt.Sprintf("msg %d", step), "", "model-x", 1000+step)
	}
	d.Transcript(
		map[string]any{"step_index": 0, "type": "PLANNER_RESPONSE", "tool_calls": []any{map[string]any{"name": "client_edit_file", "args": map[string]any{"target_file": "rel.go"}}}},
		map[string]any{"step_index": 3, "type": "PLANNER_RESPONSE", "thinking": "cached thought"},
	)

	x := Open(dir)
	// Multi-page read of s0 must parse transcript.jsonl only ONCE across all pages.
	var after int64
	pages := 0
	for {
		msgs, more, err := x.Messages(ctx, "antigravity-acp:s0", after, 2, sessions.PageBudget)
		if err != nil {
			t.Fatal(err)
		}
		pages++
		if pages == 1 {
			if len(msgs) != 2 || len(msgs[0].Calls) != 1 || msgs[0].Calls[0].Files[0].Path != filepath.Join(cwd1, "rel.go") {
				t.Fatalf("page 1 files = %+v", msgs)
			}
			// Mutating returned slice must NOT corrupt the cached entry.
			msgs[0].Calls[0].Files[0].Path = "/mutated"
		}
		if !more || len(msgs) == 0 {
			break
		}
		after = msgs[len(msgs)-1].ID
	}
	if pages != 3 {
		t.Fatalf("pages = %d, want 3", pages)
	}
	if got := x.transcriptParses.Load(); got != 1 {
		t.Fatalf("transcript parses across 3 pages = %d, want 1", got)
	}
	// Re-reading page 1 still returns original unmutated path from cache.
	msgsAgain, _, err := x.Messages(ctx, "antigravity-acp:s0", 0, 2, sessions.PageBudget)
	if err != nil || msgsAgain[0].Calls[0].Files[0].Path != filepath.Join(cwd1, "rel.go") {
		t.Fatalf("cache mutated: %+v %v", msgsAgain, err)
	}
	if got := x.transcriptParses.Load(); got != 1 {
		t.Fatalf("transcript parses after re-read = %d, want 1", got)
	}

	// Changing .meta workspaceRoot must invalidate the cache and re-resolve relative paths.
	d.CWD(cwd2)
	msgsWS2, _, err := x.Messages(ctx, "antigravity-acp:s0", 0, 2, sessions.PageBudget)
	if err != nil || msgsWS2[0].Calls[0].Files[0].Path != filepath.Join(cwd2, "rel.go") {
		t.Fatalf("workspaceRoot change did not invalidate cache: %+v %v", msgsWS2, err)
	}
	if got := x.transcriptParses.Load(); got != 2 {
		t.Fatalf("transcript parses after workspaceRoot change = %d, want 2", got)
	}

	// Changing transcript file content/size must invalidate the cache.
	d.Transcript(
		map[string]any{"step_index": 0, "type": "PLANNER_RESPONSE", "thinking": "updated thought", "tool_calls": []any{map[string]any{"name": "client_edit_file", "args": map[string]any{"target_file": "rel2.go"}}}},
	)
	msgsUpdated, _, err := x.Messages(ctx, "antigravity-acp:s0", 0, 2, sessions.PageBudget)
	if err != nil || msgsUpdated[0].Thinking != "updated thought" || msgsUpdated[0].Calls[0].Files[0].Path != filepath.Join(cwd2, "rel2.go") {
		t.Fatalf("transcript edit did not invalidate cache: %+v %v", msgsUpdated, err)
	}
	if got := x.transcriptParses.Load(); got != 3 {
		t.Fatalf("transcript parses after transcript edit = %d, want 3", got)
	}

	// Opening 5 more sessions must bound cache size at transcriptCacheCap (4) and evict s0.
	for i := 1; i <= transcriptCacheCap+1; i++ {
		id := fmt.Sprintf("s%d", i)
		di := acptest.New(t, dir, id)
		di.Put(0, "assistant", "hi", "", "", 1000)
		di.Transcript(map[string]any{"step_index": 0, "type": "PLANNER_RESPONSE", "thinking": id})
		if _, _, err := x.Messages(ctx, "antigravity-acp:"+id, 0, 10, sessions.PageBudget); err != nil {
			t.Fatal(err)
		}
	}
	x.tMu.Lock()
	cacheLen := len(x.tCache)
	x.tMu.Unlock()
	if cacheLen != transcriptCacheCap {
		t.Fatalf("tCache len = %d, want %d", cacheLen, transcriptCacheCap)
	}
	beforeEvictedRead := x.transcriptParses.Load()
	if _, _, err := x.Messages(ctx, "antigravity-acp:s0", 0, 2, sessions.PageBudget); err != nil {
		t.Fatal(err)
	}
	if got := x.transcriptParses.Load(); got != beforeEvictedRead+1 {
		t.Fatalf("evicted session s0 was not reparsed: got %d want %d", got, beforeEvictedRead+1)
	}
}

func TestTranscriptFullPreferenceValidationAndCLITools(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "conversations")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	cwd := filepath.Join(t.TempDir(), "cli-repo")
	d := acptest.New(t, dir, "cli-full")
	// No .meta file: workspace URI comes from trajectory_metadata_blob.
	wsURI := "file://" + filepath.ToSlash(cwd)
	if !strings.HasPrefix(filepath.ToSlash(cwd), "/") {
		wsURI = "file:///" + filepath.ToSlash(cwd)
	}
	d.TrajectoryMeta(encodeWorkspace(wsURI, wsURI, "main"))
	d.Put(0, "user", "fix parser", "", "", 1700000000000)
	d.Put(1, "assistant", "updated files", "", "model-cli", 1700000001000)

	// Start with truncated transcript.jsonl only.
	d.Transcript(
		map[string]any{"step_index": 0, "type": "USER_INPUT", "content": "fix parser"},
		map[string]any{"step_index": 1, "type": "PLANNER_RESPONSE", "thinking": "short thought", "tool_calls": []any{
			map[string]any{"name": "read_file", "args": map[string]any{"Path": "sub/read.go"}},
		}},
		map[string]any{"step_index": 2, "type": "GENERIC", "content": "truncated output", "status": "DONE"},
	)

	x := OpenCLI(dir, nil)
	list1, err := x.Sessions(ctx)
	if err != nil || len(list1) != 1 || list1[0].Structure != 2 || *list1[0].ToolCalls != 1 || len(list1[0].Files) != 0 {
		t.Fatalf("short transcript sessions = %+v, %v", list1, err)
	}
	msgs1, _, err := x.Messages(ctx, "antigravity:cli-full", 0, 10, sessions.PageBudget)
	if err != nil || len(msgs1) != 2 || msgs1[1].Thinking != "short thought" || msgs1[1].Calls[0].Output != "truncated output" {
		t.Fatalf("short transcript msgs = %+v, %v", msgs1, err)
	}
	if !reflect.DeepEqual(msgs1[1].Calls[0].Files, []sessions.File{{Path: filepath.Join(cwd, "sub/read.go"), Op: "read"}}) {
		t.Fatalf("CLI read_file path = %+v", msgs1[1].Calls[0].Files)
	}

	// Creating transcript_full.jsonl must invalidate fileStamp and take precedence.
	d.TranscriptFull(
		map[string]any{"step_index": 0, "type": "USER_INPUT", "content": "fix parser"},
		map[string]any{"step_index": 1, "type": "PLANNER_RESPONSE", "thinking": "full thought", "tool_calls": []any{
			map[string]any{"name": "read_file", "args": map[string]any{"Path": "sub/read.go"}},
			map[string]any{"name": "edit_file", "args": map[string]any{"Path": "sub/edit.go"}},
			map[string]any{"name": "write_file", "args": map[string]any{"Path": filepath.Join(cwd, "new.go")}},
			map[string]any{"name": "write_file", "args": map[string]any{"Path": "failed.go"}},
		}},
		map[string]any{"step_index": 2, "type": "GENERIC", "content": "full file body", "status": "DONE"},
		map[string]any{"step_index": 3, "type": "GENERIC", "content": "edited ok", "status": "DONE"},
		map[string]any{"step_index": 4, "type": "GENERIC", "content": "written ok", "status": "DONE"},
		map[string]any{"step_index": 5, "type": "GENERIC", "content": "permission denied", "status": "ERROR"},
	)

	list2, err := x.Sessions(ctx)
	if err != nil || len(list2) != 1 || list2[0].Stamp == list1[0].Stamp || *list2[0].ToolCalls != 4 || *list2[0].ToolErrors != 1 {
		t.Fatalf("full transcript sessions = %+v, %v", list2, err)
	}
	wantFiles := []string{filepath.Join(cwd, "sub/edit.go"), filepath.Join(cwd, "new.go")}
	if !reflect.DeepEqual(list2[0].Files, wantFiles) {
		t.Fatalf("session Files = %v, want %v", list2[0].Files, wantFiles)
	}
	msgs2, _, err := x.Messages(ctx, "antigravity:cli-full", 0, 10, sessions.PageBudget)
	if err != nil || len(msgs2) != 2 || msgs2[1].Thinking != "full thought" || len(msgs2[1].Calls) != 4 || msgs2[1].Calls[0].Output != "full file body" {
		t.Fatalf("full transcript msgs = %+v, %v", msgs2, err)
	}

	// Corrupt/empty transcript_full.jsonl falls back cleanly to valid transcript.jsonl.
	if err := os.WriteFile(transcriptFullPath(d.Path), []byte("not json\n"), 0600); err != nil {
		t.Fatal(err)
	}
	msgsFallback, _, err := x.Messages(ctx, "antigravity:cli-full", 0, 10, sessions.PageBudget)
	if err != nil || len(msgsFallback) != 2 || msgsFallback[1].Thinking != "short thought" {
		t.Fatalf("fallback to transcript.jsonl failed: %+v, %v", msgsFallback, err)
	}

	// Removing transcript_full.jsonl invalidates stamp and keeps transcript.jsonl.
	if err := os.Remove(transcriptFullPath(d.Path)); err != nil {
		t.Fatal(err)
	}
	list3, err := x.Sessions(ctx)
	if err != nil || len(list3) != 1 || list3[0].Stamp == list2[0].Stamp || *list3[0].ToolCalls != 1 {
		t.Fatalf("after removing transcript_full: %+v, %v", list3, err)
	}

	// Session with messages + empty or all-corrupt transcript must NOT claim Structure=2.
	for name, content := range map[string]string{
		"empty":   "",
		"corrupt": "not-json\n{}\n",
	} {
		t.Run("invalid-transcript-"+name, func(t *testing.T) {
			if err := os.WriteFile(transcriptPath(d.Path), []byte(content), 0600); err != nil {
				t.Fatal(err)
			}
			fresh := OpenCLI(dir, nil)
			list, err := fresh.Sessions(ctx)
			if err != nil || len(list) != 1 || list[0].Structure != 0 || list[0].ToolCalls != nil {
				t.Fatalf("sessions(%s) = %+v, %v", name, list, err)
			}
			msgs, _, err := fresh.Messages(ctx, "antigravity:cli-full", 0, 10, sessions.PageBudget)
			if err != nil || len(msgs) != 2 || msgs[1].Structure != 0 || msgs[1].Kind != "" {
				t.Fatalf("messages(%s) = %+v, %v", name, msgs, err)
			}
		})
	}

	// Empty session (0 message steps) with clean 0-byte transcript vs corrupt transcript.
	emptyDB := acptest.New(t, dir, "cli-empty")
	emptyDB.TranscriptFull() // 0-byte clean file
	emptyList, err := OpenCLI(dir, nil).Sessions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var gotEmpty *sessions.Session
	for i := range emptyList {
		if emptyList[i].Key == "antigravity:cli-empty" {
			gotEmpty = &emptyList[i]
		}
	}
	if gotEmpty == nil || gotEmpty.Messages != 0 || gotEmpty.Structure != 2 || gotEmpty.ToolCalls == nil || *gotEmpty.ToolCalls != 0 {
		t.Fatalf("0-message clean empty transcript = %+v", gotEmpty)
	}
	if err := os.WriteFile(transcriptFullPath(emptyDB.Path), []byte("corrupt\n"), 0600); err != nil {
		t.Fatal(err)
	}
	emptyList2, err := OpenCLI(dir, nil).Sessions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	gotEmpty = nil
	for i := range emptyList2 {
		if emptyList2[i].Key == "antigravity:cli-empty" {
			gotEmpty = &emptyList2[i]
		}
	}
	if gotEmpty == nil || gotEmpty.Structure != 0 || gotEmpty.ToolCalls != nil {
		t.Fatalf("0-message corrupt transcript = %+v", gotEmpty)
	}
}
