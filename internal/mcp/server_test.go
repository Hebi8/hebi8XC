package mcp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Hebi8/hebi8XC/internal/control"
	"github.com/Hebi8/hebi8XC/internal/sessions"
)

func indexByID(t *testing.T, resps []map[string]any) map[string]map[string]any {
	t.Helper()
	out := make(map[string]map[string]any, len(resps))
	for _, r := range resps {
		raw, err := json.Marshal(r["id"])
		if err != nil {
			t.Fatal(err)
		}
		out[string(raw)] = r
	}
	return out
}

func decodeToolResult(t *testing.T, resp map[string]any) CallToolResult {
	t.Helper()
	if resp["error"] != nil {
		t.Fatalf("unexpected JSON-RPC error: %v", resp["error"])
	}
	b, err := json.Marshal(resp["result"])
	if err != nil {
		t.Fatal(err)
	}
	var res CallToolResult
	if err := json.Unmarshal(b, &res); err != nil {
		t.Fatal(err)
	}
	if len(res.Content) != 1 || res.Content[0].Type != "text" {
		t.Fatalf("unexpected tool content: %+v", res)
	}
	return res
}

func TestToolsListSchemasAndAnnotations(t *testing.T) {
	srv := New(Config{})
	resps := runNewlineRequests(t, srv, `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`)
	if len(resps) != 1 {
		t.Fatalf("got %d responses", len(resps))
	}
	result := resps[0]["result"].(map[string]any)
	tools := result["tools"].([]any)
	if len(tools) != 3 {
		t.Fatalf("got %d tools, want 3", len(tools))
	}
	wantNames := []string{"sessions", "search", "show"}
	for i, rawTool := range tools {
		tool := rawTool.(map[string]any)
		if tool["name"] != wantNames[i] {
			t.Errorf("tool[%d].name = %v, want %q", i, tool["name"], wantNames[i])
		}
		ann := tool["annotations"].(map[string]any)
		for k, want := range map[string]bool{
			"readOnlyHint":    true,
			"destructiveHint": false,
			"idempotentHint":  true,
			"openWorldHint":   false,
		} {
			got, exists := ann[k]
			if !exists || got != want {
				t.Errorf("tool %s annotation %s = %v (exists=%v), want %v", wantNames[i], k, got, exists, want)
			}
		}
		schema := tool["inputSchema"].(map[string]any)
		if schema["type"] != "object" {
			t.Errorf("tool %s inputSchema.type = %v", wantNames[i], schema["type"])
		}
		props := schema["properties"].(map[string]any)
		limitProp := props["limit"].(map[string]any)
		if limitProp["minimum"] != float64(0) {
			t.Errorf("tool %s limit.minimum = %v, want 0", wantNames[i], limitProp["minimum"])
		}
		if wantNames[i] == "search" {
			termsDesc := props["terms"].(map[string]any)["description"].(string)
			if !strings.Contains(termsDesc, "call output") {
				t.Errorf("search terms description missing call output: %q", termsDesc)
			}
		}
	}
}

func TestSessionsToolValidationParityAndQuery(t *testing.T) {
	loc := time.FixedZone("TEST", 9*3600)
	now := time.Date(2026, 10, 13, 12, 0, 0, 0, loc)
	var gotPath string
	srv := New(Config{
		Now: func() time.Time { return now },
		Client: fakeClient{fn: func(_ context.Context, path string, out any) error {
			gotPath = path
			*(out.(*sessions.Listing)) = sessions.Listing{
				Nodes:    []sessions.Node{{ID: "n1", Name: "desk", Self: true, Online: true, Sessions: 1}},
				Sessions: []sessions.Entry{{Ref: "desk/claude:a1", Key: "claude:a1", Title: "Fix parser"}},
			}
			return nil
		}},
	})

	// Omitted arguments uses defaults (limit=30).
	resps := runNewlineRequests(t, srv, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sessions"}}`)
	res := decodeToolResult(t, resps[0])
	if res.IsError {
		t.Fatalf("unexpected error: %s", res.Content[0].Text)
	}
	u, err := url.Parse(gotPath)
	if err != nil || u.Path != "/v1/sessions" || u.Query().Get("limit") != "30" {
		t.Fatalf("path = %q, err = %v", gotPath, err)
	}

	// limit: 0 uses tool default (30) for CLI parity.
	resZero := decodeToolResult(t, runNewlineRequests(t, srv, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sessions","arguments":{"limit":0}}}`)[0])
	if resZero.IsError {
		t.Fatalf("limit 0 error: %s", resZero.Content[0].Text)
	}
	u, _ = url.Parse(gotPath)
	if u.Query().Get("limit") != "30" {
		t.Errorf("limit 0 -> %q, want 30", u.Query().Get("limit"))
	}

	// limit > MaxPage is clamped to 500 (CLI parity).
	resClamp := decodeToolResult(t, runNewlineRequests(t, srv, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sessions","arguments":{"limit":999}}}`)[0])
	if resClamp.IsError {
		t.Fatalf("clamped limit error: %s", resClamp.Content[0].Text)
	}
	u, _ = url.Parse(gotPath)
	if u.Query().Get("limit") != "500" {
		t.Errorf("limit 999 -> %q, want 500", u.Query().Get("limit"))
	}

	// All filters + various since formats (including "0", "0s", "0d" -> now, and Unix ms).
	for _, tc := range []struct {
		since  string
		wantMs int64
	}{
		{"0", now.UnixMilli()},
		{"0s", now.UnixMilli()},
		{"0d", now.UnixMilli()},
		{"36h", now.Add(-36 * time.Hour).UnixMilli()},
		{"7d", now.AddDate(0, 0, -7).UnixMilli()},
		{"2026-10-01", time.Date(2026, 10, 1, 0, 0, 0, 0, loc).UnixMilli()},
		{"2026-10-01T08:00:00Z", time.Date(2026, 10, 1, 8, 0, 0, 0, time.UTC).UnixMilli()},
		{"1790841600123", 1790841600123},
	} {
		req := fmt.Sprintf(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"sessions","arguments":{"node":"desk","agent":"codex","project":"parser","since":%q,"text":["alpha","beta"],"limit":15,"after":"cur1"}}}`, tc.since)
		r := decodeToolResult(t, runNewlineRequests(t, srv, req)[0])
		if r.IsError {
			t.Fatalf("since=%q error: %s", tc.since, r.Content[0].Text)
		}
		u, _ := url.Parse(gotPath)
		q := u.Query()
		if q.Get("node") != "desk" || q.Get("agent") != "codex" || q.Get("project") != "parser" ||
			q.Get("limit") != "15" || q.Get("after") != "cur1" ||
			q.Get("since") != fmt.Sprintf("%d", tc.wantMs) || strings.Join(q["text"], ",") != "alpha,beta" {
			t.Errorf("since=%q query = %v", tc.since, q)
		}
	}

	// Validation & strict schema type errors (including explicit null and wrong JSON types).
	for _, badArgs := range []string{
		`{"limit":-5}`,
		`{"limit":null}`,
		`{"limit":10.5}`,
		`{"limit":"10"}`,
		`{"node":null}`,
		`{"agent":123}`,
		`{"project":false}`,
		`{"since":null}`,
		`{"since":"soon"}`,
		`{"since":"-100"}`,
		`{"since":"-5h"}`,
		`{"text":null}`,
		`{"text":["ok",null]}`,
		`{"text":["ok",1]}`,
		`{"after":null}`,
		`{"unknown_field":true}`,
	} {
		req := `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"sessions","arguments":` + badArgs + `}}`
		r := decodeToolResult(t, runNewlineRequests(t, srv, req)[0])
		if !r.IsError {
			t.Errorf("sessions %s succeeded, want isError", badArgs)
		}
	}
}

func TestSearchToolValidationParityTimeoutAndQuery(t *testing.T) {
	loc := time.FixedZone("TEST", 9*3600)
	now := time.Date(2026, 10, 13, 12, 0, 0, 0, loc)
	var gotPath string
	var gotDeadline bool
	var gotRemaining time.Duration

	srv := New(Config{
		Now: func() time.Time { return now },
		Client: fakeClient{fn: func(ctx context.Context, path string, out any) error {
			gotPath = path
			dl, ok := ctx.Deadline()
			gotDeadline = ok
			gotRemaining = time.Until(dl)
			*(out.(*sessions.SearchResult)) = sessions.SearchResult{
				Hits:  []sessions.SearchHit{},
				Nodes: []sessions.SearchNode{{ID: "n1", Name: "desk", Searched: "live"}},
			}
			return nil
		}},
	})

	// CLI parity: {"by_session": true, "limit": 10} succeeds without extra filters.
	resBySession := decodeToolResult(t, runNewlineRequests(t, srv, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","arguments":{"by_session":true,"limit":10}}}`)[0])
	if resBySession.IsError {
		t.Fatalf("search by_session error: %s", resBySession.Content[0].Text)
	}
	u, _ := url.Parse(gotPath)
	if u.Query().Get("by_session") != "true" || u.Query().Get("limit") != "10" {
		t.Errorf("by_session query = %v", u.Query())
	}

	// CLI parity: limit: 0 uses tool default (50); limit > 500 clamps to 500.
	resZero := decodeToolResult(t, runNewlineRequests(t, srv, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","arguments":{"terms":["ok"],"limit":0}}}`)[0])
	if resZero.IsError {
		t.Fatalf("search limit 0 error: %s", resZero.Content[0].Text)
	}
	u, _ = url.Parse(gotPath)
	if u.Query().Get("limit") != "50" {
		t.Errorf("search limit 0 -> %q, want 50", u.Query().Get("limit"))
	}

	resClamp := decodeToolResult(t, runNewlineRequests(t, srv, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","arguments":{"terms":["ok"],"limit":501}}}`)[0])
	if resClamp.IsError {
		t.Fatalf("search limit clamp error: %s", resClamp.Content[0].Text)
	}
	u, _ = url.Parse(gotPath)
	if u.Query().Get("limit") != "500" {
		t.Errorf("search limit 501 -> %q, want 500", u.Query().Get("limit"))
	}

	req := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","arguments":{"terms":["retry","limit"],"file":"sessions/store.go","op":"read","failed":true,"tool":"shell","kind":"text","errors":true,"agent":"claude-code","project":"hebi8xc","node":"desk","since":"2026-10-01","until":"2026-10-05","limit":25,"by_session":true}}}`
	res := decodeToolResult(t, runNewlineRequests(t, srv, req)[0])
	if res.IsError {
		t.Fatalf("search error: %s", res.Content[0].Text)
	}
	if !gotDeadline || gotRemaining <= 0 || gotRemaining > 13*time.Second {
		t.Errorf("expected ~12s deadline, ok=%v remaining=%v", gotDeadline, gotRemaining)
	}
	u, err := url.Parse(gotPath)
	if err != nil || u.Path != "/v1/sessions/search" {
		t.Fatalf("path = %q (%v)", gotPath, err)
	}
	q := u.Query()
	wantSince := fmt.Sprintf("%d", time.Date(2026, 10, 1, 0, 0, 0, 0, loc).UnixMilli())
	wantUntil := fmt.Sprintf("%d", time.Date(2026, 10, 6, 0, 0, 0, 0, loc).Add(-time.Millisecond).UnixMilli())
	if strings.Join(q["q"], ",") != "retry,limit" || q.Get("file") != "sessions/store.go" ||
		q.Get("op") != "read" || q.Get("failed") != "true" || q.Get("tool") != "shell" ||
		q.Get("kind") != "text" || q.Get("error") != "true" || q.Get("agent") != "claude-code" ||
		q.Get("project") != "hebi8xc" || q.Get("node") != "desk" ||
		q.Get("since") != wantSince || q.Get("until") != wantUntil ||
		q.Get("limit") != "25" || q.Get("by_session") != "true" {
		t.Errorf("unexpected search query: %v", q)
	}

	// Validation & strict schema type errors return isError: true.
	for _, badArgs := range []string{
		`{"terms":[""]}`,
		`{"terms":null}`,
		`{"terms":["ok",null]}`,
		`{"file":null}`,
		`{"file":"a.go","op":"bogus"}`,
		`{"op":null}`,
		`{"failed":null}`,
		`{"failed":"true"}`,
		`{"tool":null}`,
		`{"kind":null}`,
		`{"errors":null}`,
		`{"agent":null}`,
		`{"project":null}`,
		`{"node":null}`,
		`{"since":null}`,
		`{"until":null}`,
		`{"since":"2026-10-10","until":"2026-10-01"}`,
		`{"terms":["ok"],"limit":-1}`,
		`{"terms":["ok"],"limit":null}`,
		`{"terms":["ok"],"since":"nope"}`,
		`{"terms":["ok"],"until":"nope"}`,
		`{"by_session":null}`,
		`{"query":"wrong-field-name"}`,
	} {
		req := `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"search","arguments":` + badArgs + `}}`
		r := decodeToolResult(t, runNewlineRequests(t, srv, req)[0])
		if !r.IsError {
			t.Errorf("search %s succeeded, want isError", badArgs)
		}
	}
}

func TestShowToolAroundPagingMetaAndErrors(t *testing.T) {
	var gotPath string
	var returnErr error
	srv := New(Config{
		Client: fakeClient{fn: func(_ context.Context, path string, out any) error {
			gotPath = path
			if returnErr != nil {
				return returnErr
			}
			*(out.(*sessions.Reading)) = sessions.Reading{
				Rev:  4,
				From: "local",
				Session: sessions.Entry{
					Ref: "desk/claude:a1",
					Key: "claude:a1",
				},
				Messages: []sessions.Message{
					{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "hi"},
					{ID: 2, Seq: 2, Role: "system", Kind: "meta", Text: "metadata"},
					{ID: 3, Seq: 3, Role: "assistant", Kind: "text", Text: "hello"},
				},
			}
			return nil
		}},
	})

	// Paging mode + meta filtered out by default.
	res := decodeToolResult(t, runNewlineRequests(t, srv, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"show","arguments":{"ref":"desk/claude:a1","after":10,"limit":20}}}`)[0])
	if res.IsError {
		t.Fatalf("show paging error: %s", res.Content[0].Text)
	}
	u, _ := url.Parse(gotPath)
	q := u.Query()
	if u.Path != "/v1/sessions/messages" || q.Get("node") != "desk" || q.Get("key") != "claude:a1" ||
		q.Get("after") != "10" || q.Get("limit") != "20" || q.Has("around") {
		t.Errorf("show paging query = %v", q)
	}
	var reading sessions.Reading
	if err := json.Unmarshal([]byte(res.Content[0].Text), &reading); err != nil {
		t.Fatal(err)
	}
	if len(reading.Messages) != 2 {
		t.Errorf("expected 2 non-meta messages, got %d", len(reading.Messages))
	}

	// CLI parity: limit: 0 uses tool default (50); limit > 500 clamps to 500.
	resZero := decodeToolResult(t, runNewlineRequests(t, srv, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"show","arguments":{"ref":"desk/claude:a1","limit":0}}}`)[0])
	if resZero.IsError {
		t.Fatalf("show limit 0 error: %s", resZero.Content[0].Text)
	}
	u, _ = url.Parse(gotPath)
	if u.Query().Get("limit") != "50" {
		t.Errorf("show limit 0 -> %q, want 50", u.Query().Get("limit"))
	}

	resClamp := decodeToolResult(t, runNewlineRequests(t, srv, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"show","arguments":{"ref":"desk/claude:a1","limit":700}}}`)[0])
	if resClamp.IsError {
		t.Fatalf("show limit clamp error: %s", resClamp.Content[0].Text)
	}
	u, _ = url.Parse(gotPath)
	if u.Query().Get("limit") != "500" {
		t.Errorf("show limit 700 -> %q, want 500", u.Query().Get("limit"))
	}

	// all: true keeps meta messages; key-only ref omits node.
	resAll := decodeToolResult(t, runNewlineRequests(t, srv, `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"show","arguments":{"ref":"claude:a1","all":true}}}`)[0])
	if resAll.IsError {
		t.Fatalf("show all error: %s", resAll.Content[0].Text)
	}
	u, _ = url.Parse(gotPath)
	if u.Query().Get("node") != "" || u.Query().Get("key") != "claude:a1" || u.Query().Get("limit") != "50" {
		t.Errorf("show key-only query = %v", u.Query())
	}
	if err := json.Unmarshal([]byte(resAll.Content[0].Text), &reading); err != nil || len(reading.Messages) != 3 {
		t.Errorf("expected 3 messages with all=true, got %d (%v)", len(reading.Messages), err)
	}

	// Around with defaults (before=8, following=2).
	resAround := decodeToolResult(t, runNewlineRequests(t, srv, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"show","arguments":{"ref":"desk/claude:a1","around":50}}}`)[0])
	if resAround.IsError {
		t.Fatalf("show around error: %s", resAround.Content[0].Text)
	}
	u, _ = url.Parse(gotPath)
	q = u.Query()
	if q.Get("around") != "50" || q.Get("before") != "8" || q.Get("after") != "2" || q.Has("rev") {
		t.Errorf("around default query = %v", q)
	}

	// Around with explicit before, following, rev.
	resAroundExplicit := decodeToolResult(t, runNewlineRequests(t, srv, `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"show","arguments":{"ref":"desk/claude:a1","around":50,"before":12,"following":5,"rev":0}}}`)[0])
	if resAroundExplicit.IsError {
		t.Fatalf("show around explicit error: %s", resAroundExplicit.Content[0].Text)
	}
	u, _ = url.Parse(gotPath)
	q = u.Query()
	if q.Get("around") != "50" || q.Get("before") != "12" || q.Get("after") != "5" || q.Get("rev") != "0" {
		t.Errorf("around explicit query = %v", q)
	}

	// Around accepts `after` as alias for `following` when `following` is omitted.
	resAroundAlias := decodeToolResult(t, runNewlineRequests(t, srv, `{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"show","arguments":{"ref":"desk/claude:a1","around":50,"before":4,"after":3}}}`)[0])
	if resAroundAlias.IsError {
		t.Fatalf("show around after alias error: %s", resAroundAlias.Content[0].Text)
	}
	u, _ = url.Parse(gotPath)
	q = u.Query()
	if q.Get("around") != "50" || q.Get("before") != "4" || q.Get("after") != "3" {
		t.Errorf("around alias query = %v", q)
	}

	// Validation & strict schema type errors.
	for _, badArgs := range []string{
		`{}`,
		`{"ref":null}`,
		`{"ref":"desk/"}`,
		`{"ref":"/claude:a1"}`,
		`{"ref":"desk/claude:a1","around":null}`,
		`{"ref":"desk/claude:a1","around":0}`,
		`{"ref":"desk/claude:a1","around":-1}`,
		`{"ref":"desk/claude:a1","around":10,"before":null}`,
		`{"ref":"desk/claude:a1","around":10,"following":null}`,
		`{"ref":"desk/claude:a1","around":10,"rev":null}`,
		`{"ref":"desk/claude:a1","around":10,"following":1,"after":1}`,
		`{"ref":"desk/claude:a1","around":10,"before":400,"following":100}`,
		`{"ref":"desk/claude:a1","around":10,"before":-1}`,
		`{"ref":"desk/claude:a1","around":10,"rev":-1}`,
		`{"ref":"desk/claude:a1","around":10,"limit":-1}`,
		`{"ref":"desk/claude:a1","rev":1}`,
		`{"ref":"desk/claude:a1","before":2}`,
		`{"ref":"desk/claude:a1","following":2}`,
		`{"ref":"desk/claude:a1","after":null}`,
		`{"ref":"desk/claude:a1","after":-1}`,
		`{"ref":"desk/claude:a1","limit":null}`,
		`{"ref":"desk/claude:a1","limit":-1}`,
		`{"ref":"desk/claude:a1","all":null}`,
		`{"ref":"desk/claude:a1","all":"true"}`,
	} {
		req := `{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"show","arguments":` + badArgs + `}}`
		r := decodeToolResult(t, runNewlineRequests(t, srv, req)[0])
		if !r.IsError {
			t.Errorf("show %s succeeded, want isError", badArgs)
		}
	}

	// Control errors surface as tool errors without breaking the MCP session.
	returnErr = control.ErrNotRunning
	resps := runNewlineRequests(t, srv,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"show","arguments":{"ref":"desk/claude:a1"}}}`,
		`{"jsonrpc":"2.0","id":8,"method":"ping"}`,
	)
	if len(resps) != 2 {
		t.Fatalf("got %d responses", len(resps))
	}
	byID := indexByID(t, resps)
	errRes := decodeToolResult(t, byID["7"])
	if !errRes.IsError || !strings.Contains(errRes.Content[0].Text, "not running") {
		t.Errorf("control error = %+v", errRes)
	}
	if byID["8"]["error"] != nil {
		t.Errorf("session did not stay alive after tool error: %#v", byID["8"])
	}
}

func TestShowAllMetaReturnsEmptyArrayNotNull(t *testing.T) {
	srv := New(Config{
		Client: fakeClient{fn: func(_ context.Context, _ string, out any) error {
			*(out.(*sessions.Reading)) = sessions.Reading{
				Rev:      1,
				From:     "local",
				Messages: []sessions.Message{{ID: 1, Seq: 1, Role: "system", Kind: "meta", Text: "only meta"}},
			}
			return nil
		}},
	})
	res := decodeToolResult(t, runNewlineRequests(t, srv, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"show","arguments":{"ref":"desk/claude:a1"}}}`)[0])
	if res.IsError {
		t.Fatalf("unexpected error: %s", res.Content[0].Text)
	}
	if !strings.Contains(res.Content[0].Text, `"messages":[]`) {
		t.Errorf("expected empty JSON array for messages, got: %s", res.Content[0].Text)
	}
}

func TestSessionsAndShowDefaultAndConfiguredTimeouts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []struct {
			name string
			req  string
			want time.Duration
		}{
			{"sessions", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sessions","arguments":{}}}`, defaultSessionsTimeout},
			{"show", `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"show","arguments":{"ref":"desk/codex:a"}}}`, defaultShowTimeout},
		} {
			var gotRemaining time.Duration
			var gotDeadline bool
			srv := New(Config{
				EOFDrainTimeout: 2 * time.Minute,
				Client: fakeClient{fn: func(ctx context.Context, _ string, _ any) error {
					if d, ok := ctx.Deadline(); ok {
						gotDeadline = true
						gotRemaining = time.Until(d)
					}
					<-ctx.Done()
					return ctx.Err()
				}},
			})
			start := time.Now()
			res := decodeToolResult(t, runNewlineRequests(t, srv, tc.req)[0])
			if !res.IsError || !strings.Contains(res.Content[0].Text, context.DeadlineExceeded.Error()) {
				t.Errorf("%s timeout result = %+v", tc.name, res)
			}
			if !gotDeadline || gotRemaining != tc.want || time.Since(start) != tc.want {
				t.Errorf("%s deadline ok=%v remaining=%v elapsed=%v, want %v", tc.name, gotDeadline, gotRemaining, time.Since(start), tc.want)
			}
		}
	})
}
