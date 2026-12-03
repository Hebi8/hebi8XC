package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Hebi8/hebi8XC/internal/control"
	"github.com/Hebi8/hebi8XC/internal/sessions"
)

type fakeClient struct {
	fn func(ctx context.Context, path string, out any) error
}

func (f fakeClient) Get(ctx context.Context, path string, out any) error {
	return f.fn(ctx, path, out)
}

func runNewlineRequests(t *testing.T, srv *Server, reqs ...string) []map[string]any {
	t.Helper()
	var in bytes.Buffer
	for _, r := range reqs {
		in.WriteString(r)
		in.WriteByte('\n')
	}
	var out bytes.Buffer
	if err := srv.Serve(context.Background(), &in, &out); err != nil {
		t.Fatalf("Serve: %v", err)
	}
	return parseNewlineResponses(t, out.Bytes())
}

func parseNewlineResponses(t *testing.T, raw []byte) []map[string]any {
	t.Helper()
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	out := make([]map[string]any, 0, len(lines))
	for i, line := range lines {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("response line %d is not valid JSON (%v): %q", i, err, line)
		}
		out = append(out, m)
	}
	return out
}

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

func encodeContentLength(body string) string {
	return fmt.Sprintf("Content-Length: %d\r\n\r\n%s", len(body), body)
}

func parseContentLengthResponses(t *testing.T, raw []byte) []map[string]any {
	t.Helper()
	br := bufio.NewReader(bytes.NewReader(raw))
	var out []map[string]any
	for {
		body, mode, err := readFrame(br, maxMessageBytes)
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatalf("readFrame: %v", err)
		}
		if mode != framingContentLength {
			t.Fatalf("expected Content-Length framing, got mode %v", mode)
		}
		var m map[string]any
		if err := json.Unmarshal(body, &m); err != nil {
			t.Fatalf("invalid JSON body: %v (%q)", err, body)
		}
		out = append(out, m)
	}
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

func TestInitializeNegotiationAndPingAndNotifications(t *testing.T) {
	srv := New(Config{ServerVersion: "v0.9.0-test"})
	for _, tc := range []struct {
		req  string
		want string
	}{
		{`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05"}}`, "2024-11-05"},
		{`{"jsonrpc":"2.0","id":"two","method":"initialize","params":{"protocolVersion":"2025-03-26","_meta":{"progressToken":1}}}`, "2025-03-26"},
		{`{"jsonrpc":"2.0","id":3,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}`, "2025-06-18"},
		{`{"jsonrpc":"2.0","id":4,"method":"initialize","params":{"protocolVersion":"2099-01-01"}}`, "2025-03-26"},
		{`{"jsonrpc":"2.0","id":5,"method":"initialize"}`, "2025-03-26"},
	} {
		resps := runNewlineRequests(t, srv, tc.req)
		if len(resps) != 1 {
			t.Fatalf("got %d responses for %s", len(resps), tc.req)
		}
		result := resps[0]["result"].(map[string]any)
		if result["protocolVersion"] != tc.want {
			t.Errorf("protocolVersion = %v, want %q", result["protocolVersion"], tc.want)
		}
		caps := result["capabilities"].(map[string]any)
		toolsCap, ok := caps["tools"].(map[string]any)
		if !ok || len(toolsCap) != 0 {
			t.Errorf("capabilities.tools = %#v, want empty object", caps["tools"])
		}
		info := result["serverInfo"].(map[string]any)
		if info["name"] != "h8c" || info["version"] != "v0.9.0-test" {
			t.Errorf("serverInfo = %#v", info)
		}
		if result["instructions"] != Instructions {
			t.Errorf("instructions mismatch:\ngot:  %q\nwant: %q", result["instructions"], Instructions)
		}
	}

	// Notifications produce zero output; ping returns {}.
	var in bytes.Buffer
	in.WriteString("\n")
	in.WriteString(`{"jsonrpc":"2.0","method":"notifications/initialized"}` + "\n")
	in.WriteString(`{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":9}}` + "\n")
	in.WriteString(`{"jsonrpc":"2.0","id":0,"method":"ping"}` + "\n")
	in.WriteString(`{"jsonrpc":"2.0","id":"p2","method":"ping","params":{}}` + "\n")
	var out bytes.Buffer
	if err := srv.Serve(context.Background(), &in, &out); err != nil {
		t.Fatal(err)
	}
	resps := parseNewlineResponses(t, out.Bytes())
	if len(resps) != 2 {
		t.Fatalf("got %d responses, want 2: %s", len(resps), out.String())
	}
	if resps[0]["id"] != float64(0) || len(resps[0]["result"].(map[string]any)) != 0 {
		t.Errorf("ping 0 = %#v", resps[0])
	}
	if resps[1]["id"] != "p2" || len(resps[1]["result"].(map[string]any)) != 0 {
		t.Errorf("ping p2 = %#v", resps[1])
	}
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

func TestJSONRPCErrorsAndRecovery(t *testing.T) {
	srv := New(Config{})
	resps := runNewlineRequests(t, srv,
		`{not valid json`,
		`[]`,
		`123`,
		`{"jsonrpc":"1.0","id":1,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":2,"method":""}`,
		`{"jsonrpc":"2.0","id":null,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":true,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":3,"method":"unknown/method"}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"nope"}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"sessions","arguments":[1,2]}}`,
		`{"jsonrpc":"2.0","id":55,"method":"tools/call","params":{"name":"sessions","arguments":null}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":"bad"}`,
		`{"jsonrpc":"2.0","id":7,"method":"ping"}`,
	)
	wantCodes := []float64{
		errCodeParse,
		errCodeInvalidRequest,
		errCodeInvalidRequest,
		errCodeInvalidRequest,
		errCodeInvalidRequest,
		errCodeInvalidRequest,
		errCodeInvalidRequest,
		errCodeMethodNotFound,
		errCodeInvalidParams,
		errCodeInvalidParams,
		errCodeInvalidParams,
		errCodeInvalidParams,
		0, // final ping succeeds
	}
	if len(resps) != len(wantCodes) {
		t.Fatalf("got %d responses, want %d", len(resps), len(wantCodes))
	}
	for i, want := range wantCodes {
		if want == 0 {
			if resps[i]["error"] != nil || resps[i]["id"] != float64(7) {
				t.Errorf("resp[%d] = %#v, want successful ping", i, resps[i])
			}
			continue
		}
		errObj, ok := resps[i]["error"].(map[string]any)
		if !ok {
			t.Fatalf("resp[%d] has no error: %#v", i, resps[i])
		}
		if errObj["code"] != want {
			t.Errorf("resp[%d] code = %v, want %v (%v)", i, errObj["code"], want, errObj["message"])
		}
	}
	if resps[0]["id"] != nil {
		t.Errorf("parse error id = %#v, want null", resps[0]["id"])
	}
	if resps[3]["id"] != float64(1) {
		t.Errorf("invalid jsonrpc version should echo valid id 1, got %#v", resps[3]["id"])
	}
}

func TestBatchSupportAndProtocolVersionGating(t *testing.T) {
	srv := New(Config{
		Client: fakeClient{fn: func(_ context.Context, path string, out any) error {
			if strings.HasPrefix(path, "/v1/sessions?") {
				*(out.(*sessions.Listing)) = sessions.Listing{
					Nodes:    []sessions.Node{{ID: "n1", Name: "desk", Self: true, Online: true}},
					Sessions: []sessions.Entry{},
				}
				return nil
			}
			return errors.New("unexpected path: " + path)
		}},
	})

	// Under 2025-03-26 (and 2024-11-05 / pre-init):
	// - empty [] -> single -32600 object
	// - all-notifications batch -> zero output
	// - mixed request + notification + tool call batch -> single JSON array response
	// - invalid batch elements [1, 2] -> JSON array of -32600 errors
	var in bytes.Buffer
	in.WriteString(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}` + "\n")
	in.WriteString(`[]` + "\n")
	in.WriteString(`[{"jsonrpc":"2.0","method":"notifications/initialized"},{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":99}}]` + "\n")
	in.WriteString(`[{"jsonrpc":"2.0","id":2,"method":"ping"},{"jsonrpc":"2.0","method":"notifications/initialized"},{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"sessions"}}]` + "\n")
	in.WriteString(`[1,2]` + "\n")

	var out bytes.Buffer
	if err := srv.Serve(context.Background(), &in, &out); err != nil {
		t.Fatalf("Serve: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != 4 {
		t.Fatalf("got %d output lines, want 4:\n%s", len(lines), out.String())
	}

	// Line 0: initialize
	var initResp map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &initResp); err != nil || initResp["id"] != float64(1) {
		t.Fatalf("line 0 = %s (%v)", lines[0], err)
	}
	// Line 1: empty batch -> single -32600 error object
	var emptyResp map[string]any
	if err := json.Unmarshal([]byte(lines[1]), &emptyResp); err != nil {
		t.Fatalf("line 1 = %s (%v)", lines[1], err)
	}
	if emptyResp["error"].(map[string]any)["code"] != float64(errCodeInvalidRequest) {
		t.Errorf("empty batch error = %#v", emptyResp)
	}
	// Lines 2 and 3 may arrive in either order because line 2 (mixed batch with tools/call) runs concurrently
	// with line 3 (sync [1,2] batch). Identify them by their contents.
	var sawMixed, sawInvalidBatch bool
	for _, line := range lines[2:] {
		var arr []map[string]any
		if err := json.Unmarshal([]byte(line), &arr); err != nil {
			t.Fatalf("expected JSON array response, got %q (%v)", line, err)
		}
		if len(arr) != 2 {
			t.Fatalf("batch len = %d, want 2: %s", len(arr), line)
		}
		if arr[0]["error"] != nil {
			sawInvalidBatch = true
			for _, item := range arr {
				if item["error"].(map[string]any)["code"] != float64(errCodeInvalidRequest) {
					t.Errorf("invalid batch item = %#v", item)
				}
			}
		} else {
			sawMixed = true
			if arr[0]["id"] != float64(2) || arr[1]["id"] != float64(3) {
				t.Errorf("mixed batch ids = %v, %v", arr[0]["id"], arr[1]["id"])
			}
			if decodeToolResult(t, arr[1]).IsError {
				t.Errorf("batch sessions call failed: %#v", arr[1])
			}
		}
	}
	if !sawMixed || !sawInvalidBatch {
		t.Errorf("sawMixed=%v sawInvalidBatch=%v", sawMixed, sawInvalidBatch)
	}

	// Under 2025-06-18, batch arrays MUST be rejected with -32600.
	resps := runNewlineRequests(t, srv,
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}`,
		`[{"jsonrpc":"2.0","id":2,"method":"ping"}]`,
	)
	if len(resps) != 2 {
		t.Fatalf("got %d responses, want 2", len(resps))
	}
	errObj, ok := resps[1]["error"].(map[string]any)
	if !ok || errObj["code"] != float64(errCodeInvalidRequest) {
		t.Errorf("2025-06-18 batch response = %#v, want -32600", resps[1])
	}

	// initialize inside a batch MUST return -32600 for that item and MUST NOT
	// mutate server protocol state (a subsequent batch must still succeed).
	var initBatchIn bytes.Buffer
	initBatchIn.WriteString(`[{"jsonrpc":"2.0","id":10,"method":"initialize","params":{"protocolVersion":"2025-06-18"}},{"jsonrpc":"2.0","id":11,"method":"ping"}]` + "\n")
	initBatchIn.WriteString(`[{"jsonrpc":"2.0","id":12,"method":"ping"}]` + "\n")
	var initBatchOut bytes.Buffer
	if err := srv.Serve(context.Background(), &initBatchIn, &initBatchOut); err != nil {
		t.Fatalf("Serve batched initialize: %v", err)
	}
	ibLines := strings.Split(strings.TrimSuffix(initBatchOut.String(), "\n"), "\n")
	if len(ibLines) != 2 {
		t.Fatalf("batched initialize lines = %d, want 2:\n%s", len(ibLines), initBatchOut.String())
	}
	var firstBatch []map[string]any
	if err := json.Unmarshal([]byte(ibLines[0]), &firstBatch); err != nil || len(firstBatch) != 2 {
		t.Fatalf("first batch = %q (%v)", ibLines[0], err)
	}
	if firstBatch[0]["id"] != float64(10) {
		t.Errorf("batched initialize id = %#v, want 10", firstBatch[0]["id"])
	}
	ibErr, ok := firstBatch[0]["error"].(map[string]any)
	if !ok || ibErr["code"] != float64(errCodeInvalidRequest) || !strings.Contains(ibErr["message"].(string), "initialize cannot be sent in a batch") {
		t.Errorf("batched initialize error = %#v", firstBatch[0])
	}
	if firstBatch[1]["id"] != float64(11) || firstBatch[1]["error"] != nil {
		t.Errorf("sibling ping in batch = %#v", firstBatch[1])
	}
	var secondBatch []map[string]any
	if err := json.Unmarshal([]byte(ibLines[1]), &secondBatch); err != nil || len(secondBatch) != 1 || secondBatch[0]["error"] != nil {
		t.Fatalf("second batch after rejected batched initialize = %q (%v)", ibLines[1], err)
	}
}

type readNotifyReader struct {
	r       io.Reader
	once    sync.Once
	started chan struct{}
}

func (n *readNotifyReader) Read(p []byte) (int, error) {
	n.once.Do(func() { close(n.started) })
	return n.r.Read(p)
}

func TestIdleContextCancellationWhileStdinOpen(t *testing.T) {
	inR, inW := io.Pipe()
	t.Cleanup(func() {
		inW.Close()
		inR.Close()
	})
	started := make(chan struct{})
	reader := &readNotifyReader{r: inR, started: started}
	var out bytes.Buffer
	ctx, cancel := context.WithCancel(context.Background())

	srv := New(Config{})
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ctx, reader, &out)
	}()

	// Deterministically wait until Serve has entered Read on open stdin before cancelling.
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not enter Read on stdin")
	}
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Serve returned %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve remained blocked on open stdin after context cancellation")
	}
	if out.Len() != 0 {
		t.Errorf("unexpected output on cancel: %q", out.String())
	}
}

func TestConcurrentPingAndNotificationsCancelled(t *testing.T) {
	started := make(chan struct{})
	aborted := make(chan struct{})
	srv := New(Config{
		Client: fakeClient{fn: func(ctx context.Context, _ string, _ any) error {
			close(started)
			<-ctx.Done()
			close(aborted)
			return ctx.Err()
		}},
	})

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := srv.Serve(context.Background(), inR, outW)
		outW.Close()
		done <- err
	}()

	reader := bufio.NewReader(outR)
	readResp := func() map[string]any {
		t.Helper()
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read response: %v", err)
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("unmarshal %q: %v", line, err)
		}
		return m
	}

	// 1. Start a slow show request (id: 1) and wait deterministically until it is blocked in ControlClient.Get.
	if _, err := io.WriteString(inW, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"show","arguments":{"ref":"desk/claude:a1"}}}`+"\n"); err != nil {
		t.Fatal(err)
	}
	<-started

	// 2. Send ping (id: 2) while show is blocked; ping must answer immediately.
	if _, err := io.WriteString(inW, `{"jsonrpc":"2.0","id":2,"method":"ping"}`+"\n"); err != nil {
		t.Fatal(err)
	}
	pingResp := readResp()
	if pingResp["id"] != float64(2) || pingResp["error"] != nil {
		t.Fatalf("ping while show blocked = %#v", pingResp)
	}

	// 3. Cancel in-flight show (id: 1) via notifications/cancelled.
	if _, err := io.WriteString(inW, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1,"reason":"user abort"}}`+"\n"); err != nil {
		t.Fatal(err)
	}
	<-aborted

	// 4. Send another ping (id: 3); next response must be id 3 (no response emitted for canceled id 1).
	if _, err := io.WriteString(inW, `{"jsonrpc":"2.0","id":3,"method":"ping"}`+"\n"); err != nil {
		t.Fatal(err)
	}
	pingResp2 := readResp()
	if pingResp2["id"] != float64(3) || pingResp2["error"] != nil {
		t.Fatalf("expected ping id 3 (canceled id 1 must not respond), got %#v", pingResp2)
	}

	inW.Close()
	if err := <-done; err != nil {
		t.Fatalf("Serve exit error: %v", err)
	}
}

func TestContentLengthFramingAndLargePayloads(t *testing.T) {
	largeText := strings.Repeat("中文<tag>&payload ", 120_000) // ~2.6 MiB UTF-8
	client := fakeClient{fn: func(_ context.Context, path string, out any) error {
		if strings.HasPrefix(path, "/v1/sessions/messages?") {
			*(out.(*sessions.Reading)) = sessions.Reading{
				Rev:  7,
				From: "local",
				Session: sessions.Entry{
					Ref:   "desk/claude:big",
					Key:   "claude:big",
					Title: "大消息测试",
				},
				Messages: []sessions.Message{{ID: 1, Seq: 1, Role: "assistant", Text: largeText}},
			}
			return nil
		}
		return errors.New("unexpected path: " + path)
	}}
	srv := New(Config{Client: client})

	req1 := `{"jsonrpc":"2.0","id":"init-中文","method":"initialize","params":{"protocolVersion":"2025-03-26"}}`
	notif := `{"jsonrpc":"2.0","method":"notifications/initialized"}`
	req2 := `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"show","arguments":{"ref":"desk/claude:big"}}}`

	var in bytes.Buffer
	in.WriteString("Content-Type: application/vscode-jsonrpc; charset=utf-8\r\n")
	in.WriteString(encodeContentLength(req1))
	in.WriteString(encodeContentLength(notif))
	in.WriteString(encodeContentLength(req2))

	var out bytes.Buffer
	if err := srv.Serve(context.Background(), &in, &out); err != nil {
		t.Fatalf("Serve: %v", err)
	}
	resps := parseContentLengthResponses(t, out.Bytes())
	if len(resps) != 2 {
		t.Fatalf("got %d Content-Length responses, want 2", len(resps))
	}
	if resps[0]["id"] != "init-中文" {
		t.Errorf("id = %v", resps[0]["id"])
	}
	toolRes := decodeToolResult(t, resps[1])
	if toolRes.IsError {
		t.Fatalf("unexpected tool error: %s", toolRes.Content[0].Text)
	}
	if !strings.Contains(toolRes.Content[0].Text, "中文<tag>&payload") {
		t.Error("HTML characters were escaped or text lost")
	}
	var reading sessions.Reading
	if err := json.Unmarshal([]byte(toolRes.Content[0].Text), &reading); err != nil {
		t.Fatal(err)
	}
	if len(reading.Messages) != 1 || reading.Messages[0].Text != largeText {
		t.Errorf("large text length = %d, want %d", len(reading.Messages[0].Text), len(largeText))
	}

	// Large incoming newline-delimited request (>1 MiB) also succeeds without bufio.Scanner limits.
	longArg := strings.Repeat("a", 1_500_000)
	var seenQuery string
	srv2 := New(Config{Client: fakeClient{fn: func(_ context.Context, path string, out any) error {
		seenQuery = path
		*(out.(*sessions.Listing)) = sessions.Listing{}
		return nil
	}}})
	reqBig, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "sessions",
			"arguments": map[string]any{"project": longArg},
		},
	})
	resps2 := runNewlineRequests(t, srv2, string(reqBig))
	if len(resps2) != 1 || decodeToolResult(t, resps2[0]).IsError {
		t.Fatalf("large newline request failed: %#v", resps2)
	}
	if !strings.Contains(seenQuery, "project="+longArg) {
		t.Error("large project query parameter truncated")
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

func TestContentLengthFramingErrorsAndContextCancel(t *testing.T) {
	srv := New(Config{})
	for _, bad := range []string{
		"Content-Length: nope\r\n\r\n{}",
		"Content-Type: application/json\r\n\r\n{}",
		"Content-Length: 50\r\n\r\n{\"short\":true}",
	} {
		var out bytes.Buffer
		if err := srv.Serve(context.Background(), strings.NewReader(bad), &out); err == nil {
			t.Errorf("Serve(%q) succeeded, want framing error", bad)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var out bytes.Buffer
	if err := srv.Serve(ctx, strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`+"\n"), &out); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled Serve err = %v, want context.Canceled", err)
	}
	if out.Len() != 0 {
		t.Errorf("canceled Serve wrote output: %q", out.String())
	}
}

func TestEOFDrainTimeoutCancelsHungClient(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var clientErr error
		srv := New(Config{
			EOFDrainTimeout: 5 * time.Second,
			ShowTimeout:     60 * time.Second,
			Client: fakeClient{fn: func(ctx context.Context, _ string, _ any) error {
				<-ctx.Done()
				clientErr = ctx.Err()
				return ctx.Err()
			}},
		})
		start := time.Now()
		var out bytes.Buffer
		err := srv.Serve(context.Background(), strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"show","arguments":{"ref":"desk/codex:a"}}}`+"\n"), &out)
		if err != nil {
			t.Fatalf("Serve err = %v, want nil", err)
		}
		if !errors.Is(clientErr, context.Canceled) {
			t.Errorf("client err = %v, want context.Canceled", clientErr)
		}
		if elapsed := time.Since(start); elapsed != 5*time.Second {
			t.Errorf("EOF drain elapsed = %v, want 5s", elapsed)
		}
		if out.Len() != 0 {
			t.Errorf("hung call after EOF drain wrote output: %q", out.String())
		}
	})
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
