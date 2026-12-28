package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/mcp"
	"github.com/Hebi8/hebi8XC/internal/sessions"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake/waketest"
)

func runMCPBatch(t *testing.T, dir string, input string) string {
	t.Helper()
	prev := mcpStdin
	mcpStdin = strings.NewReader(input)
	defer func() { mcpStdin = prev }()

	var out bytes.Buffer
	if err := run([]string{"--data-dir", dir, "mcp"}, &out); err != nil {
		t.Fatalf("h8c mcp: %v", err)
	}
	return out.String()
}

type rpcReply struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result"`
	Error   *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func decodeLineReplies(t *testing.T, raw string) []rpcReply {
	t.Helper()
	lines := strings.Split(strings.TrimSuffix(raw, "\n"), "\n")
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	out := make([]rpcReply, 0, len(lines))
	for i, line := range lines {
		var r rpcReply
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("stdout line %d is not valid JSON-RPC (%v): %q", i, err, line)
		}
		if r.JSONRPC != "2.0" {
			t.Fatalf("stdout line %d jsonrpc = %q, want 2.0", i, r.JSONRPC)
		}
		out = append(out, r)
	}
	return out
}

func indexRepliesByID(t *testing.T, replies []rpcReply) map[string]rpcReply {
	t.Helper()
	m := make(map[string]rpcReply, len(replies))
	for _, r := range replies {
		key := string(bytes.TrimSpace(r.ID))
		if _, exists := m[key]; exists {
			t.Fatalf("duplicate response id %s", key)
		}
		m[key] = r
	}
	return m
}

func decodeToolCallReply(t *testing.T, r rpcReply) mcp.CallToolResult {
	t.Helper()
	if r.Error != nil {
		t.Fatalf("unexpected JSON-RPC error %d: %s", r.Error.Code, r.Error.Message)
	}
	var res mcp.CallToolResult
	if err := json.Unmarshal(r.Result, &res); err != nil {
		t.Fatalf("unmarshal CallToolResult: %v (%s)", err, r.Result)
	}
	if len(res.Content) != 1 || res.Content[0].Type != "text" {
		t.Fatalf("unexpected CallToolResult content: %+v", res)
	}
	return res
}

func TestMCPIntegrationTwoMachines(t *testing.T) {
	desk, laptop, deskWake := twoMachines(t)

	deskWake.Structure("claude:a1", 2, sessions.Message{
		Thinking: "check token loop boundary",
		Calls: []sessions.Call{{
			Call:   "c1",
			Tool:   "edit_file",
			Input:  `{"path":"/home/alice/src/parser/lexer/scan.go"}`,
			Output: "updated output_sentinel_ok",
			Files:  []sessions.File{{Path: "/home/alice/src/parser/lexer/scan.go", Op: "change"}},
		}},
	})
	ctx := context.Background()
	running[desk].Sessions().Round(ctx)
	running[laptop].Sessions().Round(ctx)

	batch := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sessions","arguments":{"limit":2}}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"search","arguments":{"terms":["output_sentinel_ok"],"node":"desk"}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"show","arguments":{"ref":"desk/claude:a1","around":2,"before":1,"following":1}}}`,
	}, "\n") + "\n"

	replies := decodeLineReplies(t, runMCPBatch(t, laptop, batch))
	if len(replies) != 3 {
		t.Fatalf("got %d replies, want 3", len(replies))
	}
	byID := indexRepliesByID(t, replies)

	var listing sessions.Listing
	if res := decodeToolCallReply(t, byID["1"]); res.IsError {
		t.Fatalf("sessions error: %s", res.Content[0].Text)
	} else if err := json.Unmarshal([]byte(res.Content[0].Text), &listing); err != nil {
		t.Fatal(err)
	}
	if len(listing.Sessions) != 2 || len(listing.Nodes) != 2 {
		t.Fatalf("listing = %+v", listing)
	}

	var sr sessions.SearchResult
	if res := decodeToolCallReply(t, byID["2"]); res.IsError {
		t.Fatalf("search error: %s", res.Content[0].Text)
	} else if err := json.Unmarshal([]byte(res.Content[0].Text), &sr); err != nil {
		t.Fatal(err)
	}
	if len(sr.Hits) != 1 || sr.Hits[0].Ref != "desk/claude:a1" || sr.Hits[0].Call == nil || *sr.Hits[0].Call != 0 ||
		len(sr.Nodes) != 1 || sr.Nodes[0].Searched != "live" {
		t.Errorf("cross-node search = %+v", sr)
	}

	var reading sessions.Reading
	if res := decodeToolCallReply(t, byID["3"]); res.IsError {
		t.Fatalf("show error: %s", res.Content[0].Text)
	} else if err := json.Unmarshal([]byte(res.Content[0].Text), &reading); err != nil {
		t.Fatal(err)
	}
	if reading.Session.Ref != "desk/claude:a1" || len(reading.Messages) == 0 {
		t.Errorf("show around = %+v", reading)
	}
}

func TestMCPContentLengthFramingLiveNode(t *testing.T) {
	_, laptop, _ := twoMachines(t)
	frame := func(s string) string { return fmt.Sprintf("Content-Length: %d\r\n\r\n%s", len(s), s) }
	input := frame(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sessions","arguments":{"node":"desk"}}}`)

	raw := runMCPBatch(t, laptop, input)
	hdr, body, ok := strings.Cut(raw, "\r\n\r\n")
	if !ok || !strings.HasPrefix(hdr, "Content-Length: ") {
		t.Fatalf("expected Content-Length response framing, got: %q", raw)
	}
	var cl int
	if _, err := fmt.Sscanf(hdr, "Content-Length: %d", &cl); err != nil || len(body) != cl {
		t.Fatalf("header=%q len(body)=%d err=%v", hdr, len(body), err)
	}
	var r rpcReply
	if err := json.Unmarshal([]byte(body), &r); err != nil {
		t.Fatalf("unmarshal body: %v", err)
	}
	res := decodeToolCallReply(t, r)
	if res.IsError {
		t.Fatalf("sessions tool error: %s", res.Content[0].Text)
	}
	var list sessions.Listing
	if err := json.Unmarshal([]byte(res.Content[0].Text), &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Sessions) != 2 {
		t.Errorf("desk sessions = %d, want 2", len(list.Sessions))
	}
}

func TestMCPNodeDownAndOfflineNotRead(t *testing.T) {
	// Stopped node: returns tool errors and creates no files in data-dir.
	stoppedDir := t.TempDir()
	batch := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sessions"}}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"search","arguments":{"terms":["parser"]}}}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"show","arguments":{"ref":"desk/claude:a1"}}}`,
	}, "\n") + "\n"
	replies := decodeLineReplies(t, runMCPBatch(t, stoppedDir, batch))
	if len(replies) != 3 {
		t.Fatalf("got %d replies, want 3", len(replies))
	}
	for i, r := range replies {
		res := decodeToolCallReply(t, r)
		if !res.IsError || !strings.Contains(res.Content[0].Text, "not running") {
			t.Errorf("reply[%d] = %+v, want not running tool error", i, res)
		}
	}
	if entries, _ := os.ReadDir(stoppedDir); len(entries) != 0 {
		t.Errorf("h8c mcp created files in empty data-dir: %v", entries)
	}

	// Offline peer with unread session -> offline-not-read tool error.
	desk, laptop, _ := twoMachines(t)
	running[desk].Close()
	offlineReq := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"show","arguments":{"ref":"desk/claude:a1"}}}` + "\n" +
		`{"jsonrpc":"2.0","id":2,"method":"ping"}` + "\n"
	offByID := indexRepliesByID(t, decodeLineReplies(t, runMCPBatch(t, laptop, offlineReq)))
	if len(offByID) != 2 {
		t.Fatalf("got %d replies, want 2", len(offByID))
	}
	offRes := decodeToolCallReply(t, offByID["1"])
	if !offRes.IsError || !strings.Contains(offRes.Content[0].Text, "no copy") {
		t.Errorf("offline unread session = %+v", offRes)
	}
	if offByID["2"].Error != nil {
		t.Errorf("ping after error failed: %+v", offByID["2"].Error)
	}
}

func TestMCPSurvivesNodeStartStopRestart(t *testing.T) {
	dir := t.TempDir()
	db := waketest.New(t, t.TempDir())
	db.Put(waketest.Session{
		Key:       "claude:r1",
		Agent:     "claude",
		Title:     "Restart survival",
		Project:   "hebi8xc",
		UpdatedAt: time.Date(2026, 10, 13, 10, 0, 0, 0, time.UTC).UnixMilli(),
	}, waketest.Message{Role: "user", Text: "hello across restarts"})
	wakeDBs[dir] = db.Path

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	prev := mcpStdin
	mcpStdin = inR
	defer func() { mcpStdin = prev }()

	done := make(chan error, 1)
	go func() {
		err := run([]string{"--data-dir", dir, "mcp"}, outW)
		outW.Close()
		done <- err
	}()

	reader := bufio.NewReader(outR)
	call := func(req string) mcp.CallToolResult {
		t.Helper()
		if _, err := io.WriteString(inW, req+"\n"); err != nil {
			t.Fatalf("write request: %v", err)
		}
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read response: %v", err)
		}
		var r rpcReply
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("unmarshal response: %v (%q)", err, line)
		}
		return decodeToolCallReply(t, r)
	}

	req := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sessions"}}`

	// 1. Before node starts: tool error ("not running").
	if res := call(req); !res.IsError || !strings.Contains(res.Content[0].Text, "not running") {
		t.Fatalf("before start = %+v", res)
	}

	// 2. Start node on dir: same MCP process now succeeds.
	var logs1 bytes.Buffer
	n1, release1, err := openNode(context.Background(), dir, upOptions{
		listen: "127.0.0.1:0", discover: "none", wakeDB: db.Path,
		acpDir: t.TempDir(), cliDir: t.TempDir(), web: "none",
	}, slogTo(&logs1))
	if err != nil {
		t.Fatal(err)
	}
	n1.Start()
	n1.Sessions().Round(context.Background())

	res1 := call(req)
	if res1.IsError || !strings.Contains(res1.Content[0].Text, "Restart survival") {
		t.Fatalf("while running = %+v", res1)
	}

	// 3. Stop node: tool error ("not running").
	n1.Close()
	release1()
	if res := call(req); !res.IsError || !strings.Contains(res.Content[0].Text, "not running") {
		t.Fatalf("after stop = %+v", res)
	}

	// 4. Restart node on the same data-dir: same MCP process succeeds again.
	var logs2 bytes.Buffer
	n2, release2, err := openNode(context.Background(), dir, upOptions{
		listen: "127.0.0.1:0", discover: "none", wakeDB: db.Path,
		acpDir: t.TempDir(), cliDir: t.TempDir(), web: "none",
	}, slogTo(&logs2))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		n2.Close()
		release2()
	}()
	n2.Start()
	n2.Sessions().Round(context.Background())

	res2 := call(req)
	if res2.IsError || !strings.Contains(res2.Content[0].Text, "Restart survival") {
		t.Fatalf("after restart = %+v", res2)
	}

	// 5. Closing stdin shuts down h8c mcp cleanly.
	inW.Close()
	if err := <-done; err != nil {
		t.Fatalf("h8c mcp exit error: %v", err)
	}
}

func TestMCPRejectsUnexpectedArgs(t *testing.T) {
	var out bytes.Buffer
	if err := run([]string{"--data-dir", t.TempDir(), "mcp", "extra"}, &out); err == nil {
		t.Fatal("expected error for extra argument")
	}
	if out.Len() != 0 {
		t.Errorf("unexpected stdout output: %q", out.String())
	}
}
