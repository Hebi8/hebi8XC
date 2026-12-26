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
	"sync"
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

	// Add structured calls, file records, and a meta message on desk.
	deskWake.Structure("claude:a1", 1, sessions.Message{})
	deskWake.Exec("UPDATE message_extras SET kind='meta' WHERE session_key='claude:a1' AND seq=1")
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
	// Refresh feeds so laptop sees the updated revision/metadata.
	ctx := context.Background()
	running[desk].Sessions().Round(ctx)
	running[laptop].Sessions().Round(ctx)

	batch := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"ping"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"sessions","arguments":{"limit":2}}}`,
		`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"search","arguments":{"file":"lexer/scan.go","node":"desk"}}}`,
		`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"search","arguments":{"terms":["parser"],"by_session":true}}}`,
		`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"show","arguments":{"ref":"desk/claude:a1","around":2,"before":1,"following":1,"rev":0}}}`,
		`{"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"show","arguments":{"ref":"claude:a1","around":2,"before":1,"after":1,"all":true}}}`,
		`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"show","arguments":{"ref":"desk/claude:missing"}}}`,
	}, "\n") + "\n"

	replies := decodeLineReplies(t, runMCPBatch(t, laptop, batch))
	if len(replies) != 9 {
		t.Fatalf("got %d replies, want 9", len(replies))
	}
	byID := indexRepliesByID(t, replies)

	// 1. initialize
	var initRes mcp.InitializeResult
	if err := json.Unmarshal(byID["1"].Result, &initRes); err != nil {
		t.Fatal(err)
	}
	if initRes.ProtocolVersion != "2025-06-18" || initRes.ServerInfo.Name != "h8c" || initRes.Instructions != mcp.Instructions {
		t.Errorf("initialize = %+v", initRes)
	}

	// 2. ping
	if string(bytes.TrimSpace(byID["2"].Result)) != "{}" {
		t.Errorf("ping = %s", byID["2"].Result)
	}

	// 3. tools/list
	var toolsRes mcp.ListToolsResult
	if err := json.Unmarshal(byID["3"].Result, &toolsRes); err != nil || len(toolsRes.Tools) != 3 {
		t.Fatalf("tools/list = %+v (%v)", toolsRes, err)
	}

	// 4. sessions (limit 2 -> paginated with next cursor)
	sessCall := decodeToolCallReply(t, byID["4"])
	if sessCall.IsError {
		t.Fatalf("sessions error: %s", sessCall.Content[0].Text)
	}
	var listing sessions.Listing
	if err := json.Unmarshal([]byte(sessCall.Content[0].Text), &listing); err != nil {
		t.Fatal(err)
	}
	if len(listing.Sessions) != 2 || listing.Next == "" || len(listing.Nodes) != 2 {
		t.Fatalf("listing = %+v", listing)
	}

	// Follow the next cursor to read the remaining session.
	nextReq := fmt.Sprintf(`{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{"name":"sessions","arguments":{"limit":2,"after":%q}}}`+"\n", listing.Next)
	nextReplies := decodeLineReplies(t, runMCPBatch(t, laptop, nextReq))
	var nextListing sessions.Listing
	if err := json.Unmarshal([]byte(decodeToolCallReply(t, nextReplies[0]).Content[0].Text), &nextListing); err != nil {
		t.Fatal(err)
	}
	if len(nextListing.Sessions) != 1 || nextListing.Sessions[0].Ref != "desk/codex:b2" || nextListing.Next != "" {
		t.Errorf("second page = %+v", nextListing)
	}

	// 5. search by file on desk (live peer)
	fileSearch := decodeToolCallReply(t, byID["5"])
	if fileSearch.IsError {
		t.Fatalf("file search error: %s", fileSearch.Content[0].Text)
	}
	var sr sessions.SearchResult
	if err := json.Unmarshal([]byte(fileSearch.Content[0].Text), &sr); err != nil {
		t.Fatal(err)
	}
	if len(sr.Hits) != 1 || sr.Hits[0].Ref != "desk/claude:a1" || sr.Hits[0].Tool != "edit_file" ||
		len(sr.Nodes) != 1 || sr.Nodes[0].Searched != "live" {
		t.Errorf("file search result = %+v", sr)
	}

	// 6. grouped search
	groupSearch := decodeToolCallReply(t, byID["6"])
	if groupSearch.IsError {
		t.Fatalf("grouped search error: %s", groupSearch.Content[0].Text)
	}
	var gsr sessions.SearchResult
	if err := json.Unmarshal([]byte(groupSearch.Content[0].Text), &gsr); err != nil {
		t.Fatal(err)
	}
	if len(gsr.Sessions) != 1 || gsr.Sessions[0].Ref != "desk/claude:a1" {
		t.Errorf("grouped search = %+v", gsr)
	}

	// 7. show --around 2 --before 1 --following 1 --rev 0 (default hides meta message #1)
	showFiltered := decodeToolCallReply(t, byID["7"])
	if showFiltered.IsError {
		t.Fatalf("show filtered error: %s", showFiltered.Content[0].Text)
	}
	var readingFiltered sessions.Reading
	if err := json.Unmarshal([]byte(showFiltered.Content[0].Text), &readingFiltered); err != nil {
		t.Fatal(err)
	}
	if !readingFiltered.Moved || len(readingFiltered.Messages) != 2 || readingFiltered.Messages[0].ID != 2 {
		t.Errorf("show filtered = %+v", readingFiltered)
	}

	// 8. show key-only with around + after alias + all: true (includes meta message #1)
	showAll := decodeToolCallReply(t, byID["8"])
	if showAll.IsError {
		t.Fatalf("show all error: %s", showAll.Content[0].Text)
	}
	var readingAll sessions.Reading
	if err := json.Unmarshal([]byte(showAll.Content[0].Text), &readingAll); err != nil {
		t.Fatal(err)
	}
	if readingAll.Session.Ref != "desk/claude:a1" || len(readingAll.Messages) != 3 || readingAll.Messages[0].Kind != "meta" {
		t.Errorf("show all = %+v", readingAll)
	}

	// 9. missing session returns isError: true
	missingRes := decodeToolCallReply(t, byID["9"])
	if !missingRes.IsError || !strings.Contains(missingRes.Content[0].Text, "no such session") {
		t.Errorf("missing session = %+v", missingRes)
	}

	// 10. show forward pagination (limit + after cursor) and date-only until whole local day.
	day := time.Date(2026, 10, 1, 0, 0, 0, 0, time.Local)
	deskWake.Put(waketest.Session{Key: "claude:day1", Agent: "claude", Title: "Day boundary", UpdatedAt: day.UnixMilli()},
		waketest.Message{Role: "user", Text: "dayneedle", Time: day.Add(23 * time.Hour).UnixMilli()},
		waketest.Message{Role: "assistant", Text: "dayneedle", Time: day.AddDate(0, 0, 1).UnixMilli()})
	running[desk].Sessions().Round(ctx)
	running[laptop].Sessions().Round(ctx)

	pageBatch := strings.Join([]string{
		`{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{"name":"search","arguments":{"terms":["dayneedle"],"until":"2026-10-01"}}}`,
		`{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"show","arguments":{"ref":"desk/claude:day1","limit":1}}}`,
	}, "\n") + "\n"
	pByID := indexRepliesByID(t, decodeLineReplies(t, runMCPBatch(t, laptop, pageBatch)))
	var daySearch sessions.SearchResult
	if err := json.Unmarshal([]byte(decodeToolCallReply(t, pByID["11"]).Content[0].Text), &daySearch); err != nil {
		t.Fatal(err)
	}
	if len(daySearch.Hits) != 1 || daySearch.Hits[0].Ref != "desk/claude:day1" {
		t.Errorf("until whole-day search = %+v, want 1 hit", daySearch)
	}
	var page1 sessions.Reading
	if err := json.Unmarshal([]byte(decodeToolCallReply(t, pByID["12"]).Content[0].Text), &page1); err != nil {
		t.Fatal(err)
	}
	if len(page1.Messages) != 1 || page1.Next == 0 {
		t.Fatalf("show page1 = %+v", page1)
	}
	page2Req := fmt.Sprintf(`{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"show","arguments":{"ref":"desk/claude:day1","after":%d,"limit":10}}}`+"\n", page1.Next)
	var page2 sessions.Reading
	if err := json.Unmarshal([]byte(decodeToolCallReply(t, decodeLineReplies(t, runMCPBatch(t, laptop, page2Req))[0]).Content[0].Text), &page2); err != nil {
		t.Fatal(err)
	}
	if len(page2.Messages) != 1 || page2.Next != 0 || page2.Messages[0].ID <= page1.Messages[0].ID {
		t.Errorf("show page2 = %+v", page2)
	}

	// 11. search over MCP reaches call output across peers.
	outReq := `{"jsonrpc":"2.0","id":14,"method":"tools/call","params":{"name":"search","arguments":{"terms":["output_sentinel_ok"],"node":"desk"}}}` + "\n"
	var outSearch sessions.SearchResult
	if err := json.Unmarshal([]byte(decodeToolCallReply(t, decodeLineReplies(t, runMCPBatch(t, laptop, outReq))[0]).Content[0].Text), &outSearch); err != nil {
		t.Fatal(err)
	}
	if len(outSearch.Hits) != 1 || outSearch.Hits[0].Ref != "desk/claude:a1" || outSearch.Hits[0].Call == nil || *outSearch.Hits[0].Call != 0 {
		t.Errorf("mcp call output search = %+v, want 1 hit on call 0", outSearch)
	}
}

func TestMCPContentLengthFramingLiveNode(t *testing.T) {
	_, laptop, _ := twoMachines(t)
	frame := func(s string) string { return fmt.Sprintf("Content-Length: %d\r\n\r\n%s", len(s), s) }
	input := frame(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05"}}`) +
		frame(`{"jsonrpc":"2.0","method":"notifications/initialized"}`) +
		frame(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"sessions","arguments":{"node":"desk"}}}`)

	raw := runMCPBatch(t, laptop, input)
	if !strings.HasPrefix(raw, "Content-Length: ") {
		t.Fatalf("expected Content-Length response framing, got: %q", raw)
	}
	br := bufio.NewReader(strings.NewReader(raw))
	readCL := func() rpcReply {
		t.Helper()
		var cl int
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				t.Fatalf("read header: %v", err)
			}
			line = strings.TrimSpace(line)
			if line == "" {
				break
			}
			if _, err := fmt.Sscanf(line, "Content-Length: %d", &cl); err != nil {
				t.Fatalf("unexpected header %q: %v", line, err)
			}
		}
		buf := make([]byte, cl)
		if _, err := io.ReadFull(br, buf); err != nil {
			t.Fatalf("read body: %v", err)
		}
		var r rpcReply
		if err := json.Unmarshal(buf, &r); err != nil {
			t.Fatalf("unmarshal body: %v", err)
		}
		return r
	}
	r1 := readCL()
	r2 := readCL()
	byID := indexRepliesByID(t, []rpcReply{r1, r2})
	if byID["1"].Error != nil || byID["2"].Error != nil {
		t.Fatalf("errors: %+v %+v", byID["1"].Error, byID["2"].Error)
	}
	res := decodeToolCallReply(t, byID["2"])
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

type readNotifyReader struct {
	r       io.Reader
	once    sync.Once
	started chan struct{}
}

func (n *readNotifyReader) Read(p []byte) (int, error) {
	n.once.Do(func() { close(n.started) })
	return n.r.Read(p)
}

func TestMCPContextCancelWhileStdinOpen(t *testing.T) {
	inR, inW := io.Pipe()
	t.Cleanup(func() {
		inW.Close()
		inR.Close()
	})
	started := make(chan struct{})
	reader := &readNotifyReader{r: inR, started: started}
	var out bytes.Buffer
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runMCPContext(ctx, t.TempDir(), nil, reader, &out)
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("runMCPContext did not enter Read on stdin")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runMCPContext on cancel returned %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runMCPContext blocked on open stdin after context cancel")
	}
	if out.Len() != 0 {
		t.Errorf("unexpected stdout: %q", out.String())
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
