package sessions_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/Hebi8/hebi8XC/internal/sessions"
	"github.com/Hebi8/hebi8XC/internal/sessions/antigravity"
	"github.com/Hebi8/hebi8XC/internal/sessions/antigravity/acptest"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake/waketest"
)

type invalidExportSource struct {
	*exportSource
	page []sessions.Message
	more bool
}

func (s invalidExportSource) Messages(context.Context, string, int64, int, int) ([]sessions.Message, bool, error) {
	return s.page, s.more, nil
}

func TestExportRejectsInvalidSourcePages(t *testing.T) {
	for _, test := range []struct {
		name string
		page []sessions.Message
		more bool
	}{
		{name: "empty with more", more: true},
		{name: "nonadvancing ID", page: []sessions.Message{exportMessage(0, 1, "one")}},
		{name: "duplicate seq", page: []sessions.Message{exportMessage(1, 0, "one"), exportMessage(2, 0, "two")}},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newExportFixture(t)
			f.src.put("agent:one", 100)
			f.svc.Source = invalidExportSource{exportSource: f.src, page: test.page, more: test.more}
			if _, err := f.svc.Export(exportContext, sessions.ExportOptions{}); err != nil || f.logs.Len() == 0 {
				t.Fatal("failure not logged", err)
			}
			if f.number(`SELECT COUNT(*) FROM export_scan`) != 0 || f.number(`SELECT COUNT(*) FROM export_log`) != 0 {
				t.Fatal("invalid page advanced persistent scan")
			}
		})
	}
}

func TestExportScanTransactionFailure(t *testing.T) {
	f := newExportFixture(t)
	const key = "agent:one"
	f.src.put(key, 100, exportMessage(1, 1, "before"))
	initial := f.page(sessions.ExportOptions{})
	beforeRev := f.number(`SELECT rev FROM export_scan WHERE key='agent:one'`)
	f.src.rows[key][0].Text = "after"
	f.src.changed(key)
	f.sql(fmt.Sprintf(`CREATE TRIGGER fail_export_scan BEFORE UPDATE ON export_scan
 WHEN (SELECT COUNT(*) FROM export_log)>%d BEGIN SELECT RAISE(ABORT,'scan position failure'); END`, initial.Next))
	if err := f.svc.RefreshLocal(exportContext); err != nil || !strings.Contains(f.logs.String(), "scan position failure") {
		t.Fatal("export failure not logged separately", err)
	}
	if f.number(`SELECT rev FROM export_scan WHERE key='agent:one'`) != beforeRev || f.number(`SELECT COUNT(*) FROM export_log`) != initial.Next {
		t.Fatal("append and scan position were not atomic")
	}
	f.sql(`DROP TRIGGER fail_export_scan`)
	f.restart()
	f.refresh()
	next := f.page(sessions.ExportOptions{After: initial.Next})
	if len(next.Items) != 2 || next.Items[1].Message.Text != "after" {
		t.Fatal("retry skipped the rolled back change", next)
	}
}

func TestExportInitialTransactionFailure(t *testing.T) {
	f := newExportFixture(t)
	f.src.put("agent:one", 100, exportMessage(1, 1, "one"))
	f.sql(`CREATE TRIGGER fail_export_init BEFORE INSERT ON export_scan
 WHEN (SELECT COUNT(*) FROM export_log)>0 BEGIN SELECT RAISE(ABORT,'initial scan failure'); END`)
	w := int64(0)
	if _, err := f.svc.Export(exportContext, sessions.ExportOptions{Since: &w}); err != nil || !strings.Contains(f.logs.String(), "initial scan failure") {
		t.Fatal("initial failure not logged", err)
	}
	for _, table := range []string{"export_log", "export_scan", "export_messages"} {
		if f.number(`SELECT COUNT(*) FROM `+table) != 0 {
			t.Fatal("initialization leaked", table)
		}
	}
	f.sql(`DROP TRIGGER fail_export_init`)
	f.restart()
	f.refresh()
	page := f.page(sessions.ExportOptions{Since: &w})
	if len(page.Items) != 2 || f.number(`SELECT since FROM export_state`) != w {
		t.Fatal("retry lost initial cutoff", page)
	}
}

func TestExportSourcePagesAndFailure(t *testing.T) {
	f := newExportFixture(t)
	var messages []sessions.Message
	for i := int64(1); i <= sessions.MaxPage+3; i++ {
		messages = append(messages, exportMessage(i, i, "text"))
	}
	f.src.put("agent:one", 100, messages...)
	f.src.readErr, f.src.failAt = errors.New("page failed"), sessions.MaxPage
	if _, err := f.svc.Export(exportContext, sessions.ExportOptions{}); err != nil || !strings.Contains(f.logs.String(), "page failed") {
		t.Fatal("page failure not logged", err)
	}
	if f.number(`SELECT COUNT(*) FROM export_log`) != 0 || f.number(`SELECT COUNT(*) FROM export_scan`) != 0 {
		t.Fatal("partial source read committed")
	}
	f.src.readErr = nil
	f.refresh()
	var after int64
	var got []sessions.ExportItem
	for {
		page := f.page(sessions.ExportOptions{After: after, Limit: 57})
		for _, item := range page.Items {
			if item.Cursor <= after {
				t.Fatal("cursor did not advance")
			}
			after = item.Cursor
		}
		got = append(got, page.Items...)
		if page.Next != after {
			t.Fatal("wrong next cursor")
		}
		if !page.More {
			break
		}
	}
	if len(got) != len(messages)+1 || got[len(got)-1].Message.Seq != int64(len(messages)) {
		t.Fatal("source or export paging lost messages", len(got))
	}
}

func TestExportSessionFailureDoesNotBlockOtherSessions(t *testing.T) {
	f := newExportFixture(t)
	f.src.put("agent:bad", 10, exportMessage(1, 1, "old"))
	f.src.put("agent:good", 200, exportMessage(1, 1, "new"))
	f.src.failKey = "agent:bad"
	f.src.readErr = errors.New("unreadable fixture")
	w := int64(100)
	page := f.page(sessions.ExportOptions{Since: &w})
	if len(page.Items) != 2 || page.Items[0].Key != "agent:good" || !strings.Contains(f.logs.String(), "unreadable fixture") {
		t.Fatal("other session blocked", page)
	}
	f.src.readErr = nil
	f.src.put("agent:late", 1, exportMessage(1, 1, "late old file"))
	f.restart()
	f.refresh()
	page = f.page(sessions.ExportOptions{After: page.Next})
	if len(page.Items) != 2 || page.Items[0].Key != "agent:late" || f.number(`SELECT logged FROM export_scan WHERE key='agent:bad'`) != 0 {
		t.Fatal("initial cutoff changed across retry", page)
	}
	f.src.readErr = errors.New("second failure")
	f.src.failKey = "agent:good"
	f.src.changed("agent:good")
	f.svc.Peers = func() []sessions.Peer { return nil }
	f.svc.SyncLocal(exportContext)
	listing, err := f.svc.List(exportContext, sessions.Query{})
	if err != nil || len(listing.Nodes) != 1 || listing.Nodes[0].Note != "" {
		t.Fatal("export failure marked feed unshared", listing, err)
	}
}

func TestExportSourceReadReleasesStoreConnection(t *testing.T) {
	f := newExportFixture(t)
	f.src.put("agent:one", 100, exportMessage(1, 1, "text"))
	f.src.beforeRead = func(string) {
		if _, err := f.svc.LocalChanges(exportContext, 0, 1); err != nil {
			t.Fatal(err)
		}
	}
	if len(f.page(sessions.ExportOptions{}).Items) != 2 {
		t.Fatal("missing export")
	}
}

func TestExportStaleStructureKeepsRichSnapshots(t *testing.T) {
	for _, stale := range []string{"stamp", "row-count", "backfill"} {
		t.Run(stale, func(t *testing.T) {
			f := newExportFixture(t)
			d := waketest.New(t, t.TempDir())
			const key = "codex:example"
			d.Put(waketest.Session{Key: key, Agent: "codex"}, waketest.Message{Role: "assistant", Text: "indexed prefix", Time: 1000})
			rich := sessions.Message{Text: strings.Repeat("full", 10000), Thinking: "reason", Usage: &sessions.Usage{Input: 7}, Calls: []sessions.Call{{Tool: "edit", Files: []sessions.File{{Path: "/home/alice/a.go", Op: "change"}}}}}
			d.Structure(key, 1, rich)
			x := wake.Open(d.Path)
			defer x.Close()
			f.svc.Source = x
			initial := f.page(sessions.ExportOptions{})
			f.page(sessions.ExportOptions{After: initial.Next, Ack: &initial.Next})
			switch stale {
			case "stamp":
				d.Exec(`UPDATE sessions SET file_mtime=file_mtime+1 WHERE key=?`, key)
			case "row-count":
				d.Exec(`UPDATE structure_sessions SET rows=0 WHERE session_key=?`, key)
			case "backfill":
				d.Exec(`DELETE FROM message_extras; DELETE FROM tool_calls; DELETE FROM tool_files; DELETE FROM structure_sessions`)
			}
			f.refresh()
			degraded := f.page(sessions.ExportOptions{After: initial.Next})
			if len(degraded.Items) != 1 || degraded.Items[0].Type != "session" || degraded.Items[0].Session.ToolCalls == nil || degraded.Items[0].Session.Tokens == nil || len(degraded.Items[0].Session.Files) != 1 {
				t.Fatal("downgrade overwrote rich snapshot", degraded)
			}
			d.Exec(`INSERT INTO messages(session_key,seq,role,text,ts) VALUES (?,2,'user','new question',2000)`, key)
			d.Exec(`UPDATE sessions SET file_mtime=file_mtime+1,message_count=2 WHERE key=?`, key)
			f.refresh()
			added := f.page(sessions.ExportOptions{After: degraded.Next})
			if len(added.Items) != 2 || added.Items[1].Seq != 2 || added.Items[1].Message.Text != "new question" {
				t.Fatal("new seq suppressed", added)
			}
			rich.Text += " completed"
			d.Structure(key, 1, rich)
			d.Structure(key, 2, sessions.Message{})
			f.refresh()
			recovered := f.page(sessions.ExportOptions{After: added.Next})
			if len(recovered.Items) != 3 || recovered.Items[1].Message.Text != rich.Text || recovered.Items[1].Message.Usage == nil || recovered.Items[1].G != 0 || recovered.Items[2].Message.Kind != "text" {
				t.Fatal("recovered structure not emitted", recovered)
			}
		})
	}
}

func TestExportDefersRenumberingWhileDegraded(t *testing.T) {
	f := newExportFixture(t)
	rich := exportMessage(1, 1, "full body")
	rich.Kind = "text"
	f.src.put("agent:one", 100, rich)
	initial := f.page(sessions.ExportOptions{})
	plain := exportMessage(2, 2, "new text")
	f.src.rows["agent:one"] = []sessions.Message{{ID: 1, Seq: 1, Role: rich.Role, Time: rich.Time, Text: "prefix"}, plain}
	f.src.changed("agent:one")
	f.refresh()
	added := f.page(sessions.ExportOptions{After: initial.Next})
	f.src.rows["agent:one"][1].Time++
	f.src.changed("agent:one")
	f.refresh()
	degraded := f.page(sessions.ExportOptions{After: added.Next})
	if len(degraded.Items) != 1 || degraded.Items[0].G != 0 {
		t.Fatal("renumbered before full source was available", degraded)
	}
	f.src.rows["agent:one"][0] = rich
	f.src.rows["agent:one"][1].Kind = "text"
	f.src.changed("agent:one")
	f.refresh()
	restored := f.page(sessions.ExportOptions{After: degraded.Next})
	if len(restored.Items) != 3 || restored.Items[0].G != 1 || restored.Items[1].Message.Text != rich.Text {
		t.Fatal("full new generation missing", restored)
	}
}

func TestExportFirstBaselineChangeDuringDegradation(t *testing.T) {
	f := newExportFixture(t)
	const key = "agent:old"
	old := exportMessage(1, 1, "full history")
	old.Structure = 2
	old.Usage = &sessions.Usage{Input: 7}
	f.src.put(key, 10, old)
	w := int64(100)
	if len(f.page(sessions.ExportOptions{Since: &w}).Items) != 0 {
		t.Fatal("baseline exported")
	}
	plain := old
	plain.Structure, plain.Kind, plain.Usage, plain.Text = 0, "", nil, "prefix"
	f.src.rows[key] = []sessions.Message{plain}
	f.src.changed(key)
	f.refresh()
	if len(f.page(sessions.ExportOptions{}).Items) != 0 || f.number(`SELECT structured FROM export_messages WHERE key='agent:old' AND seq=1`) != 2 {
		t.Fatal("downgrade changed baseline")
	}
	next := sessions.Message{ID: 2, Seq: 2, Role: "user", Time: 200, Text: "continue"}
	f.src.rows[key] = append(f.src.rows[key], next)
	f.src.changed(key)
	f.refresh()
	first := f.page(sessions.ExportOptions{})
	if len(first.Items) != 3 || first.Items[1].Message.Text != "prefix" || first.Items[2].Message.Text != "continue" || f.number(`SELECT structured FROM export_messages WHERE key='agent:old' AND seq=1`) != 0 {
		t.Fatal("first emission lost baseline history", first)
	}
	f.src.rows[key][0] = old
	f.src.rows[key][1].Kind = "text"
	f.src.rows[key][1].Structure = 2
	f.src.changed(key)
	f.refresh()
	restored := f.page(sessions.ExportOptions{After: first.Next})
	if len(restored.Items) != 3 || restored.Items[1].Message.Text != "full history" || restored.Items[1].Message.Usage == nil {
		t.Fatal("baseline history never recovered", restored)
	}
}

func TestExportFormatRollbackPreservesLevelTwo(t *testing.T) {
	f := newExportFixture(t)
	d := waketest.New(t, t.TempDir())
	const key = "codex:example"
	total := int64(19)
	d.Put(waketest.Session{Key: key, Agent: "codex", Tokens: &total}, waketest.Message{Role: "assistant", Text: "answer", Time: 10})
	d.Structure(key, 1, sessions.Message{Usage: &sessions.Usage{Input: 7}, Calls: []sessions.Call{{Tool: "edit", Files: []sessions.File{{Path: "/home/alice/a.go", Op: "change"}}}}})
	x := wake.Open(d.Path)
	defer x.Close()
	f.svc.Source = x
	first := f.page(sessions.ExportOptions{})
	d.Exec(`UPDATE schema_meta SET value='1' WHERE key='structure_format'; UPDATE structure_sessions SET format='1'`)
	f.refresh()
	rollback := f.page(sessions.ExportOptions{After: first.Next})
	if len(rollback.Items) != 1 || rollback.Items[0].Session.Tokens.Input == nil || *rollback.Items[0].Session.Tokens.Input != 7 || len(rollback.Items[0].Session.Files) != 1 || f.number(`SELECT structured FROM export_messages WHERE key='codex:example'`) != 2 {
		t.Fatal("format rollback erased phase 2", rollback)
	}
	d.Exec(`UPDATE schema_meta SET value='2' WHERE key='structure_format'; UPDATE structure_sessions SET format='2'`)
	f.refresh()
	recovered := f.page(sessions.ExportOptions{After: rollback.Next})
	if len(recovered.Items) != 1 {
		t.Fatal("unchanged rich message resent", recovered)
	}
}

func TestExportEmptySessionDowngrade(t *testing.T) {
	f := newExportFixture(t)
	const key = "agent:empty"
	f.src.put(key, 10)
	zero, count := int64(0), int64(7)
	meta := f.src.entries[key]
	meta.Structure = 2
	meta.ToolCalls = &zero
	meta.Tokens = &sessions.Tokens{Total: &count}
	f.src.entries[key] = meta
	first := f.page(sessions.ExportOptions{})
	meta.Structure = 0
	meta.ToolCalls = nil
	meta.Tokens = nil
	meta.Stamp += "changed"
	f.src.entries[key] = meta
	f.refresh()
	page := f.page(sessions.ExportOptions{After: first.Next})
	if len(page.Items) != 1 || page.Items[0].Session.ToolCalls == nil || page.Items[0].Session.Tokens == nil || f.number(`SELECT structured FROM export_scan WHERE key='agent:empty'`) != 2 {
		t.Fatal("empty-session downgrade lost metadata", page)
	}
}

func TestExportCancellationStopsSessionLoop(t *testing.T) {
	f := newExportFixture(t)
	for _, key := range []string{"agent:a", "agent:b", "agent:c"} {
		f.src.put(key, 10, exportMessage(1, 1, "text"))
	}
	ctx, cancel := context.WithCancel(exportContext)
	defer cancel()
	f.src.beforeRead = func(string) { cancel() }
	f.src.readErr = context.Canceled
	if _, err := f.svc.Export(ctx, sessions.ExportOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if f.src.reads != 1 || strings.Count(f.logs.String(), "export session") != 1 {
		t.Fatal("continued reading after cancellation", f.src.reads, f.logs.String())
	}
}

func TestExportBatchSavepointIsolatesFailure(t *testing.T) {
	f := newExportFixture(t)
	for _, key := range []string{"agent:a", "agent:b", "agent:c"} {
		f.src.put(key, 10, exportMessage(1, 1, "text"))
	}
	f.sql(`CREATE TRIGGER fail_one BEFORE INSERT ON export_scan WHEN NEW.key='agent:b' BEGIN SELECT RAISE(ABORT,'one failure'); END`)
	page := f.page(sessions.ExportOptions{})
	if len(page.Items) != 4 || page.Items[0].Key != "agent:a" || page.Items[2].Key != "agent:c" || f.number(`SELECT count(*) FROM export_messages WHERE key='agent:b'`) != 0 {
		t.Fatal("failed session affected neighbours", page)
	}
	f.sql(`DROP TRIGGER fail_one`)
	f.refresh()
	next := f.page(sessions.ExportOptions{After: page.Next})
	if len(next.Items) != 2 || next.Items[0].Key != "agent:b" {
		t.Fatal("failed session not retried", next)
	}
}

func TestExportBatchBoundaries(t *testing.T) {
	t.Run("session count", func(t *testing.T) {
		f := newExportFixture(t)
		for i := 0; i < 101; i++ {
			f.src.put(fmt.Sprintf("agent:%03d", i), 10)
		}
		f.src.beforeRead = func(key string) {
			if key == "agent:100" && f.number(`SELECT count(*) FROM export_scan`) != 100 {
				t.Fatal("first 100 sessions not committed before next source read")
			}
		}
		f.page(sessions.ExportOptions{})
	})
	t.Run("byte budget", func(t *testing.T) {
		f := newExportFixture(t)
		f.src.put("agent:a", 10, exportMessage(1, 1, strings.Repeat("x", sessions.PageBudget)))
		f.src.put("agent:b", 10)
		f.src.beforeRead = func(key string) {
			if key == "agent:b" && f.number(`SELECT count(*) FROM export_scan`) != 1 {
				t.Fatal("full byte budget not committed before next source read")
			}
		}
		f.page(sessions.ExportOptions{})
	})
}

func TestExportRollbackUsesFreshCallCounts(t *testing.T) {
	f := newExportFixture(t)
	d := waketest.New(t, t.TempDir())
	const key = "codex:example"
	d.Put(waketest.Session{Key: key, Agent: "codex"}, waketest.Message{Role: "assistant", Text: "first", Time: 10})
	d.Structure(key, 1, sessions.Message{Usage: &sessions.Usage{Input: 7}, Calls: []sessions.Call{{Tool: "edit", Files: []sessions.File{{Path: "/home/alice/a.go", Op: "change"}}}}})
	x := wake.Open(d.Path)
	defer x.Close()
	f.svc.Source = x
	first := f.page(sessions.ExportOptions{})
	d.Append(key, waketest.Message{Role: "assistant", Text: "second", Time: 20})
	d.StructureV1(key, 2, sessions.Message{Calls: []sessions.Call{{Tool: "shell", Error: true}}})
	f.refresh()
	page := f.page(sessions.ExportOptions{After: first.Next})
	if len(page.Items) != 2 {
		t.Fatal(page)
	}
	meta := page.Items[0].Session
	if meta.ToolCalls == nil || *meta.ToolCalls != 2 || meta.ToolErrors == nil || *meta.ToolErrors != 1 || meta.Tokens == nil || *meta.Tokens.Input != 7 || len(meta.Files) != 1 || f.number(`SELECT structured FROM export_scan WHERE key='codex:example'`) != 2 {
		t.Fatal("rollback retained stale call counts", meta)
	}
}

func TestExportACPTranscriptLossPreservesStructure(t *testing.T) {
	for _, empty := range []bool{false, true} {
		t.Run(fmt.Sprint("empty=", empty), func(t *testing.T) {
			f := newExportFixture(t)
			root := t.TempDir()
			dir := filepath.Join(root, "conversations")
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
			d := acptest.New(t, dir, "example")
			if empty {
				d.Transcript()
			} else {
				d.CWD("/home/alice/src/parser")
				d.Put(0, "user", "Fix the parser", "", "", 1000)
				d.Put(1, "assistant", "Done", "", "model-x", 2000)
				d.Transcript(
					map[string]any{"step_index": 0, "type": "USER_INPUT"},
					map[string]any{"step_index": 1, "type": "PLANNER_RESPONSE", "thinking": "Check the loop", "input_tokens": 7, "output_tokens": 5, "tool_calls": []any{map[string]any{"name": "write_to_file", "args": map[string]any{"TargetFile": `"/home/alice/src/parser/main.go"`}}}},
					map[string]any{"step_index": 2, "type": "CODE_ACTION", "content": "written"},
				)
			}
			f.svc.Source = antigravity.Open(dir)
			first := f.page(sessions.ExportOptions{})
			want := first.Items[0].Session
			if want.ToolCalls == nil || (!empty && (want.Tokens == nil || len(want.Files) != 1 || len(first.Items) != 3)) {
				t.Fatal("missing initial ACP structure", first)
			}
			path := filepath.Join(root, "brain", "example", ".system_generated", "logs", "transcript.jsonl")
			if err := os.Rename(path, path+".away"); err != nil {
				t.Fatal(err)
			}
			f.refresh()
			lost := f.page(sessions.ExportOptions{After: first.Next})
			if len(lost.Items) != 1 || lost.Items[0].Type != "session" || !reflect.DeepEqual(lost.Items[0].Session, want) {
				t.Fatal("ACP downgrade overwrote snapshot", lost)
			}
			if err := os.Rename(path+".away", path); err != nil {
				t.Fatal(err)
			}
			f.refresh()
			recovered := f.page(sessions.ExportOptions{After: lost.Next})
			if len(recovered.Items) != 1 || recovered.Items[0].Type != "session" || !reflect.DeepEqual(recovered.Items[0].Session, want) {
				t.Fatal("ACP recovery resent content", recovered)
			}
			f.refresh()
			if len(f.page(sessions.ExportOptions{After: recovered.Next}).Items) != 0 {
				t.Fatal("unchanged ACP recovery kept exporting")
			}
		})
	}
}
