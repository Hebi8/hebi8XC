package sessions

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestStructuredWireAndCopies(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("agent:one", "Example", 1000, "text")
	original := &desk.src.messages["agent:one"][0]
	original.Kind = "text"
	original.Thinking = strings.Repeat("思", 20000)
	original.Usage = &Usage{Input: 7, Output: 5}
	original.Model = "model-y"
	for range 100 {
		original.Calls = append(original.Calls, Call{Call: "call", Tool: "shell", Input: strings.Repeat("中", 6000), Output: strings.Repeat("\x00", 6000), Error: true, Agent: "agent:child"})
	}
	net.sync()
	pg, err := desk.LocalMessages(ctx, "agent:one", 0, MaxPage)
	if err != nil {
		t.Fatal(err)
	}
	m := pg.Messages[0]
	raw, _ := json.Marshal(m.Calls)
	if pg.Format != 1 || len(raw) > 512<<10 || m.CallsDropped == 0 || len(m.Thinking) > 32<<10 {
		t.Fatal("wire limits")
	}
	for _, c := range m.Calls {
		if len(c.Input) > 4<<10 || len(c.Output) > 4<<10 || !c.Truncated || !utf8.ValidString(c.Input) {
			t.Fatal("call limits")
		}
	}
	if len(original.Calls) != 100 || len(original.Calls[0].Input) != 18000 {
		t.Fatal("wire clamp changed local source")
	}
	_, r, err := laptop.readAll("desk", "agent:one", 10)
	if err != nil || r.Format != 1 || len(r.Messages[0].Calls) != len(m.Calls) || r.Messages[0].Usage.Input != 7 {
		t.Fatal("copy lost structure", err)
	}
	desk.online = false
	_, r, err = laptop.readAll("desk", "agent:one", 10)
	if err != nil || r.Format != 1 || r.From != "cache" || !r.Messages[0].Calls[0].Error {
		t.Fatal("offline structure", err)
	}
}

func TestOldCopyRefreshesWhenOnline(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("agent:one", "Example", 1000, "text")
	net.sync()
	if _, _, err := laptop.readAll("desk", "agent:one", 10); err != nil {
		t.Fatal(err)
	}
	desk.src.messages["agent:one"][0].Kind = "text"
	desk.src.messages["agent:one"][0].Calls = []Call{{Call: "one", Tool: "shell"}}
	desk.online = false
	_, r, err := laptop.readAll("desk", "agent:one", 10)
	if err != nil || r.Format != 0 || len(r.Messages[0].Calls) != 0 {
		t.Fatal("old offline copy", err)
	}
	desk.online = true
	_, r, err = laptop.readAll("desk", "agent:one", 10)
	if err != nil || r.Format != 1 || r.From != "peer" || len(r.Messages[0].Calls) != 1 {
		t.Fatal("old copy not refreshed", err)
	}
}

func TestStructureMigrationRepublishesOnce(t *testing.T) {
	desk, _, _ := pair(t)
	desk.src.put("agent:one", "Example", 1000, "text")
	desk.SyncLocal(ctx)
	_, rev, _, _ := desk.Store.Lookup(ctx, desk.Self.ID, "agent:one")
	removeStructureSchema(t, desk.Store)
	desk.Store.Close()
	desk.open(desk.Self.ID, desk.Self.Name)
	desk.SyncLocal(ctx)
	_, next, _, _ := desk.Store.Lookup(ctx, desk.Self.ID, "agent:one")
	if next <= rev {
		t.Fatal("migration did not republish")
	}
	desk.Store.Close()
	desk.open(desk.Self.ID, desk.Self.Name)
	desk.SyncLocal(ctx)
	_, last, _, _ := desk.Store.Lookup(ctx, desk.Self.ID, "agent:one")
	if last != next {
		t.Fatal("migration republished twice")
	}
}

func removeStructureSchema(t *testing.T, store *Store) {
	t.Helper()
	// Snapshot any active copies so we can materialize them into a pre-Phase-1 v0
	// messages table and exercise the full v0 -> v1 -> v2 -> v3 upgrade chain.
	type copyRow struct {
		node, key          string
		gen, rev, complete int64
		fetchedAt          int64
		msgs               []Message
	}
	var saved []copyRow
	crows, err := store.db.Query(`SELECT node, key, gen, rev, complete, fetched_at FROM content`)
	if err != nil {
		t.Fatal(err)
	}
	for crows.Next() {
		var c copyRow
		if err := crows.Scan(&c.node, &c.key, &c.gen, &c.rev, &c.complete, &c.fetchedAt); err != nil {
			crows.Close()
			t.Fatal(err)
		}
		saved = append(saved, c)
	}
	crows.Close()
	for i := range saved {
		msgs, _, err := readChunkMessages(ctx, store.db, saved[i].node, saved[i].key, saved[i].gen, 0, MaxPage, PageBudget)
		if err != nil {
			t.Fatal(err)
		}
		saved[i].msgs = msgs
	}

	// Drop v1/v2/v3 additions to reproduce a stock store with a feed.
	for _, q := range []string{
		"DROP TRIGGER IF EXISTS sessions_purged_insert", "DROP TRIGGER IF EXISTS sessions_purged_update",
		"DROP TRIGGER IF EXISTS session_state_archive_rev_insert", "DROP TRIGGER IF EXISTS session_state_archive_rev_update", "DROP TRIGGER IF EXISTS session_state_archive_rev_delete",
		"DROP TRIGGER IF EXISTS copy_meta_insert", "DROP TRIGGER IF EXISTS copy_meta_update", "DROP TRIGGER IF EXISTS copy_meta_delete",
		"DROP TRIGGER IF EXISTS copy_structure_insert", "DROP TRIGGER IF EXISTS copy_structure_update", "DROP TRIGGER IF EXISTS copy_structure_delete",
		"DROP TRIGGER IF EXISTS node_direct_epoch_update",
		"DROP TABLE IF EXISTS message_chunks", "DROP TABLE IF EXISTS chunk_index", "DROP TABLE IF EXISTS chunk_fts", "DROP TABLE IF EXISTS search_files",
		"DELETE FROM meta WHERE k IN ('schema','search_schema','archive_schema')",
		"ALTER TABLE sessions DROP COLUMN tokens", "ALTER TABLE sessions DROP COLUMN files", "ALTER TABLE sessions DROP COLUMN structure",
		"DROP TABLE export_log", "DROP TABLE export_state", "DROP TABLE export_scan", "DROP TABLE export_messages",
		"ALTER TABLE sessions DROP COLUMN app", "ALTER TABLE sessions DROP COLUMN reader", "ALTER TABLE sessions DROP COLUMN tool_calls", "ALTER TABLE sessions DROP COLUMN tool_errors",
		"DROP TABLE content",
		`CREATE TABLE content (node TEXT NOT NULL, key TEXT NOT NULL, gen INTEGER NOT NULL, rev INTEGER NOT NULL, complete INTEGER NOT NULL, fetched_at INTEGER NOT NULL, PRIMARY KEY (node, key)) WITHOUT ROWID`,
		`CREATE TABLE messages (node TEXT NOT NULL, key TEXT NOT NULL, gen INTEGER NOT NULL, id INTEGER NOT NULL, seq INTEGER NOT NULL, sidechain TEXT NOT NULL DEFAULT '', role TEXT NOT NULL DEFAULT '', ts INTEGER NOT NULL DEFAULT 0, text TEXT NOT NULL, truncated INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (node, key, gen, id)) WITHOUT ROWID`,
	} {
		if _, err := store.db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range saved {
		if _, err := store.db.Exec(`INSERT INTO content(node, key, gen, rev, complete, fetched_at) VALUES (?, ?, ?, ?, ?, ?)`,
			c.node, c.key, c.gen, c.rev, c.complete, c.fetchedAt); err != nil {
			t.Fatal(err)
		}
		for _, m := range c.msgs {
			if _, err := store.db.Exec(`INSERT INTO messages(node, key, gen, id, seq, sidechain, role, ts, text, truncated) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				c.node, c.key, c.gen, m.ID, m.Seq, m.Sidechain, m.Role, m.Time, m.Text, m.Truncated); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestFormatProbeIsPerSessionRevision(t *testing.T) {
	desk, laptop, net := pair(t)
	for _, key := range []string{"agent:plain", "agent:structured"} {
		desk.src.put(key, "Example", 1000, "text")
	}
	net.sync()
	for _, key := range []string{"agent:plain", "agent:structured"} {
		if _, _, err := laptop.readAll("desk", key, 10); err != nil {
			t.Fatal(err)
		}
	}
	probes := map[string]int{}
	laptop.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if strings.Contains(path, "limit=1&") || strings.HasSuffix(path, "limit=1") {
			probes[path]++
		}
		return net.fetch(ctx, p, path, out)
	}
	// The negative probe for plain must not suppress the structured session.
	desk.src.messages["agent:structured"][0].Kind = "text"
	desk.src.messages["agent:structured"][0].Calls = []Call{{Call: "one", Tool: "shell"}}
	for range 3 {
		if _, _, err := laptop.readAll("desk", "agent:plain", 10); err != nil {
			t.Fatal(err)
		}
	}
	_, r, err := laptop.readAll("desk", "agent:structured", 10)
	if err != nil || r.Format != 1 || r.From != "peer" || len(r.Messages[0].Calls) != 1 {
		t.Fatalf("structure refresh: %+v %v", r, err)
	}
	plainPath := "/v1/sessions/messages?key=agent%3Aplain&after=0&limit=1"
	structuredPath := "/v1/sessions/messages?key=agent%3Astructured&after=0&limit=1"
	if probes[plainPath] != 1 || probes[structuredPath] != 1 {
		t.Fatalf("probes: %v", probes)
	}
	desk.src.add("agent:plain", "more text")
	net.sync()
	for range 3 {
		if _, _, err := laptop.readAll("desk", "agent:plain", 10); err != nil {
			t.Fatal(err)
		}
	}
	if probes[plainPath] != 2 {
		t.Fatalf("new revision probe count: %v", probes)
	}
}

func TestStructureMigrationReplaysRemoteMetadataKeepsCopy(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("agent:one", "Example", 1000, "saved text")
	meta := desk.src.sessions["agent:one"]
	calls, errs := int64(3), int64(1)
	meta.App, meta.Reader, meta.ToolCalls, meta.ToolErrors = "terminal", "wake", &calls, &errs
	desk.src.sessions[meta.Key] = meta
	net.sync()
	if _, _, err := laptop.readAll("desk", meta.Key, 10); err != nil {
		t.Fatal(err)
	}
	before, ok, err := laptop.Store.Cached(ctx, desk.Self.ID, meta.Key)
	if err != nil || !ok {
		t.Fatal(err)
	}
	feed, err := laptop.Store.Feed(ctx, desk.Self.ID)
	if err != nil || feed.Cursor == 0 {
		t.Fatal("feed", err)
	}
	// B has consumed A's new feed using the old schema, losing optional fields.
	removeStructureSchema(t, laptop.Store)
	laptop.Store.Close()
	laptop.open(laptop.Self.ID, laptop.Self.Name)
	replay, err := laptop.Store.Feed(ctx, desk.Self.ID)
	if err != nil || replay.Cursor != 0 || replay.Epoch != feed.Epoch {
		t.Fatalf("replay cursor: %+v %v", replay, err)
	}
	net.sync()
	got, _, ok, err := laptop.Store.Lookup(ctx, desk.Self.ID, meta.Key)
	if err != nil || !ok || got.App != meta.App || got.Reader != meta.Reader || got.ToolCalls == nil || *got.ToolCalls != calls || got.ToolErrors == nil || *got.ToolErrors != errs {
		t.Fatalf("metadata: %+v %v", got, err)
	}
	after, ok, err := laptop.Store.Cached(ctx, desk.Self.ID, meta.Key)
	if err != nil || !ok || !reflect.DeepEqual(before, after) {
		t.Fatalf("copy changed: %+v -> %+v %v", before, after, err)
	}
	desk.online = false
	texts, r, err := laptop.readAll("desk", meta.Key, 10)
	if err != nil || r.From != "cache" || !reflect.DeepEqual(texts, []string{"saved text"}) {
		t.Fatalf("saved messages: %v %+v %v", texts, r, err)
	}
}

func TestCopyToleratesRevisionAndFormatChange(t *testing.T) {
	for _, formats := range [][2]int{{1, 1}, {1, 0}, {0, 1}} {
		t.Run(fmt.Sprint(formats), func(t *testing.T) {
			desk, laptop, net := pair(t)
			desk.src.put("agent:one", "Example", 1000, "text")
			net.sync()
			requests := 0
			laptop.Fetch = func(_ context.Context, _ Peer, _ string, out any) error {
				requests++
				pg := out.(*messagesPage)
				*pg = messagesPage{Rev: int64(requests), Format: formats[requests-1], More: requests == 1, Messages: []Message{{ID: int64(requests), Text: "page"}}}
				return nil
			}
			_, r, err := laptop.readAll("desk", "agent:one", 10)
			if err != nil || requests != 2 || r.From != "peer" || r.Format != min(formats[0], formats[1]) || len(r.Messages) != 2 {
				t.Fatalf("copy: %+v %v (%d requests)", r, err, requests)
			}
			cp, ok, err := laptop.Store.Cached(ctx, desk.Self.ID, "agent:one")
			if err != nil || !ok || cp.Rev != 1 || !cp.Complete {
				t.Fatalf("copy revision: %+v %v", cp, err)
			}
			// Mixed pages retain format 0, allowing a structure refresh on next read.
			if formats[0] != formats[1] {
				desk.src.messages["agent:one"][0].Kind = "text"
				laptop.Fetch = net.fetch
				_, r, err = laptop.readAll("desk", "agent:one", 10)
				if err != nil || r.Format != 1 || r.From != "peer" {
					t.Fatalf("next reading: %+v %v", r, err)
				}
			}
		})
	}
}

func TestCopyStopsWhenTheFeedChangesBetweenPages(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("agent:one", "Example", 1000, "text")
	net.sync()
	epoch, err := desk.Store.Epoch()
	if err != nil {
		t.Fatal(err)
	}
	requests := 0
	laptop.Fetch = func(_ context.Context, _ Peer, _ string, out any) error {
		requests++
		pg := out.(*messagesPage)
		*pg = messagesPage{Epoch: epoch, Rev: 1, Format: 1, More: true, Messages: []Message{{ID: int64(requests), Text: "page"}}}
		if requests == 2 {
			pg.Epoch, pg.More = "another feed", false
		}
		return nil
	}
	if _, _, err := laptop.readAll("desk", "agent:one", 10); !errors.Is(err, ErrFeedChanged) || requests != 2 {
		t.Fatalf("read across two feeds: %v (%d requests)", err, requests)
	}
	if _, ok, err := laptop.Store.Cached(ctx, desk.Self.ID, "agent:one"); err != nil || ok {
		t.Fatalf("a copy was kept across two feeds: %v %v", ok, err)
	}
}

func TestDeletedSessionClearsStructureMetadata(t *testing.T) {
	desk, _, _ := pair(t)
	desk.src.put("agent:one", "Example", 1000, "text")
	s := desk.src.sessions["agent:one"]
	calls, errs := int64(2), int64(1)
	s.App, s.Reader, s.ToolCalls, s.ToolErrors = "terminal", "wake", &calls, &errs
	desk.src.sessions[s.Key] = s
	desk.SyncLocal(ctx)
	desk.src.remove(s.Key)
	desk.SyncLocal(ctx)
	changes, err := desk.Store.Changes(ctx, desk.Self.ID, 0, 10)
	if err != nil || len(changes) != 1 {
		t.Fatalf("changes: %+v %v", changes, err)
	}
	c := changes[0]
	if !c.Deleted || c.App != "" || c.Reader != "" || c.ToolCalls != nil || c.ToolErrors != nil {
		t.Fatalf("tombstone: %+v", c)
	}
}

func TestStructureLevelSameRevUpgradeInCopyAndArchive(t *testing.T) {
	// 1. copyOfLocked origin probe must upgrade when StructureLevel increases at the same rev and format.
	desk, laptop, net := pair(t)
	desk.src.put("agent:uonly", "User only", 1000, "hello")
	net.sync()
	if _, r, err := laptop.readAll("desk", "agent:uonly", 10); err != nil || r.StructureLevel == nil || *r.StructureLevel != 0 {
		t.Fatalf("initial copy = %+v %v, want structure_level=0", r, err)
	}
	// Upgrade session structure declaration to 2 without bumping rev (Format stays 0).
	s := desk.src.sessions["agent:uonly"]
	s.Structure = 2
	desk.src.sessions["agent:uonly"] = s
	if _, err := desk.Store.db.Exec(`UPDATE sessions SET structure = 2 WHERE node = ? AND key = 'agent:uonly'`, desk.Self.ID); err != nil {
		t.Fatal(err)
	}
	_, r, err := laptop.readAll("desk", "agent:uonly", 10)
	if err != nil || r.From != "peer" || r.StructureLevel == nil || *r.StructureLevel != 2 {
		t.Fatalf("copyOfLocked same-rev StructureLevel upgrade = from=%q level=%v err=%v, want from=peer level=2", r.From, r.StructureLevel, err)
	}

	// 2. fetchCopyFromArchive must upgrade StructureLevel 1 -> 2 at the same rev and format.
	net2 := newNetwork(t)
	desk2 := net2.machine("d1", "desk")
	laptop2 := net2.machine("l1", "laptop")
	arch2 := net2.machine("a1", "archive")
	arch2.Archive = true
	arch2.Self.Archive = true

	desk2.src.put("codex:lvl", "Level test", 1000, "hi")
	desk2.src.messages["codex:lvl"][0].Role = "assistant"
	desk2.src.messages["codex:lvl"][0].Kind = "text"
	desk2.src.messages["codex:lvl"][0].Structure = 1
	s2 := desk2.src.sessions["codex:lvl"]
	s2.Structure = 1
	desk2.src.sessions["codex:lvl"] = s2
	desk2.SyncLocal(ctx)
	laptop2.Round(ctx)
	if _, r, err := laptop2.readAll("desk", "codex:lvl", 10); err != nil || r.StructureLevel == nil || *r.StructureLevel != 1 {
		t.Fatalf("laptop initial level 1 copy = %+v %v", r, err)
	}

	// Archive holds the same rev=1 with StructureLevel=2.
	desk2.src.messages["codex:lvl"][0].Structure = 2
	s2.Structure = 2
	desk2.src.sessions["codex:lvl"] = s2
	if _, err := desk2.Store.db.Exec(`UPDATE sessions SET structure = 2 WHERE node = 'd1' AND key = 'codex:lvl'`); err != nil {
		t.Fatal(err)
	}
	arch2.Round(ctx)

	have, cached, err := laptop2.Store.Cached(ctx, "d1", "codex:lvl")
	if err != nil || !cached || have.StructureLevel == nil || *have.StructureLevel != 1 {
		t.Fatalf("have = %+v cached=%v err=%v", have, cached, err)
	}
	unlock := laptop2.lockCopy("d1", "codex:lvl")
	made, _, err := laptop2.fetchCopyFromArchive(ctx, Peer{ID: "a1", Name: "archive", Online: true, Addr: "a1", Protocol: 1, Archive: true}, "d1", "codex:lvl", have.Epoch, have, cached)
	unlock()
	if err != nil || made.StructureLevel == nil || *made.StructureLevel != 2 {
		t.Fatalf("fetchCopyFromArchive 1->2 upgrade = %+v err=%v, want level=2", made, err)
	}
}

func TestMirrorAndArchiveFetchRecordProbedForTextOnlyCopies(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	// Text-only session (Kind == "" -> Format == 0, StructureLevel == &0).
	desk.src.put("codex:plain", "Plain", 1000, "plain text")
	desk.SyncLocal(ctx)

	// Round 1: archive mirrors codex:plain.
	arch.Round(ctx)
	if _, cached, err := arch.Store.Cached(ctx, "d1", "codex:plain"); err != nil || !cached {
		t.Fatalf("archive did not mirror codex:plain: cached=%v err=%v", cached, err)
	}

	// Round 2 (no rev change): archive must NOT probe /v1/sessions/messages again.
	net.reqMu.Lock()
	net.requests = nil
	net.reqMu.Unlock()
	arch.Round(ctx)
	net.reqMu.Lock()
	reqs := append([]string(nil), net.requests...)
	net.reqMu.Unlock()
	for _, req := range reqs {
		if strings.HasPrefix(req, "/v1/sessions/messages") {
			t.Fatalf("mirrorOne re-probed text-only copy on next round: %v", reqs)
		}
	}

	// Laptop pulls feed while desk is offline, reads codex:plain once from archive,
	// then reads again: second read must use cache with 0 /v1/archive/messages calls.
	laptop.Round(ctx)
	desk.online = false
	if _, r, err := laptop.readAll("desk", "codex:plain", 10); err != nil || r.From != "archive" {
		t.Fatalf("first read from archive: from=%q err=%v", r.From, err)
	}
	net.reqMu.Lock()
	net.requests = nil
	net.reqMu.Unlock()
	if _, r, err := laptop.readAll("desk", "codex:plain", 10); err != nil || r.From != "cache" {
		t.Fatalf("second read after fetchCopyFromArchive: from=%q err=%v", r.From, err)
	}
	net.reqMu.Lock()
	reqs2 := append([]string(nil), net.requests...)
	net.reqMu.Unlock()
	for _, req := range reqs2 {
		if strings.HasPrefix(req, "/v1/archive/messages") {
			t.Fatalf("second read re-probed archive after fetchCopyFromArchive: %v", reqs2)
		}
	}
}

func TestReadUpgradesFormat1Level1ToLevel2SameRev(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("codex:lvl12", "Level 1 to 2", 1000, "edited file")
	m := &desk.src.messages["codex:lvl12"][0]
	m.Role = "assistant"
	m.Kind = "text"
	m.Structure = 1
	m.Calls = []Call{{Call: "c1", Tool: "edit"}}
	s := desk.src.sessions["codex:lvl12"]
	s.Structure = 1
	desk.src.sessions["codex:lvl12"] = s

	desk.src.put("codex:stay1", "Stays Level 1", 1000, "still level 1")
	m2 := &desk.src.messages["codex:stay1"][0]
	m2.Role = "assistant"
	m2.Kind = "text"
	m2.Structure = 1
	s2 := desk.src.sessions["codex:stay1"]
	s2.Structure = 1
	desk.src.sessions["codex:stay1"] = s2

	net.sync()
	if _, r, err := laptop.readAll("desk", "codex:lvl12", 10); err != nil || r.Format != 1 || r.StructureLevel == nil || *r.StructureLevel != 1 {
		t.Fatalf("initial read lvl12 = %+v %v, want format=1 level=1", r, err)
	}
	if _, r, err := laptop.readAll("desk", "codex:stay1", 10); err != nil || r.Format != 1 || r.StructureLevel == nil || *r.StructureLevel != 1 {
		t.Fatalf("initial read stay1 = %+v %v, want format=1 level=1", r, err)
	}

	// Upgrade codex:lvl12 from StructureLevel 1 -> 2 at the same rev without changing rev.
	m.Structure = 2
	m.Calls = []Call{{Call: "c1", Tool: "edit", Files: []File{{Path: "/home/alice/a.go", Op: "change"}}}}
	s.Structure = 2
	desk.src.sessions["codex:lvl12"] = s
	if _, err := desk.Store.db.Exec(`UPDATE sessions SET structure = 2 WHERE node = ? AND key = 'codex:lvl12'`, desk.Self.ID); err != nil {
		t.Fatal(err)
	}

	// Ordinary Read must probe and upgrade codex:lvl12 to StructureLevel=2.
	_, r, err := laptop.readAll("desk", "codex:lvl12", 10)
	if err != nil || r.From != "peer" || r.StructureLevel == nil || *r.StructureLevel != 2 || len(r.Messages[0].Calls[0].Files) != 1 {
		t.Fatalf("ordinary Read level 1->2 upgrade = from=%q level=%v msgs=%+v err=%v", r.From, r.StructureLevel, r.Messages, err)
	}
	// Subsequent Read of upgraded level=2 copy must serve from cache with 0 network calls.
	net.reqMu.Lock()
	net.requests = nil
	net.reqMu.Unlock()
	if _, r, err := laptop.readAll("desk", "codex:lvl12", 10); err != nil || r.From != "cache" {
		t.Fatalf("subsequent read of level=2 = from=%q err=%v", r.From, err)
	}
	net.reqMu.Lock()
	reqs := append([]string(nil), net.requests...)
	net.reqMu.Unlock()
	if len(reqs) != 0 {
		t.Fatalf("upgraded level=2 copy triggered extra network requests: %v", reqs)
	}

	// codex:stay1 stays at level=1: probes once, then subsequent reads send 0 requests.
	net.reqMu.Lock()
	net.requests = nil
	net.reqMu.Unlock()
	for range 3 {
		if _, _, err := laptop.readAll("desk", "codex:stay1", 10); err != nil {
			t.Fatal(err)
		}
	}
	net.reqMu.Lock()
	stayReqs := append([]string(nil), net.requests...)
	net.reqMu.Unlock()
	if len(stayReqs) != 1 {
		t.Fatalf("level=1 non-upgrading copy sent %d requests across 3 reads (%v), want exactly 1 probe", len(stayReqs), stayReqs)
	}
}

func TestArchiveProbedDoesNotSuppressOnlineOriginUpgrade(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")
	arch := net.machine("a1", "archive")
	arch.Archive, arch.Self.Archive = true, true

	// Origin initially serves text-only (Format=0, StructureLevel=0); archive mirrors it.
	desk.src.put("codex:archplain", "Plain then rich", 1000, "hello")
	desk.SyncLocal(ctx)
	arch.Round(ctx)
	laptop.Round(ctx)

	// Origin goes offline; laptop reads text-only copy from archive.
	desk.online = false
	if _, r, err := laptop.readAll("desk", "codex:archplain", 10); err != nil || r.From != "archive" || r.Format != 0 {
		t.Fatalf("read from archive = from=%q format=%d err=%v", r.From, r.Format, err)
	}

	// Second read while origin is still offline must NOT re-probe archive.
	net.reqMu.Lock()
	net.requests = nil
	net.reqMu.Unlock()
	if _, r, err := laptop.readAll("desk", "codex:archplain", 10); err != nil || r.From != "cache" {
		t.Fatalf("second offline read = from=%q err=%v", r.From, err)
	}
	net.reqMu.Lock()
	offReqs := append([]string(nil), net.requests...)
	net.reqMu.Unlock()
	if len(offReqs) != 0 {
		t.Fatalf("second offline read hit archive again: %v", offReqs)
	}

	// Origin upgrades in-place (same rev) to Format=1, StructureLevel=2 and comes back online.
	m := &desk.src.messages["codex:archplain"][0]
	m.Role = "assistant"
	m.Kind = "text"
	m.Structure = 2
	m.Calls = []Call{{Call: "c1", Tool: "edit", Files: []File{{Path: "/home/alice/b.go", Op: "change"}}}}
	s := desk.src.sessions["codex:archplain"]
	s.Structure = 2
	desk.src.sessions["codex:archplain"] = s
	if _, err := desk.Store.db.Exec(`UPDATE sessions SET structure = 2 WHERE node = 'd1' AND key = 'codex:archplain'`); err != nil {
		t.Fatal(err)
	}
	desk.online = true

	// Ordinary Read must NOT be suppressed by archive's probed entry: must upgrade from online origin!
	_, r, err := laptop.readAll("desk", "codex:archplain", 10)
	if err != nil || r.From != "peer" || r.Format != 1 || r.StructureLevel == nil || *r.StructureLevel != 2 {
		t.Fatalf("online origin upgrade after archive plain read = from=%q format=%d level=%v err=%v, want peer format=1 level=2",
			r.From, r.Format, r.StructureLevel, err)
	}
}
