package sessions

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestMigrateV2ToV3PreservesEverything(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sessions.db")
	now := func() time.Time { return time.UnixMilli(1700005000000) }

	// Build a realistic Schema 2 database with WAL/rollback tables, active copies,
	// orphaned old generations, gone/purged sessions, copy_structure, copy_meta,
	// pending_forget_peers, node_direct, archived_self, archive_cursors, and
	// export_* tables with sqlite_sequence > 0 and emptied (acked) export_log.
	dsn := (&url.URL{Scheme: "file", OmitHost: true, Path: filepath.ToSlash(path), RawQuery: "_pragma=busy_timeout(5000)"}).String()
	rawDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	v2DDL := `
CREATE TABLE meta (k TEXT PRIMARY KEY, v TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE sessions (
  node TEXT NOT NULL, key TEXT NOT NULL, rev INTEGER NOT NULL, deleted INTEGER NOT NULL DEFAULT 0,
  print TEXT NOT NULL DEFAULT '', agent TEXT NOT NULL DEFAULT '', title TEXT NOT NULL DEFAULT '',
  project TEXT NOT NULL DEFAULT '', project_path TEXT NOT NULL DEFAULT '', branch TEXT NOT NULL DEFAULT '',
  model TEXT NOT NULL DEFAULT '', created_at INTEGER NOT NULL DEFAULT 0, updated_at INTEGER NOT NULL DEFAULT 0,
  messages INTEGER NOT NULL DEFAULT 0, parent TEXT NOT NULL DEFAULT '', spawned INTEGER NOT NULL DEFAULT 0,
  archived INTEGER NOT NULL DEFAULT 0, app TEXT NOT NULL DEFAULT '', reader TEXT NOT NULL DEFAULT '',
  tool_calls INTEGER, tool_errors INTEGER, tokens TEXT NOT NULL DEFAULT 'null',
  files TEXT NOT NULL DEFAULT 'null', structure INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (node, key)
) WITHOUT ROWID;
CREATE TABLE nodes (
  node TEXT PRIMARY KEY, name TEXT NOT NULL DEFAULT '', epoch TEXT NOT NULL DEFAULT '',
  cursor INTEGER NOT NULL DEFAULT 0, synced_at INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;
CREATE TABLE content (
  node TEXT NOT NULL, key TEXT NOT NULL, gen INTEGER NOT NULL, rev INTEGER NOT NULL,
  complete INTEGER NOT NULL, fetched_at INTEGER NOT NULL, format INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (node, key)
) WITHOUT ROWID;
CREATE TABLE messages (
  node TEXT NOT NULL, key TEXT NOT NULL, gen INTEGER NOT NULL, id INTEGER NOT NULL,
  seq INTEGER NOT NULL, sidechain TEXT NOT NULL DEFAULT '', role TEXT NOT NULL DEFAULT '',
  ts INTEGER NOT NULL DEFAULT 0, text TEXT NOT NULL, truncated INTEGER NOT NULL DEFAULT 0,
  kind TEXT NOT NULL DEFAULT '', thinking TEXT NOT NULL DEFAULT '', calls TEXT NOT NULL DEFAULT 'null',
  usage TEXT NOT NULL DEFAULT 'null', model TEXT NOT NULL DEFAULT '', calls_dropped INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (node, key, gen, id)
) WITHOUT ROWID;
CREATE TABLE search_docs (rowid INTEGER PRIMARY KEY, node TEXT, key TEXT, gen INTEGER, id INTEGER, field TEXT, call INTEGER, text TEXT);
CREATE VIRTUAL TABLE search_fts USING fts5(text, content='search_docs', content_rowid='rowid', tokenize='trigram case_sensitive 0');
CREATE TABLE search_files (node TEXT, key TEXT, gen INTEGER, id INTEGER, call INTEGER, path TEXT, op TEXT, error INTEGER);
CREATE TABLE copy_structure (node TEXT NOT NULL, key TEXT NOT NULL, gen INTEGER NOT NULL, rev INTEGER NOT NULL, level INTEGER, PRIMARY KEY (node, key)) WITHOUT ROWID;
CREATE TABLE export_state (id INTEGER PRIMARY KEY CHECK (id = 1), since INTEGER, initial_rev INTEGER NOT NULL);
CREATE TABLE export_log (cursor INTEGER PRIMARY KEY AUTOINCREMENT, item TEXT NOT NULL);
CREATE TABLE export_scan (key TEXT PRIMARY KEY, rev INTEGER NOT NULL, g INTEGER NOT NULL, logged INTEGER NOT NULL, session TEXT NOT NULL, structured INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE export_messages (key TEXT NOT NULL, g INTEGER NOT NULL, seq INTEGER NOT NULL, role TEXT NOT NULL, ts INTEGER NOT NULL, print TEXT NOT NULL, structured INTEGER NOT NULL, PRIMARY KEY (key, g, seq)) WITHOUT ROWID;
` + archiveSchema
	if _, err := rawDB.Exec(v2DDL); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	if _, err := rawDB.Exec(`
		INSERT INTO meta(k,v) VALUES
		  ('schema','2'), ('search_schema','2'), ('search_output_schema','2'), ('archive_schema','3'),
		  ('epoch','e0123456789abcde'), ('feed_epoch','f0123456789abcde'), ('archive_seq','7');
		INSERT INTO nodes(node,name,epoch,cursor,synced_at) VALUES ('d1','desk','pe1',10,1700001000000);
		INSERT INTO node_direct(node,epoch,synced_at) VALUES ('d1','pe1',1700001000000);
		INSERT INTO archive_cursors(archive_node,epoch,cursor,synced_at) VALUES ('a1','ae1',55,1700002000000);
		INSERT INTO sessions(node,key,rev,deleted,agent,title,project,project_path,created_at,updated_at,messages,structure) VALUES
		  ('d1','claude:active',5,0,'claude','Active V2','core','/home/alice/core',1700000001000,1700000020000,20,2),
		  ('d1','claude:gone',4,0,'claude','Gone V2','core','/home/alice/core',1700000000500,1700000005000,1,2),
		  ('d1','claude:purged',6,1,'claude','','','',0,0,0,0);
		INSERT INTO session_state(node,key,gone,purged,archive_rev,node_epoch,copy_epoch,pending_forget,live_rev) VALUES
		  ('d1','claude:active',0,0,5,'pe1','pe1',0,5),
		  ('d1','claude:gone',1,0,6,'pe1','pe1',0,3),
		  ('d1','claude:purged',0,1,7,'pe1','',1,0);
		INSERT INTO pending_forget_peers(node,key,peer) VALUES ('d1','claude:purged','a1');
		INSERT INTO archived_self(node,key,rev,live_rev,node_epoch,agent,title,updated_at) VALUES
		  ('l1','claude:oldself',2,2,'selfe1','claude','Old Self',1700000000000);
		INSERT INTO content(node,key,gen,rev,complete,fetched_at,format) VALUES
		  ('d1','claude:active',2,5,1,1700001111000,1),
		  ('d1','claude:gone',1,3,1,1700001100000,1);
		INSERT INTO copy_structure(node,key,gen,rev,level) VALUES
		  ('d1','claude:active',2,5,2),
		  ('d1','claude:gone',1,3,2);
		INSERT INTO copy_meta(node,key,bytes,last_read_at) VALUES
		  ('d1','claude:active',999,1700001234000),
		  ('d1','claude:gone',111,1700001200000);
		INSERT INTO export_state(id,since,initial_rev) VALUES (1,1700000000000,3);
		INSERT INTO export_log(cursor,item) VALUES (42,'{"cursor":42}');
		DELETE FROM export_log;
		INSERT INTO export_scan(key,rev,g,logged,session,structured) VALUES ('claude:self1',3,1,1,'{}',2);
		INSERT INTO export_messages(key,g,seq,role,ts,print,structured) VALUES ('claude:self1',1,1,'user',1700000001000,'p1',2);
	`); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}

	// Insert 40 messages for active gen=2 (spans >1 chunk at targetChunkMessages=32),
	// plus orphaned gen=1 rows that MUST be dropped during migration.
	var wantMsgs []Message
	wantHash := ""
	for i := 1; i <= 40; i++ {
		m := Message{
			ID:       int64(i),
			Seq:      int64(i),
			Role:     "assistant",
			Time:     1700000000000 + int64(i)*1000,
			Text:     fmt.Sprintf("v2 message %02d payload", i),
			Kind:     "text",
			Thinking: fmt.Sprintf("thought %02d", i),
			Model:    "model-x",
			Usage:    &Usage{Input: int64(i * 10), Output: int64(i * 2)},
		}
		if i == 38 {
			m.Calls = []Call{{
				Call:   "c38",
				Tool:   "edit",
				Input:  "patch migrate_v3",
				Output: "migrated_output_sentinel",
				Files:  []File{{Path: "/home/alice/core/migrate.go", Op: "change"}},
			}}
		}
		wantMsgs = append(wantMsgs, m)
		wantHash = nextPrefixHash(wantHash, m)
		callsJSON, _ := json.Marshal(m.Calls)
		usageJSON, _ := json.Marshal(m.Usage)
		if _, err := rawDB.Exec(`
			INSERT INTO messages(node,key,gen,id,seq,sidechain,role,ts,text,truncated,kind,thinking,calls,usage,model,calls_dropped)
			VALUES ('d1','claude:active',2,?,?,?,?,?,?,?,?,?,?,?,?,0)`,
			m.ID, m.Seq, m.Sidechain, m.Role, m.Time, m.Text, m.Truncated, m.Kind, m.Thinking, string(callsJSON), string(usageJSON), m.Model); err != nil {
			rawDB.Close()
			t.Fatal(err)
		}
	}
	// Orphaned old gen=1 rows for claude:active and gone copy message.
	if _, err := rawDB.Exec(`
		INSERT INTO messages(node,key,gen,id,seq,role,ts,text,kind) VALUES
		  ('d1','claude:active',1,1,1,'user',1700000000000,'orphan old gen text','text'),
		  ('d1','claude:gone',1,1,1,'assistant',1700000005000,'retained gone copy body','text')`); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatal(err)
	}

	// Plant a stale leftover .v3.tmp file from a simulated prior crash.
	if err := os.WriteFile(path+".v3.tmp", []byte("corrupt partial temp"), 0o600); err != nil {
		t.Fatal(err)
	}

	st, err := OpenStore(path, now)
	if err != nil {
		t.Fatalf("OpenStore v2->v3 failed: %v", err)
	}
	defer st.Close()

	// Verify WAL mode, schema version 3, and cleanup of .v3.tmp and obsolete meta keys.
	var jmode, schemaVer string
	if err := st.db.QueryRow(`PRAGMA journal_mode`).Scan(&jmode); err != nil || strings.ToLower(jmode) != "wal" {
		t.Fatalf("journal_mode = %q (%v), want wal", jmode, err)
	}
	if err := st.db.QueryRow(`SELECT v FROM meta WHERE k='schema'`).Scan(&schemaVer); err != nil || schemaVer != "3" {
		t.Fatalf("meta.schema = %q (%v), want 3", schemaVer, err)
	}
	var obsolete int
	if err := st.db.QueryRow(`SELECT count(*) FROM meta WHERE k IN ('search_schema','search_output_schema')`).Scan(&obsolete); err != nil || obsolete != 0 {
		t.Fatalf("obsolete search meta keys remained: %d (%v)", obsolete, err)
	}
	if _, err := os.Stat(path + ".v3.tmp"); !os.IsNotExist(err) {
		t.Fatalf("leftover .v3.tmp not cleaned up: %v", err)
	}
	var oldTables int
	if err := st.db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE name IN ('messages','search_docs','search_fts')`).Scan(&oldTables); err != nil || oldTables != 0 {
		t.Fatalf("old tables still exist: %d (%v)", oldTables, err)
	}

	// Epochs preserved verbatim.
	if ep, err := st.Epoch(); err != nil || ep != "e0123456789abcde" {
		t.Fatalf("Epoch = %q (%v)", ep, err)
	}
	if fep, err := st.FeedEpoch(); err != nil || fep != "f0123456789abcde" {
		t.Fatalf("FeedEpoch = %q (%v)", fep, err)
	}

	// Orphaned gen=1 must be gone; active copy has 2 chunks (32 + 8), exact summary & preserved last_read_at.
	var orphanChunks, activeChunks, activeGrams int
	if err := st.db.QueryRow(`SELECT count(*) FROM message_chunks WHERE node='d1' AND key='claude:active' AND gen=1`).Scan(&orphanChunks); err != nil || orphanChunks != 0 {
		t.Fatalf("orphaned gen=1 chunks = %d (%v), want 0", orphanChunks, err)
	}
	if err := st.db.QueryRow(`SELECT count(*), COALESCE(SUM(gram_count), 0) FROM chunk_index WHERE node='d1' AND key='claude:active' AND gen=2`).Scan(&activeChunks, &activeGrams); err != nil || activeChunks != 2 || activeGrams <= 0 {
		t.Fatalf("migrated active chunk_index: chunks=%d grams=%d err=%v, want 2 chunks with >0 grams", activeChunks, activeGrams, err)
	}
	cp, ok, err := st.Cached(ctx, "d1", "claude:active")
	if err != nil || !ok || cp.gen != 2 || cp.Rev != 5 || !cp.Complete || cp.LastID != 40 || cp.MsgCount != 40 || cp.PrefixHash != wantHash || cp.StructureLevel == nil || *cp.StructureLevel != 2 || cp.Epoch != "pe1" {
		t.Fatalf("migrated Cached = %+v ok=%v err=%v (want hash %s)", cp, ok, err, wantHash)
	}
	var cmBytes, cmReadAt int64
	if err := st.db.QueryRow(`SELECT bytes, last_read_at FROM copy_meta WHERE node='d1' AND key='claude:active'`).Scan(&cmBytes, &cmReadAt); err != nil || cmBytes <= 0 || cmReadAt != 1700001234000 {
		t.Fatalf("migrated copy_meta = bytes:%d readAt:%d (%v)", cmBytes, cmReadAt, err)
	}

	// All 20 messages round-trip losslessly across pages.
	var gotMsgs []Message
	after := int64(0)
	for {
		pg, more, err := st.CachedMessages(ctx, "d1", "claude:active", cp, after, 7, PageBudget)
		if err != nil {
			t.Fatal(err)
		}
		gotMsgs = append(gotMsgs, pg...)
		if !more {
			break
		}
		after = pg[len(pg)-1].ID
	}
	if len(gotMsgs) != len(wantMsgs) {
		t.Fatalf("read %d messages, want %d", len(gotMsgs), len(wantMsgs))
	}
	for i := range wantMsgs {
		w, _ := json.Marshal(wantMsgs[i])
		g, _ := json.Marshal(gotMsgs[i])
		if string(w) != string(g) {
			t.Fatalf("message %d mismatch:\n got %s\nwant %s", i, g, w)
		}
	}

	// Search works on migrated active copy (text, thinking, call output, file) AND gone copy.
	for _, q := range []SearchQuery{
		{Terms: []string{"v2 message 14"}, Limit: 10},
		{Terms: []string{"thought 38"}, Limit: 10},
		{Terms: []string{"migrated_output_sentinel"}, Limit: 10},
		{File: "migrate.go", Limit: 10},
	} {
		q.Validate()
		r, held, err := st.SearchArchive(ctx, "d1", q, false)
		if err != nil || !held || r.Partial || len(r.Hits) != 1 {
			t.Fatalf("migrated search %+v: r=%+v held=%v err=%v", q, r, held, err)
		}
	}
	goneRes, held, err := st.SearchArchive(ctx, "d1", SearchQuery{Terms: []string{"retained gone copy"}, Limit: 10}, true)
	if err != nil || !held || goneRes.Partial || len(goneRes.Hits) != 1 || goneRes.Hits[0].Key != "claude:gone" {
		t.Fatalf("migrated gone search = %+v held=%v err=%v", goneRes, held, err)
	}

	// Purged, pending_forget_peers, node_direct, archived_self, archive_cursors preserved.
	if purged, err := st.IsPurged(ctx, "d1", "claude:purged"); err != nil || !purged {
		t.Fatalf("purged lost: %v %v", purged, err)
	}
	if pfs, err := st.PendingForgets(ctx); err != nil || len(pfs) != 1 || pfs[0].Peer != "a1" {
		t.Fatalf("pending forgets = %+v %v", pfs, err)
	}
	if cursors, err := st.ArchiveCursorNodes(ctx); err != nil || !slices.Equal(cursors, []string{"a1"}) {
		t.Fatalf("archive_cursors = %v %v", cursors, err)
	}
	if _, _, gone, ok, err := st.LookupAny(ctx, "l1", "claude:oldself"); err != nil || !ok || !gone {
		t.Fatalf("archived_self lost: gone=%v ok=%v err=%v", gone, ok, err)
	}

	// Export state + sqlite_sequence (42) preserved even though export_log was emptied by ack!
	if active, err := st.exportActive(ctx); err != nil || !active {
		t.Fatalf("export_state lost: %v %v", active, err)
	}
	res, err := st.db.Exec(`INSERT INTO export_log(item) VALUES ('{"cursor":43}')`)
	if err != nil {
		t.Fatal(err)
	}
	nextCursor, err := res.LastInsertId()
	if err != nil || nextCursor != 43 {
		t.Fatalf("next export_log cursor = %d (%v), want 43 (sqlite_sequence preserved)", nextCursor, err)
	}
}

func TestChunkFTSSearchComprehensive(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")
	arch := net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	// Build a multi-chunk session (45 messages -> 32 + 13 chunks) with 50 KiB call output (within 64 KiB archive cap),
	// 70 KiB call output (clamped at 64 KiB), 1-char & 2-char CJK, 1-2 char ASCII, NUL bytes, thinking, files.
	texts := make([]string, 45)
	for i := range texts {
		texts[i] = fmt.Sprintf("body line %02d", i+1)
	}
	desk.src.put("codex:rich", "Rich Archive", 50000, texts...)
	s := desk.src.sessions["codex:rich"]
	s.Structure = 2
	desk.src.sessions["codex:rich"] = s
	for i := range desk.src.messages["codex:rich"] {
		m := &desk.src.messages["codex:rich"][i]
		m.Role = "assistant"
		m.Kind = "text"
		m.Structure = 2
		m.Time = int64(10000 + (i+1)*100)
	}
	// Message 5 (chunk 1): thinking + 1-char CJK + 2-char CJK + short ASCII.
	desk.src.messages["codex:rich"][4].Thinking = "deeply pondering 猫 部署 js q"
	// Message 35 (chunk 2): 50 KiB call output + 70 KiB call output + NUL bytes + file ops.
	out50k := strings.Repeat("A", 48<<10) + "ARCHIVE_64K_TAIL_SENTINEL"
	out70k := strings.Repeat("B", 63<<10) + "WITHIN_64K_OK" + strings.Repeat("C", 4<<10) + "BEYOND_64K_CLAMPED"
	desk.src.messages["codex:rich"][34].Calls = []Call{
		{
			Call:   "c0",
			Tool:   "Bash",
			Input:  "run_big_output",
			Output: out50k,
			Files:  []File{{Path: `C:\Work\Repo\pkg\store.go`, Op: "change"}},
		},
		{
			Call:   "c1",
			Tool:   "Bash",
			Input:  "run_70k",
			Output: out70k,
			Error:  true,
		},
		{
			Call:   "c2",
			Tool:   "Read",
			Input:  "git diff -z",
			Output: "alpha\x00omega",
			Files:  []File{{Path: "/home/alice/repo/dir/", Op: "read"}},
		},
	}

	// Add two more sessions with interleaved timestamps to verify global newest-first ordering.
	desk.src.put("codex:inter1", "Inter 1", 40000, "shared_token early", "shared_token newest")
	desk.src.messages["codex:inter1"][0].Time = 11000
	desk.src.messages["codex:inter1"][0].Kind = "text"
	desk.src.messages["codex:inter1"][0].Structure = 2
	desk.src.messages["codex:inter1"][1].Time = 30000
	desk.src.messages["codex:inter1"][1].Kind = "text"
	desk.src.messages["codex:inter1"][1].Structure = 2
	si1 := desk.src.sessions["codex:inter1"]
	si1.Structure = 2
	desk.src.sessions["codex:inter1"] = si1

	desk.src.put("codex:inter2", "Inter 2", 45000, "shared_token mid")
	desk.src.messages["codex:inter2"][0].Time = 20000
	desk.src.messages["codex:inter2"][0].Kind = "text"
	desk.src.messages["codex:inter2"][0].Structure = 2
	si2 := desk.src.sessions["codex:inter2"]
	si2.Structure = 2
	desk.src.sessions["codex:inter2"] = si2

	// Push to archive over outbound push (64 KiB call fidelity!).
	desk.Round(ctx)

	// 0. Verify EXPLAIN QUERY PLAN drives chunk_index via chunk_fts + INTEGER PRIMARY KEY (no full node scan).
	wantGrams := queryGrams(SearchQuery{Terms: []string{"ARCHIVE_64K_TAIL_SENTINEL"}})
	planRows, err := arch.Store.db.Query(
		`EXPLAIN QUERY PLAN SELECT chunk_id, key, gen, first_id, min_ts, max_ts, flags FROM chunk_index WHERE chunk_id IN (SELECT rowid FROM chunk_fts WHERE chunk_fts MATCH ?) AND +node = ?`,
		strings.Join(wantGrams, " AND "), "d1")
	if err != nil {
		t.Fatal(err)
	}
	var planLines []string
	for planRows.Next() {
		var id, parent, notused int
		var detail string
		if err := planRows.Scan(&id, &parent, &notused, &detail); err != nil {
			planRows.Close()
			t.Fatal(err)
		}
		planLines = append(planLines, detail)
	}
	planRows.Close()
	planText := strings.Join(planLines, " | ")
	if !strings.Contains(planText, "chunk_fts") || !strings.Contains(planText, "INTEGER PRIMARY KEY") {
		t.Fatalf("unexpected chunk_fts query plan (want chunk_fts + INTEGER PRIMARY KEY): %s", planText)
	}

	// 1. Search 50 KiB call output beyond 4 KiB on Archive!
	r, held, err := arch.Store.SearchArchive(ctx, "d1", SearchQuery{Terms: []string{"ARCHIVE_64K_TAIL_SENTINEL"}, Limit: 10}, false)
	if err != nil || !held || r.Partial || len(r.Hits) != 1 || r.Hits[0].ID != 35 || r.Hits[0].Call == nil || *r.Hits[0].Call != 0 {
		t.Fatalf("50 KiB archive output search = %+v held=%v err=%v", r, held, err)
	}
	// 2. 64 KiB cap enforced: WITHIN_64K_OK matches, BEYOND_64K_CLAMPED does not.
	r, _, err = arch.Store.SearchArchive(ctx, "d1", SearchQuery{Terms: []string{"WITHIN_64K_OK"}, Errors: true, Limit: 10}, false)
	if err != nil || len(r.Hits) != 1 || r.Hits[0].Call == nil || *r.Hits[0].Call != 1 {
		t.Fatalf("within 64 KiB search = %+v err=%v", r, err)
	}
	r, _, err = arch.Store.SearchArchive(ctx, "d1", SearchQuery{Terms: []string{"BEYOND_64K_CLAMPED"}, Limit: 10}, false)
	if err != nil || len(r.Hits) != 0 {
		t.Fatalf("beyond 64 KiB should not match = %+v err=%v", r, err)
	}
	// 3. 1-char CJK, 2-char CJK, 1-2 char ASCII in thinking.
	for _, term := range []string{"猫", "部署", "js", "q"} {
		r, _, err = arch.Store.SearchArchive(ctx, "d1", SearchQuery{Terms: []string{term}, Limit: 10}, false)
		if err != nil || len(r.Hits) != 1 || r.Hits[0].ID != 5 {
			t.Fatalf("short/CJK term %q = %+v err=%v", term, r, err)
		}
	}
	// 4. Embedded NUL bytes: omega matches, alphaomega does not.
	r, _, err = arch.Store.SearchArchive(ctx, "d1", SearchQuery{Terms: []string{"omega"}, Tool: "Read", Limit: 10}, false)
	if err != nil || len(r.Hits) != 1 || r.Hits[0].ID != 35 {
		t.Fatalf("NUL omega = %+v err=%v", r, err)
	}
	r, _, err = arch.Store.SearchArchive(ctx, "d1", SearchQuery{Terms: []string{"alphaomega"}, Limit: 10}, false)
	if err != nil || len(r.Hits) != 0 {
		t.Fatalf("NUL bridge false match = %+v err=%v", r, err)
	}
	// 5. File matching: Windows drive case-fold, relative suffix, bare filename, trailing slash, non-matching suffix.
	for _, tc := range []struct {
		file, op string
		want     int
	}{
		{`././c:\Work\Repo\pkg\store.go`, "change", 1},
		{"pkg/store.go", "change", 1},
		{"store.go", "", 1},
		{"xstore.go", "", 0},
		{"dir/", "read", 1},
		{"", "read", 1},
	} {
		q := SearchQuery{File: tc.file, Op: tc.op, Limit: 10}
		q.Validate()
		r, _, err = arch.Store.SearchArchive(ctx, "d1", q, false)
		if err != nil || len(r.Hits) != tc.want {
			t.Fatalf("file=%q op=%q: got %d hits (%+v), want %d (err=%v)", tc.file, tc.op, len(r.Hits), r, tc.want, err)
		}
	}
	// 6. Interleaved timestamps across sessions: Limit=2 must return exact global newest-first [30000, 20000] + More=true!
	r, _, err = arch.Store.SearchArchive(ctx, "d1", SearchQuery{Terms: []string{"shared_token"}, Limit: 2}, false)
	if err != nil || !r.More || len(r.Hits) != 2 || r.Hits[0].Time != 30000 || r.Hits[1].Time != 20000 {
		t.Fatalf("interleaved top-2 = %+v err=%v", r, err)
	}
	// 7. Grouped --by-session with Limit=1 returns newest UpdatedAt session (inter2: 45000) + More=true!
	rg, _, err := arch.Store.SearchArchive(ctx, "d1", SearchQuery{Terms: []string{"shared_token"}, BySession: true, Limit: 1}, false)
	if err != nil || !rg.More || len(rg.Sessions) != 1 || rg.Sessions[0].Key != "codex:inter2" || rg.Sessions[0].Hits != 1 {
		t.Fatalf("grouped top-1 = %+v err=%v", rg, err)
	}

	// 8. Light node fetching from archive preserves full 50 KiB call output!
	desk.online = false
	laptop.Round(ctx)
	msgs, rd, err := laptop.readAll("desk", "codex:rich", 50)
	if err != nil || rd.From != "archive" || len(msgs) != 45 {
		t.Fatalf("laptop read from archive: len=%d from=%q err=%v", len(msgs), rd.From, err)
	}
	lr, _, err := laptop.Store.SearchCopies(ctx, "d1", SearchQuery{Terms: []string{"ARCHIVE_64K_TAIL_SENTINEL"}, Limit: 10})
	if err != nil || len(lr.Hits) != 1 || lr.Hits[0].ID != 35 {
		t.Fatalf("light node 50 KiB copy search = %+v err=%v", lr, err)
	}

	// 9. Boundary-chunk MissingReason precision: put a degraded message at ts=10500 and a valid message at ts=11500
	// in the same chunk; Since=11000 must NOT report missing structure, while Since=10000 MUST!
	desk.online = true
	desk.src.put("codex:bound", "Boundary", 12000, "old plain", "new structured")
	desk.src.messages["codex:bound"][0].Role = "assistant"
	desk.src.messages["codex:bound"][0].Time = 10500
	desk.src.messages["codex:bound"][0].Kind = "" // missing structure at 10500
	desk.src.messages["codex:bound"][1].Role = "assistant"
	desk.src.messages["codex:bound"][1].Time = 11500
	desk.src.messages["codex:bound"][1].Kind = "text"
	desk.src.messages["codex:bound"][1].Structure = 2
	desk.src.messages["codex:bound"][1].Calls = []Call{{Call: "cb", Tool: "Bash", Input: "ok"}}
	sb := desk.src.sessions["codex:bound"]
	sb.CreatedAt = 10000
	sb.Structure = 2
	desk.src.sessions["codex:bound"] = sb
	desk.Round(ctx)

	rAfter, _, err := arch.Store.SearchArchive(ctx, "d1", SearchQuery{Tool: "Bash", Since: 11000, Until: 12000, Project: "proj", Limit: 10}, false)
	if err != nil || rAfter.Partial {
		t.Fatalf("boundary Since=11000 should not be partial: %+v err=%v", rAfter, err)
	}
	rSpan, _, err := arch.Store.SearchArchive(ctx, "d1", SearchQuery{Tool: "Bash", Since: 10000, Until: 12000, Project: "proj", Limit: 10}, false)
	if err != nil || !rSpan.Partial || !strings.Contains(rSpan.Note, "message structure unavailable in 1 matching session(s)") {
		t.Fatalf("boundary Since=10000 should report missing structure: %+v err=%v", rSpan, err)
	}
}

func TestAppendDeltaArchivePushAllCases(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	// Record every POST /v1/archive/push/messages payload sent over the wire.
	var wireReqs []pushMessagesRequest
	origPost := desk.Post
	desk.Post = func(ctx context.Context, p Peer, path string, in, out any) error {
		if path == "/v1/archive/push/messages" {
			if req, ok := in.(pushMessagesRequest); ok {
				wireReqs = append(wireReqs, req)
			}
		}
		return origPost(ctx, p, path, in, out)
	}

	// Start with 40 messages -> 2 chunks (chunk 1: 32 msgs, chunk 2: 8 msgs).
	initial := make([]string, 40)
	for i := range initial {
		initial[i] = fmt.Sprintf("msg %02d", i+1)
	}
	desk.src.put("claude:delta", "Delta Session", 10000, initial...)
	sd := desk.src.sessions["claude:delta"]
	sd.Structure = 2
	desk.src.sessions["claude:delta"] = sd
	for i := range desk.src.messages["claude:delta"] {
		desk.src.messages["claude:delta"][i].Kind = "text"
		desk.src.messages["claude:delta"][i].Role = "assistant"
		desk.src.messages["claude:delta"][i].Structure = 2
	}
	desk.Round(ctx)

	chunkIDs := func() []int64 {
		rows, err := arch.Store.db.Query(`SELECT chunk_id FROM message_chunks WHERE node='d1' AND key='claude:delta' ORDER BY first_id ASC`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var ids []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatal(err)
			}
			ids = append(ids, id)
		}
		return ids
	}

	cp1, ok, err := arch.Store.Cached(ctx, "d1", "claude:delta")
	if err != nil || !ok || cp1.gen != 1 || cp1.LastID != 40 || cp1.MsgCount != 40 || cp1.PrefixHash == "" {
		t.Fatalf("initial push Cached = %+v ok=%v err=%v", cp1, ok, err)
	}
	ids1 := chunkIDs()
	if len(ids1) != 2 {
		t.Fatalf("initial chunk count = %d, want 2", len(ids1))
	}

	// --- Case (a): Append 3 new messages -> ONLY 3 messages transferred, gen stays 1, chunk 1 immutable, chunk 2 coalesced! ---
	wireReqs = nil
	for i := 41; i <= 43; i++ {
		desk.src.add("claude:delta", fmt.Sprintf("msg %02d", i))
		last := &desk.src.messages["claude:delta"][len(desk.src.messages["claude:delta"])-1]
		last.Kind = "text"
		last.Role = "assistant"
		last.Structure = 2
	}
	desk.Round(ctx)

	if len(wireReqs) != 1 || len(wireReqs[0].Messages) != 3 || wireReqs[0].Messages[0].ID != 41 ||
		wireReqs[0].AppendBaseGen != 1 || wireReqs[0].AppendAfterID != 40 || wireReqs[0].AppendBaseHash != cp1.PrefixHash {
		t.Fatalf("Case (a) delta wire reqs = %+v", wireReqs)
	}
	cp2, _, err := arch.Store.Cached(ctx, "d1", "claude:delta")
	if err != nil || cp2.gen != 1 || cp2.LastID != 43 || cp2.MsgCount != 43 || cp2.PrefixHash == cp1.PrefixHash {
		t.Fatalf("Case (a) Cached = %+v err=%v", cp2, err)
	}
	ids2 := chunkIDs()
	if len(ids2) != 2 || ids2[0] != ids1[0] {
		t.Fatalf("Case (a) chunk 1 should be untouched and chunk 2 coalesced: before=%v after=%v", ids1, ids2)
	}

	// Append 1 message at a time 10 times (44..53) -> coalescing prevents 1-message chunk explosion!
	for i := 44; i <= 53; i++ {
		desk.src.add("claude:delta", fmt.Sprintf("msg %02d", i))
		last := &desk.src.messages["claude:delta"][len(desk.src.messages["claude:delta"])-1]
		last.Kind = "text"
		last.Role = "assistant"
		last.Structure = 2
		desk.Round(ctx)
	}
	idsCoal := chunkIDs()
	// Chunk 1 has 32 msgs (untouched), chunk 2 coalesced up to 16 -> sealed at 16 (msg 33..48),
	// chunk 3 has msgs 49..53 (5 msgs). Total 3 chunks instead of 12!
	if len(idsCoal) > 3 || idsCoal[0] != ids1[0] {
		t.Fatalf("sequential 1-msg appends did not coalesce: chunkIDs=%v", idsCoal)
	}
	cpCoal, _, _ := arch.Store.Cached(ctx, "d1", "claude:delta")
	if cpCoal.gen != 1 || cpCoal.MsgCount != 53 || cpCoal.LastID != 53 {
		t.Fatalf("after sequential appends Cached = %+v", cpCoal)
	}

	// --- Case (b): Metadata-only revision bump -> 0 messages transferred, 0 chunk writes, Format/Level preserved! ---
	wireReqs = nil
	sd = desk.src.sessions["claude:delta"]
	sd.Title = "Delta Session Renamed"
	desk.src.sessions["claude:delta"] = sd
	desk.Round(ctx)

	if len(wireReqs) != 1 || len(wireReqs[0].Messages) != 0 || wireReqs[0].AppendBaseGen != 1 || wireReqs[0].AppendAfterID != 53 {
		t.Fatalf("Case (b) metadata-only bump wire reqs = %+v", wireReqs)
	}
	idsBump := chunkIDs()
	if !slices.Equal(idsBump, idsCoal) {
		t.Fatalf("Case (b) metadata-only bump rewrote chunks: %v -> %v", idsCoal, idsBump)
	}
	cpBump, _, _ := arch.Store.Cached(ctx, "d1", "claude:delta")
	if cpBump.gen != 1 || cpBump.Rev <= cpCoal.Rev || cpBump.Format != 1 || cpBump.StructureLevel == nil || *cpBump.StructureLevel != 2 {
		t.Fatalf("Case (b) Cached after metadata bump = %+v", cpBump)
	}

	// --- Case (c): Prefix mutation (editing message #2) -> falls back to full gen+1 replacement! ---
	wireReqs = nil
	desk.src.messages["claude:delta"][1].Text = "msg 02 EDITED"
	sd = desk.src.sessions["claude:delta"]
	sd.Stamp += ":edited"
	desk.src.sessions["claude:delta"] = sd
	desk.Round(ctx)

	if len(wireReqs) != 1 || wireReqs[0].AppendBaseGen != 0 || wireReqs[0].AppendBaseHash != "" || len(wireReqs[0].Messages) != 53 {
		t.Fatalf("Case (c) prefix mutation should fall back to full push: %+v", wireReqs)
	}
	cpMut, _, _ := arch.Store.Cached(ctx, "d1", "claude:delta")
	if cpMut.gen != 2 || cpMut.MsgCount != 53 {
		t.Fatalf("Case (c) Cached = %+v, want gen=2", cpMut)
	}
	pgCheck, err := arch.ArchiveMessages(ctx, "d1", "claude:delta", 0, 5)
	if err != nil || len(pgCheck.Messages) < 2 || pgCheck.Messages[1].Text != "msg 02 EDITED" {
		t.Fatalf("Case (c) edited message not replaced: %+v %v", pgCheck, err)
	}

	// --- Case (d): Multi-page append delta (both successful AND aborted!) ---
	// First test aborted multi-page append delta directly via AcceptPushMessages:
	feedEpoch, _ := desk.Store.FeedEpoch()
	caller := Peer{ID: "d1", Name: "desk", Protocol: 1}
	lvl := 2
	// Advance rev on archive by adding 8 large messages (~1.44 MiB > PageBudget 1 MiB -> 2 pages)
	// locally and syncing feed only.
	for i := 54; i <= 61; i++ {
		desk.src.add("claude:delta", strings.Repeat("M", 180_000))
		last := &desk.src.messages["claude:delta"][len(desk.src.messages["claude:delta"])-1]
		last.Kind = "text"
		last.Role = "assistant"
		last.Structure = 2
	}
	desk.SyncLocal(ctx)
	feedPg, _ := desk.LocalChanges(ctx, 0, MaxPage)
	// Push only feed changes (revisions after archive's cursor).
	archFeed, _ := arch.Store.Feed(ctx, "d1")
	var newChanges []Change
	for _, c := range feedPg.Changes {
		if c.Rev > archFeed.Cursor {
			newChanges = append(newChanges, c)
		}
	}
	if _, err := arch.AcceptPushSessions(ctx, caller, pushSessionsRequest{Epoch: feedEpoch, After: archFeed.Cursor, Changes: newChanges}); err != nil {
		t.Fatal(err)
	}
	_, latestRev, _, _ := desk.Store.Lookup(ctx, "d1", "claude:delta")

	// Send page 0 of a multi-page append delta (staged under negative gen = -2).
	r0, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:delta", Page: 0, Epoch: feedEpoch, Rev: latestRev, Format: 1, StructureLevel: &lvl,
		Messages:       []Message{{ID: 54, Seq: 54, Role: "assistant", Kind: "text", Text: "aborted_staged_delta_sentinel"}},
		More:           true,
		AppendBaseGen:  cpMut.gen,
		AppendAfterID:  cpMut.LastID,
		AppendBaseHash: cpMut.PrefixHash,
	})
	if err != nil || r0.Done || r0.Gen >= 0 {
		t.Fatalf("Case (d) stage multi-page append = %+v, %v (want negative Gen)", r0, err)
	}
	// Concurrent reader of active gen=2 must NOT see staged delta message 54!
	pgBeforeAbort, err := arch.ArchiveMessages(ctx, "d1", "claude:delta", 50, 10)
	if err != nil || len(pgBeforeAbort.Messages) != 3 || pgBeforeAbort.Messages[len(pgBeforeAbort.Messages)-1].ID != 53 {
		t.Fatalf("Case (d) active reader saw staged delta: %+v, %v", pgBeforeAbort, err)
	}
	// Abort with empty continuation page -> must reject with ErrFeedChanged and clean all negative-gen rows + chunk_fts!
	_, err = arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:delta", Page: 1, Gen: r0.Gen, Epoch: feedEpoch, Rev: latestRev, Format: 1, StructureLevel: &lvl,
		Messages:       []Message{},
		More:           false,
		AppendBaseGen:  cpMut.gen,
		AppendAfterID:  cpMut.LastID,
		AppendBaseHash: cpMut.PrefixHash,
	})
	if !errors.Is(err, ErrFeedChanged) {
		t.Fatalf("Case (d) abort err = %v, want ErrFeedChanged", err)
	}
	var negLeft int
	if err := arch.Store.db.QueryRow(`
		SELECT (SELECT count(*) FROM message_chunks WHERE gen < 0) +
		       (SELECT count(*) FROM chunk_index WHERE gen < 0) +
		       (SELECT count(*) FROM search_files WHERE gen < 0)`).Scan(&negLeft); err != nil || negLeft != 0 {
		t.Fatalf("Case (d) aborted delta left %d negative-gen rows (%v)", negLeft, err)
	}
	var staleFTS int
	abortedGrams := strings.Join(queryGrams(SearchQuery{Terms: []string{"aborted_staged_delta_sentinel"}}), " AND ")
	if err := arch.Store.db.QueryRow(`SELECT count(*) FROM chunk_fts WHERE chunk_fts MATCH ?`, abortedGrams).Scan(&staleFTS); err != nil || staleFTS != 0 {
		t.Fatalf("Case (d) aborted delta left %d chunk_fts hits (%v)", staleFTS, err)
	}
	// Active gen=2 is untouched!
	cpAfterAbort, _, _ := arch.Store.Cached(ctx, "d1", "claude:delta")
	if cpAfterAbort.gen != cpMut.gen || cpAfterAbort.LastID != 53 || cpAfterAbort.PrefixHash != cpMut.PrefixHash {
		t.Fatalf("Case (d) aborted delta altered active copy: %+v", cpAfterAbort)
	}

	// Now let desk perform the REAL multi-page append delta push (> PageBudget across 8 messages -> 2 pages)!
	wireReqs = nil
	desk.Round(ctx)
	if len(wireReqs) != 2 || wireReqs[0].Page != 0 || !wireReqs[0].More || wireReqs[0].AppendBaseGen != cpMut.gen ||
		wireReqs[1].Page != 1 || wireReqs[1].More || wireReqs[1].Gen >= 0 || wireReqs[1].AppendBaseGen != cpMut.gen {
		t.Fatalf("Case (d) multi-page delta wire reqs = %+v", wireReqs)
	}
	cpMulti, _, _ := arch.Store.Cached(ctx, "d1", "claude:delta")
	if cpMulti.gen != cpMut.gen || cpMulti.LastID != 61 || cpMulti.MsgCount != 61 {
		t.Fatalf("Case (d) committed multi-page delta Cached = %+v", cpMulti)
	}
	if err := arch.Store.db.QueryRow(`SELECT count(*) FROM message_chunks WHERE gen < 0`).Scan(&negLeft); err != nil || negLeft != 0 {
		t.Fatalf("Case (d) committed multi-page delta left %d negative-gen rows", negLeft)
	}

	// --- Case (e): Rolling upgrade against an older archive build (omits have_prefix_hash in /v1/archive/push/state) ---
	origFetch := desk.Fetch
	desk.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if err := origFetch(ctx, p, path, out); err != nil {
			return err
		}
		if strings.HasPrefix(path, "/v1/archive/push/state") {
			if st, ok := out.(*pushStateReply); ok {
				for i := range st.Candidates {
					st.Candidates[i].HaveGen = 0
					st.Candidates[i].HaveLastID = 0
					st.Candidates[i].HavePrefixHash = ""
				}
			}
		}
		return nil
	}
	wireReqs = nil
	desk.src.add("claude:delta", "msg 62 rolling upgrade")
	last := &desk.src.messages["claude:delta"][len(desk.src.messages["claude:delta"])-1]
	last.Kind = "text"
	last.Role = "assistant"
	last.Structure = 2
	desk.Round(ctx)

	if len(wireReqs) == 0 || wireReqs[0].AppendBaseGen != 0 || wireReqs[0].AppendAfterID != 0 || wireReqs[0].AppendBaseHash != "" || wireReqs[0].Messages[0].ID != 1 {
		t.Fatalf("Case (e) old archive build MUST receive full page=0 starting at ID 1, got %+v", wireReqs)
	}
	cpRoll, _, _ := arch.Store.Cached(ctx, "d1", "claude:delta")
	if cpRoll.gen != cpMulti.gen+1 || cpRoll.MsgCount != 62 || cpRoll.LastID != 62 {
		t.Fatalf("Case (e) rolling upgrade Cached = %+v", cpRoll)
	}
}

func TestHonestCopyMetaAndCachedAroundMultiChunk(t *testing.T) {
	desk, laptop, net := pair(t)

	// 200 messages across 7 chunks (at targetChunkMessages=32), with files on every 10th message.
	texts := make([]string, 200)
	for i := range texts {
		texts[i] = fmt.Sprintf("chunked message %03d", i+1)
	}
	desk.src.put("codex:long", "Long Multi-Chunk", 50000, texts...)
	sl := desk.src.sessions["codex:long"]
	sl.Structure = 2
	desk.src.sessions["codex:long"] = sl
	for i := range desk.src.messages["codex:long"] {
		m := &desk.src.messages["codex:long"][i]
		m.Role = "assistant"
		m.Kind = "text"
		m.Structure = 2
		m.Time = int64(1000 + (i+1)*10)
		if (i+1)%10 == 0 {
			m.Calls = []Call{{
				Call:  fmt.Sprintf("c%d", i+1),
				Tool:  "edit",
				Input: "patch",
				Files: []File{{Path: fmt.Sprintf("/home/alice/repo/file_%03d.go", i+1), Op: "change"}},
			}}
		}
	}
	net.sync()

	got, _, err := laptop.readAll("desk", "codex:long", 500)
	if err != nil || len(got) != 200 {
		t.Fatalf("readAll 200 msgs: len=%d err=%v", len(got), err)
	}

	// Verify honest copy_meta.bytes matches exact formula across message_chunks + chunk_index + search_files.
	var storedMetaBytes, exactFormula, chunkCount int64
	if err := laptop.Store.db.QueryRow(`SELECT bytes FROM copy_meta WHERE node='d1' AND key='codex:long'`).Scan(&storedMetaBytes); err != nil {
		t.Fatal(err)
	}
	if err := laptop.Store.db.QueryRow(`SELECT count(*) FROM chunk_index WHERE node='d1' AND key='codex:long'`).Scan(&chunkCount); err != nil || chunkCount != 7 {
		t.Fatalf("chunk_index count = %d (%v), want 7", chunkCount, err)
	}
	if err := laptop.Store.db.QueryRow(`
		SELECT COALESCE((SELECT SUM(length(data) + 64) FROM message_chunks WHERE node='d1' AND key='codex:long'), 0)
		     + COALESCE((SELECT SUM(gram_count * 2 + 64) FROM chunk_index WHERE node='d1' AND key='codex:long'), 0)
		     + COALESCE((SELECT COUNT(*) * 80 FROM search_files WHERE node='d1' AND key='codex:long'), 0)`).Scan(&exactFormula); err != nil {
		t.Fatal(err)
	}
	if storedMetaBytes != exactFormula || storedMetaBytes <= 0 {
		t.Fatalf("copy_meta.bytes = %d, exactFormula = %d", storedMetaBytes, exactFormula)
	}

	// Test bounded Around chunk-span optimization on offline cached copy across start, middle, multi-chunk before, end, past-end, and before=0!
	desk.online = false
	for _, tc := range []struct {
		name      string
		id        int64
		before    int
		after     int
		wantFirst int64
		wantLast  int64
		hasBefore bool
		moved     bool
		wantNext  int64
	}{
		{"near-start", 3, 5, 2, 1, 5, false, false, 5},
		{"middle-chunk", 150, 8, 2, 142, 152, true, false, 152},
		{"middle-multi-chunk-before", 150, 40, 2, 110, 152, true, false, 152},
		{"middle-before0", 150, 0, 0, 150, 150, true, false, 150},
		{"near-end", 199, 3, 5, 196, 200, true, false, 0},
		{"past-end", 999, 2, 1, 199, 200, true, true, 0},
		{"past-end-before0", 999, 0, 0, 200, 200, true, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rd, err := laptop.Around(ctx, "desk", "codex:long", tc.id, tc.before, tc.after, nil)
			if err != nil {
				t.Fatalf("Around error: %v", err)
			}
			if len(rd.Messages) == 0 || rd.Messages[0].ID != tc.wantFirst || rd.Messages[len(rd.Messages)-1].ID != tc.wantLast ||
				rd.HasBefore != tc.hasBefore || rd.Moved != tc.moved || rd.Next != tc.wantNext {
				t.Fatalf("Around(%d,%d,%d) = first:%d last:%d hasBefore:%v moved:%v next:%d, want %+v",
					tc.id, tc.before, tc.after, rd.Messages[0].ID, rd.Messages[len(rd.Messages)-1].ID, rd.HasBefore, rd.Moved, rd.Next, tc)
			}
		})
	}

	// Evicting the copy cleans message_chunks, chunk_index, chunk_fts, and search_files completely.
	freed, evicted, err := laptop.Store.EvictOneCopy(ctx, "d1", "codex:long")
	if err != nil || !evicted || freed != exactFormula {
		t.Fatalf("EvictOneCopy = freed:%d evicted:%v err:%v (want %d)", freed, evicted, err, exactFormula)
	}
	var left int
	if err := laptop.Store.db.QueryRow(`
		SELECT (SELECT count(*) FROM message_chunks) +
		       (SELECT count(*) FROM chunk_index) +
		       (SELECT count(*) FROM search_files) +
		       (SELECT count(*) FROM copy_meta)`).Scan(&left); err != nil || left != 0 {
		t.Fatalf("eviction left %d rows (%v)", left, err)
	}
	var ftsLeft int
	evictGrams := strings.Join(queryGrams(SearchQuery{Terms: []string{"chunked message 150"}}), " AND ")
	if err := laptop.Store.db.QueryRow(`SELECT count(*) FROM chunk_fts WHERE chunk_fts MATCH ?`, evictGrams).Scan(&ftsLeft); err != nil || ftsLeft != 0 {
		t.Fatalf("eviction left %d chunk_fts rows (%v)", ftsLeft, err)
	}
}

func TestMigrateV3CopyEpochPreservationAndWALCheckpoint(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sessions.db")
	now := func() time.Time { return time.UnixMilli(1700009000000) }

	dsn := (&url.URL{Scheme: "file", OmitHost: true, Path: filepath.ToSlash(path), RawQuery: "_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"}).String()
	rawDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	v2DDL := `
CREATE TABLE meta (k TEXT PRIMARY KEY, v TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE sessions (
  node TEXT NOT NULL, key TEXT NOT NULL, rev INTEGER NOT NULL, deleted INTEGER NOT NULL DEFAULT 0,
  print TEXT NOT NULL DEFAULT '', agent TEXT NOT NULL DEFAULT '', title TEXT NOT NULL DEFAULT '',
  project TEXT NOT NULL DEFAULT '', project_path TEXT NOT NULL DEFAULT '', branch TEXT NOT NULL DEFAULT '',
  model TEXT NOT NULL DEFAULT '', created_at INTEGER NOT NULL DEFAULT 0, updated_at INTEGER NOT NULL DEFAULT 0,
  messages INTEGER NOT NULL DEFAULT 0, parent TEXT NOT NULL DEFAULT '', spawned INTEGER NOT NULL DEFAULT 0,
  archived INTEGER NOT NULL DEFAULT 0, app TEXT NOT NULL DEFAULT '', reader TEXT NOT NULL DEFAULT '',
  tool_calls INTEGER, tool_errors INTEGER, tokens TEXT NOT NULL DEFAULT 'null',
  files TEXT NOT NULL DEFAULT 'null', structure INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (node, key)
) WITHOUT ROWID;
CREATE TABLE nodes (
  node TEXT PRIMARY KEY, name TEXT NOT NULL DEFAULT '', epoch TEXT NOT NULL DEFAULT '',
  cursor INTEGER NOT NULL DEFAULT 0, synced_at INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;
CREATE TABLE content (
  node TEXT NOT NULL, key TEXT NOT NULL, gen INTEGER NOT NULL, rev INTEGER NOT NULL,
  complete INTEGER NOT NULL, fetched_at INTEGER NOT NULL, format INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (node, key)
) WITHOUT ROWID;
CREATE TABLE messages (
  node TEXT NOT NULL, key TEXT NOT NULL, gen INTEGER NOT NULL, id INTEGER NOT NULL,
  seq INTEGER NOT NULL, sidechain TEXT NOT NULL DEFAULT '', role TEXT NOT NULL DEFAULT '',
  ts INTEGER NOT NULL DEFAULT 0, text TEXT NOT NULL, truncated INTEGER NOT NULL DEFAULT 0,
  kind TEXT NOT NULL DEFAULT '', thinking TEXT NOT NULL DEFAULT '', calls TEXT NOT NULL DEFAULT 'null',
  usage TEXT NOT NULL DEFAULT 'null', model TEXT NOT NULL DEFAULT '', calls_dropped INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (node, key, gen, id)
) WITHOUT ROWID;
CREATE TABLE copy_structure (node TEXT NOT NULL, key TEXT NOT NULL, gen INTEGER NOT NULL, rev INTEGER NOT NULL, level INTEGER, PRIMARY KEY (node, key)) WITHOUT ROWID;
CREATE TABLE export_state (id INTEGER PRIMARY KEY CHECK (id = 1), since INTEGER, initial_rev INTEGER NOT NULL);
CREATE TABLE export_log (cursor INTEGER PRIMARY KEY AUTOINCREMENT, item TEXT NOT NULL);
CREATE TABLE export_scan (key TEXT PRIMARY KEY, rev INTEGER NOT NULL, g INTEGER NOT NULL, logged INTEGER NOT NULL, session TEXT NOT NULL, structured INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE export_messages (key TEXT NOT NULL, g INTEGER NOT NULL, seq INTEGER NOT NULL, role TEXT NOT NULL, ts INTEGER NOT NULL, print TEXT NOT NULL, structured INTEGER NOT NULL, PRIMARY KEY (key, g, seq)) WITHOUT ROWID;
` + archiveSchema
	if _, err := rawDB.Exec(v2DDL); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	// Three non-gone copies in oldDB:
	// - claude:keep_blank has a copy_meta row (even with last_read_at = 0) and copy_epoch = '' -> MUST preserve copy_epoch = ''!
	// - claude:backfill_state has NO copy_meta row and copy_epoch = '' in session_state -> MUST backfill copy_epoch = 'pe1'!
	// - claude:backfill_missing has NO copy_meta row and NO session_state row -> MUST backfill copy_epoch = 'pe1'!
	if _, err := rawDB.Exec(`
		INSERT INTO meta(k,v) VALUES ('schema','2'), ('archive_schema','3'), ('epoch','ee11223344556677');
		INSERT INTO nodes(node,name,epoch,cursor,synced_at) VALUES ('d1','desk','pe1',10,1700001000000);
		INSERT INTO sessions(node,key,rev,deleted,agent,title,updated_at,messages,structure) VALUES
		  ('d1','claude:keep_blank',1,0,'claude','Keep Blank',1700001000000,1,2),
		  ('d1','claude:backfill_state',2,0,'claude','Backfill State',1700002000000,1,2),
		  ('d1','claude:backfill_missing',3,0,'claude','Backfill Missing',1700003000000,1,2);
		INSERT INTO content(node,key,gen,rev,complete,fetched_at,format) VALUES
		  ('d1','claude:keep_blank',1,1,1,1700001000000,1),
		  ('d1','claude:backfill_state',1,2,1,1700002000000,1),
		  ('d1','claude:backfill_missing',1,3,1,1700003000000,1);
		INSERT INTO copy_meta(node,key,bytes,last_read_at) VALUES
		  ('d1','claude:keep_blank',123,0);
		INSERT INTO session_state(node,key,gone,purged,archive_rev,node_epoch,copy_epoch,pending_forget,live_rev) VALUES
		  ('d1','claude:keep_blank',0,0,1,'pe1','',0,1),
		  ('d1','claude:backfill_state',0,0,2,'pe1','',0,2);
		INSERT INTO messages(node,key,gen,id,seq,role,ts,text,kind) VALUES
		  ('d1','claude:keep_blank',1,1,1,'assistant',1700001000000,'hello blank epoch','text'),
		  ('d1','claude:backfill_state',1,1,1,'assistant',1700002000000,'hello backfill state','text'),
		  ('d1','claude:backfill_missing',1,1,1,'assistant',1700003000000,'hello backfill missing','text');
	`); err != nil {
		rawDB.Close()
		t.Fatal(err)
	}

	// Open a separate read-only connection holding a snapshot on the WAL DB so
	// PRAGMA wal_checkpoint(TRUNCATE) reports busy != 0 and migration refuses to swap!
	roDSN := (&url.URL{Scheme: "file", OmitHost: true, Path: filepath.ToSlash(path), RawQuery: "mode=ro&_pragma=busy_timeout(100)"}).String()
	roDB, err := sql.Open("sqlite", roDSN)
	if err != nil {
		rawDB.Close()
		t.Fatal(err)
	}
	roTx, err := roDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		roDB.Close()
		rawDB.Close()
		t.Fatal(err)
	}
	var dummy int
	if err := roTx.QueryRow(`SELECT count(*) FROM sessions`).Scan(&dummy); err != nil {
		roTx.Rollback()
		roDB.Close()
		rawDB.Close()
		t.Fatal(err)
	}
	// Write one more WAL frame after roTx started its read snapshot so TRUNCATE checkpoint is blocked.
	if _, err := rawDB.Exec(`UPDATE sessions SET title = 'Keep Blank Updated' WHERE key = 'claude:keep_blank'`); err != nil {
		roTx.Rollback()
		roDB.Close()
		rawDB.Close()
		t.Fatal(err)
	}
	rawDB.Close()

	if badSt, err := OpenStore(path, now); err == nil {
		badSt.Close()
		roTx.Rollback()
		roDB.Close()
		t.Fatal("expected migrateV3 to fail when WAL checkpoint is busy, but it succeeded")
	}
	roTx.Rollback()
	roDB.Close()

	// Now retry OpenStore cleanly -> succeeds and preserves copy_epoch rules!
	st, err := OpenStore(path, now)
	if err != nil {
		t.Fatalf("OpenStore retry after releasing WAL reader failed: %v", err)
	}
	defer st.Close()

	for _, tc := range []struct {
		key       string
		wantEpoch string
	}{
		{"claude:keep_blank", ""},
		{"claude:backfill_state", "pe1"},
		{"claude:backfill_missing", "pe1"},
	} {
		var got string
		if err := st.db.QueryRow(`SELECT copy_epoch FROM session_state WHERE node='d1' AND key=?`, tc.key).Scan(&got); err != nil {
			t.Fatalf("query copy_epoch for %s: %v", tc.key, err)
		}
		if got != tc.wantEpoch {
			t.Fatalf("%s copy_epoch = %q, want %q", tc.key, got, tc.wantEpoch)
		}
	}
}

func TestAppendDeltaStructureLevelUpgrade(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	var wireReqs []pushMessagesRequest
	origPost := desk.Post
	desk.Post = func(ctx context.Context, p Peer, path string, in, out any) error {
		if path == "/v1/archive/push/messages" {
			if req, ok := in.(pushMessagesRequest); ok {
				wireReqs = append(wireReqs, req)
			}
		}
		return origPost(ctx, p, path, in, out)
	}

	// Initial session at Structure = 1 (calls without file records).
	desk.src.put("claude:up", "Upgrade Structure", 10000, "ran tool")
	s := desk.src.sessions["claude:up"]
	s.Structure = 1
	desk.src.sessions["claude:up"] = s
	desk.src.messages["claude:up"][0].Role = "assistant"
	desk.src.messages["claude:up"][0].Kind = "text"
	desk.src.messages["claude:up"][0].Structure = 1
	desk.src.messages["claude:up"][0].Calls = []Call{{Call: "c1", Tool: "Bash", Input: "ls"}}
	desk.Round(ctx)

	cp1, ok, err := arch.Store.Cached(ctx, "d1", "claude:up")
	if err != nil || !ok || cp1.gen != 1 || cp1.StructureLevel == nil || *cp1.StructureLevel != 1 {
		t.Fatalf("initial copy = %+v ok=%v err=%v, want level=1", cp1, ok, err)
	}
	// --file search MUST report missing file records while copy is at StructureLevel = 1.
	qFile := SearchQuery{File: "anything.go", Limit: 10}
	qFile.Validate()
	rBefore, _, err := arch.Store.SearchArchive(ctx, "d1", qFile, false)
	if err != nil || !rBefore.Partial || !strings.Contains(rBefore.Note, "file records unavailable") {
		t.Fatalf("level=1 file search should report missing file records: %+v err=%v", rBefore, err)
	}

	// Upgrade session on origin from Structure 1 -> 2 WITHOUT changing message JSON
	// (Message.Structure is json:"-", so prefixHash is identical; real Wake includes
	// structure_format in Session.Stamp, which bumps the feed revision).
	wireReqs = nil
	s = desk.src.sessions["claude:up"]
	s.Structure = 2
	s.Stamp += ":structure=2"
	desk.src.sessions["claude:up"] = s
	desk.src.messages["claude:up"][0].Structure = 2
	desk.Round(ctx)

	if len(wireReqs) != 1 || wireReqs[0].AppendBaseGen != 1 || len(wireReqs[0].Messages) != 0 ||
		wireReqs[0].StructureLevel == nil || *wireReqs[0].StructureLevel != 2 {
		t.Fatalf("expected append-delta level upgrade with 0 messages, got %+v", wireReqs)
	}
	cp2, ok, err := arch.Store.Cached(ctx, "d1", "claude:up")
	if err != nil || !ok || cp2.gen != 1 || cp2.StructureLevel == nil || *cp2.StructureLevel != 2 {
		t.Fatalf("upgraded copy = %+v ok=%v err=%v, want gen=1 level=2", cp2, ok, err)
	}
	// --file search MUST stop reporting missing file records!
	rAfter, _, err := arch.Store.SearchArchive(ctx, "d1", qFile, false)
	if err != nil || rAfter.Partial {
		t.Fatalf("level=2 file search should NOT be partial: %+v err=%v", rAfter, err)
	}
}

func TestCopyRawBytesExactMaxCopyBytesAlignment(t *testing.T) {
	origMaxCopyBytes := maxCopyBytes
	defer func() { maxCopyBytes = origMaxCopyBytes }()

	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	archAppend := net.machine("a1", "archive-append")
	archFull := net.machine("a2", "archive-full")

	// Start with 40 messages (2 chunks: 32 + 8, so SUM(raw_bytes) differs from
	// exact SUM(MessageSize) by +2 bytes across the two chunks).
	initial := make([]string, 40)
	for i := range initial {
		initial[i] = fmt.Sprintf("budget-msg-%02d", i+1)
	}
	desk.src.put("claude:budget", "Budget Alignment", 10000, initial...)
	sb := desk.src.sessions["claude:budget"]
	sb.Structure = 2
	desk.src.sessions["claude:budget"] = sb
	var sum40 int
	for i := range desk.src.messages["claude:budget"] {
		m := &desk.src.messages["claude:budget"][i]
		m.Role = "assistant"
		m.Kind = "text"
		m.Structure = 2
		sum40 += MessageSize(clampArchiveMessage(*m))
	}

	// Push 1..40 to archAppend with a generous budget first.
	setOneWayArchive(net, archAppend)
	desk.Round(ctx)

	cp40, ok, err := archAppend.Store.Cached(ctx, "d1", "claude:budget")
	if err != nil || !ok || cp40.MsgCount != 40 || !cp40.Complete {
		t.Fatalf("initial 40-msg copy = %+v ok=%v err=%v", cp40, ok, err)
	}
	rawBytes, err := archAppend.Store.copyRawBytes(ctx, "d1", "claude:budget", cp40.gen)
	if err != nil || int(rawBytes) != sum40 {
		t.Fatalf("copyRawBytes = %d (%v), want exact sum40 = %d", rawBytes, err, sum40)
	}

	// Add message 41 and set maxCopyBytes to EXACTLY sum40 + MessageSize(m41).
	desk.src.add("claude:budget", "exact-boundary-41")
	m41 := &desk.src.messages["claude:budget"][40]
	m41.Role = "assistant"
	m41.Kind = "text"
	m41.Structure = 2
	sum41 := sum40 + MessageSize(clampArchiveMessage(*m41))

	maxCopyBytes = sum41
	archFull.Archive = true
	archFull.Self.Archive = true
	desk.Round(ctx)

	cpAppExact, _, err := archAppend.Store.Cached(ctx, "d1", "claude:budget")
	if err != nil || cpAppExact.gen != 1 || cpAppExact.MsgCount != 41 || !cpAppExact.Complete {
		t.Fatalf("append push at exact boundary = %+v (%v), want gen=1 MsgCount=41 Complete=true", cpAppExact, err)
	}
	cpFullExact, _, err := archFull.Store.Cached(ctx, "d1", "claude:budget")
	if err != nil || cpFullExact.MsgCount != 41 || !cpFullExact.Complete {
		t.Fatalf("full push at exact boundary = %+v (%v), want MsgCount=41 Complete=true", cpFullExact, err)
	}

	// Add message 42 and set maxCopyBytes to sum41 + MessageSize(m42) - 1 (1 byte short):
	// BOTH append push and full push must truncate at 41 and mark Complete=false!
	desk.src.add("claude:budget", "one-byte-over-42")
	m42 := &desk.src.messages["claude:budget"][41]
	m42.Role = "assistant"
	m42.Kind = "text"
	m42.Structure = 2
	maxCopyBytes = sum41 + MessageSize(clampArchiveMessage(*m42)) - 1

	// Force full push on a fresh archive node archFullCut to compare against append push!
	archFullCut := net.machine("a3", "archive-full-cut")
	archFullCut.Archive = true
	archFullCut.Self.Archive = true
	desk.Round(ctx)

	cpAppCut, _, err := archAppend.Store.Cached(ctx, "d1", "claude:budget")
	if err != nil || cpAppCut.MsgCount != 41 || cpAppCut.Complete {
		t.Fatalf("append push 1 byte over = %+v (%v), want MsgCount=41 Complete=false", cpAppCut, err)
	}
	cpFullCut, _, err := archFullCut.Store.Cached(ctx, "d1", "claude:budget")
	if err != nil || cpFullCut.MsgCount != 41 || cpFullCut.Complete {
		t.Fatalf("full push 1 byte over = %+v (%v), want MsgCount=41 Complete=false", cpFullCut, err)
	}
}

func TestChunkFTSUnicodeExpansionAndLongQuerySampling(t *testing.T) {
	desk, laptop, net := pair(t)

	// Build a long unique query string (> 200 distinct 3-byte grams > maxQueryGrams=64).
	var longBuf strings.Builder
	for i := range 35 {
		fmt.Fprintf(&longBuf, "w%02d_%c%c%c ", i, 'a'+rune(i%26), 'z'-rune(i%26), '0'+rune(i%10))
	}
	longNeedle := strings.TrimSpace(longBuf.String())

	// Note: U+023A 'Ⱥ' is 2 UTF-8 bytes (0xC8 0xBA), while strings.ToLower("Ⱥ")
	// is U+2C65 'ⱥ', which is 3 UTF-8 bytes (0xE2 0xB1 0xA5).
	if len("Ⱥ") != 2 || len(strings.ToLower("Ⱥ")) != 3 {
		t.Fatalf("UTF-8 assumption failed: len(Ⱥ)=%d len(lower(Ⱥ))=%d", len("Ⱥ"), len(strings.ToLower("Ⱥ")))
	}

	desk.src.put("codex:uni", "Unicode & Long", 20000,
		"prefix Ⱥbc suffix",
		"Ⱥ",
		"before "+longNeedle+" after")
	// Also a session with 1-char text (gram_count == 0) to confirm empty-gram chunk insert/search/delete is clean.
	desk.src.put("codex:tiny", "Tiny", 21000, "x")
	net.sync()

	if _, _, err := laptop.readAll("desk", "codex:uni", 50); err != nil {
		t.Fatal(err)
	}
	if _, _, err := laptop.readAll("desk", "codex:tiny", 50); err != nil {
		t.Fatal(err)
	}

	var tinyGrams int
	if err := laptop.Store.db.QueryRow(`SELECT gram_count FROM chunk_index WHERE node='d1' AND key='codex:tiny'`).Scan(&tinyGrams); err != nil || tinyGrams != 0 {
		t.Fatalf("tiny chunk gram_count = %d (%v), want 0", tinyGrams, err)
	}
	// Evicting a gram_count=0 chunk must succeed cleanly on contentless_delete FTS5.
	if _, evicted, err := laptop.Store.EvictOneCopy(ctx, "d1", "codex:tiny"); err != nil || !evicted {
		t.Fatalf("evicting 0-gram chunk failed: evicted=%v err=%v", evicted, err)
	}

	// Verify 2-byte uppercase 'Ⱥ' expanding to 3-byte 'ⱥ' matches both 'Ⱥbc' and lone 'Ⱥ'.
	for _, tc := range []struct {
		term     string
		wantHits int
	}{
		{"Ⱥbc", 1},
		{"ⱥbc", 1},
		{"Ⱥ", 2},
		{"ⱥ", 2},
	} {
		q := SearchQuery{Terms: []string{tc.term}, Limit: 10}
		r, held, err := laptop.Store.SearchCopies(ctx, "d1", q)
		if err != nil || !held || len(r.Hits) != tc.wantHits {
			t.Fatalf("term %q: hits=%d (%+v) held=%v err=%v, want %d", tc.term, len(r.Hits), r, held, err, tc.wantHits)
		}
	}

	// Verify >64-gram query is evenly sampled down to exactly maxQueryGrams (64) and still matches with 0 false negatives.
	longQ := SearchQuery{Terms: []string{longNeedle}, Limit: 10}
	if got := queryGrams(longQ); len(got) != maxQueryGrams {
		t.Fatalf("len(queryGrams(longQ)) = %d, want %d", len(got), maxQueryGrams)
	}
	r, held, err := laptop.Store.SearchCopies(ctx, "d1", longQ)
	if err != nil || !held || r.Partial || len(r.Hits) != 1 || r.Hits[0].ID != 3 {
		t.Fatalf("long >64-gram search = %+v held=%v err=%v", r, held, err)
	}
}

func TestSearchCopiesFlatEarlyStopUsesLimitMinusOne(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("codex:newest", "Newest", 50000,
		"earlystopneedle hit1",
		"earlystopneedle hit2",
		"earlystopneedle old3")
	desk.src.messages["codex:newest"][0].Time = 50000
	desk.src.messages["codex:newest"][1].Time = 50000
	desk.src.messages["codex:newest"][2].Time = 1000 // pins Hits[Limit] far in the past

	desk.src.put("codex:older", "Older", 40000, "earlystopneedle should-not-decompress")
	desk.src.messages["codex:older"][0].Time = 40000

	net.sync()
	if _, _, err := laptop.readAll("desk", "codex:newest", 50); err != nil {
		t.Fatal(err)
	}
	if _, _, err := laptop.readAll("desk", "codex:older", 50); err != nil {
		t.Fatal(err)
	}

	// Corrupt codex:older's compressed payload: if early stop checks Hits[Limit-1]
	// (50000 > 40000) instead of Hits[Limit] (1000 < 40000), codex:older is never
	// decompressed and the search succeeds cleanly with More=true.
	if _, err := laptop.Store.db.Exec(`UPDATE message_chunks SET data = X'DEADBEEF' WHERE node = 'd1' AND key = 'codex:older'`); err != nil {
		t.Fatal(err)
	}

	r, held, err := laptop.Store.SearchCopies(ctx, "d1", SearchQuery{Terms: []string{"earlystopneedle"}, Limit: 2})
	if err != nil || !held || !r.More || len(r.Hits) != 2 {
		t.Fatalf("flat early stop failed: hits=%d more=%v held=%v err=%v", len(r.Hits), r.More, held, err)
	}
	if r.Hits[0].Time != 50000 || r.Hits[1].Time != 50000 {
		t.Fatalf("unexpected hit times: %+v", r.Hits)
	}
}

func TestSearchCopiesMonotonicThroughOnCandidateLimit(t *testing.T) {
	now := func() time.Time { return time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC) }
	st, err := OpenStore(filepath.Join(t.TempDir(), "sessions.db"), now)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	writeCopy := func(key string, updated int64, msgs []Message) {
		t.Helper()
		gen, err := st.NewCopy(ctx, "d1", key)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.AddToCopy(ctx, "d1", key, gen, msgs); err != nil {
			t.Fatal(err)
		}
		lvl := 2
		if err := st.useCopy(ctx, "d1", key, "e1", gen, 1, true, 1, &lvl, copyFidelityWire, "", false); err != nil {
			t.Fatal(err)
		}
	}

	// Build two sessions:
	// 1) sTop (updatedAt=90000): 10 messages at t=90000 (completes in 1 chunk).
	// 2) sMid (updatedAt=60000): 10050 messages spanning t=1000..60000 so walking
	//    it exhausts SearchCandidates (10000) before completing its newest chunk
	//    in grouped mode and mid-chunk in flat mode.
	topMsgs := make([]Message, 10)
	for i := range topMsgs {
		topMsgs[i] = Message{ID: int64(i + 1), Seq: int64(i + 1), Role: "user", Time: 90000, Text: "boundneedle top"}
	}
	midMsgs := make([]Message, SearchCandidates+50)
	for i := range midMsgs {
		// In grouped mode (firstID ASC), early chunks have t=1000..11000 while the
		// final chunk has t=60000. In flat mode, put t=60000 on the first message
		// of the chunk that hits the bound while later IDs in that chunk have t=2000.
		ts := int64(1000 + i)
		if i == len(midMsgs)-1 {
			ts = 60000
		}
		midMsgs[i] = Message{ID: int64(i + 1), Seq: int64(i + 1), Role: "user", Time: ts, Text: "boundneedle mid"}
	}
	// Create a third session sMidFlat with a single chunk at effMax=60000 containing
	// id=1 (t=60000) and id=2..32 (t=2000) to test flat-mode mid-chunk interruption,
	// and verify grouped mode directly on sTop + sMid.
	if err := st.ApplyRemote(ctx, "d1", "desk", "e1", []Change{
		{Rev: 1, Session: Session{Key: "codex:stop", Agent: "codex", Title: "Top", CreatedAt: 90000, UpdatedAt: 90000, Messages: int64(len(topMsgs))}},
		{Rev: 2, Session: Session{Key: "codex:smid", Agent: "codex", Title: "Mid", CreatedAt: 1000, UpdatedAt: 60000, Messages: int64(len(midMsgs))}},
	}, 2, true); err != nil {
		t.Fatal(err)
	}
	writeCopy("codex:stop", 90000, topMsgs)
	writeCopy("codex:smid", 60000, midMsgs)

	// Grouped mode: sTop (effMax=90000) completes; sMid hits SearchCandidates while
	// its remaining unexamined tail still reaches effMax=60000.
	// Honest through must be 60001 (1970-01-01T00:01:00.001Z), NOT ~10990 from sMid's early messages.
	wantThrough := time.UnixMilli(60001).UTC().Format(time.RFC3339Nano)
	rg, held, err := st.SearchCopies(ctx, "d1", SearchQuery{Terms: []string{"boundneedle"}, BySession: true, Limit: 50})
	if err != nil || !held || !rg.Partial {
		t.Fatalf("grouped candidate-bound search = %+v held=%v err=%v", rg, held, err)
	}
	if !strings.Contains(rg.Note, "messages examined through "+wantThrough+"; ") {
		t.Fatalf("grouped bound note = %q, want examined through %s", rg.Note, wantThrough)
	}

	// Grouped mode with NO completed session ahead of the bounded session:
	// filter to Since=0, Agent="codex", and delete sTop so sMid is first and hits bound
	// before completing its newest chunk -> through must stay 0 (no examined-through claim).
	st2, err := OpenStore(filepath.Join(t.TempDir(), "sessions2.db"), now)
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	if err := st2.ApplyRemote(ctx, "d1", "desk", "e1", []Change{
		{Rev: 1, Session: Session{Key: "codex:smid", Agent: "codex", Title: "Mid", CreatedAt: 1000, UpdatedAt: 60000, Messages: int64(len(midMsgs))}},
	}, 1, true); err != nil {
		t.Fatal(err)
	}
	gen, err := st2.NewCopy(ctx, "d1", "codex:smid")
	if err != nil {
		t.Fatal(err)
	}
	if err := st2.AddToCopy(ctx, "d1", "codex:smid", gen, midMsgs); err != nil {
		t.Fatal(err)
	}
	lvl := 2
	if err := st2.useCopy(ctx, "d1", "codex:smid", "e1", gen, 1, true, 1, &lvl, copyFidelityWire, "", false); err != nil {
		t.Fatal(err)
	}
	rg0, held, err := st2.SearchCopies(ctx, "d1", SearchQuery{Terms: []string{"boundneedle"}, BySession: true, Limit: 50})
	if err != nil || !held || !rg0.Partial {
		t.Fatalf("grouped first-session bound = %+v held=%v err=%v", rg0, held, err)
	}
	if strings.Contains(rg0.Note, "messages examined through") {
		t.Fatalf("grouped first-session bound must not claim examined-through when newer chunks remain: %q", rg0.Note)
	}

	// Flat mode with overlapping chunk timestamps:
	// 312 full chunks of 32 msgs (9984 msgs) at t=50000..50311 pass chunk_fts (terms split
	// across Text and Thinking -> 0 hits, so early-stop does not trigger), then the next
	// chunk (effMax=40000) has id=1 at t=40000 and id=2..32 at t=2000 (walked backwards
	// from id=32 -> hits 10000 at t=2000!).
	// Honest through must be 40001 (above the interrupted chunk's effMax=40000), NOT 2000.
	st3, err := OpenStore(filepath.Join(t.TempDir(), "sessions3.db"), now)
	if err != nil {
		t.Fatal(err)
	}
	defer st3.Close()
	bulk := make([]Message, 9984) // 312 full chunks of 32
	for i := range bulk {
		bulk[i] = Message{ID: int64(i + 1), Seq: int64(i + 1), Role: "assistant", Kind: "text", Time: 50000 + int64(i/32), Text: "flatalpha", Thinking: "flatbeta"}
	}
	interrupted := make([]Message, 32)
	interrupted[0] = Message{ID: 1, Seq: 1, Role: "assistant", Kind: "text", Time: 40000, Text: "flatalpha", Thinking: "flatbeta"}
	for i := 1; i < len(interrupted); i++ {
		interrupted[i] = Message{ID: int64(i + 1), Seq: int64(i + 1), Role: "assistant", Kind: "text", Time: 2000, Text: "flatalpha", Thinking: "flatbeta"}
	}
	if err := st3.ApplyRemote(ctx, "d1", "desk", "e1", []Change{
		{Rev: 1, Session: Session{Key: "codex:bulk", Agent: "codex", Title: "Bulk", CreatedAt: 50000, UpdatedAt: 60000, Messages: int64(len(bulk))}},
		{Rev: 2, Session: Session{Key: "codex:intr", Agent: "codex", Title: "Intr", CreatedAt: 2000, UpdatedAt: 40000, Messages: int64(len(interrupted))}},
	}, 2, true); err != nil {
		t.Fatal(err)
	}
	for k, ms := range map[string][]Message{"codex:bulk": bulk, "codex:intr": interrupted} {
		g, err := st3.NewCopy(ctx, "d1", k)
		if err != nil {
			t.Fatal(err)
		}
		if err := st3.AddToCopy(ctx, "d1", k, g, ms); err != nil {
			t.Fatal(err)
		}
		if err := st3.useCopy(ctx, "d1", k, "e1", g, 1, true, 1, &lvl, copyFidelityWire, "", false); err != nil {
			t.Fatal(err)
		}
	}
	rf, held, err := st3.SearchCopies(ctx, "d1", SearchQuery{Terms: []string{"flatalpha", "flatbeta"}, Limit: 50})
	if err != nil || !held || !rf.Partial {
		t.Fatalf("flat candidate-bound search = %+v held=%v err=%v", rf, held, err)
	}
	wantFlat := time.UnixMilli(40001).UTC().Format(time.RFC3339Nano)
	if !strings.Contains(rf.Note, "messages examined through "+wantFlat+"; ") {
		t.Fatalf("flat bound note = %q, want examined through %s", rf.Note, wantFlat)
	}
}

func TestSQLiteReadPathOptimizations(t *testing.T) {
	// 1. sessions_node_updated index is created on new stores, idempotently
	// recreated on reopen, and used by SQLite query plans alongside chunk_index_key.
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "sessions.db")
	nowVal := time.UnixMilli(1700010000000)
	now := func() time.Time { return nowVal }

	st, err := OpenStore(dbPath, now)
	if err != nil {
		t.Fatal(err)
	}
	hasIdx := func(db *sql.DB, name string) bool {
		var n int
		if err := db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type='index' AND name=?`, name).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 1
	}
	if !hasIdx(st.db, "sessions_node_updated") {
		t.Fatal("missing sessions_node_updated index on new Schema 3 store")
	}
	if _, err := st.db.Exec(`DROP INDEX sessions_node_updated`); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = OpenStore(dbPath, now)
	if err != nil {
		t.Fatal(err)
	}
	if !hasIdx(st.db, "sessions_node_updated") {
		t.Fatal("OpenStore did not idempotently recreate sessions_node_updated on Schema 3 reopen")
	}

	// Verify EXPLAIN QUERY PLAN uses sessions_node_updated for single-node List
	// and chunk_index_key for Pass 1 key-scoped chunk_index queries.
	explainPlan := func(query string, args ...any) string {
		rows, err := st.db.Query("EXPLAIN QUERY PLAN "+query, args...)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var parts []string
		for rows.Next() {
			var id, parent, notused int
			var detail string
			if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
				t.Fatal(err)
			}
			parts = append(parts, detail)
		}
		return strings.Join(parts, " | ")
	}
	listPlan := explainPlan(`SELECT key FROM sessions WHERE node = ? AND deleted = 0 ORDER BY updated_at DESC LIMIT 50`, "d1")
	if !strings.Contains(listPlan, "sessions_node_updated") {
		t.Fatalf("single-node list plan did not use sessions_node_updated: %s", listPlan)
	}
	chunkPlan := explainPlan(`SELECT chunk_id, key, gen, min_ts, max_ts, flags FROM chunk_index WHERE node = ? AND key IN (?, ?)`, "d1", "codex:a", "codex:b")
	if !strings.Contains(chunkPlan, "chunk_index_key") {
		t.Fatalf("Pass 1 small sessMap plan did not use chunk_index_key: %s", chunkPlan)
	}

	// 2. Persistent read-only pool is reused across concurrent ArchiveMessagesPage
	// and SearchCopies calls, and closed by Store.Close().
	if err := st.ApplyRemote(ctx, "d1", "desk", "e1", []Change{
		{Rev: 1, Session: Session{Key: "codex:a", Agent: "codex", Title: "Alpha", CreatedAt: 1000, UpdatedAt: 2000, Messages: 2, Structure: 2}},
		{Rev: 2, Session: Session{Key: "claude:b", Agent: "claude", Title: "Beta", CreatedAt: 1000, UpdatedAt: 3000, Messages: 2, Structure: 2}},
	}, 2, true); err != nil {
		t.Fatal(err)
	}
	lvl := 2
	for _, k := range []string{"codex:a", "claude:b"} {
		gen, err := st.NewCopy(ctx, "d1", k)
		if err != nil {
			t.Fatal(err)
		}
		msgs := []Message{
			{ID: 1, Seq: 1, Role: "user", Kind: "text", Time: 1000, Text: "prompt " + k, Structure: 2},
			{ID: 2, Seq: 2, Role: "assistant", Kind: "text", Time: 2000, Text: "answer " + k, Structure: 2,
				Calls: []Call{{Call: "c1", Tool: "Bash", Input: "go test", Files: []File{{Path: "main.go", Op: "change"}}}}},
		}
		if err := st.AddToCopy(ctx, "d1", k, gen, msgs); err != nil {
			t.Fatal(err)
		}
		if err := st.useCopy(ctx, "d1", k, "e1", gen, 1, true, 1, &lvl, copyFidelityWire, "", false); err != nil {
			t.Fatal(err)
		}
	}

	ro1, err := st.readDB()
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for range 4 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			pg, err := st.ArchiveMessagesPage(ctx, "d1", "codex:a", 0, 50, PageBudget)
			if err != nil || len(pg.Messages) != 2 {
				errCh <- fmt.Errorf("ArchiveMessagesPage: len=%d err=%v", len(pg.Messages), err)
			}
		}()
		go func() {
			defer wg.Done()
			q := SearchQuery{Agent: "codex", File: "main.go", Limit: 10}
			_ = q.Validate()
			res, held, err := st.SearchCopies(ctx, "d1", q)
			if err != nil || !held || res.Partial || len(res.Hits) != 1 || res.Hits[0].Key != "codex:a" {
				errCh <- fmt.Errorf("SearchCopies: %+v held=%v err=%v", res, held, err)
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	ro2, err := st.readDB()
	if err != nil {
		t.Fatal(err)
	}
	if ro1 != ro2 {
		t.Fatal("expected readDB to reuse the same persistent *sql.DB instance")
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := st.readDB(); err == nil {
		t.Fatal("expected readDB to fail after Store.Close()")
	}
	if err := ro1.Ping(); err == nil {
		t.Fatal("expected underlying roDB to be closed after Store.Close()")
	}

	// 3. touchCopyMeta skipped on archive nodes and CopyCacheBytes == 0, active on CopyCacheBytes > 0.
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true
	lightOff := net.machine("l0", "light-off")
	lightOff.CopyCacheBytes = 0
	lightOn := net.machine("l1", "light-on")
	lightOn.CopyCacheBytes = 1 << 20

	desk.src.put("codex:s1", "Session 1", 10000, "msg1", "msg2", "msg3")
	net.sync()

	for _, m := range []*machine{arch, lightOff, lightOn} {
		if _, err := m.Read(ctx, "desk", "codex:s1", 0, 50); err != nil {
			t.Fatalf("%s initial Read: %v", m.Self.Name, err)
		}
	}
	readAt := func(m *machine) int64 {
		var ts int64
		if err := m.Store.db.QueryRow(`SELECT last_read_at FROM copy_meta WHERE node='d1' AND key='codex:s1'`).Scan(&ts); err != nil {
			t.Fatalf("%s query last_read_at: %v", m.Self.Name, err)
		}
		return ts
	}
	archBefore := readAt(arch)
	lightOffBefore := readAt(lightOff)
	lightOnBefore := readAt(lightOn)

	// Advance deterministic network clock and read via both Read and Around.
	net.now = net.now.Add(10 * time.Minute)
	wantNew := net.now.UnixMilli()

	for _, m := range []*machine{arch, lightOff, lightOn} {
		if _, err := m.Read(ctx, "desk", "codex:s1", 0, 50); err != nil {
			t.Fatalf("%s second Read: %v", m.Self.Name, err)
		}
		if _, err := m.Around(ctx, "desk", "codex:s1", 2, 1, 1, nil); err != nil {
			t.Fatalf("%s Around: %v", m.Self.Name, err)
		}
	}
	if got := readAt(arch); got != archBefore {
		t.Fatalf("archive node updated last_read_at (%d -> %d); expected skip", archBefore, got)
	}
	if got := readAt(lightOff); got != lightOffBefore {
		t.Fatalf("CopyCacheBytes=0 node updated last_read_at (%d -> %d); expected skip", lightOffBefore, got)
	}
	if got := readAt(lightOn); got != wantNew || got == lightOnBefore {
		t.Fatalf("CopyCacheBytes>0 node last_read_at = %d (before %d), want %d", got, lightOnBefore, wantNew)
	}

	// 4. nodes(ctx, false) skips Counts while List still populates Counts;
	// multi-page local Around reads directly from Source with correct metadata.
	noCounts, err := desk.nodes(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if noCounts[desk.Self.ID].Sessions != 0 {
		t.Fatalf("nodes(ctx, false) populated Sessions=%d, want 0", noCounts[desk.Self.ID].Sessions)
	}
	listed, err := desk.List(ctx, Query{})
	if err != nil {
		t.Fatal(err)
	}
	var deskListedSessions int
	for _, n := range listed.Nodes {
		if n.ID == desk.Self.ID {
			deskListedSessions = n.Sessions
		}
	}
	if deskListedSessions != 1 {
		t.Fatalf("List desk node Sessions=%d, want 1", deskListedSessions)
	}

	many := make([]string, 450)
	for i := range many {
		many[i] = fmt.Sprintf("local-msg-%03d", i+1)
	}
	desk.src.put("codex:multi", "Multi Page Local", 20000, many...)
	sm := desk.src.sessions["codex:multi"]
	sm.Structure = 2
	desk.src.sessions["codex:multi"] = sm
	for i := range desk.src.messages["codex:multi"] {
		m := &desk.src.messages["codex:multi"][i]
		m.Role = "assistant"
		m.Kind = "text"
		m.Structure = 2
	}
	desk.SyncLocal(ctx)

	ar, err := desk.Around(ctx, "desk", "codex:multi", 350, 2, 2, nil)
	if err != nil {
		t.Fatalf("local multi-page Around: %v", err)
	}
	if ar.From != "local" || !ar.HasBefore || ar.Next != 352 || ar.Moved || ar.Partial {
		t.Fatalf("unexpected local Around meta: %+v", ar)
	}
	if ar.Format != 1 || ar.StructureLevel == nil || *ar.StructureLevel != 2 {
		t.Fatalf("local Around format=%d level=%v, want format=1 level=2", ar.Format, ar.StructureLevel)
	}
	if len(ar.Messages) != 5 || ar.Messages[0].ID != 348 || ar.Messages[2].ID != 350 || ar.Messages[4].ID != 352 {
		t.Fatalf("local Around window IDs mismatch: len=%d first=%d last=%d", len(ar.Messages), ar.Messages[0].ID, ar.Messages[len(ar.Messages)-1].ID)
	}
}
