package sessions

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const schemaV2BaseDDL = `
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
`

const schemaV2SearchDDL = `
CREATE TABLE search_docs (rowid INTEGER PRIMARY KEY, node TEXT, key TEXT, gen INTEGER, id INTEGER, field TEXT, call INTEGER, text TEXT);
CREATE VIRTUAL TABLE search_fts USING fts5(text, content='search_docs', content_rowid='rowid', tokenize='trigram case_sensitive 0');
CREATE TABLE search_files (node TEXT, key TEXT, gen INTEGER, id INTEGER, call INTEGER, path TEXT, op TEXT, error INTEGER);
`

func openV2FixtureDB(t *testing.T, path string, wal, includeSearch bool) *sql.DB {
	t.Helper()
	q := "_pragma=busy_timeout(5000)"
	if wal {
		q += "&_pragma=journal_mode(WAL)"
	}
	dsn := (&url.URL{Scheme: "file", OmitHost: true, Path: filepath.ToSlash(path), RawQuery: q}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	ddl := schemaV2BaseDDL
	if includeSearch {
		ddl += schemaV2SearchDDL
	}
	ddl += archiveSchema
	if _, err := db.Exec(ddl); err != nil {
		db.Close()
		t.Fatal(err)
	}
	return db
}

func mustExec(t *testing.T, db *sql.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.Exec(query, args...); err != nil {
		t.Fatal(err)
	}
}

func TestStage1Schema2RollbackSafety(t *testing.T) {
	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.archive("a1", "archive")

	desk.src.put("claude:a", "A", 1000, "hello")
	desk.SyncLocal(ctx)
	arch.Round(ctx)

	var schemaVer string
	if err := arch.Store.db.QueryRow(`SELECT v FROM meta WHERE k='schema'`).Scan(&schemaVer); err != nil || schemaVer != "3" {
		t.Fatalf("meta.schema = %q (%v), want 3", schemaVer, err)
	}
	// Earlier schema migrations remain no-ops on schema 3.
	if err := arch.Store.migrateStructure(); err != nil {
		t.Fatal(err)
	}
	if err := arch.Store.migrateExport(); err != nil {
		t.Fatal(err)
	}
	// Old-binary DELETE FROM content triggers copy_meta cleanup.
	mustExec(t, arch.Store.db, `DELETE FROM content WHERE node='d1' AND key='claude:a'`)
	if left := arch.queryInt(`SELECT count(*) FROM copy_meta WHERE node='d1' AND key='claude:a'`); left != 0 {
		t.Fatalf("copy_meta trigger left %d rows", left)
	}
	// Verify JSON of ordinary vanished session omits purged and gone.
	desk.src.remove("claude:a")
	desk.SyncLocal(ctx)
	pg, err := desk.LocalChanges(ctx, 0, MaxPage)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(pg)
	if strings.Contains(string(raw), `"purged"`) || strings.Contains(string(raw), `"gone"`) {
		t.Fatalf("ordinary vanished session leaked purged/gone: %s", raw)
	}
}

func TestSchema2RollbackTriggersAllCases(t *testing.T) {
	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.archive("a1", "archive")

	desk.src.put("claude:a", "Original A", 1000, "small")
	desk.src.put("claude:secret", "Secret", 2000, "private text")
	s := desk.src.sessions["claude:secret"]
	s.Files = []string{"/home/alice/private.txt"}
	s.Structure = 2
	desk.src.sessions["claude:secret"] = s
	desk.SyncLocal(ctx)
	arch.Round(ctx)

	// Case A: archive_schema 4 dropped obsolete copy_meta_insert/update triggers,
	// keeping copy_meta_delete and reopen bytes backfill.
	if beforeBytes, err := arch.Store.CopyBytes(ctx); err != nil || beforeBytes <= 0 {
		t.Fatalf("initial CopyBytes = %d, %v", beforeBytes, err)
	}
	if obs := arch.queryInt(`SELECT count(*) FROM sqlite_master WHERE type='trigger' AND name IN ('copy_meta_insert', 'copy_meta_update')`); obs != 0 {
		t.Fatalf("Case A: obsolete content triggers still present: %d", obs)
	}
	var bigBuf strings.Builder
	for i := range 200 {
		fmt.Fprintf(&bigBuf, "rollback-payload-%04d-%x ", i, i*2654435761)
	}
	if err := arch.Store.AddToCopy(ctx, "d1", "claude:a", 99, []Message{{ID: 1, Seq: 1, Role: "user", Time: 1000, Text: bigBuf.String()}}); err != nil {
		t.Fatal(err)
	}
	mustExec(t, arch.Store.db, `UPDATE content SET gen = 99, rev = 2, fetched_at = 2000 WHERE node = 'd1' AND key = 'claude:a'`)
	var copyEp string
	if n := arch.queryInt(`SELECT count(*) FROM copy_meta WHERE node='d1' AND key='claude:a'`); n != 1 {
		t.Fatalf("Case A: copy_meta dropped on content UPDATE: %d", n)
	}
	if err := arch.Store.db.QueryRow(`SELECT copy_epoch FROM session_state WHERE node='d1' AND key='claude:a'`).Scan(&copyEp); err != nil || copyEp == "" {
		t.Fatalf("Case A: copy_epoch cleared on content UPDATE: %q (%v)", copyEp, err)
	}
	mustExec(t, arch.Store.db, `DELETE FROM copy_meta WHERE node='d1' AND key='claude:a'`)
	arch.Store.Close()
	arch.open("a1", "archive")
	arch.Archive, arch.Self.Archive = true, true
	if recomputed := arch.queryInt(`SELECT bytes FROM copy_meta WHERE node='d1' AND key='claude:a'`); recomputed < 2000 {
		t.Fatalf("Case A: recomputed copy_meta.bytes = %d, want >= 2000", recomputed)
	}
	mustExec(t, arch.Store.db, `DELETE FROM content WHERE node='d1' AND key='claude:a'`)
	if n := arch.queryInt(`SELECT count(*) FROM copy_meta WHERE node='d1' AND key='claude:a'`); n != 0 {
		t.Fatalf("Case A: copy_meta_delete left %d rows", n)
	}
	if err := arch.Store.db.QueryRow(`SELECT copy_epoch FROM session_state WHERE node='d1' AND key='claude:a'`).Scan(&copyEp); err != nil || copyEp != "" {
		t.Fatalf("Case A: copy_meta_delete did not clear copy_epoch: %q (%v)", copyEp, err)
	}

	// Case B: rolled-back sessions UPDATE resets archive_rev to 0; ArchiveChanges reassigns it.
	oldArchRev := arch.queryInt(`SELECT archive_rev FROM session_state WHERE node='d1' AND key='claude:a'`)
	maxArchRev := arch.queryInt(`SELECT MAX(archive_rev) FROM session_state`)
	if oldArchRev == 0 || maxArchRev < oldArchRev {
		t.Fatalf("Case B: archive_rev=%d max=%d", oldArchRev, maxArchRev)
	}
	mustExec(t, arch.Store.db, `UPDATE sessions SET title = 'Modified during rollback', rev = 50 WHERE node='d1' AND key='claude:a'`)
	if resetRev := arch.queryInt(`SELECT archive_rev FROM session_state WHERE node='d1' AND key='claude:a'`); resetRev != 0 {
		t.Fatalf("Case B: archive_rev after rollback UPDATE = %d, want 0", resetRev)
	}
	pg, err := arch.ArchiveChanges(ctx, maxArchRev, MaxPage)
	if err != nil || len(pg.Changes) != 1 || pg.Changes[0].Key != "claude:a" || pg.Changes[0].Title != "Modified during rollback" || pg.Changes[0].ArchiveRev <= maxArchRev {
		t.Fatalf("Case B: ArchiveChanges after rollback = %+v, %v", pg, err)
	}

	// Case C: rolled-back SetLocal UPSERT/INSERT cannot re-publish a purged session or bump rev.
	if _, err := desk.Forget(ctx, "desk", "claude:secret"); err != nil {
		t.Fatal(err)
	}
	purgedRev := desk.queryInt(`SELECT rev FROM sessions WHERE node='d1' AND key='claude:secret'`)
	exp1, err := desk.Export(ctx, ExportOptions{Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	for attempt := int64(1); attempt <= 3; attempt++ {
		mustExec(t, desk.Store.db, `
			INSERT INTO sessions(node, key, rev, deleted, print, agent, title, project, project_path, messages, files, structure)
			VALUES ('d1', 'claude:secret', ?, 0, 'fp', 'claude', 'Leaked Title', 'proj', '/home/alice/proj', 5, '["/home/alice/private.txt"]', 2)
			ON CONFLICT(node, key) DO UPDATE SET
			  rev = excluded.rev, deleted = 0, print = excluded.print, title = excluded.title,
			  project = excluded.project, project_path = excluded.project_path, messages = excluded.messages,
			  files = excluded.files, structure = excluded.structure`, purgedRev+attempt)
		var del int
		var gotRev int64
		var title, files string
		if err := desk.Store.db.QueryRow(`SELECT rev, deleted, title, files FROM sessions WHERE node='d1' AND key='claude:secret'`).Scan(&gotRev, &del, &title, &files); err != nil || del != 1 || gotRev != purgedRev || title != "" || files != "null" {
			t.Fatalf("Case C (UPDATE #%d): rev=%d (want %d) del=%d title=%q files=%q err=%v", attempt, gotRev, purgedRev, del, title, files, err)
		}
	}
	if err := desk.RefreshLocal(ctx); err != nil {
		t.Fatal(err)
	}
	if exp2, err := desk.Export(ctx, ExportOptions{Epoch: exp1.Epoch, After: exp1.Next, Limit: 100}); err != nil || len(exp2.Items) != 0 {
		t.Fatalf("Case C: duplicate export items: %+v, %v", exp2, err)
	}
	mustExec(t, desk.Store.db, `DELETE FROM sessions WHERE node='d1' AND key='claude:secret'`)
	mustExec(t, desk.Store.db, `
		INSERT INTO sessions(node, key, rev, deleted, print, agent, title, files, structure)
		VALUES ('d1', 'claude:secret', 100, 0, 'fp', 'claude', 'Leaked Insert', '["/home/alice/private.txt"]', 2)`)
	var del int
	var title, files string
	if err := desk.Store.db.QueryRow(`SELECT deleted, title, files FROM sessions WHERE node='d1' AND key='claude:secret'`).Scan(&del, &title, &files); err != nil || del != 1 || title != "" || files != "null" {
		t.Fatalf("Case C (INSERT): del=%d title=%q files=%q err=%v", del, title, files, err)
	}
	for _, it := range exp1.Items {
		if it.Key == "claude:secret" && (it.Type != "session" || !it.Deleted || (it.Session != nil && (it.Session.Title != "" || len(it.Session.Files) != 0))) {
			t.Fatalf("Case C: purged session leaked into export: %+v (sess=%+v)", it, it.Session)
		}
	}

	// Case D: rolled-back DELETE + epoch rebuild clears gone/node_epoch and EnsureArchiveRevs refreshes it.
	mustExec(t, arch.Store.db, `UPDATE session_state SET gone = 1, node_epoch = 'stale-e1' WHERE node='d1' AND key='claude:a'`)
	mustExec(t, arch.Store.db, `DELETE FROM sessions WHERE node='d1' AND key='claude:a'`)
	var afterDelRev, afterDelGone int64
	var afterDelEpoch string
	if err := arch.Store.db.QueryRow(`SELECT archive_rev, gone, node_epoch FROM session_state WHERE node='d1' AND key='claude:a'`).Scan(&afterDelRev, &afterDelGone, &afterDelEpoch); err != nil || afterDelRev != 0 || afterDelGone != 0 || afterDelEpoch != "" {
		t.Fatalf("Case D (DELETE trigger): rev=%d gone=%d epoch=%q err=%v", afterDelRev, afterDelGone, afterDelEpoch, err)
	}
	mustExec(t, arch.Store.db, `UPDATE nodes SET epoch = 'rebuilt-e2' WHERE node='d1'`)
	mustExec(t, arch.Store.db, `INSERT INTO sessions(node, key, rev, deleted, agent, title) VALUES ('d1', 'claude:a', 1, 0, 'claude', 'Rebuilt E2')`)
	maxBeforeD := arch.queryInt(`SELECT COALESCE(MAX(archive_rev), 0) FROM session_state`)
	pgD, err := arch.ArchiveChanges(ctx, maxBeforeD, MaxPage)
	if err != nil || len(pgD.Changes) != 1 || pgD.Changes[0].Key != "claude:a" || pgD.Changes[0].NodeEpoch != "rebuilt-e2" || pgD.Changes[0].Gone {
		t.Fatalf("Case D (ArchiveChanges) = %+v, %v", pgD, err)
	}

	// Case E: rolled-back deletion (UPDATE sessions SET deleted=1) is republished by EnsureArchiveRevs.
	maxBeforeE := pgD.Changes[0].ArchiveRev
	mustExec(t, arch.Store.db, `UPDATE sessions SET deleted = 1, rev = 2 WHERE node='d1' AND key='claude:a'`)
	pgE, err := arch.ArchiveChanges(ctx, maxBeforeE, MaxPage)
	if err != nil || len(pgE.Changes) != 1 || pgE.Changes[0].Key != "claude:a" || !pgE.Changes[0].Deleted || pgE.Changes[0].ArchiveRev <= maxBeforeE {
		t.Fatalf("Case E (republish deletion) = %+v, %v", pgE, err)
	}
}

func TestMigrateArchiveAdditiveColumnsFromEarlierStage1(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sessions.db")
	now := func() time.Time { return time.Unix(1700000000, 0) }
	st, err := OpenStore(path, now)
	if err != nil {
		t.Fatal(err)
	}
	// Downgrade archive tables and triggers to an earlier Stage 1 layout lacking
	// live_rev & synced_at, with meta.archive_schema = '2'.
	mustExec(t, st.db, `
		DROP TRIGGER IF EXISTS session_state_archive_rev_insert;
		DROP TRIGGER IF EXISTS session_state_archive_rev_update;
		DROP TRIGGER IF EXISTS session_state_archive_rev_delete;
		DROP TABLE session_state;
		CREATE TABLE session_state (
		  node TEXT NOT NULL, key TEXT NOT NULL, gone INTEGER NOT NULL DEFAULT 0,
		  purged INTEGER NOT NULL DEFAULT 0, archive_rev INTEGER NOT NULL DEFAULT 0,
		  node_epoch TEXT NOT NULL DEFAULT '', copy_epoch TEXT NOT NULL DEFAULT '',
		  pending_forget INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (node, key)
		) WITHOUT ROWID;
		DROP TABLE archived_self;
		CREATE TABLE archived_self (
		  node TEXT NOT NULL, key TEXT NOT NULL, rev INTEGER NOT NULL DEFAULT 0,
		  node_epoch TEXT NOT NULL DEFAULT '', agent TEXT NOT NULL DEFAULT '',
		  title TEXT NOT NULL DEFAULT '', project TEXT NOT NULL DEFAULT '',
		  project_path TEXT NOT NULL DEFAULT '', branch TEXT NOT NULL DEFAULT '',
		  model TEXT NOT NULL DEFAULT '', created_at INTEGER NOT NULL DEFAULT 0,
		  updated_at INTEGER NOT NULL DEFAULT 0, messages INTEGER NOT NULL DEFAULT 0,
		  parent TEXT NOT NULL DEFAULT '', spawned INTEGER NOT NULL DEFAULT 0,
		  archived INTEGER NOT NULL DEFAULT 0, app TEXT NOT NULL DEFAULT '',
		  reader TEXT NOT NULL DEFAULT '', tool_calls INTEGER, tool_errors INTEGER,
		  tokens TEXT NOT NULL DEFAULT 'null', files TEXT NOT NULL DEFAULT 'null',
		  structure INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (node, key)
		) WITHOUT ROWID;
		DROP TABLE node_direct;
		CREATE TABLE node_direct (node TEXT PRIMARY KEY, epoch TEXT NOT NULL DEFAULT '') WITHOUT ROWID;
		INSERT INTO nodes(node, name, epoch, cursor, synced_at) VALUES ('d1', 'desk', 'e1', 5, 1700000123000);
		INSERT INTO node_direct(node, epoch) VALUES ('d1', 'e1');
		INSERT INTO sessions(node, key, rev, deleted, agent, title) VALUES ('d1', 'claude:g1', 5, 0, 'claude', 'Gone 1');
		INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch) VALUES ('d1', 'claude:g1', 1, 0, 1, 'e1', 'e1');
		INSERT INTO archived_self(node, key, rev, node_epoch, agent, title) VALUES ('l1', 'claude:s1', 4, 'el1', 'claude', 'Self 1');
		UPDATE meta SET v = '2' WHERE k = 'archive_schema';`)
	st.Close()

	st, err = OpenStore(path, now)
	if err != nil {
		t.Fatalf("reopen after earlier Stage 1 schema: %v", err)
	}
	defer st.Close()

	var ssLiveRev, selfLiveRev, directSynced int64
	if err := st.db.QueryRow(`SELECT live_rev FROM session_state WHERE node='d1' AND key='claude:g1'`).Scan(&ssLiveRev); err != nil || ssLiveRev != 5 {
		t.Fatalf("backfilled session_state.live_rev = %d (%v), want 5", ssLiveRev, err)
	}
	if err := st.db.QueryRow(`SELECT live_rev FROM archived_self WHERE node='l1' AND key='claude:s1'`).Scan(&selfLiveRev); err != nil || selfLiveRev != 4 {
		t.Fatalf("backfilled archived_self.live_rev = %d (%v), want 4", selfLiveRev, err)
	}
	if err := st.db.QueryRow(`SELECT synced_at FROM node_direct WHERE node='d1'`).Scan(&directSynced); err != nil || directSynced != 1700000123000 {
		t.Fatalf("backfilled node_direct.synced_at = %d (%v), want 1700000123000", directSynced, err)
	}
	var schemaVer, archVer string
	_ = st.db.QueryRow(`SELECT v FROM meta WHERE k='schema'`).Scan(&schemaVer)
	_ = st.db.QueryRow(`SELECT v FROM meta WHERE k='archive_schema'`).Scan(&archVer)
	if schemaVer != "3" || archVer != "4" {
		t.Fatalf("meta versions = schema:%q archive:%q, want 3/4", schemaVer, archVer)
	}
	var obsolete, keptDelete int
	_ = st.db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type='trigger' AND name IN ('copy_meta_insert', 'copy_meta_update')`).Scan(&obsolete)
	_ = st.db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type='trigger' AND name = 'copy_meta_delete'`).Scan(&keptDelete)
	if obsolete != 0 || keptDelete != 1 {
		t.Fatalf("archive_schema 4 triggers: obsolete=%d keptDelete=%d, want 0/1", obsolete, keptDelete)
	}
}

func TestMigrateV2ToV3PreservesEverything(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sessions.db")
	now := func() time.Time { return time.UnixMilli(1700005000000) }

	rawDB := openV2FixtureDB(t, path, false, true)
	mustExec(t, rawDB, `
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
		  ('d1','claude:active',2,5,1,1700001111000,1), ('d1','claude:gone',1,3,1,1700001100000,1);
		INSERT INTO copy_structure(node,key,gen,rev,level) VALUES
		  ('d1','claude:active',2,5,2), ('d1','claude:gone',1,3,2);
		INSERT INTO copy_meta(node,key,bytes,last_read_at) VALUES
		  ('d1','claude:active',999,1700001234000), ('d1','claude:gone',111,1700001200000);
		INSERT INTO export_state(id,since,initial_rev) VALUES (1,1700000000000,3);
		INSERT INTO export_log(cursor,item) VALUES (42,'{"cursor":42}');
		DELETE FROM export_log;
		INSERT INTO export_scan(key,rev,g,logged,session,structured) VALUES ('claude:self1',3,1,1,'{}',2);
		INSERT INTO export_messages(key,g,seq,role,ts,print,structured) VALUES ('claude:self1',1,1,'user',1700000001000,'p1',2);
	`)

	var wantMsgs []Message
	wantHash := ""
	for i := 1; i <= 40; i++ {
		m := Message{
			ID: int64(i), Seq: int64(i), Role: "assistant", Time: 1700000000000 + int64(i)*1000,
			Text: fmt.Sprintf("v2 message %02d payload", i), Kind: "text", Thinking: fmt.Sprintf("thought %02d", i),
			Model: "model-x", Usage: &Usage{Input: int64(i * 10), Output: int64(i * 2)},
		}
		if i == 38 {
			m.Calls = []Call{{
				Call: "c38", Tool: "edit", Input: "patch migrate_v3", Output: "migrated_output_sentinel",
				Files: []File{{Path: "/home/alice/core/migrate.go", Op: "change"}},
			}}
		}
		wantMsgs = append(wantMsgs, m)
		wantHash = nextPrefixHash(wantHash, m)
		callsJSON, _ := json.Marshal(m.Calls)
		usageJSON, _ := json.Marshal(m.Usage)
		mustExec(t, rawDB, `
			INSERT INTO messages(node,key,gen,id,seq,sidechain,role,ts,text,truncated,kind,thinking,calls,usage,model,calls_dropped)
			VALUES ('d1','claude:active',2,?,?,?,?,?,?,?,?,?,?,?,?,0)`,
			m.ID, m.Seq, m.Sidechain, m.Role, m.Time, m.Text, m.Truncated, m.Kind, m.Thinking, string(callsJSON), string(usageJSON), m.Model)
	}
	mustExec(t, rawDB, `
		INSERT INTO messages(node,key,gen,id,seq,role,ts,text,kind) VALUES
		  ('d1','claude:active',1,1,1,'user',1700000000000,'orphan old gen text','text'),
		  ('d1','claude:gone',1,1,1,'assistant',1700000005000,'retained gone copy body','text')`)
	if err := rawDB.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+".v3.tmp", []byte("corrupt partial temp"), 0o600); err != nil {
		t.Fatal(err)
	}

	st, err := OpenStore(path, now)
	if err != nil {
		t.Fatalf("OpenStore v2->v3 failed: %v", err)
	}
	defer st.Close()

	var jmode, schemaVer string
	if err := st.db.QueryRow(`PRAGMA journal_mode`).Scan(&jmode); err != nil || strings.ToLower(jmode) != "wal" {
		t.Fatalf("journal_mode = %q (%v), want wal", jmode, err)
	}
	if err := st.db.QueryRow(`SELECT v FROM meta WHERE k='schema'`).Scan(&schemaVer); err != nil || schemaVer != "3" {
		t.Fatalf("meta.schema = %q (%v), want 3", schemaVer, err)
	}
	var obsolete, oldTables int
	if err := st.db.QueryRow(`SELECT count(*) FROM meta WHERE k IN ('search_schema','search_output_schema')`).Scan(&obsolete); err != nil || obsolete != 0 {
		t.Fatalf("obsolete search meta keys remained: %d (%v)", obsolete, err)
	}
	if _, err := os.Stat(path + ".v3.tmp"); !os.IsNotExist(err) {
		t.Fatalf("leftover .v3.tmp not cleaned up: %v", err)
	}
	if err := st.db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE name IN ('messages','search_docs','search_fts')`).Scan(&oldTables); err != nil || oldTables != 0 {
		t.Fatalf("old tables still exist: %d (%v)", oldTables, err)
	}
	if ep, err := st.Epoch(); err != nil || ep != "e0123456789abcde" {
		t.Fatalf("Epoch = %q (%v)", ep, err)
	}
	if fep, err := st.FeedEpoch(); err != nil || fep != "f0123456789abcde" {
		t.Fatalf("FeedEpoch = %q (%v)", fep, err)
	}

	var orphanChunks, activeChunks, activeGrams int
	if err := st.db.QueryRow(`SELECT count(*) FROM message_chunks WHERE node='d1' AND key='claude:active' AND gen=1`).Scan(&orphanChunks); err != nil || orphanChunks != 0 {
		t.Fatalf("orphaned gen=1 chunks = %d (%v)", orphanChunks, err)
	}
	if err := st.db.QueryRow(`SELECT count(*), COALESCE(SUM(gram_count), 0) FROM chunk_index WHERE node='d1' AND key='claude:active' AND gen=2`).Scan(&activeChunks, &activeGrams); err != nil || activeChunks != 2 || activeGrams <= 0 {
		t.Fatalf("migrated chunk_index: chunks=%d grams=%d err=%v", activeChunks, activeGrams, err)
	}
	cp, ok, err := st.Cached(ctx, "d1", "claude:active")
	if err != nil || !ok || cp.gen != 2 || cp.Rev != 5 || !cp.Complete || cp.LastID != 40 || cp.MsgCount != 40 || cp.PrefixHash != wantHash || cp.StructureLevel == nil || *cp.StructureLevel != 2 || cp.Epoch != "pe1" {
		t.Fatalf("migrated Cached = %+v ok=%v err=%v (want hash %s)", cp, ok, err, wantHash)
	}
	var cmBytes, cmReadAt int64
	if err := st.db.QueryRow(`SELECT bytes, last_read_at FROM copy_meta WHERE node='d1' AND key='claude:active'`).Scan(&cmBytes, &cmReadAt); err != nil || cmBytes <= 0 || cmReadAt != 1700001234000 {
		t.Fatalf("migrated copy_meta = bytes:%d readAt:%d (%v)", cmBytes, cmReadAt, err)
	}

	var gotMsgs []Message
	for after := int64(0); ; {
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

	for _, q := range []SearchQuery{
		{Terms: []string{"v2 message 14"}, Limit: 10},
		{Terms: []string{"thought 38"}, Limit: 10},
		{Terms: []string{"migrated_output_sentinel"}, Limit: 10},
		{File: "migrate.go", Limit: 10},
	} {
		q.Validate()
		if r, held, err := st.SearchArchive(ctx, "d1", q, false); err != nil || !held || r.Partial || len(r.Hits) != 1 {
			t.Fatalf("migrated search %+v: r=%+v held=%v err=%v", q, r, held, err)
		}
	}
	if goneRes, held, err := st.SearchArchive(ctx, "d1", SearchQuery{Terms: []string{"retained gone copy"}, Limit: 10}, true); err != nil || !held || goneRes.Partial || len(goneRes.Hits) != 1 || goneRes.Hits[0].Key != "claude:gone" {
		t.Fatalf("migrated gone search = %+v held=%v err=%v", goneRes, held, err)
	}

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
	if active, err := st.exportActive(ctx); err != nil || !active {
		t.Fatalf("export_state lost: %v %v", active, err)
	}
	res, err := st.db.Exec(`INSERT INTO export_log(item) VALUES ('{"cursor":43}')`)
	if err != nil {
		t.Fatal(err)
	}
	if nextCursor, err := res.LastInsertId(); err != nil || nextCursor != 43 {
		t.Fatalf("next export_log cursor = %d (%v), want 43", nextCursor, err)
	}
}

func TestMigrateV3CopyEpochPreservationAndWALCheckpoint(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sessions.db")
	now := func() time.Time { return time.UnixMilli(1700009000000) }

	rawDB := openV2FixtureDB(t, path, true, false)
	mustExec(t, rawDB, `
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
		INSERT INTO copy_meta(node,key,bytes,last_read_at) VALUES ('d1','claude:keep_blank',123,0);
		INSERT INTO session_state(node,key,gone,purged,archive_rev,node_epoch,copy_epoch,pending_forget,live_rev) VALUES
		  ('d1','claude:keep_blank',0,0,1,'pe1','',0,1),
		  ('d1','claude:backfill_state',0,0,2,'pe1','',0,2);
		INSERT INTO messages(node,key,gen,id,seq,role,ts,text,kind) VALUES
		  ('d1','claude:keep_blank',1,1,1,'assistant',1700001000000,'hello blank epoch','text'),
		  ('d1','claude:backfill_state',1,1,1,'assistant',1700002000000,'hello backfill state','text'),
		  ('d1','claude:backfill_missing',1,1,1,'assistant',1700003000000,'hello backfill missing','text');
	`)

	// Hold a read-only snapshot on the WAL DB so PRAGMA wal_checkpoint(TRUNCATE) is busy.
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
	mustExec(t, rawDB, `UPDATE sessions SET title = 'Keep Blank Updated' WHERE key = 'claude:keep_blank'`)
	rawDB.Close()

	if badSt, err := OpenStore(path, now); err == nil {
		badSt.Close()
		roTx.Rollback()
		roDB.Close()
		t.Fatal("expected migrateV3 to fail when WAL checkpoint is busy, but it succeeded")
	}
	roTx.Rollback()
	roDB.Close()

	st, err := OpenStore(path, now)
	if err != nil {
		t.Fatalf("OpenStore retry after releasing WAL reader failed: %v", err)
	}
	defer st.Close()

	for _, tc := range []struct{ key, wantEpoch string }{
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
