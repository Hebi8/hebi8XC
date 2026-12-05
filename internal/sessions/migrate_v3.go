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
)

// schemaV3Tables creates all Schema 3 tables and indexes without triggers, so
// both brand-new stores and sibling-file migration can populate rows cleanly
// before installing triggers.
const schemaV3Tables = `
CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT NOT NULL) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS sessions (
  node         TEXT NOT NULL,
  key          TEXT NOT NULL,
  rev          INTEGER NOT NULL,
  deleted      INTEGER NOT NULL DEFAULT 0,
  print        TEXT NOT NULL DEFAULT '',
  agent        TEXT NOT NULL DEFAULT '',
  title        TEXT NOT NULL DEFAULT '',
  project      TEXT NOT NULL DEFAULT '',
  project_path TEXT NOT NULL DEFAULT '',
  branch       TEXT NOT NULL DEFAULT '',
  model        TEXT NOT NULL DEFAULT '',
  created_at   INTEGER NOT NULL DEFAULT 0,
  updated_at   INTEGER NOT NULL DEFAULT 0,
  messages     INTEGER NOT NULL DEFAULT 0,
  parent       TEXT NOT NULL DEFAULT '',
  spawned      INTEGER NOT NULL DEFAULT 0,
  archived     INTEGER NOT NULL DEFAULT 0,
  app          TEXT NOT NULL DEFAULT '',
  reader       TEXT NOT NULL DEFAULT '',
  tool_calls   INTEGER,
  tool_errors  INTEGER,
  tokens       TEXT NOT NULL DEFAULT 'null',
  files        TEXT NOT NULL DEFAULT 'null',
  structure    INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (node, key)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS sessions_rev ON sessions(node, rev);
CREATE INDEX IF NOT EXISTS sessions_updated ON sessions(updated_at DESC);
CREATE INDEX IF NOT EXISTS sessions_node_updated ON sessions(node, updated_at DESC);

CREATE TABLE IF NOT EXISTS nodes (
  node      TEXT PRIMARY KEY,
  name      TEXT NOT NULL DEFAULT '',
  epoch     TEXT NOT NULL DEFAULT '',
  cursor    INTEGER NOT NULL DEFAULT 0,
  synced_at INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS content (
  node        TEXT NOT NULL,
  key         TEXT NOT NULL,
  gen         INTEGER NOT NULL,
  rev         INTEGER NOT NULL,
  complete    INTEGER NOT NULL,
  fetched_at  INTEGER NOT NULL,
  format      INTEGER NOT NULL DEFAULT 0,
  last_id     INTEGER NOT NULL DEFAULT 0,
  msg_count   INTEGER NOT NULL DEFAULT 0,
  prefix_hash TEXT NOT NULL DEFAULT '',
  fidelity    INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (node, key)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS message_chunks (
  chunk_id   INTEGER PRIMARY KEY,
  node       TEXT NOT NULL,
  key        TEXT NOT NULL,
  gen        INTEGER NOT NULL,
  first_id   INTEGER NOT NULL,
  last_id    INTEGER NOT NULL,
  msg_count  INTEGER NOT NULL,
  raw_bytes  INTEGER NOT NULL,
  codec      INTEGER NOT NULL,
  data       BLOB NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS message_chunks_span
  ON message_chunks(node, key, gen, first_id, last_id, msg_count, chunk_id);

CREATE TABLE IF NOT EXISTS chunk_index (
  chunk_id   INTEGER PRIMARY KEY,
  node       TEXT NOT NULL,
  key        TEXT NOT NULL,
  gen        INTEGER NOT NULL,
  first_id   INTEGER NOT NULL,
  last_id    INTEGER NOT NULL,
  min_ts     INTEGER NOT NULL,
  max_ts     INTEGER NOT NULL,
  flags      INTEGER NOT NULL,
  gram_count INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS chunk_index_node_ts ON chunk_index(node, max_ts DESC, chunk_id);
CREATE INDEX IF NOT EXISTS chunk_index_key ON chunk_index(node, key, gen);

CREATE VIRTUAL TABLE IF NOT EXISTS chunk_fts USING fts5(
  grams,
  content='',
  contentless_delete=1,
  detail='none',
  tokenize='ascii'
);

CREATE TABLE IF NOT EXISTS search_files (
  node       TEXT NOT NULL,
  key        TEXT NOT NULL,
  gen        INTEGER NOT NULL,
  chunk_id   INTEGER NOT NULL,
  id         INTEGER NOT NULL,
  call       INTEGER NOT NULL,
  norm_path  TEXT NOT NULL,
  base_name  TEXT NOT NULL,
  op         TEXT NOT NULL,
  error      INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS search_files_base ON search_files(node, base_name);
CREATE INDEX IF NOT EXISTS search_files_norm ON search_files(node, norm_path);
CREATE INDEX IF NOT EXISTS search_files_key ON search_files(node, key, gen);
CREATE INDEX IF NOT EXISTS search_files_chunk ON search_files(chunk_id);

CREATE TABLE IF NOT EXISTS export_state (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  since INTEGER,
  initial_rev INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS export_log (
  cursor INTEGER PRIMARY KEY AUTOINCREMENT,
  item TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS export_scan (
  key TEXT PRIMARY KEY,
  rev INTEGER NOT NULL,
  g INTEGER NOT NULL,
  logged INTEGER NOT NULL,
  session TEXT NOT NULL,
  structured INTEGER NOT NULL
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS export_messages (
  key TEXT NOT NULL,
  g INTEGER NOT NULL,
  seq INTEGER NOT NULL,
  role TEXT NOT NULL,
  ts INTEGER NOT NULL,
  print TEXT NOT NULL,
  structured INTEGER NOT NULL,
  PRIMARY KEY (key, g, seq)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS copy_structure (
  node TEXT NOT NULL,
  key TEXT NOT NULL,
  gen INTEGER NOT NULL,
  rev INTEGER NOT NULL,
  level INTEGER,
  PRIMARY KEY (node, key)
) WITHOUT ROWID;
`

func removeSQLiteSidecars(path string) {
	for _, suf := range []string{"-wal", "-shm", "-journal"} {
		_ = os.Remove(path + suf)
	}
}

func removeSQLiteAll(path string) {
	removeSQLiteSidecars(path)
	_ = os.Remove(path)
}

func openSQLiteWAL(path string) (*sql.DB, error) {
	dsn := (&url.URL{
		Scheme:   "file",
		OmitHost: true,
		Path:     filepath.ToSlash(path),
		RawQuery: "_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)",
	}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func sqliteHasTable(db *sql.DB, name string) (bool, error) {
	var n int
	err := db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?`, name).Scan(&n)
	return n > 0, err
}

// migrateV3 builds a clean Schema 3 database beside s.path (never in /tmp),
// streams all active copies from old messages into compressed message_chunks,
// chunk_index and search_files, preserves all metadata, archive state and
// local export_* tables (including sqlite_sequence), verifies integrity, and
// atomically swaps the new file into place.
func (s *Store) migrateV3() error {
	ctx := context.Background()
	tmpPath := s.path + ".v3.tmp"
	removeSQLiteAll(tmpPath)

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("create v3 migration file: %w", err)
	}
	f.Close()
	if err := os.Chmod(tmpPath, 0o600); err != nil {
		removeSQLiteAll(tmpPath)
		return err
	}

	tmpDSN := (&url.URL{
		Scheme:   "file",
		OmitHost: true,
		Path:     filepath.ToSlash(tmpPath),
		RawQuery: "_pragma=busy_timeout(5000)&_pragma=journal_mode(MEMORY)&_pragma=synchronous(OFF)&_pragma=temp_store(MEMORY)",
	}).String()
	tmpDB, err := sql.Open("sqlite", tmpDSN)
	if err != nil {
		removeSQLiteAll(tmpPath)
		return fmt.Errorf("open v3 migration db: %w", err)
	}
	tmpDB.SetMaxOpenConns(1)

	swapped := false
	defer func() {
		if !swapped {
			if tmpDB != nil {
				tmpDB.Close()
			}
			removeSQLiteAll(tmpPath)
		}
	}()

	_, _ = s.db.Exec(`PRAGMA temp_store = MEMORY`)

	if _, err := tmpDB.Exec(schemaV3Tables + archiveSchema + `CREATE INDEX IF NOT EXISTS session_state_pending_forget ON session_state(node, key) WHERE pending_forget = 1;`); err != nil {
		return fmt.Errorf("init v3 schema: %w", err)
	}

	// Phase 1: Copy all metadata, archive state, and local export tables.
	tx, err := tmpDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := copyMetaAndTablesV3(ctx, s.db, tx); err != nil {
		tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}

	// Preserve existing copy_meta.last_read_at values and track which copies
	// already had a copy_meta row in oldDB so unknown copy_epoch == '' is
	// preserved rather than backfilled from nodes.epoch.
	oldReadAt := make(map[[2]string]int64)
	hadOldCopyMeta := make(map[[2]string]bool)
	if ok, err := sqliteHasTable(s.db, "copy_meta"); err != nil {
		return err
	} else if ok {
		rows, err := s.db.QueryContext(ctx, `SELECT node, key, last_read_at FROM copy_meta`)
		if err != nil {
			return err
		}
		for rows.Next() {
			var node, key string
			var at int64
			if err := rows.Scan(&node, &key, &at); err != nil {
				rows.Close()
				return err
			}
			k := [2]string{node, key}
			oldReadAt[k] = at
			hadOldCopyMeta[k] = true
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
	}

	// Phase 2: Stream every active copy from old content + messages into chunks.
	type oldContent struct {
		node, key string
		gen, rev  int64
		complete  int
		fetchedAt int64
		format    int
	}
	var copies []oldContent
	crows, err := s.db.QueryContext(ctx, `SELECT node, key, gen, rev, complete, fetched_at, format FROM content ORDER BY node, key`)
	if err != nil {
		return err
	}
	for crows.Next() {
		var c oldContent
		if err := crows.Scan(&c.node, &c.key, &c.gen, &c.rev, &c.complete, &c.fetchedAt, &c.format); err != nil {
			crows.Close()
			return err
		}
		copies = append(copies, c)
	}
	crows.Close()
	if err := crows.Err(); err != nil {
		return err
	}

	const copyBatchSize = 50
	for i := 0; i < len(copies); i += copyBatchSize {
		end := min(i+copyBatchSize, len(copies))
		btx, err := tmpDB.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		for _, c := range copies[i:end] {
			lastID, msgCount, prefixHash, err := migrateOneCopyV3(ctx, s.db, btx, c.node, c.key, c.gen)
			if err != nil {
				btx.Rollback()
				return fmt.Errorf("migrate copy %s/%s: %w", c.node, c.key, err)
			}
			fidelity := copyFidelityWire
			if c.complete == 1 {
				if msgCount == 0 {
					fidelity = copyFidelityArchive
				} else {
					var zeroToolCalls bool
					_ = btx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sessions WHERE node = ? AND key = ? AND deleted = 0 AND tool_calls = 0)`,
						c.node, c.key).Scan(&zeroToolCalls)
					if zeroToolCalls {
						fidelity = copyFidelityArchive
					} else if c.format >= 1 {
						var hasCall bool
						_ = btx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM chunk_index WHERE node = ? AND key = ? AND gen = ? AND (flags & ?) <> 0)`,
							c.node, c.key, c.gen, flagHasCalls|flagHasCallsDropped).Scan(&hasCall)
						if !hasCall {
							fidelity = copyFidelityArchive
						}
					}
				}
			}
			if _, err := btx.ExecContext(ctx, `
				INSERT INTO content(node, key, gen, rev, complete, fetched_at, format, last_id, msg_count, prefix_hash, fidelity)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				c.node, c.key, c.gen, c.rev, c.complete, c.fetchedAt, c.format, lastID, msgCount, prefixHash, fidelity); err != nil {
				btx.Rollback()
				return err
			}
			copyBytes, err := estimateCopyBytes(ctx, btx, c.node, c.key, c.gen)
			if err != nil {
				btx.Rollback()
				return err
			}
			readAt := oldReadAt[[2]string{c.node, c.key}]
			if readAt == 0 {
				readAt = c.fetchedAt
			}
			if _, err := btx.ExecContext(ctx, `
				INSERT OR REPLACE INTO copy_meta(node, key, bytes, last_read_at) VALUES (?, ?, ?, ?)`,
				c.node, c.key, copyBytes, readAt); err != nil {
				btx.Rollback()
				return err
			}
		}
		if err := btx.Commit(); err != nil {
			return err
		}
	}

	if _, err := tmpDB.ExecContext(ctx, `INSERT INTO chunk_fts(chunk_fts) VALUES('optimize')`); err != nil {
		return fmt.Errorf("optimize v3 chunk_fts: %w", err)
	}

	// Phase 3: Install triggers and finalize archive metadata backfills.
	ftx, err := tmpDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	// Backfill additive Stage-1 columns in case oldDB came from an earlier Stage 1 layout.
	if _, err := ftx.ExecContext(ctx, `
		UPDATE session_state
		SET live_rev = COALESCE((SELECT s.rev FROM sessions s WHERE s.node = session_state.node AND s.key = session_state.key AND s.deleted = 0), 0)
		WHERE live_rev = 0;
		UPDATE archived_self SET live_rev = rev WHERE live_rev = 0;
		UPDATE node_direct
		SET synced_at = COALESCE((SELECT n.synced_at FROM nodes n WHERE n.node = node_direct.node AND n.epoch = node_direct.epoch), 0)
		WHERE synced_at = 0;`); err != nil {
		ftx.Rollback()
		return err
	}
	if _, err := ftx.ExecContext(ctx, copyStructureSchema+archiveTriggers); err != nil {
		ftx.Rollback()
		return err
	}
	backfillStmt, err := ftx.PrepareContext(ctx, `
		INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, live_rev)
		SELECT c.node, c.key, 0, 0, 0, n.epoch, n.epoch, COALESCE(s.rev, 0)
		FROM content c
		JOIN nodes n ON n.node = c.node
		LEFT JOIN sessions s ON s.node = c.node AND s.key = c.key AND s.deleted = 0
		LEFT JOIN session_state ss ON ss.node = c.node AND ss.key = c.key
		WHERE c.node = ? AND c.key = ? AND n.epoch <> '' AND COALESCE(ss.gone, 0) = 0
		ON CONFLICT(node, key) DO UPDATE SET
		  copy_epoch = CASE WHEN session_state.copy_epoch = '' THEN excluded.copy_epoch ELSE session_state.copy_epoch END`)
	if err != nil {
		ftx.Rollback()
		return err
	}
	for _, c := range copies {
		if hadOldCopyMeta[[2]string{c.node, c.key}] {
			continue
		}
		if _, err := backfillStmt.ExecContext(ctx, c.node, c.key); err != nil {
			backfillStmt.Close()
			ftx.Rollback()
			return err
		}
	}
	backfillStmt.Close()
	if _, err := ftx.ExecContext(ctx, `
		INSERT OR IGNORE INTO node_direct(node, epoch, synced_at)
		SELECT node, epoch, synced_at FROM nodes WHERE epoch <> '' AND cursor > 0`); err != nil {
		ftx.Rollback()
		return err
	}
	if err := ftx.Commit(); err != nil {
		return err
	}

	var qc string
	if err := tmpDB.QueryRowContext(ctx, `PRAGMA quick_check`).Scan(&qc); err != nil {
		return fmt.Errorf("v3 quick_check: %w", err)
	}
	if qc != "ok" {
		return fmt.Errorf("v3 quick_check failed: %s", qc)
	}
	if err := tmpDB.Close(); err != nil {
		return fmt.Errorf("close v3 migration db: %w", err)
	}
	tmpDB = nil
	if err := os.Chmod(tmpPath, 0o600); err != nil {
		return err
	}
	sf, err := os.OpenFile(tmpPath, os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("open v3 migration file for sync: %w", err)
	}
	if err := sf.Sync(); err != nil {
		sf.Close()
		return fmt.Errorf("sync v3 migration file: %w", err)
	}
	if err := sf.Close(); err != nil {
		return fmt.Errorf("close v3 migration file after sync: %w", err)
	}

	// Verify old DB WAL is fully checkpointed before closing and removing sidecars
	// (Windows cannot rename over an open handle).
	var busy, logPages, ckptPages int
	if err := s.db.QueryRow(`PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &logPages, &ckptPages); err == nil && busy != 0 {
		return fmt.Errorf("checkpoint old db before v3 swap: busy (%d/%d pages)", ckptPages, logPages)
	} else if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("checkpoint old db before v3 swap: %w", err)
	}
	if err := s.db.Close(); err != nil {
		return fmt.Errorf("close old v2 db: %w", err)
	}
	s.db = nil
	removeSQLiteSidecars(s.path)
	if err := os.Rename(tmpPath, s.path); err != nil {
		return fmt.Errorf("swap v3 db into place: %w", err)
	}
	swapped = true
	if dir, err := os.Open(filepath.Dir(s.path)); err == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}

	newDB, err := openSQLiteWAL(s.path)
	if err != nil {
		return fmt.Errorf("reopen v3 db: %w", err)
	}
	s.db = newDB
	return nil
}

func migrateOneCopyV3(ctx context.Context, oldDB *sql.DB, dstTx *sql.Tx, node, key string, gen int64) (lastID, msgCount int64, prefixHash string, err error) {
	var buf []Message
	bufBytes := 0
	flush := func() error {
		if len(buf) == 0 {
			return nil
		}
		if _, err := insertChunkInTx(ctx, dstTx, node, key, gen, buf); err != nil {
			return err
		}
		buf = buf[:0]
		bufBytes = 0
		return nil
	}

	after := int64(0)
	for {
		rows, err := oldDB.QueryContext(ctx, `
			SELECT id, seq, sidechain, role, ts, text, truncated, kind, thinking, calls, usage, model, calls_dropped
			FROM messages
			WHERE node = ? AND key = ? AND gen = ? AND id > ?
			ORDER BY id ASC
			LIMIT 500`, node, key, gen, after)
		if err != nil {
			return 0, 0, "", err
		}
		var page []Message
		for rows.Next() {
			var m Message
			var callsRaw, usageRaw string
			if err := rows.Scan(&m.ID, &m.Seq, &m.Sidechain, &m.Role, &m.Time, &m.Text, &m.Truncated,
				&m.Kind, &m.Thinking, &callsRaw, &usageRaw, &m.Model, &m.CallsDropped); err != nil {
				rows.Close()
				return 0, 0, "", err
			}
			if err := json.Unmarshal([]byte(callsRaw), &m.Calls); err != nil {
				rows.Close()
				return 0, 0, "", err
			}
			if err := json.Unmarshal([]byte(usageRaw), &m.Usage); err != nil {
				rows.Close()
				return 0, 0, "", err
			}
			page = append(page, m)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return 0, 0, "", err
		}
		rows.Close()

		if len(page) == 0 {
			break
		}
		for _, m := range page {
			after = m.ID
			lastID = m.ID
			msgCount++
			prefixHash = nextPrefixHash(prefixHash, m)
			ms := MessageSize(m)
			if len(buf) > 0 && (len(buf) >= targetChunkMessages || bufBytes+ms > targetChunkRawBytes) {
				if err := flush(); err != nil {
					return 0, 0, "", err
				}
			}
			buf = append(buf, m)
			bufBytes += ms
		}
		if len(page) < 500 {
			break
		}
	}
	if err := flush(); err != nil {
		return 0, 0, "", err
	}
	return lastID, msgCount, prefixHash, nil
}

func copyMetaAndTablesV3(ctx context.Context, oldDB *sql.DB, dstTx *sql.Tx) error {
	// 1. meta (dropping obsolete search_schema / search_output_schema).
	mrows, err := oldDB.QueryContext(ctx, `SELECT k, v FROM meta`)
	if err != nil {
		return err
	}
	for mrows.Next() {
		var k, v string
		if err := mrows.Scan(&k, &v); err != nil {
			mrows.Close()
			return err
		}
		if k == "search_schema" || k == "search_output_schema" {
			continue
		}
		if _, err := dstTx.ExecContext(ctx, `INSERT OR REPLACE INTO meta(k, v) VALUES (?, ?)`, k, v); err != nil {
			mrows.Close()
			return err
		}
	}
	mrows.Close()
	if err := mrows.Err(); err != nil {
		return err
	}
	if _, err := dstTx.ExecContext(ctx, `INSERT OR REPLACE INTO meta(k, v) VALUES ('schema', '3'), ('archive_schema', '4')`); err != nil {
		return err
	}

	// Helper to copy a table intersecting desired cols with columns present in oldDB.
	copyTable := func(table string, desiredCols []string) error {
		ok, err := sqliteHasTable(oldDB, table)
		if err != nil || !ok {
			return err
		}
		haveCols := make(map[string]bool)
		trows, err := oldDB.QueryContext(ctx, `PRAGMA table_info(`+table+`)`)
		if err != nil {
			return err
		}
		for trows.Next() {
			var cid, notnull, pk int
			var name, ctype string
			var dflt sql.NullString
			if err := trows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
				trows.Close()
				return err
			}
			haveCols[name] = true
		}
		trows.Close()
		if err := trows.Err(); err != nil {
			return err
		}
		var cols []string
		for _, c := range desiredCols {
			if haveCols[c] {
				cols = append(cols, c)
			}
		}
		if len(cols) == 0 {
			return nil
		}
		colList := cols[0]
		placeholders := "?"
		for _, c := range cols[1:] {
			colList += ", " + c
			placeholders += ", ?"
		}
		rows, err := oldDB.QueryContext(ctx, `SELECT `+colList+` FROM `+table)
		if err != nil {
			return err
		}
		defer rows.Close()
		stmt, err := dstTx.PrepareContext(ctx, `INSERT INTO `+table+`(`+colList+`) VALUES (`+placeholders+`)`)
		if err != nil {
			return err
		}
		defer stmt.Close()
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		for rows.Next() {
			if err := rows.Scan(ptrs...); err != nil {
				return err
			}
			if _, err := stmt.ExecContext(ctx, vals...); err != nil {
				return err
			}
		}
		return rows.Err()
	}

	tables := []struct {
		name string
		cols []string
	}{
		{"nodes", []string{"node", "name", "epoch", "cursor", "synced_at"}},
		{"sessions", []string{"node", "key", "rev", "deleted", "print", "agent", "title", "project", "project_path", "branch", "model", "created_at", "updated_at", "messages", "parent", "spawned", "archived", "app", "reader", "tool_calls", "tool_errors", "tokens", "files", "structure"}},
		{"session_state", []string{"node", "key", "gone", "purged", "archive_rev", "node_epoch", "copy_epoch", "pending_forget", "live_rev"}},
		{"pending_forget_peers", []string{"node", "key", "peer"}},
		{"node_direct", []string{"node", "epoch", "synced_at"}},
		{"archived_self", []string{"node", "key", "rev", "live_rev", "node_epoch", "agent", "title", "project", "project_path", "branch", "model", "created_at", "updated_at", "messages", "parent", "spawned", "archived", "app", "reader", "tool_calls", "tool_errors", "tokens", "files", "structure"}},
		{"archive_cursors", []string{"archive_node", "epoch", "cursor", "synced_at"}},
		{"copy_structure", []string{"node", "key", "gen", "rev", "level"}},
		{"export_state", []string{"id", "since", "initial_rev"}},
		{"export_log", []string{"cursor", "item"}},
		{"export_scan", []string{"key", "rev", "g", "logged", "session", "structured"}},
		{"export_messages", []string{"key", "g", "seq", "role", "ts", "print", "structured"}},
	}
	for _, tbl := range tables {
		if err := copyTable(tbl.name, tbl.cols); err != nil {
			return fmt.Errorf("copy table %s: %w", tbl.name, err)
		}
	}

	// Preserve sqlite_sequence for export_log even when ack emptied export_log.
	if ok, err := sqliteHasTable(oldDB, "sqlite_sequence"); err != nil {
		return err
	} else if ok {
		var seq int64
		err := oldDB.QueryRowContext(ctx, `SELECT seq FROM sqlite_sequence WHERE name='export_log'`).Scan(&seq)
		if err == nil && seq > 0 {
			if _, err := dstTx.ExecContext(ctx, `DELETE FROM sqlite_sequence WHERE name='export_log'`); err != nil {
				return err
			}
			if _, err := dstTx.ExecContext(ctx, `INSERT INTO sqlite_sequence(name, seq) VALUES ('export_log', ?)`, seq); err != nil {
				return err
			}
		} else if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}

	return nil
}
