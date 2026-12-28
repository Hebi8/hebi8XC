package sessions

import (
	"context"
	"database/sql"
	"errors"
	"strconv"
)

// Tables for archive mirroring, retention (gone), explicit forget (purged),
// light-node LRU copy eviction, direct-epoch tracking, retryable forget
// delivery, and archive relay cursors.
const archiveSchema = `
CREATE TABLE IF NOT EXISTS copy_meta (
  node         TEXT NOT NULL,
  key          TEXT NOT NULL,
  bytes        INTEGER NOT NULL DEFAULT 0,
  last_read_at INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (node, key)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS copy_meta_lru ON copy_meta(last_read_at ASC, node, key);

CREATE TABLE IF NOT EXISTS session_state (
  node           TEXT NOT NULL,
  key            TEXT NOT NULL,
  gone           INTEGER NOT NULL DEFAULT 0,
  purged         INTEGER NOT NULL DEFAULT 0,
  archive_rev    INTEGER NOT NULL DEFAULT 0,
  node_epoch     TEXT NOT NULL DEFAULT '',
  copy_epoch     TEXT NOT NULL DEFAULT '',
  pending_forget INTEGER NOT NULL DEFAULT 0,
  live_rev       INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (node, key)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS session_state_archive_rev ON session_state(archive_rev) WHERE archive_rev > 0;

CREATE TABLE IF NOT EXISTS pending_forget_peers (
  node TEXT NOT NULL,
  key  TEXT NOT NULL,
  peer TEXT NOT NULL,
  PRIMARY KEY (node, key, peer)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS node_direct (
  node      TEXT PRIMARY KEY,
  epoch     TEXT NOT NULL DEFAULT '',
  synced_at INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS archived_self (
  node         TEXT NOT NULL,
  key          TEXT NOT NULL,
  rev          INTEGER NOT NULL DEFAULT 0,
  live_rev     INTEGER NOT NULL DEFAULT 0,
  node_epoch   TEXT NOT NULL DEFAULT '',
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

CREATE TABLE IF NOT EXISTS archive_cursors (
  archive_node TEXT PRIMARY KEY,
  epoch        TEXT NOT NULL DEFAULT '',
  cursor       INTEGER NOT NULL DEFAULT 0,
  synced_at    INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;
`

// Internal invariant triggers: maintain derived archive/purge metadata across
// content deletion, session updates, and node epoch changes. The obsolete
// copy_meta_insert/copy_meta_update self-deleting triggers from pre-Schema-3
// rollbacks are dropped on upgrade to archive_schema 4; all copy writers now
// update content, copy_structure, copy_meta, and copy_epoch together via
// finalizeCopyInTx.
const archiveTriggers = `
DROP TRIGGER IF EXISTS copy_meta_insert;
DROP TRIGGER IF EXISTS copy_meta_update;
DROP TRIGGER IF EXISTS copy_meta_delete;
DROP TRIGGER IF EXISTS session_state_archive_rev_insert;
DROP TRIGGER IF EXISTS session_state_archive_rev_update;
DROP TRIGGER IF EXISTS session_state_archive_rev_delete;
DROP TRIGGER IF EXISTS sessions_purged_insert;
DROP TRIGGER IF EXISTS sessions_purged_update;
DROP TRIGGER IF EXISTS node_direct_epoch_update;

CREATE TRIGGER copy_meta_delete AFTER DELETE ON content BEGIN
  DELETE FROM copy_meta WHERE node=old.node AND key=old.key;
  UPDATE session_state SET copy_epoch='' WHERE node=old.node AND key=old.key;
END;

CREATE TRIGGER session_state_archive_rev_insert AFTER INSERT ON sessions BEGIN
  UPDATE session_state SET
    archive_rev = 0,
    gone = 0,
    node_epoch = CASE WHEN new.deleted = 0 THEN '' ELSE node_epoch END,
    live_rev = 0
  WHERE node = new.node AND key = new.key;
END;
CREATE TRIGGER session_state_archive_rev_update AFTER UPDATE ON sessions BEGIN
  UPDATE session_state SET
    archive_rev = 0,
    gone = 0,
    node_epoch = CASE WHEN new.deleted = 0 THEN '' ELSE node_epoch END,
    live_rev = 0
  WHERE node = new.node AND key = new.key;
END;
CREATE TRIGGER session_state_archive_rev_delete AFTER DELETE ON sessions BEGIN
  UPDATE session_state SET archive_rev = 0, gone = 0, node_epoch = '', live_rev = 0
  WHERE node = old.node AND key = old.key;
END;

CREATE TRIGGER sessions_purged_insert AFTER INSERT ON sessions
WHEN new.deleted = 0 AND EXISTS (SELECT 1 FROM session_state ss WHERE ss.node = new.node AND ss.key = new.key AND ss.purged = 1)
BEGIN
  UPDATE sessions SET
    deleted = 1, print = '', title = '', project = '', project_path = '',
    branch = '', model = '', parent = '', messages = 0,
    app = '', reader = '', tool_calls = NULL, tool_errors = NULL,
    tokens = 'null', files = 'null', structure = 0
  WHERE node = new.node AND key = new.key;
END;
CREATE TRIGGER sessions_purged_update AFTER UPDATE ON sessions
WHEN new.deleted = 0 AND EXISTS (SELECT 1 FROM session_state ss WHERE ss.node = new.node AND ss.key = new.key AND ss.purged = 1)
BEGIN
  UPDATE sessions SET
    rev = CASE WHEN old.deleted = 1 THEN old.rev ELSE new.rev END,
    deleted = 1, print = '', title = '', project = '', project_path = '',
    branch = '', model = '', parent = '', messages = 0,
    app = '', reader = '', tool_calls = NULL, tool_errors = NULL,
    tokens = 'null', files = 'null', structure = 0
  WHERE node = new.node AND key = new.key;
END;

CREATE TRIGGER node_direct_epoch_update AFTER UPDATE OF epoch ON nodes WHEN new.epoch <> old.epoch BEGIN
  DELETE FROM node_direct WHERE node=new.node;
END;
`

func tableHasColumn(tx *sql.Tx, table, col string) (bool, error) {
	cols, err := tx.Query(`PRAGMA table_info(` + table + `)`)
	if err != nil {
		return false, err
	}
	defer cols.Close()
	for cols.Next() {
		var cid int
		var name, ctype string
		var notnull int
		var dflt sql.NullString
		var pk int
		if err := cols.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			return false, err
		}
		if name == col {
			return true, nil
		}
	}
	return false, cols.Err()
}

func (s *Store) migrateArchive() error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(archiveSchema); err != nil {
		return err
	}
	// Ensure additive columns exist on stores created by earlier Stage 1 builds.
	hasPendingForget, err := tableHasColumn(tx, "session_state", "pending_forget")
	if err != nil {
		return err
	}
	if !hasPendingForget {
		if _, err := tx.Exec(`ALTER TABLE session_state ADD COLUMN pending_forget INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
	}
	hasLiveRev, err := tableHasColumn(tx, "session_state", "live_rev")
	if err != nil {
		return err
	}
	if !hasLiveRev {
		if _, err := tx.Exec(`ALTER TABLE session_state ADD COLUMN live_rev INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
		if _, err := tx.Exec(`
			UPDATE session_state
			SET live_rev = COALESCE((SELECT s.rev FROM sessions s WHERE s.node = session_state.node AND s.key = session_state.key AND s.deleted = 0), 0)
			WHERE live_rev = 0`); err != nil {
			return err
		}
	}
	hasArchivedSelfLiveRev, err := tableHasColumn(tx, "archived_self", "live_rev")
	if err != nil {
		return err
	}
	if !hasArchivedSelfLiveRev {
		if _, err := tx.Exec(`ALTER TABLE archived_self ADD COLUMN live_rev INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
		if _, err := tx.Exec(`UPDATE archived_self SET live_rev = rev WHERE live_rev = 0`); err != nil {
			return err
		}
	}
	hasNodeDirectSyncedAt, err := tableHasColumn(tx, "node_direct", "synced_at")
	if err != nil {
		return err
	}
	if !hasNodeDirectSyncedAt {
		if _, err := tx.Exec(`ALTER TABLE node_direct ADD COLUMN synced_at INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
		if _, err := tx.Exec(`
			UPDATE node_direct
			SET synced_at = COALESCE((SELECT n.synced_at FROM nodes n WHERE n.node = node_direct.node AND n.epoch = node_direct.epoch), 0)
			WHERE synced_at = 0`); err != nil {
			return err
		}
	}
	hasContentFidelity, err := tableHasColumn(tx, "content", "fidelity")
	if err != nil {
		return err
	}
	if !hasContentFidelity {
		if _, err := tx.Exec(`ALTER TABLE content ADD COLUMN fidelity INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
		// Temporarily drop update triggers on content inside this migration tx
		// so promoting zero-call copies to fidelity=1 preserves copy_structure
		// and copy_meta intact; copyStructureSchema recreates copy_structure_update
		// immediately below and archiveTriggers drops obsolete copy_meta_update.
		if _, err := tx.Exec(`DROP TRIGGER IF EXISTS copy_structure_update; DROP TRIGGER IF EXISTS copy_meta_update;`); err != nil {
			return err
		}
		// Complete copies with zero tool calls are byte-identical under 4 KiB
		// and 64 KiB call limits; promote them to archive fidelity on migration
		// so symmetric mirrors never trigger a full-DB re-pull storm.
		if _, err := tx.Exec(`
			UPDATE content SET fidelity = 1
			WHERE fidelity = 0 AND complete = 1
			  AND (
			    msg_count = 0
			    OR EXISTS (
			      SELECT 1 FROM sessions s
			      WHERE s.node = content.node AND s.key = content.key AND s.deleted = 0 AND s.tool_calls = 0
			    )
			    OR (format >= 1 AND NOT EXISTS (
			      SELECT 1 FROM chunk_index ci
			      WHERE ci.node = content.node AND ci.key = content.key AND ci.gen = content.gen
			        AND (ci.flags & ?) <> 0
			    ))
			  )`, flagHasCalls|flagHasCallsDropped); err != nil {
			return err
		}
		if _, err := tx.Exec(copyStructureSchema); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(`CREATE INDEX IF NOT EXISTS session_state_pending_forget ON session_state(node, key) WHERE pending_forget = 1`); err != nil {
		return err
	}

	var archVer string
	_ = tx.QueryRow(`SELECT v FROM meta WHERE k = 'archive_schema'`).Scan(&archVer)
	if archVer != "4" {
		if _, err := tx.Exec(archiveTriggers); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT OR REPLACE INTO meta(k, v) VALUES ('archive_schema', '4')`); err != nil {
			return err
		}
	}
	// Backfill copy_epoch for any non-gone copy whose copy_meta was removed or
	// absent (created by an older or rolled-back build, which always keeps
	// content bound to nodes.epoch).
	if _, err := tx.Exec(`
		INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, live_rev)
		SELECT c.node, c.key, 0, 0, 0, n.epoch, n.epoch, COALESCE(s.rev, 0)
		FROM content c
		JOIN nodes n ON n.node = c.node
		LEFT JOIN sessions s ON s.node = c.node AND s.key = c.key AND s.deleted = 0
		LEFT JOIN session_state ss ON ss.node = c.node AND ss.key = c.key
		WHERE n.epoch <> '' AND COALESCE(ss.gone, 0) = 0
		  AND NOT EXISTS (SELECT 1 FROM copy_meta cm WHERE cm.node = c.node AND cm.key = c.key)
		ON CONFLICT(node, key) DO UPDATE SET
		  copy_epoch = CASE WHEN session_state.copy_epoch = '' THEN excluded.copy_epoch ELSE session_state.copy_epoch END`); err != nil {
		return err
	}
	// Backfill copy_meta for any copies whose copy_meta row was invalidated or absent.
	if _, err := tx.Exec(`
		INSERT OR IGNORE INTO copy_meta(node, key, bytes, last_read_at)
		SELECT c.node, c.key,
		  COALESCE((SELECT SUM(length(mc.data) + 64) FROM message_chunks mc WHERE mc.node=c.node AND mc.key=c.key AND mc.gen=c.gen), 0)
		  + COALESCE((SELECT SUM(ci.gram_count * 2 + 64) FROM chunk_index ci WHERE ci.node=c.node AND ci.key=c.key AND ci.gen=c.gen), 0)
		  + COALESCE((SELECT COUNT(*) * 80 FROM search_files sf WHERE sf.node=c.node AND sf.key=c.key AND sf.gen=c.gen), 0),
		  c.fetched_at
		FROM content c
		WHERE NOT EXISTS (SELECT 1 FROM copy_meta cm WHERE cm.node=c.node AND cm.key=c.key)`); err != nil {
		return err
	}
	// Backfill direct_epoch for nodes that were already synced directly (cursor > 0).
	if _, err := tx.Exec(`
		INSERT OR IGNORE INTO node_direct(node, epoch, synced_at)
		SELECT node, epoch, synced_at FROM nodes WHERE epoch <> '' AND cursor > 0`); err != nil {
		return err
	}
	return tx.Commit()
}

// nextArchiveSeq loads the current monotonic archive revision counter inside tx.
func loadArchiveSeq(ctx context.Context, tx *sql.Tx) (int64, error) {
	var seq int64
	var raw string
	err := tx.QueryRowContext(ctx, `SELECT v FROM meta WHERE k = 'archive_seq'`).Scan(&raw)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	if err == nil {
		seq, _ = strconv.ParseInt(raw, 10, 64)
	}
	var maxRev int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(archive_rev), 0) FROM session_state`).Scan(&maxRev); err != nil {
		return 0, err
	}
	if maxRev > seq {
		seq = maxRev
	}
	return seq, nil
}

func saveArchiveSeq(ctx context.Context, tx *sql.Tx, seq int64) error {
	_, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO meta(k, v) VALUES ('archive_seq', ?)`, strconv.FormatInt(seq, 10))
	return err
}
