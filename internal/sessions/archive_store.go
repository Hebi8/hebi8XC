package sessions

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"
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

// archiveChange is one entry of GET /v1/archive/sessions.
type archiveChange struct {
	ArchiveRev     int64  `json:"archive_rev"`
	Node           string `json:"node"`
	NodeName       string `json:"node_name,omitempty"`
	NodeEpoch      string `json:"node_epoch,omitempty"`
	OriginSyncedAt int64  `json:"origin_synced_at,omitempty"`
	LiveRev        int64  `json:"live_rev,omitempty"`
	CopyRev        int64  `json:"copy_rev,omitempty"`
	Change
}

// archiveChangesPage is the answer of GET /v1/archive/sessions.
type archiveChangesPage struct {
	Epoch   string          `json:"epoch"`
	Changes []archiveChange `json:"changes"`
	More    bool            `json:"more"`
}

// EnsureArchiveRevs assigns monotonic archive_rev numbers to any remote
// sessions already in the store when a node is switched into archive mode,
// or after a rolled-back binary modified or deleted tracked rows.
func (s *Store) EnsureArchiveRevs(ctx context.Context, self string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `
		SELECT s.node, s.key, s.rev, s.deleted, COALESCE(n.epoch, '')
		FROM sessions s
		LEFT JOIN nodes n ON n.node = s.node
		LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		WHERE s.node <> ?
		  AND (s.deleted = 0 OR ss.node IS NOT NULL)
		  AND COALESCE(ss.archive_rev, 0) = 0
		  AND (n.node IS NULL OR n.synced_at > 0 OR COALESCE(ss.gone, 0) = 1 OR COALESCE(ss.purged, 0) = 1)
		ORDER BY s.node, s.rev, s.key`, self)
	if err != nil {
		return err
	}
	type item struct {
		node, key, epoch string
		rev              int64
		deleted          bool
	}
	var missing []item
	for rows.Next() {
		var it item
		if err := rows.Scan(&it.node, &it.key, &it.rev, &it.deleted, &it.epoch); err != nil {
			rows.Close()
			return err
		}
		missing = append(missing, it)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	if len(missing) == 0 {
		return nil
	}
	seq, err := loadArchiveSeq(ctx, tx)
	if err != nil {
		return err
	}
	for _, it := range missing {
		seq++
		liveRev := it.rev
		if it.deleted {
			liveRev = 0
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, live_rev)
			VALUES (?, ?, 0, 0, ?, ?, '', ?)
			ON CONFLICT(node, key) DO UPDATE SET
			  archive_rev = excluded.archive_rev,
			  node_epoch = CASE WHEN session_state.node_epoch = '' THEN excluded.node_epoch ELSE session_state.node_epoch END,
			  live_rev = CASE WHEN session_state.gone = 1 AND session_state.live_rev > 0 THEN session_state.live_rev ELSE excluded.live_rev END`,
			it.node, it.key, seq, it.epoch, liveRev); err != nil {
			return err
		}
	}
	if err := saveArchiveSeq(ctx, tx, seq); err != nil {
		return err
	}
	return tx.Commit()
}

// ArchiveChanges returns archived remote session changes with archive_rev > after.
func (s *Store) ArchiveChanges(ctx context.Context, self string, after int64, limit int) ([]archiveChange, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+sessionColumnsPrefixed+`,
		       ss.archive_rev, ss.node, COALESCE(n.name, ''),
		       COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')),
		       CASE WHEN COALESCE(n.epoch, '') <> ''
		             AND COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')) = COALESCE(n.epoch, '')
		            THEN COALESCE(n.synced_at, 0) ELSE 0 END,
		       COALESCE(ss.live_rev, 0),
		       COALESCE(c.rev, 0), s.rev, s.deleted, ss.purged, ss.gone
		FROM session_state ss
		JOIN sessions s ON s.node = ss.node AND s.key = ss.key
		LEFT JOIN nodes n ON n.node = ss.node
		LEFT JOIN content c ON c.node = ss.node AND c.key = ss.key
		WHERE ss.archive_rev > ? AND ss.node <> ?
		ORDER BY ss.archive_rev ASC
		LIMIT ?`, after, self, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []archiveChange
	for rows.Next() {
		var c archiveChange
		var copyRev int64
		if c.Session, err = scanSession(rows.Scan,
			&c.ArchiveRev, &c.Node, &c.NodeName, &c.NodeEpoch,
			&c.OriginSyncedAt, &c.LiveRev,
			&copyRev, &c.Rev, &c.Deleted, &c.Purged, &c.Gone); err != nil {
			return nil, err
		}
		if c.Deleted {
			c.LiveRev = 0
		} else if !c.Gone || c.LiveRev == 0 {
			c.LiveRev = c.Rev
		}
		if c.Gone && copyRev > 0 {
			c.CopyRev = copyRev
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// archiveCursor is the progress of pulling /v1/archive/sessions from one archive peer.
type archiveCursor struct {
	Epoch  string
	Cursor int64
}

func (s *Store) archiveCursor(ctx context.Context, archiveNode string) (archiveCursor, error) {
	var c archiveCursor
	err := s.db.QueryRowContext(ctx, `SELECT epoch, cursor FROM archive_cursors WHERE archive_node = ?`, archiveNode).
		Scan(&c.Epoch, &c.Cursor)
	if errors.Is(err, sql.ErrNoRows) {
		return archiveCursor{}, nil
	}
	return c, err
}

// ApplyArchive merges one page of /v1/archive/sessions from archiveNode into a
// light node's store without touching nodes[origin].cursor.
func (s *Store) ApplyArchive(ctx context.Context, self, archiveNode, epoch string, page []archiveChange, cursor int64, done bool) error {
	return s.applyArchive(ctx, self, archiveNode, epoch, page, cursor, done, false)
}

func (s *Store) applyArchive(ctx context.Context, self, archiveNode, epoch string, page []archiveChange, cursor int64, done, archive bool) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	now := s.now().UnixMilli()
	touchedNodes := make(map[string]bool)

	for _, c := range page {
		if c.Node == "" || c.Node == archiveNode || c.Key == "" {
			continue
		}
		c.Session = clamp(c.Session)

		if c.Node == self {
			if err := s.applyArchiveSelf(ctx, tx, self, archiveNode, c); err != nil {
				return err
			}
			continue
		}

		// Ensure nodes row exists so unknown/offline origin nodes are listed
		// and resolved cleanly, without ever corrupting nodes[origin].cursor
		// or synthesizing a fake origin synced_at from local receive time.
		// Historical gone/deleted entries without a known origin_synced_at
		// must not pin nodes.epoch to a superseded epoch.
		initEpoch := c.NodeEpoch
		if (c.Gone || c.Deleted) && c.OriginSyncedAt == 0 {
			initEpoch = ""
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO nodes(node, name, epoch, cursor, synced_at) VALUES (?, ?, ?, 0, ?)
			ON CONFLICT(node) DO UPDATE SET
			  name = CASE WHEN nodes.name = '' AND excluded.name <> '' THEN excluded.name ELSE nodes.name END,
			  epoch = CASE WHEN nodes.epoch = '' AND excluded.epoch <> '' THEN excluded.epoch ELSE nodes.epoch END,
			  synced_at = CASE
			    WHEN ? > 0 AND (nodes.epoch = excluded.epoch OR (nodes.epoch = '' AND excluded.epoch <> '')) AND ? > nodes.synced_at THEN ?
			    ELSE nodes.synced_at
			  END`,
			c.Node, c.NodeName, initEpoch, c.OriginSyncedAt,
			c.OriginSyncedAt, c.OriginSyncedAt, c.OriginSyncedAt); err != nil {
			return err
		}

		var isGone, isPurged, hasPendingForget bool
		var stateEpoch string
		var stateLiveRev int64
		err := tx.QueryRowContext(ctx, `SELECT gone, purged, pending_forget, node_epoch, live_rev FROM session_state WHERE node = ? AND key = ?`,
			c.Node, c.Key).Scan(&isGone, &isPurged, &hasPendingForget, &stateEpoch, &stateLiveRev)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		var haveRow bool
		var haveRev int64
		var haveDeleted bool
		err = tx.QueryRowContext(ctx, `SELECT rev, deleted FROM sessions WHERE node = ? AND key = ?`,
			c.Node, c.Key).Scan(&haveRev, &haveDeleted)
		if err == nil {
			haveRow = true
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		if c.Deleted && c.Purged {
			if isPurged {
				if hasPendingForget {
					stillPending, err := ackPendingForgetPeersInTx(ctx, tx, c.Node, c.Key, archiveNode)
					if err != nil {
						return err
					}
					if !stillPending {
						if _, err := tx.ExecContext(ctx, `UPDATE session_state SET pending_forget = 0 WHERE node = ? AND key = ?`, c.Node, c.Key); err != nil {
							return err
						}
					}
				}
				if archive && (!haveRow || !haveDeleted) {
					agent, _, _ := strings.Cut(c.Key, ":")
					if _, err := tx.ExecContext(ctx, `
						INSERT INTO sessions(node, key, rev, deleted, agent) VALUES (?, ?, ?, 1, ?)
						ON CONFLICT(node, key) DO UPDATE SET
						  deleted = 1, print = '', title = '', project = '', project_path = '',
						  branch = '', model = '', parent = '', messages = 0,
						  app = '', reader = '', tool_calls = NULL, tool_errors = NULL, tokens = 'null', files = 'null', structure = 0`,
						c.Node, c.Key, c.Rev, agent); err != nil {
						return err
					}
				}
				continue
			}

			if _, err := tx.ExecContext(ctx, `DELETE FROM content WHERE node = ? AND key = ?`, c.Node, c.Key); err != nil {
				return err
			}
			if err := deleteCopyAllGensInTx(ctx, tx, c.Node, c.Key); err != nil {
				return err
			}
			stillPending, err := ackPendingForgetPeersInTx(ctx, tx, c.Node, c.Key, archiveNode)
			if err != nil {
				return err
			}
			pendingInt := 0
			if stillPending {
				pendingInt = 1
			}
			if archive {
				agent, _, _ := strings.Cut(c.Key, ":")
				res, err := tx.ExecContext(ctx, `
					UPDATE sessions SET rev = CASE WHEN ? > rev THEN ? ELSE rev END,
					       deleted = 1, print = '', title = '', project = '', project_path = '',
					       branch = '', model = '', parent = '', messages = 0,
					       app = '', reader = '', tool_calls = NULL, tool_errors = NULL, tokens = 'null', files = 'null', structure = 0
					WHERE node = ? AND key = ?`, c.Rev, c.Rev, c.Node, c.Key)
				if err != nil {
					return err
				}
				affected, _ := res.RowsAffected()
				if affected == 0 {
					if _, err := tx.ExecContext(ctx, `
						INSERT INTO sessions(node, key, rev, deleted, agent) VALUES (?, ?, ?, 1, ?)`,
						c.Node, c.Key, c.Rev, agent); err != nil {
						return err
					}
				}
				if _, err := tx.ExecContext(ctx, `
					INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, pending_forget, live_rev)
					VALUES (?, ?, 0, 1, 0, ?, '', ?, 0)
					ON CONFLICT(node, key) DO UPDATE SET
					  gone = 0, purged = 1, archive_rev = 0,
					  node_epoch = CASE WHEN excluded.node_epoch <> '' THEN excluded.node_epoch ELSE session_state.node_epoch END,
					  copy_epoch = '', pending_forget = excluded.pending_forget, live_rev = 0`,
					c.Node, c.Key, c.NodeEpoch, pendingInt); err != nil {
					return err
				}
			} else {
				if _, err := tx.ExecContext(ctx, `DELETE FROM sessions WHERE node = ? AND key = ?`, c.Node, c.Key); err != nil {
					return err
				}
				if _, err := tx.ExecContext(ctx, `
					INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, pending_forget, live_rev)
					VALUES (?, ?, 0, 1, 0, ?, '', ?, 0)
					ON CONFLICT(node, key) DO UPDATE SET gone = 0, purged = 1, node_epoch = excluded.node_epoch, copy_epoch = '', pending_forget = excluded.pending_forget, live_rev = 0`,
					c.Node, c.Key, c.NodeEpoch, pendingInt); err != nil {
					return err
				}
			}
			continue
		}

		if isPurged {
			continue
		}

		var nodeEpoch string
		var nodeSyncedAt int64
		if err := tx.QueryRowContext(ctx, `SELECT epoch, synced_at FROM nodes WHERE node = ?`, c.Node).Scan(&nodeEpoch, &nodeSyncedAt); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		var directEpoch string
		var directSyncedAt int64
		if err := tx.QueryRowContext(ctx, `SELECT epoch, synced_at FROM node_direct WHERE node = ?`, c.Node).Scan(&directEpoch, &directSyncedAt); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		adoptDirectEpoch := directEpoch != "" && c.NodeEpoch != "" && c.NodeEpoch != directEpoch &&
			c.OriginSyncedAt > directSyncedAt && directSyncedAt > 0
		adoptRelayedEpoch := directEpoch == "" && !c.Deleted &&
			c.NodeEpoch != "" && nodeEpoch != "" && c.NodeEpoch != nodeEpoch &&
			c.OriginSyncedAt > nodeSyncedAt && c.OriginSyncedAt > 0
		if adoptDirectEpoch || adoptRelayedEpoch {
			// Archive synced with origin more recently than this node's last
			// contact: adopt the rebuilt origin epoch while keeping any
			// retained gone=1 sessions (and, on an archive node, any mirrored
			// copies) from the superseded epoch.
			oldEpoch := directEpoch
			if oldEpoch == "" {
				oldEpoch = nodeEpoch
			}
			if archive {
				if err := transitionOldEpochForArchiveInTx(ctx, tx, c.Node, oldEpoch); err != nil {
					return err
				}
			} else {
				if err := deleteNodeNonGoneCopiesInTx(ctx, tx, c.Node); err != nil {
					return err
				}
				if _, err := tx.ExecContext(ctx, `
					DELETE FROM session_state WHERE node = ? AND gone = 0 AND purged = 0 AND pending_forget = 0`,
					c.Node); err != nil {
					return err
				}
			}
			if _, err := tx.ExecContext(ctx, `
				UPDATE nodes SET epoch = ?, cursor = 0,
				  synced_at = CASE WHEN ? > synced_at THEN ? ELSE synced_at END
				WHERE node = ?`,
				c.NodeEpoch, c.OriginSyncedAt, c.OriginSyncedAt, c.Node); err != nil {
				return err
			}
			if adoptDirectEpoch {
				if _, err := tx.ExecContext(ctx, `
					INSERT INTO node_direct(node, epoch, synced_at) VALUES (?, ?, ?)
					ON CONFLICT(node) DO UPDATE SET epoch = excluded.epoch, synced_at = excluded.synced_at`,
					c.Node, c.NodeEpoch, c.OriginSyncedAt); err != nil {
					return err
				}
				directEpoch = c.NodeEpoch
				directSyncedAt = c.OriginSyncedAt
			}
			nodeEpoch = c.NodeEpoch
			nodeSyncedAt = max(nodeSyncedAt, c.OriginSyncedAt)
			if !isGone {
				haveRow, haveRev, haveDeleted = false, 0, false
				stateEpoch = ""
				stateLiveRev = 0
				if archive {
					// Re-check row state in case transitionOldEpochForArchiveInTx
					// preserved a mirrored copy as gone=1 under oldEpoch.
					err = tx.QueryRowContext(ctx, `SELECT gone, node_epoch, live_rev FROM session_state WHERE node = ? AND key = ?`,
						c.Node, c.Key).Scan(&isGone, &stateEpoch, &stateLiveRev)
					if err != nil && !errors.Is(err, sql.ErrNoRows) {
						return err
					}
					err = tx.QueryRowContext(ctx, `SELECT rev, deleted FROM sessions WHERE node = ? AND key = ?`,
						c.Node, c.Key).Scan(&haveRev, &haveDeleted)
					if err == nil {
						haveRow = true
					} else if !errors.Is(err, sql.ErrNoRows) {
						return err
					}
				}
			}
		}

		rowEpoch := stateEpoch
		if rowEpoch == "" {
			rowEpoch = nodeEpoch
		}
		currentEpoch := directEpoch
		if currentEpoch == "" {
			currentEpoch = nodeEpoch
		}
		epochMatchesDirect := directEpoch == "" || c.NodeEpoch == directEpoch
		epochMatchesCurrent := epochMatchesDirect && (nodeEpoch == "" || c.NodeEpoch == "" || c.NodeEpoch == nodeEpoch)

		if c.Deleted {
			// Normal deletion relayed by archive (archive held no copy).
			// Never let a different-epoch archive entry touch a directly
			// observed or newer relayed feed, and never delete if already gone,
			// already deleted, or newer locally.
			if epochMatchesCurrent && !isGone && haveRow && !haveDeleted && (c.NodeEpoch == "" || rowEpoch == "" || c.NodeEpoch == rowEpoch) && haveRev <= c.Rev {
				if archive {
					var hasCopy bool
					if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM content WHERE node = ? AND key = ?)`, c.Node, c.Key).Scan(&hasCopy); err != nil {
						return err
					}
					if hasCopy {
						// This archive holds a copy even though the sibling did not:
						// retain as gone=1 so the sibling can adopt and backfill it.
						if c.Rev > haveRev {
							if _, err := tx.ExecContext(ctx, `UPDATE sessions SET rev = ? WHERE node = ? AND key = ?`, c.Rev, c.Node, c.Key); err != nil {
								return err
							}
						}
						liveRev := stateLiveRev
						if liveRev == 0 {
							liveRev = haveRev
						}
						ep := rowEpoch
						if ep == "" {
							ep = c.NodeEpoch
						}
						if _, err := tx.ExecContext(ctx, `
							INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, live_rev)
							VALUES (?, ?, 1, 0, 0, ?, '', ?)
							ON CONFLICT(node, key) DO UPDATE SET
							  gone = 1, purged = 0, archive_rev = 0,
							  node_epoch = CASE WHEN session_state.node_epoch = '' THEN excluded.node_epoch ELSE session_state.node_epoch END,
							  live_rev = CASE WHEN session_state.live_rev > 0 THEN session_state.live_rev ELSE excluded.live_rev END`,
							c.Node, c.Key, ep, liveRev); err != nil {
							return err
						}
					} else {
						if _, err := tx.ExecContext(ctx, `
							UPDATE sessions SET rev = ?, deleted = 1, print = '', title = '', project = '', project_path = '',
							       branch = '', model = '', parent = '', messages = 0,
							       app = '', reader = '', tool_calls = NULL, tool_errors = NULL, tokens = 'null', files = 'null', structure = 0
							WHERE node = ? AND key = ?`, c.Rev, c.Node, c.Key); err != nil {
							return err
						}
						if _, err := tx.ExecContext(ctx, `
							INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, live_rev)
							VALUES (?, ?, 0, 0, 0, ?, '', 0)
							ON CONFLICT(node, key) DO UPDATE SET
							  gone = 0, purged = 0, archive_rev = 0,
							  node_epoch = CASE WHEN excluded.node_epoch <> '' THEN excluded.node_epoch ELSE session_state.node_epoch END,
							  copy_epoch = '', live_rev = 0`,
							c.Node, c.Key, c.NodeEpoch); err != nil {
							return err
						}
					}
				} else {
					for _, table := range []string{"sessions", "content"} {
						if _, err := tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE node = ? AND key = ?`, c.Node, c.Key); err != nil {
							return err
						}
					}
					if err := deleteCopyAllGensInTx(ctx, tx, c.Node, c.Key); err != nil {
						return err
					}
					if _, err := tx.ExecContext(ctx, `DELETE FROM session_state WHERE node = ? AND key = ? AND purged = 0 AND pending_forget = 0`, c.Node, c.Key); err != nil {
						return err
					}
				}
			}
			continue
		}

		// Live or gone session from archive. sessions.rev tracks feed ordering
		// (including deletion rev for gone entries); session_state.live_rev
		// tracks the last live revision on origin for staleness detection.
		effectiveRev := c.Rev
		liveRev := c.LiveRev
		if liveRev == 0 {
			liveRev = c.Rev
		}
		sameEpoch := c.NodeEpoch == "" || rowEpoch == "" || c.NodeEpoch == rowEpoch

		if c.Gone {
			if !epochMatchesCurrent {
				// Never let a lagging/different-epoch archive entry overwrite an
				// active session or any row belonging to currentEpoch. An
				// older-epoch gone entry for a key absent from currentEpoch may
				// still be retained with its own node_epoch.
				if haveRow && !haveDeleted && (!isGone || (currentEpoch != "" && rowEpoch == currentEpoch)) {
					continue
				}
				if haveRow && !haveDeleted && isGone && c.NodeEpoch != "" && rowEpoch == c.NodeEpoch && haveRev >= effectiveRev && stateLiveRev >= liveRev {
					continue
				}
				if haveRow && !haveDeleted && isGone && c.NodeEpoch != "" && rowEpoch != "" && rowEpoch != c.NodeEpoch {
					continue
				}
			} else {
				if haveRow && sameEpoch && haveRev > c.Rev {
					// Converge in both arrival orders: if we have a newer row in the
					// same epoch (e.g. session recreated after an earlier gone rev),
					// keep it.
					continue
				}
				if haveRow && !haveDeleted && isGone && sameEpoch && haveRev >= effectiveRev && stateLiveRev >= liveRev {
					// Already recorded as gone at >= (rev, live_rev) in the same
					// epoch: skip without writing so archive_rev stays strictly
					// monotonic and dual-archive sync converges in one hop.
					continue
				}
			}
			if err := upsert(ctx, tx, c.Node, c.Session, effectiveRev, ""); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, live_rev)
				VALUES (?, ?, 1, 0, 0, ?, '', ?)
				ON CONFLICT(node, key) DO UPDATE SET
				  gone = 1, purged = 0,
				  node_epoch = CASE WHEN excluded.node_epoch <> '' THEN excluded.node_epoch ELSE session_state.node_epoch END,
				  live_rev = excluded.live_rev`,
				c.Node, c.Key, c.NodeEpoch, liveRev); err != nil {
				return err
			}
			touchedNodes[c.Node] = true
			continue
		}

		// Non-gone session relayed from archive (e.g. for an offline peer).
		// Only accept active rows matching our adopted current epoch; lagging or
		// unadopted epochs are dropped, and within the same epoch never
		// overwrite a newer or equal revision (including a gone or deleted
		// tombstone at a higher rev).
		if !epochMatchesCurrent {
			continue
		}
		if haveRow && sameEpoch && haveRev >= c.Rev {
			continue
		}
		if err := upsert(ctx, tx, c.Node, c.Session, c.Rev, ""); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, live_rev)
			VALUES (?, ?, 0, 0, 0, ?, '', ?)
			ON CONFLICT(node, key) DO UPDATE SET
			  gone = 0, purged = 0,
			  node_epoch = CASE WHEN excluded.node_epoch <> '' THEN excluded.node_epoch ELSE session_state.node_epoch END,
			  live_rev = excluded.live_rev`,
			c.Node, c.Key, c.NodeEpoch, liveRev); err != nil {
			return err
		}
		touchedNodes[c.Node] = true
	}

	for node := range touchedNodes {
		var count int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM sessions WHERE node = ? AND deleted = 0`, node).Scan(&count); err != nil {
			return err
		}
		if count > maxSessionsPerNode {
			return ErrFull
		}
	}

	synced := int64(0)
	if done {
		synced = now
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO archive_cursors(archive_node, epoch, cursor, synced_at) VALUES (?, ?, ?, ?)
		ON CONFLICT(archive_node) DO UPDATE SET
		  epoch = excluded.epoch, cursor = excluded.cursor,
		  synced_at = CASE WHEN excluded.synced_at > 0 THEN excluded.synced_at ELSE archive_cursors.synced_at END`,
		archiveNode, epoch, cursor, synced); err != nil {
		return err
	}
	return tx.Commit()
}

// transitionOldEpochForArchiveInTx preserves mirrored copies (and already-gone
// historical entries) of node from oldEpoch as gone=1 under their original
// oldEpoch, and removes unmirrored non-purged old-epoch rows so stale revision
// numbers never leak into or block the newly adopted epoch.
func transitionOldEpochForArchiveInTx(ctx context.Context, tx *sql.Tx, node, oldEpoch string) error {
	rows, err := tx.QueryContext(ctx, `
		SELECT s.key, s.rev, s.deleted,
		       EXISTS(SELECT 1 FROM content c WHERE c.node = s.node AND c.key = s.key),
		       COALESCE(ss.purged, 0),
		       COALESCE(ss.gone, 0),
		       COALESCE(ss.pending_forget, 0),
		       COALESCE(ss.live_rev, 0),
		       COALESCE(ss.node_epoch, '')
		FROM sessions s
		LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		WHERE s.node = ?`, node)
	if err != nil {
		return err
	}
	type existing struct {
		key                                           string
		rev, liveRev                                  int64
		nodeEpoch                                     string
		deleted, hasCopy, purged, gone, pendingForget bool
	}
	var list []existing
	for rows.Next() {
		var ex existing
		if err := rows.Scan(&ex.key, &ex.rev, &ex.deleted, &ex.hasCopy, &ex.purged, &ex.gone, &ex.pendingForget, &ex.liveRev, &ex.nodeEpoch); err != nil {
			rows.Close()
			return err
		}
		list = append(list, ex)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, ex := range list {
		if ex.purged {
			continue
		}
		if !ex.deleted && (ex.hasCopy || ex.gone) {
			if ex.gone && ex.nodeEpoch != "" {
				// Already retained as gone=1 under its original epoch: keep
				// archive_rev and epoch intact to avoid spurious churn.
				if ex.hasCopy {
					if _, err := tx.ExecContext(ctx, `
						UPDATE session_state
						SET copy_epoch = CASE WHEN copy_epoch = '' THEN ? ELSE copy_epoch END
						WHERE node = ? AND key = ?`, ex.nodeEpoch, node, ex.key); err != nil {
						return err
					}
				}
				continue
			}
			liveRev := ex.liveRev
			if !ex.gone || liveRev == 0 {
				liveRev = ex.rev
			}
			copyEp := ""
			if ex.hasCopy {
				copyEp = oldEpoch
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, live_rev)
				VALUES (?, ?, 1, 0, 0, ?, ?, ?)
				ON CONFLICT(node, key) DO UPDATE SET
				  gone = 1, purged = 0, archive_rev = 0,
				  node_epoch = CASE WHEN session_state.node_epoch = '' THEN excluded.node_epoch ELSE session_state.node_epoch END,
				  copy_epoch = CASE WHEN session_state.copy_epoch = '' THEN excluded.copy_epoch ELSE session_state.copy_epoch END,
				  live_rev = CASE WHEN session_state.gone = 1 AND session_state.live_rev > 0 THEN session_state.live_rev ELSE excluded.live_rev END`,
				node, ex.key, oldEpoch, copyEp, liveRev); err != nil {
				return err
			}
		} else {
			if _, err := tx.ExecContext(ctx, `DELETE FROM sessions WHERE node = ? AND key = ?`, node, ex.key); err != nil {
				return err
			}
			if ex.pendingForget {
				if _, err := tx.ExecContext(ctx, `
					UPDATE session_state SET gone = 0, archive_rev = 0, node_epoch = '', copy_epoch = '', live_rev = 0
					WHERE node = ? AND key = ?`, node, ex.key); err != nil {
					return err
				}
			} else {
				if _, err := tx.ExecContext(ctx, `
					DELETE FROM session_state WHERE node = ? AND key = ? AND purged = 0 AND pending_forget = 0`,
					node, ex.key); err != nil {
					return err
				}
			}
		}
	}
	return deleteNodeOrphanedCopiesInTx(ctx, tx, node)
}

func ackPendingForgetPeersInTx(ctx context.Context, tx *sql.Tx, node, key string, peers ...string) (bool, error) {
	var existingPending bool
	err := tx.QueryRowContext(ctx, `SELECT pending_forget FROM session_state WHERE node = ? AND key = ?`, node, key).Scan(&existingPending)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if !existingPending {
		return false, nil
	}
	var before int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pending_forget_peers WHERE node = ? AND key = ?`, node, key).Scan(&before); err != nil {
		return false, err
	}
	if before == 0 {
		return true, nil
	}
	for _, peer := range peers {
		if peer == "" {
			continue
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM pending_forget_peers WHERE node = ? AND key = ? AND peer = ?`, node, key, peer); err != nil {
			return false, err
		}
	}
	var remaining int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pending_forget_peers WHERE node = ? AND key = ?`, node, key).Scan(&remaining); err != nil {
		return false, err
	}
	return remaining > 0, nil
}

func (s *Store) applyArchiveSelf(ctx context.Context, tx *sql.Tx, self, archiveNode string, c archiveChange) error {
	var isPurged bool
	err := tx.QueryRowContext(ctx, `SELECT purged FROM session_state WHERE node = ? AND key = ?`, self, c.Key).Scan(&isPurged)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	if c.Deleted && c.Purged {
		if err := purgeLocalInTx(ctx, tx, self, c.Key); err != nil {
			return err
		}
		stillPending, err := ackPendingForgetPeersInTx(ctx, tx, self, c.Key, archiveNode)
		if err != nil {
			return err
		}
		if !stillPending {
			if _, err := tx.ExecContext(ctx, `UPDATE session_state SET pending_forget = 0 WHERE node = ? AND key = ?`, self, c.Key); err != nil {
				return err
			}
		}
		return nil
	}
	if isPurged || !c.Gone || c.Deleted {
		return nil
	}
	// Only store in archived_self when local Wake/ACP no longer has a live row.
	var live int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM sessions WHERE node = ? AND key = ? AND deleted = 0`, self, c.Key).Scan(&live); err != nil {
		return err
	}
	if live > 0 {
		return nil
	}
	rev := c.Rev
	liveRev := c.LiveRev
	if liveRev == 0 {
		liveRev = c.Rev
	}
	tokens, _ := json.Marshal(c.Session.Tokens)
	files, _ := json.Marshal(c.Session.Files)
	_, err = tx.ExecContext(ctx, `
		INSERT INTO archived_self(node, key, rev, live_rev, node_epoch, agent, title, project, project_path, branch,
		                          model, created_at, updated_at, messages, parent, spawned, archived,
		                          app, reader, tool_calls, tool_errors, tokens, files, structure)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(node, key) DO UPDATE SET
		  rev = excluded.rev, live_rev = excluded.live_rev, node_epoch = excluded.node_epoch, agent = excluded.agent,
		  title = excluded.title, project = excluded.project, project_path = excluded.project_path,
		  branch = excluded.branch, model = excluded.model, created_at = excluded.created_at,
		  updated_at = excluded.updated_at, messages = excluded.messages, parent = excluded.parent,
		  spawned = excluded.spawned, archived = excluded.archived, app = excluded.app,
		  reader = excluded.reader, tool_calls = excluded.tool_calls, tool_errors = excluded.tool_errors,
		  tokens = excluded.tokens, files = excluded.files, structure = excluded.structure`,
		self, c.Key, rev, liveRev, c.NodeEpoch, c.Agent, c.Title, c.Project, c.ProjectPath, c.Branch,
		c.Model, c.CreatedAt, c.UpdatedAt, c.Messages, c.Parent, c.Spawned, c.Archived,
		c.App, c.Reader, c.ToolCalls, c.ToolErrors, string(tokens), string(files), c.Structure)
	return err
}

// purgeLocalInTx marks (self, key) purged locally: removes archived_self and
// cached copies, emits a tombstone at next local rev in sessions, and marks
// session_state.purged=1 so SetLocal never re-imports key.
func purgeLocalInTx(ctx context.Context, tx *sql.Tx, self, key string) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM webchat_turns WHERE node = ? AND key = ?`, self, key); err != nil {
		return err
	}
	if err := deleteCopyGenInTx(ctx, tx, self, key, webchatChunkGen); err != nil {
		return err
	}
	for _, table := range []string{"archived_self", "content"} {
		if _, err := tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE node = ? AND key = ?`, self, key); err != nil {
			return err
		}
	}
	if err := deleteCopyAllGensInTx(ctx, tx, self, key); err != nil {
		return err
	}
	var selfEpoch string
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE((SELECT v FROM meta WHERE k = 'feed_epoch'), (SELECT v FROM meta WHERE k = 'epoch'), '')`).Scan(&selfEpoch); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var alreadyPurged bool
	var alreadyDeleted bool
	var haveRow bool
	err := tx.QueryRowContext(ctx, `
		SELECT s.deleted, COALESCE(ss.purged, 0)
		FROM sessions s
		LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		WHERE s.node = ? AND s.key = ?`, self, key).Scan(&alreadyDeleted, &alreadyPurged)
	if err == nil {
		haveRow = true
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	if !haveRow || !alreadyDeleted || !alreadyPurged {
		var rev int64
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(rev), 0) + 1 FROM sessions WHERE node = ?`, self).Scan(&rev); err != nil {
			return err
		}
		agent, _, _ := strings.Cut(key, ":")
		if haveRow {
			if _, err := tx.ExecContext(ctx, `
				UPDATE sessions SET rev = ?, deleted = 1, print = '', title = '', project = '', project_path = '',
				       branch = '', model = '', parent = '', messages = 0,
				       app = '', reader = '', tool_calls = NULL, tool_errors = NULL, tokens = 'null', files = 'null', structure = 0
				WHERE node = ? AND key = ?`, rev, self, key); err != nil {
				return err
			}
		} else {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO sessions(node, key, rev, deleted, agent) VALUES (?, ?, ?, 1, ?)`,
				self, key, rev, agent); err != nil {
				return err
			}
		}
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, live_rev)
		VALUES (?, ?, 0, 1, 0, ?, '', 0)
		ON CONFLICT(node, key) DO UPDATE SET gone = 0, purged = 1, node_epoch = excluded.node_epoch, copy_epoch = '', live_rev = 0`,
		self, key, selfEpoch)
	return err
}

func addPendingForgetInTx(ctx context.Context, tx *sql.Tx, node, key string, peers []string) error {
	for _, peer := range peers {
		if peer == "" {
			continue
		}
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO pending_forget_peers(node, key, peer) VALUES (?, ?, ?)`,
			node, key, peer); err != nil {
			return err
		}
	}
	var count int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pending_forget_peers WHERE node = ? AND key = ?`,
		node, key).Scan(&count); err != nil {
		return err
	}
	pending := 0
	if count > 0 {
		pending = 1
	}
	_, err := tx.ExecContext(ctx, `UPDATE session_state SET pending_forget = ? WHERE node = ? AND key = ?`,
		pending, node, key)
	return err
}

// Forget purges (node, key) from the local store.
// - If node == self: marks local session purged=1 and deleted=1 at next local rev.
// - If node != self && archive: wipes copies, marks deleted=1 tombstone, records purged=1 at next archive_rev.
// - If node != self && !archive: wipes sessions/copies and records purged=1.
func (s *Store) Forget(ctx context.Context, self, node, key string, archive bool) error {
	return s.forget(ctx, self, node, key, archive, false, nil)
}

func (s *Store) forget(ctx context.Context, self, node, key string, archive, persistPending bool, pendingPeers []string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if node == self {
		if err := purgeLocalInTx(ctx, tx, self, key); err != nil {
			return err
		}
		if persistPending {
			if err := addPendingForgetInTx(ctx, tx, node, key, pendingPeers); err != nil {
				return err
			}
		}
		return tx.Commit()
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM content WHERE node = ? AND key = ?`, node, key); err != nil {
		return err
	}
	if err := deleteCopyAllGensInTx(ctx, tx, node, key); err != nil {
		return err
	}
	var nodeEpoch string
	if err := tx.QueryRowContext(ctx, `SELECT epoch FROM nodes WHERE node = ?`, node).Scan(&nodeEpoch); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	if archive {
		var alreadyDeleted, alreadyPurged, alreadyGone bool
		var curArchRev int64
		var hasRow bool
		err = tx.QueryRowContext(ctx, `
			SELECT s.deleted, COALESCE(ss.purged, 0), COALESCE(ss.gone, 0), COALESCE(ss.archive_rev, 0)
			FROM sessions s
			LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
			WHERE s.node = ? AND s.key = ?`, node, key).Scan(&alreadyDeleted, &alreadyPurged, &alreadyGone, &curArchRev)
		if err == nil {
			hasRow = true
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if hasRow && alreadyDeleted && alreadyPurged && !alreadyGone && curArchRev > 0 {
			if persistPending {
				if err := addPendingForgetInTx(ctx, tx, node, key, pendingPeers); err != nil {
					return err
				}
			}
			return tx.Commit()
		}
		seq, err := loadArchiveSeq(ctx, tx)
		if err != nil {
			return err
		}
		seq++
		agent, _, _ := strings.Cut(key, ":")
		res, err := tx.ExecContext(ctx, `
			UPDATE sessions SET deleted = 1, print = '', title = '', project = '', project_path = '',
			       branch = '', model = '', parent = '', messages = 0,
			       app = '', reader = '', tool_calls = NULL, tool_errors = NULL, tokens = 'null', files = 'null', structure = 0
			WHERE node = ? AND key = ?`, node, key)
		if err != nil {
			return err
		}
		affected, _ := res.RowsAffected()
		if affected == 0 {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO sessions(node, key, rev, deleted, agent) VALUES (?, ?, 0, 1, ?)`,
				node, key, agent); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, live_rev)
			VALUES (?, ?, 0, 1, ?, ?, '', 0)
			ON CONFLICT(node, key) DO UPDATE SET
			  gone = 0, purged = 1, archive_rev = excluded.archive_rev,
			  node_epoch = CASE WHEN excluded.node_epoch <> '' THEN excluded.node_epoch ELSE session_state.node_epoch END,
			  copy_epoch = '', live_rev = 0`,
			node, key, seq, nodeEpoch); err != nil {
			return err
		}
		if err := saveArchiveSeq(ctx, tx, seq); err != nil {
			return err
		}
	} else {
		if _, err := tx.ExecContext(ctx, `DELETE FROM sessions WHERE node = ? AND key = ?`, node, key); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, live_rev)
			VALUES (?, ?, 0, 1, 0, ?, '', 0)
			ON CONFLICT(node, key) DO UPDATE SET
			  gone = 0, purged = 1,
			  node_epoch = CASE WHEN excluded.node_epoch <> '' THEN excluded.node_epoch ELSE session_state.node_epoch END,
			  copy_epoch = '', live_rev = 0`,
			node, key, nodeEpoch); err != nil {
			return err
		}
	}
	if persistPending {
		if err := addPendingForgetInTx(ctx, tx, node, key, pendingPeers); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// mirrorCandidate is a remote session an archive node should mirror or probe.
type mirrorCandidate struct {
	Key          string
	Rev          int64
	CopyEpoch    string
	NodeEpoch    string
	FidelityOnly bool
}

// MirrorCandidates lists non-deleted, non-gone sessions of node that have no
// copy yet, have a stale copy, had their origin epoch reset, or may need a
// format/structure/fidelity refresh probe. Urgent candidates (missing, stale,
// epoch mismatch, structure upgrade) are ordered ahead of fidelity-only
// upgrades so historical 4K->64K promotion never blocks new session mirroring.
func (s *Store) MirrorCandidates(ctx context.Context, node string) ([]mirrorCandidate, error) {
	callFlags := flagHasCalls | flagHasCallsDropped
	rows, err := s.db.QueryContext(ctx, `
		SELECT s.key, s.rev, COALESCE(ss.copy_epoch, ''), COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')),
		       CASE WHEN c.node IS NOT NULL AND c.complete = 1 AND c.rev >= s.rev
		             AND NOT ((c.format < 1 OR cs.level IS NULL OR cs.level < 2) AND s.messages > 0)
		             AND NOT (COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')) <> ''
		                      AND COALESCE(ss.copy_epoch, '') <> COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')))
		             AND c.fidelity < 1
		            THEN 1 ELSE 0 END AS fidelity_only
		FROM sessions s
		LEFT JOIN content c ON c.node = s.node AND c.key = s.key
		LEFT JOIN copy_structure cs ON cs.node = c.node AND cs.key = c.key AND cs.gen = c.gen AND cs.rev = c.rev
		LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		LEFT JOIN nodes n ON n.node = s.node
		WHERE s.node = ? AND s.deleted = 0
		  AND COALESCE(ss.gone, 0) = 0 AND COALESCE(ss.purged, 0) = 0
		  AND (
		    c.node IS NULL
		    OR c.rev < s.rev
		    OR (c.fidelity < 1 AND s.messages > 0 AND COALESCE(s.tool_calls, -1) <> 0
		        AND (c.complete = 0 OR c.format < 1 OR EXISTS (
		          SELECT 1 FROM chunk_index ci
		          WHERE ci.node = c.node AND ci.key = c.key AND ci.gen = c.gen AND (ci.flags & ?) <> 0
		        )))
		    OR ((c.format < 1 OR cs.level IS NULL OR cs.level < 2) AND s.messages > 0)
		    OR (COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')) <> ''
		        AND COALESCE(ss.copy_epoch, '') <> COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')))
		  )
		ORDER BY fidelity_only ASC, s.updated_at DESC, s.key ASC`, node, callFlags)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []mirrorCandidate
	for rows.Next() {
		var c mirrorCandidate
		if err := rows.Scan(&c.Key, &c.Rev, &c.CopyEpoch, &c.NodeEpoch, &c.FidelityOnly); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

type backfillCandidate struct {
	Node        string
	Key         string
	ExpectedRev int64
	Messages    int64
	NodeEpoch   string
	Gone        bool
}

// ArchiveBackfillCandidates lists known remote sessions (including gone=1 and
// offline origins) as well as this node's own expired archived_self sessions
// whose local copy is missing, incomplete, stale, low-fidelity, from a prior
// epoch, or missing full structure so an archive node can backfill them from
// online sibling archive peers.
func (s *Store) ArchiveBackfillCandidates(ctx context.Context, self string) ([]backfillCandidate, error) {
	callFlags := flagHasCalls | flagHasCallsDropped
	rows, err := s.db.QueryContext(ctx, `
		SELECT node, key, expected_rev, messages, node_epoch, gone
		FROM (
		  SELECT s.node, s.key,
		         CASE WHEN COALESCE(ss.gone, 0) = 0 THEN MAX(s.rev, COALESCE(ss.live_rev, 0)) ELSE COALESCE(ss.live_rev, 0) END AS expected_rev,
		         s.messages,
		         COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')) AS node_epoch,
		         COALESCE(ss.gone, 0) AS gone,
		         s.updated_at
		  FROM sessions s
		  LEFT JOIN content c ON c.node = s.node AND c.key = s.key
		  LEFT JOIN copy_structure cs ON cs.node = c.node AND cs.key = c.key AND cs.gen = c.gen AND cs.rev = c.rev
		  LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		  LEFT JOIN nodes n ON n.node = s.node
		  WHERE s.node <> ? AND s.deleted = 0
		    AND COALESCE(ss.purged, 0) = 0
		    AND (
		      c.node IS NULL
		      OR c.complete = 0
		      OR (CASE WHEN COALESCE(ss.gone, 0) = 0 THEN MAX(s.rev, COALESCE(ss.live_rev, 0)) ELSE COALESCE(ss.live_rev, 0) END > 0
		          AND c.rev < CASE WHEN COALESCE(ss.gone, 0) = 0 THEN MAX(s.rev, COALESCE(ss.live_rev, 0)) ELSE COALESCE(ss.live_rev, 0) END)
		      OR (c.fidelity < 1 AND s.messages > 0 AND COALESCE(s.tool_calls, -1) <> 0
		          AND (c.complete = 0 OR c.format < 1 OR EXISTS (
		            SELECT 1 FROM chunk_index ci
		            WHERE ci.node = c.node AND ci.key = c.key AND ci.gen = c.gen AND (ci.flags & ?) <> 0
		          )))
		      OR ((c.format < 1 OR cs.level IS NULL OR cs.level < 2) AND s.messages > 0)
		      OR (COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')) <> ''
		          AND COALESCE(ss.copy_epoch, '') <> COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')))
		    )
		  UNION ALL
		  SELECT a.node, a.key,
		         CASE WHEN a.live_rev > 0 THEN a.live_rev ELSE a.rev END AS expected_rev,
		         a.messages,
		         a.node_epoch,
		         1 AS gone,
		         a.updated_at
		  FROM archived_self a
		  LEFT JOIN content c ON c.node = a.node AND c.key = a.key
		  LEFT JOIN copy_structure cs ON cs.node = c.node AND cs.key = c.key AND cs.gen = c.gen AND cs.rev = c.rev
		  LEFT JOIN session_state ss ON ss.node = a.node AND ss.key = a.key
		  WHERE a.node = ?
		    AND NOT EXISTS (SELECT 1 FROM sessions s WHERE s.node = a.node AND s.key = a.key AND s.deleted = 0)
		    AND COALESCE(ss.purged, 0) = 0
		    AND (
		      c.node IS NULL
		      OR c.complete = 0
		      OR (CASE WHEN a.live_rev > 0 THEN a.live_rev ELSE a.rev END > 0
		          AND c.rev < CASE WHEN a.live_rev > 0 THEN a.live_rev ELSE a.rev END)
		      OR (c.fidelity < 1 AND a.messages > 0 AND COALESCE(a.tool_calls, -1) <> 0
		          AND (c.complete = 0 OR c.format < 1 OR EXISTS (
		            SELECT 1 FROM chunk_index ci
		            WHERE ci.node = c.node AND ci.key = c.key AND ci.gen = c.gen AND (ci.flags & ?) <> 0
		          )))
		      OR ((c.format < 1 OR cs.level IS NULL OR cs.level < 2) AND a.messages > 0)
		      OR (a.node_epoch <> '' AND COALESCE(ss.copy_epoch, '') <> a.node_epoch)
		    )
		)
		ORDER BY updated_at DESC, node ASC, key ASC`, self, callFlags, self, callFlags)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []backfillCandidate
	for rows.Next() {
		var c backfillCandidate
		if err := rows.Scan(&c.Node, &c.Key, &c.ExpectedRev, &c.Messages, &c.NodeEpoch, &c.Gone); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

type evictCandidate struct {
	Node  string
	Key   string
	Bytes int64
}

// EvictionPlan returns the total tracked copy bytes and LRU eviction candidates
// when total > maxBytes. Callers coordinate per-key locks around EvictOneCopy.
func (s *Store) EvictionPlan(ctx context.Context, maxBytes int64) (total int64, list []evictCandidate, err error) {
	if maxBytes <= 0 {
		return 0, nil, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, nil, err
	}
	defer tx.Rollback()

	if err := tx.QueryRowContext(ctx, `
		SELECT COALESCE(SUM(cm.bytes), 0)
		FROM copy_meta cm
		JOIN content c ON c.node = cm.node AND c.key = cm.key`).Scan(&total); err != nil {
		return 0, nil, err
	}
	if total <= maxBytes {
		return total, nil, nil
	}

	rows, err := tx.QueryContext(ctx, `
		SELECT cm.node, cm.key, cm.bytes
		FROM copy_meta cm
		JOIN content c ON c.node = cm.node AND c.key = cm.key
		ORDER BY cm.last_read_at ASC, cm.node ASC, cm.key ASC`)
	if err != nil {
		return 0, nil, err
	}
	for rows.Next() {
		var c evictCandidate
		if err := rows.Scan(&c.Node, &c.Key, &c.Bytes); err != nil {
			rows.Close()
			return 0, nil, err
		}
		list = append(list, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, nil, err
	}
	return total, list, nil
}

// EvictOneCopy removes one cached copy's content and messages in a single
// transaction. Caller must hold the per-key eviction lock for (node, key).
// It never touches sessions feed rows or export_* tables.
func (s *Store) EvictOneCopy(ctx context.Context, node, key string) (freed int64, evicted bool, err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, false, err
	}
	defer tx.Rollback()

	err = tx.QueryRowContext(ctx, `
		SELECT COALESCE(cm.bytes, 0)
		FROM content c
		LEFT JOIN copy_meta cm ON cm.node = c.node AND cm.key = c.key
		WHERE c.node = ? AND c.key = ?`, node, key).Scan(&freed)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM content WHERE node = ? AND key = ?`, node, key); err != nil {
		return 0, false, err
	}
	if err := deleteCopyAllGensInTx(ctx, tx, node, key); err != nil {
		return 0, false, err
	}
	if err := tx.Commit(); err != nil {
		return 0, false, err
	}
	return freed, true, nil
}

// CopyBytes returns the total tracked bytes of active cached copies.
func (s *Store) CopyBytes(ctx context.Context) (int64, error) {
	var total int64
	err := s.db.QueryRowContext(ctx, `
		SELECT COALESCE(SUM(cm.bytes), 0)
		FROM copy_meta cm
		JOIN content c ON c.node = cm.node AND c.key = cm.key`).Scan(&total)
	return total, err
}

type sessionMeta struct {
	Session Session
	Rev     int64 // feed ordering revision (may be deletion rev when gone)
	LiveRev int64 // last known live revision for staleness detection
	Epoch   string
	Gone    bool
}

func (m sessionMeta) expectedRev() int64 {
	if !m.Gone {
		return max(m.Rev, m.LiveRev)
	}
	return m.LiveRev
}

func (s *Store) lookupMeta(ctx context.Context, node, key string) (m sessionMeta, ok bool, err error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT `+sessionColumnsPrefixed+`, s.rev, COALESCE(ss.live_rev, 0), COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')), COALESCE(ss.gone, 0)
		FROM sessions s
		LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		LEFT JOIN nodes n ON n.node = s.node
		WHERE s.node = ? AND s.key = ? AND s.deleted = 0 AND COALESCE(ss.purged, 0) = 0`, node, key)
	m.Session, err = scanSession(row.Scan, &m.Rev, &m.LiveRev, &m.Epoch, &m.Gone)
	if err == nil {
		return m, true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return sessionMeta{}, false, err
	}
	row = s.db.QueryRowContext(ctx, `
		SELECT `+sessionColumnsPrefixed+`, s.rev, s.live_rev, s.node_epoch
		FROM archived_self s
		WHERE s.node = ? AND s.key = ?
		  AND NOT EXISTS (SELECT 1 FROM session_state ss WHERE ss.node = s.node AND ss.key = s.key AND ss.purged = 1)`, node, key)
	m.Session, err = scanSession(row.Scan, &m.Rev, &m.LiveRev, &m.Epoch)
	if errors.Is(err, sql.ErrNoRows) {
		return sessionMeta{}, false, nil
	}
	if err != nil {
		return sessionMeta{}, false, err
	}
	m.Gone = true
	return m, true, nil
}

// LookupAny returns a session of node (including archived_self for this node's
// own >30-day gone sessions), its last live revision, and whether it is gone from origin.
func (s *Store) LookupAny(ctx context.Context, node, key string) (sess Session, rev int64, gone, ok bool, err error) {
	m, ok, err := s.lookupMeta(ctx, node, key)
	return m.Session, m.expectedRev(), m.Gone, ok, err
}

// ArchiveMessagesPage reads one consistent SQLite snapshot of content,
// copy_structure, epoch/staleness, and a messages page for /v1/archive/messages
// on a dedicated read-only connection so concurrent mirrorOne replacements
// cannot tear generation reads.
func (s *Store) ArchiveMessagesPage(ctx context.Context, node, key string, after int64, limit, budget int) (messagesPage, error) {
	db, err := s.readDB()
	if err != nil {
		return messagesPage{}, err
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return messagesPage{}, err
	}
	defer tx.Rollback()

	var purged bool
	err = tx.QueryRowContext(ctx, `SELECT purged FROM session_state WHERE node = ? AND key = ?`, node, key).Scan(&purged)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return messagesPage{}, err
	}
	if purged {
		return messagesPage{}, ErrNotFound
	}

	var liveRev int64
	var sessionEpoch string
	err = tx.QueryRowContext(ctx, `
		SELECT CASE WHEN COALESCE(ss.gone, 0) = 0 THEN MAX(s.rev, COALESCE(ss.live_rev, 0)) ELSE COALESCE(ss.live_rev, 0) END,
		       COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, ''))
		FROM sessions s
		LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		LEFT JOIN nodes n ON n.node = s.node
		WHERE s.node = ? AND s.key = ? AND s.deleted = 0 AND COALESCE(ss.purged, 0) = 0`, node, key).Scan(&liveRev, &sessionEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		err = tx.QueryRowContext(ctx, `
			SELECT a.live_rev, a.node_epoch
			FROM archived_self a
			WHERE a.node = ? AND a.key = ?
			  AND NOT EXISTS (SELECT 1 FROM session_state ss WHERE ss.node = a.node AND ss.key = a.key AND ss.purged = 1)`, node, key).Scan(&liveRev, &sessionEpoch)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return messagesPage{}, ErrNotFound
	}
	if err != nil {
		return messagesPage{}, err
	}

	var gen, cpRev int64
	var complete bool
	var format, fidelity int
	var level *int
	var copyEpoch string
	err = tx.QueryRowContext(ctx, `
		SELECT c.gen, c.rev, c.complete, c.format, c.fidelity, cs.level, COALESCE(ss.copy_epoch, '')
		FROM content c
		LEFT JOIN copy_structure cs ON cs.node=c.node AND cs.key=c.key AND cs.gen=c.gen AND cs.rev=c.rev
		LEFT JOIN session_state ss ON ss.node=c.node AND ss.key=c.key
		WHERE c.node=? AND c.key=?`, node, key).Scan(&gen, &cpRev, &complete, &format, &fidelity, &level, &copyEpoch)
	if errors.Is(err, sql.ErrNoRows) {
		return messagesPage{}, ErrNotFound
	}
	if err != nil {
		return messagesPage{}, err
	}

	msgs, more, err := readChunkMessages(ctx, tx, node, key, gen, after, limit, budget)
	if err != nil {
		return messagesPage{}, err
	}
	if msgs == nil {
		msgs = []Message{}
	}
	pageEpoch := copyEpoch
	if pageEpoch == "" {
		pageEpoch = sessionEpoch
	}
	epochMismatch := sessionEpoch != "" && copyEpoch != "" && copyEpoch != sessionEpoch
	stale := epochMismatch || (liveRev > 0 && cpRev < liveRev)
	return messagesPage{
		Epoch:           pageEpoch,
		Rev:             cpRev,
		Format:          format,
		StructureLevel:  level,
		Messages:        msgs,
		More:            more,
		Incomplete:      !complete,
		Stale:           stale,
		ArchiveFidelity: fidelity >= copyFidelityArchive,
	}, nil
}

// ResolveKeyNodes returns every node id that currently has key (live or archived).
func (s *Store) ResolveKeyNodes(ctx context.Context, key string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT node FROM (
		  SELECT s.node FROM sessions s
		  LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		  WHERE s.key = ? AND s.deleted = 0 AND COALESCE(ss.purged, 0) = 0
		  UNION
		  SELECT a.node FROM archived_self a
		  WHERE a.key = ?
		    AND NOT EXISTS (SELECT 1 FROM sessions s WHERE s.node = a.node AND s.key = a.key AND s.deleted = 0)
		    AND NOT EXISTS (SELECT 1 FROM session_state ss WHERE ss.node = a.node AND ss.key = a.key AND ss.purged = 1)
		) ORDER BY node`, key, key)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// HasGone reports whether the store knows of at least one archived (gone)
// session belonging to node.
func (s *Store) HasGone(ctx context.Context, node string) (bool, error) {
	var exists bool
	err := s.db.QueryRowContext(ctx, `
		SELECT EXISTS(
		  SELECT 1 FROM sessions s
		  JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		  WHERE s.node = ? AND s.deleted = 0 AND ss.gone = 1 AND ss.purged = 0
		) OR EXISTS(
		  SELECT 1 FROM archived_self a
		  WHERE a.node = ?
		    AND NOT EXISTS (SELECT 1 FROM sessions s WHERE s.node = a.node AND s.key = a.key AND s.deleted = 0)
		    AND NOT EXISTS (SELECT 1 FROM session_state ss WHERE ss.node = a.node AND ss.key = a.key AND ss.purged = 1)
		)`, node, node).Scan(&exists)
	return exists, err
}

// LiveKeys returns the set of session keys currently known as live (not deleted,
// not gone, not purged) on node.
func (s *Store) LiveKeys(ctx context.Context, node string) (map[string]bool, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT s.key FROM sessions s
		LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		WHERE s.node = ? AND s.deleted = 0 AND COALESCE(ss.gone, 0) = 0 AND COALESCE(ss.purged, 0) = 0`, node)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]bool)
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		out[key] = true
	}
	return out, rows.Err()
}

// CopyEpoch returns the origin feed epoch on record for (node, key).
func (s *Store) CopyEpoch(ctx context.Context, node, key string) (string, error) {
	var ep string
	err := s.db.QueryRowContext(ctx, `
		SELECT COALESCE(
		  NULLIF((SELECT copy_epoch FROM session_state WHERE node = ? AND key = ?), ''),
		  NULLIF((SELECT node_epoch FROM session_state WHERE node = ? AND key = ?), ''),
		  NULLIF((SELECT node_epoch FROM archived_self WHERE node = ? AND key = ?), ''),
		  COALESCE((SELECT epoch FROM nodes WHERE node = ?), '')
		)`, node, key, node, key, node, key, node).Scan(&ep)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return ep, err
}

// IsPurged reports whether (node, key) was explicitly forgotten.
func (s *Store) IsPurged(ctx context.Context, node, key string) (bool, error) {
	var purged bool
	err := s.db.QueryRowContext(ctx, `SELECT purged FROM session_state WHERE node = ? AND key = ?`, node, key).Scan(&purged)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return purged, err
}

// PurgedKeys returns every session key of node explicitly marked purged=1 on
// this node, so remote or sibling archive search hits can never resurrect a
// locally forgotten session.
func (s *Store) PurgedKeys(ctx context.Context, node string) (map[string]bool, error) {
	db, err := s.readDB()
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, `SELECT key FROM session_state WHERE node = ? AND purged = 1`, node)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]bool)
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, err
		}
		out[key] = true
	}
	return out, rows.Err()
}

// PurgedEntry is one explicit forget tombstone returned by GET /v1/sessions/purged.
type PurgedEntry struct {
	NodeID        string `json:"node_id"`
	Node          string `json:"node"`
	Key           string `json:"key"`
	Purged        bool   `json:"purged"`
	PendingForget bool   `json:"pending_forget"`
}

// PurgedSessions returns up to limit explicit forget tombstones (purged=1 or
// pending_forget=1) strictly after (afterNode, afterKey), ordered by
// (node ASC, key ASC).
func (s *Store) PurgedSessions(ctx context.Context, afterNode, afterKey string, limit int) ([]PurgedEntry, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT ss.node, COALESCE(n.name, ''), ss.key, ss.purged, ss.pending_forget
		FROM session_state ss
		LEFT JOIN nodes n ON n.node = ss.node
		WHERE (ss.purged = 1 OR ss.pending_forget = 1)
		  AND (ss.node > ? OR (ss.node = ? AND ss.key > ?))
		ORDER BY ss.node ASC, ss.key ASC
		LIMIT ?`, afterNode, afterNode, afterKey, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PurgedEntry
	for rows.Next() {
		var e PurgedEntry
		if err := rows.Scan(&e.NodeID, &e.Node, &e.Key, &e.Purged, &e.PendingForget); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// ArchiveCursorNodes returns every archive peer id we have pulled an archive feed from.
func (s *Store) ArchiveCursorNodes(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT archive_node FROM archive_cursors ORDER BY archive_node`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

type pendingForget struct {
	Node string
	Key  string
	Peer string // empty when pending_forget=1 has no explicit peer targets
}

// SetPendingForget persists which peers still need to confirm POST /v1/archive/forget
// for (node, key) and updates session_state.pending_forget accordingly.
func (s *Store) SetPendingForget(ctx context.Context, node, key string, peers []string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `DELETE FROM pending_forget_peers WHERE node = ? AND key = ?`, node, key); err != nil {
		return err
	}
	for _, peer := range peers {
		if peer == "" {
			continue
		}
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO pending_forget_peers(node, key, peer) VALUES (?, ?, ?)`,
			node, key, peer); err != nil {
			return err
		}
	}
	pending := 0
	if len(peers) > 0 {
		pending = 1
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, pending_forget)
		VALUES (?, ?, 0, 1, 0, '', '', ?)
		ON CONFLICT(node, key) DO UPDATE SET pending_forget = excluded.pending_forget`,
		node, key, pending); err != nil {
		return err
	}
	return tx.Commit()
}

// PendingForgets returns every unacknowledged forget delivery target.
func (s *Store) PendingForgets(ctx context.Context) ([]pendingForget, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT ss.node, ss.key, COALESCE(p.peer, '')
		FROM session_state ss
		LEFT JOIN pending_forget_peers p ON p.node = ss.node AND p.key = ss.key
		WHERE ss.pending_forget = 1
		ORDER BY ss.node, ss.key, p.peer`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []pendingForget
	for rows.Next() {
		var pf pendingForget
		if err := rows.Scan(&pf.Node, &pf.Key, &pf.Peer); err != nil {
			return nil, err
		}
		out = append(out, pf)
	}
	return out, rows.Err()
}

// AckPendingForget records that peer confirmed POST /v1/archive/forget for (node, key),
// clearing session_state.pending_forget when no targets remain.
func (s *Store) AckPendingForget(ctx context.Context, node, key, peer string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `DELETE FROM pending_forget_peers WHERE node = ? AND key = ? AND peer = ?`,
		node, key, peer); err != nil {
		return err
	}
	var left int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pending_forget_peers WHERE node = ? AND key = ?`,
		node, key).Scan(&left); err != nil {
		return err
	}
	if left == 0 {
		if _, err := tx.ExecContext(ctx, `UPDATE session_state SET pending_forget = 0 WHERE node = ? AND key = ?`,
			node, key); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// touchCopyMeta updates copy_meta.last_read_at after reading a cached copy.
func (s *Store) touchCopyMeta(ctx context.Context, node, key string) {
	_, _ = s.db.ExecContext(ctx, `UPDATE copy_meta SET last_read_at = ? WHERE node = ? AND key = ?`,
		s.now().UnixMilli(), node, key)
}

func estimateCopyBytes(ctx context.Context, tx *sql.Tx, node, key string, gen int64) (int64, error) {
	var n int64
	err := tx.QueryRowContext(ctx, `
		SELECT COALESCE((SELECT SUM(length(data) + 64) FROM message_chunks WHERE node = ? AND key = ? AND gen = ?), 0)
		     + COALESCE((SELECT SUM(gram_count * 2 + 64) FROM chunk_index WHERE node = ? AND key = ? AND gen = ?), 0)
		     + COALESCE((SELECT COUNT(*) * 80 FROM search_files WHERE node = ? AND key = ? AND gen = ?), 0)`,
		node, key, gen, node, key, gen, node, key, gen).Scan(&n)
	return n, err
}

// MaxRev returns the highest feed revision on record for node, or 0 if none.
func (s *Store) MaxRev(ctx context.Context, node string) (int64, error) {
	var rev int64
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(rev), 0) FROM sessions WHERE node = ?`, node).Scan(&rev)
	return rev, err
}

type pushCandidateRow struct {
	Key            string
	Rev            int64
	UpdatedAt      int64
	Messages       int64
	CopyEpoch      string
	NodeEpoch      string
	HasCopy        bool
	Gen            int64
	Complete       bool
	LastID         int64
	PrefixHash     string
	CopyRev        int64
	Format         int
	Fidelity       int
	StructureLevel *int
}

// pushStateScanBatch bounds each SQL page scanned by Store.PushState while
// advancing its keyset cursor to collect up to limit unprobed candidates.
var pushStateScanBatch = 256

// PushState reads the archive's feed progress and up to limit unprobed
// unmirrored/stale/probe-due candidate sessions for node from one consistent
// read transaction, ordered newest updated_at first and paginated strictly
// after after using bounded SQL batches.
func (s *Store) PushState(ctx context.Context, node string, after *pushCursor, probed map[string]int64, limit int) (feed Feed, rows []pushCandidateRow, err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Feed{}, nil, err
	}
	defer tx.Rollback()

	var synced int64
	err = tx.QueryRowContext(ctx, `SELECT name, epoch, cursor, synced_at FROM nodes WHERE node = ?`, node).
		Scan(&feed.Name, &feed.Epoch, &feed.Cursor, &synced)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return Feed{}, nil, err
	}
	if synced > 0 {
		feed.SyncedAt = time.UnixMilli(synced)
	}

	callFlags := flagHasCalls | flagHasCallsDropped
	const baseQuery = `
		SELECT s.key, s.rev, s.updated_at, s.messages,
		       COALESCE(ss.copy_epoch, ''),
		       COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')),
		       CASE WHEN c.node IS NOT NULL THEN 1 ELSE 0 END,
		       COALESCE(c.gen, 0),
		       COALESCE(c.complete, 0),
		       COALESCE(c.last_id, 0),
		       COALESCE(c.prefix_hash, ''),
		       COALESCE(c.rev, 0),
		       COALESCE(c.format, 0),
		       COALESCE(c.fidelity, 0),
		       cs.level
		FROM sessions s
		LEFT JOIN content c ON c.node = s.node AND c.key = s.key
		LEFT JOIN copy_structure cs ON cs.node = c.node AND cs.key = c.key AND cs.gen = c.gen AND cs.rev = c.rev
		LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		LEFT JOIN nodes n ON n.node = s.node
		WHERE s.node = ? AND s.deleted = 0
		  AND COALESCE(ss.gone, 0) = 0 AND COALESCE(ss.purged, 0) = 0
		  AND (
		    c.node IS NULL
		    OR c.rev < s.rev
		    OR (c.fidelity < 1 AND s.messages > 0 AND COALESCE(s.tool_calls, -1) <> 0
		        AND (c.complete = 0 OR c.format < 1 OR EXISTS (
		          SELECT 1 FROM chunk_index ci
		          WHERE ci.node = c.node AND ci.key = c.key AND ci.gen = c.gen AND (ci.flags & ?) <> 0
		        )))
		    OR ((c.format < 1 OR cs.level IS NULL OR cs.level < 2) AND s.messages > 0)
		    OR (COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')) <> ''
		        AND COALESCE(ss.copy_epoch, '') <> COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')))
		  )`

	scanBatch := max(pushStateScanBatch, 1)
	var cur *pushCursor
	if after != nil && after.Key != "" {
		cp := *after
		cur = &cp
	}
	if limit > 0 {
		rows = make([]pushCandidateRow, 0, limit)
	}

	for {
		query := baseQuery
		args := []any{node, callFlags}
		if cur != nil {
			query += ` AND (s.updated_at < ? OR (s.updated_at = ? AND s.key > ?))`
			args = append(args, cur.UpdatedAt, cur.UpdatedAt, cur.Key)
		}
		query += ` ORDER BY s.updated_at DESC, s.key ASC LIMIT ?`
		args = append(args, scanBatch)

		qrows, err := tx.QueryContext(ctx, query, args...)
		if err != nil {
			return Feed{}, nil, err
		}
		fetched := 0
		var lastCur pushCursor
		done := false
		for qrows.Next() {
			var r pushCandidateRow
			if err := qrows.Scan(&r.Key, &r.Rev, &r.UpdatedAt, &r.Messages, &r.CopyEpoch, &r.NodeEpoch, &r.HasCopy,
				&r.Gen, &r.Complete, &r.LastID, &r.PrefixHash, &r.CopyRev, &r.Format, &r.Fidelity, &r.StructureLevel); err != nil {
				qrows.Close()
				return Feed{}, nil, err
			}
			fetched++
			lastCur = pushCursor{UpdatedAt: r.UpdatedAt, Key: r.Key}

			epochMismatch := r.NodeEpoch != "" && r.CopyEpoch != r.NodeEpoch
			probedRev, wasProbed := probed[r.Key]
			if r.HasCopy && !epochMismatch && wasProbed && probedRev == r.Rev {
				continue
			}
			fresh := r.HasCopy && r.CopyRev >= r.Rev && !epochMismatch
			needsFormat := r.HasCopy && r.Messages > 0 && needsStructureUpgrade(r.Format, r.StructureLevel)
			needsFidelity := r.HasCopy && r.Fidelity < copyFidelityArchive
			if fresh && !needsFormat && !needsFidelity {
				continue
			}
			rows = append(rows, r)
			if limit > 0 && len(rows) >= limit {
				done = true
				break
			}
		}
		re := qrows.Err()
		qrows.Close()
		if re != nil {
			return Feed{}, nil, re
		}
		if done || fetched < scanBatch {
			break
		}
		cp := lastCur
		cur = &cp
	}
	return feed, rows, nil
}

// liveInEpoch reports whether (node, key) is currently a live, non-gone,
// non-purged session belonging to epoch on record, along with its recorded
// message count.
func (s *Store) liveInEpoch(ctx context.Context, node, key, epoch string) (live bool, msgCount int64, err error) {
	err = s.db.QueryRowContext(ctx, `
		SELECT s.messages FROM sessions s
		JOIN nodes n ON n.node = s.node
		LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		WHERE s.node = ? AND s.key = ? AND s.deleted = 0
		  AND COALESCE(ss.purged, 0) = 0
		  AND COALESCE(ss.gone, 0) = 0
		  AND COALESCE(NULLIF(ss.node_epoch, ''), n.epoch) = ?`,
		node, key, epoch).Scan(&msgCount)
	if errors.Is(err, sql.ErrNoRows) {
		return false, 0, nil
	}
	if err != nil {
		return false, 0, err
	}
	return true, msgCount, nil
}

func liveInEpochTx(ctx context.Context, tx *sql.Tx, node, key, epoch string) (bool, error) {
	var listed int
	err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM sessions s
		JOIN nodes n ON n.node = s.node
		LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		WHERE s.node = ? AND s.key = ? AND s.deleted = 0
		  AND COALESCE(ss.purged, 0) = 0
		  AND COALESCE(ss.gone, 0) = 0
		  AND COALESCE(NULLIF(ss.node_epoch, ''), n.epoch) = ?`,
		node, key, epoch).Scan(&listed)
	return listed > 0, err
}

// hasCopyMessages reports whether generation gen of (node, key) currently
// holds at least one message chunk.
func (s *Store) hasCopyMessages(ctx context.Context, node, key string, gen int64) (bool, error) {
	var exists bool
	err := s.db.QueryRowContext(ctx, `
		SELECT EXISTS(SELECT 1 FROM message_chunks WHERE node = ? AND key = ? AND gen = ?)`,
		node, key, gen).Scan(&exists)
	return exists, err
}

func (s *Store) copyHasFlag(ctx context.Context, node, key string, gen, flag int64) (bool, error) {
	var exists bool
	err := s.db.QueryRowContext(ctx, `
		SELECT EXISTS(SELECT 1 FROM chunk_index WHERE node = ? AND key = ? AND gen = ? AND (flags & ?) <> 0)`,
		node, key, gen, flag).Scan(&exists)
	return exists, err
}

// copyRawBytes returns the exact sum of MessageSize(m) across all stored
// messages in generation gen of (node, key). Because encodeChunk marshals a
// JSON array [m1,m2,...], each non-empty chunk's raw_bytes equals
// (SUM(MessageSize(m_i))) + 1.
func (s *Store) copyRawBytes(ctx context.Context, node, key string, gen int64) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx, `
		SELECT COALESCE(SUM(raw_bytes - 1), 0) FROM message_chunks
		WHERE node = ? AND key = ? AND gen = ? AND msg_count > 0`,
		node, key, gen).Scan(&n)
	return n, err
}

// stagedCopyValid reports whether the committed generation for (node, key) is
// still gen-1 and the previously written chunk ending at lastID for staged
// generation gen is still intact.
func (s *Store) stagedCopyValid(ctx context.Context, node, key string, gen, lastID int64) (bool, error) {
	var inUse int64
	err := s.db.QueryRowContext(ctx, `SELECT gen FROM content WHERE node = ? AND key = ?`, node, key).Scan(&inUse)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if inUse != gen-1 {
		return false, nil
	}
	if lastID > 0 {
		var exists bool
		err = s.db.QueryRowContext(ctx, `
			SELECT EXISTS(SELECT 1 FROM message_chunks WHERE node = ? AND key = ? AND gen = ? AND last_id = ?)`,
			node, key, gen, lastID).Scan(&exists)
		if err != nil || !exists {
			return false, err
		}
	}
	return true, nil
}

// NewAppendCopy removes any leftover negative staging generations for (node, key)
// and returns the negative staging generation for appending to baseGen.
func (s *Store) NewAppendCopy(ctx context.Context, node, key string, baseGen int64) (int64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM chunk_fts WHERE rowid IN (SELECT chunk_id FROM chunk_index WHERE node = ? AND key = ? AND gen < 0)`,
		node, key); err != nil {
		return 0, err
	}
	for _, table := range []string{"search_files", "chunk_index", "message_chunks"} {
		if _, err := tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE node = ? AND key = ? AND gen < 0`, node, key); err != nil {
			return 0, err
		}
	}
	return -baseGen, tx.Commit()
}

// stagedAppendValid reports whether content still holds (baseGen, baseHash) and
// the staged negative generation still ends at lastID.
func (s *Store) stagedAppendValid(ctx context.Context, node, key string, baseGen int64, baseHash string, stagedGen, lastID int64) (bool, error) {
	var inUse int64
	var curHash string
	err := s.db.QueryRowContext(ctx, `SELECT gen, prefix_hash FROM content WHERE node = ? AND key = ?`, node, key).Scan(&inUse, &curHash)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if inUse != baseGen || curHash != baseHash {
		return false, nil
	}
	var exists bool
	err = s.db.QueryRowContext(ctx, `
		SELECT EXISTS(SELECT 1 FROM message_chunks WHERE node = ? AND key = ? AND gen = ? AND last_id = ?)`,
		node, key, stagedGen, lastID).Scan(&exists)
	return exists, err
}

// BumpCopyFidelity promotes a verified complete copy's fidelity to
// copyFidelityArchive in-place with zero chunk writes after origin confirms
// its 64 KiB prefix hash matches baseHash through the end of the session.
func (s *Store) BumpCopyFidelity(ctx context.Context, node, key, epoch string, baseGen, rev int64, format int, level *int, baseHash string) error {
	return s.BumpCopyRev(ctx, node, key, epoch, baseGen, rev, format, level, copyFidelityArchive, baseHash)
}

// BumpCopyRev updates a copy's revision after a metadata-only revision bump
// with zero chunk writes, verifying baseGen and baseHash atomically.
func (s *Store) BumpCopyRev(ctx context.Context, node, key, epoch string, baseGen, rev int64, format int, level *int, fidelity int, baseHash string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	live, err := liveInEpochTx(ctx, tx, node, key, epoch)
	if err != nil {
		return err
	}
	if !live {
		return ErrFeedChanged
	}
	var curGen int64
	var curHash string
	err = tx.QueryRowContext(ctx, `SELECT gen, prefix_hash FROM content WHERE node = ? AND key = ?`, node, key).Scan(&curGen, &curHash)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && (curGen != baseGen || curHash != baseHash)) {
		return ErrFeedChanged
	}
	if err != nil {
		return err
	}
	if err := finalizeCopyInTx(ctx, tx, copyFinalizeParams{
		node:             node,
		key:              key,
		epoch:            epoch,
		gen:              baseGen,
		rev:              rev,
		format:           format,
		level:            level,
		fidelity:         fidelity,
		prefixHash:       baseHash,
		keepExistingMeta: true,
		now:              s.now().UnixMilli(),
	}); err != nil {
		return err
	}
	return tx.Commit()
}

// AppendToCopy atomically appends a single-page delta to baseGen (coalescing a
// small tail chunk when eligible) without rewriting earlier immutable chunks.
func (s *Store) AppendToCopy(ctx context.Context, node, key, epoch string, baseGen, rev int64, complete bool, format int, level *int, fidelity int, baseHash string, msgs []Message, newPrefixHash string) error {
	items, err := encodeMessages(msgs)
	if err != nil {
		return err
	}
	return s.appendEncodedToCopy(ctx, node, key, epoch, baseGen, rev, complete, format, level, fidelity, baseHash, items, newPrefixHash)
}

func (s *Store) appendEncodedToCopy(ctx context.Context, node, key, epoch string, baseGen, rev int64, complete bool, format int, level *int, fidelity int, baseHash string, items []encodedMessage, newPrefixHash string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	live, err := liveInEpochTx(ctx, tx, node, key, epoch)
	if err != nil {
		return err
	}
	if !live {
		return ErrFeedChanged
	}
	var curGen int64
	var curHash string
	err = tx.QueryRowContext(ctx, `SELECT gen, prefix_hash FROM content WHERE node = ? AND key = ?`, node, key).Scan(&curGen, &curHash)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && (curGen != baseGen || curHash != baseHash)) {
		return ErrFeedChanged
	}
	if err != nil {
		return err
	}
	if err := addEncodedToCopyInTx(ctx, tx, node, key, baseGen, items); err != nil {
		return err
	}
	if err := finalizeCopyInTx(ctx, tx, copyFinalizeParams{
		node:              node,
		key:               key,
		epoch:             epoch,
		gen:               baseGen,
		rev:               rev,
		complete:          complete,
		format:            format,
		level:             level,
		fidelity:          fidelity,
		monotonicFidelity: true,
		prefixHash:        newPrefixHash,
		dropOtherGens:     true,
		now:               s.now().UnixMilli(),
	}); err != nil {
		return err
	}
	return tx.Commit()
}

// CommitAppendCopy atomically moves chunks staged under negative stagedGen into
// active baseGen (coalescing the boundary chunk if the tail of baseGen is small)
// and updates content/copy_structure/copy_meta in one transaction.
func (s *Store) CommitAppendCopy(ctx context.Context, node, key, epoch string, baseGen, stagedGen, rev int64, complete bool, format int, level *int, fidelity int, baseHash, newPrefixHash string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	live, err := liveInEpochTx(ctx, tx, node, key, epoch)
	if err != nil {
		return err
	}
	if !live {
		return ErrFeedChanged
	}
	var curGen int64
	var curHash string
	err = tx.QueryRowContext(ctx, `SELECT gen, prefix_hash FROM content WHERE node = ? AND key = ?`, node, key).Scan(&curGen, &curHash)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && (curGen != baseGen || curHash != baseHash)) {
		return ErrFeedChanged
	}
	if err != nil {
		return err
	}

	// Boundary coalescing: if baseGen's tail chunk is small (< 16 msgs and < 48 KiB),
	// merge it with stagedGen's head chunk before adopting the rest of stagedGen.
	var tailID int64
	var tailCount, tailRaw, tailCodec int
	var tailData []byte
	tailErr := tx.QueryRowContext(ctx, `
		SELECT chunk_id, msg_count, raw_bytes, codec, data
		FROM message_chunks WHERE node = ? AND key = ? AND gen = ?
		ORDER BY first_id DESC LIMIT 1`, node, key, baseGen).Scan(&tailID, &tailCount, &tailRaw, &tailCodec, &tailData)
	if tailErr != nil && !errors.Is(tailErr, sql.ErrNoRows) {
		return tailErr
	}
	if tailErr == nil && tailCount < coalesceChunkMsgs && tailRaw < coalesceChunkRawBytes {
		var headID int64
		var headCodec int
		var headData []byte
		headErr := tx.QueryRowContext(ctx, `
			SELECT chunk_id, codec, data
			FROM message_chunks WHERE node = ? AND key = ? AND gen = ?
			ORDER BY first_id ASC LIMIT 1`, node, key, stagedGen).Scan(&headID, &headCodec, &headData)
		if headErr != nil && !errors.Is(headErr, sql.ErrNoRows) {
			return headErr
		}
		if headErr == nil {
			tailMsgs, err := decodeChunk(tailCodec, tailData)
			if err != nil {
				return err
			}
			headMsgs, err := decodeChunk(headCodec, headData)
			if err != nil {
				return err
			}
			if err := deleteChunkByIDInTx(ctx, tx, tailID); err != nil {
				return err
			}
			if err := deleteChunkByIDInTx(ctx, tx, headID); err != nil {
				return err
			}
			combined := make([]Message, 0, len(tailMsgs)+len(headMsgs))
			combined = append(combined, tailMsgs...)
			combined = append(combined, headMsgs...)
			encoded, err := encodeMessages(combined)
			if err != nil {
				return err
			}
			for _, chunk := range splitEncodedChunks(encoded) {
				if _, err := insertEncodedChunkInTx(ctx, tx, node, key, baseGen, chunk); err != nil {
					return err
				}
			}
		}
	}

	// Atomically move all remaining staged chunks into baseGen.
	for _, table := range []string{"message_chunks", "chunk_index", "search_files"} {
		if _, err := tx.ExecContext(ctx, `UPDATE `+table+` SET gen = ? WHERE node = ? AND key = ? AND gen = ?`,
			baseGen, node, key, stagedGen); err != nil {
			return err
		}
	}

	if err := finalizeCopyInTx(ctx, tx, copyFinalizeParams{
		node:              node,
		key:               key,
		epoch:             epoch,
		gen:               baseGen,
		rev:               rev,
		complete:          complete,
		format:            format,
		level:             level,
		fidelity:          fidelity,
		monotonicFidelity: true,
		prefixHash:        newPrefixHash,
		dropOtherGens:     true,
		now:               s.now().UnixMilli(),
	}); err != nil {
		return err
	}
	return tx.Commit()
}

// DropStagedCopy deletes staged chunks/indexes for gen only if gen is not the
// active generation in content.
func (s *Store) DropStagedCopy(ctx context.Context, node, key string, gen int64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var active bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM content WHERE node = ? AND key = ? AND gen = ?)`,
		node, key, gen).Scan(&active); err != nil {
		return err
	}
	if active {
		return nil
	}
	if err := deleteCopyGenInTx(ctx, tx, node, key, gen); err != nil {
		return err
	}
	return tx.Commit()
}
