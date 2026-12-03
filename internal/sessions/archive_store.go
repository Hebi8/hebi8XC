package sessions

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
)

// Additive tables for Stage 1 archive mirroring, retention (gone), explicit
// forget (purged), light-node LRU copy eviction, and archive relay cursors.
// meta.schema stays "2" and no existing table columns change so older builds
// can still open sessions.db cleanly on rollback.
const archiveSchema = `
CREATE TABLE IF NOT EXISTS copy_meta (
  node         TEXT NOT NULL,
  key          TEXT NOT NULL,
  bytes        INTEGER NOT NULL DEFAULT 0,
  last_read_at INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (node, key)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS copy_meta_lru ON copy_meta(last_read_at ASC, node, key);
CREATE TRIGGER IF NOT EXISTS copy_meta_delete AFTER DELETE ON content BEGIN
  DELETE FROM copy_meta WHERE node=old.node AND key=old.key;
END;

CREATE TABLE IF NOT EXISTS session_state (
  node        TEXT NOT NULL,
  key         TEXT NOT NULL,
  gone        INTEGER NOT NULL DEFAULT 0,
  purged      INTEGER NOT NULL DEFAULT 0,
  archive_rev INTEGER NOT NULL DEFAULT 0,
  node_epoch  TEXT NOT NULL DEFAULT '',
  copy_epoch  TEXT NOT NULL DEFAULT '',
  PRIMARY KEY (node, key)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS session_state_archive_rev ON session_state(archive_rev) WHERE archive_rev > 0;

CREATE TABLE IF NOT EXISTS archived_self (
  node         TEXT NOT NULL,
  key          TEXT NOT NULL,
  rev          INTEGER NOT NULL DEFAULT 0,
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

func (s *Store) migrateArchive() error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(archiveSchema); err != nil {
		return err
	}
	// Backfill copy_meta for any copies created by an earlier build.
	if _, err := tx.Exec(`
		INSERT OR IGNORE INTO copy_meta(node, key, bytes, last_read_at)
		SELECT c.node, c.key,
		  COALESCE((SELECT SUM(length(CAST(m.text AS blob)) + length(CAST(m.thinking AS blob)) +
		                       length(CAST(m.calls AS blob)) + length(CAST(m.usage AS blob)) + 64)
		            FROM messages m WHERE m.node=c.node AND m.key=c.key AND m.gen=c.gen), 0),
		  c.fetched_at
		FROM content c
		WHERE NOT EXISTS (SELECT 1 FROM copy_meta cm WHERE cm.node=c.node AND cm.key=c.key)`); err != nil {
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
	ArchiveRev int64  `json:"archive_rev"`
	Node       string `json:"node"`
	NodeName   string `json:"node_name,omitempty"`
	NodeEpoch  string `json:"node_epoch,omitempty"`
	CopyRev    int64  `json:"copy_rev,omitempty"`
	Change
}

// archiveChangesPage is the answer of GET /v1/archive/sessions.
type archiveChangesPage struct {
	Epoch   string          `json:"epoch"`
	Changes []archiveChange `json:"changes"`
	More    bool            `json:"more"`
}

// EnsureArchiveRevs assigns monotonic archive_rev numbers to any remote
// sessions already in the store when a node is switched into archive mode.
func (s *Store) EnsureArchiveRevs(ctx context.Context, self string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	rows, err := tx.QueryContext(ctx, `
		SELECT s.node, s.key, COALESCE(n.epoch, '')
		FROM sessions s
		LEFT JOIN nodes n ON n.node = s.node
		LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		WHERE s.node <> ? AND s.deleted = 0 AND COALESCE(ss.archive_rev, 0) = 0
		ORDER BY s.node, s.rev, s.key`, self)
	if err != nil {
		return err
	}
	type item struct {
		node, key, epoch string
	}
	var missing []item
	for rows.Next() {
		var it item
		if err := rows.Scan(&it.node, &it.key, &it.epoch); err != nil {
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
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch)
			VALUES (?, ?, 0, 0, ?, ?, '')
			ON CONFLICT(node, key) DO UPDATE SET
			  archive_rev = excluded.archive_rev,
			  node_epoch = CASE WHEN session_state.node_epoch = '' THEN excluded.node_epoch ELSE session_state.node_epoch END`,
			it.node, it.key, seq, it.epoch); err != nil {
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
			&copyRev, &c.Rev, &c.Deleted, &c.Purged, &c.Gone); err != nil {
			return nil, err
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
			if err := s.applyArchiveSelf(ctx, tx, self, c); err != nil {
				return err
			}
			continue
		}

		// Ensure nodes row exists so unknown/offline origin nodes are listed
		// and resolved cleanly, without ever corrupting nodes[origin].cursor.
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO nodes(node, name, epoch, cursor, synced_at) VALUES (?, ?, ?, 0, ?)
			ON CONFLICT(node) DO UPDATE SET
			  name = CASE WHEN nodes.name = '' AND excluded.name <> '' THEN excluded.name ELSE nodes.name END,
			  epoch = CASE WHEN nodes.epoch = '' AND excluded.epoch <> '' THEN excluded.epoch ELSE nodes.epoch END,
			  synced_at = CASE WHEN nodes.synced_at = 0 THEN excluded.synced_at ELSE nodes.synced_at END`,
			c.Node, c.NodeName, c.NodeEpoch, now); err != nil {
			return err
		}

		var isGone, isPurged bool
		var stateEpoch string
		err := tx.QueryRowContext(ctx, `SELECT gone, purged, node_epoch FROM session_state WHERE node = ? AND key = ?`,
			c.Node, c.Key).Scan(&isGone, &isPurged, &stateEpoch)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		if c.Deleted && c.Purged {
			for _, table := range []string{"sessions", "content", "messages"} {
				if _, err := tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE node = ? AND key = ?`, c.Node, c.Key); err != nil {
					return err
				}
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch)
				VALUES (?, ?, 0, 1, 0, ?, '')
				ON CONFLICT(node, key) DO UPDATE SET gone = 0, purged = 1, node_epoch = excluded.node_epoch, copy_epoch = ''`,
				c.Node, c.Key, c.NodeEpoch); err != nil {
				return err
			}
			continue
		}

		if isPurged {
			continue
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

		var nodeEpoch string
		if err := tx.QueryRowContext(ctx, `SELECT epoch FROM nodes WHERE node = ?`, c.Node).Scan(&nodeEpoch); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		if c.Deleted {
			// Normal deletion relayed by archive (archive held no copy).
			// Only delete if not already gone and not newer locally in the same epoch.
			if !isGone && haveRow && (c.NodeEpoch == "" || nodeEpoch == "" || c.NodeEpoch == nodeEpoch) && haveRev <= c.Rev {
				for _, table := range []string{"sessions", "content", "messages"} {
					if _, err := tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE node = ? AND key = ?`, c.Node, c.Key); err != nil {
						return err
					}
				}
				if _, err := tx.ExecContext(ctx, `DELETE FROM session_state WHERE node = ? AND key = ? AND purged = 0`, c.Node, c.Key); err != nil {
					return err
				}
			}
			continue
		}

		// Live or gone session from archive.
		effectiveRev := c.Rev
		if c.Gone && c.CopyRev > 0 {
			effectiveRev = c.CopyRev
		}
		sameEpoch := c.NodeEpoch == "" || nodeEpoch == "" || c.NodeEpoch == nodeEpoch

		if c.Gone {
			// Converge in both arrival orders: if we don't have a newer live row in
			// the same epoch, retain/restore the archived metadata with gone=1.
			if haveRow && !haveDeleted && !isGone && sameEpoch && haveRev > c.Rev {
				continue
			}
			if err := upsert(ctx, tx, c.Node, c.Session, effectiveRev, ""); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch)
				VALUES (?, ?, 1, 0, 0, ?, '')
				ON CONFLICT(node, key) DO UPDATE SET
				  gone = 1, purged = 0,
				  node_epoch = CASE WHEN excluded.node_epoch <> '' THEN excluded.node_epoch ELSE session_state.node_epoch END`,
				c.Node, c.Key, c.NodeEpoch); err != nil {
				return err
			}
			touchedNodes[c.Node] = true
			continue
		}

		// Non-gone session relayed from archive (e.g. for an offline peer).
		// Never overwrite a newer direct-pulled live session in the same epoch.
		if haveRow && !haveDeleted && !isGone && sameEpoch && haveRev >= c.Rev {
			continue
		}
		if err := upsert(ctx, tx, c.Node, c.Session, c.Rev, ""); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch)
			VALUES (?, ?, 0, 0, 0, ?, '')
			ON CONFLICT(node, key) DO UPDATE SET
			  gone = 0, purged = 0,
			  node_epoch = CASE WHEN excluded.node_epoch <> '' THEN excluded.node_epoch ELSE session_state.node_epoch END`,
			c.Node, c.Key, c.NodeEpoch); err != nil {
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

func (s *Store) applyArchiveSelf(ctx context.Context, tx *sql.Tx, self string, c archiveChange) error {
	var isPurged bool
	err := tx.QueryRowContext(ctx, `SELECT purged FROM session_state WHERE node = ? AND key = ?`, self, c.Key).Scan(&isPurged)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	if c.Deleted && c.Purged {
		return purgeLocalInTx(ctx, tx, self, c.Key)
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
	if c.CopyRev > 0 {
		rev = c.CopyRev
	}
	tokens, _ := json.Marshal(c.Session.Tokens)
	files, _ := json.Marshal(c.Session.Files)
	_, err = tx.ExecContext(ctx, `
		INSERT INTO archived_self(node, key, rev, node_epoch, agent, title, project, project_path, branch,
		                          model, created_at, updated_at, messages, parent, spawned, archived,
		                          app, reader, tool_calls, tool_errors, tokens, files, structure)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(node, key) DO UPDATE SET
		  rev = excluded.rev, node_epoch = excluded.node_epoch, agent = excluded.agent,
		  title = excluded.title, project = excluded.project, project_path = excluded.project_path,
		  branch = excluded.branch, model = excluded.model, created_at = excluded.created_at,
		  updated_at = excluded.updated_at, messages = excluded.messages, parent = excluded.parent,
		  spawned = excluded.spawned, archived = excluded.archived, app = excluded.app,
		  reader = excluded.reader, tool_calls = excluded.tool_calls, tool_errors = excluded.tool_errors,
		  tokens = excluded.tokens, files = excluded.files, structure = excluded.structure`,
		self, c.Key, rev, c.NodeEpoch, c.Agent, c.Title, c.Project, c.ProjectPath, c.Branch,
		c.Model, c.CreatedAt, c.UpdatedAt, c.Messages, c.Parent, c.Spawned, c.Archived,
		c.App, c.Reader, c.ToolCalls, c.ToolErrors, string(tokens), string(files), c.Structure)
	return err
}

// purgeLocalInTx marks (self, key) purged locally: removes archived_self and
// cached copies, emits a tombstone at next local rev in sessions, and marks
// session_state.purged=1 so SetLocal never re-imports key.
func purgeLocalInTx(ctx context.Context, tx *sql.Tx, self, key string) error {
	for _, table := range []string{"archived_self", "content", "messages"} {
		if _, err := tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE node = ? AND key = ?`, self, key); err != nil {
			return err
		}
	}
	var selfEpoch string
	if err := tx.QueryRowContext(ctx, `SELECT v FROM meta WHERE k = 'epoch'`).Scan(&selfEpoch); err != nil && !errors.Is(err, sql.ErrNoRows) {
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
		INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch)
		VALUES (?, ?, 0, 1, 0, ?, '')
		ON CONFLICT(node, key) DO UPDATE SET gone = 0, purged = 1, node_epoch = excluded.node_epoch, copy_epoch = ''`,
		self, key, selfEpoch)
	return err
}

// Forget purges (node, key) from the local store.
// - If node == self: marks local session purged=1 and deleted=1 at next local rev.
// - If node != self && archive: wipes copies, marks deleted=1 tombstone, records purged=1 at next archive_rev.
// - If node != self && !archive: wipes sessions/copies and records purged=1.
func (s *Store) Forget(ctx context.Context, self, node, key string, archive bool) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if node == self {
		if err := purgeLocalInTx(ctx, tx, self, key); err != nil {
			return err
		}
		return tx.Commit()
	}

	for _, table := range []string{"content", "messages"} {
		if _, err := tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE node = ? AND key = ?`, node, key); err != nil {
			return err
		}
	}
	var nodeEpoch string
	if err := tx.QueryRowContext(ctx, `SELECT epoch FROM nodes WHERE node = ?`, node).Scan(&nodeEpoch); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	if archive {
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
			INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch)
			VALUES (?, ?, 0, 1, ?, ?, '')
			ON CONFLICT(node, key) DO UPDATE SET
			  gone = 0, purged = 1, archive_rev = excluded.archive_rev,
			  node_epoch = CASE WHEN excluded.node_epoch <> '' THEN excluded.node_epoch ELSE session_state.node_epoch END,
			  copy_epoch = ''`,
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
			INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch)
			VALUES (?, ?, 0, 1, 0, ?, '')
			ON CONFLICT(node, key) DO UPDATE SET
			  gone = 0, purged = 1,
			  node_epoch = CASE WHEN excluded.node_epoch <> '' THEN excluded.node_epoch ELSE session_state.node_epoch END,
			  copy_epoch = ''`,
			node, key, nodeEpoch); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// mirrorCandidate is a remote session an archive node should mirror or probe.
type mirrorCandidate struct {
	Key       string
	Rev       int64
	CopyEpoch string
	NodeEpoch string
}

// MirrorCandidates lists non-deleted, non-gone sessions of node that have no
// copy yet, have a stale copy, had their origin epoch reset, or may need a
// format/structure refresh probe.
func (s *Store) MirrorCandidates(ctx context.Context, node string) ([]mirrorCandidate, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT s.key, s.rev, COALESCE(ss.copy_epoch, ''), COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, ''))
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
		    OR c.format < 1
		    OR cs.level IS NULL
		    OR (COALESCE(ss.copy_epoch, '') <> '' AND ss.copy_epoch <> COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')))
		  )
		ORDER BY s.updated_at DESC, s.key ASC`, node)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []mirrorCandidate
	for rows.Next() {
		var c mirrorCandidate
		if err := rows.Scan(&c.Key, &c.Rev, &c.CopyEpoch, &c.NodeEpoch); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// EvictCopies removes least-recently-read remote message copies until total
// cached bytes <= maxBytes, skipping any (node, key) present in skip.
// It never touches sessions feed rows or export_* tables.
func (s *Store) EvictCopies(ctx context.Context, maxBytes int64, skip map[[2]string]bool) (evicted int, err error) {
	if maxBytes <= 0 {
		return 0, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	var total int64
	if err := tx.QueryRowContext(ctx, `
		SELECT COALESCE(SUM(cm.bytes), 0)
		FROM copy_meta cm
		JOIN content c ON c.node = cm.node AND c.key = cm.key`).Scan(&total); err != nil {
		return 0, err
	}
	if total <= maxBytes {
		return 0, nil
	}

	rows, err := tx.QueryContext(ctx, `
		SELECT cm.node, cm.key, cm.bytes
		FROM copy_meta cm
		JOIN content c ON c.node = cm.node AND c.key = cm.key
		ORDER BY cm.last_read_at ASC, cm.node ASC, cm.key ASC`)
	if err != nil {
		return 0, err
	}
	type candidate struct {
		node, key string
		bytes     int64
	}
	var list []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Scan(&c.node, &c.key, &c.bytes); err != nil {
			rows.Close()
			return 0, err
		}
		list = append(list, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	for _, c := range list {
		if total <= maxBytes {
			break
		}
		if skip[[2]string{c.node, c.key}] {
			continue
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM content WHERE node = ? AND key = ?`, c.node, c.key); err != nil {
			return 0, err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM messages WHERE node = ? AND key = ?`, c.node, c.key); err != nil {
			return 0, err
		}
		total -= c.bytes
		evicted++
	}
	return evicted, tx.Commit()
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

// LookupAny returns a session of node (including archived_self for this node's
// own >30-day gone sessions), its revision, and whether it is gone from origin.
func (s *Store) LookupAny(ctx context.Context, node, key string) (sess Session, rev int64, gone, ok bool, err error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT `+sessionColumnsPrefixed+`, s.rev, COALESCE(ss.gone, 0)
		FROM sessions s
		LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		WHERE s.node = ? AND s.key = ? AND s.deleted = 0 AND COALESCE(ss.purged, 0) = 0`, node, key)
	sess, err = scanSession(row.Scan, &rev, &gone)
	if err == nil {
		return sess, rev, gone, true, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Session{}, 0, false, false, err
	}
	row = s.db.QueryRowContext(ctx, `
		SELECT `+sessionColumnsPrefixed+`, s.rev
		FROM archived_self s
		WHERE s.node = ? AND s.key = ?
		  AND NOT EXISTS (SELECT 1 FROM session_state ss WHERE ss.node = s.node AND ss.key = s.key AND ss.purged = 1)`, node, key)
	sess, err = scanSession(row.Scan, &rev)
	if errors.Is(err, sql.ErrNoRows) {
		return Session{}, 0, false, false, nil
	}
	if err != nil {
		return Session{}, 0, false, false, err
	}
	return sess, rev, true, true, nil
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

// touchCopyMeta updates copy_meta.last_read_at after reading a cached copy.
func (s *Store) touchCopyMeta(ctx context.Context, node, key string) {
	_, _ = s.db.ExecContext(ctx, `UPDATE copy_meta SET last_read_at = ? WHERE node = ? AND key = ?`,
		s.now().UnixMilli(), node, key)
}

func estimateCopyBytes(ctx context.Context, tx *sql.Tx, node, key string, gen int64) (int64, error) {
	var n int64
	err := tx.QueryRowContext(ctx, `
		SELECT COALESCE(SUM(length(CAST(text AS blob)) + length(CAST(thinking AS blob)) +
		                    length(CAST(calls AS blob)) + length(CAST(usage AS blob)) + 64), 0)
		FROM messages WHERE node = ? AND key = ? AND gen = ?`, node, key, gen).Scan(&n)
	return n, err
}
