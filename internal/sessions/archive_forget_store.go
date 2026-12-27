package sessions

import (
	"context"
	"database/sql"
	"errors"
	"strings"
)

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
