package sessions

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
)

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
	return transitionOldEpochInTx(ctx, tx, node, oldEpoch, nil)
}

func transitionOldEpochInTx(ctx context.Context, tx *sql.Tx, node, oldEpoch string, nextArchiveRev func() (int64, error)) error {
	rows, err := tx.QueryContext(ctx, `
		SELECT s.key, s.rev, s.deleted,
		       EXISTS(SELECT 1 FROM content c WHERE c.node = s.node AND c.key = s.key),
		       COALESCE(ss.purged, 0),
		       COALESCE(ss.gone, 0),
		       COALESCE(ss.pending_forget, 0),
		       COALESCE(ss.live_rev, 0),
		       COALESCE(ss.node_epoch, ''),
		       COALESCE(ss.archive_rev, 0)
		FROM sessions s
		LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		WHERE s.node = ?`, node)
	if err != nil {
		return err
	}
	type existing struct {
		key                                           string
		rev, liveRev, archiveRev                      int64
		nodeEpoch                                     string
		deleted, hasCopy, purged, gone, pendingForget bool
	}
	var list []existing
	for rows.Next() {
		var ex existing
		if err := rows.Scan(&ex.key, &ex.rev, &ex.deleted, &ex.hasCopy, &ex.purged, &ex.gone, &ex.pendingForget, &ex.liveRev, &ex.nodeEpoch, &ex.archiveRev); err != nil {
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
			if ex.gone && ex.nodeEpoch != "" && (nextArchiveRev == nil || ex.archiveRev > 0) {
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
			var ar int64
			if nextArchiveRev != nil {
				ar, err = nextArchiveRev()
				if err != nil {
					return err
				}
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
				VALUES (?, ?, 1, 0, ?, ?, ?, ?)
				ON CONFLICT(node, key) DO UPDATE SET
				  gone = 1, purged = 0, archive_rev = excluded.archive_rev,
				  node_epoch = CASE WHEN session_state.node_epoch = '' THEN excluded.node_epoch ELSE session_state.node_epoch END,
				  copy_epoch = CASE WHEN session_state.copy_epoch = '' THEN excluded.copy_epoch ELSE session_state.copy_epoch END,
				  live_rev = CASE WHEN session_state.gone = 1 AND session_state.live_rev > 0 THEN session_state.live_rev ELSE excluded.live_rev END`,
				node, ex.key, ar, oldEpoch, copyEp, liveRev); err != nil {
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
