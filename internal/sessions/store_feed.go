package sessions

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// Change is one entry of a feed: a session as it is at revision Rev, or the
// news that the session with this key is gone.
type Change struct {
	Rev     int64 `json:"rev"`
	Deleted bool  `json:"deleted,omitempty"`
	Purged  bool  `json:"purged,omitempty"`
	Gone    bool  `json:"gone,omitempty"`
	Session
}

const sessionColumns = `key, agent, title, project, project_path, branch, model,
	created_at, updated_at, messages, parent, spawned, archived, app, reader, tool_calls, tool_errors, tokens, files, structure`

const sessionColumnsPrefixed = `s.key, s.agent, s.title, s.project, s.project_path, s.branch, s.model,
	s.created_at, s.updated_at, s.messages, s.parent, s.spawned, s.archived, s.app, s.reader, s.tool_calls, s.tool_errors, s.tokens, s.files, s.structure`

func scanSession(scan func(...any) error, more ...any) (Session, error) {
	var sess Session
	var tokens, files string
	dest := append([]any{&sess.Key, &sess.Agent, &sess.Title, &sess.Project, &sess.ProjectPath, &sess.Branch,
		&sess.Model, &sess.CreatedAt, &sess.UpdatedAt, &sess.Messages, &sess.Parent, &sess.Spawned,
		&sess.Archived, &sess.App, &sess.Reader, &sess.ToolCalls, &sess.ToolErrors, &tokens, &files, &sess.Structure}, more...)
	if err := scan(dest...); err != nil {
		return sess, err
	}
	if err := json.Unmarshal([]byte(tokens), &sess.Tokens); err != nil {
		return sess, err
	}
	return sess, json.Unmarshal([]byte(files), &sess.Files)
}

// Changes returns the entries of the feed of node above revision after, in
// order of revision, at most limit.
func (s *Store) Changes(ctx context.Context, node string, after int64, limit int) ([]Change, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+sessionColumnsPrefixed+`, s.rev, s.deleted,
		CASE WHEN s.deleted = 1 THEN COALESCE(ss.purged, 0) ELSE 0 END
		FROM sessions s
		LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		WHERE s.node = ? AND s.rev > ? ORDER BY s.rev LIMIT ?`, node, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Change
	for rows.Next() {
		var c Change
		if c.Session, err = scanSession(rows.Scan, &c.Rev, &c.Deleted, &c.Purged); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// Lookup returns a session of node and its revision. ok is false if the
// node's feed, as far as it is known here, has no such session.
func (s *Store) Lookup(ctx context.Context, node, key string) (sess Session, rev int64, ok bool, err error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+sessionColumns+`, rev FROM sessions
		WHERE node = ? AND key = ? AND deleted = 0`, node, key)
	sess, err = scanSession(row.Scan, &rev)
	if errors.Is(err, sql.ErrNoRows) {
		return Session{}, 0, false, nil
	}
	return sess, rev, err == nil, err
}

// Feed is what is known about the feed of another node.
type Feed struct {
	Name     string
	Epoch    string
	Cursor   int64
	SyncedAt time.Time // zero if it was never read to the end
}

func (s *Store) Feed(ctx context.Context, node string) (Feed, error) {
	var f Feed
	var synced int64
	err := s.db.QueryRowContext(ctx, `SELECT name, epoch, cursor, synced_at FROM nodes WHERE node = ?`, node).
		Scan(&f.Name, &f.Epoch, &f.Cursor, &synced)
	if errors.Is(err, sql.ErrNoRows) {
		return Feed{}, nil
	}
	if synced > 0 {
		f.SyncedAt = time.UnixMilli(synced)
	}
	return f, err
}

// ErrFull means a node's feed holds more sessions than this node will keep.
var ErrFull = errors.New("the node lists more sessions than are kept")

// ApplyRemote records a page of the feed of another node: the sessions
// that changed, the ones that are gone, and how far the feed is now read.
// A page from a different epoch than the one on record means the node
// started a new feed; everything known about the old one is dropped first.
// done says the page was the last one, so the copy is complete as of now.
func (s *Store) ApplyRemote(ctx context.Context, node, name, epoch string, page []Change, cursor int64, done bool) error {
	return s.applyRemote(ctx, node, name, epoch, page, cursor, done, false)
}

func (s *Store) applyRemote(ctx context.Context, node, name, epoch string, page []Change, cursor int64, done, archive bool) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var have string
	var haveSyncedAt int64
	err = tx.QueryRowContext(ctx, `SELECT epoch, synced_at FROM nodes WHERE node = ?`, node).Scan(&have, &haveSyncedAt)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	reset := have != epoch
	// While an archive node is receiving a new epoch across multiple pages
	// (synced_at == 0 until done), hold back archive_rev for live and
	// unmirrored tombstone rows and flush them atomically once done == true so
	// downstream light nodes never read early pages with a zero/stale
	// OriginSyncedAt and permanently skip them.
	deferArchiveRev := archive && (reset || haveSyncedAt == 0)

	var seq int64
	seqDirty := false
	nextSeq := func() (int64, error) {
		if !seqDirty {
			var e error
			seq, e = loadArchiveSeq(ctx, tx)
			if e != nil {
				return 0, e
			}
			seqDirty = true
		}
		seq++
		return seq, nil
	}

	if reset {
		if archive {
			if have != "" {
				if err := transitionOldEpochInTx(ctx, tx, node, have, nextSeq); err != nil {
					return err
				}
			}
		} else {
			if err := deleteNodeNonGoneCopiesInTx(ctx, tx, node); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `
				DELETE FROM session_state WHERE node = ? AND gone = 0 AND purged = 0 AND pending_forget = 0`, node); err != nil {
				return err
			}
		}
	}

	for _, c := range page {
		c.Session = clamp(c.Session)
		var isGone, isPurged bool
		err := tx.QueryRowContext(ctx, `SELECT gone, purged FROM session_state WHERE node = ? AND key = ?`,
			node, c.Key).Scan(&isGone, &isPurged)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}

		if c.Deleted && c.Purged {
			if _, err := tx.ExecContext(ctx, `DELETE FROM content WHERE node = ? AND key = ?`, node, c.Key); err != nil {
				return err
			}
			if err := deleteCopyAllGensInTx(ctx, tx, node, c.Key); err != nil {
				return err
			}
			stillPending, err := ackPendingForgetPeersInTx(ctx, tx, node, c.Key, node)
			if err != nil {
				return err
			}
			pendingInt := 0
			if stillPending {
				pendingInt = 1
			}
			if archive {
				ar, err := nextSeq()
				if err != nil {
					return err
				}
				agent, _, _ := strings.Cut(c.Key, ":")
				res, err := tx.ExecContext(ctx, `
					UPDATE sessions SET rev = ?, deleted = 1, print = '', title = '', project = '', project_path = '',
					       branch = '', model = '', parent = '', messages = 0,
					       app = '', reader = '', tool_calls = NULL, tool_errors = NULL, tokens = 'null', files = 'null', structure = 0
					WHERE node = ? AND key = ?`, c.Rev, node, c.Key)
				if err != nil {
					return err
				}
				if n, _ := res.RowsAffected(); n == 0 {
					if _, err := tx.ExecContext(ctx, `
						INSERT INTO sessions(node, key, rev, deleted, agent) VALUES (?, ?, ?, 1, ?)`,
						node, c.Key, c.Rev, agent); err != nil {
						return err
					}
				}
				if _, err := tx.ExecContext(ctx, `
					INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, pending_forget, live_rev)
					VALUES (?, ?, 0, 1, ?, ?, '', ?, 0)
					ON CONFLICT(node, key) DO UPDATE SET
					  gone = 0, purged = 1, archive_rev = excluded.archive_rev, node_epoch = excluded.node_epoch, copy_epoch = '', pending_forget = excluded.pending_forget, live_rev = 0`,
					node, c.Key, ar, epoch, pendingInt); err != nil {
					return err
				}
			} else {
				if _, err := tx.ExecContext(ctx, `DELETE FROM sessions WHERE node = ? AND key = ?`, node, c.Key); err != nil {
					return err
				}
				if _, err := tx.ExecContext(ctx, `
					INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, pending_forget, live_rev)
					VALUES (?, ?, 0, 1, 0, ?, '', ?, 0)
					ON CONFLICT(node, key) DO UPDATE SET gone = 0, purged = 1, node_epoch = excluded.node_epoch, copy_epoch = '', pending_forget = excluded.pending_forget, live_rev = 0`,
					node, c.Key, epoch, pendingInt); err != nil {
					return err
				}
			}
			continue
		}

		if c.Deleted {
			if isPurged {
				continue
			}
			if archive {
				var oldRev, oldLiveRev int64
				var oldGone bool
				var oldEpoch string
				var hasCopy bool
				err := tx.QueryRowContext(ctx, `
					SELECT s.rev, COALESCE(ss.live_rev, 0), COALESCE(ss.gone, 0), COALESCE(ss.node_epoch, ''),
					       EXISTS(SELECT 1 FROM content c WHERE c.node = s.node AND c.key = s.key)
					FROM sessions s
					LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
					WHERE s.node = ? AND s.key = ? AND s.deleted = 0`, node, c.Key).
					Scan(&oldRev, &oldLiveRev, &oldGone, &oldEpoch, &hasCopy)
				if err != nil && !errors.Is(err, sql.ErrNoRows) {
					return err
				}
				if hasCopy {
					// If this retained copy belongs to an earlier origin epoch than
					// the current feed, leave its epoch, rev, and live_rev intact.
					if oldGone && oldEpoch != "" && oldEpoch != epoch {
						continue
					}
					liveRev := oldLiveRev
					if !oldGone || liveRev == 0 {
						liveRev = oldRev
					}
					keepEpoch := epoch
					if oldGone && oldEpoch != "" {
						keepEpoch = oldEpoch
					}
					ar, err := nextSeq()
					if err != nil {
						return err
					}
					// Advance sessions.rev to the deletion revision so feed ordering
					// converges in both arrival orders, while preserving live_rev at
					// the last live revision so staleness stays detectable.
					if _, err := tx.ExecContext(ctx, `UPDATE sessions SET rev = ? WHERE node = ? AND key = ?`,
						c.Rev, node, c.Key); err != nil {
						return err
					}
					if _, err := tx.ExecContext(ctx, `
						INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, live_rev)
						VALUES (?, ?, 1, 0, ?, ?, '', ?)
						ON CONFLICT(node, key) DO UPDATE SET
						  gone = 1, purged = 0, archive_rev = excluded.archive_rev,
						  node_epoch = excluded.node_epoch,
						  live_rev = excluded.live_rev`,
						node, c.Key, ar, keepEpoch, liveRev); err != nil {
						return err
					}
				} else {
					var ar int64
					if !deferArchiveRev {
						ar, err = nextSeq()
						if err != nil {
							return err
						}
					}
					agent, _, _ := strings.Cut(c.Key, ":")
					res, err := tx.ExecContext(ctx, `
						UPDATE sessions SET rev = ?, deleted = 1, print = '', title = '', project = '', project_path = '',
						       branch = '', model = '', parent = '', messages = 0,
						       app = '', reader = '', tool_calls = NULL, tool_errors = NULL, tokens = 'null', files = 'null', structure = 0
						WHERE node = ? AND key = ?`, c.Rev, node, c.Key)
					if err != nil {
						return err
					}
					if n, _ := res.RowsAffected(); n == 0 {
						if _, err := tx.ExecContext(ctx, `
							INSERT INTO sessions(node, key, rev, deleted, agent) VALUES (?, ?, ?, 1, ?)`,
							node, c.Key, c.Rev, agent); err != nil {
							return err
						}
					}
					if _, err := tx.ExecContext(ctx, `
						INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, live_rev)
						VALUES (?, ?, 0, 0, ?, ?, '', 0)
						ON CONFLICT(node, key) DO UPDATE SET
						  gone = 0, archive_rev = excluded.archive_rev, node_epoch = excluded.node_epoch, copy_epoch = '', live_rev = 0`,
						node, c.Key, ar, epoch); err != nil {
						return err
					}
				}
				continue
			}
			// Light node: if archive already marked this session gone, keep it.
			if isGone {
				continue
			}
			for _, table := range []string{"sessions", "content"} {
				if _, err := tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE node = ? AND key = ?`, node, c.Key); err != nil {
					return err
				}
			}
			if err := deleteCopyAllGensInTx(ctx, tx, node, c.Key); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM session_state WHERE node = ? AND key = ? AND purged = 0 AND pending_forget = 0`, node, c.Key); err != nil {
				return err
			}
			continue
		}

		if isPurged {
			continue
		}
		if err := upsert(ctx, tx, node, c.Session, c.Rev, ""); err != nil {
			return err
		}
		if archive {
			var ar int64
			if !deferArchiveRev {
				ar, err = nextSeq()
				if err != nil {
					return err
				}
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, live_rev)
				VALUES (?, ?, 0, 0, ?, ?, '', ?)
				ON CONFLICT(node, key) DO UPDATE SET
				  gone = 0, purged = 0, archive_rev = excluded.archive_rev, node_epoch = excluded.node_epoch, live_rev = excluded.live_rev`,
				node, c.Key, ar, epoch, c.Rev); err != nil {
				return err
			}
		} else {
			if _, err := tx.ExecContext(ctx, `UPDATE session_state SET gone = 0, node_epoch = ?, live_rev = ? WHERE node = ? AND key = ?`,
				epoch, c.Rev, node, c.Key); err != nil {
				return err
			}
		}
	}

	if deferArchiveRev && done {
		// Publish all deferred rows of this newly synced/reset epoch in
		// revision order atomically with nodes.synced_at becoming non-zero.
		rows, err := tx.QueryContext(ctx, `
			SELECT s.key, s.rev, s.deleted
			FROM sessions s
			LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
			WHERE s.node = ? AND (s.deleted = 0 OR ss.node IS NOT NULL) AND COALESCE(ss.archive_rev, 0) = 0
			ORDER BY s.rev, s.key`, node)
		if err != nil {
			return err
		}
		type deferredItem struct {
			key     string
			rev     int64
			deleted bool
		}
		var deferred []deferredItem
		for rows.Next() {
			var it deferredItem
			if err := rows.Scan(&it.key, &it.rev, &it.deleted); err != nil {
				rows.Close()
				return err
			}
			deferred = append(deferred, it)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, it := range deferred {
			ar, err := nextSeq()
			if err != nil {
				return err
			}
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
				node, it.key, ar, epoch, liveRev); err != nil {
				return err
			}
		}
	}

	if seqDirty {
		if err := saveArchiveSeq(ctx, tx, seq); err != nil {
			return err
		}
	}

	var count int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM sessions WHERE node = ? AND deleted = 0`, node).Scan(&count); err != nil {
		return err
	}
	if count > maxSessionsPerNode {
		return ErrFull
	}

	now := s.now().UnixMilli()
	synced := int64(0)
	if done {
		synced = now
	}
	clearSynced := 0
	if reset {
		clearSynced = 1
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO nodes(node, name, epoch, cursor, synced_at) VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(node) DO UPDATE SET name = excluded.name, epoch = excluded.epoch, cursor = excluded.cursor,
		  synced_at = CASE
		    WHEN excluded.synced_at > 0 THEN excluded.synced_at
		    WHEN ? = 1 THEN 0
		    ELSE nodes.synced_at
		  END`,
		node, name, epoch, cursor, synced, clearSynced); err != nil {
		return err
	}
	if epoch != "" {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO node_direct(node, epoch, synced_at) VALUES (?, ?, ?)
			ON CONFLICT(node) DO UPDATE SET epoch = excluded.epoch, synced_at = excluded.synced_at`,
			node, epoch, now); err != nil {
			return err
		}
	}
	return tx.Commit()
}
