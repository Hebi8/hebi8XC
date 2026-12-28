package sessions

import (
	"context"
	"database/sql"
	"errors"
)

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
	return queryStrings(ctx, s.db, `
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
	keys, err := queryStrings(ctx, s.db, `
		SELECT s.key FROM sessions s
		LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		WHERE s.node = ? AND s.deleted = 0 AND COALESCE(ss.gone, 0) = 0 AND COALESCE(ss.purged, 0) = 0`, node)
	if err != nil {
		return nil, err
	}
	out := make(map[string]bool, len(keys))
	for _, key := range keys {
		out[key] = true
	}
	return out, nil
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

// ArchiveCursorNodes returns every archive peer id we have pulled an archive feed from.
func (s *Store) ArchiveCursorNodes(ctx context.Context) ([]string, error) {
	return queryStrings(ctx, s.db, `SELECT archive_node FROM archive_cursors ORDER BY archive_node`)
}

// MaxRev returns the highest feed revision on record for node, or 0 if none.
func (s *Store) MaxRev(ctx context.Context, node string) (int64, error) {
	var rev int64
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(rev), 0) FROM sessions WHERE node = ?`, node).Scan(&rev)
	return rev, err
}
