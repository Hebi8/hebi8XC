package sessions

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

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
