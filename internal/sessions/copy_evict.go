package sessions

import (
	"context"
	"database/sql"
	"errors"
)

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
