package sessions

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

const webchatSchema = `
CREATE TABLE IF NOT EXISTS webchat_messages (
	node TEXT NOT NULL,
	key TEXT NOT NULL,
	id INTEGER NOT NULL,
	seq INTEGER NOT NULL,
	turn_key TEXT NOT NULL,
	payload BLOB NOT NULL,
	PRIMARY KEY (node, key, id)
) WITHOUT ROWID;`

var errWebchatForgotten = errors.New("webchat session was forgotten")

// WebIndex serves locally ingested webchat:* sessions and messages from sessions.db.
type WebIndex struct {
	store *Store
	node  string
}

func NewWebIndex(store *Store, node string) *WebIndex { return &WebIndex{store: store, node: node} }

func (w *WebIndex) Sessions(ctx context.Context) ([]Session, error) {
	rows, err := w.store.db.QueryContext(ctx,
		"SELECT "+sessionColumns+" FROM sessions WHERE node=? AND key GLOB 'webchat:*' AND deleted=0", w.node)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Session
	for rows.Next() {
		sess, err := scanSession(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, sess)
	}
	return out, rows.Err()
}

// HasAny reports whether this node has ever stored a webchat:* session row
// (including deleted tombstones), distinguishing a forgotten-to-empty store
// from a brand-new node with no session index.
func (w *WebIndex) HasAny(ctx context.Context) (bool, error) {
	var exists bool
	err := w.store.db.QueryRowContext(ctx,
		"SELECT EXISTS(SELECT 1 FROM sessions WHERE node=? AND key GLOB 'webchat:*')", w.node).Scan(&exists)
	return exists, err
}

type webQueryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func queryWebMessages(ctx context.Context, q webQueryer, node, key string, after int64, limit, budget int) ([]Message, bool, error) {
	rows, err := q.QueryContext(ctx,
		"SELECT payload FROM webchat_messages WHERE node=? AND key=? AND id>? ORDER BY id LIMIT ?",
		node, key, after, limit+1)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var out []Message
	for rows.Next() {
		if len(out) == limit {
			return out, true, nil
		}
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, false, err
		}
		var m Message
		if err := json.Unmarshal(raw, &m); err != nil {
			return nil, false, err
		}
		m.Structure = webMessageStructure(m)
		budget -= MessageSize(m)
		if len(out) > 0 && budget < 0 {
			return out, true, nil
		}
		out = append(out, m)
	}
	return out, false, rows.Err()
}

func (w *WebIndex) Messages(ctx context.Context, key string, after int64, limit, budget int) ([]Message, bool, error) {
	return queryWebMessages(ctx, w.store.db, w.node, key, after, limit, budget)
}

// readWebchatSnapshot reads session metadata, revision, epoch, and one message page
// from a single SQLite read-only transaction so concurrent ingest cannot mix revisions.
func (s *Store) readWebchatSnapshot(ctx context.Context, node, key string, after int64, limit, budget int) (epoch string, meta sessionMeta, ok bool, msgs []Message, more bool, err error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return "", sessionMeta{}, false, nil, false, err
	}
	defer tx.Rollback()
	err = tx.QueryRowContext(ctx, `SELECT v FROM meta WHERE k='feed_epoch'`).Scan(&epoch)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && epoch == "") {
		err = tx.QueryRowContext(ctx, `SELECT v FROM meta WHERE k='epoch'`).Scan(&epoch)
	}
	if err != nil {
		return "", sessionMeta{}, false, nil, false, err
	}
	var deleted int
	var rev int64
	row := tx.QueryRowContext(ctx, "SELECT "+sessionColumns+",rev,deleted FROM sessions WHERE node=? AND key=?", node, key)
	sess, err := scanSession(row.Scan, &rev, &deleted)
	if errors.Is(err, sql.ErrNoRows) {
		return epoch, sessionMeta{}, false, nil, false, nil
	}
	if err != nil {
		return "", sessionMeta{}, false, nil, false, err
	}
	meta = sessionMeta{Session: sess, Rev: rev, Gone: deleted != 0, Epoch: epoch}
	if meta.Gone {
		return epoch, meta, true, nil, false, nil
	}
	msgs, more, err = queryWebMessages(ctx, tx, node, key, after, limit, budget)
	if err != nil {
		return "", sessionMeta{}, false, nil, false, err
	}
	return epoch, meta, true, msgs, more, nil
}

func (w *WebIndex) AroundStart(ctx context.Context, key string, id int64, before int) (firstID, startAfter int64, ok bool, err error) {
	err = w.store.db.QueryRowContext(ctx, "SELECT id FROM webchat_messages WHERE node=? AND key=? ORDER BY id LIMIT 1", w.node, key).Scan(&firstID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, false, nil
	}
	if err != nil {
		return 0, 0, false, err
	}
	var anchor int64
	err = w.store.db.QueryRowContext(ctx, "SELECT id FROM webchat_messages WHERE node=? AND key=? AND id<=? ORDER BY id DESC LIMIT 1", w.node, key, id).Scan(&anchor)
	if errors.Is(err, sql.ErrNoRows) {
		return firstID, 0, true, nil
	}
	if err != nil {
		return 0, 0, false, err
	}
	if before <= 0 {
		return firstID, max(0, anchor-1), true, nil
	}
	rows, err := w.store.db.QueryContext(ctx, "SELECT id FROM webchat_messages WHERE node=? AND key=? AND id<? ORDER BY id DESC LIMIT ?", w.node, key, anchor, before+1)
	if err != nil {
		return 0, 0, false, err
	}
	defer rows.Close()
	var prev []int64
	for rows.Next() {
		var pid int64
		if err := rows.Scan(&pid); err != nil {
			return 0, 0, false, err
		}
		prev = append(prev, pid)
	}
	if err := rows.Err(); err != nil {
		return 0, 0, false, err
	}
	if len(prev) > before {
		return firstID, prev[before], true, nil
	}
	return firstID, 0, true, nil
}

func (s *Store) ingestWebchat(ctx context.Context, req WebchatRequest) (WebchatResponse, error) {
	s.exportMu.Lock()
	defer s.exportMu.Unlock()
	resp := WebchatResponse{OK: true, NodeID: req.NodeID, Key: req.Key}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return resp, err
	}
	defer tx.Rollback()
	var gone bool
	if err = tx.QueryRowContext(ctx,
		"SELECT EXISTS(SELECT 1 FROM session_state WHERE node=? AND key=? AND (purged=1 OR pending_forget=1))",
		req.NodeID, req.Key).Scan(&gone); err != nil {
		return resp, err
	}
	if gone {
		return resp, errWebchatForgotten
	}
	var prev Session
	var havePrev bool
	row := tx.QueryRowContext(ctx, "SELECT "+sessionColumns+",rev FROM sessions WHERE node=? AND key=?", req.NodeID, req.Key)
	if scanned, err := scanSession(row.Scan, &resp.Rev); err == nil {
		prev, havePrev = scanned, true
	} else if !errors.Is(err, sql.ErrNoRows) {
		return resp, err
	}
	existing, err := loadWebMessages(ctx, tx, req.NodeID, req.Key)
	if err != nil {
		return resp, err
	}
	next, err := buildSnapshotMessages(req, existing)
	if err != nil {
		return resp, err
	}
	resp.Count = len(next)
	msgs := make([]Message, len(next))
	for i := range next {
		msgs[i] = next[i].msg
	}
	sess := summarizeWebSession(req, msgs, prev.CreatedAt, s.now().UnixMilli())
	msgsSame := len(existing) == len(next)
	if msgsSame {
		for i := range existing {
			if existing[i].id != next[i].id || existing[i].seq != next[i].seq ||
				existing[i].turnKey != next[i].turnKey || !bytes.Equal(existing[i].raw, next[i].raw) {
				msgsSame = false
				break
			}
		}
	}
	metaSame := havePrev && fingerprint(prev) == fingerprint(sess)
	if msgsSame && metaSame {
		return resp, tx.Commit()
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM webchat_messages WHERE node=? AND key=?", req.NodeID, req.Key); err != nil {
		return resp, err
	}
	for _, sm := range next {
		if _, err = tx.ExecContext(ctx,
			"INSERT INTO webchat_messages(node, key, id, seq, turn_key, payload) VALUES (?, ?, ?, ?, ?, ?)",
			req.NodeID, req.Key, sm.id, sm.seq, sm.turnKey, sm.raw); err != nil {
			return resp, err
		}
	}
	if err = tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(rev),0)+1 FROM sessions WHERE node=?", req.NodeID).Scan(&resp.Rev); err != nil {
		return resp, err
	}
	if err = upsert(ctx, tx, req.NodeID, sess, resp.Rev, fingerprint(sess)); err != nil {
		return resp, err
	}
	resp.Changed = true
	return resp, tx.Commit()
}
