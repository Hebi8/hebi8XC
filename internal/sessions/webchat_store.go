package sessions

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

// webchatChunkGen reserves generation 0 in message_chunks / chunk_index /
// chunk_fts / search_files for authoritative local webchat:* sessions. Remote
// and archived copies always allocate gen >= 1 (staging < 0).
const webchatChunkGen int64 = 0

const webchatSchema = `
CREATE TABLE IF NOT EXISTS webchat_turns (
	node TEXT NOT NULL,
	key TEXT NOT NULL,
	id INTEGER NOT NULL,
	seq INTEGER NOT NULL,
	turn_key TEXT NOT NULL,
	msg_hash TEXT NOT NULL,
	PRIMARY KEY (node, key, id)
) WITHOUT ROWID;`

var errWebchatForgotten = errors.New("webchat session was forgotten")

var (
	_ SearchSource  = (*WebIndex)(nil)
	_ AroundStarter = (*WebIndex)(nil)
)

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

func queryWebMessages(ctx context.Context, q chunkQuerier, node, key string, after int64, limit, budget int) ([]Message, bool, error) {
	msgs, more, err := readChunkMessages(ctx, q, node, key, webchatChunkGen, after, limit, budget)
	if err != nil {
		return nil, false, err
	}
	for i := range msgs {
		msgs[i].Structure = 2
	}
	return msgs, more, nil
}

func (w *WebIndex) Messages(ctx context.Context, key string, after int64, limit, budget int) ([]Message, bool, error) {
	return queryWebMessages(ctx, w.store.db, w.node, key, after, limit, budget)
}

func (w *WebIndex) Search(ctx context.Context, q SearchQuery) (LocalSearchResult, error) {
	return w.store.SearchWebchat(ctx, w.node, q)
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
	firstID, startAfter, err = w.store.chunkAroundStart(ctx, w.node, key, webchatChunkGen, id, before, 0)
	if err != nil || firstID == 0 {
		return 0, 0, false, err
	}
	return firstID, startAfter, true, nil
}

func insertWebTurnsInTx(ctx context.Context, tx *sql.Tx, node, key string, items []preparedWebMsg) error {
	for _, it := range items {
		if _, err := tx.ExecContext(ctx,
			"INSERT INTO webchat_turns(node, key, id, seq, turn_key, msg_hash) VALUES (?, ?, ?, ?, ?, ?)",
			node, key, it.turn.id, it.turn.seq, it.turn.turnKey, it.turn.msgHash); err != nil {
			return err
		}
	}
	return nil
}

func encodedFromPrepared(items []preparedWebMsg) []encodedMessage {
	if len(items) == 0 {
		return nil
	}
	out := make([]encodedMessage, len(items))
	for i := range items {
		out[i] = items[i].em
	}
	return out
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
	var prevDeleted int
	row := tx.QueryRowContext(ctx, "SELECT "+sessionColumns+",rev,deleted FROM sessions WHERE node=? AND key=?", req.NodeID, req.Key)
	if scanned, err := scanSession(row.Scan, &resp.Rev, &prevDeleted); err == nil {
		prev, havePrev = scanned, true
	} else if !errors.Is(err, sql.ErrNoRows) {
		return resp, err
	}
	existing, err := loadWebTurns(ctx, tx, req.NodeID, req.Key)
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
		msgs[i] = next[i].em.msg
	}
	sess := summarizeWebSession(req, msgs, prev.CreatedAt, s.now().UnixMilli())

	minLen := min(len(existing), len(next))
	divergeIdx := 0
	for divergeIdx < minLen && existing[divergeIdx] == next[divergeIdx].turn {
		divergeIdx++
	}
	msgsSame := divergeIdx == len(existing) && len(next) == len(existing)
	metaSame := havePrev && prevDeleted == 0 && prev.Structure == sess.Structure && fingerprint(prev) == fingerprint(sess)
	if msgsSame && metaSame {
		return resp, tx.Commit()
	}

	if !msgsSame {
		switch {
		case divergeIdx == len(existing) && len(next) > len(existing):
			// Pure append (including initial ingest): coalesce tail chunk without rewriting older chunks.
			if err = insertWebTurnsInTx(ctx, tx, req.NodeID, req.Key, next[divergeIdx:]); err != nil {
				return resp, err
			}
			if err = addEncodedToCopyInTx(ctx, tx, req.NodeID, req.Key, webchatChunkGen, encodedFromPrepared(next[divergeIdx:])); err != nil {
				return resp, err
			}
		case len(next) == 0 || divergeIdx == 0:
			// Full clear or divergence at the very first turn.
			if _, err = tx.ExecContext(ctx, "DELETE FROM webchat_turns WHERE node=? AND key=?", req.NodeID, req.Key); err != nil {
				return resp, err
			}
			if err = deleteCopyGenInTx(ctx, tx, req.NodeID, req.Key, webchatChunkGen); err != nil {
				return resp, err
			}
			if len(next) > 0 {
				if err = insertWebTurnsInTx(ctx, tx, req.NodeID, req.Key, next); err != nil {
					return resp, err
				}
				if err = addEncodedToCopyInTx(ctx, tx, req.NodeID, req.Key, webchatChunkGen, encodedFromPrepared(next)); err != nil {
					return resp, err
				}
			}
		default:
			// Mid-session edit or shrink: keep all chunks strictly before divergeID,
			// delete chunks with last_id >= divergeID, and rebuild from the boundary
			// chunk's first_id directly out of next (whose unchanged prefix matches
			// existing byte-for-byte).
			divergeID := existing[divergeIdx].id
			rows, qErr := tx.QueryContext(ctx, `
				SELECT chunk_id, first_id FROM message_chunks
				WHERE node = ? AND key = ? AND gen = ? AND last_id >= ?
				ORDER BY first_id ASC`, req.NodeID, req.Key, webchatChunkGen, divergeID)
			if qErr != nil {
				return resp, qErr
			}
			var chunkIDs []int64
			var firstChunkFirstID int64
			for rows.Next() {
				var cid, fid int64
				if err = rows.Scan(&cid, &fid); err != nil {
					rows.Close()
					return resp, err
				}
				if len(chunkIDs) == 0 {
					firstChunkFirstID = fid
				}
				chunkIDs = append(chunkIDs, cid)
			}
			if err = rows.Err(); err != nil {
				rows.Close()
				return resp, err
			}
			rows.Close()

			for _, cid := range chunkIDs {
				if err = deleteChunkByIDInTx(ctx, tx, cid); err != nil {
					return resp, err
				}
			}
			if _, err = tx.ExecContext(ctx,
				"DELETE FROM webchat_turns WHERE node=? AND key=? AND id>=?",
				req.NodeID, req.Key, divergeID); err != nil {
				return resp, err
			}
			if err = insertWebTurnsInTx(ctx, tx, req.NodeID, req.Key, next[divergeIdx:]); err != nil {
				return resp, err
			}
			tailStart := divergeIdx
			if len(chunkIDs) > 0 && firstChunkFirstID < divergeID {
				for tailStart > 0 && next[tailStart-1].turn.id >= firstChunkFirstID {
					tailStart--
				}
			}
			for _, chunk := range splitEncodedChunks(encodedFromPrepared(next[tailStart:])) {
				if _, err = insertEncodedChunkInTx(ctx, tx, req.NodeID, req.Key, webchatChunkGen, chunk); err != nil {
					return resp, err
				}
			}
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

// migrateWebchatToChunks upgrades legacy v0.2.4 webchat_messages rows into
// Schema 3 gen=0 chunks + webchat_turns inside one atomic transaction,
// backfilling explicit file tool paths and Structure=2, then drops
// webchat_messages and reclaims freed pages via a one-time best-effort VACUUM.
func (s *Store) migrateWebchatToChunks(ctx context.Context) error {
	hasLegacy, err := sqliteHasTable(s.db, "webchat_messages")
	if err != nil {
		return err
	}
	if !hasLegacy {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	type candidate struct {
		node string
		sess Session
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT `+sessionColumnsPrefixed+`, s.node
		FROM sessions s
		LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		WHERE s.key GLOB 'webchat:*' AND s.deleted = 0 AND COALESCE(ss.purged, 0) = 0
		  AND (
		    EXISTS (SELECT 1 FROM webchat_messages wm WHERE wm.node = s.node AND wm.key = s.key)
		    OR (
		      COALESCE(ss.gone, 0) = 0
		      AND COALESCE(ss.archive_rev, 0) = 0 AND COALESCE(ss.live_rev, 0) = 0
		      AND NOT EXISTS (SELECT 1 FROM nodes n WHERE n.node = s.node)
		      AND s.messages = 0 AND s.structure < 2
		    )
		  )
		ORDER BY s.node, s.key`)
	if err != nil {
		return err
	}
	var cands []candidate
	for rows.Next() {
		var c candidate
		c.sess, err = scanSession(rows.Scan, &c.node)
		if err != nil {
			rows.Close()
			return err
		}
		cands = append(cands, c)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	rows.Close()

	migratedRows := 0
	for _, c := range cands {
		mrows, err := tx.QueryContext(ctx,
			`SELECT id, seq, turn_key, payload FROM webchat_messages WHERE node=? AND key=? ORDER BY id`,
			c.node, c.sess.Key)
		if err != nil {
			return err
		}
		newSess := c.sess
		newSess.Structure = 2
		var items []preparedWebMsg
		callFilesChanged := false
		for mrows.Next() {
			var id, seq int64
			var turnKey string
			var payload []byte
			if err := mrows.Scan(&id, &seq, &turnKey, &payload); err != nil {
				mrows.Close()
				return err
			}
			var m Message
			if err := json.Unmarshal(payload, &m); err != nil {
				mrows.Close()
				return fmt.Errorf("migrate webchat %s/%s id=%d: %w", c.node, c.sess.Key, id, err)
			}
			m.ID, m.Seq, m.Structure = id, seq, 2
			if m.Kind == "" {
				m.Kind = "text"
			}
			if len(m.Calls) > 0 {
				var added bool
				m.Calls, added = populateCallFiles(m.Calls, c.sess.ProjectPath)
				callFilesChanged = callFilesChanged || added
			}
			em, err := encodeMessage(m)
			if err != nil {
				mrows.Close()
				return err
			}
			items = append(items, preparedWebMsg{
				turn: storedWebTurn{id: m.ID, seq: m.Seq, turnKey: turnKey, msgHash: webMsgHash(em.raw)},
				em:   em,
			})
		}
		if err := mrows.Err(); err != nil {
			mrows.Close()
			return err
		}
		mrows.Close()

		if len(items) > 0 {
			newSess.Files = nil
			for _, it := range items {
				for _, call := range it.em.msg.Calls {
					newSess.AddFiles(call.Files, !call.Error)
				}
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM webchat_turns WHERE node=? AND key=?`, c.node, c.sess.Key); err != nil {
				return err
			}
			if err := deleteCopyGenInTx(ctx, tx, c.node, c.sess.Key, webchatChunkGen); err != nil {
				return err
			}
			if err := insertWebTurnsInTx(ctx, tx, c.node, c.sess.Key, items); err != nil {
				return err
			}
			for _, chunk := range splitEncodedChunks(encodedFromPrepared(items)) {
				if _, err := insertEncodedChunkInTx(ctx, tx, c.node, c.sess.Key, webchatChunkGen, chunk); err != nil {
					return err
				}
			}
			migratedRows += len(items)
		}

		if c.sess.Structure != newSess.Structure || !slices.Equal(c.sess.Files, newSess.Files) || callFilesChanged {
			var nextRev int64
			if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(rev), 0) + 1 FROM sessions WHERE node = ?`, c.node).Scan(&nextRev); err != nil {
				return err
			}
			if err := upsert(ctx, tx, c.node, newSess, nextRev, fingerprint(newSess)); err != nil {
				return err
			}
		}
	}

	if _, err := tx.ExecContext(ctx, `DROP TABLE webchat_messages`); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if migratedRows > 0 {
		_, _ = s.db.ExecContext(ctx, `VACUUM`)
	}
	return nil
}
