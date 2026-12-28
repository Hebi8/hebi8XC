package sessions

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

// Query selects sessions for a listing. Empty fields do not filter.
type Query struct {
	Node    string   // node id
	Agent   string   // exact
	Project string   // part of the project name or path
	Since   int64    // updated at or after, Unix milliseconds
	Text    []string // each must be part of the title or the project name
	Limit   int
	// After continues a listing: it is the Next of the page before.
	After string
}

// position is where a listing stands after a session, by the three values
// it is ordered by. It travels as the After of the next page.
type position struct {
	UpdatedAt int64  `json:"u"`
	Node      string `json:"n"`
	Key       string `json:"k"`
}

func (p position) String() string {
	raw, _ := json.Marshal(p)
	return base64.RawURLEncoding.EncodeToString(raw)
}

func parsePosition(text string) (position, error) {
	var p position
	raw, err := base64.RawURLEncoding.DecodeString(text)
	if err == nil {
		err = json.Unmarshal(raw, &p)
	}
	if err != nil {
		return position{}, errors.New("after is not the next of an earlier page")
	}
	return p, nil
}

// Listed is a session together with the node it is on.
type Listed struct {
	Node string
	Gone bool
	Session
}

// List returns the sessions of all nodes that match q, most recently
// updated first.
func (s *Store) List(ctx context.Context, q Query) ([]Listed, error) {
	where := []string{"1=1"}
	var args []any
	if q.Node != "" {
		where = append(where, "node = ?")
		args = append(args, q.Node)
	}
	if q.Agent != "" {
		where = append(where, "agent = ?")
		args = append(args, q.Agent)
	}
	if q.Project != "" {
		where = append(where, `(project LIKE ? ESCAPE '\' OR project_path LIKE ? ESCAPE '\')`)
		args = append(args, Like(q.Project), Like(q.Project))
	}
	if q.Since > 0 {
		where = append(where, "updated_at >= ?")
		args = append(args, q.Since)
	}
	for _, text := range q.Text {
		where = append(where, `(title LIKE ? ESCAPE '\' OR project LIKE ? ESCAPE '\')`)
		args = append(args, Like(text), Like(text))
	}
	if q.After != "" {
		p, err := parsePosition(q.After)
		if err != nil {
			return nil, err
		}
		// What comes after p in the order below.
		where = append(where, `(updated_at < ? OR (updated_at = ? AND (node > ? OR (node = ? AND key > ?))))`)
		args = append(args, p.UpdatedAt, p.UpdatedAt, p.Node, p.Node, p.Key)
	}
	args = append(args, q.Limit)
	rows, err := s.db.QueryContext(ctx, `
		WITH visible AS (
		  SELECT `+sessionColumnsPrefixed+`, s.node, COALESCE(ss.gone, 0) AS gone
		  FROM sessions s
		  LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		  WHERE s.deleted = 0 AND COALESCE(ss.purged, 0) = 0
		  UNION ALL
		  SELECT `+sessionColumnsPrefixed+`, s.node, 1 AS gone
		  FROM archived_self s
		  WHERE NOT EXISTS (SELECT 1 FROM sessions cur WHERE cur.node = s.node AND cur.key = s.key AND cur.deleted = 0)
		    AND NOT EXISTS (SELECT 1 FROM session_state ss WHERE ss.node = s.node AND ss.key = s.key AND ss.purged = 1)
		)
		SELECT `+sessionColumns+`, node, gone FROM visible
		WHERE `+strings.Join(where, " AND ")+` ORDER BY updated_at DESC, node, key LIMIT ?`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Listed
	for rows.Next() {
		var l Listed
		if l.Session, err = scanSession(rows.Scan, &l.Node, &l.Gone); err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

// Counts returns how many sessions each node has.
func (s *Store) Counts(ctx context.Context) (map[string]int, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT node, COUNT(*) FROM (
		  SELECT s.node, s.key FROM sessions s
		  LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		  WHERE s.deleted = 0 AND COALESCE(ss.purged, 0) = 0
		  UNION ALL
		  SELECT a.node, a.key FROM archived_self a
		  WHERE NOT EXISTS (SELECT 1 FROM sessions s WHERE s.node = a.node AND s.key = a.key AND s.deleted = 0)
		    AND NOT EXISTS (SELECT 1 FROM session_state ss WHERE ss.node = a.node AND ss.key = a.key AND ss.purged = 1)
		) GROUP BY node`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]int)
	for rows.Next() {
		var node string
		var n int
		if err := rows.Scan(&node, &n); err != nil {
			return nil, err
		}
		out[node] = n
	}
	return out, rows.Err()
}

// Feeds returns what is known about the feed of every other node.
func (s *Store) Feeds(ctx context.Context) (map[string]Feed, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT node, name, epoch, cursor, synced_at FROM nodes`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]Feed)
	for rows.Next() {
		var node string
		var f Feed
		var synced int64
		if err := rows.Scan(&node, &f.Name, &f.Epoch, &f.Cursor, &synced); err != nil {
			return nil, err
		}
		if synced > 0 {
			f.SyncedAt = time.UnixMilli(synced)
		}
		out[node] = f
	}
	return out, rows.Err()
}

// Cached describes the copy of another node's session that is kept here.
type Cached struct {
	StructureLevel *int
	Format         int
	Fidelity       int    // 0 = 4 KiB wire copy, 1 = 64 KiB archive-grade copy
	Rev            int64  // revision of the session the copy was made from
	Epoch          string // origin feed epoch the copy was made from, if recorded
	Complete       bool   // false if the copy stops before the end of the session
	FetchedAt      time.Time
	LastID         int64
	MsgCount       int64
	PrefixHash     string
	gen            int64
}

// Cached returns the copy of a session's messages. ok is false if there is none.
func (s *Store) Cached(ctx context.Context, node, key string) (c Cached, ok bool, err error) {
	var fetched int64
	err = s.db.QueryRowContext(ctx, `
		SELECT c.gen, c.rev, c.complete, c.fetched_at, c.format, c.fidelity, c.last_id, c.msg_count, c.prefix_hash, cs.level, COALESCE(ss.copy_epoch, '')
		FROM content c
		LEFT JOIN copy_structure cs ON cs.node=c.node AND cs.key=c.key AND cs.gen=c.gen AND cs.rev=c.rev
		LEFT JOIN session_state ss ON ss.node=c.node AND ss.key=c.key
		WHERE c.node=? AND c.key=?`,
		node, key).Scan(&c.gen, &c.Rev, &c.Complete, &fetched, &c.Format, &c.Fidelity, &c.LastID, &c.MsgCount, &c.PrefixHash, &c.StructureLevel, &c.Epoch)
	if errors.Is(err, sql.ErrNoRows) {
		return Cached{}, false, nil
	}
	c.FetchedAt = time.UnixMilli(fetched)
	return c, err == nil, err
}

// NewCopy starts a new copy of a session's messages beside the one in use,
// if any, and returns its number. Whatever is left of copies that were
// started and never put in use is removed first. Only one copy of a session
// may be under way at a time; the caller sees to that.
func (s *Store) NewCopy(ctx context.Context, node, key string) (gen int64, err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var inUse int64
	err = tx.QueryRowContext(ctx, `SELECT gen FROM content WHERE node = ? AND key = ?`, node, key).Scan(&inUse)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	if err := deleteCopyOtherGensInTx(ctx, tx, node, key, inUse); err != nil {
		return 0, err
	}
	return inUse + 1, tx.Commit()
}

// AddToCopy appends messages to a copy.
func (s *Store) AddToCopy(ctx context.Context, node, key string, gen int64, msgs []Message) error {
	if len(msgs) == 0 {
		return nil
	}
	items, err := encodeMessages(msgs)
	if err != nil {
		return err
	}
	return s.addEncodedToCopy(ctx, node, key, gen, items)
}

func (s *Store) addEncodedToCopy(ctx context.Context, node, key string, gen int64, items []encodedMessage) error {
	if len(items) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := addEncodedToCopyInTx(ctx, tx, node, key, gen, items); err != nil {
		return err
	}
	return tx.Commit()
}

// ErrFeedChanged means the feed a copy was being made from is no longer the
// one on record for its node, or no longer lists the session.
var ErrFeedChanged = errors.New("the node's session feed changed meanwhile")

// UseCopy makes a copy the one in use and removes the others. The copy was
// made while the node's feed had the given epoch; if the feed on record is
// another one by now, or the session is gone from it, the copy describes
// something that no longer exists and ErrFeedChanged is returned instead.
func (s *Store) UseCopy(ctx context.Context, node, key, epoch string, gen, rev int64, complete bool, format int, level *int) error {
	return s.useCopy(ctx, node, key, epoch, gen, rev, complete, format, level, copyFidelityWire, "", false)
}

func (s *Store) useCopy(ctx context.Context, node, key, epoch string, gen, rev int64, complete bool, format int, level *int, fidelity int, prefixHash string, allowArchive bool) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var listed int
	if allowArchive {
		err = tx.QueryRowContext(ctx, `
			SELECT CASE WHEN EXISTS(
			  SELECT 1 FROM sessions s
			  LEFT JOIN nodes n ON n.node = s.node
			  LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
			  WHERE s.node = ? AND s.key = ? AND s.deleted = 0 AND COALESCE(ss.purged, 0) = 0
			    AND (? = '' OR COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')) = ''
			         OR COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')) = ?)
			) OR EXISTS(
			  SELECT 1 FROM archived_self a
			  WHERE a.node = ? AND a.key = ?
			    AND NOT EXISTS (SELECT 1 FROM session_state ss WHERE ss.node = a.node AND ss.key = a.key AND ss.purged = 1)
			    AND (? = '' OR a.node_epoch = '' OR a.node_epoch = ?)
			) THEN 1 ELSE 0 END`,
			node, key, epoch, epoch, node, key, epoch, epoch).Scan(&listed)
	} else {
		err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM sessions s JOIN nodes n ON n.node = s.node
			LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
			WHERE s.node = ? AND s.key = ? AND s.deleted = 0 AND COALESCE(ss.purged, 0) = 0
			  AND COALESCE(ss.gone, 0) = 0
			  AND COALESCE(NULLIF(ss.node_epoch, ''), n.epoch) = ?`,
			node, key, epoch).Scan(&listed)
	}
	if err != nil {
		return err
	}
	if listed == 0 {
		return ErrFeedChanged
	}
	// Monotonic completeness & fidelity guards: for the same (epoch, rev),
	// completeness always wins over fidelity/structure, and never overwrite a
	// complete higher-fidelity copy with a lower-fidelity copy unless structure
	// genuinely improves.
	var exRev int64
	var exComplete bool
	var exFormat, exFidelity int
	var exLevel *int
	var exEpoch string
	exErr := tx.QueryRowContext(ctx, `
		SELECT c.rev, c.complete, c.format, c.fidelity, cs.level, COALESCE(ss.copy_epoch, '')
		FROM content c
		LEFT JOIN copy_structure cs ON cs.node = c.node AND cs.key = c.key AND cs.gen = c.gen AND cs.rev = c.rev
		LEFT JOIN session_state ss ON ss.node = c.node AND ss.key = c.key
		WHERE c.node = ? AND c.key = ?`, node, key).Scan(&exRev, &exComplete, &exFormat, &exFidelity, &exLevel, &exEpoch)
	if exErr == nil {
		if exRev == rev && (epoch == "" || exEpoch == "" || exEpoch == epoch) {
			if exComplete && !complete {
				return errIncompleteDowngrade
			}
			if exComplete && exFidelity > fidelity && noStructureUpgrade(exFormat, exLevel, format, level) {
				return errFidelityDowngrade
			}
		}
	} else if !errors.Is(exErr, sql.ErrNoRows) {
		return exErr
	}
	if err := finalizeCopyInTx(ctx, tx, copyFinalizeParams{
		node:          node,
		key:           key,
		epoch:         epoch,
		gen:           gen,
		rev:           rev,
		complete:      complete,
		format:        format,
		level:         level,
		fidelity:      fidelity,
		prefixHash:    prefixHash,
		dropOtherGens: true,
		now:           s.now().UnixMilli(),
	}); err != nil {
		return err
	}
	return tx.Commit()
}

// DropCopy removes a copy that will not be used.
func (s *Store) DropCopy(ctx context.Context, node, key string, gen int64) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := deleteCopyGenInTx(ctx, tx, node, key, gen); err != nil {
		return err
	}
	return tx.Commit()
}

// CachedMessages returns messages of the copy in use with an ID above
// after, in order: at most limit, and no more than fit into budget bytes,
// but always one. more says whether the copy goes on.
func (s *Store) CachedMessages(ctx context.Context, node, key string, c Cached, after int64, limit, budget int) ([]Message, bool, error) {
	return s.cachedMessages(ctx, node, key, c, after, limit, budget, true)
}

func (s *Store) cachedMessages(ctx context.Context, node, key string, c Cached, after int64, limit, budget int, touch bool) ([]Message, bool, error) {
	out, more, err := readChunkMessages(ctx, s.db, node, key, c.gen, after, limit, budget)
	if err != nil {
		return nil, false, err
	}
	if touch {
		s.touchCopyMeta(ctx, node, key)
	}
	return out, more, nil
}

func queryStrings(ctx context.Context, db *sql.DB, query string, args ...any) ([]string, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}
