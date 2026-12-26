package sessions

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

// Store is the node's own database of sessions, a file in the data
// directory. It holds three things:
//
//   - the feed: the sessions of this machine, each with the revision at
//     which it last changed. Peers read the feed by revision.
//   - the copies of the feeds of other nodes.
//   - the messages of sessions of other nodes that were read here.
//
// Sessions of this machine and of others share one table, told apart by the
// node id, so a listing is one query.
type Store struct {
	path              string
	searchBusyTimeout time.Duration
	db                *sql.DB
	roMu              sync.Mutex
	roDB              *sql.DB
	roBusyTimeout     time.Duration
	roClosed          bool
	now               func() time.Time
	// Serialize local refreshes with export initialization and acknowledgement.
	exportMu sync.Mutex
}

func openReadOnlySQLite(path string, busyTimeout time.Duration) (*sql.DB, error) {
	dsn := (&url.URL{
		Scheme:   "file",
		OmitHost: true,
		Path:     filepath.ToSlash(path),
		RawQuery: "mode=ro&_pragma=busy_timeout(" + strconv.FormatInt(busyTimeout.Milliseconds(), 10) + ")",
	}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(4)
	return db, nil
}

// readDB returns the store's persistent read-only SQLite pool, reopening it
// only if searchBusyTimeout was changed after OpenStore (e.g. in tests).
func (s *Store) readDB() (*sql.DB, error) {
	s.roMu.Lock()
	defer s.roMu.Unlock()
	if s.roClosed {
		return nil, errors.New("sessions store is closed")
	}
	timeout := s.searchBusyTimeout
	if s.roDB != nil && s.roBusyTimeout == timeout {
		return s.roDB, nil
	}
	db, err := openReadOnlySQLite(s.path, timeout)
	if err != nil {
		return nil, err
	}
	if s.roDB != nil {
		_ = s.roDB.Close()
	}
	s.roDB = db
	s.roBusyTimeout = timeout
	return db, nil
}

// OpenStore opens the database at path, creating it for this user only.
func OpenStore(path string, now func() time.Time) (*Store, error) {
	// SQLite gives its journal the permissions of the database file.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	f.Close()
	if err := os.Chmod(path, 0o600); err != nil {
		return nil, err
	}
	dsn := (&url.URL{Scheme: "file", OmitHost: true, Path: filepath.ToSlash(path),
		RawQuery: "_pragma=busy_timeout(5000)"}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	// One connection: every operation is short, and none can then find the
	// database locked by another.
	db.SetMaxOpenConns(1)
	s := &Store{db: db, now: now, path: path, searchBusyTimeout: 5 * time.Second}

	closeOnErr := func(e error) (*Store, error) {
		if s.roDB != nil {
			s.roDB.Close()
		}
		if s.db != nil {
			s.db.Close()
		}
		return nil, e
	}

	var tableCount int
	if err := db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type='table'`).Scan(&tableCount); err != nil {
		return closeOnErr(fmt.Errorf("%s: %w", path, err))
	}

	if tableCount == 0 {
		// Brand-new store: initialize directly at Schema 3 in WAL mode inside
		// a single atomic transaction so a crash cannot leave partial tables.
		if _, err := db.Exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;`); err != nil {
			return closeOnErr(fmt.Errorf("%s: %w", path, err))
		}
		tx, err := db.Begin()
		if err != nil {
			return closeOnErr(fmt.Errorf("%s: %w", path, err))
		}
		if _, err := tx.Exec(schemaV3Tables + archiveSchema +
			`CREATE INDEX IF NOT EXISTS session_state_pending_forget ON session_state(node, key) WHERE pending_forget = 1;` +
			copyStructureSchema + archiveTriggers +
			`INSERT OR REPLACE INTO meta(k, v) VALUES ('schema', '3'), ('archive_schema', '4');`); err != nil {
			tx.Rollback()
			return closeOnErr(fmt.Errorf("%s: %w", path, err))
		}
		if err := tx.Commit(); err != nil {
			return closeOnErr(fmt.Errorf("%s: %w", path, err))
		}
	} else {
		var version string
		if hasMeta, err := sqliteHasTable(db, "meta"); err != nil {
			return closeOnErr(fmt.Errorf("%s: %w", path, err))
		} else if hasMeta {
			err = db.QueryRow(`SELECT v FROM meta WHERE k='schema'`).Scan(&version)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return closeOnErr(fmt.Errorf("%s: %w", path, err))
			}
		}
		switch version {
		case "3":
			if _, err := db.Exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;`); err != nil {
				return closeOnErr(fmt.Errorf("%s: %w", path, err))
			}
			if _, err := db.Exec(schemaV3Tables + copyStructureSchema); err != nil {
				return closeOnErr(fmt.Errorf("%s: %w", path, err))
			}
			if err := s.migrateArchive(); err != nil {
				return closeOnErr(err)
			}
		case "", "1", "2":
			if version == "" {
				if err := s.migrateStructure(); err != nil {
					return closeOnErr(err)
				}
			}
			if version == "" || version == "1" {
				if err := s.migrateExport(); err != nil {
					return closeOnErr(err)
				}
			}
			if err := s.migrateV3(); err != nil {
				return closeOnErr(err)
			}
		default:
			return closeOnErr(fmt.Errorf("unsupported sessions schema %q", version))
		}
	}

	if _, err := s.db.Exec(webchatSchema); err != nil {
		return closeOnErr(err)
	}
	if err := s.migrateWebchatToChunks(context.Background()); err != nil {
		return closeOnErr(fmt.Errorf("%s: %w", path, err))
	}
	if _, err := s.Epoch(); err != nil {
		return closeOnErr(fmt.Errorf("%s: %w", path, err))
	}
	roDB, err := openReadOnlySQLite(path, s.searchBusyTimeout)
	if err != nil {
		return closeOnErr(fmt.Errorf("%s: %w", path, err))
	}
	s.roDB = roDB
	s.roBusyTimeout = s.searchBusyTimeout
	return s, nil
}

func (s *Store) Close() error {
	s.roMu.Lock()
	s.roClosed = true
	ro := s.roDB
	s.roDB = nil
	s.roMu.Unlock()
	var roErr error
	if ro != nil {
		roErr = ro.Close()
	}
	return errors.Join(roErr, s.db.Close())
}

// Epoch names this store's identity for local export and archive feeds.
func (s *Store) Epoch() (string, error) {
	var epoch string
	err := s.db.QueryRow(`SELECT v FROM meta WHERE k = 'epoch'`).Scan(&epoch)
	if errors.Is(err, sql.ErrNoRows) {
		raw := make([]byte, 8)
		if _, err := rand.Read(raw); err != nil {
			return "", err
		}
		epoch = hex.EncodeToString(raw)
		_, err = s.db.Exec(`INSERT INTO meta(k, v) VALUES ('epoch', ?)`, epoch)
	}
	return epoch, err
}

// FeedEpoch names this store's session feed for peers. It falls back to
// meta["epoch"] until RotateFeedEpoch writes an additive meta["feed_epoch"]
// (e.g. after restoring an older sessions.db backup), leaving meta["epoch"]
// untouched for local export and rollback compatibility.
func (s *Store) FeedEpoch() (string, error) {
	var epoch string
	err := s.db.QueryRow(`SELECT v FROM meta WHERE k = 'feed_epoch'`).Scan(&epoch)
	if err == nil && epoch != "" {
		return epoch, nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", err
	}
	return s.Epoch()
}

// RotateFeedEpoch writes a fresh random meta["feed_epoch"] distinct from the
// current FeedEpoch without touching meta["epoch"].
func (s *Store) RotateFeedEpoch(ctx context.Context) (string, error) {
	cur, err := s.FeedEpoch()
	if err != nil {
		return "", err
	}
	for {
		raw := make([]byte, 8)
		if _, err := rand.Read(raw); err != nil {
			return "", err
		}
		next := hex.EncodeToString(raw)
		if next == cur {
			continue
		}
		if _, err := s.db.ExecContext(ctx, `INSERT OR REPLACE INTO meta(k, v) VALUES ('feed_epoch', ?)`, next); err != nil {
			return "", err
		}
		return next, nil
	}
}

// fingerprint covers everything about a session that a peer may
// care about. The feed gives a session a new revision when it changes.
func fingerprint(sess Session) string {
	raw, _ := json.Marshal(sess)
	sum := sha256.Sum256(append(raw, sess.Stamp...))
	return hex.EncodeToString(sum[:12])
}

// SetLocal makes the feed of this machine, node self, match the sessions
// its index has now. New and changed sessions get the next revisions, and so
// do the marks left for sessions that are gone. It returns how many rows
// changed.
func (s *Store) SetLocal(ctx context.Context, self string, current []Session) (changed int, err error) {
	return s.SetLocalScoped(ctx, self, current, nil)
}

// SetLocalScoped updates node self's local feed from current. When covers is
// non-nil, only missing sessions for which covers(key) is true are marked
// deleted, preserving persisted rows belonging to temporarily unavailable
// sub-sources while still enforcing antigravity-acp:<id> deduplication over
// legacy Wake antigravity:<id> rows.
func (s *Store) SetLocalScoped(ctx context.Context, self string, current []Session, covers func(string) bool) (changed int, err error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	type row struct {
		print   string
		reader  string
		deleted bool
	}
	known := make(map[string]row)
	rows, err := tx.QueryContext(ctx, `SELECT key, print, reader, deleted FROM sessions WHERE node = ?`, self)
	if err != nil {
		return 0, err
	}
	for rows.Next() {
		var key string
		var r row
		if err := rows.Scan(&key, &r.print, &r.reader, &r.deleted); err != nil {
			rows.Close()
			return 0, err
		}
		known[key] = r
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	purged := make(map[string]bool)
	prows, err := tx.QueryContext(ctx, `SELECT key FROM session_state WHERE node = ? AND purged = 1`, self)
	if err != nil {
		return 0, err
	}
	for prows.Next() {
		var key string
		if err := prows.Scan(&key); err != nil {
			prows.Close()
			return 0, err
		}
		purged[key] = true
	}
	prows.Close()
	if err := prows.Err(); err != nil {
		return 0, err
	}

	var activeACP map[string]bool
	if covers != nil {
		activeACP = make(map[string]bool)
		for _, sess := range current {
			sess = clamp(sess)
			if purged[sess.Key] {
				continue
			}
			if id, ok := strings.CutPrefix(sess.Key, "antigravity-acp:"); ok {
				activeACP[id] = true
			}
		}
		for key, old := range known {
			if old.deleted || covers(key) {
				continue
			}
			if id, ok := strings.CutPrefix(key, "antigravity-acp:"); ok {
				activeACP[id] = true
			}
		}
	}

	var rev int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(rev), 0) FROM sessions WHERE node = ?`, self).Scan(&rev); err != nil {
		return 0, err
	}
	seen := make(map[string]bool, len(current))
	for _, sess := range current {
		sess = clamp(sess)
		if purged[sess.Key] {
			continue
		}
		if activeACP != nil {
			if id, ok := strings.CutPrefix(sess.Key, "antigravity:"); ok && activeACP[id] {
				continue
			}
		}
		seen[sess.Key] = true
		p := fingerprint(sess)
		if old, ok := known[sess.Key]; ok && !old.deleted && old.print == p {
			continue
		}
		rev++
		changed++
		if err := upsert(ctx, tx, self, sess, rev, p); err != nil {
			return 0, err
		}
		res, err := tx.ExecContext(ctx, `DELETE FROM archived_self WHERE node = ? AND key = ?`, self, sess.Key)
		if err != nil {
			return 0, err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			if _, err := tx.ExecContext(ctx, `DELETE FROM content WHERE node = ? AND key = ?`, self, sess.Key); err != nil {
				return 0, err
			}
			if err := deleteCopyAllGensInTx(ctx, tx, self, sess.Key); err != nil {
				return 0, err
			}
		}
	}
	for key, old := range known {
		if seen[key] || old.deleted {
			continue
		}
		if covers != nil && !covers(key) {
			id, ok := strings.CutPrefix(key, "antigravity:")
			if !ok || !activeACP[id] || old.reader == "acp" {
				continue
			}
		}
		rev++
		changed++
		if _, err := tx.ExecContext(ctx, `
			UPDATE sessions SET rev = ?, deleted = 1, print = '', title = '', project = '', project_path = '',
			       branch = '', model = '', parent = '', messages = 0,
			       app = '', reader = '', tool_calls = NULL, tool_errors = NULL, tokens = 'null', files = 'null', structure = 0
			WHERE node = ? AND key = ?`, rev, self, key); err != nil {
			return 0, err
		}
	}
	return changed, tx.Commit()
}

// HasLocalFeed reports whether node self has any published rows in sessions.
func (s *Store) HasLocalFeed(ctx context.Context, self string) (bool, error) {
	var exists bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sessions WHERE node = ?)`, self).Scan(&exists)
	return exists, err
}

// FreezeLegacyWakeAntigravity snapshots node self's existing non-ACP
// antigravity:* session keys (including deleted tombstones) once into
// meta['legacy_wake_antigravity'] so pre-upgrade Wake sessions retain their
// Wake ownership and message IDs while all other antigravity:* keys route
// permanently to the native Antigravity CLI reader.
func (s *Store) FreezeLegacyWakeAntigravity(ctx context.Context, self string) (map[string]bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var raw string
	err = tx.QueryRowContext(ctx, `SELECT v FROM meta WHERE k = 'legacy_wake_antigravity'`).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		rows, err := tx.QueryContext(ctx,
			`SELECT key FROM sessions WHERE node = ? AND key GLOB 'antigravity:*' AND (deleted = 1 OR reader <> 'acp') ORDER BY key`,
			self)
		if err != nil {
			return nil, err
		}
		var keys []string
		for rows.Next() {
			var k string
			if err := rows.Scan(&k); err != nil {
				rows.Close()
				return nil, err
			}
			keys = append(keys, k)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
		raw = strings.Join(keys, "\n")
		if _, err := tx.ExecContext(ctx, `INSERT INTO meta(k, v) VALUES ('legacy_wake_antigravity', ?)`, raw); err != nil {
			return nil, err
		}
		if err := tx.Commit(); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	out := make(map[string]bool)
	for _, line := range strings.Split(raw, "\n") {
		if line != "" {
			out[line] = true
		}
	}
	return out, nil
}

func upsert(ctx context.Context, tx *sql.Tx, node string, sess Session, rev int64, p string) error {
	tokens, _ := json.Marshal(sess.Tokens)
	files, _ := json.Marshal(sess.Files)
	_, err := tx.ExecContext(ctx, `
		INSERT INTO sessions(node, key, rev, deleted, print, agent, title, project, project_path, branch,
		                     model, created_at, updated_at, messages, parent, spawned, archived, app, reader, tool_calls, tool_errors, tokens, files, structure)
		VALUES (?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(node, key) DO UPDATE SET
		  rev = excluded.rev, deleted = 0, print = excluded.print, agent = excluded.agent,
		  title = excluded.title, project = excluded.project, project_path = excluded.project_path,
		  branch = excluded.branch, model = excluded.model, created_at = excluded.created_at,
		  updated_at = excluded.updated_at, messages = excluded.messages, parent = excluded.parent,
		  spawned = excluded.spawned, archived = excluded.archived, app=excluded.app, reader=excluded.reader, tool_calls=excluded.tool_calls, tool_errors=excluded.tool_errors, tokens=excluded.tokens, files=excluded.files, structure=excluded.structure`,
		node, sess.Key, rev, p, sess.Agent, sess.Title, sess.Project, sess.ProjectPath, sess.Branch,
		sess.Model, sess.CreatedAt, sess.UpdatedAt, sess.Messages, sess.Parent, sess.Spawned, sess.Archived, sess.App, sess.Reader, sess.ToolCalls, sess.ToolErrors, string(tokens), string(files), sess.Structure)
	return err
}

// clamp cuts the descriptive fields of a session to maxField bytes.
func clamp(sess Session) Session {
	for _, f := range []*string{&sess.Key, &sess.Agent, &sess.Title, &sess.Project, &sess.ProjectPath,
		&sess.Branch, &sess.Model, &sess.Parent, &sess.App, &sess.Reader} {
		if len(*f) > maxField {
			*f = strings.ToValidUTF8((*f)[:maxField], "")
		}
	}
	return sess
}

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
				// Peer restarted its feed (e.g. lost sessions.db or restored an older backup).
				// Preserve mirrored copies (and already-gone historical entries) under their
				// original old epoch as gone=1, and delete unmirrored non-purged old-epoch
				// rows so stale revision numbers never bleed into the new epoch.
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
						if ex.gone && ex.nodeEpoch != "" && ex.archiveRev > 0 {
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
						ar, err := nextSeq()
						if err != nil {
							return err
						}
						liveRev := ex.liveRev
						if !ex.gone || liveRev == 0 {
							liveRev = ex.rev
						}
						copyEp := ""
						if ex.hasCopy {
							copyEp = have
						}
						if _, err := tx.ExecContext(ctx, `
							INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, live_rev)
							VALUES (?, ?, 1, 0, ?, ?, ?, ?)
							ON CONFLICT(node, key) DO UPDATE SET
							  gone = 1, purged = 0, archive_rev = excluded.archive_rev,
							  node_epoch = CASE WHEN session_state.node_epoch = '' THEN excluded.node_epoch ELSE session_state.node_epoch END,
							  copy_epoch = CASE WHEN session_state.copy_epoch = '' THEN excluded.copy_epoch ELSE session_state.copy_epoch END,
							  live_rev = CASE WHEN session_state.gone = 1 AND session_state.live_rev > 0 THEN session_state.live_rev ELSE excluded.live_rev END`,
							node, ex.key, ar, have, copyEp, liveRev); err != nil {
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
				// Remove any orphaned chunk data belonging to copies that do not exist.
				if err := deleteNodeOrphanedCopiesInTx(ctx, tx, node); err != nil {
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

// Phase 1 adds copy storage and republishes metadata exactly once.
func (s *Store) migrateStructure() error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var version string
	err = tx.QueryRow("SELECT v FROM meta WHERE k='schema'").Scan(&version)
	if err == nil {
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	_, err = tx.Exec(`
 ALTER TABLE sessions ADD COLUMN app TEXT NOT NULL DEFAULT '';
 ALTER TABLE sessions ADD COLUMN reader TEXT NOT NULL DEFAULT '';
 ALTER TABLE sessions ADD COLUMN tool_calls INTEGER;
 ALTER TABLE sessions ADD COLUMN tool_errors INTEGER;
 ALTER TABLE content ADD COLUMN format INTEGER NOT NULL DEFAULT 0;
 ALTER TABLE messages ADD COLUMN kind TEXT NOT NULL DEFAULT '';
 ALTER TABLE messages ADD COLUMN thinking TEXT NOT NULL DEFAULT '';
 ALTER TABLE messages ADD COLUMN calls TEXT NOT NULL DEFAULT 'null';
 ALTER TABLE messages ADD COLUMN usage TEXT NOT NULL DEFAULT 'null';
 ALTER TABLE messages ADD COLUMN model TEXT NOT NULL DEFAULT '';
 ALTER TABLE messages ADD COLUMN calls_dropped INTEGER NOT NULL DEFAULT 0;
 UPDATE sessions SET print='';
 UPDATE nodes SET cursor=0;
 INSERT INTO meta(k,v) VALUES ('schema','1');`)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// Schema 2 adds usage/files and the local export, preserving epochs.
func (s *Store) migrateExport() error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var version string
	if err := tx.QueryRow(`SELECT v FROM meta WHERE k='schema'`).Scan(&version); err != nil {
		return err
	}
	if version == "2" || version == "3" {
		return nil
	}
	if version != "1" {
		return fmt.Errorf("unsupported sessions schema %q", version)
	}
	_, err = tx.Exec(`
ALTER TABLE sessions ADD COLUMN tokens TEXT NOT NULL DEFAULT 'null';
ALTER TABLE sessions ADD COLUMN files TEXT NOT NULL DEFAULT 'null';
ALTER TABLE sessions ADD COLUMN structure INTEGER NOT NULL DEFAULT 0;
UPDATE sessions SET print='';
UPDATE nodes SET cursor=0;
-- No row until the first export: startup refreshes must not defeat since.
CREATE TABLE IF NOT EXISTS export_state (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  since INTEGER,
  initial_rev INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS export_log (
  cursor INTEGER PRIMARY KEY AUTOINCREMENT,
  item TEXT NOT NULL
);
-- The baseline survives ack, including sessions excluded by the watermark.
CREATE TABLE IF NOT EXISTS export_scan (
  key TEXT PRIMARY KEY,
  rev INTEGER NOT NULL,
  g INTEGER NOT NULL,
  logged INTEGER NOT NULL,
  session TEXT NOT NULL,
  structured INTEGER NOT NULL
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS export_messages (
  key TEXT NOT NULL,
  g INTEGER NOT NULL,
  seq INTEGER NOT NULL,
  role TEXT NOT NULL,
  ts INTEGER NOT NULL,
  print TEXT NOT NULL,
  structured INTEGER NOT NULL,
  PRIMARY KEY (key, g, seq)
) WITHOUT ROWID;
UPDATE meta SET v='2' WHERE k='schema';`)
	if err != nil {
		return err
	}
	return tx.Commit()
}
