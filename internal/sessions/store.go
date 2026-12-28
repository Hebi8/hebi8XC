package sessions

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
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
