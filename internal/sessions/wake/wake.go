// Package wake reads the session index that Wake keeps
// (https://github.com/iAmCorey/Wake). Wake parses the session files of some
// twenty agents into one SQLite database; this package opens that database
// read-only and takes from it what package sessions needs.
//
// The database is Wake's internal format, not an interface. Everything that
// depends on it is in this package, written against Wake v0.9.2 and v0.10.2
// (crates/wake-core/src/db.rs):
//
//   - sessions holds one row per session. created_at and updated_at are Unix
//     milliseconds. host is empty for sessions of this machine and the name
//     of an SSH host for sessions Wake mirrored from elsewhere; those are
//     left out, they belong to another machine. parent_key is the key of the
//     session a child session hangs under, or empty. spawned is 1 for
//     sessions an agent started itself.
//   - messages holds the text of each message, in the order of id within a
//     session. Wake keeps the rows of an unchanged beginning and replaces
//     the rest, so ids only grow. sidechain_id is NULL on the main thread.
//
// Wake's own side readers (wake-cli, wake-mcp) open the database the same
// way: read-only, with a busy timeout, never touching the journal mode. A
// reader does not block Wake's writes.
package wake

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"

	"github.com/Hebi8/hebi8XC/internal/sessions"
)

// required lists the tables and columns this package reads.
var required = map[string][]string{
	"sessions": {"key", "agent_id", "title", "project_path", "project_name", "git_branch",
		"created_at", "updated_at", "message_count", "model", "archived",
		"file_size", "file_mtime", "parent_key", "host", "spawned", "source", "tokens_used"},
	"messages": {"id", "session_key", "sidechain_id", "seq", "role", "ts", "text"},
}

// SchemaError means the database is there but is not a Wake index this
// package can read.
type SchemaError struct {
	Path    string
	Missing string // "table" or "table.column"
}

func (e *SchemaError) Error() string {
	return fmt.Sprintf("cannot make out the structure of the Wake index at %s: no %s (this reader supports Wake v0.9.2 and v0.10.2)",
		e.Path, e.Missing)
}

// DefaultPath is where Wake keeps its index on this system.
func DefaultPath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	var data string
	switch runtime.GOOS {
	case "windows":
		data = os.Getenv("LOCALAPPDATA")
		if data == "" {
			data = filepath.Join(home, "AppData", "Local")
		}
	case "darwin":
		data = filepath.Join(home, "Library", "Application Support")
	default:
		data = os.Getenv("XDG_DATA_HOME")
		if data == "" {
			data = filepath.Join(home, ".local", "share")
		}
	}
	return filepath.Join(data, "wake", "wake.db"), nil
}

type fileMeta struct {
	exists bool
	size   int64
	mtime  int64
}

type dbFileStamp struct {
	main fileMeta
	wal  fileMeta
}

type sessionCacheKey struct {
	key         string
	agent       string
	title       string
	project     string
	projectPath string
	branch      string
	model       string
	createdAt   int64
	updatedAt   int64
	messages    int64
	parent      string
	spawned     bool
	archived    bool
	mtime       int64
	size        int64
	app         string
	totalValid  bool
	total       int64
	stStamp     string
	stRowID     int64
	ftsFormat   string
	ftsValid    bool
	msgCount    int64
	maxMsgID    int64
	valid       bool
	structured  string
}

type cachedSession struct {
	key     sessionCacheKey
	session sessions.Session
}

type sessionsSnapshot struct {
	db            *sql.DB
	connID        uintptr
	dataVersion   int64
	schemaVersion int64
	fileStamp     dbFileStamp
	structured    string
	ftsFormat     string
	ftsValid      bool
	list          []sessions.Session
}

// Index is a sessions.Source over a Wake database. The database does not
// have to exist yet: it is opened, and its structure checked, when it is
// first needed and again after any failure.
type Index struct {
	path string

	mu         sync.Mutex
	db         *sql.DB
	Log        *slog.Logger
	said       map[string]bool
	snap       *sessionsSnapshot
	sessCache  map[string]cachedSession
	maxStRowID int64

	// Optional test hooks for verifying cache behavior deterministically.
	onFastPathHit func()
	onDetailQuery func(key string)
}

func Open(path string) *Index {
	return &Index{path: path, Log: slog.Default(), said: make(map[string]bool)}
}

func (x *Index) Path() string { return x.path }

// Close releases the database.
func (x *Index) Close() {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.db != nil {
		x.db.Close()
		x.db = nil
	}
	x.snap = nil
	x.sessCache = nil
	x.maxStRowID = 0
}

// open returns the checked database, opening it first if necessary.
func (x *Index) open(ctx context.Context) (*sql.DB, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.db != nil {
		return x.db, nil
	}
	if _, err := os.Stat(x.path); errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("%w: no Wake index at %s", sessions.ErrNoIndex, x.path)
	} else if err != nil {
		return nil, err
	}
	// mode=ro never creates or changes the database. In WAL mode a reader
	// still maps the -shm file, which needs the directory to be writable
	// by this user; that is where Wake keeps it.
	dsn := (&url.URL{Scheme: "file", OmitHost: true, Path: filepath.ToSlash(x.path),
		RawQuery: "mode=ro&_pragma=busy_timeout(3000)"}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	// An idle connection holds no lock, but keep it warm across 60s refresh
	// rounds so PRAGMA data_version stays valid on the same connection.
	db.SetMaxOpenConns(2)
	db.SetConnMaxIdleTime(2 * time.Minute)
	if err := check(ctx, db, x.path); err != nil {
		db.Close()
		return nil, err
	}
	x.db = db
	return db, nil
}

// fail forgets the open database after an error, so the next call checks
// the structure again: Wake may have been updated and have migrated it.
func (x *Index) fail(db *sql.DB) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.db == db {
		x.db.Close()
		x.db = nil
		x.snap = nil
		x.sessCache = nil
		x.maxStRowID = 0
	}
}

func check(ctx context.Context, db *sql.DB, path string) error {
	for table, columns := range required {
		rows, err := db.QueryContext(ctx, "SELECT name FROM pragma_table_info(?)", table)
		if err != nil {
			return fmt.Errorf("reading the Wake index at %s: %w", path, err)
		}
		have := make(map[string]bool)
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				rows.Close()
				return err
			}
			have[name] = true
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return fmt.Errorf("reading the Wake index at %s: %w", path, err)
		}
		if len(have) == 0 {
			return &SchemaError{Path: path, Missing: "table " + table}
		}
		for _, c := range columns {
			if !have[c] {
				return &SchemaError{Path: path, Missing: "column " + table + "." + c}
			}
		}
	}
	return nil
}

func statFile(path string) fileMeta {
	st, err := os.Stat(path)
	if err != nil {
		return fileMeta{}
	}
	return fileMeta{exists: true, size: st.Size(), mtime: st.ModTime().UnixNano()}
}

func statWakeFiles(path string) dbFileStamp {
	return dbFileStamp{
		main: statFile(path),
		wal:  statFile(path + "-wal"),
	}
}

func cloneInt64Ptr(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneTokens(t *sessions.Tokens) *sessions.Tokens {
	if t == nil {
		return nil
	}
	return &sessions.Tokens{
		Input:      cloneInt64Ptr(t.Input),
		Output:     cloneInt64Ptr(t.Output),
		CacheRead:  cloneInt64Ptr(t.CacheRead),
		CacheWrite: cloneInt64Ptr(t.CacheWrite),
		Total:      cloneInt64Ptr(t.Total),
	}
}

func cloneSession(s sessions.Session) sessions.Session {
	s.ToolCalls = cloneInt64Ptr(s.ToolCalls)
	s.ToolErrors = cloneInt64Ptr(s.ToolErrors)
	s.Tokens = cloneTokens(s.Tokens)
	s.Files = slices.Clone(s.Files)
	return s
}

func cloneSessions(src []sessions.Session) []sessions.Session {
	if len(src) == 0 {
		return nil
	}
	dst := make([]sessions.Session, len(src))
	for i, s := range src {
		dst[i] = cloneSession(s)
	}
	return dst
}

func (x *Index) Sessions(ctx context.Context) (result []sessions.Session, err error) {
	db, err := x.open(ctx)
	if err != nil {
		return nil, err
	}
	stampBefore := statWakeFiles(x.path)
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	var connID uintptr
	_ = conn.Raw(func(dc any) error {
		if dc != nil {
			if v := reflect.ValueOf(dc); v.Kind() == reflect.Pointer {
				connID = v.Pointer()
			}
		}
		return nil
	})
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		conn.Close()
		return nil, err
	}
	defer func() {
		tx.Rollback()
		conn.Close()
		if err != nil {
			x.fail(db)
		}
	}()
	var dataVersion, schemaVersion int64
	if err := tx.QueryRowContext(ctx, "PRAGMA data_version").Scan(&dataVersion); err != nil {
		return nil, err
	}
	if err := tx.QueryRowContext(ctx, "PRAGMA schema_version").Scan(&schemaVersion); err != nil {
		return nil, err
	}
	structured, err := x.structure(ctx, tx)
	if err != nil {
		return nil, err
	}
	var ftsFormat sql.NullString
	if structured != "" {
		err = tx.QueryRowContext(ctx, "SELECT value FROM schema_meta WHERE key='fts_format'").Scan(&ftsFormat)
		if errors.Is(err, sql.ErrNoRows) {
			err = nil
		} else if err != nil {
			return nil, err
		}
	}
	stampAfter := statWakeFiles(x.path)

	x.mu.Lock()
	snap := x.snap
	prevCache := x.sessCache
	prevMaxStRowID := x.maxStRowID
	if snap != nil && snap.db == db && connID != 0 && snap.connID == connID &&
		snap.dataVersion == dataVersion && snap.schemaVersion == schemaVersion &&
		snap.structured == structured && snap.ftsValid == ftsFormat.Valid && snap.ftsFormat == ftsFormat.String &&
		stampBefore.main.exists && stampBefore == stampAfter && snap.fileStamp == stampBefore {
		cloned := cloneSessions(snap.list)
		hook := x.onFastPathHit
		x.mu.Unlock()
		if hook != nil {
			hook()
		}
		return cloned, nil
	}
	detailHook := x.onDetailQuery
	x.mu.Unlock()

	type baseRow struct {
		s        sessions.Session
		mtime    int64
		size     int64
		total    sql.NullInt64
		stStamp  string
		stRowID  int64
		msgCnt   int64
		maxMsgID int64
		valid    bool
	}

	var curMaxStRowID int64
	var query string
	var args []any
	if structured == "" {
		query = `SELECT s.key,agent_id,title,project_name,project_path,coalesce(git_branch,''),
 coalesce(model,''),coalesce(created_at,0),coalesce(updated_at,0),coalesce(message_count,0),parent_key,spawned,coalesce(archived,0),
 coalesce(s.file_mtime,0),coalesce(s.file_size,0),coalesce(source,''),s.tokens_used,
 '', 0, 0, 0, 0, NULL
 FROM sessions s WHERE host=''`
	} else {
		stRowIDExpr := "0"
		var ddl string
		if err := tx.QueryRowContext(ctx, "SELECT coalesce(sql,'') FROM sqlite_master WHERE type='table' AND name='structure_sessions'").Scan(&ddl); err != nil {
			return nil, err
		}
		if !strings.Contains(strings.ToUpper(ddl), "WITHOUT ROWID") {
			stRowIDExpr = "coalesce(st.rowid,0)"
			if err := tx.QueryRowContext(ctx, "SELECT coalesce(max(rowid), 0) FROM structure_sessions").Scan(&curMaxStRowID); err != nil {
				return nil, err
			}
		}
		stMatchExpr := "0"
		if ftsFormat.Valid {
			stMatchExpr = "coalesce(st.format=? AND st.file_mtime=s.file_mtime AND st.file_size=s.file_size AND st.fts_format=?, 0)"
			args = []any{structured, ftsFormat.String}
		}
		query = `SELECT s.key,agent_id,title,project_name,project_path,coalesce(git_branch,''),
 coalesce(model,''),coalesce(created_at,0),coalesce(updated_at,0),coalesce(message_count,0),parent_key,spawned,coalesce(archived,0),
 coalesce(s.file_mtime,0),coalesce(s.file_size,0),coalesce(source,''),s.tokens_used,
 coalesce(st.file_mtime,'') || ':' || coalesce(st.file_size,'') || ':' || coalesce(st.fts_format,'') || ':' || coalesce(st.rows,'') || ':' || coalesce(st.format,''),
 ` + stRowIDExpr + `,
 (SELECT count(*) FROM messages m WHERE m.session_key=s.key),
 (SELECT coalesce(max(m.id), 0) FROM messages m WHERE m.session_key=s.key),
 ` + stMatchExpr + `,
 st.rows
 FROM sessions s ` + structureJoin + ` WHERE host=''`
	}

	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	var pending []baseRow
	for rows.Next() {
		var r baseRow
		var stMatch bool
		var stRows sql.NullInt64
		if err := rows.Scan(
			&r.s.Key, &r.s.Agent, &r.s.Title, &r.s.Project, &r.s.ProjectPath, &r.s.Branch,
			&r.s.Model, &r.s.CreatedAt, &r.s.UpdatedAt, &r.s.Messages, &r.s.Parent, &r.s.Spawned, &r.s.Archived,
			&r.mtime, &r.size, &r.s.App, &r.total,
			&r.stStamp, &r.stRowID, &r.msgCnt, &r.maxMsgID, &stMatch, &stRows,
		); err != nil {
			rows.Close()
			return nil, err
		}
		r.valid = structured != "" && stMatch && stRows.Valid && stRows.Int64 == r.msgCnt
		pending = append(pending, r)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	fts := ""
	if structured != "" && ftsFormat.Valid {
		fts = ftsFormat.String
	}
	nextCache := make(map[string]cachedSession, len(pending))
	var out []sessions.Session
	for _, r := range pending {
		ck := sessionCacheKey{
			key:         r.s.Key,
			agent:       r.s.Agent,
			title:       r.s.Title,
			project:     r.s.Project,
			projectPath: r.s.ProjectPath,
			branch:      r.s.Branch,
			model:       r.s.Model,
			createdAt:   r.s.CreatedAt,
			updatedAt:   r.s.UpdatedAt,
			messages:    r.s.Messages,
			parent:      r.s.Parent,
			spawned:     r.s.Spawned,
			archived:    r.s.Archived,
			mtime:       r.mtime,
			size:        r.size,
			app:         r.s.App,
			totalValid:  r.total.Valid,
			total:       r.total.Int64,
			stStamp:     r.stStamp,
			stRowID:     r.stRowID,
			ftsFormat:   fts,
			ftsValid:    ftsFormat.Valid,
			msgCount:    r.msgCnt,
			maxMsgID:    r.maxMsgID,
			valid:       r.valid,
			structured:  structured,
		}
		canReuse := !r.valid || (r.stRowID > 0 && prevMaxStRowID > 0 && r.stRowID < min(prevMaxStRowID, curMaxStRowID))
		if prev, ok := prevCache[r.s.Key]; ok && canReuse && prev.key == ck {
			nextCache[r.s.Key] = prev
			out = append(out, cloneSession(prev.session))
			continue
		}
		s := r.s
		s.Reader = "wake"
		s.Stamp = fmt.Sprintf("%d:%d:%s:%s:%t:%s", r.mtime, r.size, r.stStamp, fts, r.valid, structured)
		if r.valid {
			if detailHook != nil {
				detailHook(s.Key)
			}
			s.Structure = 1
			if structured == "2" {
				s.Structure = 2
			}
			var calls, errs int64
			if err := tx.QueryRowContext(ctx, `SELECT count(*), coalesce(sum(is_error),0) FROM tool_calls WHERE session_key=?`, s.Key).Scan(&calls, &errs); err != nil {
				return nil, err
			}
			s.ToolCalls = &calls
			s.ToolErrors = &errs
			if structured == "2" {
				var input, output, cacheRead, cacheWrite sql.NullInt64
				if err := tx.QueryRowContext(ctx, `SELECT sum(e.input_tokens),sum(e.output_tokens),sum(e.cache_read_tokens),sum(e.cache_write_tokens)
 FROM message_extras e JOIN messages m ON m.session_key=e.session_key AND m.seq=e.seq
 WHERE e.session_key=?`, s.Key).Scan(&input, &output, &cacheRead, &cacheWrite); err != nil {
					return nil, err
				}
				s.Tokens = tokens(input, output, cacheRead, cacheWrite)
				if err := sessionFiles(ctx, tx, &s); err != nil {
					return nil, err
				}
			}
		} else if structured != "" {
			x.note(s.Key, "Wake session structure is stale; showing text only")
		}
		if s.Tokens == nil && r.total.Valid {
			total := r.total.Int64
			s.Tokens = &sessions.Tokens{Total: &total}
		}
		nextCache[s.Key] = cachedSession{key: ck, session: cloneSession(s)}
		out = append(out, s)
	}

	x.mu.Lock()
	if x.db == db {
		x.sessCache = nextCache
		x.maxStRowID = curMaxStRowID
		if stampBefore.main.exists && stampBefore == stampAfter && connID != 0 {
			x.snap = &sessionsSnapshot{
				db:            db,
				connID:        connID,
				dataVersion:   dataVersion,
				schemaVersion: schemaVersion,
				fileStamp:     stampBefore,
				structured:    structured,
				ftsFormat:     ftsFormat.String,
				ftsValid:      ftsFormat.Valid,
				list:          cloneSessions(out),
			}
		} else {
			x.snap = nil
		}
	}
	x.mu.Unlock()
	return out, nil
}

func (x *Index) Messages(ctx context.Context, key string, after int64, limit, budget int) (result []sessions.Message, more bool, err error) {
	db, err := x.open(ctx)
	if err != nil {
		return nil, false, err
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, false, err
	}
	defer func() {
		tx.Rollback()
		if err != nil && !errors.Is(err, sessions.ErrNotFound) {
			x.fail(db)
		}
	}()
	return x.messages(ctx, tx, key, after, limit, budget, false)
}

// AroundStart locates the first message ID and starting cursor for --around
// using Wake's covering (session_key, id) index inside one read-only snapshot.
func (x *Index) AroundStart(ctx context.Context, key string, id int64, before int) (firstID, startAfter int64, ok bool, err error) {
	db, err := x.open(ctx)
	if err != nil {
		return 0, 0, false, err
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return 0, 0, false, err
	}
	defer func() {
		tx.Rollback()
		if err != nil && !errors.Is(err, sessions.ErrNotFound) {
			x.fail(db)
		}
	}()

	var exists int
	if err := tx.QueryRowContext(ctx, `SELECT 1 FROM sessions WHERE key = ? AND host = ''`, key).Scan(&exists); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, 0, false, sessions.ErrNotFound
		}
		return 0, 0, false, err
	}

	err = tx.QueryRowContext(ctx, `
		SELECT id FROM messages
		WHERE session_key = ?
		ORDER BY id ASC
		LIMIT 1`, key).Scan(&firstID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, false, nil
	}
	if err != nil {
		return 0, 0, false, err
	}
	if id <= firstID {
		return firstID, 0, true, nil
	}
	var maxID int64
	if err := tx.QueryRowContext(ctx, `
		SELECT id FROM messages
		WHERE session_key = ?
		ORDER BY id DESC
		LIMIT 1`, key).Scan(&maxID); err != nil {
		return 0, 0, false, err
	}
	offset := max(before, 0)
	if id > maxID && offset == 0 {
		offset = 1
	}
	err = tx.QueryRowContext(ctx, `
		SELECT id FROM messages
		WHERE session_key = ? AND id < ?
		ORDER BY id DESC
		LIMIT 1 OFFSET ?`, key, id, offset).Scan(&startAfter)
	if errors.Is(err, sql.ErrNoRows) {
		return firstID, 0, true, nil
	}
	if err != nil {
		return 0, 0, false, err
	}
	return firstID, startAfter, true, nil
}

func (x *Index) messages(ctx context.Context, tx *sql.Tx, key string, after int64, limit, budget int, indexedText bool) ([]sessions.Message, bool, error) {
	structured, err := x.structure(ctx, tx)
	if err != nil {
		return nil, false, err
	}
	var valid bool
	if structured != "" {
		err = tx.QueryRowContext(ctx, "SELECT "+validStructure+" FROM sessions s "+structureJoin+" WHERE s.key=? AND s.host=''", key).Scan(&valid)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, sessions.ErrNotFound
		}
		if err != nil {
			return nil, false, err
		}
		if !valid {
			x.note(key, "Wake session structure is stale; showing text only")
		}
	} else {
		var exists int
		err = tx.QueryRowContext(ctx, "SELECT 1 FROM sessions WHERE key=? AND host=''", key).Scan(&exists)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, false, sessions.ErrNotFound
		}
		if err != nil {
			return nil, false, err
		}
	}
	text, extra, join := "m.text", "0, '', '', ''", ""
	if valid {
		if !indexedText {
			text = "coalesce(e.full_text,m.text)"
		}
		extra = "0, coalesce(e.kind,'text'),coalesce(e.thinking,''),coalesce(e.model,'')"
		join = " LEFT JOIN message_extras e ON e.session_key=m.session_key AND e.seq=m.seq"
	}
	extra += ",NULL,NULL,NULL,NULL"
	if valid && structured == "2" {
		extra = "0,coalesce(e.kind,'text'),coalesce(e.thinking,''),coalesce(e.model,''),e.input_tokens,e.output_tokens,e.cache_read_tokens,e.cache_write_tokens"
	}
	rows, err := tx.QueryContext(ctx, `SELECT m.id,m.seq,coalesce(m.sidechain_id,''),coalesce(m.role,''),coalesce(m.ts,0),`+text+","+extra+`
 FROM messages m JOIN sessions s ON s.key=m.session_key `+join+` WHERE m.session_key=? AND s.host='' AND m.id>? ORDER BY m.id LIMIT ?`, key, after, limit+1)
	if err != nil {
		return nil, false, err
	}
	var rawMsgs []sessions.Message
	hasMoreRows := false
	baseSize := 0
	for rows.Next() {
		var m sessions.Message
		var input, output, cacheRead, cacheWrite sql.NullInt64
		if err := rows.Scan(&m.ID, &m.Seq, &m.Sidechain, &m.Role, &m.Time, &m.Text, &m.Truncated, &m.Kind, &m.Thinking, &m.Model, &input, &output, &cacheRead, &cacheWrite); err != nil {
			rows.Close()
			return nil, false, err
		}
		m.Usage = usage(input, output, cacheRead, cacheWrite)
		if len(rawMsgs) == limit {
			hasMoreRows = true
			break
		}
		if valid {
			m.Structure = 1
			if structured == "2" {
				m.Structure = 2
			}
		}
		// Base message fields alone are a lower bound on the final size with calls:
		// once they already exceed budget after at least one message, no later row can fit.
		baseSize += sessions.MessageSize(m)
		if baseSize > budget && len(rawMsgs) > 0 {
			hasMoreRows = true
			break
		}
		rawMsgs = append(rawMsgs, m)
	}
	re := rows.Err()
	rows.Close()
	if re != nil {
		return nil, false, re
	}
	if len(rawMsgs) == 0 {
		return nil, false, nil
	}

	if !valid {
		return slices.Clip(rawMsgs), hasMoreRows, nil
	}

	// Load tool calls and files in progressive batches (8 -> 16 -> 32 -> 64)
	// and stop as soon as the byte budget fills so heavy-tool sessions do not
	// materialize megabytes of tool outputs beyond the returned page.
	agent, _, _ := strings.Cut(key, ":")
	batchSize := 8
	out := make([]sessions.Message, 0, min(len(rawMsgs), batchSize))
	size := 0
	for start := 0; start < len(rawMsgs); {
		end := min(start+batchSize, len(rawMsgs))
		batch := rawMsgs[start:end]

		seqPos := make(map[int64][]int, len(batch))
		minSeq, maxSeq := batch[0].Seq, batch[0].Seq
		for i, m := range batch {
			seqPos[m.Seq] = append(seqPos[m.Seq], i)
			if m.Seq < minSeq {
				minSeq = m.Seq
			}
			if m.Seq > maxSeq {
				maxSeq = m.Seq
			}
		}
		type callRef struct {
			msgIdx  int
			callIdx int
		}
		var callRefs map[[2]int64][]callRef
		if structured == "2" {
			callRefs = make(map[[2]int64][]callRef)
		}
		calls, err := tx.QueryContext(ctx, `SELECT seq,idx,call_id,name,coalesce(input,''),coalesce(output,''),is_error,coalesce(child_id,'') FROM tool_calls WHERE session_key=? AND seq>=? AND seq<=? ORDER BY seq,idx`, key, minSeq, maxSeq)
		if err != nil {
			return nil, false, err
		}
		for calls.Next() {
			var seq, idx int64
			var c sessions.Call
			if err := calls.Scan(&seq, &idx, &c.Call, &c.Tool, &c.Input, &c.Output, &c.Error, &c.Agent); err != nil {
				calls.Close()
				return nil, false, err
			}
			positions, ok := seqPos[seq]
			if !ok {
				continue
			}
			if c.Agent != "" {
				c.Agent = agent + ":" + c.Agent
			}
			for _, msgIdx := range positions {
				callIdx := len(batch[msgIdx].Calls)
				batch[msgIdx].Calls = append(batch[msgIdx].Calls, c)
				if callRefs != nil {
					k := [2]int64{seq, idx}
					callRefs[k] = append(callRefs[k], callRef{msgIdx: msgIdx, callIdx: callIdx})
				}
			}
		}
		ce := calls.Err()
		calls.Close()
		if ce != nil {
			return nil, false, ce
		}
		if len(callRefs) > 0 {
			frows, err := tx.QueryContext(ctx, `SELECT seq,idx,path,op FROM tool_files WHERE session_key=? AND seq>=? AND seq<=? ORDER BY seq,idx,path,op`, key, minSeq, maxSeq)
			if err != nil {
				return nil, false, err
			}
			for frows.Next() {
				var seq, idx int64
				var f sessions.File
				if err := frows.Scan(&seq, &idx, &f.Path, &f.Op); err != nil {
					frows.Close()
					return nil, false, err
				}
				for _, ref := range callRefs[[2]int64{seq, idx}] {
					batch[ref.msgIdx].Calls[ref.callIdx].Files = append(batch[ref.msgIdx].Calls[ref.callIdx].Files, f)
				}
			}
			fe := frows.Err()
			frows.Close()
			if fe != nil {
				return nil, false, fe
			}
		}
		for _, m := range batch {
			size += sessions.MessageSize(m)
			if size > budget && len(out) > 0 {
				return slices.Clip(out), true, nil
			}
			out = append(out, m)
		}
		start = end
		if batchSize < 64 {
			batchSize *= 2
		}
	}
	return slices.Clip(out), hasMoreRows, nil
}

// CLI runs wake-cli to keep the index current while Wake itself is closed.
type CLI struct {
	Bin string // path of wake-cli
	DB  string // the index it works on

	// How long "wake-cli index" and "wake-cli refresh" may take; the zero
	// values mean ten minutes and two. Building an index of some thousand
	// sessions took well under a minute.
	IndexTimeout, RefreshTimeout time.Duration
}

// FindCLI returns the path of wake-cli: the one named, or the one on PATH.
// ok is false if there is none.
func FindCLI(named string) (path string, ok bool) {
	if named != "" {
		return named, true
	}
	path, err := exec.LookPath("wake-cli")
	return path, err == nil
}

// Refresh brings the index up to date: "wake-cli index" if there is none
// yet, "wake-cli refresh" otherwise. Both leave the index alone and still
// succeed while Wake is running, because then Wake keeps it current. The
// returned text is what wake-cli said. A wake-cli that does not finish in
// time is stopped, and that is an error like any other.
func (c CLI) Refresh(ctx context.Context) (string, error) {
	command, limit := "refresh", cmp.Or(c.RefreshTimeout, 2*time.Minute)
	if _, err := os.Stat(c.DB); errors.Is(err, fs.ErrNotExist) {
		command, limit = "index", cmp.Or(c.IndexTimeout, 10*time.Minute)
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	cmd := exec.CommandContext(ctx, c.Bin, "--db", c.DB, command)
	cmd.WaitDelay = 5 * time.Second
	out, err := cmd.CombinedOutput()
	said := strings.TrimSpace(string(out))
	if ctx.Err() != nil {
		return said, fmt.Errorf("wake-cli %s did not finish within %v and was stopped", command, limit)
	}
	if err != nil {
		return said, fmt.Errorf("wake-cli %s: %w: %s", command, err, said)
	}
	return said, nil
}
