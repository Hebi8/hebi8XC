// Package antigravity reads Antigravity ACP and CLI conversation databases, read-only.
// Field numbers were checked against the descriptors and history replay in
// agy_acp_server.par v1.0.0 (92521fc3cbd964bd) and live Antigravity CLI blobs:
// gemini_coder.Step and exa.cortex_pb.CortexStep{UserInput,PlannerResponse,Metadata}.
// No upstream implementation or generated descriptors are copied into this package.
package antigravity

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"unicode"

	"github.com/Hebi8/hebi8XC/internal/sessions"
	_ "modernc.org/sqlite"
)

const (
	Agent    = "antigravity-acp"
	CLIAgent = "antigravity"
)

type Index struct {
	dir        string
	agent      string
	reader     string
	skipID     func(string) bool
	mu         sync.Mutex
	cache      map[string]sessions.Session
	listed     bool
	unreadable map[string]bool

	tMu              sync.Mutex
	tCache           []transcriptCacheEntry
	transcriptParses atomic.Int64 // count of full transcript parses, for tests
}

func Open(dir string) *Index { return &Index{dir: dir, agent: Agent, reader: "acp"} }

func OpenCLI(dir string, skipID func(id string) bool) *Index {
	return &Index{dir: dir, agent: CLIAgent, reader: "acp", skipID: skipID}
}

func (x *Index) agentName() string {
	if x.agent != "" {
		return x.agent
	}
	return Agent
}

func (x *Index) readerName() string {
	if x.reader != "" {
		return x.reader
	}
	return "acp"
}

func DefaultPath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".gemini", "antigravity-acp", "conversations"), nil
}

func DefaultCLIPath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".gemini", "antigravity-cli", "conversations"), nil
}

func open(ctx context.Context, path string) (*sql.DB, *sql.Tx, error) {
	dsn := (&url.URL{Scheme: "file", OmitHost: true, Path: filepath.ToSlash(path), RawQuery: "mode=ro&_pragma=busy_timeout(3000)"}).String()
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, nil, err
	}
	db.SetMaxOpenConns(1)
	// A single read transaction keeps all blob slices in the same snapshot.
	// Do not use immutable=1: committed rows can still be in a live WAL.
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		db.Close()
		return nil, nil, err
	}
	return db, tx, nil
}

// blob reads slices rather than materializing a whole step. The small cache
// covers nearby protobuf headers; a large skipped field costs no allocation.
// table and column are constants at call sites, never session keys.
func blob(ctx context.Context, tx *sql.Tx, table, column string, id any, size int64) proto {
	var cached []byte
	var start int64 = -1
	query := "SELECT substr(" + column + ", ?, ?) FROM " + table + " WHERE "
	if table == "trajectory_metadata_blob" {
		query += "id = ?"
	} else {
		query += "idx = ?"
	}
	return proto{size: size, read: func(offset, n int64) ([]byte, error) {
		if offset >= start && start >= 0 && offset+n <= start+int64(len(cached)) {
			return cached[offset-start : offset-start+n], nil
		}
		length := min(size-offset, max(n, 4096))
		var b []byte
		if err := tx.QueryRowContext(ctx, query, offset+1, length, id).Scan(&b); err != nil {
			return nil, err
		}
		if int64(len(b)) != length {
			return nil, errProto
		}
		cached, start = b, offset
		return b[:n], nil
	}}
}

// messageText follows ACP's historical replay: user_response (19.2), or
// modified_response (20.8) in preference to response (20.1). Thinking, tool
// calls and attachments are intentionally not presented as user/agent text.
func messageText(payload proto, typ int) (proto, string, error) {
	number, role := uint64(19), "user"
	if typ == 15 {
		number, role = 20, "assistant"
	}
	body, err := payload.child(number)
	if err != nil {
		return proto{}, role, err
	}
	if typ == 14 {
		text, err := body.child(2)
		return text, role, err
	}
	text, err := body.child(8)
	if err == nil && text.size == 0 {
		text, err = body.child(1)
	}
	return text, role, err
}

func (x *Index) Sessions(ctx context.Context) ([]sessions.Session, error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	agent := x.agentName()
	files, err := os.ReadDir(x.dir)
	if errors.Is(err, os.ErrNotExist) {
		x.listed = false
		x.unreadable = nil
		if agent == CLIAgent {
			return nil, fmt.Errorf("%w: no Antigravity CLI directory", sessions.ErrNoIndex)
		}
		return nil, fmt.Errorf("%w: no Antigravity ACP directory", sessions.ErrNoIndex)
	}
	if err != nil {
		x.listed = false
		x.unreadable = nil
		return nil, err
	}
	var out []sessions.Session
	next := make(map[string]sessions.Session)
	var unreadable map[string]bool
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if file.IsDir() || !strings.HasSuffix(file.Name(), ".db") {
			continue
		}
		name := file.Name()
		id := strings.TrimSuffix(name, ".db")
		if x.skipID != nil && x.skipID(id) {
			continue
		}
		path := filepath.Join(x.dir, name)
		s, cached := x.cache[name]
		stamp, err := fileStamp(path)
		if err == nil && (!cached || s.Stamp != stamp) {
			var fresh sessions.Session
			fresh, err = x.session(ctx, name)
			if err == nil {
				fresh.Stamp = stamp
				s = fresh
			}
		}
		// Retain the last successful read until the file leaves the directory.
		// Keep its old stamp so a failed read is retried on the next round.
		if err == nil || cached {
			next[name] = s
			out = append(out, s)
		} else if _, stErr := os.Stat(path); !errors.Is(stErr, os.ErrNotExist) {
			if unreadable == nil {
				unreadable = make(map[string]bool)
			}
			unreadable[agent+":"+id] = true
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	x.cache = next
	x.unreadable = unreadable
	x.listed = true
	return out, nil
}

// CoversKey reports whether the latest Sessions call authoritatively observed
// key's on-disk file (either read it cleanly or saw that it no longer exists).
// A .db file that remains on disk but failed to open or parse without a cached
// copy is excluded so previously published rows are not marked deleted.
func (x *Index) CoversKey(key string) bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	id, ok := strings.CutPrefix(key, x.agentName()+":")
	if !ok || !x.listed {
		return false
	}
	if x.skipID != nil && x.skipID(id) {
		return false
	}
	return !x.unreadable[key]
}

func fileStamp(path string) (string, error) {
	var stamp string
	// Include WAL changes and both transcript candidates. Keep transcriptFullPath
	// last (index 4) so existing ACP sessions without transcript_full.jsonl keep
	// identical stamps and avoid spurious revision bumps on upgrade.
	for i, file := range []string{path, path + "-wal", transcriptPath(path), strings.TrimSuffix(path, ".db") + ".meta", transcriptFullPath(path)} {
		st, err := os.Stat(file)
		if i > 0 && errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return "", err
		}
		stamp += fmt.Sprintf("%d:%d:%d;", i, st.Size(), st.ModTime().UnixNano())
	}
	return stamp, nil
}

// Read in bounded chunks, collapsing whitespace before counting characters.
func title(text proto) (string, error) {
	var out []rune
	space := false
	for text.size > 0 {
		part, _, err := text.text(256)
		if err != nil {
			return "", err
		}
		for _, r := range part {
			if unicode.IsSpace(r) {
				space = len(out) > 0
				continue
			}
			if space {
				out = append(out, ' ')
				space = false
			}
			out = append(out, r)
			if len(out) >= 80 {
				return string(out[:80]), nil
			}
		}
		text.offset += int64(len(part))
		text.size -= int64(len(part))
	}
	return string(out), nil
}

func isASCIIAlpha(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z')
}

func isRootPath(p string) bool {
	if p == "" || p == "/" || p == `\` {
		return true
	}
	if len(p) == 2 && isASCIIAlpha(p[0]) && p[1] == ':' {
		return true
	}
	if len(p) == 3 && isASCIIAlpha(p[0]) && p[1] == ':' && (p[2] == '/' || p[2] == '\\') {
		return true
	}
	return false
}

func decodeFileURI(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	var p string
	if strings.Contains(raw, "://") {
		u, err := url.Parse(raw)
		if err != nil || !strings.EqualFold(u.Scheme, "file") {
			return ""
		}
		p = u.Path
		if u.Host != "" && !strings.EqualFold(u.Host, "localhost") {
			p = "//" + u.Host + p
		} else if len(p) >= 3 && p[0] == '/' && isASCIIAlpha(p[1]) && p[2] == ':' && (len(p) == 3 || p[3] == '/') {
			p = p[1:]
		}
	} else if strings.HasPrefix(raw, "/") || (len(raw) >= 3 && isASCIIAlpha(raw[0]) && raw[1] == ':' && (raw[2] == '/' || raw[2] == '\\')) {
		p = strings.ReplaceAll(raw, `\`, "/")
	} else {
		return ""
	}
	for len(p) > 1 && strings.HasSuffix(p, "/") {
		if len(p) == 3 && isASCIIAlpha(p[0]) && p[1] == ':' {
			break
		}
		p = p[:len(p)-1]
	}
	if p == "" {
		return ""
	}
	return filepath.FromSlash(p)
}

func readWorkspaceMeta(meta proto) (path, branch string, err error) {
	var gitPath, gitBranch, firstWSPath, firstField7 string
	if err := meta.each(1, func(f field) (bool, error) {
		if f.wire != 2 {
			return false, errProto
		}
		ws := f.data
		rawWS, err := ws.child(1)
		if err != nil {
			return false, err
		}
		var wsStr string
		if rawWS.size > 0 {
			wsStr, _, err = rawWS.text(4096)
			if err != nil {
				return false, err
			}
		}
		rawGit, err := ws.child(2)
		if err != nil {
			return false, err
		}
		var gitStr string
		if rawGit.size > 0 {
			gitStr, _, err = rawGit.text(4096)
			if err != nil {
				return false, err
			}
		}
		wsDecoded := decodeFileURI(wsStr)
		gitDecoded := decodeFileURI(gitStr)
		if gitPath == "" && !isRootPath(gitDecoded) {
			gitPath = gitDecoded
			// Field 1.4 holds the branch name (verified against live Antigravity CLI blobs).
			rawBranch, err := ws.child(4)
			if err != nil {
				return false, err
			}
			if rawBranch.size > 0 {
				b, _, err := rawBranch.text(256)
				if err != nil {
					return false, err
				}
				b = strings.TrimSpace(b)
				if b != "" && b != "HEAD" {
					gitBranch = b
				}
			}
		}
		if firstWSPath == "" && !isRootPath(wsDecoded) {
			firstWSPath = wsDecoded
		}
		return false, nil
	}); err != nil {
		return "", "", err
	}
	if gitPath != "" {
		return gitPath, gitBranch, nil
	}
	if firstWSPath != "" {
		return firstWSPath, "", nil
	}
	if err := meta.each(7, func(f field) (bool, error) {
		if f.wire != 2 {
			return false, errProto
		}
		if firstField7 != "" || f.data.size == 0 {
			return false, nil
		}
		raw, _, err := f.data.text(4096)
		if err != nil {
			return false, err
		}
		if p := decodeFileURI(raw); !isRootPath(p) {
			firstField7 = p
		}
		return false, nil
	}); err != nil {
		return "", "", err
	}
	return firstField7, "", nil
}

func readTrajectoryMeta(ctx context.Context, tx *sql.Tx) (createdAt int64, wsPath, branch string, err error) {
	var size int64
	err = tx.QueryRowContext(ctx, "SELECT length(data) FROM trajectory_metadata_blob WHERE id = 'main'").Scan(&size)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, "", "", nil
	}
	if err != nil || size == 0 {
		return 0, "", "", err
	}
	meta := blob(ctx, tx, "trajectory_metadata_blob", "data", "main", size)
	createdAt, err = meta.timestamp(2)
	if err != nil {
		return 0, "", "", err
	}
	wsPath, branch, err = readWorkspaceMeta(meta)
	return createdAt, wsPath, branch, err
}

func resolveCWD(ctx context.Context, tx *sql.Tx, path string) string {
	if cwd := projectPath(path); cwd != "" {
		return cwd
	}
	_, wsPath, _, err := readTrajectoryMeta(ctx, tx)
	if err != nil {
		return ""
	}
	return wsPath
}

func (x *Index) session(ctx context.Context, name string) (sessions.Session, error) {
	path := filepath.Join(x.dir, name)
	agent := x.agentName()
	s := sessions.Session{Key: agent + ":" + strings.TrimSuffix(name, ".db"), Agent: agent, Reader: x.readerName()}
	db, tx, err := open(ctx, path)
	if err != nil {
		return s, err
	}
	defer db.Close()
	defer tx.Rollback()
	metaCreated, metaPath, metaBranch, err := readTrajectoryMeta(ctx, tx)
	if err != nil {
		return s, err
	}
	s.CreatedAt = metaCreated
	s.ProjectPath = projectPath(path)
	if s.ProjectPath == "" {
		s.ProjectPath = metaPath
	}
	if s.ProjectPath != "" {
		s.Project = filepath.Base(s.ProjectPath)
	}
	s.Branch = metaBranch
	structure, tState := x.transcript(path, s.ProjectPath)
	rows, err := tx.QueryContext(ctx, "SELECT idx, step_type, coalesce(length(metadata),0), coalesce(length(step_payload),0) FROM steps ORDER BY idx")
	if err != nil {
		return s, err
	}
	defer rows.Close()
	var calls, errs int64
	titled := false
	for rows.Next() {
		var idx, ms, ps int64
		var typ int
		if err := rows.Scan(&idx, &typ, &ms, &ps); err != nil {
			return s, err
		}
		metadata := blob(ctx, tx, "steps", "metadata", idx, ms)
		created, err := metadata.timestamp(1)
		if err != nil {
			return s, err
		}
		completed, err := metadata.timestamp(8)
		if err != nil {
			return s, err
		}
		if created > 0 && (s.CreatedAt == 0 || created < s.CreatedAt) {
			s.CreatedAt = created
		}
		s.UpdatedAt = max(s.UpdatedAt, created, completed)
		model, err := metadata.child(24) // ModelInfo.model_name = 8; enum ids are not names.
		if err != nil {
			return s, err
		}
		model, err = model.child(8)
		if err != nil {
			return s, err
		}
		if model.size > 0 {
			s.Model, _, err = model.text(4096)
			if err != nil {
				return s, err
			}
		}
		if typ == 14 || typ == 15 {
			s.AddTokens(structure[idx].tokens)
			for _, c := range structure[idx].Calls {
				s.AddFiles(c.Files, !c.Error)
				calls++
				if c.Error {
					errs++
				}
			}
			text, _, err := messageText(blob(ctx, tx, "steps", "step_payload", idx, ps), typ)
			if err != nil {
				return s, err
			}
			if text.size > 0 || len(structure[idx].Calls) > 0 {
				s.Messages++
				if typ == 14 && !titled {
					s.Title, err = title(text)
					if err != nil {
						return s, err
					}
					titled = true
				}
			}
		}
	}
	if err := rows.Err(); err != nil {
		return s, err
	}
	hasTranscript := tState == transcriptValid || (tState == transcriptEmpty && s.Messages == 0)
	if hasTranscript {
		s.Structure = 2
		s.ToolCalls = &calls
		s.ToolErrors = &errs
	}
	if s.CreatedAt == 0 && s.UpdatedAt == 0 {
		info, err := os.Stat(path)
		if err != nil {
			return s, err
		}
		s.CreatedAt = info.ModTime().UnixMilli()
		s.UpdatedAt = s.CreatedAt
	}
	s.UpdatedAt = max(s.UpdatedAt, s.CreatedAt)

	return s, nil
}

func projectPath(path string) string {
	var meta struct {
		CWD string `json:"cwd"`
	}
	if b, err := os.ReadFile(strings.TrimSuffix(path, ".db") + ".meta"); err == nil && json.Unmarshal(b, &meta) == nil {
		return meta.CWD
	}
	return ""
}

func (x *Index) Messages(ctx context.Context, key string, after int64, limit, budget int) ([]sessions.Message, bool, error) {
	id, ok := strings.CutPrefix(key, x.agentName()+":")
	// Keys come from peers as well as our feed: never allow a path as an id.
	if !ok || id == "" || strings.ContainsAny(id, "/\\:") || id == "." || id == ".." {
		return nil, false, sessions.ErrNotFound
	}
	if x.skipID != nil && x.skipID(id) {
		return nil, false, sessions.ErrNotFound
	}
	path := filepath.Join(x.dir, id+".db")
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return nil, false, sessions.ErrNotFound
	}
	db, tx, err := open(ctx, path)
	if err != nil {
		return nil, false, err
	}
	defer db.Close()
	defer tx.Rollback()
	structure, tState := x.transcript(path, resolveCWD(ctx, tx, path))
	hasTranscript := tState == transcriptValid
	limit = max(1, min(limit, sessions.MaxPage))
	budget = min(budget, sessions.PageBudget)
	rows, err := tx.QueryContext(ctx, `SELECT idx,step_type,coalesce(length(metadata),0),coalesce(length(step_payload),0)
 FROM steps WHERE idx >= ? AND step_type IN (14,15) ORDER BY idx`, max(after, 0))
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var out []sessions.Message
	size := 0
	for rows.Next() {
		var idx, ms, ps int64
		var typ int
		if err := rows.Scan(&idx, &typ, &ms, &ps); err != nil {
			return nil, false, err
		}
		text, role, err := messageText(blob(ctx, tx, "steps", "step_payload", idx, ps), typ)
		if err != nil {
			return nil, false, err
		}
		if text.size == 0 && len(structure[idx].Calls) == 0 {
			continue
		}
		if len(out) == limit {
			return out, true, nil
		}
		m := cloneMessage(structure[idx].Message)
		m.ID, m.Seq, m.Role = idx+1, idx, role
		if hasTranscript {
			m.Structure = 2
			m.Kind = "text"
			model, err := blob(ctx, tx, "steps", "metadata", idx, ms).child(24)
			if err != nil {
				return nil, false, err
			}
			model, err = model.child(8)
			if err != nil {
				return nil, false, err
			}
			m.Model, _, err = model.text(4096)
			if err != nil {
				return nil, false, err
			}
		}
		m.Time, err = blob(ctx, tx, "steps", "metadata", idx, ms).timestamp(1)
		if err != nil {
			return nil, false, err
		}
		m.Text, m.Truncated, err = text.text(int(text.size))
		if err != nil {
			return nil, false, err
		}
		size += sessions.MessageSize(m)
		if size > budget && len(out) > 0 {
			return out, true, nil
		}
		out = append(out, m)
	}
	return out, false, rows.Err()
}

// AroundStart locates the first message ID and starting cursor for --around by
// reusing the parsed transcript cache and performing bounded forward/reverse
// scans over steps without materializing intermediate messages.
func (x *Index) AroundStart(ctx context.Context, key string, id int64, before int) (firstID, startAfter int64, ok bool, err error) {
	sid, validKey := strings.CutPrefix(key, x.agentName()+":")
	if !validKey || sid == "" || strings.ContainsAny(sid, "/\\:") || sid == "." || sid == ".." {
		return 0, 0, false, sessions.ErrNotFound
	}
	if x.skipID != nil && x.skipID(sid) {
		return 0, 0, false, sessions.ErrNotFound
	}
	path := filepath.Join(x.dir, sid+".db")
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return 0, 0, false, sessions.ErrNotFound
	}
	db, tx, err := open(ctx, path)
	if err != nil {
		return 0, 0, false, err
	}
	defer db.Close()
	defer tx.Rollback()

	structure, _ := x.transcript(path, resolveCWD(ctx, tx, path))
	stepIsMessage := func(idx int64, typ int, ps int64) (bool, error) {
		if len(structure[idx].Calls) > 0 {
			return true, nil
		}
		text, _, err := messageText(blob(ctx, tx, "steps", "step_payload", idx, ps), typ)
		if err != nil {
			return false, err
		}
		return text.size > 0, nil
	}

	// Find firstID (first non-empty user/assistant step).
	firstRows, err := tx.QueryContext(ctx, `SELECT idx, step_type, coalesce(length(step_payload),0) FROM steps WHERE step_type IN (14,15) ORDER BY idx ASC`)
	if err != nil {
		return 0, 0, false, err
	}
	for firstRows.Next() {
		var idx, ps int64
		var typ int
		if err := firstRows.Scan(&idx, &typ, &ps); err != nil {
			firstRows.Close()
			return 0, 0, false, err
		}
		isMsg, err := stepIsMessage(idx, typ, ps)
		if err != nil {
			firstRows.Close()
			return 0, 0, false, err
		}
		if isMsg {
			firstID = idx + 1
			break
		}
	}
	fe := firstRows.Err()
	firstRows.Close()
	if fe != nil {
		return 0, 0, false, fe
	}
	if firstID == 0 {
		return 0, 0, false, nil
	}
	if id <= firstID {
		return firstID, 0, true, nil
	}

	offset := max(before, 0)
	if offset == 0 {
		// When before == 0 and id is past the last message, back up by 1 so at
		// least the tail message is reachable.
		hasAtOrAfter := false
		afterRows, err := tx.QueryContext(ctx, `SELECT idx, step_type, coalesce(length(step_payload),0) FROM steps WHERE step_type IN (14,15) AND idx >= ? ORDER BY idx ASC`, id-1)
		if err != nil {
			return 0, 0, false, err
		}
		for afterRows.Next() {
			var idx, ps int64
			var typ int
			if err := afterRows.Scan(&idx, &typ, &ps); err != nil {
				afterRows.Close()
				return 0, 0, false, err
			}
			isMsg, err := stepIsMessage(idx, typ, ps)
			if err != nil {
				afterRows.Close()
				return 0, 0, false, err
			}
			if isMsg {
				hasAtOrAfter = true
				break
			}
		}
		ae := afterRows.Err()
		afterRows.Close()
		if ae != nil {
			return 0, 0, false, ae
		}
		if !hasAtOrAfter {
			offset = 1
		}
	}

	prevRows, err := tx.QueryContext(ctx, `SELECT idx, step_type, coalesce(length(step_payload),0) FROM steps WHERE step_type IN (14,15) AND idx < ? ORDER BY idx DESC`, id-1)
	if err != nil {
		return 0, 0, false, err
	}
	seen := 0
	for prevRows.Next() {
		var idx, ps int64
		var typ int
		if err := prevRows.Scan(&idx, &typ, &ps); err != nil {
			prevRows.Close()
			return 0, 0, false, err
		}
		isMsg, err := stepIsMessage(idx, typ, ps)
		if err != nil {
			prevRows.Close()
			return 0, 0, false, err
		}
		if !isMsg {
			continue
		}
		if seen == offset {
			startAfter = idx + 1
			break
		}
		seen++
	}
	pe := prevRows.Err()
	prevRows.Close()
	if pe != nil {
		return 0, 0, false, pe
	}
	return firstID, startAfter, true, nil
}
