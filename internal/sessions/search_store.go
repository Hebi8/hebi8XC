package sessions

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"
	"time"
)

type copySearchOpts struct {
	archive      bool
	goneOnly     bool
	archivedSelf bool
}

func (s *Store) SearchCopies(ctx context.Context, node string, q SearchQuery) (LocalSearchResult, bool, error) {
	out, _, held, err := s.searchCopies(ctx, node, q, copySearchOpts{})
	return out, held, err
}

func (s *Store) SearchArchive(ctx context.Context, node string, q SearchQuery, goneOnly bool) (LocalSearchResult, bool, error) {
	out, _, held, err := s.searchCopies(ctx, node, q, copySearchOpts{archive: true, goneOnly: goneOnly})
	return out, held, err
}

// SearchArchiveWithCoverage searches local archived copies of node in one
// read-only SQLite snapshot and also returns the exact set of session keys
// fully covered for query q (complete, up-to-date, epoch-matching, and
// satisfying q's structure/file requirements without search-bound truncation).
func (s *Store) SearchArchiveWithCoverage(ctx context.Context, node string, q SearchQuery, goneOnly bool) (LocalSearchResult, map[string]bool, bool, error) {
	return s.searchCopies(ctx, node, q, copySearchOpts{archive: true, goneOnly: goneOnly})
}

// SearchArchivedSelf searches locally cached copies of this node's own
// archived_self (expired >30-day gone) sessions in one read-only snapshot.
func (s *Store) SearchArchivedSelf(ctx context.Context, self string, q SearchQuery, archive bool) (LocalSearchResult, map[string]bool, bool, error) {
	return s.searchCopies(ctx, self, q, copySearchOpts{archive: archive, goneOnly: true, archivedSelf: true})
}

func chunkEffectiveSpan(minTS, maxTS, flags, updatedAt int64) (effMin, effMax int64) {
	if flags&flagHasZeroTS == 0 {
		return minTS, maxTS
	}
	if minTS == 0 && maxTS == 0 {
		return updatedAt, updatedAt
	}
	return min(minTS, updatedAt), max(maxTS, updatedAt)
}

func hitEffectiveTime(h SearchHit) int64 {
	if h.Time != 0 {
		return h.Time
	}
	return h.UpdatedAt
}

type sessCopy struct {
	sess        Session
	gen         int64
	rev         int64
	expectedRev int64
	nodeEpoch   string
	copyEpoch   string
	complete    bool
	level       int // 0 when unknown/absent or text-only
}

func (s *Store) withSearchTx(
	ctx context.Context,
	q SearchQuery,
	busyNote string,
	fn func(ctx context.Context, tx *sql.Tx, out *LocalSearchResult, through *int64) error,
) (out LocalSearchResult, interrupted, busy bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	var through int64
	defer func() {
		if SearchInterrupted(ctx, err) {
			interrupted = true
			out.Bound(through, !errors.Is(err, ErrSearchBound))
			err = nil
		}
		if err != nil {
			var code interface{ Code() int }
			if errors.As(err, &code) && (code.Code()&255) == 5 {
				busy = true
				out.Partial = true
				out.Note = JoinNote(out.Note, busyNote)
				err = nil
			}
		}
		out = FinishSearch(out, q)
	}()

	// A dedicated read connection pool avoids monopolizing the store's write/feed
	// connection. One read snapshot covers both coverage checks and results.
	db, err := s.readDB()
	if err != nil {
		return out, false, false, err
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return out, false, false, err
	}
	defer tx.Rollback()
	err = fn(ctx, tx, &out, &through)
	return out, false, false, err
}

// SearchWebchat searches locally stored webchat:* sessions (gen = 0) using the
// Schema 3 chunk_index, chunk_fts, and search_files indexes without creating
// content or copy_meta rows.
func (s *Store) SearchWebchat(ctx context.Context, self string, q SearchQuery) (LocalSearchResult, error) {
	out, _, _, err := s.withSearchTx(ctx, q, "webchat search waited for a writer; results are incomplete; retry",
		func(ctx context.Context, tx *sql.Tx, out *LocalSearchResult, through *int64) error {
			where := []string{
				"s.node = ?",
				"s.key GLOB 'webchat:*'",
				"s.deleted = 0",
				"COALESCE(ss.purged, 0) = 0",
			}
			args := []any{self}
			if q.Agent != "" {
				where = append(where, "s.agent = ?")
				args = append(args, q.Agent)
			}
			if q.Since > 0 {
				where = append(where, "s.updated_at >= ?")
				args = append(args, q.Since)
			}
			if q.Until > 0 {
				where = append(where, "s.created_at <= ?")
				args = append(args, q.Until)
			}

			srows, err := tx.QueryContext(ctx, `
				SELECT s.key, s.agent, s.title, s.project, s.project_path, s.created_at, s.updated_at, s.rev
				FROM sessions s
				LEFT JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
				WHERE `+strings.Join(where, " AND "), args...)
			if err != nil {
				return err
			}
			sessMap := make(map[string]*sessCopy)
			for srows.Next() {
				sc := &sessCopy{
					gen:      webchatChunkGen,
					complete: true,
					level:    supportedStructureLevel,
				}
				if err := srows.Scan(&sc.sess.Key, &sc.sess.Agent, &sc.sess.Title, &sc.sess.Project, &sc.sess.ProjectPath,
					&sc.sess.CreatedAt, &sc.sess.UpdatedAt, &sc.rev); err != nil {
					srows.Close()
					return err
				}
				if !q.SessionMatch(sc.sess) {
					continue
				}
				sessMap[sc.sess.Key] = sc
			}
			if err := srows.Err(); err != nil {
				srows.Close()
				return err
			}
			srows.Close()
			if len(sessMap) == 0 {
				return nil
			}
			_, err = s.executeChunkSearch(ctx, tx, self, q, sessMap, false, true, out, through)
			return err
		})
	return out, err
}

func (s *Store) searchCopies(ctx context.Context, node string, q SearchQuery, opts copySearchOpts) (LocalSearchResult, map[string]bool, bool, error) {
	var covered map[string]bool
	var held bool
	out, interrupted, busy, err := s.withSearchTx(ctx, q, "copy search waited for a writer; results are incomplete; retry after the copy finishes",
		func(ctx context.Context, tx *sql.Tx, out *LocalSearchResult, through *int64) error {
			var contentCount int
			var err error
			switch {
			case opts.archivedSelf:
				err = tx.QueryRowContext(ctx, `
					SELECT count(*) FROM content c
					JOIN archived_self a ON a.node = c.node AND a.key = c.key
					WHERE c.node = ?
					  AND NOT EXISTS (SELECT 1 FROM sessions s WHERE s.node = a.node AND s.key = a.key AND s.deleted = 0)
					  AND NOT EXISTS (SELECT 1 FROM session_state ss WHERE ss.node = a.node AND ss.key = a.key AND ss.purged = 1)`, node).Scan(&contentCount)
				held = contentCount > 0
				if err != nil || !held {
					return err
				}
			case !opts.archive:
				err = tx.QueryRowContext(ctx, "SELECT count(*) FROM content WHERE node=?", node).Scan(&contentCount)
				held = contentCount > 0
				if err != nil || !held {
					return err
				}
			case !opts.goneOnly:
				var sessionCount int
				err = tx.QueryRowContext(ctx, `SELECT
					(SELECT count(*) FROM content WHERE node=?),
					(SELECT count(*) FROM sessions s LEFT JOIN session_state ss ON ss.node=s.node AND ss.key=s.key
					 WHERE s.node=? AND s.deleted=0 AND COALESCE(ss.purged,0)=0)`, node, node).Scan(&contentCount, &sessionCount)
				held = contentCount > 0 || sessionCount > 0
				if err != nil || !held {
					return err
				}
			default:
				var known int
				err = tx.QueryRowContext(ctx, `SELECT
					(SELECT count(*) FROM content c JOIN sessions s ON s.node=c.node AND s.key=c.key
					 JOIN session_state ss ON ss.node=c.node AND ss.key=c.key
					 WHERE c.node=? AND s.deleted=0 AND ss.gone=1 AND ss.purged=0),
					(SELECT EXISTS(SELECT 1 FROM sessions WHERE node=?) OR EXISTS(SELECT 1 FROM nodes WHERE node=?) OR EXISTS(SELECT 1 FROM content WHERE node=?))`,
					node, node, node, node).Scan(&contentCount, &known)
				held = contentCount > 0 || known > 0
				if err != nil || !held {
					return err
				}
			}

			var where []string
			if opts.archivedSelf {
				where = []string{
					"a.node=?",
					"NOT EXISTS (SELECT 1 FROM sessions cur WHERE cur.node=a.node AND cur.key=a.key AND cur.deleted=0)",
					"COALESCE(ss.purged,0)=0",
				}
			} else {
				where = []string{"s.node=?", "s.deleted=0", "COALESCE(ss.purged,0)=0"}
				if opts.goneOnly {
					where = append(where, "COALESCE(ss.gone,0)=1")
				}
			}
			alias := "s"
			if opts.archivedSelf {
				alias = "a"
			}
			args := []any{node}
			if q.Agent != "" {
				where = append(where, alias+".agent=?")
				args = append(args, q.Agent)
			}
			if q.Project != "" {
				where = append(where, `(`+alias+`.project LIKE ? ESCAPE '\' OR `+alias+`.project_path LIKE ? ESCAPE '\')`)
				args = append(args, Like(q.Project), Like(q.Project))
			}
			scopeWhere := append([]string{}, where...)
			scopeArgs := append([]any{}, args...)
			if q.Since > 0 {
				scopeWhere = append(scopeWhere, alias+".updated_at>=?")
				scopeArgs = append(scopeArgs, q.Since)
			}
			if q.Until > 0 {
				scopeWhere = append(scopeWhere, alias+".created_at<=?")
				scopeArgs = append(scopeArgs, q.Until)
			}
			if opts.archive {
				var unmirrored int
				var newest int64
				if opts.archivedSelf {
					err = tx.QueryRowContext(ctx, `
						SELECT count(*), COALESCE(max(a.updated_at), 0)
						FROM archived_self a
						LEFT JOIN content c ON c.node=a.node AND c.key=a.key
						LEFT JOIN session_state ss ON ss.node=a.node AND ss.key=a.key
						WHERE `+strings.Join(scopeWhere, " AND ")+`
						  AND (
						    c.node IS NULL
						    OR (CASE WHEN a.live_rev > 0 THEN a.live_rev ELSE a.rev END > 0
						        AND c.rev < CASE WHEN a.live_rev > 0 THEN a.live_rev ELSE a.rev END)
						    OR (a.node_epoch <> '' AND COALESCE(ss.copy_epoch, '') <> a.node_epoch)
						  )`, scopeArgs...).Scan(&unmirrored, &newest)
				} else {
					err = tx.QueryRowContext(ctx, `
						SELECT count(*), COALESCE(max(s.updated_at), 0)
						FROM sessions s
						LEFT JOIN content c ON c.node=s.node AND c.key=s.key
						LEFT JOIN session_state ss ON ss.node=s.node AND ss.key=s.key
						LEFT JOIN nodes n ON n.node=s.node
						WHERE `+strings.Join(scopeWhere, " AND ")+`
						  AND (
						    c.node IS NULL
						    OR (CASE WHEN COALESCE(ss.gone, 0) = 0 THEN MAX(s.rev, COALESCE(ss.live_rev, 0)) ELSE COALESCE(ss.live_rev, 0) END > 0
						        AND c.rev < CASE WHEN COALESCE(ss.gone, 0) = 0 THEN MAX(s.rev, COALESCE(ss.live_rev, 0)) ELSE COALESCE(ss.live_rev, 0) END)
						    OR (COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')) <> ''
						        AND COALESCE(ss.copy_epoch, '') <> COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')))
						  )`, scopeArgs...).Scan(&unmirrored, &newest)
				}
				if err != nil {
					return err
				}
				if unmirrored > 0 {
					out.Missing(unmirrored, newest, "unmirrored copies", false)
				}
				if contentCount == 0 {
					return nil
				}
			}

			sessMap := make(map[string]*sessCopy)
			var srows *sql.Rows
			if opts.archivedSelf {
				srows, err = tx.QueryContext(ctx, `
					SELECT a.key, a.agent, a.title, a.project, a.project_path, a.created_at, a.updated_at,
					       c.gen, c.rev, c.complete, COALESCE(cs.level, 0),
					       CASE WHEN a.live_rev > 0 THEN a.live_rev ELSE a.rev END,
					       a.node_epoch, COALESCE(ss.copy_epoch, '')
					FROM content c
					JOIN archived_self a ON a.node = c.node AND a.key = c.key
					LEFT JOIN session_state ss ON ss.node = c.node AND ss.key = c.key
					LEFT JOIN copy_structure cs ON cs.node = c.node AND cs.key = c.key AND cs.gen = c.gen AND cs.rev = c.rev
					WHERE `+strings.Join(where, " AND "), args...)
			} else {
				srows, err = tx.QueryContext(ctx, `
					SELECT s.key, s.agent, s.title, s.project, s.project_path, s.created_at, s.updated_at,
					       c.gen, c.rev, c.complete, COALESCE(cs.level, 0),
					       CASE WHEN COALESCE(ss.gone, 0) = 0 THEN MAX(s.rev, COALESCE(ss.live_rev, 0)) ELSE COALESCE(ss.live_rev, 0) END,
					       COALESCE(NULLIF(ss.node_epoch, ''), COALESCE(n.epoch, '')), COALESCE(ss.copy_epoch, '')
					FROM content c
					JOIN sessions s ON s.node = c.node AND s.key = c.key
					LEFT JOIN session_state ss ON ss.node = c.node AND ss.key = c.key
					LEFT JOIN nodes n ON n.node = s.node
					LEFT JOIN copy_structure cs ON cs.node = c.node AND cs.key = c.key AND cs.gen = c.gen AND cs.rev = c.rev
					WHERE `+strings.Join(where, " AND "), args...)
			}
			if err != nil {
				return err
			}
			for srows.Next() {
				sc := &sessCopy{}
				if err := srows.Scan(&sc.sess.Key, &sc.sess.Agent, &sc.sess.Title, &sc.sess.Project, &sc.sess.ProjectPath,
					&sc.sess.CreatedAt, &sc.sess.UpdatedAt, &sc.gen, &sc.rev, &sc.complete, &sc.level,
					&sc.expectedRev, &sc.nodeEpoch, &sc.copyEpoch); err != nil {
					srows.Close()
					return err
				}
				sessMap[sc.sess.Key] = sc
			}
			if err := srows.Err(); err != nil {
				srows.Close()
				return err
			}
			srows.Close()
			if len(sessMap) == 0 {
				return nil
			}
			covered, err = s.executeChunkSearch(ctx, tx, node, q, sessMap, opts.archive, false, out, through)
			return err
		})
	if interrupted || busy {
		covered = nil
	}
	if busy {
		held = true
	}
	return out, covered, held, err
}

func (s *Store) executeChunkSearch(
	ctx context.Context,
	tx *sql.Tx,
	node string,
	q SearchQuery,
	sessMap map[string]*sessCopy,
	archiveCopies bool,
	webchatOnly bool,
	out *LocalSearchResult,
	through *int64,
) (covered map[string]bool, err error) {
	genFilter := "gen <> 0"
	if webchatOnly {
		genFilter = "gen = 0"
	}

	loadChunk := func(chunkID int64) ([]Message, error) {
		var codec int
		var data []byte
		if e := tx.QueryRowContext(ctx, `SELECT codec, data FROM message_chunks WHERE chunk_id = ?`, chunkID).Scan(&codec, &data); e != nil {
			return nil, e
		}
		return decodeChunk(codec, data)
	}

	// Pass 1: Coverage checks (incomplete copies and missing structure/files).
	// Local authoritative webchat (gen=0) is unconditionally complete, level=2,
	// and has Kind != "" and CallsDropped == 0 on every message.
	if !webchatOnly {
		incompleteMap := make(map[string]int64)
		structMissingMap := make(map[string]int64)
		needIncompleteChunks := false
		for key, sc := range sessMap {
			if !sc.complete {
				// An incomplete copy can hide later assistant rows even if its retained
				// prefix contains only users or lies before the message time window.
				if (q.Since == 0 || sc.sess.UpdatedAt >= q.Since) && (q.Until == 0 || sc.sess.CreatedAt <= q.Until) {
					incompleteMap[key] = sc.sess.UpdatedAt
				} else {
					needIncompleteChunks = true
				}
			}
		}

		if needIncompleteChunks || q.NeedsStructure() {
			type boundaryCheck struct {
				chunkID         int64
				key             string
				checkIncomplete bool
				checkStruct     bool
			}
			var boundaries []boundaryCheck

			var crows *sql.Rows
			if len(sessMap) <= 500 {
				cargs := make([]any, 0, 1+len(sessMap))
				cargs = append(cargs, node)
				for key := range sessMap {
					cargs = append(cargs, key)
				}
				placeholders := strings.Repeat("?,", len(sessMap))
				placeholders = placeholders[:len(placeholders)-1]
				crows, err = tx.QueryContext(ctx, `
					SELECT chunk_id, key, gen, min_ts, max_ts, flags
					FROM chunk_index WHERE node = ? AND `+genFilter+` AND key IN (`+placeholders+`)`, cargs...)
			} else {
				crows, err = tx.QueryContext(ctx, `
					SELECT chunk_id, key, gen, min_ts, max_ts, flags
					FROM chunk_index WHERE node = ? AND `+genFilter, node)
			}
			if err != nil {
				return nil, err
			}
			for crows.Next() {
				var chunkID, gen, minTS, maxTS, flags int64
				var key string
				if err := crows.Scan(&chunkID, &key, &gen, &minTS, &maxTS, &flags); err != nil {
					crows.Close()
					return nil, err
				}
				sc, ok := sessMap[key]
				if !ok || sc.gen != gen {
					continue
				}
				effMin, effMax := chunkEffectiveSpan(minTS, maxTS, flags, sc.sess.UpdatedAt)
				if (q.Since > 0 && effMax < q.Since) || (q.Until > 0 && effMin > q.Until) {
					continue
				}
				fullyInside := (q.Since == 0 || effMin >= q.Since) && (q.Until == 0 || effMax <= q.Until)

				var b boundaryCheck
				if !sc.complete {
					if _, already := incompleteMap[key]; !already {
						if fullyInside {
							incompleteMap[key] = sc.sess.UpdatedAt
						} else {
							b.checkIncomplete = true
						}
					}
				}
				if q.NeedsStructure() {
					if _, already := structMissingMap[key]; !already {
						var hasFlag bool
						if q.CallFilter() {
							hasFlag = (flags&flagHasNonUserEmptyKind != 0) ||
								(flags&flagHasCallsDropped != 0) ||
								(q.FileFilter() && sc.level < 2 && flags&flagHasNonUser != 0)
						} else {
							hasFlag = flags&flagHasEmptyKind != 0
						}
						if hasFlag {
							if fullyInside {
								structMissingMap[key] = sc.sess.UpdatedAt
							} else {
								b.checkStruct = true
							}
						}
					}
				}
				if b.checkIncomplete || b.checkStruct {
					b.chunkID = chunkID
					b.key = key
					boundaries = append(boundaries, b)
				}
			}
			if err := crows.Err(); err != nil {
				crows.Close()
				return nil, err
			}
			crows.Close()

			for _, b := range boundaries {
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				needInc := b.checkIncomplete
				if needInc {
					_, already := incompleteMap[b.key]
					needInc = !already
				}
				needStr := b.checkStruct
				if needStr {
					_, already := structMissingMap[b.key]
					needStr = !already
				}
				if !needInc && !needStr {
					continue
				}
				sc := sessMap[b.key]
				msgs, err := loadChunk(b.chunkID)
				if err != nil {
					return nil, err
				}
				for _, m := range msgs {
					if !q.TimeMatch(m, sc.sess) {
						continue
					}
					if needInc {
						incompleteMap[b.key] = sc.sess.UpdatedAt
						needInc = false
					}
					if needStr && (!q.CallFilter() || m.Role != "user") {
						if m.Kind == "" || (q.FileFilter() && sc.level < 2) || (q.CallFilter() && m.CallsDropped > 0) {
							structMissingMap[b.key] = sc.sess.UpdatedAt
							needStr = false
						}
					}
					if !needInc && !needStr {
						break
					}
				}
			}
		}

		if len(structMissingMap) > 0 {
			var newest int64
			for _, at := range structMissingMap {
				newest = max(newest, at)
			}
			out.Missing(len(structMissingMap), newest, MissingReason(q, false), !archiveCopies)
		}
		if len(incompleteMap) > 0 {
			var newest int64
			for _, at := range incompleteMap {
				newest = max(newest, at)
			}
			out.Missing(len(incompleteMap), newest, MissingReason(q, true), !archiveCopies)
		}

		// Build query-aware coverage set from this exact read snapshot: only keys
		// whose local copy is complete, up-to-date, epoch-matching, and satisfies
		// q's structure/file requirements are treated as covered when merging with
		// a sibling archive.
		covered = make(map[string]bool, len(sessMap))
		for key, sc := range sessMap {
			if !sc.complete {
				continue
			}
			if sc.expectedRev > 0 && sc.rev < sc.expectedRev {
				continue
			}
			if sc.nodeEpoch != "" && sc.copyEpoch != sc.nodeEpoch {
				continue
			}
			if _, inc := incompleteMap[key]; inc {
				continue
			}
			if _, sm := structMissingMap[key]; sm {
				continue
			}
			if q.FileFilter() && sc.level < 2 {
				continue
			}
			covered[key] = true
		}
	}

	// Pass 2: Narrow candidate chunks via search_files (when file/op filtered).
	var fileChunks map[int64]struct{}
	if q.FileFilter() {
		fWhere := []string{"node = ?", genFilter}
		fArgs := []any{node}
		opSQL, opArgs := q.OpSQL("op")
		fWhere = append(fWhere, opSQL)
		fArgs = append(fArgs, opArgs...)
		if !q.Failed && !q.Errors {
			fWhere = append(fWhere, "error = 0")
		}
		if q.File != "" {
			if strings.HasPrefix(q.File, "/") || (len(q.File) > 1 && q.File[1] == ':') {
				fWhere = append(fWhere, "norm_path = ?")
				fArgs = append(fArgs, q.File)
			} else {
				fWhere = append(fWhere, "base_name = ?")
				fArgs = append(fArgs, pathBase(q.File))
			}
		}
		frows, err := tx.QueryContext(ctx, `SELECT chunk_id, norm_path FROM search_files WHERE `+strings.Join(fWhere, " AND "), fArgs...)
		if err != nil {
			return nil, err
		}
		fileChunks = make(map[int64]struct{})
		for frows.Next() {
			var chunkID int64
			var normPath string
			if err := frows.Scan(&chunkID, &normPath); err != nil {
				frows.Close()
				return nil, err
			}
			if q.File == "" || FileMatch(normPath, q.File) {
				fileChunks[chunkID] = struct{}{}
			}
		}
		if err := frows.Err(); err != nil {
			frows.Close()
			return nil, err
		}
		frows.Close()
		if len(fileChunks) == 0 {
			return covered, nil
		}
	}

	// Pass 3: Select candidate chunks using chunk_index metadata + chunk_fts 3-byte gram index.
	wantGrams := queryGrams(q)
	var reqFlags int64
	if q.CallFilter() {
		reqFlags |= flagHasCalls
	}
	if q.Errors {
		reqFlags |= flagHasCallError
	}

	type candChunk struct {
		chunkID   int64
		key       string
		effMax    int64
		effMin    int64
		firstID   int64
		updatedAt int64
	}

	const selectCols = `chunk_id, key, gen, first_id, min_ts, max_ts, flags`
	var cQuery string
	var cArgs []any
	switch {
	case len(wantGrams) > 0:
		// Drive chunk lookup from chunk_fts (O(matches)) via chunk_id PRIMARY KEY;
		// unary +node prevents SQLite from choosing a full node index scan over FTS.
		cQuery = `SELECT ` + selectCols + ` FROM chunk_index WHERE chunk_id IN (SELECT rowid FROM chunk_fts WHERE chunk_fts MATCH ?) AND +node = ? AND ` + genFilter
		cArgs = []any{strings.Join(wantGrams, " AND "), node}
		if reqFlags != 0 {
			cQuery += ` AND (flags & ?) = ?`
			cArgs = append(cArgs, reqFlags, reqFlags)
		}
	case fileChunks != nil && len(fileChunks) <= 500:
		ph := make([]string, 0, len(fileChunks))
		for id := range fileChunks {
			ph = append(ph, "?")
			cArgs = append(cArgs, id)
		}
		cQuery = `SELECT ` + selectCols + ` FROM chunk_index WHERE chunk_id IN (` + strings.Join(ph, ",") + `) AND ` + genFilter
		if reqFlags != 0 {
			cQuery += ` AND (flags & ?) = ?`
			cArgs = append(cArgs, reqFlags, reqFlags)
		}
	default:
		cQuery = `SELECT ` + selectCols + ` FROM chunk_index WHERE node = ? AND ` + genFilter
		cArgs = []any{node}
		if reqFlags != 0 {
			cQuery += ` AND (flags & ?) = ?`
			cArgs = append(cArgs, reqFlags, reqFlags)
		}
	}

	crows, err := tx.QueryContext(ctx, cQuery, cArgs...)
	if err != nil {
		return nil, err
	}
	var cands []candChunk
	for crows.Next() {
		var chunkID, gen, firstID, minTS, maxTS, flags int64
		var key string
		if err := crows.Scan(&chunkID, &key, &gen, &firstID, &minTS, &maxTS, &flags); err != nil {
			crows.Close()
			return nil, err
		}
		sc, ok := sessMap[key]
		if !ok || sc.gen != gen {
			continue
		}
		if fileChunks != nil {
			if _, ok := fileChunks[chunkID]; !ok {
				continue
			}
		}
		effMin, effMax := chunkEffectiveSpan(minTS, maxTS, flags, sc.sess.UpdatedAt)
		if (q.Since > 0 && effMax < q.Since) || (q.Until > 0 && effMin > q.Until) {
			continue
		}
		cands = append(cands, candChunk{
			chunkID:   chunkID,
			key:       key,
			effMax:    effMax,
			effMin:    effMin,
			firstID:   firstID,
			updatedAt: sc.sess.UpdatedAt,
		})
	}
	if err := crows.Err(); err != nil {
		crows.Close()
		return nil, err
	}
	crows.Close()

	if len(cands) == 0 {
		return covered, nil
	}

	// Pass 4: Decompress candidate chunks and verify exact matches.
	if q.BySession {
		// Group chunks by session ordered newest session UpdatedAt first, so
		// once q.Limit+1 matching sessions are complete we can stop early.
		slices.SortFunc(cands, func(a, b candChunk) int {
			return cmp.Or(cmp.Compare(b.updatedAt, a.updatedAt), cmp.Compare(a.key, b.key), cmp.Compare(a.firstID, b.firstID))
		})
		suffixMaxEff := make([]int64, len(cands)+1)
		for j := len(cands) - 1; j >= 0; j-- {
			suffixMaxEff[j] = max(cands[j].effMax, suffixMaxEff[j+1])
		}
		examined := 0
		matchedGroups := 0
		var seenMaxEff int64
		for i := 0; i < len(cands); {
			if matchedGroups > q.Limit {
				out.More = true
				break
			}
			key := cands[i].key
			sc := sessMap[key]
			g := SearchSession{
				Key:       sc.sess.Key,
				Title:     sc.sess.Title,
				Project:   sc.sess.Project,
				Rev:       sc.rev,
				UpdatedAt: sc.sess.UpdatedAt,
			}
			bounded := false
			for ; i < len(cands) && cands[i].key == key; i++ {
				if ctx.Err() != nil {
					if g.Hits > 0 {
						out.Sessions = append(out.Sessions, g)
					}
					return nil, ctx.Err()
				}
				msgs, err := loadChunk(cands[i].chunkID)
				if err != nil {
					if g.Hits > 0 && SearchInterrupted(ctx, err) {
						out.Sessions = append(out.Sessions, g)
					}
					return nil, err
				}
				for _, m := range msgs {
					if q.NeedsStructure() && m.Kind == "" {
						continue
					}
					if !q.TimeMatch(m, sc.sess) {
						continue
					}
					if q.Kind != "" && m.Kind != q.Kind {
						continue
					}
					if examined >= SearchCandidates {
						bounded = true
						break
					}
					examined++
					hits := MatchMessage(q, sc.sess, m)
					if len(hits) > 0 {
						g.Hits += len(hits)
						if g.First == 0 || m.ID < g.First {
							g.First = m.ID
						}
						if m.ID > g.Last {
							g.Last = m.ID
						}
					}
				}
				if bounded {
					break
				}
				seenMaxEff = max(seenMaxEff, cands[i].effMax)
				if remMax := suffixMaxEff[i+1]; remMax > 0 && seenMaxEff > remMax {
					*through = remMax + 1
				}
			}
			if g.Hits > 0 {
				out.Sessions = append(out.Sessions, g)
				matchedGroups++
			}
			if bounded {
				covered = nil
				out.Bound(*through, false)
				break
			}
		}
		return covered, nil
	}

	// Flat hits: visit chunks in descending effective upper-bound timestamp
	// order and stop early once len(out.Hits) > q.Limit and the next chunk's
	// effMax is strictly less than the q.Limit-th (oldest retained) hit.
	slices.SortFunc(cands, func(a, b candChunk) int {
		return cmp.Or(cmp.Compare(b.effMax, a.effMax), cmp.Compare(a.key, b.key), cmp.Compare(a.firstID, b.firstID))
	})
	suffixMaxEff := make([]int64, len(cands)+1)
	for j := len(cands) - 1; j >= 0; j-- {
		suffixMaxEff[j] = max(cands[j].effMax, suffixMaxEff[j+1])
	}
	examined := 0
	var seenMaxEff int64
	for idx, c := range cands {
		if len(out.Hits) > q.Limit {
			SortHits(out.Hits)
			out.Hits = out.Hits[:q.Limit+1]
			if c.effMax < hitEffectiveTime(out.Hits[q.Limit-1]) {
				break
			}
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		sc := sessMap[c.key]
		msgs, err := loadChunk(c.chunkID)
		if err != nil {
			return nil, err
		}
		for i := len(msgs) - 1; i >= 0; i-- {
			m := msgs[i]
			if q.NeedsStructure() && m.Kind == "" {
				continue
			}
			if !q.TimeMatch(m, sc.sess) {
				continue
			}
			if q.Kind != "" && m.Kind != q.Kind {
				continue
			}
			if examined >= SearchCandidates {
				out.Bound(*through, false)
				return nil, nil
			}
			examined++
			hits := MatchMessage(q, sc.sess, m)
			for j := range hits {
				hits[j].Rev = sc.rev
			}
			out.Hits = append(out.Hits, hits...)
		}
		seenMaxEff = max(seenMaxEff, c.effMax)
		if remMax := suffixMaxEff[idx+1]; remMax > 0 && seenMaxEff > remMax {
			*through = remMax + 1
		}
		if len(out.Hits) > (q.Limit+1)*4 {
			SortHits(out.Hits)
			out.Hits = out.Hits[:q.Limit+1]
		}
	}
	return covered, nil
}
