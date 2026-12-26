package sessions

import (
	"bytes"
	"compress/zlib"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
)

const (
	chunkCodecZlib        = 1
	targetChunkMessages   = 32
	targetChunkRawBytes   = 96 << 10
	coalesceChunkMsgs     = 16
	coalesceChunkRawBytes = 48 << 10
	gramAlphabet          = "0123456789abcdefghijklmnopqrstuv"
	maxQueryGrams         = 64
)

// chunk_index.flags bitmask values.
const (
	flagHasEmptyKind        int64 = 1 << 0 // some message in chunk has m.Kind == ""
	flagHasNonUserEmptyKind int64 = 1 << 1 // some message with m.Role != "user" has m.Kind == ""
	flagHasCallsDropped     int64 = 1 << 2 // some non-user message has m.CallsDropped > 0
	flagHasCalls            int64 = 1 << 3 // some message has len(m.Calls) > 0
	flagHasCallError        int64 = 1 << 4 // some call has c.Error == true
	flagHasZeroTS           int64 = 1 << 5 // some message has m.Time == 0 (effective time is session UpdatedAt)
	flagHasNonUser          int64 = 1 << 6 // some message has m.Role != "user"
	flagHasStructured       int64 = 1 << 7 // some message carries structured metadata (kind, calls, thinking, usage, model)
)

var errSessionNotForward = errors.New("the session does not go forward")

// encodedMessage pairs a clamped Message with its canonical json.Marshal bytes
// so size accounting, rolling prefix hashing, chunk splitting, and zlib chunk
// encoding marshal each message exactly once.
type encodedMessage struct {
	msg Message
	raw []byte
}

func encodeMessage(m Message) (encodedMessage, error) {
	raw, err := json.Marshal(m)
	if err != nil {
		return encodedMessage{}, err
	}
	return encodedMessage{msg: m, raw: raw}, nil
}

func encodeMessages(msgs []Message) ([]encodedMessage, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	out := make([]encodedMessage, len(msgs))
	for i, m := range msgs {
		em, err := encodeMessage(m)
		if err != nil {
			return nil, err
		}
		out[i] = em
	}
	return out, nil
}

func (e encodedMessage) size() int {
	return len(e.raw) + 1
}

// copyIngester is the shared streaming pipeline for fetchCopy,
// fetchCopyFromArchive, and AcceptPushMessages (both full and append-delta
// modes). It validates strictly increasing message IDs, applies the caller's
// clamping function, enforces the cumulative maxCopyBytes budget, maintains
// the rolling SHA-256 prefix hash, and marshals each kept message once.
type copyIngester struct {
	clampFn    func(Message) Message
	lastID     int64
	size       int
	prefixHash string
	cutAtMax   bool
}

func newCopyIngester(clampFn func(Message) Message, lastID int64, size int, prefixHash string) *copyIngester {
	return &copyIngester{
		clampFn:    clampFn,
		lastID:     lastID,
		size:       size,
		prefixHash: prefixHash,
	}
}

func (in *copyIngester) ingestPage(msgs []Message) ([]encodedMessage, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	keep := make([]encodedMessage, 0, len(msgs))
	for _, m := range msgs {
		if m.ID <= in.lastID {
			return nil, errSessionNotForward
		}
		in.lastID = m.ID
		if in.clampFn != nil {
			m = in.clampFn(m)
		}
		em, err := encodeMessage(m)
		if err != nil {
			return nil, err
		}
		if in.size += em.size(); in.size > maxCopyBytes {
			in.cutAtMax = true
			break
		}
		in.prefixHash = nextPrefixHashRaw(in.prefixHash, em.raw)
		keep = append(keep, em)
	}
	return keep, nil
}

// nextPrefixHashRaw computes the deterministic rolling prefix hash over
// pre-marshaled JSON bytes of a clamped message (first 16 bytes of SHA-256 as
// lowercase hex).
func nextPrefixHashRaw(prevHash string, raw []byte) string {
	h := sha256.New()
	h.Write([]byte(prevHash))
	h.Write([]byte{0})
	h.Write(raw)
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return hex.EncodeToString(sum[:16])
}

// nextPrefixHash computes the deterministic rolling prefix hash over clamped
// messages (first 16 bytes of SHA-256 as lowercase hex).
func nextPrefixHash(prevHash string, m Message) string {
	raw, _ := json.Marshal(m)
	return nextPrefixHashRaw(prevHash, raw)
}

func encodeChunkRaw(items []encodedMessage) (data []byte, rawBytes int, err error) {
	var buf bytes.Buffer
	w := zlib.NewWriter(&buf)
	if _, err := w.Write([]byte{'['}); err != nil {
		w.Close()
		return nil, 0, err
	}
	rawBytes = 1
	for i, it := range items {
		if i > 0 {
			if _, err := w.Write([]byte{','}); err != nil {
				w.Close()
				return nil, 0, err
			}
			rawBytes++
		}
		if _, err := w.Write(it.raw); err != nil {
			w.Close()
			return nil, 0, err
		}
		rawBytes += len(it.raw)
	}
	if _, err := w.Write([]byte{']'}); err != nil {
		w.Close()
		return nil, 0, err
	}
	rawBytes++
	if err := w.Close(); err != nil {
		return nil, 0, err
	}
	return buf.Bytes(), rawBytes, nil
}

func encodeChunk(msgs []Message) (data []byte, rawBytes int, err error) {
	items, err := encodeMessages(msgs)
	if err != nil {
		return nil, 0, err
	}
	return encodeChunkRaw(items)
}

func decodeChunk(codec int, data []byte) ([]Message, error) {
	if codec != chunkCodecZlib {
		return nil, fmt.Errorf("unsupported message chunk codec %d", codec)
	}
	r, err := zlib.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer r.Close()
	raw, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	var msgs []Message
	if err := json.Unmarshal(raw, &msgs); err != nil {
		return nil, err
	}
	return msgs, nil
}

// splitEncodedChunks slices items into chunks sealed at targetChunkMessages
// (32) or targetChunkRawBytes (96 KiB JSON), always allowing at least one
// message, without re-marshaling messages.
func splitEncodedChunks(items []encodedMessage) [][]encodedMessage {
	if len(items) == 0 {
		return nil
	}
	var chunks [][]encodedMessage
	start := 0
	rawBytes := 0
	for i, it := range items {
		mBytes := it.size()
		if i > start && (i-start >= targetChunkMessages || rawBytes+mBytes > targetChunkRawBytes) {
			chunks = append(chunks, items[start:i])
			start = i
			rawBytes = 0
		}
		rawBytes += mBytes
	}
	if start < len(items) {
		chunks = append(chunks, items[start:])
	}
	return chunks
}

func appendGramToken(dst []byte, v uint32) []byte {
	return append(dst,
		gramAlphabet[v&31],
		gramAlphabet[(v>>5)&31],
		gramAlphabet[(v>>10)&31],
		gramAlphabet[(v>>15)&31],
		gramAlphabet[(v>>20)&31],
	)
}

func addGrams(set map[uint32]struct{}, s string) {
	lower := strings.ToLower(s)
	if len(lower) < 3 {
		return
	}
	for i := 0; i <= len(lower)-3; i++ {
		v := uint32(lower[i]) | uint32(lower[i+1])<<8 | uint32(lower[i+2])<<16
		set[v] = struct{}{}
	}
}

func formatGramsText(set map[uint32]struct{}) string {
	if len(set) == 0 {
		return ""
	}
	vals := make([]uint32, 0, len(set))
	for v := range set {
		vals = append(vals, v)
	}
	slices.Sort(vals)
	buf := make([]byte, 0, len(vals)*6-1)
	for i, v := range vals {
		if i > 0 {
			buf = append(buf, ' ')
		}
		buf = appendGramToken(buf, v)
	}
	return string(buf)
}

func buildChunkMetaEncoded(items []encodedMessage) (minTS, maxTS, flags int64, gramCount int, gramsText string) {
	grams := make(map[uint32]struct{})
	for _, it := range items {
		m := it.msg
		if m.Time == 0 {
			flags |= flagHasZeroTS
		} else {
			if minTS == 0 || m.Time < minTS {
				minTS = m.Time
			}
			if m.Time > maxTS {
				maxTS = m.Time
			}
		}
		if m.Role != "user" {
			flags |= flagHasNonUser
			if m.Kind == "" {
				flags |= flagHasNonUserEmptyKind
			}
			if m.CallsDropped > 0 {
				flags |= flagHasCallsDropped
			}
		}
		if m.Kind == "" {
			flags |= flagHasEmptyKind
		}
		if msgHasStructure(m) {
			flags |= flagHasStructured
		}
		addGrams(grams, m.Text)
		addGrams(grams, m.Thinking)
		for _, a := range m.Artifacts {
			addGrams(grams, a.Title)
			addGrams(grams, a.Content)
		}
		if len(m.Calls) > 0 {
			flags |= flagHasCalls
			for _, c := range m.Calls {
				if c.Error {
					flags |= flagHasCallError
				}
				addGrams(grams, c.Input)
				addGrams(grams, c.Output)
				addGrams(grams, c.Tool)
			}
		}
	}
	return minTS, maxTS, flags, len(grams), formatGramsText(grams)
}

func queryGrams(q SearchQuery) []string {
	var raw []uint32
	addTerm := func(s string) {
		lower := strings.ToLower(s)
		if len(lower) < 3 {
			return
		}
		for i := 0; i <= len(lower)-3; i++ {
			v := uint32(lower[i]) | uint32(lower[i+1])<<8 | uint32(lower[i+2])<<16
			raw = append(raw, v)
		}
	}
	for _, t := range q.Terms {
		addTerm(t)
	}
	if q.Tool != "" {
		addTerm(q.Tool)
	}
	if len(raw) == 0 {
		return nil
	}
	slices.Sort(raw)
	raw = slices.Compact(raw)
	if len(raw) > maxQueryGrams {
		sampled := make([]uint32, maxQueryGrams)
		for i := range maxQueryGrams {
			sampled[i] = raw[i*len(raw)/maxQueryGrams]
		}
		raw = sampled
	}
	tokens := make([]string, len(raw))
	var buf [5]byte
	for i, v := range raw {
		tokens[i] = string(appendGramToken(buf[:0], v))
	}
	return tokens
}

// pathBase returns the substring after the last '/' in a normalized path.
// For any normalized path p and normalized query q, FileMatch(p, q) implies
// pathBase(p) == pathBase(q).
func pathBase(normPath string) string {
	if i := strings.LastIndexByte(normPath, '/'); i >= 0 {
		return normPath[i+1:]
	}
	return normPath
}

func insertEncodedChunkInTx(ctx context.Context, tx *sql.Tx, node, key string, gen int64, items []encodedMessage) (int64, error) {
	if len(items) == 0 {
		return 0, nil
	}
	data, rawBytes, err := encodeChunkRaw(items)
	if err != nil {
		return 0, err
	}
	firstID := items[0].msg.ID
	lastID := items[len(items)-1].msg.ID
	res, err := tx.ExecContext(ctx, `
		INSERT INTO message_chunks(node, key, gen, first_id, last_id, msg_count, raw_bytes, codec, data)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		node, key, gen, firstID, lastID, len(items), rawBytes, chunkCodecZlib, data)
	if err != nil {
		return 0, err
	}
	chunkID, err := res.LastInsertId()
	if err != nil {
		return 0, err
	}
	minTS, maxTS, flags, gramCount, gramsText := buildChunkMetaEncoded(items)
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO chunk_index(chunk_id, node, key, gen, first_id, last_id, min_ts, max_ts, flags, gram_count)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		chunkID, node, key, gen, firstID, lastID, minTS, maxTS, flags, gramCount); err != nil {
		return 0, err
	}
	if gramCount > 0 {
		if _, err := tx.ExecContext(ctx, `INSERT INTO chunk_fts(rowid, grams) VALUES (?, ?)`, chunkID, gramsText); err != nil {
			return 0, err
		}
	}
	for _, it := range items {
		m := it.msg
		for callIdx, c := range m.Calls {
			errInt := 0
			if c.Error {
				errInt = 1
			}
			for _, f := range c.Files {
				norm := NormalizePath(f.Path)
				base := pathBase(norm)
				if _, err := tx.ExecContext(ctx, `
					INSERT INTO search_files(node, key, gen, chunk_id, id, call, norm_path, base_name, op, error)
					VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
					node, key, gen, chunkID, m.ID, callIdx, norm, base, f.Op, errInt); err != nil {
					return 0, err
				}
			}
		}
	}
	return chunkID, nil
}

func insertChunkInTx(ctx context.Context, tx *sql.Tx, node, key string, gen int64, msgs []Message) (int64, error) {
	items, err := encodeMessages(msgs)
	if err != nil {
		return 0, err
	}
	return insertEncodedChunkInTx(ctx, tx, node, key, gen, items)
}

func deleteChunkByIDInTx(ctx context.Context, tx *sql.Tx, chunkID int64) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM chunk_fts WHERE rowid = ?`, chunkID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM search_files WHERE chunk_id = ?`, chunkID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM chunk_index WHERE chunk_id = ?`, chunkID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM message_chunks WHERE chunk_id = ?`, chunkID); err != nil {
		return err
	}
	return nil
}

// addEncodedToCopyInTx appends pre-encoded messages to (node, key, gen),
// coalescing a small tail chunk (< 16 messages and < 48 KiB raw JSON) with the
// new batch before chunking.
func addEncodedToCopyInTx(ctx context.Context, tx *sql.Tx, node, key string, gen int64, items []encodedMessage) error {
	if len(items) == 0 {
		return nil
	}
	batch := items
	var tailID int64
	var tailCount, tailRaw, tailCodec int
	var tailData []byte
	err := tx.QueryRowContext(ctx, `
		SELECT chunk_id, msg_count, raw_bytes, codec, data
		FROM message_chunks
		WHERE node = ? AND key = ? AND gen = ?
		ORDER BY first_id DESC
		LIMIT 1`, node, key, gen).Scan(&tailID, &tailCount, &tailRaw, &tailCodec, &tailData)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err == nil && tailCount < coalesceChunkMsgs && tailRaw < coalesceChunkRawBytes {
		tailMsgs, err := decodeChunk(tailCodec, tailData)
		if err != nil {
			return err
		}
		tailEncoded, err := encodeMessages(tailMsgs)
		if err != nil {
			return err
		}
		if err := deleteChunkByIDInTx(ctx, tx, tailID); err != nil {
			return err
		}
		combined := make([]encodedMessage, 0, len(tailEncoded)+len(items))
		combined = append(combined, tailEncoded...)
		combined = append(combined, items...)
		batch = combined
	}
	for _, chunk := range splitEncodedChunks(batch) {
		if _, err := insertEncodedChunkInTx(ctx, tx, node, key, gen, chunk); err != nil {
			return err
		}
	}
	return nil
}

// addToCopyInTx appends msgs to (node, key, gen), coalescing a small tail chunk
// (< 16 messages and < 48 KiB raw JSON) with the new batch before chunking.
func addToCopyInTx(ctx context.Context, tx *sql.Tx, node, key string, gen int64, msgs []Message) error {
	items, err := encodeMessages(msgs)
	if err != nil {
		return err
	}
	return addEncodedToCopyInTx(ctx, tx, node, key, gen, items)
}

type copyFinalizeParams struct {
	node, key, epoch  string
	gen, rev          int64
	complete          bool
	format            int
	level             *int
	fidelity          int
	monotonicFidelity bool
	prefixHash        string
	keepExistingMeta  bool
	dropOtherGens     bool
	now               int64
}

// finalizeCopyInTx atomically commits content, copy_structure, copy_meta, and
// session_state.copy_epoch for one copy generation (and optionally cleans up
// superseded generations).
func finalizeCopyInTx(ctx context.Context, tx *sql.Tx, p copyFinalizeParams) error {
	if p.keepExistingMeta {
		var oldBytes, oldReadAt int64
		err := tx.QueryRowContext(ctx, `SELECT bytes, last_read_at FROM copy_meta WHERE node = ? AND key = ?`, p.node, p.key).Scan(&oldBytes, &oldReadAt)
		if errors.Is(err, sql.ErrNoRows) {
			if oldBytes, err = estimateCopyBytes(ctx, tx, p.node, p.key, p.gen); err != nil {
				return err
			}
		} else if err != nil {
			return err
		}
		if oldReadAt == 0 {
			oldReadAt = p.now
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE content SET rev = ?, fetched_at = ?, format = ?, fidelity = MAX(fidelity, ?)
			WHERE node = ? AND key = ? AND gen = ? AND prefix_hash = ?`,
			p.rev, p.now, p.format, p.fidelity, p.node, p.key, p.gen, p.prefixHash); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO copy_structure(node,key,gen,rev,level) VALUES(?,?,?,?,?)`, p.node, p.key, p.gen, p.rev, p.level); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO copy_meta(node, key, bytes, last_read_at) VALUES (?, ?, ?, ?)`,
			p.node, p.key, oldBytes, oldReadAt); err != nil {
			return err
		}
	} else {
		lastID, msgCount, prefixHash, err := computeCopySummaryInTx(ctx, tx, p.node, p.key, p.gen, p.prefixHash)
		if err != nil {
			return err
		}
		// Completeness-first guard: for the same (epoch, rev), never replace a
		// complete copy with an incomplete one, a longer incomplete copy with a
		// shorter truncated one, or a complete copy with fewer messages unless
		// structure genuinely improves (e.g. recovering from a torn format=0 read).
		var exRev, exLastID, exMsgCount int64
		var exComplete bool
		var exFormat int
		var exLevel *int
		var exEpoch string
		exErr := tx.QueryRowContext(ctx, `
			SELECT c.rev, c.complete, c.last_id, c.msg_count, c.format, cs.level, COALESCE(ss.copy_epoch, '')
			FROM content c
			LEFT JOIN copy_structure cs ON cs.node = c.node AND cs.key = c.key AND cs.gen = c.gen AND cs.rev = c.rev
			LEFT JOIN session_state ss ON ss.node = c.node AND ss.key = c.key
			WHERE c.node = ? AND c.key = ?`, p.node, p.key).Scan(&exRev, &exComplete, &exLastID, &exMsgCount, &exFormat, &exLevel, &exEpoch)
		if exErr == nil && exRev == p.rev && (p.epoch == "" || exEpoch == "" || exEpoch == p.epoch) {
			if !p.complete && (exComplete || lastID < exLastID || msgCount < exMsgCount) {
				return errIncompleteDowngrade
			}
			if exComplete && p.complete && noStructureUpgrade(exFormat, exLevel, p.format, p.level) && (lastID < exLastID || msgCount < exMsgCount) {
				return errIncompleteDowngrade
			}
		} else if exErr != nil && !errors.Is(exErr, sql.ErrNoRows) {
			return exErr
		}
		copyBytes, err := estimateCopyBytes(ctx, tx, p.node, p.key, p.gen)
		if err != nil {
			return err
		}
		if p.monotonicFidelity {
			if _, err := tx.ExecContext(ctx, `
				UPDATE content SET rev = ?, complete = ?, fetched_at = ?, format = ?, last_id = ?, msg_count = ?, prefix_hash = ?, fidelity = MAX(fidelity, ?)
				WHERE node = ? AND key = ? AND gen = ?`,
				p.rev, p.complete, p.now, p.format, lastID, msgCount, prefixHash, p.fidelity, p.node, p.key, p.gen); err != nil {
				return err
			}
		} else {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO content(node, key, gen, rev, complete, fetched_at, format, last_id, msg_count, prefix_hash, fidelity)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
				ON CONFLICT(node, key) DO UPDATE SET gen = excluded.gen, rev = excluded.rev,
				  complete = excluded.complete, fetched_at = excluded.fetched_at, format = excluded.format,
				  last_id = excluded.last_id, msg_count = excluded.msg_count, prefix_hash = excluded.prefix_hash,
				  fidelity = excluded.fidelity`,
				p.node, p.key, p.gen, p.rev, p.complete, p.now, p.format, lastID, msgCount, prefixHash, p.fidelity); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO copy_structure(node,key,gen,rev,level) VALUES(?,?,?,?,?)`, p.node, p.key, p.gen, p.rev, p.level); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO copy_meta(node, key, bytes, last_read_at) VALUES (?, ?, ?, ?)`,
			p.node, p.key, copyBytes, p.now); err != nil {
			return err
		}
	}
	if p.epoch != "" {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch)
			VALUES (?, ?, 0, 0, 0, ?, ?)
			ON CONFLICT(node, key) DO UPDATE SET copy_epoch = excluded.copy_epoch`,
			p.node, p.key, p.epoch, p.epoch); err != nil {
			return err
		}
	}
	if p.dropOtherGens {
		if err := deleteCopyOtherGensInTx(ctx, tx, p.node, p.key, p.gen); err != nil {
			return err
		}
	}
	return nil
}

func deleteCopyAllGensInTx(ctx context.Context, tx *sql.Tx, node, key string) error {
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM chunk_fts WHERE rowid IN (SELECT chunk_id FROM chunk_index WHERE node = ? AND key = ? AND gen <> 0)`,
		node, key); err != nil {
		return err
	}
	for _, table := range []string{"search_files", "chunk_index", "message_chunks"} {
		if _, err := tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE node = ? AND key = ? AND gen <> 0`, node, key); err != nil {
			return err
		}
	}
	return nil
}

func deleteCopyGenInTx(ctx context.Context, tx *sql.Tx, node, key string, gen int64) error {
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM chunk_fts WHERE rowid IN (SELECT chunk_id FROM chunk_index WHERE node = ? AND key = ? AND gen = ?)`,
		node, key, gen); err != nil {
		return err
	}
	for _, table := range []string{"search_files", "chunk_index", "message_chunks"} {
		if _, err := tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE node = ? AND key = ? AND gen = ?`, node, key, gen); err != nil {
			return err
		}
	}
	return nil
}

func deleteCopyOtherGensInTx(ctx context.Context, tx *sql.Tx, node, key string, keepGen int64) error {
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM chunk_fts WHERE rowid IN (SELECT chunk_id FROM chunk_index WHERE node = ? AND key = ? AND gen <> ? AND gen <> 0)`,
		node, key, keepGen); err != nil {
		return err
	}
	for _, table := range []string{"search_files", "chunk_index", "message_chunks"} {
		if _, err := tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE node = ? AND key = ? AND gen <> ? AND gen <> 0`, node, key, keepGen); err != nil {
			return err
		}
	}
	return nil
}

func deleteNodeOrphanedCopiesInTx(ctx context.Context, tx *sql.Tx, node string) error {
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM chunk_fts WHERE rowid IN (
			SELECT chunk_id FROM chunk_index WHERE node = ? AND gen <> 0
			  AND NOT EXISTS (SELECT 1 FROM content c WHERE c.node = chunk_index.node AND c.key = chunk_index.key AND c.gen = chunk_index.gen)
		)`, node); err != nil {
		return err
	}
	for _, table := range []string{"search_files", "chunk_index", "message_chunks"} {
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM `+table+` WHERE node = ? AND gen <> 0
			  AND NOT EXISTS (SELECT 1 FROM content c WHERE c.node = `+table+`.node AND c.key = `+table+`.key AND c.gen = `+table+`.gen)`, node); err != nil {
			return err
		}
	}
	return nil
}

func deleteNodeNonGoneCopiesInTx(ctx context.Context, tx *sql.Tx, node string) error {
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM chunk_fts WHERE rowid IN (
			SELECT chunk_id FROM chunk_index WHERE node = ? AND gen <> 0
			  AND key NOT IN (SELECT key FROM session_state WHERE node = ? AND gone = 1)
		)`, node, node); err != nil {
		return err
	}
	for _, table := range []string{"sessions", "content"} {
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM `+table+` WHERE node = ?
			  AND key NOT IN (SELECT key FROM session_state WHERE node = ? AND gone = 1)`, node, node); err != nil {
			return err
		}
	}
	for _, table := range []string{"search_files", "chunk_index", "message_chunks"} {
		if _, err := tx.ExecContext(ctx, `
			DELETE FROM `+table+` WHERE node = ? AND gen <> 0
			  AND key NOT IN (SELECT key FROM session_state WHERE node = ? AND gone = 1)`, node, node); err != nil {
			return err
		}
	}
	return nil
}

type chunkQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// readChunkMessages streams chunks for (node, key, gen) with last_id > after,
// decompressing one chunk at a time and stopping immediately once limit or
// budget (plus 1 lookahead to set more) is reached.
func readChunkMessages(ctx context.Context, q chunkQuerier, node, key string, gen, after int64, limit, budget int) ([]Message, bool, error) {
	rows, err := q.QueryContext(ctx, `
		SELECT codec, data FROM message_chunks
		WHERE node = ? AND key = ? AND gen = ? AND last_id > ?
		ORDER BY first_id ASC`, node, key, gen, after)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()

	var out []Message
	size := 0
	full := false
	for rows.Next() {
		if full {
			// Every stored chunk has at least 1 message with ID > after,
			// so another chunk immediately confirms more=true without decompressing.
			return out, true, nil
		}
		var codec int
		var data []byte
		if err := rows.Scan(&codec, &data); err != nil {
			return nil, false, err
		}
		msgs, err := decodeChunk(codec, data)
		if err != nil {
			return nil, false, err
		}
		for _, m := range msgs {
			if m.ID <= after {
				continue
			}
			size += MessageSize(m)
			if len(out) == limit || (size > budget && len(out) > 0) {
				return out, true, nil
			}
			out = append(out, m)
			if len(out) == limit {
				// Need one lookahead message or chunk to know whether more=true.
				full = true
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	return out, false, nil
}

// computeCopySummaryInTx returns lastID, msgCount, and (if needHash) the
// rolling prefix_hash across all stored chunks of (node, key, gen).
func computeCopySummaryInTx(ctx context.Context, tx *sql.Tx, node, key string, gen int64, knownHash string) (lastID, msgCount int64, prefixHash string, err error) {
	err = tx.QueryRowContext(ctx, `
		SELECT COALESCE(MAX(last_id), 0), COALESCE(SUM(msg_count), 0)
		FROM message_chunks WHERE node = ? AND key = ? AND gen = ?`,
		node, key, gen).Scan(&lastID, &msgCount)
	if err != nil {
		return 0, 0, "", err
	}
	if msgCount == 0 {
		return 0, 0, "", nil
	}
	if knownHash != "" {
		return lastID, msgCount, knownHash, nil
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT codec, data FROM message_chunks
		WHERE node = ? AND key = ? AND gen = ?
		ORDER BY first_id ASC`, node, key, gen)
	if err != nil {
		return 0, 0, "", err
	}
	defer rows.Close()
	for rows.Next() {
		var codec int
		var data []byte
		if err := rows.Scan(&codec, &data); err != nil {
			return 0, 0, "", err
		}
		msgs, err := decodeChunk(codec, data)
		if err != nil {
			return 0, 0, "", err
		}
		for _, m := range msgs {
			prefixHash = nextPrefixHash(prefixHash, m)
		}
	}
	return lastID, msgCount, prefixHash, rows.Err()
}

// CachedAroundStart uses bounded queries over the covering message_chunks_span
// index (without reading chunk BLOBs or scanning all spans of a huge session)
// to locate the session's first message ID and a starting cursor that
// guarantees at least before messages precede the target id (or the tail window
// when id is past the end of the session).
func (s *Store) CachedAroundStart(ctx context.Context, node, key string, c Cached, id int64, before, after int) (firstID, startAfter int64, err error) {
	return s.chunkAroundStart(ctx, node, key, c.gen, id, before, after)
}

func (s *Store) chunkAroundStart(ctx context.Context, node, key string, gen, id int64, before, after int) (firstID, startAfter int64, err error) {
	err = s.db.QueryRowContext(ctx, `
		SELECT first_id FROM message_chunks
		WHERE node = ? AND key = ? AND gen = ?
		ORDER BY first_id ASC LIMIT 1`, node, key, gen).Scan(&firstID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}

	// Chunks are non-overlapping and strictly ordered by first_id and last_id.
	// Find the first chunk with last_id >= id via O(log N) seeks on first_id.
	var anchorFirst int64
	foundAnchor := false
	var prevFirst, prevLast int64
	err = s.db.QueryRowContext(ctx, `
		SELECT first_id, last_id FROM message_chunks
		WHERE node = ? AND key = ? AND gen = ? AND first_id <= ?
		ORDER BY first_id DESC LIMIT 1`, node, key, gen, id).Scan(&prevFirst, &prevLast)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		// Target id precedes the very first chunk; anchor is chunk 0 (startAfter = 0).
		return firstID, 0, nil
	case err != nil:
		return 0, 0, err
	case prevLast >= id:
		anchorFirst = prevFirst
		foundAnchor = true
	default:
		err = s.db.QueryRowContext(ctx, `
			SELECT first_id FROM message_chunks
			WHERE node = ? AND key = ? AND gen = ? AND first_id > ?
			ORDER BY first_id ASC LIMIT 1`, node, key, gen, id).Scan(&anchorFirst)
		if err == nil {
			foundAnchor = true
		} else if !errors.Is(err, sql.ErrNoRows) {
			return 0, 0, err
		}
	}

	var rows *sql.Rows
	var need int
	if !foundAnchor {
		// Target id is past the end of the copy: retain enough tail messages.
		need = max(1, before+after+1)
		rows, err = s.db.QueryContext(ctx, `
			SELECT last_id, msg_count FROM message_chunks
			WHERE node = ? AND key = ? AND gen = ?
			ORDER BY first_id DESC LIMIT ?`, node, key, gen, need+1)
	} else {
		need = max(0, before)
		rows, err = s.db.QueryContext(ctx, `
			SELECT last_id, msg_count FROM message_chunks
			WHERE node = ? AND key = ? AND gen = ? AND first_id < ?
			ORDER BY first_id DESC LIMIT ?`, node, key, gen, anchorFirst, need+1)
	}
	if err != nil {
		return 0, 0, err
	}
	defer rows.Close()

	have := 0
	for rows.Next() {
		var lastID int64
		var count int
		if err := rows.Scan(&lastID, &count); err != nil {
			return 0, 0, err
		}
		if have >= need {
			startAfter = lastID
			break
		}
		have += count
	}
	if err := rows.Err(); err != nil {
		return 0, 0, err
	}
	return firstID, startAfter, nil
}
