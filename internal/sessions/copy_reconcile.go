package sessions

import (
	"context"
	"database/sql"
	"errors"
	"strings"
)

func msgHasStructure(m Message) bool {
	return m.Kind != "" || len(m.Calls) > 0 || len(m.Artifacts) > 0 || m.CallsDropped > 0 || m.Thinking != "" || m.Usage != nil || m.Model != ""
}

func msgHasLevel2(m Message) bool {
	if m.Usage != nil {
		return true
	}
	for _, c := range m.Calls {
		if len(c.Files) > 0 {
			return true
		}
	}
	return false
}

func effectiveCopyLevel(format int, level *int) int {
	if r := levelRank(level); r >= 0 {
		return r
	}
	if format > 0 {
		return 1
	}
	return 0
}

func inferMessageLevel(m Message, copyLevel int) int {
	if m.Structure > 0 {
		return m.Structure
	}
	if !msgHasStructure(m) {
		return 0
	}
	if msgHasLevel2(m) || copyLevel >= 2 {
		return 2
	}
	return 1
}

func cloneCalls(src []Call) []Call {
	if len(src) == 0 {
		return nil
	}
	dst := make([]Call, len(src))
	copy(dst, src)
	for i := range dst {
		if len(dst[i].Files) > 0 {
			files := make([]File, len(dst[i].Files))
			copy(files, dst[i].Files)
			dst[i].Files = files
		}
	}
	return dst
}

func cloneUsage(u *Usage) *Usage {
	if u == nil {
		return nil
	}
	cp := *u
	return &cp
}

// mergeDegradedMessage reconciles an aligned message (same ID, Role, Time)
// when the incoming copy has lower structure than the already-archived copy.
// Structured fields are retained from oldMsg and Text takes the non-empty
// latest value.
func mergeDegradedMessage(oldMsg, newMsg Message, oldCopyLevel, newCopyLevel int) (merged Message, effLevel int, preserved bool) {
	oldLvl := inferMessageLevel(oldMsg, oldCopyLevel)
	newLvl := inferMessageLevel(newMsg, newCopyLevel)
	if newLvl >= oldLvl {
		return newMsg, newLvl, false
	}

	out := newMsg
	if oldMsg.Text != "" {
		if out.Text == "" ||
			(len(oldMsg.Text) > len(out.Text) && strings.HasPrefix(oldMsg.Text, out.Text)) ||
			(out.Truncated && !oldMsg.Truncated && len(oldMsg.Text) >= len(out.Text)) {
			out.Text = oldMsg.Text
			out.Truncated = oldMsg.Truncated
		}
	}
	if out.Sidechain == "" && oldMsg.Sidechain != "" {
		out.Sidechain = oldMsg.Sidechain
	}

	// Full degradation to plain text (e.g. Wake side table stale or unavailable).
	if newMsg.Kind == "" || newLvl == 0 {
		out.Kind = oldMsg.Kind
		out.Thinking = oldMsg.Thinking
		out.Calls = cloneCalls(oldMsg.Calls)
		out.CallsDropped = oldMsg.CallsDropped
		out.Usage = cloneUsage(oldMsg.Usage)
		out.Model = oldMsg.Model
		out.Structure = oldLvl
		return out, oldLvl, true
	}

	// Partial degradation (e.g. format-2 -> format-1 rollback losing usage/files).
	if out.Usage == nil && oldMsg.Usage != nil {
		out.Usage = cloneUsage(oldMsg.Usage)
	}
	if out.Thinking == "" && oldMsg.Thinking != "" {
		out.Thinking = oldMsg.Thinking
	}
	if out.Model == "" && oldMsg.Model != "" {
		out.Model = oldMsg.Model
	}
	eff := newLvl
	if len(out.Calls) == 0 && len(oldMsg.Calls) > 0 {
		out.Calls = cloneCalls(oldMsg.Calls)
		out.CallsDropped = oldMsg.CallsDropped
		eff = oldLvl
	} else if len(out.Calls) == len(oldMsg.Calls) {
		allMatch := true
		calls := cloneCalls(out.Calls)
		for i := range calls {
			if calls[i].Tool != oldMsg.Calls[i].Tool || calls[i].Call != oldMsg.Calls[i].Call {
				allMatch = false
				break
			}
			if len(calls[i].Files) == 0 && len(oldMsg.Calls[i].Files) > 0 {
				files := make([]File, len(oldMsg.Calls[i].Files))
				copy(files, oldMsg.Calls[i].Files)
				calls[i].Files = files
			}
		}
		if allMatch {
			out.Calls = calls
			eff = oldLvl
		}
	}
	out.Structure = eff
	return out, eff, true
}

// copyChunkReader streams messages of (node, key, gen) one chunk at a time
// without holding an open cursor on Store.db (which has MaxOpenConns(1)).
type copyChunkReader struct {
	store     *Store
	node, key string
	gen       int64
	afterID   int64
	buf       []Message
	pos       int
	eof       bool
}

func newCopyChunkReader(store *Store, node, key string, gen int64) *copyChunkReader {
	return &copyChunkReader{store: store, node: node, key: key, gen: gen}
}

func (r *copyChunkReader) next(ctx context.Context) (Message, bool, error) {
	for r.pos >= len(r.buf) {
		if r.eof {
			return Message{}, false, nil
		}
		var firstID int64
		var codec int
		var data []byte
		err := r.store.db.QueryRowContext(ctx, `
			SELECT first_id, codec, data FROM message_chunks
			WHERE node = ? AND key = ? AND gen = ? AND first_id > ?
			ORDER BY first_id ASC LIMIT 1`,
			r.node, r.key, r.gen, r.afterID).Scan(&firstID, &codec, &data)
		if errors.Is(err, sql.ErrNoRows) {
			r.eof = true
			return Message{}, false, nil
		}
		if err != nil {
			return Message{}, false, err
		}
		msgs, err := decodeChunk(codec, data)
		if err != nil {
			return Message{}, false, err
		}
		r.afterID = firstID
		r.buf = msgs
		r.pos = 0
	}
	m := r.buf[r.pos]
	r.pos++
	return m, true, nil
}

type degradedReconcileResult struct {
	gen        int64
	complete   bool
	format     int
	level      *int
	fidelity   int
	prefixHash string
	rejected   bool
	merged     bool
}

// maybeReconcileDegradedCopy protects an archive node's already-stored
// structured copy against transient source-side structure degradation (such as
// a stale Wake side table falling back to text-only, or a format-2 to format-1
// rollback). It streams old and staged chunks with bounded memory and enforces
// maxCopyBytes on the merged generation:
//   - Aligned messages (same ID, Role, Time) retain their archived structured
//     fields and full text (when incoming text is a truncated prefix).
//   - New tail messages without structure are kept and lower the resulting
//     copy's Format/StructureLevel so recovery can still trigger an upgrade.
//   - Incompatible renumbering (Role/Time conflict, vanished old structured
//     messages) or an empty degraded message set over a structured copy is
//     rejected, preserving the old structured generation untouched.
func (s *Service) maybeReconcileDegradedCopy(
	ctx context.Context,
	node, key, copyEpoch string,
	have Cached, cached bool,
	stagedGen int64, stagedComplete bool,
	newFormat int, newLevel *int, newFidelity int, prefixHash string,
) (degradedReconcileResult, error) {
	passthru := degradedReconcileResult{
		gen:        stagedGen,
		complete:   stagedComplete,
		format:     newFormat,
		level:      newLevel,
		fidelity:   newFidelity,
		prefixHash: prefixHash,
	}
	if !s.Archive || !cached || !have.Complete || copyEpoch == "" || have.Epoch != copyEpoch {
		return passthru, nil
	}
	if strings.HasPrefix(key, "webchat:") && newFidelity >= have.Fidelity {
		return passthru, nil
	}

	haveStructured := have.Format > 0 || levelRank(have.StructureLevel) > 0
	degraded := haveStructured && (have.Format > newFormat || levelRank(have.StructureLevel) > levelRank(newLevel))
	if !degraded && levelRank(newLevel) < supportedStructureLevel && have.MsgCount > 0 {
		// A prior degraded merge may have lowered copy-level Format/Level to 0
		// because of an unstructured tail message while earlier chunks still
		// carry preserved structured messages. Check chunk_index in O(1).
		hasStruct, err := s.Store.copyHasFlag(ctx, node, key, have.gen, flagHasStructured)
		if err != nil {
			return degradedReconcileResult{}, err
		}
		degraded = hasStruct
	}
	if !degraded {
		return passthru, nil
	}

	oldReader := newCopyChunkReader(s.Store, node, key, have.gen)
	newReader := newCopyChunkReader(s.Store, node, key, stagedGen)

	oldMsg, oldOK, err := oldReader.next(ctx)
	if err != nil {
		return degradedReconcileResult{}, err
	}
	if !oldOK {
		return passthru, nil
	}
	newMsg, newOK, err := newReader.next(ctx)
	if err != nil {
		return degradedReconcileResult{}, err
	}
	if !newOK {
		// Empty degraded replacement: reject if the existing copy holds any
		// structured message.
		for oldOK {
			if msgHasStructure(oldMsg) {
				return degradedReconcileResult{rejected: true}, nil
			}
			oldMsg, oldOK, err = oldReader.next(ctx)
			if err != nil {
				return degradedReconcileResult{}, err
			}
		}
		return passthru, nil
	}

	mergedGen := stagedGen + 1
	if err := s.Store.DropStagedCopy(ctx, node, key, mergedGen); err != nil {
		return degradedReconcileResult{}, err
	}
	cleanupMerged := true
	defer func() {
		if cleanupMerged {
			_ = s.Store.DropStagedCopy(context.WithoutCancel(ctx), node, key, mergedGen)
		}
	}()

	oldCopyLevel := effectiveCopyLevel(have.Format, have.StructureLevel)
	newCopyLevel := effectiveCopyLevel(newFormat, newLevel)

	mergedFormat := 1
	hasNonUser := false
	minNonUserLevel := supportedStructureLevel
	anyNewDegraded := false
	preservedAny := false
	missedOldStructured := false
	mergedPrefixHash := ""
	totalSize := 0
	mergedCount := 0
	mergedCutAtMax := false

	var outBuf []encodedMessage
	outBufBytes := 0
	flush := func() error {
		if len(outBuf) == 0 {
			return nil
		}
		if err := s.Store.addEncodedToCopy(ctx, node, key, mergedGen, outBuf); err != nil {
			return err
		}
		outBuf = outBuf[:0]
		outBufBytes = 0
		return nil
	}

	for newOK {
		for oldOK && oldMsg.ID < newMsg.ID {
			if msgHasStructure(oldMsg) {
				missedOldStructured = true
			}
			oldMsg, oldOK, err = oldReader.next(ctx)
			if err != nil {
				return degradedReconcileResult{}, err
			}
		}
		var outMsg Message
		var effLvl int
		var preserved bool
		var isNewDegraded bool
		if oldOK && oldMsg.ID == newMsg.ID {
			if oldMsg.Role != newMsg.Role || oldMsg.Time != newMsg.Time {
				return degradedReconcileResult{rejected: true}, nil
			}
			outMsg, effLvl, preserved = mergeDegradedMessage(oldMsg, newMsg, oldCopyLevel, newCopyLevel)
			oldMsg, oldOK, err = oldReader.next(ctx)
			if err != nil {
				return degradedReconcileResult{}, err
			}
		} else {
			outMsg = newMsg
			effLvl = inferMessageLevel(newMsg, newCopyLevel)
			if effLvl < oldCopyLevel {
				isNewDegraded = true
			}
		}

		if preserved {
			outMsg = clampArchiveMessage(outMsg)
		}
		em, err := encodeMessage(outMsg)
		if err != nil {
			return degradedReconcileResult{}, err
		}
		ms := em.size()
		if totalSize+ms > maxCopyBytes {
			mergedCutAtMax = true
			break
		}
		totalSize += ms
		mergedCount++
		if preserved {
			preservedAny = true
		}
		if isNewDegraded {
			anyNewDegraded = true
		}
		if outMsg.Kind == "" {
			mergedFormat = 0
		}
		if outMsg.Role != "user" {
			if !hasNonUser {
				hasNonUser = true
				minNonUserLevel = effLvl
			} else {
				minNonUserLevel = min(minNonUserLevel, effLvl)
			}
		}
		mergedPrefixHash = nextPrefixHashRaw(mergedPrefixHash, em.raw)
		if len(outBuf) > 0 && (len(outBuf) >= targetChunkMessages || outBufBytes+ms > targetChunkRawBytes) {
			if err := flush(); err != nil {
				return degradedReconcileResult{}, err
			}
		}
		outBuf = append(outBuf, em)
		outBufBytes += ms

		newMsg, newOK, err = newReader.next(ctx)
		if err != nil {
			return degradedReconcileResult{}, err
		}
	}

	if mergedCutAtMax && mergedCount == 0 {
		return degradedReconcileResult{rejected: true}, nil
	}
	if !mergedCutAtMax {
		for oldOK {
			if msgHasStructure(oldMsg) {
				missedOldStructured = true
			}
			oldMsg, oldOK, err = oldReader.next(ctx)
			if err != nil {
				return degradedReconcileResult{}, err
			}
		}
	}
	if missedOldStructured {
		return degradedReconcileResult{rejected: true}, nil
	}
	if !preservedAny {
		return passthru, nil
	}
	if err := flush(); err != nil {
		return degradedReconcileResult{}, err
	}

	var mergedLevel *int
	if hasNonUser {
		v := minNonUserLevel
		mergedLevel = &v
	} else if anyNewDegraded {
		mergedLevel = cloneIntPtr(newLevel)
	} else {
		mergedLevel = cloneIntPtr(have.StructureLevel)
	}

	mergedFidelity := newFidelity
	if preservedAny && !anyNewDegraded && have.Fidelity > mergedFidelity {
		mergedFidelity = have.Fidelity
	}
	mergedComplete := stagedComplete && !mergedCutAtMax

	cleanupMerged = false
	_ = s.Store.DropStagedCopy(context.WithoutCancel(ctx), node, key, stagedGen)
	return degradedReconcileResult{
		gen:        mergedGen,
		complete:   mergedComplete,
		format:     mergedFormat,
		level:      mergedLevel,
		fidelity:   mergedFidelity,
		prefixHash: mergedPrefixHash,
		merged:     true,
	}, nil
}
