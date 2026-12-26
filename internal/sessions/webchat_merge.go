package sessions

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
)

type storedWebTurn struct {
	id      int64
	seq     int64
	turnKey string
	msgHash string
}

type preparedWebMsg struct {
	turn storedWebTurn
	em   encodedMessage
}

func webMsgHash(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func loadWebTurns(ctx context.Context, tx *sql.Tx, node, key string) ([]storedWebTurn, error) {
	rows, err := tx.QueryContext(ctx,
		"SELECT id, seq, turn_key, msg_hash FROM webchat_turns WHERE node=? AND key=? ORDER BY id", node, key)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []storedWebTurn
	for rows.Next() {
		var t storedWebTurn
		if err := rows.Scan(&t.id, &t.seq, &t.turnKey, &t.msgHash); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func nextFreeSeq(after int64, used map[int64]bool) int64 {
	s := after + 1
	for used[s] {
		s++
	}
	return s
}

func buildSnapshotMessages(req WebchatRequest, existing []storedWebTurn) ([]preparedWebMsg, error) {
	incoming := req.Messages
	// Reserve all explicit positive seq values from the authoritative snapshot.
	usedSeq := make(map[int64]bool, len(incoming))
	for _, wm := range incoming {
		if wm.Seq > 0 {
			usedSeq[wm.Seq] = true
		}
	}
	result := make([]preparedWebMsg, 0, len(incoming))
	prefixMatch := true
	var prevID, prevSeq int64
	for i, wm := range incoming {
		var id, seq int64
		if prefixMatch && i < len(existing) && existing[i].turnKey == wm.TurnKey {
			id = existing[i].id
			if wm.Seq > 0 {
				seq = wm.Seq
			} else if existing[i].seq > 0 && !usedSeq[existing[i].seq] {
				seq = existing[i].seq
			} else {
				seq = nextFreeSeq(prevSeq, usedSeq)
			}
		} else {
			prefixMatch = false
			id = prevID + 1
			if wm.Seq > 0 {
				seq = wm.Seq
			} else {
				seq = nextFreeSeq(prevSeq, usedSeq)
			}
		}
		usedSeq[seq] = true
		prevID = id
		prevSeq = max(prevSeq, seq)
		calls, _ := populateCallFiles(wm.Calls, req.ProjectPath)
		m := Message{
			Structure: 2,
			ID:        id,
			Seq:       seq,
			Sidechain: sidechainTag(wm.Sidechain, req.Parent),
			Role:      wm.Role,
			Time:      int64(wm.Time),
			Text:      wm.Text,
			Kind:      wm.Kind,
			Thinking:  wm.Thinking,
			Calls:     calls,
			Artifacts: wm.Artifacts,
			Model:     wm.Model,
		}
		em, err := encodeMessage(m)
		if err != nil {
			return nil, err
		}
		if em.size() > maxWebchatMessageBytes {
			return nil, fmt.Errorf("%w: turn %q (%d bytes > %d)", errWebchatTooLarge, wm.TurnKey, em.size(), maxWebchatMessageBytes)
		}
		result = append(result, preparedWebMsg{
			turn: storedWebTurn{
				id:      id,
				seq:     seq,
				turnKey: wm.TurnKey,
				msgHash: webMsgHash(em.raw),
			},
			em: em,
		})
	}
	return result, nil
}
