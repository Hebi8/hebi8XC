package sessions

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
)

type storedWebMsg struct {
	id      int64
	seq     int64
	turnKey string
	raw     []byte
	msg     Message
}

func webMessageStructure(m Message) int {
	if m.Usage != nil {
		return 2
	}
	for _, c := range m.Calls {
		for _, f := range c.Files {
			if f.Path != "" && (f.Op == "change" || f.Op == "delete") {
				return 2
			}
		}
	}
	if m.Kind != "" || m.Thinking != "" || len(m.Calls) > 0 || len(m.Artifacts) > 0 || m.Model != "" {
		return 1
	}
	return 0
}

func loadWebMessages(ctx context.Context, tx *sql.Tx, node, key string) ([]storedWebMsg, error) {
	rows, err := tx.QueryContext(ctx,
		"SELECT id, seq, turn_key, payload FROM webchat_messages WHERE node=? AND key=? ORDER BY id", node, key)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []storedWebMsg
	for rows.Next() {
		var sm storedWebMsg
		if err := rows.Scan(&sm.id, &sm.seq, &sm.turnKey, &sm.raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(sm.raw, &sm.msg); err != nil {
			return nil, err
		}
		sm.msg.Structure = webMessageStructure(sm.msg)
		out = append(out, sm)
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

func encodeWebMsg(m Message, turnKey string) (storedWebMsg, error) {
	m.Structure = webMessageStructure(m)
	raw, err := json.Marshal(m)
	if err != nil {
		return storedWebMsg{}, err
	}
	if len(raw)+1 > maxWebchatMessageBytes {
		return storedWebMsg{}, fmt.Errorf("%w: turn %q (%d bytes > %d)", errWebchatTooLarge, turnKey, len(raw)+1, maxWebchatMessageBytes)
	}
	return storedWebMsg{id: m.ID, seq: m.Seq, turnKey: turnKey, raw: raw, msg: m}, nil
}

func buildSnapshotMessages(req WebchatRequest, existing []storedWebMsg) ([]storedWebMsg, error) {
	incoming := req.Messages
	// Reserve all explicit positive seq values from the authoritative snapshot.
	usedSeq := make(map[int64]bool, len(incoming))
	for _, wm := range incoming {
		if wm.Seq > 0 {
			usedSeq[wm.Seq] = true
		}
	}
	result := make([]storedWebMsg, 0, len(incoming))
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
		m := Message{
			ID: id, Seq: seq, Sidechain: sidechainTag(wm.Sidechain, req.Parent),
			Role: wm.Role, Time: int64(wm.Time), Text: wm.Text,
			Kind: wm.Kind, Thinking: wm.Thinking, Calls: wm.Calls,
			Artifacts: wm.Artifacts, Model: wm.Model,
		}
		sm, err := encodeWebMsg(m, wm.TurnKey)
		if err != nil {
			return nil, err
		}
		result = append(result, sm)
	}
	return result, nil
}
