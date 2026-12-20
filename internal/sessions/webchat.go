package sessions

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strings"
	"unicode/utf8"
)

// Each revision is immutable. A newer body keeps its original pagination ID.
// The feed and its backing rows are committed together, including on purge.
const webSchema = `
CREATE TABLE IF NOT EXISTS web_events(
 node TEXT NOT NULL, key TEXT NOT NULL, item TEXT NOT NULL, version INTEGER NOT NULL,
 id INTEGER NOT NULL, payload BLOB NOT NULL,
 PRIMARY KEY(node,key,item,version), UNIQUE(node,key,id,version)
) WITHOUT ROWID;`

type WebIndex struct {
	store *Store
	node  string
}

func NewWebIndex(store *Store, node string) *WebIndex { return &WebIndex{store, node} }

func (w *WebIndex) Sessions(ctx context.Context) ([]Session, error) {
	rows, err := w.store.db.QueryContext(ctx, "SELECT "+sessionColumns+" FROM sessions WHERE node=? AND key GLOB 'webchat:*' AND deleted=0", w.node)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Session
	for rows.Next() {
		sess, err := scanSession(rows.Scan)
		if err != nil {
			return nil, err
		}
		out = append(out, sess)
	}
	return out, rows.Err()
}

// WebOrigin keeps capture time separate from an unknown occurrence time.
// The optional field is absent on existing agent messages and older peers.
type WebOrigin struct {
	ID       string `json:"id"`
	Version  int64  `json:"version"`
	Kind     string `json:"kind"`
	Origin   string `json:"origin"`
	Task     string `json:"task,omitempty"`
	Observed int64  `json:"observed_ms"`
	Legacy   string `json:"legacy,omitempty"`
}

type webEvent struct {
	WebOrigin
	Text     string `json:"text"`
	Occurred int64  `json:"occurred_ms,omitempty"`
}

type webBatch struct {
	Node   string     `json:"node_id"`
	Key    string     `json:"key"`
	Events []webEvent `json:"events"`
}

type webReceipt struct {
	Node    string `json:"node_id"`
	Key     string `json:"key"`
	Rev     int64  `json:"rev"`
	Count   int    `json:"count"`
	Changed int    `json:"changed"`
}

var (
	webKey          = regexp.MustCompile(`^webchat:[0-9a-f]{64}$`)
	webID           = regexp.MustCompile(`^[0-9a-f]{64}$`)
	webLegacy       = regexp.MustCompile(`^jsonl://[a-z0-9._/-]+#L[1-9][0-9]*$`)
	errWebConflict  = errors.New("webchat revision conflict")
	errWebForgotten = errors.New("webchat was forgotten")
)

func (e webEvent) valid() bool {
	if !webID.MatchString(e.ID) || e.Version < 1 || e.Observed <= 0 || e.Occurred < 0 || strings.TrimSpace(e.Text) == "" || utf8.RuneCountInString(e.Text) > MaxText {
		return false
	}
	if e.Legacy != "" && (len(e.Legacy) > 1024 || !webLegacy.MatchString(e.Legacy)) {
		return false
	}
	if e.Origin != "web" && e.Origin != "native" {
		return false
	}
	switch e.Kind {
	case "user":
		return e.Origin == "web" && e.Task == ""
	case "assistant", "prompt":
		return e.Task == ""
	case "step", "tool", "result", "permission", "approved", "denied", "error", "retry", "artifact", "receipt", "gap":
		return webID.MatchString(e.Task)
	}
	return false
}

func (w *WebIndex) Messages(ctx context.Context, key string, after int64, limit, budget int) ([]Message, bool, error) {
	rows, err := w.store.db.QueryContext(ctx, `SELECT id,payload FROM web_events e
 WHERE node=? AND key=? AND id>? AND NOT EXISTS (
   SELECT 1 FROM web_events newer WHERE newer.node=e.node AND newer.key=e.key AND newer.item=e.item AND newer.version>e.version
 ) ORDER BY id LIMIT ?`, w.node, key, after, limit+1)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var out []Message
	for rows.Next() {
		if len(out) == limit {
			return out, true, nil
		}
		var id int64
		var raw []byte
		if err := rows.Scan(&id, &raw); err != nil {
			return nil, false, err
		}
		var e webEvent
		if err = json.Unmarshal(raw, &e); err != nil {
			return nil, false, err
		}
		m := Message{ID: id, Seq: id - 1, Role: e.Kind, Kind: "text", Text: e.Text, Time: e.Occurred, Structure: 1}
		m.Web = &e.WebOrigin
		if e.Kind != "user" && e.Kind != "assistant" {
			m.Role, m.Kind = "system", "meta"
		}
		budget -= MessageSize(m)
		if len(out) > 0 && budget < 0 {
			return out, true, nil
		}
		out = append(out, m)
	}
	return out, false, rows.Err()
}

// This is a private control route only. Pin the owner even across socket
// replacement. A producer never chooses the owner of another node's feed.
func (s *Service) receiveWebchat(w http.ResponseWriter, r *http.Request) {
	var b webBatch
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<20))
	dec.DisallowUnknownFields()
	if dec.Decode(&b) != nil || dec.Decode(new(any)) != io.EOF || b.Node != s.Self.ID || !webKey.MatchString(b.Key) || len(b.Events) == 0 || len(b.Events) > MaxPage {
		http.Error(w, "invalid webchat batch or owner", 400)
		return
	}
	for _, e := range b.Events {
		if !e.valid() {
			http.Error(w, "invalid webchat event", 400)
			return
		}
	}
	receipt, err := s.Store.ingestWebchat(r.Context(), b)
	switch {
	case errors.Is(err, errWebForgotten):
		http.Error(w, err.Error(), http.StatusGone)
	case errors.Is(err, errWebConflict):
		http.Error(w, err.Error(), http.StatusConflict)
	case err != nil:
		http.Error(w, "webchat commit failed", 500)
	default:
		answer(w, receipt, nil)
	}
}

func (s *Store) ingestWebchat(ctx context.Context, b webBatch) (webReceipt, error) {
	// Serialize with the index snapshot used by RefreshLocal and Export.
	s.exportMu.Lock()
	defer s.exportMu.Unlock()
	ack := webReceipt{Node: b.Node, Key: b.Key, Count: len(b.Events)}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ack, err
	}
	defer tx.Rollback()
	var gone bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM session_state WHERE node=? AND key=? AND (purged=1 OR pending_forget=1))`, b.Node, b.Key).Scan(&gone); err != nil {
		return ack, err
	}
	if gone {
		return ack, errWebForgotten
	}
	row := tx.QueryRowContext(ctx, "SELECT "+sessionColumns+",rev FROM sessions WHERE node=? AND key=?", b.Node, b.Key)
	sess, err := scanSession(row.Scan, &ack.Rev)
	if errors.Is(err, sql.ErrNoRows) {
		sess = Session{
			Key: b.Key, Agent: "webchat", App: "webchat", Reader: "webchat",
			Title: "Web chat " + b.Key[len(b.Key)-8:], CreatedAt: s.now().UnixMilli(), Structure: 1,
		}
	} else if err != nil {
		return ack, err
	}
	for _, e := range b.Events {
		id := sess.Messages + 1
		var data []byte
		err = tx.QueryRowContext(ctx, `SELECT id,payload FROM web_events WHERE node=? AND key=? AND item=? ORDER BY version DESC LIMIT 1`, b.Node, b.Key, e.ID).Scan(&id, &data)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			if e.Version != 1 {
				return ack, errWebConflict
			}
			sess.Messages++
		case err != nil:
			return ack, err
		default:
			var prev webEvent
			if err = json.Unmarshal(data, &prev); err != nil {
				return ack, err
			}
			if prev.Kind != e.Kind || prev.Task != e.Task {
				return ack, errWebConflict
			}
			if e.Version < prev.Version {
				continue
			}
			if e.Version == prev.Version {
				if prev.Text != e.Text {
					return ack, errWebConflict
				}
				continue
			}
			if e.Version != prev.Version+1 {
				return ack, errWebConflict
			}
			if prev.Legacy != "" {
				e.Legacy = prev.Legacy
			}
			if prev.Occurred != 0 {
				e.Occurred = prev.Occurred
			}
		}
		data, err = json.Marshal(e)
		if err != nil {
			return ack, err
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO web_events(node,key,item,version,id,payload) VALUES(?,?,?,?,?,?)", b.Node, b.Key, e.ID, e.Version, id, data); err != nil {
			return ack, err
		}
		ack.Changed++
	}
	if ack.Changed > 0 {
		sess.UpdatedAt = max(sess.UpdatedAt+1, s.now().UnixMilli())
		if err = tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(rev),0)+1 FROM sessions WHERE node=?", b.Node).Scan(&ack.Rev); err != nil {
			return ack, err
		}
		if err = upsert(ctx, tx, b.Node, sess, ack.Rev, fingerprint(sess)); err != nil {
			return ack, err
		}
	}
	return ack, tx.Commit()
}
