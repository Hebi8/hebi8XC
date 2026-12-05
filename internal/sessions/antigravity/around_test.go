package antigravity_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/sessions"
	"github.com/Hebi8/hebi8XC/internal/sessions/antigravity"
	"github.com/Hebi8/hebi8XC/internal/sessions/antigravity/acptest"
)

func newACPService(t *testing.T, src sessions.Source) *sessions.Service {
	t.Helper()
	st, err := sessions.OpenStore(filepath.Join(t.TempDir(), "sessions.db"), func() time.Time { return time.Unix(1_700_000_000, 0) })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	svc := &sessions.Service{
		Self:     sessions.Peer{ID: "o1", Name: "origin"},
		Protocol: 1,
		Store:    st,
		Source:   src,
		Peers:    func() []sessions.Peer { return nil },
		Now:      func() time.Time { return time.Unix(1_700_000_000, 0) },
		Log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	svc.SyncLocal(context.Background())
	return svc
}

func TestACPAroundStartLongSession12000AndEdges(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	dir := filepath.Join(root, "conversations")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}

	// 1. Huge ACP session with 12,050 real messages (> SearchCandidates = 10,000),
	//    inserted in a single transaction for speed.
	const total = 12050
	huge := acptest.New(t, dir, "huge-acp")
	tx, err := huge.SQL.Begin()
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := tx.Prepare(`INSERT INTO steps(idx, step_type, status, metadata, step_payload) VALUES (?, ?, 3, ?, ?)`)
	if err != nil {
		t.Fatal(err)
	}
	for i := range total {
		ms := int64(1_700_000_000_000 + i*100)
		typ, number := 14, uint64(19)
		text := "acp-msg-" + strconv.Itoa(i+1)
		body := acptest.Bytes(2, []byte(text))
		if i%2 == 1 {
			typ, number = 15, 20
			body = acptest.Bytes(1, []byte(text))
		}
		meta := acptest.Join(acptest.Bytes(1, acptest.Timestamp(ms)), acptest.Bytes(8, acptest.Timestamp(ms+50)))
		payload := acptest.Join(acptest.Int(1, uint64(typ)), acptest.Bytes(5, meta), acptest.Bytes(number, body))
		if _, err := stmt.Exec(int64(i), typ, meta, payload); err != nil {
			t.Fatal(err)
		}
	}
	stmt.Close()
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// 2. Sparse ACP session with empty steps, non-message steps, and a tool-only
	//    step (empty text, Calls from transcript.jsonl).
	sparse := acptest.New(t, dir, "sparse-acp")
	// idx 0: empty step_type 14 (must be skipped!)
	sparse.Put(0, "user", "", "", "", 1000)
	// idx 1: non-message step_type 99 (skipped)
	sparse.Exec(`INSERT INTO steps(idx, step_type, status, metadata, step_payload) VALUES (1, 99, 3, X'', X'')`)
	// idx 2 -> ID 3 (firstID = 3)
	sparse.Put(2, "user", "first real", "", "", 2000)
	// idx 4 -> ID 5 (tool-only assistant step with empty text, call from transcript)
	sparse.Put(4, "assistant", "", "", "", 3000)
	// idx 7 -> ID 8
	sparse.Put(7, "assistant", "third real", "", "", 4000)
	// idx 9 -> ID 10
	sparse.Put(9, "user", "fourth real", "", "", 5000)
	sparse.Transcript(map[string]any{
		"step_index": 4,
		"type":       "PLANNER_RESPONSE",
		"tool_calls": []map[string]any{{"id": "call-1", "name": "run_command", "args": map[string]any{"cmd": "ls"}}},
	})

	// 3. Empty ACP session (no real messages).
	empty := acptest.New(t, dir, "empty-acp")
	empty.Put(0, "user", "", "", "", 1000)

	idx := antigravity.Open(dir)
	svc := newACPService(t, idx)

	// Deep anchor --around 11500 (idx 11499, past SearchCandidates=10,000): must NOT be partial!
	r, err := svc.Around(ctx, "origin", "antigravity-acp:huge-acp", 11500, 3, 2, nil)
	if err != nil {
		t.Fatalf("Around(11500): %v", err)
	}
	if r.Partial || !r.HasBefore || r.Moved || r.Next != 11502 || len(r.Messages) != 6 {
		t.Fatalf("ACP Around(11500, 3, 2) = partial:%v hasBefore:%v moved:%v next:%d len:%d",
			r.Partial, r.HasBefore, r.Moved, r.Next, len(r.Messages))
	}
	for i, wantID := range []int64{11497, 11498, 11499, 11500, 11501, 11502} {
		if r.Messages[i].ID != wantID {
			t.Fatalf("ACP Around(11500) msg[%d].ID = %d, want %d", i, r.Messages[i].ID, wantID)
		}
	}

	// before == 0, after == 0 at deep anchor 11500.
	r0, err := svc.Around(ctx, "origin", "antigravity-acp:huge-acp", 11500, 0, 0, nil)
	if err != nil || r0.Partial || !r0.HasBefore || r0.Moved || len(r0.Messages) != 1 || r0.Messages[0].ID != 11500 || r0.Next != 11500 {
		t.Fatalf("ACP Around(11500, 0, 0) = %+v, %v", r0, err)
	}

	// Anchor > maxID (id = 999999, before=2, after=2): returns last before=2 messages, Partial == false, HasBefore == true, Moved == true.
	rPast, err := svc.Around(ctx, "origin", "antigravity-acp:huge-acp", 999999, 2, 2, nil)
	if err != nil || rPast.Partial || !rPast.HasBefore || !rPast.Moved || len(rPast.Messages) != 2 || rPast.Messages[0].ID != 12049 || rPast.Messages[1].ID != 12050 {
		t.Fatalf("ACP Around(999999, 2, 2) = partial:%v hasBefore:%v moved:%v len:%d err:%v",
			rPast.Partial, rPast.HasBefore, rPast.Moved, len(rPast.Messages), err)
	}

	// Anchor > maxID with before == 0, after == 2: falls back to tail of length after+1 = 3.
	rPastTail, err := svc.Around(ctx, "origin", "antigravity-acp:huge-acp", 999999, 0, 2, nil)
	if err != nil || rPastTail.Partial || !rPastTail.HasBefore || !rPastTail.Moved || len(rPastTail.Messages) != 3 || rPastTail.Messages[0].ID != 12048 || rPastTail.Messages[2].ID != 12050 {
		t.Fatalf("ACP Around(999999, 0, 2) = partial:%v hasBefore:%v moved:%v len:%d err:%v",
			rPastTail.Partial, rPastTail.HasBefore, rPastTail.Moved, len(rPastTail.Messages), err)
	}

	// Direct AroundStart(id > maxID, before = 0) leaves last message 12050 reachable.
	fID, startAfter, ok, err := idx.AroundStart(ctx, "antigravity-acp:huge-acp", 999999, 0)
	if err != nil || !ok || fID != 1 || startAfter != 12049 {
		t.Fatalf("ACP AroundStart(999999, 0) = (%d, %d, %v, %v), want (1, 12049, true, nil)", fID, startAfter, ok, err)
	}

	// Sparse session with empty steps + tool-only step (ID 5): anchor ID 8 with before=1, after=1 -> [5, 8, 10], HasBefore=true (firstID=3).
	rSparse, err := svc.Around(ctx, "origin", "antigravity-acp:sparse-acp", 8, 1, 1, nil)
	if err != nil || rSparse.Partial || !rSparse.HasBefore || rSparse.Moved || len(rSparse.Messages) != 3 {
		t.Fatalf("ACP Around(sparse, 8, 1, 1) = partial:%v hasBefore:%v moved:%v len:%d err:%v",
			rSparse.Partial, rSparse.HasBefore, rSparse.Moved, len(rSparse.Messages), err)
	}
	for i, wantID := range []int64{5, 8, 10} {
		if rSparse.Messages[i].ID != wantID {
			t.Fatalf("ACP sparse msg[%d].ID = %d, want %d", i, rSparse.Messages[i].ID, wantID)
		}
	}
	if len(rSparse.Messages[0].Calls) != 1 || rSparse.Messages[0].Calls[0].Tool != "run_command" {
		t.Fatalf("tool-only step ID 5 lost call: %+v", rSparse.Messages[0])
	}

	// Sparse session anchor <= firstID (id = 1 < 3): HasBefore == false, Moved == true.
	rSpFirst, err := svc.Around(ctx, "origin", "antigravity-acp:sparse-acp", 1, 1, 1, nil)
	if err != nil || rSpFirst.HasBefore || !rSpFirst.Moved || len(rSpFirst.Messages) != 2 || rSpFirst.Messages[0].ID != 3 || rSpFirst.Messages[1].ID != 5 {
		t.Fatalf("ACP Around(sparse, 1, 1, 1) = %+v, %v", rSpFirst, err)
	}

	// Empty session returns ok=false.
	if fID, after, ok, err := idx.AroundStart(ctx, "antigravity-acp:empty-acp", 1, 2); err != nil || ok || fID != 0 || after != 0 {
		t.Fatalf("ACP AroundStart(empty) = (%d, %d, %v, %v), want (0, 0, false, nil)", fID, after, ok, err)
	}

	// Missing and invalid keys return ErrNotFound.
	for _, bad := range []string{"antigravity-acp:missing", "antigravity-acp:../escape", "codex:wrong-prefix"} {
		if _, _, _, err := idx.AroundStart(ctx, bad, 1, 2); !errors.Is(err, sessions.ErrNotFound) {
			t.Fatalf("ACP AroundStart(%q) err = %v, want ErrNotFound", bad, err)
		}
	}
}
