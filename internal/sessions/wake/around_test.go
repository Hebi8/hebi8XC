package wake_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/sessions"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake/waketest"
)

func newWakeService(t *testing.T, src sessions.Source) *sessions.Service {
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

func TestWakeAroundStartLongSession12000AndEdges(t *testing.T) {
	ctx := context.Background()
	db := waketest.New(t, t.TempDir())

	// 1. Huge session with 12,050 messages (> SearchCandidates = 10,000).
	const total = 12050
	db.Put(waketest.Session{Key: "codex:huge", Agent: "codex", Title: "Huge Session", UpdatedAt: 20_000})
	db.Exec(`
		WITH RECURSIVE cnt(n) AS (
			SELECT 1 UNION ALL SELECT n + 1 FROM cnt WHERE n < ?
		)
		INSERT INTO messages(id, session_key, seq, role, ts, text)
		SELECT n, 'codex:huge', n, CASE WHEN n % 2 = 1 THEN 'user' ELSE 'assistant' END, 1000 + n, 'wake-msg-' || n
		FROM cnt`, total)
	db.Exec(`UPDATE sessions SET message_count = ?, file_size = ?, file_mtime = 20000 WHERE key = 'codex:huge'`, total, total*12)

	// 2. Non-contiguous / gapped IDs session: IDs 100010, 100050, 100100, 100500, 101000.
	db.Put(waketest.Session{Key: "codex:gapped", Agent: "codex", Title: "Gapped IDs", UpdatedAt: 30_000})
	for i, id := range []int64{100010, 100050, 100100, 100500, 101000} {
		db.Exec(`INSERT INTO messages(id, session_key, seq, role, ts, text) VALUES (?, 'codex:gapped', ?, 'assistant', ?, ?)`,
			id, i+1, 30000+i, "gap-msg")
	}
	db.Exec(`UPDATE sessions SET message_count = 5 WHERE key = 'codex:gapped'`)

	// 3. Empty session (0 messages).
	db.Put(waketest.Session{Key: "codex:empty", Agent: "codex", Title: "Empty", UpdatedAt: 40_000})

	idx := wake.Open(db.Path)
	t.Cleanup(idx.Close)
	svc := newWakeService(t, idx)

	// Deep anchor --around 11500 (past SearchCandidates=10,000): must NOT be partial!
	r, err := svc.Around(ctx, "origin", "codex:huge", 11500, 3, 2, nil)
	if err != nil {
		t.Fatalf("Around(11500): %v", err)
	}
	if r.Partial || !r.HasBefore || r.Moved || r.Next != 11502 || len(r.Messages) != 6 {
		t.Fatalf("Around(11500, 3, 2) = partial:%v hasBefore:%v moved:%v next:%d len:%d",
			r.Partial, r.HasBefore, r.Moved, r.Next, len(r.Messages))
	}
	for i, wantID := range []int64{11497, 11498, 11499, 11500, 11501, 11502} {
		if r.Messages[i].ID != wantID {
			t.Fatalf("Around(11500) msg[%d].ID = %d, want %d", i, r.Messages[i].ID, wantID)
		}
	}

	// before == 0, after == 0 at deep anchor 11500.
	r0, err := svc.Around(ctx, "origin", "codex:huge", 11500, 0, 0, nil)
	if err != nil || r0.Partial || !r0.HasBefore || r0.Moved || len(r0.Messages) != 1 || r0.Messages[0].ID != 11500 || r0.Next != 11500 {
		t.Fatalf("Around(11500, 0, 0) = %+v, %v", r0, err)
	}

	// Anchor <= firstID (id = 1): HasBefore == false.
	rFirst, err := svc.Around(ctx, "origin", "codex:huge", 1, 2, 2, nil)
	if err != nil || rFirst.Partial || rFirst.HasBefore || rFirst.Moved || len(rFirst.Messages) != 3 || rFirst.Messages[0].ID != 1 || rFirst.Messages[2].ID != 3 {
		t.Fatalf("Around(1, 2, 2) = partial:%v hasBefore:%v moved:%v len:%d err:%v",
			rFirst.Partial, rFirst.HasBefore, rFirst.Moved, len(rFirst.Messages), err)
	}

	// Anchor > maxID (id = 999999, before=2, after=2): returns last before=2 messages, Partial == false, HasBefore == true, Moved == true.
	rPast, err := svc.Around(ctx, "origin", "codex:huge", 999999, 2, 2, nil)
	if err != nil || rPast.Partial || !rPast.HasBefore || !rPast.Moved || len(rPast.Messages) != 2 || rPast.Messages[0].ID != 12049 || rPast.Messages[1].ID != 12050 {
		t.Fatalf("Around(999999, 2, 2) = partial:%v hasBefore:%v moved:%v len:%d ids=%v err:%v",
			rPast.Partial, rPast.HasBefore, rPast.Moved, len(rPast.Messages), rPast.Messages, err)
	}

	// Anchor > maxID with before == 0, after == 2: falls back to tail of length after+1 = 3.
	rPastTail, err := svc.Around(ctx, "origin", "codex:huge", 999999, 0, 2, nil)
	if err != nil || rPastTail.Partial || !rPastTail.HasBefore || !rPastTail.Moved || len(rPastTail.Messages) != 3 || rPastTail.Messages[0].ID != 12048 || rPastTail.Messages[2].ID != 12050 {
		t.Fatalf("Around(999999, 0, 2) = partial:%v hasBefore:%v moved:%v len:%d err:%v",
			rPastTail.Partial, rPastTail.HasBefore, rPastTail.Moved, len(rPastTail.Messages), err)
	}

	// Anchor > maxID with before == 0, after == 0: returns the single tail message 12050.
	rPast0, err := svc.Around(ctx, "origin", "codex:huge", 999999, 0, 0, nil)
	if err != nil || rPast0.Partial || !rPast0.HasBefore || !rPast0.Moved || len(rPast0.Messages) != 1 || rPast0.Messages[0].ID != 12050 {
		t.Fatalf("Around(999999, 0, 0) = %+v, %v", rPast0, err)
	}
	// Direct AroundStart(id > maxID, before = 0) also leaves the last message reachable.
	fID, startAfter, ok, err := idx.AroundStart(ctx, "codex:huge", 999999, 0)
	if err != nil || !ok || fID != 1 || startAfter != 12049 {
		t.Fatalf("AroundStart(999999, 0) = (%d, %d, %v, %v), want (1, 12049, true, nil)", fID, startAfter, ok, err)
	}

	// Non-contiguous / gapped IDs: anchor 100250 falls in gap before 100500.
	rGap, err := svc.Around(ctx, "origin", "codex:gapped", 100250, 2, 1, nil)
	if err != nil || rGap.Partial || !rGap.HasBefore || !rGap.Moved || len(rGap.Messages) != 4 {
		t.Fatalf("Around(gapped 100250) = partial:%v hasBefore:%v moved:%v len:%d err:%v",
			rGap.Partial, rGap.HasBefore, rGap.Moved, len(rGap.Messages), err)
	}
	for i, wantID := range []int64{100050, 100100, 100500, 101000} {
		if rGap.Messages[i].ID != wantID {
			t.Fatalf("Around(gapped) msg[%d].ID = %d, want %d", i, rGap.Messages[i].ID, wantID)
		}
	}

	// Empty session returns ok=false from AroundStart and empty Messages from Service.Around.
	if fID, after, ok, err := idx.AroundStart(ctx, "codex:empty", 1, 2); err != nil || ok || fID != 0 || after != 0 {
		t.Fatalf("AroundStart(empty) = (%d, %d, %v, %v), want (0, 0, false, nil)", fID, after, ok, err)
	}
	rEmpty, err := svc.Around(ctx, "origin", "codex:empty", 1, 2, 2, nil)
	if err != nil || len(rEmpty.Messages) != 0 || !rEmpty.Moved || rEmpty.HasBefore {
		t.Fatalf("Around(empty) = %+v, %v", rEmpty, err)
	}

	// Missing session returns ErrNotFound.
	if _, _, _, err := idx.AroundStart(ctx, "codex:missing", 1, 2); !errors.Is(err, sessions.ErrNotFound) {
		t.Fatalf("AroundStart(missing) err = %v, want ErrNotFound", err)
	}
}
