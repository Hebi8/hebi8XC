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
	"io"
	"path/filepath"
	"testing"
	"time"
)

func baselineNextPrefixHash(prevHash string, m Message) string {
	raw, _ := json.Marshal(m)
	h := sha256.New()
	h.Write([]byte(prevHash))
	h.Write([]byte{0})
	h.Write(raw)
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return hex.EncodeToString(sum[:16])
}

func TestNextPrefixHashAndChunkEncodingCompatibility(t *testing.T) {
	msgs := []Message{
		{ID: 1, Seq: 1, Role: "user", Time: 1000, Text: "hello world 中文测试"},
		{
			ID: 5, Seq: 2, Role: "assistant", Time: 2000, Kind: "text",
			Text:      "running command with special chars: <>&\"'\n\x00",
			Thinking:  "step by step reasoning",
			Model:     "model-x",
			Sidechain: "sub-1",
			Truncated: true,
			Structure: 2, // json:"-" must stay omitted
			Usage:     &Usage{Input: 120, Output: 45, CacheRead: 10, CacheWrite: 5},
			Calls: []Call{
				{
					Call:   "c1",
					Tool:   "Bash",
					Input:  `{"cmd":"echo hi"}`,
					Output: "hi\n",
					Files:  []File{{Path: "/home/alice/repo/main.go", Op: "change"}},
				},
				{
					Call:      "c2",
					Tool:      "Read",
					Input:     "/home/alice/repo/go.mod",
					Output:    "module example",
					Error:     true,
					Truncated: true,
					Agent:     "codex:child",
					Files:     []File{{Path: "/home/alice/repo/go.mod", Op: "read"}},
				},
			},
			CallsDropped: 1,
		},
		{ID: 10, Seq: 3, Role: "assistant", Time: 0, Text: ""},
	}

	// Baseline rolling hash computed via the pre-refactor formula.
	wantHash := ""
	wantSize := 0
	for _, m := range msgs {
		cm := clampArchiveMessage(m)
		wantHash = baselineNextPrefixHash(wantHash, cm)
		wantSize += MessageSize(cm)
	}

	// Single-page copyIngester.
	ing1 := newCopyIngester(clampArchiveMessage, 0, 0, "")
	items1, err := ing1.ingestPage(msgs)
	if err != nil {
		t.Fatal(err)
	}
	if ing1.prefixHash != wantHash {
		t.Fatalf("copyIngester single-page prefixHash = %q, want %q", ing1.prefixHash, wantHash)
	}
	if ing1.size != wantSize {
		t.Fatalf("copyIngester size = %d, want %d", ing1.size, wantSize)
	}

	// Multi-page copyIngester continuation (resuming from lastID/size/prefixHash).
	ingA := newCopyIngester(clampArchiveMessage, 0, 0, "")
	itemsA, err := ingA.ingestPage(msgs[:1])
	if err != nil {
		t.Fatal(err)
	}
	ingB := newCopyIngester(clampArchiveMessage, ingA.lastID, ingA.size, ingA.prefixHash)
	itemsB, err := ingB.ingestPage(msgs[1:])
	if err != nil {
		t.Fatal(err)
	}
	if ingB.prefixHash != wantHash || ingB.size != wantSize || len(itemsA)+len(itemsB) != len(msgs) {
		t.Fatalf("multi-page ingester mismatch: hash=%q (want %q), size=%d (want %d)", ingB.prefixHash, wantHash, ingB.size, wantSize)
	}

	// Non-increasing ID rejected with errSessionNotForward.
	if _, err := ingB.ingestPage([]Message{{ID: 10, Text: "dup"}}); !errors.Is(err, errSessionNotForward) {
		t.Fatalf("duplicate ID err = %v, want errSessionNotForward", err)
	}

	// encodeChunkRaw must produce byte-identical uncompressed JSON and rawBytes to json.Marshal.
	clamped := make([]Message, len(msgs))
	for i, m := range msgs {
		clamped[i] = clampArchiveMessage(m)
	}
	wantJSON, err := json.Marshal(clamped)
	if err != nil {
		t.Fatal(err)
	}
	zData, rawBytes, err := encodeChunkRaw(items1)
	if err != nil {
		t.Fatal(err)
	}
	if rawBytes != len(wantJSON) {
		t.Fatalf("encodeChunkRaw rawBytes = %d, want %d", rawBytes, len(wantJSON))
	}
	zr, err := zlib.NewReader(bytes.NewReader(zData))
	if err != nil {
		t.Fatal(err)
	}
	gotJSON, err := io.ReadAll(zr)
	zr.Close()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotJSON, wantJSON) {
		t.Fatalf("encodeChunkRaw decompressed JSON differs from json.Marshal:\ngot:  %s\nwant: %s", gotJSON, wantJSON)
	}
}

func TestArchiveSchema4DropsObsoleteTriggersAndPreservesInvariants(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sessions.db")
	now := func() time.Time { return time.Unix(1_700_000_000, 0) }
	st, err := OpenStore(path, now)
	if err != nil {
		t.Fatal(err)
	}
	epBefore, _ := st.Epoch()
	feBefore, _ := st.FeedEpoch()
	if err := st.applyRemote(ctx, "o1", "origin", "ep1", []Change{{
		Rev:     1,
		Session: Session{Key: "codex:t1", Agent: "codex", Title: "T1", CreatedAt: 1000, UpdatedAt: 1000, Messages: 1},
	}}, 1, true, true); err != nil {
		t.Fatal(err)
	}
	gen, err := st.NewCopy(ctx, "o1", "codex:t1")
	if err != nil {
		t.Fatal(err)
	}
	m := Message{ID: 1, Seq: 1, Role: "assistant", Kind: "text", Text: "hello"}
	if err := st.AddToCopy(ctx, "o1", "codex:t1", gen, []Message{m}); err != nil {
		t.Fatal(err)
	}
	lvl := 2
	h := nextPrefixHash("", m)
	if err := st.useCopy(ctx, "o1", "codex:t1", "ep1", gen, 1, true, 1, &lvl, copyFidelityArchive, h, false); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate an archive_schema = '3' store that still carries the obsolete
	// copy_meta_insert and copy_meta_update triggers.
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`
		CREATE TRIGGER copy_meta_insert AFTER INSERT ON content BEGIN
		  DELETE FROM copy_meta WHERE node=new.node AND key=new.key;
		  UPDATE session_state SET copy_epoch='' WHERE node=new.node AND key=new.key;
		END;
		CREATE TRIGGER copy_meta_update AFTER UPDATE ON content BEGIN
		  DELETE FROM copy_meta WHERE node=old.node AND key=old.key;
		  UPDATE session_state SET copy_epoch='' WHERE node=old.node AND key=old.key;
		END;
		UPDATE meta SET v = '3' WHERE k = 'archive_schema';`); err != nil {
		raw.Close()
		t.Fatal(err)
	}
	raw.Close()

	// Reopen: upgrades cleanly to archive_schema = '4', drops obsolete triggers,
	// keeps live invariant triggers, and preserves epochs + prefix_hash.
	st, err = OpenStore(path, now)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	var archVer string
	if err := st.db.QueryRow(`SELECT v FROM meta WHERE k = 'archive_schema'`).Scan(&archVer); err != nil || archVer != "4" {
		t.Fatalf("archive_schema = %q (%v), want 4", archVer, err)
	}
	for _, dropped := range []string{"copy_meta_insert", "copy_meta_update"} {
		var n int
		_ = st.db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type='trigger' AND name=?`, dropped).Scan(&n)
		if n != 0 {
			t.Fatalf("obsolete trigger %s was not dropped", dropped)
		}
	}
	for _, kept := range []string{
		"copy_meta_delete",
		"session_state_archive_rev_insert",
		"session_state_archive_rev_update",
		"session_state_archive_rev_delete",
		"sessions_purged_insert",
		"sessions_purged_update",
		"node_direct_epoch_update",
	} {
		var n int
		_ = st.db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type='trigger' AND name=?`, kept).Scan(&n)
		if n != 1 {
			t.Fatalf("required trigger %s missing (count=%d)", kept, n)
		}
	}
	if ep, _ := st.Epoch(); ep != epBefore {
		t.Fatalf("meta.epoch changed: %q -> %q", epBefore, ep)
	}
	if fe, _ := st.FeedEpoch(); fe != feBefore {
		t.Fatalf("meta.feed_epoch changed: %q -> %q", feBefore, fe)
	}
	if cp, ok, err := st.Cached(ctx, "o1", "codex:t1"); err != nil || !ok || cp.PrefixHash != h || cp.Fidelity != copyFidelityArchive {
		t.Fatalf("existing copy altered by archive_schema 4 migration: cp=%+v ok=%v err=%v", cp, ok, err)
	}
}

type mockAroundSource struct {
	*memSource
	calls []string
}

func (m *mockAroundSource) AroundStart(_ context.Context, key string, id int64, before int) (int64, int64, bool, error) {
	m.calls = append(m.calls, key)
	msgs := m.messages[key]
	if len(msgs) == 0 {
		return 0, 0, false, nil
	}
	firstID := msgs[0].ID
	if id <= firstID {
		return firstID, 0, true, nil
	}
	offset := max(before, 0)
	if id > msgs[len(msgs)-1].ID && offset == 0 {
		offset = 1
	}
	seen := 0
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].ID >= id {
			continue
		}
		if seen == offset {
			return firstID, msgs[i].ID, true, nil
		}
		seen++
	}
	return firstID, 0, true, nil
}

func TestCombinedAroundStartRoutingAndHiddenDuplicate(t *testing.T) {
	wakeSrc := &mockAroundSource{memSource: newSource()}
	acpSrc := &mockAroundSource{memSource: newSource()}
	wakeSrc.put("codex:w1", "Wake", 1000, "w1", "w2", "w3")
	wakeSrc.put("antigravity:dup", "Wake Dup", 1000, "old1", "old2")
	acpSrc.put("antigravity-acp:dup", "ACP Native", 2000, "new1", "new2", "new3")

	comb := &Combined{Wake: wakeSrc, ACP: acpSrc}
	if _, err := comb.Sessions(ctx); err != nil {
		t.Fatal(err)
	}

	// Routes codex:w1 to Wake, antigravity-acp:dup to ACP, and rejects hidden antigravity:dup.
	fID, after, ok, err := comb.AroundStart(ctx, "codex:w1", 3, 1)
	if err != nil || !ok || fID != 1 || after != 1 {
		t.Fatalf("Combined.AroundStart wake = (%d, %d, %v, %v), want (1, 1, true, nil)", fID, after, ok, err)
	}
	fID, after, ok, err = comb.AroundStart(ctx, "antigravity-acp:dup", 3, 1)
	if err != nil || !ok || fID != 1 || after != 1 {
		t.Fatalf("Combined.AroundStart acp = (%d, %d, %v, %v), want (1, 1, true, nil)", fID, after, ok, err)
	}
	if _, _, _, err := comb.AroundStart(ctx, "antigravity:dup", 2, 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Combined.AroundStart hidden duplicate err = %v, want ErrNotFound", err)
	}

	// Through Service.Around (including right after restart before Sessions runs),
	// hidden antigravity:dup is rejected and valid keys seek via AroundStart.
	net := newNetwork(t)
	m := net.machine("o1", "origin")
	m.Source = comb
	m.SyncLocal(ctx)
	if err := m.Store.Close(); err != nil {
		t.Fatal(err)
	}
	m.open("o1", "origin")
	m.Source = &Combined{Wake: wakeSrc, ACP: acpSrc} // fresh Combined, not listed yet

	if _, err := m.Around(ctx, "o1", "antigravity:dup", 1, 1, 1, nil); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Service.Around hidden duplicate after restart err = %v, want ErrNotFound", err)
	}
	rd, err := m.Around(ctx, "o1", "antigravity-acp:dup", 3, 1, 0, nil)
	if err != nil || len(rd.Messages) != 2 || rd.Messages[0].Text != "new2" || rd.Messages[1].Text != "new3" || !rd.HasBefore {
		t.Fatalf("Service.Around ACP via Combined = %+v, %v", rd, err)
	}

	// Fallback when wrapped source does not implement AroundStarter.
	plainComb := &Combined{Wake: newSource(), ACP: newSource()}
	if fID, after, ok, err := plainComb.AroundStart(ctx, "codex:any", 10, 2); err != nil || ok || fID != 0 || after != 0 {
		t.Fatalf("non-AroundStarter fallback = (%d, %d, %v, %v), want (0, 0, false, nil)", fID, after, ok, err)
	}

	// CLI total ownership routing for AroundStart: legacy stays on Wake, new routes to CLI only.
	cliSrc := &mockAroundSource{memSource: newSource()}
	wakeSrc.put("antigravity:legacy1", "Wake Legacy", 1000, "lw1", "lw2", "lw3")
	wakeSrc.put("antigravity:cli1", "Wake Stale Dup", 1000, "dup1")
	cliSrc.put("antigravity:cli1", "CLI Native", 2000, "c1", "c2", "c3", "c4")
	splitComb := &Combined{
		Wake:       wakeSrc,
		ACP:        acpSrc,
		CLI:        cliSrc,
		LegacyWake: map[string]bool{"antigravity:legacy1": true},
	}
	fID, after, ok, err = splitComb.AroundStart(ctx, "antigravity:legacy1", 8, 1)
	if err != nil || !ok || fID != 6 || after != 6 {
		t.Fatalf("split AroundStart legacy = (%d, %d, %v, %v), want (6, 6, true, nil)", fID, after, ok, err)
	}
	fID, after, ok, err = splitComb.AroundStart(ctx, "antigravity:cli1", 4, 1)
	if err != nil || !ok || fID != 1 || after != 2 {
		t.Fatalf("split AroundStart cli = (%d, %d, %v, %v), want (1, 2, true, nil)", fID, after, ok, err)
	}
	// Missing CLI key must NOT fall back to Wake's duplicate.
	cliSrc.remove("antigravity:cli1")
	if fID, after, ok, err := splitComb.AroundStart(ctx, "antigravity:cli1", 1, 1); err != nil || ok || fID != 0 || after != 0 {
		t.Fatalf("deleted CLI AroundStart fell back to Wake: (%d, %d, %v, %v)", fID, after, ok, err)
	}
}
