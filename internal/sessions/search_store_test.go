package sessions

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func explainQueryPlan(t *testing.T, db *sql.DB, query string, args ...any) string {
	t.Helper()
	rows, err := db.Query("EXPLAIN QUERY PLAN "+query, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var parts []string
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			t.Fatal(err)
		}
		parts = append(parts, detail)
	}
	return strings.Join(parts, " | ")
}

func TestChunkFTSSearchComprehensive(t *testing.T) {
	net := newNetwork(t)
	desk, laptop, arch := net.machine("d1", "desk"), net.machine("l1", "laptop"), net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	texts := make([]string, 45)
	for i := range texts {
		texts[i] = fmt.Sprintf("body line %02d", i+1)
	}
	desk.src.putStructured("codex:rich", "Rich Archive", 50000, texts...)
	for i := range desk.src.messages["codex:rich"] {
		desk.src.messages["codex:rich"][i].Time = int64(10000 + (i+1)*100)
	}
	desk.src.messages["codex:rich"][4].Thinking = "deeply pondering 猫 部署 js q"
	out50k := strings.Repeat("A", 48<<10) + "ARCHIVE_64K_TAIL_SENTINEL"
	out70k := strings.Repeat("B", 63<<10) + "WITHIN_64K_OK" + strings.Repeat("C", 4<<10) + "BEYOND_64K_CLAMPED"
	desk.src.messages["codex:rich"][34].Calls = []Call{
		{Call: "c0", Tool: "Bash", Input: "run_big_output", Output: out50k, Files: []File{{Path: `C:\Work\Repo\pkg\store.go`, Op: "change"}}},
		{Call: "c1", Tool: "Bash", Input: "run_70k", Output: out70k, Error: true},
		{Call: "c2", Tool: "Read", Input: "git diff -z", Output: "alpha\x00omega", Files: []File{{Path: "/home/alice/repo/dir/", Op: "read"}}},
	}

	desk.src.putStructured("codex:inter1", "Inter 1", 40000, "shared_token early", "shared_token newest")
	desk.src.messages["codex:inter1"][0].Time = 11000
	desk.src.messages["codex:inter1"][1].Time = 30000
	desk.src.putStructured("codex:inter2", "Inter 2", 45000, "shared_token mid")
	desk.src.messages["codex:inter2"][0].Time = 20000

	desk.Round(ctx)

	// 0. EXPLAIN QUERY PLAN drives chunk_index via chunk_fts + INTEGER PRIMARY KEY.
	wantGrams := queryGrams(SearchQuery{Terms: []string{"ARCHIVE_64K_TAIL_SENTINEL"}})
	planText := explainQueryPlan(t, arch.Store.db,
		`SELECT chunk_id, key, gen, first_id, min_ts, max_ts, flags FROM chunk_index WHERE chunk_id IN (SELECT rowid FROM chunk_fts WHERE chunk_fts MATCH ?) AND +node = ?`,
		strings.Join(wantGrams, " AND "), "d1")
	if !strings.Contains(planText, "chunk_fts") || !strings.Contains(planText, "INTEGER PRIMARY KEY") {
		t.Fatalf("unexpected chunk_fts query plan: %s", planText)
	}

	// 1-2. 50 KiB call output searchable; 64 KiB cap enforced.
	if r, held, err := arch.Store.SearchArchive(ctx, "d1", SearchQuery{Terms: []string{"ARCHIVE_64K_TAIL_SENTINEL"}, Limit: 10}, false); err != nil || !held || r.Partial || len(r.Hits) != 1 || r.Hits[0].ID != 35 || r.Hits[0].Call == nil || *r.Hits[0].Call != 0 {
		t.Fatalf("50 KiB archive output search = %+v held=%v err=%v", r, held, err)
	}
	if r, _, err := arch.Store.SearchArchive(ctx, "d1", SearchQuery{Terms: []string{"WITHIN_64K_OK"}, Errors: true, Limit: 10}, false); err != nil || len(r.Hits) != 1 || r.Hits[0].Call == nil || *r.Hits[0].Call != 1 {
		t.Fatalf("within 64 KiB search = %+v err=%v", r, err)
	}
	if r, _, err := arch.Store.SearchArchive(ctx, "d1", SearchQuery{Terms: []string{"BEYOND_64K_CLAMPED"}, Limit: 10}, false); err != nil || len(r.Hits) != 0 {
		t.Fatalf("beyond 64 KiB should not match = %+v err=%v", r, err)
	}

	// 3-4. Short CJK/ASCII in thinking + embedded NUL byte isolation.
	for _, term := range []string{"猫", "部署", "js", "q"} {
		if r, _, err := arch.Store.SearchArchive(ctx, "d1", SearchQuery{Terms: []string{term}, Limit: 10}, false); err != nil || len(r.Hits) != 1 || r.Hits[0].ID != 5 {
			t.Fatalf("short/CJK term %q = %+v err=%v", term, r, err)
		}
	}
	if r, _, err := arch.Store.SearchArchive(ctx, "d1", SearchQuery{Terms: []string{"omega"}, Tool: "Read", Limit: 10}, false); err != nil || len(r.Hits) != 1 || r.Hits[0].ID != 35 {
		t.Fatalf("NUL omega = %+v err=%v", r, err)
	}
	if r, _, err := arch.Store.SearchArchive(ctx, "d1", SearchQuery{Terms: []string{"alphaomega"}, Limit: 10}, false); err != nil || len(r.Hits) != 0 {
		t.Fatalf("NUL bridge false match = %+v err=%v", r, err)
	}

	// 5. File path matching variants.
	for _, tc := range []struct {
		file, op string
		want     int
	}{
		{`././c:\Work\Repo\pkg\store.go`, "change", 1},
		{"pkg/store.go", "change", 1},
		{"store.go", "", 1},
		{"xstore.go", "", 0},
		{"dir/", "read", 1},
		{"", "read", 1},
	} {
		q := SearchQuery{File: tc.file, Op: tc.op, Limit: 10}
		q.Validate()
		if r, _, err := arch.Store.SearchArchive(ctx, "d1", q, false); err != nil || len(r.Hits) != tc.want {
			t.Fatalf("file=%q op=%q: got %d hits (%+v), want %d (err=%v)", tc.file, tc.op, len(r.Hits), r, tc.want, err)
		}
	}

	// 6-7. Interleaved flat newest-first & grouped by UpdatedAt.
	if r, _, err := arch.Store.SearchArchive(ctx, "d1", SearchQuery{Terms: []string{"shared_token"}, Limit: 2}, false); err != nil || !r.More || len(r.Hits) != 2 || r.Hits[0].Time != 30000 || r.Hits[1].Time != 20000 {
		t.Fatalf("interleaved top-2 = %+v err=%v", r, err)
	}
	if rg, _, err := arch.Store.SearchArchive(ctx, "d1", SearchQuery{Terms: []string{"shared_token"}, BySession: true, Limit: 1}, false); err != nil || !rg.More || len(rg.Sessions) != 1 || rg.Sessions[0].Key != "codex:inter2" || rg.Sessions[0].Hits != 1 {
		t.Fatalf("grouped top-1 = %+v err=%v", rg, err)
	}

	// 8. Light node fetching from archive preserves full 50 KiB call output.
	desk.online = false
	laptop.Round(ctx)
	if msgs, rd, err := laptop.readAll("desk", "codex:rich", 50); err != nil || rd.From != "archive" || len(msgs) != 45 {
		t.Fatalf("laptop read from archive: len=%d from=%q err=%v", len(msgs), rd.From, err)
	}
	if lr, _, err := laptop.Store.SearchCopies(ctx, "d1", SearchQuery{Terms: []string{"ARCHIVE_64K_TAIL_SENTINEL"}, Limit: 10}); err != nil || len(lr.Hits) != 1 || lr.Hits[0].ID != 35 {
		t.Fatalf("light node 50 KiB copy search = %+v err=%v", lr, err)
	}

	// 9. Boundary-chunk MissingReason precision.
	desk.online = true
	desk.src.putStructured("codex:bound", "Boundary", 12000, "old plain", "new structured")
	desk.src.messages["codex:bound"][0].Time = 10500
	desk.src.messages["codex:bound"][0].Kind = ""
	desk.src.messages["codex:bound"][0].Structure = 0
	desk.src.messages["codex:bound"][1].Time = 11500
	desk.src.messages["codex:bound"][1].Calls = []Call{{Call: "cb", Tool: "Bash", Input: "ok"}}
	sb := desk.src.sessions["codex:bound"]
	sb.CreatedAt = 10000
	desk.src.sessions["codex:bound"] = sb
	desk.Round(ctx)

	if rAfter, _, err := arch.Store.SearchArchive(ctx, "d1", SearchQuery{Tool: "Bash", Since: 11000, Until: 12000, Project: "proj", Limit: 10}, false); err != nil || rAfter.Partial {
		t.Fatalf("boundary Since=11000 should not be partial: %+v err=%v", rAfter, err)
	}
	if rSpan, _, err := arch.Store.SearchArchive(ctx, "d1", SearchQuery{Tool: "Bash", Since: 10000, Until: 12000, Project: "proj", Limit: 10}, false); err != nil || !rSpan.Partial || !strings.Contains(rSpan.Note, "message structure unavailable in 1 matching session(s)") {
		t.Fatalf("boundary Since=10000 should report missing structure: %+v err=%v", rSpan, err)
	}
}

func TestHonestCopyMetaAndCachedAroundMultiChunk(t *testing.T) {
	desk, laptop, net := pair(t)

	texts := make([]string, 200)
	for i := range texts {
		texts[i] = fmt.Sprintf("chunked message %03d", i+1)
	}
	desk.src.putStructured("codex:long", "Long Multi-Chunk", 50000, texts...)
	for i := range desk.src.messages["codex:long"] {
		m := &desk.src.messages["codex:long"][i]
		m.Time = int64(1000 + (i+1)*10)
		if (i+1)%10 == 0 {
			m.Calls = []Call{{
				Call: fmt.Sprintf("c%d", i+1), Tool: "edit", Input: "patch",
				Files: []File{{Path: fmt.Sprintf("/home/alice/repo/file_%03d.go", i+1), Op: "change"}},
			}}
		}
	}
	net.sync()

	if got, _, err := laptop.readAll("desk", "codex:long", 500); err != nil || len(got) != 200 {
		t.Fatalf("readAll 200 msgs: len=%d err=%v", len(got), err)
	}

	storedMetaBytes := laptop.queryInt(`SELECT bytes FROM copy_meta WHERE node='d1' AND key='codex:long'`)
	if chunkCount := laptop.queryInt(`SELECT count(*) FROM chunk_index WHERE node='d1' AND key='codex:long'`); chunkCount != 7 {
		t.Fatalf("chunk_index count = %d, want 7", chunkCount)
	}
	exactFormula := laptop.queryInt(`
		SELECT COALESCE((SELECT SUM(length(data) + 64) FROM message_chunks WHERE node='d1' AND key='codex:long'), 0)
		     + COALESCE((SELECT SUM(gram_count * 2 + 64) FROM chunk_index WHERE node='d1' AND key='codex:long'), 0)
		     + COALESCE((SELECT COUNT(*) * 80 FROM search_files WHERE node='d1' AND key='codex:long'), 0)`)
	if storedMetaBytes != exactFormula || storedMetaBytes <= 0 {
		t.Fatalf("copy_meta.bytes = %d, exactFormula = %d", storedMetaBytes, exactFormula)
	}

	desk.online = false
	for _, tc := range []struct {
		name      string
		id        int64
		before    int
		after     int
		wantFirst int64
		wantLast  int64
		hasBefore bool
		moved     bool
		wantNext  int64
	}{
		{"near-start", 3, 5, 2, 1, 5, false, false, 5},
		{"middle-chunk", 150, 8, 2, 142, 152, true, false, 152},
		{"middle-multi-chunk-before", 150, 40, 2, 110, 152, true, false, 152},
		{"middle-before0", 150, 0, 0, 150, 150, true, false, 150},
		{"near-end", 199, 3, 5, 196, 200, true, false, 0},
		{"past-end", 999, 2, 1, 199, 200, true, true, 0},
		{"past-end-before0", 999, 0, 0, 200, 200, true, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rd, err := laptop.Around(ctx, "desk", "codex:long", tc.id, tc.before, tc.after, nil)
			if err != nil {
				t.Fatalf("Around error: %v", err)
			}
			if len(rd.Messages) == 0 || rd.Messages[0].ID != tc.wantFirst || rd.Messages[len(rd.Messages)-1].ID != tc.wantLast ||
				rd.HasBefore != tc.hasBefore || rd.Moved != tc.moved || rd.Next != tc.wantNext {
				t.Fatalf("Around(%d,%d,%d) = first:%d last:%d hasBefore:%v moved:%v next:%d, want %+v",
					tc.id, tc.before, tc.after, rd.Messages[0].ID, rd.Messages[len(rd.Messages)-1].ID, rd.HasBefore, rd.Moved, rd.Next, tc)
			}
		})
	}

	freed, evicted, err := laptop.Store.EvictOneCopy(ctx, "d1", "codex:long")
	if err != nil || !evicted || freed != exactFormula {
		t.Fatalf("EvictOneCopy = freed:%d evicted:%v err:%v (want %d)", freed, evicted, err, exactFormula)
	}
	left := laptop.queryInt(`
		SELECT (SELECT count(*) FROM message_chunks) + (SELECT count(*) FROM chunk_index) +
		       (SELECT count(*) FROM search_files) + (SELECT count(*) FROM copy_meta)`)
	evictGrams := strings.Join(queryGrams(SearchQuery{Terms: []string{"chunked message 150"}}), " AND ")
	if left != 0 || laptop.queryInt(`SELECT count(*) FROM chunk_fts WHERE chunk_fts MATCH ?`, evictGrams) != 0 {
		t.Fatalf("eviction left rows=%d or stale FTS hits", left)
	}
}

func TestChunkFTSUnicodeExpansionAndLongQuerySampling(t *testing.T) {
	desk, laptop, net := pair(t)

	var longBuf strings.Builder
	for i := range 35 {
		fmt.Fprintf(&longBuf, "w%02d_%c%c%c ", i, 'a'+rune(i%26), 'z'-rune(i%26), '0'+rune(i%10))
	}
	longNeedle := strings.TrimSpace(longBuf.String())

	// U+023A 'Ⱥ' is 2 UTF-8 bytes while ToLower("Ⱥ") = U+2C65 'ⱥ' is 3 UTF-8 bytes.
	if len("Ⱥ") != 2 || len(strings.ToLower("Ⱥ")) != 3 {
		t.Fatalf("UTF-8 assumption failed: len(Ⱥ)=%d len(lower(Ⱥ))=%d", len("Ⱥ"), len(strings.ToLower("Ⱥ")))
	}

	desk.src.put("codex:uni", "Unicode & Long", 20000, "prefix Ⱥbc suffix", "Ⱥ", "before "+longNeedle+" after")
	desk.src.put("codex:tiny", "Tiny", 21000, "x")
	net.sync()

	for _, k := range []string{"codex:uni", "codex:tiny"} {
		if _, _, err := laptop.readAll("desk", k, 50); err != nil {
			t.Fatal(err)
		}
	}
	if tinyGrams := laptop.queryInt(`SELECT gram_count FROM chunk_index WHERE node='d1' AND key='codex:tiny'`); tinyGrams != 0 {
		t.Fatalf("tiny chunk gram_count = %d, want 0", tinyGrams)
	}
	if _, evicted, err := laptop.Store.EvictOneCopy(ctx, "d1", "codex:tiny"); err != nil || !evicted {
		t.Fatalf("evicting 0-gram chunk failed: evicted=%v err=%v", evicted, err)
	}

	for _, tc := range []struct {
		term     string
		wantHits int
	}{{"Ⱥbc", 1}, {"ⱥbc", 1}, {"Ⱥ", 2}, {"ⱥ", 2}} {
		if r, held, err := laptop.Store.SearchCopies(ctx, "d1", SearchQuery{Terms: []string{tc.term}, Limit: 10}); err != nil || !held || len(r.Hits) != tc.wantHits {
			t.Fatalf("term %q: hits=%d (%+v) held=%v err=%v, want %d", tc.term, len(r.Hits), r, held, err, tc.wantHits)
		}
	}

	longQ := SearchQuery{Terms: []string{longNeedle}, Limit: 10}
	if got := queryGrams(longQ); len(got) != maxQueryGrams {
		t.Fatalf("len(queryGrams(longQ)) = %d, want %d", len(got), maxQueryGrams)
	}
	if r, held, err := laptop.Store.SearchCopies(ctx, "d1", longQ); err != nil || !held || r.Partial || len(r.Hits) != 1 || r.Hits[0].ID != 3 {
		t.Fatalf("long >64-gram search = %+v held=%v err=%v", r, held, err)
	}
}

func TestSearchCopiesFlatEarlyStopUsesLimitMinusOne(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("codex:newest", "Newest", 50000, "earlystopneedle hit1", "earlystopneedle hit2", "earlystopneedle old3")
	desk.src.messages["codex:newest"][0].Time = 50000
	desk.src.messages["codex:newest"][1].Time = 50000
	desk.src.messages["codex:newest"][2].Time = 1000
	desk.src.put("codex:older", "Older", 40000, "earlystopneedle should-not-decompress")
	desk.src.messages["codex:older"][0].Time = 40000
	net.sync()
	for _, k := range []string{"codex:newest", "codex:older"} {
		if _, _, err := laptop.readAll("desk", k, 50); err != nil {
			t.Fatal(err)
		}
	}
	// Corrupt codex:older payload: early-stop using Hits[Limit-1] skips decompressing it.
	if _, err := laptop.Store.db.Exec(`UPDATE message_chunks SET data = X'DEADBEEF' WHERE node = 'd1' AND key = 'codex:older'`); err != nil {
		t.Fatal(err)
	}
	r, held, err := laptop.Store.SearchCopies(ctx, "d1", SearchQuery{Terms: []string{"earlystopneedle"}, Limit: 2})
	if err != nil || !held || !r.More || len(r.Hits) != 2 || r.Hits[0].Time != 50000 || r.Hits[1].Time != 50000 {
		t.Fatalf("flat early stop = %+v held=%v err=%v", r, held, err)
	}
}

func TestSearchCopiesMonotonicThroughOnCandidateLimit(t *testing.T) {
	now := func() time.Time { return time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC) }
	openTemp := func(name string) *Store {
		st, err := OpenStore(filepath.Join(t.TempDir(), name), now)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { st.Close() })
		return st
	}
	lvl := 2

	topMsgs := make([]Message, 10)
	for i := range topMsgs {
		topMsgs[i] = Message{ID: int64(i + 1), Seq: int64(i + 1), Role: "user", Time: 90000, Text: "boundneedle top"}
	}
	midMsgs := make([]Message, SearchCandidates+50)
	for i := range midMsgs {
		ts := int64(1000 + i)
		if i == len(midMsgs)-1 {
			ts = 60000
		}
		midMsgs[i] = Message{ID: int64(i + 1), Seq: int64(i + 1), Role: "user", Time: ts, Text: "boundneedle mid"}
	}

	// Grouped mode: sTop (90000) completes; sMid hits candidate limit before its 60000 tail.
	st := openTemp("sessions.db")
	if err := st.ApplyRemote(ctx, "d1", "desk", "e1", []Change{
		{Rev: 1, Session: Session{Key: "codex:stop", Agent: "codex", Title: "Top", CreatedAt: 90000, UpdatedAt: 90000, Messages: int64(len(topMsgs))}},
		{Rev: 2, Session: Session{Key: "codex:smid", Agent: "codex", Title: "Mid", CreatedAt: 1000, UpdatedAt: 60000, Messages: int64(len(midMsgs))}},
	}, 2, true); err != nil {
		t.Fatal(err)
	}
	seedCopy(t, st, "d1", "codex:stop", "e1", 1, true, 1, &lvl, copyFidelityWire, "", false, topMsgs)
	seedCopy(t, st, "d1", "codex:smid", "e1", 1, true, 1, &lvl, copyFidelityWire, "", false, midMsgs)

	wantThrough := time.UnixMilli(60001).UTC().Format(time.RFC3339Nano)
	rg, held, err := st.SearchCopies(ctx, "d1", SearchQuery{Terms: []string{"boundneedle"}, BySession: true, Limit: 50})
	if err != nil || !held || !rg.Partial || !strings.Contains(rg.Note, "messages examined through "+wantThrough+"; ") {
		t.Fatalf("grouped candidate-bound search = %+v held=%v err=%v (want through %s)", rg, held, err, wantThrough)
	}

	// Grouped mode with no completed session ahead: through must stay 0.
	st2 := openTemp("sessions2.db")
	if err := st2.ApplyRemote(ctx, "d1", "desk", "e1", []Change{
		{Rev: 1, Session: Session{Key: "codex:smid", Agent: "codex", Title: "Mid", CreatedAt: 1000, UpdatedAt: 60000, Messages: int64(len(midMsgs))}},
	}, 1, true); err != nil {
		t.Fatal(err)
	}
	seedCopy(t, st2, "d1", "codex:smid", "e1", 1, true, 1, &lvl, copyFidelityWire, "", false, midMsgs)
	if rg0, held, err := st2.SearchCopies(ctx, "d1", SearchQuery{Terms: []string{"boundneedle"}, BySession: true, Limit: 50}); err != nil || !held || !rg0.Partial || strings.Contains(rg0.Note, "messages examined through") {
		t.Fatalf("grouped first-session bound = %+v held=%v err=%v", rg0, held, err)
	}

	// Flat mode with overlapping chunk timestamps: honest through must be 40001, not 2000.
	st3 := openTemp("sessions3.db")
	bulk := make([]Message, 9984)
	for i := range bulk {
		bulk[i] = Message{ID: int64(i + 1), Seq: int64(i + 1), Role: "assistant", Kind: "text", Time: 50000 + int64(i/32), Text: "flatalpha", Thinking: "flatbeta"}
	}
	interrupted := make([]Message, 32)
	interrupted[0] = Message{ID: 1, Seq: 1, Role: "assistant", Kind: "text", Time: 40000, Text: "flatalpha", Thinking: "flatbeta"}
	for i := 1; i < len(interrupted); i++ {
		interrupted[i] = Message{ID: int64(i + 1), Seq: int64(i + 1), Role: "assistant", Kind: "text", Time: 2000, Text: "flatalpha", Thinking: "flatbeta"}
	}
	if err := st3.ApplyRemote(ctx, "d1", "desk", "e1", []Change{
		{Rev: 1, Session: Session{Key: "codex:bulk", Agent: "codex", Title: "Bulk", CreatedAt: 50000, UpdatedAt: 60000, Messages: int64(len(bulk))}},
		{Rev: 2, Session: Session{Key: "codex:intr", Agent: "codex", Title: "Intr", CreatedAt: 2000, UpdatedAt: 40000, Messages: int64(len(interrupted))}},
	}, 2, true); err != nil {
		t.Fatal(err)
	}
	seedCopy(t, st3, "d1", "codex:bulk", "e1", 1, true, 1, &lvl, copyFidelityWire, "", false, bulk)
	seedCopy(t, st3, "d1", "codex:intr", "e1", 1, true, 1, &lvl, copyFidelityWire, "", false, interrupted)
	wantFlat := time.UnixMilli(40001).UTC().Format(time.RFC3339Nano)
	if rf, held, err := st3.SearchCopies(ctx, "d1", SearchQuery{Terms: []string{"flatalpha", "flatbeta"}, Limit: 50}); err != nil || !held || !rf.Partial || !strings.Contains(rf.Note, "messages examined through "+wantFlat+"; ") {
		t.Fatalf("flat candidate-bound search = %+v held=%v err=%v (want through %s)", rf, held, err, wantFlat)
	}
}

func TestSQLiteReadPathOptimizations(t *testing.T) {
	// 1. sessions_node_updated index created, idempotently recreated on reopen, and used in query plans.
	dbPath := filepath.Join(t.TempDir(), "sessions.db")
	now := func() time.Time { return time.UnixMilli(1700010000000) }
	st, err := OpenStore(dbPath, now)
	if err != nil {
		t.Fatal(err)
	}
	hasIdx := func(db *sql.DB, name string) bool {
		var n int
		if err := db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type='index' AND name=?`, name).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 1
	}
	if !hasIdx(st.db, "sessions_node_updated") {
		t.Fatal("missing sessions_node_updated index on new Schema 3 store")
	}
	if _, err := st.db.Exec(`DROP INDEX sessions_node_updated`); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = OpenStore(dbPath, now)
	if err != nil {
		t.Fatal(err)
	}
	if !hasIdx(st.db, "sessions_node_updated") {
		t.Fatal("OpenStore did not idempotently recreate sessions_node_updated on Schema 3 reopen")
	}
	if plan := explainQueryPlan(t, st.db, `SELECT key FROM sessions WHERE node = ? AND deleted = 0 ORDER BY updated_at DESC LIMIT 50`, "d1"); !strings.Contains(plan, "sessions_node_updated") {
		t.Fatalf("single-node list plan did not use sessions_node_updated: %s", plan)
	}
	if plan := explainQueryPlan(t, st.db, `SELECT chunk_id, key, gen, min_ts, max_ts, flags FROM chunk_index WHERE node = ? AND key IN (?, ?)`, "d1", "codex:a", "codex:b"); !strings.Contains(plan, "chunk_index_key") {
		t.Fatalf("Pass 1 small sessMap plan did not use chunk_index_key: %s", plan)
	}

	// 2. Persistent read-only pool reused across concurrent ArchiveMessagesPage & SearchCopies and closed by Store.Close().
	if err := st.ApplyRemote(ctx, "d1", "desk", "e1", []Change{
		{Rev: 1, Session: Session{Key: "codex:a", Agent: "codex", Title: "Alpha", CreatedAt: 1000, UpdatedAt: 2000, Messages: 2, Structure: 2}},
		{Rev: 2, Session: Session{Key: "claude:b", Agent: "claude", Title: "Beta", CreatedAt: 1000, UpdatedAt: 3000, Messages: 2, Structure: 2}},
	}, 2, true); err != nil {
		t.Fatal(err)
	}
	lvl := 2
	for _, k := range []string{"codex:a", "claude:b"} {
		seedCopy(t, st, "d1", k, "e1", 1, true, 1, &lvl, copyFidelityWire, "", false, []Message{
			{ID: 1, Seq: 1, Role: "user", Kind: "text", Time: 1000, Text: "prompt " + k, Structure: 2},
			{ID: 2, Seq: 2, Role: "assistant", Kind: "text", Time: 2000, Text: "answer " + k, Structure: 2,
				Calls: []Call{{Call: "c1", Tool: "Bash", Input: "go test", Files: []File{{Path: "main.go", Op: "change"}}}}},
		})
	}
	ro1, err := st.readDB()
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for range 4 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			if pg, err := st.ArchiveMessagesPage(ctx, "d1", "codex:a", 0, 50, PageBudget); err != nil || len(pg.Messages) != 2 {
				errCh <- fmt.Errorf("ArchiveMessagesPage: len=%d err=%v", len(pg.Messages), err)
			}
		}()
		go func() {
			defer wg.Done()
			q := SearchQuery{Agent: "codex", File: "main.go", Limit: 10}
			_ = q.Validate()
			if res, held, err := st.SearchCopies(ctx, "d1", q); err != nil || !held || res.Partial || len(res.Hits) != 1 || res.Hits[0].Key != "codex:a" {
				errCh <- fmt.Errorf("SearchCopies: %+v held=%v err=%v", res, held, err)
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	if ro2, err := st.readDB(); err != nil || ro1 != ro2 {
		t.Fatalf("readDB reuse failed: same=%v err=%v", ro1 == ro2, err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := st.readDB(); err == nil {
		t.Fatal("expected readDB to fail after Store.Close()")
	}
	if err := ro1.Ping(); err == nil {
		t.Fatal("expected underlying roDB to be closed after Store.Close()")
	}

	// 3. touchCopyMeta skipped on archive and CopyCacheBytes==0, active on CopyCacheBytes>0.
	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.archive("a1", "archive")
	lightOff, lightOn := net.machine("l0", "light-off"), net.machine("l1", "light-on")
	lightOff.CopyCacheBytes, lightOn.CopyCacheBytes = 0, 1<<20
	desk.src.put("codex:s1", "Session 1", 10000, "msg1", "msg2", "msg3")
	net.sync()

	readAt := func(m *machine) int64 {
		return m.queryInt(`SELECT last_read_at FROM copy_meta WHERE node='d1' AND key='codex:s1'`)
	}
	for _, m := range []*machine{arch, lightOff, lightOn} {
		if _, err := m.Read(ctx, "desk", "codex:s1", 0, 50); err != nil {
			t.Fatalf("%s initial Read: %v", m.Self.Name, err)
		}
	}
	archBefore, lightOffBefore, lightOnBefore := readAt(arch), readAt(lightOff), readAt(lightOn)
	net.now = net.now.Add(10 * time.Minute)
	wantNew := net.now.UnixMilli()
	for _, m := range []*machine{arch, lightOff, lightOn} {
		if _, err := m.Read(ctx, "desk", "codex:s1", 0, 50); err != nil {
			t.Fatalf("%s second Read: %v", m.Self.Name, err)
		}
		if _, err := m.Around(ctx, "desk", "codex:s1", 2, 1, 1, nil); err != nil {
			t.Fatalf("%s Around: %v", m.Self.Name, err)
		}
	}
	if got := readAt(arch); got != archBefore {
		t.Fatalf("archive node updated last_read_at (%d -> %d)", archBefore, got)
	}
	if got := readAt(lightOff); got != lightOffBefore {
		t.Fatalf("CopyCacheBytes=0 node updated last_read_at (%d -> %d)", lightOffBefore, got)
	}
	if got := readAt(lightOn); got != wantNew || got == lightOnBefore {
		t.Fatalf("CopyCacheBytes>0 node last_read_at = %d (before %d), want %d", got, lightOnBefore, wantNew)
	}

	// 4. nodes(ctx, false) skips Counts; multi-page local Around reads directly from Source.
	if noCounts, err := desk.nodes(ctx, false); err != nil || noCounts[desk.Self.ID].Sessions != 0 {
		t.Fatalf("nodes(ctx, false) = %+v, %v", noCounts[desk.Self.ID], err)
	}
	listed := desk.list(Query{})
	var deskListedSessions int
	for _, n := range listed.Nodes {
		if n.ID == desk.Self.ID {
			deskListedSessions = n.Sessions
		}
	}
	if deskListedSessions != 1 {
		t.Fatalf("List desk node Sessions=%d, want 1", deskListedSessions)
	}

	many := make([]string, 450)
	for i := range many {
		many[i] = fmt.Sprintf("local-msg-%03d", i+1)
	}
	desk.src.putStructured("codex:multi", "Multi Page Local", 20000, many...)
	desk.SyncLocal(ctx)
	ar, err := desk.Around(ctx, "desk", "codex:multi", 350, 2, 2, nil)
	if err != nil || ar.From != "local" || !ar.HasBefore || ar.Next != 352 || ar.Moved || ar.Partial ||
		ar.Format != 1 || ar.StructureLevel == nil || *ar.StructureLevel != 2 ||
		len(ar.Messages) != 5 || ar.Messages[0].ID != 348 || ar.Messages[2].ID != 350 || ar.Messages[4].ID != 352 {
		t.Fatalf("local multi-page Around = %+v, %v", ar, err)
	}
}
