package sessions

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func maxArchiveRev(t *testing.T, st *Store) int64 {
	t.Helper()
	var n int64
	if err := st.db.QueryRow(`SELECT COALESCE(MAX(archive_rev), 0) FROM session_state`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestDualArchiveMutualSyncGonePurgeAndZeroPingPong(t *testing.T) {
	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	archA := net.machine("a1", "archive-a")
	archA.Archive, archA.Self.Archive = true, true
	archB := net.machine("a2", "archive-b")
	archB.Archive, archB.Self.Archive = true, true
	light := net.machine("l1", "light")

	// Origin is reachable by archive-a only initially (e.g. one-way push or
	// transient partition); archive-b cannot dial origin directly.
	origBFetch := archB.Fetch
	archB.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if p.ID == "o1" {
			return errors.New("unreachable")
		}
		return origBFetch(ctx, p, path, out)
	}
	origOFetch := origin.Fetch
	origin.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if p.ID == "a2" {
			return errors.New("unreachable")
		}
		return origOFetch(ctx, p, path, out)
	}
	origOPost := origin.Post
	origin.Post = func(ctx context.Context, p Peer, path string, in, out any) error {
		if p.ID == "a2" {
			return errors.New("unreachable")
		}
		return origOPost(ctx, p, path, in, out)
	}

	bigOut := strings.Repeat("K", 16<<10) + "DUAL_ARCHIVE_64K_MARKER"
	origin.src.put("codex:live", "Live Session", 2000, "live body")
	origin.src.put("codex:gone", "Gone Session", 1000, "gone body")
	origin.src.put("codex:forget", "Forget Session", 1500, "secret to forget")
	for _, k := range []string{"codex:live", "codex:gone", "codex:forget"} {
		s := origin.src.sessions[k]
		s.Structure = 2
		origin.src.sessions[k] = s
		m := &origin.src.messages[k][0]
		m.Role = "assistant"
		m.Kind = "text"
		m.Structure = 2
		m.Calls = []Call{{Call: "c1", Tool: "Bash", Input: "run", Output: bigOut}}
	}

	// Origin pushes to archive-a, then removes codex:gone locally so archive-a retains it as gone=1.
	origin.Round(ctx)
	origin.src.remove("codex:gone")
	origin.Round(ctx)
	// Origin goes offline completely.
	origin.online = false

	// 1. archive-b pulls feed from archive-a and backfills live + gone + forget copies (64 KiB!).
	archB.Round(ctx)

	for _, k := range []string{"codex:live", "codex:gone", "codex:forget"} {
		cp, ok, err := archB.Store.Cached(ctx, "o1", k)
		if err != nil || !ok || !cp.Complete || cp.Fidelity != copyFidelityArchive {
			t.Fatalf("archive-b failed to backfill %s: cp=%+v ok=%v err=%v", k, cp, ok, err)
		}
		pg, err := archB.ArchiveMessages(ctx, "o1", k, 0, 10)
		if err != nil || len(pg.Messages) != 1 || pg.Messages[0].Calls[0].Output != bigOut {
			t.Fatalf("archive-b 64K call output mismatch for %s: %+v, %v", k, pg, err)
		}
	}
	goneMeta, ok, err := archB.Store.lookupMeta(ctx, "o1", "codex:gone")
	if err != nil || !ok || !goneMeta.Gone {
		t.Fatalf("archive-b codex:gone meta = %+v ok=%v err=%v, want gone=true", goneMeta, ok, err)
	}

	// 2. One-hop convergence: archive-a pulls back from archive-b -> ZERO archive_rev bump!
	revABefore := maxArchiveRev(t, archA.Store)
	revBBefore := maxArchiveRev(t, archB.Store)
	if revABefore == 0 || revBBefore == 0 {
		t.Fatalf("expected non-zero archive_revs after sync: A=%d B=%d", revABefore, revBBefore)
	}

	archA.Round(ctx)
	if got := maxArchiveRev(t, archA.Store); got != revABefore {
		t.Fatalf("archive-a archive_rev incremented after pulling back from archive-b: %d -> %d (ping-pong!)", revABefore, got)
	}

	// 3. Multiple idle rounds on both archives: archive_rev MUST stay completely
	// static and ZERO /v1/archive/messages requests may occur.
	for i := range 4 {
		net.now = net.now.Add(Interval)
		net.requests = nil
		archB.Round(ctx)
		archA.Round(ctx)
		if gotA, gotB := maxArchiveRev(t, archA.Store), maxArchiveRev(t, archB.Store); gotA != revABefore || gotB != revBBefore {
			t.Fatalf("idle round %d mutated archive_rev: A %d->%d, B %d->%d", i+1, revABefore, gotA, revBBefore, gotB)
		}
		for _, req := range net.requests {
			if strings.HasPrefix(req, "/v1/archive/messages") {
				t.Fatalf("idle round %d re-fetched archive messages: %v", i+1, net.requests)
			}
		}
	}

	// 4. Explicit Forget on archive-a while archive-b is offline, then archive-b
	// comes back online and pulls purge via archive feed -> relays to light node
	// (which only pulls from archive-b) -> zero purge ping-pong!
	archB.online = false
	if _, err := archA.Forget(ctx, "o1", "codex:forget"); err != nil {
		t.Fatalf("Forget on archive-a: %v", err)
	}
	archB.online = true
	archB.Round(ctx)

	if _, _, _, ok, _ := archB.Store.LookupAny(ctx, "o1", "codex:forget"); ok {
		t.Fatal("archive-b still exposes forgotten session after PullArchive")
	}
	if _, ok, _ := archB.Store.Cached(ctx, "o1", "codex:forget"); ok {
		t.Fatal("archive-b kept cached copy of forgotten session")
	}
	// Light node pulling ONLY from archive-b receives the purged tombstone cleanly.
	peerB := Peer{ID: "a2", Name: "archive-b", Online: true, Addr: "a2", Protocol: 1, Archive: true}
	if err := light.PullArchive(ctx, peerB); err != nil {
		t.Fatalf("light PullArchive from archive-b: %v", err)
	}
	if _, _, _, ok, _ := light.Store.LookupAny(ctx, "o1", "codex:forget"); ok {
		t.Fatal("light node exposed forgotten session relayed via archive-b")
	}
	if _, _, gone, ok, _ := light.Store.LookupAny(ctx, "o1", "codex:gone"); !ok || !gone {
		t.Fatalf("light node missing gone session relayed via archive-b: ok=%v gone=%v", ok, gone)
	}

	// After purge converges, archive_rev on both archives stays strictly static!
	revAPurge := maxArchiveRev(t, archA.Store)
	revBPurge := maxArchiveRev(t, archB.Store)
	for i := range 3 {
		net.now = net.now.Add(Interval)
		archA.Round(ctx)
		archB.Round(ctx)
		if gotA, gotB := maxArchiveRev(t, archA.Store), maxArchiveRev(t, archB.Store); gotA != revAPurge || gotB != revBPurge {
			t.Fatalf("post-purge idle round %d mutated archive_rev: A %d->%d, B %d->%d", i+1, revAPurge, gotA, revBPurge, gotB)
		}
	}
}

func TestDualArchiveDeletionRetainedByCopyHolderAndEpochAdoption(t *testing.T) {
	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	archA := net.machine("a1", "archive-a")
	archA.Archive, archA.Self.Archive = true, true
	archB := net.machine("a2", "archive-b")
	archB.Archive, archB.Self.Archive = true, true

	// Origin has a session mirrored ONLY by archive-a; archive-b pulls only feed
	// (no copy), then origin removes the session and archive-b sees the deletion first.
	origin.src.put("codex:keep", "Keep Copy", 1000, "precious transcript")
	origin.SyncLocal(ctx)
	archA.Round(ctx)
	if _, ok, _ := archA.Store.Cached(ctx, "o1", "codex:keep"); !ok {
		t.Fatal("archive-a did not mirror codex:keep")
	}

	// Archive-b pulls origin feed directly (not messages) after deletion -> emits deleted=1, purged=0.
	if err := archB.Pull(ctx, Peer{ID: "o1", Name: "origin", Online: true, Addr: "o1", Protocol: 1}); err != nil {
		t.Fatal(err)
	}
	origin.src.remove("codex:keep")
	origin.SyncLocal(ctx)
	if err := archB.Pull(ctx, Peer{ID: "o1", Name: "origin", Online: true, Addr: "o1", Protocol: 1}); err != nil {
		t.Fatal(err)
	}
	if err := archB.Store.EnsureArchiveRevs(ctx, archB.Self.ID); err != nil {
		t.Fatal(err)
	}
	origin.online = false

	// Archive-a pulls archive-b's non-purged deletion: because archive-a holds the copy,
	// it MUST retain codex:keep as gone=1 rather than deleting it!
	archA.Round(ctx)
	metaA, ok, err := archA.Store.lookupMeta(ctx, "o1", "codex:keep")
	if err != nil || !ok || !metaA.Gone {
		t.Fatalf("archive-a dropped held copy on sibling non-purged deletion: meta=%+v ok=%v err=%v", metaA, ok, err)
	}

	// Next round, archive-b pulls archive-a's gone=1 update and backfills the copy!
	archB.Round(ctx)
	metaB, ok, err := archB.Store.lookupMeta(ctx, "o1", "codex:keep")
	if err != nil || !ok || !metaB.Gone {
		t.Fatalf("archive-b did not adopt gone=1 from archive-a: meta=%+v ok=%v err=%v", metaB, ok, err)
	}
	if cpB, ok, err := archB.Store.Cached(ctx, "o1", "codex:keep"); err != nil || !ok || !cpB.Complete {
		t.Fatalf("archive-b did not backfill retained copy from archive-a: cp=%+v ok=%v err=%v", cpB, ok, err)
	}

	// Idle rounds converge with static archive_rev!
	archA.Round(ctx)
	revA := maxArchiveRev(t, archA.Store)
	revB := maxArchiveRev(t, archB.Store)
	for i := range 3 {
		net.now = net.now.Add(Interval)
		archA.Round(ctx)
		archB.Round(ctx)
		if gotA, gotB := maxArchiveRev(t, archA.Store), maxArchiveRev(t, archB.Store); gotA != revA || gotB != revB {
			t.Fatalf("retention idle round %d mutated archive_rev: A %d->%d, B %d->%d", i+1, revA, gotA, revB, gotB)
		}
	}

	// Origin rebuilds its store (new epoch) while only archive-a can reach it;
	// archive-b adopts the rebuilt epoch via archive-a while preserving its old-epoch
	// mirrored copy as gone=1!
	origin.online = true
	origin.src.put("codex:oldcopy", "Old Epoch Mirrored", 2000, "old epoch text")
	origin.SyncLocal(ctx)
	archA.Round(ctx)
	archB.Round(ctx)
	if _, ok, _ := archB.Store.Cached(ctx, "o1", "codex:oldcopy"); !ok {
		t.Fatal("archive-b did not mirror codex:oldcopy in old epoch")
	}

	// Simulate origin rebuilding sessions.db with a fresh epoch and a new session.
	net.now = net.now.Add(5 * Interval)
	origin.Store.Close()
	origin.Store = nil
	rebuilt, err := OpenStore(filepath.Join(t.TempDir(), "sessions.db"), func() time.Time { return net.now })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rebuilt.Close() })
	origin.Store = rebuilt
	origin.src = newSource()
	origin.Source = origin.src
	origin.src.put("codex:newepoch", "New Epoch Session", 3000, "new epoch text")
	origin.SyncLocal(ctx)
	archA.Round(ctx)
	origin.online = false

	// Archive-b pulls rebuilt epoch from archive-a: oldcopy preserved as gone=1, newepoch backfilled!
	archB.Round(ctx)
	oldMeta, ok, err := archB.Store.lookupMeta(ctx, "o1", "codex:oldcopy")
	if err != nil || !ok || !oldMeta.Gone {
		t.Fatalf("archive-b dropped old-epoch copy on sibling epoch adoption: meta=%+v ok=%v err=%v", oldMeta, ok, err)
	}
	if cpNew, ok, err := archB.Store.Cached(ctx, "o1", "codex:newepoch"); err != nil || !ok || !cpNew.Complete {
		t.Fatalf("archive-b did not backfill new-epoch session from sibling: cp=%+v ok=%v err=%v", cpNew, ok, err)
	}
}

func TestDualArchiveSiblingMissingNegativeCache(t *testing.T) {
	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	archA := net.machine("a1", "archive-a")
	archA.Archive, archA.Self.Archive = true, true
	archB := net.machine("a2", "archive-b")
	archB.Archive, archB.Self.Archive = true, true

	origin.src.put("codex:miss", "Missing Copy", 1000, "body 1")
	origin.SyncLocal(ctx)
	// Pull feed only onto archive-a (do NOT mirror copy), then take origin offline.
	if err := archA.Pull(ctx, Peer{ID: "o1", Name: "origin", Online: true, Addr: "o1", Protocol: 1}); err != nil {
		t.Fatal(err)
	}
	if err := archA.Store.EnsureArchiveRevs(ctx, archA.Self.ID); err != nil {
		t.Fatal(err)
	}
	origin.online = false

	// Round 1 on archive-b: pulls feed from archive-a, tries backfill -> 404, records negative cache.
	net.requests = nil
	archB.Round(ctx)
	msgFetches := 0
	for _, req := range net.requests {
		if strings.HasPrefix(req, "/v1/archive/messages") {
			msgFetches++
		}
	}
	if msgFetches != 1 {
		t.Fatalf("expected 1 initial backfill attempt, got %d (%v)", msgFetches, net.requests)
	}

	// Next 5 rounds (1 min apart < 15 min cooldown): ZERO /v1/archive/messages spam!
	for i := range 5 {
		net.now = net.now.Add(Interval)
		net.requests = nil
		archB.Round(ctx)
		for _, req := range net.requests {
			if strings.HasPrefix(req, "/v1/archive/messages") {
				t.Fatalf("negative cache failed on idle round %d: %v", i+1, net.requests)
			}
		}
	}

	// Origin updates session (rev 2), archive-a mirrors it, origin goes offline again.
	// archive-b pulls rev 2 (clears negative cache) and immediately backfills!
	origin.online = true
	origin.src.add("codex:miss", "body 2")
	origin.SyncLocal(ctx)
	archA.Round(ctx)
	origin.online = false

	archB.Round(ctx)
	cp, ok, err := archB.Store.Cached(ctx, "o1", "codex:miss")
	if err != nil || !ok || !cp.Complete || cp.MsgCount != 2 {
		t.Fatalf("archive-b did not backfill after rev update cleared negative cache: cp=%+v ok=%v err=%v", cp, ok, err)
	}
}

func TestDualArchiveSearchAndReadSiblingFallback(t *testing.T) {
	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	archA := net.machine("a1", "archive-a")
	archA.Archive, archA.Self.Archive = true, true
	archB := net.machine("a2", "archive-b")
	archB.Archive, archB.Self.Archive = true, true

	origin.src.put("codex:s1", "Session One", 1000, "shared_term local_s1_only")
	origin.src.put("codex:s2", "Session Two", 2000, "shared_term sibling_s2_only")
	origin.src.put("codex:gone", "Gone Session", 1500, "gone_sibling_token")
	for _, k := range []string{"codex:s1", "codex:s2", "codex:gone"} {
		s := origin.src.sessions[k]
		s.Structure = 2
		origin.src.sessions[k] = s
		m := &origin.src.messages[k][0]
		m.Role = "assistant"
		m.Kind = "text"
		m.Structure = 2
	}
	origin.SyncLocal(ctx)

	// Archive-a mirrors all 3 sessions; origin then removes codex:gone so archive-a retains it.
	archA.Round(ctx)
	origin.src.remove("codex:gone")
	origin.SyncLocal(ctx)
	archA.Round(ctx)

	// --- Case A: Offline origin, archive-b has NO local rows/copies (!held) -> Search falls back to archive-a! ---
	origin.online = false
	resA, err := archB.Search(ctx, SearchQuery{Terms: []string{"sibling_s2_only"}, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(resA.Hits) != 1 || resA.Hits[0].Key != "codex:s2" {
		t.Fatalf("Case A (!held) hits = %+v, want codex:s2 from sibling archive-a", resA.Hits)
	}
	foundNodeA := false
	for _, nd := range resA.Nodes {
		if nd.ID == "o1" && nd.Searched == "archive" && !nd.Partial {
			foundNodeA = true
		}
	}
	if !foundNodeA {
		t.Fatalf("Case A node status = %+v, want o1 searched=archive partial=false", resA.Nodes)
	}

	// --- Case B: Offline origin, archive-b holds feed for all sessions + complete copy ONLY of codex:s1 (held && Partial) ---
	// Pull feed only onto archive-b (no backfill yet), then mirror ONLY codex:s1 locally.
	peerA := Peer{ID: "a1", Name: "archive-a", Online: true, Addr: "a1", Protocol: 1, Archive: true}
	if err := archB.PullArchive(ctx, peerA); err != nil {
		t.Fatal(err)
	}
	// Put a complete copy of codex:s1 into archive-b with a distinct marker so we can verify
	// archive-b keeps its own complete copy of s1 while supplementing missing s2 from archive-a!
	if _, err := archB.Read(ctx, "o1", "codex:s1", 0, 10); err != nil {
		t.Fatalf("cache s1 on archive-b: %v", err)
	}
	// Confirm codex:s2 and codex:gone are NOT cached on archive-b yet.
	if _, ok, _ := archB.Store.Cached(ctx, "o1", "codex:s2"); ok {
		t.Fatal("expected codex:s2 not cached yet on archive-b")
	}

	// Flat search for "shared_term" must find BOTH local s1 and sibling s2 without duplicates!
	resB, err := archB.Search(ctx, SearchQuery{Terms: []string{"shared_term"}, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	keysB := map[string]int{}
	for _, h := range resB.Hits {
		keysB[h.Key]++
	}
	if keysB["codex:s1"] != 1 || keysB["codex:s2"] != 1 {
		t.Fatalf("Case B (held && Partial) flat hits = %+v, want 1 each of s1 and s2", resB.Hits)
	}
	// Grouped search (--by-session) also merges missing s2 without duplicating s1!
	resBG, err := archB.Search(ctx, SearchQuery{Terms: []string{"shared_term"}, BySession: true, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(resBG.Sessions) != 2 {
		t.Fatalf("Case B grouped sessions = %+v, want 2 (s1 + s2)", resBG.Sessions)
	}

	// --- Case C: Online origin (live && hasGone), archive-b has gone feed row but NOT gone copy -> supplements from archive-a! ---
	origin.online = true
	resC, err := archB.Search(ctx, SearchQuery{Terms: []string{"gone_sibling_token"}, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(resC.Hits) != 1 || resC.Hits[0].Key != "codex:gone" {
		t.Fatalf("Case C (live && hasGone) hits = %+v, want codex:gone from sibling archive-a", resC.Hits)
	}

	// --- Case D: Read and Around on archive-b for offline session & gone session fall back to sibling archive-a ---
	origin.online = false
	rd, err := archB.Read(ctx, "o1", "codex:s2", 0, 10)
	if err != nil {
		t.Fatalf("Read offline s2 via sibling fallback: %v", err)
	}
	if rd.From != "archive" || len(rd.Messages) != 1 || !strings.Contains(rd.Messages[0].Text, "sibling_s2_only") {
		t.Fatalf("Read offline s2 = %+v", rd)
	}
	// Subsequent read is served from local cache.
	rd2, err := archB.Read(ctx, "o1", "codex:s2", 0, 10)
	if err != nil || rd2.From != "cache" {
		t.Fatalf("second Read s2 = from:%q err:%v, want cache", rd2.From, err)
	}
	// Around on uncached gone session also falls back to sibling archive-a.
	ar, err := archB.Around(ctx, "o1", "codex:gone", 1, 2, 2, nil)
	if err != nil {
		t.Fatalf("Around gone session via sibling fallback: %v", err)
	}
	if ar.From != "archive" || len(ar.Messages) != 1 || !strings.Contains(ar.Messages[0].Text, "gone_sibling_token") {
		t.Fatalf("Around gone session = %+v", ar)
	}
}
