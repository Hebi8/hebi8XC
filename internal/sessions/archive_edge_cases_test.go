package sessions

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/link"
)

// An old-epoch gone record published with origin_synced_at=0 must never be
// stamped with local receive time or revert a newer epoch on either a sibling
// archive or a light node; unadopted lagging-epoch active rows and deletions
// must be discarded.
func TestOldGoneZeroOriginSyncedAtDoesNotRevertNewerEpoch(t *testing.T) {
	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	archA := net.machine("a1", "archive-a")
	archA.Archive = true
	archA.Self.Archive = true
	archB := net.machine("a2", "archive-b")
	archB.Archive = true
	archB.Self.Archive = true
	archLag := net.machine("a3", "archive-lag")
	archLag.Archive = true
	archLag.Self.Archive = true
	light := net.machine("l1", "light")

	// E1 at t=1000: origin has codex:old1; archA and archLag mirror it.
	net.now = time.UnixMilli(100_000)
	origin.src.put("codex:old1", "Old E1 Session", 1000, "e1 content")
	origin.src.messages["codex:old1"][0].Kind = "text"
	origin.SyncLocal(ctx)
	e1, _ := origin.Store.FeedEpoch()
	archA.Round(ctx)
	archLag.Round(ctx)

	// Origin rebuilds into E2 at t=2000 with codex:live2.
	// Only archA syncs E2 directly (archLag remains stuck on E1).
	net.now = time.UnixMilli(200_000)
	origin.Store.Close()
	rebuilt, err := OpenStore(filepath.Join(t.TempDir(), "origin-e2.db"), func() time.Time { return net.now })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rebuilt.Close() })
	origin.Store = rebuilt
	origin.src = newSource()
	origin.Source = origin.src
	origin.src.put("codex:live2", "New E2 Session", 2000, "e2 content")
	origin.src.messages["codex:live2"][0].Kind = "text"
	origin.SyncLocal(ctx)
	e2, _ := origin.Store.FeedEpoch()

	// Pull E2 metadata onto archA WITHOUT mirroring codex:live2 yet so any
	// erroneous epoch rollback on archA would delete unmirrored codex:live2.
	if err := archA.Pull(ctx, Peer{ID: "o1", Name: "origin", Online: true, Addr: "o1", Protocol: 1}); err != nil {
		t.Fatal(err)
	}
	if err := archA.Store.EnsureArchiveRevs(ctx, archA.Self.ID); err != nil {
		t.Fatal(err)
	}
	// Verify archA publishes E1 gone entry with origin_synced_at=0.
	pgA, err := archA.ArchiveChanges(ctx, 0, MaxPage)
	if err != nil {
		t.Fatal(err)
	}
	var oldChange archiveChange
	foundOld := false
	for _, c := range pgA.Changes {
		if c.Node == "o1" && c.Key == "codex:old1" {
			oldChange = c
			foundOld = true
		}
	}
	if !foundOld || !oldChange.Gone || oldChange.NodeEpoch != e1 || oldChange.OriginSyncedAt != 0 {
		t.Fatalf("archA E1 gone change = %+v found=%v, want gone=true epoch=%s origin_synced_at=0", oldChange, foundOld, e1)
	}

	// Advance clock far into the future (t=500_000) and deliver ONLY the E1 gone
	// entry (origin_synced_at=0) to fresh archB. archB must NOT stamp now into
	// nodes[o1].synced_at!
	net.now = time.UnixMilli(500_000)
	if err := archB.Store.applyArchive(ctx, archB.Self.ID, archA.Self.ID, pgA.Epoch, []archiveChange{oldChange}, oldChange.ArchiveRev, true, true); err != nil {
		t.Fatal(err)
	}
	feedB, err := archB.Store.Feed(ctx, "o1")
	if err != nil {
		t.Fatal(err)
	}
	if !feedB.SyncedAt.IsZero() {
		t.Fatalf("archB synthesized local time into nodes.synced_at for origin_synced_at=0: %+v", feedB)
	}
	if err := archB.Store.EnsureArchiveRevs(ctx, archB.Self.ID); err != nil {
		t.Fatal(err)
	}
	pgB, err := archB.ArchiveChanges(ctx, 0, MaxPage)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range pgB.Changes {
		if c.Node == "o1" && c.Key == "codex:old1" && c.OriginSyncedAt != 0 {
			t.Fatalf("archB re-exported non-zero origin_synced_at=%d for old gone entry", c.OriginSyncedAt)
		}
	}

	// archA pulls from archB: archA must stay on E2 and keep unmirrored codex:live2!
	if err := archA.PullArchive(ctx, Peer{ID: "a2", Name: "archive-b", Online: true, Addr: "a2", Protocol: 1, Archive: true}); err != nil {
		t.Fatal(err)
	}
	feedA, _ := archA.Store.Feed(ctx, "o1")
	if feedA.Epoch != e2 {
		t.Fatalf("archA reverted epoch %q -> %q after pulling old gone from archB", e2, feedA.Epoch)
	}
	if meta, ok, err := archA.Store.lookupMeta(ctx, "o1", "codex:live2"); err != nil || !ok || meta.Gone || meta.Epoch != e2 {
		t.Fatalf("archA lost unmirrored E2 live session: meta=%+v ok=%v err=%v", meta, ok, err)
	}

	// Light node pulls newer archA (E2, t=200_000) then lagging archLag (E1, t=100_000):
	// light node must stay on E2, retain codex:live2, and drop lagging E1 live rows.
	origin.online = false
	archB.online = false
	if err := light.PullArchive(ctx, Peer{ID: "a1", Name: "archive-a", Online: true, Addr: "a1", Protocol: 1, Archive: true}); err != nil {
		t.Fatal(err)
	}
	if err := light.PullArchive(ctx, Peer{ID: "a3", Name: "archive-lag", Online: true, Addr: "a3", Protocol: 1, Archive: true}); err != nil {
		t.Fatal(err)
	}
	feedL, _ := light.Store.Feed(ctx, "o1")
	if feedL.Epoch != e2 {
		t.Fatalf("light node reverted from E2 (%s) to %s after pulling lagging archive", e2, feedL.Epoch)
	}
	if meta, ok, err := light.Store.lookupMeta(ctx, "o1", "codex:live2"); err != nil || !ok || meta.Gone || meta.Session.Title != "New E2 Session" {
		t.Fatalf("light node E2 session corrupted by lagging archive: meta=%+v ok=%v err=%v", meta, ok, err)
	}
	if meta, ok, _ := light.Store.lookupMeta(ctx, "o1", "codex:old1"); !ok || !meta.Gone || meta.Epoch != e1 {
		t.Fatalf("light node E1 gone entry altered by lagging archive live row: meta=%+v ok=%v", meta, ok)
	}
	// Lagging E1 live session for a brand-new key must NOT be injected as live into E2.
	lagOnly := archiveChange{
		ArchiveRev: 99, Node: "o1", NodeName: "origin", NodeEpoch: e1, OriginSyncedAt: 100_000,
		Change: Change{Rev: 5, Session: Session{Key: "codex:lagonly", Agent: "codex", Title: "Lagging Live", UpdatedAt: 1000, Messages: 1}},
	}
	if err := light.Store.applyArchive(ctx, light.Self.ID, "a3", "lag-ep", []archiveChange{lagOnly}, 99, true, false); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := light.Store.lookupMeta(ctx, "o1", "codex:lagonly"); ok {
		t.Fatal("light node accepted unadopted lagging-epoch live session into E2")
	}
}

// Cross-epoch switch with an unmirrored old-epoch session at a high rev
// (rev=20) must drop the old row rather than turning it into deleted=1,
// node_epoch=newEpoch with rev=20 and preventing new-epoch rev=1.
func TestCrossEpochSwitchDoesNotCarryOldRevToNewEpoch(t *testing.T) {
	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	archA := net.machine("a1", "archive-a")
	archA.Archive = true
	archA.Self.Archive = true
	archB := net.machine("a2", "archive-b")
	archB.Archive = true
	archB.Self.Archive = true

	// Give archB an unmirrored E1 session codex:same at rev=20 (no local content copy).
	net.now = time.UnixMilli(100_000)
	if err := archB.Store.applyRemote(ctx, "o1", "origin", "epoch-e1", []Change{{
		Rev:     20,
		Session: Session{Key: "codex:same", Agent: "codex", Title: "Old E1 High Rev", UpdatedAt: 1000, Messages: 1},
	}}, 20, true, true); err != nil {
		t.Fatal(err)
	}
	if err := archB.Store.EnsureArchiveRevs(ctx, archB.Self.ID); err != nil {
		t.Fatal(err)
	}

	// Origin rebuilds into E2 at t=200_000 with the SAME key codex:same at rev=1.
	net.now = time.UnixMilli(200_000)
	origin.src.put("codex:same", "New E2 Rev 1", 2000, "fresh e2 message")
	origin.src.messages["codex:same"][0].Kind = "text"
	origin.SyncLocal(ctx)
	e2, _ := origin.Store.FeedEpoch()

	// Only archA syncs and mirrors origin in E2; origin then goes offline.
	archB.online = false
	archA.Round(ctx)
	origin.online = false
	archB.online = true

	// archB pulls E2 from archA: must adopt E2, drop old rev=20 row, and store E2 rev=1 live + copy!
	archB.Round(ctx)
	metaB, ok, err := archB.Store.lookupMeta(ctx, "o1", "codex:same")
	if err != nil || !ok || metaB.Gone || metaB.Epoch != e2 || metaB.Rev != 1 || metaB.Session.Title != "New E2 Rev 1" {
		t.Fatalf("archB after cross-epoch switch = meta:%+v ok:%v err:%v, want live E2 rev=1", metaB, ok, err)
	}
	if cpB, ok, err := archB.Store.Cached(ctx, "o1", "codex:same"); err != nil || !ok || !cpB.Complete {
		t.Fatalf("archB did not backfill E2 rev=1 copy: cp=%+v ok=%v err=%v", cpB, ok, err)
	}

	// archA pulls back from archB: archA must NOT be infected with deleted=1, and archive_rev must stay still!
	archA.Round(ctx)
	metaA, ok, err := archA.Store.lookupMeta(ctx, "o1", "codex:same")
	if err != nil || !ok || metaA.Gone || metaA.Epoch != e2 || metaA.Rev != 1 {
		t.Fatalf("archA infected after pulling archB: meta=%+v ok=%v err=%v", metaA, ok, err)
	}
	revA := maxArchiveRev(t, archA.Store)
	revB := maxArchiveRev(t, archB.Store)
	for i := range 3 {
		archA.Round(ctx)
		archB.Round(ctx)
		if gotA, gotB := maxArchiveRev(t, archA.Store), maxArchiveRev(t, archB.Store); gotA != revA || gotB != revB {
			t.Fatalf("idle round %d churned archive_rev after cross-epoch switch: A %d->%d B %d->%d", i+1, revA, gotA, revB, gotB)
		}
	}
}

// Neither sibling archive backfill nor legacy unflagged 4 KiB push may mark a
// 4 KiB copy as fidelity=1; once the origin upgrades to 64 KiB push, the same
// rev upgrades to fidelity=1 with full 16 KiB tool output.
func TestLowFidelityCopiesNeverFalselyMarkedArchiveFidelity(t *testing.T) {
	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	archA := net.machine("a1", "archive-a")
	archA.Archive = true
	archA.Self.Archive = true
	archB := net.machine("a2", "archive-b")
	archB.Archive = true
	archB.Self.Archive = true

	bigOut := "START-" + strings.Repeat("Z", 16<<10) + "-END"
	origin.src.put("codex:big", "Large Tool", 1000, "ran tool")
	m := &origin.src.messages["codex:big"][0]
	m.Role = "assistant"
	m.Kind = "call"
	m.Structure = 2
	m.Calls = []Call{{Call: "c1", Tool: "bash", Input: "cat big", Output: bigOut, Files: []File{{Path: "/home/alice/big.txt", Op: "read"}}}}
	s := origin.src.sessions["codex:big"]
	s.Structure = 2
	origin.src.sessions["codex:big"] = s
	origin.SyncLocal(ctx)
	ep, _ := origin.Store.FeedEpoch()

	// 1. Legacy 4 KiB push (omits archive_fidelity, carries truncated 4 KiB call)
	// must be stored with fidelity=0 (NOT 1).
	caller := Peer{ID: "o1", Name: "origin", Protocol: 1}
	pgChanges, _ := origin.LocalChanges(ctx, 0, MaxPage)
	if _, err := archA.AcceptPushSessions(ctx, caller, pushSessionsRequest{Epoch: ep, After: 0, Changes: pgChanges.Changes}); err != nil {
		t.Fatal(err)
	}
	wirePg, err := origin.LocalMessages(ctx, "codex:big", 0, MaxPage)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := archA.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "codex:big", Page: 0, Epoch: ep, Rev: wirePg.Rev,
		Format: wirePg.Format, StructureLevel: wirePg.StructureLevel,
		ArchiveFidelity: false, // legacy sender
		Messages:        wirePg.Messages, More: false,
	}); err != nil {
		t.Fatal(err)
	}
	cpA, ok, err := archA.Store.Cached(ctx, "o1", "codex:big")
	if err != nil || !ok || cpA.Fidelity != copyFidelityWire {
		t.Fatalf("legacy 4K push falsely marked fidelity=%d (want %d)", cpA.Fidelity, copyFidelityWire)
	}
	// Verify /v1/archive/messages from archA reports ArchiveFidelity=false.
	archMsgPg, err := archA.ArchiveMessages(ctx, "o1", "codex:big", 0, MaxPage)
	if err != nil || archMsgPg.ArchiveFidelity {
		t.Fatalf("ArchiveMessages for fidelity=0 copy = archive_fidelity:%v err:%v, want false", archMsgPg.ArchiveFidelity, err)
	}

	// 2. Sibling archB backfills from archA while origin is offline:
	// archB must also record fidelity=0 (NOT hardcoded 1)!
	origin.online = false
	archB.Round(ctx)
	cpB, ok, err := archB.Store.Cached(ctx, "o1", "codex:big")
	if err != nil || !ok || cpB.Fidelity != copyFidelityWire {
		t.Fatalf("sibling backfill from 4K archive falsely marked fidelity=%d (want %d)", cpB.Fidelity, copyFidelityWire)
	}

	// 3. Multi-page fetchCopy where page 0 has ArchiveFidelity=true and page 1
	// has ArchiveFidelity=false must store fidelity=0.
	origin.online = true
	origFetch := archA.Fetch
	pageCalls := 0
	archA.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if p.ID == "o1" && strings.HasPrefix(path, "/v1/sessions/messages") {
			pageCalls++
			lvl := 2
			pg := out.(*messagesPage)
			if pageCalls == 1 {
				*pg = messagesPage{
					Epoch: ep, Rev: wirePg.Rev, Format: 1, StructureLevel: &lvl,
					ArchiveFidelity: true, More: true,
					Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "p1", Structure: 2}},
				}
			} else {
				*pg = messagesPage{
					Epoch: ep, Rev: wirePg.Rev, Format: 1, StructureLevel: &lvl,
					ArchiveFidelity: false, More: false,
					Messages: []Message{{ID: 2, Seq: 2, Role: "assistant", Kind: "text", Text: "p2", Structure: 2}},
				}
			}
			return nil
		}
		return origFetch(ctx, p, path, out)
	}
	_, _, _ = archA.Store.EvictOneCopy(ctx, "o1", "codex:big")
	if _, err := archA.fetchCopy(ctx, Peer{ID: "o1", Name: "origin", Online: true, Addr: "o1", Protocol: 1}, "codex:big"); err != nil {
		t.Fatal(err)
	}
	archA.Fetch = origFetch
	cpMixed, ok, _ := archA.Store.Cached(ctx, "o1", "codex:big")
	if !ok || cpMixed.Fidelity != copyFidelityWire {
		t.Fatalf("mixed-fidelity multi-page fetchCopy stored fidelity=%d, want 0", cpMixed.Fidelity)
	}

	// Re-store the 4K truncated copy via legacy push (so probed records fidelity=0),
	// then run modern PushArchive at the SAME rev -> must bypass fidelity=0 probe and upgrade to 64 KiB!
	_, _, _ = archA.Store.EvictOneCopy(ctx, "o1", "codex:big")
	if _, err := archA.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "codex:big", Page: 0, Epoch: ep, Rev: wirePg.Rev,
		Format: wirePg.Format, StructureLevel: wirePg.StructureLevel,
		ArchiveFidelity: false, Messages: wirePg.Messages, More: false,
	}); err != nil {
		t.Fatal(err)
	}
	// Modern PushArchive sends ?fidelity=1 on /v1/archive/push/state and ArchiveFidelity=true on push.
	if _, err := origin.PushArchive(ctx, Peer{ID: "a1", Name: "archive-a", Online: true, Addr: "a1", Protocol: 1, Archive: true}); err != nil {
		t.Fatal(err)
	}
	cpUp, ok, _ := archA.Store.Cached(ctx, "o1", "codex:big")
	if !ok || cpUp.Fidelity != copyFidelityArchive {
		t.Fatalf("modern PushArchive failed to upgrade same-rev 4K push to fidelity=1: %+v", cpUp)
	}
	rUp, err := archA.Read(ctx, "origin", "codex:big", 0, 10)
	if err != nil || len(rUp.Messages) != 1 || rUp.Messages[0].Calls[0].Output != bigOut {
		t.Fatalf("upgraded 64K output missing full 16 KiB payload: err=%v outLen=%d", err, len(rUp.Messages[0].Calls[0].Output))
	}

	// 4. Legacy push without archive_fidelity whose calls are NOT truncated is equivalent to 64 KiB -> fidelity=1.
	origin.src.put("codex:small", "Small Tool", 2000, "small call")
	sm := &origin.src.messages["codex:small"][0]
	sm.Role = "assistant"
	sm.Kind = "call"
	sm.Structure = 2
	sm.Calls = []Call{{Call: "c1", Tool: "bash", Input: "ls", Output: "tiny"}}
	origin.SyncLocal(ctx)
	pgChanges2, _ := origin.LocalChanges(ctx, 1, MaxPage)
	if _, err := archA.AcceptPushSessions(ctx, caller, pushSessionsRequest{Epoch: ep, After: 1, Changes: pgChanges2.Changes}); err != nil {
		t.Fatal(err)
	}
	smallWire, _ := origin.LocalMessages(ctx, "codex:small", 0, MaxPage)
	if _, err := archA.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "codex:small", Page: 0, Epoch: ep, Rev: smallWire.Rev,
		Format: smallWire.Format, StructureLevel: smallWire.StructureLevel,
		ArchiveFidelity: false, Messages: smallWire.Messages, More: false,
	}); err != nil {
		t.Fatal(err)
	}
	if cpSmall, ok, _ := archA.Store.Cached(ctx, "o1", "codex:small"); !ok || cpSmall.Fidelity != copyFidelityArchive {
		t.Fatalf("untruncated legacy push got fidelity=%d, want 1", cpSmall.Fidelity)
	}
}

// At the same (epoch, rev), completeness always beats fidelity: a complete
// 2-message 4 KiB copy must never be overwritten by an incomplete 1-message
// 64 KiB copy (via sibling backfill, fetchCopy, PushArchive, or useCopy).
func TestCompletenessWinsOverFidelityAtSameRev(t *testing.T) {
	oldMax := maxCopyBytes
	maxCopyBytes = 16 << 10
	t.Cleanup(func() { maxCopyBytes = oldMax })

	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	archA := net.machine("a1", "archive-a")
	archA.Archive = true
	archA.Self.Archive = true
	archB := net.machine("a2", "archive-b")
	archB.Archive = true
	archB.Self.Archive = true

	out12K := strings.Repeat("Q", 12<<10)
	origin.src.put("codex:cap", "Capped Session", 1000, "msg1", "msg2")
	for i := range origin.src.messages["codex:cap"] {
		m := &origin.src.messages["codex:cap"][i]
		m.Role = "assistant"
		m.Kind = "call"
		m.Structure = 2
		m.Calls = []Call{{Call: "c" + strconv.Itoa(i+1), Tool: "bash", Output: out12K}}
	}
	s := origin.src.sessions["codex:cap"]
	s.Structure = 2
	origin.src.sessions["codex:cap"] = s
	origin.SyncLocal(ctx)
	ep, _ := origin.Store.FeedEpoch()

	// archA mirrors at 64 KiB -> msg1 (~12 KiB) fits, msg2 exceeds 16 KiB maxCopyBytes -> 1 msg, complete=false!
	archB.online = false
	archA.Round(ctx)
	cpA, ok, err := archA.Store.Cached(ctx, "o1", "codex:cap")
	if err != nil || !ok || cpA.Complete || cpA.MsgCount != 1 || cpA.Fidelity != copyFidelityArchive {
		t.Fatalf("archA truncated 64K copy = %+v ok=%v err=%v, want complete=false count=1 fidelity=1", cpA, ok, err)
	}

	// archB fetches the 4 KiB copy -> both messages fit (~9 KiB <= 16 KiB) -> 2 msgs, complete=true, fidelity=0!
	archA.online = false
	archB.online = true
	origFetchB := archB.Fetch
	archB.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if p.ID == "o1" && strings.HasPrefix(path, "/v1/sessions/messages") {
			path = strings.ReplaceAll(path, "&archive=1", "")
		}
		return origFetchB(ctx, p, path, out)
	}
	archB.Round(ctx)
	archB.Fetch = origFetchB
	cpB, ok, err := archB.Store.Cached(ctx, "o1", "codex:cap")
	if err != nil || !ok || !cpB.Complete || cpB.MsgCount != 2 || cpB.Fidelity != copyFidelityWire {
		t.Fatalf("archB complete 4K copy = %+v ok=%v err=%v, want complete=true count=2 fidelity=0", cpB, ok, err)
	}

	// Origin goes offline; archA comes online. archB backfills from archA:
	// archB MUST NOT overwrite its complete 2-msg copy with archA's incomplete 1-msg 64K copy!
	origin.online = false
	archA.online = true
	archB.Round(ctx)
	cpBAfter, _, _ := archB.Store.Cached(ctx, "o1", "codex:cap")
	if !cpBAfter.Complete || cpBAfter.MsgCount != 2 || cpBAfter.LastID != 2 {
		t.Fatalf("archB complete 2-msg copy downgraded by incomplete 64K sibling: %+v", cpBAfter)
	}

	// Direct AcceptPushMessages with incomplete 1-msg 64K copy at same rev must also be refused cleanly!
	archPg, _ := origin.LocalArchiveMessages(ctx, "codex:cap", 0, MaxPage)
	rep, err := archB.AcceptPushMessages(ctx, Peer{ID: "o1", Name: "origin", Protocol: 1}, pushMessagesRequest{
		Key: "codex:cap", Page: 0, Epoch: ep, Rev: archPg.Rev,
		Format: archPg.Format, StructureLevel: archPg.StructureLevel,
		ArchiveFidelity: true, Messages: archPg.Messages, More: false,
	})
	if err != nil || !rep.AlreadyFresh {
		t.Fatalf("AcceptPushMessages incomplete downgrade = %+v err=%v, want AlreadyFresh=true err=nil", rep, err)
	}
	cpBAfterPush, _, _ := archB.Store.Cached(ctx, "o1", "codex:cap")
	if !cpBAfterPush.Complete || cpBAfterPush.MsgCount != 2 || cpBAfterPush.LastID != 2 {
		t.Fatalf("AcceptPushMessages overwrote complete 2-msg copy with truncated 1-msg copy: %+v", cpBAfterPush)
	}
}

// mergeDegradedMessage retains longer full text when incoming degraded text is
// a truncated prefix (or marked Truncated), while still adopting genuine
// non-prefix text edits.
func TestMergeDegradedMessageTextPreservation(t *testing.T) {
	full := strings.Repeat("x", 32<<10) + "SUFFIX-BEYOND-32K"
	prefix := full[:32<<10]
	oldMsg := Message{
		ID: 1, Role: "assistant", Time: 1000, Kind: "call", Structure: 2,
		Text: full, Thinking: "plan",
		Calls: []Call{{Call: "c1", Tool: "read", Output: "ok"}},
	}

	// 1. Degraded 32 KiB prefix must NOT truncate archived full_text.
	degradedPrefix := Message{ID: 1, Role: "assistant", Time: 1000, Text: prefix}
	merged, eff, preserved := mergeDegradedMessage(oldMsg, degradedPrefix, 2, 0)
	if !preserved || eff != 2 || merged.Text != full || len(merged.Calls) != 1 {
		t.Fatalf("prefix degradation = preserved:%v eff:%d textLen:%d calls:%d", preserved, eff, len(merged.Text), len(merged.Calls))
	}

	// 2. Genuine non-prefix text change IS adopted while keeping structured fields.
	degradedEdited := Message{ID: 1, Role: "assistant", Time: 1000, Text: "completely edited text"}
	merged2, _, preserved2 := mergeDegradedMessage(oldMsg, degradedEdited, 2, 0)
	if !preserved2 || merged2.Text != "completely edited text" || len(merged2.Calls) != 1 {
		t.Fatalf("non-prefix edit = preserved:%v text:%q calls:%d", preserved2, merged2.Text, len(merged2.Calls))
	}

	// 3. Explicitly truncated incoming text over non-truncated archived text preserves archived text.
	degradedTrunc := Message{ID: 1, Role: "assistant", Time: 1000, Text: "short", Truncated: true}
	merged3, _, _ := mergeDegradedMessage(oldMsg, degradedTrunc, 2, 0)
	if merged3.Text != full || merged3.Truncated {
		t.Fatalf("explicitly truncated incoming overwrote untruncated archived text: len=%d trunc=%v", len(merged3.Text), merged3.Truncated)
	}
}

// After a transient side-table degradation causes a degraded reconcile merge
// at rev=2, probe suppression must use bounded backoff rather than permanent
// suppression so same-rev recovery upgrades tail messages.
func TestSameRevRecoveryAfterDegradedReconcileBackoff(t *testing.T) {
	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	arch := net.machine("a1", "archive-a")
	arch.Archive = true
	arch.Self.Archive = true

	// Rev 1: healthy level-2 structured message 1.
	origin.src.put("codex:rec", "Recoverable", 1000, "m1")
	m1 := &origin.src.messages["codex:rec"][0]
	m1.Role = "assistant"
	m1.Kind = "call"
	m1.Structure = 2
	m1.Thinking = "first thought"
	m1.Calls = []Call{{Call: "c1", Tool: "read", Output: "ok", Files: []File{{Path: "/home/alice/a.go", Op: "read"}}}}
	s := origin.src.sessions["codex:rec"]
	s.Structure = 2
	origin.src.sessions["codex:rec"] = s
	origin.SyncLocal(ctx)
	arch.Round(ctx)

	// Rev 2: message 2 appended while source is transiently degraded to text-only (level 0),
	// keeping original ID=1 for message 1.
	savedM1 := *m1
	origin.src.messages["codex:rec"] = []Message{
		{ID: savedM1.ID, Seq: 1, Role: "assistant", Time: savedM1.Time, Text: "m1"},
		{ID: savedM1.ID + 1, Seq: 2, Role: "assistant", Time: 2000, Text: "m2"},
	}
	s = origin.src.sessions["codex:rec"]
	s.UpdatedAt = 2000
	s.Messages = 2
	s.Stamp = "rev2"
	s.Structure = 0
	origin.src.sessions["codex:rec"] = s
	origin.SyncLocal(ctx)

	// t=0: mirror merges degraded rev=2 -> msg1 keeps structure, msg2 is level 0, copy level drops to 0.
	arch.Round(ctx)
	cpDeg, ok, _ := arch.Store.Cached(ctx, "o1", "codex:rec")
	if !ok || cpDeg.Rev != 2 || cpDeg.StructureLevel == nil || *cpDeg.StructureLevel != 0 {
		t.Fatalf("after degraded rev=2 merge = %+v, want rev=2 level=0", cpDeg)
	}

	// Within backoff (t + 30s): Round does NOT spam probes.
	net.now = net.now.Add(30 * time.Second)
	net.reqMu.Lock()
	net.requests = nil
	net.reqMu.Unlock()
	arch.Round(ctx)
	net.reqMu.Lock()
	for _, req := range net.requests {
		if strings.HasPrefix(req, "/v1/sessions/messages") {
			net.reqMu.Unlock()
			t.Fatalf("unexpected probe during degraded backoff window: %s", req)
		}
	}
	net.reqMu.Unlock()

	// At t + 1m (still degraded): retries once, extends backoff (NOT permanent!).
	net.now = net.now.Add(35 * time.Second)
	arch.Round(ctx)

	// Now source recovers full level-2 structure at the SAME rev=2 (no rev bump!).
	origin.src.messages["codex:rec"][0] = savedM1
	origin.src.messages["codex:rec"][1] = Message{
		ID: savedM1.ID + 1, Seq: 2, Role: "assistant", Time: 2000, Kind: "call", Structure: 2,
		Text: "m2", Thinking: "tail thought",
		Calls: []Call{{Call: "c2", Tool: "edit", Output: "done", Files: []File{{Path: "/home/alice/b.go", Op: "change"}}}},
	}
	s.Structure = 2
	origin.src.sessions["codex:rec"] = s
	if _, err := origin.Store.db.Exec(`UPDATE sessions SET structure = 2 WHERE node = 'o1' AND key = 'codex:rec'`); err != nil {
		t.Fatal(err)
	}

	// Advance past second exponential backoff (2 * Interval) and run Round: must upgrade rev=2 to level=2!
	net.now = net.now.Add(2*Interval + time.Second)
	arch.Round(ctx)
	cpRec, ok, _ := arch.Store.Cached(ctx, "o1", "codex:rec")
	if !ok || cpRec.Rev != 2 || cpRec.Format != 1 || cpRec.StructureLevel == nil || *cpRec.StructureLevel != 2 {
		t.Fatalf("same-rev recovery failed after degraded backoff expired: %+v", cpRec)
	}
	r, err := arch.Read(ctx, "origin", "codex:rec", 0, 10)
	if err != nil || len(r.Messages) != 2 || r.Messages[1].Thinking != "tail thought" || len(r.Messages[1].Calls) != 1 {
		t.Fatalf("recovered tail message missing thinking/calls: %+v err=%v", r.Messages, err)
	}

	// Verify PushArchive path also uses bounded backoff for degraded reconcile and recovers at same rev!
	origin2 := net.machine("o2", "origin-push")
	arch2 := net.machine("a2", "archive-push")
	setOneWayArchive(net, arch2)
	origin2.src.put("codex:pushrec", "Push Recoverable", 1000, "pm1")
	pm1 := &origin2.src.messages["codex:pushrec"][0]
	pm1.Role = "assistant"
	pm1.Kind = "call"
	pm1.Structure = 2
	pm1.Time = 1000
	pm1.Calls = []Call{{Call: "c1", Tool: "read", Output: "ok", Files: []File{{Path: "/home/alice/p.go", Op: "read"}}}}
	ps := origin2.src.sessions["codex:pushrec"]
	ps.Structure = 2
	origin2.src.sessions["codex:pushrec"] = ps
	origin2.Round(ctx)
	savedPM1 := *pm1

	// Rev 2 degraded push -> reconciled with backoff TTL.
	origin2.src.messages["codex:pushrec"] = []Message{
		{ID: savedPM1.ID, Seq: 1, Role: "assistant", Time: 1000, Text: "pm1"},
		{ID: savedPM1.ID + 1, Seq: 2, Role: "assistant", Time: 2000, Text: "pm2"},
	}
	ps.UpdatedAt = 2000
	ps.Messages = 2
	ps.Stamp = "rev2"
	ps.Structure = 0
	origin2.src.sessions["codex:pushrec"] = ps
	origin2.Round(ctx)
	if cpP, ok, _ := arch2.Store.Cached(ctx, "o2", "codex:pushrec"); !ok || cpP.Rev != 2 || cpP.StructureLevel == nil || *cpP.StructureLevel != 0 {
		t.Fatalf("push degraded rev=2 = %+v, want rev=2 level=0", cpP)
	}
	// Recover at same rev=2, advance clock past backoff, push upgrades to level=2!
	origin2.src.messages["codex:pushrec"] = []Message{
		savedPM1,
		{ID: savedPM1.ID + 1, Seq: 2, Role: "assistant", Time: 2000, Kind: "call", Structure: 2, Text: "pm2", Thinking: "push tail thought",
			Calls: []Call{{Call: "c2", Tool: "edit", Output: "done", Files: []File{{Path: "/home/alice/p2.go", Op: "change"}}}}},
	}
	ps.Structure = 2
	origin2.src.sessions["codex:pushrec"] = ps
	if _, err := origin2.Store.db.Exec(`UPDATE sessions SET structure = 2 WHERE node = 'o2' AND key = 'codex:pushrec'`); err != nil {
		t.Fatal(err)
	}
	net.now = net.now.Add(Interval + time.Second)
	origin2.Round(ctx)
	if cpPRec, ok, _ := arch2.Store.Cached(ctx, "o2", "codex:pushrec"); !ok || cpPRec.Rev != 2 || cpPRec.StructureLevel == nil || *cpPRec.StructureLevel != 2 {
		t.Fatalf("push same-rev recovery failed after backoff: %+v", cpPRec)
	}
}

// When fetchCopy rejects a conflicting degraded replacement, Read must not
// report from="peer", stale=false; it must fall back to an online sibling
// archive that has expectedRev, or report from="cache", stale=true.
func TestDegradedRejectionReportsCacheStaleAndFallsBackToSibling(t *testing.T) {
	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	archA := net.machine("a1", "archive-a")
	archA.Archive = true
	archA.Self.Archive = true
	archB := net.machine("a2", "archive-b")
	archB.Archive = true
	archB.Self.Archive = true

	// Rev 1: healthy structured msg 1 mirrored on both archives.
	origin.src.put("codex:rej", "Reject Case", 1000, "v1")
	m1 := &origin.src.messages["codex:rej"][0]
	m1.Role = "assistant"
	m1.Kind = "call"
	m1.Structure = 2
	m1.Time = 1000
	m1.Calls = []Call{{Call: "c1", Tool: "read", Output: "ok"}}
	s := origin.src.sessions["codex:rej"]
	s.Structure = 2
	origin.src.sessions["codex:rej"] = s
	origin.SyncLocal(ctx)
	archA.Round(ctx)
	archB.Round(ctx)

	// Rev 2: healthy rev=2 exists on origin and is mirrored ONLY on archA.
	origin.src.put("codex:rej", "Reject Case", 2000, "v1", "v2 healthy")
	origin.src.messages["codex:rej"][0] = *m1
	origin.src.messages["codex:rej"][1] = Message{
		ID: 2, Seq: 2, Role: "assistant", Time: 2000, Kind: "text", Structure: 2, Text: "v2 healthy",
	}
	s = origin.src.sessions["codex:rej"]
	s.Structure = 2
	origin.src.sessions["codex:rej"] = s
	origin.SyncLocal(ctx)
	archA.Round(ctx) // archA now holds healthy rev=2

	// Now origin degrades with incompatible renumbering (same ID=1, conflicting Role="user" and Time=9999!).
	origin.src.messages["codex:rej"] = []Message{
		{ID: 1, Seq: 1, Role: "user", Time: 9999, Text: "corrupted renumbered"},
		{ID: 2, Seq: 2, Role: "assistant", Time: 2000, Text: "v2 degraded"},
	}
	s.Structure = 0
	origin.src.sessions["codex:rej"] = s
	// Pull rev=2 feed metadata onto archB without mirroring yet.
	if err := archB.Pull(ctx, Peer{ID: "o1", Name: "origin", Online: true, Addr: "o1", Protocol: 1}); err != nil {
		t.Fatal(err)
	}

	// Case 7a: sibling archA is offline -> archB Read rejects degraded rev=2 from origin
	// and MUST return From="cache", Stale=true, CopyRev=1!
	archA.online = false
	rCache, err := archB.Read(ctx, "origin", "codex:rej", 0, 10)
	if err != nil {
		t.Fatalf("Read fallback to cache: %v", err)
	}
	if rCache.From != "cache" || !rCache.Stale || rCache.CopyRev != 1 || len(rCache.Messages) != 1 {
		t.Fatalf("rejected degraded Read without sibling = from:%q stale:%v copyRev:%d len:%d note:%q, want cache/stale/rev=1",
			rCache.From, rCache.Stale, rCache.CopyRev, len(rCache.Messages), rCache.Note)
	}

	// Case 7b: sibling archA comes online with healthy rev=2 -> archB Read rejects
	// degraded origin and falls back to sibling archA, returning From="archive", Stale=false, CopyRev=2!
	archA.online = true
	rSib, err := archB.Read(ctx, "origin", "codex:rej", 0, 10)
	if err != nil {
		t.Fatalf("Read fallback to sibling archive: %v", err)
	}
	if rSib.From != "archive" || rSib.Stale || rSib.CopyRev != 2 || len(rSib.Messages) != 2 || rSib.Messages[1].Text != "v2 healthy" {
		t.Fatalf("rejected degraded Read with healthy sibling = from:%q stale:%v copyRev:%d len:%d, want archive/fresh/rev=2",
			rSib.From, rSib.Stale, rSib.CopyRev, len(rSib.Messages))
	}
}

// maybeReconcileDegradedCopy must enforce maxCopyBytes on the merged
// generation and mark complete=false when merged bytes exceed the cap.
func TestReconcileEnforcesMaxCopyBytes(t *testing.T) {
	oldMax := maxCopyBytes
	maxCopyBytes = 20_000
	t.Cleanup(func() { maxCopyBytes = oldMax })

	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	arch := net.machine("a1", "archive-a")
	arch.Archive = true
	arch.Self.Archive = true

	// Rev 1: msg 1 carries 14 KB structured output (<= 20 KB -> complete=true).
	origin.src.put("codex:fit", "Bounded Reconcile", 1000, "short")
	m1 := &origin.src.messages["codex:fit"][0]
	m1.Role = "assistant"
	m1.Kind = "call"
	m1.Structure = 2
	m1.Time = 1000
	m1.Calls = []Call{{Call: "c1", Tool: "bash", Output: strings.Repeat("S", 14_000)}}
	s := origin.src.sessions["codex:fit"]
	s.Structure = 2
	origin.src.sessions["codex:fit"] = s
	origin.SyncLocal(ctx)
	arch.Round(ctx)

	// Rev 2: degraded text-only msg 1 (same ID=1, 1 KB) + msg 2 (10 KB) = 11 KB <= 20 KB,
	// but merged msg 1 (14 KB) + msg 2 (10 KB) = 24 KB > 20 KB!
	m1ID := m1.ID
	origin.src.messages["codex:fit"] = []Message{
		{ID: m1ID, Seq: 1, Role: "assistant", Time: 1000, Text: "short"},
		{ID: m1ID + 1, Seq: 2, Role: "assistant", Time: 2000, Text: strings.Repeat("T", 10_000)},
	}
	s = origin.src.sessions["codex:fit"]
	s.UpdatedAt = 2000
	s.Messages = 2
	s.Stamp = "rev2"
	s.Structure = 0
	origin.src.sessions["codex:fit"] = s
	origin.SyncLocal(ctx)
	arch.Round(ctx)

	cp, ok, err := arch.Store.Cached(ctx, "o1", "codex:fit")
	if err != nil || !ok {
		t.Fatalf("Cached after bounded reconcile: ok=%v err=%v", ok, err)
	}
	rawBytes, err := arch.Store.copyRawBytes(ctx, "o1", "codex:fit", cp.gen)
	if err != nil {
		t.Fatal(err)
	}
	if rawBytes > int64(maxCopyBytes) {
		t.Fatalf("reconciled copy exceeded maxCopyBytes: rawBytes=%d > %d", rawBytes, maxCopyBytes)
	}
	if cp.Complete || cp.MsgCount != 1 {
		t.Fatalf("reconciled overflow copy = complete:%v count:%d, want complete=false count=1", cp.Complete, cp.MsgCount)
	}
	r, err := arch.Read(ctx, "origin", "codex:fit", 0, 10)
	if err != nil || len(r.Messages) != 1 || len(r.Messages[0].Calls) != 1 {
		t.Fatalf("msg 1 structure not preserved under maxCopyBytes cut: %+v err=%v", r.Messages, err)
	}
}

// An unreachable sibling archive (one-way hello online, dial refused) must be
// skipped for the rest of the round instead of failing on every backfill
// candidate, while per-session 404 misses keep backfilling others.
func TestUnreachableSiblingSkippedOncePerRound(t *testing.T) {
	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	archA := net.machine("a1", "archive-a")
	archA.Archive = true
	archA.Self.Archive = true
	archB := net.machine("a2", "archive-b")
	archB.Archive = true
	archB.Self.Archive = true

	// Seed 5 sessions on origin, pull feed onto archA (no copies yet), take origin offline.
	for i := range 5 {
		key := "codex:cand" + strconv.Itoa(i)
		origin.src.put(key, "Cand "+strconv.Itoa(i), int64(1000+i*100), "body "+strconv.Itoa(i))
		origin.src.messages[key][0].Kind = "text"
	}
	origin.SyncLocal(ctx)
	archB.Round(ctx) // archB mirrors all 5
	if err := archA.Pull(ctx, Peer{ID: "o1", Name: "origin", Online: true, Addr: "o1", Protocol: 1}); err != nil {
		t.Fatal(err)
	}
	origin.online = false

	// Case 9a: Round where PullArchive to archB fails with connection refused -> 0 /v1/archive/messages calls!
	origFetch := archA.Fetch
	dialErr := errors.New("dial tcp 192.168.1.25:24891: connection refused")
	msgCalls := 0
	archA.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if p.ID == "a2" {
			if strings.HasPrefix(path, "/v1/archive/messages") {
				msgCalls++
			}
			return dialErr
		}
		return origFetch(ctx, p, path, out)
	}
	archA.Round(ctx)
	if msgCalls != 0 {
		t.Fatalf("Round made %d /v1/archive/messages calls to sibling after PullArchive failed, want 0", msgCalls)
	}

	// Case 9b: Direct mirror() without PullArchive hits dialErr on candidate #1 -> stops after 1 attempt, not 5!
	msgCalls = 0
	archA.mirror(ctx)
	if msgCalls != 1 {
		t.Fatalf("mirror made %d /v1/archive/messages calls to unreachable sibling across 5 candidates, want 1", msgCalls)
	}

	// Case 9c: Per-session 404 on cand0 must NOT skip archB for cand1..cand4!
	archA.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if p.ID == "a2" && strings.Contains(path, "cand0") {
			return &link.StatusError{Status: http.StatusNotFound}
		}
		return origFetch(ctx, p, path, out)
	}
	archA.mirror(ctx)
	for i := 1; i < 5; i++ {
		key := "codex:cand" + strconv.Itoa(i)
		if cp, ok, _ := archA.Store.Cached(ctx, "o1", key); !ok || !cp.Complete {
			t.Fatalf("404 on cand0 blocked backfill of %s: cp=%+v ok=%v", key, cp, ok)
		}
	}
}

// An HTTP 5xx error on the newest (head) backfill candidate from a reachable
// sibling archive must back off only that key rather than skipping the sibling
// for the whole round and starving healthy older sessions behind it.
func TestSiblingHTTP500OnHeadKeyDoesNotStarveLaterBackfill(t *testing.T) {
	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	archA := net.machine("a1", "archive-a")
	archA.Archive = true
	archA.Self.Archive = true
	archB := net.machine("a2", "archive-b")
	archB.Archive = true
	archB.Self.Archive = true

	// codex:head has higher updated_at so ArchiveBackfillCandidates orders it first.
	origin.src.put("codex:older", "Older Healthy", 1000, "healthy older body")
	origin.src.messages["codex:older"][0].Kind = "text"
	origin.src.put("codex:head", "Failing Head", 2000, "failing head body")
	origin.src.messages["codex:head"][0].Kind = "text"
	origin.SyncLocal(ctx)
	archB.Round(ctx)

	if err := archA.Pull(ctx, Peer{ID: "o1", Name: "origin", Online: true, Addr: "o1", Protocol: 1}); err != nil {
		t.Fatal(err)
	}
	origin.online = false

	origFetch := archA.Fetch
	headCalls := 0
	archA.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if p.ID == "a2" && strings.HasPrefix(path, "/v1/archive/messages") && strings.Contains(path, "codex%3Ahead") {
			headCalls++
			return &link.StatusError{Status: http.StatusInternalServerError}
		}
		return origFetch(ctx, p, path, out)
	}

	// Round 1: codex:head hits HTTP 500, but codex:older MUST still backfill cleanly.
	archA.Round(ctx)
	if headCalls != 1 {
		t.Fatalf("headCalls = %d, want 1", headCalls)
	}
	if cpHead, ok, _ := archA.Store.Cached(ctx, "o1", "codex:head"); ok {
		t.Fatalf("failing head key should not be cached: %+v", cpHead)
	}
	if cpOlder, ok, _ := archA.Store.Cached(ctx, "o1", "codex:older"); !ok || !cpOlder.Complete {
		t.Fatalf("HTTP 500 on head key starved healthy older key backfill: cp=%+v ok=%v", cpOlder, ok)
	}

	// Round 2 (within per-key cooldown): codex:head is backed off -> 0 extra 500 calls.
	archA.Round(ctx)
	if headCalls != 1 {
		t.Fatalf("headCalls on immediate next round = %d, want 1 (per-key backoff)", headCalls)
	}
}

// Symmetric mirror promotes matching fidelity=0 copies via
// ?archive=1&if_last_id=...&if_prefix_hash=... with zero chunk writes, skips
// zero-call sessions, and throttles fidelity-only upgrades per round without
// starving new session mirroring.
func TestZeroTransferFidelityPromotionAndMirrorThrottle(t *testing.T) {
	oldCap := maxMirrorFidelityUpgradesPerRound
	maxMirrorFidelityUpgradesPerRound = 2
	t.Cleanup(func() { maxMirrorFidelityUpgradesPerRound = oldCap })

	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	arch := net.machine("a1", "archive-a")
	arch.Archive = true
	arch.Self.Archive = true

	// 1. Tool-call session matching 64K byte-for-byte (2 KiB output) -> zero-transfer promotion!
	origin.src.put("codex:same64k", "Same 64K", 10_000, "small tool")
	mSame := &origin.src.messages["codex:same64k"][0]
	mSame.Role = "assistant"
	mSame.Kind = "call"
	mSame.Structure = 2
	mSame.Calls = []Call{{Call: "c1", Tool: "bash", Output: strings.Repeat("A", 2<<10)}}
	sSame := origin.src.sessions["codex:same64k"]
	sSame.Structure = 2
	oneCall := int64(1)
	sSame.ToolCalls = &oneCall
	origin.src.sessions["codex:same64k"] = sSame

	// 2. Tool-call session whose 4K copy was truncated (16 KiB output) -> hash mismatch -> full 64K fetch!
	bigOut := "BIG-" + strings.Repeat("B", 16<<10) + "-END"
	origin.src.put("codex:diff64k", "Diff 64K", 9_000, "big tool")
	mDiff := &origin.src.messages["codex:diff64k"][0]
	mDiff.Role = "assistant"
	mDiff.Kind = "call"
	mDiff.Structure = 2
	mDiff.Calls = []Call{{Call: "c1", Tool: "bash", Output: bigOut}}
	sDiff := origin.src.sessions["codex:diff64k"]
	sDiff.Structure = 2
	sDiff.ToolCalls = &oneCall
	origin.src.sessions["codex:diff64k"] = sDiff

	// 3. Three zero-call sessions (tool_calls = 0): must NOT be probed for fidelity!
	zeroCalls := int64(0)
	for i := range 3 {
		k := "codex:nocall" + strconv.Itoa(i)
		origin.src.put(k, "No Call "+strconv.Itoa(i), int64(8000-i*100), "plain chat")
		origin.src.messages[k][0].Role = "assistant"
		origin.src.messages[k][0].Kind = "text"
		origin.src.messages[k][0].Structure = 2
		ss := origin.src.sessions[k]
		ss.Structure = 2
		ss.ToolCalls = &zeroCalls
		origin.src.sessions[k] = ss
	}
	// 4. Three more matching tool-call sessions to exercise the per-round cap of 2.
	for i := range 3 {
		k := "codex:extra" + strconv.Itoa(i)
		origin.src.put(k, "Extra "+strconv.Itoa(i), int64(7000-i*100), "extra tool")
		mm := &origin.src.messages[k][0]
		mm.Role = "assistant"
		mm.Kind = "call"
		mm.Structure = 2
		mm.Calls = []Call{{Call: "c1", Tool: "bash", Output: "small"}}
		ss := origin.src.sessions[k]
		ss.Structure = 2
		ss.ToolCalls = &oneCall
		origin.src.sessions[k] = ss
	}
	origin.SyncLocal(ctx)

	// Initial legacy 4 KiB mirror of all 8 sessions so every copy starts with fidelity=0.
	origFetch := arch.Fetch
	arch.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if p.ID == "o1" && strings.HasPrefix(path, "/v1/sessions/messages") {
			path = strings.ReplaceAll(path, "&archive=1", "")
		}
		return origFetch(ctx, p, path, out)
	}
	arch.Round(ctx)
	arch.Fetch = origFetch
	arch.probed = nil

	cpSameBefore, _, _ := arch.Store.Cached(ctx, "o1", "codex:same64k")
	if cpSameBefore.Fidelity != copyFidelityWire {
		t.Fatalf("setup same64k fidelity=%d, want 0", cpSameBefore.Fidelity)
	}

	// Add a brand-new unmirrored session codex:urgent; it MUST mirror in Round 1
	// ahead of fidelity-only upgrades!
	origin.src.put("codex:urgent", "Brand New", 1000, "brand new text")
	origin.src.messages["codex:urgent"][0].Role = "assistant"
	origin.src.messages["codex:urgent"][0].Kind = "text"
	origin.src.messages["codex:urgent"][0].Structure = 2
	origin.SyncLocal(ctx)

	// Round 1 (modern origin): should mirror codex:urgent + process at most 2
	// fidelity-only upgrades (codex:same64k zero-transfer, codex:diff64k full upgrade)
	// and send 0 requests for the 3 zero-call sessions!
	net.reqMu.Lock()
	net.requests = nil
	net.reqMu.Unlock()
	arch.Round(ctx)
	net.reqMu.Lock()
	reqs1 := append([]string(nil), net.requests...)
	net.reqMu.Unlock()

	if cpUrgent, ok, _ := arch.Store.Cached(ctx, "o1", "codex:urgent"); !ok || !cpUrgent.Complete {
		t.Fatalf("urgent new session was starved by fidelity upgrades: %+v ok=%v", cpUrgent, ok)
	}
	cpSameAfter, _, _ := arch.Store.Cached(ctx, "o1", "codex:same64k")
	if cpSameAfter.Fidelity != copyFidelityArchive || cpSameAfter.gen != cpSameBefore.gen {
		t.Fatalf("same64k was not promoted in-place with zero chunk writes: before=%+v after=%+v", cpSameBefore, cpSameAfter)
	}
	cpDiffAfter, _, _ := arch.Store.Cached(ctx, "o1", "codex:diff64k")
	if cpDiffAfter.Fidelity != copyFidelityArchive {
		t.Fatalf("diff64k was not upgraded to fidelity=1: %+v", cpDiffAfter)
	}
	rDiff, _ := arch.Read(ctx, "origin", "codex:diff64k", 0, 10)
	if len(rDiff.Messages) != 1 || rDiff.Messages[0].Calls[0].Output != bigOut {
		t.Fatalf("diff64k missing full 16 KiB output after mismatch upgrade: len=%d", len(rDiff.Messages[0].Calls[0].Output))
	}
	sameReqs := 0
	for _, req := range reqs1 {
		if strings.Contains(req, "nocall") {
			t.Fatalf("zero-call session was needlessly probed for fidelity: %s", req)
		}
		if strings.Contains(req, "same64k") {
			sameReqs++
		}
		if strings.Contains(req, "extra") {
			t.Fatalf("Round 1 exceeded maxMirrorFidelityUpgradesPerRound=2 by probing %s (reqs=%v)", req, reqs1)
		}
	}
	if sameReqs != 1 {
		t.Fatalf("same64k sent %d requests, want exactly 1 if_prefix_hash probe", sameReqs)
	}

	// Rounds 2 & 3 finish the remaining 3 extra tool-call sessions (2 + 1) in place.
	arch.Round(ctx)
	if cpE2, _, _ := arch.Store.Cached(ctx, "o1", "codex:extra2"); cpE2.Fidelity != copyFidelityWire {
		t.Fatalf("extra2 should wait until Round 3 under cap=2, got fidelity=%d", cpE2.Fidelity)
	}
	arch.Round(ctx)
	for i := range 3 {
		k := "codex:extra" + strconv.Itoa(i)
		if cp, _, _ := arch.Store.Cached(ctx, "o1", k); cp.Fidelity != copyFidelityArchive {
			t.Fatalf("%s not promoted by Round 3: %+v", k, cp)
		}
	}

	// Verify real HTTP PeerRoutes handler honors ?archive=1&if_last_id=...&if_prefix_hash=...
	mux := http.NewServeMux()
	origin.PeerRoutes(mux)
	w := httptest.NewRecorder()
	reqPath := "/v1/sessions/messages?key=codex:same64k&after=0&limit=1&archive=1&if_last_id=" +
		strconv.FormatInt(cpSameAfter.LastID, 10) + "&if_prefix_hash=" + cpSameAfter.PrefixHash
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, reqPath, nil))
	if w.Code != http.StatusOK {
		t.Fatalf("HTTP if_prefix_hash status = %d: %s", w.Code, w.Body.String())
	}
	var httpPg messagesPage
	if err := json.Unmarshal(w.Body.Bytes(), &httpPg); err != nil {
		t.Fatal(err)
	}
	if !httpPg.Unchanged || !httpPg.ArchiveFidelity || len(httpPg.Messages) != 0 {
		t.Fatalf("HTTP if_prefix_hash answer = %+v, want unchanged=true archive_fidelity=true messages=[]", httpPg)
	}
}

// A session explicitly forgotten (purged=1) locally must never resurrect in
// flat or grouped Search results from a sibling archive that has not yet
// received the forget.
func TestPurgedSessionNeverResurrectsFromSiblingSearch(t *testing.T) {
	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	archA := net.machine("a1", "archive-a")
	archA.Archive = true
	archA.Self.Archive = true
	archB := net.machine("a2", "archive-b")
	archB.Archive = true
	archB.Self.Archive = true

	origin.src.put("codex:secret", "Secret Session", 1000, "topsecret needle alpha")
	origin.src.messages["codex:secret"][0].Kind = "text"
	origin.src.put("codex:keep", "Kept Session", 2000, "topsecret needle beta")
	origin.src.messages["codex:keep"][0].Kind = "text"
	origin.src.put("codex:unmirrored", "Unmirrored", 3000, "topsecret needle gamma")
	origin.src.messages["codex:unmirrored"][0].Kind = "text"
	origin.SyncLocal(ctx)
	archA.Round(ctx)
	archB.Round(ctx)

	// Make archB partial (missing codex:unmirrored copy) so archB queries sibling archA during Search!
	_, _, _ = archB.Store.EvictOneCopy(ctx, "o1", "codex:unmirrored")

	// Take archA and origin offline, then Forget codex:secret on archB.
	origin.online = false
	archA.online = false
	if _, err := archB.Forget(ctx, "origin", "codex:secret"); err != nil {
		t.Fatal(err)
	}

	// Bring archA back online WITHOUT delivering pending forget yet (archA still indexes codex:secret!).
	archA.online = true

	// Flat search on archB: must return keep + unmirrored, NEVER codex:secret!
	resFlat, err := archB.Search(ctx, SearchQuery{Terms: []string{"topsecret"}, Limit: 20})
	if err != nil {
		t.Fatal(err)
	}
	var flatKeys []string
	for _, h := range resFlat.Hits {
		flatKeys = append(flatKeys, h.Key)
	}
	if slices.Contains(flatKeys, "codex:secret") {
		t.Fatalf("purged session codex:secret resurrected in flat search via sibling: %v", flatKeys)
	}
	if !slices.Contains(flatKeys, "codex:keep") || !slices.Contains(flatKeys, "codex:unmirrored") {
		t.Fatalf("expected non-purged hits in flat search, got %v", flatKeys)
	}

	// Grouped (BySession) search on archB: also must NEVER return codex:secret!
	resGrp, err := archB.Search(ctx, SearchQuery{Terms: []string{"topsecret"}, BySession: true, Limit: 20})
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range resGrp.Sessions {
		if g.Key == "codex:secret" {
			t.Fatalf("purged session codex:secret resurrected in grouped search via sibling: %+v", resGrp.Sessions)
		}
	}

	// Also verify the !held branch (when archB holds 0 copies for origin and falls back entirely to archA).
	_, _, _ = archB.Store.EvictOneCopy(ctx, "o1", "codex:keep")
	resFallback, err := archB.Search(ctx, SearchQuery{Terms: []string{"topsecret"}, Limit: 20})
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range resFallback.Hits {
		if h.Key == "codex:secret" {
			t.Fatalf("purged session codex:secret resurrected in !held fallback search: %+v", resFallback.Hits)
		}
	}
}

// Local archive search coverage must respect query structure requirements
// (e.g. --file needs level>=2) so a sibling's level-2 --file hit is not
// filtered out by a local complete level-1 copy of the same rev.
func TestSearchArchiveCoverageRespectsQueryStructureLevel(t *testing.T) {
	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	archA := net.machine("a1", "archive-a")
	archA.Archive = true
	archA.Self.Archive = true
	archB := net.machine("a2", "archive-b")
	archB.Archive = true
	archB.Self.Archive = true

	// Origin has codex:edit at rev=1, level=2 touching /home/alice/target.go.
	origin.src.put("codex:edit", "Edited Target", 1000, "edited file")
	m := &origin.src.messages["codex:edit"][0]
	m.Role = "assistant"
	m.Kind = "call"
	m.Structure = 2
	m.Calls = []Call{{Call: "c1", Tool: "edit", Files: []File{{Path: "/home/alice/target.go", Op: "change"}}}}
	s := origin.src.sessions["codex:edit"]
	s.Structure = 2
	origin.src.sessions["codex:edit"] = s
	origin.SyncLocal(ctx)
	ep, _ := origin.Store.FeedEpoch()

	// archA mirrors full level=2 copy.
	archB.online = false
	archA.Round(ctx)

	// archB receives same rev=1 feed and stores a COMPLETE level=1 copy (no Files!).
	archB.online = true
	if err := archB.Pull(ctx, Peer{ID: "o1", Name: "origin", Online: true, Addr: "o1", Protocol: 1}); err != nil {
		t.Fatal(err)
	}
	genB, err := archB.Store.NewCopy(ctx, "o1", "codex:edit")
	if err != nil {
		t.Fatal(err)
	}
	msgLvl1 := Message{
		ID: 1, Seq: 1, Role: "assistant", Time: 1000, Kind: "call", Structure: 1,
		Text: "edited file", Calls: []Call{{Call: "c1", Tool: "edit"}},
	}
	if err := archB.Store.AddToCopy(ctx, "o1", "codex:edit", genB, []Message{msgLvl1}); err != nil {
		t.Fatal(err)
	}
	lvl1 := 1
	if err := archB.Store.useCopy(ctx, "o1", "codex:edit", ep, genB, 1, true, 1, &lvl1, copyFidelityArchive, nextPrefixHash("", msgLvl1), true); err != nil {
		t.Fatal(err)
	}

	// Origin goes offline; user runs --file target.go on archB.
	// archB's local level-1 copy lacks level-2 files, so it MUST supplement from archA's level-2 copy!
	origin.online = false
	res, err := archB.Search(ctx, SearchQuery{File: "target.go", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Hits) != 1 || res.Hits[0].Key != "codex:edit" {
		t.Fatalf("archB --file search with local level=1 + sibling level=2 = %+v, want 1 hit for codex:edit", res.Hits)
	}
}

// An archive node's own expired archived_self sessions must be auto-backfilled
// from its sibling archive without archive_rev ping-pong, and remain locally
// readable and searchable even after the sibling goes offline.
func TestArchivedSelfAutoBackfilledAndSearchedOffline(t *testing.T) {
	net := newNetwork(t)
	archA := net.machine("a1", "archive-a")
	archA.Archive = true
	archA.Self.Archive = true
	archB := net.machine("a2", "archive-b")
	archB.Archive = true
	archB.Self.Archive = true

	// archA creates two own local sessions; archB mirrors both.
	archA.src.put("codex:myold", "Old Self Session", 1000, "ancient self needle")
	archA.src.messages["codex:myold"][0].Kind = "text"
	archA.src.messages["codex:myold"][0].Structure = 2
	archA.src.put("codex:mylive", "Live Self Session", 2000, "current live needle")
	archA.src.messages["codex:mylive"][0].Kind = "text"
	archA.src.messages["codex:mylive"][0].Structure = 2
	archA.SyncLocal(ctx)
	archB.Round(ctx)

	// codex:myold expires (>30 days) from archA's local Wake index; archB retains it as gone=1.
	delete(archA.src.sessions, "codex:myold")
	delete(archA.src.messages, "codex:myold")
	archA.SyncLocal(ctx)
	archB.Round(ctx)

	// archA runs Round: PullArchive populates archived_self AND backfill auto-fetches its copy from archB!
	archA.Round(ctx)
	cpSelf, ok, err := archA.Store.Cached(ctx, archA.Self.ID, "codex:myold")
	if err != nil || !ok || !cpSelf.Complete {
		t.Fatalf("archA did not auto-backfill its own archived_self copy: cp=%+v ok=%v err=%v", cpSelf, ok, err)
	}
	// Verify LocalChanges does NOT re-emit codex:myold as live and ArchiveChanges never emits self.
	localFeed, err := archA.LocalChanges(ctx, 0, MaxPage)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range localFeed.Changes {
		if c.Key == "codex:myold" && !c.Deleted {
			t.Fatalf("archA LocalChanges re-emitted archived_self as live: %+v", c)
		}
	}
	archFeedA, err := archA.ArchiveChanges(ctx, 0, MaxPage)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range archFeedA.Changes {
		if c.Node == archA.Self.ID {
			t.Fatalf("archA ArchiveChanges emitted self row (loop risk): %+v", c)
		}
	}
	// Verify 3 idle rounds produce zero archive_rev churn and zero backfill fetches.
	revA := maxArchiveRev(t, archA.Store)
	revB := maxArchiveRev(t, archB.Store)
	net.reqMu.Lock()
	net.requests = nil
	net.reqMu.Unlock()
	for i := range 3 {
		archA.Round(ctx)
		archB.Round(ctx)
		if gotA, gotB := maxArchiveRev(t, archA.Store), maxArchiveRev(t, archB.Store); gotA != revA || gotB != revB {
			t.Fatalf("idle round %d mutated archive_rev with archived_self: A %d->%d B %d->%d", i+1, revA, gotA, revB, gotB)
		}
	}
	net.reqMu.Lock()
	for _, req := range net.requests {
		if strings.HasPrefix(req, "/v1/archive/messages") {
			net.reqMu.Unlock()
			t.Fatalf("idle round re-fetched archived_self message copy: %s", req)
		}
	}
	net.reqMu.Unlock()

	// Now take sibling archB COMPLETELY OFFLINE!
	archB.online = false

	// archA must still Read AND Search its own archived_self session offline with Partial=false!
	texts, r, err := archA.readAll("archive-a", "codex:myold", 10)
	if err != nil || !slices.Equal(texts, []string{"ancient self needle"}) || r.From != "cache" || !r.Session.Gone || r.Stale {
		t.Fatalf("offline Read of backfilled archived_self = texts:%v from:%q gone:%v stale:%v err:%v",
			texts, r.From, r.Session.Gone, r.Stale, err)
	}
	sr, err := archA.Search(ctx, SearchQuery{Terms: []string{"ancient self needle"}, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(sr.Hits) != 1 || sr.Hits[0].Key != "codex:myold" {
		t.Fatalf("offline Search of backfilled archived_self hits = %+v, want codex:myold", sr.Hits)
	}
	for _, sn := range sr.Nodes {
		if sn.ID == archA.Self.ID && sn.Partial {
			t.Fatalf("offline Search of fully backfilled archived_self reported Partial=true: %+v", sn)
		}
	}
}

// Merging a sibling archive search result whose first-page hits are all
// deduplicated/filtered (changed == false) must still preserve the sibling's
// More, Partial, ScannedSince, and Note metadata.
func TestSiblingMergePreservesMetadataWhenAllHitsDeduplicated(t *testing.T) {
	dst := LocalSearchResult{
		Hits:    []SearchHit{{NodeID: "o1", Key: "codex:covered", ID: 1, Rev: 2, Time: 2000, Snippet: "hit"}},
		Partial: true,
		Note:    "1 sessions not searched (unmirrored copies)",
	}
	sib := LocalSearchResult{
		Hits:         []SearchHit{{NodeID: "o1", Key: "codex:covered", ID: 1, Rev: 2, Time: 2000, Snippet: "hit"}},
		More:         true,
		Partial:      true,
		ScannedSince: 42_000,
		Note:         "stopped at candidate limit",
	}
	covered := map[string]bool{"codex:covered": true}
	mergeSiblingArchiveResult("o1", &dst, sib, covered, SearchQuery{Limit: 10})

	if !dst.More {
		t.Fatal("mergeSiblingArchiveResult dropped sib.More when all hits were filtered/deduplicated")
	}
	if dst.ScannedSince != 42_000 {
		t.Fatalf("mergeSiblingArchiveResult ScannedSince = %d, want 42000", dst.ScannedSince)
	}
	if !strings.Contains(dst.Note, "stopped at candidate limit") {
		t.Fatalf("mergeSiblingArchiveResult dropped sib.Note: %q", dst.Note)
	}
	if !dst.Partial {
		t.Fatal("mergeSiblingArchiveResult cleared dst.Partial despite sibling partiality")
	}
}
