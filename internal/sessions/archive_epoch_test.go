package sessions

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestArchivePreservesCopiesAcrossOriginEpochReset(t *testing.T) {
	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.archive("a1", "archive")

	desk.src.putText("claude:old", "Expired from Wake", 1000, "ancient wisdom")
	desk.src.putText("claude:kept", "Still in Wake", 2000, "v1 text")
	desk.SyncLocal(ctx)
	arch.Round(ctx)

	desk.rebuildDB()
	desk.src.remove("claude:old")
	desk.src.addText("claude:kept", "v2 text")
	desk.SyncLocal(ctx)
	arch.Round(ctx)

	if oldSess, _, oldGone, oldOK, err := arch.Store.LookupAny(ctx, "d1", "claude:old"); err != nil || !oldOK || !oldGone || oldSess.Title != "Expired from Wake" {
		t.Fatalf("old session after epoch reset = %+v gone=%v ok=%v err=%v", oldSess, oldGone, oldOK, err)
	}
	if texts, r, err := arch.readAll("desk", "claude:old", 10); err != nil || !slices.Equal(texts, []string{"ancient wisdom"}) || r.Stale {
		t.Fatalf("reading preserved old session = %v stale=%v err=%v", texts, r.Stale, err)
	}
	if keptTexts, _, err := arch.readAll("desk", "claude:kept", 10); err != nil || !slices.Equal(keptTexts, []string{"v1 text", "v2 text"}) {
		t.Fatalf("kept session after epoch reset = %v, %v", keptTexts, err)
	}
}

func TestApplyArchiveCrossEpochProtection(t *testing.T) {
	desk, laptop, net := pair(t)
	arch := net.archive("a1", "archive")

	desk.src.put("claude:k1", "E1 initial", 1000, "e1 m1")
	desk.src.put("claude:old", "E1 expired", 900, "old text")
	desk.SyncLocal(ctx)
	for i := range 8 {
		desk.src.add("claude:k1", "e1 extra "+strings.Repeat("x", i+1))
		desk.SyncLocal(ctx)
	}
	e1, err := desk.Store.Epoch()
	if err != nil {
		t.Fatal(err)
	}
	arch.Round(ctx)
	laptop.Round(ctx)

	desk.rebuildDB()
	desk.src.remove("claude:old")
	desk.src.put("claude:k1", "E2 rebuilt title", 5000, "e2 fresh body")
	desk.SyncLocal(ctx)
	e2, err := desk.Store.Epoch()
	if err != nil || e2 == e1 {
		t.Fatalf("expected new epoch: e1=%q e2=%q err=%v", e1, e2, err)
	}

	if err := laptop.Pull(ctx, desk.peer()); err != nil {
		t.Fatal(err)
	}
	if meta, ok, err := laptop.Store.lookupMeta(ctx, "d1", "claude:k1"); err != nil || !ok || meta.Rev != 1 || meta.Epoch != e2 || meta.Session.Title != "E2 rebuilt title" {
		t.Fatalf("laptop direct E2 lookup = %+v ok=%v err=%v", meta, ok, err)
	}

	laggingLive := []archiveChange{
		{ArchiveRev: 100, Node: "d1", NodeName: "desk", NodeEpoch: e1, Change: Change{Rev: 90, Session: Session{Key: "claude:k1", Agent: "claude", Title: "Lagging E1 live", UpdatedAt: 1000}}},
		{ArchiveRev: 101, Node: "d1", NodeName: "desk", NodeEpoch: e1, Change: Change{Rev: 91, Gone: true, Session: Session{Key: "claude:k1", Agent: "claude", Title: "Lagging E1 gone", UpdatedAt: 1000}}},
		{ArchiveRev: 102, Node: "d1", NodeName: "desk", NodeEpoch: e1, Change: Change{Rev: 92, Session: Session{Key: "claude:old", Agent: "claude", Title: "Lagging E1 live old", UpdatedAt: 900}}},
	}
	if err := laptop.Store.ApplyArchive(ctx, laptop.Self.ID, "a1", "arch-e", laggingLive, 102, true); err != nil {
		t.Fatal(err)
	}
	if meta, ok, err := laptop.Store.lookupMeta(ctx, "d1", "claude:k1"); err != nil || !ok || meta.Gone || meta.Rev != 1 || meta.Epoch != e2 || meta.Session.Title != "E2 rebuilt title" {
		t.Fatalf("lagging E1 archive overwrote direct E2 session: %+v ok=%v err=%v", meta, ok, err)
	}
	if _, _, _, oldOK, _ := laptop.Store.LookupAny(ctx, "d1", "claude:old"); oldOK {
		t.Fatal("lagging E1 non-gone archive entry resurrected claude:old in E2")
	}

	arch.Round(ctx)
	if err := laptop.PullArchive(ctx, arch.peer()); err != nil {
		t.Fatal(err)
	}
	if oldMeta, oldOK, err := laptop.Store.lookupMeta(ctx, "d1", "claude:old"); err != nil || !oldOK || !oldMeta.Gone || oldMeta.Epoch != e1 {
		t.Fatalf("older-epoch gone claude:old = %+v ok=%v err=%v", oldMeta, oldOK, err)
	}
	if texts, r, err := laptop.readAll("desk", "claude:old", 10); err != nil || !slices.Equal(texts, []string{"old text"}) || r.From != "archive" || r.Stale {
		t.Fatalf("reading E1 gone claude:old after E2 rebuild: texts=%v from=%q stale=%v err=%v", texts, r.From, r.Stale, err)
	}
}

func TestCopyFreshnessVerifiesEpoch(t *testing.T) {
	desk, laptop, net := pair(t)
	arch := net.archive("a1", "archive")

	desk.src.put("claude:k1", "E1 title", 1000, "e1 msg")
	desk.SyncLocal(ctx)
	for i := range 5 {
		desk.src.add("claude:k1", "e1 more "+strings.Repeat("y", i+1))
		desk.SyncLocal(ctx)
	}
	e1, _ := desk.Store.Epoch()
	arch.Round(ctx)
	laptop.Round(ctx)
	desk.src.remove("claude:k1")
	desk.SyncLocal(ctx)
	arch.Round(ctx)
	laptop.Round(ctx)
	if _, _, err := laptop.readAll("desk", "claude:k1", 20); err != nil {
		t.Fatal(err)
	}
	if haveE1, ok, err := laptop.Store.Cached(ctx, "d1", "claude:k1"); err != nil || !ok || haveE1.Epoch != e1 || haveE1.Rev < 5 {
		t.Fatalf("cached E1 copy = %+v ok=%v err=%v", haveE1, ok, err)
	}

	desk.rebuildDB()
	desk.src.put("claude:k1", "E2 title", 5000, "e2 brand new")
	desk.SyncLocal(ctx)
	e2, _ := desk.Store.Epoch()
	if err := laptop.Pull(ctx, desk.peer()); err != nil {
		t.Fatal(err)
	}

	gen, err := laptop.Store.NewCopy(ctx, "d1", "claude:k1")
	if err != nil {
		t.Fatal(err)
	}
	if err := laptop.Store.useCopy(ctx, "d1", "claude:k1", e1, gen, 99, true, 1, nil, copyFidelityArchive, "", true); !errors.Is(err, ErrFeedChanged) {
		t.Fatalf("useCopy(allowArchive) with wrong epoch = %v, want ErrFeedChanged", err)
	}
	if err := laptop.Store.UseCopy(ctx, "d1", "claude:k1", e1, gen, 99, true, 1, nil); !errors.Is(err, ErrFeedChanged) {
		t.Fatalf("UseCopy with wrong epoch = %v, want ErrFeedChanged", err)
	}

	desk.online = false
	if texts, r, err := laptop.readAll("desk", "claude:k1", 20); err != nil || r.From != "cache" || !r.Stale || len(texts) == 0 {
		t.Fatalf("read with mismatched copy epoch while desk offline: from=%q stale=%v texts=%v err=%v", r.From, r.Stale, texts, err)
	}

	desk.online = true
	arch.Round(ctx)
	desk.online = false
	if texts, r, err := laptop.readAll("desk", "claude:k1", 20); err != nil || r.From != "archive" || r.Stale || !slices.Equal(texts, []string{"e2 brand new"}) {
		t.Fatalf("read E2/rev=1 from archive over cached E1/rev=6: from=%q stale=%v texts=%v err=%v", r.From, r.Stale, texts, err)
	}
	if haveE2, ok, err := laptop.Store.Cached(ctx, "d1", "claude:k1"); err != nil || !ok || haveE2.Epoch != e2 || haveE2.Rev != 1 {
		t.Fatalf("updated cached copy = %+v ok=%v err=%v", haveE2, ok, err)
	}
}

func TestApplyArchiveAdoptsNewerRebuiltEpochWhileRejectingLagging(t *testing.T) {
	desk, laptop, net := pair(t)
	arch := net.archive("a1", "archive")

	desk.src.put("claude:old", "E1 expired", 1000, "old body")
	desk.src.put("claude:unmirrored", "E1 unmirrored", 1500, "unmirrored body")
	desk.src.put("claude:kept", "E1 kept", 2000, "e1 kept body")
	arch.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if strings.Contains(path, "claude%3Aunmirrored") {
			return errors.New("skip mirror")
		}
		return net.fetch(ctx, p, path, out)
	}
	desk.SyncLocal(ctx)
	e1, err := desk.Store.Epoch()
	if err != nil {
		t.Fatal(err)
	}
	arch.Round(ctx)
	laptop.Round(ctx)
	t1 := net.now.UnixMilli()

	net.now = net.now.Add(2 * time.Minute)
	desk.rebuildDB()
	desk.src.remove("claude:old")
	desk.src.remove("claude:unmirrored")
	desk.src.put("claude:kept", "E2 kept updated", 4000, "e2 kept body")
	desk.src.put("claude:new", "E2 brand new", 5000, "e2 new body")
	desk.SyncLocal(ctx)
	e2, err := desk.Store.Epoch()
	if err != nil || e2 == e1 {
		t.Fatalf("expected new epoch: e1=%q e2=%q err=%v", e1, e2, err)
	}

	arch.Fetch = net.fetch
	arch.Round(ctx)
	desk.online = false
	laptop.Round(ctx)

	if feed, err := laptop.Store.Feed(ctx, "d1"); err != nil || feed.Epoch != e2 || feed.Cursor != 0 {
		t.Fatalf("laptop feed after adopting E2 via archive = %+v, %v", feed, err)
	}
	if _, _, _, ok, _ := laptop.Store.LookupAny(ctx, "d1", "claude:unmirrored"); ok {
		t.Fatal("superseded E1 unmirrored session survived E2 adoption")
	}
	if m, ok, err := laptop.Store.lookupMeta(ctx, "d1", "claude:new"); err != nil || !ok || m.Gone || m.Epoch != e2 {
		t.Fatalf("adopted E2 claude:new = %+v ok=%v err=%v", m, ok, err)
	}
	if m, ok, err := laptop.Store.lookupMeta(ctx, "d1", "claude:kept"); err != nil || !ok || m.Gone || m.Epoch != e2 || m.Session.Title != "E2 kept updated" {
		t.Fatalf("adopted E2 claude:kept = %+v ok=%v err=%v", m, ok, err)
	}
	if m, ok, err := laptop.Store.lookupMeta(ctx, "d1", "claude:old"); err != nil || !ok || !m.Gone || m.Epoch != e1 {
		t.Fatalf("preserved E1 gone claude:old = %+v ok=%v err=%v", m, ok, err)
	}
	if texts, r, err := laptop.readAll("desk", "claude:new", 10); err != nil || r.From != "archive" || r.Stale || !slices.Equal(texts, []string{"e2 new body"}) {
		t.Fatalf("read adopted E2 session from archive: texts=%v from=%q stale=%v err=%v", texts, r.From, r.Stale, err)
	}

	lagging := []archiveChange{{
		ArchiveRev: 999, Node: "d1", NodeName: "desk", NodeEpoch: e1, OriginSyncedAt: t1,
		Change: Change{Rev: 50, Session: Session{Key: "claude:kept", Agent: "claude", Title: "Lagging E1", UpdatedAt: 1000}},
	}}
	if err := laptop.Store.ApplyArchive(ctx, laptop.Self.ID, "a2", "lag-arch", lagging, 999, true); err != nil {
		t.Fatal(err)
	}
	if keptAfter, _, _ := laptop.Store.lookupMeta(ctx, "d1", "claude:kept"); keptAfter.Epoch != e2 || keptAfter.Session.Title != "E2 kept updated" {
		t.Fatalf("lagging E1 OriginSyncedAt rolled back E2: %+v", keptAfter)
	}

	pg, err := arch.ArchiveChanges(ctx, 0, MaxPage)
	if err != nil {
		t.Fatal(err)
	}
	for _, ch := range pg.Changes {
		if ch.Key == "claude:old" && ch.NodeEpoch == e1 && ch.OriginSyncedAt != 0 {
			t.Fatalf("older-epoch E1 entry leaked E2 OriginSyncedAt: %+v", ch)
		}
		if ch.Key == "claude:new" && ch.NodeEpoch == e2 && ch.OriginSyncedAt <= t1 {
			t.Fatalf("current-epoch E2 entry missing OriginSyncedAt > T1: %+v", ch)
		}
	}
}

func TestDualArchiveSameEpochLaggingLiveDoesNotReviveGone(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	archA, archB := net.archive("a1", "archive-a"), net.archive("a2", "archive-b")
	laptopAB, laptopBA := net.machine("l1", "laptop-ab"), net.machine("l2", "laptop-ba")

	desk.src.put("claude:s1", "Session 1", 1000, "hello")
	desk.SyncLocal(ctx)
	archA.Round(ctx)
	archB.Round(ctx)

	desk.src.remove("claude:s1")
	desk.SyncLocal(ctx)
	archA.Round(ctx)

	if err := laptopAB.PullArchive(ctx, archA.peer()); err != nil {
		t.Fatal(err)
	}
	if err := laptopAB.PullArchive(ctx, archB.peer()); err != nil {
		t.Fatal(err)
	}
	if err := laptopBA.PullArchive(ctx, archB.peer()); err != nil {
		t.Fatal(err)
	}
	if err := laptopBA.PullArchive(ctx, archA.peer()); err != nil {
		t.Fatal(err)
	}
	for name, lp := range map[string]*machine{"A->B": laptopAB, "B->A": laptopBA} {
		if m, ok, err := lp.Store.lookupMeta(ctx, "d1", "claude:s1"); err != nil || !ok || !m.Gone || m.Rev != 2 || m.LiveRev != 1 {
			t.Fatalf("%s: lookupMeta = rev=%d liveRev=%d gone=%v ok=%v err=%v", name, m.Rev, m.LiveRev, m.Gone, ok, err)
		}
	}

	desk.src.put("claude:s1", "Session 1 Recreated", 3000, "hello again")
	desk.SyncLocal(ctx)
	archB.Round(ctx)
	if err := laptopAB.PullArchive(ctx, archB.peer()); err != nil {
		t.Fatal(err)
	}
	if m, ok, err := laptopAB.Store.lookupMeta(ctx, "d1", "claude:s1"); err != nil || !ok || m.Gone || m.Rev != 3 || m.Session.Title != "Session 1 Recreated" {
		t.Fatalf("recreated at higher rev: meta=%+v ok=%v err=%v", m, ok, err)
	}
}

// An old-epoch gone record published with origin_synced_at=0 must never be stamped with local
// receive time or revert a newer epoch on either a sibling archive or a light node.
func TestOldGoneZeroOriginSyncedAtDoesNotRevertNewerEpoch(t *testing.T) {
	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	archA, archB, archLag := net.archive("a1", "archive-a"), net.archive("a2", "archive-b"), net.archive("a3", "archive-lag")
	light := net.machine("l1", "light")

	net.now = time.UnixMilli(100_000)
	origin.src.putText("codex:old1", "Old E1 Session", 1000, "e1 content")
	origin.SyncLocal(ctx)
	e1, _ := origin.Store.FeedEpoch()
	archA.Round(ctx)
	archLag.Round(ctx)

	net.now = time.UnixMilli(200_000)
	origin.resetEpoch(t)
	origin.src.putText("codex:live2", "New E2 Session", 2000, "e2 content")
	origin.SyncLocal(ctx)
	e2, _ := origin.Store.FeedEpoch()

	if err := archA.Pull(ctx, origin.peer()); err != nil {
		t.Fatal(err)
	}
	if err := archA.Store.EnsureArchiveRevs(ctx, archA.Self.ID); err != nil {
		t.Fatal(err)
	}
	pgA, err := archA.ArchiveChanges(ctx, 0, MaxPage)
	if err != nil {
		t.Fatal(err)
	}
	var oldChange archiveChange
	foundOld := false
	for _, c := range pgA.Changes {
		if c.Node == "o1" && c.Key == "codex:old1" {
			oldChange, foundOld = c, true
		}
	}
	if !foundOld || !oldChange.Gone || oldChange.NodeEpoch != e1 || oldChange.OriginSyncedAt != 0 {
		t.Fatalf("archA E1 gone change = %+v found=%v, want gone=true epoch=%s origin_synced_at=0", oldChange, foundOld, e1)
	}

	net.now = time.UnixMilli(500_000)
	if err := archB.Store.applyArchive(ctx, archB.Self.ID, archA.Self.ID, pgA.Epoch, []archiveChange{oldChange}, oldChange.ArchiveRev, true, true); err != nil {
		t.Fatal(err)
	}
	if feedB, err := archB.Store.Feed(ctx, "o1"); err != nil || !feedB.SyncedAt.IsZero() {
		t.Fatalf("archB synthesized local time into nodes.synced_at: %+v (%v)", feedB, err)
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
			t.Fatalf("archB re-exported non-zero origin_synced_at=%d", c.OriginSyncedAt)
		}
	}

	if err := archA.PullArchive(ctx, archB.peer()); err != nil {
		t.Fatal(err)
	}
	if feedA, _ := archA.Store.Feed(ctx, "o1"); feedA.Epoch != e2 {
		t.Fatalf("archA reverted epoch %q -> %q", e2, feedA.Epoch)
	}
	if meta, ok, err := archA.Store.lookupMeta(ctx, "o1", "codex:live2"); err != nil || !ok || meta.Gone || meta.Epoch != e2 {
		t.Fatalf("archA lost unmirrored E2 live session: meta=%+v ok=%v err=%v", meta, ok, err)
	}

	origin.online, archB.online = false, false
	if err := light.PullArchive(ctx, archA.peer()); err != nil {
		t.Fatal(err)
	}
	if err := light.PullArchive(ctx, archLag.peer()); err != nil {
		t.Fatal(err)
	}
	if feedL, _ := light.Store.Feed(ctx, "o1"); feedL.Epoch != e2 {
		t.Fatalf("light node reverted from E2 (%s) to %s", e2, feedL.Epoch)
	}
	if meta, ok, err := light.Store.lookupMeta(ctx, "o1", "codex:live2"); err != nil || !ok || meta.Gone || meta.Session.Title != "New E2 Session" {
		t.Fatalf("light node E2 session corrupted: meta=%+v ok=%v err=%v", meta, ok, err)
	}
	if meta, ok, _ := light.Store.lookupMeta(ctx, "o1", "codex:old1"); !ok || !meta.Gone || meta.Epoch != e1 {
		t.Fatalf("light node E1 gone entry altered: meta=%+v ok=%v", meta, ok)
	}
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

// Cross-epoch switch with an unmirrored old-epoch session at a high rev drops the old row
// instead of blocking new-epoch rev=1.
func TestCrossEpochSwitchDoesNotCarryOldRevToNewEpoch(t *testing.T) {
	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	archA, archB := net.archive("a1", "archive-a"), net.archive("a2", "archive-b")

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

	net.now = time.UnixMilli(200_000)
	origin.src.putText("codex:same", "New E2 Rev 1", 2000, "fresh e2 message")
	origin.SyncLocal(ctx)
	e2, _ := origin.Store.FeedEpoch()

	archB.online = false
	archA.Round(ctx)
	origin.online, archB.online = false, true

	archB.Round(ctx)
	if metaB, ok, err := archB.Store.lookupMeta(ctx, "o1", "codex:same"); err != nil || !ok || metaB.Gone || metaB.Epoch != e2 || metaB.Rev != 1 || metaB.Session.Title != "New E2 Rev 1" {
		t.Fatalf("archB after cross-epoch switch = meta:%+v ok:%v err:%v", metaB, ok, err)
	}
	if cpB, ok, err := archB.Store.Cached(ctx, "o1", "codex:same"); err != nil || !ok || !cpB.Complete {
		t.Fatalf("archB did not backfill E2 rev=1 copy: cp=%+v ok=%v err=%v", cpB, ok, err)
	}

	archA.Round(ctx)
	if metaA, ok, err := archA.Store.lookupMeta(ctx, "o1", "codex:same"); err != nil || !ok || metaA.Gone || metaA.Epoch != e2 || metaA.Rev != 1 {
		t.Fatalf("archA infected after pulling archB: meta=%+v ok=%v err=%v", metaA, ok, err)
	}
	revA, revB := maxArchiveRev(t, archA.Store), maxArchiveRev(t, archB.Store)
	for i := range 3 {
		archA.Round(ctx)
		archB.Round(ctx)
		if gotA, gotB := maxArchiveRev(t, archA.Store), maxArchiveRev(t, archB.Store); gotA != revA || gotB != revB {
			t.Fatalf("idle round %d churned archive_rev: A %d->%d B %d->%d", i+1, revA, gotA, revB, gotB)
		}
	}
}

// An archive node's expired archived_self sessions auto-backfill from its sibling without ping-pong
// and remain readable/searchable offline.
func TestArchivedSelfAutoBackfilledAndSearchedOffline(t *testing.T) {
	net := newNetwork(t)
	archA, archB := net.archive("a1", "archive-a"), net.archive("a2", "archive-b")

	archA.src.putStructured("codex:myold", "Old Self Session", 1000, "ancient self needle")
	archA.src.putStructured("codex:mylive", "Live Self Session", 2000, "current live needle")
	archA.SyncLocal(ctx)
	archB.Round(ctx)

	archA.src.remove("codex:myold")
	archA.SyncLocal(ctx)
	archB.Round(ctx)

	archA.Round(ctx)
	if cpSelf, ok, err := archA.Store.Cached(ctx, archA.Self.ID, "codex:myold"); err != nil || !ok || !cpSelf.Complete {
		t.Fatalf("archA did not auto-backfill archived_self copy: cp=%+v ok=%v err=%v", cpSelf, ok, err)
	}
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

	revA, revB := maxArchiveRev(t, archA.Store), maxArchiveRev(t, archB.Store)
	net.resetRequests()
	for i := range 3 {
		archA.Round(ctx)
		archB.Round(ctx)
		if gotA, gotB := maxArchiveRev(t, archA.Store), maxArchiveRev(t, archB.Store); gotA != revA || gotB != revB {
			t.Fatalf("idle round %d mutated archive_rev: A %d->%d B %d->%d", i+1, revA, gotA, revB, gotB)
		}
	}
	for _, req := range net.snapshotRequests() {
		if strings.HasPrefix(req, "/v1/archive/messages") {
			t.Fatalf("idle round re-fetched archived_self copy: %s", req)
		}
	}

	archB.online = false
	if texts, r, err := archA.readAll("archive-a", "codex:myold", 10); err != nil || !slices.Equal(texts, []string{"ancient self needle"}) || r.From != "cache" || !r.Session.Gone || r.Stale {
		t.Fatalf("offline Read of archived_self = texts:%v from:%q gone:%v stale:%v err:%v", texts, r.From, r.Session.Gone, r.Stale, err)
	}
	sr, err := archA.Search(ctx, SearchQuery{Terms: []string{"ancient self needle"}, Limit: 10})
	if err != nil || len(sr.Hits) != 1 || sr.Hits[0].Key != "codex:myold" {
		t.Fatalf("offline Search of archived_self = %+v, %v", sr, err)
	}
	for _, sn := range sr.Nodes {
		if sn.ID == archA.Self.ID && sn.Partial {
			t.Fatalf("offline Search of backfilled archived_self reported Partial=true: %+v", sn)
		}
	}
}
