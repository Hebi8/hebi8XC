package sessions

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestPureArchiveEmptyLocalSourceAndLaterIndex(t *testing.T) {
	net := newNetwork(t)
	arch := net.archive("a1", "archive")

	// Case 1: Combined where both Wake and ACP return ErrNoIndex.
	wakeSrc, acpSrc := newSource(), newSource()
	wakeSrc.err, acpSrc.err = ErrNoIndex, ErrNoIndex
	arch.Source = &Combined{Wake: wakeSrc, ACP: acpSrc}
	arch.Round(ctx)

	if note := arch.localNote(); note != "" {
		t.Fatalf("pure archive node reported unshared note: %q", note)
	}
	l := arch.list(Query{})
	if len(l.Nodes) != 1 || !l.Nodes[0].Archive || l.Nodes[0].Note != "" || l.Nodes[0].Sessions != 0 {
		t.Fatalf("pure archive listing nodes = %+v", l.Nodes)
	}
	localRes, err := arch.LocalSearch(ctx, SearchQuery{Terms: []string{"anything"}, Limit: 50})
	if err != nil || localRes.Partial || len(localRes.Hits) != 0 || localRes.Hits == nil {
		t.Fatalf("pure archive LocalSearch = %+v, %v", localRes, err)
	}
	netRes, err := arch.Search(ctx, SearchQuery{Terms: []string{"anything"}, Limit: 50})
	if err != nil || len(netRes.Nodes) != 1 || netRes.Nodes[0].Searched != "live" || netRes.Nodes[0].Partial || netRes.Nodes[0].Note != "" {
		t.Fatalf("pure archive Search = %+v, %v", netRes, err)
	}
	mux := http.NewServeMux()
	arch.PeerRoutes(mux)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", "/v1/sessions/search?q=anything", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("peer search status = %d: %s", w.Code, w.Body.String())
	}

	// Case 2: Source is nil on pure archive.
	arch.Source = nil
	if note := arch.localNote(); note != "" {
		t.Fatalf("nil-source archive node note = %q", note)
	}
	if localRes, err = arch.LocalSearch(ctx, SearchQuery{Terms: []string{"x"}, Limit: 50}); err != nil || localRes.Partial {
		t.Fatalf("nil-source archive LocalSearch = %+v, %v", localRes, err)
	}

	// Case 3: Wake index appears later; Combined picks it up automatically.
	arch.Source = &Combined{Wake: wakeSrc, ACP: acpSrc}
	wakeSrc.err = nil
	wakeSrc.put("claude:late", "Created later", 5000, "fresh archive local needle")
	arch.Round(ctx)
	if l = arch.list(Query{}); len(l.Sessions) != 1 || l.Sessions[0].Key != "claude:late" {
		t.Fatalf("archive did not pick up later index: %+v", l.Sessions)
	}
	if localRes, err = arch.LocalSearch(ctx, SearchQuery{Terms: []string{"needle"}, Limit: 50}); err != nil || len(localRes.Hits) != 1 || localRes.Hits[0].Key != "claude:late" {
		t.Fatalf("archive did not search later index: %+v, %v", localRes, err)
	}
}

func TestArchiveEagerMirroringAndFaultIsolation(t *testing.T) {
	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.archive("a1", "archive")

	desk.src.putText("claude:good1", "Good 1", 3000, "hello one")
	desk.src.putText("claude:bad", "Bad", 2000, "boom")
	desk.src.putText("claude:good2", "Good 2", 1000, "hello two")

	failBad := true
	arch.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if failBad && strings.Contains(path, "claude%3Abad") {
			return errors.New("transient read failure")
		}
		return net.fetch(ctx, p, path, out)
	}

	desk.SyncLocal(ctx)
	arch.Round(ctx)
	for _, k := range []string{"claude:good1", "claude:good2"} {
		if !arch.hasCopy("d1", k) {
			t.Fatalf("archive did not mirror %s despite bad sibling", k)
		}
	}
	if arch.hasCopy("d1", "claude:bad") {
		t.Fatal("bad session should not be cached yet")
	}

	r, err := arch.ArchiveSearch(ctx, "d1", SearchQuery{Terms: []string{"hello"}, Limit: 50}, false)
	if err != nil || !r.Partial || !strings.Contains(r.Note, "unmirrored copies in 1 matching session(s)") || len(r.Hits) != 2 {
		t.Fatalf("ArchiveSearch with unmirrored copy = %+v, %v", r, err)
	}

	failBad = false
	arch.Round(ctx)
	if !arch.hasCopy("d1", "claude:bad") {
		t.Fatal("recovered session was not mirrored on next Round")
	}
	if r, err = arch.ArchiveSearch(ctx, "d1", SearchQuery{Terms: []string{"hello"}, Limit: 50}, false); err != nil || r.Partial || len(r.Hits) != 2 {
		t.Fatalf("ArchiveSearch after full mirror = %+v, %v", r, err)
	}

	desk.src.addText("claude:good1", "new update")
	desk.SyncLocal(ctx)
	if err := arch.Pull(ctx, desk.peer()); err != nil {
		t.Fatal(err)
	}
	if r, err = arch.ArchiveSearch(ctx, "d1", SearchQuery{Terms: []string{"hello"}, Limit: 50}, false); err != nil || !r.Partial || !strings.Contains(r.Note, "unmirrored copies in 1 matching session(s)") {
		t.Fatalf("ArchiveSearch with stale copy = %+v, %v", r, err)
	}
	arch.Round(ctx)
	if r, err = arch.ArchiveSearch(ctx, "d1", SearchQuery{Terms: []string{"new update"}, Limit: 50}, false); err != nil || r.Partial || len(r.Hits) != 1 {
		t.Fatalf("ArchiveSearch after re-mirror = %+v, %v", r, err)
	}
}

func TestRetentionGoneBothArrivalOrdersAndSelfArchived(t *testing.T) {
	desk, laptop, net := pair(t)
	arch := net.archive("a1", "archive")

	desk.src.putStructured("claude:orderA", "Order A 30-day session", 3000, "alpha needle")
	desk.src.putStructured("claude:orderB", "Order B 30-day session", 2000, "beta needle")
	desk.src.putStructured("claude:live", "Still live session", 4000, "gamma needle")
	net.sync()
	arch.Round(ctx)
	laptop.Round(ctx)

	// Order A: desk -> laptop deletion arrives BEFORE desk -> archive -> laptop.
	desk.src.remove("claude:orderA")
	desk.SyncLocal(ctx)
	if err := laptop.Pull(ctx, desk.peer()); err != nil {
		t.Fatal(err)
	}
	if _, _, _, ok, _ := laptop.Store.LookupAny(ctx, "d1", "claude:orderA"); ok {
		t.Fatal("orderA should be absent on laptop before archive relays gone")
	}
	arch.Round(ctx)
	feedBefore, _ := laptop.Store.Feed(ctx, "d1")
	laptop.Round(ctx)
	if feedAfter, _ := laptop.Store.Feed(ctx, "d1"); feedAfter.Cursor != feedBefore.Cursor {
		t.Fatalf("PullArchive mutated direct cursor: %d -> %d", feedBefore.Cursor, feedAfter.Cursor)
	}
	if sessA, _, goneA, okA, err := laptop.Store.LookupAny(ctx, "d1", "claude:orderA"); err != nil || !okA || !goneA || sessA.Title != "Order A 30-day session" {
		t.Fatalf("Order A lookup = %+v gone=%v ok=%v err=%v", sessA, goneA, okA, err)
	}

	// Order B: desk -> archive -> laptop arrives BEFORE desk -> laptop.
	desk.src.remove("claude:orderB")
	desk.SyncLocal(ctx)
	arch.Round(ctx)
	if err := laptop.PullArchive(ctx, arch.peer()); err != nil {
		t.Fatal(err)
	}
	if err := laptop.Pull(ctx, desk.peer()); err != nil {
		t.Fatal(err)
	}
	if sessB, _, goneB, okB, err := laptop.Store.LookupAny(ctx, "d1", "claude:orderB"); err != nil || !okB || !goneB || sessB.Title != "Order B 30-day session" {
		t.Fatalf("Order B lookup = %+v gone=%v ok=%v err=%v", sessB, goneB, okB, err)
	}

	texts, r, err := laptop.readAll("desk", "claude:orderA", 10)
	if err != nil || !slices.Equal(texts, []string{"alpha needle"}) || r.From != "archive" || !r.Session.Gone || r.Stale {
		t.Fatalf("first read of gone session: texts=%v from=%q gone=%v stale=%v err=%v", texts, r.From, r.Session.Gone, r.Stale, err)
	}
	net.resetRequests()
	if texts, r, err = laptop.readAll("desk", "claude:orderA", 10); err != nil || !slices.Equal(texts, []string{"alpha needle"}) || r.From != "cache" || r.Stale || len(net.snapshotRequests()) != 0 {
		t.Fatalf("second read of gone session: texts=%v from=%q stale=%v reqs=%v err=%v", texts, r.From, r.Stale, net.snapshotRequests(), err)
	}

	// Self's own >30-day gone sessions on desk.
	desk.Round(ctx)
	deskList := desk.list(Query{Node: "desk"})
	if len(deskList.Sessions) != 3 {
		t.Fatalf("desk should list live + its own 2 archived sessions, got %+v", deskList.Sessions)
	}
	for _, n := range deskList.Nodes {
		if n.Self && n.Sessions != 3 {
			t.Fatalf("desk self count = %d, want 3", n.Sessions)
		}
	}
	localFeed, err := desk.LocalChanges(ctx, 0, MaxPage)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range localFeed.Changes {
		if (c.Key == "claude:orderA" || c.Key == "claude:orderB") && (!c.Deleted || c.Purged) {
			t.Fatalf("desk LocalChanges emitted wrong tombstone for %s: %+v", c.Key, c)
		}
	}
	if texts, r, err = desk.readAll("", "claude:orderA", 10); err != nil || !slices.Equal(texts, []string{"alpha needle"}) || r.From != "archive" || !r.Session.Gone {
		t.Fatalf("desk reading own gone session: texts=%v from=%q gone=%v err=%v", texts, r.From, r.Session.Gone, err)
	}
	for name, m := range map[string]*machine{"desk": desk, "laptop": laptop} {
		sRes, err := m.Search(ctx, SearchQuery{Terms: []string{"needle"}, Node: "desk", Limit: 50})
		if err != nil || len(sRes.Hits) != 3 || len(sRes.Nodes) != 1 || sRes.Nodes[0].Searched != "live" || sRes.Nodes[0].Partial {
			t.Fatalf("%s Search live+gone merge = %+v, %v", name, sRes, err)
		}
	}
	if gRes, err := laptop.Search(ctx, SearchQuery{Terms: []string{"needle"}, Node: "desk", BySession: true, Limit: 50}); err != nil || len(gRes.Sessions) != 3 || gRes.Nodes[0].Partial {
		t.Fatalf("laptop grouped Search live+gone = %+v, %v", gRes, err)
	}
}

func TestOfflineRelayColdStartReadAroundAndSearch(t *testing.T) {
	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.archive("a1", "archive")

	desk.src.putStructured("codex:work", "Offline work", 5000, "before msg", "target needle msg", "after msg")
	desk.src.messages["codex:work"][1].Calls = []Call{{
		Call: "c1", Tool: "edit", Input: "needle",
		Files: []File{{Path: "/home/alice/proj/main.go", Op: "change"}},
	}}
	desk.SyncLocal(ctx)
	arch.Round(ctx)

	desk.online = false
	laptop := net.machine("l1", "laptop")
	laptop.setPeers(arch)
	laptop.Round(ctx)

	if got := titles(laptop.list(Query{})); !slices.Equal(got, []string{"desk/codex:work=Offline work"}) {
		t.Fatalf("cold-start laptop list = %v", got)
	}
	sr, err := laptop.Search(ctx, SearchQuery{File: "main.go", Node: "desk", Limit: 50})
	if err != nil || len(sr.Hits) != 1 || sr.Hits[0].Ref != "desk/codex:work" ||
		len(sr.Nodes) != 1 || sr.Nodes[0].Searched != "archive" || sr.Nodes[0].Partial {
		t.Fatalf("offline archive search = %+v, %v", sr, err)
	}
	hit := sr.Hits[0]
	if ar, err := laptop.Around(ctx, "desk", "codex:work", hit.ID, 1, 1, &hit.Rev); err != nil || ar.From != "archive" || ar.Moved || len(ar.Messages) != 3 || ar.Messages[1].ID != hit.ID {
		t.Fatalf("offline archive around = %+v, %v", ar, err)
	}
	if _, err := arch.ArchiveSearch(ctx, "unknown-node", SearchQuery{Terms: []string{"x"}, Limit: 50}, false); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown node ArchiveSearch err = %v, want ErrNotFound", err)
	}
}

func TestArchiveMessagesPreservesIncompleteFlag(t *testing.T) {
	desk, laptop, net := pair(t)
	arch := net.archive("a1", "archive")

	desk.src.putText("claude:big", "Truncated session", 2000, "prefix one", "prefix two")
	desk.SyncLocal(ctx)
	arch.Round(ctx)
	laptop.Round(ctx)

	if _, _, err := arch.Store.EvictOneCopy(ctx, "d1", "claude:big"); err != nil {
		t.Fatal(err)
	}
	e1, _ := desk.Store.Epoch()
	seedCopy(t, arch.Store, "d1", "claude:big", e1, 1, false, 1, ptrLevel(2), copyFidelityArchive, "", false, desk.src.messages["claude:big"][:1])

	if pg, err := arch.ArchiveMessages(ctx, "d1", "claude:big", 0, 10); err != nil || pg.More || !pg.Incomplete || len(pg.Messages) != 1 {
		t.Fatalf("ArchiveMessages incomplete copy = %+v, %v", pg, err)
	}

	desk.online = false
	if texts, r, err := laptop.readAll("desk", "claude:big", 10); err != nil || !slices.Equal(texts, []string{"prefix one"}) || r.From != "archive" || !r.Incomplete {
		t.Fatalf("laptop read incomplete from archive: texts=%v from=%q incomplete=%v err=%v", texts, r.From, r.Incomplete, err)
	}
	if cp, ok, err := laptop.Store.Cached(ctx, "d1", "claude:big"); err != nil || !ok || cp.Complete {
		t.Fatalf("laptop cached copy = %+v ok=%v err=%v, want Complete=false", cp, ok, err)
	}
	if _, r2, err := laptop.readAll("desk", "claude:big", 10); err != nil || r2.From != "cache" || !r2.Incomplete {
		t.Fatalf("second read incomplete from cache: from=%q incomplete=%v err=%v", r2.From, r2.Incomplete, err)
	}
	if sr, held, err := laptop.Store.SearchCopies(ctx, "d1", SearchQuery{Terms: []string{"prefix"}, Limit: 50}); err != nil || !held || !sr.Partial || !strings.Contains(sr.Note, "incomplete copies") {
		t.Fatalf("SearchCopies of incomplete archive copy = %+v held=%v err=%v", sr, held, err)
	}
}

func TestLaggingArchiveCopyWhenSourceDisappears(t *testing.T) {
	desk, laptop, net := pair(t)
	arch := net.archive("a1", "archive")

	desk.src.putText("claude:lag", "Lagging gone", 2000, "msg1")
	desk.src.putText("claude:fresh", "Fresh gone", 1000, "fresh1")
	desk.SyncLocal(ctx)
	arch.Round(ctx)
	laptop.Round(ctx)

	desk.src.addText("claude:lag", "msg2")
	desk.SyncLocal(ctx)
	if err := arch.Pull(ctx, desk.peer()); err != nil {
		t.Fatal(err)
	}
	_, lastLiveRev, _, _, err := arch.Store.LookupAny(ctx, "d1", "claude:lag")
	if err != nil {
		t.Fatal(err)
	}
	if err := laptop.Pull(ctx, desk.peer()); err != nil {
		t.Fatal(err)
	}

	desk.src.remove("claude:lag")
	desk.src.remove("claude:fresh")
	desk.SyncLocal(ctx)
	arch.Round(ctx)

	lagMeta, lagOK, err := arch.Store.lookupMeta(ctx, "d1", "claude:lag")
	if err != nil || !lagOK || !lagMeta.Gone || lagMeta.LiveRev != lastLiveRev || lagMeta.Rev <= lastLiveRev {
		t.Fatalf("lagging gone lookupMeta: rev=%d liveRev=%d want >%d/==%d gone=%v ok=%v err=%v",
			lagMeta.Rev, lagMeta.LiveRev, lastLiveRev, lastLiveRev, lagMeta.Gone, lagOK, err)
	}
	if _, lagRev, lagGone, lagOK, err := arch.Store.LookupAny(ctx, "d1", "claude:lag"); err != nil || !lagOK || !lagGone || lagRev != lastLiveRev {
		t.Fatalf("lagging gone LookupAny: rev=%d want %d gone=%v ok=%v err=%v", lagRev, lastLiveRev, lagGone, lagOK, err)
	}
	if cpLag, ok, err := arch.Store.Cached(ctx, "d1", "claude:lag"); err != nil || !ok || cpLag.Rev >= lastLiveRev {
		t.Fatalf("expected lagging copy rev < live rev: cp=%+v liveRev=%d ok=%v err=%v", cpLag, lastLiveRev, ok, err)
	}

	if pgLag, err := arch.ArchiveMessages(ctx, "d1", "claude:lag", 0, 10); err != nil || !pgLag.Stale {
		t.Fatalf("ArchiveMessages(lag) = %+v, %v, want Stale=true", pgLag, err)
	}
	if pgFresh, err := arch.ArchiveMessages(ctx, "d1", "claude:fresh", 0, 10); err != nil || pgFresh.Stale {
		t.Fatalf("ArchiveMessages(fresh) = %+v, %v, want Stale=false", pgFresh, err)
	}
	if _, r, err := arch.readAll("desk", "claude:lag", 10); err != nil || !r.Stale {
		t.Fatalf("archive Read(lag) stale=%v err=%v", r.Stale, err)
	}
	if _, r, err := arch.readAll("desk", "claude:fresh", 10); err != nil || r.Stale {
		t.Fatalf("archive Read(fresh) stale=%v err=%v", r.Stale, err)
	}
	for _, goneOnly := range []bool{false, true} {
		if sr, err := arch.ArchiveSearch(ctx, "d1", SearchQuery{Terms: []string{"msg1"}, Limit: 50}, goneOnly); err != nil || !sr.Partial || !strings.Contains(sr.Note, "unmirrored copies") || len(sr.Hits) != 1 {
			t.Fatalf("ArchiveSearch(goneOnly=%v) = %+v, %v", goneOnly, sr, err)
		}
	}

	// Arrival order: archive-before-direct preserves gone=1 and live_rev.
	if err := laptop.PullArchive(ctx, arch.peer()); err != nil {
		t.Fatal(err)
	}
	if err := laptop.Pull(ctx, desk.peer()); err != nil {
		t.Fatal(err)
	}
	if lMeta, lOK, err := laptop.Store.lookupMeta(ctx, "d1", "claude:lag"); err != nil || !lOK || !lMeta.Gone || lMeta.LiveRev != lastLiveRev {
		t.Fatalf("laptop gone lookupMeta after archive-before-direct: %+v ok=%v err=%v", lMeta, lOK, err)
	}

	assertRead := func(m *machine, key, wantFrom string, wantStale bool, checkZeroReqs bool) {
		t.Helper()
		if checkZeroReqs {
			net.resetRequests()
		}
		_, r, err := m.readAll("desk", key, 10)
		if err != nil || r.From != wantFrom || r.Stale != wantStale {
			t.Fatalf("%s Read(%s) from=%q stale=%v err=%v, want %q/%v", m.Self.Name, key, r.From, r.Stale, err, wantFrom, wantStale)
		}
		if checkZeroReqs && len(net.snapshotRequests()) != 0 {
			t.Fatalf("%s Read(%s) made unexpected requests: %v", m.Self.Name, key, net.snapshotRequests())
		}
	}
	assertRead(laptop, "claude:lag", "archive", true, false)
	assertRead(laptop, "claude:lag", "cache", true, false)
	assertRead(laptop, "claude:fresh", "archive", false, false)
	assertRead(laptop, "claude:fresh", "cache", false, true)

	desk.Round(ctx)
	assertRead(desk, "claude:lag", "archive", true, false)
	assertRead(desk, "claude:lag", "cache", true, false)
}

func TestArchiveMessagesSingleSnapshotUnderConcurrentMirror(t *testing.T) {
	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.archive("a1", "archive")

	desk.src.put("claude:snap", "Snapshot", 1000, "m1", "m2", "m3")
	desk.SyncLocal(ctx)
	arch.Round(ctx)

	stop := make(chan struct{})
	errCh := make(chan error, 1)
	var reads atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			pg, err := arch.ArchiveMessages(ctx, "d1", "claude:snap", 0, 100)
			if err != nil {
				select {
				case errCh <- err:
				default:
				}
				return
			}
			if len(pg.Messages) < 3 {
				select {
				case errCh <- errors.New("torn ArchiveMessages snapshot returned fewer than 3 messages"):
				default:
				}
				return
			}
			reads.Add(1)
		}
	}()

	for i := range 20 {
		desk.src.add("claude:snap", "added "+strings.Repeat("z", i+1))
		desk.SyncLocal(ctx)
		arch.Round(ctx)
	}
	for reads.Load() == 0 {
		select {
		case err := <-errCh:
			close(stop)
			wg.Wait()
			t.Fatal(err)
		default:
			runtime.Gosched()
		}
	}
	close(stop)
	wg.Wait()
	select {
	case err := <-errCh:
		t.Fatal(err)
	default:
	}
}

func TestSearchOfflineMergesLocalCopiesWhenArchivePartial(t *testing.T) {
	desk, laptop, net := pair(t)
	arch := net.archive("a1", "archive")

	desk.src.putText("claude:mirrored", "Mirrored", 1000, "shared needle alpha")
	desk.src.putText("claude:localonly", "Not mirrored yet", 2000, "shared needle beta")
	arch.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if strings.Contains(path, "claude%3Alocalonly") {
			return errors.New("archive mirror pending")
		}
		return net.fetch(ctx, p, path, out)
	}
	desk.SyncLocal(ctx)
	arch.Round(ctx)
	laptop.Round(ctx)
	if _, _, err := laptop.readAll("desk", "claude:mirrored", 10); err != nil {
		t.Fatal(err)
	}
	if _, _, err := laptop.readAll("desk", "claude:localonly", 10); err != nil {
		t.Fatal(err)
	}

	desk.online = false
	res, err := laptop.Search(ctx, SearchQuery{Terms: []string{"shared needle"}, Node: "desk", Limit: 50})
	if err != nil || len(res.Nodes) != 1 || res.Nodes[0].Searched != "archive" || !res.Nodes[0].Partial {
		t.Fatalf("Search node state = %+v, %v", res, err)
	}
	var gotKeys []string
	for _, h := range res.Hits {
		gotKeys = append(gotKeys, h.Key)
	}
	if !slices.Equal(gotKeys, []string{"claude:localonly", "claude:mirrored"}) {
		t.Fatalf("merged search hit keys = %v", gotKeys)
	}

	gres, err := laptop.Search(ctx, SearchQuery{Terms: []string{"shared needle"}, Node: "desk", BySession: true, Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	var gotGroupKeys []string
	for _, g := range gres.Sessions {
		gotGroupKeys = append(gotGroupKeys, g.Key)
	}
	if !slices.Equal(gotGroupKeys, []string{"claude:localonly", "claude:mirrored"}) {
		t.Fatalf("merged grouped search keys = %v", gotGroupKeys)
	}

	// Same-session partial merge: laptop caches newer rev while archive holds older rev.
	desk.online = true
	desk.src.addText("claude:mirrored", "shared needle newer msg")
	desk.SyncLocal(ctx)
	if err := arch.Pull(ctx, desk.peer()); err != nil {
		t.Fatal(err)
	}
	if err := laptop.Pull(ctx, desk.peer()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := laptop.readAll("desk", "claude:mirrored", 10); err != nil {
		t.Fatal(err)
	}
	desk.online = false

	res2, err := laptop.Search(ctx, SearchQuery{Terms: []string{"shared needle"}, Node: "desk", Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	var mirroredIDs []int64
	for _, h := range res2.Hits {
		if h.Key == "claude:mirrored" {
			mirroredIDs = append(mirroredIDs, h.ID)
		}
	}
	msg1ID, msg2ID := desk.src.messages["claude:mirrored"][0].ID, desk.src.messages["claude:mirrored"][1].ID
	if len(mirroredIDs) != 2 || !slices.Contains(mirroredIDs, msg1ID) || !slices.Contains(mirroredIDs, msg2ID) {
		t.Fatalf("same-session partial merge hit IDs = %v, want [%d %d]", mirroredIDs, msg1ID, msg2ID)
	}
	gres2, err := laptop.Search(ctx, SearchQuery{Terms: []string{"shared needle"}, Node: "desk", BySession: true, Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	var mg *SearchSession
	for i := range gres2.Sessions {
		if gres2.Sessions[i].Key == "claude:mirrored" {
			mg = &gres2.Sessions[i]
		}
	}
	if mg == nil || mg.Hits != 2 || mg.First != msg1ID || mg.Last != msg2ID {
		t.Fatalf("same-session grouped merge = %+v, want Hits=2 First=%d Last=%d", mg, msg1ID, msg2ID)
	}
}

func TestArchiveSearchCallOutput(t *testing.T) {
	desk, laptop, net := pair(t)
	arch := net.archive("a1", "archive")

	desk.src.putStructured("codex:archout", "Archive call output", 3000, "ran deploy")
	desk.src.messages["codex:archout"][0].Calls = []Call{
		{Call: "c0", Tool: "Bash", Input: "alpha deploy", Output: "ERROR: archive_out_sentinel beta", Error: true},
		{Call: "c1", Tool: "Bash", Input: "dupkey in", Output: "dupkey out"},
	}
	desk.SyncLocal(ctx)
	arch.Round(ctx)
	laptop.Round(ctx)

	desk.online = false
	res, err := laptop.Search(ctx, SearchQuery{
		Node: "desk", Terms: []string{"archive_out_sentinel", "beta"}, Tool: "Bash", Errors: true, Limit: 50,
	})
	if err != nil || len(res.Nodes) != 1 || res.Nodes[0].Searched != "archive" || res.Nodes[0].Partial ||
		len(res.Hits) != 1 || res.Hits[0].Call == nil || *res.Hits[0].Call != 0 ||
		!strings.Contains(res.Hits[0].Snippet, "archive_out_sentinel") {
		t.Fatalf("archive call output search = %+v, %v", res, err)
	}
	if res, err = laptop.Search(ctx, SearchQuery{Node: "desk", Terms: []string{"alpha", "beta"}, Limit: 50}); err != nil || len(res.Hits) != 0 {
		t.Fatalf("archive split input/output false match = %+v, %v", res, err)
	}
	if gres, err := laptop.Search(ctx, SearchQuery{Node: "desk", Terms: []string{"dupkey"}, BySession: true, Limit: 50}); err != nil || len(gres.Sessions) != 1 || gres.Sessions[0].Hits != 1 {
		t.Fatalf("archive dupkey grouped = %+v, %v", gres, err)
	}
}

// Local archive search coverage must respect query structure requirements (--file needs level>=2).
func TestSearchArchiveCoverageRespectsQueryStructureLevel(t *testing.T) {
	net := newNetwork(t)
	origin, archA, archB := net.machine("o1", "origin"), net.archive("a1", "archive-a"), net.archive("a2", "archive-b")

	origin.src.putStructured("codex:edit", "Edited Target", 1000, "edited file")
	m := &origin.src.messages["codex:edit"][0]
	m.Kind = "call"
	m.Calls = []Call{{Call: "c1", Tool: "edit", Files: []File{{Path: "/home/alice/target.go", Op: "change"}}}}
	origin.SyncLocal(ctx)
	ep, _ := origin.Store.FeedEpoch()

	archB.online = false
	archA.Round(ctx)

	archB.online = true
	if err := archB.Pull(ctx, origin.peer()); err != nil {
		t.Fatal(err)
	}
	msgLvl1 := Message{
		ID: 1, Seq: 1, Role: "assistant", Time: 1000, Kind: "call", Structure: 1,
		Text: "edited file", Calls: []Call{{Call: "c1", Tool: "edit"}},
	}
	seedCopy(t, archB.Store, "o1", "codex:edit", ep, 1, true, 1, ptrLevel(1), copyFidelityArchive, nextPrefixHash("", msgLvl1), true, []Message{msgLvl1})

	origin.online = false
	res, err := archB.Search(ctx, SearchQuery{File: "target.go", Limit: 10})
	if err != nil || len(res.Hits) != 1 || res.Hits[0].Key != "codex:edit" {
		t.Fatalf("archB --file search with local level=1 + sibling level=2 = %+v, %v", res.Hits, err)
	}
}

// Merging a sibling result whose hits are all deduplicated still preserves More, Partial, ScannedSince, and Note.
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
	mergeSiblingArchiveResult("o1", &dst, sib, map[string]bool{"codex:covered": true}, SearchQuery{Limit: 10})

	if !dst.More || dst.ScannedSince != 42_000 || !strings.Contains(dst.Note, "stopped at candidate limit") || !dst.Partial {
		t.Fatalf("mergeSiblingArchiveResult dropped metadata: %+v", dst)
	}
}
