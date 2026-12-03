package sessions

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPureArchiveEmptyLocalSourceAndLaterIndex(t *testing.T) {
	net := newNetwork(t)
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	// Case 1: Combined where both Wake and ACP return ErrNoIndex.
	wakeSrc, acpSrc := newSource(), newSource()
	wakeSrc.err = ErrNoIndex
	acpSrc.err = ErrNoIndex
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
	// Peer search route returns 200 OK with complete empty hits, not 404.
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

	// Case 3: Wake index appears later; Combined must pick it up automatically.
	arch.Source = &Combined{Wake: wakeSrc, ACP: acpSrc}
	wakeSrc.err = nil
	wakeSrc.put("claude:late", "Created later", 5000, "fresh archive local needle")
	arch.Round(ctx)
	l = arch.list(Query{})
	if len(l.Sessions) != 1 || l.Sessions[0].Key != "claude:late" {
		t.Fatalf("archive did not pick up later index: %+v", l.Sessions)
	}
	localRes, err = arch.LocalSearch(ctx, SearchQuery{Terms: []string{"needle"}, Limit: 50})
	if err != nil || len(localRes.Hits) != 1 || localRes.Hits[0].Key != "claude:late" {
		t.Fatalf("archive did not search later index: %+v, %v", localRes, err)
	}
}

func TestLightNodeLRUCopyEviction(t *testing.T) {
	desk, laptop, net := pair(t)
	body := strings.Repeat("a", 500)
	for _, k := range []string{"claude:s1", "claude:s2", "claude:s3"} {
		desk.src.put(k, k, 1000, body)
		desk.src.messages[k][0].Kind = "text"
	}
	net.sync()

	// Measure one copy's tracked size by reading s1 first with eviction disabled.
	if _, _, err := laptop.readAll("desk", "claude:s1", 10); err != nil {
		t.Fatal(err)
	}
	oneSize, err := laptop.Store.CopyBytes(ctx)
	if err != nil || oneSize <= 0 {
		t.Fatalf("CopyBytes = %d, %v", oneSize, err)
	}

	// Cap at 2.5 copies so at most 2 fit.
	laptop.CopyCacheBytes = oneSize*2 + oneSize/2

	net.now = net.now.Add(time.Minute)
	if _, _, err := laptop.readAll("desk", "claude:s2", 10); err != nil {
		t.Fatal(err)
	}
	// Touch s1 again so s2 becomes least-recently-read.
	net.now = net.now.Add(time.Minute)
	if _, _, err := laptop.readAll("desk", "claude:s1", 10); err != nil {
		t.Fatal(err)
	}
	// Reading s3 pushes total to 3 copies -> s2 must be evicted, s1 & s3 kept.
	net.now = net.now.Add(time.Minute)
	if _, _, err := laptop.readAll("desk", "claude:s3", 10); err != nil {
		t.Fatal(err)
	}
	hasCopy := func(key string) bool {
		_, ok, err := laptop.Store.Cached(ctx, desk.Self.ID, key)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	if !hasCopy("claude:s1") || hasCopy("claude:s2") || !hasCopy("claude:s3") {
		t.Fatalf("LRU state: s1=%v s2=%v s3=%v, want true/false/true", hasCopy("claude:s1"), hasCopy("claude:s2"), hasCopy("claude:s3"))
	}
	// Feed metadata for s2 must never be touched by eviction.
	if got := titles(laptop.list(Query{})); len(got) != 3 {
		t.Fatalf("eviction removed feed rows: %v", got)
	}
	// Triggers must have cleaned up copy_meta, copy_structure, search_docs and messages for s2.
	var leftovers int
	if err := laptop.Store.db.QueryRow(`
		SELECT (SELECT count(*) FROM copy_meta WHERE key='claude:s2') +
		       (SELECT count(*) FROM copy_structure WHERE key='claude:s2') +
		       (SELECT count(*) FROM messages WHERE key='claude:s2') +
		       (SELECT count(*) FROM search_docs WHERE key='claude:s2')`).Scan(&leftovers); err != nil || leftovers != 0 {
		t.Fatalf("evicted copy left %d rows (%v)", leftovers, err)
	}

	// A single copy larger than the cap must survive its own read call.
	laptop.CopyCacheBytes = oneSize / 2
	net.now = net.now.Add(time.Minute)
	if _, _, err := laptop.readAll("desk", "claude:s2", 10); err != nil {
		t.Fatal(err)
	}
	if !hasCopy("claude:s2") || hasCopy("claude:s1") || hasCopy("claude:s3") {
		t.Fatalf("oversized single session eviction: s1=%v s2=%v s3=%v, want false/true/false",
			hasCopy("claude:s1"), hasCopy("claude:s2"), hasCopy("claude:s3"))
	}

	// A copy locked by an active copyOf must be skipped during Round eviction.
	unlock := laptop.lockCopy(desk.Self.ID, "claude:s2")
	laptop.Round(ctx)
	unlock()
	if !hasCopy("claude:s2") {
		t.Fatal("evicted a copy locked by active lockCopy")
	}

	// Once unlocked, Round evicts it when over cap.
	laptop.Round(ctx)
	if hasCopy("claude:s2") {
		t.Fatal("unlocked copy over cap was not evicted in Round")
	}

	// On an archive node, CopyCacheBytes is ignored.
	laptop.Archive = true
	if _, _, err := laptop.readAll("desk", "claude:s1", 10); err != nil {
		t.Fatal(err)
	}
	laptop.Round(ctx)
	if !hasCopy("claude:s1") {
		t.Fatal("archive node evicted a copy")
	}
}

func TestArchiveEagerMirroringAndFaultIsolation(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	desk.src.put("claude:good1", "Good 1", 3000, "hello one")
	desk.src.put("claude:bad", "Bad", 2000, "boom")
	desk.src.put("claude:good2", "Good 2", 1000, "hello two")
	for _, k := range []string{"claude:good1", "claude:bad", "claude:good2"} {
		desk.src.messages[k][0].Kind = "text"
	}

	// Make claude:bad fail transiently during mirroring.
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
		if _, ok, err := arch.Store.Cached(ctx, desk.Self.ID, k); err != nil || !ok {
			t.Fatalf("archive did not mirror %s despite bad sibling: ok=%v err=%v", k, ok, err)
		}
	}
	if _, ok, _ := arch.Store.Cached(ctx, desk.Self.ID, "claude:bad"); ok {
		t.Fatal("bad session should not be cached yet")
	}

	// ArchiveSearch must mark Partial=true with unmirrored copies note while claude:bad lacks a copy.
	r, err := arch.ArchiveSearch(ctx, desk.Self.ID, SearchQuery{Terms: []string{"hello"}, Limit: 50}, false)
	if err != nil || !r.Partial || !strings.Contains(r.Note, "unmirrored copies in 1 matching session(s)") || len(r.Hits) != 2 {
		t.Fatalf("ArchiveSearch with unmirrored copy = %+v, %v", r, err)
	}

	// Once claude:bad recovers, next Round mirrors it and ArchiveSearch becomes complete.
	failBad = false
	arch.Round(ctx)
	if _, ok, _ := arch.Store.Cached(ctx, desk.Self.ID, "claude:bad"); !ok {
		t.Fatal("recovered session was not mirrored on next Round")
	}
	r, err = arch.ArchiveSearch(ctx, desk.Self.ID, SearchQuery{Terms: []string{"hello"}, Limit: 50}, false)
	if err != nil || r.Partial || len(r.Hits) != 2 {
		t.Fatalf("ArchiveSearch after full mirror = %+v, %v", r, err)
	}

	// When good1 updates on desk, ArchiveSearch sees stale copy until mirrored.
	desk.src.add("claude:good1", "new update")
	desk.src.messages["claude:good1"][1].Kind = "text"
	desk.SyncLocal(ctx)
	if err := arch.Pull(ctx, Peer{ID: desk.Self.ID, Name: desk.Self.Name, Online: true, Addr: desk.Self.ID, Protocol: 1}); err != nil {
		t.Fatal(err)
	}
	r, err = arch.ArchiveSearch(ctx, desk.Self.ID, SearchQuery{Terms: []string{"hello"}, Limit: 50}, false)
	if err != nil || !r.Partial || !strings.Contains(r.Note, "unmirrored copies in 1 matching session(s)") {
		t.Fatalf("ArchiveSearch with stale copy = %+v, %v", r, err)
	}
	arch.Round(ctx)
	r, err = arch.ArchiveSearch(ctx, desk.Self.ID, SearchQuery{Terms: []string{"new update"}, Limit: 50}, false)
	if err != nil || r.Partial || len(r.Hits) != 1 {
		t.Fatalf("ArchiveSearch after re-mirror = %+v, %v", r, err)
	}
}

func TestRetentionGoneBothArrivalOrdersAndSelfArchived(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	desk.src.put("claude:orderA", "Order A 30-day session", 3000, "alpha needle")
	desk.src.put("claude:orderB", "Order B 30-day session", 2000, "beta needle")
	desk.src.put("claude:live", "Still live session", 4000, "gamma needle")
	for _, k := range []string{"claude:orderA", "claude:orderB", "claude:live"} {
		desk.src.messages[k][0].Kind = "text"
		s := desk.src.sessions[k]
		s.Structure = 2
		desk.src.sessions[k] = s
		desk.src.messages[k][0].Structure = 2
	}
	// Initial sync + archive mirror.
	net.sync()
	arch.Round(ctx)
	laptop.Round(ctx)

	// --- Order A: desk -> laptop deletion arrives BEFORE desk -> archive -> laptop ---
	desk.src.remove("claude:orderA")
	desk.SyncLocal(ctx)
	// Direct pull on laptop removes orderA initially.
	if err := laptop.Pull(ctx, Peer{ID: "d1", Name: "desk", Online: true, Addr: "d1", Protocol: 1}); err != nil {
		t.Fatal(err)
	}
	if _, _, _, ok, _ := laptop.Store.LookupAny(ctx, "d1", "claude:orderA"); ok {
		t.Fatal("orderA should be absent on laptop before archive relays gone")
	}
	// Archive pulls desk -> retains orderA as gone=1; laptop pulls archive -> orderA restored with Gone=true!
	arch.Round(ctx)
	feedBefore, _ := laptop.Store.Feed(ctx, "d1")
	laptop.Round(ctx)
	feedAfter, _ := laptop.Store.Feed(ctx, "d1")
	if feedAfter.Cursor != feedBefore.Cursor {
		t.Fatalf("PullArchive mutated direct cursor: %d -> %d", feedBefore.Cursor, feedAfter.Cursor)
	}
	sessA, _, goneA, okA, err := laptop.Store.LookupAny(ctx, "d1", "claude:orderA")
	if err != nil || !okA || !goneA || sessA.Title != "Order A 30-day session" {
		t.Fatalf("Order A lookup = %+v gone=%v ok=%v err=%v", sessA, goneA, okA, err)
	}

	// --- Order B: desk -> archive -> laptop arrives BEFORE desk -> laptop ---
	desk.src.remove("claude:orderB")
	desk.SyncLocal(ctx)
	arch.Round(ctx)
	// Laptop pulls archive FIRST (before pulling desk directly).
	if err := laptop.PullArchive(ctx, Peer{ID: "a1", Name: "archive", Online: true, Addr: "a1", Protocol: 1, Archive: true}); err != nil {
		t.Fatal(err)
	}
	// Now laptop pulls desk directly (receives deleted:true, purged:false).
	if err := laptop.Pull(ctx, Peer{ID: "d1", Name: "desk", Online: true, Addr: "d1", Protocol: 1}); err != nil {
		t.Fatal(err)
	}
	sessB, _, goneB, okB, err := laptop.Store.LookupAny(ctx, "d1", "claude:orderB")
	if err != nil || !okB || !goneB || sessB.Title != "Order B 30-day session" {
		t.Fatalf("Order B lookup = %+v gone=%v ok=%v err=%v", sessB, goneB, okB, err)
	}

	// Reading a gone session on laptop fetches from archive, then serves from cache cleanly.
	texts, r, err := laptop.readAll("desk", "claude:orderA", 10)
	if err != nil || !slices.Equal(texts, []string{"alpha needle"}) || r.From != "archive" || !r.Session.Gone || r.Stale {
		t.Fatalf("first read of gone session: texts=%v from=%q gone=%v stale=%v err=%v", texts, r.From, r.Session.Gone, r.Stale, err)
	}
	net.requests = nil
	texts, r, err = laptop.readAll("desk", "claude:orderA", 10)
	if err != nil || !slices.Equal(texts, []string{"alpha needle"}) || r.From != "cache" || r.Stale || len(net.requests) != 0 {
		t.Fatalf("second read of gone session: texts=%v from=%q stale=%v reqs=%v err=%v", texts, r.From, r.Stale, net.requests, err)
	}

	// --- Self's own >30-day gone sessions on desk ---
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
	// LocalChanges (/v1/sessions) MUST NOT re-emit gone sessions as live!
	localFeed, err := desk.LocalChanges(ctx, 0, MaxPage)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range localFeed.Changes {
		if (c.Key == "claude:orderA" || c.Key == "claude:orderB") && (!c.Deleted || c.Purged) {
			t.Fatalf("desk LocalChanges emitted wrong tombstone for %s: %+v", c.Key, c)
		}
	}
	// Desk can read its own gone session from archive (including omitting node!).
	texts, r, err = desk.readAll("", "claude:orderA", 10)
	if err != nil || !slices.Equal(texts, []string{"alpha needle"}) || r.From != "archive" || !r.Session.Gone {
		t.Fatalf("desk reading own gone session: texts=%v from=%q gone=%v err=%v", texts, r.From, r.Session.Gone, err)
	}
	// Desk's Search merges live local hits AND its own gone sessions from archive!
	sRes, err := desk.Search(ctx, SearchQuery{Terms: []string{"needle"}, Node: "desk", Limit: 50})
	if err != nil || len(sRes.Hits) != 3 || len(sRes.Nodes) != 1 || sRes.Nodes[0].Searched != "live" || sRes.Nodes[0].Partial {
		t.Fatalf("desk Search live+gone merge = %+v, %v", sRes, err)
	}
	// Laptop's Search of online desk ALSO merges live hits from desk + gone hits from archive!
	lRes, err := laptop.Search(ctx, SearchQuery{Terms: []string{"needle"}, Node: "desk", Limit: 50})
	if err != nil || len(lRes.Hits) != 3 || len(lRes.Nodes) != 1 || lRes.Nodes[0].Searched != "live" || lRes.Nodes[0].Partial {
		t.Fatalf("laptop Search online desk live+gone merge = %+v, %v", lRes, err)
	}
	// Grouped search merges too!
	gRes, err := laptop.Search(ctx, SearchQuery{Terms: []string{"needle"}, Node: "desk", BySession: true, Limit: 50})
	if err != nil || len(gRes.Sessions) != 3 || gRes.Nodes[0].Partial {
		t.Fatalf("laptop grouped Search live+gone = %+v, %v", gRes, err)
	}
}

func TestOfflineRelayColdStartReadAroundAndSearch(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	desk.src.put("codex:work", "Offline work", 5000, "before msg", "target needle msg", "after msg")
	s := desk.src.sessions["codex:work"]
	s.Structure = 2
	desk.src.sessions[s.Key] = s
	for i := range desk.src.messages[s.Key] {
		desk.src.messages[s.Key][i].Kind = "text"
		desk.src.messages[s.Key][i].Structure = 2
	}
	desk.src.messages[s.Key][1].Role = "assistant"
	desk.src.messages[s.Key][1].Calls = []Call{{
		Call: "c1", Tool: "edit", Input: "needle",
		Files: []File{{Path: "/home/alice/proj/main.go", Op: "change"}},
	}}

	desk.SyncLocal(ctx)
	arch.Round(ctx)

	// Desk goes offline permanently BEFORE laptop ever joins the network!
	desk.online = false
	laptop := net.machine("l1", "laptop")
	// Remove desk from laptop's peers list completely (laptop never met desk!).
	laptop.Peers = func() []Peer {
		return []Peer{{ID: "a1", Name: "archive", Online: true, Addr: "a1", Protocol: 1, Archive: true}}
	}
	laptop.Round(ctx)

	// Laptop lists desk even though it never contacted desk directly.
	l := laptop.list(Query{})
	if got := titles(l); !slices.Equal(got, []string{"desk/codex:work=Offline work"}) {
		t.Fatalf("cold-start laptop list = %v", got)
	}

	// Search falls back to archive with Searched="archive", Partial=false!
	sr, err := laptop.Search(ctx, SearchQuery{File: "main.go", Node: "desk", Limit: 50})
	if err != nil || len(sr.Hits) != 1 || sr.Hits[0].Ref != "desk/codex:work" ||
		len(sr.Nodes) != 1 || sr.Nodes[0].Searched != "archive" || sr.Nodes[0].Partial {
		t.Fatalf("offline archive search = %+v, %v", sr, err)
	}

	// Around fetches from archive (From="archive") and centers on the hit!
	hit := sr.Hits[0]
	ar, err := laptop.Around(ctx, "desk", "codex:work", hit.ID, 1, 1, &hit.Rev)
	if err != nil || ar.From != "archive" || ar.Moved || len(ar.Messages) != 3 || ar.Messages[1].ID != hit.ID {
		t.Fatalf("offline archive around = %+v, %v", ar, err)
	}

	// Unknown node on ArchiveSearch returns 404 (ErrNotFound) so caller reports none.
	if _, err := arch.ArchiveSearch(ctx, "unknown-node", SearchQuery{Terms: []string{"x"}, Limit: 50}, false); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown node ArchiveSearch err = %v, want ErrNotFound", err)
	}
}

func TestArchivePreservesCopiesAcrossOriginEpochReset(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	desk.src.put("claude:old", "Expired from Wake", 1000, "ancient wisdom")
	desk.src.put("claude:kept", "Still in Wake", 2000, "v1 text")
	for _, k := range []string{"claude:old", "claude:kept"} {
		desk.src.messages[k][0].Kind = "text"
	}
	desk.SyncLocal(ctx)
	arch.Round(ctx)

	// Desk loses its sessions.db (new epoch!) and Wake no longer has claude:old.
	desk.Store.Close()
	if err := os.Remove(filepath.Join(desk.dir, "sessions.db")); err != nil {
		t.Fatal(err)
	}
	desk.open("d1", "desk")
	desk.src.remove("claude:old")
	desk.src.add("claude:kept", "v2 text")
	desk.src.messages["claude:kept"][1].Kind = "text"
	desk.SyncLocal(ctx)

	// Archive pulls desk's new epoch and mirrors updates.
	arch.Round(ctx)

	// claude:old must survive on archive as gone=1 with messages intact!
	oldSess, _, oldGone, oldOK, err := arch.Store.LookupAny(ctx, "d1", "claude:old")
	if err != nil || !oldOK || !oldGone || oldSess.Title != "Expired from Wake" {
		t.Fatalf("old session after epoch reset = %+v gone=%v ok=%v err=%v", oldSess, oldGone, oldOK, err)
	}
	texts, r, err := arch.readAll("desk", "claude:old", 10)
	if err != nil || !slices.Equal(texts, []string{"ancient wisdom"}) || r.Stale {
		t.Fatalf("reading preserved old session = %v stale=%v err=%v", texts, r.Stale, err)
	}

	// claude:kept must be refreshed to v2 under the new epoch!
	keptTexts, _, err := arch.readAll("desk", "claude:kept", 10)
	if err != nil || !slices.Equal(keptTexts, []string{"v1 text", "v2 text"}) {
		t.Fatalf("kept session after epoch reset = %v, %v", keptTexts, err)
	}
}

func TestForgetPurgesEverywhereAndBlocksReimport(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	desk.src.put("claude:secret", "Secret", 2000, "top secret")
	desk.src.put("claude:keep", "Keep", 1000, "public")
	net.sync()
	arch.Round(ctx)
	laptop.Round(ctx)
	if _, _, err := laptop.readAll("desk", "claude:secret", 10); err != nil {
		t.Fatal(err)
	}

	// Run Forget on laptop omitting node (resolves unique key).
	res, err := laptop.Forget(ctx, "", "claude:secret")
	if err != nil || res.Ref != "desk/claude:secret" || len(res.Errors) != 0 {
		t.Fatalf("Forget = %+v, %v", res, err)
	}

	// Immediately purged on laptop, desk, and archive!
	for _, m := range []*machine{laptop, desk, arch} {
		if _, _, _, ok, _ := m.Store.LookupAny(ctx, "d1", "claude:secret"); ok {
			t.Fatalf("%s still lists forgotten session", m.Self.Name)
		}
		if _, cached, _ := m.Store.Cached(ctx, "d1", "claude:secret"); cached {
			t.Fatalf("%s still holds copy of forgotten session", m.Self.Name)
		}
	}

	// Even though desk's Wake source STILL has claude:secret, SyncLocal must NOT re-import it!
	desk.SyncLocal(ctx)
	if _, _, _, ok, _ := desk.Store.LookupAny(ctx, "d1", "claude:secret"); ok {
		t.Fatal("SetLocal re-imported a forgotten session")
	}

	// Desk's feed emits deleted:true, purged:true for claude:secret.
	pg, err := desk.LocalChanges(ctx, 0, MaxPage)
	if err != nil {
		t.Fatal(err)
	}
	foundPurged := false
	for _, c := range pg.Changes {
		if c.Key == "claude:secret" {
			foundPurged = c.Deleted && c.Purged
		}
	}
	if !foundPurged {
		t.Fatalf("desk feed did not emit deleted+purged tombstone: %+v", pg.Changes)
	}

	// A 4th node that previously cached secret1 wipes it upon pulling archive.
	tablet := net.machine("t1", "tablet")
	tablet.Round(ctx)
	if _, _, _, ok, _ := tablet.Store.LookupAny(ctx, "d1", "claude:secret"); ok {
		t.Fatal("tablet listed forgotten session")
	}

	// ControlRoutes exposes POST /v1/sessions/forget, ReadRoutes does NOT!
	readMux := http.NewServeMux()
	laptop.ReadRoutes(readMux)
	w := httptest.NewRecorder()
	readMux.ServeHTTP(w, httptest.NewRequest("POST", "/v1/sessions/forget?node=desk&key=claude:keep", nil))
	if w.Code != http.StatusNotFound && w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("ReadRoutes accepted forget: %d", w.Code)
	}

	// Non-archive PeerRoutes returns 404 for archive read routes and non-self forget.
	peerMux := http.NewServeMux()
	laptop.PeerRoutes(peerMux)
	for _, tc := range []struct{ method, path string }{
		{"GET", "/v1/archive/sessions"},
		{"GET", "/v1/archive/messages?node=d1&key=claude:keep"},
		{"GET", "/v1/archive/search?node=d1&q=public"},
		{"POST", "/v1/archive/forget?node=d1&key=claude:keep"},
	} {
		w := httptest.NewRecorder()
		peerMux.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != http.StatusNotFound {
			t.Fatalf("light peer %s %s = %d, want 404", tc.method, tc.path, w.Code)
		}
	}
}

func TestStage1Schema2RollbackSafety(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	desk.src.put("claude:a", "A", 1000, "hello")
	desk.SyncLocal(ctx)
	arch.Round(ctx)

	var schemaVer, searchVer string
	if err := arch.Store.db.QueryRow(`SELECT v FROM meta WHERE k='schema'`).Scan(&schemaVer); err != nil || schemaVer != "2" {
		t.Fatalf("meta.schema = %q (%v), want 2", schemaVer, err)
	}
	if err := arch.Store.db.QueryRow(`SELECT v FROM meta WHERE k='search_schema'`).Scan(&searchVer); err != nil || searchVer != "2" {
		t.Fatalf("meta.search_schema = %q (%v), want 2", searchVer, err)
	}
	// Existing migrations remain no-ops on schema 2.
	if err := arch.Store.migrateStructure(); err != nil {
		t.Fatal(err)
	}
	if err := arch.Store.migrateExport(); err != nil {
		t.Fatal(err)
	}
	if err := arch.Store.migrateSearch(); err != nil {
		t.Fatal(err)
	}
	// Old-binary DELETE FROM content triggers copy_meta cleanup.
	if _, err := arch.Store.db.Exec(`DELETE FROM content WHERE node='d1' AND key='claude:a'`); err != nil {
		t.Fatal(err)
	}
	var left int
	if err := arch.Store.db.QueryRow(`SELECT count(*) FROM copy_meta WHERE node='d1' AND key='claude:a'`).Scan(&left); err != nil || left != 0 {
		t.Fatalf("copy_meta trigger left %d rows (%v)", left, err)
	}
	// Verify JSON of ordinary vanished session omits purged and gone.
	desk.src.remove("claude:a")
	desk.SyncLocal(ctx)
	pg, err := desk.LocalChanges(ctx, 0, MaxPage)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(pg)
	if strings.Contains(string(raw), `"purged"`) || strings.Contains(string(raw), `"gone"`) {
		t.Fatalf("ordinary vanished session leaked purged/gone: %s", raw)
	}
}

func TestApplyArchiveCrossEpochProtection(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	// Build E1 with a high revision for claude:k1 plus claude:old.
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

	// Desk loses sessions.db -> rebuilt feed E2 with rev=1 for claude:k1, and claude:old gone.
	desk.Store.Close()
	if err := os.Remove(filepath.Join(desk.dir, "sessions.db")); err != nil {
		t.Fatal(err)
	}
	desk.open("d1", "desk")
	desk.src.remove("claude:old")
	desk.src.put("claude:k1", "E2 rebuilt title", 5000, "e2 fresh body")
	desk.SyncLocal(ctx)
	e2, err := desk.Store.Epoch()
	if err != nil || e2 == e1 {
		t.Fatalf("expected new epoch: e1=%q e2=%q err=%v", e1, e2, err)
	}

	// Laptop directly pulls desk at E2 BEFORE archive has seen E2.
	if err := laptop.Pull(ctx, Peer{ID: "d1", Name: "desk", Online: true, Addr: "d1", Protocol: 1}); err != nil {
		t.Fatal(err)
	}
	meta, ok, err := laptop.Store.lookupMeta(ctx, "d1", "claude:k1")
	if err != nil || !ok || meta.Rev != 1 || meta.Epoch != e2 || meta.Session.Title != "E2 rebuilt title" {
		t.Fatalf("laptop direct E2 lookup = %+v ok=%v err=%v", meta, ok, err)
	}

	// Lagging archive relays E1/rev=9 live AND E1 gone for claude:k1 plus E1 live for claude:old.
	laggingLive := []archiveChange{
		{
			ArchiveRev: 100, Node: "d1", NodeName: "desk", NodeEpoch: e1,
			Change: Change{Rev: 90, Session: Session{Key: "claude:k1", Agent: "claude", Title: "Lagging E1 live", UpdatedAt: 1000}},
		},
		{
			ArchiveRev: 101, Node: "d1", NodeName: "desk", NodeEpoch: e1,
			Change: Change{Rev: 91, Gone: true, Session: Session{Key: "claude:k1", Agent: "claude", Title: "Lagging E1 gone", UpdatedAt: 1000}},
		},
		{
			ArchiveRev: 102, Node: "d1", NodeName: "desk", NodeEpoch: e1,
			Change: Change{Rev: 92, Session: Session{Key: "claude:old", Agent: "claude", Title: "Lagging E1 live old", UpdatedAt: 900}},
		},
	}
	if err := laptop.Store.ApplyArchive(ctx, laptop.Self.ID, "a1", "arch-e", laggingLive, 102, true); err != nil {
		t.Fatal(err)
	}
	meta, ok, err = laptop.Store.lookupMeta(ctx, "d1", "claude:k1")
	if err != nil || !ok || meta.Gone || meta.Rev != 1 || meta.Epoch != e2 || meta.Session.Title != "E2 rebuilt title" {
		t.Fatalf("lagging E1 archive overwrote direct E2 session: %+v ok=%v err=%v", meta, ok, err)
	}
	if _, _, _, oldOK, _ := laptop.Store.LookupAny(ctx, "d1", "claude:old"); oldOK {
		t.Fatal("lagging E1 non-gone archive entry resurrected claude:old in E2")
	}

	// Once archive catches up to E2, claude:old is relayed as E1 gone=1 and retained cleanly
	// because claude:old does not exist in E2; claude:k1 stays live in E2.
	arch.Round(ctx)
	if err := laptop.PullArchive(ctx, Peer{ID: "a1", Name: "archive", Online: true, Addr: "a1", Protocol: 1, Archive: true}); err != nil {
		t.Fatal(err)
	}
	oldMeta, oldOK, err := laptop.Store.lookupMeta(ctx, "d1", "claude:old")
	if err != nil || !oldOK || !oldMeta.Gone || oldMeta.Epoch != e1 {
		t.Fatalf("older-epoch gone claude:old = %+v ok=%v err=%v", oldMeta, oldOK, err)
	}
	texts, r, err := laptop.readAll("desk", "claude:old", 10)
	if err != nil || !slices.Equal(texts, []string{"old text"}) || r.From != "archive" || r.Stale {
		t.Fatalf("reading E1 gone claude:old after E2 rebuild: texts=%v from=%q stale=%v err=%v", texts, r.From, r.Stale, err)
	}
}

func TestCopyFreshnessVerifiesEpoch(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	// Create high-rev session in E1, archive marks it gone, laptop caches E1/rev=6 copy.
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
	haveE1, ok, err := laptop.Store.Cached(ctx, "d1", "claude:k1")
	if err != nil || !ok || haveE1.Epoch != e1 || haveE1.Rev < 5 {
		t.Fatalf("cached E1 copy = %+v ok=%v err=%v", haveE1, ok, err)
	}

	// Desk rebuilds sessions.db -> E2/rev=1 with claude:k1 alive again!
	desk.Store.Close()
	if err := os.Remove(filepath.Join(desk.dir, "sessions.db")); err != nil {
		t.Fatal(err)
	}
	desk.open("d1", "desk")
	desk.src.put("claude:k1", "E2 title", 5000, "e2 brand new")
	desk.SyncLocal(ctx)
	e2, _ := desk.Store.Epoch()
	if err := laptop.Pull(ctx, Peer{ID: "d1", Name: "desk", Online: true, Addr: "d1", Protocol: 1}); err != nil {
		t.Fatal(err)
	}

	// useCopy MUST reject an E1 copy while session's expected epoch is E2.
	gen, err := laptop.Store.NewCopy(ctx, "d1", "claude:k1")
	if err != nil {
		t.Fatal(err)
	}
	if err := laptop.Store.useCopy(ctx, "d1", "claude:k1", e1, gen, 99, true, 1, nil, 0, true); !errors.Is(err, ErrFeedChanged) {
		t.Fatalf("useCopy(allowArchive) with wrong epoch = %v, want ErrFeedChanged", err)
	}
	if err := laptop.Store.UseCopy(ctx, "d1", "claude:k1", e1, gen, 99, true, 1, nil); !errors.Is(err, ErrFeedChanged) {
		t.Fatalf("UseCopy with wrong epoch = %v, want ErrFeedChanged", err)
	}

	// While desk is offline and archive still lags on E1, laptop MUST NOT treat E1/rev=6
	// copy as fresh for E2/rev=1: it must report Stale=true and reject lagging archive's E1 copy.
	desk.online = false
	texts, r, err := laptop.readAll("desk", "claude:k1", 20)
	if err != nil || r.From != "cache" || !r.Stale || len(texts) == 0 {
		t.Fatalf("read with mismatched copy epoch while desk offline: from=%q stale=%v texts=%v err=%v", r.From, r.Stale, texts, err)
	}

	// Once archive catches up to E2/rev=1 (still rev=1 < cached E1 rev=6!), laptop must fetch
	// E2/rev=1 from archive rather than returning errArchiveNotNewer!
	desk.online = true
	arch.Round(ctx)
	desk.online = false
	texts, r, err = laptop.readAll("desk", "claude:k1", 20)
	if err != nil || r.From != "archive" || r.Stale || !slices.Equal(texts, []string{"e2 brand new"}) {
		t.Fatalf("read E2/rev=1 from archive over cached E1/rev=6: from=%q stale=%v texts=%v err=%v", r.From, r.Stale, texts, err)
	}
	haveE2, ok, err := laptop.Store.Cached(ctx, "d1", "claude:k1")
	if err != nil || !ok || haveE2.Epoch != e2 || haveE2.Rev != 1 {
		t.Fatalf("updated cached copy = %+v ok=%v err=%v", haveE2, ok, err)
	}
}

func TestArchiveMessagesPreservesIncompleteFlag(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	desk.src.put("claude:big", "Truncated session", 2000, "prefix one", "prefix two")
	desk.src.messages["claude:big"][0].Kind = "text"
	desk.src.messages["claude:big"][1].Kind = "text"
	desk.SyncLocal(ctx)
	arch.Round(ctx)
	laptop.Round(ctx)

	// Store an incomplete copy (complete=false) on archive, as produced by the 256 MiB / 2000-page cap.
	e1, _ := desk.Store.Epoch()
	gen, err := arch.Store.NewCopy(ctx, "d1", "claude:big")
	if err != nil {
		t.Fatal(err)
	}
	if err := arch.Store.AddToCopy(ctx, "d1", "claude:big", gen, desk.src.messages["claude:big"][:1]); err != nil {
		t.Fatal(err)
	}
	lvl := 2
	if err := arch.Store.useCopy(ctx, "d1", "claude:big", e1, gen, 1, false, 1, &lvl, -1, false); err != nil {
		t.Fatal(err)
	}

	pg, err := arch.ArchiveMessages(ctx, "d1", "claude:big", 0, 10)
	if err != nil || pg.More || !pg.Incomplete || len(pg.Messages) != 1 {
		t.Fatalf("ArchiveMessages incomplete copy = %+v, %v", pg, err)
	}

	// Desk goes offline; laptop reads via archive and must preserve complete=false.
	desk.online = false
	texts, r, err := laptop.readAll("desk", "claude:big", 10)
	if err != nil || !slices.Equal(texts, []string{"prefix one"}) || r.From != "archive" || !r.Incomplete {
		t.Fatalf("laptop read incomplete from archive: texts=%v from=%q incomplete=%v err=%v", texts, r.From, r.Incomplete, err)
	}
	cp, ok, err := laptop.Store.Cached(ctx, "d1", "claude:big")
	if err != nil || !ok || cp.Complete {
		t.Fatalf("laptop cached copy = %+v ok=%v err=%v, want Complete=false", cp, ok, err)
	}
	// Subsequent cache read and copy search must both preserve incomplete state.
	_, r2, err := laptop.readAll("desk", "claude:big", 10)
	if err != nil || r2.From != "cache" || !r2.Incomplete {
		t.Fatalf("second read incomplete from cache: from=%q incomplete=%v err=%v", r2.From, r2.Incomplete, err)
	}
	sr, held, err := laptop.Store.SearchCopies(ctx, "d1", SearchQuery{Terms: []string{"prefix"}, Limit: 50})
	if err != nil || !held || !sr.Partial || !strings.Contains(sr.Note, "incomplete copies") {
		t.Fatalf("SearchCopies of incomplete archive copy = %+v held=%v err=%v", sr, held, err)
	}
}

func TestLaggingArchiveCopyWhenSourceDisappears(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	desk.src.put("claude:lag", "Lagging gone", 2000, "msg1")
	desk.src.messages["claude:lag"][0].Kind = "text"
	desk.src.put("claude:fresh", "Fresh gone", 1000, "fresh1")
	desk.src.messages["claude:fresh"][0].Kind = "text"
	desk.SyncLocal(ctx)
	arch.Round(ctx)
	laptop.Round(ctx)

	// Desk adds msg2 to claude:lag (rev advances), archive pulls ONLY metadata (does not mirror yet).
	desk.src.add("claude:lag", "msg2")
	desk.src.messages["claude:lag"][1].Kind = "text"
	desk.SyncLocal(ctx)
	if err := arch.Pull(ctx, Peer{ID: "d1", Name: "desk", Online: true, Addr: "d1", Protocol: 1}); err != nil {
		t.Fatal(err)
	}
	_, lastLiveRev, _, _, err := arch.Store.LookupAny(ctx, "d1", "claude:lag")
	if err != nil {
		t.Fatal(err)
	}

	// Before archive mirrors lastLiveRev, BOTH sessions disappear from desk.
	desk.src.remove("claude:lag")
	desk.src.remove("claude:fresh")
	desk.SyncLocal(ctx)
	arch.Round(ctx)

	// Archive must preserve sessions.rev == lastLiveRev (NOT the deletion tombstone rev).
	_, lagRev, lagGone, lagOK, err := arch.Store.LookupAny(ctx, "d1", "claude:lag")
	if err != nil || !lagOK || !lagGone || lagRev != lastLiveRev {
		t.Fatalf("lagging gone LookupAny: rev=%d want %d gone=%v ok=%v err=%v", lagRev, lastLiveRev, lagGone, lagOK, err)
	}
	cpLag, ok, err := arch.Store.Cached(ctx, "d1", "claude:lag")
	if err != nil || !ok || cpLag.Rev >= lagRev {
		t.Fatalf("expected lagging copy rev < live rev: cp=%+v liveRev=%d ok=%v err=%v", cpLag, lagRev, ok, err)
	}

	// ArchiveMessages and Read on archive must report Stale=true for claude:lag, Stale=false for claude:fresh.
	pgLag, err := arch.ArchiveMessages(ctx, "d1", "claude:lag", 0, 10)
	if err != nil || !pgLag.Stale {
		t.Fatalf("ArchiveMessages(lag) = %+v, %v, want Stale=true", pgLag, err)
	}
	pgFresh, err := arch.ArchiveMessages(ctx, "d1", "claude:fresh", 0, 10)
	if err != nil || pgFresh.Stale {
		t.Fatalf("ArchiveMessages(fresh) = %+v, %v, want Stale=false", pgFresh, err)
	}
	_, readLag, err := arch.readAll("desk", "claude:lag", 10)
	if err != nil || !readLag.Stale {
		t.Fatalf("archive Read(lag) stale=%v err=%v, want true", readLag.Stale, err)
	}
	_, readFresh, err := arch.readAll("desk", "claude:fresh", 10)
	if err != nil || readFresh.Stale {
		t.Fatalf("archive Read(fresh) stale=%v err=%v, want false", readFresh.Stale, err)
	}

	// SearchArchive (both goneOnly=false and goneOnly=true) must report Partial=true for lagging gone copy.
	for _, goneOnly := range []bool{false, true} {
		sr, err := arch.ArchiveSearch(ctx, "d1", SearchQuery{Terms: []string{"msg1"}, Limit: 50}, goneOnly)
		if err != nil || !sr.Partial || !strings.Contains(sr.Note, "unmirrored copies") || len(sr.Hits) != 1 {
			t.Fatalf("ArchiveSearch(goneOnly=%v) = %+v, %v", goneOnly, sr, err)
		}
	}

	// Light node pulling archive also sees Stale=true when reading claude:lag, Stale=false for claude:fresh.
	laptop.Round(ctx)
	_, lrLag, err := laptop.readAll("desk", "claude:lag", 10)
	if err != nil || lrLag.From != "archive" || !lrLag.Stale {
		t.Fatalf("laptop Read(lag) from=%q stale=%v err=%v", lrLag.From, lrLag.Stale, err)
	}
	_, lrFresh, err := laptop.readAll("desk", "claude:fresh", 10)
	if err != nil || lrFresh.From != "archive" || lrFresh.Stale {
		t.Fatalf("laptop Read(fresh) from=%q stale=%v err=%v", lrFresh.From, lrFresh.Stale, err)
	}
}

func TestArchiveMessagesSingleSnapshotUnderConcurrentMirror(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	desk.src.put("claude:snap", "Snapshot", 1000, "m1", "m2", "m3")
	desk.SyncLocal(ctx)
	arch.Round(ctx)

	// Repeatedly bump desk & mirror on arch while another goroutine reads ArchiveMessages concurrently.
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
			// Every snapshot must contain the full set of messages for its generation (at least 3, never 0).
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
	// Ensure reader ran at least once before stopping.
	for reads.Load() == 0 {
		runtime.Gosched()
	}
	close(stop)
	wg.Wait()
	select {
	case err := <-errCh:
		t.Fatal(err)
	default:
	}
}

func TestEvictCopiesNoTOCTOUWithConcurrentReadAndAround(t *testing.T) {
	desk, laptop, net := pair(t)
	body := strings.Repeat("b", 400)
	desk.src.put("claude:s1", "S1", 1000, body, body, body)
	desk.src.put("claude:s2", "S2", 2000, body, body, body)
	for _, k := range []string{"claude:s1", "claude:s2"} {
		for i := range desk.src.messages[k] {
			desk.src.messages[k][i].Kind = "text"
		}
	}
	net.sync()
	if _, _, err := laptop.readAll("desk", "claude:s1", 10); err != nil {
		t.Fatal(err)
	}
	if _, _, err := laptop.readAll("desk", "claude:s2", 10); err != nil {
		t.Fatal(err)
	}
	laptop.CopyCacheBytes = 1 // every unlocked copy is over cap

	// Part A: deterministic per-key lock verification across writer -> reader downgrade and eviction.
	downgrade, unlock := laptop.lockCopyForRead(desk.Self.ID, "claude:s1")
	laptop.evictCopies(ctx, "", "")
	if _, ok, _ := laptop.Store.Cached(ctx, desk.Self.ID, "claude:s1"); !ok {
		t.Fatal("evictCopies evicted copy while writer lock was held")
	}
	if _, ok, _ := laptop.Store.Cached(ctx, desk.Self.ID, "claude:s2"); ok {
		t.Fatal("evictCopies did not evict unlocked sibling s2")
	}
	// Atomically downgrade to read guard (active CachedMessages window): eviction must STILL skip s1.
	downgrade()
	if _, ok := laptop.tryLockEvict(desk.Self.ID, "claude:s1"); ok {
		t.Fatal("tryLockEvict succeeded while read guard was held")
	}
	laptop.evictCopies(ctx, "", "")
	if _, ok, _ := laptop.Store.Cached(ctx, desk.Self.ID, "claude:s1"); !ok {
		t.Fatal("evictCopies evicted copy while read guard was held")
	}
	unlock()

	// While an eviction holds tryLockEvict, a concurrent lockCopyForRead must block until eviction finishes.
	evictUnlock, ok := laptop.tryLockEvict(desk.Self.ID, "claude:s1")
	if !ok {
		t.Fatal("tryLockEvict failed on idle key")
	}
	acquired := make(chan struct{})
	go func() {
		_, u := laptop.lockCopyForRead(desk.Self.ID, "claude:s1")
		close(acquired)
		u()
	}()
	for {
		laptop.mu.Lock()
		l := laptop.copying[[2]string{desk.Self.ID, "claude:s1"}]
		w := 0
		if l != nil {
			w = l.waiting
		}
		laptop.mu.Unlock()
		if w == 2 {
			break
		}
		runtime.Gosched()
	}
	select {
	case <-acquired:
		t.Fatal("lockCopyForRead acquired while eviction lock was held")
	default:
	}
	evictUnlock()
	<-acquired

	// Part B: concurrent Read, Around, and evictCopies under -race must never tear a read or lose locks.
	anchorID := desk.src.messages["claude:s1"][1].ID
	var wg sync.WaitGroup
	errCh := make(chan error, 1)
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 15 {
				texts, _, err := laptop.readAll("desk", "claude:s1", 1)
				if err != nil || len(texts) != 3 {
					select {
					case errCh <- errors.New("concurrent Read returned wrong message count"):
					default:
					}
					return
				}
				ar, err := laptop.Around(ctx, "desk", "claude:s1", anchorID, 1, 1, nil)
				if err != nil || len(ar.Messages) != 3 {
					select {
					case errCh <- errors.New("concurrent Around returned wrong message count"):
					default:
					}
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 30 {
			laptop.evictCopies(ctx, "", "")
		}
	}()
	wg.Wait()
	select {
	case err := <-errCh:
		t.Fatal(err)
	default:
	}
	laptop.mu.Lock()
	leaked := len(laptop.copying)
	laptop.mu.Unlock()
	if leaked != 0 {
		t.Fatalf("leaked %d copy locks", leaked)
	}
}

func TestForgetDurableRetryAndManualExplicitRetry(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	desk.src.put("claude:s1", "Offline target", 2000, "secret one")
	desk.src.put("claude:s2", "Failing archive target", 1000, "secret two")
	net.sync()
	arch.Round(ctx)
	laptop.Round(ctx)

	// Case A: desk is offline while archive is online -> forget succeeds locally & on archive,
	// persists pending_forget=1 for desk across restart, and delivers automatically in Round().
	desk.online = false
	res, err := laptop.Forget(ctx, "", "claude:s1")
	if err != nil || res.Ref != "desk/claude:s1" || !slices.Equal(res.Pending, []string{"desk"}) || len(res.Errors) != 0 {
		t.Fatalf("Forget with offline desk = %+v, %v", res, err)
	}
	if _, _, _, ok, _ := arch.Store.LookupAny(ctx, "d1", "claude:s1"); ok {
		t.Fatal("online archive did not immediately purge claude:s1")
	}
	pfs, err := laptop.Store.PendingForgets(ctx)
	if err != nil || len(pfs) != 1 || pfs[0].Node != "d1" || pfs[0].Key != "claude:s1" || pfs[0].Peer != "d1" {
		t.Fatalf("PendingForgets = %+v, %v", pfs, err)
	}

	// Simulate laptop restart before desk comes online: pending_forget must survive!
	laptop.Store.Close()
	laptop.open("l1", "laptop")
	pfs, err = laptop.Store.PendingForgets(ctx)
	if err != nil || len(pfs) != 1 {
		t.Fatalf("PendingForgets after restart = %+v, %v", pfs, err)
	}

	// Desk comes back online; laptop.Round(ctx) delivers pending forget and clears pending_forget.
	desk.online = true
	laptop.Round(ctx)
	if _, _, _, ok, _ := desk.Store.LookupAny(ctx, "d1", "claude:s1"); ok {
		t.Fatal("desk was not purged when it came back online")
	}
	desk.SyncLocal(ctx)
	if _, _, _, ok, _ := desk.Store.LookupAny(ctx, "d1", "claude:s1"); ok {
		t.Fatal("desk re-imported claude:s1 after automatic forget retry")
	}
	pfs, err = laptop.Store.PendingForgets(ctx)
	if err != nil || len(pfs) != 0 {
		t.Fatalf("PendingForgets after delivery = %+v, %v", pfs, err)
	}

	// Case B: archive fails transiently during Forget; manual retry with explicit NODE/KEY succeeds!
	failArch := true
	laptop.Post = func(ctx context.Context, p Peer, path string, in, out any) error {
		if failArch && p.ID == "a1" {
			return errors.New("temporary archive outage")
		}
		return net.post(ctx, p, path, in, out)
	}
	res2, err := laptop.Forget(ctx, "desk", "claude:s2")
	if err != nil || len(res2.Errors) != 1 || !slices.Equal(res2.Pending, []string{"archive"}) {
		t.Fatalf("Forget with failing archive = %+v, %v", res2, err)
	}
	if _, _, _, ok, _ := arch.Store.LookupAny(ctx, "d1", "claude:s2"); !ok {
		t.Fatal("archive should still have claude:s2 before retry")
	}
	failArch = false
	resRetry, err := laptop.Forget(ctx, "desk", "claude:s2")
	if err != nil || len(resRetry.Errors) != 0 || len(resRetry.Pending) != 0 {
		t.Fatalf("manual explicit NODE/KEY forget retry = %+v, %v", resRetry, err)
	}
	if _, _, _, ok, _ := arch.Store.LookupAny(ctx, "d1", "claude:s2"); ok {
		t.Fatal("archive was not purged by manual explicit retry")
	}
	if pfs, _ := laptop.Store.PendingForgets(ctx); len(pfs) != 0 {
		t.Fatalf("PendingForgets after manual retry = %+v", pfs)
	}
	// Key-only forget on already-purged session and unknown explicit key still return ErrNotFound.
	if _, err := laptop.Forget(ctx, "", "claude:s2"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("key-only forget of purged session = %v, want ErrNotFound", err)
	}
	if _, err := laptop.Forget(ctx, "desk", "claude:never"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("explicit forget of unknown key = %v, want ErrNotFound", err)
	}
}

func TestSchema2RollbackTriggersAllCases(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	desk.src.put("claude:a", "Original A", 1000, "small")
	desk.src.put("claude:secret", "Secret", 2000, "private text")
	s := desk.src.sessions["claude:secret"]
	s.Files = []string{"/home/alice/private.txt"}
	s.Structure = 2
	desk.src.sessions["claude:secret"] = s
	desk.SyncLocal(ctx)
	arch.Round(ctx)

	// --- Case A: rolled-back binary updates content -> copy_meta deleted, copy_epoch cleared, recomputed on reopen ---
	beforeBytes, err := arch.Store.CopyBytes(ctx)
	if err != nil || beforeBytes <= 0 {
		t.Fatalf("initial CopyBytes = %d, %v", beforeBytes, err)
	}
	bigText := strings.Repeat("R", 2000)
	if _, err := arch.Store.db.Exec(`
		INSERT INTO messages(node, key, gen, id, seq, role, ts, text) VALUES ('d1', 'claude:a', 99, 1, 1, 'user', 1000, ?)`, bigText); err != nil {
		t.Fatal(err)
	}
	if _, err := arch.Store.db.Exec(`
		UPDATE content SET gen = 99, rev = 2, fetched_at = 2000 WHERE node = 'd1' AND key = 'claude:a'`); err != nil {
		t.Fatal(err)
	}
	var cmCount int
	var copyEp string
	if err := arch.Store.db.QueryRow(`SELECT count(*) FROM copy_meta WHERE node='d1' AND key='claude:a'`).Scan(&cmCount); err != nil || cmCount != 0 {
		t.Fatalf("Case A: copy_meta not invalidated on content UPDATE: count=%d err=%v", cmCount, err)
	}
	if err := arch.Store.db.QueryRow(`SELECT copy_epoch FROM session_state WHERE node='d1' AND key='claude:a'`).Scan(&copyEp); err != nil || copyEp != "" {
		t.Fatalf("Case A: copy_epoch not cleared on content UPDATE: %q (%v)", copyEp, err)
	}
	// Reopen store (upgrade back): copy_meta.bytes must be recomputed from messages!
	arch.Store.Close()
	arch.open("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true
	var recomputed int64
	if err := arch.Store.db.QueryRow(`SELECT bytes FROM copy_meta WHERE node='d1' AND key='claude:a'`).Scan(&recomputed); err != nil || recomputed < 2000 {
		t.Fatalf("Case A: recomputed copy_meta.bytes = %d (%v), want >= 2000", recomputed, err)
	}

	// --- Case B: rolled-back binary updates sessions -> archive_rev reset to 0, reassigned on upgrade ---
	var oldArchRev, maxArchRev int64
	if err := arch.Store.db.QueryRow(`SELECT archive_rev FROM session_state WHERE node='d1' AND key='claude:a'`).Scan(&oldArchRev); err != nil || oldArchRev == 0 {
		t.Fatalf("Case B: initial archive_rev = %d (%v)", oldArchRev, err)
	}
	if err := arch.Store.db.QueryRow(`SELECT MAX(archive_rev) FROM session_state`).Scan(&maxArchRev); err != nil || maxArchRev < oldArchRev {
		t.Fatalf("Case B: max archive_rev = %d (%v)", maxArchRev, err)
	}
	if _, err := arch.Store.db.Exec(`UPDATE sessions SET title = 'Modified during rollback', rev = 50 WHERE node='d1' AND key='claude:a'`); err != nil {
		t.Fatal(err)
	}
	var resetArchRev int64
	if err := arch.Store.db.QueryRow(`SELECT archive_rev FROM session_state WHERE node='d1' AND key='claude:a'`).Scan(&resetArchRev); err != nil || resetArchRev != 0 {
		t.Fatalf("Case B: archive_rev after rollback sessions UPDATE = %d (%v), want 0", resetArchRev, err)
	}
	// Serving ArchiveChanges reassigns a fresh archive_rev > maxArchRev so downstream nodes receive the update!
	pg, err := arch.ArchiveChanges(ctx, maxArchRev, MaxPage)
	if err != nil || len(pg.Changes) != 1 || pg.Changes[0].Key != "claude:a" || pg.Changes[0].Title != "Modified during rollback" || pg.Changes[0].ArchiveRev <= maxArchRev {
		t.Fatalf("Case B: ArchiveChanges after rollback = %+v, %v", pg, err)
	}

	// --- Case C: rolled-back binary running old SetLocal cannot re-publish a purged local session ---
	if _, err := desk.Forget(ctx, "desk", "claude:secret"); err != nil {
		t.Fatal(err)
	}
	// Simulate old SetLocal's UPDATE (ON CONFLICT DO UPDATE SET deleted=0, ...) on sessions.
	if _, err := desk.Store.db.Exec(`
		INSERT INTO sessions(node, key, rev, deleted, print, agent, title, project, project_path, messages, files, structure)
		VALUES ('d1', 'claude:secret', 99, 0, 'fp', 'claude', 'Leaked Title', 'proj', '/home/alice/proj', 5, '["/home/alice/private.txt"]', 2)
		ON CONFLICT(node, key) DO UPDATE SET
		  rev = excluded.rev, deleted = 0, print = excluded.print, title = excluded.title,
		  project = excluded.project, project_path = excluded.project_path, messages = excluded.messages,
		  files = excluded.files, structure = excluded.structure`); err != nil {
		t.Fatal(err)
	}
	var del int
	var title, files string
	if err := desk.Store.db.QueryRow(`SELECT deleted, title, files FROM sessions WHERE node='d1' AND key='claude:secret'`).Scan(&del, &title, &files); err != nil || del != 1 || title != "" || files != "null" {
		t.Fatalf("Case C (UPDATE): purged session leaked: deleted=%d title=%q files=%q err=%v", del, title, files, err)
	}
	// Also test fresh INSERT into sessions while session_state.purged=1.
	if _, err := desk.Store.db.Exec(`DELETE FROM sessions WHERE node='d1' AND key='claude:secret'`); err != nil {
		t.Fatal(err)
	}
	if _, err := desk.Store.db.Exec(`
		INSERT INTO sessions(node, key, rev, deleted, print, agent, title, files, structure)
		VALUES ('d1', 'claude:secret', 100, 0, 'fp', 'claude', 'Leaked Insert', '["/home/alice/private.txt"]', 2)`); err != nil {
		t.Fatal(err)
	}
	if err := desk.Store.db.QueryRow(`SELECT deleted, title, files FROM sessions WHERE node='d1' AND key='claude:secret'`).Scan(&del, &title, &files); err != nil || del != 1 || title != "" || files != "null" {
		t.Fatalf("Case C (INSERT): purged session leaked: deleted=%d title=%q files=%q err=%v", del, title, files, err)
	}
	// Export must NOT emit any live session or message content for the purged session
	// (at most an empty deleted:true tombstone).
	exp, err := desk.Export(ctx, ExportOptions{Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	for _, it := range exp.Items {
		if it.Key == "claude:secret" {
			if it.Type != "session" || !it.Deleted || (it.Session != nil && (it.Session.Title != "" || len(it.Session.Files) != 0)) {
				t.Fatalf("Case C: purged session leaked into export: %+v (sess=%+v)", it, it.Session)
			}
		}
	}
}

func TestSearchOfflineMergesLocalCopiesWhenArchivePartial(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	desk.src.put("claude:mirrored", "Mirrored", 1000, "shared needle alpha")
	desk.src.put("claude:localonly", "Not mirrored yet", 2000, "shared needle beta")
	for _, k := range []string{"claude:mirrored", "claude:localonly"} {
		desk.src.messages[k][0].Kind = "text"
	}

	// Block archive from mirroring claude:localonly so archive returns Partial=true.
	arch.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if strings.Contains(path, "claude%3Alocalonly") {
			return errors.New("archive mirror pending")
		}
		return net.fetch(ctx, p, path, out)
	}
	desk.SyncLocal(ctx)
	arch.Round(ctx)
	laptop.Round(ctx)

	// Laptop reads BOTH sessions locally before desk goes offline.
	if _, _, err := laptop.readAll("desk", "claude:mirrored", 10); err != nil {
		t.Fatal(err)
	}
	if _, _, err := laptop.readAll("desk", "claude:localonly", 10); err != nil {
		t.Fatal(err)
	}

	desk.online = false

	// Hit search: must return BOTH claude:mirrored (from archive) and claude:localonly (merged from local copies),
	// with zero duplicates and Searched="archive", Partial=true.
	res, err := laptop.Search(ctx, SearchQuery{Terms: []string{"shared needle"}, Node: "desk", Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Nodes) != 1 || res.Nodes[0].Searched != "archive" || !res.Nodes[0].Partial {
		t.Fatalf("Search node state = %+v", res.Nodes)
	}
	gotKeys := make([]string, 0, len(res.Hits))
	for _, h := range res.Hits {
		gotKeys = append(gotKeys, h.Key)
	}
	if !slices.Equal(gotKeys, []string{"claude:localonly", "claude:mirrored"}) {
		t.Fatalf("merged search hit keys = %v, want [claude:localonly claude:mirrored]", gotKeys)
	}

	// Grouped search (--by-session) must also merge non-duplicate sessions cleanly.
	gres, err := laptop.Search(ctx, SearchQuery{Terms: []string{"shared needle"}, Node: "desk", BySession: true, Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	gotGroupKeys := make([]string, 0, len(gres.Sessions))
	for _, g := range gres.Sessions {
		gotGroupKeys = append(gotGroupKeys, g.Key)
	}
	if !slices.Equal(gotGroupKeys, []string{"claude:localonly", "claude:mirrored"}) {
		t.Fatalf("merged grouped search keys = %v, want [claude:localonly claude:mirrored]", gotGroupKeys)
	}
}

func TestArchiveSearchCallOutput(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	desk.src.put("codex:archout", "Archive call output", 3000, "ran deploy")
	s := desk.src.sessions["codex:archout"]
	s.Structure = 2
	desk.src.sessions[s.Key] = s
	m := &desk.src.messages[s.Key][0]
	m.Role = "assistant"
	m.Kind = "text"
	m.Structure = 2
	m.Calls = []Call{
		{Call: "c0", Tool: "Bash", Input: "alpha deploy", Output: "ERROR: archive_out_sentinel beta", Error: true},
		{Call: "c1", Tool: "Bash", Input: "dupkey in", Output: "dupkey out"},
	}

	desk.SyncLocal(ctx)
	arch.Round(ctx)
	laptop.Round(ctx)

	// Desk goes offline; laptop searches via archive node.
	desk.online = false
	res, err := laptop.Search(ctx, SearchQuery{
		Node: "desk", Terms: []string{"archive_out_sentinel", "beta"}, Tool: "Bash", Errors: true, Limit: 50,
	})
	if err != nil || len(res.Nodes) != 1 || res.Nodes[0].Searched != "archive" || res.Nodes[0].Partial ||
		len(res.Hits) != 1 || res.Hits[0].Call == nil || *res.Hits[0].Call != 0 ||
		!strings.Contains(res.Hits[0].Snippet, "archive_out_sentinel") {
		t.Fatalf("archive call output search = %+v, %v", res, err)
	}
	// Split terms across input vs output must NOT match on archive.
	res, err = laptop.Search(ctx, SearchQuery{Node: "desk", Terms: []string{"alpha", "beta"}, Limit: 50})
	if err != nil || len(res.Hits) != 0 {
		t.Fatalf("archive split input/output false match = %+v, %v", res, err)
	}
	// Grouped search counts input+output match on same call once.
	gres, err := laptop.Search(ctx, SearchQuery{Node: "desk", Terms: []string{"dupkey"}, BySession: true, Limit: 50})
	if err != nil || len(gres.Sessions) != 1 || gres.Sessions[0].Hits != 1 {
		t.Fatalf("archive dupkey grouped = %+v, %v", gres, err)
	}
}
