package sessions

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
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
