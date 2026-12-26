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
	"testing"
	"time"
)

func TestLightNodeLRUCopyEviction(t *testing.T) {
	desk, laptop, net := pair(t)
	body := strings.Repeat("a", 500)
	for _, k := range []string{"claude:s1", "claude:s2", "claude:s3"} {
		desk.src.putText(k, k, 1000, body)
	}
	net.sync()

	if _, _, err := laptop.readAll("desk", "claude:s1", 10); err != nil {
		t.Fatal(err)
	}
	oneSize, err := laptop.Store.CopyBytes(ctx)
	if err != nil || oneSize <= 0 {
		t.Fatalf("CopyBytes = %d, %v", oneSize, err)
	}

	// Cap at 2.5 copies so at most 2 fit.
	laptop.CopyCacheBytes = oneSize*2 + oneSize/2
	for _, k := range []string{"claude:s2", "claude:s1", "claude:s3"} {
		net.now = net.now.Add(time.Minute)
		if _, _, err := laptop.readAll("desk", k, 10); err != nil {
			t.Fatal(err)
		}
	}
	if !laptop.hasCopy("d1", "claude:s1") || laptop.hasCopy("d1", "claude:s2") || !laptop.hasCopy("d1", "claude:s3") {
		t.Fatalf("LRU state: s1=%v s2=%v s3=%v, want true/false/true",
			laptop.hasCopy("d1", "claude:s1"), laptop.hasCopy("d1", "claude:s2"), laptop.hasCopy("d1", "claude:s3"))
	}
	if got := titles(laptop.list(Query{})); len(got) != 3 {
		t.Fatalf("eviction removed feed rows: %v", got)
	}
	leftovers := laptop.queryInt(`
		SELECT (SELECT count(*) FROM copy_meta WHERE key='claude:s2') +
		       (SELECT count(*) FROM copy_structure WHERE key='claude:s2') +
		       (SELECT count(*) FROM message_chunks WHERE key='claude:s2') +
		       (SELECT count(*) FROM chunk_index WHERE key='claude:s2') +
		       (SELECT count(*) FROM search_files WHERE key='claude:s2')`)
	if leftovers != 0 {
		t.Fatalf("evicted copy left %d rows", leftovers)
	}

	// A single copy larger than the cap survives its own read call.
	laptop.CopyCacheBytes = oneSize / 2
	net.now = net.now.Add(time.Minute)
	if _, _, err := laptop.readAll("desk", "claude:s2", 10); err != nil {
		t.Fatal(err)
	}
	if !laptop.hasCopy("d1", "claude:s2") || laptop.hasCopy("d1", "claude:s1") || laptop.hasCopy("d1", "claude:s3") {
		t.Fatalf("oversized single session eviction: s1=%v s2=%v s3=%v",
			laptop.hasCopy("d1", "claude:s1"), laptop.hasCopy("d1", "claude:s2"), laptop.hasCopy("d1", "claude:s3"))
	}

	// Active lockCopy skips eviction; once unlocked, Round evicts it.
	unlock := laptop.lockCopy("d1", "claude:s2")
	laptop.Round(ctx)
	unlock()
	if !laptop.hasCopy("d1", "claude:s2") {
		t.Fatal("evicted a copy locked by active lockCopy")
	}
	laptop.Round(ctx)
	if laptop.hasCopy("d1", "claude:s2") {
		t.Fatal("unlocked copy over cap was not evicted in Round")
	}

	// On an archive node, CopyCacheBytes is ignored.
	laptop.Archive = true
	if _, _, err := laptop.readAll("desk", "claude:s1", 10); err != nil {
		t.Fatal(err)
	}
	laptop.Round(ctx)
	if !laptop.hasCopy("d1", "claude:s1") {
		t.Fatal("archive node evicted a copy")
	}
}

func TestEvictCopiesNoTOCTOUWithConcurrentReadAndAround(t *testing.T) {
	desk, laptop, net := pair(t)
	body := strings.Repeat("b", 400)
	desk.src.putText("claude:s1", "S1", 1000, body, body, body)
	desk.src.putText("claude:s2", "S2", 2000, body, body, body)
	net.sync()
	for _, k := range []string{"claude:s1", "claude:s2"} {
		if _, _, err := laptop.readAll("desk", k, 10); err != nil {
			t.Fatal(err)
		}
	}
	laptop.CopyCacheBytes = 1

	// Part A: deterministic per-key lock verification across writer -> reader downgrade and eviction.
	downgrade, unlock := laptop.lockCopyForRead("d1", "claude:s1")
	laptop.evictCopies(ctx, "", "")
	if !laptop.hasCopy("d1", "claude:s1") || laptop.hasCopy("d1", "claude:s2") {
		t.Fatal("evictCopies did not preserve locked s1 while evicting unlocked s2")
	}
	downgrade()
	if _, ok := laptop.tryLockEvict("d1", "claude:s1"); ok {
		t.Fatal("tryLockEvict succeeded while read guard was held")
	}
	laptop.evictCopies(ctx, "", "")
	if !laptop.hasCopy("d1", "claude:s1") {
		t.Fatal("evictCopies evicted copy while read guard was held")
	}
	unlock()

	evictUnlock, ok := laptop.tryLockEvict("d1", "claude:s1")
	if !ok {
		t.Fatal("tryLockEvict failed on idle key")
	}
	acquired := make(chan struct{})
	go func() {
		_, u := laptop.lockCopyForRead("d1", "claude:s1")
		close(acquired)
		u()
	}()
	for {
		laptop.mu.Lock()
		l := laptop.copying[[2]string{"d1", "claude:s1"}]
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

	// Part B: concurrent Read, Around, and evictCopies under -race never tear a read or leak locks.
	anchorID := desk.src.messages["claude:s1"][1].ID
	var wg sync.WaitGroup
	errCh := make(chan error, 1)
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 15 {
				if texts, _, err := laptop.readAll("desk", "claude:s1", 1); err != nil || len(texts) != 3 {
					select {
					case errCh <- errors.New("concurrent Read returned wrong message count"):
					default:
					}
					return
				}
				if ar, err := laptop.Around(ctx, "desk", "claude:s1", anchorID, 1, 1, nil); err != nil || len(ar.Messages) != 3 {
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

func TestEvictCopiesSerializedNoOverEviction(t *testing.T) {
	desk, laptop, net := pair(t)
	body := strings.Repeat("c", 500)
	keys := []string{"claude:e1", "claude:e2", "claude:e3"}
	for _, k := range keys {
		desk.src.putText(k, k, 1000, body)
	}
	net.sync()

	if _, _, err := laptop.readAll("desk", "claude:e1", 10); err != nil {
		t.Fatal(err)
	}
	oneSize, err := laptop.Store.CopyBytes(ctx)
	if err != nil || oneSize <= 0 {
		t.Fatalf("CopyBytes = %d, %v", oneSize, err)
	}

	for iter := range 10 {
		laptop.CopyCacheBytes = 0
		for _, k := range keys {
			net.now = net.now.Add(time.Minute)
			if _, _, err := laptop.readAll("desk", k, 10); err != nil {
				t.Fatal(err)
			}
		}
		laptop.CopyCacheBytes = oneSize*2 + oneSize/2
		start := make(chan struct{})
		var wg sync.WaitGroup
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				laptop.evictCopies(ctx, "", "")
			}()
		}
		close(start)
		wg.Wait()

		remaining := 0
		for _, k := range keys {
			if laptop.hasCopy("d1", k) {
				remaining++
			}
		}
		if remaining != 2 {
			t.Fatalf("iter %d: concurrent evictCopies left %d copies, want 2", iter, remaining)
		}
	}
}

func TestForgetPurgesEverywhereAndBlocksReimport(t *testing.T) {
	desk, laptop, net := pair(t)
	arch := net.archive("a1", "archive")

	desk.src.put("claude:secret", "Secret", 2000, "top secret")
	desk.src.put("claude:keep", "Keep", 1000, "public")
	net.sync()
	arch.Round(ctx)
	laptop.Round(ctx)
	if _, _, err := laptop.readAll("desk", "claude:secret", 10); err != nil {
		t.Fatal(err)
	}

	res, err := laptop.Forget(ctx, "", "claude:secret")
	if err != nil || res.Ref != "desk/claude:secret" || len(res.Errors) != 0 {
		t.Fatalf("Forget = %+v, %v", res, err)
	}
	for _, m := range []*machine{laptop, desk, arch} {
		if _, _, _, ok, _ := m.Store.LookupAny(ctx, "d1", "claude:secret"); ok || m.hasCopy("d1", "claude:secret") {
			t.Fatalf("%s still holds forgotten session", m.Self.Name)
		}
	}

	desk.SyncLocal(ctx)
	if _, _, _, ok, _ := desk.Store.LookupAny(ctx, "d1", "claude:secret"); ok {
		t.Fatal("SetLocal re-imported a forgotten session")
	}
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

	tablet := net.machine("t1", "tablet")
	tablet.Round(ctx)
	if _, _, _, ok, _ := tablet.Store.LookupAny(ctx, "d1", "claude:secret"); ok {
		t.Fatal("tablet listed forgotten session")
	}

	// ControlRoutes exposes POST /v1/sessions/forget, ReadRoutes does not.
	readMux := http.NewServeMux()
	laptop.ReadRoutes(readMux)
	w := httptest.NewRecorder()
	readMux.ServeHTTP(w, httptest.NewRequest("POST", "/v1/sessions/forget?node=desk&key=claude:keep", nil))
	if w.Code != http.StatusNotFound && w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("ReadRoutes accepted forget: %d", w.Code)
	}

	// Non-archive PeerRoutes returns 404 for archive routes and non-self forget.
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

func TestForgetDurableRetryAndManualExplicitRetry(t *testing.T) {
	desk, laptop, net := pair(t)
	arch := net.archive("a1", "archive")

	desk.src.put("claude:s1", "Offline target", 2000, "secret one")
	desk.src.put("claude:s2", "Failing archive target", 1000, "secret two")
	net.sync()
	arch.Round(ctx)
	laptop.Round(ctx)

	// Case A: desk offline -> pending_forget survives restart and delivers automatically in Round.
	desk.online = false
	res, err := laptop.Forget(ctx, "", "claude:s1")
	if err != nil || res.Ref != "desk/claude:s1" || !slices.Equal(res.Pending, []string{"desk"}) || len(res.Errors) != 0 {
		t.Fatalf("Forget with offline desk = %+v, %v", res, err)
	}
	if _, _, _, ok, _ := arch.Store.LookupAny(ctx, "d1", "claude:s1"); ok {
		t.Fatal("online archive did not immediately purge claude:s1")
	}
	if pfs, err := laptop.Store.PendingForgets(ctx); err != nil || len(pfs) != 1 || pfs[0].Node != "d1" || pfs[0].Key != "claude:s1" || pfs[0].Peer != "d1" {
		t.Fatalf("PendingForgets = %+v, %v", pfs, err)
	}

	laptop.Store.Close()
	laptop.open("l1", "laptop")
	if pfs, err := laptop.Store.PendingForgets(ctx); err != nil || len(pfs) != 1 {
		t.Fatalf("PendingForgets after restart = %+v, %v", pfs, err)
	}

	desk.online = true
	laptop.Round(ctx)
	if _, _, _, ok, _ := desk.Store.LookupAny(ctx, "d1", "claude:s1"); ok {
		t.Fatal("desk was not purged when it came back online")
	}
	desk.SyncLocal(ctx)
	if _, _, _, ok, _ := desk.Store.LookupAny(ctx, "d1", "claude:s1"); ok {
		t.Fatal("desk re-imported claude:s1 after automatic forget retry")
	}
	if pfs, err := laptop.Store.PendingForgets(ctx); err != nil || len(pfs) != 0 {
		t.Fatalf("PendingForgets after delivery = %+v, %v", pfs, err)
	}

	// Case B: transient archive outage -> manual explicit NODE/KEY retry succeeds.
	failArch := true
	laptop.Post = func(ctx context.Context, p Peer, path string, in, out any) error {
		if failArch && p.ID == "a1" {
			return errors.New("temporary archive outage")
		}
		return laptop.post(ctx, p, path, in, out)
	}
	if res2, err := laptop.Forget(ctx, "desk", "claude:s2"); err != nil || len(res2.Errors) != 1 || !slices.Equal(res2.Pending, []string{"archive"}) {
		t.Fatalf("Forget with failing archive = %+v, %v", res2, err)
	}
	if _, _, _, ok, _ := arch.Store.LookupAny(ctx, "d1", "claude:s2"); !ok {
		t.Fatal("archive should still have claude:s2 before retry")
	}
	failArch = false
	if resRetry, err := laptop.Forget(ctx, "desk", "claude:s2"); err != nil || len(resRetry.Errors) != 0 || len(resRetry.Pending) != 0 {
		t.Fatalf("manual explicit NODE/KEY forget retry = %+v, %v", resRetry, err)
	}
	if _, _, _, ok, _ := arch.Store.LookupAny(ctx, "d1", "claude:s2"); ok {
		t.Fatal("archive was not purged by manual explicit retry")
	}
	if pfs, _ := laptop.Store.PendingForgets(ctx); len(pfs) != 0 {
		t.Fatalf("PendingForgets after manual retry = %+v", pfs)
	}
	if _, err := laptop.Forget(ctx, "", "claude:s2"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("key-only forget of purged session = %v, want ErrNotFound", err)
	}
	if _, err := laptop.Forget(ctx, "desk", "claude:never"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("explicit forget of unknown key = %v, want ErrNotFound", err)
	}
}

func TestForgetTransactionalPendingAndNonArchivePeerPreserved(t *testing.T) {
	desk, laptop, net := pair(t)
	arch := net.archive("a1", "archive")

	desk.src.put("claude:midcancel", "Cancel mid-RPC", 2000, "secret A")
	desk.src.put("claude:tmpnonarch", "Temp non-archive", 1000, "secret B")
	net.sync()
	arch.Round(ctx)
	laptop.Round(ctx)

	// Case A: cancel ctx right after a1 succeeds, before AckPendingForget and before d1 RPC.
	forgetCtx, cancel := context.WithCancel(ctx)
	laptop.Post = func(c context.Context, p Peer, path string, in, out any) error {
		if p.ID == "a1" {
			if pfs, err := laptop.Store.PendingForgets(ctx); err != nil || len(pfs) != 2 {
				t.Errorf("pending_forget_peers before RPCs = %+v (%v), want 2", pfs, err)
			}
			err := laptop.post(c, p, path, in, out)
			cancel()
			return err
		}
		return c.Err()
	}
	res, err := laptop.Forget(forgetCtx, "desk", "claude:midcancel")
	if err != nil || !slices.Equal(res.Pending, []string{"desk"}) || len(res.Errors) != 1 {
		t.Fatalf("Forget mid-RPC cancel = %+v, %v", res, err)
	}
	if pfs, err := laptop.Store.PendingForgets(ctx); err != nil || len(pfs) != 1 || pfs[0].Peer != "d1" || pfs[0].Key != "claude:midcancel" {
		t.Fatalf("PendingForgets after mid-RPC cancel = %+v (%v)", pfs, err)
	}
	laptop.Post = laptop.post
	laptop.Round(ctx)
	if _, _, _, ok, _ := desk.Store.LookupAny(ctx, "d1", "claude:midcancel"); ok {
		t.Fatal("desk was not purged on Round after mid-RPC cancel")
	}
	if pfs, _ := laptop.Store.PendingForgets(ctx); len(pfs) != 0 {
		t.Fatalf("PendingForgets after Round = %+v, want empty", pfs)
	}

	// Case B: archive returns temporarily as non-archive -> stays pending until archive mode resumes.
	arch.online = false
	if resB, err := laptop.Forget(ctx, "desk", "claude:tmpnonarch"); err != nil || !slices.Equal(resB.Pending, []string{"archive"}) {
		t.Fatalf("Forget with offline archive = %+v, %v", resB, err)
	}
	arch.online, arch.Archive, arch.Self.Archive = true, false, false
	laptop.Round(ctx)
	if pfs, err := laptop.Store.PendingForgets(ctx); err != nil || len(pfs) != 1 || pfs[0].Peer != "a1" || pfs[0].Key != "claude:tmpnonarch" {
		t.Fatalf("PendingForgets falsely acked temporary non-archive peer: %+v (%v)", pfs, err)
	}
	arch.Archive, arch.Self.Archive = true, true
	laptop.Round(ctx)
	if _, _, _, ok, _ := arch.Store.LookupAny(ctx, "d1", "claude:tmpnonarch"); ok {
		t.Fatal("archive was not purged once it returned in archive mode")
	}
	if pfs, _ := laptop.Store.PendingForgets(ctx); len(pfs) != 0 {
		t.Fatalf("PendingForgets after archive returned = %+v, want empty", pfs)
	}
}

func TestPendingForgetClearedOnPurgedSync(t *testing.T) {
	desk, laptop, net := pair(t)
	arch := net.archive("a1", "archive")

	desk.src.put("claude:s1", "Archive purged", 1000, "secret")
	desk.src.put("claude:s2", "Direct purge", 2000, "secret 2")
	desk.src.put("claude:s3", "Origin offline forget", 3000, "secret 3")
	net.sync()
	arch.Round(ctx)
	laptop.Round(ctx)

	// 1. ApplyArchive Deleted&&Purged clears archiveNode pending_forget.
	arch.online = false
	if _, err := laptop.Forget(ctx, "desk", "claude:s1"); err != nil {
		t.Fatal(err)
	}
	if pfs, err := laptop.Store.PendingForgets(ctx); err != nil || len(pfs) != 1 || pfs[0].Peer != "a1" {
		t.Fatalf("PendingForgets = %+v (%v), want [a1]", pfs, err)
	}
	arch.online = true
	if err := arch.ForgetLocal(ctx, "d1", "claude:s1"); err != nil {
		t.Fatal(err)
	}
	if err := laptop.PullArchive(ctx, arch.peer()); err != nil {
		t.Fatal(err)
	}
	if pfs, err := laptop.Store.PendingForgets(ctx); err != nil || len(pfs) != 0 {
		t.Fatalf("PendingForgets after ApplyArchive Deleted&&Purged = %+v (%v)", pfs, err)
	}

	// 2. Direct Pull observing Deleted&&Purged clears origin pending_forget.
	desk.online = false
	if _, err := laptop.Forget(ctx, "desk", "claude:s2"); err != nil {
		t.Fatal(err)
	}
	desk.online = true
	if err := desk.ForgetLocal(ctx, "d1", "claude:s2"); err != nil {
		t.Fatal(err)
	}
	if err := laptop.Pull(ctx, desk.peer()); err != nil {
		t.Fatal(err)
	}
	if pfs, err := laptop.Store.PendingForgets(ctx); err != nil || len(pfs) != 0 {
		t.Fatalf("PendingForgets after applyRemote Deleted&&Purged = %+v (%v)", pfs, err)
	}

	// 3. ApplyArchive must NOT prematurely ack origin d1 when origin was offline during Forget.
	desk.online = false
	if _, err := laptop.Forget(ctx, "desk", "claude:s3"); err != nil {
		t.Fatal(err)
	}
	if pfs, err := laptop.Store.PendingForgets(ctx); err != nil || len(pfs) != 1 || pfs[0].Peer != "d1" {
		t.Fatalf("PendingForgets after forget with offline desk = %+v (%v), want [d1]", pfs, err)
	}
	if err := laptop.PullArchive(ctx, arch.peer()); err != nil {
		t.Fatal(err)
	}
	if pfs, err := laptop.Store.PendingForgets(ctx); err != nil || len(pfs) != 1 || pfs[0].Peer != "d1" {
		t.Fatalf("ApplyArchive prematurely acked origin d1: %+v (%v)", pfs, err)
	}
	arch.online, desk.online = false, true
	laptop.Round(ctx)
	if purged, err := desk.Store.IsPurged(ctx, "d1", "claude:s3"); err != nil || !purged {
		t.Fatalf("origin desk was not purged after reconnect: purged=%v err=%v", purged, err)
	}
	if pfs, err := laptop.Store.PendingForgets(ctx); err != nil || len(pfs) != 0 {
		t.Fatalf("PendingForgets after origin reconnect = %+v (%v)", pfs, err)
	}
}

// A session explicitly forgotten locally must never resurrect from a sibling archive's Search.
func TestPurgedSessionNeverResurrectsFromSiblingSearch(t *testing.T) {
	net := newNetwork(t)
	origin, archA, archB := net.machine("o1", "origin"), net.archive("a1", "archive-a"), net.archive("a2", "archive-b")

	origin.src.putText("codex:secret", "Secret Session", 1000, "topsecret needle alpha")
	origin.src.putText("codex:keep", "Kept Session", 2000, "topsecret needle beta")
	origin.src.putText("codex:unmirrored", "Unmirrored", 3000, "topsecret needle gamma")
	origin.SyncLocal(ctx)
	archA.Round(ctx)
	archB.Round(ctx)

	_, _, _ = archB.Store.EvictOneCopy(ctx, "o1", "codex:unmirrored")
	origin.online, archA.online = false, false
	if _, err := archB.Forget(ctx, "origin", "codex:secret"); err != nil {
		t.Fatal(err)
	}
	archA.online = true

	resFlat, err := archB.Search(ctx, SearchQuery{Terms: []string{"topsecret"}, Limit: 20})
	if err != nil {
		t.Fatal(err)
	}
	var flatKeys []string
	for _, h := range resFlat.Hits {
		flatKeys = append(flatKeys, h.Key)
	}
	if slices.Contains(flatKeys, "codex:secret") || !slices.Contains(flatKeys, "codex:keep") || !slices.Contains(flatKeys, "codex:unmirrored") {
		t.Fatalf("flat search via sibling = %v", flatKeys)
	}

	resGrp, err := archB.Search(ctx, SearchQuery{Terms: []string{"topsecret"}, BySession: true, Limit: 20})
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range resGrp.Sessions {
		if g.Key == "codex:secret" {
			t.Fatalf("purged session resurrected in grouped search: %+v", resGrp.Sessions)
		}
	}

	_, _, _ = archB.Store.EvictOneCopy(ctx, "o1", "codex:keep")
	resFallback, err := archB.Search(ctx, SearchQuery{Terms: []string{"topsecret"}, Limit: 20})
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range resFallback.Hits {
		if h.Key == "codex:secret" {
			t.Fatalf("purged session resurrected in !held fallback search: %+v", resFallback.Hits)
		}
	}
}
