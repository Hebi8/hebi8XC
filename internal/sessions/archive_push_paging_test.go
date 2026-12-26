package sessions

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/link"
)

func TestPushArchivePacingBatchCapBudgetAndFaultIsolation(t *testing.T) {
	origBatch, origPerRound, origBudget := maxPushBatch, maxPushPerRound, pushRoundBudget
	t.Cleanup(func() {
		maxPushBatch, maxPushPerRound, pushRoundBudget = origBatch, origPerRound, origBudget
	})
	maxPushBatch, maxPushPerRound, pushRoundBudget = 5, 3, 20*time.Second

	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	for i := 1; i <= 7; i++ {
		desk.src.putText("claude:s"+strconv.Itoa(i), "Session "+strconv.Itoa(i), int64(i*1000), "body "+strconv.Itoa(i))
	}

	// Round 1: pushes newest 3 (s7..s5), PushMore=true.
	desk.Round(ctx)
	if !desk.PushMore() {
		t.Fatal("round 1: PushMore = false, want true")
	}
	for i := 1; i <= 7; i++ {
		if ok := arch.hasCopy("d1", "claude:s"+strconv.Itoa(i)); ok != (i >= 5) {
			t.Fatalf("round 1: cached(s%d) = %v, want %v", i, ok, i >= 5)
		}
	}

	// Round 2: pushes next 3 (s4..s2), PushMore=true.
	desk.Round(ctx)
	if !desk.PushMore() {
		t.Fatal("round 2: PushMore = false, want true")
	}
	for i := 1; i <= 7; i++ {
		if ok := arch.hasCopy("d1", "claude:s"+strconv.Itoa(i)); ok != (i >= 2) {
			t.Fatalf("round 2: cached(s%d) = %v, want %v", i, ok, i >= 2)
		}
	}

	// Round 3: pushes remaining s1, PushMore=false.
	desk.Round(ctx)
	if desk.PushMore() || !arch.hasCopy("d1", "claude:s1") {
		t.Fatalf("round 3: PushMore=%v s1=%v", desk.PushMore(), arch.hasCopy("d1", "claude:s1"))
	}

	// Time budget defers second session with PushMore=true.
	desk.src.putText("claude:t1", "Timed 1", 9000, "t1")
	desk.src.putText("claude:t2", "Timed 2", 8000, "t2")
	advanced := false
	net.before = func(path string) {
		if path == "POST /v1/archive/push/messages" && !advanced {
			advanced = true
			net.now = net.now.Add(pushRoundBudget)
		}
	}
	desk.Round(ctx)
	net.before = nil
	if !desk.PushMore() || !arch.hasCopy("d1", "claude:t1") || arch.hasCopy("d1", "claude:t2") {
		t.Fatalf("budget stop: PushMore=%v t1=%v t2=%v", desk.PushMore(), arch.hasCopy("d1", "claude:t1"), arch.hasCopy("d1", "claude:t2"))
	}
	desk.Round(ctx)
	if desk.PushMore() || !arch.hasCopy("d1", "claude:t2") {
		t.Fatalf("continuation: PushMore=%v t2=%v", desk.PushMore(), arch.hasCopy("d1", "claude:t2"))
	}

	// Fault isolation + no busy-loop when 0 sessions succeed.
	desk.src.putText("claude:good", "Good", 11000, "good")
	desk.src.putText("claude:broken", "Broken", 12000, "broken")
	desk.Source = &failSetSource{Source: desk.src, fail: map[string]error{"claude:broken": errors.New("corrupted local session file")}}
	desk.Round(ctx)
	if !arch.hasCopy("d1", "claude:good") || arch.hasCopy("d1", "claude:broken") {
		t.Fatalf("fault isolation: good=%v broken=%v", arch.hasCopy("d1", "claude:good"), arch.hasCopy("d1", "claude:broken"))
	}
	desk.Round(ctx)
	if desk.PushMore() {
		t.Fatal("PushMore = true when 0 sessions succeeded")
	}
}

func TestPushArchiveMultiPageEpochRebuildNoLightSkip(t *testing.T) {
	net := newNetwork(t)
	desk, laptop, arch := net.machine("d1", "desk"), net.machine("l1", "laptop"), net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	desk.src.putText("claude:old", "E1 mirrored", 1000, "e1 old body")
	desk.src.putText("claude:e1only", "E1 live", 1500, "e1 live body")
	net.now = time.UnixMilli(90_000)
	desk.Round(ctx)
	net.now = time.UnixMilli(100_000)
	laptop.Round(ctx)
	laptop.setPeers(arch)

	// Desk rebuilds with epoch E2 spanning 2 feed pages.
	net.now = time.UnixMilli(200_000)
	caller, e2 := Peer{ID: "d1", Name: "desk", Protocol: 1}, "epoch-e2-rebuilt"
	if rep1, err := arch.AcceptPushSessions(ctx, caller, pushSessionsRequest{
		Epoch: e2, After: 0, More: true,
		Changes: []Change{{Rev: 1, Session: Session{Key: "claude:p1", Agent: "claude", Title: "E2 Page 1", UpdatedAt: 200_000, Messages: 1}}},
	}); err != nil || rep1.Reset || rep1.Cursor != 1 {
		t.Fatalf("E2 page 1 push = %+v, %v", rep1, err)
	}
	if feedMid, err := arch.Store.Feed(ctx, "d1"); err != nil || feedMid.Epoch != e2 || !feedMid.SyncedAt.IsZero() {
		t.Fatalf("mid-rebuild archive feed = %+v, %v", feedMid, err)
	}
	if err := laptop.PullArchive(ctx, arch.peer()); err != nil {
		t.Fatalf("mid-rebuild PullArchive: %v", err)
	}
	if _, _, _, ok, _ := laptop.Store.LookupAny(ctx, "d1", "claude:p1"); ok {
		t.Fatal("laptop should not observe incomplete E2 page 1 before done=true")
	}

	if rep2, err := arch.AcceptPushSessions(ctx, caller, pushSessionsRequest{
		Epoch: e2, After: 1, More: false,
		Changes: []Change{{Rev: 2, Session: Session{Key: "claude:p2", Agent: "claude", Title: "E2 Page 2", UpdatedAt: 200_500, Messages: 1}}},
	}); err != nil || rep2.Reset || rep2.Cursor != 2 {
		t.Fatalf("E2 page 2 push = %+v, %v", rep2, err)
	}
	if feedDone, err := arch.Store.Feed(ctx, "d1"); err != nil || feedDone.SyncedAt.IsZero() {
		t.Fatalf("completed E2 archive feed = %+v, %v", feedDone, err)
	}
	if err := laptop.PullArchive(ctx, arch.peer()); err != nil {
		t.Fatalf("post-rebuild PullArchive: %v", err)
	}
	for _, wantKey := range []string{"claude:p1", "claude:p2"} {
		if m, ok, err := laptop.Store.lookupMeta(ctx, "d1", wantKey); err != nil || !ok || m.Epoch != e2 || m.Gone {
			t.Fatalf("laptop missing %s after E2 rebuild: meta=%+v ok=%v err=%v", wantKey, m, ok, err)
		}
	}
	if m, ok, err := laptop.Store.lookupMeta(ctx, "d1", "claude:old"); err != nil || !ok || !m.Gone {
		t.Fatalf("laptop lost E1 gone session claude:old: meta=%+v ok=%v err=%v", m, ok, err)
	}
}

func TestPushArchiveKeysetPaginationAvoidsHeadStarvation(t *testing.T) {
	origBatch, origPerRound, origBatches := maxPushBatch, maxPushPerRound, maxPushBatchesPerRound
	t.Cleanup(func() {
		maxPushBatch, maxPushPerRound, maxPushBatchesPerRound = origBatch, origPerRound, origBatches
	})
	maxPushBatch, maxPushPerRound, maxPushBatchesPerRound = 3, 2, 2

	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	broken := make(map[string]error)
	for i := 1; i <= 10; i++ {
		key := "claude:s" + strconv.Itoa(i)
		desk.src.putText(key, "Session "+strconv.Itoa(i), int64(i*1000), "body "+strconv.Itoa(i))
		if i >= 4 {
			broken[key] = errors.New("corrupt local session")
		}
	}
	desk.Source = &failSetSource{Source: desk.src, fail: broken}

	desk.Round(ctx)
	if !desk.PushMore() {
		t.Fatal("round 1: PushMore = false, want true")
	}

	net.now = net.now.Add(2 * Interval)
	desk.Round(ctx)
	if !desk.PushMore() || !arch.hasCopy("d1", "claude:s3") || !arch.hasCopy("d1", "claude:s2") || arch.hasCopy("d1", "claude:s1") {
		t.Fatalf("round 2: PushMore=%v s3=%v s2=%v s1=%v", desk.PushMore(), arch.hasCopy("d1", "claude:s3"), arch.hasCopy("d1", "claude:s2"), arch.hasCopy("d1", "claude:s1"))
	}

	net.now = net.now.Add(500 * time.Millisecond)
	desk.Round(ctx)
	if desk.PushMore() || !arch.hasCopy("d1", "claude:s1") {
		t.Fatalf("round 3: PushMore=%v s1=%v", desk.PushMore(), arch.hasCopy("d1", "claude:s1"))
	}

	delete(broken, "claude:s10")
	net.now = net.now.Add(500 * time.Millisecond)
	desk.Round(ctx)
	if !arch.hasCopy("d1", "claude:s10") {
		t.Fatal("round after tail wrap did not reset cursor to head to retry healed s10")
	}

	rounds := 0
	for desk.PushMore() && rounds < 5 {
		net.now = net.now.Add(500 * time.Millisecond)
		desk.Round(ctx)
		rounds++
	}
	if desk.PushMore() {
		t.Fatalf("all-broken tail walk did not terminate after %d continuation rounds", rounds)
	}
}

func TestPushArchiveSingleLargeChangeOver2MiB(t *testing.T) {
	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	longSeg := strings.Repeat(`a\"`, 1000)
	files := make([]string, 500)
	for i := range files {
		files[i] = "/home/alice/proj/" + strconv.Itoa(i) + "/" + longSeg
	}
	desk.src.putText("codex:bigchange", "Huge file list", 2000, "big change body")
	sBig := desk.src.sessions["codex:bigchange"]
	sBig.Files, sBig.Structure = files, 2
	desk.src.sessions["codex:bigchange"] = sBig
	desk.SyncLocal(ctx)

	desk.src.putText("claude:afterbig", "After big", 3000, "after big body")
	desk.SyncLocal(ctx)
	pg1, err := desk.LocalChanges(ctx, 0, MaxPage)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(pushSessionsRequest{Epoch: pg1.Epoch, After: 0, Changes: pg1.Changes, More: pg1.More})
	if err != nil || len(raw) <= 2<<20 || len(raw) > link.MaxPushMessage {
		t.Fatalf("fixture single-Change push size = %d (err=%v), want in (2 MiB, %d]", len(raw), err, link.MaxPushMessage)
	}

	desk.Round(ctx)
	for _, key := range []string{"codex:bigchange", "claude:afterbig"} {
		if _, _, ok, err := arch.Store.Lookup(ctx, "d1", key); err != nil || !ok || !arch.hasCopy("d1", key) {
			t.Fatalf("archive missing %s after >2 MiB push: ok=%v err=%v", key, ok, err)
		}
	}
}

func TestPushArchiveSameEpochCursorRegressionNoLoop(t *testing.T) {
	net := newNetwork(t)
	desk, laptop, arch := net.machine("d1", "desk"), net.machine("l1", "laptop"), net.machine("a1", "archive")
	setOneWayArchive(net, arch)
	laptop.setPeers(arch)

	// Step 1: backup desk's sessions.db at rev 1.
	desk.src.putText("claude:s1", "S1 backup", 1000, "s1 backup body")
	s1BackupSess := desk.src.sessions["claude:s1"]
	s1BackupMsgs := slices.Clone(desk.src.messages["claude:s1"])
	desk.Round(ctx)
	origEpoch, err := desk.Store.Epoch()
	if err != nil {
		t.Fatal(err)
	}
	desk.Store.Close()
	backupDB, err := os.ReadFile(filepath.Join(desk.dir, "sessions.db"))
	if err != nil {
		t.Fatal(err)
	}
	desk.open("d1", "desk")
	desk.setPeers(arch)

	// Step 2: advance desk to rev 4 (s2 mirrored, s3 unmirrored, s1 edited).
	desk.src.putText("claude:s2", "S2 mirrored", 2000, "s2 mirrored body")
	desk.src.putText("claude:s3", "S3 unmirrored", 3000, "s3 unmirrored body")
	desk.src.addText("claude:s1", "s1 pre-restore edit")
	desk.Source = &failSetSource{Source: desk.src, fail: map[string]error{"claude:s3": errors.New("unmirrored")}}
	desk.Round(ctx)
	laptop.Round(ctx)
	if feedBefore, err := arch.Store.Feed(ctx, "d1"); err != nil || feedBefore.Epoch != origEpoch || feedBefore.Cursor != 4 {
		t.Fatalf("archive feed before restore = %+v, %v", feedBefore, err)
	}

	// Step 3: restore older sessions.db backup (same meta[epoch], cursor regression 1 < 4).
	net.now = net.now.Add(time.Minute)
	desk.Store.Close()
	for _, suf := range []string{"", "-wal", "-shm"} {
		_ = os.Remove(filepath.Join(desk.dir, "sessions.db"+suf))
	}
	if err := os.WriteFile(filepath.Join(desk.dir, "sessions.db"), backupDB, 0o600); err != nil {
		t.Fatal(err)
	}
	desk.src.remove("claude:s2")
	desk.src.remove("claude:s3")
	desk.src.sessions["claude:s1"] = s1BackupSess
	desk.src.messages["claude:s1"] = s1BackupMsgs
	desk.open("d1", "desk")
	desk.setPeers(arch)

	desk.Round(ctx)
	if desk.PushMore() {
		t.Fatal("PushMore = true after backup-restore feed_epoch rotation")
	}
	if ep, err := desk.Store.Epoch(); err != nil || ep != origEpoch {
		t.Fatalf("meta[epoch] changed: got %q, want %q (%v)", ep, origEpoch, err)
	}
	newFeedEpoch, err := desk.Store.FeedEpoch()
	if err != nil || newFeedEpoch == "" || newFeedEpoch == origEpoch {
		t.Fatalf("meta[feed_epoch] did not rotate: %q (%v)", newFeedEpoch, err)
	}
	if feedAfter, err := arch.Store.Feed(ctx, "d1"); err != nil || feedAfter.Epoch != newFeedEpoch || feedAfter.Cursor != 1 || feedAfter.SyncedAt.IsZero() {
		t.Fatalf("archive feed after rotation = %+v, %v", feedAfter, err)
	}
	if m, ok, err := arch.Store.lookupMeta(ctx, "d1", "claude:s2"); err != nil || !ok || !m.Gone || m.Epoch != origEpoch {
		t.Fatalf("mirrored s2 after rotation = %+v ok=%v err=%v", m, ok, err)
	}
	if _, _, _, ok, _ := arch.Store.LookupAny(ctx, "d1", "claude:s3"); ok {
		t.Fatal("unmirrored s3 survived backup-restore rotation")
	}

	// Step 4: edit s1 at reused rev=2 under newFeedEpoch; archive and laptop both adopt it.
	net.now = net.now.Add(time.Minute)
	s1Edited := desk.src.sessions["claude:s1"]
	s1Edited.Title, s1Edited.UpdatedAt = "S1 post-restore new title", 5000
	desk.src.sessions["claude:s1"] = s1Edited
	desk.src.addText("claude:s1", "s1 post-restore distinct text")
	desk.Round(ctx)
	laptop.Round(ctx)

	if pg, err := arch.ArchiveMessages(ctx, "d1", "claude:s1", 0, 10); err != nil || len(pg.Messages) != 2 || pg.Messages[1].Text != "s1 post-restore distinct text" {
		t.Fatalf("archive did not update s1 at reused rev=2: %+v, %v", pg, err)
	}
	if m, ok, err := laptop.Store.lookupMeta(ctx, "d1", "claude:s1"); err != nil || !ok || m.Epoch != newFeedEpoch || m.Session.Title != "S1 post-restore new title" {
		t.Fatalf("laptop did not adopt post-restore s1 edit: meta=%+v ok=%v err=%v", m, ok, err)
	}
	if texts, r, err := laptop.readAll("desk", "claude:s1", 10); err != nil || r.From != "archive" || !slices.Equal(texts, []string{"s1 backup body", "s1 post-restore distinct text"}) {
		t.Fatalf("laptop read post-restore s1: texts=%v from=%q err=%v", texts, r.From, err)
	}
	if m, ok, err := laptop.Store.lookupMeta(ctx, "d1", "claude:s2"); err != nil || !ok || !m.Gone {
		t.Fatalf("laptop lost gone s2 after rotation: meta=%+v ok=%v err=%v", m, ok, err)
	}

	net.resetRequests()
	desk.Round(ctx)
	if desk.PushMore() {
		t.Fatal("PushMore = true on idle round after rotation")
	}
	for _, r := range net.snapshotRequests() {
		if strings.HasPrefix(r, "POST /v1/archive/push/") {
			t.Fatalf("idle round after rotation sent POST: %v", net.requests)
		}
	}

	// AlreadyFresh + unpaginated archive with AlreadyFresh/higher-rev candidates does not spin.
	caller := Peer{ID: "d1", Name: "desk", Protocol: 1}
	if afRep, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
		Key: "claude:s1", Page: 0, Epoch: newFeedEpoch, Rev: 2, Format: 1,
		Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "s1 backup body"}},
	}); err != nil || !afRep.Done || !afRep.AlreadyFresh {
		t.Fatalf("AcceptPushMessages stale rev = %+v, %v", afRep, err)
	}
	desk.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if strings.HasPrefix(path, "/v1/archive/push/state") {
			raw, _ := json.Marshal(pushStateReply{
				Epoch: newFeedEpoch, Cursor: 2, Synced: true, Paged: false, MoreCandidates: true,
				Candidates: []pushCandidate{{Key: "claude:s1", Rev: 2}, {Key: "claude:s1", Rev: 99}},
			})
			return json.Unmarshal(raw, out)
		}
		return desk.fetch(ctx, p, path, out)
	}
	net.resetRequests()
	desk.Round(ctx)
	msgPosts := 0
	for _, r := range net.snapshotRequests() {
		if r == "POST /v1/archive/push/messages" {
			msgPosts++
		}
	}
	if desk.PushMore() || msgPosts != 1 {
		t.Fatalf("unpaginated AlreadyFresh check: PushMore=%v msgPosts=%d, want false/1", desk.PushMore(), msgPosts)
	}
}

func TestPushArchiveDraftSweepTwoPhaseSafety(t *testing.T) {
	origCap := maxPushDrafts
	t.Cleanup(func() { maxPushDrafts = origCap })
	maxPushDrafts = 2

	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	for i, key := range []string{"claude:busy", "claude:idle", "claude:third", "claude:retry"} {
		desk.src.putText(key, "Sess "+key, int64((i+1)*1000), "p0", "p1")
		desk.SyncLocal(ctx)
	}
	feedEpoch, _ := desk.Store.FeedEpoch()
	caller, lvl := Peer{ID: "d1", Name: "desk", Protocol: 1}, 2
	pg, _ := desk.LocalChanges(ctx, 0, MaxPage)
	if _, err := arch.AcceptPushSessions(ctx, caller, pushSessionsRequest{Epoch: feedEpoch, After: 0, Changes: pg.Changes}); err != nil {
		t.Fatal(err)
	}

	countStaged := func(key string, gen int64) int64 {
		return arch.queryInt(`SELECT COALESCE(SUM(msg_count), 0) FROM message_chunks WHERE node='d1' AND key=? AND gen=?`, key, gen)
	}
	stage := func(key string, rev int64, text string) pushMessagesReply {
		t.Helper()
		r, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
			Key: key, Page: 0, Epoch: feedEpoch, Rev: rev, Format: 1, StructureLevel: &lvl,
			Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: text}}, More: true,
		})
		if err != nil || r.Done {
			t.Fatalf("stage %s = %+v, %v", key, r, err)
		}
		return r
	}

	// Subtest A: busy reader lock prevents premature draft drop; sweep cleans up once unlocked.
	rBusy := stage("claude:busy", 1, "busy p0")
	net.now = net.now.Add(pushDraftTTL + time.Minute)
	downgrade, unlockRead := arch.lockCopyForRead("d1", "claude:busy")
	downgrade()
	arch.sweepExpiredPushDrafts(ctx)
	arch.mu.Lock()
	_, stillTracked := arch.pushDrafts[[2]string{"d1", "claude:busy"}]
	arch.mu.Unlock()
	if !stillTracked || countStaged("claude:busy", rBusy.Gen) != 1 {
		unlockRead()
		t.Fatalf("sweep dropped busy draft while reader held lock: tracked=%v staged=%d", stillTracked, countStaged("claude:busy", rBusy.Gen))
	}
	unlockRead()

	arch.sweepExpiredPushDrafts(ctx)
	arch.mu.Lock()
	_, stillTracked = arch.pushDrafts[[2]string{"d1", "claude:busy"}]
	arch.mu.Unlock()
	if stillTracked || countStaged("claude:busy", rBusy.Gen) != 0 {
		t.Fatalf("expired draft not cleaned up after unlock: tracked=%v staged=%d", stillTracked, countStaged("claude:busy", rBusy.Gen))
	}

	// Subtest B: cap eviction skips locked oldest draft (claude:busy) and evicts idle draft (claude:idle).
	rBusy2 := stage("claude:busy", 1, "busy cap p0")
	net.now = net.now.Add(time.Second)
	rIdle := stage("claude:idle", 2, "idle cap p0")
	net.now = net.now.Add(time.Second)
	dg, ul := arch.lockCopyForRead("d1", "claude:busy")
	dg()
	stage("claude:third", 3, "third cap p0")
	ul()
	if countStaged("claude:busy", rBusy2.Gen) != 1 || countStaged("claude:idle", rIdle.Gen) != 0 {
		t.Fatalf("cap eviction wrong target: busy=%d idle=%d", countStaged("claude:busy", rBusy2.Gen), countStaged("claude:idle", rIdle.Gen))
	}

	// Subtest C: concurrent sweep vs page=0 retry reusing gen=1 never wipes fresh staged rows.
	maxPushDrafts = 256
	rRetry0 := stage("claude:retry", 4, "stale retry p0")
	net.now = net.now.Add(pushDraftTTL + time.Minute)

	var wg sync.WaitGroup
	stopSweep := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopSweep:
				return
			default:
				arch.sweepExpiredPushDrafts(ctx)
			}
		}
	}()
	for attempt := range 5 {
		more := attempt < 4
		rNew0, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
			Key: "claude:retry", Page: 0, Epoch: feedEpoch, Rev: 4, Format: 1, StructureLevel: &lvl,
			Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "fresh p0 #" + strconv.Itoa(attempt)}}, More: true,
		})
		if err != nil || rNew0.Done || rNew0.Gen != rRetry0.Gen {
			close(stopSweep)
			wg.Wait()
			t.Fatalf("attempt %d page 0 = %+v (want gen=%d), %v", attempt, rNew0, rRetry0.Gen, err)
		}
		if rNew1, err := arch.AcceptPushMessages(ctx, caller, pushMessagesRequest{
			Key: "claude:retry", Page: 1, Gen: rNew0.Gen, Epoch: feedEpoch, Rev: 4, Format: 1, StructureLevel: &lvl,
			Messages: []Message{{ID: 2, Seq: 2, Role: "assistant", Kind: "text", Text: "fresh p1 #" + strconv.Itoa(attempt)}}, More: more,
		}); err != nil || rNew1.Done != !more {
			close(stopSweep)
			wg.Wait()
			t.Fatalf("attempt %d page 1 = %+v, %v", attempt, rNew1, err)
		}
	}
	close(stopSweep)
	wg.Wait()
	if gotRetry, err := arch.ArchiveMessages(ctx, "d1", "claude:retry", 0, 10); err != nil || len(gotRetry.Messages) != 2 || gotRetry.Messages[1].Text != "fresh p1 #4" {
		t.Fatalf("committed retry copy = %+v, %v", gotRetry, err)
	}
}

func TestPushStateBoundedScanAndEmptySessionSkip(t *testing.T) {
	origScan, origBatch := pushStateScanBatch, maxPushBatch
	t.Cleanup(func() { pushStateScanBatch, maxPushBatch = origScan, origBatch })
	pushStateScanBatch, maxPushBatch = 4, 3

	net := newNetwork(t)
	desk, arch := net.machine("d1", "desk"), net.machine("a1", "archive")
	setOneWayArchive(net, arch)

	// 1. Empty 0-message session cached once, then skipped even after restart until messages arrive.
	desk.src.put("codex:empty", "Empty session", 50000)
	desk.Round(ctx)
	if !arch.hasCopy("d1", "codex:empty") {
		t.Fatal("empty session should still be initially cached")
	}
	arch.probed = nil
	deskCaller := Peer{ID: "d1", Name: "desk", Online: true, Protocol: 1}
	if st, err := arch.PushState(ctx, deskCaller, nil); err != nil || len(st.Candidates) != 0 {
		t.Fatalf("PushState after restart re-listed empty session: %+v (%v)", st.Candidates, err)
	}
	if mc, err := arch.Store.MirrorCandidates(ctx, "d1"); err != nil || len(mc) != 0 {
		t.Fatalf("MirrorCandidates re-listed empty session: %+v (%v)", mc, err)
	}

	desk.src.addText("codex:empty", "first real message")
	desk.Round(ctx)
	if got, err := arch.ArchiveMessages(ctx, "d1", "codex:empty", 0, 10); err != nil || len(got.Messages) != 1 || got.Messages[0].Text != "first real message" {
		t.Fatalf("empty session update did not sync: %+v (%v)", got, err)
	}

	// 2. Bounded scan walks past 10 probed text-only rows to page new05..new01 cleanly.
	for i := 1; i <= 10; i++ {
		pad := strconv.Itoa(i)
		if i < 10 {
			pad = "0" + pad
		}
		desk.src.put("codex:probed"+pad, "Probed "+strconv.Itoa(i), int64(20000+i*100), "plain text")
	}
	desk.Round(ctx)
	for i := 1; i <= 5; i++ {
		desk.src.put("codex:new0"+strconv.Itoa(i), "New "+strconv.Itoa(i), int64(10000+i*100), "new body")
	}
	desk.SyncLocal(ctx)
	feedEpoch, _ := desk.Store.FeedEpoch()
	archFeed, err := arch.Store.Feed(ctx, "d1")
	if err != nil {
		t.Fatal(err)
	}
	changes, err := desk.Store.Changes(ctx, "d1", archFeed.Cursor, MaxPage)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := arch.AcceptPushSessions(ctx, deskCaller, pushSessionsRequest{
		Epoch: feedEpoch, After: archFeed.Cursor, Changes: changes, More: false,
	}); err != nil {
		t.Fatal(err)
	}

	stPage1, err := arch.PushState(ctx, deskCaller, nil)
	if err != nil || len(stPage1.Candidates) != 3 || !stPage1.MoreCandidates || stPage1.Next == nil ||
		stPage1.Candidates[0].Key != "codex:new05" || stPage1.Candidates[2].Key != "codex:new03" {
		t.Fatalf("page 1 bounded PushState = %+v (%v)", stPage1, err)
	}
	stPage2, err := arch.PushState(ctx, deskCaller, stPage1.Next)
	if err != nil || len(stPage2.Candidates) != 2 || stPage2.MoreCandidates || stPage2.Next != nil ||
		stPage2.Candidates[0].Key != "codex:new02" || stPage2.Candidates[1].Key != "codex:new01" {
		t.Fatalf("page 2 bounded PushState = %+v (%v)", stPage2, err)
	}
}

func TestPushArchiveHeadOfLineSkipAndConsecutiveAbort(t *testing.T) {
	setup := func(t *testing.T, n int) (*network, *machine, *machine, Peer) {
		t.Helper()
		net := newNetwork(t)
		desk, arch := net.machine("d1", "desk"), net.machine("a1", "archive")
		setOneWayArchive(net, arch)
		for i := 1; i <= n; i++ {
			key := "claude:s" + strconv.Itoa(i)
			desk.src.putText(key, key, int64(i*1000), key+" body")
		}
		return net, desk, arch, arch.peer()
	}
	onMsgPost := func(desk *machine, fn func(key string) error) {
		orig := desk.Post
		desk.Post = func(c context.Context, p Peer, path string, in, out any) error {
			if req, ok := in.(pushMessagesRequest); ok && path == "/v1/archive/push/messages" {
				if err := fn(req.Key); err != nil {
					return err
				}
			}
			return orig(c, p, path, in, out)
		}
	}

	t.Run("isolated timeout skips failing head past budget, avoids spin, and heals", func(t *testing.T) {
		net, desk, arch, archPeer := setup(t, 2)
		logs := &logCollector{}
		desk.Log = slog.New(logs)
		failHead := true
		onMsgPost(desk, func(key string) error {
			if failHead && key == "claude:s2" {
				net.now = net.now.Add(pushRoundBudget + 15*time.Second)
				return context.DeadlineExceeded
			}
			return nil
		})
		desk.Round(ctx)
		_, s2Rev, _, _ := desk.Store.Lookup(ctx, "d1", "claude:s2")
		if !arch.hasCopy("d1", "claude:s1") || arch.hasCopy("d1", "claude:s2") || arch.isProbed(pushProvider("d1"), "d1", "claude:s2", s2Rev) || len(logs.warns()) == 0 {
			t.Fatalf("round 1 skip failed: s1=%v s2=%v warns=%d", arch.hasCopy("d1", "claude:s1"), arch.hasCopy("d1", "claude:s2"), len(logs.warns()))
		}
		if more, err := desk.PushArchive(ctx, archPeer); more || !errors.Is(err, context.DeadlineExceeded) || desk.getPushCursor("a1") != nil {
			t.Fatalf("only-failing PushArchive = (%v, %v), cur=%+v", more, err, desk.getPushCursor("a1"))
		}
		desk.Round(ctx)
		if desk.PushMore() {
			t.Fatal("PushMore = true when only failing session remains")
		}
		failHead = false
		desk.Round(ctx)
		if !arch.hasCopy("d1", "claude:s2") || desk.PushMore() {
			t.Fatalf("healed s2=%v PushMore=%v", arch.hasCopy("d1", "claude:s2"), desk.PushMore())
		}
	})

	t.Run("two consecutive transport failures abort immediately", func(t *testing.T) {
		net, desk, arch, _ := setup(t, 3)
		var attempted []string
		onMsgPost(desk, func(key string) error {
			attempted = append(attempted, key)
			switch key {
			case "claude:s3":
				net.now = net.now.Add(pushRoundBudget + 10*time.Second)
				return io.EOF
			case "claude:s2":
				return io.ErrUnexpectedEOF
			}
			return nil
		})
		desk.Round(ctx)
		if !slices.Equal(attempted, []string{"claude:s3", "claude:s2"}) || arch.hasCopy("d1", "claude:s1") || desk.PushMore() || desk.getPushCursor("a1") != nil {
			t.Fatalf("consecutive abort: attempted=%v s1=%v more=%v", attempted, arch.hasCopy("d1", "claude:s1"), desk.PushMore())
		}
	})

	t.Run("parent cancel and auth or identity errors abort on first failure", func(t *testing.T) {
		for _, errCase := range []error{link.ErrRejected, &link.UntrustedError{}, link.ErrWrongPeer, &link.StatusError{Status: http.StatusForbidden, Message: "forbidden"}, context.Canceled} {
			_, desk, _, archPeer := setup(t, 2)
			desk.SyncLocal(ctx)
			runCtx, cancel := context.WithCancel(ctx)
			var attempted []string
			onMsgPost(desk, func(key string) error {
				attempted = append(attempted, key)
				if errors.Is(errCase, context.Canceled) {
					cancel()
				}
				return errCase
			})
			more, err := desk.PushArchive(runCtx, archPeer)
			cancel()
			if more || err == nil || !slices.Equal(attempted, []string{"claude:s2"}) {
				t.Fatalf("%v: (%v, %v) attempted=%v", errCase, more, err, attempted)
			}
		}
	})

	t.Run("overrun saves cursor, wraps cleanly, and handles unpaginated fallback", func(t *testing.T) {
		net, desk, arch, archPeer := setup(t, 3)
		onMsgPost(desk, func(key string) error {
			if key == "claude:s3" {
				net.now = net.now.Add(pushRoundBudget + 5*time.Second)
				return io.EOF
			}
			return nil
		})
		desk.Round(ctx)
		if !arch.hasCopy("d1", "claude:s2") || arch.hasCopy("d1", "claude:s1") || !desk.PushMore() || desk.getPushCursor("a1") == nil || desk.getPushCursor("a1").Key != "claude:s2" {
			t.Fatalf("round 1: s2=%v s1=%v more=%v cur=%+v", arch.hasCopy("d1", "claude:s2"), arch.hasCopy("d1", "claude:s1"), desk.PushMore(), desk.getPushCursor("a1"))
		}
		desk.Round(ctx)
		if !arch.hasCopy("d1", "claude:s1") || desk.PushMore() || desk.getPushCursor("a1") != nil {
			t.Fatalf("round 2: s1=%v more=%v cur=%+v", arch.hasCopy("d1", "claude:s1"), desk.PushMore(), desk.getPushCursor("a1"))
		}
		desk.Round(ctx)
		if desk.PushMore() {
			t.Fatal("round 3: PushMore = true when only failing s3 remains")
		}
		origFetch := desk.Fetch
		desk.Fetch = func(c context.Context, p Peer, path string, out any) error {
			if err := origFetch(c, p, path, out); err != nil {
				return err
			}
			if st, ok := out.(*pushStateReply); ok && strings.HasPrefix(path, "/v1/archive/push/state") {
				st.Paged, st.MoreCandidates, st.Next = false, true, nil
			}
			return nil
		}
		if more, err := desk.PushArchive(ctx, archPeer); more || !errors.Is(err, io.EOF) {
			t.Fatalf("unpaginated PushArchive = (%v, %v), want (false, EOF)", more, err)
		}
	})
}
