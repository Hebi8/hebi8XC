package sessions

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/link"
)

// Neither sibling backfill nor legacy unflagged 4 KiB push may mark a 4 KiB copy as fidelity=1;
// modern 64 KiB push upgrades the same rev cleanly.
func TestLowFidelityCopiesNeverFalselyMarkedArchiveFidelity(t *testing.T) {
	net := newNetwork(t)
	origin, archA, archB := net.machine("o1", "origin"), net.archive("a1", "archive-a"), net.archive("a2", "archive-b")

	bigOut := "START-" + strings.Repeat("Z", 16<<10) + "-END"
	origin.src.putStructured("codex:big", "Large Tool", 1000, "ran tool")
	m := &origin.src.messages["codex:big"][0]
	m.Kind = "call"
	m.Calls = []Call{{Call: "c1", Tool: "bash", Input: "cat big", Output: bigOut, Files: []File{{Path: "/home/alice/big.txt", Op: "read"}}}}
	origin.SyncLocal(ctx)
	ep, _ := origin.Store.FeedEpoch()

	caller := Peer{ID: "o1", Name: "origin", Protocol: 1}
	pgChanges, _ := origin.LocalChanges(ctx, 0, MaxPage)
	if _, err := archA.AcceptPushSessions(ctx, caller, pushSessionsRequest{Epoch: ep, After: 0, Changes: pgChanges.Changes}); err != nil {
		t.Fatal(err)
	}
	wirePg, err := origin.LocalMessages(ctx, "codex:big", 0, MaxPage)
	if err != nil {
		t.Fatal(err)
	}
	pushLegacy := func(key string, pg messagesPage) {
		t.Helper()
		if _, err := archA.AcceptPushMessages(ctx, caller, pushMessagesRequest{
			Key: key, Page: 0, Epoch: ep, Rev: pg.Rev, Format: pg.Format, StructureLevel: pg.StructureLevel,
			ArchiveFidelity: false, Messages: pg.Messages,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Legacy 4 KiB push stores fidelity=0 and serves ArchiveFidelity=false.
	pushLegacy("codex:big", wirePg)
	if cpA, ok, err := archA.Store.Cached(ctx, "o1", "codex:big"); err != nil || !ok || cpA.Fidelity != copyFidelityWire {
		t.Fatalf("legacy 4K push fidelity=%d, want 0", cpA.Fidelity)
	}
	if archMsgPg, err := archA.ArchiveMessages(ctx, "o1", "codex:big", 0, MaxPage); err != nil || archMsgPg.ArchiveFidelity {
		t.Fatalf("ArchiveMessages fidelity=0 copy = archive_fidelity:%v err:%v", archMsgPg.ArchiveFidelity, err)
	}

	// 2. Sibling backfill from 4K archive preserves fidelity=0.
	origin.online = false
	archB.Round(ctx)
	if cpB, ok, err := archB.Store.Cached(ctx, "o1", "codex:big"); err != nil || !ok || cpB.Fidelity != copyFidelityWire {
		t.Fatalf("sibling backfill fidelity=%d, want 0", cpB.Fidelity)
	}

	// 3. Mixed-fidelity multi-page fetchCopy (page 0 true, page 1 false) stores fidelity=0.
	origin.online = true
	origFetch := archA.Fetch
	pageCalls := 0
	archA.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if p.ID == "o1" && strings.HasPrefix(path, "/v1/sessions/messages") {
			pageCalls++
			pg := out.(*messagesPage)
			if pageCalls == 1 {
				*pg = messagesPage{Epoch: ep, Rev: wirePg.Rev, Format: 1, StructureLevel: ptrLevel(2), ArchiveFidelity: true, More: true,
					Messages: []Message{{ID: 1, Seq: 1, Role: "user", Kind: "text", Text: "p1", Structure: 2}}}
			} else {
				*pg = messagesPage{Epoch: ep, Rev: wirePg.Rev, Format: 1, StructureLevel: ptrLevel(2), ArchiveFidelity: false, More: false,
					Messages: []Message{{ID: 2, Seq: 2, Role: "assistant", Kind: "text", Text: "p2", Structure: 2}}}
			}
			return nil
		}
		return origFetch(ctx, p, path, out)
	}
	_, _, _ = archA.Store.EvictOneCopy(ctx, "o1", "codex:big")
	if _, err := archA.fetchCopy(ctx, origin.peer(), "codex:big"); err != nil {
		t.Fatal(err)
	}
	archA.Fetch = origFetch
	if cpMixed, ok, _ := archA.Store.Cached(ctx, "o1", "codex:big"); !ok || cpMixed.Fidelity != copyFidelityWire {
		t.Fatalf("mixed-fidelity fetchCopy fidelity=%d, want 0", cpMixed.Fidelity)
	}

	// Modern PushArchive upgrades same-rev 4K push to fidelity=1 with full 16 KiB output.
	_, _, _ = archA.Store.EvictOneCopy(ctx, "o1", "codex:big")
	pushLegacy("codex:big", wirePg)
	if _, err := origin.PushArchive(ctx, archA.peer()); err != nil {
		t.Fatal(err)
	}
	if cpUp, ok, _ := archA.Store.Cached(ctx, "o1", "codex:big"); !ok || cpUp.Fidelity != copyFidelityArchive {
		t.Fatalf("modern PushArchive failed to upgrade to fidelity=1: %+v", cpUp)
	}
	if rUp, err := archA.Read(ctx, "origin", "codex:big", 0, 10); err != nil || len(rUp.Messages) != 1 || rUp.Messages[0].Calls[0].Output != bigOut {
		t.Fatalf("upgraded 64K output missing payload: err=%v", err)
	}

	// 4. Legacy push without archive_fidelity whose calls are not truncated gets fidelity=1.
	origin.src.putStructured("codex:small", "Small Tool", 2000, "small call")
	origin.src.messages["codex:small"][0].Kind = "call"
	origin.src.messages["codex:small"][0].Calls = []Call{{Call: "c1", Tool: "bash", Input: "ls", Output: "tiny"}}
	origin.SyncLocal(ctx)
	pgChanges2, _ := origin.LocalChanges(ctx, 1, MaxPage)
	if _, err := archA.AcceptPushSessions(ctx, caller, pushSessionsRequest{Epoch: ep, After: 1, Changes: pgChanges2.Changes}); err != nil {
		t.Fatal(err)
	}
	smallWire, _ := origin.LocalMessages(ctx, "codex:small", 0, MaxPage)
	pushLegacy("codex:small", smallWire)
	if cpSmall, ok, _ := archA.Store.Cached(ctx, "o1", "codex:small"); !ok || cpSmall.Fidelity != copyFidelityArchive {
		t.Fatalf("untruncated legacy push got fidelity=%d, want 1", cpSmall.Fidelity)
	}
}

// At the same (epoch, rev), completeness always beats fidelity across backfill and push.
func TestCompletenessWinsOverFidelityAtSameRev(t *testing.T) {
	limits(t, 16<<10, maxCopyPages)

	net := newNetwork(t)
	origin, archA, archB := net.machine("o1", "origin"), net.archive("a1", "archive-a"), net.archive("a2", "archive-b")

	out12K := strings.Repeat("Q", 12<<10)
	origin.src.putStructured("codex:cap", "Capped Session", 1000, "msg1", "msg2")
	for i := range origin.src.messages["codex:cap"] {
		m := &origin.src.messages["codex:cap"][i]
		m.Kind = "call"
		m.Calls = []Call{{Call: "c" + strconv.Itoa(i+1), Tool: "bash", Output: out12K}}
	}
	origin.SyncLocal(ctx)
	ep, _ := origin.Store.FeedEpoch()

	archB.online = false
	archA.Round(ctx)
	if cpA, ok, err := archA.Store.Cached(ctx, "o1", "codex:cap"); err != nil || !ok || cpA.Complete || cpA.MsgCount != 1 || cpA.Fidelity != copyFidelityArchive {
		t.Fatalf("archA truncated 64K copy = %+v ok=%v err=%v", cpA, ok, err)
	}

	archA.online, archB.online = false, true
	origFetchB := archB.Fetch
	archB.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if p.ID == "o1" && strings.HasPrefix(path, "/v1/sessions/messages") {
			path = strings.ReplaceAll(path, "&archive=1", "")
		}
		return origFetchB(ctx, p, path, out)
	}
	archB.Round(ctx)
	archB.Fetch = origFetchB
	if cpB, ok, err := archB.Store.Cached(ctx, "o1", "codex:cap"); err != nil || !ok || !cpB.Complete || cpB.MsgCount != 2 || cpB.Fidelity != copyFidelityWire {
		t.Fatalf("archB complete 4K copy = %+v ok=%v err=%v", cpB, ok, err)
	}

	origin.online, archA.online = false, true
	archB.Round(ctx)
	if cpBAfter, _, _ := archB.Store.Cached(ctx, "o1", "codex:cap"); !cpBAfter.Complete || cpBAfter.MsgCount != 2 || cpBAfter.LastID != 2 {
		t.Fatalf("archB complete 2-msg copy downgraded by incomplete sibling: %+v", cpBAfter)
	}

	archPg, _ := origin.LocalArchiveMessages(ctx, "codex:cap", 0, MaxPage)
	rep, err := archB.AcceptPushMessages(ctx, Peer{ID: "o1", Name: "origin", Protocol: 1}, pushMessagesRequest{
		Key: "codex:cap", Page: 0, Epoch: ep, Rev: archPg.Rev,
		Format: archPg.Format, StructureLevel: archPg.StructureLevel,
		ArchiveFidelity: true, Messages: archPg.Messages,
	})
	if err != nil || !rep.AlreadyFresh {
		t.Fatalf("AcceptPushMessages incomplete downgrade = %+v err=%v, want AlreadyFresh", rep, err)
	}
	if cpBAfterPush, _, _ := archB.Store.Cached(ctx, "o1", "codex:cap"); !cpBAfterPush.Complete || cpBAfterPush.MsgCount != 2 || cpBAfterPush.LastID != 2 {
		t.Fatalf("AcceptPushMessages overwrote complete 2-msg copy: %+v", cpBAfterPush)
	}
}

// mergeDegradedMessage retains longer full text on truncated prefixes while adopting genuine edits.
func TestMergeDegradedMessageTextPreservation(t *testing.T) {
	full := strings.Repeat("x", 32<<10) + "SUFFIX-BEYOND-32K"
	oldMsg := Message{
		ID: 1, Role: "assistant", Time: 1000, Kind: "call", Structure: 2,
		Text: full, Thinking: "plan",
		Calls: []Call{{Call: "c1", Tool: "read", Output: "ok"}},
	}

	merged, eff, preserved := mergeDegradedMessage(oldMsg, Message{ID: 1, Role: "assistant", Time: 1000, Text: full[:32<<10]}, 2, 0)
	if !preserved || eff != 2 || merged.Text != full || len(merged.Calls) != 1 {
		t.Fatalf("prefix degradation = preserved:%v eff:%d textLen:%d calls:%d", preserved, eff, len(merged.Text), len(merged.Calls))
	}

	merged2, _, preserved2 := mergeDegradedMessage(oldMsg, Message{ID: 1, Role: "assistant", Time: 1000, Text: "completely edited text"}, 2, 0)
	if !preserved2 || merged2.Text != "completely edited text" || len(merged2.Calls) != 1 {
		t.Fatalf("non-prefix edit = preserved:%v text:%q calls:%d", preserved2, merged2.Text, len(merged2.Calls))
	}

	merged3, _, _ := mergeDegradedMessage(oldMsg, Message{ID: 1, Role: "assistant", Time: 1000, Text: "short", Truncated: true}, 2, 0)
	if merged3.Text != full || merged3.Truncated {
		t.Fatalf("truncated incoming overwrote untruncated archived text: len=%d trunc=%v", len(merged3.Text), merged3.Truncated)
	}
}

// Degraded reconcile merge uses bounded probe backoff (for both mirror and push) so same-rev recovery upgrades tail messages.
func TestSameRevRecoveryAfterDegradedReconcileBackoff(t *testing.T) {
	for _, mode := range []string{"mirror", "push"} {
		t.Run(mode, func(t *testing.T) {
			net := newNetwork(t)
			origin := net.machine("o1", "origin")
			var arch *machine
			if mode == "push" {
				arch = net.machine("a1", "archive-a")
				setOneWayArchive(net, arch)
			} else {
				arch = net.archive("a1", "archive-a")
			}
			syncRound := func() {
				if mode == "push" {
					origin.Round(ctx)
				} else {
					origin.SyncLocal(ctx)
					arch.Round(ctx)
				}
			}

			const key = "codex:rec"
			origin.src.putStructured(key, "Recoverable", 1000, "m1")
			m1 := &origin.src.messages[key][0]
			m1.Kind, m1.Time, m1.Thinking = "call", 1000, "first thought"
			m1.Calls = []Call{{Call: "c1", Tool: "read", Output: "ok", Files: []File{{Path: "/home/alice/a.go", Op: "read"}}}}
			savedM1 := *m1
			syncRound()

			// Rev 2: append m2 while transiently degraded to level 0.
			origin.src.messages[key] = []Message{
				{ID: savedM1.ID, Seq: 1, Role: "assistant", Time: savedM1.Time, Text: "m1"},
				{ID: savedM1.ID + 1, Seq: 2, Role: "assistant", Time: 2000, Text: "m2"},
			}
			s := origin.src.sessions[key]
			s.UpdatedAt, s.Messages, s.Stamp, s.Structure = 2000, 2, "rev2", 0
			origin.src.sessions[key] = s
			syncRound()

			if cpDeg, ok, _ := arch.Store.Cached(ctx, "o1", key); !ok || cpDeg.Rev != 2 || cpDeg.StructureLevel == nil || *cpDeg.StructureLevel != 0 {
				t.Fatalf("after degraded rev=2 merge = %+v, want rev=2 level=0", cpDeg)
			}

			if mode == "mirror" {
				// Within backoff (+30s): no probe spam; at +65s: retries once and extends backoff.
				net.now = net.now.Add(30 * time.Second)
				net.resetRequests()
				arch.Round(ctx)
				for _, req := range net.snapshotRequests() {
					if strings.HasPrefix(req, "/v1/sessions/messages") {
						t.Fatalf("unexpected probe during degraded backoff window: %s", req)
					}
				}
				net.now = net.now.Add(35 * time.Second)
				arch.Round(ctx)
			}

			// Recover full level-2 structure at the SAME rev=2 (no rev bump).
			origin.src.messages[key] = []Message{
				savedM1,
				{
					ID: savedM1.ID + 1, Seq: 2, Role: "assistant", Time: 2000, Kind: "call", Structure: 2,
					Text: "m2", Thinking: "tail thought",
					Calls: []Call{{Call: "c2", Tool: "edit", Output: "done", Files: []File{{Path: "/home/alice/b.go", Op: "change"}}}},
				},
			}
			s.Structure = 2
			origin.src.sessions[key] = s
			if _, err := origin.Store.db.Exec(`UPDATE sessions SET structure = 2 WHERE node = 'o1' AND key = ?`, key); err != nil {
				t.Fatal(err)
			}

			wait := Interval + time.Second
			if mode == "mirror" {
				wait = 2*Interval + time.Second
			}
			net.now = net.now.Add(wait)
			syncRound()
			if cpRec, ok, _ := arch.Store.Cached(ctx, "o1", key); !ok || cpRec.Rev != 2 || cpRec.Format != 1 || cpRec.StructureLevel == nil || *cpRec.StructureLevel != 2 {
				t.Fatalf("same-rev recovery failed after backoff expired: %+v", cpRec)
			}
			if r, err := arch.Read(ctx, "origin", key, 0, 10); err != nil || len(r.Messages) != 2 || r.Messages[1].Thinking != "tail thought" || len(r.Messages[1].Calls) != 1 {
				t.Fatalf("recovered tail message missing thinking/calls: %+v err=%v", r.Messages, err)
			}
		})
	}
}

// Rejected degraded replacement falls back to an online sibling archive, or reports cache+stale.
func TestDegradedRejectionReportsCacheStaleAndFallsBackToSibling(t *testing.T) {
	net := newNetwork(t)
	origin, archA, archB := net.machine("o1", "origin"), net.archive("a1", "archive-a"), net.archive("a2", "archive-b")

	origin.src.putStructured("codex:rej", "Reject Case", 1000, "v1")
	m1 := &origin.src.messages["codex:rej"][0]
	m1.Kind, m1.Time = "call", 1000
	m1.Calls = []Call{{Call: "c1", Tool: "read", Output: "ok"}}
	savedM1 := *m1
	origin.SyncLocal(ctx)
	archA.Round(ctx)
	archB.Round(ctx)

	// Rev 2: healthy rev=2 mirrored ONLY on archA.
	origin.src.putStructured("codex:rej", "Reject Case", 2000, "v1", "v2 healthy")
	origin.src.messages["codex:rej"][0] = savedM1
	origin.src.messages["codex:rej"][1] = Message{ID: 2, Seq: 2, Role: "assistant", Time: 2000, Kind: "text", Structure: 2, Text: "v2 healthy"}
	origin.SyncLocal(ctx)
	archA.Round(ctx)

	// Origin degrades with conflicting ID=1 (Role="user", Time=9999); archB pulls feed rev=2 only.
	origin.src.messages["codex:rej"] = []Message{
		{ID: 1, Seq: 1, Role: "user", Time: 9999, Text: "corrupted renumbered"},
		{ID: 2, Seq: 2, Role: "assistant", Time: 2000, Text: "v2 degraded"},
	}
	s := origin.src.sessions["codex:rej"]
	s.Structure = 0
	origin.src.sessions["codex:rej"] = s
	if err := archB.Pull(ctx, origin.peer()); err != nil {
		t.Fatal(err)
	}

	archA.online = false
	rCache, err := archB.Read(ctx, "origin", "codex:rej", 0, 10)
	if err != nil || rCache.From != "cache" || !rCache.Stale || rCache.CopyRev != 1 || len(rCache.Messages) != 1 {
		t.Fatalf("rejected degraded Read without sibling = from:%q stale:%v copyRev:%d len:%d err:%v",
			rCache.From, rCache.Stale, rCache.CopyRev, len(rCache.Messages), err)
	}

	archA.online = true
	rSib, err := archB.Read(ctx, "origin", "codex:rej", 0, 10)
	if err != nil || rSib.From != "archive" || rSib.Stale || rSib.CopyRev != 2 || len(rSib.Messages) != 2 || rSib.Messages[1].Text != "v2 healthy" {
		t.Fatalf("rejected degraded Read with healthy sibling = from:%q stale:%v copyRev:%d len:%d err:%v",
			rSib.From, rSib.Stale, rSib.CopyRev, len(rSib.Messages), err)
	}
}

// maybeReconcileDegradedCopy enforces maxCopyBytes on merged generations and marks complete=false on overflow.
func TestReconcileEnforcesMaxCopyBytes(t *testing.T) {
	limits(t, 20_000, maxCopyPages)

	net := newNetwork(t)
	origin, arch := net.machine("o1", "origin"), net.archive("a1", "archive-a")

	origin.src.putStructured("codex:fit", "Bounded Reconcile", 1000, "short")
	m1 := &origin.src.messages["codex:fit"][0]
	m1.Kind, m1.Time = "call", 1000
	m1.Calls = []Call{{Call: "c1", Tool: "bash", Output: strings.Repeat("S", 14_000)}}
	m1ID := m1.ID
	origin.SyncLocal(ctx)
	arch.Round(ctx)

	origin.src.messages["codex:fit"] = []Message{
		{ID: m1ID, Seq: 1, Role: "assistant", Time: 1000, Text: "short"},
		{ID: m1ID + 1, Seq: 2, Role: "assistant", Time: 2000, Text: strings.Repeat("T", 10_000)},
	}
	s := origin.src.sessions["codex:fit"]
	s.UpdatedAt, s.Messages, s.Stamp, s.Structure = 2000, 2, "rev2", 0
	origin.src.sessions["codex:fit"] = s
	origin.SyncLocal(ctx)
	arch.Round(ctx)

	cp, ok, err := arch.Store.Cached(ctx, "o1", "codex:fit")
	if err != nil || !ok || cp.Complete || cp.MsgCount != 1 {
		t.Fatalf("reconciled overflow copy = %+v ok=%v err=%v", cp, ok, err)
	}
	if rawBytes, err := arch.Store.copyRawBytes(ctx, "o1", "codex:fit", cp.gen); err != nil || rawBytes > int64(maxCopyBytes) {
		t.Fatalf("reconciled copy exceeded maxCopyBytes: rawBytes=%d > %d (%v)", rawBytes, maxCopyBytes, err)
	}
	if r, err := arch.Read(ctx, "origin", "codex:fit", 0, 10); err != nil || len(r.Messages) != 1 || len(r.Messages[0].Calls) != 1 {
		t.Fatalf("msg 1 structure not preserved under maxCopyBytes cut: %+v err=%v", r.Messages, err)
	}
}

// An unreachable sibling archive is skipped for the rest of the round, while per-session 404 misses keep backfilling.
func TestUnreachableSiblingSkippedOncePerRound(t *testing.T) {
	net := newNetwork(t)
	origin, archA, archB := net.machine("o1", "origin"), net.archive("a1", "archive-a"), net.archive("a2", "archive-b")

	for i := range 5 {
		key := "codex:cand" + strconv.Itoa(i)
		origin.src.putText(key, "Cand "+strconv.Itoa(i), int64(1000+i*100), "body "+strconv.Itoa(i))
	}
	origin.SyncLocal(ctx)
	archB.Round(ctx)
	if err := archA.Pull(ctx, origin.peer()); err != nil {
		t.Fatal(err)
	}
	origin.online = false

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
		t.Fatalf("Round made %d /v1/archive/messages calls after PullArchive failed, want 0", msgCalls)
	}

	msgCalls = 0
	archA.mirror(ctx)
	if msgCalls != 1 {
		t.Fatalf("mirror made %d /v1/archive/messages calls across 5 candidates, want 1", msgCalls)
	}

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

// HTTP 5xx on the newest backfill candidate backs off only that key without starving older sessions.
func TestSiblingHTTP500OnHeadKeyDoesNotStarveLaterBackfill(t *testing.T) {
	net := newNetwork(t)
	origin, archA, archB := net.machine("o1", "origin"), net.archive("a1", "archive-a"), net.archive("a2", "archive-b")

	origin.src.putText("codex:older", "Older Healthy", 1000, "healthy older body")
	origin.src.putText("codex:head", "Failing Head", 2000, "failing head body")
	origin.SyncLocal(ctx)
	archB.Round(ctx)
	if err := archA.Pull(ctx, origin.peer()); err != nil {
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

	archA.Round(ctx)
	if headCalls != 1 || archA.hasCopy("o1", "codex:head") {
		t.Fatalf("round 1 headCalls=%d headCached=%v", headCalls, archA.hasCopy("o1", "codex:head"))
	}
	if cpOlder, ok, _ := archA.Store.Cached(ctx, "o1", "codex:older"); !ok || !cpOlder.Complete {
		t.Fatalf("HTTP 500 on head key starved older key: cp=%+v ok=%v", cpOlder, ok)
	}
	archA.Round(ctx)
	if headCalls != 1 {
		t.Fatalf("headCalls on immediate next round = %d, want 1", headCalls)
	}
}

// Symmetric mirror promotes matching fidelity=0 copies in place via if_prefix_hash, skips zero-call
// sessions, and throttles fidelity-only upgrades per round without starving new sessions.
func TestZeroTransferFidelityPromotionAndMirrorThrottle(t *testing.T) {
	oldCap := maxMirrorFidelityUpgradesPerRound
	maxMirrorFidelityUpgradesPerRound = 2
	t.Cleanup(func() { maxMirrorFidelityUpgradesPerRound = oldCap })

	net := newNetwork(t)
	origin, arch := net.machine("o1", "origin"), net.archive("a1", "archive-a")

	oneCall, zeroCalls := int64(1), int64(0)
	putCall := func(key, title string, updated int64, output string) {
		origin.src.putStructured(key, title, updated, "tool")
		m := &origin.src.messages[key][0]
		m.Kind = "call"
		m.Calls = []Call{{Call: "c1", Tool: "bash", Output: output}}
		s := origin.src.sessions[key]
		s.ToolCalls = &oneCall
		origin.src.sessions[key] = s
	}

	bigOut := "BIG-" + strings.Repeat("B", 16<<10) + "-END"
	putCall("codex:same64k", "Same 64K", 10_000, strings.Repeat("A", 2<<10))
	putCall("codex:diff64k", "Diff 64K", 9_000, bigOut)
	for i := range 3 {
		k := "codex:nocall" + strconv.Itoa(i)
		origin.src.putStructured(k, "No Call "+strconv.Itoa(i), int64(8000-i*100), "plain chat")
		s := origin.src.sessions[k]
		s.ToolCalls = &zeroCalls
		origin.src.sessions[k] = s
		putCall("codex:extra"+strconv.Itoa(i), "Extra "+strconv.Itoa(i), int64(7000-i*100), "small")
	}
	origin.SyncLocal(ctx)

	// Initial legacy 4 KiB mirror so all 8 sessions start at fidelity=0.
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

	origin.src.putStructured("codex:urgent", "Brand New", 1000, "brand new text")
	origin.SyncLocal(ctx)

	net.resetRequests()
	arch.Round(ctx)
	reqs1 := net.snapshotRequests()

	if cpUrgent, ok, _ := arch.Store.Cached(ctx, "o1", "codex:urgent"); !ok || !cpUrgent.Complete {
		t.Fatalf("urgent new session starved by fidelity upgrades: %+v ok=%v", cpUrgent, ok)
	}
	cpSameAfter, _, _ := arch.Store.Cached(ctx, "o1", "codex:same64k")
	if cpSameAfter.Fidelity != copyFidelityArchive || cpSameAfter.gen != cpSameBefore.gen {
		t.Fatalf("same64k not promoted in-place: before=%+v after=%+v", cpSameBefore, cpSameAfter)
	}
	if cpDiff, _, _ := arch.Store.Cached(ctx, "o1", "codex:diff64k"); cpDiff.Fidelity != copyFidelityArchive {
		t.Fatalf("diff64k not upgraded to fidelity=1: %+v", cpDiff)
	}
	if rDiff, _ := arch.Read(ctx, "origin", "codex:diff64k", 0, 10); len(rDiff.Messages) != 1 || rDiff.Messages[0].Calls[0].Output != bigOut {
		t.Fatalf("diff64k missing full 16 KiB output")
	}
	sameReqs := 0
	for _, req := range reqs1 {
		if strings.Contains(req, "nocall") || strings.Contains(req, "extra") {
			t.Fatalf("unexpected probe in Round 1: %s", req)
		}
		if strings.Contains(req, "same64k") {
			sameReqs++
		}
	}
	if sameReqs != 1 {
		t.Fatalf("same64k sent %d requests, want 1", sameReqs)
	}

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
		t.Fatalf("HTTP if_prefix_hash answer = %+v", httpPg)
	}
}
