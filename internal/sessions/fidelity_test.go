package sessions

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestArchiveFidelityQueryParamAndWireCompatibility(t *testing.T) {
	net := newNetwork(t)
	origin := net.machine("o1", "origin")

	bigOut := strings.Repeat("A", 16<<10) + "ARCHIVE_20K_MARKER"
	origin.src.put("codex:big", "Big Call Output", 2000, "hello")
	s := origin.src.sessions["codex:big"]
	s.Structure = 2
	origin.src.sessions["codex:big"] = s
	m := &origin.src.messages["codex:big"][0]
	m.Role = "assistant"
	m.Kind = "text"
	m.Structure = 2
	m.Calls = []Call{{Call: "c1", Tool: "Bash", Input: "run", Output: bigOut}}
	origin.SyncLocal(ctx)

	mux := http.NewServeMux()
	origin.PeerRoutes(mux)

	// Default (no archive param) and archive=0: 4 KiB clamp, archive_fidelity omitted.
	for _, path := range []string{
		"/v1/sessions/messages?key=codex:big&after=0&limit=10",
		"/v1/sessions/messages?key=codex:big&after=0&limit=10&archive=0",
	} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusOK {
			t.Fatalf("%s status=%d body=%s", path, w.Code, w.Body.String())
		}
		if strings.Contains(w.Body.String(), "archive_fidelity") {
			t.Fatalf("%s leaked archive_fidelity field in default wire response: %s", path, w.Body.String())
		}
		var pg messagesPage
		if err := json.Unmarshal(w.Body.Bytes(), &pg); err != nil {
			t.Fatal(err)
		}
		if pg.ArchiveFidelity || len(pg.Messages) != 1 || len(pg.Messages[0].Calls) != 1 {
			t.Fatalf("%s decoded = %+v", path, pg)
		}
		if got := len(pg.Messages[0].Calls[0].Output); got != peerCallBytes || !pg.Messages[0].Calls[0].Truncated {
			t.Fatalf("%s output len=%d truncated=%v, want %d truncated=true", path, got, pg.Messages[0].Calls[0].Truncated, peerCallBytes)
		}
	}

	// archive=1: 64 KiB clamp, archive_fidelity=true, full 16+ KiB output preserved.
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/sessions/messages?key=codex:big&after=0&limit=10&archive=1", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("archive=1 status=%d body=%s", w.Code, w.Body.String())
	}
	var pg messagesPage
	if err := json.Unmarshal(w.Body.Bytes(), &pg); err != nil {
		t.Fatal(err)
	}
	if !pg.ArchiveFidelity || len(pg.Messages) != 1 || pg.Messages[0].Calls[0].Output != bigOut || pg.Messages[0].Calls[0].Truncated {
		t.Fatalf("archive=1 page = fidelity:%v truncated:%v outLen:%d",
			pg.ArchiveFidelity, pg.Messages[0].Calls[0].Truncated, len(pg.Messages[0].Calls[0].Output))
	}
}

func TestSymmetricPushAndMirrorYieldIdenticalHashNoPingPong(t *testing.T) {
	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	arch := net.machine("a1", "archive-a")
	arch.Archive, arch.Self.Archive = true, true

	bigOut := strings.Repeat("Z", 18<<10) + "MIRROR_64K_TAIL"
	origin.src.put("codex:sym", "Symmetric", 1000, "msg 1")
	s := origin.src.sessions["codex:sym"]
	s.Structure = 2
	origin.src.sessions["codex:sym"] = s
	m := &origin.src.messages["codex:sym"][0]
	m.Role = "assistant"
	m.Kind = "text"
	m.Structure = 2
	m.Calls = []Call{{Call: "c1", Tool: "Bash", Input: "cmd", Output: bigOut}}
	origin.SyncLocal(ctx)

	// 1. Archive mirrors origin directly via ?archive=1 (64 KiB).
	arch.Round(ctx)
	cpMirror, ok, err := arch.Store.Cached(ctx, "o1", "codex:sym")
	if err != nil || !ok || cpMirror.Fidelity != copyFidelityArchive || cpMirror.PrefixHash == "" {
		t.Fatalf("mirrored copy = %+v ok=%v err=%v, want fidelity=1", cpMirror, ok, err)
	}
	pgCheck, err := arch.ArchiveMessages(ctx, "o1", "codex:sym", 0, 10)
	if err != nil || len(pgCheck.Messages) != 1 || pgCheck.Messages[0].Calls[0].Output != bigOut || !pgCheck.ArchiveFidelity {
		t.Fatalf("mirrored 64K content lost: %+v err=%v", pgCheck, err)
	}

	// 2. Origin runs PushArchive: must see identical fidelity=1, rev fresh -> 0 push POSTs (no ping-pong!).
	net.requests = nil
	origin.Round(ctx)
	for _, req := range net.requests {
		if strings.HasPrefix(req, "POST /v1/archive/push/") {
			t.Fatalf("origin pushed redundantly after ?archive=1 mirror: %v", net.requests)
		}
	}

	// 3. Append msg 2 on origin and push: must take append-delta path (proving mirror H_64K == push H_64K!).
	var wireReqs []pushMessagesRequest
	origPost := origin.Post
	origin.Post = func(ctx context.Context, p Peer, path string, in, out any) error {
		if path == "/v1/archive/push/messages" {
			if req, ok := in.(pushMessagesRequest); ok {
				wireReqs = append(wireReqs, req)
			}
		}
		return origPost(ctx, p, path, in, out)
	}
	origin.src.add("codex:sym", "msg 2")
	m2 := &origin.src.messages["codex:sym"][1]
	m2.Role = "assistant"
	m2.Kind = "text"
	m2.Structure = 2
	net.now = net.now.Add(30 * time.Second)
	origin.Round(ctx)

	if len(wireReqs) != 1 || wireReqs[0].AppendBaseGen != cpMirror.gen || wireReqs[0].AppendBaseHash != cpMirror.PrefixHash || len(wireReqs[0].Messages) != 1 {
		t.Fatalf("append-delta after ?archive=1 mirror failed to match prefix_hash: %+v", wireReqs)
	}
	cpAfterPush, _, _ := arch.Store.Cached(ctx, "o1", "codex:sym")
	if cpAfterPush.gen != cpMirror.gen || cpAfterPush.MsgCount != 2 || cpAfterPush.Fidelity != copyFidelityArchive {
		t.Fatalf("after append-delta push Cached = %+v, want same gen=%d count=2 fidelity=1", cpAfterPush, cpMirror.gen)
	}

	// 4. Mirror yield: add msg 3 on origin without running origin.Round; arch.Round within 2*Interval
	// pulls feed metadata but mirrorOne yields (0 /v1/sessions/messages fetches!).
	origin.src.add("codex:sym", "msg 3")
	m3 := &origin.src.messages["codex:sym"][2]
	m3.Role = "assistant"
	m3.Kind = "text"
	m3.Structure = 2
	origin.SyncLocal(ctx)
	net.now = net.now.Add(Interval) // 1m < 2*Interval since last push
	net.requests = nil
	arch.Round(ctx)
	for _, req := range net.requests {
		if strings.HasPrefix(req, "/v1/sessions/messages") {
			t.Fatalf("mirrorOne did not yield to recently active push peer: %v", net.requests)
		}
	}
	cpYielded, _, _ := arch.Store.Cached(ctx, "o1", "codex:sym")
	if cpYielded.MsgCount != 2 {
		t.Fatalf("expected copy to stay at 2 msgs while mirror yielded, got %d", cpYielded.MsgCount)
	}

	// 5. Once window >= 2*Interval elapses without push, mirrorOne seamlessly takes over via ?archive=1!
	net.now = net.now.Add(Interval) // total 2m == 2*Interval since last push
	net.requests = nil
	arch.Round(ctx)
	cpTakeover, _, _ := arch.Store.Cached(ctx, "o1", "codex:sym")
	if cpTakeover.MsgCount != 3 || cpTakeover.Fidelity != copyFidelityArchive {
		t.Fatalf("mirrorOne did not take over after push yield window expired: %+v", cpTakeover)
	}

	// 6. Origin resumes pushing msg 4: append-delta matches takeover's prefix_hash cleanly!
	wireReqs = nil
	origin.src.add("codex:sym", "msg 4")
	m4 := &origin.src.messages["codex:sym"][3]
	m4.Role = "assistant"
	m4.Kind = "text"
	m4.Structure = 2
	origin.Round(ctx)
	if len(wireReqs) != 1 || wireReqs[0].AppendBaseGen != cpTakeover.gen || wireReqs[0].AppendBaseHash != cpTakeover.PrefixHash || len(wireReqs[0].Messages) != 1 {
		t.Fatalf("push after mirrorOne takeover did not match prefix_hash: %+v", wireReqs)
	}
}

func TestFidelityUpgradeFromLegacyPeerAndMonotonicGuard(t *testing.T) {
	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	arch := net.machine("a1", "archive-a")
	arch.Archive, arch.Self.Archive = true, true

	bigOut := strings.Repeat("Q", 16<<10) + "UPGRADED_64K_SENTINEL"
	origin.src.put("codex:leg", "Legacy Origin", 1000, "msg 1")
	s := origin.src.sessions["codex:leg"]
	s.Structure = 2
	origin.src.sessions["codex:leg"] = s
	m := &origin.src.messages["codex:leg"][0]
	m.Role = "assistant"
	m.Kind = "text"
	m.Structure = 2
	m.Calls = []Call{{Call: "c1", Tool: "Bash", Input: "cmd", Output: bigOut}}
	origin.SyncLocal(ctx)

	// Simulate an un-upgraded Protocol 1 origin that ignores ?archive=1 and clamps at 4 KiB.
	legacyMode := true
	arch.Fetch = func(ctx context.Context, p Peer, path string, out any) error {
		if legacyMode && p.ID == "o1" && strings.HasPrefix(path, "/v1/sessions/messages") {
			path = strings.ReplaceAll(path, "&archive=1", "")
		}
		return arch.fetch(ctx, p, path, out)
	}

	// Round 1: archive mirrors legacy origin -> stored with fidelity=0 and 4 KiB output.
	arch.Round(ctx)
	cpLegacy, ok, err := arch.Store.Cached(ctx, "o1", "codex:leg")
	if err != nil || !ok || cpLegacy.Fidelity != copyFidelityWire {
		t.Fatalf("legacy mirror Cached = %+v ok=%v err=%v, want fidelity=0", cpLegacy, ok, err)
	}
	pgLeg, _ := arch.ArchiveMessages(ctx, "o1", "codex:leg", 0, 10)
	if len(pgLeg.Messages[0].Calls[0].Output) != peerCallBytes {
		t.Fatalf("legacy mirror output len = %d, want %d", len(pgLeg.Messages[0].Calls[0].Output), peerCallBytes)
	}

	// Round 2 (still legacy): probed -> zero message fetches!
	net.requests = nil
	arch.Round(ctx)
	for _, req := range net.requests {
		if strings.HasPrefix(req, "/v1/sessions/messages") {
			t.Fatalf("legacy fidelity=0 copy re-fetched in idle round: %v", net.requests)
		}
	}

	// Origin upgrades and pushes via PushArchive at the SAME rev -> upgrades fidelity 0 -> 1 with 64K output!
	legacyMode = false
	origin.Round(ctx)
	cpUp, ok, err := arch.Store.Cached(ctx, "o1", "codex:leg")
	if err != nil || !ok || cpUp.Fidelity != copyFidelityArchive {
		t.Fatalf("upgraded copy after PushArchive = %+v ok=%v err=%v, want fidelity=1", cpUp, ok, err)
	}
	pgUp, _ := arch.ArchiveMessages(ctx, "o1", "codex:leg", 0, 10)
	if pgUp.Messages[0].Calls[0].Output != bigOut {
		t.Fatalf("upgraded output mismatch: len=%d", len(pgUp.Messages[0].Calls[0].Output))
	}

	// Monotonic guard 1: direct useCopy with fidelity=0 at same (epoch, rev) MUST be refused!
	gen, err := arch.Store.NewCopy(ctx, "o1", "codex:leg")
	if err != nil {
		t.Fatal(err)
	}
	lvl := 2
	if err := arch.Store.useCopy(ctx, "o1", "codex:leg", cpUp.Epoch, gen, cpUp.Rev, true, 1, &lvl, copyFidelityWire, "fake", false); !errors.Is(err, errFidelityDowngrade) {
		t.Fatalf("useCopy fidelity 1->0 downgrade err = %v, want errFidelityDowngrade", err)
	}
	_ = arch.Store.DropCopy(ctx, "o1", "codex:leg", gen)

	// Monotonic guard 2: fetchCopy against a legacy 4K peer at same (epoch, rev) MUST NOT downgrade fidelity=1!
	legacyMode = true
	if _, err := arch.fetchCopy(ctx, Peer{ID: "o1", Name: "origin", Online: true, Addr: "o1", Protocol: 1}, "codex:leg"); !errors.Is(err, errFidelityDowngrade) {
		t.Fatalf("fetchCopy fidelity 1->0 downgrade err = %v, want errFidelityDowngrade", err)
	}
	cpKept, _, _ := arch.Store.Cached(ctx, "o1", "codex:leg")
	if cpKept.Fidelity != copyFidelityArchive || cpKept.gen != cpUp.gen {
		t.Fatalf("fidelity=1 copy was overwritten by 4K peer: %+v", cpKept)
	}
	legacyMode = false

	// Zero-chunk migration promotion: simulate a pre-upgrade 64K copy whose
	// migrated fidelity is 0 (re-establishing copy_structure and copy_epoch
	// since an ALTER TABLE migration does not fire UPDATE triggers).
	if _, err := arch.Store.db.Exec(`UPDATE content SET fidelity = 0 WHERE node = 'o1' AND key = 'codex:leg'`); err != nil {
		t.Fatal(err)
	}
	if _, err := arch.Store.db.Exec(`INSERT OR REPLACE INTO copy_structure(node, key, gen, rev, level) VALUES ('o1', 'codex:leg', ?, ?, 2)`, cpUp.gen, cpUp.Rev); err != nil {
		t.Fatal(err)
	}
	if _, err := arch.Store.db.Exec(`UPDATE session_state SET copy_epoch = ? WHERE node = 'o1' AND key = 'codex:leg'`, cpUp.Epoch); err != nil {
		t.Fatal(err)
	}
	var wireReqs []pushMessagesRequest
	origPost := origin.Post
	origin.Post = func(ctx context.Context, p Peer, path string, in, out any) error {
		if path == "/v1/archive/push/messages" {
			if req, ok := in.(pushMessagesRequest); ok {
				wireReqs = append(wireReqs, req)
			}
		}
		return origPost(ctx, p, path, in, out)
	}
	origin.Round(ctx)
	if len(wireReqs) != 1 || len(wireReqs[0].Messages) != 0 || wireReqs[0].AppendBaseGen != cpUp.gen {
		t.Fatalf("zero-chunk fidelity promotion sent unexpected push: count=%d msgs=%d baseGen=%d",
			len(wireReqs), len(wireReqs[0].Messages), wireReqs[0].AppendBaseGen)
	}
	cpPromo, _, _ := arch.Store.Cached(ctx, "o1", "codex:leg")
	if cpPromo.Fidelity != copyFidelityArchive || cpPromo.gen != cpUp.gen {
		t.Fatalf("zero-chunk fidelity promotion result = %+v, want fidelity=1 gen=%d", cpPromo, cpUp.gen)
	}

	// Mirror-path upgrade from fidelity=0 after restart (probed=nil) when peer supports ?archive=1.
	if _, err := arch.Store.db.Exec(`UPDATE content SET fidelity = 0 WHERE node = 'o1' AND key = 'codex:leg'`); err != nil {
		t.Fatal(err)
	}
	if _, err := arch.Store.db.Exec(`INSERT OR REPLACE INTO copy_structure(node, key, gen, rev, level) VALUES ('o1', 'codex:leg', ?, ?, 2)`, cpUp.gen, cpUp.Rev); err != nil {
		t.Fatal(err)
	}
	if _, err := arch.Store.db.Exec(`UPDATE session_state SET copy_epoch = ? WHERE node = 'o1' AND key = 'codex:leg'`, cpUp.Epoch); err != nil {
		t.Fatal(err)
	}
	arch.probed = nil
	arch.lastPushSeen = nil
	arch.Round(ctx)
	cpMirrorUp, _, _ := arch.Store.Cached(ctx, "o1", "codex:leg")
	if cpMirrorUp.Fidelity != copyFidelityArchive {
		t.Fatalf("mirror ?archive=1 did not upgrade fidelity 0->1: %+v", cpMirrorUp)
	}
}

func TestArchiveAntiDegradationPreservesStructureAndRecovers(t *testing.T) {
	for _, mode := range []string{"push", "mirror"} {
		t.Run(mode, func(t *testing.T) {
			net := newNetwork(t)
			origin := net.machine("o1", "origin")
			arch := net.machine("a1", "archive-a")
			if mode == "push" {
				setOneWayArchive(net, arch)
			} else {
				arch.Archive, arch.Self.Archive = true, true
			}
			syncRound := func() {
				if mode == "push" {
					origin.Round(ctx)
				} else {
					origin.SyncLocal(ctx)
					arch.Round(ctx)
				}
			}

			// Initial structured session (Format=1, Level=2) with user + assistant (calls, files, thinking, usage, model).
			origin.src.put("codex:deg", "Degrade Test", 1000, "ask question", "answer with tool")
			sd := origin.src.sessions["codex:deg"]
			sd.Structure = 2
			sd.Files = []string{"/home/alice/app/main.go"}
			origin.src.sessions["codex:deg"] = sd
			origin.src.messages["codex:deg"][0].Role = "user"
			origin.src.messages["codex:deg"][0].Time = 1001
			origin.src.messages["codex:deg"][0].Kind = "text"
			origin.src.messages["codex:deg"][0].Structure = 2
			m2 := &origin.src.messages["codex:deg"][1]
			m2.Role = "assistant"
			m2.Time = 1002
			m2.Kind = "text"
			m2.Structure = 2
			m2.Thinking = "careful reasoning"
			m2.Model = "model-a"
			m2.Usage = &Usage{Input: 100, Output: 50, CacheRead: 10, CacheWrite: 5}
			m2.Calls = []Call{{
				Call:   "call-1",
				Tool:   "edit",
				Input:  "patch main.go",
				Output: "ok_archived_call_output",
				Files:  []File{{Path: "/home/alice/app/main.go", Op: "change"}},
			}}
			syncRound()

			cp1, ok, err := arch.Store.Cached(ctx, "o1", "codex:deg")
			if err != nil || !ok || cp1.Format != 1 || cp1.StructureLevel == nil || *cp1.StructureLevel != 2 {
				t.Fatalf("initial structured copy = %+v ok=%v err=%v", cp1, ok, err)
			}

			// --- Phase 1: Wake side table degrades to plain text (Format=0, Level=0) AND appends msg #3 ---
			sd = origin.src.sessions["codex:deg"]
			sd.Structure = 0
			sd.Files = nil
			origin.src.sessions["codex:deg"] = sd
			origin.src.messages["codex:deg"][0].Kind = ""
			origin.src.messages["codex:deg"][0].Structure = 0
			origin.src.messages["codex:deg"][1] = Message{
				ID: 2, Seq: 2, Role: "assistant", Time: 1002, Text: "answer with tool (updated text)",
			}
			origin.src.add("codex:deg", "tail plain message 3")
			origin.src.messages["codex:deg"][2].Role = "assistant"
			origin.src.messages["codex:deg"][2].Time = 1003
			syncRound()

			cp2, _, _ := arch.Store.Cached(ctx, "o1", "codex:deg")
			if cp2.Rev <= cp1.Rev || cp2.MsgCount != 3 || cp2.Format != 0 || cp2.StructureLevel == nil || *cp2.StructureLevel != 0 {
				t.Fatalf("degraded merge meta = %+v, want rev>%d count=3 format=0 level=0", cp2, cp1.Rev)
			}
			pg2, err := arch.ArchiveMessages(ctx, "o1", "codex:deg", 0, 10)
			if err != nil || len(pg2.Messages) != 3 {
				t.Fatalf("ArchiveMessages after degraded merge = %+v, %v", pg2, err)
			}
			got2 := pg2.Messages[1]
			if got2.Kind != "text" || got2.Thinking != "careful reasoning" || got2.Model != "model-a" ||
				got2.Usage == nil || got2.Usage.Input != 100 ||
				len(got2.Calls) != 1 || got2.Calls[0].Output != "ok_archived_call_output" ||
				len(got2.Calls[0].Files) != 1 || got2.Calls[0].Files[0].Path != "/home/alice/app/main.go" ||
				got2.Text != "answer with tool (updated text)" {
				t.Fatalf("aligned msg #2 lost structured fields or latest text: %+v", got2)
			}
			if pg2.Messages[2].Text != "tail plain message 3" || pg2.Messages[2].Kind != "" {
				t.Fatalf("tail msg #3 = %+v", pg2.Messages[2])
			}
			// Search on archive MUST still find msg #2's preserved call output & file!
			sr, err := arch.ArchiveSearch(ctx, "o1", SearchQuery{File: "main.go", Limit: 10}, false)
			if err != nil || len(sr.Hits) != 1 || sr.Hits[0].ID != 2 {
				t.Fatalf("file search after degradation = %+v, %v", sr, err)
			}

			// Idle round while still degraded at same rev: ZERO retry loop!
			net.requests = nil
			syncRound()
			for _, req := range net.requests {
				if req == "POST /v1/archive/push/messages" || strings.HasPrefix(req, "/v1/sessions/messages") {
					t.Fatalf("idle degraded round retried same rev: %v", net.requests)
				}
			}

			// --- Phase 2: Second consecutive degraded turn (appends msg #4 while still Format=0) ---
			origin.src.add("codex:deg", "tail plain message 4")
			origin.src.messages["codex:deg"][3].Role = "assistant"
			origin.src.messages["codex:deg"][3].Time = 1004
			syncRound()

			pg3, err := arch.ArchiveMessages(ctx, "o1", "codex:deg", 0, 10)
			if err != nil || len(pg3.Messages) != 4 || len(pg3.Messages[1].Calls) != 1 || pg3.Messages[1].Thinking != "careful reasoning" {
				t.Fatalf("second consecutive degraded turn lost preserved structure on msg #2: %+v, %v", pg3, err)
			}

			// --- Phase 3: Wake side table RECOVERS (Format=1, Level=2) -> #3 and #4 upgrade cleanly! ---
			sd = origin.src.sessions["codex:deg"]
			sd.Structure = 2
			sd.Stamp += ":recovered"
			origin.src.sessions["codex:deg"] = sd
			for i := range origin.src.messages["codex:deg"] {
				origin.src.messages["codex:deg"][i].Kind = "text"
				origin.src.messages["codex:deg"][i].Structure = 2
			}
			origin.src.messages["codex:deg"][1] = got2
			origin.src.messages["codex:deg"][1].Structure = 2
			origin.src.messages["codex:deg"][2].Calls = []Call{{
				Call: "call-3", Tool: "read", Input: "read go.mod", Output: "recovered_tail_output",
				Files: []File{{Path: "/home/alice/app/go.mod", Op: "read"}},
			}}
			syncRound()

			cpRec, _, _ := arch.Store.Cached(ctx, "o1", "codex:deg")
			if cpRec.Format != 1 || cpRec.StructureLevel == nil || *cpRec.StructureLevel != 2 || cpRec.MsgCount != 4 {
				t.Fatalf("recovered copy meta = %+v, want format=1 level=2 count=4", cpRec)
			}
			pgRec, _ := arch.ArchiveMessages(ctx, "o1", "codex:deg", 0, 10)
			if len(pgRec.Messages[2].Calls) != 1 || pgRec.Messages[2].Calls[0].Output != "recovered_tail_output" {
				t.Fatalf("recovered tail msg #3 missing calls: %+v", pgRec.Messages[2])
			}

			// --- Phase 4: Degraded incompatible renumbering (same ID, conflicting Role/Time) -> REJECTED + probed! ---
			sd = origin.src.sessions["codex:deg"]
			sd.Structure = 0
			sd.Stamp += ":renumbered"
			origin.src.sessions["codex:deg"] = sd
			origin.src.messages["codex:deg"] = []Message{
				{ID: 1, Seq: 1, Role: "assistant", Time: 9999, Text: "renumbered conflict"},
				{ID: 2, Seq: 2, Role: "user", Time: 9999, Text: "renumbered conflict 2"},
			}
			syncRound()

			cpRen, _, _ := arch.Store.Cached(ctx, "o1", "codex:deg")
			if cpRen.gen != cpRec.gen || cpRen.Rev != cpRec.Rev || cpRen.Format != 1 || cpRen.MsgCount != 4 {
				t.Fatalf("renumbered degraded copy overwrote structured copy: before=%+v after=%+v", cpRec, cpRen)
			}
			// Idle round at the same rejected rev: ZERO retries!
			net.requests = nil
			syncRound()
			for _, req := range net.requests {
				if req == "POST /v1/archive/push/messages" || strings.HasPrefix(req, "/v1/sessions/messages") {
					t.Fatalf("rejected renumbered degraded rev retried on idle round: %v", net.requests)
				}
			}

			// --- Phase 5: Degraded disjoint IDs (Wake re-inserted rowids while side table stale) -> REJECTED! ---
			sd = origin.src.sessions["codex:deg"]
			sd.Stamp += ":disjoint"
			origin.src.sessions["codex:deg"] = sd
			origin.src.messages["codex:deg"] = []Message{
				{ID: 101, Seq: 1, Role: "user", Time: 1001, Text: "ask question"},
				{ID: 102, Seq: 2, Role: "assistant", Time: 1002, Text: "answer without calls"},
			}
			syncRound()
			cpDis, _, _ := arch.Store.Cached(ctx, "o1", "codex:deg")
			if cpDis.gen != cpRec.gen || cpDis.Format != 1 {
				t.Fatalf("disjoint-ID degraded copy overwrote structured copy: %+v", cpDis)
			}

			// --- Phase 6: Degraded empty message set over non-empty structured copy -> REJECTED! ---
			sd = origin.src.sessions["codex:deg"]
			sd.Messages = 0
			sd.Stamp += ":emptydeg"
			origin.src.sessions["codex:deg"] = sd
			origin.src.messages["codex:deg"] = nil
			syncRound()
			cpEmp, _, _ := arch.Store.Cached(ctx, "o1", "codex:deg")
			if cpEmp.gen != cpRec.gen || cpEmp.MsgCount != 4 {
				t.Fatalf("empty degraded copy overwrote structured copy: %+v", cpEmp)
			}

			// --- Phase 7: Format-2 -> Format-1 rollback (loses Usage & Files) preserves Usage & Files! ---
			sd = origin.src.sessions["codex:deg"]
			sd.Structure = 1
			sd.Messages = 4
			sd.Stamp += ":fmt1"
			origin.src.sessions["codex:deg"] = sd
			origin.src.messages["codex:deg"] = []Message{
				{ID: 1, Seq: 1, Role: "user", Time: 1001, Text: "ask question", Kind: "text", Structure: 1},
				{
					ID: 2, Seq: 2, Role: "assistant", Time: 1002, Text: "answer with tool (updated text)",
					Kind: "text", Thinking: "careful reasoning", Model: "model-a", Structure: 1,
					Calls: []Call{{Call: "call-1", Tool: "edit", Input: "patch main.go", Output: "ok_archived_call_output"}}, // no Files, no Usage
				},
				{
					ID: 3, Seq: 3, Role: "assistant", Time: 1003, Text: "tail plain message 3",
					Kind: "text", Structure: 1,
					Calls: []Call{{Call: "call-3", Tool: "read", Input: "read go.mod", Output: "recovered_tail_output"}}, // no Files
				},
				{ID: 4, Seq: 4, Role: "assistant", Time: 1004, Text: "tail plain message 4", Kind: "text", Structure: 1},
			}
			syncRound()

			cpF1, _, _ := arch.Store.Cached(ctx, "o1", "codex:deg")
			if cpF1.Format != 1 || cpF1.StructureLevel == nil || *cpF1.StructureLevel != 2 {
				t.Fatalf("format-2 -> format-1 rollback meta = %+v, want preserved level=2", cpF1)
			}
			pgF1, _ := arch.ArchiveMessages(ctx, "o1", "codex:deg", 0, 10)
			if pgF1.Messages[1].Usage == nil || pgF1.Messages[1].Usage.Input != 100 ||
				len(pgF1.Messages[1].Calls[0].Files) != 1 || len(pgF1.Messages[2].Calls[0].Files) != 1 {
				t.Fatalf("format-2 -> format-1 rollback lost Usage or Files: %+v", pgF1.Messages)
			}
		})
	}
}

func TestArchiveAntiDegradationMultiPagePush(t *testing.T) {
	net := newNetwork(t)
	origin := net.machine("o1", "origin")
	arch := net.machine("a1", "archive-a")
	setOneWayArchive(net, arch)

	// Build a multi-page structured session (> 1 MiB across 8 messages).
	pad := strings.Repeat("p", 180_000)
	texts := make([]string, 8)
	for i := range texts {
		texts[i] = pad + "-" + strconv.Itoa(i+1)
	}
	origin.src.put("codex:mpdeg", "Multi-page degrade", 1000, texts...)
	sd := origin.src.sessions["codex:mpdeg"]
	sd.Structure = 2
	origin.src.sessions["codex:mpdeg"] = sd
	for i := range origin.src.messages["codex:mpdeg"] {
		m := &origin.src.messages["codex:mpdeg"][i]
		m.Role = "assistant"
		m.Time = int64(2000 + i)
		m.Kind = "text"
		m.Structure = 2
		if i == 6 {
			m.Calls = []Call{{Call: "c7", Tool: "Bash", Output: "multipage_call_preserved"}}
		}
	}
	origin.Round(ctx)

	// Degrade all 8 messages to plain text + append 9th plain text message across multiple push pages.
	sd = origin.src.sessions["codex:mpdeg"]
	sd.Structure = 0
	origin.src.sessions["codex:mpdeg"] = sd
	for i := range origin.src.messages["codex:mpdeg"] {
		m := &origin.src.messages["codex:mpdeg"][i]
		m.Kind = ""
		m.Structure = 0
		m.Calls = nil
	}
	origin.src.add("codex:mpdeg", "plain tail 9")
	origin.src.messages["codex:mpdeg"][8].Role = "assistant"
	origin.src.messages["codex:mpdeg"][8].Time = 2008
	origin.Round(ctx)

	var all []Message
	after := int64(0)
	for {
		pg, err := arch.ArchiveMessages(ctx, "o1", "codex:mpdeg", after, 100)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, pg.Messages...)
		if !pg.More {
			break
		}
		after = pg.Messages[len(pg.Messages)-1].ID
	}
	if len(all) != 9 || len(all[6].Calls) != 1 || all[6].Calls[0].Output != "multipage_call_preserved" || all[8].Text != "plain tail 9" {
		t.Fatalf("multi-page degraded push failed to preserve call on msg #7 or append #9: len=%d m7calls=%+v", len(all), all[6].Calls)
	}
}

func TestMigrateContentFidelityColumnIdempotent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sessions.db")
	fixedNow := func() time.Time { return time.Unix(1_700_000_000, 0) }
	st, err := OpenStore(path, fixedNow)
	if err != nil {
		t.Fatal(err)
	}
	epochBefore, _ := st.Epoch()
	feedBefore, _ := st.FeedEpoch()
	if err := st.applyRemote(ctx, "o1", "origin", "ep1", []Change{
		{
			Rev:     5,
			Session: Session{Key: "codex:mig", Agent: "codex", Title: "Migrated No Calls", CreatedAt: 1000, UpdatedAt: 1000, Messages: 1, Structure: 2},
		},
		{
			Rev:     6,
			Session: Session{Key: "codex:migcall", Agent: "codex", Title: "Migrated With Call", CreatedAt: 2000, UpdatedAt: 2000, Messages: 1, Structure: 2},
		},
	}, 6, true, true); err != nil {
		t.Fatal(err)
	}
	gen, err := st.NewCopy(ctx, "o1", "codex:mig")
	if err != nil {
		t.Fatal(err)
	}
	msg := Message{ID: 1, Seq: 1, Role: "assistant", Kind: "text", Text: "hello", Structure: 2}
	if err := st.AddToCopy(ctx, "o1", "codex:mig", gen, []Message{msg}); err != nil {
		t.Fatal(err)
	}
	lvl := 2
	h := nextPrefixHash("", msg)
	if err := st.useCopy(ctx, "o1", "codex:mig", "ep1", gen, 5, true, 1, &lvl, copyFidelityArchive, h, true); err != nil {
		t.Fatal(err)
	}
	gen2, err := st.NewCopy(ctx, "o1", "codex:migcall")
	if err != nil {
		t.Fatal(err)
	}
	msgCall := Message{ID: 1, Seq: 1, Role: "assistant", Kind: "call", Text: "ran", Structure: 2, Calls: []Call{{Call: "c1", Tool: "bash", Output: "ok"}}}
	if err := st.AddToCopy(ctx, "o1", "codex:migcall", gen2, []Message{msgCall}); err != nil {
		t.Fatal(err)
	}
	hCall := nextPrefixHash("", msgCall)
	if err := st.useCopy(ctx, "o1", "codex:migcall", "ep1", gen2, 6, true, 1, &lvl, copyFidelityArchive, hCall, true); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate an existing Schema 3 DB created before content.fidelity existed.
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`ALTER TABLE content DROP COLUMN fidelity`); err != nil {
		raw.Close()
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}

	// Re-open twice to confirm idempotency and preservation of metadata/hash/structure:
	// zero-call complete copy promotes to fidelity=1 automatically while tool-call copy stays 0.
	for i := range 2 {
		st, err = OpenStore(path, fixedNow)
		if err != nil {
			t.Fatalf("reopen #%d: %v", i+1, err)
		}
		ep, _ := st.Epoch()
		fe, _ := st.FeedEpoch()
		if ep != epochBefore || fe != feedBefore {
			st.Close()
			t.Fatalf("reopen #%d altered meta epochs: got (%q,%q) want (%q,%q)", i+1, ep, fe, epochBefore, feedBefore)
		}
		cp, ok, err := st.Cached(ctx, "o1", "codex:mig")
		if err != nil || !ok || cp.Fidelity != copyFidelityArchive || cp.PrefixHash != h ||
			cp.Format != 1 || cp.StructureLevel == nil || *cp.StructureLevel != 2 || cp.Epoch != "ep1" {
			st.Close()
			t.Fatalf("reopen #%d no-call Cached = %+v ok=%v err=%v", i+1, cp, ok, err)
		}
		cpCall, ok, err := st.Cached(ctx, "o1", "codex:migcall")
		if err != nil || !ok || cpCall.Fidelity != copyFidelityWire || cpCall.PrefixHash != hCall ||
			cpCall.Format != 1 || cpCall.StructureLevel == nil || *cpCall.StructureLevel != 2 || cpCall.Epoch != "ep1" {
			st.Close()
			t.Fatalf("reopen #%d with-call Cached = %+v ok=%v err=%v", i+1, cpCall, ok, err)
		}
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
