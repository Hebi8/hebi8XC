package sessions

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
)

func getPurgedHTTP(t *testing.T, svc *Service, query string) (*httptest.ResponseRecorder, PurgedPage) {
	t.Helper()
	mux := http.NewServeMux()
	svc.ControlRoutes(mux)
	path := "/v1/sessions/purged"
	if query != "" {
		path += "?" + query
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	var pg PurgedPage
	if w.Code == http.StatusOK {
		if err := json.NewDecoder(w.Body).Decode(&pg); err != nil {
			t.Fatalf("decode %s: %v", path, err)
		}
	}
	return w, pg
}

func TestControlPurgedEmptyStore(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")

	mux := http.NewServeMux()
	desk.ControlRoutes(mux)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/sessions/purged", nil))

	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", w.Code, w.Body.String())
	}
	if got := strings.TrimSpace(w.Body.String()); got != `{"sessions":[]}` {
		t.Fatalf("body = %s, want %s", got, `{"sessions":[]}`)
	}
}

func TestControlPurgedLocalAndRemoteForget(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	desk.src.put("claude:local-only", "Local Secret", 3000, "top secret local")
	desk.src.put("claude:remote-secret", "Remote Secret", 2000, "top secret remote")
	desk.src.put("claude:keep", "Keep", 1000, "public")
	net.sync()
	arch.Round(ctx)
	laptop.Round(ctx)

	// 1. Local session forget on origin (node == self, archive_rev == 0).
	if _, err := desk.Forget(ctx, "", "claude:local-only"); err != nil {
		t.Fatalf("desk Forget local-only: %v", err)
	}
	var localArchRev int64
	if err := desk.Store.db.QueryRow(`SELECT archive_rev FROM session_state WHERE node = ? AND key = ?`,
		desk.Self.ID, "claude:local-only").Scan(&localArchRev); err != nil || localArchRev != 0 {
		t.Fatalf("desk local session_state archive_rev = %d (%v), want 0", localArchRev, err)
	}
	w, pg := getPurgedHTTP(t, desk.Service, "")
	if w.Code != http.StatusOK {
		t.Fatalf("desk purged status = %d: %s", w.Code, w.Body.String())
	}
	wantDesk := []PurgedEntry{
		{NodeID: "d1", Node: "desk", Key: "claude:local-only", Purged: true, PendingForget: false},
	}
	if !reflect.DeepEqual(pg.Sessions, wantDesk) || pg.Next != "" {
		t.Fatalf("desk purged = %+v, want %+v (no next)", pg, wantDesk)
	}
	// Verify explicit false booleans are serialized and next is omitted.
	mux := http.NewServeMux()
	desk.ControlRoutes(mux)
	rawW := httptest.NewRecorder()
	mux.ServeHTTP(rawW, httptest.NewRequest(http.MethodGet, "/v1/sessions/purged", nil))
	rawBody := strings.TrimSpace(rawW.Body.String())
	if !strings.Contains(rawBody, `"pending_forget":false`) || strings.Contains(rawBody, `"next"`) {
		t.Fatalf("unexpected raw JSON for local purged entry: %s", rawBody)
	}

	// 2. Remote session forget from laptop (s.Archive == false), propagated to arch (s.Archive == true) and desk.
	if _, err := laptop.Forget(ctx, "desk", "claude:remote-secret"); err != nil {
		t.Fatalf("laptop Forget remote-secret: %v", err)
	}

	// Verify light node has archive_rev == 0 while archive node has archive_rev > 0.
	var lightArchRev, archArchRev int64
	if err := laptop.Store.db.QueryRow(`SELECT archive_rev FROM session_state WHERE node = ? AND key = ?`,
		desk.Self.ID, "claude:remote-secret").Scan(&lightArchRev); err != nil || lightArchRev != 0 {
		t.Fatalf("laptop remote session_state archive_rev = %d (%v), want 0", lightArchRev, err)
	}
	if err := arch.Store.db.QueryRow(`SELECT archive_rev FROM session_state WHERE node = ? AND key = ?`,
		desk.Self.ID, "claude:remote-secret").Scan(&archArchRev); err != nil || archArchRev <= 0 {
		t.Fatalf("arch remote session_state archive_rev = %d (%v), want > 0", archArchRev, err)
	}

	// Both Archive == false (laptop) and Archive == true (arch) return the purged remote entry with peer name.
	wantLight := []PurgedEntry{
		{NodeID: "d1", Node: "desk", Key: "claude:remote-secret", Purged: true, PendingForget: false},
	}
	w, pg = getPurgedHTTP(t, laptop.Service, "")
	if w.Code != http.StatusOK || !reflect.DeepEqual(pg.Sessions, wantLight) || pg.Next != "" {
		t.Fatalf("laptop (Archive=false) purged = (%d) %+v, want %+v", w.Code, pg, wantLight)
	}

	wantArch := []PurgedEntry{
		{NodeID: "d1", Node: "desk", Key: "claude:local-only", Purged: true, PendingForget: false},
		{NodeID: "d1", Node: "desk", Key: "claude:remote-secret", Purged: true, PendingForget: false},
	}
	w, pg = getPurgedHTTP(t, arch.Service, "")
	if w.Code != http.StatusOK || !reflect.DeepEqual(pg.Sessions, wantArch) || pg.Next != "" {
		t.Fatalf("arch (Archive=true) purged = (%d) %+v, want %+v", w.Code, pg, wantArch)
	}
}

func TestControlPurgedPendingForgetAndExclusions(t *testing.T) {
	net := newNetwork(t)
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	desk.src.put("claude:expired", "Expired 30d", 4000, "old content mirrored to archive")
	desk.src.put("claude:vanished", "Vanished Unmirrored", 3000, "vanished before mirror")
	desk.src.put("claude:offline-forget", "Offline Forget", 2000, "forget while origin offline")
	desk.src.put("claude:live", "Live Session", 1000, "still live")

	// Mirror expired, offline-forget, and live to archive; keep vanished unmirrored on archive.
	desk.SyncLocal(ctx)
	origFetch := arch.Fetch
	arch.Fetch = func(c context.Context, p Peer, path string, out any) error {
		if strings.Contains(path, "claude%3Avanished") {
			return errOffline
		}
		return origFetch(c, p, path, out)
	}
	arch.Round(ctx)
	arch.Fetch = origFetch
	laptop.Round(ctx)

	// Simulate 30-day source expiry for claude:expired (arch retains gone=1, purged=0)
	// and normal deletion for claude:vanished (arch records sessions.deleted=1, purged=0, gone=0).
	desk.src.remove("claude:expired")
	desk.src.remove("claude:vanished")
	desk.SyncLocal(ctx)
	arch.Round(ctx)
	laptop.Round(ctx)

	// Sanity-check DB states on archive so we know the exclusion preconditions actually hold.
	var expGone, expPurged, expPending bool
	if err := arch.Store.db.QueryRow(`SELECT gone, purged, pending_forget FROM session_state WHERE node = 'd1' AND key = 'claude:expired'`).
		Scan(&expGone, &expPurged, &expPending); err != nil || !expGone || expPurged || expPending {
		t.Fatalf("arch claude:expired state = (gone=%v purged=%v pending=%v err=%v), want (true, false, false)", expGone, expPurged, expPending, err)
	}
	var vanDeleted, vanGone, vanPurged, vanPending bool
	if err := arch.Store.db.QueryRow(`
		SELECT s.deleted, ss.gone, ss.purged, ss.pending_forget
		FROM sessions s
		JOIN session_state ss ON ss.node = s.node AND ss.key = s.key
		WHERE s.node = 'd1' AND s.key = 'claude:vanished'`).
		Scan(&vanDeleted, &vanGone, &vanPurged, &vanPending); err != nil || !vanDeleted || vanGone || vanPurged || vanPending {
		t.Fatalf("arch claude:vanished state = (deleted=%v gone=%v purged=%v pending=%v err=%v), want (true, false, false, false)",
			vanDeleted, vanGone, vanPurged, vanPending, err)
	}
	var deskVanDeleted bool
	if err := desk.Store.db.QueryRow(`SELECT deleted FROM sessions WHERE node = 'd1' AND key = 'claude:vanished'`).
		Scan(&deskVanDeleted); err != nil || !deskVanDeleted {
		t.Fatalf("desk claude:vanished deleted = %v (%v), want true", deskVanDeleted, err)
	}

	// Neither desk nor arch nor laptop may list gone=1, deleted=1, or live sessions as purged.
	for _, m := range []*machine{desk, arch, laptop} {
		w, pg := getPurgedHTTP(t, m.Service, "")
		if w.Code != http.StatusOK || len(pg.Sessions) != 0 || pg.Next != "" {
			t.Fatalf("%s unexpectedly reported purged entries before any forget: (%d) %+v", m.Self.Name, w.Code, pg)
		}
	}

	// Take desk offline and forget claude:offline-forget from laptop -> purged=1, pending_forget=1.
	desk.online = false
	res, err := laptop.Forget(ctx, "desk", "claude:offline-forget")
	if err != nil || len(res.Pending) == 0 {
		t.Fatalf("laptop Forget while desk offline = %+v, %v", res, err)
	}
	w, pg := getPurgedHTTP(t, laptop.Service, "")
	wantPending := []PurgedEntry{
		{NodeID: "d1", Node: "desk", Key: "claude:offline-forget", Purged: true, PendingForget: true},
	}
	if w.Code != http.StatusOK || !reflect.DeepEqual(pg.Sessions, wantPending) {
		t.Fatalf("laptop purged with pending_forget=1: (%d) %+v, want %+v", w.Code, pg, wantPending)
	}

	// Bring desk back online; Round delivers pending forget -> pending_forget clears to false, purged remains true.
	desk.online = true
	laptop.Round(ctx)
	w, pg = getPurgedHTTP(t, laptop.Service, "")
	wantCleared := []PurgedEntry{
		{NodeID: "d1", Node: "desk", Key: "claude:offline-forget", Purged: true, PendingForget: false},
	}
	if w.Code != http.StatusOK || !reflect.DeepEqual(pg.Sessions, wantCleared) {
		t.Fatalf("laptop purged after ack: (%d) %+v, want %+v", w.Code, pg, wantCleared)
	}

	// Standalone pending_forget=1 with purged=0 must also be returned.
	if _, err := laptop.Store.db.Exec(`
		INSERT INTO session_state(node, key, gone, purged, archive_rev, node_epoch, copy_epoch, pending_forget, live_rev)
		VALUES ('d1', 'claude:pending-only', 0, 0, 0, '', '', 1, 0)`); err != nil {
		t.Fatal(err)
	}
	w, pg = getPurgedHTTP(t, laptop.Service, "")
	wantBoth := []PurgedEntry{
		{NodeID: "d1", Node: "desk", Key: "claude:offline-forget", Purged: true, PendingForget: false},
		{NodeID: "d1", Node: "desk", Key: "claude:pending-only", Purged: false, PendingForget: true},
	}
	if w.Code != http.StatusOK || !reflect.DeepEqual(pg.Sessions, wantBoth) {
		t.Fatalf("laptop purged with standalone pending_forget: (%d) %+v, want %+v", w.Code, pg, wantBoth)
	}
}

func TestControlPurgedPaginationAndInvalidCursor(t *testing.T) {
	net := newNetwork(t)
	alpha := net.machine("a1", "alpha")
	desk := net.machine("d1", "desk")
	laptop := net.machine("l1", "laptop")

	// Seed 5 entries across 3 nodes (including self = laptop "l1") to test ordering across (node_id ASC, key ASC).
	alpha.src.put("claude:s2", "A2", 2000, "a2")
	alpha.src.put("claude:s1", "A1", 1000, "a1")
	desk.src.put("codex:k/2", "D2", 2000, "d2")
	desk.src.put("claude:k1", "D1", 1000, "d1")
	laptop.src.put("claude:self-1", "L1", 1000, "l1")
	net.sync()

	for _, tc := range []struct{ node, key string }{
		{"alpha", "claude:s2"},
		{"alpha", "claude:s1"},
		{"desk", "codex:k/2"},
		{"desk", "claude:k1"},
		{"laptop", "claude:self-1"},
	} {
		if _, err := laptop.Forget(ctx, tc.node, tc.key); err != nil {
			t.Fatalf("Forget %s/%s: %v", tc.node, tc.key, err)
		}
	}

	want := []PurgedEntry{
		{NodeID: "a1", Node: "alpha", Key: "claude:s1", Purged: true},
		{NodeID: "a1", Node: "alpha", Key: "claude:s2", Purged: true},
		{NodeID: "d1", Node: "desk", Key: "claude:k1", Purged: true},
		{NodeID: "d1", Node: "desk", Key: "codex:k/2", Purged: true},
		{NodeID: "l1", Node: "laptop", Key: "claude:self-1", Purged: true},
	}

	// Follow next cursor with limit=1 and limit=2 until completion.
	for _, tc := range []struct {
		limit     string
		wantPages int
	}{
		{"1", 5},
		{"2", 3},
		{"5", 1},
	} {
		var got []PurgedEntry
		after := ""
		pages := 0
		for {
			q := url.Values{"limit": {tc.limit}}
			if after != "" {
				q.Set("after", after)
			}
			w, pg := getPurgedHTTP(t, laptop.Service, q.Encode())
			if w.Code != http.StatusOK {
				t.Fatalf("limit=%s page %d: status=%d body=%s", tc.limit, pages, w.Code, w.Body.String())
			}
			pages++
			got = append(got, pg.Sessions...)
			if pg.Next == "" {
				break
			}
			if pages > len(want)+1 {
				t.Fatalf("limit=%s pagination did not terminate", tc.limit)
			}
			after = pg.Next
		}
		if pages != tc.wantPages {
			t.Fatalf("limit=%s pages = %d, want %d", tc.limit, pages, tc.wantPages)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("limit=%s collected = %+v, want %+v", tc.limit, got, want)
		}
	}

	// Default, non-positive, and oversized limit all fall back cleanly to MaxPage.
	for _, q := range []string{"", "limit=0", "limit=-1", "limit=9999"} {
		w, pg := getPurgedHTTP(t, laptop.Service, q)
		if w.Code != http.StatusOK || !reflect.DeepEqual(pg.Sessions, want) || pg.Next != "" {
			t.Fatalf("query %q: (%d) %+v, want %+v", q, w.Code, pg, want)
		}
	}

	// Invalid after cursors must return 400 Bad Request.
	paddedValid := base64.StdEncoding.EncodeToString([]byte(`{"n":"a1","k":"claude:s1"}`))
	badCursors := []string{
		"!!!not-base64!!!",
		paddedValid,
		base64.RawURLEncoding.EncodeToString([]byte(`{not-json`)),
		base64.RawURLEncoding.EncodeToString([]byte(`null`)),
		base64.RawURLEncoding.EncodeToString([]byte(`{}`)),
		base64.RawURLEncoding.EncodeToString([]byte(`{"n":"a1"}`)),
		base64.RawURLEncoding.EncodeToString([]byte(`{"k":"claude:s1"}`)),
		base64.RawURLEncoding.EncodeToString([]byte(`{"n":"","k":""}`)),
	}
	for _, raw := range badCursors {
		q := url.Values{"after": {raw}}.Encode()
		w, _ := getPurgedHTTP(t, laptop.Service, q)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("after=%q status = %d, want 400 (body=%q)", raw, w.Code, w.Body.String())
		}
	}
}

func TestControlPurgedRouteIsolation(t *testing.T) {
	net := newNetwork(t)
	light := net.machine("l1", "light")
	arch := net.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	// ControlRoutes serves GET /v1/sessions/purged -> 200.
	for _, svc := range []*Service{light.Service, arch.Service} {
		ctlMux := http.NewServeMux()
		svc.ControlRoutes(ctlMux)
		w := httptest.NewRecorder()
		ctlMux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/sessions/purged", nil))
		if w.Code != http.StatusOK {
			t.Fatalf("ControlRoutes(archive=%v) status = %d, want 200", svc.Archive, w.Code)
		}

		// ReadRoutes must NOT expose /v1/sessions/purged -> 404.
		readMux := http.NewServeMux()
		svc.ReadRoutes(readMux)
		w = httptest.NewRecorder()
		readMux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/sessions/purged", nil))
		if w.Code != http.StatusNotFound {
			t.Fatalf("ReadRoutes(archive=%v) status = %d, want 404", svc.Archive, w.Code)
		}

		// PeerRoutes must NOT expose /v1/sessions/purged -> 404.
		peerMux := http.NewServeMux()
		svc.PeerRoutes(peerMux)
		w = httptest.NewRecorder()
		peerMux.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/sessions/purged", nil))
		if w.Code != http.StatusNotFound {
			t.Fatalf("PeerRoutes(archive=%v) status = %d, want 404", svc.Archive, w.Code)
		}
	}
}
