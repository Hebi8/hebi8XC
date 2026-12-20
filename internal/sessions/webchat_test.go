package sessions

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func testWebBatch() webBatch {
	return webBatch{Node: "d1", Key: "webchat:" + strings.Repeat("a", 64), Events: []webEvent{
		{WebOrigin: WebOrigin{ID: strings.Repeat("1", 64), Version: 1, Kind: "user", Origin: "web", Observed: 10, Legacy: "jsonl://gemini/demo/chart.jsonl#L1"}, Text: "Keep the star chart", Occurred: 9},
		{WebOrigin: WebOrigin{ID: strings.Repeat("2", 64), Version: 1, Kind: "step", Task: strings.Repeat("3", 64), Origin: "native", Observed: 11}, Text: "checking legends"},
		{WebOrigin: WebOrigin{ID: strings.Repeat("4", 64), Version: 1, Kind: "assistant", Origin: "native", Observed: 12}, Text: "chart ready"},
	}}
}

func postWeb(t *testing.T, svc *Service, b webBatch, status int) webReceipt {
	t.Helper()
	buf, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	svc.ControlRoutes(mux)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/sessions/webchat", bytes.NewReader(buf)))
	if rec.Code != status {
		t.Fatalf("status %d, want %d: %s", rec.Code, status, rec.Body)
	}
	var ack webReceipt
	if status == 200 {
		if err := json.Unmarshal(rec.Body.Bytes(), &ack); err != nil {
			t.Fatal(err)
		}
		if ack.Node != b.Node || ack.Key != b.Key || ack.Count != len(b.Events) || ack.Rev <= 0 {
			t.Fatal(ack)
		}
	}
	return ack
}

func TestWebchatIngest(t *testing.T) {
	desk, peer, network := pair(t)
	ctx := t.Context()
	enable := func() {
		desk.Source = &Combined{Wake: desk.src, Web: NewWebIndex(desk.Store, desk.Self.ID)}
		desk.WebchatIngest = true
	}
	b := testWebBatch()
	postWeb(t, desk.Service, b, 404)
	enable()
	first := postWeb(t, desk.Service, b, 200)
	if first.Changed != 3 {
		t.Fatal(first)
	}
	if err := desk.Store.Close(); err != nil {
		t.Fatal(err)
	}
	desk.open("d1", "desk")
	enable()
	network.sync()
	retry := postWeb(t, desk.Service, b, 200)
	if retry.Changed != 0 || retry.Rev != first.Rev {
		t.Fatal(retry)
	}
	q := SearchQuery{Terms: []string{"legends"}, Limit: 10}
	got, err := desk.LocalSearch(ctx, q)
	if err != nil || len(got.Hits) != 1 || got.Hits[0].ID != 2 || got.Hits[0].Key != b.Key || got.Partial {
		t.Fatal(got, err)
	}
	pg, err := desk.Read(ctx, "desk", b.Key, 0, 2)
	if err != nil || len(pg.Messages) != 2 || pg.Next != 2 || pg.Messages[1].Kind != "meta" || pg.Messages[1].Role == "user" || pg.Messages[0].Time != 9 {
		t.Fatal(pg, err)
	}
	old, _, err := peer.readAll("desk", b.Key, 2)
	if err != nil || len(old) != 3 || old[2] != "chart ready" {
		t.Fatal(old, err)
	}
	b.Events = b.Events[2:]
	b.Events[0].Version = 2
	b.Events[0].Text = "chart amended"
	ack := postWeb(t, desk.Service, b, 200)
	if ack.Rev <= first.Rev || ack.Changed != 1 {
		t.Fatal(ack)
	}
	network.sync()

	edited, err := peer.Read(ctx, "desk", b.Key, 2, 2)
	if err != nil || len(edited.Messages) != 1 || edited.Messages[0].ID != 3 || edited.Messages[0].Text != "chart amended" {
		t.Fatal(edited, err)
	}
	desk.online = false
	offline, err := peer.Read(ctx, "desk", b.Key, 0, 5)
	if err != nil || len(offline.Messages) != 3 || offline.Messages[2].Text != "chart amended" {
		t.Fatal(offline, err)
	}
	if offline.Messages[0].Web == nil || offline.Messages[0].Web.Legacy != "jsonl://gemini/demo/chart.jsonl#L1" || offline.Messages[1].Web.Kind != "step" || offline.Messages[2].Web.Version != 2 || offline.Messages[2].Web.Observed != 12 || offline.Messages[2].Time != 0 {
		t.Fatal("web evidence missing on peer")
	}
	desk.online = true
	if _, err := desk.Forget(ctx, "desk", b.Key); err != nil {
		t.Fatal(err)
	}
	postWeb(t, desk.Service, testWebBatch(), 410)
	var n int
	if err := desk.Store.db.QueryRow("SELECT count(*) FROM web_events").Scan(&n); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	network.sync()
	if _, err = peer.Read(ctx, "desk", b.Key, 0, 2); err == nil {
		t.Fatal("forgotten session returned")
	}
}

func TestWebchatBoundary(t *testing.T) {
	desk, _, _ := pair(t)
	desk.WebchatIngest = true
	for _, register := range []func(*http.ServeMux){desk.PeerRoutes, desk.ReadRoutes} {
		mux := http.NewServeMux()
		register(mux)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/sessions/webchat", nil))
		if rec.Code != 404 {
			t.Fatal(rec.Code)
		}
	}
	b := testWebBatch()
	b.Node = "other"
	postWeb(t, desk.Service, b, 400)
	b = testWebBatch()
	b.Events[0].Origin = "native"
	postWeb(t, desk.Service, b, 400)
	b = testWebBatch()
	b.Events[2].Kind = "thinking"
	postWeb(t, desk.Service, b, 400)
	b = testWebBatch()
	b.Events[2].Version = 4
	postWeb(t, desk.Service, b, 409)
	ack := postWeb(t, desk.Service, testWebBatch(), 200)
	if ack.Changed != 3 {
		t.Fatal("partial transaction", ack)
	}
	b = testWebBatch()
	b.Events[2].Text = "different text"
	postWeb(t, desk.Service, b, 409)
}
