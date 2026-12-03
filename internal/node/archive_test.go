package node

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/Hebi8/hebi8XC/internal/control"
	"github.com/Hebi8/hebi8XC/internal/sessions"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake/waketest"
)

func TestArchiveNodeEndToEndOfflineRelayAndForget(t *testing.T) {
	c := newClock()
	ctx := context.Background()

	desk := sessionNode(t, c, "desk")
	laptop := sessionNode(t, c, "laptop")
	laptop.web = true
	laptop.restart()

	// Pure archive node with no Wake database on disk (ErrNoIndex).
	arch := &testNode{t: t, dir: t.TempDir(), clock: c, name: "archive", logs: make(chan string, 128)}
	archStore, err := sessions.OpenStore(filepath.Join(arch.dir, SessionsFile), c.now)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { archStore.Close() })
	arch.boot("127.0.0.1:0")
	// Attach pure-archive service with missing Wake db path and restart cleanly.
	missingWake := wake.Open(filepath.Join(arch.dir, "missing-wake.db"))
	t.Cleanup(missingWake.Close)
	arch.sessions = &sessions.Service{
		Self:    sessions.Peer{ID: arch.id.ID, Name: "archive", Archive: true},
		Archive: true,
		Store:   archStore,
		Source:  &sessions.Combined{Wake: missingWake},
		Now:     c.now,
		Log:     arch.logger(),
	}
	arch.restart()

	// Trust pairwise: desk <-> archive, laptop <-> archive (laptop never trusts/contacts desk directly!).
	desk.trust(arch)
	arch.trust(desk)
	laptop.trust(arch)
	arch.trust(laptop)

	desk.wake.Put(waketest.Session{Key: "claude:work", Agent: "claude", Title: "Offline work", Project: "core",
		Path: "/home/alice/src/core", UpdatedAt: 1791803600000},
		waketest.Message{Role: "user", Text: "investigate the archive relay", Time: 1791803500000},
		waketest.Message{Role: "assistant", Text: "fixed the archive relay bug", Time: 1791803600000})
	desk.wake.Put(waketest.Session{Key: "claude:secret", Agent: "claude", Title: "Private draft", Project: "notes",
		Path: "/home/alice/notes", UpdatedAt: 1791803700000},
		waketest.Message{Role: "user", Text: "secret password draft", Time: 1791803700000})

	// Check hello JSON: light node omits "archive", archive node includes "archive":true.
	lightHello, _ := json.Marshal(desk.info())
	if strings.Contains(string(lightHello), `"archive"`) {
		t.Fatalf("light node hello contains archive field: %s", lightHello)
	}
	archHello, _ := json.Marshal(arch.info())
	if !strings.Contains(string(archHello), `"archive":true`) {
		t.Fatalf("archive node hello lacks archive:true: %s", archHello)
	}

	// Connect desk <-> archive and mirror eagerly over mTLS.
	arch.static = []string{desk.addr}
	arch.round()
	desk.round()
	desk.sessions.Round(ctx)
	arch.sessions.Round(ctx)

	if st := arch.status(); !st.Archive {
		t.Fatalf("archive status = %+v", st)
	}
	if p := desk.peer(arch); !p.Archive {
		t.Fatalf("desk did not record archive role of peer: %+v", p)
	}
	// Pure archive node has 0 local sessions and no unshared note.
	al := arch.listing("")
	for _, n := range al.Nodes {
		if n.Self && (n.Note != "" || n.Sessions != 0 || !n.Archive) {
			t.Fatalf("pure archive self listing = %+v", n)
		}
	}

	// Shut desk down completely BEFORE laptop ever joins!
	desk.Close()

	// Connect laptop <-> archive only.
	laptop.static = []string{arch.addr}
	laptop.round()
	arch.round()
	laptop.sessions.Round(ctx)

	// Laptop lists desk's sessions via archive relay.
	ll := laptop.listing("")
	gotRefs := refs(ll)
	if !slices.Contains(gotRefs, "desk/claude:work offline") || !slices.Contains(gotRefs, "desk/claude:secret offline") {
		t.Fatalf("laptop listing via archive = %v", gotRefs)
	}

	// Laptop reads desk/claude:work via archive relay over mTLS.
	var reading sessions.Reading
	if err := laptop.control("/v1/sessions/messages?node=desk&key=claude:work", &reading); err != nil {
		t.Fatalf("laptop read via archive: %v", err)
	}
	if reading.From != "archive" || len(reading.Messages) != 2 || reading.Messages[1].Text != "fixed the archive relay bug" {
		t.Fatalf("reading via archive = %+v", reading)
	}

	// Laptop searches desk via archive relay over mTLS.
	var sr sessions.SearchResult
	if err := laptop.control("/v1/sessions/search?q=relay&node=desk", &sr); err != nil {
		t.Fatalf("laptop search via archive: %v", err)
	}
	if len(sr.Hits) != 2 || len(sr.Nodes) != 1 || sr.Nodes[0].Searched != "archive" || sr.Nodes[0].Partial {
		t.Fatalf("search via archive = %+v", sr)
	}

	// Web interface must reject forget (not exposed on ReadRoutes; POST is 405).
	webClient := &http.Client{}
	req, _ := http.NewRequest(http.MethodPost, "http://"+laptop.webAddr()+"/api/v1/sessions/forget?node=desk&key=claude:secret", nil)
	req.Header.Set("Authorization", "Bearer "+webTestToken)
	resp, err := webClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("web POST forget status = %d, want 405", resp.StatusCode)
	}

	// Control socket POST /v1/sessions/forget purges claude:secret on laptop and forwards to archive over mTLS!
	var fres sessions.ForgetResult
	if err := control.Dial(filepath.Join(laptop.dir, ControlSocket)).PostJSON(ctx, "/v1/sessions/forget?key=claude:secret", &fres); err != nil {
		t.Fatalf("control forget: %v", err)
	}
	if fres.Ref != "desk/claude:secret" || len(fres.Errors) != 0 {
		t.Fatalf("forget result = %+v", fres)
	}
	for _, tn := range []*testNode{laptop, arch} {
		if got := refs(tn.listing("")); slices.Contains(got, "desk/claude:secret offline") {
			t.Fatalf("%s still lists forgotten session: %v", tn.id.Name, got)
		}
	}
}
