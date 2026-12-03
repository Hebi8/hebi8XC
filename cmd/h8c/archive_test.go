package main

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/node"
	"github.com/Hebi8/hebi8XC/internal/sessions"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake/waketest"
)

func startUpOpts(t *testing.T, dir string, logs *bytes.Buffer, o upOptions) *node.Node {
	t.Helper()
	if o.listen == "" {
		o.listen = "127.0.0.1:0"
	}
	if o.discover == "" {
		o.discover = "none"
	}
	if o.wakeDB == "" {
		if wakeDBs[dir] == "" {
			wakeDBs[dir] = filepath.Join(dir, "no-wake.db")
		}
		o.wakeDB = wakeDBs[dir]
	}
	n, release, err := openNode(context.Background(), dir, o, slogTo(logs))
	if err != nil {
		t.Fatal(err)
	}
	n.Start()
	running[dir] = n
	t.Cleanup(func() {
		n.Close()
		release()
		delete(running, dir)
	})
	return n
}

func TestArchiveFlagsPeersNodeStateAndForgetCLI(t *testing.T) {
	ctx := context.Background()
	desk, laptop, arch := t.TempDir(), t.TempDir(), t.TempDir()
	h8c(t, desk, "name", "desk")
	h8c(t, laptop, "name", "laptop")
	h8c(t, arch, "name", "archive")

	keyOf := func(dir string) string {
		_, k := nodeKey(t, dir)
		return k
	}
	h8c(t, desk, "trust", "add", keyOf(arch))
	h8c(t, arch, "trust", "add", keyOf(desk))
	h8c(t, laptop, "trust", "add", keyOf(arch))
	h8c(t, arch, "trust", "add", keyOf(laptop))
	h8c(t, desk, "trust", "add", keyOf(laptop))
	h8c(t, laptop, "trust", "add", keyOf(desk))

	deskWake := waketest.New(t, t.TempDir())
	wakeDBs[desk] = deskWake.Path
	now := time.Now().UnixMilli()
	deskWake.Put(waketest.Session{Key: "claude:keep", Agent: "claude", Title: "Keep me", Project: "app",
		Path: "/home/alice/src/app", UpdatedAt: now - 60_000},
		waketest.Message{Role: "user", Text: "hello keep", Time: now - 60_000})
	deskWake.Put(waketest.Session{Key: "claude:drop", Agent: "claude", Title: "Drop me", Project: "app",
		Path: "/home/alice/src/app", UpdatedAt: now - 30_000},
		waketest.Message{Role: "user", Text: "hello drop", Time: now - 30_000})

	// Reject negative --copy-cache-mb.
	if err := h8cFails(t, laptop, "up", "--copy-cache-mb", "-1", "--discover", "none"); !strings.Contains(err.Error(), "--copy-cache-mb") {
		t.Fatalf("negative --copy-cache-mb: %v", err)
	}

	var archLog, deskLog, laptopLog bytes.Buffer
	// Pure archive node with no local Wake DB.
	a := startUpOpts(t, arch, &archLog, upOptions{archive: true})
	d := startUpOpts(t, desk, &deskLog, upOptions{static: []string{listenAddr(t, &archLog)}, copyCacheMB: 256})
	l := startUpOpts(t, laptop, &laptopLog, upOptions{static: []string{listenAddr(t, &archLog), listenAddr(t, &deskLog)}, copyCacheMB: 128})

	for range 2 {
		d.Round(ctx)
		l.Round(ctx)
		a.Round(ctx)
	}
	d.Sessions().Round(ctx)
	a.Sessions().Round(ctx)
	l.Sessions().Round(ctx)

	// Pure archive node shows 0 local sessions, "(archive)", and no unshared error.
	if strings.Contains(archLog.String(), "sessions of this machine are not shared") {
		t.Fatalf("pure archive logged unshared warning:\n%s", &archLog)
	}
	if got := h8c(t, arch, "sessions"); !strings.Contains(got, "archive: 0 sessions, this node (archive)") {
		t.Fatalf("archive sessions output:\n%s", got)
	}
	if got := h8c(t, laptop, "peers"); !strings.Contains(got, "online (archive)") {
		t.Fatalf("laptop peers output lacks (archive):\n%s", got)
	}
	if got := h8c(t, laptop, "sessions"); !strings.Contains(got, "archive: 0 sessions, online, read ") || !strings.Contains(got, "(archive)") {
		t.Fatalf("laptop sessions output lacks archive label:\n%s", got)
	}

	// h8c forget purges claude:drop on laptop, desk, and archive!
	out := h8c(t, laptop, "forget", "claude:drop")
	if strings.TrimSpace(out) != "forgot desk/claude:drop" {
		t.Fatalf("h8c forget output = %q", out)
	}
	for _, dir := range []string{laptop, desk, arch} {
		if got := h8c(t, dir, "sessions"); strings.Contains(got, "claude:drop") || !strings.Contains(got, "claude:keep") {
			t.Fatalf("%s sessions after forget:\n%s", dir, got)
		}
	}

	// h8c forget --json works with NODE/KEY too.
	raw := h8c(t, laptop, "forget", "--json", "desk/claude:keep")
	var fres sessions.ForgetResult
	if err := json.Unmarshal([]byte(raw), &fres); err != nil || fres.Ref != "desk/claude:keep" || len(fres.Errors) != 0 {
		t.Fatalf("h8c forget --json = %s (%v)", raw, err)
	}
	// Repeating explicit NODE/KEY forget succeeds so manual retries can re-send to peers.
	if out := h8c(t, laptop, "forget", "desk/claude:keep"); strings.TrimSpace(out) != "forgot desk/claude:keep" {
		t.Fatalf("second explicit forget output = %q", out)
	}
	// Omitting NODE on an already-purged key or naming an unknown key reports not found.
	if err := h8cFails(t, laptop, "forget", "claude:keep"); !strings.Contains(err.Error(), "no such session") {
		t.Fatalf("second key-only forget = %v", err)
	}
	if err := h8cFails(t, laptop, "forget", "desk/claude:unknown"); !strings.Contains(err.Error(), "no such session") {
		t.Fatalf("unknown key forget = %v", err)
	}

	// Add a third session, take desk offline, and verify CLI reports queued retry note.
	deskWake.Put(waketest.Session{Key: "claude:later", Agent: "claude", Title: "Forget offline", Project: "app",
		Path: "/home/alice/src/app", UpdatedAt: now - 10_000},
		waketest.Message{Role: "user", Text: "hello later", Time: now - 10_000})
	d.Sessions().Round(ctx)
	a.Sessions().Round(ctx)
	l.Sessions().Round(ctx)

	d.Close()
	delete(running, desk)
	// Force laptop to mark desk offline via a round failure on its closed listener.
	l.Round(ctx)
	outLater := h8c(t, laptop, "forget", "desk/claude:later")
	if !strings.Contains(outLater, "forgot desk/claude:later") || !strings.Contains(outLater, "queued to retry when reachable: desk") {
		t.Fatalf("offline forget CLI output = %q", outLater)
	}
}
