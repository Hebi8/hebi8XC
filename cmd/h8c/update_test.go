package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Hebi8/hebi8XC/internal/update"
)

func TestUpdateCLI(t *testing.T) {
	newBin := []byte("#!/bin/sh\necho v0.2.0\n")
	var tarBuf bytes.Buffer
	gz := gzip.NewWriter(&tarBuf)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{Name: "h8c", Typeflag: tar.TypeReg, Mode: 0o755, Size: int64(len(newBin))}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(newBin); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	archiveBytes := tarBuf.Bytes()
	sum := sha256.Sum256(archiveBytes)
	checksums := fmt.Sprintf("%s  h8c_v0.2.0_linux_amd64.tar.gz\n", hex.EncodeToString(sum[:]))

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/Hebi8/hebi8XC/releases/latest":
			_ = json.NewEncoder(w).Encode(update.Release{
				TagName: "v0.2.0",
				Assets: []update.Asset{
					{Name: "h8c_v0.2.0_linux_amd64.tar.gz", BrowserDownloadURL: srv.URL + "/dl/archive"},
					{Name: "checksums.txt", BrowserDownloadURL: srv.URL + "/dl/checksums"},
				},
			})
		case "/dl/archive":
			_, _ = w.Write(archiveBytes)
		case "/dl/checksums":
			_, _ = w.Write([]byte(checksums))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)

	binDir := t.TempDir()
	execPath := filepath.Join(binDir, "h8c")
	if err := os.WriteFile(execPath, []byte("old-v0.1.0"), 0o755); err != nil {
		t.Fatal(err)
	}

	curVer := "v0.1.0"
	oldFactory := newUpdater
	t.Cleanup(func() { newUpdater = oldFactory })
	newUpdater = func(dir string) *update.Updater {
		return &update.Updater{
			Repo:              update.DefaultRepo,
			APIBase:           srv.URL,
			HTTPClient:        srv.Client(),
			DownloadClient:    srv.Client(),
			AllowLoopbackHTTP: true,
			DataDir:           dir,
			CurrentVersion:    curVer,
			GOOS:              "linux",
			GOARCH:            "amd64",
			ExecPath:          func() (string, error) { return execPath, nil },
			CheckRunning:      func(context.Context) (bool, error) { return false, nil },
			SyncDir:           func(string) error { return nil },
			RunCmd: func(context.Context, string, ...string) (string, string, error) {
				return "", "", errors.New("inactive")
			},
		}
	}

	// Non-existent data dir must NOT be created by h8c update --check.
	missingDataDir := filepath.Join(t.TempDir(), "does-not-exist")
	out := h8c(t, missingDataDir, "update", "--check")
	if !strings.Contains(out, "update available: h8c v0.1.0 -> v0.2.0") {
		t.Errorf("check output = %q", out)
	}
	if _, err := os.Stat(missingDataDir); !os.IsNotExist(err) {
		t.Errorf("h8c update --check created data directory %s", missingDataDir)
	}

	// JSON check output.
	jsonOut := h8c(t, missingDataDir, "update", "--check", "--json")
	var checkRes update.Result
	if err := json.Unmarshal([]byte(jsonOut), &checkRes); err != nil {
		t.Fatalf("decoding check JSON: %v\n%s", err, jsonOut)
	}
	if !checkRes.CheckOnly || !checkRes.UpdateAvailable || checkRes.Updated || checkRes.TargetVersion != "v0.2.0" {
		t.Errorf("unexpected JSON check result: %+v", checkRes)
	}

	// Actual update with JSON output.
	updateJSON := h8c(t, missingDataDir, "update", "--json")
	var updRes update.Result
	if err := json.Unmarshal([]byte(updateJSON), &updRes); err != nil {
		t.Fatalf("decoding update JSON: %v\n%s", err, updateJSON)
	}
	if !updRes.Updated || updRes.TargetVersion != "v0.2.0" || updRes.Executable != execPath {
		t.Errorf("unexpected JSON update result: %+v", updRes)
	}
	if got, _ := os.ReadFile(execPath); !bytes.Equal(got, newBin) {
		t.Errorf("installed binary = %q, want %q", got, newBin)
	}

	// Already up-to-date message matches specification.
	curVer = "v0.2.0"
	upToDateOut := h8c(t, missingDataDir, "update")
	if strings.TrimSpace(upToDateOut) != "h8c v0.2.0 is already up to date" {
		t.Errorf("up-to-date output = %q, want %q", upToDateOut, "h8c v0.2.0 is already up to date\n")
	}

	// Unexpected positional argument rejected.
	var errOut bytes.Buffer
	if err := run([]string{"--data-dir", missingDataDir, "update", "extra"}, &errOut); err == nil {
		t.Error("h8c update with unexpected positional arg succeeded")
	}

	// Summary includes refreshed agent skills when populated.
	var sumBuf bytes.Buffer
	writeUpdateSummary(&sumBuf, update.Result{
		CurrentVersion:  "v0.1.0",
		TargetVersion:   "v0.2.0",
		Updated:         true,
		Executable:      execPath,
		SkillsRefreshed: []string{"claude", "codex"},
	})
	if !strings.Contains(sumBuf.String(), "refreshed agent skills: claude, codex") {
		t.Errorf("summary missing refreshed agent skills line:\n%s", sumBuf.String())
	}
}
