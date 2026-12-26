package update

import (
	"archive/tar"
	"archive/zip"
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
	"reflect"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/control"
)

func TestSemVerParseAndCompare(t *testing.T) {
	valid := []string{
		"v0.0.0",
		"v0.1.0",
		"v1.2.3",
		"v1.2.3-rc.1",
		"v1.2.3-alpha.0.1+build.42",
		"v0.0.0-20261013104500-0123456789ab",
		"v0.1.1-0.20261205000000-abcdef123456",
		"v0.1.1-0.20261205000000-abcdef123456+dirty",
		"v0.4.0-rc.1.0.20261013104500-0123456789ab",
	}
	for _, s := range valid {
		if _, err := ParseSemVer(s); err != nil {
			t.Errorf("ParseSemVer(%q) unexpected error: %v", s, err)
		}
	}

	invalid := []string{
		"",
		"0.1.0",
		"v1",
		"v1.2",
		"v1.2.3.4",
		"v01.2.3",
		"v1.02.3",
		"v1.2.03",
		"v1.2.3-",
		"v1.2.3+",
		"v1.2.3-01",
		"v1.2.3-rc..1",
		"v1.2.3-rc_1",
		"v1.2.3+a..b",
		"v1.2.3/../../etc",
		"devel",
	}
	for _, s := range invalid {
		if _, err := ParseSemVer(s); err == nil {
			t.Errorf("ParseSemVer(%q) succeeded, want error", s)
		}
	}

	order := []string{
		"v0.0.0-20261013104500-0123456789ab",
		"v0.1.0-alpha",
		"v0.1.0-alpha.1",
		"v0.1.0-alpha.beta",
		"v0.1.0-beta",
		"v0.1.0-beta.2",
		"v0.1.0-beta.11",
		"v0.1.0-rc.1",
		"v0.1.0",
		"v0.1.1-0.20261205000000-abcdef123456",
		"v0.1.1",
		"v0.2.0",
		"v1.0.0",
	}
	for i := 0; i < len(order); i++ {
		a, err := ParseSemVer(order[i])
		if err != nil {
			t.Fatal(err)
		}
		if a.Compare(a) != 0 {
			t.Errorf("Compare(%s, %s) != 0", order[i], order[i])
		}
		for j := i + 1; j < len(order); j++ {
			b, err := ParseSemVer(order[j])
			if err != nil {
				t.Fatal(err)
			}
			if got := a.Compare(b); got >= 0 {
				t.Errorf("Compare(%s, %s) = %d, want < 0", order[i], order[j], got)
			}
			if got := b.Compare(a); got <= 0 {
				t.Errorf("Compare(%s, %s) = %d, want > 0", order[j], order[i], got)
			}
		}
	}

	// Build metadata does not affect precedence.
	vClean, _ := ParseSemVer("v0.1.0")
	vDirty, _ := ParseSemVer("v0.1.0+dirty")
	if vClean.Compare(vDirty) != 0 {
		t.Errorf("build metadata affected SemVer precedence")
	}

	// NormalizeTag accepts with or without leading 'v' and rejects build metadata.
	for in, want := range map[string]string{
		"0.1.0":      "v0.1.0",
		"v0.1.0":     "v0.1.0",
		"0.2.0-rc.1": "v0.2.0-rc.1",
		" v1.0.0 ":   "v1.0.0",
	} {
		got, _, err := NormalizeTag(in)
		if err != nil || got != want {
			t.Errorf("NormalizeTag(%q) = (%q, %v), want %q", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "v0.1.0+dirty", "../v0.1.0", "latest"} {
		if _, _, err := NormalizeTag(bad); err == nil {
			t.Errorf("NormalizeTag(%q) succeeded, want error", bad)
		}
	}
}

func makeTarGz(t *testing.T, entries []tarEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, e := range entries {
		typ := e.typeflag
		if typ == 0 {
			typ = tar.TypeReg
		}
		mode := e.mode
		if mode == 0 {
			mode = 0o755
		}
		hdr := &tar.Header{
			Name:     e.name,
			Typeflag: typ,
			Mode:     mode,
			Size:     int64(len(e.body)),
			Linkname: e.linkname,
		}
		if typ != tar.TypeReg && typ != tar.TypeRegA {
			hdr.Size = 0
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if (typ == tar.TypeReg || typ == tar.TypeRegA) && len(e.body) > 0 {
			if _, err := tw.Write(e.body); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

type tarEntry struct {
	name     string
	body     []byte
	typeflag byte
	mode     int64
	linkname string
}

func makeZip(t *testing.T, entries []zipEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for _, e := range entries {
		hdr := &zip.FileHeader{
			Name:   e.name,
			Method: zip.Deflate,
		}
		mode := e.mode
		if mode == 0 {
			mode = 0o755
		}
		hdr.SetMode(mode)
		w, err := zw.CreateHeader(hdr)
		if err != nil {
			t.Fatal(err)
		}
		if len(e.body) > 0 {
			if _, err := w.Write(e.body); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

type zipEntry struct {
	name string
	body []byte
	mode os.FileMode
}

func sha256Hex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

type fakeReleaseServer struct {
	server        *httptest.Server
	mu            sync.Mutex
	latest        *Release
	byTag         map[string]*Release
	files         map[string][]byte
	rawHandlers   map[string]http.HandlerFunc
	requests      []string
	sawAuthHeader bool
	metaHeaders   http.Header
}

func newFakeReleaseServer(t *testing.T) *fakeReleaseServer {
	t.Helper()
	fs := &fakeReleaseServer{
		byTag:       make(map[string]*Release),
		files:       make(map[string][]byte),
		rawHandlers: make(map[string]http.HandlerFunc),
	}
	fs.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fs.mu.Lock()
		fs.requests = append(fs.requests, r.Method+" "+r.URL.Path)
		if r.Header.Get("Authorization") != "" {
			fs.sawAuthHeader = true
		}
		h, hasRaw := fs.rawHandlers[r.URL.Path]
		fs.mu.Unlock()
		if hasRaw {
			h(w, r)
			return
		}
		if r.URL.Path == "/repos/Hebi8/hebi8XC/releases/latest" {
			fs.mu.Lock()
			fs.metaHeaders = r.Header.Clone()
			rel := fs.latest
			fs.mu.Unlock()
			if rel == nil {
				w.WriteHeader(http.StatusNotFound)
				_ = json.NewEncoder(w).Encode(map[string]string{"message": "Not Found"})
				return
			}
			_ = json.NewEncoder(w).Encode(rel)
			return
		}
		if tag, ok := strings.CutPrefix(r.URL.Path, "/repos/Hebi8/hebi8XC/releases/tags/"); ok {
			fs.mu.Lock()
			fs.metaHeaders = r.Header.Clone()
			rel := fs.byTag[tag]
			fs.mu.Unlock()
			if rel == nil {
				w.WriteHeader(http.StatusNotFound)
				_ = json.NewEncoder(w).Encode(map[string]string{"message": "Not Found"})
				return
			}
			_ = json.NewEncoder(w).Encode(rel)
			return
		}
		if name, ok := strings.CutPrefix(r.URL.Path, "/download/"); ok {
			fs.mu.Lock()
			data, exists := fs.files[name]
			fs.mu.Unlock()
			if !exists {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			_, _ = w.Write(data)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(fs.server.Close)
	return fs
}

func (fs *fakeReleaseServer) addRelease(tag, goos, goarch string, archiveBytes []byte, checksumsOverride []byte, draft, prerelease bool) {
	assetName := ArchiveAssetName(tag, goos, goarch)
	fs.files[tag+"/"+assetName] = archiveBytes
	cs := checksumsOverride
	if cs == nil {
		cs = []byte(fmt.Sprintf("%s  %s\n", sha256Hex(archiveBytes), assetName))
	}
	fs.files[tag+"/checksums.txt"] = cs
	rel := &Release{
		TagName:    tag,
		Draft:      draft,
		Prerelease: prerelease,
		Assets: []Asset{
			{
				Name:               assetName,
				BrowserDownloadURL: fs.server.URL + "/download/" + tag + "/" + assetName,
				Size:               int64(len(archiveBytes)),
			},
			{
				Name:               "checksums.txt",
				BrowserDownloadURL: fs.server.URL + "/download/" + tag + "/checksums.txt",
				Size:               int64(len(cs)),
			},
		},
	}
	fs.byTag[tag] = rel
	if !draft && !prerelease {
		fs.latest = rel
	}
}

type recordedCmd struct {
	name string
	args []string
}

func newTestUpdater(t *testing.T, srv *fakeReleaseServer, goos, goarch, curVer, curCommit, execPath string) (*Updater, *[]recordedCmd) {
	t.Helper()
	var cmds []recordedCmd
	u := &Updater{
		Repo:              DefaultRepo,
		APIBase:           srv.server.URL,
		HTTPClient:        srv.server.Client(),
		DownloadClient:    srv.server.Client(),
		AllowLoopbackHTTP: true,
		CurrentVersion:    curVer,
		CurrentCommit:     curCommit,
		GOOS:              goos,
		GOARCH:            goarch,
		ExecPath:          func() (string, error) { return execPath, nil },
		CheckRunning:      func(context.Context) (bool, error) { return false, nil },
		GetUID:            func() int { return 501 },
		GetPID:            func() int { return 4242 },
		SyncDir:           func(string) error { return nil },
		RunCmd: func(_ context.Context, name string, args ...string) (string, string, error) {
			cmds = append(cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			return "", "", errors.New("no command stub")
		},
	}
	return u, &cmds
}

func writeFakeBinary(t *testing.T, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestEndToEndTarGzUpdateAndCheck(t *testing.T) {
	srv := newFakeReleaseServer(t)
	newBin := []byte("#!/bin/sh\necho h8c v0.2.0\n")
	archive := makeTarGz(t, []tarEntry{{name: "h8c", body: newBin, mode: 0o755}})
	srv.addRelease("v0.2.0", "linux", "amd64", archive, nil, false, false)

	dir := t.TempDir()
	execPath := writeFakeBinary(t, dir, "h8c", "old-binary")

	// --check must not modify disk, download archive/checksums, or invoke commands.
	u, cmds := newTestUpdater(t, srv, "linux", "amd64", "v0.1.0", "", execPath)
	res, err := u.Run(context.Background(), Options{Check: true})
	if err != nil {
		t.Fatalf("--check failed: %v", err)
	}
	if !res.UpdateAvailable || res.UpToDate || res.Updated || !res.CheckOnly {
		t.Fatalf("unexpected --check result: %+v", res)
	}
	if len(*cmds) != 0 {
		t.Errorf("--check executed commands: %v", *cmds)
	}
	if got, _ := os.ReadFile(execPath); string(got) != "old-binary" {
		t.Errorf("--check modified binary: %q", string(got))
	}
	for _, r := range srv.requests {
		if strings.Contains(r, "/download/") {
			t.Errorf("--check downloaded an asset: %s", r)
		}
	}
	if srv.sawAuthHeader {
		t.Error("updater sent an Authorization header")
	}
	if srv.metaHeaders.Get("Accept") != "application/vnd.github+json" ||
		srv.metaHeaders.Get("X-GitHub-Api-Version") != githubAPIVersion {
		t.Errorf("unexpected GitHub metadata headers: %v", srv.metaHeaders)
	}

	// Real update replaces binary with mode 0755 and cleans up temp files.
	u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
		*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
		return "ActiveState=inactive\n", "", nil
	}
	res, err = u.Run(context.Background(), Options{})
	if err != nil {
		t.Fatalf("update failed: %v", err)
	}
	if !res.Updated || res.TargetVersion != "v0.2.0" || res.SHA256 != sha256Hex(archive) {
		t.Fatalf("unexpected update result: %+v", res)
	}
	if srv.sawAuthHeader {
		t.Error("updater sent an Authorization header during download")
	}
	got, err := os.ReadFile(execPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, newBin) {
		t.Errorf("installed binary = %q, want %q", got, newBin)
	}
	if runtime.GOOS != "windows" {
		st, err := os.Stat(execPath)
		if err != nil {
			t.Fatal(err)
		}
		if st.Mode().Perm() != 0o755 {
			t.Errorf("binary mode = %o, want 755", st.Mode().Perm())
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "h8c" {
		t.Errorf("leftover files in target dir: %v", entries)
	}
}

func TestVersionComparisonMatrix(t *testing.T) {
	srv := newFakeReleaseServer(t)
	newBin := []byte("new-binary-payload")
	archive010 := makeTarGz(t, []tarEntry{{name: "h8c", body: newBin}})
	archive020rc := makeTarGz(t, []tarEntry{{name: "h8c", body: []byte("rc-binary")}})
	srv.addRelease("v0.1.0", "linux", "amd64", archive010, nil, false, false)
	srv.addRelease("v0.2.0-rc.1", "linux", "amd64", archive020rc, nil, false, true)
	srv.addRelease("v0.3.0", "linux", "amd64", archive010, nil, true, false) // draft

	cases := []struct {
		name        string
		curVer      string
		curCommit   string
		opts        Options
		wantErr     string
		wantUpdated bool
		wantUpToDat bool
		wantAvail   bool
	}{
		{
			name:        "clean devel updates to v0.1.0",
			curVer:      "devel",
			wantUpdated: true,
			wantAvail:   true,
		},
		{
			name:        "clean devel with commit updates to v0.1.0",
			curVer:      "devel",
			curCommit:   "0123456789ab",
			wantUpdated: true,
			wantAvail:   true,
		},
		{
			name:      "dirty devel refused without force",
			curVer:    "devel",
			curCommit: "0123456789ab-modified",
			wantErr:   "dirty local build",
		},
		{
			name:        "dirty devel allowed with force",
			curVer:      "devel",
			curCommit:   "0123456789ab-modified",
			opts:        Options{Force: true},
			wantUpdated: true,
			wantAvail:   true,
		},
		{
			name:        "dirty devel --check exits cleanly",
			curVer:      "devel",
			curCommit:   "0123456789ab-modified",
			opts:        Options{Check: true},
			wantUpdated: false,
			wantAvail:   true,
		},
		{
			name:    "dirty tagged build refused without force",
			curVer:  "v0.1.0+dirty",
			wantErr: "dirty local build",
		},
		{
			name:        "dirty tagged build allowed with force",
			curVer:      "v0.1.0+dirty",
			opts:        Options{Force: true},
			wantUpdated: true,
		},
		{
			name:        "exact release up to date",
			curVer:      "v0.1.0",
			wantUpdated: false,
			wantUpToDat: true,
		},
		{
			name:        "exact release reinstalled with force",
			curVer:      "v0.1.0",
			opts:        Options{Force: true},
			wantUpdated: true,
			wantUpToDat: true,
		},
		{
			name:    "newer release refuses implicit downgrade",
			curVer:  "v0.2.0",
			wantErr: "newer than latest release v0.1.0",
		},
		{
			name:    "go pseudo-version ahead of latest refuses implicit downgrade",
			curVer:  "v0.1.1-0.20261205000000-abcdef123456",
			wantErr: "v0.1.1-0.20261205000000-abcdef123456 is newer than latest release v0.1.0",
		},
		{
			name:        "go pseudo-version ahead allowed with explicit --version without v prefix",
			curVer:      "v0.1.1-0.20261205000000-abcdef123456",
			opts:        Options{Version: "0.1.0"},
			wantUpdated: true,
		},
		{
			name:        "go pseudo-version ahead allowed with --force",
			curVer:      "v0.1.1-0.20261205000000-abcdef123456",
			opts:        Options{Force: true},
			wantUpdated: true,
		},
		{
			name:        "pre-tag pseudo-version v0.0.0 updates cleanly",
			curVer:      "v0.0.0-20261013104500-0123456789ab",
			wantUpdated: true,
			wantAvail:   true,
		},
		{
			name:        "explicit prerelease install",
			curVer:      "v0.1.0",
			opts:        Options{Version: "0.2.0-rc.1"},
			wantUpdated: true,
			wantAvail:   true,
		},
		{
			name:        "clean prerelease tag containing -modified is not dirty",
			curVer:      "v0.0.9-modified.1",
			curCommit:   "0123456789ab",
			wantUpdated: true,
			wantAvail:   true,
		},
		{
			name:        "clean prerelease tag containing -devel is not dirty or devel",
			curVer:      "v0.0.9-devel.1",
			curCommit:   "0123456789ab",
			wantUpdated: true,
			wantAvail:   true,
		},
		{
			name:    "draft release rejected",
			curVer:  "v0.1.0",
			opts:    Options{Version: "v0.3.0"},
			wantErr: "draft",
		},
		{
			name:    "dirty pseudo-version refuses even explicit --version without --force",
			curVer:  "v0.1.1-0.20261205000000-abcdef123456+dirty",
			opts:    Options{Version: "v0.1.0"},
			wantErr: "dirty local build",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			execPath := writeFakeBinary(t, dir, "h8c", "original")
			u, _ := newTestUpdater(t, srv, "linux", "amd64", tc.curVer, tc.curCommit, execPath)
			u.RunCmd = func(context.Context, string, ...string) (string, string, error) {
				return "ActiveState=inactive\n", "", nil
			}
			res, err := u.Run(context.Background(), tc.opts)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
				}
				if got, _ := os.ReadFile(execPath); string(got) != "original" {
					t.Errorf("failed update modified binary: %q", string(got))
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if res.Updated != tc.wantUpdated {
				t.Errorf("Updated = %v, want %v", res.Updated, tc.wantUpdated)
			}
			if res.UpToDate != tc.wantUpToDat {
				t.Errorf("UpToDate = %v, want %v", res.UpToDate, tc.wantUpToDat)
			}
			if res.UpdateAvailable != tc.wantAvail {
				t.Errorf("UpdateAvailable = %v, want %v", res.UpdateAvailable, tc.wantAvail)
			}
			got, _ := os.ReadFile(execPath)
			if tc.wantUpdated && string(got) == "original" {
				t.Error("expected binary to be replaced, still original")
			}
			if !tc.wantUpdated && string(got) != "original" {
				t.Errorf("expected binary untouched, got %q", string(got))
			}
		})
	}
}

func TestIntegritySecurityAndErrorHandling(t *testing.T) {
	t.Run("SHA-256 mismatch aborts before archive extraction", func(t *testing.T) {
		srv := newFakeReleaseServer(t)
		// Deliberately not even a valid gzip archive to prove SHA-256 runs first.
		badBytes := []byte("not-a-gzip-archive")
		wrongHash := strings.Repeat("a", 64)
		cs := []byte(fmt.Sprintf("%s  h8c_v0.2.0_linux_amd64.tar.gz\n", wrongHash))
		srv.addRelease("v0.2.0", "linux", "amd64", badBytes, cs, false, false)

		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "original")
		u, _ := newTestUpdater(t, srv, "linux", "amd64", "v0.1.0", "", execPath)
		_, err := u.Run(context.Background(), Options{})
		if err == nil || !strings.Contains(err.Error(), "SHA-256 checksum mismatch") {
			t.Fatalf("err = %v, want SHA-256 checksum mismatch", err)
		}
		if got, _ := os.ReadFile(execPath); string(got) != "original" {
			t.Errorf("binary modified on checksum mismatch")
		}
		if entries, _ := os.ReadDir(dir); len(entries) != 1 {
			t.Errorf("leftover temp files: %v", entries)
		}
	})

	t.Run("missing checksum entry", func(t *testing.T) {
		srv := newFakeReleaseServer(t)
		archive := makeTarGz(t, []tarEntry{{name: "h8c", body: []byte("new")}})
		cs := []byte(fmt.Sprintf("%s  h8c_v0.2.0_darwin_arm64.tar.gz\n", sha256Hex(archive)))
		srv.addRelease("v0.2.0", "linux", "amd64", archive, cs, false, false)

		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "original")
		u, _ := newTestUpdater(t, srv, "linux", "amd64", "v0.1.0", "", execPath)
		_, err := u.Run(context.Background(), Options{})
		if err == nil || !strings.Contains(err.Error(), "has no entry for") {
			t.Fatalf("err = %v, want missing checksum entry", err)
		}
	})

	t.Run("missing platform asset or checksums.txt fails during --check and update", func(t *testing.T) {
		srv := newFakeReleaseServer(t)
		archive := makeTarGz(t, []tarEntry{{name: "h8c", body: []byte("new")}})
		srv.addRelease("v0.2.0", "linux", "amd64", archive, nil, false, false)

		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "original")
		u, _ := newTestUpdater(t, srv, "freebsd", "amd64", "v0.1.0", "", execPath)
		res, err := u.Run(context.Background(), Options{Check: true})
		if err == nil || !strings.Contains(err.Error(), "freebsd/amd64") {
			t.Fatalf("--check missing asset err = %v, want freebsd/amd64 error", err)
		}
		if res.UpdateAvailable {
			t.Errorf("--check reported UpdateAvailable=true despite missing platform archive")
		}
		if _, err := u.Run(context.Background(), Options{}); err == nil || !strings.Contains(err.Error(), "freebsd/amd64") {
			t.Fatalf("update missing asset err = %v, want freebsd/amd64 error", err)
		}

		// Missing checksums.txt during --check must also fail rather than claim update_available.
		srvNoCS := newFakeReleaseServer(t)
		srvNoCS.latest = &Release{
			TagName: "v0.2.0",
			Assets: []Asset{
				{Name: "h8c_v0.2.0_linux_amd64.tar.gz", BrowserDownloadURL: srvNoCS.server.URL + "/download/v0.2.0/h8c_v0.2.0_linux_amd64.tar.gz"},
			},
		}
		u2, _ := newTestUpdater(t, srvNoCS, "linux", "amd64", "v0.1.0", "", execPath)
		res2, err := u2.Run(context.Background(), Options{Check: true})
		if err == nil || !strings.Contains(err.Error(), "checksums.txt") {
			t.Fatalf("--check missing checksums.txt err = %v", err)
		}
		if res2.UpdateAvailable {
			t.Errorf("--check reported UpdateAvailable=true despite missing checksums.txt")
		}

		// Already up-to-date without --force still succeeds even without assets.
		u3, _ := newTestUpdater(t, srvNoCS, "linux", "amd64", "v0.2.0", "", execPath)
		res3, err := u3.Run(context.Background(), Options{Check: true})
		if err != nil || !res3.UpToDate || res3.UpdateAvailable {
			t.Fatalf("up-to-date --check without assets = (%+v, %v), want UpToDate=true, nil", res3, err)
		}
	})

	t.Run("archive exceeding size limit fails without silent truncation", func(t *testing.T) {
		srv := newFakeReleaseServer(t)
		archive := makeTarGz(t, []tarEntry{{name: "h8c", body: bytes.Repeat([]byte("A"), 4096)}})
		srv.addRelease("v0.2.0", "linux", "amd64", archive, nil, false, false)

		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "original")
		u, _ := newTestUpdater(t, srv, "linux", "amd64", "v0.1.0", "", execPath)
		u.MaxArchiveBytes = 16
		_, err := u.Run(context.Background(), Options{})
		if err == nil || !strings.Contains(err.Error(), "exceeded size limit") {
			t.Fatalf("err = %v, want size limit error", err)
		}
	})

	t.Run("truncated HTTP download rejected", func(t *testing.T) {
		srv := newFakeReleaseServer(t)
		archive := makeTarGz(t, []tarEntry{{name: "h8c", body: []byte("payload")}})
		srv.addRelease("v0.2.0", "linux", "amd64", archive, nil, false, false)
		srv.rawHandlers["/download/v0.2.0/h8c_v0.2.0_linux_amd64.tar.gz"] = func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", strconv.Itoa(len(archive)+500))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(archive[:4])
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			// Hijack or just return early: Go's server closes without sending
			// the remaining declared bytes, causing unexpected EOF on client.
		}

		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "original")
		u, _ := newTestUpdater(t, srv, "linux", "amd64", "v0.1.0", "", execPath)
		_, err := u.Run(context.Background(), Options{})
		if err == nil {
			t.Fatal("truncated download succeeded, want error")
		}
	})

	t.Run("archive missing binary or symlink or empty rejected", func(t *testing.T) {
		badTarCases := map[string][]tarEntry{
			"missing binary":   {{name: "README.md", body: []byte("hi")}},
			"nested directory": {{name: "bin/h8c", body: []byte("hi")}},
			"symlink entry":    {{name: "h8c", typeflag: tar.TypeSymlink, linkname: "/etc/passwd"}},
			"empty binary":     {{name: "h8c", body: nil}},
		}
		for name, entries := range badTarCases {
			t.Run("tar/"+name, func(t *testing.T) {
				srv := newFakeReleaseServer(t)
				archive := makeTarGz(t, entries)
				srv.addRelease("v0.2.0", "linux", "amd64", archive, nil, false, false)

				dir := t.TempDir()
				execPath := writeFakeBinary(t, dir, "h8c", "original")
				u, _ := newTestUpdater(t, srv, "linux", "amd64", "v0.1.0", "", execPath)
				if _, err := u.Run(context.Background(), Options{}); err == nil {
					t.Fatalf("case %s succeeded, want error", name)
				}
				if got, _ := os.ReadFile(execPath); string(got) != "original" {
					t.Errorf("binary modified on bad archive %s", name)
				}
			})
		}

		badZipCases := map[string][]zipEntry{
			"missing binary": {{name: "other.exe", body: []byte("hi")}},
			"symlink entry":  {{name: "h8c.exe", body: []byte("/etc/passwd"), mode: os.ModeSymlink | 0o777}},
			"empty binary":   {{name: "h8c.exe", body: nil}},
		}
		for name, entries := range badZipCases {
			t.Run("zip/"+name, func(t *testing.T) {
				srv := newFakeReleaseServer(t)
				archive := makeZip(t, entries)
				srv.addRelease("v0.2.0", "windows", "amd64", archive, nil, false, false)

				dir := t.TempDir()
				execPath := writeFakeBinary(t, dir, "h8c.exe", "original")
				u, _ := newTestUpdater(t, srv, "windows", "amd64", "v0.1.0", "", execPath)
				if _, err := u.Run(context.Background(), Options{}); err == nil {
					t.Fatalf("case %s succeeded, want error", name)
				}
				if got, _ := os.ReadFile(execPath); string(got) != "original" {
					t.Errorf("binary modified on bad zip %s", name)
				}
			})
		}
	})

	t.Run("non-HTTPS download URL on non-loopback host rejected", func(t *testing.T) {
		srv := newFakeReleaseServer(t)
		srv.latest = &Release{
			TagName: "v0.2.0",
			Assets: []Asset{
				{Name: "h8c_v0.2.0_linux_amd64.tar.gz", BrowserDownloadURL: "http://example.com/h8c.tar.gz"},
				{Name: "checksums.txt", BrowserDownloadURL: "http://example.com/checksums.txt"},
			},
		}
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "original")
		u, _ := newTestUpdater(t, srv, "linux", "amd64", "v0.1.0", "", execPath)
		// Even with AllowLoopbackHTTP=true for the loopback test server, non-loopback HTTP must fail.
		_, err := u.Run(context.Background(), Options{})
		if err == nil || !strings.Contains(err.Error(), "refusing non-HTTPS URL") {
			t.Fatalf("err = %v, want refusing non-HTTPS URL", err)
		}

		// And when AllowLoopbackHTTP=false (production default), even loopback HTTP is rejected.
		if _, err := validateURL("http://127.0.0.1:8080/h8c.tar.gz", false); err == nil {
			t.Error("validateURL allowed loopback HTTP with AllowLoopbackHTTP=false")
		}
	})

	t.Run("redirect to non-HTTPS non-loopback host rejected", func(t *testing.T) {
		srv := newFakeReleaseServer(t)
		archive := makeTarGz(t, []tarEntry{{name: "h8c", body: []byte("ok")}})
		srv.addRelease("v0.2.0", "linux", "amd64", archive, nil, false, false)
		srv.rawHandlers["/download/v0.2.0/checksums.txt"] = func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "http://example.com/checksums.txt", http.StatusFound)
		}
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "original")
		u, _ := newTestUpdater(t, srv, "linux", "amd64", "v0.1.0", "", execPath)
		_, err := u.Run(context.Background(), Options{})
		if err == nil || !strings.Contains(err.Error(), "refusing non-HTTPS URL") {
			t.Fatalf("err = %v, want redirect non-HTTPS refusal", err)
		}
	})

	t.Run("GitHub 404 and rate-limit errors", func(t *testing.T) {
		srv := newFakeReleaseServer(t)
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "original")
		u, _ := newTestUpdater(t, srv, "linux", "amd64", "v0.1.0", "", execPath)

		_, err := u.Run(context.Background(), Options{Check: true})
		if err == nil || !IsNotFound(err) || !strings.Contains(err.Error(), "no published release found") {
			t.Fatalf("latest 404 err = %v", err)
		}
		_, err = u.Run(context.Background(), Options{Check: true, Version: "v9.9.9"})
		if err == nil || !IsNotFound(err) || !strings.Contains(err.Error(), "release v9.9.9 not found") {
			t.Fatalf("tag 404 err = %v", err)
		}

		resetAt := time.Date(2026, 12, 5, 1, 30, 0, 0, time.Local)
		srv.rawHandlers["/repos/Hebi8/hebi8XC/releases/latest"] = func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-RateLimit-Remaining", "0")
			w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(resetAt.Unix(), 10))
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]string{"message": "API rate limit exceeded"})
		}
		_, err = u.Run(context.Background(), Options{Check: true})
		if err == nil || !strings.Contains(err.Error(), "rate limit reached") || !strings.Contains(err.Error(), resetAt.Format(time.TimeOnly)) {
			t.Fatalf("rate limit err = %v", err)
		}
	})
}

func TestWindowsZipSwapFallbackRollbackAndRestart(t *testing.T) {
	srv := newFakeReleaseServer(t)
	newExe := []byte("MZ-new-h8c-v0.2.0")
	zipBytes := makeZip(t, []zipEntry{{name: "h8c.exe", body: newExe}})
	srv.addRelease("v0.2.0", "windows", "amd64", zipBytes, nil, false, false)

	t.Run("normal swap and scheduled task restart excludes self PID", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c.exe", "MZ-old-h8c-v0.1.0")
		u, cmds := newTestUpdater(t, srv, "windows", "amd64", "v0.1.0", "", execPath)
		u.GetPID = func() int { return 9876 }
		u.CheckRunning = func(context.Context) (bool, error) { return true, nil }
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			if len(args) > 0 && strings.Contains(args[len(args)-1], "Get-ScheduledTask") {
				return fmt.Sprintf("State=Running\nAction=conhost.exe --headless cmd.exe /d /c \"\"%s\" up\"\n", execPath), "", nil
			}
			return "", "", nil
		}

		res, err := u.Run(context.Background(), Options{})
		if err != nil {
			t.Fatalf("windows update failed: %v", err)
		}
		if !res.Updated || res.ServiceAction != "restarted" || res.ServiceName != windowsTaskName {
			t.Fatalf("unexpected result: %+v", res)
		}
		if got, _ := os.ReadFile(execPath); !bytes.Equal(got, newExe) {
			t.Errorf("new exe = %q, want %q", got, newExe)
		}
		if len(*cmds) != 2 {
			t.Fatalf("expected 2 powershell calls, got %v", *cmds)
		}
		restartCmd := (*cmds)[1]
		if restartCmd.name != "powershell.exe" {
			t.Errorf("restart command = %q, want powershell.exe", restartCmd.name)
		}
		joined := strings.Join(restartCmd.args, " ")
		for _, want := range []string{
			"-NoProfile",
			"-NonInteractive",
			"$ErrorActionPreference = 'Stop'",
			"Get-CimInstance Win32_Process",
			"Name = 'h8c.exe' AND ProcessId <> 9876",
			"Stop-ScheduledTask -TaskName $taskName;",
			"State -ne 'Running'",
			"Start-ScheduledTask -TaskName $taskName",
		} {
			if !strings.Contains(joined, want) {
				t.Errorf("windows restart command missing %q:\n%s", want, joined)
			}
		}
		if strings.Contains(joined, "Get-Process -Name h8c") {
			t.Errorf("restart command must not blindly kill all h8c processes (such as h8c mcp):\n%s", joined)
		}
		if strings.Contains(joined, "Stop-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue") {
			t.Errorf("Stop-ScheduledTask must not silence errors:\n%s", joined)
		}
		if strings.Contains(joined, "h8c up") {
			t.Errorf("restart command must never spawn h8c up: %s", joined)
		}
	})

	t.Run("Ready scheduled task with manually running node falls through to manual reminder", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c.exe", "MZ-old")
		u, cmds := newTestUpdater(t, srv, "windows", "amd64", "v0.1.0", "", execPath)
		u.CheckRunning = func(context.Context) (bool, error) { return true, nil }
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			return fmt.Sprintf("State=Ready\nAction=conhost.exe --headless cmd.exe /d /c \"\"%s\" up\"\n", execPath), "", nil
		}

		res, err := u.Run(context.Background(), Options{})
		if err != nil {
			t.Fatalf("update failed: %v", err)
		}
		if res.ServiceAction != "manual" || len(*cmds) != 1 || len(res.Notes) == 0 {
			t.Fatalf("expected manual reminder without touching Ready task; res=%+v cmds=%v", res, *cmds)
		}
	})

	t.Run("windows up-process command-line matcher excludes mcp and CLI subcommands", func(t *testing.T) {
		re := regexp.MustCompile(`^(?:"[^"]*"|\S+)(?:\s+--?data-dir(?:=|\s+)(?:"[^"]*"|\S+))*\s+up(?:\s|$)`)
		matchCases := []string{
			`"C:\Users\alice\bin\h8c.exe" up --wake-cli "C:\Users\alice\bin\wake-cli.exe"`,
			`C:\Users\alice\bin\h8c.exe up`,
			`"C:\Users\alice\bin\h8c.exe" --data-dir "C:\Users\alice\AppData\Roaming\hebi8xc" up --archive`,
			`"C:\Users\alice\bin\h8c.exe" --data-dir=C:\data up`,
		}
		for _, cl := range matchCases {
			if !re.MatchString(cl) {
				t.Errorf("expected match for %q", cl)
			}
		}
		noMatchCases := []string{
			`"C:\Users\alice\bin\h8c.exe" mcp`,
			`"C:\Users\alice\bin\h8c.exe" update`,
			`"C:\Users\alice\bin\h8c.exe" search up`,
			`"C:\Users\alice\bin\h8c.exe" sessions up`,
			`"C:\Users\alice\bin\h8c.exe" show desk/up`,
		}
		for _, cl := range noMatchCases {
			if re.MatchString(cl) {
				t.Errorf("unexpected match for non-daemon command line %q", cl)
			}
		}
		if got := psSingleQuote(`C:\Alice's` + "\u2019" + `Bin\h8c.exe`); got != `'C:\Alice''s`+"\u2019\u2019"+`Bin\h8c.exe'` {
			t.Errorf("psSingleQuote = %q", got)
		}
	})

	t.Run("locked stale .old falls back to .old.<pid>", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c.exe", "MZ-old")
		staleOld := execPath + ".old"
		if err := os.WriteFile(staleOld, []byte("locked-older"), 0o644); err != nil {
			t.Fatal(err)
		}

		u, _ := newTestUpdater(t, srv, "windows", "amd64", "v0.1.0", "", execPath)
		u.GetPID = func() int { return 7777 }
		u.RunCmd = func(context.Context, string, ...string) (string, string, error) {
			return "", "", errors.New("no task")
		}
		var renamedTo []string
		u.Remove = func(p string) error {
			if p == staleOld {
				return errors.New("access denied: locked by older process")
			}
			return os.Remove(p)
		}
		u.Rename = func(oldp, newp string) error {
			renamedTo = append(renamedTo, newp)
			return os.Rename(oldp, newp)
		}

		if _, err := u.Run(context.Background(), Options{NoRestart: true}); err != nil {
			t.Fatalf("update failed: %v", err)
		}
		wantFallback := execPath + ".old.7777"
		if len(renamedTo) < 2 || renamedTo[0] != wantFallback || renamedTo[1] != execPath {
			t.Errorf("renames = %v, want [%s, %s]", renamedTo, wantFallback, execPath)
		}
		if got, _ := os.ReadFile(execPath); !bytes.Equal(got, newExe) {
			t.Errorf("new exe = %q, want %q", got, newExe)
		}
	})

	t.Run("second rename failure rolls back original exe", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c.exe", "MZ-original")
		u, _ := newTestUpdater(t, srv, "windows", "amd64", "v0.1.0", "", execPath)
		renameCalls := 0
		u.Rename = func(oldp, newp string) error {
			renameCalls++
			if renameCalls == 2 {
				return errors.New("simulated install rename failure")
			}
			return os.Rename(oldp, newp)
		}

		_, err := u.Run(context.Background(), Options{NoRestart: true})
		if err == nil || !strings.Contains(err.Error(), "simulated install rename failure") {
			t.Fatalf("err = %v, want simulated rename failure", err)
		}
		// Original binary must be rolled back intact and no staged file left behind.
		if got, err := os.ReadFile(execPath); err != nil || string(got) != "MZ-original" {
			t.Fatalf("after rollback execPath = (%q, %v), want MZ-original", string(got), err)
		}
		entries, _ := os.ReadDir(dir)
		if len(entries) != 1 || entries[0].Name() != "h8c.exe" {
			t.Errorf("unexpected leftover files after rollback: %v", entries)
		}
	})

	t.Run("windows scheduled task pointing elsewhere warns and skips", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c.exe", "MZ-old")
		u, cmds := newTestUpdater(t, srv, "windows", "amd64", "v0.1.0", "", execPath)
		u.CheckRunning = func(context.Context) (bool, error) { return true, nil }
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			return "State=Running\nAction=conhost.exe --headless cmd.exe /d /c \"\"D:\\other\\h8c.exe\" up\"\n", "", nil
		}

		res, err := u.Run(context.Background(), Options{})
		if err != nil {
			t.Fatalf("update failed: %v", err)
		}
		if res.ServiceAction != "skipped" || len(*cmds) != 1 || len(res.Warnings) == 0 {
			t.Fatalf("expected skipped with warning and no restart call; got res=%+v cmds=%v", res, *cmds)
		}
	})
}

func TestParseCodeSignOutput(t *testing.T) {
	adhoc := `Executable=/Users/alice/.local/bin/h8c
Identifier=h8c
Format=Mach-O thin (arm64)
Signature=adhoc
TeamIdentifier=not set
`
	gotAdHoc := ParseCodeSignOutput(adhoc)
	if !gotAdHoc.AdHoc || gotAdHoc.Authority != "" || gotAdHoc.Identifier != "h8c" || gotAdHoc.TeamIdentifier != "" {
		t.Errorf("ParseCodeSignOutput(adhoc) = %+v", gotAdHoc)
	}

	chain := `Executable=/Users/alice/.local/bin/h8c
Identifier=io.github.hebi8.h8c
Format=Mach-O thin (arm64)
Signature size=1688
Authority=alice local signing
Authority=Alice Intermediate CA
Authority=Alice Root CA
TeamIdentifier=Not Set
`
	gotChain := ParseCodeSignOutput(chain)
	if gotChain.AdHoc || !gotChain.Signed || gotChain.Authority != "alice local signing" || gotChain.Identifier != "io.github.hebi8.h8c" || gotChain.TeamIdentifier != "" {
		t.Errorf("ParseCodeSignOutput(chain) = %+v", gotChain)
	}

	devID := `Executable=/Users/alice/.local/bin/h8c
Identifier=io.github.hebi8.h8c
Format=Mach-O thin (arm64)
Signature size=9056
Authority=Developer ID Application: Example Org (TEAM123456)
Authority=Developer ID Certification Authority
Authority=Apple Root CA
TeamIdentifier=TEAM123456
`
	gotDevID := ParseCodeSignOutput(devID)
	if gotDevID.AdHoc || !gotDevID.Signed || gotDevID.Authority != "Developer ID Application: Example Org (TEAM123456)" ||
		gotDevID.Identifier != "io.github.hebi8.h8c" || gotDevID.TeamIdentifier != "TEAM123456" {
		t.Errorf("ParseCodeSignOutput(devID) = %+v", gotDevID)
	}

	emptyTeam := ParseCodeSignOutput("Identifier=io.github.hebi8.h8c\nAuthority=alice local signing\nTeamIdentifier=\n")
	if emptyTeam.TeamIdentifier != "" {
		t.Errorf("ParseCodeSignOutput(emptyTeam).TeamIdentifier = %q, want empty", emptyTeam.TeamIdentifier)
	}
}

func TestParseDesignatedRequirement(t *testing.T) {
	selfSignedReq := `identifier "io.github.hebi8.h8c" and certificate leaf = H"0123456789abcdef0123456789abcdef01234567"`
	devIDReq := `anchor apple generic and identifier "io.github.hebi8.h8c" and (certificate leaf[field.1.2.840.113635.100.6.1.9] /* exists */ or certificate 1[field.1.2.840.113635.100.6.2.6] /* exists */ and certificate leaf[field.1.2.840.113635.100.6.1.13] /* exists */ and certificate leaf[subject.OU] = "ABCDE12345")`

	cases := []struct {
		name   string
		stdout string
		stderr string
		want   string
	}{
		{
			name:   "self-signed requirement on stdout with Executable on stderr",
			stdout: "designated => " + selfSignedReq + "\n",
			stderr: "Executable=/Users/alice/.local/bin/h8c\n",
			want:   selfSignedReq,
		},
		{
			name:   "Apple Developer ID requirement",
			stdout: "designated => " + devIDReq + "\n",
			stderr: "Executable=/Users/alice/.local/bin/h8c\n",
			want:   devIDReq,
		},
		{
			name: "multiline output ignores comments and other requirement types",
			stdout: strings.Join([]string{
				`# designated => identifier "ignored"`,
				`host => identifier "com.apple.launchd"`,
				`guest => identifier "io.github.hebi8.guest"`,
				"designated => \t" + selfSignedReq + "  \r",
				`library => identifier "io.github.hebi8.lib"`,
			}, "\n"),
			stderr: "Executable=/Users/alice/.local/bin/h8c\n",
			want:   selfSignedReq,
		},
		{
			name:   "implicit # designated => fallback when explicit absent",
			stdout: "# designated => " + selfSignedReq + "\n",
			stderr: "Executable=/Users/alice/.local/bin/h8c\n",
			want:   selfSignedReq,
		},
		{
			name:   "requirement written to stderr fallback",
			stdout: "",
			stderr: "Executable=/Users/alice/.local/bin/h8c\ndesignated => " + selfSignedReq + "\n",
			want:   selfSignedReq,
		},
		{
			name:   "unsigned binary output",
			stdout: "",
			stderr: "/Users/alice/.local/bin/h8c: code object is not signed at all\n",
			want:   "",
		},
		{
			name:   "empty designated line",
			stdout: "designated =>   \n",
			stderr: "Executable=/Users/alice/.local/bin/h8c\n",
			want:   "",
		},
		{
			name:   "empty streams",
			stdout: "",
			stderr: "",
			want:   "",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ParseDesignatedRequirement(tc.stdout, tc.stderr); got != tc.want {
				t.Errorf("ParseDesignatedRequirement() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestDarwinCodeSignPreservationOverrideAndAbort(t *testing.T) {
	srv := newFakeReleaseServer(t)
	newBin := []byte("macho-new-v0.2.0")
	archive := makeTarGz(t, []tarEntry{{name: "h8c", body: newBin}})
	srv.addRelease("v0.2.0", "darwin", "arm64", archive, nil, false, false)

	const testReq = `identifier "io.github.hebi8.h8c" and certificate leaf = H"0123456789abcdef0123456789abcdef01234567"`

	t.Run("pre-signed CI archive satisfies designated requirement without local signing", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "macho-old-v0.1.0")
		u, cmds := newTestUpdater(t, srv, "darwin", "arm64", "v0.1.0", "", execPath)

		var sawOldBeforeVerify bool
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			if name == "codesign" && len(args) >= 2 && args[0] == "-dvvv" {
				return "", "Identifier=io.github.hebi8.h8c\nSignature size=1688\nAuthority=alice local signing\n", nil
			}
			if name == "codesign" && len(args) == 3 && args[0] == "-d" && args[1] == "-r-" {
				// Real macOS codesign -d -r- writes Executable= to stderr and designated => to stdout.
				return "designated => " + testReq + "\n", "Executable=" + execPath + "\n", nil
			}
			if name == "codesign" && len(args) == 3 && args[0] == "--verify" {
				cur, _ := os.ReadFile(execPath)
				sawOldBeforeVerify = string(cur) == "macho-old-v0.1.0"
				staged := args[2]
				if staged == execPath {
					t.Errorf("codesign --verify ran on execPath instead of staged temp file")
				}
				if _, err := os.Stat(staged); err != nil {
					t.Errorf("staged file missing during codesign --verify: %v", err)
				}
				return "", "", nil
			}
			return "", "", fmt.Errorf("unexpected command: %s %v", name, args)
		}

		res, err := u.Run(context.Background(), Options{NoRestart: true})
		if err != nil {
			t.Fatalf("darwin pre-signed update failed: %v", err)
		}
		if !sawOldBeforeVerify {
			t.Error("expected execPath to remain untouched until after codesign --verify succeeded")
		}
		if !res.Updated || !res.CodeSigned || res.CodeSignIdentity != "alice local signing" {
			t.Fatalf("unexpected result: %+v", res)
		}
		if len(*cmds) != 3 {
			t.Fatalf("expected 3 codesign calls (-dvvv, -d -r-, --verify), got %v", *cmds)
		}
		if !reflect.DeepEqual((*cmds)[1], recordedCmd{name: "codesign", args: []string{"-d", "-r-", execPath}}) {
			t.Errorf("second cmd = %v", (*cmds)[1])
		}
		if (*cmds)[2].name != "codesign" || (*cmds)[2].args[0] != "--verify" || (*cmds)[2].args[1] != "-R="+testReq {
			t.Errorf("verify cmd = %v, want --verify -R=%s <staged>", (*cmds)[2], testReq)
		}
		for _, c := range *cmds {
			if len(c.args) > 0 && c.args[0] == "--force" {
				t.Errorf("unexpected local codesign --force --sign call: %v", c)
			}
		}
		if got, _ := os.ReadFile(execPath); !bytes.Equal(got, newBin) {
			t.Errorf("execPath content = %q, want %q", got, newBin)
		}
	})

	t.Run("mismatched archive falls back to local keychain signing before swap", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "macho-old-v0.1.0")
		u, cmds := newTestUpdater(t, srv, "darwin", "arm64", "v0.1.0", "", execPath)

		var sawOldBeforeSign, signedStaged bool
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			if name == "codesign" && len(args) >= 2 && args[0] == "-dvvv" {
				// Details are on stderr, matching real macOS codesign.
				return "", "Identifier=io.github.hebi8.h8c\nSignature size=1688\nAuthority=alice local signing\nAuthority=Alice Root\n", nil
			}
			if name == "codesign" && len(args) == 3 && args[0] == "-d" && args[1] == "-r-" {
				return "designated => " + testReq + "\n", "Executable=" + execPath + "\n", nil
			}
			if name == "codesign" && len(args) == 3 && args[0] == "--verify" {
				if signedStaged {
					return "", "", nil
				}
				return "", "test-requirement: code failed to satisfy specified code requirement(s)\n", errors.New("exit status 3")
			}
			if name == "codesign" && len(args) >= 6 && args[0] == "--force" {
				// Confirm execPath is still the old binary while stagedPath is being signed.
				cur, _ := os.ReadFile(execPath)
				sawOldBeforeSign = string(cur) == "macho-old-v0.1.0"
				staged := args[len(args)-1]
				if staged == execPath {
					t.Errorf("codesign ran on execPath instead of staged temp file")
				}
				if _, err := os.Stat(staged); err != nil {
					t.Errorf("staged file missing during codesign: %v", err)
				}
				signedStaged = true
				return "", "", nil
			}
			return "", "", errors.New("not loaded")
		}

		res, err := u.Run(context.Background(), Options{NoRestart: true})
		if err != nil {
			t.Fatalf("darwin update failed: %v", err)
		}
		if !sawOldBeforeSign {
			t.Error("expected execPath to remain untouched until after codesign succeeded")
		}
		if !res.Updated || !res.CodeSigned || res.CodeSignIdentity != "alice local signing" {
			t.Fatalf("unexpected result: %+v", res)
		}
		if len(*cmds) != 6 {
			t.Fatalf("expected 6 codesign calls (-dvvv exec, -d -r-, --verify, -dvvv staged, --force, --verify), got %v", *cmds)
		}
		wantSignPrefix := []string{"--force", "--sign", "alice local signing", "--identifier", "io.github.hebi8.h8c"}
		if !reflect.DeepEqual((*cmds)[4].args[:5], wantSignPrefix) {
			t.Errorf("codesign args = %v, want prefix %v", (*cmds)[4].args, wantSignPrefix)
		}
		if got, _ := os.ReadFile(execPath); !bytes.Equal(got, newBin) {
			t.Errorf("execPath content = %q, want %q", got, newBin)
		}
	})

	t.Run("fallback signing with mismatched same-named cert aborts before swap", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "macho-original-tcc-granted")
		u, _ := newTestUpdater(t, srv, "darwin", "arm64", "v0.1.0", "", execPath)
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			if name == "codesign" && args[0] == "-dvvv" {
				return "", "Identifier=io.github.hebi8.h8c\nAuthority=alice local signing\n", nil
			}
			if name == "codesign" && len(args) == 3 && args[0] == "-d" && args[1] == "-r-" {
				return "designated => " + testReq + "\n", "Executable=" + execPath + "\n", nil
			}
			if name == "codesign" && len(args) == 3 && args[0] == "--verify" {
				return "", "test-requirement: code failed to satisfy specified code requirement(s)\n", errors.New("exit status 3")
			}
			if name == "codesign" && args[0] == "--force" {
				return "", "", nil
			}
			return "", "", errors.New("unexpected command")
		}
		_, err := u.Run(context.Background(), Options{NoRestart: true})
		if err == nil || !strings.Contains(err.Error(), "verifying re-signed binary") {
			t.Fatalf("err = %v, want post-sign verification error", err)
		}
		if got, _ := os.ReadFile(execPath); string(got) != "macho-original-tcc-granted" {
			t.Errorf("original binary was clobbered after mismatched cert signing: %q", string(got))
		}
	})

	t.Run("mismatched archive aborts before swap when local keychain lacks signing key", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "macho-original-tcc-granted")
		u, cmds := newTestUpdater(t, srv, "darwin", "arm64", "v0.1.0", "", execPath)
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			if name == "codesign" && args[0] == "-dvvv" {
				return "", "Identifier=io.github.hebi8.h8c\nAuthority=alice local signing\n", nil
			}
			if name == "codesign" && len(args) == 3 && args[0] == "-d" && args[1] == "-r-" {
				return "designated => " + testReq + "\n", "Executable=" + execPath + "\n", nil
			}
			if name == "codesign" && len(args) == 3 && args[0] == "--verify" {
				return "", "code object is not signed at all\n", errors.New("exit status 1")
			}
			if name == "codesign" && args[0] == "--force" {
				return "", "alice local signing: no identity found\n", errors.New("exit status 1")
			}
			return "", "", errors.New("unexpected command")
		}
		_, err := u.Run(context.Background(), Options{NoRestart: true})
		if err == nil || !strings.Contains(err.Error(), "no identity found") {
			t.Fatalf("err = %v, want no identity found error", err)
		}
		if len(*cmds) != 5 {
			t.Fatalf("expected 5 codesign calls (-dvvv exec, -d -r-, --verify, -dvvv staged, --force), got %v", *cmds)
		}
		if got, _ := os.ReadFile(execPath); string(got) != "macho-original-tcc-granted" {
			t.Errorf("original binary was clobbered after fallback signing failure: %q", string(got))
		}
		if entries, _ := os.ReadDir(dir); len(entries) != 1 || entries[0].Name() != "h8c" {
			t.Errorf("staged temp file not cleaned up after fallback signing failure: %v", entries)
		}
	})

	t.Run("defaults missing Identifier to io.github.hebi8.h8c when requirement absent", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "macho-old")
		u, cmds := newTestUpdater(t, srv, "darwin", "arm64", "v0.1.0", "", execPath)
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			if name == "codesign" && args[0] == "-dvvv" {
				return "", "Authority=alice local signing\n", nil
			}
			return "", "", nil
		}
		if _, err := u.Run(context.Background(), Options{NoRestart: true}); err != nil {
			t.Fatal(err)
		}
		if len(*cmds) != 5 {
			t.Fatalf("expected 5 codesign calls (-dvvv exec, -d -r-, -dvvv staged, --force, --verify --strict), got %v", *cmds)
		}
		if (*cmds)[3].args[4] != DefaultCodeSignIdentifier {
			t.Errorf("identifier = %q, want %q", (*cmds)[3].args[4], DefaultCodeSignIdentifier)
		}
		if !reflect.DeepEqual((*cmds)[4].args[:2], []string{"--verify", "--strict"}) {
			t.Errorf("verify args = %v, want [--verify --strict <staged>]", (*cmds)[4].args)
		}
	})

	t.Run("ad-hoc signature skips re-signing when staged is also ad-hoc", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "macho-old")
		u, cmds := newTestUpdater(t, srv, "darwin", "arm64", "v0.1.0", "", execPath)
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			if name == "codesign" && args[0] == "-dvvv" {
				return "", "Identifier=h8c\nSignature=adhoc\n", nil
			}
			return "", "", errors.New("unexpected command")
		}
		res, err := u.Run(context.Background(), Options{NoRestart: true})
		if err != nil {
			t.Fatal(err)
		}
		if res.CodeSigned || len(*cmds) != 2 {
			t.Fatalf("expected inspect calls for exec and staged with CodeSigned=false, got res=%+v cmds=%v", res, *cmds)
		}
	})

	t.Run("developer id preservation and migration matrix", func(t *testing.T) {
		const (
			adhocSig   = "Identifier=h8c\nSignature=adhoc\nTeamIdentifier=not set\n"
			selfSigned = "Identifier=io.github.hebi8.h8c\nSignature size=1688\nAuthority=hebi8xc local signing\nTeamIdentifier=not set\n"
			selfCustom = "Identifier=com.alice.custom.h8c\nSignature size=1688\nAuthority=hebi8xc local signing\nTeamIdentifier=not set\n"
			devIDTeamA = "Identifier=io.github.hebi8.h8c\nSignature size=9056\nAuthority=Developer ID Application: Example Org (TEAM123456)\nAuthority=Developer ID Certification Authority\nTeamIdentifier=TEAM123456\n"
			devIDTeamB = "Identifier=io.github.hebi8.h8c\nSignature size=9056\nAuthority=Developer ID Application: Other Org (OTHER99999)\nAuthority=Developer ID Certification Authority\nTeamIdentifier=OTHER99999\n"
			devIDBadID = "Identifier=com.other.tool\nSignature size=9056\nAuthority=Developer ID Application: Example Org (TEAM123456)\nTeamIdentifier=TEAM123456\n"
			devIDReqA  = `anchor apple generic and identifier "io.github.hebi8.h8c" and certificate leaf[subject.OU] = "TEAM123456"`
			selfReq    = `identifier "io.github.hebi8.h8c" and certificate leaf = H"0123456789abcdef0123456789abcdef01234567"`
			devIDAuthA = "Developer ID Application: Example Org (TEAM123456)"
		)

		cases := []struct {
			name            string
			installedSig    string // empty means unsigned ("code object is not signed at all")
			installedReq    string
			stagedSig       string // empty means unsigned
			strictVerifyErr error
			reqVerifyPasses bool
			signErr         error
			wantErr         string
			wantUpdated     bool
			wantCodeSigned  bool
			wantIdentity    string
			wantSignCalled  bool
			wantStrictCheck bool
		}{
			{
				name:            "ad-hoc installed + valid Developer ID staged preserves signature",
				installedSig:    adhocSig,
				stagedSig:       devIDTeamA,
				wantUpdated:     true,
				wantCodeSigned:  true,
				wantIdentity:    devIDAuthA,
				wantStrictCheck: true,
			},
			{
				name:            "unsigned installed + valid Developer ID staged preserves signature",
				installedSig:    "",
				stagedSig:       devIDTeamA,
				wantUpdated:     true,
				wantCodeSigned:  true,
				wantIdentity:    devIDAuthA,
				wantStrictCheck: true,
			},
			{
				name:            "ad-hoc installed + corrupt Developer ID staged aborts without replacing",
				installedSig:    adhocSig,
				stagedSig:       devIDTeamA,
				strictVerifyErr: errors.New("invalid signature"),
				wantErr:         "verifying pre-signed release binary",
				wantStrictCheck: true,
			},
			{
				name:            "ad-hoc installed + Developer ID staged with unexpected identifier aborts",
				installedSig:    adhocSig,
				stagedSig:       devIDBadID,
				wantErr:         "unexpected identifier",
				wantStrictCheck: true,
			},
			{
				name:            "legacy self-signed installed + valid Developer ID staged migrates without re-signing",
				installedSig:    selfSigned,
				installedReq:    selfReq,
				stagedSig:       devIDTeamA,
				wantUpdated:     true,
				wantCodeSigned:  true,
				wantIdentity:    devIDAuthA,
				wantStrictCheck: true,
			},
			{
				name:            "legacy self-signed with custom identifier + valid Developer ID staged migrates without re-signing",
				installedSig:    selfCustom,
				installedReq:    selfReq,
				stagedSig:       devIDTeamA,
				wantUpdated:     true,
				wantCodeSigned:  true,
				wantIdentity:    devIDAuthA,
				wantStrictCheck: true,
			},
			{
				name:            "legacy self-signed installed + corrupt Developer ID staged aborts without re-signing",
				installedSig:    selfSigned,
				installedReq:    selfReq,
				stagedSig:       devIDTeamA,
				strictVerifyErr: errors.New("modified code directory"),
				wantErr:         "verifying pre-signed release binary",
				wantStrictCheck: true,
			},
			{
				name:            "Developer ID installed + same TeamIdentifier staged satisfies existing requirement",
				installedSig:    devIDTeamA,
				installedReq:    devIDReqA,
				stagedSig:       devIDTeamA,
				reqVerifyPasses: true,
				wantUpdated:     true,
				wantCodeSigned:  true,
				wantIdentity:    devIDAuthA,
			},
			{
				name:           "Developer ID installed + mismatched different TeamIdentifier staged does not bypass existingReq",
				installedSig:   devIDTeamA,
				installedReq:   devIDReqA,
				stagedSig:      devIDTeamB,
				signErr:        errors.New("no identity found"),
				wantErr:        "no identity found",
				wantSignCalled: true,
			},
			{
				name:           "Developer ID installed + mismatched different TeamIdentifier staged fails post-sign verification",
				installedSig:   devIDTeamA,
				installedReq:   devIDReqA,
				stagedSig:      devIDTeamB,
				wantErr:        "verifying re-signed binary against existing designated requirement",
				wantSignCalled: true,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				execPath := writeFakeBinary(t, dir, "h8c", "macho-original")
				resolvedExec := execPath
				if r, err := filepath.EvalSymlinks(execPath); err == nil {
					resolvedExec = r
				}
				u, cmds := newTestUpdater(t, srv, "darwin", "arm64", "v0.1.0", "", execPath)

				var sawSign, sawStrict bool
				u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
					*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
					if name != "codesign" || len(args) == 0 {
						return "", "", fmt.Errorf("unexpected command: %s %v", name, args)
					}
					switch args[0] {
					case "-dvvv":
						target := args[len(args)-1]
						sig := tc.stagedSig
						if target == execPath || target == resolvedExec {
							sig = tc.installedSig
						}
						if sig == "" {
							return "", target + ": code object is not signed at all\n", errors.New("exit status 1")
						}
						return "", sig, nil
					case "-d":
						return "designated => " + tc.installedReq + "\n", "Executable=" + resolvedExec + "\n", nil
					case "--verify":
						target := args[len(args)-1]
						if target == execPath || target == resolvedExec {
							t.Errorf("codesign --verify ran on execPath instead of staged binary")
						}
						if cur, _ := os.ReadFile(execPath); string(cur) != "macho-original" {
							t.Errorf("execPath was modified before codesign --verify completed")
						}
						if len(args) == 3 && args[1] == "--strict" {
							sawStrict = true
							if tc.strictVerifyErr != nil {
								return "", tc.strictVerifyErr.Error(), tc.strictVerifyErr
							}
							return "", "", nil
						}
						if len(args) == 3 && strings.HasPrefix(args[1], "-R=") {
							if tc.reqVerifyPasses {
								return "", "", nil
							}
							return "", "test-requirement: code failed to satisfy specified code requirement(s)\n", errors.New("exit status 3")
						}
						return "", "", fmt.Errorf("unexpected verify args: %v", args)
					case "--force":
						sawSign = true
						if tc.signErr != nil {
							return "", tc.signErr.Error(), tc.signErr
						}
						return "", "", nil
					default:
						return "", "", fmt.Errorf("unexpected codesign args: %v", args)
					}
				}

				res, err := u.Run(context.Background(), Options{NoRestart: true})
				if tc.wantErr != "" {
					if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
						t.Fatalf("err = %v, want substring %q (cmds=%v)", err, tc.wantErr, *cmds)
					}
					if got, _ := os.ReadFile(execPath); string(got) != "macho-original" {
						t.Errorf("original binary was modified on error: %q", string(got))
					}
					if entries, _ := os.ReadDir(dir); len(entries) != 1 || entries[0].Name() != "h8c" {
						t.Errorf("staged file leaked after error: %v", entries)
					}
				} else {
					if err != nil {
						t.Fatalf("unexpected error: %v (cmds=%v)", err, *cmds)
					}
					if res.Updated != tc.wantUpdated || res.CodeSigned != tc.wantCodeSigned || res.CodeSignIdentity != tc.wantIdentity {
						t.Fatalf("res = %+v, want Updated=%v CodeSigned=%v CodeSignIdentity=%q",
							res, tc.wantUpdated, tc.wantCodeSigned, tc.wantIdentity)
					}
					if got, _ := os.ReadFile(execPath); !bytes.Equal(got, newBin) {
						t.Errorf("execPath content = %q, want %q", got, newBin)
					}
				}
				if sawSign != tc.wantSignCalled {
					t.Errorf("sawSign = %v, want %v (cmds=%v)", sawSign, tc.wantSignCalled, *cmds)
				}
				if sawStrict != tc.wantStrictCheck {
					t.Errorf("sawStrict = %v, want %v (cmds=%v)", sawStrict, tc.wantStrictCheck, *cmds)
				}
			})
		}
	})

	t.Run("--codesign override forces local signing and preserves custom certificate Identifier", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "macho-old")
		u, cmds := newTestUpdater(t, srv, "darwin", "arm64", "v0.1.0", "", execPath)
		var sawOldBeforeVerify bool
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			if name == "codesign" && args[0] == "-dvvv" {
				return "", "Identifier=com.alice.custom.h8c\nSignature size=1688\nAuthority=alice old cert\n", nil
			}
			if name == "codesign" && args[0] == "--force" {
				return "", "", nil
			}
			if name == "codesign" && len(args) == 3 && args[0] == "--verify" && args[1] == "--strict" {
				cur, _ := os.ReadFile(execPath)
				sawOldBeforeVerify = string(cur) == "macho-old"
				return "", "", nil
			}
			return "", "", fmt.Errorf("unexpected command: %s %v", name, args)
		}
		res, err := u.Run(context.Background(), Options{NoRestart: true, CodeSignIdentity: "alice custom cert"})
		if err != nil {
			t.Fatal(err)
		}
		if !sawOldBeforeVerify {
			t.Error("expected execPath to remain untouched until after strict codesign --verify succeeded")
		}
		if !res.CodeSigned || res.CodeSignIdentity != "alice custom cert" || len(*cmds) != 3 {
			t.Fatalf("unexpected res=%+v cmds=%v", res, *cmds)
		}
		wantPrefix := []string{"--force", "--sign", "alice custom cert", "--identifier", "com.alice.custom.h8c"}
		if !reflect.DeepEqual((*cmds)[1].args[:5], wantPrefix) {
			t.Errorf("args = %v, want prefix %v", (*cmds)[1].args, wantPrefix)
		}
		if !reflect.DeepEqual((*cmds)[2].args[:2], []string{"--verify", "--strict"}) {
			t.Errorf("verify args = %v, want [--verify --strict <staged>]", (*cmds)[2].args)
		}
	})

	t.Run("--codesign override uses default identifier on ad-hoc or unsigned binaries", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			stderr string
			err    error
		}{
			{"ad-hoc", "Identifier=h8c\nSignature=adhoc\n", nil},
			{"unsigned", "code object is not signed at all\n", errors.New("exit status 1")},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				execPath := writeFakeBinary(t, dir, "h8c", "macho-old")
				u, cmds := newTestUpdater(t, srv, "darwin", "arm64", "v0.1.0", "", execPath)
				u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
					*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
					if name == "codesign" && args[0] == "-dvvv" {
						return "", tc.stderr, tc.err
					}
					return "", "", nil
				}
				res, err := u.Run(context.Background(), Options{NoRestart: true, CodeSignIdentity: "alice local signing"})
				if err != nil {
					t.Fatal(err)
				}
				if !res.CodeSigned || res.CodeSignIdentity != "alice local signing" || len(*cmds) != 3 {
					t.Fatalf("unexpected res=%+v cmds=%v", res, *cmds)
				}
				wantPrefix := []string{"--force", "--sign", "alice local signing", "--identifier", DefaultCodeSignIdentifier}
				if !reflect.DeepEqual((*cmds)[1].args[:5], wantPrefix) {
					t.Errorf("args = %v, want prefix %v", (*cmds)[1].args, wantPrefix)
				}
				if !reflect.DeepEqual((*cmds)[2].args[:2], []string{"--verify", "--strict"}) {
					t.Errorf("verify args = %v, want [--verify --strict <staged>]", (*cmds)[2].args)
				}
			})
		}
	})

	t.Run("strict post-sign verification failure aborts swap when existingReq is absent", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			override string
		}{
			{"explicit --codesign override", "alice custom cert"},
			{"fallback re-sign without designated requirement", ""},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				execPath := writeFakeBinary(t, dir, "h8c", "macho-original-intact")
				u, cmds := newTestUpdater(t, srv, "darwin", "arm64", "v0.1.0", "", execPath)
				u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
					*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
					if name != "codesign" || len(args) == 0 {
						return "", "", fmt.Errorf("unexpected command: %s %v", name, args)
					}
					switch args[0] {
					case "-dvvv":
						return "", "Identifier=io.github.hebi8.h8c\nAuthority=alice local signing\n", nil
					case "-d":
						return "", "", nil
					case "--force":
						return "", "", nil
					case "--verify":
						if len(args) == 3 && args[1] == "--strict" {
							return "", "invalid signature (code or signature have been modified)\n", errors.New("exit status 1")
						}
						return "", "", fmt.Errorf("unexpected verify args: %v", args)
					default:
						return "", "", fmt.Errorf("unexpected codesign args: %v", args)
					}
				}

				res, err := u.Run(context.Background(), Options{NoRestart: true, CodeSignIdentity: tc.override})
				if err == nil || !strings.Contains(err.Error(), "verifying re-signed binary") {
					t.Fatalf("err = %v, want strict post-sign verification error (cmds=%v)", err, *cmds)
				}
				if res.Updated {
					t.Fatalf("expected Updated=false on strict verification failure, got %+v", res)
				}
				if got, _ := os.ReadFile(execPath); string(got) != "macho-original-intact" {
					t.Errorf("original binary was clobbered after strict verification failure: %q", string(got))
				}
				if entries, _ := os.ReadDir(dir); len(entries) != 1 || entries[0].Name() != "h8c" {
					t.Errorf("staged temp file leaked after strict verification failure: %v", entries)
				}
			})
		}
	})

	t.Run("codesign failure aborts swap and leaves original binary intact", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "macho-original-tcc-granted")
		u, _ := newTestUpdater(t, srv, "darwin", "arm64", "v0.1.0", "", execPath)
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			if name == "codesign" && args[0] == "-dvvv" {
				return "", "Identifier=io.github.hebi8.h8c\nAuthority=alice local signing\n", nil
			}
			return "", "errSecInternalComponent: keychain locked", errors.New("exit status 1")
		}
		_, err := u.Run(context.Background(), Options{NoRestart: true})
		if err == nil || !strings.Contains(err.Error(), "keychain locked") {
			t.Fatalf("err = %v, want keychain locked error", err)
		}
		if got, _ := os.ReadFile(execPath); string(got) != "macho-original-tcc-granted" {
			t.Errorf("original binary was clobbered after codesign failure: %q", string(got))
		}
		if entries, _ := os.ReadDir(dir); len(entries) != 1 || entries[0].Name() != "h8c" {
			t.Errorf("staged temp file not cleaned up after codesign failure: %v", entries)
		}
	})

	t.Run("--codesign rejected on non-darwin", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "old")
		u, _ := newTestUpdater(t, srv, "linux", "amd64", "v0.1.0", "", execPath)
		if _, err := u.Run(context.Background(), Options{CodeSignIdentity: "alice"}); err == nil || !strings.Contains(err.Error(), "only supported on macOS") {
			t.Fatalf("err = %v, want macOS-only error", err)
		}
	})
}

func TestServiceRestartMatrix(t *testing.T) {
	srv := newFakeReleaseServer(t)
	linArc := makeTarGz(t, []tarEntry{{name: "h8c", body: []byte("lin-v0.2.0")}})
	darArc := makeTarGz(t, []tarEntry{{name: "h8c", body: []byte("dar-v0.2.0")}})
	srv.addRelease("v0.2.0", "linux", "amd64", linArc, nil, false, false)
	// Attach darwin asset to the same release.
	srv.files["v0.2.0/h8c_v0.2.0_darwin_arm64.tar.gz"] = darArc
	srv.files["v0.2.0/checksums.txt"] = []byte(fmt.Sprintf("%s  h8c_v0.2.0_linux_amd64.tar.gz\n%s  h8c_v0.2.0_darwin_arm64.tar.gz\n",
		sha256Hex(linArc), sha256Hex(darArc)))
	srv.latest.Assets = append(srv.latest.Assets, Asset{
		Name:               "h8c_v0.2.0_darwin_arm64.tar.gz",
		BrowserDownloadURL: srv.server.URL + "/download/v0.2.0/h8c_v0.2.0_darwin_arm64.tar.gz",
		Size:               int64(len(darArc)),
	})

	t.Run("linux matching ExecStart restarts user service", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "old")
		linkPath := filepath.Join(dir, "h8c-link")
		if runtime.GOOS != "windows" {
			if err := os.Symlink(execPath, linkPath); err != nil {
				t.Fatal(err)
			}
		} else {
			linkPath = execPath
		}
		u, cmds := newTestUpdater(t, srv, "linux", "amd64", "v0.1.0", "", execPath)
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			if name == "systemctl" && len(args) >= 2 && args[1] == "show" {
				return fmt.Sprintf("ActiveState=active\nExecStart={ path=%s ; argv[]=%s up ; ignore_errors=no }\n", linkPath, linkPath), "", nil
			}
			return "", "", nil
		}

		res, err := u.Run(context.Background(), Options{})
		if err != nil {
			t.Fatal(err)
		}
		if res.ServiceAction != "restarted" || res.ServiceName != "h8c.service" {
			t.Fatalf("unexpected res: %+v", res)
		}
		wantRestart := recordedCmd{name: "systemctl", args: []string{"--user", "restart", "h8c.service"}}
		if len(*cmds) != 2 || !reflect.DeepEqual((*cmds)[1], wantRestart) {
			t.Errorf("cmds = %v, want second cmd %v", *cmds, wantRestart)
		}
	})

	t.Run("linux mismatched ExecStart warns and skips restart", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "old")
		u, cmds := newTestUpdater(t, srv, "linux", "amd64", "v0.1.0", "", execPath)
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			return "ActiveState=active\nExecStart={ path=/opt/other/h8c ; argv[]=/opt/other/h8c up }\n", "", nil
		}

		res, err := u.Run(context.Background(), Options{})
		if err != nil {
			t.Fatal(err)
		}
		if res.ServiceAction != "skipped" || len(*cmds) != 1 {
			t.Fatalf("expected skipped with no restart call; res=%+v cmds=%v", res, *cmds)
		}
		if len(res.Warnings) == 0 || !strings.Contains(res.Warnings[0], "/opt/other/h8c") {
			t.Errorf("expected mismatch warning naming /opt/other/h8c, got %v", res.Warnings)
		}
	})

	t.Run("linux active system unit with matching ExecStart prints sudo hint without running sudo", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "old")
		u, cmds := newTestUpdater(t, srv, "linux", "amd64", "v0.1.0", "", execPath)
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			if name == "systemctl" && args[0] == "--user" {
				return "ActiveState=inactive\n", "", nil
			}
			if name == "systemctl" && args[0] == "show" {
				return fmt.Sprintf("ActiveState=active\nExecStart={ path=%s ; argv[]=%s up }\n", execPath, execPath), "", nil
			}
			return "", "", errors.New("unexpected")
		}

		res, err := u.Run(context.Background(), Options{})
		if err != nil {
			t.Fatal(err)
		}
		if res.ServiceAction != "manual" || len(*cmds) != 2 {
			t.Fatalf("unexpected res=%+v cmds=%v", res, *cmds)
		}
		if len(res.Notes) == 0 || !strings.Contains(res.Notes[0], "sudo systemctl restart h8c.service") {
			t.Errorf("expected sudo hint note, got %v", res.Notes)
		}
	})

	t.Run("linux active system unit with mismatched ExecStart warns and skips", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "old")
		u, cmds := newTestUpdater(t, srv, "linux", "amd64", "v0.1.0", "", execPath)
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			if name == "systemctl" && args[0] == "--user" {
				return "ActiveState=inactive\n", "", nil
			}
			if name == "systemctl" && args[0] == "show" {
				return "ActiveState=active\nExecStart={ path=/usr/local/bin/h8c ; argv[]=/usr/local/bin/h8c up }\n", "", nil
			}
			return "", "", errors.New("unexpected")
		}

		res, err := u.Run(context.Background(), Options{})
		if err != nil {
			t.Fatal(err)
		}
		if res.ServiceAction != "skipped" || len(*cmds) != 2 {
			t.Fatalf("expected skipped on mismatched system unit; res=%+v cmds=%v", res, *cmds)
		}
		if len(res.Notes) != 0 {
			t.Errorf("unexpected sudo hint note on mismatched system unit: %v", res.Notes)
		}
		if len(res.Warnings) == 0 || !strings.Contains(res.Warnings[0], "system service h8c.service runs /usr/local/bin/h8c") {
			t.Errorf("expected system service mismatch warning, got %v", res.Warnings)
		}
	})

	t.Run("macos launchctl kickstart -k on matching program", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "old")
		u, cmds := newTestUpdater(t, srv, "darwin", "arm64", "v0.1.0", "", execPath)
		u.GetUID = func() int { return 501 }
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			if name == "codesign" {
				return "", "Signature=adhoc\n", nil
			}
			if name == "launchctl" && args[0] == "print" {
				return fmt.Sprintf("gui/501/io.github.hebi8.h8c = {\n\tstate = running\n\tprogram = %s\n}\n", execPath), "", nil
			}
			return "", "", nil
		}

		res, err := u.Run(context.Background(), Options{})
		if err != nil {
			t.Fatal(err)
		}
		if res.ServiceAction != "restarted" || res.ServiceName != "io.github.hebi8.h8c" {
			t.Fatalf("unexpected res: %+v", res)
		}
		wantKick := recordedCmd{name: "launchctl", args: []string{"kickstart", "-k", "gui/501/io.github.hebi8.h8c"}}
		if len(*cmds) != 4 || !reflect.DeepEqual((*cmds)[3], wantKick) {
			t.Errorf("cmds = %v, want %v", *cmds, wantKick)
		}
	})

	t.Run("macos launchctl warns and skips on mismatched program", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "old")
		u, cmds := newTestUpdater(t, srv, "darwin", "arm64", "v0.1.0", "", execPath)
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			if name == "codesign" {
				return "", "Signature=adhoc\n", nil
			}
			return "gui/501/io.github.hebi8.h8c = {\n\tprogram = /Users/alice/other/h8c\n}\n", "", nil
		}

		res, err := u.Run(context.Background(), Options{})
		if err != nil {
			t.Fatal(err)
		}
		if res.ServiceAction != "skipped" || len(*cmds) != 3 || len(res.Warnings) == 0 {
			t.Fatalf("expected skipped without kickstart; res=%+v cmds=%v", res, *cmds)
		}
	})

	t.Run("--no-restart skips service commands and notes running node", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "old")
		u, cmds := newTestUpdater(t, srv, "linux", "amd64", "v0.1.0", "", execPath)
		u.CheckRunning = func(context.Context) (bool, error) { return true, nil }

		res, err := u.Run(context.Background(), Options{NoRestart: true})
		if err != nil {
			t.Fatal(err)
		}
		if res.ServiceAction != "skipped" || len(*cmds) != 0 {
			t.Fatalf("expected no commands with --no-restart; res=%+v cmds=%v", res, *cmds)
		}
		if len(res.Notes) == 0 || !strings.Contains(res.Notes[0], "previous build") {
			t.Errorf("expected running-node note, got %v", res.Notes)
		}
	})

	t.Run("running unmanaged node prints reminder and never spawns h8c up", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "old")
		u, cmds := newTestUpdater(t, srv, "linux", "amd64", "v0.1.0", "", execPath)
		u.CheckRunning = func(context.Context) (bool, error) { return true, nil }
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			return "ActiveState=inactive\n", "", errors.New("inactive")
		}

		res, err := u.Run(context.Background(), Options{})
		if err != nil {
			t.Fatal(err)
		}
		if res.ServiceAction != "manual" || len(res.Notes) == 0 || !strings.Contains(res.Notes[0], "restart") {
			t.Fatalf("expected manual reminder note, got %+v", res)
		}
		for _, c := range *cmds {
			if c.name == "h8c" || strings.Contains(c.name, "h8c") || strings.Contains(strings.Join(c.args, " "), "up") {
				t.Errorf("unexpected command spawning h8c up: %v", c)
			}
		}
	})
}

func TestControlSocketRunningDetection(t *testing.T) {
	dir := t.TempDir()
	sock := filepath.Join(dir, "control.sock")
	u := New(dir, sock)

	running, err := u.isNodeRunning(context.Background())
	if err != nil || running {
		t.Fatalf("without socket: isNodeRunning = (%v, %v), want (false, nil)", running, err)
	}

	ln, err := control.Listen(sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/status" {
			_, _ = w.Write([]byte(`{"id":"0123456789abcdef","name":"alice-box","protocol":1}`))
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})}
	go srv.Serve(ln)
	t.Cleanup(func() {
		srv.Close()
		ln.Close()
	})

	running, err = u.isNodeRunning(context.Background())
	if err != nil || !running {
		t.Fatalf("with listening socket: isNodeRunning = (%v, %v), want (true, nil)", running, err)
	}
}

func TestInspectWindowsActionsAndSymlinkAndUnsignedDarwin(t *testing.T) {
	t.Run("windows action path matching", func(t *testing.T) {
		execPath := `C:\Users\alice\bin\h8c.exe`
		matchAction := `conhost.exe --headless cmd.exe /d /c ""c:\users\alice\bin\h8c.exe" up --wake-cli "C:\Users\alice\bin\wake-cli.exe""`
		if ok, other := inspectWindowsActions([]string{matchAction}, execPath); !ok || other != "" {
			t.Errorf("expected match, got ok=%v other=%q", ok, other)
		}
		otherAction := `conhost.exe --headless cmd.exe /d /c ""D:\Program Files\hebi8xc\h8c.exe" up"`
		if ok, other := inspectWindowsActions([]string{otherAction}, execPath); ok || other != `D:\Program Files\hebi8xc\h8c.exe` {
			t.Errorf("expected other path, got ok=%v other=%q", ok, other)
		}
		envAction := `conhost.exe --headless cmd.exe /d /c ""%USERPROFILE%\bin\h8c.exe" up"`
		if ok, other := inspectWindowsActions([]string{envAction}, execPath); ok || other != "" {
			t.Errorf("expected neutral env-var action, got ok=%v other=%q", ok, other)
		}
	})

	t.Run("symlink executable resolves target and preserves symlink", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("symlinks require elevated privileges on Windows")
		}
		srv := newFakeReleaseServer(t)
		newBin := []byte("symlink-updated-v0.2.0")
		archive := makeTarGz(t, []tarEntry{{name: "h8c", body: newBin}})
		srv.addRelease("v0.2.0", "linux", "amd64", archive, nil, false, false)

		root := t.TempDir()
		realDir := filepath.Join(root, "real")
		linkDir := filepath.Join(root, "bin")
		if err := os.MkdirAll(realDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(linkDir, 0o755); err != nil {
			t.Fatal(err)
		}
		realBin := writeFakeBinary(t, realDir, "h8c", "old")
		linkBin := filepath.Join(linkDir, "h8c")
		if err := os.Symlink(realBin, linkBin); err != nil {
			t.Fatal(err)
		}

		u, _ := newTestUpdater(t, srv, "linux", "amd64", "v0.1.0", "", linkBin)
		res, err := u.Run(context.Background(), Options{NoRestart: true})
		if err != nil {
			t.Fatal(err)
		}
		resolvedReal, _ := filepath.EvalSymlinks(realBin)
		if res.Executable != resolvedReal {
			t.Errorf("Executable = %q, want %q", res.Executable, resolvedReal)
		}
		if got, _ := os.ReadFile(realBin); !bytes.Equal(got, newBin) {
			t.Errorf("real binary = %q, want %q", got, newBin)
		}
		st, err := os.Lstat(linkBin)
		if err != nil || st.Mode()&os.ModeSymlink == 0 {
			t.Errorf("symlink %s was not preserved: mode=%v err=%v", linkBin, st.Mode(), err)
		}
	})

	t.Run("unsigned darwin binary updates without signing", func(t *testing.T) {
		srv := newFakeReleaseServer(t)
		archive := makeTarGz(t, []tarEntry{{name: "h8c", body: []byte("macho-new")}})
		srv.addRelease("v0.2.0", "darwin", "arm64", archive, nil, false, false)

		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "macho-unsigned")
		u, cmds := newTestUpdater(t, srv, "darwin", "arm64", "v0.1.0", "", execPath)
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			return "", execPath + ": code object is not signed at all\n", errors.New("exit status 1")
		}
		res, err := u.Run(context.Background(), Options{NoRestart: true})
		if err != nil {
			t.Fatal(err)
		}
		if !res.Updated || res.CodeSigned || len(*cmds) != 2 {
			t.Fatalf("unexpected res=%+v cmds=%v", res, *cmds)
		}
	})

	t.Run("latest returning prerelease flag or prerelease SemVer tag is rejected", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			rel  *Release
		}{
			{"prerelease flag true", &Release{TagName: "v0.2.0-rc.1", Prerelease: true}},
			{"prerelease SemVer tag with prerelease flag false", &Release{TagName: "v0.2.0-rc.1", Prerelease: false}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv := newFakeReleaseServer(t)
				srv.latest = tc.rel
				dir := t.TempDir()
				execPath := writeFakeBinary(t, dir, "h8c", "old")
				u, _ := newTestUpdater(t, srv, "linux", "amd64", "v0.1.0", "", execPath)
				if _, err := u.Run(context.Background(), Options{Check: true}); err == nil || !strings.Contains(err.Error(), "prerelease") {
					t.Fatalf("err = %v, want prerelease rejection", err)
				}
			})
		}
	})

	t.Run("uncompressed binary exceeding MaxBinaryBytes is rejected", func(t *testing.T) {
		srv := newFakeReleaseServer(t)
		archive := makeTarGz(t, []tarEntry{{name: "h8c", body: bytes.Repeat([]byte("Z"), 2048)}})
		srv.addRelease("v0.2.0", "linux", "amd64", archive, nil, false, false)
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "old")
		u, _ := newTestUpdater(t, srv, "linux", "amd64", "v0.1.0", "", execPath)
		u.MaxBinaryBytes = 512
		if _, err := u.Run(context.Background(), Options{NoRestart: true}); err == nil || !strings.Contains(err.Error(), "exceeds size limit") {
			t.Fatalf("err = %v, want binary size limit error", err)
		}
	})
}

func TestWindowsScheduledTaskEnvExpansionAndNoBlindRestart(t *testing.T) {
	srv := newFakeReleaseServer(t)
	zipBytes := makeZip(t, []zipEntry{{name: "h8c.exe", body: []byte("MZ-new-h8c-v0.2.0")}})
	srv.addRelease("v0.2.0", "windows", "amd64", zipBytes, nil, false, false)

	t.Run("unresolved env var action with running node does not auto-restart task", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c.exe", "MZ-old")
		u, cmds := newTestUpdater(t, srv, "windows", "amd64", "v0.1.0", "", execPath)
		u.CheckRunning = func(context.Context) (bool, error) { return true, nil }
		u.LookupEnv = func(string) (string, bool) { return "", false }
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			return "State=Running\nAction=conhost.exe --headless cmd.exe /d /c \"\"%USERPROFILE%\\bin\\h8c.exe\" up\"\n", "", nil
		}

		res, err := u.Run(context.Background(), Options{})
		if err != nil {
			t.Fatalf("update failed: %v", err)
		}
		if res.ServiceAction != "manual" || len(*cmds) != 1 || len(res.Notes) == 0 {
			t.Fatalf("expected manual fallback without restarting unverified task; res=%+v cmds=%v", res, *cmds)
		}
	})

	t.Run("expanded env var matching different binary skips restart with warning", func(t *testing.T) {
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c.exe", "MZ-old")
		u, cmds := newTestUpdater(t, srv, "windows", "amd64", "v0.1.0", "", execPath)
		u.CheckRunning = func(context.Context) (bool, error) { return true, nil }
		u.LookupEnv = func(k string) (string, bool) {
			if strings.EqualFold(k, "USERPROFILE") {
				return `C:\Users\alice`, true
			}
			return "", false
		}
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			return "State=Running\nAction=conhost.exe --headless cmd.exe /d /c \"\"%USERPROFILE%\\bin\\h8c.exe\" up\"\n", "", nil
		}

		res, err := u.Run(context.Background(), Options{})
		if err != nil {
			t.Fatalf("update failed: %v", err)
		}
		if res.ServiceAction != "skipped" || res.ServiceName != windowsTaskName || len(*cmds) != 1 {
			t.Fatalf("expected skipped restart for mismatched expanded env path; res=%+v cmds=%v", res, *cmds)
		}
		if len(res.Warnings) == 0 || !strings.Contains(res.Warnings[0], `C:\Users\alice\bin\h8c.exe`) {
			t.Fatalf("expected warning with expanded path, got %v", res.Warnings)
		}
	})

	t.Run("expanded env var matching current binary restarts task", func(t *testing.T) {
		dir := t.TempDir()
		binDir := filepath.Join(dir, "bin")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			t.Fatal(err)
		}
		execPath := writeFakeBinary(t, binDir, "h8c.exe", "MZ-old")
		u, cmds := newTestUpdater(t, srv, "windows", "amd64", "v0.1.0", "", execPath)
		u.CheckRunning = func(context.Context) (bool, error) { return true, nil }
		u.LookupEnv = func(k string) (string, bool) {
			if strings.EqualFold(k, "LOCALAPPDATA") {
				return dir, true
			}
			return "", false
		}
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			if len(args) > 0 && strings.Contains(args[len(args)-1], "Get-ScheduledTask") {
				return "State=Running\nAction=conhost.exe --headless cmd.exe /d /c \"\"%LocalAppData%\\bin\\h8c.exe\" up\"\n", "", nil
			}
			return "", "", nil
		}

		res, err := u.Run(context.Background(), Options{})
		if err != nil {
			t.Fatalf("update failed: %v", err)
		}
		if res.ServiceAction != "restarted" || res.ServiceName != windowsTaskName || len(*cmds) != 2 {
			t.Fatalf("expected restarted task for matching expanded env path; res=%+v cmds=%v", res, *cmds)
		}
	})

	t.Run("inspectWindowsActionsWithEnv expands common Windows env vars and strips trailing slash", func(t *testing.T) {
		env := map[string]string{
			"USERPROFILE":  `C:\Users\alice\`,
			"APPDATA":      `C:\Users\alice\AppData\Roaming`,
			"PROGRAMFILES": `C:\Program Files`,
		}
		lookup := func(k string) (string, bool) {
			v, ok := env[strings.ToUpper(k)]
			return v, ok
		}
		if ok, other := inspectWindowsActionsWithEnv(
			[]string{`conhost.exe --headless cmd.exe /d /c ""%USERPROFILE%\bin\h8c.exe" up"`},
			`C:\Users\alice\bin\h8c.exe`, lookup,
		); !ok || other != "" {
			t.Fatalf("trailing-slash USERPROFILE match failed: ok=%v other=%q", ok, other)
		}
		if ok, other := inspectWindowsActionsWithEnv(
			[]string{`conhost.exe --headless cmd.exe /d /c ""%ProgramFiles%\hebi8xc\h8c.exe" up"`},
			`C:\Users\alice\bin\h8c.exe`, lookup,
		); ok || other != `C:\Program Files\hebi8xc\h8c.exe` {
			t.Fatalf("ProgramFiles mismatch = ok=%v other=%q", ok, other)
		}
	})
}
