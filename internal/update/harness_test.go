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
	"strconv"
	"strings"
	"sync"
	"testing"
)

type tarEntry struct {
	name     string
	body     []byte
	typeflag byte
	mode     int64
	linkname string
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

type zipEntry struct {
	name string
	body []byte
	mode os.FileMode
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

func (fs *fakeReleaseServer) attachAsset(tag, goos, goarch string, archiveBytes []byte) {
	assetName := ArchiveAssetName(tag, goos, goarch)
	fs.files[tag+"/"+assetName] = archiveBytes
	fs.files[tag+"/checksums.txt"] = append(fs.files[tag+"/checksums.txt"],
		fmt.Sprintf("%s  %s\n", sha256Hex(archiveBytes), assetName)...)
	if rel := fs.byTag[tag]; rel != nil {
		rel.Assets = append(rel.Assets, Asset{
			Name:               assetName,
			BrowserDownloadURL: fs.server.URL + "/download/" + tag + "/" + assetName,
			Size:               int64(len(archiveBytes)),
		})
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

// setupBinaryUpdater creates a temporary directory with a fake binary and
// returns a wired Updater targeting that binary.
func setupBinaryUpdater(t *testing.T, srv *fakeReleaseServer, goos, goarch, curVer, content string) (*Updater, *[]recordedCmd, string, string) {
	t.Helper()
	dir := t.TempDir()
	name := "h8c"
	if goos == "windows" {
		name = "h8c.exe"
	}
	execPath := writeFakeBinary(t, dir, name, content)
	u, cmds := newTestUpdater(t, srv, goos, goarch, curVer, "", execPath)
	return u, cmds, dir, execPath
}
