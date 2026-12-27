package update

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestEndToEndTarGzUpdateAndCheck(t *testing.T) {
	srv := newFakeReleaseServer(t)
	newBin := []byte("#!/bin/sh\necho h8c v0.2.0\n")
	archive := makeTarGz(t, []tarEntry{{name: "h8c", body: newBin, mode: 0o755}})
	srv.addRelease("v0.2.0", "linux", "amd64", archive, nil, false, false)

	u, cmds, dir, execPath := setupBinaryUpdater(t, srv, "linux", "amd64", "v0.1.0", "old-binary")

	// --check must not modify disk, download archive/checksums, or invoke commands.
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
	if got, err := os.ReadFile(execPath); err != nil || !bytes.Equal(got, newBin) {
		t.Errorf("installed binary = (%q, %v), want %q", got, err, newBin)
	}
	if runtime.GOOS != "windows" {
		if st, err := os.Stat(execPath); err != nil || st.Mode().Perm() != 0o755 {
			t.Errorf("binary mode = (%v, %v), want 755", st, err)
		}
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 || entries[0].Name() != "h8c" {
		t.Errorf("leftover files in target dir: %v (%v)", entries, err)
	}
}

func TestIntegritySecurityAndErrorHandling(t *testing.T) {
	failCases := []struct {
		name    string
		goos    string
		setup   func(t *testing.T, srv *fakeReleaseServer, u *Updater)
		wantErr string
		oneFile bool
	}{
		{
			name: "SHA-256 mismatch aborts before archive extraction",
			setup: func(t *testing.T, srv *fakeReleaseServer, _ *Updater) {
				cs := []byte(fmt.Sprintf("%s  h8c_v0.2.0_linux_amd64.tar.gz\n", strings.Repeat("a", 64)))
				srv.addRelease("v0.2.0", "linux", "amd64", []byte("not-a-gzip-archive"), cs, false, false)
			},
			wantErr: "SHA-256 checksum mismatch",
			oneFile: true,
		},
		{
			name: "missing checksum entry",
			setup: func(t *testing.T, srv *fakeReleaseServer, _ *Updater) {
				arc := makeTarGz(t, []tarEntry{{name: "h8c", body: []byte("new")}})
				cs := []byte(fmt.Sprintf("%s  h8c_v0.2.0_darwin_arm64.tar.gz\n", sha256Hex(arc)))
				srv.addRelease("v0.2.0", "linux", "amd64", arc, cs, false, false)
			},
			wantErr: "has no entry for",
		},
		{
			name: "archive exceeding size limit fails without silent truncation",
			setup: func(t *testing.T, srv *fakeReleaseServer, u *Updater) {
				arc := makeTarGz(t, []tarEntry{{name: "h8c", body: bytes.Repeat([]byte("A"), 4096)}})
				srv.addRelease("v0.2.0", "linux", "amd64", arc, nil, false, false)
				u.MaxArchiveBytes = 16
			},
			wantErr: "exceeded size limit",
		},
		{
			name: "truncated HTTP download rejected",
			setup: func(t *testing.T, srv *fakeReleaseServer, _ *Updater) {
				arc := makeTarGz(t, []tarEntry{{name: "h8c", body: []byte("payload")}})
				srv.addRelease("v0.2.0", "linux", "amd64", arc, nil, false, false)
				srv.rawHandlers["/download/v0.2.0/h8c_v0.2.0_linux_amd64.tar.gz"] = func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Length", strconv.Itoa(len(arc)+500))
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(arc[:4])
					if fl, ok := w.(http.Flusher); ok {
						fl.Flush()
					}
				}
			},
		},
		{
			name: "non-HTTPS download URL on non-loopback host rejected",
			setup: func(_ *testing.T, srv *fakeReleaseServer, _ *Updater) {
				srv.latest = &Release{TagName: "v0.2.0", Assets: []Asset{
					{Name: "h8c_v0.2.0_linux_amd64.tar.gz", BrowserDownloadURL: "http://example.com/h8c.tar.gz"},
					{Name: "checksums.txt", BrowserDownloadURL: "http://example.com/checksums.txt"},
				}}
			},
			wantErr: "refusing non-HTTPS URL",
		},
		{
			name: "redirect to non-HTTPS non-loopback host rejected",
			setup: func(t *testing.T, srv *fakeReleaseServer, _ *Updater) {
				arc := makeTarGz(t, []tarEntry{{name: "h8c", body: []byte("ok")}})
				srv.addRelease("v0.2.0", "linux", "amd64", arc, nil, false, false)
				srv.rawHandlers["/download/v0.2.0/checksums.txt"] = func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, "http://example.com/checksums.txt", http.StatusFound)
				}
			},
			wantErr: "refusing non-HTTPS URL",
		},
		{name: "tar/missing binary", setup: func(t *testing.T, srv *fakeReleaseServer, _ *Updater) {
			srv.addRelease("v0.2.0", "linux", "amd64", makeTarGz(t, []tarEntry{{name: "README.md", body: []byte("hi")}}), nil, false, false)
		}},
		{name: "tar/nested directory", setup: func(t *testing.T, srv *fakeReleaseServer, _ *Updater) {
			srv.addRelease("v0.2.0", "linux", "amd64", makeTarGz(t, []tarEntry{{name: "bin/h8c", body: []byte("hi")}}), nil, false, false)
		}},
		{name: "tar/symlink entry", setup: func(t *testing.T, srv *fakeReleaseServer, _ *Updater) {
			srv.addRelease("v0.2.0", "linux", "amd64", makeTarGz(t, []tarEntry{{name: "h8c", typeflag: tar.TypeSymlink, linkname: "/etc/passwd"}}), nil, false, false)
		}},
		{name: "tar/empty binary", setup: func(t *testing.T, srv *fakeReleaseServer, _ *Updater) {
			srv.addRelease("v0.2.0", "linux", "amd64", makeTarGz(t, []tarEntry{{name: "h8c"}}), nil, false, false)
		}},
		{name: "zip/missing binary", goos: "windows", setup: func(t *testing.T, srv *fakeReleaseServer, _ *Updater) {
			srv.addRelease("v0.2.0", "windows", "amd64", makeZip(t, []zipEntry{{name: "other.exe", body: []byte("hi")}}), nil, false, false)
		}},
		{name: "zip/symlink entry", goos: "windows", setup: func(t *testing.T, srv *fakeReleaseServer, _ *Updater) {
			srv.addRelease("v0.2.0", "windows", "amd64", makeZip(t, []zipEntry{{name: "h8c.exe", body: []byte("/etc/passwd"), mode: os.ModeSymlink | 0o777}}), nil, false, false)
		}},
		{name: "zip/empty binary", goos: "windows", setup: func(t *testing.T, srv *fakeReleaseServer, _ *Updater) {
			srv.addRelease("v0.2.0", "windows", "amd64", makeZip(t, []zipEntry{{name: "h8c.exe"}}), nil, false, false)
		}},
	}
	for _, tc := range failCases {
		t.Run(tc.name, func(t *testing.T) {
			goos := tc.goos
			if goos == "" {
				goos = "linux"
			}
			srv := newFakeReleaseServer(t)
			u, _, dir, execPath := setupBinaryUpdater(t, srv, goos, "amd64", "v0.1.0", "original")
			tc.setup(t, srv, u)
			_, err := u.Run(context.Background(), Options{})
			if err == nil || (tc.wantErr != "" && !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
			}
			if got, _ := os.ReadFile(execPath); string(got) != "original" {
				t.Errorf("binary modified on error: %q", string(got))
			}
			if tc.oneFile {
				if entries, _ := os.ReadDir(dir); len(entries) != 1 {
					t.Errorf("leftover temp files: %v", entries)
				}
			}
		})
	}
	if _, err := validateURL("http://127.0.0.1:8080/h8c.tar.gz", false); err == nil {
		t.Error("validateURL allowed loopback HTTP with AllowLoopbackHTTP=false")
	}

	t.Run("missing platform asset or checksums.txt fails during --check and update", func(t *testing.T) {
		srv := newFakeReleaseServer(t)
		srv.addRelease("v0.2.0", "linux", "amd64", makeTarGz(t, []tarEntry{{name: "h8c", body: []byte("new")}}), nil, false, false)
		u, _, _, execPath := setupBinaryUpdater(t, srv, "freebsd", "amd64", "v0.1.0", "original")
		if res, err := u.Run(context.Background(), Options{Check: true}); err == nil || !strings.Contains(err.Error(), "freebsd/amd64") || res.UpdateAvailable {
			t.Fatalf("--check missing asset = (%+v, %v)", res, err)
		}
		if _, err := u.Run(context.Background(), Options{}); err == nil || !strings.Contains(err.Error(), "freebsd/amd64") {
			t.Fatalf("update missing asset err = %v", err)
		}

		srvNoCS := newFakeReleaseServer(t)
		srvNoCS.latest = &Release{TagName: "v0.2.0", Assets: []Asset{
			{Name: "h8c_v0.2.0_linux_amd64.tar.gz", BrowserDownloadURL: srvNoCS.server.URL + "/download/v0.2.0/h8c_v0.2.0_linux_amd64.tar.gz"},
		}}
		u2, _ := newTestUpdater(t, srvNoCS, "linux", "amd64", "v0.1.0", "", execPath)
		if res, err := u2.Run(context.Background(), Options{Check: true}); err == nil || !strings.Contains(err.Error(), "checksums.txt") || res.UpdateAvailable {
			t.Fatalf("--check missing checksums.txt = (%+v, %v)", res, err)
		}
		u3, _ := newTestUpdater(t, srvNoCS, "linux", "amd64", "v0.2.0", "", execPath)
		if res, err := u3.Run(context.Background(), Options{Check: true}); err != nil || !res.UpToDate || res.UpdateAvailable {
			t.Fatalf("up-to-date --check without assets = (%+v, %v)", res, err)
		}
	})

	t.Run("GitHub 404 and rate-limit errors", func(t *testing.T) {
		srv := newFakeReleaseServer(t)
		u, _, _, _ := setupBinaryUpdater(t, srv, "linux", "amd64", "v0.1.0", "original")
		if _, err := u.Run(context.Background(), Options{Check: true}); err == nil || !IsNotFound(err) || !strings.Contains(err.Error(), "no published release found") {
			t.Fatalf("latest 404 err = %v", err)
		}
		if _, err := u.Run(context.Background(), Options{Check: true, Version: "v9.9.9"}); err == nil || !IsNotFound(err) || !strings.Contains(err.Error(), "release v9.9.9 not found") {
			t.Fatalf("tag 404 err = %v", err)
		}
		resetAt := time.Date(2026, 12, 5, 1, 30, 0, 0, time.Local)
		srv.rawHandlers["/repos/Hebi8/hebi8XC/releases/latest"] = func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-RateLimit-Remaining", "0")
			w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(resetAt.Unix(), 10))
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]string{"message": "API rate limit exceeded"})
		}
		if _, err := u.Run(context.Background(), Options{Check: true}); err == nil || !strings.Contains(err.Error(), "rate limit reached") || !strings.Contains(err.Error(), resetAt.Format(time.TimeOnly)) {
			t.Fatalf("rate limit err = %v", err)
		}
	})
}

func TestWindowsZipSwapFallbackRollbackAndRestart(t *testing.T) {
	srv := newFakeReleaseServer(t)
	newExe := []byte("MZ-new-h8c-v0.2.0")
	srv.addRelease("v0.2.0", "windows", "amd64", makeZip(t, []zipEntry{{name: "h8c.exe", body: newExe}}), nil, false, false)

	t.Run("normal swap and scheduled task restart excludes self PID", func(t *testing.T) {
		u, cmds, _, execPath := setupBinaryUpdater(t, srv, "windows", "amd64", "v0.1.0", "MZ-old-h8c-v0.1.0")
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
		if err != nil || !res.Updated || res.ServiceAction != "restarted" || res.ServiceName != windowsTaskName {
			t.Fatalf("windows update = (%+v, %v)", res, err)
		}
		if got, _ := os.ReadFile(execPath); !bytes.Equal(got, newExe) {
			t.Errorf("new exe = %q, want %q", got, newExe)
		}
		if len(*cmds) != 2 || (*cmds)[1].name != "powershell.exe" {
			t.Fatalf("expected 2 powershell calls, got %v", *cmds)
		}
		joined := strings.Join((*cmds)[1].args, " ")
		for _, want := range []string{
			"-NoProfile", "-NonInteractive", "$ErrorActionPreference = 'Stop'",
			"Get-CimInstance Win32_Process", "Name = 'h8c.exe' AND ProcessId <> 9876",
			"Stop-ScheduledTask -TaskName $taskName;", "State -ne 'Running'", "Start-ScheduledTask -TaskName $taskName",
		} {
			if !strings.Contains(joined, want) {
				t.Errorf("windows restart command missing %q:\n%s", want, joined)
			}
		}
		for _, forbid := range []string{
			"Get-Process -Name h8c",
			"Stop-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue",
			"h8c up",
		} {
			if strings.Contains(joined, forbid) {
				t.Errorf("windows restart command must not contain %q:\n%s", forbid, joined)
			}
		}
	})

	t.Run("Ready scheduled task with manually running node falls through to manual reminder", func(t *testing.T) {
		u, cmds, _, execPath := setupBinaryUpdater(t, srv, "windows", "amd64", "v0.1.0", "MZ-old")
		u.CheckRunning = func(context.Context) (bool, error) { return true, nil }
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			return fmt.Sprintf("State=Ready\nAction=conhost.exe --headless cmd.exe /d /c \"\"%s\" up\"\n", execPath), "", nil
		}
		if res, err := u.Run(context.Background(), Options{}); err != nil || res.ServiceAction != "manual" || len(*cmds) != 1 || len(res.Notes) == 0 {
			t.Fatalf("expected manual reminder without touching Ready task; res=%+v cmds=%v err=%v", res, *cmds, err)
		}
	})

	t.Run("windows up-process command-line matcher excludes mcp and CLI subcommands", func(t *testing.T) {
		re := regexp.MustCompile(`^(?:"[^"]*"|\S+)(?:\s+--?data-dir(?:=|\s+)(?:"[^"]*"|\S+))*\s+up(?:\s|$)`)
		for _, cl := range []string{
			`"C:\Users\alice\bin\h8c.exe" up --wake-cli "C:\Users\alice\bin\wake-cli.exe"`,
			`C:\Users\alice\bin\h8c.exe up`,
			`"C:\Users\alice\bin\h8c.exe" --data-dir "C:\Users\alice\AppData\Roaming\hebi8xc" up --archive`,
			`"C:\Users\alice\bin\h8c.exe" --data-dir=C:\data up`,
		} {
			if !re.MatchString(cl) {
				t.Errorf("expected match for %q", cl)
			}
		}
		for _, cl := range []string{
			`"C:\Users\alice\bin\h8c.exe" mcp`,
			`"C:\Users\alice\bin\h8c.exe" update`,
			`"C:\Users\alice\bin\h8c.exe" search up`,
			`"C:\Users\alice\bin\h8c.exe" sessions up`,
			`"C:\Users\alice\bin\h8c.exe" show desk/up`,
		} {
			if re.MatchString(cl) {
				t.Errorf("unexpected match for non-daemon command line %q", cl)
			}
		}
		if got := psSingleQuote(`C:\Alice's` + "\u2019" + `Bin\h8c.exe`); got != `'C:\Alice''s`+"\u2019\u2019"+`Bin\h8c.exe'` {
			t.Errorf("psSingleQuote = %q", got)
		}
	})

	t.Run("locked stale .old falls back to .old.<pid>", func(t *testing.T) {
		u, _, _, execPath := setupBinaryUpdater(t, srv, "windows", "amd64", "v0.1.0", "MZ-old")
		staleOld := execPath + ".old"
		if err := os.WriteFile(staleOld, []byte("locked-older"), 0o644); err != nil {
			t.Fatal(err)
		}
		u.GetPID = func() int { return 7777 }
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
		u, _, dir, execPath := setupBinaryUpdater(t, srv, "windows", "amd64", "v0.1.0", "MZ-original")
		renameCalls := 0
		u.Rename = func(oldp, newp string) error {
			renameCalls++
			if renameCalls == 2 {
				return errors.New("simulated install rename failure")
			}
			return os.Rename(oldp, newp)
		}
		if _, err := u.Run(context.Background(), Options{NoRestart: true}); err == nil || !strings.Contains(err.Error(), "simulated install rename failure") {
			t.Fatalf("err = %v, want simulated rename failure", err)
		}
		if got, err := os.ReadFile(execPath); err != nil || string(got) != "MZ-original" {
			t.Fatalf("after rollback execPath = (%q, %v), want MZ-original", string(got), err)
		}
		if entries, _ := os.ReadDir(dir); len(entries) != 1 || entries[0].Name() != "h8c.exe" {
			t.Errorf("unexpected leftover files after rollback: %v", entries)
		}
	})

	t.Run("windows scheduled task pointing elsewhere warns and skips", func(t *testing.T) {
		u, cmds, _, _ := setupBinaryUpdater(t, srv, "windows", "amd64", "v0.1.0", "MZ-old")
		u.CheckRunning = func(context.Context) (bool, error) { return true, nil }
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			return "State=Running\nAction=conhost.exe --headless cmd.exe /d /c \"\"D:\\other\\h8c.exe\" up\"\n", "", nil
		}
		if res, err := u.Run(context.Background(), Options{}); err != nil || res.ServiceAction != "skipped" || len(*cmds) != 1 || len(res.Warnings) == 0 {
			t.Fatalf("expected skipped with warning and no restart call; res=%+v cmds=%v err=%v", res, *cmds, err)
		}
	})
}

func TestUpdateSkillRefreshHook(t *testing.T) {
	srv := newFakeReleaseServer(t)
	newBin := []byte("#!/bin/sh\necho h8c v0.3.0\n")
	srv.addRelease("v0.3.0", "linux", "amd64", makeTarGz(t, []tarEntry{{name: "h8c", body: newBin, mode: 0o755}}), nil, false, false)

	newWiredUpdater := func(t *testing.T, curVer string, runCmd CmdRunner) (*Updater, string) {
		t.Helper()
		dir := t.TempDir()
		execPath := writeFakeBinary(t, dir, "h8c", "old-bin")
		u := New(filepath.Join(dir, "data"), filepath.Join(dir, "data", "control.sock"))
		u.APIBase = srv.server.URL
		u.HTTPClient = srv.server.Client()
		u.DownloadClient = srv.server.Client()
		u.AllowLoopbackHTTP = true
		u.CurrentVersion = curVer
		u.GOOS = "linux"
		u.GOARCH = "amd64"
		u.ExecPath = func() (string, error) { return execPath, nil }
		u.CheckRunning = func(context.Context) (bool, error) { return false, nil }
		u.SyncDir = func(string) error { return nil }
		u.RunCmd = runCmd
		return u, execPath
	}

	t.Run("New wires default RefreshSkills invoking swapped executable", func(t *testing.T) {
		var calls []recordedCmd
		var execPath string
		u, ep := newWiredUpdater(t, "v0.2.0", func(_ context.Context, name string, args ...string) (string, string, error) {
			calls = append(calls, recordedCmd{name: name, args: append([]string(nil), args...)})
			if name == execPath {
				return `{"changed":true,"dry_run":false,"clients":[{"name":"claude","changed":true,"installed":true},{"name":"codex","changed":false,"installed":false},{"name":"antigravity","changed":true,"installed":true}]}`, "", nil
			}
			return "ActiveState=inactive\n", "", nil
		})
		execPath = ep
		res, err := u.Run(context.Background(), Options{NoRestart: true})
		if err != nil {
			t.Fatalf("update failed: %v", err)
		}
		if !res.Updated || len(res.Warnings) != 0 {
			t.Fatalf("unexpected res: %+v", res)
		}
		if strings.Join(res.SkillsRefreshed, ",") != "claude,antigravity" {
			t.Errorf("SkillsRefreshed = %v, want [claude antigravity]", res.SkillsRefreshed)
		}
		if len(calls) != 1 || calls[0].name != execPath || strings.Join(calls[0].args, " ") != "setup --refresh --json" {
			t.Errorf("unexpected skill refresh command: %v", calls)
		}
	})

	t.Run("downgrade binary lacking setup produces non-fatal warning", func(t *testing.T) {
		var execPath string
		u, ep := newWiredUpdater(t, "v0.2.0", func(_ context.Context, name string, _ ...string) (string, string, error) {
			if name == execPath {
				return "", `h8c: unknown command "setup"`, errors.New("exit status 1")
			}
			return "ActiveState=inactive\n", "", nil
		})
		execPath = ep
		res, err := u.Run(context.Background(), Options{NoRestart: true})
		if err != nil {
			t.Fatalf("update should succeed despite skill refresh failure: %v", err)
		}
		if !res.Updated || len(res.SkillsRefreshed) != 0 || len(res.Warnings) != 1 || !strings.Contains(res.Warnings[0], "unknown command") {
			t.Fatalf("expected non-fatal warning, got res=%+v", res)
		}
	})

	t.Run("check mode and already-up-to-date skip RefreshSkills", func(t *testing.T) {
		called := 0
		u, _ := newWiredUpdater(t, "v0.2.0", func(context.Context, string, ...string) (string, string, error) {
			called++
			return "", "", nil
		})
		if _, err := u.Run(context.Background(), Options{Check: true}); err != nil {
			t.Fatal(err)
		}
		u.CurrentVersion = "v0.3.0"
		if _, err := u.Run(context.Background(), Options{}); err != nil {
			t.Fatal(err)
		}
		if called != 0 {
			t.Errorf("RefreshSkills invoked %d times when no binary was replaced", called)
		}
	})
}
