package update

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/Hebi8/hebi8XC/internal/control"
)

func TestServiceRestartMatrix(t *testing.T) {
	srv := newFakeReleaseServer(t)
	srv.addRelease("v0.2.0", "linux", "amd64", makeTarGz(t, []tarEntry{{name: "h8c", body: []byte("lin-v0.2.0")}}), nil, false, false)
	srv.attachAsset("v0.2.0", "darwin", "arm64", makeTarGz(t, []tarEntry{{name: "h8c", body: []byte("dar-v0.2.0")}}))

	cases := []struct {
		name          string
		goos, goarch  string
		opts          Options
		running       bool
		useSymlink    bool
		runCmd        func(execPath, linkPath, name string, args ...string) (string, string, error)
		wantAction    string
		wantService   string
		wantCmds      int
		wantLastCmd   *recordedCmd
		wantWarn      string
		wantNote      string
		forbidNote    bool
		forbidSpawnUp bool
	}{
		{
			name: "linux matching ExecStart restarts user service", goos: "linux", goarch: "amd64", useSymlink: true,
			runCmd: func(_, linkPath, name string, args ...string) (string, string, error) {
				if name == "systemctl" && len(args) >= 2 && args[1] == "show" {
					return fmt.Sprintf("ActiveState=active\nExecStart={ path=%s ; argv[]=%s up ; ignore_errors=no }\n", linkPath, linkPath), "", nil
				}
				return "", "", nil
			},
			wantAction: "restarted", wantService: "h8c.service", wantCmds: 2,
			wantLastCmd: &recordedCmd{name: "systemctl", args: []string{"--user", "restart", "h8c.service"}},
		},
		{
			name: "linux mismatched ExecStart warns and skips restart", goos: "linux", goarch: "amd64",
			runCmd: func(_, _, _ string, _ ...string) (string, string, error) {
				return "ActiveState=active\nExecStart={ path=/opt/other/h8c ; argv[]=/opt/other/h8c up }\n", "", nil
			},
			wantAction: "skipped", wantCmds: 1, wantWarn: "/opt/other/h8c",
		},
		{
			name: "linux active system unit with matching ExecStart prints sudo hint without running sudo", goos: "linux", goarch: "amd64",
			runCmd: func(execPath, _, name string, args ...string) (string, string, error) {
				if name == "systemctl" && args[0] == "--user" {
					return "ActiveState=inactive\n", "", nil
				}
				if name == "systemctl" && args[0] == "show" {
					return fmt.Sprintf("ActiveState=active\nExecStart={ path=%s ; argv[]=%s up }\n", execPath, execPath), "", nil
				}
				return "", "", errors.New("unexpected")
			},
			wantAction: "manual", wantCmds: 2, wantNote: "sudo systemctl restart h8c.service",
		},
		{
			name: "linux active system unit with mismatched ExecStart warns and skips", goos: "linux", goarch: "amd64",
			runCmd: func(_, _, name string, args ...string) (string, string, error) {
				if name == "systemctl" && args[0] == "--user" {
					return "ActiveState=inactive\n", "", nil
				}
				if name == "systemctl" && args[0] == "show" {
					return "ActiveState=active\nExecStart={ path=/usr/local/bin/h8c ; argv[]=/usr/local/bin/h8c up }\n", "", nil
				}
				return "", "", errors.New("unexpected")
			},
			wantAction: "skipped", wantCmds: 2, forbidNote: true, wantWarn: "system service h8c.service runs /usr/local/bin/h8c",
		},
		{
			name: "macos launchctl kickstart -k on matching program", goos: "darwin", goarch: "arm64",
			runCmd: func(execPath, _, name string, args ...string) (string, string, error) {
				if name == "codesign" {
					return "", "Signature=adhoc\n", nil
				}
				if name == "launchctl" && args[0] == "print" {
					return fmt.Sprintf("gui/501/io.github.hebi8.h8c = {\n\tstate = running\n\tprogram = %s\n}\n", execPath), "", nil
				}
				return "", "", nil
			},
			wantAction: "restarted", wantService: "io.github.hebi8.h8c", wantCmds: 4,
			wantLastCmd: &recordedCmd{name: "launchctl", args: []string{"kickstart", "-k", "gui/501/io.github.hebi8.h8c"}},
		},
		{
			name: "macos launchctl warns and skips on mismatched program", goos: "darwin", goarch: "arm64",
			runCmd: func(_, _, name string, _ ...string) (string, string, error) {
				if name == "codesign" {
					return "", "Signature=adhoc\n", nil
				}
				return "gui/501/io.github.hebi8.h8c = {\n\tprogram = /Users/alice/other/h8c\n}\n", "", nil
			},
			wantAction: "skipped", wantCmds: 3, wantWarn: "/Users/alice/other/h8c",
		},
		{
			name: "--no-restart skips service commands and notes running node", goos: "linux", goarch: "amd64",
			opts: Options{NoRestart: true}, running: true,
			wantAction: "skipped", wantCmds: 0, wantNote: "previous build",
		},
		{
			name: "running unmanaged node prints reminder and never spawns h8c up", goos: "linux", goarch: "amd64", running: true,
			runCmd: func(_, _, _ string, _ ...string) (string, string, error) {
				return "ActiveState=inactive\n", "", errors.New("inactive")
			},
			wantAction: "manual", wantNote: "restart", forbidSpawnUp: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			u, cmds, dir, execPath := setupBinaryUpdater(t, srv, tc.goos, tc.goarch, "v0.1.0", "old")
			linkPath := execPath
			if tc.useSymlink && runtime.GOOS != "windows" {
				linkPath = filepath.Join(dir, "h8c-link")
				if err := os.Symlink(execPath, linkPath); err != nil {
					t.Fatal(err)
				}
			}
			if tc.running {
				u.CheckRunning = func(context.Context) (bool, error) { return true, nil }
			}
			if tc.runCmd != nil {
				u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
					*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
					return tc.runCmd(execPath, linkPath, name, args...)
				}
			}
			res, err := u.Run(context.Background(), tc.opts)
			if err != nil {
				t.Fatal(err)
			}
			if res.ServiceAction != tc.wantAction || (tc.wantService != "" && res.ServiceName != tc.wantService) {
				t.Fatalf("unexpected res: %+v", res)
			}
			if tc.wantCmds >= 0 && !tc.forbidSpawnUp && len(*cmds) != tc.wantCmds {
				t.Fatalf("cmds len = %d, want %d: %v", len(*cmds), tc.wantCmds, *cmds)
			}
			if tc.wantLastCmd != nil && !reflect.DeepEqual((*cmds)[len(*cmds)-1], *tc.wantLastCmd) {
				t.Errorf("last cmd = %v, want %v", (*cmds)[len(*cmds)-1], *tc.wantLastCmd)
			}
			if tc.wantWarn != "" && (len(res.Warnings) == 0 || !strings.Contains(res.Warnings[0], tc.wantWarn)) {
				t.Errorf("warnings = %v, want substring %q", res.Warnings, tc.wantWarn)
			}
			if tc.wantNote != "" && (len(res.Notes) == 0 || !strings.Contains(res.Notes[0], tc.wantNote)) {
				t.Errorf("notes = %v, want substring %q", res.Notes, tc.wantNote)
			}
			if tc.forbidNote && len(res.Notes) != 0 {
				t.Errorf("unexpected notes: %v", res.Notes)
			}
			if tc.forbidSpawnUp {
				for _, c := range *cmds {
					if strings.Contains(c.name, "h8c") || strings.Contains(strings.Join(c.args, " "), "up") {
						t.Errorf("unexpected command spawning h8c up: %v", c)
					}
				}
			}
		})
	}
}

func TestControlSocketRunningDetection(t *testing.T) {
	dir := t.TempDir()
	sock := filepath.Join(dir, "control.sock")
	u := New(dir, sock)

	if running, err := u.isNodeRunning(context.Background()); err != nil || running {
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

	if running, err := u.isNodeRunning(context.Background()); err != nil || !running {
		t.Fatalf("with listening socket: isNodeRunning = (%v, %v), want (true, nil)", running, err)
	}
}

func TestInspectWindowsActionsAndSymlinkAndUnsignedDarwin(t *testing.T) {
	t.Run("windows action path matching", func(t *testing.T) {
		execPath := `C:\Users\alice\bin\h8c.exe`
		if ok, other := inspectWindowsActions([]string{`conhost.exe --headless cmd.exe /d /c ""c:\users\alice\bin\h8c.exe" up --wake-cli "C:\Users\alice\bin\wake-cli.exe""`}, execPath); !ok || other != "" {
			t.Errorf("expected match, got ok=%v other=%q", ok, other)
		}
		if ok, other := inspectWindowsActions([]string{`conhost.exe --headless cmd.exe /d /c ""D:\Program Files\hebi8xc\h8c.exe" up"`}, execPath); ok || other != `D:\Program Files\hebi8xc\h8c.exe` {
			t.Errorf("expected other path, got ok=%v other=%q", ok, other)
		}
		if ok, other := inspectWindowsActions([]string{`conhost.exe --headless cmd.exe /d /c ""%USERPROFILE%\bin\h8c.exe" up"`}, execPath); ok || other != "" {
			t.Errorf("expected neutral env-var action, got ok=%v other=%q", ok, other)
		}
	})

	t.Run("symlink executable resolves target and preserves symlink", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("symlinks require elevated privileges on Windows")
		}
		srv := newFakeReleaseServer(t)
		newBin := []byte("symlink-updated-v0.2.0")
		srv.addRelease("v0.2.0", "linux", "amd64", makeTarGz(t, []tarEntry{{name: "h8c", body: newBin}}), nil, false, false)

		root := t.TempDir()
		realDir, linkDir := filepath.Join(root, "real"), filepath.Join(root, "bin")
		for _, d := range []string{realDir, linkDir} {
			if err := os.MkdirAll(d, 0o755); err != nil {
				t.Fatal(err)
			}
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
		if st, err := os.Lstat(linkBin); err != nil || st.Mode()&os.ModeSymlink == 0 {
			t.Errorf("symlink %s was not preserved: mode=%v err=%v", linkBin, st.Mode(), err)
		}
	})

	t.Run("unsigned darwin binary updates without signing", func(t *testing.T) {
		srv := newFakeReleaseServer(t)
		srv.addRelease("v0.2.0", "darwin", "arm64", makeTarGz(t, []tarEntry{{name: "h8c", body: []byte("macho-new")}}), nil, false, false)
		u, cmds, _, execPath := setupBinaryUpdater(t, srv, "darwin", "arm64", "v0.1.0", "macho-unsigned")
		u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			return "", execPath + ": code object is not signed at all\n", errors.New("exit status 1")
		}
		if res, err := u.Run(context.Background(), Options{NoRestart: true}); err != nil || !res.Updated || res.CodeSigned || len(*cmds) != 2 {
			t.Fatalf("unexpected res=%+v cmds=%v err=%v", res, *cmds, err)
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
				u, _, _, _ := setupBinaryUpdater(t, srv, "linux", "amd64", "v0.1.0", "old")
				if _, err := u.Run(context.Background(), Options{Check: true}); err == nil || !strings.Contains(err.Error(), "prerelease") {
					t.Fatalf("err = %v, want prerelease rejection", err)
				}
			})
		}
	})

	t.Run("uncompressed binary exceeding MaxBinaryBytes is rejected", func(t *testing.T) {
		srv := newFakeReleaseServer(t)
		srv.addRelease("v0.2.0", "linux", "amd64", makeTarGz(t, []tarEntry{{name: "h8c", body: bytes.Repeat([]byte("Z"), 2048)}}), nil, false, false)
		u, _, _, _ := setupBinaryUpdater(t, srv, "linux", "amd64", "v0.1.0", "old")
		u.MaxBinaryBytes = 512
		if _, err := u.Run(context.Background(), Options{NoRestart: true}); err == nil || !strings.Contains(err.Error(), "exceeds size limit") {
			t.Fatalf("err = %v, want binary size limit error", err)
		}
	})
}

func TestWindowsScheduledTaskEnvExpansionAndNoBlindRestart(t *testing.T) {
	srv := newFakeReleaseServer(t)
	srv.addRelease("v0.2.0", "windows", "amd64", makeZip(t, []zipEntry{{name: "h8c.exe", body: []byte("MZ-new-h8c-v0.2.0")}}), nil, false, false)

	envCases := []struct {
		name        string
		inBinSubdir bool
		envKey      string
		envVal      string // empty means unset; "$DIR" substitutes temp dir
		action      string
		wantAction  string
		wantService string
		wantCmds    int
		wantWarn    string
		wantNote    bool
	}{
		{
			name:       "unresolved env var action with running node does not auto-restart task",
			action:     `State=Running` + "\n" + `Action=conhost.exe --headless cmd.exe /d /c ""%USERPROFILE%\bin\h8c.exe" up"` + "\n",
			wantAction: "manual", wantCmds: 1, wantNote: true,
		},
		{
			name:        "expanded env var matching different binary skips restart with warning",
			envKey:      "USERPROFILE",
			envVal:      `C:\Users\alice`,
			action:      `State=Running` + "\n" + `Action=conhost.exe --headless cmd.exe /d /c ""%USERPROFILE%\bin\h8c.exe" up"` + "\n",
			wantAction:  "skipped",
			wantService: windowsTaskName,
			wantCmds:    1,
			wantWarn:    `C:\Users\alice\bin\h8c.exe`,
		},
		{
			name:        "expanded env var matching current binary restarts task",
			inBinSubdir: true,
			envKey:      "LOCALAPPDATA",
			envVal:      "$DIR",
			action:      `State=Running` + "\n" + `Action=conhost.exe --headless cmd.exe /d /c ""%LocalAppData%\bin\h8c.exe" up"` + "\n",
			wantAction:  "restarted",
			wantService: windowsTaskName,
			wantCmds:    2,
		},
	}

	for _, tc := range envCases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			binDir := dir
			if tc.inBinSubdir {
				binDir = filepath.Join(dir, "bin")
				if err := os.MkdirAll(binDir, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			execPath := writeFakeBinary(t, binDir, "h8c.exe", "MZ-old")
			u, cmds := newTestUpdater(t, srv, "windows", "amd64", "v0.1.0", "", execPath)
			u.CheckRunning = func(context.Context) (bool, error) { return true, nil }
			u.LookupEnv = func(k string) (string, bool) {
				if tc.envKey != "" && strings.EqualFold(k, tc.envKey) {
					if tc.envVal == "$DIR" {
						return dir, true
					}
					return tc.envVal, true
				}
				return "", false
			}
			u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
				*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
				if len(args) > 0 && strings.Contains(args[len(args)-1], "Get-ScheduledTask") {
					return tc.action, "", nil
				}
				return "", "", nil
			}
			res, err := u.Run(context.Background(), Options{})
			if err != nil {
				t.Fatalf("update failed: %v", err)
			}
			if res.ServiceAction != tc.wantAction || (tc.wantService != "" && res.ServiceName != tc.wantService) || len(*cmds) != tc.wantCmds {
				t.Fatalf("unexpected res=%+v cmds=%v", res, *cmds)
			}
			if tc.wantWarn != "" && (len(res.Warnings) == 0 || !strings.Contains(res.Warnings[0], tc.wantWarn)) {
				t.Fatalf("warnings = %v, want %q", res.Warnings, tc.wantWarn)
			}
			if tc.wantNote && len(res.Notes) == 0 {
				t.Fatalf("expected manual reminder note, got %+v", res)
			}
		})
	}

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
