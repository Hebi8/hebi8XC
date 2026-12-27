package setup

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/Hebi8/hebi8XC/internal/datadir"
)

func newTestUninstaller(t *testing.T, goos, home, dataDir, binPath string) (*Uninstaller, *[]recordedCmd) {
	t.Helper()
	svc, cmds := newTestServiceManager(t, goos, home, dataDir, nil)
	svc.ExecPath = func() (string, error) { return binPath, nil }
	skills := newTestSkillManager(t, home, nil, []byte("skill"))
	return &Uninstaller{
		GOOS:          goos,
		DataDir:       dataDir,
		Service:       svc,
		Skills:        skills,
		HomeDir:       func() (string, error) { return home, nil },
		UserConfigDir: func() (string, error) { return filepath.Join(home, ".config"), nil },
		UserCacheDir:  func() (string, error) { return filepath.Join(home, ".cache"), nil },
		TempDir:       func() string { return os.TempDir() },
		Getwd:         func() (string, error) { return filepath.Join(home, "work"), nil },
		LookupEnv:     func(string) (string, bool) { return "", false },
		ExecPath:      func() (string, error) { return binPath, nil },
		GetPID:        func() int { return 31337 },
		CheckRunning:  func(context.Context) (bool, error) { return false, nil },
		IsTerminal:    func() bool { return false },
	}, cmds
}

func TestUninstallPreserveKeepConfigsAndForeignService(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	home := filepath.Join(root, "home")
	dataDir := filepath.Join(home, ".config", "hebi8xc")
	binPath := filepath.Join(home, ".local", "bin", "h8c")
	writeTestFile(t, binPath, "#!/bin/sh\n", 0o755)
	writeTestFile(t, filepath.Join(dataDir, "node.key"), "secret-key", 0o600)
	writeTestFile(t, filepath.Join(dataDir, "sessions.db"), "db", 0o600)
	claudeSkill := filepath.Join(home, ".claude", "skills", "h8c", "SKILL.md")
	writeTestFile(t, claudeSkill, "skill", 0o644)

	// Seed a macOS launchd plist pointing to THIS binary.
	plistPath := filepath.Join(home, "Library", "LaunchAgents", DarwinServiceLabel+".plist")
	plistData, err := RenderDarwinPlist(binPath, []string{"up"}, filepath.Join(home, "Library", "Logs", "h8c.log"))
	if err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, plistPath, string(plistData), 0o644)

	u, _ := newTestUninstaller(t, "darwin", home, dataDir, binPath)

	// Dry-run mutates nothing.
	dryRes, err := u.Run(context.Background(), UninstallOptions{DryRun: true})
	if err != nil {
		t.Fatalf("dry-run uninstall: %v", err)
	}
	if !dryRes.DryRun || dryRes.ServiceAction != "uninstalled" || len(dryRes.PreservedPaths) != 1 {
		t.Fatalf("unexpected dry-run res: %+v", dryRes)
	}
	for _, p := range []string{binPath, claudeSkill, plistPath, filepath.Join(dataDir, "node.key")} {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("dry-run removed %s", p)
		}
	}

	// Real uninstall without --purge preserves dataDir, removes service/skills/binary.
	res, err := u.Run(context.Background(), UninstallOptions{})
	if err != nil {
		t.Fatalf("uninstall: %v", err)
	}
	if res.ServiceAction != "uninstalled" || len(res.PreservedPaths) != 1 || res.PreservedPaths[0] != dataDir {
		t.Fatalf("unexpected uninstall res: %+v", res)
	}
	if len(res.Notes) == 0 || !strings.Contains(res.Notes[0], "--purge") {
		t.Errorf("expected --purge preservation note, got %v", res.Notes)
	}
	for _, gone := range []string{binPath, claudeSkill, plistPath} {
		if _, err := os.Lstat(gone); !os.IsNotExist(err) {
			t.Errorf("%s was not removed", gone)
		}
	}
	if _, err := os.Stat(filepath.Join(dataDir, "node.key")); err != nil {
		t.Error("node.key was not preserved without --purge")
	}

	// --keep-configs preserves skills; foreign service pointing elsewhere is left intact with warning.
	writeTestFile(t, binPath, "#!/bin/sh\n", 0o755)
	writeTestFile(t, claudeSkill, "skill", 0o644)
	otherPlist, err := RenderDarwinPlist(filepath.Join(home, "other", "h8c"), []string{"up"}, filepath.Join(home, "Library", "Logs", "h8c.log"))
	if err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, plistPath, string(otherPlist), 0o644)
	u.Service.RunCmd = func(_ context.Context, _ string, _ ...string) (string, string, error) {
		return "", "not loaded", errors.New("not loaded")
	}

	res2, err := u.Run(context.Background(), UninstallOptions{KeepConfigs: true})
	if err != nil {
		t.Fatalf("uninstall --keep-configs: %v", err)
	}
	if res2.ServiceAction != "skipped" || len(res2.Warnings) == 0 {
		t.Fatalf("expected foreign service skipped with warning: %+v", res2)
	}
	if _, err := os.Stat(plistPath); err != nil {
		t.Error("foreign service plist was deleted")
	}
	if _, err := os.Stat(claudeSkill); err != nil {
		t.Error("--keep-configs removed claude SKILL.md")
	}
}

func TestUninstallPurgeProtectedPathsAndSafetyGuards(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	home := filepath.Join(root, "home")
	work := filepath.Join(home, "work")
	binPath := filepath.Join(home, "opt", "h8c")
	mkdirAll(t, work)
	writeTestFile(t, binPath, "#!/bin/sh\n", 0o755)

	xdgCfg := filepath.Join(home, "xdg-config")
	xdgData := filepath.Join(home, "xdg-data")
	xdgCache := filepath.Join(home, "xdg-cache")

	protectedCases := []struct {
		name string
		dir  string
	}{
		{"empty", ""},
		{"dot", "."},
		{"root", string(filepath.Separator)},
		{"home", home},
		{"home_config", filepath.Join(home, ".config")},
		{"home_local", filepath.Join(home, ".local")},
		{"home_local_share", filepath.Join(home, ".local", "share")},
		{"home_local_bin", filepath.Join(home, ".local", "bin")},
		{"home_cache", filepath.Join(home, ".cache")},
		{"tempdir", os.TempDir()},
		{"cwd", work},
		{"ancestor_of_cwd", filepath.Dir(work)},
		{"ancestor_of_exe", filepath.Dir(binPath)},
		{"xdg_config", xdgCfg},
		{"xdg_data", xdgData},
		{"xdg_cache", xdgCache},
	}

	if runtime.GOOS != "windows" {
		homeLink := filepath.Join(root, "link-to-home")
		if err := os.Symlink(home, homeLink); err != nil {
			t.Fatal(err)
		}
		protectedCases = append(protectedCases, struct {
			name string
			dir  string
		}{"symlink_to_home", homeLink})
	}

	for _, tc := range protectedCases {
		t.Run("refuse_"+tc.name, func(t *testing.T) {
			u, _ := newTestUninstaller(t, "linux", home, tc.dir, binPath)
			u.LookupEnv = func(k string) (string, bool) {
				switch k {
				case "XDG_CONFIG_HOME":
					return xdgCfg, true
				case "XDG_DATA_HOME":
					return xdgData, true
				case "XDG_CACHE_HOME":
					return xdgCache, true
				}
				return "", false
			}
			if _, err := u.Run(context.Background(), UninstallOptions{Purge: true, Yes: true, DryRun: true}); err == nil {
				t.Errorf("expected purge of %q (%s) to be refused", tc.dir, tc.name)
			}
		})
	}

	// Refuse directory as --bin.
	uDirBin, _ := newTestUninstaller(t, "linux", home, filepath.Join(home, ".config", "hebi8xc"), binPath)
	if _, err := uDirBin.Run(context.Background(), UninstallOptions{Bin: home, DryRun: true}); err == nil || !strings.Contains(err.Error(), "directory") {
		t.Errorf("directory --bin err = %v", err)
	}
}

func TestUninstallPurgeTTYPromptRunningLockAndWindowsRename(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	home := filepath.Join(root, "home")
	dataDir := filepath.Join(home, ".config", "hebi8xc")
	binPath := filepath.Join(home, "bin", "h8c")
	writeTestFile(t, binPath, "#!/bin/sh\n", 0o755)
	writeTestFile(t, filepath.Join(dataDir, "node.key"), "k", 0o600)

	// Non-TTY --purge without --yes is refused.
	u, _ := newTestUninstaller(t, "linux", home, dataDir, binPath)
	if _, err := u.Run(context.Background(), UninstallOptions{Purge: true}); err == nil || !strings.Contains(err.Error(), "requires --yes") {
		t.Fatalf("non-TTY purge err = %v", err)
	}

	// TTY prompt answering "n" cancels without deleting anything.
	var promptOut bytes.Buffer
	u.IsTerminal = func() bool { return true }
	u.PromptIn = strings.NewReader("n\n")
	u.PromptOut = &promptOut
	if _, err := u.Run(context.Background(), UninstallOptions{Purge: true}); err == nil || !strings.Contains(err.Error(), "cancelled") {
		t.Fatalf("declined prompt err = %v", err)
	}
	if !strings.Contains(promptOut.String(), "[y/N]:") || !strings.Contains(promptOut.String(), dataDir) {
		t.Errorf("unexpected prompt output:\n%s", promptOut.String())
	}
	if _, err := os.Stat(dataDir); err != nil {
		t.Error("cancelled purge deleted dataDir")
	}

	// Running node holding datadir.Lock blocks --purge cleanly.
	unlock, err := datadir.Lock(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	u.PromptIn = strings.NewReader("y\n")
	if _, err := u.Run(context.Background(), UninstallOptions{Purge: true, Yes: true}); err == nil || !strings.Contains(err.Error(), "still running") {
		unlock()
		t.Fatalf("locked dataDir purge err = %v", err)
	}
	unlock()
	if _, err := os.Stat(binPath); err != nil {
		t.Error("blocked purge deleted binary")
	}

	// After lock released, TTY prompt "yes" completes purge.
	u.PromptIn = strings.NewReader("yes\n")
	res, err := u.Run(context.Background(), UninstallOptions{Purge: true})
	if err != nil {
		t.Fatalf("confirmed purge: %v", err)
	}
	if len(res.RemovedPaths) < 2 {
		t.Fatalf("unexpected removed paths: %v", res.RemovedPaths)
	}
	if _, err := os.Lstat(dataDir); !os.IsNotExist(err) {
		t.Error("purged dataDir still exists")
	}
	if _, err := os.Lstat(binPath); !os.IsNotExist(err) {
		t.Error("binary still exists after uninstall")
	}

	// Windows binary removal: renames to .old and records note if locked on delete.
	winBin := filepath.Join(root, "winbin", "h8c.exe")
	writeTestFile(t, winBin, "MZ", 0o755)
	uWin, _ := newTestUninstaller(t, "windows", home, filepath.Join(home, "win-data"), winBin)
	uWin.Service.RunCmd = func(context.Context, string, ...string) (string, string, error) {
		return "", "not found", errors.New("not found")
	}
	uWin.Remove = func(p string) error {
		if _, err := os.Stat(p); err != nil {
			return err
		}
		if strings.HasSuffix(p, ".old") {
			return errors.New("sharing violation")
		}
		return os.Remove(p)
	}
	winRes, err := uWin.Run(context.Background(), UninstallOptions{KeepConfigs: true})
	if err != nil {
		t.Fatalf("windows uninstall: %v", err)
	}
	if _, err := os.Stat(winBin + ".old"); err != nil {
		t.Errorf("expected binary moved to .old: %v", err)
	}
	if len(winRes.Notes) == 0 || !strings.Contains(winRes.Notes[0], ".old") {
		t.Errorf("expected locked .old note, got %v", winRes.Notes)
	}
}

func TestUninstallPurgePathResolutionAndLockSafety(t *testing.T) {
	t.Parallel()

	t.Run("symlink dotdot traversal to HOME is refused and never deletes HOME", func(t *testing.T) {
		t.Parallel()
		if runtime.GOOS == "windows" {
			t.Skip("symlinks require elevated privileges on Windows")
		}
		root := t.TempDir()
		elsewhere := filepath.Join(root, "elsewhere")
		home := filepath.Join(elsewhere, "home")
		target := filepath.Join(elsewhere, "target")
		sub := filepath.Join(root, "sub")
		binPath := filepath.Join(root, "bin", "h8c")
		writeTestFile(t, filepath.Join(home, "keep.txt"), "important", 0o600)
		mkdirAll(t, target)
		mkdirAll(t, sub)
		writeTestFile(t, binPath, "#!/bin/sh\n", 0o755)
		link := filepath.Join(sub, "link")
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}

		// Raw path sub/link/../home lexically collapses to sub/home, but OS traversal hits elsewhere/home ($HOME).
		u, _ := newTestUninstaller(t, "linux", home, link+"/../home", binPath)
		if _, err := u.Run(context.Background(), UninstallOptions{Purge: true, Yes: true}); err == nil {
			t.Fatal("expected symlink dotdot traversal into HOME to be refused")
		}
		if _, err := os.Stat(filepath.Join(home, "keep.txt")); err != nil {
			t.Fatal("HOME file was deleted by symlink dotdot purge")
		}

		// Ambiguous symlink dotdot path (where symlink traversal hits elsewhere/safe-data
		// while lexical cleaning hits sub/safe-data) is refused rather than deleting either.
		elsewhereData := filepath.Join(elsewhere, "safe-data")
		subData := filepath.Join(sub, "safe-data")
		writeTestFile(t, filepath.Join(elsewhereData, "keep.txt"), "elsewhere", 0o600)
		writeTestFile(t, filepath.Join(subData, "keep.txt"), "sub", 0o600)
		uAmb, _ := newTestUninstaller(t, "linux", home, link+"/../safe-data", binPath)
		if _, err := uAmb.Run(context.Background(), UninstallOptions{Purge: true, Yes: true}); err == nil || !strings.Contains(err.Error(), "ambiguous") {
			t.Fatalf("expected ambiguous symlink dotdot path to be refused, got err = %v", err)
		}
		if _, err := os.Stat(filepath.Join(elsewhereData, "keep.txt")); err != nil {
			t.Fatal("elsewhere/safe-data was deleted on ambiguous path")
		}
		if _, err := os.Stat(filepath.Join(subData, "keep.txt")); err != nil {
			t.Fatal("sub/safe-data was deleted on ambiguous path")
		}

		// Direct symlink to a valid directory locks the real resolved target, blocking purge when locked.
		directLink := filepath.Join(sub, "direct-data-link")
		if err := os.Symlink(elsewhereData, directLink); err != nil {
			t.Fatal(err)
		}
		unlock, err := datadir.Lock(elsewhereData)
		if err != nil {
			t.Fatal(err)
		}
		defer unlock()
		uSafe, _ := newTestUninstaller(t, "linux", home, directLink, binPath)
		if _, err := uSafe.Run(context.Background(), UninstallOptions{Purge: true, Yes: true}); err == nil || !strings.Contains(err.Error(), "still running") {
			t.Fatalf("expected locked resolved target to block purge, got err = %v", err)
		}
		if _, err := os.Stat(filepath.Join(elsewhereData, "keep.txt")); err != nil {
			t.Fatal("locked resolved safe-data was deleted")
		}
	})

	t.Run("purge refuses regular file and symlink to regular file before any teardown", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		home := filepath.Join(root, "home")
		binPath := filepath.Join(root, "bin", "h8c")
		noteFile := filepath.Join(root, "notes.txt")
		skillFile := filepath.Join(home, ".claude", "skills", "h8c", "SKILL.md")
		writeTestFile(t, binPath, "#!/bin/sh\n", 0o755)
		writeTestFile(t, noteFile, "do-not-delete", 0o600)
		writeTestFile(t, skillFile, "skill", 0o644)

		uFile, _ := newTestUninstaller(t, "linux", home, noteFile, binPath)
		if _, err := uFile.Run(context.Background(), UninstallOptions{Purge: true, Yes: true}); err == nil || !strings.Contains(err.Error(), "not a directory") {
			t.Fatalf("expected regular file purge target to be refused, got err = %v", err)
		}
		if got, err := os.ReadFile(noteFile); err != nil || string(got) != "do-not-delete" {
			t.Fatalf("regular file was modified or deleted: (%q, %v)", got, err)
		}
		if _, err := os.Stat(binPath); err != nil {
			t.Fatal("binary was removed despite invalid purge target")
		}
		if _, err := os.Stat(skillFile); err != nil {
			t.Fatal("skill was removed despite invalid purge target")
		}

		if runtime.GOOS != "windows" {
			fileLink := filepath.Join(root, "archive-link")
			if err := os.Symlink(noteFile, fileLink); err != nil {
				t.Fatal(err)
			}
			uLink, _ := newTestUninstaller(t, "linux", home, fileLink, binPath)
			if _, err := uLink.Run(context.Background(), UninstallOptions{Purge: true, Yes: true}); err == nil || !strings.Contains(err.Error(), "not a directory") {
				t.Fatalf("expected symlink-to-file purge target to be refused, got err = %v", err)
			}
			if got, err := os.ReadFile(noteFile); err != nil || string(got) != "do-not-delete" {
				t.Fatalf("symlinked regular file was deleted: (%q, %v)", got, err)
			}
			if _, err := os.Lstat(fileLink); err != nil {
				t.Fatalf("symlink itself was removed: %v", err)
			}
		}
	})

	t.Run("trailing space in data-dir never trims to adjacent directory", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		home := filepath.Join(root, "home")
		adjacent := filepath.Join(home, "data")
		spaced := filepath.Join(home, "data ")
		binPath := filepath.Join(root, "bin", "h8c")
		writeTestFile(t, filepath.Join(adjacent, "sessions.db"), "keep-me", 0o600)
		writeTestFile(t, filepath.Join(spaced, "marker"), "delete-me", 0o600)
		writeTestFile(t, binPath, "#!/bin/sh\n", 0o755)

		u, _ := newTestUninstaller(t, "linux", home, spaced, binPath)
		if _, err := u.Run(context.Background(), UninstallOptions{Purge: true, Yes: true, KeepConfigs: true}); err != nil {
			t.Fatalf("purge spaced dir: %v", err)
		}
		if _, err := os.Lstat(spaced); !os.IsNotExist(err) {
			t.Error("spaced target directory was not removed")
		}
		if got, err := os.ReadFile(filepath.Join(adjacent, "sessions.db")); err != nil || string(got) != "keep-me" {
			t.Fatalf("adjacent data directory was harmed: (%q, %v)", got, err)
		}
	})

	t.Run("node lock remains held throughout skill cleanup window", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		home := filepath.Join(root, "home")
		dataDir := filepath.Join(home, ".config", "hebi8xc")
		binPath := filepath.Join(root, "bin", "h8c")
		writeTestFile(t, filepath.Join(dataDir, "sessions.db"), "db", 0o600)
		writeTestFile(t, filepath.Join(home, ".claude", "skills", "h8c", "SKILL.md"), "s", 0o644)
		writeTestFile(t, binPath, "#!/bin/sh\n", 0o755)

		u, _ := newTestUninstaller(t, "linux", home, dataDir, binPath)
		skillCalls := 0
		lockHeldDuringSkills := false
		u.Skills.HomeDir = func() (string, error) {
			skillCalls++
			// First call is dry-run planning; second call runs right after Step 5 acquires the lock.
			if skillCalls == 2 {
				ul, err := datadir.Lock(dataDir)
				if errors.Is(err, datadir.ErrLocked) {
					lockHeldDuringSkills = true
				} else if err == nil {
					ul()
				}
			}
			return home, nil
		}
		if _, err := u.Run(context.Background(), UninstallOptions{Purge: true, Yes: true}); err != nil {
			t.Fatalf("purge with lock check: %v", err)
		}
		if !lockHeldDuringSkills {
			t.Fatal("datadir.Lock was NOT held during skill cleanup window")
		}
	})
}

func TestUninstallServiceOwnershipConflicts(t *testing.T) {
	t.Parallel()

	t.Run("launchd loaded A vs on-disk plist B conflict preserves B plist", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		home := filepath.Join(root, "home")
		binA := filepath.Join(root, "binA", "h8c")
		binB := filepath.Join(root, "binB", "h8c")
		writeTestFile(t, binA, "#!/bin/sh\n", 0o755)
		writeTestFile(t, binB, "#!/bin/sh\n", 0o755)
		plistPath := filepath.Join(home, "Library", "LaunchAgents", DarwinServiceLabel+".plist")
		plistB, err := RenderDarwinPlist(binB, []string{"up"}, filepath.Join(home, "Library", "Logs", "h8c.log"))
		if err != nil {
			t.Fatal(err)
		}
		writeTestFile(t, plistPath, string(plistB), 0o644)

		u, cmds := newTestUninstaller(t, "darwin", home, filepath.Join(home, ".config", "hebi8xc"), binA)
		u.Service.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			return "gui/501/io.github.hebi8.h8c = {\n\tprogram = " + binA + "\n}\n", "", nil
		}
		res, err := u.Run(context.Background(), UninstallOptions{KeepConfigs: true})
		if err != nil {
			t.Fatalf("uninstall A: %v", err)
		}
		if res.ServiceAction != "skipped" || len(res.Warnings) == 0 {
			t.Fatalf("expected conflict skip with warning, got %+v", res)
		}
		if _, err := os.Stat(plistPath); err != nil {
			t.Fatal("conflicting plist belonging to B was deleted")
		}

		// Unparseable (e.g. binary-encoded) on-disk plist with loaded A must also skip and preserve plist.
		writeTestFile(t, plistPath, "bplist00\x00\x01opaque-binary-plist", 0o644)
		*cmds = nil
		binA2 := filepath.Join(root, "binA2", "h8c")
		writeTestFile(t, binA2, "#!/bin/sh\n", 0o755)
		uBinPlist, _ := newTestUninstaller(t, "darwin", home, filepath.Join(home, ".config", "hebi8xc"), binA2)
		uBinPlist.Service.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			return "gui/501/io.github.hebi8.h8c = {\n\tprogram = " + binA2 + "\n}\n", "", nil
		}
		resBin, err := uBinPlist.Run(context.Background(), UninstallOptions{KeepConfigs: true})
		if err != nil {
			t.Fatalf("uninstall with binary plist: %v", err)
		}
		if resBin.ServiceAction != "skipped" || len(resBin.Warnings) == 0 {
			t.Fatalf("expected unparseable plist skip with warning, got %+v", resBin)
		}
		if _, err := os.Stat(plistPath); err != nil {
			t.Fatal("unparseable on-disk plist was deleted")
		}
	})

	t.Run("windows apostrophe path and undetermined task skip foreign uninstall", func(t *testing.T) {
		t.Parallel()
		root := t.TempDir()
		home := filepath.Join(root, "home")
		otherBin := `C:\Users\alice\other\h8c.exe`
		u, cmds := newTestUninstaller(t, "windows", home, filepath.Join(home, "data"), otherBin)
		u.Service.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			return "State=Running\nAction=conhost.exe --headless cmd.exe /d /c \"\"C:\\Users\\alice\\Alice's Bin\\h8c.exe\" up\"\n", "", nil
		}
		res, err := u.Run(context.Background(), UninstallOptions{KeepConfigs: true, DryRun: true})
		if err != nil {
			t.Fatalf("windows foreign uninstall: %v", err)
		}
		if res.ServiceAction != "skipped" || len(res.Warnings) == 0 || !strings.Contains(res.Warnings[0], `Alice's Bin\h8c.exe`) {
			t.Fatalf("expected apostrophe path mismatch warning, got %+v", res)
		}
		if len(*cmds) != 1 {
			t.Errorf("foreign task must not be unregistered; cmds = %v", *cmds)
		}

		// Undetermined executable also skips rather than unregistering blindly.
		*cmds = nil
		u.Service.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
			*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			return "State=Running\nAction=conhost.exe --headless cmd.exe /d /c \"\"%CUSTOM_UNKNOWN%\\h8c.exe\" up\"\n", "", nil
		}
		res2, err := u.Run(context.Background(), UninstallOptions{KeepConfigs: true, DryRun: true})
		if err != nil || res2.ServiceAction != "skipped" || len(res2.Warnings) == 0 {
			t.Fatalf("expected undetermined task skipped with warning, got (%+v, %v)", res2, err)
		}
	})
}
