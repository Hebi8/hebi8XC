package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Hebi8/hebi8XC/internal/node"
	"github.com/Hebi8/hebi8XC/internal/setup"
)

func TestVersionPlainAndJSON(t *testing.T) {
	missingDir := filepath.Join(t.TempDir(), "does-not-exist")

	// Plain text format must remain exact 3 lines for release verification.
	plain := h8c(t, missingDir, "version")
	lines := strings.Split(strings.TrimSuffix(plain, "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("plain version line count = %d, want 3:\n%s", len(lines), plain)
	}
	if !strings.HasPrefix(lines[0], "h8c ") || !strings.HasPrefix(lines[1], "commit ") || !strings.HasPrefix(lines[2], "protocol ") {
		t.Fatalf("unexpected plain version lines: %q", lines)
	}

	// JSON output returns version, commit, and protocol.
	rawJSON := h8c(t, missingDir, "version", "--json")
	var v struct {
		Version  string `json:"version"`
		Commit   string `json:"commit"`
		Protocol int    `json:"protocol"`
	}
	if err := json.Unmarshal([]byte(rawJSON), &v); err != nil {
		t.Fatalf("decoding version JSON: %v\n%s", err, rawJSON)
	}
	if v.Version == "" || v.Commit == "" || v.Protocol != node.Protocol {
		t.Fatalf("unexpected version JSON: %+v", v)
	}

	// Positional args rejected and data dir never created.
	var errOut bytes.Buffer
	if err := run([]string{"--data-dir", missingDir, "version", "extra"}, &errOut); err == nil {
		t.Error("h8c version with extra arg succeeded")
	}
	if _, err := os.Stat(missingDir); !os.IsNotExist(err) {
		t.Errorf("h8c version created data directory %s", missingDir)
	}
}

func TestSetupEnableDisableCLI(t *testing.T) {
	home := t.TempDir()
	if err := os.MkdirAll(filepath.Join(home, ".claude"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(home, ".codex"), 0o755); err != nil {
		t.Fatal(err)
	}

	origSkillFactory := newSkillManager
	t.Cleanup(func() { newSkillManager = origSkillFactory })
	newSkillManager = func() *setup.SkillManager {
		return &setup.SkillManager{
			HomeDir:   func() (string, error) { return home, nil },
			LookupEnv: func(string) (string, bool) { return "", false },
		}
	}

	missingDir := filepath.Join(t.TempDir(), "absent-data")

	// Flags before target work: `h8c setup --dry-run --json all`
	out := h8c(t, missingDir, "setup", "--dry-run", "--json", "all")
	var res setup.SkillResult
	if err := json.Unmarshal([]byte(out), &res); err != nil {
		t.Fatalf("decode setup JSON: %v\n%s", err, out)
	}
	if !res.DryRun || !res.Changed || len(res.Clients) != 3 {
		t.Fatalf("unexpected dry-run setup result: %+v", res)
	}

	// Flags after target work: `h8c enable claude --json`
	out = h8c(t, missingDir, "enable", "claude", "--json")
	if err := json.Unmarshal([]byte(out), &res); err != nil {
		t.Fatal(err)
	}
	if !res.Changed || len(res.Clients) != 1 || res.Clients[0].Name != "claude" || !res.Clients[0].Installed {
		t.Fatalf("unexpected enable claude result: %+v", res)
	}

	// `h8c setup --refresh --json` does NOT install codex.
	out = h8c(t, missingDir, "setup", "--refresh", "--json")
	if err := json.Unmarshal([]byte(out), &res); err != nil {
		t.Fatal(err)
	}
	if res.Changed {
		t.Errorf("refresh after fresh enable should be unchanged: %+v", res)
	}
	if _, err := os.Stat(filepath.Join(home, ".agents", "skills", "h8c", "SKILL.md")); !os.IsNotExist(err) {
		t.Error("setup --refresh unexpectedly installed codex skill")
	}

	// `h8c disable all --dry-run --json` reports claude remove and codex unchanged.
	out = h8c(t, missingDir, "disable", "all", "--dry-run", "--json")
	if err := json.Unmarshal([]byte(out), &res); err != nil {
		t.Fatal(err)
	}
	if !res.Changed || !res.DryRun {
		t.Fatalf("disable dry-run result: %+v", res)
	}

	// Combining --uninstall and --refresh is rejected.
	var errBuf bytes.Buffer
	if err := run([]string{"--data-dir", missingDir, "setup", "--uninstall", "--refresh"}, &errBuf); err == nil {
		t.Error("expected --uninstall + --refresh to fail")
	}

	// Data dir must NOT be created by setup/enable/disable.
	if _, err := os.Stat(missingDir); !os.IsNotExist(err) {
		t.Errorf("setup commands created data directory %s", missingDir)
	}
}

func TestServiceAndUninstallCLI(t *testing.T) {
	root := t.TempDir()
	home := filepath.Join(root, "home")
	binPath := filepath.Join(root, "bin", "h8c")
	if err := os.MkdirAll(filepath.Dir(binPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(binPath, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(home, 0o755); err != nil {
		t.Fatal(err)
	}

	origSvcFactory := newServiceManager
	origSkillFactory := newSkillManager
	origUninstallFactory := newUninstaller
	t.Cleanup(func() {
		newServiceManager = origSvcFactory
		newSkillManager = origSkillFactory
		newUninstaller = origUninstallFactory
	})

	newSkillManager = func() *setup.SkillManager {
		return &setup.SkillManager{
			HomeDir:   func() (string, error) { return home, nil },
			LookupEnv: func(string) (string, bool) { return "", false },
		}
	}
	newServiceManager = func(dir string, explicitDataDir bool) *setup.ServiceManager {
		return &setup.ServiceManager{
			GOOS:            "linux",
			DataDir:         dir,
			ExplicitDataDir: explicitDataDir,
			HomeDir:         func() (string, error) { return home, nil },
			LookupEnv:       func(string) (string, bool) { return "", false },
			LookPath:        func(string) (string, error) { return "", os.ErrNotExist },
			ExecPath:        func() (string, error) { return binPath, nil },
			CheckRunning:    func(context.Context) (bool, error) { return false, nil },
			RunCmd:          func(context.Context, string, ...string) (string, string, error) { return "", "", nil },
		}
	}
	newUninstaller = func(dir string, explicitDataDir bool) *setup.Uninstaller {
		return &setup.Uninstaller{
			GOOS:          "linux",
			DataDir:       dir,
			Service:       newServiceManager(dir, explicitDataDir),
			Skills:        newSkillManager(),
			HomeDir:       func() (string, error) { return home, nil },
			UserConfigDir: func() (string, error) { return filepath.Join(home, ".config"), nil },
			UserCacheDir:  func() (string, error) { return filepath.Join(home, ".cache"), nil },
			TempDir:       func() string { return os.TempDir() },
			Getwd:         func() (string, error) { return filepath.Join(home, "work"), nil },
			LookupEnv:     func(string) (string, bool) { return "", false },
			ExecPath:      func() (string, error) { return binPath, nil },
			CheckRunning:  func(context.Context) (bool, error) { return false, nil },
			IsTerminal:    func() bool { return false },
		}
	}

	missingDir := filepath.Join(root, "absent-data")

	// Flags before action work: `h8c --data-dir <missingDir> service --dry-run --json install --archive --peer desk`
	out := h8c(t, missingDir, "service", "--dry-run", "--json", "install", "--archive", "--peer", "desk")
	var svcRes setup.ServiceResult
	if err := json.Unmarshal([]byte(out), &svcRes); err != nil {
		t.Fatalf("decode service JSON: %v\n%s", err, out)
	}
	if svcRes.Action != "install" || !svcRes.DryRun || svcRes.ServiceName != setup.LinuxServiceName {
		t.Fatalf("unexpected service install result: %+v", svcRes)
	}
	// Explicit --data-dir was forwarded into service args before `up`.
	if len(svcRes.Args) < 3 || svcRes.Args[0] != "--data-dir" || svcRes.Args[2] != "up" {
		t.Errorf("service args = %v, want [--data-dir <abs> up ...]", svcRes.Args)
	}

	// Flags invalid for `service status` are rejected.
	var errBuf bytes.Buffer
	if err := run([]string{"--data-dir", missingDir, "service", "status", "--archive"}, &errBuf); err == nil {
		t.Error("expected `service status --archive` to fail")
	}

	// `h8c uninstall --dry-run --json` does not remove binary or create missingDir.
	out = h8c(t, missingDir, "uninstall", "--dry-run", "--json")
	var uRes setup.UninstallResult
	if err := json.Unmarshal([]byte(out), &uRes); err != nil {
		t.Fatalf("decode uninstall JSON: %v\n%s", err, out)
	}
	if !uRes.DryRun || uRes.Executable != binPath {
		t.Fatalf("unexpected uninstall result: %+v", uRes)
	}
	if _, err := os.Stat(binPath); err != nil {
		t.Error("uninstall --dry-run removed binary")
	}
	if _, err := os.Stat(missingDir); !os.IsNotExist(err) {
		t.Errorf("service/uninstall created absent data dir %s", missingDir)
	}

	// Explicit empty or blank --data-dir is rejected and never falls back to default data dir.
	for _, blank := range []string{"", "   "} {
		errBuf.Reset()
		if err := run([]string{"--data-dir", blank, "uninstall", "--purge", "--yes", "--dry-run"}, &errBuf); err == nil || !strings.Contains(err.Error(), "--data-dir cannot be empty") {
			t.Errorf("--data-dir %q err = %v, want empty error", blank, err)
		}
	}
}
