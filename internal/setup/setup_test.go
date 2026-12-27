package setup

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestSkillInstallDetectionIdempotenceAndZeroMCPMutation(t *testing.T) {
	t.Parallel()
	home := t.TempDir()
	want := []byte("---\nname: h8c\n---\n# canonical\n")

	// Seed agent configs: Claude via .claude.json only, Codex with duplicate
	// legacy skill dir, Antigravity absent (should be skipped in "all" mode).
	claudeJSON := filepath.Join(home, ".claude.json")
	claudeSettings := filepath.Join(home, ".claude", "settings.json")
	codexTOML := filepath.Join(home, ".codex", "config.toml")
	agyConfig := filepath.Join(home, ".gemini", "config", "config.json")
	writeTestFile(t, claudeJSON, `{"mcpServers":{"h8s":{"command":"h8s"}}}`, 0o600)
	writeTestFile(t, codexTOML, "[mcp_servers.h8s]\ncommand = \"h8s\"\n", 0o600)
	dupCodexSkill := filepath.Join(home, ".codex", "skills", "h8c", "SKILL.md")
	writeTestFile(t, dupCodexSkill, "stale duplicate", 0o644)

	mgr := newTestSkillManager(t, home, nil, want)

	// Dry-run reports planned changes without mutating disk.
	dryRes, err := mgr.Install(SkillOptions{Target: TargetAll, DryRun: true})
	if err != nil {
		t.Fatalf("dry-run install: %v", err)
	}
	if !dryRes.DryRun || !dryRes.Changed {
		t.Fatalf("unexpected dry-run result: %+v", dryRes)
	}
	if c := clientByName(t, dryRes, ClientAntigravity); !c.Skipped || c.Installed || c.Changed {
		t.Errorf("antigravity dry-run = %+v, want skipped", c)
	}
	if _, err := os.Lstat(filepath.Join(home, ".claude", "skills", "h8c", "SKILL.md")); !os.IsNotExist(err) {
		t.Error("dry-run created claude SKILL.md")
	}
	if _, err := os.Lstat(dupCodexSkill); err != nil {
		t.Error("dry-run removed duplicate codex skill")
	}

	// Real install: installs claude and codex, cleans duplicate codex dir, skips antigravity.
	res, err := mgr.Install(SkillOptions{Target: TargetAll})
	if err != nil {
		t.Fatalf("install: %v", err)
	}
	if !res.Changed || res.DryRun {
		t.Fatalf("install result = %+v", res)
	}
	claudeSkill := filepath.Join(home, ".claude", "skills", "h8c", "SKILL.md")
	codexSkill := filepath.Join(home, ".agents", "skills", "h8c", "SKILL.md")
	for _, p := range []string{claudeSkill, codexSkill} {
		got, err := os.ReadFile(p)
		if err != nil || !bytes.Equal(got, want) {
			t.Errorf("read %s = (%q, %v), want %q", p, got, err, want)
		}
	}
	if _, err := os.Lstat(filepath.Join(home, ".codex", "skills", "h8c")); !os.IsNotExist(err) {
		t.Error("duplicate ~/.codex/skills/h8c was not removed")
	}
	if c := clientByName(t, res, ClientCodex); len(c.Files) != 2 || c.Files[0].Action != "create" || c.Files[1].Action != "remove" {
		t.Errorf("codex files = %+v, want create + remove duplicate", c.Files)
	}
	if c := clientByName(t, res, ClientAntigravity); !c.Skipped || c.Installed {
		t.Errorf("antigravity = %+v, want skipped", c)
	}

	// Idempotent second run reports Changed: false and Files: nil.
	again, err := mgr.Enable(SkillOptions{Target: TargetAll})
	if err != nil {
		t.Fatalf("second install: %v", err)
	}
	if again.Changed {
		t.Errorf("second install reported Changed=true: %+v", again)
	}
	for _, name := range []string{ClientClaude, ClientCodex} {
		if c := clientByName(t, again, name); c.Changed || c.Files != nil || !c.Installed {
			t.Errorf("%s second install = %+v, want unchanged with nil files", name, c)
		}
	}

	// Explicit single target never skips even when undetected.
	agyRes, err := mgr.Install(SkillOptions{Target: ClientAntigravity})
	if err != nil {
		t.Fatalf("explicit antigravity install: %v", err)
	}
	if !agyRes.Changed || len(agyRes.Clients) != 1 || agyRes.Clients[0].Skipped || !agyRes.Clients[0].Installed {
		t.Fatalf("explicit antigravity = %+v", agyRes)
	}

	// Verify ZERO MCP config files were touched or created.
	if got, _ := os.ReadFile(claudeJSON); string(got) != `{"mcpServers":{"h8s":{"command":"h8s"}}}` {
		t.Errorf(".claude.json mutated: %q", got)
	}
	if got, _ := os.ReadFile(codexTOML); string(got) != "[mcp_servers.h8s]\ncommand = \"h8s\"\n" {
		t.Errorf(".codex/config.toml mutated: %q", got)
	}
	for _, absent := range []string{claudeSettings, agyConfig} {
		if _, err := os.Stat(absent); !os.IsNotExist(err) {
			t.Errorf("unexpected MCP config file created: %s", absent)
		}
	}
}

func TestSkillEnvOverridesAndCustomCodexHome(t *testing.T) {
	t.Parallel()
	home := t.TempDir()
	customClaude := filepath.Join(home, "custom-claude")
	customCodex := filepath.Join(home, "custom-codex")
	customAgy := filepath.Join(home, "custom-agy")
	for _, d := range []string{customClaude, customCodex, customAgy} {
		mkdirAll(t, d)
	}
	want := []byte("skill v1\n")
	mgr := newTestSkillManager(t, home, map[string]string{
		"CLAUDE_CONFIG_DIR": customClaude,
		"CODEX_HOME":        customCodex,
		"GEMINI_CONFIG_DIR": customAgy,
	}, want)

	res, err := mgr.Install(SkillOptions{Target: TargetAll})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Changed {
		t.Fatalf("expected Changed=true: %+v", res)
	}
	for _, p := range []string{
		filepath.Join(customClaude, "skills", "h8c", "SKILL.md"),
		filepath.Join(customCodex, "skills", "h8c", "SKILL.md"),
		filepath.Join(customAgy, "skills", "h8c", "SKILL.md"),
	} {
		if got, err := os.ReadFile(p); err != nil || !bytes.Equal(got, want) {
			t.Errorf("expected %s to contain skill, got (%q, %v)", p, got, err)
		}
	}
	// Custom CODEX_HOME must NOT write to ~/.agents/skills/h8c.
	if _, err := os.Stat(filepath.Join(home, ".agents", "skills", "h8c", "SKILL.md")); !os.IsNotExist(err) {
		t.Error("custom CODEX_HOME unexpectedly wrote to ~/.agents/skills/h8c")
	}

	// CODEX_HOME explicitly pointing to <home>/.codex still uses canonical ~/.agents/skills/h8c.
	defaultCodex := filepath.Join(home, ".codex")
	mkdirAll(t, defaultCodex)
	mgrStd := newTestSkillManager(t, home, map[string]string{"CODEX_HOME": defaultCodex}, want)
	if _, err := mgrStd.Install(SkillOptions{Target: ClientCodex}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(home, ".agents", "skills", "h8c", "SKILL.md")); err != nil {
		t.Errorf("standard CODEX_HOME did not install to ~/.agents/skills/h8c: %v", err)
	}
}

func TestSkillSymlinkSafety(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("symlinks require elevated privileges on Windows")
	}
	home := t.TempDir()
	outsideDir := t.TempDir()
	outsideTargetDir := filepath.Join(outsideDir, "shared-skill")
	outsideSkill := filepath.Join(outsideTargetDir, "SKILL.md")
	writeTestFile(t, outsideSkill, "do-not-overwrite-me", 0o644)

	// Claude: symlinked skill directory pointing outside.
	mkdirAll(t, filepath.Join(home, ".claude", "skills"))
	claudeDirLink := filepath.Join(home, ".claude", "skills", "h8c")
	if err := os.Symlink(outsideTargetDir, claudeDirLink); err != nil {
		t.Fatal(err)
	}

	// Antigravity: real skill dir with symlinked SKILL.md pointing outside.
	agySkillDir := filepath.Join(home, ".gemini", "config", "skills", "h8c")
	mkdirAll(t, agySkillDir)
	agyFileLink := filepath.Join(agySkillDir, "SKILL.md")
	if err := os.Symlink(outsideSkill, agyFileLink); err != nil {
		t.Fatal(err)
	}

	want := []byte("fresh canonical skill\n")
	mgr := newTestSkillManager(t, home, nil, want)
	res, err := mgr.Install(SkillOptions{Target: TargetAll})
	if err != nil {
		t.Fatalf("install over symlinks: %v", err)
	}
	if !res.Changed {
		t.Fatalf("expected Changed=true: %+v", res)
	}

	// External symlink target must be completely untouched.
	if got, _ := os.ReadFile(outsideSkill); string(got) != "do-not-overwrite-me" {
		t.Fatalf("external symlink target was overwritten: %q", got)
	}

	// Both paths must now be real dir/file, not symlinks.
	if fi, err := os.Lstat(claudeDirLink); err != nil || fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
		t.Errorf("claude skill dir is not a real directory: %v (%v)", fi, err)
	}
	if fi, err := os.Lstat(agyFileLink); err != nil || fi.Mode()&os.ModeSymlink != 0 {
		t.Errorf("antigravity SKILL.md is still a symlink: %v (%v)", fi, err)
	}
	for _, p := range []string{filepath.Join(claudeDirLink, "SKILL.md"), agyFileLink} {
		if got, err := os.ReadFile(p); err != nil || !bytes.Equal(got, want) {
			t.Errorf("%s = (%q, %v), want %q", p, got, err, want)
		}
	}
}

func TestSkillRefreshAndDisableOrphans(t *testing.T) {
	t.Parallel()
	home := t.TempDir()
	// Codex is detected (config dir exists) but does NOT have SKILL.md installed.
	mkdirAll(t, filepath.Join(home, ".codex"))
	// Claude has an outdated SKILL.md.
	claudeSkill := filepath.Join(home, ".claude", "skills", "h8c", "SKILL.md")
	writeTestFile(t, claudeSkill, "old v0.1", 0o644)
	// Antigravity has an orphaned SKILL.md with no other files in ~/.gemini/config.
	agySkill := filepath.Join(home, ".gemini", "config", "skills", "h8c", "SKILL.md")
	writeTestFile(t, agySkill, "current v0.2", 0o644)

	mgr := newTestSkillManager(t, home, nil, []byte("current v0.2"))

	// Refresh updates claude, keeps antigravity unchanged, and does NOT install codex.
	refRes, err := mgr.Refresh(SkillOptions{Target: TargetAll})
	if err != nil {
		t.Fatalf("refresh: %v", err)
	}
	if !refRes.Changed {
		t.Fatalf("expected refresh Changed=true: %+v", refRes)
	}
	if c := clientByName(t, refRes, ClientClaude); !c.Changed || !c.Installed || len(c.Files) != 1 || c.Files[0].Action != "update" {
		t.Errorf("claude refresh = %+v", c)
	}
	if c := clientByName(t, refRes, ClientAntigravity); c.Changed || !c.Installed || c.Files != nil {
		t.Errorf("antigravity refresh = %+v", c)
	}
	if c := clientByName(t, refRes, ClientCodex); c.Changed || c.Installed {
		t.Errorf("codex refresh = %+v, must not install", c)
	}
	if _, err := os.Lstat(filepath.Join(home, ".agents", "skills", "h8c", "SKILL.md")); !os.IsNotExist(err) {
		t.Error("refresh unexpectedly created codex SKILL.md")
	}

	// Disable dry-run contract for Spine.app: installed -> changed:true + remove, uninstalled -> changed:false + empty files.
	disDry, err := mgr.Disable(SkillOptions{Target: TargetAll, DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	if c := clientByName(t, disDry, ClientClaude); !c.Changed || len(c.Files) != 1 || c.Files[0].Action != "remove" {
		t.Errorf("disable dry-run claude = %+v", c)
	}
	if c := clientByName(t, disDry, ClientCodex); c.Changed || len(c.Files) != 0 {
		t.Errorf("disable dry-run codex = %+v", c)
	}

	// Orphaned skill in ~/.agents/skills/h8c is still removed even when ~/.codex is removed.
	if err := os.RemoveAll(filepath.Join(home, ".codex")); err != nil {
		t.Fatal(err)
	}
	orphanCodex := filepath.Join(home, ".agents", "skills", "h8c", "SKILL.md")
	writeTestFile(t, orphanCodex, "orphan", 0o644)

	disRes, err := mgr.Disable(SkillOptions{Target: TargetAll})
	if err != nil {
		t.Fatal(err)
	}
	if !disRes.Changed {
		t.Fatalf("disable result = %+v", disRes)
	}
	for _, removed := range []string{
		filepath.Join(home, ".claude", "skills", "h8c"),
		filepath.Join(home, ".agents", "skills", "h8c"),
		filepath.Join(home, ".gemini", "config", "skills", "h8c"),
	} {
		if _, err := os.Lstat(removed); !os.IsNotExist(err) {
			t.Errorf("%s was not removed", removed)
		}
		if _, err := os.Stat(filepath.Dir(removed)); err != nil {
			t.Errorf("parent skills dir %s should remain intact: %v", filepath.Dir(removed), err)
		}
	}

	// Unknown target rejected.
	if _, err := mgr.Install(SkillOptions{Target: "invalid-client"}); err == nil || !strings.Contains(err.Error(), "unknown client") {
		t.Errorf("unknown target err = %v", err)
	}
}

func TestCodexSharedParentSymlinkVsLeafDuplicateSymlink(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("symlinks require elevated privileges on Windows")
	}
	want := []byte("canonical codex skill\n")

	t.Run("codex skills dir symlinked to agents skills dir preserves canonical skill", func(t *testing.T) {
		t.Parallel()
		home := t.TempDir()
		mkdirAll(t, filepath.Join(home, ".codex"))
		agentsSkills := filepath.Join(home, ".agents", "skills")
		// Intentionally create symlink before ~/.agents/skills exists.
		if err := os.Symlink(agentsSkills, filepath.Join(home, ".codex", "skills")); err != nil {
			t.Fatal(err)
		}
		mgr := newTestSkillManager(t, home, nil, want)
		res, err := mgr.Install(SkillOptions{Target: ClientCodex})
		if err != nil {
			t.Fatalf("install codex: %v", err)
		}
		if c := clientByName(t, res, ClientCodex); !c.Installed || !c.Changed || len(c.Files) != 1 || c.Files[0].Action != "create" {
			t.Fatalf("unexpected codex result: %+v", c)
		}
		canonical := filepath.Join(agentsSkills, "h8c", "SKILL.md")
		if got, err := os.ReadFile(canonical); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("canonical skill missing or wrong after install: (%q, %v)", got, err)
		}
	})

	t.Run("distinct codex skills dir with leaf symlink cleans only leaf duplicate", func(t *testing.T) {
		t.Parallel()
		home := t.TempDir()
		agentsSkillDir := filepath.Join(home, ".agents", "skills", "h8c")
		codexSkills := filepath.Join(home, ".codex", "skills")
		mkdirAll(t, codexSkills)
		leafDup := filepath.Join(codexSkills, "h8c")
		if err := os.Symlink(agentsSkillDir, leafDup); err != nil {
			t.Fatal(err)
		}
		mgr := newTestSkillManager(t, home, nil, want)
		res, err := mgr.Install(SkillOptions{Target: ClientCodex})
		if err != nil {
			t.Fatalf("install codex with leaf dup: %v", err)
		}
		if c := clientByName(t, res, ClientCodex); !c.Installed || len(c.Files) != 2 || c.Files[1].Action != "remove" {
			t.Fatalf("expected create + remove leaf dup, got %+v", c)
		}
		if _, err := os.Lstat(leafDup); !os.IsNotExist(err) {
			t.Error("leaf duplicate symlink was not removed")
		}
		if got, err := os.ReadFile(filepath.Join(agentsSkillDir, "SKILL.md")); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("canonical skill was damaged: (%q, %v)", got, err)
		}
	})
}
