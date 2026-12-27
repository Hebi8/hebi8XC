// Package setup manages h8c agent SKILL.md installation, OS background service
// registration, and full uninstallation.
package setup

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/Hebi8/hebi8XC/docs/skill"
	"github.com/Hebi8/hebi8XC/internal/datadir"
)

const (
	ClientClaude      = "claude"
	ClientCodex       = "codex"
	ClientAntigravity = "antigravity"
	TargetAll         = "all"
)

var allClients = []string{ClientClaude, ClientCodex, ClientAntigravity}

// SkillOptions controls a setup/enable/disable/refresh operation on agent
// SKILL.md files.
type SkillOptions struct {
	Target string // "", "all", "claude", "codex", or "antigravity"
	DryRun bool
}

// FileChange records a single created, updated, or removed path.
type FileChange struct {
	Path   string `json:"path"`
	Action string `json:"action"` // "create", "update", or "remove"
}

// ClientResult reports the outcome for one coding agent client.
type ClientResult struct {
	Name      string       `json:"name"`
	Skipped   bool         `json:"skipped"`
	Installed bool         `json:"installed"`
	Changed   bool         `json:"changed"`
	Files     []FileChange `json:"files,omitempty"`
}

// SkillResult reports the aggregate outcome across all clients in scope.
type SkillResult struct {
	Changed bool           `json:"changed"`
	DryRun  bool           `json:"dry_run"`
	Clients []ClientResult `json:"clients"`
}

// SkillManager installs, refreshes, and removes the embedded h8c SKILL.md
// across Claude Code, Codex, and Antigravity without touching MCP config files.
type SkillManager struct {
	HomeDir    func() (string, error)
	LookupEnv  func(string) (string, bool)
	SkillBytes []byte
}

func (m *SkillManager) homeDir() (string, error) {
	if m != nil && m.HomeDir != nil {
		return m.HomeDir()
	}
	return os.UserHomeDir()
}

func (m *SkillManager) lookupEnv(key string) (string, bool) {
	if m != nil && m.LookupEnv != nil {
		return m.LookupEnv(key)
	}
	return os.LookupEnv(key)
}

func (m *SkillManager) skillBytes() []byte {
	if m != nil && len(m.SkillBytes) > 0 {
		return m.SkillBytes
	}
	return skill.H8C
}

// Install installs or updates SKILL.md for the target client(s).
func (m *SkillManager) Install(opts SkillOptions) (SkillResult, error) {
	want := m.skillBytes()
	return m.runSkillOp(opts, func(spec clientSpec, isAll bool) (ClientResult, error) {
		return installClient(spec, want, isAll, opts.DryRun)
	})
}

// Enable is an alias for Install.
func (m *SkillManager) Enable(opts SkillOptions) (SkillResult, error) {
	return m.Install(opts)
}

// Disable removes SKILL.md directories for the target client(s).
func (m *SkillManager) Disable(opts SkillOptions) (SkillResult, error) {
	return m.runSkillOp(opts, func(spec clientSpec, isAll bool) (ClientResult, error) {
		return disableClient(spec, isAll, opts.DryRun)
	})
}

// Refresh updates SKILL.md ONLY for clients where it is already installed.
func (m *SkillManager) Refresh(opts SkillOptions) (SkillResult, error) {
	want := m.skillBytes()
	return m.runSkillOp(opts, func(spec clientSpec, _ bool) (ClientResult, error) {
		return refreshClient(spec, want, opts.DryRun)
	})
}

func (m *SkillManager) runSkillOp(opts SkillOptions, op func(spec clientSpec, isAll bool) (ClientResult, error)) (SkillResult, error) {
	targets, isAll, err := normalizeSkillTarget(opts.Target)
	if err != nil {
		return SkillResult{}, err
	}
	home, err := m.homeDir()
	if err != nil {
		return SkillResult{}, fmt.Errorf("locating home directory: %w", err)
	}
	res := SkillResult{
		DryRun:  opts.DryRun,
		Clients: make([]ClientResult, 0, len(targets)),
	}
	for _, name := range targets {
		spec := m.resolveClient(home, name)
		cr, err := op(spec, isAll)
		if err != nil {
			return res, fmt.Errorf("%s: %w", name, err)
		}
		if cr.Changed {
			res.Changed = true
		}
		res.Clients = append(res.Clients, cr)
	}
	return res, nil
}

func normalizeSkillTarget(raw string) ([]string, bool, error) {
	t := strings.ToLower(strings.TrimSpace(raw))
	switch t {
	case "", TargetAll:
		return append([]string(nil), allClients...), true, nil
	case ClientClaude, ClientCodex, ClientAntigravity:
		return []string{t}, false, nil
	default:
		return nil, false, fmt.Errorf("unknown client %q; want claude, codex, antigravity, or all", raw)
	}
}

type clientSpec struct {
	name         string
	detected     bool
	skillDir     string
	skillFile    string
	duplicateDir string // standard Codex duplicate dir (<codexDir>/skills/h8c)
}

func (m *SkillManager) resolveClient(home, name string) clientSpec {
	switch name {
	case ClientClaude:
		envVal, _ := m.lookupEnv("CLAUDE_CONFIG_DIR")
		var configDir string
		var detected bool
		if strings.TrimSpace(envVal) != "" {
			configDir = filepath.Clean(envVal)
			detected = isExistingDir(configDir)
		} else {
			configDir = filepath.Join(home, ".claude")
			detected = isExistingDir(configDir) || pathExistsStat(filepath.Join(home, ".claude.json"))
		}
		skillDir := filepath.Join(configDir, "skills", "h8c")
		return clientSpec{
			name:      name,
			detected:  detected,
			skillDir:  skillDir,
			skillFile: filepath.Join(skillDir, "SKILL.md"),
		}

	case ClientCodex:
		defaultCodex := filepath.Join(home, ".codex")
		envVal, _ := m.lookupEnv("CODEX_HOME")
		configDir := defaultCodex
		standardMode := true
		if strings.TrimSpace(envVal) != "" {
			configDir = filepath.Clean(envVal)
			standardMode = sameLogicalPath(configDir, defaultCodex)
		}
		detected := isExistingDir(configDir)
		if standardMode {
			skillDir := filepath.Join(home, ".agents", "skills", "h8c")
			dupDir := filepath.Join(configDir, "skills", "h8c")
			if sameParentDir(skillDir, dupDir) {
				dupDir = ""
			}
			return clientSpec{
				name:         name,
				detected:     detected,
				skillDir:     skillDir,
				skillFile:    filepath.Join(skillDir, "SKILL.md"),
				duplicateDir: dupDir,
			}
		}
		skillDir := filepath.Join(configDir, "skills", "h8c")
		return clientSpec{
			name:      name,
			detected:  detected,
			skillDir:  skillDir,
			skillFile: filepath.Join(skillDir, "SKILL.md"),
		}

	case ClientAntigravity:
		envVal, _ := m.lookupEnv("GEMINI_CONFIG_DIR")
		configDir := filepath.Join(home, ".gemini", "config")
		if strings.TrimSpace(envVal) != "" {
			configDir = filepath.Clean(envVal)
		}
		skillDir := filepath.Join(configDir, "skills", "h8c")
		return clientSpec{
			name:      name,
			detected:  isExistingDir(configDir),
			skillDir:  skillDir,
			skillFile: filepath.Join(skillDir, "SKILL.md"),
		}
	}
	return clientSpec{name: name}
}

func installClient(spec clientSpec, wantBytes []byte, isAll, dryRun bool) (ClientResult, error) {
	alreadyPresent := pathExistsLstat(spec.skillFile) ||
		(spec.duplicateDir != "" && !sameParentDir(spec.skillDir, spec.duplicateDir) && pathExistsLstat(spec.duplicateDir))
	if isAll && !spec.detected && !alreadyPresent {
		return ClientResult{
			Name:      spec.name,
			Skipped:   true,
			Installed: false,
			Changed:   false,
		}, nil
	}

	var files []FileChange
	dirInfo, dirErr := os.Lstat(spec.skillDir)
	switch {
	case dirErr == nil:
		if dirInfo.Mode()&os.ModeSymlink != 0 {
			// Replace legacy symlink directory without writing through its target.
			action := "create"
			if pathExistsStat(spec.skillFile) {
				action = "update"
			}
			if !dryRun {
				if err := os.Remove(spec.skillDir); err != nil {
					return ClientResult{}, fmt.Errorf("unlinking symlink %s: %w", spec.skillDir, err)
				}
				if err := os.MkdirAll(spec.skillDir, 0o755); err != nil {
					return ClientResult{}, err
				}
				if err := datadir.WriteFile(spec.skillFile, wantBytes, 0o644); err != nil {
					return ClientResult{}, err
				}
			}
			files = append(files, FileChange{Path: spec.skillFile, Action: action})
		} else if !dirInfo.IsDir() {
			return ClientResult{}, fmt.Errorf("%s exists and is not a directory", spec.skillDir)
		} else {
			fileInfo, fileErr := os.Lstat(spec.skillFile)
			switch {
			case fileErr == nil:
				if fileInfo.Mode()&os.ModeSymlink != 0 {
					// Unlink symlinked SKILL.md and replace with a real file.
					if !dryRun {
						if err := os.Remove(spec.skillFile); err != nil {
							return ClientResult{}, fmt.Errorf("unlinking symlink %s: %w", spec.skillFile, err)
						}
						if err := datadir.WriteFile(spec.skillFile, wantBytes, 0o644); err != nil {
							return ClientResult{}, err
						}
					}
					files = append(files, FileChange{Path: spec.skillFile, Action: "update"})
				} else if fileInfo.IsDir() {
					return ClientResult{}, fmt.Errorf("%s exists and is a directory", spec.skillFile)
				} else {
					cur, err := os.ReadFile(spec.skillFile)
					if err != nil {
						return ClientResult{}, err
					}
					if !bytes.Equal(cur, wantBytes) {
						if !dryRun {
							if err := datadir.WriteFile(spec.skillFile, wantBytes, 0o644); err != nil {
								return ClientResult{}, err
							}
						}
						files = append(files, FileChange{Path: spec.skillFile, Action: "update"})
					}
				}
			case errors.Is(fileErr, os.ErrNotExist):
				if !dryRun {
					if err := datadir.WriteFile(spec.skillFile, wantBytes, 0o644); err != nil {
						return ClientResult{}, err
					}
				}
				files = append(files, FileChange{Path: spec.skillFile, Action: "create"})
			default:
				return ClientResult{}, fileErr
			}
		}

	case errors.Is(dirErr, os.ErrNotExist):
		if !dryRun {
			if err := os.MkdirAll(spec.skillDir, 0o755); err != nil {
				return ClientResult{}, err
			}
			if err := datadir.WriteFile(spec.skillFile, wantBytes, 0o644); err != nil {
				return ClientResult{}, err
			}
		}
		files = append(files, FileChange{Path: spec.skillFile, Action: "create"})

	default:
		return ClientResult{}, dirErr
	}

	// Re-check parent identity after MkdirAll in case ~/.codex/skills was a
	// symlink targeting ~/.agents/skills before ~/.agents/skills existed.
	if spec.duplicateDir != "" && !sameParentDir(spec.skillDir, spec.duplicateDir) && pathExistsLstat(spec.duplicateDir) {
		if !dryRun {
			if err := removePathOrSymlink(spec.duplicateDir); err != nil {
				return ClientResult{}, err
			}
		}
		files = append(files, FileChange{Path: spec.duplicateDir, Action: "remove"})
	}

	return ClientResult{
		Name:      spec.name,
		Skipped:   false,
		Installed: true,
		Changed:   len(files) > 0,
		Files:     files,
	}, nil
}

func disableClient(spec clientSpec, isAll, dryRun bool) (ClientResult, error) {
	hasSkillDir := pathExistsLstat(spec.skillDir)
	hasDupDir := spec.duplicateDir != "" && !sameParentDir(spec.skillDir, spec.duplicateDir) && pathExistsLstat(spec.duplicateDir)
	if !hasSkillDir && !hasDupDir {
		return ClientResult{
			Name:      spec.name,
			Skipped:   isAll && !spec.detected,
			Installed: false,
			Changed:   false,
		}, nil
	}

	var files []FileChange
	if hasSkillDir {
		if !dryRun {
			if err := removePathOrSymlink(spec.skillDir); err != nil {
				return ClientResult{}, err
			}
		}
		files = append(files, FileChange{Path: spec.skillDir, Action: "remove"})
	}
	if hasDupDir {
		if !dryRun {
			if err := removePathOrSymlink(spec.duplicateDir); err != nil {
				return ClientResult{}, err
			}
		}
		files = append(files, FileChange{Path: spec.duplicateDir, Action: "remove"})
	}
	return ClientResult{
		Name:      spec.name,
		Skipped:   false,
		Installed: false,
		Changed:   true,
		Files:     files,
	}, nil
}

func refreshClient(spec clientSpec, wantBytes []byte, dryRun bool) (ClientResult, error) {
	hasCanonical := pathExistsLstat(spec.skillFile)
	hasLegacyDup := spec.duplicateDir != "" && !sameParentDir(spec.skillDir, spec.duplicateDir) && pathExistsLstat(filepath.Join(spec.duplicateDir, "SKILL.md"))
	if !hasCanonical && !hasLegacyDup {
		return ClientResult{
			Name:      spec.name,
			Skipped:   true,
			Installed: false,
			Changed:   false,
		}, nil
	}
	return installClient(spec, wantBytes, false, dryRun)
}

// sameParentDir reports whether the parent directories of pathA and pathB refer
// to the same physical directory (e.g. ~/.codex/skills symlinked to
// ~/.agents/skills), while still returning false when only the leaf entry
// (~/.codex/skills/h8c) is a symlink.
func sameParentDir(pathA, pathB string) bool {
	pa, pb := filepath.Dir(pathA), filepath.Dir(pathB)
	if fa, errA := os.Stat(pa); errA == nil {
		if fb, errB := os.Stat(pb); errB == nil {
			return os.SameFile(fa, fb)
		}
	}
	// Handle the case where one parent is a symlink pointing to the other
	// before the target directory has been created on disk.
	if target, err := readLinkAbs(pb); err == nil && sameLogicalPath(pa, target) {
		return true
	}
	if target, err := readLinkAbs(pa); err == nil && sameLogicalPath(pb, target) {
		return true
	}
	return sameLogicalPath(pa, pb)
}

func readLinkAbs(p string) (string, error) {
	target, err := os.Readlink(p)
	if err != nil {
		return "", err
	}
	if filepath.IsAbs(target) {
		return filepath.Clean(target), nil
	}
	return filepath.Clean(filepath.Join(filepath.Dir(p), target)), nil
}

func isExistingDir(path string) bool {
	fi, err := os.Stat(path)
	return err == nil && fi.IsDir()
}

func pathExistsStat(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func pathExistsLstat(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

func removePathOrSymlink(path string) error {
	fi, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return os.Remove(path)
	}
	return os.RemoveAll(path)
}

func sameLogicalPath(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	if pathsStringEqual(a, b) {
		return true
	}
	fa, errA := os.Stat(a)
	fb, errB := os.Stat(b)
	if errA == nil && errB == nil && os.SameFile(fa, fb) {
		return true
	}
	ra := resolvePathPreservingSymlinks(a)
	rb := resolvePathPreservingSymlinks(b)
	if ra != "" && rb != "" && pathsStringEqual(ra, rb) {
		return true
	}
	return false
}

func pathsStringEqual(a, b string) bool {
	if runtime.GOOS == "windows" {
		return strings.EqualFold(a, b)
	}
	return a == b
}

// resolvePathPreservingSymlinks resolves symlinks without lexically collapsing
// ".." segments before symlink traversal.
func resolvePathPreservingSymlinks(p string) string {
	if p == "" {
		return ""
	}
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		if abs, err := filepath.Abs(resolved); err == nil {
			return filepath.Clean(abs)
		}
		return filepath.Clean(resolved)
	}
	if abs, err := filepath.Abs(p); err == nil {
		if resolved, err := filepath.EvalSymlinks(abs); err == nil {
			return filepath.Clean(resolved)
		}
		return filepath.Clean(abs)
	}
	return filepath.Clean(p)
}

// WriteSkillSummary prints a concise human-readable summary of a SkillResult.
func WriteSkillSummary(out io.Writer, res SkillResult, isRefresh bool) {
	prefix := ""
	if res.DryRun {
		prefix = "[dry-run] "
	}
	for _, c := range res.Clients {
		if c.Skipped {
			if isRefresh {
				fmt.Fprintf(out, "%s%s: skipped (not installed)\n", prefix, c.Name)
			} else {
				fmt.Fprintf(out, "%s%s: skipped (not detected)\n", prefix, c.Name)
			}
			continue
		}
		if !c.Changed {
			if c.Installed {
				fmt.Fprintf(out, "%s%s: already up to date\n", prefix, c.Name)
			} else {
				fmt.Fprintf(out, "%s%s: not installed\n", prefix, c.Name)
			}
			continue
		}
		for _, f := range c.Files {
			fmt.Fprintf(out, "%s%s: %s %s\n", prefix, c.Name, f.Action, f.Path)
		}
	}
}
