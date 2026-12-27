package setup

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/Hebi8/hebi8XC/internal/datadir"
	"github.com/Hebi8/hebi8XC/internal/node"
)

// UninstallOptions configures `h8c uninstall`.
type UninstallOptions struct {
	Purge       bool
	KeepConfigs bool
	Yes         bool
	DryRun      bool
	Bin         string
}

// UninstallResult reports the planned or executed actions of `h8c uninstall`.
type UninstallResult struct {
	DryRun         bool           `json:"dry_run"`
	Purge          bool           `json:"purge"`
	KeepConfigs    bool           `json:"keep_configs"`
	Executable     string         `json:"executable,omitempty"`
	DataDir        string         `json:"data_dir,omitempty"`
	ServiceAction  string         `json:"service_action,omitempty"`
	ServiceName    string         `json:"service_name,omitempty"`
	Skills         []ClientResult `json:"skills,omitempty"`
	RemovedPaths   []string       `json:"removed_paths,omitempty"`
	PreservedPaths []string       `json:"preserved_paths,omitempty"`
	Warnings       []string       `json:"warnings,omitempty"`
	Notes          []string       `json:"notes,omitempty"`
}

// Uninstaller coordinates safe removal of the h8c OS service, agent SKILL.md
// files, optional data directory purge, and binary removal.
type Uninstaller struct {
	GOOS    string
	DataDir string

	Service *ServiceManager
	Skills  *SkillManager

	HomeDir       func() (string, error)
	UserConfigDir func() (string, error)
	UserCacheDir  func() (string, error)
	TempDir       func() string
	Getwd         func() (string, error)
	LookupEnv     func(string) (string, bool)
	ExecPath      func() (string, error)
	GetPID        func() int
	CheckRunning  func(ctx context.Context) (bool, error)

	IsTerminal func() bool
	PromptIn   io.Reader
	PromptOut  io.Writer

	Remove    func(string) error
	RemoveAll func(string) error
	Rename    func(oldpath, newpath string) error
}

func (u *Uninstaller) goos() string {
	if u != nil && u.GOOS != "" {
		return u.GOOS
	}
	if u != nil && u.Service != nil && u.Service.GOOS != "" {
		return u.Service.GOOS
	}
	return runtime.GOOS
}

func (u *Uninstaller) homeDir() (string, error) {
	if u != nil && u.HomeDir != nil {
		return u.HomeDir()
	}
	if u != nil && u.Skills != nil && u.Skills.HomeDir != nil {
		return u.Skills.HomeDir()
	}
	return os.UserHomeDir()
}

func (u *Uninstaller) userConfigDir() (string, error) {
	if u != nil && u.UserConfigDir != nil {
		return u.UserConfigDir()
	}
	return os.UserConfigDir()
}

func (u *Uninstaller) userCacheDir() (string, error) {
	if u != nil && u.UserCacheDir != nil {
		return u.UserCacheDir()
	}
	return os.UserCacheDir()
}

func (u *Uninstaller) tempDir() string {
	if u != nil && u.TempDir != nil {
		return u.TempDir()
	}
	return os.TempDir()
}

func (u *Uninstaller) getwd() (string, error) {
	if u != nil && u.Getwd != nil {
		return u.Getwd()
	}
	return os.Getwd()
}

func (u *Uninstaller) lookupEnv(key string) (string, bool) {
	if u != nil && u.LookupEnv != nil {
		return u.LookupEnv(key)
	}
	if u != nil && u.Skills != nil && u.Skills.LookupEnv != nil {
		return u.Skills.LookupEnv(key)
	}
	return os.LookupEnv(key)
}

func (u *Uninstaller) execPath() (string, error) {
	if u != nil && u.ExecPath != nil {
		return u.ExecPath()
	}
	p, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("locating current executable: %w", err)
	}
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		return resolved, nil
	}
	return p, nil
}

func (u *Uninstaller) pid() int {
	if u != nil && u.GetPID != nil {
		return u.GetPID()
	}
	return os.Getpid()
}

func (u *Uninstaller) isTerminal() bool {
	if u != nil && u.IsTerminal != nil {
		return u.IsTerminal()
	}
	fi, err := os.Stdin.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}

func (u *Uninstaller) promptIn() io.Reader {
	if u != nil && u.PromptIn != nil {
		return u.PromptIn
	}
	return os.Stdin
}

func (u *Uninstaller) promptOut() io.Writer {
	if u != nil && u.PromptOut != nil {
		return u.PromptOut
	}
	return os.Stderr
}

func (u *Uninstaller) removeFile(path string) error {
	if u != nil && u.Remove != nil {
		return u.Remove(path)
	}
	return os.Remove(path)
}

func (u *Uninstaller) removeAll(path string) error {
	if u != nil && u.RemoveAll != nil {
		return u.RemoveAll(path)
	}
	return os.RemoveAll(path)
}

func (u *Uninstaller) renameFile(oldpath, newpath string) error {
	if u != nil && u.Rename != nil {
		return u.Rename(oldpath, newpath)
	}
	return os.Rename(oldpath, newpath)
}

func (u *Uninstaller) serviceManager() *ServiceManager {
	if u != nil && u.Service != nil {
		return u.Service
	}
	return &ServiceManager{
		GOOS:         u.goos(),
		DataDir:      u.DataDir,
		HomeDir:      u.homeDir,
		LookupEnv:    u.lookupEnv,
		ExecPath:     u.execPath,
		GetPID:       u.pid,
		CheckRunning: u.CheckRunning,
	}
}

func (u *Uninstaller) skillManager() *SkillManager {
	if u != nil && u.Skills != nil {
		return u.Skills
	}
	return &SkillManager{
		HomeDir:   u.homeDir,
		LookupEnv: u.lookupEnv,
	}
}

// Run validates all targets, confirms destructive purge when required, and
// uninstalls h8c cleanly.
func (u *Uninstaller) Run(ctx context.Context, opts UninstallOptions) (UninstallResult, error) {
	goos := u.goos()

	// 1. Resolve target binary and refuse directories.
	binPath, err := u.resolveTargetBin(goos, opts.Bin)
	if err != nil {
		return UninstallResult{}, err
	}
	if fi, err := os.Stat(binPath); err == nil && fi.IsDir() {
		return UninstallResult{}, fmt.Errorf("refusing to remove directory as binary: %s", binPath)
	}

	// 2. Preserve raw DataDir verbatim (never trim legal spaces) and resolve
	//    + validate a single canonical purge target before any mutation.
	dataDir := u.DataDir
	var targetDataDir string
	var dataDirExists bool
	if opts.Purge {
		targetDataDir, dataDirExists, err = u.resolvePurgeTarget(dataDir)
		if err != nil {
			return UninstallResult{}, err
		}
		if err := u.validatePurgeTarget(targetDataDir, binPath); err != nil {
			return UninstallResult{}, err
		}
	} else {
		targetDataDir = dataDir
		dataDirExists = dataDir != "" && pathExistsLstat(dataDir)
	}

	res := UninstallResult{
		DryRun:      opts.DryRun,
		Purge:       opts.Purge,
		KeepConfigs: opts.KeepConfigs,
		Executable:  binPath,
		DataDir:     targetDataDir,
	}

	svcMgr := u.serviceManager()
	skillMgr := u.skillManager()

	// Inspect current service & planned skill removals up front before any
	// interactive prompt or mutation.
	svcStatus, svcStatusErr := svcMgr.Status(ctx)
	var plannedSkills SkillResult
	if !opts.KeepConfigs {
		var err error
		plannedSkills, err = skillMgr.Disable(SkillOptions{Target: TargetAll, DryRun: true})
		if err != nil {
			return res, fmt.Errorf("inspecting installed agent skills: %w", err)
		}
	}

	svcOwned, svcSkipWarn := false, ""
	if svcStatusErr == nil && svcStatus.Installed {
		svcOwned, svcSkipWarn = u.checkServiceOwnership(goos, svcStatus, binPath)
	}

	// 3. Require TTY & interactive confirmation for --purge without --yes/--dry-run.
	if opts.Purge && !opts.DryRun && !opts.Yes {
		if !u.isTerminal() {
			return res, errors.New("uninstall --purge requires --yes when stdin is not a terminal")
		}
		confirmed, err := u.confirmPurge(binPath, targetDataDir, dataDirExists, svcStatus, svcOwned, plannedSkills, opts.KeepConfigs)
		if err != nil {
			return res, err
		}
		if !confirmed {
			return res, errors.New("uninstall cancelled")
		}
	}

	// 4. Stop & uninstall OS service only when ownership is confirmed without
	//    conflict between runtime and on-disk unit definitions.
	if svcStatusErr != nil {
		res.Warnings = append(res.Warnings, fmt.Sprintf("could not inspect OS service: %v", svcStatusErr))
		res.ServiceAction = "unknown"
	} else if svcStatus.Installed {
		res.ServiceName = svcStatus.ServiceName
		if !svcOwned {
			res.ServiceAction = "skipped"
			res.Warnings = append(res.Warnings, svcSkipWarn)
		} else {
			uRes, err := svcMgr.Uninstall(ctx, opts.DryRun)
			if err != nil {
				return res, fmt.Errorf("uninstalling service %s: %w", svcStatus.ServiceName, err)
			}
			res.ServiceAction = "uninstalled"
			if uRes.UnitPath != "" && uRes.Changed {
				res.RemovedPaths = append(res.RemovedPaths, uRes.UnitPath)
			}
		}
	} else {
		res.ServiceAction = "none"
	}

	// 5. Before removing skills or purging dataDir, acquire and HOLD the node
	//    directory lock on targetDataDir until the actual removal completes so
	//    no node can start during the intermediate skill-cleanup window.
	var unlockPurge func()
	defer func() {
		if unlockPurge != nil {
			unlockPurge()
		}
	}()
	if opts.Purge && !opts.DryRun && dataDirExists {
		unlockPurge, err = u.acquirePurgeLock(ctx, svcMgr, targetDataDir)
		if err != nil {
			return res, err
		}
	}

	// 6. Remove agent SKILL.md integrations unless --keep-configs.
	if !opts.KeepConfigs {
		sr, err := skillMgr.Disable(SkillOptions{Target: TargetAll, DryRun: opts.DryRun})
		if err != nil {
			return res, fmt.Errorf("removing agent skills: %w", err)
		}
		res.Skills = sr.Clients
		for _, c := range sr.Clients {
			for _, f := range c.Files {
				res.RemovedPaths = append(res.RemovedPaths, f.Path)
			}
		}
	}

	// 7. Preserve or purge the exact validated targetDataDir.
	if dataDirExists {
		if opts.Purge {
			if !opts.DryRun {
				// On Windows an open handle on lock blocks RemoveAll, so release
				// right before RemoveAll (with zero intervening work). On POSIX
				// keep the flock held across RemoveAll and release immediately after.
				if runtime.GOOS == "windows" && unlockPurge != nil {
					unlockPurge()
					unlockPurge = nil
				}
				if err := u.removeAll(targetDataDir); err != nil {
					return res, fmt.Errorf("purging data directory %s: %w", targetDataDir, err)
				}
				if unlockPurge != nil {
					unlockPurge()
					unlockPurge = nil
				}
			}
			res.RemovedPaths = append(res.RemovedPaths, targetDataDir)
		} else {
			res.PreservedPaths = append(res.PreservedPaths, targetDataDir)
			res.Notes = append(res.Notes,
				fmt.Sprintf("preserved %s (contains node.key and sessions.db); pass --purge to delete it", targetDataDir))
		}
	}

	// 8. Remove target binary.
	if pathExistsLstat(binPath) {
		if err := u.removeTargetBinary(goos, binPath, opts.DryRun, &res); err != nil {
			return res, err
		}
	} else {
		res.Notes = append(res.Notes, fmt.Sprintf("binary %s not found; nothing to remove", binPath))
	}

	return res, nil
}

func (u *Uninstaller) resolveTargetBin(goos, explicit string) (string, error) {
	if explicit != "" {
		if strings.TrimSpace(explicit) == "" {
			return "", errors.New("--bin cannot be empty")
		}
		return absForOS(goos, explicit)
	}
	p, err := u.execPath()
	if err != nil {
		return "", err
	}
	return absForOS(goos, p)
}

func (u *Uninstaller) execPathsEqual(goos, a, b string) bool {
	if goos == "windows" {
		return normalizeWindowsPath(a) == normalizeWindowsPath(b)
	}
	return sameLogicalPath(a, b)
}

// checkServiceOwnership verifies both runtime (loaded) and on-disk (unit)
// executable identity before allowing uninstall to tear down the OS service.
// It refuses when ownership is undetermined or when loaded vs on-disk disagree.
func (u *Uninstaller) checkServiceOwnership(goos string, status ServiceResult, binPath string) (owned bool, skipWarning string) {
	unitExe := status.UnitExecutable
	loadedExe := status.LoadedExecutable
	fallbackExe := status.Executable

	if status.Installed && status.UnitPath != "" && unitExe == "" {
		return false, fmt.Sprintf("could not determine executable from %s for service %s; leaving service intact", status.UnitPath, status.ServiceName)
	}
	if unitExe != "" && loadedExe != "" && !u.execPathsEqual(goos, unitExe, loadedExe) {
		return false, fmt.Sprintf("service %s has conflicting loaded (%s) and on-disk (%s) executables; leaving service intact", status.ServiceName, loadedExe, unitExe)
	}
	if unitExe != "" && !u.execPathsEqual(goos, unitExe, binPath) {
		return false, fmt.Sprintf("service %s unit points to %s, not %s; leaving service intact", status.ServiceName, unitExe, binPath)
	}
	if loadedExe != "" && !u.execPathsEqual(goos, loadedExe, binPath) {
		return false, fmt.Sprintf("service %s runs %s, not %s; leaving service intact", status.ServiceName, loadedExe, binPath)
	}
	if unitExe == "" && loadedExe == "" {
		if fallbackExe == "" {
			return false, fmt.Sprintf("could not determine executable for service %s; leaving service intact", status.ServiceName)
		}
		if !u.execPathsEqual(goos, fallbackExe, binPath) {
			return false, fmt.Sprintf("service %s points to %s, not %s; leaving service intact", status.ServiceName, fallbackExe, binPath)
		}
	}
	return true, ""
}

// resolvePurgeTarget resolves symlinks left-to-right on both the raw path and
// its lexically cleaned path, refusing any "--data-dir" where OS symlink
// traversal and Go lexical cleaning disagree (e.g. "symlink/../other"), any
// existing non-directory target (regular file or symlink to file), dangling
// symlinks, or ".." after nonexistent segments.
func (u *Uninstaller) resolvePurgeTarget(rawDataDir string) (resolved string, exists bool, err error) {
	if strings.TrimSpace(rawDataDir) == "" || rawDataDir == "." {
		return "", false, fmt.Errorf("refusing to purge unsafe data directory %q", rawDataDir)
	}
	if isFilesystemRoot(rawDataDir) {
		return "", false, fmt.Errorf("refusing to purge filesystem root %q", rawDataDir)
	}

	rawAbs := rawDataDir
	if !filepath.IsAbs(rawDataDir) && !(u.goos() == "windows" && isConcreteWindowsAbsPath(rawDataDir)) {
		cwd, err := u.getwd()
		if err != nil || cwd == "" {
			return "", false, fmt.Errorf("cannot resolve relative --data-dir %q without working directory: %w", rawDataDir, err)
		}
		rawAbs = joinRaw(cwd, rawDataDir)
	}

	if u.goos() == "windows" && runtime.GOOS != "windows" && isConcreteWindowsAbsPath(rawAbs) {
		norm := cleanWindowsPath(rawAbs)
		for _, seg := range strings.Split(norm, `\`) {
			if seg == ".." {
				return "", false, fmt.Errorf("refusing to purge unresolvable Windows path %q", rawDataDir)
			}
		}
		return norm, false, nil
	}

	rawPhys, rawExists, err := resolvePhysicalDirTarget(rawAbs)
	if err != nil {
		return "", false, fmt.Errorf("refusing to purge data directory %q: %w", rawDataDir, err)
	}
	cleanAbs := filepath.Clean(rawAbs)
	if cleanAbs != rawAbs {
		cleanPhys, _, cleanErr := resolvePhysicalDirTarget(cleanAbs)
		if cleanErr != nil || !pathsStringEqual(rawPhys, cleanPhys) {
			return "", false, fmt.Errorf("refusing to purge ambiguous data directory %q: symlink traversal resolves to %s while cleaned path resolves to %s", rawDataDir, rawPhys, cleanPhys)
		}
	}
	if isFilesystemRoot(rawPhys) {
		return "", false, fmt.Errorf("refusing to purge filesystem root %q", rawDataDir)
	}
	return rawPhys, rawExists, nil
}

func joinRaw(base, rel string) string {
	sep := string(filepath.Separator)
	if strings.HasSuffix(base, sep) {
		return base + rel
	}
	return base + sep + rel
}

// resolvePhysicalDirTarget resolves an absolute path left-to-right, requiring
// every existing prefix and final target to be a directory (never a regular
// file or dangling symlink) and refusing ".." after a nonexistent segment.
func resolvePhysicalDirTarget(rawAbs string) (resolved string, exists bool, err error) {
	if realPath, evalErr := filepath.EvalSymlinks(rawAbs); evalErr == nil {
		fi, statErr := os.Stat(realPath)
		if statErr != nil {
			return "", false, statErr
		}
		if !fi.IsDir() {
			return "", false, fmt.Errorf("target %s is not a directory", realPath)
		}
		return filepath.Clean(realPath), true, nil
	} else if !errors.Is(evalErr, os.ErrNotExist) {
		return "", false, evalErr
	}

	vol := filepath.VolumeName(rawAbs)
	rest := rawAbs[len(vol):]
	sep := string(filepath.Separator)
	cur := vol + sep
	if r, rerr := filepath.EvalSymlinks(cur); rerr == nil {
		cur = r
	}
	missing := false
	for _, seg := range strings.FieldsFunc(rest, func(r rune) bool { return r == filepath.Separator || r == '/' }) {
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." {
			if missing {
				return "", false, errors.New("contains '..' after a nonexistent path component")
			}
			cur = filepath.Dir(cur)
			continue
		}
		next := joinRaw(cur, seg)
		if missing {
			cur = filepath.Clean(next)
			continue
		}
		fi, lerr := os.Lstat(next)
		switch {
		case lerr == nil && fi.Mode()&os.ModeSymlink != 0:
			r, rerr := filepath.EvalSymlinks(next)
			if rerr != nil {
				return "", false, fmt.Errorf("dangling or unresolvable symlink %s: %w", next, rerr)
			}
			rfi, serr := os.Stat(r)
			if serr != nil {
				return "", false, serr
			}
			if !rfi.IsDir() {
				return "", false, fmt.Errorf("%s points to non-directory %s", next, r)
			}
			cur = filepath.Clean(r)
		case lerr == nil:
			if !fi.IsDir() {
				return "", false, fmt.Errorf("%s is not a directory", next)
			}
			cur = filepath.Clean(next)
		case errors.Is(lerr, os.ErrNotExist):
			missing = true
			cur = filepath.Clean(next)
		default:
			return "", false, lerr
		}
	}
	return filepath.Clean(cur), false, nil
}

func (u *Uninstaller) validatePurgeTarget(targetDir, binPath string) error {
	if strings.TrimSpace(targetDir) == "" || targetDir == "." || isFilesystemRoot(targetDir) {
		return fmt.Errorf("refusing to purge unsafe data directory %q", targetDir)
	}

	// Refuse cwd or any ancestor of cwd.
	if cwd, err := u.getwd(); err == nil && cwd != "" {
		if isSameOrAncestorPath(targetDir, cwd) {
			return fmt.Errorf("refusing to purge %s: contains or equals current working directory %s", targetDir, cwd)
		}
	}

	// Refuse target binary or current executable, or any ancestor thereof.
	if binPath != "" && isSameOrAncestorPath(targetDir, binPath) {
		return fmt.Errorf("refusing to purge %s: contains or equals executable %s", targetDir, binPath)
	}
	if curExe, err := u.execPath(); err == nil && curExe != "" {
		if isSameOrAncestorPath(targetDir, curExe) {
			return fmt.Errorf("refusing to purge %s: contains or equals executable %s", targetDir, curExe)
		}
	}

	var protected []string
	addProtected := func(p string) {
		if strings.TrimSpace(p) != "" {
			protected = append(protected, p)
		}
	}

	home, homeErr := u.homeDir()
	if homeErr == nil && home != "" {
		addProtected(home)
		addProtected(filepath.Join(home, ".config"))
		addProtected(filepath.Join(home, ".local"))
		addProtected(filepath.Join(home, ".local", "share"))
		addProtected(filepath.Join(home, ".local", "bin"))
		addProtected(filepath.Join(home, ".cache"))
	}
	if cfg, err := u.userConfigDir(); err == nil {
		addProtected(cfg)
	}
	if cache, err := u.userCacheDir(); err == nil {
		addProtected(cache)
	}
	addProtected(u.tempDir())
	for _, envKey := range []string{"HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME"} {
		if v, ok := u.lookupEnv(envKey); ok {
			addProtected(v)
		}
	}

	for _, prot := range protected {
		if isSameOrAncestorPath(targetDir, prot) {
			return fmt.Errorf("refusing to purge protected directory %s (matches or contains %s)", targetDir, prot)
		}
	}
	return nil
}

func isFilesystemRoot(p string) bool {
	c := filepath.Clean(p)
	if filepath.Dir(c) == c {
		return true
	}
	// Recognize Windows drive roots (e.g. C:\ or C:) even during cross-OS tests.
	norm := strings.ReplaceAll(p, "/", `\`)
	if len(norm) >= 2 && ((norm[0] >= 'a' && norm[0] <= 'z') || (norm[0] >= 'A' && norm[0] <= 'Z')) && norm[1] == ':' {
		rest := strings.Trim(norm[2:], `\`)
		return rest == ""
	}
	return false
}

// isSameOrAncestorPath reports whether candidate equals target or is an
// ancestor directory of target, accounting for symlinks and os.SameFile.
func isSameOrAncestorPath(candidate, target string) bool {
	if candidate == "" || target == "" {
		return false
	}
	candRes := resolvePathPreservingSymlinks(candidate)
	targRes := resolvePathPreservingSymlinks(target)
	if isLexicalSameOrAncestor(candRes, targRes) {
		return true
	}

	candStat, errC := os.Stat(candRes)
	if errC != nil {
		return false
	}
	cur := targRes
	for {
		if fi, err := os.Stat(cur); err == nil && os.SameFile(candStat, fi) {
			return true
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return false
}

func isLexicalSameOrAncestor(cand, target string) bool {
	c := filepath.Clean(cand)
	t := filepath.Clean(target)
	if pathsStringEqual(c, t) {
		return true
	}
	rel, err := filepath.Rel(c, t)
	if err != nil {
		return false
	}
	if rel == "." {
		return true
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// acquirePurgeLock acquires and returns the exclusive datadir.Lock for
// targetDir (plus checks CheckRunning), keeping the lock held until the caller
// finishes removing targetDir.
func (u *Uninstaller) acquirePurgeLock(ctx context.Context, svcMgr *ServiceManager, targetDir string) (func(), error) {
	var unlock func()
	if fi, err := os.Stat(targetDir); err == nil && fi.IsDir() {
		ul, lockErr := datadir.Lock(targetDir)
		if lockErr != nil {
			if errors.Is(lockErr, datadir.ErrLocked) {
				return nil, fmt.Errorf("a node is still running in %s; stop it before running \"h8c uninstall --purge\"", targetDir)
			}
			return nil, fmt.Errorf("checking node lock in %s: %w", targetDir, lockErr)
		}
		unlock = ul
	}

	var running bool
	var err error
	if u.CheckRunning != nil {
		running, err = u.CheckRunning(ctx)
	} else {
		probeMgr := &ServiceManager{
			ControlSocket: filepath.Join(targetDir, node.ControlSocket),
		}
		if svcMgr != nil && svcMgr.CheckRunning != nil {
			probeMgr.CheckRunning = svcMgr.CheckRunning
		}
		running, err = probeMgr.isNodeRunning(ctx)
	}
	if err != nil {
		if unlock != nil {
			unlock()
		}
		return nil, fmt.Errorf("checking whether a node is running in %s: %w", targetDir, err)
	}
	if running {
		if unlock != nil {
			unlock()
		}
		return nil, fmt.Errorf("a node is still running in %s; stop it before running \"h8c uninstall --purge\"", targetDir)
	}
	return unlock, nil
}

func (u *Uninstaller) confirmPurge(binPath, dataDir string, dataDirExists bool, svcStatus ServiceResult, willUninstallSvc bool, plannedSkills SkillResult, keepConfigs bool) (bool, error) {
	out := u.promptOut()
	fmt.Fprintln(out, "h8c uninstall --purge will remove:")
	if willUninstallSvc && svcStatus.Installed {
		if svcStatus.UnitPath != "" {
			fmt.Fprintf(out, "  - service %s (%s)\n", svcStatus.ServiceName, svcStatus.UnitPath)
		} else {
			fmt.Fprintf(out, "  - service %s\n", svcStatus.ServiceName)
		}
	}
	if !keepConfigs {
		for _, c := range plannedSkills.Clients {
			for _, f := range c.Files {
				fmt.Fprintf(out, "  - %s\n", f.Path)
			}
		}
	}
	if dataDir != "" && dataDirExists {
		fmt.Fprintf(out, "  - %s (including node.key and sessions.db)\n", dataDir)
	}
	if binPath != "" && pathExistsLstat(binPath) {
		fmt.Fprintf(out, "  - %s\n", binPath)
	}
	fmt.Fprint(out, "Proceed? [y/N]: ")

	line, err := bufio.NewReader(u.promptIn()).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}
	ans := strings.ToLower(strings.TrimSpace(line))
	return ans == "y" || ans == "yes", nil
}

func (u *Uninstaller) removeTargetBinary(goos, binPath string, dryRun bool, res *UninstallResult) error {
	if dryRun {
		res.RemovedPaths = append(res.RemovedPaths, binPath)
		return nil
	}
	if goos == "windows" {
		oldPath := binPath + ".old"
		if err := u.removeFile(oldPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			oldPath = fmt.Sprintf("%s.old.%d", binPath, u.pid())
			_ = u.removeFile(oldPath)
		}
		if err := u.renameFile(binPath, oldPath); err != nil {
			return fmt.Errorf("moving binary %s aside: %w", binPath, err)
		}
		if err := u.removeFile(oldPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			res.Notes = append(res.Notes,
				fmt.Sprintf("moved running binary to %s; delete it manually after this command exits if it remains", oldPath))
		}
		res.RemovedPaths = append(res.RemovedPaths, binPath)
		return nil
	}
	if err := u.removeFile(binPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("removing binary %s: %w", binPath, err)
	}
	res.RemovedPaths = append(res.RemovedPaths, binPath)
	return nil
}

// WriteUninstallSummary prints a human-readable summary of an UninstallResult.
func WriteUninstallSummary(out io.Writer, res UninstallResult) {
	prefix := ""
	if res.DryRun {
		prefix = "[dry-run] "
	}
	if res.ServiceAction == "uninstalled" && res.ServiceName != "" {
		fmt.Fprintf(out, "%suninstalled service %s\n", prefix, res.ServiceName)
	}
	for _, p := range res.RemovedPaths {
		fmt.Fprintf(out, "%sremove %s\n", prefix, p)
	}
	for _, p := range res.PreservedPaths {
		fmt.Fprintf(out, "%spreserved %s\n", prefix, p)
	}
	for _, w := range res.Warnings {
		fmt.Fprintf(out, "warning: %s\n", w)
	}
	for _, n := range res.Notes {
		fmt.Fprintf(out, "note: %s\n", n)
	}
}
