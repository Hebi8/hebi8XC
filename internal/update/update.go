package update

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"time"

	"github.com/Hebi8/hebi8XC/internal/buildinfo"
)

// Options controls a single `h8c update` invocation.
type Options struct {
	Check            bool
	Version          string
	Force            bool
	NoRestart        bool
	CodeSignIdentity string
}

// Result reports the outcome of `h8c update` for both human and JSON output.
type Result struct {
	CurrentVersion   string   `json:"current_version"`
	CurrentCommit    string   `json:"current_commit,omitempty"`
	TargetVersion    string   `json:"target_version"`
	UpdateAvailable  bool     `json:"update_available"`
	UpToDate         bool     `json:"up_to_date"`
	Updated          bool     `json:"updated"`
	CheckOnly        bool     `json:"check_only,omitempty"`
	Executable       string   `json:"executable,omitempty"`
	Asset            string   `json:"asset,omitempty"`
	SHA256           string   `json:"sha256,omitempty"`
	CodeSigned       bool     `json:"codesigned,omitempty"`
	CodeSignIdentity string   `json:"codesign_identity,omitempty"`
	ServiceAction    string   `json:"service_action,omitempty"`
	ServiceName      string   `json:"service_name,omitempty"`
	SkillsRefreshed  []string `json:"skills_refreshed,omitempty"`
	Notes            []string `json:"notes,omitempty"`
	Warnings         []string `json:"warnings,omitempty"`
}

// CmdRunner executes an external command and returns stdout, stderr, and error.
type CmdRunner func(ctx context.Context, name string, args ...string) (stdout, stderr string, err error)

// Updater performs GitHub Release checks, integrity verification, binary
// replacement, macOS code-signature preservation and safe service restarts.
type Updater struct {
	Repo              string
	APIBase           string
	HTTPClient        *http.Client
	DownloadClient    *http.Client
	AllowLoopbackHTTP bool

	DataDir       string
	ControlSocket string

	CurrentVersion string
	CurrentCommit  string
	GOOS           string
	GOARCH         string

	ExecPath      func() (string, error)
	RunCmd        CmdRunner
	CheckRunning  func(ctx context.Context) (bool, error)
	RefreshSkills func(ctx context.Context, execPath string) ([]string, error)
	GetUID        func() int
	GetPID        func() int
	Rename        func(oldpath, newpath string) error
	Remove        func(path string) error
	EvalSymlinks  func(path string) (string, error)
	SyncDir       func(dir string) error
	LookupEnv     func(key string) (string, bool)

	MaxChecksumsBytes int64
	MaxArchiveBytes   int64
	MaxBinaryBytes    int64
}

// New returns an Updater configured with production defaults.
func New(dataDir, controlSocket string) *Updater {
	u := &Updater{
		Repo:          DefaultRepo,
		APIBase:       DefaultAPIBase,
		DataDir:       dataDir,
		ControlSocket: controlSocket,
	}
	u.RefreshSkills = u.defaultRefreshSkills
	return u
}

func (u *Updater) defaultRefreshSkills(ctx context.Context, execPath string) ([]string, error) {
	refreshCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	stdout, stderr, err := u.runCmd(refreshCtx, execPath, "setup", "--refresh", "--json")
	if err != nil {
		return nil, formatCmdError("running "+filepath.Base(execPath)+" setup --refresh --json", stderr, err)
	}
	var parsed struct {
		Clients []struct {
			Name    string `json:"name"`
			Changed bool   `json:"changed"`
		} `json:"clients"`
	}
	if err := json.Unmarshal([]byte(stdout), &parsed); err != nil {
		return nil, fmt.Errorf("decoding skill refresh output: %w", err)
	}
	var refreshed []string
	for _, c := range parsed.Clients {
		if c.Changed && c.Name != "" {
			refreshed = append(refreshed, c.Name)
		}
	}
	return refreshed, nil
}

func (u *Updater) goos() string {
	if u.GOOS != "" {
		return u.GOOS
	}
	return runtime.GOOS
}

func (u *Updater) lookupEnv(key string) (string, bool) {
	if u.LookupEnv != nil {
		return u.LookupEnv(key)
	}
	return os.LookupEnv(key)
}

func (u *Updater) goarch() string {
	if u.GOARCH != "" {
		return u.GOARCH
	}
	return runtime.GOARCH
}

func (u *Updater) currentBuild() BuildState {
	v := u.CurrentVersion
	c := u.CurrentCommit
	if v == "" {
		v = buildinfo.Version()
		if c == "" {
			c = buildinfo.Commit()
		}
	}
	return ClassifyBuild(v, c)
}

func (u *Updater) execPath() (string, error) {
	if u.ExecPath != nil {
		p, err := u.ExecPath()
		if err != nil {
			return "", err
		}
		if resolved, err := u.evalSymlinks(p); err == nil {
			return resolved, nil
		}
		return p, nil
	}
	p, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("locating current executable: %w", err)
	}
	resolved, err := u.evalSymlinks(p)
	if err != nil {
		return "", fmt.Errorf("resolving executable symlinks for %s: %w", p, err)
	}
	return resolved, nil
}

func (u *Updater) runCmd(ctx context.Context, name string, args ...string) (string, string, error) {
	if u.RunCmd != nil {
		return u.RunCmd(ctx, name, args...)
	}
	cmd := exec.CommandContext(ctx, name, args...)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	return outBuf.String(), errBuf.String(), err
}

func (u *Updater) uid() int {
	if u.GetUID != nil {
		return u.GetUID()
	}
	return os.Getuid()
}

func (u *Updater) pid() int {
	if u.GetPID != nil {
		return u.GetPID()
	}
	return os.Getpid()
}

func (u *Updater) renameFile(oldpath, newpath string) error {
	if u.Rename != nil {
		return u.Rename(oldpath, newpath)
	}
	return os.Rename(oldpath, newpath)
}

func (u *Updater) removeFile(path string) error {
	if u.Remove != nil {
		return u.Remove(path)
	}
	return os.Remove(path)
}

func (u *Updater) evalSymlinks(path string) (string, error) {
	if u.EvalSymlinks != nil {
		return u.EvalSymlinks(path)
	}
	return filepath.EvalSymlinks(path)
}

func (u *Updater) syncDirectory(dir string) error {
	if u.SyncDir != nil {
		return u.SyncDir(dir)
	}
	return syncDir(dir)
}

// Run checks for and optionally installs a GitHub Release of h8c.
func (u *Updater) Run(ctx context.Context, opts Options) (Result, error) {
	if opts.CodeSignIdentity != "" && u.goos() != "darwin" {
		return Result{}, fmt.Errorf("--codesign is only supported on macOS")
	}

	var explicitTag string
	if opts.Version != "" {
		norm, _, err := NormalizeTag(opts.Version)
		if err != nil {
			return Result{}, fmt.Errorf("--version %q: %w", opts.Version, err)
		}
		explicitTag = norm
	}

	cur := u.currentBuild()
	rel, targetSV, err := u.fetchRelease(ctx, explicitTag)
	if err != nil {
		return Result{}, err
	}

	res := Result{
		CurrentVersion: cur.Display,
		CurrentCommit:  cur.Commit,
		TargetVersion:  rel.TagName,
		CheckOnly:      opts.Check,
	}

	assetName := ArchiveAssetName(rel.TagName, u.goos(), u.goarch())
	archiveAsset, hasArchive := findAsset(rel, assetName)
	checksumAsset, hasChecksums := findAsset(rel, checksumsAssetName)
	if hasArchive {
		res.Asset = archiveAsset.Name
	}

	decision, err := decideUpdate(cur, targetSV, explicitTag != "", opts.Force, opts.Check, &res)
	if err != nil {
		return res, err
	}

	// Verify both the platform archive and checksums.txt exist before reporting
	// an installable update (including in --check mode), while still allowing an
	// already up-to-date check without --force to succeed cleanly.
	needAssets := decision.proceed || (opts.Check && (res.UpdateAvailable || opts.Force || (explicitTag != "" && !res.UpToDate)))
	if needAssets {
		if !hasArchive {
			res.UpdateAvailable = false
			return res, fmt.Errorf("release %s has no binary archive for %s/%s (expected %s)",
				rel.TagName, u.goos(), u.goarch(), assetName)
		}
		if !hasChecksums {
			res.UpdateAvailable = false
			return res, fmt.Errorf("release %s is missing %s", rel.TagName, checksumsAssetName)
		}
	}
	if opts.Check || !decision.proceed {
		return res, nil
	}

	execPath, err := u.execPath()
	if err != nil {
		return res, err
	}
	res.Executable = execPath

	checksumRaw, err := u.downloadBytes(ctx, checksumAsset.BrowserDownloadURL, u.maxChecksumsBytes())
	if err != nil {
		return res, fmt.Errorf("downloading %s: %w", checksumsAssetName, err)
	}
	checksums, err := ParseChecksums(checksumRaw)
	if err != nil {
		return res, err
	}
	wantSHA, ok := checksums[archiveAsset.Name]
	if !ok {
		return res, fmt.Errorf("%s has no entry for %s", checksumsAssetName, archiveAsset.Name)
	}

	targetDir := filepath.Dir(execPath)
	archivePath, _, gotSHA, err := u.downloadToTempAndHash(ctx, archiveAsset.BrowserDownloadURL, targetDir, u.maxArchiveBytes())
	if err != nil {
		return res, fmt.Errorf("downloading %s: %w", archiveAsset.Name, err)
	}
	defer os.Remove(archivePath)

	// Verify exact SHA-256 BEFORE opening tar.gz / zip.
	if err := VerifySHA256(gotSHA, wantSHA); err != nil {
		return res, fmt.Errorf("verifying %s: %w", archiveAsset.Name, err)
	}
	res.SHA256 = gotSHA

	wantBin := BinaryName(u.goos())
	stagedPath, err := u.stageBinary(targetDir, func(w io.Writer) (int64, error) {
		return ExtractBinary(archivePath, archiveAsset.Name, wantBin, w, u.maxBinaryBytes())
	})
	_ = os.Remove(archivePath)
	if err != nil {
		return res, err
	}
	swapped := false
	defer func() {
		if !swapped {
			os.Remove(stagedPath)
		}
	}()

	// On macOS, verify pre-signed release binaries against the installed
	// designated requirement (or re-sign locally / apply --codesign) BEFORE
	// replacing execPath so Documents TCC grants are never silently broken.
	signed, signID, err := u.signStagedIfNeeded(ctx, execPath, stagedPath, opts.CodeSignIdentity)
	if err != nil {
		return res, err
	}
	res.CodeSigned = signed
	res.CodeSignIdentity = signID

	oldExecPath, err := u.replaceBinary(execPath, stagedPath)
	if err != nil {
		return res, err
	}
	swapped = true
	res.Updated = true

	if u.RefreshSkills != nil {
		refreshed, refreshErr := u.RefreshSkills(ctx, execPath)
		if refreshErr != nil {
			res.Warnings = append(res.Warnings, fmt.Sprintf("could not refresh installed agent skills: %v", refreshErr))
		} else if len(refreshed) > 0 {
			res.SkillsRefreshed = refreshed
		}
	}

	if err := u.maybeRestartService(ctx, execPath, oldExecPath, rel.TagName, opts.NoRestart, &res); err != nil {
		return res, fmt.Errorf("updated %s to %s, but %w", execPath, rel.TagName, err)
	}
	return res, nil
}

type updateDecision struct {
	proceed bool
}

func decideUpdate(cur BuildState, target SemVer, explicitVersion, force, checkOnly bool, res *Result) (updateDecision, error) {
	switch {
	case cur.IsDevel:
		res.UpdateAvailable = true
		res.UpToDate = false
		if cur.IsDirty {
			if checkOnly {
				res.Notes = append(res.Notes, "current binary is a dirty local build; pass --force to replace it")
				return updateDecision{proceed: false}, nil
			}
			if !force {
				return updateDecision{}, fmt.Errorf("refusing to overwrite dirty local build %s; pass --force to update anyway", cur.Display)
			}
		}
		return updateDecision{proceed: !checkOnly}, nil

	case cur.HasSemVer:
		cmp := cur.SemVer.Compare(target)
		switch {
		case cmp < 0:
			res.UpdateAvailable = true
			res.UpToDate = false
			if cur.IsDirty {
				if checkOnly {
					res.Notes = append(res.Notes, "current binary is a dirty local build; pass --force to replace it")
					return updateDecision{proceed: false}, nil
				}
				if !force {
					return updateDecision{}, fmt.Errorf("refusing to overwrite dirty local build %s; pass --force to update anyway", cur.Display)
				}
			}
			return updateDecision{proceed: !checkOnly}, nil

		case cmp == 0:
			if cur.IsDirty {
				res.UpdateAvailable = false
				res.UpToDate = false
				if checkOnly {
					res.Notes = append(res.Notes, "current binary is a dirty local build; pass --force to replace it")
					return updateDecision{proceed: false}, nil
				}
				if !force {
					return updateDecision{}, fmt.Errorf("refusing to overwrite dirty local build %s; pass --force to replace with %s", cur.Display, target.Raw)
				}
				return updateDecision{proceed: true}, nil
			}
			res.UpdateAvailable = false
			res.UpToDate = true
			if checkOnly || !force {
				return updateDecision{proceed: false}, nil
			}
			return updateDecision{proceed: true}, nil

		default: // cmp > 0: current build is newer than target
			res.UpdateAvailable = false
			res.UpToDate = false
			if cur.IsDirty {
				if checkOnly {
					res.Notes = append(res.Notes, fmt.Sprintf("current build %s is newer than %s and is a dirty local build; pass --force to replace it", cur.Display, target.Raw))
					return updateDecision{proceed: false}, nil
				}
				if !force {
					return updateDecision{}, fmt.Errorf("refusing to overwrite dirty local build %s; pass --force to downgrade to %s", cur.Display, target.Raw)
				}
				return updateDecision{proceed: true}, nil
			}
			if checkOnly {
				if explicitVersion {
					res.Notes = append(res.Notes, fmt.Sprintf("current build %s is newer than %s (running without --check will downgrade)", cur.Display, target.Raw))
				} else {
					res.Notes = append(res.Notes, fmt.Sprintf("current build %s is newer than latest release %s", cur.Display, target.Raw))
				}
				return updateDecision{proceed: false}, nil
			}
			if explicitVersion || force {
				return updateDecision{proceed: true}, nil
			}
			return updateDecision{}, fmt.Errorf("current build %s is newer than latest release %s; pass --version %s or --force to downgrade",
				cur.Display, target.Raw, target.Raw)
		}

	default:
		res.UpdateAvailable = false
		res.UpToDate = false
		if checkOnly {
			res.Notes = append(res.Notes, fmt.Sprintf("cannot compare current version %q with %s", cur.Display, target.Raw))
			return updateDecision{proceed: false}, nil
		}
		if !force {
			return updateDecision{}, fmt.Errorf("cannot compare current version %q with %s; pass --force to update anyway", cur.Display, target.Raw)
		}
		return updateDecision{proceed: true}, nil
	}
}
