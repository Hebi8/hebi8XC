package setup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/Hebi8/hebi8XC/internal/control"
	"github.com/Hebi8/hebi8XC/internal/node"
	"github.com/Hebi8/hebi8XC/internal/web"
)

const (
	LinuxServiceName   = "h8c.service"
	DarwinServiceLabel = "io.github.hebi8.h8c"
	WindowsTaskName    = "hebi8XC node"
)

// CmdRunner executes an external command and returns stdout, stderr, and error.
type CmdRunner func(ctx context.Context, name string, args ...string) (stdout, stderr string, err error)

// ServiceInstallOptions configures `h8c service install`.
type ServiceInstallOptions struct {
	Bin     string
	WakeCLI string
	Archive bool
	Web     string
	Listen  string
	Peers   []string
	NoStart bool
	DryRun  bool
}

// ServiceResult reports the outcome of a service install, uninstall, start,
// stop, or status operation.
type ServiceResult struct {
	Action           string   `json:"action"`
	DryRun           bool     `json:"dry_run,omitempty"`
	Changed          bool     `json:"changed,omitempty"`
	ServiceName      string   `json:"service_name"`
	UnitPath         string   `json:"unit_path,omitempty"`
	LogPath          string   `json:"log_path,omitempty"`
	Executable       string   `json:"executable,omitempty"`
	UnitExecutable   string   `json:"unit_executable,omitempty"`
	LoadedExecutable string   `json:"loaded_executable,omitempty"`
	Args             []string `json:"args,omitempty"`
	Installed        bool     `json:"installed"`
	Loaded           bool     `json:"loaded"`
	Running          bool     `json:"running"`
	State            string   `json:"state,omitempty"`
	UnitFileState    string   `json:"unit_file_state,omitempty"`
	Notes            []string `json:"notes,omitempty"`
}

// ServiceManager manages the OS background service for h8c across macOS
// (launchd), Linux (systemd --user), and Windows (Task Scheduler).
type ServiceManager struct {
	GOOS            string
	DataDir         string
	ExplicitDataDir bool
	ControlSocket   string

	HomeDir      func() (string, error)
	LookupEnv    func(string) (string, bool)
	LookPath     func(string) (string, error)
	ExecPath     func() (string, error)
	RunCmd       CmdRunner
	GetUID       func() int
	GetPID       func() int
	CheckRunning func(ctx context.Context) (bool, error)
	Stat         func(string) (os.FileInfo, error)
}

func (m *ServiceManager) goos() string {
	if m != nil && m.GOOS != "" {
		return m.GOOS
	}
	return runtime.GOOS
}

func (m *ServiceManager) homeDir() (string, error) {
	if m != nil && m.HomeDir != nil {
		return m.HomeDir()
	}
	return os.UserHomeDir()
}

func (m *ServiceManager) lookupEnv(key string) (string, bool) {
	if m != nil && m.LookupEnv != nil {
		return m.LookupEnv(key)
	}
	return os.LookupEnv(key)
}

func (m *ServiceManager) lookPath(file string) (string, error) {
	if m != nil && m.LookPath != nil {
		return m.LookPath(file)
	}
	return exec.LookPath(file)
}

func (m *ServiceManager) execPath() (string, error) {
	if m != nil && m.ExecPath != nil {
		return m.ExecPath()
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

func (m *ServiceManager) runCmd(ctx context.Context, name string, args ...string) (string, string, error) {
	if m != nil && m.RunCmd != nil {
		return m.RunCmd(ctx, name, args...)
	}
	cmd := exec.CommandContext(ctx, name, args...)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	return outBuf.String(), errBuf.String(), err
}

func (m *ServiceManager) uid() int {
	if m != nil && m.GetUID != nil {
		return m.GetUID()
	}
	return os.Getuid()
}

func (m *ServiceManager) pid() int {
	if m != nil && m.GetPID != nil {
		return m.GetPID()
	}
	return os.Getpid()
}

func (m *ServiceManager) statFile(path string) (os.FileInfo, error) {
	if m != nil && m.Stat != nil {
		return m.Stat(path)
	}
	return os.Stat(path)
}

// ProbeNodeRunning checks whether a local node is answering on control.sock.
// If override is non-nil, it is called instead of dialing the socket.
func ProbeNodeRunning(ctx context.Context, controlSocket, dataDir string, override func(context.Context) (bool, error)) (bool, error) {
	if override != nil {
		return override(ctx)
	}
	sock := controlSocket
	if sock == "" && dataDir != "" {
		sock = filepath.Join(dataDir, node.ControlSocket)
	}
	if sock == "" {
		return false, nil
	}
	probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var status json.RawMessage
	err := control.Dial(sock).Get(probeCtx, "/v1/status", &status)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, control.ErrNotRunning) {
		return false, nil
	}
	return false, err
}

func (m *ServiceManager) isNodeRunning(ctx context.Context) (bool, error) {
	if m == nil {
		return false, nil
	}
	return ProbeNodeRunning(ctx, m.ControlSocket, m.DataDir, m.CheckRunning)
}

// Install writes and optionally starts the OS background service for h8c.
func (m *ServiceManager) Install(ctx context.Context, opts ServiceInstallOptions) (ServiceResult, error) {
	goos := m.goos()
	if err := validateServiceInstallOptions(opts); err != nil {
		return ServiceResult{}, err
	}
	binPath, err := m.resolveServiceBin(goos, opts.Bin)
	if err != nil {
		return ServiceResult{}, err
	}
	serviceArgs, err := m.buildServiceArgs(goos, binPath, opts)
	if err != nil {
		return ServiceResult{}, err
	}
	if err := validateServiceTokens(goos, append([]string{binPath}, serviceArgs...)); err != nil {
		return ServiceResult{}, err
	}

	switch goos {
	case "darwin":
		return m.installDarwin(ctx, binPath, serviceArgs, opts)
	case "linux":
		return m.installLinux(ctx, binPath, serviceArgs, opts)
	case "windows":
		return m.installWindows(ctx, binPath, serviceArgs, opts)
	default:
		return ServiceResult{}, fmt.Errorf("service management is not supported on %s", goos)
	}
}

// Uninstall stops and removes the OS background service for h8c.
func (m *ServiceManager) Uninstall(ctx context.Context, dryRun bool) (ServiceResult, error) {
	switch m.goos() {
	case "darwin":
		return m.uninstallDarwin(ctx, dryRun)
	case "linux":
		return m.uninstallLinux(ctx, dryRun)
	case "windows":
		return m.uninstallWindows(ctx, dryRun)
	default:
		return ServiceResult{}, fmt.Errorf("service management is not supported on %s", m.goos())
	}
}

// Start starts the installed OS background service.
func (m *ServiceManager) Start(ctx context.Context) (ServiceResult, error) {
	switch m.goos() {
	case "darwin":
		return m.startDarwin(ctx)
	case "linux":
		return m.startLinux(ctx)
	case "windows":
		return m.startWindows(ctx)
	default:
		return ServiceResult{}, fmt.Errorf("service management is not supported on %s", m.goos())
	}
}

// Stop stops the OS background service while leaving its unit installed.
func (m *ServiceManager) Stop(ctx context.Context) (ServiceResult, error) {
	switch m.goos() {
	case "darwin":
		return m.stopDarwin(ctx)
	case "linux":
		return m.stopLinux(ctx)
	case "windows":
		return m.stopWindows(ctx)
	default:
		return ServiceResult{}, fmt.Errorf("service management is not supported on %s", m.goos())
	}
}

// Status reports whether the OS background service is installed, loaded, and
// answering on control.sock.
func (m *ServiceManager) Status(ctx context.Context) (ServiceResult, error) {
	switch m.goos() {
	case "darwin":
		return m.statusDarwin(ctx)
	case "linux":
		return m.statusLinux(ctx)
	case "windows":
		return m.statusWindows(ctx)
	default:
		return ServiceResult{}, fmt.Errorf("service management is not supported on %s", m.goos())
	}
}

func validateServiceInstallOptions(opts ServiceInstallOptions) error {
	if opts.Web != "" && opts.Web != "none" {
		if err := web.LoopbackAddr(opts.Web); err != nil {
			return err
		}
	}
	if opts.Listen != "" {
		if _, port, err := net.SplitHostPort(opts.Listen); err != nil || port == "" {
			return fmt.Errorf("--listen %q: want HOST:PORT", opts.Listen)
		}
	}
	for _, p := range opts.Peers {
		if strings.TrimSpace(p) == "" {
			return errors.New("--peer cannot be empty")
		}
	}
	return nil
}

func (m *ServiceManager) resolveServiceBin(goos, explicit string) (string, error) {
	var resolved string
	var err error
	if explicit != "" {
		resolved, err = absForOS(goos, explicit)
	} else {
		var p string
		p, err = m.execPath()
		if err == nil {
			resolved, err = absForOS(goos, p)
		}
	}
	if err != nil {
		return "", err
	}
	if fi, statErr := m.statFile(resolved); statErr == nil && fi.IsDir() {
		return "", fmt.Errorf("--bin %s is a directory", resolved)
	}
	return resolved, nil
}

func (m *ServiceManager) buildServiceArgs(goos, binPath string, opts ServiceInstallOptions) ([]string, error) {
	var args []string
	if m.ExplicitDataDir && strings.TrimSpace(m.DataDir) != "" {
		absData, err := absForOS(goos, m.DataDir)
		if err != nil {
			return nil, fmt.Errorf("resolving --data-dir: %w", err)
		}
		args = append(args, "--data-dir", absData)
	}
	args = append(args, "up")

	wakePath, err := m.resolveWakeCLI(goos, binPath, opts.WakeCLI)
	if err != nil {
		return nil, err
	}
	if wakePath != "" {
		args = append(args, "--wake-cli", wakePath)
	}
	if opts.Archive {
		args = append(args, "--archive")
	}
	if opts.Web != "" {
		args = append(args, "--web", opts.Web)
	}
	if opts.Listen != "" {
		args = append(args, "--listen", opts.Listen)
	}
	for _, raw := range opts.Peers {
		p := strings.TrimSpace(raw)
		if _, _, err := net.SplitHostPort(p); err != nil {
			p = net.JoinHostPort(p, strconv.Itoa(node.DefaultPort))
		}
		args = append(args, "--peer", p)
	}
	return args, nil
}

func (m *ServiceManager) resolveWakeCLI(goos, binPath, explicit string) (string, error) {
	if strings.TrimSpace(explicit) != "" {
		return absForOS(goos, explicit)
	}
	wakeName := "wake-cli"
	if goos == "windows" {
		wakeName = "wake-cli.exe"
	}
	sibling := joinForOS(goos, dirForOS(goos, binPath), wakeName)
	if fi, err := m.statFile(sibling); err == nil && !fi.IsDir() {
		return sibling, nil
	}
	if found, err := m.lookPath("wake-cli"); err == nil && strings.TrimSpace(found) != "" {
		return absForOS(goos, found)
	}
	return "", nil
}

func validateServiceTokens(goos string, tokens []string) error {
	for _, tok := range tokens {
		if strings.ContainsAny(tok, "\r\n\x00") {
			return fmt.Errorf("service argument contains invalid control character: %q", tok)
		}
		if goos == "windows" && strings.Contains(tok, `"`) {
			return fmt.Errorf("Windows service argument cannot contain double quotes: %q", tok)
		}
	}
	return nil
}

func absForOS(goos, p string) (string, error) {
	if strings.TrimSpace(p) == "" {
		return "", errors.New("empty path")
	}
	if goos == "windows" {
		norm := strings.ReplaceAll(p, "/", `\`)
		if isConcreteWindowsAbsPath(norm) {
			return cleanWindowsPath(norm), nil
		}
		abs, err := filepath.Abs(p)
		if err != nil {
			return "", err
		}
		return filepath.Clean(abs), nil
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	return filepath.Clean(abs), nil
}

func cleanWindowsPath(p string) string {
	p = strings.ReplaceAll(p, "/", `\`)
	for strings.Contains(p, `\\`) && !strings.HasPrefix(p, `\\`) {
		p = strings.ReplaceAll(p, `\\`, `\`)
	}
	if len(p) > 3 {
		p = strings.TrimRight(p, `\`)
	}
	return p
}

func dirForOS(goos, p string) string {
	if goos == "windows" && (runtime.GOOS == "windows" || isConcreteWindowsAbsPath(p)) {
		p = cleanWindowsPath(p)
		idx := strings.LastIndex(p, `\`)
		if idx < 0 {
			return "."
		}
		if idx == 2 && len(p) >= 3 && p[1] == ':' {
			return p[:3]
		}
		return p[:idx]
	}
	return filepath.Dir(p)
}

func joinForOS(goos string, elem ...string) string {
	if goos == "windows" && (runtime.GOOS == "windows" || (len(elem) > 0 && isConcreteWindowsAbsPath(elem[0]))) {
		var parts []string
		for _, e := range elem {
			e = strings.ReplaceAll(e, "/", `\`)
			if e == "" {
				continue
			}
			if len(parts) > 0 {
				e = strings.TrimLeft(e, `\`)
			}
			if len(e) > 3 || (len(e) > 0 && e[len(e)-1] == '\\' && !(len(e) == 3 && e[1] == ':')) {
				e = strings.TrimRight(e, `\`)
			}
			if e != "" {
				parts = append(parts, e)
			}
		}
		if len(parts) == 0 {
			return ""
		}
		out := parts[0]
		for _, p := range parts[1:] {
			if strings.HasSuffix(out, `\`) {
				out += p
			} else {
				out += `\` + p
			}
		}
		return out
	}
	return filepath.Join(elem...)
}

func formatCmdError(action, stderr string, err error) error {
	if msg := strings.TrimSpace(stderr); msg != "" {
		return fmt.Errorf("%s: %w: %s", action, err, msg)
	}
	return fmt.Errorf("%s: %w", action, err)
}

// WriteServiceSummary prints a concise human-readable summary of a
// ServiceResult.
func WriteServiceSummary(out io.Writer, res ServiceResult) {
	prefix := ""
	if res.DryRun {
		prefix = "[dry-run] "
	}
	switch res.Action {
	case "status":
		fmt.Fprintf(out, "service:   %s\n", res.ServiceName)
		if res.UnitPath != "" {
			fmt.Fprintf(out, "unit:      %s\n", res.UnitPath)
		}
		if res.Executable != "" {
			fmt.Fprintf(out, "binary:    %s\n", res.Executable)
		}
		fmt.Fprintf(out, "installed: %t\n", res.Installed)
		fmt.Fprintf(out, "loaded:    %t\n", res.Loaded)
		fmt.Fprintf(out, "running:   %t\n", res.Running)
		if res.State != "" {
			fmt.Fprintf(out, "state:     %s\n", res.State)
		}
	case "install":
		if res.UnitPath != "" {
			fmt.Fprintf(out, "%sinstalled %s (%s)\n", prefix, res.ServiceName, res.UnitPath)
		} else {
			fmt.Fprintf(out, "%sinstalled %s\n", prefix, res.ServiceName)
		}
		if res.Loaded {
			fmt.Fprintf(out, "%sstarted %s\n", prefix, res.ServiceName)
		}
	case "uninstall":
		if !res.Changed {
			fmt.Fprintf(out, "%s%s is not installed\n", prefix, res.ServiceName)
		} else {
			fmt.Fprintf(out, "%suninstalled %s\n", prefix, res.ServiceName)
		}
	case "start":
		fmt.Fprintf(out, "started %s\n", res.ServiceName)
	case "stop":
		fmt.Fprintf(out, "stopped %s\n", res.ServiceName)
	}
	for _, n := range res.Notes {
		fmt.Fprintf(out, "note: %s\n", n)
	}
}
