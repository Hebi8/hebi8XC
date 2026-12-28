package setup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/Hebi8/hebi8XC/internal/datadir"
)

func (m *ServiceManager) linuxUnitPath() (string, error) {
	if xdg, ok := m.lookupEnv("XDG_CONFIG_HOME"); ok && strings.TrimSpace(xdg) != "" {
		return filepath.Join(filepath.Clean(xdg), "systemd", "user", LinuxServiceName), nil
	}
	home, err := m.homeDir()
	if err != nil {
		return "", fmt.Errorf("locating home directory: %w", err)
	}
	return filepath.Join(home, ".config", "systemd", "user", LinuxServiceName), nil
}

// RenderLinuxUnit renders the systemd user service unit file for h8c.
func RenderLinuxUnit(binPath string, serviceArgs []string) []byte {
	tokens := make([]string, 0, 1+len(serviceArgs))
	tokens = append(tokens, QuoteSystemdArg(binPath))
	for _, a := range serviceArgs {
		tokens = append(tokens, QuoteSystemdArg(a))
	}
	var buf bytes.Buffer
	buf.WriteString("[Unit]\n")
	buf.WriteString("Description=hebi8XC node (h8c)\n")
	buf.WriteString("After=network-online.target\n")
	buf.WriteString("Wants=network-online.target\n")
	buf.WriteString("\n")
	buf.WriteString("[Service]\n")
	buf.WriteString("ExecStart=" + strings.Join(tokens, " ") + "\n")
	buf.WriteString("Restart=on-failure\n")
	buf.WriteString("RestartSec=10\n")
	buf.WriteString("\n")
	buf.WriteString("[Install]\n")
	buf.WriteString("WantedBy=default.target\n")
	return buf.Bytes()
}

// QuoteSystemdArg quotes a single ExecStart token for systemd, escaping % as %%
// so specifier expansion never corrupts paths, and escaping \ and " inside
// double-quoted tokens.
func QuoteSystemdArg(s string) string {
	escaped := strings.ReplaceAll(s, "%", "%%")
	needsQuote := escaped == ""
	for _, r := range escaped {
		if r <= ' ' || r == '"' || r == '\'' || r == '\\' || r == ';' || r == '#' {
			needsQuote = true
			break
		}
	}
	if !needsQuote {
		return escaped
	}
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range escaped {
		switch r {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return b.String()
}

// ParseSystemdShow parses the output of
// `systemctl [--user] show --property=ActiveState,ExecStart h8c.service`.
func ParseSystemdShow(stdout string) (activeState, execPath string) {
	activeState, _, execPath = parseSystemdShowFull(stdout)
	return activeState, execPath
}

func parseSystemdShowFull(stdout string) (activeState, unitFileState, execPath string) {
	for _, raw := range strings.Split(stdout, "\n") {
		line := strings.TrimSpace(raw)
		if val, ok := strings.CutPrefix(line, "ActiveState="); ok {
			activeState = strings.TrimSpace(val)
		} else if val, ok := strings.CutPrefix(line, "UnitFileState="); ok {
			unitFileState = strings.TrimSpace(val)
		} else if val, ok := strings.CutPrefix(line, "ExecStart="); ok && execPath == "" {
			execPath = parseSystemdExecStartValue(strings.TrimSpace(val))
		}
	}
	return activeState, unitFileState, execPath
}

func parseSystemdExecStartValue(val string) string {
	if val == "" {
		return ""
	}
	if strings.HasPrefix(val, "{") {
		inner := strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(val, "{"), "}"))
		for _, part := range strings.Split(inner, " ; ") {
			part = strings.TrimSpace(part)
			if p, ok := strings.CutPrefix(part, "path="); ok {
				return strings.Trim(strings.TrimSpace(p), `"'`)
			}
		}
		return ""
	}
	return parseSystemdUnitFirstToken(val)
}

func parseSystemdUnitExecStart(data []byte) string {
	for _, raw := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";") {
			continue
		}
		if val, ok := strings.CutPrefix(line, "ExecStart="); ok {
			if tok := parseSystemdUnitFirstToken(strings.TrimSpace(val)); tok != "" {
				return tok
			}
		}
	}
	return ""
}

func parseSystemdUnitFirstToken(val string) string {
	val = strings.TrimLeft(strings.TrimSpace(val), "-@+!:")
	if val == "" {
		return ""
	}
	var out strings.Builder
	if val[0] == '"' {
		for i := 1; i < len(val); i++ {
			if val[i] == '\\' && i+1 < len(val) {
				i++
				out.WriteByte(val[i])
				continue
			}
			if val[i] == '"' {
				break
			}
			out.WriteByte(val[i])
		}
	} else {
		for i := 0; i < len(val); i++ {
			if val[i] == ' ' || val[i] == '\t' {
				break
			}
			out.WriteByte(val[i])
		}
	}
	return strings.ReplaceAll(out.String(), "%%", "%")
}

func isSystemdNotLoadedErr(stderr string) bool {
	s := strings.ToLower(stderr)
	for _, needle := range []string{"not loaded", "does not exist", "not-found", "not found", "no such file"} {
		if strings.Contains(s, needle) {
			return true
		}
	}
	return false
}

func (m *ServiceManager) installLinux(ctx context.Context, binPath string, serviceArgs []string, opts ServiceInstallOptions) (ServiceResult, error) {
	unitPath, err := m.linuxUnitPath()
	if err != nil {
		return ServiceResult{}, err
	}
	content := RenderLinuxUnit(binPath, serviceArgs)
	existing, readErr := os.ReadFile(unitPath)
	existedBefore := readErr == nil
	changed := !existedBefore || !bytes.Equal(existing, content)

	res := ServiceResult{
		Action:         "install",
		DryRun:         opts.DryRun,
		Changed:        changed || !opts.NoStart,
		ServiceName:    LinuxServiceName,
		UnitPath:       unitPath,
		Executable:     binPath,
		UnitExecutable: binPath,
		Args:           serviceArgs,
		Installed:      true,
	}
	if opts.DryRun {
		return res, nil
	}

	if err := os.MkdirAll(filepath.Dir(unitPath), 0o755); err != nil {
		return res, err
	}
	if err := datadir.WriteFile(unitPath, content, 0o644); err != nil {
		return res, err
	}
	if _, stderr, err := m.runCmd(ctx, "systemctl", "--user", "daemon-reload"); err != nil {
		return res, formatCmdError("reloading systemd user daemon", stderr, err)
	}
	if opts.NoStart {
		return res, nil
	}
	if _, stderr, err := m.runCmd(ctx, "systemctl", "--user", "enable", "--now", LinuxServiceName); err != nil {
		return res, formatCmdError("enabling and starting "+LinuxServiceName, stderr, err)
	}
	// When updating an already-existing unit file, restart so an active service
	// picks up the updated ExecStart arguments immediately.
	if existedBefore && changed {
		if _, stderr, err := m.runCmd(ctx, "systemctl", "--user", "restart", LinuxServiceName); err != nil {
			return res, formatCmdError("restarting "+LinuxServiceName, stderr, err)
		}
	}
	res.Loaded = true
	res.LoadedExecutable = binPath
	res.State = "active"
	res.UnitFileState = "enabled"
	return res, nil
}

func (m *ServiceManager) uninstallLinux(ctx context.Context, dryRun bool) (ServiceResult, error) {
	unitPath, err := m.linuxUnitPath()
	if err != nil {
		return ServiceResult{}, err
	}
	unitExists := pathExistsLstat(unitPath)
	stdout, _, showErr := m.runCmd(ctx, "systemctl", "--user", "show", "--property=ActiveState,UnitFileState", LinuxServiceName)
	var activeState, unitFileState string
	if showErr == nil {
		activeState, unitFileState, _ = parseSystemdShowFull(stdout)
	}
	activeOrEnabled := activeState == "active" || activeState == "activating" || activeState == "reloading" || unitFileState == "enabled"

	res := ServiceResult{
		Action:      "uninstall",
		DryRun:      dryRun,
		Changed:     unitExists || activeOrEnabled,
		ServiceName: LinuxServiceName,
		UnitPath:    unitPath,
		Installed:   false,
		Loaded:      false,
	}
	if dryRun || (!unitExists && !activeOrEnabled) {
		return res, nil
	}

	if _, stderr, err := m.runCmd(ctx, "systemctl", "--user", "disable", "--now", LinuxServiceName); err != nil {
		if !isSystemdNotLoadedErr(stderr) {
			return res, formatCmdError("disabling "+LinuxServiceName, stderr, err)
		}
	}
	if unitExists {
		if err := os.Remove(unitPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return res, err
		}
	}
	if _, stderr, err := m.runCmd(ctx, "systemctl", "--user", "daemon-reload"); err != nil {
		return res, formatCmdError("reloading systemd user daemon", stderr, err)
	}
	return res, nil
}

func (m *ServiceManager) startLinux(ctx context.Context) (ServiceResult, error) {
	unitPath, err := m.linuxUnitPath()
	if err != nil {
		return ServiceResult{}, err
	}
	if _, stderr, err := m.runCmd(ctx, "systemctl", "--user", "start", LinuxServiceName); err != nil {
		return ServiceResult{}, formatCmdError("starting "+LinuxServiceName, stderr, err)
	}
	exe := ""
	if raw, err := os.ReadFile(unitPath); err == nil {
		exe = parseSystemdUnitExecStart(raw)
	}
	return ServiceResult{
		Action:         "start",
		Changed:        true,
		ServiceName:    LinuxServiceName,
		UnitPath:       unitPath,
		Executable:     exe,
		UnitExecutable: exe,
		Installed:      pathExistsLstat(unitPath),
		Loaded:         true,
		State:          "active",
	}, nil
}

func (m *ServiceManager) stopLinux(ctx context.Context) (ServiceResult, error) {
	unitPath, err := m.linuxUnitPath()
	if err != nil {
		return ServiceResult{}, err
	}
	if _, stderr, err := m.runCmd(ctx, "systemctl", "--user", "stop", LinuxServiceName); err != nil {
		return ServiceResult{}, formatCmdError("stopping "+LinuxServiceName, stderr, err)
	}
	return ServiceResult{
		Action:      "stop",
		Changed:     true,
		ServiceName: LinuxServiceName,
		UnitPath:    unitPath,
		Installed:   pathExistsLstat(unitPath),
		Loaded:      false,
		State:       "inactive",
	}, nil
}

func (m *ServiceManager) statusLinux(ctx context.Context) (ServiceResult, error) {
	unitPath, err := m.linuxUnitPath()
	if err != nil {
		return ServiceResult{}, err
	}
	installed := pathExistsLstat(unitPath)
	stdout, _, showErr := m.runCmd(ctx, "systemctl", "--user", "show", "--property=ActiveState,UnitFileState,ExecStart", LinuxServiceName)
	var activeState, unitFileState, loadedExe string
	if showErr == nil {
		activeState, unitFileState, loadedExe = parseSystemdShowFull(stdout)
	}
	unitExe := ""
	if installed {
		if raw, err := os.ReadFile(unitPath); err == nil {
			unitExe = parseSystemdUnitExecStart(raw)
		}
	}
	exe := loadedExe
	if exe == "" {
		exe = unitExe
	}
	loaded := activeState == "active" || activeState == "activating" || activeState == "reloading"
	running, _ := m.isNodeRunning(ctx)
	return ServiceResult{
		Action:           "status",
		ServiceName:      LinuxServiceName,
		UnitPath:         unitPath,
		Executable:       exe,
		UnitExecutable:   unitExe,
		LoadedExecutable: loadedExe,
		Installed:        installed,
		Loaded:           loaded,
		Running:          running,
		State:            activeState,
		UnitFileState:    unitFileState,
	}, nil
}
