package setup

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/Hebi8/hebi8XC/internal/datadir"
)

func (m *ServiceManager) darwinPaths() (plistPath, logPath string, err error) {
	home, err := m.homeDir()
	if err != nil {
		return "", "", fmt.Errorf("locating home directory: %w", err)
	}
	plistPath = filepath.Join(home, "Library", "LaunchAgents", DarwinServiceLabel+".plist")
	logPath = filepath.Join(home, "Library", "Logs", "h8c.log")
	return plistPath, logPath, nil
}

func (m *ServiceManager) darwinTarget() (domain, target string) {
	uid := m.uid()
	domain = fmt.Sprintf("gui/%d", uid)
	target = fmt.Sprintf("gui/%d/%s", uid, DarwinServiceLabel)
	return domain, target
}

// RenderDarwinPlist renders the launchd LaunchAgent XML plist for h8c.
func RenderDarwinPlist(binPath string, serviceArgs []string, logPath string) ([]byte, error) {
	binDir := filepath.Dir(binPath)
	pathEnv := buildDarwinServicePath(binDir)

	var buf bytes.Buffer
	buf.WriteString(`<?xml version="1.0" encoding="UTF-8"?>` + "\n")
	buf.WriteString(`<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">` + "\n")
	buf.WriteString(`<plist version="1.0">` + "\n")
	buf.WriteString("<dict>\n")
	writePlistKeyString(&buf, "Label", DarwinServiceLabel)
	buf.WriteString("  <key>AssociatedBundleIdentifiers</key>\n")
	buf.WriteString("  <array>\n")
	writePlistArrayString(&buf, "com.hebi8.spine-client")
	buf.WriteString("  </array>\n")
	buf.WriteString("  <key>ProgramArguments</key>\n")
	buf.WriteString("  <array>\n")
	writePlistArrayString(&buf, binPath)
	for _, a := range serviceArgs {
		writePlistArrayString(&buf, a)
	}
	buf.WriteString("  </array>\n")
	buf.WriteString("  <key>EnvironmentVariables</key>\n")
	buf.WriteString("  <dict>\n")
	buf.WriteString("    <key>PATH</key><string>")
	if err := xml.EscapeText(&buf, []byte(pathEnv)); err != nil {
		return nil, err
	}
	buf.WriteString("</string>\n")
	buf.WriteString("  </dict>\n")
	buf.WriteString("  <key>RunAtLoad</key><true/>\n")
	buf.WriteString("  <key>KeepAlive</key><dict><key>SuccessfulExit</key><false/></dict>\n")
	buf.WriteString("  <key>ThrottleInterval</key><integer>10</integer>\n")
	writePlistKeyString(&buf, "StandardOutPath", logPath)
	writePlistKeyString(&buf, "StandardErrorPath", logPath)
	buf.WriteString("</dict>\n")
	buf.WriteString("</plist>\n")
	return buf.Bytes(), nil
}

func buildDarwinServicePath(binDir string) string {
	base := []string{"/opt/homebrew/bin", "/usr/local/bin", "/usr/bin", "/bin", "/usr/sbin", "/sbin"}
	if binDir == "" || binDir == "." {
		return strings.Join(base, ":")
	}
	out := make([]string, 0, len(base)+1)
	out = append(out, binDir)
	for _, p := range base {
		if p != binDir {
			out = append(out, p)
		}
	}
	return strings.Join(out, ":")
}

func writePlistKeyString(buf *bytes.Buffer, key, val string) {
	buf.WriteString("  <key>")
	_ = xml.EscapeText(buf, []byte(key))
	buf.WriteString("</key><string>")
	_ = xml.EscapeText(buf, []byte(val))
	buf.WriteString("</string>\n")
}

func writePlistArrayString(buf *bytes.Buffer, val string) {
	buf.WriteString("    <string>")
	_ = xml.EscapeText(buf, []byte(val))
	buf.WriteString("</string>\n")
}

// ParseDarwinPlistProgram extracts the first ProgramArguments string from a
// launchd XML plist.
func ParseDarwinPlistProgram(data []byte) string {
	dec := xml.NewDecoder(bytes.NewReader(data))
	inProgramArgs := false
	inArray := false
	for {
		tok, err := dec.Token()
		if err != nil {
			return ""
		}
		se, ok := tok.(xml.StartElement)
		if !ok {
			if ee, ok := tok.(xml.EndElement); ok && inArray && ee.Name.Local == "array" {
				return ""
			}
			continue
		}
		switch {
		case !inProgramArgs && se.Name.Local == "key":
			var key string
			if err := dec.DecodeElement(&key, &se); err == nil && key == "ProgramArguments" {
				inProgramArgs = true
			}
		case inProgramArgs && !inArray && se.Name.Local == "array":
			inArray = true
		case inProgramArgs && !inArray:
			inProgramArgs = false
		case inArray && se.Name.Local == "string":
			var val string
			if err := dec.DecodeElement(&val, &se); err == nil {
				return val
			}
			return ""
		}
	}
}

// ParseLaunchctlPrint parses the `program = ...` line from
// `launchctl print gui/<uid>/io.github.hebi8.h8c`.
func ParseLaunchctlPrint(stdout string) string {
	for _, raw := range strings.Split(stdout, "\n") {
		line := strings.TrimSpace(raw)
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		if strings.TrimSpace(k) == "program" {
			return strings.Trim(strings.TrimSpace(v), `"'`)
		}
	}
	return ""
}

func (m *ServiceManager) installDarwin(ctx context.Context, binPath string, serviceArgs []string, opts ServiceInstallOptions) (ServiceResult, error) {
	plistPath, logPath, err := m.darwinPaths()
	if err != nil {
		return ServiceResult{}, err
	}
	content, err := RenderDarwinPlist(binPath, serviceArgs, logPath)
	if err != nil {
		return ServiceResult{}, err
	}
	existing, readErr := os.ReadFile(plistPath)
	changed := readErr != nil || !bytes.Equal(existing, content)

	res := ServiceResult{
		Action:         "install",
		DryRun:         opts.DryRun,
		Changed:        changed || !opts.NoStart,
		ServiceName:    DarwinServiceLabel,
		UnitPath:       plistPath,
		LogPath:        logPath,
		Executable:     binPath,
		UnitExecutable: binPath,
		Args:           serviceArgs,
		Installed:      true,
	}
	if opts.DryRun {
		return res, nil
	}

	if err := os.MkdirAll(filepath.Dir(plistPath), 0o755); err != nil {
		return res, err
	}
	if err := os.MkdirAll(filepath.Dir(logPath), 0o755); err != nil {
		return res, err
	}
	if err := datadir.WriteFile(plistPath, content, 0o644); err != nil {
		return res, err
	}

	if opts.NoStart {
		return res, nil
	}

	domain, target := m.darwinTarget()
	// Best-effort unload of any previous job before bootstrapping the updated plist.
	_, _, _ = m.runCmd(ctx, "launchctl", "bootout", target)
	_, bsStderr, bsErr := m.runCmd(ctx, "launchctl", "bootstrap", domain, plistPath)
	_, ksStderr, ksErr := m.runCmd(ctx, "launchctl", "kickstart", "-k", target)
	if ksErr != nil {
		if bsErr != nil {
			return res, formatCmdError("bootstrapping "+DarwinServiceLabel, bsStderr, bsErr)
		}
		return res, formatCmdError("starting "+DarwinServiceLabel, ksStderr, ksErr)
	}
	res.Loaded = true
	res.LoadedExecutable = binPath
	return res, nil
}

func (m *ServiceManager) uninstallDarwin(ctx context.Context, dryRun bool) (ServiceResult, error) {
	plistPath, logPath, err := m.darwinPaths()
	if err != nil {
		return ServiceResult{}, err
	}
	_, target := m.darwinTarget()
	plistExists := pathExistsLstat(plistPath)
	_, _, printErr := m.runCmd(ctx, "launchctl", "print", target)
	loaded := printErr == nil

	res := ServiceResult{
		Action:      "uninstall",
		DryRun:      dryRun,
		Changed:     plistExists || loaded,
		ServiceName: DarwinServiceLabel,
		UnitPath:    plistPath,
		LogPath:     logPath,
		Installed:   false,
		Loaded:      false,
	}
	if dryRun || (!plistExists && !loaded) {
		return res, nil
	}
	if loaded {
		_, _, _ = m.runCmd(ctx, "launchctl", "bootout", target)
	}
	if plistExists {
		if err := os.Remove(plistPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return res, err
		}
	}
	return res, nil
}

func (m *ServiceManager) startDarwin(ctx context.Context) (ServiceResult, error) {
	plistPath, logPath, err := m.darwinPaths()
	if err != nil {
		return ServiceResult{}, err
	}
	if !pathExistsLstat(plistPath) {
		return ServiceResult{}, fmt.Errorf("launch agent %s is not installed (%s); run \"h8c service install\" first", DarwinServiceLabel, plistPath)
	}
	domain, target := m.darwinTarget()
	if _, _, err := m.runCmd(ctx, "launchctl", "print", target); err != nil {
		if _, stderr, bsErr := m.runCmd(ctx, "launchctl", "bootstrap", domain, plistPath); bsErr != nil {
			return ServiceResult{}, formatCmdError("bootstrapping "+DarwinServiceLabel, stderr, bsErr)
		}
	}
	if _, stderr, err := m.runCmd(ctx, "launchctl", "kickstart", "-k", target); err != nil {
		return ServiceResult{}, formatCmdError("starting "+DarwinServiceLabel, stderr, err)
	}
	exe := ""
	if raw, err := os.ReadFile(plistPath); err == nil {
		exe = ParseDarwinPlistProgram(raw)
	}
	return ServiceResult{
		Action:         "start",
		Changed:        true,
		ServiceName:    DarwinServiceLabel,
		UnitPath:       plistPath,
		LogPath:        logPath,
		Executable:     exe,
		UnitExecutable: exe,
		Installed:      true,
		Loaded:         true,
	}, nil
}

func (m *ServiceManager) stopDarwin(ctx context.Context) (ServiceResult, error) {
	plistPath, logPath, err := m.darwinPaths()
	if err != nil {
		return ServiceResult{}, err
	}
	_, target := m.darwinTarget()
	installed := pathExistsLstat(plistPath)
	_, _, printErr := m.runCmd(ctx, "launchctl", "print", target)
	loaded := printErr == nil
	res := ServiceResult{
		Action:      "stop",
		Changed:     loaded,
		ServiceName: DarwinServiceLabel,
		UnitPath:    plistPath,
		LogPath:     logPath,
		Installed:   installed,
		Loaded:      false,
	}
	if loaded {
		if _, stderr, err := m.runCmd(ctx, "launchctl", "bootout", target); err != nil {
			return res, formatCmdError("stopping "+DarwinServiceLabel, stderr, err)
		}
	}
	return res, nil
}

func (m *ServiceManager) statusDarwin(ctx context.Context) (ServiceResult, error) {
	plistPath, logPath, err := m.darwinPaths()
	if err != nil {
		return ServiceResult{}, err
	}
	_, target := m.darwinTarget()
	installed := pathExistsLstat(plistPath)
	stdout, _, printErr := m.runCmd(ctx, "launchctl", "print", target)
	loaded := printErr == nil
	loadedExe := ""
	if loaded {
		loadedExe = ParseLaunchctlPrint(stdout)
	}
	unitExe := ""
	if installed {
		if raw, err := os.ReadFile(plistPath); err == nil {
			unitExe = ParseDarwinPlistProgram(raw)
		}
	}
	exe := loadedExe
	if exe == "" {
		exe = unitExe
	}
	running, _ := m.isNodeRunning(ctx)
	return ServiceResult{
		Action:           "status",
		ServiceName:      DarwinServiceLabel,
		UnitPath:         plistPath,
		LogPath:          logPath,
		Executable:       exe,
		UnitExecutable:   unitExe,
		LoadedExecutable: loadedExe,
		Installed:        installed,
		Loaded:           loaded,
		Running:          running,
	}, nil
}
