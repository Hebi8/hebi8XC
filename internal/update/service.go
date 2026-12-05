package update

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/Hebi8/hebi8XC/internal/control"
)

const (
	linuxServiceName   = "h8c.service"
	darwinServiceLabel = "io.github.hebi8.h8c"
	windowsTaskName    = "hebi8XC node"
)

// ParseSystemdShow parses the output of
// `systemctl --user show --property=ActiveState,ExecStart h8c.service`.
func ParseSystemdShow(stdout string) (activeState, execPath string) {
	for _, raw := range strings.Split(stdout, "\n") {
		line := strings.TrimSpace(raw)
		if val, ok := strings.CutPrefix(line, "ActiveState="); ok {
			activeState = strings.TrimSpace(val)
		} else if val, ok := strings.CutPrefix(line, "ExecStart="); ok && execPath == "" {
			execPath = parseSystemdExecStart(strings.TrimSpace(val))
		}
	}
	return activeState, execPath
}

func parseSystemdExecStart(val string) string {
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
	// Fallback for plain ExecStart values (e.g. "/path/to/h8c up" or
	// "\"/path with spaces/h8c\" up").
	if strings.HasPrefix(val, `"`) {
		if end := strings.Index(val[1:], `"`); end >= 0 {
			return strings.TrimLeft(val[1:1+end], "-@+!:")
		}
	}
	fields := strings.Fields(val)
	if len(fields) == 0 {
		return ""
	}
	return strings.TrimLeft(fields[0], "-@+!:")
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

// ParseWindowsTaskInfo parses output lines emitted by the PowerShell task
// inspection command (`State=...` and `Action=...`).
func ParseWindowsTaskInfo(stdout string) (state string, actions []string) {
	for _, raw := range strings.Split(stdout, "\n") {
		line := strings.TrimSpace(raw)
		if val, ok := strings.CutPrefix(line, "State="); ok {
			state = strings.TrimSpace(val)
		} else if val, ok := strings.CutPrefix(line, "Action="); ok {
			if v := strings.TrimSpace(val); v != "" {
				actions = append(actions, v)
			}
		}
	}
	return state, actions
}

func (u *Updater) isNodeRunning(ctx context.Context) (bool, error) {
	if u.CheckRunning != nil {
		return u.CheckRunning(ctx)
	}
	sock := u.ControlSocket
	if sock == "" && u.DataDir != "" {
		sock = filepath.Join(u.DataDir, "control.sock")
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

// maybeRestartService restarts the OS-managed h8c service after a binary swap.
// It NEVER spawns `h8c up` directly so interactive environment variables, cwd,
// TTY/session and cgroups are never inherited by a background daemon.
func (u *Updater) maybeRestartService(ctx context.Context, execPath, oldExecPath, targetVersion string, noRestart bool, res *Result) error {
	running, checkErr := u.isNodeRunning(ctx)
	if checkErr != nil {
		res.Warnings = append(res.Warnings, fmt.Sprintf("could not check whether a local node is running: %v", checkErr))
	}

	if noRestart {
		res.ServiceAction = "skipped"
		if running {
			res.Notes = append(res.Notes, fmt.Sprintf("a local node is running and keeps its previous build until restarted (--no-restart)"))
		}
		return nil
	}

	var handled bool
	var err error
	switch u.goos() {
	case "linux":
		handled, err = u.restartLinuxService(ctx, execPath, res)
	case "darwin":
		handled, err = u.restartDarwinService(ctx, execPath, res)
	case "windows":
		handled, err = u.restartWindowsService(ctx, execPath, oldExecPath, res)
	}
	if err != nil {
		return err
	}
	if handled {
		return nil
	}

	if running {
		res.ServiceAction = "manual"
		res.Notes = append(res.Notes, fmt.Sprintf("a local node is running; restart it to use %s", targetVersion))
	} else {
		res.ServiceAction = "none"
	}
	return nil
}

func (u *Updater) restartLinuxService(ctx context.Context, execPath string, res *Result) (bool, error) {
	stdout, _, err := u.runCmd(ctx, "systemctl", "--user", "show", "--property=ActiveState,ExecStart", linuxServiceName)
	if err == nil {
		activeState, serviceExec := ParseSystemdShow(stdout)
		if activeState == "active" {
			if serviceExec != "" && !u.pathsEqual(serviceExec, execPath) {
				res.ServiceAction = "skipped"
				res.ServiceName = linuxServiceName
				res.Warnings = append(res.Warnings,
					fmt.Sprintf("%s runs %s, not %s; skipping restart", linuxServiceName, serviceExec, execPath))
				return true, nil
			}
			_, stderr, restartErr := u.runCmd(ctx, "systemctl", "--user", "restart", linuxServiceName)
			if restartErr != nil {
				return true, formatCmdError("restarting "+linuxServiceName, stderr, restartErr)
			}
			res.ServiceAction = "restarted"
			res.ServiceName = linuxServiceName
			return true, nil
		}
	}

	// Read-only check for a system-level h8c.service; never invoke sudo.
	sysOut, _, sysErr := u.runCmd(ctx, "systemctl", "show", "--property=ActiveState,ExecStart", linuxServiceName)
	if sysErr == nil {
		sysState, sysExec := ParseSystemdShow(sysOut)
		if sysState == "active" {
			if sysExec != "" && !u.pathsEqual(sysExec, execPath) {
				res.ServiceAction = "skipped"
				res.ServiceName = linuxServiceName
				res.Warnings = append(res.Warnings,
					fmt.Sprintf("system service %s runs %s, not %s; skipping restart", linuxServiceName, sysExec, execPath))
				return true, nil
			}
			res.ServiceAction = "manual"
			res.ServiceName = linuxServiceName
			res.Notes = append(res.Notes, fmt.Sprintf("system service %s is active; run: sudo systemctl restart %s", linuxServiceName, linuxServiceName))
			return true, nil
		}
	}
	return false, nil
}

func (u *Updater) restartDarwinService(ctx context.Context, execPath string, res *Result) (bool, error) {
	target := fmt.Sprintf("gui/%d/%s", u.uid(), darwinServiceLabel)
	stdout, _, err := u.runCmd(ctx, "launchctl", "print", target)
	if err != nil {
		return false, nil
	}
	program := ParseLaunchctlPrint(stdout)
	if program != "" && !u.pathsEqual(program, execPath) {
		res.ServiceAction = "skipped"
		res.ServiceName = darwinServiceLabel
		res.Warnings = append(res.Warnings,
			fmt.Sprintf("launch agent %s runs %s, not %s; skipping restart", darwinServiceLabel, program, execPath))
		return true, nil
	}
	_, stderr, restartErr := u.runCmd(ctx, "launchctl", "kickstart", "-k", target)
	if restartErr != nil {
		return true, formatCmdError("restarting "+darwinServiceLabel, stderr, restartErr)
	}
	res.ServiceAction = "restarted"
	res.ServiceName = darwinServiceLabel
	return true, nil
}

func (u *Updater) restartWindowsService(ctx context.Context, execPath, oldExecPath string, res *Result) (bool, error) {
	inspectScript := fmt.Sprintf(
		"$t = Get-ScheduledTask -TaskName '%s' -ErrorAction Stop; "+
			"Write-Output ('State=' + $t.State); "+
			"foreach ($a in $t.Actions) { Write-Output ('Action=' + $a.Execute + ' ' + $a.Arguments) }",
		windowsTaskName,
	)
	stdout, _, err := u.runCmd(ctx, "powershell.exe", "-NoProfile", "-NonInteractive", "-Command", inspectScript)
	if err != nil {
		return false, nil
	}

	state, actions := ParseWindowsTaskInfo(stdout)
	// Only restart the Scheduled Task when the task itself is Running. If it is
	// Ready while a local node answers on the control socket, the user is
	// running h8c up manually and should receive a manual restart reminder.
	if !strings.EqualFold(state, "Running") {
		return false, nil
	}

	mentionsExec, otherPath := inspectWindowsActionsWithEnv(actions, execPath, u.lookupEnv)
	if !mentionsExec && otherPath != "" {
		res.ServiceAction = "skipped"
		res.ServiceName = windowsTaskName
		res.Warnings = append(res.Warnings,
			fmt.Sprintf("scheduled task %q runs %s, not %s; skipping restart", windowsTaskName, otherPath, execPath))
		return true, nil
	}
	if len(actions) > 0 && !mentionsExec {
		return false, nil
	}

	// Stop the task, stop only matching `h8c.exe up` daemon processes
	// (excluding our own PID and never killing `h8c mcp` or CLI subcommands),
	// wait for shutdown so MultipleInstances=IgnoreNew cannot drop the start,
	// then start the task again.
	if oldExecPath == "" {
		oldExecPath = execPath + ".old"
	}
	restartScript := buildWindowsRestartScript(windowsTaskName, execPath, oldExecPath, u.pid())
	_, stderr, restartErr := u.runCmd(ctx, "powershell.exe", "-NoProfile", "-NonInteractive", "-Command", restartScript)
	if restartErr != nil {
		return true, formatCmdError(fmt.Sprintf("restarting scheduled task %q", windowsTaskName), stderr, restartErr)
	}
	res.ServiceAction = "restarted"
	res.ServiceName = windowsTaskName
	return true, nil
}

var psSingleQuoteReplacer = strings.NewReplacer(
	"'", "''",
	"\u2018", "\u2018\u2018",
	"\u2019", "\u2019\u2019",
	"\u201a", "\u201a\u201a",
	"\u201b", "\u201b\u201b",
)

func psSingleQuote(s string) string {
	return "'" + psSingleQuoteReplacer.Replace(s) + "'"
}

func buildWindowsRestartScript(taskName, execPath, oldExecPath string, selfPID int) string {
	return fmt.Sprintf(
		"$ErrorActionPreference = 'Stop'; "+
			"$taskName = %s; "+
			"$exe = %s; "+
			"$old = %s; "+
			"$filter = \"Name = 'h8c.exe' AND ProcessId <> %d\"; "+
			"$matchUp = '^(?:\"[^\"]*\"|\\S+)(?:\\s+--?data-dir(?:=|\\s+)(?:\"[^\"]*\"|\\S+))*\\s+up(?:\\s|$)'; "+
			"function Get-H8cUp { @(Get-CimInstance Win32_Process -Filter $filter | Where-Object { ($_.CommandLine -match $matchUp) -and (-not $_.ExecutablePath -or $_.ExecutablePath -ieq $exe -or $_.ExecutablePath -ieq $old) }) }; "+
			"Stop-ScheduledTask -TaskName $taskName; "+
			"$procs = Get-H8cUp; "+
			"if ($procs.Count -gt 0) { $procs | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue } }; "+
			"$deadline = (Get-Date).AddSeconds(5); "+
			"while ((Get-Date) -lt $deadline) { if ((Get-H8cUp).Count -eq 0 -and (Get-ScheduledTask -TaskName $taskName).State -ne 'Running') { break }; Start-Sleep -Milliseconds 200 }; "+
			"if ((Get-H8cUp).Count -gt 0 -or (Get-ScheduledTask -TaskName $taskName).State -eq 'Running') { throw 'timed out waiting for previous h8c node to stop' }; "+
			"Start-ScheduledTask -TaskName $taskName",
		psSingleQuote(taskName), psSingleQuote(execPath), psSingleQuote(oldExecPath), selfPID,
	)
}

func inspectWindowsActions(actions []string, execPath string) (mentionsExec bool, otherPath string) {
	return inspectWindowsActionsWithEnv(actions, execPath, nil)
}

func inspectWindowsActionsWithEnv(actions []string, execPath string, lookup func(string) (string, bool)) (mentionsExec bool, otherPath string) {
	normExec := normalizeWindowsPath(execPath)
	for _, raw := range actions {
		a := expandWindowsEnv(raw, lookup)
		if windowsActionMentionsPath(a, normExec) {
			return true, ""
		}
		if otherPath == "" {
			if p := findConcreteWindowsH8cPath(a); p != "" && normalizeWindowsPath(p) != normExec {
				otherPath = p
			}
		}
	}
	return false, otherPath
}

var knownWindowsEnvVars = map[string]bool{
	"USERPROFILE":       true,
	"LOCALAPPDATA":      true,
	"APPDATA":           true,
	"PROGRAMFILES":      true,
	"PROGRAMFILES(X86)": true,
	"PROGRAMDATA":       true,
	"SYSTEMDRIVE":       true,
	"SYSTEMROOT":        true,
	"WINDIR":            true,
	"HOMEDRIVE":         true,
	"HOMEPATH":          true,
}

func expandWindowsEnv(s string, lookup func(string) (string, bool)) string {
	if lookup == nil || !strings.Contains(s, "%") {
		return s
	}
	var out strings.Builder
	out.Grow(len(s))
	for i := 0; i < len(s); {
		if s[i] != '%' {
			out.WriteByte(s[i])
			i++
			continue
		}
		end := strings.IndexByte(s[i+1:], '%')
		if end <= 0 {
			out.WriteByte(s[i])
			i++
			continue
		}
		name := s[i+1 : i+1+end]
		upper := strings.ToUpper(name)
		if knownWindowsEnvVars[upper] {
			val, ok := lookup(name)
			if (!ok || val == "") && upper != name {
				val, ok = lookup(upper)
			}
			if ok && val != "" {
				nextIdx := i + 1 + end + 1
				if nextIdx < len(s) && (s[nextIdx] == '\\' || s[nextIdx] == '/') {
					val = strings.TrimRight(val, `\/`)
				}
				out.WriteString(val)
				i = nextIdx
				continue
			}
		}
		out.WriteString(s[i : i+1+end+1])
		i += end + 2
	}
	return out.String()
}

func normalizeWindowsPath(p string) string {
	p = strings.TrimSpace(p)
	p = strings.ReplaceAll(p, "/", `\`)
	for strings.Contains(p, `\\`) && !strings.HasPrefix(p, `\\`) {
		p = strings.ReplaceAll(p, `\\`, `\`)
	}
	return strings.ToLower(p)
}

func windowsActionMentionsPath(action, normExec string) bool {
	if normExec == "" {
		return false
	}
	normAction := strings.ToLower(strings.ReplaceAll(action, "/", `\`))
	start := 0
	for {
		idx := strings.Index(normAction[start:], normExec)
		if idx < 0 {
			return false
		}
		pos := start + idx
		end := pos + len(normExec)
		leftOK := pos == 0 || isWindowsPathBoundary(normAction[pos-1])
		rightOK := end == len(normAction) || isWindowsPathBoundary(normAction[end])
		if leftOK && rightOK {
			return true
		}
		start = pos + 1
	}
}

func isWindowsPathBoundary(b byte) bool {
	switch b {
	case ' ', '\t', '"', '\'', ';', '&', '|':
		return true
	default:
		return false
	}
}

// findConcreteWindowsH8cPath looks for an explicit absolute Windows path to
// h8c.exe inside a scheduled task action string (ignoring unexpanded env vars).
func findConcreteWindowsH8cPath(action string) string {
	norm := strings.ReplaceAll(action, "/", `\`)
	lower := strings.ToLower(norm)
	suffix := `\h8c.exe`
	search := 0
	for {
		idx := strings.Index(lower[search:], suffix)
		if idx < 0 {
			return ""
		}
		end := search + idx + len(suffix)
		if end < len(norm) && !isWindowsPathBoundary(norm[end]) {
			search = end
			continue
		}
		// Walk backward to find the start of this quoted or space-separated path.
		start := search + idx
		if q := strings.LastIndexAny(norm[:start], `"'`); q >= 0 {
			cand := strings.TrimSpace(norm[q+1 : end])
			if isConcreteWindowsAbsPath(cand) {
				return cand
			}
		}
		for start > 0 && !isWindowsPathBoundary(norm[start-1]) {
			start--
		}
		cand := norm[start:end]
		if isConcreteWindowsAbsPath(cand) {
			return cand
		}
		search = end
	}
}

func isConcreteWindowsAbsPath(p string) bool {
	if strings.Contains(p, "%") {
		return false
	}
	if len(p) >= 3 && ((p[0] >= 'a' && p[0] <= 'z') || (p[0] >= 'A' && p[0] <= 'Z')) && p[1] == ':' && p[2] == '\\' {
		return true
	}
	return strings.HasPrefix(p, `\\`)
}

func (u *Updater) pathsEqual(a, b string) bool {
	if u.goos() == "windows" {
		return normalizeWindowsPath(a) == normalizeWindowsPath(b)
	}
	return u.resolvePath(a) == u.resolvePath(b)
}

func (u *Updater) resolvePath(p string) string {
	if p == "" {
		return ""
	}
	if resolved, err := u.evalSymlinks(p); err == nil {
		return filepath.Clean(resolved)
	}
	return filepath.Clean(p)
}
