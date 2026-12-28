package setup

import (
	"context"
	"fmt"
	"strings"
)

func (m *ServiceManager) windowsLogPath() (string, error) {
	if m.ExplicitDataDir && strings.TrimSpace(m.DataDir) != "" {
		abs, err := absForOS("windows", m.DataDir)
		if err != nil {
			return "", err
		}
		return joinForOS("windows", abs, "h8c.log"), nil
	}
	if appData, ok := m.lookupEnv("APPDATA"); ok && strings.TrimSpace(appData) != "" {
		return joinForOS("windows", appData, "hebi8xc", "h8c.log"), nil
	}
	if strings.TrimSpace(m.DataDir) != "" {
		abs, err := absForOS("windows", m.DataDir)
		if err != nil {
			return "", err
		}
		return joinForOS("windows", abs, "h8c.log"), nil
	}
	home, err := m.homeDir()
	if err != nil {
		return "", fmt.Errorf("locating home directory: %w", err)
	}
	return joinForOS("windows", home, "AppData", "Roaming", "hebi8xc", "h8c.log"), nil
}

// BuildWindowsConhostArg formats the conhost.exe argument line used by the
// Windows Scheduled Task, preparing the log parent directory inside the
// task's own cmd.exe launch string so `--no-start` stays side-effect free at
// registration time while delayed `-AtLogOn` or `Start-ScheduledTask` starts
// always find the redirection directory ready.
func BuildWindowsConhostArg(binPath string, serviceArgs []string, logPath string) string {
	parts := make([]string, 0, 1+len(serviceArgs))
	parts = append(parts, `"`+binPath+`"`)
	for i := 0; i < len(serviceArgs); i++ {
		tok := serviceArgs[i]
		prevIsPathFlag := i > 0 && (serviceArgs[i-1] == "--data-dir" || serviceArgs[i-1] == "--wake-cli")
		if prevIsPathFlag || strings.ContainsAny(tok, " \t&|<>^") {
			parts = append(parts, `"`+tok+`"`)
		} else {
			parts = append(parts, tok)
		}
	}
	h8cCmd := fmt.Sprintf(`%s >> "%s" 2>&1`, strings.Join(parts, " "), logPath)
	logDir := dirForOS("windows", logPath)
	if logDir != "" && logDir != "." {
		inner := fmt.Sprintf(`(if not exist "%s" mkdir "%s") & %s`, logDir, logDir, h8cCmd)
		return fmt.Sprintf(`--headless cmd.exe /d /s /c "%s"`, inner)
	}
	return fmt.Sprintf(`--headless cmd.exe /d /s /c "%s"`, h8cCmd)
}

var psSingleQuoteReplacer = strings.NewReplacer(
	"'", "''",
	"\u2018", "\u2018\u2018",
	"\u2019", "\u2019\u2019",
	"\u201a", "\u201a\u201a",
	"\u201b", "\u201b\u201b",
)

// PSSingleQuote quotes a string as a PowerShell single-quoted literal,
// doubling ASCII and Unicode single-quote characters that PowerShell treats
// as closing delimiters.
func PSSingleQuote(s string) string {
	return "'" + psSingleQuoteReplacer.Replace(s) + "'"
}

// BuildWindowsInspectTaskScript returns the PowerShell script that emits
// State=... and Action=... lines for the named Scheduled Task.
func BuildWindowsInspectTaskScript(taskName string) string {
	return fmt.Sprintf(
		"$t = Get-ScheduledTask -TaskName %s -ErrorAction Stop; "+
			"Write-Output ('State=' + $t.State); "+
			"foreach ($a in $t.Actions) { Write-Output ('Action=' + $a.Execute + ' ' + $a.Arguments) }",
		PSSingleQuote(taskName),
	)
}

// ParseWindowsTaskInfo parses output lines emitted by BuildWindowsInspectTaskScript
// (`State=...` and `Action=...`).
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

// buildWindowsRegisterScript registers the Scheduled Task without creating the
// log/data directory (so `--no-start` has zero data-directory side effects).
func buildWindowsRegisterScript(taskName, conhostArg string) string {
	return fmt.Sprintf(
		"$ErrorActionPreference = 'Stop'; "+
			"$action = New-ScheduledTaskAction -Execute 'conhost.exe' -Argument %s; "+
			"$user = if ($env:USERDOMAIN) { \"$env:USERDOMAIN\\$env:USERNAME\" } else { $env:USERNAME }; "+
			"$trigger = New-ScheduledTaskTrigger -AtLogOn -User $user; "+
			"$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries "+
			"-ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) "+
			"-MultipleInstances IgnoreNew; "+
			"Register-ScheduledTask -TaskName %s -Action $action -Trigger $trigger -Settings $settings -Force | Out-Null",
		PSSingleQuote(conhostArg), PSSingleQuote(taskName),
	)
}

// buildWindowsStopMatchingScript stops the Scheduled Task and, ONLY when
// execPath is concrete, stops matching `h8c.exe up` processes for that exact
// executable (excluding selfPID). When execPath is empty it never kills
// arbitrary h8c.exe processes.
func buildWindowsStopMatchingScript(taskName, execPath string, selfPID int, startAfter, unregisterAfter bool) string {
	if execPath == "" {
		var parts []string
		parts = append(parts, "$ErrorActionPreference = 'Stop'")
		parts = append(parts, fmt.Sprintf("$taskName = %s", PSSingleQuote(taskName)))
		parts = append(parts, "Stop-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue")
		parts = append(parts, "$deadline = (Get-Date).AddSeconds(5)")
		parts = append(parts, "while ((Get-Date) -lt $deadline) { $t = Get-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue; if (-not $t -or $t.State -ne 'Running') { break }; Start-Sleep -Milliseconds 200 }")
		switch {
		case unregisterAfter:
			parts = append(parts, "Unregister-ScheduledTask -TaskName $taskName -Confirm:$false")
		case startAfter:
			parts = append(parts, "if ((Get-ScheduledTask -TaskName $taskName).State -eq 'Running') { throw 'timed out waiting for previous h8c node to stop' }")
			parts = append(parts, "Start-ScheduledTask -TaskName $taskName")
		}
		return strings.Join(parts, "; ")
	}

	var tail string
	switch {
	case unregisterAfter:
		tail = "Unregister-ScheduledTask -TaskName $taskName -Confirm:$false"
	case startAfter:
		tail = "if ((Get-H8cUp).Count -gt 0 -or (Get-ScheduledTask -TaskName $taskName).State -eq 'Running') { throw 'timed out waiting for previous h8c node to stop' }; " +
			"Start-ScheduledTask -TaskName $taskName"
	}
	script := fmt.Sprintf(
		"$ErrorActionPreference = 'Stop'; "+
			"$taskName = %s; "+
			"$exe = %s; "+
			"$filter = \"Name = 'h8c.exe' AND ProcessId <> %d\"; "+
			"$matchUp = '^(?:\"[^\"]*\"|\\S+)(?:\\s+--?data-dir(?:=|\\s+)(?:\"[^\"]*\"|\\S+))*\\s+up(?:\\s|$)'; "+
			"function Get-H8cUp { @(Get-CimInstance Win32_Process -Filter $filter | Where-Object { ($_.CommandLine -match $matchUp) -and ($_.ExecutablePath -ieq $exe) }) }; "+
			"Stop-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue; "+
			"$procs = Get-H8cUp; "+
			"if ($procs.Count -gt 0) { $procs | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue } }; "+
			"$deadline = (Get-Date).AddSeconds(5); "+
			"while ((Get-Date) -lt $deadline) { $t = Get-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue; if ((Get-H8cUp).Count -eq 0 -and (-not $t -or $t.State -ne 'Running')) { break }; Start-Sleep -Milliseconds 200 }",
		PSSingleQuote(taskName), PSSingleQuote(execPath), selfPID,
	)
	if tail != "" {
		script += "; " + tail
	}
	return script
}

func (m *ServiceManager) inspectWindowsTask(ctx context.Context) (exists bool, state string, actions []string) {
	inspectScript := BuildWindowsInspectTaskScript(WindowsTaskName)
	stdout, _, err := m.runCmd(ctx, "powershell.exe", "-NoProfile", "-NonInteractive", "-Command", inspectScript)
	if err != nil {
		return false, "", nil
	}
	state, actions = ParseWindowsTaskInfo(stdout)
	return true, state, actions
}

func (m *ServiceManager) installWindows(ctx context.Context, binPath string, serviceArgs []string, opts ServiceInstallOptions) (ServiceResult, error) {
	logPath, err := m.windowsLogPath()
	if err != nil {
		return ServiceResult{}, err
	}
	if err := validateServiceTokens("windows", []string{logPath}); err != nil {
		return ServiceResult{}, err
	}
	conhostArg := BuildWindowsConhostArg(binPath, serviceArgs, logPath)
	res := ServiceResult{
		Action:         "install",
		DryRun:         opts.DryRun,
		Changed:        true,
		ServiceName:    WindowsTaskName,
		LogPath:        logPath,
		Executable:     binPath,
		UnitExecutable: binPath,
		Args:           serviceArgs,
		Installed:      true,
	}
	if opts.DryRun {
		return res, nil
	}

	regScript := buildWindowsRegisterScript(WindowsTaskName, conhostArg)
	if _, stderr, err := m.runCmd(ctx, "powershell.exe", "-NoProfile", "-NonInteractive", "-Command", regScript); err != nil {
		return res, formatCmdError(fmt.Sprintf("registering scheduled task %q", WindowsTaskName), stderr, err)
	}
	if opts.NoStart {
		return res, nil
	}
	startScript := buildWindowsStopMatchingScript(WindowsTaskName, binPath, m.pid(), true, false)
	if _, stderr, err := m.runCmd(ctx, "powershell.exe", "-NoProfile", "-NonInteractive", "-Command", startScript); err != nil {
		return res, formatCmdError(fmt.Sprintf("starting scheduled task %q", WindowsTaskName), stderr, err)
	}
	res.Loaded = true
	res.LoadedExecutable = binPath
	res.State = "Running"
	return res, nil
}

func (m *ServiceManager) uninstallWindows(ctx context.Context, dryRun bool) (ServiceResult, error) {
	exists, _, actions := m.inspectWindowsTask(ctx)
	exe := extractWindowsActionExec(actions, m.lookupEnv)
	res := ServiceResult{
		Action:         "uninstall",
		DryRun:         dryRun,
		Changed:        exists,
		ServiceName:    WindowsTaskName,
		Executable:     exe,
		UnitExecutable: exe,
		Installed:      false,
		Loaded:         false,
	}
	if dryRun || !exists {
		return res, nil
	}
	unregScript := buildWindowsStopMatchingScript(WindowsTaskName, exe, m.pid(), false, true)
	if _, stderr, err := m.runCmd(ctx, "powershell.exe", "-NoProfile", "-NonInteractive", "-Command", unregScript); err != nil {
		return res, formatCmdError(fmt.Sprintf("unregistering scheduled task %q", WindowsTaskName), stderr, err)
	}
	return res, nil
}

func (m *ServiceManager) startWindows(ctx context.Context) (ServiceResult, error) {
	exists, _, actions := m.inspectWindowsTask(ctx)
	if !exists {
		return ServiceResult{}, fmt.Errorf("scheduled task %q is not installed; run \"h8c service install\" first", WindowsTaskName)
	}
	startScript := fmt.Sprintf("$ErrorActionPreference = 'Stop'; Start-ScheduledTask -TaskName %s", PSSingleQuote(WindowsTaskName))
	if _, stderr, err := m.runCmd(ctx, "powershell.exe", "-NoProfile", "-NonInteractive", "-Command", startScript); err != nil {
		return ServiceResult{}, formatCmdError(fmt.Sprintf("starting scheduled task %q", WindowsTaskName), stderr, err)
	}
	exe := extractWindowsActionExec(actions, m.lookupEnv)
	return ServiceResult{
		Action:         "start",
		Changed:        true,
		ServiceName:    WindowsTaskName,
		Executable:     exe,
		UnitExecutable: exe,
		Installed:      true,
		Loaded:         true,
		State:          "Running",
	}, nil
}

func (m *ServiceManager) stopWindows(ctx context.Context) (ServiceResult, error) {
	exists, state, actions := m.inspectWindowsTask(ctx)
	exe := extractWindowsActionExec(actions, m.lookupEnv)
	if !exists {
		return ServiceResult{
			Action:      "stop",
			Changed:     false,
			ServiceName: WindowsTaskName,
			Installed:   false,
			Loaded:      false,
		}, nil
	}
	stopScript := buildWindowsStopMatchingScript(WindowsTaskName, exe, m.pid(), false, false)
	if _, stderr, err := m.runCmd(ctx, "powershell.exe", "-NoProfile", "-NonInteractive", "-Command", stopScript); err != nil {
		return ServiceResult{}, formatCmdError(fmt.Sprintf("stopping scheduled task %q", WindowsTaskName), stderr, err)
	}
	return ServiceResult{
		Action:         "stop",
		Changed:        strings.EqualFold(state, "Running"),
		ServiceName:    WindowsTaskName,
		Executable:     exe,
		UnitExecutable: exe,
		Installed:      true,
		Loaded:         false,
		State:          "Ready",
	}, nil
}

func (m *ServiceManager) statusWindows(ctx context.Context) (ServiceResult, error) {
	exists, state, actions := m.inspectWindowsTask(ctx)
	exe := extractWindowsActionExec(actions, m.lookupEnv)
	loaded := exists && strings.EqualFold(state, "Running")
	loadedExe := ""
	if loaded {
		loadedExe = exe
	}
	running, _ := m.isNodeRunning(ctx)
	return ServiceResult{
		Action:           "status",
		ServiceName:      WindowsTaskName,
		Executable:       exe,
		UnitExecutable:   exe,
		LoadedExecutable: loadedExe,
		Installed:        exists,
		Loaded:           loaded,
		Running:          running,
		State:            state,
	}, nil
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

func extractWindowsActionExec(actions []string, lookup func(string) (string, bool)) string {
	for _, raw := range actions {
		expanded := expandWindowsEnv(raw, lookup)
		if p := findConcreteWindowsH8cPath(expanded); p != "" {
			return p
		}
	}
	return ""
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

// findConcreteWindowsH8cPath extracts a concrete absolute Windows path to
// h8c.exe from a Scheduled Task action string, properly handling double-quoted
// paths that contain spaces or apostrophes (e.g. "C:\Users\alice\Alice's Bin\h8c.exe").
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
		start := search + idx
		// 1. Double-quoted path (apostrophes inside "..." are literal path chars).
		if end == len(norm) || norm[end] == '"' {
			if dq := strings.LastIndexByte(norm[:start], '"'); dq >= 0 {
				cand := norm[dq+1 : end]
				if isConcreteWindowsAbsPath(cand) {
					return cand
				}
			}
		}
		// 2. Single-quoted path (only when closed by a matching single quote).
		if end < len(norm) && norm[end] == '\'' {
			if sq := strings.LastIndexByte(norm[:start], '\''); sq >= 0 {
				cand := norm[sq+1 : end]
				if isConcreteWindowsAbsPath(cand) {
					return cand
				}
			}
		}
		// 3. Unquoted path (apostrophes are legal in Windows filenames).
		for start > 0 && !isWindowsUnquotedBoundary(norm[start-1]) {
			start--
		}
		cand := norm[start:end]
		if isConcreteWindowsAbsPath(cand) {
			return cand
		}
		search = end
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

func isWindowsUnquotedBoundary(b byte) bool {
	switch b {
	case ' ', '\t', '"', ';', '&', '|':
		return true
	default:
		return false
	}
}

func isConcreteWindowsAbsPath(p string) bool {
	if strings.Contains(p, "%") {
		return false
	}
	if len(p) >= 3 && ((p[0] >= 'a' && p[0] <= 'z') || (p[0] >= 'A' && p[0] <= 'Z')) && p[1] == ':' && (p[2] == '\\' || p[2] == '/') {
		return true
	}
	return strings.HasPrefix(p, `\\`)
}

// normalizeWindowsPath normalizes slashes, collapses duplicate internal
// backslashes, trims surrounding whitespace, and lowercases a Windows path for
// case-insensitive comparison.
func normalizeWindowsPath(p string) string {
	p = strings.TrimSpace(p)
	p = strings.ReplaceAll(p, "/", `\`)
	for strings.Contains(p, `\\`) && !strings.HasPrefix(p, `\\`) {
		p = strings.ReplaceAll(p, `\\`, `\`)
	}
	return strings.ToLower(p)
}

// InspectWindowsActions checks whether any Scheduled Task action string
// references execPath (after expanding known Windows env vars via lookup) and
// otherwise returns the first concrete foreign h8c.exe path found.
func InspectWindowsActions(actions []string, execPath string, lookup func(string) (string, bool)) (mentionsExec bool, otherPath string) {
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
