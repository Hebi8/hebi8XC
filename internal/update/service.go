package update

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/Hebi8/hebi8XC/internal/setup"
)

// maybeRestartService restarts the OS-managed h8c service after a binary swap.
// It NEVER spawns `h8c up` directly so interactive environment variables, cwd,
// TTY/session and cgroups are never inherited by a background daemon.
func (u *Updater) maybeRestartService(ctx context.Context, execPath, oldExecPath, targetVersion string, noRestart bool, res *Result) error {
	running, checkErr := setup.ProbeNodeRunning(ctx, u.ControlSocket, u.DataDir, u.CheckRunning)
	if checkErr != nil {
		res.Warnings = append(res.Warnings, fmt.Sprintf("could not check whether a local node is running: %v", checkErr))
	}

	if noRestart {
		res.ServiceAction = "skipped"
		if running {
			res.Notes = append(res.Notes, "a local node is running and keeps its previous build until restarted (--no-restart)")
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
	stdout, _, err := u.runCmd(ctx, "systemctl", "--user", "show", "--property=ActiveState,ExecStart", setup.LinuxServiceName)
	if err == nil {
		activeState, serviceExec := setup.ParseSystemdShow(stdout)
		if activeState == "active" {
			if serviceExec != "" && !u.pathsEqual(serviceExec, execPath) {
				res.ServiceAction = "skipped"
				res.ServiceName = setup.LinuxServiceName
				res.Warnings = append(res.Warnings,
					fmt.Sprintf("%s runs %s, not %s; skipping restart", setup.LinuxServiceName, serviceExec, execPath))
				return true, nil
			}
			_, stderr, restartErr := u.runCmd(ctx, "systemctl", "--user", "restart", setup.LinuxServiceName)
			if restartErr != nil {
				return true, formatCmdError("restarting "+setup.LinuxServiceName, stderr, restartErr)
			}
			res.ServiceAction = "restarted"
			res.ServiceName = setup.LinuxServiceName
			return true, nil
		}
	}

	// Read-only check for a system-level h8c.service; never invoke sudo.
	sysOut, _, sysErr := u.runCmd(ctx, "systemctl", "show", "--property=ActiveState,ExecStart", setup.LinuxServiceName)
	if sysErr == nil {
		sysState, sysExec := setup.ParseSystemdShow(sysOut)
		if sysState == "active" {
			if sysExec != "" && !u.pathsEqual(sysExec, execPath) {
				res.ServiceAction = "skipped"
				res.ServiceName = setup.LinuxServiceName
				res.Warnings = append(res.Warnings,
					fmt.Sprintf("system service %s runs %s, not %s; skipping restart", setup.LinuxServiceName, sysExec, execPath))
				return true, nil
			}
			res.ServiceAction = "manual"
			res.ServiceName = setup.LinuxServiceName
			res.Notes = append(res.Notes, fmt.Sprintf("system service %s is active; run: sudo systemctl restart %s", setup.LinuxServiceName, setup.LinuxServiceName))
			return true, nil
		}
	}
	return false, nil
}

func (u *Updater) restartDarwinService(ctx context.Context, execPath string, res *Result) (bool, error) {
	target := fmt.Sprintf("gui/%d/%s", u.uid(), setup.DarwinServiceLabel)
	stdout, _, err := u.runCmd(ctx, "launchctl", "print", target)
	if err != nil {
		return false, nil
	}
	program := setup.ParseLaunchctlPrint(stdout)
	if program != "" && !u.pathsEqual(program, execPath) {
		res.ServiceAction = "skipped"
		res.ServiceName = setup.DarwinServiceLabel
		res.Warnings = append(res.Warnings,
			fmt.Sprintf("launch agent %s runs %s, not %s; skipping restart", setup.DarwinServiceLabel, program, execPath))
		return true, nil
	}
	_, stderr, restartErr := u.runCmd(ctx, "launchctl", "kickstart", "-k", target)
	if restartErr != nil {
		return true, formatCmdError("restarting "+setup.DarwinServiceLabel, stderr, restartErr)
	}
	res.ServiceAction = "restarted"
	res.ServiceName = setup.DarwinServiceLabel
	return true, nil
}

func (u *Updater) restartWindowsService(ctx context.Context, execPath, oldExecPath string, res *Result) (bool, error) {
	inspectScript := setup.BuildWindowsInspectTaskScript(setup.WindowsTaskName)
	stdout, _, err := u.runCmd(ctx, "powershell.exe", "-NoProfile", "-NonInteractive", "-Command", inspectScript)
	if err != nil {
		return false, nil
	}

	state, actions := setup.ParseWindowsTaskInfo(stdout)
	// Only restart the Scheduled Task when the task itself is Running. If it is
	// Ready while a local node answers on the control socket, the user is
	// running h8c up manually and should receive a manual restart reminder.
	if !strings.EqualFold(state, "Running") {
		return false, nil
	}

	mentionsExec, otherPath := setup.InspectWindowsActions(actions, execPath, u.lookupEnv)
	if !mentionsExec && otherPath != "" {
		res.ServiceAction = "skipped"
		res.ServiceName = setup.WindowsTaskName
		res.Warnings = append(res.Warnings,
			fmt.Sprintf("scheduled task %q runs %s, not %s; skipping restart", setup.WindowsTaskName, otherPath, execPath))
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
	restartScript := buildWindowsRestartScript(setup.WindowsTaskName, execPath, oldExecPath, u.pid())
	_, stderr, restartErr := u.runCmd(ctx, "powershell.exe", "-NoProfile", "-NonInteractive", "-Command", restartScript)
	if restartErr != nil {
		return true, formatCmdError(fmt.Sprintf("restarting scheduled task %q", setup.WindowsTaskName), stderr, restartErr)
	}
	res.ServiceAction = "restarted"
	res.ServiceName = setup.WindowsTaskName
	return true, nil
}

func buildWindowsRestartScript(taskName, execPath, oldExecPath string, selfPID int) string {
	return fmt.Sprintf(
		"$ErrorActionPreference = 'Stop'; "+
			"$taskName = %s; "+
			"$exe = %s; "+
			"$old = %s; "+
			"$filter = \"Name = 'h8c.exe' AND ProcessId <> %d\"; "+
			"$matchUp = '^(?:\"[^\"]*\"|\\S+)(?:\\s+--?data-dir(?:=|\\s+)(?:\"[^\"]*\"|\\S+))*\\s+up(?:\\s|$)'; "+
			"function Get-H8cUp { @(Get-CimInstance Win32_Process -Filter $filter | Where-Object { ($_.CommandLine -match $matchUp) -and (($_.ExecutablePath -ieq $exe) -or ($_.ExecutablePath -ieq $old)) }) }; "+
			"Stop-ScheduledTask -TaskName $taskName; "+
			"$procs = Get-H8cUp; "+
			"if ($procs.Count -gt 0) { $procs | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue } }; "+
			"$deadline = (Get-Date).AddSeconds(5); "+
			"while ((Get-Date) -lt $deadline) { if ((Get-H8cUp).Count -eq 0 -and (Get-ScheduledTask -TaskName $taskName).State -ne 'Running') { break }; Start-Sleep -Milliseconds 200 }; "+
			"if ((Get-H8cUp).Count -gt 0 -or (Get-ScheduledTask -TaskName $taskName).State -eq 'Running') { throw 'timed out waiting for previous h8c node to stop' }; "+
			"Start-ScheduledTask -TaskName $taskName",
		setup.PSSingleQuote(taskName), setup.PSSingleQuote(execPath), setup.PSSingleQuote(oldExecPath), selfPID,
	)
}

func (u *Updater) pathsEqual(a, b string) bool {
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

const windowsTaskName = setup.WindowsTaskName

func psSingleQuote(s string) string { return setup.PSSingleQuote(s) }
