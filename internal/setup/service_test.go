package setup

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
)

func TestServiceDarwinLifecycle(t *testing.T) {
	t.Parallel()
	home := t.TempDir()
	binDir := filepath.Join(home, "bin&tools")
	binPath := filepath.Join(binDir, "h8c")
	wakePath := filepath.Join(binDir, "wake-cli")
	writeTestFile(t, binPath, "#!/bin/sh\n", 0o755)
	writeTestFile(t, wakePath, "#!/bin/sh\n", 0o755)

	mgr, cmds := newTestServiceManager(t, "darwin", home, filepath.Join(home, "custom-data"), nil)
	mgr.ExplicitDataDir = true
	mgr.ExecPath = func() (string, error) { return binPath, nil }

	// Dry-run writes nothing and invokes no launchctl command.
	dryRes, err := mgr.Install(context.Background(), ServiceInstallOptions{
		Archive: true,
		Web:     "127.0.0.1:4893",
		Peers:   []string{"desk", "100.64.0.2:4899"},
		DryRun:  true,
	})
	if err != nil {
		t.Fatalf("darwin dry-run install: %v", err)
	}
	if !dryRes.DryRun || len(*cmds) != 0 {
		t.Fatalf("dry-run ran commands or wrong flag: res=%+v cmds=%v", dryRes, *cmds)
	}
	plistPath := filepath.Join(home, "Library", "LaunchAgents", DarwinServiceLabel+".plist")
	if _, err := os.Stat(plistPath); !os.IsNotExist(err) {
		t.Error("dry-run created plist")
	}

	// Real install: bootout (ignored error), bootstrap, kickstart -k.
	mgr.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
		*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
		if name == "launchctl" && len(args) > 0 && args[0] == "bootout" {
			return "", "Could not find service", errors.New("exit status 3")
		}
		return "", "", nil
	}
	res, err := mgr.Install(context.Background(), ServiceInstallOptions{
		Archive: true,
		Web:     "127.0.0.1:4893",
		Peers:   []string{"desk", "100.64.0.2:4899"},
	})
	if err != nil {
		t.Fatalf("darwin install: %v", err)
	}
	if !res.Installed || !res.Loaded || res.UnitPath != plistPath {
		t.Fatalf("unexpected darwin install result: %+v", res)
	}
	plistRaw, err := os.ReadFile(plistPath)
	if err != nil {
		t.Fatal(err)
	}
	plistStr := string(plistRaw)
	for _, want := range []string{
		"<key>Label</key><string>io.github.hebi8.h8c</string>",
		"<key>AssociatedBundleIdentifiers</key>\n  <array>\n    <string>com.hebi8.spine-client</string>\n  </array>",
		"<string>--data-dir</string>",
		"<string>up</string>",
		"<string>--wake-cli</string>",
		"bin&amp;tools/wake-cli",
		"<string>--archive</string>",
		"<string>--web</string>",
		"<string>127.0.0.1:4893</string>",
		"<string>desk:4892</string>",
		"<string>100.64.0.2:4899</string>",
		"<key>RunAtLoad</key><true/>",
		"<key>KeepAlive</key><dict><key>SuccessfulExit</key><false/></dict>",
		"<key>ThrottleInterval</key><integer>10</integer>",
		"/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
	} {
		if !strings.Contains(plistStr, want) {
			t.Errorf("plist missing %q:\n%s", want, plistStr)
		}
	}
	if gotProg := ParseDarwinPlistProgram(plistRaw); gotProg != binPath {
		t.Errorf("ParseDarwinPlistProgram = %q, want %q", gotProg, binPath)
	}
	if plutil, err := exec.LookPath("plutil"); err == nil {
		if out, err := exec.Command(plutil, "-lint", plistPath).CombinedOutput(); err != nil {
			t.Errorf("plutil -lint failed: %v: %s", err, strings.TrimSpace(string(out)))
		}
	}
	wantCmds := []recordedCmd{
		{name: "launchctl", args: []string{"bootout", "gui/501/io.github.hebi8.h8c"}},
		{name: "launchctl", args: []string{"bootstrap", "gui/501", plistPath}},
		{name: "launchctl", args: []string{"kickstart", "-k", "gui/501/io.github.hebi8.h8c"}},
	}
	if !reflect.DeepEqual(*cmds, wantCmds) {
		t.Errorf("cmds = %v, want %v", *cmds, wantCmds)
	}

	// Bootstrap fallback: if bootstrap errors (already bootstrapped), kickstart -k still succeeds.
	*cmds = nil
	mgr.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
		*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
		if name == "launchctl" && args[0] == "bootstrap" {
			return "", "Bootstrap failed: 5: Input/output error", errors.New("exit status 5")
		}
		return "", "", nil
	}
	if _, err := mgr.Install(context.Background(), ServiceInstallOptions{}); err != nil {
		t.Fatalf("bootstrap fallback failed: %v", err)
	}

	// Status when unloaded falls back to parsing plist ProgramArguments.
	*cmds = nil
	mgr.CheckRunning = func(context.Context) (bool, error) { return true, nil }
	mgr.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
		*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
		return "", "not loaded", errors.New("exit status 113")
	}
	st, err := mgr.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !st.Installed || st.Loaded || !st.Running || st.Executable != binPath {
		t.Errorf("status = %+v, want installed=true loaded=false running=true exe=%q", st, binPath)
	}

	// Stop preserves plist; uninstall boots out and removes plist.
	*cmds = nil
	mgr.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
		*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
		return "gui/501/io.github.hebi8.h8c = {\n\tprogram = " + binPath + "\n}\n", "", nil
	}
	if _, err := mgr.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(plistPath); err != nil {
		t.Error("stop removed plist")
	}
	uRes, err := mgr.Uninstall(context.Background(), false)
	if err != nil || !uRes.Changed || uRes.Installed {
		t.Fatalf("uninstall = (%+v, %v)", uRes, err)
	}
	if _, err := os.Stat(plistPath); !os.IsNotExist(err) {
		t.Error("uninstall left plist behind")
	}
	// Start fails when plist is not installed.
	if _, err := mgr.Start(context.Background()); err == nil || !strings.Contains(err.Error(), "not installed") {
		t.Errorf("start without plist err = %v", err)
	}
}

func TestServiceLinuxLifecycleAndQuoting(t *testing.T) {
	t.Parallel()
	home := t.TempDir()
	xdg := filepath.Join(home, "xdg-cfg")
	binPath := filepath.Join(home, `my 100% "bin"`, "h8c")
	wakePath := filepath.Join(home, "tools", "wake-cli")
	writeTestFile(t, binPath, "#!/bin/sh\n", 0o755)
	writeTestFile(t, wakePath, "#!/bin/sh\n", 0o755)

	mgr, cmds := newTestServiceManager(t, "linux", home, filepath.Join(home, "data"), map[string]string{
		"XDG_CONFIG_HOME": xdg,
	})
	mgr.ExecPath = func() (string, error) { return binPath, nil }
	mgr.LookPath = func(file string) (string, error) {
		if file == "wake-cli" {
			return wakePath, nil
		}
		return "", errors.New("not found")
	}

	res, err := mgr.Install(context.Background(), ServiceInstallOptions{
		Web:    "none",
		Listen: ":4892",
	})
	if err != nil {
		t.Fatalf("linux install: %v", err)
	}
	unitPath := filepath.Join(xdg, "systemd", "user", LinuxServiceName)
	if res.UnitPath != unitPath || !res.Installed || !res.Loaded {
		t.Fatalf("linux install res = %+v", res)
	}
	raw, err := os.ReadFile(unitPath)
	if err != nil {
		t.Fatal(err)
	}
	unitText := string(raw)
	// Verify % -> %% and \" escaping inside double quotes.
	if !strings.Contains(unitText, `ExecStart="`+strings.ReplaceAll(strings.ReplaceAll(binPath, "%", "%%"), `"`, `\"`)+`" up --wake-cli `+wakePath+` --web none --listen :4892`) {
		t.Errorf("unexpected systemd unit ExecStart:\n%s", unitText)
	}
	if got := parseSystemdUnitExecStart(raw); got != binPath {
		t.Errorf("parseSystemdUnitExecStart = %q, want %q", got, binPath)
	}
	wantCmds := []recordedCmd{
		{name: "systemctl", args: []string{"--user", "daemon-reload"}},
		{name: "systemctl", args: []string{"--user", "enable", "--now", LinuxServiceName}},
	}
	if !reflect.DeepEqual(*cmds, wantCmds) {
		t.Errorf("cmds = %v, want %v", *cmds, wantCmds)
	}

	// Re-installing over an existing unit with updated flags restarts the service.
	*cmds = nil
	if _, err := mgr.Install(context.Background(), ServiceInstallOptions{
		Archive: true,
		Web:     "none",
	}); err != nil {
		t.Fatalf("linux reinstall: %v", err)
	}
	wantReinstallCmds := []recordedCmd{
		{name: "systemctl", args: []string{"--user", "daemon-reload"}},
		{name: "systemctl", args: []string{"--user", "enable", "--now", LinuxServiceName}},
		{name: "systemctl", args: []string{"--user", "restart", LinuxServiceName}},
	}
	if !reflect.DeepEqual(*cmds, wantReinstallCmds) {
		t.Errorf("reinstall cmds = %v, want %v", *cmds, wantReinstallCmds)
	}

	// Status reports unit file, systemctl show properties, and running probe.
	*cmds = nil
	mgr.CheckRunning = func(context.Context) (bool, error) { return true, nil }
	mgr.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
		*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
		return "ActiveState=active\nUnitFileState=enabled\nExecStart={ path=" + binPath + " ; argv[]=" + binPath + " up }\n", "", nil
	}
	st, err := mgr.Status(context.Background())
	if err != nil || !st.Installed || !st.Loaded || !st.Running || st.Executable != binPath || st.UnitFileState != "enabled" {
		t.Fatalf("linux status = (%+v, %v)", st, err)
	}

	// Uninstall tolerates not-loaded error from disable --now during partial cleanup.
	*cmds = nil
	mgr.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
		*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
		if len(args) >= 2 && args[1] == "disable" {
			return "", "Unit h8c.service does not exist.", errors.New("exit status 1")
		}
		return "", "", nil
	}
	uRes, err := mgr.Uninstall(context.Background(), false)
	if err != nil || !uRes.Changed {
		t.Fatalf("linux uninstall = (%+v, %v)", uRes, err)
	}
	if _, err := os.Stat(unitPath); !os.IsNotExist(err) {
		t.Error("linux uninstall did not remove unit file")
	}
}

func TestServiceWindowsLifecycleAndValidation(t *testing.T) {
	t.Parallel()
	binPath := `C:\Users\alice\Alice's Bin\h8c.exe`
	wakePath := `C:\Users\alice\bin\wake-cli.exe`
	dataDir := `C:\Users\alice\custom data`

	mgr, cmds := newTestServiceManager(t, "windows", `C:\Users\alice`, dataDir, map[string]string{
		"APPDATA":     `C:\Users\alice\AppData\Roaming`,
		"USERPROFILE": `C:\Users\alice`,
	})
	mgr.ExplicitDataDir = true
	mgr.GetPID = func() int { return 8888 }

	// Reject invalid --web address at install time.
	if _, err := mgr.Install(context.Background(), ServiceInstallOptions{
		Bin: binPath,
		Web: "192.168.1.20:4893",
	}); err == nil {
		t.Fatal("expected non-loopback --web to be rejected")
	}
	if _, err := mgr.Install(context.Background(), ServiceInstallOptions{
		Bin: binPath,
		Web: "127.0.0.2:4893",
	}); err == nil {
		t.Fatal("expected 127.0.0.2 --web to be rejected")
	}

	res, err := mgr.Install(context.Background(), ServiceInstallOptions{
		Bin:     binPath,
		WakeCLI: wakePath,
		Archive: true,
	})
	if err != nil {
		t.Fatalf("windows install: %v", err)
	}
	if !res.Installed || !res.Loaded || res.ServiceName != WindowsTaskName {
		t.Fatalf("windows install res = %+v", res)
	}
	if len(*cmds) != 2 || (*cmds)[0].name != "powershell.exe" || (*cmds)[1].name != "powershell.exe" {
		t.Fatalf("expected 2 powershell calls, got %v", *cmds)
	}
	regCmd := (*cmds)[0].args[len((*cmds)[0].args)-1]
	for _, want := range []string{
		"Register-ScheduledTask -TaskName 'hebi8XC node'",
		"-Execute 'conhost.exe'",
		`--headless cmd.exe /d /s /c "(if not exist "C:\Users\alice\custom data" mkdir "C:\Users\alice\custom data") & "C:\Users\alice\Alice''s Bin\h8c.exe" --data-dir "C:\Users\alice\custom data" up --wake-cli "C:\Users\alice\bin\wake-cli.exe" --archive >> "C:\Users\alice\custom data\h8c.log" 2>&1"`,
		"-AtLogOn",
		"-AllowStartIfOnBatteries",
		"-DontStopIfGoingOnBatteries",
		"-ExecutionTimeLimit ([TimeSpan]::Zero)",
		"-RestartCount 3",
		"-MultipleInstances IgnoreNew",
		"-Force",
	} {
		if !strings.Contains(regCmd, want) {
			t.Errorf("register script missing %q:\n%s", want, regCmd)
		}
	}
	// Register script must NOT create logDir/dataDir at registration time (so --no-start stays side-effect free).
	if strings.Contains(regCmd, "New-Item") {
		t.Errorf("register script must not create directories:\n%s", regCmd)
	}
	startCmd := (*cmds)[1].args[len((*cmds)[1].args)-1]
	for _, want := range []string{"ProcessId <> 8888", "$_.ExecutablePath -ieq $exe", "Start-ScheduledTask -TaskName $taskName"} {
		if !strings.Contains(startCmd, want) {
			t.Errorf("start script missing %q:\n%s", want, startCmd)
		}
	}
	if strings.Contains(startCmd, "-not $_.ExecutablePath") || strings.Contains(startCmd, "New-Item") {
		t.Errorf("start script must not match unknown ExecutablePath or guess logDir externally:\n%s", startCmd)
	}

	// --no-start registers task only (zero directory creation, zero Start-ScheduledTask),
	// while the registered task's own cmd.exe launch string prepares logDir on delayed logon.
	*cmds = nil
	if _, err := mgr.Install(context.Background(), ServiceInstallOptions{
		Bin:     binPath,
		NoStart: true,
	}); err != nil {
		t.Fatalf("windows --no-start install: %v", err)
	}
	if len(*cmds) != 1 || strings.Contains((*cmds)[0].args[len((*cmds)[0].args)-1], "New-Item") {
		t.Fatalf("windows --no-start cmds = %v", *cmds)
	}
	if !strings.Contains((*cmds)[0].args[len((*cmds)[0].args)-1], `(if not exist "C:\Users\alice\custom data" mkdir "C:\Users\alice\custom data") &`) {
		t.Fatalf("windows --no-start task action missing inline logDir preparation:\n%s", (*cmds)[0].args[len((*cmds)[0].args)-1])
	}

	// Verify generated inner h8c command line matches internal/update/service.go's $matchUp regex
	// and reverse-parses cleanly from the full conhost task action.
	matchUp := regexp.MustCompile(`^(?:"[^"]*"|\S+)(?:\s+--?data-dir(?:=|\s+)(?:"[^"]*"|\S+))*\s+up(?:\s|$)`)
	conhostArg := BuildWindowsConhostArg(binPath, res.Args, res.LogPath)
	_, h8cSegment, hasSep := strings.Cut(conhostArg, ") & ")
	if !hasSep {
		t.Fatalf("expected ') & ' separator in conhostArg %q", conhostArg)
	}
	h8cSegment = strings.TrimSuffix(h8cSegment, `"`)
	if !matchUp.MatchString(h8cSegment) {
		t.Errorf("generated windows h8c command %q does not match $matchUp regex", h8cSegment)
	}

	// Reverse-parse apostrophe path inside double quotes cleanly from full conhostArg.
	if got := findConcreteWindowsH8cPath("conhost.exe " + conhostArg); got != binPath {
		t.Errorf("findConcreteWindowsH8cPath(conhostArg) = %q, want %q", got, binPath)
	}

	// Status expands %USERPROFILE% in Action= and reports Running/Executable.
	*cmds = nil
	mgr.CheckRunning = func(context.Context) (bool, error) { return true, nil }
	mgr.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
		*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
		return "State=Running\nAction=conhost.exe --headless cmd.exe /d /c \"\"%USERPROFILE%\\bin\\h8c.exe\" up\"\n", "", nil
	}
	st, err := mgr.Status(context.Background())
	if err != nil || !st.Installed || !st.Loaded || !st.Running || st.Executable != `C:\Users\alice\bin\h8c.exe` {
		t.Fatalf("windows status = (%+v, %v)", st, err)
	}

	// Uninstall with unknown executable never issues global Stop-Process.
	*cmds = nil
	mgr.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
		*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
		if len(args) > 0 && strings.Contains(args[len(args)-1], "Get-ScheduledTask") {
			return "State=Running\nAction=conhost.exe --headless cmd.exe /d /c \"\"%UNKNOWN_ROOT%\\h8c.exe\" up\"\n", "", nil
		}
		return "", "", nil
	}
	if _, err := mgr.Uninstall(context.Background(), false); err != nil {
		t.Fatalf("windows uninstall unknown exe: %v", err)
	}
	if len(*cmds) != 2 {
		t.Fatalf("expected 2 powershell calls, got %v", *cmds)
	}
	unregUnknown := (*cmds)[1].args[len((*cmds)[1].args)-1]
	if strings.Contains(unregUnknown, "Stop-Process") || strings.Contains(unregUnknown, "Win32_Process") {
		t.Errorf("unknown-executable uninstall must not kill arbitrary h8c.exe processes:\n%s", unregUnknown)
	}
	if !strings.Contains(unregUnknown, "Unregister-ScheduledTask -TaskName $taskName -Confirm:$false") {
		t.Errorf("missing unregister command:\n%s", unregUnknown)
	}

	// Uninstall with concrete apostrophe executable stops only that executable and unregisters task.
	*cmds = nil
	mgr.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
		*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
		if len(args) > 0 && strings.Contains(args[len(args)-1], "Get-ScheduledTask") {
			return "State=Running\nAction=conhost.exe --headless cmd.exe /d /c \"\"" + binPath + "\" up\"\n", "", nil
		}
		return "", "", nil
	}
	uRes, err := mgr.Uninstall(context.Background(), false)
	if err != nil || !uRes.Changed || uRes.Executable != binPath {
		t.Fatalf("windows uninstall = (%+v, %v)", uRes, err)
	}
	if len(*cmds) != 2 || !strings.Contains((*cmds)[1].args[len((*cmds)[1].args)-1], "$_.ExecutablePath -ieq $exe") {
		t.Errorf("windows uninstall cmds = %v", *cmds)
	}
}

func TestServiceParsers(t *testing.T) {
	t.Parallel()

	t.Run("ParseSystemdShow", func(t *testing.T) {
		cases := []struct {
			name      string
			stdout    string
			wantState string
			wantExec  string
		}{
			{
				name:      "structured ExecStart",
				stdout:    "ActiveState=active\nExecStart={ path=/opt/alice/bin/h8c ; argv[]=/opt/alice/bin/h8c up ; ignore_errors=no }\n",
				wantState: "active",
				wantExec:  "/opt/alice/bin/h8c",
			},
			{
				name:      "plain quoted ExecStart with escaped quotes backslashes and percent",
				stdout:    "ActiveState=active\nExecStart=\"/opt/alice's 100%% \\\"bin\\\"/h8c\" up\n",
				wantState: "active",
				wantExec:  `/opt/alice's 100% "bin"/h8c`,
			},
			{
				name:      "plain ExecStart with leading modifier",
				stdout:    "ActiveState=active\nExecStart=-@/opt/alice/h8c up\n",
				wantState: "active",
				wantExec:  "/opt/alice/h8c",
			},
			{
				name:      "plain quoted ExecStart with escaped backslash",
				stdout:    "ActiveState=inactive\nExecStart=\"/opt/alice\\\\bin/h8c\" up\n",
				wantState: "inactive",
				wantExec:  `/opt/alice\bin/h8c`,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				state, execPath := ParseSystemdShow(tc.stdout)
				if state != tc.wantState || execPath != tc.wantExec {
					t.Errorf("ParseSystemdShow() = (%q, %q), want (%q, %q)", state, execPath, tc.wantState, tc.wantExec)
				}
			})
		}
	})

	t.Run("ParseLaunchctlPrint", func(t *testing.T) {
		cases := []struct {
			name   string
			stdout string
			want   string
		}{
			{
				name:   "unquoted program",
				stdout: "gui/501/io.github.hebi8.h8c = {\n\tstate = running\n\tprogram = /Users/alice/bin/h8c\n}\n",
				want:   "/Users/alice/bin/h8c",
			},
			{
				name:   "quoted program",
				stdout: "\tprogram = \"/Users/alice/my bin/h8c\"\n",
				want:   "/Users/alice/my bin/h8c",
			},
			{
				name:   "missing program",
				stdout: "gui/501/io.github.hebi8.h8c = {\n\tstate = waiting\n}\n",
				want:   "",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if got := ParseLaunchctlPrint(tc.stdout); got != tc.want {
					t.Errorf("ParseLaunchctlPrint() = %q, want %q", got, tc.want)
				}
			})
		}
	})

	t.Run("ParseWindowsTaskInfo and InspectWindowsActions", func(t *testing.T) {
		state, actions := ParseWindowsTaskInfo("State=Running\nAction=conhost.exe --headless \"C:\\Users\\alice\\Alice's Bin\\h8c.exe\" up\nAction=\n")
		if state != "Running" || len(actions) != 1 {
			t.Fatalf("ParseWindowsTaskInfo() = (%q, %v)", state, actions)
		}
		env := map[string]string{
			"USERPROFILE":  `C:\Users\alice\`,
			"APPDATA":      `C:\Users\alice\AppData\Roaming`,
			"PROGRAMFILES": `C:\Program Files`,
		}
		lookup := func(k string) (string, bool) {
			v, ok := env[strings.ToUpper(k)]
			return v, ok
		}
		cases := []struct {
			name      string
			actions   []string
			execPath  string
			lookup    func(string) (string, bool)
			wantMatch bool
			wantOther string
		}{
			{
				name:      "case-insensitive match",
				actions:   []string{`conhost.exe --headless cmd.exe /d /c ""c:\users\alice\bin\h8c.exe" up --wake-cli "C:\Users\alice\bin\wake-cli.exe""`},
				execPath:  `C:\Users\alice\bin\h8c.exe`,
				wantMatch: true,
			},
			{
				name:      "apostrophe inside double-quoted path matches execPath",
				actions:   []string{`conhost.exe --headless cmd.exe /d /c ""C:\Users\alice\Alice's Bin\h8c.exe" up"`},
				execPath:  `C:\Users\alice\Alice's Bin\h8c.exe`,
				wantMatch: true,
			},
			{
				name:      "apostrophe inside double-quoted foreign path preserves full path",
				actions:   []string{`conhost.exe --headless cmd.exe /d /c ""C:\Users\alice\Alice's Bin\h8c.exe" up"`},
				execPath:  `C:\Users\alice\bin\h8c.exe`,
				wantOther: `C:\Users\alice\Alice's Bin\h8c.exe`,
			},
			{
				name:      "other concrete path",
				actions:   []string{`conhost.exe --headless cmd.exe /d /c ""D:\Program Files\hebi8xc\h8c.exe" up"`},
				execPath:  `C:\Users\alice\bin\h8c.exe`,
				wantOther: `D:\Program Files\hebi8xc\h8c.exe`,
			},
			{
				name:     "unresolved env var action is neutral",
				actions:  []string{`conhost.exe --headless cmd.exe /d /c ""%USERPROFILE%\bin\h8c.exe" up"`},
				execPath: `C:\Users\alice\bin\h8c.exe`,
			},
			{
				name:      "trailing-slash USERPROFILE expansion matches",
				actions:   []string{`conhost.exe --headless cmd.exe /d /c ""%USERPROFILE%\bin\h8c.exe" up"`},
				execPath:  `C:\Users\alice\bin\h8c.exe`,
				lookup:    lookup,
				wantMatch: true,
			},
			{
				name:      "ProgramFiles expansion reports foreign path",
				actions:   []string{`conhost.exe --headless cmd.exe /d /c ""%ProgramFiles%\hebi8xc\h8c.exe" up"`},
				execPath:  `C:\Users\alice\bin\h8c.exe`,
				lookup:    lookup,
				wantOther: `C:\Program Files\hebi8xc\h8c.exe`,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				gotMatch, gotOther := InspectWindowsActions(tc.actions, tc.execPath, tc.lookup)
				if gotMatch != tc.wantMatch || gotOther != tc.wantOther {
					t.Errorf("InspectWindowsActions() = (%v, %q), want (%v, %q)", gotMatch, gotOther, tc.wantMatch, tc.wantOther)
				}
			})
		}
	})
}
