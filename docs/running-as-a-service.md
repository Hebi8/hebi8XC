# Running a node all the time

`h8c up` runs in the foreground. To have a node start with the machine, give it to the system's own service manager with `h8c service install` (or write the equivalent unit files by hand below). The three service definitions match the setups in use on real machines since 2026-10-13.

## Quick setup with `h8c service`

After placing `h8c` somewhere stable (and optional `wake-cli` next to it or on `PATH`), running `h8c name <name>` if desired, and completing `h8c login`:

```sh
h8c service install                                     # install and start the OS service
h8c service install --archive --web none                # headless archive node without the web page
h8c service install --peer desk --listen :4892          # add static peers or custom listen address
h8c service install --bin /path/to/h8c --no-start       # write the unit without starting it
h8c service install --dry-run --json                    # preview planned service configuration
h8c service status [--json]                             # check installed, loaded, and control.sock status
h8c service start|stop [--json]                         # start or stop the installed service
h8c service uninstall [--dry-run] [--json]              # stop and remove the service definition
```

- When `--wake-cli` is omitted, `h8c service install` checks `<dir-of-h8c>/wake-cli` (`wake-cli.exe` on Windows) first and then `PATH`; if neither exists, `--wake-cli` is omitted.
- When global `h8c --data-dir DIR service install` is passed, `--data-dir <abs-dir>` is written before `up` in the service command line so both `h8c` and `h8c update` match it.
- `--web` is validated at install time (`127.0.0.1`, `localhost`, `[::1]` with a port, or `none`) so invalid addresses fail immediately instead of crash-looping in the background.

## Uninstalling `h8c`

```sh
h8c uninstall [--dry-run] [--json]                      # stop/remove service, agent skills, and binary; keeps data dir
h8c uninstall --keep-configs                            # keep installed agent SKILL.md files
h8c uninstall --purge [--yes]                           # also delete data dir (node.key, sessions.db)
```

Without `--purge`, `h8c uninstall` preserves the data directory (`node.key` and `sessions.db`). If an installed OS service points to a different `h8c` binary path, `h8c uninstall` warns and leaves that other service intact. `--purge` refuses protected system/home directories, requires `--yes` when stdin is not a terminal, and refuses to delete a data directory while a local `h8c up` node is still running in it.

## Prerequisites and manual service details

On every platform, first:

1. Put `h8c` somewhere stable and run `h8c name <name>` if the host name should not be the node's name (the name ends up in a public key title), then `h8c login`.
2. To share this machine's sessions, put Wake's `wake-cli` next to it. Where it is in Wake's release files (v0.9.2):
   - Linux: `wake-<version>-linux-<arch>.tar.gz`, file `wake-cli`.
   - macOS: `Wake-<version>-macos.zip`, file `Wake.app/Contents/MacOS/wake-cli`. It runs on its own outside the app.
   - Windows: `wake-<version>-windows-x86_64.zip`, file `wake-cli.exe`.

   Only that one file is needed. Installing the Wake app as well does no harm: while the app runs it keeps the index current and `h8c` only reads it.

A service does not get your shell's `PATH`, so the examples pass `--wake-cli` with the full path.

## Linux: systemd user service

`~/.config/systemd/user/h8c.service`:

```ini
[Unit]
Description=hebi8XC node (h8c)
After=network-online.target
Wants=network-online.target

[Service]
ExecStart=%h/.local/bin/h8c up --wake-cli %h/.local/bin/wake-cli
Restart=on-failure
RestartSec=10

[Install]
WantedBy=default.target
```

```sh
systemctl --user daemon-reload
systemctl --user enable --now h8c.service
journalctl --user -u h8c.service -f     # the log
```

For the node to run while you are not logged in, lingering must be on: `loginctl enable-linger "$USER"`.

## macOS: launch agent

`~/Library/LaunchAgents/io.github.hebi8.h8c.plist`, with `/Users/alice` replaced by your home directory (launchd does not expand `~`):

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>io.github.hebi8.h8c</string>
  <key>ProgramArguments</key>
  <array>
    <string>/Users/alice/.local/bin/h8c</string>
    <string>up</string>
    <string>--wake-cli</string>
    <string>/Users/alice/.local/bin/wake-cli</string>
  </array>
  <key>EnvironmentVariables</key>
  <dict><key>PATH</key><string>/usr/local/bin:/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin</string></dict>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><dict><key>SuccessfulExit</key><false/></dict>
  <key>ThrottleInterval</key><integer>10</integer>
  <key>StandardOutPath</key><string>/Users/alice/Library/Logs/h8c.log</string>
  <key>StandardErrorPath</key><string>/Users/alice/Library/Logs/h8c.log</string>
</dict>
</plist>
```

```sh
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/io.github.hebi8.h8c.plist
launchctl kickstart -k gui/$(id -u)/io.github.hebi8.h8c    # restart, for example after replacing h8c
launchctl bootout gui/$(id -u)/io.github.hebi8.h8c         # stop and unload
```

The `PATH` entry is there so the node finds the `tailscale` command. The node runs while you are logged in. mDNS worked from a launch agent without any prompt on the machine it was tried on.

macOS asks for access to Documents the first time the node's index refresh reads a project there, and remembers the answer for the code identity it saw. Go and Rust builds carry an ad-hoc signature that changes with every build, so each new `h8c` or `wake-cli` asks again, and until someone answers, that machine's index takes no new sessions. Signing every build with the same certificate and a fixed identifier before putting it in place keeps that identity, so the answer carries over to new builds:

```sh
codesign --force --sign "alice local signing" --identifier io.github.hebi8.h8c h8c
codesign --force --sign "alice local signing" --identifier io.github.hebi8.wake-cli wake-cli
codesign -d -r- h8c    # identifier "io.github.hebi8.h8c" and certificate leaf = H"…"
```

Replace `alice local signing` with the name of a code-signing identity in your keychain. Official macOS release archives of `h8c` already carry a consistent signature with identifier `io.github.hebi8.h8c`, so local signing is only needed for self-built `h8c` binaries, custom identities, or `wake-cli`. For builds made on your own machines and copied without a quarantine attribute a self-signed one is enough; it does not get downloaded builds past Gatekeeper. Allow access once for the first build signed this way. Whoever can use the private key can sign a program that macOS takes for `h8c`, so keep the key where only you can use it.

## Windows: task at logon

In PowerShell, as yourself (no administrator needed for the task itself):

```powershell
$h   = "$env:USERPROFILE\bin\h8c.exe"
$w   = "$env:USERPROFILE\bin\wake-cli.exe"
$log = "$env:APPDATA\hebi8xc\h8c.log"

$arg = "--headless cmd.exe /d /c `"`"$h`" up --wake-cli `"$w`" >> `"$log`" 2>&1`""
$action   = New-ScheduledTaskAction -Execute "conhost.exe" -Argument $arg
$trigger  = New-ScheduledTaskTrigger -AtLogOn -User "$env:USERDOMAIN\$env:USERNAME"
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
    -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) `
    -MultipleInstances IgnoreNew
Register-ScheduledTask -TaskName "hebi8XC node" -Action $action -Trigger $trigger -Settings $settings -Force
Start-ScheduledTask -TaskName "hebi8XC node"
```

`conhost.exe --headless` keeps a console window from appearing; the log goes to the file. The node runs only while you are logged in, and is off while the machine sleeps. The first time a program listens, Windows asks whether to allow it; see the README's Windows section for what happens when nobody answers.

To check that the node answers on Windows, ask it (`h8c peers`, or `curl.exe http://127.0.0.1:4893/`, which answers 401 without the cookie). `Get-NetTCPConnection -State Listen` did not list the node's ports although they were answering.

## Replacing the binary

Machines do not have to be updated together. On each one, run `h8c update`:

```sh
h8c update --check              # check for a newer release without changing anything
h8c update                      # download, verify SHA-256, swap binary, restart matching service
h8c update --version v0.1.0     # install a specific release tag (including prereleases or downgrades)
h8c update --no-restart         # replace the binary without restarting the running service
```

`h8c update` verifies the archive against `checksums.txt` before unpacking, swaps the binary safely (using an atomic rename on POSIX and a `.old` rename with rollback on Windows while `h8c.exe` is running), refreshes any already-installed agent `SKILL.md` files by invoking the newly installed binary (`<execPath> setup --refresh --json`, recording a non-fatal warning on older downgrade builds that lack `setup`), and restarts only the matching OS service manager unit (`h8c.service`, `io.github.hebi8.h8c`, or `"hebi8XC node"`). It never spawns `h8c up` directly; if a Linux system unit or an unmanaged foreground node is running, it prints a reminder instead. On macOS, official release archives carry a consistent signature (`io.github.hebi8.h8c`): if the installed binary has a non-adhoc certificate signature, `h8c update` first verifies the staged binary against the installed binary's designated requirement (`codesign -d -r-` and `codesign --verify -R=...`), so updates from official releases keep Documents access intact without needing a local signing key on each Mac. If the staged binary does not satisfy that requirement (for example, when the installed binary uses a different local certificate or the downloaded archive is unsigned) or `--codesign "alice local signing"` is given, it falls back to local `codesign` before swapping, and aborts without touching the existing binary if signing fails.

To replace a binary by hand instead:

- Linux: replace the file, `systemctl --user restart h8c.service`.
- macOS: sign the new file as described above, replace the installed one, then `launchctl kickstart -k gui/$(id -u)/io.github.hebi8.h8c`.
- Windows: the running file cannot be replaced. `Stop-ScheduledTask -TaskName "hebi8XC node"`, `Stop-Process -Name h8c`, replace the file, `Start-ScheduledTask -TaskName "hebi8XC node"`.

`h8c version` says what a machine runs, and `h8c peers` what the others run.
