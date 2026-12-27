# hebi8XC

A LAN-first network of one user's own machines, with no central server. Every machine runs a node; nodes find each other, prove they belong to the same user and connect directly, and each shares what it knows about the AI coding agent sessions on its machine.

Nodes find each other, check that they belong to the same GitHub account, and show the agent sessions of every machine from any of them. The command is `h8c`.

What exists, what has been tried on real machines and what could come next: [docs/roadmap.md](docs/roadmap.md).

## Install

Prebuilt binaries for Linux, macOS and Windows (`amd64` and `arm64`) are published on [GitHub Releases](https://github.com/Hebi8/hebi8XC/releases) alongside `checksums.txt`. Download the archive for your platform, place `h8c` (or `h8c.exe`) on your `PATH`, and update it later with:

```sh
h8c update --check   # check whether a newer release exists
h8c update           # verify SHA-256, replace the binary, refresh installed agent skills, and restart the service
```

Or install from source (needs Go 1.27 or newer, no cgo):

```sh
go install github.com/Hebi8/hebi8XC/cmd/h8c@latest
```

Or build from a checkout:

```sh
go build -o h8c ./cmd/h8c

# for another machine
GOOS=darwin  GOARCH=arm64 go build -o dist/h8c-darwin-arm64 ./cmd/h8c
GOOS=windows GOARCH=amd64 go build -o dist/h8c.exe ./cmd/h8c
```

## Run it on two machines

On each machine, once:

```sh
h8c name laptop   # optional: the node's name, the host name by default
h8c login
```

`h8c login` prints a code to enter at `https://github.com/login/device`, then registers the node's public key on your GitHub account as an SSH signing key titled `hebi8xc: <name> (<id>)`. A signing key cannot log in to GitHub or push; it only says "this key is mine". No token is stored.

The signing keys of an account, titles included, are public. Pick the name before logging in if the host name should not be seen. Renaming later does not change the title on GitHub: delete the key there and log in again.

Then, on each machine:

```sh
h8c up          # runs the node in the foreground

# from another terminal
h8c peers
```

```
NAME     ID                STATE   LAST SEEN            VIA                     ADDRESSES
desktop  0123456789abcdef  online  2026-10-11 22:20:06  inbound,mdns,tailscale  100.64.0.2:4892 192.168.1.20:4892
```

Nodes on the same LAN find each other over mDNS, nodes in the same Tailscale network through `tailscale status`. Where neither works, name the other node: `h8c up --peer host[:port]`. One side knowing the other is enough.

A running node reads the account's node keys from GitHub at start and every hour (backing off until GitHub's reset time if rate-limited). So a machine that logs in later is accepted by the ones already running within an hour, or at once after `h8c roster refresh` on them.

```sh
h8c roster           # the trusted keys and where each comes from
h8c roster refresh   # fetch the GitHub list now
h8c id               # this node's id, name, key and account
h8c version [--json] # this build and the protocol it speaks
```

Machines do not have to run the same build. Update them one at a time, in any order: builds that speak the same protocol version work together, and `h8c peers` shows what each machine runs: a release by its version, a build from a checkout by the first characters of its commit (`h8c peers --json` has the whole version). If two ever speak different protocol versions, they still see each other, and `h8c peers` and `h8c sessions` say so with both numbers instead of failing.

## Running it all the time

`h8c up` stays in the foreground. Install, control, and remove the OS background service (systemd user unit on Linux, LaunchAgent on macOS, or logon Scheduled Task on Windows) directly with `h8c service`:

```sh
h8c service install             # register and start the OS service (add --archive, --web none, --peer ..., --no-start)
h8c service status              # check installed, loaded, and control.sock running state
h8c service start|stop          # start or stop the installed service
h8c service uninstall           # stop and remove the OS service definition
h8c uninstall [--purge]         # remove the service, agent skills, binary (and data directory with --purge)
```

Full service options, manual unit definitions, macOS signing notes, and self-update details: [docs/running-as-a-service.md](docs/running-as-a-service.md).

## Agent sessions

```sh
h8c sessions                      # the sessions of all your machines, newest first
h8c sessions parser --node desk --since 7d
h8c show desk/claude:0f3a9c       # read one; the name is the first column of the list
```

```
SESSION              UPDATED           NODE              AGENT   PROJECT  MSGS  TITLE
desk/claude:0f3a9c   2026-10-13 18:02  desk              claude  parser   42    Fix the parser
laptop/codex:71be    2026-10-12 09:15  laptop (offline)  codex   notes    7     Plan the trip

desk: 2 sessions, this node
laptop: 1 session, offline, as of 2026-10-12 23:40:11
```

Sessions of a machine that is off are still listed, as they were when it was last seen. A session you have read before can still be read then; one you have not cannot. `--json` on both commands prints the same data for programs. Other filters: `--agent`, `--project`, `--limit`.

`h8c` reads the index of [Wake](https://github.com/iAmCorey/Wake) for most agents, reads Antigravity CLI and ACP conversations directly, and accepts local `webchat` snapshots on the control socket:

- Get Wake from its [releases](https://github.com/iAmCorey/Wake/releases) (tested with v0.9.2 and v0.10.2; [where `wake-cli` is in each platform's file](docs/running-as-a-service.md)) and put `wake-cli` on your PATH, or pass `h8c up --wake-cli /path/to/wake-cli`.
- That is all. `h8c up` builds the index on its first start if there is none, which took about 40 seconds for 4500 sessions, and refreshes it every two minutes. While the Wake app is open, the app keeps the index current and `h8c` only reads it.
- The index is the one Wake uses itself, at Wake's default place. `--wake-db` points `h8c` at another.
- Antigravity CLI sessions are read directly from `~/.gemini/antigravity-cli/conversations` (override with `--cli-dir`), joining sibling `../brain/<id>/.system_generated/logs/transcript_full.jsonl` (falling back to `transcript.jsonl`) for tool calls, results, errors, thinking, usage and explicit file paths without Wake. Existing Wake-indexed `antigravity:*` sessions stay frozen on Wake so earlier message IDs remain stable; new CLI sessions appear natively as `antigravity:<id>`.
- Legacy Antigravity ACP sessions are also read directly from `~/.gemini/antigravity-acp/conversations` (override with `--acp-dir`) as `antigravity-acp`, including calls, thinking, usage and explicit file arguments from their adjacent transcript when present. If Wake has the same native session ID, the ACP copy wins.
- Local `webchat` snapshot ingestion (`POST /v1/sessions/webchat` on `control.sock`, enabled by default via `--webchat`) stores `webchat:*` sessions compressed in `sessions.db` with full-text search, file extraction and bounded artifacts alongside other agents.

A machine without Wake still lists and reads the sessions of the others. The index is read-only to `h8c`, and it never leaves the machine as a whole: other nodes get the list of sessions, and the text of a session when someone reads it.

### Archive nodes, forget, agent skills and MCP

- **Archive nodes (`h8c up --archive`).** An archive node eagerly mirrors online peers' sessions (at 64 KiB call fidelity), accepts outbound push-to-archive over mTLS from machines behind one-way firewalls, keeps copies as `gone` across 30-day agent cleanups, and relays offline reads and searches to light nodes. Multiple archive nodes converge idempotently and back each other up.
- **Forgetting a session (`h8c forget [NODE/]KEY`).** Purges a session locally and forwards the purge to its origin and known archive peers over mTLS, retrying unreachable peers automatically in later rounds. `forget` is available on the private control socket only, never on the web page or over MCP.
- **Agent skill setup (`h8c setup` / `enable` / `disable`).** The canonical `SKILL.md` ([docs/skill/h8c/SKILL.md](docs/skill/h8c/SKILL.md)) is embedded in `h8c`. Run `h8c setup` (or `h8c enable [claude|codex|antigravity|all]`) to install or update `SKILL.md` for detected coding agents (`~/.claude/skills/h8c`, `~/.agents/skills/h8c` for Codex, and `~/.gemini/config/skills/h8c` for Antigravity) without modifying any MCP client configuration files. Use `h8c setup --refresh` to update only already-installed skills (run automatically by `h8c update`) and `h8c disable` to remove them.
- **MCP server (`h8c mcp`).** Runs a read-only Model Context Protocol server over stdio backed by the local control socket, exposing `sessions`, `search` and `show` for MCP-only hosts.

## Web

The same sessions in a browser: the machines, the list with filters, a search of every machine, and a session to read with the calls under each message. Read-only.

```sh
h8c web     # prints a link; open it in a browser on this machine
```

`h8c up` serves the page at `127.0.0.1:4893`. It is for a browser on the same machine and cannot be opened from another device; `--web` moves it to another port (the host is `127.0.0.1`, `localhost` or `[::1]`), `--web none` turns it off. If the port is taken, the node runs without the page and says so in its log.

The page shows private data, so it does not open by itself. The link from `h8c web` carries a token, kept in the data directory (`web.token`, readable by you only). The first time, the page trades the token for a cookie and goes on to an address without it; after that the cookie is enough for a month. A browser without it only gets a note telling you to run `h8c web`. To lock every browser out, stop the node, delete `web.token` and start it again.

The page needs no network and loads nothing from elsewhere.

**Search** is the page's view of `h8c search`: words in messages, thinking and the input of calls (words in quotes stay together), a file, an agent, a project, a machine, a time or a range of dates, and under "more conditions" the operation on the file, failed attempts, the tool, the kind of message and failed calls only. It lists each place found with its session, machine, agent, project, time and the text around the match, and for a call its tool and files; or, grouped, each session with its number of matches. Above the places it says how each machine was searched: live, only in the copies kept on this machine, or not at all, and whether what it gave is incomplete, with the machine's own explanation beside it, in English. When a machine searched its message text in full but its thinking and full tool inputs only back to a time, a quiet line gives that time. Nothing found in a search that was not complete is said not to mean there is nothing. When more was found than is listed it says so; narrow the search, or show up to 500. A place found opens its session there: the message marked, with ten messages before and after it, earlier ones a click away as long as the node says there are any, later ones too, and a note when the session has changed since the search so that the place may have moved.

Under a message are its calls: the tool, whether it failed, and the files it was given with what was done to them. Input and output, and the thinking that went with the message, are folded away until clicked. A session whose record has its text only says so, so that a message without calls is not taken for one that made none.

### Removing a machine

Delete its `hebi8xc: ...` key at <https://github.com/settings/keys>, then run `h8c roster refresh` on the other machines, or wait for their next refresh. GitHub keeps listing a deleted key for a while, in a test for more than 20 seconds, so repeat the refresh if the key is still shown. There is no `h8c logout`.

### A machine without internet access

Keys can also be trusted by hand. A node accepts a key that is on the GitHub account or in its local list.

```sh
h8c id                                             # on the machine to add: copy the "key" line
h8c trust add ssh-ed25519 AAAA... othermachine     # on the others, and the other way round
```

Trust has to be mutual. If only one side has the other's key, `h8c up` on both sides logs what is missing. `h8c trust add` and `remove` take effect on a running node at once.

Without any login, hand-added keys are all there is, and everything works as before.

### Windows

`h8c id`, `login`, `up`, `peers` and `roster` have been run on Windows 11. One thing needs doing by hand: letting other machines connect in.

**What you see.** On the other machines, `h8c peers` lists the Windows machine as online but only `VIA inbound` and with no address. They cannot call it; it stays online only because it keeps calling them.

**Why.** The first time a program listens, Windows asks whether to allow it. If nobody answers "allow" as an administrator, Windows creates block rules for that program, typically one for TCP and one for UDP. A block rule wins over any allow rule, so adding a rule for the port is not enough: the block rules have to go first.

**What to do**, in PowerShell run as Administrator:

```powershell
$exe = "C:\path\to\h8c.exe"   # the full path; wildcards do not work

# The rules Windows created for it. Expect two with Action Block.
Get-NetFirewallApplicationFilter -Program $exe | Get-NetFirewallRule |
    Format-Table DisplayName, Direction, Action, Enabled

# Delete them.
Get-NetFirewallApplicationFilter -Program $exe | Get-NetFirewallRule | Remove-NetFirewallRule

# Let nodes on private networks reach the peer link.
New-NetFirewallRule -DisplayName "hebi8XC peer link" -Direction Inbound -Action Allow `
    -Protocol TCP -LocalPort 4892 -Program $exe -Profile Private

# Let mDNS announcements of other nodes in. See the note below.
New-NetFirewallRule -DisplayName "hebi8XC mDNS" -Direction Inbound -Action Allow `
    -Protocol UDP -LocalPort 5353 -Program $exe -Profile Private
```

Notes:

- These commands were written from Microsoft's documentation ([firewall rules](https://learn.microsoft.com/en-us/windows/security/operating-system-security/network-security/windows-firewall/rules), [Get-NetFirewallApplicationFilter](https://learn.microsoft.com/en-us/powershell/module/netsecurity/get-netfirewallapplicationfilter), [Remove-NetFirewallRule](https://learn.microsoft.com/en-us/powershell/module/netsecurity/remove-netfirewallrule), [New-NetFirewallRule](https://learn.microsoft.com/en-us/powershell/module/netsecurity/new-netfirewallrule), read on 2026-10-13). They have not been run on a real machine yet. The cause, block rules created for `h8c.exe`, was seen on one.
- If the first command lists nothing, the path does not match the one Windows recorded; look for the rules in "Windows Defender Firewall with Advanced Security" under Inbound Rules.
- The rules apply to networks Windows has marked Private. `Get-NetConnectionProfile` shows how each network is marked. Tailscale sets its own adapter to Private; a home network that Windows has marked Public is not covered until it is changed to Private.
- The rules name the program by path. A copy of `h8c.exe` somewhere else is a new program to Windows, with a new prompt and new block rules.
- Whether mDNS needs the UDP 5353 rule has not been tested. Inbound traffic is blocked unless a rule allows it, and the automatic block rules cover UDP as well, so the rule is expected to be needed. The mDNS rule that ships with Windows is assumed to cover only Windows' own service; that was not checked either. Without working mDNS the machine is still found through Tailscale, `--peer`, or by calling the others itself.
- mDNS runs on one network adapter. On a machine with several, `h8c` takes the one Windows sends multicast through when that is a LAN adapter, otherwise the LAN adapter with the lowest index, and never a VPN adapter.

Things to know:

- The peer link listens on TCP port **4892** on all interfaces (`--listen` changes it). Tailscale discovery only probes 4892.
- An address that does not answer is tried less and less often, down to once in 5 minutes. A node that starts later announces itself, so it normally shows up within seconds anyway.
- One node runs per data directory; a second `h8c up` on the same directory exits.
- mDNS only matches nodes of the same user. Logged in, that is the GitHub account. Not logged in, it is the OS user name, or `--user ID` if your machines use different names. A logged-in node and one that is not do not find each other over mDNS.
- Without network, a node keeps using the keys it fetched last and says in its log how old they are.
- State lives in the data directory (`--data-dir`, default `hebi8xc` under the OS config directory, e.g. `~/.config/hebi8xc`). The node name defaults to the host name; `h8c name` shows and changes it.

More in [docs/design/README.md](docs/design/README.md). What was checked about GitHub is in [docs/github-roster.md](docs/github-roster.md).

### Search sessions and read around a hit

```sh
h8c search parser --project parser --json
h8c search --file sessions/store.go --since 30d --by-session --json
h8c search --file store.go --op any --failed --json
h8c show desk/codex:example --around 41 --rev 7 --before 8 --after 2 --json
```

Search supports `--tool`, `--kind`, `--errors`, `--agent`, `--project`, `--node`, `--since`, `--until`, and `--limit` (up to 500). Terms are literal text. Every hit has a message id and revision; each node reports live, archive, copies or none. `partial` means the body or required structure was not searched completely; budget exhaustion retains already found hits. Pure Wake filters scan recent session batches; an unreadable Antigravity session is skipped with a counted note. `scanned_since` separately reports thinking/full-input coverage; a side-only row or time limit after indexed body completion does not make the query partial. `--errors --file` includes failed attempts, and date-only `--until` includes that entire day. `--by-session` counts hits before limiting groups. Old copies without a file-structure declaration make file/op queries partial, with affected-session counts in the note. `h8c show KEY` resolves a unique indexed key without a node name. Around compares the revision of the data actually read and exposes `has_before`; `show --all` includes meta messages. See [search semantics, limits and API fields](docs/design/03-archive-and-search.md#search-and-anchors). The page has the same search. For agents, install the embedded skill ([docs/skill/h8c/SKILL.md](docs/skill/h8c/SKILL.md)) with `h8c setup`.

## Ecosystem & Companion Layers

`hebi8XC` is the standalone raw session archive layer in a decoupled three-repository stack:

- **[`Hebi8/hebi8XC`](https://github.com/Hebi8/hebi8XC) (`h8c`)** — Zero-server multi-node raw session archive and search mesh. Indexes local CLI agent sessions (Wake, Antigravity CLI/ACP) and accepts local `POST /v1/sessions/webchat` ingestion over `control.sock`.
- **[`Hebi8/h8c-webchat`](https://github.com/Hebi8/h8c-webchat) (`h8c-webchat`)** — Optional standalone browser WebChat capture sidecar (Chrome/Safari extension + loopback bridge on `127.0.0.1:17890`) that feeds ChatGPT, Claude, and Gemini web conversations directly into `h8c`'s `control.sock`.
- **[`Hebi8/hebi8-spine`](https://github.com/Hebi8/hebi8-spine) (`h8s` & `Spine.app`)** — Upper universal subject and continuity layer (`h8s` CLI/MCP) and unified macOS `Spine.app` desktop workbench (`Spine.dmg`). Reads raw transcripts exclusively from `h8c` and can install and manage both `h8c` and `h8c-webchat` via GitHub Releases.

## License

Apache License 2.0. See [LICENSE](LICENSE).
