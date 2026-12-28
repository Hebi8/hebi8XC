# hebi8XC

Nodes on one user's machines that find each other, authenticate and connect directly. Go, single binary `h8c`. Read [FOCUS.md](FOCUS.md) for product boundaries and invariants, and [docs/design/README.md](docs/design/README.md) before changing behavior. Current status and open items live in [docs/roadmap.md](docs/roadmap.md); keep it current when a listed item is finished or a new limit is found.

Module `github.com/Hebi8/hebi8XC`, default branch `master`.

## Mandatory Step-In Specification Routing

Before modifying a subsystem, read its normative design document alongside [FOCUS.md](FOCUS.md):

| Task / Subsystem Area | Required Specification |
| --- | --- |
| Discovery, node identity, GitHub/file roster, mTLS 1.3 transport, Protocol 1 wire compatibility, `peers.json` | [docs/design/01-mesh-and-trust.md](docs/design/01-mesh-and-trust.md), [docs/github-roster.md](docs/github-roster.md) |
| Wake, Antigravity CLI/ACP, `webchat:*` ingestion, Schema 3 `sessions.db`, copy cache/LRU, local export | [internal/sessions/AGENTS.md](internal/sessions/AGENTS.md), [docs/design/02-sources-and-store.md](docs/design/02-sources-and-store.md) |
| `--archive` mirroring, outbound append-delta push, `gone` vs `h8c forget`, dual-archive sync, federated search & `Around` | [internal/sessions/AGENTS.md](internal/sessions/AGENTS.md), [docs/design/03-archive-and-search.md](docs/design/03-archive-and-search.md) |
| `control.sock`, `h8c web` UI & `websmoke`, `h8c mcp`, `h8c setup`/`service`/`uninstall`/`update`, embedded skill | [docs/design/04-surfaces-and-update.md](docs/design/04-surfaces-and-update.md), [docs/running-as-a-service.md](docs/running-as-a-service.md), [docs/skill/h8c/SKILL.md](docs/skill/h8c/SKILL.md) |

## Canonical Primitives & Test Harnesses

Reuse existing harnesses and synthetic builders instead of inventing per-test mocks or touching real user indexes:

| Scope | Harness / Entrypoint | Purpose |
| --- | --- | --- |
| Wake SQLite index | `internal/sessions/wake/waketest` (`New`, `Put`, `Append`, `Delete`, `Structure`, `SealStructure`, `StructureV1`) | Live WAL-mode synthetic Wake DB for unit, node, `websmoke`, and `demo` runs |
| Antigravity ACP DB | `internal/sessions/antigravity/acptest` (`New`, `CWD`, `Bytes`, `Int`) | Synthetic Antigravity ACP SQLite + protobuf step fixtures |
| Sessions store & mesh | `internal/sessions/harness_test.go` (`newSource`, `newNetwork`, `machine`, `archive`, `pair`, `seedCopy`, `limits`, `logCollector`) | Deterministic in-memory sources, multi-node peer/archive mesh, and Schema 3 copy fixtures |
| Full node & web loopback | `internal/node/harness_test.go` (`newClock`, `startNode`, `sessionNode`, `webNode`, `newBlockingNode`, `newDeadEnd`, `browser`) | Clock-injected loopback nodes with fake Wake indexes and web sessions |
| GitHub device & roster API | `internal/github/githubtest` (`New`) | In-memory GitHub OAuth device flow and SSH signing key server |
| Setup & OS service manager | `internal/setup/harness_test.go` (`newTestSkillManager`, `newTestServiceManager`) | Fake home/env/command runners for skill mounting and OS service lifecycle |
| Self-update & release archives | `internal/update/harness_test.go` (`newFakeReleaseServer`, `newTestUpdater`, `setupBinaryUpdater`, `makeTarGz`, `makeZip`) | Fake GitHub Releases HTTP server and archive/checksum builders |
| Live web UI & multi-node demo | `scripts/websmoke` (`make smoke`), `scripts/demo` (`make demo`) | Headless Chrome UI verification and 3-node loopback visual demo |

## 3-Repo Companion Seam Table

`hebi8XC` integrates with its companion repositories strictly over documented local wire seams (never via shared SQLite files or cross-repo Go imports):

| Companion Repo | Direction & Endpoint | Contract |
| --- | --- | --- |
| `Hebi8/h8c-webchat` (`127.0.0.1:17890`) | `h8c-webchat` -> `h8c` `control.sock` | `POST /v1/sessions/webchat` (authoritative `gen=0` snapshot ingest) and `POST /v1/sessions/forget` (explicit purge) |
| `Hebi8/hebi8-spine` (`h8s` & `Spine.app` `127.0.0.1:17880`) | `h8c` `control.sock` -> `hebi8-spine` | `GET /v1/sessions`, `GET /v1/sessions/messages`, `GET /v1/sessions/purged`, plus `h8c://<node>/<session_key>[@r<rev>]#id<msg_id>` provenance anchors |

## Commands

Go may not be on PATH: `export PATH=$HOME/.local/go/bin:$PATH`.

Prefer the `Makefile` targets (which align with CI), or invoke the underlying `go` commands directly:

```sh
make check              # full local gate: privacy, test/prod health, attribution, fmt, vet, build, cross-build, race tests
make test               # go test -race -count=1 ./... (needs CGO enabled for -race)
make test-fast          # CGO_ENABLED=0 go test -count=1 ./... (fast pure-Go pass)
make check-test-health  # sh ./scripts/check-test-health.sh (test + prod size ceilings, naming, determinism, JS anti-cement)
make check-privacy      # sh ./scripts/check-privacy.sh (no real hosts, usernames, IPs, or session leaks)
make check-attribution  # python3 ./scripts/check-attribution.py (no AI assistant names in git authorship/trailers)
make cross-build        # CGO_ENABLED=0 builds for linux/darwin/windows
make smoke              # go run ./scripts/websmoke (headless Chrome; run after any internal/web/static change)
make demo               # go run ./scripts/demo (three synthetic nodes on loopback; Ctrl-C cleans up)
```

Underlying commands:

```sh
go build -o h8c ./cmd/h8c          # build
go test -race -count=1 ./...       # deterministic race test gate (enforced on PRs and master; do not set CGO_ENABLED=0)
CGO_ENABLED=0 go test -count=1 ./...  # fast non-race test pass
go vet ./...                       # vet
sh ./scripts/check-test-health.sh  # test & production size health gate (supports optional path filters)
sh ./scripts/check-privacy.sh      # privacy hygiene check
python3 ./scripts/check-attribution.py # git attribution hygiene check
gofmt -l .                         # must print nothing; fix with gofmt -w .
CGO_ENABLED=0 GOOS=darwin go build ./... && CGO_ENABLED=0 GOOS=windows go build ./...   # must keep building
go run ./scripts/websmoke          # the page in headless Chrome; run it after any change in internal/web/static
go run ./scripts/demo              # three made-up machines to look at the page with; prints the link, Ctrl-C cleans up
```

Both `websmoke` and `demo` build `h8c` from the working tree and run it in temporary directories on loopback ports of their own, with indexes made by `waketest`; they touch no installed node. `websmoke` needs Chrome (`-chrome PATH` if it is not on PATH) and is not part of `go test`; with `-shots DIR` it also writes pictures of the page, narrow and wide, English and Chinese, to look at after a change of the layout (a directory under `/tmp`, never in the repository). The demo holds about a hundred sessions of several agents and projects with English and Chinese titles, one of many pages, one with code blocks and long lines, calls with files and thinking on two machines, two projects with very long names, an offline machine whose index has text only, and of that machine one session that was read before and others that cannot be read. It prints words to search for, found on all three machines, in more places than one answer holds, and in one call deep in a long session; `-port N` moves it from 24892–24895.

## Rules

- Discovery carries no trust. Only a completed handshake in `internal/link` makes a peer.
- Any two builds of the same protocol version must work together; nodes are updated one at a time. Within a version only add optional fields to what nodes say to each other, and handle their absence. Removing or renaming a field, making one required, or changing what one means needs the next version (`node.Protocol`). The samples in `internal/node/testdata/protocol-v1` are never edited to make a test pass, and `protocol_test.go` must stay green. "All machines must run the same build" is never an acceptable requirement.
- Use TLS from the standard library. Do not write cryptographic protocols.
- Never send a token or private key to a peer, and never put one in a discovery announcement.
- Tests are deterministic: inject the clock, use fake sources and `t.TempDir()`, drive rounds by hand, never sleep, touch no network beyond loopback.
- Test data and documentation use made-up values only: `100.64.0.x` for Tailscale, `192.168.1.2x` for the LAN, `alice` as the user. No real address, host name, user name or node id of any machine, also not in pasted output.
- GitHub login/refresh tokens are never written to disk or logged; local `node.key` and `web.token` stay mode 600 in the data directory and are never logged or transmitted to peers.
- Tests build their own Wake index with `waketest` and never run `wake-cli` or open a real index. Real sessions are private: no title or text of one in a commit, a document or a report.
- Keep dependencies few; say why when adding one.
- Do not install `h8c` as a system service or touch other services on the machine when testing. Use temporary data directories and foreground processes, and clean up.
- The page's script is not covered by `go test`: after a change in `internal/web/static`, `go run ./scripts/websmoke` has to pass. A new behavior of the page gets a check there.
- Run `make check-privacy` and `make check-test-health` (or `make check`) before committing.
- Commits follow Conventional Commits.

## Outcome-Complete Execution Discipline

- **Resolve toward `FOCUS.md`, not shims**: When code or older docs diverge from [FOCUS.md](FOCUS.md), update them cleanly instead of stacking compatibility wrappers or redundant state machines.
- **Verify end-to-end before finishing**: Run `make check` and `make check-attribution` before committing, and run `make smoke` after any change under `internal/web/static`.
- **Pause only at true boundaries**: Ask before destructive or external operations (`git push`, release tags, external service changes) or genuine specification contradictions; execute reversible in-scope work to completion.

## Testing Architecture

- **Shared harnesses**: keep package-local test builders, fake peers/transports, and fixtures in `harness_test.go` instead of duplicating setup across test files.
- **L0/L1 pyramid**: prefer fast, in-process unit and package-boundary tests (L0/L1) over full-daemon L3 tests; reserve multi-node or CLI subprocess tests for genuine cross-boundary integration contracts.
- **Architecture-aligned layout and ceilings**: mirror production files by domain, avoid fragment/history filenames (`*_final_test.go`, `*_edge_cases_test.go`, `schema[0-9]*_test.go`, `*issue[0-9]*_test.go`, `*bug[0-9]*_test.go`) and ticket-numbered test names, keep every test file `<= 850` lines and every test function `<= 220` lines, and keep every production `.go`/`.js` file `<= 1200` lines (subject to non-increasing legacy ceilings enforced by `sh ./scripts/check-test-health.sh`).
- **Deterministic isolation**: inject clocks (or use `testing/synctest`) and `t.TempDir()` instead of `time.Sleep`, raw `net.Listen("unix", ...)`, or global process mutation (`Setenv`, `Chdir`, `slog.SetDefault`; never mix global mutation with `t.Parallel()`).
- **Behavioral contracts over cement**: assert observable protocol, storage, CLI, and MCP contracts rather than internal constant values, struct layout, or prose/log wording (including banning JS tests that read production `.js`/`.html`/`.css` source text for literal regex assertions).
