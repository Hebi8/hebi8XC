# Where it stands and what could come next

Updated on 2026-12-27. Normative specifications live in [docs/design/](design/README.md) and product boundaries in [FOCUS.md](../FOCUS.md); this page summarizes what exists, what has been tested on real machines, and what remains open.

## What exists

| Capability | Summary | Specification |
| --- | --- | --- |
| **Mesh, identity & roster** | Fixed Ed25519 node identity, untrusted discovery (`mdns`, `tailscale`, `remembered`, `static`, `inbound`), mutual TLS 1.3 peer links, local `trusted_keys` and keyless hourly GitHub SSH signing-key roster (with `403`/`429` backoff), rolling-upgrade Protocol 1 compatibility, and runtime outbound-verified `ReachableAddr` guarding against DarkWake stalls. | [design/01-mesh-and-trust.md](design/01-mesh-and-trust.md) |
| **Local sources** | Read-only Wake index + `wake-cli` refresh (stock v0.9.2/v0.10.2 and fork Format 1/2 side tables with incremental snapshot caching); direct native Antigravity CLI (`antigravity:<id>`) and legacy ACP (`antigravity-acp:<id>`) SQLite + transcript reading with frozen legacy Wake ownership split; `control.sock` `webchat:*` snapshot ingestion (`gen = 0`, bounded `artifacts`). | [design/02-sources-and-store.md](design/02-sources-and-store.md#the-index-of-a-machine) |
| **Schema 3 store & local export** | WAL-mode `sessions.db` (`schema = 3`, `archive_schema = 4`) with `compress/zlib` `message_chunks`, `chunk_index`, contentless 3-byte UTF-8 gram `chunk_fts`, `search_files`, `copy_structure`, crash-safe `.v3.tmp` migration, 256 MiB LRU copy cache on light nodes, and transactional `control.sock` local export (`export_log`/`export_scan`/`export_messages`, generations, anti-degradation levels). | [design/02-sources-and-store.md](design/02-sources-and-store.md#schema-3-storage) |
| **Archive mesh & `h8c forget`** | Headless-safe `h8c up --archive` eager mirroring (`?archive=1`, 64 KiB call fidelity), outbound mTLS append-delta push for one-way firewalled machines, dual-archive one-hop idempotent convergence and sibling backfill, 30-day `gone` retention, and control-only `h8c forget` global purge propagation. | [design/03-archive-and-search.md](design/03-archive-and-search.md#archive-nodes-offline-relay-retention-and-forget) |
| **Federated search & `Around`** | Cross-machine `h8c search` across message text, thinking, call inputs, and bounded call outputs (16 KiB local, 4 KiB direct peer copy, 64 KiB archive), file/op/tool/kind/error filters, `live`/`archive`/`copies`/`none` node reporting, honest `partial` vs `scanned_since` coverage, and bounded `show --around --rev` index seeks. | [design/03-archive-and-search.md](design/03-archive-and-search.md#search-and-anchors) |
| **Surfaces, MCP & self-update** | CLI (`sessions`, `search`, `show`, `forget`, `export`, `--json`), read-only loopback web UI (`h8c web`, `websmoke` & `demo`), read-only stdio MCP server (`h8c mcp`), OS service guides, and signed GitHub Releases + `h8c update` with macOS designated-requirement verification and OS-service-only restart. | [design/04-surfaces-and-update.md](design/04-surfaces-and-update.md), [running-as-a-service.md](running-as-a-service.md) |
| **Agent skill** | Agent guidance for `h8c` MCP tools, CLI search/show, provenance anchor jumps (`h8c://<node>/<key>#id<msg_id>`), coverage notes, and untrusted-data handling. | [skill/h8c/SKILL.md](skill/h8c/SKILL.md) |

## What has been run for real

Five machines of one user across Linux, macOS and Windows run it as services. The original four-machine checks began on 2026-10-13, with about 6500 sessions between them. Checked on them:

- logging in on each machine and finding each other with no key added by hand, over mDNS and over Tailscale;
- a node going away and coming back;
- listing and reading sessions in every direction, and reading a copy while the other machine was off;
- a new build on one machine against the previous build on another;
- the page in a browser on macOS.

A read-only ACP adapter check listed 218 of 219 local database files: 107 with messages and 111 empty. One file lacked the expected tables and was skipped. Two sessions were compared against the installed ACP protobuf descriptors and historical replay rules; message text, roles and timestamps matched. No running node was restarted or updated for this check.

Phase 1 checks on one machine: 107 ACP transcripts, 2,314 steps, all matching database step indices, types and creation times to the transcript's second precision. A fresh temporary fork index held 5,480 sessions across six agents and 135,860 calls. `h8c show --json` returned calls for one real session per agent and the longest full message intact (474,847 characters, 554,120 UTF-8 bytes). Two loopback nodes, this build and `85465b9`, listed and read each other both ways; a copy made by the old build refreshed after the reader was upgraded. Phase 1 was deployed to four machines on 2026-11-03 and the fifth on 2026-11-10. A later counts-only transcript check covered 109 files and 2,436 steps: 708 planner steps had input tokens, none had output tokens without input tokens, and five non-planner steps with tokens were checkpoints. The other non-message types were six checkpoints and seven system messages, not omitted tool-result types. Checkpoint usage is not exposed by the Phase 1 user/planner message reader. A fresh stock Wake 0.9.2 temporary index (2,316 sessions) was also readable as text, with the structure fallback logged once. No installed node or index was changed.

Phase 3 final measurements (2026-11-10, review of the last core round), counts and timings only. Read-only SQLite backups of one machine's Wake index and ACP databases: 5,785 local sessions and 91,580 messages, none later than its session's updated_at, which pure filters therefore use as each session's upper bound. LocalSearch/Combined with 5,907 published keys (299 ACP), limit 50 and the four-second peer budget. Cold: the backup files synced and evicted with POSIX_FADV_DONTNEED in the same process. Hot: the second rerun; the first rerun after a cold run cut by the budget is still partly cold. Two rounds each, ranges over both.

| Query | Cold ms | Hot ms | Returned hits | partial | Note categories |
| --- | ---: | ---: | --- | --- | --- |
| tool Bash | 568–660 | 301–313 | 50, all Wake | yes | missing structure (4 ACP sessions) |
| file store.go | 4002 | 568–569 | 1 | yes | time budget with examined-through, missing files (4 ACP sessions) |
| errors | 651–871 | 301–313 | 50, all Wake | yes | missing structure (4 ACP sessions) |
| error, by session | 3664–4003 | 815–822 | 785–797 in 50 groups | no | side coverage |
| error, tool Bash | 4004 | 691–864 | 50 | yes | side coverage, missing structure (4 ACP sessions) |

Every call returned without an error. Cold pure filters keep what they found: `file store.go` examined 3,241 of 5,785 sessions within the budget and kept its one hit, where the single sorted statement before had returned none. The side-only cutoff of `error, tool Bash` reports side coverage, not an exhausted budget. The structural partials come from four Antigravity sessions without transcripts, newest 2026-10-04; Wake alone had none. Grouped pure filters keep batches of eight sessions: with doubling, 2 of 40 grouped queries had stopped at the candidate limit with complete results. Deterministic tests cancel reads in a later session batch and during side scanning, skip one unreadable ACP session while retaining another, reject raw-error disclosure, remove contradictory completeness wording, exercise BUSY with an injected short wait and BEGIN EXCLUSIVE, assign a fixed file mtime to an empty ACP fixture, and fill ten groups from 24 sessions of 500 calls within the candidate budget. All temporary databases and probes were removed after measurement. No export was run.

The earlier review confirmed the schema-2 rollback chain and the cross-version protocol. That round added no protocol field and left every original protocol sample unchanged.

Agent evaluation (2026-11-10), counts only. Nine questions about the user's own earlier work, eight answered somewhere in past sessions and one about something that had not happened, went at the same time to three fresh sessions: Claude Code with the skill, Codex with the skill, and Claude Code with only a memory service, which keeps saved memories and the message text of past sessions but not call outputs. No answer was wrong, and each session said it found nothing for the ninth. With the skill, Claude Code answered seven fully and one with a minor detail missing, in 68 queries and 13 minutes; Codex did the same in 54 queries and 8 minutes. Memory alone answered five fully and three with a detail missing, in 65 queries and 12 minutes. The one fact that only the skill sessions reached was a list in a call's output; most other answers were in the memory service's text as well, and its memories tied later corrections to the earlier decisions. Both skill sessions missed half of an error message that only a call had printed because search did not yet cover call outputs at the time of that evaluation (bounded `calls[].output` search was subsequently added across Wake, Antigravity transcripts, copies, and archive nodes). The ninth question took one skill session 26 queries. One session that a memory pointed to had already been removed by its agent's 30-day retention (archive-node `gone` retention was subsequently added). No session used the material the questions were prepared from.

Not yet tried on a real machine: the firewall commands in the README's Windows section, removing a machine by deleting its key, and a machine that only has hand-trusted keys.

## What could come next

Roughly in the order that seems most useful. Historical Phase 1–3 design provenance is archived in [archive/structured-sessions.md](archive/structured-sessions.md); Wake's structure format 2 runs across the fleet and `--archive` retention is implemented.

1. **An MCP server for agents.** *(Done.)* `h8c mcp`, read-only over stdio via the local control socket, exposes `sessions`, `search` and `show` across all machines with untrusted-data instructions.
2. **A client inside an agent app.** An app can list sessions from the local node (`h8c sessions --json`, `control.sock`, or the page's API) instead of importing them project by project. Continuing a session remains outside `h8c` (see [FOCUS.md](../FOCUS.md)).
3. **Service installation (`h8c service install`).** *(GitHub Releases workflow and `h8c update` done, starting at `v0.2.1`.)* Automated multi-platform release builds and `h8c update` self-update are implemented. Remaining: `h8c service install` in place of the hand-written service files in [running-as-a-service.md](running-as-a-service.md).
4. **More of a session.** *(Bounded call output search and 64 KiB archive call cap done.)* Remaining: Wake still omits meta, compaction and thinking-only messages; default `/v1/sessions/messages` peer pulls without `?archive=1` retain the 4 KiB call clamp for Protocol 1 compatibility.
5. **Sessions that Wake on the host does not see**, such as those inside WSL or containers.
6. **Parked directions** (tracked in [FOCUS.md](../FOCUS.md#parked--explicit-non-goals--frozen-directions)): serving `h8c web` beyond loopback (needs its own authentication model), driving/continuing live agent execution across machines, and multi-user sharing with per-peer ACLs.

## Small things left open

- Deferred: side coverage at a shared timestamp. A cut thinking/full-input scan reports its last timestamp as searched, so unread messages of that same millisecond count as covered (on one machine 6,064 of 91,580 messages share a timestamp; a cut overstates by a few). Reporting the cutoff plus one millisecond would be exact.
- Deferred: a short-word body scan cut between loads states coverage through the last row read, including up to 127 matches not yet loaded.
- Deferred: a Wake index without its trigram table now gives the fixed source note, so the advice to rebuild the Wake index is lost; a typed configuration error could carry that advice without the raw error text.
- Deferred ACP two-step “no calls” declarations: only two of four observed cases could support that declaration, and the rule would be empirical. Wait for documented ACP format semantics.
- Export generations restart at 0 after store loss, so a previously renumbered session can overwrite old generation-0 collector rows; Wake also omits Claude Code inputs queued while the agent is busy (six messages across four devices in a one-week lifelog comparison). See [design/02-sources-and-store.md#known-limits](design/02-sources-and-store.md#known-limits).
- Search covers message text, thinking, call inputs and bounded call outputs (4 KiB on direct peer copies, up to 64 KiB on archive-pushed copies and archive reads, Wake's parse cap locally); longer tool outputs beyond those cuts are read with `h8c show` around a related message. A hit carries no role, and sessions that restate others, such as delegation results and digests, rank with the originals; a search cannot leave a session out. Terms are substrings, so a short number also matches inside longer ones.
- `h8c sessions` has no `--until`, and its `updated_at` is RFC 3339 where grouped search gives Unix milliseconds.
- A home directory copied to a new machine makes both machines list the same keys: their hits come in pairs, and a key given without a node is ambiguous until one copy is gone.
- A new node refuses peers for the few seconds before its first roster fetch finishes; they log one line and recover on the next round.
- Whether Windows needs the UDP 5353 firewall rule for mDNS has not been checked.
- On macOS every new ad-hoc `h8c` or `wake-cli` binary asks again for access to Documents, because an ad-hoc signature changes with each build. Official `h8c` release archives are pre-signed with a consistent certificate and identifier (`io.github.hebi8.h8c`) verified by `h8c update` without a local signing key; self-built `h8c` binaries and `wake-cli` still need local signing to keep the grant across updates; see [running-as-a-service.md](running-as-a-service.md#macos-launch-agent).
- On archive nodes and on light nodes with `--copy-cache-mb 0`, cached copies are not evicted by size (light nodes default to a 256 MiB LRU cache).
- The link from `h8c web` stays in the browser's history, and there is no way to log a browser out short of deleting `web.token`.
- The ACP adapter depends on an undocumented protobuf/SQLite format; unreadable individual files retain their last successful metadata, or are skipped if never read successfully. Native titles and non-text steps are not reconstructed.
- The Wake adapter supports stock v0.9.2/v0.10.2 and optional fork structure formats 1 and 2. A row-count mismatch falls back to text; the fork currently does not repair that mismatch unless another stale-stamp condition triggers reparsing. A CLI-only installation has no full-retry entrypoint for a transient structure failure. A newer Wake may change its index; its last successful list then stays while ACP updates. Without a successful Wake listing, the local listing fails and the adapter needs a look.
- An answer `around` a message always holds that message. When it and the one before it are too large to be sent together, the page cannot go back past them and offers to read the session from its start instead; a window that ends before its message would close this.
- Reading the roster uses GitHub's allowance for requests without a token, 60 an hour per public address, shared by every machine behind the same router. A node uses 2 an hour (at 1-hour polling) and backs off until GitHub's reset header on 403/429 responses.

The complete list by layer starts at [design/04-surfaces-and-update.md#known-limits](design/04-surfaces-and-update.md#known-limits).
