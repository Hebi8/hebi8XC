# Design

hebi8XC connects the machines of one user. Each machine runs a node (`h8c`). There is no hub and no central server: nodes find each other, prove they belong to the same user, connect pairwise over mutual TLS 1.3, and share the AI coding agent sessions of every machine.

This directory holds the normative design specification, split into four layers matching the architecture below. For product scope and non-goals see [FOCUS.md](../../FOCUS.md).

## Architecture

```mermaid
flowchart TB
    subgraph L4["Layer 4: Surfaces & Lifecycle"]
        CLI["h8c CLI (sessions / search / show / forget / export)"]
        WEB["h8c web (127.0.0.1:4893 read-only UI)"]
        MCP["h8c mcp (stdio JSON-RPC 2.0)"]
        UPD["h8c update (GitHub Releases & OS service restart)"]
        CTRL["control.sock (private Unix socket)"]
        CLI --> CTRL
        WEB --> CTRL
        MCP --> CTRL
    end

    subgraph L3["Layer 3: Archive & Search"]
        ARCH["Archive Mesh (--archive mirror, outbound push, dual-archive sync)"]
        SRCH["Federated Search & Around (live / archive / copies, partial vs scanned_since)"]
        FRGT["Retention (gone) vs Purge (h8c forget)"]
    end

    subgraph L2["Layer 2: Sources & Store"]
        WAKE["Wake index (read-only + Format 1/2)"]
        AGY["Antigravity CLI & legacy ACP (SQLite + transcripts)"]
        WCH["Local webchat (POST /v1/sessions/webchat from h8c-webchat)"]
        COMB["sessions.Combined (ownership split & feed diff)"]
        DB["sessions.db (Schema 3 WAL: message_chunks, chunk_fts, search_files, export_log)"]
        WAKE --> COMB
        AGY --> COMB
        WCH --> COMB
        COMB --> DB
    end

    subgraph L1["Layer 1: Mesh & Trust"]
        DISC["Discovery (mdns, tailscale, remembered, static, inbound)"]
        ID["Identity (node.json, node.key)"]
        ROST["Roster (roster.GitHub keyless polling + roster.File)"]
        LINK["internal/link (mTLS 1.3 peer HTTP, Protocol 1)"]
        PEERS["peers.Table (peers.json, backoff, ReachableAddr)"]
        DISC --> PEERS
        ID --> LINK
        ROST --> LINK
        PEERS --> LINK
    end

    CTRL --> SRCH
    CTRL --> ARCH
    CTRL --> DB
    SRCH --> COMB
    SRCH --> DB
    SRCH --> LINK
    ARCH --> DB
    ARCH --> LINK
    FRGT --> DB
    FRGT --> LINK
```

## Document map

| Document | Scope |
| --- | --- |
| [01-mesh-and-trust.md](01-mesh-and-trust.md) | Untrusted discovery sources, node identity, local & GitHub SSH signing-key roster, mTLS 1.3 peer transport, Protocol 1 compatibility, and `peers.json` reachability tracking |
| [02-sources-and-store.md](02-sources-and-store.md) | Wake, native Antigravity CLI/ACP, and local `webchat` ingestion, feed revisions/epochs, peer wire routes and truncation, copy cache/LRU eviction, Schema 3 `sessions.db` storage, usage/files/structure declarations, and local export |
| [03-archive-and-search.md](03-archive-and-search.md) | Archive nodes (`--archive`), eager mirroring, outbound append-delta push, `gone` retention vs `h8c forget`, dual-archive convergence, control query routes & `H8c-Error`, and federated search & `Around` anchors |
| [04-surfaces-and-update.md](04-surfaces-and-update.md) | `control.sock` & lock file, local read-only web UI security & `websmoke`, `h8c mcp` stdio server, release workflow & `h8c update`, and consolidated known limits |
| [../github-roster.md](../github-roster.md) | Verified GitHub App device flow, permissions, and SSH signing key API facts |
| [../running-as-a-service.md](../running-as-a-service.md) | Running `h8c up` under systemd, macOS launchd, and Windows Task Scheduler |
| [../roadmap.md](../roadmap.md) | Current capabilities, real-fleet measurements, open items, and future directions |
| [../skill/h8c/SKILL.md](../skill/h8c/SKILL.md) | Agent usage guide for `h8c` MCP tools, CLI search/show, and provenance anchor jumps |
| [../archive/structured-sessions.md](../archive/structured-sessions.md) | Historical 2026-11-02 structured-sessions proposal (preserved for provenance only) |

## Companion ecosystem boundaries

`hebi8XC` stays a self-contained transcript archive substrate. Companion repositories integrate exclusively through documented local wire contracts—never by importing internal packages or sharing SQLite files:

| Companion | Role | Local Wire Seam |
| --- | --- | --- |
| `Hebi8/h8c-webchat` (`127.0.0.1:17890`) | Standalone zero-UI browser-capture sidecar | Writes `webchat:*` snapshots and explicit purges to `h8c` `control.sock` via `POST /v1/sessions/webchat` and `POST /v1/sessions/forget` |
| `Hebi8/hebi8-spine` (`h8s` & `Spine.app` `127.0.0.1:17880`) | Downstream continuity ledger and desktop workbench | Reads `h8c` `control.sock` via `GET /v1/sessions`, `GET /v1/sessions/messages`, and `GET /v1/sessions/purged`, and resolves `h8c://<node>/<session_key>[@r<rev>]#id<msg_id>` provenance anchors |

## Data directory

`--data-dir`, default `hebi8xc` under `os.UserConfigDir()`: `~/.config/hebi8xc` on Linux, `~/Library/Application Support/hebi8xc` on macOS, `%AppData%\hebi8xc` on Windows. Every command except `h8c peers` sets the directory to mode 700 every time, also when it already existed.

| File | Content |
| --- | --- |
| `node.json`, `node.key` | Identity |
| `trusted_keys` | Local roster |
| `account.json` | GitHub account the node is logged in to: id and login |
| `github_keys.json` | Cache of the GitHub roster |
| `peers.json` | Node list |
| `sessions.db` | Session feed of this node, copies of the others' feeds, cached messages and local export snapshots/baselines (SQLite, mode 600) |
| `web.token` | What opens the web interface (mode 600) |
| `control.sock` | Control socket, while the node runs |
| `lock` | Held by the running node |
