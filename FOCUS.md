# FOCUS

`hebi8XC` (`github.com/Hebi8/hebi8XC`, single binary `h8c`, pure Go `CGO_ENABLED=0`, Apache-2.0) is a decentralized, peer-to-peer raw session and immutable transcript archive substrate for one user's machines. It serves CLI users, a read-only local browser UI, AI agents (`h8c mcp`), standalone capture sidecars (such as `Hebi8/h8c-webchat` over `control.sock`), and downstream continuity consumers (such as `Hebi8/hebi8-spine` over `control.sock` and `h8c://` anchors) with zero central server, zero LLM calls, and zero subjective summarization.

## Now — Immutable Transcript & Cross-Node Archive Substrate

- **High-fidelity multi-source local ingestion**: Wake (+ fork Format 1/2 side tables with incremental snapshot caching), native Antigravity CLI and legacy Antigravity ACP SQLite + transcript readers, and `control.sock` `webchat:*` snapshots (fed by standalone `Hebi8/h8c-webchat`) unified into Schema 3 compressed `message_chunks` + 3-byte UTF-8 gram `chunk_fts`.
- **Resilient peer & archive mesh**: `--archive` 64 KiB eager mirroring, one-way firewall outbound append-delta push over mTLS, dual-archive one-hop idempotent convergence, and 30-day `gone` retention kept strictly separate from explicit `h8c forget` `purged` tombstones.
- **Fast, honest bounded search & anchor jumps**: Federated `search` across live peers, archive relays, and LRU cached copies with explicit `partial` vs `scanned_since` coverage accounting, paired with bounded `Around` anchor window jumps (`h8c://<node>/<session_key>[@r<rev>]#id<msg_id>`).

## Keep — Hard Invariants (Maintain, Never Regress)

- **Rolling-upgrade Protocol 1 wire compatibility**: Nodes update one at a time; never edit `internal/node/testdata/protocol-v1*`. Within a protocol version, only additive optional fields and optional routes with graceful fallback are allowed.
- **Strict trust & secret isolation**: Discovery (`mdns`, `tailscale`, `remembered`, `static`, `inbound`) carries zero trust; every peer call requires per-request mutual TLS 1.3 roster verification (`roster.GitHub` keyless polling or `roster.File`). GitHub login/refresh tokens are never persisted to disk or logged, and no secret (GitHub token, local mode-600 `node.key`, or local mode-600 `web.token`) is ever logged, put in a discovery announcement, or transmitted to a peer.
- **Stable local contracts & single-user resource budgets**: Keep `control.sock` read (`GET /v1/sessions`, `/v1/sessions/messages`, `/v1/sessions/purged`), `webchat` (`POST /v1/sessions/webchat`, `POST /v1/sessions/forget`), and local export contracts stable, deterministic, and bounded; never block local reads on network stalls.

## Parked — Explicit Non-Goals / Frozen Directions

- **Multi-user / multi-tenant sharing and per-peer ACLs**: Every node in a roster belongs to the same person and is trusted equally.
- **Driving or continuing live agent execution across machines**: `h8c` reads and archives what agents wrote; live orchestration and task handoff belong to upper layers.
- **Exposing `h8c web` beyond loopback or embedding LLMs**: `h8c web` stays strictly on local loopback (`127.0.0.1`, `localhost`, `[::1]`) unless a separate authentication model is designed; `h8c` never runs LLM summarization or interpretation over transcripts.

## Conflict Precedence

When guidance conflicts, higher layers win:

1. [FOCUS.md](FOCUS.md) (product boundary & invariants)
2. [AGENTS.md](AGENTS.md) & domain [internal/sessions/AGENTS.md](internal/sessions/AGENTS.md) (engineering rules & package contracts)
3. [docs/design/README.md](docs/design/README.md) (`docs/design/01`–`04`, normative behavioral specifications)
4. [docs/roadmap.md](docs/roadmap.md) (current status & open work)
5. [docs/archive/structured-sessions.md](docs/archive/structured-sessions.md) (historical provenance only; superseded where newer specs diverge)
