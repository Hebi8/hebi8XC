# `internal/sessions` Domain Guide

Engineering reference for `internal/sessions`, `internal/sessions/wake`, and `internal/sessions/antigravity`. For normative specs see [docs/design/02-sources-and-store.md](../../docs/design/02-sources-and-store.md) and [docs/design/03-archive-and-search.md](../../docs/design/03-archive-and-search.md); for repo-wide rules see [AGENTS.md](../../AGENTS.md) and [FOCUS.md](../../FOCUS.md).

## Subdomain File Map

| Subdomain | Files |
| --- | --- |
| **Sources & ingestion** | `combined.go` (`meta['legacy_wake_antigravity']` ownership split), `wake/` (`wake.go`, `structure.go`, `search.go`), `antigravity/` (`antigravity.go`, `proto.go`, `transcript.go`), `webchat_{types,validate,merge,store,summarize,http}.go`, `tool_files.go` |
| **Feed & Schema 3 store** | `sessions.go`, `store.go`, `store_feed.go`, `store_copies.go`, `chunks.go`, `migrate_v3.go`, `copy_structure.go`, `copy_reconcile.go`, `copy_evict.go` |
| **Peer sync & HTTP** | `service.go`, `service_feed.go`, `service_read.go`, `http.go` |
| **Search & `Around`** | `search.go`, `search_store.go`, `search_service.go` |
| **Archive mesh & `forget`** | `archive_store.go`, `archive_relay_store.go`, `archive_lookup_store.go`, `archive_forget_store.go`, `archive_push_store.go`, `archive_service.go`, `archive_push_accept.go`, `archive_push_client.go` |
| **Local export** | `export.go` |

## Schema 3 Generation (`gen`) Partitioning

`sessions.db` (`meta.schema = "3"`, `meta.archive_schema = "4"`) partitions `message_chunks`, `chunk_index`, `chunk_fts`, and `search_files` strictly by `gen`:

- **`gen = 0`**: Authoritative local `webchat:*` chunks (paired with zero-payload `webchat_turns`). Never touched by copy cleanup, epoch replacement, or `--copy-cache-mb` LRU eviction; deleted only on explicit `h8c forget` / purge.
- **`gen >= 1`**: Cached remote or archive copies. Monotonically incremented on full copy replacement (`gen+1`).
- **`gen < 0` (`-have_gen`)**: Uncommitted multi-page append-delta push staging chunks. Atomically promoted and boundary-coalesced into `have_gen` on `done`, or dropped under `tryLockEvict` on draft expiry/eviction.

## Single-Marshal Write Pipeline & Wire Fidelity

- All four copy write paths (`fetchCopy`, `fetchCopyFromArchive`, and `AcceptPushMessages` full and append-delta) MUST route through `copyIngester` + `finalizeCopyInTx` so every kept message is marshaled once for byte accounting, deterministic rolling `prefix_hash`, chunk splitting (32 msgs / 96 KiB; tail coalesce < 16 / 48 KiB), and zlib compression.
- Default peer `GET /v1/sessions/messages` uses 4 KiB per call / 512 KiB per message wire truncation (`content.fidelity = 0`). Archive pulls (`?archive=1`), `/v1/archive/messages`, and `/v1/archive/push/messages` use 64 KiB / 2 MiB (`content.fidelity = 1`, byte-identical `prefix_hash`).
- Completeness outranks fidelity and structure at the same `(epoch, rev)`; `copy_reconcile.go` guards existing structured copies against transient source degradation (stale Wake side tables or format-2 -> format-1 rollbacks).

## Concurrency, Snapshots & Retention Discipline

- **Read-only WAL snapshots**: Dedicated search connections open with `mode=ro` (NEVER `immutable=1` on a live WAL database) so coverage checks and chunk selection read one consistent snapshot without blocking writers.
- **Locking & I/O discipline**: Never hold `s.mu`, SQLite transactions, or DB connections across network I/O, and never hold per-key `copyLock` across separate inbound `POST /v1/archive/push/messages` requests (each push page acquires and releases `lockCopy` locally). Conversely, `s.pulling` intentionally serializes feed sync (`Pull`, `PullArchive`, `AcceptPushSessions`), while per-key `lockCopy` / `lockCopyForRead` serializes single-session copy builds (`mirrorOne`, `backfillOne`, `fetchCopy`, `fetchCopyFromArchive`) and coordinates with `tryLockEvict` so LRU eviction never deletes a copy while a read, `Around`, or fetch is in flight.
- **`gone` vs `purged`**: `gone = 1` preserves 30-day expired sessions on archive nodes (and in `archived_self` on origins) without re-emitting them on `/v1/sessions` or export. `purged = 1` (`h8c forget` / `/v1/sessions/purged`) permanently wipes copies/metadata everywhere, suppresses `SetLocal` re-import, and notifies downstream consumers (`hebi8-spine`).
- **Source ownership & stability**: Freeze pre-existing local Wake `antigravity:*` keys once in `meta['legacy_wake_antigravity']`; never let Wake silently re-claim CLI-owned `antigravity:<id>` keys if a CLI DB disappears.

## Canonical Test Harnesses & Entrypoints

Reuse the package harnesses instead of hand-rolling SQLite schemas, fake HTTP servers, or per-test mock sources:

- **`internal/sessions/harness_test.go`**: In-memory `newSource()` (`memSource` with `put`, `putText`, `putStructured`, `add`, `addText`, `addStructured`, `remove`), in-process multi-node mesh `newNetwork(t)` (`machine`, `archive`, `pair(t)`, `sync`, `list`, `readAll`, `hasCopy`, `resetEpoch`, `rebuildDB`), direct Schema 3 copy seeding (`seedCopy`), budget overrides (`limits`), and structured log capture (`logCollector`).
- **`internal/sessions/wake/waketest`**: `waketest.New(t, dir)` (`Put`, `Append`, `Delete`, `Structure`, `SealStructure`, `StructureV1`) builds a live WAL-mode Wake SQLite index. Never run `wake-cli` or open a real Wake database in tests.
- **`internal/sessions/antigravity/acptest`**: `acptest.New(t, dir, id)` (`CWD`, `Bytes`, `Int`) builds synthetic Antigravity ACP databases and protobuf step fixtures.
