# Sessions, Local Sources, Storage, and Export

Part of the [hebi8XC Design](README.md). This document specifies local session ingestion (Wake, Antigravity CLI/ACP, local `webchat`), the session feed, peer session routes and wire bounds, copy caching and LRU eviction, Schema 3 `sessions.db` storage, usage/files/structure declarations, and local export.

## Sessions

Every node makes the agent sessions of its machine visible to the others, and any node answers for the whole network: which sessions there are, and what is in one. What a node has read from another it keeps, so a machine that is switched off still shows its sessions, and those that were read before can still be read.

```
agent session files -> Wake index -> feed of this node --link--> copy on each peer
                        (wake.db)     (sessions.db)               (its sessions.db)
                                                                        |
h8c sessions / h8c show --control socket--> node: own feed + copies + cached messages
```

## The index of a machine

[Wake](https://github.com/iAmCorey/Wake) parses session files for some twenty agents and keeps the result in a SQLite database. `internal/sessions/wake` reads it:

- It opens the database read-only, with a busy timeout, the way Wake's own side tools do. A reader does not block Wake's writes. It never changes the journal mode and never writes.
- The database is Wake's internal format. Everything that depends on it is in that one package, checked against Wake v0.9.2 and v0.10.2. Before reading, it checks that the tables and columns it uses exist. If not, it reports that it cannot make out the structure of the index, and Wake's last successful list is kept while ACP can still update. If Wake has never been read successfully, the local listing fails; other machines' sessions are still listed. It looks again every round, so a later repair is picked up.
- Sessions that Wake mirrored from other hosts (`host` not empty) are left out. They belong to another machine.
- The fork's optional format-1 side tables add calls, thinking, model and full text. Format 2 additionally reads nullable per-message usage from `message_extras` and file arguments from `tool_files`; format 1 remains readable. They are read in the same SQLite snapshot as the indexed rows. Structure is used only when the session's structure stamp matches its file size, modification time, FTS format and actual message-row count. Missing or unknown structure is logged once per index; stale structure once per session, and both show indexed text only. The structure stamp joins the feed fingerprint, so a backfill or a change beyond the indexed text moves the revision. `Index.Sessions` caches the last listing and per-session structure/usage/file metadata: an unchanged database (`wake.db`/`-wal` file stamps, `PRAGMA data_version`, `PRAGMA schema_version` and format markers) returns a cloned snapshot immediately, and when the database changes only new or modified sessions query `tool_calls`, `message_extras` and `tool_files` by `session_key`.
- What it reads of a session: key (`<agent>:<id>`), agent, title, project name and path, branch, model, creation and update time, message count, parent session, whether an agent spawned it, whether it is archived. Of a message: Wake's text for it, role, time, number, side thread. This is the text Wake indexes, not a rendering of the session file.

Where `wake-cli` is found, on PATH or through `--wake-cli`, the node runs `wake-cli refresh` every 2 minutes, and `wake-cli index` first if there is no index. While the Wake app runs, both commands leave the index alone and succeed, because the app keeps it current. A `refresh` that takes more than 2 minutes, or an `index` that takes more than 10, is stopped; the round goes on with the index as it is and with the peers. Without `wake-cli` an existing index is read as it is. The index is taken from Wake's default location unless `--wake-db` names another, and it does not have to exist when the node starts: it is looked for every round.

`internal/sessions/antigravity` reads both Antigravity CLI (`~/.gemini/antigravity-cli/conversations/*.db`, override `--cli-dir`) and legacy Antigravity ACP (`~/.gemini/antigravity-acp/conversations/*.db`, override `--acp-dir`) directly. Each database is opened read-only with a busy timeout and one read transaction, including committed WAL data, and never changes journal mode. A missing directory is optional before its first successful listing. Session metadata is cached by filename and the sizes and modification times of the database, its WAL, any `.meta` file and the optional adjacent brain transcripts (`transcript_full.jsonl` and fallback `transcript.jsonl`). Unchanged files reuse their cached metadata without reopening SQLite. A failed read keeps the last successful metadata and stamp so the file is retried next round; a never-readable file is skipped. Only a file absent from a successful directory listing is removed. Empty databases with the expected tables are listed as empty sessions. If both timestamps remain zero after reading trajectory metadata and steps, CreatedAt and UpdatedAt use the database file modification time; an empty session therefore does not export as a 1970 event merely because its trajectory has not started.

The protobuf fields were verified against the descriptors and historical replay in `agy_acp_server.par` v1.0.0 (`92521fc3cbd964bd`) and against live Antigravity CLI databases:

- `steps.step_type` 14 is user input; `step_payload` field 19.2 is `user_response`.
- Type 15 is the planner's response; field 20.8 (`modified_response`) takes precedence over 20.1 (`response`), as in ACP's replay. With a transcript, a tool-only response is an empty-text message that hosts its calls; without one it is skipped. Thinking, tools and attachments are not message text.
- `steps.metadata` field 1 is creation time, field 8 completion time; both are protobuf timestamps (seconds 1, nanoseconds 2). Session times span the steps, also using `trajectory_metadata_blob.data` field 2 when it provides creation time. For Antigravity CLI (which has no `.meta` file), workspace `file://` URIs, git root and branch come from a forward scan of repeated field 1 (`1.1`, `1.2`, `1.4`) and repeated string field 7 in `trajectory_metadata_blob` (`id = 'main'`); ACP continues to read `cwd` from the adjacent `.meta` file.
- `steps.metadata` field 24.8 is `ModelInfo.model_name`; the last available name is used. Numeric model enums are not guessed into names. No title is stored in the inspected tables: the first user message supplies a title, with whitespace collapsed to one line and cut at 80 Unicode characters. Without a user message it stays empty.

The optional sibling `brain/<id>/.system_generated/logs/transcript_full.jsonl` (preferred for Antigravity CLI, falling back to `transcript.jsonl`) contributes untruncated calls, results, errors, thinking, explicit file operations (covering both CLI tool names such as `read_file`, `write_file`, `edit_file` and ACP tool names) and per-step usage, joined by step index. Result records carry no call id, so results follow the pending calls in order within a planner step. Text still comes from the database where available. A missing or empty transcript gives text only. A malformed transcript line is skipped without hiding the database session or its text.

Message IDs are `idx + 1` so the zero-based first step is above the initial cursor 0; `seq` remains the original step index. Protobuf fields are read through bounded SQLite blob slices, skipping unknown fields by their length. A page stops at the item or JSON budget, and local structured text is read whole; peer text is cut at `MaxText` Unicode characters. Main database and WAL modification stamps invalidate cached copies even when an in-progress response changes without a new step.

The rest of the module only sees `sessions.Source`: list local sessions and read one. `sessions.Combined` merges Wake, Antigravity CLI, Antigravity ACP and local webchat (`WebIndex`). To keep existing downstream message-ID anchors and export baselines stable on upgrade, local `antigravity:*` keys already present in `sessions.db` (including `deleted = 1` tombstones) are frozen once before the first local refresh into `meta['legacy_wake_antigravity']` and remain owned by Wake; all other `antigravity:<id>` keys are owned permanently by the native CLI reader (`agent: antigravity`, never falling back to Wake if the CLI database is absent or deleted). ACP keys remain `antigravity-acp:<id>` and supersede overlapping legacy Wake `antigravity:<id>` entries (never force-deleting an uncovered CLI-owned key; when both are readable, ACP wins). Both listing and `Combined.Search` partition `LocalSessions` and `AllowedKeys` by this exact ownership split before querying each source. Titles and paths are never used to deduplicate. Reads route deterministically by ownership even before the first listing. Each source keeps its last successful list independently: a failed source retains that list while other sources update. Before a source has succeeded, `ErrNoIndex` is optional, but any other error still fails the whole listing.

### Local webchat ingestion

When `--webchat` is enabled (the default), `POST /v1/sessions/webchat` on `control.sock` only (never on peer or web routes) accepts full snapshots of `webchat:*` sessions with optional `artifacts` (`WebArtifact`). Authoritative local webchat messages are stored directly in Schema 3's `message_chunks` (`gen = 0`), `chunk_index`, `chunk_fts` and `search_files` alongside a lightweight zero-payload `webchat_turns` table that tracks per-turn hashes for stable merging and renumbering (migrating and dropping the legacy uncompressed `webchat_messages` table automatically on open). Local webchat sessions carry `structure_level = 2`, extract explicit file operations from tool calls into session `files` and `search_files`, reuse the store's `chunk_fts`/`search_files` search engine without fake `content`/`copy_meta` rows, and apply single-tier deterministic `Artifacts` clamping (64 KiB per artifact content, 256 KiB total artifacts JSON budget per message, with optional `truncated` on artifacts and `artifacts_dropped` on messages) across both peer wire and archive paths.

## The feed

Wake's index has no counter that says what changed since when; a session can change in ways its update time does not show, and old sessions can appear late. So the node keeps its own record: the **feed**, in `sessions.db` in the data directory. Every minute it compares the index with the feed. A session that is new or different gets the next **revision** number; one that is gone keeps its key and gets a revision too, as a mark that it was deleted. An index that cannot be read changes nothing: it is not an index without sessions.

A peer reads the feed with a cursor: "everything above revision N". It therefore gets every change once, deletions included, and nothing has to be compared or guessed. The feed has an **epoch**, a random id made with the store (`meta.epoch`, with additive `meta.feed_epoch` rotatable independently when an origin must advance its feed epoch without resetting local export). A node whose store was lost starts a new feed; its peers see the new epoch, drop what they had from it and read from the start. That is the only time a feed is read again in full.

## Between nodes

Two routes on the peer link, so only roster members reach them:

| Route | Answer |
| --- | --- |
| `GET /v1/sessions?after=REV&limit=N` | `{epoch, changes: [{rev, deleted, key, agent, title, ...}], more}`, in order of revision |
| `GET /v1/sessions/messages?key=KEY&after=ID&limit=N` | `{epoch, rev, messages: [{id, seq, role, time, text, sidechain, truncated}], more}`, in order |

- Message pages optionally carry `format: 1`, `structure_level`, `archive_fidelity: true` and `unchanged: true`. Messages optionally carry `kind`, `thinking`, `calls`, `usage` and `model`; session entries add `app`, `reader`, call/error counts, `tokens` and `files` when known. Calls additionally carry optional `files: [{path, op}]`, where `op` is `change`, `delete` or `read`. Old readers ignore them. By default, call input and output are each cut at 4 KiB on the wire and marked `truncated`, thinking at 32 KiB, and calls at 512 KiB of JSON per message, with `calls_dropped` reporting omitted calls. When an archive node passes optional `?archive=1` to `GET /v1/sessions/messages`, upgraded peers apply archive call fidelity (`ArchiveCallBytes = 64 KiB`, `ArchiveCallsBudget = 2 MiB`) and set `archive_fidelity: true`; when `?archive=1&if_last_id=N&if_prefix_hash=HEX` matches the full 64 KiB session end-to-end, the peer returns `{..., archive_fidelity: true, unchanged: true, messages: []}` so mirror upgrades promote `content.fidelity` in place with zero chunk writes. Older Protocol 1 peers ignore these parameters and omit `archive_fidelity` / `unchanged`. Local reads keep the source text and structure.
- An answer holds at most 500 items and about 1 MiB of JSON, whichever comes first, but always one item. Message text is cut at 200 000 characters and marked. The reader accepts answers up to 8 MiB.
- Source readers load full local messages while filling a page; the peer handler applies wire truncation afterwards. A large message can therefore occupy more memory than its transmitted form.
- Only sessions in the feed can be read. A key is a value in a query, never part of a path or of SQL.
- The reader checks that the answer came from the key the peer is known by. An address can pass from one node to another.

Every minute, and as soon as a peer becomes reachable, a node reads what is new in the feed of each peer that is online at a known address, and applies it to its copy: changed sessions are replaced, deleted ones removed together with their cached messages. A feed that does not move forward, or lists more than 200 000 sessions, is refused.

## Reading and the cache

A session of this machine is read straight from the index. A session of another node is read from a copy in `sessions.db`:

- The first time, the node fetches the whole session from its machine, page by page, and stores it. Later readings use the copy.
- The first schema migration republishes local entries once and resets remote feed cursors to replay metadata without dropping copies from the same epoch. Copies record the page format, with existing copies at format 0. An online node probes an older-format copy on reading; a probe that finds no newer structure is remembered for that session and revision. An offline copy retains its format and text. A copy spanning a revision change keeps the first revision and the lowest page format so later readings can refresh it.
- The copy records the revision it was made from. When the feed shows a newer revision, the next reading fetches the session again. The new copy replaces the old one only when it has been fetched to the end; if the fetch fails, the old copy is shown and marked as out of date.
- One copy of a session is made at a time. A second reader waits for the first one's copy and uses it. Whatever is fetched for a copy that is then not used is removed again.
- A copy belongs to the feed it was made from. If the node starts a new feed while a copy is being made, revisions mean something else: the copy is dropped, and the reader is asked to try again.
- When the other node is offline, the copy is shown with the time it was made. A session that was never read has no copy, and the reader is told so.
- A copy stops at 256 MiB, counted in whole messages, or after 2000 answers, and is then marked as not reaching the end. Such a copy is used as it is until the session changes.

On a non-archive (light) node, `--copy-cache-mb` (default 256 MiB; `0` disables size eviction) caps the total bytes of cached peer message copies in `sessions.db`. `copy_meta` tracks each copy's actual stored bytes across `message_chunks`, `chunk_index`/`chunk_fts` and `search_files` together with its last read time; least-recently-read copies are evicted after reads and at the end of a round while skipping copies currently being fetched or read and keeping the copy just read. Feed rows and local export tables are never evicted.

## Schema 3 storage

`sessions.db` runs in WAL mode (`journal_mode=WAL`, `synchronous=NORMAL`) at Schema 3 (`meta.schema = "3"`, `meta.archive_schema = "4"`). Cached messages (at `gen >= 1`, with staging at `gen < 0`) and authoritative local `webchat:*` sessions (at `gen = 0`, paired with zero-payload `webchat_turns`) are stored as immutable `compress/zlib` JSON chunks in `message_chunks` (sealed at 32 messages or 96 KiB raw JSON, coalescing a tail chunk below 16 messages and 48 KiB on append) alongside compact `chunk_index` metadata, a contentless `detail='none'` FTS5 inverted 3-byte UTF-8 gram index (`chunk_fts`, `contentless_delete=1`, `tokenize='ascii'`) and `search_files` (replacing the uncompressed `messages` and `webchat_messages` tables, `search_docs` and `search_fts`). Copy cleanup queries exclude `gen = 0`, while explicit purge deletes both `webchat_turns` and `gen = 0` chunks. `content` records `last_id`, `msg_count`, `fidelity` and deterministic rolling `prefix_hash` for append-delta push.

All four copy write paths (`fetchCopy`, `fetchCopyFromArchive`, and `AcceptPushMessages` full and append-delta) share a single streaming ingester (`copyIngester`, marshaling each kept message once for size accounting, rolling prefix hashing, chunk splitting and zlib encoding) and one atomic commit path (`finalizeCopyInTx`).

Upgrading a Schema 1/2 store builds a sibling database `sessions.db.v3.tmp` in the data directory with `PRAGMA temp_store = MEMORY` (never using `/tmp`), streams all active copies into compressed chunks, compacts `chunk_fts` via `optimize`, verifies `PRAGMA quick_check`, fsyncs the migrated file and verifies `PRAGMA wal_checkpoint(TRUNCATE)` on the old store before swapping it atomically into place while preserving `meta.epoch`, `meta.feed_epoch`, archive state, `copy_structure` and all local `export_*` tables including `sqlite_sequence`. Upgrading to `archive_schema = "4"` drops the obsolete `copy_meta_insert`/`copy_meta_update` self-deleting triggers while keeping `copy_meta_delete`, `copy_structure_*`, `session_state_archive_rev_*`, `sessions_purged_*`, `node_direct_epoch_update`, and local export (`export_*`) intact.

## Usage and files

All new fields are optional additions to protocol 1. Missing usage means unknown, not zero. With per-message usage, session `tokens` sums `input`, `output`, `cache_read` and `cache_write` separately across those messages. Without it, Wake's known `tokens_used` becomes `tokens: {"total": N}`; without either source the field is absent. Four NULL usage columns mean no message usage. Message usage retains the existing numeric categories; session totals preserve source nullability separately. A category whose values are all unknown is omitted from `tokens`, including cache-write usage absent from ACP and some Wake adapters. A known zero remains zero.

A call's `files` lists explicit file arguments, including reads and failed calls. Session `files` contains at most the first 500 distinct paths in non-error calls with `op: change` or `delete`. Empty output does not imply failure. Empty `files` is omitted: when `tool_calls` is present, no `files` means no changed file was identified. Wake resolves relative paths using the session cwd; when no cwd is available it retains the path. ACP follows the same rule for the observed file tools: `client_create_file` and `client_edit_file` (`target_file`), `write_to_file` and `replace_file_content` (`TargetFile`), `client_view_file` (`absolute_path`) and `view_file` (`AbsolutePath` or `absolute_path`). ACP decodes file argument values that themselves contain a JSON-encoded string before resolving the path. Shell commands are not interpreted as file operations.

The format marker and structure freshness stamp participate in the session fingerprint. A format-1 to format-2 upgrade and a later successful backfill move the feed revision even when the indexed message text is unchanged. Schema 2 also republishes local metadata once and replays remote metadata while retaining cached copies. `h8c sessions --json` and `h8c show --json` retain these fields; plain `h8c show` prints session totals and paths, and file operations beneath each call.

## Structure declarations on message pages

Peer message pages optionally carry `structure_level`: 0 means text-only, 1 means calls/kinds/thinking, and 2 means file-record support (where the source records explicit file operations). Absence is unknown. This is independent of the existing format field; format 1 alone does not establish file coverage. A page takes the lowest reliable level of its non-user messages, using session metadata when there are only user messages. Missing user transcript annotations do not lower call/file capability. Across pages, the copy retains the minimum level; any absent declaration makes it unknown.

The `copy_structure` table binds the declaration to node/key/generation/revision, and content insert/update/delete triggers invalidate it until the writer records the updated declaration in the same transaction. Reading an old online copy probes for the new field and refreshes it when available; a peer without it is probed once per session revision. Control/web Reading answers expose the same optional structure_level. Existing protocol samples are unchanged; new samples sit beside them.

## Local export

`GET /v1/sessions/export?epoch=E&after=N&limit=N&ack=N&since=W` exists only on the private control socket. It is not registered on the peer server or the web server. The CLI equivalent is `h8c export --epoch E --after N --since W [--ack N] [--limit N] --json`. `since` is an absolute Unix millisecond timestamp, not a rolling duration. It is optional; omitting it on the first request includes all local sessions.

The first request saves its watermark and the maximum local feed revision (`initial_rev`) in `sessions.db`. Unscanned sessions at or below that revision whose `updated_at` is before W get a baseline but no snapshots. This cutoff survives failures and restarts. After reading an initially excluded session, a message timestamp at or after W makes it eligible immediately: the source may have advanced beyond the feed snapshot during initialization. Sessions discovered later are included even with older timestamps. Later requests retain the first watermark. Before initialization, normal refreshes publish the feed but do not build an export history.

After initialization, each local refresh scans sessions whose feed revision has advanced. It appends a session snapshot for each changed entry, including title, span, counts, tokens, files and deletion, then a snapshot for each new or changed message. For a baseline session never emitted, an unchanged set of message fingerprints stays a baseline even if its stamp or metadata changes, including title and archived state. A downgrade alone is not a content change. An actual message change emits its whole current contents: if some historical seqs are currently degraded, their available text is included in this first emission and their lower structure levels are recorded, so recovery later emits their full structure. For a session already emitted, a stamp-only revision can emit a session item. Message fingerprints exclude the index's paging ID. Reading the export serves immutable snapshots; replacing an index row does not change an earlier item. Only this machine's source rows are included, never cached peer rows.

A temporary loss of source structure must not replace an already archived full message with a lower-quality version. Local readers and `export_messages` track structure levels: 0 is text-only, 1 is Wake format 1, and 2 is Wake format 2 or an ACP transcript with usage/file support. These levels are local bookkeeping, not new protocol fields. For an already-emitted session, a seq now below its recorded level retains its existing identity and fingerprint and is not emitted again until recovery; new seqs are still exported. A never-emitted baseline keeps its richer identities unless a real change triggers the complete first emission described above. The session's stored level protects summaries during degradation, including zero-message sessions and after ack prunes the log. At level 1, current `tool_calls` and `tool_errors` remain available while previous `tokens` and `files` are retained; at level 0 all four fields are retained. The stored level remains the previous higher level. Renumbering of an already-emitted session during degradation waits for recovery, so its new generation can be sent whole.

The local export tables were introduced at Schema 2 and are preserved unchanged across the Schema 3 migration. `export_log` holds snapshots with an AUTOINCREMENT cursor; `export_scan` holds each session's last scanned revision, generation, emission status, session snapshot and structure level; `export_messages` retains message identity, fingerprints and structure level. Source reads, comparison and snapshot serialization happen without holding the store connection. Plans commit in batches of at most 100 sessions or approximately 1 MiB of snapshots and baseline records; one larger session is kept whole. Each session uses a savepoint inside the batch, so its appends and scan state remain atomic and a failure rolls back only that session. A transaction-wide failure, such as disk exhaustion, an I/O error or a failed commit, rolls back the entire batch; every session in that batch is retried next round. The connection is released between batches. The next local refresh retries failed sessions even if the feed revision is already current. Export failures are logged separately and do not mark the local feed as unshared. Cancellation stops scanning the remaining sessions; already committed batches stay, and an unfinished batch rolls back. Memory holds the current source session plus the prepared batch, not every source session's text.

The response is `{epoch, items, next, more}`. `after` is exclusive. `next` is the last delivered cursor, or the effective `after` on an empty page; it remains nonzero at the end. On a new store's first request, or an epoch mismatch, an empty page has `next: 0`. `limit` defaults to 100 and is capped at 500. The usual approximate 1 MiB page budget applies, but one complete item is always returned even if it exceeds that budget. Message text and structured fields are not cut by export; source-level cuts still apply.

Every item has `cursor`, `type`, `key`, `agent`, `g`, `seq` and `rev`. A `session` item has a nested `session` snapshot and `seq: 0`; a `message` item has a nested `message` snapshot and its original `seq`. `deleted: true` appears only on session tombstones. Session/message times are Unix milliseconds. `rev` is the local feed revision at scanning, not the export cursor. The message's `id` is only its source paging cursor; consumers identify messages by `(key, g, seq)`.

Generation `g` begins at 0. If a previously observed seq now has a different role or time, the generation increases once and the entire current session is emitted again. The session item identifies the new generation. Old-generation log items remain unchanged until acknowledged; consumers keep their old-generation records. A changed body with the same role and time is an update in the current generation.

`ack=N` deletes retained snapshots at or below N in this epoch, keeping scan baselines and the monotonic cursor. Send it only after the destination has durably accepted those items. There is one acknowledgement stream per store, not separate retention for multiple collectors. Send the response's epoch with subsequent requests as `epoch=E` (CLI `--epoch E`). If it differs from the store epoch, the server treats `after` as 0 and ignores ack. This also protects against a lost first response or a manual export that initialized the new store before the collector contacted it. Without an epoch, requests retain the original behavior: only the first request of a new store ignores after/ack. The response always carries the current epoch; collectors reset their saved cursor when it changes.

Deployment order across the five machines: upgrade h8c to Phase 2 everywhere; then upgrade the Wake fork to format 2 and finish its backfill everywhere; only then initialize each machine's export. An old h8c treats format 2 as unsupported and reads the whole index as text-only, and copies it made lack call files. Initializing export after backfill also keeps the one-time addition of structure from appearing as new historical content in baseline sessions. Rolling Wake back to format 1 removes per-message usage and call files from live reads and newly fetched peer copies. Export treats that as a level-2 to level-1 downgrade and preserves already-emitted richer snapshots and session summaries. New rows and a baseline's first complete emission use what the rolled-back source can provide, then receive fuller updates after format 2 is restored.

A complete example page (all values are fictional):

```json
{
  "epoch": "0123456789abcdef",
  "items": [
    {
      "cursor": 1, "type": "session", "key": "codex:example", "agent": "codex",
      "g": 0, "seq": 0, "rev": 1,
      "session": {
        "key": "codex:example", "agent": "codex", "title": "Fix the parser",
        "project": "parser", "project_path": "/home/alice/src/parser",
        "created_at": 1791803500000, "updated_at": 1791803600000, "messages": 1,
        "app": "terminal", "reader": "wake", "tool_calls": 1, "tool_errors": 0,
        "tokens": {"input": 7, "output": 5, "cache_read": 3, "cache_write": 0},
        "files": ["/home/alice/src/parser/main.go"]
      }
    },
    {
      "cursor": 2, "type": "message", "key": "codex:example", "agent": "codex",
      "g": 0, "seq": 1, "rev": 1,
      "message": {
        "id": 1, "seq": 1, "role": "assistant", "time": 1791803600000,
        "text": "Fixed the last token.", "kind": "text", "thinking": "Check the loop boundary.",
        "model": "model-x",
        "usage": {"input": 7, "output": 5, "cache_read": 3, "cache_write": 0},
        "calls": [{"call": "edit-1", "tool": "edit", "input": "{}", "output": "done",
          "files": [{"path": "/home/alice/src/parser/main.go", "op": "change"}]}]
      }
    }
  ],
  "next": 2,
  "more": false
}
```

A later deletion emits a session item with `deleted: true`, the deletion revision and the latest `g`. When a previous scan snapshot exists, its last metadata is retained, including title, project, project path, app, creation/update times, message and call counts, tokens and files; ack does not remove this saved snapshot. A session deleted before any scan can only carry the feed tombstone available at initialization. No message snapshots are deleted except through ack. Export semantics stay unchanged when archive retention (`gone`) or `h8c forget` is used.

## Known limits

- Agent-side retention can delete source session files (for example Claude Code's `cleanupPeriodDays`, default 30 days). Without an `--archive` node that has mirrored them, they disappear from the Wake index and h8c can no longer read them from that source.
- If one Claude Code file writes the same record (the same uuid) two or three times, Wake indexes the lines separately; repeated messages can therefore appear in h8c.
- Export: rebuilding a lost store restarts numbering generations at `g=0`. If a session had previously been renumbered, it is exported again under generation-0 keys and can overwrite older generation-0 rows at the collector. This requires both loss of the store and a previously renumbered session; epoch-bound acknowledgements do not preserve generation history.
- Sessions: Wake omits Claude Code user inputs queued while the agent is busy, so h8c and its export omit them too. A lifelog comparison found six such messages across four devices over one week.
- Sessions: on archive nodes (`--archive`) and on light nodes with `--copy-cache-mb 0`, cached copies only grow until purged or deleted; by default light nodes evict least-recently-read copies above 256 MiB. Feed metadata of a node stays even after it leaves the roster.
- Sessions: news travels with a delay. A change reaches the index within 2 minutes when `wake-cli` does the refreshing, the feed within another minute, and a peer within one more.
- Sessions: the first reading of a long session copies all of it before anything is shown. Message text beyond 200 000 characters is not transferred.
- Sessions: the marks for deleted sessions stay in the feed for good.
- Sessions: an answer from a peer is limited by size, 8 MiB. That it holds at most 500 items is checked after it has been decoded, so a node that set out to could make a peer allocate far more memory than that. Nodes in the roster are the user's own and are trusted not to.
- Sessions: ACP uses an undocumented local database format. A changed schema or malformed protobuf retains that file's last successful metadata until it can be read again or is deleted; a file never read successfully is skipped. Native titles and attachments are not included; structure requires the optional transcript; titles are derived from the first user message.
- Sessions: a newer Wake may change its database. Then Wake's last successful list is kept while ACP updates; without a prior successful Wake listing, local listing fails until the reader is updated.
