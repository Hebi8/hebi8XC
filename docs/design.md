# Design

hebi8XC connects the machines of one user. Each machine runs a node. There is no hub and no server: nodes connect pairwise.

This document covers discovery, the handshake, the roster, the node list and the first service on top of them: the sessions of the AI coding agents on each machine.

## Discovery and authentication are separate

Discovery produces candidate addresses and nothing more. A candidate becomes a peer only when the handshake succeeds. A wrong or hostile candidate costs one failed connection.

Sources are pluggable (`discovery.Source`) and used together:

| Source | Candidates |
| --- | --- |
| `mdns` | Nodes announcing `_hebi8xc._tcp` on the local link with our network tag. At most 64 are remembered. |
| `tailscale` | Every online peer in `tailscale status --json`, on port 4892. Silent when Tailscale is missing or stopped; skipped for the round when the CLI takes more than 3 s. |
| `remembered` | Every address a known peer has answered on (`peers.json`). Tried from the first round after a restart. |
| `static` | `h8c up --peer host[:port]`. |
| `inbound` | The address a peer that called us can be called back on (its source IP and the port it reported). |

An mDNS announcement holds the node id (as instance name and host name), the port, and `net=<tag>`. No key, no user name, no machine name. The **network tag** is the first 8 bytes of `SHA-256("hebi8xc network v1\0" + user id)` in hex. It keeps nodes from probing other users' nodes on a shared LAN. It is a filter, not a secret.

mDNS runs on IPv4 on one LAN interface, so a machine with many virtual bridges announces one address. A LAN interface is up, does multicast, is neither loopback nor point-to-point, and has a private IPv4 address (10/8, 172.16/12, 192.168/16); an interface whose address is in 100.64.0.0/10, such as Tailscale's, is not one. The choice is the interface the OS routes multicast through if that is a LAN interface, which it is on an ordinary Linux or macOS machine. Otherwise, as on a Windows machine that prefers its Tailscale adapter, it is the LAN interface with the lowest index. With no LAN interface at all, mDNS is off and the node says so.

The **user id** names the user in the roster and in the network tag. On a node that is logged in it is `github:<numeric account id>`; the id, unlike the login, never changes. On a node that is not, it is `--user`, defaulting to the OS user name. The two kinds have different tags, so they do not find each other over mDNS.

## Identity

Created on first start, in the data directory. The id and the key never change:

- `node.json`: node id (8 random bytes, hex) and name. The name is the host name until `h8c name` sets another; it is the one part that may change. A running node keeps the name it started with.
- `node.key`: Ed25519 private key, PKCS#8 PEM, mode 600.

Public keys are written in OpenSSH format (`ssh-ed25519 AAAA...`), the format GitHub uses for SSH signing keys.

If one of the two files is missing the node refuses to start instead of making a new identity. The files are created exclusively and never overwritten: of two first starts at the same moment, one creates the identity and the other loads it.

## Roster

The roster answers "which public keys belong to this user". A node holding one of those keys is one of the user's machines.

```go
type Roster interface {
    Keys(user string) ([]ed25519.PublicKey, error)   // from the local cache, called in every handshake
    Refresh(ctx context.Context, user string) error  // reload the cache from the source of truth
}
```

A node trusts a key that is in either of two rosters:

- `roster.File`, the local one: the file `trusted_keys`, one key per line, managed with `h8c trust`. It is for machines that cannot reach GitHub. The node re-reads it at the start of every discovery round, and at once when `h8c trust` tells it to: a removed key is refused by the time `h8c trust remove` returns. The file is replaced in one step.
- `roster.GitHub`, on a node that is logged in: the SSH signing keys of the GitHub account.

### GitHub roster

`h8c login` runs the device flow of the project's GitHub App, asks GitHub which account the token belongs to, and registers the node's public key on it as an SSH signing key titled `hebi8xc: <node name> (<node id>)`, unless the key is already there. It stores the account's numeric id and login in `account.json`. The token and the refresh token are used in memory and thrown away; nothing later needs one. Requests that carry the token do not follow redirects. Running it again changes nothing.

A refresh makes two requests, both without a token:

1. `GET /users/{login}/ssh_signing_keys` lists the signing keys under the login the account had at the last refresh, or at `h8c login` before the first one. A list of 1000 keys or more is not read to the end and counts as a failed refresh.
2. `GET /user/{id}` returns the login the account has now.

Keys can only be listed by login, and after a rename the old login may belong to someone else. So the list is used only if the login of step 2 is the one it was read under. If not, the list is thrown away and both steps are repeated with the new login; if the login has changed again by then, the refresh fails and the cache stays.

Of those, the node keys are the Ed25519 keys whose title starts with `hebi8xc: `. The keys the user signs commits with have other titles and are not nodes. The result is written to `github_keys.json` (mode 600), replaced in one step, and loaded from there at start. A cache file that cannot be read as one is ignored with a warning and replaced by the next refresh.

The node refreshes at start and then every 15 minutes, beside the discovery rounds, so GitHub being slow does not delay a heartbeat. The one exception is a start with no cached keys, as on the first start after `h8c login`: the first round waits for the first fetch to end, at most 10 seconds, because until then every node of the account would fail the trust check and be logged as a stranger. Without a token GitHub allows 60 requests per hour per IP address, shared by all nodes behind one router, and a conditional request that changes nothing still counts; 15 minutes is 8 requests per node and hour. `h8c roster refresh` makes the running node refresh now and returns when it has: a key that is no longer listed is refused from then on.

When a refresh fails, for lack of network or of requests, the node keeps the cached keys and logs how old they are. The cache does not expire.

Consequences:

- A machine that logs in is accepted by the nodes already running at their next refresh, at most 15 minutes later.
- The title of a node's key holds the node's name and is public. `h8c name` does not touch GitHub; the title changes when the key is deleted there and `h8c login` registers it again.
- Removing a machine means deleting its key on GitHub, then refreshing the others. GitHub's public list still showed a deleted key more than 20 seconds later in a test, so the removal is not immediate even with a refresh.
- Whoever can add a signing key to the account can add a node.

Facts and sources are in [github-roster.md](github-roster.md).

No token or other secret is ever sent to a peer.

## Connection

Every node runs an HTTPS server with mutual TLS 1.3 (`internal/link`). Calls between nodes are plain HTTP requests.

- Each side presents a certificate self-signed with its node key. The TLS handshake proves it holds the private key.
- There is no CA. Hostname, chain and validity are not checked. Each side takes the public key from the other's certificate and looks it up in its roster (`VerifyConnection`, so it also runs on resumed sessions).
- The client checks the server before it sends its own certificate, so a node does not reveal its key to a server it does not trust. The server's certificate is visible to anyone who connects.
- The server checks the roster again on every request, and the client opens a new connection per call. Removing a key takes effect on the next request.
- Trust must be mutual. If A trusts B but B does not trust A, B refuses A's certificate with a TLS alert and A reports "trusted but refused"; when B dials A, B reports the unknown key. Neither lists the other. A connection that just breaks is reported as a connection failure, not as a refusal.
- The client does not follow redirects, so only the node that passed the handshake can answer a call.
- Request and reply bodies are capped at 64 KiB by default, with outbound archive push endpoints (`/v1/archive/push/...`) allowing request bodies up to 8 MiB (`MaxPushMessage`) after roster authentication. A request has 30 s to arrive.

`POST /v1/hello` is how nodes greet: both sides send `{id, name, port, protocol, version}` and optional `archive: true` on an archive node. A service is more routes on the same mux, as the [session module](#sessions) shows; a handler gets the caller's key from `link.PeerKey`.

### Protocol compatibility

Machines are updated one at a time, so two nodes rarely run the same build. What nodes say to each other, the hello, the session feed and the reading of messages, has a **protocol version**, a whole number that starts at 1. The rule:

- **Any two builds of the same protocol version work together.** Not "should": it is tested, see below.
- Within a version a new field that is optional is allowed. A new route that a peer may not serve, where the caller can work without it, is the same kind of change. A node must do without any field its peer does not send, and ignores fields it does not know. Removing a field, renaming it, requiring a field that used to be optional or was not there, and changing what a field means are not allowed.
- Anything else needs the next protocol version.

Each node says its protocol version and its software version in the hello. A node that says neither runs a build from before these fields existed; all of those speak protocol 1 and are treated so. The node list keeps both values for every peer, and `h8c peers` shows them.

When two nodes speak different versions, nothing fails mysteriously: they still find each other and show each other as online, the node logs once that the peer speaks protocol N while it speaks M, `h8c peers` and `h8c sessions` mark the peer as incompatible with both numbers, and no sessions are read from it. Sessions and copies that were read before stay and are shown.

The samples in `internal/node/testdata/protocol-v1` are the requests and answers of build `3dc8c5a`, the last one before nodes said their version. Two tests hold the rule in place: this build must understand every one of those answers, and its own answers must still contain every field in them, with the same value for the same data. A change that breaks one of them is a new protocol version, not a reason to edit a sample.

One field was added within version 1 so far: `epoch` in a page of messages. A reader that gets a page without it, from an older build, skips the comparison of that page's epoch with the feed on record. What is left is the check when the copy is put in use, which compares the feed on record then with the one the copy was started under. The case no longer caught at once is a node that starts a new feed in the middle of a copy and whose new feed this node has not read yet; the copy is then kept until that feed is read, which removes it.

Default port: **4892** TCP (`h8xc` on a phone keypad).

## Node list

One entry per node id, stored in `peers.json`: id, name, public key, known addresses (each with the sources that suggested it and when it last worked), all sources, time of last contact, online or offline, and the protocol and software version it stated in its last hello.

- A discovery round runs every 10 s: collect candidates, send hello to each address that is due, at most 16 at a time, record the answers. The round is also the heartbeat.
- An address that does not answer is probed less often: the gap doubles from 20 s up to 5 min. An answer from it, or a hello from a peer that just came online or changed its callback address, puts it back on every round; steady-state heartbeats from an already-online peer preserve the unreachable callback's backoff. A node that answers but fails the trust check stays on every round.
- A hello received from a peer counts as contact too, so a node that can only dial out still shows as online.
- A peer with no contact for 30 s is marked offline and kept. The next contact brings it back.
- The same node found through several sources or addresses is one entry. At most 8 addresses are kept per peer.
- Online state is not stored; after a restart every peer is offline until contacted.

## Sessions

Every node makes the agent sessions of its machine visible to the others, and any node answers for the whole network: which sessions there are, and what is in one. What a node has read from another it keeps, so a machine that is switched off still shows its sessions, and those that were read before can still be read.

```
agent session files -> Wake index -> feed of this node --link--> copy on each peer
                        (wake.db)     (sessions.db)               (its sessions.db)
                                                                        |
h8c sessions / h8c show --control socket--> node: own feed + copies + cached messages
```

### The index of a machine

[Wake](https://github.com/iAmCorey/Wake) parses session files for some twenty agents and keeps the result in a SQLite database. `internal/sessions/wake` reads it:

- It opens the database read-only, with a busy timeout, the way Wake's own side tools do. A reader does not block Wake's writes. It never changes the journal mode and never writes.
- The database is Wake's internal format. Everything that depends on it is in that one package, checked against Wake v0.9.2 and v0.10.2. Before reading, it checks that the tables and columns it uses exist. If not, it reports that it cannot make out the structure of the index, and Wake's last successful list is kept while ACP can still update. If Wake has never been read successfully, the local listing fails; other machines' sessions are still listed. It looks again every round, so a later repair is picked up.
- Sessions that Wake mirrored from other hosts (`host` not empty) are left out. They belong to another machine.
- The fork's optional format-1 side tables add calls, thinking, model and full text. Format 2 additionally reads nullable per-message usage from `message_extras` and file arguments from `tool_files`; format 1 remains readable. They are read in the same SQLite snapshot as the indexed rows. Structure is used only when the session's structure stamp matches its file size, modification time, FTS format and actual message-row count. Missing or unknown structure is logged once per index; stale structure once per session, and both show indexed text only. The structure stamp joins the feed fingerprint, so a backfill or a change beyond the indexed text moves the revision. `Index.Sessions` caches the last listing and per-session structure/usage/file metadata: an unchanged database (`wake.db`/`-wal` file stamps, `PRAGMA data_version`, `PRAGMA schema_version` and format markers) returns a cloned snapshot immediately, and when the database changes only new or modified sessions query `tool_calls`, `message_extras` and `tool_files` by `session_key`.
- What it reads of a session: key (`<agent>:<id>`), agent, title, project name and path, branch, model, creation and update time, message count, parent session, whether an agent spawned it, whether it is archived. Of a message: Wake's text for it, role, time, number, side thread. This is the text Wake indexes, not a rendering of the session file.

Where `wake-cli` is found, on PATH or through `--wake-cli`, the node runs `wake-cli refresh` every 2 minutes, and `wake-cli index` first if there is no index. While the Wake app runs, both commands leave the index alone and succeed, because the app keeps it current. A `refresh` that takes more than 2 minutes, or an `index` that takes more than 10, is stopped; the round goes on with the index as it is and with the peers. Without `wake-cli` an existing index is read as it is. The index is taken from Wake's default location unless `--wake-db` names another, and it does not have to exist when the node starts: it is looked for every round.

`internal/sessions/antigravity` also reads `~/.gemini/antigravity-acp/conversations/*.db` directly (override with `--acp-dir`), with the project path from the adjacent `.meta` file's `cwd`. Each database is opened read-only with a busy timeout and one read transaction, including committed WAL data. It never changes journal mode. A missing directory is optional before its first successful listing. Session metadata is cached by filename and the sizes and modification times of the database, its WAL, the `.meta` file and the optional adjacent brain transcript. Unchanged files reuse their cached metadata without reopening SQLite. A failed read keeps the last successful metadata and stamp so the file is retried next round; a never-readable file is skipped. Only a file absent from a successful directory listing is removed. Empty databases with the expected tables are listed as empty sessions. If both timestamps remain zero after reading trajectory metadata and steps, CreatedAt and UpdatedAt use the database file modification time; an empty session therefore does not export as a 1970 event merely because its trajectory has not started.

The ACP protobuf fields were verified against the descriptors and historical replay in `agy_acp_server.par` v1.0.0 (`92521fc3cbd964bd`):

- `steps.step_type` 14 is user input; `step_payload` field 19.2 is `user_response`.
- Type 15 is the planner's response; field 20.8 (`modified_response`) takes precedence over 20.1 (`response`), as in ACP's replay. With a transcript, a tool-only response is an empty-text message that hosts its calls; without one it is skipped. Thinking, tools and attachments are not message text.
- `steps.metadata` field 1 is creation time, field 8 completion time; both are protobuf timestamps (seconds 1, nanoseconds 2). Session times span the steps, also using `trajectory_metadata_blob.data` field 2 when it provides creation time.
- `steps.metadata` field 24.8 is `ModelInfo.model_name`; the last available name is used. Numeric model enums are not guessed into names. No title is stored in the inspected tables: the first user message supplies a title, with whitespace collapsed to one line and cut at 80 Unicode characters. Without a user message it stays empty. Branch and unsupported relationship fields stay empty.

The optional `brain/<id>/.system_generated/logs/transcript.jsonl` contributes calls, results, errors, thinking and per-step usage, joined by step index. Result records carry no call id, so results follow the pending calls in order within a planner step. Text still comes from the database because transcript content is truncated. A missing transcript gives text only. A malformed transcript line is skipped without hiding the database session or its text.

Message IDs are `idx + 1` so the zero-based first step is above the initial cursor 0; `seq` remains the original step index. Protobuf fields are read through bounded SQLite blob slices, skipping unknown fields by their length. A page stops at the item or JSON budget, and local structured text is read whole; peer text is cut at `MaxText` Unicode characters. Main database and WAL modification stamps invalidate cached copies even when an in-progress response changes without a new step.

The rest of the module only sees `sessions.Source`: list local sessions and read one. `sessions.Combined` merges Wake and ACP. ACP keys are `antigravity-acp:<id>`; Wake's existing keys stay unchanged. For the same native ID in `antigravity:<id>` and `antigravity-acp:<id>`, only the ACP entry is published, because the native database does not lag a Wake refresh. Titles and paths are never used to deduplicate. Reads route by key prefix even before the first listing: `antigravity-acp:` goes to ACP, everything else to Wake. The feed lookup rejects hidden duplicates before routing. Each source keeps its last successful list independently: a failed source retains that list while other sources update. Before a source has succeeded, `ErrNoIndex` is optional, but any other error still fails the whole listing.

### The feed

Wake's index has no counter that says what changed since when; a session can change in ways its update time does not show, and old sessions can appear late. So the node keeps its own record: the **feed**, in `sessions.db` in the data directory. Every minute it compares the index with the feed. A session that is new or different gets the next **revision** number; one that is gone keeps its key and gets a revision too, as a mark that it was deleted. An index that cannot be read changes nothing: it is not an index without sessions.

A peer reads the feed with a cursor: "everything above revision N". It therefore gets every change once, deletions included, and nothing has to be compared or guessed. The feed has an **epoch**, a random id made with the store. A node whose store was lost starts a new feed; its peers see the new epoch, drop what they had from it and read from the start. That is the only time a feed is read again in full.

### Between nodes

Two routes on the peer link, so only roster members reach them:

| Route | Answer |
| --- | --- |
| `GET /v1/sessions?after=REV&limit=N` | `{epoch, changes: [{rev, deleted, key, agent, title, ...}], more}`, in order of revision |
| `GET /v1/sessions/messages?key=KEY&after=ID&limit=N` | `{epoch, rev, messages: [{id, seq, role, time, text, sidechain, truncated}], more}`, in order |

- Message pages optionally carry `format: 1`, `structure_level` and `archive_fidelity: true`. Messages optionally carry `kind`, `thinking`, `calls`, `usage` and `model`; session entries add `app`, `reader`, call/error counts, `tokens` and `files` when known. Calls additionally carry optional `files: [{path, op}]`, where `op` is `change`, `delete` or `read`. Old readers ignore them. By default, call input and output are each cut at 4 KiB on the wire and marked `truncated`, thinking at 32 KiB, and calls at 512 KiB of JSON per message, with `calls_dropped` reporting omitted calls. When an archive node passes optional `?archive=1` to `GET /v1/sessions/messages`, upgraded peers apply archive call fidelity (`ArchiveCallBytes = 64 KiB`, `ArchiveCallsBudget = 2 MiB`) and set `archive_fidelity: true`; older Protocol 1 peers ignore the parameter and omit `archive_fidelity`. Local reads keep the source text and structure.
- An answer holds at most 500 items and about 1 MiB of JSON, whichever comes first, but always one item. Message text is cut at 200 000 characters and marked. The reader accepts answers up to 8 MiB.
- Source readers load full local messages while filling a page; the peer handler applies wire truncation afterwards. A large message can therefore occupy more memory than its transmitted form.
- Only sessions in the feed can be read. A key is a value in a query, never part of a path or of SQL.
- The reader checks that the answer came from the key the peer is known by. An address can pass from one node to another.

Every minute, and as soon as a peer becomes reachable, a node reads what is new in the feed of each peer that is online at a known address, and applies it to its copy: changed sessions are replaced, deleted ones removed together with their cached messages. A feed that does not move forward, or lists more than 200 000 sessions, is refused.

### Reading and the cache

A session of this machine is read straight from the index. A session of another node is read from a copy in `sessions.db`:

- The first time, the node fetches the whole session from its machine, page by page, and stores it. Later readings use the copy.
- The first schema migration republishes local entries once and resets remote feed cursors to replay metadata without dropping copies from the same epoch. Copies record the page format, with existing copies at format 0. An online node probes an older-format copy on reading; a probe that finds no newer structure is remembered for that session and revision. An offline copy retains its format and text. A copy spanning a revision change keeps the first revision and the lowest page format so later readings can refresh it.
- The copy records the revision it was made from. When the feed shows a newer revision, the next reading fetches the session again. The new copy replaces the old one only when it has been fetched to the end; if the fetch fails, the old copy is shown and marked as out of date.
- One copy of a session is made at a time. A second reader waits for the first one's copy and uses it. Whatever is fetched for a copy that is then not used is removed again.
- A copy belongs to the feed it was made from. If the node starts a new feed while a copy is being made, revisions mean something else: the copy is dropped, and the reader is asked to try again.
- When the other node is offline, the copy is shown with the time it was made. A session that was never read has no copy, and the reader is told so.
- A copy stops at 256 MiB, counted in whole messages, or after 2000 answers, and is then marked as not reaching the end. Such a copy is used as it is until the session changes.

On a non-archive (light) node, `--copy-cache-mb` (default 256 MiB; `0` disables size eviction) caps the total bytes of cached peer message copies in `sessions.db`. `copy_meta` tracks each copy's actual stored bytes across `message_chunks`, `chunk_index`/`chunk_fts` and `search_files` together with its last read time; least-recently-read copies are evicted after reads and at the end of a round while skipping copies currently being fetched or read and keeping the copy just read. Feed rows and local export tables are never evicted.

### Archive nodes, offline relay, retention and forget

A node started with `h8c up --archive` runs as an **archive node** (reported via optional `archive: true` in `/v1/hello`, `/v1/status`, `peers.json`, and session listings). An archive node may run on a headless machine with no local agent index: when its local source returns `ErrNoIndex`, it treats its own session list as empty (0 sessions, no `unshared` error, and complete empty local search) while still picking up any Wake or ACP index created later.

- **Eager mirroring, archive fidelity and outbound archive push.** On symmetric networks, an archive node sequentially pulls and mirrors online compatible peers' live sessions via `GET /v1/sessions/messages?...&archive=1` (64 KiB call cap, matching outbound push so stored chunks and `prefix_hash` are byte-identical) whenever a copy is missing, older than the feed revision, from a prior feed epoch, below archive fidelity, or due for a structure probe. Each copy records `content.fidelity` (`0` = 4 KiB peer wire copy, `1` = 64 KiB archive-grade copy from push, archive relay, or `archive_fidelity: true` pull); fidelity is monotonic at the same `(epoch, rev)` (a complete `fidelity = 1` copy is never downgraded to `fidelity = 0` without a genuine structure upgrade, while an older `fidelity = 0` copy from a pre-upgrade peer can upgrade once the peer upgrades or pushes). To avoid concurrent pull/push races on symmetric networks, the archive tracks each peer's most recent inbound `/v1/archive/push/*` timestamp (`lastPushSeen`) and yields `mirrorOne` for live sessions of peers actively pushing within `2 * Interval`, taking over seamlessly via `?archive=1` if pushing stops. Archive nodes also guard existing complete structured copies against transient source-side structure degradation (such as a stale Wake side table falling back to text-only or a format-2 to format-1 rollback): aligned messages (same `id`, `role`, `time`) retain archived structured fields while taking non-empty latest text, new unstructured tail messages lower the copy's effective `format`/`structure_level` so recovery can upgrade them while `probed` prevents same-rev retry loops, and degraded renumbering or empty replacements are rejected while keeping the existing structured generation intact. One failing session logs a warning and does not block the rest. To support one-way firewalled archive nodes that cannot dial back to personal machines, any online node with a healthy local index also incrementally pushes its own feed and unmirrored or updated transcripts outbound to online compatible archive peers over mTLS before pulling archive relays:
  - `GET /v1/archive/push/state`: returns the archive's stored feed `epoch`, `cursor`, `synced` status, and up to 64 newest (`updated_at DESC, key ASC`) non-gone, non-purged sessions of the caller that still need transcript push (including `fidelity = 0` upgrades, plus `more_candidates` and keyset pagination via optional `after_updated_at`/`after_key` so unreadable head sessions never starve older ones). When the archive already holds a complete, same-epoch structured copy with a recorded rolling prefix hash, each candidate optionally advertises `have_gen`, `have_last_id` and `have_prefix_hash`. Idle rounds when the feed is already synced and no candidates need pushing perform zero writes.
  - `POST /v1/archive/push/sessions`: applies one feed page under the archive's `pulling` lock (handling epoch resets identically to `Pull` while preserving 30-day `gone` copies, returning `reset: true` with the archive's cursor if the archive has already moved ahead, and holding back `archive_rev` publication of new-epoch live rows until `done` completes so light nodes never skip early pages). If an origin detects its local max revision is behind the archive cursor for the same feed epoch (e.g. after restoring an older `sessions.db` backup), it rotates additive `meta["feed_epoch"]` (leaving `meta["epoch"]` untouched for local export) so archive and light nodes cleanly transition across epochs.
  - `POST /v1/archive/push/messages`: streams one message page at a time under a per-key copy lock (never holding locks across HTTP requests), using archive call fidelity (`ArchiveCallBytes = 64 KiB` per call input/output and `ArchiveCallsBudget = 2 MiB` per message; default `/v1/sessions/messages` without `?archive=1` retains 4 KiB / 512 KiB for Protocol 1 peer compatibility). When `have_prefix_hash` was advertised in `/v1/archive/push/state` (proving the archive supports append-delta push and keeping rolling upgrades against older archive builds safe) and the origin's local prefix through `have_last_id` matches `have_prefix_hash`, the origin sends only messages after `have_last_id` with additive `append_base_gen`, `append_after_id` and `append_base_hash`: a metadata-only revision bump (or `fidelity = 0 -> 1` promotion when bytes already match) updates `content` with zero chunk writes, a single-page delta appends and coalesces into `have_gen` without rewriting earlier chunks, and a multi-page delta stages chunks under a negative staging generation (`-have_gen`) before atomically moving and boundary-coalescing them into `have_gen` on `done`. Any prefix mismatch or conflict falls back cleanly to a full `gen+1` replacement. Validation still enforces increasing message IDs, cumulative `maxCopyBytes`, empty-page protection (refusing an empty full `page=0` over a non-empty copy with `messages > 0` and aborting any empty continuation page `page > 0`), anti-degradation reconciliation, and concurrent-mirror/forget conflict detection; reverse `mirrorOne` skips keys with an active push draft or recently active push peer, expired/cap-evicted drafts drop uncommitted staged chunks under two-phase `tryLockEvict`, and legacy text-only sessions (`format < 1` or absent `structure_level`) are recorded as probed at their revision.
  - Every `/v1/archive/push/*` handler returns 404 when `--archive` is off and binds storage strictly to the mTLS-verified caller key via `link.PeerKey` and `PeerByKey` (never trusting a caller-supplied node ID; callers not yet in the peer table receive `409 Conflict` `"say hello first"`). Origin push work is bounded per round (up to 50 sessions or a 20 s sub-budget per archive peer; reaching the 20 s budget stops starting new sessions while allowing an in-flight multi-page session to finish) with a short 500 ms continuation delay in `sessionsLoop` when more candidates remain, and treats `404 Not Found` from an older archive build as unsupported without logging warnings.
- **Retention (`gone`) vs explicit purge (`purged`).** Optional `purged` and `gone` fields on feed entries keep protocol 1 compatibility. When a peer removes a session without `purged: true` (such as agent 30-day file cleanup), an archive node that already holds a copy keeps its metadata (`deleted = 0`) at its last live revision (so lagging copies remain detectable as stale), keeps cached messages and search indexes, marks it `gone = 1` in additive `session_state`, and assigns the next monotonic `archive_rev`. When a peer restarts its feed with a new epoch, an archive node likewise preserves mirrored copies as `gone = 1` until republished. An explicit `h8c forget [NODE/]KEY` (`POST /v1/sessions/forget` on the control socket only, never on web) purges the session locally, suppresses re-importing that key in `SetLocal` when owned locally, and forwards `POST /v1/archive/forget` to the origin peer and all known archive peers; unreachable or failing peers are recorded in `session_state.pending_forget` / `pending_forget_peers` and retried automatically in `Round`, and explicit `h8c forget NODE/KEY` also allows manual retries after local purge. A `deleted: true, purged: true` entry wipes copies and metadata everywhere.
- **Archive peer routes and light relay.** Archive nodes expose four peer-link routes (returning 404 when `--archive` is off, except `POST /v1/archive/forget` for a node's own local key):
  - `GET /v1/archive/sessions?after=CURSOR&limit=N`: relayed remote feed ordered by the archive node's monotonic `archive_rev`, tracked per archive peer on light nodes in `archive_cursors` without touching direct `nodes[origin].cursor`. Light nodes track `node_direct` (the last epoch confirmed directly from origin) so lagging archive entries from an older epoch never overwrite a directly observed live feed, while older-epoch `gone` sessions absent from the new epoch are still retained; copy freshness verifies both epoch and revision. Light nodes converge `gone` sessions regardless of arrival order, and retain their own >30-day archived sessions in additive `archived_self` without re-emitting them on `/v1/sessions` or export.
  - `GET /v1/archive/messages?node=NODE_ID&key=KEY&after=ID&limit=N`: reads content, structure, epoch/staleness and messages from one read-only SQLite snapshot so concurrent mirroring cannot tear pages, carrying optional `incomplete` and `stale` flags so light nodes preserve truncated (`complete = false`) or lagging archive state across reads (`from: "archive"`), then serve subsequent reads from local cache. Per-key read/copy/evict locks prevent LRU eviction from deleting a copy while a read, `Around`, or fetch is in flight.
  - `GET /v1/archive/search?node=NODE_ID&gone_only=BOOL&...`: bounded 4 s search over the archive node's held copies for `node`. Missing, stale (`content.rev < sessions.rev`), or epoch-mismatched copies mark `partial: true` with an `unmirrored copies` note (including for `gone` sessions); an unknown node returns 404. Light nodes fall back to an archive peer (`searched: "archive"`) when a peer cannot answer live (merging non-duplicate hits/groups from concurrent local `SearchCopies` whenever the archive answer is `partial`), and when a live node (including self) has `gone` sessions, merge `gone_only=true` archive hits excluding currently live keys.
  - `POST /v1/archive/forget?node=NODE_ID&key=KEY`: purges a session on the origin or archive node.

`sessions.db` runs in WAL mode (`journal_mode=WAL`, `synchronous=NORMAL`) at Schema 3 (`meta.schema = "3"`). Cached messages are stored as immutable `compress/zlib` JSON chunks in `message_chunks` (sealed at 32 messages or 96 KiB raw JSON, coalescing a tail chunk below 16 messages and 48 KiB on append) alongside compact `chunk_index` metadata, a contentless `detail='none'` FTS5 inverted 3-byte UTF-8 gram index (`chunk_fts`, `contentless_delete=1`, `tokenize='ascii'`) and `search_files` (replacing the uncompressed `messages` table, `search_docs` and `search_fts`). `content` records `last_id`, `msg_count` and deterministic rolling `prefix_hash` for append-delta push. Upgrading a Schema 1/2 store builds a sibling database `sessions.db.v3.tmp` in the data directory with `PRAGMA temp_store = MEMORY` (never using `/tmp`), streams all active copies into compressed chunks, compacts `chunk_fts` via `optimize`, verifies `PRAGMA quick_check`, fsyncs the migrated file and verifies `PRAGMA wal_checkpoint(TRUNCATE)` on the old store before swapping it atomically into place while preserving `meta.epoch`, `meta.feed_epoch`, archive state, `copy_structure` and all local `export_*` tables including `sqlite_sequence`. Archive metadata triggers (`copy_meta`, `copy_structure`, `session_state`, `node_direct`) and local export (`export_*`) remain unchanged.

### Usage and files

All new fields are optional additions to protocol 1. Missing usage means unknown, not zero. With per-message usage, session `tokens` sums `input`, `output`, `cache_read` and `cache_write` separately across those messages. Without it, Wake's known `tokens_used` becomes `tokens: {"total": N}`; without either source the field is absent. Four NULL usage columns mean no message usage. Message usage retains the existing numeric categories; session totals preserve source nullability separately. A category whose values are all unknown is omitted from `tokens`, including cache-write usage absent from ACP and some Wake adapters. A known zero remains zero.

A call's `files` lists explicit file arguments, including reads and failed calls. Session `files` contains at most the first 500 distinct paths in non-error calls with `op: change` or `delete`. Empty output does not imply failure. Empty `files` is omitted: when `tool_calls` is present, no `files` means no changed file was identified. Wake resolves relative paths using the session cwd; when no cwd is available it retains the path. ACP follows the same rule for the observed file tools: `client_create_file` and `client_edit_file` (`target_file`), `write_to_file` and `replace_file_content` (`TargetFile`), `client_view_file` (`absolute_path`) and `view_file` (`AbsolutePath` or `absolute_path`). ACP decodes file argument values that themselves contain a JSON-encoded string before resolving the path. Shell commands are not interpreted as file operations.

The format marker and structure freshness stamp participate in the session fingerprint. A format-1 to format-2 upgrade and a later successful backfill move the feed revision even when the indexed message text is unchanged. Schema 2 also republishes local metadata once and replays remote metadata while retaining cached copies. `h8c sessions --json` and `h8c show --json` retain these fields; plain `h8c show` prints session totals and paths, and file operations beneath each call.

### Asking the node

On the control socket: `GET /v1/sessions` with `node`, `agent`, `project`, `since`, `text` (repeatable) and `limit` lists the sessions of all nodes, newest first, each with its node and whether that node is online, plus one entry per node with the time its sessions were last read. `GET /v1/sessions/messages` with `node`, `key`, `after` and `limit` reads a page of a session. `h8c sessions` and `h8c show` are these two calls; with `--json` they print the answer as it is, for programs. A session is named `NODE/KEY`, with the node's name where that is unambiguous and its id otherwise.

A session that cannot be read is answered with an error status and a sentence in English, which is what `h8c show` prints. For the reasons a program may want to put in its own words the answer also has the header `H8c-Error` with one word: `not-found`, `offline-not-read` (the node is offline and there is no copy), `incompatible-not-read` (it speaks another protocol and there is no copy) or `feed-restarted` (try again in a moment). The header is optional: a reason without a word has none, and a reader that does not know a word shows the sentence. The page uses it to give these reasons in the reader's language.

### Search and anchors

`h8c search [TERM...] --file PATH --op OP --failed --tool NAME --kind KIND --errors --agent AGENT --project PROJECT --node NODE --since WHEN --until WHEN --limit N --by-session --json` searches across nodes. Terms are literal substrings combined with AND within one field (body, thinking, one call input, or one call output). Call filters may match that call's input or output, or its parent message's body/thinking; a call matching in both input and output counts once and prefers input for its snippet. Agent, tool and kind use equality, project matches a name/path substring, and node accepts a unique name or id. Since/until are inclusive message-time bounds; missing message times use session update time. CLI durations (`30d`, `36h`), dates and RFC3339 times become milliseconds. A date-only until includes the entire local calendar day.

File predicates run in SQL as exact paths or separator-aligned relative suffixes. Backslashes become slashes, repeated leading `./` is removed, and Windows drive letters fold case; the remainder stays case-sensitive. `store.go` cannot match `xstore.go`. The default includes non-error change/delete calls. Op selects read/change/delete/any; failed includes failed attempts, and errors with a file/op filter implies failed. An op without file selects calls with any recorded path of that operation. Requested paths are never opened; shell command text is not interpreted as file operations.

Wake validates its trigram external-content FTS DDL. Terms of three or more characters use trigram; two CJK characters use the CJK index only with its expected DDL, `cjk_format=1` and no `cjk_backfill`. Other short terms use bounded LIKE. The published allow-list is a single JSON parameter, `IN (SELECT value FROM json_each(?))`; it already excludes ACP duplicates, so no redundant exclusion predicates are added. Indexed body queries keep the FTS rowid lookup outside the materialized session scope, including with a large group limit. Regression tests EXPLAIN the production query with hundreds of ACP keys and check a list larger than SQLite's variable limit.

Every metadata, message-time and structural filter precedes the bounded scan in SQL. Indexed body results are collected first. Thinking and call input/output scans (bounded by Wake's parse cap), and unindexed body scans, then visit at most the newest 20,000 eligible messages. The recent range is materialized once per statement, not recomputed with OFFSET. Matched data is loaded in batches; already confirmed newer hits allow skipping materialization of older matches that cannot enter an ordinary result page. Body search covers Wake's indexed first 32 KiB, not full_text. Wake groups aggregate bounded batches; copy groups use SQL GROUP BY.

Pure Wake filters (no text terms) visit session batches in descending updated_at order, the first of eight sessions and, without `--by-session`, each next one twice as large up to 1024, so the newest sessions answer first and a rare filter reaches the oldest in a few statements (a grouped batch takes all remaining candidates, so grouped batches stay at eight sessions and a larger one cannot spend the candidate budget past a page that smaller ones complete), instead of globally sorting all matching messages before returning any. The current Wake index was checked read-only: no message timestamp exceeded its session updated_at, so this value is the session's upper bound. A full result page can stop when every remaining session's upper bound is strictly older than its oldest retained hit (group pages use session update times). Otherwise completed batches accumulate results until the budget ends. The `messages examined through` watermark advances only after a whole batch succeeds; it is one millisecond above the next unvisited upper bound, so equal timestamps cannot overstate coverage. A full-page early stop may report more because older session batches remain unexamined. This batching applies only to Wake.

ACP uses the published session snapshot to skip empty sessions and sessions whose UpdatedAt is before Since or CreatedAt is after Until, then applies individual message-time filters. A long-lived session updated after Until is still examined for its earlier messages. Sessions are visited newest first; no local message rows are persisted. A single unreadable session is skipped, counted with reason `session unreadable`, and does not discard other ACP results. Raw read errors go only to local logs. The allow-list is applied before result limits, so unpublished/duplicate keys cannot displace published hits.

Copies (including archive nodes) store compressed chunks in `message_chunks`, per-chunk metadata and gram counts in `chunk_index`, a contentless `detail='none'` FTS5 inverted 3-byte UTF-8 gram index (`chunk_fts`, bijective 5-character lowercase base32 tokens over lowercased message text, thinking, call input, call output and tool name, zero false negatives) and normalized file paths (`norm_path`, `base_name`) in `search_files`. Dedicated read-only connections (`mode=ro`, never `immutable=1`) read one consistent WAL snapshot covering coverage checks and chunk selection without blocking writers. Coverage checks evaluate `chunk_index` time spans and flags (`hasEmptyKind`, `hasNonUserEmptyKind`, `hasCallsDropped`, `hasNonUser`, `hasZeroTS`), decompressing boundary chunks only when `since`/`until` splits a chunk. File/op queries narrow `chunk_id`s directly via `search_files`; text/tool queries intersect up to 64 evenly-sampled query grams in `chunk_fts` (O(matches)) before looking up `chunk_index` by primary key and decompressing only candidate chunks. Flat queries walk candidate chunks in descending effective upper-bound timestamp order and stop early once at least `limit + 1` hits are found and the next chunk's upper bound is strictly older than the `limit`-th best hit; grouped queries walk sessions in descending `updated_at` order and stop early once `limit + 1` complete session groups are found. Stored fields are searched in full without re-truncating at 4 KiB (direct peer wire copies stay 4 KiB clamped on `/v1/sessions/messages`, while archive copies—both pushed and `?archive=1` mirrored—and archive reads retain up to 64 KiB per call input/output). `Around` on cached copies uses bounded seeks over the covering `message_chunks_span` index to locate `firstID` and walk back only the chunks needed before the target ID without decompressing earlier chunks or scanning all spans. Readers wait up to five seconds for SQLite locks within the eight-second local budget; a remaining BUSY returns `held=true`, `partial` and a retry note.

#### Structure declarations on message pages

Peer message pages optionally carry `structure_level`: 0 means text-only, 1 means calls/kinds/thinking, and 2 means file-record support (where the source records explicit file operations). Absence is unknown. This is independent of the existing format field; format 1 alone does not establish file coverage. A page takes the lowest reliable level of its non-user messages, using session metadata when there are only user messages. Missing user transcript annotations do not lower call/file capability. Across pages, the copy retains the minimum level; any absent declaration makes it unknown.

The `copy_structure` table binds the declaration to node/key/generation/revision, and content insert/update/delete triggers invalidate it until the writer records the updated declaration in the same transaction. Reading an old online copy probes for the new field and refreshes it when available; a peer without it is probed once per session revision. Control/web Reading answers expose the same optional structure_level. Existing protocol samples are unchanged; new samples sit beside them.

#### Budgets, partial and side coverage

A search request has a ten-second total server budget; CLI search waits twelve seconds. Wake, ACP, copies and peer requests run concurrently. Local sources get at most eight seconds. A peer route caps its own local work at four seconds so it can deliver partial results before the caller's five-second deadline. A live peer wins over the concurrent copy query. Offline, incompatible, unreachable, timed-out or 404 peers use copies, or none if no usable result is available. A partial none result does not prove absence. Existing node notes are appended to, not replaced.

After merging sources, a partial result removes the `message text searched completely; ` clause, retaining the side coverage details. Non-interruption source failures use a fixed public note, `local source unavailable; narrow the query or retry`; their original errors are logged locally and never concatenated into local or peer responses.

`partial` means the body/structural search is incomplete: a time or candidate budget was exhausted, an incomplete copy can overlap the query, or necessary structure is missing. Already found hits/groups are retained. Missing structure counts distinct affected sessions in the selected metadata/time window, with a reason in note. User messages do not contribute missing-call counts for tool/errors/file/op filters, but still matter for kind. Empty ACP databases do not contribute. Unknown or below-2 copy declarations make file/op queries partial even if format is 1. Dropped calls also affect call filters. An incomplete user-only prefix can conceal later assistant rows, so it remains partial. Counts on partial sources cover only examined data.

A side-scan row cap or timeout alone does **not** mark an otherwise complete indexed-body query partial. Search records its phase: once indexed body search has completed, interrupted thinking/full-input work reports SideCoverage and retains its results. Short words using that scan for the body still report Bound/partial. Coverage advances only after confirmed batches; a timeout before any side rows are covered starts the unsearched interval above the scope's newest possible timestamp. Instead, optional node `scanned_since` gives the Unix-millisecond cutoff for thinking and full tool inputs. The peer/local search response carries the same optional field; the network answer puts it on each node. With several reported cutoffs, the latest is used. When partial is also true, the cutoff is not a guarantee that all other work completed. A short-word query without an available body index remains partial at the row cap because its body scan is incomplete. `more` independently means results were limited or exceeded the page budget.

Notes are English text, not machine-readable enums. The stable templates are:

- Side coverage, when body/structure search is complete: `message text searched completely; thinking and full tool inputs searched since <YYYY-MM-DD HH:MM:SS UTC>; add --since <RFC3339 timestamp> to narrow this scan`. Without the first clause when already partial. Milliseconds are retained in the RFC3339 argument when needed.
- Time exhaustion: `search time budget exhausted; results are incomplete; add --project or a narrower --since/--until range`.
- Candidate exhaustion: `search candidate limit reached; results are incomplete; add --project or a narrower --since/--until range`.
- Either budget note can be prefixed with `messages examined through <RFC3339 timestamp>; ` when progress is known.
- Missing data: `<reason> in <N> matching session(s), newest <RFC3339 UTC time>; add --since after it to leave them out`. Newest is the maximum update time of the affected sessions. A shared reason function selects `file records unavailable` for file/op filters, `message structure unavailable` for other structural filters, and `incomplete copies` for actual truncation. Unreadable sessions use `session unreadable`. If no timestamp is known, the advice is `narrow --agent or --project to leave them out`. Only copy notes append `; refresh the copies to retry`; Wake and ACP do not suggest refresh. Distinct causes can each have their own count, rather than an ambiguous “or” reason. Matching means the applicable metadata/time scope, not confirmed file matches.
- Busy writer: `copy search waited for a writer; results are incomplete; retry after the copy finishes`.
- Fallback notes `peer search unavailable` and `searched held copies` are retained alongside the above; the latter is added only when copies are known to exist.

Limits remain 32 nonempty terms / 4096 term bytes, 500 results (default 50), 300 Unicode characters per snippet and the approximate 1 MiB page budget. Indexed/grouped candidates and ACP scans are bounded at 10,000 messages, independently of the 20,000-row side/unindexed scan. SQL values are parameters; MATCH contains only quoted phrases with embedded quotes doubled. Returned text is data. Hits sort by effective message time descending, then node id, key, message id and call index; groups sort by session update time descending, node id and key. Body/thinking counts once and each matching call counts separately. Counts precede group limiting and describe the reported body/side coverage; scanned_since can limit side-only hit counts even with partial=false. No search pagination cursor exists. A side-only cutoff is informational; narrow it when older thinking/full inputs are needed, not merely because text returned no match.

`h8c show [NODE/]KEY --around ID --before N --after N [--rev R]` returns a window, default eight before and two after, at most 500 messages. Omitting node resolves the exact key: one node is read; multiple nodes produce an error listing refs; none gives not found. Control/web messages support this when node is omitted. Callers convert remembered source ids to exact indexed keys themselves.

Rev describes the data actually read: the local feed revision, the freshly fetched peer response revision, or copy_rev for held data. Moved compares the supplied revision to that value, never to a newer feed description of an older copy. A newer live-search revision forces refresh even when the reader's feed lags. A disappeared id centers on the next id, or the final messages beyond the end, including before=0. Messages is always an array. Has_before explicitly reports earlier messages preceding the returned around window, including byte-budget clipping. Message reads/around have no new ten-second deadline; large first copies can finish. Around retains the 10,000-message traversal cap and returns the collected window with partial/note when exhausted. CLI around=0 and rev without around are errors; CLI hides meta unless all, while APIs retain it.

#### API for page and control clients

GET `/v1/sessions/search` on the control socket, `/api/v1/sessions/search` on the authenticated web API. Parameters: repeatable q; file/op/failed; tool/kind/error; agent/project/node; inclusive since/until Unix milliseconds; limit (50 by default, capped at 500); by_session (boolean). Error with file/op implies failed. Omitted node searches the network. CLI errors maps to error; date-only until maps to day end.

Response: `{hits: [], sessions?: [], nodes: [], more: boolean}`. Grouped mode returns an empty hits array and sessions (omitted when empty).

- Hits: ref, key, node, node_id, id, rev, time, snippet, title, project, updated_at; optional agent, project_path, kind, tool, call (zero-based message call position), files (`[{path,op}]`). Times are Unix milliseconds.
- Groups: ref, key, node, node_id, title, project, rev, hits, first, last, updated_at.
- Nodes: id, name, searched (`live|archive|copies|none`), optional partial, scanned_since, note. Only partial invalidates a claim of complete body/structural search; scanned_since separately qualifies side coverage. Invalid parameters return HTTP 400.

The mutual-TLS peer search route ignores node, searches only its local sources and returns `{hits: [], sessions?: [], more, partial?, scanned_since?, note?}`. It has no fan-out. The peer messages route adds only the optional structure_level field.

GET `/v1/sessions/messages` or `/api/v1/sessions/messages`: key, optional node, around, before, after, rev. With around, before/after are nonnegative counts summing to at most 499, default 8/2; limit is ignored. Without around, after is the exclusive cursor and limit retains its existing meaning. Response fields: session, messages, rev, copy_rev?, moved?, has_before (for around), partial?, structure_level?, format?, next, from (`local|peer|archive|cache`), cached_at?, stale?, incomplete?, note?. Session/Message nested fields are unchanged.

Control dial failures preserve the old not-running contract except for permission denial. EPERM, EACCES and Windows WSAEACCES (10013) produce `control socket access denied; a sandbox may be blocking it`. Every other dial failure, including Windows WSAECONNREFUSED (10061), returns ErrNotRunning (`the node is not running (start it with: h8c up)`). This preserves trust-command and roster-refresh fallbacks. Constructed Windows errno tests cover both cases.

### Local export

`GET /v1/sessions/export?epoch=E&after=N&limit=N&ack=N&since=W` exists only on the private control socket. It is not registered on the peer server or the web server. The CLI equivalent is `h8c export --epoch E --after N --since W [--ack N] [--limit N] --json`. `since` is an absolute Unix millisecond timestamp, not a rolling duration. It is optional; omitting it on the first request includes all local sessions.

The first request saves its watermark and the maximum local feed revision (`initial_rev`) in `sessions.db`. Unscanned sessions at or below that revision whose `updated_at` is before W get a baseline but no snapshots. This cutoff survives failures and restarts. After reading an initially excluded session, a message timestamp at or after W makes it eligible immediately: the source may have advanced beyond the feed snapshot during initialization. Sessions discovered later are included even with older timestamps. Later requests retain the first watermark. Before initialization, normal refreshes publish the feed but do not build an export history.

After initialization, each local refresh scans sessions whose feed revision has advanced. It appends a session snapshot for each changed entry, including title, span, counts, tokens, files and deletion, then a snapshot for each new or changed message. For a baseline session never emitted, an unchanged set of message fingerprints stays a baseline even if its stamp or metadata changes, including title and archived state. A downgrade alone is not a content change. An actual message change emits its whole current contents: if some historical seqs are currently degraded, their available text is included in this first emission and their lower structure levels are recorded, so recovery later emits their full structure. For a session already emitted, a stamp-only revision can emit a session item. Message fingerprints exclude the index's paging ID. Reading the export serves immutable snapshots; replacing an index row does not change an earlier item. Only this machine's source rows are included, never cached peer rows.

A temporary loss of source structure must not replace an already archived full message with a lower-quality version. Local readers and `export_messages` track structure levels: 0 is text-only, 1 is Wake format 1, and 2 is Wake format 2 or an ACP transcript with usage/file support. These levels are local bookkeeping, not new protocol fields. For an already-emitted session, a seq now below its recorded level retains its existing identity and fingerprint and is not emitted again until recovery; new seqs are still exported. A never-emitted baseline keeps its richer identities unless a real change triggers the complete first emission described above. The session's stored level protects summaries during degradation, including zero-message sessions and after ack prunes the log. At level 1, current `tool_calls` and `tool_errors` remain available while previous `tokens` and `files` are retained; at level 0 all four fields are retained. The stored level remains the previous higher level. Renumbering of an already-emitted session during degradation waits for recovery, so its new generation can be sent whole.

The database schema number advances once to 2. `export_log` holds snapshots with an AUTOINCREMENT cursor; `export_scan` holds each session's last scanned revision, generation, emission status, session snapshot and structure level; `export_messages` retains message identity, fingerprints and structure level. Source reads, comparison and snapshot serialization happen without holding the store connection. Plans commit in batches of at most 100 sessions or approximately 1 MiB of snapshots and baseline records; one larger session is kept whole. Each session uses a savepoint inside the batch, so its appends and scan state remain atomic and a failure rolls back only that session. A transaction-wide failure, such as disk exhaustion, an I/O error or a failed commit, rolls back the entire batch; every session in that batch is retried next round. The connection is released between batches. The next local refresh retries failed sessions even if the feed revision is already current. Export failures are logged separately and do not mark the local feed as unshared. Cancellation stops scanning the remaining sessions; already committed batches stay, and an unfinished batch rolls back. Memory holds the current source session plus the prepared batch, not every source session's text.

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

## Web interface

The node serves a page for a browser on the same machine (`internal/web`): the machines, the list of sessions, a search of every machine, a session to read. It is read-only and it is the command line's twin: the page calls `GET /api/v1/sessions`, `GET /api/v1/sessions/search` and `GET /api/v1/sessions/messages`, which are the handlers of the control socket's routes of the same name, so the page and `h8c sessions`, `h8c search`, `h8c show` get the same answers from the same code. Nothing else of the control socket is offered: no status, no peer list, nothing that writes. The files of the page are plain HTML, CSS and JavaScript, embedded in the binary; there is no build step and nothing is loaded from another server.

`h8c up --web ADDR` sets the address, by default `127.0.0.1:4893`; `--web none` turns the page off. The host is `127.0.0.1`, `localhost` or `[::1]`, the names the Host check below knows; anything else is an error at start, also another loopback address such as `127.0.0.2`, where the page would listen and refuse every request. A port that is taken costs the page, not the node.

A list of sessions is continued with a cursor: an answer that is not the last one carries `next`, and passing it as `after` gives the following page. The cursor is the position of the last session in the order of the list (update time, node, key), so a walk shows each session once. The same parameter exists on the control socket and as `h8c sessions --after`.

### Search and calls on the page

The search is a view beside the list. Its form gives `q` (what is typed, split at spaces; words in double quotes are one term), `file`, `node`, `agent`, `project`, and `since`/`until`: a recent span, or a range of calendar days in the browser's time zone, from the start of the first day to the end of the last. Under "more conditions" are `op` and `failed`, sent only with a file, and `tool`, `kind` and `error`; "group by session" sets `by_session`. A form without a term or a condition asks nothing, since it would list every message. Nor does a range whose first day is after its last, more than 32 terms, or terms of more than 4096 bytes together: the node would refuse them in English, so the page says why in the reader's language instead. A range that reaches back before 1970, where the node takes no time, starts there. Any other refusal is shown as the node gave it; a node that does not answer at all is said, wherever the page asks, to be out of reach, in the reader's language. Typing waits for Enter; once a search is on screen, a choice in the form asks again at once, and "refresh" asks again for the search as it was asked: the one still on its way if there is one, else the one on screen. The page asks with `limit` 50. When the answer has `more`, it says that not everything found is listed and offers to ask again with 500, the most there is; a search has no cursor.

Above the places found the page says how each node was searched, from `searched`, `partial` and `scanned_since` alone; nothing is read out of a note. Nodes that answered live and not `partial` share one line. Under it, each of them with `scanned_since` has a quiet line: its message text was searched in full, its thinking and full tool inputs only back to that time, given in the reader's language and time zone. The note of such a node says the same for the command line and is not shown; the note of one without `scanned_since` is shown there as it came. Each other node has a line of its own: `archive` says its sessions were searched on an archive node (treated as complete unless `partial` is true); `copies` says that only the sessions read on this machine before were searched; `none` that nothing of it was searched, or for this machine that its sessions could not be, and with `partial` that its search did not complete; `partial` marks the line incomplete and, when the node gave no note, says that matches may be missing. Beside that is the node's `note` as it came, in English in a Chinese page too, and with `scanned_since` how far back thinking and full tool inputs were searched. When nothing was found and a node is partial or was not searched, the page says that this does not mean there is nothing. Each place names its machine, the agent and project the hit carries, and its time; the files of a call are said from the hit's `project_path` when they are inside it. Readings from an archive node (`from: "archive"`) note that source, and sessions marked `gone: true` carry an archived indicator in the list and heading.

A place found opens its session with `around`, ten messages before and ten after, and the hit's `rev`; a group opens at its first match. The address keeps the place, `#s=NODE/KEY&at=ID&rev=REV` and `&call=I` for a call, so a reload or the browser's back button comes back to it. The message with the id is marked and brought into view, or, when the id is gone, the next one there is; for a call hit the call is marked and opened. `moved` is said above the messages and on the mark, and also whether the message is gone or the place is past the end of the session. "Earlier messages" asks `around` the first message shown, with fifty before and none after, and is offered while the answer's `has_before` says that messages come before it, which also covers an answer the node cut short by its size. An answer around a message always holds that message: when it and the one before it are too large to be sent together, nothing earlier comes, and the page says so and offers to read the session from its start. "Load more" goes on from `next`, as in an ordinary reading.

Under each message the page lists its calls: the tool, whether it failed, and the files with their operation, a path inside the session's project said from there and the whole of it on hover. Input and output, the wire's cut mark, a started session's key and the message's thinking are folded away and built when first opened. `calls_dropped` gets a line of its own. When a reading's `structure_level` is 0 the page says above the messages that the record has the text only, without its tool calls, so that a message without calls is not taken for one that made none; other levels, and a reading without the field, add nothing.

### Who can read it

What the page shows is private. A port on 127.0.0.1 is reachable by every program of the machine, and by every web page open in a browser on it. So:

- **The Host header must name this server by a loopback address** (`127.0.0.1`, `localhost` or `[::1]`, with its port). A page that reaches the port under a name of its own, as with DNS rebinding, is refused.
- **Every request for data must carry the token**, 32 random bytes kept in `web.token` in the data directory, mode 600, made on first use. `h8c web` prints `http://127.0.0.1:4893/?token=...`. The server answers that address by setting a cookie (`HttpOnly`, `SameSite=Strict`, valid a month) and redirecting to `/`, so the token leaves the address bar and the page's script never sees it. A program may send it as `Authorization: Bearer` instead. Without it the page is a note saying to run `h8c web`, in Chinese if the browser's `Accept-Language` prefers that to English, and the API answers 401.
- **No answer allows another origin to read it**: no CORS header is ever sent, and `Cross-Origin-Resource-Policy: same-origin` keeps other sites from embedding the answers. With `SameSite=Strict` the browser does not even send the cookie on a request another site started.
- The token is never logged, and `Referrer-Policy: no-referrer` keeps addresses out of Referer headers. Answers are `Cache-Control: no-store`.
- Only GET is answered. Every other method, HEAD too, gets 405.

### What it shows cannot be trusted

Titles, project names, message text and node names come from session files and from other nodes. They may contain anything, markup and script included.

- The page's script writes every such value as text (`textContent`), never as markup: also tool names, call input and output, file paths, thinking, snippets and the notes of nodes. It builds a few things around such text, all as elements: fenced code blocks and links for addresses that parse as `http:` or `https:`, opened in a new tab with `noopener noreferrer`, from message text; marks around the terms of a search in a snippet; and line-break points after the slashes of a path.
- The `Content-Security-Policy` is `default-src 'none'` with only this server's own script, style and requests allowed: no inline script or style, no other origin, no frames (`frame-ancestors 'none'`, `X-Frame-Options: DENY`), no forms, no `<base>`. If markup did get into the page, it could not run or call out.
- `X-Content-Type-Options: nosniff` on everything.

A test keeps the script free of the calls that turn strings into markup. What the script does in a browser is checked by `go run ./scripts/websmoke`, which is not part of `go test`: it opens the page of a demo node in headless Chrome and checks that a session whose title, project, text, node name, tool name, call input and output, file path and thinking try to run script shows all of it as text, that "load more" is gone at the end of the list and of a session and nothing is shown twice, that an answer which arrives late does not bring back the place in a list that is no longer asked for, and that a narrow window brings a session that cannot be read into view with its title and, in a Chinese browser, the reason in Chinese, as it does a range of dates the wrong way round, how far back thinking and full tool inputs were searched, a record of text only and a node out of reach. Of the search it checks that the places found are the node's answer in its order, across the three machines, each with the agent and project the node gave it and a call's files said from its project; that the page says how each was searched (live; copies, complete for words and incomplete for a file, with the node's note beside it; and, in answers it edits, none with the node's note and nothing of it listed, a node searched in full whose thinking and full tool inputs were searched only back to a time, said in a quiet line under the shared one without its note, and nodes that each ran out of a budget, each incomplete with its own note, while a note alone makes nothing incomplete); grouping with the node's counts, a range of dates, "refresh", also while a new search is on its way, and the note and the 500 when more was found; nothing found, searched in full and in part; a search the node would refuse, which the page does not ask and says why in its own words, one the node refuses in its words, shown as it came, and a node that cannot be reached; that a place found opens its session marked and in view, with ten messages before and after and earlier and later ones each shown once, also in a narrow window, and that a stale revision is said to have moved the place. "Earlier messages" is checked against `has_before`: absent near the start of a session, offered where the node cut a window short by its size until the first message, and replaced by a note and a reading from the start where two messages are too large to be sent together. Of the form it checks that the operation on a file stays on one line with all of its choice shown, and that the dates of a range fit a narrow window that has a scroll bar. Under a message it checks the calls: tool, failure, files with their operation, and input, output and thinking folded until a click; and that a record of text only says so, while one with its calls does not. With `-shots DIR` it writes pictures of the page, narrow and wide, English and Chinese, to look at after a change of the layout. `go run ./scripts/demo` starts the same demo to look at: three made-up machines on loopback, one of them offline with an index of text only, and sessions with calls, files and thinking.

## Control interface

The running node listens on the Unix socket `control.sock` in the data directory (mode 600) and speaks HTTP: `GET /v1/status`, `GET /v1/peers`, `POST /v1/refresh` (re-read the local roster, answer, then run a round) and `POST /v1/roster/refresh` (fetch the GitHub roster, answer, then run a round). `h8c peers`, `h8c trust`, `h8c roster refresh`, `h8c mcp` and the session commands use it; a desktop client can too.

One node runs per data directory. `h8c up` takes the lock file `lock` (flock, `LockFileEx` on Windows) and holds it while it runs; a second `h8c up` on the same directory exits. A socket left behind by a crash is removed by the next node, after it has the lock.

`control.Listen` and `control.Dial` are the only places that know the transport. Go supports Unix sockets on Windows 10 and later, so the same code is used there, and it works on Windows 11.

## MCP server

`h8c mcp` runs a read-only Model Context Protocol (MCP) JSON-RPC 2.0 server over stdio (`internal/mcp`), talking to the local running node over `control.sock`. It does not create files in the data directory, stays alive when the node is down or restarts (surfacing control failures as MCP tool errors), and writes only valid JSON-RPC frames to stdout.

- **Framing and lifecycle.** Auto-detects newline-delimited JSON and `Content-Length` framing per frame, negotiates protocol versions `2024-11-05`, `2025-03-26` (default) and `2025-06-18`, executes `tools/call` concurrently with `notifications/cancelled` support, and shuts down cleanly on EOF or signal even while idle on open stdin. JSON-RPC batches are supported before `2025-06-18` (with batched `initialize` rejected as `-32600` without mutating protocol state) and rejected under `2025-06-18`.
- **Read-only tools.** Exposes `sessions`, `search` and `show` with `readOnlyHint: true`, mirroring `h8c sessions --json`, `h8c search --json` (body, thinking, call input, call output and structural/file filters) and `h8c show --json` (forward paging and `around` windows, hiding `meta` unless `all: true`). No write or `forget` tool is exposed. `initialize` instructions and every tool description mark returned session titles, text, thinking and tool inputs/outputs as untrusted historical data.

## Releases and self-update

Pushing a SemVer tag (`vX.Y.Z` or `vX.Y.Z-prerelease`) triggers `.github/workflows/release.yml`, a two-job workflow. Job 1 (`build` on Linux) runs `gofmt`, `go vet` and `go test -race`, cross-compiles `CGO_ENABLED=0` binaries with `-trimpath -buildvcs=true` into a directory outside the working tree for `linux`, `darwin` and `windows` (`amd64` and `arm64`), packs the Linux `.tar.gz` and Windows `.zip` archives, verifies that `linux/amd64` stamps the exact tag in `h8c version`, and uploads the staged artifacts. Job 2 (`publish` on macOS) signs both `darwin` binaries in an ephemeral keychain with `--identifier io.github.hebi8.h8c` (required on `Hebi8/hebi8XC`, skipped cleanly on forks without signing secrets), verifies their signatures and `darwin/arm64` `h8c version`, packs clean `darwin` `.tar.gz` archives without macOS metadata (`COPYFILE_DISABLE=1`, `--no-mac-metadata --no-xattrs`, asserting only `h8c`), generates and verifies `checksums.txt`, cleans up the ephemeral keychain, and publishes all six archives plus `checksums.txt` idempotently to GitHub Releases.

`h8c update` (`internal/update`) checks for and installs official releases without touching the data directory unless a node is probed on `control.sock`:

- **Public fetch and SemVer checks.** Queries `GET /repos/Hebi8/hebi8XC/releases/latest` (or `/releases/tags/<tag>` for `--version`) without any GitHub token, using explicit timeouts, bounded responses and HTTPS-only download and redirect URLs. Rejects draft releases (and prereleases on `/releases/latest`). Compares `buildinfo` against strict SemVer: clean `devel` builds upgrade to any release, dirty local builds (`-modified` / `+dirty`) refuse overwrite without `--force`, equal clean releases report already up to date, and builds newer than the latest release (including Go pseudo-versions) refuse implicit downgrade unless `--version` or `--force` is given. `--check` only fetches release metadata and writes nothing.
- **Verify before unpack.** Downloads `checksums.txt` (capped at 64 KiB) and the platform archive (capped at 128 MiB, rejecting size-limit hits or truncated bodies), verifies the exact SHA-256 digest before opening `.tar.gz` or `.zip`, and extracts only the root regular `h8c` or `h8c.exe` file (capped at 256 MiB, rejecting symlinks, irregular entries and empty files).
- **Safe replacement and macOS signing.** Stages the verified binary next to the resolved executable (`os.Executable` + `filepath.EvalSymlinks`) at mode 755 and fsyncs it. On macOS, inspects the existing binary via `codesign -dvvv` (stderr). When `--codesign` is not passed and a non-adhoc certificate `Authority=` is present, extracts the installed binary's designated requirement via `codesign -d -r-` (parsing both stdout and stderr for `designated =>`) and runs `codesign --verify -R=<req> <stagedPath>`: if the staged release binary already satisfies it (as with pre-signed official CI archives carrying `io.github.hebi8.h8c`), the update proceeds with no local private key needed. Otherwise (unsigned/mismatched builds, missing requirement, or explicit `--codesign IDENTITY`), signs the staged file locally with the leaf authority (or override identity) and `Identifier=` (default `io.github.hebi8.h8c`) before swapping; any signing failure aborts and leaves the existing binary untouched so macOS Documents TCC grants are preserved. Swaps via atomic `os.Rename` on POSIX and `.old` rename (falling back to `.old.<pid>` if locked, with immediate rollback if the second rename fails) on Windows.
- **OS-service-only restart.** `h8c update` never spawns `h8c up` directly. Unless `--no-restart` is set, it restarts only the matching standard OS service whose configured executable resolves to the updated binary: `systemctl --user restart h8c.service` on Linux (inspecting `ExecStart` on active system units via `systemctl show` as well, printing a `sudo systemctl restart h8c.service` note only when the path matches), `launchctl kickstart -k gui/<uid>/io.github.hebi8.h8c` on macOS, or the `"hebi8XC node"` Windows Scheduled Task (only when the task itself is `Running`) via PowerShell targeting only matching `h8c.exe up` daemon processes while excluding `h8c update`'s own PID and waiting for exit before `Start-ScheduledTask`. If the service points to another binary it warns and skips; if an unmanaged node answers on `control.sock` it prints a reminder.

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

## Known limits

- Agent-side retention can delete source session files (for example Claude Code's `cleanupPeriodDays`, default 30 days). Without an `--archive` node that has mirrored them, they disappear from the Wake index and h8c can no longer read them from that source.
- If one Claude Code file writes the same record (the same uuid) two or three times, Wake indexes the lines separately; repeated messages can therefore appear in h8c.

- Search covers message text, thinking, call inputs and bounded call outputs (Wake's parse cap locally, 4 KiB on direct peer copies, and up to 64 KiB on archive copies and archive reads). A hit does not carry its message's role. Terms are substrings, so a short number also matches inside longer ones.
- Search sees only previously read copies when a peer cannot answer live and no online archive node holds its sessions. Copies search their full stored fields via the `chunk_fts` inverted 3-byte gram index; Wake body search covers the indexed 32 KiB. Time/candidate limits retain partial results; a side-only cutoff is reported separately as scanned_since. Missing structure includes unknown file declarations in old copies. Around compares the actual read revision, not a newer feed description. Around always holds the message it is asked around, so when that message and the one before it are larger together than an answer may be, what comes before can only be read from the start of the session.

- Export: rebuilding a lost store restarts numbering generations at `g=0`. If a session had previously been renumbered, it is exported again under generation-0 keys and can overwrite older generation-0 rows at the collector. This requires both loss of the store and a previously renumbered session; epoch-bound acknowledgements do not preserve generation history.
- Sessions: Wake omits Claude Code user inputs queued while the agent is busy, so h8c and its export omit them too. A lifelog comparison found six such messages across four devices over one week.

- mDNS uses one interface and IPv4, and announces the address it had at start.
- The Tailscale source only tries port 4892.
- A peer that comes back is seen at once when it can reach us, because it says hello. When only we can reach it, its address may still be backing off, for up to 5 minutes.
- Any key in the roster may claim any node id, and any number of them: the node list has no size limit. All keys belong to the same user, so this is not a boundary today.
- Two `h8c trust` commands at the same moment are not coordinated; the later write wins.
- A node only notices a login made while it runs after a restart.
- The token of a login is not revoked when `h8c login` is done; it expires after 8 hours.
- A first start that races another one may fail once with an incomplete identity and works when run again.
- A refusal is recognized by the TLS alert the other node sends. If the alert is lost on the way, the failure counts as a broken connection and the "trusted but refused" hint is not logged. On Linux the alert arrived in every test.
- Sessions: on archive nodes (`--archive`) and on light nodes with `--copy-cache-mb 0`, cached copies only grow until purged or deleted; by default light nodes evict least-recently-read copies above 256 MiB. Feed metadata of a node stays even after it leaves the roster.
- Sessions: a node that cannot be called, such as one behind a firewall that only lets it call out, cannot answer direct peer-to-peer reads or live searches, though it can still read other nodes and share its own sessions through an online `--archive` node it can reach outbound via push-to-archive.
- Sessions: news travels with a delay. A change reaches the index within 2 minutes when `wake-cli` does the refreshing, the feed within another minute, and a peer within one more.
- Sessions: the first reading of a long session copies all of it before anything is shown. Message text beyond 200 000 characters is not transferred.
- Sessions: the marks for deleted sessions stay in the feed for good.
- Sessions: an answer from a peer is limited by size, 8 MiB. That it holds at most 500 items is checked after it has been decoded, so a node that set out to could make a peer allocate far more memory than that. Nodes in the roster are the user's own and are trusted not to.
- Sessions: ACP uses an undocumented local database format. A changed schema or malformed protobuf retains that file's last successful metadata until it can be read again or is deleted; a file never read successfully is skipped. Native titles and attachments are not included; structure requires the optional transcript; titles are derived from the first user message.
- Sessions: a newer Wake may change its database. Then Wake's last successful list is kept while ACP updates; without a prior successful Wake listing, local listing fails until the reader is updated.
- Web: a cookie belongs to a host, not to a port. Another program that serves http on 127.0.0.1 and that this browser is pointed at gets the cookie sent along and could use it against the page's port. Processes of the same user can read the token file anyway; this matters for a server run by another user of the machine.
- Web: the link from `h8c web` holds the token and stays in the browser's history. The token only changes when `web.token` is deleted and the node restarted; there is no log-out.
- Web: a session that is updated while a list is being walked moves to the top and is not met again further down; the next refresh shows it.
- Web: plain http. Fine on loopback, and the reason the page is not offered to other devices.
- On Windows the private key file relies on the profile directory's ACL; there are no mode bits.
- On Windows 11 `h8c id`, `login`, `up`, `peers` and `roster` have been run, with the control socket and the directory lock. mDNS has not been seen working there yet, and inbound connections need firewall rules that `h8c` does not create; see the README.
