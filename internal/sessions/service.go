package sessions

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// Interval is the time between two rounds of the service: look at the
	// sessions of this machine, then read what is new in the feeds of the
	// peers that are online.
	Interval = time.Minute
	// refreshEvery is how often the index of this machine is brought up to
	// date before it is looked at.
	refreshEvery = 2 * time.Minute
)

// Peer is another node as the service needs to know it.
type Peer struct {
	ID       string
	Name     string
	Online   bool
	Addr     string // where it answered last; empty if it was never reached
	Protocol int    // the protocol version it speaks
	Version  string // the build it runs, if it said
	Archive  bool   // whether the peer runs in archive mode
}

// Service is the session module of a node.
type Service struct {
	Self  Peer // this node; ID, Name and Version are used
	Store *Store
	// Protocol is the protocol version this node speaks. Sessions are only
	// exchanged with peers that speak the same one.
	Protocol int
	// Archive runs this node as an archive (full mirror) node.
	Archive bool
	// WebchatIngest enables POST /v1/sessions/webchat on control.sock only.
	WebchatIngest bool
	// CopyCacheBytes caps total cached cross-node message copies on non-archive
	// nodes (0 disables size eviction; ignored when Archive is true).
	CopyCacheBytes int64
	// Source is the session index of this machine, nil if it has none.
	Source Source
	// Refresh brings the index up to date and returns what the tool that
	// does it had to say. Nil if there is no such tool.
	Refresh func(ctx context.Context) (string, error)
	// Peers lists the other nodes.
	Peers func() []Peer
	// PeerByKey resolves the mTLS-verified Ed25519 public key of a calling peer
	// to its compatible Peer record.
	PeerByKey func(ed25519.PublicKey) (Peer, bool)
	// Fetch gets path from the peer at addr and decodes the JSON answer
	// into out. It fails if the node that answers is not the peer.
	Fetch func(ctx context.Context, peer Peer, path string, out any) error
	// Post sends a POST JSON request to peer and decodes its JSON answer into out.
	Post              func(ctx context.Context, peer Peer, path string, in, out any) error
	PeerSearchContext func(context.Context, time.Duration) (context.Context, context.CancelFunc)
	Now               func() time.Time
	Log               *slog.Logger

	mu             sync.Mutex
	unshared       string // why the sessions of this machine are not shared; "" if they are
	localReady     bool   // true once SetLocal has succeeded in this process
	refreshed      time.Time
	said           map[string]string // last message logged per subject
	pulling        sync.Mutex        // one feed is read at a time
	evictMu        sync.Mutex        // serialize copy eviction passes
	copying        map[[2]string]*copyLock
	probed         map[probedKey]probedState      // session revision last probed without newer structure/fidelity, per provider
	siblingMissing map[probedKey]siblingMissState // sibling archive negative cache for copy backfill
	lastPushSeen   map[string]time.Time           // peerID -> last inbound /v1/archive/push/* timestamp
	pushDrafts     map[[2]string]*pushDraft       // in-flight multi-page archive push copies
	pushCursors    map[string]pushCursor          // per-archive continuation cursor for candidate pagination
	pushMore       bool                           // last Round left more archive push work pending
}

type siblingMissState struct {
	epoch   string
	rev     int64
	retryAt time.Time
	misses  int
}

// copyLock coordinates readers, copy writers, and LRU evictors for one
// (node, key) cached copy without TOCTOU gaps.
type copyLock struct {
	cond     *sync.Cond
	readers  int
	writer   bool
	evicting bool
	waiting  int // active holders + waiters
}

func (s *Service) getCopyLockLocked(k [2]string) *copyLock {
	if s.copying == nil {
		s.copying = make(map[[2]string]*copyLock)
	}
	l := s.copying[k]
	if l == nil {
		l = &copyLock{cond: sync.NewCond(&s.mu)}
		s.copying[k] = l
	}
	l.waiting++
	return l
}

func (s *Service) putCopyLockLocked(k [2]string, l *copyLock) {
	l.waiting--
	if l.waiting == 0 {
		delete(s.copying, k)
	} else {
		l.cond.Broadcast()
	}
}

// lockCopy waits until no reader, copy writer, or evictor holds (node, key),
// then acquires an exclusive copy lock and returns its unlock function.
func (s *Service) lockCopy(node, key string) (unlock func()) {
	k := [2]string{node, key}
	s.mu.Lock()
	l := s.getCopyLockLocked(k)
	for l.writer || l.evicting || l.readers > 0 {
		l.cond.Wait()
	}
	l.writer = true
	s.mu.Unlock()

	return func() {
		s.mu.Lock()
		l.writer = false
		s.putCopyLockLocked(k, l)
		s.mu.Unlock()
	}
}

// lockCopyForRead acquires an exclusive copy lock and returns a downgrade
// function that atomically converts it into a shared read guard (preventing
// eviction or concurrent generation replacement during CachedMessages), plus
// an idempotent unlock function that releases whichever state is held.
func (s *Service) lockCopyForRead(node, key string) (downgrade func(), unlock func()) {
	k := [2]string{node, key}
	s.mu.Lock()
	l := s.getCopyLockLocked(k)
	for l.writer || l.evicting || l.readers > 0 {
		l.cond.Wait()
	}
	l.writer = true
	s.mu.Unlock()

	isWriter := true
	isReader := false
	released := false
	downgrade = func() {
		s.mu.Lock()
		if !released && isWriter {
			isWriter = false
			l.writer = false
			l.readers++
			isReader = true
			l.cond.Broadcast()
		}
		s.mu.Unlock()
	}
	unlock = func() {
		s.mu.Lock()
		if !released {
			released = true
			if isWriter {
				l.writer = false
			}
			if isReader {
				l.readers--
			}
			s.putCopyLockLocked(k, l)
		}
		s.mu.Unlock()
	}
	return downgrade, unlock
}

// tryLockEvict acquires an exclusive eviction lock for (node, key) without
// blocking. It returns (nil, false) if any reader, writer, evictor, or waiter
// currently references (node, key).
func (s *Service) tryLockEvict(node, key string) (unlock func(), ok bool) {
	k := [2]string{node, key}
	s.mu.Lock()
	if s.copying[k] != nil {
		s.mu.Unlock()
		return nil, false
	}
	l := s.getCopyLockLocked(k)
	l.evicting = true
	s.mu.Unlock()
	return func() {
		s.mu.Lock()
		l.evicting = false
		s.putCopyLockLocked(k, l)
		s.mu.Unlock()
	}, true
}

// say logs a message about a subject unless it is the one logged last.
func (s *Service) say(level slog.Level, subject, msg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.said == nil {
		s.said = make(map[string]string)
	}
	if s.said[subject] == msg {
		return
	}
	s.said[subject] = msg
	if msg != "" {
		s.Log.Log(context.Background(), level, msg)
	}
}

// Round does what is due: SyncLocal, then Pull for every peer that is
// online and can be reached, followed by eager mirroring on archive nodes
// or archive feed relay and LRU copy eviction on light nodes.
func (s *Service) Round(ctx context.Context) {
	s.SyncLocal(ctx)
	peers := s.Peers()
	s.retryPendingForgets(ctx, peers)
	for _, p := range peers {
		if !p.Online || p.Addr == "" || p.Protocol != s.Protocol || ctx.Err() != nil {
			continue
		}
		if err := s.Pull(ctx, p); err != nil {
			s.say(slog.LevelWarn, "pull "+p.ID, fmt.Sprintf("sessions of %s not updated: %v", p.Name, err))
		} else {
			s.say(slog.LevelInfo, "pull "+p.ID, "")
		}
	}
	pushMore := false
	if s.canPushLocal(ctx) {
		for _, p := range s.archivePeers(peers, s.Self.ID) {
			if ctx.Err() != nil {
				break
			}
			more, err := s.PushArchive(ctx, p)
			if err != nil {
				s.say(slog.LevelWarn, "push "+p.ID, fmt.Sprintf("archive push to %s failed: %v", p.Name, err))
			} else {
				s.say(slog.LevelInfo, "push "+p.ID, "")
				pushMore = pushMore || more
			}
		}
	}
	s.setPushMore(pushMore)
	unreachableArchives := make(map[string]bool)
	for _, p := range s.archivePeers(peers, s.Self.ID) {
		if ctx.Err() != nil {
			break
		}
		if err := s.PullArchive(ctx, p); err != nil {
			unreachableArchives[p.ID] = true
			s.say(slog.LevelWarn, "archive "+p.ID, fmt.Sprintf("archive from %s not updated: %v", p.Name, err))
		} else {
			s.say(slog.LevelInfo, "archive "+p.ID, "")
		}
	}
	if s.Archive {
		s.mirrorWithSkip(ctx, unreachableArchives)
		return
	}
	s.evictCopies(ctx, "", "")
}

// localNote returns why the sessions of this machine are not shared, or "".
func (s *Service) localNote() string {
	if s.Source == nil {
		if s.Archive {
			return ""
		}
		return ErrNoIndex.Error()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.unshared
}

func (s *Service) setLocalNote(note string) {
	s.mu.Lock()
	s.unshared = note
	s.mu.Unlock()
}

func (s *Service) setLocalReady(ready bool) {
	s.mu.Lock()
	s.localReady = ready
	s.mu.Unlock()
}

func (s *Service) canPushLocal(ctx context.Context) bool {
	if s.Source == nil || s.Post == nil {
		return false
	}
	s.mu.Lock()
	ready := s.localReady
	s.mu.Unlock()
	if ready {
		return true
	}
	hasFeed, err := s.Store.HasLocalFeed(ctx, s.Self.ID)
	return err == nil && hasFeed
}

// SyncLocal makes the feed of this machine match its index, after bringing
// the index up to date if that is due. Without an index it does nothing.
// A failure leaves the feed as it was: an index that cannot be read right
// now is no reason to tell the peers that every session is gone.
func (s *Service) SyncLocal(ctx context.Context) {
	if s.Source == nil {
		return
	}
	if s.Refresh != nil && s.dueRefresh() {
		if said, err := s.Refresh(ctx); err != nil {
			s.say(slog.LevelWarn, "refresh", "session index not refreshed: "+err.Error())
		} else {
			s.say(slog.LevelInfo, "refresh", "")
			s.Log.Debug("session index refreshed", "said", said)
		}
	}
	if err := s.RefreshLocal(ctx); err != nil {
		level := slog.LevelWarn
		if errors.Is(err, ErrNoIndex) {
			level = slog.LevelInfo
		}
		s.say(level, "source", "sessions of this machine are not shared: "+err.Error())
		s.setLocalNote(err.Error())
	}
}

// RefreshLocal reads the local index and updates the feed. Once Export has
// initialized its watermark, it also snapshots changed local sessions. It does
// not invoke the external indexer. A failed export scan is logged separately and retried
// even if the feed revision does not change on the next refresh.
func (s *Service) RefreshLocal(ctx context.Context) error {
	s.Store.exportMu.Lock()
	defer s.Store.exportMu.Unlock()
	return s.refreshLocal(ctx)
}

// refreshLocal runs with Store.exportMu held, also during first Export.
func (s *Service) refreshLocal(ctx context.Context) error {
	if s.Source == nil {
		if s.Archive {
			s.setLocalNote("")
			return nil
		}
		return ErrNoIndex
	}
	current, err := s.Source.Sessions(ctx)
	if err != nil {
		if s.Archive && errors.Is(err, ErrNoIndex) {
			s.setLocalNote("")
			s.say(slog.LevelInfo, "source", "archive node has no local session index (0 local sessions)")
			return nil
		}
		return err
	}
	var covers func(string) bool
	if sc, ok := s.Source.(interface{ CoversKey(string) bool }); ok {
		covers = sc.CoversKey
	}
	changed, err := s.Store.SetLocalScoped(ctx, s.Self.ID, current, covers)
	if err != nil {
		return fmt.Errorf("session feed not updated: %w", err)
	}
	s.setLocalReady(true)
	if err := s.Store.scanExport(ctx, s.Self.ID, s.Source, nil); err != nil {
		s.say(slog.LevelWarn, "export", err.Error())
	} else {
		s.say(slog.LevelInfo, "export", "")
	}
	if stale, ok := s.Source.(interface{ Stale() error }); ok && stale.Stale() != nil {
		return fmt.Errorf("showing the last list of a source that cannot be read: %w", stale.Stale())
	}
	s.setLocalNote("")
	s.say(slog.LevelInfo, "source", fmt.Sprintf("sharing the sessions of this machine (%d)", len(current)))
	if changed > 0 {
		s.Log.Debug("session feed updated", "sessions", len(current), "changed", changed)
	}
	return nil
}

// Export returns immutable local snapshots, never peer copies. The first call
// refreshes the local feed, establishes Since and scans its baseline in bounded batches.
// Further calls read the log even if the index is temporarily unavailable;
// RefreshLocal (also called by SyncLocal) appends subsequent changes.
func (s *Service) Export(ctx context.Context, options ExportOptions) (ExportPage, error) {
	s.Store.exportMu.Lock()
	defer s.Store.exportMu.Unlock()
	active, err := s.Store.exportActive(ctx)
	if err != nil {
		return ExportPage{}, err
	}
	if !active {
		if err := s.refreshLocal(ctx); err != nil {
			return ExportPage{}, err
		}
		if err := s.Store.scanExport(ctx, s.Self.ID, s.Source, &options); err != nil {
			s.say(slog.LevelWarn, "export", err.Error())
		}
		// These may belong to a lost store. They cannot acknowledge this
		// epoch's newly created snapshots before the caller has seen them.
		options.After, options.Ack = 0, nil
	}
	return s.Store.exportPage(ctx, options)
}

func (s *Service) dueRefresh() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.Now()
	if !s.refreshed.IsZero() && now.Sub(s.refreshed) < refreshEvery {
		return false
	}
	s.refreshed = now
	return true
}

// changesPage is the answer of GET /v1/sessions between nodes.
type changesPage struct {
	Epoch   string   `json:"epoch"`
	Changes []Change `json:"changes"`
	More    bool     `json:"more"`
}

// messagesPage is the answer of GET /v1/sessions/messages between nodes.
// Epoch and Rev say which feed, and which revision of the session in it,
// the messages belong to. Epoch was added later and may be missing.
type messagesPage struct {
	StructureLevel  *int      `json:"structure_level,omitempty"`
	Format          int       `json:"format,omitempty"`
	Epoch           string    `json:"epoch"`
	Rev             int64     `json:"rev"`
	Messages        []Message `json:"messages"`
	More            bool      `json:"more"`
	Incomplete      bool      `json:"incomplete,omitempty"`
	Stale           bool      `json:"stale,omitempty"`
	ArchiveFidelity bool      `json:"archive_fidelity,omitempty"`
	Unchanged       bool      `json:"unchanged,omitempty"`
}

// fit returns how many of the items fit into PageBudget bytes of JSON, at
// least one.
func fit[T any](items []T) int {
	size := 0
	for n, item := range items {
		raw, _ := json.Marshal(item)
		size += len(raw) + 1
		if size > PageBudget && n > 0 {
			return n
		}
	}
	return len(items)
}

// page cuts items, which were read with one more than limit to see whether
// there are more, down to limit and to PageBudget.
func page[T any](items []T, limit int) ([]T, bool) {
	more := len(items) > limit
	if more {
		items = items[:limit]
	}
	if n := fit(items); n < len(items) {
		return items[:n], true
	}
	return items, more
}

// limitParam reads a page size, between 1 and MaxPage.
func limitParam(text string, fallback int) int {
	n, err := strconv.Atoi(text)
	if err != nil || n < 1 {
		n = fallback
	}
	return min(n, MaxPage)
}

// LocalChanges answers a peer that reads this node's feed: the entries
// above revision after.
func (s *Service) LocalChanges(ctx context.Context, after int64, limit int) (changesPage, error) {
	epoch, err := s.Store.FeedEpoch()
	if err != nil {
		return changesPage{}, err
	}
	changes, err := s.Store.Changes(ctx, s.Self.ID, after, limit+1)
	if err != nil {
		return changesPage{}, err
	}
	changes, more := page(changes, limit)
	if changes == nil {
		changes = []Change{}
	}
	return changesPage{Epoch: epoch, Changes: changes, More: more}, nil
}

// LocalMessages answers a peer that reads a session of this machine. Only
// sessions that are in the feed can be read.
func (s *Service) LocalMessages(ctx context.Context, key string, after int64, limit int) (messagesPage, error) {
	return s.localMessages(ctx, key, after, limit, clampMessage, false)
}

// LocalArchiveMessages reads a local session page with ArchiveCallBytes (64 KiB)
// call fidelity for outbound archive push and /v1/sessions/messages?archive=1.
func (s *Service) LocalArchiveMessages(ctx context.Context, key string, after int64, limit int) (messagesPage, error) {
	return s.localMessages(ctx, key, after, limit, clampArchiveMessage, true)
}

// LocalArchiveMessagesIfMatch verifies whether the entire local session under
// 64 KiB archive clamping ends at wantLastID with rolling hash wantHash. On an
// exact end-to-end match it returns an empty Unchanged=true page so an archive
// mirror can promote fidelity in place without transferring message payloads;
// otherwise it falls back to LocalArchiveMessages(ctx, key, 0, limit).
func (s *Service) LocalArchiveMessagesIfMatch(ctx context.Context, key string, limit int, wantLastID int64, wantHash string) (messagesPage, error) {
	if s.Source == nil {
		return messagesPage{}, ErrNotFound
	}
	epoch, err := s.Store.FeedEpoch()
	if err != nil {
		return messagesPage{}, err
	}
	sess, rev, ok, err := s.Store.Lookup(ctx, s.Self.ID, key)
	if err != nil {
		return messagesPage{}, err
	}
	if !ok {
		return messagesPage{}, ErrNotFound
	}
	ing := newCopyIngester(clampArchiveMessage, 0, 0, "")
	format := 0
	var level *int
	hasMsgs := false
	matched := false
	for page := 0; page < maxCopyPages; page++ {
		msgs, more, err := s.Source.Messages(ctx, key, ing.lastID, MaxPage, PageBudget)
		if err != nil {
			return messagesPage{}, err
		}
		if len(msgs) > 0 {
			hasMsgs = true
			pageFormat := messageFormat(msgs)
			pageLevel := structureLevel(sess, msgs)
			if page == 0 {
				format = pageFormat
				level = pageLevel
			} else {
				format = min(format, pageFormat)
				level = minLevelPtr(level, pageLevel)
			}
		} else if page == 0 {
			format = 0
			level = structureLevel(sess, msgs)
		}
		exceededID := false
		for _, m := range msgs {
			if m.ID > wantLastID {
				exceededID = true
				break
			}
		}
		if exceededID {
			break
		}
		if _, err := ing.ingestPage(msgs); err != nil {
			break
		}
		if ing.cutAtMax {
			break
		}
		if !more || len(msgs) == 0 {
			if hasMsgs && ing.lastID == wantLastID && ing.prefixHash == wantHash {
				matched = true
			}
			break
		}
	}
	if matched {
		return messagesPage{
			Epoch:           epoch,
			Rev:             rev,
			Messages:        []Message{},
			More:            false,
			Format:          format,
			StructureLevel:  level,
			ArchiveFidelity: true,
			Unchanged:       true,
		}, nil
	}
	return s.LocalArchiveMessages(ctx, key, 0, limit)
}

func (s *Service) localMessages(ctx context.Context, key string, after int64, limit int, clampFn func(Message) Message, archiveFidelity bool) (messagesPage, error) {
	if s.Source == nil {
		return messagesPage{}, ErrNotFound
	}
	var (
		epoch string
		sess  Session
		rev   int64
		msgs  []Message
		more  bool
		ok    bool
		err   error
	)
	if strings.HasPrefix(key, "webchat:") {
		var meta sessionMeta
		epoch, meta, ok, msgs, more, err = s.Store.readWebchatSnapshot(ctx, s.Self.ID, key, after, limit, PageBudget)
		if err != nil {
			return messagesPage{}, err
		}
		if !ok || meta.Gone {
			return messagesPage{}, ErrNotFound
		}
		sess, rev = meta.Session, meta.Rev
	} else {
		epoch, err = s.Store.FeedEpoch()
		if err != nil {
			return messagesPage{}, err
		}
		sess, rev, ok, err = s.Store.Lookup(ctx, s.Self.ID, key)
		if err != nil {
			return messagesPage{}, err
		}
		if !ok {
			return messagesPage{}, ErrNotFound
		}
		msgs, more, err = s.Source.Messages(ctx, key, after, limit, PageBudget)
		if err != nil {
			return messagesPage{}, err
		}
	}
	if msgs == nil {
		msgs = []Message{}
	}
	format := messageFormat(msgs)
	for i := range msgs {
		msgs[i] = clampFn(msgs[i])
	}
	return messagesPage{
		Epoch:           epoch,
		Rev:             rev,
		Messages:        msgs,
		More:            more,
		Format:          format,
		StructureLevel:  structureLevel(sess, msgs),
		ArchiveFidelity: archiveFidelity,
	}, nil
}

// maxPullPages bounds one Pull. A feed longer than that is continued in
// the next round.
const maxPullPages = 1000

// Pull reads what is new in the feed of a peer into the store.
func (s *Service) Pull(ctx context.Context, p Peer) error {
	s.pulling.Lock()
	defer s.pulling.Unlock()
	feed, err := s.Store.Feed(ctx, p.ID)
	if err != nil {
		return err
	}
	cursor, epoch := feed.Cursor, feed.Epoch
	for range maxPullPages {
		var pg changesPage
		path := "/v1/sessions?after=" + strconv.FormatInt(cursor, 10) + "&limit=" + strconv.Itoa(MaxPage)
		if err := s.Fetch(ctx, p, path, &pg); err != nil {
			return err
		}
		if pg.Epoch == "" || len(pg.Changes) > MaxPage {
			return errors.New("the answer is not a page of a session feed")
		}
		if pg.Epoch != epoch {
			// Another feed than the one on record: what was read so far
			// does not apply. applyRemote handles the reset; start over from 0.
			if cursor != 0 {
				cursor, epoch = 0, pg.Epoch
				if err := s.Store.applyRemote(ctx, p.ID, p.Name, epoch, nil, 0, false, s.Archive); err != nil {
					return err
				}
				continue
			}
			epoch = pg.Epoch
		}
		next := cursor
		for _, c := range pg.Changes {
			if c.Rev <= next {
				return errors.New("the feed does not go forward")
			}
			next = c.Rev
		}
		// An answer with nothing in it that promises more would never end.
		done := !pg.More || len(pg.Changes) == 0
		if err := s.Store.applyRemote(ctx, p.ID, p.Name, epoch, pg.Changes, next, done, s.Archive); err != nil {
			return err
		}
		cursor = next
		if done {
			return nil
		}
	}
	return nil
}

// Node is a node as a listing shows it.
type Node struct {
	ID       string     `json:"id"`
	Name     string     `json:"name"`
	Self     bool       `json:"self,omitempty"`
	Online   bool       `json:"online"`
	Archive  bool       `json:"archive,omitempty"`
	SyncedAt *time.Time `json:"synced_at,omitempty"` // when its sessions were last read; not set for this node
	Sessions int        `json:"sessions"`
	Protocol int        `json:"protocol,omitempty"` // the protocol version it speaks, if it is a peer now
	Version  string     `json:"version,omitempty"`  // the build it runs, if it said
	// Incompatible means it speaks another protocol than this node, so its
	// sessions are no longer read; what was read before is still shown.
	Incompatible bool `json:"incompatible,omitempty"`
	// Note says, for this node, why the sessions of its machine are not
	// shared, if they are not.
	Note string `json:"note,omitempty"`
}

// Entry is one session in a listing.
type Entry struct {
	Ref          string    `json:"ref"` // what h8c show takes
	NodeID       string    `json:"node_id"`
	Node         string    `json:"node"`
	Online       bool      `json:"online"`
	Incompatible bool      `json:"incompatible,omitempty"`
	Gone         bool      `json:"gone,omitempty"`
	Key          string    `json:"key"`
	Agent        string    `json:"agent"`
	Title        string    `json:"title"`
	Project      string    `json:"project"`
	ProjectPath  string    `json:"project_path"`
	Branch       string    `json:"branch,omitempty"`
	Model        string    `json:"model,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
	Messages     int64     `json:"messages"`
	Parent       string    `json:"parent,omitempty"`
	Spawned      bool      `json:"spawned,omitempty"`
	Archived     bool      `json:"archived,omitempty"`
	App          string    `json:"app,omitempty"`
	Reader       string    `json:"reader,omitempty"`
	ToolCalls    *int64    `json:"tool_calls,omitempty"`
	ToolErrors   *int64    `json:"tool_errors,omitempty"`
	Tokens       *Tokens   `json:"tokens,omitempty"`
	Files        []string  `json:"files,omitempty"`
}

// Listing is the answer to h8c sessions.
type Listing struct {
	Nodes    []Node  `json:"nodes"`
	Sessions []Entry `json:"sessions"`
	// Next continues the listing when passed as "after"; it is empty on
	// the last page.
	Next string `json:"next,omitempty"`
}

// nodes returns this node and every node whose sessions are known or that
// is a peer, by id. Counts are only queried when withCounts is true (List).
func (s *Service) nodes(ctx context.Context, withCounts bool) (map[string]*Node, error) {
	var counts map[string]int
	if withCounts {
		var err error
		counts, err = s.Store.Counts(ctx)
		if err != nil {
			return nil, err
		}
	}
	feeds, err := s.Store.Feeds(ctx)
	if err != nil {
		return nil, err
	}
	nodes := map[string]*Node{
		s.Self.ID: {ID: s.Self.ID, Name: s.Self.Name, Self: true, Online: true, Archive: s.Archive, Protocol: s.Protocol,
			Version: s.Self.Version, Note: s.localNote()},
	}
	for id, f := range feeds {
		if id == s.Self.ID {
			continue
		}
		n := &Node{ID: id, Name: f.Name}
		if !f.SyncedAt.IsZero() {
			at := f.SyncedAt.UTC()
			n.SyncedAt = &at
		}
		nodes[id] = n
	}
	for _, p := range s.Peers() {
		n := nodes[p.ID]
		if n == nil {
			n = &Node{ID: p.ID}
			nodes[p.ID] = n
		}
		n.Name, n.Online, n.Archive = p.Name, p.Online, p.Archive
		n.Protocol, n.Version, n.Incompatible = p.Protocol, p.Version, p.Protocol != s.Protocol
	}
	if withCounts {
		for id, n := range nodes {
			n.Sessions = counts[id]
		}
	}
	return nodes, nil
}

// ref is how a session is named on the command line: the node, a slash,
// the key. The node's name is used where it says which node is meant.
func ref(n *Node, nodes map[string]*Node, key string) string {
	label := n.Name
	same := 0
	for _, other := range nodes {
		if other.Name == n.Name || other.ID == n.Name {
			same++
		}
	}
	if label == "" || same != 1 || strings.Contains(label, "/") {
		label = n.ID
	}
	return label + "/" + key
}

// resolve finds the node a user means by its id or its name.
func resolve(nodes map[string]*Node, name string) (*Node, error) {
	if n := nodes[name]; n != nil {
		return n, nil
	}
	var found *Node
	for _, n := range nodes {
		if n.Name == name {
			if found != nil {
				return nil, fmt.Errorf("several nodes are called %q; use the node id", name)
			}
			found = n
		}
	}
	if found == nil {
		return nil, fmt.Errorf("no node %q", name)
	}
	return found, nil
}

// List returns the sessions of all nodes that match q. q.Node may be a
// node's id or name.
func (s *Service) List(ctx context.Context, q Query) (Listing, error) {
	nodes, err := s.nodes(ctx, true)
	if err != nil {
		return Listing{}, err
	}
	if q.Node != "" {
		n, err := resolve(nodes, q.Node)
		if err != nil {
			return Listing{}, err
		}
		q.Node = n.ID
	}
	if q.Limit < 1 {
		q.Limit = 50
	}
	q.Limit = min(q.Limit, MaxPage)
	q.Limit++ // one more, to know whether the listing goes on
	listed, err := s.Store.List(ctx, q)
	if err != nil {
		return Listing{}, err
	}
	next := ""
	if len(listed) == q.Limit {
		listed = listed[:q.Limit-1]
		last := listed[len(listed)-1]
		next = position{UpdatedAt: last.UpdatedAt, Node: last.Node, Key: last.Key}.String()
	}
	out := Listing{Nodes: make([]Node, 0, len(nodes)), Sessions: make([]Entry, 0, len(listed)), Next: next}
	for _, n := range nodes {
		out.Nodes = append(out.Nodes, *n)
	}
	sortNodes(out.Nodes)
	for _, l := range listed {
		n := nodes[l.Node]
		if n == nil { // sessions of a node that is neither a peer nor on record
			n = &Node{ID: l.Node}
		}
		out.Sessions = append(out.Sessions, entry(l.Session, n, nodes, l.Gone))
	}
	return out, nil
}

func entry(sess Session, n *Node, nodes map[string]*Node, gone bool) Entry {
	return Entry{
		Ref: ref(n, nodes, sess.Key), NodeID: n.ID, Node: n.Name, Online: n.Online, Incompatible: n.Incompatible, Gone: gone,
		Key: sess.Key, Agent: sess.Agent, Title: sess.Title, Project: sess.Project,
		ProjectPath: sess.ProjectPath, Branch: sess.Branch, Model: sess.Model,
		CreatedAt: time.UnixMilli(sess.CreatedAt).UTC(), UpdatedAt: time.UnixMilli(sess.UpdatedAt).UTC(),
		Messages: sess.Messages, Parent: sess.Parent, Spawned: sess.Spawned, Archived: sess.Archived,
		App: sess.App, Reader: sess.Reader, ToolCalls: sess.ToolCalls, ToolErrors: sess.ToolErrors,
		Tokens: sess.Tokens, Files: sess.Files,
	}
}

func sortNodes(nodes []Node) {
	for i := 1; i < len(nodes); i++ {
		for j := i; j > 0 && lessNode(nodes[j], nodes[j-1]); j-- {
			nodes[j], nodes[j-1] = nodes[j-1], nodes[j]
		}
	}
}

func lessNode(a, b Node) bool {
	if a.Self != b.Self {
		return a.Self
	}
	if a.Name != b.Name {
		return a.Name < b.Name
	}
	return a.ID < b.ID
}

// Reading is a page of a session, with where it came from.
type Reading struct {
	StructureLevel *int      `json:"structure_level,omitempty"`
	HasBefore      bool      `json:"has_before"`
	Partial        bool      `json:"partial,omitempty"`
	Rev            int64     `json:"rev"`
	CopyRev        int64     `json:"copy_rev,omitempty"`
	Moved          bool      `json:"moved,omitempty"`
	Format         int       `json:"format,omitempty"`
	Session        Entry     `json:"session"`
	Messages       []Message `json:"messages"`
	// Next is the --after value of the next page, 0 on the last one.
	Next int64 `json:"next"`
	// From is "local" for a session of this machine, "peer" when the
	// messages were just read from the node the session is on, and "cache"
	// when they are the copy kept from an earlier reading.
	From string `json:"from"`
	// CachedAt is when the copy was made, for "peer" and "cache".
	CachedAt *time.Time `json:"cached_at,omitempty"`
	// Stale means the session has changed since the copy was made, as far
	// as this node knows. Incomplete means the copy stops before the end.
	Stale      bool   `json:"stale,omitempty"`
	Incomplete bool   `json:"incomplete,omitempty"`
	Note       string `json:"note,omitempty"`
}

// NotCachedError means a session of a node that cannot be reached now was
// never read on this machine, so there is no copy to show.
type NotCachedError struct {
	Node string
	Why  string
	Code string // the word for Why, if it has one: see Code
}

func (e *NotCachedError) Error() string {
	return fmt.Sprintf("%s %s and this session has not been read on this machine before, so there is no copy of it here",
		e.Node, e.Why)
}

// ErrorHeader is a header of an answer that says a session cannot be read.
// The answer itself is a sentence for a person, in English; the header
// gives the reason as one word, so that a program can say it in its own
// words. It is not sent for a reason that has no word.
const ErrorHeader = "H8c-Error"

// The words for why a session cannot be read.
const (
	CodeNotFound      = "not-found"             // no such session, or no longer
	CodeOffline       = "offline-not-read"      // its node is offline, and there is no copy
	CodeIncompatible  = "incompatible-not-read" // its node speaks another protocol, and there is no copy
	CodeFeedRestarted = "feed-restarted"        // its node started its feed over; a moment later it can be read
)

// Code returns the word for a failure of Read, or "".
func Code(err error) string {
	var notCached *NotCachedError
	switch {
	case errors.Is(err, ErrNotFound):
		return CodeNotFound
	case errors.Is(err, ErrFeedChanged):
		return CodeFeedRestarted
	case errors.As(err, &notCached):
		return notCached.Code
	}
	return ""
}

// Read returns a page of the session key on the node named node: messages
// with an ID above after, at most limit.
func (s *Service) Read(ctx context.Context, node, key string, after int64, limit int) (Reading, error) {
	return s.read(ctx, node, key, after, limit, 0)
}

func (s *Service) read(ctx context.Context, node, key string, after int64, limit int, wantRev int64) (Reading, error) {
	nodes, err := s.nodes(ctx, false)
	if err != nil {
		return Reading{}, err
	}
	if node == "" {
		ids, e := s.Store.ResolveKeyNodes(ctx, key)
		if e != nil {
			return Reading{}, e
		}
		if len(ids) == 0 {
			return Reading{}, fmt.Errorf("%w: key %q", ErrNotFound, key)
		}
		if len(ids) > 1 {
			refs := make([]string, 0, len(ids))
			for _, id := range ids {
				n := nodes[id]
				if n == nil {
					n = &Node{ID: id}
				}
				refs = append(refs, ref(n, nodes, key))
			}
			return Reading{}, fmt.Errorf("several nodes have this key; use one of: %s", strings.Join(refs, ", "))
		}
		node = ids[0]
	}
	n, err := resolve(nodes, node)
	if err != nil {
		return Reading{}, err
	}
	var (
		meta sessionMeta
		ok   bool
		msgs []Message
		more bool
	)
	webSnap := n.Self && strings.HasPrefix(key, "webchat:")
	if webSnap {
		_, meta, ok, msgs, more, err = s.Store.readWebchatSnapshot(ctx, n.ID, key, after, limit, PageBudget)
		if err == nil && !ok {
			meta, ok, err = s.Store.lookupMeta(ctx, n.ID, key)
		} else if err == nil && meta.Gone {
			ok = false
		}
	} else {
		meta, ok, err = s.Store.lookupMeta(ctx, n.ID, key)
	}
	if err != nil {
		return Reading{}, err
	}
	if !ok {
		return Reading{}, fmt.Errorf("%w %q on %s", ErrNotFound, key, n.Name)
	}
	sess, rev, gone := meta.Session, meta.expectedRev(), meta.Gone
	out := Reading{Session: entry(sess, n, nodes, gone), Rev: rev}

	if n.Self && !gone {
		if s.Source == nil {
			return Reading{}, ErrNoIndex
		}
		out.From = "local"
		if !webSnap {
			if msgs, more, err = s.Source.Messages(ctx, key, after, limit, PageBudget); err != nil {
				return Reading{}, err
			}
		}
		out.Format = messageFormat(msgs)
		out.StructureLevel = structureLevel(sess, msgs)
	} else {
		downgrade, unlock := s.lockCopyForRead(n.ID, key)
		cp, err := s.copyOfLocked(ctx, n, key, max(rev, wantRev), meta.Epoch, gone, &out)
		if err != nil {
			unlock()
			return Reading{}, err
		}
		downgrade()
		out.Format = cp.Format
		out.StructureLevel = cp.StructureLevel
		out.CopyRev = cp.Rev
		out.Rev = cp.Rev
		msgs, more, err = s.Store.cachedMessages(ctx, n.ID, key, cp, after, limit, PageBudget, s.copyEvictionEnabled())
		unlock()
		if err != nil {
			return Reading{}, err
		}
		s.evictCopies(ctx, n.ID, key)
	}
	if msgs == nil {
		msgs = []Message{}
	}
	out.Messages = msgs
	if more {
		out.Next = msgs[len(msgs)-1].ID
	}
	return out, nil
}

// copyOfLocked returns the copy of a session to read from. Caller must hold
// the exclusive copy lock for (n.ID, key). If the origin node can be reached
// and there is no copy, or the session has changed (or switched feed epoch)
// since it was made, a new one is made first. If the origin cannot answer
// (offline, gone, incompatible, or unreachable), online compatible archive
// peers are tried. If that is not possible, an older copy is still better than
// nothing, and out says so.
func (s *Service) copyOfLocked(ctx context.Context, n *Node, key string, rev int64, targetEpoch string, gone bool, out *Reading) (Cached, error) {
	have, cached, err := s.Store.Cached(ctx, n.ID, key)
	if err != nil {
		return Cached{}, err
	}
	// A copy that stops short of the end was cut at the size limit. While
	// the session is the same (same epoch and rev), making it again would end
	// the same way.
	epochMatch := targetEpoch == "" || have.Epoch == targetEpoch
	fresh := cached && epochMatch && have.Rev >= rev

	why, code := "is offline", CodeOffline
	wantUpgrade := cached && needsCopyUpgrade(have.Format, have.StructureLevel, have.Fidelity, s.Archive)
	if !fresh || wantUpgrade {
		allPeers := s.Peers()
		originProbedNoChange := false
		if !n.Self && !gone {
			for _, p := range allPeers {
				if p.ID != n.ID || !p.Online {
					continue
				}
				if p.Protocol != s.Protocol {
					why, code = fmt.Sprintf("speaks protocol %d while this node speaks %d", p.Protocol, s.Protocol), CodeIncompatible
					break
				}
				if p.Addr == "" {
					why, code = "cannot be reached from here", ""
					break
				}
				if fresh && wantUpgrade {
					if s.isProbed(p.ID, n.ID, key, rev) {
						originProbedNoChange = true
						break
					}
					var probe messagesPage
					path := "/v1/sessions/messages?key=" + url.QueryEscape(key) + "&after=0&limit=1"
					if s.Archive {
						path += "&archive=1"
					}
					err := s.Fetch(ctx, p, path, &probe)
					probeFidelity := copyFidelityWire
					if s.Archive && probe.ArchiveFidelity {
						probeFidelity = copyFidelityArchive
					}
					if err == nil && noCopyUpgrade(have.Format, have.StructureLevel, have.Fidelity, probe.Format, probe.StructureLevel, probeFidelity, s.Archive) {
						s.setProbeNoUpgrade(ctx, p.ID, n.ID, key, rev, have, probeFidelity)
						originProbedNoChange = true
						break
					}
					if err != nil {
						why, code = "did not answer ("+err.Error()+")", ""
						break
					}
				}
				made, err := s.fetchCopy(ctx, p, key)
				if err == nil {
					out.From = "peer"
					at := made.FetchedAt.UTC()
					out.CachedAt = &at
					out.Incomplete = !made.Complete
					return made, nil
				}
				if errors.Is(err, errFidelityDowngrade) || errors.Is(err, errIncompleteDowngrade) {
					s.setProbeNoUpgrade(ctx, p.ID, n.ID, key, rev, have, copyFidelityWire)
					originProbedNoChange = true
					break
				}
				if errors.Is(err, errDegradedCopyRejected) {
					why, code = "returned a degraded copy ("+err.Error()+")", ""
					break
				}
				if errors.Is(err, ErrFeedChanged) {
					// What is on record about this node is being replaced; an
					// older copy went with it.
					return Cached{}, fmt.Errorf("%s restarted its session feed; try again in a moment: %w", n.Name, err)
				}
				why, code = "did not answer ("+err.Error()+")", ""
			}
		}
		if !originProbedNoChange {
			for _, ap := range s.archivePeers(allPeers, n.ID) {
				if fresh && wantUpgrade && s.isProbed(ap.ID, n.ID, key, rev) {
					continue
				}
				made, archiveStale, err := s.fetchCopyFromArchive(ctx, ap, n.ID, key, targetEpoch, have, cached)
				if err == nil {
					out.From = "archive"
					at := made.FetchedAt.UTC()
					out.CachedAt = &at
					out.Incomplete = !made.Complete
					madeEpochMatch := targetEpoch == "" || made.Epoch == targetEpoch
					out.Stale = !madeEpochMatch || made.Rev < rev || archiveStale
					return made, nil
				}
				if errors.Is(err, errArchiveNotNewer) {
					if cached && epochMatch && have.Rev >= rev {
						s.setProbed(ap.ID, n.ID, key, rev)
					}
					continue
				}
			}
		}
	}
	if !cached {
		if gone && (n.Self || n.Online) {
			why, code = "no longer has this session locally and no archive node is reachable", CodeOffline
		}
		return Cached{}, &NotCachedError{Node: n.Name, Why: why, Code: code}
	}
	out.From = "cache"
	at := have.FetchedAt.UTC()
	out.CachedAt = &at
	out.Stale = !epochMatch || have.Rev < rev
	out.Incomplete = !have.Complete
	if !fresh {
		out.Note = fmt.Sprintf("%s %s; this is the copy from %s", n.Name, why, at.Local().Format(time.DateTime))
	}
	return have, nil
}

// fetchCopy reads a whole session from the peer into a new copy and puts
// it in use. The copy is written page by page, so its size in memory is
// one page. On disk it stops at maxCopyBytes, or after maxCopyPages
// answers, and is then marked as not reaching the end. A copy that is not
// put in use, for whatever reason, is removed again.
func (s *Service) fetchCopy(ctx context.Context, p Peer, key string) (Cached, error) {
	made, _, err := s.fetchCopyWithReconcile(ctx, p, key)
	return made, err
}

func (s *Service) fetchCopyWithReconcile(ctx context.Context, p Peer, key string) (made Cached, reconciled bool, err error) {
	// The copy belongs to the feed as it is on record now. If the node
	// starts a new feed while the copy is under way, revisions mean
	// something else and the copy must not be kept.
	feed, err := s.Store.Feed(ctx, p.ID)
	if err != nil {
		return Cached{}, false, err
	}
	have, cached, err := s.Store.Cached(ctx, p.ID, key)
	if err != nil {
		return Cached{}, false, err
	}
	s.deletePushDraft([2]string{p.ID, key})
	gen, err := s.Store.NewCopy(ctx, p.ID, key)
	if err != nil {
		return Cached{}, false, err
	}
	dropGen := gen
	defer func() {
		if err != nil {
			s.Store.DropCopy(context.WithoutCancel(ctx), p.ID, key, dropGen)
		}
	}()

	clampFn := clampMessage
	archiveSuffix := ""
	if s.Archive {
		clampFn = clampArchiveMessage
		archiveSuffix = "&archive=1"
	}

	var rev int64
	format := 0
	var level *int
	complete := false
	sawNonEmpty := false
	allNonEmptyArchiveFidelity := true
	emptyArchiveFidelity := false
	ing := newCopyIngester(clampFn, 0, 0, "")
	for n := 0; n < maxCopyPages; n++ {
		var pg messagesPage
		path := "/v1/sessions/messages?key=" + url.QueryEscape(key) +
			"&after=" + strconv.FormatInt(ing.lastID, 10) + "&limit=" + strconv.Itoa(MaxPage) + archiveSuffix
		if err := s.Fetch(ctx, p, path, &pg); err != nil {
			return Cached{}, false, err
		}
		// A build from before the answer carried the epoch leaves it out.
		// Then this check is skipped; UseCopy still compares the feed on
		// record with the one the copy was started under.
		if pg.Epoch != "" && pg.Epoch != feed.Epoch {
			return Cached{}, false, ErrFeedChanged
		}
		if len(pg.Messages) > MaxPage {
			return Cached{}, false, errors.New("the answer is not a page of a session")
		}
		if len(pg.Messages) > 0 {
			sawNonEmpty = true
			if !pg.ArchiveFidelity {
				allNonEmptyArchiveFidelity = false
			}
		} else if !sawNonEmpty && !pg.More {
			emptyArchiveFidelity = pg.ArchiveFidelity
		}
		if n == 0 {
			rev = pg.Rev
			format = pg.Format
			level = pg.StructureLevel
			pageFidelity := copyFidelityWire
			if s.Archive && pg.ArchiveFidelity {
				pageFidelity = copyFidelityArchive
			}
			// Monotonic fidelity early stop: avoid fetching remaining pages if
			// we already hold a complete higher-fidelity copy of the same
			// (epoch, rev) with equal or richer structure.
			if cached && have.Complete && (feed.Epoch == "" || have.Epoch == feed.Epoch) &&
				have.Rev == rev && have.Fidelity > pageFidelity &&
				noStructureUpgrade(have.Format, have.StructureLevel, format, level) {
				return Cached{}, false, errFidelityDowngrade
			}
		} else {
			if strings.HasPrefix(key, "webchat:") && pg.Rev != rev {
				return Cached{}, false, ErrFeedChanged
			}
			// A growing session can change between pages. Keep the first
			// revision and the lowest format so a later read can refresh it.
			format = min(format, pg.Format)
			if level == nil || pg.StructureLevel == nil {
				level = nil
			} else {
				v := min(*level, *pg.StructureLevel)
				level = &v
			}
		}

		keep, err := ing.ingestPage(pg.Messages)
		if err != nil {
			return Cached{}, false, err
		}
		if err := s.Store.addEncodedToCopy(ctx, p.ID, key, gen, keep); err != nil {
			return Cached{}, false, err
		}
		if ing.cutAtMax {
			break
		}
		if !pg.More || len(pg.Messages) == 0 {
			complete = true
			break
		}
	}

	fidelity := copyFidelityWire
	if s.Archive && ((sawNonEmpty && allNonEmptyArchiveFidelity) || (!sawNonEmpty && emptyArchiveFidelity)) {
		fidelity = copyFidelityArchive
	}
	rec, err := s.maybeReconcileDegradedCopy(ctx, p.ID, key, feed.Epoch, have, cached, gen, complete, format, level, fidelity, ing.prefixHash)
	if err != nil {
		return Cached{}, false, err
	}
	if rec.rejected {
		s.Store.DropCopy(context.WithoutCancel(ctx), p.ID, key, gen)
		s.setDegradedProbed(p.ID, p.ID, key, rev, fidelity)
		return Cached{}, false, errDegradedCopyRejected
	}
	dropGen = rec.gen
	if err := s.Store.useCopy(ctx, p.ID, key, feed.Epoch, rec.gen, rev, rec.complete, rec.format, rec.level, rec.fidelity, rec.prefixHash, false); err != nil {
		return Cached{}, false, err
	}
	if rec.merged {
		if needsCopyUpgrade(rec.format, rec.level, rec.fidelity, s.Archive) {
			s.setDegradedProbed(p.ID, p.ID, key, rev, rec.fidelity)
		} else {
			s.clearProbed(p.ID, p.ID, key)
		}
	} else {
		s.clearProbed(p.ID, p.ID, key)
	}
	made, _, err = s.Store.Cached(ctx, p.ID, key)
	return made, rec.merged, err
}

const (
	peerCallBytes      = 4 << 10
	peerCallsBudget    = 512 << 10
	ArchiveCallBytes   = 64 << 10
	ArchiveCallsBudget = 2 << 20
	maxArtifactBytes   = 64 << 10
	maxArtifactsBudget = 256 << 10
)

// clampMessage cuts a message received from a peer (/v1/sessions/messages) to
// the Protocol 1 wire limits (4 KiB per call input/output, 512 KiB calls budget).
func clampMessage(m Message) Message {
	return clampMessageWith(m, peerCallBytes, peerCallsBudget)
}

// clampArchiveMessage cuts a message for archive push and archive reads to
// higher call fidelity (64 KiB per call input/output, 2 MiB calls budget).
func clampArchiveMessage(m Message) Message {
	return clampMessageWith(m, ArchiveCallBytes, ArchiveCallsBudget)
}

func clampMessageWith(m Message, callBytes, callsBudget int) Message {
	if len(m.Text) > MaxText { // bytes; only then count characters
		if r := []rune(m.Text); len(r) > MaxText {
			m.Text, m.Truncated = string(r[:MaxText]), true
		}
	}
	for _, f := range []*string{&m.Role, &m.Sidechain, &m.Kind, &m.Model} {
		if len(*f) > maxField {
			*f = strings.ToValidUTF8((*f)[:maxField], "")
		}
	}
	m.Thinking, _ = cutBytes(m.Thinking, 32<<10)
	calls := append([]Call(nil), m.Calls...)
	size := 2
	for i := range calls {
		c := &calls[i]
		for _, f := range []*string{&c.Call, &c.Tool, &c.Agent} {
			*f, _ = cutBytes(*f, maxField)
		}
		var clipped bool
		c.Input, clipped = cutBytes(c.Input, callBytes)
		c.Truncated = c.Truncated || clipped
		c.Output, clipped = cutBytes(c.Output, callBytes)
		c.Truncated = c.Truncated || clipped
		raw, _ := json.Marshal(c)
		size += len(raw) + 1
		if size > callsBudget {
			m.CallsDropped += len(calls) - i
			calls = calls[:i]
			break
		}
	}
	m.Calls = calls
	if len(m.Artifacts) > 0 {
		artifacts := append([]WebArtifact(nil), m.Artifacts...)
		artSize := 2
		for i := range artifacts {
			a := &artifacts[i]
			for _, f := range []*string{&a.ID, &a.Kind, &a.Title} {
				*f, _ = cutBytes(*f, maxField)
			}
			var clipped bool
			a.Content, clipped = cutBytes(a.Content, maxArtifactBytes)
			a.Truncated = a.Truncated || clipped
			raw, _ := json.Marshal(a)
			if i > 0 {
				artSize++
			}
			artSize += len(raw)
			if artSize > maxArtifactsBudget {
				m.ArtifactsDropped += len(artifacts) - i
				artifacts = artifacts[:i]
				break
			}
		}
		if len(artifacts) == 0 {
			artifacts = nil
		}
		m.Artifacts = artifacts
	} else {
		m.Artifacts = nil
	}
	return m
}

func cutBytes(text string, n int) (string, bool) {
	if len(text) <= n {
		return text, false
	}
	return strings.ToValidUTF8(text[:n], ""), true
}

func messageFormat(messages []Message) int {
	if len(messages) == 0 {
		return 0
	}
	for _, m := range messages {
		if m.Kind == "" {
			return 0
		}
	}
	return 1
}
