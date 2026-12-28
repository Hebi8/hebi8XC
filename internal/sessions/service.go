package sessions

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"log/slog"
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

func (s *Service) logger() *slog.Logger {
	if s.Log != nil {
		return s.Log
	}
	return slog.Default()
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
