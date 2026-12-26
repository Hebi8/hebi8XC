package sessions

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Hebi8/hebi8XC/internal/link"
)

var (
	ctx        = context.Background()
	errOffline = errors.New("connection refused")
)

type memSource struct {
	sessions map[string]Session
	messages map[string][]Message
	nextID   int64
	err      error
	read     int
}

func newSource() *memSource {
	return &memSource{sessions: make(map[string]Session), messages: make(map[string][]Message)}
}

func (m *memSource) putWith(key, title string, updated int64, structure int, role, kind string, texts ...string) {
	agent, _, _ := strings.Cut(key, ":")
	m.sessions[key] = Session{
		Key: key, Agent: agent, Title: title, Project: "proj", ProjectPath: "/home/alice/proj",
		UpdatedAt: updated, CreatedAt: updated - 5, Structure: structure,
	}
	m.messages[key] = nil
	m.addWith(key, role, kind, structure, texts...)
}

func (m *memSource) put(key, title string, updated int64, texts ...string) {
	m.putWith(key, title, updated, 0, "user", "", texts...)
}
func (m *memSource) putText(key, title string, updated int64, texts ...string) {
	m.putWith(key, title, updated, 0, "user", "text", texts...)
}
func (m *memSource) putStructured(key, title string, updated int64, texts ...string) {
	m.putWith(key, title, updated, 2, "assistant", "text", texts...)
}

func (m *memSource) addWith(key, role, kind string, structure int, texts ...string) {
	for _, text := range texts {
		m.nextID++
		m.messages[key] = append(m.messages[key], Message{
			ID: m.nextID, Seq: int64(len(m.messages[key]) + 1), Role: role, Kind: kind, Structure: structure, Text: text,
		})
	}
	s := m.sessions[key]
	s.Messages, s.Stamp = int64(len(m.messages[key])), fmt.Sprint(m.nextID)
	m.sessions[key] = s
}

func (m *memSource) add(key string, texts ...string) { m.addWith(key, "user", "", 0, texts...) }
func (m *memSource) addText(key string, texts ...string) {
	m.addWith(key, "user", "text", 0, texts...)
}
func (m *memSource) addStructured(key string, texts ...string) {
	m.addWith(key, "assistant", "text", 2, texts...)
}
func (m *memSource) remove(key string) { delete(m.sessions, key); delete(m.messages, key) }

func (m *memSource) Sessions(context.Context) ([]Session, error) {
	if m.err != nil {
		return nil, m.err
	}
	out := make([]Session, 0, len(m.sessions))
	for _, s := range m.sessions {
		out = append(out, s)
	}
	return out, nil
}

func (m *memSource) Messages(_ context.Context, key string, after int64, limit, budget int) ([]Message, bool, error) {
	if m.err != nil {
		return nil, false, m.err
	}
	var out []Message
	size := 0
	for _, msg := range m.messages[key] {
		if msg.ID <= after {
			continue
		}
		if r := []rune(msg.Text); len(r) > MaxText {
			msg.Text, msg.Truncated = string(r[:MaxText]), true
		}
		size += MessageSize(msg)
		if len(out) == limit || (size > budget && len(out) > 0) {
			return out, true, nil
		}
		m.read++
		out = append(out, msg)
	}
	return out, false, nil
}

type failSetSource struct {
	Source
	fail map[string]error
}

func (f *failSetSource) Messages(ctx context.Context, key string, after int64, limit, budget int) ([]Message, bool, error) {
	if err, ok := f.fail[key]; ok {
		return nil, false, err
	}
	return f.Source.Messages(ctx, key, after, limit, budget)
}

type machine struct {
	*Service
	t        *testing.T
	src      *memSource
	net      *network
	dir      string
	pub      ed25519.PublicKey
	online   bool
	protocol int
}

type network struct {
	t        *testing.T
	now      time.Time
	machines map[string]*machine
	reqMu    sync.Mutex
	requests []string
	before   func(path string)
}

func newNetwork(t *testing.T) *network {
	return &network{t: t, now: time.Date(2026, 10, 13, 12, 0, 0, 0, time.UTC), machines: make(map[string]*machine)}
}

func (n *network) machine(id, name string) *machine {
	n.t.Helper()
	pub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		n.t.Fatal(err)
	}
	m := &machine{t: n.t, src: newSource(), net: n, dir: n.t.TempDir(), pub: pub, online: true, protocol: 1}
	n.machines[id] = m
	m.open(id, name)
	return m
}

func (n *network) archive(id, name string) *machine {
	n.t.Helper()
	m := n.machine(id, name)
	m.Archive, m.Self.Archive = true, true
	return m
}

func (m *machine) openStore(t *testing.T, dir string) *Store {
	t.Helper()
	store, err := OpenStore(filepath.Join(dir, "sessions.db"), func() time.Time { return m.net.now })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	return store
}

func (m *machine) open(id, name string) {
	m.t.Helper()
	m.Service = &Service{
		Self:      Peer{ID: id, Name: name},
		Protocol:  m.protocol,
		Store:     m.openStore(m.t, m.dir),
		Source:    m.src,
		Peers:     func() []Peer { return m.net.peersOf(id) },
		PeerByKey: func(key ed25519.PublicKey) (Peer, bool) { return m.net.peerByKey(id, key) },
		Fetch:     m.fetch,
		Post:      m.post,
		Now:       func() time.Time { return m.net.now },
		Log:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
}

func (m *machine) peer() Peer {
	return Peer{ID: m.Self.ID, Name: m.Self.Name, Online: m.online, Addr: m.Self.ID, Protocol: m.protocol, Archive: m.Archive}
}

func (m *machine) setPeers(peers ...*machine) {
	m.Peers = func() []Peer {
		out := make([]Peer, len(peers))
		for i, p := range peers {
			out[i] = p.peer()
		}
		return out
	}
}

func (m *machine) resetEpoch(t *testing.T) {
	t.Helper()
	m.Store.Close()
	m.Store, m.src = m.openStore(t, t.TempDir()), newSource()
	m.Source = m.src
}

func (m *machine) rebuildDB() {
	m.t.Helper()
	id, name, arch := m.Self.ID, m.Self.Name, m.Archive
	m.Store.Close()
	for _, suf := range []string{"", "-wal", "-shm"} {
		if err := os.Remove(filepath.Join(m.dir, "sessions.db"+suf)); err != nil && (suf == "" || !os.IsNotExist(err)) {
			m.t.Fatal(err)
		}
	}
	m.open(id, name)
	m.Archive, m.Self.Archive = arch, arch
}

func (m *machine) fetch(ctx context.Context, p Peer, path string, out any) error {
	return m.net.fetchAs(m.Self.ID, ctx, p, path, out)
}
func (m *machine) post(ctx context.Context, p Peer, path string, in, out any) error {
	return m.net.postAs(m.Self.ID, ctx, p, path, in, out)
}
func (n *network) fetch(ctx context.Context, p Peer, path string, out any) error {
	return n.fetchAs("", ctx, p, path, out)
}

func (n *network) peerByKey(selfID string, key ed25519.PublicKey) (Peer, bool) {
	for id, m := range n.machines {
		if id != selfID && len(m.pub) > 0 && m.pub.Equal(key) {
			return m.peer(), true
		}
	}
	return Peer{}, false
}

func (n *network) peersOf(id string) []Peer {
	var out []Peer
	for other, m := range n.machines {
		if other != id {
			out = append(out, m.peer())
		}
	}
	return out
}

func (n *network) beginRequest(logPath, path string, p Peer) (*machine, *url.URL, error) {
	n.reqMu.Lock()
	n.requests = append(n.requests, logPath)
	before := n.before
	n.reqMu.Unlock()
	if before != nil {
		before(logPath)
	}
	m := n.machines[p.ID]
	if !m.online {
		return nil, nil, errOffline
	}
	u, err := url.Parse(path)
	return m, u, err
}

func (n *network) fetchAs(callerID string, ctx context.Context, p Peer, path string, out any) error {
	m, u, err := n.beginRequest(path, path, p)
	if err != nil {
		return err
	}
	if strings.HasPrefix(u.Path, "/v1/archive/push/") {
		return n.servePeerHTTP(callerID, ctx, m, http.MethodGet, path, nil, out)
	}
	q := u.Query()
	after, _ := strconv.ParseInt(q.Get("after"), 10, 64)
	limit := limitParam(q.Get("limit"), MaxPage)
	var answer any
	switch u.Path {
	case "/v1/sessions":
		answer, err = m.LocalChanges(ctx, after, limit)
	case "/v1/sessions/messages":
		if archFlag, _ := strconv.ParseBool(q.Get("archive")); archFlag {
			ifLastID, _ := strconv.ParseInt(q.Get("if_last_id"), 10, 64)
			if ifHash := q.Get("if_prefix_hash"); after == 0 && ifLastID > 0 && ifHash != "" {
				answer, err = m.LocalArchiveMessagesIfMatch(ctx, q.Get("key"), limit, ifLastID, ifHash)
			} else {
				answer, err = m.LocalArchiveMessages(ctx, q.Get("key"), after, limit)
			}
		} else {
			answer, err = m.LocalMessages(ctx, q.Get("key"), after, limit)
		}
	case "/v1/sessions/search":
		if sq, e := ParseSearch(q); e == nil {
			answer, err = m.LocalSearch(ctx, sq)
		} else {
			err = e
		}
	case "/v1/archive/sessions":
		answer, err = m.ArchiveChanges(ctx, after, limit)
	case "/v1/archive/messages":
		answer, err = m.ArchiveMessages(ctx, q.Get("node"), q.Get("key"), after, limit)
	case "/v1/archive/search":
		goneOnly, _ := strconv.ParseBool(q.Get("gone_only"))
		if sq, e := ParseSearch(q); e == nil {
			answer, err = m.ArchiveSearch(ctx, q.Get("node"), sq, goneOnly)
		} else {
			err = e
		}
	default:
		err = fmt.Errorf("no route %s", u.Path)
	}
	if err != nil {
		return err
	}
	raw, err := json.Marshal(answer)
	if err != nil {
		return err
	}
	if len(raw) > MaxReply {
		return fmt.Errorf("answer of %d bytes is over MaxReply", len(raw))
	}
	return json.Unmarshal(raw, out)
}

func (n *network) postAs(callerID string, ctx context.Context, p Peer, path string, in, out any) error {
	m, u, err := n.beginRequest("POST "+path, path, p)
	if err != nil {
		return err
	}
	if strings.HasPrefix(u.Path, "/v1/archive/push/") {
		return n.servePeerHTTP(callerID, ctx, m, http.MethodPost, path, in, out)
	}
	if u.Path != "/v1/archive/forget" {
		return fmt.Errorf("no route POST %s", u.Path)
	}
	if err = m.ForgetLocal(ctx, u.Query().Get("node"), u.Query().Get("key")); err != nil {
		return err
	}
	raw, _ := json.Marshal(map[string]bool{"ok": true})
	return json.Unmarshal(raw, out)
}

func (n *network) servePeerHTTP(callerID string, ctx context.Context, target *machine, method, path string, in, out any) error {
	mux := http.NewServeMux()
	target.PeerRoutes(mux)
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		if len(raw) > link.MaxPushMessage {
			return &link.StatusError{Status: http.StatusRequestEntityTooLarge, Message: "request body too large"}
		}
		body = bytes.NewReader(raw)
	}
	req := httptest.NewRequest(method, path, body).WithContext(ctx)
	if caller := n.machines[callerID]; caller != nil && len(caller.pub) > 0 {
		req = req.WithContext(link.WithPeerKey(req.Context(), caller.pub))
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		return &link.StatusError{Status: w.Code, Message: strings.TrimSpace(w.Body.String())}
	}
	return json.Unmarshal(w.Body.Bytes(), out)
}

func (n *network) sync() {
	for _, m := range n.machines {
		if m.online {
			m.SyncLocal(ctx)
		}
	}
	for _, m := range n.machines {
		if m.online {
			m.Round(ctx)
		}
	}
}

func (n *network) resetRequests() {
	n.reqMu.Lock()
	n.requests = nil
	n.reqMu.Unlock()
}

func (n *network) snapshotRequests() []string {
	n.reqMu.Lock()
	defer n.reqMu.Unlock()
	return append([]string(nil), n.requests...)
}

func (n *network) messageRequests() int {
	count := 0
	for _, path := range n.snapshotRequests() {
		if strings.HasPrefix(path, "/v1/sessions/messages") {
			count++
		}
	}
	return count
}

func (m *machine) list(q Query) Listing {
	m.t.Helper()
	l, err := m.List(ctx, q)
	if err != nil {
		m.t.Fatal(err)
	}
	return l
}

func titles(l Listing) []string {
	out := make([]string, len(l.Sessions))
	for i, s := range l.Sessions {
		out[i] = s.Ref + "=" + s.Title
	}
	slices.Sort(out)
	return out
}

func (m *machine) readAll(node, key string, pageSize int) (texts []string, last Reading, err error) {
	for after := int64(0); ; {
		r, err := m.Read(ctx, node, key, after, pageSize)
		if err != nil {
			return nil, Reading{}, err
		}
		for _, msg := range r.Messages {
			texts = append(texts, msg.Text)
		}
		if r.Next == 0 {
			return texts, r, nil
		}
		after = r.Next
	}
}

func (m *machine) queryInt(query string, args ...any) int64 {
	m.t.Helper()
	var v int64
	if err := m.Store.db.QueryRow(query, args...).Scan(&v); err != nil {
		m.t.Fatal(err)
	}
	return v
}

func (m *machine) hasCopy(node, key string) bool {
	m.t.Helper()
	_, ok, err := m.Store.Cached(ctx, node, key)
	if err != nil {
		m.t.Fatal(err)
	}
	return ok
}

func pair(t *testing.T) (desk, laptop *machine, net *network) {
	net = newNetwork(t)
	return net.machine("d1", "desk"), net.machine("l1", "laptop"), net
}

func limits(t *testing.T, bytes, pages int) {
	oldBytes, oldPages := maxCopyBytes, maxCopyPages
	maxCopyBytes, maxCopyPages = bytes, pages
	t.Cleanup(func() { maxCopyBytes, maxCopyPages = oldBytes, oldPages })
}

func seedCopy(t *testing.T, st *Store, node, key, epoch string, rev int64, complete bool, format int, level *int, fidelity int, prefixHash string, allowArchive bool, msgs []Message) {
	t.Helper()
	gen, err := st.NewCopy(ctx, node, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.AddToCopy(ctx, node, key, gen, msgs); err != nil {
		t.Fatal(err)
	}
	if err := st.useCopy(ctx, node, key, epoch, gen, rev, complete, format, level, fidelity, prefixHash, allowArchive); err != nil {
		t.Fatal(err)
	}
}

type logCollector struct {
	mu   sync.Mutex
	msgs []string
}

func (c *logCollector) Enabled(context.Context, slog.Level) bool { return true }
func (c *logCollector) WithAttrs([]slog.Attr) slog.Handler       { return c }
func (c *logCollector) WithGroup(string) slog.Handler            { return c }
func (c *logCollector) Handle(_ context.Context, r slog.Record) error {
	if r.Level >= slog.LevelWarn {
		c.mu.Lock()
		c.msgs = append(c.msgs, r.Level.String()+": "+r.Message)
		c.mu.Unlock()
	}
	return nil
}

func (c *logCollector) warns() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.msgs)
}

func setOneWayArchive(net *network, arch *machine) {
	arch.Archive, arch.Self.Archive = true, true
	arch.Peers = func() []Peer {
		out := net.peersOf(arch.Self.ID)
		for i := range out {
			out[i].Addr = ""
		}
		return out
	}
	arch.Fetch = func(context.Context, Peer, string, any) error {
		return errors.New("one-way firewall blocks outbound dial from archive")
	}
}
