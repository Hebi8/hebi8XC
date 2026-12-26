package sessions

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestSessionsOfAllMachinesAreListed(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("claude:a", "Fix the parser", 3000, "hello", "world")
	desk.src.put("codex:b", "Write the docs", 1000)
	laptop.src.put("claude:c", "Plan the trip", 2000, "tickets")
	net.sync()

	for _, m := range []*machine{desk, laptop} {
		got := m.list(Query{})
		want := []string{"desk/claude:a=Fix the parser", "desk/codex:b=Write the docs", "laptop/claude:c=Plan the trip"}
		if !slices.Equal(titles(got), want) {
			t.Errorf("%s lists %v", m.Self.Name, titles(got))
		}
		if got.Sessions[0].Key != "claude:a" || got.Sessions[2].Key != "codex:b" {
			t.Errorf("%s: order is %v", m.Self.Name, got.Sessions)
		}
	}

	l := laptop.list(Query{})
	if len(l.Nodes) != 2 || !l.Nodes[0].Self || l.Nodes[0].Name != "laptop" || l.Nodes[0].Sessions != 1 {
		t.Fatalf("nodes = %+v", l.Nodes)
	}
	if n := l.Nodes[1]; n.Name != "desk" || !n.Online || n.Sessions != 2 || n.SyncedAt == nil || !n.SyncedAt.Equal(net.now) {
		t.Errorf("desk as laptop sees it = %+v", n)
	}
	first := l.Sessions[0]
	if first.NodeID != "d1" || first.Node != "desk" || !first.Online || first.Agent != "claude" ||
		first.Messages != 2 || !first.UpdatedAt.Equal(time.UnixMilli(3000)) || first.ProjectPath != "/home/alice/proj" {
		t.Errorf("entry = %+v", first)
	}
}

func TestFeedGivesEachChangeARevision(t *testing.T) {
	desk, _, _ := pair(t)
	revs := func() map[string]int64 {
		changes, err := desk.Store.Changes(ctx, "d1", 0, 100)
		if err != nil {
			t.Fatal(err)
		}
		out := make(map[string]int64)
		for _, c := range changes {
			out[c.Key] = c.Rev
			if c.Deleted {
				out[c.Key] = -c.Rev
			}
		}
		return out
	}
	desk.src.put("claude:a", "A", 1)
	desk.src.put("claude:b", "B", 2)
	desk.SyncLocal(ctx)
	first := revs()
	if len(first) != 2 || first["claude:a"]+first["claude:b"] != 3 {
		t.Fatalf("first revisions = %v", first)
	}

	desk.SyncLocal(ctx)
	if got := revs(); got["claude:a"] != first["claude:a"] || got["claude:b"] != first["claude:b"] {
		t.Errorf("revisions moved without a change: %v", got)
	}

	desk.src.add("claude:a", "more")
	desk.src.remove("claude:b")
	desk.SyncLocal(ctx)
	got := revs()
	if got["claude:a"] <= 2 || got["claude:b"] >= -2 || got["claude:a"] == -got["claude:b"] {
		t.Errorf("after an update and a removal: %v, want new revisions 3 and 4, b marked gone", got)
	}

	desk.src.put("claude:b", "B is back", 9)
	desk.SyncLocal(ctx)
	if got := revs(); got["claude:b"] != 5 {
		t.Errorf("a session that came back: %v", got)
	}
}

// An index that cannot be read is not an index without sessions.
func TestUnreadableIndexLeavesTheFeedAlone(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("claude:a", "A", 1, "text")
	net.sync()

	desk.src.err = errors.New("database is locked")
	net.sync()
	if got := titles(laptop.list(Query{})); !slices.Equal(got, []string{"desk/claude:a=A"}) {
		t.Errorf("laptop lists %v after desk's index failed", got)
	}
	desk.src.err = nil
	net.sync()
	if got := titles(laptop.list(Query{})); len(got) != 1 {
		t.Errorf("laptop lists %v after desk's index recovered", got)
	}
}

func TestFeedIsReadInPagesWithoutGapsOrRepeats(t *testing.T) {
	desk, laptop, net := pair(t)
	const total = 2*MaxPage + 203
	for i := range total {
		desk.src.put(fmt.Sprintf("claude:%04d", i), fmt.Sprintf("Session %d", i), int64(i))
	}
	desk.SyncLocal(ctx)

	pages := 0
	net.before = func(path string) {
		if !strings.HasPrefix(path, "/v1/sessions?") {
			return
		}
		pages++
		if pages == 2 {
			desk.src.put("claude:0000", "Renamed", 1)
			desk.src.remove("claude:0001")
			desk.src.put("claude:new", "Brand new", 99999)
			desk.SyncLocal(ctx)
		}
	}
	if err := laptop.Pull(ctx, desk.peer()); err != nil {
		t.Fatal(err)
	}
	net.before = nil
	if pages != 3 {
		t.Errorf("the feed was read in %d requests, want 3", pages)
	}

	got := laptop.list(Query{Node: "desk", Limit: MaxPage})
	if got.Nodes[1].Sessions != total {
		t.Fatalf("laptop has %d sessions of desk, want %d", got.Nodes[1].Sessions, total)
	}
	seen := make(map[string]string)
	for after := int64(0); ; {
		changes, err := laptop.Store.Changes(ctx, "d1", after, 300)
		if err != nil {
			t.Fatal(err)
		}
		if len(changes) == 0 {
			break
		}
		for _, c := range changes {
			if _, dup := seen[c.Key]; dup {
				t.Fatalf("%s is in the copy twice", c.Key)
			}
			seen[c.Key] = c.Title
			after = c.Rev
		}
	}
	if len(seen) != total || seen["claude:0000"] != "Renamed" || seen["claude:new"] != "Brand new" {
		t.Errorf("copy has %d sessions, 0000=%q new=%q", len(seen), seen["claude:0000"], seen["claude:new"])
	}
	if _, kept := seen["claude:0001"]; kept {
		t.Error("the removed session is still in the copy")
	}

	net.resetRequests()
	net.sync()
	if len(net.snapshotRequests()) != 2 {
		t.Errorf("an idle round made requests %v", net.snapshotRequests())
	}
}

// A node that lost its store starts a new feed. Its peers notice and read it from the start, once.
func TestNewFeedIsReadFromTheStart(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("claude:a", "A", 1)
	desk.src.put("claude:b", "B", 2)
	net.sync()

	desk.rebuildDB()
	desk.src.remove("claude:a")
	desk.src.put("claude:z", "Z", 3)
	net.sync()
	if got := titles(laptop.list(Query{})); !slices.Equal(got, []string{"desk/claude:b=B", "desk/claude:z=Z"}) {
		t.Errorf("laptop lists %v after desk's new feed", got)
	}

	for range 3 {
		net.resetRequests()
		net.sync()
		if len(net.snapshotRequests()) != 2 {
			t.Fatalf("with nothing new, a round made requests %v", net.snapshotRequests())
		}
	}
}

func TestReadingInPages(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("claude:a", "A", 1000, "1", "2", "3", "4", "5")
	net.sync()
	for _, m := range []*machine{desk, laptop} {
		r, err := m.Read(ctx, "desk", "claude:a", 0, 2)
		if err != nil || len(r.Messages) != 2 || r.Messages[1].Text != "2" || r.Next != r.Messages[1].ID {
			t.Fatalf("%s: first page %+v, %v", m.Self.Name, r, err)
		}
		r, err = m.Read(ctx, "d1", "claude:a", r.Next, 10)
		if err != nil || len(r.Messages) != 3 || r.Messages[0].Text != "3" || r.Next != 0 {
			t.Fatalf("%s: second page %+v, %v", m.Self.Name, r, err)
		}
		if r.Messages[0].Seq != 3 {
			t.Errorf("%s: seq = %d", m.Self.Name, r.Messages[0].Seq)
		}
	}
	if _, err := laptop.Read(ctx, "nobody", "claude:a", 0, 2); err == nil || !strings.Contains(err.Error(), `no node "nobody"`) {
		t.Errorf("unknown node: %v", err)
	}
	if _, err := laptop.Read(ctx, "desk", "claude:zzz", 0, 2); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown session: %v", err)
	}
}

func TestListFilters(t *testing.T) {
	desk, laptop, net := pair(t)
	put := func(m *machine, key, title, project, path string, updated int64) {
		m.src.put(key, title, updated)
		s := m.src.sessions[key]
		s.Project, s.ProjectPath = project, path
		m.src.sessions[key] = s
	}
	put(desk, "claude:1", "Fix the parser", "parser", "/home/alice/src/parser", 5000)
	put(desk, "codex:2", "100% coverage for a_b", "parser", "/home/alice/src/parser", 4000)
	put(desk, "claude:3", "Holiday plans", "notes", "/home/alice/notes", 3000)
	put(laptop, "claude:4", "Parser benchmarks", "bench", "/home/alice/src/bench", 2000)
	put(laptop, "gemini:5", "axb", "misc", "/home/alice/misc", 1000)
	net.sync()

	for name, tc := range map[string]struct {
		q    Query
		want string
	}{
		"everything":                   {Query{}, "claude:1 codex:2 claude:3 claude:4 gemini:5"},
		"limit":                        {Query{Limit: 2}, "claude:1 codex:2"},
		"node by name":                 {Query{Node: "laptop"}, "claude:4 gemini:5"},
		"node by id":                   {Query{Node: "d1"}, "claude:1 codex:2 claude:3"},
		"agent":                        {Query{Agent: "claude"}, "claude:1 claude:3 claude:4"},
		"project by name":              {Query{Project: "pars"}, "claude:1 codex:2"},
		"project by path":              {Query{Project: "/src/"}, "claude:1 codex:2 claude:4"},
		"since":                        {Query{Since: 3000}, "claude:1 codex:2 claude:3"},
		"text in title":                {Query{Text: []string{"PARSER"}}, "claude:1 codex:2 claude:4"},
		"text in project":              {Query{Text: []string{"notes"}}, "claude:3"},
		"every text must match":        {Query{Text: []string{"parser", "bench"}}, "claude:4"},
		"percent is not a wildcard":    {Query{Text: []string{"100%"}}, "codex:2"},
		"underscore is not a wildcard": {Query{Text: []string{"a_b"}}, "codex:2"},
		"quote is just text":           {Query{Text: []string{"' OR 1=1 --"}}, ""},
		"combined":                     {Query{Node: "desk", Agent: "claude", Since: 4000}, "claude:1"},
	} {
		var got []string
		for _, s := range desk.list(tc.q).Sessions {
			got = append(got, s.Key)
		}
		if strings.Join(got, " ") != tc.want {
			t.Errorf("%s: got %v, want %s", name, got, tc.want)
		}
	}
	if _, err := desk.List(ctx, Query{Node: "nobody"}); err == nil {
		t.Error("an unknown node was accepted")
	}
}

// Two nodes with the same name are told apart by id.
func TestRefsNameTheNodeUnambiguously(t *testing.T) {
	net := newNetwork(t)
	here := net.machine("h1", "here")
	a, b, odd := net.machine("aaaa", "box"), net.machine("bbbb", "box"), net.machine("cccc", "top/left")
	a.src.put("claude:1", "On a", 3)
	b.src.put("claude:1", "On b", 2)
	odd.src.put("claude:1", "On the odd one", 1)
	net.sync()

	l := here.list(Query{})
	want := []string{"aaaa/claude:1=On a", "bbbb/claude:1=On b", "cccc/claude:1=On the odd one"}
	if !slices.Equal(titles(l), want) {
		t.Fatalf("refs = %v, want %v", titles(l), want)
	}
	for _, s := range l.Sessions {
		node, key, _ := strings.Cut(s.Ref, "/")
		if r, err := here.Read(ctx, node, key, 0, 1); err != nil || r.Session.Title != s.Title {
			t.Errorf("reading %s: %+v, %v", s.Ref, r.Session, err)
		}
	}
	if _, err := here.Read(ctx, "box", "claude:1", 0, 1); err == nil || !strings.Contains(err.Error(), "several nodes") {
		t.Errorf("ambiguous name: %v", err)
	}
}

// A peer that sends nonsense is stopped; it cannot make this node loop or store without end.
func TestFeedThatMisbehavesIsRefused(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("claude:a", "A", 1)
	net.sync()

	for name, answer := range map[string]changesPage{
		"goes backwards": {Epoch: "e", Changes: []Change{{Rev: 5}, {Rev: 5}}},
		"no epoch":       {Changes: []Change{{Rev: 9}}},
		"too many":       {Epoch: "e", Changes: make([]Change, MaxPage+1)},
	} {
		laptop.Fetch = func(_ context.Context, _ Peer, _ string, out any) error {
			raw, _ := json.Marshal(answer)
			return json.Unmarshal(raw, out)
		}
		if err := laptop.Pull(ctx, desk.peer()); err == nil {
			t.Errorf("%s: the feed was accepted", name)
		}
	}

	asked := 0
	laptop.Fetch = func(_ context.Context, _ Peer, _ string, out any) error {
		asked++
		raw, _ := json.Marshal(changesPage{Epoch: "e", More: true})
		return json.Unmarshal(raw, out)
	}
	if err := laptop.Pull(ctx, desk.peer()); err != nil || asked > 2 {
		t.Errorf("an empty feed that promises more: %d requests, %v", asked, err)
	}

	laptop.Fetch = net.fetch
	net.sync()
	laptop.Fetch = func(_ context.Context, _ Peer, _ string, out any) error {
		raw, _ := json.Marshal(messagesPage{Rev: 1, More: true, Messages: []Message{{ID: 7, Text: "again"}}})
		return json.Unmarshal(raw, out)
	}
	if _, err := laptop.Read(ctx, "desk", "claude:a", 0, 10); err == nil {
		t.Error("a session that repeats itself was accepted")
	}
	if left := laptop.queryInt(`SELECT COUNT(*) FROM message_chunks`); left != 0 {
		t.Errorf("%d chunks of the refused copy were kept", left)
	}
}

func TestOverlongFieldsAreCut(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("claude:a", strings.Repeat("长", maxField), 1)
	net.sync()
	for _, m := range []*machine{desk, laptop} {
		if got := m.list(Query{}).Sessions[0].Title; len(got) > maxField || !strings.HasPrefix(got, "长长") {
			t.Errorf("%s keeps a title of %d bytes", m.Self.Name, len(got))
		}
	}
}

func TestStoreIsPrivate(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows has no Unix permission bits")
	}
	desk, laptop, net := pair(t)
	desk.src.put("claude:a", "A", 1, "text")
	net.sync()
	if _, _, err := laptop.readAll("desk", "claude:a", 10); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(laptop.dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			t.Fatal(err)
		}
		if perm := info.Mode().Perm(); perm&0o077 != 0 {
			t.Errorf("%s has mode %o", e.Name(), perm)
		}
	}
}

// A machine without an index of its own still sees the others.
func TestMachineWithoutAnIndex(t *testing.T) {
	desk, laptop, net := pair(t)
	laptop.Source = nil
	desk.src.put("claude:a", "A", 1, "text")
	net.sync()
	if got := titles(laptop.list(Query{})); !slices.Equal(got, []string{"desk/claude:a=A"}) {
		t.Errorf("laptop lists %v", got)
	}
	if texts, _, err := laptop.readAll("desk", "claude:a", 10); err != nil || len(texts) != 1 {
		t.Errorf("laptop reads %v, %v", texts, err)
	}
	if got := desk.list(Query{}); len(got.Sessions) != 1 || got.Nodes[1].Sessions != 0 {
		t.Errorf("desk sees %+v", got)
	}
}

// The index is refreshed before it is read, but not in every round.
func TestRefreshRunsEveryFewRounds(t *testing.T) {
	desk, _, net := pair(t)
	runs := 0
	desk.Refresh = func(context.Context) (string, error) {
		runs++
		desk.src.put(fmt.Sprintf("claude:%d", runs), "Found by the refresh", int64(runs))
		return "Refreshed.", nil
	}
	desk.SyncLocal(ctx)
	if runs != 1 || len(desk.list(Query{}).Sessions) != 1 {
		t.Fatalf("first round: %d refreshes", runs)
	}
	net.now = net.now.Add(Interval)
	desk.SyncLocal(ctx)
	if runs != 1 {
		t.Errorf("refreshed again after %v", Interval)
	}
	net.now = net.now.Add(refreshEvery)
	desk.SyncLocal(ctx)
	if runs != 2 || len(desk.list(Query{}).Sessions) != 2 {
		t.Errorf("after %v: %d refreshes", refreshEvery, runs)
	}

	desk.Refresh = func(context.Context) (string, error) { return "", errors.New("wake-cli: exit status 2") }
	desk.src.put("claude:x", "Still seen", 99)
	net.now = net.now.Add(refreshEvery)
	desk.SyncLocal(ctx)
	if len(desk.list(Query{}).Sessions) != 3 {
		t.Error("the index was not read after a failed refresh")
	}
}

// Whatever the index cannot do right now, the feeds of the peers are read.
func TestPeersAreReadWhenTheRefreshFails(t *testing.T) {
	desk, laptop, _ := pair(t)
	laptop.src.put("claude:c", "On the laptop", 1)
	laptop.SyncLocal(ctx)
	desk.src.put("claude:a", "Indexed earlier", 2)
	desk.Refresh = func(context.Context) (string, error) {
		return "", errors.New("wake-cli refresh did not finish within 2m0s and was stopped")
	}
	desk.Round(ctx)
	want := []string{"desk/claude:a=Indexed earlier", "laptop/claude:c=On the laptop"}
	if got := titles(desk.list(Query{})); !slices.Equal(got, want) {
		t.Errorf("after a refresh that failed, desk lists %v", got)
	}
}

// A peer starts speaking another protocol: its cached sessions stay readable and marked.
func TestPeerThatMovedToAnotherProtocol(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("claude:read", "Was read", 1000, "one", "two")
	desk.src.put("claude:unread", "Never read", 2000, "three")
	net.sync()
	if _, _, err := laptop.readAll("desk", "claude:read", 10); err != nil {
		t.Fatal(err)
	}

	desk.protocol = 2
	desk.src.put("claude:new", "After the update", 3000)
	net.resetRequests()
	laptop.Round(ctx)
	if len(net.snapshotRequests()) != 0 {
		t.Errorf("laptop asked a node of another protocol: %v", net.snapshotRequests())
	}

	l := laptop.list(Query{})
	if len(l.Sessions) != 2 || !l.Sessions[0].Incompatible || !l.Sessions[0].Online {
		t.Fatalf("laptop lists %+v, want the two sessions it had, marked", l.Sessions)
	}
	if n := l.Nodes[1]; !n.Incompatible || n.Protocol != 2 || !n.Online || n.Sessions != 2 || n.SyncedAt == nil {
		t.Errorf("desk in the listing = %+v", n)
	}
	if n := l.Nodes[0]; n.Incompatible || n.Protocol != 1 {
		t.Errorf("laptop itself in the listing = %+v", n)
	}

	texts, r, err := laptop.readAll("desk", "claude:read", 10)
	if err != nil || len(texts) != 2 || r.From != "cache" || len(net.snapshotRequests()) != 0 {
		t.Errorf("reading the copy: %v from %q, requests %v, %v", texts, r.From, net.snapshotRequests(), err)
	}
	_, _, err = laptop.readAll("desk", "claude:unread", 10)
	var notCached *NotCachedError
	if !errors.As(err, &notCached) || !strings.Contains(err.Error(), "desk speaks protocol 2 while this node speaks 1") || Code(err) != CodeIncompatible {
		t.Errorf("reading what was never read: %v", err)
	}
}

// Walking a paginated listing shows every session once, in order, for any page size.
func TestListingContinuesWithoutGapsOrRepeats(t *testing.T) {
	desk, laptop, net := pair(t)
	const total = 257
	for i := range total {
		desk.src.put(fmt.Sprintf("claude:%04d", i), fmt.Sprintf("Session %d", i), int64(1000+i/10))
		if i%3 == 0 {
			laptop.src.put(fmt.Sprintf("codex:%04d", i), fmt.Sprintf("Laptop %d", i), int64(1000+i/10))
		}
	}
	net.sync()
	all := total + (total+2)/3

	for _, size := range []int{1, 7, 50, MaxPage} {
		seen := make(map[string]bool)
		var order []Entry
		q := Query{Limit: size}
		for pages := 0; ; pages++ {
			if pages > all {
				t.Fatalf("page size %d: the listing does not end", size)
			}
			l := laptop.list(q)
			if len(l.Sessions) > size {
				t.Fatalf("page size %d: a page of %d", size, len(l.Sessions))
			}
			for _, s := range l.Sessions {
				if seen[s.Ref] {
					t.Fatalf("page size %d: %s is listed twice", size, s.Ref)
				}
				seen[s.Ref] = true
				order = append(order, s)
			}
			if l.Next == "" {
				break
			}
			if len(l.Sessions) != size {
				t.Fatalf("page size %d: a page of %d that says there is more", size, len(l.Sessions))
			}
			q.After = l.Next
		}
		if len(seen) != all {
			t.Errorf("page size %d: %d sessions listed, want %d", size, len(seen), all)
		}
		for i := 1; i < len(order); i++ {
			if order[i].UpdatedAt.After(order[i-1].UpdatedAt) {
				t.Fatalf("page size %d: not newest first at %d", size, i)
			}
		}
	}

	seen := 0
	q := Query{Node: "laptop", Text: []string{"Laptop"}, Limit: 20}
	for {
		l := laptop.list(q)
		for _, s := range l.Sessions {
			if s.Node != "laptop" {
				t.Fatalf("the filter was lost on a later page: %s", s.Ref)
			}
			seen++
		}
		if q.After = l.Next; q.After == "" {
			break
		}
	}
	if seen != (total+2)/3 {
		t.Errorf("filtered listing: %d sessions, want %d", seen, (total+2)/3)
	}
	if _, err := laptop.List(ctx, Query{After: "not-a-position"}); err == nil {
		t.Error("a made-up position was accepted")
	}
	if l := laptop.list(Query{Limit: MaxPage, Since: 99999}); l.Next != "" || len(l.Sessions) != 0 {
		t.Errorf("an empty listing says there is more: %+v", l)
	}
}

// The listing says, for this machine, why its sessions are not shared.
func TestListingSaysWhyThisMachineSharesNothing(t *testing.T) {
	desk, laptop, net := pair(t)
	desk.src.put("claude:a", "A", 1)
	net.sync()
	note := func(m *machine) string { return m.list(Query{}).Nodes[0].Note }
	if note(desk) != "" || note(laptop) != "" {
		t.Fatalf("notes while both share: %q, %q", note(desk), note(laptop))
	}

	desk.src.err = fmt.Errorf("%w: no Wake index at /home/alice/.local/share/wake/wake.db", ErrNoIndex)
	net.sync()
	if got := note(desk); !strings.Contains(got, "no Wake index at") {
		t.Errorf("note = %q", got)
	}
	if got := laptop.list(Query{}).Nodes[1].Note; got != "" {
		t.Errorf("laptop is told about desk's index: %q", got)
	}
	desk.src.err = nil
	net.sync()
	if got := note(desk); got != "" {
		t.Errorf("note after the index came back = %q", got)
	}

	laptop.Source = nil
	if got := note(laptop); got != ErrNoIndex.Error() {
		t.Errorf("note of a machine without an index = %q", got)
	}
}
