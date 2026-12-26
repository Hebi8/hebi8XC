package sessions

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestCombinedDedupAndRouting(t *testing.T) {
	wake, acp := newSource(), newSource()
	wake.put("antigravity:same", "Wake", 10, "old")
	wake.put("antigravity:other", "same title", 10, "different session")
	wake.put("claude:same", "another agent", 10, "claude")
	acp.put("antigravity-acp:same", "ACP", 20, "new")
	c := &Combined{Wake: wake, ACP: acp}
	list, err := c.Sessions(ctx)
	if err != nil || len(list) != 3 {
		t.Fatal(list, err)
	}
	for _, s := range list {
		if s.Key == "antigravity:same" {
			t.Fatal("duplicate survived")
		}
	}
	msgs, _, err := c.Messages(ctx, "antigravity-acp:same", 0, 10, PageBudget)
	if err != nil || len(msgs) != 1 || msgs[0].Text != "new" {
		t.Fatal(msgs, err)
	}
	if msgs, _, err := c.Messages(ctx, "antigravity:same", 0, 10, PageBudget); err != nil || len(msgs) != 1 || msgs[0].Text != "old" {
		t.Fatal(msgs, err)
	}
	msgs, _, err = c.Messages(ctx, "claude:same", 0, 10, PageBudget)
	if err != nil || len(msgs) != 1 || msgs[0].Text != "claude" {
		t.Fatal(msgs, err)
	}
}

func TestCombinedOptionalAndFailedSources(t *testing.T) {
	wake, acp := newSource(), newSource()
	wake.err = ErrNoIndex
	acp.err = ErrNoIndex
	c := &Combined{Wake: wake, ACP: acp}
	if _, err := c.Sessions(ctx); !errors.Is(err, ErrNoIndex) {
		t.Fatal(err)
	}
	acp.err = nil
	acp.put("antigravity-acp:a", "ACP", 10, "text")
	if list, err := c.Sessions(ctx); err != nil || len(list) != 1 {
		t.Fatal(list, err)
	}
	wake.err = nil
	wake.put("codex:b", "Wake", 20, "text")
	if list, err := c.Sessions(ctx); err != nil || len(list) != 2 {
		t.Fatal(list, err)
	}
	for _, failure := range []error{ErrNoIndex, errors.New("broken schema")} {
		wake.err = failure
		acp.put("antigravity-acp:a", "ACP updated", 30, "new text")
		list, err := c.Sessions(ctx)
		if err != nil || len(list) != 2 || list[0].Title != "ACP updated" || list[1].Title != "Wake" {
			t.Fatal("failed source should retain its list while ACP advances", list, err)
		}
		if !errors.Is(c.Stale(), failure) {
			t.Fatal("a retained list should be reported", c.Stale())
		}
	}
	wake.err = nil
	wake.remove("codex:b")
	wake.put("codex:c", "Wake recovered", 40, "text")
	acp.err = errors.New("unreadable directory")
	if list, err := c.Sessions(ctx); err != nil || len(list) != 2 || list[0].Title != "ACP updated" || list[1].Key != "codex:c" {
		t.Fatal("recovery should publish Wake changes while ACP retains its list", list, err)
	}
	if !errors.Is(c.Stale(), acp.err) {
		t.Fatal("the failing ACP source should be reported", c.Stale())
	}
	acp.err = nil
	if _, err := c.Sessions(ctx); err != nil || c.Stale() != nil {
		t.Fatal("nothing is stale once every source reads again", err, c.Stale())
	}
}

func TestSyncLocalReportsARetainedList(t *testing.T) {
	desk, _, _ := pair(t)
	wake, acp := newSource(), newSource()
	wake.put("codex:a", "Wake", 10, "text")
	acp.err = ErrNoIndex
	desk.Source = &Combined{Wake: wake, ACP: acp}
	desk.SyncLocal(ctx)
	if note := desk.localNote(); note != "" {
		t.Fatal("note after a good round:", note)
	}
	wake.err = errors.New("broken schema")
	desk.SyncLocal(ctx)
	if note := desk.localNote(); !strings.Contains(note, "broken schema") {
		t.Fatal("a source read from its last list should be noted, got", note)
	}
	if got := desk.list(Query{}); len(got.Sessions) != 1 || got.Sessions[0].Key != "codex:a" {
		t.Fatal("the last list should still be shared", got.Sessions)
	}
	wake.err = nil
	desk.SyncLocal(ctx)
	if note := desk.localNote(); note != "" {
		t.Fatal("note after recovery:", note)
	}
}

func TestCombinedMessagesBeforeListing(t *testing.T) {
	wake, acp := newSource(), newSource()
	wake.put("codex:a", "Wake", 10, "wake text")
	acp.put("antigravity-acp:b", "ACP", 20, "acp text")
	c := &Combined{Wake: wake, ACP: acp}
	for key, want := range map[string]string{"codex:a": "wake text", "antigravity-acp:b": "acp text"} {
		msgs, _, err := c.Messages(ctx, key, 0, 10, PageBudget)
		if err != nil || len(msgs) != 1 || msgs[0].Text != want {
			t.Fatal(key, msgs, err)
		}
	}
}

func TestCombinedRestartReadsPersistedFeed(t *testing.T) {
	n := newNetwork(t)
	m := n.machine("desk", "Desk")
	wake, acp := newSource(), newSource()
	wake.put("antigravity:same", "Wake duplicate", 10, "old")
	wake.put("codex:a", "Wake", 10, "wake text")
	acp.put("antigravity-acp:same", "ACP", 20, "acp text")
	m.Source = &Combined{Wake: wake, ACP: acp}
	m.SyncLocal(ctx)
	if err := m.Store.Close(); err != nil {
		t.Fatal(err)
	}
	m.open("desk", "Desk")
	m.Source = &Combined{Wake: wake, ACP: acp}
	// A fresh Combined has not listed either source; the persisted feed still
	// authorizes reads and rejects the Wake entry hidden by deduplication.
	for key, want := range map[string]string{"codex:a": "wake text", "antigravity-acp:same": "acp text"} {
		page, err := m.LocalMessages(ctx, key, 0, MaxPage)
		if err != nil || len(page.Messages) != 1 || page.Messages[0].Text != want {
			t.Fatal(key, page, err)
		}
	}
	if _, err := m.LocalMessages(ctx, "antigravity:same", 0, MaxPage); !errors.Is(err, ErrNotFound) {
		t.Fatal("hidden duplicate must remain unreadable", err)
	}
}

func TestCombinedInitialFailureAndEmptySuccess(t *testing.T) {
	wake, acp := newSource(), newSource()
	acp.put("antigravity-acp:a", "ACP", 10, "text")
	wake.err = errors.New("broken schema")
	c := &Combined{Wake: wake, ACP: acp}
	list, err := c.Sessions(ctx)
	if err != nil || len(list) != 1 || list[0].Key != "antigravity-acp:a" {
		t.Fatal("a healthy source should still publish when the other fails initially", list, err)
	}
	if !errors.Is(c.Stale(), wake.err) {
		t.Fatal("initial failure of the other source should be reported in Stale", c.Stale())
	}
	if c.CoversKey("codex:x") || !c.CoversKey("antigravity-acp:a") {
		t.Fatal("CoversKey should cover only the healthy ACP namespace")
	}
	// When no source succeeds and neither has a prior list, the round fails.
	acp.err = ErrNoIndex
	c2 := &Combined{Wake: wake, ACP: acp}
	if _, err := c2.Sessions(ctx); !errors.Is(err, wake.err) {
		t.Fatal("when all sources fail without a prior list, the round must fail", err)
	}
	acp.err = nil
	wake.err = nil
	if list, err := c.Sessions(ctx); err != nil || len(list) != 1 || c.Stale() != nil {
		t.Fatal(list, err, c.Stale())
	}
	wake.err = errors.New("broken again")
	acp.put("antigravity-acp:b", "New ACP", 20, "text")
	if list, err := c.Sessions(ctx); err != nil || len(list) != 2 {
		t.Fatal("an empty successful list also counts as a prior success", list, err)
	}
}

func TestCombinedRestartSingleSourceUnavailablePreservesPersistedSessions(t *testing.T) {
	n := newNetwork(t)
	desk := n.machine("d1", "desk")
	laptop := n.machine("l1", "laptop")
	wake, acp := newSource(), newSource()
	wake.put("codex:w1", "Wake 1", 1000, "wake body")
	wake.put("antigravity:dup", "Wake dup", 1000, "old dup")
	wake.put("antigravity:promote", "Wake promote", 1000, "old promote")
	acp.put("antigravity-acp:a1", "ACP 1", 2000, "acp body 1")
	acp.put("antigravity-acp:dup", "ACP dup", 2000, "new dup")
	desk.Source = &Combined{Wake: wake, ACP: acp}

	desk.SyncLocal(ctx)
	laptop.Round(ctx)
	if _, _, err := laptop.readAll("desk", "codex:w1", 10); err != nil {
		t.Fatal(err)
	}

	// Restart desk while Wake temporarily returns ErrNoIndex and ACP updates.
	if err := desk.Store.Close(); err != nil {
		t.Fatal(err)
	}
	desk.open("d1", "desk")
	wake.err = ErrNoIndex
	acp.remove("antigravity-acp:a1")
	acp.put("antigravity-acp:a2", "ACP 2", 3000, "acp body 2")
	acp.put("antigravity-acp:promote", "ACP promote", 3000, "promoted")
	desk.Source = &Combined{Wake: wake, ACP: acp}
	desk.SyncLocal(ctx)

	// Persisted Wake session codex:w1 must survive, ACP delta must apply, and
	// active antigravity-acp:promote must still suppress persisted antigravity:promote.
	if _, _, _, ok, err := desk.Store.LookupAny(ctx, "d1", "codex:w1"); err != nil || !ok {
		t.Fatalf("codex:w1 was deleted after restart with Wake ErrNoIndex: ok=%v err=%v", ok, err)
	}
	if _, _, _, ok, err := desk.Store.LookupAny(ctx, "d1", "antigravity-acp:a1"); err != nil || ok {
		t.Fatalf("removed ACP session a1 should be deleted: ok=%v err=%v", ok, err)
	}
	if _, _, _, ok, err := desk.Store.LookupAny(ctx, "d1", "antigravity-acp:a2"); err != nil || !ok {
		t.Fatalf("new ACP session a2 missing: ok=%v err=%v", ok, err)
	}
	if _, _, _, ok, err := desk.Store.LookupAny(ctx, "d1", "antigravity:promote"); err != nil || ok {
		t.Fatalf("antigravity:promote should be suppressed by active antigravity-acp:promote: ok=%v err=%v", ok, err)
	}

	// Downstream light node must keep codex:w1 and its cached copy after pulling desk.
	laptop.Round(ctx)
	if _, cached, err := laptop.Store.Cached(ctx, "d1", "codex:w1"); err != nil || !cached {
		t.Fatalf("laptop lost cached copy of codex:w1: cached=%v err=%v", cached, err)
	}

	// Restart desk while Wake fails with a non-ErrNoIndex error and ACP adds a3.
	if err := desk.Store.Close(); err != nil {
		t.Fatal(err)
	}
	desk.open("d1", "desk")
	wake.err = errors.New("broken schema")
	acp.put("antigravity-acp:a3", "ACP 3", 4000, "acp body 3")
	desk.Source = &Combined{Wake: wake, ACP: acp}
	desk.SyncLocal(ctx)
	if _, _, _, ok, err := desk.Store.LookupAny(ctx, "d1", "antigravity-acp:a3"); err != nil || !ok {
		t.Fatalf("healthy ACP session a3 blocked by Wake initial error: ok=%v err=%v", ok, err)
	}
	if _, _, _, ok, err := desk.Store.LookupAny(ctx, "d1", "codex:w1"); err != nil || !ok {
		t.Fatalf("codex:w1 lost when Wake failed on startup: ok=%v err=%v", ok, err)
	}
	if note := desk.localNote(); !strings.Contains(note, "broken schema") {
		t.Fatalf("localNote = %q, want broken schema warning", note)
	}

	// Restart desk while ACP returns ErrNoIndex and Wake succeeds (including antigravity:dup):
	// persisted antigravity-acp:dup must stay alive AND keep suppressing antigravity:dup.
	if err := desk.Store.Close(); err != nil {
		t.Fatal(err)
	}
	desk.open("d1", "desk")
	wake.err = nil
	wake.put("codex:w2", "Wake 2", 5000, "wake body 2")
	acp.err = ErrNoIndex
	desk.Source = &Combined{Wake: wake, ACP: acp}
	desk.SyncLocal(ctx)
	if _, _, _, ok, err := desk.Store.LookupAny(ctx, "d1", "antigravity-acp:dup"); err != nil || !ok {
		t.Fatalf("persisted ACP session dup lost when ACP unavailable: ok=%v err=%v", ok, err)
	}
	if _, _, _, ok, err := desk.Store.LookupAny(ctx, "d1", "antigravity:dup"); err != nil || ok {
		t.Fatalf("Wake duplicate antigravity:dup leaked while persisted antigravity-acp:dup is active: ok=%v err=%v", ok, err)
	}
	if _, _, _, ok, err := desk.Store.LookupAny(ctx, "d1", "codex:w2"); err != nil || !ok {
		t.Fatalf("new Wake session codex:w2 missing: ok=%v err=%v", ok, err)
	}
}

func TestCombinedStaleSourceDoesNotBlockPushArchive(t *testing.T) {
	n := newNetwork(t)
	desk := n.machine("d1", "desk")
	arch := n.machine("a1", "archive")
	arch.Archive = true
	arch.Self.Archive = true

	wake, acp := newSource(), newSource()
	wake.put("codex:w1", "Wake 1", 1000, "wake body")
	acp.put("antigravity-acp:a1", "ACP 1", 2000, "acp body 1")
	desk.Source = &Combined{Wake: wake, ACP: acp}

	// One-way topology: archive cannot pull desk; desk pushes to archive via Round.
	desk.Round(ctx)
	if _, cached, err := arch.Store.Cached(ctx, "d1", "antigravity-acp:a1"); err != nil || !cached {
		t.Fatalf("initial push of a1 failed: cached=%v err=%v", cached, err)
	}

	// Wake breaks while ACP adds a new session; localNote is non-empty,
	// yet healthy ACP session a2 must still push to the one-way archive.
	wake.err = errors.New("broken schema")
	acp.put("antigravity-acp:a2", "ACP 2", 3000, "fresh acp pushed during wake outage")
	desk.Round(ctx)

	if note := desk.localNote(); !strings.Contains(note, "broken schema") {
		t.Fatalf("localNote = %q, want broken schema", note)
	}
	if _, cached, err := arch.Store.Cached(ctx, "d1", "antigravity-acp:a2"); err != nil || !cached {
		t.Fatalf("healthy ACP session a2 was not pushed while Wake was stale: cached=%v err=%v", cached, err)
	}
}

type searchErrSource struct {
	*memSource
}

func (s *searchErrSource) Search(ctx context.Context, q SearchQuery) (LocalSearchResult, error) {
	if s.err != nil {
		return LocalSearchResult{}, s.err
	}
	return ScanSearch(ctx, s.memSource, q)
}

func TestCombinedSearchReportsPartialWhenMissingSourceHasPublishedSessions(t *testing.T) {
	n := newNetwork(t)
	desk := n.machine("d1", "desk")
	wake := &searchErrSource{memSource: newSource()}
	acp := newSource()
	wake.put("codex:w1", "Wake 1", 1000, "wakeneedle")
	acp.put("antigravity-acp:a1", "ACP 1", 2000, "acpneedle")
	desk.Source = &Combined{Wake: wake, ACP: acp}
	desk.SyncLocal(ctx)

	// Simulate restart where Wake index is temporarily missing (ErrNoIndex),
	// while sessions.db still holds the published Wake session codex:w1.
	if err := desk.Store.Close(); err != nil {
		t.Fatal(err)
	}
	desk.open("d1", "desk")
	wake.err = ErrNoIndex
	desk.Source = &Combined{Wake: wake, ACP: acp}
	desk.SyncLocal(ctx)

	res, err := desk.LocalSearch(ctx, SearchQuery{Terms: []string{"wakeneedle"}, Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Partial || !strings.Contains(res.Note, searchSourceUnavailableNote) {
		t.Fatalf("LocalSearch with missing Wake source and published Wake session = %+v, want partial=true and unavailable note", res)
	}

	// Filtering strictly to the healthy source (agent=antigravity-acp) has no published
	// matching sessions on the missing Wake source, so it stays complete (partial=false).
	resACP, err := desk.LocalSearch(ctx, SearchQuery{Terms: []string{"acpneedle"}, Agent: "antigravity-acp", Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if resACP.Partial || len(resACP.Hits) != 1 {
		t.Fatalf("LocalSearch scoped to healthy ACP = %+v, want 1 hit partial=false", resACP)
	}
}

type wakeLikeSearchSource struct {
	*memSource
	lastAllowed map[string]int64
}

func (w *wakeLikeSearchSource) Search(ctx context.Context, q SearchQuery) (LocalSearchResult, error) {
	if w.err != nil {
		return LocalSearchResult{}, w.err
	}
	// Mirror wake.Index.Search: ignore q.LocalSessions and scope strictly via q.AllowedKeys.
	w.lastAllowed = q.AllowedKeys
	q.LocalSessions = nil
	return ScanSearch(ctx, w.memSource, q)
}

func TestFreezeLegacyWakeAntigravityAndTotalOwnership(t *testing.T) {
	n := newNetwork(t)
	desk := n.machine("d1", "desk")

	// Pre-upgrade state: Wake published antigravity:old1, a deleted tombstone
	// antigravity:old-del, codex:c1, and ACP published antigravity-acp:a1.
	// Also seed a remote node's antigravity:remote1 which must NOT be frozen for d1.
	if _, err := desk.Store.SetLocal(ctx, "d1", []Session{
		{Key: "antigravity:old1", Agent: "antigravity", Reader: "", Title: "Old Wake", Messages: 1, UpdatedAt: 1000},
		{Key: "antigravity:old-del", Agent: "antigravity", Reader: "", Title: "Old Deleted", Messages: 1, UpdatedAt: 1000},
		{Key: "antigravity-acp:a1", Agent: "antigravity-acp", Reader: "acp", Title: "ACP 1", Messages: 1, UpdatedAt: 1000},
		{Key: "codex:c1", Agent: "codex", Reader: "", Title: "Codex 1", Messages: 1, UpdatedAt: 1000},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := desk.Store.SetLocal(ctx, "d1", []Session{
		{Key: "antigravity:old1", Agent: "antigravity", Reader: "", Title: "Old Wake", Messages: 1, UpdatedAt: 1000},
		{Key: "antigravity-acp:a1", Agent: "antigravity-acp", Reader: "acp", Title: "ACP 1", Messages: 1, UpdatedAt: 1000},
		{Key: "codex:c1", Agent: "codex", Reader: "", Title: "Codex 1", Messages: 1, UpdatedAt: 1000},
	}); err != nil {
		t.Fatal(err)
	}
	if err := desk.Store.ApplyRemote(ctx, "other", "other", "ep-other", []Change{{
		Rev:     1,
		Session: Session{Key: "antigravity:remote1", Agent: "antigravity", Title: "Remote", Messages: 1, UpdatedAt: 1000},
	}}, 1, true); err != nil {
		t.Fatal(err)
	}

	legacy, err := desk.Store.FreezeLegacyWakeAntigravity(ctx, "d1")
	if err != nil {
		t.Fatal(err)
	}
	if len(legacy) != 2 || !legacy["antigravity:old1"] || !legacy["antigravity:old-del"] {
		t.Fatalf("frozen legacy set = %v, want {antigravity:old1, antigravity:old-del}", legacy)
	}

	// Wire Combined with Wake + ACP + CLI + frozen LegacyWake.
	wake := &wakeLikeSearchSource{memSource: newSource()}
	acp := newSource()
	cli := newSource()

	wake.put("antigravity:old1", "Old Wake", 1000, "sharedneedle wake-old-msg")
	wake.put("antigravity:new1", "Wake Dup of CLI", 1500, "sharedneedle wake-stale-dup")
	wake.put("codex:c1", "Codex 1", 1000, "codex-msg")
	acp.put("antigravity-acp:a1", "ACP 1", 1000, "acp-msg")
	// Even if a CLI mock contains old1, Combined total ownership routes old1 to Wake.
	cli.put("antigravity:old1", "CLI Ignored Old", 2000, "cli-old-should-not-win")
	cli.put("antigravity:new1", "CLI Native New", 2000, "sharedneedle cli-full-msg")
	sNew := cli.sessions["antigravity:new1"]
	sNew.Agent, sNew.Reader = "antigravity", "acp"
	cli.sessions["antigravity:new1"] = sNew
	cli.put("antigravity:new2", "CLI Native Keep", 2500, "cli-keep-msg")
	sNew2 := cli.sessions["antigravity:new2"]
	sNew2.Agent, sNew2.Reader = "antigravity", "acp"
	cli.sessions["antigravity:new2"] = sNew2

	comb := &Combined{Wake: wake, ACP: acp, CLI: cli, LegacyWake: legacy}
	desk.Source = comb
	desk.SyncLocal(ctx)

	// Old key stays on Wake; new keys come from CLI.
	if pg, err := desk.LocalMessages(ctx, "antigravity:old1", 0, 10); err != nil || len(pg.Messages) != 1 || pg.Messages[0].Text != "sharedneedle wake-old-msg" {
		t.Fatalf("legacy key read = %+v, %v", pg, err)
	}
	if pg, err := desk.LocalMessages(ctx, "antigravity:new1", 0, 10); err != nil || len(pg.Messages) != 1 || pg.Messages[0].Text != "sharedneedle cli-full-msg" {
		t.Fatalf("CLI key read = %+v, %v", pg, err)
	}
	if sess, _, ok, err := desk.Store.Lookup(ctx, "d1", "antigravity:new1"); err != nil || !ok || sess.Reader != "acp" || sess.Title != "CLI Native New" {
		t.Fatalf("stored CLI session = %+v ok=%v err=%v", sess, ok, err)
	}

	// Combined.Search partitions AllowedKeys so Wake never sees or double-hits CLI-owned new1/new2.
	res, err := desk.LocalSearch(ctx, SearchQuery{Terms: []string{"sharedneedle"}, Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if wake.lastAllowed["antigravity:new1"] != 0 || wake.lastAllowed["antigravity:new2"] != 0 || wake.lastAllowed["antigravity-acp:a1"] != 0 {
		t.Fatalf("Wake AllowedKeys leaked non-Wake keys: %v", wake.lastAllowed)
	}
	if wake.lastAllowed["antigravity:old1"] == 0 || wake.lastAllowed["codex:c1"] == 0 {
		t.Fatalf("Wake AllowedKeys missing Wake keys: %v", wake.lastAllowed)
	}
	if len(res.Hits) != 2 {
		t.Fatalf("LocalSearch hits = %+v, want 2 (1 legacy Wake + 1 CLI, no Wake double-hit)", res.Hits)
	}
	gotSnippets := map[string]string{}
	for _, h := range res.Hits {
		gotSnippets[h.Key] = h.Snippet
	}
	if !strings.Contains(gotSnippets["antigravity:old1"], "wake-old-msg") || !strings.Contains(gotSnippets["antigravity:new1"], "cli-full-msg") {
		t.Fatalf("LocalSearch hit snippets = %v", gotSnippets)
	}

	// Deleting new1 from CLI marks it deleted in sessions.db and NEVER resurrects Wake's duplicate.
	cli.remove("antigravity:new1")
	desk.SyncLocal(ctx)
	if _, _, ok, err := desk.Store.Lookup(ctx, "d1", "antigravity:new1"); err != nil || ok {
		t.Fatalf("deleted CLI session resurrected from Wake: ok=%v err=%v", ok, err)
	}
	if _, err := desk.LocalMessages(ctx, "antigravity:new1", 0, 10); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted CLI LocalMessages err = %v, want ErrNotFound", err)
	}
	if msgs, _, err := comb.Messages(ctx, "antigravity:new1", 0, 10, PageBudget); err != nil || len(msgs) != 0 {
		t.Fatalf("deleted CLI Messages fell back to Wake: msgs=%+v err=%v", msgs, err)
	}

	// Restarting after CLI tombstone does NOT retroactively add antigravity:new1 to legacy_wake_antigravity.
	legacyAgain, err := desk.Store.FreezeLegacyWakeAntigravity(ctx, "d1")
	if err != nil {
		t.Fatal(err)
	}
	if len(legacyAgain) != 2 || legacyAgain["antigravity:new1"] {
		t.Fatalf("re-freeze changed legacy set: %v", legacyAgain)
	}

	// Restart with CLI unavailable (ErrNoIndex): persisted new2 stays alive and Wake does not overwrite it.
	if err := desk.Store.Close(); err != nil {
		t.Fatal(err)
	}
	desk.open("d1", "desk")
	wake.put("antigravity:new2", "Wake Bad Overwrite", 9999, "wrong")
	cli.err = ErrNoIndex
	desk.Source = &Combined{Wake: wake, ACP: acp, CLI: cli, LegacyWake: legacyAgain}
	desk.SyncLocal(ctx)
	if sess, _, ok, err := desk.Store.Lookup(ctx, "d1", "antigravity:new2"); err != nil || !ok || sess.Title != "CLI Native Keep" {
		t.Fatalf("CLI session during ErrNoIndex = %+v ok=%v err=%v", sess, ok, err)
	}

	// Freezing on a brand-new empty store persists empty meta so future CLI tombstones are never frozen.
	freshNode := n.machine("d2", "fresh")
	emptyLegacy, err := freshNode.Store.FreezeLegacyWakeAntigravity(ctx, "d2")
	if err != nil || len(emptyLegacy) != 0 {
		t.Fatalf("empty store freeze = %v, %v", emptyLegacy, err)
	}
	if _, err := freshNode.Store.SetLocal(ctx, "d2", []Session{{Key: "antigravity:brandnew", Agent: "antigravity", Reader: "acp", Messages: 1, UpdatedAt: 1000}}); err != nil {
		t.Fatal(err)
	}
	if _, err := freshNode.Store.SetLocal(ctx, "d2", nil); err != nil {
		t.Fatal(err)
	}
	emptyLegacy2, err := freshNode.Store.FreezeLegacyWakeAntigravity(ctx, "d2")
	if err != nil || len(emptyLegacy2) != 0 {
		t.Fatalf("subsequent freeze after CLI tombstone = %v, %v", emptyLegacy2, err)
	}
}
