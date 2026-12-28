package main

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Hebi8/hebi8XC/internal/sessions"
	"github.com/Hebi8/hebi8XC/internal/sessions/wake/waketest"
	"github.com/Hebi8/hebi8XC/scripts/internal/demo"
)

// The text that tries to run. Each piece would leave its own mark in the
// title of the page.
const (
	hostileKey     = "claude:hostile"
	hostileTitle   = `<img src=x onerror="document.title='PWNED-TITLE'">Refactor the importer`
	hostileProject = `<b onmouseover="document.title='PWNED-PROJECT'">importer</b>`
	hostileName    = "<svg onload=\"document.title=`PWNED-NODE`\">laptop"
	hostileScript  = `<script>document.title='PWNED-SCRIPT'</script>`
	hostileImage   = `<img src=x onerror="document.title='PWNED-MSG'">`
	hostileLink    = `javascript:document.title='PWNED-LINK'`
	hostileCode    = `<script>document.title='PWNED-CODE'</script>`
	honestLink     = "https://example.com/docs/importer?x=1"
	hostileTool    = `<img src=x onerror="document.title='PWNED-TOOL'">`
	hostileInput   = `<script>document.title='PWNED-INPUT'</script>`
	hostileOutput  = `<img src=x onerror="document.title='PWNED-OUTPUT'">`
	hostilePath    = `/home/alice/notes/<svg onload="document.title='PWNED-PATH'">.md`
	hostileThought = `<img src=x onerror="document.title='PWNED-THINKING'">`
	hostileArtKind = `<img src=x onerror="document.title='PWNED-ART-KIND'">markdown`
	hostileArtTit  = `<b onmouseover="document.title='PWNED-ART-TITLE'">Star Chart</b>`
	hostileArtBody = `<script>document.title='PWNED-ART-BODY'</script>Polaris azimuth table`
)

func hostile(desk, _, _ *waketest.DB) {
	now := time.Now().UnixMilli()
	desk.Put(waketest.Session{Key: hostileKey, Agent: "claude", Title: hostileTitle, Project: hostileProject,
		Path: "/home/alice/src/importer", UpdatedAt: now - 30_000},
		waketest.Message{Role: "user", Time: now - 90_000,
			Text: "Please look at the importer.\n" + hostileScript + "\n" + hostileImage + "\nDocs: " + honestLink + ", and not a link: " + hostileLink},
		waketest.Message{Role: "assistant", Time: now - 80_000,
			Text: "The loop skips the last row:\n\n```go\nfor i := 0; i < len(rows)-1; i++ {\n\timport(rows[i]) // " + hostileCode + "\n}\n```\n\nChanging the bound fixes it."})
	desk.Structure(hostileKey, 2, sessions.Message{Thinking: hostileThought, Calls: []sessions.Call{
		{Call: "c1", Tool: hostileTool, Input: hostileInput, Output: hostileOutput, Error: true,
			Files: []sessions.File{{Path: hostilePath, Op: "change"}}},
	}})
}

// Sessions whose messages are large as JSON though not in characters: the
// node writes each "<" as six bytes. Around a message of heavyKey it sends
// fewer messages than were asked for, and says with has_before that more
// come before them. Two messages of hugeKey are too large to be sent
// together, and an answer around the second always holds that one.
const (
	heavyKey = "claude:heavy"
	hugeKey  = "claude:huge"
)

func heavy(desk *waketest.DB) {
	now := time.Now().UnixMilli()
	const minute = 60_000
	var parts []waketest.Message
	for i := range 30 {
		parts = append(parts, waketest.Message{Role: "user", Time: now - int64(100-i)*minute,
			Text: fmt.Sprintf("Part %d of the page:\n", i+1) + strings.Repeat("<", 35_000)})
	}
	desk.Put(waketest.Session{Key: heavyKey, Agent: "claude", Title: "A page of markup, pasted in parts",
		Project: "atlas", Path: "/home/alice/src/atlas", UpdatedAt: now - 70*minute}, parts...)
	desk.Put(waketest.Session{Key: hugeKey, Agent: "claude", Title: "Two exports of the page, whole",
		Project: "atlas", Path: "/home/alice/src/atlas", UpdatedAt: now - 66*minute},
		waketest.Message{Role: "user", Time: now - 69*minute, Text: "Here are both exports."},
		waketest.Message{Role: "user", Time: now - 68*minute, Text: "The first:\n" + strings.Repeat("<", 190_000)},
		waketest.Message{Role: "user", Time: now - 67*minute, Text: "The second:\n" + strings.Repeat("<", 190_000)},
		waketest.Message{Role: "assistant", Time: now - 66*minute, Text: "They are the same."})
	// Like the rest of desk, they have their structure, of no calls.
	desk.SealStructure(heavyKey)
	desk.SealStructure(hugeKey)
}

type listing struct {
	IDs   []string `json:"ids"`
	Pages int      `json:"pages"`
	First int      `json:"first"`
}

// found is what the node itself answers to a search, with the places named
// as __t.places names those on the page.
type found struct {
	Places []string `json:"places"`
	More   bool     `json:"more"`
	Hits   []struct {
		ID  int64 `json:"id"`
		Rev int64 `json:"rev"`
	} `json:"hits"`
	Groups []struct {
		Hits int `json:"hits"`
	} `json:"groups"`
	Nodes []struct {
		ID   string `json:"id"`
		Note string `json:"note"`
	} `json:"nodes"`
}

// note is what the node said of the machine id in its answer.
func (f found) note(id string) string {
	for _, n := range f.Nodes {
		if n.ID == id {
			return n.Note
		}
	}
	return ""
}

// window is what the node itself answers when asked around a message.
type window struct {
	Seqs      []string `json:"seqs"`
	HasBefore bool     `json:"has_before"`
}

// message is a message of a session: its id, and the revision it was read at.
type message struct {
	ID  int64 `json:"id"`
	Rev int64 `json:"rev"`
}

// anchor is the message the page marks as a place found.
type anchor struct {
	Seq    string `json:"seq"`
	Badge  string `json:"badge"`
	Calls  []int  `json:"calls"`
	Open   bool   `json:"open"`
	InView bool   `json:"inView"`
}

// none is an answer to a search in which attic was not searched at all,
// as the node gives it when attic does not answer and nothing of it was
// read here before: no place on attic, and its note. The demo, where attic
// has a copy, does not come to that.
func none(attic string) string {
	return `__t.edit = (url, v) => url.includes('/sessions/search') ? { ...v,
		hits: v.hits.filter(h => h.node_id !== ` + q(attic) + `),
		sessions: v.sessions && v.sessions.filter(g => g.node_id !== ` + q(attic) + `),
		nodes: v.nodes.map(n => n.id === ` + q(attic) + ` ? { id: n.id, name: n.name, searched: 'none', note: 'peer search unavailable' } : n) } : v`
}

// reversed gives the search a range of dates from today to yesterday, the
// wrong way round, and returns how many requests the page made of it.
const reversed = `(() => {
	const now = new Date(), yesterday = new Date(now.getFullYear(), now.getMonth(), now.getDate() - 1);
	const before = __t.log.length;
	const s = document.getElementById('s-when');
	s.value = 'range';
	s.dispatchEvent(new Event('change', { bubbles: true }));
	document.getElementById('s-from').value = __t.ymd(now);
	const to = document.getElementById('s-to');
	to.value = __t.ymd(yesterday);
	to.dispatchEvent(new Event('change', { bubbles: true }));
	return __t.log.length - before; })()`

// aDayAgo is a time a day before now, to the minute, as JavaScript in the
// page: dayAgo, a number of milliseconds, and its forms in a node's note,
// utc and iso. shown is how the page writes it.
const aDayAgo = `const dayAgo = Math.floor((Date.now() - 864e5) / 6e4) * 6e4;
	const iso = new Date(dayAgo).toISOString().replace('.000Z', 'Z');
	const utc = iso.replace('T', ' ').replace('Z', ' UTC');
	const shown = (() => {
		const form = { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' };
		if (new Date(dayAgo).getFullYear() !== new Date().getFullYear()) form.year = 'numeric';
		return new Date(dayAgo).toLocaleString(document.documentElement.lang, form);
	})();`

// covered is an answer to a search in which laptop searched its message
// text in full, and its thinking and full tool inputs only back to a day
// ago, as a node says it, in scanned_since and in its note. It returns
// that time as the page writes it.
func covered(laptop string) string {
	return `(() => {
		` + aDayAgo + `
		__t.edit = (url, v) => url.includes('/sessions/search') ? { ...v, nodes: v.nodes.map(n => n.id === ` + q(laptop) + ` ? { ...n, scanned_since: dayAgo,
			note: 'message text searched completely; thinking and full tool inputs searched since ' + utc + '; add --since ' + iso + ' to narrow this scan' } : n) } : v;
		return shown;
	})()`
}

// The notes of desk and laptop in an answer edited by spent: each ran out
// of a budget of its own.
const (
	deskNote    = "messages examined through 2026-11-09T08:00:00Z; search time budget exhausted; results are incomplete; add --project or a narrower --since/--until range"
	laptopNote  = "search candidate limit reached; results are incomplete; add --project or a narrower --since/--until range"
	atticNote   = "searched held copies; search time budget exhausted; results are incomplete"
	archiveNote = "unmirrored copies in 2 matching session(s), newest 2026-11-09T08:00:00Z; add --since after it to leave them out"
)

// archivedSearch rewrites attic's search status to searched:"archive",
// complete or partial with an optional note.
func archivedSearch(attic string, partial bool, note string) string {
	return `__t.edit = (url, v) => url.includes('/sessions/search') ? { ...v,
		nodes: v.nodes.map(n => n.id === ` + q(attic) + ` ? { id: n.id, name: n.name, searched: 'archive', partial: ` + fmt.Sprint(partial) + `, note: ` + q(note) + ` } : n) } : v`
}

// archivedReading rewrites attic's kept session to from:"archive", online:false,
// gone:true, optional nodeName and note, preserving cached_at so origin notes render.
func archivedReading(attic, key, nodeName, note string) string {
	return `__t.edit = (url, v) => {
		if (url.includes('/sessions/messages')) return { ...v, from: 'archive', cached_at: v.cached_at || '2026-11-09T08:00:00Z', note: ` + q(note) + `, session: { ...v.session, node: ` + q(nodeName) + `, online: false, gone: true } };
		if (url.includes('/sessions?') || url.endsWith('/sessions')) return { ...v, sessions: (v.sessions || []).map(s => s.node_id === ` + q(attic) + ` && s.key === ` + q(key) + ` ? { ...s, node: ` + q(nodeName) + `, online: false, gone: true } : s) };
		return v;
	}`
}

// artifactsReading attaches two artifacts (one with hostile markup and one
// truncated) plus artifacts_dropped to message index 1 of a reading.
func artifactsReading(key string) string {
	return `__t.edit = (url, v) => {
		if (!url.includes('/sessions/messages') || !url.includes(` + q(url.QueryEscape(key)) + `) || !Array.isArray(v.messages) || v.messages.length < 2) return v;
		return {
			...v,
			messages: v.messages.map((m, i) => i !== 1 ? m : {
				...m,
				artifacts: [
					{ id: 'art-1', kind: ` + q(hostileArtKind) + `, title: ` + q(hostileArtTit) + `, content: ` + q(hostileArtBody) + ` },
					{ id: 'art-2', kind: 'code', title: 'Long snippet', content: 'prefix of a truncated artifact', truncated: true },
				],
				artifacts_dropped: 2,
			}),
		};
	}`
}

// spent is an answer to a search in which desk and laptop each ran out of
// a budget, with a note of its own, and laptop searched its thinking and
// full tool inputs only back to a day ago. Attic's note speaks of
// incomplete results, but attic does not say partial. It returns the time
// of laptop's cutoff as the page writes it.
func spent(desk, laptop, attic string) string {
	return `(() => {
		` + aDayAgo + `
		const edits = {
			` + q(desk) + `: { partial: true, note: ` + q(deskNote) + ` },
			` + q(laptop) + `: { partial: true, scanned_since: dayAgo,
				note: ` + q(laptopNote) + ` + '; thinking and full tool inputs searched since ' + utc + '; add --since ' + iso + ' to narrow this scan' },
			` + q(attic) + `: { note: ` + q(atticNote) + ` },
		};
		__t.edit = (url, v) => url.includes('/sessions/search') ? { ...v, nodes: v.nodes.map(n => ({ ...n, ...edits[n.id] })) } : v;
		return shown;
	})()`
}

// pictures writes pictures of the page to dir: of a demo of its own, which
// has nothing in it that tries to be markup, in a narrow and in a wide
// window, in English and in Chinese. After the list and a session that
// cannot be read come the search, grouped and not, a place found opened in
// its session, calls opened under a message, a machine that was not
// searched, the note that more was found than is listed, nothing found in
// full and in part, a node that cannot be reached, machines that each ran
// out of a budget, a place near the start of its session, as found and
// after its session changed, dates the wrong way round, a machine that
// searched its thinking only so far back, and a copy of text only.
func pictures(ctx context.Context, k *checker, dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	n, err := demo.Start(ctx, demo.Options{})
	if err != nil {
		return err
	}
	defer n.Close()
	c := k.c
	desk, laptop, attic := n.Data.IDs[0], n.Data.IDs[1], n.Data.IDs[2]
	home := n.URL[:strings.Index(n.URL, "?")]
	shot := func(name string, whole bool) {
		if err := c.shot(filepath.Join(dir, name+".png"), whole); err != nil {
			k.check("a picture", false, err)
		}
	}
	for _, width := range []int{390, 1440} {
		for _, language := range []string{"en-US", "zh-CN"} {
			name := fmt.Sprintf("%d-%s-", width, language[:2])
			if err := c.view(width, language); err != nil {
				return err
			}
			// Under another name of this machine the browser has no cookie
			// for the page: that is the notice.
			c.call("Page.navigate", map[string]any{"url": strings.Replace(home, "127.0.0.1", "localhost", 1)}, nil)
			k.await(`document.body.className === 'notice'`)
			shot(name+"1-notice", false)

			c.call("Page.navigate", map[string]any{"url": n.URL}, nil)
			k.await(`window.__t && __t.rows().length > 0 && !document.getElementById('more').disabled`)
			c.eval(`__t.hold = true; __t.press('refresh')`, nil)
			shot(name+"2-refresh-pending", false)
			c.eval(`document.getElementById('more').scrollIntoView({block: 'center'})`, nil)
			shot(name+"3-more-disabled", false)
			c.eval(`__t.release(0).then(() => { scrollTo(0, 0); document.getElementById('browse').scrollTop = 0; })`, nil)

			c.eval(`__t.hold = false; __t.held = []; __t.filter(`+q(attic)+`)`, nil)
			k.await(`__t.rows().length === ` + fmt.Sprint(n.Data.Sessions[2]))
			shot(name+"4-machines-and-rows", true)
			c.eval(`__t.click(`+q(attic)+`, `+q(n.Data.Unread)+`)`, nil)
			k.await(`document.querySelector('#notes p')`)
			shot(name+"5-cannot-be-read", false)

			// The search: how each machine was searched and the places
			// found, then grouped by session.
			c.call("Page.navigate", map[string]any{"url": home}, nil)
			k.await(`window.__t && __t.rows().length > 0 && !document.getElementById('more').disabled`)
			c.eval(`__t.press('mode-search'); __t.type('s-q', `+q(n.Data.Term)+`); __t.submit()`, nil)
			k.await(`__t.searched() && __t.places().length > 0`)
			c.eval(`document.activeElement.blur(); document.getElementById('modes').scrollIntoView()`, nil)
			shot(name+"6-search", false)
			c.eval(`__t.press('s-group')`, nil)
			k.await(`__t.searched() && document.querySelector('#hits .count')`)
			c.eval(`document.getElementById('modes').scrollIntoView()`, nil)
			shot(name+"7-grouped", false)
			// A place found in a call, deep in a long session.
			c.eval(`__t.press('s-group'); __t.type('s-q', `+q(`"`+n.Data.Anchor+`"`)+`); __t.submit()`, nil)
			k.await(`__t.searched() && __t.places().length === 1`)
			c.eval(`document.getElementById('s-more').open = true; document.getElementById('modes').scrollIntoView()`, nil)
			shot(name+"8-one-place-found", false)
			c.eval(`__t.choose(__t.places()[0])`, nil)
			k.await(`__t.anchor() && !document.getElementById('earlier').disabled`)
			shot(name+"9-anchor", false)
			// Above it, "earlier messages": the node says there are some.
			c.eval(`document.getElementById('reader-body').scrollIntoView()`, nil)
			shot(name+"9-anchor-top", false)
			// Calls under a message: the failed one and a change opened,
			// with the thinking.
			c.eval(`__t.open(`+q(n.Data.IDs[0])+`, `+q(n.Data.Code)+`)`, nil)
			k.await(`__t.seqs().length === 5`)
			c.eval(`(() => {
				const m = document.querySelectorAll('#messages > article')[1];
				m.querySelector('.thinking').open = true;
				const calls = m.querySelectorAll('.calls > li > details');
				calls[1].open = calls[2].open = true;
				m.scrollIntoView();
			})()`, nil)
			k.await(`document.querySelectorAll('#messages .calls pre').length === 4`)
			shot(name+"10-calls", false)
			// A machine that was not searched, and more found than listed.
			c.eval(none(attic)+`; document.getElementById('s-more').open = false; __t.type('s-q', `+q(n.Data.Broad)+`); __t.submit()`, nil)
			k.await(`__t.searched() && __t.places().length === 50`)
			c.eval(`__t.edit = null; document.getElementById('modes').scrollIntoView()`, nil)
			shot(name+"11-not-searched", false)
			c.eval(`document.getElementById('search-more').scrollIntoView({block: 'end'})`, nil)
			shot(name+"12-more", false)
			// Nothing found: searched in full, and in part.
			c.eval(`__t.type('s-q', 'zyzzyva'); __t.submit()`, nil)
			k.await(`__t.searched() && __t.places().length === 0`)
			c.eval(`document.getElementById('modes').scrollIntoView()`, nil)
			shot(name+"13-nothing-found", false)
			c.eval(`__t.type('s-q', ''); __t.type('s-file', 'importer/missing.go'); __t.submit()`, nil)
			k.await(`__t.searched() && __t.places().length === 0 && document.querySelector('#search-nodes [data-partial]')`)
			c.eval(`document.getElementById('modes').scrollIntoView()`, nil)
			shot(name+"14-nothing-found-in-part", false)
			// A search that fails: the node cannot be reached.
			c.eval(`__t.fail = true; __t.type('s-file', ''); __t.type('s-q', `+q(n.Data.Term)+`); __t.submit()`, nil)
			k.await(`__t.searched() && __t.places().length === 0`)
			c.eval(`__t.fail = false; document.getElementById('modes').scrollIntoView()`, nil)
			shot(name+"15-failed", false)
			// Desk and laptop each ran out of a budget, each with its note;
			// laptop's thinking was searched only so far back.
			c.eval(spent(desk, laptop, attic)+`; __t.submit()`, nil)
			k.await(`__t.searched() && __t.places().length > 0`)
			c.eval(`__t.edit = null; document.getElementById('modes').scrollIntoView()`, nil)
			shot(name+"16-incomplete", false)
			// A place near the start of its session, with nothing before
			// it; then the same place after its session changed.
			code := q(desk + "/" + n.Data.Code + "#")
			c.eval(`__t.type('s-q', ''); __t.type('s-file', `+q(n.Data.File)+`); __t.submit()`, nil)
			k.await(`__t.searched() && __t.places().some(p => p.startsWith(` + code + `))`)
			c.eval(`__t.choose(__t.places().find(p => p.startsWith(`+code+`)))`, nil)
			k.await(`__t.anchor() && !document.getElementById('earlier').disabled`)
			shot(name+"17-nothing-earlier", false)
			c.eval(`(() => { const d = document.querySelector('#hits > li.selected').dataset;
				__t.at(d.node, d.key, d.at, Number(d.rev) + 1000, d.call); })()`, nil)
			k.await(`__t.anchor() && document.querySelector('#notes p') && !document.getElementById('earlier').disabled`)
			c.eval(`document.getElementById('reader-body').scrollIntoView()`, nil)
			shot(name+"18-moved", false)
			// Dates the wrong way round: the page says so and asks nothing.
			c.eval(`__t.type('s-file', ''); __t.type('s-q', `+q(n.Data.Term)+`)`, nil)
			c.eval(reversed, nil)
			k.await(`__t.searched() && __t.places().length === 0`)
			c.eval(`document.getElementById('modes').scrollIntoView()`, nil)
			shot(name+"19-dates-reversed", false)
			// Laptop searched its thinking only so far back, all else in full.
			c.eval(`(() => { const s = document.getElementById('s-when'); s.value = ''; s.dispatchEvent(new Event('change', { bubbles: true })); })()`, nil)
			k.await(`__t.searched() && __t.places().length > 0`)
			c.eval(covered(laptop)+`; __t.submit()`, nil)
			k.await(`__t.searched() && document.querySelector('#search-nodes .side')`)
			c.eval(`__t.edit = null; document.getElementById('modes').scrollIntoView()`, nil)
			shot(name+"20-side-coverage", false)
			// Attic's kept copy, which has its text only.
			c.eval(`__t.open(`+q(attic)+`, `+q(n.Data.Kept)+`)`, nil)
			k.await(`__t.seqs().length === 2 && document.querySelector('#notes p')`)
			c.eval(`document.getElementById('reader-body').scrollIntoView()`, nil)
			shot(name+"21-text-only", false)
		}
	}
	fmt.Println("written to " + dir)
	return nil
}
