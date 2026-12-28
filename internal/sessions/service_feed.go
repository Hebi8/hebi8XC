package sessions

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
)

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
