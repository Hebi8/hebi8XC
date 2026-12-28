package sessions

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
)

// Combined publishes Wake, ACP, locally imported web and Antigravity CLI sessions.
// An ACP-native copy wins over antigravity:<id>. When CLI is configured, non-legacy
// antigravity:<id> keys belong permanently to CLI and never fall back to Wake;
// frozen LegacyWake keys remain owned by Wake.
// Titles and paths are not identities: only the same native id is deduplicated.
type Combined struct {
	Wake, ACP, Web, CLI Source
	LegacyWake          map[string]bool
	Log                 *slog.Logger
	mu                  sync.Mutex
	last                map[int][]Session
	covered             [4]bool
	stale               error
}

func (c *Combined) logger() *slog.Logger {
	if c.Log != nil {
		return c.Log
	}
	return slog.Default()
}

func (c *Combined) sources() [4]Source { return [4]Source{c.Wake, c.ACP, c.Web, c.CLI} }

func (c *Combined) sourceIndex(key string) int {
	switch {
	case strings.HasPrefix(key, "antigravity-acp:"):
		return 1
	case strings.HasPrefix(key, "webchat:"):
		return 2
	case strings.HasPrefix(key, "antigravity:"):
		if c.CLI != nil && !c.LegacyWake[key] {
			return 3
		}
		return 0
	}
	return 0
}

func (c *Combined) Sessions(ctx context.Context) ([]Session, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.last == nil {
		c.last = make(map[int][]Session)
	}
	c.stale = nil
	c.covered = [4]bool{}
	all := make(map[string]Session)
	var missing error
	var firstErr error
	available := false
	for i, source := range c.sources() {
		if source == nil {
			continue
		}
		list, err := source.Sessions(ctx)
		if i == 2 && err == nil && len(list) == 0 {
			keep := false
			if wa, ok := source.(interface {
				HasAny(context.Context) (bool, error)
			}); ok {
				keep, err = wa.HasAny(ctx)
			}
			if err == nil && !keep {
				delete(c.last, i)
				continue
			}
		}
		if err != nil {
			if previous, ok := c.last[i]; ok {
				list = previous
				c.stale = errors.Join(c.stale, err)
			} else if errors.Is(err, ErrNoIndex) {
				missing = errors.Join(missing, err)
				continue
			} else {
				if firstErr == nil {
					firstErr = err
				}
				c.stale = errors.Join(c.stale, err)
				continue
			}
		} else {
			c.last[i] = list
			c.covered[i] = true
		}
		available = true
		for _, s := range list {
			if c.sourceIndex(s.Key) != i {
				continue
			}
			all[s.Key] = s
		}
	}
	if !available {
		c.stale = nil
		if firstErr != nil {
			return nil, firstErr
		}
		if missing == nil {
			missing = ErrNoIndex
		}
		return nil, missing
	}
	for key := range all {
		if id, ok := strings.CutPrefix(key, "antigravity-acp:"); ok {
			delete(all, "antigravity:"+id)
		}
	}
	out := make([]Session, 0, len(all))
	for _, s := range all {
		out = append(out, s)
	}
	slices.SortFunc(out, func(a, b Session) int { return cmp.Compare(a.Key, b.Key) })
	return out, nil
}

// CoversKey reports whether the latest Sessions call successfully enumerated
// the source that owns key's namespace and authoritatively observed key.
func (c *Combined) CoversKey(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	idx := c.sourceIndex(key)
	src := c.sources()[idx]
	if !c.covered[idx] {
		return false
	}
	if sc, ok := src.(interface{ CoversKey(string) bool }); ok {
		return sc.CoversKey(key)
	}
	return true
}

// Stale returns the errors of the sources whose last successful list the latest Sessions kept, or nil.
func (c *Combined) Stale() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stale
}

func (c *Combined) Messages(ctx context.Context, key string, after int64, limit, budget int) ([]Message, bool, error) {
	source := c.sources()[c.sourceIndex(key)]
	if source == nil {
		return nil, false, ErrNotFound
	}
	return source.Messages(ctx, key, after, limit, budget)
}

func (c *Combined) isHiddenWakeDuplicate(key string) bool {
	id, ok := strings.CutPrefix(key, "antigravity:")
	if !ok {
		return false
	}
	acpKey := "antigravity-acp:" + id
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, s := range c.last[1] {
		if s.Key == acpKey {
			return true
		}
	}
	return false
}

// AroundStart routes --around index seeks by key prefix while
// rejecting Wake antigravity:<id> duplicates hidden by an ACP-native copy.
func (c *Combined) AroundStart(ctx context.Context, key string, id int64, before int) (firstID, startAfter int64, ok bool, err error) {
	if c.isHiddenWakeDuplicate(key) {
		return 0, 0, false, ErrNotFound
	}
	source := c.sources()[c.sourceIndex(key)]
	if source == nil {
		return 0, 0, false, ErrNotFound
	}
	starter, ok := source.(AroundStarter)
	if !ok {
		return 0, 0, false, nil
	}
	return starter.AroundStart(ctx, key, id, before)
}
