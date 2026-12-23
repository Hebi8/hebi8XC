package sessions

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// maxWebchatMessageBytes keeps every individual ingested message (including
// text, thinking, calls, and artifacts) well below sessions.MaxReply and
// link.MaxPushMessage (both 8 MiB) after JSON page/push envelope overhead.
const maxWebchatMessageBytes = MaxReply / 2 // 4 MiB

var (
	errWebchatBadRequest = errors.New("invalid webchat request")
	errWebchatTooLarge   = errors.New("webchat message exceeds wire size budget")
	webAgentPattern      = regexp.MustCompile(`^webchat(:[a-z0-9][a-z0-9_-]{0,31})?$`)
	webKeyChars          = regexp.MustCompile(`^webchat:[A-Za-z0-9._:-]{1,248}$`)
)

func validWebchatKey(key string) bool {
	if !webKeyChars.MatchString(key) {
		return false
	}
	rest := strings.TrimPrefix(key, "webchat:")
	return rest != "" && rest != "." && rest != ".." && !strings.Contains(rest, "..")
}

func (r *WebchatRequest) normalize(selfID string) error {
	if r.NodeID != "" && r.NodeID != selfID {
		return errors.New("node_id does not match this node")
	}
	r.NodeID = selfID
	r.Key = strings.TrimSpace(r.Key)
	if !validWebchatKey(r.Key) {
		return errors.New("invalid webchat key")
	}
	r.Mode = strings.TrimSpace(r.Mode)
	if r.Mode == "" {
		r.Mode = "snapshot"
	}
	if r.Mode != "snapshot" {
		return fmt.Errorf("unsupported mode %q", r.Mode)
	}
	if r.Messages == nil {
		return fmt.Errorf("%w: snapshot mode requires explicit messages array", errWebchatBadRequest)
	}
	r.Agent = strings.TrimSpace(r.Agent)
	if r.Agent != "" && !webAgentPattern.MatchString(r.Agent) {
		return fmt.Errorf("invalid agent %q", r.Agent)
	}
	r.App = clampField(strings.TrimSpace(r.App))
	r.Model = clampField(r.Model)
	r.Project = clampField(r.Project)
	r.ProjectPath = clampField(r.ProjectPath)
	r.Parent = strings.TrimSpace(r.Parent)
	if r.Parent != "" && (r.Parent == r.Key || !validWebchatKey(r.Parent)) {
		return fmt.Errorf("invalid parent key %q", r.Parent)
	}
	if r.Title != "" {
		if strings.ContainsFunc(r.Title, unicode.IsControl) {
			r.Title = strings.Join(strings.Fields(r.Title), " ")
		}
		r.Title = clampField(r.Title)
	}
	if len(r.Messages) > 5000 {
		return errors.New("too many messages in webchat payload")
	}
	seenTurns := make(map[string]bool, len(r.Messages))
	seenSeqs := make(map[int64]bool, len(r.Messages))
	for i := range r.Messages {
		m := &r.Messages[i]
		if err := m.normalize(i); err != nil {
			return fmt.Errorf("messages[%d]: %w", i, err)
		}
		if seenTurns[m.TurnKey] {
			return fmt.Errorf("duplicate turn_key %q", m.TurnKey)
		}
		seenTurns[m.TurnKey] = true
		if m.Seq > 0 {
			if seenSeqs[m.Seq] {
				return fmt.Errorf("duplicate seq %d", m.Seq)
			}
			seenSeqs[m.Seq] = true
		}
	}
	return nil
}

func clampField(s string) string {
	if len(s) > maxField {
		return strings.ToValidUTF8(s[:maxField], "")
	}
	return s
}

func (m *WebchatMessage) normalize(idx int) error {
	m.Role = strings.ToLower(strings.TrimSpace(m.Role))
	switch m.Role {
	case "user", "assistant", "system":
	case "tool":
		m.Role = "system"
		if m.Kind == "" {
			m.Kind = "tool"
		}
	default:
		return fmt.Errorf("invalid role %q", m.Role)
	}
	if m.Seq < 0 {
		return fmt.Errorf("negative seq %d", m.Seq)
	}
	m.Model = clampField(m.Model)
	m.Kind = clampField(m.Kind)
	m.TurnKey = strings.TrimSpace(m.TurnKey)
	if m.TurnKey == "" {
		if m.Seq > 0 {
			m.TurnKey = fmt.Sprintf("turn-%d", m.Seq)
		} else {
			m.TurnKey = fmt.Sprintf("turn-%d", idx+1)
		}
	}
	if strings.ContainsFunc(m.TurnKey, unicode.IsControl) || len(m.TurnKey) > 256 {
		return errors.New("invalid turn_key")
	}
	if utf8.RuneCountInString(m.Text) > MaxText {
		return errors.New("message text exceeds limit")
	}
	if utf8.RuneCountInString(m.Thinking) > MaxText {
		return errors.New("message thinking exceeds limit")
	}
	if len(m.Calls) > MaxPage {
		return errors.New("too many calls in message")
	}
	if len(m.Artifacts) > 200 {
		return errors.New("too many artifacts in message")
	}
	for i := range m.Artifacts {
		if strings.TrimSpace(m.Artifacts[i].Kind) == "" {
			m.Artifacts[i].Kind = "artifact"
		}
	}
	if m.Kind == "" {
		m.Kind = "text"
	}
	return nil
}
