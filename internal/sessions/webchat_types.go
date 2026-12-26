package sessions

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// WebArtifact holds a structured artifact attached to a webchat message.
type WebArtifact struct {
	ID        string `json:"id,omitempty"`
	Kind      string `json:"kind"`
	Title     string `json:"title,omitempty"`
	Content   string `json:"content"`
	Truncated bool   `json:"truncated,omitempty"`
}

// flexTime accepts Unix milliseconds (number or numeric string) or RFC3339 strings.
type flexTime int64

func (ft *flexTime) UnmarshalJSON(b []byte) error {
	s := strings.TrimSpace(string(b))
	if s == "" || s == "null" {
		*ft = 0
		return nil
	}
	if s[0] != '"' {
		var n int64
		if err := json.Unmarshal(b, &n); err != nil {
			return fmt.Errorf("invalid timestamp %s", s)
		}
		if n < 0 {
			return fmt.Errorf("negative timestamp %d", n)
		}
		*ft = flexTime(n)
		return nil
	}
	var raw string
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		*ft = 0
		return nil
	}
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		*ft = flexTime(t.UnixMilli())
		return nil
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		*ft = flexTime(t.UnixMilli())
		return nil
	}
	if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n >= 0 {
		*ft = flexTime(n)
		return nil
	}
	return fmt.Errorf("invalid timestamp %q", raw)
}

// WebchatMessage is one message in a POST /v1/sessions/webchat payload.
type WebchatMessage struct {
	ID        int64         `json:"id,omitempty"`
	Seq       int64         `json:"seq,omitempty"`
	TurnKey   string        `json:"turn_key,omitempty"`
	Role      string        `json:"role"`
	Text      string        `json:"text"`
	Thinking  string        `json:"thinking,omitempty"`
	Calls     []Call        `json:"calls,omitempty"`
	Artifacts []WebArtifact `json:"artifacts,omitempty"`
	Sidechain bool          `json:"sidechain,omitempty"`
	Model     string        `json:"model,omitempty"`
	Kind      string        `json:"kind,omitempty"`
	Time      flexTime      `json:"time,omitempty"`
}

// WebchatRequest is the JSON body accepted by POST /v1/sessions/webchat on control.sock.
// Only authoritative full-conversation snapshots (mode "" or "snapshot") are supported.
type WebchatRequest struct {
	NodeID      string           `json:"node_id,omitempty"`
	Mode        string           `json:"mode,omitempty"`
	Key         string           `json:"key"`
	Agent       string           `json:"agent,omitempty"`
	App         string           `json:"app,omitempty"`
	Title       string           `json:"title,omitempty"`
	Model       string           `json:"model,omitempty"`
	Project     string           `json:"project,omitempty"`
	ProjectPath string           `json:"project_path,omitempty"`
	Parent      string           `json:"parent,omitempty"`
	Spawned     *bool            `json:"spawned,omitempty"`
	CreatedAt   flexTime         `json:"created_at,omitempty"`
	UpdatedAt   flexTime         `json:"updated_at,omitempty"`
	Messages    []WebchatMessage `json:"messages"`
}

// WebchatResponse is returned by POST /v1/sessions/webchat.
type WebchatResponse struct {
	OK      bool   `json:"ok"`
	NodeID  string `json:"node_id"`
	Key     string `json:"key"`
	Rev     int64  `json:"rev"`
	Count   int    `json:"count"`
	Changed bool   `json:"changed"`
}
