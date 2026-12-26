package sessions

import (
	"strings"
)

func clampRunes(s string, max int) string {
	r := []rune(s)
	if len(r) > max {
		return string(r[:max])
	}
	return s
}

func fallbackWebTitle(key string, msgs []Message) string {
	for _, m := range msgs {
		if m.Role != "user" {
			continue
		}
		line, _, _ := strings.Cut(strings.TrimSpace(m.Text), "\n")
		if line = strings.TrimSpace(line); line != "" {
			return clampRunes(line, 80)
		}
	}
	suffix := strings.TrimPrefix(key, "webchat:")
	if len(suffix) > 8 {
		suffix = suffix[len(suffix)-8:]
	}
	return "Web chat " + suffix
}

func summarizeWebSession(req WebchatRequest, msgs []Message, prevCreated, nowMs int64) Session {
	var minT, maxT int64
	var toolCalls, toolErrors int64
	hasCalls := false
	orDefault := func(v, def string) string {
		if v != "" {
			return v
		}
		return def
	}
	title := strings.TrimSpace(req.Title)
	if title == "" {
		title = fallbackWebTitle(req.Key, msgs)
	}
	spawned := req.Spawned != nil && *req.Spawned
	sess := Session{
		Key:         req.Key,
		Agent:       orDefault(req.Agent, "webchat"),
		Title:       title,
		Project:     strings.TrimSpace(req.Project),
		ProjectPath: strings.TrimSpace(req.ProjectPath),
		Model:       strings.TrimSpace(req.Model),
		Messages:    int64(len(msgs)),
		Parent:      req.Parent,
		Spawned:     spawned,
		App:         orDefault(req.App, "webchat"),
		Reader:      "webchat",
		Structure:   2,
	}
	for _, m := range msgs {
		if m.Time > 0 {
			if minT == 0 || m.Time < minT {
				minT = m.Time
			}
			if m.Time > maxT {
				maxT = m.Time
			}
		}
		if len(m.Calls) > 0 {
			hasCalls = true
			for _, c := range m.Calls {
				toolCalls++
				if c.Error {
					toolErrors++
				}
				sess.AddFiles(c.Files, !c.Error)
			}
		}
	}
	created := int64(req.CreatedAt)
	if created == 0 {
		created = prevCreated
		if minT > 0 && (created == 0 || minT < created) {
			created = minT
		}
	}
	if created == 0 {
		created = nowMs
	}
	updated := int64(req.UpdatedAt)
	if updated == 0 {
		updated = maxT
	}
	if updated == 0 {
		updated = created
	}
	sess.CreatedAt = created
	sess.UpdatedAt = updated
	if hasCalls {
		sess.ToolCalls, sess.ToolErrors = &toolCalls, &toolErrors
	}
	return sess
}

func sidechainTag(on bool, parent string) string {
	if !on {
		return ""
	}
	if parent != "" {
		return "subagent"
	}
	return "sidechain"
}
