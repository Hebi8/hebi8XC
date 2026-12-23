package sessions

import (
	"slices"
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
	structure := 0
	var files []string
	for _, m := range msgs {
		if m.Time > 0 {
			if minT == 0 || m.Time < minT {
				minT = m.Time
			}
			if m.Time > maxT {
				maxT = m.Time
			}
		}
		if m.Thinking != "" || len(m.Calls) > 0 || len(m.Artifacts) > 0 || m.Model != "" {
			structure = max(structure, 1)
		}
		if len(m.Calls) > 0 {
			hasCalls = true
			for _, c := range m.Calls {
				toolCalls++
				if c.Error {
					toolErrors++
				} else {
					for _, f := range c.Files {
						if len(files) >= MaxSessionFiles {
							break
						}
						if f.Path != "" && (f.Op == "change" || f.Op == "delete") && !slices.Contains(files, f.Path) {
							files = append(files, f.Path)
							structure = max(structure, 2)
						}
					}
				}
			}
		}
	}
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
	sess := Session{
		Key:         req.Key,
		Agent:       orDefault(req.Agent, "webchat"),
		Title:       title,
		Project:     strings.TrimSpace(req.Project),
		ProjectPath: strings.TrimSpace(req.ProjectPath),
		Model:       strings.TrimSpace(req.Model),
		CreatedAt:   created,
		UpdatedAt:   updated,
		Messages:    int64(len(msgs)),
		Parent:      req.Parent,
		Spawned:     spawned,
		App:         orDefault(req.App, "webchat"),
		Reader:      "webchat",
		Files:       files,
		Structure:   structure,
	}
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
