// Package skill embeds the canonical h8c agent SKILL.md document.
package skill

import _ "embed"

// H8C is the embedded canonical docs/skill/h8c/SKILL.md content.
//
//go:embed h8c/SKILL.md
var H8C []byte
