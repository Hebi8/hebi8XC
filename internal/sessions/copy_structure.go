package sessions

// A separate table keeps the declaration additive and rollback-safe. Any old
// writer changing content invalidates it; new writers record it after content
// in the same transaction. Generation/revision also bind it to the actual copy.
const copyStructureSchema = `
CREATE TABLE IF NOT EXISTS copy_structure (
 node TEXT NOT NULL,key TEXT NOT NULL,gen INTEGER NOT NULL,rev INTEGER NOT NULL,level INTEGER,
 PRIMARY KEY(node,key)
) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS copy_structure_insert AFTER INSERT ON content BEGIN
 DELETE FROM copy_structure WHERE node=new.node AND key=new.key; END;
CREATE TRIGGER IF NOT EXISTS copy_structure_update AFTER UPDATE ON content BEGIN
 DELETE FROM copy_structure WHERE node=old.node AND key=old.key; END;
CREATE TRIGGER IF NOT EXISTS copy_structure_delete AFTER DELETE ON content BEGIN
 DELETE FROM copy_structure WHERE node=old.node AND key=old.key; END;
`

// User messages do not carry calls. Their missing transcript annotations must
// not lower the page's declaration of tool/file structure.
func structureLevel(sess Session, msgs []Message) *int {
	level := sess.Structure
	found := false
	for _, m := range msgs {
		if m.Role != "user" {
			if !found {
				level = m.Structure
				found = true
			} else {
				level = min(level, m.Structure)
			}
		}
	}
	return &level
}

// supportedStructureLevel is the highest message structure declaration level
// currently supported (0: text-only, 1: calls/kinds/thinking, 2: file records).
const supportedStructureLevel = 2

// needsStructureUpgrade reports whether a cached copy with (format, level) has
// not yet reached the highest supported structure level and may benefit from a
// probe against a fresher origin or archive peer.
func needsStructureUpgrade(format int, level *int) bool {
	return format < 1 || level == nil || *level < supportedStructureLevel
}

// noStructureUpgrade reports whether a candidate copy with (newFormat, newLevel)
// offers no richer format or structure level than an existing copy (haveFormat, haveLevel).
func noStructureUpgrade(haveFormat int, haveLevel *int, newFormat int, newLevel *int) bool {
	if newFormat > haveFormat {
		return false
	}
	if newLevel == nil {
		return true
	}
	if haveLevel == nil {
		return false
	}
	return *newLevel <= *haveLevel
}
