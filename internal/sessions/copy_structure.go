package sessions

import "errors"

const (
	// copyFidelityWire indicates a copy fetched under standard Protocol 1 wire
	// limits (4 KiB per call input/output, 512 KiB calls budget).
	copyFidelityWire = 0
	// copyFidelityArchive indicates an archive-grade copy (64 KiB per call
	// input/output, 2 MiB calls budget) from outbound push, archive relay, or
	// /v1/sessions/messages?archive=1.
	copyFidelityArchive = 1
)

// errFidelityDowngrade is returned when a lower-fidelity copy attempts to
// overwrite a complete higher-fidelity copy of the same (epoch, rev).
var errFidelityDowngrade = errors.New("copy fidelity downgrade refused")

// errIncompleteDowngrade is returned when a less complete or shorter copy
// attempts to overwrite a more complete copy of the same (epoch, rev).
var errIncompleteDowngrade = errors.New("incomplete copy cannot replace a more complete copy of the same revision")

// errDegradedCopyRejected is returned when an incoming copy with degraded
// structure conflicts with an already-archived structured generation.
var errDegradedCopyRejected = errors.New("degraded copy replacement rejected")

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

// levelRank maps an optional structure declaration to an orderable integer
// (-1 for unknown/absent, 0 text-only, 1 calls/thinking, 2 file records).
func levelRank(level *int) int {
	if level == nil {
		return -1
	}
	return *level
}

// maxLevelPtr returns the higher of two optional structure declarations.
func maxLevelPtr(a, b *int) *int {
	if levelRank(a) >= levelRank(b) {
		return cloneIntPtr(a)
	}
	return cloneIntPtr(b)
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

// needsCopyUpgrade reports whether a cached copy still has room to upgrade
// either its structure level or (on archive nodes) its call fidelity.
func needsCopyUpgrade(format int, level *int, fidelity int, wantArchiveFidelity bool) bool {
	return needsStructureUpgrade(format, level) || (wantArchiveFidelity && fidelity < copyFidelityArchive)
}

// noCopyUpgrade reports whether a candidate offers neither richer structure nor
// higher fidelity than the existing copy (when archive fidelity is desired).
func noCopyUpgrade(haveFormat int, haveLevel *int, haveFidelity int, newFormat int, newLevel *int, newFidelity int, wantArchiveFidelity bool) bool {
	if wantArchiveFidelity && haveFidelity < copyFidelityArchive && newFidelity >= copyFidelityArchive {
		return false
	}
	return noStructureUpgrade(haveFormat, haveLevel, newFormat, newLevel)
}
