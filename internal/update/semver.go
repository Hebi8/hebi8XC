// Package update checks for and installs official h8c releases from GitHub.
package update

import (
	"fmt"
	"strconv"
	"strings"
)

// SemVer is a parsed vMAJOR.MINOR.PATCH[-PRERELEASE][+BUILD] version.
type SemVer struct {
	Raw        string
	Major      uint64
	Minor      uint64
	Patch      uint64
	Prerelease []string
	Build      string
}

// ParseSemVer parses a strict v-prefixed SemVer 2.0.0 version string.
func ParseSemVer(s string) (SemVer, error) {
	if !strings.HasPrefix(s, "v") {
		return SemVer{}, fmt.Errorf("invalid version %q: must start with 'v'", s)
	}
	rest := s[1:]

	var build string
	if core, b, ok := strings.Cut(rest, "+"); ok {
		if !validDotIdentifiers(b, true) {
			return SemVer{}, fmt.Errorf("invalid version %q: malformed build metadata", s)
		}
		build = b
		rest = core
	}

	var prerelease []string
	if core, pre, ok := strings.Cut(rest, "-"); ok {
		if !validDotIdentifiers(pre, false) {
			return SemVer{}, fmt.Errorf("invalid version %q: malformed prerelease", s)
		}
		prerelease = strings.Split(pre, ".")
		rest = core
	}

	parts := strings.Split(rest, ".")
	if len(parts) != 3 {
		return SemVer{}, fmt.Errorf("invalid version %q: want vMAJOR.MINOR.PATCH", s)
	}
	major, err := parseNumericCore(parts[0])
	if err != nil {
		return SemVer{}, fmt.Errorf("invalid version %q: %w", s, err)
	}
	minor, err := parseNumericCore(parts[1])
	if err != nil {
		return SemVer{}, fmt.Errorf("invalid version %q: %w", s, err)
	}
	patch, err := parseNumericCore(parts[2])
	if err != nil {
		return SemVer{}, fmt.Errorf("invalid version %q: %w", s, err)
	}

	return SemVer{
		Raw:        s,
		Major:      major,
		Minor:      minor,
		Patch:      patch,
		Prerelease: prerelease,
		Build:      build,
	}, nil
}

// NormalizeTag normalizes a user-supplied release tag (accepting "0.1.0" or
// "v0.1.0") into a strict v-prefixed SemVer tag without build metadata.
func NormalizeTag(s string) (string, SemVer, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", SemVer{}, fmt.Errorf("version cannot be empty")
	}
	if !strings.HasPrefix(s, "v") {
		s = "v" + s
	}
	sv, err := ParseSemVer(s)
	if err != nil {
		return "", SemVer{}, err
	}
	if sv.Build != "" {
		return "", SemVer{}, fmt.Errorf("invalid release tag %q: build metadata is not allowed", s)
	}
	return s, sv, nil
}

// Compare compares a and b according to SemVer 2.0.0 precedence rules.
// Build metadata does not affect precedence.
func (a SemVer) Compare(b SemVer) int {
	if c := compareUint64(a.Major, b.Major); c != 0 {
		return c
	}
	if c := compareUint64(a.Minor, b.Minor); c != 0 {
		return c
	}
	if c := compareUint64(a.Patch, b.Patch); c != 0 {
		return c
	}
	switch {
	case len(a.Prerelease) == 0 && len(b.Prerelease) == 0:
		return 0
	case len(a.Prerelease) == 0:
		return 1
	case len(b.Prerelease) == 0:
		return -1
	}
	n := min(len(a.Prerelease), len(b.Prerelease))
	for i := 0; i < n; i++ {
		if c := comparePrereleaseID(a.Prerelease[i], b.Prerelease[i]); c != 0 {
			return c
		}
	}
	return compareInt(len(a.Prerelease), len(b.Prerelease))
}

func parseNumericCore(s string) (uint64, error) {
	if s == "" {
		return 0, fmt.Errorf("empty numeric component")
	}
	if len(s) > 1 && s[0] == '0' {
		return 0, fmt.Errorf("leading zero in %q", s)
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, fmt.Errorf("non-digit in %q", s)
		}
	}
	return strconv.ParseUint(s, 10, 64)
}

func validDotIdentifiers(s string, allowLeadingZeroNumeric bool) bool {
	if s == "" {
		return false
	}
	for _, id := range strings.Split(s, ".") {
		if id == "" {
			return false
		}
		allDigits := true
		for i := 0; i < len(id); i++ {
			c := id[i]
			isDigit := c >= '0' && c <= '9'
			isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
			if !isDigit && !isAlpha && c != '-' {
				return false
			}
			if !isDigit {
				allDigits = false
			}
		}
		if allDigits && !allowLeadingZeroNumeric && len(id) > 1 && id[0] == '0' {
			return false
		}
	}
	return true
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func comparePrereleaseID(a, b string) int {
	aNum, bNum := isAllDigits(a), isAllDigits(b)
	switch {
	case aNum && bNum:
		// Strict prerelease numeric identifiers have no leading zeros, so
		// comparing length then lexicographic order compares arbitrarily
		// large integers without overflow.
		if c := compareInt(len(a), len(b)); c != 0 {
			return c
		}
		return strings.Compare(a, b)
	case aNum:
		return -1
	case bNum:
		return 1
	default:
		return strings.Compare(a, b)
	}
}

func compareUint64(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func compareInt(a, b int) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

// BuildState classifies the currently running h8c binary from buildinfo.
type BuildState struct {
	Version   string
	Commit    string
	Display   string
	IsDevel   bool
	IsDirty   bool
	SemVer    SemVer
	HasSemVer bool
}

// ClassifyBuild inspects version (buildinfo.Version()) and commit
// (buildinfo.Commit()) for self-update eligibility.
func ClassifyBuild(version, commit string) BuildState {
	v := strings.TrimSpace(version)
	c := strings.TrimSpace(commit)
	if v == "" || v == "(devel)" {
		v = "devel"
	}
	isDirty := strings.HasSuffix(v, "+dirty") ||
		strings.Contains(c, "-modified") ||
		strings.Contains(v, "-modified")
	isDevel := v == "devel" || strings.HasPrefix(v, "devel-")

	display := v
	if v == "devel" && c != "" {
		display = "devel-" + c
	}

	st := BuildState{
		Version: v,
		Commit:  c,
		Display: display,
		IsDevel: isDevel,
		IsDirty: isDirty,
	}
	if !isDevel {
		if sv, err := ParseSemVer(v); err == nil {
			st.SemVer = sv
			st.HasSemVer = true
		}
	}
	return st
}
