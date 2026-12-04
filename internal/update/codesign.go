package update

import (
	"context"
	"fmt"
	"strings"
)

// DefaultCodeSignIdentifier is the stable macOS code-signing identifier used
// to preserve Documents TCC grants across h8c updates.
const DefaultCodeSignIdentifier = "io.github.hebi8.h8c"

// CodeSignInfo is the parsed subset of `codesign -dvvv` stderr output.
type CodeSignInfo struct {
	Signed     bool
	AdHoc      bool
	Signature  string
	Identifier string
	Authority  string
}

// ParseCodeSignOutput parses the stderr output of `codesign -dvvv <binary>`.
// Only the first Authority= line (the leaf signing certificate) is recorded.
func ParseCodeSignOutput(output string) CodeSignInfo {
	var info CodeSignInfo
	for _, raw := range strings.Split(output, "\n") {
		line := strings.TrimSpace(raw)
		if val, ok := strings.CutPrefix(line, "Signature="); ok {
			val = strings.TrimSpace(val)
			info.Signature = val
			info.Signed = true
			if strings.EqualFold(val, "adhoc") {
				info.AdHoc = true
			}
		} else if val, ok := strings.CutPrefix(line, "Identifier="); ok {
			info.Identifier = strings.TrimSpace(val)
		} else if val, ok := strings.CutPrefix(line, "Authority="); ok {
			val = strings.TrimSpace(val)
			if val != "" && info.Authority == "" {
				info.Authority = val
				info.Signed = true
			}
		}
	}
	return info
}

func (u *Updater) signStagedIfNeeded(ctx context.Context, execPath, stagedPath, overrideIdentity string) (signed bool, identity string, err error) {
	if u.goos() != "darwin" {
		return false, "", nil
	}

	if overrideIdentity != "" {
		_, stderr, err := u.runCmd(ctx, "codesign", "--force", "--sign", overrideIdentity, "--identifier", DefaultCodeSignIdentifier, stagedPath)
		if err != nil {
			return false, "", formatCmdError(fmt.Sprintf("signing updated binary with %q", overrideIdentity), stderr, err)
		}
		return true, overrideIdentity, nil
	}

	stdout, stderr, err := u.runCmd(ctx, "codesign", "-dvvv", execPath)
	if err != nil {
		combined := strings.ToLower(stderr + "\n" + stdout)
		if strings.Contains(combined, "not signed") {
			return false, "", nil
		}
		return false, "", formatCmdError("inspecting macOS code signature of existing binary", stderr, err)
	}

	// codesign -dvvv writes signature details to stderr.
	details := stderr
	if strings.TrimSpace(details) == "" {
		details = stdout
	}
	info := ParseCodeSignOutput(details)
	if info.AdHoc || info.Authority == "" {
		return false, "", nil
	}

	identifier := info.Identifier
	if identifier == "" {
		identifier = DefaultCodeSignIdentifier
	}
	_, signStderr, err := u.runCmd(ctx, "codesign", "--force", "--sign", info.Authority, "--identifier", identifier, stagedPath)
	if err != nil {
		return false, "", formatCmdError(fmt.Sprintf("preserving macOS code signature %q", info.Authority), signStderr, err)
	}
	return true, info.Authority, nil
}

func formatCmdError(action, stderr string, err error) error {
	if msg := strings.TrimSpace(stderr); msg != "" {
		return fmt.Errorf("%s: %w: %s", action, err, msg)
	}
	return fmt.Errorf("%s: %w", action, err)
}
