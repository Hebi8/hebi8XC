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

// ParseDesignatedRequirement extracts the designated code requirement from
// `codesign -d -r- <binary>` output. On macOS, `codesign -d -r-` writes
// `Executable=<path>` to stderr and `designated => <requirement>` (or
// `# designated => <requirement>` when implicit) to stdout; explicit lines
// take precedence over implicit `# designated =>` lines.
func ParseDesignatedRequirement(stdout, stderr string) string {
	var implicit string
	for _, output := range []string{stdout, stderr} {
		for _, raw := range strings.Split(output, "\n") {
			line := strings.TrimSpace(raw)
			if rest, ok := strings.CutPrefix(line, "designated =>"); ok {
				if len(rest) > 0 && (rest[0] == ' ' || rest[0] == '\t') {
					if req := strings.TrimSpace(rest); req != "" {
						return req
					}
				}
				continue
			}
			if implicit == "" {
				if hashRest, ok := strings.CutPrefix(line, "#"); ok {
					if rest, ok := strings.CutPrefix(strings.TrimSpace(hashRest), "designated =>"); ok {
						if len(rest) > 0 && (rest[0] == ' ' || rest[0] == '\t') {
							implicit = strings.TrimSpace(rest)
						}
					}
				}
			}
		}
	}
	return implicit
}

func (u *Updater) inspectCodeSign(ctx context.Context, execPath string) (CodeSignInfo, error) {
	stdout, stderr, err := u.runCmd(ctx, "codesign", "-dvvv", execPath)
	if err != nil {
		combined := strings.ToLower(stderr + "\n" + stdout)
		if strings.Contains(combined, "not signed") {
			return CodeSignInfo{}, nil
		}
		return CodeSignInfo{}, formatCmdError("inspecting macOS code signature of existing binary", stderr, err)
	}

	// codesign -dvvv writes signature details to stderr.
	details := stderr
	if strings.TrimSpace(details) == "" {
		details = stdout
	}
	return ParseCodeSignOutput(details), nil
}

func (u *Updater) designatedRequirement(ctx context.Context, execPath string) (string, error) {
	stdout, stderr, err := u.runCmd(ctx, "codesign", "-d", "-r-", execPath)
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		// If the designated requirement cannot be read, fall back to local
		// keychain signing rather than skipping verification.
		return "", nil
	}
	return ParseDesignatedRequirement(stdout, stderr), nil
}

func (u *Updater) signStagedIfNeeded(ctx context.Context, execPath, stagedPath, overrideIdentity string) (signed bool, identity string, err error) {
	if u.goos() != "darwin" {
		return false, "", nil
	}

	info, err := u.inspectCodeSign(ctx, execPath)
	if err != nil {
		return false, "", err
	}

	// Only preserve an existing identifier when it came from a non-adhoc
	// certificate signature; ad-hoc Go builds record the binary basename or
	// build ID instead of a stable TCC identifier.
	identifier := DefaultCodeSignIdentifier
	if !info.AdHoc && info.Authority != "" && info.Identifier != "" {
		identifier = info.Identifier
	}

	var signIdentity, existingReq string
	if overrideIdentity != "" {
		signIdentity = overrideIdentity
	} else {
		if info.AdHoc || info.Authority == "" {
			return false, "", nil
		}
		// If the staged binary (for example, a pre-signed official CI archive)
		// already satisfies the installed binary's designated code requirement,
		// macOS TCC grants carry over with no local signing key required.
		req, err := u.designatedRequirement(ctx, execPath)
		if err != nil {
			return false, "", err
		}
		existingReq = req
		if req != "" {
			_, _, verifyErr := u.runCmd(ctx, "codesign", "--verify", "-R="+req, stagedPath)
			if verifyErr == nil {
				return true, info.Authority, nil
			}
			if ctx.Err() != nil {
				return false, "", ctx.Err()
			}
		}
		signIdentity = info.Authority
	}

	_, signStderr, err := u.runCmd(ctx, "codesign", "--force", "--sign", signIdentity, "--identifier", identifier, stagedPath)
	if err != nil {
		return false, "", formatCmdError(fmt.Sprintf("signing updated binary with %q", signIdentity), signStderr, err)
	}
	if existingReq != "" {
		if _, verifyStderr, verifyErr := u.runCmd(ctx, "codesign", "--verify", "-R="+existingReq, stagedPath); verifyErr != nil {
			return false, "", formatCmdError("verifying re-signed binary against existing designated requirement", verifyStderr, verifyErr)
		}
	}
	return true, signIdentity, nil
}

func formatCmdError(action, stderr string, err error) error {
	if msg := strings.TrimSpace(stderr); msg != "" {
		return fmt.Errorf("%s: %w: %s", action, err, msg)
	}
	return fmt.Errorf("%s: %w", action, err)
}
