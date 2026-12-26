package update

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestParseCodeSignOutput(t *testing.T) {
	adhoc := `Executable=/Users/alice/.local/bin/h8c
Identifier=h8c
Format=Mach-O thin (arm64)
Signature=adhoc
TeamIdentifier=not set
`
	gotAdHoc := ParseCodeSignOutput(adhoc)
	if !gotAdHoc.AdHoc || gotAdHoc.Authority != "" || gotAdHoc.Identifier != "h8c" || gotAdHoc.TeamIdentifier != "" {
		t.Errorf("ParseCodeSignOutput(adhoc) = %+v", gotAdHoc)
	}

	chain := `Executable=/Users/alice/.local/bin/h8c
Identifier=io.github.hebi8.h8c
Format=Mach-O thin (arm64)
Signature size=1688
Authority=alice local signing
Authority=Alice Intermediate CA
Authority=Alice Root CA
TeamIdentifier=Not Set
`
	gotChain := ParseCodeSignOutput(chain)
	if gotChain.AdHoc || !gotChain.Signed || gotChain.Authority != "alice local signing" || gotChain.Identifier != "io.github.hebi8.h8c" || gotChain.TeamIdentifier != "" {
		t.Errorf("ParseCodeSignOutput(chain) = %+v", gotChain)
	}

	devID := `Executable=/Users/alice/.local/bin/h8c
Identifier=io.github.hebi8.h8c
Format=Mach-O thin (arm64)
Signature size=9056
Authority=Developer ID Application: Example Org (TEAM123456)
Authority=Developer ID Certification Authority
Authority=Apple Root CA
TeamIdentifier=TEAM123456
`
	gotDevID := ParseCodeSignOutput(devID)
	if gotDevID.AdHoc || !gotDevID.Signed || gotDevID.Authority != "Developer ID Application: Example Org (TEAM123456)" ||
		gotDevID.Identifier != "io.github.hebi8.h8c" || gotDevID.TeamIdentifier != "TEAM123456" {
		t.Errorf("ParseCodeSignOutput(devID) = %+v", gotDevID)
	}

	emptyTeam := ParseCodeSignOutput("Identifier=io.github.hebi8.h8c\nAuthority=alice local signing\nTeamIdentifier=\n")
	if emptyTeam.TeamIdentifier != "" {
		t.Errorf("ParseCodeSignOutput(emptyTeam).TeamIdentifier = %q, want empty", emptyTeam.TeamIdentifier)
	}
}

func TestParseDesignatedRequirement(t *testing.T) {
	selfSignedReq := `identifier "io.github.hebi8.h8c" and certificate leaf = H"0123456789abcdef0123456789abcdef01234567"`
	devIDReq := `anchor apple generic and identifier "io.github.hebi8.h8c" and (certificate leaf[field.1.2.840.113635.100.6.1.9] /* exists */ or certificate 1[field.1.2.840.113635.100.6.2.6] /* exists */ and certificate leaf[field.1.2.840.113635.100.6.1.13] /* exists */ and certificate leaf[subject.OU] = "ABCDE12345")`

	cases := []struct {
		name   string
		stdout string
		stderr string
		want   string
	}{
		{
			name:   "self-signed requirement on stdout with Executable on stderr",
			stdout: "designated => " + selfSignedReq + "\n",
			stderr: "Executable=/Users/alice/.local/bin/h8c\n",
			want:   selfSignedReq,
		},
		{
			name:   "Apple Developer ID requirement",
			stdout: "designated => " + devIDReq + "\n",
			stderr: "Executable=/Users/alice/.local/bin/h8c\n",
			want:   devIDReq,
		},
		{
			name: "multiline output ignores comments and other requirement types",
			stdout: strings.Join([]string{
				`# designated => identifier "ignored"`,
				`host => identifier "com.apple.launchd"`,
				`guest => identifier "io.github.hebi8.guest"`,
				"designated => \t" + selfSignedReq + "  \r",
				`library => identifier "io.github.hebi8.lib"`,
			}, "\n"),
			stderr: "Executable=/Users/alice/.local/bin/h8c\n",
			want:   selfSignedReq,
		},
		{
			name:   "implicit # designated => fallback when explicit absent",
			stdout: "# designated => " + selfSignedReq + "\n",
			stderr: "Executable=/Users/alice/.local/bin/h8c\n",
			want:   selfSignedReq,
		},
		{
			name:   "requirement written to stderr fallback",
			stderr: "Executable=/Users/alice/.local/bin/h8c\ndesignated => " + selfSignedReq + "\n",
			want:   selfSignedReq,
		},
		{
			name:   "unsigned binary output",
			stderr: "/Users/alice/.local/bin/h8c: code object is not signed at all\n",
		},
		{
			name:   "empty designated line",
			stdout: "designated =>   \n",
			stderr: "Executable=/Users/alice/.local/bin/h8c\n",
		},
		{
			name: "empty streams",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ParseDesignatedRequirement(tc.stdout, tc.stderr); got != tc.want {
				t.Errorf("ParseDesignatedRequirement() = %q, want %q", got, tc.want)
			}
		})
	}
}

type codesignMock struct {
	dvvvStderr   string
	dvvvErr      error
	reqStdout    string
	reqErr       error
	verifyBefore error
	verifyStderr string
	verifyAfter  error
	strictErr    error
	signStderr   string
	signErr      error
	checkStaged  string // if set, verifies execPath still equals this and staged file exists during verify/sign
}

func (m codesignMock) bind(t *testing.T, execPath string, cmds *[]recordedCmd, sawOld *bool) func(context.Context, string, ...string) (string, string, error) {
	t.Helper()
	var signed bool
	checkStaged := func(staged string) {
		if m.checkStaged == "" {
			return
		}
		if cur, _ := os.ReadFile(execPath); string(cur) == m.checkStaged {
			*sawOld = true
		}
		if staged == execPath {
			t.Errorf("codesign ran on execPath instead of staged temp file")
		}
		if _, err := os.Stat(staged); err != nil {
			t.Errorf("staged file missing during codesign: %v", err)
		}
	}
	return func(_ context.Context, name string, args ...string) (string, string, error) {
		*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
		if name != "codesign" || len(args) == 0 {
			return "", "", fmt.Errorf("unexpected command: %s %v", name, args)
		}
		switch args[0] {
		case "-dvvv":
			if len(args) >= 2 {
				return "", m.dvvvStderr, m.dvvvErr
			}
		case "-d":
			if len(args) == 3 && args[1] == "-r-" {
				return m.reqStdout, "Executable=" + execPath + "\n", m.reqErr
			}
		case "--verify":
			if len(args) == 3 {
				if args[1] == "--strict" {
					if m.strictErr == nil {
						checkStaged(args[2])
					}
					return "", m.verifyStderr, m.strictErr
				}
				if !signed {
					if m.verifyBefore == nil {
						checkStaged(args[2])
					}
					return "", m.verifyStderr, m.verifyBefore
				}
				return "", m.verifyStderr, m.verifyAfter
			}
		case "--force":
			if len(args) >= 6 {
				checkStaged(args[len(args)-1])
				if m.signErr != nil {
					return "", m.signStderr, m.signErr
				}
				signed = true
				return "", "", nil
			}
		}
		return "", "", fmt.Errorf("unexpected codesign command: %v", args)
	}
}

func TestDarwinCodeSignPreservationOverrideAndAbort(t *testing.T) {
	srv := newFakeReleaseServer(t)
	newBin := []byte("macho-new-v0.2.0")
	srv.addRelease("v0.2.0", "darwin", "arm64", makeTarGz(t, []tarEntry{{name: "h8c", body: newBin}}), nil, false, false)

	const testReq = `identifier "io.github.hebi8.h8c" and certificate leaf = H"0123456789abcdef0123456789abcdef01234567"`
	const reqLine = "designated => " + testReq + "\n"
	const stdCert = "Identifier=io.github.hebi8.h8c\nSignature size=1688\nAuthority=alice local signing\n"
	errVerify := errors.New("exit status 3")

	cases := []struct {
		name          string
		oldBody       string
		opts          Options
		mock          codesignMock
		wantErr       string
		wantSigned    bool
		wantID        string
		wantCmds      int
		wantSignIdx   int
		wantSign      []string
		wantStrictIdx int
		noForce       bool
		wantVerify    string
		wantOld       bool
	}{
		{
			name:       "pre-signed CI archive satisfies designated requirement without local signing",
			mock:       codesignMock{dvvvStderr: stdCert, reqStdout: reqLine, checkStaged: "macho-old-v0.1.0"},
			wantSigned: true, wantID: "alice local signing", wantCmds: 3, noForce: true, wantVerify: "-R=" + testReq, wantOld: true,
		},
		{
			name: "mismatched archive falls back to local keychain signing before swap",
			mock: codesignMock{
				dvvvStderr: stdCert + "Authority=Alice Root\n", reqStdout: reqLine,
				verifyBefore: errVerify, verifyStderr: "test-requirement: code failed to satisfy specified code requirement(s)\n",
				checkStaged: "macho-old-v0.1.0",
			},
			wantSigned: true, wantID: "alice local signing", wantCmds: 6,
			wantSignIdx: 4, wantSign: []string{"--force", "--sign", "alice local signing", "--identifier", "io.github.hebi8.h8c"}, wantOld: true,
		},
		{
			name: "fallback signing with mismatched same-named cert aborts before swap", oldBody: "macho-original-tcc-granted",
			mock: codesignMock{
				dvvvStderr: stdCert, reqStdout: reqLine,
				verifyBefore: errVerify, verifyAfter: errVerify,
				verifyStderr: "test-requirement: code failed to satisfy specified code requirement(s)\n",
			},
			wantErr: "verifying re-signed binary",
		},
		{
			name: "mismatched archive aborts before swap when local keychain lacks signing key", oldBody: "macho-original-tcc-granted",
			mock: codesignMock{
				dvvvStderr: stdCert, reqStdout: reqLine,
				verifyBefore: errors.New("exit status 1"), verifyStderr: "code object is not signed at all\n",
				signErr: errors.New("exit status 1"), signStderr: "alice local signing: no identity found\n",
			},
			wantErr: "no identity found", wantCmds: 5,
		},
		{
			name:       "defaults missing Identifier to io.github.hebi8.h8c when requirement absent",
			mock:       codesignMock{dvvvStderr: "Authority=alice local signing\n"},
			wantSigned: true, wantID: "alice local signing", wantCmds: 5,
			wantSignIdx: 3, wantSign: []string{"--force", "--sign", "alice local signing", "--identifier", DefaultCodeSignIdentifier},
			wantStrictIdx: 4,
		},
		{
			name:     "ad-hoc signature skips re-signing when staged is also ad-hoc",
			mock:     codesignMock{dvvvStderr: "Identifier=h8c\nSignature=adhoc\n"},
			wantCmds: 2, noForce: true,
		},
		{
			name:       "--codesign override forces local signing and preserves custom certificate Identifier",
			opts:       Options{CodeSignIdentity: "alice custom cert"},
			mock:       codesignMock{dvvvStderr: "Identifier=com.alice.custom.h8c\nSignature size=1688\nAuthority=alice old cert\n", checkStaged: "macho-old-v0.1.0"},
			wantSigned: true, wantID: "alice custom cert", wantCmds: 3, wantOld: true,
			wantSignIdx: 1, wantSign: []string{"--force", "--sign", "alice custom cert", "--identifier", "com.alice.custom.h8c"},
			wantStrictIdx: 2,
		},
		{
			name:       "--codesign override uses default identifier on ad-hoc binary",
			opts:       Options{CodeSignIdentity: "alice local signing"},
			mock:       codesignMock{dvvvStderr: "Identifier=h8c\nSignature=adhoc\n"},
			wantSigned: true, wantID: "alice local signing", wantCmds: 3,
			wantSignIdx: 1, wantSign: []string{"--force", "--sign", "alice local signing", "--identifier", DefaultCodeSignIdentifier},
			wantStrictIdx: 2,
		},
		{
			name:       "--codesign override uses default identifier on unsigned binary",
			opts:       Options{CodeSignIdentity: "alice local signing"},
			mock:       codesignMock{dvvvStderr: "code object is not signed at all\n", dvvvErr: errors.New("exit status 1")},
			wantSigned: true, wantID: "alice local signing", wantCmds: 3,
			wantSignIdx: 1, wantSign: []string{"--force", "--sign", "alice local signing", "--identifier", DefaultCodeSignIdentifier},
			wantStrictIdx: 2,
		},
		{
			name: "strict post-sign verification failure aborts swap on explicit --codesign override", oldBody: "macho-original-intact",
			opts: Options{CodeSignIdentity: "alice custom cert"},
			mock: codesignMock{
				dvvvStderr: stdCert, strictErr: errors.New("exit status 1"),
				verifyStderr: "invalid signature (code or signature have been modified)\n",
			},
			wantErr: "verifying re-signed binary",
		},
		{
			name: "strict post-sign verification failure aborts swap on fallback re-sign without DR", oldBody: "macho-original-intact",
			mock: codesignMock{
				dvvvStderr: stdCert, strictErr: errors.New("exit status 1"),
				verifyStderr: "invalid signature (code or signature have been modified)\n",
			},
			wantErr: "verifying re-signed binary",
		},
		{
			name: "codesign failure aborts swap and leaves original binary intact", oldBody: "macho-original-tcc-granted",
			mock: codesignMock{
				dvvvStderr: stdCert, reqErr: errors.New("exit status 1"),
				signErr: errors.New("exit status 1"), signStderr: "errSecInternalComponent: keychain locked",
			},
			wantErr: "keychain locked",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			oldBody := tc.oldBody
			if oldBody == "" {
				oldBody = "macho-old-v0.1.0"
			}
			u, cmds, dir, execPath := setupBinaryUpdater(t, srv, "darwin", "arm64", "v0.1.0", oldBody)
			var sawOld bool
			u.RunCmd = tc.mock.bind(t, execPath, cmds, &sawOld)
			opts := tc.opts
			opts.NoRestart = true

			res, err := u.Run(context.Background(), opts)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want substring %q (cmds=%v)", err, tc.wantErr, *cmds)
				}
				if res.Updated {
					t.Fatalf("expected Updated=false on error, got %+v", res)
				}
				if tc.wantCmds > 0 && len(*cmds) != tc.wantCmds {
					t.Fatalf("cmds len = %d, want %d: %v", len(*cmds), tc.wantCmds, *cmds)
				}
				if got, _ := os.ReadFile(execPath); string(got) != oldBody {
					t.Errorf("original binary clobbered: %q", string(got))
				}
				if entries, _ := os.ReadDir(dir); len(entries) != 1 || entries[0].Name() != "h8c" {
					t.Errorf("staged temp file not cleaned up: %v", entries)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !res.Updated || res.CodeSigned != tc.wantSigned || res.CodeSignIdentity != tc.wantID {
				t.Fatalf("unexpected result: %+v", res)
			}
			if tc.wantOld && !sawOld {
				t.Error("expected execPath to remain untouched until after staged codesign/verify succeeded")
			}
			if tc.wantCmds > 0 && len(*cmds) != tc.wantCmds {
				t.Fatalf("cmds len = %d, want %d: %v", len(*cmds), tc.wantCmds, *cmds)
			}
			if tc.wantVerify != "" {
				if !reflect.DeepEqual((*cmds)[1], recordedCmd{name: "codesign", args: []string{"-d", "-r-", execPath}}) {
					t.Errorf("second cmd = %v", (*cmds)[1])
				}
				if (*cmds)[2].name != "codesign" || len((*cmds)[2].args) != 3 || (*cmds)[2].args[0] != "--verify" || (*cmds)[2].args[1] != tc.wantVerify {
					t.Errorf("verify cmd = %v, want --verify %s <staged>", (*cmds)[2], tc.wantVerify)
				}
			}
			if tc.wantStrictIdx > 0 {
				if tc.wantStrictIdx >= len(*cmds) || !reflect.DeepEqual((*cmds)[tc.wantStrictIdx].args[:2], []string{"--verify", "--strict"}) {
					t.Errorf("cmds[%d] = %v, want [--verify --strict <staged>]", tc.wantStrictIdx, *cmds)
				}
			}
			if tc.noForce {
				for _, c := range *cmds {
					if len(c.args) > 0 && c.args[0] == "--force" {
						t.Errorf("unexpected local codesign --force call: %v", c)
					}
				}
			}
			if tc.wantSign != nil {
				if tc.wantSignIdx >= len(*cmds) {
					t.Fatalf("cmds len = %d, want index %d for --force: %v", len(*cmds), tc.wantSignIdx, *cmds)
				}
				got := (*cmds)[tc.wantSignIdx]
				if got.name != "codesign" || len(got.args) < len(tc.wantSign) || !reflect.DeepEqual(got.args[:len(tc.wantSign)], tc.wantSign) {
					t.Errorf("cmds[%d] = %v, want codesign %v", tc.wantSignIdx, got, tc.wantSign)
				}
			}
			if got, _ := os.ReadFile(execPath); !bytes.Equal(got, newBin) {
				t.Errorf("execPath content = %q, want %q", got, newBin)
			}
		})
	}

	t.Run("--codesign rejected on non-darwin", func(t *testing.T) {
		u, _, _, _ := setupBinaryUpdater(t, srv, "linux", "amd64", "v0.1.0", "old")
		if _, err := u.Run(context.Background(), Options{CodeSignIdentity: "alice"}); err == nil || !strings.Contains(err.Error(), "only supported on macOS") {
			t.Fatalf("err = %v, want macOS-only error", err)
		}
	})
}

func TestDarwinCodeSignDeveloperIDMatrix(t *testing.T) {
	srv := newFakeReleaseServer(t)
	newBin := []byte("macho-new-v0.2.0")
	srv.addRelease("v0.2.0", "darwin", "arm64", makeTarGz(t, []tarEntry{{name: "h8c", body: newBin}}), nil, false, false)

	const (
		adhocSig   = "Identifier=h8c\nSignature=adhoc\nTeamIdentifier=not set\n"
		selfSigned = "Identifier=io.github.hebi8.h8c\nSignature size=1688\nAuthority=hebi8xc local signing\nTeamIdentifier=not set\n"
		selfCustom = "Identifier=com.alice.custom.h8c\nSignature size=1688\nAuthority=hebi8xc local signing\nTeamIdentifier=not set\n"
		devIDTeamA = "Identifier=io.github.hebi8.h8c\nSignature size=9056\nAuthority=Developer ID Application: Example Org (TEAM123456)\nAuthority=Developer ID Certification Authority\nTeamIdentifier=TEAM123456\n"
		devIDTeamB = "Identifier=io.github.hebi8.h8c\nSignature size=9056\nAuthority=Developer ID Application: Other Org (OTHER99999)\nAuthority=Developer ID Certification Authority\nTeamIdentifier=OTHER99999\n"
		devIDBadID = "Identifier=com.other.tool\nSignature size=9056\nAuthority=Developer ID Application: Example Org (TEAM123456)\nTeamIdentifier=TEAM123456\n"
		devIDReqA  = `anchor apple generic and identifier "io.github.hebi8.h8c" and certificate leaf[subject.OU] = "TEAM123456"`
		selfReq    = `identifier "io.github.hebi8.h8c" and certificate leaf = H"0123456789abcdef0123456789abcdef01234567"`
		devIDAuthA = "Developer ID Application: Example Org (TEAM123456)"
	)

	cases := []struct {
		name            string
		installedSig    string
		installedReq    string
		stagedSig       string
		strictVerifyErr error
		reqVerifyPasses bool
		signErr         error
		wantErr         string
		wantUpdated     bool
		wantCodeSigned  bool
		wantIdentity    string
		wantSignCalled  bool
		wantStrictCheck bool
	}{
		{name: "ad-hoc installed + valid Developer ID staged preserves signature", installedSig: adhocSig, stagedSig: devIDTeamA, wantUpdated: true, wantCodeSigned: true, wantIdentity: devIDAuthA, wantStrictCheck: true},
		{name: "unsigned installed + valid Developer ID staged preserves signature", stagedSig: devIDTeamA, wantUpdated: true, wantCodeSigned: true, wantIdentity: devIDAuthA, wantStrictCheck: true},
		{name: "ad-hoc installed + corrupt Developer ID staged aborts without replacing", installedSig: adhocSig, stagedSig: devIDTeamA, strictVerifyErr: errors.New("invalid signature"), wantErr: "verifying pre-signed release binary", wantStrictCheck: true},
		{name: "ad-hoc installed + Developer ID staged with unexpected identifier aborts", installedSig: adhocSig, stagedSig: devIDBadID, wantErr: "unexpected identifier", wantStrictCheck: true},
		{name: "legacy self-signed installed + valid Developer ID staged migrates without re-signing", installedSig: selfSigned, installedReq: selfReq, stagedSig: devIDTeamA, wantUpdated: true, wantCodeSigned: true, wantIdentity: devIDAuthA, wantStrictCheck: true},
		{name: "legacy self-signed with custom identifier + valid Developer ID staged migrates without re-signing", installedSig: selfCustom, installedReq: selfReq, stagedSig: devIDTeamA, wantUpdated: true, wantCodeSigned: true, wantIdentity: devIDAuthA, wantStrictCheck: true},
		{name: "legacy self-signed installed + corrupt Developer ID staged aborts without re-signing", installedSig: selfSigned, installedReq: selfReq, stagedSig: devIDTeamA, strictVerifyErr: errors.New("modified code directory"), wantErr: "verifying pre-signed release binary", wantStrictCheck: true},
		{name: "Developer ID installed + same TeamIdentifier staged satisfies existing requirement", installedSig: devIDTeamA, installedReq: devIDReqA, stagedSig: devIDTeamA, reqVerifyPasses: true, wantUpdated: true, wantCodeSigned: true, wantIdentity: devIDAuthA},
		{name: "Developer ID installed + mismatched different TeamIdentifier staged does not bypass existingReq", installedSig: devIDTeamA, installedReq: devIDReqA, stagedSig: devIDTeamB, signErr: errors.New("no identity found"), wantErr: "no identity found", wantSignCalled: true},
		{name: "Developer ID installed + mismatched different TeamIdentifier staged fails post-sign verification", installedSig: devIDTeamA, installedReq: devIDReqA, stagedSig: devIDTeamB, wantErr: "verifying re-signed binary against existing designated requirement", wantSignCalled: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			u, cmds, dir, execPath := setupBinaryUpdater(t, srv, "darwin", "arm64", "v0.1.0", "macho-original")
			resolvedExec := execPath
			if r, err := filepath.EvalSymlinks(execPath); err == nil {
				resolvedExec = r
			}
			var sawSign, sawStrict bool
			u.RunCmd = func(_ context.Context, name string, args ...string) (string, string, error) {
				*cmds = append(*cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
				if name != "codesign" || len(args) == 0 {
					return "", "", fmt.Errorf("unexpected command: %s %v", name, args)
				}
				switch args[0] {
				case "-dvvv":
					target := args[len(args)-1]
					sig := tc.stagedSig
					if target == execPath || target == resolvedExec {
						sig = tc.installedSig
					}
					if sig == "" {
						return "", target + ": code object is not signed at all\n", errors.New("exit status 1")
					}
					return "", sig, nil
				case "-d":
					return "designated => " + tc.installedReq + "\n", "Executable=" + resolvedExec + "\n", nil
				case "--verify":
					target := args[len(args)-1]
					if target == execPath || target == resolvedExec {
						t.Errorf("codesign --verify ran on execPath instead of staged binary")
					}
					if cur, _ := os.ReadFile(execPath); string(cur) != "macho-original" {
						t.Errorf("execPath was modified before codesign --verify completed")
					}
					if len(args) == 3 && args[1] == "--strict" {
						sawStrict = true
						if tc.strictVerifyErr != nil {
							return "", tc.strictVerifyErr.Error(), tc.strictVerifyErr
						}
						return "", "", nil
					}
					if len(args) == 3 && strings.HasPrefix(args[1], "-R=") {
						if tc.reqVerifyPasses {
							return "", "", nil
						}
						return "", "test-requirement: code failed to satisfy specified code requirement(s)\n", errors.New("exit status 3")
					}
					return "", "", fmt.Errorf("unexpected verify args: %v", args)
				case "--force":
					sawSign = true
					if tc.signErr != nil {
						return "", tc.signErr.Error(), tc.signErr
					}
					return "", "", nil
				default:
					return "", "", fmt.Errorf("unexpected codesign args: %v", args)
				}
			}

			res, err := u.Run(context.Background(), Options{NoRestart: true})
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want substring %q (cmds=%v)", err, tc.wantErr, *cmds)
				}
				if got, _ := os.ReadFile(execPath); string(got) != "macho-original" {
					t.Errorf("original binary was modified on error: %q", string(got))
				}
				if entries, _ := os.ReadDir(dir); len(entries) != 1 || entries[0].Name() != "h8c" {
					t.Errorf("staged file leaked after error: %v", entries)
				}
			} else {
				if err != nil {
					t.Fatalf("unexpected error: %v (cmds=%v)", err, *cmds)
				}
				if res.Updated != tc.wantUpdated || res.CodeSigned != tc.wantCodeSigned || res.CodeSignIdentity != tc.wantIdentity {
					t.Fatalf("res = %+v, want Updated=%v CodeSigned=%v CodeSignIdentity=%q", res, tc.wantUpdated, tc.wantCodeSigned, tc.wantIdentity)
				}
				if got, _ := os.ReadFile(execPath); !bytes.Equal(got, newBin) {
					t.Errorf("execPath content = %q, want %q", got, newBin)
				}
			}
			if sawSign != tc.wantSignCalled {
				t.Errorf("sawSign = %v, want %v (cmds=%v)", sawSign, tc.wantSignCalled, *cmds)
			}
			if sawStrict != tc.wantStrictCheck {
				t.Errorf("sawStrict = %v, want %v (cmds=%v)", sawStrict, tc.wantStrictCheck, *cmds)
			}
		})
	}
}
