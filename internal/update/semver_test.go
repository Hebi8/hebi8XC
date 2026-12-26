package update

import (
	"context"
	"os"
	"strings"
	"testing"
)

func TestSemVerParseAndCompare(t *testing.T) {
	valid := []string{
		"v0.0.0",
		"v0.1.0",
		"v1.2.3",
		"v1.2.3-rc.1",
		"v1.2.3-alpha.0.1+build.42",
		"v0.0.0-20261013104500-0123456789ab",
		"v0.1.1-0.20261205000000-abcdef123456",
		"v0.1.1-0.20261205000000-abcdef123456+dirty",
		"v0.4.0-rc.1.0.20261013104500-0123456789ab",
	}
	for _, s := range valid {
		if _, err := ParseSemVer(s); err != nil {
			t.Errorf("ParseSemVer(%q) unexpected error: %v", s, err)
		}
	}

	invalid := []string{
		"", "0.1.0", "v1", "v1.2", "v1.2.3.4",
		"v01.2.3", "v1.02.3", "v1.2.03",
		"v1.2.3-", "v1.2.3+", "v1.2.3-01",
		"v1.2.3-rc..1", "v1.2.3-rc_1", "v1.2.3+a..b",
		"v1.2.3/../../etc", "devel",
	}
	for _, s := range invalid {
		if _, err := ParseSemVer(s); err == nil {
			t.Errorf("ParseSemVer(%q) succeeded, want error", s)
		}
	}

	order := []string{
		"v0.0.0-20261013104500-0123456789ab",
		"v0.1.0-alpha",
		"v0.1.0-alpha.1",
		"v0.1.0-alpha.beta",
		"v0.1.0-beta",
		"v0.1.0-beta.2",
		"v0.1.0-beta.11",
		"v0.1.0-rc.1",
		"v0.1.0",
		"v0.1.1-0.20261205000000-abcdef123456",
		"v0.1.1",
		"v0.2.0",
		"v1.0.0",
	}
	for i := 0; i < len(order); i++ {
		a, err := ParseSemVer(order[i])
		if err != nil {
			t.Fatal(err)
		}
		if a.Compare(a) != 0 {
			t.Errorf("Compare(%s, %s) != 0", order[i], order[i])
		}
		for j := i + 1; j < len(order); j++ {
			b, err := ParseSemVer(order[j])
			if err != nil {
				t.Fatal(err)
			}
			if got := a.Compare(b); got >= 0 {
				t.Errorf("Compare(%s, %s) = %d, want < 0", order[i], order[j], got)
			}
			if got := b.Compare(a); got <= 0 {
				t.Errorf("Compare(%s, %s) = %d, want > 0", order[j], order[i], got)
			}
		}
	}

	// Build metadata does not affect precedence.
	vClean, _ := ParseSemVer("v0.1.0")
	vDirty, _ := ParseSemVer("v0.1.0+dirty")
	if vClean.Compare(vDirty) != 0 {
		t.Errorf("build metadata affected SemVer precedence")
	}

	// NormalizeTag accepts with or without leading 'v' and rejects build metadata.
	for in, want := range map[string]string{
		"0.1.0":      "v0.1.0",
		"v0.1.0":     "v0.1.0",
		"0.2.0-rc.1": "v0.2.0-rc.1",
		" v1.0.0 ":   "v1.0.0",
	} {
		got, _, err := NormalizeTag(in)
		if err != nil || got != want {
			t.Errorf("NormalizeTag(%q) = (%q, %v), want %q", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "v0.1.0+dirty", "../v0.1.0", "latest"} {
		if _, _, err := NormalizeTag(bad); err == nil {
			t.Errorf("NormalizeTag(%q) succeeded, want error", bad)
		}
	}
}

func TestVersionComparisonMatrix(t *testing.T) {
	srv := newFakeReleaseServer(t)
	archive010 := makeTarGz(t, []tarEntry{{name: "h8c", body: []byte("new-binary-payload")}})
	archive020rc := makeTarGz(t, []tarEntry{{name: "h8c", body: []byte("rc-binary")}})
	srv.addRelease("v0.1.0", "linux", "amd64", archive010, nil, false, false)
	srv.addRelease("v0.2.0-rc.1", "linux", "amd64", archive020rc, nil, false, true)
	srv.addRelease("v0.3.0", "linux", "amd64", archive010, nil, true, false) // draft

	cases := []struct {
		name        string
		curVer      string
		curCommit   string
		opts        Options
		wantErr     string
		wantUpdated bool
		wantUpToDat bool
		wantAvail   bool
	}{
		{"clean devel updates to v0.1.0", "devel", "", Options{}, "", true, false, true},
		{"clean devel with commit updates to v0.1.0", "devel", "0123456789ab", Options{}, "", true, false, true},
		{"dirty devel refused without force", "devel", "0123456789ab-modified", Options{}, "dirty local build", false, false, false},
		{"dirty devel allowed with force", "devel", "0123456789ab-modified", Options{Force: true}, "", true, false, true},
		{"dirty devel --check exits cleanly", "devel", "0123456789ab-modified", Options{Check: true}, "", false, false, true},
		{"dirty tagged build refused without force", "v0.1.0+dirty", "", Options{}, "dirty local build", false, false, false},
		{"dirty tagged build allowed with force", "v0.1.0+dirty", "", Options{Force: true}, "", true, false, false},
		{"exact release up to date", "v0.1.0", "", Options{}, "", false, true, false},
		{"exact release reinstalled with force", "v0.1.0", "", Options{Force: true}, "", true, true, false},
		{"newer release refuses implicit downgrade", "v0.2.0", "", Options{}, "newer than latest release v0.1.0", false, false, false},
		{"go pseudo-version ahead of latest refuses implicit downgrade", "v0.1.1-0.20261205000000-abcdef123456", "", Options{}, "v0.1.1-0.20261205000000-abcdef123456 is newer than latest release v0.1.0", false, false, false},
		{"go pseudo-version ahead allowed with explicit --version without v prefix", "v0.1.1-0.20261205000000-abcdef123456", "", Options{Version: "0.1.0"}, "", true, false, false},
		{"go pseudo-version ahead allowed with --force", "v0.1.1-0.20261205000000-abcdef123456", "", Options{Force: true}, "", true, false, false},
		{"pre-tag pseudo-version v0.0.0 updates cleanly", "v0.0.0-20261013104500-0123456789ab", "", Options{}, "", true, false, true},
		{"explicit prerelease install", "v0.1.0", "", Options{Version: "0.2.0-rc.1"}, "", true, false, true},
		{"clean prerelease tag containing -modified is not dirty", "v0.0.9-modified.1", "0123456789ab", Options{}, "", true, false, true},
		{"clean prerelease tag containing -devel is not dirty or devel", "v0.0.9-devel.1", "0123456789ab", Options{}, "", true, false, true},
		{"draft release rejected", "v0.1.0", "", Options{Version: "v0.3.0"}, "draft", false, false, false},
		{"dirty pseudo-version refuses even explicit --version without --force", "v0.1.1-0.20261205000000-abcdef123456+dirty", "", Options{Version: "v0.1.0"}, "dirty local build", false, false, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			u, _, _, execPath := setupBinaryUpdater(t, srv, "linux", "amd64", tc.curVer, "original")
			u.CurrentCommit = tc.curCommit
			u.RunCmd = func(context.Context, string, ...string) (string, string, error) {
				return "ActiveState=inactive\n", "", nil
			}
			res, err := u.Run(context.Background(), tc.opts)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
				}
				if got, _ := os.ReadFile(execPath); string(got) != "original" {
					t.Errorf("failed update modified binary: %q", string(got))
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if res.Updated != tc.wantUpdated || res.UpToDate != tc.wantUpToDat || res.UpdateAvailable != tc.wantAvail {
				t.Errorf("result = (Updated=%v UpToDate=%v Avail=%v), want (%v %v %v)",
					res.Updated, res.UpToDate, res.UpdateAvailable, tc.wantUpdated, tc.wantUpToDat, tc.wantAvail)
			}
			got, _ := os.ReadFile(execPath)
			if tc.wantUpdated && string(got) == "original" {
				t.Error("expected binary to be replaced, still original")
			}
			if !tc.wantUpdated && string(got) != "original" {
				t.Errorf("expected binary untouched, got %q", string(got))
			}
		})
	}
}
