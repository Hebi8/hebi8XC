package setup

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

type recordedCmd struct {
	name string
	args []string
}

func newTestSkillManager(t *testing.T, home string, env map[string]string, skillBytes []byte) *SkillManager {
	t.Helper()
	return &SkillManager{
		HomeDir: func() (string, error) { return home, nil },
		LookupEnv: func(k string) (string, bool) {
			if env == nil {
				return "", false
			}
			v, ok := env[k]
			return v, ok
		},
		SkillBytes: skillBytes,
	}
}

func newTestServiceManager(t *testing.T, goos, home, dataDir string, env map[string]string) (*ServiceManager, *[]recordedCmd) {
	t.Helper()
	var cmds []recordedCmd
	mgr := &ServiceManager{
		GOOS:    goos,
		DataDir: dataDir,
		HomeDir: func() (string, error) { return home, nil },
		LookupEnv: func(k string) (string, bool) {
			if env == nil {
				return "", false
			}
			v, ok := env[k]
			return v, ok
		},
		LookPath: func(string) (string, error) { return "", os.ErrNotExist },
		GetUID:   func() int { return 501 },
		GetPID:   func() int { return 4242 },
		CheckRunning: func(context.Context) (bool, error) {
			return false, nil
		},
		RunCmd: func(_ context.Context, name string, args ...string) (string, string, error) {
			cmds = append(cmds, recordedCmd{name: name, args: append([]string(nil), args...)})
			return "", "", nil
		},
	}
	return mgr, &cmds
}

func mkdirAll(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(path, 0o755); err != nil {
		t.Fatal(err)
	}
}

func writeTestFile(t *testing.T, path, content string, perm os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), perm); err != nil {
		t.Fatal(err)
	}
}

func clientByName(t *testing.T, res SkillResult, name string) ClientResult {
	t.Helper()
	for _, c := range res.Clients {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("client %q not found in %+v", name, res.Clients)
	return ClientResult{}
}
