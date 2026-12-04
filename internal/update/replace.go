package update

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

func (u *Updater) stageBinary(dir string, extract func(io.Writer) (int64, error)) (string, error) {
	tmp, err := os.CreateTemp(dir, ".h8c-update-*")
	if err != nil {
		return "", fmt.Errorf("creating staging file in %s: %w", dir, err)
	}
	tmpPath := tmp.Name()
	cleanup := func() {
		tmp.Close()
		os.Remove(tmpPath)
	}

	if _, err := extract(tmp); err != nil {
		cleanup()
		return "", err
	}
	if err := tmp.Chmod(0o755); err != nil {
		cleanup()
		return "", fmt.Errorf("setting executable permissions on staged binary: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return "", fmt.Errorf("syncing staged binary: %w", err)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpPath)
		return "", fmt.Errorf("closing staged binary: %w", err)
	}
	return tmpPath, nil
}

func (u *Updater) replaceBinary(execPath, stagedPath string) (string, error) {
	if u.goos() == "windows" {
		return u.replaceBinaryWindows(execPath, stagedPath)
	}
	if err := u.renameFile(stagedPath, execPath); err != nil {
		return "", fmt.Errorf("replacing %s: %w", execPath, err)
	}
	_ = u.syncDirectory(filepath.Dir(execPath))
	return "", nil
}

// replaceBinaryWindows swaps a potentially running Windows executable:
// NTFS permits renaming a running .exe even though overwriting it fails.
// It returns the path the previous binary was moved to.
func (u *Updater) replaceBinaryWindows(execPath, stagedPath string) (string, error) {
	oldPath := execPath + ".old"
	if err := u.removeFile(oldPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		oldPath = fmt.Sprintf("%s.old.%d", execPath, u.pid())
		_ = u.removeFile(oldPath)
	}
	if err := u.renameFile(execPath, oldPath); err != nil {
		return "", fmt.Errorf("moving current binary aside to %s: %w", oldPath, err)
	}
	if err := u.renameFile(stagedPath, execPath); err != nil {
		if rbErr := u.renameFile(oldPath, execPath); rbErr != nil {
			return "", fmt.Errorf("installing new binary at %s: %w (rollback also failed: %v)", execPath, err, rbErr)
		}
		return "", fmt.Errorf("installing new binary at %s: %w", execPath, err)
	}
	// Best effort: may remain locked until the previous h8c.exe exits.
	_ = u.removeFile(oldPath)
	return oldPath, nil
}
