package fsimage

import (
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// CheckMountIsolated reports whether mountPath resides on a different device
// (st_dev) than its parent directory, preventing silent writes onto the host
// root filesystem when a shared mount is absent or disconnected.
func CheckMountIsolated(mountPath string) (bool, error) {
	cleaned := filepath.Clean(mountPath)
	var mpStat, parentStat unix.Stat_t
	if err := unix.Stat(cleaned, &mpStat); err != nil {
		return false, fmt.Errorf("stat mount path %q: %w", cleaned, err)
	}
	if mpStat.Mode&unix.S_IFMT != unix.S_IFDIR {
		return false, fmt.Errorf("mount path %q is not a directory", cleaned)
	}
	parent := filepath.Dir(cleaned)
	if parent == cleaned {
		return false, nil
	}
	if err := unix.Stat(parent, &parentStat); err != nil {
		return false, fmt.Errorf("stat parent of %q: %w", cleaned, err)
	}
	return mpStat.Dev != parentStat.Dev, nil
}

// StatFSType returns the filesystem magic number (statfs.Type) for mountPath.
func StatFSType(mountPath string) (int64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(mountPath, &st); err != nil {
		return 0, fmt.Errorf("statfs %q: %w", mountPath, err)
	}
	return int64(st.Type), nil
}

// ProbeWriteFdatasync verifies that the volume store accepts writes and
// durable fdatasync under <mountPath>/.probe/.
func ProbeWriteFdatasync(layout Layout) (retErr error) {
	probeDir := layout.ProbeDir()
	if err := os.MkdirAll(probeDir, dirPerm); err != nil {
		return fmt.Errorf("create probe directory %q: %w", probeDir, err)
	}
	f, err := os.CreateTemp(probeDir, "probe-*")
	if err != nil {
		return fmt.Errorf("create probe file in %q: %w", probeDir, err)
	}
	probePath := f.Name()
	defer func() {
		_ = os.Remove(probePath)
	}()
	if _, err := f.WriteString("ok\n"); err != nil {
		_ = f.Close()
		return fmt.Errorf("write probe file %q: %w", probePath, err)
	}
	if err := Fdatasync(f); err != nil {
		_ = f.Close()
		return fmt.Errorf("fdatasync probe file %q: %w", probePath, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close probe file %q: %w", probePath, err)
	}
	return nil
}
