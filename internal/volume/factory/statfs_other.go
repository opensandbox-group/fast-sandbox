//go:build !linux

package factory

import (
	"fmt"

	"golang.org/x/sys/unix"
)

func defaultStatFS(mountPath string) (int64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(mountPath, &st); err != nil {
		return 0, fmt.Errorf("statfs %q: %w", mountPath, err)
	}
	return int64(st.Type), nil
}
