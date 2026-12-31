//go:build unix && !linux && !darwin

package cmd

import (
	"errors"

	"golang.org/x/sys/unix"
)

func publishNewDownload(dir, parent int, name string) error {
	// There is no portable exclusive renameat. Recheck absence immediately
	// before publishing on platforms without a dedicated implementation.
	var current unix.Stat_t
	err := unix.Fstatat(parent, name, &current, unix.AT_SYMLINK_NOFOLLOW)
	if err == nil {
		return unix.EEXIST
	}
	if !errors.Is(err, unix.ENOENT) {
		return err
	}
	return unix.Renameat(dir, stagedName, parent, name)
}

func readDownloadACL(int) ([]byte, error) {
	return nil, nil
}

func setDownloadACL(int, []byte) error {
	return nil
}
