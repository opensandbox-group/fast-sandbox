//go:build unix

package cmd

import (
	"os"
	"syscall"
)

func preserveDownloadOwnership(staged string, destination os.FileInfo) error {
	info, err := os.Stat(staged)
	if err != nil {
		return err
	}
	have := info.Sys().(*syscall.Stat_t)
	want := destination.Sys().(*syscall.Stat_t)
	if have.Uid == want.Uid && have.Gid == want.Gid {
		return nil
	}
	return os.Chown(staged, int(want.Uid), int(want.Gid))
}
