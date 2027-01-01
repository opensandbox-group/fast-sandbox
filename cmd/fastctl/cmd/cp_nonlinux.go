//go:build unix && !linux

package cmd

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

const downloadDirFlags = unix.O_RDONLY

func (*downloadDestination) preserveLabel(int) error {
	return nil
}

func restoreDownloadAccess(dir int, mode uint32) error {
	return unix.Fchmod(dir, mode)
}

func createGroupDownload(_, _ int) (*os.File, error) {
	return nil, errors.New("cannot preserve download group")
}
