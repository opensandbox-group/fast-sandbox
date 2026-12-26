//go:build unix && !linux && !darwin && !freebsd && !aix && !solaris

package cmd

import "golang.org/x/sys/unix"

const downloadParentFlags = unix.O_RDONLY
