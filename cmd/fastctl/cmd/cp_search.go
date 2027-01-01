//go:build darwin || freebsd || aix || solaris

package cmd

import "golang.org/x/sys/unix"

// Creating a file requires search and write access, not directory listing.
const downloadParentFlags = unix.O_SEARCH
