//go:build !unix

package cmd

import "os"

// Non-Unix systems do not expose POSIX uid/gid through os.FileInfo.
func preserveDownloadOwnership(string, os.FileInfo) error {
	return nil
}
