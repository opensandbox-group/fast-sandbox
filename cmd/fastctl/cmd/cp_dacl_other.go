//go:build !unix && !windows

package cmd

import "os"

func preserveDownloadDACL(*os.File, *os.File) error {
	return nil
}
