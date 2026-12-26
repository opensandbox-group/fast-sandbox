//go:build !linux

package cmd

import "os"

func createStagedDownload(_, staged string, _ bool) (*os.File, error) {
	return os.Create(staged)
}

func preserveDownloadAccessACL(string, string) error {
	return nil
}
