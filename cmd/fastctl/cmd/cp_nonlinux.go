//go:build !linux

package cmd

func preserveDownloadAccessACL(string, string) error {
	return nil
}
