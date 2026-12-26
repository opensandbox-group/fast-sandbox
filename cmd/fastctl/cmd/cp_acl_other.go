//go:build unix && !linux && !darwin

package cmd

func preserveDownloadAccessACL(int, int) error {
	return nil
}
