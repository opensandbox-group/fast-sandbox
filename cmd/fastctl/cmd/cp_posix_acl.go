//go:build unix && !darwin

package cmd

// On Linux, the directory mode masks access grants and the default POSIX
// ACL propagates through the staging directory.
func secureDownloadDir(int) error {
	return nil
}

func inheritDownloadAccess(int, int) error {
	return nil
}
