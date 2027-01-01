//go:build !windows

package cmd

func missingSymlinkPrivilege(error) bool {
	return false
}
