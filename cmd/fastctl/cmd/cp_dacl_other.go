//go:build !unix && !windows

package cmd

import "os"

func (*downloadAccess) preserveDACL(*os.File) error {
	return nil
}

func (*downloadAccess) verifyDACL() error {
	return nil
}
