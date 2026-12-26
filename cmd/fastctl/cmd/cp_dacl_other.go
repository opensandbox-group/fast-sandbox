//go:build !unix && !windows

package cmd

import "os"

func (*downloadAccess) createStage(dir *os.Root, name string) (*os.File, error) {
	return dir.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o666)
}

func (*downloadAccess) checkStage(*os.File) error {
	return nil
}

func (*downloadAccess) snapshotDACL() error {
	return nil
}

func (*downloadAccess) finishStage(*os.Root, *os.File) error {
	return nil
}

func (*downloadAccess) verifyDACL() error {
	return nil
}
