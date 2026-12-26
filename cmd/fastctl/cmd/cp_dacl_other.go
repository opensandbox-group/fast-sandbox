//go:build !unix && !windows

package cmd

import (
	"errors"
	"io"
	"os"
	"path/filepath"
)

type downloadRoot struct{ *os.Root }

func openDownloadRoot(parent string) (*downloadRoot, error) {
	r, err := os.OpenRoot(parent)
	if err != nil {
		return nil, err
	}
	return &downloadRoot{r}, nil
}

func (root *downloadRoot) stage(download io.Reader, temp, name string, info os.FileInfo) error {
	if err := root.Mkdir(temp, 0o700); err != nil {
		return err
	}
	dir, err := root.OpenRoot(temp)
	if err != nil {
		return err
	}
	defer dir.Close()
	original, err := dir.Stat(".")
	if err != nil {
		return err
	}
	defer func() {
		if info, err := root.Lstat(temp); err == nil && os.SameFile(info, original) {
			_ = dir.Close()
			_ = root.Remove(temp)
		}
	}()
	return writeStagedDownload(download, root, &downloadRoot{dir}, filepath.Join(temp, "download"), name, info)
}

func (root *downloadRoot) openTarget(name string) (*os.File, error) {
	return root.OpenFile(name, os.O_WRONLY, 0)
}

func (stage *downloadStage) discard() {
	_ = stage.out.Close()
	staged := filepath.Base(stage.source)
	if info, err := stage.dir.Lstat(staged); err == nil && os.SameFile(info, stage.info) {
		_ = stage.dir.Remove(staged)
	}
}

func (dst *downloadAccess) publish(root *downloadRoot, stage *downloadStage, name string, info os.FileInfo) error {
	if err := stage.out.Close(); err != nil {
		return err
	}
	original, err := stage.dir.Stat(".")
	if err != nil {
		return err
	}
	if info, err := root.Lstat(filepath.Dir(stage.source)); err != nil || !os.SameFile(info, original) {
		return errors.New("download staging directory changed")
	}
	if info, err := stage.dir.Lstat(filepath.Base(stage.source)); err != nil || !os.SameFile(info, stage.info) {
		return errors.New("download staging file changed")
	}
	if err := dst.recheck(root, name, info); err != nil {
		return err
	}
	return root.Rename(stage.source, name)
}

func (*downloadAccess) createStage(dir *downloadRoot, name string) (*os.File, error) {
	return dir.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o666)
}

func (*downloadAccess) checkStage(*os.File) error {
	return nil
}

func (*downloadAccess) snapshotDACL() error {
	return nil
}

func (*downloadAccess) finishStage(*downloadRoot, *os.File) error {
	return nil
}

func (*downloadAccess) verifyDACL() error {
	return nil
}
