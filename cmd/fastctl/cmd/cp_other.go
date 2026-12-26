//go:build !unix

package cmd

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

func stageDownload(download io.Reader, parent, name string) error {
	root, err := os.OpenRoot(parent)
	if err != nil {
		return err
	}
	defer root.Close()
	temp := ".fastctl-cp-" + rand.Text()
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
	const staged = "download"
	out, err := dir.OpenFile(staged, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o666)
	if err != nil {
		return err
	}
	file, err := out.Stat()
	if err != nil {
		_ = out.Close()
		return err
	}
	defer func() {
		_ = out.Close()
		if info, err := dir.Lstat(staged); err == nil && os.SameFile(info, file) {
			_ = dir.Remove(staged)
		}
	}()
	if _, err := io.Copy(out, download); err != nil {
		return err
	}
	if info, err := root.Lstat(name); err == nil {
		if !info.Mode().IsRegular() {
			return fmt.Errorf("cannot replace non-regular file %q", name)
		}
		existing, err := root.OpenFile(name, os.O_WRONLY, 0)
		if err != nil {
			return err
		}
		if err := existing.Close(); err != nil {
			return err
		}
		if err := out.Chmod(info.Mode().Perm()); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	if info, err := root.Lstat(temp); err != nil || !os.SameFile(info, original) {
		return errors.New("download staging directory changed")
	}
	if info, err := dir.Lstat(staged); err != nil || !os.SameFile(info, file) {
		return errors.New("download staging file changed")
	}
	return root.Rename(filepath.Join(temp, staged), name)
}
