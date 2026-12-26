//go:build !unix

package cmd

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
)

func stageDownload(download io.Reader, parent, name string) error {
	root, err := os.OpenRoot(parent)
	if err != nil {
		return err
	}
	defer root.Close()
	info, err := root.Lstat(name)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	temp := ".fastctl-cp-" + rand.Text()
	// On Windows, a new file must be a direct child of the destination
	// parent to inherit entries that only propagate one generation.
	if info == nil && runtime.GOOS == "windows" {
		return writeStagedDownload(download, root, root, temp, name, nil)
	}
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
	return writeStagedDownload(download, root, dir, filepath.Join(temp, "download"), name, info)
}

func writeStagedDownload(download io.Reader, root, dir *os.Root, source, name string, info os.FileInfo) error {
	staged := filepath.Base(source)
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
	// Match the destination's access restrictions before writing any data.
	if info != nil {
		if err := preserveDownloadAccess(root, name, info, out); err != nil {
			return err
		}
	}
	if _, err := io.Copy(out, download); err != nil {
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	if dir != root {
		original, err := dir.Stat(".")
		if err != nil {
			return err
		}
		if info, err := root.Lstat(filepath.Dir(source)); err != nil || !os.SameFile(info, original) {
			return errors.New("download staging directory changed")
		}
	}
	if info, err := dir.Lstat(staged); err != nil || !os.SameFile(info, file) {
		return errors.New("download staging file changed")
	}
	current, err := root.Lstat(name)
	if (info == nil && !errors.Is(err, os.ErrNotExist)) ||
		(info != nil && (err != nil || !os.SameFile(info, current))) {
		return errors.New("download destination changed")
	}
	return root.Rename(source, name)
}

func preserveDownloadAccess(root *os.Root, name string, info os.FileInfo, out *os.File) error {
	if !info.Mode().IsRegular() {
		return fmt.Errorf("cannot replace non-regular file %q", name)
	}
	existing, err := root.OpenFile(name, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer existing.Close()
	opened, err := existing.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(info, opened) {
		return errors.New("download destination changed")
	}
	if err := preserveDownloadDACL(out, existing); err != nil {
		return fmt.Errorf("preserve access for %q: %w", name, err)
	}
	return out.Chmod(opened.Mode().Perm())
}
