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
	// Windows creates a private file directly under the pinned parent so
	// restoring inheritance uses the destination's actual directory.
	if runtime.GOOS == "windows" {
		return writeStagedDownload(download, root, root, temp, name, info)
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
	var dst downloadAccess
	out, err := dst.createStage(dir, staged)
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
	// Keep the original file open so both access checks refer to the same
	// object, even when the download takes a long time.
	if err := dst.checkStage(out); err != nil {
		return err
	}
	if info != nil {
		if !info.Mode().IsRegular() {
			return fmt.Errorf("cannot replace non-regular file %q", name)
		}
		dst.file, err = root.OpenFile(name, os.O_WRONLY, 0)
		if err != nil {
			return err
		}
		defer dst.file.Close()
		if err := dst.preserve(info, out); err != nil {
			return fmt.Errorf("preserve access for %q: %w", name, err)
		}
	}
	if _, err := io.Copy(out, download); err != nil {
		return err
	}
	if err := dst.finishStage(dir, out); err != nil {
		// If the filesystem applied unexpected permissions, discard the
		// payload while the Windows handle still denies sharing.
		return errors.Join(fmt.Errorf("restore access for %q: %w", name, err), out.Truncate(0))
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
	if err := dst.recheck(root, name, info); err != nil {
		return err
	}
	return root.Rename(source, name)
}

type downloadAccess struct {
	file    *os.File
	dacl    string
	private string
}

func (dst *downloadAccess) preserve(info os.FileInfo, out *os.File) error {
	opened, err := dst.file.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(info, opened) {
		return errors.New("download destination changed")
	}
	if err := dst.snapshotDACL(); err != nil {
		return err
	}
	return out.Chmod(opened.Mode().Perm())
}

func (dst *downloadAccess) recheck(root *os.Root, name string, info os.FileInfo) error {
	current, err := root.Lstat(name)
	if (info == nil && !errors.Is(err, os.ErrNotExist)) ||
		(info != nil && (err != nil || !os.SameFile(info, current))) {
		return errors.New("download destination changed")
	}
	if dst.file == nil {
		return nil
	}
	// Revoking access in place does not change the file ID.
	if err := dst.verifyDACL(); err != nil {
		return fmt.Errorf("recheck access for %q: %w", name, err)
	}
	return dst.file.Close()
}
