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
	root, err := openDownloadRoot(parent)
	if err != nil {
		return err
	}
	defer root.Close()
	info, err := root.Lstat(name)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	temp := ".fastctl-cp-" + rand.Text()
	return root.stage(download, temp, name, info)
}

type downloadStage struct {
	dir    *downloadRoot
	source string
	out    *os.File
	info   os.FileInfo
}

// The fallback must close before renaming. Windows renames by open handle.
func (stage *downloadStage) close() error {
	if stage.out == nil {
		return nil
	}
	out := stage.out
	stage.out = nil
	return out.Close()
}

func writeStagedDownload(download io.Reader, root, dir *downloadRoot, source, name string, info os.FileInfo) error {
	staged := filepath.Base(source)
	var dst downloadAccess
	out, err := dst.createStage(dir, staged)
	if err != nil {
		return err
	}
	stage := downloadStage{dir: dir, source: source, out: out}
	published := false
	defer func() {
		if !published {
			stage.discard()
			_ = stage.close()
		}
	}()
	stage.info, err = out.Stat()
	if err != nil {
		return err
	}
	if err := dst.checkStage(out); err != nil {
		return err
	}
	// Keep the original file open so the access checks refer to the same object.
	if info != nil {
		if !info.Mode().IsRegular() {
			return fmt.Errorf("cannot replace non-regular file %q", name)
		}
		dst.file, err = root.openTarget(name)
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
	if err := dst.publish(root, &stage, name, info); err != nil {
		return err
	}
	published = true
	return stage.close()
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

func (dst *downloadAccess) recheck(root *downloadRoot, name string, info os.FileInfo) error {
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
