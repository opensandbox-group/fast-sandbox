package cmd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	opensandbox "github.com/alibaba/OpenSandbox/sdks/sandbox/go"
	"github.com/spf13/cobra"
)

type sandboxPath struct {
	Sandbox string
	Path    string
}

var cpCmd = &cobra.Command{
	Use: "cp <src> <dst>", Short: "Copy one file between the local filesystem and an Execd-enabled sandbox", Args: cobra.ExactArgs(2),
	Run: func(_ *cobra.Command, args []string) {
		sourceRemote, sourceOK := parseSandboxPath(args[0])
		destinationRemote, destinationOK := parseSandboxPath(args[1])
		if sourceOK == destinationOK {
			exitWithErrorf("exactly one side of cp must be sandbox:path")
		}
		adapter, closeClient := commandOpenSandboxExecd()
		defer closeClient()
		ctx := context.Background()
		if sourceOK {
			client, _, err := adapter.Client(ctx, sandboxReference(sourceRemote.Sandbox))
			if err != nil {
				exitWithError(err)
			}
			if err := downloadFile(ctx, client, sourceRemote.Path, args[1]); err != nil {
				exitWithError(err)
			}
			return
		}
		input, err := os.Open(args[0])
		if err != nil {
			exitWithError(err)
		}
		defer input.Close()
		client, _, err := adapter.Client(ctx, sandboxReference(destinationRemote.Sandbox))
		if err != nil {
			exitWithError(err)
		}
		if err := client.UploadFile(ctx, input, opensandbox.UploadFileOptions{
			FileName: filepath.Base(destinationRemote.Path),
			Metadata: opensandbox.FileMetadata{Path: destinationRemote.Path, Mode: opensandbox.OctalMode(0o644)},
		}); err != nil {
			exitWithError(err)
		}
	},
}

func downloadFile(ctx context.Context, client *opensandbox.ExecdClient, remote, local string) error {
	download, err := client.DownloadFile(ctx, remote, "")
	if err != nil {
		return err
	}
	defer download.Close()

	// Resolve the parent before cleaning it: link/.. may cross a mount point.
	parent, _ := filepath.Split(local)
	if parent == "" {
		parent = "."
	}
	parent, err = filepath.EvalSymlinks(parent)
	if err != nil {
		return err
	}
	// A private directory lets os.Create apply the usual umask for new files.
	dir, err := os.MkdirTemp(parent, ".fastctl-cp-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	// A default ACL can strip owner access from MkdirTemp. Restore it on
	// the private directory without changing what the download inherits.
	dirInfo, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	checkSetgid := false
	if dirInfo.Mode()&0o700 != 0o700 {
		if err := os.Chmod(dir, 0o700|dirInfo.Mode()&os.ModeSetgid); err != nil {
			return err
		}
		checkSetgid = dirInfo.Mode()&os.ModeSetgid != 0
	}
	staged := filepath.Join(dir, "download")
	output, err := createStagedDownload(parent, staged, checkSetgid)
	if err != nil {
		return err
	}
	if _, err := io.Copy(output, download); err != nil {
		_ = output.Close()
		return err
	}
	if err := output.Close(); err != nil {
		return err
	}
	if info, err := os.Lstat(local); err == nil {
		if !info.Mode().IsRegular() {
			return fmt.Errorf("cannot replace non-regular file %q", local)
		}
		// Rename only checks directory permissions. Keep the write check
		// enforced by os.Create without truncating the existing file.
		existing, err := os.OpenFile(local, os.O_WRONLY, 0)
		if err != nil {
			return err
		}
		if err := existing.Close(); err != nil {
			return err
		}
		if err := preserveDownloadOwnership(staged, info); err != nil {
			return err
		}
		if err := preserveDownloadAccessACL(staged, local); err != nil {
			return fmt.Errorf("preserve access ACL for %q: %w", local, err)
		}
		if err := os.Chmod(staged, info.Mode().Perm()); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.Rename(staged, local)
}

func parseSandboxPath(value string) (sandboxPath, bool) {
	separator := strings.Index(value, ":")
	if separator <= 0 {
		return sandboxPath{}, false
	}
	sandbox, path := value[:separator], value[separator+1:]
	if sandbox == "" || path == "" {
		return sandboxPath{}, false
	}
	if !strings.HasPrefix(path, "/") {
		path = fmt.Sprintf("/%s", path)
	}
	return sandboxPath{Sandbox: sandbox, Path: path}, true
}

func init() { openSandboxCmd.AddCommand(cpCmd) }
