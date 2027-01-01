package cmd

import (
	"context"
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
	return downloadSandboxFile(ctx, client.DownloadFile, remote, local)
}

func saveDownload(download io.Reader, local string) error {
	// Open the actual parent before any lexical cleaning of link/..
	parent, name := filepath.Split(local)
	if parent == "" {
		parent = "."
	}
	if name == "" || name == "." || name == ".." {
		return fmt.Errorf("invalid download destination %q", local)
	}
	return stageDownload(download, parent, name)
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

func downloadSandboxFile(
	ctx context.Context,
	downloadFn func(context.Context, string, string) (io.ReadCloser, error),
	remotePath, localPath string,
) error {
	download, err := downloadFn(ctx, remotePath, "")
	if err != nil {
		return err
	}
	defer download.Close()
	return saveDownload(download, localPath)
}

func copyAndCloseDownload(output io.WriteCloser, download io.Reader, verify func() error) error {
	_, err := io.Copy(output, download)
	if err == nil && verify != nil {
		err = verify()
	}
	closeErr := output.Close()
	if err != nil {
		return err
	}
	return closeErr
}
