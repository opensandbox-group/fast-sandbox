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
			if err := downloadSandboxFile(ctx, client.DownloadFile, sourceRemote.Path, args[1], func(path string) (io.WriteCloser, error) {
				return os.Create(path)
			}); err != nil {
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
	createDest func(string) (io.WriteCloser, error),
) error {
	download, err := downloadFn(ctx, remotePath, "")
	if err != nil {
		return err
	}
	defer download.Close()
	output, err := createDest(localPath)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(output, download)
	closeErr := output.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
}
