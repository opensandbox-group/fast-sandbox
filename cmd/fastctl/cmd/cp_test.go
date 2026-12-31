package cmd

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDownloadSandboxFilePreservesDestinationOnRemoteFailure(t *testing.T) {
	dest := filepath.Join(t.TempDir(), "existing.txt")
	require.NoError(t, os.WriteFile(dest, []byte("keep-me"), 0o600))

	err := downloadSandboxFile(
		context.Background(),
		func(context.Context, string, string) (io.ReadCloser, error) {
			return nil, errors.New("remote file not found")
		},
		"/remote/missing",
		dest,
		func(path string) (io.WriteCloser, error) { return os.Create(path) },
	)
	require.ErrorContains(t, err, "remote file not found")

	content, readErr := os.ReadFile(dest)
	require.NoError(t, readErr)
	require.Equal(t, "keep-me", string(content))
}

type failingCloseWriter struct {
	bytes.Buffer
	closeErr error
}

func (w *failingCloseWriter) Close() error { return w.closeErr }

func TestDownloadSandboxFilePropagatesCloseError(t *testing.T) {
	err := downloadSandboxFile(
		context.Background(),
		func(context.Context, string, string) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader("payload")), nil
		},
		"/remote/file",
		"ignored",
		func(string) (io.WriteCloser, error) {
			return &failingCloseWriter{closeErr: errors.New("flush failed")}, nil
		},
	)
	require.ErrorContains(t, err, "flush failed")
}
