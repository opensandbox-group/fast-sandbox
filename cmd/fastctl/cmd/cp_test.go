package cmd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	opensandbox "github.com/alibaba/OpenSandbox/sdks/sandbox/go"
	"github.com/stretchr/testify/require"
)

// Run a synchronous check at a specific point in a synthetic data stream.
type downloadReadHook func()

func (hook downloadReadHook) Read([]byte) (int, error) {
	hook()
	return 0, io.EOF
}

func newDownloadTestClient(t *testing.T) *opensandbox.ExecdClient {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("path") {
		case "/missing":
			http.NotFound(w, r)
		case "/interrupted":
			w.Header().Set("Content-Length", "100")
			fmt.Fprint(w, "partial")
		default:
			fmt.Fprint(w, "complete")
		}
	}))
	t.Cleanup(server.Close)
	return opensandbox.NewExecdClient(server.URL, "")
}

func TestDownloadFile(t *testing.T) {
	client := newDownloadTestClient(t)

	for _, remote := range []string{"missing", "interrupted", "ok"} {
		t.Run(remote, func(t *testing.T) {
			dir := t.TempDir()
			local := filepath.Join(dir, "target")
			require.NoError(t, os.WriteFile(local, []byte("original"), 0o600))
			// Windows reports the read-only attribute as mode bits.
			before, err := os.Stat(local)
			require.NoError(t, err)
			err = downloadFile(t.Context(), client, "/"+remote, local)
			want := "original"
			if remote == "ok" {
				require.NoError(t, err)
				want = "complete"
			} else {
				require.Error(t, err)
			}
			got, err := os.ReadFile(local)
			require.NoError(t, err)
			require.Equal(t, want, string(got))
			info, err := os.Stat(local)
			require.NoError(t, err)
			require.Equal(t, before.Mode().Perm(), info.Mode().Perm())
			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Len(t, entries, 1)
		})
	}

	t.Run("new destination", func(t *testing.T) {
		dir := t.TempDir()
		local := filepath.Join(dir, "target")
		require.Error(t, downloadFile(t.Context(), client, "/interrupted", local))
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		require.Empty(t, entries)

		require.NoError(t, downloadFile(t.Context(), client, "/ok", local))
		got, err := os.ReadFile(local)
		require.NoError(t, err)
		require.Equal(t, "complete", string(got))
	})

	t.Run("symlink", func(t *testing.T) {
		local := filepath.Join(t.TempDir(), "link")
		err := os.Symlink("target", local)
		if missingSymlinkPrivilege(err) {
			t.Skipf("Windows symlink creation requires a privilege unavailable to this account: %v", err)
		}
		require.NoError(t, err)
		require.ErrorContains(t, downloadFile(t.Context(), client, "/ok", local), "non-regular")
		target, err := os.Readlink(local)
		require.NoError(t, err)
		require.Equal(t, "target", target)
		require.NoFileExists(t, filepath.Join(filepath.Dir(local), "target"))
	})
}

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
	err := copyAndCloseDownload(&failingCloseWriter{closeErr: errors.New("flush failed")}, strings.NewReader("payload"), nil)
	require.ErrorContains(t, err, "flush failed")
}
