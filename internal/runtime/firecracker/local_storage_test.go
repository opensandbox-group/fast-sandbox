package firecracker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func writeDiskFixture(t *testing.T, dir, name string, payload []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, payload, 0o640))
	return path
}

func requireEmptyDir(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries, "expected no leftover files in %s", dir)
}

func TestLocalFileStoragePrepare(t *testing.T) {
	payload := []byte("fast-sandbox-local-file-storage-payload")

	t.Run("reflink succeeds", func(t *testing.T) {
		root := t.TempDir()
		src := writeDiskFixture(t, root, "cache/rootfs.img", payload)
		dst := filepath.Join(root, "instances", "sb-1", "rootfs.img")

		reflinkCalls := 0
		fallbackCalls := 0
		storage := &LocalFileStorage{
			clone: func(source, target string) error {
				reflinkCalls++
				data, err := os.ReadFile(source)
				if err != nil {
					return err
				}
				return os.WriteFile(target, data, 0o600)
			},
			fallbackCopy: func(context.Context, string, string) error {
				fallbackCalls++
				return errors.New("fallback should not be called")
			},
		}

		gotPath, err := storage.Prepare(context.Background(), dst, src)
		require.NoError(t, err)
		require.Equal(t, dst, gotPath)
		require.Equal(t, 1, reflinkCalls)
		require.Equal(t, 0, fallbackCalls)

		got, err := os.ReadFile(dst)
		require.NoError(t, err)
		require.Equal(t, payload, got)

		info, err := os.Stat(dst)
		require.NoError(t, err)
		require.Equal(t, writableDiskFileMode, info.Mode().Perm())

		entries, err := os.ReadDir(filepath.Dir(dst))
		require.NoError(t, err)
		require.Len(t, entries, 1)
	})

	t.Run("reflink unavailable falls back to full copy", func(t *testing.T) {
		root := t.TempDir()
		src := writeDiskFixture(t, root, "cache/rootfs.img", payload)
		dst := filepath.Join(root, "instances", "sb-2", "rootfs.img")

		storage := &LocalFileStorage{
			clone: func(_, target string) error {
				// Simulate a failed reflink leaving partial output before fallback.
				_ = os.WriteFile(target, []byte("partial-reflink"), 0o600)
				return errors.New("operation not supported")
			},
		}

		gotPath, err := storage.Prepare(context.Background(), dst, src)
		require.NoError(t, err)
		require.Equal(t, dst, gotPath)

		got, err := os.ReadFile(dst)
		require.NoError(t, err)
		require.Equal(t, payload, got)

		info, err := os.Stat(dst)
		require.NoError(t, err)
		require.Equal(t, writableDiskFileMode, info.Mode().Perm())

		// Mutating the prepared disk must never affect the source cache file.
		require.NoError(t, os.WriteFile(dst, []byte("mutated"), 0o640))
		srcAfter, err := os.ReadFile(src)
		require.NoError(t, err)
		require.Equal(t, payload, srcAfter)
	})

	t.Run("fallback failure and cancellation leave no partial target", func(t *testing.T) {
		cases := []struct {
			name    string
			setup   func(t *testing.T) (context.Context, *LocalFileStorage)
			wantErr error
		}{
			{
				name: "pre-canceled context",
				setup: func(*testing.T) (context.Context, *LocalFileStorage) {
					ctx, cancel := context.WithCancel(context.Background())
					cancel()
					return ctx, &LocalFileStorage{
						clone: func(string, string) error { return errors.New("no reflink") },
					}
				},
				wantErr: context.Canceled,
			},
			{
				name: "mid-copy cancellation cleans temp file",
				setup: func(*testing.T) (context.Context, *LocalFileStorage) {
					ctx, cancel := context.WithCancel(context.Background())
					return ctx, &LocalFileStorage{
						clone: func(string, string) error { return errors.New("no reflink") },
						fallbackCopy: func(ctx context.Context, _, target string) error {
							_ = os.WriteFile(target, []byte("half-written"), 0o640)
							cancel()
							return ctx.Err()
						},
					}
				},
				wantErr: context.Canceled,
			},
			{
				name: "write error cleans temp file",
				setup: func(*testing.T) (context.Context, *LocalFileStorage) {
					writeErr := errors.New("no space left on device")
					return context.Background(), &LocalFileStorage{
						clone: func(string, string) error { return errors.New("no reflink") },
						fallbackCopy: func(_ context.Context, _, target string) error {
							_ = os.WriteFile(target, []byte("half-written"), 0o640)
							return writeErr
						},
					}
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				root := t.TempDir()
				src := writeDiskFixture(t, root, "cache/rootfs.img", payload)
				dstDir := filepath.Join(root, "instances", "sb-fail")
				require.NoError(t, os.MkdirAll(dstDir, 0o750))
				dst := filepath.Join(dstDir, "rootfs.img")

				ctx, storage := tc.setup(t)
				_, err := storage.Prepare(ctx, dst, src)
				require.Error(t, err)
				if tc.wantErr != nil {
					require.ErrorIs(t, err, tc.wantErr)
				}
				_, statErr := os.Stat(dst)
				require.ErrorIs(t, statErr, os.ErrNotExist)
				requireEmptyDir(t, dstDir)
			})
		}
	})

	t.Run("invalid paths rejected", func(t *testing.T) {
		root := t.TempDir()
		srcDir := filepath.Join(root, "src-dir")
		dstDir := filepath.Join(root, "dst-dir")
		require.NoError(t, os.MkdirAll(srcDir, 0o750))
		require.NoError(t, os.MkdirAll(dstDir, 0o750))
		validSrc := writeDiskFixture(t, root, "valid.img", payload)

		storage := NewLocalFileStorage()
		cases := []struct {
			name    string
			target  string
			source  string
			wantErr error
		}{
			{name: "empty source", target: filepath.Join(root, "out.img"), source: "", wantErr: ErrInvalidConfig},
			{name: "empty target", target: " ", source: validSrc, wantErr: ErrInvalidConfig},
			{name: "missing source", target: filepath.Join(root, "out.img"), source: filepath.Join(root, "missing.img"), wantErr: os.ErrNotExist},
			{name: "source is directory", target: filepath.Join(root, "out.img"), source: srcDir, wantErr: ErrInvalidConfig},
			{name: "target is directory", target: dstDir, source: validSrc, wantErr: ErrInvalidConfig},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := storage.Prepare(context.Background(), tc.target, tc.source)
				require.ErrorIs(t, err, tc.wantErr)
			})
		}
	})
}

func TestLocalFileStorageRecover(t *testing.T) {
	storage := NewLocalFileStorage()
	root := t.TempDir()
	valid := writeDiskFixture(t, root, "disk.img", []byte("ext4-bytes"))
	empty := writeDiskFixture(t, root, "empty.img", nil)
	dirPath := filepath.Join(root, "dir")
	require.NoError(t, os.MkdirAll(dirPath, 0o750))

	got, err := storage.Recover(context.Background(), valid)
	require.NoError(t, err)
	require.Equal(t, valid, got)

	cases := []struct {
		name    string
		path    string
		wantErr error
	}{
		{name: "missing file", path: filepath.Join(root, "absent.img"), wantErr: os.ErrNotExist},
		{name: "directory path", path: dirPath, wantErr: ErrInvalidConfig},
		{name: "empty file", path: empty, wantErr: ErrInvalidConfig},
		{name: "empty path", path: "", wantErr: ErrInvalidConfig},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := storage.Recover(context.Background(), tc.path)
			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}

func TestLocalFileStorageRelease(t *testing.T) {
	storage := NewLocalFileStorage()
	root := t.TempDir()
	disk := writeDiskFixture(t, root, "sb/rootfs.img", []byte("writable-disk"))

	require.NoError(t, storage.Release(context.Background(), disk))
	_, err := os.Stat(disk)
	require.ErrorIs(t, err, os.ErrNotExist)

	// Releasing an already-absent file is idempotent.
	require.NoError(t, storage.Release(context.Background(), disk))
	require.NoError(t, storage.Release(context.Background(), filepath.Join(root, "never-existed.img")))

	// Preserve exact filenames with trailing whitespace so releasing "rootfs.img "
	// never deletes a sibling "rootfs.img".
	plain := writeDiskFixture(t, root, "ws/rootfs.img", []byte("plain"))
	trailingSpace := writeDiskFixture(t, root, "ws/rootfs.img ", []byte("trailing"))
	require.NoError(t, storage.Release(context.Background(), trailingSpace))
	_, err = os.Stat(trailingSpace)
	require.ErrorIs(t, err, os.ErrNotExist)
	gotPlain, err := os.ReadFile(plain)
	require.NoError(t, err)
	require.Equal(t, []byte("plain"), gotPlain)

	// Reject empty paths, root/dot paths, and directories so parent state is never removed.
	for _, bad := range []string{"", " ", ".", string(filepath.Separator), filepath.Dir(disk)} {
		require.ErrorIs(t, storage.Release(context.Background(), bad), ErrInvalidConfig)
	}
	_, err = os.Stat(filepath.Dir(disk))
	require.NoError(t, err)
}

func TestLocalFileStorageCutRootFS(t *testing.T) {
	payload := []byte("quiesced-ext4-rootfs-payload-for-cut")
	sum := sha256.Sum256(payload)
	wantHash := hex.EncodeToString(sum[:])

	t.Run("succeeds with accurate digest and size", func(t *testing.T) {
		root := t.TempDir()
		disk := writeDiskFixture(t, root, "instance/rootfs.img", payload)
		stagingDir := filepath.Join(root, "staging")

		storage := &LocalFileStorage{
			clone: func(string, string) error { return errors.New("force fallback") },
		}

		res, err := storage.CutRootFS(context.Background(), disk, stagingDir)
		require.NoError(t, err)
		require.Equal(t, filepath.Join(stagingDir, publishedRootfsName), res.Path)
		require.Equal(t, wantHash, res.SHA256)
		require.Equal(t, int64(len(payload)), res.SizeBytes)

		got, err := os.ReadFile(res.Path)
		require.NoError(t, err)
		require.Equal(t, payload, got)
	})

	t.Run("failure leaves no dirty staging artifact", func(t *testing.T) {
		root := t.TempDir()
		disk := writeDiskFixture(t, root, "instance/rootfs.img", payload)
		stagingDir := filepath.Join(root, "staging")
		require.NoError(t, os.MkdirAll(stagingDir, 0o750))

		storage := &LocalFileStorage{
			clone: func(string, string) error { return errors.New("no reflink") },
			fallbackCopy: func(_ context.Context, _, target string) error {
				_ = os.WriteFile(target, []byte("corrupt-partial"), 0o640)
				return errors.New("io error")
			},
		}

		_, err := storage.CutRootFS(context.Background(), disk, stagingDir)
		require.Error(t, err)
		requireEmptyDir(t, stagingDir)
	})

	t.Run("rejects invalid arguments", func(t *testing.T) {
		root := t.TempDir()
		disk := writeDiskFixture(t, root, "disk.img", payload)
		notADir := writeDiskFixture(t, root, "file-not-dir", []byte("x"))
		storage := NewLocalFileStorage()

		_, err := storage.CutRootFS(context.Background(), "", root)
		require.ErrorIs(t, err, ErrInvalidConfig)
		_, err = storage.CutRootFS(context.Background(), disk, "")
		require.ErrorIs(t, err, ErrInvalidConfig)
		_, err = storage.CutRootFS(context.Background(), disk, notADir)
		require.ErrorIs(t, err, ErrInvalidConfig)
	})
}

func TestCopyFileContextCleansUpOnCancel(t *testing.T) {
	root := t.TempDir()
	src := writeDiskFixture(t, root, "src.img", []byte("payload"))
	dst := filepath.Join(root, "dst.img")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	require.ErrorIs(t, copyFileContext(ctx, src, dst, writableDiskFileMode), context.Canceled)
	_, err := os.Stat(dst)
	require.ErrorIs(t, err, os.ErrNotExist)
}
