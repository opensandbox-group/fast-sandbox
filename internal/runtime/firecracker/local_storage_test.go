package firecracker

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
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

func TestLocalFileStoragePreparePreservesSparseHolesOnFallbackCopy(t *testing.T) {
	root := t.TempDir()
	src := filepath.Join(root, "cache", "sparse-rootfs.img")
	require.NoError(t, os.MkdirAll(filepath.Dir(src), 0o750))
	f, err := os.Create(src)
	require.NoError(t, err)
	const logicalSize = int64(32 << 20)
	_, err = f.WriteAt([]byte("ext4-superblock"), 1024)
	require.NoError(t, err)
	// Also write an allocated all-zero 4 KiB page to ensure zero-page skipping works.
	_, err = f.WriteAt(bytes.Repeat([]byte{0}, 4096), 8<<20)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte("tail-data"), 24<<20)
	require.NoError(t, err)
	require.NoError(t, f.Truncate(logicalSize))
	require.NoError(t, f.Close())

	dst := filepath.Join(root, "instances", "sb-sparse", "rootfs.img")
	storage := &LocalFileStorage{
		clone: func(string, string) error { return errors.New("reflink unsupported") },
	}
	gotPath, err := storage.Prepare(context.Background(), dst, src)
	require.NoError(t, err)
	require.Equal(t, dst, gotPath)

	srcSum, err := artifacts.SHA256File(src)
	require.NoError(t, err)
	dstSum, err := artifacts.SHA256File(dst)
	require.NoError(t, err)
	require.Equal(t, srcSum, dstSum)

	gotLogical, gotAllocated, err := artifacts.AllocatedFileBytes(dst)
	require.NoError(t, err)
	require.Equal(t, logicalSize, gotLogical)
	require.Less(t, gotAllocated, int64(4<<20), "fallback copy must keep sparse holes unallocated")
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
