package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestResolveKernelInDirsPrefersSharedAndResolvesSymlink(t *testing.T) {
	shared := t.TempDir()
	legacy := t.TempDir()

	versioned := filepath.Join(shared, "vmlinux-6.18.36")
	require.NoError(t, os.WriteFile(versioned, []byte("shared-kernel"), 0o644))
	require.NoError(t, os.Symlink("vmlinux-6.18.36", filepath.Join(shared, "vmlinux.bin")))
	require.NoError(t, os.WriteFile(filepath.Join(legacy, "vmlinux.bin"), []byte("legacy-kernel"), 0o644))

	got, err := resolveKernelInDirs("vmlinux.bin", []string{shared, legacy})
	require.NoError(t, err)
	want, err := filepath.EvalSymlinks(versioned)
	require.NoError(t, err)
	require.Equal(t, want, got)

	gotByVersion, err := resolveKernelInDirs("6.18.36", []string{shared, legacy})
	require.NoError(t, err)
	require.Equal(t, want, gotByVersion)
}

func TestResolveKernelInDirsFallsBackToLegacy(t *testing.T) {
	shared := t.TempDir()
	legacy := t.TempDir()
	legacyKernel := filepath.Join(legacy, "vmlinux.bin")
	require.NoError(t, os.WriteFile(legacyKernel, []byte("legacy-kernel"), 0o644))

	got, err := resolveKernelInDirs("vmlinux.bin", []string{shared, legacy})
	require.NoError(t, err)
	want, err := filepath.EvalSymlinks(legacyKernel)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestResolveKernelInDirsRejectsTraversal(t *testing.T) {
	_, err := resolveKernelInDirs("../vmlinux.bin", []string{t.TempDir()})
	require.Error(t, err)
}

func TestResolveKernelInDirsSupportsLegacySingleFilePath(t *testing.T) {
	singleFile := filepath.Join(t.TempDir(), "vmlinux-6.18.36")
	require.NoError(t, os.WriteFile(singleFile, []byte("single-file-kernel"), 0o644))

	got, err := resolveKernelInDirs("vmlinux.bin", []string{singleFile})
	require.NoError(t, err)
	want, err := filepath.EvalSymlinks(singleFile)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestResolveKernelInDirsResolvesHardLinkedAliasToVersionedName(t *testing.T) {
	dir := t.TempDir()
	versioned := filepath.Join(dir, "vmlinux-6.18.36")
	alias := filepath.Join(dir, "vmlinux.bin")
	require.NoError(t, os.WriteFile(versioned, []byte("hard-linked-kernel"), 0o644))
	require.NoError(t, os.Link(versioned, alias))

	got, err := resolveKernelInDirs("vmlinux.bin", []string{dir})
	require.NoError(t, err)
	want, err := filepath.EvalSymlinks(versioned)
	require.NoError(t, err)
	require.Equal(t, want, got)
}
