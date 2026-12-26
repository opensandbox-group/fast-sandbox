package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/opencontainers/go-digest"
	"github.com/stretchr/testify/require"
)

func TestDeviceConfigsProvideDownloadDirectories(t *testing.T) {
	setupBlobCache(t)
	// Use real descriptors from the existing resolver fixture.
	desc, _ := retainTestBlob(t, "remote layer")
	image := blobTestImage(t, desc)
	global.blobCacheMaxBytes = 0
	for _, kind := range []string{"rootfs", "snapfiles"} {
		t.Run(kind, func(t *testing.T) {
			home := t.TempDir()
			var path string
			var err error
			if kind == "rootfs" {
				path, err = writeRootfsConfig(t.Context(), home, image, 1024)
			} else {
				path, err = writeSnapfilesConfig(t.Context(), home, image)
			}
			require.NoError(t, err)
			raw, err := os.ReadFile(path)
			require.NoError(t, err)
			var config OverlayBDBSConfig
			require.NoError(t, json.Unmarshal(raw, &config))
			require.Len(t, config.Lowers, 1)
			lower := config.Lowers[0]
			require.Equal(t, desc.Digest.String(), lower.Digest)
			require.Equal(t, desc.Size, lower.Size)
			require.Empty(t, lower.File)
			require.Equal(t, filepath.Join(home, ".download-blobs", "sha256", desc.Digest.Encoded()), lower.Dir)
			require.DirExists(t, lower.Dir)
			commit := filepath.Join(lower.Dir, "overlaybd.commit")
			require.NoError(t, os.WriteFile(commit, []byte("downloaded"), 0600))
			_, err = writeConfig(path, config)
			require.NoError(t, err)
			require.FileExists(t, commit, "config rewrite must preserve downloaded data")
		})
	}
}

func TestDownloadDirectoriesSkipLocalLowersAndRejectInvalidDigests(t *testing.T) {
	home := t.TempDir()
	path := filepath.Join(home, rootfsConfigName)
	_, err := writeConfig(path, OverlayBDBSConfig{Lowers: []OverlayBDBSConfigLower{{File: "/local/overlaybd.commit"}}})
	require.NoError(t, err)
	require.NoDirExists(t, filepath.Join(home, ".download-blobs"))
	_, err = writeConfig(path, OverlayBDBSConfig{Lowers: []OverlayBDBSConfigLower{{Digest: "../../escape"}}})
	require.ErrorContains(t, err, "invalid lower digest")
	require.NoDirExists(t, filepath.Join(home, ".download-blobs"))
	require.NoError(t, os.WriteFile(filepath.Join(home, ".download-blobs"), nil, 0600))
	_, err = writeConfig(path, OverlayBDBSConfig{Lowers: []OverlayBDBSConfigLower{{Digest: digest.FromString("valid").String()}}})
	require.ErrorContains(t, err, "create lower download directory")
}
