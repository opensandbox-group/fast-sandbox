package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/opencontainers/go-digest"
	specs "github.com/opencontainers/image-spec/specs-go"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/ocitemplate"
)

func writeTemplatePair(layout artifactLayout, output outputNames, root []oci.Descriptor, snap oci.Descriptor, source string, fetched *fetchedImage, baseLayers int) (manifestDigests, error) {
	return writeTemplatePairLayers(layout, output, root, []oci.Descriptor{snap}, source, fetched, baseLayers, 0, 0)
}

func TestLayoutIndexRecordsSnapfilesVirtualSize(t *testing.T) {
	layout, _, err := createStagedArtifactLayout(t.TempDir(), "vsize-test")
	require.NoError(t, err)

	rootDesc := oci.Descriptor{
		MediaType: ocitemplate.OverlayBDLayerMediaType,
		Digest:    digest.FromString("rootfs"),
		Size:      6,
	}
	snapDesc := oci.Descriptor{
		MediaType: ocitemplate.OverlayBDLayerMediaType,
		Digest:    digest.FromString("snapfiles"),
		Size:      9,
	}
	const wantVsize int64 = 9 << 30
	_, err = writeTemplatePairLayers(layout, outputNames{repo: "snapshot", templateID: "s1"}, []oci.Descriptor{rootDesc}, []oci.Descriptor{snapDesc}, "checkpoint", nil, 1, 1, wantVsize)
	require.NoError(t, err)

	raw, err := os.ReadFile(filepath.Join(layout.manifestDir(), layoutIndexName))
	require.NoError(t, err)
	var idx layoutIndex
	require.NoError(t, json.Unmarshal(raw, &idx))
	require.Equal(t, wantVsize, idx.SnapfilesVirtualSizeBytes)
}

func TestSquashReusesVerifiedBlobCache(t *testing.T) {
	prev := global
	t.Cleanup(func() { global = prev })

	dir := t.TempDir()
	global.stateDir = dir
	global.blobCacheDir = filepath.Join(dir, "blobs")
	global.blobCacheMaxBytes = 1 << 20

	payload := []byte("cached-snapfiles-tail-layer")
	desc := oci.Descriptor{
		MediaType: ocitemplate.OverlayBDLayerMediaType,
		Digest:    digest.FromBytes(payload),
		Size:      int64(len(payload)),
	}
	cachedPath := blobCachePath(desc.Digest)
	require.NoError(t, os.MkdirAll(filepath.Dir(cachedPath), 0o700))
	require.NoError(t, os.WriteFile(cachedPath, payload, 0o600))

	layout, _, err := createStagedArtifactLayout(t.TempDir(), "squash-cache")
	require.NoError(t, err)

	err = stageSquashInputs(t.Context(), layout, "registry.example.com/checkpoints/live", func() (ocitemplate.CredentialFunc, error) {
		t.Fatal("should not resolve remote credentials on local blob cache hit")
		return nil, nil
	}, []squashInput{{desc: desc}})
	require.NoError(t, err)

	got, err := os.ReadFile(layout.blobPath(desc.Digest))
	require.NoError(t, err)
	require.Equal(t, payload, got)
	cached, err := os.Stat(cachedPath)
	require.NoError(t, err)
	staged, err := os.Stat(layout.blobPath(desc.Digest))
	require.NoError(t, err)
	require.True(t, os.SameFile(cached, staged))
}

func TestCacheCheckpointMergesRepositoryCredentialsIntoCredFile(t *testing.T) {
	prev := global
	t.Cleanup(func() { global = prev })

	dir := t.TempDir()
	global.stateDir = dir
	global.blobCacheDir = filepath.Join(dir, "blobs")
	global.blobCacheMaxBytes = 1 << 20
	global.credFile = filepath.Join(dir, "cred.json")

	artifactsDir := filepath.Join(dir, "artifacts")
	require.NoError(t, os.MkdirAll(filepath.Join(artifactsDir, "blobs/sha256"), 0o750))

	layerData := []byte("ckpt-layer-data")
	layerDesc := oci.Descriptor{
		MediaType: ocitemplate.OverlayBDLayerMediaType,
		Digest:    digest.FromBytes(layerData),
		Size:      int64(len(layerData)),
	}
	require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "blobs/sha256", layerDesc.Digest.Encoded()), layerData, 0o600))

	cfgDesc := oci.Descriptor{MediaType: oci.MediaTypeImageConfig, Digest: digest.FromString("{}"), Size: 2}
	rootManifest, err := json.Marshal(oci.Manifest{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: oci.MediaTypeImageManifest,
		Config:    cfgDesc,
		Layers:    []oci.Descriptor{layerDesc},
	})
	require.NoError(t, err)
	snapManifest, err := json.Marshal(oci.Manifest{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: oci.MediaTypeImageManifest,
		Config:    cfgDesc,
		Layers:    []oci.Descriptor{layerDesc},
	})
	require.NoError(t, err)

	repo := "registry.example.com/checkpoints/live"
	rootRef := repo + "@" + digest.FromBytes(rootManifest).String()
	snapRef := repo + "@" + digest.FromBytes(snapManifest).String()
	meta, err := json.Marshal(map[string]any{
		"oci": map[string]any{
			"rootfs":    rootRef,
			"snapfiles": snapRef,
		},
	})
	require.NoError(t, err)

	published := &ocitemplate.PublishedCheckpoint{
		Reference: ocitemplate.Prefix + snapRef,
		Metadata:  meta,
		Manifests: map[string]json.RawMessage{
			rootRef: rootManifest,
			snapRef: snapManifest,
		},
	}
	cfg := dockerConfig{
		Auths: map[string]authEntry{
			repo: {Auth: base64.StdEncoding.EncodeToString([]byte("ckpt-reader:ckpt-pass"))},
		},
	}
	require.NoError(t, cacheCheckpoint(context.Background(), published, cfg, artifactsDir))

	merged, err := readCredentials(global.credFile)
	require.NoError(t, err)
	entry, ok := merged.Auths[repo]
	require.True(t, ok)
	require.Equal(t, base64.StdEncoding.EncodeToString([]byte("ckpt-reader:ckpt-pass")), entry.Auth)
}
