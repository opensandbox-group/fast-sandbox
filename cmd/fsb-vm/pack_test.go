package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"oras.land/oras-go/v2/registry/remote/retry"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/ocitemplate"
)

func stubFakeMountBarriers(t *testing.T) {
	t.Helper()
	if runtime.GOOS == "linux" {
		return
	}
	prevSync := syncFilesystemChecked
	prevWait := waitDeviceReleased
	syncFilesystemChecked = func(string) error { return nil }
	waitDeviceReleased = func(context.Context, string) error { return nil }
	t.Cleanup(func() {
		syncFilesystemChecked = prevSync
		waitDeviceReleased = prevWait
	})
}

func packCapturedBundle(ctx context.Context, bundle, outputName string, maxLayers, squashLayers int, rootfsOnly bool) error {
	return packCapturedBundleWithInputs(ctx, bundle, outputName, maxLayers, squashLayers, rootfsOnly, packInputOverrides{})
}

func validatePackBundleMode(bundle string, rootfsOnly bool) ([]byte, *ocitemplate.RootfsUpper, error) {
	return validatePackBundleModeWithInputs(bundle, rootfsOnly, packInputOverrides{})
}

func TestPackRejectsTruncatedCheckpointBeforeKernelResources(t *testing.T) {
	dir := t.TempDir()
	metadata := testVMManifest()
	raw, err := json.Marshal(metadata)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest.json"), raw, 0600))
	for _, file := range []string{"rootfs.ext4", "memory.snap", "vmstate.snap"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, file), []byte("short"), 0600))
	}
	err = packCheckpoint(context.Background(), dir, "snapshot:test", defaultMaxRootfsLayers, defaultSquashLayers)
	require.Error(t, err)
	require.Contains(t, err.Error(), "does not match machine metadata")
}

func TestPackedPairPreservesRootfsParentLayers(t *testing.T) {
	for _, baseLayers := range []int{0, 5} {
		t.Run(fmt.Sprintf("base=%d", baseLayers), func(t *testing.T) {
			layout, _, err := createStagedArtifactLayout(t.TempDir(), "incremental")
			require.NoError(t, err)
			parent := ocispec.Descriptor{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("parent"), Size: 100}
			delta := ocispec.Descriptor{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("delta"), Size: 20}
			snap := ocispec.Descriptor{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("memory"), Size: 50}
			names, err := parseOutput("snapshot:test")
			require.NoError(t, err)
			_, err = writeTemplatePair(layout, names, []ocispec.Descriptor{parent, delta}, snap, "checkpoint", nil, baseLayers)
			require.NoError(t, err)
			var index layoutIndex
			raw, err := os.ReadFile(filepath.Join(layout.root, "manifest/index.json"))
			require.NoError(t, err)
			require.NoError(t, json.Unmarshal(raw, &index))
			require.Len(t, index.Images, 2)
			raw, err = os.ReadFile(layout.manifestPath(index.Images[0].ManifestFile))
			require.NoError(t, err)
			var manifest ocispec.Manifest
			require.NoError(t, json.Unmarshal(raw, &manifest))
			require.Equal(t, []ocispec.Descriptor{parent, delta}, manifest.Layers)
			if baseLayers > 0 {
				require.Equal(t, strconv.Itoa(baseLayers), manifest.Annotations[ocitemplate.AnnotationRootfsBaseLayers])
			} else {
				require.NotContains(t, manifest.Annotations, ocitemplate.AnnotationRootfsBaseLayers)
			}
			raw, err = os.ReadFile(layout.manifestPath(index.Images[1].ManifestFile))
			require.NoError(t, err)
			var snapfilesManifest ocispec.Manifest
			require.NoError(t, json.Unmarshal(raw, &snapfilesManifest))
			require.NotContains(t, snapfilesManifest.Annotations, ocitemplate.AnnotationRootfsBaseLayers, "only the rootfs manifest carries the base boundary")
		})
	}
}

func TestRecoverPackReleasesOnlyOwnedDeviceBeforeRemovingFiles(t *testing.T) {
	for _, failure := range []string{"", "unmount", "list", "detach", "outside", "symlink"} {
		t.Run(failure, func(t *testing.T) {
			previous := global
			t.Cleanup(func() { global = previous })
			bundle := t.TempDir()
			global.buildWorkDir = filepath.Join(bundle, "pack-work")
			require.NoError(t, os.MkdirAll(global.buildWorkDir, 0750))
			work, err := os.MkdirTemp(global.buildWorkDir, "snapshot_test-")
			require.NoError(t, err)
			resolvedWork, err := filepath.EvalSymlinks(work)
			require.NoError(t, err)
			config := filepath.Join(work, snapfilesConfigName)
			require.NoError(t, os.WriteFile(config, []byte("backing-files"), 0600))
			marker := filepath.Join(bundle, packActiveMarker)
			markerWork := work
			if failure == "outside" {
				markerWork = t.TempDir()
			}
			if failure == "symlink" {
				markerWork = filepath.Join(global.buildWorkDir, "snapshot_link")
				require.NoError(t, os.Symlink(t.TempDir(), markerWork))
			}
			require.NoError(t, writePackResources(marker, markerWork, packPhaseAttached))
			devices := &fakeReleaser{devices: []ublkdDevice{{DevID: 1, Config: config}, {DevID: 2, Config: filepath.Join(bundle, "another.config")}}, delErr: map[int]error{}}
			if failure == "list" {
				devices.listErr = errors.New("list failed")
			}
			if failure == "detach" {
				devices.delErr[1] = errors.New("detach failed")
			}
			unmounted := false
			err = recoverPack(context.Background(), bundle, devices, func(path string) error {
				require.Equal(t, filepath.Join(resolvedWork, "mnt-snapfiles"), path)
				require.FileExists(t, config)
				require.Empty(t, devices.deleted)
				unmounted = true
				if failure == "unmount" {
					return errors.New("unmount failed")
				}
				return nil
			})
			if failure != "" {
				require.Error(t, err)
				require.FileExists(t, marker)
				require.FileExists(t, config)
				require.Empty(t, devices.deleted)
			} else {
				require.NoError(t, err)
				require.True(t, unmounted)
				require.Equal(t, []int{1}, devices.deleted)
				require.NoDirExists(t, work)
				require.NoFileExists(t, marker)
				require.NoError(t, recoverPack(context.Background(), bundle, devices, func(string) error { t.Fatal("already recovered"); return nil }))
			}
		})
	}
}

func TestPackRecoveryRefusesActivePack(t *testing.T) {
	previous := global
	t.Cleanup(func() { global = previous })
	global.stateDir = t.TempDir()
	bundle := t.TempDir()
	release, err := lockPackBundle(bundle)
	require.NoError(t, err)
	_, err = lockPackBundle(bundle)
	require.ErrorIs(t, err, errBusy)
	release()
	release, err = lockPackBundle(bundle)
	require.NoError(t, err)
	release()
}

func TestRecoverPackKeepsUncertainAddBackingFiles(t *testing.T) {
	for _, phase := range []string{"prepared", "adding", "attached", "released"} {
		t.Run(phase, func(t *testing.T) {
			previous := global
			t.Cleanup(func() { global = previous })
			bundle := t.TempDir()
			global.buildWorkDir = filepath.Join(bundle, "pack-work")
			work := filepath.Join(global.buildWorkDir, "snapshot_test-work")
			require.NoError(t, os.MkdirAll(work, 0750))
			marker := filepath.Join(bundle, packActiveMarker)
			require.NoError(t, writePackResources(marker, work, phase))
			err := recoverPack(context.Background(), bundle, &fakeReleaser{}, func(string) error { return nil })
			if phase == "adding" {
				require.ErrorContains(t, err, "may still be in flight")
				require.DirExists(t, work)
				require.FileExists(t, marker)
			} else {
				require.NoError(t, err)
				require.NoDirExists(t, work)
				require.NoFileExists(t, marker)
			}
		})
	}
}

func TestValidatePackBundlePreservesMetadataAndChecksMachine(t *testing.T) {
	for _, mode := range []string{"valid", "invalid-cpu", "invalid-drive", "short-memory", "short-rootfs"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			machine := testVMManifest()
			if mode == "invalid-cpu" {
				machine.Machine.VCPUCount = 0
			}
			if mode == "invalid-drive" {
				machine.Machine.RootfsDrivePath = "/unrelated"
			}
			raw, err := json.Marshal(machine)
			require.NoError(t, err)
			var document map[string]any
			require.NoError(t, json.Unmarshal(raw, &document))
			document["checkpointExtension"] = map[string]string{"keep": "opaque metadata"}
			raw, err = json.MarshalIndent(document, "", "  ")
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest.json"), raw, 0600))
			for _, name := range []string{"rootfs.ext4", "memory.snap", "vmstate.snap"} {
				file, err := os.Create(filepath.Join(dir, name))
				require.NoError(t, err)
				size := int64(1)
				if name == "rootfs.ext4" || name == "memory.snap" {
					size = 1 << 20
				}
				if (mode == "short-memory" && name == "memory.snap") || (mode == "short-rootfs" && name == "rootfs.ext4") {
					size--
				}
				require.NoError(t, file.Truncate(size))
				require.NoError(t, file.Close())
			}
			metadata, upper, err := validatePackBundle(dir)
			if mode == "valid" {
				require.NoError(t, err)
				require.Equal(t, raw, metadata)
				require.Nil(t, upper)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestPackSnapshotExtrasPreservesOpaqueState(t *testing.T) {
	bundle := t.TempDir()
	payloads := map[string]string{
		"policy.json": `{"v":1,"incarnation":"source","revision":7,"policy":{"defaultAction":"deny"}}`,
		"vault.json":  `{"opaque":"encrypted record"}`,
	}
	for name, content := range payloads {
		require.NoError(t, os.WriteFile(filepath.Join(bundle, name), []byte(content), 0600))
	}
	extras, err := packSnapshotExtras(bundle)
	require.NoError(t, err)
	require.Len(t, extras, len(payloads))
	// The exact exported records are packaged, without converting policy into bindings.
	for name, want := range payloads {
		raw, err := os.ReadFile(extras[name])
		require.NoError(t, err)
		require.Equal(t, want, string(raw))
	}
	for _, name := range []string{"policy.json", "vault.json"} {
		require.NoError(t, os.Remove(filepath.Join(bundle, name)))
	}
	extras, err = packSnapshotExtras(bundle)
	require.NoError(t, err)
	require.Equal(t, map[string]string{}, extras, "older stateless bundles remain packable")
}

func TestPackSnapshotExtrasRejectsUnreadableState(t *testing.T) {
	for _, name := range []string{"policy.json", "vault.json"} {
		t.Run(name, func(t *testing.T) {
			bundle := t.TempDir()
			require.NoError(t, os.Symlink(name, filepath.Join(bundle, name)))
			_, err := packSnapshotExtras(bundle)
			require.ErrorContains(t, err, name, "a state-file stat failure must not silently publish a stateless snapshot")
		})
	}
}

func TestReleasedPackMissingWorkIsIdempotentButOtherPhasesAreRetained(t *testing.T) {
	for _, mode := range []string{"released", "adding", "attached", "prepared", "outside", "dangling-link"} {
		t.Run(mode, func(t *testing.T) {
			previous := global
			t.Cleanup(func() { global = previous })
			bundle := t.TempDir()
			global.buildWorkDir = t.TempDir()
			work := filepath.Join(global.buildWorkDir, "snapshot_missing")
			phase := mode
			if mode == "outside" || mode == "dangling-link" {
				phase = packPhaseReleased
			}
			if mode == "outside" {
				work = filepath.Join(t.TempDir(), "snapshot_missing")
			}
			if mode == "dangling-link" {
				require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "missing"), work))
			}
			marker := filepath.Join(bundle, packActiveMarker)
			require.NoError(t, writePackResources(marker, work, phase))
			err := recoverPack(context.Background(), bundle, &fakeReleaser{}, func(string) error { t.Fatal("must not unmount absent work"); return nil })
			if mode == "released" {
				require.NoError(t, err)
				require.NoFileExists(t, marker)
				require.NoError(t, recoverPack(context.Background(), bundle, &fakeReleaser{}, nil))
			} else {
				require.Error(t, err)
				require.FileExists(t, marker)
			}
		})
	}
}

func TestPackRecoveryRejectsInvalidStateBeforeCleanup(t *testing.T) {
	for _, mode := range []string{"invalid-json", "missing-phase"} {
		t.Run(mode, func(t *testing.T) {
			previous := global
			t.Cleanup(func() { global = previous })
			global.buildWorkDir = t.TempDir()
			work := filepath.Join(global.buildWorkDir, "snapshot_test")
			require.NoError(t, os.MkdirAll(work, 0750))
			marker := filepath.Join(t.TempDir(), packActiveMarker)
			raw := `{"work":` + strconv.Quote(work) + `}`
			if mode == "invalid-json" {
				raw += "invalid"
			}
			require.NoError(t, os.WriteFile(marker, []byte(raw), 0600))
			err := recoverPack(context.Background(), filepath.Dir(marker), nil, func(string) error {
				t.Fatal("invalid state must not start cleanup")
				return nil
			})
			require.Error(t, err)
			require.DirExists(t, work)
			require.FileExists(t, marker)
		})
	}
}

type fenceTransport func(*http.Request) (*http.Response, error)

func (f fenceTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func fenceReply(code int, body string) *http.Response {
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}
}

func TestPackRecoveryFencesLateAddBeforeReleasingFiles(t *testing.T) {
	for _, mode := range []string{"never-sent", "late-add", "disconnect", "unknown-reply", "timeout"} {
		t.Run(mode, func(t *testing.T) {
			previous := global
			t.Cleanup(func() { global = previous })
			global.buildWorkDir = t.TempDir()
			bundle := t.TempDir()
			work := filepath.Join(global.buildWorkDir, "snapshot_test")
			require.NoError(t, os.MkdirAll(work, 0750))
			config := filepath.Join(work, snapfilesConfigName)
			require.NoError(t, os.WriteFile(config, []byte(`{"valid":"original"}`), 0600))
			backing := filepath.Join(work, "backing")
			require.NoError(t, os.WriteFile(backing, []byte("must retain until Del"), 0600))
			marker := filepath.Join(bundle, packActiveMarker)
			require.NoError(t, writePackResources(marker, work, packPhaseAdding))
			calls, deleted := 0, false
			c := &ublkdClient{httpClient: &http.Client{Transport: fenceTransport(func(req *http.Request) (*http.Response, error) {
				require.FileExists(t, backing)
				switch req.URL.Path {
				case "/v1/add":
					var input map[string]string
					require.NoError(t, json.NewDecoder(req.Body).Decode(&input))
					require.Equal(t, config, input["config"])
					raw, err := os.ReadFile(config)
					require.NoError(t, err)
					require.False(t, json.Valid(raw), "future Adds must be disabled first")
					calls++
					if mode == "disconnect" {
						return nil, errors.New("lost response")
					}
					if mode == "unknown-reply" {
						return fenceReply(500, `{"error":"unrecognized daemon"}`), nil
					}
					if mode == "timeout" {
						<-req.Context().Done()
						return nil, req.Context().Err()
					}
					if mode == "late-add" && calls == 1 {
						return fenceReply(409, `{"error":"an add of this image is already in progress"}`), nil
					}
					return fenceReply(500, `{"error":"device failed to start (see daemon log)"}`), nil
				case "/v1/list":
					require.Greater(t, calls, 0, "List alone cannot fence an Add")
					if mode == "late-add" && !deleted {
						return fenceReply(200, `{"ok":true,"devices":[{"dev_id":42,"config":`+strconv.Quote(config)+`}]}`), nil
					}
					return fenceReply(200, `{"ok":true,"devices":[]}`), nil
				case "/v1/del", "/v1/release":
					var input map[string]int
					require.NoError(t, json.NewDecoder(req.Body).Decode(&input))
					require.Equal(t, 42, input["dev_id"])
					deleted = true
					return fenceReply(200, `{"ok":true}`), nil
				default:
					t.Fatal(req.URL.Path)
					return nil, nil
				}
			})}}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if mode == "timeout" {
				ctx, cancel = context.WithTimeout(context.Background(), 10*time.Millisecond)
				defer cancel()
			}
			err := recoverPack(ctx, bundle, c, func(string) error { return nil })
			if mode == "never-sent" || mode == "late-add" {
				require.NoError(t, err)
				require.NoDirExists(t, work)
				require.NoFileExists(t, marker)
				if mode == "late-add" {
					require.True(t, deleted)
					require.Equal(t, 2, calls)
				}
			} else {
				require.Error(t, err)
				require.FileExists(t, backing)
				require.FileExists(t, marker)
			}
		})
	}
}

// squashTestStubs installs commit/merge stubs: every commit is dirty, the
// merge validates the packaged tool's argument shape and concatenates the
// layer files named by the merge config into the output.
func squashTestStubs(t *testing.T, dir string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "overlaybd-commit"), []byte("#!/bin/sh\neval \"out=\\${$#}\"\nhead -c 128 /dev/urandom > \"$out\"\n"), 0755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "overlaybd-merge"), []byte(`#!/bin/sh
if [ "$#" -ne 2 ] || [ ! -f "$1" ]; then
  echo "usage: overlaybd-merge <config> <out>" >&2
  exit 2
fi
: > "$2"
for layer in $(grep -o '"file":"[^"]*"' "$1" | sed 's/^"file":"//;s/"$//'); do
  cat "$layer" >> "$2" || exit 1
done
`), 0755))
}

func squashTestUpper(layers []ocispec.Descriptor) *ocitemplate.RootfsUpper {
	return &ocitemplate.RootfsUpper{
		Repository:       "127.0.0.1:1/sandbox",
		VirtualSizeBytes: 1 << 30,
		Lowers:           layers,
	}
}

// chainEnv reads FSB_CHAIN_* overrides for the verify script.
func chainEnv(maxLayers, squashCount, cycles int) (int, int, int) {
	for _, entry := range []struct {
		name string
		out  *int
	}{{"FSB_CHAIN_CYCLES", &cycles}, {"FSB_CHAIN_MAX_LAYERS", &maxLayers}, {"FSB_CHAIN_SQUASH_LAYERS", &squashCount}} {
		if raw := os.Getenv(entry.name); raw != "" {
			value, err := strconv.Atoi(raw)
			if err == nil && value > 0 {
				*entry.out = value
			}
		}
	}
	return maxLayers, squashCount, cycles
}

// TestPackRootfsSquashBoundsChainGrowth simulates pause cycles through the
// real packRootfs path: one dirty layer per cycle, blobs carried across
// cycles. The chain must never exceed maxRootfsLayers.
func TestPackRootfsSquashBoundsChainGrowth(t *testing.T) {
	maxLayers, squashCount, cycles := chainEnv(8, 4, 30)
	previous := global
	t.Cleanup(func() { global = previous })
	dir := t.TempDir()
	squashTestStubs(t, dir)
	global.overlaybdCommit = filepath.Join(dir, "overlaybd-commit")
	global.overlaybdMerge = filepath.Join(dir, "overlaybd-merge")
	global.overlaybdServiceConfig = filepath.Join(t.TempDir(), "overlaybd.json")

	ctx := context.Background()
	blobs := map[digest.Digest][]byte{}
	var chain []ocispec.Descriptor
	squashes := 0
	for cycle := 0; cycle < cycles; cycle++ {
		layout, _, err := createStagedArtifactLayout(t.TempDir(), fmt.Sprintf("cycle-%d", cycle))
		require.NoError(t, err)
		require.NoError(t, os.MkdirAll(layout.blobDir(), 0o750))
		for _, layer := range chain {
			data, ok := blobs[layer.Digest]
			require.True(t, ok, "cycle %d: inherited blob %s must be materializable", cycle, layer.Digest)
			require.NoError(t, os.WriteFile(layout.blobPath(layer.Digest), data, 0o640))
		}
		bundle := t.TempDir()
		for _, name := range []string{ocitemplate.UpperDataName, ocitemplate.UpperIndexName} {
			require.NoError(t, os.WriteFile(filepath.Join(bundle, name), []byte("cycle payload"), 0600))
		}
		layers, err := packRootfsAndSquash(ctx, bundle, t.TempDir(), layout, squashTestUpper(chain), maxLayers, squashCount)
		require.NoError(t, err)
		require.LessOrEqual(t, len(layers), maxLayers, "cycle %d exceeds the layer bound", cycle)
		if chain != nil && len(chain)+1 >= maxLayers && len(layers) == len(chain)-squashCount+2 {
			squashes++
			require.Equal(t, chain[:len(chain)+1-squashCount], layers[:len(layers)-1], "squash must keep the bottom layers")
		}
		for _, layer := range layers {
			if _, ok := blobs[layer.Digest]; !ok {
				data, err := os.ReadFile(layout.blobPath(layer.Digest))
				require.NoError(t, err)
				require.NotEmpty(t, data, "cycle %d: merged layer %s must retain data", cycle, layer.Digest)
				blobs[layer.Digest] = data
			}
		}
		t.Logf("CHAIN cycle=%d layers=%d", cycle+1, len(layers))
		chain = layers
	}
	require.GreaterOrEqual(t, chain[len(chain)-1].Size, int64(0))
	require.Greater(t, squashes, 0, "the cap must trigger squashes")
}

// TestPackRootfsSquashFallsBackOnMergeFailure publishes the un-squashed
// chain when the merge tool is unavailable.
func TestPackRootfsSquashFallsBackOnMergeFailure(t *testing.T) {
	previous := global
	t.Cleanup(func() { global = previous })
	dir := t.TempDir()
	squashTestStubs(t, dir)
	global.overlaybdCommit = filepath.Join(dir, "overlaybd-commit")
	global.overlaybdMerge = filepath.Join(dir, "missing-merge")
	global.overlaybdServiceConfig = filepath.Join(t.TempDir(), "overlaybd.json")

	chain := []ocispec.Descriptor{
		{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("l1"), Size: 4},
		{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("l2"), Size: 4},
	}
	layout, _, err := createStagedArtifactLayout(t.TempDir(), "fallback")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(layout.blobDir(), 0o750))
	for _, layer := range chain {
		require.NoError(t, os.WriteFile(layout.blobPath(layer.Digest), []byte("data"), 0o640))
	}
	bundle := t.TempDir()
	for _, name := range []string{ocitemplate.UpperDataName, ocitemplate.UpperIndexName} {
		require.NoError(t, os.WriteFile(filepath.Join(bundle, name), []byte("payload"), 0600))
	}
	layers, err := packRootfsAndSquash(context.Background(), bundle, t.TempDir(), layout, squashTestUpper(chain), 3, 2)
	require.NoError(t, err)
	require.Len(t, layers, len(chain)+1, "un-squashed chain is published when merge fails")
}

// TestPackRootfsSquashPreservesBaseLayers clamps the merge tail above the
// inherited template base boundary and drops the blobs the merge absorbed.
func TestPackRootfsSquashPreservesBaseLayers(t *testing.T) {
	previous := global
	t.Cleanup(func() { global = previous })
	dir := t.TempDir()
	squashTestStubs(t, dir)
	global.overlaybdCommit = filepath.Join(dir, "overlaybd-commit")
	global.overlaybdMerge = filepath.Join(dir, "overlaybd-merge")
	global.overlaybdServiceConfig = filepath.Join(t.TempDir(), "overlaybd.json")

	base := []ocispec.Descriptor{
		{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("base0"), Size: 4},
		{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("base1"), Size: 4},
		{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("base2"), Size: 4},
	}
	checkpointLayers := []ocispec.Descriptor{
		{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("delta0"), Size: 4},
		{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("delta1"), Size: 4},
	}
	chain := append(append([]ocispec.Descriptor{}, base...), checkpointLayers...)
	layout, _, err := createStagedArtifactLayout(t.TempDir(), "bounded-base")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(layout.blobDir(), 0o750))
	for _, layer := range chain {
		// Blob contents are irrelevant to the merge stub, but sizes must match the descriptors.
		require.NoError(t, os.WriteFile(layout.blobPath(layer.Digest), []byte("data"), 0o640))
	}
	upper := squashTestUpper(chain)
	upper.BaseLayers = len(base)
	bundle := t.TempDir()
	for _, name := range []string{ocitemplate.UpperDataName, ocitemplate.UpperIndexName} {
		require.NoError(t, os.WriteFile(filepath.Join(bundle, name), []byte("payload"), 0600))
	}
	// 5 inherited layers + the new root reach the bound of 6; the positional
	// tail of 4 would reach into the base, the clamp keeps it to 3.
	layers, err := packRootfsAndSquash(context.Background(), bundle, t.TempDir(), layout, upper, 6, 4)
	require.NoError(t, err)
	require.Len(t, layers, len(base)+1)
	require.Equal(t, base, layers[:len(base)], "template base layers must survive untouched")
	for _, layer := range base {
		require.FileExists(t, layout.blobPath(layer.Digest), "base blobs stay in the store")
	}
	for _, layer := range checkpointLayers {
		require.NoFileExists(t, layout.blobPath(layer.Digest), "absorbed checkpoint blobs are cleaned up")
	}
	// The merged layer must be derived from the input layers: the stub
	// concatenates the files named by the merge config, bottom-first, so the
	// output is both checkpoint deltas followed by the committed root layer.
	merged, err := os.ReadFile(layout.blobPath(layers[len(layers)-1].Digest))
	require.NoError(t, err)
	require.Len(t, merged, 2*len("data")+128, "the merge must consume every tail layer")
	require.Equal(t, "datadata", string(merged[:2*len("data")]), "tail layers merge bottom-first")
}

// TestPackRootfsSquashRecoversOvershootChain collapses a chain that already
// exceeds the bound (after prior squash misses) back under it in one pack.
func TestPackRootfsSquashRecoversOvershootChain(t *testing.T) {
	maxLayers, squashCount := 24, 16
	previous := global
	t.Cleanup(func() { global = previous })
	dir := t.TempDir()
	squashTestStubs(t, dir)
	global.overlaybdCommit = filepath.Join(dir, "overlaybd-commit")
	global.overlaybdMerge = filepath.Join(dir, "overlaybd-merge")
	global.overlaybdServiceConfig = filepath.Join(t.TempDir(), "overlaybd.json")

	chain := make([]ocispec.Descriptor, 0, 40)
	for index := 0; index < 40; index++ {
		chain = append(chain, ocispec.Descriptor{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString(fmt.Sprintf("overshoot-%d", index)), Size: 4})
	}
	layout, _, err := createStagedArtifactLayout(t.TempDir(), "overshoot")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(layout.blobDir(), 0o750))
	for _, layer := range chain {
		require.NoError(t, os.WriteFile(layout.blobPath(layer.Digest), []byte("data"), 0o640))
	}
	bundle := t.TempDir()
	for _, name := range []string{ocitemplate.UpperDataName, ocitemplate.UpperIndexName} {
		require.NoError(t, os.WriteFile(filepath.Join(bundle, name), []byte("payload"), 0600))
	}
	layers, err := packRootfsAndSquash(context.Background(), bundle, t.TempDir(), layout, squashTestUpper(chain), maxLayers, squashCount)
	require.NoError(t, err)
	// 40 inherited + the new root: 41 -> 26 -> 11, below the bound in one pack.
	require.Less(t, len(layers), maxLayers)
	require.Equal(t, 11, len(layers))
	require.Equal(t, chain[:10], layers[:10], "repeated squashes keep the surviving bottom layers")
	// Only the surviving chain's blobs remain in the store.
	kept := map[digest.Digest]bool{}
	for _, layer := range layers {
		kept[layer.Digest] = true
	}
	entries, err := os.ReadDir(layout.blobDir())
	require.NoError(t, err)
	require.Len(t, entries, len(layers), "absorbed blobs are cleaned up")
	for _, entry := range entries {
		require.Regexp(t, `^[0-9a-f]{64}$`, entry.Name())
	}
}

func packCheckpoint(ctx context.Context, bundle, outputName string, maxLayers, squashLayers int) error {
	return packCapturedBundle(ctx, bundle, outputName, maxLayers, squashLayers, false)
}

func validatePackBundle(bundle string) ([]byte, *ocitemplate.RootfsUpper, error) {
	return validatePackBundleMode(bundle, false)
}

func TestRootfsOnlyPackBoundary(t *testing.T) {
	for _, scenario := range []string{"valid", "wrong-mode", "memory.snap", "vmstate.snap", "vault.json", "policy.json", "missing-upper", "checkpoint", "missing-cmdline", "unknown-mode"} {
		t.Run(scenario, func(t *testing.T) {
			dir := t.TempDir()
			m := testVMManifest()
			m.Platform = &artifacts.VMPlatform{SnapshotMode: "rootfsOnly"}
			m.Kernel.Cmdline = "console=ttyS0 root=/dev/vda rw init=/init"
			if scenario == "checkpoint" {
				m.Platform.Checkpoint = &artifacts.CheckpointOwner{SandboxUID: "uid", Namespace: "ns"}
			}
			if scenario == "missing-cmdline" {
				m.Kernel.Cmdline = ""
			}
			if scenario == "unknown-mode" {
				m.Platform.SnapshotMode = "typo"
			}
			raw, err := json.Marshal(m)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest.json"), raw, 0600))
			u := ocitemplate.RootfsUpper{Repository: "example.com/test/rootfs", VirtualSizeBytes: 1 << 20, Lowers: []oci.Descriptor{{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("parent"), Size: 100}}}
			raw, err = json.Marshal(u)
			require.NoError(t, err)
			if scenario != "missing-upper" {
				require.NoError(t, os.WriteFile(filepath.Join(dir, ocitemplate.RootfsUpperName), raw, 0600))
			}
			for _, name := range []string{ocitemplate.UpperDataName, ocitemplate.UpperIndexName} {
				require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("upper"), 0600))
			}
			if scenario == "memory.snap" || scenario == "vmstate.snap" || scenario == "vault.json" || scenario == "policy.json" {
				require.NoError(t, os.WriteFile(filepath.Join(dir, scenario), nil, 0600))
			}
			_, _, err = validatePackBundleMode(dir, scenario != "wrong-mode")
			if scenario == "valid" || scenario == "vault.json" || scenario == "policy.json" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestPackRootfsOnlyProducesSingleImageWithoutUblkd(t *testing.T) {
	previous := global
	t.Cleanup(func() { global = previous })
	dir := t.TempDir()
	squashTestStubs(t, dir)
	global.overlaybdCommit = filepath.Join(dir, "overlaybd-commit")
	global.buildWorkDir = filepath.Join(dir, "work")
	global.buildOutputDir = filepath.Join(dir, "output")
	global.ublkdSocket = filepath.Join(dir, "missing-ublkd.sock")

	bundle := filepath.Join(dir, "bundle")
	require.NoError(t, os.Mkdir(bundle, 0o700))
	policy := []byte(`{"v":1,"policy":{"defaultAction":"deny"}}`)
	require.NoError(t, os.WriteFile(filepath.Join(bundle, "policy.json"), policy, 0o600))
	m := testVMManifest()
	m.Platform = &artifacts.VMPlatform{
		SnapshotMode: "rootfsOnly",
		StateFiles: map[string]artifacts.ManifestFile{
			"policy.json": {SHA256: digest.FromBytes(policy).Encoded(), SizeBytes: int64(len(policy))},
		},
	}
	m.Kernel.Cmdline = "console=ttyS0 root=/dev/vda rw init=/init"
	rawManifest, err := json.Marshal(m)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(bundle, "manifest.json"), rawManifest, 0o600))
	upper := ocitemplate.RootfsUpper{
		Repository:       "example.com/test/rootfs",
		VirtualSizeBytes: 1 << 20,
		BaseLayers:       1,
		Lowers:           []oci.Descriptor{{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("parent"), Size: 100}},
	}
	rawUpper, err := json.Marshal(upper)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(bundle, ocitemplate.RootfsUpperName), rawUpper, 0o600))
	for _, name := range []string{ocitemplate.UpperDataName, ocitemplate.UpperIndexName} {
		require.NoError(t, os.WriteFile(filepath.Join(bundle, name), []byte("upper"), 0o600))
	}

	cmd := newPackCommand()
	cmd.SetArgs([]string{"--bundle-dir", bundle, "--output", "rootfs:single", "--rootfs-only"})
	require.NoError(t, cmd.ExecuteContext(t.Context()))

	staged := filepath.Join(global.buildOutputDir, "rootfs_single")
	rawIndex, err := os.ReadFile(filepath.Join(staged, "manifest", "index.json"))
	require.NoError(t, err)
	var index layoutIndex
	require.NoError(t, json.Unmarshal(rawIndex, &index))
	require.Len(t, index.Images, 1)
	require.True(t, strings.HasSuffix(index.Images[0].Name, "_rootfs"))

	rawImageManifest, err := os.ReadFile(filepath.Join(staged, "manifest", index.Images[0].ManifestFile))
	require.NoError(t, err)
	var manifest ocispec.Manifest
	require.NoError(t, json.Unmarshal(rawImageManifest, &manifest))
	require.Equal(t, ocitemplate.RootfsMetadataVersion, manifest.Annotations[ocitemplate.AnnotationRootfsMetadata])
	require.Equal(t, "1", manifest.Annotations[ocitemplate.AnnotationRootfsBaseLayers])
	require.Len(t, manifest.Layers, 2)
	require.FileExists(t, filepath.Join(staged, "blobs", "sha256", manifest.Config.Digest.Encoded()))
}

func TestCheckSquashCapacityIncludesRemoteInputsAndMergeOutput(t *testing.T) {
	layout, _, err := createStagedArtifactLayout(t.TempDir(), "capacity")
	require.NoError(t, err)
	// An impossible descriptor must be rejected before a registry fetch.
	_, err = os.Stat(layout.root)
	require.NoError(t, err)
	layer := ocispec.Descriptor{Digest: digest.FromString("remote"), Size: int64(1) << 62}
	_, err = checkSquashCapacity(layout, []ocispec.Descriptor{layer}, 1<<30)
	require.Error(t, err)
}

func packRootfsAndSquash(ctx context.Context, bundle, work string, layout artifactLayout, upper *ocitemplate.RootfsUpper, maxLayers, squashLayers int) ([]ocispec.Descriptor, error) {
	layers, err := packRootfs(ctx, bundle, work, layout, upper)
	if err != nil {
		return nil, err
	}
	return squashRootfsTail(ctx, layout, layers, upper, maxLayers, squashLayers)
}

func TestSquashBudgetSkipsBeforeRemoteFetch(t *testing.T) {
	layout, upper := squashFetchFixture(t)
	var gets atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gets.Add(1)
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)
	upper.Repository = strings.TrimPrefix(server.URL, "http://") + "/layers"
	layers := []ocispec.Descriptor{{Digest: digest.FromString("base"), Size: 10}, {Digest: digest.FromString("remote"), Size: 10}, {Digest: digest.FromString("local"), Size: 10}}
	require.NoError(t, os.WriteFile(layout.blobPath(layers[2].Digest), []byte("0123456789"), 0600))
	upper.VirtualSizeBytes = 1 << 30
	free := int64(2*(1<<30+1<<27) + 64<<20 + 10)
	squashAvailableBytes = func(string) (int64, error) { return free, nil }
	missing, err := checkSquashCapacity(layout, append(layers[1:], layers[1]), upper.VirtualSizeBytes)
	require.NoError(t, err)
	require.Equal(t, []squashInput{{desc: layers[1]}}, missing)
	free--
	called := false
	_, err = squashOnce(t.Context(), layout, layers, upper, func() (ocitemplate.CredentialFunc, error) { called = true; return nil, errors.New("must not fetch") }, 2, "rootfs")
	require.ErrorContains(t, err, "insufficient space")
	require.False(t, called)
	got, err := squashRootfsTail(t.Context(), layout, layers, upper, 3, 2)
	require.NoError(t, err)
	require.Equal(t, layers, got)
	require.Zero(t, gets.Load())
	_, err = checkSquashCapacity(layout, layers, math.MaxInt64)
	require.Error(t, err)
}

func squashFetchFixture(t *testing.T) (artifactLayout, *ocitemplate.RootfsUpper) {
	t.Helper()
	previous, previousSpace, previousClient := global, squashAvailableBytes, retry.DefaultClient
	t.Cleanup(func() { global, squashAvailableBytes, retry.DefaultClient = previous, previousSpace, previousClient })
	squashAvailableBytes = func(string) (int64, error) { return math.MaxInt64, nil }
	dir := t.TempDir()
	global.plainHTTP = true
	global.credFile = filepath.Join(dir, "cred.json")
	require.NoError(t, os.WriteFile(global.credFile, []byte(`{"auths":{}}`), 0600))
	global.blobCacheDir = filepath.Join(dir, "cache")
	global.blobCacheMaxBytes = 1 << 20
	global.overlaybdServiceConfig = filepath.Join(dir, "service.json")
	layout, _, err := createStagedArtifactLayout(dir, "squash")
	require.NoError(t, err)
	return layout, &ocitemplate.RootfsUpper{VirtualSizeBytes: 1 << 20, BaseLayers: 1, Repository: "registry.example/layers"}
}

func squashTestLayer(payload string) ocispec.Descriptor {
	return ocispec.Descriptor{Digest: digest.FromString(payload), Size: int64(len(payload)), MediaType: ocitemplate.OverlayBDLayerMediaType}
}

func TestSquashDownloadsUniqueBlobsAndMergesInChainOrder(t *testing.T) {
	layout, upper := squashFetchFixture(t)
	dir := t.TempDir()
	squashTestStubs(t, dir)
	global.overlaybdMerge = filepath.Join(dir, "overlaybd-merge")
	base, first, second, third := squashTestLayer("base"), squashTestLayer("first"), squashTestLayer("second"), squashTestLayer("third")
	chain := []ocispec.Descriptor{base, first, second, first, third}
	firstStarted := make(chan struct{})
	thirdStarted := make(chan struct{})
	var firstGets, secondGets, thirdGets, active, peak atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		inFlight := active.Add(1)
		defer active.Add(-1)
		for previous := peak.Load(); inFlight > previous && !peak.CompareAndSwap(previous, inFlight); previous = peak.Load() {
		}
		var payload string
		switch filepath.Base(r.URL.Path) {
		case first.Digest.String():
			if firstGets.Add(1) == 1 {
				close(firstStarted)
			}
			select {
			case <-thirdStarted:
			case <-r.Context().Done():
				return
			}
			payload = "first"
		case second.Digest.String():
			secondGets.Add(1)
			select {
			case <-firstStarted:
			case <-r.Context().Done():
				return
			}
			payload = "second"
		case third.Digest.String():
			if thirdGets.Add(1) == 1 {
				close(thirdStarted)
			}
			payload = "third"
		default:
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, payload)
	}))
	t.Cleanup(server.Close)
	upper.Repository = strings.TrimPrefix(server.URL, "http://") + "/layers"
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var credentialCalls int
	resolve := func() (ocitemplate.CredentialFunc, error) { credentialCalls++; return nil, nil }
	got, err := squashOnce(ctx, layout, chain, upper, resolve, 4, "rootfs")
	require.NoError(t, err)
	require.Equal(t, 1, credentialCalls)
	require.Equal(t, int32(1), firstGets.Load())
	require.Equal(t, int32(1), secondGets.Load())
	require.Equal(t, int32(1), thirdGets.Load())
	require.Equal(t, int32(squashFetchWorkers), peak.Load())
	require.Len(t, got, 2)
	require.Equal(t, base, got[0])
	merged, err := os.ReadFile(layout.blobPath(got[1].Digest))
	require.NoError(t, err)
	require.Equal(t, "firstsecondfirstthird", string(merged))

	conflict := first
	conflict.Size++
	_, err = squashOnce(ctx, layout, []ocispec.Descriptor{base, first, conflict}, upper, resolve, 2, "rootfs")
	require.ErrorContains(t, err, "conflicting sizes")
	require.Equal(t, 1, credentialCalls)
	require.Equal(t, int32(1), firstGets.Load())
}

func TestSquashFailureRemovesOnlyNewDownloads(t *testing.T) {
	for _, failure := range []string{"fetch", "corrupt", "oversize", "merge"} {
		t.Run(failure, func(t *testing.T) {
			layout, upper := squashFetchFixture(t)
			global.overlaybdMerge = filepath.Join(t.TempDir(), "missing-merge")
			const payload = "downloaded"
			remote, local := squashTestLayer(payload), squashTestLayer("keep")
			require.NoError(t, os.WriteFile(layout.blobPath(local.Digest), []byte("keep"), 0600))
			var fetched atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasSuffix(r.URL.Path, remote.Digest.String()) {
					http.NotFound(w, r)
					return
				}
				fetched.Add(1)
				switch failure {
				case "fetch":
					http.NotFound(w, r)
				case "corrupt":
					_, _ = io.WriteString(w, strings.Repeat("x", len(payload)))
				case "oversize":
					w.(http.Flusher).Flush() // An unknown Content-Length exercises pack's bounded copy.
					_, _ = io.WriteString(w, payload+"extra")
				default:
					_, _ = io.WriteString(w, payload)
				}
			}))
			t.Cleanup(server.Close)
			layers := []ocispec.Descriptor{squashTestLayer("base"), local, remote}
			upper.Repository = strings.TrimPrefix(server.URL, "http://") + "/layers"
			_, err := squashOnce(t.Context(), layout, layers, upper, func() (ocitemplate.CredentialFunc, error) { return nil, nil }, 2, "rootfs")
			if failure == "corrupt" || failure == "oversize" {
				require.ErrorContains(t, err, "digest or size mismatch")
			} else {
				require.Error(t, err)
			}
			got, err := squashRootfsTail(t.Context(), layout, layers, upper, 3, 2)
			require.NoError(t, err)
			require.Equal(t, layers, got)
			require.Equal(t, int32(2), fetched.Load())
			require.NoFileExists(t, layout.blobPath(remote.Digest))
			content, err := os.ReadFile(layout.blobPath(local.Digest))
			require.NoError(t, err)
			require.Equal(t, "keep", string(content))
			files, err := os.ReadDir(layout.blobDir())
			require.NoError(t, err)
			require.Len(t, files, 1)
		})
	}
}

func TestSquashCleanupFailureBlocksFallback(t *testing.T) {
	layout, upper := squashFetchFixture(t)
	global.overlaybdMerge = filepath.Join(t.TempDir(), "overlaybd-merge")
	require.NoError(t, os.WriteFile(global.overlaybdMerge, []byte("#!/bin/sh\nmkdir \"$2\" && touch \"$2/retained\"\nexit 1\n"), 0700))
	chain := []ocispec.Descriptor{squashTestLayer("base"), squashTestLayer("first"), squashTestLayer("second")}
	for _, payload := range []string{"first", "second"} {
		require.NoError(t, os.WriteFile(layout.blobPath(digest.FromString(payload)), []byte(payload), 0600))
	}
	got, err := squashRootfsTail(t.Context(), layout, chain, upper, 3, 2)
	require.ErrorIs(t, err, errSquashCleanup)
	require.Nil(t, got)
}

type squashBlockedBody struct {
	ctx     context.Context
	reading chan struct{}
	closing chan struct{}
	release chan struct{}
	sent    bool
}

func (b *squashBlockedBody) Read(p []byte) (int, error) {
	if !b.sent {
		b.sent = true
		return copy(p, "x"), nil
	}
	close(b.reading)
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (b *squashBlockedBody) Close() error {
	close(b.closing)
	<-b.release
	return nil
}

func TestSquashWaitsForCanceledDownloadsBeforeCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		layout, upper := squashFetchFixture(t)
		local, cached := squashTestLayer("existing"), squashTestLayer("cached")
		done, pending, failed, queued := squashTestLayer("downloaded"), squashTestLayer("pending"), squashTestLayer("failed"), squashTestLayer("queued")
		chain := []ocispec.Descriptor{squashTestLayer("base"), local, cached, done, pending, failed, queued}
		require.NoError(t, os.WriteFile(layout.blobPath(local.Digest), []byte("existing"), 0600))
		cachePath := blobCachePath(cached.Digest)
		require.NoError(t, os.MkdirAll(filepath.Dir(cachePath), 0700))
		require.NoError(t, os.WriteFile(cachePath, []byte("cached"), 0600))
		body := &squashBlockedBody{reading: make(chan struct{}), closing: make(chan struct{}), release: make(chan struct{})}
		failure := errors.New("injected blob GET failure")
		retry.DefaultClient = &http.Client{Transport: roundTripperFunc(func(r *http.Request) (*http.Response, error) {
			response := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Request: r}
			switch filepath.Base(r.URL.Path) {
			case done.Digest.String():
				response.ContentLength, response.Body = done.Size, io.NopCloser(bytes.NewBufferString("downloaded"))
			case pending.Digest.String():
				body.ctx = r.Context()
				response.ContentLength, response.Body = pending.Size, body
			case failed.Digest.String():
				<-body.reading
				return nil, failure
			default:
				t.Errorf("unexpected GET %s", r.URL.Path)
				return nil, errors.New("unexpected request")
			}
			return response, nil
		})}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		finished := make(chan error, 1)
		go func() {
			_, err := squashOnce(ctx, layout, chain, upper, packCredentials, len(chain)-1, "rootfs")
			finished <- err
		}()
		synctest.Wait()
		defer func() {
			close(body.release)
			synctest.Wait()
			require.ErrorIs(t, <-finished, failure)
			files, err := os.ReadDir(layout.blobDir())
			require.NoError(t, err)
			require.Len(t, files, 1)
			require.Equal(t, local.Digest.Encoded(), files[0].Name())
			content, err := os.ReadFile(cachePath)
			require.NoError(t, err)
			require.Equal(t, "cached", string(content))
		}()
		select {
		case <-body.closing:
		default:
			t.Error("in-flight response was not canceled after the first GET failure")
			cancel()
		}
		require.Empty(t, finished, "squash returned before the canceled worker closed the response")
		require.FileExists(t, layout.blobPath(done.Digest))
		require.FileExists(t, layout.blobPath(cached.Digest))
		tempFiles, err := filepath.Glob(filepath.Join(layout.blobDir(), ".fetch-*.tmp"))
		require.NoError(t, err)
		require.Len(t, tempFiles, 1)
	})
}

func TestPackCommandRejectsSpillOverridesWithRootfsOnly(t *testing.T) {
	cmd := newPackCommand()
	cmd.SetArgs([]string{
		"--bundle-dir", t.TempDir(),
		"--output", "snapshot:test",
		"--rootfs-only",
		"--memory-file", "/tmp/spill/memory.snap",
	})
	err := cmd.Execute()
	require.ErrorContains(t, err, "incompatible with --rootfs-only")
}

func setupPackTestEnv(t *testing.T, commitScript string, onAdd http.HandlerFunc) (root, bundle string, rootfsBase oci.Descriptor) {
	t.Helper()
	previous := global
	t.Cleanup(func() { global = previous })

	root = t.TempDir()
	commitStub := filepath.Join(root, "overlaybd-commit")
	require.NoError(t, os.WriteFile(commitStub, []byte(commitScript), 0o755))
	createStub := filepath.Join(root, "overlaybd-create")
	require.NoError(t, os.WriteFile(createStub, []byte("#!/bin/sh\nset -eu\nprintf 'data' > \"$2\"\nprintf 'index' > \"$3\"\n"), 0o755))

	global.overlaybdCreate = createStub
	global.overlaybdCommit = commitStub
	global.overlaybdMerge = filepath.Join(root, "overlaybd-merge")
	global.overlaybdServiceConfig = filepath.Join(root, "overlaybd.json")
	global.stateDir = filepath.Join(root, "state")
	global.blobCacheDir = filepath.Join(root, "blobs")
	global.buildWorkDir = filepath.Join(root, "work")
	global.buildOutputDir = filepath.Join(root, "output")

	shortDir, err := os.MkdirTemp("", "fsb-pack-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(shortDir) })
	sockPath := filepath.Join(shortDir, "s.sock")
	global.ublkdSocket = sockPath
	listener := startUnixHTTPServer(t, sockPath, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/add":
			onAdd(w, r)
		case "/v1/list":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "devices": []ublkdDevice{}})
		case "/v1/del", "/v1/release":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		default:
			http.Error(w, "unexpected path", http.StatusInternalServerError)
		}
	}))
	t.Cleanup(listener.Close)

	bundle = filepath.Join(root, "bundle")
	require.NoError(t, os.MkdirAll(bundle, 0o750))
	vmManifest := testVMManifest()
	if vmManifest.Compatibility.CPUFamily < 1 {
		vmManifest.Compatibility.CPUArch = "x86_64"
		vmManifest.Compatibility.Vendor = "GenuineIntel"
		vmManifest.Compatibility.CPUFamily = 6
		vmManifest.Compatibility.CPUModel = 85
		vmManifest.Compatibility.CPUStepping = 4
	}
	rawManifest, err := json.Marshal(vmManifest)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(bundle, inDiskManifest), rawManifest, 0o600))

	rootfsBase = oci.Descriptor{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("rootfs-base"), Size: 512}
	rawUpper, err := json.Marshal(ocitemplate.RootfsUpper{
		Repository:       "r.example/templates/rootfs",
		VirtualSizeBytes: 1 << 20,
		BaseLayers:       1,
		Lowers:           []oci.Descriptor{rootfsBase},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(bundle, ocitemplate.RootfsUpperName), rawUpper, 0o600))
	for _, f := range []string{ocitemplate.UpperDataName, ocitemplate.UpperIndexName} {
		require.NoError(t, os.WriteFile(filepath.Join(bundle, f), []byte("rootfs-upper"), 0o600))
	}
	return root, bundle, rootfsBase
}

func writePackSnapshotFiles(t *testing.T, vmstateFile, memoryFile, vmstatePayload, memPayload string) {
	t.Helper()
	require.NoError(t, os.WriteFile(vmstateFile, []byte(vmstatePayload), 0o600))
	memF, err := os.Create(memoryFile)
	require.NoError(t, err)
	require.NoError(t, memF.Truncate(1<<20))
	_, err = memF.WriteAt([]byte(memPayload), 0)
	require.NoError(t, err)
	require.NoError(t, memF.Close())
}

func TestPackRunsRootfsAndSnapfilesConcurrentlyWithInputOverrides(t *testing.T) {
	barrierDir := t.TempDir()
	// Rootfs commit waits briefly for the mount stub to signal snapfiles start,
	// proving both paths overlap concurrently.
	rootfsStarted := filepath.Join(barrierDir, "rootfs-started")
	snapStarted := filepath.Join(barrierDir, "snap-started")
	overlapObserved := filepath.Join(barrierDir, "overlap-ok")

	commitScript := fmt.Sprintf(`#!/bin/sh
set -eu
eval "out=\${$#}"
case "$out" in
  *rootfs.zfile)
    : > %q
    i=0
    while [ "$i" -lt 200 ]; do
      if [ -f %q ]; then
        : > %q
        break
      fi
      sleep 0.05
      i=$((i + 1))
    done
    printf 'rootfs-zfile-payload' > "$out"
    ;;
  *)
    printf 'snapfiles-zfile-payload' > "$out"
    ;;
esac
`, rootfsStarted, snapStarted, overlapObserved)

	root, bundle, rootfsBase := setupPackTestEnv(t, commitScript, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "dev_id": 1, "dev": "/dev/ublkb1"})
	})

	snapBacking := filepath.Join(root, "snap-fs")
	require.NoError(t, os.MkdirAll(snapBacking, 0o750))
	stubFakeMountBarriers(t)
	bin := filepath.Join(root, "bin")
	require.NoError(t, os.MkdirAll(bin, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "mkfs.ext4"), []byte("#!/bin/sh\nexit 0\n"), 0o755))
	mountScript := fmt.Sprintf("#!/bin/sh\nset -eu\n: > %q\nrmdir \"$6\"\nln -s %q \"$6\"\n", snapStarted, snapBacking)
	require.NoError(t, os.WriteFile(filepath.Join(bin, "mount"), []byte(mountScript), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "umount"), []byte("#!/bin/sh\nset -eu\nrm \"$1\"\n"), 0o755))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	spillDir := filepath.Join(root, "spill")
	require.NoError(t, os.MkdirAll(spillDir, 0o750))
	vmstateFile := filepath.Join(spillDir, "dump-vmstate.snap")
	memoryFile := filepath.Join(spillDir, "dump-memory.snap")
	writePackSnapshotFiles(t, vmstateFile, memoryFile, "vmstate-from-spill", "mem-from-spill")

	err := packCapturedBundleWithInputs(context.Background(), bundle, "par:out", defaultMaxRootfsLayers, defaultSquashLayers, false, packInputOverrides{
		vmstateFile: vmstateFile,
		memoryFile:  memoryFile,
	})
	require.NoError(t, err)
	require.FileExists(t, overlapObserved, "packRootfs and captureAndSealSnapfiles should overlap concurrently")

	gotVMState, err := os.ReadFile(filepath.Join(snapBacking, inDiskVMState))
	require.NoError(t, err)
	require.Equal(t, "vmstate-from-spill", string(gotVMState))

	rawSources, err := os.ReadFile(filepath.Join(global.buildOutputDir, "par_out", ocitemplate.RemoteSourcesName))
	require.NoError(t, err)
	var sources map[string]string
	require.NoError(t, json.Unmarshal(rawSources, &sources))
	require.Equal(t, "r.example/templates/rootfs", sources[rootfsBase.Digest.String()])
}

func TestPackPreservesRootfsErrorWhenCancelingSnapfiles(t *testing.T) {
	// Block /v1/add until canceled by packRootfs failure so captureAndSealSnapfiles
	// returns a secondary context.Canceled error. Drain the POST body so net/http
	// monitors client disconnects, and release on test return before server Close.
	releaseAdd := make(chan struct{})
	defer close(releaseAdd)
	_, bundle, _ := setupPackTestEnv(t, "#!/bin/sh\necho 'rootfs commit exploded' >&2\nexit 1\n", func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-releaseAdd:
		}
	})
	writePackSnapshotFiles(t, filepath.Join(bundle, "vmstate.snap"), filepath.Join(bundle, packMemorySnapshotName), "vmstate", "mem")

	err := packCapturedBundleWithInputs(context.Background(), bundle, "err:out", defaultMaxRootfsLayers, defaultSquashLayers, false, packInputOverrides{})
	require.ErrorContains(t, err, "rootfs commit exploded", "must return rootfs failure instead of secondary context cancellation")
}

func TestPackDefersSnapfilesCompactionUntilRootfsFinishes(t *testing.T) {
	origAvail := squashAvailableBytes
	squashAvailableBytes = func(string) (int64, error) { return 100 << 30, nil }
	t.Cleanup(func() { squashAvailableBytes = origAvail })

	barrierDir := t.TempDir()
	rootfsDone := filepath.Join(barrierDir, "rootfs-done")
	mergeObserved := filepath.Join(barrierDir, "merge-observed")

	commitScript := fmt.Sprintf(`#!/bin/sh
set -eu
eval "out=\${$#}"
case "$out" in
  *rootfs.zfile)
    sleep 0.08
    : > %q
    printf 'rootfs-zfile-payload' > "$out"
    ;;
  *)
    printf 'snapfiles-zfile-payload' > "$out"
    ;;
esac
`, rootfsDone)

	root, bundle, rootfsBase := setupPackTestEnv(t, commitScript, func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "dev_id": 1, "dev": "/dev/ublkb1"})
	})
	mergeScript := fmt.Sprintf(`#!/bin/sh
set -eu
if [ ! -f %q ]; then
  echo "snapfiles compaction ran before packRootfs finished" >&2
  exit 1
fi
printf 'merged-snapfiles-layer' > "$2"
: > %q
`, rootfsDone, mergeObserved)
	require.NoError(t, os.WriteFile(global.overlaybdMerge, []byte(mergeScript), 0o755))

	parentBacking := filepath.Join(root, "parent-snap-fs")
	require.NoError(t, os.MkdirAll(parentBacking, 0o750))
	stubFakeMountBarriers(t)
	writePackSnapshotFiles(t, filepath.Join(parentBacking, inDiskVMState), filepath.Join(parentBacking, inDiskMemfile), "old-vmstate", "old-mem")
	require.NoError(t, os.WriteFile(filepath.Join(parentBacking, inDiskManifest), []byte("{}"), 0o600))

	bin := filepath.Join(root, "bin")
	require.NoError(t, os.MkdirAll(bin, 0o750))
	mountScript := fmt.Sprintf("#!/bin/sh\nset -eu\nrmdir \"$6\"\nln -s %q \"$6\"\n", parentBacking)
	require.NoError(t, os.WriteFile(filepath.Join(bin, "mount"), []byte(mountScript), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "umount"), []byte("#!/bin/sh\nset -eu\nrm \"$1\"\n"), 0o755))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	writePackSnapshotFiles(t, filepath.Join(bundle, "vmstate.snap"), filepath.Join(bundle, packMemorySnapshotName), "new-vmstate", "new-mem")
	metadata, err := os.ReadFile(filepath.Join(bundle, inDiskManifest))
	require.NoError(t, err)
	upper := &ocitemplate.RootfsUpper{
		Repository:       "r.example/templates/rootfs",
		VirtualSizeBytes: 1 << 20,
		BaseLayers:       1,
		Lowers:           []oci.Descriptor{rootfsBase},
	}

	snapBase := oci.Descriptor{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromString("snap-base"), Size: 512}
	snapLayer2Payload := []byte("snap-layer-2-payload")
	snapLayer2 := oci.Descriptor{
		MediaType: ocitemplate.OverlayBDLayerMediaType,
		Digest:    digest.FromBytes(snapLayer2Payload),
		Size:      int64(len(snapLayer2Payload)),
	}
	snapParent := &ocitemplate.SnapfilesParent{
		Repository:       "r.example/templates/snapfiles",
		VirtualSizeBytes: 1 << 30,
		BaseLayers:       1,
		Lowers:           []oci.Descriptor{snapBase, snapLayer2},
	}

	layout, final, err := createStagedArtifactLayout(global.buildOutputDir, "defer_squash")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(layout.blobDir(), 0o750))
	require.NoError(t, os.WriteFile(layout.blobPath(snapLayer2.Digest), snapLayer2Payload, 0o600))

	work := filepath.Join(global.buildWorkDir, "defer_squash")
	require.NoError(t, os.MkdirAll(work, 0o750))
	output, err := parseOutput("defer:squash")
	require.NoError(t, err)
	undo := &rollback{}
	t.Cleanup(func() { _ = undo.run() })

	err = packFullBundle(context.Background(), bundle, work, layout, final, output, metadata, nil, upper, snapParent, packInputOverrides{}, filepath.Join(bundle, packActiveMarker), 3, 2, undo, time.Now())
	require.NoError(t, err)
	require.FileExists(t, mergeObserved, "snapfiles compaction must run after packRootfs finishes")
}

func TestSnapfilesMkfsAndMountOptions(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	require.NoError(t, os.MkdirAll(bin, 0o750))
	mkfsArgs := filepath.Join(dir, "mkfs.args")
	mountArgs := filepath.Join(dir, "mount.args")

	require.NoError(t, os.WriteFile(filepath.Join(bin, "mkfs.ext4"), []byte(fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' \"$@\" > %q\n", mkfsArgs)), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "mount"), []byte(fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' \"$@\" > %q\n", mountArgs)), 0o755))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	require.NoError(t, mkfsExt4(context.Background(), "/dev/ublkb9"))
	rawMkfs, err := os.ReadFile(mkfsArgs)
	require.NoError(t, err)
	require.Equal(t, []string{"-F", "-q", "-O", "^has_journal", "-E", "nodiscard", "-m", "0", "-i", "4194304", "/dev/ublkb9"},
		strings.Split(strings.TrimSpace(string(rawMkfs)), "\n"))

	mnt := filepath.Join(dir, "mnt")
	require.NoError(t, mountSnapfilesReadWrite("/dev/ublkb9", mnt))
	rawMount, err := os.ReadFile(mountArgs)
	require.NoError(t, err)
	require.Equal(t, []string{"-t", "ext4", "-o", "rw,noatime,barrier=0,nodev,nosuid", "/dev/ublkb9", mnt},
		strings.Split(strings.TrimSpace(string(rawMount)), "\n"))
}

func TestMountReadOnlyReportsUnrecoveredJournal(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	require.NoError(t, os.MkdirAll(bin, 0o750))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	mnt := filepath.Join(dir, "mnt")
	stub := func(name, script string) {
		require.NoError(t, os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+script), 0o755))
	}
	features := func(list string) string {
		return "echo 'dumpe2fs 1.47.0' >&2\nprintf 'Filesystem volume name:   <none>\\nFilesystem features:      " + list + "\\nBlock size:               4096\\n'\n"
	}
	mountFails := "echo \"mount: $6: cannot mount $5 read-only.\" >&2\nexit 32\n"

	stub("mount", mountFails)
	stub("dumpe2fs", features("has_journal ext_attr needs_recovery extent"))
	err := mountReadOnly("/dev/ublkb5", mnt)
	require.ErrorIs(t, err, errSnapfilesNeedsRecovery)
	require.ErrorContains(t, err, "re-create the checkpoint or rebuild the template")
	require.ErrorContains(t, err, "cannot mount /dev/ublkb5 read-only")

	stub("dumpe2fs", features("has_journal ext_attr extent"))
	err = mountReadOnly("/dev/ublkb5", mnt)
	require.ErrorContains(t, err, "exit status 32")
	require.NotErrorIs(t, err, errSnapfilesNeedsRecovery)

	stub("dumpe2fs", "exit 1\n")
	require.NotErrorIs(t, mountReadOnly("/dev/ublkb5", mnt), errSnapfilesNeedsRecovery)

	probed := filepath.Join(dir, "probed")
	stub("mount", "exit 0\n")
	stub("dumpe2fs", ": > "+probed+"\n")
	require.NoError(t, mountReadOnly("/dev/ublkb5", mnt))
	require.NoFileExists(t, probed, "a successful mount must not probe the superblock")
}

func TestOverlaybdCommitStageOptionsAndValidation(t *testing.T) {
	previous := global
	t.Cleanup(func() { global = previous })

	dir := t.TempDir()
	argsFile := filepath.Join(dir, "commit.args")
	stub := filepath.Join(dir, "overlaybd-commit")
	require.NoError(t, os.WriteFile(stub, []byte(fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' \"$@\" > %q\n", argsFile)), 0o755))
	global.overlaybdCommit = stub
	global.overlaybdSnapfilesCommitBS = 0
	global.overlaybdRootfsCommitBS = 0
	global.overlaybdCommitThreads = 0

	_, err := commitLayerWithStage(context.Background(), "snapfiles", "data", "index", "out.layer", true)
	require.NoError(t, err)
	raw, err := os.ReadFile(argsFile)
	require.NoError(t, err)
	require.Equal(t, []string{"-f", "--digest-file", "out.layer.digest", "-z", "--bs", "64", "--compress_threads", "1", "data", "index", "out.layer"},
		strings.Split(strings.TrimSpace(string(raw)), "\n"))

	_, err = commitLayerWithStage(context.Background(), "rootfs", "data", "index", "out.layer", true)
	require.NoError(t, err)
	raw, err = os.ReadFile(argsFile)
	require.NoError(t, err)
	require.Equal(t, []string{"-f", "--digest-file", "out.layer.digest", "-z", "--bs", "16", "--compress_threads", "1", "data", "index", "out.layer"},
		strings.Split(strings.TrimSpace(string(raw)), "\n"))

	global.overlaybdSnapfilesCommitBS = 32
	global.overlaybdRootfsCommitBS = 32
	global.overlaybdCommitThreads = 8
	_, err = commitLayerWithStage(context.Background(), "rootfs", "data", "index", "out.layer", true)
	require.NoError(t, err)
	raw, err = os.ReadFile(argsFile)
	require.NoError(t, err)
	require.Equal(t, []string{"-f", "--digest-file", "out.layer.digest", "-z", "--bs", "32", "--compress_threads", "8", "data", "index", "out.layer"},
		strings.Split(strings.TrimSpace(string(raw)), "\n"))

	_, err = commitLayerWithStage(context.Background(), "snapfiles", "data", "index", "out.layer", false)
	require.NoError(t, err)
	raw, err = os.ReadFile(argsFile)
	require.NoError(t, err)
	require.Equal(t, []string{"-f", "--digest-file", "out.layer.digest", "data", "index", "out.layer"},
		strings.Split(strings.TrimSpace(string(raw)), "\n"))

	for _, valid := range []int{4, 8, 16, 32, 64} {
		require.NoError(t, validateOverlaybdCommitBlockSize("test", valid))
	}
	for _, invalid := range []int{0, 2, 12, 48, 128} {
		require.Error(t, validateOverlaybdCommitBlockSize("test", invalid))
	}

	validCfg := func() config {
		return config{
			credFile:                   filepath.Join(dir, "cred.json"),
			kernelDir:                  dir,
			stateDir:                   dir,
			runtimeDir:                 dir,
			buildWorkDir:               dir,
			buildOutputDir:             dir,
			overlaybdSnapfilesCommitBS: 64,
			overlaybdRootfsCommitBS:    16,
			overlaybdCommitThreads:     1,
		}
	}
	cfg := validCfg()
	require.NoError(t, cfg.absolutize())

	cfg = validCfg()
	cfg.overlaybdSnapfilesCommitBS = 12
	require.ErrorContains(t, cfg.absolutize(), "overlaybd-snapfiles-commit-bs")

	cfg = validCfg()
	cfg.overlaybdRootfsCommitBS = 128
	require.ErrorContains(t, cfg.absolutize(), "overlaybd-rootfs-commit-bs")

	for _, badThreads := range []int{0, -1, maxOverlaybdCommitThreads + 1} {
		cfg = validCfg()
		cfg.overlaybdCommitThreads = badThreads
		require.ErrorContains(t, cfg.absolutize(), "overlaybd-commit-threads")
	}
}

func TestPackRootfsCommitSealedUsesConfiguredCommitOptions(t *testing.T) {
	previous := global
	t.Cleanup(func() { global = previous })

	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	require.NoError(t, os.MkdirAll(bin, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "overlaybd-import-raw"), []byte("#!/bin/sh\nprintf 'sealed' > \"$4\"\n"), 0o755))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	argsFile := filepath.Join(dir, "commit.args")
	commitStub := filepath.Join(dir, "overlaybd-commit")
	require.NoError(t, os.WriteFile(commitStub, []byte(fmt.Sprintf("#!/bin/sh\nset -eu\nprintf '%%s\\n' \"$@\" > %q\neval \"out=\\${$#}\"\nprintf 'rootfs-zfile' > \"$out\"\n", argsFile)), 0o755))
	global.overlaybdCommit = commitStub
	global.overlaybdRootfsCommitBS = 32
	global.overlaybdCommitThreads = 2

	bundle := filepath.Join(dir, "bundle")
	work := filepath.Join(dir, "work")
	require.NoError(t, os.MkdirAll(bundle, 0o750))
	require.NoError(t, os.MkdirAll(work, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(bundle, "rootfs.ext4"), []byte("ext4"), 0o600))
	layout, _, err := createStagedArtifactLayout(filepath.Join(dir, "out"), "sealed_rootfs")
	require.NoError(t, err)

	layers, err := packRootfs(context.Background(), bundle, work, layout, nil)
	require.NoError(t, err)
	require.Len(t, layers, 1)

	raw, err := os.ReadFile(argsFile)
	require.NoError(t, err)
	require.Equal(t, []string{
		"-f", "--digest-file", filepath.Join(work, "rootfs.zfile.digest"),
		"-z", "--bs", "32", "--compress_threads", "2", "--commit_sealed",
		filepath.Join(work, "rootfs.sealed"), filepath.Join(work, "rootfs.zfile"),
	}, strings.Split(strings.TrimSpace(string(raw)), "\n"))
}

func TestPackAbortsBeforeSealingOnWritebackError(t *testing.T) {
	stubFakeMountBarriers(t)
	orig := syncFilesystemChecked
	syncFilesystemChecked = func(string) error { return errors.New("injected EIO") }
	t.Cleanup(func() { syncFilesystemChecked = orig })

	root, bundle, _ := setupPackTestEnv(t, "#!/bin/sh\neval \"out=\\${$#}\"\nprintf 'payload' > \"$out\"\n", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "dev_id": 1, "dev": "/dev/ublkb1"})
	})
	snapBacking := filepath.Join(root, "snap-fs")
	require.NoError(t, os.MkdirAll(snapBacking, 0o750))
	bin := filepath.Join(root, "bin")
	require.NoError(t, os.MkdirAll(bin, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "mkfs.ext4"), []byte("#!/bin/sh\nexit 0\n"), 0o755))
	mountScript := fmt.Sprintf("#!/bin/sh\nset -eu\nrmdir \"$6\"\nln -s %q \"$6\"\n", snapBacking)
	require.NoError(t, os.WriteFile(filepath.Join(bin, "mount"), []byte(mountScript), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "umount"), []byte("#!/bin/sh\nset -eu\nrm -f \"$1\"\n"), 0o755))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	writePackSnapshotFiles(t, filepath.Join(bundle, "vmstate.snap"), filepath.Join(bundle, packMemorySnapshotName), "vmstate", "mem")
	err := packCapturedBundleWithInputs(context.Background(), bundle, "syncfs:fail", defaultMaxRootfsLayers, defaultSquashLayers, false, packInputOverrides{})
	require.ErrorContains(t, err, "injected EIO")
}

func TestCommitLayerReadsDigestFileAndRejectsInvalid(t *testing.T) {
	previous := global
	t.Cleanup(func() { global = previous })

	dir := t.TempDir()
	stub := filepath.Join(dir, "overlaybd-commit")
	global.overlaybdCommit = stub
	outPath := filepath.Join(dir, "layer.zfile")
	want := digest.FromString("streamed-layer")

	script := fmt.Sprintf(`#!/bin/sh
set -eu
dig=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --digest-file) dig="$2"; shift 2 ;;
    *) out="$1"; shift ;;
  esac
done
printf 'layer-bytes' > "$out"
if [ -n "$dig" ]; then
  printf '%%s\n' %q > "$dig"
fi
`, want.String())
	require.NoError(t, os.WriteFile(stub, []byte(script), 0o755))

	got, err := commitLayer(context.Background(), "data", "index", outPath, true)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.NoFileExists(t, outPath+".digest")

	badScript := `#!/bin/sh
set -eu
while [ "$#" -gt 0 ]; do
  case "$1" in
    --digest-file) printf 'not-a-digest\n' > "$2"; shift 2 ;;
    *) out="$1"; shift ;;
  esac
done
printf 'layer-bytes' > "$out"
`
	require.NoError(t, os.WriteFile(stub, []byte(badScript), 0o755))
	_, err = commitLayer(context.Background(), "data", "index", outPath, true)
	require.ErrorContains(t, err, "invalid digest file")
}
