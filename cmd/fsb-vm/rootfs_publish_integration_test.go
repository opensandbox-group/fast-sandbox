package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	registrytest "github.com/google/go-containerregistry/pkg/registry"
	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"oras.land/oras-go/v2/registry/remote/retry"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/ocitemplate"
)

// Requires real OverlayBD tools and an upper copy captured by the external lab.
// The Registry is local to this test; nothing is published to an external repository.
func TestRootfsPackPublishIntegration(t *testing.T) {
	if os.Getenv("FSB_TEST_ROOTFS_PACK") != "1" {
		t.Skip("requires disposable OverlayBD lab")
	}
	source := os.Getenv("FSB_TEST_PACK_SOURCE")
	root := os.Getenv("FSB_TEST_PACK_OUTPUT")
	require.NotEmpty(t, source)
	require.NotEmpty(t, root)
	require.NoError(t, os.Mkdir(root, 0700))
	old := global
	t.Cleanup(func() { global = old })
	global.ublkdSocket = os.Getenv("FSB_TEST_UBLKD_SOCKET")
	if global.ublkdSocket == "" {
		global.ublkdSocket = filepath.Join(root, "no-ublkd.sock")
	}
	tools := os.Getenv("FSB_TEST_OVERLAYBD_TOOLS")
	require.NotEmpty(t, tools)
	global.overlaybdCreate = filepath.Join(tools, "overlaybd-create")
	global.overlaybdCommit = filepath.Join(tools, "overlaybd-commit")
	global.buildWorkDir = filepath.Join(root, "work")
	global.buildOutputDir = filepath.Join(root, "artifacts")
	global.manifestCacheDir = filepath.Join(root, "cache")
	global.credFile = filepath.Join(root, "credentials.json")
	bundle := filepath.Join(root, "bundle")
	require.NoError(t, os.Mkdir(bundle, 0700))
	for _, entry := range []struct{ source, target string }{{"data", ocitemplate.UpperDataName}, {"index", ocitemplate.UpperIndexName}} {
		require.NoError(t, copyFile(filepath.Join(source, entry.source), filepath.Join(bundle, entry.target), 0600))
	}
	kernel := os.Getenv("FSB_TEST_PACK_BOOT_KERNEL")
	seed := os.Getenv("FSB_TEST_PACK_BOOT_DISK")
	var payload []byte
	var desc oci.Descriptor
	if kernel != "" {
		data, index := filepath.Join(root, "raw.data"), filepath.Join(root, "raw.index")
		sealed := filepath.Join(root, "raw.lsmt")
		cmd := exec.CommandContext(t.Context(), filepath.Join(tools, "overlaybd-import-raw"), seed, data, index, sealed)
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, string(output))
		mergeConfig, err := json.Marshal(overlaybdMergeConfig{Lowers: []overlaybdMergeLayer{{File: sealed}}})
		require.NoError(t, err)
		configPath := filepath.Join(root, "base-merge.json")
		require.NoError(t, os.WriteFile(configPath, mergeConfig, 0600))
		compressed := filepath.Join(root, "raw.zfile")
		cmd = exec.CommandContext(t.Context(), filepath.Join(tools, "overlaybd-merge"), "--service_config_path", os.Getenv("FSB_TEST_PACK_BOOT_SERVICE_CONFIG"), configPath, compressed)
		output, err = cmd.CombinedOutput()
		require.NoError(t, err, string(output))
		payload, err = os.ReadFile(compressed)
		require.NoError(t, err)
		desc = oci.Descriptor{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromBytes(payload), Size: int64(len(payload))}
	} else {
		baseData, baseIndex, baseLayer := filepath.Join(root, "base.data"), filepath.Join(root, "base.index"), filepath.Join(root, "base.zfile")
		// The source test disk has no remote parent; create an equivalent immutable zero-filled base to verify OCI transfer of the real upper.
		require.NoError(t, createHybridUpper(t.Context(), global.overlaybdCreate, baseData, baseIndex, 1))
		_, err := commitLayer(t.Context(), baseData, baseIndex, baseLayer, true)
		require.NoError(t, err)
		payload, err = os.ReadFile(baseLayer)
		require.NoError(t, err)
		desc = oci.Descriptor{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.FromBytes(payload), Size: int64(len(payload))}
	}
	server := httptest.NewServer(registrytest.New())
	global.plainHTTP = true
	defer server.Close()
	oldClient := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = oldClient }()
	repository := strings.TrimPrefix(server.URL, "http://") + "/rootfs/base"
	repo, _, err := ocitemplate.Repository(repository+":base", nil, ocitemplate.WithPlainHTTP(true))
	require.NoError(t, err)
	require.NoError(t, repo.Blobs().Push(t.Context(), desc, bytes.NewReader(payload)))
	upper := ocitemplate.RootfsUpper{Repository: repository, VirtualSizeBytes: 1 << 30, Lowers: []oci.Descriptor{desc}, BaseLayers: 1}
	raw, err := json.Marshal(upper)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(bundle, ocitemplate.RootfsUpperName), raw, 0600))
	m := rootfsBootManifest()
	m.Machine.MemoryMiB = 256
	m.Machine.RootfsSizeMiB = 1024
	m.Kernel.Version = "6.1.177"
	if kernel != "" {
		global.firecrackerBin = os.Getenv("FSB_TEST_PACK_FIRECRACKER")
		require.NotEmpty(t, global.firecrackerBin)
		m.Compatibility.FirecrackerVersion = artifacts.FirecrackerVersion(global.firecrackerBin)
	}
	raw, err = json.Marshal(m)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(bundle, "manifest.json"), raw, 0600))
	require.NoError(t, packCapturedBundle(t.Context(), bundle, "rootfs:test", 24, 16, true))
	auth := filepath.Join(root, "auth.json")
	require.NoError(t, os.WriteFile(auth, []byte(`{"auths":{}}`), 0600))
	destination := strings.TrimPrefix(server.URL, "http://") + "/rootfs/published:test"
	command := newPushCommand()
	command.SetArgs([]string{"--artifact-dir", filepath.Join(global.buildOutputDir, "rootfs_test"), "--destination", destination, "--metadata-file", filepath.Join(bundle, "manifest.json"), "--auth-file", auth})
	require.NoError(t, command.Execute())
	target, ref, err := ocitemplate.Repository(destination, nil, ocitemplate.WithPlainHTTP(true))
	require.NoError(t, err)
	resolved, err := ocitemplate.ResolveFrom(t.Context(), ref, target)
	require.NoError(t, err)
	pair, err := ocitemplate.Decode(resolved)
	require.NoError(t, err)
	require.NotNil(t, pair.Metadata)
	require.Empty(t, pair.Snapfiles)
	require.JSONEq(t, string(raw), string(pair.Metadata.Manifest))
	named := templateFile{Template: templateRef{Repo: ref.Registry + "/" + ref.Repository, TemplateID: ref.Reference}}
	require.NoError(t, resolveTemplate(t.Context(), &named, dockerConfig{}))
	require.Equal(t, pair.Rootfs, named.rootfsRef())
	require.Empty(t, named.snapfilesRef())
	// Read the rootfs layers back from the registry before downstream device validation.
	remote, parsed, err := ocitemplate.Repository(pair.Rootfs, nil, ocitemplate.WithPlainHTTP(true))
	require.NoError(t, err)
	md, err := remote.Resolve(t.Context(), parsed.Reference)
	require.NoError(t, err)
	reader, err := remote.Manifests().Fetch(t.Context(), md)
	require.NoError(t, err)
	var manifest oci.Manifest
	require.NoError(t, json.NewDecoder(reader).Decode(&manifest))
	require.NoError(t, reader.Close())
	var paths []string
	for _, layer := range manifest.Layers {
		stream, e := remote.Blobs().Fetch(t.Context(), layer)
		require.NoError(t, e)
		body, e := io.ReadAll(stream)
		require.NoError(t, e)
		require.NoError(t, stream.Close())
		require.Equal(t, layer.Digest, digest.FromBytes(body))
		path := filepath.Join(root, layer.Digest.Encoded()+".zfile")
		require.NoError(t, os.WriteFile(path, body, 0600))
		paths = append(paths, path)
	}
	raw, err = json.Marshal(paths)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(root, "rootfs-layers.json"), raw, 0600))
	t.Log("real upper packed without a snapfiles device; rootfs layers and config metadata published and verified")
	if kernel != "" {
		testRootfsMetadataColdBoot(t, root, kernel, named.Template.Repo, named.Template.TemplateID)
	}
}

func TestRootfsPackSquashIntegration(t *testing.T) {
	if os.Getenv("FSB_TEST_ROOTFS_PACK_SQUASH") != "1" {
		t.Skip("requires the pinned OverlayBD tools and a Linux host with ublk_drv")
	}
	tools := os.Getenv("FSB_TEST_OVERLAYBD_TOOLS")
	require.NotEmpty(t, tools)
	require.FileExists(t, defaultOverlaybdServiceConfig, "provision the default overlaybd-merge service config before running this test")
	require.FileExists(t, "/dev/ublk-control", "load ublk_drv before running this test")
	root := t.TempDir()
	old, oldClient := global, retry.DefaultClient
	t.Cleanup(func() { global, retry.DefaultClient = old, oldClient })
	global.ublkdSocket = filepath.Join(root, "ublkd.sock")
	global.overlaybdCommit = filepath.Join(tools, "overlaybd-commit")
	global.overlaybdMerge = filepath.Join(tools, "overlaybd-merge")
	// The merge binary reads the pre-provisioned default. Keep pack's config creation inside the test directory.
	global.overlaybdServiceConfig = filepath.Join(root, "merge-service.json")
	global.buildWorkDir = filepath.Join(root, "work")
	global.buildOutputDir = filepath.Join(root, "artifacts")
	global.credFile = filepath.Join(root, "credentials.json")
	global.blobCacheDir = filepath.Join(root, "blobs")
	global.blobCacheMaxBytes = 64 << 20
	global.plainHTTP = true
	require.NoError(t, os.WriteFile(global.credFile, []byte(`{"auths":{}}`), 0600))
	require.FileExists(t, global.overlaybdCommit)
	require.FileExists(t, global.overlaybdMerge)
	device := startRootfsSquashUblkd(t, root, tools)

	registry := registrytest.New()
	var gets atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/blobs/") {
			gets.Add(1)
		}
		registry.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	retry.DefaultClient = server.Client()
	repository := strings.TrimPrefix(server.URL, "http://") + "/rootfs/long-chain"
	repo, _, err := ocitemplate.Repository(repository+":base", nil, ocitemplate.WithPlainHTTP(true))
	require.NoError(t, err)

	const inherited = 23
	const firstTail = inherited + 1 - defaultSquashLayers
	const blockBytes = 4096
	var layers []oci.Descriptor
	lowers := make([]OverlayBDBSConfigLower, 0, inherited)
	for layer := 0; layer < inherited; layer++ {
		dir := filepath.Join(root, fmt.Sprintf("layer-%02d", layer))
		require.NoError(t, os.Mkdir(dir, 0700))
		data, index := filepath.Join(dir, "data"), filepath.Join(dir, "index")
		patches := map[int64]byte{0: byte(layer + 1), int64(4+layer) * blockBytes: byte(layer + 1)}
		if layer == 0 {
			patches[blockBytes] = 0x9a
			patches[2*blockBytes] = 0xbc
		}
		if layer == inherited-1 {
			patches[blockBytes] = 0 // The squashed tail must mask the nonzero block in the base.
		}
		writeRootfsSquashUpper(t, device, dir, data, index, lowers, patches)
		sealed := filepath.Join(dir, "commit.zfile")
		_, err := commitLayer(t.Context(), data, index, sealed, true)
		require.NoError(t, err)
		payload, err := os.ReadFile(sealed)
		require.NoError(t, err)
		sum := digest.FromBytes(payload)
		desc := oci.Descriptor{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: sum, Size: int64(len(payload))}
		require.NoError(t, repo.Blobs().Push(t.Context(), desc, bytes.NewReader(payload)))
		if layer == firstTail {
			cachePath := blobCachePath(sum)
			require.NoError(t, os.MkdirAll(filepath.Dir(cachePath), 0700))
			require.NoError(t, os.Link(sealed, cachePath))
		}
		layers = append(layers, desc)
		lowers = append(lowers, OverlayBDBSConfigLower{File: sealed})
	}
	bundle := filepath.Join(root, "bundle")
	require.NoError(t, os.Mkdir(bundle, 0700))
	writeRootfsSquashUpper(t, device, bundle, filepath.Join(bundle, ocitemplate.UpperDataName), filepath.Join(bundle, ocitemplate.UpperIndexName), lowers, map[int64]byte{0: inherited + 1})
	upper := ocitemplate.RootfsUpper{Repository: repository, VirtualSizeBytes: 1 << 30, Lowers: layers, BaseLayers: 1}
	raw, err := json.Marshal(upper)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(bundle, ocitemplate.RootfsUpperName), raw, 0600))
	metadata := rootfsBootManifest()
	metadata.Machine.RootfsSizeMiB = 1024
	raw, err = json.Marshal(metadata)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(bundle, "manifest.json"), raw, 0600))

	merge := global.overlaybdMerge
	global.overlaybdMerge = filepath.Join(root, "missing-merge")
	before, unmerged := packRootfsSquashIntegration(t, bundle, "chain:fallback")
	global.overlaybdMerge = merge
	require.Len(t, unmerged.Layers, inherited+1)
	require.Equal(t, layers, unmerged.Layers[:inherited])
	require.Equal(t, int32(defaultSquashLayers-2), gets.Swap(0), "all uncached inputs must finish before merge fails")
	files, err := os.ReadDir(before.blobDir())
	require.NoError(t, err)
	require.Len(t, files, 2, "only the config and new upper belong in the fallback layout")
	for _, layer := range layers {
		require.NoFileExists(t, before.blobPath(layer.Digest))
	}
	cached, err := os.Stat(blobCachePath(layers[firstTail].Digest))
	require.NoError(t, err)
	fixture, err := os.Stat(lowers[firstTail].File)
	require.NoError(t, err)
	require.True(t, os.SameFile(cached, fixture))

	after, merged := packRootfsSquashIntegration(t, bundle, "chain:squashed")
	require.Equal(t, int32(defaultSquashLayers-2), gets.Load())
	require.Len(t, merged.Layers, firstTail+1)
	require.Equal(t, layers[:firstTail], merged.Layers[:firstTail])
	files, err = os.ReadDir(after.blobDir())
	require.NoError(t, err)
	require.Len(t, files, 2, "only the config and merged tail belong in the compacted layout")
	original := openRootfsSquashDevice(t, device, filepath.Join(root, "before.json"), OverlayBDBSConfig{
		Lowers: append(lowers, OverlayBDBSConfigLower{File: before.blobPath(unmerged.Layers[inherited].Digest)}),
	}, os.O_RDONLY)
	squashed := openRootfsSquashDevice(t, device, filepath.Join(root, "after.json"), OverlayBDBSConfig{
		Lowers: append(lowers[:firstTail:firstTail], OverlayBDBSConfigLower{File: after.blobPath(merged.Layers[firstTail].Digest)}),
	}, os.O_RDONLY)
	for i, fill := range []byte{inherited + 1, 0, 0xbc} {
		block := make([]byte, blockBytes)
		_, err := original.ReadAt(block, int64(i*blockBytes))
		require.NoError(t, err)
		require.True(t, bytes.Equal(block, bytes.Repeat([]byte{fill}, blockBytes)), "unexpected fixture data in block %d", i)
	}
	left, right := make([]byte, 1<<20), make([]byte, 1<<20)
	for offset := int64(0); offset < upper.VirtualSizeBytes; offset += int64(len(left)) {
		_, err := io.ReadFull(original, left)
		require.NoError(t, err)
		_, err = io.ReadFull(squashed, right)
		require.NoError(t, err)
		if !bytes.Equal(left, right) {
			t.Fatalf("logical contents differ in the 1 MiB region at offset %d", offset)
		}
	}
	for _, file := range []*os.File{original, squashed} {
		_, err := file.Read(left[:1])
		require.ErrorIs(t, err, io.EOF, "unexpected size for %s", file.Name())
	}
}

func packRootfsSquashIntegration(t *testing.T, bundle, output string) (artifactLayout, oci.Manifest) {
	t.Helper()
	require.NoError(t, packCapturedBundle(t.Context(), bundle, output, defaultMaxRootfsLayers, defaultSquashLayers, true))
	layout := artifactLayout{root: filepath.Join(global.buildOutputDir, sanitizeFileName(output))}
	var index layoutIndex
	raw, err := os.ReadFile(layout.manifestPath(layoutIndexName))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &index))
	require.Len(t, index.Images, 1)
	var manifest oci.Manifest
	raw, err = os.ReadFile(layout.manifestPath(index.Images[0].ManifestFile))
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &manifest))
	return layout, manifest
}

func startRootfsSquashUblkd(t *testing.T, root, tools string) *ublkdClient {
	t.Helper()
	cache := filepath.Join(root, "ublkd-cache")
	require.NoError(t, os.Mkdir(cache, 0700))
	service := filepath.Join(root, "ublkd.json")
	config := map[string]any{
		"logConfig":         map[string]any{"logLevel": 1, "logPath": "/dev/stderr"},
		"cacheConfig":       map[string]any{"cacheType": "file", "cacheDir": cache, "cacheSizeGB": 1},
		"gzipCacheConfig":   map[string]bool{"enable": false},
		"credentialConfig":  map[string]string{"mode": "file", "path": global.credFile},
		"download":          map[string]bool{"enable": false},
		"ioEngine":          0,
		"registryFsVersion": "v2",
	}
	raw, err := json.Marshal(config)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(service, raw, 0600))
	logPath := filepath.Join(root, "ublkd.log")
	log, err := os.Create(logPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = log.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	command := exec.CommandContext(ctx, filepath.Join(tools, "overlaybd-ublkd"), "--socket-path", global.ublkdSocket,
		"--service-config", service, "--cache-dir", cache, "--state-dir", filepath.Join(root, "ublkd-state"), "--recovery", "off")
	command.Stdout, command.Stderr = log, log
	command.Cancel = func() error { return command.Process.Signal(syscall.SIGTERM) }
	command.WaitDelay = 5 * time.Second
	require.NoError(t, command.Start())
	client := newUblkdClient(global.ublkdSocket)
	t.Cleanup(func() {
		cancel()
		_ = command.Wait()
		if t.Failed() {
			raw, _ := os.ReadFile(logPath)
			t.Logf("overlaybd-ublkd output:\n%s", raw)
		}
	})
	require.Eventually(t, func() bool {
		probe, stop := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer stop()
		return client.Ping(probe) == nil
	}, 10*time.Second, 100*time.Millisecond, "overlaybd-ublkd did not start")
	return client
}

func openRootfsSquashDevice(t *testing.T, client *ublkdClient, path string, config OverlayBDBSConfig, flags int) *os.File {
	t.Helper()
	config.ResultFile = path + ".result"
	_, err := writeConfig(path, config)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	id, dev, err := client.Add(ctx, path)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		require.NoError(t, client.Del(ctx, id))
	})
	file, err := os.OpenFile(dev, flags, 0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, file.Close()) })
	return file
}

func writeRootfsSquashUpper(t *testing.T, client *ublkdClient, dir, data, index string, lowers []OverlayBDBSConfigLower, patches map[int64]byte) {
	t.Helper()
	require.True(t, t.Run(filepath.Base(dir), func(t *testing.T) {
		file := openRootfsSquashDevice(t, client, filepath.Join(dir, "upper.json"), OverlayBDBSConfig{
			Lowers: lowers,
			Upper:  OverlayBDBSConfigUpper{Data: data, Index: index, Vsize: 1, CreateIfMissing: true, RWType: "hybrid"},
		}, os.O_RDWR)
		for offset, value := range patches {
			_, err := file.WriteAt(bytes.Repeat([]byte{value}, 4096), offset)
			require.NoError(t, err)
		}
		require.NoError(t, file.Sync())
	}))
}

func testRootfsMetadataColdBoot(t *testing.T, root, kernel, repo, templateID string) {
	t.Helper()
	global.stateDir, global.runtimeDir = filepath.Join(root, "state"), filepath.Join(root, "run")
	const id = "metadata"
	path := filepath.Join(root, "input.json")
	raw, err := json.Marshal(templateFile{SandboxID: id, Template: templateRef{Repo: repo, TemplateID: templateID}})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, raw, 0600))
	layout := newSandboxLayout(id)
	defer func() {
		if pathExists(layout.home) {
			require.NoError(t, runDelete(context.Background(), id))
		}
	}()
	require.NoError(t, runCreate(t.Context(), &createOptions{templateFile: path, kernel: kernel}))
	state, err := readState(layout.home)
	require.NoError(t, err)
	require.NotEmpty(t, state.RootfsMetadataSHA256)
	require.NotNil(t, state.Rootfs)
	require.Nil(t, state.Snapfiles)
	require.Empty(t, state.SharedSnapfiles)
	require.False(t, isMounted(layout.mountPoint))
	devices, err := newUblkdClient(global.ublkdSocket).List(t.Context())
	require.NoError(t, err)
	require.Len(t, devices, 1, "the disposable daemon must only own the rootfs device")
	require.Equal(t, state.Rootfs.DevID, devices[0].DevID)
	defer func() {
		if t.Failed() {
			serial, _ := os.ReadFile(layout.serialLog)
			t.Logf("guest serial output: %s", serial)
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if marker := os.Getenv("FSB_TEST_PACK_BOOT_MARKER"); marker != "" {
		require.NoError(t, waitSerialFor(ctx, layout.serialLog, marker, 25*time.Second))
		return
	}
	require.Eventually(t, func() bool {
		probe, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		_, err := probeRootfsHelper(probe, filepath.Join(layout.runtime, "guest-control.sock"), 1234)
		return err == nil
	}, 25*time.Second, 300*time.Millisecond, "guest helper did not respond after cold boot")
}
