package firecracker

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	registrytest "github.com/google/go-containerregistry/pkg/registry"
	"github.com/opencontainers/go-digest"
	specs "github.com/opencontainers/image-spec/specs-go"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/registry/remote/auth"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/observability/observabilitytest"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

func TestCheckpointDestination(t *testing.T) {
	dest, err := checkpointDestination("r.example/opensandbox-snapshot/checkpoints", "abc")
	require.NoError(t, err)
	require.Equal(t, "r.example/opensandbox-snapshot/checkpoints:abc", dest)
	for _, value := range []string{"", "r.example/ns/r:mutable", "r.example/ns/r@sha256:abc", "http://r.example/ns/r"} {
		_, err = checkpointDestination(value, "abc")
		require.Error(t, err, value)
	}
}
func TestOCIResumeRejectsAnotherSandboxAndTemplateUse(t *testing.T) {
	ref := "oci://r.example/ns/r@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	config := &fastletapi.RuntimeSandboxConfig{}
	config.Identity.Namespace = "test"
	config.Identity.SandboxUID = "owner"
	config.Desired.Restore = &fastletapi.RestoreSpec{ManifestRef: ref, ArtifactDigest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
	raw, err := json.Marshal(map[string]any{"platform": map[string]any{"checkpoint": map[string]string{"sandboxUID": "owner", "namespace": "test"}}})
	require.NoError(t, err)
	var metadata ociRestoreMetadata
	require.NoError(t, json.Unmarshal(raw, &metadata))
	require.NoError(t, validateOCIResumeOwner(metadata, config))
	config.Identity.SandboxUID = "other"
	require.ErrorIs(t, validateOCIResumeOwner(metadata, config), ErrInvalidConfig)
	config.Identity.SandboxUID = "owner"
	config.Desired.Restore = nil
	require.ErrorIs(t, validateOCIResumeOwner(metadata, config), ErrInvalidConfig)
}
func TestOCICheckpointRestoreReferenceBoundToDigest(t *testing.T) {
	sum := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	ref := "oci://r.example/ns/r@sha256:" + sum
	spec := fastletapi.SandboxDesiredSpec{Restore: &fastletapi.RestoreSpec{ManifestRef: ref, ArtifactDigest: sum}}
	got, err := restoreReference(spec)
	require.NoError(t, err)
	require.Equal(t, ref, got)
	spec.Restore.ArtifactDigest = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	_, err = restoreReference(spec)
	require.ErrorIs(t, err, ErrInvalidConfig)
	spec.Restore.ManifestRef = "oci://r.example/ns/r:tag"
	_, err = restoreReference(spec)
	require.ErrorIs(t, err, ErrInvalidConfig)
}

func TestPrepareOCISnapshotKeepsNativeFlowIndependentOfRegistry(t *testing.T) {
	dir := t.TempDir()
	state := &SandboxState{}
	state.Config.Identity.SandboxUID = "sandbox-1"
	state.Config.Identity.Namespace = "test"
	state.Phase = PhaseRunning
	state.Config.Desired.Image = "native:golden"
	require.NoError(t, saveState(dir, state))
	plan := dumpPlan{sandboxDir: dir, snapshotID: "checkpoint-id"}
	enabled, err := prepareOCISnapshot(plan)
	require.NoError(t, err)
	require.False(t, enabled)
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
	state.Config.Desired.Image = "oci://registry.example/templates/alpine:build"
	require.NoError(t, saveState(dir, state))
	t.Setenv(ociSnapshotRepositoryEnv, "")
	destination, err := checkpointDestinationForSource(state.Config.Desired.Image, plan.snapshotID)
	require.NoError(t, err)
	require.Equal(t, "registry.example/templates/alpine:checkpoint-id", destination)
	enabled, err = prepareOCISnapshot(plan)
	require.NoError(t, err)
	require.True(t, enabled, "default OCI pause must not require an extra environment variable")
	t.Setenv(ociSnapshotRepositoryEnv, "registry.example/snapshots/checkpoints")
	destination, err = checkpointDestinationForSource(state.Config.Desired.Image, plan.snapshotID)
	require.NoError(t, err)
	require.Equal(t, "registry.example/snapshots/checkpoints:checkpoint-id", destination)
	enabled, err = prepareOCISnapshot(plan)
	require.NoError(t, err)
	require.True(t, enabled)
	t.Setenv(ociSnapshotRepositoryEnv, "registry.example/snapshots/checkpoints:mutable")
	_, err = prepareOCISnapshot(plan)
	require.ErrorIs(t, err, ErrInvalidConfig)
}

func TestPublishOCISnapshotCleansStagingWhenPreparationFails(t *testing.T) {
	root := t.TempDir()
	d := &Driver{config: firecrackerConfigForTest(t, root)}
	stateDir := filepath.Join(root, sandboxStateDir, "source")
	state := &SandboxState{Config: fastletapi.RuntimeSandboxConfig{Identity: fastletapi.SandboxIdentity{SandboxUID: "source", Namespace: "tenant"}}}
	state.Config.Desired.Image = "oci://r.example/templates/base:seed"
	state.Phase = PhaseRunning
	require.NoError(t, os.MkdirAll(stateDir, 0o750))
	require.NoError(t, saveState(stateDir, state))

	// Force the ownership metadata write to fail even when tests run as root.
	staging := filepath.Join(root, "staging")
	require.NoError(t, os.Mkdir(staging, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(staging, "memory.snap"), []byte("partial snapshot"), 0o600))
	require.NoError(t, os.Mkdir(filepath.Join(staging, ".pack-owner.json"), 0o700))
	_, err := d.publishOCISnapshot(t.Context(), dumpPlan{sandboxDir: stateDir, staging: staging, snapshotID: "snapshot"}, 1, fastletapi.SnapshotKindTemplate, nil)
	require.ErrorContains(t, err, ".pack-owner.json")
	_, statErr := os.Stat(staging)
	require.ErrorIs(t, statErr, os.ErrNotExist)
}

func TestDisabledOCIRejectsLiveSnapshotBeforeDump(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "false")
	fixture := newSnapshotDriverFixture(t)
	fixture.sandboxSpec.Desired.Image = "oci://r.example/ns/template:base"
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)
	_, err := fixture.driver.CreateSnapshot(t.Context(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "live-snapshot", Kind: fastletapi.SnapshotKindTemplate,
	})
	require.ErrorIs(t, err, ErrInvalidConfig)
	require.ErrorContains(t, err, "FAST_SANDBOX_OCI_ENABLED=true")
	require.Empty(t, fixture.server.snapshotDumps)
	require.True(t, fixture.server.running)
}

func TestCheckpointCredentialsSeparateParentReadAndDestinationWrite(t *testing.T) {
	installOCIRegistryConfig(t,
		registryconfig.Credential{Host: "r.example", RepositoryPrefix: "templates", Username: "parent-reader", Password: "read-secret"},
		registryconfig.Credential{Host: "other.example", RepositoryPrefix: "templates", Username: "other-reader", Password: "other-secret"},
		registryconfig.Credential{Host: "r.example", RepositoryPrefix: "checkpoints", IdentityToken: "checkpoint-read-token", WriteUsername: "writer", WritePassword: "write-secret"},
	)
	credentials, err := checkpointCredentials("r.example/checkpoints/sandbox:pause")
	require.NoError(t, err)
	for _, test := range []struct {
		reference string
		want      auth.Credential
	}{
		{"r.example/checkpoints/sandbox:pause_rootfs", auth.Credential{Username: "writer", Password: "write-secret"}},
		{"r.example/templates/base:rootfs", auth.Credential{Username: "parent-reader", Password: "read-secret"}},
		{"other.example/templates/base:rootfs", auth.Credential{Username: "other-reader", Password: "other-secret"}},
		{"public.example/base:rootfs", auth.EmptyCredential},
	} {
		got, err := credentials(context.Background(), test.reference)
		require.NoError(t, err)
		require.Equal(t, test.want, got, test.reference)
	}
	_, err = checkpointCredentials("missing.example/checkpoints/sandbox:pause")
	require.ErrorContains(t, err, "no registry credential")
}

func TestOCITokenOnlyCredentialsFailBeforePacking(t *testing.T) {
	installOCIRegistryConfig(t, registryconfig.Credential{Host: "r.example", IdentityToken: "private-token"})
	_, err := checkpointCredentials("r.example/checkpoints/sandbox:pause")
	require.ErrorContains(t, err, "identitytoken-only credentials are not supported")
}

func TestCheckpointCacheUsesRestoreReadCredentialAndCleansSecret(t *testing.T) {
	installOCIRegistryConfig(t, registryconfig.Credential{Host: "r.example", RepositoryPrefix: "checkpoints", Username: "reader", Password: "read-secret", WriteUsername: "writer", WritePassword: "write-secret"})
	dir := t.TempDir()
	script := `#!/bin/sh
while [ "$#" -gt 0 ]; do
    if [ "$1" = "--docker-auth-file" ]; then cp "$2" "$CACHE_TEST_AUTH_OUTPUT"; fi
    shift
done
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "fsb-vm"), []byte(script), 0700))
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	output := filepath.Join(dir, "observed-auth.json")
	t.Setenv("CACHE_TEST_AUTH_OUTPUT", output)
	staging := filepath.Join(dir, "staging")
	require.NoError(t, os.Mkdir(staging, 0700))
	d := &Driver{}
	d.config.StateRoot = dir
	published := &ocitemplate.PublishedCheckpoint{Reference: "oci://r.example/checkpoints/sandbox@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
	require.NoError(t, d.cacheOCICheckpoint(context.Background(), staging, "checkpoint-id", published))
	raw, err := os.ReadFile(output)
	require.NoError(t, err)
	require.JSONEq(t, `{"auths":{"r.example/checkpoints/sandbox":{"username":"reader","password":"read-secret"}}}`, string(raw))
	_, err = os.Stat(filepath.Join(staging, "cache-auth.json"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestCheckpointCacheAndPlainHTTPForReferenceUseRegistryConfig(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_PLAIN_HTTP", "")
	installOCIRegistryConfig(t,
		registryconfig.Credential{Host: "bench-registry.ns.svc:5000", PlainHTTP: true},
		registryconfig.Credential{Host: "secure.example.com", Username: "u", Password: "p"},
	)
	for _, tc := range []struct {
		ref  string
		want bool
	}{
		{"oci://bench-registry.ns.svc:5000/checkpoints/sb:snap-1", true},
		{"bench-registry.ns.svc:5000/checkpoints/sb:snap-1", true},
		{"oci://secure.example.com/checkpoints/sb:snap-1", false},
		{"oci://unconfigured.example.com/checkpoints/sb:snap-1", false},
	} {
		got, err := ociPlainHTTPForReference(tc.ref)
		require.NoError(t, err, tc.ref)
		require.Equal(t, tc.want, got, tc.ref)
	}

	dir := t.TempDir()
	argsOut := filepath.Join(dir, "cache-args.txt")
	t.Setenv("CACHE_TEST_ARGS_OUTPUT", argsOut)
	script := `#!/bin/sh
printf '%s\n' "$@" > "$CACHE_TEST_ARGS_OUTPUT"
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "fsb-vm"), []byte(script), 0700))
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	staging := filepath.Join(dir, "staging")
	require.NoError(t, os.Mkdir(staging, 0700))
	d := &Driver{}
	d.config.StateRoot = dir
	published := &ocitemplate.PublishedCheckpoint{Reference: "oci://bench-registry.ns.svc:5000/checkpoints/sandbox@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
	require.NoError(t, d.cacheOCICheckpoint(context.Background(), staging, "checkpoint-id", published))
	raw, err := os.ReadFile(argsOut)
	require.NoError(t, err)
	require.Contains(t, strings.Split(strings.TrimSpace(string(raw)), "\n"), "--plain-http")
}

func TestOCIPlainHTTPForReferencePropagatesConfigErrors(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_PLAIN_HTTP", "")

	t.Run("missing-file", func(t *testing.T) {
		t.Setenv("FAST_SANDBOX_REGISTRY_CONFIG_PATH", filepath.Join(t.TempDir(), "missing.json"))
		_, err := ociPlainHTTPForReference("oci://bench-registry.ns.svc:5000/checkpoints/sb:snap-1")
		require.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("malformed-json", func(t *testing.T) {
		badPath := filepath.Join(t.TempDir(), "registry.json")
		require.NoError(t, os.WriteFile(badPath, []byte("{not-json"), 0600))
		t.Setenv("FAST_SANDBOX_REGISTRY_CONFIG_PATH", badPath)
		_, err := ociPlainHTTPForReference("oci://bench-registry.ns.svc:5000/checkpoints/sb:snap-1")
		require.ErrorContains(t, err, "decode compiled registry configuration")
	})
}

func TestPublishPreparedOCISnapshotRejectsMixedHTTPAndHTTPS(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_PLAIN_HTTP", "")
	installOCIRegistryConfig(t,
		registryconfig.Credential{Host: "http-registry.ns.svc:5000", PlainHTTP: true},
		registryconfig.Credential{Host: "https.example.com", Username: "u", Password: "p"},
	)

	for _, tc := range []struct {
		name        string
		source      string
		destination string
	}{
		{
			name:        "http-source-to-https-destination",
			source:      "oci://http-registry.ns.svc:5000/templates/base:v1",
			destination: "https.example.com/checkpoints/sb:snap-1",
		},
		{
			name:        "https-source-to-http-destination",
			source:      "oci://https.example.com/templates/base:v1",
			destination: "http-registry.ns.svc:5000/checkpoints/sb:snap-1",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			staging := filepath.Join(t.TempDir(), "staging")
			require.NoError(t, os.Mkdir(staging, 0700))
			d := &Driver{}
			_, err := d.publishPreparedOCISnapshot(context.Background(), dumpPlan{staging: staging, snapshotID: "snap-1"}, 1, fastletapi.SnapshotKindCheckpoint, ociPublication{
				source:      tc.source,
				destination: tc.destination,
			}, nil)
			require.ErrorIs(t, err, ErrInvalidConfig)
			require.ErrorContains(t, err, "must use the same protocol")
		})
	}
}

func TestDriverSupportsPublishingLocalConsume(t *testing.T) {
	d := &Driver{}
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "")
	require.False(t, d.SupportsPublishingLocalConsume())
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "false")
	require.False(t, d.SupportsPublishingLocalConsume())
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
	require.True(t, d.SupportsPublishingLocalConsume())
}

type fakePublishCLIConfig struct {
	eventsFile   string
	pinFail      bool
	stateRoot    string
	packArgsFile string
	packStderr   string
}

func installFakePublishCLI(t *testing.T, cfg fakePublishCLIConfig) {
	t.Helper()
	binDir := t.TempDir()
	pinFailVal := "0"
	if cfg.pinFail {
		pinFailVal = "1"
	}
	script := `#!/bin/sh
set -eu
cmd=""
pin_dir=""
bundle_dir=""
for arg in "$@"; do
    if [ "$arg" = "pack" ] || [ "$arg" = "cache-checkpoint" ] || [ "$arg" = "cleanup-pack" ]; then
        cmd="$arg"
    fi
done
prev=""
for arg in "$@"; do
    if [ "$prev" = "--pin-dir" ]; then pin_dir="$arg"; fi
    if [ "$prev" = "--bundle-dir" ]; then bundle_dir="$arg"; fi
    prev="$arg"
done
case "$cmd" in
    pack)
        if [ -n "${TEST_OCI_EVENTS_FILE:-}" ]; then echo "pack" >> "$TEST_OCI_EVENTS_FILE"; fi
        if [ -n "${TEST_OCI_PACK_ARGS_FILE:-}" ]; then printf '%s\n' "$@" > "$TEST_OCI_PACK_ARGS_FILE"; fi
        if [ -n "${TEST_OCI_PACK_STDERR:-}" ]; then printf '%s\n' "$TEST_OCI_PACK_STDERR" >&2; fi
        ;;
    cache-checkpoint)
        if [ -n "$pin_dir" ]; then
            if [ -n "${TEST_OCI_EVENTS_FILE:-}" ]; then echo "cache-checkpoint:pin:$pin_dir" >> "$TEST_OCI_EVENTS_FILE"; fi
            if [ "$TEST_OCI_PIN_FAIL" = "1" ]; then
                echo "link: invalid cross-device link (EXDEV)" >&2
                exit 1
            fi
            mkdir -p "$pin_dir/manifests" "$pin_dir/blobs"
            echo "pinned" > "$pin_dir/manifests/manifest.pin"
        else
            if [ -n "${TEST_OCI_EVENTS_FILE:-}" ]; then echo "cache-checkpoint:post" >> "$TEST_OCI_EVENTS_FILE"; fi
        fi
        ;;
    cleanup-pack)
        if [ -n "${TEST_OCI_EVENTS_FILE:-}" ]; then echo "cleanup-pack:$bundle_dir" >> "$TEST_OCI_EVENTS_FILE"; fi
        rm -f "$bundle_dir/.pack-resources-active"
        ;;
    *)
        echo "unexpected fsb-vm command: $*" >&2
        exit 2
        ;;
esac
`
	require.NoError(t, os.WriteFile(filepath.Join(binDir, "fsb-vm"), []byte(script), 0o755))
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("TEST_OCI_EVENTS_FILE", cfg.eventsFile)
	t.Setenv("TEST_OCI_PIN_FAIL", pinFailVal)
	t.Setenv("TEST_OCI_STATE_ROOT", cfg.stateRoot)
	t.Setenv("TEST_OCI_PACK_ARGS_FILE", cfg.packArgsFile)
	t.Setenv("TEST_OCI_PACK_STDERR", cfg.packStderr)
}

func stagePackedFullCheckpoint(t *testing.T, staging, snapshotID string, extraRemoteSources map[string]string, removeBlob digest.Digest) (int64, digest.Digest) {
	t.Helper()
	vmManifest := []byte(`{
		"schemaVersion":1,"runtime":"firecracker",
		"machine":{"vcpuCount":2,"memoryMiB":512,"rootfsSizeMiB":1024,"rootfsDrivePath":"rootfs.img"},
		"kernel":{"version":"6.1.177","cmdline":"root=/dev/vda rw"},
		"compatibility":{"cpuArch":"x86_64","firecrackerVersion":"1.17.0","cpuTemplate":"none","vendor":"GenuineIntel","cpuFamily":6,"cpuModel":85,"cpuStepping":4},
		"platform":{"checkpoint":{"sandboxUID":"sb-1","namespace":"tenant-a"},"resourceLimits":{"cpu":"2","memory":"1Gi"}}
	}`)
	require.NoError(t, os.WriteFile(filepath.Join(staging, snapshotManifestName), vmManifest, 0o600))

	artifactsDir := filepath.Join(staging, "artifacts", "snapshot_"+snapshotID)
	require.NoError(t, os.MkdirAll(filepath.Join(artifactsDir, "manifest"), 0o750))
	require.NoError(t, os.MkdirAll(filepath.Join(artifactsDir, "blobs", "sha256"), 0o750))

	cfgBytes := []byte(`{"architecture":"amd64","os":"linux"}`)
	cfgDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageConfig, cfgBytes)
	layerBytes := []byte("checkpoint-layer-payload-bytes")
	layerDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, layerBytes)
	snapLayerBytes := []byte("snapfiles-layer-payload")
	snapLayerDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, snapLayerBytes)

	writeBlob := func(d oci.Descriptor, b []byte) {
		if removeBlob != "" && d.Digest == removeBlob {
			return
		}
		require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "blobs", "sha256", d.Digest.Encoded()), b, 0o640))
	}
	writeBlob(cfgDesc, cfgBytes)
	writeBlob(layerDesc, layerBytes)
	writeBlob(snapLayerDesc, snapLayerBytes)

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
		Layers:    []oci.Descriptor{snapLayerDesc},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "manifest", "root.json"), rootManifest, 0o640))
	require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "manifest", "snap.json"), snapManifest, 0o640))

	indexRaw, err := json.Marshal(map[string]any{
		"images": []map[string]string{
			{"name": "snapshot:" + snapshotID + "_rootfs", "manifest_file": "root.json", "manifest_digest": digest.FromBytes(rootManifest).String()},
			{"name": "snapshot:" + snapshotID + "_snapfiles", "manifest_file": "snap.json", "manifest_digest": digest.FromBytes(snapManifest).String()},
		},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "manifest", "index.json"), indexRaw, 0o640))

	if len(extraRemoteSources) > 0 {
		rawSources, err := json.Marshal(extraRemoteSources)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, ocitemplate.RemoteSourcesName), rawSources, 0o600))
	}
	return int64(len(cfgBytes) + len(layerBytes) + len(snapLayerBytes)), layerDesc.Digest
}

func stagePackedRootfsOnly(t *testing.T, staging, snapshotID string) int64 {
	t.Helper()
	vmManifest := []byte(`{
		"schemaVersion":1,"runtime":"firecracker",
		"machine":{"vcpuCount":2,"memoryMiB":512,"rootfsSizeMiB":1024,"rootfsDrivePath":"rootfs.img"},
		"kernel":{"version":"6.1.177","cmdline":"root=/dev/vda rw"},
		"compatibility":{"cpuArch":"x86_64","firecrackerVersion":"1.17.0"},
		"platform":{"snapshotMode":"rootfsOnly","resourceLimits":{"cpu":"4","memory":"2Gi"}}
	}`)
	require.NoError(t, os.WriteFile(filepath.Join(staging, snapshotManifestName), vmManifest, 0o600))

	artifactsDir := filepath.Join(staging, "artifacts", "snapshot_"+snapshotID)
	require.NoError(t, os.MkdirAll(filepath.Join(artifactsDir, "manifest"), 0o750))
	require.NoError(t, os.MkdirAll(filepath.Join(artifactsDir, "blobs", "sha256"), 0o750))

	encodedConfig, err := ocitemplate.EncodeRootfsConfig(
		[]byte(`{"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":[]}}`),
		vmManifest, nil,
	)
	require.NoError(t, err)
	cfgDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageConfig, encodedConfig)
	layerBytes := []byte("rootfs-only-layer-bytes")
	layerDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, layerBytes)
	require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "blobs", "sha256", cfgDesc.Digest.Encoded()), encodedConfig, 0o640))
	require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "blobs", "sha256", layerDesc.Digest.Encoded()), layerBytes, 0o640))

	manifestBytes, err := json.Marshal(oci.Manifest{
		Versioned:   specs.Versioned{SchemaVersion: 2},
		MediaType:   oci.MediaTypeImageManifest,
		Config:      cfgDesc,
		Layers:      []oci.Descriptor{layerDesc},
		Annotations: map[string]string{ocitemplate.AnnotationRootfsMetadata: ocitemplate.RootfsMetadataVersion},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "manifest", "root.json"), manifestBytes, 0o640))
	indexRaw, err := json.Marshal(map[string]any{
		"images": []map[string]string{
			{"name": "snapshot:" + snapshotID + "_rootfs", "manifest_file": "root.json", "manifest_digest": digest.FromBytes(manifestBytes).String()},
		},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "manifest", "index.json"), indexRaw, 0o640))
	return int64(len(encodedConfig) + len(layerBytes))
}

func readEventLines(t *testing.T, path string) []string {
	t.Helper()
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "\n")
}

func TestPublishPreparedOCISnapshotPrePublishPinAndOnPublishing(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
	t.Setenv("FAST_SANDBOX_OCI_PLAIN_HTTP", "true")

	for _, tc := range []struct {
		name       string
		rootfsOnly bool
		kind       fastletapi.SnapshotKind
		wantMode   fastletapi.SnapshotMode
		wantLimits *fastletapi.SandboxResourceVector
	}{
		{
			name:       "full-checkpoint",
			rootfsOnly: false,
			kind:       fastletapi.SnapshotKindCheckpoint,
			wantMode:   fastletapi.SnapshotModeFull,
			wantLimits: &fastletapi.SandboxResourceVector{CPU: "2", Memory: "1Gi"},
		},
		{
			name:       "rootfs-only-template",
			rootfsOnly: true,
			kind:       fastletapi.SnapshotKindTemplate,
			wantMode:   fastletapi.SnapshotModeRootfsOnly,
			wantLimits: &fastletapi.SandboxResourceVector{CPU: "4", Memory: "2Gi"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var pushRequests atomic.Int32
			regHandler := registrytest.New()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost || r.Method == http.MethodPut || r.Method == http.MethodPatch {
					pushRequests.Add(1)
				}
				regHandler.ServeHTTP(w, r)
			}))
			defer server.Close()

			host := strings.TrimPrefix(server.URL, "http://")
			installOCIRegistryConfig(t, registryconfig.Credential{Host: host, PlainHTTP: true})

			stateRoot := t.TempDir()
			staging := filepath.Join(stateRoot, snapshotStagingDir, "pod-a", "snap-1")
			require.NoError(t, os.MkdirAll(staging, 0o700))
			if tc.rootfsOnly {
				stagePackedRootfsOnly(t, staging, "snap-1")
			} else {
				stagePackedFullCheckpoint(t, staging, "snap-1", nil, "")
			}

			eventsFile := filepath.Join(t.TempDir(), "events.log")
			installFakePublishCLI(t, fakePublishCLIConfig{eventsFile: eventsFile, stateRoot: stateRoot})

			d := &Driver{}
			d.config.StateRoot = stateRoot
			d.podUID = "pod-a"

			var observed runtimecontract.SnapshotPublishingInfo
			var onPubCalls int
			result, err := d.publishPreparedOCISnapshot(t.Context(), dumpPlan{
				staging:    staging,
				snapshotID: "snap-1",
			}, 4096, tc.kind, ociPublication{
				source:      "oci://" + host + "/ns/base:v1",
				destination: host + "/ns/base:snap-1",
			}, func(info runtimecontract.SnapshotPublishingInfo) {
				onPubCalls++
				observed = info
				require.Zero(t, pushRequests.Load(), "OnPublishing must fire before registry push starts")
				require.DirExists(t, filepath.Join(staging, ".cache-pins"), "pin dir must be populated before OnPublishing")
			})
			require.NoError(t, err)
			require.Equal(t, 1, onPubCalls)
			require.True(t, observed.LocalConsumable)
			require.Equal(t, result.ManifestRef, observed.ManifestRef)
			require.Equal(t, result.ArtifactDigest, observed.ArtifactDigest)
			require.Equal(t, int64(4096), observed.SizeBytes)
			require.Equal(t, tc.wantMode, observed.Mode)
			require.Equal(t, tc.wantLimits, observed.ResourceLimits)
			require.Equal(t, tc.wantLimits, result.ResourceLimits)
			require.Positive(t, pushRequests.Load())

			events := readEventLines(t, eventsFile)
			require.Len(t, events, 2, "must run pack then pre-publish pin, without redundant post-push cache")
			require.Equal(t, "pack", events[0])
			require.Equal(t, "cache-checkpoint:pin:"+filepath.Join(staging, ".cache-pins"), events[1])
			// Pin handoff: .cache-pins and pin budget remain intact until control-plane ack calls DeleteSnapshot.
			require.DirExists(t, filepath.Join(staging, ".cache-pins"), "pins must survive until control-plane ack")
			require.FileExists(t, filepath.Join(staging, publishTaskFileName))
			require.NoDirExists(t, filepath.Join(staging, "artifacts"), "bulky staging artifacts must be pruned after push")

			d.publishingMu.Lock()
			require.Equal(t, 1, d.publishingTasks)
			require.Positive(t, d.publishingPinnedBytes)
			d.publishingMu.Unlock()

			require.NoError(t, d.DeleteSnapshot(t.Context(), "snap-1"))
			require.NoDirExists(t, staging, "staging and pins must be cleaned after DeleteSnapshot ack")

			d.publishingMu.Lock()
			require.Zero(t, d.publishingTasks)
			require.Zero(t, d.publishingPinnedBytes)
			d.publishingMu.Unlock()
		})
	}
}

func TestPublishPreparedOCISnapshotDegradesFailClosed(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
	t.Setenv("FAST_SANDBOX_OCI_PLAIN_HTTP", "true")

	runDegraded := func(t *testing.T, name string, configure func(t *testing.T, d *Driver, staging string, dstHost string) (pinFail bool, cleanup func())) {
		t.Run(name, func(t *testing.T) {
			regHandler := registrytest.New()
			server := httptest.NewServer(regHandler)
			defer server.Close()
			host := strings.TrimPrefix(server.URL, "http://")
			installOCIRegistryConfig(t, registryconfig.Credential{Host: host, PlainHTTP: true})

			stateRoot := t.TempDir()
			staging := filepath.Join(stateRoot, snapshotStagingDir, "pod-a", "snap-deg")
			require.NoError(t, os.MkdirAll(staging, 0o700))

			d := &Driver{}
			d.config.StateRoot = stateRoot
			d.podUID = "pod-a"

			pinFail, cleanup := configure(t, d, staging, host)
			if cleanup != nil {
				defer cleanup()
			}

			eventsFile := filepath.Join(t.TempDir(), "events.log")
			installFakePublishCLI(t, fakePublishCLIConfig{eventsFile: eventsFile, pinFail: pinFail, stateRoot: stateRoot})

			var observed runtimecontract.SnapshotPublishingInfo
			result, err := d.publishPreparedOCISnapshot(t.Context(), dumpPlan{
				staging:    staging,
				snapshotID: "snap-deg",
			}, 1024, fastletapi.SnapshotKindTemplate, ociPublication{
				source:      "oci://" + host + "/ns/base:v1",
				destination: host + "/ns/base:snap-deg",
			}, func(info runtimecontract.SnapshotPublishingInfo) {
				observed = info
			})
			require.NoError(t, err)
			require.False(t, observed.LocalConsumable)
			require.Empty(t, observed.ManifestRef)
			require.NotEmpty(t, result.ManifestRef)
			require.NotEmpty(t, result.ArtifactDigest)

			events := readEventLines(t, eventsFile)
			require.Contains(t, events, "cache-checkpoint:post", "degraded path must fall back to post-push cache population")
		})
	}

	runDegraded(t, "pin-failure-exdev", func(t *testing.T, _ *Driver, staging, _ string) (bool, func()) {
		stagePackedFullCheckpoint(t, staging, "snap-deg", nil, "")
		return true, nil
	})

	runDegraded(t, "over-concurrency-limit", func(t *testing.T, d *Driver, staging, _ string) (bool, func()) {
		stagePackedFullCheckpoint(t, staging, "snap-deg", nil, "")
		d.maxPublishingTasks = 1
		release, ok := d.reservePublishingPinBudget(10)
		require.True(t, ok)
		return false, release
	})

	runDegraded(t, "over-pinned-bytes-budget", func(t *testing.T, d *Driver, staging, _ string) (bool, func()) {
		stagePackedFullCheckpoint(t, staging, "snap-deg", nil, "")
		d.maxPublishingPinBytes = 1
		return false, nil
	})

	runDegraded(t, "blob-cache-disabled", func(t *testing.T, _ *Driver, staging, _ string) (bool, func()) {
		t.Setenv("FAST_SANDBOX_OCI_BLOB_CACHE_SIZE_BYTES", "0")
		stagePackedFullCheckpoint(t, staging, "snap-deg", nil, "")
		return false, nil
	})

	runDegraded(t, "cross-registry-streaming-parent", func(t *testing.T, _ *Driver, staging, dstHost string) (bool, func()) {
		srcServer := httptest.NewServer(registrytest.New())
		t.Cleanup(srcServer.Close)
		srcHost := strings.TrimPrefix(srcServer.URL, "http://")
		installOCIRegistryConfig(t,
			registryconfig.Credential{Host: dstHost, PlainHTTP: true},
			registryconfig.Credential{Host: srcHost, PlainHTTP: true},
		)
		layerBytes := []byte("checkpoint-layer-payload-bytes")
		layerDesc := content.NewDescriptorFromBytes(oci.MediaTypeImageLayer, layerBytes)
		srcRepo, _, err := ocitemplate.Repository(srcHost+"/parent/base:v1", nil, ocitemplate.WithPlainHTTP(true))
		require.NoError(t, err)
		require.NoError(t, srcRepo.Blobs().Push(t.Context(), layerDesc, strings.NewReader(string(layerBytes))))

		stagePackedFullCheckpoint(t, staging, "snap-deg", map[string]string{
			layerDesc.Digest.String(): srcHost + "/parent/base",
		}, layerDesc.Digest)
		return false, nil
	})
}

func TestPublishPreparedOCISnapshotCheckpointRetriesAndKeepsStagingPinned(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
	t.Setenv("FAST_SANDBOX_OCI_PLAIN_HTTP", "true")

	t.Run("checkpoint-retries-and-succeeds", func(t *testing.T) {
		var manifestPutAttempts atomic.Int32
		var stagingSeenOnFailure atomic.Int32
		var staging string
		var d *Driver

		regHandler := registrytest.New()
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/manifests/") {
				if manifestPutAttempts.Add(1) <= 2 {
					if _, statErr := os.Stat(filepath.Join(staging, ".cache-pins")); statErr == nil {
						stagingSeenOnFailure.Add(1)
					}
					d.publishingMu.Lock()
					tasks := d.publishingTasks
					d.publishingMu.Unlock()
					require.Equal(t, 1, tasks, "pin budget must remain held across retries")
					// Return a non-ORAS-retried status so PushPrepared returns an error
					// and exercises publishPreparedOCISnapshot's own backoff retry loop.
					http.Error(w, "transient registry error", http.StatusBadRequest)
					return
				}
			}
			regHandler.ServeHTTP(w, r)
		}))
		defer server.Close()
		host := strings.TrimPrefix(server.URL, "http://")
		installOCIRegistryConfig(t, registryconfig.Credential{Host: host, PlainHTTP: true})

		stateRoot := t.TempDir()
		staging = filepath.Join(stateRoot, snapshotStagingDir, "pod-a", "ckpt-retry")
		require.NoError(t, os.MkdirAll(staging, 0o700))
		stagePackedFullCheckpoint(t, staging, "ckpt-retry", nil, "")

		eventsFile := filepath.Join(t.TempDir(), "events.log")
		installFakePublishCLI(t, fakePublishCLIConfig{eventsFile: eventsFile, stateRoot: stateRoot})

		d = &Driver{
			ociPushRetryInitial: 10 * time.Millisecond,
			ociPushRetryMax:     20 * time.Millisecond,
		}
		d.config.StateRoot = stateRoot
		d.podUID = "pod-a"

		var observed runtimecontract.SnapshotPublishingInfo
		result, err := d.publishPreparedOCISnapshot(t.Context(), dumpPlan{
			staging:    staging,
			snapshotID: "ckpt-retry",
		}, 2048, fastletapi.SnapshotKindCheckpoint, ociPublication{
			source:      "oci://" + host + "/ns/base:v1",
			destination: host + "/ns/base:ckpt-retry",
		}, func(info runtimecontract.SnapshotPublishingInfo) {
			observed = info
		})
		require.NoError(t, err)
		require.True(t, observed.LocalConsumable)
		require.Equal(t, observed.ManifestRef, result.ManifestRef)
		require.Equal(t, observed.ArtifactDigest, result.ArtifactDigest)
		require.GreaterOrEqual(t, manifestPutAttempts.Load(), int32(3))
		require.EqualValues(t, 2, stagingSeenOnFailure.Load(), "staging and pins must stay intact across transient failures")
		require.DirExists(t, filepath.Join(staging, ".cache-pins"), "pins stay alive until control-plane DeleteSnapshot ack")
		require.NoError(t, d.DeleteSnapshot(t.Context(), "ckpt-retry"))
		require.NoDirExists(t, staging)

		d.publishingMu.Lock()
		require.Zero(t, d.publishingTasks)
		require.Zero(t, d.publishingPinnedBytes)
		d.publishingMu.Unlock()
	})

	t.Run("template-does-not-retry", func(t *testing.T) {
		var manifestPutAttempts atomic.Int32
		regHandler := registrytest.New()
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/manifests/") {
				manifestPutAttempts.Add(1)
				http.Error(w, "registry error", http.StatusBadRequest)
				return
			}
			regHandler.ServeHTTP(w, r)
		}))
		defer server.Close()
		host := strings.TrimPrefix(server.URL, "http://")
		installOCIRegistryConfig(t, registryconfig.Credential{Host: host, PlainHTTP: true})

		stateRoot := t.TempDir()
		staging := filepath.Join(stateRoot, snapshotStagingDir, "pod-a", "tpl-noretry")
		require.NoError(t, os.MkdirAll(staging, 0o700))
		stagePackedFullCheckpoint(t, staging, "tpl-noretry", nil, "")

		eventsFile := filepath.Join(t.TempDir(), "events.log")
		installFakePublishCLI(t, fakePublishCLIConfig{eventsFile: eventsFile, stateRoot: stateRoot})

		d := &Driver{ociPushRetryInitial: 5 * time.Millisecond, ociPushRetryMax: 10 * time.Millisecond}
		d.config.StateRoot = stateRoot
		d.podUID = "pod-a"

		_, err := d.publishPreparedOCISnapshot(t.Context(), dumpPlan{
			staging:    staging,
			snapshotID: "tpl-noretry",
		}, 2048, fastletapi.SnapshotKindTemplate, ociPublication{
			source:      "oci://" + host + "/ns/base:v1",
			destination: host + "/ns/base:tpl-noretry",
		}, nil)
		require.Error(t, err)
		require.EqualValues(t, 1, manifestPutAttempts.Load(), "Template snapshots must not retry failed pushes")
		require.NoDirExists(t, staging)
	})
}

func TestPublishPreparedOCISnapshotCancelPublishingReleasesStaging(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
	t.Setenv("FAST_SANDBOX_OCI_PLAIN_HTTP", "true")

	pushStarted := make(chan struct{})
	var startOnce sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		startOnce.Do(func() { close(pushStarted) })
		<-r.Context().Done()
	}))
	defer server.Close()
	host := strings.TrimPrefix(server.URL, "http://")
	installOCIRegistryConfig(t, registryconfig.Credential{Host: host, PlainHTTP: true})

	stateRoot := t.TempDir()
	staging := filepath.Join(stateRoot, snapshotStagingDir, "pod-a", "ckpt-cancel")
	require.NoError(t, os.MkdirAll(staging, 0o700))
	stagePackedFullCheckpoint(t, staging, "ckpt-cancel", nil, "")

	eventsFile := filepath.Join(t.TempDir(), "events.log")
	installFakePublishCLI(t, fakePublishCLIConfig{eventsFile: eventsFile, stateRoot: stateRoot})

	d := &Driver{ociPushRetryInitial: time.Second, ociPushRetryMax: time.Second}
	d.config.StateRoot = stateRoot
	d.podUID = "pod-a"

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	pubCh := make(chan runtimecontract.SnapshotPublishingInfo, 1)
	errCh := make(chan error, 1)
	go func() {
		_, err := d.publishPreparedOCISnapshot(ctx, dumpPlan{
			staging:    staging,
			snapshotID: "ckpt-cancel",
		}, 1024, fastletapi.SnapshotKindCheckpoint, ociPublication{
			source:      "oci://" + host + "/ns/base:v1",
			destination: host + "/ns/base:ckpt-cancel",
		}, func(info runtimecontract.SnapshotPublishingInfo) {
			pubCh <- info
		})
		errCh <- err
	}()

	var info runtimecontract.SnapshotPublishingInfo
	select {
	case info = <-pubCh:
	case err := <-errCh:
		t.Fatalf("publishPreparedOCISnapshot returned before OnPublishing: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for OnPublishing")
	}
	require.True(t, info.LocalConsumable)
	<-pushStarted
	require.DirExists(t, filepath.Join(staging, ".cache-pins"))

	cancel()
	err := <-errCh
	require.ErrorIs(t, err, context.Canceled)
	require.NoDirExists(t, staging, "canceling checkpoint upload must remove staging and release pins")

	d.publishingMu.Lock()
	require.Zero(t, d.publishingTasks)
	require.Zero(t, d.publishingPinnedBytes)
	d.publishingMu.Unlock()
}

func TestAttachOCILocalOnlyMapsUnavailableError(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
	t.Setenv("FAST_SANDBOX_OCI_PLAIN_HTTP", "true")
	installOCIRegistryConfig(t, registryconfig.Credential{
		Host: "r.example", Username: "reader", Password: "top-secret-password", PlainHTTP: true,
	})

	argsFile := filepath.Join(t.TempDir(), "args.txt")
	t.Setenv("TEST_ATTACH_ARGS_FILE", argsFile)
	binDir := t.TempDir()
	script := `#!/bin/sh
set -eu
printf '%s\n' "$@" > "$TEST_ATTACH_ARGS_FILE"
echo "Error: local artifact unavailable: manifest not found in local cache (top-secret-password)" >&2
exit 1
`
	require.NoError(t, os.WriteFile(filepath.Join(binDir, "fsb-vm"), []byte(script), 0o755))
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	stateRoot := t.TempDir()
	d := &Driver{}
	d.config.StateRoot = stateRoot
	d.podUID = "pod-a"
	image := "oci://r.example/ns/snap@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

	_, _, _, err := d.attachOCI(t.Context(), "sb-local", image, true)
	require.ErrorIs(t, err, runtimecontract.ErrLocalArtifactUnavailable)
	require.NotContains(t, err.Error(), "top-secret-password")
	rawArgs, readErr := os.ReadFile(argsFile)
	require.NoError(t, readErr)
	require.Contains(t, strings.Split(strings.TrimSpace(string(rawArgs)), "\n"), "--local-manifest-only")

	_, _, _, err = d.attachOCI(t.Context(), "sb-remote", image, false)
	require.Error(t, err)
	require.NotErrorIs(t, err, runtimecontract.ErrLocalArtifactUnavailable)
	rawArgs, readErr = os.ReadFile(argsFile)
	require.NoError(t, readErr)
	require.NotContains(t, strings.Split(strings.TrimSpace(string(rawArgs)), "\n"), "--local-manifest-only")
}

func TestRecoverRuntimeResourcesReclaimsOrphanedSnapshotStaging(t *testing.T) {
	stateRoot := t.TempDir()
	d := &Driver{}
	d.config.StateRoot = stateRoot
	d.podUID = "pod-a"

	eventsFile := filepath.Join(t.TempDir(), "events.log")
	installFakePublishCLI(t, fakePublishCLIConfig{eventsFile: eventsFile, stateRoot: stateRoot})

	// 1. Orphaned staging with hardlink pin into oci/blobs/sha256.
	blobPath := filepath.Join(stateRoot, "oci", "blobs", "sha256", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	require.NoError(t, os.MkdirAll(filepath.Dir(blobPath), 0o750))
	require.NoError(t, os.WriteFile(blobPath, []byte("cached-blob"), 0o600))

	pinnedStaging := snapshotStagingPath(stateRoot, "pod-a", "orphan-pinned", true)
	pinBlobPath := filepath.Join(pinnedStaging, ".cache-pins", "blobs", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	require.NoError(t, os.MkdirAll(filepath.Dir(pinBlobPath), 0o700))
	require.NoError(t, os.Link(blobPath, pinBlobPath))

	info, err := os.Stat(blobPath)
	require.NoError(t, err)
	require.EqualValues(t, 2, info.Sys().(*syscall.Stat_t).Nlink)

	// 2. Orphaned staging with active pack resources requiring cleanup-pack first.
	activePackStaging := snapshotStagingPath(stateRoot, "pod-a", "orphan-active-pack", true)
	require.NoError(t, os.MkdirAll(activePackStaging, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(activePackStaging, ".pack-resources-active"), []byte("1"), 0o600))

	// 3. Another Pod's staging must stay untouched for Janitor/that Pod.
	otherPodStaging := snapshotStagingPath(stateRoot, "other-pod", "other-snap", true)
	require.NoError(t, os.MkdirAll(otherPodStaging, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(otherPodStaging, "keep"), []byte("ok"), 0o600))

	require.NoError(t, d.RecoverRuntimeResources(t.Context(), nil, nil))

	require.NoDirExists(t, pinnedStaging)
	require.NoDirExists(t, activePackStaging)
	require.FileExists(t, filepath.Join(otherPodStaging, "keep"), "recovery must not disturb another Pod's snapshot staging")

	info, err = os.Stat(blobPath)
	require.NoError(t, err)
	require.EqualValues(t, 1, info.Sys().(*syscall.Stat_t).Nlink, "removing orphaned staging must drop hardlink pin back to Nlink=1")

	events := readEventLines(t, eventsFile)
	require.Contains(t, events, "cleanup-pack:"+activePackStaging)
}

func TestRecoverAndResumePublishingTaskAcrossSamePodRestart(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
	t.Setenv("FAST_SANDBOX_OCI_PLAIN_HTTP", "true")

	blockPush := make(chan struct{})
	pushBlocked := make(chan struct{}, 1)
	regHandler := registrytest.New()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/manifests/") {
			select {
			case pushBlocked <- struct{}{}:
			default:
			}
			select {
			case <-blockPush:
			case <-r.Context().Done():
				return
			}
		}
		regHandler.ServeHTTP(w, r)
	}))
	defer server.Close()
	host := strings.TrimPrefix(server.URL, "http://")
	installOCIRegistryConfig(t, registryconfig.Credential{Host: host, PlainHTTP: true})

	stateRoot := t.TempDir()
	staging := snapshotStagingPath(stateRoot, "pod-a", "ckpt-restart", true)
	require.NoError(t, os.MkdirAll(staging, 0o700))
	stagePackedFullCheckpoint(t, staging, "ckpt-restart", nil, "")

	// Also plant a pre-Publishing orphan staging (without .publish-task.json) to confirm it is still reclaimed.
	orphanStaging := snapshotStagingPath(stateRoot, "pod-a", "orphan-pre-pub", true)
	require.NoError(t, os.MkdirAll(orphanStaging, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(orphanStaging, "partial"), []byte("tmp"), 0o600))

	eventsFile := filepath.Join(t.TempDir(), "events.log")
	installFakePublishCLI(t, fakePublishCLIConfig{eventsFile: eventsFile, stateRoot: stateRoot})

	d1 := &Driver{}
	d1.config.StateRoot = stateRoot
	d1.podUID = "pod-a"

	pubCtx, cancelPub := context.WithCancelCause(t.Context())
	var publishedInfo runtimecontract.SnapshotPublishingInfo
	onPubReady := make(chan struct{})
	doneCh := make(chan error, 1)
	go func() {
		_, err := d1.publishPreparedOCISnapshot(pubCtx, dumpPlan{
			staging:    staging,
			snapshotID: "ckpt-restart",
			snapshotIdentity: &fastletapi.SnapshotIdentity{
				SnapshotUID: "uid-ckpt-restart",
				Namespace:   "tenant-a",
				Name:        "ckpt-restart",
				Sandbox:     fastletapi.SandboxIdentity{SandboxUID: "sb-1", Namespace: "tenant-a", Name: "sb-1", FastletPodUID: "pod-a"},
			},
		}, 4096, fastletapi.SnapshotKindCheckpoint, ociPublication{
			source:      "oci://" + host + "/ns/base:v1",
			destination: host + "/ns/base:ckpt-restart",
		}, func(info runtimecontract.SnapshotPublishingInfo) {
			publishedInfo = info
			close(onPubReady)
		})
		doneCh <- err
	}()

	<-onPubReady
	require.True(t, publishedInfo.LocalConsumable)
	<-pushBlocked

	// Simulate graceful shutdown / drain timeout while upload is still blocked.
	cancelPub(runtimecontract.ErrFastletShutdown)
	require.Error(t, <-doneCh)

	// Staging, .cache-pins, and .publish-task.json must all survive shutdown.
	require.DirExists(t, filepath.Join(staging, ".cache-pins"))
	require.FileExists(t, filepath.Join(staging, publishTaskFileName))

	// Construct a fresh Driver in the same Pod (same podUID + stateRoot), unblock registry, and recover.
	close(blockPush)
	d2 := &Driver{}
	d2.config.StateRoot = stateRoot
	d2.podUID = "pod-a"

	tasks, err := d2.RecoverPublishingTasks(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.Equal(t, "uid-ckpt-restart", tasks[0].Identity.SnapshotUID)
	require.Equal(t, "ckpt-restart", tasks[0].SnapshotID)
	require.True(t, tasks[0].LocalConsumable)
	require.False(t, tasks[0].AlreadyPublished)
	require.Empty(t, tasks[0].FailedMessage)

	// Orphan cleanup runs after RecoverPublishingTasks: live staging is protected while pre-Publishing orphan is reclaimed.
	require.NoError(t, d2.RecoverRuntimeResources(t.Context(), nil, nil))
	require.DirExists(t, staging)
	require.NoDirExists(t, orphanStaging)

	// Resume upload and verify byte-identical digest + pin handoff until DeleteSnapshot.
	resumed, err := d2.ResumePublishingTask(t.Context(), "ckpt-restart")
	require.NoError(t, err)
	require.Equal(t, publishedInfo.ManifestRef, resumed.ManifestRef)
	require.Equal(t, publishedInfo.ArtifactDigest, resumed.ArtifactDigest)
	require.DirExists(t, filepath.Join(staging, ".cache-pins"))

	require.NoError(t, d2.DeleteSnapshot(t.Context(), "ckpt-restart"))
	require.NoDirExists(t, staging)
	d2.publishingMu.Lock()
	require.Zero(t, d2.publishingTasks)
	require.Zero(t, d2.publishingPinnedBytes)
	d2.publishingMu.Unlock()
}

func (d *Driver) attachOCI(ctx context.Context, id, image string, localOnly bool) (rootfs, vmstate, memory string, resultErr error) {
	return d.attachOCIInNamespace(ctx, id, image, localOnly, "")
}

func TestRecoverPublishingTaskInvalidatesCorruptedLocalArtifacts(t *testing.T) {
	stateRoot := t.TempDir()
	staging := snapshotStagingPath(stateRoot, "pod-a", "ckpt-corrupt", true)
	require.NoError(t, os.MkdirAll(filepath.Join(staging, ".cache-pins"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(staging, ".cache-pins", "marker"), []byte("1"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(staging, snapshotManifestName), []byte(`{}`), 0o600))
	artifactsDir := filepath.Join(staging, "artifacts", "snapshot_ckpt-corrupt")
	require.NoError(t, os.MkdirAll(filepath.Join(artifactsDir, "manifest"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(artifactsDir, "manifest", "index.json"), []byte(`{}`), 0o600))

	missingBlob := "sha256:9999999999999999999999999999999999999999999999999999999999999999"
	require.NoError(t, writePublishTaskAtomic(staging, persistedPublishTask{
		Identity: fastletapi.SnapshotIdentity{
			SnapshotUID: "uid-corrupt",
			Namespace:   "tenant-a",
			Name:        "ckpt-corrupt",
		},
		SnapshotID:     "ckpt-corrupt",
		Kind:           fastletapi.SnapshotKindCheckpoint,
		Mode:           fastletapi.SnapshotModeFull,
		ProducerPodUID: "pod-a",
		Destination:    "registry.example/ns/base:ckpt-corrupt",
		ArtifactDigest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		Published: &ocitemplate.PublishedCheckpoint{
			Reference:          "oci://registry.example/ns/base@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			RequiredLocalBlobs: []string{missingBlob},
		},
	}))

	d := &Driver{}
	d.config.StateRoot = stateRoot
	d.podUID = "pod-a"

	tasks, err := d.RecoverPublishingTasks(t.Context())
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	require.False(t, tasks[0].LocalConsumable)
	require.Equal(t, "PublishingArtifactCorrupted", tasks[0].FailedReason)
	require.Contains(t, tasks[0].FailedMessage, missingBlob)
	require.NoDirExists(t, staging, "corrupted staging must be reclaimed after invalidation")
}

func TestExpireRetainedPinUsesCleanupSnapshotStagingAndReleasesBudget(t *testing.T) {
	stateRoot := t.TempDir()
	eventsFile := filepath.Join(t.TempDir(), "events.log")
	installFakePublishCLI(t, fakePublishCLIConfig{eventsFile: eventsFile, stateRoot: stateRoot})

	d := &Driver{postPublishPinTTL: 25 * time.Millisecond}
	d.config.StateRoot = stateRoot
	d.podUID = "pod-a"

	staging := snapshotStagingPath(stateRoot, "pod-a", "snap-expire", true)
	require.NoError(t, os.MkdirAll(filepath.Join(staging, ".cache-pins"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(staging, ".pack-resources-active"), []byte("1"), 0o600))

	release, ok := d.reservePublishingPinBudget(4096)
	require.True(t, ok)
	d.retainPublishingPin("snap-expire", staging, release)
	require.True(t, d.HasRetainedPublishingPin("snap-expire"))

	require.Eventually(t, func() bool {
		if d.HasRetainedPublishingPin("snap-expire") {
			return false
		}
		if _, statErr := os.Stat(staging); !os.IsNotExist(statErr) {
			return false
		}
		d.publishingMu.Lock()
		released := d.publishingTasks == 0 && d.publishingPinnedBytes == 0
		d.publishingMu.Unlock()
		return released
	}, 2*time.Second, 10*time.Millisecond)
	require.Contains(t, readEventLines(t, eventsFile), "cleanup-pack:"+staging,
		"expireRetainedPin must invoke cleanupSnapshotStaging to release active pack resources")
}

func TestPushPreparedOCIWithRetryRespectsDetachedCeiling(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
	t.Setenv("FAST_SANDBOX_OCI_PLAIN_HTTP", "true")

	var attempts atomic.Int32
	regHandler := registrytest.New()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/manifests/") {
			attempts.Add(1)
			http.Error(w, "registry outage", http.StatusBadRequest)
			return
		}
		regHandler.ServeHTTP(w, r)
	}))
	defer srv.Close()

	host := strings.TrimPrefix(srv.URL, "http://")
	installOCIRegistryConfig(t, registryconfig.Credential{Host: host, PlainHTTP: true})

	stateRoot := t.TempDir()
	staging := filepath.Join(stateRoot, snapshotStagingDir, "pod-a", "ckpt-ceil")
	require.NoError(t, os.MkdirAll(staging, 0o700))
	stagePackedFullCheckpoint(t, staging, "ckpt-ceil", nil, "")

	eventsFile := filepath.Join(t.TempDir(), "events.log")
	installFakePublishCLI(t, fakePublishCLIConfig{eventsFile: eventsFile, stateRoot: stateRoot})

	d := &Driver{
		ociPushRetryInitial:   5 * time.Millisecond,
		ociPushRetryMax:       10 * time.Millisecond,
		ociPublishMaxDuration: 250 * time.Millisecond,
	}
	d.config.StateRoot = stateRoot
	d.podUID = "pod-a"

	_, pushErr := d.publishPreparedOCISnapshot(t.Context(), dumpPlan{
		staging:    staging,
		snapshotID: "ckpt-ceil",
	}, 2048, fastletapi.SnapshotKindCheckpoint, ociPublication{
		source:      "oci://" + host + "/ns/base:v1",
		destination: host + "/ns/base:ckpt-ceil",
	}, nil)
	require.Error(t, pushErr)
	require.Contains(t, pushErr.Error(), "ceiling")
	require.GreaterOrEqual(t, attempts.Load(), int32(2), "should retry transient failures before hitting detached ceiling")
}

func TestRecoverPublishingTasksErrorDefersOrphanStagingCleanup(t *testing.T) {
	stateRoot := t.TempDir()
	// Make stagingRoot a regular file so os.ReadDir fails cleanly regardless of UID/root.
	stagingRoot := filepath.Join(stateRoot, snapshotStagingDir, "pod-a")
	require.NoError(t, os.MkdirAll(filepath.Dir(stagingRoot), 0o700))
	require.NoError(t, os.WriteFile(stagingRoot, []byte("not-a-dir"), 0o600))

	d := &Driver{}
	d.config.StateRoot = stateRoot
	d.podUID = "pod-a"

	_, err := d.RecoverPublishingTasks(t.Context())
	require.Error(t, err)

	// Swap in a real directory with an orphan staging entry and verify
	// reclaimOrphanedSnapshotStaging defers cleanup while deferStagingOrphanCleanup is set.
	require.NoError(t, os.Remove(stagingRoot))
	preserved := filepath.Join(stagingRoot, "uninspected-staging")
	require.NoError(t, os.MkdirAll(preserved, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(preserved, "keep"), []byte("1"), 0o600))

	d.reclaimOrphanedSnapshotStaging(t.Context(), stateRoot, "pod-a")
	require.FileExists(t, filepath.Join(preserved, "keep"),
		"orphan staging cleanup must be deferred after a failed RecoverPublishingTasks")
}

func assembleSnapshotManifest(stateRoot, ociRoot, staging, sandboxDir string, kind fastletapi.SnapshotKind) (int64, error) {
	return assembleSnapshotManifestWithFiles(stateRoot, ociRoot, staging, sandboxDir, kind, "", "")
}

func TestFinalizeStagedDumpSkipsRelocationForOCISpill(t *testing.T) {
	spans := observabilitytest.Install(t)
	spillDir := t.TempDir()
	staging := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(spillDir, jailedDumpVMStateName), []byte("vmstate"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(spillDir, jailedDumpMemoryName), make([]byte, 8192), 0o600))

	relocated := false
	original := relocateSpilled
	relocateSpilled = func(plan *dumpPlan, source, target string) error {
		relocated = true
		return original(plan, source, target)
	}
	t.Cleanup(func() { relocateSpilled = original })

	plan := dumpPlan{
		staging:     staging,
		spillDir:    spillDir,
		ociSnapshot: true,
		spilled:     true,
	}
	_, dumpSpan := observability.Start(t.Context(), "fastlet.firecracker.snapshot.dump")
	err := finalizeStagedDump(&plan, dumpSpan, spillDir, "")
	dumpSpan.End()
	require.NoError(t, err)
	require.False(t, relocated, "OCI spill dump must not be copied onto StateRoot")
	require.Equal(t, int64(8192), plan.memoryLogicalBytes)
	require.FileExists(t, filepath.Join(spillDir, jailedDumpMemoryName), "spill dir stays intact until fsb-vm pack consumes it")
	require.NoFileExists(t, filepath.Join(staging, memorySnapshotName))

	recorded := spans.Named("fastlet.firecracker.snapshot.dump")
	require.Len(t, recorded, 1)
	require.Contains(t, recorded[0].Attributes(), attribute.Bool("fast_sandbox.spill_direct", true))
	require.Contains(t, recorded[0].Attributes(), attribute.Int64("fast_sandbox.spill_relocate_ms", 0))
}

func TestPublishPreparedOCISnapshotDirectSpillAndPackTimingSpans(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
	t.Setenv("FAST_SANDBOX_OCI_PLAIN_HTTP", "true")
	spans := observabilitytest.Install(t)

	regHandler := registrytest.New()
	server := httptest.NewServer(regHandler)
	defer server.Close()
	host := strings.TrimPrefix(server.URL, "http://")
	installOCIRegistryConfig(t, registryconfig.Credential{Host: host, PlainHTTP: true})

	stateRoot := t.TempDir()
	staging := filepath.Join(stateRoot, snapshotStagingDir, "pod-a", "snap-spill")
	require.NoError(t, os.MkdirAll(staging, 0o700))
	stagePackedFullCheckpoint(t, staging, "snap-spill", nil, "")

	spillDir := filepath.Join(t.TempDir(), "snap-spill")
	require.NoError(t, os.MkdirAll(spillDir, 0o750))
	spillVMState := filepath.Join(spillDir, jailedDumpVMStateName)
	spillMemory := filepath.Join(spillDir, jailedDumpMemoryName)
	require.NoError(t, os.WriteFile(spillVMState, []byte("vmstate"), 0o600))
	require.NoError(t, os.WriteFile(spillMemory, []byte("memory"), 0o600))

	packArgsFile := filepath.Join(t.TempDir(), "pack-args.txt")
	installFakePublishCLI(t, fakePublishCLIConfig{
		stateRoot:    stateRoot,
		packArgsFile: packArgsFile,
		packStderr:   "fsb-vm pack timing: rootfs_ms=120 snap_capture_ms=340 snap_seal_ms=560 total_ms=900",
	})

	d := &Driver{}
	d.config.StateRoot = stateRoot
	d.podUID = "pod-a"

	_, err := d.publishPreparedOCISnapshot(t.Context(), dumpPlan{
		staging:     staging,
		snapshotID:  "snap-spill",
		spillDir:    spillDir,
		ociSnapshot: true,
		spilled:     true,
	}, 4096, fastletapi.SnapshotKindCheckpoint, ociPublication{
		source:      "oci://" + host + "/ns/base:v1",
		destination: host + "/ns/base:snap-spill",
	}, func(info runtimecontract.SnapshotPublishingInfo) {
		require.True(t, info.LocalConsumable)
		require.NoDirExists(t, spillDir, "spill directory must be reclaimed as soon as fsb-vm pack completes")
	})
	require.NoError(t, err)

	rawArgs, err := os.ReadFile(packArgsFile)
	require.NoError(t, err)
	args := strings.Split(strings.TrimSpace(string(rawArgs)), "\n")
	require.Contains(t, args, "--vmstate-file")
	require.Contains(t, args, spillVMState)
	require.Contains(t, args, "--memory-file")
	require.Contains(t, args, spillMemory)

	packSpans := spans.Named("fastlet.firecracker.snapshot.oci_pack")
	require.Len(t, packSpans, 1)
	require.Contains(t, packSpans[0].Attributes(), attribute.Bool("fast_sandbox.spill_direct", true))
	require.Contains(t, packSpans[0].Attributes(), attribute.Int64("fast_sandbox.pack_rootfs_ms", 120))
	require.Contains(t, packSpans[0].Attributes(), attribute.Int64("fast_sandbox.pack_snapfiles_capture_ms", 340))
	require.Contains(t, packSpans[0].Attributes(), attribute.Int64("fast_sandbox.pack_snapfiles_seal_ms", 560))

	prepSpans := spans.Named("fastlet.firecracker.snapshot.oci_prepare_publish")
	require.Len(t, prepSpans, 1)
	require.Contains(t, prepSpans[0].Attributes(), attribute.Bool("fast_sandbox.local_consumable", true))
}

func TestOCICapacityGatesExcludeDirectSpillMemory(t *testing.T) {
	stateRoot := t.TempDir()
	sandboxID := "sb-cap"
	sandboxDir := filepath.Join(stateRoot, sandboxStateDir, sandboxID)
	require.NoError(t, os.MkdirAll(sandboxDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(sandboxDir, rootfsDeviceName), []byte("dev"), 0o600))

	state := &SandboxState{Phase: PhaseRunning}
	state.Config.Identity = fastletapi.SandboxIdentity{SandboxUID: sandboxID, Namespace: "ns"}
	state.Config.Desired.Image = "oci://r.example/templates/base:v1"
	state.Config.Limits.Memory = "128Mi"
	require.NoError(t, saveState(sandboxDir, state))

	d := &Driver{snapshotCapacityWait: 1, stat: os.Stat}
	d.config.StateRoot = stateRoot
	upperDir := filepath.Join(d.ociRoot(), "sandboxes", sandboxID, "upper")
	require.NoError(t, os.MkdirAll(upperDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(upperDir, "writable_data"), make([]byte, 8192), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(upperDir, "writable_index"), make([]byte, 4096), 0o600))
	upperBytes, err := allocatedUpperBytes(upperDir)
	require.NoError(t, err)
	memBytes := int64(128 << 20)

	noSpillNeed, err := d.dumpFootprintBytes(dumpPlan{
		stateRoot:  stateRoot,
		sandboxID:  sandboxID,
		sandboxDir: sandboxDir,
	})
	require.NoError(t, err)
	require.Equal(t, 3*upperBytes+3*memBytes+(512<<20), noSpillNeed)

	spillRoot := t.TempDir()
	sameFSSpillNeed, err := d.dumpFootprintBytes(dumpPlan{
		stateRoot:  stateRoot,
		sandboxID:  sandboxID,
		sandboxDir: sandboxDir,
		spillRoot:  spillRoot,
	})
	require.NoError(t, err)
	require.Equal(t, 3*upperBytes+3*memBytes+(512<<20), sameFSSpillNeed,
		"same-filesystem spill shares StateRoot capacity and must keep full 3x RAM reservation")

	staging := t.TempDir()
	allocMem := int64(512 << 20)
	d.snapshotFree = func(string) int64 { return 2*allocMem + (512 << 20) }
	err = d.ensurePostDumpPackCapacity(t.Context(), dumpPlan{
		stateRoot:            stateRoot,
		staging:              staging,
		spillDir:             spillRoot,
		ociSnapshot:          true,
		spilled:              true,
		diffMemory:           true,
		memoryAllocatedBytes: allocMem,
	}, true)
	require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)

	origDistinctFS := distinctFilesystems
	distinctFilesystems = func(a, b string) bool { return a != "" && b != "" }
	t.Cleanup(func() { distinctFilesystems = origDistinctFS })

	directSpillNeed, err := d.dumpFootprintBytes(dumpPlan{
		stateRoot:  stateRoot,
		sandboxID:  sandboxID,
		sandboxDir: sandboxDir,
		spillRoot:  spillRoot,
	})
	require.NoError(t, err)
	require.Equal(t, 3*upperBytes+2*memBytes+(512<<20), directSpillNeed,
		"off-StateRoot direct OCI spill must not reserve an extra RAM copy on StateRoot")

	jailedPlan := dumpPlan{
		stateRoot:  stateRoot,
		binaryName: "firecracker",
		sandboxID:  sandboxID,
		sandboxDir: sandboxDir,
		jailed:     true,
		spillRoot:  spillRoot,
	}
	require.NoError(t, os.MkdirAll(jailedPlan.jailRoot(), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(jailedPlan.jailRoot(), rootfsDeviceName), []byte("dev"), 0o600))
	jailedNoBindNeed, err := d.dumpFootprintBytes(jailedPlan)
	require.NoError(t, err)
	require.Equal(t, 3*upperBytes+3*memBytes+(512<<20), jailedNoBindNeed)

	require.NoError(t, d.ensurePostDumpPackCapacity(t.Context(), dumpPlan{
		stateRoot:            stateRoot,
		staging:              staging,
		spillDir:             spillRoot,
		ociSnapshot:          true,
		spilled:              true,
		diffMemory:           true,
		memoryAllocatedBytes: allocMem,
	}, true))

	err = d.ensurePostDumpPackCapacity(t.Context(), dumpPlan{
		staging:              staging,
		ociSnapshot:          true,
		spilled:              false,
		diffMemory:           true,
		memoryAllocatedBytes: allocMem,
	}, true)
	require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)

	d.snapshotFree = func(string) int64 { return allocMem }
	err = d.ensurePostDumpPackCapacity(t.Context(), dumpPlan{
		staging:              staging,
		spillRoot:            spillRoot,
		ociSnapshot:          true,
		spilled:              false,
		diffMemory:           false,
		memoryAllocatedBytes: allocMem,
	}, true)
	require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
}

func TestFSBArgsForwardsOverlaybdCommitEnvVars(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OVERLAYBD_SNAPFILES_COMMIT_BS", "64")
	t.Setenv("FAST_SANDBOX_OVERLAYBD_ROOTFS_COMMIT_BS", "32")
	t.Setenv("FAST_SANDBOX_OVERLAYBD_COMMIT_THREADS", "8")

	d := &Driver{}
	d.config.StateRoot = t.TempDir()
	args := d.fsbArgs()
	joined := strings.Join(args, " ")
	require.Contains(t, joined, "--overlaybd-snapfiles-commit-bs 64")
	require.Contains(t, joined, "--overlaybd-rootfs-commit-bs 32")
	require.Contains(t, joined, "--overlaybd-commit-threads 8")
}

func TestSnapfilesUpperSpillGatingAndCleanup(t *testing.T) {
	spans := observabilitytest.Install(t)
	stateRoot := t.TempDir()
	staging := filepath.Join(stateRoot, snapshotStagingDir, "pod-a", "snap-upper")
	require.NoError(t, os.MkdirAll(staging, 0o700))
	stagePackedFullCheckpoint(t, staging, "snap-upper", nil, "")

	spillDir := filepath.Join(t.TempDir(), "snap-upper")
	require.NoError(t, os.MkdirAll(spillDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(spillDir, jailedDumpVMStateName), []byte("vmstate"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(spillDir, jailedDumpMemoryName), []byte("memory"), 0o600))

	d := &Driver{}
	d.config.StateRoot = stateRoot
	plan := dumpPlan{
		stateRoot:            stateRoot,
		staging:              staging,
		snapshotID:           "snap-upper",
		spillDir:             spillDir,
		ociSnapshot:          true,
		spilled:              true,
		memoryAllocatedBytes: 256 << 20,
	}
	doc := artifacts.VMManifest{Machine: artifacts.VMMachine{MemoryMiB: 512}}

	// Same filesystem: disabled.
	origDistinctFS := distinctFilesystems
	t.Cleanup(func() { distinctFilesystems = origDistinctFS })
	distinctFilesystems = func(string, string) bool { return false }
	d.snapshotFree = func(string) int64 { return 4 << 30 }
	require.Empty(t, d.snapfilesUpperSpillDir(&plan, doc))

	// Distinct filesystem with tight free space: disabled.
	distinctFilesystems = func(a, b string) bool { return a != "" && b != "" }
	d.snapshotFree = func(string) int64 { return 256 << 20 }
	require.Empty(t, d.snapfilesUpperSpillDir(&plan, doc))

	// Distinct filesystem with sufficient free space: enabled and forwarded to fsb-vm pack.
	d.snapshotFree = func(string) int64 { return 2 << 30 }
	require.Equal(t, spillDir, d.snapfilesUpperSpillDir(&plan, doc))

	packArgsFile := filepath.Join(t.TempDir(), "pack-args.txt")
	installFakePublishCLI(t, fakePublishCLIConfig{stateRoot: stateRoot, packArgsFile: packArgsFile})
	packed, err := d.packOCISnapshot(t.Context(), &plan, true)
	require.NoError(t, err)
	require.True(t, packed.snapfilesUpperSpill)
	require.NoDirExists(t, spillDir)

	rawArgs, err := os.ReadFile(packArgsFile)
	require.NoError(t, err)
	args := strings.Split(strings.TrimSpace(string(rawArgs)), "\n")
	require.Contains(t, args, "--snapfiles-upper-dir")
	require.Contains(t, args, spillDir)
	packSpans := spans.Named("fastlet.firecracker.snapshot.oci_pack")
	require.Len(t, packSpans, 1)
	require.Contains(t, packSpans[0].Attributes(), attribute.Bool("fast_sandbox.snapfiles_upper_spill", true))

	// When .pack-resources-active remains, cleanupPackSpill removes only dump files and preserves upper backing files.
	retainedSpill := filepath.Join(t.TempDir(), "retained-spill")
	require.NoError(t, os.MkdirAll(retainedSpill, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(retainedSpill, jailedDumpVMStateName), []byte("v"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(retainedSpill, jailedDumpMemoryName), []byte("m"), 0o600))
	upperData := filepath.Join(retainedSpill, "snapfiles.upper.data")
	require.NoError(t, os.WriteFile(upperData, []byte("u"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(staging, ".pack-resources-active"), []byte(`{"work":"x","phase":"attached"}`), 0o600))
	retainedPlan := dumpPlan{staging: staging, spillDir: retainedSpill}
	cleanupPackSpill(&retainedPlan)
	require.NoFileExists(t, filepath.Join(retainedSpill, jailedDumpVMStateName))
	require.NoFileExists(t, filepath.Join(retainedSpill, jailedDumpMemoryName))
	require.FileExists(t, upperData)
}
