package firecracker

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"oras.land/oras-go/v2/registry/remote/auth"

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
	require.NoError(t, d.cacheOCICheckpoint(context.Background(), dumpPlan{staging: staging, snapshotID: "checkpoint-id"}, published))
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
	require.NoError(t, d.cacheOCICheckpoint(context.Background(), dumpPlan{staging: staging, snapshotID: "checkpoint-id"}, published))
	raw, err := os.ReadFile(argsOut)
	require.NoError(t, err)
	require.Contains(t, strings.Split(strings.TrimSpace(string(raw)), "\n"), "--plain-http")
}

func TestCheckpointCacheRetainsReservationThroughHandoff(t *testing.T) {
	const ownerRootEnv = "FAST_SANDBOX_TEST_CACHE_OWNER_ROOT"
	root := os.Getenv(ownerRootEnv)
	isOwner := root != ""
	if !isOwner {
		root = t.TempDir()
	}
	d := &Driver{snapshotFree: func(string) int64 { return 1 }}
	d.config.StateRoot = root
	footprint := snapshotStagingFootprint(1, true)
	staging := filepath.Join(root, "staging")
	if isOwner {
		capacity, err := d.reserveSnapshotStaging(t.Context(), root, footprint)
		require.NoError(t, err)
		defer capacity.Release()
		published := &ocitemplate.PublishedCheckpoint{Reference: "oci://r.example/checkpoints/sandbox@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
		require.NoError(t, d.cacheOCICheckpoint(t.Context(), dumpPlan{staging: staging, snapshotID: "checkpoint-id", capacity: capacity}, published))
		return
	}

	installOCIRegistryConfig(t, registryconfig.Credential{Host: "r.example", Username: "reader", Password: "read-secret"})
	require.NoError(t, os.Mkdir(staging, 0700))
	started, gate := filepath.Join(root, "started"), filepath.Join(root, "gate")
	require.NoError(t, os.Mkdir(gate, 0700))
	t.Setenv("PATH", root+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("CACHE_TEST_STARTED", started)
	t.Setenv("CACHE_TEST_GATE", gate)
	require.NoError(t, os.WriteFile(filepath.Join(root, "fsb-vm"), []byte(`#!/bin/sh
set -eu
: > "$CACHE_TEST_STARTED"
while [ -d "$CACHE_TEST_GATE" ]; do sleep 0.01; done
`), 0700))
	owner := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCheckpointCacheRetainsReservationThroughHandoff$")
	owner.Env = append(os.Environ(), ownerRootEnv+"="+root)
	owner.Stderr = os.Stderr
	require.NoError(t, owner.Start())
	t.Cleanup(func() {
		_ = os.Remove(gate)
		if owner.ProcessState == nil {
			_ = owner.Process.Kill()
			_ = owner.Wait()
		}
	})
	require.Eventually(t, func() bool {
		_, statErr := os.Stat(started)
		return statErr == nil
	}, 5*time.Second, 10*time.Millisecond)

	require.NoError(t, owner.Process.Kill())
	var exit *exec.ExitError
	require.ErrorAs(t, owner.Wait(), &exit)
	contender, err := d.reserveSnapshotStaging(t.Context(), root, footprint)
	if contender != nil {
		defer contender.Release()
	}
	require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
	require.NoError(t, os.Remove(gate))
	require.Eventually(t, func() bool {
		next, err := d.reserveSnapshotStaging(t.Context(), root, footprint)
		if err != nil {
			return false
		}
		next.Release()
		return true
	}, 5*time.Second, 10*time.Millisecond)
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
			_, err := d.publishPreparedOCISnapshot(context.Background(), dumpPlan{staging: staging, snapshotID: "snap-1"}, 1, ociPublication{
				source:      tc.source,
				destination: tc.destination,
			}, nil)
			require.ErrorIs(t, err, ErrInvalidConfig)
			require.ErrorContains(t, err, "must use the same protocol")
		})
	}
}
