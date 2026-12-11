package firecracker

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

const warmOCIReference = "oci://r.example/team/template@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func installOCIRegistryConfig(t *testing.T, credentials ...registryconfig.Credential) {
	t.Helper()
	compiled, err := registryconfig.NewCompiled(credentials)
	require.NoError(t, err)
	raw, err := json.Marshal(compiled)
	require.NoError(t, err)
	file := filepath.Join(t.TempDir(), "registries.json")
	require.NoError(t, os.WriteFile(file, raw, 0o600))
	t.Setenv("FAST_SANDBOX_REGISTRY_CONFIG_PATH", file)
}

func TestPullOCIImagePrewarmsWithPoolCredentialsOnStdin(t *testing.T) {
	stateRoot := t.TempDir()
	ociRoot := ociRootForPod(stateRoot, "pod-1")
	services := newFirecrackerBackendServices(BackendConfig{
		FastletPodUID: "pod-1",
		AgentSocket:   "/absent-agent.sock",
	}, firecrackerConfigForTest(t, stateRoot), ociRoot)
	capture := installPrewarmCLI(t, "exit 0")
	require.NoError(t, services.PullImage(t.Context(), warmOCIReference))
	argsRaw, err := os.ReadFile(filepath.Join(capture, "args"))
	require.NoError(t, err)
	args := strings.Split(strings.TrimSpace(string(argsRaw)), "\n")
	require.Equal(t, "prewarm", args[len(args)-1])
	require.Contains(t, args, "--plain-http")
	require.Contains(t, args, filepath.Join(stateRoot, "oci", "manifest-cache"))
	for _, value := range []string{warmOCIReference, "pool-reader", "pool-secret", "unused-secret"} {
		require.NotContains(t, string(argsRaw), value)
	}
	input, err := os.ReadFile(filepath.Join(capture, "stdin"))
	require.NoError(t, err)
	var doc struct {
		SandboxID string `json:"sandbox_id"`
		Template  struct {
			Reference string `json:"reference"`
			Auth      struct {
				DockerAuth string `json:"dockerAuth"`
			} `json:"auth"`
		} `json:"template"`
	}
	require.NoError(t, json.Unmarshal(input, &doc))
	require.Empty(t, doc.SandboxID)
	require.Equal(t, warmOCIReference, doc.Template.Reference)
	require.JSONEq(t, `{"auths":{"r.example/team":{"username":"pool-reader","password":"pool-secret"}}}`, doc.Template.Auth.DockerAuth)
	require.NoDirExists(t, ociRoot)
}

func TestPullOCIImagePropagatesPreparationFailures(t *testing.T) {
	newServices := func(t *testing.T) *firecrackerBackendServices {
		t.Helper()
		stateRoot := t.TempDir()
		return newFirecrackerBackendServices(BackendConfig{}, firecrackerConfigForTest(t, stateRoot), ociRootForPod(stateRoot, ""))
	}
	t.Run("invalid reference or disabled support", func(t *testing.T) {
		services := newServices(t)
		capture := installPrewarmCLI(t, "exit 0")
		require.ErrorIs(t, services.PullImage(t.Context(), "oci://r.example/team/template"), ErrInvalidConfig)
		require.NoFileExists(t, filepath.Join(capture, "args"))
		t.Setenv("FAST_SANDBOX_OCI_ENABLED", "false")
		require.ErrorIs(t, services.PullImage(t.Context(), warmOCIReference), ErrInvalidConfig)
		require.NoFileExists(t, filepath.Join(capture, "args"))
	})
	t.Run("missing CLI", func(t *testing.T) {
		services := newServices(t)
		installPrewarmCLI(t, "exit 0")
		t.Setenv("PATH", t.TempDir())
		err := services.PullImage(t.Context(), warmOCIReference)
		require.ErrorContains(t, err, "prewarm OCI template")
		require.ErrorContains(t, err, "fsb-vm")
	})
	t.Run("nonzero exit", func(t *testing.T) {
		services := newServices(t)
		installPrewarmCLI(t, `printf '%s\n' 'Error: resolve OCI template: HTTP 401' "$TEST_PREWARM_DIAGNOSTIC" >&2
cat "$TEST_PREWARM_CAPTURE/stdin" >&2
exit 7`)
		const password = "<pool-secret>\x1f"
		installOCIRegistryConfig(t, registryconfig.Credential{Host: "r.example", Username: "pool-reader", Password: password})
		basic := base64.StdEncoding.EncodeToString([]byte("pool-reader:" + password))
		quoted := fmt.Sprintf("%q", password)
		t.Setenv("TEST_PREWARM_DIAGNOSTIC", "Basic "+basic+"\n"+quoted)
		err := services.PullImage(t.Context(), warmOCIReference)
		require.ErrorContains(t, err, "resolve OCI template")
		require.ErrorContains(t, err, "401")
		for _, secret := range []string{"pool-reader", "pool-secret", basic, quoted} {
			require.NotContains(t, err.Error(), secret)
		}
	})
	t.Run("parent cancellation", func(t *testing.T) {
		services := newServices(t)
		capture := installPrewarmCLI(t, "exec sleep 60")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		go func() { result <- services.PullImage(ctx, warmOCIReference) }()
		require.Eventually(t, func() bool {
			_, err := os.Stat(filepath.Join(capture, "stdin"))
			return err == nil
		}, 5*time.Second, 10*time.Millisecond)
		cancel()
		select {
		case err := <-result:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(5 * time.Second):
			t.Fatal("prewarm did not stop after parent cancellation")
		}
	})
}

func TestOCIPrewarmResultWhenContextIsCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	credential := registryconfig.Credential{Password: "pool-secret"}
	output := []byte("read manifest using pool-secret")

	require.NoError(t, ociPrewarmError(ctx, nil, output, credential))
	err := ociPrewarmError(ctx, fmt.Errorf("signal: killed"), output, credential)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "read manifest using [redacted]")
	require.NotContains(t, err.Error(), credential.Password)
}

func installPrewarmCLI(t *testing.T, action string) string {
	t.Helper()
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
	t.Setenv("FAST_SANDBOX_OCI_PLAIN_HTTP", "false")
	installOCIRegistryConfig(t,
		registryconfig.Credential{Host: "r.example", Username: "other-reader", Password: "unused-secret"},
		registryconfig.Credential{Host: "r.example", RepositoryPrefix: "team", Username: "pool-reader", Password: "pool-secret", PlainHTTP: true})
	capture := t.TempDir()
	t.Setenv("TEST_PREWARM_CAPTURE", capture)
	bin := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bin, "fsb-vm"), []byte(`#!/bin/sh
set -eu
printf '%s\n' "$@" > "$TEST_PREWARM_CAPTURE/args"
cat > "$TEST_PREWARM_CAPTURE/stdin"
`+action+"\n"), 0o755))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	return capture
}

func TestDisabledOCIRejectsCreateResumeAndWarmPull(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "false")
	const digest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const image = "oci://r.example/ns/template@sha256:" + digest
	for _, cached := range []bool{false, true} {
		for _, resume := range []bool{false, true} {
			stateRoot := t.TempDir()
			cfg := firecrackerConfigForTest(t, stateRoot)
			assembled, err := OpenBackend(context.Background(), BackendConfig{
				Profile: runtimecatalog.RuntimeProfile{
					Name: apiv1alpha2.RuntimeFirecracker, Firecracker: &cfg,
					Capabilities: runtimecatalog.Capabilities{DefaultState: runtimecatalog.CapabilityReady},
				},
				CheckStorage: func(context.Context, string) error { return nil },
			})
			require.NoError(t, err)
			defer func() { _ = assembled.Close() }()

			spec := fastletapi.RuntimeSandboxConfig{
				Identity: fastletapi.SandboxIdentity{
					SandboxUID: "sandbox-1", Namespace: "tenant-a", Name: "sandbox-1",
					InstanceGeneration: 1, RuntimeInstanceID: "rt-1", AssignmentAttempt: 1,
				},
				Desired: fastletapi.SandboxDesiredSpec{Image: image},
			}
			restore := &fastletapi.RestoreSpec{ManifestRef: image, ArtifactDigest: digest}
			if resume {
				spec.Desired.Image = "native:template"
				spec.Desired.Restore = restore
			}
			if cached {
				file := cachedManifestPath(stateRoot, image)
				require.NoError(t, os.MkdirAll(filepath.Dir(file), 0o750))
				require.NoError(t, os.WriteFile(file, []byte(`{"oci":{"rootfs":"r.example/ns/t@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","snapfiles":"r.example/ns/t@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}}`), 0o600))
				require.NoError(t, verifyRestorableImage(stateRoot, image))
			}
			_, err = assembled.Backend.Runtime.EnsureSandbox(context.Background(), &fastletapi.EnsureSandboxInput{Sandbox: spec})
			require.ErrorIs(t, err, ErrInvalidConfig)
			require.ErrorContains(t, err, "FAST_SANDBOX_OCI_ENABLED=true")
			if resume {
				_, err = assembled.Backend.Capabilities.CheckpointDelivery.DeliverCheckpoint(context.Background(), restore)
			} else {
				_, err = assembled.Backend.Capabilities.ImageDelivery.DeliverImage(context.Background(), image)
			}
			require.ErrorIs(t, err, ErrInvalidConfig)
			require.ErrorContains(t, err, "FAST_SANDBOX_OCI_ENABLED=true")
			err = assembled.Backend.Capabilities.Cache.PullImage(context.Background(), image)
			require.ErrorIs(t, err, ErrInvalidConfig)
			require.ErrorContains(t, err, "FAST_SANDBOX_OCI_ENABLED=true")
		}
	}
}

func TestOCISupportDefaultsAndNativeIndependence(t *testing.T) {
	for _, enabled := range []string{"", "false", "true", "invalid"} {
		t.Run(enabled, func(t *testing.T) {
			t.Setenv("FAST_SANDBOX_OCI_ENABLED", enabled)
			err := validateOCISupport("oci://r.example/ns/template:build")
			if enabled != "true" {
				require.ErrorIs(t, err, ErrInvalidConfig)
			} else {
				require.NoError(t, err)
			}
			stateRoot := t.TempDir()
			seedCachedRestoreSet(t, stateRoot, deliveryTestImage)
			services := newFirecrackerBackendServices(BackendConfig{}, firecrackerConfigForTest(t, stateRoot), "")
			status, err := services.DeliverImage(context.Background(), deliveryTestImage)
			require.NoError(t, err)
			require.Equal(t, runtimecontract.ImageDelivered, status)
			require.NoError(t, services.PullImage(context.Background(), deliveryTestImage))
		})
	}
}

func TestOCIPlainHTTPValidation(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
	for _, plainHTTP := range []string{"", "true", "1", "false", "0"} {
		t.Run(plainHTTP, func(t *testing.T) {
			t.Setenv("FAST_SANDBOX_OCI_PLAIN_HTTP", plainHTTP)
			require.NoError(t, validateOCISupport("oci://r.example/ns/template:build"))
		})
	}
	for _, plainHTTP := range []string{"yes", "ture", "2"} {
		t.Run(plainHTTP, func(t *testing.T) {
			t.Setenv("FAST_SANDBOX_OCI_PLAIN_HTTP", plainHTTP)
			err := validateOCISupport("oci://r.example/ns/template:build")
			require.ErrorIs(t, err, ErrInvalidConfig)
			require.ErrorContains(t, err, "FAST_SANDBOX_OCI_PLAIN_HTTP must be true or false")
		})
	}
	// Native images never consult the OCI environment.
	t.Setenv("FAST_SANDBOX_OCI_PLAIN_HTTP", "invalid")
	require.NoError(t, validateOCISupport("native:template"))
}

func TestOCIDeliveryNeedsNeitherAgentNorOuterCache(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
	root := t.TempDir()
	image := "oci://r.example/ns/template@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	require.NoError(t, verifyRestorableImage(root, image))
	services := newFirecrackerBackendServices(BackendConfig{
		AgentSocket: "/absent-agent.sock",
	}, firecrackerConfigForTest(t, root), ociRootForPod(root, ""))
	status, err := services.DeliverImage(context.Background(), image)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ImageDelivered, status)
	status, err = services.DeliverCheckpoint(context.Background(), &fastletapi.RestoreSpec{ManifestRef: image, ArtifactDigest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"})
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ImageDelivered, status)
	require.NoDirExists(t, filepath.Join(root, imageCacheDir))
}

func TestOCIMetadataComesOnlyFromMountedManifest(t *testing.T) {
	root := t.TempDir()
	home := filepath.Join(root, "sandboxes", "sb")
	mount := filepath.Join(home, "mnt")
	require.NoError(t, os.MkdirAll(mount, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(mount, "manifest.json"), mustPreparedManifest(t), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(home, "manifest.json"), []byte(`{"compatibility":{"firecrackerVersion":"wrong"}}`), 0o600))
	raw, err := readPreparedOCIManifest(root, "sb")
	require.NoError(t, err)
	require.Contains(t, string(raw), "1.16.1")
	require.NoError(t, os.Remove(filepath.Join(mount, "manifest.json")))
	_, err = readPreparedOCIManifest(root, "sb")
	require.Error(t, err)
}

func TestOCIBackingPathsArePrivateToFastletPod(t *testing.T) {
	stateRoot := t.TempDir()
	cfg := firecrackerConfigForTest(t, stateRoot)
	first := buildFSBArgs(stateRoot, ociRootForPod(stateRoot, "pod-a"), cfg.VMMDir, cfg.BinaryPath, false)
	second := buildFSBArgs(stateRoot, ociRootForPod(stateRoot, "pod-b"), cfg.VMMDir, cfg.BinaryPath, false)
	require.Contains(t, first, filepath.Join(stateRoot, "oci/pods/pod-a/sandboxes"))
	require.Contains(t, second, filepath.Join(stateRoot, "oci/pods/pod-b/sandboxes"))
	require.NotContains(t, second, filepath.Join(stateRoot, "oci/pods/pod-a/sandboxes"))
	require.Contains(t, first, "--reject-credential-conflicts")
	cache := filepath.Join(stateRoot, "oci/manifest-cache")
	require.Contains(t, first, cache)
	require.Contains(t, second, cache)
}

func TestOCIPackRecoveryDoesNotShareReplacementPodStaging(t *testing.T) {
	root := t.TempDir()
	require.NotEqual(t, snapshotStagingPath(root, "old-pod", "same-snapshot", true), snapshotStagingPath(root, "new-pod", "same-snapshot", true))
	require.Equal(t, snapshotStagingPath(root, "old-pod", "same-snapshot", false), snapshotStagingPath(root, "new-pod", "same-snapshot", false))
}
