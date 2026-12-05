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

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

const warmOCIReference = "oci://r.example/team/template@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func TestPullOCIImagePrewarmsWithPoolCredentialsOnStdin(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.driver.newAgentClient = func(string) (AgentClient, error) {
		t.Fatal("OCI prewarm contacted the node agent")
		return nil, nil
	}
	fixture.driver.agentSocket = "/absent-agent.sock"
	capture := installPrewarmCLI(t, "exit 0")
	require.NoError(t, fixture.driver.PullImage(t.Context(), warmOCIReference))
	argsRaw, err := os.ReadFile(filepath.Join(capture, "args"))
	require.NoError(t, err)
	args := strings.Split(strings.TrimSpace(string(argsRaw)), "\n")
	require.Equal(t, "prewarm", args[len(args)-1])
	require.Contains(t, args, "--plain-http")
	require.Contains(t, args, filepath.Join(fixture.stateRoot, "oci", "manifest-cache"))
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
	require.NoDirExists(t, fixture.driver.ociRoot())
	require.Empty(t, fixture.launcher.started)
	require.Zero(t, fixture.manager.Snapshot().Bound)
}

func TestPullOCIImagePropagatesPreparationFailures(t *testing.T) {
	t.Run("invalid reference or disabled support", func(t *testing.T) {
		fixture := newDriverFixture(t)
		capture := installPrewarmCLI(t, "exit 0")
		require.ErrorIs(t, fixture.driver.PullImage(t.Context(), "oci://r.example/team/template"), ErrInvalidConfig)
		require.NoFileExists(t, filepath.Join(capture, "args"))
		t.Setenv("FAST_SANDBOX_OCI_ENABLED", "false")
		require.ErrorIs(t, fixture.driver.PullImage(t.Context(), warmOCIReference), ErrInvalidConfig)
		require.NoFileExists(t, filepath.Join(capture, "args"))
	})
	t.Run("missing CLI", func(t *testing.T) {
		fixture := newDriverFixture(t)
		installPrewarmCLI(t, "exit 0")
		t.Setenv("PATH", t.TempDir())
		err := fixture.driver.PullImage(t.Context(), warmOCIReference)
		require.ErrorContains(t, err, "prewarm OCI template")
		require.ErrorContains(t, err, "fsb-vm")
	})
	t.Run("nonzero exit", func(t *testing.T) {
		fixture := newDriverFixture(t)
		installPrewarmCLI(t, `printf '%s\n' 'Error: resolve OCI template: HTTP 401' "$TEST_PREWARM_DIAGNOSTIC" >&2
cat "$TEST_PREWARM_CAPTURE/stdin" >&2
exit 7`)
		const password = "<pool-secret>\x1f"
		installOCIRegistryConfig(t, registryconfig.Credential{Host: "r.example", Username: "pool-reader", Password: password})
		basic := base64.StdEncoding.EncodeToString([]byte("pool-reader:" + password))
		quoted := fmt.Sprintf("%q", password)
		t.Setenv("TEST_PREWARM_DIAGNOSTIC", "Basic "+basic+"\n"+quoted)
		err := fixture.driver.PullImage(t.Context(), warmOCIReference)
		require.ErrorContains(t, err, "resolve OCI template")
		require.ErrorContains(t, err, "401")
		for _, secret := range []string{"pool-reader", "pool-secret", basic, quoted} {
			require.NotContains(t, err.Error(), secret)
		}
	})
	t.Run("parent cancellation", func(t *testing.T) {
		fixture := newDriverFixture(t)
		capture := installPrewarmCLI(t, "exec sleep 60")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		go func() { result <- fixture.driver.PullImage(ctx, warmOCIReference) }()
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
`+action+"\n"), 0755))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	return capture
}

func TestDisabledOCIRejectsCreateResumeAndWarmPull(t *testing.T) {
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "false")
	const digest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const image = "oci://r.example/ns/template@sha256:" + digest
	for _, cached := range []bool{false, true} {
		for _, resume := range []bool{false, true} {
			fixture := newDriverFixture(t)
			fixture.sandboxSpec.Desired.Image = image
			restore := &fastletapi.RestoreSpec{ManifestRef: image, ArtifactDigest: digest}
			if resume {
				fixture.sandboxSpec.Desired.Image = "native:template"
				fixture.sandboxSpec.Desired.Restore = restore
			}
			if cached {
				file := cachedManifestPath(fixture.stateRoot, image)
				require.NoError(t, os.MkdirAll(filepath.Dir(file), 0750))
				require.NoError(t, os.WriteFile(file, []byte(`{"oci":{"rootfs":"r.example/ns/t@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","snapfiles":"r.example/ns/t@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}}`), 0600))
				require.NoError(t, verifyRestorableImage(fixture.stateRoot, image))
			}
			_, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
			require.ErrorIs(t, err, ErrInvalidConfig)
			require.ErrorContains(t, err, "FAST_SANDBOX_OCI_ENABLED=true")
			if resume {
				_, err = fixture.driver.DeliverCheckpoint(context.Background(), restore)
			} else {
				_, err = fixture.driver.DeliverImage(context.Background(), image)
			}
			require.ErrorIs(t, err, ErrInvalidConfig)
			require.ErrorContains(t, err, "FAST_SANDBOX_OCI_ENABLED=true")
			err = fixture.driver.PullImage(context.Background(), image)
			require.ErrorIs(t, err, ErrInvalidConfig)
			require.ErrorContains(t, err, "FAST_SANDBOX_OCI_ENABLED=true")
			require.Empty(t, fixture.driver.imageDeliveries)
			require.Empty(t, fixture.launcher.started)
			require.Zero(t, fixture.manager.Snapshot().Bound)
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
			fixture := newDriverFixture(t)
			fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
			status, err := fixture.driver.DeliverImage(context.Background(), fixture.sandboxSpec.Desired.Image)
			require.NoError(t, err)
			require.Equal(t, runtimecontract.ImageDelivered, status)
			require.NoError(t, fixture.driver.PullImage(context.Background(), fixture.sandboxSpec.Desired.Image))
			require.NoError(t, fixture.driver.Initialize(context.Background(), ""))
			_, err = fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
			require.NoError(t, err)
			require.Len(t, fixture.launcher.started, 1)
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
	fixture := newDriverFixture(t)
	agent := &fakeAgentClient{}
	fixture.driver.newAgentClient = func(string) (AgentClient, error) {
		t.Fatal("OCI delivery must not contact the node agent")
		return agent, nil
	}
	fixture.driver.agentSocket = "/absent-agent.sock"
	status, err := fixture.driver.DeliverImage(context.Background(), image)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ImageDelivered, status)
	status, err = fixture.driver.DeliverCheckpoint(context.Background(), &fastletapi.RestoreSpec{ManifestRef: image, ArtifactDigest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"})
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ImageDelivered, status)
	fixture.driver.releaseAgentSandbox(context.Background(), "sandbox-1", image)
	require.NoDirExists(t, filepath.Join(fixture.stateRoot, imageCacheDir))
}

func TestEnsureSandboxRejectsInvalidCLIMetadataBeforeAcquiringSlot(t *testing.T) {
	for _, payload := range []string{`{broken`, `{}`, `{"oci":{"rootfs":"r.example/ns/t:mutable"}}`} {
		t.Run(payload, func(t *testing.T) {
			fixture := newDriverFixture(t)
			require.NoError(t, fixture.driver.Initialize(context.Background(), ""))
			fixture.sandboxSpec.Desired.Image = "oci://r.example/ns/t@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
			installPreparedOCI(t, fixture, payload)
			_, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
			require.Error(t, err)
			require.Empty(t, fixture.launcher.started)
			require.Equal(t, 0, fixture.manager.Snapshot().Bound)
			require.NoDirExists(t, filepath.Join(fixture.stateRoot, "oci/sandboxes/sandbox-1"))
		})
	}
}

func TestOCIBackingPathsArePrivateToFastletPod(t *testing.T) {
	fixture := newDriverFixture(t)
	fixture.driver.SetFastletPodUID("pod-a")
	first := fixture.driver.fsbArgs()
	fixture.driver.SetFastletPodUID("pod-b")
	second := fixture.driver.fsbArgs()
	require.Contains(t, first, filepath.Join(fixture.stateRoot, "oci/pods/pod-a/sandboxes"))
	require.Contains(t, second, filepath.Join(fixture.stateRoot, "oci/pods/pod-b/sandboxes"))
	require.NotContains(t, second, filepath.Join(fixture.stateRoot, "oci/pods/pod-a/sandboxes"))
	require.Contains(t, first, "--reject-credential-conflicts")
	cache := filepath.Join(fixture.stateRoot, "oci/manifest-cache")
	require.Contains(t, first, cache)
	require.Contains(t, second, cache)
}

func TestOCIFsbArgsForwardBlobCacheWatermarks(t *testing.T) {
	fixture := newDriverFixture(t)
	t.Setenv("FAST_SANDBOX_OCI_BLOB_CACHE_SIZE_BYTES", "1024")
	t.Setenv("FAST_SANDBOX_OCI_BLOB_CACHE_EVICT_TRIGGER_PERCENT", "85")
	t.Setenv("FAST_SANDBOX_OCI_BLOB_CACHE_EVICT_TARGET_PERCENT", "55")
	t.Setenv("FAST_SANDBOX_OCI_BLOB_CACHE_WARN_PERCENT", "70")
	args := fixture.driver.fsbArgs()
	value := func(flag string) string {
		for i := 0; i+1 < len(args); i++ {
			if args[i] == flag {
				return args[i+1]
			}
		}
		return ""
	}
	require.Equal(t, "1024", value("--blob-cache-max-bytes"))
	require.Equal(t, "85", value("--blob-cache-evict-trigger-percent"))
	require.Equal(t, "55", value("--blob-cache-evict-target-percent"))
	require.Equal(t, "70", value("--blob-cache-warn-percent"))
	// Empty values keep the fsb-vm defaults instead of forwarding an empty flag.
	t.Setenv("FAST_SANDBOX_OCI_BLOB_CACHE_WARN_PERCENT", "")
	require.NotContains(t, fixture.driver.fsbArgs(), "--blob-cache-warn-percent")
}

func TestOCIPackRecoveryDoesNotShareReplacementPodStaging(t *testing.T) {
	root := t.TempDir()
	require.NotEqual(t, snapshotStagingPath(root, "old-pod", "same-snapshot", true), snapshotStagingPath(root, "new-pod", "same-snapshot", true))
	require.Equal(t, snapshotStagingPath(root, "old-pod", "same-snapshot", false), snapshotStagingPath(root, "new-pod", "same-snapshot", false))
}
