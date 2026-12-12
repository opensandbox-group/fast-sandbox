//go:build linux && firecracker

package firecracker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletsandbox "fast-sandbox/internal/fastlet/sandbox"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	agentpull "fast-sandbox/internal/runtime/firecracker/agent"
	agentserver "fast-sandbox/internal/runtime/firecracker/agent/server"
	agentstate "fast-sandbox/internal/runtime/firecracker/agent/state"
)

type publishingSnapshotObserver struct {
	runtimecontract.SnapshotCapability
	done chan error
}

func (s publishingSnapshotObserver) CreateSnapshot(ctx context.Context, input *runtimecontract.SnapshotInput) (*runtimecontract.SnapshotResult, error) {
	result, err := s.SnapshotCapability.CreateSnapshot(ctx, input)
	s.done <- err
	return result, err
}

// Cold fixture preparation can leave the host busy while Firecracker binds
// its socket. Wait for listen, so this test isolates publication recovery.
func waitPublishingAPISocket(ctx context.Context, socket string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		connection, err := (&net.Dialer{}).DialContext(ctx, "unix", socket)
		if err == nil {
			return connection.Close()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// Exercise the Fastlet/runtime boundary with real KVM and a blocked object
// store. Public Resume also cancels the checkpoint's publication in FastPath;
// this fixture keeps the upload alive to verify both consumers of its files.
func TestNativePublishingRecoveryE2E(t *testing.T) {
	rootfs := os.Getenv("FC_PUBLISHING_GUEST_ROOTFS")
	if rootfs == "" {
		t.Skip("requires the native-publishing-guest ext4 fixture and Linux/KVM")
	}
	t.Setenv("FC_ROOTFS", rootfs)
	t.Setenv("FC_IMAGE_REF", "e2e:native-publishing-guest")
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "false")
	stateRoot := os.Getenv("FC_STATE_ROOT")
	require.NotEmpty(t, stateRoot)
	require.NoError(t, os.MkdirAll(stateRoot, 0o750))
	stateRoot, err := os.MkdirTemp(stateRoot, "publishing-")
	require.NoError(t, err)
	t.Setenv("FC_STATE_ROOT", stateRoot)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("retained runtime evidence: %s", stateRoot)
			return
		}
		require.NoError(t, os.RemoveAll(stateRoot))
	})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()

	objects := t.TempDir()
	gate := make(chan struct{})
	var release sync.Once
	var puts, finishedPuts, gets atomic.Int64
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := filepath.Join(objects, filepath.Clean("/"+r.URL.Path))
		switch r.Method {
		case http.MethodPut:
			puts.Add(1)
			defer finishedPuts.Add(1)
			if err := os.MkdirAll(filepath.Dir(name), 0o700); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			file, err := os.CreateTemp(filepath.Dir(name), ".upload-*")
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			defer os.Remove(file.Name())
			_, copyErr := io.Copy(file, r.Body)
			closeErr := file.Close()
			if copyErr != nil || closeErr != nil {
				http.Error(w, "upload failed", http.StatusInternalServerError)
				return
			}
			select {
			case <-gate:
			case <-r.Context().Done():
				return
			}
			if err := os.Rename(file.Name(), name); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
			}
		case http.MethodGet:
			gets.Add(1)
			http.ServeFile(w, r, name)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer store.Close()
	defer release.Do(func() { close(gate) })
	pull, err := agentpull.NewClient("s3://publishing/objects", registryconfig.Credential{
		Host: "publishing", Username: "reader", Password: "test", WriteUsername: "writer", WritePassword: "test",
	}, agentpull.WithEndpoint(store.URL))
	require.NoError(t, err)
	journal, err := agentstate.New(filepath.Join(t.TempDir(), "agent"))
	require.NoError(t, err)
	defer journal.Close()
	server := agentserver.New(agentserver.NewService(pull, journal, stateRoot), testAgentSocketPath(t))
	serverCtx, stopServer := context.WithCancel(ctx)
	serverDone := make(chan error, 1)
	go func() { serverDone <- server.Serve(serverCtx) }()
	defer func() { stopServer(); <-serverDone }()
	require.Eventually(t, func() bool { _, err := os.Stat(server.SocketPath()); return err == nil }, 5*time.Second, 10*time.Millisecond)
	t.Setenv("FC_AGENT_SOCKET", server.SocketPath())

	env := newE2EEnvironment(t, 2, false, func(cfg *BackendConfig) { cfg.WaitSocket = waitPublishingAPISocket })
	defer env.teardown()
	finished := make(chan error, 1)
	backend := env.backend.Backend
	backend.Capabilities.Snapshots = publishingSnapshotObserver{SnapshotCapability: backend.Capabilities.Snapshots, done: finished}
	cfg := fastletsandbox.SandboxManagerConfig{Capacity: 2, FastletPodUID: env.podUID, RuntimeName: apiv1alpha2.RuntimeFirecracker}
	manager, err := fastletsandbox.NewSandboxManagerWithBackend(backend, env.backend.Probe, cfg)
	require.NoError(t, err)
	defer func() { _ = manager.Close() }()
	spec := env.spec(1)
	spec.Identity.RouteGeneration = 1
	env.created[0] = spec.Identity
	request := &fastletapi.CreateSandboxRequest{RequestID: "publishing-source", Identity: spec.Identity, Sandbox: spec.Desired, SpecGeneration: 1}
	_, err = manager.CreateSandbox(ctx, request)
	require.NoError(t, err)
	state, err := loadState(filepath.Join(stateRoot, sandboxStateDir, spec.Identity.SandboxUID))
	require.NoError(t, err)
	endpoint := "http://" + state.Allocation.Network.IP + ":44772/state"
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{Proxy: nil}}
	defer client.CloseIdleConnections()
	markerBytes := make([]byte, 32)
	_, err = rand.Read(markerBytes)
	require.NoError(t, err)
	marker := hex.EncodeToString(markerBytes)
	require.Eventually(t, func() bool {
		response, err := client.Post(endpoint, "text/plain", strings.NewReader(marker))
		if err != nil {
			return false
		}
		defer response.Body.Close()
		return response.StatusCode == http.StatusOK
	}, 15*time.Second, 50*time.Millisecond)
	readGuest := func(address string) map[string]string {
		t.Helper()
		response, err := client.Get(address)
		require.NoError(t, err)
		defer response.Body.Close()
		require.Equal(t, http.StatusOK, response.StatusCode)
		var result map[string]string
		require.NoError(t, json.NewDecoder(response.Body).Decode(&result))
		return result
	}
	before := readGuest(endpoint)
	require.Equal(t, marker, before["memory"])
	require.Equal(t, marker, before["disk"])
	require.NotEmpty(t, before["bootID"])

	snapshot := &fastletapi.CreateSnapshotRequest{RequestID: "publishing-checkpoint", Identity: fastletapi.SnapshotIdentity{
		SnapshotUID: "publishing-checkpoint", Name: "publishing-checkpoint", Namespace: "e2e", Sandbox: spec.Identity,
	}, Snapshot: fastletapi.SnapshotSpec{Kind: fastletapi.SnapshotKindCheckpoint, Mode: fastletapi.SnapshotModeFull}}
	accepted, err := manager.CreateSnapshot(ctx, snapshot)
	require.NoError(t, err)
	require.Equal(t, fastletapi.SnapshotPhasePublishing, accepted.Snapshot.Phase)
	require.True(t, accepted.Snapshot.LocalConsumable)
	result := *accepted.Snapshot
	require.Eventually(t, func() bool { return puts.Load() > 0 }, 10*time.Second, 10*time.Millisecond)
	cache := filepath.Dir(cachedManifestPath(stateRoot, artifacts.CheckpointReference(result.ArtifactDigest)))
	cacheFile := filepath.Join(cache, rootfsImageName)
	pinned, err := os.Stat(cacheFile)
	require.NoError(t, err)
	publishDir := filepath.Join(stateRoot, snapshotStagingDir, env.podUID, result.SnapshotID)
	publishJournal := filepath.Join(publishDir, publishTaskFileName)
	require.FileExists(t, publishJournal)
	_, err = manager.DeleteSandboxContext(ctx, &fastletapi.DeleteSandboxRequest{Identity: spec.Identity, ReleasePaused: true})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, err := os.Stat(filepath.Join(stateRoot, sandboxStateDir, spec.Identity.SandboxUID))
		return os.IsNotExist(err)
	}, 15*time.Second, 20*time.Millisecond)

	require.NoError(t, manager.Close())
	select {
	case err := <-finished:
		require.ErrorIs(t, err, runtimecontract.ErrFastletShutdown)
	case <-time.After(10 * time.Second):
		t.Fatal("old snapshot worker did not stop")
	}
	putCount := puts.Load()
	require.Eventually(t, func() bool { return finishedPuts.Load() >= putCount }, 10*time.Second, 10*time.Millisecond,
		"old object-store requests must finish before backend reconstruction")
	require.NoError(t, env.backend.Close())
	require.FileExists(t, publishJournal)
	canary := filepath.Join(stateRoot, imageCacheDir, strings.Repeat("f", 64))
	require.NoDirExists(t, canary)
	require.NoError(t, os.MkdirAll(canary, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(canary, rootfsImageName), []byte("evict me"), 0o640))
	profile := runtimecatalog.RuntimeProfile{Name: apiv1alpha2.RuntimeFirecracker, ProfileHash: "e2e-profile", Firecracker: &env.fcConfig,
		Capabilities: runtimecatalog.Capabilities{DefaultState: runtimecatalog.CapabilityReady}}
	reopened, err := OpenBackend(ctx, BackendConfig{Profile: profile, FastletPodUID: env.podUID, NetworkManager: env.manager,
		AgentSocket: server.SocketPath(), WaitSocket: waitPublishingAPISocket, ImageCacheLimitBytes: 1, ImageGCInterval: time.Second})
	require.NoError(t, err)
	env.backend = reopened
	cfg.RecoverOnStart = true
	recoveredManager, err := fastletsandbox.NewSandboxManagerWithBackend(env.backend.Backend, env.backend.Probe, cfg)
	require.NoError(t, err)
	manager = recoveredManager
	require.NoError(t, manager.Recover(ctx))
	require.Eventually(t, func() bool { _, err := os.Stat(canary); return os.IsNotExist(err) }, 5*time.Second, 10*time.Millisecond)
	afterGC, err := os.Stat(cacheFile)
	require.NoError(t, err)
	require.True(t, os.SameFile(pinned, afterGC), "publishing cache inode must survive actual GC")
	recovered, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshot.Identity})
	require.NoError(t, err)
	require.Equal(t, fastletapi.SnapshotPhasePublishing, recovered.Snapshot.Phase)
	require.True(t, recovered.Snapshot.LocalConsumable)
	require.Equal(t, result.ArtifactDigest, recovered.Snapshot.ArtifactDigest)
	require.Eventually(t, func() bool { return puts.Load() > putCount }, 10*time.Second, 10*time.Millisecond)

	restore := *request
	restore.Identity.InstanceGeneration++
	restore.Identity.AssignmentAttempt++
	restore.Identity.RouteGeneration++
	restore.Identity.RuntimeInstanceID += "-restored"
	restore.RequestID += "-restored"
	restore.SpecGeneration++
	restore.Sandbox.Restore = &fastletapi.RestoreSpec{ManifestRef: result.ManifestRef, ArtifactDigest: result.ArtifactDigest}
	restore.Sandbox.LocalOnly = true
	getCount := gets.Load()
	_, err = manager.CreateSandbox(ctx, &restore)
	require.NoError(t, err)
	env.created = append(env.created, restore.Identity)
	restored, err := loadState(filepath.Join(stateRoot, sandboxStateDir, restore.Identity.SandboxUID))
	require.NoError(t, err)
	require.Equal(t, getCount, gets.Load(), "local restore must not fetch unpublished objects")
	after := readGuest("http://" + restored.Allocation.Network.IP + ":44772/state")
	require.Equal(t, before, after, "Full restore must retain memory, disk, and guest boot identity")

	release.Do(func() { close(gate) })
	require.Eventually(t, func() bool {
		status, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshot.Identity})
		return err == nil && status.Snapshot.Phase == fastletapi.SnapshotPhaseSucceeded
	}, time.Minute, 20*time.Millisecond)
	ref, err := url.Parse(result.ManifestRef)
	require.NoError(t, err)
	manifestPath := filepath.Join(objects, ref.Host, ref.Path)
	manifest, err := os.ReadFile(manifestPath)
	require.NoError(t, err)
	require.Equal(t, result.ArtifactDigest, hexSHA256Bytes(manifest))
	document, err := artifacts.DecodeVMManifest(manifest)
	require.NoError(t, err)
	for name, expected := range document.Files {
		actual, err := artifacts.FileEntry(filepath.Join(filepath.Dir(manifestPath), name), nil)
		require.NoError(t, err)
		require.Equal(t, expected, actual)
	}
	_, err = manager.DeleteSnapshot(ctx, &fastletapi.DeleteSnapshotRequest{Identity: snapshot.Identity})
	require.NoError(t, err)
	require.NoDirExists(t, publishDir)
	t.Logf("recovered native publishing digest=%s; local RAM/disk/boot identity retained; remote files verified", result.ArtifactDigest)
}
