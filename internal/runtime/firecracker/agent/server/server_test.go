package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/observability/observabilitytest"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	agentpull "fast-sandbox/internal/runtime/firecracker/agent"
	agentprotocol "fast-sandbox/internal/runtime/firecracker/agent/protocol"
	agentstate "fast-sandbox/internal/runtime/firecracker/agent/state"
)

const (
	testImage = "registry.example.com/sandbox:v1.0.21"
	testPod   = "pod-1"
	testNS    = "tenant-a"
)

func imageKeyHex(image string) string {
	digest := sha256.Sum256([]byte(image))
	return hex.EncodeToString(digest[:])
}

// seedCache writes a committed pull (manifest + native artifacts with
// matching digests) into the cache, byte-identical to the pull layer's
// layout.
func seedCache(stateRoot, image string) error {
	dir := filepath.Join(stateRoot, "images", imageKeyHex(image))
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	rootfs := []byte("rootfs-content-for-tests")
	vmstate := []byte("vmstate-content-for-tests")
	memory := []byte("memory-content-for-tests")
	if err := os.WriteFile(filepath.Join(dir, "rootfs.img"), rootfs, 0o640); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "vmstate.snap"), vmstate, 0o640); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "memory.snap"), memory, 0o640); err != nil {
		return err
	}
	manifest := artifacts.VMManifest{
		SchemaVersion: artifacts.VMManifestVersion,
		Runtime:       "firecracker",
		Machine:       artifacts.VMMachine{VCPUCount: 1, MemoryMiB: 1, RootfsSizeMiB: 1, RootfsDriveID: "rootfs", RootfsDrivePath: "rootfs.img"},
		Kernel:        artifacts.VMKernel{Version: "6.1.177"},
		Compatibility: artifacts.SnapshotCompatibility{CPUArch: "x86_64", CPUTemplate: artifacts.CPUTemplateT2, FirecrackerVersion: "1.16.1"},
		Files: map[string]artifacts.ManifestFile{
			"rootfs.ext4":  {SHA256: hexSHA256(rootfs), SizeBytes: int64(len(rootfs))},
			"vmstate.snap": {SHA256: hexSHA256(vmstate), SizeBytes: int64(len(vmstate))},
			"memory.snap":  {SHA256: hexSHA256(memory), SizeBytes: int64(len(memory))},
		},
	}
	payload, err := artifacts.MarshalVMManifest(manifest)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, "manifest.json"), payload, 0o640)
}

func hexSHA256(payload []byte) string {
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:])
}

// fakePuller counts pulls per image and seeds the cache on demand.
type fakePuller struct {
	mu           sync.Mutex
	pulls        map[string]int
	fail         map[string]error
	seed         func(stateRoot, image string) error
	publishCalls []agentprotocol.PublishImageRequest
	prepareCalls int
	prepareErr   error
}

// PublishImage makes the fake puller publisher-capable so the service wires
// the publish route (mirrors the real pull client satisfying both).
func (f *fakePuller) PublishImage(_ context.Context, kind, key, dir string) (agentpull.PublishResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.publishCalls = append(f.publishCalls, agentprotocol.PublishImageRequest{Kind: kind, Key: key, Dir: dir})
	return agentpull.PublishResult{ManifestRef: "s3://bucket/publish/test/manifest.json", ArtifactDigest: "digest-test"}, nil
}

// PreparePublishImage makes the fake puller preparer-capable so the service
// wires the prepare route (mirrors the real pull client satisfying both).
func (f *fakePuller) PreparePublishImage(_ context.Context, _, _, _ string) (agentpull.PublishResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prepareCalls++
	if f.prepareErr != nil {
		return agentpull.PublishResult{}, f.prepareErr
	}
	return agentpull.PublishResult{ManifestRef: "s3://bucket/publish/test/manifest.json", ArtifactDigest: "digest-test"}, nil
}

func (f *fakePuller) lastPublish() agentprotocol.PublishImageRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.publishCalls) == 0 {
		return agentprotocol.PublishImageRequest{}
	}
	return f.publishCalls[len(f.publishCalls)-1]
}

func newFakePuller() *fakePuller {
	return &fakePuller{pulls: make(map[string]int), fail: make(map[string]error), seed: seedCache}
}

func (f *fakePuller) PullImage(_ context.Context, stateRoot, image string) error {
	f.mu.Lock()
	f.pulls[image]++
	fail := f.fail[image]
	f.mu.Unlock()
	if fail != nil {
		return fail
	}
	return f.seed(stateRoot, image)
}

func (f *fakePuller) PullImageAtDigest(ctx context.Context, stateRoot, image, _ string) error {
	return f.PullImage(ctx, stateRoot, image)
}

func (f *fakePuller) PullCheckpoint(_ context.Context, stateRoot, reference, _, _ string) error {
	f.mu.Lock()
	f.pulls[reference]++
	fail := f.fail[reference]
	f.mu.Unlock()
	if fail != nil {
		return fail
	}
	return f.seed(stateRoot, reference)
}

func (f *fakePuller) pullCount(image string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pulls[image]
}

// newServerFixture wires the Service + state + Server over a real Unix socket.
type serverFixture struct {
	server     *Server
	client     *http.Client
	socketPath string
	stateRoot  string
	state      *agentstate.State
	puller     *fakePuller
}

// socketCounter keeps test socket names unique; Unix socket paths are
// bounded (104 bytes on macOS), so the file lives in the OS temp root with
// a short name instead of under the long t.TempDir() path.
var socketCounter int64

func testSocketPath(t *testing.T) string {
	t.Helper()
	path := filepath.Join(os.TempDir(), fmt.Sprintf("fast-sandbox-agent-%d-%d.sock", os.Getpid(), atomic.AddInt64(&socketCounter, 1)))
	t.Cleanup(func() { _ = os.Remove(path) })
	return path
}

func newServerFixture(t *testing.T) *serverFixture {
	t.Helper()
	stateRoot := t.TempDir()
	puller := newFakePuller()
	state, err := agentstate.New(stateRoot)
	require.NoError(t, err)
	t.Cleanup(func() { _ = state.Close() })
	socketPath := testSocketPath(t)
	service := NewService(puller, state, stateRoot, WithServiceClock(func() time.Time { return time.Unix(1720000000, 0) }))
	server := New(service, socketPath)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = server.Serve(ctx) }()
	t.Cleanup(cancel)
	// Wait for the listener so dials never race socket creation.
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(socketPath); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("runtime-agent socket %s never appeared", socketPath)
		}
		time.Sleep(10 * time.Millisecond)
	}
	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
			},
			ForceAttemptHTTP2: false,
		},
	}
	fixture := &serverFixture{server: server, client: client, socketPath: socketPath, stateRoot: stateRoot, state: state, puller: puller}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
	})
	return fixture
}

func (f *serverFixture) do(t *testing.T, path string, body any) (int, agentprotocol.ErrorResponse, []byte) {
	t.Helper()
	payload, err := json.Marshal(body)
	require.NoError(t, err)
	request, err := http.NewRequest(http.MethodPost, "http://agent"+path, bytes.NewReader(payload))
	require.NoError(t, err)
	response, err := f.client.Do(request)
	require.NoError(t, err)
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	var wireError agentprotocol.ErrorResponse
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &wireError)
	}
	return response.StatusCode, wireError, raw
}

func identity(requestID string) agentprotocol.Identity {
	return agentprotocol.Identity{RequestID: requestID, Namespace: testNS, PodUID: testPod}
}

func TestServerPinImagePullsAndIsIdempotent(t *testing.T) {
	fixture := newServerFixture(t)

	status, wireError, raw := fixture.do(t, agentprotocol.RoutePinImage, agentprotocol.PinImageRequest{
		Identity: identity("req-1"), Image: testImage,
	})
	require.Equal(t, http.StatusOK, status)
	require.Empty(t, wireError.Code)
	var response agentprotocol.PinImageResponse
	require.NoError(t, json.Unmarshal(raw, &response))
	require.True(t, response.Ready)
	require.NotEmpty(t, response.ManifestDigest)
	require.Equal(t, 1, fixture.puller.pullCount(testImage))
	require.Equal(t, 1, fixture.state.Snapshot().PinCount)

	// The same request id replays the recorded outcome without re-pulling.
	status, wireError, raw = fixture.do(t, agentprotocol.RoutePinImage, agentprotocol.PinImageRequest{
		Identity: identity("req-1"), Image: testImage,
	})
	require.Equal(t, http.StatusOK, status)
	require.Empty(t, wireError.Code)
	var replayed agentprotocol.PinImageResponse
	require.NoError(t, json.Unmarshal(raw, &replayed))
	require.Equal(t, response, replayed)
	require.Equal(t, 1, fixture.puller.pullCount(testImage))

	// A second pin with a different request id pulls nothing (cache ready)
	// but records another reference.
	status, _, _ = fixture.do(t, agentprotocol.RoutePinImage, agentprotocol.PinImageRequest{
		Identity: identity("req-2"), Image: testImage,
	})
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, 1, fixture.puller.pullCount(testImage))
	require.Equal(t, 2, fixture.state.Snapshot().PinCount)
}

func TestServerPinImageReplayAfterEviction(t *testing.T) {
	for _, kind := range []string{"template", "checkpoint"} {
		t.Run(kind, func(t *testing.T) {
			fixture := newServerFixture(t)
			pin := agentprotocol.PinImageRequest{Identity: identity("req-1"), Image: testImage}
			cacheDir := filepath.Dir(agentpull.ImageRootfsPath(fixture.stateRoot, pin.Image))
			if kind == "checkpoint" {
				require.NoError(t, seedCache(fixture.stateRoot, pin.Image))
				digest, ok, err := agentpull.CachedManifestDigest(fixture.stateRoot, pin.Image)
				require.NoError(t, err)
				require.True(t, ok)
				pin.ManifestRef = "s3://bucket/checkpoints/test/manifest.json"
				pin.ArtifactDigest = digest
				require.NoError(t, os.RemoveAll(cacheDir))
			}

			status, wireError, raw := fixture.do(t, agentprotocol.RoutePinImage, pin)
			require.Equal(t, http.StatusOK, status)
			require.Empty(t, wireError.Code)
			var original agentprotocol.PinImageResponse
			require.NoError(t, json.Unmarshal(raw, &original))
			require.True(t, original.Ready)
			require.NotEmpty(t, original.ManifestDigest)
			require.Equal(t, 1, fixture.puller.pullCount(pin.Image))
			if kind == "checkpoint" {
				pin.ManifestRef = "s3://bucket/checkpoints/relocated/manifest.json"
			}

			// Cache eviction leaves the completed request in the agent journal.
			require.NoError(t, os.RemoveAll(cacheDir))
			status, wireError, raw = fixture.do(t, agentprotocol.RoutePinImage, pin)
			require.Equal(t, http.StatusOK, status)
			require.Empty(t, wireError.Code)
			var replayed agentprotocol.PinImageResponse
			require.NoError(t, json.Unmarshal(raw, &replayed))
			require.Equal(t, original, replayed)
			ready, err := agentpull.ImageReady(fixture.stateRoot, pin.Image)
			require.NoError(t, err)
			require.True(t, ready)
			require.Equal(t, 2, fixture.puller.pullCount(pin.Image))
			require.Equal(t, 1, fixture.state.Snapshot().PinCount)

			// A failed re-pull must report the error and allow the same pin to retry.
			require.NoError(t, os.RemoveAll(cacheDir))
			fixture.puller.fail[pin.Image] = fmt.Errorf("%w: %q", runtimecontract.ErrImageNotReady, pin.Image)
			status, wireError, _ = fixture.do(t, agentprotocol.RoutePinImage, pin)
			require.Equal(t, http.StatusNotFound, status)
			require.Equal(t, agentprotocol.ErrorNotFound, wireError.Code)
			require.Equal(t, 1, fixture.state.Snapshot().PinCount)

			delete(fixture.puller.fail, pin.Image)
			// A matching manifest alone is insufficient if an artifact
			// disappears during restoration.
			fixture.puller.seed = func(root, image string) error {
				if err := seedCache(root, image); err != nil {
					return err
				}
				return os.Remove(agentpull.ImageRootfsPath(root, image))
			}
			status, wireError, _ = fixture.do(t, agentprotocol.RoutePinImage, pin)
			require.Equal(t, http.StatusNotFound, status)
			require.Equal(t, agentprotocol.ErrorNotFound, wireError.Code)
			require.Equal(t, 1, fixture.state.Snapshot().PinCount)

			fixture.puller.seed = seedCache
			status, wireError, raw = fixture.do(t, agentprotocol.RoutePinImage, pin)
			require.Equal(t, http.StatusOK, status)
			require.Empty(t, wireError.Code)
			require.NoError(t, json.Unmarshal(raw, &replayed))
			require.Equal(t, original, replayed)
			ready, err = agentpull.ImageReady(fixture.stateRoot, pin.Image)
			require.NoError(t, err)
			require.True(t, ready)
			require.Equal(t, 5, fixture.puller.pullCount(pin.Image))
			require.Equal(t, 1, fixture.state.Snapshot().PinCount)
		})
	}
}

func TestServerPinImageReplayArgumentConflict(t *testing.T) {
	for _, field := range []string{"image", "artifactDigest"} {
		t.Run(field, func(t *testing.T) {
			fixture := newServerFixture(t)
			require.NoError(t, seedCache(fixture.stateRoot, testImage))
			digest, ok, err := agentpull.CachedManifestDigest(fixture.stateRoot, testImage)
			require.NoError(t, err)
			require.True(t, ok)
			pin := agentprotocol.PinImageRequest{Identity: identity("req-1"), Image: testImage,
				ManifestRef: "s3://bucket/checkpoints/test/manifest.json", ArtifactDigest: digest}
			status, _, _ := fixture.do(t, agentprotocol.RoutePinImage, pin)
			require.Equal(t, http.StatusOK, status)
			if field == "image" {
				pin.Image += "-other"
			} else {
				pin.ArtifactDigest = hexSHA256([]byte("different manifest"))
			}
			status, wireError, _ := fixture.do(t, agentprotocol.RoutePinImage, pin)
			require.Equal(t, http.StatusConflict, status)
			require.Equal(t, agentprotocol.ErrorConflict, wireError.Code)
			require.Zero(t, fixture.puller.pullCount(pin.Image))
			require.Equal(t, 1, fixture.state.Snapshot().PinCount)
		})
	}
}

func TestServerPinImageNotPublished(t *testing.T) {
	fixture := newServerFixture(t)
	fixture.puller.fail[testImage] = fmt.Errorf("%w: %q", runtimecontract.ErrImageNotReady, testImage)

	status, wireError, _ := fixture.do(t, agentprotocol.RoutePinImage, agentprotocol.PinImageRequest{
		Identity: identity("req-1"), Image: testImage,
	})
	require.Equal(t, http.StatusNotFound, status)
	require.Equal(t, agentprotocol.ErrorNotFound, wireError.Code)
}

func TestServerIdentityEnforcement(t *testing.T) {
	fixture := newServerFixture(t)

	// Empty PodUID is rejected on every RPC.
	status, wireError, _ := fixture.do(t, agentprotocol.RoutePinImage, agentprotocol.PinImageRequest{
		Identity: agentprotocol.Identity{RequestID: "req-1"}, Image: testImage,
	})
	require.Equal(t, http.StatusForbidden, status)
	require.Equal(t, agentprotocol.ErrorUnauthorized, wireError.Code)

	status, wireError, _ = fixture.do(t, agentprotocol.RouteHealth, agentprotocol.Identity{})
	require.Equal(t, http.StatusForbidden, status)
	require.Equal(t, agentprotocol.ErrorUnauthorized, wireError.Code)

	status, wireError, _ = fixture.do(t, agentprotocol.RouteCompatibility, agentprotocol.Identity{Namespace: testNS})
	require.Equal(t, http.StatusForbidden, status)
	require.Equal(t, agentprotocol.ErrorUnauthorized, wireError.Code)

	// A mutating RPC without its idempotency key is rejected.
	status, wireError, _ = fixture.do(t, agentprotocol.RoutePinImage, agentprotocol.PinImageRequest{
		Identity: agentprotocol.Identity{PodUID: testPod}, Image: testImage,
	})
	require.Equal(t, http.StatusBadRequest, status)
	require.Equal(t, agentprotocol.ErrorInvalidRequest, wireError.Code)
}

func TestServerCrossPodConflict(t *testing.T) {
	fixture := newServerFixture(t)

	status, _, _ := fixture.do(t, agentprotocol.RoutePinImage, agentprotocol.PinImageRequest{
		Identity: identity("req-1"), Image: testImage,
	})
	require.Equal(t, http.StatusOK, status)

	// Replaying pod-1's request id as pod-2 is a conflict.
	status, wireError, _ := fixture.do(t, agentprotocol.RoutePinImage, agentprotocol.PinImageRequest{
		Identity: agentprotocol.Identity{RequestID: "req-1", Namespace: testNS, PodUID: "pod-2"},
		Image:    testImage,
	})
	require.Equal(t, http.StatusConflict, status)
	require.Equal(t, agentprotocol.ErrorConflict, wireError.Code)
}

func TestServerLeaseDevicesFlow(t *testing.T) {
	fixture := newServerFixture(t)

	status, wireError, raw := fixture.do(t, agentprotocol.RouteLeaseDevices, agentprotocol.LeaseDevicesRequest{
		Identity: identity("req-1"), SandboxID: "sandbox-1", Image: testImage, MemSizeMiB: 4096,
	})
	require.Equal(t, http.StatusOK, status)
	require.Empty(t, wireError.Code)
	var response agentprotocol.LeaseDevicesResponse
	require.NoError(t, json.Unmarshal(raw, &response))
	require.NotEmpty(t, response.LeaseID)
	require.Equal(t, filepath.Join(fixture.stateRoot, "images", imageKeyHex(testImage), "rootfs.img"), response.RootfsDev)
	require.Equal(t, filepath.Join(fixture.stateRoot, "images", imageKeyHex(testImage), "memory.snap"), response.MemDev)
	require.Equal(t, 1, fixture.state.Snapshot().LeaseCount)

	// Business idempotency: a different request id for the same sandbox
	// returns the same lease.
	status, _, raw = fixture.do(t, agentprotocol.RouteLeaseDevices, agentprotocol.LeaseDevicesRequest{
		Identity: identity("req-2"), SandboxID: "sandbox-1", Image: testImage, MemSizeMiB: 4096,
	})
	require.Equal(t, http.StatusOK, status)
	var replayed agentprotocol.LeaseDevicesResponse
	require.NoError(t, json.Unmarshal(raw, &replayed))
	require.Equal(t, response.LeaseID, replayed.LeaseID)
	require.Equal(t, 1, fixture.state.Snapshot().LeaseCount)

	// Release by the owning pod.
	status, wireError, _ = fixture.do(t, agentprotocol.RouteReleaseDevices, agentprotocol.ReleaseDevicesRequest{
		Identity: identity("req-3"), LeaseID: response.LeaseID,
	})
	require.Equal(t, http.StatusNoContent, status)
	require.Empty(t, wireError.Code)
	require.Equal(t, 0, fixture.state.Snapshot().LeaseCount)

	// Cross-pod release of another sandbox's lease is a conflict.
	status, wireError, raw = fixture.do(t, agentprotocol.RouteLeaseDevices, agentprotocol.LeaseDevicesRequest{
		Identity: identity("req-4"), SandboxID: "sandbox-2", Image: testImage, MemSizeMiB: 4096,
	})
	require.Equal(t, http.StatusOK, status)
	require.Empty(t, wireError.Code)
	var second agentprotocol.LeaseDevicesResponse
	require.NoError(t, json.Unmarshal(raw, &second))
	status, wireError, _ = fixture.do(t, agentprotocol.RouteReleaseDevices, agentprotocol.ReleaseDevicesRequest{
		Identity: agentprotocol.Identity{RequestID: "req-5", Namespace: testNS, PodUID: "pod-2"},
		LeaseID:  second.LeaseID,
	})
	require.Equal(t, http.StatusConflict, status)
	require.Equal(t, agentprotocol.ErrorConflict, wireError.Code)

	// Releasing an unknown lease is an idempotent no-op, not an error.
	status, wireError, _ = fixture.do(t, agentprotocol.RouteReleaseDevices, agentprotocol.ReleaseDevicesRequest{
		Identity: identity("req-6"), LeaseID: "does-not-exist",
	})
	require.Equal(t, http.StatusNoContent, status)
	require.Empty(t, wireError.Code)
}

func TestServerListLeasesAndHealth(t *testing.T) {
	fixture := newServerFixture(t)
	_, _, _ = fixture.do(t, agentprotocol.RouteLeaseDevices, agentprotocol.LeaseDevicesRequest{
		Identity: identity("req-1"), SandboxID: "sandbox-1", Image: testImage, MemSizeMiB: 4096,
	})

	status, _, raw := fixture.do(t, agentprotocol.RouteListLeases, identity(""))
	require.Equal(t, http.StatusOK, status)
	var list agentprotocol.ListLeasesResponse
	require.NoError(t, json.Unmarshal(raw, &list))
	require.Len(t, list.Leases, 1)
	require.Equal(t, "sandbox-1", list.Leases[0].SandboxID)
	require.Equal(t, testPod, list.Leases[0].PodUID)

	status, _, raw = fixture.do(t, agentprotocol.RouteHealth, identity(""))
	require.Equal(t, http.StatusOK, status)
	var health agentprotocol.HealthResponse
	require.NoError(t, json.Unmarshal(raw, &health))
	require.True(t, health.OK)
	require.Equal(t, 1, health.LeaseCount)
	require.Equal(t, 1, health.ImageCount)
	require.True(t, health.CacheBytes > 0)
}

func TestServerCompatibilityPlaceholder(t *testing.T) {
	fixture := newServerFixture(t)
	status, _, raw := fixture.do(t, agentprotocol.RouteCompatibility, identity(""))
	require.Equal(t, http.StatusOK, status)
	var response agentprotocol.CompatibilityResponse
	require.NoError(t, json.Unmarshal(raw, &response))
	require.Equal(t, compatibilityPlaceholder, response.CompatibilityClass)
}

func TestServerUnpinLifecycle(t *testing.T) {
	fixture := newServerFixture(t)
	_, _, _ = fixture.do(t, agentprotocol.RoutePinImage, agentprotocol.PinImageRequest{
		Identity: identity("req-1"), Image: testImage,
	})
	require.Equal(t, 1, fixture.state.Snapshot().PinCount)

	status, wireError, _ := fixture.do(t, agentprotocol.RouteUnpinImage, agentprotocol.UnpinImageRequest{
		Identity: identity("req-2"), Image: testImage,
	})
	require.Equal(t, http.StatusNoContent, status)
	require.Empty(t, wireError.Code)
	require.Equal(t, 0, fixture.state.Snapshot().PinCount)

	// Replaying the unpin request id stays a no-op (no negative count).
	status, _, _ = fixture.do(t, agentprotocol.RouteUnpinImage, agentprotocol.UnpinImageRequest{
		Identity: identity("req-2"), Image: testImage,
	})
	require.Equal(t, http.StatusNoContent, status)
	require.Equal(t, 0, fixture.state.Snapshot().PinCount)
}

func TestServerUnknownRouteAndMethod(t *testing.T) {
	fixture := newServerFixture(t)

	response, err := fixture.client.Post("http://agent"+agentprotocol.RouteHealth, "application/json", nil)
	require.NoError(t, err)
	response.Body.Close()
	require.Equal(t, http.StatusBadRequest, response.StatusCode) // missing identity

	request, err := http.NewRequest(http.MethodGet, "http://agent"+agentprotocol.RouteHealth, nil)
	require.NoError(t, err)
	response, err = fixture.client.Do(request)
	require.NoError(t, err)
	response.Body.Close()
	require.Equal(t, http.StatusMethodNotAllowed, response.StatusCode)

	request, err = http.NewRequest(http.MethodPost, "http://agent/unknown", bytes.NewReader([]byte(`{}`)))
	require.NoError(t, err)
	response, err = fixture.client.Do(request)
	require.NoError(t, err)
	response.Body.Close()
	require.Equal(t, http.StatusNotFound, response.StatusCode)
}

func TestServerRejectsUnknownFields(t *testing.T) {
	fixture := newServerFixture(t)
	status, wireError, _ := fixture.doRaw(t, agentprotocol.RoutePinImage, `{
		"requestId":"req-1","podUid":"pod-1","namespace":"ns",
		"image":"img","unexpected":true
	}`)
	require.Equal(t, http.StatusBadRequest, status)
	require.Equal(t, agentprotocol.ErrorInvalidRequest, wireError.Code)
}

func (f *serverFixture) doRaw(t *testing.T, path, body string) (int, agentprotocol.ErrorResponse, []byte) {
	t.Helper()
	request, err := http.NewRequest(http.MethodPost, "http://agent"+path, bytes.NewReader([]byte(body)))
	require.NoError(t, err)
	response, err := f.client.Do(request)
	require.NoError(t, err)
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	var wireError agentprotocol.ErrorResponse
	if len(raw) > 0 {
		_ = json.Unmarshal(raw, &wireError)
	}
	return response.StatusCode, wireError, raw
}

func TestServerConcurrentSameRequestID(t *testing.T) {
	fixture := newServerFixture(t)

	var wg sync.WaitGroup
	results := make([]int, 6)
	for index := 0; index < len(results); index++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			results[index], _, _ = fixture.do(t, agentprotocol.RoutePinImage, agentprotocol.PinImageRequest{
				Identity: identity("req-1"), Image: testImage,
			})
		}(index)
	}
	wg.Wait()
	for _, status := range results {
		require.Equal(t, http.StatusOK, status)
	}
	require.Equal(t, 1, fixture.puller.pullCount(testImage))
	require.Equal(t, 1, fixture.state.Snapshot().PinCount)
}

func TestPublishRouteAcceptsCheckpointWithoutKey(t *testing.T) {
	fixture := newServerFixture(t)
	status, wireErr, raw := fixture.do(t, agentprotocol.RoutePublishImage, agentprotocol.PublishImageRequest{
		Identity: identity("publish-checkpoint"),
		Kind:     agentprotocol.PublishKindCheckpoint,
		Dir:      "/tmp/staging",
	})
	require.Equal(t, http.StatusOK, status, "%s", string(raw))
	require.Empty(t, wireErr.Code)
	published := fixture.puller.lastPublish()
	require.Equal(t, agentprotocol.PublishKindCheckpoint, published.Kind)
	require.Empty(t, published.Key)
	require.Equal(t, "/tmp/staging", published.Dir)
}

func TestPublishRouteRejectsTemplateWithoutKey(t *testing.T) {
	fixture := newServerFixture(t)
	status, wireErr, _ := fixture.do(t, agentprotocol.RoutePublishImage, agentprotocol.PublishImageRequest{
		Identity: identity("publish-template"),
		Kind:     agentprotocol.PublishKindTemplate,
		Dir:      "/tmp/staging",
	})
	require.Equal(t, http.StatusBadRequest, status)
	require.Equal(t, agentprotocol.ErrorInvalidRequest, wireErr.Code)
	require.Contains(t, wireErr.Message, "publish key is required")
	require.Empty(t, fixture.puller.lastPublish(), "a rejected publish must not reach the publisher")
}

func TestPreparePublishRouteValidatesWithoutUploading(t *testing.T) {
	fixture := newServerFixture(t)
	status, wireErr, raw := fixture.do(t, agentprotocol.RoutePreparePublishImage, agentprotocol.PublishImageRequest{
		Identity: identity("prepare-checkpoint"),
		Kind:     agentprotocol.PublishKindCheckpoint,
		Dir:      "/tmp/staging",
	})
	require.Equal(t, http.StatusOK, status, "%s", string(raw))
	require.Empty(t, wireErr.Code)
	require.Equal(t, 1, fixture.puller.prepareCalls)
	require.Empty(t, fixture.puller.lastPublish(), "prepare must not reach the upload path")

	// A template prepare without a key is rejected before the preparer.
	status, wireErr, _ = fixture.do(t, agentprotocol.RoutePreparePublishImage, agentprotocol.PublishImageRequest{
		Identity: identity("prepare-template"),
		Kind:     agentprotocol.PublishKindTemplate,
		Dir:      "/tmp/staging",
	})
	require.Equal(t, http.StatusBadRequest, status)
	require.Equal(t, agentprotocol.ErrorInvalidRequest, wireErr.Code)
	require.Equal(t, 1, fixture.puller.prepareCalls)

	// A read-only store maps ErrNotWritable to 403 Forbidden (matching PublishImage).
	fixture.puller.prepareErr = agentpull.ErrNotWritable
	status, wireErr, _ = fixture.do(t, agentprotocol.RoutePreparePublishImage, agentprotocol.PublishImageRequest{
		Identity: identity("prepare-readonly"),
		Kind:     agentprotocol.PublishKindCheckpoint,
		Dir:      "/tmp/staging",
	})
	require.Equal(t, http.StatusForbidden, status)
	require.Equal(t, agentprotocol.ErrorForbidden, wireErr.Code)
}

func TestServerPinImageFailsWhenPullLeavesNoCommittedManifest(t *testing.T) {
	fixture := newServerFixture(t)
	fixture.puller.seed = func(string, string) error { return nil }

	status, wireErr, _ := fixture.do(t, agentprotocol.RoutePinImage, agentprotocol.PinImageRequest{
		Identity: identity("req-no-commit"), Image: testImage,
	})
	require.Equal(t, http.StatusNotFound, status)
	require.Equal(t, agentprotocol.ErrorNotFound, wireErr.Code)

	status, wireErr, _ = fixture.do(t, agentprotocol.RoutePinImage, agentprotocol.PinImageRequest{
		Identity:       identity("req-ckpt-no-commit"),
		Image:          "checkpoint:deadbeef",
		ManifestRef:    "s3://bucket/checkpoints/deadbeef/manifest.json",
		ArtifactDigest: "deadbeef",
	})
	require.Equal(t, http.StatusNotFound, status)
	require.Equal(t, agentprotocol.ErrorNotFound, wireErr.Code)
}

func TestServerPinImageRequiresCompleteArtifactSetAndValidCheckpoint(t *testing.T) {
	// A pull that writes manifest.json without rootfs.img (e.g., swept before
	// commitManifest) must fail PinImage instead of recording a committed pin.
	fixture := newServerFixture(t)
	fixture.puller.seed = func(stateRoot, image string) error {
		if err := seedCache(stateRoot, image); err != nil {
			return err
		}
		return os.Remove(filepath.Join(stateRoot, "images", imageKeyHex(image), "rootfs.img"))
	}

	status, wireErr, _ := fixture.do(t, agentprotocol.RoutePinImage, agentprotocol.PinImageRequest{
		Identity: identity("req-missing-rootfs"), Image: testImage,
	})
	require.Equal(t, http.StatusNotFound, status)
	require.Equal(t, agentprotocol.ErrorNotFound, wireErr.Code)
	require.Equal(t, 0, fixture.state.Snapshot().PinCount)

	// Checkpoint pull with manifest.json present but rootfs.img missing also fails.
	status, wireErr, _ = fixture.do(t, agentprotocol.RoutePinImage, agentprotocol.PinImageRequest{
		Identity:       identity("req-ckpt-missing-rootfs"),
		Image:          "checkpoint:missing-rootfs",
		ManifestRef:    "s3://bucket/checkpoints/missing-rootfs/manifest.json",
		ArtifactDigest: "any-digest",
	})
	require.Equal(t, http.StatusNotFound, status)
	require.Equal(t, agentprotocol.ErrorNotFound, wireErr.Code)

	// Checkpoint pull with a digest mismatch fails even when all files exist.
	fixture.puller.seed = seedCache
	status, wireErr, _ = fixture.do(t, agentprotocol.RoutePinImage, agentprotocol.PinImageRequest{
		Identity:       identity("req-ckpt-wrong-digest"),
		Image:          "checkpoint:wrong-digest",
		ManifestRef:    "s3://bucket/checkpoints/wrong-digest/manifest.json",
		ArtifactDigest: "0000000000000000000000000000000000000000000000000000000000000000",
	})
	require.Equal(t, http.StatusNotFound, status)
	require.Equal(t, agentprotocol.ErrorNotFound, wireErr.Code)

	// Checkpoint pull with a rootfsOnly manifest fails even when digest matches.
	rootfsOnlyRef := "checkpoint:rootfs-only"
	rootfsOnlyBytes := []byte("rootfs-only-content")
	rootfsOnlyManifest := artifacts.VMManifest{
		SchemaVersion: artifacts.VMManifestVersion,
		Runtime:       "firecracker",
		Machine:       artifacts.VMMachine{VCPUCount: 1, MemoryMiB: 1, RootfsSizeMiB: 1, RootfsDriveID: "rootfs", RootfsDrivePath: "rootfs.img"},
		Kernel:        artifacts.VMKernel{Version: "6.1.177", Cmdline: "root=/dev/vda rw"},
		Compatibility: artifacts.SnapshotCompatibility{CPUArch: "x86_64", CPUTemplate: artifacts.CPUTemplateT2, FirecrackerVersion: "1.16.1"},
		Platform:      &artifacts.VMPlatform{SnapshotMode: "rootfsOnly"},
		Files: map[string]artifacts.ManifestFile{
			"rootfs.ext4": {SHA256: hexSHA256(rootfsOnlyBytes), SizeBytes: int64(len(rootfsOnlyBytes))},
		},
	}
	rootfsOnlyPayload, err := artifacts.MarshalVMManifest(rootfsOnlyManifest)
	require.NoError(t, err)
	fixture.puller.seed = func(stateRoot, image string) error {
		dir := filepath.Join(stateRoot, "images", imageKeyHex(image))
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, "rootfs.img"), rootfsOnlyBytes, 0o640); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dir, "manifest.json"), rootfsOnlyPayload, 0o640)
	}
	status, wireErr, _ = fixture.do(t, agentprotocol.RoutePinImage, agentprotocol.PinImageRequest{
		Identity:       identity("req-ckpt-rootfsonly"),
		Image:          rootfsOnlyRef,
		ManifestRef:    "s3://bucket/checkpoints/rootfs-only/manifest.json",
		ArtifactDigest: hexSHA256(rootfsOnlyPayload),
	})
	require.Equal(t, http.StatusNotFound, status)
	require.Equal(t, agentprotocol.ErrorNotFound, wireErr.Code)

	// A complete non-rootfsOnly checkpoint whose manifest digest matches succeeds.
	validRef := "checkpoint:valid"
	require.NoError(t, seedCache(fixture.stateRoot, validRef))
	validDigest, ok, err := agentpull.CachedManifestDigest(fixture.stateRoot, validRef)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, os.RemoveAll(filepath.Join(fixture.stateRoot, "images", imageKeyHex(validRef))))
	fixture.puller.seed = seedCache
	status, wireErr, _ = fixture.do(t, agentprotocol.RoutePinImage, agentprotocol.PinImageRequest{
		Identity:       identity("req-ckpt-valid"),
		Image:          validRef,
		ManifestRef:    "s3://bucket/checkpoints/valid/manifest.json",
		ArtifactDigest: validDigest,
	})
	require.Equal(t, http.StatusOK, status)
	require.Empty(t, wireErr.Code)
}

func TestServerHealthProbeSkipsTracing(t *testing.T) {
	spans := observabilitytest.Install(t)
	fixture := newServerFixture(t)

	status, wireErr, _ := fixture.do(t, agentprotocol.RouteHealth, identity(""))
	require.Equal(t, http.StatusOK, status)
	require.Empty(t, wireErr.Code)
	require.Empty(t, spans.Ended(), "/v1/health probes must not emit root trace spans")
}

func TestServerClearsDrainMarkerOnStartAndDrainsInFlightOnShutdown(t *testing.T) {
	tempDir, err := os.MkdirTemp("/tmp", "agent-shutdown-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(tempDir) })

	socketPath := filepath.Join(tempDir, "runtime.sock")
	drainMarker := filepath.Join(tempDir, agentprotocol.DrainMarkerFileName)
	require.NoError(t, os.WriteFile(drainMarker, nil, 0o644))

	stateRoot := t.TempDir()
	state, err := agentstate.New(stateRoot)
	require.NoError(t, err)
	t.Cleanup(func() { _ = state.Close() })

	started := make(chan struct{})
	release := make(chan struct{})
	puller := newFakePuller()
	puller.seed = func(root, image string) error {
		close(started)
		<-release
		return seedCache(root, image)
	}

	service := NewService(puller, state, stateRoot)
	srv := New(service, socketPath)
	srv.ShutdownTimeout = 2 * time.Second

	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(ctx) }()

	require.Eventually(t, func() bool {
		if _, statErr := os.Stat(socketPath); statErr != nil {
			return false
		}
		_, markerErr := os.Stat(drainMarker)
		return errors.Is(markerErr, os.ErrNotExist)
	}, 3*time.Second, 10*time.Millisecond, "replacement server must bind socket and clear preStop drain marker")

	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			DisableKeepAlives: true,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", socketPath)
			},
		},
	}
	payload, err := json.Marshal(agentprotocol.PinImageRequest{Identity: identity("req-drain"), Image: testImage})
	require.NoError(t, err)
	reqDone := make(chan int, 1)
	go func() {
		req, reqErr := http.NewRequest(http.MethodPost, "http://agent"+agentprotocol.RoutePinImage, bytes.NewReader(payload))
		if reqErr != nil {
			reqDone <- 0
			return
		}
		resp, doErr := client.Do(req)
		if doErr != nil {
			reqDone <- 0
			return
		}
		defer resp.Body.Close()
		reqDone <- resp.StatusCode
	}()

	<-started
	cancel()
	time.Sleep(100 * time.Millisecond)
	close(release)

	require.Equal(t, http.StatusOK, <-reqDone, "in-flight request must finish during graceful shutdown")
	require.ErrorIs(t, <-serveDone, context.Canceled)
	require.Equal(t, 45*time.Second, DefaultShutdownTimeout)
}

func TestServerMutatingRequestPropagatesTraceAndContextIdentity(t *testing.T) {
	spans := observabilitytest.Install(t)
	fixture := newServerFixture(t)

	var seenIdentity observability.Identity
	innerBackend := fixture.server.Backend
	fixture.server.Backend = &identityRecordingBackend{
		Backend: innerBackend,
		onPin: func(ctx context.Context) {
			seenIdentity = observability.IdentityFromContext(ctx)
		},
	}

	status, wireErr, _ := fixture.do(t, agentprotocol.RoutePinImage, agentprotocol.PinImageRequest{
		Identity: agentprotocol.Identity{RequestID: "req-trace-42", Namespace: "tenant-trace", PodUID: "pod-trace-9"},
		Image:    testImage,
	})
	require.Equal(t, http.StatusOK, status)
	require.Empty(t, wireErr.Code)
	require.Equal(t, "req-trace-42", seenIdentity.RequestID)
	require.Equal(t, "tenant-trace", seenIdentity.Namespace)
	require.Equal(t, "pod-trace-9", seenIdentity.FastletPodUID)

	ended := spans.Ended()
	require.NotEmpty(t, ended)
	attrs := make(map[attribute.Key]string)
	for _, kv := range ended[len(ended)-1].Attributes() {
		attrs[kv.Key] = kv.Value.AsString()
	}
	require.Equal(t, "req-trace-42", attrs["fast_sandbox.request_id"])
	require.Equal(t, "tenant-trace", attrs["fast_sandbox.namespace"])
	require.Equal(t, "pod-trace-9", attrs["fast_sandbox.fastlet_pod_uid"])
}

type identityRecordingBackend struct {
	Backend
	onPin func(context.Context)
}

func (b *identityRecordingBackend) PinImage(ctx context.Context, req agentprotocol.PinImageRequest) (agentprotocol.PinImageResponse, error) {
	if b.onPin != nil {
		b.onPin(ctx)
	}
	return b.Backend.PinImage(ctx, req)
}

func TestServiceHealthCountsAllocatedCacheBytesAndCachesWithTTL(t *testing.T) {
	stateRoot := t.TempDir()
	st, err := agentstate.New(stateRoot)
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })

	now := time.Unix(1720000000, 0)
	svc := NewService(newFakePuller(), st, stateRoot, WithServiceClock(func() time.Time { return now }))

	dir := filepath.Join(stateRoot, "images", imageKeyHex("sparse-img"))
	require.NoError(t, os.MkdirAll(dir, 0o750))
	sparsePath := filepath.Join(dir, "rootfs.img")
	f, err := os.Create(sparsePath)
	require.NoError(t, err)
	const logicalBytes = int64(64 << 20)
	_, err = f.WriteAt([]byte("allocated"), 0)
	require.NoError(t, err)
	require.NoError(t, f.Truncate(logicalBytes))
	require.NoError(t, f.Close())

	first, err := svc.Health(context.Background())
	require.NoError(t, err)
	require.Greater(t, first.CacheBytes, int64(0))
	require.Less(t, first.CacheBytes, int64(4<<20), "CacheBytes must report allocated bytes rather than 64MiB logical sparse size")

	// Write an additional file within the 5s TTL: cached value is served without re-walking.
	extraPath := filepath.Join(dir, "extra.bin")
	require.NoError(t, os.WriteFile(extraPath, bytes.Repeat([]byte("x"), 64<<10), 0o640))
	now = now.Add(2 * time.Second)
	withinTTL, err := svc.Health(context.Background())
	require.NoError(t, err)
	require.Equal(t, first.CacheBytes, withinTTL.CacheBytes)

	// After the 5s TTL expires, Health refreshes cacheBytes.
	now = now.Add(4 * time.Second)
	refreshed, err := svc.Health(context.Background())
	require.NoError(t, err)
	require.Greater(t, refreshed.CacheBytes, first.CacheBytes)
}
