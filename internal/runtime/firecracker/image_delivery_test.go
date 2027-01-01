package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// materializingAgent is a fake agent whose PinImage commits the restore set
// into the shared cache root, mirroring the real agent's pull-commit behavior:
// the artifacts first, manifest.json last as the commit point.
// noCommit simulates an agent journal replay: PinImage succeeds without
// materializing any artifact. withholdManifest freezes the pull inside its
// commit window: every artifact is in place but manifest.json is not yet.
type materializingAgent struct {
	*fakeAgentClient
	cacheRoot        string
	mu               sync.Mutex
	pinErr           error
	pinCount         int
	noCommit         bool
	withholdManifest bool
}

func (m *materializingAgent) PinImage(ctx context.Context, requestID, image string) (string, error) {
	m.mu.Lock()
	err := m.pinErr
	m.mu.Unlock()
	if err != nil {
		return "", err
	}
	digest, err := m.fakeAgentClient.PinImage(ctx, requestID, image)
	if err != nil {
		return "", err
	}
	m.mu.Lock()
	m.pinCount++
	noCommit := m.noCommit
	withholdManifest := m.withholdManifest
	m.mu.Unlock()
	if noCommit {
		return digest, nil
	}
	dir := filepath.Join(m.cacheRoot, imageCacheDir, imageKey(image))
	if err := writeRestoreArtifacts(dir); err != nil {
		return "", err
	}
	if withholdManifest {
		return digest, nil
	}
	if err := commitTestManifest(dir); err != nil {
		return "", err
	}
	return digest, nil
}

// writeRestoreArtifacts writes the restore set's artifacts (rootfs, vmstate,
// memory) without the manifest: the cache state inside a pull's commit window.
// A partial set (rootfs only) must NOT count as delivered either.
func writeRestoreArtifacts(dir string) error {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	for name, payload := range map[string]string{
		rootfsImageName:     "rootfs-image-data",
		vmstateSnapshotName: "vmstate-snapshot-data",
		memorySnapshotName:  "memory-snapshot-data",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(payload), 0o640); err != nil {
			return err
		}
	}
	return nil
}

// commitTestManifest writes manifest.json, the pull's commit point.
func commitTestManifest(dir string) error {
	payload, err := json.Marshal(newMetadataTestVMManifest())
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir, artifacts.VMManifestName), payload, 0o640)
}

// PinCheckpoint materializes the checkpoint set through the same fake
// commit path; the cache is keyed by the checkpoint reference.
func (m *materializingAgent) PinCheckpoint(ctx context.Context, requestID, reference, _, _ string) (string, error) {
	return m.PinImage(ctx, requestID, reference)
}

func (m *materializingAgent) setPinErr(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pinErr = err
}

func (m *materializingAgent) deliveredPins() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.pinCount
}

const deliveryTestImage = "example.com/sandbox:v1"

func newDeliveryServices(t *testing.T, agent AgentClient, failureWindow time.Duration) (string, *firecrackerBackendServices) {
	t.Helper()
	stateRoot := t.TempDir()
	cfg := firecrackerConfigForTest(t, stateRoot)
	bCfg := BackendConfig{
		FastletPodUID:              "pod-1",
		AgentClient:                agent,
		ImageDeliveryFailureWindow: failureWindow,
	}
	if agent != nil {
		bCfg.AgentSocket = "/run/fast-sandbox/firecracker/runtime.sock"
	}
	return stateRoot, newFirecrackerBackendServices(bCfg, cfg, "")
}

func seedCachedRestoreSet(t *testing.T, stateRoot, image string) {
	t.Helper()
	dir := filepath.Join(stateRoot, imageCacheDir, imageKey(image))
	require.NoError(t, writeRestoreArtifacts(dir))
	require.NoError(t, commitTestManifest(dir))
}

func waitDeliveryIdle(t *testing.T, services *firecrackerBackendServices, reference string) {
	t.Helper()
	services.mu.RLock()
	entry := services.imageDeliveries[imageKey(reference)]
	services.mu.RUnlock()
	if entry == nil {
		return
	}
	require.Eventually(t, func() bool {
		entry.mu.Lock()
		defer entry.mu.Unlock()
		return !entry.inFlight
	}, 5*time.Second, time.Millisecond)
}

func TestDeliverImageReportsDeliveredWhenCached(t *testing.T) {
	stateRoot, services := newDeliveryServices(t, nil, 0)
	seedCachedRestoreSet(t, stateRoot, deliveryTestImage)

	status, err := services.DeliverImage(context.Background(), deliveryTestImage)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ImageDelivered, status)
}

func TestImageGCProtectsDeliveryUntilAttemptFails(t *testing.T) {
	root, services := newDeliveryServices(t, &fakeAgentClient{}, 0)
	services.imageCacheLimitBytes = 1
	dir := filepath.Join(root, imageCacheDir, imageKey(deliveryTestImage))
	written := make(chan error, 1)
	finish := make(chan struct{})
	release := sync.OnceFunc(func() { close(finish) })
	defer release()
	status, err := services.deliverReference(deliveryTestImage, func(context.Context) error {
		written <- writeRestoreArtifacts(dir)
		<-finish
		return errors.New("transfer interrupted before manifest commit")
	})
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ImageDelivering, status)
	require.NoError(t, <-written)

	seedCachedRestoreSet(t, root, "unused")
	services.gcImageCache()
	require.FileExists(t, filepath.Join(dir, rootfsImageName))
	require.NoDirExists(t, filepath.Join(root, imageCacheDir, imageKey("unused")))

	release()
	waitDeliveryIdle(t, services, deliveryTestImage)
	services.gcImageCache()
	require.NoDirExists(t, dir)
}

func TestDeliverImageLocalModeMissingIsImpossible(t *testing.T) {
	_, services := newDeliveryServices(t, nil, 0)

	status, err := services.DeliverImage(context.Background(), deliveryTestImage)
	require.ErrorIs(t, err, ErrImageNotReady)
	require.Equal(t, runtimecontract.ImageDeliveryStatus(""), status)

	status, err = services.DeliverImage(context.Background(), "")
	require.ErrorIs(t, err, ErrInvalidConfig)
	require.Equal(t, runtimecontract.ImageDeliveryStatus(""), status)
}

func TestDeliverImageKicksBackgroundAttemptUntilCommitted(t *testing.T) {
	stateRoot := t.TempDir()
	agent := &materializingAgent{fakeAgentClient: &fakeAgentClient{}, cacheRoot: stateRoot}
	services := newFirecrackerBackendServices(BackendConfig{
		FastletPodUID: "pod-1",
		AgentSocket:   "/run/fast-sandbox/firecracker/runtime.sock",
		AgentClient:   agent,
	}, firecrackerConfigForTest(t, stateRoot), "")

	started := time.Now()
	status, err := services.DeliverImage(context.Background(), deliveryTestImage)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ImageDelivering, status)

	// Wait for the pull's commit point (manifest.json), not just the rootfs:
	// until the agent commits, delivery correctly reports Delivering.
	require.Eventually(t, func() bool {
		return verifyDeliveredImage(stateRoot, deliveryTestImage, true) == nil
	}, 5*time.Second, 20*time.Millisecond, "background delivery must commit the image")

	require.GreaterOrEqual(t, agent.deliveredPins(), 1)
	require.Less(t, time.Since(started), 5*time.Second, "DeliverImage must never block on the transfer")

	status, err = services.DeliverImage(context.Background(), deliveryTestImage)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ImageDelivered, status)
}

// TestDeliverImageReportsReplayWithoutLocalCommitAsFailure: the agent journal
// replays a committed PinImage without re-pulling, so a cache purged under a
// committed pin must surface as a terminal attempt error (never as a success
// that loops forever).
func TestDeliverImageReportsReplayWithoutLocalCommitAsFailure(t *testing.T) {
	stateRoot := t.TempDir()
	agent := &materializingAgent{fakeAgentClient: &fakeAgentClient{}, cacheRoot: stateRoot, noCommit: true}
	services := newFirecrackerBackendServices(BackendConfig{
		FastletPodUID: "pod-1",
		AgentSocket:   "/run/fast-sandbox/firecracker/runtime.sock",
		AgentClient:   agent,
	}, firecrackerConfigForTest(t, stateRoot), "")

	status, err := services.DeliverImage(context.Background(), deliveryTestImage)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ImageDelivering, status)

	var reported error
	require.Eventually(t, func() bool {
		_, err := services.DeliverImage(context.Background(), deliveryTestImage)
		if err != nil {
			reported = err
			return true
		}
		return false
	}, 5*time.Second, 20*time.Millisecond, "a replay without a local commit point must fail the attempt")
	require.ErrorIs(t, reported, ErrImageNotReady)
	require.Contains(t, reported.Error(), "no committed restore set")
	require.NotZero(t, agent.deliveredPins())
}

func TestDeliverImageIsSingleFlight(t *testing.T) {
	stateRoot := t.TempDir()
	agent := &materializingAgent{fakeAgentClient: &fakeAgentClient{}, cacheRoot: stateRoot}
	services := newFirecrackerBackendServices(BackendConfig{
		FastletPodUID: "pod-1",
		AgentSocket:   "/run/fast-sandbox/firecracker/runtime.sock",
		AgentClient:   agent,
	}, firecrackerConfigForTest(t, stateRoot), "")

	statuses := make(chan runtimecontract.ImageDeliveryStatus, 2)
	for range 2 {
		go func() {
			status, err := services.DeliverImage(context.Background(), deliveryTestImage)
			require.NoError(t, err)
			statuses <- status
		}()
	}
	for range 2 {
		status := <-statuses
		// The fake delivery is fast: a caller either coalesces into the
		// single in-flight attempt (Delivering) or polls after the commit
		// (Delivered). Both are correct single-flight outcomes.
		require.Contains(t,
			[]runtimecontract.ImageDeliveryStatus{runtimecontract.ImageDelivering, runtimecontract.ImageDelivered},
			status)
	}
	require.Eventually(t, func() bool {
		_, resolveErr := resolveRootfsImage(stateRoot, deliveryTestImage)
		return resolveErr == nil
	}, 5*time.Second, 20*time.Millisecond)
	require.Equal(t, 1, agent.deliveredPins(), "concurrent deliveries must coalesce into one attempt")
}

func TestDeliverImageReportsFailureOnceThenRecoversAfterWindow(t *testing.T) {
	stateRoot := t.TempDir()
	agent := &materializingAgent{fakeAgentClient: &fakeAgentClient{}, cacheRoot: stateRoot}
	services := newFirecrackerBackendServices(BackendConfig{
		FastletPodUID:              "pod-1",
		AgentSocket:                "/run/fast-sandbox/firecracker/runtime.sock",
		AgentClient:                agent,
		ImageDeliveryFailureWindow: 300 * time.Millisecond,
	}, firecrackerConfigForTest(t, stateRoot), "")
	boom := errors.New("remote image index 404")

	agent.setPinErr(boom)
	status, err := services.DeliverImage(context.Background(), deliveryTestImage)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ImageDelivering, status)

	// The finished attempt failure is reported at most once per window.
	var reported error
	require.Eventually(t, func() bool {
		_, err := services.DeliverImage(context.Background(), deliveryTestImage)
		if err != nil {
			reported = err
			return true
		}
		return false
	}, 5*time.Second, 20*time.Millisecond, "the failed attempt must surface to polling callers")
	require.ErrorIs(t, reported, boom)

	// Within the window the failure stays sticky (no doomed new attempt).
	_, err = services.DeliverImage(context.Background(), deliveryTestImage)
	require.ErrorIs(t, err, boom)

	// After the window a fresh attempt runs; once the remote recovers the
	// image is delivered.
	time.Sleep(400 * time.Millisecond)
	agent.setPinErr(nil)
	status, err = services.DeliverImage(context.Background(), deliveryTestImage)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ImageDelivering, status)
	require.Eventually(t, func() bool {
		_, resolveErr := resolveRootfsImage(stateRoot, deliveryTestImage)
		return resolveErr == nil
	}, 5*time.Second, 20*time.Millisecond)
}

// TestDeliverImagePartialCacheIsNotDelivered: a cache with only the rootfs
// committed (snapshots still transferring) must keep reporting Delivering and
// re-attempt delivery, never Delivered — the readiness criterion is the
// complete restore set, the same one EnsureSandbox's restore path enforces.
func TestDeliverImagePartialCacheIsNotDelivered(t *testing.T) {
	stateRoot, services := newDeliveryServices(t, nil, 0)
	dir := filepath.Join(stateRoot, imageCacheDir, imageKey(deliveryTestImage))
	require.NoError(t, os.MkdirAll(dir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(dir, rootfsImageName), []byte("rootfs-image-data"), 0o640))

	// Local mode (no agent): a partial cache is NOT ready, so delivery is
	// impossible and the call reports ErrImageNotReady — never Delivered.
	status, err := services.DeliverImage(context.Background(), deliveryTestImage)
	require.ErrorIs(t, err, ErrImageNotReady)
	require.Equal(t, runtimecontract.ImageDeliveryStatus(""), status)

	// The same criterion gates the synchronous create path: a partial cache
	// parks (or fails in local mode) before any network slot is acquired.
	require.ErrorIs(t, verifyRestorableImage(stateRoot, deliveryTestImage), ErrImageNotReady)
}

// TestDeliverImageWithoutCommittedManifestIsNotDelivered is the regression
// test for the cross-node restore race: the agent renames rootfs, vmstate and
// memory into the cache before it commits manifest.json. A delivery poll that
// lands in that window must report Delivering, never Delivered, or the boot
// worker reaches EnsureSandbox while manifest.json is still absent.
func TestDeliverImageWithoutCommittedManifestIsNotDelivered(t *testing.T) {
	stateRoot := t.TempDir()
	agent := &materializingAgent{fakeAgentClient: &fakeAgentClient{}, cacheRoot: stateRoot, withholdManifest: true}
	services := newFirecrackerBackendServices(BackendConfig{
		FastletPodUID: "pod-1",
		AgentSocket:   "/run/fast-sandbox/firecracker/runtime.sock",
		AgentClient:   agent,
	}, firecrackerConfigForTest(t, stateRoot), "")
	dir := filepath.Join(stateRoot, imageCacheDir, imageKey(deliveryTestImage))
	require.NoError(t, writeRestoreArtifacts(dir))
	require.NoError(t, verifyRestorableImage(stateRoot, deliveryTestImage), "precondition: the artifacts alone pass the restore-set check")

	status, err := services.DeliverImage(context.Background(), deliveryTestImage)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ImageDelivering, status, "artifacts without the committed manifest are a pull in flight")

	// The fake agent returns without a manifest. Wait for its background
	// attempt before committing externally or cleaning up the cache.
	waitDeliveryIdle(t, services, deliveryTestImage)
	require.NoError(t, commitTestManifest(dir))
	require.Eventually(t, func() bool {
		status, err := services.DeliverImage(context.Background(), deliveryTestImage)
		return err == nil && status == runtimecontract.ImageDelivered
	}, 5*time.Second, 20*time.Millisecond, "the committed manifest completes the delivery")
}

// TestDeliverCheckpointWithoutCommittedManifestIsNotDelivered covers the same
// window for a checkpoint pulled onto another node (cross-node restore/resume).
func TestDeliverCheckpointWithoutCommittedManifestIsNotDelivered(t *testing.T) {
	stateRoot := t.TempDir()
	agent := &materializingAgent{fakeAgentClient: &fakeAgentClient{}, cacheRoot: stateRoot, withholdManifest: true}
	services := newFirecrackerBackendServices(BackendConfig{
		FastletPodUID: "pod-1",
		AgentSocket:   "/run/fast-sandbox/firecracker/runtime.sock",
		AgentClient:   agent,
	}, firecrackerConfigForTest(t, stateRoot), "")
	restore := &fastletapi.RestoreSpec{
		ManifestRef: "s3://bucket/publish/0123456789abcdef/manifest.json", ArtifactDigest: "checkpoint-digest",
	}
	reference := artifacts.CheckpointReference(restore.ArtifactDigest)
	dir := filepath.Join(stateRoot, imageCacheDir, imageKey(reference))
	require.NoError(t, writeRestoreArtifacts(dir))

	status, err := services.DeliverCheckpoint(context.Background(), restore)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ImageDelivering, status)

	waitDeliveryIdle(t, services, reference)
	require.NoError(t, commitTestManifest(dir))
	require.Eventually(t, func() bool {
		status, err := services.DeliverCheckpoint(context.Background(), restore)
		return err == nil && status == runtimecontract.ImageDelivered
	}, 5*time.Second, 20*time.Millisecond)
}

// TestDeliverImageLocalModeAdmitsRestoreSetWithoutManifest: without an agent
// nothing commits a manifest, so a hand-seeded restore set stays deliverable.
func TestDeliverImageLocalModeAdmitsRestoreSetWithoutManifest(t *testing.T) {
	stateRoot, services := newDeliveryServices(t, nil, 0)
	require.NoError(t, writeRestoreArtifacts(filepath.Join(stateRoot, imageCacheDir, imageKey(deliveryTestImage))))

	status, err := services.DeliverImage(context.Background(), deliveryTestImage)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ImageDelivered, status)
}

func TestDeliverCheckpointMaterializesAndReportsDelivered(t *testing.T) {
	stateRoot := t.TempDir()
	agent := &materializingAgent{fakeAgentClient: &fakeAgentClient{}, cacheRoot: stateRoot}
	services := newFirecrackerBackendServices(BackendConfig{
		FastletPodUID: "pod-1",
		AgentSocket:   "/run/fast-sandbox/firecracker/runtime.sock",
		AgentClient:   agent,
	}, firecrackerConfigForTest(t, stateRoot), "")

	restore := &fastletapi.RestoreSpec{
		ManifestRef: "s3://bucket/publish/0123456789abcdef/manifest.json", ArtifactDigest: "checkpoint-digest",
	}
	reference := artifacts.CheckpointReference(restore.ArtifactDigest)

	status, err := services.DeliverCheckpoint(context.Background(), restore)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ImageDelivering, status, "a cold checkpoint is delivered in the background")
	require.Eventually(t, func() bool {
		return verifyDeliveredImage(stateRoot, reference, true) == nil
	}, 2*time.Second, 10*time.Millisecond)

	status, err = services.DeliverCheckpoint(context.Background(), restore)
	require.NoError(t, err)
	require.Equal(t, runtimecontract.ImageDelivered, status)
	require.Equal(t, 1, agent.deliveredPins(), "a committed checkpoint cache is not pinned again")

	require.Eventually(t, func() bool {
		services.mu.RLock()
		defer services.mu.RUnlock()
		_, tracked := services.imageDeliveries[imageKey(reference)]
		return !tracked
	}, time.Second, 5*time.Millisecond, "completed one-shot checkpoint entries must be evicted from imageDeliveries")
}

func TestDeliverCheckpointRejectsIncompleteAddress(t *testing.T) {
	_, services := newDeliveryServices(t, nil, 0)
	_, err := services.DeliverCheckpoint(context.Background(), &fastletapi.RestoreSpec{ManifestRef: "s3://bucket/m.json"})
	require.ErrorContains(t, err, "checkpoint manifestRef and artifactDigest are required")
}

func TestRestoreReferenceUsesCheckpointDigest(t *testing.T) {
	reference, err := restoreReference(fastletapi.SandboxDesiredSpec{
		Image:   "app:v1",
		Restore: &fastletapi.RestoreSpec{ManifestRef: "s3://bucket/m.json", ArtifactDigest: "digest-cp"},
	})
	require.NoError(t, err)
	require.Equal(t, artifacts.CheckpointReference("digest-cp"), reference)

	reference, err = restoreReference(fastletapi.SandboxDesiredSpec{Image: "app:v1"})
	require.NoError(t, err)
	require.Equal(t, "app:v1", reference)

	_, err = restoreReference(fastletapi.SandboxDesiredSpec{Image: "app:v1", Restore: &fastletapi.RestoreSpec{ManifestRef: "s3://bucket/m.json"}})
	require.ErrorContains(t, err, "restore requires manifestRef and artifactDigest")
}
