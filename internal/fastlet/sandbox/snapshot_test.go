package sandbox

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/fastletsettings"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type snapshotRuntime struct {
	*admissionRuntime
	mu                    sync.Mutex
	createCalls           int
	lastInput             *RuntimeSnapshotInput
	createErr             error
	block                 chan struct{}
	createStarted         chan struct{}
	ctxCanceled           chan struct{}
	blockBeforePublishing bool
	publishInfo           *SnapshotPublishingInfo
	deleted               []string
}

func newSnapshotRuntime() *snapshotRuntime {
	return &snapshotRuntime{admissionRuntime: newAdmissionRuntime()}
}

func (r *snapshotRuntime) CreateSnapshot(ctx context.Context, input *RuntimeSnapshotInput) (*SnapshotResult, error) {
	r.mu.Lock()
	r.createCalls++
	r.lastInput = input
	err := r.createErr
	block := r.block
	createStarted := r.createStarted
	ctxCanceled := r.ctxCanceled
	blockBeforePublishing := r.blockBeforePublishing
	publishInfo := r.publishInfo
	r.mu.Unlock()
	if createStarted != nil {
		select {
		case createStarted <- struct{}{}:
		default:
		}
	}
	if blockBeforePublishing && input.OnPublishing != nil {
		// Surface Publishing, then stall inside the (excluded) upload.
		var info SnapshotPublishingInfo
		if publishInfo != nil {
			info = *publishInfo
		}
		input.OnPublishing(info)
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			if ctxCanceled != nil {
				select {
				case ctxCanceled <- struct{}{}:
				default:
				}
			}
			return nil, ctx.Err()
		}
	}
	if err != nil {
		return nil, err
	}
	result := &SnapshotResult{
		SnapshotID: input.SnapshotID, ManifestRef: "s3://bucket/publish/" + input.SnapshotID[:8] + "/manifest.json",
		ArtifactDigest: "digest-" + input.SnapshotID, SizeBytes: 1234,
		// A mode-aware runtime reports the artifact class it produced.
		Mode: fastletapi.NormalizeSnapshotMode(input.Mode),
	}
	if publishInfo != nil && publishInfo.LocalConsumable {
		result.ManifestRef = publishInfo.ManifestRef
		result.ArtifactDigest = publishInfo.ArtifactDigest
		result.SizeBytes = publishInfo.SizeBytes
		result.Mode = publishInfo.Mode
		result.ResourceLimits = publishInfo.ResourceLimits
	}
	return result, nil
}

func (r *snapshotRuntime) DeleteSnapshot(_ context.Context, snapshotID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.deleted = append(r.deleted, snapshotID)
	return nil
}

func (r *snapshotRuntime) CheckSnapshot(context.Context, *RuntimeSnapshotInput) error {
	return nil
}

// checkingSnapshotRuntime wraps snapshotRuntime to override CheckSnapshot with
// an injectable admission hook and record call counts and inputs.
type checkingSnapshotRuntime struct {
	*snapshotRuntime
	checkMu    sync.Mutex
	checkCalls int
	lastCheck  *RuntimeSnapshotInput
	checkFn    func(context.Context, *RuntimeSnapshotInput) error
}

func newCheckingSnapshotRuntime(checkFn func(context.Context, *RuntimeSnapshotInput) error) *checkingSnapshotRuntime {
	return &checkingSnapshotRuntime{snapshotRuntime: newSnapshotRuntime(), checkFn: checkFn}
}

func (r *checkingSnapshotRuntime) CheckSnapshot(ctx context.Context, input *RuntimeSnapshotInput) error {
	r.checkMu.Lock()
	r.checkCalls++
	r.lastCheck = input
	fn := r.checkFn
	r.checkMu.Unlock()
	if fn != nil {
		return fn(ctx, input)
	}
	return nil
}

// backingAwareSnapshotCheck mirrors Firecracker's OCI-vs-native admission rules
// against the manager's in-memory Sandbox metadata for Fastlet unit tests.
func backingAwareSnapshotCheck(manager *SandboxManager, nativeRootfsQualified bool) func(context.Context, *RuntimeSnapshotInput) error {
	return func(_ context.Context, input *RuntimeSnapshotInput) error {
		manager.mu.RLock()
		meta := manager.sandboxes[input.SandboxID]
		manager.mu.RUnlock()
		if meta == nil {
			return ErrSandboxNotFound
		}
		image := meta.Config.Desired.Image
		if meta.Config.Desired.Restore != nil {
			image = meta.Config.Desired.Restore.ManifestRef
		}
		if strings.HasPrefix(image, "oci://") {
			return nil
		}
		if input.Mode == fastletapi.SnapshotModeRootfsOnly && !nativeRootfsQualified {
			return fmt.Errorf("%w: native RootfsOnly capture is not qualified on this node", ErrSnapshotUnsupported)
		}
		if input.Kind != fastletapi.SnapshotKindCheckpoint && input.TemplateName == "" {
			return fmt.Errorf("%w: templateName is required for a native template snapshot", ErrInvalidConfig)
		}
		return nil
	}
}

type rootfsBootCapableRuntime struct {
	*snapshotRuntime
	supported bool
}

func (r rootfsBootCapableRuntime) testNodeCapabilities(cfg SandboxManagerConfig) runtimecontract.NodeCapabilities {
	return runtimecontract.NodeCapabilities{
		RootfsBootCreate: r.supported && cfg.ResourceAdmission != nil && cfg.ResourceAdmission.Version == fastletsettings.BoundedFirecrackerVersion,
	}
}

func newSnapshotManager(t *testing.T, runtime runtimecontract.SandboxRuntime) *SandboxManager {
	t.Helper()
	manager, err := newTestSandboxManagerWithConfig(runtime, SandboxManagerConfig{Capacity: 2, FastletPodUID: "pod-a"})
	require.NoError(t, err)
	manager.sandboxes["uid-a"] = &SandboxMetadata{Config: fastletapi.RuntimeSandboxConfig{Identity: fastletapi.SandboxIdentity{
		SandboxUID: "uid-a", Namespace: "default", Name: "sandbox-a", FastletPodUID: "pod-a",
		RuntimeInstanceID: "runtime-a", InstanceGeneration: 1, AssignmentAttempt: 1, RouteGeneration: 1,
	}}, Phase: "running", AppliedGeneration: 1}
	return manager
}

func snapshotRequest(snapshotUID string) *fastletapi.CreateSnapshotRequest {
	return &fastletapi.CreateSnapshotRequest{
		RequestID: "request-" + snapshotUID,
		Identity: fastletapi.SnapshotIdentity{
			SnapshotUID: snapshotUID, Namespace: "default", Name: "snap-" + snapshotUID,
			Sandbox: fastletapi.SandboxIdentity{
				SandboxUID: "uid-a", Namespace: "default", Name: "sandbox-a", FastletPodUID: "pod-a",
				RuntimeInstanceID: "runtime-a", InstanceGeneration: 1, AssignmentAttempt: 1, RouteGeneration: 1,
			},
		},
		Snapshot: fastletapi.SnapshotSpec{TemplateName: "app-v2"},
	}
}

func TestCreateSnapshotRejectsRuntimeWithoutSnapshotter(t *testing.T) {
	manager := newSnapshotManager(t, newAdmissionRuntime())
	_, err := manager.CreateSnapshot(context.Background(), snapshotRequest("snap-a"))
	require.Error(t, err)
	var failure *fastletapi.FastletError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, fastletapi.ErrorSnapshotUnsupported, failure.Code)
}

func TestCreateSnapshotAdmitsRunsAndObserves(t *testing.T) {
	runtime := newSnapshotRuntime()
	manager := newSnapshotManager(t, runtime)
	response, err := manager.CreateSnapshot(context.Background(), snapshotRequest("snap-a"))
	require.NoError(t, err)
	require.Equal(t, fastletapi.CreateDispositionCreated, response.Disposition)
	require.NotEmpty(t, response.Snapshot.SnapshotID)

	require.Eventually(t, func() bool {
		inspected, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("snap-a")})
		return err == nil && inspected.Snapshot.Phase == fastletapi.SnapshotPhaseSucceeded
	}, 2*time.Second, 10*time.Millisecond)
	inspected, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("snap-a")})
	require.NoError(t, err)
	require.Equal(t, fastletapi.SnapshotPhaseSucceeded, inspected.Snapshot.Phase)
	require.Equal(t, "digest-"+response.Snapshot.SnapshotID, inspected.Snapshot.ArtifactDigest)
	require.NotEmpty(t, inspected.Snapshot.ManifestRef)
	require.False(t, inspected.Snapshot.StartedAt.IsZero())
	require.False(t, inspected.Snapshot.CompletedAt.IsZero())
}

func TestCreateSnapshotAllowsNextSandboxSnapshotWhilePublishing(t *testing.T) {
	runtime := newSnapshotRuntime()
	runtime.block = make(chan struct{})
	runtime.blockBeforePublishing = true
	runtime.publishInfo = &SnapshotPublishingInfo{
		ManifestRef:    "oci://r.example/ns/snap@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		ArtifactDigest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		SizeBytes:      1234, Mode: fastletapi.SnapshotModeFull, LocalConsumable: true,
	}
	manager := newSnapshotManager(t, runtime)
	first, err := manager.CreateSnapshot(context.Background(), snapshotRequest("snap-a"))
	require.NoError(t, err)
	require.Equal(t, fastletapi.SnapshotPhasePublishing, first.Snapshot.Phase)
	require.True(t, first.Snapshot.LocalConsumable)

	// Same Sandbox, DIFFERENT template name: admitted while the upload runs.
	second := snapshotRequest("snap-b")
	second.Snapshot.TemplateName = "app-v3"
	response, err := manager.CreateSnapshot(context.Background(), second)
	require.NoError(t, err)
	require.Equal(t, fastletapi.CreateDispositionCreated, response.Disposition)
	require.Equal(t, fastletapi.SnapshotPhasePublishing, response.Snapshot.Phase)

	close(runtime.block)
	for _, id := range []string{"snap-a", "snap-b"} {
		require.Eventually(t, func() bool {
			inspected, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor(id)})
			return err == nil && inspected.Snapshot.Phase == fastletapi.SnapshotPhaseSucceeded
		}, 2*time.Second, 10*time.Millisecond)
	}
}

func TestCreateSnapshotRejectsSameTemplateNameWhilePublishing(t *testing.T) {
	runtime := newSnapshotRuntime()
	runtime.block = make(chan struct{})
	runtime.blockBeforePublishing = true
	runtime.publishInfo = &SnapshotPublishingInfo{
		ManifestRef:    "oci://r.example/ns/snap@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		ArtifactDigest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		SizeBytes:      1234, Mode: fastletapi.SnapshotModeFull, LocalConsumable: true,
	}
	defer close(runtime.block)
	manager := newSnapshotManager(t, runtime)
	first, err := manager.CreateSnapshot(context.Background(), snapshotRequest("snap-a"))
	require.NoError(t, err)
	require.Equal(t, fastletapi.SnapshotPhasePublishing, first.Snapshot.Phase)

	// Same template name on the SAME Sandbox (whose sandbox fence already
	// released at Publishing): the index key stays exclusive until the
	// holder terminates.
	other := snapshotRequest("snap-b")
	other.Snapshot.TemplateName = "app-v2"
	_, err = manager.CreateSnapshot(context.Background(), other)
	var failure *fastletapi.FastletError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, fastletapi.ErrorSnapshotInProgress, failure.Code)
}

func TestSnapshotInsufficientStorageFailsWithDistinctReason(t *testing.T) {
	runtime := newSnapshotRuntime()
	runtime.createErr = ErrInsufficientStorage
	manager := newSnapshotManager(t, runtime)
	_, err := manager.CreateSnapshot(context.Background(), snapshotRequest("snap-a"))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		inspected, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("snap-a")})
		return err == nil && inspected.Snapshot.Phase == fastletapi.SnapshotPhaseFailed
	}, 2*time.Second, 10*time.Millisecond)
	inspected, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("snap-a")})
	require.NoError(t, err)
	require.Equal(t, "InsufficientStorage", inspected.Snapshot.Reason)
	require.Contains(t, inspected.Snapshot.Message, "insufficient local storage")
}

func TestCreateSnapshotRedeliveryIsDeduplicated(t *testing.T) {
	runtime := newSnapshotRuntime()
	runtime.block = make(chan struct{})
	runtime.createStarted = make(chan struct{}, 1)
	manager := newSnapshotManager(t, runtime)

	shortCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	first, err := manager.CreateSnapshot(shortCtx, snapshotRequest("snap-a"))
	require.NoError(t, err)
	require.Equal(t, fastletapi.CreateDispositionCreated, first.Disposition)
	<-runtime.createStarted

	replayDone := make(chan *fastletapi.CreateSnapshotResponse, 1)
	go func() {
		second, replayErr := manager.CreateSnapshot(context.Background(), snapshotRequest("snap-a"))
		require.NoError(t, replayErr)
		replayDone <- second
	}()

	close(runtime.block)
	second := <-replayDone
	require.Equal(t, fastletapi.CreateDispositionExisting, second.Disposition)
	require.Equal(t, first.Snapshot.SnapshotID, second.Snapshot.SnapshotID)
	require.Equal(t, fastletapi.SnapshotPhaseSucceeded, second.Snapshot.Phase)

	runtime.mu.Lock()
	require.Equal(t, 1, runtime.createCalls)
	runtime.mu.Unlock()
}

func TestCreateSnapshotRejectsConcurrentSnapshotForSameSandbox(t *testing.T) {
	runtime := newSnapshotRuntime()
	runtime.block = make(chan struct{})
	runtime.createStarted = make(chan struct{}, 1)
	manager := newSnapshotManager(t, runtime)

	firstDone := make(chan error, 1)
	go func() {
		_, err := manager.CreateSnapshot(context.Background(), snapshotRequest("snap-a"))
		firstDone <- err
	}()
	<-runtime.createStarted

	_, err := manager.CreateSnapshot(context.Background(), snapshotRequest("snap-b"))
	require.Error(t, err)
	var failure *fastletapi.FastletError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, fastletapi.ErrorSnapshotInProgress, failure.Code)

	close(runtime.block)
	require.NoError(t, <-firstDone)
}

func TestCreateSnapshotRejectsMissingOrNotRunningSandbox(t *testing.T) {
	runtime := newSnapshotRuntime()
	manager := newSnapshotManager(t, runtime)

	missing := snapshotRequest("snap-a")
	missing.Identity.Sandbox.SandboxUID = "uid-missing"
	_, err := manager.CreateSnapshot(context.Background(), missing)
	var failure *fastletapi.FastletError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, fastletapi.ErrorNotFound, failure.Code)

	manager.mu.Lock()
	manager.sandboxes["uid-a"].Phase = "creating"
	manager.mu.Unlock()
	_, err = manager.CreateSnapshot(context.Background(), snapshotRequest("snap-b"))
	require.ErrorAs(t, err, &failure)
	require.Equal(t, fastletapi.ErrorRuntimeUnavailable, failure.Code)
}

func TestCreateSnapshotRejectsStaleAssignmentFence(t *testing.T) {
	runtime := newSnapshotRuntime()
	manager := newSnapshotManager(t, runtime)
	stale := snapshotRequest("snap-a")
	stale.Identity.Sandbox.FastletPodUID = "pod-replaced"
	_, err := manager.CreateSnapshot(context.Background(), stale)
	var failure *fastletapi.FastletError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, fastletapi.ErrorStaleAssignment, failure.Code)
}

func TestSnapshotWorkerFailsWithoutPublishingOnDriverError(t *testing.T) {
	runtime := newSnapshotRuntime()
	runtime.createErr = errors.New("dump failed")
	manager := newSnapshotManager(t, runtime)
	_, err := manager.CreateSnapshot(context.Background(), snapshotRequest("snap-a"))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		inspected, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("snap-a")})
		return err == nil && inspected.Snapshot.Phase == fastletapi.SnapshotPhaseFailed
	}, 2*time.Second, 10*time.Millisecond)
	inspected, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("snap-a")})
	require.NoError(t, err)
	require.Contains(t, inspected.Snapshot.Message, "dump failed")
	require.Empty(t, inspected.Snapshot.ManifestRef)
}

func TestInspectSnapshotUnknownTaskIsNotFound(t *testing.T) {
	manager := newSnapshotManager(t, newSnapshotRuntime())
	_, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotRequest("snap-ghost").Identity})
	var failure *fastletapi.FastletError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, fastletapi.ErrorNotFound, failure.Code)
}

func TestDeleteSnapshotWaitsForTerminalThenCleansArtifacts(t *testing.T) {
	runtime := newSnapshotRuntime()
	runtime.block = make(chan struct{})
	runtime.createStarted = make(chan struct{}, 1)
	manager := newSnapshotManager(t, runtime)

	created := make(chan *fastletapi.CreateSnapshotResponse, 1)
	go func() {
		response, err := manager.CreateSnapshot(context.Background(), snapshotRequest("snap-a"))
		require.NoError(t, err)
		created <- response
	}()
	<-runtime.createStarted

	_, err := manager.DeleteSnapshot(context.Background(), &fastletapi.DeleteSnapshotRequest{Identity: snapshotIdentityFor("snap-a")})
	var failure *fastletapi.FastletError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, fastletapi.ErrorInProgress, failure.Code)

	close(runtime.block)
	response := <-created
	require.Equal(t, fastletapi.SnapshotPhaseSucceeded, response.Snapshot.Phase)

	_, err = manager.DeleteSnapshot(context.Background(), &fastletapi.DeleteSnapshotRequest{Identity: snapshotIdentityFor("snap-a")})
	require.NoError(t, err)
	runtime.mu.Lock()
	require.Equal(t, []string{response.Snapshot.SnapshotID}, runtime.deleted)
	runtime.mu.Unlock()

	_, err = manager.DeleteSnapshot(context.Background(), &fastletapi.DeleteSnapshotRequest{Identity: snapshotIdentityFor("snap-a")})
	require.NoError(t, err, "cleanup is idempotent for unknown tasks")
}

func snapshotIdentityFor(snapshotUID string) fastletapi.SnapshotIdentity {
	return snapshotRequest(snapshotUID).Identity
}

func checkpointRequest(checkpointUID string) *fastletapi.CreateSnapshotRequest {
	request := snapshotRequest(checkpointUID)
	request.Snapshot = fastletapi.SnapshotSpec{Kind: fastletapi.SnapshotKindCheckpoint}
	return request
}

func TestCreateCheckpointAdmitsWithoutTemplateName(t *testing.T) {
	runtime := newSnapshotRuntime()
	manager := newSnapshotManager(t, runtime)
	response, err := manager.CreateSnapshot(context.Background(), checkpointRequest("ckpt-a"))
	require.NoError(t, err)
	require.Equal(t, fastletapi.CreateDispositionCreated, response.Disposition)

	require.Eventually(t, func() bool {
		inspected, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("ckpt-a")})
		return err == nil && inspected.Snapshot.Phase == fastletapi.SnapshotPhaseSucceeded
	}, 2*time.Second, 10*time.Millisecond)
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	require.Equal(t, fastletapi.SnapshotKindCheckpoint, runtime.lastInput.Kind)
	require.Empty(t, runtime.lastInput.TemplateName)
}

func TestCreateCheckpointRejectsTemplateName(t *testing.T) {
	manager := newSnapshotManager(t, newSnapshotRuntime())
	request := checkpointRequest("ckpt-a")
	request.Snapshot.TemplateName = "app-v2"
	_, err := manager.CreateSnapshot(context.Background(), request)
	var failure *fastletapi.FastletError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, fastletapi.ErrorConflict, failure.Code)
	require.Contains(t, failure.Message, "templateName must be empty")
}

func TestCreateTemplateSnapshotStillRequiresTemplateName(t *testing.T) {
	runtime := newCheckingSnapshotRuntime(nil)
	manager := newSnapshotManager(t, runtime)
	runtime.checkFn = backingAwareSnapshotCheck(manager, false)
	request := snapshotRequest("snap-a")
	request.Snapshot.TemplateName = ""
	resp, err := manager.CreateSnapshot(context.Background(), request)
	var failure *fastletapi.FastletError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, resp.Disposition)
	require.Equal(t, fastletapi.ErrorConflict, failure.Code)
	require.False(t, failure.Retryable)
	require.Contains(t, failure.Message, "templateName is required")
	require.Empty(t, manager.snapshots)
	require.Zero(t, runtime.createCalls)
}

func TestCreateOCITemplateSnapshotUsesIndependentUUIDsWithoutNameFence(t *testing.T) {
	runtime := newCheckingSnapshotRuntime(nil)
	runtime.block = make(chan struct{})
	runtime.blockBeforePublishing = true
	runtime.publishInfo = &SnapshotPublishingInfo{
		ManifestRef:    "oci://r.example/ns/snap@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		ArtifactDigest: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		SizeBytes:      512, Mode: fastletapi.SnapshotModeFull, LocalConsumable: true,
	}
	defer close(runtime.block)
	manager := newSnapshotManager(t, runtime)
	runtime.checkFn = backingAwareSnapshotCheck(manager, false)
	manager.sandboxes["uid-a"].Config.Desired.Image = "oci://r.example/ns/template:base"
	var ids []string
	for _, taskID := range []string{"first", "second"} {
		request := snapshotRequest(taskID)
		request.Snapshot.TemplateName = ""
		response, err := manager.CreateSnapshot(t.Context(), request)
		require.NoError(t, err)
		require.Equal(t, fastletapi.SnapshotPhasePublishing, response.Snapshot.Phase)
		_, err = uuid.Parse(response.Snapshot.SnapshotID)
		require.NoError(t, err)
		ids = append(ids, response.Snapshot.SnapshotID)
	}
	require.NotEqual(t, ids[0], ids[1])
	manager.mu.RLock()
	defer manager.mu.RUnlock()
	require.Equal(t, sandboxStateRunning, manager.sandboxes["uid-a"].Phase)
}

func TestSnapshotTaskStatusEchoesMode(t *testing.T) {
	// In flight, the status reports the admitted mode...
	task := &snapshotTask{mode: fastletapi.SnapshotModeRootfsOnly, phase: fastletapi.SnapshotPhaseCreating}
	require.Equal(t, fastletapi.SnapshotModeRootfsOnly, task.status().Mode)
	// ...and once terminal, the produced artifact's class from the result.
	task.result = &SnapshotResult{Mode: fastletapi.SnapshotModeRootfsOnly}
	require.Equal(t, fastletapi.SnapshotModeRootfsOnly, task.status().Mode)
	// A result without a mode report falls back to the admitted mode.
	task.result = &SnapshotResult{}
	require.Equal(t, fastletapi.SnapshotModeRootfsOnly, task.status().Mode)
	// A legacy Full task normalizes an absent mode.
	legacy := &snapshotTask{phase: fastletapi.SnapshotPhasePending}
	require.Equal(t, fastletapi.SnapshotModeFull, legacy.status().Mode)
}

// modeBlindRuntime strips the produced-mode report, emulating a runtime
// that predates the mode contract.
type modeBlindRuntime struct{ *snapshotRuntime }

func (r *modeBlindRuntime) CreateSnapshot(ctx context.Context, input *RuntimeSnapshotInput) (*SnapshotResult, error) {
	result, err := r.snapshotRuntime.CreateSnapshot(ctx, input)
	if result != nil {
		result.Mode = ""
	}
	return result, err
}

func TestSnapshotWorkerFailsClosedOnProducedModeDrift(t *testing.T) {
	runtime := &modeBlindRuntime{snapshotRuntime: newSnapshotRuntime()}
	manager := newSnapshotManager(t, runtime)
	manager.sandboxes["uid-a"].Config.Desired.Image = "oci://r.example/ns/template:base"
	request := snapshotRequest("snap-drift")
	request.Snapshot.Mode = fastletapi.SnapshotModeRootfsOnly
	request.Snapshot.TemplateName = ""
	_, err := manager.CreateSnapshot(t.Context(), request)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		inspected, inspectErr := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("snap-drift")})
		return inspectErr == nil && inspected.Snapshot.Phase == fastletapi.SnapshotPhaseFailed
	}, 2*time.Second, 10*time.Millisecond)
	inspected, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("snap-drift")})
	require.NoError(t, err)
	require.Equal(t, "SnapshotModeDrift", inspected.Snapshot.Reason)
	require.Contains(t, inspected.Snapshot.Message, "admitted mode")
	// The artifact was already published when the drift was detected: the
	// reference stays on the task so deleting the object can clean up the
	// remote set instead of orphaning it.
	require.NotEmpty(t, inspected.Snapshot.ManifestRef, "the drifted artifact reference must be retained for cleanup")
	require.NotEmpty(t, inspected.Snapshot.ArtifactDigest)
	// The task itself never reports success.
	require.Equal(t, fastletapi.SnapshotPhaseFailed, inspected.Snapshot.Phase)
}

// capableSnapshotRuntime advertises the rootfs-only capture branch.
type capableSnapshotRuntime struct{ *snapshotRuntime }

func (capableSnapshotRuntime) testNodeCapabilities(SandboxManagerConfig) runtimecontract.NodeCapabilities {
	return runtimecontract.NodeCapabilities{RootfsOnlySnapshots: true}
}

// publishingLocalConsumeRuntime advertises pre-publish local consumption.
type publishingLocalConsumeRuntime struct {
	*capableSnapshotRuntime
	supported bool
}

func (r publishingLocalConsumeRuntime) testNodeCapabilities(SandboxManagerConfig) runtimecontract.NodeCapabilities {
	return runtimecontract.NodeCapabilities{
		RootfsOnlySnapshots:    true,
		PublishingLocalConsume: r.supported,
	}
}

func TestSnapshotCapabilitiesFollowRuntimeSupport(t *testing.T) {
	// A runtime without the Snapshotter extension reports nothing.
	require.Empty(t, newSnapshotManager(t, newAdmissionRuntime()).SnapshotCapabilities())
	// A mode-aware snapshotter that did not implement the capability probe
	// reports nothing (fail closed for version skew).
	require.Empty(t, newSnapshotManager(t, newSnapshotRuntime()).SnapshotCapabilities())
	// A runtime with the rootfs-only branch advertises exactly that.
	require.Equal(t, []string{fastletapi.CapabilityRootfsOnlySnapshots},
		newSnapshotManager(t, &capableSnapshotRuntime{snapshotRuntime: newSnapshotRuntime()}).SnapshotCapabilities())
	// Advertising publishingLocalConsume appends the capability to both
	// SnapshotCapabilities and Capabilities (heartbeat projection).
	disabled := publishingLocalConsumeRuntime{
		capableSnapshotRuntime: &capableSnapshotRuntime{snapshotRuntime: newSnapshotRuntime()},
		supported:              false,
	}
	require.Equal(t, []string{fastletapi.CapabilityRootfsOnlySnapshots}, newSnapshotManager(t, disabled).SnapshotCapabilities())
	enabled := publishingLocalConsumeRuntime{
		capableSnapshotRuntime: &capableSnapshotRuntime{snapshotRuntime: newSnapshotRuntime()},
		supported:              true,
	}
	mgr := newSnapshotManager(t, enabled)
	require.Equal(t, []string{fastletapi.CapabilityRootfsOnlySnapshots, fastletapi.CapabilityPublishingLocalConsume}, mgr.SnapshotCapabilities())
	require.Contains(t, mgr.Capabilities(), fastletapi.CapabilityPublishingLocalConsume)
}

func TestCreateSnapshotReturnsImmediatelyAtPublishingLocalConsumable(t *testing.T) {
	runtime := newSnapshotRuntime()
	runtime.block = make(chan struct{})
	runtime.blockBeforePublishing = true
	limits := &fastletapi.SandboxResourceVector{CPU: "2", Memory: "1Gi"}
	runtime.publishInfo = &SnapshotPublishingInfo{
		ManifestRef:     "oci://r.example/ns/snap@sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		ArtifactDigest:  "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		SizeBytes:       4096,
		Mode:            fastletapi.SnapshotModeRootfsOnly,
		ResourceLimits:  limits,
		LocalConsumable: true,
	}
	manager := newSnapshotManager(t, runtime)
	manager.sandboxes["uid-a"].Config.Desired.Image = "oci://r.example/ns/template:base"
	req := snapshotRequest("snap-local-ready")
	req.Snapshot.Mode = fastletapi.SnapshotModeRootfsOnly
	req.Snapshot.TemplateName = ""

	resp, err := manager.CreateSnapshot(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, fastletapi.CreateDispositionCreated, resp.Disposition)
	require.Equal(t, fastletapi.SnapshotPhasePublishing, resp.Snapshot.Phase)
	require.True(t, resp.Snapshot.LocalConsumable)
	require.Equal(t, runtime.publishInfo.ManifestRef, resp.Snapshot.ManifestRef)
	require.Equal(t, runtime.publishInfo.ArtifactDigest, resp.Snapshot.ArtifactDigest)
	require.Equal(t, int64(4096), resp.Snapshot.SizeBytes)
	require.Equal(t, fastletapi.SnapshotModeRootfsOnly, resp.Snapshot.Mode)
	require.Equal(t, limits, resp.Snapshot.ResourceLimits)

	// Unblock upload and verify terminal Succeeded preserves identical identity.
	close(runtime.block)
	require.Eventually(t, func() bool {
		inspected, inspectErr := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("snap-local-ready")})
		return inspectErr == nil && inspected.Snapshot.Phase == fastletapi.SnapshotPhaseSucceeded
	}, 2*time.Second, 10*time.Millisecond)
	inspected, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("snap-local-ready")})
	require.NoError(t, err)
	require.Equal(t, runtime.publishInfo.ManifestRef, inspected.Snapshot.ManifestRef)
	require.Equal(t, runtime.publishInfo.ArtifactDigest, inspected.Snapshot.ArtifactDigest)
}

func TestCreateSnapshotWaitsForSucceededWhenNotLocalConsumable(t *testing.T) {
	runtime := newSnapshotRuntime()
	runtime.block = make(chan struct{})
	runtime.blockBeforePublishing = true
	manager := newSnapshotManager(t, runtime)

	done := make(chan *fastletapi.CreateSnapshotResponse, 1)
	go func() {
		resp, err := manager.CreateSnapshot(t.Context(), snapshotRequest("snap-non-local"))
		require.NoError(t, err)
		done <- resp
	}()

	require.Eventually(t, func() bool {
		inspected, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("snap-non-local")})
		return err == nil && inspected.Snapshot.Phase == fastletapi.SnapshotPhasePublishing && !inspected.Snapshot.LocalConsumable
	}, 2*time.Second, 10*time.Millisecond)

	select {
	case resp := <-done:
		t.Fatalf("CreateSnapshot returned prematurely while LocalConsumable=false: %+v", resp.Snapshot)
	case <-time.After(50 * time.Millisecond):
	}

	close(runtime.block)
	resp := <-done
	require.Equal(t, fastletapi.SnapshotPhaseSucceeded, resp.Snapshot.Phase)
	require.False(t, resp.Snapshot.LocalConsumable)
	require.NotEmpty(t, resp.Snapshot.ManifestRef)
}

func TestCreateSnapshotLocalFailureReturnsSynchronously(t *testing.T) {
	runtime := newSnapshotRuntime()
	runtime.createErr = ErrInsufficientStorage
	manager := newSnapshotManager(t, runtime)

	resp, err := manager.CreateSnapshot(t.Context(), snapshotRequest("snap-fail-sync"))
	require.NoError(t, err)
	require.Equal(t, fastletapi.CreateDispositionCreated, resp.Disposition)
	require.Equal(t, fastletapi.SnapshotPhaseFailed, resp.Snapshot.Phase)
	require.Equal(t, "InsufficientStorage", resp.Snapshot.Reason)
	require.False(t, resp.Snapshot.LocalConsumable)
}

func TestCreateSnapshotCallerCancelDoesNotCancelWorkerAndReplayWaits(t *testing.T) {
	runtime := newSnapshotRuntime()
	runtime.block = make(chan struct{})
	runtime.createStarted = make(chan struct{}, 1)
	runtime.ctxCanceled = make(chan struct{}, 1)
	manager := newSnapshotManager(t, runtime)

	callerCtx, callerCancel := context.WithCancel(t.Context())
	firstDone := make(chan *fastletapi.CreateSnapshotResponse, 1)
	go func() {
		resp, err := manager.CreateSnapshot(callerCtx, snapshotRequest("snap-cancel-caller"))
		require.NoError(t, err)
		firstDone <- resp
	}()
	<-runtime.createStarted
	callerCancel()

	first := <-firstDone
	require.Equal(t, fastletapi.CreateDispositionCreated, first.Disposition)
	require.Equal(t, fastletapi.SnapshotPhaseCreating, first.Snapshot.Phase)
	select {
	case <-runtime.ctxCanceled:
		t.Fatal("caller context cancellation must never cancel the detached snapshot worker")
	case <-time.After(40 * time.Millisecond):
	}

	replayDone := make(chan *fastletapi.CreateSnapshotResponse, 1)
	go func() {
		resp, err := manager.CreateSnapshot(t.Context(), snapshotRequest("snap-cancel-caller"))
		require.NoError(t, err)
		replayDone <- resp
	}()
	select {
	case resp := <-replayDone:
		t.Fatalf("EXISTING replay returned before task became consumable: %+v", resp.Snapshot)
	case <-time.After(40 * time.Millisecond):
	}

	close(runtime.block)
	replay := <-replayDone
	require.Equal(t, fastletapi.CreateDispositionExisting, replay.Disposition)
	require.Equal(t, first.Snapshot.SnapshotID, replay.Snapshot.SnapshotID)
	require.Equal(t, fastletapi.SnapshotPhaseSucceeded, replay.Snapshot.Phase)
	runtime.mu.Lock()
	require.Equal(t, 1, runtime.createCalls)
	runtime.mu.Unlock()
}

func TestDeleteSnapshotCancelPublishingOnlyCancelsPublishingCheckpoint(t *testing.T) {
	t.Run("rejects-creating-checkpoint", func(t *testing.T) {
		runtime := newSnapshotRuntime()
		runtime.block = make(chan struct{})
		runtime.createStarted = make(chan struct{}, 1)
		runtime.ctxCanceled = make(chan struct{}, 1)
		manager := newSnapshotManager(t, runtime)

		done := make(chan error, 1)
		go func() {
			_, err := manager.CreateSnapshot(t.Context(), checkpointRequest("ckpt-creating"))
			done <- err
		}()
		<-runtime.createStarted

		_, err := manager.DeleteSnapshot(t.Context(), &fastletapi.DeleteSnapshotRequest{
			Identity:         snapshotIdentityFor("ckpt-creating"),
			CancelPublishing: true,
		})
		var failure *fastletapi.FastletError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, fastletapi.ErrorInProgress, failure.Code)
		select {
		case <-runtime.ctxCanceled:
			t.Fatal("Creating checkpoint must not be canceled by CancelPublishing")
		case <-time.After(30 * time.Millisecond):
		}
		close(runtime.block)
		require.NoError(t, <-done)
	})

	t.Run("cancels-publishing-template", func(t *testing.T) {
		runtime := newSnapshotRuntime()
		runtime.block = make(chan struct{})
		runtime.blockBeforePublishing = true
		runtime.ctxCanceled = make(chan struct{}, 1)
		runtime.publishInfo = &SnapshotPublishingInfo{
			ManifestRef:    "oci://r.example/ns/snap@sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
			ArtifactDigest: "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
			SizeBytes:      1234, Mode: fastletapi.SnapshotModeFull, LocalConsumable: true,
		}
		manager := newSnapshotManager(t, runtime)

		resp, err := manager.CreateSnapshot(t.Context(), snapshotRequest("tpl-publishing"))
		require.NoError(t, err)
		require.Equal(t, fastletapi.SnapshotPhasePublishing, resp.Snapshot.Phase)

		// Without CancelPublishing, deletion still waits for terminal.
		_, err = manager.DeleteSnapshot(t.Context(), &fastletapi.DeleteSnapshotRequest{
			Identity:         snapshotIdentityFor("tpl-publishing"),
			CancelPublishing: false,
		})
		var failure *fastletapi.FastletError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, fastletapi.ErrorInProgress, failure.Code)

		// With CancelPublishing=true, the background template upload is canceled.
		_, err = manager.DeleteSnapshot(t.Context(), &fastletapi.DeleteSnapshotRequest{
			Identity:         snapshotIdentityFor("tpl-publishing"),
			CancelPublishing: true,
		})
		require.NoError(t, err)
		select {
		case <-runtime.ctxCanceled:
		case <-time.After(2 * time.Second):
			t.Fatal("Publishing template upload context was not canceled")
		}
		require.Eventually(t, func() bool {
			inspected, inspectErr := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("tpl-publishing")})
			return inspectErr == nil && inspected.Snapshot.Phase == fastletapi.SnapshotPhaseFailed && !inspected.Snapshot.LocalConsumable
		}, 2*time.Second, 10*time.Millisecond)
	})

	t.Run("cancels-publishing-checkpoint", func(t *testing.T) {
		runtime := newSnapshotRuntime()
		runtime.block = make(chan struct{})
		runtime.blockBeforePublishing = true
		runtime.ctxCanceled = make(chan struct{}, 1)
		runtime.publishInfo = &SnapshotPublishingInfo{
			ManifestRef:    "oci://r.example/ns/ckpt@sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
			ArtifactDigest: "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
			SizeBytes:      1234, Mode: fastletapi.SnapshotModeFull, LocalConsumable: true,
		}
		manager := newSnapshotManager(t, runtime)

		resp, err := manager.CreateSnapshot(t.Context(), checkpointRequest("ckpt-publishing"))
		require.NoError(t, err)
		require.Equal(t, fastletapi.SnapshotPhasePublishing, resp.Snapshot.Phase)
		require.True(t, resp.Snapshot.LocalConsumable)

		// Without CancelPublishing, deletion still waits for terminal.
		_, err = manager.DeleteSnapshot(t.Context(), &fastletapi.DeleteSnapshotRequest{
			Identity:         snapshotIdentityFor("ckpt-publishing"),
			CancelPublishing: false,
		})
		var failure *fastletapi.FastletError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, fastletapi.ErrorInProgress, failure.Code)

		// With CancelPublishing=true, the background upload context is canceled.
		_, err = manager.DeleteSnapshot(t.Context(), &fastletapi.DeleteSnapshotRequest{
			Identity:         snapshotIdentityFor("ckpt-publishing"),
			CancelPublishing: true,
		})
		require.NoError(t, err)

		select {
		case <-runtime.ctxCanceled:
		case <-time.After(2 * time.Second):
			t.Fatal("Publishing checkpoint upload context was not canceled")
		}
		require.Eventually(t, func() bool {
			inspected, inspectErr := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("ckpt-publishing")})
			return inspectErr == nil && inspected.Snapshot.Phase == fastletapi.SnapshotPhaseFailed && !inspected.Snapshot.LocalConsumable
		}, 2*time.Second, 10*time.Millisecond)
	})
}

type drainNotifierPinRuntime struct {
	*snapshotRuntime
	mu           sync.Mutex
	drainHistory []bool
}

func (r *drainNotifierPinRuntime) HasRetainedPublishingPin(string) bool { return false }

func (r *drainNotifierPinRuntime) SetPublishingDraining(draining bool) {
	r.mu.Lock()
	r.drainHistory = append(r.drainHistory, draining)
	r.mu.Unlock()
}

func TestSetDrainingNotifiesSnapshotPublishDrainController(t *testing.T) {
	rt := &drainNotifierPinRuntime{snapshotRuntime: newSnapshotRuntime()}
	manager := newSnapshotManager(t, rt)

	_, err := manager.SetDraining(&fastletapi.SetDrainingRequest{
		Draining: true, DrainID: "drain-notify-1", FastletPodUID: "pod-a",
	})
	require.NoError(t, err)
	_, err = manager.SetDraining(&fastletapi.SetDrainingRequest{
		Draining: false, DrainID: "drain-notify-1", FastletPodUID: "pod-a",
	})
	require.NoError(t, err)

	rt.mu.Lock()
	require.Equal(t, []bool{true, false}, rt.drainHistory)
	rt.mu.Unlock()
}

func TestEarlyReleasedCheckpointDetachesFromWorkerTimeoutAndReportsDrainTasks(t *testing.T) {
	origTimeout := snapshotWorkerTimeout
	snapshotWorkerTimeout = 80 * time.Millisecond
	t.Cleanup(func() { snapshotWorkerTimeout = origTimeout })

	t.Run("checkpoint-outlives-capture-timeout-and-blocks-drain-until-ack", func(t *testing.T) {
		runtime := newSnapshotRuntime()
		runtime.block = make(chan struct{})
		runtime.blockBeforePublishing = true
		runtime.publishInfo = &SnapshotPublishingInfo{
			ManifestRef:    "oci://r.example/ns/ckpt@sha256:1111111111111111111111111111111111111111111111111111111111111111",
			ArtifactDigest: "1111111111111111111111111111111111111111111111111111111111111111",
			SizeBytes:      2048, Mode: fastletapi.SnapshotModeFull, LocalConsumable: true,
		}
		manager := newSnapshotManager(t, runtime)

		resp, err := manager.CreateSnapshot(t.Context(), checkpointRequest("ckpt-long-upload"))
		require.NoError(t, err)
		require.Equal(t, fastletapi.SnapshotPhasePublishing, resp.Snapshot.Phase)
		require.True(t, resp.Snapshot.LocalConsumable)

		// Drain reports ActivePublishingTasks == 1 while upload is in flight.
		drainResp, err := manager.SetDraining(&fastletapi.SetDrainingRequest{
			Draining: true, DrainID: "drain-1", FastletPodUID: "pod-a",
		})
		require.NoError(t, err)
		require.Equal(t, 1, drainResp.ActivePublishingTasks)

		// Wait past snapshotWorkerTimeout (80ms) — checkpoint upload must NOT abort.
		time.Sleep(150 * time.Millisecond)
		inspected, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("ckpt-long-upload")})
		require.NoError(t, err)
		require.Equal(t, fastletapi.SnapshotPhasePublishing, inspected.Snapshot.Phase)

		close(runtime.block)
		require.Eventually(t, func() bool {
			obs, obsErr := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("ckpt-long-upload")})
			return obsErr == nil && obs.Snapshot.Phase == fastletapi.SnapshotPhaseSucceeded
		}, 2*time.Second, 10*time.Millisecond)

		// Still reports ActivePublishingTasks == 1 until control-plane ack calls DeleteSnapshot.
		drainResp, err = manager.SetDraining(&fastletapi.SetDrainingRequest{
			Draining: true, DrainID: "drain-1", FastletPodUID: "pod-a",
		})
		require.NoError(t, err)
		require.Equal(t, 1, drainResp.ActivePublishingTasks)

		_, err = manager.DeleteSnapshot(t.Context(), &fastletapi.DeleteSnapshotRequest{Identity: snapshotIdentityFor("ckpt-long-upload")})
		require.NoError(t, err)

		drainResp, err = manager.SetDraining(&fastletapi.SetDrainingRequest{
			Draining: true, DrainID: "drain-1", FastletPodUID: "pod-a",
		})
		require.NoError(t, err)
		require.Zero(t, drainResp.ActivePublishingTasks)
	})
}

type stubPublishRecovererRuntime struct {
	*snapshotRuntime
	recovered    []RecoveredPublishingTask
	resumeCh     chan string
	resumeBlock  chan struct{}
	resumeResult *SnapshotResult
	resumeErr    error
}

func (r *stubPublishRecovererRuntime) RecoverPublishingTasks(_ context.Context) ([]RecoveredPublishingTask, error) {
	return r.recovered, nil
}

func (r *stubPublishRecovererRuntime) ResumePublishingTask(ctx context.Context, snapshotID string) (*SnapshotResult, error) {
	if r.resumeCh != nil {
		r.resumeCh <- snapshotID
	}
	if r.resumeBlock != nil {
		select {
		case <-r.resumeBlock:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if r.resumeErr != nil {
		return nil, r.resumeErr
	}
	return r.resumeResult, nil
}

func TestRecoverReconstructsPublishingTasksAndResumesUpload(t *testing.T) {
	base := newSnapshotRuntime()
	rec := &stubPublishRecovererRuntime{
		snapshotRuntime: base,
		resumeCh:        make(chan string, 1),
		resumeBlock:     make(chan struct{}),
		resumeResult: &SnapshotResult{
			SnapshotID:     "snap-live",
			ManifestRef:    "oci://r.example/ns/ckpt@sha256:2222222222222222222222222222222222222222222222222222222222222222",
			ArtifactDigest: "2222222222222222222222222222222222222222222222222222222222222222",
			SizeBytes:      4096,
			Mode:           fastletapi.SnapshotModeFull,
		},
		recovered: []RecoveredPublishingTask{
			{
				Identity:        snapshotIdentityFor("uid-live"),
				SnapshotID:      "snap-live",
				Kind:            fastletapi.SnapshotKindCheckpoint,
				Mode:            fastletapi.SnapshotModeFull,
				LocalConsumable: true,
				Result: SnapshotResult{
					SnapshotID:     "snap-live",
					ManifestRef:    "oci://r.example/ns/ckpt@sha256:2222222222222222222222222222222222222222222222222222222222222222",
					ArtifactDigest: "2222222222222222222222222222222222222222222222222222222222222222",
					SizeBytes:      4096,
					Mode:           fastletapi.SnapshotModeFull,
				},
			},
			{
				Identity:         snapshotIdentityFor("uid-done"),
				SnapshotID:       "snap-done",
				Kind:             fastletapi.SnapshotKindTemplate,
				Mode:             fastletapi.SnapshotModeFull,
				LocalConsumable:  true,
				AlreadyPublished: true,
				Result: SnapshotResult{
					SnapshotID:     "snap-done",
					ManifestRef:    "oci://r.example/ns/tpl@sha256:3333333333333333333333333333333333333333333333333333333333333333",
					ArtifactDigest: "3333333333333333333333333333333333333333333333333333333333333333",
					SizeBytes:      2048,
					Mode:           fastletapi.SnapshotModeFull,
				},
			},
			{
				Identity:        snapshotIdentityFor("uid-corrupt"),
				SnapshotID:      "snap-corrupt",
				Kind:            fastletapi.SnapshotKindCheckpoint,
				Mode:            fastletapi.SnapshotModeFull,
				LocalConsumable: false,
				FailedReason:    "PublishingArtifactCorrupted",
				FailedMessage:   "missing local blob",
			},
		},
	}

	manager, err := newTestSandboxManagerWithConfig(rec, SandboxManagerConfig{
		Capacity: 4, FastletPodUID: "pod-a", RecoverOnStart: true,
	})
	require.NoError(t, err)

	// While startup recovery is still in progress, InspectSnapshot and DeleteSnapshot
	// must return retryable ErrorRuntimeUnavailable instead of false NotFound/no-op.
	_, err = manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("uid-live")})
	requireFastletCode(t, err, fastletapi.ErrorRuntimeUnavailable)
	_, err = manager.DeleteSnapshot(t.Context(), &fastletapi.DeleteSnapshotRequest{Identity: snapshotIdentityFor("uid-live")})
	requireFastletCode(t, err, fastletapi.ErrorRuntimeUnavailable)

	require.NoError(t, manager.Recover(t.Context()))

	// 1. Live recovered task is immediately visible as Publishing & LocalConsumable=true and resumes in background.
	select {
	case id := <-rec.resumeCh:
		require.Equal(t, "snap-live", id)
	case <-time.After(2 * time.Second):
		t.Fatal("ResumePublishingTask was not invoked for recovered live task")
	}
	obs, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("uid-live")})
	require.NoError(t, err)
	require.Equal(t, fastletapi.SnapshotPhasePublishing, obs.Snapshot.Phase)
	require.True(t, obs.Snapshot.LocalConsumable)

	// 2. AlreadyPublished task is visible as Succeeded & LocalConsumable=true until acknowledged.
	obsDone, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("uid-done")})
	require.NoError(t, err)
	require.Equal(t, fastletapi.SnapshotPhaseSucceeded, obsDone.Snapshot.Phase)
	require.True(t, obsDone.Snapshot.LocalConsumable)

	// 3. Corrupted task is visible as Failed & LocalConsumable=false.
	obsCorrupt, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("uid-corrupt")})
	require.NoError(t, err)
	require.Equal(t, fastletapi.SnapshotPhaseFailed, obsCorrupt.Snapshot.Phase)
	require.False(t, obsCorrupt.Snapshot.LocalConsumable)
	require.Equal(t, "PublishingArtifactCorrupted", obsCorrupt.Snapshot.Reason)

	// Unblock resumed upload -> transitions cleanly to Succeeded.
	close(rec.resumeBlock)
	require.Eventually(t, func() bool {
		cur, curErr := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("uid-live")})
		return curErr == nil && cur.Snapshot.Phase == fastletapi.SnapshotPhaseSucceeded
	}, 2*time.Second, 10*time.Millisecond)
}

func TestRecoverPublishingTaskPreservesOptimizeOnReplay(t *testing.T) {
	optTrue := true
	base := newSnapshotRuntime()
	rec := &stubPublishRecovererRuntime{
		snapshotRuntime: base,
		resumeCh:        make(chan string, 2),
		resumeBlock:     make(chan struct{}),
		recovered: []RecoveredPublishingTask{
			{
				Identity:        snapshotIdentityFor("uid-opt-true"),
				SnapshotID:      "snap-opt-true",
				Kind:            fastletapi.SnapshotKindCheckpoint,
				Mode:            fastletapi.SnapshotModeFull,
				Optimize:        &optTrue,
				LocalConsumable: true,
				Result: SnapshotResult{
					SnapshotID:     "snap-opt-true",
					ManifestRef:    "oci://r.example/ns/ckpt@sha256:1111111111111111111111111111111111111111111111111111111111111111",
					ArtifactDigest: "1111111111111111111111111111111111111111111111111111111111111111",
					SizeBytes:      4096,
					Mode:           fastletapi.SnapshotModeFull,
				},
			},
			{
				Identity:        snapshotIdentityFor("uid-opt-legacy"),
				SnapshotID:      "snap-opt-legacy",
				Kind:            fastletapi.SnapshotKindCheckpoint,
				Mode:            fastletapi.SnapshotModeFull,
				Optimize:        nil, // legacy .publish-task.json without persisted Optimize
				LocalConsumable: true,
				Result: SnapshotResult{
					SnapshotID:     "snap-opt-legacy",
					ManifestRef:    "oci://r.example/ns/ckpt@sha256:2222222222222222222222222222222222222222222222222222222222222222",
					ArtifactDigest: "2222222222222222222222222222222222222222222222222222222222222222",
					SizeBytes:      4096,
					Mode:           fastletapi.SnapshotModeFull,
				},
			},
		},
	}
	t.Cleanup(func() { close(rec.resumeBlock) })

	manager, err := newTestSandboxManagerWithConfig(rec, SandboxManagerConfig{
		Capacity: 4, FastletPodUID: "pod-a", RecoverOnStart: true,
	})
	require.NoError(t, err)
	require.NoError(t, manager.Recover(t.Context()))

	// Replay with Optimize=true adopts the recovered Publishing task instead of failing with ErrorConflict.
	replayTrue := &fastletapi.CreateSnapshotRequest{
		RequestID: "req-opt-true",
		Identity:  snapshotIdentityFor("uid-opt-true"),
		Snapshot:  fastletapi.SnapshotSpec{Kind: fastletapi.SnapshotKindCheckpoint, Mode: fastletapi.SnapshotModeFull, Optimize: true},
	}
	resp, err := manager.CreateSnapshot(t.Context(), replayTrue)
	require.NoError(t, err)
	require.Equal(t, fastletapi.CreateDispositionExisting, resp.Disposition)
	require.Equal(t, "snap-opt-true", resp.Snapshot.SnapshotID)

	// Replay with mismatched Optimize=false still conflicts when persisted Optimize is known.
	replayMismatch := &fastletapi.CreateSnapshotRequest{
		RequestID: "req-opt-mismatch",
		Identity:  snapshotIdentityFor("uid-opt-true"),
		Snapshot:  fastletapi.SnapshotSpec{Kind: fastletapi.SnapshotKindCheckpoint, Mode: fastletapi.SnapshotModeFull, Optimize: false},
	}
	_, err = manager.CreateSnapshot(t.Context(), replayMismatch)
	requireFastletCode(t, err, fastletapi.ErrorConflict)

	// Legacy recovered task (Optimize==nil) remains compatible with an Optimize=true replay.
	replayLegacy := &fastletapi.CreateSnapshotRequest{
		RequestID: "req-opt-legacy",
		Identity:  snapshotIdentityFor("uid-opt-legacy"),
		Snapshot:  fastletapi.SnapshotSpec{Kind: fastletapi.SnapshotKindCheckpoint, Mode: fastletapi.SnapshotModeFull, Optimize: true},
	}
	legacyResp, err := manager.CreateSnapshot(t.Context(), replayLegacy)
	require.NoError(t, err)
	require.Equal(t, fastletapi.CreateDispositionExisting, legacyResp.Disposition)
	require.Equal(t, "snap-opt-legacy", legacyResp.Snapshot.SnapshotID)
}

type pinObserverStubRuntime struct {
	*stubPublishRecovererRuntime
	mu       sync.Mutex
	retained map[string]bool
}

func (r *pinObserverStubRuntime) HasRetainedPublishingPin(snapshotID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.retained[snapshotID]
}

type testAdvanceClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *testAdvanceClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testAdvanceClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func TestActivePublishingTasksUnblocksAfterPinExpiryOrTTL(t *testing.T) {
	t.Run("driver-pin-observer-clears-count-when-ttl-expires", func(t *testing.T) {
		base := &stubPublishRecovererRuntime{
			snapshotRuntime: newSnapshotRuntime(),
			recovered: []RecoveredPublishingTask{
				{
					Identity:         snapshotIdentityFor("uid-retained"),
					SnapshotID:       "snap-retained",
					Kind:             fastletapi.SnapshotKindCheckpoint,
					Mode:             fastletapi.SnapshotModeFull,
					LocalConsumable:  true,
					AlreadyPublished: true,
				},
			},
		}
		rt := &pinObserverStubRuntime{
			stubPublishRecovererRuntime: base,
			retained:                    map[string]bool{"snap-retained": true},
		}
		manager, err := newTestSandboxManagerWithConfig(rt, SandboxManagerConfig{
			Capacity: 4, FastletPodUID: "pod-a", RecoverOnStart: true,
		})
		require.NoError(t, err)
		require.NoError(t, manager.Recover(t.Context()))

		resp, err := manager.SetDraining(&fastletapi.SetDrainingRequest{Draining: true, DrainID: "d-1", FastletPodUID: "pod-a"})
		require.NoError(t, err)
		require.Equal(t, 1, resp.ActivePublishingTasks)

		// Simulate driver post-publish pin TTL expiring without a control-plane DeleteSnapshot ack.
		rt.mu.Lock()
		rt.retained["snap-retained"] = false
		rt.mu.Unlock()

		resp, err = manager.SetDraining(&fastletapi.SetDrainingRequest{Draining: true, DrainID: "d-1", FastletPodUID: "pod-a"})
		require.NoError(t, err)
		require.Zero(t, resp.ActivePublishingTasks, "expired driver pin must unblock drain even if ack was lost")
	})

	t.Run("clock-ttl-fallback-clears-count-without-observer", func(t *testing.T) {
		clk := &testAdvanceClock{now: time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)}
		base := &stubPublishRecovererRuntime{
			snapshotRuntime: newSnapshotRuntime(),
			recovered: []RecoveredPublishingTask{
				{
					Identity:         snapshotIdentityFor("uid-ttl"),
					SnapshotID:       "snap-ttl",
					Kind:             fastletapi.SnapshotKindTemplate,
					Mode:             fastletapi.SnapshotModeFull,
					LocalConsumable:  true,
					AlreadyPublished: true,
				},
			},
		}
		manager, err := newTestSandboxManagerWithConfig(base, SandboxManagerConfig{
			Capacity: 4, FastletPodUID: "pod-a", RecoverOnStart: true, Clock: clk,
		})
		require.NoError(t, err)
		require.NoError(t, manager.Recover(t.Context()))

		resp, err := manager.SetDraining(&fastletapi.SetDrainingRequest{Draining: true, DrainID: "d-2", FastletPodUID: "pod-a"})
		require.NoError(t, err)
		require.Equal(t, 1, resp.ActivePublishingTasks)

		clk.Advance(postPublishAckTTL + time.Second)
		resp, err = manager.SetDraining(&fastletapi.SetDrainingRequest{Draining: true, DrainID: "d-2", FastletPodUID: "pod-a"})
		require.NoError(t, err)
		require.Zero(t, resp.ActivePublishingTasks, "postPublishAckTTL fallback must unblock drain when ack is lost")
	})
}

func TestRootfsBootCreateCapabilityDecoupledFromRuntimeName(t *testing.T) {
	boundedCfg, _ := resourceAwareAdmissionConfig(2, "4", "16Gi")
	boundedCfg.ResourceAdmission.Version = fastletsettings.BoundedFirecrackerVersion
	legacyCfg, _ := resourceAwareAdmissionConfig(2, "4", "16Gi")
	legacyCfg.ResourceAdmission.Version = "v2"
	nilAdmissionCfg := SandboxManagerConfig{Capacity: 2, FastletPodUID: "pod-a"}

	for _, tc := range []struct {
		name        string
		runtimeName apiv1alpha2.RuntimeName
		runtime     runtimecontract.SandboxRuntime
		baseCfg     SandboxManagerConfig
		want        bool
	}{
		{
			name:        "non-firecracker-name-with-capability-and-bounded-admission",
			runtimeName: apiv1alpha2.RuntimeName("dragonball"),
			runtime:     rootfsBootCapableRuntime{snapshotRuntime: newSnapshotRuntime(), supported: true},
			baseCfg:     boundedCfg,
			want:        true,
		},
		{
			name:        "firecracker-name-without-capability-interface",
			runtimeName: apiv1alpha2.RuntimeFirecracker,
			runtime:     newSnapshotRuntime(),
			baseCfg:     boundedCfg,
			want:        false,
		},
		{
			name:        "firecracker-name-with-capability-returning-false",
			runtimeName: apiv1alpha2.RuntimeFirecracker,
			runtime:     rootfsBootCapableRuntime{snapshotRuntime: newSnapshotRuntime(), supported: false},
			baseCfg:     boundedCfg,
			want:        false,
		},
		{
			name:        "capable-runtime-without-bounded-admission",
			runtimeName: apiv1alpha2.RuntimeName("dragonball"),
			runtime:     rootfsBootCapableRuntime{snapshotRuntime: newSnapshotRuntime(), supported: true},
			baseCfg:     legacyCfg,
			want:        false,
		},
		{
			name:        "capable-runtime-with-nil-admission",
			runtimeName: apiv1alpha2.RuntimeName("dragonball"),
			runtime:     rootfsBootCapableRuntime{snapshotRuntime: newSnapshotRuntime(), supported: true},
			baseCfg:     nilAdmissionCfg,
			want:        false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.baseCfg
			cfg.RuntimeName = tc.runtimeName
			manager, err := newTestSandboxManagerWithConfig(tc.runtime, cfg)
			require.NoError(t, err)
			if tc.want {
				require.Contains(t, manager.Capabilities(), fastletapi.CapabilityRootfsBootCreate)
			} else {
				require.NotContains(t, manager.Capabilities(), fastletapi.CapabilityRootfsBootCreate)
			}
		})
	}
}

type advertisedCheckingRuntime struct {
	*checkingSnapshotRuntime
}

func (advertisedCheckingRuntime) testNodeCapabilities(SandboxManagerConfig) runtimecontract.NodeCapabilities {
	return runtimecontract.NodeCapabilities{
		RootfsOnlySnapshots:       true,
		NativeRootfsOnlySnapshots: true,
	}
}

func TestCheckSnapshotRejectsIneligibleInstanceDespiteHeartbeatCapability(t *testing.T) {
	for _, tc := range []struct {
		name          string
		checkErr      error
		wantCode      fastletapi.FastletErrorCode
		wantRetryable bool
		wantCause     error
	}{
		{
			name:          "unsupported",
			checkErr:      fmt.Errorf("%w: instance VMM 1.16.1 is not qualified", ErrSnapshotUnsupported),
			wantCode:      fastletapi.ErrorSnapshotUnsupported,
			wantRetryable: false,
			wantCause:     ErrSnapshotUnsupported,
		},
		{
			name:          "invalid-config",
			checkErr:      fmt.Errorf("%w: templateName is required", ErrInvalidConfig),
			wantCode:      fastletapi.ErrorConflict,
			wantRetryable: false,
			wantCause:     ErrInvalidConfig,
		},
		{
			name:          "sandbox-not-found",
			checkErr:      fmt.Errorf("%w: uid-a", ErrSandboxNotFound),
			wantCode:      fastletapi.ErrorNotFound,
			wantRetryable: false,
			wantCause:     ErrSandboxNotFound,
		},
		{
			name:          "insufficient-storage",
			checkErr:      fmt.Errorf("%w: low staging space", ErrInsufficientStorage),
			wantCode:      fastletapi.ErrorRuntimeUnavailable,
			wantRetryable: true,
			wantCause:     ErrInsufficientStorage,
		},
		{
			name:          "transient-runtime-error",
			checkErr:      errors.New("temporary state read error"),
			wantCode:      fastletapi.ErrorRuntimeUnavailable,
			wantRetryable: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runtime := advertisedCheckingRuntime{
				checkingSnapshotRuntime: newCheckingSnapshotRuntime(func(context.Context, *RuntimeSnapshotInput) error {
					return tc.checkErr
				}),
			}
			manager := newSnapshotManager(t, runtime)
			require.Contains(t, manager.Capabilities(), fastletapi.CapabilityRootfsOnlySnapshots)
			require.Contains(t, manager.Capabilities(), fastletapi.CapabilityNativeRootfsOnlySnapshots)

			req := snapshotRequest("snap-reject-" + tc.name)
			req.Snapshot.Mode = fastletapi.SnapshotModeRootfsOnly
			resp, err := manager.CreateSnapshot(t.Context(), req)
			require.Error(t, err)
			require.NotNil(t, resp)
			require.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, resp.Disposition)

			var failure *fastletapi.FastletError
			require.ErrorAs(t, err, &failure)
			require.Equal(t, tc.wantCode, failure.Code)
			require.Equal(t, tc.wantRetryable, failure.Retryable)
			if tc.wantCause != nil {
				require.ErrorIs(t, err, tc.wantCause)
			}

			runtime.mu.Lock()
			require.Zero(t, runtime.createCalls)
			runtime.mu.Unlock()
			runtime.checkMu.Lock()
			require.Equal(t, 1, runtime.checkCalls)
			runtime.checkMu.Unlock()

			manager.mu.RLock()
			require.Empty(t, manager.snapshots)
			require.Equal(t, sandboxStateRunning, manager.sandboxes["uid-a"].Phase)
			require.False(t, manager.sandboxes["uid-a"].RecoveryRequired)
			manager.mu.RUnlock()
		})
	}
}

func TestCreateSnapshotReleasesLockDuringCheckSnapshotAndRevalidates(t *testing.T) {
	t.Run("concurrent-duplicate-uid-deduplicates", func(t *testing.T) {
		firstEntered := make(chan struct{})
		releaseFirst := make(chan struct{})
		var firstOnce sync.Once
		runtime := newCheckingSnapshotRuntime(func(_ context.Context, input *RuntimeSnapshotInput) error {
			blocked := false
			firstOnce.Do(func() {
				blocked = true
				close(firstEntered)
			})
			if blocked {
				<-releaseFirst
			}
			return nil
		})
		manager := newSnapshotManager(t, runtime)

		type callResult struct {
			resp *fastletapi.CreateSnapshotResponse
			err  error
		}
		firstCh := make(chan callResult, 1)
		go func() {
			resp, err := manager.CreateSnapshot(t.Context(), snapshotRequest("snap-dup"))
			firstCh <- callResult{resp: resp, err: err}
		}()
		<-firstEntered

		// Verify m.mu is not held while CheckSnapshot blocks.
		inspectResp, inspectErr := manager.InspectSandbox(&fastletapi.InspectSandboxRequest{
			Identity: snapshotRequest("snap-dup").Identity.Sandbox,
		})
		require.NoError(t, inspectErr)
		require.NotNil(t, inspectResp)

		// Second identical request arrives and completes while the first is in CheckSnapshot.
		secondResp, err := manager.CreateSnapshot(t.Context(), snapshotRequest("snap-dup"))
		require.NoError(t, err)
		require.Equal(t, fastletapi.CreateDispositionCreated, secondResp.Disposition)

		close(releaseFirst)
		first := <-firstCh
		require.NoError(t, first.err)
		require.Equal(t, fastletapi.CreateDispositionExisting, first.resp.Disposition)
		require.Equal(t, secondResp.Snapshot.SnapshotID, first.resp.Snapshot.SnapshotID)

		runtime.mu.Lock()
		require.Equal(t, 1, runtime.createCalls)
		runtime.mu.Unlock()
	})

	t.Run("sandbox-deleted-during-check-rejected-on-revalidation", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		runtime := newCheckingSnapshotRuntime(func(context.Context, *RuntimeSnapshotInput) error {
			close(entered)
			<-release
			return nil
		})
		manager := newSnapshotManager(t, runtime)

		errCh := make(chan error, 1)
		respCh := make(chan *fastletapi.CreateSnapshotResponse, 1)
		go func() {
			resp, err := manager.CreateSnapshot(t.Context(), snapshotRequest("snap-del"))
			respCh <- resp
			errCh <- err
		}()
		<-entered

		manager.mu.Lock()
		delete(manager.sandboxes, "uid-a")
		manager.mu.Unlock()
		close(release)

		resp := <-respCh
		err := <-errCh
		require.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, resp.Disposition)
		requireFastletCode(t, err, fastletapi.ErrorNotFound)
		runtime.mu.Lock()
		require.Zero(t, runtime.createCalls)
		runtime.mu.Unlock()
		manager.mu.RLock()
		require.Empty(t, manager.snapshots)
		manager.mu.RUnlock()
	})

	t.Run("sandbox-phase-changed-during-check-rejected-on-revalidation", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		runtime := newCheckingSnapshotRuntime(func(context.Context, *RuntimeSnapshotInput) error {
			close(entered)
			<-release
			return nil
		})
		manager := newSnapshotManager(t, runtime)

		errCh := make(chan error, 1)
		respCh := make(chan *fastletapi.CreateSnapshotResponse, 1)
		go func() {
			resp, err := manager.CreateSnapshot(t.Context(), snapshotRequest("snap-phase"))
			respCh <- resp
			errCh <- err
		}()
		<-entered

		manager.mu.Lock()
		manager.sandboxes["uid-a"].RecoveryRequired = true
		manager.mu.Unlock()
		close(release)

		resp := <-respCh
		err := <-errCh
		require.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, resp.Disposition)
		requireFastletCode(t, err, fastletapi.ErrorRuntimeUnavailable)
		runtime.mu.Lock()
		require.Zero(t, runtime.createCalls)
		runtime.mu.Unlock()
		manager.mu.RLock()
		require.Empty(t, manager.snapshots)
		manager.mu.RUnlock()
	})

	t.Run("pause-window-conflict-during-check-rejected-on-revalidation", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		runtime := newCheckingSnapshotRuntime(func(_ context.Context, input *RuntimeSnapshotInput) error {
			if input.SnapshotIdentity != nil && input.SnapshotIdentity.SnapshotUID == "snap-slow" {
				close(entered)
				<-release
			}
			return nil
		})
		runtime.block = make(chan struct{})
		runtime.createStarted = make(chan struct{}, 1)
		var closeOnce sync.Once
		t.Cleanup(func() { closeOnce.Do(func() { close(runtime.block) }) })
		manager := newSnapshotManager(t, runtime)

		errCh := make(chan error, 1)
		respCh := make(chan *fastletapi.CreateSnapshotResponse, 1)
		go func() {
			resp, err := manager.CreateSnapshot(t.Context(), snapshotRequest("snap-slow"))
			respCh <- resp
			errCh <- err
		}()
		<-entered

		fastReq := snapshotRequest("snap-fast")
		fastReq.Snapshot.TemplateName = "app-v3"
		fastDone := make(chan error, 1)
		go func() {
			_, err := manager.CreateSnapshot(t.Context(), fastReq)
			fastDone <- err
		}()
		<-runtime.createStarted

		close(release)
		resp := <-respCh
		err := <-errCh
		require.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, resp.Disposition)
		requireFastletCode(t, err, fastletapi.ErrorSnapshotInProgress)

		runtime.mu.Lock()
		require.Equal(t, 1, runtime.createCalls)
		runtime.mu.Unlock()
		closeOnce.Do(func() { close(runtime.block) })
		require.NoError(t, <-fastDone)
	})

	t.Run("delayed-failed-check-replays-existing-task-after-source-deleted", func(t *testing.T) {
		firstEntered := make(chan struct{})
		releaseFirst := make(chan struct{})
		var firstOnce sync.Once
		runtime := newCheckingSnapshotRuntime(func(context.Context, *RuntimeSnapshotInput) error {
			delayed := false
			firstOnce.Do(func() {
				delayed = true
				close(firstEntered)
			})
			if delayed {
				<-releaseFirst
				return fmt.Errorf("%w: source deleted after publishing", ErrSandboxNotFound)
			}
			return nil
		})
		runtime.block = make(chan struct{})
		runtime.blockBeforePublishing = true
		runtime.publishInfo = &SnapshotPublishingInfo{
			ManifestRef:     "oci://r.example/ns/snap@sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
			ArtifactDigest:  "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
			SizeBytes:       1024,
			Mode:            fastletapi.SnapshotModeFull,
			LocalConsumable: true,
		}
		defer close(runtime.block)
		manager := newSnapshotManager(t, runtime)

		type callResult struct {
			resp *fastletapi.CreateSnapshotResponse
			err  error
		}
		firstCh := make(chan callResult, 1)
		go func() {
			resp, err := manager.CreateSnapshot(t.Context(), snapshotRequest("snap-race-del"))
			firstCh <- callResult{resp: resp, err: err}
		}()
		<-firstEntered

		// Overlapping identical request registers the task and reaches Publishing.
		secondResp, err := manager.CreateSnapshot(t.Context(), snapshotRequest("snap-race-del"))
		require.NoError(t, err)
		require.Equal(t, fastletapi.CreateDispositionCreated, secondResp.Disposition)
		require.Equal(t, fastletapi.SnapshotPhasePublishing, secondResp.Snapshot.Phase)

		// Source Sandbox is deleted after Publishing; delayed CheckSnapshot fails
		// with ErrSandboxNotFound, but idempotency must win over the stale error.
		manager.mu.Lock()
		delete(manager.sandboxes, "uid-a")
		manager.mu.Unlock()
		close(releaseFirst)

		first := <-firstCh
		require.NoError(t, first.err)
		require.Equal(t, fastletapi.CreateDispositionExisting, first.resp.Disposition)
		require.Equal(t, secondResp.Snapshot.SnapshotID, first.resp.Snapshot.SnapshotID)
		require.Equal(t, fastletapi.SnapshotPhasePublishing, first.resp.Snapshot.Phase)

		runtime.mu.Lock()
		require.Equal(t, 1, runtime.createCalls)
		runtime.mu.Unlock()
	})
}

func TestCreateSnapshotSetsKeepPausedOnlyForCheckpoints(t *testing.T) {
	t.Run("checkpoint_sets_keep_paused_true", func(t *testing.T) {
		runtime := newCheckingSnapshotRuntime(nil)
		manager := newSnapshotManager(t, runtime)

		resp, err := manager.CreateSnapshot(t.Context(), checkpointRequest("ckpt-keep-paused"))
		require.NoError(t, err)
		require.Equal(t, fastletapi.SnapshotPhaseSucceeded, resp.Snapshot.Phase)

		runtime.checkMu.Lock()
		require.NotNil(t, runtime.lastCheck)
		require.True(t, runtime.lastCheck.KeepPaused)
		runtime.checkMu.Unlock()

		runtime.mu.Lock()
		require.NotNil(t, runtime.lastInput)
		require.True(t, runtime.lastInput.KeepPaused)
		runtime.mu.Unlock()
	})

	t.Run("template_keeps_keep_paused_false", func(t *testing.T) {
		runtime := newCheckingSnapshotRuntime(nil)
		manager := newSnapshotManager(t, runtime)

		resp, err := manager.CreateSnapshot(t.Context(), snapshotRequest("tpl-live"))
		require.NoError(t, err)
		require.Equal(t, fastletapi.SnapshotPhaseSucceeded, resp.Snapshot.Phase)

		runtime.checkMu.Lock()
		require.NotNil(t, runtime.lastCheck)
		require.False(t, runtime.lastCheck.KeepPaused)
		runtime.checkMu.Unlock()

		runtime.mu.Lock()
		require.NotNil(t, runtime.lastInput)
		require.False(t, runtime.lastInput.KeepPaused)
		runtime.mu.Unlock()
	})

	t.Run("checkpoint_forwards_optimize_flag", func(t *testing.T) {
		runtime := newCheckingSnapshotRuntime(nil)
		manager := newSnapshotManager(t, runtime)

		req := checkpointRequest("ckpt-optimize-true")
		req.Snapshot.Optimize = true
		resp, err := manager.CreateSnapshot(t.Context(), req)
		require.NoError(t, err)
		require.Equal(t, fastletapi.SnapshotPhaseSucceeded, resp.Snapshot.Phase)

		runtime.mu.Lock()
		require.NotNil(t, runtime.lastInput)
		require.True(t, runtime.lastInput.Optimize)
		runtime.mu.Unlock()
	})

	t.Run("checkpoint_replay_rejects_mismatched_optimize_flag", func(t *testing.T) {
		runtime := newCheckingSnapshotRuntime(nil)
		manager := newSnapshotManager(t, runtime)

		req := checkpointRequest("ckpt-optimize-replay")
		req.Snapshot.Optimize = false
		first, err := manager.CreateSnapshot(t.Context(), req)
		require.NoError(t, err)
		require.Equal(t, fastletapi.CreateDispositionCreated, first.Disposition)

		sameReplay, err := manager.CreateSnapshot(t.Context(), req)
		require.NoError(t, err)
		require.Equal(t, fastletapi.CreateDispositionExisting, sameReplay.Disposition)

		mismatch := checkpointRequest("ckpt-optimize-replay")
		mismatch.Snapshot.Optimize = true
		resp, err := manager.CreateSnapshot(t.Context(), mismatch)
		var failure *fastletapi.FastletError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, fastletapi.ErrorConflict, failure.Code)
		require.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, resp.Disposition)
	})
}

func TestCheckpointRollbackPromotesUnavailableSandboxAndCancelPublishingReconcilesLiveVM(t *testing.T) {
	t.Run("rollback_promotes_paused_unavailable_sandbox_immediately", func(t *testing.T) {
		var obsMu sync.Mutex
		currentObs := runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
		createStarted := make(chan struct{}, 1)
		releaseCreate := make(chan struct{})

		rt := &fakeBackendRuntime{
			inspectFn: func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
				obsMu.Lock()
				obs := currentObs
				obsMu.Unlock()
				return &runtimecontract.Sandbox{
					Config:      fastletapi.RuntimeSandboxConfig{Identity: id},
					Observation: obs,
				}, nil
			},
			createSnapshotFn: func(_ context.Context, input *runtimecontract.SnapshotInput) (*runtimecontract.SnapshotResult, error) {
				require.True(t, input.KeepPaused)
				obsMu.Lock()
				currentObs = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationUnknown, Message: "firecracker VMM is paused"}
				obsMu.Unlock()
				createStarted <- struct{}{}
				<-releaseCreate
				// Simulate rollback resuming the VM before returning pack error.
				obsMu.Lock()
				currentObs = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
				obsMu.Unlock()
				return nil, errors.New("fsb-vm pack failed")
			},
		}
		manager, err := NewSandboxManagerWithBackend(
			runtimecontract.Backend{
				Runtime: rt,
				Capabilities: runtimecontract.Capabilities{
					Snapshots:    rt,
					LiveRecovery: rt,
				},
			},
			readyProbe,
			SandboxManagerConfig{Capacity: 2, FastletPodUID: "pod-a"},
		)
		require.NoError(t, err)
		createReq := &fastletapi.CreateSandboxRequest{
			RequestID:      "req-create-rollback",
			Identity:       snapshotIdentityFor("ckpt-rollback").Sandbox,
			SpecGeneration: 1,
			Sandbox:        fastletapi.SandboxDesiredSpec{Image: "img:v1"},
		}
		_, err = manager.CreateSandbox(t.Context(), createReq)
		require.NoError(t, err)

		done := make(chan *fastletapi.CreateSnapshotResponse, 1)
		go func() {
			resp, snapErr := manager.CreateSnapshot(t.Context(), checkpointRequest("ckpt-rollback"))
			require.NoError(t, snapErr)
			done <- resp
		}()

		<-createStarted
		// Heartbeat ticks while VM is paused during pack, marking Sandbox unavailable.
		statuses := manager.GetSandboxStatuses(t.Context())
		require.Len(t, statuses, 1)
		require.Equal(t, fastletapi.RuntimeStateUnavailable, statuses[0].Runtime.State)
		manager.mu.RLock()
		require.Equal(t, sandboxStateRuntimeUnavailable, manager.sandboxes["uid-a"].Phase)
		manager.mu.RUnlock()

		// Release pack failure; worker's post-failure refreshRuntimeRecovery must
		// immediately promote the Sandbox back to running without another heartbeat.
		close(releaseCreate)
		resp := <-done
		require.Equal(t, fastletapi.SnapshotPhaseFailed, resp.Snapshot.Phase)

		manager.mu.RLock()
		require.Equal(t, sandboxStateRunning, manager.sandboxes["uid-a"].Phase)
		manager.mu.RUnlock()
	})

	t.Run("cancel_publishing_after_succeeded_checkpoint_reconciles_live_paused_vm", func(t *testing.T) {
		var obsMu sync.Mutex
		currentObs := runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
		reconcileCalls := 0

		rt := &fakeBackendRuntime{
			inspectFn: func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
				obsMu.Lock()
				obs := currentObs
				obsMu.Unlock()
				return &runtimecontract.Sandbox{
					Config:      fastletapi.RuntimeSandboxConfig{Identity: id},
					Observation: obs,
				}, nil
			},
			createSnapshotFn: func(_ context.Context, input *runtimecontract.SnapshotInput) (*runtimecontract.SnapshotResult, error) {
				obsMu.Lock()
				currentObs = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationUnknown, Message: "firecracker VMM is paused"}
				obsMu.Unlock()
				return &runtimecontract.SnapshotResult{
					SnapshotID:     input.SnapshotID,
					ManifestRef:    "oci://registry/ckpt@sha256:aaa",
					ArtifactDigest: "sha256:aaa",
					SizeBytes:      1024,
					Mode:           fastletapi.SnapshotModeFull,
				}, nil
			},
			reconcileFn: func(context.Context, fastletapi.SandboxIdentity) error {
				obsMu.Lock()
				reconcileCalls++
				currentObs = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
				obsMu.Unlock()
				return nil
			},
		}
		manager, err := NewSandboxManagerWithBackend(
			runtimecontract.Backend{
				Runtime: rt,
				Capabilities: runtimecontract.Capabilities{
					Snapshots:    rt,
					LiveRecovery: rt,
				},
			},
			readyProbe,
			SandboxManagerConfig{Capacity: 2, FastletPodUID: "pod-a"},
		)
		require.NoError(t, err)
		_, err = manager.CreateSandbox(t.Context(), &fastletapi.CreateSandboxRequest{
			RequestID:      "req-create-superseded",
			Identity:       snapshotIdentityFor("ckpt-rollback").Sandbox,
			SpecGeneration: 1,
			Sandbox:        fastletapi.SandboxDesiredSpec{Image: "img:v1"},
		})
		require.NoError(t, err)

		resp, err := manager.CreateSnapshot(t.Context(), checkpointRequest("ckpt-superseded"))
		require.NoError(t, err)
		require.Equal(t, fastletapi.SnapshotPhaseSucceeded, resp.Snapshot.Phase)

		// Heartbeat observed paused VM before superseded PauseSandbox canceled it.
		_ = manager.GetSandboxStatuses(t.Context())
		manager.mu.RLock()
		require.Equal(t, sandboxStateRuntimeUnavailable, manager.sandboxes["uid-a"].Phase)
		manager.mu.RUnlock()

		_, err = manager.DeleteSnapshot(t.Context(), &fastletapi.DeleteSnapshotRequest{
			Identity:         snapshotIdentityFor("ckpt-superseded"),
			CancelPublishing: true,
		})
		require.NoError(t, err)

		obsMu.Lock()
		require.Equal(t, 1, reconcileCalls)
		obsMu.Unlock()
		manager.mu.RLock()
		require.Equal(t, sandboxStateRunning, manager.sandboxes["uid-a"].Phase)
		manager.mu.RUnlock()
	})

	t.Run("failed_local_consumable_checkpoint_delete_recovers_live_paused_vm", func(t *testing.T) {
		var obsMu sync.Mutex
		currentObs := runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
		reconcileCalls := 0
		uploadDone := make(chan struct{})

		rt := &fakeBackendRuntime{
			inspectFn: func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
				obsMu.Lock()
				obs := currentObs
				obsMu.Unlock()
				return &runtimecontract.Sandbox{
					Config:      fastletapi.RuntimeSandboxConfig{Identity: id},
					Observation: obs,
				}, nil
			},
			createSnapshotFn: func(_ context.Context, input *runtimecontract.SnapshotInput) (*runtimecontract.SnapshotResult, error) {
				obsMu.Lock()
				currentObs = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationUnknown, Message: "firecracker VMM is paused"}
				obsMu.Unlock()
				if input.OnPublishing != nil {
					input.OnPublishing(SnapshotPublishingInfo{
						ManifestRef:     "oci://registry/ckpt@sha256:bbb",
						ArtifactDigest:  "sha256:bbb",
						SizeBytes:       1024,
						Mode:            fastletapi.SnapshotModeFull,
						LocalConsumable: true,
					})
				}
				<-uploadDone
				// Simulate LocalConsumable=true upload failure before control-plane handoff:
				// VM stays paused because Coordinator skipped rollback for LocalConsumable=true.
				return nil, errors.New("background registry push failed")
			},
			reconcileFn: func(context.Context, fastletapi.SandboxIdentity) error {
				obsMu.Lock()
				reconcileCalls++
				currentObs = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
				obsMu.Unlock()
				return nil
			},
		}
		manager, err := NewSandboxManagerWithBackend(
			runtimecontract.Backend{
				Runtime: rt,
				Capabilities: runtimecontract.Capabilities{
					Snapshots:    rt,
					LiveRecovery: rt,
				},
			},
			readyProbe,
			SandboxManagerConfig{Capacity: 2, FastletPodUID: "pod-a"},
		)
		require.NoError(t, err)
		_, err = manager.CreateSandbox(t.Context(), &fastletapi.CreateSandboxRequest{
			RequestID:      "req-create-prehandoff",
			Identity:       snapshotIdentityFor("ckpt-prehandoff-fail").Sandbox,
			SpecGeneration: 1,
			Sandbox:        fastletapi.SandboxDesiredSpec{Image: "img:v1"},
		})
		require.NoError(t, err)

		resp, err := manager.CreateSnapshot(t.Context(), checkpointRequest("ckpt-prehandoff-fail"))
		require.NoError(t, err)
		require.Equal(t, fastletapi.SnapshotPhasePublishing, resp.Snapshot.Phase)
		require.True(t, resp.Snapshot.LocalConsumable)

		close(uploadDone)
		require.Eventually(t, func() bool {
			obs, inspErr := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("ckpt-prehandoff-fail")})
			return inspErr == nil && obs.Snapshot.Phase == fastletapi.SnapshotPhaseFailed
		}, time.Second, 5*time.Millisecond)

		_ = manager.GetSandboxStatuses(t.Context())
		inspected, err := manager.InspectSandbox(&fastletapi.InspectSandboxRequest{Identity: snapshotIdentityFor("ckpt-prehandoff-fail").Sandbox})
		require.NoError(t, err)
		require.Equal(t, "ckpt-prehandoff-fail", inspected.Sandbox.ActiveCheckpointUID)

		// DeleteSnapshot with CancelPublishing=true (sent by control plane only after
		// verifying no checkpoint handoff was committed) recovers the paused VM.
		_, err = manager.DeleteSnapshot(t.Context(), &fastletapi.DeleteSnapshotRequest{
			Identity:         snapshotIdentityFor("ckpt-prehandoff-fail"),
			CancelPublishing: true,
		})
		require.NoError(t, err)

		obsMu.Lock()
		require.Equal(t, 1, reconcileCalls)
		obsMu.Unlock()
		manager.mu.RLock()
		require.Equal(t, sandboxStateRunning, manager.sandboxes["uid-a"].Phase)
		manager.mu.RUnlock()
		inspected, err = manager.InspectSandbox(&fastletapi.InspectSandboxRequest{Identity: snapshotIdentityFor("ckpt-prehandoff-fail").Sandbox})
		require.NoError(t, err)
		require.Empty(t, inspected.Sandbox.ActiveCheckpointUID)
	})

	t.Run("failed_checkpoint_delete_without_cancel_publishing_does_not_thaw_live_vm", func(t *testing.T) {
		var obsMu sync.Mutex
		currentObs := runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
		reconcileCalls := 0

		rt := &fakeBackendRuntime{
			inspectFn: func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
				obsMu.Lock()
				obs := currentObs
				obsMu.Unlock()
				return &runtimecontract.Sandbox{
					Config:      fastletapi.RuntimeSandboxConfig{Identity: id},
					Observation: obs,
				}, nil
			},
			createSnapshotFn: func(_ context.Context, _ *runtimecontract.SnapshotInput) (*runtimecontract.SnapshotResult, error) {
				obsMu.Lock()
				currentObs = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationUnknown, Message: "firecracker VMM is paused"}
				obsMu.Unlock()
				return nil, errors.New("background upload failed after handoff")
			},
			reconcileFn: func(context.Context, fastletapi.SandboxIdentity) error {
				obsMu.Lock()
				reconcileCalls++
				obsMu.Unlock()
				return nil
			},
		}
		manager, err := NewSandboxManagerWithBackend(
			runtimecontract.Backend{
				Runtime: rt,
				Capabilities: runtimecontract.Capabilities{
					Snapshots:    rt,
					LiveRecovery: rt,
				},
			},
			readyProbe,
			SandboxManagerConfig{Capacity: 2, FastletPodUID: "pod-a"},
		)
		require.NoError(t, err)
		_, err = manager.CreateSandbox(t.Context(), &fastletapi.CreateSandboxRequest{
			RequestID:      "req-create-no-thaw",
			Identity:       snapshotIdentityFor("ckpt-no-thaw").Sandbox,
			SpecGeneration: 1,
			Sandbox:        fastletapi.SandboxDesiredSpec{Image: "img:v1"},
		})
		require.NoError(t, err)

		resp, err := manager.CreateSnapshot(t.Context(), checkpointRequest("ckpt-no-thaw"))
		require.NoError(t, err)
		require.Equal(t, fastletapi.SnapshotPhaseFailed, resp.Snapshot.Phase)

		// CancelPublishing=false must never thaw a paused VM.
		_, err = manager.DeleteSnapshot(t.Context(), &fastletapi.DeleteSnapshotRequest{
			Identity:         snapshotIdentityFor("ckpt-no-thaw"),
			CancelPublishing: false,
		})
		require.NoError(t, err)
		obsMu.Lock()
		require.Zero(t, reconcileCalls)
		obsMu.Unlock()
	})

	t.Run("delete_snapshot_retains_task_and_returns_retryable_error_when_recovery_fails", func(t *testing.T) {
		var obsMu sync.Mutex
		currentObs := runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
		reconcileErr := errors.New("transient firecracker api timeout")
		deleteSnapCalls := 0

		rt := &fakeBackendRuntime{
			inspectFn: func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
				obsMu.Lock()
				obs := currentObs
				obsMu.Unlock()
				return &runtimecontract.Sandbox{
					Config:      fastletapi.RuntimeSandboxConfig{Identity: id},
					Observation: obs,
				}, nil
			},
			createSnapshotFn: func(_ context.Context, input *runtimecontract.SnapshotInput) (*runtimecontract.SnapshotResult, error) {
				obsMu.Lock()
				currentObs = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationUnknown, Message: "firecracker VMM is paused"}
				obsMu.Unlock()
				return &runtimecontract.SnapshotResult{
					SnapshotID:     input.SnapshotID,
					ManifestRef:    "oci://registry/ckpt@sha256:ccc",
					ArtifactDigest: "sha256:ccc",
					SizeBytes:      1024,
					Mode:           fastletapi.SnapshotModeFull,
				}, nil
			},
			deleteSnapshotFn: func(context.Context, string) error {
				obsMu.Lock()
				deleteSnapCalls++
				obsMu.Unlock()
				return nil
			},
			reconcileFn: func(context.Context, fastletapi.SandboxIdentity) error {
				obsMu.Lock()
				defer obsMu.Unlock()
				if reconcileErr != nil {
					return reconcileErr
				}
				currentObs = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
				return nil
			},
		}
		manager, err := NewSandboxManagerWithBackend(
			runtimecontract.Backend{
				Runtime: rt,
				Capabilities: runtimecontract.Capabilities{
					Snapshots:    rt,
					LiveRecovery: rt,
				},
			},
			readyProbe,
			SandboxManagerConfig{Capacity: 2, FastletPodUID: "pod-a"},
		)
		require.NoError(t, err)
		_, err = manager.CreateSandbox(t.Context(), &fastletapi.CreateSandboxRequest{
			RequestID:      "req-create-retain",
			Identity:       snapshotIdentityFor("ckpt-retain").Sandbox,
			SpecGeneration: 1,
			Sandbox:        fastletapi.SandboxDesiredSpec{Image: "img:v1"},
		})
		require.NoError(t, err)

		resp, err := manager.CreateSnapshot(t.Context(), checkpointRequest("ckpt-retain"))
		require.NoError(t, err)
		require.Equal(t, fastletapi.SnapshotPhaseSucceeded, resp.Snapshot.Phase)
		_ = manager.GetSandboxStatuses(t.Context())

		// First DeleteSnapshot fails ReconcileSandbox -> must return retryable error,
		// retain task in m.snapshots, and skip artifact deletion.
		_, err = manager.DeleteSnapshot(t.Context(), &fastletapi.DeleteSnapshotRequest{
			Identity:         snapshotIdentityFor("ckpt-retain"),
			CancelPublishing: true,
		})
		requireFastletCode(t, err, fastletapi.ErrorRuntimeUnavailable)
		var fe *fastletapi.FastletError
		require.ErrorAs(t, err, &fe)
		require.True(t, fe.Retryable)
		obsMu.Lock()
		require.Zero(t, deleteSnapCalls)
		reconcileErr = nil
		obsMu.Unlock()

		// Task is still inspectable and still reported as ActiveCheckpointUID.
		obs, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("ckpt-retain")})
		require.NoError(t, err)
		require.Equal(t, fastletapi.SnapshotPhaseSucceeded, obs.Snapshot.Phase)

		// Retry succeeds once ReconcileSandbox recovers the VM.
		_, err = manager.DeleteSnapshot(t.Context(), &fastletapi.DeleteSnapshotRequest{
			Identity:         snapshotIdentityFor("ckpt-retain"),
			CancelPublishing: true,
		})
		require.NoError(t, err)
		obsMu.Lock()
		require.Equal(t, 1, deleteSnapCalls)
		obsMu.Unlock()
		manager.mu.RLock()
		require.Equal(t, sandboxStateRunning, manager.sandboxes["uid-a"].Phase)
		manager.mu.RUnlock()
	})

	t.Run("worker_recovers_live_vm_when_cancel_publishing_races_with_nil_return", func(t *testing.T) {
		var obsMu sync.Mutex
		currentObs := runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
		reconcileCalls := 0
		inPush := make(chan struct{})
		releasePush := make(chan struct{})

		rt := &fakeBackendRuntime{
			inspectFn: func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
				obsMu.Lock()
				obs := currentObs
				obsMu.Unlock()
				return &runtimecontract.Sandbox{
					Config:      fastletapi.RuntimeSandboxConfig{Identity: id},
					Observation: obs,
				}, nil
			},
			createSnapshotFn: func(ctx context.Context, input *runtimecontract.SnapshotInput) (*runtimecontract.SnapshotResult, error) {
				obsMu.Lock()
				currentObs = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationUnknown, Message: "firecracker VMM is paused"}
				obsMu.Unlock()
				if input.OnPublishing != nil {
					input.OnPublishing(SnapshotPublishingInfo{
						ManifestRef:     "oci://registry/ckpt@sha256:ddd",
						ArtifactDigest:  "sha256:ddd",
						SizeBytes:       1024,
						Mode:            fastletapi.SnapshotModeFull,
						LocalConsumable: true,
					})
				}
				close(inPush)
				<-releasePush
				<-ctx.Done()
				// Simulate finishPublish returning nil right as CancelPublishing canceled ctx.
				return &runtimecontract.SnapshotResult{
					SnapshotID:     input.SnapshotID,
					ManifestRef:    "oci://registry/ckpt@sha256:ddd",
					ArtifactDigest: "sha256:ddd",
					SizeBytes:      1024,
					Mode:           fastletapi.SnapshotModeFull,
				}, nil
			},
			reconcileFn: func(context.Context, fastletapi.SandboxIdentity) error {
				obsMu.Lock()
				reconcileCalls++
				currentObs = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
				obsMu.Unlock()
				return nil
			},
		}
		manager, err := NewSandboxManagerWithBackend(
			runtimecontract.Backend{
				Runtime: rt,
				Capabilities: runtimecontract.Capabilities{
					Snapshots:    rt,
					LiveRecovery: rt,
				},
			},
			readyProbe,
			SandboxManagerConfig{Capacity: 2, FastletPodUID: "pod-a"},
		)
		require.NoError(t, err)
		_, err = manager.CreateSandbox(t.Context(), &fastletapi.CreateSandboxRequest{
			RequestID:      "req-create-race-ok",
			Identity:       snapshotIdentityFor("ckpt-race-ok").Sandbox,
			SpecGeneration: 1,
			Sandbox:        fastletapi.SandboxDesiredSpec{Image: "img:v1"},
		})
		require.NoError(t, err)

		resp, err := manager.CreateSnapshot(t.Context(), checkpointRequest("ckpt-race-ok"))
		require.NoError(t, err)
		require.Equal(t, fastletapi.SnapshotPhasePublishing, resp.Snapshot.Phase)
		<-inPush
		_ = manager.GetSandboxStatuses(t.Context())

		// CancelPublishing fires while upload is finalizing and returning nil.
		_, err = manager.DeleteSnapshot(t.Context(), &fastletapi.DeleteSnapshotRequest{
			Identity:         snapshotIdentityFor("ckpt-race-ok"),
			CancelPublishing: true,
		})
		require.NoError(t, err)
		close(releasePush)

		require.Eventually(t, func() bool {
			obs, inspErr := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("ckpt-race-ok")})
			return inspErr == nil && obs.Snapshot.Phase == fastletapi.SnapshotPhaseFailed
		}, time.Second, 5*time.Millisecond)

		obsMu.Lock()
		require.Equal(t, 1, reconcileCalls)
		obsMu.Unlock()
		manager.mu.RLock()
		require.Equal(t, sandboxStateRunning, manager.sandboxes["uid-a"].Phase)
		manager.mu.RUnlock()
	})

	t.Run("concurrent_delete_and_new_capture_are_fenced_during_live_source_recovery", func(t *testing.T) {
		var obsMu sync.Mutex
		currentObs := runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
		reconcileCalls := 0
		inReconcile := make(chan struct{})
		releaseReconcile := make(chan struct{})

		rt := &fakeBackendRuntime{
			inspectFn: func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
				obsMu.Lock()
				obs := currentObs
				obsMu.Unlock()
				return &runtimecontract.Sandbox{
					Config:      fastletapi.RuntimeSandboxConfig{Identity: id},
					Observation: obs,
				}, nil
			},
			createSnapshotFn: func(_ context.Context, input *runtimecontract.SnapshotInput) (*runtimecontract.SnapshotResult, error) {
				if input.SnapshotIdentity != nil && input.SnapshotIdentity.SnapshotUID == "ckpt-fence-old" {
					obsMu.Lock()
					currentObs = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationUnknown, Message: "firecracker VMM is paused"}
					obsMu.Unlock()
					return nil, errors.New("pre-handoff failure")
				}
				return &runtimecontract.SnapshotResult{
					SnapshotID:     input.SnapshotID,
					ManifestRef:    "oci://registry/ckpt@sha256:new",
					ArtifactDigest: "sha256:new",
					SizeBytes:      1024,
					Mode:           fastletapi.SnapshotModeFull,
				}, nil
			},
			reconcileFn: func(context.Context, fastletapi.SandboxIdentity) error {
				obsMu.Lock()
				reconcileCalls++
				obsMu.Unlock()
				close(inReconcile)
				<-releaseReconcile
				obsMu.Lock()
				currentObs = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
				obsMu.Unlock()
				return nil
			},
		}
		manager, err := NewSandboxManagerWithBackend(
			runtimecontract.Backend{
				Runtime: rt,
				Capabilities: runtimecontract.Capabilities{
					Snapshots:    rt,
					LiveRecovery: rt,
				},
			},
			readyProbe,
			SandboxManagerConfig{Capacity: 2, FastletPodUID: "pod-a"},
		)
		require.NoError(t, err)
		_, err = manager.CreateSandbox(t.Context(), &fastletapi.CreateSandboxRequest{
			RequestID:      "req-create-fence",
			Identity:       snapshotIdentityFor("ckpt-fence-old").Sandbox,
			SpecGeneration: 1,
			Sandbox:        fastletapi.SandboxDesiredSpec{Image: "img:v1"},
		})
		require.NoError(t, err)

		resp, err := manager.CreateSnapshot(t.Context(), checkpointRequest("ckpt-fence-old"))
		require.NoError(t, err)
		require.Equal(t, fastletapi.SnapshotPhaseFailed, resp.Snapshot.Phase)

		firstDeleteDone := make(chan error, 1)
		go func() {
			_, delErr := manager.DeleteSnapshot(t.Context(), &fastletapi.DeleteSnapshotRequest{
				Identity:         snapshotIdentityFor("ckpt-fence-old"),
				CancelPublishing: true,
			})
			firstDeleteDone <- delErr
		}()

		<-inReconcile

		// Concurrent second DeleteSnapshot must be fenced with retryable ErrorInProgress.
		_, secondErr := manager.DeleteSnapshot(t.Context(), &fastletapi.DeleteSnapshotRequest{
			Identity:         snapshotIdentityFor("ckpt-fence-old"),
			CancelPublishing: true,
		})
		requireFastletCode(t, secondErr, fastletapi.ErrorInProgress)

		// New snapshot admission on the same sandbox must be fenced while old recovery runs.
		_, newSnapErr := manager.CreateSnapshot(t.Context(), checkpointRequest("ckpt-fence-new"))
		requireFastletCode(t, newSnapErr, fastletapi.ErrorSnapshotInProgress)

		close(releaseReconcile)
		require.NoError(t, <-firstDeleteDone)

		obsMu.Lock()
		require.Equal(t, 1, reconcileCalls, "concurrent delete must never invoke a second ReconcileSandbox")
		obsMu.Unlock()

		// Once recovery completes and old task is removed, a fresh checkpoint is admitted cleanly.
		nextResp, err := manager.CreateSnapshot(t.Context(), checkpointRequest("ckpt-fence-new"))
		require.NoError(t, err)
		require.Equal(t, fastletapi.SnapshotPhaseSucceeded, nextResp.Snapshot.Phase)
	})

	t.Run("active_checkpoint_uid_prioritizes_active_over_stale_failed_and_uses_scoped_reconcile", func(t *testing.T) {
		var (
			mu            sync.Mutex
			scopedTargets []string
			unscopedCalls int
		)
		base := newSnapshotRuntime()
		scopedRT := &scopedPauseRecoveryRuntime{
			snapshotRuntime: base,
			reconcileUnscoped: func(context.Context, fastletapi.SandboxIdentity) error {
				mu.Lock()
				unscopedCalls++
				mu.Unlock()
				return nil
			},
			reconcileScoped: func(_ context.Context, _ fastletapi.SandboxIdentity, checkpointID string) error {
				mu.Lock()
				scopedTargets = append(scopedTargets, checkpointID)
				mu.Unlock()
				return nil
			},
		}
		manager, err := NewSandboxManagerWithBackend(
			runtimecontract.Backend{
				Runtime: scopedRT,
				Capabilities: runtimecontract.Capabilities{
					Snapshots:    scopedRT,
					LiveRecovery: scopedRT,
				},
			},
			readyProbe,
			SandboxManagerConfig{Capacity: 2, FastletPodUID: "pod-a"},
		)
		require.NoError(t, err)
		sbID := snapshotIdentityFor("aaa-stale-failed").Sandbox
		_, err = manager.CreateSandbox(t.Context(), &fastletapi.CreateSandboxRequest{
			RequestID:      "req-create-prio",
			Identity:       sbID,
			SpecGeneration: 1,
			Sandbox:        fastletapi.SandboxDesiredSpec{Image: "img:v1"},
		})
		require.NoError(t, err)

		// Seed a stale Failed checkpoint with lexicographically smaller UID and
		// a newer active Publishing checkpoint on the same sandbox.
		manager.mu.Lock()
		manager.sandboxes[sbID.SandboxUID].Phase = sandboxStateRuntimeUnavailable
		manager.snapshots["aaa-stale-failed"] = &snapshotTask{
			identity:   snapshotIdentityFor("aaa-stale-failed"),
			kind:       fastletapi.SnapshotKindCheckpoint,
			snapshotID: "snap-aaa",
			phase:      fastletapi.SnapshotPhaseFailed,
			startedAt:  time.Now().Add(-time.Minute),
		}
		manager.snapshots["zzz-active-pub"] = &snapshotTask{
			identity:   snapshotIdentityFor("zzz-active-pub"),
			kind:       fastletapi.SnapshotKindCheckpoint,
			snapshotID: "snap-zzz",
			phase:      fastletapi.SnapshotPhasePublishing,
			startedAt:  time.Now(),
		}
		active := manager.activeCheckpointUIDLocked(sbID)
		manager.mu.Unlock()
		require.Equal(t, "zzz-active-pub", active, "active Publishing task must take precedence over stale Failed task")

		// Deleting the stale Failed task with CancelPublishing=true must invoke
		// checkpoint-scoped ReconcileCheckpointPause("aaa-stale-failed"), never unscoped ReconcileSandbox.
		_, err = manager.DeleteSnapshot(t.Context(), &fastletapi.DeleteSnapshotRequest{
			Identity:         snapshotIdentityFor("aaa-stale-failed"),
			CancelPublishing: true,
		})
		require.NoError(t, err)
		mu.Lock()
		require.Zero(t, unscopedCalls)
		require.Equal(t, []string{"aaa-stale-failed"}, scopedTargets)
		mu.Unlock()
	})

	t.Run("recovered_publish_worker_recovers_source_when_canceled_mid_resume", func(t *testing.T) {
		var (
			mu            sync.Mutex
			scopedTargets []string
		)
		base := newSnapshotRuntime()
		sbID := snapshotIdentityFor("ckpt-rec-cancel").Sandbox
		resumeStarted := make(chan struct{})
		releaseResume := make(chan struct{})
		recRT := &scopedRecoveredPublishRuntime{
			stubPublishRecovererRuntime: &stubPublishRecovererRuntime{
				snapshotRuntime: base,
				recovered: []RecoveredPublishingTask{{
					Identity:        snapshotIdentityFor("ckpt-rec-cancel"),
					SnapshotID:      "snap-rec-cancel",
					Kind:            fastletapi.SnapshotKindCheckpoint,
					Mode:            fastletapi.SnapshotModeFull,
					LocalConsumable: true,
					Result: SnapshotResult{
						SnapshotID:     "snap-rec-cancel",
						ManifestRef:    "oci://r.example/ns/ckpt@sha256:" + strings.Repeat("f", 64),
						ArtifactDigest: strings.Repeat("f", 64),
						SizeBytes:      1024,
						Mode:           fastletapi.SnapshotModeFull,
					},
				}},
			},
			recoveredSandboxes: []*runtimecontract.Sandbox{{
				Config: fastletapi.RuntimeSandboxConfig{
					Identity: sbID,
					Desired:  fastletapi.SandboxDesiredSpec{Image: "img:v1"},
				},
				Observation: runtimecontract.RuntimeObservation{
					State: runtimecontract.ObservationUnknown,
				},
			}},
			resumeFn: func(_ context.Context, _ string) (*SnapshotResult, error) {
				close(resumeStarted)
				<-releaseResume
				// Race: ResumePublishingTask finishes with nil right after cancel fired.
				return &SnapshotResult{
					SnapshotID:     "snap-rec-cancel",
					ManifestRef:    "oci://r.example/ns/ckpt@sha256:" + strings.Repeat("f", 64),
					ArtifactDigest: strings.Repeat("f", 64),
					SizeBytes:      1024,
					Mode:           fastletapi.SnapshotModeFull,
				}, nil
			},
			reconcileScoped: func(_ context.Context, _ fastletapi.SandboxIdentity, checkpointID string) error {
				mu.Lock()
				scopedTargets = append(scopedTargets, checkpointID)
				mu.Unlock()
				return nil
			},
		}
		manager, err := NewSandboxManagerWithBackend(
			runtimecontract.Backend{
				Runtime: recRT,
				Capabilities: runtimecontract.Capabilities{
					Snapshots:               recRT,
					SnapshotPublishRecovery: recRT,
					LiveRecovery:            recRT,
				},
			},
			readyProbe,
			SandboxManagerConfig{Capacity: 2, FastletPodUID: "pod-a", RecoverOnStart: true},
		)
		require.NoError(t, err)
		require.NoError(t, manager.Recover(t.Context()))

		<-resumeStarted
		_, err = manager.DeleteSnapshot(t.Context(), &fastletapi.DeleteSnapshotRequest{
			Identity:         snapshotIdentityFor("ckpt-rec-cancel"),
			CancelPublishing: true,
		})
		require.NoError(t, err)
		close(releaseResume)

		require.Eventually(t, func() bool {
			resp, inspectErr := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{
				Identity: snapshotIdentityFor("ckpt-rec-cancel"),
			})
			return inspectErr == nil && resp.Snapshot != nil && resp.Snapshot.Phase == fastletapi.SnapshotPhaseFailed
		}, 2*time.Second, 10*time.Millisecond, "canceled recovered publish worker must terminate as Failed even if upload raced with completion")

		mu.Lock()
		require.Equal(t, []string{"ckpt-rec-cancel"}, scopedTargets, "canceled recovered publish worker must recover the checkpoint-owned paused source")
		mu.Unlock()
	})

	t.Run("observe_runtime_recovery_clears_fence_for_intentionally_paused_checkpoint", func(t *testing.T) {
		var (
			obsMu          sync.Mutex
			reconcileCalls int
			observed       = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationUnknown}
			recRequired    = false
		)
		sbID := snapshotIdentityFor("ckpt-paused-fence").Sandbox
		rt := &fakeBackendRuntime{
			inspectFn: func(_ context.Context, _ fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
				obsMu.Lock()
				defer obsMu.Unlock()
				return &runtimecontract.Sandbox{
					Config: fastletapi.RuntimeSandboxConfig{
						Identity: sbID,
						Desired:  fastletapi.SandboxDesiredSpec{Image: "img:v1"},
					},
					Observation:      observed,
					RecoveryRequired: recRequired,
				}, nil
			},
			reconcileFn: func(context.Context, fastletapi.SandboxIdentity) error {
				obsMu.Lock()
				reconcileCalls++
				obsMu.Unlock()
				return nil
			},
		}
		manager, err := NewSandboxManagerWithBackend(
			runtimecontract.Backend{
				Runtime: rt,
				Capabilities: runtimecontract.Capabilities{
					Snapshots:    rt,
					LiveRecovery: rt,
				},
			},
			readyProbe,
			SandboxManagerConfig{Capacity: 2, FastletPodUID: "pod-a"},
		)
		require.NoError(t, err)
		_, err = manager.CreateSandbox(t.Context(), &fastletapi.CreateSandboxRequest{
			RequestID:      "req-create-paused-fence",
			Identity:       sbID,
			SpecGeneration: 1,
			Sandbox:        fastletapi.SandboxDesiredSpec{Image: "img:v1"},
		})
		require.NoError(t, err)

		// Simulate startup recovery holding the intentionally paused VM fenced
		// (RecoveryRequired=true, Phase=InfraPending) with its owner checkpoint
		// task installed, followed by ReconcileSandbox clearing RecoveryRequired
		// on the runtime while keeping the VM paused (ObservationUnknown).
		manager.mu.Lock()
		meta := manager.sandboxes[sbID.SandboxUID]
		meta.Phase = sandboxStateInfraPending
		meta.RecoveryRequired = true
		meta.RuntimeMessage = "transient handle error"
		manager.snapshots["ckpt-paused-fence"] = &snapshotTask{
			identity:   snapshotIdentityFor("ckpt-paused-fence"),
			kind:       fastletapi.SnapshotKindCheckpoint,
			snapshotID: "snap-paused-fence",
			phase:      fastletapi.SnapshotPhaseSucceeded,
			startedAt:  time.Now(),
		}
		manager.mu.Unlock()

		_, err = manager.observeRuntimeRecovery(t.Context(), sbID, true)
		require.NoError(t, err)

		manager.mu.Lock()
		require.False(t, meta.RecoveryRequired, "observeRuntimeRecovery must clear RecoveryRequired once runtime clears it for an intentionally paused checkpoint")
		require.Equal(t, sandboxStateRuntimeUnavailable, meta.Phase, "intentionally paused checkpoint VM must transition to RuntimeUnavailable, not InfraPending")
		require.Empty(t, meta.RuntimeMessage)
		manager.mu.Unlock()

		obsMu.Lock()
		require.Zero(t, reconcileCalls, "must not re-trigger startRuntimeRecovery once fence is cleared")
		obsMu.Unlock()
	})
}

type scopedPauseRecoveryRuntime struct {
	*snapshotRuntime
	reconcileUnscoped func(context.Context, fastletapi.SandboxIdentity) error
	reconcileScoped   func(context.Context, fastletapi.SandboxIdentity, string) error
}

func (r *scopedPauseRecoveryRuntime) ReconcileSandbox(ctx context.Context, id fastletapi.SandboxIdentity) error {
	if r.reconcileUnscoped != nil {
		return r.reconcileUnscoped(ctx, id)
	}
	return nil
}

func (r *scopedPauseRecoveryRuntime) ReconcileCheckpointPause(ctx context.Context, id fastletapi.SandboxIdentity, checkpointID string) error {
	if r.reconcileScoped != nil {
		return r.reconcileScoped(ctx, id, checkpointID)
	}
	return nil
}

type scopedRecoveredPublishRuntime struct {
	*stubPublishRecovererRuntime
	recoveredSandboxes []*runtimecontract.Sandbox
	resumeFn           func(context.Context, string) (*SnapshotResult, error)
	reconcileScoped    func(context.Context, fastletapi.SandboxIdentity, string) error
}

func (r *scopedRecoveredPublishRuntime) Recover(context.Context) ([]*runtimecontract.Sandbox, error) {
	return r.recoveredSandboxes, nil
}

func (r *scopedRecoveredPublishRuntime) ResumePublishingTask(ctx context.Context, snapshotID string) (*SnapshotResult, error) {
	if r.resumeFn != nil {
		return r.resumeFn(ctx, snapshotID)
	}
	return r.stubPublishRecovererRuntime.ResumePublishingTask(ctx, snapshotID)
}

func (r *scopedRecoveredPublishRuntime) ReconcileSandbox(context.Context, fastletapi.SandboxIdentity) error {
	return nil
}

func (r *scopedRecoveredPublishRuntime) ReconcileCheckpointPause(ctx context.Context, id fastletapi.SandboxIdentity, checkpointID string) error {
	if r.reconcileScoped != nil {
		return r.reconcileScoped(ctx, id, checkpointID)
	}
	return nil
}

type shutdownObservingSnapshotRuntime struct {
	*snapshotRuntime
	onCreate func(context.Context, *RuntimeSnapshotInput) (*SnapshotResult, error)
}

func (r *shutdownObservingSnapshotRuntime) CreateSnapshot(ctx context.Context, input *RuntimeSnapshotInput) (*SnapshotResult, error) {
	if r.onCreate != nil {
		return r.onCreate(ctx, input)
	}
	return r.snapshotRuntime.CreateSnapshot(ctx, input)
}

func TestSandboxManagerCloseWaitsForCanceledPublishingWorkers(t *testing.T) {
	t.Run("live snapshot publishing worker unwinds before Close returns", func(t *testing.T) {
		causeCh := make(chan error, 1)
		allowExit := make(chan struct{})
		base := newSnapshotRuntime()
		rt := &shutdownObservingSnapshotRuntime{
			snapshotRuntime: base,
			onCreate: func(ctx context.Context, input *RuntimeSnapshotInput) (*SnapshotResult, error) {
				if input.OnPublishing != nil {
					input.OnPublishing(SnapshotPublishingInfo{
						ManifestRef:     "oci://r.example/ns/ckpt@sha256:1111111111111111111111111111111111111111111111111111111111111111",
						ArtifactDigest:  "1111111111111111111111111111111111111111111111111111111111111111",
						SizeBytes:       2048,
						Mode:            fastletapi.SnapshotModeFull,
						LocalConsumable: true,
					})
				}
				<-ctx.Done()
				causeCh <- context.Cause(ctx)
				<-allowExit
				return nil, ctx.Err()
			},
		}
		manager := newSnapshotManager(t, rt)
		req := snapshotRequest("snap-close-live")
		req.Snapshot.Kind = fastletapi.SnapshotKindCheckpoint
		req.Snapshot.TemplateName = ""

		resp, err := manager.CreateSnapshot(context.Background(), req)
		require.NoError(t, err)
		require.Equal(t, fastletapi.SnapshotPhasePublishing, resp.Snapshot.Phase)

		closeDone := make(chan error, 1)
		go func() {
			closeDone <- manager.Close()
		}()

		select {
		case cause := <-causeCh:
			require.ErrorIs(t, cause, runtimecontract.ErrFastletShutdown)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for publishing worker to receive ErrFastletShutdown")
		}

		select {
		case closeErr := <-closeDone:
			t.Fatalf("Close returned before canceled publishing worker unwound: %v", closeErr)
		case <-time.After(60 * time.Millisecond):
		}

		close(allowExit)

		select {
		case closeErr := <-closeDone:
			require.NoError(t, closeErr)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for Close after publishing worker unwound")
		}

		inspected, err := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: req.Identity})
		require.NoError(t, err)
		require.Equal(t, fastletapi.SnapshotPhasePublishing, inspected.Snapshot.Phase,
			"shutdown cancellation must preserve Publishing phase rather than marking the task Failed")
	})

	t.Run("recovered publishing worker unwinds before Close returns", func(t *testing.T) {
		entered := make(chan struct{}, 1)
		causeCh := make(chan error, 1)
		allowExit := make(chan struct{})
		base := newSnapshotRuntime()
		rec := &scopedRecoveredPublishRuntime{
			stubPublishRecovererRuntime: &stubPublishRecovererRuntime{
				snapshotRuntime: base,
				recovered: []RecoveredPublishingTask{
					{
						Identity:        snapshotIdentityFor("uid-close-recovered"),
						SnapshotID:      "snap-close-recovered",
						Kind:            fastletapi.SnapshotKindCheckpoint,
						Mode:            fastletapi.SnapshotModeFull,
						LocalConsumable: true,
						Result: SnapshotResult{
							SnapshotID:     "snap-close-recovered",
							ManifestRef:    "oci://r.example/ns/ckpt@sha256:3333333333333333333333333333333333333333333333333333333333333333",
							ArtifactDigest: "3333333333333333333333333333333333333333333333333333333333333333",
							SizeBytes:      4096,
							Mode:           fastletapi.SnapshotModeFull,
						},
					},
				},
			},
			resumeFn: func(ctx context.Context, _ string) (*SnapshotResult, error) {
				entered <- struct{}{}
				<-ctx.Done()
				causeCh <- context.Cause(ctx)
				<-allowExit
				return nil, ctx.Err()
			},
		}
		manager, err := NewSandboxManagerWithBackend(
			runtimecontract.Backend{
				Runtime: rec,
				Capabilities: runtimecontract.Capabilities{
					Snapshots:               rec,
					SnapshotPublishRecovery: rec,
				},
			},
			readyProbe,
			SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-a", RecoverOnStart: true},
		)
		require.NoError(t, err)
		require.NoError(t, manager.Recover(context.Background()))

		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for recovered publishing worker to start")
		}

		closeDone := make(chan error, 1)
		go func() {
			closeDone <- manager.Close()
		}()

		select {
		case cause := <-causeCh:
			require.ErrorIs(t, cause, runtimecontract.ErrFastletShutdown)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for recovered publishing worker to receive ErrFastletShutdown")
		}

		select {
		case closeErr := <-closeDone:
			t.Fatalf("Close returned before recovered publishing worker unwound: %v", closeErr)
		case <-time.After(60 * time.Millisecond):
		}

		close(allowExit)

		select {
		case closeErr := <-closeDone:
			require.NoError(t, closeErr)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for Close after recovered publishing worker unwound")
		}
	})

	t.Run("bounded grace timeout prevents wedged publishing worker from hanging Close", func(t *testing.T) {
		origGrace := snapshotShutdownGraceTimeout
		snapshotShutdownGraceTimeout = 50 * time.Millisecond
		t.Cleanup(func() { snapshotShutdownGraceTimeout = origGrace })

		wedged := make(chan struct{})
		t.Cleanup(func() { close(wedged) })
		base := newSnapshotRuntime()
		rt := &shutdownObservingSnapshotRuntime{
			snapshotRuntime: base,
			onCreate: func(_ context.Context, input *RuntimeSnapshotInput) (*SnapshotResult, error) {
				if input.OnPublishing != nil {
					input.OnPublishing(SnapshotPublishingInfo{
						ManifestRef:     "oci://r.example/ns/ckpt@sha256:4444444444444444444444444444444444444444444444444444444444444444",
						ArtifactDigest:  "4444444444444444444444444444444444444444444444444444444444444444",
						SizeBytes:       1024,
						Mode:            fastletapi.SnapshotModeFull,
						LocalConsumable: true,
					})
				}
				<-wedged
				return nil, errors.New("unblocked on cleanup")
			},
		}
		manager := newSnapshotManager(t, rt)
		req := snapshotRequest("snap-close-wedged")
		req.Snapshot.Kind = fastletapi.SnapshotKindCheckpoint
		req.Snapshot.TemplateName = ""

		_, err := manager.CreateSnapshot(context.Background(), req)
		require.NoError(t, err)

		started := time.Now()
		require.NoError(t, manager.Close())
		require.Less(t, time.Since(started), time.Second, "Close must honor bounded snapshotShutdownGraceTimeout")
	})
}

func TestCreateSnapshotDrainingAndShutdownPolicy(t *testing.T) {
	t.Run("draining allows checkpoint on running sandbox while rejecting new creates and template snapshots", func(t *testing.T) {
		runtime := newSnapshotRuntime()
		runtime.block = make(chan struct{})
		runtime.blockBeforePublishing = true
		runtime.publishInfo = &SnapshotPublishingInfo{
			ManifestRef:     "oci://r.example/ns/ckpt@sha256:5555555555555555555555555555555555555555555555555555555555555555",
			ArtifactDigest:  "5555555555555555555555555555555555555555555555555555555555555555",
			SizeBytes:       2048,
			Mode:            fastletapi.SnapshotModeFull,
			LocalConsumable: true,
		}
		manager := newSnapshotManager(t, runtime)

		drainResp, err := manager.SetDraining(&fastletapi.SetDrainingRequest{
			Draining: true, Reason: "planned-upgrade", DrainID: "drain-479", FastletPodUID: "pod-a",
		})
		require.NoError(t, err)
		require.True(t, drainResp.Draining)
		require.Zero(t, drainResp.ActivePublishingTasks)

		createResp, err := manager.CreateSandbox(t.Context(), &fastletapi.CreateSandboxRequest{
			RequestID: "req-new-sandbox",
			Identity: fastletapi.SandboxIdentity{
				SandboxUID: "uid-b", Namespace: "default", Name: "sandbox-b",
				InstanceGeneration: 1, RuntimeInstanceID: "runtime-b", AssignmentAttempt: 1, FastletPodUID: "pod-a",
			},
			Sandbox:        fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
			SpecGeneration: 1,
		})
		requireFastletCode(t, err, fastletapi.ErrorDraining)
		require.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, createResp.Disposition)

		tmplResp, err := manager.CreateSnapshot(t.Context(), snapshotRequest("snap-draining-template"))
		requireFastletCode(t, err, fastletapi.ErrorDraining)
		require.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, tmplResp.Disposition)
		require.Zero(t, runtime.createCalls)

		ckptResp, err := manager.CreateSnapshot(t.Context(), checkpointRequest("ckpt-draining-pause"))
		require.NoError(t, err)
		require.Equal(t, fastletapi.CreateDispositionCreated, ckptResp.Disposition)
		require.Equal(t, fastletapi.SnapshotPhasePublishing, ckptResp.Snapshot.Phase)
		require.True(t, ckptResp.Snapshot.LocalConsumable)

		drainResp, err = manager.SetDraining(&fastletapi.SetDrainingRequest{
			Draining: true, Reason: "planned-upgrade", DrainID: "drain-479", FastletPodUID: "pod-a",
		})
		require.NoError(t, err)
		require.Equal(t, 1, drainResp.ActivePublishingTasks)

		close(runtime.block)
		require.Eventually(t, func() bool {
			obs, obsErr := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: snapshotIdentityFor("ckpt-draining-pause")})
			return obsErr == nil && obs.Snapshot.Phase == fastletapi.SnapshotPhaseSucceeded
		}, 2*time.Second, 10*time.Millisecond)

		_, err = manager.DeleteSnapshot(t.Context(), &fastletapi.DeleteSnapshotRequest{Identity: snapshotIdentityFor("ckpt-draining-pause")})
		require.NoError(t, err)

		drainResp, err = manager.SetDraining(&fastletapi.SetDrainingRequest{
			Draining: true, Reason: "planned-upgrade", DrainID: "drain-479", FastletPodUID: "pod-a",
		})
		require.NoError(t, err)
		require.Zero(t, drainResp.ActivePublishingTasks)
	})

	t.Run("draining preserves idempotent replay of already-admitted template snapshot", func(t *testing.T) {
		runtime := newSnapshotRuntime()
		runtime.block = make(chan struct{})
		runtime.blockBeforePublishing = true
		runtime.publishInfo = &SnapshotPublishingInfo{
			ManifestRef:     "oci://r.example/ns/snap@sha256:6666666666666666666666666666666666666666666666666666666666666666",
			ArtifactDigest:  "6666666666666666666666666666666666666666666666666666666666666666",
			SizeBytes:       1024,
			Mode:            fastletapi.SnapshotModeFull,
			LocalConsumable: true,
		}
		manager := newSnapshotManager(t, runtime)
		req := snapshotRequest("snap-pre-drain")

		first, err := manager.CreateSnapshot(t.Context(), req)
		require.NoError(t, err)
		require.Equal(t, fastletapi.CreateDispositionCreated, first.Disposition)

		_, err = manager.SetDraining(&fastletapi.SetDrainingRequest{
			Draining: true, Reason: "planned-upgrade", DrainID: "drain-replay", FastletPodUID: "pod-a",
		})
		require.NoError(t, err)

		replay, err := manager.CreateSnapshot(t.Context(), req)
		require.NoError(t, err)
		require.Equal(t, fastletapi.CreateDispositionExisting, replay.Disposition)
		require.Equal(t, first.Snapshot.SnapshotID, replay.Snapshot.SnapshotID)

		close(runtime.block)
		require.Eventually(t, func() bool {
			obs, obsErr := manager.InspectSnapshot(&fastletapi.InspectSnapshotRequest{Identity: req.Identity})
			return obsErr == nil && obs.Snapshot.Phase == fastletapi.SnapshotPhaseSucceeded
		}, 2*time.Second, 10*time.Millisecond)
	})

	t.Run("closing rejects checkpoint admission before and across CheckSnapshot", func(t *testing.T) {
		manager := newSnapshotManager(t, newSnapshotRuntime())
		require.NoError(t, manager.Close())

		resp, err := manager.CreateSnapshot(t.Context(), checkpointRequest("ckpt-after-close"))
		var failure *fastletapi.FastletError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, fastletapi.ErrorRuntimeUnavailable, failure.Code)
		require.True(t, failure.Retryable)
		require.Contains(t, failure.Message, "shutting down")
		require.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, resp.Disposition)

		checkEntered := make(chan struct{})
		unblockCheck := make(chan struct{})
		rt := newCheckingSnapshotRuntime(func(_ context.Context, _ *RuntimeSnapshotInput) error {
			close(checkEntered)
			<-unblockCheck
			return nil
		})
		raceManager := newSnapshotManager(t, rt)
		_, err = raceManager.SetDraining(&fastletapi.SetDrainingRequest{
			Draining: true, Reason: "planned-upgrade", DrainID: "drain-close-race", FastletPodUID: "pod-a",
		})
		require.NoError(t, err)

		type createOutcome struct {
			resp *fastletapi.CreateSnapshotResponse
			err  error
		}
		done := make(chan createOutcome, 1)
		go func() {
			r, callErr := raceManager.CreateSnapshot(t.Context(), checkpointRequest("ckpt-close-race"))
			done <- createOutcome{resp: r, err: callErr}
		}()

		<-checkEntered
		require.NoError(t, raceManager.Close())
		close(unblockCheck)

		outcome := <-done
		var raceFailure *fastletapi.FastletError
		require.ErrorAs(t, outcome.err, &raceFailure)
		require.Equal(t, fastletapi.ErrorRuntimeUnavailable, raceFailure.Code)
		require.True(t, raceFailure.Retryable)
		require.Contains(t, raceFailure.Message, "shutting down")
		require.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, outcome.resp.Disposition)
		require.Zero(t, rt.createCalls)
		require.Empty(t, raceManager.snapshots)
	})
}
