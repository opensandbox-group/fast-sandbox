package sandbox

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type snapshotRuntime struct {
	*admissionRuntime
	mu                    sync.Mutex
	createCalls           int
	lastInput             *RuntimeSnapshotInput
	check                 func(context.Context) error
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

func (r *snapshotRuntime) CheckSnapshot(ctx context.Context, _ *RuntimeSnapshotInput) error {
	if r.check != nil {
		return r.check(ctx)
	}
	return nil
}

func (r *snapshotRuntime) CreateSnapshot(ctx context.Context, input *RuntimeSnapshotInput) (*SnapshotResult, error) {
	if input.SuspendSource != nil {
		if err := input.SuspendSource(ctx); err != nil {
			return nil, err
		}
	}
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
		if input.SourceReleased != nil {
			input.SourceReleased()
		}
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
	if !blockBeforePublishing && input.SourceReleased != nil {
		input.SourceReleased()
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

func newSnapshotManager(t *testing.T, runtime RuntimeDriver) *SandboxManager {
	t.Helper()
	manager, err := NewSandboxManagerWithConfig(runtime, SandboxManagerConfig{Capacity: 2, FastletPodUID: "pod-a"})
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

func TestCreateSnapshotRejectsActionsV2BeforeSnapshotter(t *testing.T) {
	runtime := newSnapshotRuntime()
	manager := newSnapshotManager(t, runtime)
	manager.sandboxes["uid-a"].Config.ActionsAPIVersion = actionapi.APIVersionV2

	_, err := manager.CreateSnapshot(context.Background(), snapshotRequest("snap-v2"))
	require.Error(t, err)
	var failure *fastletapi.FastletError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, fastletapi.ErrorSnapshotUnsupported, failure.Code)
	require.Zero(t, runtime.createCalls, "strict snapshot admission must fail before runtime snapshot effects")
	require.Empty(t, manager.snapshots)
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

func TestCreateSnapshotRechecksAdmissionAfterRuntimeProbe(t *testing.T) {
	for _, race := range []struct {
		name string
		want fastletapi.FastletErrorCode
	}{
		{name: "drain", want: fastletapi.ErrorDraining},
		{name: "new assignment", want: fastletapi.ErrorStaleGeneration},
		{name: "same request"},
		{name: "competing request", want: fastletapi.ErrorSnapshotInProgress},
	} {
		t.Run(race.name, func(t *testing.T) {
			runtime := newSnapshotRuntime()
			runtime.block = make(chan struct{})
			finishCapture := sync.OnceFunc(func() { close(runtime.block) })
			defer finishCapture()
			runtime.createStarted = make(chan struct{}, 1)
			probeStarted := make(chan struct{})
			releaseProbe := make(chan struct{})
			var firstProbeStarted atomic.Bool
			runtime.check = func(ctx context.Context) error {
				if !firstProbeStarted.CompareAndSwap(false, true) {
					return nil
				}
				close(probeStarted)
				select {
				case <-releaseProbe:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			manager := newSnapshotManager(t, runtime)
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()

			type outcome struct {
				response *fastletapi.CreateSnapshotResponse
				err      error
			}
			slow := make(chan outcome, 1)
			go func() {
				response, err := manager.CreateSnapshot(ctx, snapshotRequest("snap-a"))
				slow <- outcome{response: response, err: err}
			}()
			select {
			case <-probeStarted:
			case <-ctx.Done():
				t.Fatal("snapshot probe did not start")
			}

			var admitted *fastletapi.CreateSnapshotResponse
			switch race.name {
			case "drain":
				_, err := manager.SetDraining(&fastletapi.SetDrainingRequest{Draining: true})
				require.NoError(t, err)
			case "new assignment":
				manager.mu.Lock()
				manager.sandboxes["uid-a"].Config.Identity.AssignmentAttempt++
				manager.mu.Unlock()
			case "same request", "competing request":
				uid := "snap-a"
				if race.name == "competing request" {
					uid = "snap-b"
				}
				caller, cancelCaller := context.WithCancel(ctx)
				defer cancelCaller()
				admission := make(chan outcome, 1)
				go func() {
					response, err := manager.CreateSnapshot(caller, snapshotRequest(uid))
					admission <- outcome{response: response, err: err}
				}()
				select {
				case <-runtime.createStarted:
					cancelCaller()
				case <-ctx.Done():
					t.Fatal("the other request could not admit while the probe was blocked")
				}
				result := <-admission
				require.NoError(t, result.err)
				admitted = result.response
				require.Equal(t, fastletapi.CreateDispositionCreated, admitted.Disposition)
			}
			require.NoError(t, ctx.Err(), "admission waited for the blocked VMM probe")
			close(releaseProbe)
			if race.name == "same request" {
				finishCapture()
			}

			select {
			case got := <-slow:
				if race.want == "" {
					require.NoError(t, got.err)
					require.Equal(t, fastletapi.CreateDispositionExisting, got.response.Disposition)
					require.Equal(t, admitted.Snapshot.SnapshotID, got.response.Snapshot.SnapshotID)
				} else {
					var failure *fastletapi.FastletError
					require.ErrorAs(t, got.err, &failure)
					require.Equal(t, race.want, failure.Code)
					require.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, got.response.Disposition)
				}
			case <-ctx.Done():
				t.Fatal("snapshot request did not finish after the probe was released")
			}
		})
	}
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

func TestCreateTemplateSnapshotPropagatesBackendNamingRequirement(t *testing.T) {
	backend := newSnapshotRuntime()
	backend.check = func(context.Context) error {
		return fmt.Errorf("%w: templateName is required", runtimecontract.ErrInvalidConfig)
	}
	manager := newSnapshotManager(t, backend)
	request := snapshotRequest("snap-a")
	request.Snapshot.TemplateName = ""
	_, err := manager.CreateSnapshot(context.Background(), request)
	var failure *fastletapi.FastletError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, fastletapi.ErrorConflict, failure.Code)
	require.Contains(t, failure.Message, "templateName is required")
}

func TestCreateOCITemplateSnapshotUsesIndependentUUIDsWithoutNameFence(t *testing.T) {
	runtime := newSnapshotRuntime()
	runtime.block = make(chan struct{})
	runtime.blockBeforePublishing = true
	runtime.publishInfo = &SnapshotPublishingInfo{
		ManifestRef:    "oci://r.example/ns/snap@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		ArtifactDigest: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		SizeBytes:      512, Mode: fastletapi.SnapshotModeFull, LocalConsumable: true,
	}
	defer close(runtime.block)
	manager := newSnapshotManager(t, runtime)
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

func (capableSnapshotRuntime) SupportsRootfsOnlySnapshots() bool { return true }

// publishingLocalConsumeRuntime advertises pre-publish local consumption.
type publishingLocalConsumeRuntime struct {
	*capableSnapshotRuntime
	supported bool
}

func (r publishingLocalConsumeRuntime) SupportsPublishingLocalConsume() bool { return r.supported }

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

	t.Run("rejects-publishing-template", func(t *testing.T) {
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

		_, err = manager.DeleteSnapshot(t.Context(), &fastletapi.DeleteSnapshotRequest{
			Identity:         snapshotIdentityFor("tpl-publishing"),
			CancelPublishing: true,
		})
		var failure *fastletapi.FastletError
		require.ErrorAs(t, err, &failure)
		require.Equal(t, fastletapi.ErrorInProgress, failure.Code)
		select {
		case <-runtime.ctxCanceled:
			t.Fatal("Publishing template snapshot must never be canceled by CancelPublishing")
		case <-time.After(30 * time.Millisecond):
		}
		close(runtime.block)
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
