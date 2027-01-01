package fastpath

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/lifecycle"
	orchestration "fast-sandbox/internal/controlplane/orchestrator"
	"fast-sandbox/internal/controlplane/placement"
	"fast-sandbox/internal/controlplane/reconciler"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func TestPauseSandboxSyncWaitsForRuntimePublishingAndReleasesVM(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	created, err := server.CreateSandbox(context.Background(), createRequest("sandbox-pub"))
	require.NoError(t, err)
	key := types.NamespacedName{Namespace: "default", Name: "sandbox-pub"}

	var pauseActiveDuringCapture atomic.Bool
	fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
		pauseActiveDuringCapture.Store(server.Orchestrator.FastPathPauseActive(key))
		require.Equal(t, fastletapi.SnapshotKindCheckpoint, req.Snapshot.Kind)
		return &fastletapi.CreateSnapshotResponse{
			Disposition: fastletapi.CreateDispositionCreated,
			Snapshot: &fastletapi.SnapshotStatus{
				SnapshotID:      "snap-" + req.Identity.SnapshotUID,
				Phase:           fastletapi.SnapshotPhasePublishing,
				LocalConsumable: true,
				ManifestRef:     "oci://registry.example/checkpoints/pub@sha256:aaa",
				ArtifactDigest:  "sha256:aaa",
				SizeBytes:       4096,
			},
		}, nil
	}

	resp, err := server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		RequestId: "pause-pub-1",
		Sandbox:   &fastpathv2.SandboxReference{NamespacedName: &fastpathv2.NamespacedName{Namespace: "default", Name: "sandbox-pub"}, ExpectedUid: created.Sandbox.Identity.Uid},
	})
	require.NoError(t, err)
	require.True(t, pauseActiveDuringCapture.Load(), "BeginFastPathPause must be active while PauseSandbox runs")
	require.False(t, server.Orchestrator.FastPathPauseActive(key), "BeginFastPathPause must be released on return")

	require.Equal(t, fastpathv2.SandboxState_SANDBOX_STATE_PAUSED, resp.Sandbox.State)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_PUBLISHING, resp.Sandbox.Runtime.State)
	require.NotNil(t, resp.Sandbox.Checkpoint)
	require.Equal(t, fastpathv2.CheckpointPublishState_CHECKPOINT_PUBLISH_STATE_PUBLISHING, resp.Sandbox.Checkpoint.PublishState)
	require.Equal(t, "oci://registry.example/checkpoints/pub@sha256:aaa", resp.Sandbox.Checkpoint.ManifestRef)
	require.Equal(t, "sha256:aaa", resp.Sandbox.Checkpoint.ArtifactDigest)
	require.Equal(t, int64(4096), resp.Sandbox.Checkpoint.SizeBytes)
	require.Equal(t, "fastlet-a", resp.Sandbox.Checkpoint.FastletName)

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
	require.Equal(t, apiv1alpha2.SandboxStatePaused, persisted.Spec.State)
	require.Equal(t, apiv1alpha2.RuntimePublishing, persisted.Status.Runtime.State)
	require.Empty(t, persisted.Status.Placement.FastletName)
	require.Equal(t, int64(2), persisted.Status.DataPlane.RouteGeneration, "route generation must advance even when pausing right after CreateSandbox")
	envelope, envErr := assignment.AssignmentFromAnnotation(&persisted)
	require.NoError(t, envErr)
	require.Nil(t, envelope, "assignment annotation must be cleared before returning Publishing")
	require.NotNil(t, persisted.Status.Runtime.Checkpoint)
	require.Equal(t, apiv1alpha2.CheckpointPublishStatePublishing, persisted.Status.Runtime.Checkpoint.PublishState)
	require.NotEmpty(t, persisted.Status.Runtime.Checkpoint.RuntimeInstanceID)
	require.Equal(t, int64(1), persisted.Status.Runtime.Checkpoint.InstanceGeneration)
	require.Equal(t, int64(1), persisted.Status.Runtime.Checkpoint.AssignmentAttempt)
	require.True(t, persisted.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, "Publishing"))
	require.True(t, persisted.Status.HasCondition(apiv1alpha2.SandboxConditionSuspended, metav1.ConditionFalse, "CheckpointLocalPublishing"))

	fastlet.mu.Lock()
	require.Equal(t, 1, fastlet.deleteCalls, "source VM must be released synchronously")
	require.Empty(t, fastlet.deleteSnapReqs, "background Publishing checkpoint task must not be deleted")
	fastlet.mu.Unlock()

	// GetSandbox serves CRD projection for RuntimePublishing without hitting Fastlet.
	inspectBefore := fastlet.inspectCalls
	got, err := server.GetSandbox(context.Background(), &fastpathv2.GetSandboxRequest{
		Sandbox: expectedReference("sandbox-pub", "default"),
	})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_PUBLISHING, got.Sandbox.Runtime.State)
	require.Equal(t, fastpathv2.CheckpointPublishState_CHECKPOINT_PUBLISH_STATE_PUBLISHING, got.Sandbox.Checkpoint.PublishState)
	require.Equal(t, inspectBefore, fastlet.inspectCalls)

	// Replaying PauseSandbox while already RuntimePublishing is an idempotent fast-return.
	createCallsBefore := len(fastlet.snapshotSpecs)
	replayed, err := server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		RequestId: "pause-pub-2",
		Sandbox:   expectedReference("sandbox-pub", "default"),
	})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_PUBLISHING, replayed.Sandbox.Runtime.State)
	require.Equal(t, createCallsBefore, len(fastlet.snapshotSpecs), "idempotent replay must not re-invoke CreateSnapshot")
}

func TestPauseSandboxConcurrentAssignmentRelease(t *testing.T) {
	const name = "pause-race"
	resource := schema.GroupResource{Resource: "sandboxes"}
	stalePatch := apierrors.NewGenericServerResponse(http.StatusUnprocessableEntity, "patch", resource, name, "", 0, false)
	conflict := apierrors.NewConflict(resource, name, errors.New("stale version"))
	invalid := apierrors.NewInvalid(schema.GroupKind{Kind: "Sandbox"}, name, field.ErrorList{
		field.Invalid(field.NewPath("spec", "state"), "bad", "invalid state"),
	})
	for _, tc := range []struct {
		name     string
		patchErr error
		state    apiv1alpha2.RuntimeState
		want     codes.Code
	}{
		{"publishing after failed test", stalePatch, apiv1alpha2.RuntimePublishing, codes.OK},
		{"upload completed before conflict", conflict, apiv1alpha2.RuntimePaused, codes.OK},
		{"validation error", invalid, apiv1alpha2.RuntimePublishing, codes.Internal},
		{"unrelated error", apierrors.NewForbidden(resource, name, errors.New("denied")), apiv1alpha2.RuntimePublishing, codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			server, k8sClient, registry, fastlet := newV2Server(t)
			_, err := server.CreateSandbox(ctx, createRequest(name))
			require.NoError(t, err)
			// Separate processes do not share the in-memory FastPathPauseActive guard.
			controller := &reconciler.SandboxReconciler{
				Client:       k8sClient,
				Orchestrator: &orchestration.Orchestrator{Client: k8sClient, Registry: registry, FastletClient: fastlet},
			}
			var released *apiv1alpha2.Sandbox
			server.Orchestrator.Client = interceptor.NewClient(k8sClient.Client.(client.WithWatch), interceptor.Funcs{
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					if patch.Type() != types.JSONPatchType {
						return c.Patch(ctx, obj, patch, opts...)
					}
					// Let the controller win between the assignment read and its guarded removal.
					require.Nil(t, released)
					req := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(obj)}
					_, err := controller.Reconcile(ctx, req)
					require.NoError(t, err)
					if tc.state == apiv1alpha2.RuntimePaused {
						_, err = controller.Reconcile(ctx, req)
						require.NoError(t, err)
					}
					released = &apiv1alpha2.Sandbox{}
					require.NoError(t, c.Get(ctx, req.NamespacedName, released))
					require.Equal(t, tc.state, released.Status.Runtime.State)
					return tc.patchErr
				},
			})

			resp, err := server.PauseSandbox(ctx, &fastpathv2.PauseSandboxRequest{Sandbox: expectedReference(name, "default")})
			require.NotNil(t, released)
			require.Equal(t, tc.want, status.Code(err), "%v", err)
			if tc.want == codes.OK {
				require.Equal(t, server.sandboxInfoFromCRD(released), resp.Sandbox)
				require.Equal(t, released.Generation, resp.Generation)
			}
			var persisted apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Get(ctx, client.ObjectKeyFromObject(released), &persisted))
			require.Equal(t, released.ResourceVersion, persisted.ResourceVersion)
			require.Equal(t, 2, fastlet.deleteCalls, "one release per writer")
			if tc.state == apiv1alpha2.RuntimePublishing {
				require.Empty(t, fastlet.deleteSnapReqs)
			}
		})
	}
}

func TestRecoverConcurrentPauseRelease(t *testing.T) {
	origBackoff := pausePollBackoff
	pausePollBackoff = []time.Duration{time.Millisecond}
	defer func() { pausePollBackoff = origBackoff }()

	server, k8sClient, _, _ := newV2Server(t)
	paused := &apiv1alpha2.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: "pause", UID: "original"}}
	_, err := lifecycle.AcceptPause(paused, "pause-1", time.Now(), server.retentionConfig())
	require.NoError(t, err)
	paused.Annotations[assignment.AnnotationAssignment] = "original"
	paused.Status.Runtime.State = apiv1alpha2.RuntimePausing
	paused.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
		CheckpointID: "cp-1", PublishState: apiv1alpha2.CheckpointPublishStatePublishing,
	}
	nextPause := &apiv1alpha2.Sandbox{ObjectMeta: metav1.ObjectMeta{UID: paused.UID, ResourceVersion: "2"}}
	_, err = lifecycle.AcceptPause(nextPause, "pause-2", time.Now(), server.retentionConfig())
	require.NoError(t, err)
	released := paused.DeepCopy()
	delete(released.Annotations, assignment.AnnotationAssignment)
	released.Status.Runtime.State = apiv1alpha2.RuntimePublishing
	stalePatch := apierrors.NewGenericServerResponse(http.StatusUnprocessableEntity, "", schema.GroupResource{}, "", "", 0, false)
	for _, tc := range []struct {
		name   string
		change func(*apiv1alpha2.Sandbox)
		want   codes.Code
	}{
		{"recreated", func(s *apiv1alpha2.Sandbox) { s.UID = "replacement" }, codes.Aborted},
		{"deleting", func(s *apiv1alpha2.Sandbox) { now := metav1.Now(); s.DeletionTimestamp = &now }, codes.Aborted},
		{"resume intent", func(s *apiv1alpha2.Sandbox) { s.Spec.State = apiv1alpha2.SandboxStateRunning }, codes.Aborted},
		{"resuming", func(s *apiv1alpha2.Sandbox) { s.Status.Runtime.State = apiv1alpha2.RuntimeResuming }, codes.Aborted},
		{"new pause", func(s *apiv1alpha2.Sandbox) {
			s.Annotations[lifecycle.AnnotationPause] = nextPause.Annotations[lifecycle.AnnotationPause]
		}, codes.Aborted},
		{"new attempt", func(s *apiv1alpha2.Sandbox) { s.Status.Runtime.PauseAttempt++ }, codes.Aborted},
		{"reset", func(s *apiv1alpha2.Sandbox) { now := metav1.Now(); s.Spec.ResetRevision = &now }, codes.Aborted},
		{"expired", lifecycle.MarkPausedExpired, codes.Aborted},
		{"checkpoint missing", func(s *apiv1alpha2.Sandbox) { s.Status.Runtime.Checkpoint = nil }, codes.Aborted},
		{"checkpoint replaced", func(s *apiv1alpha2.Sandbox) { s.Status.Runtime.Checkpoint.CheckpointID = "cp-2" }, codes.Aborted},
		{"upload pending", func(s *apiv1alpha2.Sandbox) { s.Status.Runtime.State = apiv1alpha2.RuntimePaused }, codes.Aborted},
		{"stale placement UID", func(s *apiv1alpha2.Sandbox) { s.Status.Placement.FastletPodUID = "pod-a" }, codes.Aborted},
		{"placement active", func(s *apiv1alpha2.Sandbox) { s.Status.Placement.FastletName = "fastlet-a" }, codes.Aborted},
		{"reassigned", func(s *apiv1alpha2.Sandbox) { s.Annotations[assignment.AnnotationAssignment] = "new" }, codes.Aborted},
		{"assignment unchanged", func(s *apiv1alpha2.Sandbox) { s.Annotations[assignment.AnnotationAssignment] = "original" }, codes.Internal},
		{"release incomplete", func(s *apiv1alpha2.Sandbox) { s.Status.Runtime.State = apiv1alpha2.RuntimePausing }, codes.Aborted},
		{"benign spec update", func(s *apiv1alpha2.Sandbox) { s.Generation++ }, codes.OK},
		{"release between reads", func(s *apiv1alpha2.Sandbox) { s.Status.Runtime.State = apiv1alpha2.RuntimePausing }, codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := released.DeepCopy()
			tc.change(first)
			server.K8sClient = interceptor.NewClient(k8sClient.Client.(client.WithWatch), interceptor.Funcs{
				Get: func(_ context.Context, _ client.WithWatch, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
					first.DeepCopyInto(obj.(*apiv1alpha2.Sandbox))
					if tc.want == codes.OK && first.Status.Runtime.State == apiv1alpha2.RuntimePausing {
						first = released
					}
					return nil
				},
			})
			got, err := server.recoverConcurrentPauseRelease(context.Background(), paused, stalePatch)
			require.Equal(t, tc.want, status.Code(err), "%v", err)
			if tc.want == codes.OK {
				require.Equal(t, first, got)
			} else {
				require.Nil(t, got)
			}
		})
	}
}

func TestPauseSandboxPollsNonLocalCheckpointToPausedAndCleansTask(t *testing.T) {
	origBackoff := pausePollBackoff
	pausePollBackoff = []time.Duration{time.Millisecond}
	defer func() { pausePollBackoff = origBackoff }()

	server, k8sClient, _, fastlet := newV2Server(t)
	_, err := server.CreateSandbox(context.Background(), createRequest("sandbox-s3"))
	require.NoError(t, err)

	var observeCount atomic.Int32
	fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
		return &fastletapi.CreateSnapshotResponse{
			Disposition: fastletapi.CreateDispositionCreated,
			Snapshot: &fastletapi.SnapshotStatus{
				SnapshotID:      "snap-" + req.Identity.SnapshotUID,
				Phase:           fastletapi.SnapshotPhasePublishing,
				LocalConsumable: false,
			},
		}, nil
	}
	fastlet.inspectSnapFn = func(req *fastletapi.InspectSnapshotRequest) (*fastletapi.InspectSnapshotResponse, error) {
		if observeCount.Add(1) < 2 {
			return &fastletapi.InspectSnapshotResponse{
				Snapshot: &fastletapi.SnapshotStatus{
					SnapshotID:      "snap-" + req.Identity.SnapshotUID,
					Phase:           fastletapi.SnapshotPhasePublishing,
					LocalConsumable: false,
				},
			}, nil
		}
		return &fastletapi.InspectSnapshotResponse{
			Snapshot: &fastletapi.SnapshotStatus{
				SnapshotID:     "snap-" + req.Identity.SnapshotUID,
				Phase:          fastletapi.SnapshotPhaseSucceeded,
				ManifestRef:    "s3://bucket/publish/s3/manifest.json",
				ArtifactDigest: "sha256:s3digest",
				SizeBytes:      8192,
			},
		}, nil
	}

	resp, err := server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		Sandbox: expectedReference("sandbox-s3", "default"),
	})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_PAUSED, resp.Sandbox.Runtime.State)
	require.NotNil(t, resp.Sandbox.Checkpoint)
	require.Equal(t, fastpathv2.CheckpointPublishState_CHECKPOINT_PUBLISH_STATE_PUBLISHED, resp.Sandbox.Checkpoint.PublishState)
	require.Equal(t, "s3://bucket/publish/s3/manifest.json", resp.Sandbox.Checkpoint.ManifestRef)
	require.GreaterOrEqual(t, observeCount.Load(), int32(2))

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sandbox-s3"}, &persisted))
	require.Equal(t, apiv1alpha2.RuntimePaused, persisted.Status.Runtime.State)
	require.True(t, persisted.Status.HasCondition(apiv1alpha2.SandboxConditionSuspended, metav1.ConditionTrue, "CheckpointPublished"))
	fastlet.mu.Lock()
	require.Equal(t, 1, fastlet.deleteCalls)
	require.Len(t, fastlet.deleteSnapReqs, 1)
	require.False(t, fastlet.deleteSnapReqs[0].CancelPublishing)
	fastlet.mu.Unlock()
}

func TestPauseSandboxRollsBackSpecStateOnDeterministicPreReleaseRejections(t *testing.T) {
	cases := []struct {
		name         string
		createSnapFn func(*fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error)
		wantCode     codes.Code
		wantDeleted  int
	}{
		{
			name: "unsupported",
			createSnapFn: func(*fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
				return &fastletapi.CreateSnapshotResponse{Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects},
					&fastletapi.FastletError{Code: fastletapi.ErrorSnapshotUnsupported, Message: "container runtime does not support snapshots"}
			},
			wantCode: codes.Unimplemented,
		},
		{
			name: "conflict",
			createSnapFn: func(*fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
				return &fastletapi.CreateSnapshotResponse{Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects},
					&fastletapi.FastletError{Code: fastletapi.ErrorConflict, Message: "checkpoint conflict"}
			},
			wantCode: codes.Aborted,
		},
		{
			name: "insufficient-storage-local-failure",
			createSnapFn: func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
				return &fastletapi.CreateSnapshotResponse{
					Disposition: fastletapi.CreateDispositionCreated,
					Snapshot: &fastletapi.SnapshotStatus{
						SnapshotID: "snap-" + req.Identity.SnapshotUID,
						Phase:      fastletapi.SnapshotPhaseFailed,
						Reason:     "InsufficientStorage",
						Message:    "pinned cache budget exceeded",
					},
				}, nil
			},
			wantCode:    codes.ResourceExhausted,
			wantDeleted: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server, k8sClient, _, fastlet := newV2Server(t)
			name := "sandbox-" + tc.name
			_, err := server.CreateSandbox(context.Background(), createRequest(name))
			require.NoError(t, err)
			fastlet.createSnapFn = tc.createSnapFn

			_, err = server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
				Sandbox: expectedReference(name, "default"),
			})
			require.Equal(t, tc.wantCode, status.Code(err))

			var persisted apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: name}, &persisted))
			require.Equal(t, apiv1alpha2.SandboxStateRunning, persisted.Spec.State, "pre-release deterministic rejection must roll spec.state back to Running")
			require.Nil(t, persisted.Status.Runtime.Checkpoint)
			fastlet.mu.Lock()
			require.Zero(t, fastlet.deleteCalls, "source VM must remain alive on pre-release failure")
			require.Len(t, fastlet.deleteSnapReqs, tc.wantDeleted)
			fastlet.mu.Unlock()
		})
	}
}

func TestPauseSandboxRollbackRespectsGenerationFence(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	_, err := server.CreateSandbox(context.Background(), createRequest("sandbox-fenced"))
	require.NoError(t, err)
	key := types.NamespacedName{Namespace: "default", Name: "sandbox-fenced"}

	fastlet.createSnapFn = func(*fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
		// Simulate a concurrent spec update bumping Generation while CreateCheckpoint runs.
		var current apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &current))
		current.Generation++
		require.NoError(t, k8sClient.Update(context.Background(), &current))
		return &fastletapi.CreateSnapshotResponse{Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects},
			&fastletapi.FastletError{Code: fastletapi.ErrorSnapshotUnsupported, Message: "unsupported"}
	}

	_, err = server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		Sandbox: expectedReference("sandbox-fenced", "default"),
	})
	require.Equal(t, codes.Unimplemented, status.Code(err))

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
	require.Equal(t, apiv1alpha2.SandboxStatePaused, persisted.Spec.State, "generation-fenced rollback must skip when a newer generation exists")
}

func TestPauseSandboxContextCancellationHandsOffToReconciler(t *testing.T) {
	origBackoff := pausePollBackoff
	pausePollBackoff = []time.Duration{5 * time.Millisecond}
	defer func() { pausePollBackoff = origBackoff }()

	server, k8sClient, _, fastlet := newV2Server(t)
	_, err := server.CreateSandbox(context.Background(), createRequest("sandbox-timeout"))
	require.NoError(t, err)
	key := types.NamespacedName{Namespace: "default", Name: "sandbox-timeout"}

	fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
		return &fastletapi.CreateSnapshotResponse{
			Disposition: fastletapi.CreateDispositionCreated,
			Snapshot:    &fastletapi.SnapshotStatus{SnapshotID: "snap-" + req.Identity.SnapshotUID, Phase: fastletapi.SnapshotPhaseCreating},
		}, nil
	}
	fastlet.inspectSnapFn = func(req *fastletapi.InspectSnapshotRequest) (*fastletapi.InspectSnapshotResponse, error) {
		return &fastletapi.InspectSnapshotResponse{
			Snapshot: &fastletapi.SnapshotStatus{SnapshotID: "snap-" + req.Identity.SnapshotUID, Phase: fastletapi.SnapshotPhaseCreating},
		}, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err = server.PauseSandbox(ctx, &fastpathv2.PauseSandboxRequest{
		Sandbox: expectedReference("sandbox-timeout", "default"),
	})
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	require.False(t, server.Orchestrator.FastPathPauseActive(key), "FastPathPauseActive must be released so reconciler takes over")

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
	require.Equal(t, apiv1alpha2.SandboxStatePaused, persisted.Spec.State, "context timeout must preserve Paused intent for reconciler convergence")
}

func TestPauseSandboxRejectsNonReadyLiveRuntime(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	_, err := server.CreateSandbox(context.Background(), createRequest("sandbox-creating"))
	require.NoError(t, err)
	fastlet.inspectStatus = testObservedStatus("uid-sandbox-creating", "creating", 1, nil)

	_, err = server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		Sandbox: expectedReference("sandbox-creating", "default"),
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sandbox-creating"}, &persisted))
	require.NotEqual(t, apiv1alpha2.SandboxStatePaused, persisted.Spec.State)
}

func TestResumeSandboxPublishingPrecheckAndErrorMapping(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "pool-a"}, &pool))
	pool.Spec.InfraComponents = nil
	require.NoError(t, k8sClient.Update(context.Background(), &pool))

	registry := placement.NewInMemoryRegistry()
	server.Orchestrator.Registry = registry

	seedFastlet := func(name, podUID, poolName string, used, capacity int, runtimeReady, draining bool) {
		now := time.Now()
		params, err := server.Orchestrator.ResolveRuntime(context.Background(), &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "probe"},
			Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a"},
		})
		require.NoError(t, err)
		info := placement.FastletInfo{
			ID:                  placement.NewFastletID("default", name),
			Namespace:           "default",
			PoolName:            poolName,
			PodName:             name,
			PodUID:              podUID,
			PodIP:               "10.0.0.10",
			NodeName:            "node-" + name,
			RuntimeName:         params.RuntimeName,
			RuntimeProfileHash:  params.RuntimeProfileHash,
			ResourceProfileHash: params.ResourceProfileHash,
			InfraRevision:       params.InfraRevision,
			PodReady:            true,
			DrainRequested:      draining,
			PodObservedAt:       now,
		}
		registry.UpsertPod(info)
		seq := uint64(1)
		if existing, ok := registry.GetFastletByID(info.ID); ok && existing.PodUID == podUID {
			seq = existing.HeartbeatSequence + 1
		}
		require.NoError(t, registry.ApplyHeartbeat(info.ID, podUID, &fastletapi.HeartbeatResponse{
			FastletStatus: fastletapi.FastletStatus{
				FastletPodUID:       podUID,
				RuntimeReady:        runtimeReady,
				InfraReady:          true,
				Draining:            draining,
				RuntimeProfileHash:  params.RuntimeProfileHash,
				ResourceProfileHash: params.ResourceProfileHash,
				InfraRevision:       params.InfraRevision,
				Admission:           fastletapi.AdmissionStatus{Capacity: capacity, Used: used, Running: used},
			},
			Sequence: seq,
			Cache:    fastletapi.CacheSnapshot{Epoch: "boot-1", Revision: 1, Full: true, Complete: true},
		}, now))
	}

	// Publishing without checkpoint is rejected with FailedPrecondition.
	noCkpt := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "pub-no-ckpt", Namespace: "default", UID: types.UID("uid-no-ckpt")},
		Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused},
	}
	require.NoError(t, k8sClient.Create(context.Background(), noCkpt))
	require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "pub-no-ckpt"}, noCkpt))
	noCkpt.Status.Runtime = apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePublishing}
	require.NoError(t, k8sClient.Status().Update(context.Background(), noCkpt))
	_, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		Sandbox: expectedReference("pub-no-ckpt", "default"),
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))

	// Create a Publishing Sandbox pinned to fastlet-src/pod-src.
	pub := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "pub-sbx", Namespace: "default", UID: types.UID("uid-pub-sbx")},
		Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused},
	}
	require.NoError(t, k8sClient.Create(context.Background(), pub))
	key := types.NamespacedName{Namespace: "default", Name: "pub-sbx"}
	require.NoError(t, k8sClient.Get(context.Background(), key, pub))
	pub.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State: apiv1alpha2.RuntimePublishing,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:   "ckpt-pub-1",
			ManifestRef:    "oci://registry.example/ckpt@sha256:pub1",
			ArtifactDigest: "sha256:pub1",
			PublishState:   apiv1alpha2.CheckpointPublishStatePublishing,
			FastletName:    "fastlet-src",
			FastletPodUID:  "pod-src",
		},
	}
	require.NoError(t, k8sClient.Status().Update(context.Background(), pub))

	assertSpecStillPaused := func(t *testing.T) {
		t.Helper()
		var current apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &current))
		require.Equal(t, apiv1alpha2.SandboxStatePaused, current.Spec.State, "failed precheck must not mutate spec.state")
	}

	// 1. Gone -> FailedPrecondition.
	_, err = server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		Sandbox: expectedReference("pub-sbx", "default"),
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	assertSpecStillPaused(t)

	// 2. Incompatible (different pool) -> FailedPrecondition.
	seedFastlet("fastlet-src", "pod-src", "other-pool", 0, 10, true, false)
	_, err = server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		Sandbox: expectedReference("pub-sbx", "default"),
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	assertSpecStillPaused(t)

	// 3. NotReady (runtime not ready) -> Unavailable.
	seedFastlet("fastlet-src", "pod-src", "pool-a", 0, 10, false, false)
	_, err = server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		Sandbox: expectedReference("pub-sbx", "default"),
	})
	require.Equal(t, codes.Unavailable, status.Code(err))
	assertSpecStillPaused(t)

	// 4. Full -> ResourceExhausted.
	seedFastlet("fastlet-src", "pod-src", "pool-a", 10, 10, true, false)
	_, err = server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		Sandbox: expectedReference("pub-sbx", "default"),
	})
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	assertSpecStillPaused(t)

	// 5. Eligible (including a draining producing Fastlet with free capacity) -> restores synchronously to Ready and clears checkpoint.
	seedFastlet("fastlet-src", "pod-src", "pool-a", 2, 10, true, true)
	resp, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		Sandbox:              expectedReference("pub-sbx", "default"),
		ExpectedCheckpointId: "ckpt-pub-1",
	})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.SandboxState_SANDBOX_STATE_RUNNING, resp.Sandbox.State)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_READY, resp.Sandbox.Runtime.State)
	require.True(t, resp.Sandbox.Ready)
	require.Nil(t, resp.Sandbox.Checkpoint, "synchronous Ready resume must clear one-shot checkpoint")

	var current apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), key, &current))
	require.Equal(t, apiv1alpha2.SandboxStateRunning, current.Spec.State)
	require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
	require.Equal(t, "fastlet-src", current.Status.Placement.FastletName)
	require.Nil(t, current.Status.Runtime.Checkpoint)
	fastlet.mu.Lock()
	require.Len(t, fastlet.createRequests, 1)
	require.True(t, fastlet.createRequests[0].Sandbox.LocalOnly)
	require.Equal(t, fastletapi.CreateCompletionReady, fastlet.createRequests[0].Completion)
	require.NotNil(t, fastlet.createRequests[0].Sandbox.Restore)
	require.Equal(t, "sha256:pub1", fastlet.createRequests[0].Sandbox.Restore.ArtifactDigest)
	fastlet.mu.Unlock()

	// 6. Published checkpoint skips hard-affinity precheck even when original Fastlet is gone and falls back to another eligible Fastlet.
	seedFastlet("fastlet-other", "pod-other", "pool-a", 0, 10, true, false)
	published := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "paused-published", Namespace: "default", UID: types.UID("uid-paused-published")},
		Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused},
	}
	require.NoError(t, k8sClient.Create(context.Background(), published))
	pubKey := types.NamespacedName{Namespace: "default", Name: "paused-published"}
	require.NoError(t, k8sClient.Get(context.Background(), pubKey, published))
	published.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State: apiv1alpha2.RuntimePaused,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:   "ckpt-published",
			ManifestRef:    "oci://registry.example/ckpt@sha256:done",
			ArtifactDigest: "sha256:done",
			PublishState:   apiv1alpha2.CheckpointPublishStatePublished,
			FastletName:    "fastlet-deleted",
			FastletPodUID:  "pod-deleted",
		},
	}
	require.NoError(t, k8sClient.Status().Update(context.Background(), published))
	pubResp, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		Sandbox: expectedReference("paused-published", "default"),
	})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.SandboxState_SANDBOX_STATE_RUNNING, pubResp.Sandbox.State)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_READY, pubResp.Sandbox.Runtime.State)
	require.True(t, pubResp.Sandbox.Ready)
	require.Nil(t, pubResp.Sandbox.Checkpoint)

	var persistedPub apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), pubKey, &persistedPub))
	require.Equal(t, "fastlet-other", persistedPub.Status.Placement.FastletName)
}

func TestResumeSandboxReplayCannotCancelNewPauseDuringCapture(t *testing.T) {
	server, _, _, fastlet := newV2Server(t)
	_, err := server.CreateSandbox(t.Context(), createRequest("re-pause"))
	require.NoError(t, err)
	ref := expectedReference("re-pause", "default")
	fastlet.createSnapFn = succeededCheckpointFn("first")
	first, err := server.PauseSandbox(t.Context(), &fastpathv2.PauseSandboxRequest{Sandbox: ref})
	require.NoError(t, err)
	resume := &fastpathv2.ResumeSandboxRequest{
		RequestId:            "resume-first",
		Sandbox:              ref,
		ExpectedCheckpointId: first.Sandbox.GetCheckpoint().GetCheckpointId(),
	}
	require.NotEmpty(t, resume.ExpectedCheckpointId)
	_, err = server.ResumeSandbox(t.Context(), resume)
	require.NoError(t, err)

	// Replay after the new pause is accepted but before its checkpoint is recorded.
	var replayErr error
	fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
		_, replayErr = server.ResumeSandbox(t.Context(), resume)
		return succeededCheckpointFn("second")(req)
	}
	second, err := server.PauseSandbox(t.Context(), &fastpathv2.PauseSandboxRequest{Sandbox: ref})
	require.Equal(t, codes.Aborted, status.Code(replayErr), "second pause returned %v", err)
	require.NoError(t, err)
	require.Equal(t, fastpathv2.SandboxState_SANDBOX_STATE_PAUSED, second.Sandbox.State)
	require.Equal(t, "sha256:second", second.Sandbox.GetCheckpoint().GetArtifactDigest())
}

func TestResumeCommitRechecksExpectedCheckpoint(t *testing.T) {
	server, k8sClient, _, _ := newV2Server(t)
	current := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "pause-in-progress", Namespace: "default"},
		Spec:       apiv1alpha2.SandboxSpec{State: apiv1alpha2.SandboxStatePaused},
	}
	current.Status.Runtime.State = apiv1alpha2.RuntimeReady
	require.NoError(t, k8sClient.Create(t.Context(), current))

	// The initial read saw a matching checkpoint, but a new pause won the race to commit.
	initial := current.DeepCopy()
	initial.Status.Runtime.State = apiv1alpha2.RuntimePausing
	initial.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{CheckpointID: "previous"}
	_, err := server.commitResumeSandbox(t.Context(), initial, &fastpathv2.ResumeSandboxRequest{
		Sandbox:              expectedReference(initial.Name, initial.Namespace),
		ExpectedCheckpointId: "previous",
	})
	require.Equal(t, codes.Aborted, status.Code(err))

	var persisted apiv1alpha2.Sandbox
	key := types.NamespacedName{Namespace: current.Namespace, Name: current.Name}
	require.NoError(t, k8sClient.Get(t.Context(), key, &persisted))
	require.Equal(t, current.ResourceVersion, persisted.ResourceVersion)
}

func TestPauseSandboxAbortsWithoutReleasingVMOnConcurrentResume(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	created, err := server.CreateSandbox(context.Background(), createRequest("sandbox-cancel-pause"))
	require.NoError(t, err)
	key := types.NamespacedName{Namespace: "default", Name: "sandbox-cancel-pause"}

	fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
		// Simulate a concurrent ResumeSandbox canceling the pause before the
		// checkpoint is persisted.
		_, resumeErr := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
			Sandbox: &fastpathv2.SandboxReference{
				NamespacedName: &fastpathv2.NamespacedName{Namespace: "default", Name: "sandbox-cancel-pause"},
				ExpectedUid:    created.Sandbox.Identity.Uid,
			},
		})
		require.NoError(t, resumeErr)
		return &fastletapi.CreateSnapshotResponse{
			Disposition: fastletapi.CreateDispositionCreated,
			Snapshot: &fastletapi.SnapshotStatus{
				SnapshotID:      "snap-" + req.Identity.SnapshotUID,
				Phase:           fastletapi.SnapshotPhasePublishing,
				LocalConsumable: true,
				ManifestRef:     "oci://registry.example/checkpoints/canceled@sha256:ccc",
				ArtifactDigest:  "sha256:ccc",
				SizeBytes:       1024,
			},
		}, nil
	}

	_, err = server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		Sandbox: &fastpathv2.SandboxReference{
			NamespacedName: &fastpathv2.NamespacedName{Namespace: "default", Name: "sandbox-cancel-pause"},
			ExpectedUid:    created.Sandbox.Identity.Uid,
		},
	})
	require.Equal(t, codes.Aborted, status.Code(err))

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
	require.Equal(t, apiv1alpha2.SandboxStateRunning, persisted.Spec.State)
	require.Nil(t, persisted.Status.Runtime.Checkpoint, "canceled pause must not persist checkpoint")
	require.NotEqual(t, apiv1alpha2.RuntimePublishing, persisted.Status.Runtime.State)
	require.NotEqual(t, apiv1alpha2.RuntimePaused, persisted.Status.Runtime.State)

	fastlet.mu.Lock()
	require.Zero(t, fastlet.deleteCalls, "canceled pause must not release the live VM")
	require.Len(t, fastlet.deleteSnapReqs, 1)
	require.True(t, fastlet.deleteSnapReqs[0].CancelPublishing, "unused checkpoint task should be canceled best-effort")
	fastlet.mu.Unlock()
}

func TestPauseSandboxStatusWritesFenceOriginalUID(t *testing.T) {
	t.Run("recreated-during-checkpoint-capture", func(t *testing.T) {
		server, k8sClient, _, fastlet := newV2Server(t)
		created, err := server.CreateSandbox(context.Background(), createRequest("sandbox-recreated-capture"))
		require.NoError(t, err)
		key := types.NamespacedName{Namespace: "default", Name: "sandbox-recreated-capture"}

		fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
			// Delete and recreate the Sandbox under the same name with a new UID.
			var old apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Get(context.Background(), key, &old))
			old.Finalizers = nil
			require.NoError(t, k8sClient.Update(context.Background(), &old))
			require.NoError(t, k8sClient.Delete(context.Background(), &old))
			replacement := &apiv1alpha2.Sandbox{
				ObjectMeta: metav1.ObjectMeta{Name: "sandbox-recreated-capture", Namespace: "default", UID: types.UID("uid-replacement-1"), Generation: 1},
				Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused},
			}
			require.NoError(t, k8sClient.Create(context.Background(), replacement))
			return &fastletapi.CreateSnapshotResponse{
				Disposition: fastletapi.CreateDispositionCreated,
				Snapshot: &fastletapi.SnapshotStatus{
					SnapshotID:      "snap-" + req.Identity.SnapshotUID,
					Phase:           fastletapi.SnapshotPhasePublishing,
					LocalConsumable: true,
					ManifestRef:     "oci://registry.example/checkpoints/recreated@sha256:ddd",
					ArtifactDigest:  "sha256:ddd",
					SizeBytes:       1024,
				},
			}, nil
		}

		_, err = server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
			Sandbox: &fastpathv2.SandboxReference{
				NamespacedName: &fastpathv2.NamespacedName{Namespace: "default", Name: "sandbox-recreated-capture"},
				ExpectedUid:    created.Sandbox.Identity.Uid,
			},
		})
		require.Equal(t, codes.Aborted, status.Code(err))

		var replacement apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &replacement))
		require.Equal(t, types.UID("uid-replacement-1"), replacement.UID)
		require.Empty(t, replacement.Status.Runtime.State, "replacement Sandbox status must remain untouched")
		require.Nil(t, replacement.Status.Runtime.Checkpoint)
		fastlet.mu.Lock()
		require.Zero(t, fastlet.deleteCalls)
		fastlet.mu.Unlock()
	})

	t.Run("recreated-before-final-status-write", func(t *testing.T) {
		server, k8sClient, _, _ := newV2Server(t)
		original := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sandbox-recreated-final", Namespace: "default", UID: types.UID("uid-original-2"), Generation: 1},
			Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused},
		}
		replacement := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sandbox-recreated-final", Namespace: "default", UID: types.UID("uid-replacement-2"), Generation: 1},
			Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStateRunning},
		}
		require.NoError(t, k8sClient.Create(context.Background(), replacement))

		_, err := server.finalizeFastPathPausedStatus(context.Background(), server.Orchestrator, original, original.UID, &apiv1alpha2.CheckpointStatus{CheckpointID: "ckpt-1"}, apiv1alpha2.CheckpointPublishStatePublishing)
		require.Equal(t, codes.Aborted, status.Code(err))

		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sandbox-recreated-final"}, &persisted))
		require.Equal(t, types.UID("uid-replacement-2"), persisted.UID)
		require.Empty(t, persisted.Status.Runtime.State, "UID-fenced status patch must not overwrite replacement Sandbox")
	})

	t.Run("concurrent-reset-before-final-status-write-aborts-and-cancels-upload", func(t *testing.T) {
		server, k8sClient, _, fastlet := newV2Server(t)
		sbx := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sandbox-reset-final", Namespace: "default", UID: types.UID("uid-reset-final"), Generation: 2},
			Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused},
		}
		require.NoError(t, k8sClient.Create(context.Background(), sbx))
		key := types.NamespacedName{Namespace: "default", Name: "sandbox-reset-final"}
		require.NoError(t, k8sClient.Get(context.Background(), key, sbx))
		// Simulate reconcileReset having cleared the checkpoint and transitioned to RuntimePending.
		sbx.Status.Runtime = apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePending, Generation: 2}
		require.NoError(t, k8sClient.Status().Update(context.Background(), sbx))

		checkpoint := &apiv1alpha2.CheckpointStatus{
			CheckpointID:       "ckpt-reset",
			FastletName:        "fastlet-a",
			FastletPodUID:      "pod-a",
			PublishState:       apiv1alpha2.CheckpointPublishStatePublishing,
			RuntimeInstanceID:  "runtime-reset",
			InstanceGeneration: 1,
			AssignmentAttempt:  1,
		}
		_, err := server.finalizeFastPathPausedStatus(context.Background(), server.Orchestrator, sbx, sbx.UID, checkpoint, apiv1alpha2.CheckpointPublishStatePublishing)
		require.Equal(t, codes.Aborted, status.Code(err))

		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
		require.Equal(t, apiv1alpha2.RuntimePending, persisted.Status.Runtime.State, "concurrent reset state must not be overwritten to Publishing/Paused")
		require.Nil(t, persisted.Status.Runtime.Checkpoint)
		fastlet.mu.Lock()
		require.Len(t, fastlet.deleteSnapReqs, 1)
		require.True(t, fastlet.deleteSnapReqs[0].CancelPublishing)
		require.Equal(t, "ckpt-reset", fastlet.deleteSnapReqs[0].Identity.SnapshotUID)
		fastlet.mu.Unlock()
	})

	t.Run("deleted-during-checkpoint-capture-returns-notfound-and-cancels-upload", func(t *testing.T) {
		server, k8sClient, _, fastlet := newV2Server(t)
		created, err := server.CreateSandbox(context.Background(), createRequest("sandbox-deleted-capture"))
		require.NoError(t, err)
		key := types.NamespacedName{Namespace: "default", Name: "sandbox-deleted-capture"}

		fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
			var old apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Get(context.Background(), key, &old))
			old.Finalizers = nil
			require.NoError(t, k8sClient.Update(context.Background(), &old))
			require.NoError(t, k8sClient.Delete(context.Background(), &old))
			return &fastletapi.CreateSnapshotResponse{
				Disposition: fastletapi.CreateDispositionCreated,
				Snapshot: &fastletapi.SnapshotStatus{
					SnapshotID:      "snap-" + req.Identity.SnapshotUID,
					Phase:           fastletapi.SnapshotPhasePublishing,
					LocalConsumable: true,
					ManifestRef:     "oci://registry.example/checkpoints/del@sha256:del",
					ArtifactDigest:  "sha256:del",
					SizeBytes:       1024,
				},
			}, nil
		}

		_, err = server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
			Sandbox: &fastpathv2.SandboxReference{
				NamespacedName: &fastpathv2.NamespacedName{Namespace: "default", Name: "sandbox-deleted-capture"},
				ExpectedUid:    created.Sandbox.Identity.Uid,
			},
		})
		require.Equal(t, codes.NotFound, status.Code(err))
		fastlet.mu.Lock()
		require.Len(t, fastlet.deleteSnapReqs, 1)
		require.True(t, fastlet.deleteSnapReqs[0].CancelPublishing, "API NotFound during checkpoint persist must cancel the orphaned upload")
		fastlet.mu.Unlock()
	})
}

func TestPauseSandboxServerSideTimeoutHandsOffToReconciler(t *testing.T) {
	origTimeout := defaultFastPathPauseTimeout
	origBackoff := pausePollBackoff
	defaultFastPathPauseTimeout = 20 * time.Millisecond
	pausePollBackoff = []time.Duration{5 * time.Millisecond}
	defer func() {
		defaultFastPathPauseTimeout = origTimeout
		pausePollBackoff = origBackoff
	}()

	server, k8sClient, _, fastlet := newV2Server(t)
	_, err := server.CreateSandbox(context.Background(), createRequest("sandbox-server-cap"))
	require.NoError(t, err)
	key := types.NamespacedName{Namespace: "default", Name: "sandbox-server-cap"}

	fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
		return &fastletapi.CreateSnapshotResponse{
			Disposition: fastletapi.CreateDispositionCreated,
			Snapshot:    &fastletapi.SnapshotStatus{SnapshotID: "snap-" + req.Identity.SnapshotUID, Phase: fastletapi.SnapshotPhasePublishing, LocalConsumable: false},
		}, nil
	}
	fastlet.inspectSnapFn = func(req *fastletapi.InspectSnapshotRequest) (*fastletapi.InspectSnapshotResponse, error) {
		return &fastletapi.InspectSnapshotResponse{
			Snapshot: &fastletapi.SnapshotStatus{SnapshotID: "snap-" + req.Identity.SnapshotUID, Phase: fastletapi.SnapshotPhasePublishing, LocalConsumable: false},
		}, nil
	}

	// Deadline-less caller must still be bounded by defaultFastPathPauseTimeout.
	_, err = server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		Sandbox: expectedReference("sandbox-server-cap", "default"),
	})
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	require.False(t, server.Orchestrator.FastPathPauseActive(key))
	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
	require.Equal(t, apiv1alpha2.SandboxStatePaused, persisted.Spec.State)
}

func TestPauseSandboxAllowsBenignConcurrentSpecUpdateWhileStillPaused(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	_, err := server.CreateSandbox(context.Background(), createRequest("sandbox-benign-update"))
	require.NoError(t, err)
	key := types.NamespacedName{Namespace: "default", Name: "sandbox-benign-update"}

	fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
		// Simulate a concurrent UpdateSandbox extending expireTime while spec.state remains Paused.
		var current apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &current))
		later := metav1.NewTime(time.Now().Add(time.Hour))
		current.Spec.ExpireTime = &later
		current.Generation++
		require.NoError(t, k8sClient.Update(context.Background(), &current))
		return &fastletapi.CreateSnapshotResponse{
			Disposition: fastletapi.CreateDispositionCreated,
			Snapshot: &fastletapi.SnapshotStatus{
				SnapshotID:      "snap-" + req.Identity.SnapshotUID,
				Phase:           fastletapi.SnapshotPhasePublishing,
				LocalConsumable: true,
				ManifestRef:     "oci://registry.example/checkpoints/benign@sha256:eee",
				ArtifactDigest:  "sha256:eee",
				SizeBytes:       1024,
			},
		}, nil
	}

	resp, err := server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		Sandbox: expectedReference("sandbox-benign-update", "default"),
	})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_PUBLISHING, resp.Sandbox.Runtime.State)
	require.NotNil(t, resp.Sandbox.Checkpoint)
}

func TestResumeSandboxRejectsTerminalStates(t *testing.T) {
	for _, state := range []apiv1alpha2.RuntimeState{apiv1alpha2.RuntimeFailed, apiv1alpha2.RuntimeStopped, apiv1alpha2.RuntimeStopping} {
		t.Run(string(state), func(t *testing.T) {
			server, k8sClient, _, _ := newV2Server(t)
			name := "terminal-" + string(state)
			sbx := &apiv1alpha2.Sandbox{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID("uid-" + name)},
				Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused},
			}
			require.NoError(t, k8sClient.Create(context.Background(), sbx))
			key := types.NamespacedName{Namespace: "default", Name: name}
			require.NoError(t, k8sClient.Get(context.Background(), key, sbx))
			sbx.Status.Runtime = apiv1alpha2.RuntimeStatus{State: state}
			require.NoError(t, k8sClient.Status().Update(context.Background(), sbx))

			_, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
				Sandbox: expectedReference(name, "default"),
			})
			require.Equal(t, codes.FailedPrecondition, status.Code(err))
			require.Contains(t, err.Error(), "resetRevision")

			var persisted apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
			require.Equal(t, apiv1alpha2.SandboxStatePaused, persisted.Spec.State)
		})
	}
}

func TestWaitFastPathRuntimeDeletedAndGrpcResumeAffinityErrorMappings(t *testing.T) {
	t.Run("grpc-resume-affinity-error-mappings", func(t *testing.T) {
		require.Equal(t, codes.ResourceExhausted, status.Code(grpcResumeAffinityError(orchestration.ErrNoCandidate)))
		require.Equal(t, codes.InvalidArgument, status.Code(grpcResumeAffinityError(&orchestration.SandboxResourceResolutionError{
			Reason: orchestration.ReasonInvalidSandboxResources, Err: errors.New("bad limits"),
		})))
		require.Equal(t, codes.FailedPrecondition, status.Code(grpcResumeAffinityError(errors.New("generic"))))
	})

	t.Run("wait-runtime-deleted-unavailable-fastlet", func(t *testing.T) {
		server, _, registry, _ := newV2Server(t)
		_, err := server.CreateSandbox(context.Background(), createRequest("sandbox-unavail-del"))
		require.NoError(t, err)
		var sbx apiv1alpha2.Sandbox
		require.NoError(t, server.K8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sandbox-unavail-del"}, &sbx))
		delete(registry.fastlets, placement.NewFastletID("default", "fastlet-a"))

		err = waitFastPathRuntimeDeleted(context.Background(), server.Orchestrator, &sbx)
		require.Equal(t, codes.Unavailable, status.Code(err))
	})
}

func TestPauseSandboxGenerationFencedIdempotentReplay(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	_, err := server.CreateSandbox(context.Background(), createRequest("sbx-pause-fence"))
	require.NoError(t, err)

	key := types.NamespacedName{Namespace: "default", Name: "sbx-pause-fence"}
	var sbx apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), key, &sbx))
	sbx.Generation = 5
	require.NoError(t, k8sClient.Update(context.Background(), &sbx))
	require.NoError(t, k8sClient.Get(context.Background(), key, &sbx))
	sbx.Status.Runtime.State = apiv1alpha2.RuntimeReady
	require.NoError(t, k8sClient.Status().Update(context.Background(), &sbx))

	fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
		return &fastletapi.CreateSnapshotResponse{
			Disposition: fastletapi.CreateDispositionCreated,
			Snapshot: &fastletapi.SnapshotStatus{
				SnapshotID:      "snap-fence",
				Phase:           fastletapi.SnapshotPhasePublishing,
				LocalConsumable: true,
				ManifestRef:     "oci://registry.example/ckpt@sha256:fence1",
				ArtifactDigest:  "fence1",
				SizeBytes:       1024,
			},
		}, nil
	}

	resp, err := server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		RequestId:          "req-pause-1",
		Sandbox:            expectedReference("sbx-pause-fence", "default"),
		ExpectedGeneration: 5,
	})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_PUBLISHING, resp.Sandbox.Runtime.State)

	// Simulate Kubernetes API server bumping metadata.generation from 5 -> 6 on spec.state=Paused.
	require.NoError(t, k8sClient.Get(context.Background(), key, &sbx))
	require.NotEmpty(t, sbx.Annotations[assignment.AnnotationPauseFence])
	sbx.Generation = 6
	require.NoError(t, k8sClient.Update(context.Background(), &sbx))

	// Replay with same request_id and original expected_generation=5 succeeds idempotently.
	replay, err := server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		RequestId:          "req-pause-1",
		Sandbox:            expectedReference("sbx-pause-fence", "default"),
		ExpectedGeneration: 5,
	})
	require.NoError(t, err)
	require.Equal(t, int64(6), replay.Generation)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_PUBLISHING, replay.Sandbox.Runtime.State)

	// Different request_id or omitted request_id with expected_generation=5 must fail closed with Aborted.
	_, err = server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		RequestId:          "req-pause-2",
		Sandbox:            expectedReference("sbx-pause-fence", "default"),
		ExpectedGeneration: 5,
	})
	require.Equal(t, codes.Aborted, status.Code(err))

	_, err = server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		Sandbox:            expectedReference("sbx-pause-fence", "default"),
		ExpectedGeneration: 5,
	})
	require.Equal(t, codes.Aborted, status.Code(err))

	// A subsequent spec edit bumping generation to 7 invalidates replay of generation 5.
	require.NoError(t, k8sClient.Get(context.Background(), key, &sbx))
	sbx.Generation = 7
	require.NoError(t, k8sClient.Update(context.Background(), &sbx))
	_, err = server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		RequestId:          "req-pause-1",
		Sandbox:            expectedReference("sbx-pause-fence", "default"),
		ExpectedGeneration: 5,
	})
	require.Equal(t, codes.Aborted, status.Code(err))

	// ResumeSandbox clears AnnotationPauseFence.
	require.NoError(t, k8sClient.Get(context.Background(), key, &sbx))
	sbx.Status.Runtime.Checkpoint.PublishState = apiv1alpha2.CheckpointPublishStatePublished
	require.NoError(t, k8sClient.Status().Update(context.Background(), &sbx))
	_, err = server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		RequestId:          "req-resume-1",
		Sandbox:            expectedReference("sbx-pause-fence", "default"),
		ExpectedGeneration: 7,
	})
	require.NoError(t, err)
	require.NoError(t, k8sClient.Get(context.Background(), key, &sbx))
	require.Empty(t, sbx.Annotations[assignment.AnnotationPauseFence])
}

func TestPauseSandboxFailedWaiterFencesCleanupAgainstCommittedCheckpoint(t *testing.T) {
	t.Run("abandoned_failure_rolls_back_then_cancels_checkpoint_with_recovery", func(t *testing.T) {
		server, k8sClient, _, fastlet := newV2Server(t)
		_, err := server.CreateSandbox(context.Background(), createRequest("sbx-fail-abandon"))
		require.NoError(t, err)
		key := types.NamespacedName{Namespace: "default", Name: "sbx-fail-abandon"}

		fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
			return &fastletapi.CreateSnapshotResponse{
				Disposition: fastletapi.CreateDispositionCreated,
				Snapshot: &fastletapi.SnapshotStatus{
					SnapshotID: "snap-" + req.Identity.SnapshotUID,
					Phase:      fastletapi.SnapshotPhaseFailed,
					Message:    "pack failed",
				},
			}, nil
		}

		_, err = server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
			Sandbox: expectedReference("sbx-fail-abandon", "default"),
		})
		require.Equal(t, codes.Internal, status.Code(err))

		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
		require.Equal(t, apiv1alpha2.SandboxStateRunning, persisted.Spec.State)

		fastlet.mu.Lock()
		require.Len(t, fastlet.deleteSnapReqs, 1)
		require.True(t, fastlet.deleteSnapReqs[0].CancelPublishing, "abandoned failed pause must pass CancelPublishing=true to recover paused source VM")
		fastlet.mu.Unlock()
	})

	t.Run("committed_checkpoint_skips_delete_and_thaw_on_concurrent_failed_waiter", func(t *testing.T) {
		server, k8sClient, _, fastlet := newV2Server(t)
		_, err := server.CreateSandbox(context.Background(), createRequest("sbx-fail-committed"))
		require.NoError(t, err)
		key := types.NamespacedName{Namespace: "default", Name: "sbx-fail-committed"}

		fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
			// Simulate concurrent waiter W1 committing Status.Runtime.Checkpoint
			// before W2 observes the background upload failing.
			var current apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Get(context.Background(), key, &current))
			now := metav1.Now()
			current.Status.Runtime.State = apiv1alpha2.RuntimePausing
			current.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
				CheckpointID:   req.Identity.SnapshotUID,
				ManifestRef:    "oci://registry.example/checkpoints/committed@sha256:aaa",
				ArtifactDigest: "sha256:aaa",
				PausedAt:       &now,
				PublishState:   apiv1alpha2.CheckpointPublishStatePublishing,
			}
			require.NoError(t, k8sClient.Status().Update(context.Background(), &current))

			return &fastletapi.CreateSnapshotResponse{
				Disposition: fastletapi.CreateDispositionExisting,
				Snapshot: &fastletapi.SnapshotStatus{
					SnapshotID: "snap-" + req.Identity.SnapshotUID,
					Phase:      fastletapi.SnapshotPhaseFailed,
					Message:    "background upload failed after W1 committed handoff",
				},
			}, nil
		}

		_, err = server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
			Sandbox: expectedReference("sbx-fail-committed", "default"),
		})
		require.Equal(t, codes.Internal, status.Code(err))

		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
		require.Equal(t, apiv1alpha2.SandboxStatePaused, persisted.Spec.State, "committed checkpoint must not roll back spec.state")
		require.NotNil(t, persisted.Status.Runtime.Checkpoint)

		fastlet.mu.Lock()
		require.Empty(t, fastlet.deleteSnapReqs, "failed waiter must not delete or thaw an already-committed checkpoint")
		fastlet.mu.Unlock()
	})

	t.Run("fenced_out_when_controller_retry_pause_advances_pause_attempt", func(t *testing.T) {
		server, k8sClient, _, fastlet := newV2Server(t)
		_, err := server.CreateSandbox(context.Background(), createRequest("sbx-pause-attempt-fence"))
		require.NoError(t, err)
		key := types.NamespacedName{Namespace: "default", Name: "sbx-pause-attempt-fence"}

		fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
			// Simulate Controller retryPause committing PauseAttempt abandonment
			// before FastPath persists Status.Runtime.Checkpoint.
			var current apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Get(context.Background(), key, &current))
			current.Status.Runtime.PauseAttempt = 2
			require.NoError(t, k8sClient.Status().Update(context.Background(), &current))

			return &fastletapi.CreateSnapshotResponse{
				Disposition: fastletapi.CreateDispositionCreated,
				Snapshot: &fastletapi.SnapshotStatus{
					SnapshotID:      "snap-" + req.Identity.SnapshotUID,
					Phase:           fastletapi.SnapshotPhasePublishing,
					LocalConsumable: true,
					ManifestRef:     "oci://registry.example/checkpoints/abandoned@sha256:eee",
					ArtifactDigest:  "sha256:eee",
					SizeBytes:       1024,
				},
			}, nil
		}

		_, err = server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
			Sandbox: expectedReference("sbx-pause-attempt-fence", "default"),
		})
		require.Equal(t, codes.Aborted, status.Code(err))

		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
		require.Nil(t, persisted.Status.Runtime.Checkpoint, "abandoned PauseAttempt must prevent committing old checkpoint")
		fastlet.mu.Lock()
		require.Zero(t, fastlet.deleteCalls)
		require.Len(t, fastlet.deleteSnapReqs, 1)
		require.True(t, fastlet.deleteSnapReqs[0].CancelPublishing)
		fastlet.mu.Unlock()
	})

	t.Run("rollback_advances_pause_attempt_before_thaw_preventing_aba_commit", func(t *testing.T) {
		server, k8sClient, _, fastlet := newV2Server(t)
		_, err := server.CreateSandbox(context.Background(), createRequest("sbx-fp-aba"))
		require.NoError(t, err)
		key := types.NamespacedName{Namespace: "default", Name: "sbx-fp-aba"}

		var (
			waiterAStale       *apiv1alpha2.Sandbox
			waiterACheckpoint  string
			pauseAttemptAtThaw int64
		)
		fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
			var cur apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Get(context.Background(), key, &cur))
			waiterAStale = cur.DeepCopy()
			waiterACheckpoint = req.Identity.SnapshotUID
			return &fastletapi.CreateSnapshotResponse{
				Disposition: fastletapi.CreateDispositionCreated,
				Snapshot: &fastletapi.SnapshotStatus{
					SnapshotID: "snap-aba-fail",
					Phase:      fastletapi.SnapshotPhaseFailed,
					Message:    "upload failed",
				},
			}, nil
		}
		fastlet.deleteSnapFn = func(_ *fastletapi.DeleteSnapshotRequest) error {
			var cur apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Get(context.Background(), key, &cur))
			pauseAttemptAtThaw = cur.Status.Runtime.PauseAttempt
			return nil
		}

		_, err = server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
			Sandbox: expectedReference("sbx-fp-aba", "default"),
		})
		require.Equal(t, codes.Internal, status.Code(err))
		require.GreaterOrEqual(t, pauseAttemptAtThaw, int64(2), "rollbackPauseState must advance PauseAttempt BEFORE authorizing Fastlet thaw")

		// Simulate ABA: client immediately re-pauses (spec.state = Paused), then
		// stalled Waiter A from PauseAttempt=0 tries to persist its old checkpoint.
		var repaused apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &repaused))
		repaused.Spec.State = apiv1alpha2.SandboxStatePaused
		repaused.Generation++
		require.NoError(t, k8sClient.Update(context.Background(), &repaused))

		orch, orchErr := server.orchestrator()
		require.NoError(t, orchErr)
		_, err = server.persistFastPathPauseCheckpoint(
			context.Background(),
			orch,
			waiterAStale,
			waiterACheckpoint,
			&fastletapi.SnapshotStatus{
				SnapshotID:      "snap-aba-stale",
				Phase:           fastletapi.SnapshotPhasePublishing,
				LocalConsumable: true,
				ManifestRef:     "oci://registry.example/checkpoints/stale@sha256:fff",
				ArtifactDigest:  "sha256:fff",
				SizeBytes:       1024,
			},
			apiv1alpha2.CheckpointPublishStatePublishing,
		)
		require.Equal(t, codes.Aborted, status.Code(err), "stalled waiter from pre-rollback PauseAttempt must be rejected across ABA re-pause")

		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
		require.Nil(t, persisted.Status.Runtime.Checkpoint)
	})

	t.Run("superseded_error_advances_pause_attempt_before_thaw", func(t *testing.T) {
		server, k8sClient, _, fastlet := newV2Server(t)
		_, err := server.CreateSandbox(context.Background(), createRequest("sbx-fp-superseded-fence"))
		require.NoError(t, err)
		key := types.NamespacedName{Namespace: "default", Name: "sbx-fp-superseded-fence"}

		var pauseAttemptAtThaw int64
		fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
			// Simulate concurrent Resume flipping spec.state=Running without bumping PauseAttempt.
			var cur apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Get(context.Background(), key, &cur))
			cur.Spec.State = apiv1alpha2.SandboxStateRunning
			cur.Generation++
			require.NoError(t, k8sClient.Update(context.Background(), &cur))
			return &fastletapi.CreateSnapshotResponse{
				Disposition: fastletapi.CreateDispositionCreated,
				Snapshot: &fastletapi.SnapshotStatus{
					SnapshotID:      "snap-" + req.Identity.SnapshotUID,
					Phase:           fastletapi.SnapshotPhasePublishing,
					LocalConsumable: true,
					ManifestRef:     "oci://registry.example/checkpoints/sup@sha256:111",
					ArtifactDigest:  "sha256:111",
					SizeBytes:       1024,
				},
			}, nil
		}
		fastlet.deleteSnapFn = func(_ *fastletapi.DeleteSnapshotRequest) error {
			var cur apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Get(context.Background(), key, &cur))
			pauseAttemptAtThaw = cur.Status.Runtime.PauseAttempt
			return nil
		}

		_, err = server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
			Sandbox: expectedReference("sbx-fp-superseded-fence", "default"),
		})
		require.Equal(t, codes.Aborted, status.Code(err))
		require.GreaterOrEqual(t, pauseAttemptAtThaw, int64(2), "errPauseSuperseded cleanup must advance PauseAttempt BEFORE thawing source VM")
	})
}

func TestPauseSandboxFastReleaseSkipsRuntimeGonePolling(t *testing.T) {
	t.Run("skips_inspect_and_heartbeat_in_resource_aware_mode", func(t *testing.T) {
		server, k8sClient, registry, fastlet := newV2Server(t)
		_, err := server.CreateSandbox(context.Background(), createRequest("sbx-fp-fast-release"))
		require.NoError(t, err)

		var inspectsAtDelete int
		fastlet.deleteFn = func(req *fastletapi.DeleteSandboxRequest) (*fastletapi.DeleteSandboxResponse, error) {
			fastlet.mu.Lock()
			inspectsAtDelete = fastlet.inspectCalls
			fastlet.mu.Unlock()
			return &fastletapi.DeleteSandboxResponse{
				RuntimeReleased: true,
				Admission: fastletapi.AdmissionStatus{
					Capacity: 4,
					Used:     0,
					Resources: &fastletapi.ResourceAdmissionStatus{
						Epoch:     "epoch-1",
						Revision:  7,
						State:     fastletapi.AdmissionStateOpen,
						Committed: fastletapi.SandboxResourceVector{CPU: "0", Memory: "0"},
					},
				},
			}, nil
		}

		paused, err := server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
			Sandbox: expectedReference("sbx-fp-fast-release", "default"),
		})
		require.NoError(t, err)
		require.Equal(t, fastpathv2.SandboxState_SANDBOX_STATE_PAUSED, paused.Sandbox.State)
		require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_PUBLISHING, paused.Sandbox.Runtime.State)

		fastlet.mu.Lock()
		require.Len(t, fastlet.deleteReqs, 1)
		require.True(t, fastlet.deleteReqs[0].ReleasePaused)
		require.Equal(t, inspectsAtDelete, fastlet.inspectCalls, "RuntimeReleased=true must skip RuntimeGone InspectSandbox polling")
		require.Equal(t, 0, fastlet.heartbeatCalls, "ResourceAware admission feedback must skip extra Heartbeat RPC")
		fastlet.mu.Unlock()

		registry.mu.Lock()
		var sawAdmissionFeedback bool
		for _, fb := range registry.feedback {
			if fb.feedback.Admission != nil && fb.feedback.Admission.Resources != nil && fb.feedback.Admission.Resources.Revision == 7 {
				sawAdmissionFeedback = true
			}
		}
		registry.mu.Unlock()
		require.True(t, sawAdmissionFeedback, "scheduler registry must receive admission feedback from DeleteSandboxResponse")

		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sbx-fp-fast-release"}, &persisted))
		require.Equal(t, apiv1alpha2.RuntimePublishing, persisted.Status.Runtime.State)
	})

	t.Run("falls_back_to_runtime_gone_polling_when_not_released", func(t *testing.T) {
		server, _, _, fastlet := newV2Server(t)
		_, err := server.CreateSandbox(context.Background(), createRequest("sbx-fp-legacy-release"))
		require.NoError(t, err)

		var inspectsAtDelete int
		fastlet.deleteFn = func(*fastletapi.DeleteSandboxRequest) (*fastletapi.DeleteSandboxResponse, error) {
			fastlet.mu.Lock()
			inspectsAtDelete = fastlet.inspectCalls
			fastlet.mu.Unlock()
			return &fastletapi.DeleteSandboxResponse{RuntimeReleased: false}, nil
		}

		paused, err := server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
			Sandbox: expectedReference("sbx-fp-legacy-release", "default"),
		})
		require.NoError(t, err)
		require.Equal(t, fastpathv2.SandboxState_SANDBOX_STATE_PAUSED, paused.Sandbox.State)
		require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_PUBLISHING, paused.Sandbox.Runtime.State)

		fastlet.mu.Lock()
		require.Len(t, fastlet.deleteReqs, 1)
		require.True(t, fastlet.deleteReqs[0].ReleasePaused)
		require.Greater(t, fastlet.inspectCalls, inspectsAtDelete, "RuntimeReleased=false must fall back to RuntimeGone polling")
		fastlet.mu.Unlock()
	})
}

func TestResumeSandboxSyncPublishingWarmRestoreAndUploadCancel(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	created, err := server.CreateSandbox(context.Background(), createRequest("sbx-sync-resume"))
	require.NoError(t, err)
	key := types.NamespacedName{Namespace: "default", Name: "sbx-sync-resume"}

	fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
		return &fastletapi.CreateSnapshotResponse{
			Disposition: fastletapi.CreateDispositionCreated,
			Snapshot: &fastletapi.SnapshotStatus{
				SnapshotID:      "snap-" + req.Identity.SnapshotUID,
				Phase:           fastletapi.SnapshotPhasePublishing,
				LocalConsumable: true,
				ManifestRef:     "oci://registry.example/checkpoints/warm@sha256:warm1",
				ArtifactDigest:  "sha256:warm1",
				SizeBytes:       4096,
			},
		}, nil
	}
	paused, err := server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		RequestId: "pause-warm-1",
		Sandbox:   &fastpathv2.SandboxReference{NamespacedName: &fastpathv2.NamespacedName{Namespace: "default", Name: "sbx-sync-resume"}, ExpectedUid: created.Sandbox.Identity.Uid},
	})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_PUBLISHING, paused.Sandbox.Runtime.State)
	ckptID := paused.Sandbox.Checkpoint.CheckpointId

	var (
		resumeActiveDuringRestore atomic.Bool
		persistedBeforeRestore    *apiv1alpha2.Sandbox
	)
	fastlet.beforeCreate = func(req *fastletapi.CreateSandboxRequest) {
		resumeActiveDuringRestore.Store(server.Orchestrator.FastPathResumeActive(key))
		var cur apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &cur))
		persistedBeforeRestore = cur.DeepCopy()
	}

	resumed, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		RequestId:            "resume-warm-1",
		Sandbox:              &fastpathv2.SandboxReference{NamespacedName: &fastpathv2.NamespacedName{Namespace: "default", Name: "sbx-sync-resume"}, ExpectedUid: created.Sandbox.Identity.Uid},
		ExpectedCheckpointId: ckptID,
	})
	require.NoError(t, err)
	require.True(t, resumeActiveDuringRestore.Load(), "BeginFastPathResume must be active during Fastlet restore")
	require.False(t, server.Orchestrator.FastPathResumeActive(key), "BeginFastPathResume must be released on return")

	// Atomic commit happened BEFORE Fastlet CreateSandbox was invoked.
	require.NotNil(t, persistedBeforeRestore)
	require.Equal(t, apiv1alpha2.SandboxStateRunning, persistedBeforeRestore.Spec.State)
	require.Contains(t, persistedBeforeRestore.Finalizers, assignment.CleanupFinalizer)
	committedEnv, err := assignment.AssignmentFromAnnotation(persistedBeforeRestore)
	require.NoError(t, err)
	require.NotNil(t, committedEnv)
	require.Equal(t, int64(2), committedEnv.Attempt)
	require.Equal(t, int64(2), committedEnv.RouteGeneration)

	// Immediate READY response with checkpoint cleared.
	require.Equal(t, fastpathv2.SandboxState_SANDBOX_STATE_RUNNING, resumed.Sandbox.State)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_READY, resumed.Sandbox.Runtime.State)
	require.True(t, resumed.Sandbox.Ready)
	require.Nil(t, resumed.Sandbox.Checkpoint)

	var after apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), key, &after))
	require.Equal(t, apiv1alpha2.RuntimeReady, after.Status.Runtime.State)
	require.Equal(t, "fastlet-a", after.Status.Placement.FastletName)
	require.Equal(t, int64(2), after.Status.Placement.Attempt)
	require.Equal(t, int64(2), after.Status.DataPlane.RouteGeneration)
	require.Nil(t, after.Status.Runtime.Checkpoint)
	require.True(t, after.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionTrue, "Ready"))
	require.True(t, after.Status.HasCondition(apiv1alpha2.SandboxConditionSuspended, metav1.ConditionFalse, "Resumed"))
	require.True(t, after.Status.HasCondition(apiv1alpha2.SandboxConditionResourceResolved, metav1.ConditionTrue, "Resolved"))

	// Superseded Publishing upload canceled with pause-time fence (Attempt=1).
	fastlet.mu.Lock()
	require.Len(t, fastlet.createRequests, 2)
	restoreReq := fastlet.createRequests[1]
	require.Equal(t, fastletapi.CreateCompletionReady, restoreReq.Completion)
	require.True(t, restoreReq.Sandbox.LocalOnly)
	require.NotNil(t, restoreReq.Sandbox.Restore)
	require.Equal(t, "oci://registry.example/checkpoints/warm@sha256:warm1", restoreReq.Sandbox.Restore.ManifestRef)
	require.Equal(t, int64(2), restoreReq.Identity.AssignmentAttempt)
	require.Equal(t, int64(2), restoreReq.Identity.RouteGeneration)
	require.Len(t, fastlet.deleteSnapReqs, 1)
	require.True(t, fastlet.deleteSnapReqs[0].CancelPublishing)
	require.Equal(t, ckptID, fastlet.deleteSnapReqs[0].Identity.SnapshotUID)
	require.Equal(t, int64(1), fastlet.deleteSnapReqs[0].Identity.Sandbox.AssignmentAttempt)
	inspectBefore := fastlet.inspectCalls
	fastlet.mu.Unlock()

	// No GetSandbox blind window: immediately inspects Fastlet and returns READY.
	got, err := server.GetSandbox(context.Background(), &fastpathv2.GetSandboxRequest{
		Sandbox: expectedReference("sbx-sync-resume", "default"),
	})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_READY, got.Sandbox.Runtime.State)
	require.True(t, got.Sandbox.Ready)
	require.Nil(t, got.Sandbox.Checkpoint)
	fastlet.mu.Lock()
	require.Equal(t, inspectBefore+1, fastlet.inspectCalls, "GetSandbox must inspect Fastlet directly after synchronous resume")
	fastlet.mu.Unlock()
}

func TestResumeSandboxColdCrossHostRestoreParksInResuming(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	key := types.NamespacedName{Namespace: "default", Name: "sbx-cold-resume"}
	sbx := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-cold-resume", Namespace: "default", UID: types.UID("uid-cold-resume"), Generation: 2},
		Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused},
	}
	require.NoError(t, k8sClient.Create(context.Background(), sbx))
	require.NoError(t, k8sClient.Get(context.Background(), key, sbx))
	sbx.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
	sbx.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: 2}
	sbx.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State:      apiv1alpha2.RuntimePaused,
		Generation: 1,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:   "ckpt-cold-1",
			ManifestRef:    "oci://registry.example/checkpoints/cold@sha256:cold1",
			ArtifactDigest: "sha256:cold1",
			PublishState:   apiv1alpha2.CheckpointPublishStatePublished,
			FastletName:    "fastlet-old",
			FastletPodUID:  "pod-old",
		},
	}
	require.NoError(t, k8sClient.Status().Update(context.Background(), sbx))

	// Fastlet parks the cold restore immediately with RuntimeStateCreating.
	fastlet.createPhase = "creating"
	resp, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		Sandbox:              expectedReference("sbx-cold-resume", "default"),
		ExpectedCheckpointId: "ckpt-cold-1",
	})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.SandboxState_SANDBOX_STATE_RUNNING, resp.Sandbox.State)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_RESUMING, resp.Sandbox.Runtime.State)
	require.False(t, resp.Sandbox.Ready)
	require.NotNil(t, resp.Sandbox.Checkpoint, "cold parked restore must retain checkpoint until Ready")
	require.Equal(t, "ckpt-cold-1", resp.Sandbox.Checkpoint.CheckpointId)

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
	require.Equal(t, apiv1alpha2.SandboxStateRunning, persisted.Spec.State)
	require.Equal(t, apiv1alpha2.RuntimeResuming, persisted.Status.Runtime.State)
	require.Equal(t, "fastlet-a", persisted.Status.Placement.FastletName)
	require.Equal(t, int64(2), persisted.Status.Placement.Attempt)
	require.Equal(t, int64(2), persisted.Status.DataPlane.RouteGeneration)
	require.NotNil(t, persisted.Status.Runtime.Checkpoint)
	require.True(t, persisted.Status.HasCondition(apiv1alpha2.SandboxConditionSuspended, metav1.ConditionFalse, "Resuming"))
	fastlet.mu.Lock()
	require.Empty(t, fastlet.deleteSnapReqs, "parked restore must not cancel checkpoint upload")
	inspectBefore := fastlet.inspectCalls
	fastlet.mu.Unlock()

	// GetSandbox inspects Fastlet directly instead of returning stale Paused CRD state.
	fastlet.inspectStatus = testObservedStatus("uid-cold-resume", "creating", 2, nil)
	got, err := server.GetSandbox(context.Background(), &fastpathv2.GetSandboxRequest{
		Sandbox: expectedReference("sbx-cold-resume", "default"),
	})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_CREATING, got.Sandbox.Runtime.State)
	fastlet.mu.Lock()
	require.Equal(t, inspectBefore+1, fastlet.inspectCalls)
	fastlet.mu.Unlock()
}

func TestResumeSandboxPublishedTopKFallbackAndRollbackOnRejection(t *testing.T) {
	seedPublishedSandbox := func(t *testing.T, k8sClient *countingUIDClient, name string) types.NamespacedName {
		t.Helper()
		key := types.NamespacedName{Namespace: "default", Name: name}
		sbx := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID("uid-" + name), Generation: 2},
			Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused},
		}
		require.NoError(t, k8sClient.Create(context.Background(), sbx))
		require.NoError(t, k8sClient.Get(context.Background(), key, sbx))
		sbx.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
		sbx.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: 2}
		sbx.Status.Runtime = apiv1alpha2.RuntimeStatus{
			State:      apiv1alpha2.RuntimePaused,
			Generation: 1,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID:   "ckpt-" + name,
				ManifestRef:    "oci://registry.example/checkpoints/" + name + "@sha256:abc",
				ArtifactDigest: "sha256:abc",
				PublishState:   apiv1alpha2.CheckpointPublishStatePublished,
				FastletName:    "fastlet-a",
				FastletPodUID:  "pod-a",
			},
		}
		require.NoError(t, k8sClient.Status().Update(context.Background(), sbx))
		return key
	}

	t.Run("preferred_candidate_rejected_falls_back_to_second", func(t *testing.T) {
		server, k8sClient, registry, fastlet := newV2Server(t)
		candA := testCandidate("fastlet-a", "pod-a", "10.0.0.1")
		candB := testCandidate("fastlet-b", "pod-b", "10.0.0.2")
		registry.candidates = []placement.FastletInfo{candA, candB}
		registry.fastlets = map[placement.FastletID]placement.FastletInfo{candA.ID: candA, candB.ID: candB}
		fastlet.createFailures = map[string]error{
			"10.0.0.1": &fastletapi.CreateCallError{
				Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
				Failure:     &fastletapi.FastletError{Code: fastletapi.ErrorCapacityRejected, Reason: fastletapi.AdmissionReasonSlotFull, Message: "full", Retryable: true},
			},
		}
		key := seedPublishedSandbox(t, k8sClient, "sbx-topk-fallback")

		resp, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
			Sandbox: expectedReference("sbx-topk-fallback", "default"),
		})
		require.NoError(t, err)
		require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_READY, resp.Sandbox.Runtime.State)
		require.True(t, resp.Sandbox.Ready)

		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
		require.Equal(t, "fastlet-b", persisted.Status.Placement.FastletName)
		require.Equal(t, int64(3), persisted.Status.Placement.Attempt)
		require.Equal(t, int64(3), persisted.Status.DataPlane.RouteGeneration)
		fastlet.mu.Lock()
		require.Equal(t, []string{"10.0.0.1", "10.0.0.2"}, fastlet.createIPs)
		fastlet.mu.Unlock()
	})

	t.Run("all_candidates_rejected_rolls_back_to_paused", func(t *testing.T) {
		server, k8sClient, registry, fastlet := newV2Server(t)
		candA := testCandidate("fastlet-a", "pod-a", "10.0.0.1")
		candB := testCandidate("fastlet-b", "pod-b", "10.0.0.2")
		registry.candidates = []placement.FastletInfo{candA, candB}
		registry.fastlets = map[placement.FastletID]placement.FastletInfo{candA.ID: candA, candB.ID: candB}
		rejection := &fastletapi.CreateCallError{
			Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
			Failure:     &fastletapi.FastletError{Code: fastletapi.ErrorCapacityRejected, Reason: fastletapi.AdmissionReasonSlotFull, Message: "full", Retryable: true},
		}
		fastlet.createFailures = map[string]error{"10.0.0.1": rejection, "10.0.0.2": rejection}
		key := seedPublishedSandbox(t, k8sClient, "sbx-all-rejected")

		_, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
			Sandbox: expectedReference("sbx-all-rejected", "default"),
		})
		require.Equal(t, codes.ResourceExhausted, status.Code(err))

		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
		require.Equal(t, apiv1alpha2.SandboxStatePaused, persisted.Spec.State, "all-rejected resume must roll back spec.state to Paused")
		env, envErr := assignment.AssignmentFromAnnotation(&persisted)
		require.NoError(t, envErr)
		require.Nil(t, env, "rolled-back resume must remove assignment annotation")
	})

	t.Run("pool_full_before_commit_fails_fast_without_mutating_spec", func(t *testing.T) {
		server, k8sClient, registry, fastlet := newV2Server(t)
		registry.candidates = nil
		registry.fastlets = nil
		key := seedPublishedSandbox(t, k8sClient, "sbx-pool-full")

		_, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
			Sandbox: expectedReference("sbx-pool-full", "default"),
		})
		require.Equal(t, codes.ResourceExhausted, status.Code(err))

		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
		require.Equal(t, apiv1alpha2.SandboxStatePaused, persisted.Spec.State)
		env, envErr := assignment.AssignmentFromAnnotation(&persisted)
		require.NoError(t, envErr)
		require.Nil(t, env)
		fastlet.mu.Lock()
		require.Empty(t, fastlet.createRequests)
		fastlet.mu.Unlock()
	})
}

func TestResumeSandboxPublishingFailureRollbackAndReconcilerHandoff(t *testing.T) {
	seedPublishingSandbox := func(t *testing.T, k8sClient *countingUIDClient, name string) types.NamespacedName {
		t.Helper()
		key := types.NamespacedName{Namespace: "default", Name: name}
		sbx := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID("uid-" + name), Generation: 2},
			Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused},
		}
		require.NoError(t, k8sClient.Create(context.Background(), sbx))
		require.NoError(t, k8sClient.Get(context.Background(), key, sbx))
		sbx.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
		sbx.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: 2}
		sbx.Status.Runtime = apiv1alpha2.RuntimeStatus{
			State:      apiv1alpha2.RuntimePublishing,
			Generation: 1,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID:   "ckpt-" + name,
				ManifestRef:    "oci://registry.example/checkpoints/" + name + "@sha256:pub",
				ArtifactDigest: "sha256:pub",
				PublishState:   apiv1alpha2.CheckpointPublishStatePublishing,
				FastletName:    "fastlet-a",
				FastletPodUID:  "pod-a",
			},
		}
		require.NoError(t, k8sClient.Status().Update(context.Background(), sbx))
		return key
	}

	t.Run("capacity_rejected_before_side_effects_rolls_back_without_drifting", func(t *testing.T) {
		server, k8sClient, registry, fastlet := newV2Server(t)
		candA := testCandidate("fastlet-a", "pod-a", "10.0.0.1")
		candB := testCandidate("fastlet-b", "pod-b", "10.0.0.2")
		registry.candidates = []placement.FastletInfo{candA, candB}
		registry.fastlets = map[placement.FastletID]placement.FastletInfo{candA.ID: candA, candB.ID: candB}
		fastlet.createFailures = map[string]error{
			"10.0.0.1": &fastletapi.CreateCallError{
				Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
				Failure:     &fastletapi.FastletError{Code: fastletapi.ErrorCapacityRejected, Reason: fastletapi.AdmissionReasonSlotFull, Message: "slot full", Retryable: true},
			},
		}
		key := seedPublishingSandbox(t, k8sClient, "sbx-pub-cap-reject")

		_, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
			Sandbox: expectedReference("sbx-pub-cap-reject", "default"),
		})
		require.Equal(t, codes.ResourceExhausted, status.Code(err))

		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
		require.Equal(t, apiv1alpha2.SandboxStatePaused, persisted.Spec.State)
		env, envErr := assignment.AssignmentFromAnnotation(&persisted)
		require.NoError(t, envErr)
		require.Nil(t, env)
		fastlet.mu.Lock()
		require.Equal(t, []string{"10.0.0.1"}, fastlet.createIPs, "Publishing resume must stay single-target fail-closed")
		fastlet.mu.Unlock()
	})

	t.Run("local_artifact_unavailable_rolls_back_with_failed_precondition", func(t *testing.T) {
		server, k8sClient, _, fastlet := newV2Server(t)
		fastlet.createFailure = &fastletapi.CreateCallError{
			Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
			Failure:     &fastletapi.FastletError{Code: fastletapi.ErrorLocalArtifactUnavailable, Message: "local checkpoint evicted"},
		}
		key := seedPublishingSandbox(t, k8sClient, "sbx-pub-local-miss")

		_, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
			Sandbox: expectedReference("sbx-pub-local-miss", "default"),
		})
		require.Equal(t, codes.FailedPrecondition, status.Code(err))

		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
		require.Equal(t, apiv1alpha2.SandboxStatePaused, persisted.Spec.State)
		env, envErr := assignment.AssignmentFromAnnotation(&persisted)
		require.NoError(t, envErr)
		require.Nil(t, env)
	})

	t.Run("unknown_outcome_retains_intent_and_assignment_for_reconciler", func(t *testing.T) {
		server, k8sClient, _, fastlet := newV2Server(t)
		fastlet.createFailure = errors.New("connection reset by peer")
		key := seedPublishingSandbox(t, k8sClient, "sbx-pub-unknown")

		_, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
			Sandbox: expectedReference("sbx-pub-unknown", "default"),
		})
		require.Equal(t, codes.Unavailable, status.Code(err))
		require.False(t, server.Orchestrator.FastPathResumeActive(key), "guard must release so reconciler takes over")

		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
		require.Equal(t, apiv1alpha2.SandboxStateRunning, persisted.Spec.State, "unknown outcome must preserve Running intent")
		env, envErr := assignment.AssignmentFromAnnotation(&persisted)
		require.NoError(t, envErr)
		require.NotNil(t, env, "unknown outcome must preserve durable assignment for reconciler convergence")
	})
}

func TestResumeSandboxIdempotentReplayAndStaleRouteCache(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	created, err := server.CreateSandbox(context.Background(), createRequest("sbx-replay-cache"))
	require.NoError(t, err)
	key := types.NamespacedName{Namespace: "default", Name: "sbx-replay-cache"}

	// Snapshot the pre-pause Running CR into a stale RouteCache before PauseSandbox.
	var prePause apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), key, &prePause))
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "pool-a"}, &pool))
	server.RouteCache = fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(prePause.DeepCopy(), pool.DeepCopy()).Build()

	fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
		return &fastletapi.CreateSnapshotResponse{
			Disposition: fastletapi.CreateDispositionCreated,
			Snapshot: &fastletapi.SnapshotStatus{
				SnapshotID:      "snap-" + req.Identity.SnapshotUID,
				Phase:           fastletapi.SnapshotPhasePublishing,
				LocalConsumable: true,
				ManifestRef:     "oci://registry.example/checkpoints/cache@sha256:cache1",
				ArtifactDigest:  "sha256:cache1",
				SizeBytes:       1024,
			},
		}, nil
	}
	paused, err := server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		Sandbox: &fastpathv2.SandboxReference{NamespacedName: &fastpathv2.NamespacedName{Namespace: "default", Name: "sbx-replay-cache"}, ExpectedUid: created.Sandbox.Identity.Uid},
	})
	require.NoError(t, err)
	ckptID := paused.Sandbox.Checkpoint.CheckpointId

	// Even with RouteCache still showing pre-pause spec.state=Running, ResumeSandbox
	// reads the durable CR from K8sClient and performs the synchronous restore.
	resumed, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		Sandbox:              expectedReference("sbx-replay-cache", "default"),
		ExpectedCheckpointId: ckptID,
	})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_READY, resumed.Sandbox.Runtime.State)
	fastlet.mu.Lock()
	createCountAfterResume := len(fastlet.createRequests)
	fastlet.mu.Unlock()
	require.Equal(t, 2, createCountAfterResume)

	// Replaying ResumeSandbox with the same ExpectedCheckpointId after Ready is idempotent.
	replayed, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		Sandbox:              expectedReference("sbx-replay-cache", "default"),
		ExpectedCheckpointId: ckptID,
	})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_READY, replayed.Sandbox.Runtime.State)
	fastlet.mu.Lock()
	require.Equal(t, createCountAfterResume, len(fastlet.createRequests), "idempotent replay must not re-invoke Fastlet CreateSandbox")
	fastlet.mu.Unlock()
}

func TestResumeSandboxResetFencing(t *testing.T) {
	t.Run("rejects_resume_when_reset_is_pending", func(t *testing.T) {
		server, k8sClient, _, fastlet := newV2Server(t)
		key := types.NamespacedName{Namespace: "default", Name: "sbx-pending-reset"}
		resetAt := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
		sbx := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sbx-pending-reset", Namespace: "default", UID: types.UID("uid-pending-reset"), Generation: 2},
			Spec: apiv1alpha2.SandboxSpec{
				Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused,
				ResetRevision: &resetAt,
			},
		}
		require.NoError(t, k8sClient.Create(context.Background(), sbx))
		require.NoError(t, k8sClient.Get(context.Background(), key, sbx))
		sbx.Status.Runtime = apiv1alpha2.RuntimeStatus{
			State: apiv1alpha2.RuntimePaused,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID:   "ckpt-pending-reset",
				ManifestRef:    "oci://registry.example/checkpoints/reset@sha256:r1",
				ArtifactDigest: "sha256:r1",
				PublishState:   apiv1alpha2.CheckpointPublishStatePublished,
			},
		}
		require.NoError(t, k8sClient.Status().Update(context.Background(), sbx))

		_, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
			Sandbox: expectedReference("sbx-pending-reset", "default"),
		})
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		require.Contains(t, err.Error(), "reset is pending")

		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
		require.Equal(t, apiv1alpha2.SandboxStatePaused, persisted.Spec.State)
		fastlet.mu.Lock()
		require.Empty(t, fastlet.createRequests)
		fastlet.mu.Unlock()
	})

	t.Run("aborts_status_projection_when_reset_advances_during_restore", func(t *testing.T) {
		server, k8sClient, _, fastlet := newV2Server(t)
		key := types.NamespacedName{Namespace: "default", Name: "sbx-inflight-reset"}
		sbx := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sbx-inflight-reset", Namespace: "default", UID: types.UID("uid-inflight-reset"), Generation: 2},
			Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused},
		}
		require.NoError(t, k8sClient.Create(context.Background(), sbx))
		require.NoError(t, k8sClient.Get(context.Background(), key, sbx))
		sbx.Status.Runtime = apiv1alpha2.RuntimeStatus{
			State: apiv1alpha2.RuntimePaused,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID:   "ckpt-inflight-reset",
				ManifestRef:    "oci://registry.example/checkpoints/reset@sha256:r2",
				ArtifactDigest: "sha256:r2",
				PublishState:   apiv1alpha2.CheckpointPublishStatePublished,
			},
		}
		require.NoError(t, k8sClient.Status().Update(context.Background(), sbx))

		fastlet.beforeCreate = func(*fastletapi.CreateSandboxRequest) {
			var cur apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Get(context.Background(), key, &cur))
			resetAt := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
			cur.Spec.ResetRevision = &resetAt
			cur.Generation++
			require.NoError(t, k8sClient.Update(context.Background(), &cur))
		}

		_, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
			Sandbox: expectedReference("sbx-inflight-reset", "default"),
		})
		require.Equal(t, codes.Aborted, status.Code(err))
		require.Contains(t, err.Error(), "concurrent reset")

		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
		require.NotEqual(t, apiv1alpha2.RuntimeReady, persisted.Status.Runtime.State, "concurrent reset must abort Ready projection")
		require.NotNil(t, persisted.Status.Runtime.Checkpoint)
	})
}

func TestResumeSandboxRejectsMutatedResourceIntentOnResourceAwarePool(t *testing.T) {
	server, k8sClient, registry, fastlet := newV2Server(t)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "pool-a"}, &pool))
	pool.UID = types.UID("pool-ra-uid")
	pool.Spec.SandboxResources = apiv1alpha2.NewResourceAwareSandboxResourceProfile(
		resource.MustParse("2"), resource.MustParse("4Gi"), resource.MustParse("8"), resource.MustParse("2"), 128,
	)
	require.NoError(t, k8sClient.Update(context.Background(), &pool))

	cand := testCandidate("fastlet-a", "pod-a", "10.0.0.1")
	cand.PoolUID = string(pool.UID)
	cand.ResourceProfileHash = pool.Spec.SandboxResources.Hash()
	registry.candidates = []placement.FastletInfo{cand}
	registry.fastlets = map[placement.FastletID]placement.FastletInfo{cand.ID: cand}

	req := createRequest("sbx-ra-mutated")
	req.Resources = &fastpathv2.SandboxResourceRequirements{
		Limits: &fastpathv2.ComputeResourceProfile{Cpu: "2", Memory: "4Gi"},
	}
	_, err := server.CreateSandbox(context.Background(), req)
	require.NoError(t, err)
	key := types.NamespacedName{Namespace: "default", Name: "sbx-ra-mutated"}

	_, err = server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		Sandbox: expectedReference("sbx-ra-mutated", "default"),
	})
	require.NoError(t, err)

	// Mutate spec.resources directly via Kubernetes while the Sandbox is paused.
	var paused apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), key, &paused))
	origLimitCPU := paused.Annotations[assignment.AnnotationResolvedLimitCPU]
	require.Equal(t, "2", origLimitCPU)
	paused.Spec.Resources = &apiv1alpha2.SandboxResourceRequirements{
		Limits: apiv1alpha2.SandboxComputeResources{CPU: resource.MustParse("1"), Memory: resource.MustParse("4Gi")},
	}
	require.NoError(t, k8sClient.Update(context.Background(), &paused))

	fastlet.mu.Lock()
	createsBefore := len(fastlet.createRequests)
	fastlet.mu.Unlock()

	_, err = server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		Sandbox: expectedReference("sbx-ra-mutated", "default"),
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Contains(t, err.Error(), "Sandbox resource intent changed after assignment")

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
	require.Equal(t, apiv1alpha2.SandboxStatePaused, persisted.Spec.State, "rejected resource drift must leave spec.state Paused")
	require.Equal(t, origLimitCPU, persisted.Annotations[assignment.AnnotationResolvedLimitCPU], "recorded resource annotations must not be overwritten")
	env, envErr := assignment.AssignmentFromAnnotation(&persisted)
	require.NoError(t, envErr)
	require.Nil(t, env)
	fastlet.mu.Lock()
	require.Equal(t, createsBefore, len(fastlet.createRequests), "rejected resource drift must not invoke Fastlet CreateSandbox")
	fastlet.mu.Unlock()
}

func TestResumeSandboxCandidateSwitchAbortsOnConcurrentPause(t *testing.T) {
	server, k8sClient, registry, fastlet := newV2Server(t)
	candA := testCandidate("fastlet-a", "pod-a", "10.0.0.1")
	candB := testCandidate("fastlet-b", "pod-b", "10.0.0.2")
	registry.candidates = []placement.FastletInfo{candA, candB}
	registry.fastlets = map[placement.FastletID]placement.FastletInfo{candA.ID: candA, candB.ID: candB}
	fastlet.createFailures = map[string]error{
		"10.0.0.1": &fastletapi.CreateCallError{
			Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
			Failure:     &fastletapi.FastletError{Code: fastletapi.ErrorCapacityRejected, Reason: fastletapi.AdmissionReasonSlotFull, Message: "full", Retryable: true},
		},
	}

	key := types.NamespacedName{Namespace: "default", Name: "sbx-cas-pause-race"}
	sbx := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-cas-pause-race", Namespace: "default", UID: types.UID("uid-cas-pause-race"), Generation: 2},
		Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused},
	}
	require.NoError(t, k8sClient.Create(context.Background(), sbx))
	require.NoError(t, k8sClient.Get(context.Background(), key, sbx))
	sbx.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
	sbx.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: 2}
	sbx.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State:      apiv1alpha2.RuntimePaused,
		Generation: 1,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:   "ckpt-cas-pause",
			ManifestRef:    "oci://registry.example/checkpoints/cas@sha256:cas1",
			ArtifactDigest: "sha256:cas1",
			PublishState:   apiv1alpha2.CheckpointPublishStatePublished,
			FastletName:    "fastlet-a",
			FastletPodUID:  "pod-a",
		},
	}
	require.NoError(t, k8sClient.Status().Update(context.Background(), sbx))

	// Flip spec.state back to Paused while candidate 0 is rejecting, before
	// candidate 1's assignment CAS runs.
	fastlet.beforeCreate = func(req *fastletapi.CreateSandboxRequest) {
		if req.Identity.FastletPodUID == "pod-a" {
			var cur apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Get(context.Background(), key, &cur))
			cur.Spec.State = apiv1alpha2.SandboxStatePaused
			cur.Generation++
			require.NoError(t, k8sClient.Update(context.Background(), &cur))
		}
	}

	_, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		Sandbox: expectedReference("sbx-cas-pause-race", "default"),
	})
	require.Equal(t, codes.Aborted, status.Code(err))
	require.Contains(t, err.Error(), "concurrent pause")

	fastlet.mu.Lock()
	require.Equal(t, []string{"10.0.0.1"}, fastlet.createIPs, "concurrent pause must abort before calling fallback Fastlet")
	fastlet.mu.Unlock()

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
	require.Equal(t, apiv1alpha2.SandboxStatePaused, persisted.Spec.State)
	require.Empty(t, persisted.Status.Placement.FastletName)
	require.Equal(t, int64(2), persisted.Status.Placement.Attempt, "cleanup must persist consumed Attempt fence")
	require.Equal(t, int64(3), persisted.Status.DataPlane.RouteGeneration, "cleanup must advance RouteGeneration fence")
	env, envErr := assignment.AssignmentFromAnnotation(&persisted)
	require.NoError(t, envErr)
	require.Nil(t, env, "rejected candidate assignment annotation must be cleaned up after concurrent pause abort")
}

func TestResumeSandboxRollbackAdvancesFencesPreventingActionRetirementTrap(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	key := types.NamespacedName{Namespace: "default", Name: "sbx-fence-rollback"}
	sbx := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-fence-rollback", Namespace: "default", UID: types.UID("uid-fence-rollback"), Generation: 2},
		Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused},
	}
	require.NoError(t, k8sClient.Create(context.Background(), sbx))
	require.NoError(t, k8sClient.Get(context.Background(), key, sbx))
	sbx.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
	sbx.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: 2}
	sbx.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State:      apiv1alpha2.RuntimePublishing,
		Generation: 1,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:       "ckpt-fence-rb",
			ManifestRef:        "oci://registry.example/checkpoints/rb@sha256:rb1",
			ArtifactDigest:     "sha256:rb1",
			PublishState:       apiv1alpha2.CheckpointPublishStatePublishing,
			FastletName:        "fastlet-a",
			FastletPodUID:      "pod-a",
			InstanceGeneration: 1,
			AssignmentAttempt:  1,
		},
	}
	require.NoError(t, k8sClient.Status().Update(context.Background(), sbx))

	// First resume fails after Fastlet cleanup (retiring tuple (1, 2, 2)) with
	// RejectedBeforeSideEffects, triggering rollbackRejectedResume.
	fastlet.createFailure = &fastletapi.CreateCallError{
		Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
		Failure:     &fastletapi.FastletError{Code: fastletapi.ErrorCapacityRejected, Reason: fastletapi.AdmissionReasonSlotFull, Message: "slot full", Retryable: true},
	}
	_, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		Sandbox: expectedReference("sbx-fence-rollback", "default"),
	})
	require.Equal(t, codes.ResourceExhausted, status.Code(err))

	var rolledBack apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), key, &rolledBack))
	require.Equal(t, apiv1alpha2.SandboxStatePaused, rolledBack.Spec.State)
	require.Empty(t, rolledBack.Status.Placement.FastletName)
	require.Equal(t, int64(2), rolledBack.Status.Placement.Attempt, "rollback must persist consumed Attempt=2")
	require.Equal(t, int64(3), rolledBack.Status.DataPlane.RouteGeneration, "rollback must advance RouteGeneration to 3")
	env, envErr := assignment.AssignmentFromAnnotation(&rolledBack)
	require.NoError(t, envErr)
	require.Nil(t, env)

	// Second resume must advance strictly beyond the retired (1, 2, 2) tuple.
	fastlet.createFailure = nil
	resp, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		Sandbox: expectedReference("sbx-fence-rollback", "default"),
	})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_READY, resp.Sandbox.Runtime.State)

	fastlet.mu.Lock()
	require.Len(t, fastlet.createRequests, 2)
	require.Equal(t, int64(2), fastlet.createRequests[0].Identity.AssignmentAttempt)
	require.Equal(t, int64(2), fastlet.createRequests[0].Identity.RouteGeneration)
	require.Equal(t, int64(3), fastlet.createRequests[1].Identity.AssignmentAttempt, "next resume must not reuse retired Attempt=2")
	require.Equal(t, int64(3), fastlet.createRequests[1].Identity.RouteGeneration, "next resume must not reuse retired RouteGeneration=2")
	fastlet.mu.Unlock()
}

func TestResumeSandboxCandidateSwitchWaitsForProjectionConvergence(t *testing.T) {
	setupLaggingAccepted := func(t *testing.T, name string) (*Server, *countingUIDClient, types.NamespacedName, *acceptedResume, assignment.AssignmentEnvelope) {
		t.Helper()
		server, k8sClient, _, _ := newV2Server(t)
		key := types.NamespacedName{Namespace: "default", Name: name}
		candA := testCandidate("fastlet-a", "pod-a", "10.0.0.1")
		candB := testCandidate("fastlet-b", "pod-b", "10.0.0.2")
		candC := testCandidate("fastlet-c", "pod-c", "10.0.0.3")
		envA, err := orchestration.AssignmentForCandidate(candA, 2, 1, 2, "inst-a")
		require.NoError(t, err)
		envB, err := orchestration.AssignmentForCandidate(candB, 3, 1, 3, "inst-b")
		require.NoError(t, err)
		envC, err := orchestration.AssignmentForCandidate(candC, 4, 1, 4, "inst-c")
		require.NoError(t, err)

		sbx := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID("uid-" + name), Generation: 3},
			Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStateRunning},
		}
		require.NoError(t, assignment.SetAssignmentAnnotation(sbx, envB))
		require.NoError(t, k8sClient.Create(context.Background(), sbx))
		require.NoError(t, k8sClient.Get(context.Background(), key, sbx))
		// Status still projects candidate A while AnnotationAssignment is already B -> ErrAssignmentProjectionConflict.
		sbx.Status.Placement = envA.StatusPlacement()
		sbx.Status.Runtime = apiv1alpha2.RuntimeStatus{
			State:      apiv1alpha2.RuntimePaused,
			Generation: envA.InstanceGeneration,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID:   "ckpt-proj",
				ManifestRef:    "oci://registry.example/checkpoints/proj@sha256:p1",
				ArtifactDigest: "sha256:p1",
				PublishState:   apiv1alpha2.CheckpointPublishStatePublished,
			},
		}
		sbx.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: envA.RouteGeneration}
		require.NoError(t, k8sClient.Status().Update(context.Background(), sbx))
		require.NoError(t, k8sClient.Get(context.Background(), key, sbx))

		accepted := &acceptedResume{sandbox: sbx.DeepCopy(), assignment: envB}
		return server, k8sClient, key, accepted, envC
	}

	t.Run("retries_until_projection_converges", func(t *testing.T) {
		server, k8sClient, key, accepted, next := setupLaggingAccepted(t, "sbx-cas-proj-ok")
		go func() {
			time.Sleep(25 * time.Millisecond)
			_, _ = assignment.ProjectAssignmentToStatus(context.Background(), k8sClient, key)
		}()
		updated, err := server.casResumeAssignment(context.Background(), accepted, next)
		require.NoError(t, err)
		gotEnv, envErr := assignment.AssignmentFromAnnotation(updated)
		require.NoError(t, envErr)
		require.Equal(t, next, *gotEnv)
	})

	t.Run("aborts_when_projection_wait_context_expires", func(t *testing.T) {
		server, _, _, accepted, next := setupLaggingAccepted(t, "sbx-cas-proj-timeout")
		ctx, cancel := context.WithTimeout(context.Background(), 35*time.Millisecond)
		defer cancel()
		_, err := server.casResumeAssignment(ctx, accepted, next)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

func TestResumeSandboxRejectsExpiredSandbox(t *testing.T) {
	t.Run("expired_without_reset_rejected_before_commit", func(t *testing.T) {
		server, k8sClient, _, fastlet := newV2Server(t)
		now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
		server.now = func() time.Time { return now }

		key := types.NamespacedName{Namespace: "default", Name: "sbx-expired-paused"}
		expiredAt := metav1.NewTime(now.Add(-time.Minute))
		sbx := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sbx-expired-paused", Namespace: "default", UID: types.UID("uid-expired-paused"), Generation: 2},
			Spec: apiv1alpha2.SandboxSpec{
				Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused,
			},
		}
		require.NoError(t, k8sClient.Create(context.Background(), sbx))
		require.NoError(t, k8sClient.Get(context.Background(), key, sbx))
		sbx.Status.Runtime = apiv1alpha2.RuntimeStatus{
			State:            apiv1alpha2.RuntimePaused,
			PausedExpireTime: &expiredAt,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID:   "ckpt-expired",
				ManifestRef:    "oci://registry.example/checkpoints/exp@sha256:e1",
				ArtifactDigest: "sha256:e1",
				PublishState:   apiv1alpha2.CheckpointPublishStatePublished,
			},
		}
		require.NoError(t, k8sClient.Status().Update(context.Background(), sbx))

		_, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
			Sandbox: expectedReference("sbx-expired-paused", "default"),
		})
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		require.Contains(t, err.Error(), "expired")

		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
		require.Equal(t, apiv1alpha2.SandboxStatePaused, persisted.Spec.State)
		env, envErr := assignment.AssignmentFromAnnotation(&persisted)
		require.NoError(t, envErr)
		require.Nil(t, env)
		fastlet.mu.Lock()
		require.Empty(t, fastlet.createRequests)
		fastlet.mu.Unlock()
	})

	t.Run("expire_time_overridden_by_newer_accepted_reset_allowed", func(t *testing.T) {
		server, k8sClient, _, _ := newV2Server(t)
		now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
		server.now = func() time.Time { return now }

		key := types.NamespacedName{Namespace: "default", Name: "sbx-reset-override-exp"}
		oldExpire := metav1.NewTime(now.Add(-10 * time.Minute))
		acceptedReset := metav1.NewTime(now.Add(-5 * time.Minute))
		sbx := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sbx-reset-override-exp", Namespace: "default", UID: types.UID("uid-reset-override-exp"), Generation: 3},
			Spec: apiv1alpha2.SandboxSpec{
				Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused,
				ExpireTime: &oldExpire, ResetRevision: &acceptedReset,
			},
		}
		require.NoError(t, k8sClient.Create(context.Background(), sbx))
		require.NoError(t, k8sClient.Get(context.Background(), key, sbx))
		sbx.Status.Runtime = apiv1alpha2.RuntimeStatus{
			State:                 apiv1alpha2.RuntimePaused,
			AcceptedResetRevision: &acceptedReset,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID:   "ckpt-reset-exp",
				ManifestRef:    "oci://registry.example/checkpoints/exp@sha256:e2",
				ArtifactDigest: "sha256:e2",
				PublishState:   apiv1alpha2.CheckpointPublishStatePublished,
			},
		}
		require.NoError(t, k8sClient.Status().Update(context.Background(), sbx))

		resp, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
			Sandbox: expectedReference("sbx-reset-override-exp", "default"),
		})
		require.NoError(t, err)
		require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_READY, resp.Sandbox.Runtime.State)
	})

	t.Run("expired_during_inflight_restore_aborts_projection", func(t *testing.T) {
		server, k8sClient, _, fastlet := newV2Server(t)
		now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
		currentNow := now
		server.now = func() time.Time { return currentNow }

		key := types.NamespacedName{Namespace: "default", Name: "sbx-expire-inflight"}
		expireAt := metav1.NewTime(now.Add(10 * time.Second))
		sbx := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sbx-expire-inflight", Namespace: "default", UID: types.UID("uid-expire-inflight"), Generation: 2},
			Spec: apiv1alpha2.SandboxSpec{
				Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused,
				ExpireTime: &expireAt,
			},
		}
		require.NoError(t, k8sClient.Create(context.Background(), sbx))
		require.NoError(t, k8sClient.Get(context.Background(), key, sbx))
		sbx.Status.Runtime = apiv1alpha2.RuntimeStatus{
			State: apiv1alpha2.RuntimePaused,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID:   "ckpt-exp-inflight",
				ManifestRef:    "oci://registry.example/checkpoints/exp@sha256:e3",
				ArtifactDigest: "sha256:e3",
				PublishState:   apiv1alpha2.CheckpointPublishStatePublished,
			},
		}
		require.NoError(t, k8sClient.Status().Update(context.Background(), sbx))

		fastlet.beforeCreate = func(*fastletapi.CreateSandboxRequest) {
			currentNow = now.Add(time.Minute)
		}

		expireUnix := expireAt.Unix()
		_, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
			Sandbox:              expectedReference("sbx-expire-inflight", "default"),
			ExpiresAtUnixSeconds: &expireUnix,
		})
		require.Equal(t, codes.Aborted, status.Code(err))
		require.Contains(t, err.Error(), "expired")

		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
		require.NotEqual(t, apiv1alpha2.RuntimeReady, persisted.Status.Runtime.State)
	})
}

func TestResumeSandboxConcurrentPauseAfterRestoreCleansUpRuntimeAndAdvancesFences(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	key := types.NamespacedName{Namespace: "default", Name: "sbx-superseded-pause"}
	sbx := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-superseded-pause", Namespace: "default", UID: types.UID("uid-superseded-pause"), Generation: 2},
		Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused},
	}
	require.NoError(t, k8sClient.Create(context.Background(), sbx))
	require.NoError(t, k8sClient.Get(context.Background(), key, sbx))
	sbx.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
	sbx.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: 2}
	sbx.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State:      apiv1alpha2.RuntimePaused,
		Generation: 1,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:   "ckpt-sup-pause",
			ManifestRef:    "oci://registry.example/checkpoints/sup@sha256:sp1",
			ArtifactDigest: "sha256:sp1",
			PublishState:   apiv1alpha2.CheckpointPublishStatePublished,
		},
	}
	require.NoError(t, k8sClient.Status().Update(context.Background(), sbx))

	// Flip spec.state back to Paused while candidate 0 restore is succeeding,
	// before projectFastPathResumeStatus runs.
	fastlet.beforeCreate = func(*fastletapi.CreateSandboxRequest) {
		var cur apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &cur))
		cur.Spec.State = apiv1alpha2.SandboxStatePaused
		cur.Generation++
		require.NoError(t, k8sClient.Update(context.Background(), &cur))
	}

	_, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		Sandbox: expectedReference("sbx-superseded-pause", "default"),
	})
	require.Equal(t, codes.Aborted, status.Code(err))
	require.Contains(t, err.Error(), "concurrent pause")

	fastlet.mu.Lock()
	require.Equal(t, 1, fastlet.deleteCalls, "superseded restored VM must be deleted")
	fastlet.mu.Unlock()

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
	require.Equal(t, apiv1alpha2.SandboxStatePaused, persisted.Spec.State)
	require.Equal(t, apiv1alpha2.RuntimePaused, persisted.Status.Runtime.State)
	require.NotNil(t, persisted.Status.Runtime.Checkpoint, "original checkpoint must remain intact")
	require.Empty(t, persisted.Status.Placement.FastletName)
	require.Equal(t, int64(2), persisted.Status.Placement.Attempt, "cleanup must advance Attempt fence")
	require.Equal(t, int64(3), persisted.Status.DataPlane.RouteGeneration, "cleanup must advance RouteGeneration fence")
	env, envErr := assignment.AssignmentFromAnnotation(&persisted)
	require.NoError(t, envErr)
	require.Nil(t, env, "superseded assignment annotation must be removed")
}

func TestResumeSandboxRejectsStaleReadyProjectionAfterTerminalFailure(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	key := types.NamespacedName{Namespace: "default", Name: "sbx-terminal-race"}
	sbx := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-terminal-race", Namespace: "default", UID: types.UID("uid-terminal-race"), Generation: 2},
		Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused},
	}
	require.NoError(t, k8sClient.Create(context.Background(), sbx))
	require.NoError(t, k8sClient.Get(context.Background(), key, sbx))
	sbx.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
	sbx.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: 2}
	sbx.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State:      apiv1alpha2.RuntimePaused,
		Generation: 1,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:   "ckpt-term-race",
			ManifestRef:    "oci://registry.example/checkpoints/term@sha256:tr1",
			ArtifactDigest: "sha256:tr1",
			PublishState:   apiv1alpha2.CheckpointPublishStatePublished,
		},
	}
	require.NoError(t, k8sClient.Status().Update(context.Background(), sbx))

	// Simulate a split controller persisting RuntimeFailed for the new
	// assignment before FastPath projects its stale Ready observation.
	fastlet.beforeCreate = func(req *fastletapi.CreateSandboxRequest) {
		var cur apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), key, &cur))
		env, envErr := assignment.AssignmentFromAnnotation(&cur)
		require.NoError(t, envErr)
		require.NotNil(t, env)
		cur.Status.Placement = env.StatusPlacement()
		cur.Status.Runtime.State = apiv1alpha2.RuntimeFailed
		cur.Status.Runtime.Generation = env.InstanceGeneration
		cur.Status.Runtime.Checkpoint = nil
		cur.Status.DataPlane.RouteGeneration = env.RouteGeneration
		require.NoError(t, k8sClient.Status().Update(context.Background(), &cur))
	}

	_, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		Sandbox: expectedReference("sbx-terminal-race", "default"),
	})
	require.Equal(t, codes.Aborted, status.Code(err))
	require.Contains(t, err.Error(), "terminal state")

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
	require.Equal(t, apiv1alpha2.RuntimeFailed, persisted.Status.Runtime.State, "stale Ready observation must never overwrite recorded RuntimeFailed")
}

func TestResumeSandboxRollbackRecoversWhenPlacementProjected(t *testing.T) {
	for _, tc := range []struct {
		name               string
		projectedState     apiv1alpha2.RuntimeState
		expectedAfterState apiv1alpha2.RuntimeState
	}{
		{name: "placement_projected_while_paused", projectedState: apiv1alpha2.RuntimePaused, expectedAfterState: apiv1alpha2.RuntimePaused},
		{name: "placement_projected_and_resuming", projectedState: apiv1alpha2.RuntimeResuming, expectedAfterState: apiv1alpha2.RuntimePaused},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, k8sClient, _, fastlet := newV2Server(t)
			key := types.NamespacedName{Namespace: "default", Name: "sbx-projected-reject-" + tc.name}
			sbx := &apiv1alpha2.Sandbox{
				ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, UID: types.UID("uid-" + tc.name), Generation: 2},
				Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused},
			}
			require.NoError(t, k8sClient.Create(context.Background(), sbx))
			require.NoError(t, k8sClient.Get(context.Background(), key, sbx))
			sbx.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
			sbx.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: 2}
			sbx.Status.Runtime = apiv1alpha2.RuntimeStatus{
				State:      apiv1alpha2.RuntimePaused,
				Generation: 1,
				Checkpoint: &apiv1alpha2.CheckpointStatus{
					CheckpointID:      "ckpt-proj-rej",
					ManifestRef:       "oci://registry.example/checkpoints/pr@sha256:pr1",
					ArtifactDigest:    "sha256:pr1",
					PublishState:      apiv1alpha2.CheckpointPublishStatePublished,
					AssignmentAttempt: 1,
				},
			}
			require.NoError(t, k8sClient.Status().Update(context.Background(), sbx))

			// Simulate a split-role controller projecting status.placement for the
			// in-flight resume assignment right before Fastlet rejects admission
			// with RejectedBeforeSideEffects (e.g., after retiring Action state).
			fastlet.createFailure = &fastletapi.CreateCallError{
				Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
				Failure:     &fastletapi.FastletError{Code: fastletapi.ErrorCapacityRejected, Reason: fastletapi.AdmissionReasonSlotFull, Message: "capacity exhausted after action cleanup", Retryable: true},
			}
			var rejectedAttempt, rejectedRouteGen int64
			fastlet.beforeCreate = func(req *fastletapi.CreateSandboxRequest) {
				rejectedAttempt = req.Identity.AssignmentAttempt
				rejectedRouteGen = req.Identity.RouteGeneration
				var cur apiv1alpha2.Sandbox
				require.NoError(t, k8sClient.Get(context.Background(), key, &cur))
				env, envErr := assignment.AssignmentFromAnnotation(&cur)
				require.NoError(t, envErr)
				require.NotNil(t, env)
				cur.Status.Placement = env.StatusPlacement()
				cur.Status.Runtime.State = tc.projectedState
				cur.Status.Runtime.Generation = env.InstanceGeneration
				cur.Status.DataPlane.RouteGeneration = env.RouteGeneration
				require.NoError(t, k8sClient.Status().Update(context.Background(), &cur))
			}

			_, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
				Sandbox: expectedReference(key.Name, key.Namespace),
			})
			require.Equal(t, codes.ResourceExhausted, status.Code(err))

			fastlet.mu.Lock()
			require.Equal(t, 1, fastlet.deleteCalls, "rollback must tombstone rejected identity on Fastlet before clearing assignment")
			require.Len(t, fastlet.deleteReqs, 1)
			require.Equal(t, rejectedAttempt, fastlet.deleteReqs[0].Identity.AssignmentAttempt)
			require.Equal(t, rejectedRouteGen, fastlet.deleteReqs[0].Identity.RouteGeneration)
			fastlet.mu.Unlock()

			var persisted apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
			require.Equal(t, apiv1alpha2.SandboxStatePaused, persisted.Spec.State, "rejected resume must roll back spec.state even after placement projection")
			require.Equal(t, tc.expectedAfterState, persisted.Status.Runtime.State)
			require.Empty(t, persisted.Status.Placement.FastletName, "projected placement must be cleared on rollback")
			require.Equal(t, rejectedAttempt, persisted.Status.Placement.Attempt, "consumed Attempt fence must be persisted")
			require.Equal(t, rejectedRouteGen+1, persisted.Status.DataPlane.RouteGeneration, "consumed RouteGeneration fence must advance")
			env, envErr := assignment.AssignmentFromAnnotation(&persisted)
			require.NoError(t, envErr)
			require.Nil(t, env, "rejected assignment annotation must be cleared")
			require.NotNil(t, persisted.Status.Runtime.Checkpoint)

			// Subsequent resume must advance past the retired tuple and succeed.
			fastlet.createFailure = nil
			var retryAttempt, retryRouteGen int64
			fastlet.beforeCreate = func(req *fastletapi.CreateSandboxRequest) {
				retryAttempt = req.Identity.AssignmentAttempt
				retryRouteGen = req.Identity.RouteGeneration
			}
			resp, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
				Sandbox: expectedReference(key.Name, key.Namespace),
			})
			require.NoError(t, err)
			require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_READY, resp.Sandbox.Runtime.State)
			require.Greater(t, retryAttempt, rejectedAttempt)
			require.Greater(t, retryRouteGen, rejectedRouteGen)
		})
	}
}

func TestResumeSandboxRollbackDefersWhenFastletFenceFails(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	key := types.NamespacedName{Namespace: "default", Name: "sbx-fence-fail-rollback"}
	sbx := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, UID: types.UID("uid-fence-fail-rb"), Generation: 2},
		Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused},
	}
	require.NoError(t, k8sClient.Create(context.Background(), sbx))
	require.NoError(t, k8sClient.Get(context.Background(), key, sbx))
	sbx.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
	sbx.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: 2}
	sbx.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State:      apiv1alpha2.RuntimePaused,
		Generation: 1,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:      "ckpt-fence-fail",
			ManifestRef:       "oci://registry.example/checkpoints/ff@sha256:ff1",
			ArtifactDigest:    "sha256:ff1",
			PublishState:      apiv1alpha2.CheckpointPublishStatePublished,
			AssignmentAttempt: 1,
		},
	}
	require.NoError(t, k8sClient.Status().Update(context.Background(), sbx))

	// Fastlet rejects FastPath's Create, and when FastPath tries to tombstone
	// the identity before rollback, Delete fails (e.g., unreachable or concurrent
	// controller create still active). Rollback must leave the assignment intact.
	fastlet.createFailure = &fastletapi.CreateCallError{
		Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
		Failure:     &fastletapi.FastletError{Code: fastletapi.ErrorCapacityRejected, Reason: fastletapi.AdmissionReasonSlotFull, Message: "slot full", Retryable: true},
	}
	fastlet.deleteFn = func(*fastletapi.DeleteSandboxRequest) (*fastletapi.DeleteSandboxResponse, error) {
		return nil, errors.New("fastlet unreachable during tombstone")
	}

	_, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		Sandbox: expectedReference(key.Name, key.Namespace),
	})
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Contains(t, err.Error(), "Fastlet fence failed")

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
	require.Equal(t, apiv1alpha2.SandboxStateRunning, persisted.Spec.State, "spec.state must remain Running when Fastlet tombstone fails")
	env, envErr := assignment.AssignmentFromAnnotation(&persisted)
	require.NoError(t, envErr)
	require.NotNil(t, env, "assignment annotation must remain intact for controller recovery when Fastlet fence fails")
}

func TestProjectFastPathResumeStatusTerminalFailureSurfacesRuntimeFailed(t *testing.T) {
	server, k8sClient, _, _ := newV2Server(t)
	key := types.NamespacedName{Namespace: "default", Name: "sbx-fp-resume-fail"}
	now := metav1.Now()
	sbx := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, UID: types.UID("uid-fp-resume-fail"), Generation: 2},
		Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStateRunning},
	}
	require.NoError(t, k8sClient.Create(context.Background(), sbx))
	require.NoError(t, k8sClient.Get(context.Background(), key, sbx))
	sbx.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State:            apiv1alpha2.RuntimeResuming,
		PausedExpireTime: &now,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:   "ckpt-fp-fail",
			ManifestRef:    "s3://bucket/ckpt-fp-fail/manifest.json",
			ArtifactDigest: "sha256:fpf1",
			PublishState:   apiv1alpha2.CheckpointPublishStatePublishing,
		},
	}
	require.NoError(t, k8sClient.Status().Update(context.Background(), sbx))
	require.NoError(t, k8sClient.Get(context.Background(), key, sbx))

	assign, err := orchestration.AssignmentForCandidate(testCandidate("fastlet-a", "pod-a", "10.0.0.1"), 2, 2, 2, "rt-2")
	require.NoError(t, err)
	require.NoError(t, assignment.SetAssignmentAnnotation(sbx, assign))
	require.NoError(t, k8sClient.Update(context.Background(), sbx))
	require.NoError(t, k8sClient.Get(context.Background(), key, sbx))

	observed := &fastletapi.SandboxStatus{
		SandboxID:          string(sbx.UID),
		InstanceGeneration: assign.InstanceGeneration,
		RuntimeInstanceID:  assign.RuntimeInstanceID,
		AssignmentAttempt:  assign.Attempt,
		RouteGeneration:    assign.RouteGeneration,
		Runtime: fastletapi.RuntimeObservation{
			State:   fastletapi.RuntimeStateFailed,
			Message: "import vault state: unknown vault key id",
		},
	}
	updated, prevPub, err := server.projectFastPathResumeStatus(context.Background(), nil, sbx, assign, observed)
	require.NoError(t, err)
	require.NotNil(t, prevPub, "Publishing checkpoint must be returned for upload cancellation on terminal RuntimeFailed")
	require.Equal(t, "ckpt-fp-fail", prevPub.CheckpointID)
	require.Equal(t, apiv1alpha2.RuntimeFailed, updated.Status.Runtime.State)
	require.Nil(t, updated.Status.Runtime.Checkpoint, "terminal RuntimeFailed must clear Checkpoint to match CheckpointActive()")
	require.True(t, updated.Status.HasCondition(apiv1alpha2.SandboxConditionSuspended, metav1.ConditionFalse, "ResumeFailed"))
}

func TestPauseSandboxOptimizeForwardingAndNonStickiness(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	created, err := server.CreateSandbox(context.Background(), createRequest("sandbox-opt-cycle"))
	require.NoError(t, err)
	key := types.NamespacedName{Namespace: "default", Name: "sandbox-opt-cycle"}

	var recordedOptimize []bool
	fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
		require.Equal(t, fastletapi.SnapshotKindCheckpoint, req.Snapshot.Kind)
		recordedOptimize = append(recordedOptimize, req.Snapshot.Optimize)
		return &fastletapi.CreateSnapshotResponse{
			Disposition: fastletapi.CreateDispositionCreated,
			Snapshot: &fastletapi.SnapshotStatus{
				SnapshotID:      "snap-" + req.Identity.SnapshotUID,
				Phase:           fastletapi.SnapshotPhasePublishing,
				LocalConsumable: true,
				ManifestRef:     "oci://registry.example/checkpoints/opt@sha256:111",
				ArtifactDigest:  "sha256:111",
				SizeBytes:       1024,
			},
		}, nil
	}

	// Pause 1 with Optimize=true forwards Optimize=true to Fastlet and persists it in PauseRecord.
	_, err = server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		RequestId: "pause-opt-1",
		Sandbox:   &fastpathv2.SandboxReference{NamespacedName: &fastpathv2.NamespacedName{Namespace: "default", Name: "sandbox-opt-cycle"}, ExpectedUid: created.Sandbox.Identity.Uid},
		Optimize:  true,
	})
	require.NoError(t, err)
	require.Equal(t, []bool{true}, recordedOptimize)

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
	pauseRec, err := lifecycle.ReadPause(&persisted)
	require.NoError(t, err)
	require.NotNil(t, pauseRec)
	require.True(t, pauseRec.Optimize)

	// Reconciler handoff reading the same CR via Orchestrator.CreateCheckpoint also sees Optimize=true.
	handoffSB := persisted.DeepCopy()
	env := assignment.AssignmentEnvelope{
		Version:             assignment.AssignmentEnvelopeVersion,
		FastletName:         persisted.Status.Runtime.Checkpoint.FastletName,
		FastletPodUID:       string(persisted.Status.Runtime.Checkpoint.FastletPodUID),
		Attempt:             persisted.Status.Runtime.Checkpoint.AssignmentAttempt,
		InstanceGeneration:  persisted.Status.Runtime.Checkpoint.InstanceGeneration,
		RouteGeneration:     persisted.Status.DataPlane.RouteGeneration,
		RuntimeInstanceID:   persisted.Status.Runtime.Checkpoint.RuntimeInstanceID,
		RuntimeProfileHash:  "rt-hash",
		ResourceProfileHash: "res-hash",
		InfraRevision:       "rev-1",
	}
	require.NoError(t, assignment.SetAssignmentAnnotation(handoffSB, env))
	handoffSB.Status.Placement = env.StatusPlacement()
	handoffSB.Status.Runtime.Generation = env.InstanceGeneration
	handoffSB.Status.DataPlane.RouteGeneration = env.RouteGeneration
	_, err = server.Orchestrator.CreateCheckpoint(context.Background(), handoffSB, "ckpt-handoff")
	require.NoError(t, err)
	require.Equal(t, []bool{true, true}, recordedOptimize)

	// Resume clears PauseRecord, and a subsequent default Pause sends Optimize=false (non-sticky).
	_, err = server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		RequestId: "resume-opt-1",
		Sandbox:   expectedReference("sandbox-opt-cycle", "default"),
	})
	require.NoError(t, err)

	require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
	afterResumePause, err := lifecycle.ReadPause(&persisted)
	require.NoError(t, err)
	require.Nil(t, afterResumePause)

	_, err = server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		RequestId: "pause-default-2",
		Sandbox:   expectedReference("sandbox-opt-cycle", "default"),
	})
	require.NoError(t, err)
	require.Equal(t, []bool{true, true, false}, recordedOptimize)
}
