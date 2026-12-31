package reconciler

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"oras.land/oras-go/v2/registry/remote/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/lifecycle"
	orchestration "fast-sandbox/internal/controlplane/orchestrator"
	"fast-sandbox/internal/controlplane/placement"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
)

func TestStablePausedSandboxScheduling(t *testing.T) {
	now := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	pastRuntime := metav1.NewTime(now.Add(-time.Hour))
	pausedAt := metav1.NewTime(now)
	for _, tc := range []struct {
		name         string
		publishState apiv1alpha2.CheckpointPublishState
		retention    *apiv1alpha2.PausedRetentionPolicy
		expireTime   *metav1.Time
		clock        time.Time
		want         ctrl.Result
		expired      bool
	}{
		{
			name:         "unlimited retention stays idle",
			publishState: apiv1alpha2.CheckpointPublishStatePublished,
			retention:    &apiv1alpha2.PausedRetentionPolicy{Mode: apiv1alpha2.PausedRetentionModeUnlimited},
			clock:        now,
		},
		{
			name:       "unlimited ignores past runtime expireTime",
			retention:  &apiv1alpha2.PausedRetentionPolicy{Mode: apiv1alpha2.PausedRetentionModeUnlimited},
			expireTime: &pastRuntime,
			clock:      now,
		},
		{
			name:       "duration retention future deadline caps requeue at PausedRequeueInterval",
			retention:  &apiv1alpha2.PausedRetentionPolicy{Mode: apiv1alpha2.PausedRetentionModeDuration, Duration: &metav1.Duration{Duration: 2 * time.Hour}},
			expireTime: &pastRuntime,
			clock:      now,
			want:       ctrl.Result{RequeueAfter: PausedRequeueInterval},
		},
		{
			name:      "duration retention imminent deadline wakes on exact remaining duration",
			retention: &apiv1alpha2.PausedRetentionPolicy{Mode: apiv1alpha2.PausedRetentionModeDuration, Duration: &metav1.Duration{Duration: 2 * time.Minute}},
			clock:     now.Add(2*time.Minute - time.Second),
			want:      ctrl.Result{RequeueAfter: time.Second},
		},
		{
			name:      "duration retention due expires checkpoint",
			retention: &apiv1alpha2.PausedRetentionPolicy{Mode: apiv1alpha2.PausedRetentionModeDuration, Duration: &metav1.Duration{Duration: 2 * time.Minute}},
			clock:     now.Add(2 * time.Minute),
			expired:   true,
		},
		{
			name:      "duration retention past expires checkpoint",
			retention: &apiv1alpha2.PausedRetentionPolicy{Mode: apiv1alpha2.PausedRetentionModeDuration, Duration: &metav1.Duration{Duration: 2 * time.Minute}},
			clock:     now.Add(2*time.Minute + time.Second),
			expired:   true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reconciler, current := seedPausedControllerSandbox(t, func(sandbox *apiv1alpha2.Sandbox) {
				sandbox.Spec.ExpireTime = tc.expireTime
				sandbox.Spec.PausedRetention = tc.retention
				sandbox.Status.Runtime.Checkpoint.PublishState = tc.publishState
				sandbox.Status.Runtime.Checkpoint.PausedAt = &pausedAt
				_, err := lifecycle.AcceptPause(sandbox, "", now, reconcilerRetentionConfig(nil))
				require.NoError(t, err)
				if pause, readErr := lifecycle.ReadPause(sandbox); readErr == nil && pause != nil {
					sandbox.Status.Runtime.PausedExpireTime = pause.PausedExpireTime.DeepCopy()
				}
			})
			reconciler.Now = func() time.Time { return tc.clock }

			result, err := reconciler.Reconcile(t.Context(), requestFor(current.Name))
			require.NoError(t, err)
			require.Equal(t, tc.want, result)
			if tc.expired {
				requirePausedSandboxExpired(t, reconciler, current.Name)
			} else {
				require.Equal(t, current, getControllerSandbox(t, reconciler, current.Name))
			}
		})
	}
}

func reconcilerRetentionConfig(r *SandboxReconciler) lifecycle.RetentionConfig {
	if r == nil {
		return lifecycle.DefaultRetentionConfig()
	}
	return r.retentionConfig()
}

func TestPausedSandboxRechecksRetentionAfterWallClockJump(t *testing.T) {
	now := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	pausedAt := metav1.NewTime(now)
	reconciler, current := seedPausedControllerSandbox(t, func(sandbox *apiv1alpha2.Sandbox) {
		sandbox.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{
			Mode:     apiv1alpha2.PausedRetentionModeDuration,
			Duration: &metav1.Duration{Duration: 4 * time.Hour},
		}
		sandbox.Status.Runtime.Checkpoint.PausedAt = &pausedAt
		_, err := lifecycle.AcceptPause(sandbox, "", now, lifecycle.DefaultRetentionConfig())
		require.NoError(t, err)
		if pause, readErr := lifecycle.ReadPause(sandbox); readErr == nil && pause != nil {
			sandbox.Status.Runtime.PausedExpireTime = pause.PausedExpireTime.DeepCopy()
		}
	})
	reconciler.Now = func() time.Time { return now }

	request := requestFor(current.Name)
	result, err := reconciler.Reconcile(t.Context(), request)
	require.NoError(t, err)
	require.Equal(t, ctrl.Result{RequeueAfter: PausedRequeueInterval}, result)
	require.Equal(t, current, getControllerSandbox(t, reconciler, current.Name))

	// Run the scheduled recheck with the wall clock now past paused retention.
	now = now.Add(4*time.Hour + time.Second)
	result, err = reconciler.Reconcile(t.Context(), request)
	require.NoError(t, err)
	require.Equal(t, ctrl.Result{}, result)
	requirePausedSandboxExpired(t, reconciler, current.Name)
}

func TestPausedSandboxStillPollsUntilConverged(t *testing.T) {
	now := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name      string
		configure func(*apiv1alpha2.Sandbox)
	}{
		{name: "missing checkpoint", configure: func(sandbox *apiv1alpha2.Sandbox) {
			sandbox.Status.Runtime.Checkpoint = nil
		}},
		{name: "checkpoint still publishing", configure: func(sandbox *apiv1alpha2.Sandbox) {
			sandbox.Status.Runtime.Checkpoint.PublishState = apiv1alpha2.CheckpointPublishStatePublishing
		}},
		{name: "placement UID remains", configure: func(sandbox *apiv1alpha2.Sandbox) {
			sandbox.Status.Placement.FastletPodUID = "pod-a"
		}},
		{name: "recovery remains", configure: func(sandbox *apiv1alpha2.Sandbox) {
			sandbox.Status.Placement.Recovery = &apiv1alpha2.RecoveryStatus{}
		}},
		{name: "assignment annotation remains", configure: func(sandbox *apiv1alpha2.Sandbox) {
			sandbox.Annotations[assignment.AnnotationAssignment] = `{"fastletName":"fastlet-a"}`
		}},
		{name: "bootstrap affinity remains", configure: func(sandbox *apiv1alpha2.Sandbox) {
			sandbox.Annotations[assignment.AnnotationPlacementAffinity] = `{"mode":"Required","fastletName":"fastlet-a","fastletPodUid":"pod-a","sourceSnapshotName":"publishing-source"}`
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reconciler, current := seedPausedControllerSandbox(t, func(sandbox *apiv1alpha2.Sandbox) {
				sandbox.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{Mode: apiv1alpha2.PausedRetentionModeUnlimited}
				_, err := lifecycle.AcceptPause(sandbox, "", now, lifecycle.DefaultRetentionConfig())
				require.NoError(t, err)
				tc.configure(sandbox)
			})
			reconciler.Now = func() time.Time { return now }
			result, err := reconciler.Reconcile(t.Context(), requestFor(current.Name))
			require.NoError(t, err)
			require.Equal(t, ctrl.Result{RequeueAfter: ReadyRequeueInterval}, result)
			require.Equal(t, current, getControllerSandbox(t, reconciler, current.Name))
		})
	}
}

func TestPausedSandboxRetriesPlacementRepair(t *testing.T) {
	now := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	reconciler, current := seedPausedControllerSandbox(t, func(sandbox *apiv1alpha2.Sandbox) {
		sandbox.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{Mode: apiv1alpha2.PausedRetentionModeUnlimited}
		_, err := lifecycle.AcceptPause(sandbox, "", now, lifecycle.DefaultRetentionConfig())
		require.NoError(t, err)
		sandbox.Status.Placement.FastletName = "fastlet-a"
		sandbox.Status.Placement.FastletPodUID = "pod-a"
	})
	reconciler.Now = func() time.Time { return now }
	base := reconciler.Orchestrator.Client
	writeErr := errors.New("cannot persist placement repair")
	reconciler.Orchestrator.Client = interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
			return writeErr
		},
	})
	request := requestFor(current.Name)
	result, err := reconciler.Reconcile(t.Context(), request)
	require.ErrorIs(t, err, writeErr)
	require.Equal(t, ctrl.Result{}, result)
	require.Equal(t, current, getControllerSandbox(t, reconciler, current.Name))

	reconciler.Orchestrator.Client = base
	result, err = reconciler.Reconcile(t.Context(), request)
	require.NoError(t, err)
	require.Equal(t, ctrl.Result{RequeueAfter: ReadyRequeueInterval}, result)
	current = getControllerSandbox(t, reconciler, current.Name)
	require.Equal(t, apiv1alpha2.PlacementStatus{Attempt: 1}, current.Status.Placement)
	result, err = reconciler.Reconcile(t.Context(), request)
	require.NoError(t, err)
	require.Equal(t, ctrl.Result{}, result)
	require.Equal(t, current, getControllerSandbox(t, reconciler, current.Name))
}

func seedPausedControllerSandbox(t *testing.T, configure func(*apiv1alpha2.Sandbox)) (*SandboxReconciler, *apiv1alpha2.Sandbox) {
	t.Helper()
	reconciler, _, _, sandbox := newControllerHarness(t)
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Finalizers = []string{FinalizerName}
	current.Spec.State = apiv1alpha2.SandboxStatePaused
	current.Status.Placement.Attempt = 1
	current.Status.Runtime.State = apiv1alpha2.RuntimePaused
	current.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
		CheckpointID: "ckpt-paused", ManifestRef: "s3://bucket/paused/manifest.json",
		PublishState: apiv1alpha2.CheckpointPublishStatePublished,
	}
	configure(current)
	status := current.Status
	require.NoError(t, reconciler.Update(t.Context(), current))
	current.Status = status
	require.NoError(t, reconciler.Status().Update(t.Context(), current))
	// Any Fastlet call fails the test, including calls the harness does not count.
	reconciler.Orchestrator.FastletClient = struct{ orchestration.FastletClient }{}
	return reconciler, current
}

func requirePausedSandboxExpired(t *testing.T, reconciler *SandboxReconciler, name string) {
	t.Helper()
	current := getControllerSandbox(t, reconciler, name)
	require.Equal(t, apiv1alpha2.RuntimeStopped, current.Status.Runtime.State)
	require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, orchestration.ReasonExpired))
	require.Nil(t, current.Status.Runtime.Checkpoint)
}

func TestPauseEntersRuntimePublishingOnLocalConsumableAndKeepsUploadTask(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	placementStatus := apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
	current := seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), placementStatus)
	fastlet.runtimes[string(current.UID)] = "running"
	fastlet.snapshotCreateStatus = &fastletapi.SnapshotStatus{
		Phase:           fastletapi.SnapshotPhasePublishing,
		LocalConsumable: true,
		ManifestRef:     "oci://registry.example/ckpt@sha256:pub1",
		ArtifactDigest:  "sha256:pub1",
		SizeBytes:       2048,
	}
	fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
		Phase:           fastletapi.SnapshotPhasePublishing,
		LocalConsumable: true,
		ManifestRef:     "oci://registry.example/ckpt@sha256:pub1",
		ArtifactDigest:  "sha256:pub1",
		SizeBytes:       2048,
	}
	current.Finalizers = []string{FinalizerName}
	current.Spec.State = apiv1alpha2.SandboxStatePaused
	current.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{Mode: apiv1alpha2.PausedRetentionModeUnlimited}
	require.NoError(t, reconciler.Update(context.Background(), current))

	// First reconcile captures Publishing+LocalConsumable, persists checkpoint
	// with pinned source fence, releases source runtime + assignment, and
	// transitions to RuntimePublishing without deleting the Fastlet task.
	res, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Positive(t, res.RequeueAfter)

	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimePublishing, current.Status.Runtime.State)
	require.Equal(t, apiv1alpha2.DataPlaneUnavailable, current.Status.DataPlane.State)
	require.Empty(t, current.Status.Placement.FastletName)
	envelope, envErr := assignment.AssignmentFromAnnotation(current)
	require.NoError(t, envErr)
	require.Nil(t, envelope)

	cp := current.Status.Runtime.Checkpoint
	require.NotNil(t, cp)
	require.Equal(t, apiv1alpha2.CheckpointPublishStatePublishing, cp.PublishState)
	require.Equal(t, "oci://registry.example/ckpt@sha256:pub1", cp.ManifestRef)
	require.Equal(t, "sha256:pub1", cp.ArtifactDigest)
	require.Equal(t, int64(2048), cp.SizeBytes)
	require.Equal(t, "fastlet-a", cp.FastletName)
	require.Equal(t, types.UID("pod-a"), cp.FastletPodUID)
	require.Equal(t, "runtime-a", cp.RuntimeInstanceID)
	require.Equal(t, int64(1), cp.InstanceGeneration)
	require.Equal(t, int64(1), cp.AssignmentAttempt)
	require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, "Publishing"))
	require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionSuspended, metav1.ConditionFalse, "CheckpointLocalPublishing"))

	fastlet.mu.Lock()
	require.Equal(t, 1, fastlet.deleteCall, "source VM must be released immediately on Publishing")
	require.Zero(t, fastlet.snapshotDeleteCall, "background Publishing upload task must not be deleted")
	fastlet.mu.Unlock()

	// While upload is still Publishing, reconcilePublishingPause stays Publishing.
	res, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Positive(t, res.RequeueAfter)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimePublishing, current.Status.Runtime.State)

	// Once ObserveCheckpoint reports Succeeded, promote to RuntimePaused (Published)
	// and clean up the Fastlet task record via the detached pinned fence.
	fastlet.mu.Lock()
	fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
		Phase:          fastletapi.SnapshotPhaseSucceeded,
		ManifestRef:    "oci://registry.example/ckpt@sha256:pub1",
		ArtifactDigest: "sha256:pub1",
		SizeBytes:      2048,
	}
	fastlet.mu.Unlock()

	res, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ctrl.Result{RequeueAfter: ReadyRequeueInterval}, res)

	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimePaused, current.Status.Runtime.State)
	require.NotNil(t, current.Status.Runtime.Checkpoint)
	require.Equal(t, apiv1alpha2.CheckpointPublishStatePublished, current.Status.Runtime.Checkpoint.PublishState)
	require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, "Suspended"))
	require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionSuspended, metav1.ConditionTrue, "CheckpointPublished"))

	fastlet.mu.Lock()
	require.Equal(t, 1, fastlet.snapshotDeleteCall)
	require.NotNil(t, fastlet.lastSnapshotDelete)
	require.False(t, fastlet.lastSnapshotDelete.CancelPublishing)
	require.Equal(t, "runtime-a", fastlet.lastSnapshotDelete.Identity.Sandbox.RuntimeInstanceID)
	fastlet.mu.Unlock()

	res, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ctrl.Result{}, res)
}

func TestPauseLocalConsumableFalseWaitsForSucceededBeforeRelease(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	now := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	reconciler.Now = func() time.Time { return now }
	placementStatus := apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
	current := seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), placementStatus)
	fastlet.runtimes[string(current.UID)] = "running"
	fastlet.snapshotCreateStatus = &fastletapi.SnapshotStatus{
		Phase:           fastletapi.SnapshotPhasePublishing,
		LocalConsumable: false,
	}
	fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
		Phase:           fastletapi.SnapshotPhasePublishing,
		LocalConsumable: false,
	}
	current.Finalizers = []string{FinalizerName}
	current.Spec.State = apiv1alpha2.SandboxStatePaused
	deadline := metav1.NewTime(now.Add(time.Minute))
	current.Spec.ExpireTime = &deadline
	require.NoError(t, reconciler.Update(context.Background(), current))

	// LocalConsumable=false keeps RuntimePausing and leaves source VM alive.
	_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimePausing, current.Status.Runtime.State)
	require.Nil(t, current.Status.Runtime.Checkpoint)
	require.Equal(t, "fastlet-a", current.Status.Placement.FastletName)
	fastlet.mu.Lock()
	require.Zero(t, fastlet.deleteCall)
	fastlet.mu.Unlock()

	// Once Succeeded arrives, release source VM and enter RuntimePaused directly.
	fastlet.mu.Lock()
	fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
		Phase:          fastletapi.SnapshotPhaseSucceeded,
		ManifestRef:    "s3://bucket/publish/legacy/manifest.json",
		ArtifactDigest: "sha256:legacy",
		SizeBytes:      512,
	}
	fastlet.mu.Unlock()

	res, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ctrl.Result{RequeueAfter: ReadyRequeueInterval}, res)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimePaused, current.Status.Runtime.State)
	require.NotNil(t, current.Status.Runtime.Checkpoint)
	require.Equal(t, apiv1alpha2.CheckpointPublishStatePublished, current.Status.Runtime.Checkpoint.PublishState)
	require.Empty(t, current.Status.Placement.FastletName)
	require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionSuspended, metav1.ConditionTrue, "CheckpointPublished"))
	fastlet.mu.Lock()
	require.Equal(t, 1, fastlet.deleteCall)
	require.Equal(t, 1, fastlet.snapshotDeleteCall)
	fastlet.mu.Unlock()

	res, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ctrl.Result{RequeueAfter: PausedRequeueInterval}, res)
}

func TestReconcilePublishingPauseFailureAndPodLossModes(t *testing.T) {
	seedPublishingSandbox := func(t *testing.T) (*SandboxReconciler, *controllerRegistry, *controllerFastlet, *apiv1alpha2.Sandbox) {
		t.Helper()
		reconciler, registry, fastlet, sandbox := newControllerHarness(t)
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		current.Finalizers = []string{FinalizerName}
		current.Spec.State = apiv1alpha2.SandboxStatePaused
		require.NoError(t, reconciler.Update(context.Background(), current))
		now := metav1.Now()
		current = getControllerSandbox(t, reconciler, sandbox.Name)
		current.Status = apiv1alpha2.SandboxStatus{
			Runtime: apiv1alpha2.RuntimeStatus{
				State: apiv1alpha2.RuntimePublishing, Generation: 1, PauseAttempt: 1,
				Checkpoint: &apiv1alpha2.CheckpointStatus{
					CheckpointID:       "ckpt-pub",
					ManifestRef:        "oci://registry.example/ckpt@sha256:abc",
					ArtifactDigest:     "sha256:abc",
					SizeBytes:          1024,
					PausedAt:           &now,
					FastletName:        "fastlet-a",
					FastletPodUID:      "pod-a",
					PublishState:       apiv1alpha2.CheckpointPublishStatePublishing,
					RuntimeInstanceID:  "runtime-a",
					InstanceGeneration: 1,
					AssignmentAttempt:  1,
				},
			},
			DataPlane: apiv1alpha2.DataPlaneStatus{State: apiv1alpha2.DataPlaneUnavailable, RouteGeneration: 2},
		}
		require.NoError(t, reconciler.Status().Update(context.Background(), current))
		return reconciler, registry, fastlet, current
	}

	t.Run("task-failed", func(t *testing.T) {
		reconciler, _, fastlet, sandbox := seedPublishingSandbox(t)
		fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
			Phase:   fastletapi.SnapshotPhaseFailed,
			Message: "registry upload exceeded deadline",
		}
		res, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		require.Zero(t, res.RequeueAfter)
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeFailed, current.Status.Runtime.State)
		require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, ReasonCheckpointPublishLost))
		require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionSuspended, metav1.ConditionFalse, ReasonCheckpointPublishLost))

		// Subsequent reconcile preserves terminal CheckpointPublishLost without overwriting it.
		_, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		current = getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeFailed, current.Status.Runtime.State)
		require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, ReasonCheckpointPublishLost))
	})

	t.Run("task-not-found-after-fastlet-restart", func(t *testing.T) {
		reconciler, _, fastlet, sandbox := seedPublishingSandbox(t)
		fastlet.snapshotInspectErr = &fastletapi.FastletError{Code: fastletapi.ErrorNotFound, Message: "task missing"}
		_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeFailed, current.Status.Runtime.State)
		require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, ReasonCheckpointPublishLost))
	})

	t.Run("transient-network-error-while-pod-alive-keeps-polling", func(t *testing.T) {
		reconciler, _, fastlet, sandbox := seedPublishingSandbox(t)
		fastlet.snapshotInspectErr = errors.New("connection reset by peer")
		res, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		require.Positive(t, res.RequeueAfter)
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimePublishing, current.Status.Runtime.State)
	})

	t.Run("source-pod-deleted-marks-checkpoint-publish-lost", func(t *testing.T) {
		reconciler, registry, _, sandbox := seedPublishingSandbox(t)
		delete(registry.fastlets, placement.NewFastletID("default", "fastlet-a"))
		var pod corev1.Pod
		require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "fastlet-a"}, &pod))
		require.NoError(t, reconciler.Delete(context.Background(), &pod))

		_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeFailed, current.Status.Runtime.State)
		require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, ReasonCheckpointPublishLost))
	})

	t.Run("source-pod-recreated-with-new-uid-marks-checkpoint-publish-lost", func(t *testing.T) {
		reconciler, registry, _, sandbox := seedPublishingSandbox(t)
		delete(registry.fastlets, placement.NewFastletID("default", "fastlet-a"))
		var pod corev1.Pod
		require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "fastlet-a"}, &pod))
		require.NoError(t, reconciler.Delete(context.Background(), &pod))
		require.NoError(t, reconciler.Create(context.Background(), &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "fastlet-a", Namespace: "default", UID: "pod-a-recreated"},
		}))

		_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeFailed, current.Status.Runtime.State)
		require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, ReasonCheckpointPublishLost))
	})
}

func TestResumePublishingCheckpointRetriesPromotesCancelsAndHandlesPodLoss(t *testing.T) {
	seedResumingPublishing := func(t *testing.T) (*SandboxReconciler, *controllerRegistry, *controllerFastlet, *apiv1alpha2.Sandbox) {
		t.Helper()
		reconciler, registry, fastlet, sandbox := newControllerHarness(t)
		var pool apiv1alpha2.SandboxPool
		require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "pool-a"}, &pool))
		require.NoError(t, reconciler.Create(context.Background(), &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "fastlet-b", Namespace: "default", UID: "pod-b"},
		}))
		second := placement.FastletInfo{
			ID: placement.NewFastletID("default", "fastlet-b"), PodName: "fastlet-b", PodUID: "pod-b", PodIP: "10.0.0.2", NodeName: "node-b",
			RuntimeName: apiv1alpha2.RuntimeContainer, RuntimeProfileHash: "container-runtime-profile-v1",
			ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-minimal-v1", InfraReady: true,
		}
		registry.candidates = append(registry.candidates, second)
		registry.fastlets[second.ID] = second
		fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
			Phase:           fastletapi.SnapshotPhasePublishing,
			LocalConsumable: true,
			ManifestRef:     "oci://registry.example/ckpt@sha256:pub",
			ArtifactDigest:  "sha256:pub",
			SizeBytes:       1024,
		}

		current := getControllerSandbox(t, reconciler, sandbox.Name)
		current.Finalizers = []string{FinalizerName}
		current.Spec.State = apiv1alpha2.SandboxStateRunning
		require.NoError(t, reconciler.Update(context.Background(), current))
		current = getControllerSandbox(t, reconciler, sandbox.Name)
		current.Status = apiv1alpha2.SandboxStatus{
			Runtime: apiv1alpha2.RuntimeStatus{
				State: apiv1alpha2.RuntimePublishing, Generation: 1, PauseAttempt: 1,
				Checkpoint: &apiv1alpha2.CheckpointStatus{
					CheckpointID:       "ckpt-pub",
					ManifestRef:        "oci://registry.example/ckpt@sha256:pub",
					ArtifactDigest:     "sha256:pub",
					SizeBytes:          1024,
					FastletName:        "fastlet-b",
					FastletPodUID:      "pod-b",
					PublishState:       apiv1alpha2.CheckpointPublishStatePublishing,
					RuntimeInstanceID:  "runtime-prev",
					InstanceGeneration: 1,
					AssignmentAttempt:  1,
				},
			},
			DataPlane: apiv1alpha2.DataPlaneStatus{State: apiv1alpha2.DataPlaneUnavailable, RouteGeneration: 2},
		}
		require.NoError(t, reconciler.Status().Update(context.Background(), current))
		return reconciler, registry, fastlet, current
	}

	t.Run("full-and-not-ready-stay-resuming-then-opportunistically-promote-cross-node", func(t *testing.T) {
		reconciler, registry, fastlet, sandbox := seedResumingPublishing(t)

		// Source fastlet full -> stays RuntimeResuming with AffinityFastletFull, never drifts to fastlet-a.
		registry.requiredErr = &placement.AffinityRejectionError{
			Reason:      placement.AffinityFastletFull,
			FastletName: "fastlet-b",
			PodUID:      "pod-b",
			Message:     "fastlet-b has no free slots",
		}
		res, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		require.Equal(t, PauseRetryInterval, res.RequeueAfter)
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeResuming, current.Status.Runtime.State)
		require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, string(placement.AffinityFastletFull)))
		require.Empty(t, current.Status.Placement.FastletName)

		// Source fastlet NotReady -> stays RuntimeResuming with AffinityFastletUnavailable, never drifts.
		registry.requiredErr = &placement.AffinityRejectionError{
			Reason:      placement.AffinityFastletNotReady,
			FastletName: "fastlet-b",
			PodUID:      "pod-b",
			Message:     "fastlet-b is draining",
		}
		res, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		require.Equal(t, PauseRetryInterval, res.RequeueAfter)
		current = getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeResuming, current.Status.Runtime.State)
		require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, ReasonAffinityFastletUnavailable))
		require.Empty(t, current.Status.Placement.FastletName)

		// Background upload completes while fastlet-b is still excluded from preferred placement ->
		// opportunistic promotion flips PublishState=Published and resumes cross-node onto fastlet-a.
		fastlet.mu.Lock()
		fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
			Phase:          fastletapi.SnapshotPhaseSucceeded,
			ManifestRef:    "oci://registry.example/ckpt@sha256:pub",
			ArtifactDigest: "sha256:pub",
			SizeBytes:      1024,
		}
		fastlet.mu.Unlock()
		// Keep fastlet-b in registry.fastlets for ObserveCheckpoint, but remove from eligible candidates
		// so cross-node fallback selects fastlet-a.
		registry.candidates = registry.candidates[:1]
		registry.requiredErr = nil

		_, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		current = getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
		require.Equal(t, "fastlet-a", current.Status.Placement.FastletName)
		require.Nil(t, current.Status.Runtime.Checkpoint)
		fastlet.mu.Lock()
		require.NotNil(t, fastlet.lastCreateRequest)
		require.False(t, fastlet.lastCreateRequest.Sandbox.LocalOnly, "promoted Published resume must allow remote pull")
		require.Equal(t, 1, fastlet.snapshotDeleteCall)
		require.False(t, fastlet.lastSnapshotDelete.CancelPublishing)
		fastlet.mu.Unlock()
	})

	t.Run("permanent-pod-loss-marks-checkpoint-publish-lost", func(t *testing.T) {
		reconciler, registry, _, sandbox := seedResumingPublishing(t)
		// Remove fastlet-b from both registry and Kubernetes Pods.
		registry.candidates = registry.candidates[:1]
		delete(registry.fastlets, placement.NewFastletID("default", "fastlet-b"))
		var pod corev1.Pod
		require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "fastlet-b"}, &pod))
		require.NoError(t, reconciler.Delete(context.Background(), &pod))

		res, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		require.Zero(t, res.RequeueAfter)
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeFailed, current.Status.Runtime.State)
		require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, ReasonCheckpointPublishLost))
		require.Empty(t, current.Status.Placement.FastletName, "must never silently cold-boot on fastlet-a")
	})

	t.Run("ready-resume-cancels-superseded-publishing-upload", func(t *testing.T) {
		reconciler, _, fastlet, sandbox := seedResumingPublishing(t)
		// Inject a cancel error to verify cancellation is strictly best-effort and does not affect Ready.
		fastlet.snapshotDeleteErr = errors.New("transient cancel failure")

		_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)

		current := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
		require.Equal(t, "fastlet-b", current.Status.Placement.FastletName)
		require.Nil(t, current.Status.Runtime.Checkpoint)

		fastlet.mu.Lock()
		require.NotNil(t, fastlet.lastCreateRequest)
		require.True(t, fastlet.lastCreateRequest.Sandbox.LocalOnly)
		require.Equal(t, 1, fastlet.snapshotDeleteCall)
		require.NotNil(t, fastlet.lastSnapshotDelete)
		require.True(t, fastlet.lastSnapshotDelete.CancelPublishing, "resuming a Publishing checkpoint must cancel the superseded background upload")
		require.Equal(t, "ckpt-pub", fastlet.lastSnapshotDelete.Identity.SnapshotUID)
		require.Equal(t, "runtime-prev", fastlet.lastSnapshotDelete.Identity.Sandbox.RuntimeInstanceID)
		fastlet.mu.Unlock()
	})

	t.Run("local-artifact-unavailable-marks-lost-when-upload-failed", func(t *testing.T) {
		reconciler, _, fastlet, sandbox := seedResumingPublishing(t)
		fastlet.ensureErr = &fastletapi.FastletError{Code: fastletapi.ErrorLocalArtifactUnavailable, Message: "local manifest missing"}
		// First observe before assign sees Publishing; once Ensure fails with LocalArtifactUnavailable,
		// switch ObserveCheckpoint to Failed to confirm lost artifact + failed upload -> CheckpointPublishLost.
		_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeResuming, current.Status.Runtime.State)

		fastlet.mu.Lock()
		fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{Phase: fastletapi.SnapshotPhaseFailed, Message: "upload aborted"}
		fastlet.mu.Unlock()

		_, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		current = getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeFailed, current.Status.Runtime.State)
		require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, ReasonCheckpointPublishLost))
	})

	t.Run("blocked-resume-marks-lost-when-publishing-task-fails-or-vanishes", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			inspectResp *fastletapi.SnapshotStatus
			inspectErr  error
		}{
			{
				name:        "task-failed",
				inspectResp: &fastletapi.SnapshotStatus{Phase: fastletapi.SnapshotPhaseFailed, Message: "upload deadline exceeded"},
			},
			{
				name:       "task-not-found",
				inspectErr: &fastletapi.FastletError{Code: fastletapi.ErrorNotFound, Message: "checkpoint task lost"},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				reconciler, registry, fastlet, sandbox := seedResumingPublishing(t)
				// Source Pod stays alive, but placement is blocked by capacity.
				registry.requiredErr = &placement.AffinityRejectionError{
					Reason:      placement.AffinityFastletFull,
					FastletName: "fastlet-b",
					PodUID:      "pod-b",
					Message:     "fastlet-b has no free slots",
				}
				fastlet.mu.Lock()
				fastlet.snapshotInspectStatus = tc.inspectResp
				fastlet.snapshotInspectErr = tc.inspectErr
				fastlet.mu.Unlock()

				res, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
				require.NoError(t, err)
				require.Zero(t, res.RequeueAfter)
				current := getControllerSandbox(t, reconciler, sandbox.Name)
				require.Equal(t, apiv1alpha2.RuntimeFailed, current.Status.Runtime.State)
				require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, ReasonCheckpointPublishLost))
				require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionSuspended, metav1.ConditionFalse, ReasonCheckpointPublishLost))
			})
		}
	})
}

func TestFastPathPauseActiveYieldsReconcileUntilRelease(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	placementStatus := apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
	current := seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), placementStatus)
	fastlet.runtimes[string(current.UID)] = "running"
	current.Finalizers = []string{FinalizerName}
	current.Spec.State = apiv1alpha2.SandboxStatePaused
	current.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{Mode: apiv1alpha2.PausedRetentionModeUnlimited}
	require.NoError(t, reconciler.Update(context.Background(), current))

	release := reconciler.Orchestrator.BeginFastPathPause(client.ObjectKeyFromObject(current))
	res, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ObservationPollInterval, res.RequeueAfter)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State, "reconciler must not mutate status while FastPathPauseActive")
	fastlet.mu.Lock()
	require.Zero(t, fastlet.deleteCall)
	fastlet.mu.Unlock()

	release()
	_, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
	require.NoError(t, err)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimePausing, current.Status.Runtime.State)
}

func TestInFlightEnsureDoesNotClearFastPathPauseCheckpoint(t *testing.T) {
	t.Run("interleaved-while-fastpath-pause-active", func(t *testing.T) {
		reconciler, _, fastlet, sandbox := newControllerHarness(t)
		placementStatus := apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
		current := seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), placementStatus)
		current.Finalizers = []string{FinalizerName}
		require.NoError(t, reconciler.Update(context.Background(), current))
		fastlet.runtimes[string(current.UID)] = "running"

		// Simulate an in-flight reconcileEnsure that began while spec.state=Running,
		// then PauseSandbox acquires BeginFastPathPause, sets spec.state=Paused,
		// and persists status.runtime.checkpoint before reconcileEnsure writes status.
		var releasePause func()
		pauseInjected := false
		base := reconciler.Client
		wrapped := interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, c client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if !pauseInjected && name == "status" {
					pauseInjected = true
					releasePause = reconciler.Orchestrator.BeginFastPathPause(client.ObjectKeyFromObject(current))
					var live apiv1alpha2.Sandbox
					require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(current), &live))
					live.Spec.State = apiv1alpha2.SandboxStatePaused
					require.NoError(t, base.Update(ctx, &live))
					require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(current), &live))
					live.Status.Runtime.State = apiv1alpha2.RuntimePausing
					live.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
						CheckpointID:       "ckpt-inflight",
						ManifestRef:        "oci://registry.example/ckpt@sha256:inflight",
						ArtifactDigest:     "sha256:inflight",
						PublishState:       apiv1alpha2.CheckpointPublishStatePublishing,
						FastletName:        "fastlet-a",
						FastletPodUID:      "pod-a",
						RuntimeInstanceID:  "runtime-a",
						InstanceGeneration: 1,
						AssignmentAttempt:  1,
					}
					require.NoError(t, base.Status().Update(ctx, &live))
				}
				return c.SubResource(name).Update(ctx, obj, opts...)
			},
		})
		reconciler.Client = wrapped
		reconciler.Orchestrator.Client = wrapped

		_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		if releasePause != nil {
			releasePause()
		}

		persisted := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimePausing, persisted.Status.Runtime.State)
		require.NotNil(t, persisted.Status.Runtime.Checkpoint, "in-flight ensure must never wipe FastPath-persisted checkpoint")
		require.Equal(t, "ckpt-inflight", persisted.Status.Runtime.Checkpoint.CheckpointID)
	})

	t.Run("stale-ensure-status-write-after-pause-persisted-and-released", func(t *testing.T) {
		reconciler, _, fastlet, sandbox := newControllerHarness(t)
		placementStatus := apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
		assigned := seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), placementStatus)
		assigned.Finalizers = []string{FinalizerName}
		require.NoError(t, reconciler.Update(context.Background(), assigned))
		assigned = getControllerSandbox(t, reconciler, sandbox.Name)
		fastlet.runtimes[string(assigned.UID)] = "running"

		// FastPath finishes persisting checkpoint, releasing VM, clearing assignment,
		// and finalizing RuntimePublishing (and releases FastPathPauseActive).
		live := getControllerSandbox(t, reconciler, sandbox.Name)
		live.Spec.State = apiv1alpha2.SandboxStatePaused
		require.NoError(t, reconciler.Update(context.Background(), live))
		cleared, err := reconciler.Orchestrator.ClearAssignment(context.Background(), live, false)
		require.NoError(t, err)
		cleared.Status.Runtime.State = apiv1alpha2.RuntimePublishing
		cleared.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
			CheckpointID:   "ckpt-done",
			ManifestRef:    "oci://registry.example/ckpt@sha256:done",
			ArtifactDigest: "sha256:done",
			PublishState:   apiv1alpha2.CheckpointPublishStatePublishing,
			FastletName:    "fastlet-a",
			FastletPodUID:  "pod-a",
		}
		require.NoError(t, reconciler.Status().Update(context.Background(), cleared))

		// Stale in-flight reconcileEnsure tries to project pre-pause Ready status.
		staleObserved := controllerObservation(string(assigned.UID), "running")
		applied, err := reconciler.patchEnsureObservedStatus(context.Background(), assigned, staleObserved)
		require.NoError(t, err)
		require.False(t, applied, "stale ensure observation must be rejected once pause FSM took over")

		persisted := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimePublishing, persisted.Status.Runtime.State)
		require.NotNil(t, persisted.Status.Runtime.Checkpoint)
		require.Equal(t, "ckpt-done", persisted.Status.Runtime.Checkpoint.CheckpointID)
	})
}

func TestResumePublishingExplicitRescheduleAndAssignedUnavailable(t *testing.T) {
	seedAssignedResuming := func(t *testing.T) (*SandboxReconciler, *controllerRegistry, *controllerFastlet, *apiv1alpha2.Sandbox) {
		t.Helper()
		reconciler, registry, fastlet, sandbox := newControllerHarness(t)
		var pool apiv1alpha2.SandboxPool
		require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "pool-a"}, &pool))
		require.NoError(t, reconciler.Create(context.Background(), &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "fastlet-b", Namespace: "default", UID: "pod-b"},
		}))
		second := placement.FastletInfo{
			ID: placement.NewFastletID("default", "fastlet-b"), PodName: "fastlet-b", PodUID: "pod-b", PodIP: "10.0.0.2", NodeName: "node-b",
			RuntimeName: apiv1alpha2.RuntimeContainer, RuntimeProfileHash: "container-runtime-profile-v1",
			ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-minimal-v1", InfraReady: true,
		}
		registry.candidates = append(registry.candidates, second)
		registry.fastlets[second.ID] = second
		fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
			Phase:           fastletapi.SnapshotPhasePublishing,
			LocalConsumable: true,
			ManifestRef:     "oci://registry.example/ckpt@sha256:pub",
			ArtifactDigest:  "sha256:pub",
		}
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		current.Finalizers = []string{FinalizerName}
		current.Spec.State = apiv1alpha2.SandboxStateRunning
		require.NoError(t, reconciler.Update(context.Background(), current))
		current = getControllerSandbox(t, reconciler, sandbox.Name)
		current.Status = apiv1alpha2.SandboxStatus{
			Runtime: apiv1alpha2.RuntimeStatus{
				State: apiv1alpha2.RuntimePublishing, Generation: 1, PauseAttempt: 1,
				Checkpoint: &apiv1alpha2.CheckpointStatus{
					CheckpointID:       "ckpt-pub",
					ManifestRef:        "oci://registry.example/ckpt@sha256:pub",
					ArtifactDigest:     "sha256:pub",
					FastletName:        "fastlet-b",
					FastletPodUID:      "pod-b",
					PublishState:       apiv1alpha2.CheckpointPublishStatePublishing,
					RuntimeInstanceID:  "runtime-prev",
					InstanceGeneration: 1,
					AssignmentAttempt:  1,
				},
			},
			DataPlane: apiv1alpha2.DataPlaneStatus{State: apiv1alpha2.DataPlaneUnavailable, RouteGeneration: 2},
		}
		require.NoError(t, reconciler.Status().Update(context.Background(), current))
		return reconciler, registry, fastlet, current
	}

	for _, tc := range []struct {
		name       string
		code       fastletapi.FastletErrorCode
		wantReason string
	}{
		{name: "capacity-rejected", code: fastletapi.ErrorCapacityRejected, wantReason: string(placement.AffinityFastletFull)},
		{name: "draining", code: fastletapi.ErrorDraining, wantReason: ReasonAffinityFastletUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reconciler, _, fastlet, sandbox := seedAssignedResuming(t)
			fastlet.ensureErr = &fastletapi.CreateCallError{
				Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
				Failure:     &fastletapi.FastletError{Code: tc.code, Message: "fastlet busy", Retryable: true},
			}
			res, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
			require.NoError(t, err)
			require.Equal(t, PauseRetryInterval, res.RequeueAfter)
			current := getControllerSandbox(t, reconciler, sandbox.Name)
			require.Equal(t, apiv1alpha2.RuntimeResuming, current.Status.Runtime.State)
			require.Equal(t, "fastlet-b", current.Status.Placement.FastletName, "must never drift to fastlet-a")
			require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, tc.wantReason))
		})
	}

	t.Run("assigned-fastlet-unavailable-retries-while-pod-alive-then-fails-on-pod-loss", func(t *testing.T) {
		reconciler, registry, fastlet, sandbox := seedAssignedResuming(t)
		// First assign to fastlet-b (CreateSandbox rejected transiently so assignment sticks).
		fastlet.ensureErr = &fastletapi.FastletError{Code: fastletapi.ErrorInProgress, Message: "starting"}
		_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		fastlet.ensureErr = nil

		// Drop fastlet-b from registry while Pod still exists -> retryable AffinityFastletUnavailable.
		delete(registry.fastlets, placement.NewFastletID("default", "fastlet-b"))
		res, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		require.Equal(t, PauseRetryInterval, res.RequeueAfter)
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeResuming, current.Status.Runtime.State)
		require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, ReasonAffinityFastletUnavailable))

		// Delete Pod fastlet-b -> immediate CheckpointPublishLost (skipping recovery delay).
		var pod corev1.Pod
		require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "fastlet-b"}, &pod))
		require.NoError(t, reconciler.Delete(context.Background(), &pod))
		_, err = reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		current = getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeFailed, current.Status.Runtime.State)
		require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, ReasonCheckpointPublishLost))
	})
}

func TestLifecycleTerminationCancelsPublishingCheckpointUpload(t *testing.T) {
	seedPublishing := func(t *testing.T) (*SandboxReconciler, *controllerFastlet, *apiv1alpha2.Sandbox) {
		t.Helper()
		reconciler, _, fastlet, sandbox := newControllerHarness(t)
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		current.Finalizers = []string{FinalizerName}
		current.Spec.State = apiv1alpha2.SandboxStatePaused
		require.NoError(t, reconciler.Update(context.Background(), current))
		current = getControllerSandbox(t, reconciler, sandbox.Name)
		current.Status.Runtime = apiv1alpha2.RuntimeStatus{
			State: apiv1alpha2.RuntimePublishing, Generation: 1, PauseAttempt: 1,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID:       "ckpt-cancel",
				ManifestRef:        "oci://registry.example/ckpt@sha256:cancel",
				ArtifactDigest:     "sha256:cancel",
				FastletName:        "fastlet-a",
				FastletPodUID:      "pod-a",
				PublishState:       apiv1alpha2.CheckpointPublishStatePublishing,
				RuntimeInstanceID:  "runtime-a",
				InstanceGeneration: 1,
				AssignmentAttempt:  1,
			},
		}
		require.NoError(t, reconciler.Status().Update(context.Background(), current))
		return reconciler, fastlet, current
	}

	t.Run("deletion", func(t *testing.T) {
		reconciler, fastlet, sandbox := seedPublishing(t)
		require.NoError(t, reconciler.Delete(context.Background(), sandbox))
		_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		fastlet.mu.Lock()
		require.NotNil(t, fastlet.lastSnapshotDelete)
		require.True(t, fastlet.lastSnapshotDelete.CancelPublishing)
		require.Equal(t, "ckpt-cancel", fastlet.lastSnapshotDelete.Identity.SnapshotUID)
		fastlet.mu.Unlock()
	})

	t.Run("expiration", func(t *testing.T) {
		reconciler, fastlet, sandbox := seedPublishing(t)
		past := metav1.NewTime(time.Now().Add(-2 * time.Minute))
		sandbox.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{
			Mode:     apiv1alpha2.PausedRetentionModeDuration,
			Duration: &metav1.Duration{Duration: time.Minute},
		}
		require.NoError(t, reconciler.Update(context.Background(), sandbox))
		sandbox = getControllerSandbox(t, reconciler, sandbox.Name)
		sandbox.Status.Runtime.Checkpoint.PausedAt = &past
		require.NoError(t, reconciler.Status().Update(context.Background(), sandbox))
		_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		fastlet.mu.Lock()
		require.NotNil(t, fastlet.lastSnapshotDelete)
		require.True(t, fastlet.lastSnapshotDelete.CancelPublishing)
		fastlet.mu.Unlock()
	})

	t.Run("reset", func(t *testing.T) {
		reconciler, fastlet, sandbox := seedPublishing(t)
		now := metav1.Now()
		sandbox.Spec.ResetRevision = &now
		require.NoError(t, reconciler.Update(context.Background(), sandbox))
		_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		fastlet.mu.Lock()
		require.NotNil(t, fastlet.lastSnapshotDelete)
		require.True(t, fastlet.lastSnapshotDelete.CancelPublishing)
		fastlet.mu.Unlock()
	})
}

func TestPublishingCheckpointRemoteOCIProbePromotesBeforeDeclaringLost(t *testing.T) {
	seedPublishing := func(t *testing.T, state apiv1alpha2.SandboxState, runtimeState apiv1alpha2.RuntimeState) (*SandboxReconciler, *controllerRegistry, *controllerFastlet, *apiv1alpha2.Sandbox) {
		t.Helper()
		reconciler, registry, fastlet, sandbox := newControllerHarness(t)
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		current.Finalizers = []string{FinalizerName}
		current.Spec.State = state
		require.NoError(t, reconciler.Update(context.Background(), current))
		now := metav1.Now()
		current = getControllerSandbox(t, reconciler, sandbox.Name)
		current.Status = apiv1alpha2.SandboxStatus{
			Runtime: apiv1alpha2.RuntimeStatus{
				State: runtimeState, Generation: 1, PauseAttempt: 1,
				Checkpoint: &apiv1alpha2.CheckpointStatus{
					CheckpointID:       "ckpt-probe",
					ManifestRef:        "oci://registry.example/ckpt@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
					ArtifactDigest:     "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
					SizeBytes:          2048,
					PausedAt:           &now,
					FastletName:        "fastlet-a",
					FastletPodUID:      "pod-a",
					PublishState:       apiv1alpha2.CheckpointPublishStatePublishing,
					RuntimeInstanceID:  "runtime-a",
					InstanceGeneration: 1,
					AssignmentAttempt:  1,
				},
			},
			DataPlane: apiv1alpha2.DataPlaneStatus{State: apiv1alpha2.DataPlaneUnavailable, RouteGeneration: 2},
		}
		require.NoError(t, reconciler.Status().Update(context.Background(), current))
		return reconciler, registry, fastlet, current
	}

	t.Run("pause-pod-lost-promotes-when-remote-exists", func(t *testing.T) {
		reconciler, registry, _, sandbox := seedPublishing(t, apiv1alpha2.SandboxStatePaused, apiv1alpha2.RuntimePublishing)
		delete(registry.fastlets, placement.NewFastletID("default", "fastlet-a"))
		var pod corev1.Pod
		require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "fastlet-a"}, &pod))
		require.NoError(t, reconciler.Delete(context.Background(), &pod))

		probeCalls := 0
		reconciler.ProbeRemoteCheckpoint = func(_ context.Context, _ *apiv1alpha2.Sandbox, _ *apiv1alpha2.CheckpointStatus) (bool, error) {
			probeCalls++
			return true, nil
		}

		_, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		require.Equal(t, 1, probeCalls)
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimePaused, current.Status.Runtime.State)
		require.Equal(t, apiv1alpha2.CheckpointPublishStatePublished, current.Status.Runtime.Checkpoint.PublishState)
		require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionSuspended, metav1.ConditionTrue, "CheckpointPublished"))
	})

	t.Run("pause-pod-lost-transient-remote-probe-error-requeues", func(t *testing.T) {
		reconciler, registry, _, sandbox := seedPublishing(t, apiv1alpha2.SandboxStatePaused, apiv1alpha2.RuntimePublishing)
		delete(registry.fastlets, placement.NewFastletID("default", "fastlet-a"))
		var pod corev1.Pod
		require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "fastlet-a"}, &pod))
		require.NoError(t, reconciler.Delete(context.Background(), &pod))

		reconciler.ProbeRemoteCheckpoint = func(_ context.Context, _ *apiv1alpha2.Sandbox, _ *apiv1alpha2.CheckpointStatus) (bool, error) {
			return false, errors.New("registry 503 temporary outage")
		}

		res, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		require.Equal(t, PauseRetryInterval, res.RequeueAfter)
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimePublishing, current.Status.Runtime.State)
	})

	t.Run("resume-pod-lost-promotes-and-resumes-on-other-fastlet", func(t *testing.T) {
		reconciler, registry, _, sandbox := seedPublishing(t, apiv1alpha2.SandboxStateRunning, apiv1alpha2.RuntimePublishing)
		var pool apiv1alpha2.SandboxPool
		require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "pool-a"}, &pool))
		other := placement.FastletInfo{
			ID: "fastlet-b", PodName: "fastlet-b", PodUID: "pod-b", PodIP: "10.0.0.2", NodeName: "node-b",
			RuntimeName: apiv1alpha2.RuntimeContainer, RuntimeProfileHash: "container-runtime-profile-v1",
			ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-minimal-v1", InfraReady: true,
		}
		registry.candidates = []placement.FastletInfo{other}
		registry.fastlets = map[placement.FastletID]placement.FastletInfo{other.ID: other}
		require.NoError(t, reconciler.Create(context.Background(), &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "fastlet-b", Namespace: "default", UID: "pod-b"},
		}))
		var pod corev1.Pod
		require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "fastlet-a"}, &pod))
		require.NoError(t, reconciler.Delete(context.Background(), &pod))

		reconciler.ProbeRemoteCheckpoint = func(_ context.Context, _ *apiv1alpha2.Sandbox, _ *apiv1alpha2.CheckpointStatus) (bool, error) {
			return true, nil
		}

		res, err := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, err)
		require.True(t, res.Requeue)
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.CheckpointPublishStatePublished, current.Status.Runtime.Checkpoint.PublishState)

		reconcileTwice(t, reconciler, sandbox.Name)
		current = getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
		require.Equal(t, "fastlet-b", current.Status.Placement.FastletName)
	})
}

func TestDrainResponseEmptyAndPublishingCheckpointsByPod(t *testing.T) {
	emptyResp := &fastletapi.SetDrainingResponse{
		Draining:     true,
		RuntimeReady: true,
		Admission:    &fastletapi.AdmissionStatus{Capacity: 4, Used: 0},
	}
	require.True(t, drainResponseEmpty(emptyResp, false))

	busyResp := *emptyResp
	busyResp.ActivePublishingTasks = 1
	require.False(t, drainResponseEmpty(&busyResp, false), "active publishing tasks/pins must block Pod deletion during drain")

	terminalFailed := apiv1alpha2.Sandbox{
		Spec: apiv1alpha2.SandboxSpec{PoolRef: "pool-a"},
		Status: apiv1alpha2.SandboxStatus{
			Placement: apiv1alpha2.PlacementStatus{
				FastletName:   "fastlet-d",
				FastletPodUID: "pod-d",
				Attempt:       1,
			},
			Runtime: apiv1alpha2.RuntimeStatus{
				State:      apiv1alpha2.RuntimeFailed,
				Generation: 1,
				Checkpoint: &apiv1alpha2.CheckpointStatus{
					FastletName:   "fastlet-d",
					FastletPodUID: "pod-d",
					PublishState:  apiv1alpha2.CheckpointPublishStatePublishing,
				},
			},
		},
	}
	require.NoError(t, assignment.SetAssignmentAnnotation(&terminalFailed, assignment.AssignmentEnvelope{
		Version:             assignment.AssignmentEnvelopeVersion,
		FastletName:         "fastlet-d",
		FastletPodUID:       "pod-d",
		Attempt:             1,
		InstanceGeneration:  1,
		RouteGeneration:     1,
		RuntimeInstanceID:   "inst-d",
		RuntimeProfileHash:  "runtime",
		ResourceProfileHash: "resources",
		InfraRevision:       "infra",
	}))

	counts := publishingCheckpointsByPod([]apiv1alpha2.Sandbox{
		{
			Spec: apiv1alpha2.SandboxSpec{PoolRef: "pool-a"},
			Status: apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{
				Checkpoint: &apiv1alpha2.CheckpointStatus{
					FastletName:   "fastlet-a",
					FastletPodUID: "pod-a",
					PublishState:  apiv1alpha2.CheckpointPublishStatePublishing,
				},
			}},
		},
		{
			Spec: apiv1alpha2.SandboxSpec{PoolRef: "pool-a"},
			Status: apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{
				Checkpoint: &apiv1alpha2.CheckpointStatus{
					FastletName:   "fastlet-b",
					FastletPodUID: "pod-b",
					PublishState:  apiv1alpha2.CheckpointPublishStatePublished,
				},
			}},
		},
		{
			Spec: apiv1alpha2.SandboxSpec{PoolRef: "pool-a"},
			Status: apiv1alpha2.SandboxStatus{
				Runtime: apiv1alpha2.RuntimeStatus{
					State: apiv1alpha2.RuntimeFailed,
					Checkpoint: &apiv1alpha2.CheckpointStatus{
						FastletName:   "fastlet-c",
						FastletPodUID: "pod-c",
						PublishState:  apiv1alpha2.CheckpointPublishStatePublishing,
					},
				},
				Conditions: []metav1.Condition{{
					Type:   apiv1alpha2.SandboxConditionReady,
					Status: metav1.ConditionFalse,
					Reason: ReasonCheckpointPublishLost,
				}},
			},
		},
		terminalFailed,
	}, "pool-a")
	require.Equal(t, 1, counts["fastlet-a/pod-a"])
	require.Zero(t, counts["fastlet-b/pod-b"])
	require.Zero(t, counts["fastlet-c/pod-c"])
	require.Zero(t, counts["fastlet-d/pod-d"])
}

func TestProbeRemoteOCICheckpointRealRegistry(t *testing.T) {
	vmManifest := []byte(`{
		"schemaVersion":1,"runtime":"firecracker",
		"machine":{"vcpuCount":1,"memoryMiB":256,"rootfsSizeMiB":1024,"rootfsDrivePath":"rootfs.img"},
		"kernel":{"version":"6.1.177","cmdline":"root=/dev/vda rw"},
		"compatibility":{"cpuArch":"x86_64","firecrackerVersion":"1.17.0"},
		"platform":{"snapshotMode":"rootfsOnly"}
	}`)
	configBytes, err := ocitemplate.EncodeRootfsConfig([]byte(`{"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":[]}}`), vmManifest, nil)
	require.NoError(t, err)
	configDigest := digest.FromBytes(configBytes)
	layerDigest := digest.FromBytes([]byte("layer"))
	manifestBytes, err := json.Marshal(oci.Manifest{
		MediaType: oci.MediaTypeImageManifest,
		Config: oci.Descriptor{
			MediaType: oci.MediaTypeImageConfig,
			Digest:    configDigest,
			Size:      int64(len(configBytes)),
		},
		Layers: []oci.Descriptor{{
			MediaType: oci.MediaTypeImageLayer,
			Digest:    layerDigest,
			Size:      5,
		}},
		Annotations: map[string]string{
			ocitemplate.AnnotationRootfsMetadata: ocitemplate.RootfsMetadataVersion,
		},
	})
	require.NoError(t, err)
	manifestDigest := digest.FromBytes(manifestBytes)

	statusCode := http.StatusOK
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch statusCode {
		case http.StatusOK:
			if strings.Contains(r.URL.Path, "/blobs/") {
				w.Header().Set("Content-Type", oci.MediaTypeImageConfig)
				w.Header().Set("Docker-Content-Digest", configDigest.String())
				w.Header().Set("Content-Length", strconv.Itoa(len(configBytes)))
				w.WriteHeader(http.StatusOK)
				if r.Method != http.MethodHead {
					_, _ = w.Write(configBytes)
				}
				return
			}
			w.Header().Set("Content-Type", oci.MediaTypeImageManifest)
			w.Header().Set("Docker-Content-Digest", manifestDigest.String())
			w.Header().Set("Content-Length", strconv.Itoa(len(manifestBytes)))
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = w.Write(manifestBytes)
			}
		case http.StatusNotFound:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"errors":[{"code":"MANIFEST_UNKNOWN","message":"manifest unknown"}]}`))
		case http.StatusUnauthorized:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"errors":[{"code":"UNAUTHORIZED","message":"secret-token-should-not-leak"}]}`))
		default:
			w.WriteHeader(statusCode)
		}
	}))
	defer server.Close()
	previousClient := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = previousClient }()

	parsedURL, err := url.Parse(server.URL)
	require.NoError(t, err)
	host := parsedURL.Host
	manifestRef := ocitemplate.Prefix + host + "/checkpoints/sbx@" + manifestDigest.String()

	compiled, err := registryconfig.NewCompiled([]registryconfig.Credential{{Host: host, PlainHTTP: true}})
	require.NoError(t, err)
	payload, err := compiled.Marshal()
	require.NoError(t, err)

	seed := func(t *testing.T, withSecret bool) (*SandboxReconciler, *apiv1alpha2.Sandbox) {
		t.Helper()
		reconciler, registry, _, sandbox := newControllerHarness(t)
		delete(registry.fastlets, placement.NewFastletID("default", "fastlet-a"))
		var pod corev1.Pod
		require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "fastlet-a"}, &pod))
		require.NoError(t, reconciler.Delete(context.Background(), &pod))
		if withSecret {
			require.NoError(t, reconciler.Create(context.Background(), &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: registrySecretName("pool-a"), Namespace: "default"},
				Data:       map[string][]byte{registryconfig.SecretKey: payload},
			}))
		}
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		current.Finalizers = []string{FinalizerName}
		current.Spec.State = apiv1alpha2.SandboxStatePaused
		require.NoError(t, reconciler.Update(context.Background(), current))
		now := metav1.Now()
		current.Status.Runtime = apiv1alpha2.RuntimeStatus{
			State: apiv1alpha2.RuntimePublishing,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID:   "ckpt-real-probe",
				ManifestRef:    manifestRef,
				ArtifactDigest: manifestDigest.Encoded(),
				SizeBytes:      1024,
				PausedAt:       &now,
				FastletName:    "fastlet-a",
				FastletPodUID:  "pod-a",
				PublishState:   apiv1alpha2.CheckpointPublishStatePublishing,
			},
		}
		require.NoError(t, reconciler.Status().Update(context.Background(), current))
		return reconciler, current
	}

	t.Run("200-durable-promotes-to-published", func(t *testing.T) {
		statusCode = http.StatusOK
		reconciler, sandbox := seed(t, true)
		_, recErr := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, recErr)
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimePaused, current.Status.Runtime.State)
		require.Equal(t, apiv1alpha2.CheckpointPublishStatePublished, current.Status.Runtime.Checkpoint.PublishState)
	})

	t.Run("404-not-found-marks-lost", func(t *testing.T) {
		statusCode = http.StatusNotFound
		reconciler, sandbox := seed(t, true)
		_, recErr := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, recErr)
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeFailed, current.Status.Runtime.State)
		require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, "CheckpointPublishLost"))
	})

	for _, tc := range []struct {
		name       string
		code       int
		withSecret bool
		wantReason string
	}{
		{name: "401-unauthorized-requeues-and-redacts", code: http.StatusUnauthorized, withSecret: true, wantReason: "registry HTTP 401"},
		{name: "503-transient-requeues", code: http.StatusServiceUnavailable, withSecret: true, wantReason: "registry HTTP 503"},
		{name: "secret-not-found-requeues-not-lost", code: http.StatusOK, withSecret: false, wantReason: "registry secret not found"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			statusCode = tc.code
			reconciler, sandbox := seed(t, tc.withSecret)
			published, _, probeErr := reconciler.probeRemoteOCICheckpointResolved(context.Background(), sandbox, sandbox.Status.Runtime.Checkpoint)
			require.False(t, published)
			require.Error(t, probeErr)
			redacted := redactRemoteProbeError(probeErr)
			require.Equal(t, tc.wantReason, redacted)
			require.NotContains(t, redacted, "secret-token-should-not-leak")

			res, recErr := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
			require.NoError(t, recErr)
			require.Equal(t, PauseRetryInterval, res.RequeueAfter)
			current := getControllerSandbox(t, reconciler, sandbox.Name)
			require.Equal(t, apiv1alpha2.RuntimePublishing, current.Status.Runtime.State)
		})
	}
}

func TestPublishingProvisionalCheckpointRemoteProbeUpgradesManifest(t *testing.T) {
	// Production control plane stores PauseCheckpointID (64-hex SHA-256) in
	// CheckpointStatus.CheckpointID, whereas Fastlet generates a distinct UUIDv4
	// artifact.SnapshotID for the OCI tag and manifest annotations.
	const (
		checkpointID = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		snapshotID   = "550e8400-e29b-41d4-a716-446655440000"
	)

	configBytes := []byte(`{"architecture":"amd64","os":"linux"}`)
	configDigest := digest.FromBytes(configBytes)
	layerDigest := digest.FromBytes([]byte("layer"))

	rootManifestBytes, err := json.Marshal(oci.Manifest{
		MediaType: oci.MediaTypeImageManifest,
		Config: oci.Descriptor{
			MediaType: oci.MediaTypeImageConfig,
			Digest:    configDigest,
			Size:      int64(len(configBytes)),
		},
		Layers: []oci.Descriptor{{
			MediaType: oci.MediaTypeImageLayer,
			Digest:    layerDigest,
			Size:      5,
		}},
		Annotations: map[string]string{
			ocitemplate.AnnotationTemplateID: snapshotID,
		},
	})
	require.NoError(t, err)
	rootDigest := digest.FromBytes(rootManifestBytes)

	makeSnapManifest := func(ownerUID, namespace string) ([]byte, digest.Digest) {
		raw, marshalErr := json.Marshal(oci.Manifest{
			MediaType: oci.MediaTypeImageManifest,
			Config: oci.Descriptor{
				MediaType: oci.MediaTypeImageConfig,
				Digest:    configDigest,
				Size:      int64(len(configBytes)),
			},
			Layers: []oci.Descriptor{{
				MediaType: oci.MediaTypeImageLayer,
				Digest:    layerDigest,
				Size:      5,
			}},
			Annotations: map[string]string{
				ocitemplate.AnnotationTemplateID:   snapshotID,
				ocitemplate.AnnotationSandboxUID:   ownerUID,
				ocitemplate.AnnotationNamespace:    namespace,
				ocitemplate.AnnotationCheckpointID: snapshotID,
			},
		})
		require.NoError(t, marshalErr)
		return raw, digest.FromBytes(raw)
	}

	var (
		snapManifestBytes []byte
		snapDigest        digest.Digest
		statusCode        = http.StatusOK
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if statusCode != http.StatusOK {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(statusCode)
			if statusCode == http.StatusNotFound {
				_, _ = w.Write([]byte(`{"errors":[{"code":"MANIFEST_UNKNOWN","message":"manifest unknown"}]}`))
			}
			return
		}
		var (
			body []byte
			sum  digest.Digest
		)
		switch {
		case strings.HasSuffix(r.URL.Path, "/manifests/"+snapshotID+"_snapfiles"),
			strings.HasSuffix(r.URL.Path, "/manifests/"+snapDigest.String()):
			body, sum = snapManifestBytes, snapDigest
		case strings.HasSuffix(r.URL.Path, "/manifests/"+snapshotID+"_rootfs"),
			strings.HasSuffix(r.URL.Path, "/manifests/"+rootDigest.String()):
			body, sum = rootManifestBytes, rootDigest
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", oci.MediaTypeImageManifest)
		w.Header().Set("Docker-Content-Digest", sum.String())
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(body)
		}
	}))
	defer server.Close()
	previousClient := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = previousClient }()

	parsedURL, err := url.Parse(server.URL)
	require.NoError(t, err)
	host := parsedURL.Host
	destination := host + "/checkpoints/sbx:" + snapshotID
	provisionalRef := ocitemplate.ProvisionalCheckpointRef("pod-a", destination)

	compiled, err := registryconfig.NewCompiled([]registryconfig.Credential{{Host: host, PlainHTTP: true}})
	require.NoError(t, err)
	payload, err := compiled.Marshal()
	require.NoError(t, err)

	seed := func(t *testing.T, state apiv1alpha2.SandboxState) (*SandboxReconciler, *apiv1alpha2.Sandbox) {
		t.Helper()
		reconciler, registry, _, sandbox := newControllerHarness(t)
		delete(registry.fastlets, placement.NewFastletID("default", "fastlet-a"))
		var pod corev1.Pod
		require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "fastlet-a"}, &pod))
		require.NoError(t, reconciler.Delete(context.Background(), &pod))
		require.NoError(t, reconciler.Create(context.Background(), &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: registrySecretName("pool-a"), Namespace: "default"},
			Data:       map[string][]byte{registryconfig.SecretKey: payload},
		}))
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		current.Finalizers = []string{FinalizerName}
		current.Spec.State = state
		require.NoError(t, reconciler.Update(context.Background(), current))
		now := metav1.Now()
		current.Status.Runtime = apiv1alpha2.RuntimeStatus{
			State: apiv1alpha2.RuntimePublishing,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID:   checkpointID,
				ManifestRef:    provisionalRef,
				ArtifactDigest: strings.Repeat("a", 64),
				SizeBytes:      2048,
				PausedAt:       &now,
				FastletName:    "fastlet-a",
				FastletPodUID:  "pod-a",
				PublishState:   apiv1alpha2.CheckpointPublishStatePublishing,
			},
		}
		require.NoError(t, reconciler.Status().Update(context.Background(), current))
		return reconciler, current
	}

	t.Run("pod-lost-promotes-and-upgrades-provisional-manifest-ref", func(t *testing.T) {
		statusCode = http.StatusOK
		reconciler, sandbox := seed(t, apiv1alpha2.SandboxStatePaused)
		snapManifestBytes, snapDigest = makeSnapManifest(string(sandbox.UID), sandbox.Namespace)

		_, recErr := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, recErr)

		current := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimePaused, current.Status.Runtime.State)
		require.Equal(t, apiv1alpha2.CheckpointPublishStatePublished, current.Status.Runtime.Checkpoint.PublishState)
		require.Equal(t, ocitemplate.Prefix+host+"/checkpoints/sbx@"+snapDigest.String(), current.Status.Runtime.Checkpoint.ManifestRef)
		require.Equal(t, snapDigest.Encoded(), current.Status.Runtime.Checkpoint.ArtifactDigest)
	})

	t.Run("pod-lost-wrong-owner-marks-checkpoint-publish-lost", func(t *testing.T) {
		statusCode = http.StatusOK
		reconciler, sandbox := seed(t, apiv1alpha2.SandboxStatePaused)
		snapManifestBytes, snapDigest = makeSnapManifest("other-sandbox-uid", sandbox.Namespace)

		_, recErr := reconciler.Reconcile(context.Background(), requestFor(sandbox.Name))
		require.NoError(t, recErr)

		current := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeFailed, current.Status.Runtime.State)
		require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, ReasonCheckpointPublishLost))
	})
}

func TestCheckPublishingAffinityPodLossOnEnsureRejection(t *testing.T) {
	for _, remoteDurable := range []bool{true, false} {
		name := "remote-lost"
		if remoteDurable {
			name = "remote-durable"
		}
		t.Run(name, func(t *testing.T) {
			reconciler, registry, _, sandbox := newControllerHarness(t)
			delete(registry.fastlets, placement.NewFastletID("default", "fastlet-a"))
			var pod corev1.Pod
			require.NoError(t, reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "fastlet-a"}, &pod))
			require.NoError(t, reconciler.Delete(context.Background(), &pod))

			current := getControllerSandbox(t, reconciler, sandbox.Name)
			current.Finalizers = []string{FinalizerName}
			current.Spec.State = apiv1alpha2.SandboxStateRunning
			require.NoError(t, reconciler.Update(context.Background(), current))
			now := metav1.Now()
			current.Status.Runtime = apiv1alpha2.RuntimeStatus{
				State: apiv1alpha2.RuntimeResuming,
				Checkpoint: &apiv1alpha2.CheckpointStatus{
					CheckpointID:   "ckpt-ensure-loss",
					ManifestRef:    ocitemplate.Prefix + "r.example/ns/ckpt@sha256:" + strings.Repeat("d", 64),
					ArtifactDigest: strings.Repeat("d", 64),
					PausedAt:       &now,
					FastletName:    "fastlet-a",
					FastletPodUID:  "pod-a",
					PublishState:   apiv1alpha2.CheckpointPublishStatePublishing,
				},
			}
			require.NoError(t, reconciler.Status().Update(context.Background(), current))

			reconciler.ProbeRemoteCheckpoint = func(_ context.Context, _ *apiv1alpha2.Sandbox, _ *apiv1alpha2.CheckpointStatus) (bool, error) {
				return remoteDurable, nil
			}
			res, handled, err := reconciler.checkPublishingAffinityPodLoss(context.Background(), reconciler.Orchestrator, current, &placement.AffinityRejectionError{
				Reason:      placement.AffinityFastletGone,
				FastletName: "fastlet-a",
			})
			require.NoError(t, err)
			require.True(t, handled)
			updated := getControllerSandbox(t, reconciler, sandbox.Name)
			if remoteDurable {
				require.True(t, res.Requeue)
				require.Equal(t, apiv1alpha2.CheckpointPublishStatePublished, updated.Status.Runtime.Checkpoint.PublishState)
			} else {
				require.Equal(t, apiv1alpha2.RuntimeFailed, updated.Status.Runtime.State)
				require.True(t, updated.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, "CheckpointPublishLost"))
			}
		})
	}
}

func TestReconcileEnsureCancelsDetachedPauseCheckpointWhenIntentIsRunning(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	ctx := context.Background()

	// Seed a live assigned Sandbox that returned to spec.state=Running after a
	// timed-out PauseSandbox left a detached checkpoint paused on the Fastlet.
	_, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	res, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ReadyRequeueInterval, res.RequeueAfter)

	fastlet.mu.Lock()
	fastlet.runtimes[string(sandbox.UID)] = "unavailable"
	fastlet.activeCheckpointUID = "ckpt-detached-gen2"
	fastlet.snapshotDeleteErr = &fastletapi.FastletError{
		Code:      fastletapi.ErrorInProgress,
		Message:   "still creating",
		Retryable: true,
	}
	fastlet.mu.Unlock()

	// 1. While the detached checkpoint is still Creating, DeleteCheckpointWithCancel
	// gets ErrorInProgress and reconcileEnsure requeues at ObservationPollInterval.
	res, err = reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ObservationPollInterval, res.RequeueAfter)
	fastlet.mu.Lock()
	require.Equal(t, 1, fastlet.snapshotDeleteCall)
	require.NotNil(t, fastlet.lastSnapshotDelete)
	require.True(t, fastlet.lastSnapshotDelete.CancelPublishing)
	require.Equal(t, "ckpt-detached-gen2", fastlet.lastSnapshotDelete.Identity.SnapshotUID)
	fastlet.snapshotDeleteErr = nil
	fastlet.mu.Unlock()

	// 2. Once cancel/recovery succeeds, reconcileEnsure requeues to re-observe the resumed VM.
	res, err = reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ObservationPollInterval, res.RequeueAfter)
	fastlet.mu.Lock()
	require.Equal(t, 2, fastlet.snapshotDeleteCall)
	fastlet.runtimes[string(sandbox.UID)] = "running"
	fastlet.activeCheckpointUID = ""
	fastlet.mu.Unlock()

	// 3. Sandbox converges back to Ready with no detached checkpoint.
	res, err = reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ReadyRequeueInterval, res.RequeueAfter)
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
}

func TestRetryPauseCommitsAbandonmentBeforeCancelAndRecoversDeferredCleanup(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{
			name: "typed-retryable-fastlet-error",
			err: &fastletapi.FastletError{
				Code:      fastletapi.ErrorRuntimeUnavailable,
				Message:   "recover paused source sandbox: transient timeout",
				Retryable: true,
			},
		},
		{
			name: "untyped-transport-error",
			err:  errors.New("dial tcp 10.0.0.1:8080: connection refused"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reconciler, _, fastlet, sandbox := newControllerHarness(t)
			ctx := context.Background()

			_, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
			require.NoError(t, err)
			res, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
			require.NoError(t, err)
			require.Equal(t, ReadyRequeueInterval, res.RequeueAfter)

			current := getControllerSandbox(t, reconciler, sandbox.Name)
			current.Spec.State = apiv1alpha2.SandboxStatePaused
			require.NoError(t, reconciler.Update(ctx, current))
			oldCheckpointID := pauseCheckpointID(getControllerSandbox(t, reconciler, sandbox.Name))

			fastlet.mu.Lock()
			fastlet.snapshotCreateStatus = &fastletapi.SnapshotStatus{
				SnapshotID: "snap-failed",
				Phase:      fastletapi.SnapshotPhaseFailed,
				Message:    "background upload failed before handoff",
			}
			fastlet.snapshotDeleteErr = tc.err
			fastlet.mu.Unlock()

			// 1. retryPause commits PauseAttempt abandonment via CAS BEFORE calling
			// DeleteCheckpointWithCancel, fencing any concurrent FastPath handoff.
			res, err = reconciler.Reconcile(ctx, requestFor(sandbox.Name))
			require.NoError(t, err)
			require.Equal(t, PauseRetryInterval, res.RequeueAfter)

			after := getControllerSandbox(t, reconciler, sandbox.Name)
			require.Equal(t, int64(2), after.Status.Runtime.PauseAttempt, "abandonment CAS must advance PauseAttempt before authorizing source recovery")
			fastlet.mu.Lock()
			require.Equal(t, 1, fastlet.snapshotDeleteCall)
			require.True(t, fastlet.lastSnapshotDelete.CancelPublishing)
			require.Equal(t, oldCheckpointID, fastlet.lastSnapshotDelete.Identity.SnapshotUID)
			// 2. When cleanup failed transiently, the next reconcile's triggerPause
			// sees RuntimeUnavailable + ActiveCheckpointUID == oldCheckpointID and
			// retries cleanup for the superseded epoch.
			fastlet.snapshotDeleteErr = nil
			fastlet.snapshotCreateStatus = nil
			fastlet.snapshotCreateErr = &fastletapi.FastletError{
				Code:      fastletapi.ErrorRuntimeUnavailable,
				Message:   `target Sandbox runtime is "runtime-unavailable", not running`,
				Retryable: true,
			}
			fastlet.runtimes[string(sandbox.UID)] = "unavailable"
			fastlet.activeCheckpointUID = oldCheckpointID
			fastlet.mu.Unlock()

			res, err = reconciler.Reconcile(ctx, requestFor(sandbox.Name))
			require.NoError(t, err)
			require.Equal(t, ObservationPollInterval, res.RequeueAfter)
			fastlet.mu.Lock()
			require.Equal(t, 2, fastlet.snapshotDeleteCall)
			require.True(t, fastlet.lastSnapshotDelete.CancelPublishing)
			require.Equal(t, oldCheckpointID, fastlet.lastSnapshotDelete.Identity.SnapshotUID)
			fastlet.mu.Unlock()
		})
	}
}

func TestTriggerPauseRecoversSupersededDetachedCheckpoint(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	ctx := context.Background()

	_, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	res, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ReadyRequeueInterval, res.RequeueAfter)

	// New pause request on a higher generation while an older generation's
	// detached checkpoint still holds the source VM paused.
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Spec.State = apiv1alpha2.SandboxStatePaused
	require.NoError(t, reconciler.Update(ctx, current))

	fastlet.mu.Lock()
	fastlet.snapshotCreateErr = &fastletapi.FastletError{
		Code:      fastletapi.ErrorRuntimeUnavailable,
		Message:   `target Sandbox runtime is "runtime-unavailable", not running`,
		Retryable: true,
	}
	fastlet.runtimes[string(sandbox.UID)] = "unavailable"
	fastlet.activeCheckpointUID = "ckpt-older-gen"
	fastlet.mu.Unlock()

	res, err = reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ObservationPollInterval, res.RequeueAfter)

	fastlet.mu.Lock()
	require.Equal(t, 1, fastlet.snapshotDeleteCall)
	require.NotNil(t, fastlet.lastSnapshotDelete)
	require.True(t, fastlet.lastSnapshotDelete.CancelPublishing)
	require.Equal(t, "ckpt-older-gen", fastlet.lastSnapshotDelete.Identity.SnapshotUID)
	// Must never cancel the current pause's own checkpoint task.
	currentUID := pauseCheckpointID(getControllerSandbox(t, reconciler, sandbox.Name))
	fastlet.activeCheckpointUID = currentUID
	fastlet.mu.Unlock()

	res, err = reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, PauseRetryInterval, res.RequeueAfter)

	fastlet.mu.Lock()
	require.Equal(t, 1, fastlet.snapshotDeleteCall, "current pause checkpoint UID must not be canceled as superseded")
	fastlet.mu.Unlock()
}

func TestReconcileDetachedPauseCheckpointUsesUncachedOrchestratorClient(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	ctx := context.Background()

	_, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	res, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ReadyRequeueInterval, res.RequeueAfter)

	// Simulate separate FastPath and Controller processes: r.Client holds a
	// stale informer cache (spec.state=Running), while orchestrator.Client
	// has the fresh durable spec.state=Paused committed by FastPath.
	staleObj := getControllerSandbox(t, reconciler, sandbox.Name).DeepCopy()
	freshObj := staleObj.DeepCopy()
	freshObj.Spec.State = apiv1alpha2.SandboxStatePaused
	freshObj.Generation++

	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	durable := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&apiv1alpha2.Sandbox{}).WithObjects(freshObj).Build()
	reconciler.Orchestrator.Client = durable

	activePauseUID := pauseCheckpointID(freshObj)
	handled, err := reconciler.reconcileDetachedPauseCheckpoint(ctx, reconciler.Orchestrator, staleObj, activePauseUID)
	require.NoError(t, err)
	require.False(t, handled, "uncached orchestrator.Client shows active pause owning this UID; must not cancel it")

	fastlet.mu.Lock()
	require.Zero(t, fastlet.snapshotDeleteCall)
	fastlet.mu.Unlock()
}

func TestRetryPauseSkipsCleanupAndEpochBumpWhenCheckpointAlreadyCommitted(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	ctx := context.Background()

	_, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	res, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ReadyRequeueInterval, res.RequeueAfter)

	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Spec.State = apiv1alpha2.SandboxStatePaused
	require.NoError(t, reconciler.Update(ctx, current))

	// Snapshot stale view before a concurrent FastPath waiter commits Checkpoint.
	stale := getControllerSandbox(t, reconciler, sandbox.Name).DeepCopy()
	now := metav1.Now()
	committed := stale.DeepCopy()
	committed.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
		CheckpointID:   pauseCheckpointID(stale),
		ManifestRef:    "oci://registry.example/checkpoints/committed@sha256:bbb",
		ArtifactDigest: "sha256:bbb",
		PausedAt:       &now,
		PublishState:   apiv1alpha2.CheckpointPublishStatePublishing,
	}
	require.NoError(t, reconciler.Status().Update(ctx, committed))

	res, err = reconciler.retryPause(ctx, reconciler.Orchestrator, stale, pauseCheckpointID(stale), "PauseFailed", "late failed observation")
	require.NoError(t, err)
	require.True(t, res.Requeue)

	fastlet.mu.Lock()
	require.Zero(t, fastlet.snapshotDeleteCall, "retryPause must not cancel or thaw an already-committed checkpoint")
	fastlet.mu.Unlock()
	after := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Zero(t, after.Status.Runtime.PauseAttempt)
	require.NotNil(t, after.Status.Runtime.Checkpoint)
}

func TestReconcilePauseEnsureFallbackObservesCurrentActiveCheckpoint(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	ctx := context.Background()

	// Seed an assigned Sandbox whose CR status is still Creating (e.g., FastPath
	// CreateSandbox + PauseSandbox ran back-to-back before status projection and
	// PauseSandbox timed out after the VM was deliberately paused).
	_, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	res, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ReadyRequeueInterval, res.RequeueAfter)

	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Spec.State = apiv1alpha2.SandboxStatePaused
	require.NoError(t, reconciler.Update(ctx, current))
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	current.Status.Runtime.State = apiv1alpha2.RuntimeCreating
	require.NoError(t, reconciler.Status().Update(ctx, current))

	checkpointID := pauseCheckpointID(getControllerSandbox(t, reconciler, sandbox.Name))
	fastlet.mu.Lock()
	fastlet.runtimes[string(sandbox.UID)] = "unavailable"
	fastlet.activeCheckpointUID = checkpointID
	fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
		SnapshotID:      "snap-fallback-ok",
		Phase:           fastletapi.SnapshotPhasePublishing,
		LocalConsumable: true,
		ManifestRef:     "oci://r.example/ns/ckpt@sha256:" + strings.Repeat("c", 64),
		ArtifactDigest:  strings.Repeat("c", 64),
		SizeBytes:       2048,
	}
	fastlet.mu.Unlock()

	_, err = reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)

	after := getControllerSandbox(t, reconciler, sandbox.Name)
	require.NotNil(t, after.Status.Runtime.Checkpoint, "ensure fallback must observe and commit the matching active pause checkpoint")
	require.Equal(t, checkpointID, after.Status.Runtime.Checkpoint.CheckpointID)
	require.Equal(t, apiv1alpha2.RuntimePublishing, after.Status.Runtime.State)
}

func TestReconcilePreservesActivePauseAcrossBenignSpecUpdate(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	ctx := context.Background()

	_, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	res, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ReadyRequeueInterval, res.RequeueAfter)

	// Start pause at generation G.
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Spec.State = apiv1alpha2.SandboxStatePaused
	require.NoError(t, reconciler.Update(ctx, current))
	pausedGen := getControllerSandbox(t, reconciler, sandbox.Name)
	originalCheckpointID := pauseCheckpointID(pausedGen)

	// Benign spec update (extend expireTime) increments Generation to G+1 while
	// Spec.State stays Paused and PauseAttempt stays unchanged.
	later := metav1.NewTime(time.Now().Add(time.Hour))
	pausedGen.Spec.ExpireTime = &later
	pausedGen.Generation++
	require.NoError(t, reconciler.Update(ctx, pausedGen))

	// Fastlet reports the active checkpoint created at generation G while the VM
	// is intentionally paused. Controller must observe and commit it instead of
	// misclassifying it as superseded and canceling/thawing the source VM.
	fastlet.mu.Lock()
	fastlet.runtimes[string(sandbox.UID)] = "unavailable"
	fastlet.activeCheckpointUID = originalCheckpointID
	fastlet.snapshotCreateErr = &fastletapi.FastletError{
		Code:      fastletapi.ErrorRuntimeUnavailable,
		Message:   `target Sandbox runtime is "runtime-unavailable", not running`,
		Retryable: true,
	}
	fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
		SnapshotID:      "snap-benign-gen",
		Phase:           fastletapi.SnapshotPhasePublishing,
		LocalConsumable: true,
		ManifestRef:     "oci://r.example/ns/ckpt@sha256:" + strings.Repeat("d", 64),
		ArtifactDigest:  strings.Repeat("d", 64),
		SizeBytes:       2048,
	}
	fastlet.mu.Unlock()

	_, err = reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)

	fastlet.mu.Lock()
	require.Zero(t, fastlet.snapshotDeleteCall, "benign generation increment must not cancel or thaw the active pause checkpoint")
	fastlet.mu.Unlock()

	after := getControllerSandbox(t, reconciler, sandbox.Name)
	require.NotNil(t, after.Status.Runtime.Checkpoint)
	require.Equal(t, originalCheckpointID, after.Status.Runtime.Checkpoint.CheckpointID)
	require.Equal(t, apiv1alpha2.RuntimePublishing, after.Status.Runtime.State)
}

func TestReconcileDetachedCheckpointAdvancesPauseAttemptBeforeCancel(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	ctx := context.Background()

	_, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	res, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ReadyRequeueInterval, res.RequeueAfter)

	// Sandbox is back in Running with a detached checkpoint from an abandoned pause
	// at PauseAttempt=0. Before authorizing DeleteCheckpointWithCancel, Controller
	// must advance PauseAttempt via CAS so a stalled FastPath RPC cannot commit
	// the canceled checkpoint across a Paused -> Running -> Paused ABA cycle.
	fastlet.mu.Lock()
	fastlet.runtimes[string(sandbox.UID)] = "unavailable"
	fastlet.activeCheckpointUID = "ckpt-aba-old"
	fastlet.mu.Unlock()

	res, err = reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ObservationPollInterval, res.RequeueAfter)

	after := getControllerSandbox(t, reconciler, sandbox.Name)
	require.GreaterOrEqual(t, after.Status.Runtime.PauseAttempt, int64(2), "detached cancellation must advance PauseAttempt before thawing the source VM")
	firstAttempt := after.Status.Runtime.PauseAttempt
	firstRV := after.ResourceVersion
	fastlet.mu.Lock()
	require.Equal(t, 1, fastlet.snapshotDeleteCall)
	require.True(t, fastlet.lastSnapshotDelete.CancelPublishing)
	require.Equal(t, "ckpt-aba-old", fastlet.lastSnapshotDelete.Identity.SnapshotUID)
	// Simulate detached checkpoint still Creating (ErrorInProgress) on retry:
	// PauseAttempt must NOT be bumped again (avoiding Status().Update hot loops).
	fastlet.snapshotDeleteErr = &fastletapi.FastletError{
		Code:      fastletapi.ErrorInProgress,
		Message:   "still creating",
		Retryable: true,
	}
	fastlet.mu.Unlock()

	res, err = reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ObservationPollInterval, res.RequeueAfter)

	afterRetry := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, firstAttempt, afterRetry.Status.Runtime.PauseAttempt, "already-fenced detached retry must not bump PauseAttempt again")
	require.Equal(t, firstRV, afterRetry.ResourceVersion, "already-fenced detached retry must not perform redundant Status().Update")
}

func TestPersistPauseCheckpointFencedAgainstAbandonedPauseAttempt(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	ctx := context.Background()

	_, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	res, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ReadyRequeueInterval, res.RequeueAfter)

	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Spec.State = apiv1alpha2.SandboxStatePaused
	require.NoError(t, reconciler.Update(ctx, current))
	stale := getControllerSandbox(t, reconciler, sandbox.Name)
	ckptID := pauseCheckpointID(stale)

	// Simulate FastPath advancing PauseAttempt via rollbackPauseState before
	// Controller's persistPauseCheckpoint writes Status.Runtime.Checkpoint.
	live := getControllerSandbox(t, reconciler, sandbox.Name)
	live.Status.Runtime.PauseAttempt = 2
	require.NoError(t, reconciler.Status().Update(ctx, live))

	res, err = reconciler.persistPauseCheckpoint(ctx, reconciler.Orchestrator, stale, ckptID, &fastletapi.SnapshotStatus{
		SnapshotID:      "snap-abandoned-ctrl",
		Phase:           fastletapi.SnapshotPhasePublishing,
		LocalConsumable: true,
		ManifestRef:     "oci://r.example/ns/ckpt@sha256:" + strings.Repeat("e", 64),
		ArtifactDigest:  strings.Repeat("e", 64),
		SizeBytes:       1024,
	}, apiv1alpha2.CheckpointPublishStatePublishing)
	require.NoError(t, err)
	require.True(t, res.Requeue)

	after := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Nil(t, after.Status.Runtime.Checkpoint, "controller handoff must not persist checkpoint after PauseAttempt advanced")
	fastlet.mu.Lock()
	require.Zero(t, fastlet.deleteCall, "fenced controller handoff must not delete the live runtime")
	fastlet.mu.Unlock()
}

func TestFastPathResumeActiveYieldsReconcileUntilRelease(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	ctx := context.Background()

	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Finalizers = []string{FinalizerName}
	current.Spec.State = apiv1alpha2.SandboxStateRunning
	require.NoError(t, reconciler.Update(ctx, current))
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	current.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State: apiv1alpha2.RuntimePublishing,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:       "ckpt-resume-yield",
			ManifestRef:        "oci://r.example/ns/ckpt@sha256:" + strings.Repeat("a", 64),
			ArtifactDigest:     strings.Repeat("a", 64),
			PublishState:       apiv1alpha2.CheckpointPublishStatePublishing,
			FastletName:        "fastlet-a",
			FastletPodUID:      "pod-a",
			RuntimeInstanceID:  "inst-old",
			InstanceGeneration: 1,
			AssignmentAttempt:  1,
		},
	}
	require.NoError(t, reconciler.Status().Update(ctx, current))

	release := reconciler.Orchestrator.BeginFastPathResume(client.ObjectKeyFromObject(current))
	res, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ObservationPollInterval, res.RequeueAfter)

	afterYield := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimePublishing, afterYield.Status.Runtime.State, "reconciler must not mutate status while FastPathResumeActive")
	env, envErr := assignment.AssignmentFromAnnotation(afterYield)
	require.NoError(t, envErr)
	require.Nil(t, env, "reconciler must not assign while FastPathResumeActive")
	fastlet.mu.Lock()
	require.Zero(t, fastlet.ensureCall, "reconciler must not invoke Fastlet while FastPathResumeActive")
	fastlet.mu.Unlock()

	release()
	_, err = reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	afterRelease := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeReady, afterRelease.Status.Runtime.State, "reconciler must converge resume once FastPathResumeActive is released")
	require.Nil(t, afterRelease.Status.Runtime.Checkpoint)
}

func TestInFlightPublishingFinalizeAndLossFencedAgainstConcurrentResume(t *testing.T) {
	t.Run("finalize_published_pause_does_not_overwrite_concurrent_resume", func(t *testing.T) {
		reconciler, _, _, sandbox := newControllerHarness(t)
		ctx := context.Background()

		current := getControllerSandbox(t, reconciler, sandbox.Name)
		current.Finalizers = []string{FinalizerName}
		current.Spec.State = apiv1alpha2.SandboxStatePaused
		require.NoError(t, reconciler.Update(ctx, current))
		current = getControllerSandbox(t, reconciler, sandbox.Name)
		ckpt := &apiv1alpha2.CheckpointStatus{
			CheckpointID:       "ckpt-race-finalize",
			ManifestRef:        "oci://r.example/ns/ckpt@sha256:" + strings.Repeat("b", 64),
			ArtifactDigest:     strings.Repeat("b", 64),
			PublishState:       apiv1alpha2.CheckpointPublishStatePublishing,
			FastletName:        "fastlet-a",
			FastletPodUID:      "pod-a",
			RuntimeInstanceID:  "inst-old",
			InstanceGeneration: 1,
			AssignmentAttempt:  1,
		}
		current.Status.Runtime = apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePublishing, Checkpoint: ckpt.DeepCopy()}
		require.NoError(t, reconciler.Status().Update(ctx, current))
		stalePaused := getControllerSandbox(t, reconciler, sandbox.Name)

		// Concurrent FastPath ResumeSandbox flips spec.state=Running, writes a
		// new assignment, restores Ready, and clears checkpoint.
		live := getControllerSandbox(t, reconciler, sandbox.Name)
		live.Spec.State = apiv1alpha2.SandboxStateRunning
		require.NoError(t, assignment.SetAssignmentAnnotation(live, assignment.AssignmentEnvelope{
			Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-a", FastletPodUID: "pod-a",
			Attempt: 2, InstanceGeneration: 1, RouteGeneration: 2, RuntimeInstanceID: "inst-new",
			RuntimeProfileHash: "rt", ResourceProfileHash: "res", InfraRevision: "infra",
		}))
		require.NoError(t, reconciler.Update(ctx, live))
		live = getControllerSandbox(t, reconciler, sandbox.Name)
		live.Status.Runtime.State = apiv1alpha2.RuntimeReady
		live.Status.Runtime.Checkpoint = nil
		require.NoError(t, reconciler.Status().Update(ctx, live))

		res, err := reconciler.finalizePublishedPause(ctx, reconciler.Orchestrator, stalePaused, ckpt, &fastletapi.SnapshotStatus{Phase: fastletapi.SnapshotPhaseSucceeded})
		require.NoError(t, err)
		require.True(t, res.Requeue)

		persisted := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeReady, persisted.Status.Runtime.State, "stale finalizePublishedPause must not overwrite Ready")
		require.Nil(t, persisted.Status.Runtime.Checkpoint)
	})

	t.Run("mark_checkpoint_publish_lost_does_not_clobber_concurrent_resume", func(t *testing.T) {
		reconciler, _, _, sandbox := newControllerHarness(t)
		ctx := context.Background()

		current := getControllerSandbox(t, reconciler, sandbox.Name)
		current.Finalizers = []string{FinalizerName}
		current.Spec.State = apiv1alpha2.SandboxStatePaused
		require.NoError(t, reconciler.Update(ctx, current))
		current = getControllerSandbox(t, reconciler, sandbox.Name)
		ckpt := &apiv1alpha2.CheckpointStatus{
			CheckpointID:       "ckpt-race-lost",
			ManifestRef:        "oci://r.example/ns/ckpt@sha256:" + strings.Repeat("c", 64),
			ArtifactDigest:     strings.Repeat("c", 64),
			PublishState:       apiv1alpha2.CheckpointPublishStatePublishing,
			FastletName:        "fastlet-a",
			FastletPodUID:      "pod-a",
			RuntimeInstanceID:  "inst-old",
			InstanceGeneration: 1,
			AssignmentAttempt:  1,
		}
		current.Status.Runtime = apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePublishing, Checkpoint: ckpt.DeepCopy()}
		require.NoError(t, reconciler.Status().Update(ctx, current))
		stalePaused := getControllerSandbox(t, reconciler, sandbox.Name)

		// Concurrent FastPath ResumeSandbox flips spec.state=Running and writes assignment.
		live := getControllerSandbox(t, reconciler, sandbox.Name)
		live.Spec.State = apiv1alpha2.SandboxStateRunning
		require.NoError(t, assignment.SetAssignmentAnnotation(live, assignment.AssignmentEnvelope{
			Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-a", FastletPodUID: "pod-a",
			Attempt: 2, InstanceGeneration: 1, RouteGeneration: 2, RuntimeInstanceID: "inst-new",
			RuntimeProfileHash: "rt", ResourceProfileHash: "res", InfraRevision: "infra",
		}))
		require.NoError(t, reconciler.Update(ctx, live))

		_, err := reconciler.markCheckpointPublishLost(ctx, reconciler.Orchestrator, stalePaused, "upload canceled by resume")
		require.NoError(t, err)

		persisted := getControllerSandbox(t, reconciler, sandbox.Name)
		require.NotEqual(t, apiv1alpha2.RuntimeFailed, persisted.Status.Runtime.State, "stale publish loss must not fail a concurrent resume")
		env, envErr := assignment.AssignmentFromAnnotation(persisted)
		require.NoError(t, envErr)
		require.NotNil(t, env, "stale publish loss must not clear the concurrent resume assignment")
		require.Equal(t, "inst-new", env.RuntimeInstanceID)
	})
}

func TestReconcileResetDeletesAndClearsUnprojectedResumeAssignment(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	ctx := context.Background()

	// Simulate an in-flight FastPath ResumeSandbox that wrote spec.state=Running
	// and AnnotationAssignment while status.placement is still empty.
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, reconciler.Get(ctx, types.NamespacedName{Namespace: current.Namespace, Name: current.Spec.PoolRef}, &pool))
	current.Finalizers = []string{FinalizerName}
	current.Spec.State = apiv1alpha2.SandboxStateRunning
	resetAt := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	current.Spec.ResetRevision = &resetAt
	require.NoError(t, assignment.SetAssignmentAnnotation(current, assignment.AssignmentEnvelope{
		Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-a", FastletPodUID: "pod-a", NodeName: "node-a",
		Attempt: 2, InstanceGeneration: 1, RouteGeneration: 2, RuntimeInstanceID: "inst-resume",
		RuntimeProfileHash: "container-runtime-profile-v1", ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-minimal-v1",
	}))
	require.NoError(t, reconciler.Update(ctx, current))

	current = getControllerSandbox(t, reconciler, sandbox.Name)
	current.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
	current.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: 2}
	current.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State:      apiv1alpha2.RuntimePublishing,
		Generation: 1,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:       "ckpt-reset-race",
			ManifestRef:        "oci://r.example/ns/ckpt@sha256:" + strings.Repeat("d", 64),
			ArtifactDigest:     strings.Repeat("d", 64),
			PublishState:       apiv1alpha2.CheckpointPublishStatePublishing,
			FastletName:        "fastlet-a",
			FastletPodUID:      "pod-a",
			RuntimeInstanceID:  "inst-old",
			InstanceGeneration: 1,
			AssignmentAttempt:  1,
		},
	}
	require.NoError(t, reconciler.Status().Update(ctx, current))
	fastlet.runtimes[string(current.UID)] = "running"

	res, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.True(t, res.Requeue)

	persisted := getControllerSandbox(t, reconciler, sandbox.Name)
	env, envErr := assignment.AssignmentFromAnnotation(persisted)
	require.NoError(t, envErr)
	require.Nil(t, env, "reconcileReset must clear unprojected resume assignment before accepting reset")
	require.Empty(t, persisted.Status.Placement.FastletName)
	require.Equal(t, int64(2), persisted.Status.Runtime.Generation, "reset must advance InstanceGeneration to fence the in-flight restore")
	require.Nil(t, persisted.Status.Runtime.Checkpoint)
	require.NotNil(t, persisted.Status.Runtime.AcceptedResetRevision)
	require.True(t, persisted.Status.Runtime.AcceptedResetRevision.Equal(&resetAt))
	fastlet.mu.Lock()
	require.GreaterOrEqual(t, fastlet.deleteCall, 1, "reconcileReset must send DeleteSandbox to fence/clean the unprojected assignment")
	fastlet.mu.Unlock()
}

func TestCommitResetStatusDefersWhenDurableAssignmentPresent(t *testing.T) {
	reconciler, _, _, sandbox := newControllerHarness(t)
	ctx := context.Background()

	current := getControllerSandbox(t, reconciler, sandbox.Name)
	resetAt := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	current.Spec.ResetRevision = &resetAt
	require.NoError(t, assignment.SetAssignmentAnnotation(current, assignment.AssignmentEnvelope{
		Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-a", FastletPodUID: "pod-a",
		Attempt: 2, InstanceGeneration: 1, RouteGeneration: 2, RuntimeInstanceID: "inst-concurrent",
		RuntimeProfileHash: "runtime-hash", ResourceProfileHash: "resource-hash", InfraRevision: "infra-hash",
	}))
	require.NoError(t, reconciler.Update(ctx, current))
	current = getControllerSandbox(t, reconciler, sandbox.Name)

	committed, err := reconciler.commitResetStatus(ctx, reconciler.Client, current, &resetAt)
	require.NoError(t, err)
	require.False(t, committed, "commitResetStatus must defer when a durable assignment annotation exists")

	persisted := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Nil(t, persisted.Status.Runtime.AcceptedResetRevision)
}

func TestMarkCheckpointPublishLostRequeuesWhileFastPathResumeActive(t *testing.T) {
	reconciler, _, _, sandbox := newControllerHarness(t)
	ctx := context.Background()

	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Finalizers = []string{FinalizerName}
	current.Spec.State = apiv1alpha2.SandboxStatePaused
	require.NoError(t, reconciler.Update(ctx, current))
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	current.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State: apiv1alpha2.RuntimePublishing,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:   "ckpt-active-resume-loss",
			ManifestRef:    "oci://r.example/ns/ckpt@sha256:" + strings.Repeat("f", 64),
			ArtifactDigest: strings.Repeat("f", 64),
			PublishState:   apiv1alpha2.CheckpointPublishStatePublishing,
			FastletName:    "fastlet-a",
			FastletPodUID:  "pod-a",
		},
	}
	require.NoError(t, reconciler.Status().Update(ctx, current))
	current = getControllerSandbox(t, reconciler, sandbox.Name)

	release := reconciler.Orchestrator.BeginFastPathResume(client.ObjectKeyFromObject(current))
	res, err := reconciler.markCheckpointPublishLost(ctx, reconciler.Orchestrator, current, "pod lost")
	require.NoError(t, err)
	require.Equal(t, ObservationPollInterval, res.RequeueAfter, "deferred publish loss must requeue so reconcile resumes after guard release")
	persisted := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimePublishing, persisted.Status.Runtime.State)

	release()
	res, err = reconciler.markCheckpointPublishLost(ctx, reconciler.Orchestrator, persisted, "pod lost")
	require.NoError(t, err)
	require.Zero(t, res.RequeueAfter)
	persisted = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeFailed, persisted.Status.Runtime.State)
	require.True(t, persisted.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, ReasonCheckpointPublishLost))
}

func TestReconcileExpirationDeletesAndClearsUnprojectedResumeAssignment(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	reconciler.Now = func() time.Time { return now }

	current := getControllerSandbox(t, reconciler, sandbox.Name)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, reconciler.Get(ctx, types.NamespacedName{Namespace: current.Namespace, Name: current.Spec.PoolRef}, &pool))
	current.Finalizers = []string{FinalizerName}
	current.Spec.State = apiv1alpha2.SandboxStateRunning
	expiredAt := metav1.NewTime(now.Add(-time.Minute))
	current.Spec.ExpireTime = &expiredAt
	require.NoError(t, assignment.SetAssignmentAnnotation(current, assignment.AssignmentEnvelope{
		Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-a", FastletPodUID: "pod-a", NodeName: "node-a",
		Attempt: 2, InstanceGeneration: 1, RouteGeneration: 2, RuntimeInstanceID: "inst-expired-resume",
		RuntimeProfileHash: "container-runtime-profile-v1", ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-minimal-v1",
	}))
	require.NoError(t, reconciler.Update(ctx, current))

	current = getControllerSandbox(t, reconciler, sandbox.Name)
	current.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
	current.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: 2}
	current.Status.Runtime = apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePaused, Generation: 1}
	require.NoError(t, reconciler.Status().Update(ctx, current))
	fastlet.runtimes[string(current.UID)] = "running"

	_, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)

	persisted := getControllerSandbox(t, reconciler, sandbox.Name)
	env, envErr := assignment.AssignmentFromAnnotation(persisted)
	require.NoError(t, envErr)
	require.Nil(t, env, "reconcileExpiration must clear unprojected resume assignment before marking Stopped")
	require.Equal(t, apiv1alpha2.RuntimeStopped, persisted.Status.Runtime.State)
	require.True(t, persisted.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, orchestration.ReasonExpired))
	fastlet.mu.Lock()
	require.GreaterOrEqual(t, fastlet.deleteCall, 1, "reconcileExpiration must delete the unprojected runtime")
	fastlet.mu.Unlock()
}

func TestReconcilePauseTearsDownSupersededUnprojectedResumeAssignment(t *testing.T) {
	for _, tc := range []struct {
		name         string
		runtimeState apiv1alpha2.RuntimeState
		publishState apiv1alpha2.CheckpointPublishState
	}{
		{name: "paused", runtimeState: apiv1alpha2.RuntimePaused, publishState: apiv1alpha2.CheckpointPublishStatePublished},
		{name: "publishing", runtimeState: apiv1alpha2.RuntimePublishing, publishState: apiv1alpha2.CheckpointPublishStatePublishing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reconciler, _, fastlet, sandbox := newControllerHarness(t)
			ctx := context.Background()

			current := getControllerSandbox(t, reconciler, sandbox.Name)
			var pool apiv1alpha2.SandboxPool
			require.NoError(t, reconciler.Get(ctx, types.NamespacedName{Namespace: current.Namespace, Name: current.Spec.PoolRef}, &pool))
			current.Finalizers = []string{FinalizerName}
			current.Spec.State = apiv1alpha2.SandboxStatePaused
			require.NoError(t, assignment.SetAssignmentAnnotation(current, assignment.AssignmentEnvelope{
				Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-a", FastletPodUID: "pod-a", NodeName: "node-a",
				Attempt: 2, InstanceGeneration: 1, RouteGeneration: 2, RuntimeInstanceID: "inst-superseded-resume",
				RuntimeProfileHash: "container-runtime-profile-v1", ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-minimal-v1",
			}))
			require.NoError(t, reconciler.Update(ctx, current))

			current = getControllerSandbox(t, reconciler, sandbox.Name)
			current.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
			current.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: 2}
			current.Status.Runtime = apiv1alpha2.RuntimeStatus{
				State:      tc.runtimeState,
				Generation: 1,
				Checkpoint: &apiv1alpha2.CheckpointStatus{
					CheckpointID:       "ckpt-keep-" + tc.name,
					ManifestRef:        "oci://r.example/ns/ckpt@sha256:" + strings.Repeat("a", 64),
					ArtifactDigest:     strings.Repeat("a", 64),
					PublishState:       tc.publishState,
					FastletName:        "fastlet-a",
					FastletPodUID:      "pod-a",
					RuntimeInstanceID:  "inst-old",
					InstanceGeneration: 1,
					AssignmentAttempt:  1,
				},
			}
			require.NoError(t, reconciler.Status().Update(ctx, current))
			fastlet.runtimes[string(current.UID)] = "running"

			res, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
			require.NoError(t, err)
			require.True(t, res.Requeue)

			persisted := getControllerSandbox(t, reconciler, sandbox.Name)
			env, envErr := assignment.AssignmentFromAnnotation(persisted)
			require.NoError(t, envErr)
			require.Nil(t, env, "reconcilePause must clear superseded resume assignment annotation")
			require.Empty(t, persisted.Status.Placement.FastletName)
			require.Equal(t, int64(2), persisted.Status.Placement.Attempt, "reconcilePause must advance consumed Attempt fence")
			require.Equal(t, int64(3), persisted.Status.DataPlane.RouteGeneration, "reconcilePause must advance RouteGeneration fence")
			require.Equal(t, tc.runtimeState, persisted.Status.Runtime.State)
			require.NotNil(t, persisted.Status.Runtime.Checkpoint, "original checkpoint must remain intact")
			fastlet.mu.Lock()
			require.GreaterOrEqual(t, fastlet.deleteCall, 1, "reconcilePause must delete the superseded restored VM")
			fastlet.mu.Unlock()
		})
	}
}

func TestReconcilePauseSkipsCleanupWhenAffinityReleaseSeesConcurrentResume(t *testing.T) {
	for _, tc := range []struct {
		name         string
		runtimeState apiv1alpha2.RuntimeState
		publishState apiv1alpha2.CheckpointPublishState
	}{
		{name: "paused", runtimeState: apiv1alpha2.RuntimePaused, publishState: apiv1alpha2.CheckpointPublishStatePublished},
		{name: "publishing", runtimeState: apiv1alpha2.RuntimePublishing, publishState: apiv1alpha2.CheckpointPublishStatePublishing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reconciler, _, fastlet, sandbox := newControllerHarness(t)
			ctx := context.Background()

			manifestRef := "oci://r.example/ns/source@sha256:" + strings.Repeat("b", 64)
			snap := &apiv1alpha2.SandboxSnapshot{
				ObjectMeta: metav1.ObjectMeta{Namespace: sandbox.Namespace, Name: "snap-source-" + tc.name},
				Status: apiv1alpha2.SandboxSnapshotStatus{
					Phase:       apiv1alpha2.SandboxSnapshotPhaseSucceeded,
					ManifestRef: manifestRef,
				},
			}
			require.NoError(t, reconciler.Create(ctx, snap))

			current := getControllerSandbox(t, reconciler, sandbox.Name)
			var pool apiv1alpha2.SandboxPool
			require.NoError(t, reconciler.Get(ctx, types.NamespacedName{Namespace: current.Namespace, Name: current.Spec.PoolRef}, &pool))
			current.Finalizers = []string{FinalizerName}
			current.Spec.State = apiv1alpha2.SandboxStatePaused
			require.NoError(t, assignment.SetPlacementAffinityAnnotation(current, assignment.PlacementAffinity{
				Mode:               assignment.PlacementAffinityModeRequired,
				FastletName:        "fastlet-a",
				FastletPodUID:      "pod-a",
				SourceSnapshotName: snap.Name,
				SourceManifestRef:  manifestRef,
			}))
			require.NoError(t, reconciler.Update(ctx, current))

			current = getControllerSandbox(t, reconciler, sandbox.Name)
			current.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
			current.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: 2}
			current.Status.Runtime = apiv1alpha2.RuntimeStatus{
				State:      tc.runtimeState,
				Generation: 1,
				Checkpoint: &apiv1alpha2.CheckpointStatus{
					CheckpointID:       "ckpt-resume-" + tc.name,
					ManifestRef:        "oci://r.example/ns/ckpt@sha256:" + strings.Repeat("a", 64),
					ArtifactDigest:     strings.Repeat("a", 64),
					PublishState:       tc.publishState,
					FastletName:        "fastlet-a",
					FastletPodUID:      "pod-a",
					RuntimeInstanceID:  "inst-old",
					InstanceGeneration: 1,
					AssignmentAttempt:  1,
				},
			}
			require.NoError(t, reconciler.Status().Update(ctx, current))
			fastlet.runtimes[string(current.UID)] = "running"

			// Simulate a split-role FastPath ResumeSandbox committing Spec.State=Running
			// and its new assignment right as releaseSatisfiedPlacementAffinity reads the
			// live Sandbox to clear the satisfied bootstrap affinity annotation.
			baseClient := reconciler.Client
			var injected bool
			reconciler.Client = interceptor.NewClient(baseClient.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*apiv1alpha2.Sandbox); ok && key.Name == sandbox.Name {
						if !injected {
							// First Get is Reconcile's initial read; return Paused snapshot,
							// then apply concurrent ResumeSandbox commit before affinity release runs.
							if err := c.Get(ctx, key, obj, opts...); err != nil {
								return err
							}
							injected = true
							var latest apiv1alpha2.Sandbox
							if err := c.Get(ctx, key, &latest); err != nil {
								return err
							}
							latest.Spec.State = apiv1alpha2.SandboxStateRunning
							if err := assignment.SetAssignmentAnnotation(&latest, assignment.AssignmentEnvelope{
								Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-a", FastletPodUID: "pod-a", NodeName: "node-a",
								Attempt: 2, InstanceGeneration: 1, RouteGeneration: 2, RuntimeInstanceID: "inst-legit-resume",
								RuntimeProfileHash: "container-runtime-profile-v1", ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-minimal-v1",
							}); err != nil {
								return err
							}
							return c.Update(ctx, &latest)
						}
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})

			res, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
			require.NoError(t, err)
			require.True(t, res.Requeue, "reconcile must requeue instead of entering reconcilePause when affinity release observes Running")

			reconciler.Client = baseClient
			persisted := getControllerSandbox(t, reconciler, sandbox.Name)
			require.Equal(t, apiv1alpha2.SandboxStateRunning, persisted.Spec.State)
			require.Empty(t, persisted.Annotations[assignment.AnnotationPlacementAffinity], "bootstrap affinity should still be released")
			env, envErr := assignment.AssignmentFromAnnotation(persisted)
			require.NoError(t, envErr)
			require.NotNil(t, env, "legitimate in-flight resume assignment must not be cleared")
			require.Equal(t, "inst-legit-resume", env.RuntimeInstanceID)
			fastlet.mu.Lock()
			require.Zero(t, fastlet.deleteCall, "legitimate in-flight resume runtime must not be deleted")
			fastlet.mu.Unlock()
		})
	}
}

func TestCleanupSupersededResumeAssignmentSkipsWhenLiveStateIsRunning(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	ctx := context.Background()

	current := getControllerSandbox(t, reconciler, sandbox.Name)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, reconciler.Get(ctx, types.NamespacedName{Namespace: current.Namespace, Name: current.Spec.PoolRef}, &pool))
	current.Finalizers = []string{FinalizerName}
	current.Spec.State = apiv1alpha2.SandboxStateRunning
	require.NoError(t, assignment.SetAssignmentAnnotation(current, assignment.AssignmentEnvelope{
		Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-a", FastletPodUID: "pod-a", NodeName: "node-a",
		Attempt: 2, InstanceGeneration: 1, RouteGeneration: 2, RuntimeInstanceID: "inst-live-resume",
		RuntimeProfileHash: "container-runtime-profile-v1", ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-minimal-v1",
	}))
	require.NoError(t, reconciler.Update(ctx, current))

	current = getControllerSandbox(t, reconciler, sandbox.Name)
	current.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
	current.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: 2}
	current.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State:      apiv1alpha2.RuntimePaused,
		Generation: 1,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:       "ckpt-live-resume",
			ManifestRef:        "oci://r.example/ns/ckpt@sha256:" + strings.Repeat("a", 64),
			ArtifactDigest:     strings.Repeat("a", 64),
			PublishState:       apiv1alpha2.CheckpointPublishStatePublished,
			FastletName:        "fastlet-a",
			FastletPodUID:      "pod-a",
			RuntimeInstanceID:  "inst-old",
			InstanceGeneration: 1,
			AssignmentAttempt:  1,
		},
	}
	require.NoError(t, reconciler.Status().Update(ctx, current))
	fastlet.runtimes[string(current.UID)] = "running"

	// Simulate a stale informer cache on r.Client returning Spec.State=Paused while
	// durable Orchestrator.Client already reflects Spec.State=Running.
	stale := getControllerSandbox(t, reconciler, sandbox.Name).DeepCopy()
	stale.Spec.State = apiv1alpha2.SandboxStatePaused
	baseClient := reconciler.Client
	reconciler.Client = interceptor.NewClient(baseClient.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if target, ok := obj.(*apiv1alpha2.Sandbox); ok && key.Name == sandbox.Name {
				stale.DeepCopyInto(target)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})

	res, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.True(t, res.Requeue)

	reconciler.Client = baseClient
	persisted := getControllerSandbox(t, reconciler, sandbox.Name)
	env, envErr := assignment.AssignmentFromAnnotation(persisted)
	require.NoError(t, envErr)
	require.NotNil(t, env, "cleanupSupersededResumeAssignment must not clear assignment when live Spec.State is Running")
	require.Equal(t, "inst-live-resume", env.RuntimeInstanceID)
	fastlet.mu.Lock()
	require.Zero(t, fastlet.deleteCall, "cleanupSupersededResumeAssignment must not delete runtime when live Spec.State is Running")
	fastlet.mu.Unlock()
}

func TestStalePauseReleaseDoesNotAdoptOrDeleteNewResumeAssignment(t *testing.T) {
	for _, tc := range []struct {
		name               string
		liveState          apiv1alpha2.RuntimeState
		liveClearCheckpt   bool
		liveProjectPlacemt bool
	}{
		{name: "resume_already_ready_checkpoint_cleared", liveState: apiv1alpha2.RuntimeReady, liveClearCheckpt: true, liveProjectPlacemt: true},
		{name: "resume_committed_before_ready", liveState: apiv1alpha2.RuntimePaused, liveClearCheckpt: false, liveProjectPlacemt: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reconciler, _, fastlet, sandbox := newControllerHarness(t)
			ctx := context.Background()

			current := getControllerSandbox(t, reconciler, sandbox.Name)
			var pool apiv1alpha2.SandboxPool
			require.NoError(t, reconciler.Get(ctx, types.NamespacedName{Namespace: current.Namespace, Name: current.Spec.PoolRef}, &pool))
			current.Finalizers = []string{FinalizerName}
			current.Spec.State = apiv1alpha2.SandboxStatePaused
			oldEnv := assignment.AssignmentEnvelope{
				Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-a", FastletPodUID: "pod-a", NodeName: "node-a",
				Attempt: 1, InstanceGeneration: 1, RouteGeneration: 1, RuntimeInstanceID: "inst-old-paused",
				RuntimeProfileHash: "container-runtime-profile-v1", ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-minimal-v1",
			}
			require.NoError(t, assignment.SetAssignmentAnnotation(current, oldEnv))
			require.NoError(t, reconciler.Update(ctx, current))

			current = getControllerSandbox(t, reconciler, sandbox.Name)
			current.Status.Placement = oldEnv.StatusPlacement()
			current.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: 1}
			current.Status.Runtime = apiv1alpha2.RuntimeStatus{
				State:      apiv1alpha2.RuntimePausing,
				Generation: 1,
				Checkpoint: &apiv1alpha2.CheckpointStatus{
					CheckpointID:       "ckpt-old",
					ManifestRef:        "oci://r.example/ns/ckpt@sha256:" + strings.Repeat("a", 64),
					ArtifactDigest:     strings.Repeat("a", 64),
					PublishState:       apiv1alpha2.CheckpointPublishStatePublished,
					FastletName:        oldEnv.FastletName,
					FastletPodUID:      types.UID(oldEnv.FastletPodUID),
					RuntimeInstanceID:  oldEnv.RuntimeInstanceID,
					InstanceGeneration: oldEnv.InstanceGeneration,
					AssignmentAttempt:  oldEnv.Attempt,
				},
			}
			require.NoError(t, reconciler.Status().Update(ctx, current))

			// Capture the stale RuntimePausing snapshot that a lagging informer delivers.
			stalePausing := getControllerSandbox(t, reconciler, sandbox.Name).DeepCopy()

			// Advance durable state: pause completed and FastPath committed a new resume assignment.
			live := getControllerSandbox(t, reconciler, sandbox.Name)
			live.Spec.State = apiv1alpha2.SandboxStateRunning
			newEnv := assignment.AssignmentEnvelope{
				Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-a", FastletPodUID: "pod-a", NodeName: "node-a",
				Attempt: 2, InstanceGeneration: 1, RouteGeneration: 2, RuntimeInstanceID: "inst-new-resumed",
				RuntimeProfileHash: "container-runtime-profile-v1", ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-minimal-v1",
			}
			require.NoError(t, assignment.SetAssignmentAnnotation(live, newEnv))
			require.NoError(t, reconciler.Update(ctx, live))

			live = getControllerSandbox(t, reconciler, sandbox.Name)
			if tc.liveProjectPlacemt {
				live.Status.Placement = newEnv.StatusPlacement()
			} else {
				live.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
			}
			live.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: 2}
			live.Status.Runtime.State = tc.liveState
			if tc.liveClearCheckpt {
				live.Status.Runtime.Checkpoint = nil
			}
			require.NoError(t, reconciler.Status().Update(ctx, live))
			fastlet.runtimes[string(live.UID)] = "running"

			baseClient := reconciler.Client
			reconciler.Client = interceptor.NewClient(baseClient.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if target, ok := obj.(*apiv1alpha2.Sandbox); ok && key.Name == sandbox.Name {
						stalePausing.DeepCopyInto(target)
						return nil
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})

			res, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
			require.NoError(t, err)
			require.True(t, res.Requeue)

			reconciler.Client = baseClient
			persisted := getControllerSandbox(t, reconciler, sandbox.Name)
			require.Equal(t, apiv1alpha2.SandboxStateRunning, persisted.Spec.State)
			require.Equal(t, tc.liveState, persisted.Status.Runtime.State)
			env, envErr := assignment.AssignmentFromAnnotation(persisted)
			require.NoError(t, envErr)
			require.NotNil(t, env, "stale pause release must not clear the new resume assignment")
			require.Equal(t, newEnv.RuntimeInstanceID, env.RuntimeInstanceID)
			fastlet.mu.Lock()
			require.Zero(t, fastlet.deleteCall, "stale pause release must not delete the new resumed runtime")
			fastlet.mu.Unlock()
		})
	}
}

func TestReconcileEnsureClearsAndAdvancesTombstonedResumeAssignment(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	ctx := context.Background()

	current := getControllerSandbox(t, reconciler, sandbox.Name)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, reconciler.Get(ctx, types.NamespacedName{Namespace: current.Namespace, Name: current.Spec.PoolRef}, &pool))
	current.Finalizers = []string{FinalizerName}
	current.Spec.State = apiv1alpha2.SandboxStateRunning
	tombstonedEnv := assignment.AssignmentEnvelope{
		Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-a", FastletPodUID: "pod-a", NodeName: "node-a",
		Attempt: 2, InstanceGeneration: 1, RouteGeneration: 2, RuntimeInstanceID: "inst-tombstoned",
		RuntimeProfileHash: "container-runtime-profile-v1", ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-minimal-v1",
	}
	require.NoError(t, assignment.SetAssignmentAnnotation(current, tombstonedEnv))
	require.NoError(t, reconciler.Update(ctx, current))

	current = getControllerSandbox(t, reconciler, sandbox.Name)
	current.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
	current.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: 2}
	current.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State:      apiv1alpha2.RuntimePaused,
		Generation: 1,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:      "ckpt-tombstoned",
			ManifestRef:       "oci://r.example/ns/ckpt@sha256:" + strings.Repeat("a", 64),
			ArtifactDigest:    strings.Repeat("a", 64),
			PublishState:      apiv1alpha2.CheckpointPublishStatePublished,
			AssignmentAttempt: 1,
		},
	}
	require.NoError(t, reconciler.Status().Update(ctx, current))

	// Fastlet rejects the tombstoned identity with ErrorGenerationFenced.
	fastlet.ensureErr = &fastletapi.FastletError{
		Code:    fastletapi.ErrorGenerationFenced,
		Message: "identity tombstoned by prior Delete",
	}
	res, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.True(t, res.Requeue)

	persisted := getControllerSandbox(t, reconciler, sandbox.Name)
	env, envErr := assignment.AssignmentFromAnnotation(persisted)
	require.NoError(t, envErr)
	require.Nil(t, env, "tombstoned resume assignment must be cleared so reconcile can reschedule")
	require.Empty(t, persisted.Status.Placement.FastletName)
	require.Equal(t, int64(2), persisted.Status.Placement.Attempt)
	require.Equal(t, int64(3), persisted.Status.DataPlane.RouteGeneration)
	require.NotNil(t, persisted.Status.Runtime.Checkpoint)

	// Next reconcile assigns a fresh tuple beyond (Attempt=2, RouteGeneration=2) and restores.
	fastlet.ensureErr = nil
	_, err = reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	persisted = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeReady, persisted.Status.Runtime.State)
	require.NotNil(t, fastlet.lastCreateRequest)
	require.NotNil(t, fastlet.lastCreateRequest.Sandbox.Restore)
	require.Equal(t, int64(3), fastlet.lastCreateRequest.Identity.AssignmentAttempt)
	require.Equal(t, int64(3), fastlet.lastCreateRequest.Identity.RouteGeneration)
}

func TestMarkCheckpointPublishLostResolvesActiveRestoreAssignment(t *testing.T) {
	t.Run("active_restored_runtime_preserved", func(t *testing.T) {
		reconciler, _, fastlet, sandbox := newControllerHarness(t)
		ctx := context.Background()

		current := getControllerSandbox(t, reconciler, sandbox.Name)
		var pool apiv1alpha2.SandboxPool
		require.NoError(t, reconciler.Get(ctx, types.NamespacedName{Namespace: current.Namespace, Name: current.Spec.PoolRef}, &pool))
		current.Finalizers = []string{FinalizerName}
		current.Spec.State = apiv1alpha2.SandboxStateRunning
		resumeEnv := assignment.AssignmentEnvelope{
			Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-a", FastletPodUID: "pod-a", NodeName: "node-a",
			Attempt: 2, InstanceGeneration: 1, RouteGeneration: 2, RuntimeInstanceID: "inst-active-restore",
			RuntimeProfileHash: "container-runtime-profile-v1", ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-minimal-v1",
		}
		require.NoError(t, assignment.SetAssignmentAnnotation(current, resumeEnv))
		require.NoError(t, reconciler.Update(ctx, current))

		current = getControllerSandbox(t, reconciler, sandbox.Name)
		current.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
		current.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: 2}
		current.Status.Runtime = apiv1alpha2.RuntimeStatus{
			State:      apiv1alpha2.RuntimePublishing,
			Generation: 1,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID:   "ckpt-active-restore",
				ManifestRef:    "oci://r.example/ns/ckpt@sha256:" + strings.Repeat("b", 64),
				ArtifactDigest: strings.Repeat("b", 64),
				PublishState:   apiv1alpha2.CheckpointPublishStatePublishing,
				FastletName:    "fastlet-a",
				FastletPodUID:  "pod-a",
			},
		}
		require.NoError(t, reconciler.Status().Update(ctx, current))
		current = getControllerSandbox(t, reconciler, sandbox.Name)
		fastlet.runtimes[string(current.UID)] = "running"

		res, err := reconciler.markCheckpointPublishLost(ctx, reconciler.Orchestrator, current, "upload failed")
		require.NoError(t, err)
		require.Equal(t, ObservationPollInterval, res.RequeueAfter, "active restored runtime must defer CheckpointPublishLost")

		persisted := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimePublishing, persisted.Status.Runtime.State)
		env, envErr := assignment.AssignmentFromAnnotation(persisted)
		require.NoError(t, envErr)
		require.NotNil(t, env, "active restored assignment must not be cleared")
		require.Equal(t, resumeEnv.RuntimeInstanceID, env.RuntimeInstanceID)
		fastlet.mu.Lock()
		require.Zero(t, fastlet.deleteCall, "active restored runtime must not be deleted")
		fastlet.mu.Unlock()
	})

	t.Run("notfound_assignment_tombstoned_before_loss", func(t *testing.T) {
		reconciler, _, fastlet, sandbox := newControllerHarness(t)
		ctx := context.Background()

		current := getControllerSandbox(t, reconciler, sandbox.Name)
		var pool apiv1alpha2.SandboxPool
		require.NoError(t, reconciler.Get(ctx, types.NamespacedName{Namespace: current.Namespace, Name: current.Spec.PoolRef}, &pool))
		current.Finalizers = []string{FinalizerName}
		current.Spec.State = apiv1alpha2.SandboxStateRunning
		resumeEnv := assignment.AssignmentEnvelope{
			Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-a", FastletPodUID: "pod-a", NodeName: "node-a",
			Attempt: 2, InstanceGeneration: 1, RouteGeneration: 2, RuntimeInstanceID: "inst-notfound-restore",
			RuntimeProfileHash: "container-runtime-profile-v1", ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-minimal-v1",
		}
		require.NoError(t, assignment.SetAssignmentAnnotation(current, resumeEnv))
		require.NoError(t, reconciler.Update(ctx, current))

		current = getControllerSandbox(t, reconciler, sandbox.Name)
		current.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
		current.Status.DataPlane = apiv1alpha2.DataPlaneStatus{RouteGeneration: 2}
		current.Status.Runtime = apiv1alpha2.RuntimeStatus{
			State:      apiv1alpha2.RuntimePublishing,
			Generation: 1,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID:   "ckpt-lost-notfound",
				ManifestRef:    "oci://r.example/ns/ckpt@sha256:" + strings.Repeat("c", 64),
				ArtifactDigest: strings.Repeat("c", 64),
				PublishState:   apiv1alpha2.CheckpointPublishStatePublishing,
				FastletName:    "fastlet-a",
				FastletPodUID:  "pod-a",
			},
		}
		require.NoError(t, reconciler.Status().Update(ctx, current))
		current = getControllerSandbox(t, reconciler, sandbox.Name)

		res, err := reconciler.markCheckpointPublishLost(ctx, reconciler.Orchestrator, current, "upload failed")
		require.NoError(t, err)
		require.Zero(t, res.RequeueAfter)

		persisted := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeFailed, persisted.Status.Runtime.State)
		require.True(t, persisted.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, ReasonCheckpointPublishLost))
		env, envErr := assignment.AssignmentFromAnnotation(persisted)
		require.NoError(t, envErr)
		require.Nil(t, env)
		fastlet.mu.Lock()
		require.GreaterOrEqual(t, fastlet.deleteCall, 1, "markCheckpointPublishLost must tombstone/delete assignment on Fastlet before clearing")
		fastlet.mu.Unlock()
	})
}

func TestPublishingPollIntervalBackoff(t *testing.T) {
	now := time.Now()
	recent := metav1.NewTime(now.Add(-5 * time.Second))
	aged := metav1.NewTime(now.Add(-15 * time.Second))

	require.Equal(t, 500*time.Millisecond, publishingPollInterval(&recent, now, time.Second))
	require.Equal(t, 3*time.Second, publishingPollInterval(&aged, now, time.Second))
	require.Equal(t, 5*time.Second, publishingPollInterval(&aged, now, 2*time.Second))
	// Fast sub-second test overrides stay unthrottled.
	require.Equal(t, 50*time.Millisecond, publishingPollInterval(&aged, now, 50*time.Millisecond))
}

func TestProjectResumeFromCheckpointTerminalFailureSurfacesRuntimeFailed(t *testing.T) {
	now := metav1.Now()
	sbx := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-resume-fail", Namespace: "default", UID: "uid-resume-fail", Generation: 3},
		Spec:       apiv1alpha2.SandboxSpec{State: apiv1alpha2.SandboxStateRunning},
		Status: apiv1alpha2.SandboxStatus{
			Runtime: apiv1alpha2.RuntimeStatus{
				State:            apiv1alpha2.RuntimeResuming,
				PausedExpireTime: &now,
				Checkpoint: &apiv1alpha2.CheckpointStatus{
					CheckpointID:   "ckpt-1",
					ManifestRef:    "s3://bucket/ckpt-1/manifest.json",
					ArtifactDigest: "sha256:ckpt1",
					PublishState:   apiv1alpha2.CheckpointPublishStatePublished,
				},
			},
		},
	}
	observed := &fastletapi.SandboxStatus{
		SandboxID: string(sbx.UID),
		Runtime: fastletapi.RuntimeObservation{
			State:   fastletapi.RuntimeStateFailed,
			Message: "import vault state: unknown vault key id",
		},
	}

	orchestration.ProjectObservedStatus(&sbx.Status, sbx, observed)
	projectResumeFromCheckpoint(&sbx.Status, sbx, observed)

	require.Equal(t, apiv1alpha2.RuntimeFailed, sbx.Status.Runtime.State, "terminal resume failure must not be overwritten back to RuntimeResuming")
	require.Nil(t, sbx.Status.Runtime.Checkpoint, "terminal RuntimeFailed must clear Checkpoint to stay consistent with CheckpointActive()")
	require.Nil(t, sbx.Status.Runtime.PausedExpireTime)
	require.Zero(t, sbx.Status.Runtime.PauseAttempt)
	require.True(t, sbx.Status.HasCondition(apiv1alpha2.SandboxConditionSuspended, metav1.ConditionFalse, "ResumeFailed"))
}

func TestReconcileEnsureRollsBackPreLaunchColdResumeFailurePreservingCheckpoint(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	ctx := context.Background()

	// First let controller reconcile once to populate resolved resources & assignment.
	reconcileTwice(t, reconciler, sandbox.Name)
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	assign, err := assignment.AssignmentFromAnnotation(current)
	require.NoError(t, err)
	require.NotNil(t, assign)
	if current.Annotations == nil {
		current.Annotations = map[string]string{}
	}
	current.Annotations[lifecycle.AnnotationResume] = `{"pauseID":"p1","checkpointID":"ckpt-cold-vault"}`
	require.NoError(t, reconciler.Update(ctx, current))

	current = getControllerSandbox(t, reconciler, sandbox.Name)
	now := metav1.Now()
	current.Status.Placement = assign.StatusPlacement()
	current.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State:      apiv1alpha2.RuntimeResuming,
		Generation: assign.InstanceGeneration,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:   "ckpt-cold-vault",
			ManifestRef:    "s3://bucket/ckpt-cold-vault/manifest.json",
			ArtifactDigest: "sha256:coldvault1",
			PausedAt:       &now,
			PublishState:   apiv1alpha2.CheckpointPublishStatePublished,
		},
	}
	current.Status.DataPlane = apiv1alpha2.DataPlaneStatus{State: apiv1alpha2.DataPlanePending, RouteGeneration: assign.RouteGeneration}
	require.NoError(t, reconciler.Status().Update(ctx, current))

	fastlet.mu.Lock()
	fastlet.ensurePhase = "failed-checkpoint-preserved"
	fastlet.runtimes[string(current.UID)] = "failed-checkpoint-preserved"
	fastlet.mu.Unlock()

	res, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)
	require.True(t, res.Requeue || res.RequeueAfter == 0)

	updated := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.SandboxStatePaused, updated.Spec.State, "pre-launch cold resume failure must revert spec.state to Paused for retry")
	require.Equal(t, apiv1alpha2.RuntimePaused, updated.Status.Runtime.State)
	require.True(t, updated.Status.Runtime.CheckpointActive(), "checkpoint must remain active and protected from GC")
	require.NotNil(t, updated.Status.Runtime.Checkpoint)
	require.Equal(t, "ckpt-cold-vault", updated.Status.Runtime.Checkpoint.CheckpointID)
	require.Empty(t, updated.Status.Placement.FastletName)
	require.Equal(t, assign.Attempt, updated.Status.Placement.Attempt)
	require.Equal(t, assign.RouteGeneration+1, updated.Status.DataPlane.RouteGeneration, "consumed route generation must advance")
	require.True(t, updated.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, "ResumeFailed"))
	require.True(t, updated.Status.HasCondition(apiv1alpha2.SandboxConditionSuspended, metav1.ConditionTrue, "ResumeFailed"))
	env, envErr := assignment.AssignmentFromAnnotation(updated)
	require.NoError(t, envErr)
	require.Nil(t, env, "consumed assignment annotation must be cleared")
	require.Empty(t, updated.Annotations[lifecycle.AnnotationResume], "resume annotation must be cleared for clean retry")

	fastlet.mu.Lock()
	require.GreaterOrEqual(t, fastlet.deleteCall, 1, "failed pre-launch attempt must be deleted/tombstoned on Fastlet")
	require.Zero(t, fastlet.snapshotDeleteCall, "preserved checkpoint must not be canceled or deleted")
	fastlet.mu.Unlock()
}

func TestRollbackPreLaunchColdResumePersistsBeforeAsyncDeleteAndFencesConcurrentReset(t *testing.T) {
	t.Run("async Stopping poll after Delete continues rollback via reconcilePause without losing checkpoint", func(t *testing.T) {
		reconciler, _, fastlet, sandbox := newControllerHarness(t)
		ctx := context.Background()

		reconcileTwice(t, reconciler, sandbox.Name)
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		assign, err := assignment.AssignmentFromAnnotation(current)
		require.NoError(t, err)
		require.NotNil(t, assign)

		now := metav1.Now()
		current.Status.Placement = assign.StatusPlacement()
		current.Status.Runtime = apiv1alpha2.RuntimeStatus{
			State:      apiv1alpha2.RuntimeResuming,
			Generation: assign.InstanceGeneration,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID:   "ckpt-cold-async-del",
				ManifestRef:    "s3://bucket/ckpt-cold-async-del/manifest.json",
				ArtifactDigest: "sha256:coldasync1",
				PausedAt:       &now,
				PublishState:   apiv1alpha2.CheckpointPublishStatePublished,
			},
		}
		current.Status.DataPlane = apiv1alpha2.DataPlaneStatus{State: apiv1alpha2.DataPlanePending, RouteGeneration: assign.RouteGeneration}
		require.NoError(t, reconciler.Status().Update(ctx, current))

		// Simulate Fastlet Delete failing transiently on the first call (runtime still present,
		// so RuntimeGone would be false / Stopping on subsequent polls).
		fastlet.mu.Lock()
		fastlet.ensurePhase = "failed-checkpoint-preserved"
		fastlet.runtimes[string(current.UID)] = "failed-checkpoint-preserved"
		fastlet.deleteErr = errors.New("async delete still stopping")
		fastlet.mu.Unlock()

		res, err := reconciler.Reconcile(ctx, requestFor(sandbox.Name))
		require.ErrorContains(t, err, "async delete still stopping")
		require.Equal(t, DeletionPollInterval, res.RequeueAfter)

		// Durable rollback intent is ALREADY persisted before deletion finished!
		mid := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.SandboxStatePaused, mid.Spec.State)
		require.Equal(t, apiv1alpha2.RuntimePaused, mid.Status.Runtime.State)
		require.NotNil(t, mid.Status.Runtime.Checkpoint)
		midEnv, envErr := assignment.AssignmentFromAnnotation(mid)
		require.NoError(t, envErr)
		require.NotNil(t, midEnv, "assignment annotation must stay persisted until async delete confirms gone")

		// Even if Fastlet now reports Stopping (no CheckpointPreserved), the next
		// reconcile enters reconcilePause -> cleanupSupersededResumeAssignment and completes cleanly.
		fastlet.mu.Lock()
		fastlet.deleteErr = nil
		fastlet.runtimes[string(current.UID)] = "stopping"
		fastlet.mu.Unlock()

		_, err = reconciler.Reconcile(ctx, requestFor(sandbox.Name))
		require.NoError(t, err)
		final := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.SandboxStatePaused, final.Spec.State)
		require.Equal(t, apiv1alpha2.RuntimePaused, final.Status.Runtime.State)
		require.True(t, final.Status.Runtime.CheckpointActive())
		require.NotNil(t, final.Status.Runtime.Checkpoint)
		require.Equal(t, "ckpt-cold-async-del", final.Status.Runtime.Checkpoint.CheckpointID)
		require.Empty(t, final.Status.Placement.FastletName)
		finalEnv, envErr := assignment.AssignmentFromAnnotation(final)
		require.NoError(t, envErr)
		require.Nil(t, finalEnv)
	})

	t.Run("concurrent spec.resetRevision fences both rollback CAS writes", func(t *testing.T) {
		reconciler, _, _, sandbox := newControllerHarness(t)
		ctx := context.Background()

		reconcileTwice(t, reconciler, sandbox.Name)
		assigned := getControllerSandbox(t, reconciler, sandbox.Name)
		assign, err := assignment.AssignmentFromAnnotation(assigned)
		require.NoError(t, err)
		require.NotNil(t, assign)

		now := metav1.Now()
		assigned.Status.Placement = assign.StatusPlacement()
		assigned.Status.Runtime = apiv1alpha2.RuntimeStatus{
			State:      apiv1alpha2.RuntimeResuming,
			Generation: assign.InstanceGeneration,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID:   "ckpt-cold-reset-race",
				ManifestRef:    "s3://bucket/ckpt-cold-reset-race/manifest.json",
				ArtifactDigest: "sha256:coldreset1",
				PausedAt:       &now,
				PublishState:   apiv1alpha2.CheckpointPublishStatePublished,
			},
		}
		require.NoError(t, reconciler.Status().Update(ctx, assigned))
		assignedSnapshot := getControllerSandbox(t, reconciler, sandbox.Name)

		// Concurrently advance spec.resetRevision while the old failed resume is observed.
		resetAt := metav1.NewTime(time.Now().Add(time.Second))
		live := assignedSnapshot.DeepCopy()
		live.Spec.State = apiv1alpha2.SandboxStateRunning
		live.Spec.ResetRevision = &resetAt
		require.NoError(t, reconciler.Update(ctx, live))

		obs := controllerObservation(string(assignedSnapshot.UID), "failed-checkpoint-preserved")
		setControllerObservationIdentity(obs, fastletapi.SandboxIdentity{
			SandboxUID:         string(assignedSnapshot.UID),
			InstanceGeneration: assign.InstanceGeneration,
			RuntimeInstanceID:  assign.RuntimeInstanceID,
			AssignmentAttempt:  assign.Attempt,
			RouteGeneration:    assign.RouteGeneration,
		})

		rolledBack, err := reconciler.rollbackPreLaunchColdResumeStatus(ctx, assignedSnapshot, obs, obs.Runtime.Message)
		require.NoError(t, err)
		require.False(t, rolledBack, "status rollback must abort when spec.resetRevision advanced")

		paused, err := reconciler.rollbackPreLaunchColdResumeSpec(ctx, assignedSnapshot, obs)
		require.NoError(t, err)
		require.Nil(t, paused, "spec rollback must not overwrite Running reset intent with Paused")

		after := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.SandboxStateRunning, after.Spec.State)
		require.Equal(t, apiv1alpha2.RuntimeResuming, after.Status.Runtime.State)
	})
}

func TestReconcileEnsureCancelsPublishingUploadOnTerminalResumeFailure(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	ctx := context.Background()

	reconcileTwice(t, reconciler, sandbox.Name)
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	assign, err := assignment.AssignmentFromAnnotation(current)
	require.NoError(t, err)
	require.NotNil(t, assign)

	now := metav1.Now()
	current.Status.Placement = assign.StatusPlacement()
	current.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State:      apiv1alpha2.RuntimeResuming,
		Generation: assign.InstanceGeneration,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:   "ckpt-pub-term",
			ManifestRef:    "oci://r.example/ns/ckpt@sha256:" + strings.Repeat("e", 64),
			ArtifactDigest: strings.Repeat("e", 64),
			PausedAt:       &now,
			FastletName:    "fastlet-a",
			FastletPodUID:  "pod-a",
			PublishState:   apiv1alpha2.CheckpointPublishStatePublishing,
		},
	}
	current.Status.DataPlane = apiv1alpha2.DataPlaneStatus{State: apiv1alpha2.DataPlanePending, RouteGeneration: assign.RouteGeneration}
	require.NoError(t, reconciler.Status().Update(ctx, current))

	fastlet.mu.Lock()
	fastlet.snapshotInspectPhase = fastletapi.SnapshotPhasePublishing
	fastlet.ensurePhase = "failed"
	fastlet.runtimes[string(current.UID)] = "failed"
	fastlet.mu.Unlock()

	_, err = reconciler.Reconcile(ctx, requestFor(sandbox.Name))
	require.NoError(t, err)

	updated := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeFailed, updated.Status.Runtime.State)
	require.Nil(t, updated.Status.Runtime.Checkpoint, "terminal resume failure must clear Checkpoint")

	fastlet.mu.Lock()
	require.GreaterOrEqual(t, fastlet.snapshotDeleteCall, 1, "terminal resume failure must cancel superseded Publishing upload")
	require.NotNil(t, fastlet.lastSnapshotDelete)
	require.True(t, fastlet.lastSnapshotDelete.CancelPublishing)
	require.Equal(t, "ckpt-pub-term", fastlet.lastSnapshotDelete.Identity.SnapshotUID)
	fastlet.mu.Unlock()
}
