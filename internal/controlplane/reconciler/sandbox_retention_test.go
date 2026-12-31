package reconciler

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/lifecycle"
	orchestration "fast-sandbox/internal/controlplane/orchestrator"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func TestReconcilerPauseTimeoutRollsBackWithOneShotGrace(t *testing.T) {
	now := time.Date(2026, time.December, 10, 18, 59, 50, 0, time.UTC)
	origDeadline := metav1.NewTime(now.Add(10 * time.Second))
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	reconciler.Now = func() time.Time { return now }
	reconciler.Retention = lifecycle.RetentionConfig{
		DefaultPausedRetention:    24 * time.Hour,
		DefaultPausedRetentionSet: true,
		PauseTimeout:              5 * time.Minute,
		PauseRollbackGrace:        2 * time.Minute,
		PauseRollbackGraceSet:     true,
	}

	current := seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), apiv1alpha2.PlacementStatus{
		FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1,
	})
	fastlet.runtimes[string(current.UID)] = "running"
	current.Finalizers = []string{FinalizerName}
	current.Spec.ExpireTime = &origDeadline
	current.Spec.State = apiv1alpha2.SandboxStatePaused
	require.NoError(t, reconciler.Update(t.Context(), current))

	// First reconcile accepts pause before old runtime deadline; Fastlet reports Creating.
	fastlet.snapshotCreateStatus = &fastletapi.SnapshotStatus{Phase: fastletapi.SnapshotPhaseCreating}
	_, err := reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
	require.NoError(t, err)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimePausing, current.Status.Runtime.State)
	require.NotNil(t, current.Status.Runtime.PausedExpireTime)

	// Past original runtime deadline (19:01), still inside 5m --pause-timeout: keeps PAUSING.
	now = now.Add(2 * time.Minute)
	fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{Phase: fastletapi.SnapshotPhaseCreating}
	_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
	require.NoError(t, err)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.SandboxStatePaused, current.Spec.State)
	require.Equal(t, apiv1alpha2.RuntimePausing, current.Status.Runtime.State)

	// At 5m (--pause-timeout), controller aborts pause, rolls spec.state back to Running,
	// grants one-shot 2m grace, clears PausedExpireTime, and cancels Fastlet task.
	now = now.Add(3 * time.Minute)
	res, err := reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, ctrl.Result{Requeue: true}, res)

	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.SandboxStateRunning, current.Spec.State)
	require.NotNil(t, current.Spec.ExpireTime)
	require.Equal(t, now.Add(2*time.Minute).UTC(), current.Spec.ExpireTime.UTC())
	require.Equal(t, "true", current.Annotations[lifecycle.AnnotationPauseGraceApplied])
	require.Empty(t, current.Annotations[lifecycle.AnnotationPause])
	require.Nil(t, current.Status.Runtime.PausedExpireTime)
	require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionSuspended, metav1.ConditionFalse, "PauseTimedOut"))
	fastlet.mu.Lock()
	require.NotNil(t, fastlet.lastSnapshotDelete)
	require.True(t, fastlet.lastSnapshotDelete.CancelPublishing)
	fastlet.mu.Unlock()
}

func TestReconcilerDeclarativePauseAndResumeAcrossRuntimeExpiry(t *testing.T) {
	now := time.Date(2026, time.December, 10, 18, 0, 0, 0, time.UTC)
	origDeadline := metav1.NewTime(now.Add(time.Hour))
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	reconciler.Now = func() time.Time { return now }
	reconciler.Retention = lifecycle.RetentionConfig{
		DefaultPausedRetention:    24 * time.Hour,
		DefaultPausedRetentionSet: true,
		DefaultResumeTimeout:      30 * time.Minute,
	}

	current := seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), apiv1alpha2.PlacementStatus{
		FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1,
	})
	fastlet.runtimes[string(current.UID)] = "running"
	current.Finalizers = []string{FinalizerName}
	current.Spec.ExpireTime = &origDeadline
	current.Spec.State = apiv1alpha2.SandboxStatePaused
	require.NoError(t, reconciler.Update(t.Context(), current))

	// Declarative pause converges to Paused with 24h PausedExpireTime.
	for range 3 {
		_, err := reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
		require.NoError(t, err)
	}
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimePaused, current.Status.Runtime.State)
	require.NotNil(t, current.Status.Runtime.PausedExpireTime)
	require.Equal(t, now.Add(24*time.Hour).UTC(), current.Status.Runtime.PausedExpireTime.UTC())

	// Next morning (14h later): past old 19:00 runtime deadline, inside 24h paused retention.
	now = now.Add(14 * time.Hour)
	current.Spec.State = apiv1alpha2.SandboxStateRunning
	require.NoError(t, reconciler.Update(t.Context(), current))

	_, err := reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
	require.NoError(t, err)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
	require.NotNil(t, current.Spec.ExpireTime)
	require.Equal(t, now.Add(30*time.Minute).UTC(), current.Spec.ExpireTime.UTC())
	require.Nil(t, current.Status.Runtime.PausedExpireTime)
	require.Nil(t, current.Status.Runtime.Checkpoint)

	// After the new 30m runtime deadline passes, Sandbox expires cleanly.
	now = now.Add(31 * time.Minute)
	_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
	require.NoError(t, err)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeStopped, current.Status.Runtime.State)
	require.True(t, current.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, orchestration.ReasonExpired))
}

func TestReconcilerDeclarativeResumeBlockedAfterRetentionExpiry(t *testing.T) {
	cases := []struct {
		name           string
		setExpireAfter time.Duration
	}{
		{name: "without_runtime_expire_time"},
		{name: "with_future_runtime_expire_time", setExpireAfter: 48 * time.Hour},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Date(2026, time.December, 10, 18, 0, 0, 0, time.UTC)
			reconciler, current := seedPausedControllerSandbox(t, func(sandbox *apiv1alpha2.Sandbox) {
				if tc.setExpireAfter > 0 {
					future := metav1.NewTime(now.Add(tc.setExpireAfter))
					sandbox.Spec.ExpireTime = &future
				}
				sandbox.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{
					Mode:     apiv1alpha2.PausedRetentionModeDuration,
					Duration: &metav1.Duration{Duration: time.Hour},
				}
				_, err := lifecycle.AcceptPause(sandbox, "", now, lifecycle.DefaultRetentionConfig())
				require.NoError(t, err)
			})
			reconciler.Now = func() time.Time { return now }

			// Retention elapses before a declarative resume patch arrives.
			now = now.Add(time.Hour + time.Second)
			current.Spec.State = apiv1alpha2.SandboxStateRunning
			require.NoError(t, reconciler.Update(context.Background(), current))

			_, err := reconciler.Reconcile(context.Background(), requestFor(current.Name))
			require.NoError(t, err)
			requirePausedSandboxExpired(t, reconciler, current.Name)

			// Subsequent reconciles must keep the Sandbox Stopped/Expired instead of
			// falling through to reconcileEnsure and booting a fresh runtime.
			res, err := reconciler.Reconcile(context.Background(), requestFor(current.Name))
			require.NoError(t, err)
			require.Equal(t, ctrl.Result{}, res)
			requirePausedSandboxExpired(t, reconciler, current.Name)
			after := getControllerSandbox(t, reconciler, current.Name)
			require.True(t, lifecycle.PausedExpired(after))
			require.Empty(t, after.Status.Placement.FastletName)
		})
	}

	t.Run("explicit_reset_revision_recovers_after_paused_expiration", func(t *testing.T) {
		now := time.Date(2026, time.December, 10, 18, 0, 0, 0, time.UTC)
		reconciler, _, fastlet, sandbox := newControllerHarness(t)
		reconciler.Now = func() time.Time { return now }
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		current.Finalizers = []string{FinalizerName}
		current.Spec.State = apiv1alpha2.SandboxStatePaused
		current.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{
			Mode:     apiv1alpha2.PausedRetentionModeDuration,
			Duration: &metav1.Duration{Duration: time.Hour},
		}
		_, err := lifecycle.AcceptPause(current, "", now, lifecycle.DefaultRetentionConfig())
		require.NoError(t, err)
		require.NoError(t, reconciler.Update(t.Context(), current))
		current.Status.Placement.Attempt = 1
		current.Status.Runtime.State = apiv1alpha2.RuntimePaused
		current.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
			CheckpointID: "ckpt-reset", ManifestRef: "s3://bucket/reset/manifest.json",
			PublishState: apiv1alpha2.CheckpointPublishStatePublished,
		}
		require.NoError(t, reconciler.Status().Update(t.Context(), current))

		// Expire after a declarative flip to Running and confirm steady Stopped/Expired.
		now = now.Add(time.Hour + time.Second)
		current = getControllerSandbox(t, reconciler, sandbox.Name)
		current.Spec.State = apiv1alpha2.SandboxStateRunning
		require.NoError(t, reconciler.Update(t.Context(), current))
		_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
		require.NoError(t, err)
		_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
		require.NoError(t, err)
		requirePausedSandboxExpired(t, reconciler, sandbox.Name)
		fastlet.mu.Lock()
		require.Equal(t, 0, fastlet.ensureCall)
		fastlet.mu.Unlock()

		// Explicit resetRevision clears AnnotationPausedExpired and starts a fresh runtime.
		resetAt := metav1.NewTime(now.Add(time.Second))
		current = getControllerSandbox(t, reconciler, sandbox.Name)
		current.Spec.ResetRevision = &resetAt
		require.NoError(t, reconciler.Update(t.Context(), current))
		_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
		require.NoError(t, err)
		_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
		require.NoError(t, err)

		recovered := getControllerSandbox(t, reconciler, sandbox.Name)
		require.False(t, lifecycle.PausedExpired(recovered))
		require.Equal(t, apiv1alpha2.RuntimeReady, recovered.Status.Runtime.State)
		require.NotNil(t, recovered.Status.Runtime.AcceptedResetRevision)
		require.True(t, recovered.Status.Runtime.AcceptedResetRevision.Equal(&resetAt))
	})
}

func TestReconcilerPausedExpirationPreservesExpiredConditionAcrossReconciles(t *testing.T) {
	now := time.Date(2026, time.December, 10, 18, 0, 0, 0, time.UTC)
	reconciler, current := seedPausedControllerSandbox(t, func(sandbox *apiv1alpha2.Sandbox) {
		sandbox.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{
			Mode:     apiv1alpha2.PausedRetentionModeDuration,
			Duration: &metav1.Duration{Duration: time.Hour},
		}
		_, err := lifecycle.AcceptPause(sandbox, "", now, lifecycle.DefaultRetentionConfig())
		require.NoError(t, err)
	})
	reconciler.Now = func() time.Time { return now }

	// Retention elapses while spec.state stays Paused.
	now = now.Add(time.Hour + time.Second)
	_, err := reconciler.Reconcile(context.Background(), requestFor(current.Name))
	require.NoError(t, err)
	requirePausedSandboxExpired(t, reconciler, current.Name)

	// Subsequent reconciles (triggered by completeExpiration clearing AnnotationPause)
	// must keep Ready=False Reason=Expired instead of overwriting it with PauseUnsupported.
	res, err := reconciler.Reconcile(context.Background(), requestFor(current.Name))
	require.NoError(t, err)
	require.Equal(t, ctrl.Result{}, res)
	requirePausedSandboxExpired(t, reconciler, current.Name)
}

func TestReconcilerDeletionDrainsDeferredExpirationCleanupBeforeFinalizerRemoval(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	current := seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), apiv1alpha2.PlacementStatus{
		FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1,
	})
	oldAssignment := current.Annotations[assignment.AnnotationAssignment]
	fastlet.runtimes[string(current.UID)] = "running"

	pendingJSON, err := json.Marshal([]expirationClaim{{
		Assignment:        oldAssignment,
		Placement:         current.Status.Placement,
		RuntimeGeneration: current.Status.Runtime.Generation,
		RouteGeneration:   current.Status.DataPlane.RouteGeneration,
	}})
	require.NoError(t, err)
	delete(current.Annotations, assignment.AnnotationAssignment)
	current.Annotations[annotationExpirationCleanup] = string(pendingJSON)
	current.Finalizers = []string{FinalizerName}
	require.NoError(t, reconciler.Update(t.Context(), current))
	current.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
	require.NoError(t, reconciler.Status().Update(t.Context(), current))
	require.NoError(t, reconciler.Delete(t.Context(), current))

	// While old Fastlet delete fails, finalizer must stay and old runtime remains tracked.
	fastlet.mu.Lock()
	fastlet.deleteErr = errors.New("fastlet temporarily unreachable")
	fastlet.mu.Unlock()
	_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
	require.Error(t, err)
	stillThere := getControllerSandbox(t, reconciler, sandbox.Name)
	require.True(t, controllerutil.ContainsFinalizer(stillThere, FinalizerName))
	require.NotEmpty(t, stillThere.Annotations[annotationExpirationCleanup])

	// Once old Fastlet accepts DeleteSandbox, deferred cleanup completes and finalizer is removed.
	fastlet.mu.Lock()
	fastlet.deleteErr = nil
	fastlet.mu.Unlock()
	_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
	require.NoError(t, err)
	var gone apiv1alpha2.Sandbox
	err = reconciler.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: sandbox.Name}, &gone)
	require.True(t, apierrors.IsNotFound(err))
	fastlet.mu.Lock()
	require.Empty(t, fastlet.runtimes[string(current.UID)])
	fastlet.mu.Unlock()
}

func TestReconcilerDeferredCleanupSkipsUnassignedClaim(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	pendingJSON, err := json.Marshal([]expirationClaim{{
		Assignment:        "",
		RuntimeGeneration: 1,
		RouteGeneration:   1,
	}})
	require.NoError(t, err)
	if current.Annotations == nil {
		current.Annotations = map[string]string{}
	}
	current.Annotations[annotationExpirationCleanup] = string(pendingJSON)
	current.Finalizers = []string{FinalizerName}
	require.NoError(t, reconciler.Update(t.Context(), current))

	_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
	require.NoError(t, err)
	updated := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Empty(t, updated.Annotations[annotationExpirationCleanup])
	require.Equal(t, apiv1alpha2.RuntimeReady, updated.Status.Runtime.State)
	fastlet.mu.Lock()
	require.Equal(t, 0, fastlet.deleteCall)
	fastlet.mu.Unlock()
}

func TestReconcilerDeferredCleanupDoesNotBlockRecovery(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	current := seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), apiv1alpha2.PlacementStatus{
		FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1,
	})
	oldAssignment := current.Annotations[assignment.AnnotationAssignment]
	pendingJSON, err := json.Marshal([]expirationClaim{{
		Assignment:        oldAssignment,
		Placement:         current.Status.Placement,
		RuntimeGeneration: current.Status.Runtime.Generation,
		RouteGeneration:   current.Status.DataPlane.RouteGeneration,
	}})
	require.NoError(t, err)
	delete(current.Annotations, assignment.AnnotationAssignment)
	current.Annotations[annotationExpirationCleanup] = string(pendingJSON)
	current.Finalizers = []string{FinalizerName}
	require.NoError(t, reconciler.Update(t.Context(), current))
	current.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
	current.Status.Runtime.Generation = apiv1alpha2.NextInstanceGeneration(current.Status.Runtime.Generation)
	current.Status.Runtime.State = apiv1alpha2.RuntimePending
	require.NoError(t, reconciler.Status().Update(t.Context(), current))

	// Old Fastlet delete fails transiently, yet new generation recovery still proceeds.
	fastlet.mu.Lock()
	fastlet.deleteErr = errors.New("old fastlet busy")
	fastlet.mu.Unlock()
	res, err := reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
	require.NoError(t, err)
	require.Equal(t, DeletionPollInterval, res.RequeueAfter)
	recovered := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeReady, recovered.Status.Runtime.State)
	require.NotEmpty(t, recovered.Annotations[annotationExpirationCleanup])
}

func TestReconcilerDeclarativePublishingResumeProbesRemoteCheckpoint(t *testing.T) {
	now := time.Date(2026, time.December, 10, 18, 0, 0, 0, time.UTC)
	reconciler, _, _, sandbox := newControllerHarness(t)
	reconciler.Now = func() time.Time { return now }
	reconciler.Retention = lifecycle.RetentionConfig{
		DefaultPausedRetention:    24 * time.Hour,
		DefaultPausedRetentionSet: true,
		DefaultResumeTimeout:      30 * time.Minute,
	}
	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Finalizers = []string{FinalizerName}
	current.Spec.State = apiv1alpha2.SandboxStatePaused
	current.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{
		Mode:     apiv1alpha2.PausedRetentionModeDuration,
		Duration: &metav1.Duration{Duration: 24 * time.Hour},
	}
	_, err := lifecycle.AcceptPause(current, "", now, reconciler.Retention)
	require.NoError(t, err)
	require.NoError(t, reconciler.Update(t.Context(), current))
	current.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: 1}
	current.Status.Runtime.State = apiv1alpha2.RuntimePublishing
	current.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
		CheckpointID:  "ckpt-publishing",
		ManifestRef:   "s3://bucket/publishing/manifest.json",
		PublishState:  apiv1alpha2.CheckpointPublishStatePublishing,
		FastletName:   "gone-fastlet",
		FastletPodUID: "gone-pod-uid",
	}
	require.NoError(t, reconciler.Status().Update(t.Context(), current))

	probed := false
	reconciler.ProbeRemoteCheckpoint = func(_ context.Context, _ *apiv1alpha2.Sandbox, _ *apiv1alpha2.CheckpointStatus) (bool, error) {
		probed = true
		return true, nil
	}

	// Declaratively flip spec.state=Running even though producing Fastlet is gone.
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	current.Spec.State = apiv1alpha2.SandboxStateRunning
	require.NoError(t, reconciler.Update(t.Context(), current))

	res, err := reconciler.Reconcile(t.Context(), requestFor(current.Name))
	require.NoError(t, err)
	require.True(t, probed, "declarative Publishing resume must probe remote checkpoint")
	require.True(t, res.Requeue)
	promoted := getControllerSandbox(t, reconciler, current.Name)
	require.NotNil(t, promoted.Status.Runtime.Checkpoint)
	require.Equal(t, apiv1alpha2.CheckpointPublishStatePublished, promoted.Status.Runtime.Checkpoint.PublishState)

	_, err = reconciler.Reconcile(t.Context(), requestFor(current.Name))
	require.NoError(t, err)
	resumed := getControllerSandbox(t, reconciler, current.Name)
	require.Equal(t, apiv1alpha2.RuntimeReady, resumed.Status.Runtime.State)
	require.Nil(t, resumed.Status.Runtime.Checkpoint)
	require.Nil(t, resumed.Status.Runtime.PausedExpireTime)
}

func TestReconcilerPauseTimeoutFenceSkipsSupersededPause(t *testing.T) {
	now := time.Date(2026, time.December, 10, 18, 0, 0, 0, time.UTC)
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	reconciler.Now = func() time.Time { return now }
	reconciler.Retention = lifecycle.RetentionConfig{
		DefaultPausedRetention:    24 * time.Hour,
		DefaultPausedRetentionSet: true,
		PauseTimeout:              5 * time.Minute,
		PauseRollbackGrace:        2 * time.Minute,
		PauseRollbackGraceSet:     true,
	}

	current := seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), apiv1alpha2.PlacementStatus{
		FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1,
	})
	fastlet.runtimes[string(current.UID)] = "running"
	current.Finalizers = []string{FinalizerName}
	p1, err := lifecycle.AcceptPause(current, "pause-1", now, reconciler.Retention)
	require.NoError(t, err)
	require.NoError(t, reconciler.Update(t.Context(), current))

	// Take a stale snapshot of Pause #1, then advance the live CR through cancel -> Pause #2.
	stale := getControllerSandbox(t, reconciler, sandbox.Name)
	live := getControllerSandbox(t, reconciler, sandbox.Name)
	live.Spec.State = apiv1alpha2.SandboxStateRunning
	live.Generation++
	require.NoError(t, reconciler.Update(t.Context(), live))
	live = getControllerSandbox(t, reconciler, sandbox.Name)
	p2, err := lifecycle.AcceptPause(live, "pause-2", now.Add(4*time.Minute), reconciler.Retention)
	require.NoError(t, err)
	require.NotEqual(t, p1.ID, p2.ID)
	require.NoError(t, reconciler.Update(t.Context(), live))

	// Stale timeout rollback from Pause #1 must NOT roll back Pause #2.
	now = now.Add(6 * time.Minute)
	_, rolledBack, err := reconciler.rollbackPausedSandboxToRunning(
		t.Context(),
		reconciler.Orchestrator,
		stale,
		p1.ID,
		stale.Status.Runtime.PauseAttempt,
		pauseCheckpointID(stale),
		"PauseTimedOut",
		"stale timeout",
		true,
	)
	require.NoError(t, err)
	require.False(t, rolledBack)

	after := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.SandboxStatePaused, after.Spec.State)
	afterPause, err := lifecycle.ReadPause(after)
	require.NoError(t, err)
	require.NotNil(t, afterPause)
	require.Equal(t, p2.ID, afterPause.ID)
}

func TestReconcilerPersistCheckpointFencedByPauseIDAndRollbackFence(t *testing.T) {
	now := time.Date(2026, time.December, 10, 18, 0, 0, 0, time.UTC)
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	reconciler.Now = func() time.Time { return now }
	reconciler.Retention = lifecycle.RetentionConfig{
		DefaultPausedRetention:    24 * time.Hour,
		DefaultPausedRetentionSet: true,
		PauseTimeout:              5 * time.Minute,
	}

	current := seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), apiv1alpha2.PlacementStatus{
		FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1,
	})
	fastlet.runtimes[string(current.UID)] = "running"
	current.Finalizers = []string{FinalizerName}
	p1, err := lifecycle.AcceptPause(current, "pause-1", now, reconciler.Retention)
	require.NoError(t, err)
	require.NoError(t, reconciler.Update(t.Context(), current))
	staleP1 := getControllerSandbox(t, reconciler, sandbox.Name)

	// Simulate Pause #1 spec rollback immediately superseded by Pause #2 before
	// status.runtime.pauseAttempt could be incremented.
	committedRollback := getControllerSandbox(t, reconciler, sandbox.Name)
	committedRollback.Spec.State = apiv1alpha2.SandboxStateRunning
	committedRollback.Generation++
	lifecycle.ClearPause(committedRollback)
	require.NoError(t, reconciler.Update(t.Context(), committedRollback))

	live := getControllerSandbox(t, reconciler, sandbox.Name)
	live.Generation++
	p2, err := lifecycle.AcceptPause(live, "pause-2", now.Add(time.Minute), reconciler.Retention)
	require.NoError(t, err)
	require.NotEqual(t, p1.ID, p2.ID)
	require.NoError(t, reconciler.Update(t.Context(), live))

	// Rollback status fence must report fenced=false because Pause #2 superseded committedRollback.
	fenced, err := reconciler.patchFencedPauseRollbackStatus(
		t.Context(),
		reconciler.durableClient(reconciler.Orchestrator),
		committedRollback,
		staleP1.Status.Runtime.PauseAttempt,
		"PauseTimedOut",
		"timed out",
	)
	require.NoError(t, err)
	require.False(t, fenced)

	// Even with unchanged pauseAttempt, Pause #1's stale checkpoint commit must be rejected by pauseID fence.
	_, err = reconciler.persistPauseCheckpoint(t.Context(), reconciler.Orchestrator, staleP1, pauseCheckpointID(staleP1), &fastletapi.SnapshotStatus{
		Phase:          fastletapi.SnapshotPhaseSucceeded,
		ManifestRef:    "s3://bucket/stale/manifest.json",
		ArtifactDigest: "sha256:stale",
		SizeBytes:      1024,
	}, apiv1alpha2.CheckpointPublishStatePublished)
	require.NoError(t, err)

	after := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Nil(t, after.Status.Runtime.Checkpoint)
	require.Equal(t, apiv1alpha2.RuntimeReady, after.Status.Runtime.State)
	require.Equal(t, p2.ID, lifecycle.PauseID(after))
	fastlet.mu.Lock()
	require.Equal(t, 0, fastlet.deleteCall)
	require.Equal(t, "running", fastlet.runtimes[string(after.UID)])
	fastlet.mu.Unlock()
}

func TestReconcilerDeletionRepairsStalePlacementFromExpirationClaim(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	current := seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), apiv1alpha2.PlacementStatus{
		FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1,
	})
	oldAssignment := current.Annotations[assignment.AnnotationAssignment]
	fastlet.runtimes[string(current.UID)] = "running"

	claimJSON, err := json.Marshal(expirationClaim{
		Assignment:        oldAssignment,
		Placement:         current.Status.Placement,
		RuntimeGeneration: current.Status.Runtime.Generation,
		RouteGeneration:   current.Status.DataPlane.RouteGeneration,
	})
	require.NoError(t, err)

	// Simulate crash mid-releaseExpirationAssignment: AnnotationAssignment already
	// removed, Status.Placement still populated, AnnotationExpiration still present.
	delete(current.Annotations, assignment.AnnotationAssignment)
	current.Annotations[lifecycle.AnnotationExpiration] = string(claimJSON)
	current.Finalizers = []string{FinalizerName}
	require.NoError(t, reconciler.Update(t.Context(), current))
	require.NoError(t, reconciler.Delete(t.Context(), current))

	_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
	require.NoError(t, err)
	var gone apiv1alpha2.Sandbox
	err = reconciler.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: sandbox.Name}, &gone)
	require.True(t, apierrors.IsNotFound(err))
	fastlet.mu.Lock()
	require.Empty(t, fastlet.runtimes[string(current.UID)])
	fastlet.mu.Unlock()
}

func TestReconcilerDeletionDeletesCurrentRuntimeWhileDeferredCleanupUnreachable(t *testing.T) {
	reconciler, _, fastlet, sandbox := newControllerHarness(t)
	// Create a live Pod for the unreachable old Fastlet (not in registry so Delete returns unavailable).
	oldPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "fastlet-old", Namespace: "default", UID: types.UID("pod-old")},
	}
	require.NoError(t, reconciler.Create(t.Context(), oldPod))

	current := seedReadyControllerAssignment(t, reconciler, getControllerSandbox(t, reconciler, sandbox.Name), apiv1alpha2.PlacementStatus{
		FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 2,
	})
	fastlet.runtimes[string(current.UID)] = "running"

	curEnv, err := assignment.AssignmentFromAnnotation(current)
	require.NoError(t, err)
	require.NotNil(t, curEnv)
	oldEnv := *curEnv
	oldEnv.FastletName = "fastlet-old"
	oldEnv.FastletPodUID = "pod-old"
	oldEnv.Attempt = 1
	oldEnv.InstanceGeneration = 1
	oldEnv.RouteGeneration = 1
	oldEnv.RuntimeInstanceID = "rt-old"
	oldEnvelope, err := assignment.EncodeAssignment(oldEnv)
	require.NoError(t, err)
	pendingJSON, err := json.Marshal([]expirationClaim{{
		Assignment:        oldEnvelope,
		Placement:         apiv1alpha2.PlacementStatus{FastletName: "fastlet-old", FastletPodUID: "pod-old", Attempt: 1},
		RuntimeGeneration: 1,
		RouteGeneration:   1,
	}})
	require.NoError(t, err)
	current.Annotations[annotationExpirationCleanup] = string(pendingJSON)
	current.Finalizers = []string{FinalizerName}
	require.NoError(t, reconciler.Update(t.Context(), current))
	require.NoError(t, reconciler.Delete(t.Context(), current))

	// First reconcile: old Fastlet is unreachable, yet current runtime on fastlet-a MUST still be deleted
	// while the finalizer stays until the old cleanup completes.
	_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
	require.NoError(t, err)
	fastlet.mu.Lock()
	require.Equal(t, 1, fastlet.deleteCall)
	require.Empty(t, fastlet.runtimes[string(current.UID)])
	fastlet.mu.Unlock()
	stillThere := getControllerSandbox(t, reconciler, sandbox.Name)
	require.True(t, controllerutil.ContainsFinalizer(stillThere, FinalizerName))
	require.NotEmpty(t, stillThere.Annotations[annotationExpirationCleanup])

	// Once old Pod disappears, deferred cleanup completes and finalizer is removed.
	require.NoError(t, reconciler.Delete(t.Context(), oldPod))
	_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
	require.NoError(t, err)
	var gone apiv1alpha2.Sandbox
	err = reconciler.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: sandbox.Name}, &gone)
	require.True(t, apierrors.IsNotFound(err))
}

type failOnceResetClient struct {
	client.Client
	failUpdateErr       error
	failStatusUpdateErr error
}

func (c *failOnceResetClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if c.failUpdateErr != nil {
		err := c.failUpdateErr
		c.failUpdateErr = nil
		return err
	}
	return c.Client.Update(ctx, obj, opts...)
}

func (c *failOnceResetClient) Status() client.SubResourceWriter {
	return &failOnceStatusWriter{SubResourceWriter: c.Client.Status(), parent: c}
}

type failOnceStatusWriter struct {
	client.SubResourceWriter
	parent *failOnceResetClient
}

func (w *failOnceStatusWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if w.parent.failStatusUpdateErr != nil {
		err := w.parent.failStatusUpdateErr
		w.parent.failStatusUpdateErr = nil
		return err
	}
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

func TestReconcilerResetRecoveryWhenLifecycleOrStatusWriteFails(t *testing.T) {
	cases := []struct {
		name            string
		failUpdate      bool
		failStatusWrite bool
	}{
		{name: "lifecycle_cleanup_update_fails_once", failUpdate: true},
		{name: "commit_reset_status_update_fails_once", failStatusWrite: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Date(2026, time.December, 10, 18, 0, 0, 0, time.UTC)
			reconciler, _, _, sandbox := newControllerHarness(t)
			reconciler.Now = func() time.Time { return now }

			current := getControllerSandbox(t, reconciler, sandbox.Name)
			current.Finalizers = []string{FinalizerName}
			current.Spec.State = apiv1alpha2.SandboxStateRunning
			lifecycle.MarkPausedExpired(current)
			resetAt := metav1.NewTime(now.Add(time.Minute))
			current.Spec.ResetRevision = &resetAt
			require.NoError(t, reconciler.Update(t.Context(), current))
			current.Status.Runtime.State = apiv1alpha2.RuntimeStopped
			require.NoError(t, reconciler.Status().Update(t.Context(), current))

			wrapper := &failOnceResetClient{Client: reconciler.Client}
			if tc.failUpdate {
				wrapper.failUpdateErr = errors.New("transient metadata update failure")
			}
			if tc.failStatusWrite {
				wrapper.failStatusUpdateErr = errors.New("transient status update failure")
			}
			reconciler.Client = wrapper
			reconciler.Orchestrator.Client = wrapper

			// First reconcile fails at the injected write; AcceptedResetRevision must NOT advance prematurely.
			_, err := reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
			require.Error(t, err)
			mid := getControllerSandbox(t, reconciler, sandbox.Name)
			require.Nil(t, mid.Status.Runtime.AcceptedResetRevision)
			if tc.failUpdate {
				require.True(t, lifecycle.PausedExpired(mid))
			} else {
				require.False(t, lifecycle.PausedExpired(mid))
			}

			// Subsequent reconciles finish reset and boot a fresh Ready runtime without stranding.
			_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
			require.NoError(t, err)
			_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
			require.NoError(t, err)

			recovered := getControllerSandbox(t, reconciler, sandbox.Name)
			require.False(t, lifecycle.PausedExpired(recovered))
			require.NotNil(t, recovered.Status.Runtime.AcceptedResetRevision)
			require.True(t, recovered.Status.Runtime.AcceptedResetRevision.Equal(&resetAt))
			require.Equal(t, apiv1alpha2.RuntimeReady, recovered.Status.Runtime.State)
		})
	}
}

func TestReconcilerEqualMetav1TimeAcrossLocations(t *testing.T) {
	nowUTC := time.Date(2026, time.December, 10, 18, 0, 0, 0, time.UTC)
	cst := time.FixedZone("CST", 8*3600)
	origDeadlineUTC := metav1.NewTime(nowUTC.Add(time.Hour))
	origDeadlineCST := metav1.NewTime(origDeadlineUTC.In(cst))

	reconciler, _, _, sandbox := newControllerHarness(t)
	reconciler.Now = func() time.Time { return nowUTC }
	reconciler.Retention = lifecycle.RetentionConfig{
		DefaultPausedRetention:    24 * time.Hour,
		DefaultPausedRetentionSet: true,
		DefaultResumeTimeout:      30 * time.Minute,
	}

	current := getControllerSandbox(t, reconciler, sandbox.Name)
	current.Finalizers = []string{FinalizerName}
	current.Spec.ExpireTime = &origDeadlineUTC
	pauseRec, err := lifecycle.AcceptPause(current, "", nowUTC, reconciler.Retention)
	require.NoError(t, err)
	require.NoError(t, reconciler.Update(t.Context(), current))
	current.Status.Placement.Attempt = 1
	current.Status.Runtime.State = apiv1alpha2.RuntimePaused
	current.Status.Runtime.PausedExpireTime = &metav1.Time{Time: pauseRec.PausedExpireTime.In(cst)}
	current.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
		CheckpointID: "ckpt-tz", ManifestRef: "s3://bucket/tz/manifest.json",
		PublishState: apiv1alpha2.CheckpointPublishStatePublished,
	}
	require.NoError(t, reconciler.Status().Update(t.Context(), current))

	// syncPausedExpireStatus must recognize equal instants across UTC and CST without patching.
	require.True(t, equalMetav1Time(current.Status.Runtime.PausedExpireTime, pauseRec.PausedExpireTime))

	// Move past old deadline and declaratively resume with the unchanged instant represented in CST.
	nowUTC = nowUTC.Add(14 * time.Hour)
	current = getControllerSandbox(t, reconciler, sandbox.Name)
	current.Spec.State = apiv1alpha2.SandboxStateRunning
	current.Spec.ExpireTime = &origDeadlineCST
	require.NoError(t, reconciler.Update(t.Context(), current))

	_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
	require.NoError(t, err)
	resumed := getControllerSandbox(t, reconciler, sandbox.Name)
	require.Equal(t, apiv1alpha2.RuntimeReady, resumed.Status.Runtime.State)
	require.NotNil(t, resumed.Spec.ExpireTime)
	require.True(t, resumed.Spec.ExpireTime.Time.Equal(nowUTC.Add(30*time.Minute)))
}

func TestReconcilerDeclarativeResumeInvalidDeadlineSurfacesConditionAndRecovers(t *testing.T) {
	now := time.Date(2026, time.December, 10, 18, 0, 0, 0, time.UTC)
	origDeadline := metav1.NewTime(now.Add(time.Hour))

	cases := []struct {
		name           string
		withCheckpoint bool
		mutate         func(*apiv1alpha2.Sandbox)
		wantMsgSubstr  string
	}{
		{
			name:           "cleared_expire_time_to_nil",
			withCheckpoint: true,
			mutate: func(sb *apiv1alpha2.Sandbox) {
				sb.Spec.State = apiv1alpha2.SandboxStateRunning
				sb.Spec.ExpireTime = nil
			},
			wantMsgSubstr: "future timestamp",
		},
		{
			name:           "explicit_past_expire_time",
			withCheckpoint: true,
			mutate: func(sb *apiv1alpha2.Sandbox) {
				past := metav1.NewTime(now.Add(-5 * time.Minute))
				sb.Spec.State = apiv1alpha2.SandboxStateRunning
				sb.Spec.ExpireTime = &past
			},
			wantMsgSubstr: "must be in the future",
		},
		{
			name:           "explicit_deadline_without_checkpoint",
			withCheckpoint: false,
			mutate: func(sb *apiv1alpha2.Sandbox) {
				future := metav1.NewTime(now.Add(2 * time.Hour))
				sb.Spec.State = apiv1alpha2.SandboxStateRunning
				sb.Spec.ExpireTime = &future
			},
			wantMsgSubstr: "requires a recorded checkpoint",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reconciler, _, _, sandbox := newControllerHarness(t)
			reconciler.Now = func() time.Time { return now }
			reconciler.Retention = lifecycle.RetentionConfig{
				DefaultPausedRetention:    24 * time.Hour,
				DefaultPausedRetentionSet: true,
				DefaultResumeTimeout:      30 * time.Minute,
			}

			current := getControllerSandbox(t, reconciler, sandbox.Name)
			current.Finalizers = []string{FinalizerName}
			current.Spec.ExpireTime = &origDeadline
			_, err := lifecycle.AcceptPause(current, "", now, reconciler.Retention)
			require.NoError(t, err)
			require.NoError(t, reconciler.Update(t.Context(), current))
			current.Status.Placement.Attempt = 1
			if tc.withCheckpoint {
				current.Status.Runtime.State = apiv1alpha2.RuntimePaused
				current.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
					CheckpointID: "ckpt-invalid-resume", ManifestRef: "s3://bucket/invalid/manifest.json",
					PublishState: apiv1alpha2.CheckpointPublishStatePublished,
				}
			} else {
				current.Status.Runtime.State = apiv1alpha2.RuntimePausing
			}
			require.NoError(t, reconciler.Status().Update(t.Context(), current))

			current = getControllerSandbox(t, reconciler, sandbox.Name)
			current.Generation++
			tc.mutate(current)
			require.NoError(t, reconciler.Update(t.Context(), current))

			res, err := reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
			require.NoError(t, err)
			require.Positive(t, res.RequeueAfter)

			blocked := getControllerSandbox(t, reconciler, sandbox.Name)
			require.True(t, blocked.Status.HasCondition(apiv1alpha2.SandboxConditionReady, metav1.ConditionFalse, reasonInvalidResumeDeadline))
			var readyMsg string
			for _, cond := range blocked.Status.Conditions {
				if cond.Type == apiv1alpha2.SandboxConditionReady {
					readyMsg = cond.Message
				}
			}
			require.Contains(t, readyMsg, tc.wantMsgSubstr)
			require.NotEmpty(t, blocked.Annotations[lifecycle.AnnotationPause])

			// Fixing spec.expireTime to a valid future deadline (for checkpointed cases) recovers cleanly.
			if tc.withCheckpoint {
				validFuture := metav1.NewTime(now.Add(2 * time.Hour))
				blocked.Generation++
				blocked.Spec.ExpireTime = &validFuture
				require.NoError(t, reconciler.Update(t.Context(), blocked))
				_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
				require.NoError(t, err)
				resumed := getControllerSandbox(t, reconciler, sandbox.Name)
				require.Equal(t, apiv1alpha2.RuntimeReady, resumed.Status.Runtime.State)
				require.True(t, resumed.Spec.ExpireTime.Time.Equal(validFuture.Time))
			}
		})
	}
}

func TestReconcilerDeclarativeResumeOfPreUpgradePausedCheckpoint(t *testing.T) {
	baseNow := time.Date(2026, time.December, 10, 18, 0, 0, 0, time.UTC)

	t.Run("old_runtime_deadline_elapsed_but_within_paused_retention_resumes_with_default_timeout", func(t *testing.T) {
		now := baseNow.Add(14 * time.Hour)
		reconciler, _, _, sandbox := newControllerHarness(t)
		reconciler.Now = func() time.Time { return now }
		reconciler.Retention = lifecycle.RetentionConfig{
			DefaultPausedRetention:    24 * time.Hour,
			DefaultPausedRetentionSet: true,
			DefaultResumeTimeout:      30 * time.Minute,
		}

		pausedAt := metav1.NewTime(baseNow)
		oldRuntimeExpire := metav1.NewTime(baseNow.Add(time.Hour)) // already elapsed 13h ago
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		current.Finalizers = []string{FinalizerName}
		// Pre-upgrade CR declaratively flipped to Running before AnnotationPause was backfilled.
		current.Spec.State = apiv1alpha2.SandboxStateRunning
		current.Spec.ExpireTime = &oldRuntimeExpire
		require.NoError(t, reconciler.Update(t.Context(), current))
		current.Status.Placement.Attempt = 1
		current.Status.Runtime.State = apiv1alpha2.RuntimePaused
		current.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
			CheckpointID: "ckpt-legacy-1", ManifestRef: "s3://bucket/legacy1/manifest.json",
			PublishState: apiv1alpha2.CheckpointPublishStatePublished,
			PausedAt:     &pausedAt,
		}
		require.NoError(t, reconciler.Status().Update(t.Context(), current))

		_, err := reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
		require.NoError(t, err)

		resumed := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeReady, resumed.Status.Runtime.State)
		require.NotNil(t, resumed.Spec.ExpireTime)
		require.True(t, resumed.Spec.ExpireTime.Time.Equal(now.Add(30*time.Minute)))
		require.NotEmpty(t, resumed.Annotations[lifecycle.AnnotationResume])
	})

	t.Run("old_runtime_deadline_still_future_gets_fresh_default_resume_timeout", func(t *testing.T) {
		now := baseNow.Add(2 * time.Hour)
		reconciler, _, _, sandbox := newControllerHarness(t)
		reconciler.Now = func() time.Time { return now }
		reconciler.Retention = lifecycle.RetentionConfig{
			DefaultPausedRetention:    24 * time.Hour,
			DefaultPausedRetentionSet: true,
			DefaultResumeTimeout:      30 * time.Minute,
		}

		pausedAt := metav1.NewTime(baseNow)
		futureOldExpire := metav1.NewTime(baseNow.Add(10 * time.Hour))
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		current.Finalizers = []string{FinalizerName}
		current.Spec.State = apiv1alpha2.SandboxStateRunning
		current.Spec.ExpireTime = &futureOldExpire
		require.NoError(t, reconciler.Update(t.Context(), current))
		current.Status.Placement.Attempt = 1
		current.Status.Runtime.State = apiv1alpha2.RuntimePaused
		current.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
			CheckpointID: "ckpt-legacy-2", ManifestRef: "s3://bucket/legacy2/manifest.json",
			PublishState: apiv1alpha2.CheckpointPublishStatePublished,
			PausedAt:     &pausedAt,
		}
		require.NoError(t, reconciler.Status().Update(t.Context(), current))

		_, err := reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
		require.NoError(t, err)

		resumed := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, apiv1alpha2.RuntimeReady, resumed.Status.Runtime.State)
		require.NotNil(t, resumed.Spec.ExpireTime)
		require.True(t, resumed.Spec.ExpireTime.Time.Equal(now.Add(30*time.Minute)))
	})

	t.Run("legacy_paused_retention_elapsed_expires_terminally", func(t *testing.T) {
		now := baseNow.Add(25 * time.Hour)
		reconciler, _, fastlet, sandbox := newControllerHarness(t)
		reconciler.Now = func() time.Time { return now }
		reconciler.Retention = lifecycle.RetentionConfig{
			DefaultPausedRetention:    24 * time.Hour,
			DefaultPausedRetentionSet: true,
			DefaultResumeTimeout:      30 * time.Minute,
		}

		pausedAt := metav1.NewTime(baseNow)
		current := getControllerSandbox(t, reconciler, sandbox.Name)
		current.Finalizers = []string{FinalizerName}
		current.Spec.State = apiv1alpha2.SandboxStateRunning
		require.NoError(t, reconciler.Update(t.Context(), current))
		current.Status.Placement.Attempt = 1
		current.Status.Runtime.State = apiv1alpha2.RuntimePaused
		current.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
			CheckpointID: "ckpt-legacy-exp", ManifestRef: "s3://bucket/legacyexp/manifest.json",
			PublishState: apiv1alpha2.CheckpointPublishStatePublished,
			PausedAt:     &pausedAt,
		}
		require.NoError(t, reconciler.Status().Update(t.Context(), current))

		_, err := reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
		require.NoError(t, err)
		_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
		require.NoError(t, err)

		requirePausedSandboxExpired(t, reconciler, sandbox.Name)
		after := getControllerSandbox(t, reconciler, sandbox.Name)
		require.True(t, lifecycle.PausedExpired(after))
		fastlet.mu.Lock()
		require.Equal(t, 0, fastlet.ensureCall)
		fastlet.mu.Unlock()
	})
}

func TestReconcilerDeclarativePausedRetentionUpdate(t *testing.T) {
	baseNow := time.Date(2026, time.December, 29, 10, 0, 0, 0, time.UTC)

	t.Run("extend_switch_unlimited_and_tighten_requeue", func(t *testing.T) {
		now := baseNow
		reconciler, _, _, sandbox := newControllerHarness(t)
		reconciler.Now = func() time.Time { return now }
		reconciler.Retention = lifecycle.RetentionConfig{
			DefaultPausedRetention:    24 * time.Hour,
			DefaultPausedRetentionSet: true,
		}

		current := getControllerSandbox(t, reconciler, sandbox.Name)
		current.Finalizers = []string{FinalizerName}
		current.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{
			Mode:     apiv1alpha2.PausedRetentionModeDuration,
			Duration: &metav1.Duration{Duration: 24 * time.Hour},
		}
		_, err := lifecycle.AcceptPause(current, "", baseNow, reconciler.Retention)
		require.NoError(t, err)
		require.NoError(t, reconciler.Update(t.Context(), current))
		current.Status.Runtime.State = apiv1alpha2.RuntimePaused
		current.Status.Runtime.PausedExpireTime = lifecycle.PausedExpiration(current, reconciler.Retention)
		current.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
			CheckpointID: "ckpt-decl-1", ManifestRef: "s3://bucket/decl1/manifest.json",
			PublishState: apiv1alpha2.CheckpointPublishStatePublished,
			PausedAt:     &metav1.Time{Time: baseNow},
		}
		require.NoError(t, reconciler.Status().Update(t.Context(), current))

		// Declaratively extend to 72h at baseNow + 2h.
		now = baseNow.Add(2 * time.Hour)
		current = getControllerSandbox(t, reconciler, sandbox.Name)
		current.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{
			Mode:     apiv1alpha2.PausedRetentionModeDuration,
			Duration: &metav1.Duration{Duration: 72 * time.Hour},
		}
		require.NoError(t, reconciler.Update(t.Context(), current))

		res, err := reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
		require.NoError(t, err)
		require.Equal(t, PausedRequeueInterval, res.RequeueAfter)

		afterExtend := getControllerSandbox(t, reconciler, sandbox.Name)
		require.NotNil(t, afterExtend.Status.Runtime.PausedExpireTime)
		require.Equal(t, baseNow.Add(72*time.Hour).UTC(), afterExtend.Status.Runtime.PausedExpireTime.UTC())

		// Declaratively switch to Unlimited -> clears PausedExpireTime and stops periodic requeue.
		afterExtend.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{
			Mode: apiv1alpha2.PausedRetentionModeUnlimited,
		}
		require.NoError(t, reconciler.Update(t.Context(), afterExtend))

		res, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
		require.NoError(t, err)
		require.Zero(t, res.RequeueAfter)

		afterUnlim := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Nil(t, afterUnlim.Status.Runtime.PausedExpireTime)
		require.Nil(t, lifecycle.PausedExpiration(afterUnlim, reconciler.Retention))

		// Declaratively shorten to 2h10m (10m remaining from baseNow+2h) -> tightens RequeueAfter to 10m.
		afterUnlim.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{
			Mode:     apiv1alpha2.PausedRetentionModeDuration,
			Duration: &metav1.Duration{Duration: 2*time.Hour + 10*time.Minute},
		}
		require.NoError(t, reconciler.Update(t.Context(), afterUnlim))

		res, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
		require.NoError(t, err)
		require.Equal(t, 10*time.Minute, res.RequeueAfter)

		afterShorten := getControllerSandbox(t, reconciler, sandbox.Name)
		require.NotNil(t, afterShorten.Status.Runtime.PausedExpireTime)
		require.Equal(t, baseNow.Add(2*time.Hour+10*time.Minute).UTC(), afterShorten.Status.Runtime.PausedExpireTime.UTC())
	})

	t.Run("shorten_past_now_expires_immediately", func(t *testing.T) {
		now := baseNow.Add(2 * time.Hour)
		reconciler, _, _, sandbox := newControllerHarness(t)
		reconciler.Now = func() time.Time { return now }
		reconciler.Retention = lifecycle.RetentionConfig{
			DefaultPausedRetention:    24 * time.Hour,
			DefaultPausedRetentionSet: true,
		}

		current := getControllerSandbox(t, reconciler, sandbox.Name)
		current.Finalizers = []string{FinalizerName}
		current.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{
			Mode:     apiv1alpha2.PausedRetentionModeDuration,
			Duration: &metav1.Duration{Duration: 24 * time.Hour},
		}
		_, err := lifecycle.AcceptPause(current, "", baseNow, reconciler.Retention)
		require.NoError(t, err)
		// Direct CRD patch shortens duration to 1h while 2h have already elapsed.
		current.Spec.PausedRetention.Duration = &metav1.Duration{Duration: time.Hour}
		require.NoError(t, reconciler.Update(t.Context(), current))
		current.Status.Runtime.State = apiv1alpha2.RuntimePaused
		current.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
			CheckpointID: "ckpt-decl-short", ManifestRef: "s3://bucket/declshort/manifest.json",
			PublishState: apiv1alpha2.CheckpointPublishStatePublished,
			PausedAt:     &metav1.Time{Time: baseNow},
		}
		require.NoError(t, reconciler.Status().Update(t.Context(), current))

		_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
		require.NoError(t, err)

		requirePausedSandboxExpired(t, reconciler, sandbox.Name)
		after := getControllerSandbox(t, reconciler, sandbox.Name)
		require.True(t, lifecycle.PausedExpired(after))
	})

	t.Run("anti_resurrection_after_old_deadline_elapsed", func(t *testing.T) {
		now := baseNow.Add(25 * time.Hour)
		reconciler, _, _, sandbox := newControllerHarness(t)
		reconciler.Now = func() time.Time { return now }
		reconciler.Retention = lifecycle.RetentionConfig{
			DefaultPausedRetention:    24 * time.Hour,
			DefaultPausedRetentionSet: true,
		}

		current := getControllerSandbox(t, reconciler, sandbox.Name)
		current.Finalizers = []string{FinalizerName}
		current.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{
			Mode:     apiv1alpha2.PausedRetentionModeDuration,
			Duration: &metav1.Duration{Duration: 24 * time.Hour},
		}
		_, err := lifecycle.AcceptPause(current, "", baseNow, reconciler.Retention)
		require.NoError(t, err)
		// After old 24h deadline elapsed, caller tries to extend to Unlimited via CRD patch.
		current.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{
			Mode: apiv1alpha2.PausedRetentionModeUnlimited,
		}
		require.NoError(t, reconciler.Update(t.Context(), current))
		current.Status.Runtime.State = apiv1alpha2.RuntimePaused
		current.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
			CheckpointID: "ckpt-decl-no-revive", ManifestRef: "s3://bucket/norevive/manifest.json",
			PublishState: apiv1alpha2.CheckpointPublishStatePublished,
			PausedAt:     &metav1.Time{Time: baseNow},
		}
		require.NoError(t, reconciler.Status().Update(t.Context(), current))

		_, err = reconciler.Reconcile(t.Context(), requestFor(sandbox.Name))
		require.NoError(t, err)

		requirePausedSandboxExpired(t, reconciler, sandbox.Name)
		after := getControllerSandbox(t, reconciler, sandbox.Name)
		require.True(t, lifecycle.PausedExpired(after))
	})

	t.Run("defers_sync_during_pre_release_pausing_until_checkpoint_persists", func(t *testing.T) {
		now := baseNow.Add(time.Minute)
		reconciler, _, _, sandbox := newControllerHarness(t)
		reconciler.Now = func() time.Time { return now }
		reconciler.Retention = lifecycle.RetentionConfig{
			DefaultPausedRetention:    24 * time.Hour,
			DefaultPausedRetentionSet: true,
		}

		current := getControllerSandbox(t, reconciler, sandbox.Name)
		current.Finalizers = []string{FinalizerName}
		current.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{
			Mode:     apiv1alpha2.PausedRetentionModeDuration,
			Duration: &metav1.Duration{Duration: 24 * time.Hour},
		}
		_, err := lifecycle.AcceptPause(current, "", baseNow, reconciler.Retention)
		require.NoError(t, err)
		origPauseAnn := current.Annotations[lifecycle.AnnotationPause]
		// Direct CRD patch mutates spec.pausedRetention while Checkpoint is still nil (pre-release Pausing).
		current.Spec.PausedRetention.Duration = &metav1.Duration{Duration: 72 * time.Hour}
		require.NoError(t, reconciler.Update(t.Context(), current))
		current.Status.Runtime.State = apiv1alpha2.RuntimePausing
		current.Status.Runtime.PausedExpireTime = lifecycle.PausedExpiration(current, reconciler.Retention)
		require.NoError(t, reconciler.Status().Update(t.Context(), current))

		// reconcilePauseLifecycle must defer syncing AnnotationPause while Checkpoint == nil.
		require.NoError(t, reconciler.reconcilePauseLifecycle(t.Context(), reconciler.Orchestrator, current))
		stillPausing := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, origPauseAnn, stillPausing.Annotations[lifecycle.AnnotationPause])
		require.Equal(t, baseNow.Add(24*time.Hour).UTC(), lifecycle.PausedExpiration(stillPausing, reconciler.Retention).UTC())

		// Once Checkpoint is persisted (Publishing), sync runs immediately and projects 72h.
		stillPausing.Status.Runtime.State = apiv1alpha2.RuntimePublishing
		stillPausing.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
			CheckpointID: "ckpt-decl-defer", ManifestRef: "s3://bucket/decldefer/manifest.json",
			PublishState: apiv1alpha2.CheckpointPublishStatePublishing,
			PausedAt:     &metav1.Time{Time: baseNow},
		}
		require.NoError(t, reconciler.Status().Update(t.Context(), stillPausing))

		require.NoError(t, reconciler.reconcilePauseLifecycle(t.Context(), reconciler.Orchestrator, stillPausing))
		synced := getControllerSandbox(t, reconciler, sandbox.Name)
		require.Equal(t, baseNow.Add(72*time.Hour).UTC(), lifecycle.PausedExpiration(synced, reconciler.Retention).UTC())
		require.NotNil(t, synced.Status.Runtime.PausedExpireTime)
		require.Equal(t, baseNow.Add(72*time.Hour).UTC(), synced.Status.Runtime.PausedExpireTime.UTC())
	})
}
