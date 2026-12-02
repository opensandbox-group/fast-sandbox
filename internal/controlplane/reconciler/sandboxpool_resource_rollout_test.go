package reconciler

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/placement"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func TestResourcePoolEarlyRemovalSurvivesReconcileRestart(t *testing.T) {
	h := newPlannedUpgradeHarness(t, 2, 2, false)
	ctx := t.Context()
	h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 2, PoolMax: 2, BufferMin: 1, BufferMax: 4}
	require.NoError(t, h.client.Update(ctx, h.pool))
	old := getFastletPod(t, h.client, "old-0")
	h.registry.RemoveIfPodUID(placement.NewFastletID(old.Namespace, old.Name), string(old.UID))
	seedControllerRegistry(t, h.registry, resourceAwareControllerFastlet(old.Name, string(old.UID), 0, fastletapi.AdmissionStateOpen, *h.now))
	h.drainer.respond = resourcePoolEmptyDrainACK
	reconcile := func() *placement.PoolEarlyRemoval {
		t.Helper()
		_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
		require.NoError(t, err)
		require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
		require.NotNil(t, h.pool.Status.Upgrade)
		record, held, err := placement.PoolEarlyRemovalFromAnnotation(h.pool)
		require.NoError(t, err)
		if !held {
			return nil
		}
		return &record
	}
	require.Nil(t, reconcile())
	surge := newTemplatePods(h.pods(t))[0]
	surge.Status.Phase = corev1.PodPending
	surge.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}
	require.NoError(t, h.client.Status().Update(ctx, &surge))
	require.Nil(t, reconcile())
	*h.now = h.now.Add(poolUnschedulableWindow + time.Second)
	beforeStatus := errors.New("interrupted after persisting early removal")
	baseClient := h.reconciler.Client.(client.WithWatch)
	h.reconciler.Client = interceptor.NewClient(baseClient, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if obj.GetAnnotations()[placement.AnnotationPoolEarlyRemoval] != "" {
				return beforeStatus
			}
			return c.SubResource(name).Update(ctx, obj, opts...)
		},
	})
	_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.ErrorIs(t, err, beforeStatus)
	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	persisted, held, err := placement.PoolEarlyRemovalFromAnnotation(h.pool)
	require.NoError(t, err)
	require.True(t, held)
	require.NotEmpty(t, persisted.DrainID)
	require.Empty(t, h.drainer.requests)
	require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, old.Name)))

	h.reconciler.Client = baseClient
	h.reconciler.unschedulablePools = nil
	reservation := reconcile()
	require.Equal(t, &persisted, reservation)
	require.Equal(t, string(old.UID), reservation.OldPodUID)
	require.Equal(t, reservation.DrainID, getFastletPod(t, h.client, old.Name).Annotations[placement.AnnotationDrainID])

	h.reconciler.unschedulablePools = nil
	require.Equal(t, reservation, reconcile())
	require.True(t, apierrors.IsNotFound(h.client.Get(ctx, client.ObjectKeyFromObject(old), &corev1.Pod{})))
	require.Equal(t, reservation, reconcile(), "a Pending surge keeps the Pool reservation")
	require.Len(t, h.pods(t), 2)

	h.markSurgeReady(t)
	h.reconciler.unschedulablePools = nil
	require.Equal(t, reservation, reconcile(), "adoption is durable before release")
	replacement := getFastletPod(t, h.client, surge.Name)
	require.Equal(t, surge.UID, replacement.UID)
	require.False(t, poolIsSurge(replacement))
	require.Equal(t, poolAdoptionKey(old.UID, reservation.DrainID), replacement.Annotations[annotationPoolAdoption])
	h.reconciler.unschedulablePools = nil
	require.Nil(t, reconcile())
	require.LessOrEqual(t, len(h.pods(t)), 3)
}

func TestResourcePoolUpgradeStatusUsesServingHealth(t *testing.T) {
	now := time.Date(2026, 11, 27, 0, 0, 0, 500, time.UTC)
	reconciler := &SandboxPoolReconciler{Now: func() time.Time { return now }}
	pool := resourceAwareScalingPool()
	pool.Spec.Capacity.BufferMin = 0
	old := surgeTestPod("old", "v1", true)
	old.UID = "old"
	old.Annotations[placement.AnnotationDraining] = poolAnnotationTrue
	old.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonPlannedUpgrade
	old.Annotations[placement.AnnotationDrainID] = "attempt"
	old.Annotations[placement.AnnotationDrainAckedID] = "attempt"
	updated := surgeTestPods("new", "v2", true, 2)
	updated[0].UID, updated[1].UID = "new-0", "new-1"
	updated[1].Annotations[annotationPoolSurge] = poolAnnotationTrue
	snapshot := resourcePoolSnapshot{pool: pool, revision: "v2", pods: append([]corev1.Pod{old}, updated...),
		healthy: map[types.UID]bool{updated[0].UID: true}}
	capacity := resourcePoolCapacity{target: 2, steady: 2}
	observe := func(phase apiv1alpha2.PoolUpgradePhase) *apiv1alpha2.PoolUpgradeStatus {
		t.Helper()
		snapshot.demand.observedAt = now
		plan, err := reconciler.planResourcePoolUpgrade(snapshot, capacity)
		require.NoError(t, err)
		require.NotNil(t, plan.status)
		require.Equal(t, phase, plan.status.Phase)
		pool.Status.Upgrade = plan.status
		return plan.status
	}
	rolling := observe(apiv1alpha2.PoolUpgradePhaseRollingOut)
	require.Equal(t, int32(2), rolling.Desired)
	require.Equal(t, int32(2), rolling.Updated)
	require.Equal(t, int32(1), rolling.Ready)
	require.Equal(t, int32(1), rolling.Outdated)
	require.Equal(t, int32(1), rolling.Surge)
	require.Equal(t, now.Truncate(time.Second), rolling.StartedAt.Time)

	snapshot.pods = updated
	now = now.Add(time.Second)
	stillRolling := observe(apiv1alpha2.PoolUpgradePhaseRollingOut)
	require.Equal(t, int32(0), stillRolling.Outdated)
	require.Equal(t, rolling.LastTransitionTime, stillRolling.LastTransitionTime)

	readyStatus := updated[1].Status
	updated[1].Status = corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{
		{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable},
	}}
	observe(apiv1alpha2.PoolUpgradePhaseRollingOut)
	now = now.Add(poolUnschedulableWindow)
	blocked := observe(apiv1alpha2.PoolUpgradePhaseBlocked)
	require.Contains(t, blocked.Message, updated[1].Name)
	require.Equal(t, rolling.StartedAt, blocked.StartedAt)
	updated[1].Status = readyStatus

	snapshot.pods = append([]corev1.Pod{old}, updated...)
	snapshot.healthy[updated[1].UID] = true
	delete(updated[1].Annotations, annotationPoolSurge)
	now = now.Add(time.Second)
	draining := observe(apiv1alpha2.PoolUpgradePhaseDraining)
	require.Equal(t, rolling.StartedAt, draining.StartedAt)
	require.Equal(t, now.Truncate(time.Second), draining.LastTransitionTime.Time)

	snapshot.pods = updated
	now = now.Add(time.Second)
	completed := observe(apiv1alpha2.PoolUpgradePhaseCompleted)
	require.Equal(t, completed.Desired, completed.Ready)
	require.Empty(t, completed.Message)

	capacity.target = 3
	now = now.Add(time.Second)
	resized := observe(apiv1alpha2.PoolUpgradePhaseCompleted)
	require.Equal(t, int32(3), resized.Desired)
	require.Equal(t, int32(2), resized.Ready)
	require.Equal(t, completed.StartedAt, resized.StartedAt)
	require.Equal(t, completed.LastTransitionTime, resized.LastTransitionTime)
}

func TestResourcePoolMalformedEarlyRemovalStopsReconcile(t *testing.T) {
	h := newPlannedUpgradeHarness(t, 2, 2, false)
	h.pool.Annotations = map[string]string{placement.AnnotationPoolEarlyRemoval: " "}
	require.NoError(t, h.client.Update(t.Context(), h.pool))
	_, err := h.reconciler.Reconcile(t.Context(), poolRequest(h.pool))
	require.ErrorContains(t, err, placement.AnnotationPoolEarlyRemoval)
	require.Len(t, h.pods(t), 2)
	require.Empty(t, h.drainer.requests)
}

func TestResourcePoolConfigurableSurgeDoesNotInflateSteadyTarget(t *testing.T) {
	h := newPlannedUpgradeHarness(t, 5, 5, true)
	ctx := t.Context()
	h.pool.Spec.Capacity.PoolMin = 5
	h.pool.Spec.UpgradeStrategy = &apiv1alpha2.PoolUpgradeStrategy{MaxSurge: 3}
	require.NoError(t, h.client.Update(ctx, h.pool))
	for range 12 {
		_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
		require.NoError(t, err)
		require.Len(t, h.pods(t), 8)
		require.Len(t, newTemplatePods(h.pods(t)), 3)
		*h.now = h.now.Add(2 * time.Second)
	}
	require.Empty(t, h.drainer.requests)
}

func TestPoolBoundPendingPodRequiresDrain(t *testing.T) {
	snapshot := resourcePoolSnapshot{}
	pod := &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodPending}}
	require.True(t, snapshot.canDeleteUnbound(pod))
	pod.Spec.NodeName = "worker"
	require.False(t, snapshot.canDeleteUnbound(pod))
}

func TestResourcePoolLateAssignmentPreventsDeleteAfterEmptyACK(t *testing.T) {
	h := newPlannedUpgradeHarness(t, 2, 2, false)
	ctx := t.Context()
	pod := getFastletPod(t, h.client, "old-0")
	pod.Annotations[placement.AnnotationDraining] = poolAnnotationTrue
	pod.Annotations[placement.AnnotationDrainID] = "attempt-1"
	pod.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonScaleDown
	require.NoError(t, h.client.Update(ctx, pod))
	h.drainer.respond = func(request *fastletapi.SetDrainingRequest) *fastletapi.SetDrainingResponse {
		sandbox := assignedSandbox("late-create", pod.Name, string(pod.UID))
		sandbox.Status = apiv1alpha2.SandboxStatus{}
		require.NoError(t, assignment.SetAssignmentAnnotation(&sandbox, assignment.AssignmentEnvelope{
			Version: assignment.AssignmentEnvelopeVersion, FastletName: pod.Name, FastletPodUID: string(pod.UID),
			Attempt: 1, InstanceGeneration: 1, RouteGeneration: 1, RuntimeInstanceID: "instance-1",
			RuntimeProfileHash: "runtime", ResourceProfileHash: "resources", InfraRevision: "infra",
		}))
		require.NoError(t, h.client.Create(ctx, &sandbox))
		return resourcePoolEmptyDrainACK(request)
	}

	err := h.reconciler.advanceResourcePoolDrain(ctx, resourcePoolSnapshot{pool: h.pool}, pod, h.pool.Generation)
	require.NoError(t, err)
	unassigned, err := h.reconciler.resourcePoolPodUnassigned(ctx, h.pool, pod)
	require.NoError(t, err)
	require.False(t, unassigned, "the fresh assignment check sees intent before status projection")
	current := getFastletPod(t, h.client, pod.Name)
	require.Equal(t, "attempt-1", current.Annotations[placement.AnnotationDrainAckedID])
	require.Nil(t, current.DeletionTimestamp, "an assignment written before status projection must fence Delete")
}

func resourcePoolEmptyDrainACK(request *fastletapi.SetDrainingRequest) *fastletapi.SetDrainingResponse {
	return &fastletapi.SetDrainingResponse{
		Draining: request.Draining, DrainID: request.DrainID, FastletPodUID: request.FastletPodUID, RuntimeReady: true,
		Admission: &fastletapi.AdmissionStatus{Resources: &fastletapi.ResourceAdmissionStatus{
			Version: "v2", Epoch: "empty", Revision: 1, Committed: fastletapi.SandboxResourceVector{CPU: "0", Memory: "0"},
		}},
	}
}

func TestResourcePoolBufferBandSizesOnlyThresholdCrossings(t *testing.T) {
	pool := resourceAwareScalingPool()
	pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMax: 10, BufferMin: 2, BufferMax: 6}
	snapshot := resourcePoolSnapshot{
		pool: pool, revision: "stable", standard: placement.ResourceDemand{CPU: resource.MustParse("1"), Memory: resource.MustParse("1Gi")},
		fresh:   resourceAwareFreeBin{slots: 2, resources: placement.ResourceDemand{CPU: resource.MustParse("8"), Memory: resource.MustParse("8Gi")}},
		serving: make(map[types.UID]resourceAwareFreeBin),
	}
	reconciler := &SandboxPoolReconciler{}
	require.Equal(t, 2, snapshot.planCapacity(reconciler, nil).target, "crossing the lower threshold aims for four slots")

	add := func(name string, slots int32) {
		pod := surgeTestPod(name, snapshot.revision, true)
		pod.UID = types.UID(name)
		snapshot.pods = append(snapshot.pods, pod)
		bin := snapshot.fresh
		bin.slots = slots
		snapshot.serving[pod.UID] = bin
	}
	add("one", 1)
	add("two", 2)
	require.Equal(t, 2, snapshot.planCapacity(reconciler, nil).target, "three free slots are already within the band")

	add("three", 2)
	add("four", 2)
	add("five", 2)
	plan := snapshot.planCapacity(reconciler, nil)
	require.Equal(t, 2, plan.target, "nine free slots shrink toward the midpoint")
	require.Len(t, plan.drain, 3)
}

func TestResourcePoolBufferDoesNotReverseAnOversizedStep(t *testing.T) {
	pool := resourceAwareScalingPool()
	pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMax: 10, BufferMin: 2, BufferMax: 4}
	pod := surgeTestPod("large", "stable", true)
	pod.UID = "large"
	bin := resourceAwareFreeBin{slots: 5, resources: placement.ResourceDemand{CPU: resource.MustParse("5"), Memory: resource.MustParse("5Gi")}}
	snapshot := resourcePoolSnapshot{
		pool: pool, revision: "stable", standard: placement.ResourceDemand{CPU: resource.MustParse("1"), Memory: resource.MustParse("1Gi")},
		fresh: bin,
	}
	reconciler := &SandboxPoolReconciler{}
	require.Equal(t, 1, snapshot.planCapacity(reconciler, nil).target)
	snapshot.pods = []corev1.Pod{pod}
	snapshot.serving = map[types.UID]resourceAwareFreeBin{pod.UID: bin}
	plan := snapshot.planCapacity(reconciler, nil)
	require.Equal(t, 1, plan.target)
	require.Empty(t, plan.drain, "the only reversal would break the lower threshold")
}

func TestResourcePoolBufferWaitsForStartingFastletAfterFirstHeartbeat(t *testing.T) {
	pool := resourceAwareScalingPool()
	pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 3, BufferMin: 2, BufferMax: 2}
	now := time.Now()
	pod := surgeTestPod("starting", "stable", false)
	pod.UID = "starting"
	pod.CreationTimestamp = metav1.NewTime(now.Add(-time.Second))
	pod.Spec.NodeName = "worker"
	identity := podIdentity(&pod)
	info := placement.FastletInfo{
		LastHeartbeat: now, RuntimeReady: true, InfraReady: true,
		Admission: fastletapi.AdmissionStatus{Resources: &fastletapi.ResourceAdmissionStatus{
			Version: "v2", State: fastletapi.AdmissionStateOpen,
		}},
	}
	snapshot := resourcePoolSnapshot{
		pool: pool, revision: "stable", pods: []corev1.Pod{pod},
		standard: placement.ResourceDemand{CPU: resource.MustParse("1"), Memory: resource.MustParse("1Gi")},
		fresh: resourceAwareFreeBin{slots: 4, resources: placement.ResourceDemand{
			CPU: resource.MustParse("4"), Memory: resource.MustParse("4Gi"),
		}},
		demand: poolDemand{observedAt: now, observedFastlets: map[string]placement.FastletInfo{identity: info}},
	}
	reconciler := &SandboxPoolReconciler{}
	require.Equal(t, 1, snapshot.planCapacity(reconciler, nil).target, "a heartbeat before Kubernetes readiness still reserves its planned position")
	require.False(t, snapshot.canServeWithout(nil), "starting capacity cannot authorize a drain")

	snapshot.demand.blockedNodes = map[string]struct{}{pod.Spec.NodeName: {}}
	require.Equal(t, 2, snapshot.planCapacity(reconciler, nil).target, "node pressure removes the startup credit")
	snapshot.demand.blockedNodes = nil
	info.Admission.Resources.State = fastletapi.AdmissionStateBlocked
	snapshot.demand.observedFastlets[identity] = info
	require.Equal(t, 2, snapshot.planCapacity(reconciler, nil).target, "explicit admission blockage removes the startup credit")
}

func TestResourcePoolRetargetKeepsEarlyRemovalWhenSupersededPodLeaves(t *testing.T) {
	record := &placement.PoolEarlyRemoval{OldPodName: "old", OldPodUID: "old-uid", DrainID: "old-drain", TargetRevision: "v2"}
	pool := &apiv1alpha2.SandboxPool{Status: apiv1alpha2.SandboxPoolStatus{
		Upgrade: &apiv1alpha2.PoolUpgradeStatus{TargetRevision: "v2"},
	}}
	require.NoError(t, placement.SetPoolEarlyRemovalAnnotation(pool, record))
	obsolete := surgeTestPod("obsolete", "v2", false)
	obsolete.Status.Phase = corev1.PodPending
	snapshot := resourcePoolSnapshot{pool: pool, revision: "v3", pods: []corev1.Pod{obsolete}}
	reconciler := &SandboxPoolReconciler{}

	plan, err := reconciler.planResourcePoolUpgrade(snapshot, resourcePoolCapacity{target: 2})
	require.NoError(t, err)
	require.Equal(t, poolDeleteUnbound, plan.action.kind)
	require.Equal(t, "v3", plan.status.TargetRevision)
	require.Equal(t, record, plan.earlyRemoval)

	snapshot.pods = nil
	pool.Status.Upgrade = plan.status
	plan, err = reconciler.planResourcePoolUpgrade(snapshot, resourcePoolCapacity{target: 2})
	require.NoError(t, err)
	require.Equal(t, record, plan.earlyRemoval)
	require.Equal(t, poolHold, plan.action.kind, "cleanup alone does not release the held position")
}
