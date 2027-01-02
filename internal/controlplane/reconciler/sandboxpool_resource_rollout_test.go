package reconciler

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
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
	live, _ := useIndependentPoolSandboxReader(h)
	live.failAt, live.listErr = 1, errors.New("Sandbox LIST unavailable before reserving early removal")
	_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.ErrorIs(t, err, live.listErr)
	require.Equal(t, 1, live.lists)
	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	require.Empty(t, h.pool.Annotations[placement.AnnotationPoolEarlyRemoval])
	require.Empty(t, h.drainer.requests)
	require.Len(t, h.pods(t), 3)
	require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, old.Name)))
	h.reconciler.DurableReader = nil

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
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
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

func TestResourcePoolReportsAndRecoversInvalidEarlyRemoval(t *testing.T) {
	for name, raw := range map[string]string{"malformed": " ", "missing drain ID": `{"oldPodUID":"old-uid-0"}`} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			h := newPlannedUpgradeHarness(t, 2, 2, false)
			h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 2, PoolMax: 2}
			h.pool.Annotations = map[string]string{placement.AnnotationPoolEarlyRemoval: raw}
			require.NoError(t, h.client.Update(ctx, h.pool))
			old := getFastletPod(t, h.client, "old-0")
			observeRolloutFastlet(t, h, old, 0)
			h.drainer.respond = resourcePoolEmptyDrainACK

			_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
			require.NoError(t, err)
			require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
			require.Equal(t, raw, h.pool.Annotations[placement.AnnotationPoolEarlyRemoval])
			require.Equal(t, apiv1alpha2.PoolUpgradePhaseBlocked, h.pool.Status.Upgrade.Phase)
			require.Contains(t, h.pool.Status.Upgrade.Message, placement.AnnotationPoolEarlyRemoval)
			require.True(t, apiMeta.IsStatusConditionPresentAndEqual(h.pool.Status.Conditions, apiv1alpha2.PoolConditionScaleDownCandidate, metav1.ConditionUnknown))
			require.EqualValues(t, 2, h.pool.Status.CurrentPods)
			require.Len(t, h.pods(t), 2)
			require.Empty(t, h.drainer.requests)

			record := &placement.PoolEarlyRemoval{
				OldPodName: old.Name, OldPodUID: string(old.UID), DrainID: "recovered",
				TargetRevision: h.pool.Status.Upgrade.TargetRevision,
			}
			require.NoError(t, placement.SetPoolEarlyRemovalAnnotation(h.pool, record))
			require.NoError(t, h.client.Update(ctx, h.pool))
			_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
			require.NoError(t, err)
			require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
			require.Equal(t, apiv1alpha2.PoolUpgradePhaseRollingOut, h.pool.Status.Upgrade.Phase)
			require.Equal(t, record.DrainID, getFastletPod(t, h.client, old.Name).Annotations[placement.AnnotationDrainAckedID])
		})
	}
}

func observeRolloutFastlet(t *testing.T, h *plannedUpgradeHarness, pod *corev1.Pod, used int) {
	t.Helper()
	h.registry.RemoveIfPodUID(placement.NewFastletID(pod.Namespace, pod.Name), string(pod.UID))
	seedControllerRegistry(t, h.registry, resourceAwareControllerFastlet(pod.Name, string(pod.UID), used, fastletapi.AdmissionStateOpen, *h.now))
}

func TestResourcePoolReservationAllowsOtherCompletedDrains(t *testing.T) {
	for _, test := range []struct {
		name, reason string
		oldPresent   bool
	}{
		{"covered upgrade", placement.DrainReasonPlannedUpgrade, false},
		{"covered upgrade while reserved drain advances", placement.DrainReasonPlannedUpgrade, true},
		{"ordinary scale-down", placement.DrainReasonScaleDown, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := t.Context()
			h := newPlannedUpgradeHarness(t, 3, 3, false)
			h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 3, PoolMax: 3}
			if test.reason == placement.DrainReasonPlannedUpgrade {
				h.pool.Spec.UpgradeStrategy = &apiv1alpha2.PoolUpgradeStrategy{MaxSurge: 3}
			}
			require.NoError(t, h.client.Update(ctx, h.pool))
			h.drainer.respond = resourcePoolEmptyDrainACK
			_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
			require.NoError(t, err)

			drained := getFastletPod(t, h.client, "old-0")
			require.NoError(t, h.reconciler.startResourcePoolDrain(ctx, resourcePoolAction{pod: drained, reason: test.reason, drainID: "finished"}))
			observeRolloutFastlet(t, h, drained, 0)
			reserved := getFastletPod(t, h.client, "old-2")
			newPods := newTemplatePods(h.pods(t))
			targetRevision := newPods[0].Annotations[placement.AnnotationPodTemplateHash]
			require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
			record := &placement.PoolEarlyRemoval{OldPodName: reserved.Name, OldPodUID: string(reserved.UID), DrainID: "reserved", TargetRevision: targetRevision}
			if test.reason == placement.DrainReasonPlannedUpgrade {
				replacement := &newPods[0]
				delete(replacement.Annotations, annotationPoolSurge)
				replacement.Annotations[placement.AnnotationSurgeAdmission] = placement.SurgeAdmissionOpen
				replacement.Annotations[annotationPoolAdoption] = poolAdoptionKey(drained.UID, "finished")
				require.NoError(t, h.client.Update(ctx, replacement))
				replacement.Status.Phase = corev1.PodRunning
				replacement.Status.PodIP = "10.0.2.1"
				replacement.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
				require.NoError(t, h.client.Status().Update(ctx, replacement))
				observeRolloutFastlet(t, h, replacement, 0)
				record.ReadyTargetPodsBefore = 1
			} else {
				h.pool.Spec.Capacity.PoolMin = 2
				h.pool.Spec.Capacity.PoolMax = 2
			}
			if test.oldPresent {
				observeRolloutFastlet(t, h, reserved, 0)
				require.NoError(t, h.reconciler.startResourcePoolDrain(ctx, resourcePoolAction{
					pod: reserved, reason: placement.DrainReasonPlannedUpgrade, drainID: record.DrainID,
				}))
			} else {
				require.NoError(t, h.client.Delete(ctx, reserved))
			}
			require.NoError(t, placement.SetPoolEarlyRemovalAnnotation(h.pool, record))
			require.NoError(t, h.client.Update(ctx, h.pool))

			_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
			require.NoError(t, err)
			require.True(t, apierrors.IsNotFound(h.client.Get(ctx, client.ObjectKeyFromObject(drained), &corev1.Pod{})))
			require.True(t, apierrors.IsNotFound(h.client.Get(ctx, client.ObjectKeyFromObject(reserved), &corev1.Pod{})))
			require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
			persisted, held, err := placement.PoolEarlyRemovalFromAnnotation(h.pool)
			require.NoError(t, err)
			require.True(t, held)
			require.Equal(t, *record, persisted)
		})
	}
}

func TestResourcePoolSwitchesDrainAfterRecoveredHeartbeat(t *testing.T) {
	ctx := t.Context()
	h := newPlannedUpgradeHarness(t, 3, 3, true)
	h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 2, PoolMax: 3}
	require.NoError(t, h.client.Update(ctx, h.pool))
	h.drainer.respond = resourcePoolEmptyDrainACK
	occupied := getFastletPod(t, h.client, "old-0")
	empty := getFastletPod(t, h.client, "old-1")
	observeRolloutFastlet(t, h, occupied, 1)
	observeRolloutFastlet(t, h, empty, 0)
	var sandbox apiv1alpha2.Sandbox
	require.NoError(t, h.client.Get(ctx, client.ObjectKey{Namespace: h.pool.Namespace, Name: "sandbox-1"}, &sandbox))
	sandbox.Status.Runtime.State = apiv1alpha2.RuntimeStopped
	sandbox.Status.Placement = apiv1alpha2.PlacementStatus{}
	require.NoError(t, h.client.Status().Update(ctx, &sandbox))
	require.NoError(t, h.reconciler.startResourcePoolDrain(ctx, resourcePoolAction{
		pod: occupied, reason: placement.DrainReasonScaleDown, drainID: "ordinary",
	}))

	nextPlan := func() (resourcePoolSnapshot, resourcePoolCapacity, resourcePoolPlan) {
		t.Helper()
		pods := h.pods(t)
		demand, err := h.reconciler.observePoolDemand(ctx, h.pool, pods)
		require.NoError(t, err)
		snapshot := makeResourcePoolSnapshot(h.pool, pods, occupied, resourceAwareCommitmentCapacity(h.pool), demand)
		capacity := snapshot.planCapacity(h.reconciler, nil)
		var plan resourcePoolPlan
		snapshot.planResourcePoolScaling(capacity, capacity.steady, &plan)
		return snapshot, capacity, plan
	}

	snapshot, capacity, plan := nextPlan()
	require.Equal(t, poolCancelDrain, plan.action.kind)
	require.Equal(t, occupied.UID, plan.action.pod.UID)
	require.True(t, plan.action.switchDrain)
	*h.now = h.now.Add(time.Second)
	require.NoError(t, h.reconciler.applyResourcePoolPlan(ctx, snapshot, occupied, capacity, plan, h.pool.Generation))
	require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, empty.Name)))

	_, _, waiting := nextPlan()
	require.Equal(t, poolHold, waiting.action.kind, "wait for a heartbeat after canceling the occupied drain")
	require.Empty(t, waiting.advance)
	*h.now = h.now.Add(time.Second)
	observeRolloutFastlet(t, h, occupied, 1)
	_, _, switched := nextPlan()
	require.Equal(t, poolStartDrain, switched.action.kind)
	require.Equal(t, empty.UID, switched.action.pod.UID)
	require.Equal(t, placement.DrainReasonScaleDown, switched.action.reason)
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

func TestResourcePoolObsoletePendingCleanup(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*resourcePoolSnapshot, *corev1.Pod)
		want  bool
	}{
		{name: "bound surge fails its first image pull", want: true},
		{name: "unbound Pending", want: true, setup: func(_ *resourcePoolSnapshot, pod *corev1.Pod) {
			pod.Spec.NodeName = ""
			pod.Status = corev1.PodStatus{Phase: corev1.PodPending}
		}},
		{name: "current template", setup: func(s *resourcePoolSnapshot, pod *corev1.Pod) {
			pod.Annotations[placement.AnnotationPodTemplateHash] = s.revision
		}},
		{name: "bound steady Pod", setup: func(_ *resourcePoolSnapshot, pod *corev1.Pod) {
			delete(pod.Annotations, annotationPoolSurge)
		}},
		{name: "bound Pod has no runtime container status", setup: func(_ *resourcePoolSnapshot, pod *corev1.Pod) {
			pod.Status.ContainerStatuses = pod.Status.ContainerStatuses[1:]
		}},
		{name: "runtime container is starting", setup: func(_ *resourcePoolSnapshot, pod *corev1.Pod) {
			pod.Status.ContainerStatuses[0].State.Waiting.Reason = "ContainerCreating"
		}},
		{name: "runtime container previously ran", setup: func(_ *resourcePoolSnapshot, pod *corev1.Pod) {
			pod.Status.ContainerStatuses[0].LastTerminationState.Terminated = &corev1.ContainerStateTerminated{}
		}},
		{name: "runtime heartbeat observed", setup: func(s *resourcePoolSnapshot, pod *corev1.Pod) {
			s.demand.observedFastlets = map[string]placement.FastletInfo{podIdentity(pod): {LastHeartbeat: time.Now()}}
		}},
		{name: "durable assignment", setup: func(s *resourcePoolSnapshot, pod *corev1.Pod) {
			s.work = map[string][]*apiv1alpha2.Sandbox{podIdentity(pod): {{}}}
		}},
		{name: "ambiguous assignment", setup: func(s *resourcePoolSnapshot, _ *corev1.Pod) {
			s.unknownAssignments = true
		}},
		{name: "active replacement", setup: func(s *resourcePoolSnapshot, pod *corev1.Pod) {
			pod.Annotations[annotationPoolAdoption] = "old/attempt"
			s.plannedUpgradeDrainIDs = map[types.UID]string{"old": "attempt"}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := resourcePoolSnapshot{revision: "v3"}
			pod := surgeTestPod("obsolete", "v2", false)
			pod.Annotations[annotationPoolSurge] = poolAnnotationTrue
			pod.Spec.NodeName = "worker"
			pod.Spec.Containers = []corev1.Container{{Name: "runtime-owner"}, {Name: "proxy"}}
			pod.Status = corev1.PodStatus{Phase: corev1.PodPending, PodIP: "10.0.0.1", ContainerStatuses: []corev1.ContainerStatus{
				{Name: "runtime-owner", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}},
				{Name: "proxy", Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
			}}
			if tc.setup != nil {
				tc.setup(&snapshot, &pod)
			}
			require.Equal(t, tc.want, snapshot.canDeleteObsoleteFastlet(&pod))
		})
	}
}

func TestResourcePoolObsoleteCrashLoopingSurgeCleanup(t *testing.T) {
	pod := surgeTestPod("obsolete", "v2", true)
	pod.Annotations[annotationPoolSurge] = poolAnnotationTrue
	pod.Annotations[placement.AnnotationSurgeAdmission] = placement.SurgeAdmissionPending
	pod.Spec.NodeName = "worker"
	pod.Spec.Containers = []corev1.Container{{Name: "fastlet"}}
	pod.Status.Conditions = nil
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "fastlet", RestartCount: 2, State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
	}}
	identity := podIdentity(&pod)
	s := resourcePoolSnapshot{revision: "v3", demand: poolDemand{observedFastlets: map[string]placement.FastletInfo{
		identity: {LastHeartbeat: time.Now()},
	}}}
	require.True(t, s.canDeleteObsoleteFastlet(&pod), "a heartbeat alone does not open a fenced surge")
	s.work = map[string][]*apiv1alpha2.Sandbox{identity: {{}}}
	require.False(t, s.canDeleteObsoleteFastlet(&pod), "retain a Pod with a durable assignment")
	s.work = nil
	s.demand.observedFastlets[identity] = placement.FastletInfo{InFlightSlots: 1}
	require.False(t, s.canDeleteObsoleteFastlet(&pod), "retain a Pod with an in-flight request")
	delete(s.demand.observedFastlets, identity)
	pod.Annotations[placement.AnnotationSurgeAdmission] = placement.SurgeAdmissionOpen
	require.False(t, s.canDeleteObsoleteFastlet(&pod), "opening survives later crashes and lost observations")
	delete(pod.Annotations, placement.AnnotationSurgeAdmission)
	require.False(t, s.canDeleteObsoleteFastlet(&pod), "an older surge has unknown admission history")
	pod.Annotations[placement.AnnotationSurgeAdmission] = placement.SurgeAdmissionOpen
	pod.Status.Phase = corev1.PodPending
	pod.Status.ContainerStatuses[0] = corev1.ContainerStatus{Name: "fastlet", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ErrImagePull"}}}
	require.False(t, s.canDeleteObsoleteFastlet(&pod), "an open surge also stays protected if kubelet loses the prior container state")
}

func TestResourcePoolObsoletePendingCleanupRechecksBeforeDelete(t *testing.T) {
	h := newPlannedUpgradeHarness(t, 0, 1, false)
	ctx := t.Context()
	pod := surgeTestPod("obsolete", "v2", false)
	pod.Namespace, pod.UID = h.pool.Namespace, "obsolete-uid"
	pod.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(h.pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))}
	pod.Annotations[annotationPoolSurge] = poolAnnotationTrue
	pod.Spec.NodeName = "worker"
	pod.Spec.Containers = []corev1.Container{{Name: "runtime-owner"}}
	pod.Status = corev1.PodStatus{Phase: corev1.PodPending, ContainerStatuses: []corev1.ContainerStatus{{
		Name: "runtime-owner", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ErrImagePull"}},
	}}}
	require.NoError(t, h.client.Create(ctx, &pod))
	s := resourcePoolSnapshot{pool: h.pool, revision: "v3", pods: []corev1.Pod{pod}}
	plan, err := h.reconciler.planResourcePoolUpgrade(s, resourcePoolCapacity{target: 1})
	require.NoError(t, err)
	require.Equal(t, poolDeleteObsoleteFastlet, plan.action.kind)

	current := pod.DeepCopy()
	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(&pod), current))
	current.Status.ContainerStatuses[0].State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
	require.NoError(t, h.client.Status().Update(ctx, current))
	require.ErrorIs(t, h.reconciler.applyResourcePoolPlan(ctx, s, nil, resourcePoolCapacity{}, plan, h.pool.Generation), errStalePoolPlan)
	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(&pod), current))
	require.NotNil(t, current.Status.ContainerStatuses[0].State.Running)
}

func newResourcePoolScaleDownHarness(t *testing.T) (*plannedUpgradeHarness, *corev1.Pod) {
	t.Helper()
	h := newPlannedUpgradeHarness(t, 0, 1, false)
	ctx := t.Context()
	h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 1}
	require.NoError(t, h.client.Update(ctx, h.pool))
	_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	pods := h.pods(t)
	require.Len(t, pods, 1)
	pod := &pods[0]
	pod.Status.Phase = corev1.PodRunning
	pod.Status.PodIP = "10.0.2.1"
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	require.NoError(t, h.client.Status().Update(ctx, pod))
	observeRolloutFastlet(t, h, pod, 0)
	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	h.pool.Status.FastletRevision = pod.Annotations[placement.AnnotationPodTemplateHash]
	require.NoError(t, h.client.Status().Update(ctx, h.pool))
	h.pool.Spec.Capacity.PoolMin = 0
	require.NoError(t, h.client.Update(ctx, h.pool))
	h.drainer.respond = resourcePoolEmptyDrainACK
	return h, pod
}

func useIndependentPoolSandboxReader(h *plannedUpgradeHarness) (*poolSandboxReader, client.Client) {
	sandboxes := fake.NewClientBuilder().WithScheme(h.reconciler.Scheme).WithStatusSubresource(&apiv1alpha2.Sandbox{}).Build()
	live := &poolSandboxReader{Reader: h.client, sandboxes: sandboxes}
	h.reconciler.DurableReader = live
	return live, sandboxes
}

func createResumingPoolSandbox(t *testing.T, c client.Client, pool *apiv1alpha2.SandboxPool) {
	t.Helper()
	sandbox := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Namespace: pool.Namespace, Name: "late-resume"},
		Spec:       apiv1alpha2.SandboxSpec{PoolRef: pool.Name},
	}
	require.NoError(t, c.Create(t.Context(), sandbox))
	sandbox.Status.Runtime.State = apiv1alpha2.RuntimeResuming
	require.NoError(t, c.Status().Update(t.Context(), sandbox))
}

func TestResourcePoolRechecksDemandBeforeScaleUp(t *testing.T) {
	for _, name := range []string{"stale cached resume", "live LIST fails"} {
		t.Run(name, func(t *testing.T) {
			h := newPlannedUpgradeHarness(t, 0, 1, false)
			ctx := t.Context()
			h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMax: 1}
			require.NoError(t, h.client.Update(ctx, h.pool))
			live, _ := useIndependentPoolSandboxReader(h)
			createResumingPoolSandbox(t, h.client, h.pool)
			var listErr error
			if name == "live LIST fails" {
				listErr = errors.New("Sandbox LIST unavailable before expanding the Pool")
				live.failAt, live.listErr = 1, listErr
			}

			_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
			require.ErrorIs(t, err, listErr)
			require.Empty(t, h.pods(t))
			require.Equal(t, 1, live.lists)
		})
	}
}

func TestResourcePoolRechecksDemandBeforeScaleDown(t *testing.T) {
	for _, tc := range []struct {
		name          string
		stabilizing   bool
		cacheHasWork  bool
		liveHasWork   bool
		wantDrain     bool
		wantCandidate bool
	}{
		{name: "empty pool starts stabilization", wantCandidate: true},
		{name: "unseen resume prevents stabilization", liveHasWork: true},
		{name: "unseen resume resets an elapsed window", stabilizing: true, liveHasWork: true},
		{name: "elapsed window ignores a stale cached resume", stabilizing: true, cacheHasWork: true, wantDrain: true, wantCandidate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, pod := newResourcePoolScaleDownHarness(t)
			ctx := t.Context()
			live, sandboxes := useIndependentPoolSandboxReader(h)
			if tc.stabilizing {
				apiMeta.SetStatusCondition(&h.pool.Status.Conditions, metav1.Condition{
					Type: apiv1alpha2.PoolConditionScaleDownCandidate, Status: metav1.ConditionTrue,
					Reason: apiv1alpha2.ReasonExcessCapacity, LastTransitionTime: metav1.NewTime(h.now.Add(-2 * time.Minute)),
				})
				require.NoError(t, h.client.Status().Update(ctx, h.pool))
			}
			if tc.cacheHasWork {
				createResumingPoolSandbox(t, h.client, h.pool)
			}
			if tc.liveHasWork {
				createResumingPoolSandbox(t, sandboxes, h.pool)
			}

			_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
			require.NoError(t, err)
			require.Equal(t, 1, live.lists)
			require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
			require.Equal(t, tc.wantCandidate, apiMeta.IsStatusConditionTrue(h.pool.Status.Conditions, apiv1alpha2.PoolConditionScaleDownCandidate))
			require.Empty(t, h.pool.Annotations[placement.AnnotationPoolEarlyRemoval])
			require.Equal(t, tc.wantDrain, placement.PodDrainRequested(getFastletPod(t, h.client, pod.Name)))
			if tc.wantDrain {
				require.Len(t, h.drainer.requests, 1)
			} else {
				require.Empty(t, h.drainer.requests)
				require.EqualValues(t, 1, h.pool.Status.Fastlets.Desired)
			}
		})
	}
}

func TestResourcePoolLateAssignmentPreventsDeleteAfterEmptyACK(t *testing.T) {
	for _, tc := range []struct {
		name      string
		lateWork  string
		failAt    int
		wantLists int
	}{
		{name: "annotation only assignment", lateWork: "assignment", wantLists: 2},
		{name: "publishing checkpoint", lateWork: "publishing", wantLists: 2},
		{name: "unassigned resume", lateWork: "resume", wantLists: 3},
		{name: "assignment LIST fails", failAt: 2, wantLists: 2},
		{name: "capacity LIST fails", failAt: 3, wantLists: 3},
		{name: "empty Fastlet can be removed", wantLists: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testResourcePoolAdvanceDrain(t, tc.lateWork, tc.failAt, tc.wantLists)
		})
	}
}

func testResourcePoolAdvanceDrain(t *testing.T, lateWork string, failAt, wantLists int) {
	t.Helper()
	h, pod := newResourcePoolScaleDownHarness(t)
	ctx := t.Context()
	live, sandboxes := useIndependentPoolSandboxReader(h)
	live.failAt, live.listErr = failAt, errors.New("Sandbox LIST unavailable after ACK")
	pod.Annotations[placement.AnnotationDraining] = poolAnnotationTrue
	pod.Annotations[placement.AnnotationDrainID] = "attempt-1"
	pod.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonScaleDown
	require.NoError(t, h.client.Update(ctx, pod))
	h.drainer.respond = func(request *fastletapi.SetDrainingRequest) *fastletapi.SetDrainingResponse {
		require.Equal(t, 1, live.lists, "planning checks live demand before requesting an ACK")
		switch lateWork {
		case "assignment":
			sandbox := assignedSandbox("late-create", pod.Name, string(pod.UID))
			sandbox.Status = apiv1alpha2.SandboxStatus{}
			require.NoError(t, assignment.SetAssignmentAnnotation(&sandbox, assignment.AssignmentEnvelope{
				Version: assignment.AssignmentEnvelopeVersion, FastletName: pod.Name, FastletPodUID: string(pod.UID),
				Attempt: 1, InstanceGeneration: 1, RouteGeneration: 1, RuntimeInstanceID: "instance-1",
				RuntimeProfileHash: "runtime", ResourceProfileHash: "resources", InfraRevision: "infra",
			}))
			require.NoError(t, sandboxes.Create(ctx, &sandbox))
		case "publishing":
			createPublishingCheckpointSandbox(t, sandboxes, h.pool, "late-publishing", pod)
		case "resume":
			createResumingPoolSandbox(t, sandboxes, h.pool)
		}
		return resourcePoolEmptyDrainACK(request)
	}

	_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	if failAt != 0 {
		require.ErrorIs(t, err, live.listErr)
	} else {
		require.NoError(t, err)
	}
	require.Len(t, h.drainer.requests, 1)
	require.Equal(t, wantLists, live.lists)
	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	require.Empty(t, h.pool.Annotations[placement.AnnotationPoolEarlyRemoval])
	var current corev1.Pod
	err = h.client.Get(ctx, client.ObjectKeyFromObject(pod), &current)
	if lateWork == "" && failAt == 0 {
		require.True(t, apierrors.IsNotFound(err))
	} else {
		require.NoError(t, err)
		require.Equal(t, "attempt-1", current.Annotations[placement.AnnotationDrainAckedID])
		require.Nil(t, current.DeletionTimestamp)
	}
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
	require.Equal(t, poolDeleteObsoleteFastlet, plan.action.kind)
	require.Equal(t, "v3", plan.status.TargetRevision)
	require.Equal(t, record, plan.earlyRemoval)

	snapshot.pods = nil
	pool.Status.Upgrade = plan.status
	plan, err = reconciler.planResourcePoolUpgrade(snapshot, resourcePoolCapacity{target: 2})
	require.NoError(t, err)
	require.Equal(t, record, plan.earlyRemoval)
	require.Equal(t, poolHold, plan.action.kind, "cleanup alone does not release the held position")
}

func markSurgeUnschedulable(t *testing.T, c client.Client, pod *corev1.Pod) {
	t.Helper()
	pod.Status.Phase = corev1.PodPending
	pod.Status.PodIP = ""
	pod.Status.Conditions = []corev1.PodCondition{{
		Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
	}}
	require.NoError(t, c.Status().Update(t.Context(), pod))
}

func stopPoolSandbox(t *testing.T, c client.Client, namespace, name string) {
	t.Helper()
	var sandbox apiv1alpha2.Sandbox
	require.NoError(t, c.Get(t.Context(), client.ObjectKey{Namespace: namespace, Name: name}, &sandbox))
	sandbox.Status.Runtime.State = apiv1alpha2.RuntimeStopped
	sandbox.Status.Placement = apiv1alpha2.PlacementStatus{}
	require.NoError(t, c.Status().Update(t.Context(), &sandbox))
}

func TestResourcePoolBlockedRolloutDrainsLeastLoadedAndCompletes(t *testing.T) {
	ctx := t.Context()
	h := newPlannedUpgradeHarness(t, 2, 2, true)
	h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 2, PoolMax: 2, BufferMin: 1, BufferMax: 4}
	h.pool.Spec.FastletTemplate.Spec.Affinity = &corev1.Affinity{
		PodAntiAffinity: &corev1.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"fast-sandbox.io/pool": h.pool.Name}},
				TopologyKey:   "kubernetes.io/hostname",
			}},
		},
	}
	require.NoError(t, h.client.Update(ctx, h.pool))

	old0 := getFastletPod(t, h.client, "old-0")
	old1 := getFastletPod(t, h.client, "old-1")
	for _, pod := range []*corev1.Pod{old0, old1} {
		pod.Spec.Affinity = h.pool.Spec.FastletTemplate.Spec.Affinity.DeepCopy()
		require.NoError(t, h.client.Update(ctx, pod))
	}
	// Give old-0 two sandboxes and old-1 one sandbox so old-1 is least-loaded.
	extra := assignedSandbox("sandbox-0-extra", old0.Name, string(old0.UID))
	extra.Status.Runtime.State = apiv1alpha2.RuntimeReady
	require.NoError(t, h.client.Create(ctx, &extra))
	observeRolloutFastlet(t, h, old0, 2)
	observeRolloutFastlet(t, h, old1, 1)

	emptyPods := map[string]bool{}
	h.drainer.respond = func(request *fastletapi.SetDrainingRequest) *fastletapi.SetDrainingResponse {
		if emptyPods[request.FastletPodUID] {
			return resourcePoolEmptyDrainACK(request)
		}
		return &fastletapi.SetDrainingResponse{
			Draining: request.Draining, DrainID: request.DrainID, FastletPodUID: request.FastletPodUID, RuntimeReady: true,
			Admission: &fastletapi.AdmissionStatus{Used: 1, Running: 1, Resources: &fastletapi.ResourceAdmissionStatus{
				Version: "v2", Epoch: "busy", Revision: 1, Committed: fastletapi.SandboxResourceVector{CPU: "1", Memory: "2Gi"},
			}},
		}
	}

	reconcile := func() {
		t.Helper()
		_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
		require.NoError(t, err)
		require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	}

	// Step 1: Create surge S1 and observe it unschedulable for 30s.
	reconcile()
	surges := newTemplatePods(h.pods(t))
	require.Len(t, surges, 1)
	s1 := surges[0]
	markSurgeUnschedulable(t, h.client, &s1)

	reconcile()
	require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, old0.Name)))
	require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, old1.Name)))

	// Step 2: After 30s, least-loaded old-1 starts draining without claiming earlyRemoval yet.
	*h.now = h.now.Add(poolUnschedulableWindow + time.Second)
	observeRolloutFastlet(t, h, old0, 2)
	observeRolloutFastlet(t, h, old1, 1)
	reconcile()

	old1Current := getFastletPod(t, h.client, old1.Name)
	require.True(t, placement.PodDrainRequested(old1Current))
	require.Equal(t, placement.DrainReasonPlannedUpgrade, old1Current.Annotations[placement.AnnotationDrainReason])
	drainID1 := old1Current.Annotations[placement.AnnotationDrainID]
	require.NotEmpty(t, drainID1)
	require.Equal(t, drainID1, old1Current.Annotations[placement.AnnotationDrainAckedID])
	require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, old0.Name)))
	require.Empty(t, h.pool.Annotations[placement.AnnotationPoolEarlyRemoval])
	require.Equal(t, apiv1alpha2.PoolUpgradePhaseRollingOut, h.pool.Status.Upgrade.Phase)

	// Step 3: While old-1 is still occupied, stay RollingOut without draining old-0 or spamming RPCs.
	requestsBefore := len(h.drainer.requests)
	*h.now = h.now.Add(2 * time.Second)
	observeRolloutFastlet(t, h, old0, 2)
	observeRolloutFastlet(t, h, old1, 1)
	reconcile()
	require.Equal(t, apiv1alpha2.PoolUpgradePhaseRollingOut, h.pool.Status.Upgrade.Phase)
	require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, old0.Name)))
	require.Empty(t, h.pool.Annotations[placement.AnnotationPoolEarlyRemoval])
	require.Len(t, h.drainer.requests, requestsBefore)

	// Step 4: Once old-1 drains to empty, earlyRemoval reuses its DrainID and deletes old-1.
	stopPoolSandbox(t, h.client, h.pool.Namespace, "sandbox-1")
	emptyPods[string(old1.UID)] = true
	*h.now = h.now.Add(2 * time.Second)
	observeRolloutFastlet(t, h, old0, 2)
	observeRolloutFastlet(t, h, old1, 0)
	reconcile()

	early1, held, err := placement.PoolEarlyRemovalFromAnnotation(h.pool)
	require.NoError(t, err)
	require.True(t, held)
	require.Equal(t, string(old1.UID), early1.OldPodUID)
	require.Equal(t, drainID1, early1.DrainID)

	reconcile()
	require.True(t, apierrors.IsNotFound(h.client.Get(ctx, client.ObjectKeyFromObject(old1), &corev1.Pod{})))

	// Step 5: S1 binds to freed node, opens admission, adopts old-1, and releases earlyRemoval.
	s1Current := getFastletPod(t, h.client, s1.Name)
	s1Current.Spec.NodeName = "node-1"
	require.NoError(t, h.client.Update(ctx, s1Current))
	s1Current.Status.Phase = corev1.PodRunning
	s1Current.Status.PodIP = "10.0.2.1"
	s1Current.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	require.NoError(t, h.client.Status().Update(ctx, s1Current))
	observeRolloutFastlet(t, h, s1Current, 0)
	for range 3 {
		reconcile()
	}
	require.Empty(t, h.pool.Annotations[placement.AnnotationPoolEarlyRemoval])
	require.Equal(t, poolAdoptionKey(old1.UID, drainID1), getFastletPod(t, h.client, s1.Name).Annotations[annotationPoolAdoption])

	// Step 6: old-0 starts draining, S2 is created unschedulable, old-0 empties -> deleted -> S2 Ready -> Completed.
	reconcile()
	require.True(t, placement.PodDrainRequested(getFastletPod(t, h.client, old0.Name)))
	reconcile()
	var s2 *corev1.Pod
	for i := range h.pods(t) {
		p := h.pods(t)[i]
		if p.UID != old0.UID && p.UID != s1.UID {
			s2 = &p
			break
		}
	}
	require.NotNil(t, s2)
	markSurgeUnschedulable(t, h.client, s2)
	reconcile()
	*h.now = h.now.Add(poolUnschedulableWindow + time.Second)
	stopPoolSandbox(t, h.client, h.pool.Namespace, "sandbox-0")
	stopPoolSandbox(t, h.client, h.pool.Namespace, "sandbox-0-extra")
	emptyPods[string(old0.UID)] = true
	observeRolloutFastlet(t, h, old0, 0)
	observeRolloutFastlet(t, h, s1Current, 0)
	reconcile()
	reconcile()
	require.True(t, apierrors.IsNotFound(h.client.Get(ctx, client.ObjectKeyFromObject(old0), &corev1.Pod{})))

	s2Current := getFastletPod(t, h.client, s2.Name)
	s2Current.Spec.NodeName = "node-0"
	require.NoError(t, h.client.Update(ctx, s2Current))
	s2Current.Status.Phase = corev1.PodRunning
	s2Current.Status.PodIP = "10.0.2.2"
	s2Current.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	require.NoError(t, h.client.Status().Update(ctx, s2Current))
	observeRolloutFastlet(t, h, s2Current, 0)
	for range 4 {
		reconcile()
	}
	require.Empty(t, h.pool.Annotations[placement.AnnotationPoolEarlyRemoval])
	require.Equal(t, apiv1alpha2.PoolUpgradePhaseCompleted, h.pool.Status.Upgrade.Phase)
	require.EqualValues(t, 0, h.pool.Status.Upgrade.Outdated)
	require.EqualValues(t, 2, h.pool.Status.Upgrade.Ready)
}

func TestResourcePoolBlockedPreDrainPrefersEarliestExpiryAndSkipsStaleFastlet(t *testing.T) {
	ctx := t.Context()
	h := newPlannedUpgradeHarness(t, 3, 3, true)
	h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 3, PoolMax: 3, BufferMin: 1, BufferMax: 4}
	require.NoError(t, h.client.Update(ctx, h.pool))

	old0 := getFastletPod(t, h.client, "old-0")
	old1 := getFastletPod(t, h.client, "old-1")
	old2 := getFastletPod(t, h.client, "old-2")
	// old-0 has 0 CR sandboxes but a stale heartbeat (unreachable) -> must be skipped.
	stopPoolSandbox(t, h.client, h.pool.Namespace, "sandbox-0")
	staleTime := h.now.Add(-placement.DefaultObservationStaleAfter - time.Minute)
	staleInfo := resourceAwareControllerFastlet(old0.Name, string(old0.UID), 1, fastletapi.AdmissionStateOpen, staleTime)
	staleInfo.ResourceReceivedAt = staleTime
	h.registry.RemoveIfPodUID(placement.NewFastletID(old0.Namespace, old0.Name), string(old0.UID))
	seedControllerRegistry(t, h.registry, staleInfo)

	// old-1 has 1 sandbox expiring in 30m; old-2 has 2 sandboxes both expiring in 5m -> old-2 empties sooner.
	setExpiry := func(name string, d time.Duration) {
		var sb apiv1alpha2.Sandbox
		require.NoError(t, h.client.Get(ctx, client.ObjectKey{Namespace: h.pool.Namespace, Name: name}, &sb))
		exp := metav1.NewTime(h.now.Add(d))
		sb.Spec.ExpireTime = &exp
		require.NoError(t, h.client.Update(ctx, &sb))
	}
	setExpiry("sandbox-1", 30*time.Minute)
	setExpiry("sandbox-2", 5*time.Minute)
	extra2 := assignedSandbox("sandbox-2-extra", old2.Name, string(old2.UID))
	exp2 := metav1.NewTime(h.now.Add(4 * time.Minute))
	extra2.Spec.ExpireTime = &exp2
	extra2.Status.Runtime.State = apiv1alpha2.RuntimeReady
	require.NoError(t, h.client.Create(ctx, &extra2))

	observeRolloutFastlet(t, h, old1, 1)
	observeRolloutFastlet(t, h, old2, 2)

	_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	surge := newTemplatePods(h.pods(t))[0]
	markSurgeUnschedulable(t, h.client, &surge)
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)

	*h.now = h.now.Add(poolUnschedulableWindow + time.Second)
	observeRolloutFastlet(t, h, old1, 1)
	observeRolloutFastlet(t, h, old2, 2)
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)

	require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, old0.Name)), "must skip stale/unreachable Fastlet")
	require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, old1.Name)))
	require.True(t, placement.PodDrainRequested(getFastletPod(t, h.client, old2.Name)), "must pick earliest-expiry candidate")
	require.Equal(t, placement.DrainReasonPlannedUpgrade, getFastletPod(t, h.client, old2.Name).Annotations[placement.AnnotationDrainReason])
}

func TestResourcePoolBlockedPreDrainGuardsSingleReplicaAndChangedConstraints(t *testing.T) {
	for _, tc := range []struct {
		name               string
		replicas           int
		bufferMin          int32
		mutateNodeSelector bool
	}{
		{name: "single replica 1/1 pool stays Blocked", replicas: 1, bufferMin: 0},
		{name: "changed scheduling constraints stay Blocked", replicas: 2, bufferMin: 1, mutateNodeSelector: true},
		{name: "insufficient remaining buffer stays Blocked", replicas: 2, bufferMin: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			h := newPlannedUpgradeHarness(t, tc.replicas, int32(tc.replicas), true)
			h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{
				PoolMin: int32(tc.replicas), PoolMax: int32(tc.replicas), BufferMin: tc.bufferMin, BufferMax: max(tc.bufferMin, 4),
			}
			if tc.mutateNodeSelector {
				h.pool.Spec.FastletTemplate.Spec.NodeSelector = map[string]string{"zone": "green"}
			}
			require.NoError(t, h.client.Update(ctx, h.pool))
			for i := range tc.replicas {
				pod := getFastletPod(t, h.client, fmt.Sprintf("old-%d", i))
				observeRolloutFastlet(t, h, pod, 1)
			}

			_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
			require.NoError(t, err)
			surge := newTemplatePods(h.pods(t))[0]
			markSurgeUnschedulable(t, h.client, &surge)
			_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
			require.NoError(t, err)

			*h.now = h.now.Add(poolUnschedulableWindow + time.Second)
			for i := range tc.replicas {
				pod := getFastletPod(t, h.client, fmt.Sprintf("old-%d", i))
				observeRolloutFastlet(t, h, pod, 1)
			}
			_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
			require.NoError(t, err)
			require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
			require.Equal(t, apiv1alpha2.PoolUpgradePhaseBlocked, h.pool.Status.Upgrade.Phase)
			require.Empty(t, h.drainer.requests)
			for i := range tc.replicas {
				require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, fmt.Sprintf("old-%d", i))))
			}
		})
	}
}

func TestResourcePoolBlockedPreDrainCancelsOnCapacityDropAndAllowsExpansion(t *testing.T) {
	ctx := t.Context()
	h := newPlannedUpgradeHarness(t, 2, 3, true)
	h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 2, PoolMax: 3, BufferMin: 1, BufferMax: 4}
	require.NoError(t, h.client.Update(ctx, h.pool))
	old0 := getFastletPod(t, h.client, "old-0")
	old1 := getFastletPod(t, h.client, "old-1")
	observeRolloutFastlet(t, h, old0, 2)
	observeRolloutFastlet(t, h, old1, 1)

	_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	surge := newTemplatePods(h.pods(t))[0]
	markSurgeUnschedulable(t, h.client, &surge)
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)

	*h.now = h.now.Add(poolUnschedulableWindow + time.Second)
	observeRolloutFastlet(t, h, old0, 2)
	observeRolloutFastlet(t, h, old1, 1)
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.True(t, placement.PodDrainRequested(getFastletPod(t, h.client, old0.Name)))
	drainingName := old0.Name
	servingName := old1.Name

	// Fill serving Pod to capacity (0 free < BufferMin=1), while recovering draining Pod (3 free) already covers BufferMin.
	// Canceling must NOT create a spurious extra steady Pod even if the cancel RPC fails once.
	*h.now = h.now.Add(2 * time.Second)
	servingPod := getFastletPod(t, h.client, servingName)
	drainingPod := getFastletPod(t, h.client, drainingName)
	observeRolloutFastlet(t, h, servingPod, 4)
	observeRolloutFastlet(t, h, drainingPod, 1)
	h.drainer.respond = func(*fastletapi.SetDrainingRequest) *fastletapi.SetDrainingResponse {
		return &fastletapi.SetDrainingResponse{Draining: true}
	}
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.ErrorContains(t, err, "inconsistent drain state")
	require.True(t, placement.PodDrainRequested(getFastletPod(t, h.client, drainingName)))
	require.Len(t, h.pods(t), 3, "recovering old-0 covers BufferMin; must not spawn a spurious steady Pod")

	// When demand genuinely exceeds capacity even WITH old-0 recovered (BufferMin=2, old-0 has 1 free, old-1 has 0 free),
	// a failed cancel RPC still performs independent steady expansion.
	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	h.pool.Spec.Capacity.BufferMin = 2
	require.NoError(t, h.client.Update(ctx, h.pool))
	observeRolloutFastlet(t, h, drainingPod, 3)
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.ErrorContains(t, err, "inconsistent drain state")
	require.True(t, placement.PodDrainRequested(getFastletPod(t, h.client, drainingName)))
	require.Len(t, h.pods(t), 4, "genuine deficit beyond recovering Pod must still expand independently")

	// Restore BufferMin=1 and let cancel RPC succeed: draining Pod recovers and is not re-drained before fresh heartbeat.
	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	h.pool.Spec.Capacity.BufferMin = 1
	require.NoError(t, h.client.Update(ctx, h.pool))
	*h.now = h.now.Add(time.Second)
	h.drainer.respond = nil
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	recovered := getFastletPod(t, h.client, drainingName)
	require.False(t, placement.PodDrainRequested(recovered))
	require.NotEmpty(t, recovered.Annotations[annotationPoolRecovery])

	// Even if serving Pod frees capacity immediately, recovered Pod must not be re-drained before a post-cancel heartbeat.
	observeRolloutFastlet(t, h, servingPod, 1)
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, drainingName)))

	// An unhealthy/stale draining Pod must not trigger a futile cancel RPC even when capacity drops.
	stalePod := getFastletPod(t, h.client, drainingName)
	stalePod.Annotations[placement.AnnotationDraining] = poolAnnotationTrue
	stalePod.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonPlannedUpgrade
	stalePod.Annotations[placement.AnnotationDrainID] = "stale-drain"
	require.NoError(t, h.client.Update(ctx, stalePod))
	staleAt := h.now.Add(-placement.DefaultObservationStaleAfter - time.Minute)
	staleInfo := resourceAwareControllerFastlet(stalePod.Name, string(stalePod.UID), 1, fastletapi.AdmissionStateOpen, staleAt)
	staleInfo.ResourceReceivedAt = staleAt
	h.registry.RemoveIfPodUID(placement.NewFastletID(stalePod.Namespace, stalePod.Name), string(stalePod.UID))
	seedControllerRegistry(t, h.registry, staleInfo)
	observeRolloutFastlet(t, h, servingPod, 4)
	reqsBefore := len(h.drainer.requests)
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.Len(t, h.drainer.requests, reqsBefore, "stale draining Pod must not be canceled")
	require.True(t, placement.PodDrainRequested(getFastletPod(t, h.client, drainingName)))

	// When the last serving Pod loses health (0 healthy Pods remain), even a full healthy draining Pod recovers.
	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	h.pool.Spec.Capacity.BufferMin = 0
	require.NoError(t, h.client.Update(ctx, h.pool))
	observeRolloutFastlet(t, h, stalePod, 4)
	blockedServing := resourceAwareControllerFastlet(servingPod.Name, string(servingPod.UID), 1, fastletapi.AdmissionStateBlocked, *h.now)
	h.registry.RemoveIfPodUID(placement.NewFastletID(servingPod.Namespace, servingPod.Name), string(servingPod.UID))
	seedControllerRegistry(t, h.registry, blockedServing)
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, drainingName)), "must cancel drain when zero healthy Pods remain")
}

func TestResourcePoolBlockedPreDrainAdoptedByReadySurgeAndRetriesUnackedRPC(t *testing.T) {
	ctx := t.Context()
	h := newPlannedUpgradeHarness(t, 3, 3, true)
	h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 3, PoolMax: 3, BufferMin: 1, BufferMax: 4}
	require.NoError(t, h.client.Update(ctx, h.pool))
	old0 := getFastletPod(t, h.client, "old-0")
	old1 := getFastletPod(t, h.client, "old-1")
	old2 := getFastletPod(t, h.client, "old-2")
	for _, pod := range []*corev1.Pod{old0, old1, old2} {
		observeRolloutFastlet(t, h, pod, 1)
	}

	_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	surge := newTemplatePods(h.pods(t))[0]
	markSurgeUnschedulable(t, h.client, &surge)
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)

	// Simulate persisted drain intent whose initial SetDraining RPC failed (DrainAckedID empty).
	old0 = getFastletPod(t, h.client, old0.Name)
	old0.Annotations[placement.AnnotationDraining] = poolAnnotationTrue
	old0.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonPlannedUpgrade
	old0.Annotations[placement.AnnotationDrainID] = "unacked-drain"
	require.NoError(t, h.client.Update(ctx, old0))

	*h.now = h.now.Add(poolUnschedulableWindow + time.Second)
	for _, pod := range []*corev1.Pod{old0, old1, old2} {
		observeRolloutFastlet(t, h, pod, 1)
	}
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	require.Equal(t, apiv1alpha2.PoolUpgradePhaseRollingOut, h.pool.Status.Upgrade.Phase)
	require.Equal(t, "unacked-drain", getFastletPod(t, h.client, old0.Name).Annotations[placement.AnnotationDrainAckedID])
	require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, old1.Name)))
	require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, old2.Name)))

	// If the surge Pod becomes Ready before old-0 empties, it opens admission and adopts old-0 directly.
	surgeCurrent := getFastletPod(t, h.client, surge.Name)
	surgeCurrent.Spec.NodeName = "node-new"
	require.NoError(t, h.client.Update(ctx, surgeCurrent))
	surgeCurrent.Status.Phase = corev1.PodRunning
	surgeCurrent.Status.PodIP = "10.0.2.9"
	surgeCurrent.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	require.NoError(t, h.client.Status().Update(ctx, surgeCurrent))
	observeRolloutFastlet(t, h, surgeCurrent, 0)

	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.Equal(t, placement.SurgeAdmissionOpen, getFastletPod(t, h.client, surge.Name).Annotations[placement.AnnotationSurgeAdmission])

	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	adopted := getFastletPod(t, h.client, surge.Name)
	require.Equal(t, poolAdoptionKey(old0.UID, "unacked-drain"), adopted.Annotations[annotationPoolAdoption])
	require.False(t, poolIsSurge(adopted))
	require.Empty(t, h.pool.Annotations[placement.AnnotationPoolEarlyRemoval])

	// Once old-0 empties and leaves, readyTargets() == 1 with 2 remaining outdated Pods (old-1 draining, old-2 open).
	// A blocked second surge must stay RollingOut (not falsely report Blocked while old-1 drains).
	stopPoolSandbox(t, h.client, h.pool.Namespace, "sandbox-0")
	observeRolloutFastlet(t, h, old0, 0)
	h.drainer.respond = resourcePoolEmptyDrainACK
	// Tick 1 starts draining old-1 (targetReady == true); tick 2 advances and deletes empty old-0.
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.True(t, placement.PodDrainRequested(getFastletPod(t, h.client, old1.Name)))
	require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, old2.Name)))
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.True(t, apierrors.IsNotFound(h.client.Get(ctx, client.ObjectKeyFromObject(old0), &corev1.Pod{})))

	h.drainer.respond = nil
	// Tick 3 creates S2 now that old-0 released its creation slot.
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	var s2 *corev1.Pod
	for i := range h.pods(t) {
		p := h.pods(t)[i]
		if p.Annotations[placement.AnnotationPodTemplateHash] != "old-template" && p.UID != surge.UID {
			s2 = &p
			break
		}
	}
	require.NotNil(t, s2)
	markSurgeUnschedulable(t, h.client, s2)
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	*h.now = h.now.Add(poolUnschedulableWindow + time.Second)
	for _, pod := range []*corev1.Pod{old1, old2, adopted} {
		observeRolloutFastlet(t, h, pod, 1)
	}
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	require.Equal(t, apiv1alpha2.PoolUpgradePhaseRollingOut, h.pool.Status.Upgrade.Phase)
	require.True(t, placement.PodDrainRequested(getFastletPod(t, h.client, old1.Name)))
	require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, old2.Name)))
}

func TestResourcePoolBlockedPreDrainCancelsOnRetargetSchedulingMismatch(t *testing.T) {
	ctx := t.Context()
	h := newPlannedUpgradeHarness(t, 2, 2, true)
	h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 2, PoolMax: 2, BufferMin: 1, BufferMax: 4}
	require.NoError(t, h.client.Update(ctx, h.pool))
	old0 := getFastletPod(t, h.client, "old-0")
	old1 := getFastletPod(t, h.client, "old-1")
	observeRolloutFastlet(t, h, old0, 1)
	observeRolloutFastlet(t, h, old1, 1)

	_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	s1 := newTemplatePods(h.pods(t))[0]
	markSurgeUnschedulable(t, h.client, &s1)
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)

	*h.now = h.now.Add(poolUnschedulableWindow + time.Second)
	observeRolloutFastlet(t, h, old0, 1)
	observeRolloutFastlet(t, h, old1, 1)
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.True(t, placement.PodDrainRequested(getFastletPod(t, h.client, old0.Name)))

	// Retarget to a new template requiring green nodes (scheduling constraint mismatch).
	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	h.pool.Spec.FastletTemplate.Spec.NodeSelector = map[string]string{"zone": "green"}
	require.NoError(t, h.client.Update(ctx, h.pool))

	// First cleans up obsolete unbound S1, then creates S2.
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.True(t, apierrors.IsNotFound(h.client.Get(ctx, client.ObjectKeyFromObject(&s1), &corev1.Pod{})))
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	s2 := newTemplatePods(h.pods(t))[0]
	markSurgeUnschedulable(t, h.client, &s2)

	// Before S2 hits the 30s unschedulable window, old-0 keeps draining.
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.True(t, placement.PodDrainRequested(getFastletPod(t, h.client, old0.Name)))

	// Once S2 is unschedulable for 30s with mismatched constraints, old-0's drain is canceled.
	*h.now = h.now.Add(poolUnschedulableWindow + time.Second)
	observeRolloutFastlet(t, h, old0, 1)
	observeRolloutFastlet(t, h, old1, 1)
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, old0.Name)))

	// After old-0 recovers, rollout reports Blocked (cannot free a green node from blue Pods).
	*h.now = h.now.Add(time.Second)
	observeRolloutFastlet(t, h, old0, 1)
	observeRolloutFastlet(t, h, old1, 1)
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	require.Equal(t, apiv1alpha2.PoolUpgradePhaseBlocked, h.pool.Status.Upgrade.Phase)
}

func TestResourcePoolBlockedPreDrainElasticCancelAndNonSurgeEarlyRemoval(t *testing.T) {
	t.Run("elastic pool cancel does not spawn steady pod and completes rollout", func(t *testing.T) {
		ctx := t.Context()
		h := newPlannedUpgradeHarness(t, 2, 3, true)
		h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 2, PoolMax: 3, BufferMin: 1, BufferMax: 4}
		require.NoError(t, h.client.Update(ctx, h.pool))
		old0 := getFastletPod(t, h.client, "old-0")
		old1 := getFastletPod(t, h.client, "old-1")
		observeRolloutFastlet(t, h, old0, 1)
		observeRolloutFastlet(t, h, old1, 1)

		emptyPods := map[string]bool{}
		h.drainer.respond = func(request *fastletapi.SetDrainingRequest) *fastletapi.SetDrainingResponse {
			if !request.Draining || emptyPods[request.FastletPodUID] {
				return resourcePoolEmptyDrainACK(request)
			}
			return &fastletapi.SetDrainingResponse{
				Draining: request.Draining, DrainID: request.DrainID, FastletPodUID: request.FastletPodUID, RuntimeReady: true,
				Admission: &fastletapi.AdmissionStatus{Used: 1, Running: 1, Resources: &fastletapi.ResourceAdmissionStatus{
					Version: "v2", Epoch: "busy", Revision: 1, Committed: fastletapi.SandboxResourceVector{CPU: "1", Memory: "2Gi"},
				}},
			}
		}

		reconcile := func() {
			t.Helper()
			_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
			require.NoError(t, err)
			require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
		}

		reconcile()
		s1 := newTemplatePods(h.pods(t))[0]
		markSurgeUnschedulable(t, h.client, &s1)
		reconcile()

		*h.now = h.now.Add(poolUnschedulableWindow + time.Second)
		observeRolloutFastlet(t, h, old0, 1)
		observeRolloutFastlet(t, h, old1, 1)
		reconcile()
		require.True(t, placement.PodDrainRequested(getFastletPod(t, h.client, old0.Name)))

		// old-1 fills up -> old-0 cancels cleanly without creating a 4th non-surge steady Pod.
		*h.now = h.now.Add(2 * time.Second)
		observeRolloutFastlet(t, h, old0, 1)
		observeRolloutFastlet(t, h, old1, 4)
		reconcile()
		require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, old0.Name)))
		require.Len(t, h.pods(t), 3, "no spurious steady Pod on healthy pre-drain cancel")

		// After old-0's post-cancel heartbeat, old-1 drains (old-0 has 3 free >= BufferMin=1), empties, and rollout completes.
		*h.now = h.now.Add(time.Second)
		observeRolloutFastlet(t, h, old0, 1)
		observeRolloutFastlet(t, h, old1, 4)
		reconcile()
		require.True(t, placement.PodDrainRequested(getFastletPod(t, h.client, old1.Name)))

		stopPoolSandbox(t, h.client, h.pool.Namespace, "sandbox-1")
		emptyPods[string(old1.UID)] = true
		*h.now = h.now.Add(2 * time.Second)
		observeRolloutFastlet(t, h, old0, 1)
		observeRolloutFastlet(t, h, old1, 0)
		reconcile()
		reconcile()
		require.True(t, apierrors.IsNotFound(h.client.Get(ctx, client.ObjectKeyFromObject(old1), &corev1.Pod{})))

		s1Current := getFastletPod(t, h.client, s1.Name)
		s1Current.Spec.NodeName = "node-1"
		require.NoError(t, h.client.Update(ctx, s1Current))
		s1Current.Status.Phase = corev1.PodRunning
		s1Current.Status.PodIP = "10.0.2.1"
		s1Current.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		require.NoError(t, h.client.Status().Update(ctx, s1Current))
		observeRolloutFastlet(t, h, s1Current, 0)
		for range 4 {
			reconcile()
		}
		require.Empty(t, h.pool.Annotations[placement.AnnotationPoolEarlyRemoval])
		require.True(t, placement.PodDrainRequested(getFastletPod(t, h.client, old0.Name)))

		reconcile()
		var s2 *corev1.Pod
		for i := range h.pods(t) {
			p := h.pods(t)[i]
			if p.UID != old0.UID && p.UID != s1.UID {
				s2 = &p
				break
			}
		}
		require.NotNil(t, s2)
		markSurgeUnschedulable(t, h.client, s2)
		reconcile()
		*h.now = h.now.Add(poolUnschedulableWindow + time.Second)
		stopPoolSandbox(t, h.client, h.pool.Namespace, "sandbox-0")
		emptyPods[string(old0.UID)] = true
		observeRolloutFastlet(t, h, old0, 0)
		observeRolloutFastlet(t, h, s1Current, 0)
		reconcile()
		reconcile()
		require.True(t, apierrors.IsNotFound(h.client.Get(ctx, client.ObjectKeyFromObject(old0), &corev1.Pod{})))

		s2Current := getFastletPod(t, h.client, s2.Name)
		s2Current.Spec.NodeName = "node-0"
		require.NoError(t, h.client.Update(ctx, s2Current))
		s2Current.Status.Phase = corev1.PodRunning
		s2Current.Status.PodIP = "10.0.2.2"
		s2Current.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		require.NoError(t, h.client.Status().Update(ctx, s2Current))
		observeRolloutFastlet(t, h, s2Current, 0)
		for range 4 {
			reconcile()
		}
		require.Equal(t, apiv1alpha2.PoolUpgradePhaseCompleted, h.pool.Status.Upgrade.Phase)
	})

	t.Run("non-surge steady pod taking freed node releases earlyRemoval without deadlock", func(t *testing.T) {
		ctx := t.Context()
		h := newPlannedUpgradeHarness(t, 2, 3, true)
		h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 2, PoolMax: 3, BufferMin: 1, BufferMax: 4}
		require.NoError(t, h.client.Update(ctx, h.pool))
		old0 := getFastletPod(t, h.client, "old-0")
		old1 := getFastletPod(t, h.client, "old-1")
		observeRolloutFastlet(t, h, old0, 1)
		observeRolloutFastlet(t, h, old1, 1)
		h.drainer.respond = resourcePoolEmptyDrainACK

		reconcile := func() {
			t.Helper()
			_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
			require.NoError(t, err)
			require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
		}

		// Create surge S1 and also a non-surge current-revision steady Pod (simulating genuine elastic expansion).
		reconcile()
		s1 := newTemplatePods(h.pods(t))[0]
		markSurgeUnschedulable(t, h.client, &s1)

		steady := s1.DeepCopy()
		steady.Name = "pool-a-fastlet-steady"
		steady.UID = "steady-uid-1"
		steady.ResourceVersion = ""
		delete(steady.Annotations, annotationPoolSurge)
		delete(steady.Annotations, placement.AnnotationSurgeAdmission)
		require.NoError(t, h.client.Create(ctx, steady))
		markSurgeUnschedulable(t, h.client, steady)

		// Delete old-0 via earlyRemoval while both S1 (surge) and steady (non-surge) are Pending.
		reconcile()
		*h.now = h.now.Add(poolUnschedulableWindow + time.Second)
		stopPoolSandbox(t, h.client, h.pool.Namespace, "sandbox-0")
		observeRolloutFastlet(t, h, old0, 0)
		observeRolloutFastlet(t, h, old1, 1)
		reconcile()
		early, held, err := placement.PoolEarlyRemovalFromAnnotation(h.pool)
		require.NoError(t, err)
		require.True(t, held)
		require.EqualValues(t, 0, early.ReadyTargetPodsBefore)
		reconcile()
		require.True(t, apierrors.IsNotFound(h.client.Get(ctx, client.ObjectKeyFromObject(old0), &corev1.Pod{})))

		// Scheduler binds non-surge steady Pod onto the freed node while surge S1 stays Pending Unschedulable.
		steadyCurrent := getFastletPod(t, h.client, steady.Name)
		steadyCurrent.Spec.NodeName = "node-0"
		require.NoError(t, h.client.Update(ctx, steadyCurrent))
		steadyCurrent.Status.Phase = corev1.PodRunning
		steadyCurrent.Status.PodIP = "10.0.2.5"
		steadyCurrent.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		require.NoError(t, h.client.Status().Update(ctx, steadyCurrent))
		observeRolloutFastlet(t, h, steadyCurrent, 0)
		observeRolloutFastlet(t, h, old1, 1)

		// steady adopts earlyRemoval and releases the reservation instead of deadlocking in Blocked.
		reconcile()
		require.Equal(t, poolAdoptionKey(old0.UID, early.DrainID), getFastletPod(t, h.client, steady.Name).Annotations[annotationPoolAdoption])
		reconcile()
		require.Empty(t, h.pool.Annotations[placement.AnnotationPoolEarlyRemoval])
		require.Equal(t, apiv1alpha2.PoolUpgradePhaseRollingOut, h.pool.Status.Upgrade.Phase)

		// Remaining old-1 drains and exits; S1 takes node-1 and rollout reaches Completed.
		reconcile()
		require.True(t, placement.PodDrainRequested(getFastletPod(t, h.client, old1.Name)))
		*h.now = h.now.Add(poolUnschedulableWindow + time.Second)
		stopPoolSandbox(t, h.client, h.pool.Namespace, "sandbox-1")
		observeRolloutFastlet(t, h, old1, 0)
		observeRolloutFastlet(t, h, steadyCurrent, 0)
		reconcile()
		reconcile()
		require.True(t, apierrors.IsNotFound(h.client.Get(ctx, client.ObjectKeyFromObject(old1), &corev1.Pod{})))

		s1Current := getFastletPod(t, h.client, s1.Name)
		s1Current.Spec.NodeName = "node-1"
		require.NoError(t, h.client.Update(ctx, s1Current))
		s1Current.Status.Phase = corev1.PodRunning
		s1Current.Status.PodIP = "10.0.2.6"
		s1Current.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		require.NoError(t, h.client.Status().Update(ctx, s1Current))
		observeRolloutFastlet(t, h, s1Current, 0)
		for range 4 {
			reconcile()
		}
		require.Empty(t, h.pool.Annotations[placement.AnnotationPoolEarlyRemoval])
		require.Equal(t, apiv1alpha2.PoolUpgradePhaseCompleted, h.pool.Status.Upgrade.Phase)
	})
}

func TestResourcePoolBlockedPreDrainRecoveryEdgeCases(t *testing.T) {
	now := time.Date(2026, 11, 27, 0, 0, 0, 0, time.UTC)
	pool := resourceAwareScalingPool()
	pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 2, PoolMax: 2, BufferMin: 1, BufferMax: 4}
	req, _ := pool.Spec.SandboxResources.RequestResources()
	standard := placement.ResourceDemand{CPU: req.CPU, Memory: req.Memory}

	old0 := surgeTestPod("old-0", "v1", true)
	old0.UID = "old-0"
	old0.Status.PodIP = "10.0.1.1"
	old1 := surgeTestPod("old-1", "v1", true)
	old1.UID = "old-1"
	old1.Status.PodIP = "10.0.1.2"
	blocked := surgeTestPod("surge-0", "v2", false)
	blocked.UID = "surge-0"

	// 1. earlyDrainCandidate returns nil when assignments are unknown.
	unknownSnap := resourcePoolSnapshot{
		pool: pool, revision: "v2", standard: standard, unknownAssignments: true,
		pods: []corev1.Pod{old0, old1, blocked},
	}
	require.Nil(t, unknownSnap.earlyDrainCandidate([]*corev1.Pod{&blocked}))

	// 2. Full healthy draining Pod with another healthy Pod still serving does NOT trigger a futile cancel.
	old0.Annotations[placement.AnnotationDraining] = poolAnnotationTrue
	old0.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonPlannedUpgrade
	old0.Annotations[placement.AnnotationDrainID] = "d0"
	fullInfo0 := resourceAwareControllerFastlet(old0.Name, string(old0.UID), 4, fastletapi.AdmissionStateOpen, now)
	fullInfo0.ResourceReceivedAt = now
	fullInfo0.ResourceCommitted = placement.ResourceDemand{CPU: resource.MustParse("4"), Memory: resource.MustParse("8Gi")}
	fullInfo1 := resourceAwareControllerFastlet(old1.Name, string(old1.UID), 4, fastletapi.AdmissionStateOpen, now)
	fullInfo1.ResourceReceivedAt = now
	fullInfo1.ResourceCommitted = placement.ResourceDemand{CPU: resource.MustParse("4"), Memory: resource.MustParse("8Gi")}
	snap := resourcePoolSnapshot{
		pool: pool, revision: "v2", standard: standard,
		fresh:   resourceAwareFreeBin{slots: 4, resources: placement.ResourceDemand{CPU: resource.MustParse("4"), Memory: resource.MustParse("8Gi")}},
		pods:    []corev1.Pod{old0, old1},
		healthy: map[types.UID]bool{old1.UID: true},
		serving: map[types.UID]resourceAwareFreeBin{old1.UID: {}},
		demand: poolDemand{
			observedAt: now,
			observedFastlets: map[string]placement.FastletInfo{
				podIdentity(&old0): fullInfo0,
				podIdentity(&old1): fullInfo1,
			},
		},
	}
	require.Equal(t, poolHold, snap.planUnadoptedUpgradeDrainRecovery(nil, nil).kind, "full draining Pod cannot restore capacity while another Pod is healthy")

	// 3. Draining Pod with sub-standard free capacity still recovers when it fits a smaller pending demand.
	partialInfo0 := resourceAwareControllerFastlet(old0.Name, string(old0.UID), 3, fastletapi.AdmissionStateOpen, now)
	partialInfo0.ResourceReceivedAt = now
	partialInfo0.Admission.Resources.Committed = fastletapi.SandboxResourceVector{CPU: "3500m", Memory: "7Gi"}
	partialInfo0.ResourceCommitted = placement.ResourceDemand{CPU: resource.MustParse("3500m"), Memory: resource.MustParse("7Gi")}
	snap.demand.observedFastlets[podIdentity(&old0)] = partialInfo0
	require.Equal(t, poolHold, snap.planUnadoptedUpgradeDrainRecovery(nil, nil).kind, "sub-standard headroom without matching pending demand does not cancel")

	snap.demand.pendingDemands = []placement.ResourceDemand{{CPU: resource.MustParse("500m"), Memory: resource.MustParse("1Gi")}}
	action := snap.planUnadoptedUpgradeDrainRecovery(nil, nil)
	require.Equal(t, poolCancelDrain, action.kind)
	require.Equal(t, old0.UID, action.pod.UID)
}

func TestResourcePoolBlockedPreDrainDoesNotStarveReadySurgeAdmission(t *testing.T) {
	ctx := t.Context()
	h := newPlannedUpgradeHarness(t, 3, 3, true)
	h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 3, PoolMax: 3, BufferMin: 1, BufferMax: 4}
	h.pool.Spec.UpgradeStrategy = &apiv1alpha2.PoolUpgradeStrategy{MaxSurge: 2}
	require.NoError(t, h.client.Update(ctx, h.pool))
	old0 := getFastletPod(t, h.client, "old-0")
	old1 := getFastletPod(t, h.client, "old-1")
	old2 := getFastletPod(t, h.client, "old-2")
	for _, pod := range []*corev1.Pod{old0, old1, old2} {
		observeRolloutFastlet(t, h, pod, 1)
	}

	_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	surges := newTemplatePods(h.pods(t))
	require.Len(t, surges, 2)
	s1, s2 := surges[0], surges[1]
	markSurgeUnschedulable(t, h.client, &s1)
	markSurgeUnschedulable(t, h.client, &s2)
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)

	// Persist an unacked planned-upgrade drain on old-0 whose SetDraining RPC keeps failing.
	old0 = getFastletPod(t, h.client, old0.Name)
	old0.Annotations[placement.AnnotationDraining] = poolAnnotationTrue
	old0.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonPlannedUpgrade
	old0.Annotations[placement.AnnotationDrainID] = "unacked-drain"
	require.NoError(t, h.client.Update(ctx, old0))
	h.drainer.respond = func(*fastletapi.SetDrainingRequest) *fastletapi.SetDrainingResponse {
		return &fastletapi.SetDrainingResponse{Draining: false}
	}

	// s1 becomes Ready (still fenced at surge-admission: pending) while s2 stays Unschedulable past 30s.
	s1Current := getFastletPod(t, h.client, s1.Name)
	s1Current.Spec.NodeName = "node-new"
	require.NoError(t, h.client.Update(ctx, s1Current))
	s1Current.Status.Phase = corev1.PodRunning
	s1Current.Status.PodIP = "10.0.2.10"
	s1Current.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	require.NoError(t, h.client.Status().Update(ctx, s1Current))

	*h.now = h.now.Add(poolUnschedulableWindow + time.Second)
	for _, pod := range []*corev1.Pod{old0, old1, old2} {
		observeRolloutFastlet(t, h, pod, 1)
	}
	observeRolloutFastlet(t, h, s1Current, 0)

	// Opening s1's surge admission must take priority over retrying old-0's unacked drain.
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.Empty(t, h.drainer.requests, "must open ready surge admission before retrying unacked pre-drain")
	require.Equal(t, placement.SurgeAdmissionOpen, getFastletPod(t, h.client, s1.Name).Annotations[placement.AnnotationSurgeAdmission])

	// Next reconcile adopts s1 for old-0's drain.
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	adopted := getFastletPod(t, h.client, s1.Name)
	require.Equal(t, poolAdoptionKey(old0.UID, "unacked-drain"), adopted.Annotations[annotationPoolAdoption])
	require.False(t, poolIsSurge(adopted))
}

func TestResourcePoolEarlyRemovalCancelScaleDownDoesNotDoubleCreditSlot(t *testing.T) {
	ctx := t.Context()
	h := newPlannedUpgradeHarness(t, 2, 3, false)
	h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 2, PoolMax: 3, BufferMin: 1, BufferMax: 4}
	require.NoError(t, h.client.Update(ctx, h.pool))
	old0 := getFastletPod(t, h.client, "old-0")
	old1 := getFastletPod(t, h.client, "old-1")
	observeRolloutFastlet(t, h, old0, 0)
	observeRolloutFastlet(t, h, old1, 1)

	// Create the Pending surge Pod first.
	_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	surges := newTemplatePods(h.pods(t))
	require.Len(t, surges, 1)
	s1 := surges[0]
	markSurgeUnschedulable(t, h.client, &s1)

	// Simulate interruption after persisting earlyRemoval for an ordinary scale-down drain
	// before its drain reason was patched to planned-upgrade.
	old0 = getFastletPod(t, h.client, old0.Name)
	old0.Annotations[placement.AnnotationDraining] = poolAnnotationTrue
	old0.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonScaleDown
	old0.Annotations[placement.AnnotationDrainID] = "ordinary-early"
	require.NoError(t, h.client.Update(ctx, old0))

	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	require.NoError(t, placement.SetPoolEarlyRemovalAnnotation(h.pool, &placement.PoolEarlyRemoval{
		OldPodName: old0.Name, OldPodUID: string(old0.UID), DrainID: "ordinary-early", TargetRevision: "superseded-rev",
	}))
	h.pool.Spec.Capacity.PoolMin = 3
	require.NoError(t, h.client.Update(ctx, h.pool))

	// Fail cancellation so recoverEarlyRemoval keeps retrying; independentCreate must still create the 3rd steady Pod.
	h.drainer.respond = func(*fastletapi.SetDrainingRequest) *fastletapi.SetDrainingResponse {
		return &fastletapi.SetDrainingResponse{Draining: true}
	}
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.ErrorContains(t, err, "inconsistent drain state")
	require.Len(t, h.pods(t), 4, "must not double-credit earlyRemoval's scale-down slot and suppress steady expansion")
	nonSurgeCurrent := 0
	for _, pod := range h.pods(t) {
		if pod.Annotations[placement.AnnotationPodTemplateHash] != "old-template" && !poolIsSurge(&pod) {
			nonSurgeCurrent++
		}
	}
	require.Equal(t, 1, nonSurgeCurrent, "expected 1 newly created non-surge steady Pod for PoolMin=3")
}

func createPublishingCheckpointSandbox(t *testing.T, c client.Client, pool *apiv1alpha2.SandboxPool, name string, pod *corev1.Pod) {
	t.Helper()
	sandbox := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Namespace: pool.Namespace, Name: name},
		Spec:       apiv1alpha2.SandboxSpec{PoolRef: pool.Name, State: apiv1alpha2.SandboxStatePaused},
	}
	require.NoError(t, c.Create(t.Context(), sandbox))
	sandbox.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State: apiv1alpha2.RuntimePublishing,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:  "ckpt-" + name,
			FastletName:   pod.Name,
			FastletPodUID: pod.UID,
			PublishState:  apiv1alpha2.CheckpointPublishStatePublishing,
		},
	}
	require.NoError(t, c.Status().Update(t.Context(), sandbox))
}

func TestResourcePoolBlockedRolloutSkipsPublishingPodForEarlyRemoval(t *testing.T) {
	ctx := t.Context()
	h := newPlannedUpgradeHarness(t, 2, 2, false)
	h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 2, PoolMax: 2, BufferMin: 1, BufferMax: 4}
	h.pool.Spec.FastletTemplate.Spec.Affinity = &corev1.Affinity{
		PodAntiAffinity: &corev1.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"fast-sandbox.io/pool": h.pool.Name}},
				TopologyKey:   "kubernetes.io/hostname",
			}},
		},
	}
	require.NoError(t, h.client.Update(ctx, h.pool))

	old0 := getFastletPod(t, h.client, "old-0")
	old1 := getFastletPod(t, h.client, "old-1")
	for _, pod := range []*corev1.Pod{old0, old1} {
		pod.Spec.Affinity = h.pool.Spec.FastletTemplate.Spec.Affinity.DeepCopy()
		require.NoError(t, h.client.Update(ctx, pod))
		observeRolloutFastlet(t, h, pod, 0)
	}
	// old-0 sorts before old-1 alphabetically and has 0 running sandboxes, but holds an active Publishing checkpoint.
	createPublishingCheckpointSandbox(t, h.client, h.pool, "sandbox-publishing", old0)
	h.drainer.respond = resourcePoolEmptyDrainACK

	_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	surges := newTemplatePods(h.pods(t))
	require.Len(t, surges, 1)
	markSurgeUnschedulable(t, h.client, &surges[0])

	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)

	*h.now = h.now.Add(poolUnschedulableWindow + time.Second)
	observeRolloutFastlet(t, h, old0, 0)
	observeRolloutFastlet(t, h, old1, 0)
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)

	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	early, held, err := placement.PoolEarlyRemovalFromAnnotation(h.pool)
	require.NoError(t, err)
	require.True(t, held)
	require.Equal(t, old1.Name, early.OldPodName, "must skip old-0 with Publishing checkpoint and retire truly empty old-1")
	require.Equal(t, string(old1.UID), early.OldPodUID)
	require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, old0.Name)))
}

func TestResourcePoolBlockedPreDrainWaitsForPublishingCheckpointBeforeEarlyRemoval(t *testing.T) {
	ctx := t.Context()
	h := newPlannedUpgradeHarness(t, 2, 2, true)
	h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 2, PoolMax: 2, BufferMin: 1, BufferMax: 4}
	h.pool.Spec.FastletTemplate.Spec.Affinity = &corev1.Affinity{
		PodAntiAffinity: &corev1.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"fast-sandbox.io/pool": h.pool.Name}},
				TopologyKey:   "kubernetes.io/hostname",
			}},
		},
	}
	require.NoError(t, h.client.Update(ctx, h.pool))

	old0 := getFastletPod(t, h.client, "old-0")
	old1 := getFastletPod(t, h.client, "old-1")
	for _, pod := range []*corev1.Pod{old0, old1} {
		pod.Spec.Affinity = h.pool.Spec.FastletTemplate.Spec.Affinity.DeepCopy()
		require.NoError(t, h.client.Update(ctx, pod))
	}
	extra := assignedSandbox("sandbox-0-extra", old0.Name, string(old0.UID))
	extra.Status.Runtime.State = apiv1alpha2.RuntimeReady
	require.NoError(t, h.client.Create(ctx, &extra))
	observeRolloutFastlet(t, h, old0, 2)
	observeRolloutFastlet(t, h, old1, 1)

	h.drainer.respond = resourcePoolEmptyDrainACK

	reconcile := func() {
		t.Helper()
		_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
		require.NoError(t, err)
		require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	}

	// Create surge and keep it unschedulable past poolUnschedulableWindow so old-1 starts pre-draining.
	reconcile()
	surges := newTemplatePods(h.pods(t))
	require.Len(t, surges, 1)
	markSurgeUnschedulable(t, h.client, &surges[0])
	reconcile()

	*h.now = h.now.Add(poolUnschedulableWindow + time.Second)
	observeRolloutFastlet(t, h, old0, 2)
	observeRolloutFastlet(t, h, old1, 1)
	reconcile()

	old1Current := getFastletPod(t, h.client, old1.Name)
	require.True(t, placement.PodDrainRequested(old1Current))
	drainID := old1Current.Annotations[placement.AnnotationDrainID]
	require.NotEmpty(t, drainID)
	require.Empty(t, h.pool.Annotations[placement.AnnotationPoolEarlyRemoval])

	// sandbox-1 pauses on draining old-1: placement & assignment clear, Checkpoint.PublishState=Publishing remains,
	// and Fastlet reports SchedulingUsed=0 (and empty ACK simulating postPublishAckTTL expiry before CR promotion).
	var sb1 apiv1alpha2.Sandbox
	require.NoError(t, h.client.Get(ctx, client.ObjectKey{Namespace: h.pool.Namespace, Name: "sandbox-1"}, &sb1))
	delete(sb1.Annotations, assignment.AnnotationAssignment)
	sb1.Spec.State = apiv1alpha2.SandboxStatePaused
	require.NoError(t, h.client.Update(ctx, &sb1))
	sb1.Status.Placement = apiv1alpha2.PlacementStatus{}
	sb1.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State: apiv1alpha2.RuntimePublishing,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:  "ckpt-sandbox-1",
			FastletName:   old1.Name,
			FastletPodUID: old1.UID,
			PublishState:  apiv1alpha2.CheckpointPublishStatePublishing,
		},
	}
	require.NoError(t, h.client.Status().Update(ctx, &sb1))

	requestsBefore := len(h.drainer.requests)
	*h.now = h.now.Add(2 * time.Second)
	observeRolloutFastlet(t, h, old0, 2)
	observeRolloutFastlet(t, h, old1, 0)
	reconcile()

	require.Empty(t, h.pool.Annotations[placement.AnnotationPoolEarlyRemoval], "Publishing checkpoint must prevent false-empty earlyRemoval")
	require.Equal(t, apiv1alpha2.PoolUpgradePhaseRollingOut, h.pool.Status.Upgrade.Phase)
	require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, old0.Name)))
	require.Len(t, h.drainer.requests, requestsBefore, "matchingBlockedDrain should hold without spamming SetDraining")

	unassigned, err := h.reconciler.resourcePoolPodUnassigned(ctx, h.pool, old1Current)
	require.NoError(t, err)
	require.False(t, unassigned)
	require.NoError(t, h.reconciler.advanceResourcePoolDrain(ctx, resourcePoolSnapshot{pool: h.pool, revision: "v2"}, old1Current, h.pool.Generation))
	require.Nil(t, getFastletPod(t, h.client, old1.Name).DeletionTimestamp, "CR Publishing checkpoint must block delete even after empty Fastlet ACK")

	// Once the CR promotes to Published, earlyRemoval claims old-1 (reusing DrainID) and deletes it.
	require.NoError(t, h.client.Get(ctx, client.ObjectKey{Namespace: h.pool.Namespace, Name: "sandbox-1"}, &sb1))
	sb1.Status.Runtime.State = apiv1alpha2.RuntimePaused
	sb1.Status.Runtime.Checkpoint.PublishState = apiv1alpha2.CheckpointPublishStatePublished
	require.NoError(t, h.client.Status().Update(ctx, &sb1))

	*h.now = h.now.Add(2 * time.Second)
	observeRolloutFastlet(t, h, old0, 2)
	observeRolloutFastlet(t, h, old1, 0)
	reconcile()

	early, held, err := placement.PoolEarlyRemovalFromAnnotation(h.pool)
	require.NoError(t, err)
	require.True(t, held)
	require.Equal(t, string(old1.UID), early.OldPodUID)
	require.Equal(t, drainID, early.DrainID)

	*h.now = h.now.Add(2 * time.Second)
	observeRolloutFastlet(t, h, old0, 2)
	observeRolloutFastlet(t, h, old1, 0)
	reconcile()

	var deleted corev1.Pod
	require.True(t, apierrors.IsNotFound(h.client.Get(ctx, client.ObjectKeyFromObject(old1), &deleted)))
}

func TestResourcePoolPublishingCheckpointLostDoesNotWedgeDrain(t *testing.T) {
	ctx := t.Context()
	h, pod := newResourcePoolScaleDownHarness(t)
	pod.Annotations[placement.AnnotationDraining] = poolAnnotationTrue
	pod.Annotations[placement.AnnotationDrainID] = "attempt-lost"
	pod.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonScaleDown
	require.NoError(t, h.client.Update(ctx, pod))

	lost := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Namespace: h.pool.Namespace, Name: "publish-lost"},
		Spec:       apiv1alpha2.SandboxSpec{PoolRef: h.pool.Name, State: apiv1alpha2.SandboxStatePaused},
	}
	require.NoError(t, h.client.Create(ctx, lost))
	lost.Status.Runtime = apiv1alpha2.RuntimeStatus{
		State: apiv1alpha2.RuntimeFailed,
		Checkpoint: &apiv1alpha2.CheckpointStatus{
			CheckpointID:  "ckpt-lost",
			FastletName:   pod.Name,
			FastletPodUID: pod.UID,
			PublishState:  apiv1alpha2.CheckpointPublishStatePublishing,
		},
	}
	lost.Status.Conditions = []metav1.Condition{{
		Type:   apiv1alpha2.SandboxConditionReady,
		Status: metav1.ConditionFalse,
		Reason: ReasonCheckpointPublishLost,
	}}
	require.NoError(t, h.client.Status().Update(ctx, lost))

	unassigned, err := h.reconciler.resourcePoolPodUnassigned(ctx, h.pool, pod)
	require.NoError(t, err)
	require.True(t, unassigned)

	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	var current corev1.Pod
	require.True(t, apierrors.IsNotFound(h.client.Get(ctx, client.ObjectKeyFromObject(pod), &current)))
}

func TestResourcePoolOrdinaryDrainSwitchRespectsPublishingCheckpoints(t *testing.T) {
	pool := resourceAwareScalingPool()
	pool.UID = "pool-uid"
	pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 2, BufferMin: 0, BufferMax: 4}
	req, _ := pool.Spec.SandboxResources.RequestResources()
	standard := placement.ResourceDemand{CPU: req.CPU, Memory: req.Memory}
	now := time.Now()
	ownerRef := *metav1.NewControllerRef(pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))

	podA := surgeTestPod("pod-a", "v1", true)
	podA.Namespace = pool.Namespace
	podA.UID = "uid-a"
	podA.OwnerReferences = []metav1.OwnerReference{ownerRef}
	podA.Status.PodIP = "10.0.0.1"
	podA.Annotations[placement.AnnotationDraining] = poolAnnotationTrue
	podA.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonScaleDown
	podA.Annotations[placement.AnnotationDrainID] = "drain-a"

	podB := surgeTestPod("pod-b", "v1", true)
	podB.Namespace = pool.Namespace
	podB.UID = "uid-b"
	podB.OwnerReferences = []metav1.OwnerReference{ownerRef}
	podB.Status.PodIP = "10.0.0.2"

	infoA := resourceAwareControllerFastlet(podA.Name, string(podA.UID), 0, fastletapi.AdmissionStateOpen, now)
	infoA.ResourceReceivedAt = now
	infoA.Draining = true
	infoA.DrainRequested = true
	infoB := resourceAwareControllerFastlet(podB.Name, string(podB.UID), 0, fastletapi.AdmissionStateOpen, now)
	infoB.ResourceReceivedAt = now

	makeSnapshot := func(sandboxes []apiv1alpha2.Sandbox) resourcePoolSnapshot {
		desired := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{placement.AnnotationPodTemplateHash: "v1"}}}
		commitment := apiv1alpha2.SandboxComputeResources{CPU: standard.CPU.DeepCopy(), Memory: standard.Memory.DeepCopy()}
		return makeResourcePoolSnapshot(pool, []corev1.Pod{podA, podB}, desired, commitment, poolDemand{
			sandboxes: sandboxes,
			observedFastlets: map[string]placement.FastletInfo{
				podIdentity(&podA): infoA,
				podIdentity(&podB): infoB,
			},
			observedAt: now,
		})
	}

	// Draining podA holds a Publishing checkpoint while podB is truly empty -> switch away from podA.
	pubOnA := apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Namespace: pool.Namespace, Name: "pub-a"},
		Spec:       apiv1alpha2.SandboxSpec{PoolRef: pool.Name},
		Status: apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{
			State: apiv1alpha2.RuntimePublishing,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				FastletName: podA.Name, FastletPodUID: podA.UID, PublishState: apiv1alpha2.CheckpointPublishStatePublishing,
			},
		}},
	}
	s := makeSnapshot([]apiv1alpha2.Sandbox{pubOnA})
	require.False(t, s.empty(&podA))
	require.True(t, s.empty(&podB))
	plan := resourcePoolPlan{}
	s.planResourcePoolScaling(resourcePoolCapacity{target: 1, steady: 1}, 1, &plan)
	require.Equal(t, poolCancelDrain, plan.action.kind)
	require.True(t, plan.action.switchDrain)
	require.Equal(t, podA.Name, plan.action.pod.Name)

	// Draining podA is occupied while podB holds a Publishing checkpoint -> must not switch onto podB.
	pubOnB := apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Namespace: pool.Namespace, Name: "pub-b"},
		Spec:       apiv1alpha2.SandboxSpec{PoolRef: pool.Name},
		Status: apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{
			State: apiv1alpha2.RuntimePublishing,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				FastletName: podB.Name, FastletPodUID: podB.UID, PublishState: apiv1alpha2.CheckpointPublishStatePublishing,
			},
		}},
	}
	s = makeSnapshot([]apiv1alpha2.Sandbox{pubOnA, pubOnB})
	require.False(t, s.empty(&podB))
	plan = resourcePoolPlan{}
	s.planResourcePoolScaling(resourcePoolCapacity{target: 1, steady: 1}, 1, &plan)
	require.Equal(t, poolHold, plan.action.kind)
	require.Len(t, plan.advance, 1)
	require.Equal(t, podA.Name, plan.advance[0].Name)
}

func TestResourcePoolPublishingCheckpointOrderingAndOccupiedDrain(t *testing.T) {
	pool := resourceAwareScalingPool()
	pool.UID = "pool-uid"
	now := time.Now()
	ownerRef := *metav1.NewControllerRef(pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))

	mkPod := func(name string, draining bool) corev1.Pod {
		pod := surgeTestPod(name, "old-rev", true)
		pod.Namespace = pool.Namespace
		pod.UID = types.UID("uid-" + name)
		pod.OwnerReferences = []metav1.OwnerReference{ownerRef}
		pod.Status.PodIP = "10.0.0.1"
		if draining {
			pod.Annotations[placement.AnnotationDraining] = poolAnnotationTrue
			pod.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonPlannedUpgrade
			pod.Annotations[placement.AnnotationDrainID] = "drain-" + name
		}
		return pod
	}

	// old-a holds a Publishing checkpoint (with nil ExpireTime), old-b runs a timed Sandbox, old-c is truly empty.
	oldA := mkPod("old-a", true)
	oldB := mkPod("old-b", false)
	oldC := mkPod("old-c", false)

	pubOnA := apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Namespace: pool.Namespace, Name: "pub-a"},
		Spec:       apiv1alpha2.SandboxSpec{PoolRef: pool.Name},
		Status: apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{
			State: apiv1alpha2.RuntimePublishing,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				FastletName: oldA.Name, FastletPodUID: oldA.UID, PublishState: apiv1alpha2.CheckpointPublishStatePublishing,
			},
		}},
	}
	expire := metav1.NewTime(now.Add(time.Hour))
	runningOnB := assignedSandbox("run-b", oldB.Name, string(oldB.UID))
	runningOnB.Spec.PoolRef = pool.Name
	runningOnB.Spec.ExpireTime = &expire
	runningOnB.Status.Runtime.State = apiv1alpha2.RuntimeReady

	desired := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{placement.AnnotationPodTemplateHash: "new-rev"}}}
	commitment := resourceAwareCommitmentCapacity(pool)
	s := makeResourcePoolSnapshot(pool, []corev1.Pod{oldA, oldB, oldC}, desired, commitment, poolDemand{
		sandboxes:  []apiv1alpha2.Sandbox{pubOnA, runningOnB},
		observedAt: now,
	})

	ordered := s.orderedCandidates()
	require.Equal(t, []string{"old-c", "old-a", "old-b"}, []string{ordered[0].Name, ordered[1].Name, ordered[2].Name},
		"truly empty Pod must sort before Publishing-only Pod, which still sorts before running-work Pod")
	require.True(t, s.hasOccupiedUpgradeDrain(), "draining outdated Pod with Publishing checkpoint must count as occupied")
}
