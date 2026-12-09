package reconciler

import (
	"context"
	"errors"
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
