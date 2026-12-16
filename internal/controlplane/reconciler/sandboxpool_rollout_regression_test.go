package reconciler

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/placement"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func TestRolloutRegressionFullReplacement(t *testing.T) {
	pool := resourceAwareScalingPool()
	pool.UID = "pool"
	pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 1}
	now := time.Now()
	old := surgeTestPod("old", "v1", true)
	replacement := surgeTestPod("replacement", "v2", true)
	for _, pod := range []*corev1.Pod{&old, &replacement} {
		pod.UID = types.UID(pod.Name)
		pod.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))}
	}
	old.Annotations[placement.AnnotationDraining] = poolAnnotationTrue
	old.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonPlannedUpgrade
	old.Annotations[placement.AnnotationDrainID] = "retire"
	replacement.Annotations[annotationPoolSurge] = poolAnnotationTrue
	info := resourceAwareControllerFastlet(replacement.Name, string(replacement.UID), 1, fastletapi.AdmissionStateOpen, now)
	info.Admission.Capacity = 1
	info.ResourceReceivedAt = now
	demand := poolDemand{observedAt: now, observedFastlets: map[string]placement.FastletInfo{podIdentity(&replacement): info}}
	s := makeResourcePoolSnapshot(pool, []corev1.Pod{old, replacement}, &replacement, resourceAwareCommitmentCapacity(pool), demand)
	require.Empty(t, s.serving)
	require.NotNil(t, s.usableSurge(), "a healthy full replacement can claim a steady slot")
	require.EqualValues(t, 1, s.readyTargets())
	require.True(t, s.canServeWithout(&old), "at zero buffer, full healthy capacity can keep serving its work")

	delete(replacement.Annotations, annotationPoolSurge)
	replacement.Annotations[annotationPoolAdoption] = poolAdoptionKey(old.UID, "retire")
	s = makeResourcePoolSnapshot(pool, []corev1.Pod{old, replacement}, &replacement, resourceAwareCommitmentCapacity(pool), demand)
	require.True(t, s.retirementAdopted(&old))

	pool.Spec.Capacity.BufferMin = 1
	require.False(t, s.canServeWithout(&old), "a full Pod contributes no free slots")
	plan := resourcePoolPlan{}
	s.planReadyRetirements(resourcePoolCapacity{steady: 1, target: 1}, &plan)
	require.Len(t, plan.advance, 1, "an already fenced and covered old Pod can finish its drain")
}

func TestRolloutRegressionProtectsAdoptedReplacementUntilOldExits(t *testing.T) {
	for _, alreadyDraining := range []bool{false, true} {
		t.Run(fmt.Sprintf("replacement-already-draining=%t", alreadyDraining), func(t *testing.T) {
			ctx := t.Context()
			h := newPlannedUpgradeHarness(t, 1, 2, true)
			h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 2}
			require.NoError(t, h.client.Update(ctx, h.pool))
			h.drainer.respond = resourcePoolEmptyDrainACK
			reconcile := func() {
				t.Helper()
				_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
				require.NoError(t, err)
			}
			observeEmpty := func(pod *corev1.Pod) {
				t.Helper()
				h.registry.RemoveIfPodUID(placement.NewFastletID(pod.Namespace, pod.Name), string(pod.UID))
				seedControllerRegistry(t, h.registry, resourceAwareControllerFastlet(pod.Name, string(pod.UID), 0, fastletapi.AdmissionStateOpen, *h.now))
			}

			reconcile()
			replacements := newTemplatePods(h.pods(t))
			require.Len(t, replacements, 1)
			replacement := replacements[0]
			replacement.Status.Phase = corev1.PodRunning
			replacement.Status.PodIP = "10.0.1.99"
			replacement.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
			require.NoError(t, h.client.Status().Update(ctx, &replacement))
			observeEmpty(&replacement)
			reconcile()
			reconcile()
			reconcile()

			old := getFastletPod(t, h.client, "old-0")
			drainID := old.Annotations[placement.AnnotationDrainID]
			require.NotEmpty(t, drainID)
			require.Equal(t, placement.DrainReasonPlannedUpgrade, old.Annotations[placement.AnnotationDrainReason])
			require.Equal(t, drainID, old.Annotations[placement.AnnotationDrainAckedID])
			adoption := poolAdoptionKey(old.UID, drainID)
			current := getFastletPod(t, h.client, replacement.Name)
			require.Equal(t, adoption, current.Annotations[annotationPoolAdoption])

			require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
			h.pool.Spec.Capacity.PoolMin = 0
			require.NoError(t, h.client.Update(ctx, h.pool))
			if alreadyDraining {
				const startedDrain = "ordinary-drain"
				require.NoError(t, h.reconciler.startResourcePoolDrain(ctx, resourcePoolAction{
					pod: current, reason: placement.DrainReasonScaleDown, drainID: startedDrain,
				}))
				require.Equal(t, startedDrain, current.Annotations[placement.AnnotationDrainAckedID])

				// A persisted plan can reach its Delete check before the next
				// reconcile has a chance to cancel the ordinary drain.
				demand, err := h.reconciler.observePoolDemand(ctx, h.pool, h.pods(t))
				require.NoError(t, err)
				snapshot := makeResourcePoolSnapshot(h.pool, h.pods(t), &replacement, resourceAwareCommitmentCapacity(h.pool), demand)
				require.NoError(t, h.reconciler.advanceResourcePoolDrain(ctx, snapshot, current, h.pool.Generation))
				require.True(t, placement.PodDrainRequested(getFastletPod(t, h.client, replacement.Name)))

				reconcile()
				cancel := h.drainer.requests[len(h.drainer.requests)-1]
				require.False(t, cancel.Draining)
				require.Equal(t, startedDrain, cancel.DrainID)
				require.Equal(t, string(replacement.UID), cancel.FastletPodUID)
			}

			for range 2 {
				*h.now = h.now.Add(time.Minute + time.Second)
				observeEmpty(&replacement)
				reconcile()
				require.Len(t, h.pods(t), 2)
				current := getFastletPod(t, h.client, replacement.Name)
				require.Equal(t, replacement.UID, current.UID)
				require.Equal(t, adoption, current.Annotations[annotationPoolAdoption])
				require.False(t, placement.PodDrainRequested(current))
				require.Equal(t, drainID, getFastletPod(t, h.client, old.Name).Annotations[placement.AnnotationDrainID])
			}

			var sandbox apiv1alpha2.Sandbox
			require.NoError(t, h.client.Get(ctx, client.ObjectKey{Namespace: h.pool.Namespace, Name: "sandbox-0"}, &sandbox))
			require.Equal(t, apiv1alpha2.RuntimeReady, sandbox.Status.Runtime.State)
			require.Equal(t, old.UID, sandbox.Status.Placement.FastletPodUID)
			sandbox.Status.Runtime.State = apiv1alpha2.RuntimeStopped
			sandbox.Status.Placement = apiv1alpha2.PlacementStatus{}
			require.NoError(t, h.client.Status().Update(ctx, &sandbox))
			observeEmpty(old)
			reconcile()
			require.True(t, apierrors.IsNotFound(h.client.Get(ctx, client.ObjectKeyFromObject(old), &corev1.Pod{})))
			reconcile()
			*h.now = h.now.Add(time.Minute + time.Second)
			observeEmpty(&replacement)
			reconcile()
			require.Equal(t, placement.DrainReasonScaleDown, getFastletPod(t, h.client, replacement.Name).Annotations[placement.AnnotationDrainReason])
			reconcile()
			reconcile()
			require.Empty(t, h.pods(t), "the original replacement can shrink to zero once the old Pod is gone")
		})
	}
}

func TestRolloutRegressionSuccessiveUpgradesPreserveAdoption(t *testing.T) {
	for _, alreadyDraining := range []bool{false, true} {
		t.Run(fmt.Sprintf("replacement-already-draining=%t", alreadyDraining), func(t *testing.T) {
			ctx := t.Context()
			h := newPlannedUpgradeHarness(t, 1, 1, true)
			h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 1}
			h.pool.Spec.UpgradeStrategy = &apiv1alpha2.PoolUpgradeStrategy{MaxSurge: 2}
			require.NoError(t, h.client.Update(ctx, h.pool))
			h.drainer.respond = resourcePoolEmptyDrainACK
			reconcile := func() {
				t.Helper()
				_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
				require.NoError(t, err)
			}
			markReady := func(pod *corev1.Pod, ip string) {
				t.Helper()
				pod.Status.Phase = corev1.PodRunning
				pod.Status.PodIP = ip
				pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
				require.NoError(t, h.client.Status().Update(ctx, pod))
				observeRolloutFastlet(t, h, pod, 0)
			}

			reconcile()
			initial := newTemplatePods(h.pods(t))
			require.Len(t, initial, 1)
			b := &initial[0]
			markReady(b, "10.0.1.98")
			reconcile()
			reconcile()
			reconcile()
			a := getFastletPod(t, h.client, "old-0")
			adoption := poolAdoptionKey(a.UID, a.Annotations[placement.AnnotationDrainID])
			require.NotEmpty(t, a.Annotations[placement.AnnotationDrainID])
			b = getFastletPod(t, h.client, b.Name)
			require.Equal(t, adoption, b.Annotations[annotationPoolAdoption])

			require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
			h.pool.Spec.FastletTemplate.Annotations = map[string]string{"test.fast-sandbox.io/retarget": "c"}
			require.NoError(t, h.client.Update(ctx, h.pool))
			reconcile()
			templates := newTemplatePods(h.pods(t))
			require.Len(t, templates, 2)
			c := &templates[0]
			if c.UID == b.UID {
				c = &templates[1]
			}
			markReady(c, "10.0.1.99")
			reconcile()
			c = getFastletPod(t, h.client, c.Name)
			require.Equal(t, placement.SurgeAdmissionOpen, c.Annotations[placement.AnnotationSurgeAdmission])
			if alreadyDraining {
				const drainID = "persisted-retirement-of-b"
				require.NoError(t, h.reconciler.startResourcePoolDrain(ctx, resourcePoolAction{
					pod: b, reason: placement.DrainReasonPlannedUpgrade, drainID: drainID,
				}))
				delete(c.Annotations, annotationPoolSurge)
				c.Annotations[annotationPoolAdoption] = poolAdoptionKey(b.UID, drainID)
				require.NoError(t, h.client.Update(ctx, c))

				demand, err := h.reconciler.observePoolDemand(ctx, h.pool, h.pods(t))
				require.NoError(t, err)
				snapshot := makeResourcePoolSnapshot(h.pool, h.pods(t), c, resourceAwareCommitmentCapacity(h.pool), demand)
				require.NoError(t, h.reconciler.advanceResourcePoolDrain(ctx, snapshot, b, h.pool.Generation))
				require.Equal(t, drainID, getFastletPod(t, h.client, b.Name).Annotations[placement.AnnotationDrainAckedID])
				reconcile()
				require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, b.Name)))
				*h.now = h.now.Add(time.Second)
				observeRolloutFastlet(t, h, b, 0)
				reconcile()
				require.Empty(t, getFastletPod(t, h.client, c.Name).Annotations[annotationPoolAdoption])
			}
			for range 2 {
				*h.now = h.now.Add(time.Minute + time.Second)
				observeRolloutFastlet(t, h, b, 0)
				observeRolloutFastlet(t, h, c, 0)
				reconcile()
				require.Len(t, h.pods(t), 3)
				current := getFastletPod(t, h.client, b.Name)
				require.Equal(t, adoption, current.Annotations[annotationPoolAdoption])
				require.False(t, placement.PodDrainRequested(current), "B must keep serving while it owns A's slot")
				require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, c.Name)))
				require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
				require.Contains(t, h.pool.Status.Upgrade.Message, "earlier Fastlet drain")
			}

			var sandbox apiv1alpha2.Sandbox
			require.NoError(t, h.client.Get(ctx, client.ObjectKey{Namespace: h.pool.Namespace, Name: "sandbox-0"}, &sandbox))
			require.Equal(t, a.UID, sandbox.Status.Placement.FastletPodUID)
			sandbox.Status.Runtime.State = apiv1alpha2.RuntimeStopped
			sandbox.Status.Placement = apiv1alpha2.PlacementStatus{}
			require.NoError(t, h.client.Status().Update(ctx, &sandbox))
			observeRolloutFastlet(t, h, a, 0)
			for range 5 {
				reconcile()
			}
			remaining := h.pods(t)
			require.Len(t, remaining, 1)
			require.Equal(t, c.UID, remaining[0].UID)
			require.False(t, placement.PodDrainRequested(&remaining[0]))
			require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
			require.Equal(t, apiv1alpha2.PoolUpgradePhaseCompleted, h.pool.Status.Upgrade.Phase)
		})
	}
}

func TestRolloutRegressionStaleAdoptionAllowsScaleDown(t *testing.T) {
	pool := resourceAwareScalingPool()
	pool.UID = "pool"
	pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMax: 1}
	old := surgeTestPod("old", "v1", true)
	replacement := surgeTestPod("replacement", "v2", true)
	for _, pod := range []*corev1.Pod{&old, &replacement} {
		pod.UID = types.UID(pod.Name)
		pod.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))}
	}
	old.Annotations[placement.AnnotationDraining] = poolAnnotationTrue
	old.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonPlannedUpgrade
	old.Annotations[placement.AnnotationDrainID] = "active-drain"
	replacement.Annotations[annotationPoolAdoption] = poolAdoptionKey(old.UID, "previous-drain")

	now := time.Now()
	info := resourceAwareControllerFastlet(replacement.Name, string(replacement.UID), 0, fastletapi.AdmissionStateOpen, now)
	info.ResourceReceivedAt = now
	demand := poolDemand{observedAt: now, observedFastlets: map[string]placement.FastletInfo{podIdentity(&replacement): info}}
	snapshot := makeResourcePoolSnapshot(pool, []corev1.Pod{old, replacement}, &replacement, resourceAwareCommitmentCapacity(pool), demand)
	plan := snapshot.planCapacity(&SandboxPoolReconciler{}, nil)
	require.Len(t, plan.drain, 1, "a different drain on the same old UID must not protect the replacement")
	require.Equal(t, replacement.UID, plan.drain[0].UID)
}

func TestRolloutRegressionResumeIntent(t *testing.T) {
	for _, state := range []apiv1alpha2.RuntimeState{apiv1alpha2.RuntimePaused, apiv1alpha2.RuntimeStopped} {
		t.Run(string(state), func(t *testing.T) {
			h := newPlannedUpgradeHarness(t, 2, 2, false)
			ctx := t.Context()
			pod := getFastletPod(t, h.client, "old-0")
			pod.Annotations[placement.AnnotationDraining] = poolAnnotationTrue
			pod.Annotations[placement.AnnotationDrainID] = "attempt"
			pod.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonPlannedUpgrade
			require.NoError(t, h.client.Update(ctx, pod))
			h.drainer.respond = func(request *fastletapi.SetDrainingRequest) *fastletapi.SetDrainingResponse {
				sandbox := assignedSandbox("resuming", pod.Name, string(pod.UID))
				sandbox.Status = apiv1alpha2.SandboxStatus{}
				sandbox.Status.Runtime.State = state
				require.NoError(t, assignment.SetAssignmentAnnotation(&sandbox, assignment.AssignmentEnvelope{
					Version: assignment.AssignmentEnvelopeVersion, FastletName: pod.Name, FastletPodUID: string(pod.UID),
					Attempt: 1, InstanceGeneration: 1, RouteGeneration: 1, RuntimeInstanceID: "instance-1",
					RuntimeProfileHash: "runtime", ResourceProfileHash: "resources", InfraRevision: "infra",
				}))
				require.NoError(t, h.client.Create(ctx, &sandbox))
				return resourcePoolEmptyDrainACK(request)
			}
			require.NoError(t, h.reconciler.advanceResourcePoolDrain(ctx, resourcePoolSnapshot{pool: h.pool}, pod, h.pool.Generation))
			unassigned, err := h.reconciler.resourcePoolPodUnassigned(ctx, h.pool, pod)
			require.NoError(t, err)
			require.False(t, unassigned)
			current := getFastletPod(t, h.client, pod.Name)
			require.Equal(t, "attempt", current.Annotations[placement.AnnotationDrainAckedID])
			require.Nil(t, current.DeletionTimestamp)
		})
	}
}

func TestRolloutRegressionUpgradeRetryDoesNotStarveExpansion(t *testing.T) {
	pool := resourceAwareScalingPool()
	pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 3, PoolMax: 3}
	old := surgeTestPod("old", "v1", true)
	s := resourcePoolSnapshot{pool: pool, revision: "v2", pods: []corev1.Pod{old, surgeTestPod("new-a", "v2", true), surgeTestPod("new-b", "v2", true)}}
	for _, tc := range []struct {
		name string
		plan resourcePoolPlan
	}{
		{name: "advance", plan: resourcePoolPlan{advance: []*corev1.Pod{&old}}},
		{name: "cancel-early", plan: resourcePoolPlan{
			earlyRemoval: &placement.PoolEarlyRemoval{OldPodUID: "old-uid"},
			action:       resourcePoolAction{kind: poolCancelDrain, pod: &old},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s.planResourcePoolScaling(resourcePoolCapacity{target: 3, steady: 2}, 3, &tc.plan)
			require.Equal(t, 1, tc.plan.action.count+tc.plan.independentCreate.count)
		})
	}
}

func TestRolloutRegressionEarlyCancelCanReleaseAfterRecoveryWindow(t *testing.T) {
	pool := resourceAwareScalingPool()
	now := time.Now()
	old := surgeTestPod("old", "v1", true)
	old.UID = "old-uid"
	old.Annotations[annotationPoolRecovery] = now.Add(-poolRecoveryWindow-time.Second).Format(time.RFC3339Nano) + "/attempt"
	s := resourcePoolSnapshot{pool: pool, revision: "v2", pods: []corev1.Pod{old}, demand: poolDemand{observedAt: now}}
	early := &placement.PoolEarlyRemoval{OldPodUID: string(old.UID), DrainID: "attempt", TargetRevision: s.revision}
	_, released := s.recoverEarlyRemoval(early)
	require.True(t, released, "the exact old Pod still exists and acknowledged cancellation")
	s.pods = nil
	_, released = s.recoverEarlyRemoval(early)
	require.False(t, released, "an absent old Pod must be replaced before release")
}

func TestRolloutRegressionTargetFloorLimitsDrainBatch(t *testing.T) {
	pool := resourceAwareScalingPool()
	pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 5, BufferMin: 2, BufferMax: 2}
	req, _ := pool.Spec.SandboxResources.RequestResources()
	standard := placement.ResourceDemand{CPU: req.CPU, Memory: req.Memory}
	s := resourcePoolSnapshot{pool: pool, revision: "v2", standard: standard,
		fresh: resourceAwareFreeBin{slots: 1, resources: standard}, serving: make(map[types.UID]resourceAwareFreeBin)}
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		pod := surgeTestPod(name, "v1", true)
		pod.UID = types.UID(name)
		s.pods = append(s.pods, pod)
		s.serving[pod.UID] = resourceAwareFreeBin{slots: 2, resources: placement.ResourceDemand{CPU: req.CPU.DeepCopy(), Memory: req.Memory.DeepCopy()}}
		bin := s.serving[pod.UID]
		bin.resources.CPU.Add(req.CPU)
		bin.resources.Memory.Add(req.Memory)
		s.serving[pod.UID] = bin
	}
	p := s.planCapacity(&SandboxPoolReconciler{}, nil)
	require.Equal(t, 2, p.target)
	require.Equal(t, 3, len(p.drain))
}

func TestRolloutRegressionOldSandboxDoesNotInflateTargetTemplate(t *testing.T) {
	pool := resourceAwareScalingPool()
	pool.Spec.Capacity.BufferMin = 1
	req, _ := pool.Spec.SandboxResources.RequestResources()
	standard := placement.ResourceDemand{CPU: req.CPU, Memory: req.Memory}
	old := surgeTestPod("old", "v1", true)
	old.UID = "old-uid"
	sandbox := assignedSandbox("existing", old.Name, string(old.UID))
	sandbox.Spec.PoolRef = pool.Name
	sandbox.Status.Runtime.State = apiv1alpha2.RuntimeReady
	s := resourcePoolSnapshot{pool: pool, revision: "v2", standard: standard,
		pods: []corev1.Pod{old}, fresh: resourceAwareFreeBin{slots: 1, resources: standard},
		demand: poolDemand{sandboxes: []apiv1alpha2.Sandbox{sandbox}}}
	s.work, s.unknownAssignments = poolPodAssignments(pool.Name, s.demand.sandboxes)
	require.Equal(t, 1, s.targetTemplateDemandFloor(), "the old Sandbox keeps running on the old Pod")
}

func TestRolloutRegressionUnschedulableClockTracksEachPod(t *testing.T) {
	r := &SandboxPoolReconciler{}
	s := resourcePoolSnapshot{pool: resourceAwareScalingPool(), revision: "v2", demand: poolDemand{observedAt: time.Now()}}
	a := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "a"}}
	b := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "b"}}
	require.Zero(t, r.poolBlockedFor(s, []*corev1.Pod{a}))
	s.demand.observedAt = s.demand.observedAt.Add(20 * time.Second)
	require.Zero(t, r.poolBlockedFor(s, []*corev1.Pod{a, b}))
	s.demand.observedAt = s.demand.observedAt.Add(15 * time.Second)
	require.Equal(t, 15*time.Second, r.poolBlockedFor(s, []*corev1.Pod{a, b}))
	require.Equal(t, 35*time.Second, r.poolBlockedFor(s, []*corev1.Pod{a}), "a leaving Pod must not reset a surviving Pod's clock")
}

func TestRolloutRegressionRetryStillAppliesIndependentCreate(t *testing.T) {
	h := newPlannedUpgradeHarness(t, 2, 3, false)
	ctx := t.Context()
	h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 3, PoolMax: 3}
	require.NoError(t, h.client.Update(ctx, h.pool))
	pods := h.pods(t)
	old := getFastletPod(t, h.client, "old-0")
	old.Status.PodIP = ""
	desired := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: h.pool.Namespace, Name: "new-steady", Labels: poolLabels(h.pool.Name),
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(h.pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))},
	}}
	s := resourcePoolSnapshot{pool: h.pool, pods: pods, revision: "v2"}
	plan := resourcePoolPlan{action: resourcePoolAction{kind: poolCancelDrain, pod: old},
		earlyRemoval: &placement.PoolEarlyRemoval{OldPodUID: string(old.UID)}}
	capacity := resourcePoolCapacity{steady: 2, target: 3}
	s.planResourcePoolScaling(capacity, 3, &plan)
	require.ErrorContains(t, h.reconciler.applyResourcePoolPlan(ctx, s, desired, capacity, plan, h.pool.Generation), "has no Pod IP")
	var created corev1.Pod
	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(desired), &created))
	require.False(t, poolIsSurge(&created))
}

func TestRolloutRegressionOrdinaryCancelDoesNotStarveExpansion(t *testing.T) {
	h := newPlannedUpgradeHarness(t, 0, 4, false)
	ctx := t.Context()
	h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 2, PoolMax: 4}
	require.NoError(t, h.client.Update(ctx, h.pool))
	_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	initial := h.pods(t)
	require.Len(t, initial, 2)
	for i := range initial {
		pod := &initial[i]
		pod.Status.Phase = corev1.PodRunning
		pod.Status.PodIP = fmt.Sprintf("10.0.0.%d", i+1)
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		require.NoError(t, h.client.Status().Update(ctx, pod))
		seedControllerRegistry(t, h.registry, resourceAwareControllerFastlet(pod.Name, string(pod.UID), 0, fastletapi.AdmissionStateOpen, *h.now))
	}
	draining := &initial[0]
	draining.Annotations[placement.AnnotationDraining] = poolAnnotationTrue
	draining.Annotations[placement.AnnotationDrainID] = "ordinary-attempt"
	draining.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonScaleDown
	require.NoError(t, h.client.Update(ctx, draining))
	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	h.pool.Spec.Capacity.PoolMin = 4
	require.NoError(t, h.client.Update(ctx, h.pool))
	h.drainer.respond = func(*fastletapi.SetDrainingRequest) *fastletapi.SetDrainingResponse {
		return &fastletapi.SetDrainingResponse{Draining: true}
	}

	var created []types.UID
	for round := range 2 {
		_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
		require.ErrorContains(t, err, "inconsistent drain state")
		pods := h.pods(t)
		require.Equal(t, 4, len(pods), "independent steady capacity must be created even if cancellation fails")
		var uids []types.UID
		for _, pod := range pods {
			require.False(t, poolIsSurge(&pod))
			uids = append(uids, pod.UID)
		}
		if round == 0 {
			created = uids
		} else {
			require.ElementsMatch(t, created, uids)
		}
		current := getFastletPod(t, h.client, draining.Name)
		require.Equal(t, "ordinary-attempt", current.Annotations[placement.AnnotationDrainID])
		require.Len(t, h.drainer.requests, round+1)
		require.False(t, h.drainer.requests[round].Draining)
		require.Equal(t, "ordinary-attempt", h.drainer.requests[round].DrainID)
	}

	h.drainer.respond = nil
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	current := getFastletPod(t, h.client, draining.Name)
	require.Equal(t, draining.UID, current.UID)
	require.False(t, placement.PodDrainRequested(current))
	require.Len(t, h.pods(t), 4)
}

func TestRolloutRegressionRollbackCancelDoesNotStarveExpansion(t *testing.T) {
	h := newPlannedUpgradeHarness(t, 0, 2, false)
	ctx := t.Context()
	h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 2}
	require.NoError(t, h.client.Update(ctx, h.pool))
	_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	pods := h.pods(t)
	require.Len(t, pods, 1)
	original := &pods[0]
	revision := original.Annotations[placement.AnnotationPodTemplateHash]
	require.NotEmpty(t, revision)
	original.Status.Phase = corev1.PodRunning
	original.Status.PodIP = "10.0.0.1"
	require.NoError(t, h.client.Status().Update(ctx, original))
	original.Annotations[placement.AnnotationDraining] = poolAnnotationTrue
	original.Annotations[placement.AnnotationDrainID] = "retire-a"
	original.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonPlannedUpgrade
	require.NoError(t, h.client.Update(ctx, original))
	// Recreate the state after rolling back to the original Pod's template.
	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	h.pool.Spec.Capacity.PoolMin = 2
	require.NoError(t, h.client.Update(ctx, h.pool))
	h.drainer.respond = func(*fastletapi.SetDrainingRequest) *fastletapi.SetDrainingResponse {
		return &fastletapi.SetDrainingResponse{Draining: true}
	}

	for round := range 2 {
		_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
		require.ErrorContains(t, err, "inconsistent drain state")
		pods := h.pods(t)
		require.Len(t, pods, 2, "round %d: the steady Pod is created once despite the failed cancellation", round)
		for _, pod := range pods {
			require.Equal(t, revision, pod.Annotations[placement.AnnotationPodTemplateHash])
			require.False(t, poolIsSurge(&pod))
		}
		current := getFastletPod(t, h.client, original.Name)
		require.True(t, placement.PodDrainRequested(current))
		require.Equal(t, "retire-a", current.Annotations[placement.AnnotationDrainID])
		require.Len(t, h.drainer.requests, round+1)
		require.False(t, h.drainer.requests[round].Draining)
		require.Equal(t, "retire-a", h.drainer.requests[round].DrainID)
	}

	h.drainer.respond = nil
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	current := getFastletPod(t, h.client, original.Name)
	require.False(t, placement.PodDrainRequested(current))
	require.Empty(t, current.Annotations[placement.AnnotationDrainID])
	require.Len(t, h.pods(t), 2)
}

func TestRolloutRegressionRetargetTransfersAdoptionOnce(t *testing.T) {
	h := newPlannedUpgradeHarness(t, 0, 2, false)
	ctx := t.Context()
	h.pool.Spec.Capacity.BufferMin = 0
	early := &placement.PoolEarlyRemoval{OldPodUID: "gone-uid", DrainID: "early", TargetRevision: "v2"}
	key := poolAdoptionKey(types.UID(early.OldPodUID), early.DrainID)
	previous := surgeTestPod("previous", "v2", true)
	next := surgeTestPod("next", "v3", true)
	previous.Annotations[annotationPoolAdoption] = key
	next.Annotations[annotationPoolSurge] = poolAnnotationTrue
	for i, pod := range []*corev1.Pod{&previous, &next} {
		pod.Namespace = h.pool.Namespace
		pod.UID = types.UID(fmt.Sprintf("replacement-%d", i))
		require.NoError(t, h.client.Create(ctx, pod))
	}
	s := resourcePoolSnapshot{pool: h.pool, revision: "v3", pods: []corev1.Pod{previous, next}, healthy: map[types.UID]bool{next.UID: true}}
	for _, kind := range []poolActionKind{poolReleaseAdoption, poolAdoptSurge} {
		action, released := s.recoverEarlyRemoval(early)
		require.False(t, released)
		require.Equal(t, kind, action.kind)
		require.NoError(t, h.reconciler.applyResourcePoolAction(ctx, s, nil, resourcePoolCapacity{}, resourcePoolPlan{action: action}, h.pool.Generation))
	}
	_, released := s.recoverEarlyRemoval(early)
	require.True(t, released)
	require.Empty(t, getFastletPod(t, h.client, previous.Name).Annotations[annotationPoolAdoption])
	require.Equal(t, key, getFastletPod(t, h.client, next.Name).Annotations[annotationPoolAdoption])
}

func TestRolloutRegressionTransfersBlockedCurrentAdoption(t *testing.T) {
	h := newPlannedUpgradeHarness(t, 0, 2, false)
	ctx := t.Context()
	h.pool.Spec.Capacity.BufferMin = 0
	early := &placement.PoolEarlyRemoval{OldPodUID: "gone-uid", DrainID: "early", TargetRevision: "v2"}
	key := poolAdoptionKey(types.UID(early.OldPodUID), early.DrainID)
	previous := surgeTestPod("previous", "v2", true)
	previous.Annotations[annotationPoolAdoption] = key
	next := surgeTestPod("next", "v2", true)
	next.Annotations[annotationPoolSurge] = poolAnnotationTrue
	for _, pod := range []*corev1.Pod{&previous, &next} {
		pod.Namespace, pod.UID = h.pool.Namespace, types.UID(pod.Name)
		require.NoError(t, h.client.Create(ctx, pod))
	}
	require.NoError(t, placement.SetPoolEarlyRemovalAnnotation(h.pool, early))
	capacity := resourcePoolCapacity{target: 2, steady: 2}
	snapshot := resourcePoolSnapshot{pool: h.pool, revision: "v2", pods: []corev1.Pod{previous, next}, healthy: map[types.UID]bool{next.UID: true}}
	now := *h.now
	snapshot.demand.observedAt = now
	previousID := podIdentity(&previous)
	stale := now.Add(-placement.DefaultObservationStaleAfter - time.Second)
	observation := resourceAwareControllerFastlet(previous.Name, string(previous.UID), 0, fastletapi.AdmissionStateBlocked, stale)
	observation.ResourceReceivedAt = stale
	snapshot.demand.observedFastlets = map[string]placement.FastletInfo{previousID: observation}
	plan := func() resourcePoolPlan {
		t.Helper()
		result, err := h.reconciler.planResourcePoolUpgrade(snapshot, capacity)
		require.NoError(t, err)
		return result
	}
	require.Equal(t, poolHold, plan().action.kind, "stale evidence keeps the existing adoption")
	observation.LastHeartbeat, observation.ResourceReceivedAt = now, now
	snapshot.demand.observedFastlets[previousID] = observation

	first := plan()
	require.Equal(t, poolReleaseAdoption, first.action.kind)
	require.Equal(t, previous.UID, first.action.pod.UID)
	require.Equal(t, early, first.earlyRemoval)
	require.NoError(t, h.reconciler.applyResourcePoolAction(ctx, snapshot, nil, capacity, first, h.pool.Generation))
	snapshot.pods[0] = *getFastletPod(t, h.client, previous.Name)
	require.Empty(t, snapshot.pods[0].Annotations[annotationPoolAdoption])
	require.True(t, poolIsSurge(&snapshot.pods[0]))

	delete(snapshot.healthy, next.UID)
	require.Equal(t, poolHold, plan().action.kind)
	require.Equal(t, early, plan().earlyRemoval, "preserve the reservation when S2 loses health during handoff")
	snapshot.healthy[next.UID] = true
	second := plan()
	require.Equal(t, poolAdoptSurge, second.action.kind)
	require.Equal(t, next.UID, second.action.pod.UID)
	require.Equal(t, early, second.earlyRemoval)
	require.NoError(t, h.reconciler.applyResourcePoolAction(ctx, snapshot, nil, capacity, second, h.pool.Generation))
	snapshot.pods[1] = *getFastletPod(t, h.client, next.Name)
	require.Equal(t, key, snapshot.pods[1].Annotations[annotationPoolAdoption])
	require.False(t, poolIsSurge(&snapshot.pods[1]))
	require.Nil(t, plan().earlyRemoval)
}

func TestRolloutRegressionReleasesReservationAtUnchangedReadyCount(t *testing.T) {
	h := newPlannedUpgradeHarness(t, 0, 1, false)
	h.pool.Spec.Capacity.BufferMin = 0
	early := &placement.PoolEarlyRemoval{OldPodUID: "gone-uid", DrainID: "early", TargetRevision: "v2", ReadyTargetPodsBefore: 1}
	replacement := surgeTestPod("replacement", "v2", true)
	replacement.Namespace, replacement.UID = h.pool.Namespace, "s2"
	s := resourcePoolSnapshot{pool: h.pool, revision: "v2", pods: []corev1.Pod{replacement}, healthy: map[types.UID]bool{replacement.UID: true}}
	capacity := resourcePoolCapacity{target: 1, steady: 1}
	require.EqualValues(t, early.ReadyTargetPodsBefore, s.readyTargets())
	require.NoError(t, placement.SetPoolEarlyRemovalAnnotation(h.pool, early))
	plan, err := h.reconciler.planResourcePoolUpgrade(s, capacity)
	require.NoError(t, err)
	require.Equal(t, poolHold, plan.action.kind, "an existing steady Pod does not prove replacement")
	require.Equal(t, early, plan.earlyRemoval)

	replacement.Annotations[annotationPoolSurge] = poolAnnotationTrue
	require.NoError(t, h.client.Create(t.Context(), &replacement))
	s.pods[0] = replacement
	plan, err = h.reconciler.planResourcePoolUpgrade(s, capacity)
	require.NoError(t, err)
	require.Equal(t, early, plan.earlyRemoval, "persist adoption before releasing the reservation")
	require.Equal(t, poolAdoptSurge, plan.action.kind)
	require.Equal(t, replacement.UID, plan.action.pod.UID)
	require.Equal(t, poolAdoptionKey(types.UID(early.OldPodUID), early.DrainID), plan.action.adoption)
	require.NoError(t, h.reconciler.applyResourcePoolAction(t.Context(), s, nil, capacity, plan, h.pool.Generation))
	s.pods[0] = *getFastletPod(t, h.client, replacement.Name)
	require.False(t, poolIsSurge(&s.pods[0]))
	require.Equal(t, plan.action.adoption, s.pods[0].Annotations[annotationPoolAdoption])

	h.pool.Spec.Capacity.BufferMin = 1
	plan, err = h.reconciler.planResourcePoolUpgrade(s, capacity)
	require.NoError(t, err)
	require.Equal(t, early, plan.earlyRemoval, "adoption alone does not satisfy the serving-capacity check")
	h.pool.Spec.Capacity.BufferMin = 0
	plan, err = h.reconciler.planResourcePoolUpgrade(s, capacity)
	require.NoError(t, err)
	require.Nil(t, plan.earlyRemoval)
	require.Equal(t, poolHold, plan.action.kind)
}

func TestRolloutRegressionRestoresCurrentTemplateDrainAcrossRestart(t *testing.T) {
	h := newPlannedUpgradeHarness(t, 0, 1, false)
	ctx := t.Context()
	h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 1}
	require.NoError(t, h.client.Update(ctx, h.pool))
	old := surgeTestPod("original", "a", true)
	replacement := surgeTestPod("replacement", "b", true)
	for _, pod := range []*corev1.Pod{&old, &replacement} {
		pod.Namespace, pod.UID = h.pool.Namespace, types.UID(pod.Name)
		pod.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(h.pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))}
		pod.Status.PodIP = "10.0.0.1"
	}
	old.Annotations[placement.AnnotationDraining] = poolAnnotationTrue
	old.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonPlannedUpgrade
	old.Annotations[placement.AnnotationDrainID] = "retire-a"
	adoption := poolAdoptionKey(old.UID, "retire-a")
	replacement.Annotations[annotationPoolAdoption] = adoption
	require.NoError(t, h.client.Create(ctx, &old))
	require.NoError(t, h.client.Create(ctx, &replacement))

	capacity := resourcePoolCapacity{steady: 1, target: 1}
	h.drainer.respond = resourcePoolEmptyDrainACK
	demand := poolDemand{observedAt: *h.now, observedFastlets: make(map[string]placement.FastletInfo)}
	observeHealthy := func(pod *corev1.Pod, at time.Time) {
		info := resourceAwareControllerFastlet(pod.Name, string(pod.UID), 0, fastletapi.AdmissionStateOpen, at)
		info.ResourceReceivedAt = at
		demand.observedFastlets[podIdentity(pod)] = info
	}
	observeHealthy(&replacement, *h.now)
	observeHealthy(&old, h.now.Add(-time.Second))
	snapshot := func(pods ...corev1.Pod) resourcePoolSnapshot {
		t.Helper()
		return makeResourcePoolSnapshot(h.pool, pods, &old, resourceAwareCommitmentCapacity(h.pool), demand)
	}
	nowCurrent := snapshot(old, replacement)
	noReplacement, err := h.reconciler.planResourcePoolUpgrade(snapshot(old), capacity)
	require.NoError(t, err)
	require.Equal(t, poolCancelDrain, noReplacement.action.kind, "a current drain can outlive the rollout")

	forward := nowCurrent
	forward.revision = "c"
	require.NotEqual(t, poolCancelDrain, forward.planUpgradeDrainRecovery(nil).kind)
	require.Equal(t, poolHold, nowCurrent.planUpgradeDrainRecovery(&placement.PoolEarlyRemoval{OldPodUID: string(old.UID)}).kind)

	plan, err := h.reconciler.planResourcePoolUpgrade(nowCurrent, capacity)
	require.NoError(t, err)
	require.Equal(t, poolCancelDrain, plan.action.kind)
	require.NoError(t, h.reconciler.applyResourcePoolPlan(ctx, nowCurrent, &old, capacity, plan, h.pool.Generation))
	require.Len(t, h.drainer.requests, 1)
	require.False(t, h.drainer.requests[0].Draining)
	require.Equal(t, "retire-a", h.drainer.requests[0].DrainID)
	require.Equal(t, string(old.UID), h.drainer.requests[0].FastletPodUID)

	restarted := &SandboxPoolReconciler{Client: h.client, Now: h.reconciler.Now}
	recovered := getFastletPod(t, h.client, old.Name)
	require.False(t, placement.PodDrainRequested(recovered))
	require.Contains(t, recovered.Annotations[annotationPoolRecovery], "/retire-a")
	waiting := snapshot(*recovered, replacement)
	require.Zero(t, waiting.readyTargets(), "the observation from before the ACK cannot reopen capacity")
	plan, err = restarted.planResourcePoolUpgrade(waiting, capacity)
	require.NoError(t, err)
	require.Equal(t, poolHold, plan.action.kind)
	require.Equal(t, adoption, getFastletPod(t, h.client, replacement.Name).Annotations[annotationPoolAdoption])

	demand.observedAt = h.now.Add(time.Second)
	observeHealthy(recovered, demand.observedAt)
	ready := snapshot(*recovered, replacement)
	plan, err = restarted.planResourcePoolUpgrade(ready, capacity)
	require.NoError(t, err)
	require.Equal(t, poolReleaseAdoption, plan.action.kind)
	require.NoError(t, restarted.applyResourcePoolPlan(ctx, ready, &old, capacity, plan, h.pool.Generation))
	surge := getFastletPod(t, h.client, replacement.Name)
	require.Empty(t, surge.Annotations[annotationPoolAdoption])
	require.True(t, poolIsSurge(surge))
	steady, _, _ := snapshot(*recovered, *surge).steadyProjection(restarted, nil)
	require.Equal(t, 1, steady)
}

func TestRolloutRegressionRetargetRetiresRunningSurge(t *testing.T) {
	for _, tc := range []struct {
		name, admission string
		busy            bool
	}{
		{name: "pending admission", admission: placement.SurgeAdmissionPending},
		{name: "open admission without Sandbox", admission: placement.SurgeAdmissionOpen},
		{name: "open admission with Sandbox", admission: placement.SurgeAdmissionOpen, busy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			h := newPlannedUpgradeHarness(t, 1, 1, false)
			h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 1}
			h.pool.Spec.UpgradeStrategy = &apiv1alpha2.PoolUpgradeStrategy{MaxSurge: 1}
			require.NoError(t, h.client.Update(ctx, h.pool))
			reconcile := func() {
				t.Helper()
				_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
				require.NoError(t, err)
			}
			observe := func(pod *corev1.Pod, used int) {
				t.Helper()
				info := resourceAwareControllerFastlet(pod.Name, string(pod.UID), used, fastletapi.AdmissionStateOpen, *h.now)
				info.AwaitingSurgeAdmission = placement.PodAwaitingSurgeAdmission(pod)
				info.Draining = placement.PodDrainRequested(pod)
				info.DrainRequested = info.Draining
				h.registry.RemoveIfPodUID(info.ID, info.PodUID)
				seedControllerRegistry(t, h.registry, info)
			}
			markRunning := func(pod *corev1.Pod, ip string) {
				t.Helper()
				pod.Spec.NodeName = "worker"
				require.NoError(t, h.client.Update(ctx, pod))
				pod.Status.Phase = corev1.PodRunning
				pod.Status.PodIP = ip
				pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
				require.NoError(t, h.client.Status().Update(ctx, pod))
				observe(pod, 0)
			}

			reconcile()
			a := getFastletPod(t, h.client, "old-0")
			observe(a, 0)
			surges := newTemplatePods(h.pods(t))
			require.Len(t, surges, 1)
			b := &surges[0]
			markRunning(b, "10.0.2.1")
			if tc.admission == placement.SurgeAdmissionOpen {
				reconcile()
				b = getFastletPod(t, h.client, b.Name)
			}
			require.Equal(t, tc.admission, b.Annotations[placement.AnnotationSurgeAdmission])
			require.True(t, poolIsSurge(b))
			require.Empty(t, b.Annotations[annotationPoolAdoption])
			require.Empty(t, h.drainer.requests)

			sandbox := assignedSandbox("held-by-b", b.Name, string(b.UID))
			if tc.busy {
				sandbox.Status.Runtime.State = apiv1alpha2.RuntimeReady
				require.NoError(t, h.client.Create(ctx, &sandbox))
				observe(b, 1)
			}

			matchingACK, emptyACK := false, false
			h.drainer.respond = func(request *fastletapi.SetDrainingRequest) *fastletapi.SetDrainingResponse {
				response := resourcePoolEmptyDrainACK(request)
				if request.FastletPodUID == string(b.UID) {
					if !matchingACK {
						response.DrainID = "previous-drain"
					}
					if !emptyACK {
						response.Admission.Used = 1
					}
				}
				return response
			}

			require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
			h.pool.Spec.FastletTemplate.Annotations = map[string]string{"test.fast-sandbox.io/retarget": "c"}
			require.NoError(t, h.client.Update(ctx, h.pool))
			_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
			require.ErrorContains(t, err, "returned a drain snapshot for another Pod or attempt")
			b = getFastletPod(t, h.client, b.Name)
			require.Equal(t, placement.DrainReasonPlannedUpgrade, b.Annotations[placement.AnnotationDrainReason])
			drainID := b.Annotations[placement.AnnotationDrainID]
			require.NotEmpty(t, drainID)
			require.Empty(t, b.Annotations[placement.AnnotationDrainAckedID])
			require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, a.Name)))

			reconcile()
			require.Len(t, h.pods(t), 2, "a stale ACK cannot free the surge slot")
			matchingACK = true
			reconcile()
			b = getFastletPod(t, h.client, b.Name)
			require.Equal(t, drainID, b.Annotations[placement.AnnotationDrainAckedID])
			require.Len(t, h.pods(t), 2, "a matching nonempty ACK cannot free the surge slot")

			if tc.busy {
				for range 2 {
					reconcile()
					require.Len(t, h.pods(t), 2, "B still owns a Sandbox after the drain ACK")
					require.Equal(t, b.UID, getFastletPod(t, h.client, b.Name).UID)
				}
				require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(&sandbox), &sandbox))
				require.Equal(t, apiv1alpha2.RuntimeReady, sandbox.Status.Runtime.State)
				require.Equal(t, b.UID, sandbox.Status.Placement.FastletPodUID)
				sandbox.Status.Runtime.State = apiv1alpha2.RuntimeStopped
				sandbox.Status.Placement = apiv1alpha2.PlacementStatus{}
				require.NoError(t, h.client.Status().Update(ctx, &sandbox))
				observe(b, 0)
			}

			emptyACK = true
			reconcile()
			require.True(t, apierrors.IsNotFound(h.client.Get(ctx, client.ObjectKeyFromObject(b), &corev1.Pod{})))
			require.Len(t, h.pods(t), 1, "C can only be created after B releases the surge slot")
			reconcile()
			surges = newTemplatePods(h.pods(t))
			require.Len(t, surges, 1)
			c := &surges[0]
			require.NotEqual(t, b.UID, c.UID)
			require.Equal(t, "c", c.Annotations["test.fast-sandbox.io/retarget"])
			markRunning(c, "10.0.2.2")
			reconcile()
			observe(getFastletPod(t, h.client, c.Name), 0)
			for range 5 {
				reconcile()
			}
			require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
			require.Equal(t, apiv1alpha2.PoolUpgradePhaseCompleted, h.pool.Status.Upgrade.Phase)
			remaining := h.pods(t)
			require.Len(t, remaining, 1)
			require.Equal(t, c.UID, remaining[0].UID)
		})
	}
}
