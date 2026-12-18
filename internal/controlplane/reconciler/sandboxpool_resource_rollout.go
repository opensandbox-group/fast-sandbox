package reconciler

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	orchestration "fast-sandbox/internal/controlplane/orchestrator"
	"fast-sandbox/internal/controlplane/placement"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/pkg/util/idgen"
)

const (
	poolAnnotationTrue      = "true"
	annotationPoolSurge     = "fast-sandbox.io/pool-surge"
	annotationPoolAdoption  = "fast-sandbox.io/pool-adoption"
	annotationPoolRecovery  = "fast-sandbox.io/pool-recovery"
	poolUnschedulableWindow = 30 * time.Second
	poolRecoveryWindow      = 45 * time.Second
)

type poolUnschedulableObservation struct {
	poolUID  types.UID
	revision string
	since    map[types.UID]time.Time
}

type resourcePoolSnapshot struct {
	pool                   *apiv1alpha2.SandboxPool
	pods                   []corev1.Pod
	demand                 poolDemand
	revision               string
	standard               placement.ResourceDemand
	fresh                  resourceAwareFreeBin
	healthy                map[types.UID]bool
	serving                map[types.UID]resourceAwareFreeBin
	firstAdmission         *corev1.Pod
	plannedUpgradeDrainIDs map[types.UID]string
	work                   map[string][]*apiv1alpha2.Sandbox
	publishing             map[string]int
	unknownAssignments     bool
}

func makeResourcePoolSnapshot(pool *apiv1alpha2.SandboxPool, pods []corev1.Pod, desired *corev1.Pod,
	commitment apiv1alpha2.SandboxComputeResources, demand poolDemand,
) resourcePoolSnapshot {
	requests, _ := pool.Spec.SandboxResources.RequestResources()
	s := resourcePoolSnapshot{
		pool: pool, demand: demand, revision: desired.Annotations[placement.AnnotationPodTemplateHash],
		standard: placement.ResourceDemand{CPU: requests.CPU, Memory: requests.Memory},
		fresh: resourceAwareFreeBin{slots: getFastletCapacity(pool), resources: placement.ResourceDemand{
			CPU: commitment.CPU, Memory: commitment.Memory,
		}},
		healthy: make(map[types.UID]bool),
		serving: make(map[types.UID]resourceAwareFreeBin),
	}
	for _, pod := range pods {
		if !metav1.IsControlledBy(&pod, pool) || pod.DeletionTimestamp != nil {
			continue
		}
		s.pods = append(s.pods, pod)
		if placement.PodDrainRequested(&pod) {
			drainID := pod.Annotations[placement.AnnotationDrainID]
			if pod.Annotations[placement.AnnotationDrainReason] == placement.DrainReasonPlannedUpgrade && drainID != "" {
				if s.plannedUpgradeDrainIDs == nil {
					s.plannedUpgradeDrainIDs = make(map[types.UID]string)
				}
				s.plannedUpgradeDrainIDs[pod.UID] = drainID
			}
			continue
		}
		s.observeFastlet(&pod)
	}
	slices.SortFunc(s.pods, func(a, b corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	s.work, s.unknownAssignments = poolPodAssignments(pool.Name, demand.sandboxes)
	s.publishing = publishingCheckpointsByPod(demand.sandboxes, pool.Name)
	return s
}

func (s *resourcePoolSnapshot) observeFastlet(pod *corev1.Pod) {
	info, ok := s.demand.observedFastlets[podIdentity(pod)]
	if !ok || !s.compatibleFastlet(info) || info.LastHeartbeat.Before(poolRecoveryStarted(pod)) {
		return
	}
	if _, blocked := s.demand.blockedNodes[info.NodeName]; blocked {
		return
	}
	if placement.PodAwaitingSurgeAdmission(pod) {
		if s.firstAdmission == nil && s.canOpenSurgeAdmission(pod, info) {
			candidate := *pod
			s.firstAdmission = &candidate
		}
		return
	}
	view := placement.ResourceSchedulability(info, s.demand.observedAt, placement.DefaultObservationStaleAfter)
	if placement.ResourceAdmissionHealthy(info, s.demand.observedAt, placement.DefaultObservationStaleAfter) {
		s.healthy[pod.UID] = true
	}
	if view.Schedulable {
		s.serving[pod.UID] = resourceAwareFreeBin{slots: view.FreeSlots, resources: view.FreeResources}
	}
}

func (s resourcePoolSnapshot) canOpenSurgeAdmission(pod *corev1.Pod, info placement.FastletInfo) bool {
	if !poolIsSurge(pod) || !fastletPodTemplateCurrent(pod, s.revision) ||
		pod.Status.Phase != corev1.PodRunning || !podConditionTrue(pod.Status.Conditions, corev1.PodReady) {
		return false
	}
	info.AwaitingSurgeAdmission = false
	return placement.ResourceAdmissionHealthy(info, s.demand.observedAt, placement.DefaultObservationStaleAfter)
}

func poolPodAssignments(poolName string, sandboxes []apiv1alpha2.Sandbox) (map[string][]*apiv1alpha2.Sandbox, bool) {
	work := make(map[string][]*apiv1alpha2.Sandbox)
	unknown := false
	for i := range sandboxes {
		sandbox := &sandboxes[i]
		if sandbox.Spec.PoolRef != poolName || terminalRuntimeFailureRecorded(sandbox) {
			continue
		}
		projected := sandbox.Status.Placement
		var projectedKey string
		if projected.FastletName != "" && projected.FastletPodUID != "" {
			projectedKey = projected.FastletName + "/" + string(projected.FastletPodUID)
			work[projectedKey] = append(work[projectedKey], sandbox)
		}
		envelope, err := assignment.AssignmentFromAnnotation(sandbox)
		if err != nil {
			unknown = true
			continue
		}
		if envelope != nil {
			key := envelope.FastletName + "/" + envelope.FastletPodUID
			if key != projectedKey {
				work[key] = append(work[key], sandbox)
			}
		}
	}
	return work, unknown
}

func (s resourcePoolSnapshot) canServeWithout(pod *corev1.Pod) bool {
	healthy := false
	var bins []resourceAwareFreeBin
	for i := range s.pods {
		p := &s.pods[i]
		if pod != nil && p.UID == pod.UID {
			continue
		}
		healthy = healthy || s.healthy[p.UID]
		if bin, ok := s.serving[p.UID]; ok {
			bins = append(bins, bin)
		}
	}
	needed, ok := additionalFastletsForDemands(s.demand.pendingDemands, s.pool.Spec.Capacity.BufferMin, s.standard, bins, s.fresh)
	return healthy && ok && needed == 0
}

func (s resourcePoolSnapshot) podOccupied(pod *corev1.Pod) bool {
	identity := podIdentity(pod)
	return len(s.work[identity]) != 0 || s.publishing[identity] != 0
}

func (s resourcePoolSnapshot) empty(pod *corev1.Pod) bool {
	info, ok := s.demand.observedFastlets[podIdentity(pod)]
	return pod.Status.Phase == corev1.PodRunning && pod.Status.PodIP != "" && !s.unknownAssignments && !s.podOccupied(pod) && ok &&
		fastletResourceObservationFresh(info, s.demand.observedAt) && info.SchedulingUsed() == 0
}

func (s resourcePoolSnapshot) readyTargets() int32 {
	var ready int32
	for i := range s.pods {
		p := &s.pods[i]
		if s.healthy[p.UID] && fastletPodTemplateCurrent(p, s.revision) {
			ready++
		}
	}
	return ready
}

func (s resourcePoolSnapshot) rolloutInProgress(early *placement.PoolEarlyRemoval) bool {
	return early != nil || slices.ContainsFunc(s.pods, func(pod corev1.Pod) bool {
		return !fastletPodTemplateCurrent(&pod, s.revision)
	})
}

func poolIsSurge(pod *corev1.Pod) bool {
	return pod.Annotations[annotationPoolSurge] == poolAnnotationTrue
}

func poolAdoptionKey(uid types.UID, drainID string) string {
	return string(uid) + "/" + drainID
}

func (s resourcePoolSnapshot) steadyProjection(r *SandboxPoolReconciler, early *placement.PoolEarlyRemoval) (int, []resourceAwareFreeBin, bool) {
	replaced := make(map[types.UID]bool)
	for _, pod := range s.pods {
		if prior, _, ok := strings.Cut(pod.Annotations[annotationPoolAdoption], "/"); ok {
			replaced[types.UID(prior)] = true
		}
	}
	var count int
	var bins []resourceAwareFreeBin
	for i := range s.pods {
		pod := &s.pods[i]
		if poolIsSurge(pod) || replaced[pod.UID] || pod.Annotations[placement.AnnotationDrainReason] == placement.DrainReasonScaleDown {
			continue
		}
		count++
		if bin, ok := s.serving[pod.UID]; ok {
			bins = append(bins, bin)
		} else if recovering, ok := s.recoveringBin(pod); ok && poolRecoveryPending(pod, s.demand.observedAt) {
			bins = append(bins, recovering)
		} else if s.expectStartingCapacity(r, pod) {
			bins = append(bins, s.fresh)
		}
	}
	earlyCredited := false
	if early != nil && !replaced[types.UID(early.OldPodUID)] &&
		!slices.ContainsFunc(s.pods, func(p corev1.Pod) bool {
			return string(p.UID) == early.OldPodUID && !poolIsSurge(&p) && p.Annotations[placement.AnnotationDrainReason] != placement.DrainReasonScaleDown
		}) {
		count++
		// An existing surge can occupy the reserved steady slot once it is ready.
		bins = append(bins, s.fresh)
		earlyCredited = true
	}
	return count, bins, earlyCredited
}

func (s resourcePoolSnapshot) expectStartingCapacity(r *SandboxPoolReconciler, pod *corev1.Pod) bool {
	if !fastletPodTemplateCurrent(pod, s.revision) || placement.PodDrainRequested(pod) ||
		!r.podWithinStartupGrace(pod, s.demand.observedAt) {
		return false
	}
	if _, blocked := s.demand.blockedNodes[pod.Spec.NodeName]; blocked {
		return false
	}
	identity := podIdentity(pod)
	info := s.demand.observedFastlets[identity]
	if !s.compatibleFastlet(info) || info.Draining || info.DrainRequested || info.SchedulingUsed() > 0 ||
		s.podOccupied(pod) || s.demand.observedAt.Before(info.RejectedUntil) {
		return false
	}
	admission := info.Admission.Resources
	if admission != nil && admission.State == fastletapi.AdmissionStateBlocked {
		return false
	}
	// A probe can arrive before the Pod becomes Ready. Keep its existing
	// creation credit while readiness converges, without crediting serving capacity.
	return info.LastHeartbeat.IsZero() || !info.PodReady || !info.RuntimeReady || !info.InfraReady || admission == nil
}

func poolRecoveryPending(pod *corev1.Pod, now time.Time) bool {
	at := poolRecoveryStarted(pod)
	return !at.IsZero() && now.Sub(at) < poolRecoveryWindow && !placement.PodDrainRequested(pod)
}

func poolRecoveryStarted(pod *corev1.Pod) time.Time {
	value, _, _ := strings.Cut(pod.Annotations[annotationPoolRecovery], "/")
	at, _ := time.Parse(time.RFC3339Nano, value)
	return at
}

func (s resourcePoolSnapshot) compatibleFastlet(info placement.FastletInfo) bool {
	return (info.RuntimeName == "" || info.RuntimeName == s.pool.Spec.Runtime) &&
		(info.ResourceProfileHash == "" || info.ResourceProfileHash == s.pool.Spec.SandboxResources.Hash())
}

func (s resourcePoolSnapshot) recoveringBin(pod *corev1.Pod) (resourceAwareFreeBin, bool) {
	info, exists := s.demand.observedFastlets[podIdentity(pod)]
	if !exists || !s.compatibleFastlet(info) || !fastletResourceObservationFresh(info, s.demand.observedAt) {
		return resourceAwareFreeBin{}, false
	}
	if _, blocked := s.demand.blockedNodes[info.NodeName]; blocked {
		return resourceAwareFreeBin{}, false
	}
	info.DrainRequested, info.Draining, info.PodReady = false, false, true
	view := placement.ResourceSchedulability(info, s.demand.observedAt, placement.DefaultObservationStaleAfter)
	return resourceAwareFreeBin{slots: view.FreeSlots, resources: view.FreeResources},
		placement.ResourceAdmissionHealthy(info, s.demand.observedAt, placement.DefaultObservationStaleAfter)
}

func (s resourcePoolSnapshot) freeSlots(bins []resourceAwareFreeBin) int32 {
	var free int32
	for _, bin := range bins {
		if resourceDemandFits(s.standard, bin) {
			free += int32(min(int64(bin.slots), bin.resources.CPU.MilliValue()/s.standard.CPU.MilliValue(),
				bin.resources.Memory.Value()/s.standard.Memory.Value()))
		}
	}
	return free
}

func (s resourcePoolSnapshot) canDeleteObsoleteFastlet(pod *corev1.Pod) bool {
	identity := podIdentity(pod)
	if fastletPodTemplateCurrent(pod, s.revision) || pod.Annotations[placement.AnnotationSurgeAdmission] == placement.SurgeAdmissionOpen ||
		s.unknownAssignments || s.podOccupied(pod) || s.isActiveRetirementReplacement(pod) {
		return false
	}
	if fencedSurgeCrashLoop(pod) {
		return !fastletWorkObserved(s.demand.observedFastlets[identity])
	}
	if pod.Status.Phase != corev1.PodPending {
		return false
	}
	if pod.Spec.NodeName == "" {
		return pod.Status.PodIP == ""
	}
	return poolIsSurge(pod) && fastletImagePullFailedBeforeStart(pod) && !fastletRuntimeObserved(s.demand.observedFastlets[identity])
}

func fencedSurgeCrashLoop(pod *corev1.Pod) bool {
	if !poolIsSurge(pod) || pod.Annotations[annotationPoolAdoption] != "" || !placement.PodAwaitingSurgeAdmission(pod) || pod.Spec.NodeName == "" {
		return false
	}
	status := fastletContainerStatus(pod)
	return status != nil && !status.Ready && status.State.Waiting != nil && status.State.Waiting.Reason == "CrashLoopBackOff"
}

func fastletImagePullFailedBeforeStart(pod *corev1.Pod) bool {
	status := fastletContainerStatus(pod)
	if status == nil || podConditionTrue(pod.Status.Conditions, corev1.PodReady) {
		return false
	}
	waiting := status.State.Waiting
	return waiting != nil && (waiting.Reason == "ErrImagePull" || waiting.Reason == "ImagePullBackOff") &&
		!status.Ready && (status.Started == nil || !*status.Started) && status.ContainerID == "" && status.RestartCount == 0 &&
		status.State.Running == nil && status.State.Terminated == nil && status.LastTerminationState == (corev1.ContainerState{})
}

func fastletContainerStatus(pod *corev1.Pod) *corev1.ContainerStatus {
	if len(pod.Spec.Containers) == 0 {
		return nil
	}
	// The Pool controller configures the first container as the runtime owner.
	for i := range pod.Status.ContainerStatuses {
		if pod.Status.ContainerStatuses[i].Name == pod.Spec.Containers[0].Name {
			return &pod.Status.ContainerStatuses[i]
		}
	}
	return nil
}

func fastletRuntimeObserved(info placement.FastletInfo) bool {
	return info.PodReady || info.RuntimeReady || !info.LastHeartbeat.IsZero() || !info.ResourceReceivedAt.IsZero() ||
		fastletWorkObserved(info)
}

func fastletWorkObserved(info placement.FastletInfo) bool {
	return info.SchedulingUsed() != 0 || len(info.SandboxStatuses) != 0
}

func (s resourcePoolSnapshot) orderedCandidates() []*corev1.Pod {
	result := make([]*corev1.Pod, 0, len(s.pods))
	for i := range s.pods {
		result = append(result, &s.pods[i])
	}
	sort.SliceStable(result, func(i, j int) bool {
		a, b := result[i], result[j]
		aID, bID := podIdentity(a), podIdentity(b)
		at, aBound := expectedPoolPodExpiry(s.work[aID])
		bt, bBound := expectedPoolPodExpiry(s.work[bID])
		if aBound != bBound {
			return aBound
		}
		if !at.Equal(bt) {
			return at.Before(bt)
		}
		if len(s.work[aID]) != len(s.work[bID]) {
			return len(s.work[aID]) < len(s.work[bID])
		}
		return s.publishing[aID] < s.publishing[bID]
	})
	return result
}

// scaleDownCandidates orders retirement candidates: Fastlets on a node-wide
// fenced node (host memory pressure or a cordon, see demand.blockedNodes)
// come first, so lowering poolMax empties a node under maintenance before any
// healthy sibling. Within each group the existing expiry/work order is kept.
func (s resourcePoolSnapshot) scaleDownCandidates() []*corev1.Pod {
	ordered := s.orderedCandidates()
	fenced := make([]*corev1.Pod, 0, len(ordered))
	healthy := make([]*corev1.Pod, 0, len(ordered))
	for _, pod := range ordered {
		if pod.Spec.NodeName != "" {
			if _, blocked := s.demand.blockedNodes[pod.Spec.NodeName]; blocked {
				fenced = append(fenced, pod)
				continue
			}
		}
		healthy = append(healthy, pod)
	}
	return append(fenced, healthy...)
}

func expectedPoolPodExpiry(work []*apiv1alpha2.Sandbox) (time.Time, bool) {
	var end time.Time
	for _, sandbox := range work {
		if sandbox.Spec.ExpireTime == nil {
			return time.Time{}, false
		}
		if sandbox.Spec.ExpireTime.After(end) {
			end = sandbox.Spec.ExpireTime.Time
		}
	}
	return end, true
}

type resourcePoolCapacity struct {
	target            int
	requested         int
	steady            int
	drain             []*corev1.Pod
	steadyBins        []resourceAwareFreeBin
	hasSteadyBins     bool
	earlySlotCredited bool
}

func (s resourcePoolSnapshot) planCapacity(r *SandboxPoolReconciler, early *placement.PoolEarlyRemoval) resourcePoolCapacity {
	steady, bins, earlyCredited := s.steadyProjection(r, early)
	floor, ceiling := int(s.pool.Spec.Capacity.PoolMin), int(s.pool.Spec.Capacity.PoolMax)
	lower := s.pool.Spec.Capacity.BufferMin
	upper := max(lower, s.pool.Spec.Capacity.BufferMax)
	mid := lower + (upper-lower)/2
	uncovered, remaining, packable := packFastletDemands(s.demand.pendingDemands, 0, s.standard, bins, s.fresh)
	p := resourcePoolCapacity{
		target: max(steady, floor), steady: steady,
		steadyBins: bins, hasSteadyBins: true, earlySlotCredited: earlyCredited,
	}
	if packable {
		buffer := s.freeSlots(remaining)
		switch {
		case uncovered > 0 || buffer < lower:
			bufferTarget := lower
			if buffer < lower {
				bufferTarget = mid
			}
			needed, ok := additionalFastletsForDemands(s.demand.pendingDemands, bufferTarget, s.standard, bins, s.fresh)
			if ok {
				p.target = max(floor, steady+int(needed))
			}
		case buffer > upper:
			p.drain = s.ordinaryCandidates(floor, steady, buffer, mid)
			p.target = max(floor, steady-len(p.drain))
		}
	}
	if s.rolloutInProgress(early) {
		p.target = max(p.target, s.targetTemplateDemandFloor())
	}
	p.requested = p.target
	if ceiling > 0 {
		p.target = min(ceiling, p.target)
	}
	p.drain = p.drain[:min(len(p.drain), max(0, steady-p.target))]
	return p
}

func (s resourcePoolSnapshot) targetForSteadyBins(steady int, bins []resourceAwareFreeBin, early *placement.PoolEarlyRemoval) int {
	floor, ceiling := int(s.pool.Spec.Capacity.PoolMin), int(s.pool.Spec.Capacity.PoolMax)
	lower := s.pool.Spec.Capacity.BufferMin
	upper := max(lower, s.pool.Spec.Capacity.BufferMax)
	mid := lower + (upper-lower)/2
	target := max(steady, floor)
	if uncovered, remaining, packable := packFastletDemands(s.demand.pendingDemands, 0, s.standard, bins, s.fresh); packable {
		buffer := s.freeSlots(remaining)
		if uncovered > 0 || buffer < lower {
			bufferTarget := lower
			if buffer < lower {
				bufferTarget = mid
			}
			if needed, ok := additionalFastletsForDemands(s.demand.pendingDemands, bufferTarget, s.standard, bins, s.fresh); ok {
				target = max(floor, steady+int(needed))
			}
		}
	}
	if s.rolloutInProgress(early) {
		target = max(target, s.targetTemplateDemandFloor())
	}
	if ceiling > 0 {
		target = min(ceiling, target)
	}
	return target
}

func (s resourcePoolSnapshot) targetTemplateDemandFloor() int {
	demand := slices.Clone(s.demand.pendingDemands)
	targetPods := make(map[string]bool)
	for i := range s.pods {
		pod := &s.pods[i]
		if fastletPodTemplateCurrent(pod, s.revision) {
			targetPods[podIdentity(pod)] = true
		}
	}
	for i := range s.demand.sandboxes {
		sandbox := &s.demand.sandboxes[i]
		if sandbox.Spec.PoolRef != s.pool.Name || sandbox.DeletionTimestamp != nil {
			continue
		}
		state := sandbox.Status.Runtime.State
		if state != apiv1alpha2.RuntimeReady && state != apiv1alpha2.RuntimeCreating &&
			(state != apiv1alpha2.RuntimeResuming || sandboxNeedsResourceCapacity(sandbox, s.demand.observedFastlets, s.demand.observedAt)) {
			continue
		}
		projected := sandbox.Status.Placement
		identity := projected.FastletName + "/" + string(projected.FastletPodUID)
		if envelope, err := assignment.AssignmentFromAnnotation(sandbox); err == nil && envelope != nil {
			identity = envelope.FastletName + "/" + envelope.FastletPodUID
		}
		if !targetPods[identity] {
			continue
		}
		_, admitted, err := orchestration.ResolveSandboxResources(s.pool, sandbox)
		if err == nil {
			demand = append(demand, admitted)
		}
	}
	needed, _ := additionalFastletsForDemands(demand, s.pool.Spec.Capacity.BufferMin, s.standard, nil, s.fresh)
	return int(needed)
}

func (s resourcePoolSnapshot) ordinaryCandidates(floor, steady int, buffer, midpoint int32) []*corev1.Pod {
	var chosen []*corev1.Pod
	excluded := make(map[types.UID]bool)
	for _, pod := range s.scaleDownCandidates() {
		if steady-len(chosen) <= floor || buffer <= midpoint {
			break
		}
		bin, serves := s.serving[pod.UID]
		if !serves || poolIsSurge(pod) || s.unknownAssignments || s.isActiveRetirementReplacement(pod) {
			continue
		}
		delta := s.freeSlots([]resourceAwareFreeBin{bin})
		if buffer-delta < s.pool.Spec.Capacity.BufferMin || delta > 2*(buffer-midpoint) {
			continue
		}
		excluded[pod.UID] = true
		var bins []resourceAwareFreeBin
		for i := range s.pods {
			p := &s.pods[i]
			if item, ok := s.serving[p.UID]; ok && !excluded[p.UID] {
				bins = append(bins, item)
			}
		}
		needed, ok := additionalFastletsForDemands(s.demand.pendingDemands, s.pool.Spec.Capacity.BufferMin, s.standard, bins, s.fresh)
		if !ok || needed != 0 || len(bins) == 0 && floor > 0 {
			delete(excluded, pod.UID)
			continue
		}
		chosen = append(chosen, pod)
		buffer -= delta
	}
	return chosen
}

type poolActionKind int

const (
	poolHold poolActionKind = iota
	poolCreate
	poolStartDrain
	poolCancelDrain
	poolAdoptSurge
	poolDeleteObsoleteFastlet
	poolAdvanceDrain
	poolReleaseAdoption
	poolOpenSurgeAdmission
)

type resourcePoolAction struct {
	kind        poolActionKind
	pod         *corev1.Pod
	count       int
	surge       bool
	drainID     string
	reason      string
	adoption    string
	switchDrain bool
	drainBatch  []*corev1.Pod
}

type resourcePoolPlan struct {
	status            *apiv1alpha2.PoolUpgradeStatus
	earlyRemoval      *placement.PoolEarlyRemoval
	action            resourcePoolAction
	independentCreate resourcePoolAction
	advance           []*corev1.Pod
}

func poolSurgeLimit(pool *apiv1alpha2.SandboxPool) int {
	if strategy := pool.Spec.UpgradeStrategy; strategy != nil {
		return max(1, int(strategy.MaxSurge))
	}
	return 1
}

func (s resourcePoolSnapshot) usableSurge() *corev1.Pod {
	for i := range s.pods {
		pod := &s.pods[i]
		if s.healthy[pod.UID] && poolIsSurge(pod) && fastletPodTemplateCurrent(pod, s.revision) {
			return pod
		}
	}
	return nil
}

func (s resourcePoolSnapshot) usableUnadoptedSteady() *corev1.Pod {
	for i := range s.pods {
		pod := &s.pods[i]
		if s.healthy[pod.UID] && !poolIsSurge(pod) && fastletPodTemplateCurrent(pod, s.revision) &&
			pod.Annotations[annotationPoolAdoption] == "" {
			return pod
		}
	}
	return nil
}

func (s resourcePoolSnapshot) oldAdmissionOpen() bool {
	return slices.ContainsFunc(s.pods, func(p corev1.Pod) bool {
		return !fastletPodTemplateCurrent(&p, s.revision) && !placement.PodDrainRequested(&p)
	})
}

func (s resourcePoolSnapshot) unschedulableTargets() (blocked []*corev1.Pod, allBlocked bool) {
	allBlocked = true
	for i := range s.pods {
		pod := &s.pods[i]
		if !fastletPodTemplateCurrent(pod, s.revision) || placement.PodDrainRequested(pod) || pod.Status.Phase != corev1.PodPending {
			continue
		}
		if pod.Spec.NodeName != "" {
			allBlocked = false
			continue
		}
		unschedulable := slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
			return c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason == corev1.PodReasonUnschedulable
		})
		if !unschedulable {
			allBlocked = false
			continue
		}
		blocked = append(blocked, pod)
	}
	return blocked, allBlocked && len(blocked) != 0
}

func (r *SandboxPoolReconciler) poolBlockedFor(s resourcePoolSnapshot, blocked []*corev1.Pod) time.Duration {
	key := client.ObjectKeyFromObject(s.pool)
	r.unschedulableMu.Lock()
	defer r.unschedulableMu.Unlock()
	if len(blocked) == 0 {
		delete(r.unschedulablePools, key)
		return 0
	}
	previous := r.unschedulablePools[key]
	if previous.poolUID != s.pool.UID || previous.revision != s.revision {
		previous = poolUnschedulableObservation{}
	}
	current := poolUnschedulableObservation{poolUID: s.pool.UID, revision: s.revision, since: make(map[types.UID]time.Time, len(blocked))}
	var latest time.Time
	for _, pod := range blocked {
		since, exists := previous.since[pod.UID]
		if !exists {
			since = s.demand.observedAt
		}
		current.since[pod.UID] = since
		if latest.Before(since) {
			latest = since
		}
	}
	if r.unschedulablePools == nil {
		r.unschedulablePools = make(map[types.NamespacedName]poolUnschedulableObservation)
	}
	r.unschedulablePools[key] = current
	return s.demand.observedAt.Sub(latest)
}

func (r *SandboxPoolReconciler) clearPoolSchedulingObservation(key types.NamespacedName) {
	r.unschedulableMu.Lock()
	defer r.unschedulableMu.Unlock()
	delete(r.unschedulablePools, key)
}

func samePoolSchedulingConstraints(old, next *corev1.Pod) bool {
	a, b := old.Spec, next.Spec
	return a.SchedulerName == b.SchedulerName && a.PriorityClassName == b.PriorityClassName &&
		reflect.DeepEqual(a.RuntimeClassName, b.RuntimeClassName) && reflect.DeepEqual(a.NodeSelector, b.NodeSelector) &&
		reflect.DeepEqual(a.Affinity, b.Affinity) && reflect.DeepEqual(a.Tolerations, b.Tolerations) &&
		reflect.DeepEqual(a.TopologySpreadConstraints, b.TopologySpreadConstraints)
}

func matchesBlockedScheduling(pod *corev1.Pod, blocked []*corev1.Pod) bool {
	return slices.ContainsFunc(blocked, func(p *corev1.Pod) bool { return samePoolSchedulingConstraints(pod, p) })
}

func (s resourcePoolSnapshot) earlyCandidate(blocked []*corev1.Pod) *corev1.Pod {
	for _, pod := range s.orderedCandidates() {
		if fastletPodTemplateCurrent(pod, s.revision) || s.isActiveRetirementReplacement(pod) || !s.empty(pod) || !s.canServeWithout(pod) {
			continue
		}
		if matchesBlockedScheduling(pod, blocked) {
			return pod
		}
	}
	return nil
}

func (s resourcePoolSnapshot) earlyDrainCandidate(blocked []*corev1.Pod) *corev1.Pod {
	if s.unknownAssignments {
		return nil
	}
	for _, pod := range s.orderedCandidates() {
		if fastletPodTemplateCurrent(pod, s.revision) || placement.PodDrainRequested(pod) ||
			pod.Status.Phase != corev1.PodRunning || pod.Status.PodIP == "" || s.isActiveRetirementReplacement(pod) {
			continue
		}
		info, ok := s.demand.observedFastlets[podIdentity(pod)]
		if !ok || !fastletResourceObservationFresh(info, s.demand.observedAt) {
			continue
		}
		if recoveryAt := poolRecoveryStarted(pod); !recoveryAt.IsZero() && !info.LastHeartbeat.After(recoveryAt) {
			continue
		}
		if !s.canServeWithout(pod) || !matchesBlockedScheduling(pod, blocked) {
			continue
		}
		return pod
	}
	return nil
}

func (s resourcePoolSnapshot) matchingBlockedDrain(blocked []*corev1.Pod) *corev1.Pod {
	for _, pod := range s.orderedCandidates() {
		if fastletPodTemplateCurrent(pod, s.revision) || !placement.PodDrainRequested(pod) ||
			s.isActiveRetirementReplacement(pod) || s.empty(pod) || !s.canServeWithout(pod) {
			continue
		}
		if matchesBlockedScheduling(pod, blocked) {
			return pod
		}
	}
	return nil
}

func clonePoolEarlyRemoval(early *placement.PoolEarlyRemoval) *placement.PoolEarlyRemoval {
	if early == nil {
		return nil
	}
	copied := *early
	return &copied
}

func (s resourcePoolSnapshot) upgradeCounts() (updated, ready, outdated, surge int32) {
	for i := range s.pods {
		pod := &s.pods[i]
		if poolIsSurge(pod) {
			surge++
		}
		if fastletPodTemplateCurrent(pod, s.revision) {
			updated++
			if s.healthy[pod.UID] {
				ready++
			}
		} else {
			outdated++
		}
	}
	return updated, ready, outdated, surge
}

func (s resourcePoolSnapshot) buildUpgradeStatus(
	previous *apiv1alpha2.PoolUpgradeStatus,
	now time.Time,
	desired int32,
	phase apiv1alpha2.PoolUpgradePhase,
	message string,
) *apiv1alpha2.PoolUpgradeStatus {
	updated, ready, outdated, surge := s.upgradeCounts()
	timestamp := s.demand.observedAt
	if timestamp.IsZero() {
		timestamp = now
	}
	observedAt := metav1.NewTime(timestamp.UTC().Truncate(time.Second))
	startedAt := &observedAt
	if previous != nil && previous.StartedAt != nil && previous.TargetRevision == s.revision &&
		(previous.Phase != apiv1alpha2.PoolUpgradePhaseCompleted || phase == apiv1alpha2.PoolUpgradePhaseCompleted) {
		startedAt = previous.StartedAt.DeepCopy()
	}
	transitionedAt := &observedAt
	if previous != nil && previous.LastTransitionTime != nil &&
		previous.TargetRevision == s.revision && previous.Phase == phase {
		transitionedAt = previous.LastTransitionTime.DeepCopy()
	}
	return &apiv1alpha2.PoolUpgradeStatus{
		TargetRevision:     s.revision,
		Phase:              phase,
		Desired:            desired,
		Updated:            updated,
		Ready:              ready,
		Outdated:           outdated,
		Surge:              surge,
		Message:            message,
		StartedAt:          startedAt,
		LastTransitionTime: transitionedAt,
	}
}

func (s resourcePoolSnapshot) earlyRemovalReplacement(early *placement.PoolEarlyRemoval) *corev1.Pod {
	if pod := s.usableSurge(); pod != nil {
		return pod
	}
	if s.readyTargets() > early.ReadyTargetPodsBefore {
		return s.usableUnadoptedSteady()
	}
	return nil
}

func (s resourcePoolSnapshot) recoverEarlyRemoval(early *placement.PoolEarlyRemoval) (resourcePoolAction, bool) {
	for i := range s.pods {
		pod := &s.pods[i]
		if string(pod.UID) != early.OldPodUID {
			continue
		}
		if _, canceledID, _ := strings.Cut(pod.Annotations[annotationPoolRecovery], "/"); canceledID == early.DrainID &&
			!placement.PodDrainRequested(pod) && !poolRecoveryStarted(pod).IsZero() {
			// Acknowledged cancellation preserves the original steady position.
			// Capacity still needs a fresh heartbeat before it serves.
			return resourcePoolAction{}, s.healthy[pod.UID] || !poolRecoveryPending(pod, s.demand.observedAt)
		}
		if early.TargetRevision != s.revision || s.isActiveRetirementReplacement(pod) || !s.canServeWithout(pod) {
			if placement.PodDrainRequested(pod) {
				return resourcePoolAction{kind: poolCancelDrain, pod: pod}, false
			}
			return resourcePoolAction{}, true
		}
		if pod.Annotations[placement.AnnotationDrainID] != early.DrainID ||
			pod.Annotations[placement.AnnotationDrainReason] != placement.DrainReasonPlannedUpgrade {
			if !s.empty(pod) {
				return resourcePoolAction{}, !placement.PodDrainRequested(pod)
			}
			return resourcePoolAction{kind: poolStartDrain, pod: pod, drainID: early.DrainID, reason: placement.DrainReasonPlannedUpgrade}, false
		}
		return resourcePoolAction{kind: poolAdvanceDrain, pod: pod}, false
	}
	if !s.canServeWithout(nil) {
		return resourcePoolAction{}, false
	}
	// The recorded adoption proves which Pod filled the slot even if other target Fastlets left.
	key := poolAdoptionKey(types.UID(early.OldPodUID), early.DrainID)
	claim := s.adoptionOwner(key)
	if claim != nil && fastletPodTemplateCurrent(claim, s.revision) {
		if s.healthy[claim.UID] {
			return resourcePoolAction{}, true
		}
		// A missing or stale observation cannot justify transferring a live claim.
		info := s.demand.observedFastlets[podIdentity(claim)]
		status := info.Admission.Resources
		if status == nil || status.Version != "v2" || status.State != fastletapi.AdmissionStateBlocked ||
			!fastletResourceObservationFresh(info, s.demand.observedAt) {
			return resourcePoolAction{}, false
		}
	}
	if replacement := s.earlyRemovalReplacement(early); replacement != nil {
		if claim != nil {
			// Keep the Pool reservation while handing off the durable adoption.
			return resourcePoolAction{kind: poolReleaseAdoption, pod: claim}, false
		}
		return resourcePoolAction{kind: poolAdoptSurge, pod: replacement, adoption: key}, false
	}
	return resourcePoolAction{}, false
}

func (r *SandboxPoolReconciler) planResourcePoolUpgrade(s resourcePoolSnapshot, capacityPlan resourcePoolCapacity) (resourcePoolPlan, error) {
	parsedEarly, hasEarly, err := placement.PoolEarlyRemovalFromAnnotation(s.pool)
	if err != nil {
		return resourcePoolPlan{}, err
	}
	var early *placement.PoolEarlyRemoval
	if hasEarly {
		early = &parsedEarly
	}
	now := r.now()
	desired := int32(capacityPlan.target)
	previous := s.pool.Status.Upgrade
	active := s.rolloutInProgress(early)
	blocked, allBlocked := s.unschedulableTargets()
	blockedFor := r.poolBlockedFor(s, blocked)
	var blockedPod string
	var blockedTargets []*corev1.Pod
	if allBlocked && blockedFor >= poolUnschedulableWindow {
		blockedPod = blocked[0].Name
		blockedTargets = blocked
	}
	recovery := s.planUpgradeDrainRecovery(early)
	if recovery.kind == poolHold {
		recovery = s.planRetirementReplacementRecovery()
	}
	if recovery.kind == poolHold {
		recovery = s.planUnadoptedUpgradeDrainRecovery(early, blockedTargets)
	}
	if !active && recovery.kind == poolHold {
		var status *apiv1alpha2.PoolUpgradeStatus
		if previous != nil {
			completed := previous.TargetRevision == s.revision && previous.Phase == apiv1alpha2.PoolUpgradePhaseCompleted
			switch {
			case completed || s.readyTargets() >= desired:
				status = s.buildUpgradeStatus(previous, now, desired, apiv1alpha2.PoolUpgradePhaseCompleted, "")
			case blockedPod != "" && len(s.pods) >= capacityPlan.target:
				status = s.buildUpgradeStatus(previous, now, desired, apiv1alpha2.PoolUpgradePhaseBlocked,
					fmt.Sprintf("Replacement Fastlet %s is still unschedulable", blockedPod))
			default:
				status = s.buildUpgradeStatus(previous, now, desired, apiv1alpha2.PoolUpgradePhaseRollingOut, "Waiting for replacement Fastlet readiness")
			}
		}
		return resourcePoolPlan{status: status}, nil
	}
	plan := resourcePoolPlan{
		status:       s.buildUpgradeStatus(previous, now, desired, apiv1alpha2.PoolUpgradePhaseRollingOut, "Replacing outdated Fastlets"),
		earlyRemoval: clonePoolEarlyRemoval(early),
	}
	if recovery.kind != poolHold {
		plan.action = recovery
		plan.status = s.buildUpgradeStatus(previous, now, desired, apiv1alpha2.PoolUpgradePhaseRollingOut,
			fmt.Sprintf("Recovering admission at Fastlet %s", recovery.pod.Name))
		return plan, nil
	}
	for i := range s.pods {
		pod := &s.pods[i]
		if s.canDeleteObsoleteFastlet(pod) {
			plan.action = resourcePoolAction{kind: poolDeleteObsoleteFastlet, pod: pod}
			plan.status = s.buildUpgradeStatus(previous, now, desired, apiv1alpha2.PoolUpgradePhaseRollingOut,
				fmt.Sprintf("Removing outdated Fastlet %s before admission", pod.Name))
			return plan, nil
		}
	}
	if early != nil {
		s.planExistingEarlyRemoval(&plan, previous, now, desired, early, blockedPod)
		return plan, nil
	}
	waitingForEarlierDrain := s.planReadyRetirements(capacityPlan, &plan)
	if plan.action.kind != poolHold {
		return plan, nil
	}
	if len(plan.advance) == 0 && blockedPod != "" && s.firstAdmission == nil {
		err := s.planBlockedUpgrade(&plan, previous, now, desired, blocked)
		return plan, err
	}
	if s.onlyOldDrainsRemain(desired) {
		plan.status = s.buildUpgradeStatus(previous, now, desired, apiv1alpha2.PoolUpgradePhaseDraining, "Waiting for outdated Fastlets to finish draining")
	} else if len(plan.advance) == 0 {
		message := "Waiting for replacement Fastlet readiness"
		if waitingForEarlierDrain {
			message = "Waiting for an earlier Fastlet drain to finish before retiring its replacement"
		}
		plan.status = s.buildUpgradeStatus(previous, now, desired, apiv1alpha2.PoolUpgradePhaseRollingOut, message)
	}
	return plan, nil
}

func (s resourcePoolSnapshot) onlyOldDrainsRemain(desired int32) bool {
	ready := s.readyTargets()
	return !s.oldAdmissionOpen() && ready > 0 && ready >= desired && s.canServeWithout(nil)
}

func (s resourcePoolSnapshot) planUpgradeDrainRecovery(early *placement.PoolEarlyRemoval) resourcePoolAction {
	for i := range s.pods {
		pod := &s.pods[i]
		if (early != nil && early.OldPodUID == string(pod.UID)) ||
			(!fastletPodTemplateCurrent(pod, s.revision) && !s.isActiveRetirementReplacement(pod)) {
			continue
		}
		if placement.PodDrainRequested(pod) {
			if pod.Annotations[placement.AnnotationDrainReason] == placement.DrainReasonPlannedUpgrade {
				return resourcePoolAction{kind: poolCancelDrain, pod: pod}
			}
			continue
		}
		// The cancellation marker survives restart and identifies the exact
		// retirement whose replacement can give back the steady position.
		_, drainID, _ := strings.Cut(pod.Annotations[annotationPoolRecovery], "/")
		if drainID != "" && s.healthy[pod.UID] {
			if replacement := s.adoptionOwner(poolAdoptionKey(pod.UID, drainID)); replacement != nil {
				return resourcePoolAction{kind: poolReleaseAdoption, pod: replacement}
			}
		}
	}
	return resourcePoolAction{}
}

func (s resourcePoolSnapshot) planUnadoptedUpgradeDrainRecovery(early *placement.PoolEarlyRemoval, blocked []*corev1.Pod) resourcePoolAction {
	retargetMismatchBlocked := len(blocked) > 0 && s.readyTargets() == 0
	for i := range s.pods {
		pod := &s.pods[i]
		if (early != nil && early.OldPodUID == string(pod.UID)) ||
			fastletPodTemplateCurrent(pod, s.revision) || !placement.PodDrainRequested(pod) ||
			pod.Annotations[placement.AnnotationDrainReason] != placement.DrainReasonPlannedUpgrade ||
			s.retirementAdopted(pod) || pod.Status.Phase != corev1.PodRunning || pod.Status.PodIP == "" {
			continue
		}
		bin, usable := s.recoveringBin(pod)
		if !usable {
			continue
		}
		if !s.canServeWithout(pod) && s.recoveryRestoresServing(bin) {
			return resourcePoolAction{kind: poolCancelDrain, pod: pod}
		}
		if retargetMismatchBlocked && !poolIsSurge(pod) && !matchesBlockedScheduling(pod, blocked) {
			return resourcePoolAction{kind: poolCancelDrain, pod: pod}
		}
	}
	return resourcePoolAction{}
}

func (s resourcePoolSnapshot) recoveryRestoresServing(bin resourceAwareFreeBin) bool {
	hasHealthy := false
	for _, ok := range s.healthy {
		if ok {
			hasHealthy = true
			break
		}
	}
	if !hasHealthy || resourceDemandFits(s.standard, bin) {
		return true
	}
	return slices.ContainsFunc(s.demand.pendingDemands, func(demand placement.ResourceDemand) bool {
		return resourceDemandFits(demand, bin)
	})
}

func (s resourcePoolSnapshot) planExistingEarlyRemoval(
	plan *resourcePoolPlan,
	previous *apiv1alpha2.PoolUpgradeStatus,
	now time.Time,
	desired int32,
	early *placement.PoolEarlyRemoval,
	blockedPod string,
) {
	action, recovered := s.recoverEarlyRemoval(early)
	if recovered {
		plan.earlyRemoval = nil
		plan.status = s.buildUpgradeStatus(previous, now, desired, apiv1alpha2.PoolUpgradePhaseRollingOut,
			fmt.Sprintf("Releasing the early-removal reservation for Fastlet %s", early.OldPodName))
		return
	}
	plan.action = action
	oldPresent := slices.ContainsFunc(s.pods, func(pod corev1.Pod) bool { return string(pod.UID) == early.OldPodUID })
	if action.kind == poolHold && blockedPod != "" && !oldPresent {
		plan.status = s.buildUpgradeStatus(previous, now, desired, apiv1alpha2.PoolUpgradePhaseBlocked,
			fmt.Sprintf("Replacement Fastlet %s is still unschedulable after retiring Fastlet %s", blockedPod, early.OldPodName))
		return
	}
	message := fmt.Sprintf("Preparing to replace reserved Fastlet %s", early.OldPodName)
	if !oldPresent {
		message = fmt.Sprintf("Waiting for usable replacement capacity for Fastlet %s", early.OldPodName)
	}
	switch action.kind {
	case poolReleaseAdoption:
		message = fmt.Sprintf("Returning Fastlet %s to surge capacity before transferring the reservation for Fastlet %s", action.pod.Name, early.OldPodName)
	case poolAdoptSurge:
		message = fmt.Sprintf("Adopting Fastlet %s to replace reserved Fastlet %s", action.pod.Name, early.OldPodName)
	}
	plan.status = s.buildUpgradeStatus(previous, now, desired, apiv1alpha2.PoolUpgradePhaseRollingOut, message)
}

func (s resourcePoolSnapshot) planBlockedUpgrade(
	plan *resourcePoolPlan,
	previous *apiv1alpha2.PoolUpgradeStatus,
	now time.Time,
	desired int32,
	blocked []*corev1.Pod,
) error {
	pod := s.earlyCandidate(blocked)
	if pod == nil {
		if s.onlyOldDrainsRemain(desired) {
			plan.status = s.buildUpgradeStatus(previous, now, desired, apiv1alpha2.PoolUpgradePhaseDraining, "Waiting for outdated Fastlets to finish draining")
			return nil
		}
		if draining := s.matchingBlockedDrain(blocked); draining != nil {
			if draining.Annotations[placement.AnnotationDrainReason] == placement.DrainReasonPlannedUpgrade &&
				draining.Status.PodIP != "" &&
				draining.Annotations[placement.AnnotationDrainAckedID] != draining.Annotations[placement.AnnotationDrainID] {
				plan.action = resourcePoolAction{
					kind: poolStartDrain, pod: draining, reason: placement.DrainReasonPlannedUpgrade,
					drainID: draining.Annotations[placement.AnnotationDrainID],
				}
			}
			plan.status = s.buildUpgradeStatus(previous, now, desired, apiv1alpha2.PoolUpgradePhaseRollingOut,
				fmt.Sprintf("Waiting for draining Fastlet %s to empty for unschedulable Fastlet %s", draining.Name, blocked[0].Name))
			return nil
		}
		if !s.oldAdmissionOpen() && s.hasOccupiedUpgradeDrain() {
			plan.status = s.buildUpgradeStatus(previous, now, desired, apiv1alpha2.PoolUpgradePhaseRollingOut,
				fmt.Sprintf("Fastlet %s is unschedulable while outdated Fastlets drain active Sandboxes", blocked[0].Name))
			return nil
		}
		if candidate := s.earlyDrainCandidate(blocked); candidate != nil {
			plan.action = resourcePoolAction{kind: poolStartDrain, pod: candidate, reason: placement.DrainReasonPlannedUpgrade}
			plan.status = s.buildUpgradeStatus(previous, now, desired, apiv1alpha2.PoolUpgradePhaseRollingOut,
				fmt.Sprintf("Draining Fastlet %s to free scheduling capacity for Fastlet %s", candidate.Name, blocked[0].Name))
			return nil
		}
		plan.status = s.buildUpgradeStatus(previous, now, desired, apiv1alpha2.PoolUpgradePhaseBlocked,
			fmt.Sprintf("Fastlet %s is unschedulable and no matching outdated Fastlet can safely drain or leave", blocked[0].Name))
		return nil
	}
	id := pod.Annotations[placement.AnnotationDrainID]
	if id == "" {
		var err error
		id, err = idgen.GenerateRequestID()
		if err != nil {
			return err
		}
	}
	plan.earlyRemoval = &placement.PoolEarlyRemoval{
		OldPodName: pod.Name, OldPodUID: string(pod.UID), DrainID: id, TargetRevision: s.revision, ReadyTargetPodsBefore: s.readyTargets(),
	}
	plan.status = s.buildUpgradeStatus(previous, now, desired, apiv1alpha2.PoolUpgradePhaseRollingOut,
		fmt.Sprintf("Retiring idle Fastlet %s to free scheduling capacity for Fastlet %s", pod.Name, blocked[0].Name))
	plan.action = resourcePoolAction{kind: poolStartDrain, pod: pod, reason: placement.DrainReasonPlannedUpgrade, drainID: id}
	return nil
}

func (s resourcePoolSnapshot) hasOccupiedUpgradeDrain() bool {
	for i := range s.pods {
		pod := &s.pods[i]
		if !fastletPodTemplateCurrent(pod, s.revision) && placement.PodDrainRequested(pod) && s.podOccupied(pod) {
			return true
		}
	}
	return false
}

func (s resourcePoolSnapshot) planReadyRetirements(capacityPlan resourcePoolCapacity, plan *resourcePoolPlan) bool {
	excess := max(0, capacityPlan.steady-capacityPlan.target)
	surge := s.usableSurge()
	uncoveredRetirement := false
	candidates := s.orderedCandidates()
	for _, pod := range candidates {
		if fastletPodTemplateCurrent(pod, s.revision) || pod.Annotations[placement.AnnotationDrainReason] != placement.DrainReasonPlannedUpgrade ||
			s.isActiveRetirementReplacement(pod) {
			continue
		}
		if !s.retirementCovered(pod) && !s.canServeWithout(pod) {
			continue
		}
		if pod.Annotations[placement.AnnotationDrainID] == "" {
			plan.action = resourcePoolAction{kind: poolStartDrain, pod: pod, reason: placement.DrainReasonPlannedUpgrade}
			return false
		}
		// Keep an already-planned retirement fenced, but only delete it once its
		// steady position is covered. The early-removal path can reserve a gap.
		adopted := s.retirementCovered(pod)
		if adopted || poolIsSurge(pod) || excess > 0 {
			if s.empty(pod) || pod.Annotations[placement.AnnotationDrainAckedID] != pod.Annotations[placement.AnnotationDrainID] {
				plan.advance = append(plan.advance, pod)
			}
			if !adopted && !poolIsSurge(pod) {
				excess--
			}
		} else if surge != nil && !s.retirementAdopted(pod) {
			plan.action = resourcePoolAction{kind: poolAdoptSurge, pod: surge, adoption: poolAdoptionKey(pod.UID, pod.Annotations[placement.AnnotationDrainID])}
			return false
		} else {
			uncoveredRetirement = true
		}
	}
	return s.planNextReadyRetirement(candidates, plan, excess > 0 || surge != nil, uncoveredRetirement)
}

func (s resourcePoolSnapshot) planNextReadyRetirement(candidates []*corev1.Pod, plan *resourcePoolPlan, covered, uncoveredRetirement bool) (waitingForEarlierDrain bool) {
	targetReady := s.readyTargets() > 0
	for _, pod := range candidates {
		if fastletPodTemplateCurrent(pod, s.revision) || placement.PodDrainRequested(pod) || pod.Status.Phase != corev1.PodRunning ||
			s.unknownAssignments {
			continue
		}
		surge := poolIsSurge(pod)
		// A superseded surge may be holding the only slot for the new target.
		if !targetReady && (!surge || pod.Annotations[annotationPoolAdoption] != "") {
			continue
		}
		if s.isActiveRetirementReplacement(pod) {
			waitingForEarlierDrain = true
			continue
		}
		if !s.canServeWithout(pod) {
			continue
		}
		// One busy old Fastlet can start waiting for its Sandboxes to exit.
		// Empty Fastlets keep serving until their retirement can advance.
		if !covered && !surge && (uncoveredRetirement || len(s.work[podIdentity(pod)]) == 0) {
			continue
		}
		plan.action = resourcePoolAction{kind: poolStartDrain, pod: pod, reason: placement.DrainReasonPlannedUpgrade}
		return false
	}
	return waitingForEarlierDrain
}

func (s resourcePoolSnapshot) adoptionOwner(key string) *corev1.Pod {
	for i := range s.pods {
		pod := &s.pods[i]
		if pod.Annotations[annotationPoolAdoption] == key {
			return pod
		}
	}
	return nil
}

func (s resourcePoolSnapshot) retirementAdopted(pod *corev1.Pod) bool {
	return s.adoptionOwner(poolAdoptionKey(pod.UID, pod.Annotations[placement.AnnotationDrainID])) != nil
}

func (s resourcePoolSnapshot) retirementCovered(pod *corev1.Pod) bool {
	replacement := s.adoptionOwner(poolAdoptionKey(pod.UID, pod.Annotations[placement.AnnotationDrainID]))
	return replacement != nil && s.healthy[replacement.UID]
}

func (s resourcePoolSnapshot) isActiveRetirementReplacement(pod *corev1.Pod) bool {
	if len(s.plannedUpgradeDrainIDs) == 0 {
		return false
	}
	oldUID, drainID, ok := strings.Cut(pod.Annotations[annotationPoolAdoption], "/")
	// Removing the replacement would count its still-draining predecessor
	// as a separate steady position again.
	return ok && oldUID != "" && drainID != "" && s.plannedUpgradeDrainIDs[types.UID(oldUID)] == drainID
}

func (s resourcePoolSnapshot) planRetirementReplacementRecovery() resourcePoolAction {
	if len(s.plannedUpgradeDrainIDs) == 0 {
		return resourcePoolAction{}
	}
	for _, pod := range ordinaryScaleDownDrains(s.pods, "") {
		if s.isActiveRetirementReplacement(pod) {
			return resourcePoolAction{kind: poolCancelDrain, pod: pod}
		}
	}
	return resourcePoolAction{}
}

func (s resourcePoolSnapshot) planResourcePoolScaling(capacityPlan resourcePoolCapacity, stable int, plan *resourcePoolPlan) {
	early := plan.earlyRemoval
	rollout := s.rolloutInProgress(early)
	budget := capacityPlan.target - len(s.pods)
	if rollout {
		budget += poolSurgeLimit(s.pool)
	}
	if action := plan.action; action.kind != poolHold {
		switch {
		case action.kind == poolCancelDrain:
			plan.independentCreate = s.planCancelIndependentCreate(capacityPlan, early, action.pod, rollout)
		case early != nil && action.kind == poolAdvanceDrain:
			plan.independentCreate = planSteadyFastletCreation(capacityPlan.target-capacityPlan.steady, budget)
		}
		return
	}
	if s.firstAdmission != nil {
		plan.action = resourcePoolAction{kind: poolOpenSurgeAdmission, pod: s.firstAdmission}
		return
	}
	if action := s.planPoolExpansion(capacityPlan, budget, plan); action.kind != poolHold {
		plan.action = action
		return
	}
	if action := s.planSurgeCreation(capacityPlan.target, budget, rollout, early); action.kind != poolHold || early != nil {
		plan.action = action
		return
	}
	if len(plan.advance) > 0 {
		return
	}
	if s.planDrainSwitch(capacityPlan, plan) {
		return
	}
	if capacityPlan.steady > stable && len(capacityPlan.drain) > 0 {
		plan.action = resourcePoolAction{kind: poolStartDrain, drainBatch: capacityPlan.drain, reason: placement.DrainReasonScaleDown}
		return
	}
	for _, pod := range ordinaryScaleDownDrains(s.pods, "") {
		if s.canAdvanceOrdinaryDrain(pod, capacityPlan.target) {
			if s.podOccupied(pod) && s.canSwitchOrdinaryDrain(pod, capacityPlan) {
				plan.action = resourcePoolAction{kind: poolCancelDrain, pod: pod, switchDrain: true}
				return
			}
			plan.advance = append(plan.advance, pod)
		}
	}
	// A target-version surge becomes ordinary capacity if the prior
	// replacement has disappeared (for example after a retarget).
	if !rollout {
		if surge := s.usableSurge(); surge != nil {
			plan.action = resourcePoolAction{kind: poolAdoptSurge, pod: surge}
		}
	}
}

func (s resourcePoolSnapshot) planCancelIndependentCreate(
	capacityPlan resourcePoolCapacity,
	early *placement.PoolEarlyRemoval,
	pod *corev1.Pod,
	rollout bool,
) resourcePoolAction {
	target, steady := capacityPlan.target, capacityPlan.steady
	if capacityPlan.hasSteadyBins && pod != nil {
		if bin, usable := s.recoveringBin(pod); usable {
			bins := slices.Clone(capacityPlan.steadyBins)
			if capacityPlan.earlySlotCredited && early != nil && string(pod.UID) == early.OldPodUID && len(bins) > 0 {
				bins[len(bins)-1] = bin
			} else {
				if pod.Annotations[placement.AnnotationDrainReason] == placement.DrainReasonScaleDown && !poolIsSurge(pod) {
					steady++
				}
				bins = append(bins, bin)
			}
			target = s.targetForSteadyBins(steady, bins, early)
		}
	}
	budget := target - len(s.pods)
	if rollout {
		budget += poolSurgeLimit(s.pool)
	}
	return planSteadyFastletCreation(target-steady, budget)
}

func (s resourcePoolSnapshot) canAdvanceOrdinaryDrain(pod *corev1.Pod, target int) bool {
	return s.canServeWithout(pod) ||
		(target == 0 && len(s.demand.pendingDemands) == 0 && s.pool.Spec.Capacity.BufferMin == 0)
}

func (s resourcePoolSnapshot) planCompletedDrainsWithReservation(capacityPlan resourcePoolCapacity, plan *resourcePoolPlan) {
	if plan.earlyRemoval == nil {
		return
	}
	excess := max(0, capacityPlan.steady-capacityPlan.target)
	for i := range s.pods {
		pod := &s.pods[i]
		if string(pod.UID) == plan.earlyRemoval.OldPodUID || (plan.action.pod != nil && pod.UID == plan.action.pod.UID) ||
			!placement.PodDrainRequested(pod) || s.isActiveRetirementReplacement(pod) ||
			pod.Annotations[placement.AnnotationDrainID] == "" || !s.empty(pod) {
			continue
		}
		switch pod.Annotations[placement.AnnotationDrainReason] {
		case placement.DrainReasonScaleDown:
			if !s.canAdvanceOrdinaryDrain(pod, capacityPlan.target) {
				continue
			}
		case placement.DrainReasonPlannedUpgrade:
			if fastletPodTemplateCurrent(pod, s.revision) {
				continue
			}
			if !s.retirementCovered(pod) {
				if !s.canServeWithout(pod) || (!poolIsSurge(pod) && excess == 0) {
					continue
				}
				if !poolIsSurge(pod) {
					excess--
				}
			}
		default:
			continue
		}
		plan.advance = append(plan.advance, pod)
	}
}

func (s resourcePoolSnapshot) planPoolExpansion(capacityPlan resourcePoolCapacity, budget int, plan *resourcePoolPlan) resourcePoolAction {
	deficit := capacityPlan.target - capacityPlan.steady
	if deficit <= 0 {
		return resourcePoolAction{}
	}
	early := plan.earlyRemoval
	if surge := s.usableSurge(); surge != nil && early == nil {
		return resourcePoolAction{kind: poolAdoptSurge, pod: surge}
	}
	for _, pod := range ordinaryScaleDownDrains(s.pods, "") {
		if early != nil && string(pod.UID) == early.OldPodUID {
			continue
		}
		bin, usable := s.recoveringBin(pod)
		useful := capacityPlan.steady < int(s.pool.Spec.Capacity.PoolMin) || resourceDemandFits(s.standard, bin) ||
			slices.ContainsFunc(s.demand.pendingDemands, func(demand placement.ResourceDemand) bool { return resourceDemandFits(demand, bin) })
		if usable && useful {
			// The canceled drain can restore one steady position. The remaining
			// creates can proceed even if the Fastlet rejects cancellation.
			plan.independentCreate = planSteadyFastletCreation(deficit-1, budget)
			return resourcePoolAction{kind: poolCancelDrain, pod: pod}
		}
	}
	return planSteadyFastletCreation(deficit, budget)
}

func planSteadyFastletCreation(deficit, budget int) resourcePoolAction {
	if needed := min(deficit, budget); needed > 0 {
		return resourcePoolAction{kind: poolCreate, count: needed}
	}
	return resourcePoolAction{}
}

func (s resourcePoolSnapshot) planSurgeCreation(target, budget int, rollout bool, early *placement.PoolEarlyRemoval) resourcePoolAction {
	if !rollout || budget <= 0 {
		return resourcePoolAction{}
	}
	if early != nil {
		// An obsolete or failed replacement can disappear while the reservation
		// still represents its steady position.
		present := slices.ContainsFunc(s.pods, func(p corev1.Pod) bool {
			return fastletPodTemplateCurrent(&p, s.revision) && (poolIsSurge(&p) ||
				p.Annotations[annotationPoolAdoption] == poolAdoptionKey(types.UID(early.OldPodUID), early.DrainID))
		})
		if !present {
			return resourcePoolAction{kind: poolCreate, count: 1, surge: true}
		}
		return resourcePoolAction{}
	}
	var old, current int
	for i := range s.pods {
		if fastletPodTemplateCurrent(&s.pods[i], s.revision) {
			current++
		} else {
			old++
		}
	}
	if extra := min(old, budget, target-current); extra > 0 {
		return resourcePoolAction{kind: poolCreate, count: extra, surge: true}
	}
	return resourcePoolAction{}
}

func (s resourcePoolSnapshot) planDrainSwitch(capacityPlan resourcePoolCapacity, plan *resourcePoolPlan) bool {
	if len(ordinaryScaleDownDrains(s.pods, "")) != 0 || capacityPlan.target >= capacityPlan.steady {
		return false
	}
	for i := range s.pods {
		pod := &s.pods[i]
		if !strings.HasSuffix(pod.Annotations[annotationPoolRecovery], "/switch") || !poolRecoveryPending(pod, s.demand.observedAt) {
			continue
		}
		if !s.healthy[pod.UID] {
			return true
		}
		for _, candidate := range capacityPlan.drain {
			if candidate.UID != pod.UID && s.empty(candidate) {
				plan.action = resourcePoolAction{kind: poolStartDrain, pod: candidate, reason: placement.DrainReasonScaleDown}
				return true
			}
		}
	}
	return false
}

func (s resourcePoolSnapshot) canSwitchOrdinaryDrain(occupied *corev1.Pod, capacityPlan resourcePoolCapacity) bool {
	if s.unknownAssignments || capacityPlan.target != capacityPlan.steady {
		return false
	}
	current, schedulable := s.recoveringBin(occupied)
	if !schedulable {
		return false
	}
	for i := range s.pods {
		candidate := &s.pods[i]
		_, serves := s.serving[candidate.UID]
		if !serves || poolIsSurge(candidate) || !s.empty(candidate) || s.isActiveRetirementReplacement(candidate) {
			continue
		}
		var bins []resourceAwareFreeBin
		bins = append(bins, current)
		for uid, bin := range s.serving {
			if uid != candidate.UID {
				bins = append(bins, bin)
			}
		}
		need, ok := additionalFastletsForDemands(s.demand.pendingDemands, s.pool.Spec.Capacity.BufferMin, s.standard, bins, s.fresh)
		if ok && need == 0 {
			return true
		}
	}
	return false
}

func (r *SandboxPoolReconciler) reconcileResourceAwarePool(ctx context.Context, pool *apiv1alpha2.SandboxPool,
	pods []corev1.Pod, desired *corev1.Pod, prerequisites poolPrerequisites, demand poolDemand, readyPods int32,
) (ctrl.Result, error) {
	s := makeResourcePoolSnapshot(pool, pods, desired, prerequisites.resources.CommitmentCapacity, demand)
	parsedEarly, hasEarly, err := placement.PoolEarlyRemovalFromAnnotation(pool)
	if err != nil {
		return r.observeInvalidEarlyRemoval(ctx, s, prerequisites, readyPods, err)
	}
	var early *placement.PoolEarlyRemoval
	if hasEarly {
		early = &parsedEarly
	}
	s, capacityPlan, err := r.planResourcePoolCapacity(ctx, s, pods, desired, prerequisites.resources.CommitmentCapacity, early)
	if err != nil {
		return ctrl.Result{}, err
	}
	plan, err := r.planResourcePoolUpgrade(s, capacityPlan)
	if err != nil {
		return ctrl.Result{}, err
	}
	stable, condition := r.stabilizeResourceAwareScaleDown(pool, int32(capacityPlan.steady), int32(capacityPlan.target))
	s.planResourcePoolScaling(capacityPlan, int(stable), &plan)
	s.planCompletedDrainsWithReservation(capacityPlan, &plan)

	observation := r.buildPoolObservation(pool, s.pods, prerequisites, s.demand, poolObservationInputs{
		desiredPods: stable, readyPods: readyPods, fastletRevision: s.servingRevision(), scaleDownCandidate: condition,
	})
	generation := pool.Generation
	beforeUpgrade := pool.Status.Upgrade.DeepCopy()
	beforeEarlyRaw := pool.Annotations[placement.AnnotationPoolEarlyRemoval]
	if !reflect.DeepEqual(early, plan.earlyRemoval) {
		err := r.persistPoolEarlyRemoval(ctx, pool, generation, beforeEarlyRaw, early, plan.earlyRemoval)
		if errors.Is(err, errStalePoolPlan) || apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: drainRequeue}, nil
		}
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	expectedEarlyRaw := pool.Annotations[placement.AnnotationPoolEarlyRemoval]
	matched := false
	err = r.updatePoolStatus(ctx, pool, func(current *apiv1alpha2.SandboxPool) bool {
		matched = current.UID == pool.UID && current.Generation == generation && current.DeletionTimestamp == nil &&
			current.Annotations[placement.AnnotationPoolEarlyRemoval] == expectedEarlyRaw && reflect.DeepEqual(current.Status.Upgrade, beforeUpgrade)
		if !matched {
			return false
		}
		changed := observation.apply(current)
		capacityCondition := poolCapacityCondition(current, int32(capacityPlan.requested), capacityPlan.requested > capacityPlan.target)
		capacityCondition.ObservedGeneration = generation
		if !conditionMatches(current.Status.Conditions, &capacityCondition) {
			apiMeta.SetStatusCondition(&current.Status.Conditions, capacityCondition)
			changed = true
		}
		if !reflect.DeepEqual(current.Status.Upgrade, plan.status) {
			current.Status.Upgrade = plan.status
			changed = true
		}
		if current.Status.ObservedGeneration != generation {
			current.Status.ObservedGeneration = generation
			changed = true
		}
		return changed
	})
	if err != nil {
		return ctrl.Result{}, err
	}
	if !matched {
		return ctrl.Result{RequeueAfter: drainRequeue}, nil
	}
	if plan.status != nil && (beforeUpgrade == nil ||
		beforeUpgrade.TargetRevision != plan.status.TargetRevision ||
		beforeUpgrade.Phase != plan.status.Phase ||
		beforeUpgrade.Message != plan.status.Message ||
		!reflect.DeepEqual(early, plan.earlyRemoval)) {
		klog.FromContext(ctx).Info("Fastlet upgrade progress", "revision", plan.status.TargetRevision,
			"phase", plan.status.Phase, "updated", plan.status.Updated, "ready", plan.status.Ready,
			"outdated", plan.status.Outdated, "earlyRemovalHeld", plan.earlyRemoval != nil)
	}
	if err := r.applyResourcePoolPlan(ctx, s, desired, capacityPlan, plan, generation); errors.Is(err, errStalePoolPlan) || apierrors.IsConflict(err) {
		return ctrl.Result{RequeueAfter: drainRequeue}, nil
	} else if err != nil {
		return ctrl.Result{}, err
	}
	if plan.action.kind != poolHold || len(plan.advance) > 0 || s.rolloutInProgress(plan.earlyRemoval) {
		return ctrl.Result{RequeueAfter: drainRequeue}, nil
	}
	return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
}

func (s resourcePoolSnapshot) servingRevision() string {
	if !s.oldAdmissionOpen() && s.readyTargets() > 0 && s.canServeWithout(nil) {
		return s.revision
	}
	return s.pool.Status.FastletRevision
}

func (r *SandboxPoolReconciler) planResourcePoolCapacity(ctx context.Context, s resourcePoolSnapshot, pods []corev1.Pod,
	desired *corev1.Pod, commitment apiv1alpha2.SandboxComputeResources, early *placement.PoolEarlyRemoval,
) (resourcePoolSnapshot, resourcePoolCapacity, error) {
	capacity := s.planCapacity(r, early)
	if !s.requiresLiveDemand(capacity, early) {
		return s, capacity, nil
	}
	// The informer can still show deleted demand or miss demand that would keep a Fastlet serving.
	demand, err := r.observePoolDemand(ctx, s.pool, pods)
	if err != nil {
		return resourcePoolSnapshot{}, resourcePoolCapacity{}, err
	}
	s = makeResourcePoolSnapshot(s.pool, pods, desired, commitment, demand)
	return s, s.planCapacity(r, early), nil
}

func (s resourcePoolSnapshot) requiresLiveDemand(capacity resourcePoolCapacity, early *placement.PoolEarlyRemoval) bool {
	if capacity.target > max(capacity.steady, len(s.pods), int(s.pool.Spec.Capacity.PoolMin)) ||
		capacity.target < capacity.steady ||
		apiMeta.IsStatusConditionTrue(s.pool.Status.Conditions, apiv1alpha2.PoolConditionScaleDownCandidate) ||
		s.rolloutInProgress(early) {
		return true
	}
	if serving := s.pool.Status.FastletRevision; serving != "" && serving != s.revision && s.readyTargets() > 0 {
		return true
	}
	if upgrade := s.pool.Status.Upgrade; upgrade != nil && upgrade.Phase != apiv1alpha2.PoolUpgradePhaseCompleted {
		return true
	}
	return slices.ContainsFunc(s.pods, func(pod corev1.Pod) bool {
		return placement.PodDrainRequested(&pod) || poolIsSurge(&pod) || poolRecoveryPending(&pod, s.demand.observedAt)
	})
}

func (r *SandboxPoolReconciler) observeInvalidEarlyRemoval(ctx context.Context, s resourcePoolSnapshot,
	prerequisites poolPrerequisites, readyPods int32, parseErr error,
) (ctrl.Result, error) {
	pool := s.pool
	var desired int32
	if pool.Status.Fastlets != nil {
		desired = pool.Status.Fastlets.Desired
	}
	now := r.now()
	observation := r.buildPoolObservation(pool, s.pods, prerequisites, s.demand, poolObservationInputs{
		desiredPods: desired, readyPods: readyPods, fastletRevision: pool.Status.FastletRevision,
		scaleDownCandidate: &metav1.Condition{
			Type: apiv1alpha2.PoolConditionScaleDownCandidate, Status: metav1.ConditionUnknown,
			Reason: "InvalidEarlyRemovalReservation", Message: "Scale-down requires a valid early-removal reservation",
			ObservedGeneration: pool.Generation, LastTransitionTime: metav1.NewTime(now),
		},
	})
	previous := pool.Status.Upgrade
	upgradeDesired := desired
	if previous != nil {
		upgradeDesired = previous.Desired
	}
	status := s.buildUpgradeStatus(previous, now, upgradeDesired, apiv1alpha2.PoolUpgradePhaseBlocked,
		fmt.Sprintf("Early-removal reservation needs a valid record: %v", parseErr))
	generation, raw := pool.Generation, pool.Annotations[placement.AnnotationPoolEarlyRemoval]
	matched := false
	err := r.updatePoolStatus(ctx, pool, func(current *apiv1alpha2.SandboxPool) bool {
		matched = current.UID == pool.UID && current.Generation == generation && current.DeletionTimestamp == nil &&
			current.Annotations[placement.AnnotationPoolEarlyRemoval] == raw && reflect.DeepEqual(current.Status.Upgrade, previous)
		if !matched {
			return false
		}
		changed := observation.apply(current)
		if !reflect.DeepEqual(current.Status.Upgrade, status) {
			current.Status.Upgrade = status
			changed = true
		}
		return changed
	})
	if err != nil {
		return ctrl.Result{}, err
	}
	if matched && (previous == nil || previous.TargetRevision != status.TargetRevision ||
		previous.Phase != status.Phase || previous.Message != status.Message) {
		klog.FromContext(ctx).Info("Fastlet upgrade blocked by invalid early-removal reservation", "error", parseErr)
	}
	// The old Pod may already be gone. Keep the reservation fenced until
	// the persisted replacement baseline can be restored.
	return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
}

func (r *SandboxPoolReconciler) persistPoolEarlyRemoval(
	ctx context.Context,
	pool *apiv1alpha2.SandboxPool,
	generation int64,
	expectedRaw string,
	previous, next *placement.PoolEarlyRemoval,
) error {
	var latest apiv1alpha2.SandboxPool
	if err := r.durableReader().Get(ctx, client.ObjectKeyFromObject(pool), &latest); err != nil {
		return err
	}
	if latest.UID != pool.UID || latest.Generation != generation || latest.DeletionTimestamp != nil ||
		latest.Annotations[placement.AnnotationPoolEarlyRemoval] != expectedRaw {
		return errStalePoolPlan
	}
	before := latest.DeepCopy()
	if err := placement.SetPoolEarlyRemovalAnnotation(&latest, next); err != nil {
		return err
	}
	if err := r.Patch(ctx, &latest, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	if previous != nil && next == nil {
		klog.FromContext(ctx).Info("released Fastlet early-removal reservation", "pod", previous.OldPodName,
			"podUID", previous.OldPodUID, "drainID", previous.DrainID)
	}
	*pool = latest
	return nil
}

var errStalePoolPlan = errors.New("sandbox pool changed while applying capacity plan")

func (r *SandboxPoolReconciler) checkPoolPlan(ctx context.Context, pool *apiv1alpha2.SandboxPool, generation int64) error {
	var current apiv1alpha2.SandboxPool
	if err := r.durableReader().Get(ctx, client.ObjectKeyFromObject(pool), &current); err != nil {
		return err
	}
	if current.UID != pool.UID || current.Generation != generation || current.DeletionTimestamp != nil ||
		current.Annotations[placement.AnnotationPoolEarlyRemoval] != pool.Annotations[placement.AnnotationPoolEarlyRemoval] {
		return errStalePoolPlan
	}
	return nil
}

func (r *SandboxPoolReconciler) applyResourcePoolPlan(ctx context.Context, s resourcePoolSnapshot, desired *corev1.Pod,
	capacityPlan resourcePoolCapacity, plan resourcePoolPlan, generation int64,
) error {
	if plan.action.kind == poolHold && plan.independentCreate.kind == poolHold && len(plan.advance) == 0 {
		return nil
	}
	if err := r.checkPoolPlan(ctx, s.pool, generation); err != nil {
		return err
	}
	var result error
	if plan.independentCreate.kind == poolCreate {
		result = r.createResourcePoolPods(ctx, s, desired, capacityPlan, plan.independentCreate, generation)
		// Canceling a drain can still restore capacity after a partial create.
		if result != nil && (errors.Is(result, errStalePoolPlan) || plan.action.kind != poolCancelDrain) {
			return result
		}
		if plan.action.kind == poolCancelDrain {
			if err := r.checkPoolPlan(ctx, s.pool, generation); err != nil {
				return errors.Join(result, err)
			}
		}
	}
	if plan.action.kind != poolHold {
		result = errors.Join(result, r.applyResourcePoolAction(ctx, s, desired, capacityPlan, plan, generation))
		if result != nil || (plan.earlyRemoval == nil && (plan.action.kind == poolStartDrain || plan.action.kind == poolAdvanceDrain)) {
			return result
		}
	}
	for _, pod := range plan.advance {
		result = errors.Join(result, r.advanceResourcePoolDrain(ctx, s, pod, generation))
	}
	return result
}

func (r *SandboxPoolReconciler) applyResourcePoolAction(ctx context.Context, s resourcePoolSnapshot, desired *corev1.Pod,
	capacityPlan resourcePoolCapacity, plan resourcePoolPlan, generation int64,
) error {
	a := plan.action
	log := klog.FromContext(ctx)
	switch a.kind {
	case poolCreate:
		return r.createResourcePoolPods(ctx, s, desired, capacityPlan, a, generation)
	case poolDeleteObsoleteFastlet:
		return r.deleteObsoleteFastlet(ctx, s, a.pod, generation)
	case poolOpenSurgeAdmission:
		before := a.pod.DeepCopy()
		a.pod.Annotations[placement.AnnotationSurgeAdmission] = placement.SurgeAdmissionOpen
		if err := r.Patch(ctx, a.pod, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
		log.Info("opened Fastlet surge admission", "pod", a.pod.Name, "podUID", a.pod.UID, "revision", s.revision)
		return nil
	case poolStartDrain:
		if len(a.drainBatch) != 0 {
			for _, pod := range a.drainBatch {
				if err := r.checkPoolPlan(ctx, s.pool, generation); err != nil {
					return err
				}
				if err := r.startResourcePoolDrain(ctx, resourcePoolAction{pod: pod, reason: a.reason}); err != nil {
					return err
				}
			}
			return nil
		}
		return r.startResourcePoolDrain(ctx, a)
	case poolCancelDrain:
		log.Info("recovering Fastlet from drain", "pod", a.pod.Name, "podUID", a.pod.UID,
			"drainID", a.pod.Annotations[placement.AnnotationDrainID], "switchCandidate", a.switchDrain)
		return r.cancelResourcePoolDrain(ctx, a.pod, a.switchDrain)
	case poolAdoptSurge:
		before := a.pod.DeepCopy()
		if a.pod.Annotations == nil {
			a.pod.Annotations = make(map[string]string)
		}
		delete(a.pod.Annotations, annotationPoolSurge)
		if a.adoption != "" {
			a.pod.Annotations[annotationPoolAdoption] = a.adoption
		}
		if err := r.Patch(ctx, a.pod, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
		log.Info("adopting surge into steady Fastlet capacity", "pod", a.pod.Name, "podUID", a.pod.UID, "replacement", a.adoption)
		return nil
	case poolReleaseAdoption:
		before := a.pod.DeepCopy()
		delete(a.pod.Annotations, annotationPoolAdoption)
		a.pod.Annotations[annotationPoolSurge] = poolAnnotationTrue
		if err := r.Patch(ctx, a.pod, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
		log.Info("returned Fastlet to surge capacity", "pod", a.pod.Name, "podUID", a.pod.UID,
			"replacement", before.Annotations[annotationPoolAdoption])
		return nil
	case poolAdvanceDrain:
		return r.advanceResourcePoolDrain(ctx, s, a.pod, generation)
	default:
		return nil
	}
}

func (r *SandboxPoolReconciler) createResourcePoolPods(ctx context.Context, s resourcePoolSnapshot, desired *corev1.Pod,
	capacityPlan resourcePoolCapacity, action resourcePoolAction, generation int64,
) error {
	var children corev1.PodList
	if err := r.durableReader().List(ctx, &children, client.InNamespace(s.pool.Namespace), client.MatchingLabels(poolLabels(s.pool.Name))); err != nil {
		return err
	}
	count := 0
	for _, pod := range children.Items {
		if metav1.IsControlledBy(&pod, s.pool) && pod.DeletionTimestamp == nil {
			count++
		}
	}
	budget := capacityPlan.target - count
	parsedEarly, hasEarly, err := placement.PoolEarlyRemovalFromAnnotation(s.pool)
	if err != nil {
		return err
	}
	var early *placement.PoolEarlyRemoval
	if hasEarly {
		early = &parsedEarly
	}
	if s.rolloutInProgress(early) {
		budget += poolSurgeLimit(s.pool)
	}
	for range min(action.count, max(0, budget)) {
		if err := r.checkPoolPlan(ctx, s.pool, generation); err != nil {
			return err
		}
		pod := desired.DeepCopy()
		if action.surge {
			pod.Annotations[annotationPoolSurge] = poolAnnotationTrue
			pod.Annotations[placement.AnnotationSurgeAdmission] = placement.SurgeAdmissionPending
		}
		if err := r.Create(ctx, pod); err != nil {
			return err
		}
		klog.FromContext(ctx).Info("created Fastlet capacity", "pod", pod.Name, "podUID", pod.UID, "surge", action.surge, "steadyTarget", capacityPlan.target)
	}
	return nil
}

func (r *SandboxPoolReconciler) startResourcePoolDrain(ctx context.Context, a resourcePoolAction) error {
	var err error
	if a.drainID == "" {
		a.drainID, err = idgen.GenerateRequestID()
		if err != nil {
			return err
		}
	}
	pod := a.pod
	before := pod.DeepCopy()
	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string)
	}
	if pod.Annotations[placement.AnnotationDrainID] != a.drainID {
		delete(pod.Annotations, placement.AnnotationDrainAckedAt)
		delete(pod.Annotations, placement.AnnotationDrainAckedID)
	}
	if !placement.PodDrainRequested(pod) {
		pod.Annotations[placement.AnnotationDrainStartedAt] = r.now().UTC().Format(time.RFC3339Nano)
	}
	pod.Annotations[placement.AnnotationDraining] = poolAnnotationTrue
	pod.Annotations[placement.AnnotationDrainReason] = a.reason
	pod.Annotations[placement.AnnotationDrainID] = a.drainID
	delete(pod.Annotations, annotationPoolRecovery)
	if err := r.Patch(ctx, pod, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	klog.FromContext(ctx).Info("persisted Fastlet drain intent", "pod", pod.Name, "podUID", pod.UID,
		"reason", a.reason, "drainID", a.drainID)
	_, err = r.requestDrain(ctx, pod, true, a.reason)
	return err
}

func (r *SandboxPoolReconciler) cancelResourcePoolDrain(ctx context.Context, pod *corev1.Pod, switchDrain bool) error {
	reason := "scale-down-cancelled"
	if pod.Annotations[placement.AnnotationDrainReason] == placement.DrainReasonPlannedUpgrade {
		reason = "planned-upgrade-cancelled"
	}
	if _, err := r.requestDrain(ctx, pod, false, reason); err != nil {
		return err
	}
	before := pod.DeepCopy()
	pod.Annotations[annotationPoolRecovery] = r.now().UTC().Format(time.RFC3339Nano) + "/" + pod.Annotations[placement.AnnotationDrainID]
	if switchDrain {
		pod.Annotations[annotationPoolRecovery] += "/switch"
	}
	delete(pod.Annotations, placement.AnnotationDraining)
	delete(pod.Annotations, placement.AnnotationDrainStartedAt)
	delete(pod.Annotations, placement.AnnotationDrainID)
	delete(pod.Annotations, placement.AnnotationDrainReason)
	delete(pod.Annotations, placement.AnnotationDrainAckedAt)
	delete(pod.Annotations, placement.AnnotationDrainAckedID)
	return r.Patch(ctx, pod, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
}

func (r *SandboxPoolReconciler) resourcePoolPodUnassigned(ctx context.Context, pool *apiv1alpha2.SandboxPool, pod *corev1.Pod) (bool, error) {
	var sandboxes apiv1alpha2.SandboxList
	if err := r.durableReader().List(ctx, &sandboxes, client.InNamespace(pool.Namespace)); err != nil {
		return false, err
	}
	identity := podIdentity(pod)
	work, unknown := poolPodAssignments(pool.Name, sandboxes.Items)
	publishing := publishingCheckpointsByPod(sandboxes.Items, pool.Name)
	return !unknown && len(work[identity]) == 0 && publishing[identity] == 0, nil
}

func (r *SandboxPoolReconciler) deleteObsoleteFastlet(ctx context.Context, s resourcePoolSnapshot, planned *corev1.Pod, generation int64) error {
	var pod corev1.Pod
	if err := r.durableReader().Get(ctx, client.ObjectKeyFromObject(planned), &pod); err != nil {
		return client.IgnoreNotFound(err)
	}
	if pod.UID != planned.UID || pod.ResourceVersion != planned.ResourceVersion || pod.DeletionTimestamp != nil ||
		!metav1.IsControlledBy(&pod, s.pool) || !s.canDeleteObsoleteFastlet(&pod) {
		return errStalePoolPlan
	}
	if ok, err := r.resourcePoolPodUnassigned(ctx, s.pool, &pod); !ok || err != nil {
		return err
	}
	if err := r.checkPoolPlan(ctx, s.pool, generation); err != nil {
		return err
	}
	crashLoop := fencedSurgeCrashLoop(&pod)
	if pod.Spec.NodeName != "" && r.Registry != nil {
		info, observed := r.Registry.GetFastletByID(placement.NewFastletID(pod.Namespace, pod.Name))
		if observed && info.PodUID == string(pod.UID) && (fastletWorkObserved(info) || (!crashLoop && fastletRuntimeObserved(info))) {
			return errStalePoolPlan
		}
	}
	if err := r.Delete(ctx, &pod, client.Preconditions{UID: &pod.UID, ResourceVersion: &pod.ResourceVersion}); err != nil {
		return client.IgnoreNotFound(err)
	}
	message := "deleted obsolete Pending Fastlet"
	if crashLoop {
		message = "deleted obsolete CrashLooping surge before admission"
	}
	klog.FromContext(ctx).Info(message, "pod", pod.Name, "podUID", pod.UID, "node", pod.Spec.NodeName)
	return nil
}

func (r *SandboxPoolReconciler) advanceResourcePoolDrain(ctx context.Context, s resourcePoolSnapshot, pod *corev1.Pod, generation int64) error {
	reason := pod.Annotations[placement.AnnotationDrainReason]
	id := pod.Annotations[placement.AnnotationDrainID]
	response, err := r.requestDrain(ctx, pod, true, reason)
	if err != nil {
		klog.FromContext(ctx).V(1).Info("waiting for Fastlet drain acknowledgement", "pod", pod.Name, "error", err)
		return nil
	}
	empty := drainResponseEmpty(response, true)
	if legacyDrainResponse(response) {
		empty, err = r.legacyDrainObservationEmpty(ctx, pod, true)
		if err != nil {
			return err
		}
	}
	if !empty || id == "" {
		return nil
	}
	if err := r.checkPoolPlan(ctx, s.pool, generation); err != nil {
		return err
	}
	var current corev1.Pod
	if err := r.durableReader().Get(ctx, client.ObjectKeyFromObject(pod), &current); err != nil {
		return client.IgnoreNotFound(err)
	}
	if current.UID != pod.UID || !metav1.IsControlledBy(&current, s.pool) || current.DeletionTimestamp != nil ||
		current.Annotations[placement.AnnotationDrainID] != id || !placement.PodDrainRequested(&current) {
		return nil
	}
	if ok, err := r.resourcePoolPodUnassigned(ctx, s.pool, pod); !ok || err != nil {
		return err
	}
	if r.Registry != nil {
		info, exists := r.Registry.GetFastletByID(placement.NewFastletID(pod.Namespace, pod.Name))
		if exists && info.PodUID == string(pod.UID) && info.InFlightSlots > 0 {
			return nil
		}
	}
	if safe, err := r.resourcePoolRemovalSafe(ctx, s, &current); !safe || err != nil {
		return err
	}
	if err := r.Delete(ctx, &current, client.Preconditions{UID: &current.UID, ResourceVersion: &current.ResourceVersion}); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("delete drained Fastlet %s: %w", pod.Name, err)
	}
	klog.FromContext(ctx).Info("deleted drained Fastlet Pod", "pod", pod.Name, "podUID", pod.UID, "drainID", id, "reason", reason)
	return nil
}

func (r *SandboxPoolReconciler) resourcePoolRemovalSafe(ctx context.Context, s resourcePoolSnapshot, pod *corev1.Pod) (bool, error) {
	var children corev1.PodList
	if err := r.durableReader().List(ctx, &children, client.InNamespace(s.pool.Namespace), client.MatchingLabels(poolLabels(s.pool.Name))); err != nil {
		return false, err
	}
	demand, err := r.observePoolDemand(ctx, s.pool, children.Items)
	if err != nil {
		return false, err
	}
	desired := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{placement.AnnotationPodTemplateHash: s.revision}}}
	commitment := apiv1alpha2.SandboxComputeResources{CPU: s.fresh.resources.CPU, Memory: s.fresh.resources.Memory}
	fresh := makeResourcePoolSnapshot(s.pool, children.Items, desired, commitment, demand)
	capacity := s.pool.Spec.Capacity
	ordinary := pod.Annotations[placement.AnnotationDrainReason] == placement.DrainReasonScaleDown
	if fresh.isActiveRetirementReplacement(pod) {
		return false, nil
	}
	parsedEarly, hasEarly, err := placement.PoolEarlyRemovalFromAnnotation(s.pool)
	if err != nil {
		return false, err
	}
	var early *placement.PoolEarlyRemoval
	if hasEarly {
		early = &parsedEarly
	}
	reserved := early != nil && early.OldPodUID == string(pod.UID) && early.DrainID == pod.Annotations[placement.AnnotationDrainID]
	if !ordinary && !reserved && fresh.retirementCovered(pod) {
		// This Pod is already fenced and its steady slot is covered. Removing
		// it frees scheduling capacity without reducing serving capacity.
		return true, nil
	}
	if !fresh.canServeWithout(pod) && !(ordinary && capacity.PoolMin == 0 && capacity.BufferMin == 0 && len(demand.pendingDemands) == 0) {
		return false, nil
	}
	if reserved {
		return true, nil
	}
	projected := fresh.planCapacity(r, early)
	remaining := projected.steady
	if !ordinary && !poolIsSurge(pod) && !fresh.retirementAdopted(pod) {
		remaining--
	}
	return remaining >= projected.target, nil
}
