package reconciler

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	podresources "k8s.io/component-helpers/resource"
	scheduling "k8s.io/component-helpers/scheduling/corev1"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"tags.cncf.io/container-device-interface/pkg/cdi"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/controlplane/placement"
	"fast-sandbox/internal/runtimeenv"
)

const nvidiaGPU corev1.ResourceName = "nvidia.com/gpu"

// Keep the serving GPU revision during a compatible rollout until a new Fastlet
// can accept work. A drain still stops admission through the normal Pod fence.
func admissionFastletRevision(pool *apiv1alpha2.SandboxPool, desired *corev1.Pod, pods []corev1.Pod, observed map[string]placement.FastletInfo, now time.Time) string {
	next := desired.Annotations[placement.AnnotationPodTemplateHash]
	current := pool.Status.FastletRevision
	if pool.Spec.SandboxResources.GPUs == 0 || current == "" || current == next {
		return next
	}
	keepCurrent := false
	for i := range pods {
		pod := &pods[i]
		if pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
			continue
		}
		if fastletPodTemplateCurrent(pod, next) && gpuFastletReady(pod, observed[podIdentity(pod)], now) {
			return next
		}
		if fastletPodTemplateCurrent(pod, current) &&
			pod.Annotations["fast-sandbox.io/runtime-plan-revision"] == desired.Annotations["fast-sandbox.io/runtime-plan-revision"] &&
			pod.Annotations["fast-sandbox.io/resource-profile-hash"] == desired.Annotations["fast-sandbox.io/resource-profile-hash"] &&
			pod.Annotations["fast-sandbox.io/infra-revision"] == desired.Annotations["fast-sandbox.io/infra-revision"] &&
			pod.Annotations["fast-sandbox.io/settings-revision"] == desired.Annotations["fast-sandbox.io/settings-revision"] {
			keepCurrent = true
		}
	}
	if keepCurrent {
		return current
	}
	return next
}

func gpuFastletReady(pod *corev1.Pod, info placement.FastletInfo, now time.Time) bool {
	return pod.Status.Phase == corev1.PodRunning && pod.DeletionTimestamp == nil &&
		podConditionTrue(pod.Status.Conditions, corev1.PodReady) && !placement.PodDrainRequested(pod) &&
		info.PodReady && info.RuntimeReady && info.InfraReady && !info.Draining && !info.DrainRequested &&
		!info.LastHeartbeat.IsZero() && now.Sub(info.LastHeartbeat) <= placement.DefaultObservationStaleAfter
}

func gpuCurrentTemplatePodsReady(pods []corev1.Pod, desiredPodHash string, observed map[string]placement.FastletInfo, now time.Time) bool {
	found := false
	for i := range pods {
		pod := &pods[i]
		if !fastletPodTemplateCurrent(pod, desiredPodHash) {
			continue
		}
		if !gpuFastletReady(pod, observed[podIdentity(pod)], now) {
			return false
		}
		found = true
	}
	return found
}

func gpuBlockedSurge(pods []corev1.Pod, desiredPodHash string) *corev1.Pod {
	hasOldPod := slices.ContainsFunc(pods, func(pod corev1.Pod) bool {
		return pod.Spec.NodeName != "" && pod.DeletionTimestamp == nil && !fastletPodTemplateCurrent(&pod, desiredPodHash)
	})
	if !hasOldPod {
		return nil
	}
	for i := range pods {
		pod := &pods[i]
		if !fastletPodTemplateCurrent(pod, desiredPodHash) || pod.Spec.NodeName != "" ||
			pod.Status.Phase != corev1.PodPending || pod.DeletionTimestamp != nil {
			continue
		}
		for _, condition := range pod.Status.Conditions {
			if condition.Type == corev1.PodScheduled && condition.Status == corev1.ConditionFalse &&
				condition.Reason == corev1.PodReasonUnschedulable && strings.Contains(condition.Message, "Insufficient "+string(nvidiaGPU)) {
				return pod
			}
		}
	}
	return nil
}

// Re-verify before deleting an emptied old GPU Fastlet: node labels, taints, or
// anti-affinity may change while waiting for active Sandboxes to exit.
func (r *SandboxPoolReconciler) gpuPlannedUpgradeDeleteAllowed(
	ctx context.Context, pods []corev1.Pod, pod *corev1.Pod, desiredHash string,
	surge *corev1.Pod, observed map[string]placement.FastletInfo, now time.Time,
) (allowDelete, cancelDrain bool, err error) {
	if fastletPodTemplateCurrent(pod, desiredHash) {
		return false, true, nil
	}
	if gpuCurrentTemplatePodsReady(pods, desiredHash, observed, now) {
		return true, false, nil
	}
	if surge != nil {
		candidates, err := gpuDrainCandidates(ctx, r.durableReader(), surge, []*corev1.Pod{pod}, desiredHash)
		return len(candidates) > 0, err == nil && len(candidates) == 0, err
	}
	starting := slices.ContainsFunc(pods, func(p corev1.Pod) bool {
		if p.Name == pod.Name || !fastletPodTemplateCurrent(&p, desiredHash) || p.DeletionTimestamp != nil ||
			p.Status.Phase == corev1.PodFailed || p.Status.Phase == corev1.PodSucceeded {
			return false
		}
		return p.Spec.NodeName != "" || !slices.ContainsFunc(p.Status.Conditions, func(c corev1.PodCondition) bool {
			return c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse
		})
	})
	return false, !starting, nil
}

func (r *SandboxPoolReconciler) verifyGPUPlannedUpgradeBeforeDelete(
	ctx context.Context, pods []corev1.Pod, pod *corev1.Pod, desiredHash string,
	surge *corev1.Pod, demand poolDemand,
) (bool, error) {
	allowDelete, shouldCancel, err := r.gpuPlannedUpgradeDeleteAllowed(
		ctx, pods, pod, desiredHash, surge, demand.observedFastlets, demand.observedAt,
	)
	if err != nil {
		return false, err
	}
	if shouldCancel {
		if err := r.cancelDrain(ctx, pod); err != nil {
			return false, err
		}
		klog.FromContext(ctx).Info("cancelled GPU planned-upgrade drain because replacement is no longer schedulable", "pod", pod.Name)
	}
	return allowDelete, nil
}

func applyGPUCapacityIncreaseCondition(condition *metav1.Condition) {
	condition.Status = metav1.ConditionFalse
	condition.Reason = "GPUCapacityIncreaseUnsupported"
	condition.Message = "Cannot increase maxSandboxesPerPod while existing GPU Fastlets are active. Scale this Pool to zero and wait for the existing Fastlets to drain before restoring replica capacity, or create a new Pool."
}

// TODO: Replace this manual scale-to-zero guard with either an admission-time immutability
// check on GPU Pool maxSandboxesPerPod or coordinated multi-Pod same-node GPU draining.
func applySlotBasedGPUCapacityGuard(
	pool *apiv1alpha2.SandboxPool, pods []corev1.Pod, capacity *slotBasedCapacityPlan, desiredPodHash *string,
) bool {
	if !gpuCapacityIncreaseBlocked(pool, pods) {
		return false
	}
	if capacity.cappedTarget > 0 {
		capacity.cappedTarget = min(capacity.cappedTarget, int32(len(pods)))
		applyGPUCapacityIncreaseCondition(&capacity.condition)
	}
	*desiredPodHash = ""
	return true
}

func slotBasedServingRevision(
	pool *apiv1alpha2.SandboxPool, desiredPod *corev1.Pod, pods []corev1.Pod, desiredPodHash string,
	demand poolDemand, publishRevision, gpuCapacityIncrease bool,
) string {
	if gpuCapacityIncrease {
		return pool.Status.FastletRevision
	}
	if pool.Spec.SandboxResources.GPUs > 0 {
		return admissionFastletRevision(pool, desiredPod, pods, demand.observedFastlets, demand.observedAt)
	}
	if publishRevision {
		return desiredPodHash
	}
	return pool.Status.FastletRevision
}

func (r *SandboxPoolReconciler) selectGPUStarvedSlotUpgrade(
	ctx context.Context, pool *apiv1alpha2.SandboxPool, pods []corev1.Pod, oldPods []*corev1.Pod,
	desiredHash string, sandboxes []apiv1alpha2.Sandbox,
) (slotBasedUpgradePlan, bool, error) {
	surge := gpuBlockedSurge(pods, desiredHash)
	if surge == nil {
		return slotBasedUpgradePlan{}, false, nil
	}
	candidates, err := gpuDrainCandidates(ctx, r.durableReader(), surge, oldPods, desiredHash)
	if err != nil || len(candidates) == 0 {
		return slotBasedUpgradePlan{}, false, err
	}
	active := activeAssignmentsByPod(sandboxes, pool.Name)
	sort.Slice(candidates, func(i, j int) bool {
		left, right := active[podIdentity(candidates[i])], active[podIdentity(candidates[j])]
		if left != right {
			return left < right
		}
		return candidates[i].Name < candidates[j].Name
	})
	return slotBasedUpgradePlan{replacement: candidates[0]}, true, nil
}

func resourceAwareCapacityCondition(pool *apiv1alpha2.SandboxPool, capacityPlan resourcePoolCapacity, gpuCapacityIncrease bool) metav1.Condition {
	condition := poolCapacityCondition(pool, int32(capacityPlan.requested), capacityPlan.requested > capacityPlan.target)
	if gpuCapacityIncrease && capacityPlan.target > 0 {
		applyGPUCapacityIncreaseCondition(&condition)
	}
	return condition
}

func applyResourceAwareGPUCapacityGuard(s *resourcePoolSnapshot, capacityPlan *resourcePoolCapacity) {
	if !s.blockUpgrade {
		return
	}
	capacityPlan.target = min(capacityPlan.target, capacityPlan.steady)
	capacityPlan.requested = capacityPlan.target
}

func (r *SandboxPoolReconciler) planGPUStarvedResourceUpgrade(
	ctx context.Context, s resourcePoolSnapshot, early *placement.PoolEarlyRemoval,
	capacityPlan resourcePoolCapacity, plan *resourcePoolPlan,
) error {
	if s.blockUpgrade || s.pool.Spec.SandboxResources.GPUs == 0 || early != nil ||
		plan.action.kind != poolHold || len(plan.advance) > 0 {
		return nil
	}
	var oldAvailable []*corev1.Pod
	for _, pod := range s.orderedCandidates() {
		if fastletPodTemplateCurrent(pod, s.revision) {
			continue
		}
		if !placement.PodDrainRequested(pod) {
			oldAvailable = append(oldAvailable, pod)
			continue
		}
		if pod.Annotations[placement.AnnotationDrainReason] != placement.DrainReasonPlannedUpgrade {
			continue
		}
		if !s.retirementCovered(pod) {
			// Let replacement admission advance while the existing drain is rechecked.
			plan.advance = append(plan.advance, pod)
		}
		return nil
	}
	surge := gpuBlockedSurge(s.pods, s.revision)
	if surge == nil || len(s.pods) <= int(s.pool.Spec.Capacity.PoolMin) {
		return nil
	}
	candidates, err := gpuDrainCandidates(ctx, r.durableReader(), surge, oldAvailable, s.revision)
	if err != nil || len(candidates) == 0 {
		return err
	}
	plan.action = resourcePoolAction{kind: poolStartDrain, pod: candidates[0], reason: placement.DrainReasonPlannedUpgrade}
	plan.status = s.buildUpgradeStatus(s.pool.Status.Upgrade, r.now(), int32(capacityPlan.target), apiv1alpha2.PoolUpgradePhaseRollingOut,
		fmt.Sprintf("Draining GPU Fastlet %s to free capacity for %s", candidates[0].Name, surge.Name))
	return nil
}

func (s resourcePoolSnapshot) gpuReplacementStarting() bool {
	return slices.ContainsFunc(s.pods, func(p corev1.Pod) bool {
		if !fastletPodTemplateCurrent(&p, s.revision) || s.healthy[p.UID] || placement.PodDrainRequested(&p) ||
			p.Status.Phase == corev1.PodFailed || p.Status.Phase == corev1.PodSucceeded {
			return false
		}
		return p.Spec.NodeName != "" || !slices.ContainsFunc(p.Status.Conditions, func(c corev1.PodCondition) bool {
			return c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse
		})
	})
}

func (r *SandboxPoolReconciler) gpuResourcePoolUpgradeDeleteAllowed(
	ctx context.Context, s resourcePoolSnapshot, pod *corev1.Pod,
) (allowDelete, shouldCancel bool, err error) {
	if fastletPodTemplateCurrent(pod, s.revision) {
		return false, true, nil
	}
	fresh, err := r.resourcePoolRemovalSnapshot(ctx, s, true)
	if err != nil {
		return false, false, err
	}
	if fresh.isActiveRetirementReplacement(pod) {
		return false, false, nil
	}
	if len(fresh.pods) > int(s.pool.Spec.Capacity.PoolMin) {
		if safe, err := r.resourcePoolRemovalSafe(fresh, pod); safe || err != nil {
			return safe, false, err
		}
		if surge := gpuBlockedSurge(fresh.pods, fresh.revision); surge != nil {
			candidates, err := gpuDrainCandidates(ctx, r.durableReader(), surge, []*corev1.Pod{pod}, fresh.revision)
			return len(candidates) > 0, err == nil && len(candidates) == 0, err
		}
	}
	return false, !fresh.gpuReplacementStarting(), nil
}

func (r *SandboxPoolReconciler) recheckGPUResourcePoolDrain(ctx context.Context, s resourcePoolSnapshot, pod *corev1.Pod) (bool, error) {
	allowDelete, shouldCancel, err := r.gpuResourcePoolUpgradeDeleteAllowed(ctx, s, pod)
	if err != nil || !shouldCancel {
		return allowDelete, err
	}
	if err := r.cancelResourcePoolDrain(ctx, pod, false); err != nil {
		return false, err
	}
	klog.FromContext(ctx).Info("cancelled GPU planned-upgrade drain because replacement capacity is unavailable", "pod", pod.Name)
	return false, nil
}

// The scheduler's shortage message aggregates all nodes. Check the old Pod's node
// before bypassing the readiness gate. Leave complex placement to the scheduler.
func gpuDrainCandidates(ctx context.Context, reader client.Reader, surge *corev1.Pod, available []*corev1.Pod, desiredHash string) ([]*corev1.Pod, error) {
	if !canCheckGPUPlacement(&surge.Spec) {
		return nil, nil
	}
	requests := podresources.PodRequests(surge, podresources.PodResourcesOptions{})
	requestedGPU := requests[nvidiaGPU]
	if requestedGPU.IsZero() {
		return nil, nil
	}
	affinity := nodeaffinity.GetRequiredNodeAffinity(surge)
	nodes := make(map[string]*corev1.Node)
	occupants := make(map[string][]corev1.Pod)
	var candidates []*corev1.Pod
	for _, old := range available {
		name := old.Spec.NodeName
		if name == "" || old.DeletionTimestamp != nil || fastletPodTemplateCurrent(old, desiredHash) {
			continue
		}
		node, checked := nodes[name]
		if !checked {
			nodes[name] = nil
			node = &corev1.Node{}
			if err := reader.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
				if apierrors.IsNotFound(err) {
					continue
				}
				return nil, err
			}
			availableGPU := node.Status.Allocatable[nvidiaGPU]
			match, err := affinity.Match(node)
			if availableGPU.Cmp(requestedGPU) < 0 || err != nil || !match || !gpuDrainNodeReady(ctx, node, surge) {
				continue
			}
			var pods corev1.PodList
			if err := reader.List(ctx, &pods, client.MatchingFields{"spec.nodeName": name}); err != nil {
				return nil, err
			}
			nodes[name], occupants[name] = node, pods.Items
		}
		if node != nil && gpuFitsAfterDrain(node.Status.Allocatable, occupants[name], old, requests) {
			candidates = append(candidates, old)
		}
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	blockers, err := gpuAntiAffinityBlocks(ctx, reader, surge)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(candidates, func(old *corev1.Pod) bool {
		node := nodes[old.Spec.NodeName]
		return slices.ContainsFunc(blockers, func(block gpuAntiAffinityBlock) bool {
			value, ok := node.Labels[block.key]
			return ok && value == block.value && block.pod != podIdentity(old)
		})
	}), nil
}

type gpuAntiAffinityBlock struct {
	pod        string
	key, value string
}

// A Pod in any namespace on another node can block placement when both nodes share its topology value.
// Uses the direct reader because informer caches may be namespace-scoped, and only runs during GPU-starved rollouts.
func gpuAntiAffinityBlocks(ctx context.Context, reader client.Reader, surge *corev1.Pod) ([]gpuAntiAffinityBlock, error) {
	var pods corev1.PodList
	if err := reader.List(ctx, &pods); err != nil {
		return nil, err
	}
	blocks := make([]gpuAntiAffinityBlock, 0)
	nodes := map[string]*corev1.Node{}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Spec.NodeName == "" || pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded ||
			pod.Spec.Affinity == nil || pod.Spec.Affinity.PodAntiAffinity == nil {
			continue
		}
		for _, term := range pod.Spec.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution {
			if !gpuTermCouldMatch(term, pod.Namespace, surge) {
				continue
			}
			node, checked := nodes[pod.Spec.NodeName]
			if !checked {
				node = &corev1.Node{}
				err := reader.Get(ctx, client.ObjectKey{Name: pod.Spec.NodeName}, node)
				if apierrors.IsNotFound(err) {
					node = nil
				} else if err != nil {
					return nil, err
				}
				nodes[pod.Spec.NodeName] = node
			}
			if node == nil {
				continue
			}
			if value, ok := node.Labels[term.TopologyKey]; ok {
				blocks = append(blocks, gpuAntiAffinityBlock{podIdentity(pod), term.TopologyKey, value})
			}
		}
	}
	return blocks, nil
}

func gpuTermCouldMatch(term corev1.PodAffinityTerm, ownerNamespace string, surge *corev1.Pod) bool {
	selector, err := metav1.LabelSelectorAsSelector(term.LabelSelector)
	if err == nil && !selector.Matches(labels.Set(surge.Labels)) {
		return false
	}
	// Without namespace RBAC, an explicit namespace selector may still match.
	if term.NamespaceSelector != nil {
		return true
	}
	if len(term.Namespaces) == 0 {
		return ownerNamespace == surge.Namespace
	}
	return slices.Contains(term.Namespaces, surge.Namespace)
}

func canCheckGPUPlacement(spec *corev1.PodSpec) bool {
	if (spec.SchedulerName != "" && spec.SchedulerName != corev1.DefaultSchedulerName) ||
		len(spec.SchedulingGates) > 0 || len(spec.ResourceClaims) > 0 || spec.OS != nil && spec.OS.Name != corev1.Linux {
		return false
	}
	if affinity := spec.Affinity; affinity != nil {
		if affinity.PodAffinity != nil || affinity.PodAntiAffinity != nil {
			return false
		}
	}
	for _, constraint := range spec.TopologySpreadConstraints {
		if constraint.WhenUnsatisfiable == corev1.DoNotSchedule {
			return false
		}
	}
	for _, volume := range spec.Volumes {
		if volume.PersistentVolumeClaim != nil || volume.Ephemeral != nil || volume.CSI != nil {
			return false
		}
	}
	for _, containers := range [][]corev1.Container{spec.Containers, spec.InitContainers} {
		for _, container := range containers {
			for _, port := range container.Ports {
				if port.HostPort != 0 || spec.HostNetwork {
					return false
				}
			}
		}
	}
	return true
}

func gpuDrainNodeReady(ctx context.Context, node *corev1.Node, surge *corev1.Pod) bool {
	if node.Spec.Unschedulable || node.DeletionTimestamp != nil {
		return false
	}
	_, blocked := scheduling.FindMatchingUntoleratedTaint(klog.FromContext(ctx), node.Spec.Taints, surge.Spec.Tolerations, func(taint *corev1.Taint) bool {
		return taint.Effect == corev1.TaintEffectNoSchedule || taint.Effect == corev1.TaintEffectNoExecute
	}, false)
	if blocked {
		return false
	}
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func gpuFitsAfterDrain(allocatable corev1.ResourceList, pods []corev1.Pod, old *corev1.Pod, requests corev1.ResourceList) bool {
	remaining := allocatable.DeepCopy()
	var releasedGPU resource.Quantity
	for i := range pods {
		pod := &pods[i]
		terminal := pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded
		if pod.UID == old.UID && pod.Name == old.Name && pod.Namespace == old.Namespace {
			if pod.DeletionTimestamp != nil || terminal {
				return false
			}
			releasedGPU = podresources.PodRequests(pod, podresources.PodResourcesOptions{UseStatusResources: true})[nvidiaGPU]
			continue
		}
		// Terminal Pods have released their node resources and Pod slots.
		if terminal {
			continue
		}
		used := podresources.PodRequests(pod, podresources.PodResourcesOptions{UseStatusResources: true})
		used[corev1.ResourcePods] = *resource.NewQuantity(1, resource.DecimalSI)
		for name, quantity := range used {
			free := remaining[name]
			free.Sub(quantity)
			remaining[name] = free
		}
	}
	gpuRequest, gpuFree := requests[nvidiaGPU], remaining[nvidiaGPU]
	gpuFree = gpuFree.DeepCopy()
	gpuFree.Sub(releasedGPU)
	if releasedGPU.IsZero() || gpuFree.Cmp(gpuRequest) >= 0 {
		return false
	}
	for name, quantity := range requests {
		free := remaining[name]
		if !quantity.IsZero() && free.Cmp(quantity) < 0 {
			return false
		}
	}
	freePodSlots := remaining[corev1.ResourcePods]
	return freePodSlots.Value() >= 1
}

// gpuCapacityIncreaseBlocked rejects raising per-Pod GPU demand while active Fastlets hold smaller allocations.
func gpuCapacityIncreaseBlocked(pool *apiv1alpha2.SandboxPool, pods []corev1.Pod) bool {
	if pool.Spec.SandboxResources.GPUs == 0 {
		return false
	}
	wanted := int64(pool.Spec.SandboxResources.GPUs) * int64(pool.Spec.MaxSandboxesPerPod)
	for i := range pods {
		pod := &pods[i]
		if !metav1.IsControlledBy(pod, pool) || len(pod.Spec.Containers) == 0 {
			continue
		}
		count := pod.Spec.Containers[0].Resources.Requests[nvidiaGPU]
		if count.Sign() > 0 && count.Value() < wanted {
			return true
		}
	}
	return false
}

// A GPU Pool has a fixed device cost per slot; both existing slot scheduling and
// Pool scaling therefore use the same Kubernetes-reserved device capacity.
func applyGPUResources(pool *apiv1alpha2.SandboxPool, plan runtimeenv.ResolvedRuntimePlan, pod *corev1.PodSpec) error {
	count := pool.Spec.SandboxResources.GPUs
	if count == 0 {
		return nil
	}
	if err := pool.Spec.ValidateGPUContract(); err != nil {
		return err
	}
	if requirements := pool.Spec.SandboxResources.GPURequirements; requirements != nil && requirements.Model != "" {
		if err := mergeNodeSelector(pod, map[string]string{"nvidia.com/gpu.product": requirements.Model}); err != nil {
			return fmt.Errorf("GPU model node selection: %w", err)
		}
	}
	owner := &pod.Containers[0]
	total := int64(count) * int64(pool.Spec.MaxSandboxesPerPod)
	quantity := *resource.NewQuantity(total, resource.DecimalSI)
	if owner.Resources.Requests == nil {
		owner.Resources.Requests = corev1.ResourceList{}
	}
	if owner.Resources.Limits == nil {
		owner.Resources.Limits = corev1.ResourceList{}
	}
	owner.Resources.Requests[nvidiaGPU] = quantity
	owner.Resources.Limits[nvidiaGPU] = quantity
	owner.Env = append(owner.Env, corev1.EnvVar{Name: "FAST_SANDBOX_GPU_CONTAINER_NAME", Value: owner.Name}, corev1.EnvVar{Name: "FAST_SANDBOX_GPU_EXPECTED_DEVICES", Value: strconv.FormatInt(total, 10)})
	directory := corev1.HostPathDirectory
	create := corev1.HostPathDirectoryOrCreate
	requirements := []runtimecatalog.HostPathRequirement{
		{Name: "gpu-pod-resources", HostPath: filepath.Join(plan.Kubelet.Root, "pod-resources"), MountPath: runtimecatalog.GPUPodResourcesMountPath, Type: directory, ReadOnly: true},
		{Name: "gpu-cdi-etc", HostPath: cdi.DefaultStaticDir, MountPath: cdi.DefaultStaticDir, Type: create, ReadOnly: true},
		{Name: "gpu-cdi-run", HostPath: cdi.DefaultDynamicDir, MountPath: cdi.DefaultDynamicDir, Type: create, ReadOnly: true},
		{Name: "gpu-leases", HostPath: runtimecatalog.GPUStateRoot, MountPath: runtimecatalog.GPUStateRoot, Type: create},
	}
	if plan.Kubelet.Root == "" {
		return fmt.Errorf("GPU Pool requires a kubelet root in the runtime environment")
	}
	// TODO: Validate hostPath.type, subPath, and subPathExpr in the shared runtime mount merger.
	return mergeRuntimeHostPaths(pod, owner, requirements)
}
