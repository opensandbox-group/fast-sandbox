package reconciler

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/controlplane/placement"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/runtimeenv"
)

func TestGPUBlockedSurgeRequiresOutdatedPod(t *testing.T) {
	running := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{placement.AnnotationPodTemplateHash: "new"}},
		Spec:       corev1.PodSpec{NodeName: "node-a"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	pending := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{placement.AnnotationPodTemplateHash: "new"}},
		Status: corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{{
			Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
			Message: "0/1 nodes are available: 1 Insufficient nvidia.com/gpu.",
		}}},
	}
	require.Nil(t, gpuBlockedSurge([]corev1.Pod{running, pending}, "new"))
	running.Annotations[placement.AnnotationPodTemplateHash] = "old"
	require.NotNil(t, gpuBlockedSurge([]corev1.Pod{running, pending}, "new"))
}

func TestGPUUpgradeDrainsOldPodWhenSurgeCannotGetGPU(t *testing.T) {
	for _, tc := range []struct {
		name       string
		gpus       int32
		selector   string
		affinity   string
		request    string
		otherPod   bool
		jobPhase   corev1.PodPhase
		blockNode  string
		blockLabel string
		wantDrain  bool
	}{
		{name: "CPU upgrade waits", request: "1"},
		{name: "old GPU makes room", gpus: 1, selector: "a", request: "1", wantDrain: true},
		{name: "replacement selects another node", gpus: 1, selector: "b", request: "1"},
		{name: "replacement has affinity for another node", gpus: 1, affinity: "b", request: "1"},
		{name: "old GPU alone is insufficient", gpus: 1, selector: "a", request: "2"},
		{name: "another namespace keeps one GPU", gpus: 1, selector: "a", request: "2", otherPod: true},
		{name: "succeeded job does not use capacity", gpus: 1, selector: "a", request: "1", jobPhase: corev1.PodSucceeded, wantDrain: true},
		{name: "failed job does not use capacity", gpus: 1, selector: "a", request: "1", jobPhase: corev1.PodFailed, wantDrain: true},
		{name: "required anti-affinity on candidate node", gpus: 1, selector: "a", request: "1", blockNode: "node-a", blockLabel: "new"},
		{name: "required anti-affinity on other node in the same zone", gpus: 1, selector: "a", request: "1", blockNode: "node-b", blockLabel: "new"},
		{name: "unrelated anti-affinity permits drain", gpus: 1, selector: "a", request: "1", blockNode: "node-b", blockLabel: "unrelated", wantDrain: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, c, _, pool := newDrainHarness(t, nil)
			pool.Spec.SandboxResources.GPUs = tc.gpus
			r.DrainTimeout = time.Second
			now := time.Now()
			r.Now = func() time.Time { return now }
			nodeGPUs := "1"
			podSlots := "10"
			if tc.otherPod {
				nodeGPUs = "2"
				require.NoError(t, c.Create(t.Context(), &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Name: "other-workload", Namespace: "another-namespace"},
					Spec:       corev1.PodSpec{NodeName: "node-a", Containers: []corev1.Container{{Name: "workload", Resources: gpuRequests("1")}}},
				}))
			}
			if tc.jobPhase != "" {
				podSlots = "1"
				job := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Name: "completed-job", Namespace: "jobs"},
					Spec:       corev1.PodSpec{NodeName: "node-a", Containers: []corev1.Container{{Name: "job", Resources: gpuRequests("1")}}},
					Status:     corev1.PodStatus{Phase: tc.jobPhase},
				}
				require.NoError(t, c.Create(t.Context(), job))
			}
			if tc.blockNode != "" {
				if tc.blockNode == "node-b" {
					require.NoError(t, c.Create(t.Context(), &corev1.Node{
						ObjectMeta: metav1.ObjectMeta{Name: "node-b", Labels: map[string]string{"topology.kubernetes.io/zone": "shared"}},
					}))
				}
				require.NoError(t, c.Create(t.Context(), &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Name: "anti-affinity-owner", Namespace: "another-namespace", UID: "blocker"},
					Spec: corev1.PodSpec{NodeName: tc.blockNode, Affinity: &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
							TopologyKey: "topology.kubernetes.io/zone", Namespaces: []string{"default"},
							LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"release": tc.blockLabel}},
						}},
					}}},
				}))
			}
			require.NoError(t, c.Create(t.Context(), &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{"gpu-node": "a", "topology.kubernetes.io/zone": "shared"}},
				Status: corev1.NodeStatus{
					Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
					Allocatable: corev1.ResourceList{
						"nvidia.com/gpu": resource.MustParse(nodeGPUs), corev1.ResourcePods: resource.MustParse(podSlots),
					},
				},
			}))
			oldPod := getFastletPod(t, c, "fastlet-a")
			oldPod.Spec.NodeName = "node-a"
			oldPod.Spec.Containers = []corev1.Container{{Name: "fastlet", Resources: gpuRequests("1")}}
			require.NoError(t, c.Update(t.Context(), oldPod))
			newPod := getFastletPod(t, c, "fastlet-b")
			newPod.Annotations = map[string]string{placement.AnnotationPodTemplateHash: "new"}
			newPod.Labels["release"] = "new"
			newPod.Spec.Containers = []corev1.Container{{Name: "fastlet", Resources: gpuRequests(tc.request)}}
			if tc.selector != "" {
				newPod.Spec.NodeSelector = map[string]string{"gpu-node": tc.selector}
			}
			if tc.affinity != "" {
				newPod.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
						MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "gpu-node", Operator: corev1.NodeSelectorOpIn, Values: []string{tc.affinity}}},
					}}},
				}}
			}
			require.NoError(t, c.Update(t.Context(), newPod))
			newPod.Status.Phase = corev1.PodPending
			newPod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, Message: "0/2 nodes are available: 1 Insufficient nvidia.com/gpu, 1 node(s) didn't match Pod's node affinity/selector."}}
			require.NoError(t, c.Status().Update(t.Context(), newPod))

			_, err := reconcileSlotBasedGPUUpgradeForTest(t.Context(), r, pool, []corev1.Pod{*oldPod, *newPod}, nil, 1, "new", nil, now)
			require.NoError(t, err)
			oldPod = getFastletPod(t, c, "fastlet-a")
			require.Equal(t, tc.wantDrain, placement.PodDrainRequested(oldPod))
			if !tc.wantDrain {
				return
			}
			require.Equal(t, placement.DrainReasonPlannedUpgrade, oldPod.Annotations[placement.AnnotationDrainReason])
			now = now.Add(2 * time.Second)
			active := []apiv1alpha2.Sandbox{assignedSandbox("sandbox-a", oldPod.Name, string(oldPod.UID))}
			_, err = reconcileSlotBasedGPUUpgradeForTest(t.Context(), r, pool, []corev1.Pod{*oldPod, *newPod}, active, 1, "new", nil, now)
			require.NoError(t, err)
			oldPod = getFastletPod(t, c, "fastlet-a")
			_, err = reconcileSlotBasedGPUUpgradeForTest(t.Context(), r, pool, []corev1.Pod{*oldPod, *newPod}, nil, 1, "new", nil, now)
			require.NoError(t, err)
			require.True(t, apierrors.IsNotFound(c.Get(t.Context(), client.ObjectKeyFromObject(oldPod), &corev1.Pod{})))
		})
	}
}

func reconcileSlotBasedGPUUpgradeForTest(
	ctx context.Context, r *SandboxPoolReconciler, pool *apiv1alpha2.SandboxPool, pods []corev1.Pod,
	sandboxes []apiv1alpha2.Sandbox, desiredPods int32, desiredHash string,
	observed map[string]placement.FastletInfo, now time.Time,
) (slotBasedUpgradePlan, error) {
	demand := poolDemand{sandboxes: sandboxes, observedFastlets: observed, observedAt: now}
	upgradeDraining := slices.ContainsFunc(pods, func(p corev1.Pod) bool {
		return placement.PodDrainRequested(&p) && p.Annotations[placement.AnnotationDrainReason] == placement.DrainReasonPlannedUpgrade
	})
	upgrade, err := r.planSlotBasedUpgrade(ctx, pool, pods, desiredHash, desiredPods, demand, upgradeDraining)
	if err != nil {
		return upgrade, err
	}
	if upgrade.replacement != nil {
		return upgrade, r.startDrain(ctx, upgrade.replacement, placement.DrainReasonPlannedUpgrade)
	}
	drainPlan := slotBasedDrainPlan{desiredPods: desiredPods, desiredPodHash: desiredHash, waitingForUpgrade: upgrade.waiting}
	_, _, err = r.reconcileSlotBasedDrains(ctx, pool, pods, demand, drainPlan)
	return upgrade, err
}

func TestGPUUpgradeReverifiesPlacementBeforeDeletingOldPod(t *testing.T) {
	for _, tc := range []struct {
		name        string
		mutate      func(t *testing.T, c client.Client, node *corev1.Node, oldPod, newPod *corev1.Pod, now time.Time) (string, map[string]placement.FastletInfo)
		wantDeleted bool
		wantDrain   bool
	}{
		{
			name: "selector mismatch cancels drain",
			mutate: func(t *testing.T, c client.Client, node *corev1.Node, _, newPod *corev1.Pod, _ time.Time) (string, map[string]placement.FastletInfo) {
				delete(node.Labels, "gpu-node")
				require.NoError(t, c.Update(t.Context(), node))
				newPod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, Message: "0/1 nodes are available: 1 node(s) didn't match Pod's node affinity/selector."}}
				require.NoError(t, c.Status().Update(t.Context(), newPod))
				return "new", nil
			},
		},
		{
			name: "label removed before scheduler updates cancels drain",
			mutate: func(t *testing.T, c client.Client, node *corev1.Node, _, _ *corev1.Pod, _ time.Time) (string, map[string]placement.FastletInfo) {
				delete(node.Labels, "gpu-node")
				require.NoError(t, c.Update(t.Context(), node))
				return "new", nil
			},
		},
		{
			name:      "bound replacement starting waits without cancelling drain",
			wantDrain: true,
			mutate: func(t *testing.T, c client.Client, _ *corev1.Node, _, newPod *corev1.Pod, _ time.Time) (string, map[string]placement.FastletInfo) {
				newPod.Spec.NodeName = "node-b"
				require.NoError(t, c.Update(t.Context(), newPod))
				newPod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue}}
				require.NoError(t, c.Status().Update(t.Context(), newPod))
				return "new", nil
			},
		},
		{
			name:        "ready replacement allows delete",
			wantDeleted: true,
			mutate: func(t *testing.T, c client.Client, _ *corev1.Node, _, newPod *corev1.Pod, now time.Time) (string, map[string]placement.FastletInfo) {
				newPod.Spec.NodeName = "node-b"
				require.NoError(t, c.Update(t.Context(), newPod))
				newPod.Status.Phase = corev1.PodRunning
				newPod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
				require.NoError(t, c.Status().Update(t.Context(), newPod))
				return "new", map[string]placement.FastletInfo{podIdentity(newPod): {PodReady: true, RuntimeReady: true, InfraReady: true, LastHeartbeat: now}}
			},
		},
		{
			name: "template reverted cancels drain",
			mutate: func(_ *testing.T, _ client.Client, _ *corev1.Node, oldPod, _ *corev1.Pod, _ time.Time) (string, map[string]placement.FastletInfo) {
				return oldPod.Annotations[placement.AnnotationPodTemplateHash], nil
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, c, _, pool := newDrainHarness(t, nil)
			pool.Spec.SandboxResources.GPUs = 1
			r.DrainTimeout = time.Second
			now := time.Now()
			r.Now = func() time.Time { return now }
			node := &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{"gpu-node": "a"}},
				Status: corev1.NodeStatus{
					Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
					Allocatable: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1"), corev1.ResourcePods: resource.MustParse("10")},
				},
			}
			require.NoError(t, c.Create(t.Context(), node))
			oldPod := getFastletPod(t, c, "fastlet-a")
			oldPod.Annotations = map[string]string{placement.AnnotationPodTemplateHash: "old"}
			oldPod.Spec.NodeName = "node-a"
			oldPod.Spec.Containers = []corev1.Container{{Name: "fastlet", Resources: gpuRequests("1")}}
			require.NoError(t, c.Update(t.Context(), oldPod))
			newPod := getFastletPod(t, c, "fastlet-b")
			newPod.Annotations = map[string]string{placement.AnnotationPodTemplateHash: "new"}
			newPod.Spec.NodeSelector = map[string]string{"gpu-node": "a"}
			newPod.Spec.Containers = []corev1.Container{{Name: "fastlet", Resources: gpuRequests("1")}}
			require.NoError(t, c.Update(t.Context(), newPod))
			newPod.Status.Phase = corev1.PodPending
			newPod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, Message: "0/1 nodes are available: 1 Insufficient nvidia.com/gpu."}}
			require.NoError(t, c.Status().Update(t.Context(), newPod))

			active := []apiv1alpha2.Sandbox{assignedSandbox("sandbox-a", oldPod.Name, string(oldPod.UID))}
			_, err := reconcileSlotBasedGPUUpgradeForTest(t.Context(), r, pool, []corev1.Pod{*oldPod, *newPod}, active, 1, "new", nil, now)
			require.NoError(t, err)
			oldPod = getFastletPod(t, c, "fastlet-a")
			require.True(t, placement.PodDrainRequested(oldPod))

			now = now.Add(2 * time.Second)
			desiredHash, observed := tc.mutate(t, c, node, oldPod, newPod, now)
			_, err = reconcileSlotBasedGPUUpgradeForTest(t.Context(), r, pool, []corev1.Pod{*oldPod, *newPod}, nil, 1, desiredHash, observed, now)
			require.NoError(t, err)
			if tc.wantDeleted {
				require.True(t, apierrors.IsNotFound(c.Get(t.Context(), client.ObjectKeyFromObject(oldPod), &corev1.Pod{})))
				return
			}
			oldPod = getFastletPod(t, c, "fastlet-a")
			require.Equal(t, tc.wantDrain, placement.PodDrainRequested(oldPod))
			if !tc.wantDrain {
				_, err = reconcileSlotBasedGPUUpgradeForTest(t.Context(), r, pool, []corev1.Pod{*oldPod, *newPod}, nil, 1, desiredHash, observed, now)
				require.NoError(t, err)
				require.False(t, placement.PodDrainRequested(getFastletPod(t, c, "fastlet-a")))
			}
		})
	}
}

func gpuRequests(count string) corev1.ResourceRequirements {
	return corev1.ResourceRequirements{Requests: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse(count)}}
}

func TestGPUPoolPodUsesSlotBudgetAndRuntimeEnvironment(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	catalog := runtimecatalog.Builtin()
	r := &SandboxPoolReconciler{Scheme: scheme, Catalog: catalog}
	cfg := runtimeenv.DefaultConfig()
	node := cfg.Environments[runtimeenv.DefaultEnvironment]
	node.Kubelet.Root = "/custom/kubelet"
	cfg.Environments[runtimeenv.DefaultEnvironment] = node
	plan, err := runtimeenv.Resolve(catalog, cfg, apiv1alpha2.RuntimeContainer)
	require.NoError(t, err)

	pool := resourceAwareScalingPool()
	pool.Spec.Runtime = apiv1alpha2.RuntimeContainer
	pool.Spec.SandboxResources.GPUs = 2
	pool.Spec.MaxSandboxesPerPod = 3
	pool.Spec.FastletTemplate.Spec.Containers = []corev1.Container{{Name: "fastlet", Image: "fastlet:test"}}
	pod, err := r.constructPodWithRuntimePlan(pool, plan)
	require.NoError(t, err)
	fastlet := containerForName(t, pod, "fastlet")
	key := corev1.ResourceName("nvidia.com/gpu")
	for _, resources := range []corev1.ResourceList{fastlet.Resources.Requests, fastlet.Resources.Limits} {
		quantity := resources[key]
		require.Equal(t, int64(6), quantity.Value())
	}
	require.Equal(t, "6", envValue(fastlet.Env, "FAST_SANDBOX_GPU_EXPECTED_DEVICES"))
	require.Equal(t, "fastlet", envValue(fastlet.Env, "FAST_SANDBOX_GPU_CONTAINER_NAME"))
	require.True(t, hasHostPath(pod, "/custom/kubelet/pod-resources"))
	require.Equal(t, pool.Spec.SandboxResources.Hash(), pod.Annotations["fast-sandbox.io/resource-profile-hash"])

	pool.Spec.FastletTemplate.Spec.Containers[0].Resources.Limits = corev1.ResourceList{key: resource.MustParse("8")}
	_, err = r.constructPodWithRuntimePlan(pool, plan)
	require.ErrorContains(t, err, "nvidia.com/gpu")
	pool.Spec.Runtime = apiv1alpha2.RuntimeGVisor
	require.Error(t, pool.Spec.ValidateGPUContract())
}

func TestCPUOnlyPoolDoesNotAcquireGPUResources(t *testing.T) {
	pool := resourceAwareScalingPool()
	pool.Spec.SandboxResources.GPUs = 0
	pod := pool.Spec.FastletTemplate.Spec.DeepCopy()
	before := pod.DeepCopy()
	require.NoError(t, applyGPUResources(pool, runtimeenv.ResolvedRuntimePlan{}, pod))
	require.Equal(t, before, pod)
}

func TestGPUModelSelectsNodesAndRejectsSelectorConflict(t *testing.T) {
	pool := resourceAwareScalingPool()
	pool.Spec.Runtime = apiv1alpha2.RuntimeContainer
	pool.Spec.SandboxResources.GPUs = 1
	pool.Spec.SandboxResources.GPURequirements = &apiv1alpha2.GPUDeviceRequirements{Model: "Tesla-V100S-PCIE-32GB"}
	pool.Spec.FastletTemplate.Spec.Containers = []corev1.Container{{Name: "fastlet"}}
	plan := runtimeenv.ResolvedRuntimePlan{Kubelet: runtimeenv.KubeletEnvironment{Root: "/var/lib/kubelet"}}
	pod := pool.Spec.FastletTemplate.Spec.DeepCopy()
	require.NoError(t, applyGPUResources(pool, plan, pod))
	require.Equal(t, "Tesla-V100S-PCIE-32GB", pod.NodeSelector["nvidia.com/gpu.product"])
	pod.NodeSelector["nvidia.com/gpu.product"] = "Other-GPU"
	require.ErrorContains(t, applyGPUResources(pool, plan, pod), "GPU model node selection")
}

func TestGPUAdmissionRevisionWaitsForCompatibleReplacement(t *testing.T) {
	now := time.Now()
	pool := resourceAwareScalingPool()
	pool.Spec.SandboxResources.GPUs = 1
	pool.Status.FastletRevision = "old"
	old := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "old", Annotations: map[string]string{
		placement.AnnotationPodTemplateHash:     "old",
		"fast-sandbox.io/runtime-plan-revision": "runtime",
		"fast-sandbox.io/resource-profile-hash": "resources",
		"fast-sandbox.io/infra-revision":        "infra",
		"fast-sandbox.io/settings-revision":     "settings",
	}}}
	next := old.DeepCopy()
	next.Name = "new"
	next.Annotations[placement.AnnotationPodTemplateHash] = "new"
	next.Status = corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
		{Type: corev1.PodReady, Status: corev1.ConditionTrue},
	}}
	pods := []corev1.Pod{old, *next}

	// Keep work on the old revision while the replacement has no fresh heartbeat.
	observed := map[string]placement.FastletInfo{}
	require.Equal(t, "old", admissionFastletRevision(pool, next, pods, observed, now))

	for _, key := range []string{"fast-sandbox.io/runtime-plan-revision", "fast-sandbox.io/resource-profile-hash",
		"fast-sandbox.io/infra-revision", "fast-sandbox.io/settings-revision"} {
		changed := next.DeepCopy()
		changed.Annotations[key] = "changed"
		require.Equal(t, "new", admissionFastletRevision(pool, changed, pods, observed, now), key)
	}
	observed[podIdentity(next)] = placement.FastletInfo{
		PodReady: true, RuntimeReady: true, InfraReady: true, LastHeartbeat: now,
	}
	require.Equal(t, "new", admissionFastletRevision(pool, next, pods, observed, now))
	pool.Spec.SandboxResources.GPUs = 0
	require.Equal(t, "new", admissionFastletRevision(pool, next, pods, nil, now))
}

func TestGPUUpgradeWaitsForFreshReplacementHeartbeat(t *testing.T) {
	for _, tc := range []struct {
		name      string
		heartbeat time.Duration
		wantDrain bool
	}{
		{name: "stale", heartbeat: -placement.DefaultObservationStaleAfter - time.Second},
		{name: "fresh", wantDrain: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			r, c, _, pool := newDrainHarness(t, nil)
			now := time.Now()
			r.Now = func() time.Time { return now }
			pool.Spec.SandboxResources.GPUs = 1
			pool.Status.FastletRevision = "old"
			old := getFastletPod(t, c, "fastlet-a")
			old.Annotations = map[string]string{placement.AnnotationPodTemplateHash: "old"}
			require.NoError(t, c.Update(ctx, old))
			next := getFastletPod(t, c, "fastlet-b")
			next.Annotations = map[string]string{placement.AnnotationPodTemplateHash: "new"}
			next.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
			pods := []corev1.Pod{*old, *next}
			registry := placement.NewInMemoryRegistry()
			r.Registry = registry
			seedControllerRegistry(t, registry, placement.FastletInfo{
				ID: placement.FastletID(next.Name), Namespace: next.Namespace, PoolName: pool.Name,
				PodName: next.Name, PodUID: string(next.UID), PodReady: true, RuntimeReady: true,
				InfraReady: true, LastHeartbeat: now.Add(tc.heartbeat),
			})
			observed := resourceFastletsForPoolChildren(r.Registry, pool, pods)
			wantRevision := "old"
			if tc.wantDrain {
				wantRevision = "new"
			}
			require.Equal(t, wantRevision, admissionFastletRevision(pool, next, pods, observed, now))
			_, err := reconcileSlotBasedGPUUpgradeForTest(ctx, r, pool, pods, nil, 1, "new", observed, now)
			require.NoError(t, err)
			require.Equal(t, tc.wantDrain, placement.PodDrainRequested(getFastletPod(t, c, old.Name)))
		})
	}
}

func TestGPUCapacityIncreaseAllowsScaleToZero(t *testing.T) {
	r, c, _, pool := newDrainHarness(t, nil)
	pool.Spec.SandboxResources.GPUs = 1
	pool.Spec.MaxSandboxesPerPod = 2
	pool.Spec.Capacity.PoolMin = 2
	require.NoError(t, c.Update(t.Context(), pool))
	for _, name := range []string{"fastlet-a", "fastlet-b"} {
		pod := getFastletPod(t, c, name)
		pod.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))}
		pod.Spec.Containers = []corev1.Container{{Name: "fastlet", Resources: gpuRequests("1")}}
		require.NoError(t, c.Update(t.Context(), pod))
	}
	key := client.ObjectKeyFromObject(pool)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	require.NoError(t, c.Get(t.Context(), key, pool))
	condition := apiMeta.FindStatusCondition(pool.Status.Conditions, apiv1alpha2.PoolConditionCapacityAvailable)
	require.NotNil(t, condition)
	require.Equal(t, "GPUCapacityIncreaseUnsupported", condition.Reason)
	var pods corev1.PodList
	require.NoError(t, c.List(t.Context(), &pods, client.InNamespace(pool.Namespace)))
	require.Len(t, pods.Items, 2)
	for i := range pods.Items {
		require.False(t, placement.PodDrainRequested(&pods.Items[i]))
	}

	pool.Spec.Capacity.PoolMin = 0
	require.NoError(t, c.Update(t.Context(), pool))
	_, err = r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	for _, pod := range pods.Items {
		draining := getFastletPod(t, c, pod.Name)
		require.Equal(t, placement.DrainReasonScaleDown, draining.Annotations[placement.AnnotationDrainReason])
	}
	_, err = r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	require.NoError(t, c.List(t.Context(), &pods, client.InNamespace(pool.Namespace)))
	require.Empty(t, pods.Items, "the old Fastlets should drain without creating a surge Pod")
	require.NoError(t, c.Get(t.Context(), key, pool))
	require.EqualValues(t, 2, pool.Spec.MaxSandboxesPerPod)
	pool.Spec.Capacity.PoolMin = 1
	require.NoError(t, c.Update(t.Context(), pool))
	_, err = r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	require.NoError(t, c.List(t.Context(), &pods, client.InNamespace(pool.Namespace)))
	require.Len(t, pods.Items, 1)
	requested := pods.Items[0].Spec.Containers[0].Resources.Requests[nvidiaGPU]
	require.EqualValues(t, 2, requested.Value())
}

func TestGPUUpgradeKeepsSurgeWithUnscheduledReplica(t *testing.T) {
	for _, tc := range []struct {
		name      string
		deleteTwo bool
		wantSizes []int
	}{
		// A starting normal replacement holds the next surge instead of multiplying Pending Pods.
		{name: "unscheduled normal replica holds surge", deleteTwo: true, wantSizes: []int{2, 2, 2, 2, 2}},
		// Once at target with outdated Pods, a single blocked surge Pod is retained without thrashing.
		{name: "blocked surge retained without thrashing", deleteTwo: false, wantSizes: []int{3, 3, 3, 3, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			r, c, _, pool := newDrainHarness(t, nil)
			pool.Spec.SandboxResources.GPUs = 1
			pool.Spec.MaxSandboxesPerPod = 1
			pool.Spec.Capacity.PoolMin = 2
			require.NoError(t, c.Update(ctx, pool))
			ownerRef := *metav1.NewControllerRef(pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))
			old := getFastletPod(t, c, "fastlet-a")
			old.OwnerReferences = []metav1.OwnerReference{ownerRef}
			old.Spec.NodeName = "node-a"
			old.Spec.Containers = []corev1.Container{{Name: "fastlet", Resources: gpuRequests("1")}}
			require.NoError(t, c.Update(ctx, old))
			second := getFastletPod(t, c, "fastlet-b")
			if tc.deleteTwo {
				require.NoError(t, c.Delete(ctx, second))
				require.NoError(t, c.Create(ctx, &corev1.Node{
					ObjectMeta: metav1.ObjectMeta{Name: old.Spec.NodeName},
					Status: corev1.NodeStatus{
						Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
						Allocatable: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("64"),
							corev1.ResourceMemory: resource.MustParse("128Gi"),
							nvidiaGPU:             resource.MustParse("1"),
							corev1.ResourcePods:   resource.MustParse("64"),
						},
					},
				}))
			} else {
				second.OwnerReferences = []metav1.OwnerReference{ownerRef}
				second.Spec.NodeName = "node-b"
				second.Spec.Containers = []corev1.Container{{Name: "fastlet", Resources: gpuRequests("1")}}
				require.NoError(t, c.Update(ctx, second))
			}

			reconcile := func() []corev1.Pod {
				_, err := r.Reconcile(ctx, poolRequest(pool))
				require.NoError(t, err)
				var pods corev1.PodList
				require.NoError(t, c.List(ctx, &pods, client.InNamespace(pool.Namespace)))
				for i := range pods.Items {
					pod := &pods.Items[i]
					if pod.Spec.NodeName == "" && pod.Status.Phase == "" {
						pod.Status.Phase = corev1.PodPending
						pod.Status.Conditions = []corev1.PodCondition{{
							Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
							Message: "0/1 nodes are available: 1 Insufficient nvidia.com/gpu.",
						}}
						require.NoError(t, c.Status().Update(ctx, pod))
					}
				}
				return pods.Items
			}

			var sizes []int
			for range 5 {
				sizes = append(sizes, len(reconcile()))
			}
			require.Equal(t, tc.wantSizes, sizes)
			require.False(t, placement.PodDrainRequested(getFastletPod(t, c, old.Name)))
		})
	}
}

func TestResourceAwareGPURolloutMatrix(t *testing.T) {
	newMatrixHarness := func(t *testing.T, poolMin int32, oldPodNodes []string, selector map[string]string) (
		*SandboxPoolReconciler, client.Client, *apiv1alpha2.SandboxPool, *time.Time, func(int),
	) {
		t.Helper()
		ctx := t.Context()
		r, c, drainer, pool := newDrainHarness(t, nil)
		drainer.respond = func(req *fastletapi.SetDrainingRequest) *fastletapi.SetDrainingResponse {
			return &fastletapi.SetDrainingResponse{
				Draining: req.Draining, RuntimeReady: true,
				FastletPodUID: req.FastletPodUID, DrainID: req.DrainID,
				Admission: &fastletapi.AdmissionStatus{
					Capacity: 1, Used: 0,
					Resources: &fastletapi.ResourceAdmissionStatus{
						Version: "v2", Epoch: "boot", Revision: 1, State: fastletapi.AdmissionStateOpen,
						Capacity:  fastletapi.SandboxResourceVector{CPU: "1", Memory: "2Gi"},
						Committed: fastletapi.SandboxResourceVector{CPU: "0", Memory: "0"},
					},
				},
			}
		}
		now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
		r.Now = func() time.Time { return now }
		r.ResourceScaleDownStabilization = time.Minute

		profile := apiv1alpha2.NewResourceAwareSandboxResourceProfile(
			resource.MustParse("500m"), resource.MustParse("1Gi"),
			resource.MustParse("1"), resource.MustParse("1"), 64,
		)
		profile.GPUs = 1
		pool.Spec.SandboxResources = profile
		pool.Spec.MaxSandboxesPerPod = 1
		pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: poolMin, PoolMax: 4, BufferMin: 0, BufferMax: 0}
		pool.Spec.FastletTemplate.Spec.Containers = []corev1.Container{{Name: "fastlet", Image: "fastlet:v2"}}
		pool.Spec.FastletTemplate.Spec.NodeSelector = selector
		require.NoError(t, c.Update(ctx, pool))

		owner := *metav1.NewControllerRef(pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))
		defaultNames := []string{"fastlet-a", "fastlet-b"}
		registry := placement.NewInMemoryRegistry()
		r.Registry = registry
		var infos []placement.FastletInfo
		for i, name := range defaultNames {
			pod := getFastletPod(t, c, name)
			if i >= len(oldPodNodes) {
				require.NoError(t, c.Delete(ctx, pod))
				continue
			}
			nodeName := oldPodNodes[i]
			require.NoError(t, c.Create(ctx, &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: nodeName, Labels: map[string]string{"gpu-node": nodeName}},
				Status: corev1.NodeStatus{
					Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
					Allocatable: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("8"),
						corev1.ResourceMemory: resource.MustParse("16Gi"),
						nvidiaGPU:             resource.MustParse("1"),
						corev1.ResourcePods:   resource.MustParse("10"),
					},
				},
			}))
			pod.OwnerReferences = []metav1.OwnerReference{owner}
			pod.Annotations = map[string]string{placement.AnnotationPodTemplateHash: "old-hash"}
			pod.Spec.NodeName = nodeName
			pod.Spec.Containers = []corev1.Container{{Name: "fastlet", Image: "fastlet:v1", Resources: gpuRequests("1")}}
			require.NoError(t, c.Update(ctx, pod))

			info := placement.FastletInfo{
				ID: placement.FastletID(pod.Name), Namespace: pod.Namespace, PoolName: pool.Name,
				PodName: pod.Name, PodUID: string(pod.UID), NodeName: nodeName,
				PodReady: true, RuntimeReady: true, InfraReady: true,
				ResourceCapacity: placement.ResourceDemand{
					CPU: resource.MustParse("1"), Memory: resource.MustParse("2Gi"),
				},
			}
			registry.UpsertPod(info)
			infos = append(infos, info)
		}

		var seq uint64
		refreshHeartbeats := func(used int) {
			seq++
			committed := fastletapi.SandboxResourceVector{CPU: "0", Memory: "0"}
			if used > 0 {
				committed = fastletapi.SandboxResourceVector{CPU: "500m", Memory: "1Gi"}
			}
			for _, info := range infos {
				if apierrors.IsNotFound(c.Get(ctx, client.ObjectKey{Namespace: info.Namespace, Name: info.PodName}, &corev1.Pod{})) {
					continue
				}
				require.NoError(t, registry.ApplyHeartbeat(info.ID, info.PodUID, &fastletapi.HeartbeatResponse{
					FastletStatus: fastletapi.FastletStatus{
						FastletPodUID: info.PodUID, RuntimeReady: true, InfraReady: true,
						Admission: fastletapi.AdmissionStatus{
							Capacity: 1, Used: used,
							Resources: &fastletapi.ResourceAdmissionStatus{
								Version: "v2", Epoch: "boot-" + info.PodName, Revision: seq, State: fastletapi.AdmissionStateOpen,
								Capacity:  fastletapi.SandboxResourceVector{CPU: "1", Memory: "2Gi"},
								Committed: committed,
							},
						},
					},
					Sequence: seq, Cache: fastletapi.CacheSnapshot{Epoch: "test", Revision: seq, Full: true, Complete: true},
				}, now))
			}
		}
		refreshHeartbeats(0)
		return r, c, pool, &now, refreshHeartbeats
	}

	markUnboundPending := func(t *testing.T, c client.Client, namespace, message string) *corev1.Pod {
		t.Helper()
		var pods corev1.PodList
		require.NoError(t, c.List(t.Context(), &pods, client.InNamespace(namespace)))
		var pending *corev1.Pod
		for i := range pods.Items {
			pod := &pods.Items[i]
			if pod.Spec.NodeName != "" {
				continue
			}
			if pod.Status.Phase == "" {
				pod.Status.Phase = corev1.PodPending
				pod.Status.Conditions = []corev1.PodCondition{{
					Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
					Reason: corev1.PodReasonUnschedulable, Message: message,
				}}
				require.NoError(t, c.Status().Update(t.Context(), pod))
			}
			pending = pod.DeepCopy()
		}
		return pending
	}

	t.Run("starved rollout drains idle old Fastlet and keeps surge", func(t *testing.T) {
		ctx := t.Context()
		r, c, pool, _, refresh := newMatrixHarness(t, 1, []string{"node-a"}, nil)
		key := poolRequest(pool)

		// First reconcile creates the current-template surge Pod.
		_, err := r.Reconcile(ctx, key)
		require.NoError(t, err)
		surge := markUnboundPending(t, c, pool.Namespace, "0/1 nodes are available: 1 Insufficient nvidia.com/gpu.")
		require.NotNil(t, surge)

		// Surge stays intact while the idle old Fastlet starts PlannedUpgrade drain without waiting on scale-down stabilization.
		refresh(0)
		_, err = r.Reconcile(ctx, key)
		require.NoError(t, err)
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(surge), &corev1.Pod{}))
		oldPod := getFastletPod(t, c, "fastlet-a")
		require.True(t, placement.PodDrainRequested(oldPod))
		require.Equal(t, placement.DrainReasonPlannedUpgrade, oldPod.Annotations[placement.AnnotationDrainReason])

		// Next reconcile deletes the drained old Fastlet and leaves only the surge Pod.
		_, err = r.Reconcile(ctx, key)
		require.NoError(t, err)
		require.True(t, apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(oldPod), &corev1.Pod{})))
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(surge), &corev1.Pod{}))
	})

	t.Run("starved rollout drains busy old Fastlet and waits until Sandbox exits", func(t *testing.T) {
		ctx := t.Context()
		r, c, pool, now, refresh := newMatrixHarness(t, 1, []string{"node-a"}, nil)
		key := poolRequest(pool)
		oldPod := getFastletPod(t, c, "fastlet-a")
		activeSandbox := assignedSandbox("gpu-busy", oldPod.Name, string(oldPod.UID))
		require.NoError(t, c.Create(ctx, &activeSandbox))
		refresh(1)

		_, err := r.Reconcile(ctx, key)
		require.NoError(t, err)
		surge := markUnboundPending(t, c, pool.Namespace, "0/1 nodes are available: 1 Insufficient nvidia.com/gpu.")
		require.NotNil(t, surge)

		// Even while busy, oldPod enters protected PlannedUpgrade drain so it stops admitting new Sandboxes.
		_, err = r.Reconcile(ctx, key)
		require.NoError(t, err)
		oldPod = getFastletPod(t, c, "fastlet-a")
		require.True(t, placement.PodDrainRequested(oldPod))
		require.Equal(t, placement.DrainReasonPlannedUpgrade, oldPod.Annotations[placement.AnnotationDrainReason])
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(surge), &corev1.Pod{}))

		// While the Sandbox is active, oldPod is kept alive and surge stays intact.
		_, err = r.Reconcile(ctx, key)
		require.NoError(t, err)
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(oldPod), &corev1.Pod{}))
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(surge), &corev1.Pod{}))

		// Once the Sandbox exits, oldPod is deleted and surge remains to claim the freed GPU.
		require.NoError(t, c.Delete(ctx, &activeSandbox))
		*now = now.Add(5 * time.Second)
		refresh(0)
		_, err = r.Reconcile(ctx, key)
		require.NoError(t, err)
		require.True(t, apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(oldPod), &corev1.Pod{})))
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(surge), &corev1.Pod{}))
	})

	t.Run("steady Pending Pod holds old Fastlet at replica floor", func(t *testing.T) {
		ctx := t.Context()
		r, c, pool, _, refresh := newMatrixHarness(t, 2, []string{"node-a"}, nil)
		key := poolRequest(pool)

		_, err := r.Reconcile(ctx, key)
		require.NoError(t, err)
		pending := markUnboundPending(t, c, pool.Namespace, "0/1 nodes are available: 1 Insufficient nvidia.com/gpu.")
		require.NotNil(t, pending)
		require.False(t, poolIsSurge(pending))

		refresh(0)
		_, err = r.Reconcile(ctx, key)
		require.NoError(t, err)
		require.False(t, placement.PodDrainRequested(getFastletPod(t, c, "fastlet-a")))
	})

	t.Run("starved rollout with non-zero buffer past startup grace still drains old Fastlet", func(t *testing.T) {
		ctx := t.Context()
		r, c, pool, now, refresh := newMatrixHarness(t, 1, []string{"node-a"}, nil)
		key := poolRequest(pool)
		require.NoError(t, c.Get(ctx, key.NamespacedName, pool))
		pool.Spec.Capacity.BufferMin = 1
		pool.Spec.Capacity.BufferMax = 1
		require.NoError(t, c.Update(ctx, pool))

		_, err := r.Reconcile(ctx, key)
		require.NoError(t, err)
		surge := markUnboundPending(t, c, pool.Namespace, "0/1 nodes are available: 1 Insufficient nvidia.com/gpu.")
		require.NotNil(t, surge)

		// Advance past defaultFastletStartupGrace (2m) so surge contributes zero free slots.
		*now = now.Add(5 * time.Minute)
		refresh(0)
		_, err = r.Reconcile(ctx, key)
		require.NoError(t, err)
		oldPod := getFastletPod(t, c, "fastlet-a")
		require.True(t, placement.PodDrainRequested(oldPod))
		require.Equal(t, placement.DrainReasonPlannedUpgrade, oldPod.Annotations[placement.AnnotationDrainReason])

		_, err = r.Reconcile(ctx, key)
		require.NoError(t, err)
		require.True(t, apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(oldPod), &corev1.Pod{})))
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(surge), &corev1.Pod{}))
	})

	t.Run("placement-blocked rollout preserves surge without draining or thrashing", func(t *testing.T) {
		ctx := t.Context()
		r, c, pool, now, refresh := newMatrixHarness(t, 1, []string{"node-a"}, map[string]string{"gpu-node": "node-b"})
		key := poolRequest(pool)

		_, err := r.Reconcile(ctx, key)
		require.NoError(t, err)
		surge := markUnboundPending(t, c, pool.Namespace, "0/1 nodes are available: 1 node(s) didn't match Pod's node affinity/selector.")
		require.NotNil(t, surge)

		_, err = r.Reconcile(ctx, key)
		require.NoError(t, err)
		*now = now.Add(2 * time.Minute)

		for range 3 {
			refresh(0)
			_, err = r.Reconcile(ctx, key)
			require.NoError(t, err)
			var pods corev1.PodList
			require.NoError(t, c.List(ctx, &pods, client.InNamespace(pool.Namespace)))
			require.Len(t, pods.Items, 2)
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(surge), &corev1.Pod{}))
			require.False(t, placement.PodDrainRequested(getFastletPod(t, c, "fastlet-a")))
		}
	})
}

func TestGPUResourcePoolDrainUsesCurrentReplacement(t *testing.T) {
	const shortage = "0/2 nodes are available: Insufficient nvidia.com/gpu."
	const unschedulable = "0/2 nodes are available: node is unschedulable."
	for _, tc := range []struct {
		name, pendingReason                            string
		start, cordoned, busy, covered, starting       bool
		wantStart, wantRecheck, wantDelete, wantCancel bool
	}{
		{name: "second replacement needs the old GPU", pendingReason: shortage, start: true, wantStart: true, wantDelete: true},
		{name: "unusable node prevents starting", pendingReason: shortage, start: true, cordoned: true},
		{name: "cordon cancels a busy GPU drain", pendingReason: shortage, cordoned: true, busy: true, wantRecheck: true, wantCancel: true},
		{name: "lost shortage cancels the drain", pendingReason: unschedulable, wantRecheck: true, wantCancel: true},
		{name: "covered busy Fastlet stays draining", covered: true, busy: true},
		{name: "drain waits for replacement startup", starting: true, busy: true, wantRecheck: true},
		{name: "fresh replica floor prevents deletion", wantRecheck: true, wantCancel: true},
		{name: "unrelated Pending Pod cannot block a covered deletion", pendingReason: unschedulable, covered: true, wantRecheck: true, wantDelete: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			r, c, _, pool := newDrainHarness(t, nil)
			pool.Spec.SandboxResources = resourceAwareScalingPool().Spec.SandboxResources
			pool.Spec.SandboxResources.GPUs = 1
			pool.Spec.MaxSandboxesPerPod = 1
			pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 2, PoolMax: 2, BufferMin: 2, BufferMax: 2}
			old, first := getFastletPod(t, c, "fastlet-a"), getFastletPod(t, c, "fastlet-b")
			old.Spec.NodeName, first.Spec.NodeName = "node-a", "node-b"
			old.Spec.Containers = []corev1.Container{{Name: "fastlet", Resources: gpuRequests("1")}}
			old.Annotations = map[string]string{placement.AnnotationPodTemplateHash: "old"}
			first.Annotations = map[string]string{placement.AnnotationPodTemplateHash: "new"}
			if !tc.start {
				old.Annotations[placement.AnnotationDraining] = "true"
				old.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonPlannedUpgrade
				old.Annotations[placement.AnnotationDrainID], old.Annotations[placement.AnnotationDrainAckedID] = "upgrade", "upgrade"
			}
			if tc.covered {
				first.Annotations[annotationPoolAdoption] = poolAdoptionKey(old.UID, "upgrade")
			}
			for _, pod := range []*corev1.Pod{old, first} {
				require.NoError(t, ctrl.SetControllerReference(pool, pod, r.Scheme))
				require.NoError(t, c.Update(ctx, pod))
			}
			if tc.start || tc.cordoned {
				require.NoError(t, c.Create(ctx, &corev1.Node{
					ObjectMeta: metav1.ObjectMeta{Name: old.Spec.NodeName},
					Spec:       corev1.NodeSpec{Unschedulable: tc.cordoned},
					Status: corev1.NodeStatus{
						Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
						Allocatable: corev1.ResourceList{nvidiaGPU: resource.MustParse("1"), corev1.ResourcePods: resource.MustParse("10")},
					},
				}))
			}
			if tc.pendingReason != "" || tc.starting {
				second := fastletPod("replacement", "replacement-uid", "")
				second.Annotations = map[string]string{placement.AnnotationPodTemplateHash: "new"}
				second.Spec.Containers = []corev1.Container{{Name: "fastlet", Resources: gpuRequests("1")}}
				second.Status.Phase = corev1.PodPending
				if tc.starting {
					second.Spec.NodeName = "node-c"
				} else {
					second.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
						Reason: corev1.PodReasonUnschedulable, Message: tc.pendingReason}}
				}
				require.NoError(t, ctrl.SetControllerReference(pool, second, r.Scheme))
				require.NoError(t, c.Create(ctx, second))
			}
			if tc.busy {
				sandbox := assignedSandbox("gpu-busy", old.Name, string(old.UID))
				require.NoError(t, c.Create(ctx, &sandbox))
			}
			now := time.Now()
			registry := placement.NewInMemoryRegistry()
			r.Now, r.Registry = func() time.Time { return now }, registry
			for _, pod := range []*corev1.Pod{old, first} {
				info := resourceAwareControllerFastlet(pod.Name, string(pod.UID), 0, fastletapi.AdmissionStateOpen, now)
				info.Admission.Capacity = 1
				seedControllerRegistry(t, registry, info)
			}
			snapshot, err := r.resourcePoolRemovalSnapshot(ctx, resourcePoolSnapshot{pool: pool, revision: "new"}, true)
			require.NoError(t, err)
			require.EqualValues(t, 1, snapshot.readyTargets())
			capacity := snapshot.planCapacity(r, nil)
			plan, err := r.planResourcePoolUpgrade(snapshot, capacity)
			require.NoError(t, err)
			require.NoError(t, r.planGPUStarvedResourceUpgrade(ctx, snapshot, nil, capacity, &plan))
			require.Equal(t, tc.wantStart, plan.action.kind == poolStartDrain)
			require.Equal(t, tc.wantRecheck, len(plan.advance) > 0)
			if tc.wantStart || tc.wantRecheck {
				allow, cancel, err := r.gpuResourcePoolUpgradeDeleteAllowed(ctx, snapshot, old)
				require.NoError(t, err)
				require.Equal(t, tc.wantDelete, allow)
				require.Equal(t, tc.wantCancel, cancel)
			}
		})
	}
}

func TestGPUResourcePoolUpgradeDeleteIgnoresUnownedPendingPod(t *testing.T) {
	ctx := t.Context()
	r, c, _, pool := newDrainHarness(t, nil)
	pool.Spec.SandboxResources.GPUs = 1
	now := time.Now()
	r.Now = func() time.Time { return now }

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
		Status: corev1.NodeStatus{
			Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			Allocatable: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1"), corev1.ResourcePods: resource.MustParse("10")},
		},
	}
	require.NoError(t, c.Create(ctx, node))

	oldPod := getFastletPod(t, c, "fastlet-a")
	oldPod.Annotations = map[string]string{placement.AnnotationPodTemplateHash: "old"}
	oldPod.Spec.NodeName = "node-a"
	oldPod.Spec.Containers = []corev1.Container{{Name: "fastlet", Resources: gpuRequests("1")}}
	require.NoError(t, ctrl.SetControllerReference(pool, oldPod, r.Scheme))
	require.NoError(t, c.Update(ctx, oldPod))

	// Remove the second fixture Pod and create an unowned Pod carrying the same Pool labels and revision.
	require.NoError(t, c.Delete(ctx, getFastletPod(t, c, "fastlet-b")))
	unowned := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "foreign-pending",
			Namespace:   pool.Namespace,
			Labels:      poolLabels(pool.Name),
			Annotations: map[string]string{placement.AnnotationPodTemplateHash: "new"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "fastlet", Resources: gpuRequests("1")}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{{
				Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
				Reason: corev1.PodReasonUnschedulable, Message: "0/1 nodes are available: 1 Insufficient nvidia.com/gpu.",
			}},
		},
	}
	require.NoError(t, c.Create(ctx, unowned))

	snap := resourcePoolSnapshot{pool: pool, revision: "new"}
	allowDelete, shouldCancel, err := r.gpuResourcePoolUpgradeDeleteAllowed(ctx, snap, oldPod)
	require.NoError(t, err)
	require.False(t, allowDelete, "unowned Pending Pod must not authorize deleting the old Fastlet")
	require.True(t, shouldCancel)

	// Once the Pending replacement is controlled by this Pool, deletion is allowed.
	require.NoError(t, ctrl.SetControllerReference(pool, unowned, r.Scheme))
	require.NoError(t, c.Update(ctx, unowned))
	allowDelete, shouldCancel, err = r.gpuResourcePoolUpgradeDeleteAllowed(ctx, snap, oldPod)
	require.NoError(t, err)
	require.True(t, allowDelete)
	require.False(t, shouldCancel)
}
