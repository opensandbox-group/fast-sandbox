package reconciler

import (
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

			_, _, err := r.reconcileDraining(t.Context(), pool, []corev1.Pod{*oldPod, *newPod}, nil, 1, "new", false, nil, nil, now)
			require.NoError(t, err)
			oldPod = getFastletPod(t, c, "fastlet-a")
			require.Equal(t, tc.wantDrain, placement.PodDrainRequested(oldPod))
			if !tc.wantDrain {
				return
			}
			require.Equal(t, placement.DrainReasonPlannedUpgrade, oldPod.Annotations[placement.AnnotationDrainReason])
			now = now.Add(2 * time.Second)
			active := []apiv1alpha2.Sandbox{assignedSandbox("sandbox-a", oldPod.Name, string(oldPod.UID))}
			_, _, err = r.reconcileDraining(t.Context(), pool, []corev1.Pod{*oldPod, *newPod}, active, 1, "new", false, nil, nil, now)
			require.NoError(t, err)
			oldPod = getFastletPod(t, c, "fastlet-a")
			_, _, err = r.reconcileDraining(t.Context(), pool, []corev1.Pod{*oldPod, *newPod}, nil, 1, "new", false, nil, nil, now)
			require.NoError(t, err)
			require.True(t, apierrors.IsNotFound(c.Get(t.Context(), client.ObjectKeyFromObject(oldPod), &corev1.Pod{})))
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
			_, _, err := r.reconcileDraining(ctx, pool, pods, nil, 1, "new", false, nil, observed, now)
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

func TestResourceAwareGPUCapacityIncreaseAllowsScaleToZeroWithPendingPod(t *testing.T) {
	ctx := t.Context()
	r, c, drainer, pool := newDrainHarness(t, nil)
	drainer.respond = func(req *fastletapi.SetDrainingRequest) *fastletapi.SetDrainingResponse {
		return &fastletapi.SetDrainingResponse{
			Draining: req.Draining, DrainID: req.DrainID, FastletPodUID: req.FastletPodUID, RuntimeReady: true,
			Admission: &fastletapi.AdmissionStatus{
				Capacity: 1, Used: 0,
				Resources: &fastletapi.ResourceAdmissionStatus{
					Version: "v2", Epoch: "boot-a", Revision: 1, State: fastletapi.AdmissionStateOpen,
					Capacity:  fastletapi.SandboxResourceVector{CPU: "1", Memory: "2Gi"},
					Committed: fastletapi.SandboxResourceVector{CPU: "0", Memory: "0"},
				},
			},
		}
	}
	now := time.Date(2026, 12, 1, 16, 0, 0, 0, time.UTC)
	r.Now = func() time.Time { return now }
	r.ResourceScaleDownStabilization = time.Minute

	profile := apiv1alpha2.NewResourceAwareSandboxResourceProfile(
		resource.MustParse("500m"), resource.MustParse("1Gi"),
		resource.MustParse("1"), resource.MustParse("1"), 64,
	)
	profile.GPUs = 1
	pool.Spec.SandboxResources = profile
	pool.Spec.MaxSandboxesPerPod = 2
	pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 0, PoolMax: 4, BufferMin: 0, BufferMax: 0}
	require.NoError(t, c.Update(ctx, pool))

	owner := *metav1.NewControllerRef(pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))
	oldPod := getFastletPod(t, c, "fastlet-a")
	oldPod.OwnerReferences = []metav1.OwnerReference{owner}
	oldPod.Spec.NodeName = "node-a"
	oldPod.Spec.Containers = []corev1.Container{{Name: "fastlet", Resources: gpuRequests("1")}}
	require.NoError(t, c.Update(ctx, oldPod))

	pendingPod := getFastletPod(t, c, "fastlet-b")
	pendingPod.OwnerReferences = []metav1.OwnerReference{owner}
	pendingPod.Spec.NodeName = ""
	pendingPod.Spec.Containers = []corev1.Container{{Name: "fastlet", Resources: gpuRequests("1")}}
	require.NoError(t, c.Update(ctx, pendingPod))
	pendingPod.Status.Phase = corev1.PodPending
	pendingPod.Status.Conditions = []corev1.PodCondition{{
		Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
		Reason: corev1.PodReasonUnschedulable, Message: "0/1 nodes are available: 1 Insufficient nvidia.com/gpu.",
	}}
	require.NoError(t, c.Status().Update(ctx, pendingPod))

	registry := placement.NewInMemoryRegistry()
	r.Registry = registry
	info := placement.FastletInfo{
		ID: placement.FastletID(oldPod.Name), Namespace: oldPod.Namespace, PoolName: pool.Name,
		PodName: oldPod.Name, PodUID: string(oldPod.UID), NodeName: "node-a",
		PodReady: true, RuntimeReady: true, InfraReady: true,
		ResourceCapacity: placement.ResourceDemand{
			CPU: resource.MustParse("1"), Memory: resource.MustParse("2Gi"),
		},
	}
	registry.UpsertPod(info)
	var seq uint64
	seedIdle := func(ts time.Time) {
		seq++
		require.NoError(t, registry.ApplyHeartbeat(info.ID, info.PodUID, &fastletapi.HeartbeatResponse{
			FastletStatus: fastletapi.FastletStatus{
				FastletPodUID: info.PodUID, RuntimeReady: true, InfraReady: true,
				Admission: fastletapi.AdmissionStatus{
					Capacity: 1, Used: 0,
					Resources: &fastletapi.ResourceAdmissionStatus{
						Version: "v2", Epoch: "boot-a", Revision: seq, State: fastletapi.AdmissionStateOpen,
						Capacity:  fastletapi.SandboxResourceVector{CPU: "1", Memory: "2Gi"},
						Committed: fastletapi.SandboxResourceVector{CPU: "0", Memory: "0"},
					},
				},
			},
			Sequence: seq, Cache: fastletapi.CacheSnapshot{Epoch: "test", Revision: seq, Full: true, Complete: true},
		}, ts))
	}
	seedIdle(now)

	key := client.ObjectKeyFromObject(pool)
	// First reconcile records the scale-down candidate without resetting desiredPods to 2.
	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	require.NoError(t, err)

	// After stabilization elapses, the unbound Pending Pod is removed first (2 -> 1).
	now = now.Add(2 * time.Minute)
	seedIdle(now)
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	require.True(t, apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(pendingPod), &corev1.Pod{})))

	// Next reconciles drain and delete the remaining idle old Fastlet (1 -> 0).
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	require.True(t, placement.PodDrainRequested(getFastletPod(t, c, oldPod.Name)))
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	require.NoError(t, err)

	var pods corev1.PodList
	require.NoError(t, c.List(ctx, &pods, client.InNamespace(pool.Namespace)))
	require.Empty(t, pods.Items, "ResourceAware GPU Pool with Pending Pod must scale cleanly to zero")

	// Restoring replica capacity after reaching zero now creates a 2-GPU Fastlet.
	require.NoError(t, c.Get(ctx, key, pool))
	pool.Spec.Capacity.PoolMin = 1
	require.NoError(t, c.Update(ctx, pool))
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	require.NoError(t, c.List(ctx, &pods, client.InNamespace(pool.Namespace)))
	require.Len(t, pods.Items, 1)
	requested := pods.Items[0].Spec.Containers[0].Resources.Requests[nvidiaGPU]
	require.EqualValues(t, 2, requested.Value())
}

func TestGPUBlockedUpgradeAllowsScaleToZero(t *testing.T) {
	ctx := t.Context()
	r, c, _, pool := newDrainHarness(t, nil)
	now := time.Now()
	r.Now = func() time.Time { return now }
	pool.Spec.SandboxResources.GPUs = 1
	pool.Spec.Capacity.PoolMin = 1
	require.NoError(t, c.Update(ctx, pool))

	owner := *metav1.NewControllerRef(pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))
	oldPod := getFastletPod(t, c, "fastlet-a")
	oldPod.OwnerReferences = []metav1.OwnerReference{owner}
	oldPod.Spec.NodeName = "node-a"
	oldPod.Spec.Containers = []corev1.Container{{Name: "fastlet", Resources: gpuRequests("1")}}
	require.NoError(t, c.Update(ctx, oldPod))

	newPod := getFastletPod(t, c, "fastlet-b")
	newPod.Annotations = map[string]string{placement.AnnotationPodTemplateHash: "new"}
	newPod.OwnerReferences = []metav1.OwnerReference{owner}
	newPod.Spec.NodeName = ""
	newPod.Spec.Containers = []corev1.Container{{Name: "fastlet", Resources: gpuRequests("1")}}
	require.NoError(t, c.Update(ctx, newPod))
	newPod.Status.Phase = corev1.PodPending
	newPod.Status.Conditions = []corev1.PodCondition{{
		Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
		Reason: corev1.PodReasonUnschedulable, Message: "0/1 nodes are available: 1 Insufficient nvidia.com/gpu.",
	}}
	require.NoError(t, c.Status().Update(ctx, newPod))

	// A concurrent scheduler binding observed on DurableReader must prevent direct deletion.
	boundFresh := newPod.DeepCopy()
	boundFresh.Spec.NodeName = "node-b"
	require.NoError(t, c.Update(ctx, boundFresh))
	staleArg := newPod.DeepCopy()
	res, handled, err := r.reconcileDraining(ctx, pool, []corev1.Pod{*oldPod, *staleArg}, nil, 0, "new", false, nil, nil, now)
	require.NoError(t, err)
	require.True(t, handled)
	require.True(t, res.Requeue)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(newPod), &corev1.Pod{}))

	// Reset newPod to unbound Pending and scale down to zero.
	boundFresh.Spec.NodeName = ""
	require.NoError(t, c.Update(ctx, boundFresh))
	_, handled, err = r.reconcileDraining(ctx, pool, []corev1.Pod{*oldPod, *boundFresh}, nil, 0, "new", false, nil, nil, now)
	require.NoError(t, err)
	require.True(t, handled)
	require.True(t, apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(newPod), &corev1.Pod{})))

	oldPod = getFastletPod(t, c, "fastlet-a")
	require.True(t, placement.PodDrainRequested(oldPod))
	require.Equal(t, placement.DrainReasonScaleDown, oldPod.Annotations[placement.AnnotationDrainReason])

	_, handled, err = r.reconcileDraining(ctx, pool, []corev1.Pod{*oldPod}, nil, 0, "new", false, nil, nil, now)
	require.NoError(t, err)
	require.True(t, handled)
	var remaining corev1.PodList
	require.NoError(t, c.List(ctx, &remaining, client.InNamespace(pool.Namespace)))
	require.Empty(t, remaining.Items)
}

func TestGPUPendingScaleDownKeepsForeignPodsAndCurrentSurge(t *testing.T) {
	ctx := t.Context()
	r, c, _, pool := newDrainHarness(t, nil)
	pool.Spec.SandboxResources.GPUs = 1
	owner := *metav1.NewControllerRef(pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))
	bound := getFastletPod(t, c, "fastlet-a")
	bound.Spec.NodeName = "node-a"
	bound.OwnerReferences = []metav1.OwnerReference{owner}
	require.NoError(t, c.Update(ctx, bound))

	addPending := func(name, revision string, owned bool) corev1.Pod {
		t.Helper()
		pod := fastletPod(name, name+"-uid", "")
		pod.Annotations = map[string]string{placement.AnnotationPodTemplateHash: revision}
		pod.Status.Phase = corev1.PodPending
		if owned {
			pod.OwnerReferences = []metav1.OwnerReference{owner}
		}
		require.NoError(t, c.Create(ctx, pod))
		return *pod
	}
	surge := addPending("current-surge", "new", true)
	obsolete := addPending("obsolete-pending", "old", true)
	foreign := addPending("foreign-pending", "new", false)

	_, _, err := r.removeUnboundPendingReplacements(ctx, pool, []corev1.Pod{*bound, surge, obsolete, foreign}, 2, "new", true, nil)
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(&foreign), &corev1.Pod{}))
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(&surge), &corev1.Pod{}))
	require.True(t, apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(&obsolete), &corev1.Pod{})))

	second := getFastletPod(t, c, "fastlet-b")
	second.Spec.NodeName = "node-b"
	second.OwnerReferences = []metav1.OwnerReference{owner}
	require.NoError(t, c.Update(ctx, second))

	pods := []corev1.Pod{*bound, *second, surge}
	active := map[string]int{podIdentity(&surge): 1}
	remaining, requeue, err := r.removeUnboundPendingReplacements(ctx, pool, pods, 1, "new", true, active)
	require.NoError(t, err)
	require.False(t, requeue)
	require.Len(t, remaining, 3)

	_, handled, err := r.reconcileDraining(ctx, pool, pods, nil, 1, "new", false, nil, nil, time.Now())
	require.NoError(t, err)
	require.True(t, handled)
	require.True(t, apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(&surge), &corev1.Pod{})))
	bound = getFastletPod(t, c, bound.Name)
	second = getFastletPod(t, c, second.Name)
	require.Equal(t, placement.DrainReasonScaleDown, bound.Annotations[placement.AnnotationDrainReason])
	require.False(t, placement.PodDrainRequested(second))

	_, handled, err = r.reconcileDraining(ctx, pool, []corev1.Pod{*bound, *second}, nil, 1, "new", false, nil, nil, time.Now())
	require.NoError(t, err)
	require.True(t, handled)
	require.True(t, apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(bound), &corev1.Pod{})))
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(second), &corev1.Pod{}))
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(&foreign), &corev1.Pod{}))

	// Resource-aware scaling can select a removal even when the target equals
	// the number of bound Pods. Cancel the unbound Pod before draining one.
	surge = addPending("resource-aware-surge", "new", true)
	_, _, err = r.reconcileDraining(ctx, pool, []corev1.Pod{*second, surge}, nil, 1, "new", true, []string{podIdentity(second)}, nil, time.Now())
	require.NoError(t, err)
	require.True(t, apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(&surge), &corev1.Pod{})))
	require.False(t, placement.PodDrainRequested(getFastletPod(t, c, second.Name)))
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
