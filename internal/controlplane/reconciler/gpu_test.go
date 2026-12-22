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
	"fast-sandbox/internal/runtimeenv"
)

func reconcileSlotBasedGPUUpgradeForTest(
	ctx context.Context, r *SandboxPoolReconciler, pool *apiv1alpha2.SandboxPool, pods []corev1.Pod,
	sandboxes []apiv1alpha2.Sandbox, desiredPods int32, desiredHash string,
	observed map[string]placement.FastletInfo, now time.Time,
) (slotBasedUpgradePlan, error) {
	demand := poolDemand{sandboxes: sandboxes, observedFastlets: observed, observedAt: now}
	upgradeDraining := slices.ContainsFunc(pods, func(p corev1.Pod) bool {
		return placement.PodDrainRequested(&p) && p.Annotations[placement.AnnotationDrainReason] == placement.DrainReasonPlannedUpgrade
	})
	upgrade := r.planSlotBasedUpgrade(pool, pods, desiredHash, desiredPods, demand, upgradeDraining)
	if upgrade.replacement != nil {
		return upgrade, r.startDrain(ctx, upgrade.replacement, placement.DrainReasonPlannedUpgrade)
	}
	drainPlan := slotBasedDrainPlan{desiredPods: desiredPods, waitingForUpgrade: upgrade.waiting}
	_, _, err := r.reconcileSlotBasedDrains(ctx, pool, pods, demand, drainPlan)
	return upgrade, err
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
			r.DrainTimeout = time.Second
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
			upgrade, err := reconcileSlotBasedGPUUpgradeForTest(ctx, r, pool, pods, nil, 1, "new", observed, now)
			require.NoError(t, err)
			require.Equal(t, tc.wantDrain, upgrade.publishRevision)
			old = getFastletPod(t, c, old.Name)
			require.Equal(t, tc.wantDrain, placement.PodDrainRequested(old))
			if !tc.wantDrain {
				return
			}
			// SlotBased GPU planned upgrades must not delete an occupied Fastlet on drain timeout.
			now = now.Add(2 * time.Second)
			active := []apiv1alpha2.Sandbox{assignedSandbox("sandbox-a", old.Name, string(old.UID))}
			_, err = reconcileSlotBasedGPUUpgradeForTest(ctx, r, pool, []corev1.Pod{*old, *next}, active, 1, "new", observed, now)
			require.NoError(t, err)
			old = getFastletPod(t, c, old.Name)
			_, err = reconcileSlotBasedGPUUpgradeForTest(ctx, r, pool, []corev1.Pod{*old, *next}, nil, 1, "new", observed, now)
			require.NoError(t, err)
			require.True(t, apierrors.IsNotFound(c.Get(ctx, client.ObjectKeyFromObject(old), &corev1.Pod{})))
		})
	}
}

func TestGPULeaseMountRejectsSubPathAndMismatchedHostPathType(t *testing.T) {
	dirOrCreate := corev1.HostPathDirectoryOrCreate
	wrongType := corev1.HostPathDirectory
	plan := runtimeenv.ResolvedRuntimePlan{Kubelet: runtimeenv.KubeletEnvironment{Root: "/var/lib/kubelet"}}

	newPodSpec := func(hpType *corev1.HostPathType, subPath, subPathExpr string) *corev1.PodSpec {
		return &corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name:         "gpu-leases",
				VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: runtimecatalog.GPUStateRoot, Type: hpType}},
			}},
			Containers: []corev1.Container{{
				Name: "fastlet",
				VolumeMounts: []corev1.VolumeMount{{
					Name:        "gpu-leases",
					MountPath:   runtimecatalog.GPUStateRoot,
					SubPath:     subPath,
					SubPathExpr: subPathExpr,
				}},
			}},
		}
	}

	pool := resourceAwareScalingPool()
	pool.Spec.Runtime = apiv1alpha2.RuntimeContainer
	pool.Spec.SandboxResources.GPUs = 1
	pool.Spec.FastletTemplate.Spec.Containers = []corev1.Container{{Name: "fastlet"}}

	require.NoError(t, applyGPUResources(pool, plan, newPodSpec(&dirOrCreate, "", "")))

	for _, tc := range []struct {
		name        string
		hpType      *corev1.HostPathType
		subPath     string
		subPathExpr string
		wantErr     string
	}{
		{name: "subPath", hpType: &dirOrCreate, subPath: "pool-a", wantErr: "conflicts with runtime mount"},
		{name: "subPathExpr", hpType: &dirOrCreate, subPathExpr: "$(POD_UID)", wantErr: "conflicts with runtime mount"},
		{name: "nil hostPath type", hpType: nil, wantErr: "conflicts with runtime host path"},
		{name: "mismatched hostPath type", hpType: &wrongType, wantErr: "conflicts with runtime host path"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := applyGPUResources(pool, plan, newPodSpec(tc.hpType, tc.subPath, tc.subPathExpr))
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestGPUPoolRejectsPerPodAllocationChangeWhileActive(t *testing.T) {
	newPool := func(gpus, maxPerPod int32) *apiv1alpha2.SandboxPool {
		pool := resourceAwareScalingPool()
		pool.UID = "pool-a-uid"
		pool.Spec.SandboxResources.GPUs = gpus
		pool.Spec.MaxSandboxesPerPod = maxPerPod
		return pool
	}
	newControlledPod := func(pool *apiv1alpha2.SandboxPool, gpus string, controlled bool) corev1.Pod {
		pod := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "fastlet-a", Namespace: "default"},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "fastlet"}}},
		}
		if controlled {
			pod.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))}
		}
		if gpus != "" {
			pod.Spec.Containers[0].Resources.Requests = corev1.ResourceList{nvidiaGPU: resource.MustParse(gpus)}
		}
		return pod
	}

	t.Run("validateActiveGPUAllocation", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			pool    *apiv1alpha2.SandboxPool
			pods    func(*apiv1alpha2.SandboxPool) []corev1.Pod
			wantErr string
		}{
			{
				name: "CPU pool allows maxSandboxesPerPod change",
				pool: newPool(0, 4),
				pods: func(p *apiv1alpha2.SandboxPool) []corev1.Pod { return []corev1.Pod{newControlledPod(p, "", true)} },
			},
			{
				name: "GPU pool matching allocation allowed",
				pool: newPool(1, 2),
				pods: func(p *apiv1alpha2.SandboxPool) []corev1.Pod { return []corev1.Pod{newControlledPod(p, "2", true)} },
			},
			{
				name:    "GPU pool blocks maxSandboxesPerPod increase",
				pool:    newPool(1, 2),
				pods:    func(p *apiv1alpha2.SandboxPool) []corev1.Pod { return []corev1.Pod{newControlledPod(p, "1", true)} },
				wantErr: "from 1 to 2",
			},
			{
				name:    "GPU pool blocks gpus increase",
				pool:    newPool(2, 1),
				pods:    func(p *apiv1alpha2.SandboxPool) []corev1.Pod { return []corev1.Pod{newControlledPod(p, "1", true)} },
				wantErr: "from 1 to 2",
			},
			{
				name:    "GPU to CPU change blocked while GPU pods active",
				pool:    newPool(0, 1),
				pods:    func(p *apiv1alpha2.SandboxPool) []corev1.Pod { return []corev1.Pod{newControlledPod(p, "1", true)} },
				wantErr: "from 1 to 0",
			},
			{
				name:    "CPU to GPU change blocked while CPU pods active",
				pool:    newPool(1, 1),
				pods:    func(p *apiv1alpha2.SandboxPool) []corev1.Pod { return []corev1.Pod{newControlledPod(p, "", true)} },
				wantErr: "from 0 to 1",
			},
			{
				name: "GPU pool with empty or uncontrolled pods allowed",
				pool: newPool(1, 2),
				pods: func(p *apiv1alpha2.SandboxPool) []corev1.Pod { return []corev1.Pod{newControlledPod(p, "1", false)} },
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				err := validateActiveGPUAllocation(tc.pool, tc.pods(tc.pool))
				if tc.wantErr == "" {
					require.NoError(t, err)
					return
				}
				require.ErrorContains(t, err, tc.wantErr)
			})
		}
	})

	t.Run("Reconcile blocks and recovers cleanly", func(t *testing.T) {
		ctx := t.Context()
		r, c, _, pool := newDrainHarness(t, nil)
		require.NoError(t, c.Delete(ctx, getFastletPod(t, c, "fastlet-b")))

		pod := getFastletPod(t, c, "fastlet-a")
		pod.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))}
		pod.Spec.Containers = []corev1.Container{{
			Name:      "fastlet",
			Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{nvidiaGPU: resource.MustParse("1")}},
		}}
		require.NoError(t, c.Update(ctx, pod))

		pool.Spec.SandboxResources.GPUs = 1
		pool.Spec.MaxSandboxesPerPod = 2
		require.NoError(t, c.Update(ctx, pool))

		req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(pool)}
		res, err := r.Reconcile(ctx, req)
		require.NoError(t, err)
		require.Equal(t, 30*time.Second, res.RequeueAfter)

		var updated apiv1alpha2.SandboxPool
		require.NoError(t, c.Get(ctx, req.NamespacedName, &updated))
		cond := apiMeta.FindStatusCondition(updated.Status.Conditions, apiv1alpha2.PoolConditionRuntimeReady)
		require.NotNil(t, cond)
		require.Equal(t, metav1.ConditionFalse, cond.Status)
		require.Equal(t, apiv1alpha2.ReasonResourceProfileInvalid, cond.Reason)
		require.Contains(t, cond.Message, "cannot change per-Pod GPU allocation from 1 to 2")

		var pods corev1.PodList
		require.NoError(t, c.List(ctx, &pods, client.InNamespace(pool.Namespace)))
		require.Len(t, pods.Items, 1)
		require.Equal(t, "fastlet-a", pods.Items[0].Name)
		require.False(t, placement.PodDrainRequested(&pods.Items[0]))
		require.Nil(t, pods.Items[0].DeletionTimestamp)

		registry := placement.NewInMemoryRegistry()
		r.Registry = registry
		seedControllerRegistry(t, registry, placement.FastletInfo{
			ID: placement.FastletID(pod.Name), Namespace: pod.Namespace, PoolName: pool.Name,
			PodName: pod.Name, PodUID: string(pod.UID), PodReady: true, RuntimeReady: true,
			InfraReady: true, LastHeartbeat: time.Now(),
		})

		updated.Spec.MaxSandboxesPerPod = 1
		require.NoError(t, c.Update(ctx, &updated))
		_, err = r.Reconcile(ctx, req)
		require.NoError(t, err)

		require.NoError(t, c.Get(ctx, req.NamespacedName, &updated))
		cond = apiMeta.FindStatusCondition(updated.Status.Conditions, apiv1alpha2.PoolConditionRuntimeReady)
		require.NotNil(t, cond)
		require.Equal(t, metav1.ConditionTrue, cond.Status)
		require.Equal(t, apiv1alpha2.ReasonRuntimeAvailable, cond.Reason)
	})

	t.Run("CPU-only pool rejects manual GPU on first Reconcile", func(t *testing.T) {
		ctx := t.Context()
		r, c, _, pool := newDrainHarness(t, nil)
		require.NoError(t, c.Delete(ctx, getFastletPod(t, c, "fastlet-a")))
		require.NoError(t, c.Delete(ctx, getFastletPod(t, c, "fastlet-b")))

		pool.Spec.SandboxResources.GPUs = 0
		pool.Spec.FastletTemplate.Spec.Containers[0].Resources = corev1.ResourceRequirements{
			Requests: corev1.ResourceList{nvidiaGPU: resource.MustParse("1")},
		}
		require.NoError(t, c.Update(ctx, pool))

		req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(pool)}
		res, err := r.Reconcile(ctx, req)
		require.NoError(t, err)
		require.Equal(t, 30*time.Second, res.RequeueAfter)

		var updated apiv1alpha2.SandboxPool
		require.NoError(t, c.Get(ctx, req.NamespacedName, &updated))
		cond := apiMeta.FindStatusCondition(updated.Status.Conditions, apiv1alpha2.PoolConditionRuntimeReady)
		require.NotNil(t, cond)
		require.Equal(t, metav1.ConditionFalse, cond.Status)
		require.Equal(t, apiv1alpha2.ReasonResourceProfileInvalid, cond.Reason)
		require.Contains(t, cond.Message, "do not set it on container \"fastlet\"")

		var pods corev1.PodList
		require.NoError(t, c.List(ctx, &pods, client.InNamespace(pool.Namespace)))
		require.Empty(t, pods.Items)
	})
}
