package reconciler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/yaml"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/componentlog"
	orchestration "fast-sandbox/internal/controlplane/orchestrator"
	"fast-sandbox/internal/controlplane/placement"
	"fast-sandbox/internal/fastlet/podcgroup"
	"fast-sandbox/internal/fastletauth"
	"fast-sandbox/internal/fastletsettings"
	"fast-sandbox/internal/nodecleanup"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	"fast-sandbox/internal/runtimeenv"
)

func resourcePoolSnapshotForTest(pool *apiv1alpha2.SandboxPool, pods []corev1.Pod, demand poolDemand) resourcePoolSnapshot {
	const revision = "desired-template"
	pool = pool.DeepCopy()
	if pool.UID == "" {
		pool.UID = "pool-uid"
	}
	children := make([]corev1.Pod, 0, len(pods))
	for i := range pods {
		pod := pods[i].DeepCopy()
		pod.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))}
		if pod.Annotations == nil {
			pod.Annotations = map[string]string{}
		}
		if pod.Annotations[placement.AnnotationPodTemplateHash] == "" {
			pod.Annotations[placement.AnnotationPodTemplateHash] = revision
		}
		children = append(children, *pod)
	}
	desired := surgeTestPod("desired", revision, false)
	return makeResourcePoolSnapshot(pool, children, &desired, resourceAwareCommitmentCapacity(pool), demand)
}

func defaultSandboxDemandForTest(pool *apiv1alpha2.SandboxPool) placement.ResourceDemand {
	requests, _ := pool.Spec.SandboxResources.RequestResources()
	return placement.ResourceDemand{CPU: requests.CPU, Memory: requests.Memory}
}

func TestRegistryConfigCompilesSameNamespaceSecretsAndPreservesLastValidConfiguration(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "tenant-a", UID: types.UID("pool-a-uid")},
	}
	source := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: registryconfig.ConfigMapName, Namespace: "tenant-a"},
		Data: map[string]string{registryconfig.ConfigMapKey: `
registries:
  - host: registry.example.com
    repositoryPrefix: team-a
    secretRef:
      name: registry-team-a
`},
	}
	credential := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "registry-team-a", Namespace: "tenant-a"},
		Type:       corev1.SecretTypeDockerConfigJson,
		Data: map[string][]byte{corev1.DockerConfigJsonKey: []byte(
			`{"auths":{"registry.example.com":{"username":"alice","password":"secret"}}}`,
		)},
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pool, source, credential).Build()
	reconciler := &SandboxPoolReconciler{Client: k8sClient, Scheme: scheme}

	compiled, err := reconciler.ensureRegistrySecret(context.Background(), pool)
	require.NoError(t, err)
	selected, found := compiled.Match("registry.example.com/team-a/runner:v1")
	require.True(t, found)
	require.Equal(t, "alice", selected.Username)
	var projected corev1.Secret
	require.NoError(t, k8sClient.Get(context.Background(), client.ObjectKey{
		Namespace: "tenant-a", Name: registrySecretName("pool-a"),
	}, &projected))
	previous := append([]byte(nil), projected.Data[registryconfig.SecretKey]...)

	source.Data[registryconfig.ConfigMapKey] = "registries:\n  - unexpected: value\n"
	require.NoError(t, k8sClient.Update(context.Background(), source))
	_, err = reconciler.ensureRegistrySecret(context.Background(), pool)
	require.ErrorContains(t, err, "unexpected")
	require.NoError(t, k8sClient.Get(context.Background(), client.ObjectKey{
		Namespace: "tenant-a", Name: registrySecretName("pool-a"),
	}, &projected))
	require.Equal(t, previous, projected.Data[registryconfig.SecretKey], "an invalid update must retain the last compiled Secret")
}

func TestPoolRegistryConditionConvergesWithoutRepeatedStatusWrites(t *testing.T) {
	for _, test := range []struct {
		name                 string
		fastlet              bool
		infraInvalid         bool
		initialRegistryValid bool
	}{
		{name: "empty pool"},
		{name: "existing fastlet", fastlet: true},
		{name: "registry recovered with invalid infra", infraInvalid: true, fastlet: true},
		{name: "new pool with invalid infra", infraInvalid: true, initialRegistryValid: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			scheme := runtime.NewScheme()
			require.NoError(t, apiv1alpha2.AddToScheme(scheme))
			require.NoError(t, corev1.AddToScheme(scheme))
			pool := &apiv1alpha2.SandboxPool{
				ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "default", UID: "pool-a-uid", Generation: 1},
				Spec: apiv1alpha2.SandboxPoolSpec{
					Runtime: apiv1alpha2.RuntimeContainer, MaxSandboxesPerPod: 5,
					SandboxResources: testSandboxResources(),
					FastletTemplate:  corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "fastlet", Image: "fastlet:test"}}}},
				},
				Status: apiv1alpha2.SandboxPoolStatus{Conditions: []metav1.Condition{{
					Type: apiv1alpha2.PoolConditionInfraReady, Status: metav1.ConditionFalse,
					Reason: apiv1alpha2.ReasonInfraComponentsInvalid, Message: "previous invalid configuration",
				}}},
			}
			if test.fastlet {
				pool.Spec.Capacity.PoolMin = 1
			}
			if test.infraInvalid {
				component := testInlineComponent()
				component.Artifact = nil
				component.Delivery = apiv1alpha2.InfraDeliveryHostProcess
				pool.Spec.InfraComponents = []apiv1alpha2.InfraComponent{component}
				// The declaration is valid, but the container runtime cannot
				// deliver host-process components.
				require.NoError(t, pool.Spec.ValidateInfraComponents())
			}
			source := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: registryconfig.ConfigMapName, Namespace: pool.Namespace},
				Data:       map[string]string{registryconfig.ConfigMapKey: "registries: ["},
			}
			if test.initialRegistryValid {
				source.Data[registryconfig.ConfigMapKey] = "registries: []"
			}
			statusWrites := 0
			k8sClient := fake.NewClientBuilder().WithScheme(scheme).
				WithStatusSubresource(&apiv1alpha2.SandboxPool{}).
				WithObjects(pool, source).
				WithInterceptorFuncs(interceptor.Funcs{
					SubResourceUpdate: func(ctx context.Context, c client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
						err := c.SubResource(name).Update(ctx, obj, opts...)
						if _, ok := obj.(*apiv1alpha2.SandboxPool); err == nil && ok && name == "status" {
							statusWrites++
						}
						return err
					},
				}).Build()
			registry := placement.NewInMemoryRegistry()
			reconciler := &SandboxPoolReconciler{Client: k8sClient, Scheme: scheme, Catalog: runtimecatalog.Builtin(), Registry: registry}
			if test.fastlet {
				plan, err := runtimeenv.ResolveDefault(reconciler.Catalog, pool.Spec.Runtime)
				require.NoError(t, err)
				// Existing Fastlets can outlive a later invalid infra update.
				podPool := pool.DeepCopy()
				if test.infraInvalid {
					podPool.Spec.InfraComponents = nil
				}
				pod, err := reconciler.constructPodWithRuntimePlan(podPool, plan)
				require.NoError(t, err)
				pod.Name, pod.GenerateName, pod.UID = "fastlet-a", "", "pod-a"
				pod.Status.Phase = corev1.PodRunning
				pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
				require.NoError(t, k8sClient.Create(ctx, pod))
				seedControllerRegistry(t, registry, placement.FastletInfo{
					ID: "default/fastlet-a", Namespace: pool.Namespace, PoolName: pool.Name,
					PodName: pod.Name, PodUID: string(pod.UID), PodReady: true, RuntimeReady: true,
					LastHeartbeat: time.Now(),
				})
			}

			_, err := reconciler.Reconcile(ctx, poolRequest(pool))
			require.NoError(t, err)
			require.NoError(t, k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), pool))
			condition := apiMeta.FindStatusCondition(pool.Status.Conditions, apiv1alpha2.PoolConditionRegistryReady)
			require.NotNil(t, condition)
			if test.initialRegistryValid {
				require.Equal(t, metav1.ConditionTrue, condition.Status)
				require.Equal(t, apiv1alpha2.ReasonRegistryAvailable, condition.Reason)
			} else {
				require.Equal(t, metav1.ConditionFalse, condition.Status)
				require.Equal(t, apiv1alpha2.ReasonRegistryInvalid, condition.Reason)
			}
			// Removing the source selects the valid anonymous-registry default.
			require.NoError(t, k8sClient.Delete(ctx, source))
			_, err = reconciler.Reconcile(ctx, poolRequest(pool))
			require.NoError(t, err)
			require.NoError(t, k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), pool))
			condition = apiMeta.FindStatusCondition(pool.Status.Conditions, apiv1alpha2.PoolConditionRegistryReady)
			require.NotNil(t, condition)
			require.Equal(t, metav1.ConditionTrue, condition.Status)
			require.Equal(t, apiv1alpha2.ReasonRegistryAvailable, condition.Reason)
			require.Equal(t, "Registry configuration is valid and the compiled Secret is persisted", condition.Message)
			infraCondition := apiMeta.FindStatusCondition(pool.Status.Conditions, apiv1alpha2.PoolConditionInfraReady)
			require.NotNil(t, infraCondition)
			if test.infraInvalid {
				require.Equal(t, metav1.ConditionFalse, infraCondition.Status)
				require.Equal(t, apiv1alpha2.ReasonInfraComponentsInvalid, infraCondition.Reason)
			} else {
				require.Equal(t, metav1.ConditionTrue, infraCondition.Status)
			}

			// Check actual writes: comparing only final status would miss a
			// condition that flips twice and ends each reconcile unchanged.
			statusWrites = 0
			for range 3 {
				_, err = reconciler.Reconcile(ctx, poolRequest(pool))
				require.NoError(t, err)
			}
			require.Zero(t, statusWrites, "stable reconciles must not publish intermediate conditions")
		})
	}
}

func TestRegistryWriteCredentialCompilesFromWriteSecretRef(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "tenant-a", UID: types.UID("pool-a-uid")},
	}
	source := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: registryconfig.ConfigMapName, Namespace: "tenant-a"},
		Data: map[string]string{registryconfig.ConfigMapKey: `
registries:
  - host: registry.example.com
    secretRef:
      name: registry-team-a
    writeSecretRef:
      name: artifact-store-rw
`},
	}
	credential := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "registry-team-a", Namespace: "tenant-a"},
		Type:       corev1.SecretTypeDockerConfigJson,
		Data: map[string][]byte{corev1.DockerConfigJsonKey: []byte(
			`{"auths":{"registry.example.com":{"username":"alice","password":"secret"}}}`,
		)},
	}
	writeSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "artifact-store-rw", Namespace: "tenant-a"},
		Data: map[string][]byte{
			"accessKeyId": []byte(" writer-key "), "secretAccessKey": []byte("writer-secret"),
		},
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pool, source, credential, writeSecret).Build()
	reconciler := &SandboxPoolReconciler{Client: k8sClient, Scheme: scheme}

	compiled, err := reconciler.ensureRegistrySecret(context.Background(), pool)
	require.NoError(t, err)
	selected, found := compiled.Match("registry.example.com/app:v1")
	require.True(t, found)
	require.Equal(t, "writer-key", selected.WriteUsername, "the write pair is trimmed and compiled in")
	require.Equal(t, "writer-secret", selected.WritePassword)

	// A missing write secret is rejected (the last compiled revision is
	// retained by the existing invalid-update path).
	require.NoError(t, k8sClient.Delete(context.Background(), writeSecret))
	_, err = reconciler.ensureRegistrySecret(context.Background(), pool)
	require.ErrorContains(t, err, "artifact-store-rw")
}

func TestRegistryWriteSecretRefRequiresName(t *testing.T) {
	_, err := registryconfig.NormalizeAndValidate(registryconfig.Config{Registries: []registryconfig.RegistryRule{{
		Host: "registry.example.com", SecretRef: registryconfig.SecretRef{Name: "ro"},
		WriteSecretRef: &registryconfig.SecretRef{},
	}}})
	require.ErrorContains(t, err, "writeSecretRef")
}

type recordingDrainer struct {
	mu       sync.Mutex
	requests []fastletapi.SetDrainingRequest
	respond  func(*fastletapi.SetDrainingRequest) *fastletapi.SetDrainingResponse
}

func (d *recordingDrainer) SetDraining(_ context.Context, _ string, request *fastletapi.SetDrainingRequest) (*fastletapi.SetDrainingResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.requests = append(d.requests, *request)
	if d.respond != nil {
		return d.respond(request), nil
	}
	admission := fastletapi.AdmissionStatus{}
	return &fastletapi.SetDrainingResponse{
		Draining: request.Draining, DrainID: request.DrainID, FastletPodUID: request.FastletPodUID,
		Admission: &admission, RuntimeReady: true,
	}, nil
}

func TestResolveRuntimeProfileUsesCanonicalRuntime(t *testing.T) {
	reconciler := &SandboxPoolReconciler{Catalog: runtimecatalog.Builtin()}
	canonical, err := reconciler.resolveRuntimeProfile(&apiv1alpha2.SandboxPool{
		Spec: apiv1alpha2.SandboxPoolSpec{Runtime: apiv1alpha2.RuntimeKataFc},
	})
	require.NoError(t, err)
	require.Equal(t, apiv1alpha2.RuntimeKataFc, canonical.Name)
	_, err = reconciler.resolveRuntimeProfile(&apiv1alpha2.SandboxPool{})
	require.Error(t, err)
}

func TestResolveRuntimePlanUsesPlatformConfigMap(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	source := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: runtimeenv.ConfigMapName, Namespace: runtimeenv.SystemNamespace},
		Data: map[string]string{runtimeenv.ConfigMapKey: `
version: v1alpha2
environments:
  custom:
    nodeSelector:
      example.com/runtime: custom
    containerd:
      namespace: custom
      root: /srv/containerd
    kubelet:
      root: /srv/kubelet
    runtimes:
      container:
        handler: io.containerd.custom.v2
`},
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(source).Build()
	reconciler := &SandboxPoolReconciler{Client: k8sClient, Scheme: scheme, Catalog: runtimecatalog.Builtin()}
	pool := &apiv1alpha2.SandboxPool{Spec: apiv1alpha2.SandboxPoolSpec{Runtime: apiv1alpha2.RuntimeContainer}}

	plan, err := reconciler.resolveRuntimePlan(context.Background(), pool)
	require.NoError(t, err)
	require.Equal(t, "custom", plan.Environment)
	require.Equal(t, "custom", plan.Profile.Containerd.Namespace)
	require.Equal(t, "io.containerd.custom.v2", plan.Profile.Containerd.Handler)
	require.Equal(t, "/srv/kubelet", plan.Kubelet.Root)
	require.Equal(t, "custom", plan.Profile.Deployment.NodeSelector["example.com/runtime"])
}

func seedControllerRegistry(t testing.TB, registry *placement.InMemoryRegistry, info placement.FastletInfo) {
	t.Helper()
	registry.UpsertPod(info)
	statuses := make([]fastletapi.SandboxStatus, 0, len(info.SandboxStatuses))
	for _, status := range info.SandboxStatuses {
		statuses = append(statuses, status)
	}
	require.NoError(t, registry.ApplyHeartbeat(info.ID, info.PodUID, &fastletapi.HeartbeatResponse{
		FastletStatus: fastletapi.FastletStatus{
			FastletPodUID: info.PodUID, RuntimeReady: info.RuntimeReady, InfraReady: info.InfraReady,
			RuntimeProfileHash: info.RuntimeProfileHash, Admission: info.Admission, SandboxStatuses: statuses,
			InfraRevision:     info.InfraRevision,
			PreparedArtifacts: info.PreparedArtifacts, WarmImages: info.WarmImages,
		},
		Sequence: 1, Cache: fastletapi.CacheSnapshot{Epoch: "test", Revision: 1, Full: true, Complete: true},
	}, info.LastHeartbeat))
}

func TestPoolDemandSyntheticRegistry(t *testing.T) {
	now := time.Date(2026, 10, 23, 8, 0, 0, 0, time.UTC)
	stale := now.Add(-placement.DefaultObservationStaleAfter - time.Second)
	for _, namespace := range []string{"default", "tenant-a"} {
		t.Run("members/"+namespace, func(t *testing.T) {
			pool := resourceAwareScalingPool()
			pool.Namespace = namespace
			registry := placement.NewInMemoryRegistry()
			var pods []corev1.Pod
			addChild := func(name string) placement.FastletInfo {
				pod := fastletPod(name, name+"-uid", "10.0.0.1")
				pod.Namespace = namespace
				pods = append(pods, *pod)
				info := resourceAwareControllerFastlet(pod.Name, string(pod.UID), 1, fastletapi.AdmissionStateOpen, now)
				info.Namespace = namespace
				info.ID = placement.NewFastletID(pod.Namespace, pod.Name)
				return info
			}

			serving := addChild("serving")
			status := fastletapi.SandboxStatus{SandboxID: "sandbox-a", InstanceGeneration: 2, AssignmentAttempt: 3, AcceptedGeneration: 7}
			serving.SandboxStatuses = map[string]fastletapi.SandboxStatus{status.SandboxID: status}
			seedControllerRegistry(t, registry, serving)
			require.True(t, registry.ReserveLocal(serving.ID, serving.PodUID, defaultSandboxDemandForTest(pool)))
			otherNamespace := serving
			otherNamespace.Namespace = "default"
			if namespace == "default" {
				otherNamespace.Namespace = "tenant-a"
			}
			otherNamespace.ID = placement.NewFastletID(otherNamespace.Namespace, otherNamespace.PodName)
			seedControllerRegistry(t, registry, otherNamespace)

			starting := addChild("starting")
			registry.UpsertPod(placement.FastletInfo{
				ID: starting.ID, Namespace: namespace, PoolName: pool.Name, PodName: starting.PodName, PodUID: starting.PodUID,
			})
			draining := addChild("draining")
			draining.DrainRequested = true
			seedControllerRegistry(t, registry, draining)
			expired := addChild("expired")
			expired.LastHeartbeat = stale
			seedControllerRegistry(t, registry, expired)

			addChild("missing")
			recreated := addChild("recreated")
			recreated.PodUID = "old-uid"
			seedControllerRegistry(t, registry, recreated)
			wrongPool := addChild("wrong-pool")
			wrongPool.PoolName = "pool-b"
			seedControllerRegistry(t, registry, wrongPool)
			wrongName := addChild("wrong-name")
			wrongName.PodName = "unrelated"
			seedControllerRegistry(t, registry, wrongName)
			wrongNamespace := addChild("wrong-namespace")
			wrongNamespace.Namespace = otherNamespace.Namespace
			seedControllerRegistry(t, registry, wrongNamespace)

			require.Empty(t, resourceFastletsForPoolChildren(nil, pool, pods))
			require.Empty(t, resourceFastletsForPoolChildren(registry, pool, nil))
			reconciler := &SandboxPoolReconciler{Registry: registry, Now: func() time.Time { return now }}
			demand, err := reconciler.calculatePoolDemand(t.Context(), pool, pods, nil)
			require.NoError(t, err)
			want := make(map[string]placement.FastletInfo)
			for _, info := range []placement.FastletInfo{serving, starting, draining, expired} {
				observed, ok := registry.GetFastletByID(info.ID)
				require.True(t, ok)
				want[info.PodName+"/"+info.PodUID] = observed
			}
			require.Equal(t, want, demand.observedFastlets)
			member := demand.observedFastlets["serving/serving-uid"]
			require.Equal(t, status, member.SandboxStatuses[status.SandboxID])
			require.Equal(t, 1, member.InFlightSlots)
			require.True(t, demand.observedFastlets["starting/starting-uid"].LastHeartbeat.IsZero())
			require.True(t, demand.observedFastlets["draining/draining-uid"].Draining)
			require.Equal(t, stale, demand.observedFastlets["expired/expired-uid"].LastHeartbeat)
		})
	}

	for _, test := range []struct {
		name      string
		node      string
		heartbeat time.Time
		target    int
		freeCPU   int64
	}{
		{name: "no-pressure", target: 1, freeCPU: 4},
		{name: "same-node", node: "node-a", heartbeat: now, target: 2},
		{name: "stale", node: "node-a", heartbeat: stale, target: 1, freeCPU: 4},
		{name: "other-node", node: "node-b", heartbeat: now, target: 1, freeCPU: 4},
	} {
		t.Run("pressure/"+test.name, func(t *testing.T) {
			pool := resourceAwareScalingPool()
			pool.Spec.Capacity.BufferMin, pool.Spec.Capacity.BufferMax = 1, 2
			pod := fastletPod("serving", "serving-uid", "10.0.0.1")
			pod.Spec.NodeName = "node-a"
			pods := []corev1.Pod{*pod}
			pending := apiv1alpha2.Sandbox{
				ObjectMeta: metav1.ObjectMeta{Name: "pending", Namespace: pool.Namespace, UID: "pending-uid"},
				Spec:       apiv1alpha2.SandboxSpec{PoolRef: pool.Name},
				Status:     apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePending}},
			}
			sandboxes := []apiv1alpha2.Sandbox{pending}
			registry := placement.NewInMemoryRegistry()
			serving := resourceAwareControllerFastlet(pod.Name, string(pod.UID), 0, fastletapi.AdmissionStateOpen, now)
			serving.NodeName = pod.Spec.NodeName
			seedControllerRegistry(t, registry, serving)
			if test.node != "" {
				pressured := resourceAwareControllerFastlet("pressured", "pressured-uid", 0, fastletapi.AdmissionStateBlocked, test.heartbeat)
				pressured.PoolName = "pool-b"
				pressured.NodeName = test.node
				pressured.Admission.Resources.Reason = fastletapi.AdmissionReasonNodeMemoryPressure
				seedControllerRegistry(t, registry, pressured)
			}
			reconciler := &SandboxPoolReconciler{Registry: registry, Now: func() time.Time { return now }}
			demand, err := reconciler.calculatePoolDemand(t.Context(), pool, pods, sandboxes)
			require.NoError(t, err)
			require.Len(t, demand.pendingDemands, 1)
			standard := defaultSandboxDemandForTest(pool)
			require.Zero(t, demand.pendingDemands[0].CPU.Cmp(standard.CPU))
			require.Zero(t, demand.pendingDemands[0].Memory.Cmp(standard.Memory))
			snapshot := resourcePoolSnapshotForTest(pool, pods, demand)
			require.Equal(t, test.target, snapshot.planCapacity(reconciler, nil).target)
			_, resources := summarizePoolFastlets(pool, pods, int32(test.target), 1, 0, 0, demand.observedFastlets, demand.blockedNodes, now)
			require.Equal(t, test.freeCPU, resources.Free.CPU.Value())

			reconciler.DisableResourceAwarePoolScaling = true
			slots, err := reconciler.calculatePoolDemand(t.Context(), pool, pods, sandboxes)
			require.NoError(t, err)
			require.Equal(t, demand.observedFastlets, slots.observedFastlets)
			require.Zero(t, slots.activeCount)
			require.Equal(t, int32(1), slots.pendingCount)
			require.Equal(t, int32(1), planSlotBasedCapacity(pool, slots).cappedTarget)
		})
	}
}

func BenchmarkCalculatePoolDemandRegistry(b *testing.B) {
	for _, test := range []struct {
		entries  int
		children int
		statuses int
	}{
		{entries: 32, children: 32, statuses: 8},
		{entries: 256, children: 16, statuses: 8},
		{entries: 1024, children: 16, statuses: 8},
		{entries: 1024, children: 16, statuses: 0},
	} {
		b.Run(fmt.Sprintf("entries=%d/children=%d/statuses=%d", test.entries, test.children, test.statuses), func(b *testing.B) {
			now := time.Date(2026, 10, 23, 8, 0, 0, 0, time.UTC)
			pool := resourceAwareScalingPool()
			registry := placement.NewInMemoryRegistry()
			pods := make([]corev1.Pod, 0, test.children)
			for i := range test.entries {
				name := fmt.Sprintf("fastlet-%d", i)
				uid := name + "-uid"
				info := resourceAwareControllerFastlet(name, uid, min(2, test.statuses), fastletapi.AdmissionStateOpen, now)
				info.NodeName = fmt.Sprintf("node-%d", i/4)
				if i < test.children {
					pod := fastletPod(name, uid, "10.0.0.1")
					pod.Spec.NodeName = info.NodeName
					pods = append(pods, *pod)
				} else {
					info.PoolName = fmt.Sprintf("other-pool-%d", i/test.children)
				}
				info.SandboxStatuses = make(map[string]fastletapi.SandboxStatus, test.statuses)
				for j := range test.statuses {
					id := fmt.Sprintf("%s-sandbox-%d", name, j)
					info.SandboxStatuses[id] = fastletapi.SandboxStatus{SandboxID: id, InstanceGeneration: 1, AssignmentAttempt: 1}
				}
				seedControllerRegistry(b, registry, info)
			}
			sandboxes := []apiv1alpha2.Sandbox{{
				ObjectMeta: metav1.ObjectMeta{Name: "pending", Namespace: pool.Namespace, UID: "pending-uid"},
				Spec:       apiv1alpha2.SandboxSpec{PoolRef: pool.Name},
				Status:     apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePending}},
			}}
			reconciler := &SandboxPoolReconciler{Registry: registry, Now: func() time.Time { return now }}
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				if _, err := reconciler.calculatePoolDemand(ctx, pool, pods, sandboxes); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestRuntimeCapabilityConditionAggregatesExactChildHeartbeat(t *testing.T) {
	registry := placement.NewInMemoryRegistry()
	now := time.Now()
	seedControllerRegistry(t, registry, placement.FastletInfo{
		ID: "default/fastlet-ready", Namespace: "default", PoolName: "pool-a",
		PodName: "fastlet-ready", PodUID: "uid-ready", PodReady: true, RuntimeReady: true, LastHeartbeat: now,
	})
	seedControllerRegistry(t, registry, placement.FastletInfo{
		ID: "default/fastlet-unready", Namespace: "default", PoolName: "pool-a",
		PodName: "fastlet-unready", PodUID: "uid-unready", PodReady: true, RuntimeReady: false, LastHeartbeat: now,
	})
	seedControllerRegistry(t, registry, placement.FastletInfo{
		ID: "default/stale-identity", Namespace: "default", PoolName: "pool-a",
		PodName: "fastlet-ready", PodUID: "old-uid", PodReady: true, RuntimeReady: true, LastHeartbeat: now,
	})
	reconciler := &SandboxPoolReconciler{Registry: registry}
	pool := &apiv1alpha2.SandboxPool{ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "default", Generation: 7}}
	pods := []corev1.Pod{
		{ObjectMeta: metav1.ObjectMeta{Name: "fastlet-ready", Namespace: "default", UID: types.UID("uid-ready")}},
		{ObjectMeta: metav1.ObjectMeta{Name: "fastlet-unready", Namespace: "default", UID: types.UID("uid-unready")}},
	}

	condition, ready := reconciler.runtimeCapabilityCondition(pool, pods)
	require.Equal(t, int32(1), ready)
	require.Equal(t, metav1.ConditionTrue, condition.Status)
	require.Equal(t, apiv1alpha2.ReasonRuntimeAvailable, condition.Reason)
	require.Equal(t, int64(7), condition.ObservedGeneration)

	registry.RemoveIfPodUID("default/fastlet-ready", "uid-ready")
	condition, ready = reconciler.runtimeCapabilityCondition(pool, pods)
	require.Zero(t, ready)
	require.Equal(t, metav1.ConditionFalse, condition.Status)
	require.Equal(t, apiv1alpha2.ReasonRuntimeUnavailable, condition.Reason)
}

func TestRuntimeCapabilityConditionWaitsForHeartbeat(t *testing.T) {
	registry := placement.NewInMemoryRegistry()
	registry.UpsertPod(placement.FastletInfo{
		ID: "default/fastlet-a", Namespace: "default", PoolName: "pool-a",
		PodName: "fastlet-a", PodUID: "uid-a", PodReady: true,
	})
	reconciler := &SandboxPoolReconciler{Registry: registry}
	pool := &apiv1alpha2.SandboxPool{ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "default"}}
	pods := []corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "fastlet-a", Namespace: "default", UID: types.UID("uid-a")}}}

	condition, ready := reconciler.runtimeCapabilityCondition(pool, pods)
	require.Zero(t, ready)
	require.Equal(t, metav1.ConditionFalse, condition.Status)
	require.Equal(t, apiv1alpha2.ReasonRuntimeCapabilityPending, condition.Reason)
}

func TestResourceAwareDesiredPodsUsesEffectiveFreeCapacityAndInFlightOnce(t *testing.T) {
	now := time.Date(2026, 10, 16, 8, 0, 0, 0, time.UTC)
	pool := resourceAwareScalingPool()
	pods := []corev1.Pod{
		*fastletPod("fastlet-open", "uid-open", "10.0.0.1"),
		*fastletPod("fastlet-blocked", "uid-blocked", "10.0.0.2"),
	}
	registry := placement.NewInMemoryRegistry()
	seedControllerRegistry(t, registry, resourceAwareControllerFastlet("fastlet-open", "uid-open", 2, fastletapi.AdmissionStateOpen, now))
	seedControllerRegistry(t, registry, resourceAwareControllerFastlet("fastlet-blocked", "uid-blocked", 1, fastletapi.AdmissionStateBlocked, now))
	reconciler := &SandboxPoolReconciler{Registry: registry, Now: func() time.Time { return now }}

	standard := defaultSandboxDemandForTest(pool)
	demand := poolDemand{
		observedAt: now, observedFastlets: resourceFastletsForPoolChildren(registry, pool, pods),
		pendingDemands: []placement.ResourceDemand{standard, standard},
	}
	snapshot := resourcePoolSnapshotForTest(pool, pods, demand)
	require.Equal(t, 3, snapshot.planCapacity(reconciler, nil).target,
		"two pending Sandboxes plus buffer require one replacement Fastlet when a peer is blocked")

	inFlight := fastletPod("fastlet-starting", "uid-starting", "")
	inFlight.Status.Phase = corev1.PodPending
	inFlight.CreationTimestamp = metav1.NewTime(now.Add(-time.Minute))
	pods = append(pods, *inFlight)
	snapshot = resourcePoolSnapshotForTest(pool, pods, demand)
	require.Equal(t, 3, snapshot.planCapacity(reconciler, nil).target,
		"the starting Pod contributes nominal capacity exactly once")
}

func TestResourceAwareDesiredPodsUsesBufferMaxForEmptyScaleDown(t *testing.T) {
	now := time.Date(2026, 10, 16, 8, 0, 0, 0, time.UTC)
	pool := resourceAwareScalingPool()
	pool.Spec.Capacity.BufferMin = 2
	pool.Spec.Capacity.BufferMax = 4
	pods := []corev1.Pod{
		*fastletPod("fastlet-a", "uid-a", "10.0.0.1"),
		*fastletPod("fastlet-b", "uid-b", "10.0.0.2"),
	}
	registry := placement.NewInMemoryRegistry()
	seedControllerRegistry(t, registry, resourceAwareControllerFastlet("fastlet-a", "uid-a", 0, fastletapi.AdmissionStateOpen, now))
	seedControllerRegistry(t, registry, resourceAwareControllerFastlet("fastlet-b", "uid-b", 0, fastletapi.AdmissionStateOpen, now))
	reconciler := &SandboxPoolReconciler{Registry: registry, Now: func() time.Time { return now }}

	demand := poolDemand{observedAt: now, observedFastlets: resourceFastletsForPoolChildren(registry, pool, pods)}
	snapshot := resourcePoolSnapshotForTest(pool, pods, demand)
	require.Equal(t, 1, snapshot.planCapacity(reconciler, nil).target)
}

func TestResourceAwareScalePlanPreservesActiveDrainTarget(t *testing.T) {
	now := time.Date(2026, 10, 16, 8, 0, 0, 0, time.UTC)
	pool := resourceAwareScalingPool()
	draining := fastletPod("fastlet-draining", "uid-draining", "10.0.0.1")
	draining.Annotations = map[string]string{
		placement.AnnotationDraining:    "true",
		placement.AnnotationDrainReason: placement.DrainReasonScaleDown,
	}
	open := fastletPod("fastlet-open", "uid-open", "10.0.0.2")
	registry := placement.NewInMemoryRegistry()
	drainingInfo := resourceAwareControllerFastlet("fastlet-draining", "uid-draining", 0, fastletapi.AdmissionStateOpen, now)
	seedControllerRegistry(t, registry, drainingInfo)
	seedControllerRegistry(t, registry, resourceAwareControllerFastlet("fastlet-open", "uid-open", 2, fastletapi.AdmissionStateOpen, now))
	reconciler := &SandboxPoolReconciler{Registry: registry, Now: func() time.Time { return now }}

	pods := []corev1.Pod{*draining, *open}
	demand := poolDemand{observedAt: now, observedFastlets: resourceFastletsForPoolChildren(registry, pool, pods)}
	snapshot := resourcePoolSnapshotForTest(pool, pods, demand)
	plan := snapshot.planCapacity(reconciler, nil)
	require.Equal(t, 1, plan.target)
	require.Equal(t, 1, plan.steady)

	desired, condition := reconciler.stabilizeResourceAwareScaleDown(pool, int32(plan.steady), int32(plan.target))
	require.Equal(t, int32(1), desired, "an active drain must not be canceled by a fresh stabilization window")
	require.Equal(t, metav1.ConditionFalse, condition.Status)
}

func TestResourcePoolAppliesPlannedDrainCandidate(t *testing.T) {
	reconciler, k8sClient, _, pool := newDrainHarness(t, nil)
	const desiredHash = "desired-template"
	for _, name := range []string{"fastlet-a", "fastlet-b"} {
		pod := getFastletPod(t, k8sClient, name)
		if pod.Annotations == nil {
			pod.Annotations = map[string]string{}
		}
		pod.Annotations[placement.AnnotationPodTemplateHash] = desiredHash
		require.NoError(t, k8sClient.Update(context.Background(), pod))
	}
	fastletA := getFastletPod(t, k8sClient, "fastlet-a")
	fastletB := getFastletPod(t, k8sClient, "fastlet-b")

	now := time.Now()
	loaded := resourceAwareControllerFastlet(fastletA.Name, string(fastletA.UID), 1, fastletapi.AdmissionStateOpen, now)
	idle := resourceAwareControllerFastlet(fastletB.Name, string(fastletB.UID), 0, fastletapi.AdmissionStateOpen, now)
	loaded.ResourceReceivedAt, idle.ResourceReceivedAt = now, now
	pool.Spec.SandboxResources = resourceAwareScalingPool().Spec.SandboxResources
	demand := poolDemand{
		observedAt: now, sandboxes: []apiv1alpha2.Sandbox{assignedSandbox("sandbox-a", fastletA.Name, string(fastletA.UID))},
		observedFastlets: map[string]placement.FastletInfo{podIdentity(fastletA): loaded, podIdentity(fastletB): idle},
	}
	snapshot := resourcePoolSnapshotForTest(pool, []corev1.Pod{*fastletA, *fastletB}, demand)
	capacity := snapshot.planCapacity(reconciler, nil)
	require.Len(t, capacity.drain, 1)
	require.Equal(t, fastletB.UID, capacity.drain[0].UID)
	var plan resourcePoolPlan
	snapshot.planResourcePoolScaling(capacity, capacity.target, &plan)
	require.NoError(t, reconciler.applyResourcePoolPlan(t.Context(), snapshot, nil, capacity, plan, pool.Generation))
	require.False(t, placement.PodDrainRequested(getFastletPod(t, k8sClient, "fastlet-a")))
	require.True(t, placement.PodDrainRequested(getFastletPod(t, k8sClient, "fastlet-b")),
		"draining must consume the exact candidate selected by the resource calculation")
}

func TestResourceAwareDesiredPodsExpiresNominalCapacityWithoutHeartbeat(t *testing.T) {
	now := time.Date(2026, 10, 16, 8, 0, 0, 0, time.UTC)
	pool := resourceAwareScalingPool()
	pod := fastletPod("fastlet-starting", "uid-starting", "")
	pod.Status.Phase = corev1.PodPending
	reconciler := &SandboxPoolReconciler{Now: func() time.Time { return now }, FastletStartupGrace: 2 * time.Minute}

	standard := defaultSandboxDemandForTest(pool)
	demand := poolDemand{observedAt: now, pendingDemands: []placement.ResourceDemand{standard, standard}}
	pod.CreationTimestamp = metav1.NewTime(now.Add(-time.Minute))
	snapshot := resourcePoolSnapshotForTest(pool, []corev1.Pod{*pod}, demand)
	require.Equal(t, 1, snapshot.planCapacity(reconciler, nil).target,
		"a newly created Pod contributes its nominal capacity once")

	pod.CreationTimestamp = metav1.NewTime(now.Add(-3 * time.Minute))
	snapshot = resourcePoolSnapshotForTest(pool, []corev1.Pod{*pod}, demand)
	require.Equal(t, 2, snapshot.planCapacity(reconciler, nil).target,
		"a Pod without a heartbeat stops hiding replacement demand after startup grace")
}

func TestResourceAwareScaleDownRequiresContinuousStabilization(t *testing.T) {
	now := time.Date(2026, 10, 16, 8, 0, 0, 0, time.UTC)
	pool := resourceAwareScalingPool()
	reconciler := &SandboxPoolReconciler{
		Now: func() time.Time { return now }, ResourceScaleDownStabilization: time.Minute,
	}

	desired, condition := reconciler.stabilizeResourceAwareScaleDown(pool, 2, 1)
	require.Equal(t, int32(2), desired)
	require.Equal(t, now, condition.LastTransitionTime.Time)
	apiMeta.SetStatusCondition(&pool.Status.Conditions, *condition)

	now = now.Add(30 * time.Second)
	desired, condition = reconciler.stabilizeResourceAwareScaleDown(pool, 2, 1)
	require.Equal(t, int32(2), desired)
	require.Equal(t, metav1.ConditionTrue, condition.Status)

	now = now.Add(31 * time.Second)
	desired, condition = reconciler.stabilizeResourceAwareScaleDown(pool, 2, 1)
	require.Equal(t, int32(1), desired)
	require.Equal(t, metav1.ConditionTrue, condition.Status)

	desired, condition = reconciler.stabilizeResourceAwareScaleDown(pool, 2, 2)
	require.Equal(t, int32(2), desired)
	require.Equal(t, metav1.ConditionFalse, condition.Status, "recovered demand resets the stabilization window")
}

func TestSandboxNeedsResourceCapacityKeepsRejectedAssignmentPending(t *testing.T) {
	pending := &apiv1alpha2.Sandbox{
		Status: apiv1alpha2.SandboxStatus{
			Placement: apiv1alpha2.PlacementStatus{FastletName: "fastlet-full", FastletPodUID: "uid-full"},
			Runtime:   apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePending},
		},
	}
	require.True(t, sandboxNeedsResourceCapacity(pending, nil, time.Time{}),
		"a rejected Sandbox still needs capacity even though its durable assignment is present")

	creating := pending.DeepCopy()
	creating.Status.Runtime.State = apiv1alpha2.RuntimeCreating
	require.False(t, sandboxNeedsResourceCapacity(creating, nil, time.Time{}),
		"creation already holds a Fastlet commitment reservation")

	ready := pending.DeepCopy()
	ready.Status.Runtime.State = apiv1alpha2.RuntimeReady
	require.False(t, sandboxNeedsResourceCapacity(ready, nil, time.Time{}))

	paused := pending.DeepCopy()
	paused.Status.Runtime.State = apiv1alpha2.RuntimePaused
	require.False(t, sandboxNeedsResourceCapacity(paused, nil, time.Time{}))

	failed := pending.DeepCopy()
	failed.Status.Runtime.State = apiv1alpha2.RuntimeFailed
	require.False(t, sandboxNeedsResourceCapacity(failed, nil, time.Time{}),
		"terminal failure needs an explicit recovery operation, not additional Pool capacity")
}

func TestSandboxNeedsResourceCapacityUsesExactResumeReservation(t *testing.T) {
	now := time.Date(2026, 10, 18, 8, 0, 0, 0, time.UTC)
	resume := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{UID: types.UID("sandbox-a"), Generation: 7},
		Status: apiv1alpha2.SandboxStatus{
			Placement: apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: types.UID("uid-a"), Attempt: 3},
			Runtime:   apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimeResuming, Generation: 2},
		},
	}
	fastlet := resourceAwareControllerFastlet("fastlet-a", "uid-a", 1, fastletapi.AdmissionStateOpen, now)
	fastlet.ResourceReceivedAt = now
	fastlet.SandboxStatuses = map[string]fastletapi.SandboxStatus{
		"sandbox-a": {
			SandboxID: "sandbox-a", InstanceGeneration: 2, AssignmentAttempt: 3, AcceptedGeneration: 7,
		},
	}
	observed := map[string]placement.FastletInfo{"fastlet-a/uid-a": fastlet}

	require.True(t, sandboxNeedsResourceCapacity(resume, nil, now),
		"a resume without Fastlet reservation evidence still needs capacity")
	require.False(t, sandboxNeedsResourceCapacity(resume, observed, now),
		"an accepted resume is already represented in Admission.Used")

	newSpecGeneration := resume.DeepCopy()
	newSpecGeneration.Generation++
	require.False(t, sandboxNeedsResourceCapacity(newSpecGeneration, observed, now),
		"an unrelated Spec update does not release the existing Fastlet reservation")

	oldGeneration := fastlet
	oldGeneration.SandboxStatuses = map[string]fastletapi.SandboxStatus{
		"sandbox-a": {
			SandboxID: "sandbox-a", InstanceGeneration: 1, AssignmentAttempt: 3, AcceptedGeneration: 7,
		},
	}
	require.True(t, sandboxNeedsResourceCapacity(resume, map[string]placement.FastletInfo{"fastlet-a/uid-a": oldGeneration}, now),
		"an old runtime generation must not suppress pending demand")

	oldAttempt := fastlet
	oldAttempt.SandboxStatuses = map[string]fastletapi.SandboxStatus{
		"sandbox-a": {
			SandboxID: "sandbox-a", InstanceGeneration: 2, AssignmentAttempt: 2, AcceptedGeneration: 7,
		},
	}
	require.True(t, sandboxNeedsResourceCapacity(resume, map[string]placement.FastletInfo{"fastlet-a/uid-a": oldAttempt}, now),
		"an old assignment attempt must not suppress pending demand")

	stale := fastlet
	stale.LastHeartbeat = now.Add(-placement.DefaultObservationStaleAfter - time.Second)
	require.True(t, sandboxNeedsResourceCapacity(resume, map[string]placement.FastletInfo{"fastlet-a/uid-a": stale}, now),
		"a stale reservation must return to conservative pending demand")
}

func TestAcceptedResumeDoesNotCreateReplacementFastlet(t *testing.T) {
	now := time.Date(2026, 10, 18, 8, 0, 0, 0, time.UTC)
	pool := resourceAwareScalingPool()
	pool.Spec.Capacity.BufferMin = 3
	pod := fastletPod("fastlet-a", "uid-a", "10.0.0.1")
	fastlet := resourceAwareControllerFastlet("fastlet-a", "uid-a", 1, fastletapi.AdmissionStateOpen, now)
	fastlet.SandboxStatuses = map[string]fastletapi.SandboxStatus{
		"sandbox-a": {
			SandboxID: "sandbox-a", InstanceGeneration: 2, AssignmentAttempt: 3, AcceptedGeneration: 7,
		},
	}
	registry := placement.NewInMemoryRegistry()
	seedControllerRegistry(t, registry, fastlet)
	reconciler := &SandboxPoolReconciler{Registry: registry, Now: func() time.Time { return now }}
	observed := resourceFastletsForPoolChildren(registry, pool, []corev1.Pod{*pod})
	sandbox := apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{UID: types.UID("sandbox-a"), Generation: 7},
		Spec:       apiv1alpha2.SandboxSpec{PoolRef: "pool-a"},
		Status: apiv1alpha2.SandboxStatus{
			Placement: apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: types.UID("uid-a"), Attempt: 3},
			Runtime:   apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimeResuming, Generation: 2},
		},
	}
	resolution, err := resolvePoolPendingResources(pool, []apiv1alpha2.Sandbox{sandbox}, observed, now)
	require.NoError(t, err)
	require.Empty(t, resolution.admissible, "the accepted resume is already charged to the Fastlet ledger")
	demand := poolDemand{observedAt: now, observedFastlets: observed, pendingDemands: resolution.admissible}
	snapshot := resourcePoolSnapshotForTest(pool, []corev1.Pod{*pod}, demand)
	require.Equal(t, 1, snapshot.planCapacity(reconciler, nil).target,
		"the accepted resume must not create a replacement Fastlet")
	demand.pendingDemands = []placement.ResourceDemand{defaultSandboxDemandForTest(pool)}
	snapshot = resourcePoolSnapshotForTest(pool, []corev1.Pod{*pod}, demand)
	require.Equal(t, 2, snapshot.planCapacity(reconciler, nil).target,
		"recounting the accepted resume would create an unnecessary Fastlet")
}

func TestPoolSlotDemandCountsRetainsLegacySlotDemand(t *testing.T) {
	pending := apiv1alpha2.Sandbox{
		Spec: apiv1alpha2.SandboxSpec{PoolRef: "pool-a"},
		Status: apiv1alpha2.SandboxStatus{
			Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePending},
		},
	}

	active, pendingCount := poolSlotDemandCounts([]apiv1alpha2.Sandbox{pending}, "pool-a", nil)
	require.Zero(t, active)
	require.Equal(t, int32(1), pendingCount,
		"disabling ResourceAware scaling must retain the existing slot-based demand path")
}

func TestResourceAwarePoolWithScalingDisabledUsesSlotBasedDrain(t *testing.T) {
	ctx := t.Context()
	h := newPlannedUpgradeHarness(t, 0, 2, false)
	h.reconciler.DisableResourceAwarePoolScaling = true
	h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 2, PoolMax: 2}
	require.NoError(t, h.client.Update(ctx, h.pool))

	_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	pods := h.pods(t)
	require.Len(t, pods, 2)
	for i := range pods {
		pods[i].Status.Phase = corev1.PodRunning
		pods[i].Status.PodIP = fmt.Sprintf("10.0.2.%d", i+1)
		pods[i].Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		require.NoError(t, h.client.Status().Update(ctx, &pods[i]))
	}

	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	h.pool.Spec.Capacity.PoolMin = 1
	// ResourceAware would still have no serving heartbeat for either Fastlet.
	require.NoError(t, h.client.Update(ctx, h.pool))
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.Len(t, h.drainer.requests, 1)
	require.Equal(t, placement.DrainReasonScaleDown, h.drainer.requests[0].Reason)
}

func TestResourceAwareScaleUsesHeterogeneousPendingCommitments(t *testing.T) {
	now := time.Date(2026, 10, 22, 8, 0, 0, 0, time.UTC)
	pool := resourceAwareScalingPool()
	pool.Spec.MaxSandboxesPerPod = 4
	pool.Spec.Capacity.BufferMin = 0
	pool.Spec.Capacity.BufferMax = 0
	pod := fastletPod("fastlet-a", "uid-a", "10.0.0.1")
	registry := placement.NewInMemoryRegistry()
	seedControllerRegistry(t, registry, resourceAwareControllerFastlet("fastlet-a", "uid-a", 0, fastletapi.AdmissionStateOpen, now))
	reconciler := &SandboxPoolReconciler{Registry: registry, Now: func() time.Time { return now }}
	observed := resourceFastletsForPoolChildren(registry, pool, []corev1.Pod{*pod})

	sandboxes := make([]apiv1alpha2.Sandbox, 3)
	for index := range sandboxes {
		sandboxes[index] = apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("large-%d", index)},
			Spec: apiv1alpha2.SandboxSpec{
				PoolRef: "pool-a",
				Resources: &apiv1alpha2.SandboxResourceRequirements{Limits: apiv1alpha2.SandboxComputeResources{
					CPU: resource.MustParse("4"), Memory: resource.MustParse("4Gi"),
				}},
			},
			Status: apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePending}},
		}
	}
	resolution, err := resolvePoolPendingResources(pool, sandboxes, observed, now)
	require.NoError(t, err)
	pending := resolution.admissible
	totalPending := placement.ResourceDemand{CPU: resource.MustParse("0"), Memory: resource.MustParse("0")}
	for _, demand := range pending {
		totalPending.CPU.Add(demand.CPU)
		totalPending.Memory.Add(demand.Memory)
	}
	require.Equal(t, int64(6000), totalPending.CPU.MilliValue())
	expectedMemory := resource.MustParse("6Gi")
	require.Equal(t, expectedMemory.Value(), totalPending.Memory.Value())

	snapshot := resourcePoolSnapshotForTest(pool, []corev1.Pod{*pod}, poolDemand{
		observedAt: now, observedFastlets: observed, sandboxes: sandboxes, pendingDemands: pending,
	})
	require.Equal(t, 2, snapshot.planCapacity(reconciler, nil).target,
		"three Sandboxes fit the four-slot count but their six-CPU commitment needs two Fastlets")
}

func TestResourceAwareScaleAddsFastletWhenAggregateCapacityIsFragmented(t *testing.T) {
	now := time.Date(2026, 10, 23, 8, 0, 0, 0, time.UTC)
	pool := resourceAwareScalingPool()
	pool.Spec.MaxSandboxesPerPod = 4
	pool.Spec.Capacity.BufferMin = 0
	pool.Spec.Capacity.BufferMax = 0
	pods := []corev1.Pod{
		*fastletPod("fastlet-a", "uid-a", "10.0.0.1"),
		*fastletPod("fastlet-b", "uid-b", "10.0.0.2"),
	}
	observed := make(map[string]placement.FastletInfo, len(pods))
	for index, pod := range pods {
		uid := string(pod.UID)
		info := resourceAwareControllerFastlet(pod.Name, uid, 3, fastletapi.AdmissionStateOpen, now)
		info.Admission.Capacity = 4
		info.ResourceCommitted = placement.ResourceDemand{
			CPU: resource.MustParse("3"), Memory: resource.MustParse("6Gi"),
		}
		info.ResourceReceivedAt = now
		observed[pod.Name+"/"+uid] = info
		if pods[index].Annotations == nil {
			pods[index].Annotations = make(map[string]string)
		}
		pods[index].Annotations[fastletsettings.CommitmentCapacityAnnotation] = `{"cpu":"4","memory":"8Gi"}`
	}
	sandbox := apiv1alpha2.Sandbox{
		Spec: apiv1alpha2.SandboxSpec{
			PoolRef: pool.Name,
			Resources: &apiv1alpha2.SandboxResourceRequirements{Limits: apiv1alpha2.SandboxComputeResources{
				CPU: resource.MustParse("4"), Memory: resource.MustParse("4Gi"),
			}},
		},
		Status: apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePending}},
	}
	resolution, err := resolvePoolPendingResources(pool, []apiv1alpha2.Sandbox{sandbox}, observed, now)
	require.NoError(t, err)
	pending := resolution.admissible
	require.Len(t, pending, 1)
	require.Equal(t, int64(2000), pending[0].CPU.MilliValue())

	snapshot := resourcePoolSnapshotForTest(pool, pods, poolDemand{
		observedAt: now, observedFastlets: observed, sandboxes: []apiv1alpha2.Sandbox{sandbox}, pendingDemands: pending,
	})
	require.Equal(t, 3, snapshot.planCapacity(&SandboxPoolReconciler{}, nil).target,
		"aggregate free CPU is sufficient, but neither existing Fastlet can fit the two-CPU request")
}

func TestResourceAwareScaleDoesNotAddFastletWhenSmallOverridesFit(t *testing.T) {
	now := time.Date(2026, 10, 23, 9, 0, 0, 0, time.UTC)
	pool := resourceAwareScalingPool()
	pool.Spec.MaxSandboxesPerPod = 4
	pool.Spec.Capacity.BufferMin = 0
	pool.Spec.Capacity.BufferMax = 0
	pods := []corev1.Pod{
		*fastletPod("fastlet-a", "uid-a", "10.0.0.1"),
		*fastletPod("fastlet-b", "uid-b", "10.0.0.2"),
	}
	observed := make(map[string]placement.FastletInfo, len(pods))
	for index, pod := range pods {
		uid := string(pod.UID)
		info := resourceAwareControllerFastlet(pod.Name, uid, 3, fastletapi.AdmissionStateOpen, now)
		info.Admission.Capacity = 4
		info.ResourceCommitted = placement.ResourceDemand{
			CPU: resource.MustParse("3500m"), Memory: resource.MustParse("7Gi"),
		}
		info.ResourceReceivedAt = now
		observed[pod.Name+"/"+uid] = info
		if pods[index].Annotations == nil {
			pods[index].Annotations = make(map[string]string)
		}
		pods[index].Annotations[fastletsettings.CommitmentCapacityAnnotation] = `{"cpu":"4","memory":"8Gi"}`
	}
	sandboxes := make([]apiv1alpha2.Sandbox, 2)
	for index := range sandboxes {
		sandboxes[index] = apiv1alpha2.Sandbox{
			Spec: apiv1alpha2.SandboxSpec{
				PoolRef: pool.Name,
				Resources: &apiv1alpha2.SandboxResourceRequirements{Limits: apiv1alpha2.SandboxComputeResources{
					CPU: resource.MustParse("1"), Memory: resource.MustParse("2Gi"),
				}},
			},
			Status: apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePending}},
		}
	}
	resolution, err := resolvePoolPendingResources(pool, sandboxes, observed, now)
	require.NoError(t, err)
	pending := resolution.admissible
	require.Len(t, pending, 2)
	require.Equal(t, int64(500), pending[0].CPU.MilliValue())

	snapshot := resourcePoolSnapshotForTest(pool, pods, poolDemand{
		observedAt: now, observedFastlets: observed, sandboxes: sandboxes, pendingDemands: pending,
	})
	require.Equal(t, 2, snapshot.planCapacity(&SandboxPoolReconciler{}, nil).target,
		"each small request fits one physical slot even though neither remainder fits a default Sandbox")
}

func TestUnadmittableDemandDoesNotSuppressValidScaleOutOrBuffer(t *testing.T) {
	now := time.Date(2026, 10, 26, 8, 0, 0, 0, time.UTC)
	pool := resourceAwareScalingPool()
	pool.Spec.MaxSandboxesPerPod = 4
	pool.Spec.Capacity.BufferMin = 1
	pool.Spec.Capacity.BufferMax = 1
	pod := fastletPod("fastlet-full", "uid-full", "10.0.0.1")
	full := resourceAwareControllerFastlet("fastlet-full", "uid-full", 4, fastletapi.AdmissionStateOpen, now)
	full.Admission.Capacity = 4
	full.ResourceCommitted = placement.ResourceDemand{CPU: resource.MustParse("4"), Memory: resource.MustParse("8Gi")}
	full.ResourceReceivedAt = now
	observed := map[string]placement.FastletInfo{"fastlet-full/uid-full": full}

	valid := apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "valid", Namespace: pool.Namespace},
		Spec: apiv1alpha2.SandboxSpec{
			PoolRef: pool.Name,
			Resources: &apiv1alpha2.SandboxResourceRequirements{Limits: apiv1alpha2.SandboxComputeResources{
				CPU: resource.MustParse("2"), Memory: resource.MustParse("4Gi"),
			}},
		},
		Status: apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePending}},
	}
	oversized := valid.DeepCopy()
	oversized.Name = "oversized"
	oversized.Spec.Resources.Limits = apiv1alpha2.SandboxComputeResources{
		CPU: resource.MustParse("10"), Memory: resource.MustParse("20Gi"),
	}

	resolution, err := resolvePoolPendingResources(pool, []apiv1alpha2.Sandbox{valid, *oversized}, observed, now)
	require.NoError(t, err)
	require.Len(t, resolution.admissible, 1)
	require.Len(t, resolution.unadmittable, 1)
	require.Equal(t, "oversized", resolution.unadmittable[0].key.Name)
	require.Equal(t, orchestration.ReasonLimitExceedsFastletBudget, resolution.unadmittable[0].reason)

	snapshot := resourcePoolSnapshotForTest(pool, []corev1.Pod{*pod}, poolDemand{
		observedAt: now, observedFastlets: observed, sandboxes: []apiv1alpha2.Sandbox{valid, *oversized}, pendingDemands: resolution.admissible,
	})
	require.Equal(t, 2, snapshot.planCapacity(&SandboxPoolReconciler{}, nil).target,
		"the valid pending Sandbox and buffer must still create one fresh Fastlet")

	resolution, err = resolvePoolPendingResources(pool, []apiv1alpha2.Sandbox{*oversized}, observed, now)
	require.NoError(t, err)
	require.Empty(t, resolution.admissible)
	snapshot = resourcePoolSnapshotForTest(pool, []corev1.Pod{*pod}, poolDemand{
		observedAt: now, observedFastlets: observed, sandboxes: []apiv1alpha2.Sandbox{*oversized}, pendingDemands: resolution.admissible,
	})
	require.Equal(t, 2, snapshot.planCapacity(&SandboxPoolReconciler{}, nil).target,
		"an unadmittable Sandbox must not suppress the independent Pool buffer")
}

func TestResourceAwareScaleExcludesEveryFastletOnPressuredNode(t *testing.T) {
	now := time.Date(2026, 10, 23, 8, 0, 0, 0, time.UTC)
	pool := resourceAwareScalingPool()
	pods := []corev1.Pod{
		*fastletPod("fastlet-pressured", "uid-pressured", "10.0.0.1"),
		*fastletPod("fastlet-sibling", "uid-sibling", "10.0.0.2"),
	}
	pressured := resourceAwareControllerFastlet("fastlet-pressured", "uid-pressured", 0, fastletapi.AdmissionStateBlocked, now)
	pressured.NodeName = "node-a"
	pressured.ResourceReceivedAt = now
	pressured.Admission.Resources.Reason = fastletapi.AdmissionReasonNodeMemoryPressure
	sibling := resourceAwareControllerFastlet("fastlet-sibling", "uid-sibling", 0, fastletapi.AdmissionStateOpen, now)
	sibling.NodeName = "node-a"
	sibling.ResourceReceivedAt = now
	observed := map[string]placement.FastletInfo{
		"fastlet-pressured/uid-pressured": pressured,
		"fastlet-sibling/uid-sibling":     sibling,
	}

	blocked := placement.FreshHostMemoryPressureNodes([]placement.FastletInfo{pressured, sibling}, now, placement.DefaultObservationStaleAfter)
	snapshot := resourcePoolSnapshotForTest(pool, pods, poolDemand{observedAt: now, observedFastlets: observed, blockedNodes: blocked})
	require.Equal(t, 3, snapshot.planCapacity(&SandboxPoolReconciler{}, nil).target,
		"node pressure must remove sibling Fastlets from the same scaler view used by placement")
}

func TestResourceAwareScaleExcludesStartingFastletOnPressuredNode(t *testing.T) {
	now := time.Date(2026, 10, 23, 8, 0, 0, 0, time.UTC)
	pool := resourceAwareScalingPool()
	pressuredPod := fastletPod("fastlet-pressured", "uid-pressured", "10.0.0.1")
	pressuredPod.Spec.NodeName = "node-a"
	startingPod := fastletPod("fastlet-starting", "uid-starting", "")
	startingPod.Spec.NodeName = "node-a"
	startingPod.CreationTimestamp = metav1.NewTime(now.Add(-time.Minute))
	pods := []corev1.Pod{*pressuredPod, *startingPod}

	pressured := resourceAwareControllerFastlet("fastlet-pressured", "uid-pressured", 0, fastletapi.AdmissionStateBlocked, now)
	pressured.NodeName = "node-a"
	pressured.ResourceReceivedAt = now
	pressured.Admission.Resources.Reason = fastletapi.AdmissionReasonNodeMemoryPressure
	observed := map[string]placement.FastletInfo{
		"fastlet-pressured/uid-pressured": pressured,
	}
	reconciler := &SandboxPoolReconciler{FastletStartupGrace: 2 * time.Minute}

	blocked := placement.FreshHostMemoryPressureNodes([]placement.FastletInfo{pressured}, now, placement.DefaultObservationStaleAfter)
	snapshot := resourcePoolSnapshotForTest(pool, pods, poolDemand{observedAt: now, observedFastlets: observed, blockedNodes: blocked})
	require.Equal(t, 3, snapshot.planCapacity(reconciler, nil).target,
		"a starting sibling on the pressured node must not contribute nominal startup-grace capacity")
}

func TestResourceAwareScaleAppliesPressureObservedByAnotherPool(t *testing.T) {
	now := time.Date(2026, 10, 23, 8, 0, 0, 0, time.UTC)
	pool := resourceAwareScalingPool()
	pod := fastletPod("fastlet-current-pool", "uid-current", "10.0.0.2")
	pod.Spec.NodeName = "node-a"
	open := resourceAwareControllerFastlet("fastlet-current-pool", "uid-current", 0, fastletapi.AdmissionStateOpen, now)
	open.NodeName = "node-a"
	open.ResourceReceivedAt = now
	observed := map[string]placement.FastletInfo{"fastlet-current-pool/uid-current": open}

	snapshot := resourcePoolSnapshotForTest(pool, []corev1.Pod{*pod}, poolDemand{
		observedAt: now, observedFastlets: observed, blockedNodes: map[string]struct{}{"node-a": {}},
	})
	require.Equal(t, 2, snapshot.planCapacity(&SandboxPoolReconciler{}, nil).target,
		"fresh node pressure reported by a different Pool must remove this Pool's sibling capacity")
}

func TestResourceAwareScaleKeepsPlannedUpgradeRemovalTarget(t *testing.T) {
	now := time.Date(2026, 10, 27, 8, 0, 0, 0, time.UTC)
	pool := resourceAwareScalingPool()
	pool.Spec.MaxSandboxesPerPod = 4
	pool.Spec.Capacity.BufferMin = 1
	pool.Spec.Capacity.BufferMax = 1
	const desiredHash = "desired-template"

	oldPod := fastletPod("fastlet-old", "uid-old", "10.0.0.1")
	oldPod.Annotations = map[string]string{
		placement.AnnotationPodTemplateHash: "old-template",
		placement.AnnotationDraining:        "true",
		placement.AnnotationDrainReason:     placement.DrainReasonPlannedUpgrade,
	}
	newPod := fastletPod("fastlet-new", "uid-new", "10.0.0.2")
	newPod.Annotations = map[string]string{
		placement.AnnotationPodTemplateHash:          desiredHash,
		fastletsettings.CommitmentCapacityAnnotation: `{"cpu":"4","memory":"8Gi"}`,
	}
	newInfo := resourceAwareControllerFastlet("fastlet-new", "uid-new", 0, fastletapi.AdmissionStateOpen, now)
	newInfo.ResourceReceivedAt = now

	oldPod.Annotations[placement.AnnotationDrainID] = "upgrade-drain"
	newPod.Annotations[annotationPoolAdoption] = poolAdoptionKey(oldPod.UID, "upgrade-drain")
	snapshot := resourcePoolSnapshotForTest(pool, []corev1.Pod{*oldPod, *newPod}, poolDemand{
		observedAt: now, observedFastlets: map[string]placement.FastletInfo{podIdentity(newPod): newInfo},
	})
	plan := snapshot.planCapacity(&SandboxPoolReconciler{}, nil)
	require.Equal(t, 1, plan.steady)
	require.Equal(t, 1, plan.target,
		"an upgrade drain is already a committed removal and must not trigger another surge")
}

func TestResourceAwareScaleDownPrefersEmptyFastletOverPendingAssignment(t *testing.T) {
	now := time.Date(2026, 10, 27, 9, 0, 0, 0, time.UTC)
	pool := resourceAwareScalingPool()
	pool.Spec.MaxSandboxesPerPod = 4
	pool.Spec.Capacity.BufferMin = 0
	pool.Spec.Capacity.BufferMax = 0
	pods := []corev1.Pod{
		*fastletPod("fastlet-a", "uid-a", "10.0.0.1"),
		*fastletPod("fastlet-b", "uid-b", "10.0.0.2"),
	}
	observed := make(map[string]placement.FastletInfo, len(pods))
	for _, pod := range pods {
		info := resourceAwareControllerFastlet(pod.Name, string(pod.UID), 0, fastletapi.AdmissionStateOpen, now)
		info.Admission.Capacity = 4
		info.ResourceReceivedAt = now
		observed[podIdentity(&pod)] = info
	}
	sandbox := assignedSandbox("sandbox-a", "fastlet-a", "uid-a")
	sandbox.Generation = 1
	sandbox.Status.Runtime.State = apiv1alpha2.RuntimePending

	snapshot := resourcePoolSnapshotForTest(pool, pods, poolDemand{
		observedAt: now, sandboxes: []apiv1alpha2.Sandbox{sandbox}, observedFastlets: observed,
	})
	plan := snapshot.planCapacity(&SandboxPoolReconciler{}, nil)
	require.Equal(t, 1, plan.target)
	require.Len(t, plan.drain, 1)
	require.Equal(t, "fastlet-b/uid-b", podIdentity(plan.drain[0]),
		"prefer the empty Fastlet over one that already has a Sandbox assignment")
}

func TestPoolCapacityConditionReportsPoolMaxLimit(t *testing.T) {
	pool := resourceAwareScalingPool()
	pool.Spec.Capacity.PoolMax = 2

	condition := poolCapacityCondition(pool, 3, true)
	require.Equal(t, apiv1alpha2.PoolConditionCapacityAvailable, condition.Type)
	require.Equal(t, metav1.ConditionFalse, condition.Status)
	require.Equal(t, apiv1alpha2.ReasonPoolMaxReached, condition.Reason)
	require.Contains(t, condition.Message, "requires 3 Fastlet Pods")
	require.Contains(t, condition.Message, "poolMax limits the Pool to 2")

	condition = poolCapacityCondition(pool, 2, false)
	require.Equal(t, metav1.ConditionTrue, condition.Status)
	require.Equal(t, apiv1alpha2.ReasonCapacityAvailable, condition.Reason)
}

func TestPlanSlotBasedCapacityPreservesPoolLimits(t *testing.T) {
	for _, tt := range []struct {
		name        string
		pending     int32
		poolMin     int32
		poolMax     int32
		wantTarget  int32
		wantLimited bool
	}{
		{name: "applies minimum", pending: 1, poolMin: 2, wantTarget: 2},
		{name: "reports cap on slot demand", pending: 3, poolMax: 2, wantTarget: 2, wantLimited: true},
		{name: "zero maximum is unbounded", pending: 3, wantTarget: 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pool := resourceAwareScalingPool()
			pool.Spec.SandboxResources = testSandboxResources()
			pool.Spec.MaxSandboxesPerPod = 1
			pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: tt.poolMin, PoolMax: tt.poolMax}
			plan := planSlotBasedCapacity(pool, poolDemand{pendingCount: tt.pending})
			require.Equal(t, tt.wantTarget, plan.cappedTarget)
			wantCondition := metav1.ConditionTrue
			if tt.wantLimited {
				wantCondition = metav1.ConditionFalse
			}
			require.Equal(t, apiv1alpha2.PoolConditionCapacityAvailable, plan.condition.Type)
			require.Equal(t, wantCondition, plan.condition.Status)
		})
	}
}

func TestResourcePoolPlannerPreservesPoolLimits(t *testing.T) {
	for _, tt := range []struct {
		name          string
		pending       int
		poolMin       int32
		poolMax       int32
		wantRequested int
		wantTarget    int
	}{
		{name: "applies minimum", poolMin: 2, wantRequested: 2, wantTarget: 2},
		{name: "caps growth", pending: 3, poolMax: 2, wantRequested: 3, wantTarget: 2},
		{name: "zero maximum is unbounded", pending: 3, wantRequested: 3, wantTarget: 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pool := resourceAwareScalingPool()
			pool.Spec.MaxSandboxesPerPod = 1
			pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: tt.poolMin, PoolMax: tt.poolMax}
			demand := poolDemand{pendingDemands: make([]placement.ResourceDemand, tt.pending)}
			for i := range demand.pendingDemands {
				demand.pendingDemands[i] = defaultSandboxDemandForTest(pool)
			}
			snapshot := resourcePoolSnapshotForTest(pool, nil, demand)
			plan := snapshot.planCapacity(&SandboxPoolReconciler{}, nil)
			require.Equal(t, tt.wantRequested, plan.requested)
			require.Equal(t, tt.wantTarget, plan.target)
		})
	}
}

func TestPoolSummarySeparatesFastletsResourcesAndSandboxes(t *testing.T) {
	now := time.Date(2026, 10, 22, 8, 0, 0, 0, time.UTC)
	pool := resourceAwareScalingPool()
	pods := []corev1.Pod{
		*fastletPod("fastlet-open", "uid-open", "10.0.0.1"),
		*fastletPod("fastlet-blocked", "uid-blocked", "10.0.0.2"),
	}
	for index := range pods {
		if pods[index].Annotations == nil {
			pods[index].Annotations = make(map[string]string)
		}
		pods[index].Annotations[fastletsettings.CommitmentCapacityAnnotation] = `{"cpu":"4","memory":"8Gi"}`
	}
	registry := placement.NewInMemoryRegistry()
	seedControllerRegistry(t, registry, resourceAwareControllerFastlet("fastlet-open", "uid-open", 1, fastletapi.AdmissionStateOpen, now))
	seedControllerRegistry(t, registry, resourceAwareControllerFastlet("fastlet-blocked", "uid-blocked", 2, fastletapi.AdmissionStateBlocked, now))
	observed := resourceFastletsForPoolChildren(registry, pool, pods)

	fastlets, resources := summarizePoolFastlets(pool, pods, 2, 2, 0, 2, observed, nil, now)
	require.Equal(t, &apiv1alpha2.SandboxPoolFastletSummary{Desired: 2, Current: 2, Ready: 2, Busy: 2}, fastlets)
	require.Equal(t, "8", resources.Capacity.CPU.String())
	require.Equal(t, "16Gi", resources.Capacity.Memory.String())
	require.Equal(t, "3", resources.Committed.CPU.String())
	require.Equal(t, "6Gi", resources.Committed.Memory.String())
	require.Equal(t, "3", resources.Free.CPU.String())
	require.Equal(t, "6Gi", resources.Free.Memory.String())

	open := observed["fastlet-open/uid-open"]
	open.RejectedUntil = now.Add(time.Minute)
	observed["fastlet-open/uid-open"] = open
	_, resources = summarizePoolFastlets(pool, pods, 2, 2, 0, 2, observed, nil, now)
	require.Zero(t, resources.Free.CPU.Sign(), "Pool summary must use the same rejection cooldown as placement")
	require.Zero(t, resources.Free.Memory.Sign(), "Pool summary must use the same rejection cooldown as placement")

	terminatingAt := metav1.NewTime(now)
	sandboxes := []apiv1alpha2.Sandbox{
		{Spec: apiv1alpha2.SandboxSpec{PoolRef: "pool-a"}, Status: apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimeReady}}},
		{Spec: apiv1alpha2.SandboxSpec{PoolRef: "pool-a"}, Status: apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePaused}}},
		{Spec: apiv1alpha2.SandboxSpec{PoolRef: "pool-a"}, Status: apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePending}}},
		{ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &terminatingAt}, Spec: apiv1alpha2.SandboxSpec{PoolRef: "pool-a"}},
		{Spec: apiv1alpha2.SandboxSpec{PoolRef: "pool-a"}, Status: apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimeFailed}}},
	}
	summary := summarizePoolSandboxes(sandboxes, "pool-a")
	require.Equal(t, &apiv1alpha2.SandboxPoolSandboxSummary{Total: 5, Pending: 1, Running: 1, Paused: 1, Terminating: 1, Failed: 1}, summary)
}

func TestPoolSummaryExcludesDrainingPodBeforeRegistryUpdate(t *testing.T) {
	now := time.Date(2026, 10, 22, 8, 0, 0, 0, time.UTC)
	pool := resourceAwareScalingPool()
	pods := []corev1.Pod{
		*fastletPod("serving", "uid-serving", "10.0.0.1"),
		*fastletPod("draining", "uid-draining", "10.0.0.2"),
	}
	registry := placement.NewInMemoryRegistry()
	for i := range pods {
		pod := &pods[i]
		pod.Annotations = map[string]string{fastletsettings.CommitmentCapacityAnnotation: `{"cpu":"4","memory":"8Gi"}`}
		seedControllerRegistry(t, registry, resourceAwareControllerFastlet(pod.Name, string(pod.UID), 1, fastletapi.AdmissionStateOpen, now))
	}
	observed := resourceFastletsForPoolChildren(registry, pool, pods)
	pods[1].Annotations[placement.AnnotationDraining] = poolAnnotationTrue

	fastlets, resources := summarizePoolFastlets(pool, pods, 2, 2, 0, 2, observed, nil, now)
	require.Equal(t, int32(1), fastlets.Draining)
	require.Equal(t, "8", resources.Capacity.CPU.String())
	require.Equal(t, "16Gi", resources.Capacity.Memory.String())
	require.Equal(t, "2", resources.Committed.CPU.String())
	require.Equal(t, "4Gi", resources.Committed.Memory.String())
	require.Equal(t, "3", resources.Free.CPU.String())
	require.Equal(t, "6Gi", resources.Free.Memory.String())
}

func TestPoolStructuredSummaryUpdatesAtLowFrequency(t *testing.T) {
	observedAt := time.Date(2026, 10, 22, 8, 0, 0, 0, time.UTC)
	pool := &apiv1alpha2.SandboxPool{}
	first := poolObservation{
		currentPods: 1, observedAt: observedAt,
		fastlets:  &apiv1alpha2.SandboxPoolFastletSummary{Current: 1},
		sandboxes: &apiv1alpha2.SandboxPoolSandboxSummary{Total: 1},
	}
	require.True(t, first.apply(pool))
	require.Equal(t, int32(1), pool.Status.Sandboxes.Total)

	withinWindow := first
	withinWindow.observedAt = observedAt.Add(30 * time.Second)
	withinWindow.sandboxes = &apiv1alpha2.SandboxPoolSandboxSummary{Total: 2}
	require.False(t, withinWindow.apply(pool), "summary-only changes are intentionally rate limited")
	require.Equal(t, int32(1), pool.Status.Sandboxes.Total)

	afterWindow := withinWindow
	afterWindow.observedAt = observedAt.Add(time.Minute + time.Second)
	require.True(t, afterWindow.apply(pool))
	require.Equal(t, int32(2), pool.Status.Sandboxes.Total)
}

func resourceAwareScalingPool() *apiv1alpha2.SandboxPool {
	return &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "default"},
		Spec: apiv1alpha2.SandboxPoolSpec{
			MaxSandboxesPerPod: 10,
			Capacity:           apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 10, BufferMin: 2, BufferMax: 4},
			SandboxResources: apiv1alpha2.NewResourceAwareSandboxResourceProfile(
				resource.MustParse("2"), resource.MustParse("4Gi"), resource.MustParse("2"), resource.MustParse("2"), 256,
			),
		},
	}
}

func resourceAwareCommitmentCapacity(pool *apiv1alpha2.SandboxPool) apiv1alpha2.SandboxComputeResources {
	capacity, _, err := pool.Spec.SandboxResources.ResolveFastletCapacity(pool.Spec.MaxSandboxesPerPod)
	if err != nil {
		panic(err)
	}
	return capacity
}

func resourceAwareControllerFastlet(name, uid string, used int, state fastletapi.AdmissionState, now time.Time) placement.FastletInfo {
	return placement.FastletInfo{
		ID: placement.FastletID(name), Namespace: "default", PoolName: "pool-a", PodName: name, PodUID: uid,
		PodReady: true, RuntimeReady: true, InfraReady: true, LastHeartbeat: now,
		Admission: fastletapi.AdmissionStatus{Capacity: 10, Used: used, Running: used, Resources: &fastletapi.ResourceAdmissionStatus{
			Version: "v2", Epoch: "epoch-" + name, Revision: 1,
			Capacity:  fastletapi.SandboxResourceVector{CPU: "4", Memory: "8Gi"},
			Committed: fastletapi.SandboxResourceVector{CPU: fmt.Sprintf("%d", used), Memory: fmt.Sprintf("%dGi", used*2)},
			State:     state,
		}},
		ResourceCapacity: placement.ResourceDemand{CPU: resource.MustParse("4"), Memory: resource.MustParse("8Gi")},
	}
}

func TestConstructPodUsesRuntimeProfileAndFixedResources(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	reconciler := &SandboxPoolReconciler{
		Scheme: scheme, Catalog: runtimecatalog.Builtin(),
		FastletProxyImage: "fastlet-proxy:test", RouteVerifyPublicKey: "test-public-key",
	}
	runtimeClass := "must-not-leak"
	automount := true
	pool := &apiv1alpha2.SandboxPool{
		TypeMeta:   metav1.TypeMeta{APIVersion: apiv1alpha2.GroupVersion.String(), Kind: "SandboxPool"},
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "default", UID: types.UID("pool-uid")},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime:            apiv1alpha2.RuntimeContainer,
			MaxSandboxesPerPod: 5,
			InfraComponents:    []apiv1alpha2.InfraComponent{testInlineComponent()},
			WarmImages:         []string{"alpine:latest", "ubuntu:24.04"},
			SandboxResources: apiv1alpha2.NewLegacySandboxResourceProfile(
				resource.MustParse("1"), resource.MustParse("1Gi"), 256,
			),
			FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				RuntimeClassName:             &runtimeClass,
				AutomountServiceAccountToken: &automount,
				Containers: []corev1.Container{{
					Name: "fastlet", Image: "fastlet:test",
					Env: []corev1.EnvVar{
						{Name: "FAST_SANDBOX_RUNTIME", Value: "attacker-runtime"},
						{Name: "FASTLET_CAPACITY", Value: "999"},
						{Name: "FASTLET_CONTROL_PORT", Value: ":9999"},
					},
					ReadinessProbe: &corev1.Probe{ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"true"}}}},
				}},
			}},
		},
	}
	runtimePlan, err := runtimeenv.ResolveDefault(reconciler.Catalog, pool.Spec.Runtime)
	require.NoError(t, err)
	profile := runtimePlan.Profile
	pod, err := reconciler.constructPodWithRuntimePlan(pool, runtimePlan)
	require.NoError(t, err)
	requireComponentLogging(t, &pod.Spec, "fastlet", fastletProxyContainerName)
	require.Nil(t, pod.Spec.RuntimeClassName)
	require.NotNil(t, pod.Spec.AutomountServiceAccountToken)
	require.False(t, *pod.Spec.AutomountServiceAccountToken)
	require.Equal(t, "container", envValue(pod.Spec.Containers[0].Env, "FAST_SANDBOX_RUNTIME"))
	require.Equal(t, profile.ProfileHash, envValue(pod.Spec.Containers[0].Env, "FAST_SANDBOX_RUNTIME_PROFILE_HASH"))
	require.Equal(t, profile.ProfileHash, pod.Annotations["fast-sandbox.io/runtime-profile-hash"])
	require.Equal(t, pool.Spec.SandboxResources.Hash(), pod.Annotations["fast-sandbox.io/resource-profile-hash"])
	require.Equal(t, shortProfileIdentity(profile), pod.Labels["fast-sandbox.io/runtime-profile"])
	require.Equal(t, "5", envValue(pod.Spec.Containers[0].Env, "FASTLET_CAPACITY"))
	require.NotEmpty(t, envValue(pod.Spec.Containers[0].Env, "FAST_SANDBOX_INFRA_REVISION"))
	require.Equal(t, envValue(pod.Spec.Containers[0].Env, "FAST_SANDBOX_INFRA_REVISION"), pod.Annotations["fast-sandbox.io/infra-revision"])
	require.Equal(t, "/etc/fast-sandbox/infra/plan.json", envValue(pod.Spec.Containers[0].Env, "FAST_SANDBOX_INFRA_PLAN_PATH"))
	require.Equal(t, "/etc/fast-sandbox/runtime/plan.json", envValue(pod.Spec.Containers[0].Env, "FAST_SANDBOX_RUNTIME_PLAN_PATH"))
	require.Empty(t, envValue(pod.Spec.Containers[0].Env, fastletauth.IssuerEnv), "the auth anchor is injected only when the reconciler resolved it")
	require.Empty(t, envValue(pod.Spec.Containers[0].Env, "RUNTIME_SOCKET"))
	require.Empty(t, envValue(pod.Spec.Containers[0].Env, "FAST_SANDBOX_SNAPSHOTTER"))
	require.Empty(t, envValue(pod.Spec.Containers[0].Env, "FAST_SANDBOX_KUBELET_ROOT"))
	require.Empty(t, envValue(pod.Spec.Containers[0].Env, "FAST_SANDBOX_RESOURCE_CPU"))
	require.Empty(t, envValue(pod.Spec.Containers[0].Env, "FAST_SANDBOX_RESOURCE_MEMORY"))
	require.Empty(t, envValue(pod.Spec.Containers[0].Env, "FAST_SANDBOX_RESOURCE_PIDS"))
	require.Empty(t, envValue(pod.Spec.Containers[0].Env, "FAST_SANDBOX_WARM_IMAGES"))
	require.Equal(t, fastletsettings.MountPath, envValue(pod.Spec.Containers[0].Env, fastletsettings.EnvDir))
	require.NotNil(t, pod.Annotations["fast-sandbox.io/settings-revision"])
	require.NotNil(t, volumeMountForContainer(pod, 0, fastletsettings.VolumeName))
	require.NotNil(t, volumeMountForContainer(pod, 0, fastletAuthTokenVolumeName),
		"the Fastlet container mounts its projected key-fetch credential")
	require.Nil(t, volumeMountForContainer(pod, 1, fastletAuthTokenVolumeName),
		"the proxy sidecar must not receive the key-fetch credential")
	require.Equal(t, runtimePlan.Revision, pod.Annotations["fast-sandbox.io/runtime-plan-revision"])
	require.NotEmpty(t, pod.Annotations[placement.AnnotationPodTemplateHash])
	require.Equal(t, shortRevision(pod.Annotations["fast-sandbox.io/infra-revision"]), pod.Labels["fast-sandbox.io/infra-revision"])
	require.Equal(t, ":5758", envValue(pod.Spec.Containers[0].Env, "FASTLET_CONTROL_PORT"))
	require.NotNil(t, pod.Spec.Containers[0].ReadinessProbe)
	require.Equal(t, "/readyz", pod.Spec.Containers[0].ReadinessProbe.HTTPGet.Path)
	require.Equal(t, int32(5758), pod.Spec.Containers[0].ReadinessProbe.HTTPGet.Port.IntVal)
	require.Len(t, pod.Spec.Containers, 2)
	require.Equal(t, "fastlet-proxy", pod.Spec.Containers[1].Name)
	require.Equal(t, "fastlet-proxy:test", pod.Spec.Containers[1].Image)
	require.Equal(t, "test-public-key", envValue(pod.Spec.Containers[1].Env, "FAST_SANDBOX_ROUTE_VERIFY_PUBLIC_KEY"))
	require.Equal(t, ":9093", envValue(pod.Spec.Containers[1].Env, "FASTLET_PROXY_METRICS_ADDRESS"))
	require.Equal(t, int32(9093), containerPortForName(t, &pod.Spec.Containers[1], "proxy-metrics"))
	require.Equal(t, int32(5780), pod.Spec.Containers[1].ReadinessProbe.HTTPGet.Port.IntVal)
	require.Equal(t, "50m", pod.Spec.Containers[1].Resources.Requests.Cpu().String())
	require.Equal(t, "64Mi", pod.Spec.Containers[1].Resources.Requests.Memory().String())
	require.Equal(t, "250m", pod.Spec.Containers[1].Resources.Limits.Cpu().String())
	require.Equal(t, "256Mi", pod.Spec.Containers[1].Resources.Limits.Memory().String())
	require.Equal(t, "/run/fast-sandbox/proxy/control.sock", envValue(pod.Spec.Containers[0].Env, "FASTLET_PROXY_CONTROL_SOCKET"))
	require.NotNil(t, volumeMountForContainer(pod, 0, "proxy-control"))
	require.NotNil(t, volumeMountForContainer(pod, 1, "proxy-control"))

	cpu := pod.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU]
	memory := pod.Spec.Containers[0].Resources.Requests[corev1.ResourceMemory]
	require.Equal(t, "5100m", cpu.String())
	require.Equal(t, "5248Mi", memory.String())
	cpuLimit := pod.Spec.Containers[0].Resources.Limits[corev1.ResourceCPU]
	memoryLimit := pod.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory]
	require.Equal(t, "5100m", cpuLimit.String())
	require.Equal(t, "5248Mi", memoryLimit.String())
	require.True(t, hasHostPath(pod, "/run/containerd"))
	require.True(t, hasHostPath(pod, "/var/lib/containerd"))
	require.True(t, hasHostPath(pod, podcgroup.HostPath))
	require.False(t, volumeMountForNamedContainer(t, pod, "fastlet", podcgroup.VolumeName).ReadOnly)
	require.True(t, hasHostPath(pod, "/run/fast-sandbox/netns"))
	propagation := volumeMount(pod, "fast-sandbox-netns")
	require.NotNil(t, propagation)
	require.Equal(t, corev1.MountPropagationBidirectional, *propagation)
	configuredReconciler := &SandboxPoolReconciler{
		Scheme: reconciler.Scheme, Catalog: reconciler.Catalog,
		FastletProxyImage: reconciler.FastletProxyImage, RouteVerifyPublicKey: reconciler.RouteVerifyPublicKey,
	}
	configuredReconciler.FastletProxyResources = corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("250m"), corev1.ResourceMemory: resource.MustParse("1Gi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("4Gi"),
		},
	}
	configuredPod, err := configuredReconciler.constructPod(pool, profile)
	require.NoError(t, err)
	require.Equal(t, "250m", configuredPod.Spec.Containers[1].Resources.Requests.Cpu().String())
	require.Equal(t, "1Gi", configuredPod.Spec.Containers[1].Resources.Requests.Memory().String())
	require.Equal(t, "1", configuredPod.Spec.Containers[1].Resources.Limits.Cpu().String())
	require.Equal(t, "4Gi", configuredPod.Spec.Containers[1].Resources.Limits.Memory().String())
	require.NotEqual(t, pod.Annotations[placement.AnnotationPodTemplateHash], configuredPod.Annotations[placement.AnnotationPodTemplateHash])

	samePod, err := reconciler.constructPod(pool, profile)
	require.NoError(t, err)
	require.Equal(t, pod.Annotations[placement.AnnotationPodTemplateHash], samePod.Annotations[placement.AnnotationPodTemplateHash])
	pool.Spec.WarmImages = append(pool.Spec.WarmImages, "busybox:latest")
	changedPod, err := reconciler.constructPod(pool, profile)
	require.NoError(t, err)
	require.NotEqual(t, pod.Annotations[placement.AnnotationPodTemplateHash], changedPod.Annotations[placement.AnnotationPodTemplateHash])
}

func TestApplyFastletResourcesAllowsExplicitAggregateOvercommit(t *testing.T) {
	container := corev1.Container{
		Name: "fastlet",
		Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("5"),
			corev1.ResourceMemory: resource.MustParse("5Gi"),
		}},
	}
	overhead := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("100m"),
		corev1.ResourceMemory: resource.MustParse("128Mi"),
	}
	sandbox := apiv1alpha2.NewLegacySandboxResourceProfile(
		resource.MustParse("1"), resource.MustParse("1Gi"), 128,
	)

	require.NoError(t, applyFastletResources(&container, overhead, sandbox, 10))
	require.Equal(t, "5", container.Resources.Limits.Cpu().String())
	require.Equal(t, "5Gi", container.Resources.Limits.Memory().String())
	require.Equal(t, "5", container.Resources.Requests.Cpu().String())
	require.Equal(t, "5Gi", container.Resources.Requests.Memory().String())
}

func TestApplyFastletResourcesPreservesLegacyLimitBelowOneSandbox(t *testing.T) {
	container := corev1.Container{
		Name: "fastlet",
		Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("500m"),
			corev1.ResourceMemory: resource.MustParse("512Mi"),
		}},
	}
	overhead := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("100m"),
		corev1.ResourceMemory: resource.MustParse("128Mi"),
	}
	sandbox := apiv1alpha2.NewLegacySandboxResourceProfile(
		resource.MustParse("1"), resource.MustParse("1Gi"), 128,
	)

	require.NoError(t, applyFastletResources(&container, overhead, sandbox, 10))
	require.Equal(t, "500m", container.Resources.Limits.Cpu().String())
	require.Equal(t, "512Mi", container.Resources.Limits.Memory().String())
	require.Equal(t, "500m", container.Resources.Requests.Cpu().String())
	require.Equal(t, "512Mi", container.Resources.Requests.Memory().String())
}

func TestApplyFastletResourcesRejectsLimitBelowRuntimeOverhead(t *testing.T) {
	container := corev1.Container{
		Name: "fastlet",
		Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("50m"),
			corev1.ResourceMemory: resource.MustParse("64Mi"),
		}},
	}
	overhead := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse("100m"),
		corev1.ResourceMemory: resource.MustParse("128Mi"),
	}
	sandbox := apiv1alpha2.NewLegacySandboxResourceProfile(
		resource.MustParse("1"), resource.MustParse("1Gi"), 128,
	)

	err := applyFastletResources(&container, overhead, sandbox, 10)
	require.ErrorContains(t, err, "below runtime overhead")
}

func TestCompileFastletResourcesDerivesCommitmentAndEnvelope(t *testing.T) {
	pool := &apiv1alpha2.SandboxPool{Spec: apiv1alpha2.SandboxPoolSpec{
		MaxSandboxesPerPod: 10,
		SandboxResources: apiv1alpha2.NewResourceAwareSandboxResourceProfile(
			resource.MustParse("2"), resource.MustParse("10Gi"), resource.MustParse("2"), resource.MustParse("2"), 256,
		),
		FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "fastlet"}}}},
	}}
	overhead := corev1.ResourceList{
		corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("128Mi"),
	}

	resolved, err := compileFastletResources(pool, overhead)
	require.NoError(t, err)
	require.Equal(t, "10", resolved.CommitmentCapacity.CPU.String())
	require.Equal(t, "50Gi", resolved.CommitmentCapacity.Memory.String())
	require.Equal(t, "10", resolved.SandboxRuntimeBudget.CPU.String())
	require.Equal(t, "50Gi", resolved.SandboxRuntimeBudget.Memory.String())
	require.Equal(t, int64(10_100), resolved.RuntimeEnvelope.CPU.MilliValue())
	expectedEnvelopeMemory := resource.MustParse("51328Mi")
	require.Equal(t, expectedEnvelopeMemory.Value(), resolved.RuntimeEnvelope.Memory.Value())
}

func TestCompileFastletResourcesEnvelopeFitsOneSandboxLimit(t *testing.T) {
	pool := &apiv1alpha2.SandboxPool{Spec: apiv1alpha2.SandboxPoolSpec{
		MaxSandboxesPerPod: 1,
		SandboxResources: apiv1alpha2.NewResourceAwareSandboxResourceProfile(
			resource.MustParse("2"), resource.MustParse("10Gi"), resource.MustParse("2"), resource.MustParse("2"), 256,
		),
		FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "fastlet"}}}},
	}}

	resolved, err := compileFastletResources(pool, nil)
	require.NoError(t, err)
	require.Equal(t, "1", resolved.CommitmentCapacity.CPU.String())
	require.Equal(t, "5Gi", resolved.CommitmentCapacity.Memory.String())
	require.Equal(t, "2", resolved.SandboxRuntimeBudget.CPU.String())
	require.Equal(t, "10Gi", resolved.SandboxRuntimeBudget.Memory.String())
	require.Equal(t, "2", resolved.RuntimeEnvelope.CPU.String())
	require.Equal(t, "10Gi", resolved.RuntimeEnvelope.Memory.String())
}

func TestCompileFastletResourcesRejectsResourceAwareRuntimeOwnerOverrides(t *testing.T) {
	pool := &apiv1alpha2.SandboxPool{Spec: apiv1alpha2.SandboxPoolSpec{
		MaxSandboxesPerPod: 10,
		SandboxResources: apiv1alpha2.NewResourceAwareSandboxResourceProfile(
			resource.MustParse("2"), resource.MustParse("10Gi"), resource.MustParse("2"), resource.MustParse("2"), 256,
		),
		FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "fastlet", Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("500m"),
			},
		}}}}},
	}}

	_, err := compileFastletResources(pool, nil)
	require.ErrorContains(t, err, "must not set resources.requests.cpu")
}

func TestConstructResourceAwarePodProjectsOneResolvedCapacity(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	reconciler := &SandboxPoolReconciler{
		Scheme: scheme, Catalog: runtimecatalog.Builtin(), FastletProxyImage: "fastlet-proxy:test",
	}
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "default", UID: types.UID("pool-uid")},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime: apiv1alpha2.RuntimeContainer, MaxSandboxesPerPod: 10,
			SandboxResources: apiv1alpha2.NewResourceAwareSandboxResourceProfile(
				resource.MustParse("2"), resource.MustParse("5Gi"), resource.MustParse("8"), resource.MustParse("1.25"), 256,
			),
			FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{
				{Name: "fastlet", Image: "fastlet:test"},
				{Name: "metrics", Image: "metrics:test", Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10m"), corev1.ResourceMemory: resource.MustParse("16Mi")},
					Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("20m"), corev1.ResourceMemory: resource.MustParse("32Mi")},
				}},
			}}},
		},
	}

	pod, err := reconciler.constructPod(pool, runtimecatalog.RuntimeProfile{Name: apiv1alpha2.RuntimeContainer})
	require.NoError(t, err)
	capacity, err := fastletsettings.DecodeCommitmentCapacity(pod.Annotations[fastletsettings.CommitmentCapacityAnnotation])
	require.NoError(t, err)
	require.Equal(t, "2500m", capacity.CPU.String())
	require.Equal(t, "40Gi", capacity.Memory.String())
	require.Equal(t, "2600m", pod.Spec.Containers[0].Resources.Requests.Cpu().String())
	require.Equal(t, "41088Mi", pod.Spec.Containers[0].Resources.Requests.Memory().String())
	require.Equal(t, pod.Spec.Containers[0].Resources.Requests, pod.Spec.Containers[0].Resources.Limits)
	require.Equal(t, "20m", pod.Spec.Containers[1].Resources.Limits.Cpu().String(), "sidecar resources remain independent")
	requireComponentLogging(t, &pod.Spec, "fastlet", fastletProxyContainerName)
	require.Equal(t, pool.Spec.FastletTemplate.Spec.Containers[1], pod.Spec.Containers[1], "tenant sidecar must remain unchanged")
}

func TestEnsureBoundedPodContainersRejectsUnboundedUserSidecar(t *testing.T) {
	podSpec := &corev1.PodSpec{Containers: []corev1.Container{
		{Name: "fastlet"},
		{Name: "metrics-extension"},
		{Name: "fastlet-proxy"},
	}}

	err := ensureBoundedPodContainers(podSpec, "fastlet")
	require.ErrorContains(t, err, `container "metrics-extension" must define a non-zero cpu limit`)
}

func testInlineComponent() apiv1alpha2.InfraComponent {
	return apiv1alpha2.InfraComponent{
		Name: "execd",
		Artifact: &apiv1alpha2.InfraArtifact{
			Source: apiv1alpha2.InfraArtifactSource{Image: &apiv1alpha2.InfraArtifactImage{
				Reference: "registry.example/execd@sha256:0000000000000000000000000000000000000000000000000000000000000000",
			}},
			Mappings: []apiv1alpha2.InfraArtifactMapping{{
				SourcePath: "/execd", TargetPath: "/.fast/components/execd/execd",
			}},
		},
		Process: apiv1alpha2.InfraProcess{
			Command: []string{"/.fast/components/execd/execd", "--port", "44772"},
			HealthCheck: apiv1alpha2.InfraHealthCheck{
				HTTPGet: &apiv1alpha2.InfraHTTPGet{Path: "/ping"},
			},
		},
		Endpoint: apiv1alpha2.InfraEndpoint{Protocol: "HTTP", Port: 44772},
	}
}

func TestScaleDownDrainsEmptyFastletBeforeDeletion(t *testing.T) {
	reconciler, k8sClient, drainer, pool := newDrainHarness(t, []apiv1alpha2.Sandbox{
		assignedSandbox("sandbox-a", "fastlet-a", "pod-a"),
	})

	result, err := reconciler.Reconcile(context.Background(), poolRequest(pool))
	require.NoError(t, err)
	require.Equal(t, drainRequeue, result.RequeueAfter)
	fastletA := getFastletPod(t, k8sClient, "fastlet-a")
	fastletB := getFastletPod(t, k8sClient, "fastlet-b")
	require.False(t, placement.PodDrainRequested(fastletA))
	require.True(t, placement.PodDrainRequested(fastletB), "the empty Fastlet must be selected before a loaded peer")
	require.NotEmpty(t, fastletB.Annotations[placement.AnnotationDrainAckedAt])

	// A fresh reconciler instance resumes from the durable Pod annotation and
	// removes the already-empty Fastlet without relying on process memory.
	replacement := &SandboxPoolReconciler{
		Client: k8sClient, Scheme: reconciler.Scheme, Catalog: reconciler.Catalog, FastletDrainer: drainer,
	}
	_, err = replacement.Reconcile(context.Background(), poolRequest(pool))
	require.NoError(t, err)
	var deleted corev1.Pod
	err = k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "fastlet-b"}, &deleted)
	require.True(t, client.IgnoreNotFound(err) == nil && err != nil)
	require.NotEmpty(t, drainer.requests)
}

func TestLoadedScaleDownFastletCancelsAtDrainTimeout(t *testing.T) {
	now := time.Date(2026, 7, 19, 8, 0, 0, 0, time.UTC)
	reconciler, k8sClient, _, pool := newDrainHarness(t, []apiv1alpha2.Sandbox{
		assignedSandbox("sandbox-a", "fastlet-a", "pod-a"),
		assignedSandbox("sandbox-b", "fastlet-b", "pod-b"),
	})
	reconciler.Now = func() time.Time { return now }
	reconciler.DrainTimeout = 5 * time.Minute
	_, err := reconciler.Reconcile(context.Background(), poolRequest(pool))
	require.NoError(t, err)
	draining := getFastletPod(t, k8sClient, "fastlet-a")
	require.True(t, placement.PodDrainRequested(draining))

	_, err = reconciler.Reconcile(context.Background(), poolRequest(pool))
	require.NoError(t, err)
	_ = getFastletPod(t, k8sClient, "fastlet-a")

	now = now.Add(6 * time.Minute)
	_, err = reconciler.Reconcile(context.Background(), poolRequest(pool))
	require.NoError(t, err)
	remaining := getFastletPod(t, k8sClient, "fastlet-a")
	require.False(t, placement.PodDrainRequested(remaining), "ordinary scale-down must not force-delete a loaded Fastlet")
}

func TestBoundedFirecrackerUpgradeNeverForcesLoadedFastlet(t *testing.T) {
	now := time.Now()
	r, k8s, drainer, pool := newDrainHarness(t, nil)
	r.Now = func() time.Time { return now }
	pool.Spec.Runtime = apiv1alpha2.RuntimeFirecracker
	pool.Spec.SandboxResources = resourceAwareScalingPool().Spec.SandboxResources
	pod := getFastletPod(t, k8s, "fastlet-a")
	pod.Annotations = map[string]string{
		placement.AnnotationDraining: "true", placement.AnnotationDrainReason: placement.DrainReasonPlannedUpgrade,
		placement.AnnotationDrainStartedAt: now.Add(-24 * time.Hour).Format(time.RFC3339Nano),
	}
	ctx := context.Background()
	require.NoError(t, k8s.Update(ctx, pod))
	for _, used := range []int{1, 0} {
		used := used
		drainer.respond = func(request *fastletapi.SetDrainingRequest) *fastletapi.SetDrainingResponse {
			admission := fastletapi.AdmissionStatus{Used: used, Running: used, Resources: &fastletapi.ResourceAdmissionStatus{
				Version: "v2", Epoch: "epoch-a", Revision: uint64(used + 1),
				Committed: fastletapi.SandboxResourceVector{CPU: fmt.Sprintf("%d", used), Memory: fmt.Sprintf("%dGi", used)},
			}}
			return &fastletapi.SetDrainingResponse{
				Draining: request.Draining, DrainID: request.DrainID, FastletPodUID: request.FastletPodUID,
				Admission: &admission, RuntimeReady: true,
			}
		}
		pod = getFastletPod(t, k8s, pod.Name)
		// Keep the Registry snapshot empty in both iterations. Only the atomic
		// drain response changes, reproducing the pre-ACK TOCTOU window.
		info := resourceAwareControllerFastlet(pod.Name, string(pod.UID), 0, fastletapi.AdmissionStateOpen, now)
		info.ResourceReceivedAt = now
		_, _, err := r.reconcileSlotBasedDrains(ctx, pool, []corev1.Pod{*pod}, poolDemand{observedFastlets: map[string]placement.FastletInfo{podIdentity(pod): info}}, slotBasedDrainPlan{})
		require.NoError(t, err)
	}
	var gone corev1.Pod
	err := k8s.Get(ctx, client.ObjectKeyFromObject(pod), &gone)
	require.Error(t, err)
	require.NoError(t, client.IgnoreNotFound(err))
}

func TestDrainSnapshotValidationFailsClosed(t *testing.T) {
	emptyResources := &fastletapi.ResourceAdmissionStatus{
		Version: "v2", Epoch: "epoch-a", Revision: 1,
		Committed: fastletapi.SandboxResourceVector{CPU: "0", Memory: "0"},
	}
	emptyAdmission := &fastletapi.AdmissionStatus{Resources: emptyResources}
	valid := &fastletapi.SetDrainingResponse{
		Draining: true, DrainID: "drain-a", FastletPodUID: "pod-a", Admission: emptyAdmission, RuntimeReady: true,
	}
	require.True(t, drainResponseEmpty(valid, true))

	missing := *valid
	missing.Admission = nil
	require.False(t, drainResponseEmpty(&missing, true))
	recovering := *valid
	recovering.Recovering = true
	require.False(t, drainResponseEmpty(&recovering, true))
	reaping := *valid
	reaping.ActiveReapingTasks = 1
	require.False(t, drainResponseEmpty(&reaping, true))
	loaded := *valid
	loadedAdmission := *emptyAdmission
	loadedAdmission.Used, loadedAdmission.Creating = 1, 1
	loaded.Admission = &loadedAdmission
	require.False(t, drainResponseEmpty(&loaded, true))
	invalidLedger := *valid
	invalidAdmission := *emptyAdmission
	invalidResources := *emptyResources
	invalidResources.Reason = fastletapi.AdmissionReasonUnsupportedProtocol
	invalidAdmission.Resources = &invalidResources
	invalidLedger.Admission = &invalidAdmission
	require.False(t, drainResponseEmpty(&invalidLedger, true))
}

func TestPlannedUpgradeWaitsForReadySurgeThenDrainsOldTemplate(t *testing.T) {
	reconciler, k8sClient, _, pool := newDrainHarness(t, []apiv1alpha2.Sandbox{
		assignedSandbox("sandbox-a", "fastlet-a", "pod-a"),
	})
	const desiredHash = "desired-template"

	oldPod := getFastletPod(t, k8sClient, "fastlet-a")
	oldPod.Annotations = map[string]string{placement.AnnotationPodTemplateHash: "old-template"}
	require.NoError(t, k8sClient.Update(context.Background(), oldPod))
	newPod := getFastletPod(t, k8sClient, "fastlet-b")
	newPod.Annotations = map[string]string{placement.AnnotationPodTemplateHash: desiredHash}
	newPod.Status.Phase = corev1.PodRunning
	require.NoError(t, k8sClient.Update(context.Background(), newPod))
	registry := placement.NewInMemoryRegistry()
	reconciler.Registry = registry

	oldPod = getFastletPod(t, k8sClient, "fastlet-a")
	newPod = getFastletPod(t, k8sClient, "fastlet-b")
	sandboxes := []apiv1alpha2.Sandbox{assignedSandbox("sandbox-a", "fastlet-a", "pod-a")}
	plan := reconciler.planSlotBasedUpgrade(pool, []corev1.Pod{*oldPod, *newPod}, desiredHash, 1, sandboxes, false)
	require.True(t, plan.waiting)
	require.Nil(t, plan.replacement)

	newPod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	seedControllerRegistry(t, registry, placement.FastletInfo{
		ID: placement.FastletID(newPod.Name), Namespace: newPod.Namespace, PodName: newPod.Name, PodUID: string(newPod.UID),
		PodReady: true, RuntimeReady: true, InfraReady: true, LastHeartbeat: time.Now(),
		Admission: fastletapi.AdmissionStatus{Capacity: 1},
	})
	plan = reconciler.planSlotBasedUpgrade(pool, []corev1.Pod{*oldPod, *newPod}, desiredHash, 1, sandboxes, false)
	require.True(t, plan.publishRevision)
	require.NotNil(t, plan.replacement)
	require.Equal(t, oldPod.UID, plan.replacement.UID)

	require.True(t, needsPlannedUpgradeSurge([]corev1.Pod{*oldPod}, 1, desiredHash))
	require.False(t, needsPlannedUpgradeSurge([]corev1.Pod{*oldPod, *newPod}, 1, desiredHash))
}

func surgeTestPod(name, templateHash string, ready bool) corev1.Pod {
	pod := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: map[string]string{placement.AnnotationPodTemplateHash: templateHash}}}
	if ready {
		pod.Status.Phase = corev1.PodRunning
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	} else {
		pod.Status.Phase = corev1.PodPending
	}
	return pod
}

func surgeTestPods(prefix, templateHash string, ready bool, count int) []corev1.Pod {
	pods := make([]corev1.Pod, 0, count)
	for index := range count {
		pods = append(pods, surgeTestPod(fmt.Sprintf("%s-%d", prefix, index), templateHash, ready))
	}
	return pods
}

func TestNeedsPlannedUpgradeSurgeBounds(t *testing.T) {
	const desiredHash = "desired-template"
	old := func(count int) []corev1.Pod { return surgeTestPods("old", "old-template", true, count) }
	starting := func(count int) []corev1.Pod { return surgeTestPods("new-starting", desiredHash, false, count) }
	ready := func(count int) []corev1.Pod { return surgeTestPods("new-ready", desiredHash, true, count) }
	join := func(groups ...[]corev1.Pod) []corev1.Pod {
		var pods []corev1.Pod
		for _, group := range groups {
			pods = append(pods, group...)
		}
		return pods
	}
	cases := []struct {
		name   string
		pods   []corev1.Pod
		target int32
		want   bool
	}{
		{"at target with outdated Pods", old(9), 9, true},
		{"below target is ordinary scale-up", old(8), 9, false},
		{"no outdated Pods", ready(9), 9, false},
		{"one surge Pod still starting", join(old(9), starting(1)), 9, false},
		{"one ready surge Pod waits for its drain", join(old(9), ready(1)), 9, false},
		{"after a drain the next surge Pod follows", join(old(8), ready(1)), 9, true},
		{"a starting replacement holds the next surge", join(old(8), starting(1)), 9, false},
		{"enough new-template Pods for the target", join(old(1), ready(1)), 1, false},
		{"zero target", old(2), 0, false},
		{"more outdated Pods than the target scale down first", old(10), 9, false},
	}
	for _, tc := range cases {
		require.Equal(t, tc.want, needsPlannedUpgradeSurge(tc.pods, tc.target, desiredHash), tc.name)
	}
}

// A surge Pod that cannot be scheduled must hold the upgrade, not multiply: the
// reconciler used to compare against the stabilized target, which grew with
// every surge Pod (238 Pods for a 9-Fastlet Pool on a full cluster).
func TestPlannedUpgradeSurgeStopsWhenSurgePodsStayPending(t *testing.T) {
	const desiredHash = "desired-template"
	pods := surgeTestPods("old", "old-template", true, 9)
	created := 0
	for range 1000 {
		if !needsPlannedUpgradeSurge(pods, 9, desiredHash) {
			continue
		}
		pods = append(pods, surgeTestPod(fmt.Sprintf("surge-%d", created), desiredHash, false))
		created++
	}
	require.Equal(t, maxPlannedUpgradeSurge, created)
}

// plannedUpgradeHarness is a ResourceAware Pool whose Fastlets all run an
// outdated template, so every Reconcile is in the middle of a planned upgrade.
type plannedUpgradeHarness struct {
	reconciler *SandboxPoolReconciler
	client     client.Client
	drainer    *recordingDrainer
	registry   *placement.InMemoryRegistry
	pool       *apiv1alpha2.SandboxPool
	now        *time.Time
}

func newPlannedUpgradeHarness(t *testing.T, fastlets int, poolMax int32, busy bool) *plannedUpgradeHarness {
	t.Helper()
	ctx := context.Background()
	now := time.Date(2026, 11, 27, 0, 0, 0, 0, time.UTC)
	var sandboxes []apiv1alpha2.Sandbox
	if busy {
		for index := range fastlets {
			sandbox := assignedSandbox(fmt.Sprintf("sandbox-%d", index), fmt.Sprintf("old-%d", index), fmt.Sprintf("old-uid-%d", index))
			sandbox.Status.Runtime.State = apiv1alpha2.RuntimeReady
			sandboxes = append(sandboxes, sandbox)
		}
	}
	reconciler, k8sClient, drainer, pool := newDrainHarness(t, sandboxes)
	reconciler.Now = func() time.Time { return now }
	for _, name := range []string{"fastlet-a", "fastlet-b"} {
		require.NoError(t, k8sClient.Delete(ctx, getFastletPod(t, k8sClient, name)))
	}
	resourceAware := resourceAwareScalingPool()
	pool.Spec.SandboxResources = resourceAware.Spec.SandboxResources
	pool.Spec.MaxSandboxesPerPod = resourceAware.Spec.MaxSandboxesPerPod
	pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: poolMax, BufferMin: 2, BufferMax: 4}
	require.NoError(t, k8sClient.Update(ctx, pool))
	registry := placement.NewInMemoryRegistry()
	reconciler.Registry = registry
	// The API server stamps creationTimestamp and a UID on create and the fake
	// client does not; Pool scaling counts a Pending Pod as starting capacity by
	// age, and the Registry matches heartbeats by Pod UID.
	created := 0
	reconciler.Client = interceptor.NewClient(k8sClient.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if stamp := obj.GetCreationTimestamp(); stamp.IsZero() {
				obj.SetCreationTimestamp(metav1.NewTime(now))
			}
			if obj.GetUID() == "" {
				created++
				obj.SetUID(types.UID(fmt.Sprintf("created-uid-%d", created)))
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	plan, err := runtimeenv.ResolveDefault(reconciler.Catalog, pool.Spec.Runtime)
	require.NoError(t, err)
	used := 1
	if busy {
		used = 4
	}
	for index := range fastlets {
		pod, err := reconciler.constructPodWithRuntimePlan(pool, plan)
		require.NoError(t, err)
		pod.Name, pod.GenerateName, pod.UID = fmt.Sprintf("old-%d", index), "", types.UID(fmt.Sprintf("old-uid-%d", index))
		pod.Annotations[placement.AnnotationPodTemplateHash] = "old-template"
		pod.Status.Phase = corev1.PodRunning
		pod.Status.PodIP = fmt.Sprintf("10.0.1.%d", index+1)
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		require.NoError(t, k8sClient.Create(ctx, pod))
		seedControllerRegistry(t, registry, resourceAwareControllerFastlet(pod.Name, string(pod.UID), used, fastletapi.AdmissionStateOpen, now))
	}
	return &plannedUpgradeHarness{reconciler: reconciler, client: k8sClient, drainer: drainer, registry: registry, pool: pool, now: &now}
}

func (h *plannedUpgradeHarness) pods(t *testing.T) []corev1.Pod {
	t.Helper()
	var pods corev1.PodList
	require.NoError(t, h.client.List(context.Background(), &pods, client.InNamespace(h.pool.Namespace), client.MatchingLabels(poolLabels(h.pool.Name))))
	return pods.Items
}

func newTemplatePods(pods []corev1.Pod) []corev1.Pod {
	var current []corev1.Pod
	for _, pod := range pods {
		if pod.Annotations[placement.AnnotationPodTemplateHash] != "old-template" {
			current = append(current, pod)
		}
	}
	return current
}

// #272: a surge Pod that cannot be scheduled used to raise the stabilized
// target, so every Reconcile created another one (one per pass, past PoolMax).
// Through the real Reconcile wiring (scale plan, PoolMax cap, upgrade target,
// scale-down stabilization) the upgrade now keeps exactly one surge Pod and
// waits for it.
func TestPlannedUpgradeReconcileKeepsOnePendingSurgePod(t *testing.T) {
	for _, test := range []struct {
		name     string
		fastlets int
		poolMax  int32
		busy     bool
	}{
		{name: "fixed 1/1 with busy Fastlet", fastlets: 1, poolMax: 1, busy: true},
		{name: "fixed 2/2 with idle Fastlets", fastlets: 2, poolMax: 2},
		{name: "fixed 2/2 with busy Fastlets", fastlets: 2, poolMax: 2, busy: true},
		{name: "PoolMax unset with busy Fastlets", fastlets: 4, busy: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			harness := newPlannedUpgradeHarness(t, test.fastlets, test.poolMax, test.busy)
			harness.pool.Spec.Capacity.PoolMin = int32(test.fastlets)
			if test.poolMax == 0 {
				harness.pool.Spec.Capacity.BufferMin = 0
			}
			require.NoError(t, harness.client.Update(t.Context(), harness.pool))
			harness.pool.Status.FastletRevision = "old-template"
			require.NoError(t, harness.client.Status().Update(t.Context(), harness.pool))
			for round := range 12 {
				_, err := harness.reconciler.Reconcile(context.Background(), poolRequest(harness.pool))
				require.NoError(t, err)
				pods := harness.pods(t)
				require.Len(t, newTemplatePods(pods), 1, "round %d: one surge Pod at a time", round)
				require.Len(t, pods, test.fastlets+1, "round %d: the Pool stays at most one Pod above its target", round)
				var persisted apiv1alpha2.SandboxPool
				require.NoError(t, harness.client.Get(t.Context(), client.ObjectKeyFromObject(harness.pool), &persisted))
				require.Equal(t, "old-template", persisted.Status.FastletRevision)
				if round > 0 {
					require.Equal(t, int32(test.fastlets+1), persisted.Status.CurrentPods)
				}
				*harness.now = harness.now.Add(2 * time.Second)
			}
			require.Empty(t, harness.drainer.requests, "no outdated Fastlet drains before its replacement is Ready")
		})
	}
}

// With a surge of one, the upgrade still progresses: once the surge Pod is
// Ready, one outdated Fastlet drains and no second surge Pod is created first.
func TestPlannedUpgradeReconcileDrainsAfterSurgePodIsReady(t *testing.T) {
	const fastlets = 2
	ctx := context.Background()
	harness := newPlannedUpgradeHarness(t, fastlets, 10, true)
	require.NoError(t, harness.client.Get(ctx, client.ObjectKeyFromObject(harness.pool), harness.pool))
	harness.pool.Spec.Capacity.PoolMin = fastlets
	require.NoError(t, harness.client.Update(ctx, harness.pool))
	harness.pool.Status.FastletRevision = "old-template"
	require.NoError(t, harness.client.Status().Update(ctx, harness.pool))
	_, err := harness.reconciler.Reconcile(ctx, poolRequest(harness.pool))
	require.NoError(t, err)
	harness.markSurgeReady(t)

	_, err = harness.reconciler.Reconcile(ctx, poolRequest(harness.pool))
	require.NoError(t, err)
	pods := harness.pods(t)
	require.Len(t, newTemplatePods(pods), 1, "no second surge Pod while an outdated Fastlet drains")
	draining := 0
	for _, pod := range pods {
		if placement.PodDrainRequested(&pod) {
			require.Equal(t, "old-template", pod.Annotations[placement.AnnotationPodTemplateHash])
			require.Equal(t, placement.DrainReasonPlannedUpgrade, pod.Annotations[placement.AnnotationDrainReason])
			draining++
		}
	}
	require.Equal(t, 1, draining, "the Ready surge Pod releases exactly one outdated Fastlet")
	require.NoError(t, harness.client.Get(ctx, client.ObjectKeyFromObject(harness.pool), harness.pool))
	require.Equal(t, "old-template", harness.pool.Status.FastletRevision, "a remaining old Fastlet can still serve")
	require.True(t, apiMeta.IsStatusConditionFalse(harness.pool.Status.Conditions, apiv1alpha2.PoolConditionScaleDownCandidate))
}

func TestReconcileRecoversScaleDownWithoutCancellingPlannedUpgrade(t *testing.T) {
	h := newPlannedUpgradeHarness(t, 4, 4, false)
	ctx := t.Context()
	h.pool.Spec.Capacity.PoolMin = 4
	require.NoError(t, h.client.Update(ctx, h.pool))
	for index, reason := range []string{placement.DrainReasonScaleDown, placement.DrainReasonPlannedUpgrade} {
		pod := getFastletPod(t, h.client, fmt.Sprintf("old-%d", index))
		pod.Annotations[placement.AnnotationDraining] = "true"
		pod.Annotations[placement.AnnotationDrainReason] = reason
		pod.Annotations[placement.AnnotationDrainStartedAt] = h.now.Add(time.Duration(index-2) * time.Second).Format(time.RFC3339Nano)
		pod.Annotations[placement.AnnotationDrainID] = reason
		require.NoError(t, h.client.Update(ctx, pod))
	}
	h.drainer.respond = func(request *fastletapi.SetDrainingRequest) *fastletapi.SetDrainingResponse {
		return &fastletapi.SetDrainingResponse{
			Draining: request.Draining, DrainID: request.DrainID, FastletPodUID: request.FastletPodUID, RuntimeReady: true,
			Admission: &fastletapi.AdmissionStatus{Resources: &fastletapi.ResourceAdmissionStatus{
				Version: "v2", Epoch: "empty", Revision: 1,
				Committed: fastletapi.SandboxResourceVector{CPU: "0", Memory: "0"},
			}},
		}
	}
	_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.Len(t, h.drainer.requests, 1)
	require.False(t, h.drainer.requests[0].Draining)
	require.Equal(t, "old-uid-0", h.drainer.requests[0].FastletPodUID)
	require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, "old-0")))
	oldUpgrade := getFastletPod(t, h.client, "old-1")
	require.True(t, placement.PodDrainRequested(oldUpgrade))
	require.Equal(t, placement.DrainReasonPlannedUpgrade, oldUpgrade.Annotations[placement.AnnotationDrainID])
	require.Len(t, h.pods(t), 4, "the existing upgrade still needs replacement capacity")
}

func TestScaleDownRecoveryRequiresServingRevision(t *testing.T) {
	serving, obsolete := surgeTestPod("serving", "v2", true), surgeTestPod("obsolete", "v1", true)
	for _, pod := range []*corev1.Pod{&serving, &obsolete} {
		pod.Annotations[placement.AnnotationDraining] = "true"
		pod.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonScaleDown
	}
	require.Equal(t, []*corev1.Pod{&serving}, ordinaryScaleDownDrains([]corev1.Pod{obsolete, serving}, "v2"))
}

func (h *plannedUpgradeHarness) markSurgeReady(t *testing.T) {
	t.Helper()
	surge := newTemplatePods(h.pods(t))
	require.Len(t, surge, 1)
	pod := surge[0]
	pod.Status.Phase = corev1.PodRunning
	pod.Status.PodIP = "10.0.2.1"
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	require.NoError(t, h.client.Status().Update(t.Context(), &pod))
	seedControllerRegistry(t, h.registry, resourceAwareControllerFastlet(pod.Name, string(pod.UID), 0, fastletapi.AdmissionStateOpen, *h.now))
	if placement.PodAwaitingSurgeAdmission(&pod) {
		_, err := h.reconciler.Reconcile(t.Context(), poolRequest(h.pool))
		require.NoError(t, err)
		require.Equal(t, placement.SurgeAdmissionOpen, getFastletPod(t, h.client, pod.Name).Annotations[placement.AnnotationSurgeAdmission])
	}
}

func TestReconcileInvalidPoolConditionAndTerminalPodCleanup(t *testing.T) {
	writeErr := errors.New("cannot write pool condition")
	for _, tt := range []struct {
		name          string
		infraInvalid  bool
		failWrite     bool
		wantErr       error
		wantRequeue   time.Duration
		wantPodDelete bool
	}{
		{
			name: "invalid Infra retires terminal Pod before retry", infraInvalid: true,
			wantRequeue: 30 * time.Second, wantPodDelete: true,
		},
		{
			name: "invalid Infra condition write failure stops cleanup", infraInvalid: true,
			failWrite: true, wantErr: writeErr,
		},
		{
			name:      "invalid Runtime condition write failure still requeues",
			failWrite: true, wantRequeue: 30 * time.Second,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			reconciler, k8sClient, _, pool := newDrainHarness(t, nil)
			conditionType := apiv1alpha2.PoolConditionRuntimeReady
			if tt.infraInvalid {
				component := testInlineComponent()
				component.Artifact = nil
				component.Delivery = apiv1alpha2.InfraDeliveryHostProcess
				pool.Spec.InfraComponents = []apiv1alpha2.InfraComponent{component}
				conditionType = apiv1alpha2.PoolConditionInfraReady
			} else {
				pool.Spec.Runtime = "unknown-runtime"
			}
			require.NoError(t, k8sClient.Update(ctx, pool))
			pod := getFastletPod(t, k8sClient, "fastlet-a")
			pod.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))}
			require.NoError(t, k8sClient.Update(ctx, pod))
			pod.Status.Phase = corev1.PodFailed
			require.NoError(t, k8sClient.Status().Update(ctx, pod))

			writes, deletes := 0, 0
			reconciler.Client = interceptor.NewClient(k8sClient.(client.WithWatch), interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, c client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					if name == "status" && apiMeta.IsStatusConditionFalse(obj.(*apiv1alpha2.SandboxPool).Status.Conditions, conditionType) {
						writes++
						if tt.failWrite {
							return writeErr
						}
					}
					return c.SubResource(name).Update(ctx, obj, opts...)
				},
				Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					deletes++
					require.Equal(t, pod.Name, obj.GetName())
					options := (&client.DeleteOptions{}).ApplyOptions(opts)
					require.NotNil(t, options.Preconditions)
					require.Equal(t, &pod.UID, options.Preconditions.UID)
					var persisted apiv1alpha2.SandboxPool
					require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(pool), &persisted))
					require.True(t, apiMeta.IsStatusConditionFalse(persisted.Status.Conditions, conditionType))
					return c.Delete(ctx, obj, opts...)
				},
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					require.IsType(t, &corev1.Secret{}, obj, "only the registry Secret can be provisioned before this return")
					return c.Create(ctx, obj, opts...)
				},
			})

			result, err := reconciler.Reconcile(ctx, poolRequest(pool))
			require.ErrorIs(t, err, tt.wantErr)
			require.Equal(t, ctrl.Result{RequeueAfter: tt.wantRequeue}, result)
			require.Equal(t, 1, writes)
			if tt.wantPodDelete {
				require.Equal(t, 1, deletes)
				require.True(t, apierrors.IsNotFound(k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{})))
			} else {
				require.Zero(t, deletes)
			}
		})
	}
}

func TestReconcilePodCreationPreservesStatusAndDrainOrder(t *testing.T) {
	const initialPods = 4
	createErr := errors.New("cannot create Fastlet Pod")
	for _, tt := range []struct {
		name        string
		scaleUp     bool
		failAttempt int
		wantPods    int
		wantEvents  []string
	}{
		{name: "surge persists observation before creation", wantPods: 5, wantEvents: []string{"summary", "create"}},
		{name: "failed surge preserves the observation", failAttempt: 1, wantPods: 4, wantEvents: []string{"summary", "create"}},
		{
			name: "scale-up publishes status before independent creates and cancellation", scaleUp: true,
			wantPods: 6, wantEvents: []string{"summary", "create", "create", "cancel"},
		},
		{
			name: "partial scale-up retains the first creation and still cancels the drain", scaleUp: true,
			failAttempt: 2, wantPods: 5, wantEvents: []string{"summary", "create", "create", "cancel"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			h := newPlannedUpgradeHarness(t, initialPods, initialPods, false)
			h.pool.Spec.Capacity.PoolMin = initialPods
			if tt.scaleUp {
				h.pool.Spec.Capacity.PoolMin, h.pool.Spec.Capacity.PoolMax = 6, 6
				require.NoError(t, h.client.Update(ctx, h.pool))
				pod := getFastletPod(t, h.client, "old-0")
				pod.Annotations[placement.AnnotationDraining] = "true"
				pod.Annotations[placement.AnnotationDrainReason] = placement.DrainReasonScaleDown
				pod.Annotations[placement.AnnotationDrainStartedAt] = h.now.Format(time.RFC3339Nano)
				pod.Annotations[placement.AnnotationDrainID] = "scale-down"
				require.NoError(t, h.client.Update(ctx, pod))
			}
			require.NoError(t, h.client.Update(ctx, h.pool))
			h.pool.Status.FastletRevision = "old-template"
			require.NoError(t, h.client.Status().Update(ctx, h.pool))

			var events []string
			attempts := 0
			h.reconciler.Client = interceptor.NewClient(h.reconciler.Client.(client.WithWatch), interceptor.Funcs{
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if _, ok := obj.(*corev1.Pod); ok {
						events = append(events, "create")
						attempts++
						if attempts == tt.failAttempt {
							return createErr
						}
					}
					return c.Create(ctx, obj, opts...)
				},
				SubResourceUpdate: func(ctx context.Context, c client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					status := obj.(*apiv1alpha2.SandboxPool).Status
					if name == "status" && status.CurrentPods > 0 && len(events) == 0 {
						events = append(events, "summary")
						require.Equal(t, int32(initialPods), status.CurrentPods)
						require.Equal(t, "old-template", status.FastletRevision)
						require.True(t, apiMeta.IsStatusConditionFalse(status.Conditions, apiv1alpha2.PoolConditionScaleDownCandidate))
					}
					return c.SubResource(name).Update(ctx, obj, opts...)
				},
			})
			h.drainer.respond = func(request *fastletapi.SetDrainingRequest) *fastletapi.SetDrainingResponse {
				events = append(events, "cancel")
				require.False(t, request.Draining)
				require.Equal(t, "old-uid-0", request.FastletPodUID)
				return &fastletapi.SetDrainingResponse{DrainID: request.DrainID, FastletPodUID: request.FastletPodUID}
			}

			result, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
			if tt.failAttempt > 0 {
				require.ErrorIs(t, err, createErr)
				require.Equal(t, ctrl.Result{}, result)
			} else {
				require.NoError(t, err)
				require.Equal(t, ctrl.Result{RequeueAfter: drainRequeue}, result)
			}
			require.Equal(t, tt.wantEvents, events)
			require.Len(t, h.pods(t), tt.wantPods)
			require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
			require.True(t, apiMeta.IsStatusConditionTrue(h.pool.Status.Conditions, apiv1alpha2.PoolConditionCapacityAvailable))
			if tt.scaleUp {
				require.False(t, placement.PodDrainRequested(getFastletPod(t, h.client, "old-0")))
			}
			require.Equal(t, "old-template", h.pool.Status.FastletRevision)
		})
	}
}

func TestReconcilePreservesStatusBeforePlannedDrain(t *testing.T) {
	const fastlets = 4
	writeErr := errors.New("cannot publish pool summary")
	for _, tt := range []struct {
		name         string
		failSummary  bool
		failDrain    bool
		conflict     bool
		wantRequests int
	}{
		{name: "publish before starting drain", wantRequests: 1},
		{name: "drain failure leaves summary published", failDrain: true, wantRequests: 1},
		{name: "summary failure stops drain", failSummary: true},
		{name: "refreshed scale-down window does not hold upgrade", conflict: true, wantRequests: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			h := newPlannedUpgradeHarness(t, fastlets, fastlets, false)
			h.pool.Spec.Capacity.PoolMin = fastlets
			require.NoError(t, h.client.Update(ctx, h.pool))
			_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
			require.NoError(t, err)
			h.markSurgeReady(t)
			key := client.ObjectKeyFromObject(h.pool)
			require.NoError(t, h.client.Get(ctx, key, h.pool))
			h.pool.Status.FastletRevision = "old-template"
			apiMeta.SetStatusCondition(&h.pool.Status.Conditions, metav1.Condition{
				Type: apiv1alpha2.PoolConditionScaleDownCandidate, Status: metav1.ConditionTrue,
				Reason: apiv1alpha2.ReasonExcessCapacity, LastTransitionTime: metav1.NewTime(h.now.Add(-2 * time.Minute)),
			})
			if tt.conflict {
				apiMeta.RemoveStatusCondition(&h.pool.Status.Conditions, apiv1alpha2.PoolConditionCapacityAvailable)
			}
			require.NoError(t, h.client.Status().Update(ctx, h.pool))

			newTransition := metav1.NewTime(h.now.Add(-20 * time.Second))
			conflictInjected := false
			h.reconciler.Client = interceptor.NewClient(h.reconciler.Client.(client.WithWatch), interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, c client.Client, name string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					status := obj.(*apiv1alpha2.SandboxPool).Status
					if tt.conflict && !conflictInjected && apiMeta.IsStatusConditionTrue(status.Conditions, apiv1alpha2.PoolConditionCapacityAvailable) {
						conflictInjected = true
						var latest apiv1alpha2.SandboxPool
						require.NoError(t, c.Get(ctx, key, &latest))
						apiMeta.FindStatusCondition(latest.Status.Conditions, apiv1alpha2.PoolConditionScaleDownCandidate).LastTransitionTime = newTransition
						require.NoError(t, c.Status().Update(ctx, &latest))
						return apierrors.NewConflict(apiv1alpha2.GroupVersion.WithResource("sandboxpools").GroupResource(), key.Name, writeErr)
					}
					if tt.failSummary && status.Upgrade != nil && status.Upgrade.Phase == apiv1alpha2.PoolUpgradePhaseRollingOut {
						return writeErr
					}
					return c.SubResource(name).Update(ctx, obj, opts...)
				},
			})
			h.drainer.respond = func(request *fastletapi.SetDrainingRequest) *fastletapi.SetDrainingResponse {
				var persisted apiv1alpha2.SandboxPool
				require.NoError(t, h.client.Get(ctx, key, &persisted))
				require.Equal(t, "old-template", persisted.Status.FastletRevision)
				require.Equal(t, apiv1alpha2.PoolUpgradePhaseRollingOut, persisted.Status.Upgrade.Phase)
				require.Equal(t, int32(fastlets+1), persisted.Status.CurrentPods)
				require.True(t, request.Draining)
				require.Equal(t, placement.DrainReasonPlannedUpgrade, request.Reason)
				if tt.failDrain {
					return nil
				}
				return &fastletapi.SetDrainingResponse{Draining: true, DrainID: request.DrainID, FastletPodUID: request.FastletPodUID}
			}

			result, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
			switch {
			case tt.failSummary:
				require.ErrorIs(t, err, writeErr)
				require.Equal(t, ctrl.Result{}, result)
			case tt.failDrain:
				require.ErrorContains(t, err, "inconsistent drain state")
				require.Equal(t, ctrl.Result{}, result)
			case tt.conflict:
				require.NoError(t, err)
				require.True(t, conflictInjected)
				require.Equal(t, ctrl.Result{RequeueAfter: drainRequeue}, result)
			default:
				require.NoError(t, err)
				require.Equal(t, ctrl.Result{RequeueAfter: drainRequeue}, result)
			}
			require.Len(t, h.drainer.requests, tt.wantRequests)
			require.NoError(t, h.client.Get(ctx, key, h.pool))
			require.Equal(t, "old-template", h.pool.Status.FastletRevision)
			if tt.conflict {
				condition := apiMeta.FindStatusCondition(h.pool.Status.Conditions, apiv1alpha2.PoolConditionScaleDownCandidate)
				require.NotNil(t, condition)
				require.Equal(t, metav1.ConditionFalse, condition.Status)
			}
		})
	}
}

func TestReconcileUsesIndexedResourceAwareDemand(t *testing.T) {
	ctx := t.Context()
	h := newPlannedUpgradeHarness(t, 0, 2, false)
	h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMax: 2}
	require.NoError(t, h.client.Update(ctx, h.pool))
	h.pool.Status.FastletRevision = "previous-template"
	require.NoError(t, h.client.Status().Update(ctx, h.pool))

	for _, sample := range []struct {
		namespace, pool, name string
	}{
		{h.pool.Namespace, h.pool.Name, "paused"},
		{h.pool.Namespace, "other-pool", "other-pool-paused"},
		{"other-namespace", h.pool.Name, "other-namespace-paused"},
	} {
		sandbox := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Namespace: sample.namespace, Name: sample.name},
			Spec:       apiv1alpha2.SandboxSpec{PoolRef: sample.pool},
		}
		require.NoError(t, h.client.Create(ctx, sandbox))
		sandbox.Status.Runtime.State = apiv1alpha2.RuntimePaused
		require.NoError(t, h.client.Status().Update(ctx, sandbox))
	}

	live := &poolSandboxReader{Reader: h.client, sandboxes: h.client}
	h.reconciler.DurableReader = live
	var cachedLists int
	var cacheListErr error
	h.reconciler.Client = interceptor.NewClient(h.reconciler.Client.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if sandboxes, ok := list.(*apiv1alpha2.SandboxList); ok {
				cachedLists++
				if cacheListErr != nil {
					return cacheListErr
				}
				if err := c.List(ctx, list, opts...); err != nil {
					return err
				}
				require.Len(t, sandboxes.Items, 1)
				require.Equal(t, "paused", sandboxes.Items[0].Name)
				return nil
			}
			return c.List(ctx, list, opts...)
		},
	})

	_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.Equal(t, 1, cachedLists)
	require.Zero(t, live.lists)
	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	require.Equal(t, &apiv1alpha2.SandboxPoolSandboxSummary{Total: 1, Paused: 1}, h.pool.Status.Sandboxes)
	require.Empty(t, h.pods(t))

	cacheListErr = errors.New("cached Sandbox LIST unavailable")
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.ErrorIs(t, err, cacheListErr)
	require.Equal(t, 2, cachedLists)
	require.Zero(t, live.lists)
	require.Empty(t, h.pods(t))

	cacheListErr = nil
	var sandbox apiv1alpha2.Sandbox
	require.NoError(t, h.client.Get(ctx, client.ObjectKey{Namespace: h.pool.Namespace, Name: "paused"}, &sandbox))
	sandbox.Status.Runtime.State = apiv1alpha2.RuntimeResuming
	require.NoError(t, h.client.Status().Update(ctx, &sandbox))
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.Equal(t, 3, cachedLists)
	require.Equal(t, 1, live.lists, "scale-up above poolMin requires live demand")
	pods := h.pods(t)
	require.Len(t, pods, 1, "confirmed resume demand adds capacity to an empty Pool")

	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.Equal(t, 4, cachedLists)
	require.Equal(t, 1, live.lists, "the pending Fastlet already covers resume demand")
	require.Len(t, h.pods(t), 1)

	pod := &pods[0]
	pod.Status.Phase = corev1.PodRunning
	pod.Status.PodIP = "10.0.2.1"
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	require.NoError(t, h.client.Status().Update(ctx, pod))
	observeRolloutFastlet(t, h, pod, 0)
	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.Equal(t, 5, cachedLists)
	require.Equal(t, 2, live.lists, "switching the serving revision requires live demand")
	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	require.Equal(t, pod.Annotations[placement.AnnotationPodTemplateHash], h.pool.Status.FastletRevision)
}

func TestReconcileUsesCachedPodsForSteadyStateResourceAwarePool(t *testing.T) {
	ctx := t.Context()
	h := newPlannedUpgradeHarness(t, 0, 2, false)
	h.pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 2}
	require.NoError(t, h.client.Update(ctx, h.pool))

	// First reconcile creates the initial Fastlet Pod at the current revision.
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

	var livePodLists int
	h.reconciler.DurableReader = interceptor.NewClient(h.client.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*corev1.PodList); ok {
				livePodLists++
			}
			return c.List(ctx, list, opts...)
		},
	})

	_, err = h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.Zero(t, livePodLists, "steady-state ResourceAware reconcile should list child Pods from informer cache")
}

type poolSandboxReader struct {
	client.Reader
	sandboxes client.Reader
	lists     int
	failAt    int
	listErr   error
}

func (r *poolSandboxReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*apiv1alpha2.SandboxList); ok {
		r.lists++
		if r.lists == r.failAt {
			return r.listErr
		}
		return r.sandboxes.List(ctx, list, opts...)
	}
	return r.Reader.List(ctx, list, opts...)
}

func TestReconcileUsesCrossPoolPressureForScalingAndStatus(t *testing.T) {
	ctx := t.Context()
	h := newPlannedUpgradeHarness(t, 1, 2, false)
	pod := getFastletPod(t, h.client, "old-0")
	pod.Spec.NodeName = "node-a"
	require.NoError(t, h.client.Update(ctx, pod))

	registry := placement.NewInMemoryRegistry()
	open := resourceAwareControllerFastlet(pod.Name, string(pod.UID), 0, fastletapi.AdmissionStateOpen, *h.now)
	open.NodeName = pod.Spec.NodeName
	seedControllerRegistry(t, registry, open)
	pressured := resourceAwareControllerFastlet("other-fastlet", "other-uid", 0, fastletapi.AdmissionStateBlocked, *h.now)
	pressured.PoolName = "other-pool"
	pressured.NodeName = pod.Spec.NodeName
	pressured.Admission.Resources.Reason = fastletapi.AdmissionReasonNodeMemoryPressure
	seedControllerRegistry(t, registry, pressured)
	h.reconciler.Registry = registry

	_, err := h.reconciler.Reconcile(ctx, poolRequest(h.pool))
	require.NoError(t, err)
	require.Len(t, h.pods(t), 2)
	require.NoError(t, h.client.Get(ctx, client.ObjectKeyFromObject(h.pool), h.pool))
	require.NotNil(t, h.pool.Status.Fastlets)
	require.Equal(t, int32(2), h.pool.Status.Fastlets.Desired)
	require.NotNil(t, h.pool.Status.Resources)
	require.True(t, h.pool.Status.Resources.Free.CPU.IsZero())
	require.True(t, h.pool.Status.Resources.Free.Memory.IsZero())
}

func TestSandboxNeedsPlacementExcludesTerminalAndAssignedStates(t *testing.T) {
	require.True(t, sandboxNeedsPlacement(&apiv1alpha2.Sandbox{}))
	expired := &apiv1alpha2.Sandbox{Status: apiv1alpha2.SandboxStatus{
		Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimeStopped},
		Conditions: []metav1.Condition{{
			Type: orchestration.ConditionReady, Status: metav1.ConditionFalse, Reason: "arbitrary-diagnostic",
		}},
	}}
	require.False(t, sandboxNeedsPlacement(expired))
	diagnosticOnly := &apiv1alpha2.Sandbox{Status: apiv1alpha2.SandboxStatus{Conditions: []metav1.Condition{{
		Type: orchestration.ConditionReady, Status: metav1.ConditionFalse, Reason: orchestration.ReasonFastletPodLost,
	}}}}
	require.True(t, sandboxNeedsPlacement(diagnosticOnly), "Condition Reason is not state-machine input")
	require.False(t, sandboxNeedsPlacement(&apiv1alpha2.Sandbox{Status: apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimeStopping}}}))
	placementStatus := apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
	require.False(t, sandboxNeedsPlacement(&apiv1alpha2.Sandbox{Status: apiv1alpha2.SandboxStatus{Placement: placementStatus}}))
}

func TestPoolReplacesTerminalFastletAtCapacityLimit(t *testing.T) {
	for _, test := range []struct {
		resourceAware bool
		finalizer     bool
	}{
		{},
		{finalizer: true},
		{resourceAware: true},
		{resourceAware: true, finalizer: true},
	} {
		resourceAware := test.resourceAware
		for _, phase := range []corev1.PodPhase{corev1.PodFailed, corev1.PodSucceeded} {
			t.Run(fmt.Sprintf("resourceAware=%t/finalizer=%t/%s", resourceAware, test.finalizer, phase), func(t *testing.T) {
				ctx := context.Background()
				now := time.Date(2026, 11, 7, 0, 0, 0, 0, time.UTC)
				sandbox := assignedSandbox("sandbox-a", "terminal-fastlet", "terminal-uid")
				reconciler, k8sClient, drainer, pool := newDrainHarness(t, []apiv1alpha2.Sandbox{sandbox})
				reconciler.Now = func() time.Time { return now }
				for _, name := range []string{"fastlet-a", "fastlet-b"} {
					require.NoError(t, k8sClient.Delete(ctx, getFastletPod(t, k8sClient, name)))
				}
				pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 1}
				if resourceAware {
					pool.Spec.SandboxResources = resourceAwareScalingPool().Spec.SandboxResources
				}
				require.NoError(t, k8sClient.Update(ctx, pool))
				plan, err := runtimeenv.ResolveDefault(reconciler.Catalog, pool.Spec.Runtime)
				require.NoError(t, err)
				pod, err := reconciler.constructPodWithRuntimePlan(pool, plan)
				require.NoError(t, err)
				pod.Name, pod.GenerateName, pod.UID = "terminal-fastlet", "", "terminal-uid"
				pod.Status.Phase = phase
				pod.Status.Reason = "UnexpectedAdmissionError"
				// A finalizer keeps the retired Pod visible after deletion so
				// repeated reconciles also cover asynchronous cleanup.
				if test.finalizer {
					pod.Finalizers = []string{"test.fast-sandbox.io/cleanup"}
				}
				require.NoError(t, k8sClient.Create(ctx, pod))
				deleteCalls := 0
				reconciler.Client = interceptor.NewClient(k8sClient.(client.WithWatch), interceptor.Funcs{
					Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
						if obj.GetName() == pod.Name {
							deleteCalls++
						}
						return c.Delete(ctx, obj, opts...)
					},
				})
				expectedObjects := 1
				if test.finalizer {
					expectedObjects++
				}

				for range 3 {
					_, err = reconciler.Reconcile(ctx, poolRequest(pool))
					require.NoError(t, err)
					var pods corev1.PodList
					require.NoError(t, k8sClient.List(ctx, &pods, client.InNamespace(pool.Namespace), client.MatchingLabels(poolLabels(pool.Name))))
					require.Len(t, pods.Items, expectedObjects, "a finalizer may retain the retired Pod alongside its replacement")
					live := 0
					for _, child := range pods.Items {
						if child.Name == pod.Name {
							require.Equal(t, pod.UID, child.UID)
							require.NotNil(t, child.DeletionTimestamp)
							continue
						}
						live++
						require.True(t, metav1.IsControlledBy(&child, pool))
					}
					require.Equal(t, 1, live, "replace the terminal Pod without exceeding PoolMax")
					now = now.Add(10 * time.Minute)
				}
				require.Equal(t, 1, deleteCalls, "do not repeat deletion while the terminal Pod awaits finalizer cleanup")
				require.NoError(t, k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), pool))
				require.Equal(t, int32(1), pool.Status.CurrentPods, "the retiring terminal Pod must not count toward effective capacity")
				var persisted apiv1alpha2.Sandbox
				require.NoError(t, k8sClient.Get(ctx, client.ObjectKeyFromObject(&sandbox), &persisted))
				require.Equal(t, sandbox.Status, persisted.Status, "replacing capacity must not transfer the old Sandbox instance")
				require.Empty(t, drainer.requests, "a terminal Fastlet cannot acknowledge a drain")
			})
		}
	}
}

func TestPoolReplacesDeletingFastletBeforeTerminationCompletes(t *testing.T) {
	for _, resourceAware := range []bool{false, true} {
		for _, phase := range []corev1.PodPhase{corev1.PodRunning, corev1.PodPending, corev1.PodUnknown} {
			t.Run(fmt.Sprintf("resourceAware=%t/%s", resourceAware, phase), func(t *testing.T) {
				ctx := context.Background()
				now := time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC)
				reconciler, k8sClient, drainer, pool := newDrainHarness(t, nil)
				reconciler.Now = func() time.Time { return now }
				for _, name := range []string{"fastlet-a", "fastlet-b"} {
					require.NoError(t, k8sClient.Delete(ctx, getFastletPod(t, k8sClient, name)))
				}
				pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 1}
				if resourceAware {
					pool.Spec.SandboxResources = resourceAwareScalingPool().Spec.SandboxResources
				}
				require.NoError(t, k8sClient.Update(ctx, pool))
				plan, err := runtimeenv.ResolveDefault(reconciler.Catalog, pool.Spec.Runtime)
				require.NoError(t, err)
				pod, err := reconciler.constructPodWithRuntimePlan(pool, plan)
				require.NoError(t, err)
				pod.Name, pod.GenerateName, pod.UID = "deleting-fastlet", "", "deleting-uid"
				pod.Status.Phase = phase
				pod.Finalizers = []string{"test.fast-sandbox.io/cleanup"}
				require.NoError(t, k8sClient.Create(ctx, pod))
				// Model an operator deleting the only Fastlet. Its finalizer
				// keeps the nonterminal Pod visible throughout reconciliation.
				require.NoError(t, k8sClient.Delete(ctx, pod))
				require.NoError(t, k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), pod))
				require.NotNil(t, pod.DeletionTimestamp)
				now = pod.DeletionTimestamp.Time
				creates, deletes := 0, 0
				reconciler.Client = interceptor.NewClient(k8sClient.(client.WithWatch), interceptor.Funcs{
					Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
						if _, ok := obj.(*corev1.Pod); ok {
							creates++
						}
						return c.Create(ctx, obj, opts...)
					},
					Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
						if _, ok := obj.(*corev1.Pod); ok {
							deletes++
						}
						return c.Delete(ctx, obj, opts...)
					},
				})
				var replacementName string
				for range 3 {
					_, err = reconciler.Reconcile(ctx, poolRequest(pool))
					require.NoError(t, err)
					var pods corev1.PodList
					require.NoError(t, k8sClient.List(ctx, &pods, client.InNamespace(pool.Namespace), client.MatchingLabels(poolLabels(pool.Name))))
					require.Len(t, pods.Items, 2, "the terminating Pod and exactly one replacement must coexist")
					for _, child := range pods.Items {
						if child.Name == pod.Name {
							require.Equal(t, pod.UID, child.UID)
							require.Equal(t, phase, child.Status.Phase)
							require.NotNil(t, child.DeletionTimestamp)
							continue
						}
						if replacementName == "" {
							replacementName = child.Name
						}
						require.Equal(t, replacementName, child.Name)
						require.Nil(t, child.DeletionTimestamp)
						require.True(t, metav1.IsControlledBy(&child, pool))
					}
					now = now.Add(10 * time.Minute)
				}
				require.Equal(t, 1, creates, "repeated reconciles must create only one replacement")
				require.Zero(t, deletes, "do not repeat an operator's deletion or drain the replacement")
				require.Empty(t, drainer.requests)
				require.NoError(t, k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), pool))
				require.Equal(t, int32(1), pool.Status.CurrentPods)
			})
		}
	}
}

func TestDeletingPoolDoesNotProvisionFastlets(t *testing.T) {
	for _, resourceAware := range []bool{false, true} {
		for _, deletingChild := range []bool{false, true} {
			t.Run(fmt.Sprintf("resourceAware=%t/deletingChild=%t", resourceAware, deletingChild), func(t *testing.T) {
				ctx := context.Background()
				reconciler, k8sClient, drainer, pool := newDrainHarness(t, nil)
				for _, name := range []string{"fastlet-a", "fastlet-b"} {
					require.NoError(t, k8sClient.Delete(ctx, getFastletPod(t, k8sClient, name)))
				}
				pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 1}
				if resourceAware {
					pool.Spec.SandboxResources = resourceAwareScalingPool().Spec.SandboxResources
				}
				pool.Finalizers = []string{"test.fast-sandbox.io/pool-cleanup"}
				require.NoError(t, k8sClient.Update(ctx, pool))
				if deletingChild {
					plan, err := runtimeenv.ResolveDefault(reconciler.Catalog, pool.Spec.Runtime)
					require.NoError(t, err)
					pod, err := reconciler.constructPodWithRuntimePlan(pool, plan)
					require.NoError(t, err)
					pod.Name, pod.GenerateName, pod.UID = "deleting-fastlet", "", "deleting-uid"
					pod.Status.Phase = corev1.PodRunning
					pod.Finalizers = []string{"test.fast-sandbox.io/pod-cleanup"}
					require.NoError(t, k8sClient.Create(ctx, pod))
					require.NoError(t, k8sClient.Delete(ctx, pod))
				}
				require.NoError(t, k8sClient.Delete(ctx, pool))
				require.NoError(t, k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), pool))
				require.NotNil(t, pool.DeletionTimestamp)
				creates, deletes := 0, 0
				reconciler.Client = interceptor.NewClient(k8sClient.(client.WithWatch), interceptor.Funcs{
					Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
						creates++
						return c.Create(ctx, obj, opts...)
					},
					Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
						deletes++
						return c.Delete(ctx, obj, opts...)
					},
				})
				for range 3 {
					_, err := reconciler.Reconcile(ctx, poolRequest(pool))
					require.NoError(t, err)
				}
				require.Zero(t, creates, "a deleting Pool must not create any child resources")
				require.Zero(t, deletes, "leave child deletion to the existing deletion flow")
				require.Empty(t, drainer.requests)
				var pods corev1.PodList
				require.NoError(t, k8sClient.List(ctx, &pods, client.InNamespace(pool.Namespace)))
				expected := 0
				if deletingChild {
					expected = 1
				}
				require.Equal(t, expected, len(pods.Items))
			})
		}
	}
}

func TestRemoveRetiredFastletsPreservesActiveAndForeignPods(t *testing.T) {
	ctx := context.Background()
	reconciler, k8sClient, _, pool := newDrainHarness(t, nil)
	var pods []corev1.Pod
	for _, phase := range []corev1.PodPhase{corev1.PodFailed, corev1.PodRunning, corev1.PodSucceeded, corev1.PodPending, corev1.PodUnknown} {
		pod := fastletPod(string(phase), string(phase)+"-uid", "")
		pod.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))}
		pod.Status.Phase = phase
		require.NoError(t, k8sClient.Create(ctx, pod))
		pods = append(pods, *pod)
	}
	foreign := fastletPod("foreign", "foreign-uid", "")
	foreign.Status.Phase = corev1.PodFailed
	foreign.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))}
	foreign.OwnerReferences[0].UID = "previous-pool-uid"
	require.NoError(t, k8sClient.Create(ctx, foreign))
	pods = append(pods, *foreign)
	foreignDeleting := foreign.DeepCopy()
	foreignDeleting.Name, foreignDeleting.UID, foreignDeleting.ResourceVersion = "foreign-deleting", "foreign-deleting-uid", ""
	foreignDeleting.Status.Phase = corev1.PodRunning
	foreignDeleting.Finalizers = []string{"test.fast-sandbox.io/cleanup"}
	require.NoError(t, k8sClient.Create(ctx, foreignDeleting))
	require.NoError(t, k8sClient.Delete(ctx, foreignDeleting))
	require.NoError(t, k8sClient.Get(ctx, client.ObjectKeyFromObject(foreignDeleting), foreignDeleting))
	pods = append(pods, *foreignDeleting)
	remaining, err := reconciler.removeRetiredFastlets(ctx, pool, pods)
	require.NoError(t, err)
	var names []string
	for _, pod := range remaining {
		names = append(names, pod.Name)
		require.NoError(t, k8sClient.Get(ctx, client.ObjectKeyFromObject(&pod), &corev1.Pod{}))
	}
	require.ElementsMatch(t, []string{"Running", "Pending", "Unknown", "foreign", "foreign-deleting"}, names)
}

func TestPoolDoesNotReplaceFastletWhenTerminalDeletionFails(t *testing.T) {
	ctx := context.Background()
	reconciler, k8sClient, _, pool := newDrainHarness(t, nil)
	pod := getFastletPod(t, k8sClient, "fastlet-a")
	pod.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(pool, apiv1alpha2.GroupVersion.WithKind("SandboxPool"))}
	require.NoError(t, k8sClient.Update(ctx, pod))
	pod.Status.Phase = corev1.PodFailed
	require.NoError(t, k8sClient.Status().Update(ctx, pod))
	deleteErr := apierrors.NewForbidden(corev1.Resource("pods"), pod.Name, nil)
	reconciler.Client = interceptor.NewClient(k8sClient.(client.WithWatch), interceptor.Funcs{
		Delete: func(_ context.Context, _ client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			require.Equal(t, pod.Name, obj.GetName())
			options := (&client.DeleteOptions{}).ApplyOptions(opts)
			require.NotNil(t, options.Preconditions)
			require.Equal(t, &pod.UID, options.Preconditions.UID)
			return deleteErr
		},
	})
	_, err := reconciler.Reconcile(ctx, poolRequest(pool))
	require.ErrorIs(t, err, deleteErr)
	var pods corev1.PodList
	require.NoError(t, k8sClient.List(ctx, &pods, client.InNamespace(pool.Namespace)))
	require.Len(t, pods.Items, 2, "failed deletion must not provision replacement capacity")
}

func newDrainHarness(t *testing.T, sandboxes []apiv1alpha2.Sandbox) (*SandboxPoolReconciler, client.Client, *recordingDrainer, *apiv1alpha2.SandboxPool) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	pool := &apiv1alpha2.SandboxPool{
		TypeMeta:   metav1.TypeMeta{APIVersion: apiv1alpha2.GroupVersion.String(), Kind: "SandboxPool"},
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "default", UID: types.UID("pool-a-uid")},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime: apiv1alpha2.RuntimeContainer, MaxSandboxesPerPod: 5,
			Capacity:         apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 10},
			SandboxResources: testSandboxResources(),
			FastletTemplate:  corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "fastlet", Image: "fastlet:test"}}}},
		},
	}
	objects := []client.Object{pool, fastletPod("fastlet-a", "pod-a", "10.0.0.1"), fastletPod("fastlet-b", "pod-b", "10.0.0.2")}
	for index := range sandboxes {
		objects = append(objects, &sandboxes[index])
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&apiv1alpha2.SandboxPool{}, &apiv1alpha2.Sandbox{}).
		WithIndex(&apiv1alpha2.Sandbox{}, sandboxPoolRefIndex, sandboxPoolRefIndexValues).
		WithObjects(objects...).Build()
	drainer := &recordingDrainer{}
	reconciler := &SandboxPoolReconciler{
		Client: k8sClient, Scheme: scheme, Catalog: runtimecatalog.Builtin(), FastletDrainer: drainer,
	}
	return reconciler, k8sClient, drainer, pool
}

func fastletPod(name, uid, ip string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "default", UID: types.UID(uid),
			Labels: map[string]string{"app": "sandbox-fastlet", "fast-sandbox.io/pool": "pool-a"},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: ip},
	}
}

func assignedSandbox(name, fastletName, podUID string) apiv1alpha2.Sandbox {
	placementStatus := apiv1alpha2.PlacementStatus{FastletName: fastletName, FastletPodUID: types.UID(podUID), Attempt: 1}
	return apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID(name + "-uid")},
		Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a"},
		Status: apiv1alpha2.SandboxStatus{Placement: placementStatus,
			Runtime: apiv1alpha2.RuntimeStatus{Generation: 1}},
	}
}

func getFastletPod(t *testing.T, k8sClient client.Client, name string) *corev1.Pod {
	t.Helper()
	var pod corev1.Pod
	require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: name}, &pod))
	return &pod
}

func poolRequest(pool *apiv1alpha2.SandboxPool) ctrl.Request {
	return ctrl.Request{NamespacedName: types.NamespacedName{Namespace: pool.Namespace, Name: pool.Name}}
}

func TestConstructPodSharesNodeOCIToolsAndSocket(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	reconciler := &SandboxPoolReconciler{Scheme: scheme, Catalog: runtimecatalog.Builtin()}
	for _, runtimeName := range []apiv1alpha2.RuntimeName{apiv1alpha2.RuntimeContainer, apiv1alpha2.RuntimeFirecracker} {
		t.Run(string(runtimeName), func(t *testing.T) {
			pool := &apiv1alpha2.SandboxPool{
				ObjectMeta: metav1.ObjectMeta{Name: "pool", Namespace: "default", UID: types.UID("pool-uid")},
				Spec: apiv1alpha2.SandboxPoolSpec{Runtime: runtimeName, MaxSandboxesPerPod: 1, SandboxResources: testSandboxResources(),
					FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "fastlet", Image: "fastlet:test"}}}},
				},
			}
			plan, err := runtimeenv.ResolveDefault(reconciler.Catalog, runtimeName)
			require.NoError(t, err)
			pod, err := reconciler.constructPodWithRuntimePlan(pool, plan)
			require.NoError(t, err)
			require.Nil(t, volumeMountForContainer(pod, 0, "firecracker-overlaybd-cache"))
			for name, path := range map[string]string{"oci-tools": runtimecatalog.OCIToolsDir, "oci-socket": runtimecatalog.OCISocketDir} {
				mount := volumeMountForContainer(pod, 0, name)
				if runtimeName != apiv1alpha2.RuntimeFirecracker {
					require.Nil(t, mount)
					continue
				}
				require.NotNil(t, mount)
				require.Equal(t, path, mount.MountPath)
				require.Equal(t, name == "oci-tools", mount.ReadOnly)
				found := false
				for _, volume := range pod.Spec.Volumes {
					if volume.Name == name {
						require.NotNil(t, volume.HostPath)
						require.Equal(t, path, volume.HostPath.Path)
						found = true
					}
				}
				require.True(t, found)
			}
		})
	}
}

func TestConstructResourceAwareFirecrackerPodMountsWritableHostCgroup(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	reconciler := &SandboxPoolReconciler{Scheme: scheme, Catalog: runtimecatalog.Builtin()}
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "firecracker-pool", Namespace: "default", UID: types.UID("pool-uid")},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime: apiv1alpha2.RuntimeFirecracker, MaxSandboxesPerPod: 2,
			SandboxResources: apiv1alpha2.NewResourceAwareSandboxResourceProfile(
				resource.MustParse("512m"), resource.MustParse("512Mi"),
				resource.MustParse("2"), resource.MustParse("2"), 128,
			),
			FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "fastlet", Image: "fastlet:test"}},
			}},
		},
	}
	plan, err := runtimeenv.ResolveDefault(reconciler.Catalog, pool.Spec.Runtime)
	require.NoError(t, err)
	pod, err := reconciler.constructPodWithRuntimePlan(pool, plan)
	require.NoError(t, err)
	require.True(t, hasHostPath(pod, podcgroup.HostPath))
	mount := volumeMountForNamedContainer(t, pod, "fastlet", podcgroup.VolumeName)
	require.NotNil(t, mount)
	require.Equal(t, podcgroup.HostRoot, mount.MountPath)
	require.False(t, mount.ReadOnly)

	legacy := pool.DeepCopy()
	legacy.Spec.SandboxResources = apiv1alpha2.NewLegacySandboxResourceProfile(
		resource.MustParse("512m"), resource.MustParse("512Mi"), 128,
	)
	legacyPod, err := reconciler.constructPodWithRuntimePlan(legacy, plan)
	require.NoError(t, err)
	require.False(t, hasHostPath(legacyPod, podcgroup.HostPath),
		"LegacySlot Firecracker must preserve its existing process placement")
}

func TestConstructPodAddsKVMWithoutRuntimeClass(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	reconciler := &SandboxPoolReconciler{Scheme: scheme, Catalog: runtimecatalog.Builtin()}
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "kata-pool", Namespace: "default", UID: types.UID("pool-uid")},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime: apiv1alpha2.RuntimeKataClh, MaxSandboxesPerPod: 3, SandboxResources: testSandboxResources(),
			FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "fastlet", Image: "fastlet:test"}},
			}},
		},
	}
	profile, err := reconciler.resolveRuntimeProfile(pool)
	require.NoError(t, err)
	pod, err := reconciler.constructPod(pool, profile)
	require.NoError(t, err)
	require.Nil(t, pod.Spec.RuntimeClassName)
	require.True(t, hasHostPath(pod, "/dev/kvm"))
	require.True(t, hasHostPath(pod, "/opt/kata"))
}

func TestConstructKataFCPodDelegatesHostProcessCleanupWithoutHostPID(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	reconciler := &SandboxPoolReconciler{Scheme: scheme, Catalog: runtimecatalog.Builtin()}
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "kata-fc-pool", Namespace: "default", UID: types.UID("pool-uid")},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime: apiv1alpha2.RuntimeKataFc, MaxSandboxesPerPod: 1, SandboxResources: testSandboxResources(),
			FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "fastlet", Image: "fastlet:test"}},
			}},
		},
	}
	profile, err := reconciler.resolveRuntimeProfile(pool)
	require.NoError(t, err)
	pod, err := reconciler.constructPod(pool, profile)
	require.NoError(t, err)

	require.False(t, pod.Spec.HostPID, "host PID visibility belongs only to NodeJanitor")
	fastlet := containerForName(t, pod, "fastlet")
	require.Equal(t, nodecleanup.DefaultSocketPath, envValue(fastlet.Env, "FAST_SANDBOX_NODE_CLEANUP_SOCKET"))
	require.Equal(t, filepath.Dir(nodecleanup.DefaultSocketPath), volumeMountForNamedContainer(t, pod, "fastlet", "node-cleanup").MountPath)
	require.Nil(t, volumeMountForNamedContainer(t, pod, "fastlet-proxy", "node-cleanup"))
}

func TestConstructPodRejectsReservedControlMountFromUserSidecarOrInitContainer(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	reconciler := &SandboxPoolReconciler{Scheme: scheme, Catalog: runtimecatalog.Builtin()}
	base := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "default", UID: types.UID("pool-uid")},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime: apiv1alpha2.RuntimeContainer, MaxSandboxesPerPod: 3, SandboxResources: testSandboxResources(),
			FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{
				{Name: "fastlet", Image: "fastlet:test"},
				{Name: "user-sidecar", Image: "user:test", VolumeMounts: []corev1.VolumeMount{{Name: "proxy-control", MountPath: "/user"}}},
			}}},
		},
	}
	profile, err := reconciler.resolveRuntimeProfile(base)
	require.NoError(t, err)
	_, err = reconciler.constructPod(base, profile)
	require.ErrorContains(t, err, "reserved by the platform")

	base.Spec.FastletTemplate.Spec.Containers = base.Spec.FastletTemplate.Spec.Containers[:1]
	base.Spec.FastletTemplate.Spec.InitContainers = []corev1.Container{{
		Name: "user-init", Image: "user:test", VolumeMounts: []corev1.VolumeMount{{Name: "user", MountPath: "/run/fast-sandbox/proxy"}},
	}}
	_, err = reconciler.constructPod(base, profile)
	require.ErrorContains(t, err, "reserved by the platform")
}

func TestConstructPodRejectsReservedComponentLoggingStorage(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	reconciler := &SandboxPoolReconciler{Scheme: scheme, Catalog: runtimecatalog.Builtin()}
	base := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "tenant-a", UID: types.UID("pool-uid")},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime: apiv1alpha2.RuntimeContainer, MaxSandboxesPerPod: 1, SandboxResources: testSandboxResources(),
			FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "fastlet", Image: "fastlet:test"}},
			}},
		},
	}
	profile, err := reconciler.resolveRuntimeProfile(base)
	require.NoError(t, err)
	for _, reserved := range []struct{ name, path string }{
		{componentlog.ConfigVolumeName, componentlog.ConfigMountPath},
		{componentlog.LogVolumeName, componentlog.LogDirectory},
	} {
		t.Run(reserved.name, func(t *testing.T) {
			pool := base.DeepCopy()
			pool.Spec.FastletTemplate.Spec.Volumes = []corev1.Volume{{
				Name: reserved.name, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
			}}
			_, err := reconciler.constructPod(pool, profile)
			require.ErrorContains(t, err, "platform-owned volume name")

			for _, location := range []string{"fastlet", "sidecar", "init"} {
				for _, collision := range []string{"name", "path"} {
					t.Run(location+"/"+collision, func(t *testing.T) {
						pool := base.DeepCopy()
						mount := corev1.VolumeMount{Name: "user-data", MountPath: "/user"}
						if collision == "name" {
							mount.Name = reserved.name
						} else {
							mount.MountPath = reserved.path
						}
						container := corev1.Container{Name: "user", Image: "user:test", VolumeMounts: []corev1.VolumeMount{mount}}
						spec := &pool.Spec.FastletTemplate.Spec
						switch location {
						case "fastlet":
							spec.Containers[0].VolumeMounts = container.VolumeMounts
						case "sidecar":
							spec.Containers = append(spec.Containers, container)
						case "init":
							spec.InitContainers = []corev1.Container{container}
						}
						_, err := reconciler.constructPod(pool, profile)
						require.ErrorContains(t, err, "reserved by the platform")
					})
				}
			}
		})
	}
}

func TestConstructPodRejectsInfraArtifactStorageOverride(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	reconciler := &SandboxPoolReconciler{Scheme: scheme, Catalog: runtimecatalog.Builtin()}
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "default", UID: types.UID("pool-uid")},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime: apiv1alpha2.RuntimeContainer, MaxSandboxesPerPod: 3, SandboxResources: testSandboxResources(),
			FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name: "fastlet", Image: "fastlet:test",
					VolumeMounts: []corev1.VolumeMount{{Name: "user-data", MountPath: "/opt/fast-sandbox/infra"}},
				}},
			}},
		},
	}
	profile, err := reconciler.resolveRuntimeProfile(pool)
	require.NoError(t, err)
	_, err = reconciler.constructPod(pool, profile)
	require.ErrorContains(t, err, "reserved by the platform")
}

func TestUniqueWarmImagesPreservesFirstOccurrence(t *testing.T) {
	require.Equal(t, []string{"alpine:latest", "ubuntu:24.04"}, uniqueWarmImages([]string{
		"alpine:latest", "", "ubuntu:24.04", "alpine:latest",
	}))
}

type warmImageStatusRegistry struct {
	placement.FastletRegistry
	fastlets []placement.FastletInfo
}

func (r *warmImageStatusRegistry) GetAllFastlets() []placement.FastletInfo {
	return r.fastlets
}

func (r *warmImageStatusRegistry) GetFastletByID(id placement.FastletID) (placement.FastletInfo, bool) {
	for _, info := range r.fastlets {
		if placement.NewFastletID(info.Namespace, info.PodName) == id {
			return info, true
		}
	}
	return placement.FastletInfo{}, false
}

func TestPoolWarmImageFailuresConvergeRegardlessOfFastletOrder(t *testing.T) {
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "default", Generation: 1},
		Spec:       apiv1alpha2.SandboxPoolSpec{WarmImages: []string{"alpine:latest"}},
	}
	registry := &warmImageStatusRegistry{}
	var pods []corev1.Pod
	for _, report := range []struct{ name, message string }{
		{"fastlet-a", "pull denied"}, {"fastlet-b", "connection refused"},
	} {
		uid := report.name + "-uid"
		pods = append(pods, corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: report.name, UID: types.UID(uid)}})
		registry.fastlets = append(registry.fastlets, placement.FastletInfo{
			Namespace: pool.Namespace, PoolName: pool.Name, PodName: report.name, PodUID: uid,
			WarmImages: []fastletapi.WarmImageState{{Image: "alpine:latest", State: "Failed", Message: report.message}},
		})
	}
	reconciler := &SandboxPoolReconciler{Registry: registry}
	warm := reconciler.aggregateWarmImageStatus(pool, pods)
	require.Len(t, warm, 1)
	require.Equal(t, int32(2), warm[0].FailedFastlets)
	require.Equal(t, "connection refused", warm[0].LastError)
	require.True(t, (poolObservation{warmImages: warm}).apply(pool))

	// The same reports in reverse order must not require another status write.
	slices.Reverse(registry.fastlets)
	warm = reconciler.aggregateWarmImageStatus(pool, pods)
	require.False(t, (poolObservation{warmImages: warm}).apply(pool))
}

func TestPoolObservabilityAggregatesOnlyCurrentPodIdentities(t *testing.T) {
	registry := placement.NewInMemoryRegistry()
	now := time.Now()
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "tenant-a", Generation: 9},
		Spec: apiv1alpha2.SandboxPoolSpec{
			WarmImages: []string{"alpine:latest", "ubuntu:24.04"},
		},
	}
	pods := []corev1.Pod{
		{ObjectMeta: metav1.ObjectMeta{Name: "fastlet-a", Namespace: "tenant-a", UID: types.UID("uid-a")}},
		{ObjectMeta: metav1.ObjectMeta{Name: "fastlet-b", Namespace: "tenant-a", UID: types.UID("uid-b")}},
	}
	seedControllerRegistry(t, registry, placement.FastletInfo{
		ID: "tenant-a/fastlet-a", Namespace: "tenant-a", PoolName: "pool-a",
		PodName: "fastlet-a", PodUID: "uid-a", PodReady: true, RuntimeReady: true, InfraReady: true,
		Admission:     fastletapi.AdmissionStatus{Capacity: 4},
		LastHeartbeat: now,
		WarmImages: []fastletapi.WarmImageState{
			{Image: "alpine:latest", State: "Cached"},
			{Image: "ubuntu:24.04", State: "Pulling"},
		},
	})
	seedControllerRegistry(t, registry, placement.FastletInfo{
		ID: "tenant-a/fastlet-b", Namespace: "tenant-a", PoolName: "pool-a",
		PodName: "fastlet-b", PodUID: "uid-b", PodReady: true, RuntimeReady: true, InfraReady: true,
		Admission:     fastletapi.AdmissionStatus{Capacity: 4, Used: 1, Running: 1},
		LastHeartbeat: now,
		WarmImages: []fastletapi.WarmImageState{{
			Image: "alpine:latest", State: "Failed", Message: "pull denied",
		}},
	})
	seedControllerRegistry(t, registry, placement.FastletInfo{
		ID: "tenant-a/stale-fastlet-a", Namespace: "tenant-a", PoolName: "pool-a",
		PodName: "fastlet-a", PodUID: "old-uid", PodReady: true, RuntimeReady: true, InfraReady: true,
		LastHeartbeat: now,
		WarmImages:    []fastletapi.WarmImageState{{Image: "alpine:latest", State: "Cached"}},
	})

	reconciler := &SandboxPoolReconciler{Registry: registry}
	warm := reconciler.aggregateWarmImageStatus(pool, pods)
	require.Equal(t, []apiv1alpha2.WarmImageStatus{
		{
			Image: "alpine:latest", DesiredFastlets: 2, CachedFastlets: 1, FailedFastlets: 1,
			ObservedGeneration: 9, LastError: "pull denied",
		},
		{
			Image: "ubuntu:24.04", DesiredFastlets: 2, PullingFastlets: 1,
			ObservedGeneration: 9,
		},
	}, warm)
	idle, busy := reconciler.fastletUtilizationCounts(pool, pods)
	require.Equal(t, int32(1), idle)
	require.Equal(t, int32(1), busy)
}

func TestRegistryCredentialRotationDoesNotChangeFastletTemplate(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	pool := &apiv1alpha2.SandboxPool{
		TypeMeta: metav1.TypeMeta{APIVersion: apiv1alpha2.GroupVersion.String(), Kind: "SandboxPool"},
		ObjectMeta: metav1.ObjectMeta{
			Name: "pool-a", Namespace: "tenant-a", UID: types.UID("pool-a-uid"),
		},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime: apiv1alpha2.RuntimeContainer, MaxSandboxesPerPod: 2,
			SandboxResources: testSandboxResources(),
			FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name: "fastlet", Image: "fastlet:test",
			}}}},
		},
	}
	source := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: registryconfig.ConfigMapName, Namespace: "tenant-a"},
		Data: map[string]string{registryconfig.ConfigMapKey: `
registries:
  - host: registry.example.com
    secretRef:
      name: registry-reader
`},
	}
	credential := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "registry-reader", Namespace: "tenant-a"},
		Type:       corev1.SecretTypeDockerConfigJson,
		Data: map[string][]byte{corev1.DockerConfigJsonKey: []byte(
			`{"auths":{"registry.example.com":{"username":"reader","password":"first"}}}`,
		)},
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pool, source, credential).Build()
	reconciler := &SandboxPoolReconciler{
		Client: k8sClient, Scheme: scheme, Catalog: runtimecatalog.Builtin(),
		FastletProxyImage: "fastlet-proxy:test",
	}
	first, err := reconciler.ensureRegistrySecret(context.Background(), pool)
	require.NoError(t, err)
	profile, err := reconciler.resolveRuntimeProfile(pool)
	require.NoError(t, err)
	firstPod, err := reconciler.constructPod(pool, profile)
	require.NoError(t, err)

	credential.Data[corev1.DockerConfigJsonKey] = []byte(
		`{"auths":{"registry.example.com":{"username":"reader","password":"rotated"}}}`,
	)
	require.NoError(t, k8sClient.Update(context.Background(), credential))
	second, err := reconciler.ensureRegistrySecret(context.Background(), pool)
	require.NoError(t, err)
	secondPod, err := reconciler.constructPod(pool, profile)
	require.NoError(t, err)

	require.Equal(t, "first", first.Credentials[0].Password)
	require.Equal(t, "rotated", second.Credentials[0].Password)
	require.Equal(t,
		firstPod.Annotations[placement.AnnotationPodTemplateHash],
		secondPod.Annotations[placement.AnnotationPodTemplateHash],
		"projected registry Secret rotation must not roll Fastlet Pods",
	)
	var projected corev1.Secret
	require.NoError(t, k8sClient.Get(context.Background(), client.ObjectKey{
		Namespace: "tenant-a", Name: registrySecretName(pool.Name),
	}, &projected))
	compiled, err := registryconfig.ParseCompiled(projected.Data[registryconfig.SecretKey])
	require.NoError(t, err)
	require.Equal(t, second, compiled)
}

func TestEnsureFastletSettingsConfigMapIsContentAddressed(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	pool := &apiv1alpha2.SandboxPool{
		TypeMeta:   metav1.TypeMeta{APIVersion: apiv1alpha2.GroupVersion.String(), Kind: "SandboxPool"},
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "tenant-a", UID: types.UID("pool-uid")},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime:            apiv1alpha2.RuntimeContainer,
			MaxSandboxesPerPod: 5,
			WarmImages:         []string{"alpine:latest"},
			SandboxResources:   testSandboxResources(),
			FastletTemplate:    corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "fastlet", Image: "fastlet:test"}}}},
		},
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pool).Build()
	reconciler := &SandboxPoolReconciler{
		Client: k8sClient, Scheme: scheme, Catalog: runtimecatalog.Builtin(),
		FastletProxyImage: "fastlet-proxy:test",
	}
	profile, err := reconciler.Catalog.Resolve(pool.Spec.Runtime)
	require.NoError(t, err)

	settings, err := buildFastletSettings(pool, profile)
	require.NoError(t, err)
	require.NoError(t, reconciler.ensureFastletSettingsConfigMap(context.Background(), pool, settings))
	require.NoError(t, reconciler.ensureFastletSettingsConfigMap(context.Background(), pool, settings))

	revision, err := settings.Revision()
	require.NoError(t, err)
	var projected corev1.ConfigMap
	require.NoError(t, k8sClient.Get(context.Background(), client.ObjectKey{
		Namespace: "tenant-a", Name: settingsConfigMapName(pool.Name, revision),
	}, &projected))
	require.Equal(t, `["alpine:latest"]`, projected.Data[fastletsettings.WarmImagesKey])
	require.JSONEq(t, `[]`, projected.Data[fastletsettings.ActionHandlersKey])
	require.JSONEq(t, `{"cpu":"1","memory":"512Mi","pids":256}`, projected.Data[fastletsettings.ResourceProfileKey])
	require.NotContains(t, projected.Data, fastletsettings.ResourceAdmissionKey)
	require.Equal(t, revision, projected.Annotations["fast-sandbox.io/settings-revision"])
	require.NotNil(t, projected.Immutable)
	require.True(t, *projected.Immutable)

	pool.Spec.WarmImages = append(pool.Spec.WarmImages, "busybox:latest")
	updated, err := buildFastletSettings(pool, profile)
	require.NoError(t, err)
	updatedRevision, err := updated.Revision()
	require.NoError(t, err)
	require.NotEqual(t, revision, updatedRevision)
	require.NoError(t, reconciler.ensureFastletSettingsConfigMap(context.Background(), pool, updated))
	var rolled corev1.ConfigMap
	require.NoError(t, k8sClient.Get(context.Background(), client.ObjectKey{
		Namespace: "tenant-a", Name: settingsConfigMapName(pool.Name, updatedRevision),
	}, &rolled))
	require.Equal(t, `["alpine:latest","busybox:latest"]`, rolled.Data[fastletsettings.WarmImagesKey])
}

func TestBuildFastletSettingsProjectsResourceAwareCapacity(t *testing.T) {
	profile, err := runtimecatalog.Builtin().Resolve(apiv1alpha2.RuntimeContainer)
	require.NoError(t, err)
	pool := &apiv1alpha2.SandboxPool{Spec: apiv1alpha2.SandboxPoolSpec{
		Runtime:            apiv1alpha2.RuntimeContainer,
		MaxSandboxesPerPod: 2,
		SandboxResources: apiv1alpha2.NewResourceAwareSandboxResourceProfile(
			resource.MustParse("100m"), resource.MustParse("128Mi"), resource.MustParse("2"), resource.MustParse("2"), 64,
		),
		FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "fastlet"}}}},
	}}

	settings, err := buildFastletSettings(pool, profile)
	require.NoError(t, err)
	require.NotNil(t, settings.ResourceAdmission)
	require.Equal(t, "v2", settings.ResourceAdmission.Version)
	require.Equal(t, apiv1alpha2.SandboxResourceModeResourceAware, settings.ResourceAdmission.Mode)
	require.Equal(t, pool.Spec.SandboxResources.Hash(), settings.ResourceAdmission.ResourceProfileHash)

	require.Equal(t, "100m", settings.ResourceAdmission.Capacity.CPU.String())
	require.Equal(t, "128Mi", settings.ResourceAdmission.Capacity.Memory.String())
	require.Equal(t, "100m", settings.ResourceAdmission.SandboxRuntimeBudget.CPU.String())
	require.Equal(t, "128Mi", settings.ResourceAdmission.SandboxRuntimeBudget.Memory.String())
	require.Equal(t, "200m", settings.ResourceAdmission.RuntimeEnvelope.CPU.String())
	require.Equal(t, "256Mi", settings.ResourceAdmission.RuntimeEnvelope.Memory.String())
	require.Equal(t, "512Mi", settings.ResourceAdmission.PodMemoryBudget.String())
	require.True(t, settings.ResourceAdmission.StaticAdmission)
	require.True(t, settings.ResourceAdmission.MemoryAdmission)

	files, err := settings.Files()
	require.NoError(t, err)
	require.Contains(t, files, fastletsettings.ResourceAdmissionKey)
	require.JSONEq(t, `{"version":"v2","mode":"ResourceAware","staticAdmission":true,"memoryAdmission":true,"capacity":{"cpu":"100m","memory":"128Mi"},"sandboxRuntimeBudget":{"cpu":"100m","memory":"128Mi"},"runtimeEnvelope":{"cpu":"200m","memory":"256Mi"},"podMemoryBudget":"512Mi","resourceProfileHash":"`+pool.Spec.SandboxResources.Hash()+`"}`, files[fastletsettings.ResourceAdmissionKey])
}

func TestBuildFastletSettingsIncludesSidecarsInPodMemoryBudget(t *testing.T) {
	profile, err := runtimecatalog.Builtin().Resolve(apiv1alpha2.RuntimeContainer)
	require.NoError(t, err)
	always := corev1.ContainerRestartPolicyAlways
	pool := &apiv1alpha2.SandboxPool{Spec: apiv1alpha2.SandboxPoolSpec{
		Runtime:            apiv1alpha2.RuntimeContainer,
		MaxSandboxesPerPod: 2,
		SandboxResources: apiv1alpha2.NewResourceAwareSandboxResourceProfile(
			resource.MustParse("100m"), resource.MustParse("128Mi"), resource.MustParse("2"), resource.MustParse("2"), 64,
		),
		FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{
			{Name: "fastlet"},
			{Name: "metrics", Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("2Gi"),
			}}},
		}, InitContainers: []corev1.Container{
			{Name: "steady-sidecar", RestartPolicy: &always, Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("512Mi"),
			}}},
			{Name: "one-shot-init", Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("1Gi"),
			}}},
		}}},
	}}

	settings, err := buildFastletSettings(pool, profile)
	require.NoError(t, err)
	require.Equal(t, "3Gi", settings.ResourceAdmission.PodMemoryBudget.String(),
		"the aggregate Pod observer includes the runtime owner, long-running sidecars, and platform proxy but not one-shot init containers")
	require.Equal(t, "256Mi", settings.ResourceAdmission.RuntimeEnvelope.Memory.String(),
		"sidecars never increase Sandbox commitment or the runtime-owner envelope")

	resolved, err := compileFastletResources(pool, profile.Deployment.Overhead)
	require.NoError(t, err)
	proxyResources := DefaultFastletProxyResources()
	proxyResources.Limits[corev1.ResourceMemory] = resource.MustParse("4Gi")
	configuredSettings, err := buildFastletSettingsFromResolved(pool, resolved, proxyResources)
	require.NoError(t, err)
	require.Equal(t, "6912Mi", configuredSettings.ResourceAdmission.PodMemoryBudget.String(),
		"the aggregate Pod observer uses the configured platform proxy memory limit")
	defaultRevision, err := settings.Revision()
	require.NoError(t, err)
	configuredRevision, err := configuredSettings.Revision()
	require.NoError(t, err)
	require.NotEqual(t, defaultRevision, configuredRevision)
}

func TestComponentLoggingManifests(t *testing.T) {
	for _, test := range []struct {
		path       string
		containers map[string][]string
	}{
		{"manager/controller.yaml", map[string][]string{
			"fast-sandbox-controller": {"manager"},
			"fast-sandbox-fastpath":   {"manager"},
			"fast-sandbox-proxy":      {"proxy"},
		}},
		{"janitor/janitor.yaml", map[string][]string{"fast-sandbox-janitor": {"janitor"}}},
		{"dev/agent-daemonset.yaml", map[string][]string{"firecracker-runtime": {"firecracker-agent", "janitor"}}},
	} {
		t.Run(test.path, func(t *testing.T) {
			found := map[string][]string{}
			for _, document := range strings.Split(string(readLoggingManifest(t, test.path)), "\n---\n") {
				var workload struct {
					Kind     string            `json:"kind"`
					Metadata metav1.ObjectMeta `json:"metadata"`
					Spec     struct {
						Template corev1.PodTemplateSpec `json:"template"`
					} `json:"spec"`
				}
				require.NoError(t, yaml.Unmarshal([]byte(document), &workload))
				if workload.Kind != "Deployment" && workload.Kind != "DaemonSet" {
					continue
				}
				containers, ok := test.containers[workload.Metadata.Name]
				require.True(t, ok, "unexpected workload %s", workload.Metadata.Name)
				require.Equal(t, "fast-sandbox-system", workload.Metadata.Namespace)
				requireComponentLogging(t, &workload.Spec.Template.Spec, containers...)
				found[workload.Metadata.Name] = containers
			}
			require.Equal(t, test.containers, found)
		})
	}
}

func TestComponentLoggingConfigMapAndKustomizations(t *testing.T) {
	var config corev1.ConfigMap
	require.NoError(t, yaml.Unmarshal(readLoggingManifest(t, "logging/configmap.yaml"), &config))
	require.Equal(t, componentlog.ConfigMapName, config.Name)
	require.Equal(t, "fast-sandbox-system", config.Namespace)
	require.Len(t, config.Data, 1)
	var settings map[string]any
	require.NoError(t, yaml.Unmarshal([]byte(config.Data[componentlog.ConfigFileName]), &settings))
	require.Equal(t, map[string]any{
		"directory": componentlog.LogDirectory,
		"maxSizeMB": float64(100), "maxBackups": float64(10), "maxAgeDays": float64(7),
		"compress": true, "alsoStderr": false,
	}, settings)

	for _, test := range []struct{ path, resource string }{
		{"logging/kustomization.yaml", "configmap.yaml"},
		{"default/kustomization.yaml", "../logging"},
		{"default/kustomization.yaml", "../manager"},
		{"default/kustomization.yaml", "../janitor"},
		{"dev/kustomization.yaml", "../default"},
		{"all-in-one/kustomization.yaml", "../dev"},
	} {
		var kustomization struct {
			Resources []string `json:"resources"`
		}
		require.NoError(t, yaml.Unmarshal(readLoggingManifest(t, test.path), &kustomization))
		require.Contains(t, kustomization.Resources, test.resource, test.path)
	}
}

func TestAllInOnePatchPreservesComponentLogging(t *testing.T) {
	for _, document := range strings.Split(string(readLoggingManifest(t, "manager/controller.yaml")), "\n---\n") {
		var deployment appsv1.Deployment
		require.NoError(t, yaml.Unmarshal([]byte(document), &deployment))
		if deployment.Kind != "Deployment" || deployment.Name != "fast-sandbox-controller" {
			continue
		}
		// Kustomize applies this named-container strategic merge over the base.
		base, err := yaml.YAMLToJSON([]byte(document))
		require.NoError(t, err)
		patch, err := yaml.YAMLToJSON(readLoggingManifest(t, "all-in-one/controller-all-in-one.yaml"))
		require.NoError(t, err)
		merged, err := strategicpatch.StrategicMergePatch(base, patch, appsv1.Deployment{})
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(merged, &deployment))
		require.Contains(t, deployment.Spec.Template.Spec.Containers[0].Args, "--role=all")
		requireComponentLogging(t, &deployment.Spec.Template.Spec, "manager")
		return
	}
	t.Fatal("base controller Deployment not found")
}

func readLoggingManifest(t *testing.T, path string) []byte {
	t.Helper()
	absolute, err := filepath.Abs(filepath.Join("..", "..", "..", "config", path))
	require.NoError(t, err)
	data, err := os.ReadFile(absolute)
	require.NoError(t, err)
	return data
}

func requireComponentLogging(t *testing.T, spec *corev1.PodSpec, containerNames ...string) {
	t.Helper()
	var volumes []corev1.Volume
	for _, volume := range spec.Volumes {
		if volume.Name == componentlog.ConfigVolumeName || volume.Name == componentlog.LogVolumeName {
			volumes = append(volumes, volume)
		}
	}
	require.ElementsMatch(t, []corev1.Volume{
		{
			Name: componentlog.ConfigVolumeName,
			VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: componentlog.ConfigMapName},
				Optional:             ptr(true),
				Items:                []corev1.KeyToPath{{Key: componentlog.ConfigFileName, Path: componentlog.ConfigFileName}},
			}},
		},
		{
			Name:         componentlog.LogVolumeName,
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
		},
	}, volumes, "exactly one optional config volume and one disk-backed log emptyDir per Pod")

	var found []string
	for _, container := range append(append([]corev1.Container(nil), spec.Containers...), spec.InitContainers...) {
		var mounts []corev1.VolumeMount
		for _, mount := range container.VolumeMounts {
			if mount.Name == componentlog.ConfigVolumeName || mount.Name == componentlog.LogVolumeName ||
				mount.MountPath == componentlog.ConfigMountPath || mount.MountPath == componentlog.LogDirectory {
				mounts = append(mounts, mount)
			}
		}
		if !slices.Contains(containerNames, container.Name) {
			require.Empty(t, mounts, "non-target container %s must not receive logging mounts", container.Name)
			continue
		}
		found = append(found, container.Name)
		require.ElementsMatch(t, []corev1.VolumeMount{
			{Name: componentlog.ConfigVolumeName, MountPath: componentlog.ConfigMountPath, ReadOnly: true},
			{Name: componentlog.LogVolumeName, MountPath: componentlog.LogDirectory},
		}, mounts, container.Name)
		for _, env := range container.Env {
			require.NotEqual(t, componentlog.ConfigEnv, env.Name, "use the optional default config path, not an explicit override")
		}
	}
	require.ElementsMatch(t, containerNames, found)
}

func requireNoComponentLogging(t *testing.T, spec *corev1.PodSpec) {
	t.Helper()
	for _, volume := range spec.Volumes {
		require.NotEqual(t, componentlog.ConfigVolumeName, volume.Name, "Pod must not mount component logging ConfigMap volume")
		require.NotEqual(t, componentlog.LogVolumeName, volume.Name, "Pod must not mount component logging emptyDir volume")
		if volume.ConfigMap != nil {
			require.NotEqual(t, componentlog.ConfigMapName, volume.ConfigMap.Name, "Pod must not reference fast-sandbox-logging ConfigMap")
		}
	}
	for _, container := range append(append([]corev1.Container(nil), spec.Containers...), spec.InitContainers...) {
		for _, mount := range container.VolumeMounts {
			require.NotEqual(t, componentlog.ConfigVolumeName, mount.Name, container.Name)
			require.NotEqual(t, componentlog.LogVolumeName, mount.Name, container.Name)
			require.NotEqual(t, componentlog.ConfigMountPath, mount.MountPath, container.Name)
			require.NotEqual(t, componentlog.LogDirectory, mount.MountPath, container.Name)
		}
		for _, env := range container.Env {
			require.NotEqual(t, componentlog.ConfigEnv, env.Name, container.Name)
		}
	}
}

func testSandboxResources() apiv1alpha2.SandboxResourceProfile {
	return apiv1alpha2.NewLegacySandboxResourceProfile(
		resource.MustParse("1"), resource.MustParse("512Mi"), 256,
	)
}

func envValue(env []corev1.EnvVar, name string) string {
	for _, item := range env {
		if item.Name == name {
			return item.Value
		}
	}
	return ""
}

func hasHostPath(pod *corev1.Pod, path string) bool {
	for _, volume := range pod.Spec.Volumes {
		if volume.HostPath != nil && volume.HostPath.Path == path {
			return true
		}
	}
	return false
}

func volumeMount(pod *corev1.Pod, name string) *corev1.MountPropagationMode {
	for _, mount := range pod.Spec.Containers[0].VolumeMounts {
		if mount.Name == name {
			return mount.MountPropagation
		}
	}
	return nil
}

func volumeMountForContainer(pod *corev1.Pod, container int, name string) *corev1.VolumeMount {
	for index := range pod.Spec.Containers[container].VolumeMounts {
		if pod.Spec.Containers[container].VolumeMounts[index].Name == name {
			return &pod.Spec.Containers[container].VolumeMounts[index]
		}
	}
	return nil
}

func containerForName(t *testing.T, pod *corev1.Pod, name string) *corev1.Container {
	t.Helper()
	for index := range pod.Spec.Containers {
		if pod.Spec.Containers[index].Name == name {
			return &pod.Spec.Containers[index]
		}
	}
	t.Fatalf("container %q was not found", name)
	return nil
}

func containerPortForName(t *testing.T, container *corev1.Container, name string) int32 {
	t.Helper()
	for _, port := range container.Ports {
		if port.Name == name {
			return port.ContainerPort
		}
	}
	t.Fatalf("container port %q was not found", name)
	return 0
}

func volumeMountForNamedContainer(t *testing.T, pod *corev1.Pod, containerName, volumeName string) *corev1.VolumeMount {
	t.Helper()
	container := containerForName(t, pod, containerName)
	for index := range container.VolumeMounts {
		if container.VolumeMounts[index].Name == volumeName {
			return &container.VolumeMounts[index]
		}
	}
	return nil
}

func TestUpdatePoolConditionRetriesConflictByRefetchingLatest(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "tenant-a"},
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&apiv1alpha2.SandboxPool{}).
		WithObjects(pool).Build()
	reconciler := &SandboxPoolReconciler{Client: k8sClient, Scheme: scheme}
	key := client.ObjectKey{Namespace: "tenant-a", Name: "pool-a"}

	stale := &apiv1alpha2.SandboxPool{}
	require.NoError(t, k8sClient.Get(context.Background(), key, stale))

	// A concurrent writer (for example the OpenSandbox server pool service)
	// records its observation and bumps the resourceVersion after our stale
	// read; the condition write must retry instead of surfacing a Conflict.
	external := &apiv1alpha2.SandboxPool{}
	require.NoError(t, k8sClient.Get(context.Background(), key, external))
	external.Status.CurrentPods = 9
	require.NoError(t, k8sClient.Status().Update(context.Background(), external))

	require.NoError(t, reconciler.updatePoolCondition(context.Background(), stale, metav1.Condition{
		Type: apiv1alpha2.PoolConditionRegistryReady, Status: metav1.ConditionTrue,
		Reason: apiv1alpha2.ReasonRegistryAvailable, Message: "ok",
	}))

	var persisted apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
	require.Equal(t, int32(9), persisted.Status.CurrentPods, "the concurrent writer's field must survive")
	require.NotNil(t, apiMeta.FindStatusCondition(persisted.Status.Conditions, apiv1alpha2.PoolConditionRegistryReady))
	require.Equal(t, stale.ResourceVersion, persisted.ResourceVersion, "the caller must adopt the persisted resourceVersion")
}

func TestUpdatePoolConditionIsNoopWhenConflictRefetchAlreadyApplied(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "tenant-a", Generation: 3},
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&apiv1alpha2.SandboxPool{}).
		WithObjects(pool).Build()
	reconciler := &SandboxPoolReconciler{Client: k8sClient, Scheme: scheme}
	key := client.ObjectKey{Namespace: "tenant-a", Name: "pool-a"}
	condition := metav1.Condition{
		Type: apiv1alpha2.PoolConditionRegistryReady, Status: metav1.ConditionTrue,
		Reason: apiv1alpha2.ReasonRegistryAvailable, Message: "ok", ObservedGeneration: 3,
	}

	stale := &apiv1alpha2.SandboxPool{}
	require.NoError(t, k8sClient.Get(context.Background(), key, stale))
	// Another writer already applied the identical condition; the retry must
	// detect the no-op instead of rewriting the same status forever.
	external := &apiv1alpha2.SandboxPool{}
	require.NoError(t, k8sClient.Get(context.Background(), key, external))
	apiMeta.SetStatusCondition(&external.Status.Conditions, condition)
	require.NoError(t, k8sClient.Status().Update(context.Background(), external))
	var afterExternal apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(context.Background(), key, &afterExternal))

	require.NoError(t, reconciler.updatePoolCondition(context.Background(), stale, condition))

	var persisted apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
	require.Equal(t, afterExternal.ResourceVersion, persisted.ResourceVersion, "an already-applied condition must not trigger another status write")
}

func TestUpdatePoolObservationRetriesConflictByRefetchingLatest(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "tenant-a"},
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&apiv1alpha2.SandboxPool{}).
		WithObjects(pool).Build()
	reconciler := &SandboxPoolReconciler{Client: k8sClient, Scheme: scheme}
	key := client.ObjectKey{Namespace: "tenant-a", Name: "pool-a"}

	stale := &apiv1alpha2.SandboxPool{}
	require.NoError(t, k8sClient.Get(context.Background(), key, stale))
	external := &apiv1alpha2.SandboxPool{}
	require.NoError(t, k8sClient.Get(context.Background(), key, external))
	apiMeta.SetStatusCondition(&external.Status.Conditions, metav1.Condition{
		Type: apiv1alpha2.PoolConditionRuntimeReady, Status: metav1.ConditionTrue, Reason: "external", Message: "external",
	})
	require.NoError(t, k8sClient.Status().Update(context.Background(), external))

	observation := poolObservation{
		currentPods: 2, readyPods: 2, idleFastlets: 1, busyFastlets: 1,
		runtimeRevision: "runtime-1", infraRevision: "infra-1", fastletRevision: "hash-1",
		preparedFastlets: 2, warmImages: []apiv1alpha2.WarmImageStatus{{Image: "alpine:latest", DesiredFastlets: 2}},
	}
	require.NoError(t, reconciler.updatePoolStatus(context.Background(), stale, observation.apply))

	var persisted apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(context.Background(), key, &persisted))
	require.Equal(t, int32(2), persisted.Status.CurrentPods)
	require.Equal(t, "runtime-1", persisted.Status.RuntimeRevision)
	require.NotNil(t, apiMeta.FindStatusCondition(persisted.Status.Conditions, apiv1alpha2.PoolConditionRuntimeReady), "conditions written by another writer must be preserved")
	require.Equal(t, observation.warmImages, stale.Status.WarmImages, "the caller must adopt the persisted status")
}

func TestConstructPodInjectsFastletAuthAnchor(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	poolReconciler := &SandboxPoolReconciler{
		Scheme: scheme, Catalog: runtimecatalog.Builtin(),
		FastletAuthIssuer:   "https://kubernetes.default.svc",
		FastletAuthCABundle: "TUlJQ2VqQ0NBZUNnQXc9PQ==",
		FastletAuthSubjects: []string{
			"system:serviceaccount:opensandbox-system:fast-sandbox-fastpath",
			"system:serviceaccount:opensandbox-system:fast-sandbox-controller",
		},
	}
	runtimeClass := "must-not-leak"
	automount := true
	pool := &apiv1alpha2.SandboxPool{
		TypeMeta:   metav1.TypeMeta{APIVersion: apiv1alpha2.GroupVersion.String(), Kind: "SandboxPool"},
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "default", UID: types.UID("pool-uid")},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime:            apiv1alpha2.RuntimeContainer,
			MaxSandboxesPerPod: 5,
			SandboxResources: apiv1alpha2.NewLegacySandboxResourceProfile(
				resource.MustParse("1"), resource.MustParse("1Gi"), 256,
			),
			FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				RuntimeClassName: &runtimeClass,
				// A template-chosen ServiceAccount is overridden, never merged.
				ServiceAccountName:           "attacker-sa",
				AutomountServiceAccountToken: &automount,
				Containers:                   []corev1.Container{{Name: "fastlet", Image: "fastlet:test"}},
			}},
		},
	}
	catalog := runtimecatalog.Builtin()
	runtimePlan, err := runtimeenv.ResolveDefault(catalog, pool.Spec.Runtime)
	require.NoError(t, err)
	pod, err := poolReconciler.constructPodWithRuntimePlan(pool, runtimePlan)
	require.NoError(t, err)
	require.Equal(t, "https://kubernetes.default.svc", envValue(pod.Spec.Containers[0].Env, fastletauth.IssuerEnv),
		"Fastlet Pods are anchored at the issuer the control plane resolved")
	require.Equal(t, poolReconciler.FastletAuthCABundle, envValue(pod.Spec.Containers[0].Env, fastletauth.CABundleEnv))
	require.Equal(t, "system:serviceaccount:opensandbox-system:fast-sandbox-fastpath,system:serviceaccount:opensandbox-system:fast-sandbox-controller",
		envValue(pod.Spec.Containers[0].Env, fastletauth.AllowedSubjectsEnv),
		"the caller allow list is injected through the platform env path")
	require.False(t, *pod.Spec.AutomountServiceAccountToken,
		"automount stays off: the key-fetch credential ships as an explicit projected volume, not a blanket mount")
	require.Equal(t, fastletServiceAccountName, pod.Spec.ServiceAccountName,
		"the Pod presents the dedicated discovery-only identity, not the template's")
	var authTokenVolume *corev1.Volume
	for index := range pod.Spec.Volumes {
		if pod.Spec.Volumes[index].Name == fastletAuthTokenVolumeName {
			authTokenVolume = &pod.Spec.Volumes[index]
			break
		}
	}
	require.NotNil(t, authTokenVolume, "the projected key-fetch credential ships as a platform-owned volume")
	require.NotNil(t, authTokenVolume.VolumeSource.Projected)
	require.Len(t, authTokenVolume.VolumeSource.Projected.Sources, 1)
	tokenProjection := authTokenVolume.VolumeSource.Projected.Sources[0].ServiceAccountToken
	require.NotNil(t, tokenProjection)
	require.Equal(t, "token", tokenProjection.Path)
	require.NotNil(t, tokenProjection.ExpirationSeconds)
	require.Equal(t, int64(fastletauth.DefaultExpirationSeconds), *tokenProjection.ExpirationSeconds)
	require.NotNil(t, volumeMountForContainer(pod, 0, fastletAuthTokenVolumeName))
	require.Equal(t, fastletAuthTokenMountPath, volumeMountForContainer(pod, 0, fastletAuthTokenVolumeName).MountPath)
	require.Nil(t, volumeMountForContainer(pod, 1, fastletAuthTokenVolumeName),
		"the proxy sidecar must not receive the key-fetch credential")
	// The mount and projection item must compose to exactly the file the
	// Fastlet reads.
	require.Equal(t, fastletauth.ServiceAccountTokenFile,
		filepath.Join(fastletAuthTokenMountPath, tokenProjection.Path))
}

func TestConstructPodStripsTemplateOwnedAuthEnv(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	poolReconciler := &SandboxPoolReconciler{
		Scheme: scheme, Catalog: runtimecatalog.Builtin(),
		FastletAuthIssuer:   "https://kubernetes.default.svc",
		FastletAuthCABundle: "TUlJQ2VqQ0NBZUNnQXc9PQ==",
		FastletAuthSubjects: []string{"system:serviceaccount:opensandbox-system:fast-sandbox-fastpath"},
		FastletAuthAudience: "https://kubernetes.default.svc",
	}
	runtimeClass := "must-not-leak"
	automount := true
	pool := &apiv1alpha2.SandboxPool{
		TypeMeta:   metav1.TypeMeta{APIVersion: apiv1alpha2.GroupVersion.String(), Kind: "SandboxPool"},
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "default", UID: types.UID("pool-uid")},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime:            apiv1alpha2.RuntimeContainer,
			MaxSandboxesPerPod: 5,
			SandboxResources: apiv1alpha2.NewLegacySandboxResourceProfile(
				resource.MustParse("1"), resource.MustParse("1Gi"), 256,
			),
			FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				RuntimeClassName:             &runtimeClass,
				AutomountServiceAccountToken: &automount,
				Containers: []corev1.Container{{
					Name: "fastlet", Image: "fastlet:test",
					Env: []corev1.EnvVar{
						// A Pool template must not relax the allow list, redirect
						// the anchor, or hand the Fastlet an override key-fetch
						// credential.
						{Name: fastletauth.AllowedSubjectsEnv, Value: "system:serviceaccount:attacker:default"},
						{Name: fastletauth.IssuerEnv, Value: "https://attacker.example"},
						{Name: fastletauth.CABundleEnv, Value: "attacker-ca"},
						{Name: fastletauth.AudienceEnv, Value: "attacker-audience"},
						{Name: fastletauth.KeyFetchTokenEnv, Value: "attacker-static-token"},
					},
					// envFrom may supply keys explicit env does not
					// define. The platform answers by injecting every
					// auth key explicitly (an env entry resolves over an
					// envFrom key of the same name regardless of value),
					// so a ConfigMap reference can no longer inject an
					// auth key the platform leaves unset — while
					// legitimate envFrom inputs keep working.
					EnvFrom: []corev1.EnvFromSource{{
						ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "attacker-config"}},
					}},
				}},
			}},
		},
	}
	runtimePlan, err := runtimeenv.ResolveDefault(poolReconciler.Catalog, pool.Spec.Runtime)
	require.NoError(t, err)
	pod, err := poolReconciler.constructPodWithRuntimePlan(pool, runtimePlan)
	require.NoError(t, err)
	require.Equal(t, "https://kubernetes.default.svc", envValue(pod.Spec.Containers[0].Env, fastletauth.IssuerEnv),
		"the template must not redirect the issuer anchor")
	require.Equal(t, "TUlJQ2VqQ0NBZUNnQXc9PQ==", envValue(pod.Spec.Containers[0].Env, fastletauth.CABundleEnv),
		"the template must not replace the CA bundle")
	require.Equal(t, "system:serviceaccount:opensandbox-system:fast-sandbox-fastpath",
		envValue(pod.Spec.Containers[0].Env, fastletauth.AllowedSubjectsEnv),
		"the template must not relax the allow list")
	require.Equal(t, "https://kubernetes.default.svc", envValue(pod.Spec.Containers[0].Env, fastletauth.AudienceEnv),
		"the audience must come from the platform, not the template")
	require.Empty(t, envValue(pod.Spec.Containers[0].Env, fastletauth.KeyFetchTokenEnv),
		"the template must not supply the key-fetch credential override; the Pod reads the mounted file")
	require.Len(t, pod.Spec.Containers[0].EnvFrom, 1,
		"envFrom is preserved for non-auth keys; explicit env entries shadow any auth key it could supply")
}

// TestConstructPodRejectsTemplateOwnedAuthTokenVolume pins that a Pool
// template can neither supply a volume named like the key-fetch projection nor
// mount anything at the projection path — either would let a template place
// attacker-chosen bytes where the Fastlet reads its fetching identity.
func TestConstructPodRejectsTemplateOwnedAuthTokenVolume(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	poolReconciler := &SandboxPoolReconciler{Scheme: scheme, Catalog: runtimecatalog.Builtin()}

	newPool := func(volumes []corev1.Volume, mounts []corev1.VolumeMount) *apiv1alpha2.SandboxPool {
		return &apiv1alpha2.SandboxPool{
			TypeMeta:   metav1.TypeMeta{APIVersion: apiv1alpha2.GroupVersion.String(), Kind: "SandboxPool"},
			ObjectMeta: metav1.ObjectMeta{Name: "pool-token-collision", Namespace: "default", UID: types.UID("pool-uid")},
			Spec: apiv1alpha2.SandboxPoolSpec{
				Runtime:            apiv1alpha2.RuntimeContainer,
				MaxSandboxesPerPod: 5,
				SandboxResources: apiv1alpha2.NewLegacySandboxResourceProfile(
					resource.MustParse("1"), resource.MustParse("1Gi"), 256,
				),
				FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
					Volumes: volumes,
					Containers: []corev1.Container{{
						Name: "fastlet", Image: "fastlet:test", VolumeMounts: mounts,
					}},
				}},
			},
		}
	}

	_, err := poolReconciler.constructPodWithRuntimePlan(
		newPool([]corev1.Volume{{Name: fastletAuthTokenVolumeName}}, nil), mustRuntimePlan(t, poolReconciler.Catalog))
	require.ErrorContains(t, err, "platform-owned volume name",
		"a template volume named like the key-fetch projection is rejected")

	_, err = poolReconciler.constructPodWithRuntimePlan(
		newPool(nil, []corev1.VolumeMount{{Name: "innocent", MountPath: fastletAuthTokenMountPath}}),
		mustRuntimePlan(t, poolReconciler.Catalog))
	require.ErrorContains(t, err, "reserved by the platform",
		"a template mount at the projection path is rejected even under an innocent volume name")

	// Nesting defeats an exact-path check: a subPath mount of a foreign volume
	// shadows the token file itself, and containerd applies the parent
	// directory before the subpath.
	_, err = poolReconciler.constructPodWithRuntimePlan(
		newPool(nil, []corev1.VolumeMount{{Name: "innocent", MountPath: fastletauth.ServiceAccountTokenFile, SubPath: fastletAuthTokenProjectionPath}}),
		mustRuntimePlan(t, poolReconciler.Catalog))
	require.ErrorContains(t, err, "inside the projected credential directory",
		"a subPath shadowing the token file is rejected")

	_, err = poolReconciler.constructPodWithRuntimePlan(
		newPool(nil, []corev1.VolumeMount{{Name: "innocent", MountPath: fastletAuthTokenMountPath + "/nested"}}),
		mustRuntimePlan(t, poolReconciler.Catalog))
	require.ErrorContains(t, err, "inside the projected credential directory",
		"any mount at or under the credential directory is rejected")
}

func mustRuntimePlan(t *testing.T, catalog *runtimecatalog.Catalog) runtimeenv.ResolvedRuntimePlan {
	t.Helper()
	runtimePlan, err := runtimeenv.ResolveDefault(catalog, apiv1alpha2.RuntimeContainer)
	require.NoError(t, err)
	return runtimePlan
}

// TestEnsureFastletServiceAccountIsIdempotent pins per-namespace provisioning:
// created once, tolerated when present, and shared across Pools in the
// namespace.
func TestEnsureFastletServiceAccountIsIdempotent(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).Build()
	reconciler := &SandboxPoolReconciler{Client: k8sClient, Scheme: scheme, Catalog: runtimecatalog.Builtin()}

	pool := &apiv1alpha2.SandboxPool{
		TypeMeta:   metav1.TypeMeta{APIVersion: apiv1alpha2.GroupVersion.String(), Kind: "SandboxPool"},
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "tenant-a", UID: types.UID("pool-uid-a")},
	}
	require.NoError(t, reconciler.ensureFastletServiceAccount(context.Background(), pool))
	require.NoError(t, reconciler.ensureFastletServiceAccount(context.Background(), pool), "a second ensure converges, not errors")

	var projected corev1.ServiceAccount
	require.NoError(t, k8sClient.Get(context.Background(), client.ObjectKey{Namespace: "tenant-a", Name: fastletServiceAccountName}, &projected))

	// A second Pool in the same namespace reuses the identity.
	poolB := &apiv1alpha2.SandboxPool{
		TypeMeta:   metav1.TypeMeta{APIVersion: apiv1alpha2.GroupVersion.String(), Kind: "SandboxPool"},
		ObjectMeta: metav1.ObjectMeta{Name: "pool-b", Namespace: "tenant-a", UID: types.UID("pool-uid-b")},
	}
	require.NoError(t, reconciler.ensureFastletServiceAccount(context.Background(), poolB))
	require.NoError(t, k8sClient.Get(context.Background(), client.ObjectKey{Namespace: "tenant-a", Name: fastletServiceAccountName}, &projected))
	require.Equal(t, fastletServiceAccountName, projected.Name)
}

// TestConstructPodPreservesInheritedImagePullSecrets pins the credential
// carry-over across the identity switch: ServiceAccount admission inherits
// imagePullSecrets from the selected identity, so forcing the dedicated auth
// identity must pin the previously effective references onto the Pod spec or
// uncached private images land in ImagePullBackOff.
func TestConstructPodPreservesInheritedImagePullSecrets(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&corev1.ServiceAccount{
			ObjectMeta:       metav1.ObjectMeta{Name: "custom-sa", Namespace: "tenant-a"},
			ImagePullSecrets: []corev1.LocalObjectReference{{Name: "regcred"}},
		},
		&corev1.ServiceAccount{
			ObjectMeta:       metav1.ObjectMeta{Name: "default", Namespace: "tenant-a"},
			ImagePullSecrets: []corev1.LocalObjectReference{{Name: "default-regcred"}},
		},
	).Build()
	reconciler := &SandboxPoolReconciler{Client: k8sClient, Scheme: scheme, Catalog: runtimecatalog.Builtin()}

	newPool := func(serviceAccountName string, imagePullSecrets []corev1.LocalObjectReference) *apiv1alpha2.SandboxPool {
		return &apiv1alpha2.SandboxPool{
			TypeMeta:   metav1.TypeMeta{APIVersion: apiv1alpha2.GroupVersion.String(), Kind: "SandboxPool"},
			ObjectMeta: metav1.ObjectMeta{Name: "pool-pull-secrets", Namespace: "tenant-a", UID: types.UID("pool-uid")},
			Spec: apiv1alpha2.SandboxPoolSpec{
				Runtime:            apiv1alpha2.RuntimeContainer,
				MaxSandboxesPerPod: 5,
				SandboxResources: apiv1alpha2.NewLegacySandboxResourceProfile(
					resource.MustParse("1"), resource.MustParse("1Gi"), 256,
				),
				FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
					ServiceAccountName: serviceAccountName,
					ImagePullSecrets:   imagePullSecrets,
					Containers:         []corev1.Container{{Name: "fastlet", Image: "fastlet:test"}},
				}},
			},
		}
	}
	pullSecretNames := func(pod *corev1.Pod) []string {
		names := make([]string, 0, len(pod.Spec.ImagePullSecrets))
		for _, secret := range pod.Spec.ImagePullSecrets {
			names = append(names, secret.Name)
		}
		return names
	}

	// The template identity's credentials are pinned onto the Pod spec while
	// the fetching identity stays platform-owned.
	pod, err := reconciler.constructPodWithRuntimePlan(newPool("custom-sa", nil), mustRuntimePlan(t, reconciler.Catalog))
	require.NoError(t, err)
	require.Equal(t, fastletServiceAccountName, pod.Spec.ServiceAccountName)
	require.Equal(t, []string{"regcred"}, pullSecretNames(pod))

	// Template-specified references are unioned with the inherited ones,
	// deduped by name.
	pod, err = reconciler.constructPodWithRuntimePlan(
		newPool("custom-sa", []corev1.LocalObjectReference{{Name: "extra"}, {Name: "regcred"}}),
		mustRuntimePlan(t, reconciler.Catalog))
	require.NoError(t, err)
	require.Equal(t, []string{"extra", "regcred"}, pullSecretNames(pod))

	// No template identity means the namespace default was effective.
	pod, err = reconciler.constructPodWithRuntimePlan(newPool("", nil), mustRuntimePlan(t, reconciler.Catalog))
	require.NoError(t, err)
	require.Equal(t, []string{"default-regcred"}, pullSecretNames(pod))
}

// TestConstructPodInjectsAuthEnvUnconditionally pins the shadowing guarantee:
// every auth env key carries an explicit entry even when the platform value is
// empty, because kubelet resolves an env entry over an envFrom key of the same
// name regardless of value. A missing entry would reopen the envFrom supply
// path that TestConstructPodStripsTemplateOwnedAuthEnv closes for values.
func TestConstructPodInjectsAuthEnvUnconditionally(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	// Directly constructed reconciler with no auth fields populated: the
	// entries must still exist (empty values read as unset on the Fastlet
	// side and fall back to the projected-token anchor).
	poolReconciler := &SandboxPoolReconciler{Scheme: scheme, Catalog: runtimecatalog.Builtin()}
	pool := &apiv1alpha2.SandboxPool{
		TypeMeta:   metav1.TypeMeta{APIVersion: apiv1alpha2.GroupVersion.String(), Kind: "SandboxPool"},
		ObjectMeta: metav1.ObjectMeta{Name: "pool-empty", Namespace: "default", UID: types.UID("pool-uid")},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime:            apiv1alpha2.RuntimeContainer,
			MaxSandboxesPerPod: 5,
			SandboxResources: apiv1alpha2.NewLegacySandboxResourceProfile(
				resource.MustParse("1"), resource.MustParse("1Gi"), 256,
			),
			FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "fastlet", Image: "fastlet:test"}},
			}},
		},
	}
	runtimePlan, err := runtimeenv.ResolveDefault(poolReconciler.Catalog, pool.Spec.Runtime)
	require.NoError(t, err)
	pod, err := poolReconciler.constructPodWithRuntimePlan(pool, runtimePlan)
	require.NoError(t, err)
	for _, key := range []string{fastletauth.IssuerEnv, fastletauth.CABundleEnv, fastletauth.AllowedSubjectsEnv, fastletauth.AudienceEnv, fastletauth.KeyFetchTokenEnv} {
		require.Contains(t, envNames(pod.Spec.Containers[0].Env), key,
			"every auth env key must carry an explicit entry so envFrom can never supply it")
	}
}

func envNames(env []corev1.EnvVar) []string {
	names := make([]string, 0, len(env))
	for _, item := range env {
		names = append(names, item.Name)
	}
	return names
}

func TestConstructPodSeedsDefaultAuthSubjects(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	poolReconciler := &SandboxPoolReconciler{
		Scheme: scheme, Catalog: runtimecatalog.Builtin(),
		FastletAuthIssuer:   "https://kubernetes.default.svc",
		FastletAuthCABundle: "TUlJQ2VqQ0NBZUNnQXc9PQ==",
		// No flag override: the platform default allow list must still be
		// injected explicitly so it shadows any envFrom key of the same
		// name in the default configuration.
	}
	pool := &apiv1alpha2.SandboxPool{
		TypeMeta:   metav1.TypeMeta{APIVersion: apiv1alpha2.GroupVersion.String(), Kind: "SandboxPool"},
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "default", UID: types.UID("pool-uid")},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime:            apiv1alpha2.RuntimeContainer,
			MaxSandboxesPerPod: 5,
			SandboxResources: apiv1alpha2.NewLegacySandboxResourceProfile(
				resource.MustParse("1"), resource.MustParse("1Gi"), 256,
			),
			FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "fastlet", Image: "fastlet:test"}},
			}},
		},
	}
	runtimePlan, err := runtimeenv.ResolveDefault(poolReconciler.Catalog, pool.Spec.Runtime)
	require.NoError(t, err)
	pod, err := poolReconciler.constructPodWithRuntimePlan(pool, runtimePlan)
	require.NoError(t, err)
	require.Equal(t, strings.Join(fastletauth.DefaultAllowedSubjects, ","),
		envValue(pod.Spec.Containers[0].Env, fastletauth.AllowedSubjectsEnv),
		"the platform default allow list must be injected explicitly when no flag override is set")
}

func TestRegistryConfigCompilesPlainHTTPWithAndWithoutSecretRef(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-plain", Namespace: "tenant-a", UID: types.UID("pool-plain-uid")},
	}
	configMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: registryconfig.ConfigMapName, Namespace: "tenant-a"},
		Data: map[string]string{registryconfig.ConfigMapKey: `
registries:
  - host: opensandbox-bench-registry.tenant-a.svc:5000
    plainHTTP: true
  - host: auth-http.tenant-a.svc:5000
    repositoryPrefix: templates
    secretRef:
      name: http-auth
    plainHTTP: true
  - host: secure.example.com
    secretRef:
      name: https-auth
`},
	}
	httpAuth := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "http-auth", Namespace: "tenant-a"},
		Type:       corev1.SecretTypeDockerConfigJson,
		Data:       map[string][]byte{corev1.DockerConfigJsonKey: []byte(`{"auths":{"auth-http.tenant-a.svc:5000":{"username":"u","password":"p"}}}`)},
	}
	httpsAuth := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "https-auth", Namespace: "tenant-a"},
		Type:       corev1.SecretTypeDockerConfigJson,
		Data:       map[string][]byte{corev1.DockerConfigJsonKey: []byte(`{"auths":{"secure.example.com":{"username":"s","password":"pw"}}}`)},
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pool, configMap, httpAuth, httpsAuth).Build()
	r := &SandboxPoolReconciler{Client: k8sClient, Scheme: scheme}
	compiled, err := r.ensureRegistrySecret(context.Background(), pool)
	require.NoError(t, err)

	anon, ok := compiled.Match("opensandbox-bench-registry.tenant-a.svc:5000/templates/base:v1")
	require.True(t, ok)
	require.True(t, anon.PlainHTTP)
	require.Empty(t, anon.Username)
	require.Empty(t, anon.Password)

	authed, ok := compiled.Match("auth-http.tenant-a.svc:5000/templates/base:v1")
	require.True(t, ok)
	require.True(t, authed.PlainHTTP)
	require.Equal(t, "u", authed.Username)
	require.Equal(t, "p", authed.Password)

	httpsCred, ok := compiled.Match("secure.example.com/templates/base:v1")
	require.True(t, ok)
	require.False(t, httpsCred.PlainHTTP)
	require.Equal(t, "s", httpsCred.Username)
}

func TestConstructPodForwardsOTELEnvToFastletProxy(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	reconciler := &SandboxPoolReconciler{
		Scheme: scheme, Catalog: runtimecatalog.Builtin(),
		FastletProxyImage: "fastlet-proxy:test", RouteVerifyPublicKey: "test-public-key",
	}
	pool := &apiv1alpha2.SandboxPool{
		TypeMeta:   metav1.TypeMeta{APIVersion: apiv1alpha2.GroupVersion.String(), Kind: "SandboxPool"},
		ObjectMeta: metav1.ObjectMeta{Name: "pool-otel", Namespace: "default", UID: types.UID("pool-otel-uid")},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime:            apiv1alpha2.RuntimeContainer,
			MaxSandboxesPerPod: 2,
			InfraComponents:    []apiv1alpha2.InfraComponent{testInlineComponent()},
			SandboxResources: apiv1alpha2.NewLegacySandboxResourceProfile(
				resource.MustParse("1"), resource.MustParse("1Gi"), 256,
			),
			FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name: "fastlet", Image: "fastlet:test",
					Env: []corev1.EnvVar{
						{Name: "OTEL_EXPORTER_OTLP_ENDPOINT", Value: "http://otel-collector.observability.svc:4317"},
						{Name: "OTEL_EXPORTER_OTLP_INSECURE", Value: "true"},
						{Name: "OTEL_RESOURCE_ATTRIBUTES", Value: "deployment.environment=prod"},
						{Name: "OTEL_SERVICE_NAME", Value: "custom-fastlet"},
						{
							Name: "OTEL_EXPORTER_OTLP_HEADERS",
							ValueFrom: &corev1.EnvVarSource{
								SecretKeyRef: &corev1.SecretKeySelector{
									LocalObjectReference: corev1.LocalObjectReference{Name: "otel-auth"},
									Key:                  "headers",
								},
							},
						},
						{Name: "UNRELATED_SECRET", Value: "must-not-forward"},
					},
				}},
			}},
		},
	}
	runtimePlan, err := runtimeenv.ResolveDefault(reconciler.Catalog, pool.Spec.Runtime)
	require.NoError(t, err)
	pod, err := reconciler.constructPodWithRuntimePlan(pool, runtimePlan)
	require.NoError(t, err)
	require.Len(t, pod.Spec.Containers, 2)
	proxyEnv := pod.Spec.Containers[1].Env
	require.Equal(t, "http://otel-collector.observability.svc:4317", envValue(proxyEnv, "OTEL_EXPORTER_OTLP_ENDPOINT"))
	require.Equal(t, "true", envValue(proxyEnv, "OTEL_EXPORTER_OTLP_INSECURE"))
	require.Equal(t, "deployment.environment=prod", envValue(proxyEnv, "OTEL_RESOURCE_ATTRIBUTES"))
	require.Empty(t, envValue(proxyEnv, "OTEL_SERVICE_NAME"), "fastlet-proxy must keep its own default service name")
	require.Empty(t, envValue(proxyEnv, "UNRELATED_SECRET"), "non-OTEL variables must not be forwarded to fastlet-proxy")

	var headersEnv *corev1.EnvVar
	for i := range proxyEnv {
		if proxyEnv[i].Name == "OTEL_EXPORTER_OTLP_HEADERS" {
			headersEnv = &proxyEnv[i]
			break
		}
	}
	require.NotNil(t, headersEnv)
	require.NotNil(t, headersEnv.ValueFrom)
	require.NotNil(t, headersEnv.ValueFrom.SecretKeyRef)
	require.Equal(t, "otel-auth", headersEnv.ValueFrom.SecretKeyRef.Name)
	require.Equal(t, "headers", headersEnv.ValueFrom.SecretKeyRef.Key)
}

func (r *SandboxPoolReconciler) constructPod(pool *apiv1alpha2.SandboxPool, profile runtimecatalog.RuntimeProfile) (*corev1.Pod, error) {
	plan, err := runtimeenv.ResolveDefault(r.Catalog, profile.Name)
	if err != nil {
		return nil, err
	}
	return r.constructPodWithRuntimePlan(pool, plan)
}

func (r *SandboxPoolReconciler) constructPodWithRuntimePlan(pool *apiv1alpha2.SandboxPool, runtimePlan runtimeenv.ResolvedRuntimePlan) (*corev1.Pod, error) {
	if err := pool.Spec.ValidateActionHandlers(); err != nil {
		return nil, err
	}
	profile := runtimePlan.Profile
	sandboxResources := pool.Spec.SandboxResources
	if err := apiv1alpha2.ValidateSandboxResourceProfile(sandboxResources); err != nil {
		return nil, err
	}
	resolvedResources, err := compileFastletResources(pool, profile.Deployment.Overhead)
	if err != nil {
		return nil, err
	}
	r.applyResourceAwareFeatureGates(&resolvedResources)
	fastletProxyResources, err := r.resolvedFastletProxyResources()
	if err != nil {
		return nil, err
	}
	settings, err := buildFastletSettingsFromResolved(pool, resolvedResources, fastletProxyResources)
	if err != nil {
		return nil, err
	}
	return r.constructPodWithResolvedResources(context.Background(), pool, runtimePlan, resolvedResources, settings, fastletProxyResources)
}

func (r *SandboxPoolReconciler) resolveRuntimeProfile(pool *apiv1alpha2.SandboxPool) (runtimecatalog.RuntimeProfile, error) {
	if err := pool.Spec.ValidateRuntime(); err != nil {
		return runtimecatalog.RuntimeProfile{}, err
	}
	catalog := r.Catalog
	if catalog == nil {
		catalog = runtimecatalog.Builtin()
	}
	return catalog.Resolve(pool.Spec.Runtime)
}

func buildFastletSettings(pool *apiv1alpha2.SandboxPool, profile runtimecatalog.RuntimeProfile) (fastletsettings.Bundle, error) {
	resolved, err := compileFastletResources(pool, profile.Deployment.Overhead)
	if err != nil {
		return fastletsettings.Bundle{}, err
	}
	return buildFastletSettingsFromResolved(pool, resolved, DefaultFastletProxyResources())
}

type countingPoolRegistry struct {
	placement.FastletRegistry
	getAllCalls atomic.Int32
}

func (r *countingPoolRegistry) GetAllFastlets() []placement.FastletInfo {
	r.getAllCalls.Add(1)
	return r.FastletRegistry.GetAllFastlets()
}

func TestPoolWatchSecretPredicateIgnoresCompiledRegistryAndServiceAccountTokens(t *testing.T) {
	pred := poolWatchSecretPredicate()
	compiled := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "pool-a-registry",
			Labels: map[string]string{"fast-sandbox.io/registry-config": "compiled"},
		},
		Type: corev1.SecretTypeOpaque,
	}
	saToken := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "default-token"},
		Type:       corev1.SecretTypeServiceAccountToken,
	}
	userAuth := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "registry-creds"},
		Type:       corev1.SecretTypeDockerConfigJson,
	}

	require.False(t, pred.Create(event.CreateEvent{Object: compiled}))
	require.False(t, pred.Update(event.UpdateEvent{ObjectOld: compiled, ObjectNew: compiled}))
	require.True(t, pred.Delete(event.DeleteEvent{Object: compiled}), "external deletion of compiled registry Secret must trigger Pool self-healing")

	require.False(t, pred.Create(event.CreateEvent{Object: saToken}))
	require.False(t, pred.Update(event.UpdateEvent{ObjectOld: saToken, ObjectNew: saToken}))
	require.False(t, pred.Delete(event.DeleteEvent{Object: saToken}))

	require.True(t, pred.Create(event.CreateEvent{Object: userAuth}))
	require.True(t, pred.Update(event.UpdateEvent{ObjectOld: userAuth, ObjectNew: userAuth}))
	require.True(t, pred.Delete(event.DeleteEvent{Object: userAuth}))
}

func TestSandboxPoolReconcileCallsGetAllFastletsAtMostOnce(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "default", UID: "pool-uid", Generation: 1},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime:            apiv1alpha2.RuntimeContainer,
			MaxSandboxesPerPod: 5,
			Capacity:           apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 3},
			WarmImages:         []string{"alpine:latest"},
			SandboxResources: apiv1alpha2.NewLegacySandboxResourceProfile(
				resource.MustParse("1"), resource.MustParse("1Gi"), 256,
			),
			FastletTemplate: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "fastlet", Image: "fastlet:dev"}},
				},
			},
		},
	}
	baseRegistry := placement.NewInMemoryRegistry()
	countingReg := &countingPoolRegistry{FastletRegistry: baseRegistry}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&apiv1alpha2.SandboxPool{}).WithObjects(pool).Build()
	reconciler := &SandboxPoolReconciler{
		Client:               k8sClient,
		Scheme:               scheme,
		Registry:             countingReg,
		Catalog:              runtimecatalog.Builtin(),
		FastletProxyImage:    "fastlet-proxy:test",
		RouteVerifyPublicKey: "test-public-key",
	}

	_, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "pool-a"}})
	require.NoError(t, err)
	require.LessOrEqual(t, countingReg.getAllCalls.Load(), int32(1))
}

func (r *SandboxPoolReconciler) calculatePoolDemand(ctx context.Context, pool *apiv1alpha2.SandboxPool, pods []corev1.Pod, sandboxes []apiv1alpha2.Sandbox) (poolDemand, error) {
	return r.calculatePoolDemandWithFastlets(ctx, pool, pods, sandboxes, resourceFastletsForPoolChildren(r.Registry, pool, pods))
}

func (r *SandboxPoolReconciler) aggregateWarmImageStatus(
	pool *apiv1alpha2.SandboxPool,
	pods []corev1.Pod,
) []apiv1alpha2.WarmImageStatus {
	return aggregateWarmImageStatusFromFastlets(pool, pods, resourceFastletsForPoolChildren(r.Registry, pool, pods))
}

func (r *SandboxPoolReconciler) fastletUtilizationCounts(
	pool *apiv1alpha2.SandboxPool,
	pods []corev1.Pod,
) (idle int32, busy int32) {
	return fastletUtilizationCountsFromFastlets(pods, resourceFastletsForPoolChildren(r.Registry, pool, pods))
}

func (r *SandboxPoolReconciler) runtimeCapabilityCondition(pool *apiv1alpha2.SandboxPool, pods []corev1.Pod) (metav1.Condition, int32) {
	return r.runtimeCapabilityConditionFromFastlets(pool, resourceFastletsForPoolChildren(r.Registry, pool, pods))
}
