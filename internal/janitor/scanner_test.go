package janitor

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/util/workqueue"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
)

func TestCleanupDecisionRequiresPodAndAssignmentFences(t *testing.T) {
	now := time.Date(2026, 7, 19, 10, 0, 0, 0, time.UTC)
	resource := ResourceIdentity{
		Backend: BackendContainerd, ResourceID: "container-a", CreatedAt: now.Add(-time.Hour),
		FastletPodUID: "pod-a", FastletPodName: "fastlet-a", FastletPodNamespace: "default",
		SandboxUID: "sandbox-a-uid", SandboxName: "sandbox-a", SandboxNamespace: "default",
		InstanceGeneration: 1, AssignmentAttempt: 1,
	}
	running := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sandbox-a", Namespace: "default", UID: types.UID("sandbox-a-uid")},
		Status: apiv1alpha2.SandboxStatus{
			Placement: apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1},
			Runtime:   apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimeReady, Generation: 1},
		},
	}
	exactPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "fastlet-a", Namespace: "default", UID: types.UID("pod-a")}}

	t.Run("exact Pod still exists", func(t *testing.T) {
		janitor := newAuthorityJanitor(t, now, []*corev1.Pod{exactPod}, []*apiv1alpha2.Sandbox{running})
		decision, err := janitor.cleanupDecision(context.Background(), resource)
		require.NoError(t, err)
		require.False(t, decision.Eligible)
		require.Equal(t, "FastletPodStillExists", decision.Reason)
	})

	t.Run("control plane has not observed loss", func(t *testing.T) {
		janitor := newAuthorityJanitor(t, now, nil, []*apiv1alpha2.Sandbox{running})
		decision, err := janitor.cleanupDecision(context.Background(), resource)
		require.NoError(t, err)
		require.False(t, decision.Eligible)
		require.Equal(t, "AssignmentStillAuthoritative", decision.Reason)
	})

	t.Run("Manual policy Sandbox is durably Lost", func(t *testing.T) {
		lost := running.DeepCopy()
		lost.Status.Runtime.State = apiv1alpha2.RuntimeUnavailable
		lost.Status.Placement.Recovery = &apiv1alpha2.RecoveryStatus{
			DetectedAt: metav1.NewTime(now.Add(-time.Minute)),
			Deadline:   metav1.NewTime(now),
		}
		lost.Status.Conditions = []metav1.Condition{{
			Type: apiv1alpha2.SandboxConditionReady, Status: metav1.ConditionFalse, Reason: "arbitrary-diagnostic",
		}}
		janitor := newAuthorityJanitor(t, now, nil, []*apiv1alpha2.Sandbox{lost})
		decision, err := janitor.cleanupDecision(context.Background(), resource)
		require.NoError(t, err)
		require.True(t, decision.Eligible)
		require.Equal(t, "SandboxMarkedLost", decision.Reason)
	})

	t.Run("Condition reason alone is not recovery authority", func(t *testing.T) {
		diagnosticOnly := running.DeepCopy()
		diagnosticOnly.Status.Conditions = []metav1.Condition{{
			Type: apiv1alpha2.SandboxConditionReady, Status: metav1.ConditionFalse, Reason: "FastletPodLost",
		}}
		janitor := newAuthorityJanitor(t, now, nil, []*apiv1alpha2.Sandbox{diagnosticOnly})
		decision, err := janitor.cleanupDecision(context.Background(), resource)
		require.NoError(t, err)
		require.False(t, decision.Eligible)
		require.Equal(t, "AssignmentStillAuthoritative", decision.Reason)
	})

	t.Run("AutoRecreate advanced the assignment fence", func(t *testing.T) {
		advanced := running.DeepCopy()
		advanced.Status.Placement.Attempt = 2
		advanced.Status.Runtime.Generation = 2
		janitor := newAuthorityJanitor(t, now, nil, []*apiv1alpha2.Sandbox{advanced})
		decision, err := janitor.cleanupDecision(context.Background(), resource)
		require.NoError(t, err)
		require.True(t, decision.Eligible)
		require.Equal(t, "ResourceFenceSuperseded", decision.Reason)
	})

	t.Run("Sandbox CRD disappeared", func(t *testing.T) {
		janitor := newAuthorityJanitor(t, now, nil, nil)
		decision, err := janitor.cleanupDecision(context.Background(), resource)
		require.NoError(t, err)
		require.True(t, decision.Eligible)
		require.Equal(t, "SandboxIdentityMissing", decision.Reason)
	})
}

func TestCleanupDecisionTreatsSameNameReplacementAsDifferentPod(t *testing.T) {
	now := time.Now()
	replacement := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "fastlet-a", Namespace: "default", UID: types.UID("pod-b")}}
	janitor := newAuthorityJanitor(t, now, []*corev1.Pod{replacement}, nil)
	decision, err := janitor.cleanupDecision(context.Background(), ResourceIdentity{
		Backend: BackendLinuxNetwork, ResourceID: "pod-a/slot-a", CreatedAt: now.Add(-time.Hour),
		FastletPodUID: "pod-a", FastletPodName: "fastlet-a", FastletPodNamespace: "default",
	})
	require.NoError(t, err)
	require.True(t, decision.Eligible)
	require.Equal(t, "UnboundResourceFromLostPod", decision.Reason)
}

func TestCleanupDecisionHonorsGraceAndFailsClosed(t *testing.T) {
	now := time.Now()
	resource := ResourceIdentity{Backend: BackendContainerd, ResourceID: "container-a", FastletPodUID: "pod-a", CreatedAt: now.Add(-time.Second)}
	janitor := newAuthorityJanitor(t, now, nil, nil)
	decision, err := janitor.cleanupDecision(context.Background(), resource)
	require.NoError(t, err)
	require.False(t, decision.Eligible)
	require.Equal(t, "OrphanGracePeriod", decision.Reason)

	resource.CreatedAt = now.Add(-time.Hour)
	janitor.kubeClient = nil
	decision, err = janitor.cleanupDecision(context.Background(), resource)
	require.Error(t, err)
	require.False(t, decision.Eligible)
}

func TestCleanupDecisionFailsClosedOnPodAPIError(t *testing.T) {
	now := time.Now()
	janitor := newAuthorityJanitor(t, now, nil, nil)
	janitor.kubeClient.(*fake.Clientset).PrependReactor("get", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver unavailable")
	})
	decision, err := janitor.cleanupDecision(context.Background(), ResourceIdentity{
		Backend: BackendContainerd, ResourceID: "container-a", FastletPodUID: "pod-a",
		FastletPodName: "fastlet-a", FastletPodNamespace: "default", CreatedAt: now.Add(-time.Hour),
	})
	require.Error(t, err)
	require.False(t, decision.Eligible)
}

func newAuthorityJanitor(t *testing.T, now time.Time, pods []*corev1.Pod, sandboxes []*apiv1alpha2.Sandbox) *Janitor {
	t.Helper()
	podObjects := make([]runtime.Object, 0, len(pods))
	for _, pod := range pods {
		podObjects = append(podObjects, pod)
	}
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	objects := make([]runtime.Object, 0, len(sandboxes))
	for _, sandbox := range sandboxes {
		objects = append(objects, sandbox)
	}
	k8sClient := ctrlfake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(objects...).Build()
	return &Janitor{
		kubeClient: fake.NewSimpleClientset(podObjects...), K8sClient: k8sClient,
		queue:         workqueue.NewNamedRateLimitingQueue(workqueue.DefaultItemBasedRateLimiter(), "janitor-test"),
		OrphanTimeout: 30 * time.Second, Now: func() time.Time { return now },
	}
}

type staticScanBackend struct {
	name      ResourceBackend
	resources []ResourceIdentity
	cleaned   []string
}

func (b *staticScanBackend) Name() ResourceBackend { return b.name }

func (b *staticScanBackend) Scan(context.Context) ([]ResourceIdentity, error) {
	return b.resources, nil
}

func (b *staticScanBackend) Cleanup(_ context.Context, res ResourceIdentity) error {
	b.cleaned = append(b.cleaned, res.ResourceID)
	return nil
}

func TestScanDeduplicatesFastletPodGetsPerPassAndKeepsDoCleanupUncached(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 7, 19, 10, 0, 0, 0, time.UTC)
	livePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "fastlet-a", Namespace: "default", UID: types.UID("pod-live")},
	}
	j := newAuthorityJanitor(t, now, []*corev1.Pod{livePod}, nil)
	defer j.queue.ShutDown()

	var podGets, podLists atomic.Int32
	fakeKube := j.kubeClient.(*fake.Clientset)
	fakeKube.PrependReactor("get", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
		podGets.Add(1)
		return false, nil, nil
	})
	fakeKube.PrependReactor("list", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
		podLists.Add(1)
		return false, nil, nil
	})

	const slotsPerPod = 1000
	netResources := make([]ResourceIdentity, 0, slotsPerPod*2)
	for i := 0; i < slotsPerPod; i++ {
		netResources = append(netResources,
			ResourceIdentity{
				Backend:             BackendLinuxNetwork,
				ResourceID:          fmt.Sprintf("pod-live/slot-%04d", i),
				FastletPodUID:       "pod-live",
				FastletPodName:      "fastlet-a",
				FastletPodNamespace: "default",
				CreatedAt:           now.Add(-time.Hour),
			},
			ResourceIdentity{
				Backend:             BackendLinuxNetwork,
				ResourceID:          fmt.Sprintf("pod-old/slot-%04d", i),
				FastletPodUID:       "pod-old",
				FastletPodName:      "fastlet-a",
				FastletPodNamespace: "default",
				CreatedAt:           now.Add(-time.Hour),
			},
		)
	}
	netBackend := &staticScanBackend{name: BackendLinuxNetwork, resources: netResources}
	ociBackend := &staticScanBackend{
		name: BackendOCI,
		resources: []ResourceIdentity{{
			Backend:       BackendOCI,
			ResourceID:    "sandbox/pod-live/sb-1",
			FastletPodUID: "pod-live",
			CreatedAt:     now.Add(-time.Hour),
		}},
	}
	j.AddBackend(netBackend)
	j.AddBackend(ociBackend)

	// 1,000 live slots + 1,000 replaced-Pod slots under the same Pod name must
	// collapse to 2 Pod GETs (one per distinct (namespace, name, uid)) and 0
	// cluster-wide Pod LISTs for the UID-only OCI resource of pod-live.
	j.Scan(ctx)
	require.Equal(t, int32(2), podGets.Load())
	require.Equal(t, int32(0), podLists.Load())
	require.Equal(t, slotsPerPod, j.queue.Len())

	// A second Scan pass starts with a fresh per-pass cache rather than reusing
	// stale Pod state across intervals.
	j.Scan(ctx)
	require.Equal(t, int32(4), podGets.Load())

	// Drain two queued items through doCleanup and verify pre-delete revalidation
	// remains strictly uncached (1 fresh Pod GET per doCleanup call).
	for i := 0; i < 2; i++ {
		item, shutdown := j.queue.Get()
		require.False(t, shutdown)
		task := item.(CleanupTask)
		require.NoError(t, j.doCleanup(ctx, task))
		j.queue.Forget(item)
		j.queue.Done(item)
	}
	require.Equal(t, int32(6), podGets.Load())
	require.Len(t, netBackend.cleaned, 2)
}

func TestScanDoesNotGeneralizeNegativePodGetToUnattributedUID(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 7, 19, 10, 0, 0, 0, time.UTC)
	livePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "fastlet-a", Namespace: "real-ns", UID: types.UID("pod-live")},
	}
	j := newAuthorityJanitor(t, now, []*corev1.Pod{livePod}, nil)
	defer j.queue.ShutDown()

	var podGets, podLists atomic.Int32
	fakeKube := j.kubeClient.(*fake.Clientset)
	fakeKube.PrependReactor("get", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
		podGets.Add(1)
		return false, nil, nil
	})
	fakeKube.PrependReactor("list", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
		podLists.Add(1)
		return false, nil, nil
	})

	// First resource carries a wrong namespace (GET 404), second resource is
	// UID-only (OCIBackend). The negative GET at wrong-ns/fastlet-a must not
	// skip the UID-only LIST check or authorize cleanup of pod-live's OCI state.
	j.AddBackend(&staticScanBackend{
		name: BackendLinuxNetwork,
		resources: []ResourceIdentity{{
			Backend:             BackendLinuxNetwork,
			ResourceID:          "pod-live/slot-bad-ns",
			FastletPodUID:       "pod-live",
			FastletPodName:      "fastlet-a",
			FastletPodNamespace: "wrong-ns",
			CreatedAt:           now.Add(-time.Hour),
		}},
	})
	j.AddBackend(&staticScanBackend{
		name: BackendOCI,
		resources: []ResourceIdentity{
			{Backend: BackendOCI, ResourceID: "sandbox/pod-live/sb-1", FastletPodUID: "pod-live", CreatedAt: now.Add(-time.Hour)},
			{Backend: BackendOCI, ResourceID: "sandbox/pod-live/sb-2", FastletPodUID: "pod-live", CreatedAt: now.Add(-time.Hour)},
		},
	})

	j.Scan(ctx)
	require.Equal(t, int32(1), podGets.Load())
	require.Equal(t, int32(1), podLists.Load())
	require.Equal(t, 1, j.queue.Len())
}

func TestScanDoesNotCacheTransientPodGetErrors(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 7, 19, 10, 0, 0, 0, time.UTC)
	livePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "fastlet-a", Namespace: "default", UID: types.UID("pod-live")},
	}
	j := newAuthorityJanitor(t, now, []*corev1.Pod{livePod}, nil)
	defer j.queue.ShutDown()

	var podGets atomic.Int32
	j.kubeClient.(*fake.Clientset).PrependReactor("get", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
		if podGets.Add(1) == 1 {
			return true, nil, errors.New("transient connection reset")
		}
		return false, nil, nil
	})

	j.AddBackend(&staticScanBackend{
		name: BackendLinuxNetwork,
		resources: []ResourceIdentity{
			{Backend: BackendLinuxNetwork, ResourceID: "pod-live/slot-1", FastletPodUID: "pod-live", FastletPodName: "fastlet-a", FastletPodNamespace: "default", CreatedAt: now.Add(-time.Hour)},
			{Backend: BackendLinuxNetwork, ResourceID: "pod-live/slot-2", FastletPodUID: "pod-live", FastletPodName: "fastlet-a", FastletPodNamespace: "default", CreatedAt: now.Add(-time.Hour)},
			{Backend: BackendLinuxNetwork, ResourceID: "pod-live/slot-3", FastletPodUID: "pod-live", FastletPodName: "fastlet-a", FastletPodNamespace: "default", CreatedAt: now.Add(-time.Hour)},
		},
	})

	j.Scan(ctx)
	require.Equal(t, int32(2), podGets.Load(), "slot-2 should retry after slot-1 error and slot-3 should reuse slot-2 success")
	require.Equal(t, 0, j.queue.Len())
}

type countingScanBackend struct {
	calls atomic.Int32
}

func (*countingScanBackend) Name() ResourceBackend { return BackendLinuxNetwork }

func (c *countingScanBackend) Scan(context.Context) ([]ResourceIdentity, error) {
	c.calls.Add(1)
	return nil, nil
}

func (*countingScanBackend) Cleanup(context.Context, ResourceIdentity) error { return nil }

func TestJanitorRunFastletPodDeletionTriggersImmediateAndGraceRetryScans(t *testing.T) {
	fastletPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "fastlet-a",
			Namespace: "default",
			UID:       types.UID("pod-a"),
			Labels:    map[string]string{"fast-sandbox.io/pool": "pool-a"},
		},
		Spec: corev1.PodSpec{NodeName: "node-a"},
	}
	unrelatedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "other-pod",
			Namespace: "default",
			UID:       types.UID("pod-other"),
		},
		Spec: corev1.PodSpec{NodeName: "node-a"},
	}

	kubeClient := fake.NewSimpleClientset(fastletPod, unrelatedPod)
	backend := &countingScanBackend{}
	j := NewJanitor(kubeClient, nil, "node-a")
	j.AddBackend(backend)
	j.ScanInterval = time.Hour
	j.OrphanTimeout = 20 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- j.Run(ctx) }()

	// Wait for the initial startup scan.
	require.Eventually(t, func() bool {
		return backend.calls.Load() == 1
	}, 2*time.Second, 5*time.Millisecond)

	// Deleting a non-Fastlet Pod must not trigger node-resource scans.
	require.NoError(t, kubeClient.CoreV1().Pods("default").Delete(ctx, "other-pod", metav1.DeleteOptions{}))
	time.Sleep(40 * time.Millisecond)
	require.Equal(t, int32(1), backend.calls.Load())

	// Deleting a Fastlet Pod must trigger both the immediate scan and the
	// post-OrphanTimeout retry scan without waiting for ScanInterval.
	require.NoError(t, kubeClient.CoreV1().Pods("default").Delete(ctx, "fastlet-a", metav1.DeleteOptions{}))
	require.Eventually(t, func() bool {
		return backend.calls.Load() >= 3
	}, 2*time.Second, 5*time.Millisecond)

	cancel()
	select {
	case err := <-runDone:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Janitor.Run to exit")
	}
}

func TestExactFastletPodExistsScopesFallbackListToNodeName(t *testing.T) {
	now := time.Date(2026, 7, 19, 10, 0, 0, 0, time.UTC)
	j := newAuthorityJanitor(t, now, nil, nil)
	defer j.queue.ShutDown()
	j.nodeName = "worker-node-7"

	var gotFieldSelector string
	j.kubeClient.(*fake.Clientset).PrependReactor("list", "pods", func(action clienttesting.Action) (bool, runtime.Object, error) {
		if listAction, ok := action.(clienttesting.ListAction); ok {
			gotFieldSelector = listAction.GetListRestrictions().Fields.String()
		}
		return false, nil, nil
	})

	exists, err := j.exactFastletPodExists(context.Background(), ResourceIdentity{
		Backend:       BackendOCI,
		ResourceID:    "sandbox/pod-missing/sb-1",
		FastletPodUID: "pod-missing",
		CreatedAt:     now.Add(-time.Hour),
	})
	require.NoError(t, err)
	require.False(t, exists)
	require.Equal(t, "spec.nodeName=worker-node-7", gotFieldSelector)
}
