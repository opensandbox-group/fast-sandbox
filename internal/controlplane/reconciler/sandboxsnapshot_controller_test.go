package reconciler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"oras.land/oras-go/v2/registry/remote/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	orchestration "fast-sandbox/internal/controlplane/orchestrator"
	"fast-sandbox/internal/controlplane/placement"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/observability/observabilitytest"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
)

type snapshotHarness struct {
	reconciler *SandboxSnapshotReconciler
	fastlet    *controllerFastlet
	k8sClient  client.Client
}

func newSnapshotReconcilerHarness(t *testing.T) (*snapshotHarness, *apiv1alpha2.SandboxSnapshot) {
	t.Helper()
	snapshot := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-a", Namespace: "default", UID: types.UID("snapshot-uid-a")},
		Spec: apiv1alpha2.SandboxSnapshotSpec{
			SandboxRef:   apiv1alpha2.SandboxRef{Name: "sandbox-a", Namespace: "default", UID: "sandbox-uid-a"},
			TemplateName: "app-v2",
		},
	}
	return newSnapshotReconcilerHarnessWith(t, snapshot)
}

func newSnapshotReconcilerHarnessWith(t *testing.T, snapshot *apiv1alpha2.SandboxSnapshot) (*snapshotHarness, *apiv1alpha2.SandboxSnapshot) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	sandbox := snapshotTargetSandbox(t)
	pool := &apiv1alpha2.SandboxPool{ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "default"}}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&apiv1alpha2.Sandbox{}, &apiv1alpha2.SandboxSnapshot{}).
		WithObjects(pool, sandbox, snapshot).Build()
	candidate := placement.FastletInfo{
		ID: "fastlet-a", PodName: "fastlet-a", PodUID: "pod-a", PodIP: "10.0.0.1", NodeName: "node-a",
		RuntimeName: apiv1alpha2.RuntimeContainer, RuntimeProfileHash: "runtime-hash",
		ResourceProfileHash: "resource-hash", InfraRevision: "infra-hash", InfraReady: true,
	}
	registry := &controllerRegistry{
		candidates: []placement.FastletInfo{candidate},
		fastlets:   map[placement.FastletID]placement.FastletInfo{"fastlet-a": candidate},
	}
	fastlet := &controllerFastlet{runtimes: make(map[string]string)}
	orchestrator := &orchestration.Orchestrator{Client: k8sClient, Registry: registry, FastletClient: fastlet}
	reconciler := &SandboxSnapshotReconciler{Client: k8sClient, Scheme: scheme, Orchestrator: orchestrator}
	return &snapshotHarness{reconciler: reconciler, fastlet: fastlet, k8sClient: k8sClient}, snapshot
}

// agedSnapshotCopy returns the harness snapshot seeded with the given
// creation age and admitted state.
func agedSnapshot(admitted bool, age time.Duration) *apiv1alpha2.SandboxSnapshot {
	snapshot := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name: "snap-a", Namespace: "default", UID: types.UID("snapshot-uid-a"),
			CreationTimestamp: metav1.NewTime(time.Now().Add(-age)),
		},
		Spec: apiv1alpha2.SandboxSnapshotSpec{
			SandboxRef:   apiv1alpha2.SandboxRef{Name: "sandbox-a", Namespace: "default", UID: "sandbox-uid-a"},
			TemplateName: "app-v2",
		},
	}
	if admitted {
		snapshot.Status.SnapshotID = "snap-known"
		snapshot.Status.Phase = apiv1alpha2.SandboxSnapshotPhaseCreating
	}
	return snapshot
}

func TestSnapshotPendingDeadlineFailsUnadmittedFence(t *testing.T) {
	harness, _ := newSnapshotReconcilerHarnessWith(t, agedSnapshot(false, 11*time.Minute))
	harness.reconciler.Now = func() time.Time { return time.Now() }

	// Target Sandbox stays not-Ready: without the deadline this would retry
	// forever and hold the reentrancy fence indefinitely.
	var sandbox apiv1alpha2.Sandbox
	require.NoError(t, harness.reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sandbox-a"}, &sandbox))
	sandbox.Status.Runtime.State = apiv1alpha2.RuntimeCreating
	require.NoError(t, harness.reconciler.Status().Update(context.Background(), &sandbox))

	_, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	_, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	current := getSnapshot(t, harness, "snap-a")
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseFailed, current.Status.Phase)
	require.Equal(t, "SnapshotDeadlineExceeded", snapshotCompletedCondition(t, current).Reason)
	require.NotNil(t, current.Status.CompletedAt, "the fence is released with a terminal phase")
}

func TestSnapshotActiveDeadlineFailsLostAdmittedTask(t *testing.T) {
	harness, _ := newSnapshotReconcilerHarnessWith(t, agedSnapshot(true, 46*time.Minute))
	harness.reconciler.Now = func() time.Time { return time.Now() }
	harness.fastlet.mu.Lock()
	harness.fastlet.snapshotInspectPhase = fastletapi.SnapshotPhaseCreating
	harness.fastlet.mu.Unlock()

	_, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	_, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	current := getSnapshot(t, harness, "snap-a")
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseFailed, current.Status.Phase)
	require.Equal(t, "SnapshotDeadlineExceeded", snapshotCompletedCondition(t, current).Reason)
}

func TestSnapshotDeadlineDoesNotTerminateFreshSnapshots(t *testing.T) {
	harness, _ := newSnapshotReconcilerHarnessWith(t, agedSnapshot(true, time.Minute))
	harness.reconciler.Now = func() time.Time { return time.Now() }

	_, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	_, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	current := getSnapshot(t, harness, "snap-a")
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseSucceeded, current.Status.Phase)
}

func TestSnapshotDeletionUnwedgesPastDeadline(t *testing.T) {
	harness, _ := newSnapshotReconcilerHarnessWith(t, agedSnapshot(true, 46*time.Minute))
	harness.reconciler.Now = func() time.Time { return time.Now() }
	harness.fastlet.mu.Lock()
	harness.fastlet.snapshotInspectPhase = fastletapi.SnapshotPhaseCreating
	harness.fastlet.mu.Unlock()

	_, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	require.NoError(t, harness.k8sClient.Delete(context.Background(), &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-a", Namespace: "default", UID: types.UID("snapshot-uid-a")},
	}))

	result, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	require.Zero(t, result.Requeue, "delegation past the deadline must not wait forever")
	var current apiv1alpha2.SandboxSnapshot
	require.Error(t, harness.reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "snap-a"}, &current),
		"finalizer removal lets the wedged object disappear")
}

func snapshotTargetSandbox(t *testing.T) *apiv1alpha2.Sandbox {
	t.Helper()
	sandbox := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sandbox-a", Namespace: "default", UID: types.UID("sandbox-uid-a")},
		Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a"},
	}
	envelope := assignment.AssignmentEnvelope{
		Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-a", FastletPodUID: "pod-a", NodeName: "node-a",
		Attempt: 1, InstanceGeneration: 1, RouteGeneration: 1, RuntimeInstanceID: "runtime-a",
		RuntimeProfileHash: "runtime-hash", ResourceProfileHash: "resource-hash", InfraRevision: "infra-hash",
	}
	require.NoError(t, assignment.SetAssignmentAnnotation(sandbox, envelope))
	sandbox.Status = apiv1alpha2.SandboxStatus{
		Placement: apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1},
		Runtime:   apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimeReady, Generation: 1},
		DataPlane: apiv1alpha2.DataPlaneStatus{State: apiv1alpha2.DataPlaneReady, RouteGeneration: 1},
	}
	return sandbox
}

func snapshotRequestFor(name string) ctrl.Request {
	return ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: name}}
}

func getSnapshot(t *testing.T, harness *snapshotHarness, name string) *apiv1alpha2.SandboxSnapshot {
	t.Helper()
	var current apiv1alpha2.SandboxSnapshot
	require.NoError(t, harness.reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: name}, &current))
	return &current
}

func snapshotCompletedCondition(t *testing.T, snapshot *apiv1alpha2.SandboxSnapshot) *metav1.Condition {
	t.Helper()
	for index := range snapshot.Status.Conditions {
		if snapshot.Status.Conditions[index].Type == apiv1alpha2.SandboxSnapshotConditionCompleted {
			return &snapshot.Status.Conditions[index]
		}
	}
	t.Fatalf("Completed condition is missing")
	return nil
}

func TestSnapshotReconcileAddsFinalizerThenConverges(t *testing.T) {
	harness, _ := newSnapshotReconcilerHarness(t)

	result, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	require.True(t, result.Requeue)
	first := getSnapshot(t, harness, "snap-a")
	require.Contains(t, first.Finalizers, SandboxSnapshotFinalizerName)

	result, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	require.Equal(t, SnapshotObservationPollInterval, result.RequeueAfter)
	second := getSnapshot(t, harness, "snap-a")
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseCreating, second.Status.Phase)
	require.Equal(t, "fastlet-a", second.Status.FastletName)
	require.NotEmpty(t, second.Status.SnapshotID)

	result, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	require.Zero(t, result.Requeue, "terminal snapshots stop reconciling")
	final := getSnapshot(t, harness, "snap-a")
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseSucceeded, final.Status.Phase)
	require.Equal(t, "s3://bucket/publish/abc123/manifest.json", final.Status.ManifestRef)
	require.Equal(t, int64(42), final.Status.SizeBytes)
	require.Equal(t, types.UID("sandbox-uid-a"), final.Status.SandboxUID)
	require.NotNil(t, final.Status.CompletedAt)
	require.Equal(t, metav1.ConditionTrue, snapshotCompletedCondition(t, final).Status)
}

func TestSnapshotReconcileFailsWhenTargetMissing(t *testing.T) {
	harness, _ := newSnapshotReconcilerHarness(t)
	require.NoError(t, harness.k8sClient.Delete(context.Background(), snapshotTargetSandbox(t)))

	_, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	_, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	current := getSnapshot(t, harness, "snap-a")
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseFailed, current.Status.Phase)
	require.Equal(t, "SandboxNotFound", snapshotCompletedCondition(t, current).Reason)
}

func TestSnapshotReconcileDeterministicRejectionFails(t *testing.T) {
	harness, _ := newSnapshotReconcilerHarness(t)
	harness.fastlet.mu.Lock()
	harness.fastlet.snapshotCreateErr = &fastletapi.FastletError{Code: fastletapi.ErrorSnapshotInProgress, Message: "busy"}
	harness.fastlet.mu.Unlock()

	_, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	_, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	current := getSnapshot(t, harness, "snap-a")
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseFailed, current.Status.Phase)
	require.Equal(t, "SnapshotInProgress", snapshotCompletedCondition(t, current).Reason)
}

func TestSnapshotReconcileDrainingIsTransientNotFailed(t *testing.T) {
	harness, _ := newSnapshotReconcilerHarness(t)
	harness.fastlet.mu.Lock()
	harness.fastlet.snapshotCreateErr = &fastletapi.FastletError{Code: fastletapi.ErrorDraining, Message: "rollout in progress"}
	harness.fastlet.mu.Unlock()

	_, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	result, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	require.Equal(t, SnapshotRetryInterval, result.RequeueAfter, "draining keeps the intent Pending")
	current := getSnapshot(t, harness, "snap-a")
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhasePending, current.Status.Phase)
	for _, condition := range current.Status.Conditions {
		require.NotEqual(t, apiv1alpha2.SandboxSnapshotConditionCompleted, condition.Type,
			"a transient drain must not terminate the one-shot snapshot")
	}
}

func TestSnapshotFailedReasonFlowsToCondition(t *testing.T) {
	// The fastlet observation is a pure projection: a Failed task carrying a
	// stable reason must surface it verbatim in the Completed condition.
	status := &apiv1alpha2.SandboxSnapshotStatus{}
	orchestration.ProjectSnapshotStatus(status, "", &fastletapi.SnapshotStatus{
		Phase: fastletapi.SnapshotPhaseFailed, Reason: "InsufficientStorage",
		Message: "staging needs X bytes, Y free",
	})
	condition := status.Conditions[len(status.Conditions)-1]
	require.Equal(t, "InsufficientStorage", condition.Reason)
	require.Equal(t, metav1.ConditionFalse, condition.Status)
}

func TestSnapshotReconcileLostTaskFails(t *testing.T) {
	harness, _ := newSnapshotReconcilerHarness(t)
	_, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)

	current := getSnapshot(t, harness, "snap-a")
	current.Status.SnapshotID = "snap-known"
	current.Status.Phase = apiv1alpha2.SandboxSnapshotPhaseCreating
	require.NoError(t, harness.reconciler.Status().Update(context.Background(), current))

	harness.fastlet.mu.Lock()
	harness.fastlet.snapshotInspectErr = &fastletapi.FastletError{Code: fastletapi.ErrorNotFound, Message: "gone"}
	harness.fastlet.mu.Unlock()

	_, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	final := getSnapshot(t, harness, "snap-a")
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseFailed, final.Status.Phase)
	require.Equal(t, "SnapshotLost", snapshotCompletedCondition(t, final).Reason)
}

func TestSnapshotDeletionWaitsForRunningDump(t *testing.T) {
	harness, _ := newSnapshotReconcilerHarness(t)
	harness.fastlet.mu.Lock()
	harness.fastlet.snapshotInspectPhase = fastletapi.SnapshotPhaseCreating
	harness.fastlet.mu.Unlock()

	_, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	_, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	require.NoError(t, harness.k8sClient.Delete(context.Background(), &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-a", Namespace: "default", UID: types.UID("snapshot-uid-a")},
	}))

	result, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	require.Equal(t, SnapshotObservationPollInterval, result.RequeueAfter, "deletion waits for the running dump")
	current := getSnapshot(t, harness, "snap-a")
	require.Contains(t, current.Finalizers, SandboxSnapshotFinalizerName)
}

func TestSnapshotDeletionCleansUpAfterTerminal(t *testing.T) {
	harness, _ := newSnapshotReconcilerHarness(t)
	_, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	_, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	require.NoError(t, harness.k8sClient.Delete(context.Background(), &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-a", Namespace: "default", UID: types.UID("snapshot-uid-a")},
	}))

	result, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	require.Zero(t, result.Requeue)

	harness.fastlet.mu.Lock()
	deleteCalls := harness.fastlet.snapshotDeleteCall
	harness.fastlet.mu.Unlock()
	require.Equal(t, 1, deleteCalls, "node-local artifacts are cleaned up best-effort")

	var current apiv1alpha2.SandboxSnapshot
	require.Error(t, harness.reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "snap-a"}, &current),
		"finalizer removal lets the object disappear")
}

func TestSnapshotNotReadyTargetStaysPendingWithRequeue(t *testing.T) {
	harness, _ := newSnapshotReconcilerHarness(t)
	var sandbox apiv1alpha2.Sandbox
	require.NoError(t, harness.reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sandbox-a"}, &sandbox))
	sandbox.Status.Runtime.State = apiv1alpha2.RuntimeCreating
	require.NoError(t, harness.reconciler.Status().Update(context.Background(), &sandbox))

	_, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	result, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	require.Equal(t, SnapshotRetryInterval, result.RequeueAfter, "a not-Ready target backs off without terminating")
	current := getSnapshot(t, harness, "snap-a")
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhasePending, current.Status.Phase)
	require.Contains(t, current.Status.Message, "Creating")
	require.Empty(t, current.Status.SnapshotID, "no trigger happened while the target is not Ready")
}

func TestSnapshotTerminalPhaseIsMonotonic(t *testing.T) {
	harness, _ := newSnapshotReconcilerHarness(t)
	_, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	_, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	_, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseSucceeded, getSnapshot(t, harness, "snap-a").Status.Phase)

	// A stale in-flight observation (fastlet briefly reports Creating again)
	// must not roll the terminal phase back.
	harness.fastlet.mu.Lock()
	harness.fastlet.snapshotInspectPhase = fastletapi.SnapshotPhaseCreating
	harness.fastlet.mu.Unlock()
	result, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	require.Zero(t, result.Requeue)
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseSucceeded, getSnapshot(t, harness, "snap-a").Status.Phase)
}

func TestSnapshotDeletionAfterSuccessWithTargetGone(t *testing.T) {
	harness, _ := newSnapshotReconcilerHarness(t)
	_, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	_, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	_, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	succeeded := getSnapshot(t, harness, "snap-a")
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseSucceeded, succeeded.Status.Phase)

	// The target Sandbox disappears before the object is deleted: the
	// terminal phase must survive the deletion reconcile untouched.
	require.NoError(t, harness.k8sClient.Delete(context.Background(), snapshotTargetSandbox(t)))
	require.NoError(t, harness.k8sClient.Delete(context.Background(), &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-a", Namespace: "default", UID: types.UID("snapshot-uid-a")},
	}))
	result, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	require.Zero(t, result.Requeue, "deletion of a terminal snapshot completes even without a target")
	var current apiv1alpha2.SandboxSnapshot
	require.Error(t, harness.reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "snap-a"}, &current))
}

func TestOCISnapshotDeletionRetriesAndWaitsForPublication(t *testing.T) {
	for _, sourceGone := range []bool{true, false} {
		t.Run(strconv.FormatBool(sourceGone), func(t *testing.T) {
			testOCISnapshotDeletion(t, sourceGone)
		})
	}
}

func testOCISnapshotDeletion(t *testing.T, sourceGone bool) {
	harness, _ := newSnapshotReconcilerHarness(t)
	root := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","annotations":{"io.fast-sandbox.template.id":"snapshot-id"}}`)
	snap := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","annotations":{"io.fast-sandbox.template.id":"snapshot-id"},"layers":[]}`)
	rootSum, snapSum := digest.FromBytes(root).String(), digest.FromBytes(snap).String()
	var mu sync.Mutex
	blocked := true
	objects := map[string][]byte{rootSum: root, snapSum: snap}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		user, password, _ := r.BasicAuth()
		if user != "writer" || password != "secret" {
			w.Header().Set("WWW-Authenticate", `Basic realm="registry"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		name := strings.TrimPrefix(r.URL.Path, "/v2/snapshots/test/manifests/")
		if name == "snapshot-id_rootfs" {
			name = rootSum
		}
		body, ok := objects[name]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Method == http.MethodDelete {
			if blocked {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			delete(objects, name)
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Content-Type", oci.MediaTypeImageManifest)
		w.Header().Set("Docker-Content-Digest", digest.FromBytes(body).String())
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			return
		}
		_, _ = w.Write(body)
	}))
	defer server.Close()
	previous := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = previous }()
	host := strings.TrimPrefix(server.URL, "https://")
	compiled, err := registryconfig.NewCompiled([]registryconfig.Credential{{Host: host, RepositoryPrefix: "snapshots/test", Username: "reader", Password: "read-secret", WriteUsername: "writer", WritePassword: "secret"}})
	require.NoError(t, err)
	payload, err := json.Marshal(compiled)
	require.NoError(t, err)
	require.NoError(t, harness.k8sClient.Create(t.Context(), &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: registrySecretName("pool-a")},
		Data:       map[string][]byte{registryconfig.SecretKey: payload},
	}))
	snapshot := getSnapshot(t, harness, "snap-a")
	snapshot.Finalizers = []string{SandboxSnapshotFinalizerName}
	snapshot.Annotations = map[string]string{assignment.AnnotationSnapshotPoolRef: "pool-a"}
	require.NoError(t, harness.k8sClient.Update(t.Context(), snapshot))
	snapshot.Status = apiv1alpha2.SandboxSnapshotStatus{Phase: apiv1alpha2.SandboxSnapshotPhaseSucceeded, SnapshotID: "snapshot-id", ManifestRef: ocitemplate.Prefix + host + "/snapshots/test@" + snapSum, ArtifactDigest: strings.TrimPrefix(snapSum, "sha256:")}
	require.NoError(t, harness.k8sClient.Status().Update(t.Context(), snapshot))
	if sourceGone {
		require.NoError(t, harness.k8sClient.Delete(t.Context(), snapshotTargetSandbox(t)))
	} else {
		harness.fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{SnapshotID: snapshot.Status.SnapshotID, Phase: fastletapi.SnapshotPhaseSucceeded, ManifestRef: snapshot.Status.ManifestRef, ArtifactDigest: snapshot.Status.ArtifactDigest}
		snapshot.Status.Phase = apiv1alpha2.SandboxSnapshotPhasePublishing
		snapshot.Status.ManifestRef, snapshot.Status.ArtifactDigest = "", ""
		require.NoError(t, harness.k8sClient.Status().Update(t.Context(), snapshot))
	}
	require.NoError(t, harness.k8sClient.Delete(t.Context(), snapshot))
	result, err := harness.reconciler.Reconcile(t.Context(), snapshotRequestFor("snap-a"))
	require.Error(t, err, "registry failure must not turn into a successful deletion")
	require.Equal(t, SnapshotRetryInterval, result.RequeueAfter)
	require.Contains(t, getSnapshot(t, harness, "snap-a").Finalizers, SandboxSnapshotFinalizerName)
	mu.Lock()
	blocked = false
	mu.Unlock()
	_, err = harness.reconciler.Reconcile(t.Context(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	var deleted apiv1alpha2.SandboxSnapshot
	require.True(t, apierrors.IsNotFound(harness.k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "snap-a"}, &deleted)))
	mu.Lock()
	require.Empty(t, objects, "both remote manifests must disappear before the CR")
	mu.Unlock()
}

// A mode-drifted snapshot fails, but its publication already completed: the
// reference must stay on the status so deleting the object still cleans up
// the remote registry instead of orphaning the published pair.
func TestModeDriftedSnapshotDeletionCleansPublishedArtifacts(t *testing.T) {
	harness, _ := newSnapshotReconcilerHarness(t)
	root := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","annotations":{"io.fast-sandbox.template.id":"snapshot-id"}}`)
	snap := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","annotations":{"io.fast-sandbox.template.id":"snapshot-id"},"layers":[]}`)
	rootSum, snapSum := digest.FromBytes(root).String(), digest.FromBytes(snap).String()
	var mu sync.Mutex
	objects := map[string][]byte{rootSum: root, snapSum: snap}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		user, password, _ := r.BasicAuth()
		if user != "writer" || password != "secret" {
			w.Header().Set("WWW-Authenticate", `Basic realm="registry"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		name := strings.TrimPrefix(r.URL.Path, "/v2/snapshots/test/manifests/")
		if name == "snapshot-id_rootfs" {
			name = rootSum
		}
		body, ok := objects[name]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Method == http.MethodDelete {
			delete(objects, name)
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Content-Type", oci.MediaTypeImageManifest)
		w.Header().Set("Docker-Content-Digest", digest.FromBytes(body).String())
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			return
		}
		_, _ = w.Write(body)
	}))
	defer server.Close()
	previous := retry.DefaultClient
	retry.DefaultClient = server.Client()
	defer func() { retry.DefaultClient = previous }()
	host := strings.TrimPrefix(server.URL, "https://")
	compiled, err := registryconfig.NewCompiled([]registryconfig.Credential{{Host: host, RepositoryPrefix: "snapshots/test", Username: "reader", Password: "read-secret", WriteUsername: "writer", WritePassword: "secret"}})
	require.NoError(t, err)
	payload, err := json.Marshal(compiled)
	require.NoError(t, err)
	require.NoError(t, harness.k8sClient.Create(t.Context(), &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: registrySecretName("pool-a")},
		Data:       map[string][]byte{registryconfig.SecretKey: payload},
	}))

	// The drift outcome: terminal Failed with the drift reason, but the
	// artifact facts retained for cleanup ownership.
	snapshot := getSnapshot(t, harness, "snap-a")
	snapshot.Spec.Mode = apiv1alpha2.SandboxSnapshotModeRootfsOnly
	require.NoError(t, harness.k8sClient.Update(t.Context(), snapshot))
	snapshot = getSnapshot(t, harness, "snap-a")
	snapshot.Finalizers = []string{SandboxSnapshotFinalizerName}
	snapshot.Annotations = map[string]string{assignment.AnnotationSnapshotPoolRef: "pool-a"}
	require.NoError(t, harness.k8sClient.Update(t.Context(), snapshot))
	snapshot.Status = apiv1alpha2.SandboxSnapshotStatus{
		Phase: apiv1alpha2.SandboxSnapshotPhaseFailed, Mode: apiv1alpha2.SandboxSnapshotModeFull,
		SnapshotID: "snapshot-id", ManifestRef: ocitemplate.Prefix + host + "/snapshots/test@" + snapSum,
		ArtifactDigest: strings.TrimPrefix(snapSum, "sha256:"),
	}
	snapshot.Status.Conditions = []metav1.Condition{{Type: apiv1alpha2.SandboxSnapshotConditionCompleted, Status: metav1.ConditionFalse, Reason: "SnapshotModeDrift", LastTransitionTime: metav1.Now()}}
	require.NoError(t, harness.k8sClient.Status().Update(t.Context(), snapshot))
	harness.fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{SnapshotID: "snapshot-id", Phase: fastletapi.SnapshotPhaseFailed, Reason: "SnapshotModeDrift"}

	require.NoError(t, harness.k8sClient.Delete(t.Context(), snapshot))
	_, err = harness.reconciler.Reconcile(t.Context(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	var deleted apiv1alpha2.SandboxSnapshot
	require.True(t, apierrors.IsNotFound(harness.k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "snap-a"}, &deleted)),
		"the drifted snapshot object must be removed")
	mu.Lock()
	require.Empty(t, objects, "deleting a mode-drifted snapshot must clean up the published remote artifacts")
	mu.Unlock()
}

func TestDeletePublishedOCISnapshotUsesPlainHTTPFromRegistryConfig(t *testing.T) {
	harness, _ := newSnapshotReconcilerHarness(t)
	rootBody := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","digest":"sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a","size":2},"layers":[],"annotations":{"io.fast-sandbox.template.id":"snapshot-id","io.fast-sandbox.rootfs.base-layers":"0"}}`)
	snapBody := []byte(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.manifest.v1+json","config":{"mediaType":"application/vnd.oci.image.config.v1+json","digest":"sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a","size":2},"layers":[],"annotations":{"io.fast-sandbox.template.id":"snapshot-id","io.fast-sandbox.snapfiles.base-layers":"0"}}`)
	rootSum := digest.FromBytes(rootBody).String()
	snapSum := digest.FromBytes(snapBody).String()
	var mu sync.Mutex
	objects := map[string][]byte{
		"snapshot-id_rootfs": rootBody,
		rootSum:              rootBody,
		snapSum:              snapBody,
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := strings.TrimPrefix(r.URL.Path, "/v2/snapshots/test/manifests/")
		mu.Lock()
		defer mu.Unlock()
		body, ok := objects[name]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Method == http.MethodDelete {
			delete(objects, name)
			if name == rootSum {
				delete(objects, "snapshot-id_rootfs")
			}
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Content-Type", oci.MediaTypeImageManifest)
		w.Header().Set("Docker-Content-Digest", digest.FromBytes(body).String())
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			return
		}
		_, _ = w.Write(body)
	}))
	defer server.Close()
	host := strings.TrimPrefix(server.URL, "http://")
	compiled, err := registryconfig.NewCompiled([]registryconfig.Credential{{Host: host, PlainHTTP: true}})
	require.NoError(t, err)
	payload, err := json.Marshal(compiled)
	require.NoError(t, err)
	require.NoError(t, harness.k8sClient.Create(t.Context(), &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: registrySecretName("pool-a")},
		Data:       map[string][]byte{registryconfig.SecretKey: payload},
	}))

	snapshot := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "default",
			Name:        "snap-http",
			Annotations: map[string]string{assignment.AnnotationSnapshotPoolRef: "pool-a"},
		},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			SnapshotID:     "snapshot-id",
			ManifestRef:    ocitemplate.Prefix + host + "/snapshots/test@" + snapSum,
			ArtifactDigest: strings.TrimPrefix(snapSum, "sha256:"),
		},
	}
	require.NoError(t, harness.reconciler.deletePublishedOCISnapshot(t.Context(), snapshot))
	mu.Lock()
	require.Empty(t, objects)
	mu.Unlock()
}

func TestSnapshotObservePinnedAcrossReassignment(t *testing.T) {
	harness, _ := newSnapshotReconcilerHarness(t)
	_, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	_, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	triggered := getSnapshot(t, harness, "snap-a").Status.Triggered
	require.NotNil(t, triggered)
	require.Equal(t, int64(1), triggered.AssignmentAttempt)
	require.Equal(t, "runtime-a", triggered.RuntimeInstanceID)

	// Reassign the Sandbox to another fastlet with a fresh fence; the
	// observation must keep resolving the pinned placement (attempt 1,
	// fastlet-a) instead of drifting to the new assignment.
	var sandbox apiv1alpha2.Sandbox
	require.NoError(t, harness.reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sandbox-a"}, &sandbox))
	newEnvelope := assignment.AssignmentEnvelope{
		Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-b", FastletPodUID: "pod-b", NodeName: "node-b",
		Attempt: 2, InstanceGeneration: 1, RouteGeneration: 1, RuntimeInstanceID: "runtime-b",
		RuntimeProfileHash: "runtime-hash", ResourceProfileHash: "resource-hash", InfraRevision: "infra-hash",
	}
	require.NoError(t, assignment.SetAssignmentAnnotation(&sandbox, newEnvelope))
	require.NoError(t, harness.reconciler.Update(context.Background(), &sandbox))
	// Keep the status projection consistent with the new annotation
	// (EffectiveAssignment fails closed on a conflict).
	require.NoError(t, harness.reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sandbox-a"}, &sandbox))
	sandbox.Status.Placement = apiv1alpha2.PlacementStatus{FastletName: "fastlet-b", FastletPodUID: "pod-b", Attempt: 2}
	require.NoError(t, harness.reconciler.Status().Update(context.Background(), &sandbox))

	_, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
	require.NoError(t, err)
	harness.fastlet.mu.Lock()
	lastIdentity := harness.fastlet.lastSnapshotInspect
	harness.fastlet.mu.Unlock()
	require.NotNil(t, lastIdentity, "the pinned fastlet was observed despite the reassignment")
	require.Equal(t, int64(1), lastIdentity.Sandbox.AssignmentAttempt, "the observation replays the trigger-time fence")
	require.Equal(t, "runtime-a", lastIdentity.Sandbox.RuntimeInstanceID)
	require.Equal(t, "pod-a", lastIdentity.Sandbox.FastletPodUID)
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseSucceeded, getSnapshot(t, harness, "snap-a").Status.Phase)
}

func TestSnapshotReconcileSuppressesTracing(t *testing.T) {
	spans := observabilitytest.Install(t)
	harness, _ := newSnapshotReconcilerHarness(t)

	// Reconcile 1: finalizer, Reconcile 2: trigger, Reconcile 3: observe -> Succeeded.
	for range 3 {
		_, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
		require.NoError(t, err)
	}
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseSucceeded, getSnapshot(t, harness, "snap-a").Status.Phase)
	require.Empty(t, spans.Ended(), "background SandboxSnapshot reconciles must not emit spans")
}

func TestSnapshotReconcileTriggerContinuesPersistedRequestTrace(t *testing.T) {
	spans := observabilitytest.Install(t)
	// The request arrived with vendor state; the trigger must carry both W3C
	// fields to the Fastlet exactly like the Fast-Path hop would have.
	incoming := httptest.NewRequest("POST", "http://fastpath/fastpath.v2.FastPathService/CreateSandboxSnapshot", nil)
	incoming.Header.Set("Traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	incoming.Header.Set("Tracestate", "vendor=abc")
	requestCtx, request := observability.Start(observability.ExtractHTTP(incoming.Context(), incoming.Header), "grpc.server CreateSandboxSnapshot")
	persisted := observability.TraceFromContext(requestCtx)
	request.End()
	snapshot := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-a", Namespace: "default", UID: types.UID("snapshot-uid-a"),
			Annotations: map[string]string{assignment.AnnotationTraceParent: persisted.Parent, assignment.AnnotationTraceState: persisted.State}},
		Spec: apiv1alpha2.SandboxSnapshotSpec{
			SandboxRef:   apiv1alpha2.SandboxRef{Name: "sandbox-a", Namespace: "default", UID: "sandbox-uid-a"},
			TemplateName: "app-v2",
		},
	}
	harness, _ := newSnapshotReconcilerHarnessWith(t, snapshot)

	// Reconcile 1: finalizer, Reconcile 2: trigger, Reconcile 3: observe -> Succeeded.
	for range 3 {
		_, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-a"))
		require.NoError(t, err)
	}
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseSucceeded, getSnapshot(t, harness, "snap-a").Status.Phase)

	harness.fastlet.mu.Lock()
	trigger := harness.fastlet.snapshotCreateTrace
	harness.fastlet.mu.Unlock()
	require.True(t, trigger.IsSampled(), "the Fastlet trigger must reach the Fastlet sampled, or its whole worker subtree is dropped")
	require.Equal(t, request.SpanContext().TraceID(), trigger.TraceID())
	require.Equal(t, request.SpanContext().SpanID(), trigger.SpanID(), "the trigger nests under the request that created the intent")
	require.Equal(t, "vendor=abc", trigger.TraceState().String(), "the vendor state rides along with the parent")
	ended := spans.Ended()
	require.Len(t, ended, 1, "only this test's own request span may be recorded; the reconcile and its observe polls stay under WithoutTracing")
	require.Equal(t, "grpc.server CreateSandboxSnapshot", ended[0].Name())
}

type recordingFieldIndexer struct {
	mu      sync.Mutex
	calls   int
	field   string
	extract client.IndexerFunc
}

func (f *recordingFieldIndexer) IndexField(_ context.Context, _ client.Object, field string, extract client.IndexerFunc) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.field = field
	f.extract = extract
	return nil
}

func TestSnapshotManifestRefIndexRegistrationAndQuery(t *testing.T) {
	indexer := &recordingFieldIndexer{}
	require.NoError(t, IndexSnapshotManifestRef(context.Background(), indexer))
	require.Equal(t, 1, indexer.calls)
	require.Equal(t, SnapshotManifestRefIndex, indexer.field)
	require.Nil(t, indexer.extract(&apiv1alpha2.SandboxSnapshot{}))

	digestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + strings.Repeat("a", 64)
	snapMatch := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-match", Namespace: "default"},
		Status:     apiv1alpha2.SandboxSnapshotStatus{ManifestRef: digestRef, Phase: apiv1alpha2.SandboxSnapshotPhasePublishing, LocalConsumable: true},
	}
	snapOtherNS := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-other-ns", Namespace: "other"},
		Status:     apiv1alpha2.SandboxSnapshotStatus{ManifestRef: digestRef, Phase: apiv1alpha2.SandboxSnapshotPhasePublishing, LocalConsumable: true},
	}
	snapEmpty := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-empty", Namespace: "default"},
		Status:     apiv1alpha2.SandboxSnapshotStatus{Phase: apiv1alpha2.SandboxSnapshotPhaseCreating},
	}
	require.Equal(t, []string{digestRef}, indexer.extract(snapMatch))

	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	indexedClient := fake.NewClientBuilder().WithScheme(scheme).
		WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotManifestRefIndex, SnapshotManifestRefIndexValues).
		WithObjects(snapMatch, snapOtherNS, snapEmpty).
		Build()

	var list apiv1alpha2.SandboxSnapshotList
	require.NoError(t, indexedClient.List(context.Background(), &list,
		client.InNamespace("default"),
		client.MatchingFields{SnapshotManifestRefIndex: digestRef},
	))
	require.Len(t, list.Items, 1)
	require.Equal(t, "snap-match", list.Items[0].Name)
}

func TestSnapshotTemplateNameIndexRegistrationAndQuery(t *testing.T) {
	indexer := &recordingFieldIndexer{}
	require.NoError(t, IndexSnapshotTemplateName(context.Background(), indexer))
	require.Equal(t, 1, indexer.calls)
	require.Equal(t, SnapshotTemplateNameIndex, indexer.field)
	require.Nil(t, indexer.extract(&apiv1alpha2.SandboxSnapshot{}))

	snapMatch := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-tpl-match", Namespace: "default"},
		Spec:       apiv1alpha2.SandboxSnapshotSpec{TemplateName: "team/app:v1"},
	}
	snapOtherNS := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-tpl-other-ns", Namespace: "other"},
		Spec:       apiv1alpha2.SandboxSnapshotSpec{TemplateName: "team/app:v1"},
	}
	snapEmpty := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-tpl-empty", Namespace: "default"},
	}
	require.Equal(t, []string{"team/app:v1"}, indexer.extract(snapMatch))

	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	indexedClient := fake.NewClientBuilder().WithScheme(scheme).
		WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotTemplateNameIndex, SnapshotTemplateNameIndexValues).
		WithObjects(snapMatch, snapOtherNS, snapEmpty).
		Build()

	var list apiv1alpha2.SandboxSnapshotList
	require.NoError(t, indexedClient.List(context.Background(), &list,
		client.InNamespace("default"),
		client.MatchingFields{SnapshotTemplateNameIndex: "team/app:v1"},
	))
	require.Len(t, list.Items, 1)
	require.Equal(t, "snap-tpl-match", list.Items[0].Name)
}

func TestSnapshotReconcilePublishingProjectsLocalConsumableAndMetadata(t *testing.T) {
	digest := strings.Repeat("b", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
	snapshot := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-pub", Namespace: "default", UID: types.UID("snapshot-uid-pub")},
		Spec: apiv1alpha2.SandboxSnapshotSpec{
			SandboxRef: apiv1alpha2.SandboxRef{Name: "sandbox-a", Namespace: "default", UID: "sandbox-uid-a"},
			Mode:       apiv1alpha2.SandboxSnapshotModeRootfsOnly,
		},
	}
	harness, _ := newSnapshotReconcilerHarnessWith(t, snapshot)
	// Seed OCI sandbox image and rootfs-only capability on fastlet-a.
	var sandbox apiv1alpha2.Sandbox
	require.NoError(t, harness.k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sandbox-a"}, &sandbox))
	sandbox.Spec.Image = ocitemplate.Prefix + "r.example/ns/repo:base"
	require.NoError(t, harness.k8sClient.Update(context.Background(), &sandbox))

	registry := harness.reconciler.Orchestrator.Registry.(*controllerRegistry)
	candidate := registry.fastlets["fastlet-a"]
	candidate.Capabilities = []string{fastletapi.CapabilityRootfsOnlySnapshots}
	candidate.LastHeartbeat = time.Now()
	registry.fastlets["fastlet-a"] = candidate
	registry.candidates[0] = candidate

	harness.fastlet.mu.Lock()
	harness.fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
		SnapshotID:      "snap-snapshot-uid-pub",
		Mode:            fastletapi.SnapshotModeRootfsOnly,
		Phase:           fastletapi.SnapshotPhasePublishing,
		ManifestRef:     manifestRef,
		ArtifactDigest:  digest,
		SizeBytes:       12345,
		LocalConsumable: true,
		ResourceLimits:  &fastletapi.SandboxResourceVector{CPU: "500m", Memory: "1Gi"},
	}
	harness.fastlet.mu.Unlock()

	// Reconcile 1: finalizer. Reconcile 2: trigger (Creating).
	_, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-pub"))
	require.NoError(t, err)
	_, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-pub"))
	require.NoError(t, err)

	// Reconcile 3: observe Publishing with LocalConsumable=true.
	result, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-pub"))
	require.NoError(t, err)
	require.Equal(t, SnapshotObservationPollInterval, result.RequeueAfter)

	publishing := getSnapshot(t, harness, "snap-pub")
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhasePublishing, publishing.Status.Phase)
	require.True(t, publishing.Status.LocalConsumable)
	require.Equal(t, manifestRef, publishing.Status.ManifestRef)
	require.Equal(t, digest, publishing.Status.ArtifactDigest)
	require.Equal(t, int64(12345), publishing.Status.SizeBytes)
	require.Equal(t, apiv1alpha2.SandboxSnapshotModeRootfsOnly, publishing.Status.Mode)
	require.NotNil(t, publishing.Status.ResourceLimits)
	require.Equal(t, "500m", publishing.Status.ResourceLimits.CPU)
	require.Equal(t, "1Gi", publishing.Status.ResourceLimits.Memory)
	require.NotNil(t, publishing.Status.Triggered)
	require.Equal(t, "fastlet-a", publishing.Status.Triggered.FastletName)
	require.Equal(t, "pod-a", publishing.Status.Triggered.FastletPodUID)

	// Reconcile 4: remote push completes -> Succeeded with identical identity.
	harness.fastlet.mu.Lock()
	harness.fastlet.snapshotInspectStatus.Phase = fastletapi.SnapshotPhaseSucceeded
	harness.fastlet.mu.Unlock()
	result, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-pub"))
	require.NoError(t, err)
	require.Zero(t, result.RequeueAfter)
	succeeded := getSnapshot(t, harness, "snap-pub")
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseSucceeded, succeeded.Status.Phase)
	require.Equal(t, manifestRef, succeeded.Status.ManifestRef)
	require.Equal(t, digest, succeeded.Status.ArtifactDigest)
	require.NotNil(t, succeeded.Status.ResourceLimits)
}

func TestSnapshotReconcilePublishingConvergesWhenSourceSandboxFailsOrIsDeleted(t *testing.T) {
	for _, tc := range []struct {
		name         string
		mutateSource func(t *testing.T, harness *snapshotHarness)
	}{
		{
			name: "source-sandbox-failed-after-same-pod-restart",
			mutateSource: func(t *testing.T, harness *snapshotHarness) {
				var current apiv1alpha2.Sandbox
				require.NoError(t, harness.k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sandbox-a"}, &current))
				current.Status.Runtime.State = apiv1alpha2.RuntimeFailed
				current.Status.Runtime.Message = "runtime exited unexpectedly"
				require.NoError(t, harness.k8sClient.Status().Update(context.Background(), &current))
			},
		},
		{
			name: "source-sandbox-deleted-while-publishing",
			mutateSource: func(t *testing.T, harness *snapshotHarness) {
				require.NoError(t, harness.k8sClient.Delete(context.Background(), snapshotTargetSandbox(t)))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			digest := strings.Repeat("c", 64)
			manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
			snapshot := &apiv1alpha2.SandboxSnapshot{
				ObjectMeta: metav1.ObjectMeta{
					Name: "snap-detached", Namespace: "default", UID: "snapshot-uid-detached",
					Annotations: map[string]string{
						assignment.AnnotationRequestID: "req-detached",
					},
				},
				Spec: apiv1alpha2.SandboxSnapshotSpec{
					SandboxRef: apiv1alpha2.SandboxRef{Name: "sandbox-a", Namespace: "default", UID: "sandbox-uid-a"},
					Mode:       apiv1alpha2.SandboxSnapshotModeFull,
				},
			}
			harness, _ := newSnapshotReconcilerHarnessWith(t, snapshot)
			harness.fastlet.mu.Lock()
			harness.fastlet.snapshotCreateStatus = &fastletapi.SnapshotStatus{
				SnapshotID:      "snap-id-detached",
				Mode:            fastletapi.SnapshotModeFull,
				Phase:           fastletapi.SnapshotPhasePublishing,
				LocalConsumable: true,
				ManifestRef:     manifestRef,
				ArtifactDigest:  digest,
				SizeBytes:       4096,
			}
			harness.fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
				SnapshotID:      "snap-id-detached",
				Mode:            fastletapi.SnapshotModeFull,
				Phase:           fastletapi.SnapshotPhasePublishing,
				LocalConsumable: true,
				ManifestRef:     manifestRef,
				ArtifactDigest:  digest,
				SizeBytes:       4096,
			}
			harness.fastlet.mu.Unlock()

			// Finalizer + trigger into detached Publishing with status.triggered pinned.
			_, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-detached"))
			require.NoError(t, err)
			_, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-detached"))
			require.NoError(t, err)

			publishing := getSnapshot(t, harness, "snap-detached")
			require.Equal(t, apiv1alpha2.SandboxSnapshotPhasePublishing, publishing.Status.Phase)
			require.NotNil(t, publishing.Status.Triggered)

			// Source Sandbox becomes Failed (same-Pod crash) or is deleted while upload is still in flight.
			tc.mutateSource(t, harness)

			// While Fastlet is still recovering (ErrorRuntimeUnavailable), stay in Publishing and retry.
			harness.fastlet.mu.Lock()
			harness.fastlet.snapshotInspectErr = &fastletapi.FastletError{Code: fastletapi.ErrorRuntimeUnavailable, Message: "recovering", Retryable: true}
			harness.fastlet.mu.Unlock()
			res, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-detached"))
			require.NoError(t, err)
			require.Equal(t, SnapshotRetryInterval, res.RequeueAfter)
			stillPub := getSnapshot(t, harness, "snap-detached")
			require.Equal(t, apiv1alpha2.SandboxSnapshotPhasePublishing, stillPub.Status.Phase)

			// Once Fastlet recovers and finishes upload, SandboxSnapshot converges to Succeeded and acknowledges DeleteSnapshot.
			harness.fastlet.mu.Lock()
			harness.fastlet.snapshotInspectErr = nil
			harness.fastlet.snapshotInspectStatus.Phase = fastletapi.SnapshotPhaseSucceeded
			harness.fastlet.mu.Unlock()
			res, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-detached"))
			require.NoError(t, err)
			require.Zero(t, res.RequeueAfter)

			succeeded := getSnapshot(t, harness, "snap-detached")
			require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseSucceeded, succeeded.Status.Phase)
			require.Equal(t, manifestRef, succeeded.Status.ManifestRef)
			require.Equal(t, digest, succeeded.Status.ArtifactDigest)

			harness.fastlet.mu.Lock()
			require.Equal(t, 1, harness.fastlet.snapshotDeleteCall, "must acknowledge terminal snapshot on Fastlet to release local pins")
			harness.fastlet.mu.Unlock()
		})
	}
}

func TestSnapshotReconcileRetriesTransientTerminalAck(t *testing.T) {
	digest := strings.Repeat("e", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
	snapshot := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name: "snap-ack-retry", Namespace: "default", UID: "snapshot-uid-ack-retry",
			Annotations: map[string]string{assignment.AnnotationRequestID: "req-ack-retry"},
		},
		Spec: apiv1alpha2.SandboxSnapshotSpec{
			SandboxRef: apiv1alpha2.SandboxRef{Name: "sandbox-a", Namespace: "default", UID: "sandbox-uid-a"},
			Mode:       apiv1alpha2.SandboxSnapshotModeFull,
		},
	}
	harness, _ := newSnapshotReconcilerHarnessWith(t, snapshot)
	harness.fastlet.mu.Lock()
	harness.fastlet.snapshotCreateStatus = &fastletapi.SnapshotStatus{
		SnapshotID:      "snap-id-ack",
		Mode:            fastletapi.SnapshotModeFull,
		Phase:           fastletapi.SnapshotPhaseSucceeded,
		LocalConsumable: true,
		ManifestRef:     manifestRef,
		ArtifactDigest:  digest,
		SizeBytes:       2048,
	}
	harness.fastlet.snapshotDeleteErr = &fastletapi.FastletError{Code: fastletapi.ErrorRuntimeUnavailable, Message: "recovering", Retryable: true}
	harness.fastlet.mu.Unlock()

	// Finalizer + trigger observes Succeeded; DeleteSnapshot ack fails transiently and requeues.
	_, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-ack-retry"))
	require.NoError(t, err)
	res, err := harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-ack-retry"))
	require.NoError(t, err)
	require.Equal(t, SnapshotRetryInterval, res.RequeueAfter)
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseSucceeded, getSnapshot(t, harness, "snap-ack-retry").Status.Phase)

	// Next reconcile retries DeleteSnapshot even though CR is already terminal, then stops requeuing.
	harness.fastlet.mu.Lock()
	harness.fastlet.snapshotDeleteErr = nil
	harness.fastlet.mu.Unlock()
	res, err = harness.reconciler.Reconcile(context.Background(), snapshotRequestFor("snap-ack-retry"))
	require.NoError(t, err)
	require.Zero(t, res.RequeueAfter)

	harness.fastlet.mu.Lock()
	require.Equal(t, 2, harness.fastlet.snapshotDeleteCall)
	harness.fastlet.mu.Unlock()
}

func TestSandboxSnapshotDeletionCancelsPublishingWhenNoActiveConsumers(t *testing.T) {
	const digestHex = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	manifestRef := "oci://r.example/snapshots/test@sha256:" + digestHex
	snapshot := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "snap-cancel-pub",
			Namespace:   "default",
			UID:         types.UID("snapshot-uid-cancel-pub"),
			Finalizers:  []string{SandboxSnapshotFinalizerName},
			Annotations: map[string]string{assignment.AnnotationSnapshotPoolRef: "pool-a"},
		},
		Spec: apiv1alpha2.SandboxSnapshotSpec{
			SandboxRef: apiv1alpha2.SandboxRef{Name: "sandbox-a", Namespace: "default", UID: "sandbox-uid-a"},
			Mode:       apiv1alpha2.SandboxSnapshotModeFull,
		},
	}
	harness, _ := newSnapshotReconcilerHarnessWith(t, snapshot)
	var deletePairCalls int
	harness.reconciler.ManifestDeleter = &SnapshotManifestDeleter{
		Client: harness.k8sClient,
		DeletePair: func(context.Context, string, string, ocitemplate.CredentialFunc, ...ocitemplate.RepositoryOption) error {
			deletePairCalls++
			return nil
		},
	}
	compiled, err := registryconfig.NewCompiled([]registryconfig.Credential{{
		Host: "r.example", RepositoryPrefix: "snapshots/test", Username: "u", Password: "p",
	}})
	require.NoError(t, err)
	payload, err := json.Marshal(compiled)
	require.NoError(t, err)
	require.NoError(t, harness.k8sClient.Create(t.Context(), &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: registrySecretName("pool-a")},
		Data:       map[string][]byte{registryconfig.SecretKey: payload},
	}))

	snapshot = getSnapshot(t, harness, "snap-cancel-pub")
	snapshot.Status = apiv1alpha2.SandboxSnapshotStatus{
		Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
		SnapshotID:      "snap-id-cancel-pub",
		ManifestRef:     manifestRef,
		ArtifactDigest:  digestHex,
		LocalConsumable: true,
		Triggered: &apiv1alpha2.SnapshotTrigger{
			FastletName: "fastlet-a", FastletPodUID: "pod-a",
			RuntimeInstanceID: "inst-1", InstanceGeneration: 1, AssignmentAttempt: 1,
		},
	}
	require.NoError(t, harness.k8sClient.Status().Update(t.Context(), snapshot))
	require.NoError(t, harness.k8sClient.Delete(t.Context(), snapshot))

	// First reconcile: Publishing -> sends CancelPublishing=true, waits while task is still Publishing.
	harness.fastlet.mu.Lock()
	harness.fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
		SnapshotID: "snap-id-cancel-pub", Phase: fastletapi.SnapshotPhasePublishing,
		ManifestRef: manifestRef, ArtifactDigest: digestHex, LocalConsumable: true,
	}
	harness.fastlet.mu.Unlock()

	res, err := harness.reconciler.Reconcile(t.Context(), snapshotRequestFor("snap-cancel-pub"))
	require.NoError(t, err)
	require.Equal(t, SnapshotObservationPollInterval, res.RequeueAfter)
	harness.fastlet.mu.Lock()
	require.Equal(t, 1, harness.fastlet.snapshotDeleteCall)
	require.True(t, harness.fastlet.lastSnapshotDelete.CancelPublishing)
	harness.fastlet.mu.Unlock()
	require.Equal(t, 0, deletePairCalls, "must wait for terminal phase before deleting remote manifest")

	// Second reconcile: Fastlet reports terminal Failed -> idempotent DeletePair runs and finalizer clears.
	harness.fastlet.mu.Lock()
	harness.fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
		SnapshotID: "snap-id-cancel-pub", Phase: fastletapi.SnapshotPhaseFailed,
		ManifestRef: manifestRef, ArtifactDigest: digestHex, Message: "context canceled",
	}
	harness.fastlet.mu.Unlock()

	_, err = harness.reconciler.Reconcile(t.Context(), snapshotRequestFor("snap-cancel-pub"))
	require.NoError(t, err)
	require.Equal(t, 1, deletePairCalls, "must execute idempotent remote DeletePair after cancellation terminates")
	var gone apiv1alpha2.SandboxSnapshot
	require.True(t, apierrors.IsNotFound(harness.k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "snap-cancel-pub"}, &gone)))
}

func TestSandboxSnapshotDeletionDefersCancelPublishingWhileActiveConsumerExists(t *testing.T) {
	const digestHex = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	manifestRef := "oci://r.example/snapshots/test@sha256:" + digestHex
	snapshot := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "snap-in-use",
			Namespace:   "default",
			UID:         types.UID("snapshot-uid-in-use"),
			Finalizers:  []string{SandboxSnapshotFinalizerName},
			Annotations: map[string]string{assignment.AnnotationSnapshotPoolRef: "pool-a"},
		},
		Spec: apiv1alpha2.SandboxSnapshotSpec{
			SandboxRef: apiv1alpha2.SandboxRef{Name: "sandbox-a", Namespace: "default", UID: "sandbox-uid-a"},
			Mode:       apiv1alpha2.SandboxSnapshotModeRootfsOnly,
		},
	}
	harness, _ := newSnapshotReconcilerHarnessWith(t, snapshot)
	// Seed an active child Sandbox already consuming this Publishing snapshot.
	require.NoError(t, harness.k8sClient.Create(t.Context(), &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "child-sb", Namespace: "default", UID: types.UID("child-uid")},
		Spec:       apiv1alpha2.SandboxSpec{Image: manifestRef, PoolRef: "pool-a"},
	}))

	snapshot = getSnapshot(t, harness, "snap-in-use")
	snapshot.Status = apiv1alpha2.SandboxSnapshotStatus{
		Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
		SnapshotID:      "snap-id-in-use",
		ManifestRef:     manifestRef,
		ArtifactDigest:  digestHex,
		LocalConsumable: true,
		Triggered: &apiv1alpha2.SnapshotTrigger{
			FastletName: "fastlet-a", FastletPodUID: "pod-a",
			RuntimeInstanceID: "inst-1", InstanceGeneration: 1, AssignmentAttempt: 1,
		},
	}
	require.NoError(t, harness.k8sClient.Status().Update(t.Context(), snapshot))
	require.NoError(t, harness.k8sClient.Delete(t.Context(), snapshot))

	harness.fastlet.mu.Lock()
	harness.fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
		SnapshotID: "snap-id-in-use", Phase: fastletapi.SnapshotPhasePublishing,
		Mode: fastletapi.SnapshotModeRootfsOnly, ManifestRef: manifestRef, ArtifactDigest: digestHex, LocalConsumable: true,
	}
	harness.fastlet.mu.Unlock()

	res, err := harness.reconciler.Reconcile(t.Context(), snapshotRequestFor("snap-in-use"))
	require.NoError(t, err)
	require.Equal(t, SnapshotObservationPollInterval, res.RequeueAfter)
	harness.fastlet.mu.Lock()
	require.Equal(t, 0, harness.fastlet.snapshotDeleteCall, "must not cancel Publishing upload while an active child Sandbox depends on it")
	harness.fastlet.mu.Unlock()
}

func TestSandboxSnapshotDeletionSkipsCancelPublishingWhenRetainArtifact(t *testing.T) {
	const digestHex = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	manifestRef := "oci://r.example/snapshots/test@sha256:" + digestHex
	snapshot := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "snap-retain-pub",
			Namespace:  "default",
			UID:        types.UID("snapshot-uid-retain-pub"),
			Finalizers: []string{SandboxSnapshotFinalizerName},
			Annotations: map[string]string{
				assignment.AnnotationSnapshotPoolRef:        "pool-a",
				assignment.AnnotationSnapshotRetainArtifact: assignment.SnapshotRetainArtifactTrue,
			},
		},
		Spec: apiv1alpha2.SandboxSnapshotSpec{
			SandboxRef: apiv1alpha2.SandboxRef{Name: "sandbox-a", Namespace: "default", UID: "sandbox-uid-a"},
			Mode:       apiv1alpha2.SandboxSnapshotModeFull,
		},
	}
	harness, _ := newSnapshotReconcilerHarnessWith(t, snapshot)
	snapshot = getSnapshot(t, harness, "snap-retain-pub")
	snapshot.Status = apiv1alpha2.SandboxSnapshotStatus{
		Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
		SnapshotID:      "snap-id-retain-pub",
		ManifestRef:     manifestRef,
		ArtifactDigest:  digestHex,
		LocalConsumable: true,
		Triggered: &apiv1alpha2.SnapshotTrigger{
			FastletName: "fastlet-a", FastletPodUID: "pod-a",
			RuntimeInstanceID: "inst-1", InstanceGeneration: 1, AssignmentAttempt: 1,
		},
	}
	require.NoError(t, harness.k8sClient.Status().Update(t.Context(), snapshot))
	require.NoError(t, harness.k8sClient.Delete(t.Context(), snapshot))

	harness.fastlet.mu.Lock()
	harness.fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
		SnapshotID: "snap-id-retain-pub", Phase: fastletapi.SnapshotPhasePublishing,
		ManifestRef: manifestRef, ArtifactDigest: digestHex, LocalConsumable: true,
	}
	harness.fastlet.mu.Unlock()

	res, err := harness.reconciler.Reconcile(t.Context(), snapshotRequestFor("snap-retain-pub"))
	require.NoError(t, err)
	require.Equal(t, SnapshotObservationPollInterval, res.RequeueAfter)
	harness.fastlet.mu.Lock()
	require.Equal(t, 0, harness.fastlet.snapshotDeleteCall, "RetainArtifact=true must let Publishing finish without cancellation")
	harness.fastlet.mu.Unlock()
}

func TestSandboxSnapshotDeletionSkipsCancelPublishingForNonOCIAndDegradedManifestRef(t *testing.T) {
	cases := []struct {
		name        string
		snapName    string
		manifestRef string
		digest      string
	}{
		{
			name:        "native-s3-publishing",
			snapName:    "snap-native-pub",
			manifestRef: "s3://bucket/snapshots/snap-native-pub/manifest.json",
			digest:      strings.Repeat("d", 64),
		},
		{
			name:        "degraded-oci-empty-manifest-ref",
			snapName:    "snap-degraded-pub",
			manifestRef: "",
			digest:      "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := &apiv1alpha2.SandboxSnapshot{
				ObjectMeta: metav1.ObjectMeta{
					Name:        tc.snapName,
					Namespace:   "default",
					UID:         types.UID("uid-" + tc.snapName),
					Finalizers:  []string{SandboxSnapshotFinalizerName},
					Annotations: map[string]string{assignment.AnnotationSnapshotPoolRef: "pool-a"},
				},
				Spec: apiv1alpha2.SandboxSnapshotSpec{
					SandboxRef: apiv1alpha2.SandboxRef{Name: "sandbox-a", Namespace: "default", UID: "sandbox-uid-a"},
					Mode:       apiv1alpha2.SandboxSnapshotModeFull,
				},
			}
			harness, _ := newSnapshotReconcilerHarnessWith(t, snapshot)
			snapshot = getSnapshot(t, harness, tc.snapName)
			snapshot.Status = apiv1alpha2.SandboxSnapshotStatus{
				Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
				SnapshotID:      "id-" + tc.snapName,
				ManifestRef:     tc.manifestRef,
				ArtifactDigest:  tc.digest,
				LocalConsumable: tc.manifestRef != "",
				Triggered: &apiv1alpha2.SnapshotTrigger{
					FastletName: "fastlet-a", FastletPodUID: "pod-a",
					RuntimeInstanceID: "inst-1", InstanceGeneration: 1, AssignmentAttempt: 1,
				},
			}
			require.NoError(t, harness.k8sClient.Status().Update(t.Context(), snapshot))
			require.NoError(t, harness.k8sClient.Delete(t.Context(), snapshot))

			harness.fastlet.mu.Lock()
			harness.fastlet.snapshotInspectStatus = &fastletapi.SnapshotStatus{
				SnapshotID:      "id-" + tc.snapName,
				Phase:           fastletapi.SnapshotPhasePublishing,
				ManifestRef:     tc.manifestRef,
				ArtifactDigest:  tc.digest,
				LocalConsumable: tc.manifestRef != "",
			}
			harness.fastlet.mu.Unlock()

			res, err := harness.reconciler.Reconcile(t.Context(), snapshotRequestFor(tc.snapName))
			require.NoError(t, err)
			require.Equal(t, SnapshotObservationPollInterval, res.RequeueAfter)
			harness.fastlet.mu.Lock()
			require.Equal(t, 0, harness.fastlet.snapshotDeleteCall, "must not cancel non-OCI or empty-manifestRef Publishing snapshot")
			harness.fastlet.mu.Unlock()
		})
	}
}
