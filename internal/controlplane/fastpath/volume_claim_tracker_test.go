package fastpath

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgocache "k8s.io/client-go/tools/cache"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
)

func testVolumeSpec(claimName string, readOnly bool) apiv1alpha2.SandboxVolumeSpec {
	return apiv1alpha2.SandboxVolumeSpec{
		Name:      "vol-" + claimName,
		ClaimName: claimName,
		SizeBytes: apiv1alpha2.MinSandboxVolumeSize,
		ReadOnly:  readOnly,
		CacheMode: apiv1alpha2.VolumeCacheModeUnsafe,
		Mounts:    []apiv1alpha2.SandboxVolumeMountSpec{{MountPath: "/mnt/" + claimName}},
	}
}

func requireVolumeStatusError(t *testing.T, err error, expectedCode codes.Code, expectedReason, expectedClaim string) {
	t.Helper()
	require.Error(t, err)
	st, ok := status.FromError(err)
	require.True(t, ok, "expected gRPC status error, got %T: %v", err, err)
	require.Equal(t, expectedCode, st.Code())

	var info *errdetails.ErrorInfo
	for _, detail := range st.Details() {
		if candidate, matched := detail.(*errdetails.ErrorInfo); matched {
			info = candidate
			break
		}
	}
	require.NotNil(t, info, "expected errdetails.ErrorInfo detail on %v", err)
	require.Equal(t, fastpathv2.ErrorDomainFastPath, info.Domain)
	require.Equal(t, expectedReason, info.Reason)
	if expectedClaim != "" {
		require.Equal(t, expectedClaim, info.Metadata["claim_name"])
	}
}

func requireVolumeInUseError(t *testing.T, err error, expectedClaim string) {
	t.Helper()
	requireVolumeStatusError(t, err, codes.AlreadyExists, fastpathv2.ReasonVolumeInUse, expectedClaim)
}

func TestVolumeClaimTrackerHydrateMixedStates(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))

	now := metav1.Now()
	running := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name: "sb-running", Namespace: "default", UID: "uid-running",
			Finalizers: []string{assignment.CleanupFinalizer},
		},
		Spec:   apiv1alpha2.SandboxSpec{Image: "img", PoolRef: "pool", Volumes: []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("claim-run", false)}},
		Status: apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimeReady}},
	}
	paused := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name: "sb-paused", Namespace: "default", UID: "uid-paused",
			Finalizers: []string{assignment.CleanupFinalizer},
		},
		Spec:   apiv1alpha2.SandboxSpec{Image: "img", PoolRef: "pool", State: apiv1alpha2.SandboxStatePaused, Volumes: []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("claim-paused", false)}},
		Status: apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePaused}},
	}
	deleting := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name: "sb-deleting", Namespace: "default", UID: "uid-deleting",
			DeletionTimestamp: &now,
			Finalizers:        []string{assignment.CleanupFinalizer},
		},
		Spec:   apiv1alpha2.SandboxSpec{Image: "img", PoolRef: "pool", Volumes: []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("claim-deleting", false)}},
		Status: apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimeStopping}},
	}
	terminalStopped := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-stopped", Namespace: "default", UID: "uid-stopped"},
		Spec:       apiv1alpha2.SandboxSpec{Image: "img", PoolRef: "pool", Volumes: []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("claim-stopped", false)}},
		Status:     apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimeStopped}},
	}
	terminalFailed := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-failed", Namespace: "default", UID: "uid-failed"},
		Spec:       apiv1alpha2.SandboxSpec{Image: "img", PoolRef: "pool", Volumes: []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("claim-failed", false)}},
		Status:     apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimeFailed}},
	}

	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(running, paused, deleting, terminalStopped, terminalFailed).Build()
	tracker := NewVolumeClaimTracker()
	tracker.ReleaseWaitTimeout = 200 * time.Millisecond
	require.NoError(t, tracker.Hydrate(t.Context(), k8sClient))

	// Active Running and Paused RWO claims fail fast.
	_, err := tracker.Reserve(t.Context(), "default", "other", "uid-other", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("claim-run", false)})
	requireVolumeInUseError(t, err, "claim-run")
	_, err = tracker.Reserve(t.Context(), "default", "other", "uid-other", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("claim-paused", true)})
	requireVolumeInUseError(t, err, "claim-paused")

	// Terminal CRs without finalizer do not block admission.
	resStopped, err := tracker.Reserve(t.Context(), "default", "new-1", "uid-new-1", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("claim-stopped", false)})
	require.NoError(t, err)
	resStopped.Cancel()
	resFailed, err := tracker.Reserve(t.Context(), "default", "new-2", "uid-new-2", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("claim-failed", false)})
	require.NoError(t, err)
	resFailed.Cancel()

	// Deleting CR with finalizer is Releasing: Reserve waits and succeeds once released.
	go func() {
		time.Sleep(25 * time.Millisecond)
		tracker.Release("default", "sb-deleting", "uid-deleting")
	}()
	resDel, err := tracker.Reserve(t.Context(), "default", "new-3", "uid-new-3", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("claim-deleting", false)})
	require.NoError(t, err)
	resDel.Cancel()
}

func TestVolumeClaimTrackerMutualExclusionMatrix(t *testing.T) {
	tracker := NewVolumeClaimTracker()

	// 1. RWO blocks RWO and ROX in the same namespace, allows different namespace.
	rwoRes, err := tracker.Reserve(t.Context(), "ns-a", "sb-rwo", "uid-rwo", "hash-rwo", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-1", false)})
	require.NoError(t, err)
	require.NotNil(t, rwoRes)

	_, err = tracker.Reserve(t.Context(), "ns-a", "sb-rwo-2", "uid-rwo-2", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-1", false)})
	requireVolumeInUseError(t, err, "ws-1")

	_, err = tracker.Reserve(t.Context(), "ns-a", "sb-rox", "uid-rox", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-1", true)})
	requireVolumeInUseError(t, err, "ws-1")

	otherNS, err := tracker.Reserve(t.Context(), "ns-b", "sb-other-ns", "uid-other-ns", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-1", false)})
	require.NoError(t, err)
	otherNS.Cancel()

	// Re-entrant reservation for same (sandboxName, sandboxUID) succeeds and Cancel does not drop durable ownership.
	reentrant, err := tracker.Reserve(t.Context(), "ns-a", "sb-rwo", "uid-rwo", "hash-rwo", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-1", false)})
	require.NoError(t, err)
	reentrant.Cancel()

	_, err = tracker.Reserve(t.Context(), "ns-a", "sb-rwo-3", "uid-rwo-3", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-1", false)})
	requireVolumeInUseError(t, err, "ws-1")

	// Stays Active across Running -> Paused -> Running transitions.
	pausedCR := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name: "sb-rwo", Namespace: "ns-a", UID: "uid-rwo",
			Finalizers:  []string{assignment.CleanupFinalizer},
			Annotations: map[string]string{assignment.AnnotationCreateSpecHash: "hash-rwo"},
		},
		Spec:   apiv1alpha2.SandboxSpec{State: apiv1alpha2.SandboxStatePaused, Volumes: []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-1", false)}},
		Status: apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePaused}},
	}
	tracker.SyncSandbox(pausedCR)
	_, err = tracker.Reserve(t.Context(), "ns-a", "sb-rwo-4", "uid-rwo-4", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-1", false)})
	requireVolumeInUseError(t, err, "ws-1")

	tracker.Release("ns-a", "sb-rwo", "uid-rwo")

	// 2. ROX allows concurrent ROX readers and blocks RWO until all readers release.
	rox1, err := tracker.Reserve(t.Context(), "ns-a", "sb-rox-1", "uid-rox-1", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-1", true)})
	require.NoError(t, err)
	rox2, err := tracker.Reserve(t.Context(), "ns-a", "sb-rox-2", "uid-rox-2", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-1", true)})
	require.NoError(t, err)
	_, err = tracker.Reserve(t.Context(), "ns-a", "sb-writer", "uid-writer", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-1", false)})
	requireVolumeInUseError(t, err, "ws-1")

	rox1.Cancel()
	_, err = tracker.Reserve(t.Context(), "ns-a", "sb-writer", "uid-writer", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-1", false)})
	requireVolumeInUseError(t, err, "ws-1")
	rox2.Cancel()

	// 3. Multi-volume atomic rollback: 2nd claim conflict must not leak 1st claim.
	holder, err := tracker.Reserve(t.Context(), "ns-a", "sb-hold-2", "uid-hold-2", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-2", false)})
	require.NoError(t, err)
	defer holder.Cancel()

	_, err = tracker.Reserve(t.Context(), "ns-a", "sb-multi", "uid-multi", "", []apiv1alpha2.SandboxVolumeSpec{
		testVolumeSpec("ws-1", false),
		testVolumeSpec("ws-2", false),
	})
	requireVolumeInUseError(t, err, "ws-2")

	// ws-1 must remain completely free.
	ws1Free, err := tracker.Reserve(t.Context(), "ns-a", "sb-ws1", "uid-ws1", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-1", false)})
	require.NoError(t, err)
	ws1Free.Cancel()
}

func TestVolumeClaimTrackerMixedActiveAndReleasingFailsFast(t *testing.T) {
	tracker := NewVolumeClaimTracker()
	tracker.ReleaseWaitTimeout = 2 * time.Second

	activeROX := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "rox-active", Namespace: "default", UID: "uid-rox-active", Finalizers: []string{assignment.CleanupFinalizer}},
		Spec:       apiv1alpha2.SandboxSpec{Volumes: []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("shared", true)}},
	}
	releasingROX := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "rox-releasing", Namespace: "default", UID: "uid-rox-releasing", Finalizers: []string{assignment.CleanupFinalizer}},
		Spec:       apiv1alpha2.SandboxSpec{Volumes: []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("shared", true)}},
	}
	tracker.SyncSandbox(activeROX)
	tracker.SyncSandbox(releasingROX)
	tracker.MarkReleasing(releasingROX)

	start := time.Now()
	_, err := tracker.Reserve(t.Context(), "default", "rwo-req", "uid-rwo-req", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("shared", false)})
	requireVolumeInUseError(t, err, "shared")
	require.Less(t, time.Since(start), 200*time.Millisecond, "mixed Active+Releasing conflict must fail fast instead of waiting on Releasing")
}

func TestVolumeClaimTrackerReleasingBoundedWaitAndTimeout(t *testing.T) {
	t.Run("timeout at ReleaseWaitTimeout", func(t *testing.T) {
		tracker := NewVolumeClaimTracker()
		tracker.ReleaseWaitTimeout = 40 * time.Millisecond

		sb := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sb-1", Namespace: "default", UID: "uid-1", Finalizers: []string{assignment.CleanupFinalizer}},
			Spec:       apiv1alpha2.SandboxSpec{Volumes: []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-1", false)}},
		}
		tracker.SyncSandbox(sb)
		tracker.MarkReleasing(sb)

		start := time.Now()
		_, err := tracker.Reserve(t.Context(), "default", "sb-2", "uid-2", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-1", false)})
		requireVolumeInUseError(t, err, "ws-1")
		require.GreaterOrEqual(t, time.Since(start), 30*time.Millisecond)
		require.Less(t, time.Since(start), 500*time.Millisecond)
	})

	t.Run("timeout at tighter ctx.Deadline", func(t *testing.T) {
		tracker := NewVolumeClaimTracker()
		tracker.ReleaseWaitTimeout = 5 * time.Second

		sb := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sb-1", Namespace: "default", UID: "uid-1", Finalizers: []string{assignment.CleanupFinalizer}},
			Spec:       apiv1alpha2.SandboxSpec{Volumes: []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-1", false)}},
		}
		tracker.SyncSandbox(sb)
		tracker.MarkReleasing(sb)

		ctx, cancel := context.WithTimeout(t.Context(), 40*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, err := tracker.Reserve(ctx, "default", "sb-2", "uid-2", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-1", false)})
		requireVolumeInUseError(t, err, "ws-1")
		require.Less(t, time.Since(start), 500*time.Millisecond)
	})

	t.Run("ctx cancellation returns Canceled", func(t *testing.T) {
		tracker := NewVolumeClaimTracker()
		tracker.ReleaseWaitTimeout = 5 * time.Second

		sb := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sb-1", Namespace: "default", UID: "uid-1", Finalizers: []string{assignment.CleanupFinalizer}},
			Spec:       apiv1alpha2.SandboxSpec{Volumes: []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-1", false)}},
		}
		tracker.SyncSandbox(sb)
		tracker.MarkReleasing(sb)

		ctx, cancel := context.WithCancel(t.Context())
		go func() {
			time.Sleep(20 * time.Millisecond)
			cancel()
		}()
		_, err := tracker.Reserve(ctx, "default", "sb-2", "uid-2", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-1", false)})
		require.Equal(t, codes.Canceled, status.Code(err))
	})
}

func TestVolumeClaimTrackerMultiVolumeNonBlockingWait(t *testing.T) {
	tracker := NewVolumeClaimTracker()
	tracker.ReleaseWaitTimeout = 2 * time.Second

	sbB := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-b", Namespace: "default", UID: "uid-b", Finalizers: []string{assignment.CleanupFinalizer}},
		Spec:       apiv1alpha2.SandboxSpec{Volumes: []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("vol-b", false)}},
	}
	tracker.SyncSandbox(sbB)
	tracker.MarkReleasing(sbB)

	waitDone := make(chan error, 1)
	go func() {
		res, err := tracker.Reserve(t.Context(), "default", "sb-multi", "uid-multi", "", []apiv1alpha2.SandboxVolumeSpec{
			testVolumeSpec("vol-a", false),
			testVolumeSpec("vol-b", false),
		})
		if res != nil {
			defer res.Cancel()
		}
		waitDone <- err
	}()

	// Give sb-multi time to enter its wait on vol-b.
	time.Sleep(20 * time.Millisecond)

	// vol-a must NOT be pre-held while sb-multi waits for vol-b.
	volARes, err := tracker.Reserve(t.Context(), "default", "sb-a", "uid-a", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("vol-a", false)})
	require.NoError(t, err)
	volARes.Cancel()

	// Release vol-b so sb-multi acquires both atomically.
	tracker.Release("default", "sb-b", "uid-b")
	require.NoError(t, <-waitDone)
}

func TestVolumeClaimTrackerThunderingHerdWakeup(t *testing.T) {
	tracker := NewVolumeClaimTracker()
	tracker.ReleaseWaitTimeout = 2 * time.Second

	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-old", Namespace: "default", UID: "uid-old", Finalizers: []string{assignment.CleanupFinalizer}},
		Spec:       apiv1alpha2.SandboxSpec{Volumes: []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-herd", false)}},
	}
	tracker.SyncSandbox(sb)
	tracker.MarkReleasing(sb)

	const waiters = 8
	var winners atomic.Int32
	var conflictsCount atomic.Int32
	var wg sync.WaitGroup
	wg.Add(waiters)
	for i := range waiters {
		go func(idx int) {
			defer wg.Done()
			_, err := tracker.Reserve(
				t.Context(), "default",
				fmt.Sprintf("sb-new-%d", idx),
				types.UID(fmt.Sprintf("uid-new-%d", idx)),
				"",
				[]apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-herd", false)},
			)
			if err == nil {
				winners.Add(1)
				return
			}
			requireVolumeInUseError(t, err, "ws-herd")
			conflictsCount.Add(1)
		}(i)
	}

	time.Sleep(25 * time.Millisecond)
	tracker.Release("default", "sb-old", "uid-old")
	wg.Wait()

	require.Equal(t, int32(1), winners.Load(), "exactly one RWO waiter must win")
	require.Equal(t, int32(waiters-1), conflictsCount.Load(), "remaining waiters must fail fast with ReasonVolumeInUse")
}

type fakeSandboxInformer struct {
	ctrlcache.Informer
	mu       sync.Mutex
	handlers []clientgocache.ResourceEventHandler
}

func (f *fakeSandboxInformer) AddEventHandler(handler clientgocache.ResourceEventHandler) (clientgocache.ResourceEventHandlerRegistration, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.handlers = append(f.handlers, handler)
	return nil, nil
}

func (f *fakeSandboxInformer) emitAdd(obj any) {
	f.mu.Lock()
	hs := append([]clientgocache.ResourceEventHandler(nil), f.handlers...)
	f.mu.Unlock()
	for _, h := range hs {
		h.OnAdd(obj, false)
	}
}

func (f *fakeSandboxInformer) emitUpdate(oldObj, newObj any) {
	f.mu.Lock()
	hs := append([]clientgocache.ResourceEventHandler(nil), f.handlers...)
	f.mu.Unlock()
	for _, h := range hs {
		h.OnUpdate(oldObj, newObj)
	}
}

func (f *fakeSandboxInformer) emitDelete(obj any) {
	f.mu.Lock()
	hs := append([]clientgocache.ResourceEventHandler(nil), f.handlers...)
	f.mu.Unlock()
	for _, h := range hs {
		h.OnDelete(obj)
	}
}

type fakeInformerCache struct {
	ctrlcache.Cache
	informer ctrlcache.Informer
}

func (f *fakeInformerCache) GetInformer(_ context.Context, _ client.Object, _ ...ctrlcache.InformerGetOption) (ctrlcache.Informer, error) {
	return f.informer, nil
}

func TestVolumeClaimTrackerSplitRoleInformerDrivenLifecycle(t *testing.T) {
	inf := &fakeSandboxInformer{}
	tracker := NewVolumeClaimTracker()
	tracker.ReleaseWaitTimeout = 2 * time.Second
	require.NoError(t, tracker.RegisterInformer(t.Context(), &fakeInformerCache{informer: inf}))

	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name: "sb-1", Namespace: "default", UID: "uid-1",
			Finalizers: []string{assignment.CleanupFinalizer},
		},
		Spec: apiv1alpha2.SandboxSpec{Volumes: []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-inf", false)}},
	}
	inf.emitAdd(sb.DeepCopy())

	_, err := tracker.Reserve(t.Context(), "default", "sb-2", "uid-2", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-inf", false)})
	requireVolumeInUseError(t, err, "ws-inf")

	// Update with DeletionTimestamp + finalizer transitions to Releasing.
	now := metav1.Now()
	deleting := sb.DeepCopy()
	deleting.DeletionTimestamp = &now
	inf.emitUpdate(sb, deleting)

	// Stale out-of-order Update (without DeletionTimestamp) must NOT regress Releasing back to Active.
	inf.emitUpdate(deleting, sb.DeepCopy())

	// Waiter blocks on Releasing and wakes up when Informer sees finalizer removed (no Reconciler callback).
	waitDone := make(chan error, 1)
	go func() {
		res, reserveErr := tracker.Reserve(t.Context(), "default", "sb-2", "uid-2", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-inf", false)})
		if res != nil {
			res.Cancel()
		}
		waitDone <- reserveErr
	}()

	time.Sleep(25 * time.Millisecond)
	finalized := deleting.DeepCopy()
	finalized.Finalizers = nil
	inf.emitUpdate(deleting, finalized)
	require.NoError(t, <-waitDone)

	// Tombstone delete event also cleanly releases claims.
	sb3 := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-3", Namespace: "default", UID: "uid-3", Finalizers: []string{assignment.CleanupFinalizer}},
		Spec:       apiv1alpha2.SandboxSpec{Volumes: []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-tomb", false)}},
	}
	inf.emitAdd(sb3)
	inf.emitDelete(clientgocache.DeletedFinalStateUnknown{Key: "default/sb-3", Obj: sb3})

	resAfterTombstone, err := tracker.Reserve(t.Context(), "default", "sb-4", "uid-4", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-tomb", false)})
	require.NoError(t, err)
	resAfterTombstone.Cancel()
}

func TestVolumeClaimTrackerInformerUIDReplacementReleasesOldClaims(t *testing.T) {
	inf := &fakeSandboxInformer{}
	tracker := NewVolumeClaimTracker()
	require.NoError(t, tracker.RegisterInformer(t.Context(), &fakeInformerCache{informer: inf}))

	old := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-1", Namespace: "default", UID: "uid-1", Finalizers: []string{assignment.CleanupFinalizer}},
		Spec:       apiv1alpha2.SandboxSpec{Volumes: []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-replaced", false)}},
	}
	inf.emitAdd(old.DeepCopy())

	// After a relist, client-go can report a delete and re-create under the
	// same name as one update between objects with different UIDs.
	replacement := &apiv1alpha2.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: "sb-1", Namespace: "default", UID: "uid-2"}}
	inf.emitUpdate(old.DeepCopy(), replacement)

	res, err := tracker.Reserve(t.Context(), "default", "sb-3", "uid-3", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-replaced", false)})
	require.NoError(t, err)
	res.Cancel()
}

func TestVolumeClaimTrackerConcurrentRaceStress(t *testing.T) {
	tracker := NewVolumeClaimTracker()
	tracker.ReleaseWaitTimeout = 30 * time.Millisecond

	const workers = 12
	const iterations = 40
	var activeWriters atomic.Int32
	var activeReaders atomic.Int32
	var wg sync.WaitGroup
	wg.Add(workers)

	for w := range workers {
		go func(worker int) {
			defer wg.Done()
			for i := range iterations {
				readOnly := (worker+i)%3 != 0
				name := fmt.Sprintf("sb-%d-%d", worker, i)
				uid := types.UID(fmt.Sprintf("uid-%d-%d", worker, i))
				specHash := fmt.Sprintf("hash-%d-%d", worker, i)
				vols := []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("stress-claim", readOnly)}

				res, err := tracker.Reserve(t.Context(), "default", name, "", specHash, vols)
				if err != nil {
					requireVolumeInUseError(t, err, "stress-claim")
					continue
				}

				if readOnly {
					activeReaders.Add(1)
					require.Zero(t, activeWriters.Load(), "ROX must never coexist with active RWO")
				} else {
					wCount := activeWriters.Add(1)
					require.Equal(t, int32(1), wCount, "RWO must be mutually exclusive")
					require.Zero(t, activeReaders.Load(), "RWO must never coexist with active ROX")
				}

				sb := &apiv1alpha2.Sandbox{
					ObjectMeta: metav1.ObjectMeta{
						Name: name, Namespace: "default", UID: uid,
						Finalizers:  []string{assignment.CleanupFinalizer},
						Annotations: map[string]string{assignment.AnnotationCreateSpecHash: specHash},
					},
					Spec: apiv1alpha2.SandboxSpec{Volumes: vols},
				}
				if i%4 == 0 {
					// Simulate CR creation failure rollback.
					if readOnly {
						activeReaders.Add(-1)
					} else {
						activeWriters.Add(-1)
					}
					res.Cancel()
					continue
				}

				res.Commit(sb)
				tracker.SyncSandbox(sb)
				tracker.MarkReleasing(sb)
				if readOnly {
					activeReaders.Add(-1)
				} else {
					activeWriters.Add(-1)
				}
				tracker.Release("default", name, uid)
			}
		}(w)
	}
	wg.Wait()

	// After all workers finish, the claim must be completely released.
	finalRes, err := tracker.Reserve(t.Context(), "default", "sb-final", "uid-final", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("stress-claim", false)})
	require.NoError(t, err)
	finalRes.Cancel()
}

func TestVolumeClaimTrackerNonReentrantExistingUIDPreservesLiveClaim(t *testing.T) {
	tracker := NewVolumeClaimTracker()
	liveRes, err := tracker.Reserve(t.Context(), "default", "sb-live", "uid-live", "hash-live", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-live", false)})
	require.NoError(t, err)
	require.NotNil(t, liveRes)

	// A non-reentrant Reserve reusing an already-tracked UID on a different claim must not overwrite or evict ws-live.
	otherRes, err := tracker.Reserve(t.Context(), "default", "sb-live", "uid-live", "hash-other", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-other", false)})
	require.NoError(t, err)
	otherRes.Cancel()

	// ws-live must still be held by uid-live, and ws-other must be released cleanly.
	_, err = tracker.Reserve(t.Context(), "default", "sb-second", "uid-second", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-live", false)})
	requireVolumeInUseError(t, err, "ws-live")

	wsOtherFree, err := tracker.Reserve(t.Context(), "default", "sb-other", "uid-other", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-other", false)})
	require.NoError(t, err)
	wsOtherFree.Cancel()

	// Releasing uid-live must still cleanly release ws-live (bySandbox[uid-live] was not corrupted).
	tracker.Release("default", "sb-live", "uid-live")
	wsLiveFree, err := tracker.Reserve(t.Context(), "default", "sb-third", "uid-third", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-live", false)})
	require.NoError(t, err)
	wsLiveFree.Cancel()
}

func TestVolumeClaimTrackerPreservesOriginalClaimsOnVolumeSpecMutation(t *testing.T) {
	tracker := NewVolumeClaimTracker()
	tracker.ReleaseWaitTimeout = 2 * time.Second

	original := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "sb-mutated",
			Namespace:  "default",
			UID:        "uid-mutated",
			Finalizers: []string{assignment.CleanupFinalizer},
		},
		Spec: apiv1alpha2.SandboxSpec{
			Volumes: []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("claim-a", false)},
		},
	}
	tracker.SyncSandbox(original)

	// Out-of-band update mutating claim-a -> claim-b must preserve claim-a in bySandbox and not orphan it.
	mutatedToB := original.DeepCopy()
	mutatedToB.Spec.Volumes = []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("claim-b", false)}
	tracker.SyncSandbox(mutatedToB)

	_, err := tracker.Reserve(t.Context(), "default", "sb-other-a", "uid-other-a", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("claim-a", false)})
	requireVolumeInUseError(t, err, "claim-a")

	// claim-b was never owned by the live sandbox and must stay free.
	claimBRes, err := tracker.Reserve(t.Context(), "default", "sb-other-b", "uid-other-b", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("claim-b", false)})
	require.NoError(t, err)
	claimBRes.Cancel()

	// Even if a subsequent update clears spec.volumes to empty while marking for deletion,
	// claim-a must transition to Releasing and then Release cleanly when the finalizer is removed.
	now := metav1.Now()
	deletingEmpty := original.DeepCopy()
	deletingEmpty.Spec.Volumes = nil
	deletingEmpty.DeletionTimestamp = &now
	tracker.SyncSandbox(deletingEmpty)

	waitDone := make(chan error, 1)
	go func() {
		res, reserveErr := tracker.Reserve(t.Context(), "default", "sb-next-a", "uid-next-a", "", []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("claim-a", false)})
		if res != nil {
			res.Cancel()
		}
		waitDone <- reserveErr
	}()

	time.Sleep(25 * time.Millisecond)
	finalizedEmpty := deletingEmpty.DeepCopy()
	finalizedEmpty.Finalizers = nil
	tracker.SyncSandbox(finalizedEmpty)

	require.NoError(t, <-waitDone, "original claim-a must not remain orphaned after deletion")
}

func TestVolumeClaimTrackerUIDlessReplayTracksReplacementUIDAfterConcurrentDelete(t *testing.T) {
	tracker := NewVolumeClaimTracker()
	vols := []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-replay", false)}

	oldSB := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "sb-1",
			Namespace:   "default",
			UID:         "uid-1",
			Finalizers:  []string{assignment.CleanupFinalizer},
			Annotations: map[string]string{assignment.AnnotationCreateSpecHash: "hash-1"},
		},
		Spec: apiv1alpha2.SandboxSpec{Volumes: vols},
	}
	tracker.SyncSandbox(oldSB)

	// UID-less retry matching active (name, specHash) must keep a live pending reservation.
	retryRes, err := tracker.Reserve(t.Context(), "default", "sb-1", "", "hash-1", vols)
	require.NoError(t, err)
	defer retryRes.Cancel()

	// Concurrent deletion releases old uid-1 before the retry posts the replacement CR.
	tracker.MarkReleasing(oldSB)
	tracker.Release("default", "sb-1", "uid-1")

	// While the retry is still creating the replacement CR, its pending hold must block other RWO callers.
	_, err = tracker.Reserve(t.Context(), "default", "sb-other", "", "hash-other", vols)
	requireVolumeInUseError(t, err, "ws-replay")

	// Retry creates replacement uid-2 and commits; uid-2 must remain tracked as Active.
	newSB := oldSB.DeepCopy()
	newSB.UID = "uid-2"
	retryRes.Commit(newSB)

	_, err = tracker.Reserve(t.Context(), "default", "sb-other-2", "", "hash-other-2", vols)
	requireVolumeInUseError(t, err, "ws-replay")
}

func TestVolumeClaimTrackerStaleReleasedUIDEventDoesNotEraseNewPendingToken(t *testing.T) {
	tracker := NewVolumeClaimTracker()
	vols := []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-stale", false)}

	oldSB := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "sb-reuse",
			Namespace:   "default",
			UID:         "uid-old",
			Finalizers:  []string{assignment.CleanupFinalizer},
			Annotations: map[string]string{assignment.AnnotationCreateSpecHash: "hash-same"},
		},
		Spec: apiv1alpha2.SandboxSpec{Volumes: vols},
	}
	tracker.SyncSandbox(oldSB)

	// Co-located reconciler releases uid-old before its deleting informer update arrives.
	tracker.MarkReleasing(oldSB)
	tracker.Release("default", "sb-reuse", "uid-old")

	// New Create reusing the same request ID and specHash acquires a fresh pending token.
	newRes, err := tracker.Reserve(t.Context(), "default", "sb-reuse", "", "hash-same", vols)
	require.NoError(t, err)
	defer newRes.Cancel()

	// Delayed deleting informer update for uid-old must NOT erase newRes's pending token.
	now := metav1.Now()
	staleDeleting := oldSB.DeepCopy()
	staleDeleting.DeletionTimestamp = &now
	tracker.SyncSandbox(staleDeleting)

	// Pending token must still block conflicting RWO writers before Commit.
	_, err = tracker.Reserve(t.Context(), "default", "sb-conflict-1", "", "hash-conflict-1", vols)
	requireVolumeInUseError(t, err, "ws-stale")

	// Commit for uid-new must promote cleanly to Active and continue blocking conflicting writers.
	newSB := oldSB.DeepCopy()
	newSB.UID = "uid-new"
	newRes.Commit(newSB)

	_, err = tracker.Reserve(t.Context(), "default", "sb-conflict-2", "", "hash-conflict-2", vols)
	requireVolumeInUseError(t, err, "ws-stale")
}

func TestVolumeClaimTrackerPollReleasingUnblocksReserveWithoutInformer(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))

	vols := []apiv1alpha2.SandboxVolumeSpec{testVolumeSpec("ws-handoff", false)}
	now := metav1.Now()
	holder := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "sb-releasing",
			Namespace:         "default",
			UID:               "uid-releasing",
			Finalizers:        []string{assignment.CleanupFinalizer},
			DeletionTimestamp: &now,
		},
		Spec: apiv1alpha2.SandboxSpec{Volumes: vols},
	}

	durableClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(holder).Build()
	tracker := NewVolumeClaimTracker()
	tracker.ReleaseWaitTimeout = 3 * time.Second
	tracker.SyncSandbox(holder)

	pollCtx, cancelPoll := context.WithCancel(t.Context())
	defer cancelPoll()
	go tracker.PollReleasing(pollCtx, durableClient, 20*time.Millisecond)

	reserveErrCh := make(chan error, 1)
	go func() {
		res, err := tracker.Reserve(t.Context(), "default", "sb-waiter", "uid-waiter", "hash-waiter", vols)
		if res != nil {
			res.Cancel()
		}
		reserveErrCh <- err
	}()

	time.Sleep(50 * time.Millisecond)
	var current apiv1alpha2.Sandbox
	require.NoError(t, durableClient.Get(t.Context(), types.NamespacedName{Namespace: "default", Name: holder.Name}, &current))
	orig := current.DeepCopy()
	current.Finalizers = nil
	require.NoError(t, durableClient.Patch(t.Context(), &current, client.MergeFrom(orig)))

	select {
	case err := <-reserveErrCh:
		require.NoError(t, err, "PollReleasing must unblock Reserve via live API reader after informer stops")
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for PollReleasing to release volume holder")
	}
}
