package janitor

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/lifecycle"
	"fast-sandbox/internal/nodecleanup"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/drivers/posix"
	volumefactory "fast-sandbox/internal/volume/factory"
	"fast-sandbox/internal/volume/fsimage"
)

func writeSyntheticExt4ForJanitorTest(t *testing.T, path string, size int64) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	require.NoError(t, err)
	defer f.Close()
	require.NoError(t, f.Truncate(size))

	var sb [fsimage.Ext4SuperblockSize]byte
	binary.LittleEndian.PutUint16(sb[0x38:0x3A], 0xEF53)
	binary.LittleEndian.PutUint32(sb[0x60:0x64], 0x2000)
	binary.LittleEndian.PutUint32(sb[0x64:0x68], 0x0400)
	id := uuid.New()
	copy(sb[0x68:0x78], id[:])
	table := crc32.MakeTable(crc32.Castagnoli)
	csum := ^crc32.Checksum(sb[:0x3FC], table)
	binary.LittleEndian.PutUint32(sb[0x3FC:0x400], csum)

	_, err = f.WriteAt(sb[:], fsimage.Ext4SuperblockOffset)
	require.NoError(t, err)
}

func newJanitorVolumeStore(t *testing.T, root, nodeName string, nowFn func() time.Time) *fsimage.Store {
	t.Helper()
	store, err := fsimage.NewStore(fsimage.StoreConfig{
		DriverKind: volumecatalog.DriverKindPOSIX,
		MountPath:  root,
		NodeName:   nodeName,
		Locker:     fsimage.NewOFDLocker(),
		Now:        nowFn,
		Provision: fsimage.ProvisionOptions{
			FormatExt4: func(_ context.Context, path string, size int64) error {
				writeSyntheticExt4ForJanitorTest(t, path, size)
				return nil
			},
			ResizeExt4: func(_ context.Context, path string, size int64) error {
				return os.Truncate(path, size)
			},
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func newJanitorFakeClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	return ctrlfake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
}

func TestVolumeReconcilerLivenessMatrix(t *testing.T) {
	ctx := context.Background()
	now := metav1.NewTime(time.Date(2026, 4, 20, 10, 0, 0, 0, time.UTC))

	liveMatching := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-live", Namespace: "tenant-a", UID: types.UID("uid-live")},
		Spec:       apiv1alpha2.SandboxSpec{State: apiv1alpha2.SandboxStateRunning},
	}
	mismatchedUID := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-recreated", Namespace: "tenant-a", UID: types.UID("uid-new")},
		Spec:       apiv1alpha2.SandboxSpec{State: apiv1alpha2.SandboxStateRunning},
	}
	unassignedDeletingPaused := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "sb-paused-del",
			Namespace:         "tenant-a",
			UID:               types.UID("uid-paused-del"),
			DeletionTimestamp: &now,
			Finalizers:        []string{assignment.CleanupFinalizer},
		},
		Spec: apiv1alpha2.SandboxSpec{State: apiv1alpha2.SandboxStatePaused},
		Status: apiv1alpha2.SandboxStatus{
			Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePaused},
		},
	}
	assignedDeletingPaused := unassignedDeletingPaused.DeepCopy()
	assignedDeletingPaused.Name = "sb-assigned-del"
	assignedDeletingPaused.UID = types.UID("uid-assigned-del")
	assignedDeletingPaused.Status.Placement.FastletName = "fastlet-1"

	unassignedDeletingResuming := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "sb-resuming-del",
			Namespace:         "tenant-a",
			UID:               types.UID("uid-resuming-del"),
			DeletionTimestamp: &now,
			Finalizers:        []string{assignment.CleanupFinalizer},
		},
		Spec: apiv1alpha2.SandboxSpec{State: apiv1alpha2.SandboxStateRunning},
		Status: apiv1alpha2.SandboxStatus{
			Runtime: apiv1alpha2.RuntimeStatus{
				State:      apiv1alpha2.RuntimeResuming,
				Checkpoint: &apiv1alpha2.CheckpointStatus{CheckpointID: "cp-1"},
			},
		},
	}
	unassignedDeletingClearedCheckpoint := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "sb-expired-del",
			Namespace:         "tenant-a",
			UID:               types.UID("uid-expired-del"),
			DeletionTimestamp: &now,
			Finalizers:        []string{assignment.CleanupFinalizer},
		},
		Spec: apiv1alpha2.SandboxSpec{State: apiv1alpha2.SandboxStateRunning},
		Status: apiv1alpha2.SandboxStatus{
			Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePending},
		},
	}
	expirationInFlightDeleting := unassignedDeletingClearedCheckpoint.DeepCopy()
	expirationInFlightDeleting.Name = "sb-exp-inflight"
	expirationInFlightDeleting.UID = types.UID("uid-exp-inflight")
	expirationInFlightDeleting.Annotations = map[string]string{
		lifecycle.AnnotationExpirationCleanup: `[{"assignment":"old"}]`,
	}

	k8sClient := newJanitorFakeClient(
		t,
		liveMatching,
		mismatchedUID,
		unassignedDeletingPaused,
		assignedDeletingPaused,
		unassignedDeletingResuming,
		unassignedDeletingClearedCheckpoint,
		expirationInFlightDeleting,
	)
	rec := NewVolumeReconcilerWithDriver(k8sClient, nil, nil)

	t.Run("live matching CR retains lease", func(t *testing.T) {
		alive, err := rec.isSandboxAlive(ctx, "tenant-a", "sb-live", "uid-live")
		require.NoError(t, err)
		assert.True(t, alive)
	})

	t.Run("404 NotFound reclaims lease", func(t *testing.T) {
		alive, err := rec.isSandboxAlive(ctx, "tenant-a", "sb-missing", "uid-missing")
		require.NoError(t, err)
		assert.False(t, alive)
	})

	t.Run("mismatched UID reclaims lease", func(t *testing.T) {
		alive, err := rec.isSandboxAlive(ctx, "tenant-a", "sb-recreated", "uid-old")
		require.NoError(t, err)
		assert.False(t, alive)
	})

	t.Run("unassigned deleting Paused CR reclaims lease", func(t *testing.T) {
		alive, err := rec.isSandboxAlive(ctx, "tenant-a", "sb-paused-del", "uid-paused-del")
		require.NoError(t, err)
		assert.False(t, alive)
	})

	t.Run("assigned deleting CR retains lease while Fastlet tears down", func(t *testing.T) {
		alive, err := rec.isSandboxAlive(ctx, "tenant-a", "sb-assigned-del", "uid-assigned-del")
		require.NoError(t, err)
		assert.True(t, alive)
	})

	t.Run("unassigned deleting Resuming CR with checkpoint reclaims lease", func(t *testing.T) {
		alive, err := rec.isSandboxAlive(ctx, "tenant-a", "sb-resuming-del", "uid-resuming-del")
		require.NoError(t, err)
		assert.False(t, alive)
	})

	t.Run("unassigned deleting CR with cleared checkpoint reclaims lease", func(t *testing.T) {
		alive, err := rec.isSandboxAlive(ctx, "tenant-a", "sb-expired-del", "uid-expired-del")
		require.NoError(t, err)
		assert.False(t, alive)
	})

	t.Run("deleting CR with in-flight expiration cleanup retains lease", func(t *testing.T) {
		alive, err := rec.isSandboxAlive(ctx, "tenant-a", "sb-exp-inflight", "uid-exp-inflight")
		require.NoError(t, err)
		assert.True(t, alive)
	})

	t.Run("API error fails closed", func(t *testing.T) {
		scheme := runtime.NewScheme()
		require.NoError(t, apiv1alpha2.AddToScheme(scheme))
		apiErr := errors.New("apiserver unavailable")
		errClient := ctrlfake.NewClientBuilder().
			WithScheme(scheme).
			WithInterceptorFuncs(interceptor.Funcs{
				Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
					return apiErr
				},
			}).Build()
		errRec := NewVolumeReconcilerWithDriver(errClient, nil, nil)
		_, err := errRec.isSandboxAlive(ctx, "tenant-a", "sb-live", "uid-live")
		require.ErrorIs(t, err, apiErr)
	})
}

func TestVolumeReconcilerFastletPodLivenessAndContendedROXReclamation(t *testing.T) {
	ctx := context.Background()
	now := metav1.NewTime(time.Date(2026, 4, 20, 10, 0, 0, 0, time.UTC))

	runningPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "fastlet-live", Namespace: "tenant-a", UID: "pod-live"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	terminatingPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "fastlet-term",
			Namespace:         "tenant-a",
			UID:               "pod-term",
			DeletionTimestamp: &now,
			Finalizers:        []string{"test/hold-terminating"},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	failedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "fastlet-failed", Namespace: "tenant-a", UID: "pod-failed"},
		Status:     corev1.PodStatus{Phase: corev1.PodFailed},
	}
	replacedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "fastlet-replaced", Namespace: "tenant-a", UID: "pod-replacement"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}

	k8sClient := newJanitorFakeClient(t, runningPod, terminatingPod, failedPod, replacedPod)
	root := t.TempDir()
	base := now.Time
	janitorStore := newJanitorVolumeStore(t, root, "node-a", func() time.Time { return base.Add(time.Minute) })
	rec := NewVolumeReconcilerWithDriver(k8sClient, janitorStore, janitorStore.Close)

	alive, err := rec.isFastletPodAlive(ctx, "tenant-a", "pod-live")
	require.NoError(t, err)
	assert.True(t, alive)

	alive, err = rec.isFastletPodAlive(ctx, "tenant-a", "pod-term")
	require.NoError(t, err)
	assert.True(t, alive, "terminating Pod in PodRunning phase must still be treated as alive until container exit")

	alive, err = rec.isFastletPodAlive(ctx, "tenant-a", "pod-failed")
	require.NoError(t, err)
	assert.False(t, alive)

	alive, err = rec.isFastletPodAlive(ctx, "tenant-a", "pod-old-uid")
	require.NoError(t, err)
	assert.False(t, alive)

	// Stage shared ROX volume held by fastlet-live while fastlet-term's Sandbox is deleting and unassigned.
	liveStore := newJanitorVolumeStore(t, root, "node-a", func() time.Time { return base })
	seedID := fastletapi.SandboxIdentity{
		Namespace: "tenant-a", Name: "sb-seed", SandboxUID: "uid-seed",
		InstanceGeneration: 1, AssignmentAttempt: 1, RuntimeInstanceID: "rt-seed", FastletPodUID: "pod-live",
	}
	_, err = liveStore.Prepare(ctx, seedID, volumecontract.VolumeRequest{
		ClaimName: "p42-rox-shared", DefaultFSUUID: uuid.NewString(), SizeBytes: 4 << 20, CreateIfNotExists: true,
	})
	require.NoError(t, err)
	require.NoError(t, liveStore.Release(ctx, seedID, "p42-rox-shared", volumecontract.ReleaseOptions{}))

	liveROX := fastletapi.SandboxIdentity{
		Namespace: "tenant-a", Name: "sb-rox-live", SandboxUID: "uid-rox-live",
		InstanceGeneration: 1, AssignmentAttempt: 1, RuntimeInstanceID: "rt-live", FastletPodUID: "pod-live",
	}
	_, err = liveStore.Prepare(ctx, liveROX, volumecontract.VolumeRequest{ClaimName: "p42-rox-shared", ReadOnly: true})
	require.NoError(t, err)

	termStore := newJanitorVolumeStore(t, root, "node-b", func() time.Time { return base })
	termROX := fastletapi.SandboxIdentity{
		Namespace: "tenant-a", Name: "sb-rox-term", SandboxUID: "uid-rox-term",
		InstanceGeneration: 1, AssignmentAttempt: 1, RuntimeInstanceID: "rt-term", FastletPodUID: "pod-term",
	}
	_, err = termStore.Prepare(ctx, termROX, volumecontract.VolumeRequest{ClaimName: "p42-rox-shared", ReadOnly: true})
	require.NoError(t, err)
	require.NoError(t, termStore.Close())

	// While fastlet-term still exists in PodRunning, contended ROX reclamation waits.
	err = rec.ReconcileVolume(ctx, nodecleanup.ReconcileVolumeRequest{
		Namespace:          "tenant-a",
		ClaimName:          "p42-rox-shared",
		ExpectedSandboxUID: "uid-rox-term",
	})
	require.ErrorIs(t, err, fsimage.ErrLockContended)
	assert.FileExists(t, janitorStore.Layout().ClaimROLeasePath("tenant-a", "p42-rox-shared", "uid-rox-term"))

	// Once fastlet-term finishes terminating and disappears (ctrlfake auto-deletes when finalizer is removed on a deleting object), ReconcileVolume reclaims ro-uid-rox-term.json even while liveStore keeps LOCK_SH.
	terminatingPod.Finalizers = nil
	require.NoError(t, k8sClient.Update(ctx, terminatingPod))

	require.NoError(t, rec.ReconcileVolume(ctx, nodecleanup.ReconcileVolumeRequest{
		Namespace:          "tenant-a",
		ClaimName:          "p42-rox-shared",
		ExpectedSandboxUID: "uid-rox-term",
	}))
	assert.NoFileExists(t, janitorStore.Layout().ClaimROLeasePath("tenant-a", "p42-rox-shared", "uid-rox-term"))
	assert.FileExists(t, janitorStore.Layout().ClaimROLeasePath("tenant-a", "p42-rox-shared", "uid-rox-live"))
}

func TestVolumeReconcilerEndToEndOverControlSocketAndSweep(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	base := time.Date(2026, 4, 20, 10, 0, 0, 0, time.UTC)

	// Provision a paused autoDelete claim for an unassigned deleting Paused CR.
	fastletStore := newJanitorVolumeStore(t, root, "node-a", func() time.Time { return base })
	pausedID := fastletapi.SandboxIdentity{
		Namespace:          "tenant-a",
		Name:               "sb-paused-auto",
		SandboxUID:         "uid-paused-auto",
		InstanceGeneration: 1,
		AssignmentAttempt:  1,
		RuntimeInstanceID:  "rt-1",
		FastletPodUID:      "pod-1",
	}
	_, err := fastletStore.Prepare(ctx, pausedID, volumecontract.VolumeRequest{
		ClaimName:           "claim-auto",
		DefaultFSUUID:       uuid.NewString(),
		SizeBytes:           4 << 20,
		CreateIfNotExists:   true,
		DeleteOnTermination: true,
	})
	require.NoError(t, err)
	_, err = fastletStore.SyncPause(ctx, pausedID, "claim-auto")
	require.NoError(t, err)

	// Provision a crashed Running RWO claim whose CR disappeared (404) for sweep.
	crashedStore := newJanitorVolumeStore(t, root, "node-a", func() time.Time { return base })
	crashedID := fastletapi.SandboxIdentity{
		Namespace:          "tenant-a",
		Name:               "sb-crashed",
		SandboxUID:         "uid-crashed",
		InstanceGeneration: 1,
		AssignmentAttempt:  1,
		RuntimeInstanceID:  "rt-2",
		FastletPodUID:      "pod-2",
	}
	_, err = crashedStore.Prepare(ctx, crashedID, volumecontract.VolumeRequest{
		ClaimName:         "claim-crashed",
		DefaultFSUUID:     uuid.NewString(),
		SizeBytes:         4 << 20,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)
	require.NoError(t, crashedStore.Close())

	delTime := metav1.NewTime(base.Add(time.Minute))
	pausedDeleting := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "sb-paused-auto",
			Namespace:         "tenant-a",
			UID:               types.UID("uid-paused-auto"),
			DeletionTimestamp: &delTime,
			Finalizers:        []string{assignment.CleanupFinalizer},
		},
		Spec: apiv1alpha2.SandboxSpec{State: apiv1alpha2.SandboxStatePaused},
		Status: apiv1alpha2.SandboxStatus{
			Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePaused},
		},
	}

	k8sClient := newJanitorFakeClient(t, pausedDeleting)
	janitorStore := newJanitorVolumeStore(t, root, "node-a", func() time.Time { return base.Add(2 * time.Minute) })
	volRec := NewVolumeReconcilerWithDriver(k8sClient, janitorStore, janitorStore.Close)

	// Exercise on-demand ReconcileVolume over real Unix domain control socket.
	sockDir, err := os.MkdirTemp("/tmp", "janitor-vol-sock-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "control.sock")
	srv, err := nodecleanup.NewServer(sockPath, nodecleanup.NewHostProcessCleaner(), nodecleanup.WithVolumeReconciler(volRec))
	require.NoError(t, err)
	srvCtx, cancelSrv := context.WithCancel(context.Background())
	srvDone := make(chan error, 1)
	go func() { srvDone <- srv.Serve(srvCtx) }()
	t.Cleanup(func() {
		cancelSrv()
		require.NoError(t, <-srvDone)
		require.NoError(t, srv.Close())
	})

	ncClient := nodecleanup.NewClient(sockPath)
	require.Eventually(t, func() bool {
		return ncClient.ReconcileVolume(ctx, nodecleanup.ReconcileVolumeRequest{
			Namespace:          "tenant-a",
			ClaimName:          "claim-auto",
			ExpectedSandboxUID: "uid-paused-auto",
		}) == nil
	}, time.Second, 10*time.Millisecond)

	_, statErr := os.Stat(janitorStore.Layout().ClaimDir("tenant-a", "claim-auto"))
	assert.ErrorIs(t, statErr, os.ErrNotExist, "autoDelete paused claim must be deleted")

	// Exercise periodic Sweep for the crashed local-node RWO lease.
	require.NoError(t, volRec.Sweep(ctx))
	meta, err := fsimage.ReadMeta(janitorStore.Layout().ClaimMetaPath("tenant-a", "claim-crashed"))
	require.NoError(t, err)
	assert.True(t, meta.NeedsRecovery)
	inv, err := fsimage.ReadLeaseInventory(janitorStore.Layout().ClaimLeasesDir("tenant-a", "claim-crashed"))
	require.NoError(t, err)
	assert.True(t, inv.Empty())
}

func TestVolumeReconcilerLazyFactoryAssembly(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	k8sClient := newJanitorFakeClient(t)

	f := volumefactory.New(volumecatalog.Builtin())
	require.NoError(t, f.RegisterOpener(volumecatalog.DriverKindPOSIX, func(ctx context.Context, cfg volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, error) {
		return posix.Open(ctx, posix.Config{
			MountPath:              cfg.MountPath,
			NodeName:               cfg.NodeName,
			DeliveryMode:           cfg.DeliveryMode,
			ForeignLeaseStaleAfter: cfg.ForeignLeaseStaleAfter,
			CheckMountIsolated:     func(string) (bool, error) { return true, nil },
		})
	}))
	rec := NewVolumeReconciler(k8sClient, f, VolumeReconcilerConfig{
		Driver:    volumecatalog.DriverKindPOSIX,
		MountPath: root,
		NodeName:  "node-a",
	})
	t.Cleanup(func() { require.NoError(t, rec.Close()) })

	// Calling ReconcileVolume on an empty/missing claim lazily opens the POSIX
	// backend via Factory and succeeds idempotently.
	require.NoError(t, rec.ReconcileVolume(ctx, nodecleanup.ReconcileVolumeRequest{
		Namespace: "tenant-a",
		ClaimName: "nonexistent",
	}))
	require.NoError(t, rec.Sweep(ctx))
}

type blockingOrphanDriver struct {
	started chan struct{}
	release chan struct{}
	calls   atomic.Int32
}

func (b *blockingOrphanDriver) ReconcileClaim(context.Context, volumecontract.VolumeClaimReconcileRequest, volumecontract.SandboxLivenessFunc, volumecontract.FastletPodLivenessFunc) (volumecontract.VolumeClaimReconcileResult, error) {
	return volumecontract.VolumeClaimReconcileResult{}, nil
}

func (b *blockingOrphanDriver) ReconcileOrphans(context.Context, volumecontract.SandboxLivenessFunc, volumecontract.FastletPodLivenessFunc) error {
	if b.calls.Add(1) == 1 {
		close(b.started)
	}
	<-b.release
	return nil
}

func TestJanitorRunVolumeSweepSingleFlightAndShutdownJoin(t *testing.T) {
	driver := &blockingOrphanDriver{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	var closed atomic.Bool
	volRec := NewVolumeReconcilerWithDriver(newJanitorFakeClient(t), driver, func() error {
		closed.Store(true)
		return nil
	})

	j := NewJanitor(fake.NewSimpleClientset(), nil, "node-a")
	j.ScanInterval = time.Hour
	j.VolumeReconciler = volRec
	j.VolumeSweepInterval = 10 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- j.Run(ctx) }()

	select {
	case <-driver.started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial volume sweep to start")
	}

	// Let several ticker periods fire while the first sweep is still blocked;
	// single-flight TryLock must prevent overlapping sweeps from piling up.
	time.Sleep(60 * time.Millisecond)
	assert.Equal(t, int32(1), driver.calls.Load())

	// Cancel Run while sweep is still in flight; Run must wait for it before returning.
	cancel()
	select {
	case err := <-runDone:
		t.Fatalf("Janitor.Run returned early while volume sweep was still in flight: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(driver.release)
	select {
	case err := <-runDone:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Janitor.Run to exit after sweep completed")
	}
	require.NoError(t, volRec.Close())
	assert.True(t, closed.Load())
}

type blockingScanBackend struct {
	started chan struct{}
	release chan struct{}
	calls   atomic.Int32
}

func (*blockingScanBackend) Name() ResourceBackend { return BackendLinuxNetwork }

func (b *blockingScanBackend) Scan(context.Context) ([]ResourceIdentity, error) {
	if b.calls.Add(1) == 1 {
		close(b.started)
	}
	<-b.release
	return nil, nil
}

func (*blockingScanBackend) Cleanup(context.Context, ResourceIdentity) error { return nil }

type countingOrphanDriver struct {
	calls atomic.Int32
}

func (*countingOrphanDriver) ReconcileClaim(context.Context, volumecontract.VolumeClaimReconcileRequest, volumecontract.SandboxLivenessFunc, volumecontract.FastletPodLivenessFunc) (volumecontract.VolumeClaimReconcileResult, error) {
	return volumecontract.VolumeClaimReconcileResult{}, nil
}

func (c *countingOrphanDriver) ReconcileOrphans(context.Context, volumecontract.SandboxLivenessFunc, volumecontract.FastletPodLivenessFunc) error {
	c.calls.Add(1)
	return nil
}

func TestJanitorSlowScanDoesNotStarveVolumeSweep(t *testing.T) {
	scanBackend := &blockingScanBackend{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	sweepDriver := &countingOrphanDriver{}
	volRec := NewVolumeReconcilerWithDriver(newJanitorFakeClient(t), sweepDriver, nil)

	j := NewJanitor(fake.NewSimpleClientset(), nil, "node-a")
	j.AddBackend(scanBackend)
	j.ScanInterval = 15 * time.Millisecond
	j.VolumeReconciler = volRec
	j.VolumeSweepInterval = 15 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- j.Run(ctx) }()

	select {
	case <-scanBackend.started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial node resource scan to start")
	}

	// While the initial node-resource scan remains completely stalled past
	// multiple ScanInterval and VolumeSweepInterval ticks, periodic volume
	// sweeps must continue firing on schedule and overlapping periodic scans
	// must not pile up.
	require.Eventually(t, func() bool {
		return sweepDriver.calls.Load() >= 4
	}, 2*time.Second, 5*time.Millisecond)
	assert.Equal(t, int32(1), scanBackend.calls.Load())

	// Cancel Run while Scan is still in flight; Run must wait for Scan to exit.
	cancel()
	select {
	case err := <-runDone:
		t.Fatalf("Janitor.Run returned early while node scan was still in flight: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(scanBackend.release)
	select {
	case err := <-runDone:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Janitor.Run to exit after stalled scan completed")
	}
}

type fakeAutoReconcilerDriver struct {
	kind  volumecontract.DriverKind
	calls *atomic.Int32
}

func (f *fakeAutoReconcilerDriver) Name() volumecontract.DriverKind { return f.kind }
func (f *fakeAutoReconcilerDriver) Prepare(context.Context, fastletapi.SandboxIdentity, volumecontract.VolumeRequest) (volumecontract.PreparedVolume, error) {
	return volumecontract.PreparedVolume{}, nil
}
func (f *fakeAutoReconcilerDriver) MarkMounted(context.Context, fastletapi.SandboxIdentity, string) error {
	return nil
}
func (f *fakeAutoReconcilerDriver) SyncPause(context.Context, fastletapi.SandboxIdentity, string) (volumecontract.PausedVolumeHandle, error) {
	return volumecontract.PausedVolumeHandle{}, nil
}
func (f *fakeAutoReconcilerDriver) PrepareResume(context.Context, fastletapi.SandboxIdentity, volumecontract.PausedVolumeHandle) (volumecontract.PreparedVolume, error) {
	return volumecontract.PreparedVolume{}, nil
}
func (f *fakeAutoReconcilerDriver) Recover(context.Context, fastletapi.SandboxIdentity, volumecontract.PersistedVolumeAttachment) (volumecontract.PreparedVolume, error) {
	return volumecontract.PreparedVolume{}, nil
}
func (f *fakeAutoReconcilerDriver) Release(context.Context, fastletapi.SandboxIdentity, string, volumecontract.ReleaseOptions) error {
	return nil
}
func (f *fakeAutoReconcilerDriver) ReconcileClaim(context.Context, volumecontract.VolumeClaimReconcileRequest, volumecontract.SandboxLivenessFunc, volumecontract.FastletPodLivenessFunc) (volumecontract.VolumeClaimReconcileResult, error) {
	f.calls.Add(1)
	return volumecontract.VolumeClaimReconcileResult{}, nil
}
func (f *fakeAutoReconcilerDriver) ReconcileOrphans(context.Context, volumecontract.SandboxLivenessFunc, volumecontract.FastletPodLivenessFunc) error {
	f.calls.Add(1)
	return nil
}

func TestVolumeReconcilerAutoDriverDoesNotCacheDegradedAndReResolvesOnMountChange(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()

	var currentFS atomic.Int64
	currentFS.Store(0xEF53) // host ext4 before shared mount arrives

	var posixOpens, posixCloses, posixCalls atomic.Int32
	var juiceOpens, juiceCloses, juiceCalls atomic.Int32
	var nfsOpens, nfsCalls atomic.Int32

	cat, err := volumecatalog.New(
		volumecatalog.DriverDefinition{
			Kind:     volumecatalog.DriverKindJuiceFS,
			Priority: volumecatalog.DefaultPrioritySpecialized,
			MatchAuto: func(_ context.Context, _ volumecatalog.ProbeInput) (bool, error) {
				return currentFS.Load() == volumecatalog.FUSESuperMagic, nil
			},
		},
		volumecatalog.DriverDefinition{
			Kind:     volumecatalog.DriverKindNFS4,
			Priority: volumecatalog.DefaultPrioritySpecialized,
			MatchAuto: func(_ context.Context, _ volumecatalog.ProbeInput) (bool, error) {
				return currentFS.Load() == volumecatalog.NFSSuperMagic, nil
			},
		},
		volumecatalog.DriverDefinition{
			Kind:     volumecatalog.DriverKindPOSIX,
			Priority: volumecatalog.DefaultPriorityPOSIXFallback,
			MatchAuto: func(_ context.Context, _ volumecatalog.ProbeInput) (bool, error) {
				return currentFS.Load() == 0xEF53, nil
			},
		},
	)
	require.NoError(t, err)

	fac := volumefactory.New(cat)
	require.NoError(t, fac.RegisterOpener(volumecatalog.DriverKindPOSIX, func(context.Context, volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, error) {
		posixOpens.Add(1)
		return volumecontract.AssembledVolumeBackend{
			Driver: &fakeAutoReconcilerDriver{kind: volumecatalog.DriverKindPOSIX, calls: &posixCalls},
			Probe: func(context.Context) volumecontract.CapabilityReport {
				return volumecontract.CapabilityReport{
					Driver:  volumecatalog.DriverKindPOSIX,
					State:   volumecontract.CapabilityDegraded,
					Reason:  "MountPointNotIsolated",
					Message: "host root fs before shared mount arrives",
				}
			},
			Close: func() error { posixCloses.Add(1); return nil },
		}, nil
	}))
	require.NoError(t, fac.RegisterOpener(volumecatalog.DriverKindJuiceFS, func(context.Context, volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, error) {
		juiceOpens.Add(1)
		return volumecontract.AssembledVolumeBackend{
			Driver: &fakeAutoReconcilerDriver{kind: volumecatalog.DriverKindJuiceFS, calls: &juiceCalls},
			Probe: func(context.Context) volumecontract.CapabilityReport {
				return volumecontract.CapabilityReport{Driver: volumecatalog.DriverKindJuiceFS, State: volumecontract.CapabilityReady}
			},
			Close: func() error { juiceCloses.Add(1); return nil },
		}, nil
	}))
	require.NoError(t, fac.RegisterOpener(volumecatalog.DriverKindNFS4, func(context.Context, volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, error) {
		nfsOpens.Add(1)
		return volumecontract.AssembledVolumeBackend{
			Driver: &fakeAutoReconcilerDriver{kind: volumecatalog.DriverKindNFS4, calls: &nfsCalls},
			Probe: func(context.Context) volumecontract.CapabilityReport {
				return volumecontract.CapabilityReport{Driver: volumecatalog.DriverKindNFS4, State: volumecontract.CapabilityReady}
			},
			Close: func() error { return nil },
		}, nil
	}))

	rec := NewVolumeReconciler(newJanitorFakeClient(t), fac, VolumeReconcilerConfig{
		Driver:    volumecontract.DriverKindAuto,
		MountPath: root,
		NodeName:  "node-a",
	})
	rec.statFS = func(string) (int64, error) { return currentFS.Load(), nil }
	t.Cleanup(func() { require.NoError(t, rec.Close()) })

	// 1. Before JuiceFS mounts, degraded posix must NOT be cached and must be closed.
	err = rec.ReconcileVolume(ctx, nodecleanup.ReconcileVolumeRequest{Namespace: "tenant-a", ClaimName: "vol-1"})
	require.ErrorIs(t, err, volumecontract.ErrVolumeCapabilityUnavailable)
	assert.Equal(t, int32(1), posixOpens.Load())
	assert.Equal(t, int32(1), posixCloses.Load())
	assert.Equal(t, int32(0), posixCalls.Load())

	// 2. JuiceFS mount arrives -> auto-detection resolves and caches juicefs driver.
	currentFS.Store(volumecatalog.FUSESuperMagic)
	require.NoError(t, rec.ReconcileVolume(ctx, nodecleanup.ReconcileVolumeRequest{Namespace: "tenant-a", ClaimName: "vol-1"}))
	require.NoError(t, rec.ReconcileVolume(ctx, nodecleanup.ReconcileVolumeRequest{Namespace: "tenant-a", ClaimName: "vol-2"}))
	assert.Equal(t, int32(1), juiceOpens.Load(), "ready auto driver should be cached while fsType is unchanged")
	assert.Equal(t, int32(2), juiceCalls.Load())
	assert.Equal(t, int32(0), posixCalls.Load())

	// 3. Mount filesystem type changes -> old juicefs driver is closed and re-resolved to nfs4.
	currentFS.Store(volumecatalog.NFSSuperMagic)
	require.NoError(t, rec.ReconcileVolume(ctx, nodecleanup.ReconcileVolumeRequest{Namespace: "tenant-a", ClaimName: "vol-3"}))
	assert.Equal(t, int32(1), juiceCloses.Load())
	assert.Equal(t, int32(1), nfsOpens.Load())
	assert.Equal(t, int32(1), nfsCalls.Load())
}
