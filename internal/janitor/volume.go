package janitor

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/lifecycle"
	"fast-sandbox/internal/nodecleanup"
	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	volumefactory "fast-sandbox/internal/volume/factory"
	"fast-sandbox/internal/volume/fsimage"
)

// DefaultVolumeSweepInterval is the node-sharded periodic orphan lease sweep
// cadence executed by NodeJanitor when runtime.volumeStore is enabled.
const DefaultVolumeSweepInterval = 5 * time.Minute

// VolumeReconcilerConfig configures NodeJanitor's shared-filesystem volume
// orphan reconciler using the exact driver/lock primitive active on this node.
type VolumeReconcilerConfig struct {
	Driver                 volumecontract.DriverKind
	MountPath              string
	NodeName               string
	DeliveryMode           string
	ForeignLeaseStaleAfter time.Duration
}

// VolumeReconciler bridges NodeJanitor's uncached Sandbox GET authority with
// the active VolumeDriver's VolumeOrphanReconciler implementation.
type VolumeReconciler struct {
	k8sClient client.Reader
	factory   *volumefactory.Factory
	cfg       VolumeReconcilerConfig
	statFS    func(string) (int64, error)

	mu           sync.Mutex
	closed       bool
	reconciler   volumecontract.VolumeOrphanReconciler
	closeFn      func() error
	cachedFSType int64
	hasFSType    bool
}

var _ nodecleanup.VolumeReconciler = (*VolumeReconciler)(nil)

// NewVolumeReconciler constructs a VolumeReconciler that lazily assembles the
// node's VolumeDriver through factory so transient mount unavailability or
// CapabilityDegraded states never crash-loop NodeJanitor.
func NewVolumeReconciler(k8sClient client.Reader, factory *volumefactory.Factory, cfg VolumeReconcilerConfig) *VolumeReconciler {
	if factory == nil {
		factory = volumefactory.New(volumecatalog.Builtin())
	}
	return &VolumeReconciler{
		k8sClient: k8sClient,
		factory:   factory,
		cfg:       cfg,
		statFS:    fsimage.StatFSType,
	}
}

// NewVolumeReconcilerWithDriver constructs a VolumeReconciler backed by a
// pre-assembled VolumeOrphanReconciler (primarily for unit tests).
func NewVolumeReconcilerWithDriver(k8sClient client.Reader, reconciler volumecontract.VolumeOrphanReconciler, closeFn func() error) *VolumeReconciler {
	return &VolumeReconciler{
		k8sClient:  k8sClient,
		reconciler: reconciler,
		closeFn:    closeFn,
	}
}

// Close releases any opened volume backend resources.
func (v *VolumeReconciler) Close() error {
	if v == nil {
		return nil
	}
	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return nil
	}
	v.closed = true
	closeFn := v.closeFn
	v.closeFn = nil
	v.reconciler = nil
	v.mu.Unlock()
	if closeFn != nil {
		return closeFn()
	}
	return nil
}

// ReconcileVolume executes on-demand fenced dead-lease verification and
// reclamation for a single (namespace, claimName) over NodeJanitor's control
// channel.
func (v *VolumeReconciler) ReconcileVolume(ctx context.Context, req nodecleanup.ReconcileVolumeRequest) error {
	if v == nil {
		return errors.New("volume orphan reconciler is not configured")
	}
	reconciler, err := v.ensureDriver(ctx)
	if err != nil {
		return err
	}
	res, err := reconciler.ReconcileClaim(ctx, volumecontract.VolumeClaimReconcileRequest{
		Namespace:          req.Namespace,
		ClaimName:          req.ClaimName,
		ExpectedSandboxUID: req.ExpectedSandboxUID,
	}, v.isSandboxAlive, v.isFastletPodAlive)
	if err != nil {
		return err
	}
	if res.ReclaimedLeases > 0 || res.MarkedRecovery || res.DeletedClaim {
		klog.InfoS("reconciled orphan volume claim",
			"namespace", req.Namespace,
			"claimName", req.ClaimName,
			"expectedSandboxUID", req.ExpectedSandboxUID,
			"reclaimedLeases", res.ReclaimedLeases,
			"markedRecovery", res.MarkedRecovery,
			"deletedClaim", res.DeletedClaim)
	}
	return nil
}

// Sweep executes one node-sharded periodic orphan sweep across all claims.
func (v *VolumeReconciler) Sweep(ctx context.Context) error {
	if v == nil {
		return nil
	}
	reconciler, err := v.ensureDriver(ctx)
	if err != nil {
		return err
	}
	return reconciler.ReconcileOrphans(ctx, v.isSandboxAlive, v.isFastletPodAlive)
}

func (v *VolumeReconciler) ensureDriver(ctx context.Context) (volumecontract.VolumeOrphanReconciler, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return nil, errors.New("volume orphan reconciler is closed")
	}
	if reusable, ok := v.reusableDriverLocked(); ok {
		return reusable, nil
	}
	if v.cfg.MountPath == "" {
		return nil, fmt.Errorf("%w: volume mount path is not configured", volumecontract.ErrVolumeCapabilityUnavailable)
	}
	return v.openAndCacheDriverLocked(ctx)
}

func isAutoVolumeDriver(kind volumecontract.DriverKind) bool {
	return kind == "" || kind == volumecontract.DriverKindAuto
}

func (v *VolumeReconciler) statFSFunc() func(string) (int64, error) {
	if v.statFS != nil {
		return v.statFS
	}
	return fsimage.StatFSType
}

func (v *VolumeReconciler) resetDriverLocked() {
	if v.closeFn != nil {
		if err := v.closeFn(); err != nil {
			klog.ErrorS(err, "Failed to close previous auto-detected volume backend before re-resolving")
		}
	}
	v.reconciler = nil
	v.closeFn = nil
	v.cachedFSType = 0
	v.hasFSType = false
}

func (v *VolumeReconciler) reusableDriverLocked() (volumecontract.VolumeOrphanReconciler, bool) {
	if v.reconciler == nil {
		return nil, false
	}
	// Pre-injected drivers (factory == nil) and explicit concrete drivers keep
	// their uniform lock primitive across transient degradations.
	if v.factory == nil || !isAutoVolumeDriver(v.cfg.Driver) {
		return v.reconciler, true
	}
	fsType, err := v.statFSFunc()(v.cfg.MountPath)
	if err == nil && v.hasFSType && fsType == v.cachedFSType {
		return v.reconciler, true
	}
	v.resetDriverLocked()
	return nil, false
}

func (v *VolumeReconciler) openAndCacheDriverLocked(ctx context.Context) (volumecontract.VolumeOrphanReconciler, error) {
	autoDriver := isAutoVolumeDriver(v.cfg.Driver)
	var fsTypeBefore int64
	if autoDriver {
		var statErr error
		fsTypeBefore, statErr = v.statFSFunc()(v.cfg.MountPath)
		if statErr != nil {
			return nil, fmt.Errorf("%w: statfs volume mount %q: %w", volumecontract.ErrVolumeCapabilityUnavailable, v.cfg.MountPath, statErr)
		}
	}
	assembled, report, err := v.factory.OpenVolumeBackend(ctx, volumefactory.BackendConfig{
		Driver:                 v.cfg.Driver,
		MountPath:              v.cfg.MountPath,
		NodeName:               v.cfg.NodeName,
		DeliveryMode:           v.cfg.DeliveryMode,
		ForeignLeaseStaleAfter: v.cfg.ForeignLeaseStaleAfter,
	})
	if err != nil {
		return nil, fmt.Errorf("open volume backend (state=%s reason=%s): %w", report.State, report.Reason, err)
	}
	// Never cache a degraded auto-detected driver: when the shared mount (such
	// as JuiceFS) arrives later, caching a fallback posix OFD store would use a
	// different lock table than the active runtime driver's flock.
	if autoDriver && report.State != volumecontract.CapabilityReady {
		if assembled.Close != nil {
			_ = assembled.Close()
		}
		return nil, fmt.Errorf("%w: auto-detected volume driver %q is %s (%s): %s",
			volumecontract.ErrVolumeCapabilityUnavailable, report.Driver, report.State, report.Reason, report.Message)
	}
	orphanReconciler, ok := assembled.Driver.(volumecontract.VolumeOrphanReconciler)
	if !ok {
		if assembled.Close != nil {
			_ = assembled.Close()
		}
		return nil, fmt.Errorf("%w: driver %q does not implement VolumeOrphanReconciler", volumecontract.ErrUnsupportedDriver, assembled.Driver.Name())
	}
	if autoDriver {
		fsTypeAfter, statErr := v.statFSFunc()(v.cfg.MountPath)
		if statErr != nil || fsTypeAfter != fsTypeBefore {
			if assembled.Close != nil {
				_ = assembled.Close()
			}
			return nil, fmt.Errorf("%w: volume mount %q changed during auto-detection", volumecontract.ErrVolumeCapabilityUnavailable, v.cfg.MountPath)
		}
		v.cachedFSType = fsTypeAfter
		v.hasFSType = true
	}
	v.reconciler = orphanReconciler
	v.closeFn = assembled.Close
	return v.reconciler, nil
}

// isSandboxAlive performs a direct uncached Kubernetes API GET on
// (namespace, sandboxName) using firecracker-runtime's existing ["get", "list"]
// RBAC (zero watch expansion).
//
// Returns (false, nil) iff:
//   - Sandbox returns 404 NotFound, OR
//   - Sandbox has a different UID, OR
//   - Sandbox is deleting with no active Fastlet assignment/placement and no
//     in-flight expiration cleanup annotations (covering unassigned Paused,
//     resuming/publishing/failed-from-checkpoint, PausedExpired, and Reset
//     deletes symmetrically with SandboxReconciler).
//
// Any API or annotation-parse error fails closed by returning non-nil error.
func (v *VolumeReconciler) isSandboxAlive(ctx context.Context, namespace, sandboxName, sandboxUID string) (bool, error) {
	if v.k8sClient == nil {
		return false, errors.New("Sandbox Kubernetes client is not configured")
	}
	if namespace == "" || sandboxName == "" {
		return false, errors.New("sandbox namespace and name are required for volume lease verification")
	}

	var sb apiv1alpha2.Sandbox
	err := v.k8sClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: sandboxName}, &sb)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("get Sandbox %s/%s: %w", namespace, sandboxName, err)
	}
	if string(sb.UID) != sandboxUID {
		return false, nil
	}
	if sb.DeletionTimestamp != nil {
		envelope, envErr := assignment.AssignmentFromAnnotation(&sb)
		if envErr != nil {
			return false, fmt.Errorf("parse assignment annotation on deleting Sandbox %s/%s: %w", namespace, sandboxName, envErr)
		}
		unassigned := envelope == nil && sb.Status.Placement.FastletName == ""
		expirationInFlight := sb.Annotations[lifecycle.AnnotationExpiration] != "" ||
			sb.Annotations[lifecycle.AnnotationExpirationCleanup] != ""
		if unassigned && !expirationInFlight {
			return false, nil
		}
	}
	return true, nil
}

// isFastletPodAlive checks via uncached Pod LIST in namespace whether the
// Fastlet Pod with fastletPodUID still exists in a non-terminal phase.
// Terminating Pods that have not yet reached PodSucceeded/PodFailed remain
// alive so contended ROX reclamation waits until container teardown completes.
func (v *VolumeReconciler) isFastletPodAlive(ctx context.Context, namespace, fastletPodUID string) (bool, error) {
	if v.k8sClient == nil {
		return false, errors.New("Kubernetes client is not configured")
	}
	if namespace == "" || fastletPodUID == "" {
		return false, errors.New("pod namespace and UID are required for Fastlet Pod liveness verification")
	}

	var pods corev1.PodList
	if err := v.k8sClient.List(ctx, &pods, client.InNamespace(namespace)); err != nil {
		return false, fmt.Errorf("list Pods in namespace %s: %w", namespace, err)
	}
	for index := range pods.Items {
		pod := &pods.Items[index]
		if string(pod.UID) != fastletPodUID {
			continue
		}
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			return false, nil
		}
		return true, nil
	}
	return false, nil
}
