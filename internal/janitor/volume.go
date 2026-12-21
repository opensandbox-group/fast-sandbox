package janitor

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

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
	AllowRootDevice        bool
	IOEngine               string
	ForeignLeaseStaleAfter time.Duration
}

// VolumeReconciler bridges NodeJanitor's uncached Sandbox GET authority with
// the active VolumeDriver's VolumeOrphanReconciler implementation.
type VolumeReconciler struct {
	k8sClient client.Reader
	factory   *volumefactory.Factory
	cfg       VolumeReconcilerConfig

	mu         sync.Mutex
	closed     bool
	reconciler volumecontract.VolumeOrphanReconciler
	closeFn    func() error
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
	}, v.isSandboxAlive)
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
	return reconciler.ReconcileOrphans(ctx, v.isSandboxAlive)
}

func (v *VolumeReconciler) ensureDriver(ctx context.Context) (volumecontract.VolumeOrphanReconciler, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return nil, errors.New("volume orphan reconciler is closed")
	}
	if v.reconciler != nil {
		return v.reconciler, nil
	}
	if v.cfg.MountPath == "" {
		return nil, fmt.Errorf("%w: volume mount path is not configured", volumecontract.ErrVolumeCapabilityUnavailable)
	}
	assembled, report, err := v.factory.OpenVolumeBackend(ctx, volumefactory.BackendConfig{
		Driver:                 v.cfg.Driver,
		MountPath:              v.cfg.MountPath,
		NodeName:               v.cfg.NodeName,
		DeliveryMode:           v.cfg.DeliveryMode,
		AllowRootDevice:        v.cfg.AllowRootDevice,
		IOEngine:               v.cfg.IOEngine,
		ForeignLeaseStaleAfter: v.cfg.ForeignLeaseStaleAfter,
	})
	if err != nil {
		return nil, fmt.Errorf("open volume backend (state=%s reason=%s): %w", report.State, report.Reason, err)
	}
	orphanReconciler, ok := assembled.Driver.(volumecontract.VolumeOrphanReconciler)
	if !ok {
		if assembled.Close != nil {
			_ = assembled.Close()
		}
		return nil, fmt.Errorf("%w: driver %q does not implement VolumeOrphanReconciler", volumecontract.ErrUnsupportedDriver, assembled.Driver.Name())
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
