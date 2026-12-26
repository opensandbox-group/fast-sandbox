package containerd

import (
	"context"
	"errors"
	"fmt"
	"syscall"
	"time"

	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/core/containers"
	"github.com/containerd/containerd/v2/pkg/cio"
	"github.com/containerd/errdefs"
	"k8s.io/klog/v2"

	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// sandboxTeardown is the ownership scope of one UID-level teardown. The
// anchor is the durable record that a teardown was requested: it is marked
// Deleting before the first destructive step and removed only after every
// cleanup step is verified, so a crash at any point leaves a record that the
// next delete or restart recovery converges.
type sandboxTeardown struct {
	sandboxID string
	anchor    *ownerAnchor
	identity  *fastletapi.SandboxIdentity
	owner     fastletnetwork.Owner
}

func (s *sandboxTeardown) localIdentity() *fastletapi.SandboxIdentity {
	if s.anchor != nil {
		return &s.anchor.Identity
	}
	return s.identity
}

// deleteSandboxLocked performs the teardown with the UID lifecycle lock held.
func (r *BackendRuntime) deleteSandboxLocked(ctx context.Context, sandboxID string) error {
	scope, err := r.prepareSandboxTeardown(ctx, sandboxID)
	if err != nil {
		return err
	}
	return r.teardownSandboxLocked(ctx, scope)
}

// prepareSandboxTeardown resolves the ownership scope of a UID-level teardown
// and durably marks it Deleting before any destructive step. The anchor is
// aligned to the observable live attempt first, so a stale anchor can never
// point the release or the per-UID cleanup at the wrong incarnation. The
// caller holds the UID lifecycle lock.
func (r *BackendRuntime) prepareSandboxTeardown(ctx context.Context, sandboxID string) (*sandboxTeardown, error) {
	store := r.anchorStore()
	anchor, err := store.load(sandboxID)
	if err != nil {
		return nil, err
	}
	slot, hasSlot := r.lookupNetworkSlot(sandboxID)

	scope := &sandboxTeardown{sandboxID: sandboxID}
	if hasSlot {
		scope.owner = slot.Owner
	}
	live, err := r.loadSandboxMetadata(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	var localIdentity fastletapi.SandboxIdentity
	if anchor != nil {
		localIdentity = anchor.Identity
	} else if hasSlot {
		localIdentity = identityFromOwner(slot.Owner, r.fastletPodUID)
	}
	if localIdentity.SandboxUID != "" && r.isNewerForeignGPUContainer(live, localIdentity) {
		live = nil
	}
	switch {
	case live != nil:
		if anchor == nil || !sameAnchorAttempt(anchor.Identity, live.Config.Identity) {
			// Re-anchor to the observed attempt: only its identity may drive
			// the release and cleanup steps below.
			anchor = &ownerAnchor{
				Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive,
				Identity: live.Config.Identity, Allocation: live.Allocation,
			}
		}
	case hasSlot:
		if anchor == nil {
			anchor = &ownerAnchor{
				Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive,
				Identity: identityFromOwner(slot.Owner, r.fastletPodUID), Allocation: allocationFromSlot(slot),
			}
		}
	case anchor == nil:
		if r.gpuManager != nil {
			lease, hasLease, leaseErr := r.lookupGPULease(sandboxID)
			if leaseErr != nil {
				return nil, fmt.Errorf("lookup GPU lease: %w", leaseErr)
			}
			if hasLease && lease.Owner.FastletPodUID == r.fastletPodUID {
				owner := lease.Owner
				scope.identity = &owner
			}
		}
		// Nothing is owned at UID level beyond what the containerd teardown
		// verifies itself; there is no ownership to persist.
		return scope, nil
	}
	if scope.owner.SandboxUID == "" {
		scope.owner = r.ownerFromIdentity(anchor.Identity)
	}
	scope.anchor = anchor
	if anchor.Phase != ownerAnchorPhaseDeleting {
		anchor.Phase = ownerAnchorPhaseDeleting
		if err := store.save(anchor); err != nil {
			return nil, fmt.Errorf("persist Deleting owner anchor for sandbox %q: %w", sandboxID, err)
		}
	}
	return scope, nil
}

// teardownSandboxLocked executes the shared teardown chain reused by
// DeleteSandbox, EnsureSandbox replacement, and recovery convergence: the
// containerd container and snapshot, residual runtime processes, the Sandbox
// cgroup, Infra instances, and the network slot release. The caller holds the
// UID lifecycle lock. Failures after containerd cleanup are collected so one
// failing step does not hide another; the anchor, when present, is removed
// only when every step is confirmed, keeping the teardown retryable.
func (r *BackendRuntime) teardownSandboxLocked(ctx context.Context, scope *sandboxTeardown) error {
	if err := r.deleteContainerdSandbox(ctx, scope.sandboxID, scope.localIdentity()); err != nil {
		return err
	}
	var cleanupErrs []error
	if err := r.reconcileGPULeaseForTeardown(ctx, scope); err != nil {
		cleanupErrs = append(cleanupErrs, err)
	}
	if r.infraMgr != nil {
		if scope.anchor != nil {
			if err := r.infraMgr.RemoveInstance(&fastletapi.RuntimeSandboxConfig{Identity: scope.anchor.Identity}); err != nil {
				cleanupErrs = append(cleanupErrs, fmt.Errorf("remove Infra instance state: %w", err))
			}
		} else if err := r.infraMgr.RemoveSandboxInstances(scope.sandboxID); err != nil {
			cleanupErrs = append(cleanupErrs, fmt.Errorf("remove Infra instance state: %w", err))
		}
	}
	if r.networkManager != nil && scope.owner.SandboxUID != "" {
		if err := r.networkManager.Release(ctx, scope.owner); err != nil {
			cleanupErrs = append(cleanupErrs, fmt.Errorf("release network slot: %w", err))
		}
	}
	if len(cleanupErrs) > 0 {
		return errors.Join(cleanupErrs...)
	}
	if scope.anchor != nil {
		if err := r.anchorStore().remove(scope.sandboxID); err != nil {
			return err
		}
		klog.FromContext(ctx).Info("removed owner anchor after verified Sandbox teardown",
			"sandboxUID", scope.sandboxID,
			"instanceGeneration", scope.anchor.Identity.InstanceGeneration,
			"assignmentAttempt", scope.anchor.Identity.AssignmentAttempt,
			"slotID", scope.anchor.Allocation.Network.SlotID)
	}
	return nil
}

var errOwnedByNewerForeignGPU = errors.New("sandbox UID is now owned by a newer foreign GPU attempt")

func (r *BackendRuntime) reconcileGPULeaseForTeardown(ctx context.Context, scope *sandboxTeardown) error {
	lease, hasGPULease, err := r.lookupGPULease(scope.sandboxID)
	if err != nil {
		return fmt.Errorf("lookup GPU lease: %w", err)
	}
	if !hasGPULease {
		return nil
	}
	if lease.Owner.FastletPodUID != r.fastletPodUID {
		var local *fastletapi.SandboxIdentity
		if scope.anchor != nil {
			local = &scope.anchor.Identity
		}
		return r.reconcileForeignGPULease(ctx, lease, local)
	}
	if scope.anchor != nil && !lease.MatchesOwner(scope.anchor.Identity) {
		return errors.New("GPU lease belongs to a different runtime instance")
	}
	if err := r.releaseGPULease(ctx, lease); err != nil {
		return fmt.Errorf("release GPU lease: %w", err)
	}
	return nil
}

func (r *BackendRuntime) deleteContainerdSandbox(ctx context.Context, sandboxID string, localIdentity *fastletapi.SandboxIdentity) error {
	ctx = r.withNamespace(ctx)
	var validate func(containers.Container) error
	if r.gpuManager != nil {
		validate = func(info containers.Container) error {
			if info.Labels["fast-sandbox.io/gpu-devices"] != "" && info.Labels["fast-sandbox.io/fastlet-uid"] != r.fastletPodUID {
				if localIdentity != nil {
					if meta, metaErr := sandboxMetadataFromInfo(sandboxID, info); metaErr == nil && r.isNewerForeignGPUContainer(meta, *localIdentity) {
						return errOwnedByNewerForeignGPU
					}
				}
				return errors.New("cannot delete a GPU runtime owned by another Fastlet")
			}
			return nil
		}
	}
	if err := ensureContainerdSandboxAbsent(
		ctx,
		containerdDeleteClient{
			client:      r.client,
			snapshotter: r.snapshotter(),
			validate:    validate,
		},
		sandboxID,
		sandboxSnapshotName(sandboxID, localIdentity, r.gpuManager != nil),
		waitStopTimeout,
	); err != nil {
		return err
	}
	if err := r.ensureResidualProcessAbsent(ctx, sandboxID); err != nil {
		return err
	}
	if r.podCgroup != nil {
		if err := r.podCgroup.RemoveSandboxGroups(podcgroup.HostRoot, sandboxID); err != nil {
			return fmt.Errorf("remove Sandbox cgroup: %w", err)
		}
	}
	return nil
}

// containerdDeleteBackend is deliberately narrower than containerd.Client so
// the deletion state machine can be verified without a live containerd daemon.
type containerdDeleteBackend interface {
	LoadContainer(context.Context, string) (containerdDeleteContainer, error)
	RemoveSnapshot(context.Context, string) error
	StatSnapshot(context.Context, string) error
}

type containerdDeleteContainer interface {
	SnapshotKey() string
	Task(context.Context) (containerdDeleteTask, error)
	Delete(context.Context) error
}

type containerdDeleteTask interface {
	Status(context.Context) (containerd.Status, error)
	Wait(context.Context) (<-chan containerd.ExitStatus, error)
	Kill(context.Context, syscall.Signal) error
	Delete(context.Context) error
}

type containerdDeleteClient struct {
	client      *containerd.Client
	snapshotter string
	validate    func(containers.Container) error
}

func (b containerdDeleteClient) LoadContainer(ctx context.Context, id string) (containerdDeleteContainer, error) {
	c, err := b.client.LoadContainer(ctx, id)
	if err != nil {
		return nil, err
	}
	info, err := c.Info(ctx, containerd.WithoutRefreshedMetadata)
	if err != nil {
		return nil, err
	}
	if b.validate != nil {
		if err := b.validate(info); err != nil {
			return nil, err
		}
	}
	return containerdDeleteContainerAdapter{container: c, snapshotKey: info.SnapshotKey}, nil
}

func (b containerdDeleteClient) RemoveSnapshot(ctx context.Context, name string) error {
	return b.client.SnapshotService(b.snapshotter).Remove(ctx, name)
}

func (b containerdDeleteClient) StatSnapshot(ctx context.Context, name string) error {
	_, err := b.client.SnapshotService(b.snapshotter).Stat(ctx, name)
	return err
}

type containerdDeleteContainerAdapter struct {
	container   containerd.Container
	snapshotKey string
}

func (c containerdDeleteContainerAdapter) SnapshotKey() string {
	return c.snapshotKey
}

func (c containerdDeleteContainerAdapter) Task(ctx context.Context) (containerdDeleteTask, error) {
	task, err := c.container.Task(ctx, cio.Load)
	if err != nil {
		return nil, err
	}
	return containerdDeleteTaskAdapter{task: task}, nil
}

func (c containerdDeleteContainerAdapter) Delete(ctx context.Context) error {
	return c.container.Delete(ctx, containerd.WithSnapshotCleanup)
}

type containerdDeleteTaskAdapter struct {
	task containerd.Task
}

func (t containerdDeleteTaskAdapter) Status(ctx context.Context) (containerd.Status, error) {
	return t.task.Status(ctx)
}

func (t containerdDeleteTaskAdapter) Wait(ctx context.Context) (<-chan containerd.ExitStatus, error) {
	return t.task.Wait(ctx)
}

func (t containerdDeleteTaskAdapter) Kill(ctx context.Context, signal syscall.Signal) error {
	return t.task.Kill(ctx, signal)
}

func (t containerdDeleteTaskAdapter) Delete(ctx context.Context) error {
	_, err := t.task.Delete(ctx, containerd.WithProcessKill)
	return err
}

// ensureContainerdSandboxAbsent treats deletion as an ensure-absent state
// transition. Intermediate cleanup errors do not keep a Sandbox finalizer
// alive when final verification proves both runtime objects are gone.
func ensureContainerdSandboxAbsent(
	ctx context.Context,
	backend containerdDeleteBackend,
	sandboxID string,
	snapshotName string,
	gracePeriod time.Duration,
) error {
	container, err := backend.LoadContainer(ctx, sandboxID)
	foreignTakeover := errors.Is(err, errOwnedByNewerForeignGPU)
	if err != nil && !errdefs.IsNotFound(err) && !foreignTakeover {
		// An unknown load failure does not prove absence. Removing the snapshot in
		// this state could damage a container which is still live but unreadable.
		return fmt.Errorf("load container %q before deletion: %w", sandboxID, err)
	}
	if foreignTakeover && snapshotName == snapShotName(sandboxID) {
		return nil
	}

	var cleanupErrs []error
	targetSnapshot := snapshotName
	if err == nil {
		if key := container.SnapshotKey(); key != "" {
			targetSnapshot = key
		}
		cleanupErrs = append(cleanupErrs, deleteContainerdTask(ctx, container, sandboxID, gracePeriod)...)
		if deleteErr := container.Delete(ctx); deleteErr != nil && !errdefs.IsNotFound(deleteErr) {
			cleanupErrs = append(cleanupErrs, fmt.Errorf("delete container %q: %w", sandboxID, deleteErr))
		}
	}

	if snapshotErr := backend.RemoveSnapshot(ctx, targetSnapshot); snapshotErr != nil && !errdefs.IsNotFound(snapshotErr) {
		cleanupErrs = append(cleanupErrs, fmt.Errorf("remove snapshot %q: %w", targetSnapshot, snapshotErr))
	}

	verificationErr := verifyContainerdSandboxAbsent(ctx, backend, sandboxID, targetSnapshot)
	if verificationErr == nil {
		if len(cleanupErrs) > 0 {
			klog.InfoS("containerd deletion converged after cleanup errors", "sandbox", sandboxID, "errors", errors.Join(cleanupErrs...))
		}
		return nil
	}
	cleanupErrs = append(cleanupErrs, verificationErr)
	return errors.Join(cleanupErrs...)
}

func deleteContainerdTask(
	ctx context.Context,
	container containerdDeleteContainer,
	sandboxID string,
	gracePeriod time.Duration,
) []error {
	task, err := container.Task(ctx)
	if err != nil {
		if errdefs.IsNotFound(err) {
			return nil
		}
		return []error{fmt.Errorf("load task for container %q: %w", sandboxID, err)}
	}

	var cleanupErrs []error
	status, statusErr := task.Status(ctx)
	if statusErr != nil && !errdefs.IsNotFound(statusErr) {
		cleanupErrs = append(cleanupErrs, fmt.Errorf("inspect task for container %q: %w", sandboxID, statusErr))
	}
	if statusErr == nil && status.Status == containerd.Running {
		waitCh, waitErr := task.Wait(ctx)
		if waitErr != nil && !errdefs.IsNotFound(waitErr) {
			cleanupErrs = append(cleanupErrs, fmt.Errorf("wait task for container %q: %w", sandboxID, waitErr))
		}
		if killErr := task.Kill(ctx, syscall.SIGTERM); killErr != nil && !errdefs.IsNotFound(killErr) {
			cleanupErrs = append(cleanupErrs, fmt.Errorf("signal task for container %q: %w", sandboxID, killErr))
		}
		if waitErr == nil && !waitForContainerdTask(ctx, waitCh, gracePeriod) {
			if killErr := task.Kill(ctx, syscall.SIGKILL); killErr != nil && !errdefs.IsNotFound(killErr) {
				cleanupErrs = append(cleanupErrs, fmt.Errorf("force signal task for container %q: %w", sandboxID, killErr))
			} else {
				// containerd may reject Task.Delete while the SIGKILL exit event
				// is still being committed. Wait on the original channel again so
				// stale-runtime takeover does not turn a transient race into a
				// permanent delete-failed manager state.
				_ = waitForContainerdTask(ctx, waitCh, gracePeriod)
			}
		}
	}
	if taskDeleteErr := task.Delete(ctx); taskDeleteErr != nil && !errdefs.IsNotFound(taskDeleteErr) {
		cleanupErrs = append(cleanupErrs, fmt.Errorf("delete task for container %q: %w", sandboxID, taskDeleteErr))
	}
	return cleanupErrs
}

func waitForContainerdTask(ctx context.Context, waitCh <-chan containerd.ExitStatus, timeout time.Duration) bool {
	if waitCh == nil {
		return false
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-waitCh:
		return true
	case <-ctx.Done():
		return false
	case <-timer.C:
		return false
	}
}

func verifyContainerdSandboxAbsent(ctx context.Context, backend containerdDeleteBackend, sandboxID, snapshotName string) error {
	var verificationErrs []error
	if _, err := backend.LoadContainer(ctx, sandboxID); err == nil {
		verificationErrs = append(verificationErrs, fmt.Errorf("container %q still exists after deletion", sandboxID))
	} else if !errdefs.IsNotFound(err) && !errors.Is(err, errOwnedByNewerForeignGPU) {
		verificationErrs = append(verificationErrs, fmt.Errorf("verify container %q deletion: %w", sandboxID, err))
	}
	if err := backend.StatSnapshot(ctx, snapshotName); err == nil {
		verificationErrs = append(verificationErrs, fmt.Errorf("snapshot %q still exists after deletion", snapshotName))
	} else if !errdefs.IsNotFound(err) {
		verificationErrs = append(verificationErrs, fmt.Errorf("verify snapshot %q deletion: %w", snapshotName, err))
	}
	return errors.Join(verificationErrs...)
}
