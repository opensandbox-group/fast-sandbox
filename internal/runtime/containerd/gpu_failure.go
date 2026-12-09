package containerd

import (
	"context"
	"errors"
	"fmt"

	tasksapi "github.com/containerd/containerd/api/services/tasks/v1"
	tasktypes "github.com/containerd/containerd/api/types/task"
	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/errdefs"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"fast-sandbox/internal/fastlet/podcgroup"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

const (
	gpuFailureLabel = "fast-sandbox.io/gpu-runtime-failure"
	gpuFailedPhase  = "runtime-failed"
)

func (r *BackendRuntime) gpuTaskExited(ctx context.Context, sandboxID string) bool {
	response, err := r.client.TaskService().Get(ctx, &tasksapi.GetRequest{ContainerID: sandboxID})
	return errdefs.IsNotFound(err) || status.Code(err) == codes.NotFound ||
		(err == nil && response.GetProcess().GetStatus() == tasktypes.Status_STOPPED)
}

// SupportsLiveTerminalFailure reports false because containerd only persists
// terminal failure records after confirming a GPU task has already exited.
func (r *BackendRuntime) SupportsLiveTerminalFailure() bool {
	return false
}

// RecordTerminalFailure retains the failed identity for Controller acknowledgement
// before returning any resource that a new Sandbox can use.
func (r *BackendRuntime) RecordTerminalFailure(ctx context.Context, identity fastletapi.SandboxIdentity, message string) error {
	return r.recordGPUFailure(ctx, identity, message, false)
}

func (r *BackendRuntime) recordGPUFailure(ctx context.Context, identity fastletapi.SandboxIdentity, message string, recovering bool) error {
	if r.gpuManager == nil {
		return runtimecontract.ErrUnsupportedRuntime
	}
	metadata, _, err := r.inspectSandboxByID(ctx, identity.SandboxUID)
	if err != nil {
		return err
	}
	interruptedCreate := recovering && metadata.Phase == string(containerd.Created)
	if metadata.Allocation.GPU == nil || !runtimecontract.SameRuntimeIdentity(metadata.Config.Identity, identity) ||
		(metadata.Phase != string(containerd.Stopped) && metadata.Phase != gpuFailedPhase && !interruptedCreate) {
		return errors.New("GPU runtime identity or exit state changed before terminal failure recording")
	}
	if metadata.Phase == gpuFailedPhase {
		return nil
	}
	// An interrupted Create never started a task, so prove ownership via its durable GPU lease.
	if interruptedCreate {
		lease, found, err := r.lookupGPULease(identity.SandboxUID)
		if err != nil {
			return err
		}
		if !found || !lease.MatchesOwner(identity) || identity.FastletPodUID != r.fastletPodUID {
			return errors.New("interrupted GPU Create does not match its durable runtime owner")
		}
	}
	ctx = r.withNamespace(ctx)
	if !interruptedCreate && !r.gpuTaskExited(ctx, identity.SandboxUID) {
		return errors.New("GPU runtime task exit is not confirmed")
	}
	container, err := r.client.LoadContainer(ctx, identity.SandboxUID)
	if err != nil {
		return err
	}
	if message == "" {
		message = "GPU runtime exited unexpectedly"
	}
	_, err = container.SetLabels(ctx, map[string]string{gpuFailureLabel: message})
	return err
}

func (r *BackendRuntime) CleanupTerminalFailure(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	ctx, cancel := context.WithTimeout(ctx, defaultOperationTimeout)
	defer cancel()
	metadata, _, err := r.inspectSandboxByID(ctx, identity.SandboxUID)
	if err != nil {
		return err
	}
	if metadata.Phase != gpuFailedPhase || !runtimecontract.SameRuntimeIdentity(metadata.Config.Identity, identity) {
		return errors.New("GPU terminal cleanup identity does not match the failed runtime")
	}
	lease, hasLease, err := r.lookupGPULease(identity.SandboxUID)
	if err != nil {
		return err
	}
	if hasLease && !lease.MatchesOwner(identity) {
		return errors.New("GPU terminal cleanup lease belongs to another runtime instance")
	}
	nsCtx := r.withNamespace(ctx)
	container, err := r.client.LoadContainer(nsCtx, identity.SandboxUID)
	if err != nil {
		return err
	}
	// Keep the failed container record; only its task may still hold a GPU.
	cleanupErrs := deleteContainerdTask(nsCtx, containerdDeleteContainerAdapter{container: container}, identity.SandboxUID, waitStopTimeout)
	if err := r.verifyGPUTaskAndProcessesAbsent(nsCtx, identity, r.containerdNamespace()); err != nil {
		return errors.Join(append(cleanupErrs, err)...)
	}
	if hasLease {
		if err := r.gpuManager.ReleaseVerified(lease); err != nil {
			return err
		}
	}
	if r.podCgroup != nil {
		if err := r.podCgroup.RemoveSandboxGroups(podcgroup.HostRoot, identity.SandboxUID); err != nil {
			return fmt.Errorf("remove Sandbox cgroup: %w", err)
		}
	}
	var infraErr error
	if r.infraMgr != nil {
		if err := r.infraMgr.RemoveInstance(&fastletapi.RuntimeSandboxConfig{Identity: identity}); err != nil {
			infraErr = fmt.Errorf("remove Infra instance state: %w", err)
		}
	}
	var networkErr error
	if r.networkManager != nil {
		// Include Destroying slots so retries after a transient Destroy error
		// finish releasing the slot before removing the owner anchor.
		if slot, hasSlot := r.networkManager.LookupForCleanup(identity.SandboxUID); hasSlot {
			if !r.slotOwnerMatchesIdentity(slot.Owner, identity) {
				networkErr = fmt.Errorf("network slot %q is owned by another runtime instance", slot.ID)
			} else if err := r.networkManager.Release(ctx, slot.Owner); err != nil {
				networkErr = fmt.Errorf("release network slot: %w", err)
			}
		}
	}
	if err := errors.Join(infraErr, networkErr); err != nil {
		return err
	}
	// Remove the owner anchor once physical resources are released so restart
	// recovery does not mistake the preserved gpuFailedPhase container for an
	// unfinished teardown.
	return r.anchorStore().remove(identity.SandboxUID)
}

func (r *BackendRuntime) recoverGPUTerminalFailures(ctx context.Context, managed []*SandboxMetadata, retireOwner runtimecontract.RetireOwner) error {
	if r.gpuManager == nil {
		return nil
	}
	for _, metadata := range managed {
		if metadata == nil || metadata.Allocation.GPU == nil {
			continue
		}
		message := metadata.RuntimeMessage
		switch metadata.Phase {
		case string(containerd.Created):
			// Startup owns this task, but the original Create never got to Start.
			message = "Fastlet restarted before the GPU task started"
		case string(containerd.Stopped), gpuFailedPhase:
		default:
			continue
		}
		identity := metadata.Config.Identity
		if err := r.recordGPUFailure(ctx, identity, message, true); err != nil {
			return fmt.Errorf("record failed GPU runtime %q: %w", identity.SandboxUID, err)
		}
		metadata.Phase = gpuFailedPhase
		metadata.RuntimeMessage = message
		if retireOwner != nil {
			if err := retireOwner(ctx, r.projectSandbox(metadata, false)); err != nil {
				return err
			}
		}
		if err := r.CleanupTerminalFailure(ctx, identity); err != nil {
			return fmt.Errorf("reclaim failed GPU runtime %q: %w", identity.SandboxUID, err)
		}
	}
	return nil
}
