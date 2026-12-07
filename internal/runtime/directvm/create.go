package directvm

import (
	"context"
	"errors"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"

	"fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	"fast-sandbox/internal/observability"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// LaunchInputs contain resources already prepared by their owners. The
// engine assembles its jail or launcher with these same attempt resources.
type LaunchInputs[Record OwnedInstance, BootInputs any] struct {
	Record     Record
	Ref        VMRef
	Boot       PreparedBoot[BootInputs]
	Disk       DiskAttachment
	Slot       *network.Slot
	AcquiredIn time.Duration
	PreparedIn time.Duration
}

func (d *DirectVM[Record, BootInputs]) EnsureSandbox(ctx context.Context, spec runtimecontract.SandboxSpec) (*runtimecontract.Sandbox, error) {
	config := spec.Config()
	identity := config.Identity
	ctx = observability.WithIdentity(ctx, observability.Identity{
		RequestID: spec.RequestID, Namespace: identity.Namespace, SandboxName: identity.Name,
		SandboxUID: identity.SandboxUID, FastletPodUID: identity.FastletPodUID,
		InstanceGeneration: identity.InstanceGeneration, AssignmentAttempt: identity.AssignmentAttempt,
	})
	if !d.ownsIdentity(identity) || identity.SandboxUID == "" || identity.FastletPodUID == "" ||
		identity.InstanceGeneration <= 0 || identity.RuntimeInstanceID == "" || identity.AssignmentAttempt <= 0 {
		return nil, fmt.Errorf("%w: a complete local Sandbox identity is required", runtimecontract.ErrInvalidConfig)
	}
	record, err := d.Instances.NewInstance(config)
	if err != nil {
		return nil, err
	}
	source, err := d.Artifacts.ResolveBoot(ctx, config)
	if err != nil {
		return nil, err
	}
	unlock, err := d.Instances.LockLifecycle(ctx, identity)
	if err != nil {
		return nil, err
	}
	defer unlock()
	current, err := d.resolveCreateOwner(ctx, &config)
	if err != nil || current.existing != nil {
		return current.existing, err
	}
	return d.create(ctx, record, source)
}

func (d *DirectVM[Record, BootInputs]) create(ctx context.Context, record Record, source ArtifactRef) (_ *runtimecontract.Sandbox, resultErr error) {
	state := record.Lifecycle()
	ref := VMRef{Identity: state.Config.Identity}
	state.CreatedAt = time.Now().Unix()
	state.BootSource = &source
	// Commit before the provider can attach devices. Failed Commit leaves
	// any completed write in place for recovery without making host changes.
	if err := d.commitPhase(ctx, record, Preparing); err != nil {
		return nil, err
	}
	defer func() {
		var hold *BootFailure
		if resultErr == nil || errors.As(resultErr, &hold) || errors.Is(resultErr, runtimecontract.ErrSandboxIdentityMismatch) {
			return
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		record, err := d.Instances.FindExact(cleanup, ref.Identity)
		if err != nil {
			resultErr = errors.Join(resultErr, err)
			return
		}
		if err := d.recordConfirmedExit(cleanup, record, false); err != nil {
			resultErr = errors.Join(resultErr, err)
			return
		}
		if err := d.releaseOwned(cleanup, record, false); err != nil {
			resultErr = errors.Join(resultErr, err)
			return
		}
	}()
	prepareStarted := time.Now()
	prepared, err := d.Artifacts.PrepareBoot(ctx, ref, source, state.Config)
	if err != nil {
		return nil, err
	}
	slot, acquiredIn, err := d.prepareNetwork(ctx, record, prepared.GuestNetwork)
	if err != nil {
		return nil, err
	}
	disk := prepared.Disk
	if disk.Path == "" {
		return nil, fmt.Errorf("%w: boot provider returned no writable disk", runtimecontract.ErrInvalidConfig)
	}
	preparationDuration := time.Since(prepareStarted) - acquiredIn
	cgroup, infraDuration, err := d.prepareGuest(ctx, record, disk, prepared.Mode)
	if err != nil {
		return nil, err
	}
	launch, err := d.Engine.PrepareLaunch(ctx, LaunchInputs[Record, BootInputs]{
		Record: record, Ref: ref, Boot: prepared, Disk: disk, Slot: slot, AcquiredIn: acquiredIn, PreparedIn: preparationDuration,
	})
	if err != nil {
		return nil, err
	}
	defer launch.Close()
	if err := d.commitPhase(ctx, record, Starting); err != nil {
		return nil, err
	}
	spec := VMStartSpec{
		VM: ref, Network: slot, Cgroup: cgroup,
		PersistRuntimeHandles: func(ctx context.Context) error { return d.Instances.Commit(ctx, record) },
	}
	var sandbox *runtimecontract.Sandbox
	err = Boot(ctx, launch, spec, prepared.Mode, func(ctx context.Context, observed VMObservation) error {
		launch.FinishBoot(ctx, infraDuration)
		d.importPlatformState(ctx, record, prepared.PlatformState)
		if err := d.commitPhase(ctx, record, Running); err != nil {
			return err
		}
		sandbox = state.Sandbox()
		sandbox.PID, sandbox.Observation = observed.PID, observed.State
		return nil
	})
	if err != nil {
		return nil, err
	}
	launch.DidStart(ctx)
	return sandbox, nil
}

func (d *DirectVM[Record, BootInputs]) commitPhase(ctx context.Context, record Record, phase Phase) error {
	record.Lifecycle().Phase = phase
	return d.Instances.Commit(ctx, record)
}

func (d *DirectVM[Record, BootInputs]) prepareNetwork(ctx context.Context, record Record, guest *GuestNetwork) (*network.Slot, time.Duration, error) {
	if d.Network == nil {
		return nil, 0, nil
	}
	state := record.Lifecycle()
	owner := network.SandboxOwner(state.Config.Identity, d.ResidualProcess)
	started := time.Now()
	slot, err := d.Network.Acquire(ctx, owner)
	if err != nil {
		return nil, 0, fmt.Errorf("%w: acquire network slot: %w", runtimecontract.ErrNetworkUnavailable, err)
	}
	duration := time.Since(started)
	if err := d.applyGuestNetwork(ctx, owner, slot, guest); err != nil {
		return nil, duration, err
	}
	state.Allocation.Network = fastletapi.NetworkAllocation{
		SlotID: slot.ID, NamespacePath: slot.HostNetNSPath, IP: slot.IP, Gateway: slot.Gateway,
		DNSPath: slot.DNSPath, PrivateCIDR: slot.PrivateCIDR, HostVeth: slot.HostVeth,
	}
	return slot, duration, nil
}

func (d *DirectVM[Record, BootInputs]) prepareGuest(ctx context.Context, record Record, disk DiskAttachment, mode BootMode) (string, time.Duration, error) {
	state := record.Lifecycle()
	var infraDuration time.Duration
	if d.PrepareInfra != nil {
		instance, err := d.PrepareInfra(ctx, &state.Config)
		if err == nil {
			started := time.Now()
			if mode == BootRestore && len(instance.Mounts) > 0 && d.RestoreInfra != nil {
				err = d.RestoreInfra.DeliverRestoreInfra(ctx, disk, instance)
			} else {
				err = DeliverOfflineInfra(ctx, d.InfraRunner, disk.Path, instance, disk.BlockDevice, mode)
			}
			infraDuration = time.Since(started)
		}
		if err != nil {
			return "", infraDuration, fmt.Errorf("%w: prepare Infra Components: %w", runtimecontract.ErrInfraUnavailable, err)
		}
		state.InfraServices, state.InfraDiagnostics = instance.Services, instance.Diagnostics
	}
	if d.Cgroups == nil {
		return "", infraDuration, nil
	}
	path, err := EnsureCgroup(d.Cgroups, &state.Config)
	return path, infraDuration, err
}

func EnsureCgroup(manager *podcgroup.RuntimeManager, config *fastletapi.RuntimeSandboxConfig) (string, error) {
	if manager == nil || config == nil {
		return "", fmt.Errorf("%w: runtime cgroup manager and Sandbox config are required", runtimecontract.ErrInvalidConfig)
	}
	cpu, err := resource.ParseQuantity(config.Limits.CPU)
	if err != nil {
		return "", fmt.Errorf("%w: invalid Sandbox CPU limit %q", runtimecontract.ErrInvalidConfig, config.Limits.CPU)
	}
	request, err := resource.ParseQuantity(config.CPURequest)
	if err != nil {
		return "", fmt.Errorf("%w: invalid Sandbox CPU request %q", runtimecontract.ErrInvalidConfig, config.CPURequest)
	}
	path, err := manager.EnsureSandbox(config.Identity.SandboxUID, podcgroup.SandboxLimits{
		CPU: cpu, CPURequest: request, PIDs: config.Limits.PIDs,
	})
	if err != nil {
		return "", fmt.Errorf("prepare Sandbox cgroup: %w", err)
	}
	return path, nil
}
