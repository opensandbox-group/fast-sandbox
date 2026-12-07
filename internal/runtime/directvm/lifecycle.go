package directvm

import (
	"context"
	"errors"
	"fmt"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	dataplane "fast-sandbox/internal/dataplane/contract"
	"fast-sandbox/internal/fastlet/infra"
	"fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// InstanceStore keeps the engine's existing durable encoding while exposing
// exact-attempt access to the coordinator.
type InstanceStore[Record OwnedInstance] interface {
	LockLifecycle(context.Context, fastletapi.SandboxIdentity) (func(), error)
	List(context.Context) ([]Record, error)
	Current(context.Context, string) (Record, error)
	FindExact(context.Context, fastletapi.SandboxIdentity) (Record, error)
	Commit(context.Context, Record) error
	Forget(context.Context, fastletapi.SandboxIdentity) error
}

// Adapter binds the format-specific boot, observation and cleanup mechanics.
// Mutations must use the same attempt guard.
type Adapter[Record OwnedInstance, BootData any] interface {
	NewInstance(fastletapi.RuntimeSandboxConfig) (Record, error)
	PrepareLaunch(context.Context, LaunchInputs[Record, BootData]) (LaunchSession, error)
	VerifyRunning(context.Context, Record, *fastletapi.RuntimeSandboxConfig) error
	AbandonPreviousCapture(context.Context, Record) (bool, error)
	CleanupPrevious(Record) error
	Stop(context.Context, Record) error
	ClearRuntimeHandles(Record) bool
	Cleanup(context.Context, Record) error
	InspectAttempt(context.Context, Record) AttemptEvidence
	VerifyBoot(context.Context, Record) error
	AttachProcess(Record) error
	Resume(context.Context, Record) error
	PublishAdoption(Record)
	DiscardRecoveredStaging(context.Context, Record)
	AfterRecovery()
}

// DirectVM is the Fastlet-facing coordinator for directly managed engines.
type DirectVM[Record OwnedInstance, BootData any] struct {
	Instances       InstanceStore[Record]
	Adapter         Adapter[Record, BootData]
	Artifacts       ArtifactStore[BootData]
	StateImporter   PlatformStateImporter
	InfraRunner     network.CommandRunner
	Capture         CaptureRecovery[Record]
	Network         NetworkSlots
	ResidualProcess runtimecatalog.ResidualProcessKind
	Infra           *infra.Manager
	Cgroups         *podcgroup.RuntimeManager
	PrepareInfra    func(context.Context, *fastletapi.RuntimeSandboxConfig) (infra.PreparedInstance, error)
	TracePrefix     string
	PodUID          string
	Namespace       string
}

func (d *DirectVM[Record, BootData]) InspectSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
	record, err := d.Instances.FindExact(ctx, identity)
	if err != nil {
		return nil, err
	}
	return d.observe(ctx, record)
}

func (d *DirectVM[Record, BootData]) observe(ctx context.Context, record Record) (*runtimecontract.Sandbox, error) {
	fence, err := d.captureFence(ctx, record)
	if fence.OperationID != "" || err != nil {
		state := record.Lifecycle()
		return &runtimecontract.Sandbox{
			Config: state.Config, Allocation: state.Allocation, CreatedAt: state.CreatedAt,
			InfraServices: state.InfraServices, InfraDiagnostics: state.InfraDiagnostics,
			RecoveryRequired: true, Phase: "RecoveryRequired",
			Observation: runtimecontract.RuntimeUnknown, RuntimeMessage: errors.Join(ErrCaptureFenced, err).Error(),
		}, nil
	}
	return d.observeUnfenced(ctx, record)
}

func (d *DirectVM[Record, BootData]) observeUnfenced(ctx context.Context, record Record) (*runtimecontract.Sandbox, error) {
	state := record.Lifecycle()
	out := state.Sandbox()
	switch state.Phase {
	case Starting, Running:
		facts := d.Adapter.InspectAttempt(ctx, record)
		out.PID = facts.PID
		if state.BootRecoveryError == "" && !state.ResumePending {
			projectLiveState(out, state.Phase, facts)
		}
	}
	return out, ctx.Err()
}

func (d *DirectVM[Record, BootData]) DeleteSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	return d.deleteOwned(ctx, identity, false)
}

func (d *DirectVM[Record, BootData]) ListSandboxes(ctx context.Context) ([]*runtimecontract.Sandbox, error) {
	records, err := d.Instances.List(ctx)
	if err != nil {
		return nil, err
	}
	result := make([]*runtimecontract.Sandbox, 0, len(records))
	for _, record := range records {
		observation, err := d.observe(ctx, record)
		if err != nil {
			return nil, err
		}
		result = append(result, observation)
	}
	return result, nil
}

func (d *DirectVM[Record, BootData]) Recover(ctx context.Context, retire runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error) {
	records, err := d.Instances.List(ctx)
	if err != nil {
		return nil, err
	}
	if err := d.RecoverInstances(ctx, records, retire); err != nil {
		return nil, err
	}
	inventory, err := d.ListSandboxes(ctx)
	if err != nil {
		return nil, err
	}
	if d.Network == nil {
		return inventory, nil
	}
	owners := make([]network.Owner, 0, len(inventory))
	for _, sandbox := range inventory {
		if sandbox.Observation == runtimecontract.RuntimeFailed {
			continue
		}
		identity := sandbox.Config.Identity
		slot, found := d.Network.Lookup(identity.SandboxUID)
		if !found && sandbox.Allocation.Network.SlotID == "" && sandbox.Observation == runtimecontract.RuntimeStarting {
			continue
		}
		slotID := sandbox.Allocation.Network.SlotID
		if !found || !slot.OwnedBy(identity) || slotID != "" && slot.ID != slotID {
			return nil, fmt.Errorf("%w: sandbox %s has no verified slot owner", network.ErrStateInconsistent, identity.SandboxUID)
		}
		owners = append(owners, slot.Owner)
	}
	if err := d.Network.Reconcile(ctx, owners); err != nil {
		return nil, err
	}
	return inventory, nil
}

func (d *DirectVM[Record, BootData]) GetAccessDescriptor(ctx context.Context, identity fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
	unlock, err := d.Instances.LockLifecycle(ctx, identity)
	if err != nil {
		return dataplane.AccessDescriptor{}, err
	}
	defer unlock()
	sandbox, err := d.InspectSandbox(ctx, identity)
	if err != nil {
		return dataplane.AccessDescriptor{}, err
	}
	if d.Network == nil || sandbox.Observation != runtimecontract.RuntimeRunning || sandbox.RecoveryRequired {
		return dataplane.AccessDescriptor{}, runtimecontract.ErrNetworkUnavailable
	}
	slot, ok := d.Network.Lookup(identity.SandboxUID)
	if !ok || !slot.MatchesAllocation(identity, sandbox.Allocation.Network.SlotID) {
		return dataplane.AccessDescriptor{}, fmt.Errorf("%w: VM does not own its slot", runtimecontract.ErrNetworkUnavailable)
	}
	return slot.Access, slot.Access.Validate()
}

func (d *DirectVM[Record, BootData]) RecoverInstances(ctx context.Context, records []Record, retire runtimecontract.RetireOwner) error {
	for _, record := range records {
		if err := d.recoverInstance(ctx, record.Lifecycle().Config.Identity, retire); err != nil {
			return err
		}
	}
	d.Adapter.AfterRecovery()
	return nil
}

func (d *DirectVM[Record, BootData]) recoverInstance(ctx context.Context, identity fastletapi.SandboxIdentity, retire runtimecontract.RetireOwner) error {
	unlock, err := d.Instances.LockLifecycle(ctx, identity)
	if err != nil {
		return err
	}
	defer unlock()
	record, err := d.Instances.FindExact(ctx, identity)
	if err != nil {
		return fmt.Errorf("read recovery owner %s: %w", identity.SandboxUID, err)
	}
	state := record.Lifecycle()
	if state.ResourcesReleased && state.Phase == Failed {
		return nil
	}
	verdict, captureErr := d.reconcileCapture(ctx, record)
	if verdict == SourceExited {
		return d.reclaimExited(ctx, record, retire, true)
	}
	if state.Phase == Running {
		if _, err := d.recoverBootProtection(ctx, record); err != nil {
			return errors.Join(captureErr, fmt.Errorf("protect boot inputs of %s: %w", identity.SandboxUID, err))
		}
	}
	if errors.Is(captureErr, ErrCaptureFenced) {
		return nil
	}
	if captureErr != nil {
		return captureErr
	}
	switch state.Phase {
	case Failed:
		return d.ReclaimRecovered(ctx, record, retire, true)
	case Preparing, Stopped:
		return d.ReclaimRecovered(ctx, record, retire, false)
	}
	defer d.Adapter.DiscardRecoveredStaging(ctx, record)
	if state.Phase == Starting {
		resolved, err := d.resolveStarting(ctx, record)
		if err != nil || !resolved.exited {
			return err
		}
		return d.finishRecoveredExit(ctx, record, retire, resolved.retain)
	}
	exited, err := d.recoverRunning(ctx, record)
	if err != nil || !exited {
		return err
	}
	return d.finishRecoveredExit(ctx, record, retire, true)
}

func (d *DirectVM[Record, BootData]) finishRecoveredExit(ctx context.Context, record Record, retire runtimecontract.RetireOwner, retain bool) error {
	if err := d.recordConfirmedExit(ctx, record, retain); err != nil {
		return err
	}
	return d.reclaimExited(ctx, record, retire, retain)
}

func (d *DirectVM[Record, BootData]) RuntimeResourceAvailable() bool {
	return d.Network != nil && d.Network.Snapshot().Clean > 0
}

func (d *DirectVM[Record, BootData]) SandboxRuntimeExited(ctx context.Context, identity fastletapi.SandboxIdentity) bool {
	if d.Cgroups == nil {
		return false
	}
	if _, err := d.Instances.FindExact(ctx, identity); err != nil || !d.Cgroups.Empty(identity.SandboxUID) {
		return false
	}
	_, err := d.Instances.FindExact(ctx, identity)
	return err == nil
}
