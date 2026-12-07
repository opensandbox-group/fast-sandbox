package directvm

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/fastlet/network"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type testBootStore struct {
	engine *testEngine
	disk   bool
}

func (b *testBootStore) Source(fastletapi.RuntimeSandboxConfig) (ArtifactRef, error) {
	return ArtifactRef{Reference: "test-artifact"}, nil
}

func (b *testBootStore) ResolveBoot(_ context.Context, config fastletapi.RuntimeSandboxConfig) (ArtifactRef, error) {
	return b.Source(config)
}

func (b *testBootStore) PrepareBoot(_ context.Context, _ VMRef, _ ArtifactRef, config fastletapi.RuntimeSandboxConfig) (PreparedBoot[struct{}], error) {
	if b.engine.record == nil || b.engine.record.Phase != Preparing {
		return PreparedBoot[struct{}]{}, errors.New("attachment attempted before durable Preparing")
	}
	b.disk = true
	b.engine.stages = append(b.engine.stages, "attach")
	mode := BootCold
	if config.Desired.Restore != nil {
		mode = BootRestore
	}
	return PreparedBoot[struct{}]{Mode: mode, Disk: DiskAttachment{Path: "/test/rootfs", BlockDevice: true}}, nil
}

func (b *testBootStore) RecoverBoot(_ context.Context, vm VMRef, _ ArtifactRef) (PlatformState, error) {
	if !b.disk || b.engine.record.Config.Identity != vm.Identity {
		return PlatformState{}, errors.New("cannot recover the original attachment")
	}
	return PlatformState{}, nil
}

func (b *testBootStore) ReleaseBoot(ctx context.Context, vm VMRef, source ArtifactRef) error {
	if err := b.engine.ReleaseBoot(ctx, vm, source); err != nil {
		return err
	}
	b.disk = false
	return nil
}

func (*testBootStore) ConfirmPreviousOwnerAbsent(context.Context, VMRef) error { return nil }

func (e *testEngine) Current(ctx context.Context, _ string) (*InstanceRecord, error) {
	if e.record == nil {
		return nil, runtimecontract.ErrSandboxNotFound
	}
	return e.FindExact(ctx, e.record.Config.Identity)
}

func (e *testEngine) List(ctx context.Context) ([]*InstanceRecord, error) {
	record, err := e.Current(ctx, "")
	if errors.Is(err, runtimecontract.ErrSandboxNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return []*InstanceRecord{record}, nil
}

type fakeVM struct {
	*testEngine
	running            bool
	launches           int
	loseLaunchResponse bool
}

func (*testEngine) NewInstance(config fastletapi.RuntimeSandboxConfig) (*InstanceRecord, error) {
	return &InstanceRecord{Config: config}, nil
}

func (v *fakeVM) PrepareLaunch(_ context.Context, input LaunchInputs[*InstanceRecord, struct{}]) (LaunchSession, error) {
	if input.Disk.Path == "" || input.Slot == nil || input.Record.Allocation.Network.SlotID != input.Slot.ID {
		return nil, errors.New("launch is missing prepared resources")
	}
	return (*fakeLaunch)(v), nil
}

func (v *fakeVM) InspectAttempt(_ context.Context, record *InstanceRecord) MachineEvidence {
	if !v.running {
		return MachineEvidence{State: MachineExited}
	}
	return MachineEvidence{
		PID: 1337, State: MachineRunning,
		Launch: LaunchIdentified, CanVerifyBoot: record.Config.Desired.Restore == nil,
	}
}

func (v *fakeVM) VerifyRunning(ctx context.Context, record *InstanceRecord, _ *fastletapi.RuntimeSandboxConfig) error {
	return v.VerifyBoot(ctx, record)
}

func (v *fakeVM) VerifyBoot(context.Context, *InstanceRecord) error {
	if !v.running {
		return errors.New("VM is not running")
	}
	return nil
}

func (*fakeVM) AttachProcess(*InstanceRecord) error                      { return nil }
func (*fakeVM) Resume(context.Context, *InstanceRecord) error            { return nil }
func (*fakeVM) PublishAdoption(*InstanceRecord)                          {}
func (*fakeVM) DiscardRecoveredStaging(context.Context, *InstanceRecord) {}
func (*fakeVM) AfterRecovery()                                           {}

func (v *fakeVM) Stop(_ context.Context, record *InstanceRecord) error {
	if !runtimecontract.SameSandboxInstance(record.Config.Identity, v.record.Config.Identity) {
		return runtimecontract.ErrSandboxIdentityMismatch
	}
	v.running = false
	return v.testEngine.Stop(context.Background(), record)
}

type fakeLaunch fakeVM

func (v *fakeLaunch) Start(_ context.Context, spec VMStartSpec) error {
	if v.record.Phase != Starting || v.record.Config.Identity != spec.VM.Identity {
		return errors.New("launch attempted before durable Starting")
	}
	v.running = true
	v.launches++
	if v.loseLaunchResponse {
		return errors.New("launch reply lost")
	}
	return nil
}

func (v *fakeLaunch) Restore(ctx context.Context, spec VMStartSpec) error {
	return v.Start(ctx, spec)
}

func (v *fakeLaunch) InspectBoot(context.Context) (VMObservation, error) {
	return VMObservation{State: runtimecontract.RuntimeRunning, BootVerified: v.running}, nil
}

func (v *fakeLaunch) Abort(context.Context) error {
	if v.loseLaunchResponse {
		return errors.New("stop unconfirmed")
	}
	v.running = false
	return nil
}

func (*fakeLaunch) FinishBoot(context.Context, time.Duration) {}
func (*fakeLaunch) DidStart(context.Context)                  {}
func (*fakeLaunch) Close()                                    {}

type testSlots struct {
	NetworkSlots
	slot    *network.Slot
	release int
}

func (m *testSlots) Acquire(_ context.Context, owner network.Owner) (*network.Slot, error) {
	m.slot = &network.Slot{ID: "slot", Owner: owner, OwnerPodUID: "pod"}
	return m.slot, nil
}

func (m *testSlots) Lookup(string) (*network.Slot, bool) { return m.slot, m.slot != nil }

func (m *testSlots) Release(_ context.Context, owner network.Owner) error {
	if m.slot != nil && !m.slot.Owner.Equal(owner) {
		return runtimecontract.ErrSandboxIdentityMismatch
	}
	m.slot = nil
	m.release++
	return nil
}

func (m *testSlots) Reconcile(_ context.Context, owners []network.Owner) error {
	if len(owners) != 1 || m.slot == nil || !m.slot.Owner.Equal(owners[0]) {
		return errors.New("reconciliation did not preserve the original slot")
	}
	return nil
}

func TestDirectVMRecoversLostLaunchAndRejectsStaleDelete(t *testing.T) {
	ctx := t.Context()
	engine := &fakeVM{testEngine: &testEngine{}, loseLaunchResponse: true}
	artifacts, slots := &testBootStore{engine: engine.testEngine}, &testSlots{}
	vm := DirectVM[*InstanceRecord, struct{}]{
		Instances: engine.testEngine, Engine: engine, Artifacts: artifacts, Network: slots, PodUID: "pod",
	}
	identity := fastletapi.SandboxIdentity{
		Namespace: "ns", SandboxUID: "example", FastletPodUID: "pod", InstanceGeneration: 1, RuntimeInstanceID: "instance", AssignmentAttempt: 2,
	}
	input := &fastletapi.EnsureSandboxInput{Sandbox: fastletapi.RuntimeSandboxConfig{Identity: identity}}
	_, err := vm.EnsureSandbox(ctx, runtimecontract.SpecFromInput(input))
	var hold *BootFailure
	require.ErrorAs(t, err, &hold)
	require.ErrorContains(t, err, "launch reply lost")
	require.True(t, engine.running)
	require.True(t, artifacts.disk)
	require.Equal(t, Starting, engine.record.Phase)
	require.Zero(t, slots.release)

	restarted := DirectVM[*InstanceRecord, struct{}]{
		Instances: engine.testEngine, Engine: engine, Artifacts: artifacts, Network: slots, PodUID: "pod",
	}
	inventory, err := restarted.Recover(ctx, nil)
	require.NoError(t, err)
	require.Len(t, inventory.Sandboxes, 1)
	require.Equal(t, identity, inventory.Sandboxes[0].Config.Identity)
	require.Equal(t, runtimecontract.RuntimeRunning, inventory.Sandboxes[0].Observation)
	require.Equal(t, "slot", inventory.Sandboxes[0].Allocation.Network.SlotID)
	require.Equal(t, 1337, inventory.Sandboxes[0].PID)

	input.Sandbox.Identity.RouteGeneration++
	require.Equal(t, identity.InstanceRef(), input.Sandbox.Identity.InstanceRef())
	again, err := restarted.EnsureSandbox(ctx, runtimecontract.SpecFromInput(input))
	require.NoError(t, err)
	require.Equal(t, identity, again.Config.Identity)
	require.Equal(t, 1, engine.launches)
	stale := identity
	stale.AssignmentAttempt--
	require.ErrorIs(t, restarted.DeleteSandbox(ctx, stale.InstanceRef()), runtimecontract.ErrSandboxIdentityMismatch)
	require.True(t, engine.running)
	require.True(t, artifacts.disk)
	require.Zero(t, slots.release)

	require.NoError(t, restarted.DeleteSandbox(ctx, identity.InstanceRef()))
	require.False(t, engine.running)
	require.False(t, artifacts.disk)
	require.Equal(t, 1, slots.release)
	require.Nil(t, engine.record)
}

func TestDirectVMHoldsUnverifiedFullRestoreAcrossEntryPoints(t *testing.T) {
	ctx := t.Context()
	engine := &fakeVM{testEngine: &testEngine{}, loseLaunchResponse: true}
	artifacts, slots := &testBootStore{engine: engine.testEngine}, &testSlots{}
	vm := DirectVM[*InstanceRecord, struct{}]{
		Instances: engine.testEngine, Engine: engine, Artifacts: artifacts, Network: slots, PodUID: "pod",
	}
	identity := fastletapi.SandboxIdentity{
		Namespace: "ns", SandboxUID: "restore", FastletPodUID: "pod",
		InstanceGeneration: 2, RuntimeInstanceID: "restored-instance", AssignmentAttempt: 2,
	}
	spec := runtimecontract.SandboxSpec{
		Instance: identity.InstanceRef(),
		Desired:  fastletapi.SandboxDesiredSpec{Restore: &fastletapi.RestoreSpec{ManifestRef: "checkpoint"}},
	}
	_, err := vm.EnsureSandbox(ctx, spec)
	require.ErrorContains(t, err, "launch reply lost")
	require.Equal(t, Starting, engine.record.Phase)

	inventory, err := vm.Recover(ctx, nil)
	require.NoError(t, err)
	require.True(t, inventory.Complete)
	require.Len(t, inventory.Sandboxes, 1)
	require.True(t, inventory.Sandboxes[0].BootRecoveryPending)
	require.Equal(t, runtimecontract.RuntimeUnknown, inventory.Sandboxes[0].Observation)
	require.ErrorIs(t, vm.ReconcileSandbox(ctx, identity), errStartingUnverified)
	retry, err := vm.EnsureSandbox(ctx, spec)
	require.NoError(t, err)
	require.True(t, retry.RecoveryRequired)
	_, err = vm.GetAccessDescriptor(ctx, identity.InstanceRef())
	require.ErrorIs(t, err, runtimecontract.ErrNetworkUnavailable)

	require.True(t, engine.running)
	require.True(t, artifacts.disk)
	require.NotNil(t, slots.slot)
	require.Zero(t, slots.release)
	require.Equal(t, 1, engine.launches)
	require.Equal(t, Starting, engine.record.Phase)
}
