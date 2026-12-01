package runtime

import (
	"context"
	"errors"
	"testing"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func TestPlanRecovery(t *testing.T) {
	identity := testIdentity()
	boot := BootParameters{Machine: Machine{VCPUs: 2, MemoryMiB: 256}}
	readErr := errors.New("记录不可读")
	inspectErr := errors.New("无法观测 VM")
	tests := []struct {
		name        string
		phase       InstancePhase
		observation VMObservation
		change      func(*InstanceRecord)
		readErr     error
		inspectErr  error
		want        RecoveryAction
		wantErr     error
		inspected   bool
	}{
		{name: "no record", want: RecoveryNoWork},
		{name: "read failure", readErr: readErr, want: RecoveryHold, wantErr: readErr},
		{name: "complete boot without stored PID", phase: InstanceRunning, observation: VMObservation{State: VMRunning, BootVerified: true, PID: 42}, want: RecoveryAdopt, inspected: true},
		{name: "running boot cannot be verified", phase: InstanceRunning, observation: VMObservation{State: VMRunning}, want: RecoveryHold, inspected: true},
		{name: "starting but live after lost response", phase: InstanceStarting, observation: VMObservation{State: VMRunning, BootVerified: true}, want: RecoveryCleanup, inspected: true},
		{name: "running record with confirmed exit", phase: InstanceRunning, observation: VMObservation{State: VMAbsent}, want: RecoveryCleanup, inspected: true},
		{name: "start outcome still unknown", phase: InstanceStarting, observation: VMObservation{State: VMUnknown}, want: RecoveryHold, inspected: true},
		{name: "inspect error", phase: InstancePreparing, inspectErr: inspectErr, want: RecoveryHold, wantErr: inspectErr, inspected: true},
		{
			name:  "disk belongs to another route generation",
			phase: InstanceRunning,
			change: func(record *InstanceRecord) {
				record.Disk.Identity.RouteGeneration++
			},
			want:    RecoveryHold,
			wantErr: ErrIdentityMismatch,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := &testStore{err: tt.readErr}
			if tt.phase != "" {
				store.current = testRecord(identity, tt.phase)
				store.current.Artifact.Boot = boot
			}
			if tt.change != nil {
				tt.change(store.current)
			}
			vmm := &testVMM{observation: tt.observation, err: tt.inspectErr}
			coordinator := DirectVM{Dependencies: DirectVMDependencies{Instances: store}, VMM: vmm}
			got, err := coordinator.PlanRecovery(t.Context(), identity.SandboxUID)
			if got != tt.want || !errors.Is(err, tt.wantErr) || vmm.inspected != tt.inspected {
				t.Fatalf("PlanRecovery = %v, %v, inspected=%v; want %v, %v, inspected=%v", got, err, vmm.inspected, tt.want, tt.wantErr, tt.inspected)
			}
			if tt.inspected && (vmm.vm.Identity != identity || vmm.expected != boot) {
				t.Fatalf("Inspect called with identity=%+v, boot=%+v; want identity=%+v, boot=%+v", vmm.vm.Identity, vmm.expected, identity, boot)
			}
		})
	}
}

func TestPlanDelete(t *testing.T) {
	identity := testIdentity()
	replacement := identity
	replacement.RuntimeInstanceID = "replacement"
	replaced := testRecord(replacement, InstanceRunning)
	wrongDisk := testRecord(identity, InstanceDeleting)
	wrongDisk.Disk.Identity.FastletPodUID = "other-pod"
	readErr := errors.New("无法确认旧尝试是否已回收")
	for _, tt := range []struct {
		name    string
		exact   *InstanceRecord
		err     error
		want    DeleteAction
		wantErr error
	}{
		{name: "exact attempt proven absent", want: DeleteAlreadyAbsent},
		{name: "exact attempt partially started", exact: testRecord(identity, InstancePreparing), want: DeleteOwned},
		{name: "newer attempt returned as exact", exact: replaced, want: DeleteHold, wantErr: ErrIdentityMismatch},
		{name: "exact attempt uses foreign disk", exact: wrongDisk, want: DeleteHold, wantErr: ErrIdentityMismatch},
		{name: "replacement does not prove old cleanup", err: readErr, want: DeleteHold, wantErr: readErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store := &testStore{current: replaced, exact: tt.exact, err: tt.err}
			coordinator := DirectVM{Dependencies: DirectVMDependencies{Instances: store}}
			got, err := coordinator.PlanDelete(t.Context(), identity)
			if got != tt.want || !errors.Is(err, tt.wantErr) || store.requested != identity || store.currentRead {
				t.Fatalf("PlanDelete = %v, %v, requested=%+v, currentRead=%v; want %v, %v, requested=%+v, currentRead=false", got, err, store.requested, store.currentRead, tt.want, tt.wantErr, identity)
			}
		})
	}
}

func testIdentity() fastletapi.SandboxIdentity {
	return fastletapi.SandboxIdentity{
		SandboxUID: "sandbox", Namespace: "ns", Name: "demo", FastletPodUID: "fastlet-pod",
		InstanceGeneration: 3, RuntimeInstanceID: "instance", AssignmentAttempt: 2, RouteGeneration: 5,
	}
}

func testRecord(identity fastletapi.SandboxIdentity, phase InstancePhase) *InstanceRecord {
	return &InstanceRecord{
		Config: fastletapi.RuntimeSandboxConfig{Identity: identity}, Phase: phase,
		VM: VMRef{Identity: identity}, Disk: DiskRef{Identity: identity},
	}
}

type testStore struct {
	InstanceStore
	current     *InstanceRecord
	exact       *InstanceRecord
	err         error
	requested   fastletapi.SandboxIdentity
	currentRead bool
}

func (s *testStore) Current(context.Context, string) (*InstanceRecord, error) {
	s.currentRead = true
	return s.current, s.err
}

func (s *testStore) FindExact(_ context.Context, identity fastletapi.SandboxIdentity) (*InstanceRecord, error) {
	s.requested = identity
	return s.exact, s.err
}

type testVMM struct {
	VMM
	observation VMObservation
	err         error
	inspected   bool
	vm          VMRef
	expected    BootParameters
}

func (v *testVMM) Inspect(_ context.Context, vm VMRef, expected BootParameters) (VMObservation, error) {
	v.inspected = true
	v.vm = vm
	v.expected = expected
	return v.observation, v.err
}
