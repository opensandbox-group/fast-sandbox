package sandbox

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	dataplane "fast-sandbox/internal/dataplane/contract"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/runtime/contract"
)

type sandboxRuntimeFixture struct {
	contract.NodeDriver
	contract.SandboxRuntime
	snapshot contract.RuntimeSnapshot
	ownerErr error
}

func (r *sandboxRuntimeFixture) Backend() contract.Backend { return contract.Backend{Runtime: r} }

func (r *sandboxRuntimeFixture) CheckCreateOwner(context.Context, contract.SandboxInstanceRef) error {
	return r.ownerErr
}

func (r *sandboxRuntimeFixture) InspectSandbox(context.Context, contract.SandboxInstanceRef) (*contract.RuntimeSnapshot, error) {
	return &r.snapshot, nil
}

func (r *sandboxRuntimeFixture) GetAccessDescriptor(context.Context, contract.SandboxInstanceRef) (dataplane.AccessDescriptor, error) {
	return dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: "10.42.0.2"}, nil
}

func (r *sandboxRuntimeFixture) Recover(context.Context, contract.RetireActionBindings) (contract.Inventory, error) {
	return contract.Inventory{Sandboxes: []*contract.RuntimeSnapshot{&r.snapshot}, Complete: true}, nil
}

func TestSandboxRuntimeObservationSuspendsRouteWithoutOptionalRepair(t *testing.T) {
	ctx := t.Context()
	identity := ensureRequest("sandbox", 1, 1).Identity
	runtime := &sandboxRuntimeFixture{NodeDriver: newAdmissionRuntime(), snapshot: contract.RuntimeSnapshot{
		Config:      fastletapi.RuntimeSandboxConfig{Identity: identity},
		Observation: contract.RuntimeRunning, Phase: "running",
	}}
	publisher := &admissionRoutePublisher{}
	manager, err := NewSandboxManagerWithConfig(runtime, SandboxManagerConfig{
		Capacity: 1, RecoverOnStart: true, RoutePublisher: publisher,
	})
	require.NoError(t, err)
	require.NoError(t, manager.Recover(ctx))
	require.Len(t, publisher.reconciled, 1)
	require.Len(t, publisher.reconciled[0], 1)
	require.False(t, publisher.reconciled[0][0].Suspended)

	runtime.snapshot.Observation = contract.RuntimeUnknown
	runtime.snapshot.Phase = "paused"
	statuses := manager.GetSandboxStatuses(ctx)
	require.Len(t, statuses, 1)
	require.Equal(t, fastletapi.RuntimeStateUnavailable, statuses[0].Runtime.State)
	require.Equal(t, fastletapi.DataPlaneStateUnavailable, statuses[0].DataPlane.State)
	require.Len(t, publisher.removed, 1)
	require.True(t, publisher.removed[0].Suspended)
	require.NoError(t, manager.ReconcileProxyRoutes(ctx))
	require.True(t, publisher.reconciled[1][0].Suspended)
}

func TestSandboxRuntimeConflictingOwnerReleasesUnstartedReservation(t *testing.T) {
	runtime := &sandboxRuntimeFixture{NodeDriver: newAdmissionRuntime(), ownerErr: contract.ErrPreviousOwnerPending}
	manager, err := NewSandboxManagerWithConfig(runtime, SandboxManagerConfig{Capacity: 1})
	require.NoError(t, err)

	response, err := manager.CreateSandbox(t.Context(), ensureRequest("sandbox", 2, 2))
	require.Error(t, err)
	require.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, response.Disposition)
	admission, _, _ := manager.State()
	require.Zero(t, admission.Used)
}

type recoveringSandboxRuntimeFixture struct {
	*sandboxRuntimeFixture
	recovering chan fastletapi.SandboxIdentity
}

func (r *recoveringSandboxRuntimeFixture) Backend() contract.Backend {
	return contract.Backend{Runtime: r, Capabilities: contract.Capabilities{LiveRecovery: r}}
}

func (r *recoveringSandboxRuntimeFixture) ReconcileSandbox(_ context.Context, identity fastletapi.SandboxIdentity) error {
	r.recovering <- identity
	return nil
}

func TestSandboxRuntimeDispatchesTypedLiveRecovery(t *testing.T) {
	identity := ensureRequest("startup-pending", 1, 1).Identity
	runtime := &recoveringSandboxRuntimeFixture{
		sandboxRuntimeFixture: &sandboxRuntimeFixture{NodeDriver: newAdmissionRuntime(), snapshot: contract.RuntimeSnapshot{
			Config:      fastletapi.RuntimeSandboxConfig{Identity: identity},
			Observation: contract.RuntimeStarting, Phase: "created",
		}},
		recovering: make(chan fastletapi.SandboxIdentity, 1),
	}
	manager, err := NewSandboxManagerWithConfig(runtime, SandboxManagerConfig{Capacity: 1, RecoverOnStart: true})
	require.NoError(t, err)
	require.NoError(t, manager.Recover(t.Context()))

	statuses := manager.GetSandboxStatuses(t.Context())
	require.Len(t, statuses, 1)
	require.Equal(t, fastletapi.RuntimeStateUnavailable, statuses[0].Runtime.State)
	select {
	case observed := <-runtime.recovering:
		require.Equal(t, identity, observed)
	case <-time.After(time.Second):
		t.Fatal("live recovery was not dispatched")
	}
}
