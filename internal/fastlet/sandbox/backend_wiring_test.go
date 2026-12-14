package sandbox

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	dataplane "fast-sandbox/internal/dataplane/contract"
	"fast-sandbox/internal/dataplane/fastletproxy"
	fastletaction "fast-sandbox/internal/fastlet/action"
	infracontract "fast-sandbox/internal/infra/contract"
	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type fakeBackendRuntime struct {
	mu                 sync.Mutex
	ensureFn           func(context.Context, *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error)
	inspectFn          func(context.Context, fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error)
	deleteFn           func(context.Context, fastletapi.SandboxIdentity) error
	listFn             func(context.Context) ([]*runtimecontract.Sandbox, error)
	recoverFn          func(context.Context, runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error)
	accessFn           func(context.Context, fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error)
	checkSnapshotFn    func(context.Context, *runtimecontract.SnapshotInput) error
	createSnapshotFn   func(context.Context, *runtimecontract.SnapshotInput) (*runtimecontract.SnapshotResult, error)
	deleteSnapshotFn   func(context.Context, string) error
	recoverPublishFn   func(context.Context) ([]runtimecontract.RecoveredPublishingTask, error)
	resumePublishFn    func(context.Context, string) (*runtimecontract.SnapshotResult, error)
	reconcileFn        func(context.Context, fastletapi.SandboxIdentity) error
	recordTerminalFn   func(context.Context, fastletapi.SandboxIdentity, string) error
	cleanupTerminalFn  func(context.Context, fastletapi.SandboxIdentity) error
	inspectedIDs       []fastletapi.SandboxIdentity
	deletedIDs         []fastletapi.SandboxIdentity
	accessIDs          []fastletapi.SandboxIdentity
	checkSnapshotCalls int
	createSnapCalls    int
	recordCalls        int
	cleanupCalls       int
}

func (f *fakeBackendRuntime) EnsureSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
	if f.ensureFn != nil {
		return f.ensureFn(ctx, input)
	}
	return &runtimecontract.Sandbox{
		Config:      input.Sandbox,
		Observation: runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified},
		ContainerID: "ctr-" + input.Sandbox.Identity.SandboxUID,
		CreatedAt:   time.Now().Unix(),
	}, nil
}

func (f *fakeBackendRuntime) InspectSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
	f.mu.Lock()
	f.inspectedIDs = append(f.inspectedIDs, identity)
	fn := f.inspectFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, identity)
	}
	return &runtimecontract.Sandbox{
		Config:      fastletapi.RuntimeSandboxConfig{Identity: identity},
		Observation: runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified},
	}, nil
}

func (f *fakeBackendRuntime) DeleteSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	f.mu.Lock()
	f.deletedIDs = append(f.deletedIDs, identity)
	fn := f.deleteFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, identity)
	}
	return nil
}

func (f *fakeBackendRuntime) ListSandboxes(ctx context.Context) ([]*runtimecontract.Sandbox, error) {
	if f.listFn != nil {
		return f.listFn(ctx)
	}
	return nil, nil
}

func (f *fakeBackendRuntime) Recover(ctx context.Context, retireOwner runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error) {
	if f.recoverFn != nil {
		return f.recoverFn(ctx, retireOwner)
	}
	return nil, nil
}

func (f *fakeBackendRuntime) GetAccessDescriptor(ctx context.Context, identity fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
	f.mu.Lock()
	f.accessIDs = append(f.accessIDs, identity)
	fn := f.accessFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, identity)
	}
	return dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: "172.30.0.10"}, nil
}

func (f *fakeBackendRuntime) CheckSnapshot(ctx context.Context, input *runtimecontract.SnapshotInput) error {
	f.mu.Lock()
	f.checkSnapshotCalls++
	fn := f.checkSnapshotFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, input)
	}
	return nil
}

func (f *fakeBackendRuntime) CreateSnapshot(ctx context.Context, input *runtimecontract.SnapshotInput) (*runtimecontract.SnapshotResult, error) {
	f.mu.Lock()
	f.createSnapCalls++
	fn := f.createSnapshotFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, input)
	}
	return &runtimecontract.SnapshotResult{
		SnapshotID: input.SnapshotID,
		Mode:       input.Mode,
	}, nil
}

func (f *fakeBackendRuntime) DeleteSnapshot(ctx context.Context, snapshotID string) error {
	if f.deleteSnapshotFn != nil {
		return f.deleteSnapshotFn(ctx, snapshotID)
	}
	return nil
}

func (f *fakeBackendRuntime) RecoverPublishingTasks(ctx context.Context) ([]runtimecontract.RecoveredPublishingTask, error) {
	if f.recoverPublishFn != nil {
		return f.recoverPublishFn(ctx)
	}
	return nil, nil
}

func (f *fakeBackendRuntime) ResumePublishingTask(ctx context.Context, snapshotID string) (*runtimecontract.SnapshotResult, error) {
	if f.resumePublishFn != nil {
		return f.resumePublishFn(ctx, snapshotID)
	}
	return &runtimecontract.SnapshotResult{SnapshotID: snapshotID}, nil
}

func (f *fakeBackendRuntime) ReconcileSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	if f.reconcileFn != nil {
		return f.reconcileFn(ctx, identity)
	}
	return nil
}

func (f *fakeBackendRuntime) RecordTerminalFailure(ctx context.Context, identity fastletapi.SandboxIdentity, message string) error {
	f.mu.Lock()
	f.recordCalls++
	fn := f.recordTerminalFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, identity, message)
	}
	return nil
}

func (f *fakeBackendRuntime) CleanupTerminalFailure(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	f.mu.Lock()
	f.cleanupCalls++
	fn := f.cleanupTerminalFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, identity)
	}
	return nil
}

func readyProbe(context.Context) runtimecontract.CapabilityReport {
	return runtimecontract.CapabilityReport{State: runtimecatalog.CapabilityReady}
}

func TestBackendCapabilitiesDerivedDirectlyFromNodeCapabilities(t *testing.T) {
	cases := []struct {
		name              string
		node              runtimecontract.NodeCapabilities
		wantCapabilities  []string
		wantSnapshotCaps  []string
		wantRootfsBootHit bool
	}{
		{
			name:             "empty node capabilities",
			node:             runtimecontract.NodeCapabilities{},
			wantCapabilities: nil,
			wantSnapshotCaps: nil,
		},
		{
			name: "native rootfs snapshots without rootfs boot create",
			node: runtimecontract.NodeCapabilities{
				RootfsOnlySnapshots:       true,
				NativeRootfsOnlySnapshots: true,
			},
			wantCapabilities: []string{
				fastletapi.CapabilityRootfsOnlySnapshots,
				fastletapi.CapabilityNativeRootfsOnlySnapshots,
			},
			wantSnapshotCaps: []string{
				fastletapi.CapabilityRootfsOnlySnapshots,
				fastletapi.CapabilityNativeRootfsOnlySnapshots,
			},
		},
		{
			name: "full node capability matrix including publishing local consume and rootfs boot",
			node: runtimecontract.NodeCapabilities{
				RootfsOnlySnapshots:       true,
				NativeRootfsOnlySnapshots: true,
				PublishingLocalConsume:    true,
				RootfsBootCreate:          true,
			},
			wantCapabilities: []string{
				fastletapi.CapabilityRootfsOnlySnapshots,
				fastletapi.CapabilityNativeRootfsOnlySnapshots,
				fastletapi.CapabilityPublishingLocalConsume,
				fastletapi.CapabilityRootfsBootCreate,
			},
			wantSnapshotCaps: []string{
				fastletapi.CapabilityRootfsOnlySnapshots,
				fastletapi.CapabilityNativeRootfsOnlySnapshots,
				fastletapi.CapabilityPublishingLocalConsume,
			},
			wantRootfsBootHit: true,
		},
		{
			name: "native flag ignored without rootfs-only snapshots",
			node: runtimecontract.NodeCapabilities{
				NativeRootfsOnlySnapshots: true,
				RootfsBootCreate:          true,
			},
			wantCapabilities:  []string{fastletapi.CapabilityRootfsBootCreate},
			wantSnapshotCaps:  nil,
			wantRootfsBootHit: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rt := &fakeBackendRuntime{}
			manager, err := NewSandboxManagerWithBackend(
				runtimecontract.Backend{
					Runtime:      rt,
					Capabilities: runtimecontract.Capabilities{Node: tc.node},
				},
				readyProbe,
				SandboxManagerConfig{Capacity: 1},
			)
			require.NoError(t, err)
			assert.Equal(t, tc.wantCapabilities, manager.Capabilities())
			assert.Equal(t, tc.wantSnapshotCaps, manager.SnapshotCapabilities())
			assert.Equal(t, tc.wantRootfsBootHit, manager.supportsRootfsBootCreate())
		})
	}
}

func TestBackendSingleInstanceCallsPassFullSandboxIdentity(t *testing.T) {
	rt := &fakeBackendRuntime{}
	publisher := &admissionRoutePublisher{}
	manager, err := NewSandboxManagerWithBackend(
		runtimecontract.Backend{
			Runtime: rt,
			Capabilities: runtimecontract.Capabilities{
				Access:       rt,
				LiveRecovery: rt,
			},
		},
		readyProbe,
		SandboxManagerConfig{
			Capacity:       2,
			FastletPodUID:  "pod-uid-a",
			RoutePublisher: publisher,
		},
	)
	require.NoError(t, err)

	req := &fastletapi.CreateSandboxRequest{
		RequestID:      "req-identity",
		SpecGeneration: 1,
		Identity: fastletapi.SandboxIdentity{
			Namespace:          "tenant-a",
			Name:               "sb-name",
			SandboxUID:         "uid-full-id",
			FastletPodUID:      "pod-uid-a",
			InstanceGeneration: 4,
			RuntimeInstanceID:  "inst-4",
			AssignmentAttempt:  2,
			RouteGeneration:    3,
		},
		Sandbox: fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
	}

	_, err = manager.CreateSandbox(t.Context(), req)
	require.NoError(t, err)

	// Wait for async route publication to invoke Access.GetAccessDescriptor.
	require.Eventually(t, func() bool {
		rt.mu.Lock()
		defer rt.mu.Unlock()
		return len(rt.accessIDs) > 0
	}, time.Second, 5*time.Millisecond)
	rt.mu.Lock()
	assert.Equal(t, req.Identity, rt.accessIDs[0], "GetAccessDescriptor must receive full SandboxIdentity")
	rt.mu.Unlock()

	_, err = manager.InspectSandboxContext(t.Context(), &fastletapi.InspectSandboxRequest{Identity: req.Identity})
	require.NoError(t, err)
	rt.mu.Lock()
	require.NotEmpty(t, rt.inspectedIDs)
	assert.Equal(t, req.Identity, rt.inspectedIDs[0], "InspectSandbox must receive full SandboxIdentity")
	rt.mu.Unlock()

	_, err = manager.DeleteSandboxContext(t.Context(), &fastletapi.DeleteSandboxRequest{Identity: req.Identity})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		rt.mu.Lock()
		defer rt.mu.Unlock()
		return len(rt.deletedIDs) > 0
	}, time.Second, 5*time.Millisecond)
	rt.mu.Lock()
	assert.Equal(t, req.Identity, rt.deletedIDs[0], "DeleteSandbox must receive full SandboxIdentity")
	rt.mu.Unlock()
}

func TestBackendObservationStatesDriveExitPreservationAndFencing(t *testing.T) {
	t.Run("ObservationExitedConfirmed triggers preserveExitedRuntime without anonymous interface", func(t *testing.T) {
		var recordedIdentity fastletapi.SandboxIdentity
		var recordedMessage string
		rt := &fakeBackendRuntime{}
		rt.recordTerminalFn = func(_ context.Context, id fastletapi.SandboxIdentity, msg string) error {
			recordedIdentity = id
			recordedMessage = msg
			return nil
		}
		manager, err := NewSandboxManagerWithBackend(
			runtimecontract.Backend{
				Runtime: rt,
				Capabilities: runtimecontract.Capabilities{
					TerminalFailure: rt,
				},
			},
			readyProbe,
			SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a"},
		)
		require.NoError(t, err)

		req := ensureRequest("sb-exited", 2, 1)
		_, err = manager.CreateSandbox(t.Context(), req)
		require.NoError(t, err)

		rt.mu.Lock()
		rt.inspectFn = func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
			return &runtimecontract.Sandbox{
				Config: fastletapi.RuntimeSandboxConfig{Identity: id},
				Observation: runtimecontract.RuntimeObservation{
					State:   runtimecontract.ObservationExitedConfirmed,
					Message: "vmm exited with status 137",
				},
			}, nil
		}
		rt.mu.Unlock()

		statuses := manager.GetSandboxStatuses(t.Context())
		require.Len(t, statuses, 1)
		assert.Equal(t, fastletapi.RuntimeStateFailed, statuses[0].Runtime.State)
		assert.Equal(t, fastletapi.DataPlaneStateFailed, statuses[0].DataPlane.State)
		assert.Equal(t, req.Identity, recordedIdentity)
		assert.Equal(t, "vmm exited with status 137", recordedMessage)

		require.Eventually(t, func() bool {
			rt.mu.Lock()
			defer rt.mu.Unlock()
			return rt.recordCalls == 1 && rt.cleanupCalls == 1
		}, time.Second, 5*time.Millisecond)
	})

	t.Run("ObservationUnknown and RecoveryRequired stay fenced without false exit or deletion", func(t *testing.T) {
		rt := &fakeBackendRuntime{}
		publisher := &admissionRoutePublisher{}
		manager, err := NewSandboxManagerWithBackend(
			runtimecontract.Backend{
				Runtime: rt,
				Capabilities: runtimecontract.Capabilities{
					Access:          rt,
					LiveRecovery:    rt,
					TerminalFailure: rt,
				},
			},
			readyProbe,
			SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a", RoutePublisher: publisher},
		)
		require.NoError(t, err)

		req := ensureRequest("sb-fenced", 1, 1)
		_, err = manager.CreateSandbox(t.Context(), req)
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			manager.mu.RLock()
			defer manager.mu.RUnlock()
			return manager.sandboxes[req.Identity.SandboxUID].Phase == sandboxStateRunning
		}, time.Second, 5*time.Millisecond)

		rt.mu.Lock()
		rt.reconcileFn = func(context.Context, fastletapi.SandboxIdentity) error {
			return errors.New("guest still thawing")
		}
		rt.inspectFn = func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
			return &runtimecontract.Sandbox{
				Config:           fastletapi.RuntimeSandboxConfig{Identity: id},
				RecoveryRequired: true,
				Observation: runtimecontract.RuntimeObservation{
					State:   runtimecontract.ObservationUnknown,
					Message: "control socket ambiguous",
				},
			}, nil
		}
		rt.mu.Unlock()

		statuses := manager.GetSandboxStatuses(t.Context())
		require.Len(t, statuses, 1)
		assert.Equal(t, fastletapi.RuntimeStateUnavailable, statuses[0].Runtime.State)
		assert.Equal(t, fastletapi.DataPlaneStateUnavailable, statuses[0].DataPlane.State)

		// Even if RecoveryRequired clears while Observation remains Unknown,
		// manager must keep the fence and never publish a route or declare exit.
		rt.mu.Lock()
		rt.inspectFn = func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
			return &runtimecontract.Sandbox{
				Config:           fastletapi.RuntimeSandboxConfig{Identity: id},
				RecoveryRequired: false,
				Observation: runtimecontract.RuntimeObservation{
					State:   runtimecontract.ObservationUnknown,
					Message: "boot unverified",
				},
			}, nil
		}
		rt.mu.Unlock()

		statuses = manager.GetSandboxStatuses(t.Context())
		require.Len(t, statuses, 1)
		assert.Equal(t, fastletapi.RuntimeStateUnavailable, statuses[0].Runtime.State)
		rt.mu.Lock()
		assert.Zero(t, rt.recordCalls, "ObservationUnknown must never trigger terminal failure recording")
		assert.Empty(t, rt.deletedIDs, "ObservationUnknown must never trigger deletion")
		rt.mu.Unlock()
	})
}

func TestBackendRecoverEnforcesStrictOrderAndGateBlocking(t *testing.T) {
	t.Run("Probe failure blocks RecoverPublishingTasks and Runtime.Recover", func(t *testing.T) {
		var steps []string
		rt := &fakeBackendRuntime{
			recoverPublishFn: func(context.Context) ([]runtimecontract.RecoveredPublishingTask, error) {
				steps = append(steps, "publish")
				return nil, nil
			},
			recoverFn: func(context.Context, runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error) {
				steps = append(steps, "runtime")
				return nil, nil
			},
		}
		manager, err := NewSandboxManagerWithBackend(
			runtimecontract.Backend{
				Runtime: rt,
				Capabilities: runtimecontract.Capabilities{
					SnapshotPublishRecovery: rt,
				},
			},
			func(context.Context) runtimecontract.CapabilityReport {
				steps = append(steps, "probe")
				return runtimecontract.CapabilityReport{
					State:   runtimecatalog.CapabilityDegraded,
					Reason:  "DaemonDown",
					Message: "socket unavailable",
				}
			},
			SandboxManagerConfig{Capacity: 1, RecoverOnStart: true},
		)
		require.NoError(t, err)

		err = manager.Recover(t.Context())
		require.ErrorContains(t, err, "DaemonDown")
		assert.Equal(t, []string{"probe"}, steps)
		assert.False(t, manager.RuntimeReady())
		assert.False(t, manager.Ready())
	})

	t.Run("RecoverPublishingTasks failure blocks Runtime.Recover and readiness", func(t *testing.T) {
		var steps []string
		rt := &fakeBackendRuntime{
			recoverPublishFn: func(context.Context) ([]runtimecontract.RecoveredPublishingTask, error) {
				steps = append(steps, "publish")
				return nil, errors.New("transient staging read error")
			},
			recoverFn: func(context.Context, runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error) {
				steps = append(steps, "runtime")
				return nil, nil
			},
		}
		manager, err := NewSandboxManagerWithBackend(
			runtimecontract.Backend{
				Runtime: rt,
				Capabilities: runtimecontract.Capabilities{
					SnapshotPublishRecovery: rt,
				},
			},
			func(context.Context) runtimecontract.CapabilityReport {
				steps = append(steps, "probe")
				return runtimecontract.CapabilityReport{State: runtimecatalog.CapabilityReady}
			},
			SandboxManagerConfig{Capacity: 1, RecoverOnStart: true},
		)
		require.NoError(t, err)

		err = manager.Recover(t.Context())
		require.ErrorContains(t, err, "transient staging read error")
		assert.Equal(t, []string{"probe", "publish"}, steps, "failed RecoverPublishingTasks must block Runtime.Recover so paused VMs are never adopted without owner tasks")
		assert.False(t, manager.RuntimeReady())
		assert.False(t, manager.Ready())
	})

	t.Run("Runtime.Recover failure blocks readiness after Probe and PublishRecovery", func(t *testing.T) {
		var steps []string
		rt := &fakeBackendRuntime{
			recoverPublishFn: func(context.Context) ([]runtimecontract.RecoveredPublishingTask, error) {
				steps = append(steps, "publish")
				return nil, nil
			},
			recoverFn: func(context.Context, runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error) {
				steps = append(steps, "runtime")
				return nil, errors.New("inventory incomplete")
			},
		}
		manager, err := NewSandboxManagerWithBackend(
			runtimecontract.Backend{
				Runtime: rt,
				Capabilities: runtimecontract.Capabilities{
					SnapshotPublishRecovery: rt,
				},
			},
			func(context.Context) runtimecontract.CapabilityReport {
				steps = append(steps, "probe")
				return runtimecontract.CapabilityReport{State: runtimecatalog.CapabilityReady}
			},
			SandboxManagerConfig{Capacity: 1, RecoverOnStart: true},
		)
		require.NoError(t, err)

		err = manager.Recover(t.Context())
		require.ErrorContains(t, err, "inventory incomplete")
		assert.Equal(t, []string{"probe", "publish", "runtime"}, steps)
		assert.False(t, manager.RuntimeReady())
		assert.False(t, manager.Ready())
	})

	t.Run("strict order Probe -> RecoverPublishingTasks -> Runtime.Recover with RetireOwner", func(t *testing.T) {
		var steps []string
		caller := &strictDeleteActionCaller{}
		actions, err := fastletaction.NewManagerWithAPIVersion([]apiv1alpha2.ActionHandler{{
			Name:           "egress",
			TargetHTTPPort: 18080,
		}}, actionapi.APIVersionV2, caller)
		require.NoError(t, err)

		deadSandbox := &runtimecontract.Sandbox{
			Config: fastletapi.RuntimeSandboxConfig{
				Identity: fastletapi.SandboxIdentity{
					Namespace: "default", Name: "dead-sb", SandboxUID: "uid-dead",
					FastletPodUID: "pod-uid-a", InstanceGeneration: 1,
					RuntimeInstanceID: "inst-dead", AssignmentAttempt: 1, RouteGeneration: 1,
				},
				ActionsAPIVersion: actionapi.APIVersionV2,
			},
			Observation: runtimecontract.RuntimeObservation{State: runtimecontract.ObservationExitedConfirmed},
		}
		liveSandbox := &runtimecontract.Sandbox{
			Config: fastletapi.RuntimeSandboxConfig{
				Identity: fastletapi.SandboxIdentity{
					Namespace: "default", Name: "live-sb", SandboxUID: "uid-live",
					FastletPodUID: "pod-uid-a", InstanceGeneration: 2,
					RuntimeInstanceID: "inst-live", AssignmentAttempt: 1, RouteGeneration: 1,
				},
				Desired: fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
			},
			Observation:         runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified},
			RecoveryRequired:    true,
			BootRecoveryPending: true,
			Recovered:           true,
		}

		rt := &fakeBackendRuntime{
			recoverPublishFn: func(context.Context) ([]runtimecontract.RecoveredPublishingTask, error) {
				steps = append(steps, "publish")
				return nil, nil
			},
			recoverFn: func(ctx context.Context, retireOwner runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error) {
				steps = append(steps, "runtime")
				if err := retireOwner(ctx, deadSandbox); err != nil {
					return nil, err
				}
				steps = append(steps, "retired")
				return []*runtimecontract.Sandbox{liveSandbox}, nil
			},
		}
		manager, err := NewSandboxManagerWithBackend(
			runtimecontract.Backend{
				Runtime: rt,
				Capabilities: runtimecontract.Capabilities{
					SnapshotPublishRecovery: rt,
				},
			},
			func(context.Context) runtimecontract.CapabilityReport {
				steps = append(steps, "probe")
				return runtimecontract.CapabilityReport{State: runtimecatalog.CapabilityReady}
			},
			SandboxManagerConfig{
				Capacity:       2,
				FastletPodUID:  "pod-uid-a",
				RecoverOnStart: true,
				ActionManager:  actions,
			},
		)
		require.NoError(t, err)

		require.NoError(t, manager.Recover(t.Context()))
		assert.Equal(t, []string{"probe", "publish", "runtime", "retired"}, steps)
		assert.True(t, manager.RuntimeReady())

		manager.mu.RLock()
		recovered := manager.sandboxes["uid-live"]
		manager.mu.RUnlock()
		require.NotNil(t, recovered)
		assert.True(t, recovered.Recovered)
		assert.True(t, recovered.RecoveryRequired)
		assert.True(t, recovered.BootRecoveryPending)
	})
}

func TestBackendCreateSnapshotRejectsIneligibleInstanceViaCheckSnapshotWithoutSideEffects(t *testing.T) {
	var seenInput *runtimecontract.SnapshotInput
	rt := &fakeBackendRuntime{
		checkSnapshotFn: func(_ context.Context, input *runtimecontract.SnapshotInput) error {
			seenInput = input
			return ErrSnapshotUnsupported
		},
	}
	manager, err := NewSandboxManagerWithBackend(
		runtimecontract.Backend{
			Runtime: rt,
			Capabilities: runtimecontract.Capabilities{
				Node: runtimecontract.NodeCapabilities{
					RootfsOnlySnapshots: true,
				},
				Snapshots: rt,
			},
		},
		readyProbe,
		SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-a"},
	)
	require.NoError(t, err)

	req := snapshotRequest("snap-ineligible")
	req.Snapshot.Mode = fastletapi.SnapshotModeRootfsOnly
	_, err = manager.CreateSandbox(t.Context(), &fastletapi.CreateSandboxRequest{
		RequestID:      "create-snap-target",
		SpecGeneration: 1,
		Identity:       req.Identity.Sandbox,
		Sandbox:        fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
	})
	require.NoError(t, err)

	resp, err := manager.CreateSnapshot(t.Context(), req)
	requireFastletCode(t, err, fastletapi.ErrorSnapshotUnsupported)
	require.NotNil(t, resp)
	assert.Equal(t, fastletapi.CreateDispositionRejectedBeforeSideEffects, resp.Disposition)
	require.NotNil(t, seenInput)
	assert.Equal(t, req.Identity.Sandbox, *seenInput.Identity)
	assert.Equal(t, fastletapi.SnapshotModeRootfsOnly, seenInput.Mode)

	rt.mu.Lock()
	assert.Equal(t, 1, rt.checkSnapshotCalls)
	assert.Zero(t, rt.createSnapCalls, "rejected CheckSnapshot must never start capture")
	rt.mu.Unlock()

	manager.mu.RLock()
	assert.Empty(t, manager.snapshots, "rejected CheckSnapshot must not register any snapshot task")
	manager.mu.RUnlock()
}

func TestBackendRecoverHandlesNonRunningSandboxesWithoutDeadlock(t *testing.T) {
	newRecovered := func(uid string, state runtimecontract.ObservationState, msg string) *runtimecontract.Sandbox {
		return &runtimecontract.Sandbox{
			Config: fastletapi.RuntimeSandboxConfig{
				Identity: fastletapi.SandboxIdentity{
					Namespace: "default", Name: uid, SandboxUID: uid,
					FastletPodUID: "pod-uid-a", InstanceGeneration: 1,
					RuntimeInstanceID: "inst-" + uid, AssignmentAttempt: 1, RouteGeneration: 1,
				},
				Desired: fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
			},
			Observation: runtimecontract.RuntimeObservation{State: state, Message: msg},
			Recovered:   true,
		}
	}

	observations := map[string]runtimecontract.RuntimeObservation{
		"sb-ok":       {State: runtimecontract.ObservationRunningVerified},
		"sb-exited":   {State: runtimecontract.ObservationExitedConfirmed, Message: "container stopped"},
		"sb-unknown":  {State: runtimecontract.ObservationUnknown, Message: "kata task absent"},
		"sb-starting": {State: runtimecontract.ObservationStarting, Message: "task created"},
	}

	rt := &fakeBackendRuntime{
		recoverFn: func(context.Context, runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error) {
			return []*runtimecontract.Sandbox{
				newRecovered("sb-ok", observations["sb-ok"].State, observations["sb-ok"].Message),
				newRecovered("sb-exited", observations["sb-exited"].State, observations["sb-exited"].Message),
				newRecovered("sb-unknown", observations["sb-unknown"].State, observations["sb-unknown"].Message),
				newRecovered("sb-starting", observations["sb-starting"].State, observations["sb-starting"].Message),
			}, nil
		},
		accessFn: func(_ context.Context, id fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
			if observations[id.SandboxUID].State != runtimecontract.ObservationRunningVerified {
				return dataplane.AccessDescriptor{}, runtimecontract.ErrRuntimeCapabilityUnavailable
			}
			return dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: "172.30.0.10"}, nil
		},
		inspectFn: func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
			obs := observations[id.SandboxUID]
			return &runtimecontract.Sandbox{
				Config:      fastletapi.RuntimeSandboxConfig{Identity: id},
				Observation: obs,
			}, nil
		},
	}

	publisher := &admissionRoutePublisher{}
	manager, err := NewSandboxManagerWithBackend(
		runtimecontract.Backend{
			Runtime:      rt,
			Capabilities: runtimecontract.Capabilities{Access: rt},
		},
		readyProbe,
		SandboxManagerConfig{
			Capacity:       4,
			FastletPodUID:  "pod-uid-a",
			RecoverOnStart: true,
			RoutePublisher: publisher,
		},
	)
	require.NoError(t, err)

	require.NoError(t, manager.Recover(t.Context()))
	assert.True(t, manager.Ready(), "non-running recovered sandboxes must not deadlock Recover")
	admission, _, _ := manager.State()
	assert.Equal(t, 4, admission.Used)

	publisher.mu.Lock()
	require.Len(t, publisher.reconciled, 1)
	reconciledByUID := make(map[string]RoutePublication, len(publisher.reconciled[0]))
	for _, pub := range publisher.reconciled[0] {
		reconciledByUID[pub.SandboxUID] = pub
	}
	assert.Len(t, reconciledByUID, 3, "exited sandbox is omitted; unverified sandboxes are reversibly suspended")
	require.Contains(t, reconciledByUID, "sb-ok")
	assert.False(t, reconciledByUID["sb-ok"].Suspended)
	require.Contains(t, reconciledByUID, "sb-unknown")
	assert.True(t, reconciledByUID["sb-unknown"].Suspended, "ObservationUnknown must be suspended rather than tombstoned")
	require.Contains(t, reconciledByUID, "sb-starting")
	assert.True(t, reconciledByUID["sb-starting"].Suspended, "ObservationStarting must be suspended rather than tombstoned")
	assert.NotContains(t, reconciledByUID, "sb-exited")
	publisher.mu.Unlock()

	statuses := make(map[string]fastletapi.SandboxStatus, 4)
	for _, st := range manager.GetSandboxStatuses(t.Context()) {
		statuses[st.SandboxID] = st
	}
	assert.Equal(t, fastletapi.RuntimeStateReady, statuses["sb-ok"].Runtime.State)
	assert.Equal(t, fastletapi.RuntimeStateFailed, statuses["sb-exited"].Runtime.State)
	assert.Equal(t, "container stopped", statuses["sb-exited"].Runtime.Message)
	assert.Equal(t, fastletapi.RuntimeStateUnavailable, statuses["sb-unknown"].Runtime.State)
	assert.Equal(t, fastletapi.RuntimeStateUnavailable, statuses["sb-starting"].Runtime.State)
}

func TestBackendReconcileProxyRoutesPreservesHealthyRoutesWhenOneSandboxExits(t *testing.T) {
	var mu sync.Mutex
	exitedUID := ""

	rt := &fakeBackendRuntime{
		accessFn: func(_ context.Context, id fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
			mu.Lock()
			isExited := id.SandboxUID == exitedUID
			mu.Unlock()
			if isExited {
				return dataplane.AccessDescriptor{}, runtimecontract.ErrRuntimeCapabilityUnavailable
			}
			return dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: "172.30.0.10"}, nil
		},
		inspectFn: func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
			mu.Lock()
			isExited := id.SandboxUID == exitedUID
			mu.Unlock()
			if isExited {
				return &runtimecontract.Sandbox{
					Config:      fastletapi.RuntimeSandboxConfig{Identity: id},
					Observation: runtimecontract.RuntimeObservation{State: runtimecontract.ObservationExitedConfirmed, Message: "container stopped"},
				}, nil
			}
			return &runtimecontract.Sandbox{
				Config:      fastletapi.RuntimeSandboxConfig{Identity: id},
				Observation: runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified},
			}, nil
		},
	}

	publisher := &admissionRoutePublisher{}
	manager, err := NewSandboxManagerWithBackend(
		runtimecontract.Backend{
			Runtime:      rt,
			Capabilities: runtimecontract.Capabilities{Access: rt},
		},
		readyProbe,
		SandboxManagerConfig{
			Capacity:       2,
			FastletPodUID:  "pod-uid-a",
			RoutePublisher: publisher,
		},
	)
	require.NoError(t, err)

	reqHealthy := ensureRequest("sb-healthy", 1, 1)
	reqExited := ensureRequest("sb-exited", 1, 1)
	_, err = manager.CreateSandbox(t.Context(), reqHealthy)
	require.NoError(t, err)
	_, err = manager.CreateSandbox(t.Context(), reqExited)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		manager.mu.RLock()
		defer manager.mu.RUnlock()
		return manager.sandboxes["sb-healthy"].Phase == sandboxStateRunning &&
			manager.sandboxes["sb-exited"].Phase == sandboxStateRunning
	}, time.Second, 5*time.Millisecond)

	// Simulate an unexpected exit before GetSandboxStatuses runs, followed by proxy reconnect.
	mu.Lock()
	exitedUID = "sb-exited"
	mu.Unlock()

	require.NoError(t, manager.ReconcileProxyRoutes(t.Context()))
	assert.True(t, manager.Ready(), "one exited container must not revoke route readiness for healthy sandboxes")

	publisher.mu.Lock()
	require.NotEmpty(t, publisher.reconciled)
	lastRoutes := publisher.reconciled[len(publisher.reconciled)-1]
	require.Len(t, lastRoutes, 1)
	assert.Equal(t, "sb-healthy", lastRoutes[0].SandboxUID)
	publisher.mu.Unlock()

	admission, _, _ := manager.State()
	assert.Equal(t, 2, admission.Used, "exited container retains capacity until DeleteSandbox cleans it up")
}

func TestBackendDirectTransitionFromRunningToUnverifiedObservationReportsUnavailable(t *testing.T) {
	for _, state := range []runtimecontract.ObservationState{
		runtimecontract.ObservationUnknown,
		runtimecontract.ObservationStarting,
	} {
		for _, withLiveRecovery := range []bool{false, true} {
			name := string(state)
			if withLiveRecovery {
				name += "-with-live-recovery"
			} else {
				name += "-without-live-recovery"
			}
			t.Run(name, func(t *testing.T) {
				rt := &fakeBackendRuntime{}
				caps := runtimecontract.Capabilities{TerminalFailure: rt}
				if withLiveRecovery {
					caps.LiveRecovery = rt
				}
				manager, err := NewSandboxManagerWithBackend(
					runtimecontract.Backend{Runtime: rt, Capabilities: caps},
					readyProbe,
					SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a"},
				)
				require.NoError(t, err)

				req := ensureRequest("sb-degrade", 1, 1)
				_, err = manager.CreateSandbox(t.Context(), req)
				require.NoError(t, err)
				manager.mu.Lock()
				meta := manager.sandboxes[req.Identity.SandboxUID]
				meta.InfraServices = []infracontract.ServiceEndpoint{{Component: "execd", Protocol: "http", Port: 44772}}
				meta.InfraDiagnostics = []infracontract.ComponentDiagnostic{{Component: "execd", State: string(apiv1alpha2.InfraComponentReady)}}
				manager.mu.Unlock()

				// Directly transition from RunningVerified to Unknown/Starting with RecoveryRequired=false.
				rt.mu.Lock()
				rt.inspectFn = func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
					return &runtimecontract.Sandbox{
						Config:           fastletapi.RuntimeSandboxConfig{Identity: id},
						RecoveryRequired: false,
						Observation: runtimecontract.RuntimeObservation{
							State:   state,
							Message: "liveness unverified",
						},
					}, nil
				}
				rt.mu.Unlock()

				statuses := manager.GetSandboxStatuses(t.Context())
				require.Len(t, statuses, 1)
				assert.Equal(t, fastletapi.RuntimeStateUnavailable, statuses[0].Runtime.State)
				assert.Equal(t, fastletapi.DataPlaneStateUnavailable, statuses[0].DataPlane.State)
				assert.Equal(t, "liveness unverified", statuses[0].Runtime.Message)
				require.Len(t, statuses[0].InfraComponents, 1)
				assert.Zero(t, statuses[0].InfraComponents[0].ObservedRouteGeneration,
					"degraded data plane must not advertise a live ObservedRouteGeneration")

				rt.mu.Lock()
				assert.Zero(t, rt.recordCalls, "unverified observation must never trigger terminal failure recording")
				assert.Empty(t, rt.deletedIDs, "unverified observation must never trigger deletion")
				rt.mu.Unlock()
			})
		}
	}
}

func TestBackendRecoverUnavailableTransitionsToConfirmedExit(t *testing.T) {
	for _, withTerminalFailure := range []bool{true, false} {
		name := "without-terminal-failure"
		if withTerminalFailure {
			name = "with-terminal-failure"
		}
		t.Run(name, func(t *testing.T) {
			identity := ensureRequest("sb-unavail-exit", 1, 1).Identity
			var mu sync.Mutex
			currentObs := runtimecontract.RuntimeObservation{
				State:   runtimecontract.ObservationUnknown,
				Message: "task absent after restart",
			}

			rt := &fakeBackendRuntime{
				recoverFn: func(context.Context, runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error) {
					return []*runtimecontract.Sandbox{{
						Config: fastletapi.RuntimeSandboxConfig{
							Identity: identity,
							Desired:  fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
						},
						Observation: currentObs,
						Recovered:   true,
					}}, nil
				},
				inspectFn: func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
					mu.Lock()
					obs := currentObs
					mu.Unlock()
					return &runtimecontract.Sandbox{
						Config:      fastletapi.RuntimeSandboxConfig{Identity: id},
						Observation: obs,
					}, nil
				},
			}
			var caps runtimecontract.Capabilities
			if withTerminalFailure {
				caps.TerminalFailure = rt
			}
			manager, err := NewSandboxManagerWithBackend(
				runtimecontract.Backend{Runtime: rt, Capabilities: caps},
				readyProbe,
				SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a", RecoverOnStart: true},
			)
			require.NoError(t, err)
			require.NoError(t, manager.Recover(t.Context()))

			manager.mu.RLock()
			require.Equal(t, sandboxStateRuntimeUnavailable, manager.sandboxes[identity.SandboxUID].Phase)
			manager.mu.RUnlock()

			// Now the runtime confirms the Sandbox exited.
			mu.Lock()
			currentObs = runtimecontract.RuntimeObservation{
				State:   runtimecontract.ObservationExitedConfirmed,
				Message: "process confirmed gone",
			}
			mu.Unlock()

			statuses := manager.GetSandboxStatuses(t.Context())
			require.Len(t, statuses, 1)
			assert.Equal(t, fastletapi.RuntimeStateFailed, statuses[0].Runtime.State)
			assert.Equal(t, fastletapi.DataPlaneStateFailed, statuses[0].DataPlane.State)

			if withTerminalFailure {
				require.Eventually(t, func() bool {
					admission, _, _ := manager.State()
					rt.mu.Lock()
					defer rt.mu.Unlock()
					return rt.recordCalls == 1 && rt.cleanupCalls == 1 && admission.Used == 0
				}, time.Second, 5*time.Millisecond, "recovered unavailable sandbox must reclaim and release capacity on confirmed exit")
			} else {
				manager.mu.RLock()
				phase := manager.sandboxes[identity.SandboxUID].Phase
				manager.mu.RUnlock()
				assert.Equal(t, sandboxStateRuntimeExited, phase)

				inspected, inspectErr := manager.InspectSandboxContext(t.Context(), &fastletapi.InspectSandboxRequest{Identity: identity})
				require.NoError(t, inspectErr)
				assert.Equal(t, fastletapi.RuntimeStateFailed, inspected.Sandbox.Runtime.State)

				replayed, replayErr := manager.CreateSandbox(t.Context(), ensureRequest(identity.SandboxUID, 1, 1))
				require.NoError(t, replayErr)
				assert.Equal(t, fastletapi.CreateDispositionExisting, replayed.Disposition)
				assert.Equal(t, fastletapi.RuntimeStateFailed, replayed.Sandbox.Runtime.State)
			}
		})
	}
}

func TestBackendCreateReadyReturnsImmediatelyWhenSandboxExitsWithoutTerminalFailure(t *testing.T) {
	rt := &fakeBackendRuntime{}
	manager, err := NewSandboxManagerWithBackend(
		runtimecontract.Backend{Runtime: rt},
		readyProbe,
		SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a"},
	)
	require.NoError(t, err)

	req := ensureRequest("sb-ready-exited", 1, 1)
	_, err = manager.CreateSandbox(t.Context(), req)
	require.NoError(t, err)

	rt.mu.Lock()
	rt.inspectFn = func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
		return &runtimecontract.Sandbox{
			Config:      fastletapi.RuntimeSandboxConfig{Identity: id},
			Observation: runtimecontract.RuntimeObservation{State: runtimecontract.ObservationExitedConfirmed, Message: "container exited 137"},
		}, nil
	}
	rt.mu.Unlock()

	_ = manager.GetSandboxStatuses(t.Context())

	// Replaying CreateSandbox with Completion=READY must fail immediately with
	// ErrorRuntimeUnavailable instead of blocking until the caller's deadline.
	readyReq := ensureRequest("sb-ready-exited", 1, 1)
	readyReq.Completion = fastletapi.CreateCompletionReady
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()

	resp, err := manager.CreateSandbox(ctx, readyReq)
	requireFastletCode(t, err, fastletapi.ErrorRuntimeUnavailable)
	require.NotNil(t, resp)
	require.NotNil(t, resp.Sandbox)
	assert.Equal(t, fastletapi.RuntimeStateFailed, resp.Sandbox.Runtime.State)
	assert.Contains(t, err.Error(), "container exited 137")
}

func TestBackendRecoverRetiresIdentityOnlyAnchorWithConfiguredActionsV2(t *testing.T) {
	caller := &strictDeleteActionCaller{}
	actions, err := fastletaction.NewManagerWithAPIVersion([]apiv1alpha2.ActionHandler{{
		Name:           "egress",
		TargetHTTPPort: 18080,
	}}, actionapi.APIVersionV2, caller)
	require.NoError(t, err)

	// Mirrors containerd.sandboxFromAnchor: carries Identity only, leaving
	// ActionsAPIVersion empty and RouteGeneration zero.
	anchorOnly := &runtimecontract.Sandbox{
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: fastletapi.SandboxIdentity{
				Namespace: "default", Name: "dead-ctr", SandboxUID: "uid-anchor-only",
				FastletPodUID: "pod-uid-a", InstanceGeneration: 3,
				RuntimeInstanceID: "inst-anchor", AssignmentAttempt: 2,
			},
		},
		Observation: runtimecontract.RuntimeObservation{State: runtimecontract.ObservationExitedConfirmed},
		Recovered:   true,
	}

	retired := false
	rt := &fakeBackendRuntime{
		recoverFn: func(ctx context.Context, retireOwner runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error) {
			if err := retireOwner(ctx, anchorOnly); err != nil {
				return nil, err
			}
			retired = true
			return nil, nil
		},
	}
	manager, err := NewSandboxManagerWithBackend(
		runtimecontract.Backend{Runtime: rt},
		readyProbe,
		SandboxManagerConfig{
			Capacity:       1,
			FastletPodUID:  "pod-uid-a",
			RecoverOnStart: true,
			ActionManager:  actions,
		},
	)
	require.NoError(t, err)

	require.NoError(t, manager.Recover(t.Context()))
	assert.True(t, retired, "identity-only containerd anchor must retire cleanly under Actions v2")
	assert.True(t, manager.RuntimeReady())
}

func TestBackendRecoverUnavailablePromotesToRunningAndPublishesRoute(t *testing.T) {
	identity := ensureRequest("sb-unavail-promote", 1, 1).Identity
	var mu sync.Mutex
	currentObs := runtimecontract.RuntimeObservation{
		State:   runtimecontract.ObservationStarting,
		Message: "container task created",
	}

	rt := &fakeBackendRuntime{
		recoverFn: func(context.Context, runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error) {
			return []*runtimecontract.Sandbox{{
				Config: fastletapi.RuntimeSandboxConfig{
					Identity: identity,
					Desired:  fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
				},
				Observation: currentObs,
				Recovered:   true,
			}}, nil
		},
		inspectFn: func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
			mu.Lock()
			obs := currentObs
			mu.Unlock()
			return &runtimecontract.Sandbox{
				Config:      fastletapi.RuntimeSandboxConfig{Identity: id},
				Observation: obs,
			}, nil
		},
		accessFn: func(_ context.Context, id fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
			mu.Lock()
			verified := currentObs.VerifiedRunning()
			mu.Unlock()
			if !verified {
				return dataplane.AccessDescriptor{}, runtimecontract.ErrRuntimeCapabilityUnavailable
			}
			return dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: "172.30.0.22"}, nil
		},
	}

	publisher := &admissionRoutePublisher{}
	manager, err := NewSandboxManagerWithBackend(
		runtimecontract.Backend{
			Runtime:      rt,
			Capabilities: runtimecontract.Capabilities{Access: rt},
		},
		readyProbe,
		SandboxManagerConfig{
			Capacity:       1,
			FastletPodUID:  "pod-uid-a",
			RecoverOnStart: true,
			RoutePublisher: publisher,
		},
	)
	require.NoError(t, err)
	require.NoError(t, manager.Recover(t.Context()))

	// Initially unavailable and unrouted.
	statuses := manager.GetSandboxStatuses(t.Context())
	require.Len(t, statuses, 1)
	assert.Equal(t, fastletapi.RuntimeStateUnavailable, statuses[0].Runtime.State)
	publisher.mu.Lock()
	assert.Empty(t, publisher.applied)
	publisher.mu.Unlock()

	// Task finishes starting / paused container resumes -> RunningVerified.
	mu.Lock()
	currentObs = runtimecontract.RuntimeObservation{
		State:   runtimecontract.ObservationRunningVerified,
		Message: "running",
	}
	mu.Unlock()

	statuses = manager.GetSandboxStatuses(t.Context())
	require.Len(t, statuses, 1)
	assert.Equal(t, fastletapi.RuntimeStateReady, statuses[0].Runtime.State)

	// Data-plane worker publishes the route and promotes the Sandbox to running.
	require.Eventually(t, func() bool {
		manager.mu.RLock()
		phase := manager.sandboxes[identity.SandboxUID].Phase
		manager.mu.RUnlock()
		return phase == sandboxStateRunning
	}, time.Second, 5*time.Millisecond)

	publisher.mu.Lock()
	require.Len(t, publisher.applied, 1)
	assert.Equal(t, identity.SandboxUID, publisher.applied[0].SandboxUID)
	publisher.mu.Unlock()

	statuses = manager.GetSandboxStatuses(t.Context())
	require.Len(t, statuses, 1)
	assert.Equal(t, fastletapi.RuntimeStateReady, statuses[0].Runtime.State)
	assert.Equal(t, fastletapi.DataPlaneStateReady, statuses[0].DataPlane.State)
}

func TestBackendUnverifiedTransitionSuspendsAndRestoresRealProxyRoute(t *testing.T) {
	store := fastletproxy.NewStore()
	socket := filepath.Join(t.TempDir(), "p.sock")
	srvCtx, cancelSrv := context.WithCancel(t.Context())
	srvDone := make(chan error, 1)
	go func() { srvDone <- (&fastletproxy.ControlServer{Store: store, SocketPath: socket}).Serve(srvCtx) }()
	t.Cleanup(func() { cancelSrv(); require.NoError(t, <-srvDone) })

	client := fastletproxy.NewControlClient(socket)
	require.Eventually(t, func() bool {
		_, err := client.Snapshot(t.Context())
		return err == nil
	}, time.Second, time.Millisecond)

	var mu sync.Mutex
	currentObs := runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
	rt := &fakeBackendRuntime{
		inspectFn: func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
			mu.Lock()
			obs := currentObs
			mu.Unlock()
			return &runtimecontract.Sandbox{
				Config:      fastletapi.RuntimeSandboxConfig{Identity: id},
				Observation: obs,
			}, nil
		},
		accessFn: func(_ context.Context, id fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
			mu.Lock()
			verified := currentObs.VerifiedRunning()
			mu.Unlock()
			if !verified {
				return dataplane.AccessDescriptor{}, runtimecontract.ErrRuntimeCapabilityUnavailable
			}
			return dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: "172.30.0.33"}, nil
		},
	}

	// Backend without LiveRecovery (mirrors containerd).
	manager, err := NewSandboxManagerWithBackend(
		runtimecontract.Backend{
			Runtime:      rt,
			Capabilities: runtimecontract.Capabilities{Access: rt},
		},
		readyProbe,
		SandboxManagerConfig{
			Capacity:       1,
			FastletPodUID:  "pod-uid-a",
			RoutePublisher: fastletproxy.NewRoutePublisher(client),
		},
	)
	require.NoError(t, err)

	req := ensureRequest("sb-real-proxy", 1, 1)
	_, err = manager.CreateSandbox(t.Context(), req)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		_, lookupErr := store.Lookup("sb-real-proxy")
		return lookupErr == nil
	}, time.Second, 5*time.Millisecond)

	// Transition directly to ObservationUnknown with RecoveryRequired=false.
	mu.Lock()
	currentObs = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationUnknown, Message: "task paused"}
	mu.Unlock()

	statuses := manager.GetSandboxStatuses(t.Context())
	require.Len(t, statuses, 1)
	assert.Equal(t, fastletapi.RuntimeStateUnavailable, statuses[0].Runtime.State)
	assert.Equal(t, fastletapi.DataPlaneStateUnavailable, statuses[0].DataPlane.State)

	// InspectSandboxContext must observe the same Unavailable state and the
	// real proxy route must be reversibly suspended (draining, not deleted).
	inspected, err := manager.InspectSandboxContext(t.Context(), &fastletapi.InspectSandboxRequest{Identity: req.Identity})
	require.NoError(t, err)
	assert.Equal(t, fastletapi.RuntimeStateUnavailable, inspected.Sandbox.Runtime.State)
	_, err = store.Lookup("sb-real-proxy")
	require.ErrorIs(t, err, fastletproxy.ErrRouteDraining)

	// Proxy reconnect reconciliation must suspend rather than delete/tombstone.
	require.NoError(t, manager.ReconcileProxyRoutes(t.Context()))
	require.Len(t, store.Snapshot().Routes, 1, "ReconcileProxyRoutes must not tombstone an unverified live route")

	// Recover back to ObservationRunningVerified: same RouteGeneration must resume and serve traffic.
	mu.Lock()
	currentObs = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
	mu.Unlock()

	_ = manager.GetSandboxStatuses(t.Context())
	require.Eventually(t, func() bool {
		_, lookupErr := store.Lookup("sb-real-proxy")
		return lookupErr == nil
	}, time.Second, 5*time.Millisecond, "RouteGeneration must remain resumable after unverified suspension")
}

func TestBackendLiveRecoveryWithUnknownObservationConvergesToReady(t *testing.T) {
	t.Run("Running -> RecoveryRequired+Unknown -> RunningVerified", func(t *testing.T) {
		var mu sync.Mutex
		recoveryRequired := false
		currentObs := runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
		reconcileCalls := 0
		reconcileErr := errors.New("guest still thawing")

		rt := &fakeBackendRuntime{
			inspectFn: func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
				mu.Lock()
				req := recoveryRequired
				obs := currentObs
				mu.Unlock()
				return &runtimecontract.Sandbox{
					Config:           fastletapi.RuntimeSandboxConfig{Identity: id},
					RecoveryRequired: req,
					Observation:      obs,
				}, nil
			},
			reconcileFn: func(context.Context, fastletapi.SandboxIdentity) error {
				mu.Lock()
				defer mu.Unlock()
				reconcileCalls++
				if reconcileErr != nil {
					return reconcileErr
				}
				recoveryRequired = false
				currentObs = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
				return nil
			},
			accessFn: func(_ context.Context, _ fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
				mu.Lock()
				ok := !recoveryRequired && currentObs.VerifiedRunning()
				mu.Unlock()
				if !ok {
					return dataplane.AccessDescriptor{}, runtimecontract.ErrRuntimeCapabilityUnavailable
				}
				return dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: "172.30.0.44"}, nil
			},
		}
		publisher := &admissionRoutePublisher{}
		manager, err := NewSandboxManagerWithBackend(
			runtimecontract.Backend{
				Runtime: rt,
				Capabilities: runtimecontract.Capabilities{
					Access:       rt,
					LiveRecovery: rt,
				},
			},
			readyProbe,
			SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a", RoutePublisher: publisher},
		)
		require.NoError(t, err)

		req := ensureRequest("sb-live-rec", 1, 1)
		_, err = manager.CreateSandbox(t.Context(), req)
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			manager.mu.RLock()
			defer manager.mu.RUnlock()
			return manager.sandboxes["sb-live-rec"].Phase == sandboxStateRunning
		}, time.Second, 5*time.Millisecond)

		// Enter DirectVM recovery fence (RecoveryRequired=true + ObservationUnknown).
		mu.Lock()
		recoveryRequired = true
		currentObs = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationUnknown, Message: "capture fenced"}
		mu.Unlock()

		statuses := manager.GetSandboxStatuses(t.Context())
		require.Len(t, statuses, 1)
		assert.Equal(t, fastletapi.RuntimeStateUnavailable, statuses[0].Runtime.State)
		manager.mu.RLock()
		assert.Equal(t, sandboxStateRunning, manager.sandboxes["sb-live-rec"].Phase, "RecoveryRequired must not overwrite phase to runtime-unavailable")
		assert.True(t, manager.sandboxes["sb-live-rec"].RecoveryRequired)
		manager.mu.RUnlock()

		require.Eventually(t, func() bool {
			mu.Lock()
			defer mu.Unlock()
			manager.mu.RLock()
			workers := len(manager.recoveryWorkers)
			manager.mu.RUnlock()
			return reconcileCalls >= 1 && workers == 0
		}, time.Second, 5*time.Millisecond)

		// Unblock ReconcileSandbox and verify recovery converges back to Ready.
		mu.Lock()
		reconcileErr = nil
		mu.Unlock()

		_ = manager.GetSandboxStatuses(t.Context())
		require.Eventually(t, func() bool {
			manager.mu.RLock()
			meta := manager.sandboxes["sb-live-rec"]
			ready := !meta.RecoveryRequired && meta.Phase == sandboxStateRunning
			manager.mu.RUnlock()
			return ready
		}, time.Second, 5*time.Millisecond, "LiveRecovery must clear RecoveryRequired and return Sandbox to running")
	})

	t.Run("Unavailable -> RecoveryRequired+Unknown -> RunningVerified", func(t *testing.T) {
		identity := ensureRequest("sb-unavail-live-rec", 1, 1).Identity
		var mu sync.Mutex
		recoveryRequired := false
		currentObs := runtimecontract.RuntimeObservation{State: runtimecontract.ObservationUnknown, Message: "unverified on startup"}
		reconcileCalls := 0

		rt := &fakeBackendRuntime{
			recoverFn: func(context.Context, runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error) {
				return []*runtimecontract.Sandbox{{
					Config: fastletapi.RuntimeSandboxConfig{
						Identity: identity,
						Desired:  fastletapi.SandboxDesiredSpec{Image: "alpine:latest"},
					},
					Observation: currentObs,
					Recovered:   true,
				}}, nil
			},
			inspectFn: func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
				mu.Lock()
				req := recoveryRequired
				obs := currentObs
				mu.Unlock()
				return &runtimecontract.Sandbox{
					Config:           fastletapi.RuntimeSandboxConfig{Identity: id},
					RecoveryRequired: req,
					Observation:      obs,
				}, nil
			},
			reconcileFn: func(context.Context, fastletapi.SandboxIdentity) error {
				mu.Lock()
				defer mu.Unlock()
				reconcileCalls++
				recoveryRequired = false
				currentObs = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
				return nil
			},
			accessFn: func(_ context.Context, _ fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
				return dataplane.AccessDescriptor{Kind: dataplane.AccessKindDirectIP, Address: "172.30.0.45"}, nil
			},
		}
		publisher := &admissionRoutePublisher{}
		manager, err := NewSandboxManagerWithBackend(
			runtimecontract.Backend{
				Runtime: rt,
				Capabilities: runtimecontract.Capabilities{
					Access:       rt,
					LiveRecovery: rt,
				},
			},
			readyProbe,
			SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a", RecoverOnStart: true, RoutePublisher: publisher},
		)
		require.NoError(t, err)
		require.NoError(t, manager.Recover(t.Context()))

		manager.mu.RLock()
		require.Equal(t, sandboxStateRuntimeUnavailable, manager.sandboxes[identity.SandboxUID].Phase)
		manager.mu.RUnlock()

		// Transition into RecoveryRequired while in sandboxStateRuntimeUnavailable.
		mu.Lock()
		recoveryRequired = true
		mu.Unlock()

		_ = manager.GetSandboxStatuses(t.Context())
		require.Eventually(t, func() bool {
			mu.Lock()
			calls := reconcileCalls
			mu.Unlock()
			manager.mu.RLock()
			meta := manager.sandboxes[identity.SandboxUID]
			ready := !meta.RecoveryRequired && meta.Phase == sandboxStateRunning
			manager.mu.RUnlock()
			return calls >= 1 && ready
		}, time.Second, 5*time.Millisecond, "sandboxStateRuntimeUnavailable must allow LiveRecovery to run and converge to running")
	})
}

func TestBackendMarkRuntimeExitedWithdrawsActiveProxyRoute(t *testing.T) {
	var mu sync.Mutex
	currentObs := runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
	rt := &fakeBackendRuntime{
		inspectFn: func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
			mu.Lock()
			obs := currentObs
			mu.Unlock()
			return &runtimecontract.Sandbox{
				Config:      fastletapi.RuntimeSandboxConfig{Identity: id},
				Observation: obs,
			}, nil
		},
	}
	publisher := &admissionRoutePublisher{}
	manager, err := NewSandboxManagerWithBackend(
		runtimecontract.Backend{
			Runtime:      rt,
			Capabilities: runtimecontract.Capabilities{Access: rt},
		},
		readyProbe,
		SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a", RoutePublisher: publisher},
	)
	require.NoError(t, err)

	req := ensureRequest("sb-exit-route", 1, 1)
	_, err = manager.CreateSandbox(t.Context(), req)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		publisher.mu.Lock()
		defer publisher.mu.Unlock()
		return len(publisher.applied) == 1
	}, time.Second, 5*time.Millisecond)

	mu.Lock()
	currentObs = runtimecontract.RuntimeObservation{State: runtimecontract.ObservationExitedConfirmed, Message: "container stopped"}
	mu.Unlock()

	statuses := manager.GetSandboxStatuses(t.Context())
	require.Len(t, statuses, 1)
	assert.Equal(t, fastletapi.RuntimeStateFailed, statuses[0].Runtime.State)
	assert.Equal(t, fastletapi.DataPlaneStateFailed, statuses[0].DataPlane.State)

	publisher.mu.Lock()
	require.Len(t, publisher.removed, 1, "markRuntimeExited must immediately withdraw the active proxy route")
	assert.Equal(t, "sb-exit-route", publisher.removed[0].SandboxUID)
	publisher.mu.Unlock()
}

func TestBackendHandleActionTerminalFailureWorksInRuntimeUnavailablePhase(t *testing.T) {
	rt := &fakeBackendRuntime{}
	manager, err := NewSandboxManagerWithBackend(
		runtimecontract.Backend{Runtime: rt},
		readyProbe,
		SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a"},
	)
	require.NoError(t, err)

	req := ensureRequest("sb-fail-action-unavail", 1, 1)
	_, err = manager.CreateSandbox(t.Context(), req)
	require.NoError(t, err)

	manager.mu.Lock()
	meta := manager.sandboxes[req.Identity.SandboxUID]
	meta.Phase = sandboxStateRuntimeUnavailable
	attachment := actionAttachment(meta)
	manager.mu.Unlock()

	manager.handleActionTerminalFailure(req.Identity.SandboxUID, attachment, "init-exec", "hook exited non-zero")

	require.Eventually(t, func() bool {
		manager.mu.RLock()
		phase := manager.sandboxes[req.Identity.SandboxUID].Phase
		manager.mu.RUnlock()
		return phase == sandboxStateRuntimeFailed
	}, time.Second, 5*time.Millisecond, "FailSandbox callback must still terminate a sandbox in runtime-unavailable phase")

	// A subsequent RunningVerified inspection must not resurrect the failed Sandbox.
	statuses := manager.GetSandboxStatuses(t.Context())
	require.Len(t, statuses, 1)
	assert.Equal(t, fastletapi.RuntimeStateFailed, statuses[0].Runtime.State)
}

func TestBackendSuspendRecoveryRouteSkipsAfterFenceClears(t *testing.T) {
	rt := &fakeBackendRuntime{}
	publisher := &admissionRoutePublisher{}
	manager, err := NewSandboxManagerWithBackend(
		runtimecontract.Backend{
			Runtime:      rt,
			Capabilities: runtimecontract.Capabilities{Access: rt},
		},
		readyProbe,
		SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a", RoutePublisher: publisher},
	)
	require.NoError(t, err)

	req := ensureRequest("sb-suspend-race", 1, 1)
	_, err = manager.CreateSandbox(t.Context(), req)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		manager.mu.RLock()
		phase := manager.sandboxes[req.Identity.SandboxUID].Phase
		manager.mu.RUnlock()
		publisher.mu.Lock()
		applied := len(publisher.applied)
		publisher.mu.Unlock()
		return phase == sandboxStateRunning && applied == 1
	}, time.Second, 5*time.Millisecond)

	// Simulate an overlapping heartbeat that transitions the Sandbox to
	// sandboxStateRuntimeUnavailable and blocks before acquiring routeMu while
	// a newer heartbeat observes RunningVerified and promotes it back.
	manager.routeMu.Lock()
	staleDone := make(chan struct{})
	go func() {
		defer close(staleDone)
		manager.markRuntimeUnavailable(t.Context(), req.Identity.SandboxUID, req.Identity, "transient unknown", true)
	}()

	require.Eventually(t, func() bool {
		manager.mu.RLock()
		phase := manager.sandboxes[req.Identity.SandboxUID].Phase
		manager.mu.RUnlock()
		return phase == sandboxStateRuntimeUnavailable
	}, time.Second, 5*time.Millisecond)

	_, promoted := manager.promoteUnavailableToReady(t.Context(), req.Identity.SandboxUID, req.Identity)
	require.True(t, promoted)
	manager.routeMu.Unlock()

	<-staleDone
	require.Eventually(t, func() bool {
		manager.mu.RLock()
		phase := manager.sandboxes[req.Identity.SandboxUID].Phase
		manager.mu.RUnlock()
		return phase == sandboxStateRunning
	}, time.Second, 5*time.Millisecond)

	publisher.mu.Lock()
	assert.Empty(t, publisher.removed, "stale suspendRecoveryRoute must not suspend a route after the unavailable fence cleared")
	assert.GreaterOrEqual(t, len(publisher.applied), 2)
	publisher.mu.Unlock()
}

// A failed route suspension for one unverified Sandbox must not revoke route
// readiness for the Fastlet or its verified siblings.
func TestBackendFailedRouteSuspensionIsolatesUnverifiedSandbox(t *testing.T) {
	tests := []struct {
		name string
		// suspend runs inside the proxy's SuspendRoute; call counts from 1.
		suspend                func(ctx context.Context, cancelHeartbeat context.CancelFunc, call int) error
		wantSuspendedFirstBeat bool
	}{
		{
			name: "heartbeat cancelled during suspension",
			suspend: func(ctx context.Context, cancelHeartbeat context.CancelFunc, _ int) error {
				cancelHeartbeat()
				return ctx.Err()
			},
			wantSuspendedFirstBeat: true,
		},
		{
			name: "proxy fails first suspension",
			suspend: func(_ context.Context, _ context.CancelFunc, call int) error {
				if call == 1 {
					return errors.New("proxy unavailable")
				}
				return nil
			},
			wantSuspendedFirstBeat: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const unverifiedUID, siblingUID = "sb-unverified", "sb-sibling"
			rt := &fakeBackendRuntime{}
			publisher := &admissionRoutePublisher{}
			manager, err := NewSandboxManagerWithBackend(
				runtimecontract.Backend{Runtime: rt, Capabilities: runtimecontract.Capabilities{Access: rt}},
				readyProbe,
				SandboxManagerConfig{Capacity: 2, FastletPodUID: "pod-uid-a", RoutePublisher: publisher},
			)
			require.NoError(t, err)
			for _, uid := range []string{unverifiedUID, siblingUID} {
				_, err = manager.CreateSandbox(t.Context(), ensureRequest(uid, 1, 1))
				require.NoError(t, err)
			}
			require.Eventually(t, func() bool {
				manager.mu.RLock()
				defer manager.mu.RUnlock()
				for _, uid := range []string{unverifiedUID, siblingUID} {
					if manager.sandboxes[uid].Phase != sandboxStateRunning {
						return false
					}
				}
				return true
			}, time.Second, 5*time.Millisecond)

			rt.mu.Lock()
			rt.inspectFn = func(_ context.Context, id fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
				state := runtimecontract.ObservationRunningVerified
				if id.SandboxUID == unverifiedUID {
					state = runtimecontract.ObservationUnknown
				}
				return &runtimecontract.Sandbox{
					Config:      fastletapi.RuntimeSandboxConfig{Identity: id},
					Observation: runtimecontract.RuntimeObservation{State: state},
				}, nil
			}
			rt.mu.Unlock()

			heartbeat, cancelHeartbeat := context.WithCancel(t.Context())
			defer cancelHeartbeat()
			var calls atomic.Int32
			publisher.mu.Lock()
			publisher.suspendHook = func(ctx context.Context) error {
				return tt.suspend(ctx, cancelHeartbeat, int(calls.Add(1)))
			}
			publisher.mu.Unlock()
			suspended := func() bool {
				publisher.mu.Lock()
				defer publisher.mu.Unlock()
				for _, route := range publisher.removed {
					if route.SandboxUID == unverifiedUID && route.Suspended {
						return true
					}
				}
				return false
			}
			retryIdle := func() bool {
				manager.mu.RLock()
				defer manager.mu.RUnlock()
				return !manager.routeSuspendRetrying
			}

			manager.GetSandboxStatuses(heartbeat)
			assert.True(t, manager.Ready(), "one Sandbox's suspension failure must not revoke Fastlet route readiness")
			assert.Equal(t, tt.wantSuspendedFirstBeat, suspended(), "route suspended after first heartbeat")

			statuses := manager.GetSandboxStatuses(t.Context())
			require.Len(t, statuses, 2)
			for _, status := range statuses {
				switch status.SandboxID {
				case siblingUID:
					assert.Equal(t, fastletapi.RuntimeStateReady, status.Runtime.State)
					assert.Equal(t, fastletapi.DataPlaneStateReady, status.DataPlane.State, status.DataPlane.Message)
				case unverifiedUID:
					assert.Equal(t, fastletapi.RuntimeStateUnavailable, status.Runtime.State)
					assert.Equal(t, fastletapi.DataPlaneStateUnavailable, status.DataPlane.State)
				}
			}
			require.Eventually(t, suspended, time.Second, 5*time.Millisecond,
				"a later heartbeat must suspend the unverified Sandbox's route")
			require.Eventually(t, retryIdle, time.Second, 5*time.Millisecond)

			want := calls.Load()
			manager.GetSandboxStatuses(t.Context())
			require.Eventually(t, retryIdle, time.Second, 5*time.Millisecond)
			assert.Equal(t, want, calls.Load(), "a completed suspension must not be retried")
		})
	}
}

// A suspension that finishes after its owner was replaced must leave the newer
// owner's queued retry in place, whether the stale attempt failed or not.
func TestBackendStaleRouteSuspensionKeepsNewerOwnerQueued(t *testing.T) {
	tests := []struct {
		name     string
		staleErr error
	}{
		{name: "stale attempt fails", staleErr: errors.New("proxy unavailable")},
		{name: "stale attempt succeeds", staleErr: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rt := &fakeBackendRuntime{}
			publisher := &admissionRoutePublisher{}
			manager, err := NewSandboxManagerWithBackend(
				runtimecontract.Backend{Runtime: rt, Capabilities: runtimecontract.Capabilities{Access: rt}},
				readyProbe,
				SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a", RoutePublisher: publisher},
			)
			require.NoError(t, err)
			req := ensureRequest("sb-replaced", 1, 1)
			uid := req.Identity.SandboxUID
			_, err = manager.CreateSandbox(t.Context(), req)
			require.NoError(t, err)
			require.Eventually(t, func() bool {
				manager.mu.RLock()
				defer manager.mu.RUnlock()
				return manager.sandboxes[uid].Phase == sandboxStateRunning
			}, time.Second, 5*time.Millisecond)

			manager.mu.Lock()
			stale := manager.sandboxes[uid]
			stale.Phase = sandboxStateRuntimeUnavailable
			manager.mu.Unlock()
			newer := &SandboxMetadata{}
			publisher.mu.Lock()
			publisher.suspendHook = func(context.Context) error {
				manager.mu.Lock()
				*newer = *stale
				manager.sandboxes[uid] = newer
				manager.routeSuspendRetry[uid] = newer
				manager.mu.Unlock()
				return tt.staleErr
			}
			publisher.mu.Unlock()

			manager.suspendUnavailableRoute(t.Context(), uid, stale)
			manager.mu.RLock()
			got := manager.routeSuspendRetry[uid]
			manager.mu.RUnlock()
			assert.Same(t, newer, got, "the stale owner must not replace or drop the newer owner's retry")
		})
	}
}

// A suspension that completes while the same owner goes through promotion and a
// new outage must not drop the retry queued by that newer outage.
func TestBackendRouteSuspensionCompletionKeepsLaterOutageRetry(t *testing.T) {
	rt := &fakeBackendRuntime{}
	publisher := &admissionRoutePublisher{}
	manager, err := NewSandboxManagerWithBackend(
		runtimecontract.Backend{Runtime: rt, Capabilities: runtimecontract.Capabilities{Access: rt}},
		readyProbe,
		SandboxManagerConfig{Capacity: 1, FastletPodUID: "pod-uid-a", RoutePublisher: publisher},
	)
	require.NoError(t, err)
	req := ensureRequest("sb-flapping", 1, 1)
	uid := req.Identity.SandboxUID
	_, err = manager.CreateSandbox(t.Context(), req)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		manager.mu.RLock()
		defer manager.mu.RUnlock()
		return manager.sandboxes[uid].Phase == sandboxStateRunning
	}, time.Second, 5*time.Millisecond)
	manager.mu.Lock()
	owner := manager.sandboxes[uid]
	owner.Phase = sandboxStateRuntimeUnavailable
	manager.mu.Unlock()

	inFirst, releaseFirst := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	publisher.mu.Lock()
	publisher.suspendHook = func(context.Context) error {
		if calls.Add(1) == 1 {
			close(inFirst)
			<-releaseFirst
			return nil
		}
		return errors.New("proxy unavailable")
	}
	publisher.mu.Unlock()
	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		manager.suspendUnavailableRoute(t.Context(), uid, owner)
	}()

	// Hold mu so the first attempt stops before its queue update, then see
	// whether the newer outage's route work can still take routeMu.
	<-inFirst
	manager.mu.Lock()
	close(releaseFirst)
	interleaved := false
	for deadline := time.Now().Add(200 * time.Millisecond); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if manager.routeMu.TryLock() {
			interleaved = true
			break
		}
	}
	if interleaved {
		// Promotion, route resumption, and the newer failed suspension all
		// complete here; only their queued retry matters to this test.
		manager.routeSuspendRetry[uid] = owner
		manager.routeMu.Unlock()
	}
	manager.mu.Unlock()
	<-firstDone
	if !interleaved {
		manager.suspendUnavailableRoute(t.Context(), uid, owner)
	}

	manager.mu.RLock()
	got := manager.routeSuspendRetry[uid]
	manager.mu.RUnlock()
	assert.Same(t, owner, got, "the newer outage's failed suspension must stay queued")
}
