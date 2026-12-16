package factory

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/fastlet/podcgroup"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type stubRuntime struct{}

func (stubRuntime) EnsureSandbox(context.Context, *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
	return &runtimecontract.Sandbox{}, nil
}
func (stubRuntime) InspectSandbox(context.Context, fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
	return &runtimecontract.Sandbox{}, nil
}
func (stubRuntime) DeleteSandbox(context.Context, fastletapi.SandboxIdentity) error { return nil }
func (stubRuntime) ListSandboxes(context.Context) ([]*runtimecontract.Sandbox, error) {
	return nil, nil
}
func (stubRuntime) Recover(context.Context, runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error) {
	return nil, nil
}

type stubProber struct {
	report CapabilityReport
}

func (p stubProber) Probe(context.Context, runtimecatalog.RuntimeProfile, string) CapabilityReport {
	return p.report
}

func TestOpenBackendSkipsOpenerWhenHostProbeFails(t *testing.T) {
	cases := []struct {
		name      string
		report    CapabilityReport
		wantError error
	}{
		{
			name: "degraded host prerequisites",
			report: CapabilityReport{
				State:   runtimecatalog.CapabilityDegraded,
				Reason:  "KVMUnavailable",
				Message: "/dev/kvm missing",
			},
			wantError: ErrRuntimeCapabilityUnavailable,
		},
		{
			name: "unsupported runtime profile gate",
			report: CapabilityReport{
				State:   runtimecatalog.CapabilityUnsupported,
				Reason:  "FeatureDisabled",
				Message: "gate off",
			},
			wantError: ErrRuntimeCapabilityUnavailable,
		},
		{
			name: "unsupported driver kind reported by prober",
			report: CapabilityReport{
				State:   runtimecatalog.CapabilityDegraded,
				Reason:  "RuntimeDriverUnsupported",
				Message: "unknown driver",
			},
			wantError: ErrUnsupportedRuntime,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opened := false
			f := New(runtimecatalog.Builtin(), stubProber{report: tc.report})
			f.openBackend = func(context.Context, BackendConfig) (AssembledBackend, error) {
				opened = true
				return AssembledBackend{}, nil
			}

			_, report, err := f.OpenBackend(context.Background(), BackendConfig{
				Profile: runtimecatalog.RuntimeProfile{Name: apiv1alpha2.RuntimeContainer, Driver: runtimecatalog.DriverKindContainerd},
			})
			require.ErrorIs(t, err, tc.wantError)
			assert.False(t, opened, "backend opener must not run when host probe fails")
			assert.Equal(t, tc.report.Reason, report.Reason)
		})
	}
}

func TestOpenBackendClosesAssembledResourcesWhenProbeNotReady(t *testing.T) {
	closeCalls := 0
	closeErr := errors.New("close failed")
	f := New(runtimecatalog.Builtin(), stubProber{report: CapabilityReport{State: runtimecatalog.CapabilityAvailable}})
	f.openBackend = func(context.Context, BackendConfig) (AssembledBackend, error) {
		return AssembledBackend{
			Backend: runtimecontract.Backend{Runtime: stubRuntime{}},
			Probe: func(context.Context) CapabilityReport {
				return CapabilityReport{
					State:   runtimecatalog.CapabilityDegraded,
					Reason:  "DaemonNotReady",
					Message: "socket refused",
				}
			},
			Close: func() error {
				closeCalls++
				return closeErr
			},
		}, nil
	}

	_, report, err := f.OpenBackend(context.Background(), BackendConfig{
		Profile: runtimecatalog.RuntimeProfile{Name: apiv1alpha2.RuntimeContainer, Driver: runtimecatalog.DriverKindContainerd},
	})
	require.ErrorIs(t, err, ErrRuntimeCapabilityUnavailable)
	require.ErrorIs(t, err, closeErr)
	assert.Equal(t, 1, closeCalls, "OpenBackend must close already-opened resources when readiness probe fails")
	assert.Equal(t, "DaemonNotReady", report.Reason)
}

func TestOpenBackendClosesAssembledResourcesWhenProbeMissing(t *testing.T) {
	closeCalls := 0
	f := New(runtimecatalog.Builtin(), stubProber{report: CapabilityReport{State: runtimecatalog.CapabilityAvailable}})
	f.openBackend = func(context.Context, BackendConfig) (AssembledBackend, error) {
		return AssembledBackend{
			Backend: runtimecontract.Backend{Runtime: stubRuntime{}},
			Close: func() error {
				closeCalls++
				return nil
			},
		}, nil
	}

	_, report, err := f.OpenBackend(context.Background(), BackendConfig{
		Profile: runtimecatalog.RuntimeProfile{Name: apiv1alpha2.RuntimeContainer, Driver: runtimecatalog.DriverKindContainerd},
	})
	require.ErrorIs(t, err, ErrRuntimeCapabilityUnavailable)
	assert.Equal(t, 1, closeCalls)
	assert.Equal(t, "RuntimeProbeMissing", report.Reason)
}

func TestOpenBackendClosesAssembledResourcesWhenRuntimeMissing(t *testing.T) {
	closeCalls := 0
	f := New(runtimecatalog.Builtin(), stubProber{report: CapabilityReport{State: runtimecatalog.CapabilityAvailable}})
	f.openBackend = func(context.Context, BackendConfig) (AssembledBackend, error) {
		return AssembledBackend{
			Probe: func(context.Context) CapabilityReport {
				return CapabilityReport{State: runtimecatalog.CapabilityReady}
			},
			Close: func() error {
				closeCalls++
				return nil
			},
		}, nil
	}

	_, report, err := f.OpenBackend(context.Background(), BackendConfig{
		Profile: runtimecatalog.RuntimeProfile{Name: apiv1alpha2.RuntimeContainer, Driver: runtimecatalog.DriverKindContainerd},
	})
	require.ErrorIs(t, err, ErrRuntimeCapabilityUnavailable)
	assert.Equal(t, 1, closeCalls)
	assert.Equal(t, "RuntimeBackendMissing", report.Reason)
}

func TestOpenBackendAllowsTransientAgentUnavailableForRecoveryGate(t *testing.T) {
	for _, tc := range []struct {
		reason  string
		message string
	}{
		{reason: "AgentUnavailable", message: "dial unix /run/fast-sandbox/agent.sock: connection refused"},
		{reason: "OCIRuntimeUnavailable", message: "node ublkd: dial unix /run/fast-sandbox/overlaybd/ublkd.sock: no such file or directory"},
		{reason: "RuntimeDraining", message: "node runtime is draining (/run/fast-sandbox/firecracker/draining)"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			closeCalls := 0
			f := New(runtimecatalog.Builtin(), stubProber{report: CapabilityReport{State: runtimecatalog.CapabilityAvailable}})
			f.openBackend = func(context.Context, BackendConfig) (AssembledBackend, error) {
				return AssembledBackend{
					Backend: runtimecontract.Backend{Runtime: stubRuntime{}},
					Probe: func(context.Context) CapabilityReport {
						return CapabilityReport{
							State:   runtimecatalog.CapabilityDegraded,
							Reason:  tc.reason,
							Message: tc.message,
						}
					},
					Close: func() error {
						closeCalls++
						return nil
					},
				}, nil
			}

			assembled, report, err := f.OpenBackend(context.Background(), BackendConfig{
				Profile: runtimecatalog.RuntimeProfile{Name: apiv1alpha2.RuntimeFirecracker, Driver: runtimecatalog.DriverKindFirecracker},
			})
			require.NoError(t, err)
			assert.NotNil(t, assembled.Backend.Runtime)
			assert.Equal(t, runtimecatalog.CapabilityDegraded, report.State)
			assert.Equal(t, tc.reason, report.Reason)
			assert.Zero(t, closeCalls, "transient %s must stay open for recoverUntilReady", tc.reason)
		})
	}
}

func TestOpenBackendUnsupportedDriverKindReturnsErrUnsupportedRuntime(t *testing.T) {
	f := New(runtimecatalog.Builtin(), stubProber{report: CapabilityReport{State: runtimecatalog.CapabilityAvailable}})

	_, report, err := f.OpenBackend(context.Background(), BackendConfig{
		Profile: runtimecatalog.RuntimeProfile{
			Name:   "custom-vm",
			Driver: runtimecatalog.DriverKind("unsupported-driver"),
		},
	})
	require.ErrorIs(t, err, ErrUnsupportedRuntime)
	assert.Equal(t, runtimecatalog.CapabilityUnsupported, report.State)
	assert.Equal(t, "RuntimeDriverUnsupported", report.Reason)
}

func TestOpenBackendRejectsBoundedFirecrackerConfigOnContainerd(t *testing.T) {
	f := New(runtimecatalog.Builtin(), stubProber{report: CapabilityReport{State: runtimecatalog.CapabilityAvailable}})
	profile := runtimecatalog.RuntimeProfile{
		Name:   apiv1alpha2.RuntimeContainer,
		Driver: runtimecatalog.DriverKindContainerd,
	}

	for _, tc := range []struct {
		name string
		cfg  BackendConfig
	}{
		{
			name: "runtime cgroups configured",
			cfg:  BackendConfig{Profile: profile, RuntimeCgroups: &podcgroup.RuntimeManager{}},
		},
		{
			name: "bounded rootfs boot configured",
			cfg:  BackendConfig{Profile: profile, BoundedRootfsBoot: true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, report, err := f.OpenBackend(context.Background(), tc.cfg)
			require.ErrorIs(t, err, ErrUnsupportedRuntime)
			assert.Equal(t, runtimecatalog.CapabilityUnsupported, report.State)
		})
	}
}

func TestOpenBackendReturnsReadyBackendWithoutClosing(t *testing.T) {
	closeCalls := 0
	wantCaps := runtimecontract.NodeCapabilities{
		RootfsOnlySnapshots: true,
		RootfsBootCreate:    true,
	}
	f := New(runtimecatalog.Builtin(), stubProber{report: CapabilityReport{State: runtimecatalog.CapabilityAvailable}})
	f.openBackend = func(context.Context, BackendConfig) (AssembledBackend, error) {
		return AssembledBackend{
			Backend: runtimecontract.Backend{
				Runtime:      stubRuntime{},
				Capabilities: runtimecontract.Capabilities{Node: wantCaps},
			},
			Probe: func(context.Context) CapabilityReport {
				return CapabilityReport{
					State:  runtimecatalog.CapabilityReady,
					Reason: "Ready",
				}
			},
			Close: func() error {
				closeCalls++
				return nil
			},
		}, nil
	}

	assembled, report, err := f.OpenBackend(context.Background(), BackendConfig{
		Profile: runtimecatalog.RuntimeProfile{Name: apiv1alpha2.RuntimeFirecracker, Driver: runtimecatalog.DriverKindFirecracker},
	})
	require.NoError(t, err)
	assert.True(t, report.Ready())
	assert.Equal(t, wantCaps, assembled.Backend.Capabilities.Node)
	assert.Zero(t, closeCalls)
}
