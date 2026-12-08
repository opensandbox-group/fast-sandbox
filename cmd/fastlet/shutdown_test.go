package main

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	fastletsandbox "fast-sandbox/internal/fastlet/sandbox"
	"fast-sandbox/internal/fastletauth"
	"fast-sandbox/internal/fastletsettings"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtimeenv"
	"fast-sandbox/internal/testutil"
)

type shutdownRecorder struct {
	mu    sync.Mutex
	order []string
}

func (r *shutdownRecorder) record(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.order = append(r.order, name)
}

func (r *shutdownRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.order...)
}

type baseShutdownDriver struct {
	*testutil.FakeRuntime
	recorder   *shutdownRecorder
	closeErr   error
	mu         sync.Mutex
	closeCalls int
}

func (d *baseShutdownDriver) Close() error {
	d.mu.Lock()
	d.closeCalls++
	d.mu.Unlock()
	d.recorder.record("runtime")
	return d.closeErr
}

func (d *baseShutdownDriver) closeCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.closeCalls
}

type networkOnlyShutdownDriver struct {
	*baseShutdownDriver
	networkManager *fastletnetwork.Manager
}

func (d *networkOnlyShutdownDriver) SetNetworkManager(manager *fastletnetwork.Manager) {
	d.networkManager = manager
}

type configurableShutdownDriver struct {
	*networkOnlyShutdownDriver
	infraManager *fastletinfra.Manager
}

func (d *configurableShutdownDriver) SetInfraManager(manager *fastletinfra.Manager) {
	d.infraManager = manager
}

type nopNetworkDriver struct{}

func (nopNetworkDriver) Prepare(context.Context, *fastletnetwork.Slot) error  { return nil }
func (nopNetworkDriver) Validate(context.Context, *fastletnetwork.Slot) error { return nil }
func (nopNetworkDriver) Destroy(context.Context, *fastletnetwork.Slot) error  { return nil }

type fastletTestHarness struct {
	recorder                 *shutdownRecorder
	runtime                  *baseShutdownDriver
	driver                   runtimecontract.Driver
	networkManager           *fastletnetwork.Manager
	backgroundCtx            context.Context
	backgroundLoopsStarted   int
	backgroundCanceledOnStop bool
	deps                     fastletDeps
	tracingCloseErr          error
	networkStopErr           error
	sandboxCloseErr          error
}

func newFastletTestHarness(t *testing.T) *fastletTestHarness {
	t.Helper()

	recorder := &shutdownRecorder{}
	base := &baseShutdownDriver{
		FakeRuntime: &testutil.FakeRuntime{},
		recorder:    recorder,
	}
	driver := &configurableShutdownDriver{
		networkOnlyShutdownDriver: &networkOnlyShutdownDriver{baseShutdownDriver: base},
	}

	h := &fastletTestHarness{
		recorder: recorder,
		runtime:  base,
		driver:   driver,
	}

	root := t.TempDir()
	h.deps = fastletDeps{
		configureTracing: func(context.Context, string) (observability.Shutdown, error) {
			return func(context.Context) error {
				recorder.record("tracing")
				return h.tracingCloseErr
			}, nil
		},
		loadStartupSettings: func() (fastletStartupSettings, error) {
			return fastletStartupSettings{
				settingsDir: root,
				runtimePlan: runtimeenv.ResolvedRuntimePlan{
					Profile: runtimecatalog.RuntimeProfile{
						Name:        apiv1alpha2.RuntimeContainer,
						Driver:      runtimecatalog.DriverKindContainerd,
						NetworkMode: runtimecatalog.NetworkModeLinuxNetNS,
						ProfileHash: "hash-test",
					},
				},
				resourceProfile: apiv1alpha2.NewLegacySandboxResourceProfile(
					resource.MustParse("1"),
					resource.MustParse("512Mi"),
					256,
				),
			}, nil
		},
		createRuntime: func(context.Context, runtimecatalog.RuntimeProfile, string) (runtimecontract.Driver, error) {
			return h.driver, nil
		},
		configureCgroups: func(runtimecontract.Driver, *fastletsettings.ResourceAdmissionSettings, string) (*podcgroup.RuntimeManager, error) {
			return nil, nil
		},
		loadRegistryProvider: func() (registryconfig.Provider, error) {
			return nil, nil
		},
		tuneNeighborGC: func() {},
		detectCIDROverlap: func(context.Context, string, string) error {
			return nil
		},
		newNetworkManager: func(capacity int, podUID string, _ runtimecatalog.NetworkMode) (*fastletnetwork.Manager, error) {
			if capacity <= 0 {
				capacity = 1
			}
			if podUID == "" {
				podUID = "pod-uid-test"
			}
			cfg := fastletnetwork.DefaultConfig(capacity, podUID)
			cfg.StateRoot = root
			cfg.NetNSRoot = filepath.Join(root, "netns")
			cfg.HostNetNSRoot = filepath.Join(root, "host-netns")
			manager, err := fastletnetwork.NewManager(cfg, nopNetworkDriver{}, fastletnetwork.NewFileStateStore(filepath.Join(root, podUID)))
			if err != nil {
				return nil, err
			}
			h.networkManager = manager
			return manager, nil
		},
		stopNetworkManager: func(ctx context.Context, manager *fastletnetwork.Manager) error {
			recorder.record("networkManager")
			stopErr := manager.Stop(ctx)
			return errors.Join(stopErr, h.networkStopErr)
		},
		newInfraManager: func(string, runtimecatalog.RuntimeProfile, string, string, runtimeenv.ResolvedRuntimePlan, registryconfig.Provider) (*fastletinfra.Manager, error) {
			return nil, nil
		},
		newSandboxManager: func(rt runtimecontract.Driver, cfg fastletsandbox.SandboxManagerConfig) (*fastletsandbox.SandboxManager, error) {
			cfg.Capacity = 1
			return fastletsandbox.NewSandboxManagerWithConfig(rt, cfg)
		},
		closeSandboxManager: func(manager *fastletsandbox.SandboxManager) error {
			if h.backgroundCtx != nil {
				h.backgroundCanceledOnStop = errors.Is(h.backgroundCtx.Err(), context.Canceled)
			}
			recorder.record("sandboxManager")
			return errors.Join(manager.Close(), h.sandboxCloseErr)
		},
		newAuthenticator: func() (*fastletauth.Authenticator, string, error) {
			return &fastletauth.Authenticator{}, "https://issuer.test", nil
		},
		listen: func(string) (net.Listener, error) {
			return nil, nil
		},
		startBackgroundLoops: func(ctx context.Context, _ backgroundLoopConfig) func() {
			h.backgroundLoopsStarted++
			h.backgroundCtx = ctx
			return func() {
				assert.ErrorIs(t, ctx.Err(), context.Canceled, "background loop context must be canceled before waiting")
				recorder.record("backgroundLoops")
			}
		},
		serveServer: func(net.Listener, *fastletsandbox.SandboxManager, *fastletauth.Authenticator) error {
			return nil
		},
	}
	return h
}

func TestRunNormalShutdownClosesResourcesInLIFOOrderOnce(t *testing.T) {
	h := newFastletTestHarness(t)

	err := runWithDeps(context.Background(), h.deps)

	require.NoError(t, err)
	assert.Equal(t, []string{"backgroundLoops", "sandboxManager", "networkManager", "runtime", "tracing"}, h.recorder.snapshot())
	assert.True(t, h.backgroundCanceledOnStop, "runCtx must be canceled before sandboxManager cleanup runs")
	assert.Equal(t, 1, h.runtime.closeCount(), "runtime.Close must be called exactly once")
	require.NotNil(t, h.networkManager)
	assert.ErrorIs(t, h.networkManager.Initialize(context.Background()), context.Canceled, "networkManager must be stopped")
}

func TestRunStartupFailuresRollBackOpenedResources(t *testing.T) {
	boom := errors.New("boom")

	cases := []struct {
		name                   string
		configure              func(*fastletTestHarness)
		wantErr                error
		wantErrContains        string
		wantClosed             []string
		wantRuntimeCloses      int
		wantNetworkStopped     bool
		wantBackgroundLoopsRun int
	}{
		{
			name: "tracing configure fails",
			configure: func(h *fastletTestHarness) {
				h.deps.configureTracing = func(context.Context, string) (observability.Shutdown, error) {
					return nil, boom
				}
			},
			wantErr:           boom,
			wantClosed:        nil,
			wantRuntimeCloses: 0,
		},
		{
			name: "startup settings load fails",
			configure: func(h *fastletTestHarness) {
				h.deps.loadStartupSettings = func() (fastletStartupSettings, error) {
					return fastletStartupSettings{}, boom
				}
			},
			wantErr:           boom,
			wantClosed:        []string{"tracing"},
			wantRuntimeCloses: 0,
		},
		{
			name: "runtime create fails without double close",
			configure: func(h *fastletTestHarness) {
				h.deps.createRuntime = func(context.Context, runtimecatalog.RuntimeProfile, string) (runtimecontract.Driver, error) {
					return nil, boom
				}
			},
			wantErr:           boom,
			wantClosed:        []string{"tracing"},
			wantRuntimeCloses: 0,
		},
		{
			name: "cgroup configuration fails",
			configure: func(h *fastletTestHarness) {
				h.deps.configureCgroups = func(runtimecontract.Driver, *fastletsettings.ResourceAdmissionSettings, string) (*podcgroup.RuntimeManager, error) {
					return nil, boom
				}
			},
			wantErr:           boom,
			wantClosed:        []string{"runtime", "tracing"},
			wantRuntimeCloses: 1,
		},
		{
			name: "node cleanup capability missing",
			configure: func(h *fastletTestHarness) {
				baseLoad := h.deps.loadStartupSettings
				h.deps.loadStartupSettings = func() (fastletStartupSettings, error) {
					settings, err := baseLoad()
					settings.runtimePlan.Profile.ResidualProcess = runtimecatalog.ResidualProcessFirecracker
					return settings, err
				}
			},
			wantErr:           runtimecontract.ErrUnsupportedRuntime,
			wantClosed:        []string{"runtime", "tracing"},
			wantRuntimeCloses: 1,
		},
		{
			name: "registry configuration fails",
			configure: func(h *fastletTestHarness) {
				h.deps.loadRegistryProvider = func() (registryconfig.Provider, error) {
					return nil, boom
				}
			},
			wantErr:           boom,
			wantClosed:        []string{"runtime", "tracing"},
			wantRuntimeCloses: 1,
		},
		{
			name: "network CIDR overlap fails",
			configure: func(h *fastletTestHarness) {
				h.deps.detectCIDROverlap = func(context.Context, string, string) error {
					return boom
				}
			},
			wantErr:           boom,
			wantClosed:        []string{"runtime", "tracing"},
			wantRuntimeCloses: 1,
		},
		{
			name: "network manager binding fails after initialize",
			configure: func(h *fastletTestHarness) {
				h.driver = h.runtime
			},
			wantErr:            runtimecontract.ErrUnsupportedRuntime,
			wantClosed:         []string{"networkManager", "runtime", "tracing"},
			wantRuntimeCloses:  1,
			wantNetworkStopped: true,
		},
		{
			name: "infra manager creation fails",
			configure: func(h *fastletTestHarness) {
				h.deps.newInfraManager = func(string, runtimecatalog.RuntimeProfile, string, string, runtimeenv.ResolvedRuntimePlan, registryconfig.Provider) (*fastletinfra.Manager, error) {
					return nil, boom
				}
			},
			wantErr:            boom,
			wantClosed:         []string{"networkManager", "runtime", "tracing"},
			wantRuntimeCloses:  1,
			wantNetworkStopped: true,
		},
		{
			name: "infra binding fails",
			configure: func(h *fastletTestHarness) {
				h.driver = &networkOnlyShutdownDriver{baseShutdownDriver: h.runtime}
			},
			wantErr:            runtimecontract.ErrUnsupportedRuntime,
			wantClosed:         []string{"networkManager", "runtime", "tracing"},
			wantRuntimeCloses:  1,
			wantNetworkStopped: true,
		},
		{
			name: "sandbox manager creation fails",
			configure: func(h *fastletTestHarness) {
				h.deps.newSandboxManager = func(runtimecontract.Driver, fastletsandbox.SandboxManagerConfig) (*fastletsandbox.SandboxManager, error) {
					return nil, boom
				}
			},
			wantErr:            boom,
			wantClosed:         []string{"networkManager", "runtime", "tracing"},
			wantRuntimeCloses:  1,
			wantNetworkStopped: true,
		},
		{
			name: "authenticator creation fails",
			configure: func(h *fastletTestHarness) {
				h.deps.newAuthenticator = func() (*fastletauth.Authenticator, string, error) {
					return nil, "", boom
				}
			},
			wantErr:            boom,
			wantClosed:         []string{"sandboxManager", "networkManager", "runtime", "tracing"},
			wantRuntimeCloses:  1,
			wantNetworkStopped: true,
		},
		{
			name: "nil authenticator fails closed",
			configure: func(h *fastletTestHarness) {
				h.deps.newAuthenticator = func() (*fastletauth.Authenticator, string, error) {
					return nil, "https://issuer.test", nil
				}
			},
			wantErrContains:    "authenticator is nil",
			wantClosed:         []string{"sandboxManager", "networkManager", "runtime", "tracing"},
			wantRuntimeCloses:  1,
			wantNetworkStopped: true,
		},
		{
			name: "listener bind fails before starting background loops",
			configure: func(h *fastletTestHarness) {
				h.deps.listen = func(string) (net.Listener, error) {
					return nil, boom
				}
			},
			wantErr:            boom,
			wantClosed:         []string{"sandboxManager", "networkManager", "runtime", "tracing"},
			wantRuntimeCloses:  1,
			wantNetworkStopped: true,
		},
		{
			name: "server fails",
			configure: func(h *fastletTestHarness) {
				h.deps.serveServer = func(net.Listener, *fastletsandbox.SandboxManager, *fastletauth.Authenticator) error {
					return boom
				}
			},
			wantErr:                boom,
			wantClosed:             []string{"backgroundLoops", "sandboxManager", "networkManager", "runtime", "tracing"},
			wantRuntimeCloses:      1,
			wantNetworkStopped:     true,
			wantBackgroundLoopsRun: 1,
		},
		{
			name: "profile without fastlet netns skips network cleanup safely",
			configure: func(h *fastletTestHarness) {
				baseLoad := h.deps.loadStartupSettings
				h.deps.loadStartupSettings = func() (fastletStartupSettings, error) {
					settings, err := baseLoad()
					settings.runtimePlan.Profile.NetworkMode = ""
					return settings, err
				}
				h.deps.newSandboxManager = func(runtimecontract.Driver, fastletsandbox.SandboxManagerConfig) (*fastletsandbox.SandboxManager, error) {
					return nil, boom
				}
			},
			wantErr:           boom,
			wantClosed:        []string{"runtime", "tracing"},
			wantRuntimeCloses: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newFastletTestHarness(t)
			tc.configure(h)

			err := runWithDeps(context.Background(), h.deps)

			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.ErrorContains(t, err, tc.wantErrContains)
			}
			assert.Equal(t, tc.wantClosed, h.recorder.snapshot())
			assert.Equal(t, tc.wantRuntimeCloses, h.runtime.closeCount())
			assert.Equal(t, tc.wantBackgroundLoopsRun, h.backgroundLoopsStarted)
			if tc.wantNetworkStopped {
				require.NotNil(t, h.networkManager)
				assert.ErrorIs(t, h.networkManager.Initialize(context.Background()), context.Canceled)
			}
		})
	}
}

func TestRunShutdownContinuesWhenEarlierCleanupFails(t *testing.T) {
	h := newFastletTestHarness(t)

	serverErr := errors.New("server failed")
	sandboxErr := errors.New("sandbox close failed")
	networkErr := errors.New("network stop failed")
	runtimeErr := errors.New("runtime close failed")
	tracingErr := errors.New("tracing shutdown failed")

	h.sandboxCloseErr = sandboxErr
	h.networkStopErr = networkErr
	h.runtime.closeErr = runtimeErr
	h.tracingCloseErr = tracingErr
	h.deps.serveServer = func(net.Listener, *fastletsandbox.SandboxManager, *fastletauth.Authenticator) error {
		return serverErr
	}

	err := runWithDeps(context.Background(), h.deps)

	require.Error(t, err)
	assert.ErrorIs(t, err, serverErr)
	assert.ErrorIs(t, err, sandboxErr)
	assert.ErrorIs(t, err, networkErr)
	assert.ErrorIs(t, err, runtimeErr)
	assert.ErrorIs(t, err, tracingErr)
	assert.Equal(t, []string{"backgroundLoops", "sandboxManager", "networkManager", "runtime", "tracing"}, h.recorder.snapshot())
	assert.Equal(t, 1, h.runtime.closeCount())
}

func TestCleanupStackIdempotentAndIgnoresNil(t *testing.T) {
	var stack cleanupStack
	var closed []string

	stack.add("nil", nil)
	stack.add("first", func() error {
		closed = append(closed, "first")
		return nil
	})
	stack.add("second", func() error {
		closed = append(closed, "second")
		return nil
	})

	require.NoError(t, stack.run())
	assert.Equal(t, []string{"second", "first"}, closed)

	require.NoError(t, stack.run())
	assert.Equal(t, []string{"second", "first"}, closed)
}
