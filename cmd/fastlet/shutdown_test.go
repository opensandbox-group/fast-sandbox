package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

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
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	runtimefactory "fast-sandbox/internal/runtime/factory"
	"fast-sandbox/internal/runtimeenv"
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

type stubSandboxRuntime struct{}

func (stubSandboxRuntime) EnsureSandbox(context.Context, *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
	return &runtimecontract.Sandbox{}, nil
}
func (stubSandboxRuntime) InspectSandbox(context.Context, fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
	return &runtimecontract.Sandbox{}, nil
}
func (stubSandboxRuntime) DeleteSandbox(context.Context, fastletapi.SandboxIdentity) error {
	return nil
}
func (stubSandboxRuntime) ListSandboxes(context.Context) ([]*runtimecontract.Sandbox, error) {
	return nil, nil
}
func (stubSandboxRuntime) Recover(context.Context, runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error) {
	return nil, nil
}

type nopNetworkDriver struct{}

func (nopNetworkDriver) Prepare(context.Context, *fastletnetwork.Slot) error  { return nil }
func (nopNetworkDriver) Validate(context.Context, *fastletnetwork.Slot) error { return nil }
func (nopNetworkDriver) Destroy(context.Context, *fastletnetwork.Slot) error  { return nil }

type fastletTestHarness struct {
	recorder                 *shutdownRecorder
	mu                       sync.Mutex
	runtimeCloseCalls        int
	capturedBackendCfg       *runtimefactory.BackendConfig
	networkManager           *fastletnetwork.Manager
	backgroundCtx            context.Context
	backgroundLoopsStarted   int
	backgroundCanceledOnStop bool
	deps                     fastletDeps
	tracingCloseErr          error
	runtimeCloseErr          error
	networkStopErr           error
	sandboxCloseErr          error
}

func (h *fastletTestHarness) runtimeCloseCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.runtimeCloseCalls
}

func newFastletTestHarness(t *testing.T) *fastletTestHarness {
	t.Helper()

	recorder := &shutdownRecorder{}
	h := &fastletTestHarness{recorder: recorder}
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
		configureCgroups: func(*fastletsettings.ResourceAdmissionSettings, string) (*podcgroup.RuntimeManager, error) {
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
		openBackend: func(_ context.Context, cfg runtimefactory.BackendConfig) (runtimefactory.AssembledBackend, runtimefactory.CapabilityReport, error) {
			cfgCopy := cfg
			h.mu.Lock()
			h.capturedBackendCfg = &cfgCopy
			h.mu.Unlock()
			return runtimefactory.AssembledBackend{
				Backend: runtimecontract.Backend{Runtime: stubSandboxRuntime{}},
				Probe: func(context.Context) runtimecontract.CapabilityReport {
					return runtimecontract.CapabilityReport{State: runtimecatalog.CapabilityReady}
				},
				Close: func() error {
					h.mu.Lock()
					h.runtimeCloseCalls++
					h.mu.Unlock()
					recorder.record("runtime")
					return h.runtimeCloseErr
				},
			}, runtimefactory.CapabilityReport{State: runtimecatalog.CapabilityReady}, nil
		},
		newSandboxManager: func(backend runtimecontract.Backend, probe runtimecontract.ProbeFunc, cfg fastletsandbox.SandboxManagerConfig) (*fastletsandbox.SandboxManager, error) {
			cfg.Capacity = 1
			return fastletsandbox.NewSandboxManagerWithBackend(backend, probe, cfg)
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
		serveServer: func(context.Context, net.Listener, *fastletsandbox.SandboxManager, *fastletauth.Authenticator) error {
			return nil
		},
	}
	return h
}

func TestRunNormalShutdownClosesResourcesInLIFOOrderOnce(t *testing.T) {
	h := newFastletTestHarness(t)

	err := runWithDeps(context.Background(), h.deps)

	require.NoError(t, err)
	assert.Equal(t, []string{"backgroundLoops", "sandboxManager", "runtime", "networkManager", "tracing"}, h.recorder.snapshot())
	assert.True(t, h.backgroundCanceledOnStop, "runCtx must be canceled before sandboxManager cleanup runs")
	assert.Equal(t, 1, h.runtimeCloseCount(), "assembled.Close must be called exactly once")
	require.NotNil(t, h.networkManager)
	assert.ErrorIs(t, h.networkManager.Initialize(context.Background()), context.Canceled, "networkManager must be stopped")
	require.NotNil(t, h.capturedBackendCfg)
	assert.Same(t, h.networkManager, h.capturedBackendCfg.NetworkManager)
}

func TestRunWiresBackendConfigDependenciesAtConstructionTime(t *testing.T) {
	h := newFastletTestHarness(t)
	baseLoad := h.deps.loadStartupSettings
	h.deps.loadStartupSettings = func() (fastletStartupSettings, error) {
		settings, err := baseLoad()
		settings.runtimePlan.Profile.Driver = runtimecatalog.DriverKindFirecracker
		settings.runtimePlan.Profile.ResidualProcess = runtimecatalog.ResidualProcessFirecracker
		settings.resourceAdmission = &fastletsettings.ResourceAdmissionSettings{
			Version: fastletsettings.BoundedFirecrackerVersion,
		}
		return settings, err
	}
	h.deps.newSandboxManager = func(backend runtimecontract.Backend, probe runtimecontract.ProbeFunc, cfg fastletsandbox.SandboxManagerConfig) (*fastletsandbox.SandboxManager, error) {
		cfg.Capacity = 1
		cfg.ResourceAdmission = nil
		return fastletsandbox.NewSandboxManagerWithBackend(backend, probe, cfg)
	}

	require.NoError(t, runWithDeps(context.Background(), h.deps))
	require.NotNil(t, h.capturedBackendCfg)
	assert.True(t, h.capturedBackendCfg.BoundedRootfsBoot)
	assert.NotNil(t, h.capturedBackendCfg.NodeCleanup)
	assert.Nil(t, h.capturedBackendCfg.StateMover, "nil actionManager must stay untyped nil in BackendConfig.StateMover")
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
			name: "cgroup configuration fails",
			configure: func(h *fastletTestHarness) {
				h.deps.configureCgroups = func(*fastletsettings.ResourceAdmissionSettings, string) (*podcgroup.RuntimeManager, error) {
					return nil, boom
				}
			},
			wantErr:           boom,
			wantClosed:        []string{"tracing"},
			wantRuntimeCloses: 0,
		},
		{
			name: "registry configuration fails",
			configure: func(h *fastletTestHarness) {
				h.deps.loadRegistryProvider = func() (registryconfig.Provider, error) {
					return nil, boom
				}
			},
			wantErr:           boom,
			wantClosed:        []string{"tracing"},
			wantRuntimeCloses: 0,
		},
		{
			name: "network CIDR overlap fails",
			configure: func(h *fastletTestHarness) {
				h.deps.detectCIDROverlap = func(context.Context, string, string) error {
					return boom
				}
			},
			wantErr:           boom,
			wantClosed:        []string{"tracing"},
			wantRuntimeCloses: 0,
		},
		{
			name: "infra manager creation fails rolls back network and tracing",
			configure: func(h *fastletTestHarness) {
				h.deps.newInfraManager = func(string, runtimecatalog.RuntimeProfile, string, string, runtimeenv.ResolvedRuntimePlan, registryconfig.Provider) (*fastletinfra.Manager, error) {
					return nil, boom
				}
			},
			wantErr:            boom,
			wantClosed:         []string{"networkManager", "tracing"},
			wantRuntimeCloses:  0,
			wantNetworkStopped: true,
		},
		{
			name: "openBackend fails after network initialized rolls back network without closing runtime",
			configure: func(h *fastletTestHarness) {
				h.deps.openBackend = func(context.Context, runtimefactory.BackendConfig) (runtimefactory.AssembledBackend, runtimefactory.CapabilityReport, error) {
					return runtimefactory.AssembledBackend{}, runtimefactory.CapabilityReport{State: runtimecatalog.CapabilityDegraded, Reason: "OpenFailed"}, boom
				}
			},
			wantErr:            boom,
			wantClosed:         []string{"networkManager", "tracing"},
			wantRuntimeCloses:  0,
			wantNetworkStopped: true,
		},
		{
			name: "sandbox manager creation fails",
			configure: func(h *fastletTestHarness) {
				h.deps.newSandboxManager = func(runtimecontract.Backend, runtimecontract.ProbeFunc, fastletsandbox.SandboxManagerConfig) (*fastletsandbox.SandboxManager, error) {
					return nil, boom
				}
			},
			wantErr:            boom,
			wantClosed:         []string{"runtime", "networkManager", "tracing"},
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
			wantClosed:         []string{"sandboxManager", "runtime", "networkManager", "tracing"},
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
			wantClosed:         []string{"sandboxManager", "runtime", "networkManager", "tracing"},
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
			wantClosed:         []string{"sandboxManager", "runtime", "networkManager", "tracing"},
			wantRuntimeCloses:  1,
			wantNetworkStopped: true,
		},
		{
			name: "server fails",
			configure: func(h *fastletTestHarness) {
				h.deps.serveServer = func(context.Context, net.Listener, *fastletsandbox.SandboxManager, *fastletauth.Authenticator) error {
					return boom
				}
			},
			wantErr:                boom,
			wantClosed:             []string{"backgroundLoops", "sandboxManager", "runtime", "networkManager", "tracing"},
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
				h.deps.newSandboxManager = func(runtimecontract.Backend, runtimecontract.ProbeFunc, fastletsandbox.SandboxManagerConfig) (*fastletsandbox.SandboxManager, error) {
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
			assert.Equal(t, tc.wantRuntimeCloses, h.runtimeCloseCount())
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
	runtimeErr := errors.New("runtime close failed")
	networkErr := errors.New("network stop failed")
	tracingErr := errors.New("tracing shutdown failed")

	h.sandboxCloseErr = sandboxErr
	h.runtimeCloseErr = runtimeErr
	h.networkStopErr = networkErr
	h.tracingCloseErr = tracingErr
	h.deps.serveServer = func(context.Context, net.Listener, *fastletsandbox.SandboxManager, *fastletauth.Authenticator) error {
		return serverErr
	}

	err := runWithDeps(context.Background(), h.deps)

	require.Error(t, err)
	assert.ErrorIs(t, err, serverErr)
	assert.ErrorIs(t, err, sandboxErr)
	assert.ErrorIs(t, err, runtimeErr)
	assert.ErrorIs(t, err, networkErr)
	assert.ErrorIs(t, err, tracingErr)
	assert.Equal(t, []string{"backgroundLoops", "sandboxManager", "runtime", "networkManager", "tracing"}, h.recorder.snapshot())
	assert.Equal(t, 1, h.runtimeCloseCount())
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

func waitForLivezReady(t *testing.T, addr string) {
	t.Helper()
	client := &http.Client{Timeout: time.Second}
	require.Eventually(t, func() bool {
		resp, err := client.Get("http://" + addr + "/livez")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 2*time.Second, 10*time.Millisecond, "Fastlet HTTP server did not become reachable on /livez")
}

func TestRunContextCancelUnblocksRealFastletServerAndRunsCleanupStack(t *testing.T) {
	h := newFastletTestHarness(t)
	addrCh := make(chan string, 1)
	h.deps.listen = func(string) (net.Listener, error) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		addrCh <- ln.Addr().String()
		return ln, nil
	}
	h.deps.serveServer = serveFastletServer

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runDone := make(chan error, 1)
	go func() {
		runDone <- runWithDeps(ctx, h.deps)
	}()

	var addr string
	select {
	case addr = <-addrCh:
	case err := <-runDone:
		t.Fatalf("runWithDeps exited before listening: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Fastlet listener address")
	}
	waitForLivezReady(t, addr)

	cancel()

	select {
	case err := <-runDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for runWithDeps to shut down after context cancellation")
	}

	assert.Equal(t, []string{"backgroundLoops", "sandboxManager", "runtime", "networkManager", "tracing"}, h.recorder.snapshot())
	assert.True(t, h.backgroundCanceledOnStop, "runCtx must be canceled before sandboxManager cleanup runs")
	assert.Equal(t, 1, h.runtimeCloseCount(), "assembled.Close must be called exactly once")
	require.NotNil(t, h.networkManager)
	assert.ErrorIs(t, h.networkManager.Initialize(context.Background()), context.Canceled, "networkManager must be stopped")
}

func TestRunSignalNotifyContextSIGTERMRunsCleanupStack(t *testing.T) {
	h := newFastletTestHarness(t)
	addrCh := make(chan string, 1)
	h.deps.listen = func(string) (net.Listener, error) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		addrCh <- ln.Addr().String()
		return ln, nil
	}
	h.deps.serveServer = serveFastletServer

	sigCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	runDone := make(chan error, 1)
	go func() {
		runDone <- runWithDeps(sigCtx, h.deps)
	}()

	var addr string
	select {
	case addr = <-addrCh:
	case err := <-runDone:
		t.Fatalf("runWithDeps exited before listening: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Fastlet listener address")
	}
	waitForLivezReady(t, addr)

	require.NoError(t, syscall.Kill(os.Getpid(), syscall.SIGTERM))

	select {
	case err := <-runDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for runWithDeps to shut down on SIGTERM")
	}

	assert.Equal(t, []string{"backgroundLoops", "sandboxManager", "runtime", "networkManager", "tracing"}, h.recorder.snapshot())
	assert.True(t, h.backgroundCanceledOnStop, "runCtx must be canceled before sandboxManager cleanup runs")
	assert.Equal(t, 1, h.runtimeCloseCount(), "assembled.Close must be called exactly once")
	require.NotNil(t, h.networkManager)
	assert.ErrorIs(t, h.networkManager.Initialize(context.Background()), context.Canceled, "networkManager must be stopped")
}
