package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/klog/v2"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	infracatalog "fast-sandbox/internal/catalog/infra"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/componentlog"
	"fast-sandbox/internal/dataplane/fastletproxy"
	fastletaction "fast-sandbox/internal/fastlet/action"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletmemoryreclaim "fast-sandbox/internal/fastlet/memoryreclaim"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	fastletresourceadmission "fast-sandbox/internal/fastlet/resourceadmission"
	fastletsandbox "fast-sandbox/internal/fastlet/sandbox"
	"fast-sandbox/internal/fastlet/server"
	"fast-sandbox/internal/fastletauth"
	"fast-sandbox/internal/fastletsettings"
	"fast-sandbox/internal/nodecleanup"
	"fast-sandbox/internal/observability"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	runtimefactory "fast-sandbox/internal/runtime/factory"
	"fast-sandbox/internal/runtimeenv"
	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	volumefactory "fast-sandbox/internal/volume/factory"
)

const (
	networkStopTimeout        = 15 * time.Second
	tracingStopTimeout        = 5 * time.Second
	volumeStartupProbeTimeout = 2 * time.Second
	defaultFastletMaxProcs    = 16
)

type cleanupEntry struct {
	name string
	fn   func() error
}

// cleanupStack executes process shutdown hooks in LIFO order so resources
// opened earlier outlive dependents and every registered resource is cleaned
// up even when an earlier hook returns an error.
type cleanupStack struct {
	entries []cleanupEntry
}

func (s *cleanupStack) add(name string, fn func() error) {
	if fn == nil {
		return
	}
	s.entries = append(s.entries, cleanupEntry{name: name, fn: fn})
}

func (s *cleanupStack) run() error {
	var errs []error
	for i := len(s.entries) - 1; i >= 0; i-- {
		entry := s.entries[i]
		if err := entry.fn(); err != nil {
			klog.ErrorS(err, "Fastlet shutdown cleanup failed", "resource", entry.name)
			errs = append(errs, fmt.Errorf("close %s: %w", entry.name, err))
		}
	}
	s.entries = nil
	return errors.Join(errs...)
}

func stopWithTimeout(timeout time.Duration, stop func(context.Context) error) func() error {
	return func() error {
		stopCtx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		return stop(stopCtx)
	}
}

type backgroundLoopConfig struct {
	sandboxManager       *fastletsandbox.SandboxManager
	proxyControlClient   *fastletproxy.ControlClient
	actionManager        *fastletaction.Manager
	resourceAdmission    *fastletsettings.ResourceAdmissionSettings
	podUID               string
	aggregatePodCgroup   bool
	runtimeCgroups       *podcgroup.RuntimeManager
	startMemoryReclaimer func(context.Context, *sync.WaitGroup)
}

type fastletDeps struct {
	configureTracing     func(context.Context, string) (observability.Shutdown, error)
	loadStartupSettings  func() (fastletStartupSettings, error)
	configureCgroups     func(*fastletsettings.ResourceAdmissionSettings, string) (*podcgroup.RuntimeManager, error)
	loadRegistryProvider func() (registryconfig.Provider, error)
	tuneNeighborGC       func()
	detectCIDROverlap    func(context.Context, string, string) error
	newNetworkManager    func(int, string, runtimecatalog.NetworkMode) (*fastletnetwork.Manager, error)
	stopNetworkManager   func(context.Context, *fastletnetwork.Manager) error
	newInfraManager      func(string, runtimecatalog.RuntimeProfile, string, string, runtimeenv.ResolvedRuntimePlan, registryconfig.Provider) (*fastletinfra.Manager, error)
	openVolumeBackend    func(context.Context, volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error)
	volumeStartupTimeout time.Duration
	openBackend          func(context.Context, runtimefactory.BackendConfig) (runtimefactory.AssembledBackend, runtimefactory.CapabilityReport, error)
	newSandboxManager    func(runtimecontract.Backend, runtimecontract.ProbeFunc, fastletsandbox.SandboxManagerConfig) (*fastletsandbox.SandboxManager, error)
	closeSandboxManager  func(*fastletsandbox.SandboxManager) error
	newAuthenticator     func() (*fastletauth.Authenticator, string, error)
	listen               func(string) (net.Listener, error)
	startBackgroundLoops func(context.Context, backgroundLoopConfig) func()
	serveServer          func(context.Context, net.Listener, *fastletsandbox.SandboxManager, *fastletauth.Authenticator) error
}

func defaultFastletDeps() fastletDeps {
	return fastletDeps{
		configureTracing:    observability.Configure,
		loadStartupSettings: loadFastletStartupSettings,
		configureCgroups:    configureRuntimeCgroups,
		loadRegistryProvider: func() (registryconfig.Provider, error) {
			provider := registryconfig.NewFileProvider(getEnv("FAST_SANDBOX_REGISTRY_CONFIG_PATH", registryconfig.MountPath))
			if err := provider.Refresh(); err != nil {
				return nil, err
			}
			return provider, nil
		},
		tuneNeighborGC: tuneNeighborGCThresholds,
		detectCIDROverlap: func(ctx context.Context, cidr, bridge string) error {
			return fastletnetwork.DetectCIDROverlap(ctx, cidr, bridge, fastletnetwork.ExecRunner{})
		},
		newNetworkManager: newNetworkManager,
		stopNetworkManager: func(ctx context.Context, manager *fastletnetwork.Manager) error {
			return manager.Stop(ctx)
		},
		newInfraManager: newInfraManager,
		openVolumeBackend: func(ctx context.Context, cfg volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
			return volumefactory.New(volumecatalog.Builtin()).OpenVolumeBackend(ctx, cfg)
		},
		openBackend: func(ctx context.Context, cfg runtimefactory.BackendConfig) (runtimefactory.AssembledBackend, runtimefactory.CapabilityReport, error) {
			return runtimefactory.New(runtimecatalog.Builtin(), runtimefactory.NewHostCapabilityProber()).OpenBackend(ctx, cfg)
		},
		newSandboxManager: fastletsandbox.NewSandboxManagerWithBackend,
		closeSandboxManager: func(manager *fastletsandbox.SandboxManager) error {
			return manager.Close()
		},
		newAuthenticator: newFastletAuthenticator,
		listen: func(addr string) (net.Listener, error) {
			return net.Listen("tcp", addr)
		},
		startBackgroundLoops: startFastletBackgroundLoops,
		serveServer:          serveFastletServer,
	}
}

func main() {
	componentlog.InitFlags(nil)
	flag.Parse()
	closeLogs, err := componentlog.Configure("fastlet")
	if err != nil {
		klog.ErrorS(err, "configure component logging")
		klog.Flush()
		os.Exit(1)
	}
	if effective, previous, capped := boundFastletGOMAXPROCS(os.Getenv("GOMAXPROCS"), runtime.GOMAXPROCS(0), runtime.GOMAXPROCS); capped {
		klog.InfoS("bounded fastlet GOMAXPROCS", "gomaxprocs", effective, "previous", previous)
	}
	sigCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	exitCode := 0
	if err := run(sigCtx); err != nil {
		klog.ErrorS(err, "Fastlet exited with error")
		exitCode = 1
	}
	stopSignals()
	closeLogs()
	if exitCode != 0 {
		os.Exit(exitCode)
	}
}

func run(ctx context.Context) error {
	return runWithDeps(ctx, defaultFastletDeps())
}

func runWithDeps(ctx context.Context, deps fastletDeps) (retErr error) {
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	logger := klog.FromContext(runCtx)
	var cleanups cleanupStack
	defer func() {
		if cleanupErr := cleanups.run(); cleanupErr != nil {
			retErr = errors.Join(retErr, cleanupErr)
		}
	}()

	traceShutdown, err := deps.configureTracing(runCtx, "fast-sandbox-fastlet")
	if err != nil {
		return fmt.Errorf("configure OpenTelemetry: %w", err)
	}
	if traceShutdown != nil {
		cleanups.add("tracing", stopWithTimeout(tracingStopTimeout, traceShutdown))
	}

	podName := getEnv("POD_NAME", "")
	podUID := getEnv("POD_UID", "")
	podIP := getEnv("POD_IP", "")
	nodeName := getEnv("NODE_NAME", "")
	namespace := getEnv("NAMESPACE", "")
	fastletPort := getEnv("FASTLET_CONTROL_PORT", ":5758")
	startup, err := deps.loadStartupSettings()
	if err != nil {
		return fmt.Errorf("load Fastlet startup settings: %w", err)
	}
	runtimePlan := startup.runtimePlan
	runtimeProfile := runtimePlan.Profile
	runtimeName := string(runtimeProfile.Name)
	runtimeSocket := runtimePlan.Containerd.Socket
	resourceProfile := startup.resourceProfile
	resourceAdmission := startup.resourceAdmission
	actionManager := startup.actionManager
	if actionManager != nil {
		actionManager.SetVaultHandler(fastletaction.VaultHandlerFromEnv())
	}

	logger.Info("fastlet starting",
		"podName", podName, "podIP", podIP, "nodeName", nodeName, "namespace", namespace,
		"capacity", capacityFromEnvironment(), "gomaxprocs", runtime.GOMAXPROCS(0), "runtime", runtimeName,
		"profileHash", runtimeProfile.ProfileHash, "socket", runtimeSocket, "settingsDir", startup.settingsDir)

	boundedRootfsBoot := resourceAdmission != nil && resourceAdmission.Version == fastletsettings.BoundedFirecrackerVersion
	if boundedRootfsBoot && runtimeProfile.Driver != runtimecatalog.DriverKindFirecracker {
		return fmt.Errorf("%w: runtime driver %q cannot enforce bounded Firecracker cgroup contract",
			runtimecontract.ErrUnsupportedRuntime, runtimeProfile.Driver)
	}
	runtimeCgroups, err := deps.configureCgroups(resourceAdmission, podUID)
	if err != nil {
		return fmt.Errorf("configure bounded Sandbox runtime cgroups: %w", err)
	}
	var nodeCleanupClient nodecleanup.RuntimeProcessCleaner
	if runtimeProfile.ResidualProcess != runtimecatalog.ResidualProcessNone {
		nodeCleanupClient = nodecleanup.NewClient(getEnv("FAST_SANDBOX_NODE_CLEANUP_SOCKET", nodecleanup.DefaultSocketPath))
	}
	registryProvider, err := deps.loadRegistryProvider()
	if err != nil {
		return fmt.Errorf("load Registry configuration: %w", err)
	}
	networkManager, err := setupFastletNetwork(runCtx, podUID, runtimeProfile, deps)
	if err != nil {
		return err
	}
	if networkManager != nil {
		cleanups.add("network manager", stopWithTimeout(networkStopTimeout, func(stopCtx context.Context) error {
			return deps.stopNetworkManager(stopCtx, networkManager)
		}))
	}
	expectedInfraRevision := getEnv("FAST_SANDBOX_INFRA_REVISION", "")
	infraManager, err := deps.newInfraManager(
		podUID,
		runtimeProfile,
		getEnv("FAST_SANDBOX_INFRA_PLAN_PATH", "/etc/fast-sandbox/infra/plan.json"),
		expectedInfraRevision,
		runtimePlan,
		registryProvider,
	)
	if err != nil {
		return fmt.Errorf("configure Infra Components: %w", err)
	}

	volumeDriver, volumeProbe, err := assembleFastletVolumeBackend(runCtx, deps, nodeName, &cleanups)
	if err != nil {
		return err
	}

	backendCfg, err := buildRuntimeBackendConfig(
		runtimeProfile, runtimeSocket, podName, podUID, namespace,
		runtimeCgroups, networkManager, infraManager, registryProvider,
		nodeCleanupClient, actionManager, boundedRootfsBoot, resourceProfile, volumeDriver,
	)
	if err != nil {
		return err
	}
	assembled, err := openFastletRuntimeBackend(runCtx, deps, backendCfg, &cleanups)
	if err != nil {
		return err
	}

	proxyControlClient := fastletproxy.NewControlClient(getEnv("FASTLET_PROXY_CONTROL_SOCKET", fastletproxy.DefaultControlSocket))
	resolvedInfraRevision := ""
	if infraManager != nil {
		resolvedInfraRevision = infraManager.Revision()
	}
	sandboxManager, err := deps.newSandboxManager(assembled.Backend, assembled.Probe, fastletsandbox.SandboxManagerConfig{
		Capacity: capacityFromEnvironment(), RuntimeName: runtimeProfile.Name, RuntimeProfileHash: runtimeProfile.ProfileHash, ResourceProfile: &resourceProfile,
		ResourceAdmission: resourceAdmission,
		FastletPodUID:     podUID, RecoverOnStart: true,
		WarmImages:     startup.warmImages,
		RoutePublisher: fastletproxy.NewRoutePublisher(proxyControlClient),
		InfraRevision:  resolvedInfraRevision, InfraManager: infraManager,
		ActionManager: actionManager,
		VolumeProbe:   volumeProbe,
	})
	if err != nil {
		return fmt.Errorf("initialize Sandbox manager: %w", err)
	}
	cleanups.add("sandbox manager", func() error {
		return deps.closeSandboxManager(sandboxManager)
	})
	startMemoryReclaimer, err := prepareExperimentalSoftMemoryReclaimer(assembled.Backend.Capabilities.MemoryBalloon, sandboxManager, resourceAdmission, runtimeCgroups, proxyControlClient)
	if err != nil {
		return fmt.Errorf("configure experimental soft memory reclaimer: %w", err)
	}

	authenticator, authIssuer, err := deps.newAuthenticator()
	if err != nil {
		return fmt.Errorf("configure Fastlet control authentication (always enabled and requires an issuer anchor): %w", err)
	}
	if authenticator == nil {
		return errors.New("configure Fastlet control authentication: authenticator is nil")
	}
	klog.InfoS("Fastlet control authentication enabled",
		"audience", getEnv(fastletauth.AudienceEnv, fastletauth.Audience),
		"issuer", authIssuer,
		"subjects", strings.Join(authenticator.AllowedSubjects(), ","))

	// Bind the control listener before launching recovery and background loops
	// so port-bind failures never start loops that race with shutdown.
	listener, err := deps.listen(fastletPort)
	if err != nil {
		return fmt.Errorf("listen on Fastlet control address %s: %w", fastletPort, err)
	}

	waitBackgroundLoops := deps.startBackgroundLoops(runCtx, backgroundLoopConfig{
		sandboxManager:       sandboxManager,
		proxyControlClient:   proxyControlClient,
		actionManager:        actionManager,
		resourceAdmission:    resourceAdmission,
		podUID:               podUID,
		aggregatePodCgroup:   runtimeProfile.Driver == runtimecatalog.DriverKindContainerd,
		runtimeCgroups:       runtimeCgroups,
		startMemoryReclaimer: startMemoryReclaimer,
	})
	cleanups.add("background loops", func() error {
		cancelRun()
		if waitBackgroundLoops != nil {
			waitBackgroundLoops()
		}
		return nil
	})

	if err := deps.serveServer(runCtx, listener, sandboxManager, authenticator); err != nil {
		return fmt.Errorf("fastlet server failed: %w", err)
	}
	return nil
}

func startFastletBackgroundLoops(ctx context.Context, cfg backgroundLoopConfig) func() {
	var wg sync.WaitGroup
	if cfg.resourceAdmission != nil && cfg.resourceAdmission.MemoryAdmission {
		if err := startResourceAdmissionObserver(ctx, &wg, cfg.sandboxManager, cfg.resourceAdmission, cfg.podUID, cfg.aggregatePodCgroup, cfg.runtimeCgroups); err != nil {
			klog.ErrorS(err, "Resource admission telemetry is unavailable; admission remains UNKNOWN")
		}
	}
	if cfg.startMemoryReclaimer != nil {
		cfg.startMemoryReclaimer(ctx, &wg)
	}
	if cfg.actionManager != nil {
		cfg.actionManager.Start(ctx)
	}
	spawnTracked(&wg, func() {
		recoverUntilReady(ctx, &wg, cfg.sandboxManager, cfg.proxyControlClient)
	})
	return wg.Wait
}

func spawnTracked(wg *sync.WaitGroup, fn func()) {
	if wg == nil {
		go fn()
		return
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		fn()
	}()
}

func serveFastletServer(ctx context.Context, listener net.Listener, sandboxManager *fastletsandbox.SandboxManager, authenticator *fastletauth.Authenticator) error {
	addr := listener.Addr().String()
	fastletServer := server.NewFastletServer(addr, sandboxManager)
	fastletServer.SetAuthenticator(authenticator)
	if os.Getenv("FAST_SANDBOX_VOLUME_MOUNT_PATH") != "" {
		fastletServer.SetVolumeReconciler(nodecleanup.NewClient(getEnv("FAST_SANDBOX_NODE_CLEANUP_SOCKET", nodecleanup.DefaultSocketPath)))
	}
	klog.InfoS("starting fastlet HTTP server", "port", addr)
	return fastletServer.Serve(ctx, listener)
}

// setupFastletNetwork initializes the Fastlet-owned network stack for profiles
// that use a dedicated netns: slot CIDR conflict detection and slot pool setup.
// It returns (nil, nil) when the profile does not use a dedicated netns.
func setupFastletNetwork(
	ctx context.Context,
	podUID string,
	runtimeProfile runtimecatalog.RuntimeProfile,
	deps fastletDeps,
) (*fastletnetwork.Manager, error) {
	if !runtimeProfile.UsesFastletNetNS() {
		return nil, nil //nolint:nilnil // no Fastlet-owned network manager is expected when the profile does not use a dedicated netns
	}
	deps.tuneNeighborGC()
	// The slot CIDR must not overlap any live pod/node route (CNI pod
	// CIDR, Docker bridge pool, VPC overlay): the slot bridge would
	// hijack the range and the isolation rules would blackhole it.
	if err := deps.detectCIDROverlap(ctx,
		getEnv("FAST_SANDBOX_NETWORK_CIDR", fastletnetwork.DefaultPrivateCIDR),
		getEnv("FAST_SANDBOX_NETWORK_BRIDGE", fastletnetwork.DefaultBridge)); err != nil {
		return nil, fmt.Errorf("detect Fastlet slot CIDR overlap (set FAST_SANDBOX_NETWORK_CIDR to a free range): %w", err)
	}
	networkManager, err := deps.newNetworkManager(capacityFromEnvironment(), podUID, runtimeProfile.NetworkMode)
	if err != nil {
		return nil, fmt.Errorf("configure Fastlet-owned network: %w", err)
	}
	if err := networkManager.Initialize(ctx); err != nil {
		return nil, fmt.Errorf("initialize Fastlet-owned network: %w", err)
	}
	klog.FromContext(ctx).Info("fastlet-owned network initialized",
		"capacity", networkManager.Snapshot().Capacity, "cleanSlots", networkManager.Snapshot().Clean)
	return networkManager, nil
}

type fastletStartupSettings struct {
	settingsDir       string
	runtimePlan       runtimeenv.ResolvedRuntimePlan
	resourceProfile   apiv1alpha2.SandboxResourceProfile
	resourceAdmission *fastletsettings.ResourceAdmissionSettings
	warmImages        []string
	actionManager     *fastletaction.Manager
}

// newFastletAuthenticator builds the always-on Fastlet control authenticator.
// The issuer anchor comes from this Pod's projected ServiceAccount token, so
// key material is fetched only from the API server that minted this Pod's
// identity. FASTLET_AUTH_ALLOWED_SUBJECTS overrides the caller allow list;
// it defaults to the platform control-plane ServiceAccounts.
func newFastletAuthenticator() (*fastletauth.Authenticator, string, error) {
	issuer, err := fastletauth.ResolvePodIssuer(os.Getenv(fastletauth.IssuerEnv))
	if err != nil {
		return nil, "", fmt.Errorf("resolve issuer: %w", err)
	}
	allowedSubjects := fastletauth.DefaultAllowedSubjects
	if raw := os.Getenv(fastletauth.AllowedSubjectsEnv); raw != "" {
		allowedSubjects = fastletauth.ParseSubjects(raw)
		if len(allowedSubjects) == 0 {
			return nil, "", fmt.Errorf("%s is set but contains no usable subject", fastletauth.AllowedSubjectsEnv)
		}
	}
	audience := getEnv(fastletauth.AudienceEnv, fastletauth.Audience)
	authenticator, err := fastletauth.NewAuthenticator(issuer, audience, allowedSubjects, nil)
	if err != nil {
		return nil, "", fmt.Errorf("build authenticator: %w", err)
	}
	return authenticator, issuer, nil
}

func loadFastletStartupSettings() (fastletStartupSettings, error) {
	settingsDir := getEnv(fastletsettings.EnvDir, fastletsettings.MountPath)
	runtimeName := getEnv("FAST_SANDBOX_RUNTIME", "container")
	runtimePlan, err := loadRuntimePlan(getEnv("FAST_SANDBOX_RUNTIME_PLAN_PATH", runtimeenv.PlanMountPath+"/"+runtimeenv.PlanFileName))
	if err != nil {
		return fastletStartupSettings{}, fmt.Errorf("load runtime plan: %w", err)
	}
	if runtimePlan.Profile.Name != apiv1alpha2.RuntimeName(runtimeName) {
		return fastletStartupSettings{}, fmt.Errorf("%w: runtime plan name %q does not match injected runtime %q", runtimecontract.ErrSandboxProfileMismatch, runtimePlan.Profile.Name, runtimeName)
	}
	injectedRuntimeHash := getEnv("FAST_SANDBOX_RUNTIME_PROFILE_HASH", runtimePlan.Profile.ProfileHash)
	if injectedRuntimeHash != runtimePlan.Profile.ProfileHash {
		return fastletStartupSettings{}, fmt.Errorf("%w: injected runtime profile hash %q does not match runtime plan %q", runtimecontract.ErrSandboxProfileMismatch, injectedRuntimeHash, runtimePlan.Profile.ProfileHash)
	}
	resourceProfile, err := resourceProfileFromSettings(settingsDir)
	if err != nil {
		return fastletStartupSettings{}, fmt.Errorf("resolve Sandbox resource profile: %w", err)
	}
	resourceAdmissionValue, resourceAdmissionFound, err := resourceAdmissionFromSettings(settingsDir, resourceProfile)
	if err != nil {
		return fastletStartupSettings{}, fmt.Errorf("resolve resource admission settings: %w", err)
	}
	var resourceAdmission *fastletsettings.ResourceAdmissionSettings
	if resourceAdmissionFound {
		resourceAdmission = &resourceAdmissionValue
		bounded := runtimePlan.Profile.Driver == runtimecatalog.DriverKindFirecracker
		if bounded != (resourceAdmission.Version == fastletsettings.BoundedFirecrackerVersion) {
			return fastletStartupSettings{}, fmt.Errorf("runtime driver %q and resource admission settings version %q do not match: bounded Firecracker requires %q", runtimePlan.Profile.Driver, resourceAdmission.Version, fastletsettings.BoundedFirecrackerVersion)
		}
	}
	warmImages, err := warmImagesFromSettings(settingsDir)
	if err != nil {
		return fastletStartupSettings{}, fmt.Errorf("parse warmImages: %w", err)
	}
	actionHandlers, err := actionHandlersFromSettings(settingsDir)
	if err != nil {
		return fastletStartupSettings{}, fmt.Errorf("parse action handlers: %w", err)
	}
	actionManager, err := fastletaction.NewManager(actionHandlers, nil)
	if err != nil {
		return fastletStartupSettings{}, fmt.Errorf("configure action handlers: %w", err)
	}
	return fastletStartupSettings{
		settingsDir: settingsDir, runtimePlan: runtimePlan, resourceProfile: resourceProfile,
		resourceAdmission: resourceAdmission, warmImages: warmImages, actionManager: actionManager,
	}, nil
}

func startResourceAdmissionObserver(
	ctx context.Context,
	wg *sync.WaitGroup,
	manager *fastletsandbox.SandboxManager,
	settings *fastletsettings.ResourceAdmissionSettings,
	podUID string,
	aggregatePodCgroup bool,
	runtimeCgroups *podcgroup.RuntimeManager,
) error {
	if manager == nil || settings == nil {
		return errors.New("resource admission manager and settings are required")
	}
	if err := manager.SetResourceAdmissionState(fastletapi.AdmissionStateUnknown, fastletapi.AdmissionReasonTelemetryMissing); err != nil {
		return err
	}
	config, err := memoryObserverConfigFromEnvironment()
	if err != nil {
		return err
	}
	observeRuntimeSubtree := runtimeCgroups != nil && !aggregatePodCgroup
	limit, err := resourceAdmissionObserverMemoryLimit(settings, aggregatePodCgroup, observeRuntimeSubtree)
	if err != nil {
		return err
	}
	var reader fastletresourceadmission.Reader
	if observeRuntimeSubtree {
		reader, err = fastletresourceadmission.NewCgroupPathReader(runtimeCgroups.AggregateFilesystemPath(), "/proc/meminfo", uint64(limit))
	} else if aggregatePodCgroup {
		layout, discoverErr := podcgroup.Discover(podcgroup.HostRoot, podUID)
		if discoverErr != nil {
			return discoverErr
		}
		if layout.Version != podcgroup.VersionV2 {
			return fmt.Errorf("resource admission observer requires cgroup v2, found %s", layout.Version)
		}
		path := filepath.Join(podcgroup.HostRoot, strings.TrimPrefix(filepath.Clean(layout.PodPath), string(filepath.Separator)))
		reader, err = fastletresourceadmission.NewCgroupPathReader(path, "/proc/meminfo", uint64(limit))
	} else {
		reader, err = fastletresourceadmission.NewSelfCgroupReader(uint64(limit))
	}
	if err != nil {
		return err
	}
	observer, err := fastletresourceadmission.NewObserver(reader, manager, config)
	if err != nil {
		return err
	}
	spawnTracked(wg, func() {
		observer.Run(ctx)
	})
	return nil
}

type sandboxReclaimLister struct {
	manager *fastletsandbox.SandboxManager
}

func (l sandboxReclaimLister) ListRunningSandboxesForReclaim() []fastletmemoryreclaim.ManagedSandbox {
	items := l.manager.ListRunningSandboxesForReclaim()
	result := make([]fastletmemoryreclaim.ManagedSandbox, 0, len(items))
	for _, item := range items {
		result = append(result, fastletmemoryreclaim.ManagedSandbox{
			SandboxUID: item.SandboxUID,
			MemoryMiB:  item.MemoryMiB,
		})
	}
	return result
}

func prepareExperimentalSoftMemoryReclaimer(
	balloon runtimecontract.MemoryBalloonController,
	manager *fastletsandbox.SandboxManager,
	settings *fastletsettings.ResourceAdmissionSettings,
	runtimeCgroups *podcgroup.RuntimeManager,
	proxyControlClient *fastletproxy.ControlClient,
) (func(context.Context, *sync.WaitGroup), error) {
	cfg, err := fastletmemoryreclaim.ConfigFromEnv()
	if err != nil {
		return nil, err
	}
	if !cfg.Enabled {
		return nil, nil
	}
	if runtimeCgroups == nil || settings == nil || !settings.MemoryAdmission {
		klog.InfoS("experimental soft memory reclaimer enabled but skipped because bounded runtime cgroups or memory admission are inactive")
		return nil, nil
	}
	if observerCfg, obsErr := memoryObserverConfigFromEnvironment(); obsErr == nil {
		cfg = cfg.WithObserverLowWatermark(observerCfg.LowWatermark)
		if cfg.SoftWatermark >= observerCfg.LowWatermark {
			klog.Warningf("experimental soft memory reclaimer softWatermark (%.2f) >= admission observer lowWatermark (%.2f); soft reclamation may trigger too late to buffer admission pressure",
				cfg.SoftWatermark, observerCfg.LowWatermark)
		}
	}
	limit, err := resourceAdmissionObserverMemoryLimit(settings, false, true)
	if err != nil {
		klog.ErrorS(err, "experimental soft memory reclaimer telemetry is unavailable; soft reclamation disabled")
		return nil, nil
	}
	reader, err := fastletresourceadmission.NewCgroupPathReader(runtimeCgroups.AggregateFilesystemPath(), "/proc/meminfo", uint64(limit))
	if err != nil {
		klog.ErrorS(err, "experimental soft memory reclaimer cgroup reader is unavailable; soft reclamation disabled")
		return nil, nil
	}
	hasBalloon := balloon != nil
	reclaimer, err := fastletmemoryreclaim.New(cfg, fastletmemoryreclaim.Dependencies{
		AggregateReader: reader,
		LeafCgroup:      runtimeCgroups,
		Sandboxes:       sandboxReclaimLister{manager: manager},
		Balloon:         balloon,
	})
	if err != nil {
		klog.ErrorS(err, "experimental soft memory reclaimer failed to initialize; soft reclamation disabled")
		return nil, nil
	}
	return func(ctx context.Context, wg *sync.WaitGroup) {
		manager.SetMemoryReclaimHooks(reclaimer)
		spawnTracked(wg, func() {
			reclaimer.Run(ctx)
		})
		if proxyControlClient != nil {
			spawnTracked(wg, func() {
				reclaimer.RunActivityWatcher(
					ctx,
					func(watchCtx context.Context, onSandbox func(string) error) error {
						return proxyControlClient.WatchActivity(watchCtx, func(ev fastletproxy.ActivityEvent) error {
							return onSandbox(ev.SandboxUID)
						})
					},
					func(watchErr error) bool {
						var ctrlErr *fastletproxy.ControlError
						return errors.As(watchErr, &ctrlErr) && ctrlErr.StatusCode == http.StatusNotFound
					},
				)
			})
		}
		klog.InfoS("experimental L1 soft memory reclaimer started",
			"softWatermark", cfg.SoftWatermark,
			"targetWatermark", cfg.TargetWatermark,
			"idleCPUThreshold", cfg.IdleCPUThreshold,
			"idleDuration", cfg.IdleDuration.String(),
			"balloonSafetyFloorMiB", cfg.BalloonSafetyFloorMiB,
			"cgroupStepMiB", cfg.CgroupReclaimStepMiB,
			"balloonSupported", hasBalloon)
	}, nil
}

func resourceAdmissionObserverMemoryLimit(settings *fastletsettings.ResourceAdmissionSettings, aggregatePodCgroup, runtimeSubtree bool) (int64, error) {
	if settings == nil {
		return 0, errors.New("resource admission settings are required")
	}
	limit := settings.RuntimeEnvelope.Memory.Value()
	if runtimeSubtree {
		limit = settings.SandboxRuntimeBudget.Memory.Value()
	} else if aggregatePodCgroup {
		limit = settings.PodMemoryBudget.Value()
	}
	if limit <= 0 {
		return 0, errors.New("resource admission observer memory limit must be positive")
	}
	return limit, nil
}

func memoryObserverConfigFromEnvironment() (fastletresourceadmission.Config, error) {
	config := fastletresourceadmission.DefaultConfig()
	var err error
	config.Interval, err = time.ParseDuration(getEnv("FAST_SANDBOX_MEMORY_OBSERVER_INTERVAL", config.Interval.String()))
	if err != nil {
		return config, fmt.Errorf("parse FAST_SANDBOX_MEMORY_OBSERVER_INTERVAL: %w", err)
	}
	floatValues := []struct {
		name   string
		target *float64
	}{
		{"FAST_SANDBOX_MEMORY_HIGH_WATERMARK", &config.HighWatermark},
		{"FAST_SANDBOX_MEMORY_LOW_WATERMARK", &config.LowWatermark},
		{"FAST_SANDBOX_MEMORY_PSI_AVG10_THRESHOLD", &config.PSIAvg10Threshold},
		{"FAST_SANDBOX_NODE_MEMORY_LOW_WATERMARK", &config.NodeLowWatermark},
		{"FAST_SANDBOX_NODE_MEMORY_RECOVERY_WATERMARK", &config.NodeRecoveryWatermark},
	}
	for _, value := range floatValues {
		parsed, parseErr := strconv.ParseFloat(getEnv(value.name, strconv.FormatFloat(*value.target, 'f', -1, 64)), 64)
		if parseErr != nil {
			return config, fmt.Errorf("parse %s: %w", value.name, parseErr)
		}
		*value.target = parsed
	}
	intValues := []struct {
		name   string
		target *int
	}{
		{"FAST_SANDBOX_MEMORY_HIGH_SAMPLES", &config.HighSamples},
		{"FAST_SANDBOX_MEMORY_RECOVERY_SAMPLES", &config.RecoverySamples},
	}
	for _, value := range intValues {
		parsed, parseErr := strconv.Atoi(getEnv(value.name, strconv.Itoa(*value.target)))
		if parseErr != nil {
			return config, fmt.Errorf("parse %s: %w", value.name, parseErr)
		}
		*value.target = parsed
	}
	if err := config.Validate(); err != nil {
		return config, err
	}
	return config, nil
}

func newNetworkManager(capacity int, podUID string, networkMode runtimecatalog.NetworkMode) (*fastletnetwork.Manager, error) {
	config := fastletnetwork.DefaultConfig(capacity, podUID)
	config.PodName = os.Getenv("POD_NAME")
	config.PodNamespace = os.Getenv("NAMESPACE")
	config.PrivateCIDR = getEnv("FAST_SANDBOX_NETWORK_CIDR", fastletnetwork.DefaultPrivateCIDR)
	config.Bridge = getEnv("FAST_SANDBOX_NETWORK_BRIDGE", fastletnetwork.DefaultBridge)
	config.EgressDevice = getEnv("FAST_SANDBOX_NETWORK_EGRESS_DEVICE", "")
	config.StateRoot = getEnv("FAST_SANDBOX_NETWORK_STATE_ROOT", config.StateRoot)
	config.NetNSRoot = getEnv("FAST_SANDBOX_NETWORK_NETNS_ROOT", config.NetNSRoot)
	config.HostNetNSRoot = getEnv("FAST_SANDBOX_NETWORK_HOST_NETNS_ROOT", config.HostNetNSRoot)
	mtu, err := strconv.Atoi(getEnv("FAST_SANDBOX_NETWORK_MTU", strconv.Itoa(config.MTU)))
	if err != nil || mtu <= 0 {
		return nil, runtimecontract.ErrInvalidConfig
	}
	config.MTU = mtu
	store := fastletnetwork.NewFileStateStore(filepath.Join(config.StateRoot, podUID))
	var driver fastletnetwork.Driver = fastletnetwork.NewLinuxNetNSDriver(fastletnetwork.LinuxDriverConfig{})
	if networkMode == runtimecatalog.NetworkModeFirecracker {
		driver = fastletnetwork.NewGuestVMNetNSDriver(fastletnetwork.LinuxDriverConfig{})
	}
	return fastletnetwork.NewManager(config, driver, store)
}

func buildRuntimeBackendConfig(
	runtimeProfile runtimecatalog.RuntimeProfile,
	runtimeSocket, podName, podUID, namespace string,
	runtimeCgroups *podcgroup.RuntimeManager,
	networkManager *fastletnetwork.Manager,
	infraManager *fastletinfra.Manager,
	registryProvider registryconfig.Provider,
	nodeCleanupClient nodecleanup.RuntimeProcessCleaner,
	actionManager *fastletaction.Manager,
	boundedRootfsBoot bool,
	resourceProfile apiv1alpha2.SandboxResourceProfile,
	volumeDriver volumecontract.VolumeDriver,
) (runtimefactory.BackendConfig, error) {
	gpuConfig, err := gpuConfigFromEnvironment(resourceProfile)
	if err != nil {
		return runtimefactory.BackendConfig{}, fmt.Errorf("configure GPU allocation: %w", err)
	}
	var stateMover runtimecontract.StateMover
	if actionManager != nil {
		stateMover = actionManager
	}
	ownerAnchorRoot := ""
	if networkStateRoot := os.Getenv("FAST_SANDBOX_NETWORK_STATE_ROOT"); networkStateRoot != "" {
		ownerAnchorRoot = filepath.Join(networkStateRoot, "owner-anchors")
	}
	return runtimefactory.BackendConfig{
		Profile:           runtimeProfile,
		SocketPath:        runtimeSocket,
		FastletPodName:    podName,
		FastletPodUID:     podUID,
		FastletNamespace:  namespace,
		RuntimeCgroups:    runtimeCgroups,
		NetworkManager:    networkManager,
		InfraManager:      infraManager,
		RegistryProvider:  registryProvider,
		NodeCleanup:       nodeCleanupClient,
		StateMover:        stateMover,
		AgentSocket:       getEnv("FAST_SANDBOX_RUNTIME_AGENT_SOCKET", ""),
		BoundedRootfsBoot: boundedRootfsBoot,
		OwnerAnchorRoot:   ownerAnchorRoot,
		GPU:               gpuConfig,
		VolumeDriver:      volumeDriver,
	}, nil
}

func gpuConfigFromEnvironment(profile apiv1alpha2.SandboxResourceProfile) (*runtimefactory.GPUConfig, error) {
	if profile.GPUs == 0 {
		return nil, nil //nolint:nilnil // CPU-only pools do not configure GPU allocation
	}
	expectedDevices, err := strconv.Atoi(os.Getenv("FAST_SANDBOX_GPU_EXPECTED_DEVICES"))
	if err != nil || expectedDevices != capacityFromEnvironment()*int(profile.GPUs) {
		return nil, fmt.Errorf("%w: GPU capacity does not match the Kubernetes allocation", runtimecontract.ErrInvalidConfig)
	}
	return &runtimefactory.GPUConfig{
		Profile:         profile,
		ContainerName:   os.Getenv("FAST_SANDBOX_GPU_CONTAINER_NAME"),
		ExpectedDevices: expectedDevices,
	}, nil
}
func configureRuntimeCgroups(
	settings *fastletsettings.ResourceAdmissionSettings,
	podUID string,
) (*podcgroup.RuntimeManager, error) {
	if settings == nil || settings.Version != fastletsettings.BoundedFirecrackerVersion {
		return nil, nil //nolint:nilnil // no runtime cgroup manager is expected for other admission modes
	}
	manager, err := podcgroup.NewRuntimeManager(podcgroup.HostRoot, podUID, podcgroup.RuntimeBudget{
		CPU:    settings.SandboxRuntimeBudget.CPU.DeepCopy(),
		Memory: settings.SandboxRuntimeBudget.Memory.DeepCopy(),
	})
	if err != nil {
		return nil, err
	}
	if err := manager.Prepare(); err != nil {
		return nil, err
	}
	if err := manager.RegisterMetrics(prometheus.DefaultRegisterer); err != nil {
		return nil, err
	}
	podPIDs, aggregatePIDs := manager.PIDsBudget()
	klog.InfoS("bounded Sandbox runtime cgroup prepared",
		"path", manager.AggregatePath(),
		"cpu", settings.SandboxRuntimeBudget.CPU.String(),
		"memory", settings.SandboxRuntimeBudget.Memory.String(),
		"podPIDsMax", podPIDs,
		"aggregatePIDsMax", aggregatePIDs)
	return manager, nil
}

// boundFastletGOMAXPROCS caps Go's container-aware GOMAXPROCS on high-core
// ResourceAware nodes where the Fastlet container carries the full node CPU
// envelope for scheduling. Valid positive GOMAXPROCS overrides are preserved.
func boundFastletGOMAXPROCS(envValue string, current int, set func(int) int) (effective, previous int, capped bool) {
	if raw := strings.TrimSpace(envValue); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			return current, current, false
		}
	}
	if current <= defaultFastletMaxProcs {
		return current, current, false
	}
	set(defaultFastletMaxProcs)
	return defaultFastletMaxProcs, current, true
}

// tuneNeighborGCThresholds raises the neighbour cache GC thresholds so a
// full slot pool (plus host peers) does not thrash the ARP cache into
// constant eviction and re-resolution. Best-effort: fastlet may lack the
// privilege in restricted environments and slot preparation must not
// depend on it.
func tuneNeighborGCThresholds() {
	for _, tuning := range []struct {
		name  string
		value int
	}{
		{"net.ipv4.neigh.default.gc_thresh1", 4096},
		{"net.ipv4.neigh.default.gc_thresh2", 8192},
		{"net.ipv4.neigh.default.gc_thresh3", 16384},
	} {
		argument := fmt.Sprintf("%s=%d", tuning.name, tuning.value)
		if output, err := exec.Command("sysctl", "-w", argument).CombinedOutput(); err != nil {
			klog.Warningf("raise sysctl %s failed: %v: %s", tuning.name, err, strings.TrimSpace(string(output)))
		}
	}
}

func recoverUntilReady(ctx context.Context, wg *sync.WaitGroup, manager *fastletsandbox.SandboxManager, proxyClient *fastletproxy.ControlClient) {
	for attempt := 1; ; attempt++ {
		if err := manager.Recover(ctx); err == nil {
			klog.InfoS("fastlet runtime recovery completed")
			spawnTracked(wg, func() { warmCacheUntilReady(ctx, manager) })
			spawnTracked(wg, func() { prepareInfraUntilReady(ctx, manager) })
			spawnTracked(wg, func() { watchProxyRoutes(ctx, manager, proxyClient) })
			spawnTracked(wg, func() {
				manager.RunNodeRuntimeHealthMonitor(ctx, fastletsandbox.DefaultNodeRuntimeHealthInterval)
			})
			return
		} else if ctx.Err() != nil {
			return
		} else if attempt <= 1 {
			klog.ErrorS(err, "Fastlet runtime recovery failed; readiness remains false")
		} else {
			klog.V(2).InfoS("fastlet runtime recovery still failing", "consecutiveFailures", attempt, "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}

func warmCacheUntilReady(ctx context.Context, manager *fastletsandbox.SandboxManager) {
	for attempt := 1; ctx.Err() == nil; attempt++ {
		if err := manager.WarmCache(ctx); err == nil {
			klog.InfoS("asynchronous warmImages preparation completed")
			return
		} else if attempt <= 1 {
			klog.ErrorS(err, "Asynchronous warmImages preparation failed; retrying")
		} else {
			klog.V(2).InfoS("asynchronous warmImages preparation still failing", "consecutiveFailures", attempt, "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(10 * time.Second):
		}
	}
}

func prepareInfraUntilReady(ctx context.Context, manager *fastletsandbox.SandboxManager) {
	for attempt := 1; ctx.Err() == nil; attempt++ {
		if err := manager.PrepareInfra(ctx); err == nil {
			klog.InfoS("fastlet infra component preparation completed")
			return
		} else if attempt <= 1 {
			klog.ErrorS(err, "Fastlet Infra Component preparation failed; revision admission remains disabled")
		} else {
			klog.V(2).InfoS("fastlet infra component preparation still failing", "consecutiveFailures", attempt, "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}

func newInfraManager(
	podUID string,
	runtimeProfile runtimecatalog.RuntimeProfile,
	planPath string,
	expectedRevision string,
	runtimePlan runtimeenv.ResolvedRuntimePlan,
	registryProvider registryconfig.Provider,
) (*fastletinfra.Manager, error) {
	podRoot, hostRoot, err := fastletinfra.StorePaths(
		podUID,
		runtimePlan.Kubelet.Root,
	)
	if err != nil {
		return nil, err
	}
	podRoot = getEnv("FAST_SANDBOX_INFRA_STORE_ROOT", podRoot)
	hostRoot = getEnv("FAST_SANDBOX_INFRA_HOST_ROOT", hostRoot)
	store, err := fastletinfra.NewArtifactStore(podRoot, hostRoot)
	if err != nil {
		return nil, err
	}
	file, err := os.Open(planPath)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	var plan infracatalog.Plan
	if err := json.NewDecoder(file).Decode(&plan); err != nil {
		return nil, err
	}
	if expectedRevision != "" && plan.Revision != expectedRevision {
		return nil, fmt.Errorf("infra plan revision %s does not match expected %s", plan.Revision, expectedRevision)
	}
	ociOpener := fastletinfra.NewContainerdOCIArtifactOpener(
		runtimePlan.Containerd.Socket,
		runtimePlan.Containerd.Snapshotter,
		runtimeProfile.ContainerdNamespace(),
		registryProvider,
	)
	return fastletinfra.NewManagerWithConfig(fastletinfra.ManagerConfig{
		Plan: plan, RuntimeProfile: runtimeProfile, Store: store,
		Resolver: fastletinfra.NewPlatformResolverWithOptions(fastletinfra.PlatformResolverOptions{
			OCI: ociOpener,
		}),
		SandboxInitPath: getEnv("FAST_SANDBOX_SANDBOX_INIT_PATH", "/opt/fast-sandbox/bin/sandbox-init"),
	})
}

func loadRuntimePlan(path string) (runtimeenv.ResolvedRuntimePlan, error) {
	file, err := os.Open(path)
	if err != nil {
		return runtimeenv.ResolvedRuntimePlan{}, err
	}
	defer file.Close()
	return runtimeenv.DecodePlan(file)
}

func watchProxyRoutes(ctx context.Context, manager *fastletsandbox.SandboxManager, proxyClient *fastletproxy.ControlClient) {
	for ctx.Err() == nil {
		if err := manager.ReconcileProxyRoutes(ctx); err != nil {
			klog.ErrorS(err, "Reconcile Fastlet Proxy routes after control reconnect")
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
				continue
			}
		}
		if err := proxyClient.Watch(ctx, func(fastletproxy.Event) error { return nil }); err != nil && ctx.Err() == nil {
			manager.MarkProxyRouteUnavailable()
			klog.ErrorS(err, "Fastlet Proxy control watch disconnected; route readiness revoked")
		}
	}
}

// readSetting returns the settings file content when the settings ConfigMap
// is mounted (ok=true). A missing file reports ok=false so callers can fall
// back to the legacy environment variables used by local runs without the
// control plane.
func readSetting(dir, key string) ([]byte, bool, error) {
	path := filepath.Join(dir, key)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("read Fastlet setting %s: %w", path, err)
	}
	return data, true, nil
}

func warmImagesFromSettings(dir string) ([]string, error) {
	data, ok, err := readSetting(dir, fastletsettings.WarmImagesKey)
	if err != nil {
		return nil, err
	}
	if ok {
		var images []string
		if err := json.Unmarshal(data, &images); err != nil {
			return nil, err
		}
		return images, nil
	}
	return warmImagesFromEnvironment()
}

func actionHandlersFromSettings(dir string) ([]apiv1alpha2.ActionHandler, error) {
	data, ok, err := readSetting(dir, fastletsettings.ActionHandlersKey)
	if err != nil {
		return nil, err
	}
	if ok {
		var handlers []apiv1alpha2.ActionHandler
		if err := json.Unmarshal(data, &handlers); err != nil {
			return nil, err
		}
		return handlers, nil
	}
	return actionHandlersFromEnvironment()
}

func resourceProfileFromSettings(dir string) (apiv1alpha2.SandboxResourceProfile, error) {
	data, ok, err := readSetting(dir, fastletsettings.ResourceProfileKey)
	if err != nil {
		return apiv1alpha2.SandboxResourceProfile{}, err
	}
	if ok {
		var profile apiv1alpha2.SandboxResourceProfile
		if err := json.Unmarshal(data, &profile); err != nil {
			return apiv1alpha2.SandboxResourceProfile{}, err
		}
		if err := apiv1alpha2.ValidateSandboxResourceProfile(profile); err != nil {
			return apiv1alpha2.SandboxResourceProfile{}, err
		}
		return profile, nil
	}
	return resourceProfileFromEnvironment()
}

func resourceAdmissionFromSettings(dir string, profile apiv1alpha2.SandboxResourceProfile) (fastletsettings.ResourceAdmissionSettings, bool, error) {
	data, ok, err := readSetting(dir, fastletsettings.ResourceAdmissionKey)
	if err != nil {
		return fastletsettings.ResourceAdmissionSettings{}, false, err
	}
	if !ok {
		if profile.ResourceMode() == apiv1alpha2.SandboxResourceModeResourceAware {
			return fastletsettings.ResourceAdmissionSettings{}, false, fmt.Errorf("%s is required for a ResourceAware Pool", fastletsettings.ResourceAdmissionKey)
		}
		return fastletsettings.ResourceAdmissionSettings{}, false, nil
	}
	var settings fastletsettings.ResourceAdmissionSettings
	if err := json.Unmarshal(data, &settings); err != nil {
		return fastletsettings.ResourceAdmissionSettings{}, false, err
	}
	if err := settings.Validate(profile); err != nil {
		return fastletsettings.ResourceAdmissionSettings{}, false, err
	}
	return settings, true, nil
}

func warmImagesFromEnvironment() ([]string, error) {
	value := getEnv("FAST_SANDBOX_WARM_IMAGES", "[]")
	var images []string
	if err := json.Unmarshal([]byte(value), &images); err != nil {
		return nil, err
	}
	return images, nil
}

func actionHandlersFromEnvironment() ([]apiv1alpha2.ActionHandler, error) {
	value := getEnv("FAST_SANDBOX_ACTION_HANDLERS", "[]")
	var handlers []apiv1alpha2.ActionHandler
	if err := json.Unmarshal([]byte(value), &handlers); err != nil {
		return nil, err
	}
	return handlers, nil
}

func resourceProfileFromEnvironment() (apiv1alpha2.SandboxResourceProfile, error) {
	cpu, err := resource.ParseQuantity(getEnv("FAST_SANDBOX_RESOURCE_CPU", "1"))
	if err != nil {
		return apiv1alpha2.SandboxResourceProfile{}, err
	}
	memory, err := resource.ParseQuantity(getEnv("FAST_SANDBOX_RESOURCE_MEMORY", "512Mi"))
	if err != nil {
		return apiv1alpha2.SandboxResourceProfile{}, err
	}
	pids, err := strconv.ParseInt(getEnv("FAST_SANDBOX_RESOURCE_PIDS", "256"), 10, 64)
	if err != nil {
		return apiv1alpha2.SandboxResourceProfile{}, err
	}
	profile := apiv1alpha2.NewLegacySandboxResourceProfile(cpu, memory, pids)
	if err := apiv1alpha2.ValidateSandboxResourceProfile(profile); err != nil {
		return apiv1alpha2.SandboxResourceProfile{}, err
	}
	return profile, nil
}

func capacityFromEnvironment() int {
	value, err := strconv.Atoi(getEnv("FASTLET_CAPACITY", "5"))
	if err != nil || value <= 0 {
		return 0
	}
	return value
}

func openFastletRuntimeBackend(
	ctx context.Context,
	deps fastletDeps,
	backendCfg runtimefactory.BackendConfig,
	cleanups *cleanupStack,
) (runtimefactory.AssembledBackend, error) {
	assembled, report, err := deps.openBackend(ctx, backendCfg)
	if err != nil {
		klog.FromContext(ctx).Error(err, "failed to assemble runtime backend",
			"runtime", string(backendCfg.Profile.Name), "profileHash", backendCfg.Profile.ProfileHash,
			"state", report.State, "reason", report.Reason)
		return runtimefactory.AssembledBackend{}, fmt.Errorf("open runtime backend: %w", err)
	}
	// Process assembly is the sole owner of assembled.Close; SandboxManager.Close does not close it.
	cleanups.add("runtime", assembled.Close)
	klog.FromContext(ctx).Info("runtime backend assembled",
		"runtime", string(backendCfg.Profile.Name), "profileHash", backendCfg.Profile.ProfileHash,
		"state", report.State, "capabilities", assembled.Backend.Capabilities.Node.HeartbeatTokens())
	return assembled, nil
}

func assembleFastletVolumeBackend(
	ctx context.Context,
	deps fastletDeps,
	nodeName string,
	cleanups *cleanupStack,
) (volumecontract.VolumeDriver, volumecontract.ProbeFunc, error) {
	volumeCfg, volumeEnabled, err := volumeBackendConfigFromEnvironment(nodeName)
	if err != nil {
		return nil, nil, fmt.Errorf("configure volume backend: %w", err)
	}
	if !volumeEnabled {
		return nil, nil, nil
	}
	volumeCfg.OnLeaseConflict = reconcileVolumeLeaseConflict(
		nodecleanup.NewClient(getEnv("FAST_SANDBOX_NODE_CLEANUP_SOCKET", nodecleanup.DefaultSocketPath)))
	openVolume := deps.openVolumeBackend
	if openVolume == nil {
		openVolume = func(ctx context.Context, cfg volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
			return volumefactory.New(volumecatalog.Builtin()).OpenVolumeBackend(ctx, cfg)
		}
	}
	startupTimeout := deps.volumeStartupTimeout
	if startupTimeout <= 0 {
		startupTimeout = volumeStartupProbeTimeout
	}
	volumeCfg.ProbeTimeout = startupTimeout

	if isAutoVolumeDriver(volumeCfg.Driver) {
		autoBackend := newDeferredAutoVolumeBackend(volumeCfg, openVolume, startupTimeout)
		volReport, volErr := autoBackend.startupAttempt(ctx)
		if volErr != nil {
			klog.FromContext(ctx).Error(volErr, "failed to assemble auto volume backend",
				"driver", volReport.Driver, "mountPath", volumeCfg.MountPath,
				"state", volReport.State, "reason", volReport.Reason)
			return nil, nil, fmt.Errorf("open volume backend: %w", volErr)
		}
		// Register before runtime and SandboxManager so LIFO shutdown closes open
		// volume handles only after all sandboxes and VMMs have torn down.
		cleanups.add("volume backend", autoBackend.Close)
		klog.FromContext(ctx).Info("auto volume backend assembled",
			"driver", volReport.Driver, "mountPath", volumeCfg.MountPath,
			"state", volReport.State, "reason", volReport.Reason)
		return autoBackend, autoBackend.Probe, nil
	}

	assembledVol, volReport, volErr := openVolume(ctx, volumeCfg)
	if volErr != nil {
		klog.FromContext(ctx).Error(volErr, "failed to assemble volume backend",
			"driver", volReport.Driver, "mountPath", volumeCfg.MountPath,
			"state", volReport.State, "reason", volReport.Reason)
		return nil, nil, fmt.Errorf("open volume backend: %w", volErr)
	}
	// Register before runtime and SandboxManager so LIFO shutdown closes open
	// volume handles only after all sandboxes and VMMs have torn down.
	cleanups.add("volume backend", assembledVol.Close)
	klog.FromContext(ctx).Info("volume backend assembled",
		"driver", volReport.Driver, "mountPath", volumeCfg.MountPath,
		"state", volReport.State, "reason", volReport.Reason)
	return assembledVol.Driver, assembledVol.Probe, nil
}

// reconcileVolumeLeaseConflict lets a Prepare blocked by residual leases ask
// NodeJanitor to verify and reclaim dead ones before it retries once.
func reconcileVolumeLeaseConflict(reconciler nodecleanup.VolumeReconciler) func(context.Context, volumecontract.VolumeClaimReconcileRequest) error {
	return func(ctx context.Context, req volumecontract.VolumeClaimReconcileRequest) error {
		return reconciler.ReconcileVolume(ctx, nodecleanup.ReconcileVolumeRequest{
			Namespace:          req.Namespace,
			ClaimName:          req.ClaimName,
			ExpectedSandboxUID: req.ExpectedSandboxUID,
		})
	}
}

func volumeBackendConfigFromEnvironment(nodeName string) (volumefactory.BackendConfig, bool, error) {
	mountPath := strings.TrimSpace(os.Getenv("FAST_SANDBOX_VOLUME_MOUNT_PATH"))
	driver := strings.TrimSpace(os.Getenv("FAST_SANDBOX_VOLUME_DRIVER"))
	if mountPath == "" && driver == "" {
		return volumefactory.BackendConfig{}, false, nil
	}
	return volumefactory.BackendConfig{
		Driver:       volumecontract.DriverKind(driver),
		MountPath:    mountPath,
		NodeName:     nodeName,
		DeliveryMode: strings.TrimSpace(os.Getenv("FAST_SANDBOX_VOLUME_DELIVERY_MODE")),
		ProbeTimeout: volumeStartupProbeTimeout,
	}, true, nil
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
