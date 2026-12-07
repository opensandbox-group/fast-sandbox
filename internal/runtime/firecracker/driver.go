package firecracker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/klog/v2"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	dataplane "fast-sandbox/internal/dataplane/contract"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	"fast-sandbox/internal/firecrackervmm"
	"fast-sandbox/internal/nodecleanup"
	"fast-sandbox/internal/observability"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
	"fast-sandbox/internal/runtime/firecracker/agent/hostready"
)

// bootPollInterval is the VM state polling interval after start/resume.
const bootPollInterval = 250 * time.Millisecond

func isPathWithinDir(target, dir string) bool {
	if target == "" || dir == "" {
		return false
	}
	rel, err := filepath.Rel(filepath.Clean(dir), filepath.Clean(target))
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

// Driver starts one Firecracker microVM per Sandbox create request,
// restored from the golden snapshot set (or an instance checkpoint on
// resume). The VM runs in the Fastlet Pod; nothing is pre-warmed.
type Driver struct {
	mu            sync.RWMutex
	profile       runtimecatalog.RuntimeProfile
	config        runtimecatalog.FirecrackerConfig
	namespace     string
	podUID        string
	initialized   bool
	registry      registryconfig.Provider
	overlaySocket string
	runner        fastletnetwork.CommandRunner
	launcher      ProcessRunner
	// alignJailKVM rebinds the jailed /dev/kvm inode to the host device
	// numbers before the first restore API call (jailer mode only; see
	// kvm_device.go; tests stub it).
	alignJailKVM        func(hostPath, jailPath string) error
	newClient           func(socketPath string) *Client
	identifyCapturePeer func(context.Context, string, int) (string, error)
	stat                func(string) (os.FileInfo, error)
	killProcess         func(pid int) error
	probeProcess        func(pid int) error
	waitSocket          func(ctx context.Context, socketPath string, timeout time.Duration) error
	checkStorage        func(context.Context, string) error
	networkManager      *fastletnetwork.Manager
	runtimeCgroups      *podcgroup.RuntimeManager
	infraMgr            *fastletinfra.Manager
	// stateMover carries the egress-owned state files (credential vault,
	// recorded network policy) across pause/resume; nil disables the
	// transfers.
	stateMover   runtimecontract.StateMover
	prepareInfra func(ctx context.Context, config *fastletapi.RuntimeSandboxConfig) (fastletinfra.PreparedInstance, error)
	processes    map[string]Process
	// agentSocket, newAgentClient, and agentClient wire the node-level
	// runtime-agent (agent_wiring.go): an empty socket means local mode, a
	// nil newAgentClient disables the agent client, and agentClient is the
	// lazily built cached client.
	agentSocket    string
	newAgentClient func(socketPath string) (AgentClient, error)
	agentClient    AgentClient
	// sandboxLeases records the runtime-agent lease of each Sandbox that
	// requested one. No production path populates it yet, so it stays empty
	// outside tests.
	sandboxLeases map[string]string
	// imageGCInterval is the period of the independent cache GC loop; it is a
	// field (not a constant) so tests can shorten it.
	imageGCInterval time.Duration
	// imageCacheLimitBytes is the cache size the GC enforces by evicting
	// unreferenced images in least-frequently-used order.
	imageCacheLimitBytes int64
	gcStop               chan struct{}
	gcTrigger            chan struct{}
	// imageUseCount records how often each cached image was pulled or booted,
	// in memory: the GC evicts by this instead of filesystem timestamps.
	// Guarded by mu.
	imageUseCount map[string]int64
	// imageDeliveries tracks the asynchronous artifact delivery of images
	// requested by DeliverImage (image_delivery.go). The map itself is
	// guarded by mu; each tracker has its own mutex.
	imageDeliveries map[string]*imageDelivery
	// imageDeliveryAttemptTimeout and imageDeliveryFailureWindow tune the
	// background delivery; zero values select the package defaults.
	imageDeliveryAttemptTimeout time.Duration
	imageDeliveryFailureWindow  time.Duration
	// nodeCleanup is the node janitor client for residual VMM cleanup after
	// DeleteSandbox (set by fastlet when the profile requires it; nil in
	// local/host mode).
	nodeCleanup nodecleanup.RuntimeProcessCleaner
	// snapshotCapacityWait overrides the GC self-heal window of the
	// snapshot staging capacity gate (tests shorten it; 0 selects the
	// default).
	snapshotCapacityWait time.Duration
	// snapshotFree overrides the staging filesystem probe in capacity tests.
	// A nil value uses stagingFree.
	snapshotFree func(string) int64
	// fcVersion caches the last successfully resolved local Firecracker
	// binary version (restore admission); unresolved lookups are retried.
	fcVersion string
	// kernelCache caches immutable content-addressed copies of host boot
	// kernels keyed by source path/dev/ino/size/mtime to avoid per-create
	// full copy + SHA-256 + fsync on RootfsOnly cold boots. Guarded by mu.
	kernelCache map[string]cachedKernel
	// hostIdentityOnce caches the static host CPU and kernel release used for
	// RootfsOnly boot compatibility provenance without re-reading /proc.
	hostIdentityOnce sync.Once
	hostCPU          artifacts.CPUIdentity
	hostKernel       string
	// metadataPublication tracks in-flight VM discovery payload writes
	// (metadata.go): the payload goroutine never blocks EnsureSandbox, and
	// tests wait on it to observe the record after provisioning returns.
	metadataPublication sync.WaitGroup
	// writeVMMetadataPayload emits the discovery record payload; stubbed in
	// tests to hold publication mid-flight and prove EnsureSandbox does not
	// wait for it.
	writeVMMetadataPayload func(file *os.File, payload []byte) error
	// reflinkQualified records whether StateRoot passed a FICLONE probe during
	// Initialize, enabling strict reflink policy for frozen upper captures by
	// default on qualified nodes. Guarded by mu.
	reflinkQualified bool
	// publishingMu guards concurrent OCI pre-publish pin accounting.
	publishingMu          sync.Mutex
	publishingTasks       int
	publishingPinnedBytes int64
	maxPublishingTasks    int
	maxPublishingPinBytes int64
	// ociPushRetryInitial and ociPushRetryMax tune checkpoint upload retries
	// while locally pinned; zero values select the package defaults.
	ociPushRetryInitial time.Duration
	ociPushRetryMax     time.Duration
}

// defaultImageGCInterval bounds the image cache by usage without coupling GC
// to Sandbox lifecycle events.
const defaultImageGCInterval = time.Hour

// New validates the runtime profile configuration and returns the driver.
func New(profile runtimecatalog.RuntimeProfile) (*Driver, error) {
	if profile.Firecracker == nil {
		return nil, fmt.Errorf("firecracker runtime profile %q has no private configuration", profile.Name)
	}
	return &Driver{
		profile: profile, config: *profile.Firecracker, registry: defaultRegistryProvider(), overlaySocket: filepath.Join(runtimecatalog.OCISocketDir, "ublkd.sock"),
		runner: fastletnetwork.ExecRunner{}, launcher: ExecProcessRunner{},
		newClient: NewClient, identifyCapturePeer: captureProcessIdentity, stat: os.Stat, killProcess: killPID, probeProcess: pidAlive,
		alignJailKVM: defaultAlignJailKVM,
		waitSocket:   waitForAPISocket, processes: make(map[string]Process),
		checkStorage:           checkStateRootStorage,
		writeVMMetadataPayload: writeVMMetadataPayload,
		imageGCInterval:        defaultImageGCInterval,
		imageCacheLimitBytes:   defaultImageCacheLimitBytes,
	}, nil
}

// Initialize validates the boot configuration, prepares the StateRoot, and
// starts the independent image cache GC loop.
func Open(ctx context.Context, profile runtimecatalog.RuntimeProfile, namespace string) (*Driver, error) {
	driver, err := New(profile)
	if err != nil {
		return nil, err
	}
	driver.SetNamespace(namespace)
	if err := driver.Initialize(ctx, ""); err != nil {
		_ = driver.Close()
		return nil, err
	}
	return driver, nil
}

func (d *Driver) Initialize(ctx context.Context, _ string) error {
	d.mu.Lock()
	if d.initialized {
		d.mu.Unlock()
		return nil
	}
	if err := validateConfig(d.config); err != nil {
		d.mu.Unlock()
		return err
	}
	if err := os.MkdirAll(d.config.StateRoot, 0o750); err != nil {
		d.mu.Unlock()
		return fmt.Errorf("prepare Firecracker StateRoot: %w", err)
	}
	if os.Getenv("FAST_SANDBOX_OCI_ENABLED") == ociEnabled {
		klog.Warningf("FAST_SANDBOX_OCI_ENABLED=true: skipping XFS/reflink validation for StateRoot %q; native template rootfs copies may take longer and extend snapshot pause windows", d.config.StateRoot)
	} else {
		checkStorage := d.checkStorage
		if checkStorage == nil {
			checkStorage = checkStateRootStorage
		}
		if err := checkStorage(ctx, d.config.StateRoot); err != nil {
			d.mu.Unlock()
			return fmt.Errorf("validate Firecracker StateRoot storage: %w", err)
		}
	}
	d.reflinkQualified = probeReflinkDir(d.config.StateRoot)
	klog.InfoS("firecracker state root reflink probe completed", "stateRoot", d.config.StateRoot, "reflinkQualified", d.reflinkQualified)
	d.initialized = true
	interval := d.imageGCInterval
	d.gcStop = make(chan struct{})
	d.gcTrigger = make(chan struct{}, 1)
	stop := d.gcStop
	// Cache entries already present at startup start with one recorded use so
	// the LFU eviction does not single them out before any pull or boot.
	d.imageUseCount = make(map[string]int64)
	if cached, err := listCachedImages(d.config.StateRoot); err == nil {
		for _, digest := range cached {
			d.imageUseCount[digest] = 1
		}
	}
	d.mu.Unlock()
	go d.imageGCLoop(interval, stop)
	return nil
}

// upperCopyPolicy returns the reflink/fallback policy for frozen OCI upper
// captures on this node, defaulting to strict reflink on nodes whose StateRoot
// passed the FICLONE probe unless explicitly overridden by environment flags.
func (d *Driver) upperCopyPolicy() upperCopyPolicy {
	d.mu.RLock()
	qualified := d.reflinkQualified
	d.mu.RUnlock()
	return resolveUpperCopyPolicy(qualified)
}

// touchImage records a use of a cached image for the LFU eviction order. It
// is called when an image is pulled or booted.
func (d *Driver) touchImage(image string) {
	d.mu.Lock()
	if d.imageUseCount != nil {
		d.imageUseCount[imageKey(image)]++
	}
	d.mu.Unlock()
}

// TriggerImageGC requests an out-of-band collection from the independent GC
// loop. It is non-blocking; a collection already in flight coalesces the
// request. The loop remains independent of Sandbox lifecycle events.
func (d *Driver) TriggerImageGC() {
	d.mu.RLock()
	trigger := d.gcTrigger
	d.mu.RUnlock()
	if trigger == nil {
		return
	}
	select {
	case trigger <- struct{}{}:
	default:
	}
}

// imageGCLoop periodically collects unreferenced cached images. It runs
// independently of Sandbox lifecycle events and stops when Close closes the
// stop channel.
func (d *Driver) imageGCLoop(interval time.Duration, stop <-chan struct{}) {
	d.gcImageCache()
	for {
		d.mu.RLock()
		trigger := d.gcTrigger
		d.mu.RUnlock()
		select {
		case <-stop:
			return
		case <-trigger:
			d.gcImageCache()
		case <-time.After(interval):
			d.gcImageCache()
		}
	}
}

// gcImageCache evicts cached rootfs images once the shared cache exceeds its
// byte limit: unreferenced images first, then least-frequently-used (ties by
// digest). Failures are logged and never fail the surrounding operation.
func (d *Driver) gcImageCache() {
	d.mu.RLock()
	stateRoot := d.config.StateRoot
	// Snapshot the use counts under the lock: garbageCollectImages runs
	// outside it while PullImage and boot (touchImage) keep writing the
	// map, so the iteration must not touch the live map.
	useCount := make(map[string]int64, len(d.imageUseCount))
	for digest, uses := range d.imageUseCount {
		useCount[digest] = uses
	}
	limitBytes := d.imageCacheLimitBytes
	d.mu.RUnlock()
	if limitBytes <= 0 {
		limitBytes = defaultImageCacheLimitBytes
	}
	removed, err := garbageCollectImages(stateRoot, limitBytes, useCount)
	if err != nil {
		klog.V(2).InfoS("firecracker image cache GC skipped", "err", err)
		return
	}
	if len(removed) > 0 {
		klog.InfoS("firecracker image cache GC removed unreferenced images", "digests", removed)
	}
}

func validateConfig(config runtimecatalog.FirecrackerConfig) error {
	if config.VMMDir != "" && (!filepath.IsAbs(config.VMMDir) || filepath.Base(config.BinaryPath) != "firecracker") {
		return fmt.Errorf("%w: managed VMMs require an absolute vmmDir and binary basename firecracker", ErrInvalidConfig)
	}
	// KernelPath is optional (#84): only direct-boot operators pin it.
	if config.BinaryPath == "" || config.RootfsPath == "" || config.StateRoot == "" {
		return fmt.Errorf("%w: firecracker binary, rootfs, and state root are required", ErrInvalidConfig)
	}
	if config.DefaultVCPUs < 1 || config.DefaultMemory == "" || config.BootTimeoutSeconds < 1 {
		return fmt.Errorf("%w: firecracker boot profile requires vCPUs, memory, and boot timeout", ErrInvalidConfig)
	}
	return nil
}

// SetNamespace records the Fastlet namespace that owns the managed Sandboxes.
func (d *Driver) SetNamespace(namespace string) {
	d.mu.Lock()
	d.namespace = namespace
	d.mu.Unlock()
}

// SetNetworkManager wires the Fastlet-owned slot manager. Each slot carries
// the pod-side IP and the guest tap prepared by GuestVMNetNSDriver.
func (d *Driver) SetNetworkManager(manager *fastletnetwork.Manager) {
	d.mu.Lock()
	d.networkManager = manager
	d.mu.Unlock()
}

// SetRuntimeCgroupManager wires the ResourceAware host cgroup hierarchy.
// LegacySlot leaves it nil and preserves the historical process placement.
func (d *Driver) SetRuntimeCgroupManager(manager *podcgroup.RuntimeManager) error {
	if manager == nil {
		return errors.New("runtime cgroup manager is required")
	}
	// Probe the actual clone path with the container's seccomp and cgroup
	// delegation before the first heartbeat can advertise capacity.
	path, err := os.MkdirTemp(manager.AggregateFilesystemPath(), ".launch-probe-")
	if err != nil {
		return err
	}
	p, err := (ExecProcessRunner{}).StartInCgroup(context.Background(), path, "", "/bin/true", nil, "")
	if err == nil {
		err = p.Wait()
	}
	if err = errors.Join(err, os.Remove(path)); err != nil {
		return fmt.Errorf("atomic runtime placement probe: %w", err)
	}
	d.mu.Lock()
	d.runtimeCgroups = manager
	d.mu.Unlock()
	return nil
}

// SetStateMover wires the driver-invoked egress state transfers: checkpoints
// stage the subject's vault and policy files into the bundle before the
// runtime release purges them, and restores import them before the data
// plane becomes ready. A nil mover (the default) disables the transfers.
func (d *Driver) SetStateMover(mover runtimecontract.StateMover) {
	d.mu.Lock()
	d.stateMover = mover
	d.mu.Unlock()
}

func (d *Driver) RuntimeResourceAvailable() bool {
	return d.coordinator().RuntimeResourceAvailable()
}

// SetInfraManager wires the prepared Infra Component plan. Artifacts are
// copied into the per-instance guest rootfs before boot (GuestCopy delivery).
func (d *Driver) SetInfraManager(manager *fastletinfra.Manager) {
	d.mu.Lock()
	d.infraMgr = manager
	d.prepareInfra = manager.PrepareInstance
	d.mu.Unlock()
}

// SetNodeCleanupClient wires the node janitor for residual VMM cleanup.
// Fastlet calls it when the runtime profile requires node process cleanup
// (ResidualProcessFirecracker); local/host runs leave it nil.
func (d *Driver) SetNodeCleanupClient(client nodecleanup.RuntimeProcessCleaner) {
	d.mu.Lock()
	d.nodeCleanup = client
	d.mu.Unlock()
}

func (d *Driver) residualProcessKind() runtimecatalog.ResidualProcessKind {
	if d.profile.ResidualProcess == runtimecatalog.ResidualProcessNone {
		// Standalone Driver callers may only supply the engine configuration.
		return runtimecatalog.ResidualProcessFirecracker
	}
	return d.profile.ResidualProcess
}

// ensureResidualProcessAbsent asks the node janitor to terminate any
// firecracker VMM of this Sandbox that survived the driver's own teardown
// (identified by --id <sandboxID>). Best-effort: the driver already stopped
// the VM, so a cleanup failure is logged, not fatal.
func (d *Driver) ensureResidualProcessAbsent(ctx context.Context, sandboxID string) {
	d.mu.RLock()
	client := d.nodeCleanup
	d.mu.RUnlock()
	if client == nil {
		return
	}
	if err := client.EnsureRuntimeProcessesAbsent(ctx, d.residualProcessKind(), truncatedSandboxID(sandboxID)); err != nil {
		klog.V(2).InfoS("firecracker residual process cleanup skipped", "sandboxID", sandboxID, "err", err)
	}
}

// ProbeCapabilities reports host dependencies (KVM, tap device, binary,
// kernel) and the runtime-agent health when one is configured. The profile
// gate keeps the runtime fail-closed until the KVM E2E suite passes.
func (d *Driver) ProbeCapabilities(ctx context.Context) CapabilityReport {
	d.mu.RLock()
	profile := d.profile
	config := d.config
	stat := d.stat
	d.mu.RUnlock()

	report := CapabilityReport{Runtime: profile.Name, ProfileHash: profile.ProfileHash, State: runtimecatalog.CapabilityReady}
	if profile.Capabilities.DefaultState == runtimecatalog.CapabilityUnsupported {
		report.State = runtimecatalog.CapabilityUnsupported
		report.Reason = profile.Capabilities.Reason
		report.Message = "firecracker runtime profile is registered but its production capability gate is not enabled"
		return report
	}
	checks := []struct {
		path   string
		reason string
	}{
		{"/dev/kvm", "KVMUnavailable"},
		{"/dev/net/tun", "TapDeviceUnavailable"},
		{config.BinaryPath, "RuntimeBinaryUnavailable"},
	}
	// Probe only standalone operator-pinned kernel paths; a managed subdir
	// under VMMDir (e.g. {vmmDir}/kernels) is optional for Full restores and
	// checked on rootfs-only cold boots so rolling upgrades do not degrade nodes.
	if config.KernelPath != "" && !isPathWithinDir(config.KernelPath, config.VMMDir) {
		checks = append(checks, struct {
			path   string
			reason string
		}{config.KernelPath, "RuntimeKernelUnavailable"})
	}
	if config.JailerPath != "" {
		checks = append(checks, struct {
			path   string
			reason string
		}{config.JailerPath, "RuntimeJailerUnavailable"})
	}
	for _, check := range checks {
		if _, err := stat(check.path); err != nil {
			report.Missing = append(report.Missing, check.path)
			if report.Reason == "" {
				report.Reason = check.reason
			}
		}
	}
	if len(report.Missing) > 0 {
		report.State = runtimecatalog.CapabilityDegraded
		report.Message = fmt.Sprintf("firecracker runtime dependencies are unavailable: %v", report.Missing)
		return report
	}
	agent, err := d.agentClientOrNil()
	if err != nil {
		report.State = runtimecatalog.CapabilityDegraded
		report.Reason = "AgentUnavailable"
		report.Message = fmt.Sprintf("firecracker runtime-agent client error: %v", err)
		return report
	}
	if agent != nil {
		healthCtx, cancel := context.WithTimeout(ctx, agentHealthTimeout)
		defer cancel()
		if err := agent.Health(healthCtx); err != nil {
			report.State = runtimecatalog.CapabilityDegraded
			report.Reason = "AgentUnavailable"
			report.Message = err.Error()
			return report
		}
	}
	if os.Getenv("FAST_SANDBOX_OCI_ENABLED") == ociEnabled {
		healthCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if err := hostready.CheckOCI(healthCtx); err != nil {
			report.State = runtimecatalog.CapabilityDegraded
			report.Reason = "OCIRuntimeUnavailable"
			report.Message = err.Error()
			return report
		}
	}
	report.Reason = "RuntimeDriverReady"
	report.Message = "firecracker runtime host dependencies are ready"
	return report
}

func startStage(ctx context.Context, name string) (context.Context, func(error)) {
	stageContext, span := observability.Start(ctx, "fastlet.firecracker."+name)
	return stageContext, func(err error) { observability.End(span, err) }
}

// EnsureSandbox starts one Firecracker microVM restored from the golden
// snapshot set (an instance checkpoint when the request carries a resume
// reference). The call is idempotent and emits an OTel span tree correlated
// by the Sandbox identity.
func (d *Driver) EnsureSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*SandboxMetadata, error) {
	return d.coordinator().EnsureSandbox(ctx, runtimecontract.SpecFromInput(input))
}

// InspectSandbox returns the metadata of a managed microVM. An unreachable
// VM is reported with Phase Stopped instead of an error so Fastlet can
// reconcile the real state.
func (d *Driver) InspectSandbox(ctx context.Context, sandboxID string) (*SandboxMetadata, error) {
	ctx = observability.WithIdentity(ctx, observability.Identity{SandboxUID: sandboxID})
	state, err := (instanceStore{driver: d}).Current(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	return d.coordinator().InspectSandbox(ctx, state.Config.Identity.InstanceRef())
}

// DeleteSandbox stops the microVM, releases its network slot, and removes the
// Sandbox state. The call is idempotent.
func (d *Driver) DeleteSandbox(ctx context.Context, sandboxID string) error {
	return d.deleteSandbox(ctx, sandboxID, false, nil)
}

// RecordTerminalFailure commits the complete failed identity before any
// physical resource is reclaimed. A Fastlet crash after this point can resume
// cleanup without making the old identity look absent.
func (d *Driver) RecordTerminalFailure(ctx context.Context, identity fastletapi.SandboxIdentity, message string) error {
	return d.coordinator().RecordTerminalFailure(ctx, identity, message)
}

func (d *Driver) CleanupTerminalFailure(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	return d.coordinator().CleanupTerminalFailure(ctx, identity)
}

func (d *Driver) deleteSandbox(ctx context.Context, sandboxID string, retain bool, identity *fastletapi.SandboxIdentity) error {
	if identity == nil {
		state, err := (instanceStore{driver: d}).Current(ctx, sandboxID)
		if errors.Is(err, ErrSandboxNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		identity = &state.Config.Identity
	}
	if retain {
		return d.coordinator().CleanupTerminalFailure(ctx, *identity)
	}
	return d.coordinator().DeleteSandbox(ctx, identity.InstanceRef())
}

// ListManagedSandboxes returns the Sandboxes managed by this Fastlet in the
// configured namespace.
func (d *Driver) ListManagedSandboxes(ctx context.Context) ([]*SandboxMetadata, error) {
	records, err := (instanceStore{driver: d}).List(ctx)
	if err != nil {
		return nil, err
	}
	result := make([]*SandboxMetadata, 0, len(records))
	for _, state := range records {
		result = append(result, existingMetadata(state))
	}
	return result, nil
}

func (d *Driver) RecoverRuntimeResources(ctx context.Context, _ []*SandboxMetadata, retireOwner runtimecontract.RetireActionBindings) error {
	records, err := (instanceStore{driver: d}).List(ctx)
	if err != nil {
		return err
	}
	return d.coordinator().RecoverInstances(ctx, records, retireOwner)
}

// reclaimOrphanedSnapshotStaging removes snapshot staging directories left
// behind by this Fastlet process before restart (releasing active pack
// resources first and dropping any .cache-pins hardlinks into oci/blobs and
// oci/manifest-cache). When podUID is set, only this Pod's private
// snapshots/<podUID>/ subtree is swept so a replacement Pod never disturbs
// another Pod's staging (which Janitor owns).
func (d *Driver) reclaimOrphanedSnapshotStaging(ctx context.Context, stateRoot, podUID string) {
	stagingRoot := filepath.Join(stateRoot, snapshotStagingDir)
	if podUID != "" {
		stagingRoot = filepath.Join(stagingRoot, podUID)
	}
	entries, err := os.ReadDir(stagingRoot)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			klog.ErrorS(err, "read snapshot staging root for orphaned staging cleanup failed", "stagingRoot", stagingRoot)
		}
		return
	}
	protected, err := d.protectedCaptureStaging(ctx)
	if err != nil {
		klog.ErrorS(err, "cannot verify capture staging ownership", "stagingRoot", stagingRoot)
		return
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		staging := filepath.Join(stagingRoot, entry.Name())
		if _, preserve := protected[staging]; preserve {
			continue
		}
		if cleanupErr := d.cleanupSnapshotStaging(ctx, staging); cleanupErr != nil {
			klog.ErrorS(cleanupErr, "reclaim orphaned snapshot staging failed", "staging", staging)
		}
	}
}

// A capture that recovery put on hold still owns its staging directory.
func (d *Driver) protectedCaptureStaging(ctx context.Context) (map[string]struct{}, error) {
	records, err := (instanceStore{driver: d}).List(ctx)
	if err != nil {
		return nil, err
	}
	protected := make(map[string]struct{})
	for _, state := range records {
		if fence := state.CaptureFence; fence != nil {
			operation := fence.OperationID
			protected[snapshotStagingPath(d.config.StateRoot, d.podUID, operation, true)] = struct{}{}
			protected[snapshotStagingPath(d.config.StateRoot, d.podUID, operation, false)] = struct{}{}
		}
		journal, err := (captureRecovery{driver: d}).journal(state)
		if errors.Is(err, errNoCaptureJournal) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if journal.record.Phase != captureRecovered && journal.record.Phase != captureAborted {
			protected[filepath.Clean(journal.record.Staging)] = struct{}{}
		}
	}
	return protected, nil
}

const interruptedStartExitTimeout = 2 * time.Second

func (d *Driver) stopInterruptedStart(ctx context.Context, state *SandboxState, runtimeCgroups *podcgroup.RuntimeManager) error {
	sandboxUID := state.Config.Identity.SandboxUID
	d.mu.RLock()
	podUID := d.podUID
	d.mu.RUnlock()
	if podUID == "" || state.Config.Identity.FastletPodUID != podUID {
		return fmt.Errorf("cannot attribute interrupted Firecracker start for sandbox %s to the current Fastlet Pod", sandboxUID)
	}
	pids, exists, err := runtimeCgroups.SandboxProcesses(sandboxUID)
	if err != nil {
		return fmt.Errorf("inspect interrupted Firecracker start cgroup for sandbox %s: %w", sandboxUID, err)
	}
	if exists {
		if state.PID > 0 && len(pids) > 0 && !slices.Contains(pids, state.PID) {
			return fmt.Errorf("recorded VMM PID %d is not in the interrupted Sandbox cgroup", state.PID)
		}
		d.mu.RLock()
		killProcess := d.killProcess
		d.mu.RUnlock()
		for _, pid := range pids {
			if killProcess == nil {
				return fmt.Errorf("terminate interrupted Firecracker start for sandbox %s: process killer is unavailable", sandboxUID)
			}
			if err := killProcess(pid); err != nil {
				return fmt.Errorf("terminate interrupted Firecracker PID %d for sandbox %s: %w", pid, sandboxUID, err)
			}
		}
	}
	deadline := time.Now().Add(interruptedStartExitTimeout)
	for {
		if err := runtimeCgroups.ConfirmAbsent(sandboxUID); err == nil {
			break
		} else if time.Now().After(deadline) {
			return fmt.Errorf("confirm interrupted Firecracker start exited for sandbox %s (PID %d, Fastlet Pod %s, phase %s): %w",
				sandboxUID, state.PID, state.Config.Identity.FastletPodUID, state.Phase, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
	return nil
}

// resumePausedVM resumes a live but paused microVM (snapshot-dump crash
// recovery). The VM state is polled first: resuming a Running VM is a
// Firecracker API error, so only a confirmed Paused state is resumed.
func (d *Driver) resumePausedVM(ctx context.Context, state *SandboxState) error {
	if state == nil || state.APIAddress == "" {
		return ErrInvalidConfig
	}
	client := d.newClient(state.APIAddress)
	defer client.Close()
	vmState, err := client.VMState(ctx)
	if err != nil {
		return err
	}
	switch vmState {
	case vmRunning:
		return nil
	case vmPaused:
	default:
		return fmt.Errorf("cannot resume VMM in state %q", vmState)
	}
	if _, err := resumeVM(ctx, client, d.bootTimeoutOrDefault()); err != nil {
		return err
	}
	klog.InfoS("resumed paused microVM after crash recovery", "sandboxID", state.Config.Identity.SandboxUID)
	// The paused VM froze its clock at the pause instant; the backend-aware
	// manifest lookup keeps OCI paused instances calibratable too.
	if manifest, ok, manifestErr := resumeSourceManifest(d.config.StateRoot, d.ociRoot(), state); manifestErr != nil {
		klog.V(2).InfoS("guest clock sync skipped; source manifest unreadable",
			"sandboxID", state.Config.Identity.SandboxUID, "err", manifestErr)
	} else if ok {
		d.syncGuestClock(ctx, state, manifest, client)
	}
	return nil
}

// bootTimeoutOrDefault returns the configured boot (resume) poll timeout.
func (d *Driver) bootTimeoutOrDefault() int32 {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.config.BootTimeoutSeconds > 0 {
		return d.config.BootTimeoutSeconds
	}
	return 60
}

// GetAccessDescriptor returns the pod-side DirectIP descriptor of the Sandbox.
func (d *Driver) GetAccessDescriptor(sandboxID string) (dataplane.AccessDescriptor, error) {
	if err := checkSandboxCaptureFence(d.config.StateRoot, sandboxID); err != nil {
		return dataplane.AccessDescriptor{}, err
	}
	directory, err := sandboxDir(d.config.StateRoot, sandboxID)
	if err != nil {
		return dataplane.AccessDescriptor{}, err
	}
	if state, err := loadState(directory); err == nil {
		if err := d.coordinator().CheckCaptureFence(context.Background(), state); err != nil {
			return dataplane.AccessDescriptor{}, err
		}
		if state.BootRecoveryError != "" {
			return dataplane.AccessDescriptor{}, fmt.Errorf("rootfs boot recovery pending: %s", state.BootRecoveryError)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return dataplane.AccessDescriptor{}, err
	}
	d.mu.RLock()
	manager := d.networkManager
	d.mu.RUnlock()
	if manager == nil {
		return dataplane.AccessDescriptor{}, ErrNetworkUnavailable
	}
	slot, exists := manager.Lookup(sandboxID)
	if !exists {
		return dataplane.AccessDescriptor{}, ErrSandboxNotFound
	}
	if err := slot.Access.Validate(); err != nil {
		return dataplane.AccessDescriptor{}, fmt.Errorf("%w: %w", ErrNetworkUnavailable, err)
	}
	return slot.Access, nil
}

// Close stops every managed microVM and releases driver state.
func (d *Driver) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	for sandboxID, process := range d.processes {
		_ = process.Kill()
		delete(d.processes, sandboxID)
	}
	if d.gcStop != nil {
		close(d.gcStop)
		d.gcStop = nil
	}
	d.agentClient = nil
	d.sandboxLeases = nil
	d.initialized = false
	return nil
}

// probeVM reports whether the Firecracker process and its API socket are
// alive; the PID check rejects stale records with recycled identifiers.
func (d *Driver) probeVM(ctx context.Context, state *SandboxState) (bool, error) {
	if state == nil || state.APIAddress == "" {
		return false, ErrInvalidConfig
	}
	d.mu.RLock()
	probeProcess := d.probeProcess
	d.mu.RUnlock()
	if state.PID > 0 {
		if err := probeProcess(state.PID); err != nil {
			klog.V(2).InfoS("Firecracker process probe failed",
				"sandboxID", state.Config.Identity.SandboxUID, "PID", state.PID,
				"fastletPodUID", state.Config.Identity.FastletPodUID, "phase", state.Phase, "err", err)
			return false, nil
		}
	}
	client := d.newClient(state.APIAddress)
	defer client.Close()
	if _, err := client.Version(ctx); err != nil {
		klog.V(2).InfoS("Firecracker API probe failed",
			"sandboxID", state.Config.Identity.SandboxUID, "PID", state.PID,
			"fastletPodUID", state.Config.Identity.FastletPodUID, "phase", state.Phase,
			"apiAddress", state.APIAddress, "err", err)
		return false, nil
	}
	return true, nil
}

// firecrackerSocketWaitTimeout bounds the time between process launch and API
// socket readiness.
const firecrackerSocketWaitTimeout = 5 * time.Second

// launchVM starts the Firecracker process for the Sandbox. In jailer mode
// the jailer (--netns <slot netns> --chroot-base-dir) launches firecracker
// inside the per-clone network namespace and its chroot.
func (d *Driver) launchVM(ctx context.Context, plan launchConfig, slot *fastletnetwork.Slot) (Process, error) {
	d.mu.RLock()
	config := d.config
	launcher := d.launcher
	d.mu.RUnlock()
	if slot != nil {
		plan.NetNSPath = slot.NetNSPath
	}
	if config.JailerPath != "" && slot != nil {
		if plan.JailerPath == "" {
			plan.JailerPath = config.JailerPath
		}
		plan.ChrootBase = filepath.Join(config.StateRoot, jailerChrootBaseDir)
		plan.NetNSPath = slot.NetNSPath
		// The jailer chroot fixes the working directory to the jail root;
		// the relative rootfs.img path baked in the vmstate resolves there.
		plan.WorkingDir = ""
	}
	return launch(ctx, launcher, plan)
}

// prepareNativeRestore links the storage provider's disk into the jail. The
// disk and the jail path must refer to the same inode.
func (d *Driver) prepareNativeRestore(sandboxID, stateDir, disk string, state restoreFiles) (string, string, error) {
	if d.config.JailerPath == "" {
		return "", filepath.Join(stateDir, "api.sock"), nil
	}
	id := truncatedSandboxID(sandboxID)
	jail := jailerRoot(filepath.Join(d.config.StateRoot, jailerChrootBaseDir), filepath.Base(d.config.BinaryPath), id)
	if err := prepareJailRoot(jail, disk, state.state, state.memory); err != nil {
		return "", "", err
	}
	d.prepareSnapshotSpill(jail)
	return jail, filepath.Join(jail, "api.sock"), nil
}

// removeJailRoot removes the jail directory of a Sandbox. The VMM must be
// stopped (kill) before the chroot and its snapshot links are deleted.
func (d *Driver) removeJailRoot(sandboxID string) error {
	if d.config.JailerPath == "" {
		return nil
	}
	root := jailerRoot(filepath.Join(d.config.StateRoot, jailerChrootBaseDir), filepath.Base(d.config.BinaryPath), truncatedSandboxID(sandboxID))
	// A failed detach must prevent RemoveAll from descending into the shared
	// spill area or a mounted device still owned by this attempt.
	for _, target := range []string{
		filepath.Join(root, jailerSpillDirName), jailedKVMDevicePath(root),
		filepath.Join(root, rootfsDeviceName), filepath.Join(root, rootfsImageName),
		filepath.Join(root, "rootfs-kernel"), filepath.Join(root, jailerChrootSnapshotsDir, vmstateSnapshotName),
		filepath.Join(root, jailerChrootSnapshotsDir, memorySnapshotName),
	} {
		if err := unmountPath(target); err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.EINVAL) {
			return fmt.Errorf("detach Firecracker jail mount %s: %w", target, err)
		}
	}
	return os.RemoveAll(filepath.Dir(root))
}

const (
	// socketPollInitialInterval and socketPollMaxInterval bound the exponential
	// backoff while waiting for Firecracker to bind its API Unix socket.
	socketPollInitialInterval = 2 * time.Millisecond
	socketPollMaxInterval     = 20 * time.Millisecond
	bootPollInitialInterval   = 5 * time.Millisecond
)

// waitForAPISocket polls until the Firecracker API Unix socket exists, starting
// at 2 ms and backing off exponentially to 20 ms so fast VMM startups do not
// wait a full coarse poll interval.
func waitForAPISocket(ctx context.Context, socketPath string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	interval := socketPollInitialInterval
	for {
		if _, err := os.Stat(socketPath); err == nil {
			return nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return fmt.Errorf("socket %s not ready within %s", socketPath, timeout)
		}
		wait := min(interval, remaining)
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		interval = min(interval*2, socketPollMaxInterval)
	}
}

// readProcessLog returns the tail of the firecracker process log, or an empty
// string when no log is available.
func readProcessLog(stateDir string) string {
	payload, err := os.ReadFile(filepath.Join(stateDir, processLogName))
	if err != nil {
		return ""
	}
	tail := payload
	if len(tail) > 4096 {
		tail = tail[len(tail)-4096:]
	}
	return "\nfirecracker process log:\n" + string(tail)
}

// resumeVM resumes a microVM restored from a snapshot and waits until it is
// Running. v1.16 does not allow InstanceStart after snapshot/load ("the
// requested operation is not supported after starting the microVM"); the
// restore leaves the VM Paused and PATCH /vm {"state":"Resumed"} resumes it.
func resumeVM(ctx context.Context, client *Client, timeoutSeconds int32) (int, error) {
	if err := client.Resume(ctx); err != nil {
		return 0, fmt.Errorf("resume Firecracker instance: %w", err)
	}
	return waitVMRunning(ctx, client, timeoutSeconds)
}

// waitVMRunning polls the VM state until it reports Running, backing off
// exponentially from 5 ms to bootPollInterval.
func waitVMRunning(ctx context.Context, client *Client, timeoutSeconds int32) (int, error) {
	deadline := time.Now().Add(time.Duration(timeoutSeconds) * time.Second)
	polls := 0
	interval := bootPollInitialInterval
	for {
		state, err := client.VMState(ctx)
		if err != nil {
			return polls, fmt.Errorf("query Firecracker VM state: %w", err)
		}
		polls++
		if state == vmRunning {
			return polls, nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return polls, fmt.Errorf("%w: Firecracker VM did not reach Running within %ds (state %q)", ErrRuntimeNotInitialized, timeoutSeconds, state)
		}
		timer := time.NewTimer(min(interval, remaining))
		select {
		case <-ctx.Done():
			timer.Stop()
			return polls, ctx.Err()
		case <-timer.C:
		}
		interval = min(interval*2, bootPollInterval)
	}
}

// bootCompatibility records the host provenance of a RootfsOnly cold boot
// using cached host CPU/kernel identity and the already-resolved VMM version,
// avoiding repeated /proc reads and `firecracker --version` subprocesses.
func (d *Driver) bootCompatibility(selectedVMM *firecrackervmm.Selection) artifacts.SnapshotCompatibility {
	d.hostIdentityOnce.Do(func() {
		d.hostCPU = artifacts.HostCPUIdentity()
		d.hostKernel = artifacts.HostKernelRelease()
	})
	return artifacts.SnapshotCompatibility{
		CPUArch:            artifacts.HostCPUArch(),
		Vendor:             d.hostCPU.Vendor,
		CPUFamily:          d.hostCPU.Family,
		CPUModel:           d.hostCPU.Model,
		CPUStepping:        d.hostCPU.Stepping,
		CPUModelName:       d.hostCPU.ModelName,
		CPUTemplate:        artifacts.CPUTemplateNone,
		FirecrackerVersion: d.selectionVersion(selectedVMM),
		HostKernel:         d.hostKernel,
	}
}

// resolveMachineConfig maps the Sandbox resource profile to Firecracker
// machine configuration, falling back to runtime defaults.
func resolveMachineConfig(spec fastletapi.SandboxRuntimeLimits, config runtimecatalog.FirecrackerConfig) (MachineConfigRequest, error) {
	request := MachineConfigRequest{VCPUs: int(config.DefaultVCPUs), MemSizeMiB: defaultMemoryMiB(config.DefaultMemory)}
	if spec.CPU != "" {
		quantity, err := resource.ParseQuantity(spec.CPU)
		if err != nil {
			return MachineConfigRequest{}, fmt.Errorf("%w: invalid CPU %q", ErrInvalidConfig, spec.CPU)
		}
		millis := quantity.MilliValue()
		request.VCPUs = int(math.Ceil(float64(millis) / 1000.0))
		if request.VCPUs < 1 {
			return MachineConfigRequest{}, fmt.Errorf("%w: CPU %q yields no vCPU", ErrInvalidConfig, spec.CPU)
		}
	}
	if spec.Memory != "" {
		quantity, err := resource.ParseQuantity(spec.Memory)
		if err != nil {
			return MachineConfigRequest{}, fmt.Errorf("%w: invalid memory %q", ErrInvalidConfig, spec.Memory)
		}
		request.MemSizeMiB = int(math.Ceil(float64(quantity.Value()) / (1024.0 * 1024.0)))
		if request.MemSizeMiB < 1 {
			return MachineConfigRequest{}, fmt.Errorf("%w: memory %q yields no MiB", ErrInvalidConfig, spec.Memory)
		}
	}
	return request, nil
}

func defaultMemoryMiB(memory string) int {
	quantity, err := resource.ParseQuantity(memory)
	if err != nil {
		return 512
	}
	mib := int(math.Ceil(float64(quantity.Value()) / (1024.0 * 1024.0)))
	if mib < 1 {
		return 512
	}
	return mib
}

func existingMetadata(state *SandboxState) *SandboxMetadata {
	result := state.Lifecycle().Sandbox()
	result.PID = state.PID
	return result
}

func (d *Driver) rememberProcess(sandboxID string, process Process) {
	d.mu.Lock()
	d.processes[sandboxID] = process
	d.mu.Unlock()
}

func recoverRuntimeCgroup(manager *podcgroup.RuntimeManager, config *fastletapi.RuntimeSandboxConfig, pid int) error {
	if manager == nil {
		return nil
	}
	path, err := directvm.EnsureCgroup(manager, config)
	if err != nil {
		return err
	}
	pids, err := os.ReadFile(filepath.Join(path, "cgroup.procs"))
	if err != nil {
		return err
	}
	if pid <= 0 || !strings.Contains("\n"+string(pids)+"\n", fmt.Sprintf("\n%d\n", pid)) {
		return fmt.Errorf("expected Firecracker PID %d in Sandbox cgroup %q", pid, path)
	}
	return nil
}

func killPID(pid int) error {
	if pid <= 0 {
		return nil
	}
	process, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	return process.Kill()
}

// pidAlive probes process existence with signal 0.
func pidAlive(pid int) error {
	if pid <= 0 {
		return errors.New("invalid pid")
	}
	process, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	return process.Signal(syscall.Signal(0))
}

// prepareSnapshotSpill binds the spill area before the jailer clones its mount namespace.
func (d *Driver) prepareSnapshotSpill(jailRoot string) {
	if spillRoot := d.snapshotSpillRoot(); spillRoot != "" {
		spillMount := filepath.Join(jailRoot, jailerSpillDirName)
		// The bind target must exist before MS_BIND (the jail root only
		// carries snapshots/ from prepareJailRoot).
		if err := os.MkdirAll(spillRoot, 0o750); err != nil {
			klog.InfoS("prepare snapshot spill root failed; spilling disabled", "spillRoot", spillRoot, "err", err)
		} else if err := os.MkdirAll(spillMount, 0o750); err != nil {
			klog.InfoS("create the jail spill mount point failed; spilling disabled", "err", err)
		} else if err := bindMount(spillRoot, spillMount); err != nil {
			klog.InfoS("bind the snapshot spill root into the jail root failed; spilling disabled", "err", err)
		}
	}
}

// stopOwnedVM proves exit before the coordinator releases any resources.
func (d *Driver) stopOwnedVM(ctx context.Context, state *SandboxState, cgroups *podcgroup.RuntimeManager) error {
	id := state.Config.Identity.SandboxUID
	if state.Phase == PhaseFailed && state.BootRecoveryError == "" && cgroups != nil {
		if err := cgroups.ConfirmAbsent(id); err != nil {
			return fmt.Errorf("confirm terminal Firecracker sandbox %s exited: %w", id, err)
		}
	}
	d.mu.RLock()
	process := d.processes[id]
	d.mu.RUnlock()
	if process != nil {
		if state.PID > 0 && process.PID() != state.PID {
			return fmt.Errorf("%w: tracked Firecracker process for %s", runtimecontract.ErrSandboxIdentityMismatch, id)
		}
		if err := process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			return err
		}
		done := make(chan struct{})
		go func() { _ = process.Wait(); close(done) }()
		select {
		case <-done:
			d.mu.Lock()
			delete(d.processes, id)
			d.mu.Unlock()
		case <-time.After(interruptedStartExitTimeout):
			return fmt.Errorf("confirm Firecracker process exit for %s: %w", id, context.DeadlineExceeded)
		case <-ctx.Done():
			return ctx.Err()
		}
		if cgroups != nil {
			return cgroups.ConfirmAbsent(id)
		}
		return nil
	}
	if cgroups != nil {
		if cgroups.ConfirmAbsent(id) == nil {
			return nil
		}
		return d.stopInterruptedStart(ctx, state, cgroups)
	}
	if (state.PID == 0 && state.APIAddress == "" && state.BootRecoveryError == "") || d.recordedVMMExited(state) {
		return nil
	}
	if state.PID <= 0 {
		return unattributedBootError(state)
	}
	probe, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := stopVerifiedSocketPeer(probe, state.APIAddress, state.PID); err != nil && !d.recordedVMMExited(state) {
		return fmt.Errorf("confirm owned VMM %s exited: %w", id, err)
	}
	return nil
}

func unattributedBootError(state *SandboxState) error {
	id := state.Config.Identity
	return fmt.Errorf("sandbox %s has no recorded VMM PID or runtime cgroup manager; retain its resources until all runtime processes of Fastlet Pod UID %s are confirmed gone", id.SandboxUID, id.FastletPodUID)
}

// An API error does not prove the process is gone.
func (d *Driver) recordedVMMExited(state *SandboxState) bool {
	if state.PID <= 0 {
		return false
	}
	d.mu.RLock()
	probe := d.probeProcess
	d.mu.RUnlock()
	err := probe(state.PID)
	return errors.Is(err, syscall.ESRCH) || errors.Is(err, os.ErrProcessDone) || errors.Is(err, os.ErrNotExist)
}
