package firecracker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/klog/v2"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	dataplane "fast-sandbox/internal/dataplane/contract"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	"fast-sandbox/internal/firecrackervmm"
	infracontract "fast-sandbox/internal/infra/contract"
	"fast-sandbox/internal/nodecleanup"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/ocitemplate"
	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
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
	mu             sync.RWMutex
	profile        runtimecatalog.RuntimeProfile
	config         runtimecatalog.FirecrackerConfig
	namespace      string
	podUID         string
	initialized    bool
	runner         fastletnetwork.CommandRunner
	localStorage   *LocalFileStorage
	infraDeliverer *GuestInfraDeliverer
	launcher       ProcessRunner
	// alignJailKVM rebinds the jailed /dev/kvm inode to the host device
	// numbers before the first restore API call (jailer mode only; see
	// kvm_device.go; tests stub it).
	alignJailKVM   func(hostPath, jailPath string) error
	newClient      func(socketPath string) *Client
	stat           func(string) (os.FileInfo, error)
	killProcess    func(pid int) error
	probeProcess   func(pid int) error
	waitSocket     func(ctx context.Context, socketPath string, timeout time.Duration) error
	checkStorage   func(context.Context, string) error
	networkManager *fastletnetwork.Manager
	runtimeCgroups *podcgroup.RuntimeManager
	infraMgr       *fastletinfra.Manager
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
	// publishingMu guards concurrent OCI pre-publish pin accounting and recovery state.
	publishingMu              sync.Mutex
	publishingTasks           int
	publishingPinnedBytes     int64
	maxPublishingTasks        int
	maxPublishingPinBytes     int64
	retainedPins              map[string]retainedPublishingPin
	postPublishPinTTL         time.Duration
	protectedStaging          map[string]struct{}
	deferStagingOrphanCleanup bool
	recoveredPublishes        map[string]*recoveredOCIPublish
	// ociPushRetryInitial, ociPushRetryMax, and ociPublishMaxDuration tune
	// checkpoint upload retries while locally pinned; zero values select defaults.
	ociPushRetryInitial   time.Duration
	ociPushRetryMax       time.Duration
	ociPublishMaxDuration time.Duration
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
		profile: profile, config: *profile.Firecracker,
		runner: fastletnetwork.ExecRunner{}, localStorage: NewLocalFileStorage(), launcher: ExecProcessRunner{},
		newClient: NewClient, stat: os.Stat, killProcess: killPID, probeProcess: pidAlive,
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

// SandboxRuntimeExited verifies an empty kernel cgroup before the Fastlet
// releases a stopped VM. A failed API-socket probe alone is insufficient.
func (d *Driver) SandboxRuntimeExited(id string) bool {
	d.mu.RLock()
	m := d.runtimeCgroups
	d.mu.RUnlock()
	return m != nil && m.Empty(id)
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

// RuntimeResourceAvailable implements runtimecontract.ResourceAdmission:
// admission is gated on a clean network slot. Released slots are replaced by
// Replenish asynchronously (netns + rules take ~15 ms), so burst creates
// during that window are rejected BEFORE side effects (the control plane
// retries) instead of failing mid-EnsureSandbox with ErrNoCleanSlot.
func (d *Driver) RuntimeResourceAvailable() bool {
	d.mu.RLock()
	manager := d.networkManager
	d.mu.RUnlock()
	return manager != nil && manager.Snapshot().Clean > 0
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
	if err := client.EnsureRuntimeProcessesAbsent(ctx, runtimecatalog.ResidualProcessFirecracker, truncatedSandboxID(sandboxID)); err != nil {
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
	return probeFirecrackerCapabilities(ctx, profile, config, stat, d.agentClientOrNil)
}

func probeFirecrackerCapabilities(
	ctx context.Context,
	profile runtimecatalog.RuntimeProfile,
	config runtimecatalog.FirecrackerConfig,
	stat func(string) (os.FileInfo, error),
	agentClientFn func() (AgentClient, error),
) CapabilityReport {
	if stat == nil {
		stat = os.Stat
	}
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
	if agentClientFn != nil {
		agent, err := agentClientFn()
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
func (d *Driver) EnsureSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (_ *SandboxMetadata, resultErr error) { //nolint:gocognit,gocyclo,maintidx,funlen // pre-existing create/resume state machine; refactor tracked separately
	if input == nil {
		return nil, fmt.Errorf("%w: Firecracker Sandbox input is required", ErrInvalidConfig)
	}
	config := &input.Sandbox
	identity := config.Identity
	spec := config.Desired
	if identity.SandboxUID == "" || identity.FastletPodUID == "" ||
		identity.InstanceGeneration <= 0 || identity.RuntimeInstanceID == "" || identity.AssignmentAttempt <= 0 {
		return nil, fmt.Errorf("%w: complete Firecracker Sandbox identity is required", ErrInvalidConfig)
	}
	ctx = observability.WithIdentity(ctx, observability.Identity{
		RequestID: input.RequestID, Namespace: identity.Namespace, SandboxName: identity.Name,
		SandboxUID: identity.SandboxUID, FastletPodUID: identity.FastletPodUID,
		InstanceGeneration: identity.InstanceGeneration, AssignmentAttempt: identity.AssignmentAttempt,
	})
	infraPrepared := false
	defer func() {
		if resultErr != nil && infraPrepared && d.infraMgr != nil {
			if removeErr := d.infraMgr.RemoveInstance(config); removeErr != nil {
				klog.V(2).InfoS("infra instance removal on failed create leaked resources", "sandboxID", config.Identity.SandboxUID, "err", removeErr)
			}
		}
	}()

	// A resume restores from an instance-private checkpoint; a fresh boot
	// restores from the golden image set. Both address the same local cache
	// layout through restoreReference, so every resolve/validate/prepare
	// path below is shared between the two.
	restoreRef, err := restoreReference(spec)
	if err != nil {
		return nil, err
	}
	if err := validateOCISupport(restoreRef); err != nil {
		return nil, err
	}

	d.mu.RLock()
	stateRoot := d.config.StateRoot
	manager := d.networkManager
	runtimeCgroups := d.runtimeCgroups
	d.mu.RUnlock()
	// The cgroup identifies the VMM if Fastlet exits before persisting its PID.
	if spec.RootfsBootDigest != "" && runtimeCgroups == nil {
		return nil, fmt.Errorf("%w: RootfsOnly resource overrides require a runtime cgroup manager", ErrInvalidConfig)
	}
	if manager == nil {
		return nil, fmt.Errorf("%w: firecracker requires the Fastlet network manager", ErrNetworkUnavailable)
	}

	// Image readiness: a create whose image is not yet cached never blocks
	// on the node-side pull. Fastlet routes cold creates through the
	// driver's asynchronous delivery (DeliverImage): the artifact set is
	// pulled in the background and the Sandbox is booted once the commit
	// point appears in the local cache. The check covers the COMPLETE
	// restore set (rootfs + vmstate + memory) and runs BEFORE the network
	// slot is acquired: a partially delivered cache reports
	// ErrImageNotReady here instead of burning a slot on the restore-path
	// checks below, so a parked boot worker polling during the delivery
	// window cannot exhaust the slot pool. Local mode (no agent socket)
	// keeps the pre-warmed behavior: a still-missing image reports
	// ErrImageNotReady and the create fails exactly as before.
	if err := verifyRestorableImage(stateRoot, restoreRef); err != nil {
		return nil, err
	}

	releaseLifecycle, err := d.lockSandboxEnsure(ctx, stateRoot, identity.SandboxUID)
	if err != nil {
		return nil, err
	}
	defer releaseLifecycle()
	directory, err := ensureSandboxDir(stateRoot, identity.SandboxUID)
	if err != nil {
		return nil, err
	}

	if existing, err := loadState(directory); err == nil {
		if existing.BootRecoveryError != "" {
			return nil, fmt.Errorf("rootfs boot recovery pending: %s", existing.BootRecoveryError)
		}
		alive, probeErr := d.probeVM(observability.WithoutTracing(ctx), existing)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if probeErr == nil && alive {
			if runtimecontract.SameRuntimeIdentity(existing.Config.Identity, identity) {
				if config.Desired.RootfsBootDigest != existing.Config.Desired.RootfsBootDigest {
					return nil, fmt.Errorf("%w: pinned rootfs digest differs for existing Sandbox", ErrInvalidConfig)
				}
				if err := validateExistingRuntimeProfile(existingMetadata(existing), config); err != nil {
					return nil, err
				}
				if err := d.verifyExistingBoot(ctx, existing); err != nil {
					return nil, err
				}
				if err := recoverRuntimeCgroup(runtimeCgroups, config, existing.PID); err != nil {
					return nil, err
				}
				if err := d.finishVerifiedRootfsAdoption(ctx, directory, existing); err != nil {
					return nil, err
				}
				return existingMetadata(existing), nil
			}
			klog.InfoS("replacing stale Firecracker runtime owned by a previous Sandbox instance",
				"sandbox", identity.SandboxUID,
				"existingRuntimeInstanceID", existing.Config.Identity.RuntimeInstanceID,
				"requestedRuntimeInstanceID", identity.RuntimeInstanceID,
				"existingAssignmentAttempt", existing.Config.Identity.AssignmentAttempt,
				"requestedAssignmentAttempt", identity.AssignmentAttempt)
		}
		if err := d.cleanupStale(ctx, directory, existing); err != nil {
			return nil, err
		}
		// The stale state directory was removed; recreate it for the fresh boot.
		directory, err = ensureSandboxDir(stateRoot, identity.SandboxUID)
		if err != nil {
			return nil, err
		}
	}

	createStarted := time.Now()
	isOCI := strings.HasPrefix(restoreRef, ocitemplate.Prefix)
	rootfsDriveName := rootfsDeviceName
	if !isOCI {
		rootfsDriveName = rootfsImageName
	}
	var ociRootfs, vmstatePath, memoryPath string
	var restoreMetadata ociRestoreMetadata
	var selectedVMM *firecrackervmm.Selection
	var ociPrepareDur time.Duration
	var rootfsKernel, bootKernelSHA256 string
	ociAttached := false
	createdComplete := false
	defer func() {
		if ociAttached && !createdComplete {
			d.removeJailRoot(identity.SandboxUID)
			if releaseErr := d.releaseOCI(context.Background(), identity.SandboxUID); releaseErr != nil {
				resultErr = errors.Join(resultErr, releaseErr)
			}
		}
	}()
	if isOCI {
		// Let fsb-vm resolve/cache the OCI envelope before allocating networking.
		attachment, prepareErr := d.prepareOCIRestore(ctx, directory, restoreRef, config)
		ociAttached = prepareErr == nil
		if prepareErr != nil {
			return nil, prepareErr
		}
		ociRootfs, vmstatePath, memoryPath = attachment.rootfs, attachment.vmstate, attachment.memory
		restoreMetadata, ociPrepareDur = attachment.metadata, attachment.duration
		selectedVMM = attachment.vmm
	} else {
		payload, readErr := os.ReadFile(cachedManifestPath(stateRoot, restoreRef))
		if readErr == nil {
			if sum := config.Desired.RootfsBootDigest; sum != "" && artifacts.SHA256Of(payload) != sum {
				return nil, fmt.Errorf("%w: native rootfs manifest digest mismatch", ErrInvalidConfig)
			}
			restoreMetadata, err = artifacts.DecodeVMManifest(payload)
			if err != nil {
				return nil, err
			}
			if restoreMetadata.IsRootfsOnly() && config.Desired.Restore != nil {
				return nil, fmt.Errorf("%w: RootfsOnly cannot resume a checkpoint", ErrInvalidConfig)
			}
		} else if !os.IsNotExist(readErr) {
			return nil, readErr
		}
	}

	if sum := config.Desired.RootfsBootDigest; sum != "" {
		if !restoreMetadata.IsRootfsOnly() || config.Desired.Restore != nil {
			return nil, fmt.Errorf("%w: expected a RootfsOnly template", ErrInvalidConfig)
		}
		if isOCI && ocitemplate.ValidateDigestReference(restoreRef, sum) != nil {
			return nil, fmt.Errorf("%w: OCI rootfs digest mismatch", ErrInvalidConfig)
		}
		machine, e := resolveMachineConfig(config.Limits, d.config)
		if e != nil {
			return nil, e
		}
		restoreMetadata.Machine.VCPUCount, restoreMetadata.Machine.MemoryMiB = machine.VCPUs, int64(machine.MemSizeMiB)
	}
	if !isOCI {
		selectedVMM, err = d.selectCachedVMM(ctx, restoreRef)
		if err != nil {
			return nil, err
		}
	}
	binaryPath, jailerPath := d.config.BinaryPath, d.config.JailerPath
	if selectedVMM != nil {
		binaryPath, jailerPath = selectedVMM.BinaryPath, selectedVMM.JailerPath
	}

	owner := d.networkOwner(config)
	prepCtx, prepSpan := observability.Start(ctx, "fastlet.firecracker.runtime.prepare")
	prepEnded := false
	finishPrep := func(err error) {
		if !prepEnded {
			prepEnded = true
			observability.End(prepSpan, err)
		}
	}
	defer func() { finishPrep(resultErr) }()
	acquireStarted := time.Now()
	slot, err := manager.Acquire(prepCtx, owner)
	acquireDur := time.Since(acquireStarted)
	prepSpan.SetAttributes(attribute.Int64("fast_sandbox.network_acquire_ms", acquireDur.Milliseconds()))
	if err != nil {
		snapshot := manager.Snapshot()
		klog.ErrorS(err, "firecracker network slot acquire failed",
			"sandboxID", identity.SandboxUID,
			"generation", identity.InstanceGeneration, "attempt", identity.AssignmentAttempt,
			"capacity", snapshot.Capacity, "clean", snapshot.Clean,
			"bound", snapshot.Bound, "destroying", snapshot.Destroying)
		return nil, fmt.Errorf("%w: acquire Firecracker network slot: %w", ErrNetworkUnavailable, err)
	}
	releaseSlot := func() {
		_ = manager.Release(context.Background(), owner)
	}

	// The per-restore guest data plane: every slot netns translates its
	// slot IP to the SAME baked guest address (clone model). The address
	// comes from the cached manifest guestNetwork; the BakedGuestIP
	// convention is the fallback for hand-seeded caches. Slots are prepared
	// before the image is known, so the NAT rules are applied now.
	guestIP, guestMTU, err := resolveRestoreGuestIP(stateRoot, restoreRef, slot, restoreMetadata)
	if err != nil {
		releaseSlot()
		return nil, err
	}
	if guestMTU > 0 && guestMTU != slot.MTU {
		// The guest MTU is frozen in the snapshot while the host side (netns
		// eth0, guest tap) carries the slot MTU. A mismatch relies on
		// PMTUD for every large transfer: oversized guest frames are dropped
		// or fragmented until an ICMP needfrag recovers the path, which
		// surfaces as intermittent network IO stalls.
		klog.Warningf("baked guest MTU %d differs from slot MTU %d (sandbox %s, image %s); align the template or FAST_SANDBOX_NETWORK_MTU to avoid PMTU-dependent stalls",
			guestMTU, slot.MTU, identity.SandboxUID, restoreRef)
	}
	applyStarted := time.Now()
	applyErr := manager.ApplyGuest(prepCtx, owner, guestIP)
	prepSpan.SetAttributes(attribute.Int64("fast_sandbox.network_apply_ms", time.Since(applyStarted).Milliseconds()))
	if applyErr != nil {
		releaseSlot()
		return nil, fmt.Errorf("%w: apply Firecracker guest data plane: %w", ErrNetworkUnavailable, applyErr)
	}

	rootfsStarted := time.Now()
	if !isOCI && !restoreMetadata.IsRootfsOnly() {
		vmstatePath, memoryPath, err = resolveRestoreSnapshotFiles(stateRoot, restoreRef)
	}
	// The machine tuple of the golden snapshot is baked in the vmstate
	// (v1.16 restores it from the snapshot); the manifest values are only
	// validated here, not applied via the API (any machine-config call
	// before snapshot/load is rejected).
	if err == nil && !isOCI && config.Desired.RootfsBootDigest == "" {
		err = validateRestoreMachineConfig(config.Limits, d.config, stateRoot, restoreRef)
	}
	// Compatibility admission before any staging: a snapshot whose CPU
	// provenance or Firecracker version mismatches this node must fail with
	// a structured error, not at snapshot/load with an MSR/XSTATE fault.
	if err == nil && !isOCI {
		err = d.validateRestoreCompatibility(stateRoot, restoreRef)
	}
	var instanceRootfs, jailRoot, apiAddress string
	if err == nil {
		if restoreMetadata.IsRootfsOnly() {
			rootfsKernel, err = d.rootfsKernel(restoreMetadata)
			if err == nil {
				pinned := filepath.Join(directory, "boot-kernel")
				bootKernelSHA256, err = d.pinBootKernel(stateRoot, rootfsKernel, pinned)
				rootfsKernel = pinned
				defer os.Remove(pinned)
			}
		}
		if err == nil && restoreMetadata.IsRootfsOnly() && !isOCI {
			var source string
			source, err = resolveRootfsImage(stateRoot, restoreRef)
			if err == nil {
				ociRootfs, err = d.storage().Prepare(prepCtx, filepath.Join(directory, instanceRootfsName), source)
			}
		}
		if err == nil {
			prepareInstance := func() (string, string, string, error) {
				switch {
				case restoreMetadata.IsRootfsOnly():
					return d.prepareRootfsBootInstance(identity.SandboxUID, directory, ociRootfs, rootfsKernel, rootfsDriveName)
				case isOCI:
					return d.prepareOCIInstance(identity.SandboxUID, directory, ociRootfs, vmstatePath, memoryPath)
				default:
					return d.prepareInstance(prepCtx, stateRoot, identity.SandboxUID, restoreRef, directory, vmstatePath, memoryPath)
				}
			}
			instanceRootfs, jailRoot, apiAddress, err = prepareInstance()
		}
	}
	if err != nil {
		releaseSlot()
		if !isOCI && restoreMetadata.IsRootfsOnly() {
			d.removeJailRoot(identity.SandboxUID)
			_ = removeSandboxDir(directory)
		}
		return nil, err
	}
	// A failed Create must not leak the jail and per-sandbox state
	// directories created above: every failure between here and the
	// successful return removes them (the VMM is killed on each failure
	// path before this defer runs, which removeJailRoot requires).
	defer func() {
		if createdComplete {
			return
		}
		if jailRoot != "" {
			d.removeJailRoot(identity.SandboxUID)
		}
		_ = removeSandboxDir(directory)
		klog.InfoS("firecracker Create cleanup removed partial sandbox",
			"sandboxID", identity.SandboxUID, "jailRoot", jailRoot)
	}()
	d.touchImage(restoreRef)
	rootfsDur := time.Since(rootfsStarted) + ociPrepareDur
	rootfsMiB := float64(0)
	if info, statErr := os.Stat(instanceRootfs); statErr == nil {
		rootfsMiB = float64(info.Size()) / (1024 * 1024)
	}

	// Infra Components: prepare the instance plan and GuestCopy the artifacts
	// into the per-instance rootfs before boot.
	var infraServices []infracontract.ServiceEndpoint
	var infraDiagnostics []infracontract.ComponentDiagnostic
	infraDur := time.Duration(0)
	if d.infraMgr != nil {
		infraStarted := time.Now()
		instance, prepareErr := d.prepareInfra(prepCtx, config)
		if prepareErr == nil {
			prepareErr = d.guestInfraDeliverer().Deliver(prepCtx, instanceRootfs, instance, isOCI)
		}
		infraDur = time.Since(infraStarted)
		prepSpan.SetAttributes(attribute.Int64("fast_sandbox.infra_prepare_ms", infraDur.Milliseconds()))
		if prepareErr != nil {
			if removeErr := d.infraMgr.RemoveInstance(config); removeErr != nil {
				klog.V(2).InfoS("infra instance removal on failed prepare leaked resources", "sandboxID", identity.SandboxUID, "err", removeErr)
			}
			releaseSlot()
			return nil, fmt.Errorf("%w: prepare Infra Components: %w", ErrInfraUnavailable, prepareErr)
		}
		// Infra delivery is the only per-instance rootfs mutation left:
		// the guest DNS resolver is no longer injected here — the template
		// bakes /etc/resolv.conf next to the guest network constants it
		// targets (see cmd/sandboxtemplate-builder convert.go), so egress
		// pools inherit the gateway resolver without pre-boot image writes.
		infraServices = instance.Services
		infraDiagnostics = instance.Diagnostics
		infraPrepared = true
	}

	// Restore-only startup: the golden snapshot carries the guest network
	// configuration (the preparation VM's static IP is baked into the guest
	// state), and the NIC host tap is replaced per instance via the load
	// request's network_overrides. Nothing else is injected into the rootfs.
	trackDirtyPages := isOCI && !restoreMetadata.IsRootfsOnly() && diffMemorySnapshotEnabled()
	state := &SandboxState{
		VMM:    selectedVMM,
		Config: *config,
		Allocation: fastletapi.RuntimeAllocation{Network: fastletapi.NetworkAllocation{
			SlotID: slot.ID, NamespacePath: slot.HostNetNSPath, IP: slot.IP, Gateway: slot.Gateway,
			DNSPath: slot.DNSPath, PrivateCIDR: slot.PrivateCIDR, HostVeth: slot.HostVeth,
		}},
		Phase:             PhaseStarting,
		DirtyPagesTracked: trackDirtyPages,
		APIAddress:        apiAddress, CreatedAt: time.Now().Unix(),
		InfraServices: infraServices, InfraDiagnostics: infraDiagnostics,
	}
	// Full restores execute the kernel already present in RAM, not KernelPath.
	state.BootKernelSHA256 = restoreMetadata.Kernel.SHA256
	if restoreMetadata.IsRootfsOnly() {
		state.BootKernelSHA256 = bootKernelSHA256
		if config.Desired.RootfsBootDigest != "" {
			state.BootMachine = &restoreMetadata.Machine
		}
		provenance := d.bootCompatibility(selectedVMM)
		state.BootCompatibility = &provenance
	}
	if err := saveStateAtomic(directory, state); err != nil {
		releaseSlot()
		return nil, err
	}

	// The process log lands next to the instance rootfs: the jail root in
	// jailer mode, the state directory in direct mode.
	logDir := directory
	if jailRoot != "" {
		logDir = jailRoot
	}
	cgroupPath := ""
	if runtimeCgroups != nil {
		cgroupPath, err = ensureRuntimeCgroup(runtimeCgroups, config)
		if err != nil {
			releaseSlot()
			return nil, err
		}
		defer func() {
			if createdComplete {
				return
			}
			if removeErr := runtimeCgroups.RemoveSandbox(identity.SandboxUID); removeErr != nil {
				klog.V(2).InfoS("remove cgroup after failed Firecracker create", "sandboxID", identity.SandboxUID, "err", removeErr)
			}
		}()
	}
	finishPrep(nil)

	launchCtx, launchSpan := observability.Start(ctx, "fastlet.firecracker.vm.launch")
	launchStarted := time.Now()
	process, err := d.launchVM(launchCtx, launchConfig{
		BinaryPath: binaryPath,
		JailerPath: jailerPath,
		SandboxID:  identity.SandboxUID,
		APIAddress: apiAddress,
		WorkingDir: directory,
		LogPath:    filepath.Join(logDir, processLogName),
		CgroupPath: cgroupPath,
	}, slot)
	if err == nil {
		state.PID = process.PID()
		d.rememberProcess(identity.SandboxUID, process)
		if saveErr := saveStateAtomic(directory, state); saveErr != nil {
			d.killAndForget(identity.SandboxUID, process.PID())
			releaseSlot()
			observability.End(launchSpan, saveErr)
			return nil, saveErr
		}
		err = d.waitSocket(launchCtx, state.APIAddress, firecrackerSocketWaitTimeout)
		if err == nil && selectedVMM != nil {
			client := d.newClient(state.APIAddress)
			var actual string
			actual, err = client.Version(observability.WithoutTracing(launchCtx))
			client.Close()
			if err == nil && actual != selectedVMM.Version {
				err = fmt.Errorf("launched VMM version %s differs from selected %s", actual, selectedVMM.Version)
			}
		}
		if err != nil {
			detail := readProcessLog(logDir)
			d.killAndForget(identity.SandboxUID, process.PID())
			releaseSlot()
			observability.End(launchSpan, err)
			return nil, fmt.Errorf("%w: firecracker API socket did not appear: %w%s", ErrRuntimeNotInitialized, err, detail)
		}
	}
	observability.End(launchSpan, err)
	if err != nil {
		releaseSlot()
		return nil, err
	}
	launchDur := time.Since(launchStarted)

	// Jailer mode only: the jailer bound the jailed /dev/kvm to the upstream
	// default device number; rebind it to the host numbers before the
	// restore opens the device, so a vendor KVM minor cannot surface as a
	// confusing ENODEV inside snapshot/load (kvm_device.go). The failure
	// kills the half-booted VMM and fails the create with the alignment
	// error instead.
	if jailRoot != "" {
		err = d.alignJailKVM(hostKVMDevicePath, jailedKVMDevicePath(jailRoot))
		if err != nil {
			d.killAndForget(identity.SandboxUID, process.PID())
			releaseSlot()
			return nil, fmt.Errorf("%w: align jailed KVM device: %w", ErrRuntimeNotInitialized, err)
		}
	}

	client := d.newClient(state.APIAddress)
	defer client.Close()
	configureStarted := time.Now()
	loadStage := "vm.snapshot_load"
	if restoreMetadata.IsRootfsOnly() {
		loadStage = "vm.configure"
	}
	loadCtx, finishLoad := startStage(ctx, loadStage)
	if restoreMetadata.IsRootfsOnly() {
		err = configureRootfsVM(loadCtx, client, slot, restoreMetadata, rootfsKernel, rootfsDriveName, jailRoot != "")
	} else {
		err = configureRestoreVM(loadCtx, client, slot, vmstatePath, memoryPath, jailRoot != "", trackDirtyPages)
	}
	finishLoad(err)
	if err != nil {
		d.killAndForget(identity.SandboxUID, process.PID())
		releaseSlot()
		return nil, err
	}
	configureDur := time.Since(configureStarted)

	bootStarted := time.Now()
	if restoreMetadata.IsRootfsOnly() {
		err = client.Start(ctx)
		if err == nil {
			_, err = waitVMRunning(ctx, client, d.config.BootTimeoutSeconds)
		}
	} else {
		_, err = resumeVM(ctx, client, d.config.BootTimeoutSeconds)
	}
	if err == nil {
		err = verifyBootMachine(ctx, client, state)
	}
	if err != nil {
		d.killAndForget(identity.SandboxUID, process.PID())
		releaseSlot()
		return nil, err
	}
	bootDur := time.Since(bootStarted)

	// A restored guest inherits the snapshot's clock; re-sync it before the
	// sandbox becomes reachable. RootfsOnly cold boots are calibrated by
	// kvmclock at boot and skip this. See syncGuestClock for the
	// best-effort posture.
	if !restoreMetadata.IsRootfsOnly() {
		clockContext, finishClock := startStage(ctx, "vm.guest_clock_sync")
		d.syncGuestClock(clockContext, state, restoreMetadata, client)
		finishClock(nil)
	}

	// A resumed checkpoint may carry the egress-owned vault and policy
	// files: import them into egress here — before EnsureSandbox returns, so
	// strictly before the Fastlet dispatches the data-plane-ready hook
	// (OSEP-0022 import ordering). A failure degrades the subject's state
	// (fail-closed vault, binding-input fallback policy; observable on the
	// handler) and must not fail the restore — the same posture as a corrupt
	// state file at registration.
	//
	// A fresh boot from a template whose bundle carries state files starts
	// with the template's state: land the records for the clone's first
	// registration (re-stamped to the clone's fence) — same pre-
	// data-plane-ready ordering, same degrade-don't-fail posture.
	d.importRestoreVault(ctx, spec, restoreRef, vmstatePath, identity.SandboxUID)
	d.importRestorePolicy(ctx, spec, restoreRef, vmstatePath, identity.SandboxUID)
	bundleDir := filepath.Dir(vmstatePath)
	if !isOCI {
		bundleDir = filepath.Dir(cachedManifestPath(stateRoot, restoreRef))
	}
	d.importTemplateCarry(ctx, spec, restoreRef, bundleDir, identity.SandboxUID)

	state.Phase = PhaseRunning
	state.StageDurations = map[string]time.Duration{
		"acquire": acquireDur, "rootfs": rootfsDur, "infra": infraDur,
		"launch": launchDur, "configure": configureDur, "boot": bootDur,
	}
	if err := saveState(directory, state); err != nil {
		d.killAndForget(identity.SandboxUID, process.PID())
		releaseSlot()
		return nil, err
	}
	klog.FromContext(ctx).Info("firecracker sandbox created",
		"rootfsOnly", restoreMetadata.IsRootfsOnly(),
		"total", time.Since(createStarted).String(),
		"acquire", acquireDur.String(), "rootfs", rootfsDur.String(), "rootfsMiB", fmt.Sprintf("%.1f", rootfsMiB),
		"infra", infraDur.String(), "launch", launchDur.String(), "configure", configureDur.String(), "boot", bootDur.String(),
	)
	d.publishVMMetadata(logDir, identity)
	createdComplete = true
	return existingMetadata(state), nil
}

// InspectSandbox returns the metadata of a managed microVM. An unreachable
// VM is reported with Phase Stopped instead of an error so Fastlet can
// reconcile the real state.
func (d *Driver) InspectSandbox(ctx context.Context, sandboxID string) (*SandboxMetadata, error) {
	ctx = observability.WithIdentity(ctx, observability.Identity{SandboxUID: sandboxID})
	d.mu.RLock()
	stateRoot := d.config.StateRoot
	d.mu.RUnlock()
	directory, err := sandboxDir(stateRoot, sandboxID)
	if err != nil {
		return nil, err
	}
	state, err := loadState(directory)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrSandboxNotFound
		}
		return nil, err
	}
	if fenceErr := checkSandboxCaptureFence(stateRoot, sandboxID); fenceErr != nil {
		metadata := existingMetadata(state)
		metadata.RecoveryRequired = true
		metadata.Phase = "RecoveryRequired"
		metadata.RuntimeMessage = fenceErr.Error()
		return metadata, nil //nolint:nilerr // capture fence is surfaced in RuntimeMetadata.RecoveryRequired instead of failing InspectSandbox
	}
	if state.Phase == PhaseFailed || state.BootRecoveryError != "" {
		return existingMetadata(state), nil
	}
	if alive, probeErr := d.probeVM(ctx, state); probeErr == nil && !alive {
		state.Phase = PhaseStopped
	}
	return existingMetadata(state), nil
}

// DeleteSandbox stops the microVM, releases its network slot, and removes the
// Sandbox state. The call is idempotent.
func (d *Driver) DeleteSandbox(ctx context.Context, sandboxID string) error {
	return d.deleteSandbox(ctx, sandboxID, false, nil)
}

// RecordTerminalFailure commits the complete failed identity before any
// physical resource is reclaimed. A Fastlet crash after this point can resume
// cleanup without making the old identity look absent.
func (d *Driver) RecordTerminalFailure(ctx context.Context, identity fastletapi.SandboxIdentity, message string) (resultErr error) {
	sandboxID := identity.SandboxUID
	ctx = observability.WithIdentity(ctx, observability.Identity{SandboxUID: sandboxID})
	_, span := observability.Start(ctx, "fastlet.firecracker.record-terminal-failure")
	defer func() { observability.End(span, resultErr) }()
	d.mu.RLock()
	stateRoot := d.config.StateRoot
	d.mu.RUnlock()
	releaseLifecycle, err := lockSandboxMutation(ctx, stateRoot, sandboxID)
	if err != nil {
		return err
	}
	defer releaseLifecycle()
	directory, err := sandboxDir(stateRoot, sandboxID)
	if err != nil {
		return err
	}
	state, err := loadState(directory)
	if err != nil {
		return err
	}
	if !runtimecontract.SameRuntimeIdentity(state.Config.Identity, identity) {
		return fmt.Errorf("terminal failure identity for sandbox %s no longer matches the durable runtime", sandboxID)
	}
	if state.Phase != PhaseRunning && state.Phase != PhaseStopped && state.Phase != PhaseFailed {
		return fmt.Errorf("cannot record terminal failure for sandbox %s in phase %s", sandboxID, state.Phase)
	}
	state.Phase = PhaseFailed
	state.FailureMessage = message
	return saveState(directory, state)
}

// CleanupTerminalFailure reclaims physical resources while retaining the
// durable failed identity for Controller acknowledgement.
func (d *Driver) CleanupTerminalFailure(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	return d.deleteSandbox(ctx, identity.SandboxUID, true, &identity)
}

func (d *Driver) deleteSandbox(ctx context.Context, sandboxID string, retainTerminalRecord bool, expectedIdentity *fastletapi.SandboxIdentity) error {
	ctx = observability.WithIdentity(ctx, observability.Identity{SandboxUID: sandboxID})
	d.mu.RLock()
	stateRoot := d.config.StateRoot
	manager := d.networkManager
	runtimeCgroups := d.runtimeCgroups
	d.mu.RUnlock()
	releaseLifecycle, err := lockSandboxLifecycle(ctx, stateRoot, sandboxID)
	if err != nil {
		return err
	}
	defer releaseLifecycle()
	directory, err := sandboxDir(stateRoot, sandboxID)
	if err != nil {
		return err
	}
	state, err := loadState(directory)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if retainTerminalRecord {
				return ErrSandboxNotFound
			}
			d.removeJailRoot(sandboxID)
			return errors.Join(d.releaseOCI(ctx, sandboxID), removeRuntimeCgroup(runtimeCgroups, sandboxID))
		}
		return err
	}
	if retainTerminalRecord && state.Phase != PhaseFailed {
		return fmt.Errorf("cannot clean terminal failure for sandbox %s in phase %s", sandboxID, state.Phase)
	}
	if expectedIdentity != nil && !runtimecontract.SameRuntimeIdentity(state.Config.Identity, *expectedIdentity) {
		return fmt.Errorf("terminal cleanup identity for sandbox %s no longer matches the durable runtime", sandboxID)
	}
	err = d.reconcileCaptureForDelete(ctx, state, directory)
	if err == nil {
		// Retry aborted staging cleanup before releasing its source resources.
		_, err = d.abortExitedRootfsCapture(ctx, state, directory)
	}
	if err != nil {
		return err
	}
	killCtx, finishKill := startStage(ctx, "delete.kill_vm")
	pid, err := d.terminalCleanupPID(killCtx, state, runtimeCgroups)
	if err == nil {
		d.killAndForget(sandboxID, pid)
	}
	finishKill(err)
	if err != nil {
		return err
	}
	if manager != nil && state.Config.Identity.SandboxUID != "" {
		// Release is reached unconditionally: a slot stuck in Destroying by an
		// earlier failed release must be retried here, and Release matches
		// Destroying leftovers itself (the old Lookup-only-Bound guard made
		// such slots unreachable until a Fastlet restart).
		netCtx, finishNet := startStage(ctx, "delete.network_release")
		netErr := manager.Release(netCtx, d.networkOwner(&state.Config))
		finishNet(netErr)
		if netErr != nil {
			klog.ErrorS(netErr, "DeleteSandbox: network slot release failed; sandbox state retained for delete retry",
				"sandboxID", sandboxID, "stateDirectory", directory)
			return fmt.Errorf("release network slot of sandbox %s: %w", sandboxID, netErr)
		}
	}
	d.mu.RLock()
	infraMgr := d.infraMgr
	d.mu.RUnlock()
	if infraMgr != nil {
		if removeErr := infraMgr.RemoveSandboxInstances(sandboxID); removeErr != nil {
			klog.V(2).InfoS("infra instance cleanup on delete leaked resources", "sandboxID", sandboxID, "err", removeErr)
		}
	}
	reference, err := restoreReference(state.Config.Desired)
	if err != nil {
		return err
	}
	d.releaseAgentSandbox(ctx, sandboxID, reference)
	d.removeJailRoot(sandboxID)
	d.ensureResidualProcessAbsent(ctx, sandboxID)
	if cgroupErr := removeRuntimeCgroup(runtimeCgroups, sandboxID); cgroupErr != nil {
		return cgroupErr
	}
	ociCtx, finishOCI := startStage(ctx, "delete.oci_release")
	ociErr := d.releaseOCI(ociCtx, sandboxID)
	finishOCI(ociErr)
	if ociErr != nil {
		return ociErr
	}
	if retainTerminalRecord {
		state.PID = 0
		state.APIAddress = ""
		if err := saveState(directory, state); err != nil {
			return fmt.Errorf("persist reclaimed terminal sandbox %s: %w", sandboxID, err)
		}
		klog.FromContext(ctx).Info("firecracker sandbox resources reclaimed; terminal identity retained")
		return nil
	}
	if removeErr := removeSandboxDir(directory); removeErr != nil {
		klog.ErrorS(removeErr, "Failed to remove sandbox state directory", "sandboxID", sandboxID)
	}
	klog.FromContext(ctx).Info("firecracker sandbox deleted")
	return nil
}

// ListManagedSandboxes returns the Sandboxes managed by this Fastlet in the
// configured namespace.
func (d *Driver) ListManagedSandboxes(_ context.Context) ([]*SandboxMetadata, error) {
	d.mu.RLock()
	stateRoot := d.config.StateRoot
	namespace := d.namespace
	podUID := d.podUID
	d.mu.RUnlock()
	directories, err := listSandboxDirs(stateRoot)
	if err != nil {
		return nil, err
	}
	managed := make([]*SandboxMetadata, 0, len(directories))
	for _, directory := range directories {
		state, err := loadState(directory)
		if err != nil || (namespace != "" && state.Config.Identity.Namespace != namespace) || (podUID != "" && state.Config.Identity.FastletPodUID != podUID) {
			continue
		}
		managed = append(managed, existingMetadata(state))
	}
	return managed, nil
}

// RecoverRuntimeResources cleans up VMs that died with a Fastlet restart:
// Firecracker processes are pod-local, so stale records are removed and
// their slots released; surviving VMs are returned.
func (d *Driver) RecoverRuntimeResources(ctx context.Context, managed []*SandboxMetadata, retireOwner runtimecontract.ResourceRecoveryOwnerRetirer) error { //nolint:gocognit // ordered recovery classifies each durable runtime before cleanup or adoption
	d.mu.RLock()
	stateRoot := d.config.StateRoot
	manager := d.networkManager
	runtimeCgroups := d.runtimeCgroups
	podUID := d.podUID
	d.mu.RUnlock()
	directories, err := listSandboxDirs(stateRoot)
	if err != nil {
		return err
	}
	for _, directory := range directories {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := func() error {
			releaseLifecycle, err := lockSandboxLifecycle(ctx, stateRoot, filepath.Base(directory))
			if err != nil {
				return err
			}
			defer releaseLifecycle()
			state, err := loadState(directory)
			if err != nil {
				// Corrupt state prevents determining Sandbox ownership; report the error rather than silently leaking VMs or network slots.
				klog.ErrorS(err, "Firecracker recovery skipped a sandbox with unreadable state", "stateDirectory", directory)
				return nil
			}
			if podUID != "" && state.Config.Identity.FastletPodUID != podUID {
				return nil
			}
			var confirmAbsent func(string) error
			if runtimeCgroups != nil {
				confirmAbsent = runtimeCgroups.ConfirmAbsent
			}
			deadCapture, err := d.abortDeadRootfsCapture(ctx, state, directory, confirmAbsent)
			if err != nil {
				return fmt.Errorf("capture fence: %w", err)
			}
			if deadCapture {
				return d.recoverDeadSandbox(ctx, state, directory, manager, runtimeCgroups, retireOwner, true)
			}
			if err := d.recoverRootfsCapture(ctx, state); err != nil {
				return err
			}
			if state.Config.Desired.RootfsBootDigest != "" && (state.Phase == PhaseStarting || state.Phase == PhaseRunning) {
				return d.recoverPinnedBoot(ctx, directory, state, manager, runtimeCgroups, retireOwner)
			}
			if handled, err := d.recoverInterruptedStart(ctx, state, directory, manager, runtimeCgroups, retireOwner); handled {
				if err != nil {
					return err
				}
				return nil
			}
			if state.Phase == PhaseFailed {
				if err := d.recoverDeadSandbox(ctx, state, directory, manager, runtimeCgroups, retireOwner, true); err != nil {
					return err
				}
				return nil
			}
			alive, probeErr := d.probeVM(ctx, state)
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			if probeErr != nil || !alive {
				retainTerminalRecord := state.Phase == PhaseRunning
				if err := d.recoverDeadSandbox(ctx, state, directory, manager, runtimeCgroups, retireOwner, retainTerminalRecord); err != nil {
					return err
				}
				return nil
			}
			if err := recoverRuntimeCgroup(runtimeCgroups, &state.Config, state.PID); err != nil {
				return fmt.Errorf("adopt Firecracker sandbox %s during recovery (PID %d, Fastlet Pod %s, phase %s): %w",
					state.Config.Identity.SandboxUID, state.PID, state.Config.Identity.FastletPodUID, state.Phase, err)
			}
			// A Fastlet crash during capture can leave a VM paused; in-process cleanup cannot handle this, so reconciliation restores the surviving VMM.
			d.resumePausedVM(ctx, state)
			return nil
		}(); err != nil {
			return err
		}
	}
	reclaimOrphanedSnapshotCacheStaging(stateRoot)
	d.reclaimOrphanedSnapshotStaging(ctx, stateRoot, podUID)
	return nil
}

// reclaimOrphanedSnapshotStaging removes snapshot staging directories left
// behind by this Fastlet process before restart (releasing active pack
// resources first and dropping any .cache-pins hardlinks into oci/blobs and
// oci/manifest-cache). When podUID is set, only this Pod's private
// snapshots/<podUID>/ subtree is swept so a replacement Pod never disturbs
// another Pod's staging (which Janitor owns).
func (d *Driver) reclaimOrphanedSnapshotStaging(ctx context.Context, stateRoot, podUID string) {
	d.publishingMu.Lock()
	deferred := d.deferStagingOrphanCleanup
	d.publishingMu.Unlock()
	if deferred {
		klog.InfoS("skipping orphaned snapshot staging cleanup: publishing task recovery failed")
		return
	}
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
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		staging := filepath.Join(stagingRoot, entry.Name())
		if d.isStagingProtected(staging) {
			continue
		}
		if cleanupErr := d.cleanupSnapshotStaging(ctx, staging); cleanupErr != nil {
			klog.ErrorS(cleanupErr, "reclaim orphaned snapshot staging failed", "staging", staging)
		}
	}
}

const interruptedStartExitTimeout = 2 * time.Second

// A failed verification fences this instance while the inventory scan continues.
// Only an attributed, uncommitted launch can be discarded after a read error.
func (d *Driver) recoverPinnedBoot(ctx context.Context, directory string, state *SandboxState, manager *fastletnetwork.Manager, cgroups *podcgroup.RuntimeManager, retire runtimecontract.ResourceRecoveryOwnerRetirer) error {
	err := d.adoptPinnedBoot(ctx, directory, state, cgroups)
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if cgroups != nil {
		if state.Phase == PhaseStarting {
			if cleanup := d.discardInterruptedStart(ctx, state, directory, manager, cgroups, retire); cleanup == nil {
				return nil
			} else if state.Phase == PhaseFailed {
				return cleanup
			} else {
				err = errors.Join(err, cleanup)
			}
		} else if cgroups.ConfirmAbsent(state.Config.Identity.SandboxUID) == nil {
			return d.recoverDeadSandbox(ctx, state, directory, manager, cgroups, retire, true)
		}
	} else if d.recordedVMMExited(state) {
		state.PID = 0
		return d.recoverDeadSandbox(ctx, state, directory, manager, nil, retire, true)
	}
	klog.ErrorS(err, "isolating unverifiable rootfs boot", "sandboxID", state.Config.Identity.SandboxUID)
	state.BootRecoveryError = err.Error()
	return saveState(directory, state)
}

func (d *Driver) adoptPinnedBoot(ctx context.Context, directory string, state *SandboxState, cgroups *podcgroup.RuntimeManager) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if state.PID <= 0 {
		if cgroups == nil {
			return unattributedBootError(state)
		}
		return errors.New("rootfs boot has no recorded VMM PID")
	}
	if alive, err := d.probeVM(ctx, state); err != nil || !alive {
		return fmt.Errorf("rootfs VMM is unavailable (PID %d)", state.PID)
	}
	if err := d.verifyExistingBoot(ctx, state); err != nil {
		return err
	}
	if err := recoverRuntimeCgroup(cgroups, &state.Config, state.PID); err != nil {
		return err
	}
	if err := d.finishVerifiedRootfsAdoption(ctx, directory, state); err != nil {
		return err
	}
	if state.BootRecoveryError != "" {
		state.BootRecoveryError = ""
		if err := saveState(directory, state); err != nil {
			return err
		}
	}
	d.resumePausedVM(ctx, state)
	return nil
}

// recoverInterruptedStart closes the launch-to-PID-persistence crash window.
// The state and deterministic cgroup together identify a VMM started by this
// Fastlet Pod; recovery must resolve that leaf before an API socket can make a
// PID-less Starting record look adoptable.
func (d *Driver) recoverInterruptedStart(ctx context.Context, state *SandboxState, directory string, manager *fastletnetwork.Manager, runtimeCgroups *podcgroup.RuntimeManager, retireOwner runtimecontract.ResourceRecoveryOwnerRetirer) (bool, error) {
	if state == nil || state.Phase != PhaseStarting || state.PID != 0 || runtimeCgroups == nil {
		return false, nil
	}
	return true, d.discardInterruptedStart(ctx, state, directory, manager, runtimeCgroups, retireOwner)
}

func (d *Driver) discardInterruptedStart(ctx context.Context, state *SandboxState, directory string, manager *fastletnetwork.Manager, runtimeCgroups *podcgroup.RuntimeManager, retireOwner runtimecontract.ResourceRecoveryOwnerRetirer) error {
	if err := d.stopInterruptedStart(ctx, state, runtimeCgroups); err != nil {
		return err
	}
	return d.recoverDeadSandbox(ctx, state, directory, manager, runtimeCgroups, retireOwner, state.PID > 0)
}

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

// recoverDeadSandbox preserves retirement-before-release ordering for a dead
// runtime. Retirement failure prevents slot release; strict slot-release
// failure preserves the remaining cleanup state for a later retry.
func (d *Driver) recoverDeadSandbox(ctx context.Context, state *SandboxState, directory string, manager *fastletnetwork.Manager, runtimeCgroups *podcgroup.RuntimeManager, retireOwner runtimecontract.ResourceRecoveryOwnerRetirer, retainTerminalRecord bool) error {
	sandboxUID := state.Config.Identity.SandboxUID
	pid := state.PID
	if runtimeCgroups != nil {
		if err := runtimeCgroups.ConfirmAbsent(sandboxUID); err != nil {
			return fmt.Errorf("confirm Firecracker sandbox %s exited during recovery (PID %d, Fastlet Pod %s, phase %s): %w",
				sandboxUID, state.PID, state.Config.Identity.FastletPodUID, state.Phase, err)
		}
		pid = 0
	}
	// An unavailable API alone does not prove that a sibling VMM exited.
	// Persist a terminal identity only after its cgroup is confirmed absent,
	// so a later recovery can still adopt a live VM after a transient failure.
	if retainTerminalRecord && state.Phase != PhaseFailed {
		state.Phase = PhaseFailed
		state.BootRecoveryError = ""
		state.FailureMessage = "runtime exited unexpectedly"
		if err := saveState(directory, state); err != nil {
			return fmt.Errorf("persist terminal Firecracker failure for sandbox %s: %w", sandboxUID, err)
		}
	}
	metadata := existingMetadata(state)
	if retireOwner != nil {
		if err := retireOwner(ctx, metadata); err != nil {
			return fmt.Errorf("retire Action owner before recovering dead Firecracker sandbox %s: %w", sandboxUID, err)
		}
	} else if version := state.Config.ActionsAPIVersion; version != "" && version != actionapi.APIVersion {
		return fmt.Errorf("Actions apiVersion %q requires owner retirement before recovering dead Firecracker sandbox %s", version, sandboxUID)
	}
	if manager != nil && state.Config.ActionsAPIVersion == actionapi.APIVersionV2 {
		// Release also retries a Destroying slot; Lookup only sees Bound.
		if err := manager.Release(ctx, d.networkOwner(&state.Config)); err != nil {
			return fmt.Errorf("release retired Sandbox network slot: %w", err)
		}
	} else if manager != nil {
		if slot, exists := manager.Lookup(sandboxUID); exists {
			_ = slot
			if releaseErr := manager.Release(ctx, d.networkOwner(&state.Config)); releaseErr != nil {
				klog.ErrorS(releaseErr, "Firecracker recovery failed to release the network slot", "sandboxID", sandboxUID)
			}
		}
	}
	d.killAndForget(sandboxUID, pid)
	d.removeJailRoot(sandboxUID)
	if err := d.releaseOCI(ctx, sandboxUID); err != nil {
		return err
	}
	// Recovery discovers work from these state directories. Keep the record until the leaf is gone.
	if err := removeRuntimeCgroup(runtimeCgroups, sandboxUID); err != nil {
		return err
	}
	if retainTerminalRecord {
		state.PID = 0
		state.APIAddress = ""
		return saveState(directory, state)
	}
	return removeSandboxDir(directory)
}

// resumePausedVM resumes a live but paused microVM (snapshot-dump crash
// recovery). The VM state is polled first: resuming a Running VM is a
// Firecracker API error, so only a confirmed Paused state is resumed.
func (d *Driver) resumePausedVM(ctx context.Context, state *SandboxState) {
	if state == nil || state.APIAddress == "" {
		return
	}
	client := d.newClient(state.APIAddress)
	defer client.Close()
	vmState, err := client.VMState(ctx)
	if err != nil || vmState != vmPaused {
		return
	}
	if _, err := resumeVM(ctx, client, d.bootTimeoutOrDefault()); err != nil {
		klog.ErrorS(err, "Resume paused microVM after crash recovery failed; Sandbox remains paused",
			"sandboxID", state.Config.Identity.SandboxUID)
		return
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
	if state, err := loadState(directory); err == nil && state.BootRecoveryError != "" {
		return dataplane.AccessDescriptor{}, fmt.Errorf("rootfs boot recovery pending: %s", state.BootRecoveryError)
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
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
	if err := ctx.Err(); err != nil {
		return false, err
	}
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
		if ctxErr := ctx.Err(); ctxErr != nil {
			return false, ctxErr
		}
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

// validateManifestGuestNetwork checks the baked guest network of a template
// against the slot data plane it is restored into. The guest address,
// gateway, and netmask are frozen in the snapshot while the runtime CIDR
// comes from the environment: on a mismatch the guest keeps a half-working
// data plane (its frozen gateway no longer terminates DNS, the baked
// address escapes the IPAM reservation and can shadow another slot), so the
// restore must fail loudly instead.
func validateManifestGuestNetwork(slot *fastletnetwork.Slot, network manifestGuestNetwork) error {
	prefix, err := netip.ParsePrefix(slot.PrivateCIDR)
	if err != nil {
		return fmt.Errorf("%w: parse slot private CIDR %q: %w", ErrInvalidConfig, slot.PrivateCIDR, err)
	}
	address, err := netip.ParseAddr(network.IP)
	if err != nil || !address.Is4() {
		return fmt.Errorf("%w: invalid baked guest IP %q", ErrInvalidConfig, network.IP)
	}
	if !prefix.Contains(address) {
		return fmt.Errorf("%w: baked guest IP %s is outside the private CIDR %s", ErrInvalidConfig, network.IP, slot.PrivateCIDR)
	}
	// The guest-VM IPAM reserves exactly gateway + 2; any other baked
	// address can be handed to another slot and shadowed by its netns.
	conventional, err := fastletnetwork.BakedGuestIP(slot)
	if err != nil {
		return fmt.Errorf("%w: derive reserved guest address: %w", ErrInvalidConfig, err)
	}
	if network.IP != conventional {
		return fmt.Errorf("%w: baked guest IP %s does not match the reserved address %s (gateway + 2); rebuild the template or align FAST_SANDBOX_NETWORK_CIDR", ErrInvalidConfig, network.IP, conventional)
	}
	if network.Gateway != "" && network.Gateway != slot.Gateway {
		return fmt.Errorf("%w: baked guest gateway %s does not match the runtime gateway %s (guest DNS and proxy-ARP termination break)", ErrInvalidConfig, network.Gateway, slot.Gateway)
	}
	if network.Netmask != "" {
		bits, ok := netmaskBits(network.Netmask)
		if !ok {
			return fmt.Errorf("%w: invalid baked guest netmask %q", ErrInvalidConfig, network.Netmask)
		}
		if bits != prefix.Bits() {
			return fmt.Errorf("%w: baked guest netmask %s (/%d) does not match the private CIDR %s (/%d)", ErrInvalidConfig, network.Netmask, bits, slot.PrivateCIDR, prefix.Bits())
		}
	}
	return nil
}

// netmaskBits converts a dotted IPv4 netmask to its prefix length; it
// reports false for malformed or non-contiguous masks.
func netmaskBits(mask string) (int, bool) {
	address := net.ParseIP(mask)
	if address == nil || address.To4() == nil {
		return 0, false
	}
	ones, bits := net.IPMask(address.To4()).Size()
	if ones == 0 || bits != 32 {
		return 0, false
	}
	return ones, true
}

// resolveBakedGuestIP returns the baked guest address of the image and its
// recorded MTU (0 when unknown): the manifest guestNetwork is authoritative
// and validated against the slot data plane; the BakedGuestIP convention
// (gateway + 2, the builder/E2E prep baked address) is the fallback for
// hand-seeded caches without a manifest guest network (such caches carry no
// MTU and are inherently derived from the runtime CIDR).
func resolveBakedGuestIP(stateRoot, image string, slot *fastletnetwork.Slot) (string, int, error) {
	guestNetwork, ok, err := readCachedManifestGuestNetwork(stateRoot, image)
	if err != nil {
		return "", 0, fmt.Errorf("%w: read cached manifest guest network: %w", ErrImageNotReady, err)
	}
	return bakedGuestIP(slot, guestNetwork, ok)
}

func resolveRestoreGuestIP(stateRoot, image string, slot *fastletnetwork.Slot, metadata ociRestoreMetadata) (string, int, error) {
	if strings.HasPrefix(image, ocitemplate.Prefix) {
		if metadata.GuestNetwork == nil {
			return "", 0, fmt.Errorf("%w: missing guestNetwork", ErrInvalidConfig)
		}
		return bakedGuestIP(slot, *metadata.GuestNetwork, true)
	}
	return resolveBakedGuestIP(stateRoot, image, slot)
}

func bakedGuestIP(slot *fastletnetwork.Slot, guestNetwork manifestGuestNetwork, ok bool) (string, int, error) {
	if ok {
		if err := validateManifestGuestNetwork(slot, guestNetwork); err != nil {
			return "", 0, err
		}
		return guestNetwork.IP, guestNetwork.MTU, nil
	}
	guestIP, err := fastletnetwork.BakedGuestIP(slot)
	if err != nil {
		return "", 0, fmt.Errorf("%w: derive baked guest IP: %w", ErrInvalidConfig, err)
	}
	return guestIP, 0, nil
}

func (d *Driver) storage() *LocalFileStorage {
	if d.localStorage != nil {
		return d.localStorage
	}
	return defaultLocalFileStorage
}

func (d *Driver) guestInfraDeliverer() *GuestInfraDeliverer {
	if d.infraDeliverer != nil {
		return d.infraDeliverer
	}
	return NewGuestInfraDeliverer(d.runner)
}

// prepareInstance assembles the per-instance runtime assets: the writable
// instance rootfs and, in jailer mode, the jail root with the restore
// snapshot links. It returns the instance rootfs path, the jail root (empty
// in direct mode), and the host path of the firecracker API socket.
func (d *Driver) prepareInstance(ctx context.Context, stateRoot, sandboxID, image, stateDir, vmstatePath, memoryPath string) (instanceRootfs, jailRoot, apiAddress string, err error) {
	if d.config.JailerPath != "" {
		id := truncatedSandboxID(sandboxID)
		jailRoot = jailerRoot(filepath.Join(d.config.StateRoot, jailerChrootBaseDir), filepath.Base(d.config.BinaryPath), id)
		instanceRootfs = filepath.Join(jailRoot, rootfsImageName)
		apiAddress = filepath.Join(jailRoot, "api.sock")
		cached, resolveErr := resolveRootfsImage(stateRoot, image)
		if resolveErr != nil {
			return "", "", "", resolveErr
		}
		if prepareErr := prepareJailRoot(jailRoot, cached, vmstatePath, memoryPath); prepareErr != nil {
			return "", "", "", prepareErr
		}
		d.prepareSnapshotSpill(jailRoot)
		return instanceRootfs, jailRoot, apiAddress, nil
	}
	instanceRootfs, err = prepareInstanceRootfs(ctx, d.storage(), stateRoot, image, stateDir)
	if err != nil {
		return "", "", "", err
	}
	return instanceRootfs, "", filepath.Join(stateDir, "api.sock"), nil
}

// removeJailRoot removes the jail directory of a Sandbox. The VMM must be
// stopped (kill) before the chroot and its snapshot links are deleted.
func (d *Driver) removeJailRoot(sandboxID string) {
	if err := removeJailRootDir(d.config.StateRoot, d.config.BinaryPath, d.config.JailerPath, sandboxID); err != nil {
		klog.V(2).InfoS("remove firecracker jail root failed", "sandboxID", sandboxID, "err", err)
	}
}

func removeJailRootDir(stateRoot, binaryPath, jailerPath, sandboxID string) error {
	if jailerPath == "" || stateRoot == "" || binaryPath == "" || sandboxID == "" {
		return nil
	}
	root := jailerRoot(filepath.Join(stateRoot, jailerChrootBaseDir), filepath.Base(binaryPath), truncatedSandboxID(sandboxID))
	// Release the spill bind before recursive removal: RemoveAll would
	// otherwise descend into the SHARED spill root and delete other
	// sandboxes' dumps.
	_ = unmountPath(filepath.Join(root, jailerSpillDirName))
	// alignJailKVM installs a bind mount after the jailer has prepared dev/kvm.
	// A memcg OOM can kill the VMM before the jailer tears that mount down, so
	// detach it explicitly before RemoveAll or the otherwise-dead jail leaks.
	_ = unmountPath(jailedKVMDevicePath(root))
	for _, target := range []string{rootfsDeviceName, rootfsImageName, jailerRootfsKernelName, filepath.Join(jailerChrootSnapshotsDir, vmstateSnapshotName), filepath.Join(jailerChrootSnapshotsDir, memorySnapshotName)} {
		_ = unmountPath(filepath.Join(root, target))
	}
	if err := os.RemoveAll(filepath.Dir(root)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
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

func (d *Driver) networkOwner(config *fastletapi.RuntimeSandboxConfig) fastletnetwork.Owner {
	identity := config.Identity
	generation := identity.InstanceGeneration
	if generation <= 0 {
		generation = 1
	}
	attempt := identity.AssignmentAttempt
	if attempt <= 0 {
		attempt = 1
	}
	return fastletnetwork.Owner{
		SandboxUID: identity.SandboxUID, SandboxName: identity.Name, SandboxNamespace: identity.Namespace,
		InstanceGeneration: generation, RuntimeInstanceID: identity.RuntimeInstanceID,
		AssignmentAttempt: attempt, ResidualProcess: runtimecatalog.ResidualProcessFirecracker,
	}
}

func existingMetadata(state *SandboxState) *SandboxMetadata {
	metadata := &SandboxMetadata{Config: state.Config, Allocation: state.Allocation}
	metadata.ContainerID = state.Config.Identity.SandboxUID
	metadata.PID = state.PID
	metadata.Phase = string(state.Phase)
	metadata.RuntimeMessage = state.FailureMessage
	if state.BootRecoveryError != "" {
		metadata.RecoveryRequired = true
		metadata.BootRecoveryPending = true
		metadata.RuntimeMessage = state.BootRecoveryError
	}
	metadata.CreatedAt = state.CreatedAt
	metadata.UserProcessStartSource = fastletapi.UserProcessStartRuntimeDirect
	metadata.InfraServices = append(metadata.InfraServices, state.InfraServices...)
	metadata.InfraDiagnostics = append(metadata.InfraDiagnostics, state.InfraDiagnostics...)
	return metadata
}

func (d *Driver) rememberProcess(sandboxID string, process Process) {
	d.mu.Lock()
	d.processes[sandboxID] = process
	d.mu.Unlock()
}

// killAndForget stops the tracked process of a Sandbox; when no process
// handle exists (Fastlet restart), it falls back to the persisted PID.
func (d *Driver) killAndForget(sandboxID string, pid int) {
	d.mu.Lock()
	process, exists := d.processes[sandboxID]
	delete(d.processes, sandboxID)
	d.mu.Unlock()
	if exists {
		if process.Kill() == nil {
			// Wait for the VMM to exit before the network slot is released;
			// deleting the slot netns races a still-dying firecracker and
			// leaks the namespace (and its private address) on the bridge.
			done := make(chan struct{})
			go func() { _ = process.Wait(); close(done) }()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
			}
		}
		return
	}
	if pid > 0 && d.killProcess != nil {
		_ = d.killProcess(pid)
	}
}

// cleanupStale removes an obsolete VM, releases its network binding, and
// synchronously restores network capacity for the replacement Ensure call.
func (d *Driver) cleanupStale(ctx context.Context, directory string, state *SandboxState) error {
	d.mu.RLock()
	manager := d.networkManager
	runtimeCgroups := d.runtimeCgroups
	d.mu.RUnlock()
	sandboxUID := state.Config.Identity.SandboxUID
	d.killAndForget(sandboxUID, state.PID)
	if manager != nil && sandboxUID != "" {
		if _, exists := manager.Lookup(sandboxUID); exists {
			if err := manager.Release(ctx, d.networkOwner(&state.Config)); err != nil {
				return fmt.Errorf("release stale Firecracker network slot: %w", err)
			}
			if err := manager.Replenish(ctx); err != nil {
				return fmt.Errorf("replenish Firecracker network slot: %w", err)
			}
		}
	}
	d.removeJailRoot(sandboxUID)
	if err := removeRuntimeCgroup(runtimeCgroups, sandboxUID); err != nil {
		return err
	}
	if err := d.releaseOCI(ctx, sandboxUID); err != nil {
		return err
	}
	return removeSandboxDir(directory)
}

func ensureRuntimeCgroup(manager *podcgroup.RuntimeManager, config *fastletapi.RuntimeSandboxConfig) (string, error) {
	if manager == nil || config == nil {
		return "", fmt.Errorf("%w: runtime cgroup manager and Sandbox config are required", ErrInvalidConfig)
	}
	cpu, err := resource.ParseQuantity(config.Limits.CPU)
	if err != nil {
		return "", fmt.Errorf("%w: invalid Sandbox CPU limit %q", ErrInvalidConfig, config.Limits.CPU)
	}
	request, err := resource.ParseQuantity(config.CPURequest)
	if err != nil {
		return "", fmt.Errorf("%w: invalid Sandbox CPU request %q", ErrInvalidConfig, config.CPURequest)
	}
	path, err := manager.EnsureSandbox(config.Identity.SandboxUID, podcgroup.SandboxLimits{
		CPU: cpu, CPURequest: request, PIDs: config.Limits.PIDs,
	})
	if err != nil {
		return "", fmt.Errorf("prepare Firecracker Sandbox cgroup: %w", err)
	}
	return path, nil
}

func recoverRuntimeCgroup(manager *podcgroup.RuntimeManager, config *fastletapi.RuntimeSandboxConfig, pid int) error {
	if manager == nil {
		return nil
	}
	path, err := ensureRuntimeCgroup(manager, config)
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

func removeRuntimeCgroup(manager *podcgroup.RuntimeManager, sandboxID string) error {
	if manager == nil {
		return nil
	}
	if err := manager.RemoveSandbox(sandboxID); err != nil {
		return fmt.Errorf("remove Firecracker Sandbox cgroup: %w", err)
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

var _ runtimecontract.Driver = (*Driver)(nil)

// prepareSnapshotSpill binds the spill area before the jailer clones its mount namespace.
func (d *Driver) prepareSnapshotSpill(jailRoot string) {
	prepareSnapshotSpillAt(jailRoot, d.snapshotSpillRoot())
}

func prepareSnapshotSpillAt(jailRoot, spillRoot string) {
	if spillRoot == "" {
		return
	}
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

// An empty owned cgroup fences historical PID reuse before terminal cleanup.
func (d *Driver) terminalCleanupPID(ctx context.Context, state *SandboxState, cgroups *podcgroup.RuntimeManager) (int, error) {
	if state.BootRecoveryError != "" {
		if cgroups == nil {
			if state.PID <= 0 {
				return 0, unattributedBootError(state)
			}
			if d.recordedVMMExited(state) {
				return 0, nil
			}
			probe, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			if err := stopVerifiedSocketPeer(probe, state.APIAddress, state.PID); err != nil {
				return 0, fmt.Errorf("stop quarantined VMM: %w", err)
			}
			return 0, nil
		}
		if cgroups.ConfirmAbsent(state.Config.Identity.SandboxUID) == nil {
			return 0, nil
		}
		pids, _, err := cgroups.SandboxProcesses(state.Config.Identity.SandboxUID)
		if err != nil || state.PID <= 0 || !slices.Contains(pids, state.PID) {
			return 0, fmt.Errorf("cannot confirm quarantined VMM PID %d in its Sandbox cgroup", state.PID)
		}
	}
	if state.Phase != PhaseFailed || cgroups == nil {
		return state.PID, nil
	}
	if err := cgroups.ConfirmAbsent(state.Config.Identity.SandboxUID); err != nil {
		return 0, fmt.Errorf("confirm terminal Firecracker sandbox %s exited (PID %d, Fastlet Pod %s, phase %s): %w", state.Config.Identity.SandboxUID, state.PID, state.Config.Identity.FastletPodUID, state.Phase, err)
	}
	return 0, nil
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
