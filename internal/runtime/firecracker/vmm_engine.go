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

	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"go.opentelemetry.io/otel/attribute"
	oteltrace "go.opentelemetry.io/otel/trace"
	"k8s.io/klog/v2"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/backendidentity"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	"fast-sandbox/internal/firecrackerconfig"
	"fast-sandbox/internal/firecrackervmm"
	"fast-sandbox/internal/guestcontrol"
	"fast-sandbox/internal/nodecleanup"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
	"fast-sandbox/internal/ublkd"
	volumecontract "fast-sandbox/internal/volume/contract"
)

var (
	_ directvm.VMM      = (*VMMEngine)(nil)
	_ directvm.VMMState = (*VMMEngine)(nil)
)

const (
	// vmmStopExitTimeout allows kernel exit_mm / EPT teardown headroom when
	// dozens of multi-GiB microVMs are SIGKILL'd concurrently during batch drain.
	vmmStopExitTimeout       = 10 * time.Second
	vmmStopPollInterval      = 20 * time.Millisecond
	defaultVMMInspectTimeout = 5 * time.Second
)

// rootfsCaptureHooks overrides OS- and Linux-specific RootfsOnly capture and
// recovery primitives so the engine transaction and journal state machine can
// be exercised in cross-platform unit tests. Nil fields use the production
// Linux implementations.
type rootfsCaptureHooks struct {
	qualifySource func(ctx context.Context, state *SandboxState, manifest artifacts.VMManifest, client *Client) (string, error)
	openGuest     func(ctx context.Context, state *SandboxState, manifest artifacts.VMManifest, client *Client) (rootfsCaptureGuest, guestcontrol.Response, error)
	recoverGuest  func(ctx context.Context, state *SandboxState, manifest artifacts.VMManifest, client *Client) (rootfsCaptureGuest, error)
	buildLease    func(state *SandboxState, client *Client, device *os.File, record captureRecord, journal *captureJournal) (rootfsCaptureLease, captureRecoveryTarget)
	preFlush      func(ctx context.Context, device *os.File, native bool, ociRoot, sandboxID string) error
	flush         func(device *os.File, native bool) error
	nativeID      func(device *os.File) (uint64, uint64, error)
	pidAbsent     func(pid int) (bool, error)
}

// VMMEngineConfig configures a Firecracker VMMEngine.
type VMMEngineConfig struct {
	Config           runtimecatalog.FirecrackerConfig
	PodUID           string
	OCIRoot          string
	StagingRoot      string
	InstanceStore    *FileInstanceStore
	RegistryProvider registryconfig.Provider
	RuntimeCgroups   *podcgroup.RuntimeManager
	NodeCleanup      nodecleanup.RuntimeProcessCleaner
	LocalStorage     *LocalFileStorage
	ReflinkQualified bool
	UpperCopyPolicy  *upperCopyPolicy

	Launcher               ProcessRunner
	NewClient              func(socketPath string) *Client
	WaitSocket             func(ctx context.Context, socketPath string, timeout time.Duration) error
	AlignJailKVM           func(hostPath, jailPath string) error
	VerifyBinaryVersion    func(ctx context.Context, binaryPath string) (string, error)
	Stat                   func(string) (os.FileInfo, error)
	KillProcess            func(pid int) error
	ProbeProcess           func(pid int) error
	SocketPeerPID          func(ctx context.Context, socketPath string) (int, error)
	SnapshotFree           func(string) int64
	SnapshotCapacityWait   time.Duration
	SpillFree              func(string) int64
	SpillTotal             func(string) int64
	ReadLiveMemoryBytes    func(sandboxID string, pid int) (int64, error)
	MaxConcurrentDumps     int
	SpillBudgetWait        time.Duration
	TriggerImageGC         func()
	ReclaimCheckpointBlobs func(ctx context.Context, minFree int64) error
	SyncGuestClock         func(ctx context.Context, sandboxID string, pid int, guestControl *artifacts.VMGuestControl, client *Client) error
	StageJailVolume        func(jailRoot string, index int, vol volumecontract.PreparedVolume) (string, error)
	MountGuestVolumes      func(ctx context.Context, sandboxID string, pid int, guestControl *artifacts.VMGuestControl, client *Client, volumes []guestcontrol.VolumeSpec, expectEntrypointRestart bool) error
	QuiesceGuestVolumes    func(ctx context.Context, sandboxID string, pid int, guestControl *artifacts.VMGuestControl, client *Client, action guestcontrol.VolumeQuiesceAction, lease time.Duration) (guestcontrol.VolumeQuiesceResult, error)
	RunFSBVM               FSBVMCommandRunner
	ProbeRemoteBlobs       func(ctx context.Context, repository string, blobs []oci.Descriptor) (bool, error)
	WriteVMMetadataPayload func(file *os.File, payload []byte) error
	RootfsCaptureHooks     *rootfsCaptureHooks
	PauseOptimizeHooks     *pauseOptimizeHooks
}

type trackedVM struct {
	proc       Process
	pid        int
	exited     bool
	done       chan struct{}
	apiAddress string
	binaryPath string
	jailerPath string
	jailRoot   string
	dir        string
	cgroupPath string
}

func (t *trackedVM) hasExited() bool {
	if t == nil {
		return false
	}
	if t.exited {
		return true
	}
	if t.done != nil {
		select {
		case <-t.done:
			return true
		default:
		}
	}
	return false
}

// VMMEngine implements directvm.VMM and directvm.VMMState for Firecracker,
// reusing Firecracker's launcher, REST client, snapshot restore/capture,
// capture journal, and jail cleanup primitives.
type VMMEngine struct {
	cfg            VMMEngineConfig
	ociRoot        string
	inspectTimeout time.Duration

	mu        sync.RWMutex
	instances map[string]*trackedVM

	kernelCacheMu sync.RWMutex
	kernelCache   map[string]cachedKernel

	spillBudget *spillBudget

	metadataWG sync.WaitGroup
}

// NewVMMEngine constructs a Firecracker VMMEngine with production defaults for
// any unset hooks.
func NewVMMEngine(cfg VMMEngineConfig) *VMMEngine {
	if cfg.LocalStorage == nil {
		cfg.LocalStorage = NewLocalFileStorage()
	}
	if cfg.Launcher == nil {
		cfg.Launcher = ExecProcessRunner{}
	}
	if cfg.NewClient == nil {
		cfg.NewClient = NewClient
	}
	if cfg.WaitSocket == nil {
		cfg.WaitSocket = waitForAPISocket
	}
	if cfg.AlignJailKVM == nil {
		cfg.AlignJailKVM = defaultAlignJailKVM
	}
	if cfg.VerifyBinaryVersion == nil {
		cfg.VerifyBinaryVersion = firecrackervmm.BinaryVersion
	}
	if cfg.Stat == nil {
		cfg.Stat = os.Stat
	}
	if cfg.KillProcess == nil {
		cfg.KillProcess = killPID
	}
	if cfg.ProbeProcess == nil {
		cfg.ProbeProcess = pidAlive
	}
	if cfg.SocketPeerPID == nil {
		cfg.SocketPeerPID = captureSocketPID
	}
	if cfg.SyncGuestClock == nil {
		cfg.SyncGuestClock = syncGuestClockForVM
	}
	if cfg.StageJailVolume == nil {
		cfg.StageJailVolume = stageJailVolume
	}
	if cfg.MountGuestVolumes == nil {
		cfg.MountGuestVolumes = mountGuestVolumesForVM
	}
	if cfg.QuiesceGuestVolumes == nil {
		cfg.QuiesceGuestVolumes = quiesceGuestVolumesForVM
	}
	if cfg.WriteVMMetadataPayload == nil {
		cfg.WriteVMMetadataPayload = writeVMMetadataPayload
	}
	ociRoot := cfg.OCIRoot
	if ociRoot == "" {
		ociRoot = ociRootForPod(cfg.Config.StateRoot, cfg.PodUID)
	}
	return &VMMEngine{
		cfg:         cfg,
		ociRoot:     ociRoot,
		instances:   make(map[string]*trackedVM),
		kernelCache: make(map[string]cachedKernel),
		spillBudget: newSpillBudget(cfg.MaxConcurrentDumps, cfg.SpillBudgetWait, cfg.SpillFree, cfg.SpillTotal),
	}
}

// NotifySpillFreed wakes any snapshot dump waiting on /spill headroom after a
// spill directory is removed (for example after OCI pack or staging cleanup).
func (e *VMMEngine) NotifySpillFreed() {
	if e != nil && e.spillBudget != nil {
		e.spillBudget.NotifyFreed()
	}
}

func (e *VMMEngine) spillPrecheckCapacity(root string) int64 {
	if e == nil || e.spillBudget == nil {
		return stagingFree(root)
	}
	return e.spillBudget.potentialCapacity(root)
}

// Start launches a cold-boot or RootfsOnly Firecracker microVM, verifies the
// selected VMM binary version, configures machine/boot/disk/network/vsock, and
// waits until the instance reaches Running. Any failure terminates the launched
// process so no zombie leaks.
func (e *VMMEngine) Start(ctx context.Context, spec directvm.VMStartSpec) (resultErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	sandboxID := spec.VM.Identity.SandboxUID
	if err := validateSandboxID(sandboxID); err != nil {
		return err
	}

	started := false
	var (
		launchedProc    Process
		dir             string
		jailRoot        string
		binaryPath      string
		jailerPath      string
		expectedVersion string
	)
	defer func() {
		if started {
			return
		}
		pid := 0
		if launchedProc != nil {
			pid = launchedProc.PID()
			e.killAndWaitProcess(sandboxID, launchedProc)
		} else {
			e.markUnlaunchedExited(sandboxID, dir)
		}
		if jailRoot != "" {
			_ = removeJailRootDir(e.cfg.Config.StateRoot, binaryPath, jailerPath, sandboxID)
		}
		klog.FromContext(ctx).Error(resultErr, "firecracker VMM start failed; rolled back process",
			"sandboxUID", sandboxID, "runtimeInstanceID", spec.VM.Identity.RuntimeInstanceID,
			"pid", pid, "vmmVersion", expectedVersion)
	}()

	if strings.TrimSpace(spec.Disk.Path) == "" {
		return fmt.Errorf("%w: root disk path is required", ErrInvalidConfig)
	}
	kernelSource := spec.Boot.KernelPath
	if kernelSource == "" {
		kernelSource = e.cfg.Config.KernelPath
	}
	if strings.TrimSpace(kernelSource) == "" {
		return fmt.Errorf("%w: boot kernel path is required", ErrInvalidConfig)
	}
	if spec.Slot.GuestTap == "" {
		return fmt.Errorf("%w: slot %s has no pre-provisioned guest tap", ErrNetworkUnavailable, spec.Slot.ID)
	}
	if err := validateBootGuestNetwork(ctx, spec); err != nil {
		return err
	}
	if err := validateStartSpecVolumes(spec); err != nil {
		return err
	}

	var err error
	binaryPath, jailerPath, expectedVersion, err = e.resolveAndVerifyVMM(ctx, spec.Boot)
	if err != nil {
		return err
	}

	dir, err = e.ensureVMDir(spec.VM)
	if err != nil {
		return err
	}
	pinnedKernel := filepath.Join(dir, "boot-kernel")
	_ = os.Remove(pinnedKernel)
	pinnedSHA, err := pinBootKernelCached(&e.kernelCacheMu, &e.kernelCache, e.cfg.Config.StateRoot, kernelSource, pinnedKernel)
	if err != nil {
		return fmt.Errorf("pin boot kernel %q: %w", kernelSource, err)
	}
	if spec.Boot.KernelSHA256 != "" && pinnedSHA != spec.Boot.KernelSHA256 {
		_ = os.Remove(pinnedKernel)
		return fmt.Errorf("%w: pinned boot kernel digest %s does not match prepared digest %s",
			ErrInvalidConfig, pinnedSHA, spec.Boot.KernelSHA256)
	}
	defer os.Remove(pinnedKernel)

	driveName := rootfsDriveNameForSpec(spec.Boot, spec.Disk)
	var (
		apiAddress  string
		logDir      string
		kernelAPI   string
		driveForAPI string
	)
	if jailerPath != "" {
		jailRoot, apiAddress, err = e.prepareStartJail(sandboxID, binaryPath, jailerPath, spec.Disk.Path, pinnedKernel, driveName)
		if err != nil {
			return err
		}
		logDir = jailRoot
		kernelAPI = jailerChrootRootfsKernel
		driveForAPI = driveName
	} else {
		apiAddress = e.directControlEndpoint(spec.VM, dir)
		_ = os.Remove(apiAddress)
		driveForAPI, err = e.prepareDirectDrive(dir, spec.Disk.Path, driveName)
		if err != nil {
			return err
		}
		logDir = dir
		kernelAPI = pinnedKernel
	}

	volumeDrivePaths, err := e.stageVolumeDrives(jailRoot, spec.Volumes)
	if err != nil {
		return err
	}

	var client *Client
	launchedProc, client, err = e.launchAndDialVMM(ctx, spec, launchVMMParams{
		binaryPath:      binaryPath,
		jailerPath:      jailerPath,
		expectedVersion: expectedVersion,
		jailRoot:        jailRoot,
		apiAddress:      apiAddress,
		dir:             dir,
		logDir:          logDir,
	})
	if err != nil {
		return err
	}
	defer client.Close()

	manifest := e.buildColdBootManifest(spec)
	if err := e.configureAndBootColdVM(ctx, client, spec, manifest, kernelAPI, driveForAPI, jailRoot != "", volumeDrivePaths, launchedProc.PID()); err != nil {
		return err
	}

	e.publishVMMetadata(logDir, spec.VM.Identity)
	started = true
	return nil
}

func (e *VMMEngine) configureAndBootColdVM(
	ctx context.Context,
	client *Client,
	spec directvm.VMStartSpec,
	manifest artifacts.VMManifest,
	kernelAPI, driveForAPI string,
	jailed bool,
	volumeDrivePaths []string,
	pid int,
) error {
	if err := configureColdBootVM(ctx, client, &spec.Slot, manifest, kernelAPI, driveForAPI, jailed); err != nil {
		return err
	}
	if err := attachVolumeDrives(ctx, client, spec.Volumes, volumeDrivePaths); err != nil {
		return err
	}
	if err := client.Start(ctx); err != nil {
		return fmt.Errorf("start Firecracker instance: %w", err)
	}
	if _, err := waitVMRunning(ctx, client, e.bootTimeoutOrDefault()); err != nil {
		return err
	}
	return e.mountStartedVolumes(ctx, spec.VM.Identity.SandboxUID, pid, manifest.GuestControl, client, spec)
}

// Restore launches a Firecracker microVM and loads full vmstate + memory files
// for a Full template or private Checkpoint, preserving network overrides,
// optional dirty-page tracking, and best-effort guest clock synchronization.
func (e *VMMEngine) Restore(ctx context.Context, spec directvm.VMStartSpec, state directvm.VMStateFiles) (resultErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	sandboxID := spec.VM.Identity.SandboxUID
	if err := validateSandboxID(sandboxID); err != nil {
		return err
	}

	started := false
	vmResumed := false
	var (
		launchedProc    Process
		dir             string
		jailRoot        string
		binaryPath      string
		jailerPath      string
		expectedVersion string
	)
	defer func() {
		if started {
			return
		}
		resultErr = wrapPreResumeRestoreError(resultErr, vmResumed, spec)
		pid := 0
		if launchedProc != nil {
			pid = launchedProc.PID()
			e.killAndWaitProcess(sandboxID, launchedProc)
		} else {
			e.markUnlaunchedExited(sandboxID, dir)
		}
		if jailRoot != "" {
			_ = removeJailRootDir(e.cfg.Config.StateRoot, binaryPath, jailerPath, sandboxID)
		}
		klog.FromContext(ctx).Error(resultErr, "firecracker VMM restore failed; rolled back process",
			"sandboxUID", sandboxID, "runtimeInstanceID", spec.VM.Identity.RuntimeInstanceID,
			"pid", pid, "vmmVersion", expectedVersion)
	}()

	if strings.TrimSpace(spec.Disk.Path) == "" {
		return fmt.Errorf("%w: root disk path is required for restore", ErrInvalidConfig)
	}
	if strings.TrimSpace(state.StatePath) == "" || strings.TrimSpace(state.MemoryPath) == "" {
		return fmt.Errorf("%w: vmstate and memory paths are required for restore", ErrInvalidConfig)
	}
	if spec.Slot.GuestTap == "" {
		return fmt.Errorf("%w: slot %s has no pre-provisioned guest tap", ErrNetworkUnavailable, spec.Slot.ID)
	}
	if err := validateBootGuestNetwork(ctx, spec); err != nil {
		return err
	}
	if err := validateStartSpecVolumes(spec); err != nil {
		return err
	}

	var err error
	binaryPath, jailerPath, expectedVersion, err = e.resolveAndVerifyVMM(ctx, spec.Boot)
	if err != nil {
		return err
	}

	dir, err = e.ensureVMDir(spec.VM)
	if err != nil {
		return err
	}
	isOCI := isOCIBootSpec(spec.Boot, spec.Disk)
	driveName := rootfsDriveNameForSpec(spec.Boot, spec.Disk)

	var (
		apiAddress string
		logDir     string
	)
	if jailerPath != "" {
		jailRoot, apiAddress, err = e.prepareRestoreJail(sandboxID, binaryPath, jailerPath, spec.Disk.Path, state.StatePath, state.MemoryPath, driveName, isOCI)
		if err != nil {
			return err
		}
		logDir = jailRoot
	} else {
		apiAddress = e.directControlEndpoint(spec.VM, dir)
		_ = os.Remove(apiAddress)
		if _, err := e.prepareDirectDrive(dir, spec.Disk.Path, driveName); err != nil {
			return err
		}
		logDir = dir
	}

	volumeDrivePaths, err := e.stageVolumeDrives(jailRoot, spec.Volumes)
	if err != nil {
		return err
	}

	var client *Client
	launchedProc, client, err = e.launchAndDialVMM(ctx, spec, launchVMMParams{
		binaryPath:      binaryPath,
		jailerPath:      jailerPath,
		expectedVersion: expectedVersion,
		jailRoot:        jailRoot,
		apiAddress:      apiAddress,
		dir:             dir,
		logDir:          logDir,
	})
	if err != nil {
		return err
	}
	defer client.Close()

	trackDirtyPages := spec.Boot.EngineMetadata[EngineMetadataDirtyPagesTracked] == engineMetaBoolTrue
	if err := configureRestoreVM(ctx, client, &spec.Slot, state.StatePath, state.MemoryPath, jailRoot != "", trackDirtyPages); err != nil {
		return err
	}
	vmResumed = true
	if _, err := resumeVM(ctx, client, e.bootTimeoutOrDefault()); err != nil {
		return err
	}

	// Best-effort guest clock calibration after restore: a missing or older
	// helper never blocks restore. Run strictly before PUT /drives and
	// MountVolumes so slow journal replay or e2fsck never holds Service.mu
	// across clockSyncTimeout.
	guestControl := e.resolveGuestControlForRestore(spec)
	if clockErr := e.cfg.SyncGuestClock(ctx, sandboxID, launchedProc.PID(), guestControl, client); clockErr != nil {
		klog.FromContext(ctx).V(1).Info("firecracker guest clock sync skipped after restore",
			"sandboxUID", sandboxID, "runtimeInstanceID", spec.VM.Identity.RuntimeInstanceID,
			"pid", launchedProc.PID(), "err", clockErr)
	}

	if err := e.finalizeRestoredVolumes(ctx, sandboxID, launchedProc.PID(), guestControl, client, spec, volumeDrivePaths); err != nil {
		return err
	}

	e.publishVMMetadata(logDir, spec.VM.Identity)
	started = true
	return nil
}

func wrapPreResumeRestoreError(err error, vmResumed bool, spec directvm.VMStartSpec) error {
	if err == nil || vmResumed || spec.Boot.Kind != directvm.BootKindCheckpoint || len(spec.Volumes) == 0 {
		return err
	}
	return fmt.Errorf("%w: %w", directvm.ErrRestoreBeforeVMResume, err)
}

// Inspect probes the Firecracker API endpoint and persisted capture journal.
// Fail-closed invariant: an unreachable control endpoint or ambiguous response
// reports VMProcessExited ONLY when process exit (and empty leaf cgroup, when
// configured) is explicitly proven; otherwise it returns VMProcessUnknown.
func (e *VMMEngine) Inspect(ctx context.Context, vm directvm.VMRef, expected directvm.BootParameters) (directvm.VMObservation, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return directvm.VMObservation{State: directvm.VMProcessUnknown, Message: err.Error()}, err
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		timeout := e.inspectTimeout
		if timeout <= 0 {
			timeout = defaultVMMInspectTimeout
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	sandboxID := vm.Identity.SandboxUID
	if err := validateSandboxID(sandboxID); err != nil {
		return directvm.VMObservation{State: directvm.VMProcessUnknown, Message: err.Error()}, err
	}

	dir := e.resolveVMDir(vm)
	captureInFlight := false
	if dir != "" && checkCaptureFenceInDir(dir, sandboxID) != nil {
		captureInFlight = true
	}

	tracked, hasTracked := e.getTracked(sandboxID)
	var persisted *SandboxState
	if dir != "" {
		if st, err := loadState(dir); err == nil {
			persisted = st
		}
	}

	pid := 0
	if hasTracked && tracked.pid > 0 {
		pid = tracked.pid
	} else if persisted != nil && persisted.PID > 0 {
		pid = persisted.PID
	}

	endpoint := e.resolveControlEndpoint(vm, dir, persisted, tracked)
	var apiErr error
	if endpoint != "" {
		client := e.cfg.NewClient(endpoint)
		defer client.Close()
		vmState, err := client.VMState(ctx)
		if err == nil {
			switch vmState {
			case vmRunning:
				return e.inspectRunningVM(ctx, vm, expected, client, endpoint, pid, captureInFlight), nil
			case vmPaused:
				return directvm.VMObservation{
					State:           directvm.VMProcessPaused,
					CaptureInFlight: captureInFlight,
					PID:             pid,
					Message:         "firecracker VMM is paused",
				}, nil
			case "Not started", "NotStarted":
				return directvm.VMObservation{
					State:           directvm.VMProcessStarting,
					CaptureInFlight: captureInFlight,
					PID:             pid,
					Message:         fmt.Sprintf("firecracker VMM state is %q", vmState),
				}, nil
			default:
				msg := fmt.Sprintf("ambiguous firecracker VMM state %q", vmState)
				klog.FromContext(ctx).Info("firecracker VMM inspect degraded to unknown on ambiguous API response",
					"sandboxUID", sandboxID, "runtimeInstanceID", vm.Identity.RuntimeInstanceID,
					"pid", pid, "vmState", vmState)
				return directvm.VMObservation{
					State:           directvm.VMProcessUnknown,
					CaptureInFlight: captureInFlight,
					PID:             pid,
					Message:         msg,
				}, nil
			}
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return directvm.VMObservation{
				State:           directvm.VMProcessUnknown,
				CaptureInFlight: captureInFlight,
				PID:             pid,
				Message:         ctxErr.Error(),
			}, ctxErr
		}
		apiErr = err
	}

	if e.isExitConfirmed(sandboxID, pid, persisted, hasTracked, tracked) {
		return directvm.VMObservation{
			State:           directvm.VMProcessExited,
			CaptureInFlight: captureInFlight,
			PID:             0,
			Message:         "firecracker VMM process confirmed exited",
		}, nil
	}

	msg := "firecracker control endpoint unreachable and process exit is not confirmed"
	if apiErr != nil {
		msg = fmt.Sprintf("firecracker control endpoint unreachable (%v) and process exit is not confirmed", apiErr)
	}
	klog.FromContext(ctx).Info("firecracker VMM inspect degraded to unknown (fail-closed)",
		"sandboxUID", sandboxID, "runtimeInstanceID", vm.Identity.RuntimeInstanceID,
		"pid", pid, "endpoint", endpoint, "err", apiErr)
	return directvm.VMObservation{
		State:           directvm.VMProcessUnknown,
		CaptureInFlight: captureInFlight,
		PID:             pid,
		Message:         msg,
	}, nil
}

func (e *VMMEngine) inspectRunningVM(
	ctx context.Context,
	vm directvm.VMRef,
	expected directvm.BootParameters,
	client *Client,
	endpoint string,
	pid int,
	captureInFlight bool,
) directvm.VMObservation {
	sandboxID := vm.Identity.SandboxUID
	if pid <= 0 {
		recoveredPID, attrMsg := e.recoverRunningPID(ctx, sandboxID, endpoint)
		if recoveredPID <= 0 {
			klog.FromContext(ctx).Info("firecracker VMM running without attributed PID; keeping unverified",
				"sandboxUID", sandboxID, "runtimeInstanceID", vm.Identity.RuntimeInstanceID,
				"endpoint", endpoint, "message", attrMsg)
			return directvm.VMObservation{
				State:           directvm.VMProcessRunning,
				BootVerified:    false,
				CaptureInFlight: captureInFlight,
				PID:             0,
				Message:         attrMsg,
			}
		}
		pid = recoveredPID
	}
	verified, unknown, msg := e.verifyRunningBoot(ctx, client, expected)
	if unknown {
		klog.FromContext(ctx).Info("firecracker VMM inspect degraded to unknown during boot verification",
			"sandboxUID", sandboxID, "runtimeInstanceID", vm.Identity.RuntimeInstanceID,
			"pid", pid, "message", msg)
		return directvm.VMObservation{
			State:           directvm.VMProcessUnknown,
			CaptureInFlight: captureInFlight,
			PID:             pid,
			Message:         msg,
		}
	}
	return directvm.VMObservation{
		State:           directvm.VMProcessRunning,
		BootVerified:    verified,
		CaptureInFlight: captureInFlight,
		PID:             pid,
		Message:         msg,
	}
}

// Stop terminates the microVM process and proves exit before returning nil.
// Engine-private directories and jail roots are intentionally retained for
// Cleanup, which runs strictly after Action retirement.
func (e *VMMEngine) Stop(ctx context.Context, vm directvm.VMRef) error {
	if ctx == nil {
		ctx = context.Background()
	}
	sandboxID := vm.Identity.SandboxUID
	if err := validateSandboxID(sandboxID); err != nil {
		return err
	}

	dir := e.resolveVMDir(vm)
	tracked, hasTracked := e.getTracked(sandboxID)
	var persisted *SandboxState
	if dir != "" {
		if st, err := loadState(dir); err == nil {
			persisted = st
		}
	}

	pid := e.resolvedPID(persisted, tracked, hasTracked)
	cgroupExisted, err := e.terminateVMProcesses(ctx, vm, pid, hasTracked, tracked)
	if err != nil {
		return err
	}
	nodeCleanupVerified := false
	if e.cfg.NodeCleanup != nil {
		if err := e.cfg.NodeCleanup.EnsureRuntimeProcessesAbsent(ctx, runtimecatalog.ResidualProcessFirecracker, truncatedSandboxID(sandboxID)); err != nil {
			klog.FromContext(ctx).Error(err, "firecracker VMM stop failed node residual process verification",
				"sandboxUID", sandboxID, "runtimeInstanceID", vm.Identity.RuntimeInstanceID, "pid", pid)
			return fmt.Errorf("verify residual firecracker process absent for sandbox %s: %w", sandboxID, err)
		}
		nodeCleanupVerified = true
	}
	return e.confirmVMStopped(ctx, vm, dir, persisted, tracked, hasTracked, pid, cgroupExisted, nodeCleanupVerified)
}

func (e *VMMEngine) terminateVMProcesses(ctx context.Context, vm directvm.VMRef, pid int, hasTracked bool, tracked *trackedVM) (bool, error) {
	sandboxID := vm.Identity.SandboxUID
	if hasTracked && tracked.proc != nil && !tracked.hasExited() {
		if err := e.terminateTrackedHandle(ctx, sandboxID, tracked); err != nil {
			klog.FromContext(ctx).Error(err, "firecracker VMM stop could not confirm tracked process exit",
				"sandboxUID", sandboxID, "runtimeInstanceID", vm.Identity.RuntimeInstanceID, "pid", pid)
			return false, err
		}
	}
	if e.cfg.RuntimeCgroups != nil {
		pids, exists, err := e.cfg.RuntimeCgroups.SandboxProcesses(sandboxID)
		if err != nil {
			return false, fmt.Errorf("inspect sandbox %s cgroup processes: %w", sandboxID, err)
		}
		if exists {
			for _, p := range pids {
				if err := e.killPIDIgnoringGone(p); err != nil {
					return true, fmt.Errorf("kill firecracker PID %d in sandbox %s cgroup: %w", p, sandboxID, err)
				}
			}
			return true, nil
		}
	}
	// When no leaf cgroup exists (e.g., local mode or a legacy non-cgroup VM
	// taken over across upgrade), fall back to killing the recorded PID unless
	// the tracked child handle has already been reaped.
	if pid > 0 && !(hasTracked && e.isTrackedExited(sandboxID)) {
		if err := e.killPIDIgnoringGone(pid); err != nil {
			return false, fmt.Errorf("kill firecracker PID %d for sandbox %s: %w", pid, sandboxID, err)
		}
	}
	return false, nil
}

func (e *VMMEngine) confirmVMStopped(
	ctx context.Context,
	vm directvm.VMRef,
	dir string,
	persisted *SandboxState,
	tracked *trackedVM,
	hasTracked bool,
	pid int,
	cgroupExisted bool,
	nodeCleanupVerified bool,
) error {
	sandboxID := vm.Identity.SandboxUID
	if e.cfg.RuntimeCgroups != nil {
		if err := e.waitCgroupAbsent(ctx, sandboxID); err != nil {
			klog.FromContext(ctx).Error(err, "firecracker VMM stop could not confirm leaf cgroup empty",
				"sandboxUID", sandboxID, "runtimeInstanceID", vm.Identity.RuntimeInstanceID, "pid", pid)
			return err
		}
		if isCgroupManaged(persisted, tracked, cgroupExisted) {
			if hasTracked && !e.isTrackedExited(sandboxID) && pid > 0 {
				if err := e.waitPIDAbsent(ctx, pid); err != nil {
					return fmt.Errorf("confirm firecracker PID %d exited for sandbox %s: %w", pid, sandboxID, err)
				}
			}
			return nil
		}
	}
	if hasTracked && e.isTrackedExited(sandboxID) {
		return nil
	}
	if pid > 0 {
		if err := e.waitPIDAbsent(ctx, pid); err != nil {
			klog.FromContext(ctx).Error(err, "firecracker VMM stop could not confirm PID exit",
				"sandboxUID", sandboxID, "runtimeInstanceID", vm.Identity.RuntimeInstanceID, "pid", pid)
			return fmt.Errorf("confirm firecracker PID %d exited for sandbox %s: %w", pid, sandboxID, err)
		}
		return nil
	}
	if nodeCleanupVerified {
		return nil
	}
	return e.confirmUnattributedVMStopped(ctx, vm, dir, persisted, tracked)
}

// confirmUnattributedVMStopped handles Stop when no cgroup, NodeCleanup,
// exited tracked handle, or PID can confirm absence. An unreachable API socket
// never proves exit; only nonexistent state or a Preparing crash with no socket
// is treated as confirmed absent.
func (e *VMMEngine) confirmUnattributedVMStopped(
	ctx context.Context,
	vm directvm.VMRef,
	dir string,
	persisted *SandboxState,
	tracked *trackedVM,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	sandboxID := vm.Identity.SandboxUID
	endpoint := e.resolveControlEndpoint(vm, dir, persisted, tracked)
	endpointExists := false
	if endpoint != "" {
		if _, err := e.cfg.Stat(endpoint); err == nil {
			endpointExists = true
		}
	}
	if persisted != nil && persisted.Direct != nil &&
		persisted.Direct.Phase == directvm.InstancePhasePreparing && !endpointExists {
		return nil
	}
	dirExists := false
	if dir != "" {
		if _, err := os.Stat(dir); err == nil {
			dirExists = true
		}
	}
	if persisted == nil && !endpointExists && !dirExists {
		return nil
	}
	if endpoint != "" {
		client := e.cfg.NewClient(endpoint)
		defer client.Close()
		if _, err := client.VMState(ctx); err == nil {
			err := fmt.Errorf("firecracker control endpoint %s still responding without known PID", endpoint)
			klog.FromContext(ctx).Error(err, "firecracker VMM stop could not confirm exit",
				"sandboxUID", sandboxID, "runtimeInstanceID", vm.Identity.RuntimeInstanceID)
			return err
		}
	}
	err := fmt.Errorf("cannot confirm firecracker process absent for sandbox %s without cgroup, node cleanup, or PID", sandboxID)
	klog.FromContext(ctx).Error(err, "firecracker VMM stop keeping unattributed attempt fenced",
		"sandboxUID", sandboxID, "runtimeInstanceID", vm.Identity.RuntimeInstanceID, "endpoint", endpoint)
	return err
}

// Cleanup removes engine-private jail roots, control sockets, temporary files,
// and in-memory process tracking strictly after confirmed exit and Action
// retirement. It leaves meta.json (owned by InstanceStore) and rootfs.img
// (owned by InstanceStorage) intact, and is idempotent when already removed.
func (e *VMMEngine) Cleanup(_ context.Context, vm directvm.VMRef) error {
	sandboxID := vm.Identity.SandboxUID
	if err := validateSandboxID(sandboxID); err != nil {
		return err
	}

	tracked, hasTracked := e.popTracked(sandboxID)
	dir := e.resolveVMDir(vm)
	if dir == "" && hasTracked {
		dir = tracked.dir
	}

	var persisted *SandboxState
	if !hasTracked && dir != "" {
		if st, err := loadState(dir); err == nil {
			persisted = st
		}
	}

	binaryPath, jailerPath := e.resolveVMMPaths(persisted, tracked)

	var errs []error
	if jailerPath != "" {
		if err := removeJailRootDir(e.cfg.Config.StateRoot, binaryPath, jailerPath, sandboxID); err != nil {
			errs = append(errs, fmt.Errorf("remove jail root for sandbox %s: %w", sandboxID, err))
		}
	}

	socketCandidates := make([]string, 0, 6)
	if vm.ControlEndpoint != "" {
		socketCandidates = append(socketCandidates, vm.ControlEndpoint)
	}
	if hasTracked && tracked.apiAddress != "" {
		socketCandidates = append(socketCandidates, tracked.apiAddress)
	}
	if persisted != nil && persisted.APIAddress != "" {
		socketCandidates = append(socketCandidates, persisted.APIAddress)
	}
	if dir != "" {
		socketCandidates = append(socketCandidates,
			filepath.Join(dir, "vmm.sock"),
			filepath.Join(dir, "api.sock"),
			filepath.Join(dir, "guest-control.sock"),
			filepath.Join(dir, "boot-kernel"),
			filepath.Join(dir, processLogName),
			filepath.Join(dir, vmMetadataName),
		)
		// Remove rootfs.dev only when it is an engine-created symlink.
		devLink := filepath.Join(dir, rootfsDeviceName)
		if info, err := os.Lstat(devLink); err == nil && info.Mode()&os.ModeSymlink != 0 {
			socketCandidates = append(socketCandidates, devLink)
		}
	}

	seen := make(map[string]struct{}, len(socketCandidates))
	for _, path := range socketCandidates {
		if path == "" {
			continue
		}
		cleaned := filepath.Clean(path)
		if _, dup := seen[cleaned]; dup {
			continue
		}
		seen[cleaned] = struct{}{}
		if err := os.Remove(cleaned); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, fmt.Errorf("remove engine file %q: %w", cleaned, err))
		}
	}
	return errors.Join(errs...)
}

// Capture stages either a Full/Checkpoint VM state dump or a quiesced
// RootfsOnly cut into spec.StagingDir. Capacity checks run before pausing,
// spillBudget coordinates concurrent Full dump windows without oversubscribing
// /spill, and every in-process failure resumes the source VM before returning.
func (e *VMMEngine) Capture(ctx context.Context, spec directvm.CaptureSpec) (directvm.BootArtifact, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := validateSandboxID(spec.VM.Identity.SandboxUID); err != nil {
		return directvm.BootArtifact{}, err
	}
	if err := validateSandboxID(spec.SnapshotID); err != nil {
		return directvm.BootArtifact{}, fmt.Errorf("%w: invalid snapshot id %q", ErrInvalidConfig, spec.SnapshotID)
	}
	if strings.TrimSpace(spec.StagingDir) == "" {
		return directvm.BootArtifact{}, fmt.Errorf("%w: capture staging directory is required", ErrInvalidConfig)
	}
	mode := fastletapi.NormalizeSnapshotMode(spec.Mode)
	switch mode {
	case fastletapi.SnapshotModeRootfsOnly:
		return e.captureRootfsOnly(ctx, spec)
	case fastletapi.SnapshotModeFull:
		return e.captureFull(ctx, spec)
	default:
		return directvm.BootArtifact{}, fmt.Errorf("%w: unsupported capture mode %q", ErrInvalidConfig, spec.Mode)
	}
}

// RecoverCapture reconciles an interrupted capture journal (RootfsOnly) or a
// paused microVM left behind by a crash during Full/Checkpoint capture.
func (e *VMMEngine) RecoverCapture(ctx context.Context, vm directvm.VMRef) error {
	if ctx == nil {
		ctx = context.Background()
	}
	sandboxID := vm.Identity.SandboxUID
	if err := validateSandboxID(sandboxID); err != nil {
		return err
	}
	dir := e.resolveVMDir(vm)
	if dir == "" {
		return fmt.Errorf("%w: sandbox directory is required for capture recovery", ErrInvalidConfig)
	}

	journalDir := filepath.Join(dir, "rootfs-capture")
	if _, err := os.Lstat(journalDir); err == nil {
		return e.recoverRootfsCaptureJournal(ctx, vm, dir, journalDir)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	// No rootfs-capture journal: check if a Full/Checkpoint dump left the VM paused.
	tracked, hasTracked := e.getTracked(sandboxID)
	var persisted *SandboxState
	if st, err := loadState(dir); err == nil {
		persisted = st
	}
	endpoint := e.resolveControlEndpoint(vm, dir, persisted, tracked)
	if endpoint == "" {
		return nil
	}
	client := e.cfg.NewClient(endpoint)
	defer client.Close()
	vmState, err := client.VMState(ctx)
	if err != nil {
		pid := e.resolvedPID(persisted, tracked, hasTracked)
		if e.isExitConfirmed(sandboxID, pid, persisted, hasTracked, tracked) {
			return nil
		}
		return fmt.Errorf("inspect paused VMM during capture recovery: %w", err)
	}
	if vmState != vmPaused {
		return nil
	}
	if _, err := resumeVM(ctx, client, e.bootTimeoutOrDefault()); err != nil {
		klog.FromContext(ctx).Error(err, "firecracker capture recovery failed to resume paused VMM",
			"sandboxUID", sandboxID, "runtimeInstanceID", vm.Identity.RuntimeInstanceID)
		return err
	}
	if persisted != nil {
		if manifest, ok, mErr := resumeSourceManifest(e.cfg.Config.StateRoot, e.ociRoot, persisted); mErr == nil && ok {
			_ = e.cfg.SyncGuestClock(ctx, sandboxID, e.resolvedPID(persisted, tracked, hasTracked), manifest.GuestControl, client)
		}
		if sandboxHasRWOVolumes(nil, persisted) {
			e.thawRWVolumesForStateBestEffort(ctx, sandboxID, persisted, endpoint, client)
		}
	}
	return nil
}

// Close terminates all tracked microVM processes managed by this engine.
// Repeated calls are safe and idempotent.
func (e *VMMEngine) Close() error {
	e.mu.Lock()
	snapshot := make(map[string]*trackedVM, len(e.instances))
	for id, inst := range e.instances {
		snapshot[id] = inst
		delete(e.instances, id)
	}
	e.mu.Unlock()

	var errs []error
	for _, inst := range snapshot {
		if inst != nil && inst.proc != nil && !inst.hasExited() {
			if err := inst.proc.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) && !errors.Is(err, syscall.ESRCH) {
				errs = append(errs, err)
			}
		}
	}
	e.metadataWG.Wait()
	return errors.Join(errs...)
}

// --- Full / Checkpoint capture ---

func (e *VMMEngine) captureFull(ctx context.Context, spec directvm.CaptureSpec) (directvm.BootArtifact, error) {
	sandboxID := spec.VM.Identity.SandboxUID
	dir := e.resolveVMDir(spec.VM)
	state, err := loadState(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return directvm.BootArtifact{}, fmt.Errorf("%w: %s", runtimecontract.ErrSandboxNotFound, sandboxID)
		}
		return directvm.BootArtifact{}, err
	}
	sourceRef, err := restoreReference(state.Config.Desired)
	if err != nil {
		return directvm.BootArtifact{}, err
	}
	isOCI := isOCICheckpointOrTemplateRef(sourceRef) || spec.Disk.Ref.Provider == ArtifactProviderOCI

	kind := spec.Kind
	if kind == "" {
		kind = fastletapi.SnapshotKindTemplate
	}
	if sandboxHasAnyVolumes(spec.Volumes, state) {
		if kind != fastletapi.SnapshotKindCheckpoint {
			return directvm.BootArtifact{}, fmt.Errorf("%w: Full snapshots are not supported for volume-attached sandboxes", runtimecontract.ErrSnapshotUnsupported)
		}
		if !spec.KeepPaused {
			return directvm.BootArtifact{}, fmt.Errorf("%w: checkpoint snapshot of volume-attached sandbox requires KeepPaused=true", runtimecontract.ErrSnapshotUnsupported)
		}
	}
	if !isOCI && kind == fastletapi.SnapshotKindTemplate && spec.TemplateName == "" {
		return directvm.BootArtifact{}, fmt.Errorf("%w: templateName is required for a native template snapshot", ErrInvalidConfig)
	}

	tracked, hasTracked := e.getTracked(sandboxID)
	binaryPath, jailerPath := e.resolveVMMPaths(state, tracked)
	binaryName := filepath.Base(binaryPath)
	jailed := jailerPath != ""

	plan := dumpPlan{
		identity:         &spec.VM.Identity,
		snapshotIdentity: spec.SnapshotIdentity,
		templateName:     spec.TemplateName,
		stateRoot:        e.cfg.Config.StateRoot,
		binaryName:       binaryName,
		sandboxID:        sandboxID,
		snapshotID:       spec.SnapshotID,
		sandboxDir:       dir,
		staging:          spec.StagingDir,
		jailed:           jailed,
		bootTimeout:      e.bootTimeoutOrDefault(),
		spillRoot:        e.snapshotSpillRoot(),
		ociSnapshot:      isOCI,
		keepPaused:       spec.KeepPaused,
		freezeRWVolumes:  kind == fastletapi.SnapshotKindCheckpoint && sandboxHasRWOVolumes(spec.Volumes, state),
	}

	endpoint := e.resolveControlEndpoint(spec.VM, dir, state, tracked)
	if endpoint == "" {
		return directvm.BootArtifact{}, fmt.Errorf("%w: sandbox state carries no API socket", ErrInvalidConfig)
	}

	// Resolve and validate any Diff snapfiles parent BEFORE the pre-dump
	// capacity gate so a fallback to Full (for example after a failed remote
	// parent HEAD probe) reserves the Full StateRoot footprint before pausing.
	var (
		prevalidatedDiff *resolvedDiffCandidate
		diffEligiblePtr  *bool
	)
	if isOCI {
		if err := os.MkdirAll(plan.staging, 0o750); err != nil {
			return directvm.BootArtifact{}, err
		}
		prevalidatedDiff = e.prepareDiffSnapshotParent(ctx, &plan, state)
		eligible := prevalidatedDiff != nil
		diffEligiblePtr = &eligible
	}

	// Capacity gate strictly before pausing the VM.
	var (
		precheckNeed       int64
		assumedSpillDirect bool
		assumedDiff        bool
		precheckMemBytes   int64
	)
	if need, spillDirectAssumed, diffAssumed, memBytes, fpErr := dumpFootprintForCaptureWithDiff(e.cfg.Config.StateRoot, e.ociRoot, plan, e.cfg.Stat, e.spillPrecheckCapacity, diffEligiblePtr); fpErr == nil {
		precheckNeed = need
		assumedSpillDirect = spillDirectAssumed
		assumedDiff = diffAssumed
		precheckMemBytes = memBytes
		if capErr := ensureStagingSpaceWith(ctx, e.cfg.Config.StateRoot, need, e.cfg.SnapshotFree, e.cfg.SnapshotCapacityWait, e.cfg.TriggerImageGC, e.cfg.ReclaimCheckpointBlobs); capErr != nil {
			_ = os.RemoveAll(plan.staging)
			return directvm.BootArtifact{}, capErr
		}
	}

	// Best-effort pre-pause optimization runs strictly after capacity admission
	// (preserving zero-side-effect ErrInsufficientStorage rejection) and strictly
	// before dumpFullSnapshotWindow (avoiding spill-slot pinning and running
	// ahead of any OSEP-0037 quiesce_volumes(freeze) call).
	pid := e.resolvedPID(state, tracked, hasTracked)
	preOptimizeRSSBytes, optErr := e.maybeOptimizeCapture(ctx, spec, kind, sandboxID, state, pid, endpoint, prevalidatedDiff != nil)
	if optErr != nil {
		_ = os.RemoveAll(plan.staging)
		return directvm.BootArtifact{}, optErr
	}

	if err := e.dumpFullSnapshotWindow(ctx, &plan, state, pid, preOptimizeRSSBytes, spec.Disk.Path, endpoint, isOCI, precheckNeed, precheckMemBytes, assumedSpillDirect, assumedDiff, prevalidatedDiff); err != nil {
		plan.cleanupSpill()
		e.NotifySpillFreed()
		_ = os.RemoveAll(plan.staging)
		return directvm.BootArtifact{}, err
	}

	if capErr := e.ensurePostDumpPackCapacity(ctx, plan, isOCI); capErr != nil {
		plan.cleanupSpill()
		e.NotifySpillFreed()
		_ = os.RemoveAll(plan.staging)
		if plan.keepPaused {
			capErr = e.rollbackPausedCaptureEndpoint(ctx, endpoint, &plan, state, capErr)
		}
		return directvm.BootArtifact{}, capErr
	}

	vmstatePath := plan.vmstateFilePath()
	memoryPath := plan.memoryFilePath()
	sizeBytes, err := assembleSnapshotManifestWithFiles(plan.stateRoot, e.ociRoot, plan.staging, plan.sandboxDir, kind, vmstatePath, memoryPath)
	if err != nil {
		plan.cleanupSpill()
		e.NotifySpillFreed()
		_ = os.RemoveAll(plan.staging)
		if plan.keepPaused {
			err = e.rollbackPausedCaptureEndpoint(ctx, endpoint, &plan, state, err)
		}
		return directvm.BootArtifact{}, err
	}

	provider := ArtifactProviderNative
	rootfsRef := filepath.Join(plan.staging, publishedRootfsName)
	if isOCI {
		provider = ArtifactProviderOCI
		rootfsRef = sourceRef
	}
	return directvm.BootArtifact{
		SnapshotID:       spec.SnapshotID,
		SnapshotIdentity: cloneSnapshotIdentityPtr(spec.SnapshotIdentity),
		Kind:             kind,
		TemplateName:     spec.TemplateName,
		Mode:             fastletapi.SnapshotModeFull,
		StagingDir:       plan.staging,
		Rootfs: directvm.ArtifactRef{
			Ref:      rootfsRef,
			Provider: provider,
			Mode:     fastletapi.SnapshotModeFull,
		},
		StateFiles: &directvm.VMStateFiles{
			StatePath:  vmstatePath,
			MemoryPath: memoryPath,
		},
		SizeBytes:      sizeBytes,
		ResourceLimits: admittedResourceLimits(state.Config.Limits),
	}, nil
}

type dumpTargets struct {
	rootfs        string
	vmstateTarget string
	memoryTarget  string
	spillDir      string
	jailDumpDir   string
}

func resolveFullDumpTargets(plan *dumpPlan, diskPath, spillDir string, isOCI bool) (dumpTargets, error) {
	plan.spilled = spillDir != ""

	rootfs := diskPath
	if rootfs == "" {
		rootfs = filepath.Join(plan.sandboxDir, instanceRootfsName)
	}
	vmstateTarget := filepath.Join(plan.staging, vmstateSnapshotName)
	memoryTarget := filepath.Join(plan.staging, memorySnapshotName)
	if plan.spilled && !plan.jailed {
		vmstateTarget = filepath.Join(spillDir, jailedDumpVMStateName)
		memoryTarget = filepath.Join(spillDir, jailedDumpMemoryName)
	}
	jailDumpDir := ""
	if plan.jailed {
		rootfs = filepath.Join(plan.jailRoot(), rootfsImageName)
		if isOCI {
			rootfs = filepath.Join(plan.jailRoot(), rootfsDeviceName)
		}
		jailDumpDir = filepath.Join(plan.jailRoot(), jailerSnapshotDumpDir)
		if err := os.MkdirAll(jailDumpDir, 0o750); err != nil {
			return dumpTargets{}, err
		}
		if plan.spilled {
			if _, err := os.Stat(filepath.Join(plan.jailRoot(), jailerSpillDirName, plan.snapshotID)); err != nil {
				plan.spilled = false
				_ = os.RemoveAll(spillDir)
				spillDir = ""
			}
		}
		if plan.spilled {
			vmstateTarget = filepath.ToSlash(filepath.Join("/", jailerSpillDirName, plan.snapshotID, jailedDumpVMStateName))
			memoryTarget = filepath.ToSlash(filepath.Join("/", jailerSpillDirName, plan.snapshotID, jailedDumpMemoryName))
		} else {
			vmstateTarget = filepath.ToSlash(filepath.Join("/", jailerSnapshotDumpDir, jailedDumpVMStateName))
			memoryTarget = filepath.ToSlash(filepath.Join("/", jailerSnapshotDumpDir, jailedDumpMemoryName))
		}
	}
	if plan.spilled {
		plan.spillDir = spillDir
	} else {
		plan.spillDir = ""
	}
	return dumpTargets{
		rootfs:        rootfs,
		vmstateTarget: vmstateTarget,
		memoryTarget:  memoryTarget,
		spillDir:      spillDir,
		jailDumpDir:   jailDumpDir,
	}, nil
}

func (e *VMMEngine) readLiveSandboxMemoryBytes(sandboxID string, state *SandboxState, pid int) (int64, bool) {
	if e.cfg.ReadLiveMemoryBytes != nil {
		if n, err := e.cfg.ReadLiveMemoryBytes(sandboxID, pid); err == nil && n > 0 {
			return n, true
		}
		return 0, false
	}
	if pid > 0 {
		if rss, err := readProcStatmRSSBytes(pid); err == nil && rss > 0 {
			if rss > math.MaxInt64 {
				return math.MaxInt64, true
			}
			return int64(rss), true
		}
	}
	if e.cfg.RuntimeCgroups != nil && sandboxID != "" {
		if stat, err := e.cfg.RuntimeCgroups.ReadSandboxMemoryStat(sandboxID); err == nil && stat.CurrentBytes > 0 {
			if stat.CurrentBytes > math.MaxInt64 {
				return math.MaxInt64, true
			}
			return int64(stat.CurrentBytes), true
		}
	}
	if state != nil && state.Direct != nil && state.Direct.CgroupPath != "" {
		if cur, err := readCgroupMemoryCurrentBytes(state.Direct.CgroupPath); err == nil && cur > 0 {
			return cur, true
		}
	}
	return 0, false
}

func (e *VMMEngine) acquireFullDumpSlot(
	ctx context.Context,
	plan *dumpPlan,
	state *SandboxState,
	pid int,
	preOptimizeRSSBytes int64,
	diffEligible bool,
) (spillAcquireResult, string, int64, error) {
	wantSpill := false
	candidateSpillDir := ""
	var memBytes, need, fullNeed int64
	preFallbackReason := ""

	if plan.spillRoot != "" {
		if err := validateSandboxID(plan.snapshotID); err != nil {
			preFallbackReason = "invalid_snapshot_id"
		} else if parsedMem, ok := spillMemoryBytes(state.Config.Limits.Memory); !ok {
			preFallbackReason = "invalid_memory_limit"
		} else if plan.jailed {
			if info, statErr := os.Stat(filepath.Join(plan.jailRoot(), jailerSpillDirName)); statErr != nil || !info.IsDir() {
				preFallbackReason = "jail_mount_missing"
			} else {
				wantSpill = true
				memBytes = parsedMem
				fullNeed = spillNeedBytes(memBytes)
				need = fullNeed
				candidateSpillDir = filepath.Join(plan.spillRoot, plan.snapshotID)
			}
		} else {
			wantSpill = true
			memBytes = parsedMem
			fullNeed = spillNeedBytes(memBytes)
			need = fullNeed
			candidateSpillDir = filepath.Join(plan.spillRoot, plan.snapshotID)
		}
	}

	if wantSpill && diffEligible {
		liveBytes, ok := e.readLiveSandboxMemoryBytes(plan.sandboxID, state, pid)
		// Pre-pause FPR (MADV_DONTNEED) lowers post-optimize host RSS without
		// clearing earlier KVM dirty-bitmap bits, so keep the pre-FPR RSS floor.
		if preOptimizeRSSBytes > liveBytes {
			liveBytes = preOptimizeRSSBytes
			ok = true
		}
		if ok {
			need = diffSpillNeedBytes(memBytes, liveBytes)
		}
	}

	acquired, err := e.spillBudget.acquire(ctx, wantSpill, plan.spillRoot, need)
	if err != nil {
		return spillAcquireResult{}, "", 0, err
	}
	if acquired.fallbackReason == "" && preFallbackReason != "" {
		acquired.fallbackReason = preFallbackReason
	}

	spillDir := ""
	if acquired.spilled {
		if mkErr := os.MkdirAll(candidateSpillDir, 0o750); mkErr != nil {
			// Release the spill-byte reservation and re-acquire a plain dump
			// slot so fallback to StateRoot never holds phantom spill bytes.
			acquired.reservation.Release()
			acquired, err = e.spillBudget.acquire(ctx, false, "", 0)
			if err != nil {
				return spillAcquireResult{}, "", 0, err
			}
			acquired.fallbackReason = "spill_mkdir_failed"
		} else {
			spillDir = candidateSpillDir
		}
	} else if wantSpill {
		klog.InfoS("firecracker snapshot spill area unavailable, falling back to staging dump",
			"spillRoot", plan.spillRoot, "needBytes", need, "waitMs", acquired.waitDuration.Milliseconds(), "reason", acquired.fallbackReason)
	}
	return acquired, spillDir, fullNeed, nil
}

func (e *VMMEngine) recheckFallbackStateRootCapacity(
	ctx context.Context,
	acquired *spillAcquireResult,
	precheckNeed, precheckMemBytes int64,
	assumedSpillDirect *bool,
) error {
	if !*assumedSpillDirect || precheckMemBytes <= 0 {
		return nil
	}
	// Release the dump slot before waiting on StateRoot GC/reclaim so
	// fallback checks never pin a concurrent dump slot or pause the VM.
	acquired.reservation.Release()
	if capErr := ensureStagingSpaceWith(ctx, e.cfg.Config.StateRoot, precheckNeed+precheckMemBytes, e.cfg.SnapshotFree, e.cfg.SnapshotCapacityWait, e.cfg.TriggerImageGC, e.cfg.ReclaimCheckpointBlobs); capErr != nil {
		return capErr
	}
	fallbackReason := acquired.fallbackReason
	waitBefore := acquired.waitDuration
	next, acqErr := e.spillBudget.acquire(ctx, false, "", 0)
	if acqErr != nil {
		return acqErr
	}
	next.waitDuration += waitBefore
	if next.fallbackReason == "" {
		next.fallbackReason = fallbackReason
	}
	*acquired = next
	*assumedSpillDirect = false
	return nil
}

func (e *VMMEngine) recheckDiffToFullStateRootCapacity(
	ctx context.Context,
	plan dumpPlan,
	targets dumpTargets,
	precheckNeed, precheckMemBytes int64,
) error {
	if precheckMemBytes <= 0 {
		return nil
	}
	extraMem := 2 * precheckMemBytes
	if plan.spillDirect() && distinctFilesystems(targets.spillDir, e.cfg.Config.StateRoot) {
		extraMem = precheckMemBytes
	}
	return ensureStagingSpaceWith(
		ctx, e.cfg.Config.StateRoot, precheckNeed+extraMem,
		e.cfg.SnapshotFree, e.cfg.SnapshotCapacityWait, e.cfg.TriggerImageGC, e.cfg.ReclaimCheckpointBlobs,
	)
}

func (e *VMMEngine) prepareDiffSnapshotParent(ctx context.Context, plan *dumpPlan, state *SandboxState) *resolvedDiffCandidate {
	candidate, ok := selectDiffCandidateFromState(e.ociRoot, plan.sandboxID, state)
	if !ok {
		plan.diffFallbackReason = candidate.fallbackReason
		if candidate.fallbackReason != "" && candidate.fallbackReason != diffFallbackDisabled && candidate.fallbackReason != diffFallbackNoSnapfilesParent {
			klog.V(2).InfoS("falling back to full memory snapshot", "sandboxID", plan.sandboxID, "reason", candidate.fallbackReason)
		}
		return nil
	}
	probeFn := e.cfg.ProbeRemoteBlobs
	if probeFn == nil {
		probeFn = func(probeCtx context.Context, repository string, blobs []oci.Descriptor) (bool, error) {
			return probeRemoteSnapfilesBlobs(probeCtx, repository, blobs, e.cfg.RegistryProvider)
		}
	}
	ok, reason := pinAndVerifyDiffParent(ctx, e.cfg.Config.StateRoot, plan.staging, candidate, probeFn)
	if !ok {
		plan.diffFallbackReason = reason
		klog.V(2).InfoS("falling back to full memory snapshot; parent snapfiles unreachable", "sandboxID", plan.sandboxID, "reason", reason)
		return nil
	}
	return &candidate
}

func (e *VMMEngine) reacquireFullDumpSlotAfterDiffFallback(
	ctx context.Context,
	plan *dumpPlan,
	state *SandboxState,
	pid int,
	diskPath string,
	isOCI bool,
	acquired *spillAcquireResult,
) (dumpTargets, error) {
	// Diff unexpectedly degraded to Full after acquiring a tightened /spill
	// reservation. Release the diff slot and re-acquire for the full memory
	// footprint (falling back cleanly to StateRoot if /spill cannot hold it).
	prevWait := acquired.waitDuration
	acquired.reservation.Release()
	plan.cleanupSpill()
	plan.spilled = false
	e.NotifySpillFreed()

	next, nextSpillDir, _, acqErr := e.acquireFullDumpSlot(ctx, plan, state, pid, 0, false)
	if acqErr != nil {
		return dumpTargets{}, acqErr
	}
	next.waitDuration += prevWait
	*acquired = next

	targets, err := resolveFullDumpTargets(plan, diskPath, nextSpillDir, isOCI)
	if err != nil {
		return dumpTargets{}, err
	}
	if nextSpillDir != "" && !plan.spilled {
		acquired.reservation.ClearSpill()
		if acquired.fallbackReason == "" {
			acquired.fallbackReason = "jail_spill_invisible"
		}
	}
	if err := unlinkStaleDumpTargets(plan, targets.vmstateTarget, targets.memoryTarget, targets.spillDir, targets.jailDumpDir); err != nil {
		return dumpTargets{}, err
	}
	if plan.spilled && targets.spillDir != "" {
		acquired.reservation.EnableOnDiskTracking(targets.spillDir)
	}
	return targets, nil
}

func (e *VMMEngine) dumpFullSnapshotWindow(
	ctx context.Context,
	plan *dumpPlan,
	state *SandboxState,
	pid int,
	preOptimizeRSSBytes int64,
	diskPath, endpoint string,
	isOCI bool,
	precheckNeed, precheckMemBytes int64,
	assumedSpillDirect, assumedDiff bool,
	prevalidatedDiff *resolvedDiffCandidate,
) error {
	diffSpillEligible := isOCI &&
		prevalidatedDiff != nil &&
		plan.spillRoot != "" &&
		probeExistingOrAncestorSparseDir(plan.staging) &&
		probeExistingOrAncestorSparseDir(plan.spillRoot)

	acquired, spillDir, fullNeed, err := e.acquireFullDumpSlot(ctx, plan, state, pid, preOptimizeRSSBytes, diffSpillEligible)
	if err != nil {
		return err
	}
	releaseDumpSlot := func() {
		acquired.reservation.Release()
	}
	defer releaseDumpSlot()

	if spillDir == "" {
		if capErr := e.recheckFallbackStateRootCapacity(ctx, &acquired, precheckNeed, precheckMemBytes, &assumedSpillDirect); capErr != nil {
			return capErr
		}
	}

	if err := os.MkdirAll(plan.staging, 0o750); err != nil {
		return err
	}

	targets, err := resolveFullDumpTargets(plan, diskPath, spillDir, isOCI)
	if err != nil {
		return err
	}
	if spillDir != "" && !plan.spilled {
		acquired.reservation.ClearSpill()
		if acquired.fallbackReason == "" {
			acquired.fallbackReason = "jail_spill_invisible"
		}
		if capErr := e.recheckFallbackStateRootCapacity(ctx, &acquired, precheckNeed, precheckMemBytes, &assumedSpillDirect); capErr != nil {
			return capErr
		}
	}
	if err := unlinkStaleDumpTargets(plan, targets.vmstateTarget, targets.memoryTarget, targets.spillDir, targets.jailDumpDir); err != nil {
		return err
	}
	if plan.spilled && targets.spillDir != "" {
		acquired.reservation.EnableOnDiskTracking(targets.spillDir)
	}
	snapParent := resolveDiffSnapshotParentFor(e.ociRoot, plan, state, isOCI, targets.spillDir, targets.jailDumpDir, prevalidatedDiff)
	if plan.spilled && !plan.diffMemory && fullNeed > 0 && acquired.reservedBytes < fullNeed {
		targets, err = e.reacquireFullDumpSlotAfterDiffFallback(ctx, plan, state, pid, diskPath, isOCI, &acquired)
		if err != nil {
			return err
		}
	}
	if assumedDiff && !plan.diffMemory {
		if capErr := e.recheckDiffToFullStateRootCapacity(ctx, *plan, targets, precheckNeed, precheckMemBytes); capErr != nil {
			return capErr
		}
	}

	stagedRootfs := filepath.Join(plan.staging, publishedRootfsName)

	client := e.cfg.NewClient(endpoint)
	defer client.Close()
	pauseStarted := time.Now()
	dumpSpan := oteltrace.SpanFromContext(ctx)
	dumpSpan.SetAttributes(
		attribute.Bool("fast_sandbox.spilled", plan.spilled),
		attribute.Bool("fast_sandbox.jailed", plan.jailed),
		attribute.Bool("fast_sandbox.oci_root", isOCI),
		attribute.Bool("fast_sandbox.diff_memory", plan.diffMemory),
		attribute.Int64("fast_sandbox.spill_wait_ms", acquired.waitDuration.Milliseconds()),
		attribute.Int("fast_sandbox.spill_inflight_count", acquired.inflightCount),
		attribute.Int64("fast_sandbox.spill_inflight_bytes", acquired.inflightBytes),
		attribute.Bool("fast_sandbox.keep_paused", plan.keepPaused),
	)
	if acquired.fallbackReason != "" {
		dumpSpan.SetAttributes(attribute.String("fast_sandbox.spill_fallback_reason", acquired.fallbackReason))
	}
	if !plan.diffMemory && plan.diffFallbackReason != "" {
		dumpSpan.SetAttributes(attribute.String("fast_sandbox.diff_fallback_reason", plan.diffFallbackReason))
	}

	if err := e.pauseVMForFullSnapshotWindow(ctx, client, endpoint, plan, state, pauseStarted); err != nil {
		return err
	}

	// Clone native rootfs strictly after PauseVM so live guest writeback
	// (including a timed-out optimize_pause syncfs) cannot race the staged
	// disk against the paused memory snapshot.
	rootfsCloned := !isOCI && e.cfg.LocalStorage.cloneFunc()(targets.rootfs, stagedRootfs) == nil
	dumpSpan.SetAttributes(attribute.Bool("fast_sandbox.rootfs_cloned", rootfsCloned))

	dumpErr := e.executePausedDump(ctx, client, plan, state, &targets, diskPath, stagedRootfs, rootfsCloned, isOCI, snapParent, dumpSpan, acquired.reservation)
	return e.finishFullSnapshotWindow(ctx, client, endpoint, plan, state, targets, dumpSpan, pauseStarted, releaseDumpSlot, dumpErr)
}

func (e *VMMEngine) pauseVMForFullSnapshotWindow(
	ctx context.Context,
	client *Client,
	endpoint string,
	plan *dumpPlan,
	state *SandboxState,
	pauseStarted time.Time,
) error {
	if !plan.freezeRWVolumes {
		if err := client.Pause(ctx); err != nil {
			plan.pauseWindow = time.Since(pauseStarted)
			return fmt.Errorf("pause microVM: %w", err)
		}
		return nil
	}

	// Capture host monotonic time strictly before sending QuiesceVolumes("freeze")
	// as a conservative upper bound on the guest's autoThaw lease timer.
	freezeDeadline := time.Now().Add(volumeQuiesceFreezeLease)
	if err := e.freezeRWVolumesForPause(ctx, plan.sandboxID, state, endpoint, client); err != nil {
		plan.pauseWindow = time.Since(pauseStarted)
		return fmt.Errorf("freeze guest volumes before pause: %w", err)
	}
	if !time.Now().Before(freezeDeadline) {
		plan.pauseWindow = time.Since(pauseStarted)
		e.thawRWVolumesForStateBestEffort(ctx, plan.sandboxID, state, endpoint, client)
		return errors.New("volume freeze lease expired before microVM pause")
	}

	pauseCtx, cancelPause := context.WithDeadline(ctx, freezeDeadline)
	pauseErr := client.Pause(pauseCtx)
	cancelPause()
	if pauseErr != nil {
		plan.pauseWindow = time.Since(pauseStarted)
		causeErr := fmt.Errorf("pause microVM: %w", pauseErr)
		// If pauseCtx timed out after Firecracker already processed PATCH /vm,
		// rollbackPausedCaptureClient resumes and thaws the VM; only thaw
		// directly when the VM remained running so we never double-thaw or
		// block trying to thaw a still-paused VM.
		timeout := plan.bootTimeout
		if timeout <= 0 {
			timeout = e.bootTimeoutOrDefault()
		}
		inspectCtx, cancelInspect := context.WithTimeout(context.WithoutCancel(ctx), time.Duration(timeout)*time.Second)
		vmState, stateErr := client.VMState(inspectCtx)
		cancelInspect()
		if stateErr == nil && vmState == vmRunning {
			e.thawRWVolumesForStateBestEffort(ctx, plan.sandboxID, state, endpoint, client)
			return causeErr
		}
		return e.rollbackPausedCaptureClient(ctx, client, endpoint, plan, state, causeErr)
	}
	if !time.Now().Before(freezeDeadline) {
		plan.pauseWindow = time.Since(pauseStarted)
		return e.rollbackPausedCaptureClient(ctx, client, endpoint, plan, state, errors.New("volume freeze lease expired before microVM pause acknowledgement"))
	}
	return nil
}

func (e *VMMEngine) finishFullSnapshotWindow(
	ctx context.Context,
	client *Client,
	endpoint string,
	plan *dumpPlan,
	state *SandboxState,
	targets dumpTargets,
	dumpSpan oteltrace.Span,
	pauseStarted time.Time,
	releaseDumpSlot func(),
	dumpErr error,
) error {
	if dumpErr != nil || !plan.keepPaused {
		// Resume unconditionally with an uncanceled context so a caller timeout
		// never leaves the source VM paused.
		resumeCtx, cancelResume := context.WithTimeout(context.WithoutCancel(ctx), time.Duration(plan.bootTimeout)*time.Second)
		_, resumeErr := resumeVM(resumeCtx, client, plan.bootTimeout)
		cancelResume()
		plan.pauseWindow = time.Since(pauseStarted)
		// Release the in-flight reservation immediately once the dump finishes:
		// written bytes are now reflected in live statfs (or about to be unlinked
		// on error), freeing excess diffMemory headroom and the concurrency slot.
		releaseDumpSlot()

		if resumeErr != nil {
			klog.FromContext(ctx).Error(resumeErr, "firecracker failed to resume source VM after snapshot dump",
				"sandboxUID", plan.sandboxID, "snapshotID", plan.snapshotID, "mode", fastletapi.SnapshotModeFull, "dumpErr", dumpErr)
			if dumpErr != nil {
				return errors.Join(dumpErr, fmt.Errorf("resume microVM after failed dump: %w", resumeErr))
			}
			return fmt.Errorf("resume microVM after snapshot: %w", resumeErr)
		}
		if plan.freezeRWVolumes {
			e.thawRWVolumesForStateBestEffort(ctx, plan.sandboxID, state, endpoint, client)
		}
		if dumpErr != nil {
			klog.FromContext(ctx).Error(dumpErr, "firecracker snapshot dump failed; source VM resumed",
				"sandboxUID", plan.sandboxID, "snapshotID", plan.snapshotID, "mode", fastletapi.SnapshotModeFull)
			return dumpErr
		}
		return e.finalizeAndNotifySpill(plan, dumpSpan, targets)
	}

	// KeepPaused: the dump succeeded; release the spill-budget slot immediately
	// so other Sandboxes on this Fastlet are not serialized behind finalize/pack/publish.
	plan.pauseWindow = time.Since(pauseStarted)
	releaseDumpSlot()
	if err := e.finalizeAndNotifySpill(plan, dumpSpan, targets); err != nil {
		return e.rollbackPausedCaptureClient(ctx, client, endpoint, plan, state, err)
	}
	return nil
}

func (e *VMMEngine) finalizeAndNotifySpill(plan *dumpPlan, dumpSpan oteltrace.Span, targets dumpTargets) error {
	wasRelocatedSpill := plan.spilled && !plan.spillDirect()
	err := finalizeStagedDump(plan, dumpSpan, targets.spillDir, targets.jailDumpDir)
	if wasRelocatedSpill {
		e.NotifySpillFreed()
	}
	return err
}

func (e *VMMEngine) rollbackPausedCaptureEndpoint(ctx context.Context, endpoint string, plan *dumpPlan, state *SandboxState, causeErr error) error {
	client := e.cfg.NewClient(endpoint)
	defer client.Close()
	return e.rollbackPausedCaptureClient(ctx, client, endpoint, plan, state, causeErr)
}

func (e *VMMEngine) rollbackPausedCaptureClient(ctx context.Context, client *Client, endpoint string, plan *dumpPlan, state *SandboxState, causeErr error) error {
	timeout := plan.bootTimeout
	if timeout <= 0 {
		timeout = e.bootTimeoutOrDefault()
	}
	resumeCtx, cancelResume := context.WithTimeout(context.WithoutCancel(ctx), time.Duration(timeout)*time.Second)
	defer cancelResume()

	vmState, stateErr := client.VMState(resumeCtx)
	if stateErr != nil {
		return errors.Join(causeErr, fmt.Errorf("inspect paused microVM for snapshot rollback: %w", stateErr))
	}
	if vmState != vmPaused {
		return causeErr
	}
	_, resumeErr := resumeVM(resumeCtx, client, timeout)
	if resumeErr != nil {
		klog.FromContext(ctx).Error(resumeErr, "firecracker failed to resume paused source VM during snapshot rollback",
			"sandboxUID", plan.sandboxID, "snapshotID", plan.snapshotID, "causeErr", causeErr)
		return errors.Join(causeErr, fmt.Errorf("resume microVM after failed snapshot rollback: %w", resumeErr))
	}
	if state != nil {
		tracked, hasTracked := e.getTracked(plan.sandboxID)
		if manifest, ok, mErr := resumeSourceManifest(e.cfg.Config.StateRoot, e.ociRoot, state); mErr == nil && ok {
			_ = e.cfg.SyncGuestClock(resumeCtx, plan.sandboxID, e.resolvedPID(state, tracked, hasTracked), manifest.GuestControl, client)
		}
	}
	if plan.freezeRWVolumes {
		e.thawRWVolumesForStateBestEffort(resumeCtx, plan.sandboxID, state, endpoint, client)
	}
	return causeErr
}

func (e *VMMEngine) consumeDirtyEpochForDump(
	ctx context.Context,
	plan *dumpPlan,
	state *SandboxState,
	isOCI bool,
) (string, error) {
	var (
		snapshotType    string
		dirtyEpoch      uint64
		trackingEnabled bool
		saveErr         error
	)
	if e.cfg.InstanceStore != nil && plan.identity != nil && plan.identity.SandboxUID != "" {
		snapshotType, dirtyEpoch, trackingEnabled, saveErr = e.cfg.InstanceStore.ConsumeDirtyEpoch(
			context.WithoutCancel(ctx), *plan.identity, plan.snapshotID, plan.diffMemory,
		)
	} else {
		snapshotType, dirtyEpoch, trackingEnabled, saveErr = consumeDirtyTrackingForSnapshotWithEpoch(
			plan.sandboxDir, state, plan.snapshotID, plan.diffMemory,
		)
	}
	if saveErr != nil {
		return "", saveErr
	}
	if isOCI && trackingEnabled && dirtyEpoch > 0 {
		identity := state.Config.Identity
		if plan.identity != nil && plan.identity.SandboxUID != "" {
			identity = *plan.identity
		}
		if err := writeDirtyCaptureMeta(plan.staging, identity, dirtyEpoch); err != nil {
			return "", fmt.Errorf("record dirty-page capture epoch: %w", err)
		}
	}
	return snapshotType, nil
}

func (e *VMMEngine) retryFullDumpOnStateRootAfterSpillENOSPC(
	ctx context.Context,
	client *Client,
	plan *dumpPlan,
	state *SandboxState,
	targets *dumpTargets,
	diskPath string,
	isOCI bool,
	dumpSpan oteltrace.Span,
	reservation *spillReservation,
	causeErr error,
) error {
	wasDiff := plan.diffMemory
	plan.cleanupSpill()
	plan.spilled = false
	reservation.ClearSpill()
	e.NotifySpillFreed()

	// A failed CreateSnapshot(Diff) may have already consumed KVM's dirty
	// bitmap (KVM_GET_DIRTY_LOG), so retrying on StateRoot must always write a
	// Full memory snapshot rather than risking a silently incomplete Diff.
	plan.diffMemory = false
	if wasDiff {
		plan.diffFallbackReason = "spill_enospc"
		_ = os.RemoveAll(filepath.Join(plan.staging, parentBlobPinsDirName))
	}

	if memBytes, ok := spillMemoryBytes(state.Config.Limits.Memory); ok {
		freeFn := e.cfg.SnapshotFree
		if freeFn == nil {
			freeFn = stagingFree
		}
		need := spillNeedBytes(memBytes)
		if free := freeFn(e.cfg.Config.StateRoot); free < need {
			return fmt.Errorf("%w: spill ENOSPC fallback to StateRoot needs %d bytes, %d free (spill error: %w)",
				runtimecontract.ErrInsufficientStorage, need, free, causeErr)
		}
	}

	fallbackTargets, err := resolveFullDumpTargets(plan, diskPath, "", isOCI)
	if err != nil {
		return fmt.Errorf("resolve StateRoot fallback targets after spill ENOSPC: %w", err)
	}
	if err := unlinkStaleDumpTargets(plan, fallbackTargets.vmstateTarget, fallbackTargets.memoryTarget, "", fallbackTargets.jailDumpDir); err != nil {
		return fmt.Errorf("clean StateRoot fallback targets after spill ENOSPC: %w", err)
	}
	*targets = fallbackTargets

	if dumpSpan != nil {
		dumpSpan.SetAttributes(
			attribute.Bool("fast_sandbox.spilled", false),
			attribute.Bool("fast_sandbox.diff_memory", false),
			attribute.String("fast_sandbox.spill_fallback_reason", "spill_enospc"),
		)
		if wasDiff {
			dumpSpan.SetAttributes(attribute.String("fast_sandbox.diff_fallback_reason", "spill_enospc"))
		}
	}
	klog.FromContext(ctx).Info("firecracker snapshot spill hit ENOSPC; retrying full dump on StateRoot",
		"sandboxUID", plan.sandboxID, "snapshotID", plan.snapshotID, "wasDiff", wasDiff)

	snapshotType, err := e.consumeDirtyEpochForDump(ctx, plan, state, isOCI)
	if err != nil {
		return err
	}
	if err := client.CreateSnapshot(ctx, SnapshotCreateRequest{
		SnapshotType: snapshotType,
		SnapshotPath: targets.vmstateTarget,
		MemFilePath:  targets.memoryTarget,
	}); err != nil {
		return fmt.Errorf("create Firecracker snapshot on StateRoot after spill ENOSPC: %w", err)
	}
	return nil
}

func (e *VMMEngine) executePausedDump(
	ctx context.Context,
	client *Client,
	plan *dumpPlan,
	state *SandboxState,
	targets *dumpTargets,
	diskPath string,
	stagedRootfs string,
	rootfsCloned, isOCI bool,
	snapParent ocitemplate.SnapfilesParent,
	dumpSpan oteltrace.Span,
	reservation *spillReservation,
) error {
	if !rootfsCloned && !isOCI {
		if _, copyErr := e.cfg.LocalStorage.Prepare(ctx, stagedRootfs, targets.rootfs); copyErr != nil {
			return fmt.Errorf("copy instance rootfs: %w", copyErr)
		}
	}
	snapshotType, err := e.consumeDirtyEpochForDump(ctx, plan, state, isOCI)
	if err != nil {
		return err
	}
	if err := client.CreateSnapshot(ctx, SnapshotCreateRequest{
		SnapshotType: snapshotType,
		SnapshotPath: targets.vmstateTarget,
		MemFilePath:  targets.memoryTarget,
	}); err != nil {
		if !plan.spilled || !isSpillENOSPCError(err) {
			return fmt.Errorf("create Firecracker snapshot: %w", err)
		}
		if retryErr := e.retryFullDumpOnStateRootAfterSpillENOSPC(ctx, client, plan, state, targets, diskPath, isOCI, dumpSpan, reservation, err); retryErr != nil {
			return retryErr
		}
	}
	if !isOCI {
		return nil
	}
	if err := captureOCIUpper(context.WithoutCancel(ctx), e.ociRoot, plan.sandboxID, plan.staging, e.upperCopyPolicy()); err != nil {
		return fmt.Errorf("freeze OverlayBD private upper: %w", err)
	}
	if plan.diffMemory {
		if err := writeOCISnapfilesParent(plan.staging, snapParent); err != nil {
			return fmt.Errorf("record OverlayBD snapfiles parent: %w", err)
		}
	}
	return nil
}

func (e *VMMEngine) ensurePostDumpPackCapacity(ctx context.Context, plan dumpPlan, ociSnapshot bool) error {
	if !ociSnapshot {
		return nil
	}
	if !plan.diffMemory && (plan.spillDirect() || plan.spillRoot == "") {
		return nil
	}
	var stagedUpperBytes int64
	for _, name := range []string{ocitemplate.UpperDataName, ocitemplate.UpperIndexName} {
		if _, allocated, err := artifacts.AllocatedFileBytes(filepath.Join(plan.staging, name)); err == nil {
			stagedUpperBytes += allocated
		}
	}
	memFactor := int64(3)
	if !plan.diffMemory || (plan.spillDirect() && distinctFilesystems(plan.spillDir, e.cfg.Config.StateRoot)) {
		memFactor = 2
	}
	need := 2*stagedUpperBytes + memFactor*plan.memoryAllocatedBytes + (512 << 20)
	return ensureStagingSpaceWith(ctx, e.cfg.Config.StateRoot, need, e.cfg.SnapshotFree, e.cfg.SnapshotCapacityWait, e.cfg.TriggerImageGC, e.cfg.ReclaimCheckpointBlobs)
}

// --- RootfsOnly capture & recovery ---

type rootfsCaptureInputs struct {
	dir         string
	state       *SandboxState
	sourceRef   string
	rawManifest []byte
	manifest    artifacts.VMManifest
	isNative    bool
	device      *os.File
	upperBytes  int64
	endpoint    string
}

func (e *VMMEngine) loadRootfsCaptureInputs(ctx context.Context, spec directvm.CaptureSpec) (rootfsCaptureInputs, error) {
	if spec.Kind == fastletapi.SnapshotKindCheckpoint {
		return rootfsCaptureInputs{}, fmt.Errorf("%w: RootfsOnly snapshots support templates only", ErrInvalidConfig)
	}
	if spec.CutRootFS == nil {
		return rootfsCaptureInputs{}, fmt.Errorf("%w: RootfsOnly capture requires CutRootFS callback", ErrInvalidConfig)
	}

	sandboxID := spec.VM.Identity.SandboxUID
	dir := e.resolveVMDir(spec.VM)
	state, err := loadState(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return rootfsCaptureInputs{}, fmt.Errorf("%w: %s", runtimecontract.ErrSandboxNotFound, sandboxID)
		}
		return rootfsCaptureInputs{}, err
	}
	if !runtimecontract.SameRuntimeIdentity(state.Config.Identity, spec.VM.Identity) {
		return rootfsCaptureInputs{}, fmt.Errorf("%w: snapshot source identity changed", directvm.ErrIdentityMismatch)
	}

	sourceRef, err := restoreReference(state.Config.Desired)
	if err != nil {
		return rootfsCaptureInputs{}, err
	}
	rawManifest, err := readSourceManifest(e.cfg.Config.StateRoot, e.ociRoot, sourceRef, sandboxID)
	if err != nil {
		return rootfsCaptureInputs{}, err
	}
	manifest, err := artifacts.DecodeVMManifest(rawManifest)
	if err != nil {
		return rootfsCaptureInputs{}, err
	}
	if manifest.Kernel.Cmdline == "" {
		return rootfsCaptureInputs{}, errors.New("source template has no cold-boot cmdline; rebuild it")
	}

	isNative := !isOCICheckpointOrTemplateRef(sourceRef) && spec.Disk.Ref.Provider != ArtifactProviderOCI
	if isNative && spec.TemplateName == "" {
		return rootfsCaptureInputs{}, fmt.Errorf("%w: native RootfsOnly requires templateName", ErrInvalidConfig)
	}

	devicePath := spec.Disk.Path
	if devicePath == "" {
		if isNative {
			devicePath = filepath.Join(dir, instanceRootfsName)
		} else {
			devicePath = filepath.Join(dir, rootfsDeviceName)
		}
	}
	device, err := os.OpenFile(devicePath, os.O_RDWR, 0)
	if err != nil {
		return rootfsCaptureInputs{}, err
	}

	upperBytes, err := e.measureRootfsUpperBytes(device, isNative, sandboxID)
	if err != nil {
		device.Close()
		return rootfsCaptureInputs{}, err
	}
	needBytes := 3*upperBytes + (512 << 20)
	if capErr := ensureStagingSpaceWith(ctx, e.cfg.Config.StateRoot, needBytes, e.cfg.SnapshotFree, e.cfg.SnapshotCapacityWait, e.cfg.TriggerImageGC, e.cfg.ReclaimCheckpointBlobs); capErr != nil {
		device.Close()
		return rootfsCaptureInputs{}, capErr
	}

	tracked, _ := e.getTracked(sandboxID)
	endpoint := e.resolveControlEndpoint(spec.VM, dir, state, tracked)
	if endpoint == "" {
		device.Close()
		return rootfsCaptureInputs{}, fmt.Errorf("%w: sandbox state carries no API socket", ErrInvalidConfig)
	}

	return rootfsCaptureInputs{
		dir:         dir,
		state:       state,
		sourceRef:   sourceRef,
		rawManifest: rawManifest,
		manifest:    manifest,
		isNative:    isNative,
		device:      device,
		upperBytes:  upperBytes,
		endpoint:    endpoint,
	}, nil
}

func (e *VMMEngine) measureRootfsUpperBytes(device *os.File, isNative bool, sandboxID string) (int64, error) {
	if isNative {
		info, err := device.Stat()
		if err != nil {
			return 0, err
		}
		return info.Size(), nil
	}
	return allocatedUpperBytes(filepath.Join(e.ociRoot, "sandboxes", sandboxID, "upper"))
}

func (e *VMMEngine) openRootfsCaptureJournal(
	inputs rootfsCaptureInputs,
	spec directvm.CaptureSpec,
	incarnation string,
	caps guestcontrol.Response,
) (*captureJournal, captureRecord, string, error) {
	if err := os.RemoveAll(spec.StagingDir); err != nil {
		return nil, captureRecord{}, "", err
	}
	absDevicePath, err := filepath.Abs(inputs.device.Name())
	if err != nil {
		return nil, captureRecord{}, "", err
	}
	absStagingDir, err := filepath.Abs(spec.StagingDir)
	if err != nil {
		return nil, captureRecord{}, "", err
	}
	ownerCopy := inputs.state.Config.Identity
	record := captureRecord{
		Owner:       &ownerCopy,
		Incarnation: incarnation,
		Device:      absDevicePath,
		Staging:     absStagingDir,
		Request: guestcontrol.Request{
			Protocol:    guestcontrol.Protocol,
			Epoch:       caps.Epoch,
			Generation:  caps.Generation + 1,
			OperationID: spec.SnapshotID,
			LeaseMillis: 10000,
		},
	}
	if inputs.isNative {
		record.Backend = captureBackendNative
		devID, ino, idErr := e.nativeFileIdentity(inputs.device)
		if idErr != nil {
			return nil, captureRecord{}, "", idErr
		}
		record.FileDevice, record.FileInode = devID, ino
	}
	journal, err := prepareRootfsJournal(inputs.dir, record)
	if err != nil {
		return nil, captureRecord{}, "", errors.Join(err, os.RemoveAll(absStagingDir))
	}
	return journal, record, absStagingDir, nil
}

func (e *VMMEngine) captureRootfsOnly(ctx context.Context, spec directvm.CaptureSpec) (directvm.BootArtifact, error) {
	inputs, err := e.loadRootfsCaptureInputs(ctx, spec)
	if err != nil {
		return directvm.BootArtifact{}, err
	}
	defer inputs.device.Close()

	client := e.cfg.NewClient(inputs.endpoint)
	defer client.Close()

	incarnation, err := e.qualifyRootfsCaptureSource(ctx, inputs.state, inputs.endpoint, inputs.manifest, client)
	if err != nil {
		return directvm.BootArtifact{}, err
	}
	guest, caps, err := e.openRootfsCaptureGuest(ctx, inputs.state, inputs.manifest, client)
	if err != nil {
		return directvm.BootArtifact{}, err
	}
	if inputs.manifest.GuestControl == nil {
		return directvm.BootArtifact{}, errors.New("template missing supported guest control")
	}
	if err := recordRootfsBootMetadata(&inputs.manifest, inputs.state, caps.HelperVersion); err != nil {
		return directvm.BootArtifact{}, err
	}
	if err := e.preFlushRootfsSource(ctx, inputs.device, inputs.isNative, spec.VM.Identity.SandboxUID); err != nil {
		return directvm.BootArtifact{}, err
	}

	journal, record, absStagingDir, err := e.openRootfsCaptureJournal(inputs, spec, incarnation, caps)
	if err != nil {
		return directvm.BootArtifact{}, err
	}

	publicationOwned := false
	defer func() {
		if !publicationOwned && journal.record.Phase == captureRecovered {
			_ = os.RemoveAll(absStagingDir)
		}
	}()

	if err := os.MkdirAll(absStagingDir, 0o700); err != nil {
		return directvm.BootArtifact{}, err
	}
	if !inputs.isNative {
		if err := prepareCaptureStaging(absStagingDir, inputs.state.Config.Identity); err != nil {
			return directvm.BootArtifact{}, err
		}
	}

	lease, _ := e.buildRootfsLease(inputs.state, inputs.endpoint, client, inputs.device, record, journal)
	var cutRef directvm.ArtifactRef
	tx := rootfsCapture{
		Progress:        journal,
		Lease:           lease,
		VM:              client,
		Guest:           guest,
		Request:         record.Request,
		RecoveryTimeout: 10 * time.Second,
		Flush:           func() error { return e.flushRootfsDevice(inputs.device, inputs.isNative) },
		Cut: func(cutCtx context.Context) error {
			ref, cutErr := spec.CutRootFS(cutCtx, absStagingDir)
			if cutErr != nil {
				return cutErr
			}
			cutRef = ref
			return nil
		},
	}

	captureErr := tx.run(ctx)
	if captureErr != nil {
		klog.FromContext(ctx).Error(captureErr, "firecracker rootfs-only capture failed",
			"sandboxUID", spec.VM.Identity.SandboxUID, "snapshotID", spec.SnapshotID, "mode", fastletapi.SnapshotModeRootfsOnly)
		return directvm.BootArtifact{}, captureErr
	}

	verified, err := writeRootfsCapturedManifest(absStagingDir, inputs.rawManifest, inputs.manifest, inputs.state.Config.Limits)
	if err != nil {
		return directvm.BootArtifact{}, err
	}
	// Populate native cut digest from the single post-resume hash pass so the
	// pause window never performs a full-disk SHA-256 read.
	if file, ok := verified[publishedRootfsName]; ok && cutRef.Digest == "" {
		cutRef.Digest = file.SHA256()
	}
	journal.record.PublicationOwned = true
	if err := journal.persist(); err != nil {
		journal.record.PublicationOwned = false
		return directvm.BootArtifact{}, err
	}
	publicationOwned = true

	return buildRootfsBootArtifact(inputs, spec, absStagingDir, cutRef), nil
}

func buildRootfsBootArtifact(inputs rootfsCaptureInputs, spec directvm.CaptureSpec, absStagingDir string, cutRef directvm.ArtifactRef) directvm.BootArtifact {
	provider := ArtifactProviderNative
	manifestRef := ""
	if !inputs.isNative {
		provider = ArtifactProviderOCI
		manifestRef = inputs.sourceRef
	}
	if cutRef.Provider == "" {
		cutRef.Provider = provider
	}
	if cutRef.Mode == "" {
		cutRef.Mode = fastletapi.SnapshotModeRootfsOnly
	}
	sizeBytes := cutRef.SizeBytes
	if sizeBytes == 0 {
		sizeBytes = inputs.upperBytes
	}
	return directvm.BootArtifact{
		SnapshotID:       spec.SnapshotID,
		SnapshotIdentity: cloneSnapshotIdentityPtr(spec.SnapshotIdentity),
		Kind:             fastletapi.SnapshotKindTemplate,
		TemplateName:     spec.TemplateName,
		Mode:             fastletapi.SnapshotModeRootfsOnly,
		StagingDir:       absStagingDir,
		Rootfs:           cutRef,
		SizeBytes:        sizeBytes,
		ResourceLimits:   admittedResourceLimits(inputs.state.Config.Limits),
		ManifestRef:      manifestRef,
	}
}

func (e *VMMEngine) recoverRootfsCaptureJournal(ctx context.Context, vm directvm.VMRef, dir, journalDir string) error {
	sandboxID := vm.Identity.SandboxUID
	journal, err := loadCaptureJournal(journalDir)
	if err != nil {
		return fmt.Errorf("capture fence: %w", err)
	}
	if journal.record.Phase == captureRecovered {
		if !journal.record.PublicationOwned {
			if err := e.cleanupCaptureStagingDir(ctx, journal.record); err != nil {
				return fmt.Errorf("capture fence: %w", err)
			}
		}
		return nil
	}
	if journal.record.Phase == captureAborted {
		if err := e.cleanupCaptureStagingDir(ctx, journal.record); err != nil {
			return fmt.Errorf("capture fence: %w", err)
		}
		return nil
	}

	state, err := loadState(dir)
	if err != nil {
		return fmt.Errorf("capture fence: load sandbox state: %w", err)
	}
	if journal.record.Owner == nil || !runtimecontract.SameRuntimeIdentity(*journal.record.Owner, state.Config.Identity) {
		return fmt.Errorf("capture fence: %w", errCaptureIdentityMismatch)
	}

	// Converge a dead source VM's journal to captureAborted without attempting Resume/Thaw.
	tracked, hasTracked := e.getTracked(sandboxID)
	pid := e.resolvedPID(state, tracked, hasTracked)
	if e.isCaptureSourceDead(sandboxID, pid, hasTracked, tracked) {
		if err := journal.Record(captureAborted); err != nil {
			return fmt.Errorf("capture fence: abort dead capture journal: %w", err)
		}
		if err := e.cleanupCaptureStagingDir(ctx, journal.record); err != nil {
			return fmt.Errorf("capture fence: %w", err)
		}
		return nil
	}

	endpoint := e.resolveControlEndpoint(vm, dir, state, tracked)
	if endpoint == "" {
		return fmt.Errorf("capture fence: sandbox %s has no control endpoint for recovery", sandboxID)
	}
	client := e.cfg.NewClient(endpoint)
	defer client.Close()

	device, err := os.OpenFile(journal.record.Device, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("capture fence: open capture device %q: %w", journal.record.Device, err)
	}
	defer device.Close()

	_, target := e.buildRootfsLease(state, endpoint, client, device, journal.record, journal)
	if err := target.VerifyIdentity(ctx, journal.record); err != nil {
		return fmt.Errorf("capture fence: %w", recoveryIdentityError(journal, err))
	}

	sourceRef, err := restoreReference(state.Config.Desired)
	if err != nil {
		return fmt.Errorf("capture fence: %w", err)
	}
	raw, err := readSourceManifest(e.cfg.Config.StateRoot, e.ociRoot, sourceRef, sandboxID)
	if err != nil {
		return fmt.Errorf("capture fence: %w", err)
	}
	manifest, err := artifacts.DecodeVMManifest(raw)
	if err != nil {
		return fmt.Errorf("capture fence: %w", err)
	}
	guest, err := e.openRootfsRecoverGuest(ctx, state, manifest, client)
	if err != nil {
		return fmt.Errorf("capture fence: %w", err)
	}
	if err := reconcileCapture(ctx, journal, target, guest, 10*time.Second); err != nil {
		return fmt.Errorf("capture fence: %w", err)
	}
	if !journal.record.PublicationOwned {
		if err := e.cleanupCaptureStagingDir(ctx, journal.record); err != nil {
			return fmt.Errorf("capture fence: %w", err)
		}
	}
	return nil
}

func (e *VMMEngine) stagingRootDir() string {
	if e.cfg.StagingRoot != "" {
		return filepath.Clean(e.cfg.StagingRoot)
	}
	root := filepath.Join(e.cfg.Config.StateRoot, snapshotStagingDir)
	if e.cfg.PodUID != "" {
		return filepath.Join(root, e.cfg.PodUID)
	}
	return root
}

// cleanupCaptureStagingDir removes an unpublished RootfsOnly capture staging
// directory only after verifying it sits inside this Pod's staging root and
// releasing any active OCI pack resources first.
func (e *VMMEngine) cleanupCaptureStagingDir(ctx context.Context, record captureRecord) error {
	staging := strings.TrimSpace(record.Staging)
	if staging == "" {
		return nil
	}
	if record.Owner != nil && record.Owner.FastletPodUID != "" && e.cfg.PodUID != "" && record.Owner.FastletPodUID != e.cfg.PodUID {
		return fmt.Errorf("capture staging owner pod %q does not match pod %q", record.Owner.FastletPodUID, e.cfg.PodUID)
	}
	stagingRoot := e.stagingRootDir()
	cleaned := filepath.Clean(staging)
	if stagingRoot != "" && (!isPathWithinDir(cleaned, stagingRoot) || cleaned == stagingRoot) {
		return fmt.Errorf("capture staging path %q is outside staging root %q", cleaned, stagingRoot)
	}
	if _, err := os.Stat(filepath.Join(cleaned, ".pack-resources-active")); err == nil {
		args := append(
			buildFSBArgs(e.cfg.Config.StateRoot, e.ociRoot, e.cfg.Config.VMMDir, e.cfg.Config.BinaryPath, ociPlainHTTP()),
			"--build-work-dir", filepath.Join(cleaned, "pack-work"),
			"cleanup-pack", "--bundle-dir", cleaned,
		)
		var (
			output []byte
			runErr error
		)
		if e.cfg.RunFSBVM != nil {
			output, runErr = e.cfg.RunFSBVM(ctx, args, nil)
		} else {
			output, runErr = newFSBVMCommand(ctx, args).CombinedOutput()
		}
		if runErr != nil {
			return fmt.Errorf("recover capture pack resources in %q: %w: %s", cleaned, runErr, strings.TrimSpace(string(output)))
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.RemoveAll(cleaned)
}

// --- Internal helpers ---

type launchVMMParams struct {
	binaryPath      string
	jailerPath      string
	expectedVersion string
	jailRoot        string
	apiAddress      string
	dir             string
	logDir          string
}

func (e *VMMEngine) launchAndDialVMM(ctx context.Context, spec directvm.VMStartSpec, params launchVMMParams) (Process, *Client, error) {
	sandboxID := spec.VM.Identity.SandboxUID
	plan := launchConfig{
		PCIEnabled: spec.Boot.EngineMetadata[EngineMetadataPCIEnabled] == engineMetaBoolTrue,
		BinaryPath: params.binaryPath,
		JailerPath: params.jailerPath,
		NetNSPath:  spec.Slot.NetNSPath,
		SandboxID:  sandboxID,
		APIAddress: params.apiAddress,
		WorkingDir: params.dir,
		LogPath:    filepath.Join(params.logDir, processLogName),
		CgroupPath: spec.CgroupPath,
	}
	if params.jailerPath != "" {
		plan.ChrootBase = filepath.Join(e.cfg.Config.StateRoot, jailerChrootBaseDir)
		plan.WorkingDir = ""
	}

	proc, err := launch(ctx, e.cfg.Launcher, plan)
	if err != nil {
		return nil, nil, err
	}
	e.trackVM(sandboxID, &trackedVM{
		proc:       proc,
		pid:        proc.PID(),
		apiAddress: params.apiAddress,
		binaryPath: params.binaryPath,
		jailerPath: params.jailerPath,
		jailRoot:   params.jailRoot,
		dir:        params.dir,
		cgroupPath: spec.CgroupPath,
	})

	if err := e.cfg.WaitSocket(ctx, params.apiAddress, firecrackerSocketWaitTimeout); err != nil {
		return proc, nil, fmt.Errorf("%w: firecracker API socket not ready: %w%s",
			ErrRuntimeNotInitialized, err, readProcessLog(params.logDir))
	}
	if params.jailRoot != "" {
		if err := e.cfg.AlignJailKVM(hostKVMDevicePath, jailedKVMDevicePath(params.jailRoot)); err != nil {
			return proc, nil, fmt.Errorf("%w: align jailed KVM device: %w", ErrRuntimeNotInitialized, err)
		}
	}

	client := e.cfg.NewClient(params.apiAddress)
	if params.expectedVersion != "" {
		actual, err := client.Version(observability.WithoutTracing(ctx))
		if err != nil {
			client.Close()
			return proc, nil, fmt.Errorf("verify launched VMM version: %w", err)
		}
		if actual != params.expectedVersion {
			client.Close()
			return proc, nil, fmt.Errorf("launched VMM version %s differs from selected %s", actual, params.expectedVersion)
		}
	}
	return proc, client, nil
}

func (e *VMMEngine) resolveAndVerifyVMM(ctx context.Context, boot directvm.BootParameters) (binaryPath, jailerPath, expectedVersion string, err error) {
	binaryPath = e.cfg.Config.BinaryPath
	jailerPath = e.cfg.Config.JailerPath

	selected := vmmSelectionFromBoot(boot)
	if selected != nil {
		if selected.BinaryPath != "" {
			binaryPath = selected.BinaryPath
		}
		if selected.JailerPath != "" {
			jailerPath = selected.JailerPath
		}
		expectedVersion = selected.Version
		if selected.BinaryPath == "" && e.cfg.Config.VMMDir != "" && selected.Version != "" {
			resolved, resErr := resolveVMMSelection(ctx, e.cfg.Config.VMMDir, e.cfg.Config.JailerPath != "", selected.Version)
			if resErr != nil {
				return "", "", "", resErr
			}
			if resolved != nil {
				binaryPath = resolved.BinaryPath
				jailerPath = resolved.JailerPath
				expectedVersion = resolved.Version
			}
		}
	}
	if binaryPath == "" {
		return "", "", "", fmt.Errorf("%w: firecracker binary path is required", ErrInvalidConfig)
	}
	if expectedVersion != "" {
		actual, verErr := e.cfg.VerifyBinaryVersion(ctx, binaryPath)
		if verErr != nil {
			return "", "", "", fmt.Errorf("verify firecracker binary %q version: %w", binaryPath, verErr)
		}
		if actual != expectedVersion {
			return "", "", "", fmt.Errorf("%w: firecracker binary %q reports version %s, expected %s",
				ErrIncompatibleArtifact, binaryPath, actual, expectedVersion)
		}
	}
	return binaryPath, jailerPath, expectedVersion, nil
}

func vmmSelectionFromBoot(boot directvm.BootParameters) *firecrackervmm.Selection {
	if len(boot.EngineMetadata) == 0 {
		return nil
	}
	ver := boot.EngineMetadata[EngineMetadataVMMVersion]
	bin := boot.EngineMetadata[EngineMetadataVMMBinaryPath]
	jailer := boot.EngineMetadata[EngineMetadataVMMJailerPath]
	if ver == "" && bin == "" && jailer == "" {
		return nil
	}
	return &firecrackervmm.Selection{
		Version:    ver,
		BinaryPath: bin,
		JailerPath: jailer,
	}
}

func (e *VMMEngine) prepareStartJail(sandboxID, binaryPath, jailerPath, diskPath, kernelPath, driveName string) (jailRoot, apiAddress string, resultErr error) {
	jailRoot = jailerRoot(filepath.Join(e.cfg.Config.StateRoot, jailerChrootBaseDir), filepath.Base(binaryPath), truncatedSandboxID(sandboxID))
	_ = removeJailRootDir(e.cfg.Config.StateRoot, binaryPath, jailerPath, sandboxID)
	if err := os.MkdirAll(jailRoot, 0o750); err != nil {
		return "", "", fmt.Errorf("create jail root: %w", err)
	}
	defer func() {
		if resultErr != nil {
			_ = removeJailRootDir(e.cfg.Config.StateRoot, binaryPath, jailerPath, sandboxID)
		}
	}()
	for _, entry := range []struct{ source, target string }{{diskPath, driveName}, {kernelPath, jailerRootfsKernelName}} {
		target := filepath.Join(jailRoot, entry.target)
		f, err := os.OpenFile(target, os.O_CREATE|os.O_RDWR, 0o640)
		if err != nil {
			return "", "", err
		}
		if err := f.Close(); err != nil {
			return "", "", err
		}
		if err := bindMount(entry.source, target); err != nil {
			return "", "", err
		}
	}
	prepareSnapshotSpillAt(jailRoot, e.snapshotSpillRoot())
	return jailRoot, filepath.Join(jailRoot, "api.sock"), nil
}

func (e *VMMEngine) prepareRestoreJail(sandboxID, binaryPath, jailerPath, diskPath, vmstatePath, memoryPath, driveName string, isOCI bool) (jailRoot, apiAddress string, resultErr error) {
	jailRoot = jailerRoot(filepath.Join(e.cfg.Config.StateRoot, jailerChrootBaseDir), filepath.Base(binaryPath), truncatedSandboxID(sandboxID))
	_ = removeJailRootDir(e.cfg.Config.StateRoot, binaryPath, jailerPath, sandboxID)
	if err := os.MkdirAll(filepath.Join(jailRoot, jailerChrootSnapshotsDir), 0o750); err != nil {
		return "", "", fmt.Errorf("create restore jail root: %w", err)
	}
	defer func() {
		if resultErr != nil {
			_ = removeJailRootDir(e.cfg.Config.StateRoot, binaryPath, jailerPath, sandboxID)
		}
	}()

	if isOCI {
		for _, entry := range []struct{ source, target string }{
			{diskPath, driveName},
			{vmstatePath, filepath.Join(jailerChrootSnapshotsDir, vmstateSnapshotName)},
			{memoryPath, filepath.Join(jailerChrootSnapshotsDir, memorySnapshotName)},
		} {
			target := filepath.Join(jailRoot, entry.target)
			f, err := os.OpenFile(target, os.O_CREATE|os.O_RDWR, 0o640)
			if err != nil {
				return "", "", err
			}
			if err := f.Close(); err != nil {
				return "", "", err
			}
			if err := bindMount(entry.source, target); err != nil {
				return "", "", err
			}
		}
	} else {
		// Native rootfs.img must share the exact same inode as spec.Disk.Path
		// so Firecracker mutates the live instance disk in place and capture
		// identity checks (os.SameFile) never see a stale pre-boot copy.
		targetRootfs := filepath.Join(jailRoot, driveName)
		if err := os.Link(diskPath, targetRootfs); err != nil {
			f, createErr := os.OpenFile(targetRootfs, os.O_CREATE|os.O_RDWR, 0o640)
			if createErr != nil {
				return "", "", fmt.Errorf("stage rootfs into jail root: hardlink (%w) and bind-mount target (%w)", err, createErr)
			}
			if closeErr := f.Close(); closeErr != nil {
				return "", "", closeErr
			}
			if mountErr := bindMount(diskPath, targetRootfs); mountErr != nil {
				return "", "", fmt.Errorf("stage rootfs into jail root: hardlink (%w) and bind-mount (%w)", err, mountErr)
			}
		}
		for source, name := range map[string]string{
			vmstatePath: vmstateSnapshotName,
			memoryPath:  memorySnapshotName,
		} {
			if err := linkOrCopy(source, filepath.Join(jailRoot, jailerChrootSnapshotsDir, name)); err != nil {
				return "", "", fmt.Errorf("link %s into jail root: %w", name, err)
			}
		}
	}
	prepareSnapshotSpillAt(jailRoot, e.snapshotSpillRoot())
	return jailRoot, filepath.Join(jailRoot, "api.sock"), nil
}

func (e *VMMEngine) prepareDirectDrive(dir, diskPath, driveName string) (string, error) {
	expectedPath := filepath.Join(dir, driveName)
	if filepath.Clean(diskPath) == filepath.Clean(expectedPath) {
		return driveName, nil
	}
	// Create a symlink inside the VMM working directory so relative drive names
	// baked in vmstate ("rootfs.img" / "rootfs.dev") resolve to diskPath.
	if info, err := os.Lstat(expectedPath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			_ = os.Remove(expectedPath)
		} else {
			return diskPath, nil
		}
	}
	if err := os.Symlink(diskPath, expectedPath); err != nil {
		return "", fmt.Errorf("symlink direct root drive %s -> %s: %w", expectedPath, diskPath, err)
	}
	return driveName, nil
}

func (e *VMMEngine) buildColdBootManifest(spec directvm.VMStartSpec) artifacts.VMManifest {
	driveID := spec.Boot.RootfsDriveID
	if driveID == "" {
		driveID = "rootfs"
	}
	vcpus := spec.Boot.VCPUCount
	if vcpus < 1 {
		vcpus = max(int(e.cfg.Config.DefaultVCPUs), 1)
	}
	memMiB := spec.Boot.MemoryMiB
	if memMiB < 1 {
		memMiB = int64(defaultMemoryMiB(e.cfg.Config.DefaultMemory))
	}
	m := artifacts.VMManifest{
		Machine: artifacts.VMMachine{
			VCPUCount:     vcpus,
			MemoryMiB:     memMiB,
			RootfsSizeMiB: spec.Boot.RootfsSizeMiB,
			RootfsDriveID: driveID,
		},
		Kernel: artifacts.VMKernel{
			Version: spec.Boot.KernelVersion,
			Cmdline: spec.Boot.KernelCmdline,
			SHA256:  spec.Boot.KernelSHA256,
		},
	}
	if spec.Boot.GuestNetwork != nil {
		iface := spec.Boot.GuestNetwork.Iface
		if iface == "" {
			iface = defaultGuestIfaceID
		}
		m.GuestNetwork = &artifacts.VMGuestNetwork{
			Iface:   iface,
			MAC:     spec.Boot.GuestNetwork.MAC,
			IP:      spec.Boot.GuestNetwork.IP,
			Gateway: spec.Boot.GuestNetwork.Gateway,
			Netmask: spec.Boot.GuestNetwork.Netmask,
			MTU:     spec.Boot.GuestNetwork.MTU,
		}
	} else {
		m.GuestNetwork = &artifacts.VMGuestNetwork{Iface: defaultGuestIfaceID}
	}
	if helperVer := spec.Boot.EngineMetadata[EngineMetadataHelperVersion]; helperVer != "" {
		m.GuestControl = &artifacts.VMGuestControl{Port: 1234, HelperVersion: helperVer}
	}
	// Enrich optional fields (FreePageReporting, GuestControl port) from source
	// manifest when available on disk.
	if sourceRef := spec.Boot.EngineMetadata[EngineMetadataSourceRef]; sourceRef != "" {
		if raw, err := readSourceManifest(e.cfg.Config.StateRoot, e.ociRoot, sourceRef, spec.VM.Identity.SandboxUID); err == nil {
			if srcDoc, decErr := artifacts.DecodeVMManifest(raw); decErr == nil {
				if m.GuestControl == nil && srcDoc.GuestControl != nil {
					m.GuestControl = srcDoc.GuestControl
				}
				if srcDoc.FreePageReporting != nil {
					m.FreePageReporting = srcDoc.FreePageReporting
				}
			}
		}
	}
	if len(spec.Volumes) > 0 {
		m.Kernel.Cmdline = appendVolInitBootArg(m.Kernel.Cmdline)
		m.GuestControl = defaultVolumeGuestControl(m.GuestControl)
	}
	return m
}

func configureColdBootVM(ctx context.Context, client *Client, slot *fastletnetwork.Slot, m artifacts.VMManifest, kernel, driveName string, jailed bool) error {
	if slot == nil || slot.GuestTap == "" {
		return ErrNetworkUnavailable
	}
	if jailed {
		kernel = jailerChrootRootfsKernel
	}
	ops, err := firecrackerconfig.RootfsBoot(m, kernel, driveName, slot.GuestTap, "guest-control.sock")
	if err != nil {
		return err
	}
	for _, op := range ops {
		if err := client.do(ctx, "PUT", op.Path, op.Body, nil); err != nil {
			return err
		}
	}
	return nil
}

func (e *VMMEngine) resolveGuestControlForRestore(spec directvm.VMStartSpec) *artifacts.VMGuestControl {
	if helperVer := spec.Boot.EngineMetadata[EngineMetadataHelperVersion]; helperVer != "" {
		return &artifacts.VMGuestControl{Port: 1234, HelperVersion: helperVer}
	}
	if sourceRef := spec.Boot.EngineMetadata[EngineMetadataSourceRef]; sourceRef != "" {
		if raw, err := readSourceManifest(e.cfg.Config.StateRoot, e.ociRoot, sourceRef, spec.VM.Identity.SandboxUID); err == nil {
			if doc, decErr := artifacts.DecodeVMManifest(raw); decErr == nil {
				return doc.GuestControl
			}
		}
	}
	return nil
}

func (e *VMMEngine) verifyRunningBoot(ctx context.Context, client *Client, expected directvm.BootParameters) (verified, unknown bool, msg string) {
	if expectedVer := expected.EngineMetadata[EngineMetadataVMMVersion]; expectedVer != "" {
		actual, err := client.Version(ctx)
		if err != nil {
			return false, true, fmt.Sprintf("query firecracker version: %v", err)
		}
		if actual != expectedVer {
			return false, false, fmt.Sprintf("running VMM version %q does not match expected %q", actual, expectedVer)
		}
	}
	if !expected.Kind.IsRestore() && expected.VCPUCount > 0 && expected.MemoryMiB > 0 {
		got, err := client.DescribeMachine(ctx)
		if err != nil {
			return false, true, fmt.Sprintf("describe firecracker machine: %v", err)
		}
		if got.VCPUs != expected.VCPUCount || int64(got.MemSizeMiB) != expected.MemoryMiB {
			return false, false, fmt.Sprintf("expected %d vCPUs and %d MiB, VMM reports %d vCPUs and %d MiB",
				expected.VCPUCount, expected.MemoryMiB, got.VCPUs, got.MemSizeMiB)
		}
	}
	return true, false, ""
}

func isCgroupManaged(persisted *SandboxState, tracked *trackedVM, cgroupExisted bool) bool {
	if cgroupExisted {
		return true
	}
	if tracked != nil && tracked.cgroupPath != "" {
		return true
	}
	if persisted != nil && persisted.Direct != nil && persisted.Direct.CgroupPath != "" {
		return true
	}
	return false
}

func (e *VMMEngine) isExitConfirmed(sandboxID string, pid int, persisted *SandboxState, hasTracked bool, tracked *trackedVM) bool {
	if e.cfg.RuntimeCgroups != nil {
		if err := e.cfg.RuntimeCgroups.ConfirmAbsent(sandboxID); err != nil {
			return false
		}
		_, exists, err := e.cfg.RuntimeCgroups.SandboxProcesses(sandboxID)
		if err != nil {
			return false
		}
		if isCgroupManaged(persisted, tracked, exists) {
			if hasTracked && !tracked.hasExited() {
				return pid > 0 && e.isPIDAbsent(pid)
			}
			return true
		}
	}
	if hasTracked && tracked.hasExited() {
		return true
	}
	return pid > 0 && e.isPIDAbsent(pid)
}

func (e *VMMEngine) isCaptureSourceDead(sandboxID string, pid int, hasTracked bool, tracked *trackedVM) bool {
	if e.cfg.RootfsCaptureHooks != nil && e.cfg.RootfsCaptureHooks.pidAbsent != nil {
		if pid <= 0 {
			return false
		}
		absent, err := e.cfg.RootfsCaptureHooks.pidAbsent(pid)
		if err != nil || !absent {
			return false
		}
		if e.cfg.RuntimeCgroups != nil {
			return e.cfg.RuntimeCgroups.ConfirmAbsent(sandboxID) == nil
		}
		return true
	}
	if e.cfg.RuntimeCgroups != nil {
		if err := e.cfg.RuntimeCgroups.ConfirmAbsent(sandboxID); err != nil {
			return false
		}
	}
	if hasTracked && tracked.hasExited() {
		return true
	}
	if pid <= 0 {
		return false
	}
	absent, err := capturePIDAbsent(pid)
	if err == nil {
		return absent
	}
	return e.isPIDAbsent(pid)
}

func (e *VMMEngine) isPIDAbsent(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := e.cfg.ProbeProcess(pid)
	return errors.Is(err, syscall.ESRCH) || errors.Is(err, os.ErrProcessDone) || errors.Is(err, os.ErrNotExist)
}

func (e *VMMEngine) killPIDIgnoringGone(pid int) error {
	if pid <= 0 {
		return nil
	}
	err := e.cfg.KillProcess(pid)
	if err == nil || errors.Is(err, syscall.ESRCH) || errors.Is(err, os.ErrProcessDone) || errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func (e *VMMEngine) terminateTrackedHandle(ctx context.Context, sandboxID string, tracked *trackedVM) error {
	if tracked == nil || tracked.proc == nil {
		return nil
	}
	if err := tracked.proc.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) && !errors.Is(err, syscall.ESRCH) {
		return fmt.Errorf("kill tracked firecracker process for sandbox %s: %w", sandboxID, err)
	}
	done := tracked.done
	if done == nil {
		done = make(chan struct{})
		go func(p Process) {
			_ = p.Wait()
			e.markTrackedExited(sandboxID, p)
			close(done)
		}(tracked.proc)
	}
	timer := time.NewTimer(vmmStopExitTimeout)
	defer timer.Stop()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return fmt.Errorf("timed out waiting for firecracker process %d (sandbox %s) to exit", tracked.proc.PID(), sandboxID)
	}
}

func (e *VMMEngine) killAndWaitProcess(sandboxID string, proc Process) {
	if proc == nil {
		return
	}
	tracked, _ := e.getTracked(sandboxID)
	_ = proc.Kill()
	var done chan struct{}
	if tracked != nil && tracked.proc == proc && tracked.done != nil {
		done = tracked.done
	} else {
		done = make(chan struct{})
		go func() {
			_ = proc.Wait()
			close(done)
		}()
	}
	select {
	case <-done:
	case <-time.After(vmmStopExitTimeout):
	}
}

func (e *VMMEngine) waitCgroupAbsent(ctx context.Context, sandboxID string) error {
	deadline := time.Now().Add(vmmStopExitTimeout)
	for {
		err := e.cfg.RuntimeCgroups.ConfirmAbsent(sandboxID)
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("confirm firecracker cgroup absent for sandbox %s: %w", sandboxID, err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(vmmStopPollInterval):
		}
	}
}

func (e *VMMEngine) waitPIDAbsent(ctx context.Context, pid int) error {
	deadline := time.Now().Add(vmmStopExitTimeout)
	for {
		if e.isPIDAbsent(pid) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("process %d still alive or unverifiable", pid)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(vmmStopPollInterval):
		}
	}
}

func (e *VMMEngine) resolveVMDir(vm directvm.VMRef) string {
	if vm.Dir != "" {
		return vm.Dir
	}
	if e.cfg.Config.StateRoot != "" && vm.Identity.SandboxUID != "" {
		return filepath.Join(e.cfg.Config.StateRoot, sandboxStateDir, vm.Identity.SandboxUID)
	}
	return ""
}

func (e *VMMEngine) ensureVMDir(vm directvm.VMRef) (string, error) {
	dir := e.resolveVMDir(vm)
	if dir == "" {
		return "", fmt.Errorf("%w: sandbox state directory is required", ErrInvalidConfig)
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return "", fmt.Errorf("prepare sandbox directory %q: %w", dir, err)
	}
	return dir, nil
}

func (e *VMMEngine) directControlEndpoint(vm directvm.VMRef, dir string) string {
	if vm.ControlEndpoint != "" {
		return vm.ControlEndpoint
	}
	return filepath.Join(dir, "api.sock")
}

func (e *VMMEngine) resolveVMMPaths(persisted *SandboxState, tracked *trackedVM) (binaryPath, jailerPath string) {
	binaryPath = e.cfg.Config.BinaryPath
	jailerPath = e.cfg.Config.JailerPath
	if persisted != nil && persisted.VMM != nil {
		if persisted.VMM.BinaryPath != "" {
			binaryPath = persisted.VMM.BinaryPath
		}
		if persisted.VMM.JailerPath != "" {
			jailerPath = persisted.VMM.JailerPath
		}
	}
	if tracked != nil {
		if tracked.binaryPath != "" {
			binaryPath = tracked.binaryPath
		}
		if tracked.jailerPath != "" {
			jailerPath = tracked.jailerPath
		}
	}
	return binaryPath, jailerPath
}

func validateBootGuestNetwork(ctx context.Context, spec directvm.VMStartSpec) error {
	if spec.Boot.GuestNetwork == nil || spec.Boot.GuestNetwork.IP == "" || spec.Slot.PrivateCIDR == "" {
		return nil
	}
	gn := manifestGuestNetwork{
		Iface:   spec.Boot.GuestNetwork.Iface,
		MAC:     spec.Boot.GuestNetwork.MAC,
		IP:      spec.Boot.GuestNetwork.IP,
		Gateway: spec.Boot.GuestNetwork.Gateway,
		Netmask: spec.Boot.GuestNetwork.Netmask,
		MTU:     spec.Boot.GuestNetwork.MTU,
	}
	if err := validateManifestGuestNetwork(&spec.Slot, gn); err != nil {
		return err
	}
	if gn.MTU > 0 && spec.Slot.MTU > 0 && gn.MTU != spec.Slot.MTU {
		klog.FromContext(ctx).Info("guest baked MTU does not match runtime slot MTU; large transfers will rely on PMTUD",
			"sandboxUID", spec.VM.Identity.SandboxUID, "guestMTU", gn.MTU, "slotMTU", spec.Slot.MTU)
	}
	return nil
}

// ResolveControlEndpoint locates the active Firecracker API socket for vm,
// resolving jailed chroot api.sock paths before falling back to persisted or
// direct endpoints.
func (e *VMMEngine) ResolveControlEndpoint(vm directvm.VMRef) string {
	if e == nil {
		return vm.ControlEndpoint
	}
	dir := e.resolveVMDir(vm)
	var persisted *SandboxState
	if dir != "" {
		if st, err := loadState(dir); err == nil {
			persisted = st
		}
	}
	tracked, _ := e.getTracked(vm.Identity.SandboxUID)
	return e.resolveControlEndpoint(vm, dir, persisted, tracked)
}

// resolveControlEndpoint finds the active Firecracker API socket, preferring an
// existing socket among tracked, jailed api.sock (using tracked -> persisted.VMM
// -> config VMM paths), explicit ControlEndpoint, persisted meta.json
// APIAddress, and legacy <dir>/api.sock.
func (e *VMMEngine) resolveControlEndpoint(vm directvm.VMRef, dir string, persisted *SandboxState, tracked *trackedVM) string {
	candidates := make([]string, 0, 6)
	appendUnique := func(path string) {
		if path == "" || slices.Contains(candidates, path) {
			return
		}
		candidates = append(candidates, path)
	}
	if tracked != nil {
		appendUnique(tracked.apiAddress)
	}
	binaryPath, jailerPath := e.resolveVMMPaths(persisted, tracked)
	if jailerPath != "" && e.cfg.Config.StateRoot != "" && binaryPath != "" && vm.Identity.SandboxUID != "" {
		appendUnique(filepath.Join(
			jailerRoot(filepath.Join(e.cfg.Config.StateRoot, jailerChrootBaseDir), filepath.Base(binaryPath), truncatedSandboxID(vm.Identity.SandboxUID)),
			"api.sock",
		))
	}
	if e.cfg.Config.JailerPath != "" && e.cfg.Config.StateRoot != "" && e.cfg.Config.BinaryPath != "" && vm.Identity.SandboxUID != "" {
		appendUnique(filepath.Join(
			jailerRoot(filepath.Join(e.cfg.Config.StateRoot, jailerChrootBaseDir), filepath.Base(e.cfg.Config.BinaryPath), truncatedSandboxID(vm.Identity.SandboxUID)),
			"api.sock",
		))
	}
	appendUnique(vm.ControlEndpoint)
	if persisted != nil {
		appendUnique(persisted.APIAddress)
	}
	if dir != "" {
		appendUnique(filepath.Join(dir, "api.sock"))
		appendUnique(filepath.Join(dir, "vmm.sock"))
	}
	for _, candidate := range candidates {
		if _, err := e.cfg.Stat(candidate); err == nil {
			return candidate
		}
	}
	if len(candidates) > 0 {
		return candidates[0]
	}
	return ""
}

func (e *VMMEngine) recoverRunningPID(ctx context.Context, sandboxID, endpoint string) (int, string) {
	var (
		cgPIDs   []int
		cgExists bool
	)
	if e.cfg.RuntimeCgroups != nil {
		var err error
		cgPIDs, cgExists, err = e.cfg.RuntimeCgroups.SandboxProcesses(sandboxID)
		if err != nil {
			return 0, fmt.Sprintf("inspect sandbox cgroup for PID recovery: %v", err)
		}
	}
	if endpoint != "" && e.cfg.SocketPeerPID != nil {
		if peerPID, err := e.cfg.SocketPeerPID(ctx, endpoint); err == nil && peerPID > 0 {
			if cgExists && !slices.Contains(cgPIDs, peerPID) {
				return 0, fmt.Sprintf("API socket peer PID %d is not in sandbox leaf cgroup", peerPID)
			}
			return peerPID, ""
		}
	}
	if cgExists && len(cgPIDs) == 1 && cgPIDs[0] > 0 {
		return cgPIDs[0], ""
	}
	return 0, "firecracker VMM is running but process PID could not be attributed"
}

func (e *VMMEngine) resolvedPID(persisted *SandboxState, tracked *trackedVM, hasTracked bool) int {
	if hasTracked && tracked.pid > 0 {
		return tracked.pid
	}
	if persisted != nil && persisted.PID > 0 {
		return persisted.PID
	}
	return 0
}

func (e *VMMEngine) trackVM(sandboxID string, inst *trackedVM) {
	var (
		proc Process
		done chan struct{}
	)
	e.mu.Lock()
	if inst != nil && inst.proc != nil && inst.done == nil {
		done = make(chan struct{})
		inst.done = done
		proc = inst.proc
	}
	e.instances[sandboxID] = inst
	e.mu.Unlock()
	if proc != nil {
		go func() {
			_ = proc.Wait()
			e.markTrackedExited(sandboxID, proc)
			close(done)
		}()
	}
}

func (e *VMMEngine) getTracked(sandboxID string) (*trackedVM, bool) {
	e.mu.RLock()
	inst, ok := e.instances[sandboxID]
	if !ok || inst == nil {
		e.mu.RUnlock()
		return nil, false
	}
	copied := *inst
	e.mu.RUnlock()
	return &copied, true
}

func (e *VMMEngine) markUnlaunchedExited(sandboxID, dir string) {
	e.mu.Lock()
	if existing, ok := e.instances[sandboxID]; !ok || existing == nil || existing.hasExited() {
		e.instances[sandboxID] = &trackedVM{exited: true, dir: dir}
	}
	e.mu.Unlock()
}

func (e *VMMEngine) markTrackedExited(sandboxID string, proc Process) {
	e.mu.Lock()
	if inst, ok := e.instances[sandboxID]; ok && inst != nil && (proc == nil || inst.proc == proc) {
		inst.exited = true
	}
	e.mu.Unlock()
}

func (e *VMMEngine) isTrackedExited(sandboxID string) bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	inst, ok := e.instances[sandboxID]
	return ok && inst.hasExited()
}

func (e *VMMEngine) popTracked(sandboxID string) (*trackedVM, bool) {
	e.mu.Lock()
	inst, ok := e.instances[sandboxID]
	delete(e.instances, sandboxID)
	e.mu.Unlock()
	return inst, ok
}

func (e *VMMEngine) bootTimeoutOrDefault() int32 {
	if e.cfg.Config.BootTimeoutSeconds > 0 {
		return e.cfg.Config.BootTimeoutSeconds
	}
	return 60
}

func (e *VMMEngine) snapshotSpillRoot() string {
	return strings.TrimSpace(os.Getenv(snapshotSpillDirEnv))
}

func (e *VMMEngine) upperCopyPolicy() upperCopyPolicy {
	if e.cfg.UpperCopyPolicy != nil {
		return *e.cfg.UpperCopyPolicy
	}
	return resolveUpperCopyPolicy(e.cfg.ReflinkQualified)
}

func (e *VMMEngine) publishVMMetadata(directory string, identity fastletapi.SandboxIdentity) {
	payload, err := composeVMMetadata(VMMetadata{
		Version:          vmMetadataVersion,
		UID:              identity.SandboxUID,
		Namespace:        identity.Namespace,
		Name:             identity.Name,
		PlacementAttempt: identity.AssignmentAttempt,
	})
	if err != nil {
		return
	}
	file, err := createVMMetadataRecord(directory)
	if err != nil {
		return
	}
	write := e.cfg.WriteVMMetadataPayload
	e.metadataWG.Add(1)
	go func() {
		defer e.metadataWG.Done()
		_ = write(file, payload)
	}()
}

// --- RootfsOnly capture primitive dispatch (production Linux + test hooks) ---

func (e *VMMEngine) qualifyRootfsCaptureSource(ctx context.Context, state *SandboxState, endpoint string, manifest artifacts.VMManifest, client *Client) (string, error) {
	if e.cfg.RootfsCaptureHooks != nil && e.cfg.RootfsCaptureHooks.qualifySource != nil {
		return e.cfg.RootfsCaptureHooks.qualifySource(ctx, state, manifest, client)
	}
	if manifest.Kernel.SHA256 == "" {
		return "", errors.New("source manifest does not record a kernel digest; rebuild the template and recreate the sandbox")
	}
	if err := qualifyBootKernel(state.BootKernelSHA256, manifest.Kernel.SHA256); err != nil {
		return "", err
	}
	source, err := restoreReference(state.Config.Desired)
	if err != nil {
		return "", err
	}
	managed := state.VMM.IsManaged(e.cfg.Config.VMMDir)
	sources := rootfsQualificationSources{
		Native:           !isOCICheckpointOrTemplateRef(source),
		KernelSHA256:     manifest.Kernel.SHA256,
		ManagedVMM:       managed,
		OverlayBDBundle:  filepath.Join(runtimecatalog.OCIToolsDir, "current"),
		StandardTopology: managed && supportsNativeRootfsOnlyTopology(e.cfg.Config.VMMDir, e.cfg.Config.StateRoot),
	}
	q, err := readRootfsQualification(sources)
	if err != nil {
		return "", err
	}
	apiAddress := endpoint
	if apiAddress == "" {
		apiAddress = state.APIAddress
	}
	identity, err := captureProcessIdentity(ctx, apiAddress, state.PID)
	if err != nil {
		return "", err
	}
	if err := qualifyVMMExecutable(state); err != nil {
		return "", err
	}
	version, err := client.Version(ctx)
	if err != nil {
		return "", err
	}
	if err := checkRootfsCaptureVersion(state.VMM, version); err != nil {
		return "", err
	}
	if q.Backend != captureBackendNative {
		// Re-read the deployed bundle on transient retries so an OCI DaemonSet
		// upgrade that switches current/ mid-rollout matches the new attestation.
		firstDigest := q.OverlayBDSHA256
		firstAttempt := true
		err := backendidentity.VerifyWithRetry(
			ctx,
			filepath.Join(runtimecatalog.OCISocketDir, "ublkd.sock"),
			ublkd.DefaultDialRetryBudget,
			func() (string, error) {
				if firstAttempt {
					firstAttempt = false
					return firstDigest, nil
				}
				refreshed, refreshErr := readRootfsQualification(sources)
				if refreshErr != nil {
					return "", refreshErr
				}
				return refreshed.OverlayBDSHA256, nil
			},
		)
		if err != nil {
			return "", err
		}
	}
	return identity, nil
}

func (e *VMMEngine) openRootfsCaptureGuest(ctx context.Context, state *SandboxState, manifest artifacts.VMManifest, client *Client) (rootfsCaptureGuest, guestcontrol.Response, error) {
	if e.cfg.RootfsCaptureHooks != nil && e.cfg.RootfsCaptureHooks.openGuest != nil {
		return e.cfg.RootfsCaptureHooks.openGuest(ctx, state, manifest, client)
	}
	return captureGuestForVM(ctx, state.PID, manifest, client)
}

func (e *VMMEngine) openRootfsRecoverGuest(ctx context.Context, state *SandboxState, manifest artifacts.VMManifest, client *Client) (rootfsCaptureGuest, error) {
	if e.cfg.RootfsCaptureHooks != nil && e.cfg.RootfsCaptureHooks.recoverGuest != nil {
		return e.cfg.RootfsCaptureHooks.recoverGuest(ctx, state, manifest, client)
	}
	return resolveCaptureGuestByPID(ctx, state.PID, manifest.GuestControl, client)
}

func (e *VMMEngine) buildRootfsLease(state *SandboxState, endpoint string, client *Client, device *os.File, record captureRecord, journal *captureJournal) (rootfsCaptureLease, captureRecoveryTarget) {
	if e.cfg.RootfsCaptureHooks != nil && e.cfg.RootfsCaptureHooks.buildLease != nil {
		return e.cfg.RootfsCaptureHooks.buildLease(state, client, device, record, journal)
	}
	lease := &productionCaptureLease{
		stateRoot:  e.cfg.Config.StateRoot,
		ociRoot:    e.ociRoot,
		apiAddress: endpoint,
		state:      state,
		client:     client,
		device:     device,
		record:     record,
		journal:    journal,
	}
	return lease, lease
}

func (e *VMMEngine) preFlushRootfsSource(ctx context.Context, device *os.File, native bool, sandboxID string) error {
	if e.cfg.RootfsCaptureHooks != nil && e.cfg.RootfsCaptureHooks.preFlush != nil {
		return e.cfg.RootfsCaptureHooks.preFlush(ctx, device, native, e.ociRoot, sandboxID)
	}
	return preFlushRootfsSource(ctx, device, native, e.ociRoot, sandboxID)
}

func (e *VMMEngine) flushRootfsDevice(device *os.File, native bool) error {
	if e.cfg.RootfsCaptureHooks != nil && e.cfg.RootfsCaptureHooks.flush != nil {
		return e.cfg.RootfsCaptureHooks.flush(device, native)
	}
	if native {
		if _, _, err := captureNativeIdentity(device); err != nil {
			return err
		}
		return device.Sync()
	}
	return flushCapturedBlock(device)
}

func (e *VMMEngine) nativeFileIdentity(device *os.File) (uint64, uint64, error) {
	if e.cfg.RootfsCaptureHooks != nil && e.cfg.RootfsCaptureHooks.nativeID != nil {
		return e.cfg.RootfsCaptureHooks.nativeID(device)
	}
	return captureNativeIdentity(device)
}

func rootfsDriveNameForSpec(boot directvm.BootParameters, disk directvm.DiskAttachment) string {
	if boot.RootfsDrivePath != "" {
		base := filepath.Base(boot.RootfsDrivePath)
		if base != "" && base != "." && base != string(filepath.Separator) {
			return base
		}
	}
	if isOCIBootSpec(boot, disk) {
		return rootfsDeviceName
	}
	return rootfsImageName
}

func isOCIBootSpec(boot directvm.BootParameters, disk directvm.DiskAttachment) bool {
	if disk.Ref.Provider == ArtifactProviderOCI {
		return true
	}
	if boot.EngineMetadata[EngineMetadataOCIHome] != "" {
		return true
	}
	return isOCICheckpointOrTemplateRef(boot.EngineMetadata[EngineMetadataSourceRef])
}

func cloneSnapshotIdentityPtr(id *fastletapi.SnapshotIdentity) *fastletapi.SnapshotIdentity {
	if id == nil {
		return nil
	}
	copied := *id
	return &copied
}
