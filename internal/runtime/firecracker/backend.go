package firecracker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"k8s.io/klog/v2"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	"fast-sandbox/internal/firecrackervmm"
	"fast-sandbox/internal/guestcontrol"
	"fast-sandbox/internal/nodecleanup"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
	"fast-sandbox/internal/ublkd"
	volumecontract "fast-sandbox/internal/volume/contract"
)

// BackendConfig carries every dependency of the Firecracker DirectVM backend at
// construction time, mirroring containerd.BackendConfig so factory and
// cmd/fastlet can assemble both runtime families uniformly.
type BackendConfig struct {
	Profile           runtimecatalog.RuntimeProfile
	FastletPodUID     string
	FastletNamespace  string
	NetworkManager    *fastletnetwork.Manager
	InfraManager      *fastletinfra.Manager
	RuntimeCgroups    *podcgroup.RuntimeManager
	RegistryProvider  registryconfig.Provider
	NodeCleanup       nodecleanup.RuntimeProcessCleaner
	StateMover        runtimecontract.StateMover
	AgentSocket       string
	BoundedRootfsBoot bool
	VolumeDriver      volumecontract.VolumeDriver

	// Optional overrides for in-process testing and custom wiring.
	Runner                      fastletnetwork.CommandRunner
	ProcessRunner               ProcessRunner
	NewClient                   func(socketPath string) *Client
	WaitSocket                  func(ctx context.Context, socketPath string, timeout time.Duration) error
	AlignJailKVM                func(hostPath, jailPath string) error
	VerifyBinaryVersion         func(ctx context.Context, binaryPath string) (string, error)
	Stat                        func(string) (os.FileInfo, error)
	KillProcess                 func(pid int) error
	ProbeProcess                func(pid int) error
	CheckStorage                func(context.Context, string) error
	AgentClient                 AgentClient
	RunFSBVM                    FSBVMCommandRunner
	OCIPublisher                OCIPublishClient
	HostCPUIdentity             func() artifacts.CPUIdentity
	SelectVMM                   func(ctx context.Context, version string) (*firecrackervmm.Selection, error)
	FixedFirecrackerVersion     func() string
	ResolveRootfsKernel         func(manifest artifacts.VMManifest) (string, error)
	CutOCIUpper                 func(ctx context.Context, ociRoot, sandboxID, stagingDir string, policy upperCopyPolicy) error
	SyncGuestClock              func(ctx context.Context, sandboxID string, pid int, guestControl *artifacts.VMGuestControl, client *Client) error
	StageJailVolume             func(jailRoot string, index int, vol volumecontract.PreparedVolume) (string, error)
	MountGuestVolumes           func(ctx context.Context, sandboxID string, pid int, guestControl *artifacts.VMGuestControl, client *Client, volumes []guestcontrol.VolumeSpec, expectEntrypointRestart bool) error
	QuiesceGuestVolumes         func(ctx context.Context, sandboxID string, pid int, guestControl *artifacts.VMGuestControl, client *Client, action guestcontrol.VolumeQuiesceAction, lease time.Duration) (guestcontrol.VolumeQuiesceResult, error)
	ImageGCInterval             time.Duration
	ImageCacheLimitBytes        int64
	ImageDeliveryAttemptTimeout time.Duration
	ImageDeliveryFailureWindow  time.Duration
	SnapshotFree                func(string) int64
	SnapshotCapacityWait        time.Duration
	LocalStorage                *LocalFileStorage
	GuestInfraDeliverer         *GuestInfraDeliverer
	RootfsCaptureHooks          *rootfsCaptureHooks
	OCISocketPath               string
	RuntimeDrainMarkerPath      string
	Clock                       func() time.Time
}

// AssembledBackend carries the configured Firecracker runtimecontract.Backend
// plus its independently wired Probe and idempotent Close. Close terminates
// tracked microVM processes and stops the image cache GC worker.
type AssembledBackend struct {
	Backend runtimecontract.Backend
	Probe   runtimecontract.ProbeFunc
	Close   func() error
}

// OpenBackend assembles the Firecracker DirectVM backend from cfg. Every
// fallible validation and construction step runs before the background image
// cache GC loop starts, so a failed assembly never leaks goroutines or open
// handles.
func OpenBackend(ctx context.Context, cfg BackendConfig) (AssembledBackend, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.Profile.Firecracker == nil {
		return AssembledBackend{}, fmt.Errorf("%w: firecracker runtime profile %q has no private configuration",
			ErrInvalidConfig, cfg.Profile.Name)
	}
	fcCfg := *cfg.Profile.Firecracker
	if err := validateConfig(fcCfg); err != nil {
		return AssembledBackend{}, err
	}
	if err := os.MkdirAll(fcCfg.StateRoot, 0o750); err != nil {
		return AssembledBackend{}, fmt.Errorf("prepare Firecracker StateRoot: %w", err)
	}
	ociEnabledNow := os.Getenv("FAST_SANDBOX_OCI_ENABLED") == ociEnabled
	if !ociEnabledNow {
		checkStorage := cfg.CheckStorage
		if checkStorage == nil {
			checkStorage = checkStateRootStorage
		}
		if err := checkStorage(ctx, fcCfg.StateRoot); err != nil {
			return AssembledBackend{}, fmt.Errorf("validate Firecracker StateRoot storage: %w", err)
		}
	}
	reflinkQualified := probeReflinkDir(fcCfg.StateRoot)

	instanceStore, err := NewFileInstanceStore(FileInstanceStoreConfig{
		StateRoot: fcCfg.StateRoot,
		PodUID:    cfg.FastletPodUID,
		Namespace: cfg.FastletNamespace,
	})
	if err != nil {
		return AssembledBackend{}, err
	}

	ociRoot := ociRootForPod(fcCfg.StateRoot, cfg.FastletPodUID)
	stagingRoot := filepath.Join(fcCfg.StateRoot, snapshotStagingDir)
	if cfg.FastletPodUID != "" {
		stagingRoot = filepath.Join(stagingRoot, cfg.FastletPodUID)
	}

	services := newFirecrackerBackendServices(cfg, fcCfg, ociRoot)

	localStorage := cfg.LocalStorage
	if localStorage == nil {
		localStorage = NewLocalFileStorage()
	}
	storageAdapter := &localStorageAdapter{
		storage:   localStorage,
		stateRoot: fcCfg.StateRoot,
	}

	deliverer := cfg.GuestInfraDeliverer
	if deliverer == nil {
		runner := cfg.Runner
		if runner == nil {
			runner = fastletnetwork.ExecRunner{}
		}
		deliverer = NewGuestInfraDeliverer(runner)
	}
	infraAdapter := &guestInfraAdapter{deliverer: deliverer}

	vmmEngine := NewVMMEngine(VMMEngineConfig{
		Config:                 fcCfg,
		PodUID:                 cfg.FastletPodUID,
		OCIRoot:                ociRoot,
		StagingRoot:            stagingRoot,
		InstanceStore:          instanceStore,
		RegistryProvider:       cfg.RegistryProvider,
		RuntimeCgroups:         cfg.RuntimeCgroups,
		NodeCleanup:            cfg.NodeCleanup,
		LocalStorage:           localStorage,
		ReflinkQualified:       reflinkQualified,
		Launcher:               cfg.ProcessRunner,
		NewClient:              cfg.NewClient,
		WaitSocket:             cfg.WaitSocket,
		AlignJailKVM:           cfg.AlignJailKVM,
		VerifyBinaryVersion:    cfg.VerifyBinaryVersion,
		Stat:                   cfg.Stat,
		KillProcess:            cfg.KillProcess,
		ProbeProcess:           cfg.ProbeProcess,
		SnapshotFree:           cfg.SnapshotFree,
		SnapshotCapacityWait:   cfg.SnapshotCapacityWait,
		TriggerImageGC:         services.TriggerImageGC,
		ReclaimCheckpointBlobs: services.reclaimCheckpointBlobs,
		SyncGuestClock:         cfg.SyncGuestClock,
		StageJailVolume:        cfg.StageJailVolume,
		MountGuestVolumes:      cfg.MountGuestVolumes,
		QuiesceGuestVolumes:    cfg.QuiesceGuestVolumes,
		RunFSBVM:               cfg.RunFSBVM,
		RootfsCaptureHooks:     cfg.RootfsCaptureHooks,
	})

	artifactStore := NewArtifactStore(ArtifactStoreConfig{
		Config:                         fcCfg,
		OCIRoot:                        ociRoot,
		PodUID:                         cfg.FastletPodUID,
		StagingRoot:                    stagingRoot,
		InstanceStore:                  instanceStore,
		RequireCommittedNativeManifest: cfg.AgentSocket != "" || cfg.AgentClient != nil,
		RegistryProvider:               cfg.RegistryProvider,
		AgentClientFunc:                services.agentClientOrNil,
		RunFSBVM:                       cfg.RunFSBVM,
		OCIPublisher:                   cfg.OCIPublisher,
		HostCPUIdentity:                cfg.HostCPUIdentity,
		SelectVMM:                      cfg.SelectVMM,
		FixedFirecrackerVersion:        cfg.FixedFirecrackerVersion,
		ResolveRootfsKernel:            cfg.ResolveRootfsKernel,
		CutOCIUpper:                    cfg.CutOCIUpper,
		ReflinkQualified:               reflinkQualified,
		OnTouchImage:                   services.touchImage,
		OnSpillFreed:                   vmmEngine.NotifySpillFreed,
	})
	services.artifacts = artifactStore

	nodeCaps := runtimecontract.NodeCapabilities{
		RootfsOnlySnapshots:       true,
		NativeRootfsOnlySnapshots: supportsNativeRootfsOnlyTopology(fcCfg.VMMDir, fcCfg.StateRoot),
		RootfsBootCreate:          cfg.BoundedRootfsBoot,
		// PublishingLocalConsume is advertised when either artifact-store
		// path can pin locally before uploading: the OCI path when enabled,
		// the native path when a runtime-agent is configured (its prepare
		// protocol plus the pre-publish image-cache commit). Tasks still
		// fail closed to LocalConsumable=false per attempt when local
		// pinning cannot be established.
		PublishingLocalConsume: ociEnabledNow || cfg.AgentSocket != "" || cfg.AgentClient != nil,
	}

	dvmCfg := buildFirecrackerDirectVMConfig(
		cfg, fcCfg, stagingRoot, ociRoot, nodeCaps,
		artifactStore, storageAdapter, instanceStore, vmmEngine, infraAdapter, services,
	)

	if err := probeAtomicCgroupLaunch(ctx, cfg.RuntimeCgroups, cfg.ProcessRunner); err != nil {
		return AssembledBackend{}, err
	}

	coordinator, err := directvm.New(dvmCfg)
	if err != nil {
		return AssembledBackend{}, err
	}

	services.startGC()

	klog.FromContext(ctx).Info("assembled firecracker DirectVM backend",
		"runtime", cfg.Profile.Name, "profileHash", cfg.Profile.ProfileHash,
		"stateRoot", fcCfg.StateRoot, "vmmDir", fcCfg.VMMDir, "jailed", fcCfg.JailerPath != "",
		"reflinkQualified", reflinkQualified, "ociEnabled", ociEnabledNow,
		"boundedRootfsBoot", cfg.BoundedRootfsBoot,
		"fastletNamespace", cfg.FastletNamespace, "fastletPodUID", cfg.FastletPodUID)

	var closeOnce sync.Once
	var closeErr error
	closeFn := func() error {
		closeOnce.Do(func() {
			vmmErr := vmmEngine.Close()
			services.stopGC()
			closeErr = vmmErr
			klog.InfoS("closed firecracker DirectVM backend",
				"stateRoot", fcCfg.StateRoot, "fastletPodUID", cfg.FastletPodUID, "err", closeErr)
		})
		return closeErr
	}

	backend := coordinator.Backend()
	backend.Capabilities.MemoryBalloon = newBalloonController(instanceStore, cfg.NewClient, vmmEngine.ResolveControlEndpoint)
	backend.Capabilities.NodeRuntimeHealth = services

	return AssembledBackend{
		Backend: backend,
		Probe:   services.probe,
		Close:   closeFn,
	}, nil
}

func buildFirecrackerDirectVMConfig(
	cfg BackendConfig,
	fcCfg runtimecatalog.FirecrackerConfig,
	stagingRoot, ociRoot string,
	nodeCaps runtimecontract.NodeCapabilities,
	artifactStore *ArtifactStore,
	storageAdapter *localStorageAdapter,
	instanceStore *FileInstanceStore,
	vmmEngine *VMMEngine,
	infraAdapter *guestInfraAdapter,
	services *firecrackerBackendServices,
) directvm.Config {
	dvmCfg := directvm.Config{
		PodUID:                  cfg.FastletPodUID,
		Namespace:               cfg.FastletNamespace,
		ResidualProcess:         cfg.Profile.ResidualProcess,
		StateRoot:               fcCfg.StateRoot,
		StagingRoot:             stagingRoot,
		Artifacts:               artifactStore,
		Storage:                 storageAdapter,
		RootfsCutter:            storageAdapter,
		Store:                   instanceStore,
		VMM:                     vmmEngine,
		VMMState:                vmmEngine,
		GuestInfra:              infraAdapter,
		RestoreInfra:            infraAdapter,
		StateMover:              wrapFirecrackerStateMover(cfg.StateMover, fcCfg.StateRoot, ociRoot),
		SnapshotChecker:         artifactStore,
		SnapshotCleaner:         artifactStore,
		PublishingRecorder:      artifactStore,
		NodeCapabilities:        nodeCaps,
		Cache:                   services,
		ImageDelivery:           services,
		CheckpointDelivery:      services,
		ResourceAdmission:       services,
		SnapshotPublishRecovery: artifactStore,
		SnapshotPins:            artifactStore,
	}
	// Guard concrete pointers before interface assignment so nil managers stay
	// untyped nil in Coordinator instead of becoming typed-nil interfaces.
	if cfg.NetworkManager != nil {
		dvmCfg.Network = cfg.NetworkManager
	}
	if cfg.RuntimeCgroups != nil {
		dvmCfg.Cgroups = cfg.RuntimeCgroups
	}
	if cfg.InfraManager != nil {
		dvmCfg.Infra = cfg.InfraManager
	}
	if cfg.VolumeDriver != nil {
		dvmCfg.VolumeDriver = cfg.VolumeDriver
	}
	return dvmCfg
}

// probeAtomicCgroupLaunch verifies CLONE_INTO_CGROUP placement against the
// container's active seccomp and cgroup v2 delegation before OpenBackend
// starts background workers or allows Fastlet to advertise capacity.
func probeAtomicCgroupLaunch(ctx context.Context, manager *podcgroup.RuntimeManager, runner ProcessRunner) error {
	if manager == nil {
		return nil
	}
	var cgroupRunner CgroupRunner
	if runner == nil {
		cgroupRunner = ExecProcessRunner{}
	} else {
		var ok bool
		cgroupRunner, ok = runner.(CgroupRunner)
		if !ok {
			return fmt.Errorf("atomic runtime placement probe: process runner %T does not support cgroup placement", runner)
		}
	}
	probeParent := manager.PodFilesystemPath()
	if probeParent == "" {
		return errors.New("atomic runtime placement probe: Pod cgroup path is empty")
	}
	// Place the probe leaf directly under the Pod cgroup (sibling of
	// fast-sandbox) so a saturated fast-sandbox/pids.max on same-Pod restart
	// never deadlocks OpenBackend before recovery and deletes can run.
	path, err := os.MkdirTemp(probeParent, ".launch-probe-")
	if err != nil {
		return fmt.Errorf("atomic runtime placement probe: %w", err)
	}
	p, err := cgroupRunner.StartInCgroup(ctx, path, "", "/bin/true", nil, "")
	if err == nil && p != nil {
		err = p.Wait()
	}
	if err = errors.Join(err, os.Remove(path)); err != nil {
		return fmt.Errorf("atomic runtime placement probe: %w", err)
	}
	return nil
}

// --- Thin adapters into DirectVM contracts ---

var (
	_ directvm.InstanceStorage       = (*localStorageAdapter)(nil)
	_ directvm.RootfsCutter          = (*localStorageAdapter)(nil)
	_ directvm.GuestInfraDeliverer   = (*guestInfraAdapter)(nil)
	_ directvm.RestoreInfraQualifier = (*guestInfraAdapter)(nil)
)

type localStorageAdapter struct {
	storage   *LocalFileStorage
	stateRoot string
}

func (a *localStorageAdapter) resolvePath(disk directvm.DiskRef) string {
	if strings.TrimSpace(disk.Path) != "" {
		return disk.Path
	}
	if a.stateRoot != "" && disk.Identity.SandboxUID != "" {
		return filepath.Join(a.stateRoot, sandboxStateDir, disk.Identity.SandboxUID, instanceRootfsName)
	}
	return ""
}

func (a *localStorageAdapter) Prepare(ctx context.Context, disk directvm.DiskRef, source directvm.ArtifactRef) (directvm.DiskAttachment, error) {
	target := a.resolvePath(disk)
	path, err := a.storage.Prepare(ctx, target, source.Ref)
	if err != nil {
		return directvm.DiskAttachment{}, err
	}
	disk.Path = path
	if disk.Provider == "" {
		disk.Provider = ArtifactProviderNative
	}
	return directvm.DiskAttachment{
		Ref:    disk,
		Path:   path,
		Cutter: a,
	}, nil
}

func (a *localStorageAdapter) Recover(ctx context.Context, disk directvm.DiskRef) (directvm.DiskAttachment, error) {
	target := a.resolvePath(disk)
	path, err := a.storage.Recover(ctx, target)
	if err != nil {
		return directvm.DiskAttachment{}, err
	}
	disk.Path = path
	if disk.Provider == "" {
		disk.Provider = ArtifactProviderNative
	}
	return directvm.DiskAttachment{
		Ref:    disk,
		Path:   path,
		Cutter: a,
	}, nil
}

func (a *localStorageAdapter) Release(ctx context.Context, disk directvm.DiskRef) error {
	target := a.resolvePath(disk)
	if target == "" {
		return nil
	}
	return a.storage.Release(ctx, target)
}

// CutRootFS clones the quiesced root disk into stagingDir using reflink-first
// semantics without reading the entire disk to compute SHA-256 inside the VM
// pause window. VMMEngine performs the single digest pass after resuming the
// source VM in writeRootfsCapturedManifest.
func (a *localStorageAdapter) CutRootFS(ctx context.Context, disk directvm.DiskRef, stagingDir string) (directvm.ArtifactRef, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	diskPath := a.resolvePath(disk)
	if strings.TrimSpace(diskPath) == "" || strings.TrimSpace(stagingDir) == "" {
		return directvm.ArtifactRef{}, fmt.Errorf("%w: disk path and staging directory are required", ErrInvalidConfig)
	}
	if info, err := os.Stat(stagingDir); err == nil && !info.IsDir() {
		return directvm.ArtifactRef{}, fmt.Errorf("%w: staging path %q is not a directory", ErrInvalidConfig, stagingDir)
	}
	stagedPath, err := a.storage.Prepare(ctx, filepath.Join(stagingDir, publishedRootfsName), diskPath)
	if err != nil {
		return directvm.ArtifactRef{}, err
	}
	info, err := os.Stat(stagedPath)
	if err != nil {
		_ = os.Remove(stagedPath)
		return directvm.ArtifactRef{}, fmt.Errorf("stat staged rootfs %q: %w", stagedPath, err)
	}
	return directvm.ArtifactRef{
		Ref:       stagedPath,
		Provider:  ArtifactProviderNative,
		Mode:      fastletapi.SnapshotModeRootfsOnly,
		SizeBytes: info.Size(),
	}, nil
}

type guestInfraAdapter struct {
	deliverer *GuestInfraDeliverer
}

func (a *guestInfraAdapter) DeliverOffline(
	ctx context.Context,
	_ directvm.VMRef,
	disk directvm.DiskAttachment,
	prepared fastletinfra.PreparedInstance,
) error {
	return a.deliverer.Deliver(ctx, disk.Path, prepared, isBlockDeviceAttachment(disk))
}

// QualifyRestore preserves Firecracker's shipped host-side GuestCopy delivery
// on Full and Checkpoint restores until the Linux/KVM restore-consistency
// measurement specified by FSEP-0006 concludes.
func (a *guestInfraAdapter) QualifyRestore(
	ctx context.Context,
	_ directvm.VMRef,
	_ directvm.BootParameters,
	disk directvm.DiskAttachment,
	prepared fastletinfra.PreparedInstance,
) error {
	return a.deliverer.Deliver(ctx, disk.Path, prepared, isBlockDeviceAttachment(disk))
}

func isBlockDeviceAttachment(disk directvm.DiskAttachment) bool {
	if disk.Ref.Provider == ArtifactProviderOCI {
		return true
	}
	if disk.Path != "" {
		if info, err := os.Stat(disk.Path); err == nil {
			mode := info.Mode()
			return mode&os.ModeDevice != 0 && mode&os.ModeCharDevice == 0
		}
	}
	return false
}

// wrapFirecrackerStateMover enforces manifest provenance (sha256 + bounded
// size) on carried vault/policy imports and stages files from container-private
// OCI mounts onto the shared hostPath sandbox directory so sidecar Action
// Handlers (such as egress) can read them. Preserves optional
// directvm.TemplateStateMover support iff inner implements it.
func wrapFirecrackerStateMover(inner runtimecontract.StateMover, stateRoot, ociRoot string) runtimecontract.StateMover {
	if inner == nil {
		return nil
	}
	base := &firecrackerStateMover{
		inner:     inner,
		stateRoot: cleanNonEmptyPath(stateRoot),
		ociRoot:   cleanNonEmptyPath(ociRoot),
	}
	if tmpl, ok := inner.(directvm.TemplateStateMover); ok {
		return &firecrackerTemplateStateMover{
			firecrackerStateMover: base,
			template:              tmpl,
		}
	}
	return base
}

func cleanNonEmptyPath(p string) string {
	if strings.TrimSpace(p) == "" {
		return ""
	}
	return filepath.Clean(p)
}

type firecrackerStateMover struct {
	inner     runtimecontract.StateMover
	stateRoot string
	ociRoot   string
}

type firecrackerTemplateStateMover struct {
	*firecrackerStateMover
	template directvm.TemplateStateMover
}

var (
	_ runtimecontract.StateMover  = (*firecrackerStateMover)(nil)
	_ directvm.TemplateStateMover = (*firecrackerTemplateStateMover)(nil)
)

func (m *firecrackerStateMover) PlanCheckpointExport(ctx context.Context, source fastletapi.SandboxIdentity) (runtimecontract.CheckpointExport, error) {
	if mover, ok := m.inner.(runtimecontract.CheckpointStateMover); ok {
		return mover.PlanCheckpointExport(ctx, source)
	}
	return runtimecontract.CheckpointExport{}, nil
}

func (m *firecrackerStateMover) AbortCheckpointExport(ctx context.Context, source runtimecontract.StateTransferIdentity, export runtimecontract.CheckpointExport) error {
	mover, ok := m.inner.(runtimecontract.CheckpointStateMover)
	if !ok {
		return runtimecontract.ErrRuntimeCapabilityUnavailable
	}
	return mover.AbortCheckpointExport(ctx, source, export)
}

func (m *firecrackerStateMover) ExportState(ctx context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error {
	return m.inner.ExportState(ctx, sandboxUID, kind, bundlePath)
}

func (m *firecrackerStateMover) ImportState(ctx context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error {
	return m.importVerified(ctx, sandboxUID, kind, bundlePath, m.inner.ImportState)
}

func (m *firecrackerTemplateStateMover) ExportTemplateState(ctx context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error {
	return m.template.ExportTemplateState(ctx, sandboxUID, kind, bundlePath)
}

func (m *firecrackerTemplateStateMover) ImportTemplateState(ctx context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error {
	return m.importVerified(ctx, sandboxUID, kind, bundlePath, m.template.ImportTemplateState)
}

func (m *firecrackerStateMover) importVerified(
	ctx context.Context,
	sandboxUID string,
	kind runtimecontract.StateKind,
	bundlePath string,
	importFn func(context.Context, string, runtimecontract.StateKind, string) error,
) error {
	maxBytes, sentinelMissing, sentinelUnlisted, sentinelMismatch, managed := stateBundleImportPolicy(kind)
	if !managed {
		return importFn(ctx, sandboxUID, kind, bundlePath)
	}
	bundleDir := filepath.Dir(bundlePath)
	bundleName := filepath.Base(bundlePath)
	marker, markerPresent, markerErr := stateFileMarker(bundleDir, bundleName)
	if markerErr != nil {
		return fmt.Errorf("read manifest provenance for %s (%s): %w", kind, bundlePath, markerErr)
	}
	info, statErr := os.Stat(bundlePath)
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			if markerPresent {
				return fmt.Errorf("%w: %s", sentinelMissing, bundlePath)
			}
			return nil
		}
		return fmt.Errorf("stat %s bundle %s: %w", kind, bundlePath, statErr)
	}
	if !markerPresent {
		return fmt.Errorf("%w: %s", sentinelUnlisted, bundlePath)
	}
	// Stat-first bounds prevent reading an arbitrary tampered file into memory.
	if info.Size() != marker.SizeBytes || info.Size() > maxBytes {
		return fmt.Errorf("%w: %s size %d != manifest %d (max %d)", sentinelMismatch, bundlePath, info.Size(), marker.SizeBytes, maxBytes)
	}
	verified, readErr := os.ReadFile(bundlePath)
	if readErr != nil {
		return fmt.Errorf("read %s bundle %s: %w", kind, bundlePath, readErr)
	}
	if marker.SHA256 != artifacts.SHA256Of(verified) {
		return fmt.Errorf("%w: %s sha256 mismatch", sentinelMismatch, bundlePath)
	}
	return deliverStateBundle(importPlan{
		sharedDir: m.sharedImportDir(sandboxUID, bundlePath),
		path:      bundlePath,
		importIt: func(stagedPath string) error {
			return importFn(ctx, sandboxUID, kind, stagedPath)
		},
	}, verified)
}

func (m *firecrackerStateMover) sharedImportDir(sandboxUID, bundlePath string) string {
	if m.stateRoot == "" || sandboxUID == "" {
		return ""
	}
	if !isPathUnderDir(bundlePath, m.ociRoot) && !isPathUnderDir(bundlePath, filepath.Join(m.stateRoot, "oci")) {
		return ""
	}
	dir, err := sandboxDir(m.stateRoot, sandboxUID)
	if err != nil {
		return ""
	}
	return dir
}

func isPathUnderDir(path, root string) bool {
	if path == "" || root == "" {
		return false
	}
	rel, err := filepath.Rel(filepath.Clean(root), filepath.Clean(path))
	if err != nil {
		return false
	}
	return rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator))
}

func stateBundleImportPolicy(kind runtimecontract.StateKind) (maxBytes int64, missing, unlisted, mismatch error, managed bool) {
	switch kind {
	case runtimecontract.StateKindVault:
		return maxVaultBundleBytes, errVaultBundleMissing, errVaultBundleUnlisted, errVaultBundleMismatch, true
	case runtimecontract.StateKindPolicy:
		return maxPolicyBundleBytes, errPolicyBundleMissing, errPolicyBundleUnlisted, errPolicyBundleMismatch, true
	default:
		return 0, nil, nil, nil, false
	}
}

// --- Backend support services (Cache, Image/Checkpoint Delivery, Admission, Probe, GC) ---

const (
	// defaultImageDeliveryAttemptTimeout bounds one background delivery
	// attempt (image index + manifest + artifact set transfer).
	defaultImageDeliveryAttemptTimeout = 30 * time.Minute

	// defaultImageDeliveryFailureWindow keeps a failed delivery sticky so a
	// polling worker observes the failure before triggering a fresh attempt.
	defaultImageDeliveryFailureWindow = 30 * time.Second
)

// imageDelivery tracks the background delivery state of one artifact reference.
type imageDelivery struct {
	mu        sync.Mutex
	inFlight  bool
	failedErr error
	failedAt  time.Time
}

var (
	_ runtimecontract.ArtifactCache            = (*firecrackerBackendServices)(nil)
	_ runtimecontract.ImageDelivery            = (*firecrackerBackendServices)(nil)
	_ runtimecontract.CheckpointDelivery       = (*firecrackerBackendServices)(nil)
	_ runtimecontract.ResourceAdmission        = (*firecrackerBackendServices)(nil)
	_ runtimecontract.NodeRuntimeHealthChecker = (*firecrackerBackendServices)(nil)
)

type firecrackerBackendServices struct {
	profile          runtimecatalog.RuntimeProfile
	config           runtimecatalog.FirecrackerConfig
	ociRoot          string
	podUID           string
	namespace        string
	agentSocket      string
	ociSocketPath    string
	drainMarkerPath  string
	clock            func() time.Time
	networkManager   *fastletnetwork.Manager
	registryProvider registryconfig.Provider
	runFSBVM         FSBVMCommandRunner
	stat             func(string) (os.FileInfo, error)
	artifacts        *ArtifactStore

	imageGCInterval             time.Duration
	imageCacheLimitBytes        int64
	imageDeliveryAttemptTimeout time.Duration
	imageDeliveryFailureWindow  time.Duration

	mu              sync.RWMutex
	agentClient     AgentClient
	imageUseCount   map[string]int64
	imageDeliveries map[string]*imageDelivery
	gcStop          chan struct{}
	gcTrigger       chan struct{}
	gcDone          chan struct{}
}

func newFirecrackerBackendServices(cfg BackendConfig, fcCfg runtimecatalog.FirecrackerConfig, ociRoot string) *firecrackerBackendServices {
	gcInterval := cfg.ImageGCInterval
	if gcInterval <= 0 {
		gcInterval = defaultImageGCInterval
	}
	cacheLimit := cfg.ImageCacheLimitBytes
	if cacheLimit <= 0 {
		cacheLimit = defaultImageCacheLimitBytes
	}
	statFn := cfg.Stat
	if statFn == nil {
		statFn = os.Stat
	}
	useCount := make(map[string]int64)
	if cached, err := listCachedImages(fcCfg.StateRoot); err == nil {
		for _, digest := range cached {
			useCount[digest] = 1
		}
	}
	return &firecrackerBackendServices{
		profile:                     cfg.Profile,
		config:                      fcCfg,
		ociRoot:                     ociRoot,
		podUID:                      cfg.FastletPodUID,
		namespace:                   cfg.FastletNamespace,
		agentSocket:                 cfg.AgentSocket,
		ociSocketPath:               cfg.OCISocketPath,
		drainMarkerPath:             cfg.RuntimeDrainMarkerPath,
		clock:                       cfg.Clock,
		networkManager:              cfg.NetworkManager,
		registryProvider:            cfg.RegistryProvider,
		runFSBVM:                    cfg.RunFSBVM,
		stat:                        statFn,
		imageGCInterval:             gcInterval,
		imageCacheLimitBytes:        cacheLimit,
		imageDeliveryAttemptTimeout: cfg.ImageDeliveryAttemptTimeout,
		imageDeliveryFailureWindow:  cfg.ImageDeliveryFailureWindow,
		agentClient:                 cfg.AgentClient,
		imageUseCount:               useCount,
		imageDeliveries:             make(map[string]*imageDelivery),
	}
}

func (s *firecrackerBackendServices) startGC() {
	s.mu.Lock()
	if s.gcStop != nil {
		s.mu.Unlock()
		return
	}
	stop := make(chan struct{})
	trigger := make(chan struct{}, 1)
	done := make(chan struct{})
	s.gcStop = stop
	s.gcTrigger = trigger
	s.gcDone = done
	interval := s.imageGCInterval
	s.mu.Unlock()

	go func() {
		defer close(done)
		s.gcImageCache()
		timer := time.NewTimer(interval)
		defer timer.Stop()
		for {
			select {
			case <-stop:
				return
			case <-trigger:
				s.gcImageCache()
			case <-timer.C:
				s.gcImageCache()
				timer.Reset(interval)
			}
		}
	}()
}

func (s *firecrackerBackendServices) stopGC() {
	s.mu.Lock()
	stop := s.gcStop
	done := s.gcDone
	s.gcStop = nil
	s.gcTrigger = nil
	s.gcDone = nil
	s.agentClient = nil
	s.mu.Unlock()

	if stop != nil {
		close(stop)
		if done != nil {
			<-done
		}
	}
}

func (s *firecrackerBackendServices) TriggerImageGC() {
	s.mu.RLock()
	trigger := s.gcTrigger
	s.mu.RUnlock()
	if trigger == nil {
		return
	}
	select {
	case trigger <- struct{}{}:
	default:
	}
}

func (s *firecrackerBackendServices) touchImage(image string) {
	if image == "" {
		return
	}
	s.mu.Lock()
	if s.imageUseCount != nil {
		s.imageUseCount[imageKey(image)]++
	}
	s.mu.Unlock()
}

func (s *firecrackerBackendServices) gcImageCache() {
	reapStaleRemovingSandboxDirs(s.config.StateRoot, staleRemovingSandboxDirGrace)
	s.pruneExpiredImageDeliveries()
	s.mu.RLock()
	useCount := make(map[string]int64, len(s.imageUseCount))
	for digest, uses := range s.imageUseCount {
		useCount[digest] = uses
	}
	s.mu.RUnlock()
	removed, err := garbageCollectImages(s.config.StateRoot, s.imageCacheLimitBytes, useCount)
	if err != nil {
		klog.V(2).InfoS("firecracker image cache GC skipped", "err", err)
		return
	}
	if len(removed) > 0 {
		klog.InfoS("firecracker image cache GC removed unreferenced images", "digests", removed)
	}
}

func (s *firecrackerBackendServices) agentClientOrNil() (AgentClient, error) {
	s.mu.RLock()
	client := s.agentClient
	s.mu.RUnlock()
	if client != nil {
		return client, nil
	}
	if s.agentSocket == "" {
		return nil, nil
	}
	built, err := NewAgentClient(s.agentSocket, s.namespace, s.podUID)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.agentClient == nil {
		s.agentClient = built
	}
	client = s.agentClient
	s.mu.Unlock()
	return client, nil
}

func (s *firecrackerBackendServices) warmPullRequestID(image string) string {
	if s.podUID == "" {
		return "warm-pull-" + imageKey(image)
	}
	return "warm-pull-" + s.podUID + "-" + imageKey(image)
}

func (s *firecrackerBackendServices) effectiveOCISocketPath() string {
	if s.ociSocketPath != "" {
		return s.ociSocketPath
	}
	return filepath.Join(runtimecatalog.OCISocketDir, "ublkd.sock")
}

func (s *firecrackerBackendServices) now() time.Time {
	if s.clock != nil {
		return s.clock()
	}
	return time.Now()
}

func (s *firecrackerBackendServices) probe(ctx context.Context) CapabilityReport {
	ociOn := os.Getenv("FAST_SANDBOX_OCI_ENABLED") == ociEnabled
	drainPaths := runtimeDrainMarkerPaths(s.agentSocket, s.effectiveOCISocketPath(), s.drainMarkerPath, ociOn)
	return probeFirecrackerCapabilities(ctx, s.profile, s.config, s.stat, s.agentClientOrNil, drainPaths, s.now())
}

// CheckNodeRuntimeHealth performs a lightweight fail-fast check of node-level
// runtime dependencies (preStop drain markers, runtime.sock, and ublkd.sock
// when OCI is enabled) so Fastlet can fence new unpinned creates during a
// firecracker-runtime DaemonSet rollout.
func (s *firecrackerBackendServices) CheckNodeRuntimeHealth(ctx context.Context) error {
	ociOn := os.Getenv("FAST_SANDBOX_OCI_ENABLED") == ociEnabled
	drainPaths := runtimeDrainMarkerPaths(s.agentSocket, s.effectiveOCISocketPath(), s.drainMarkerPath, ociOn)
	if err := checkRuntimeDrainMarkers(drainPaths, s.now()); err != nil {
		return err
	}
	if s.agentSocket != "" || s.hasAgentClient() {
		agent, err := s.agentClientOrNil()
		if err != nil {
			return fmt.Errorf("firecracker runtime-agent client error: %w", err)
		}
		if agent != nil {
			if err := agent.Health(ctx); err != nil {
				return fmt.Errorf("runtime-agent unavailable: %w", err)
			}
		}
	}
	if ociOn {
		if _, err := ublkd.PingSocketOnce(ctx, s.effectiveOCISocketPath()); err != nil {
			return fmt.Errorf("node ublkd unavailable: %w", err)
		}
	}
	return nil
}

func (s *firecrackerBackendServices) reclaimCheckpointBlobs(ctx context.Context, minFree int64) error {
	return reclaimCheckpointBlobsWith(ctx, s.config.StateRoot, s.ociRoot, s.config.VMMDir, s.config.BinaryPath, minFree, s.runFSBVM)
}

func (s *firecrackerBackendServices) RuntimeResourceAvailable() bool {
	return s.networkManager != nil && s.networkManager.Snapshot().Clean > 0
}

func (s *firecrackerBackendServices) ListImages(_ context.Context) ([]string, error) {
	return listCachedImages(s.config.StateRoot)
}

func (s *firecrackerBackendServices) PullImage(ctx context.Context, image string) error {
	if err := validateOCISupport(image); err != nil {
		return err
	}
	if strings.HasPrefix(image, ocitemplate.Prefix) {
		return prewarmOCIWith(ctx, s.config.StateRoot, s.ociRoot, s.config.VMMDir, s.config.BinaryPath, image, s.registryProvider, s.runFSBVM)
	}
	client, err := s.agentClientOrNil()
	if err == nil && client != nil {
		if _, err := client.PinImage(ctx, s.warmPullRequestID(image), image); err != nil {
			if !errors.Is(err, errAgentUnreachable) {
				return err
			}
		} else {
			s.touchImage(image)
			return nil
		}
	}
	if _, err := resolveRootfsImage(s.config.StateRoot, image); err != nil {
		return err
	}
	s.touchImage(image)
	return nil
}

func (s *firecrackerBackendServices) DeliverImage(_ context.Context, image string) (runtimecontract.ImageDeliveryStatus, error) {
	if strings.TrimSpace(image) == "" {
		return "", fmt.Errorf("%w: image reference is required", ErrInvalidConfig)
	}
	return s.deliverReference(image, func(ctx context.Context) error {
		client, err := s.agentClientOrNil()
		if err != nil {
			return err
		}
		if client == nil {
			return fmt.Errorf("%w: runtime-agent disappeared while delivering %q", ErrImageNotReady, image)
		}
		_, err = client.PinImage(ctx, s.warmPullRequestID(image), image)
		return err
	})
}

func (s *firecrackerBackendServices) DeliverCheckpoint(_ context.Context, restore *fastletapi.RestoreSpec) (runtimecontract.ImageDeliveryStatus, error) {
	if restore == nil || strings.TrimSpace(restore.ManifestRef) == "" || strings.TrimSpace(restore.ArtifactDigest) == "" {
		return "", fmt.Errorf("%w: checkpoint manifestRef and artifactDigest are required", ErrInvalidConfig)
	}
	if strings.HasPrefix(restore.ManifestRef, ocitemplate.Prefix) {
		if err := ocitemplate.ValidateDigestReference(restore.ManifestRef, restore.ArtifactDigest); err != nil {
			return "", fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
		return s.DeliverImage(context.Background(), restore.ManifestRef)
	}
	if isProvisionalOCICheckpointRef(restore.ManifestRef) {
		if s.artifacts == nil {
			return "", fmt.Errorf("%w: provisional OCI checkpoint store is unavailable", runtimecontract.ErrLocalArtifactUnavailable)
		}
		return s.artifacts.CheckProvisionalCheckpoint(restore.ManifestRef, restore.ArtifactDigest)
	}
	reference := artifacts.CheckpointReference(restore.ArtifactDigest)
	return s.deliverReference(reference, func(ctx context.Context) error {
		client, err := s.agentClientOrNil()
		if err != nil {
			return err
		}
		if client == nil {
			return fmt.Errorf("%w: runtime-agent disappeared while delivering checkpoint %q", ErrImageNotReady, reference)
		}
		_, err = client.PinCheckpoint(ctx, s.warmPullRequestID(reference), reference, restore.ManifestRef, restore.ArtifactDigest)
		return err
	})
}

func (s *firecrackerBackendServices) deliverReference(reference string, pin func(context.Context) error) (runtimecontract.ImageDeliveryStatus, error) {
	if err := validateOCISupport(reference); err != nil {
		return "", err
	}
	if strings.HasPrefix(reference, ocitemplate.Prefix) {
		if err := validateOCIReference(reference); err != nil {
			return "", err
		}
		return runtimecontract.ImageDelivered, nil
	}
	requireCommit := s.agentSocket != "" || s.hasAgentClient()
	if err := verifyDeliveredImage(s.config.StateRoot, reference, requireCommit); err == nil {
		s.touchImage(reference)
		s.evictIdleCheckpointDelivery(reference)
		return runtimecontract.ImageDelivered, nil
	}
	client, err := s.agentClientOrNil()
	if err != nil {
		return "", err
	}
	if client == nil {
		return "", fmt.Errorf("%w: %q is not cached and no runtime-agent is configured to deliver it", ErrImageNotReady, reference)
	}

	s.mu.Lock()
	key := imageKey(reference)
	entry := s.imageDeliveries[key]
	if entry == nil {
		entry = &imageDelivery{}
		s.imageDeliveries[key] = entry
	}
	s.mu.Unlock()

	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.inFlight {
		return runtimecontract.ImageDelivering, nil
	}
	if err := verifyDeliveredImage(s.config.StateRoot, reference, requireCommit); err == nil {
		s.touchImage(reference)
		return runtimecontract.ImageDelivered, nil
	}
	failureWindow := s.imageDeliveryFailureWindow
	if failureWindow <= 0 {
		failureWindow = defaultImageDeliveryFailureWindow
	}
	if entry.failedErr != nil && time.Since(entry.failedAt) < failureWindow {
		return "", entry.failedErr
	}
	entry.inFlight = true
	entry.failedErr = nil
	entry.failedAt = time.Time{}
	go s.runDeliveryAttempt(reference, requireCommit, pin, entry)
	return runtimecontract.ImageDelivering, nil
}

func (s *firecrackerBackendServices) runDeliveryAttempt(reference string, requireCommit bool, pin func(context.Context) error, entry *imageDelivery) {
	timeout := s.imageDeliveryAttemptTimeout
	if timeout <= 0 {
		timeout = defaultImageDeliveryAttemptTimeout
	}
	attemptCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	err := pin(attemptCtx)
	if err == nil {
		if resolveErr := verifyDeliveredImage(s.config.StateRoot, reference, requireCommit); resolveErr != nil {
			err = fmt.Errorf("%w: runtime-agent reports %q delivered but no committed restore set exists in the local cache", ErrImageNotReady, reference)
		} else {
			s.touchImage(reference)
		}
	}
	entry.mu.Lock()
	entry.inFlight = false
	if err == nil {
		entry.failedErr = nil
		entry.failedAt = time.Time{}
	} else {
		entry.failedErr = err
		entry.failedAt = time.Now()
	}
	entry.mu.Unlock()
	if err == nil {
		s.evictIdleCheckpointDelivery(reference)
	} else {
		klog.ErrorS(err, "firecracker artifact delivery attempt failed", "reference", reference)
	}
}

func (s *firecrackerBackendServices) evictIdleCheckpointDelivery(reference string) {
	if !strings.HasPrefix(reference, "checkpoint:") {
		return
	}
	key := imageKey(reference)
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.imageDeliveries[key]
	if entry == nil {
		return
	}
	entry.mu.Lock()
	idle := !entry.inFlight && entry.failedErr == nil
	entry.mu.Unlock()
	if idle {
		delete(s.imageDeliveries, key)
	}
}

func (s *firecrackerBackendServices) pruneExpiredImageDeliveries() {
	failureWindow := s.imageDeliveryFailureWindow
	if failureWindow <= 0 {
		failureWindow = defaultImageDeliveryFailureWindow
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, entry := range s.imageDeliveries {
		if entry == nil {
			delete(s.imageDeliveries, key)
			continue
		}
		entry.mu.Lock()
		expiredFailed := !entry.inFlight && entry.failedErr != nil && time.Since(entry.failedAt) >= failureWindow
		entry.mu.Unlock()
		if expiredFailed {
			delete(s.imageDeliveries, key)
		}
	}
}

func (s *firecrackerBackendServices) hasAgentClient() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.agentClient != nil
}
