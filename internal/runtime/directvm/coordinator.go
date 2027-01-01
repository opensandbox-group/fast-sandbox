package directvm

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/klog/v2"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	infracontract "fast-sandbox/internal/infra/contract"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	volumecontract "fast-sandbox/internal/volume/contract"
)

const defaultCleanupTimeout = 30 * time.Second

func detachCleanupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithTimeout(context.WithoutCancel(ctx), defaultCleanupTimeout)
}

// Compile-time assertions that Coordinator satisfies the FSEP-0006 outer
// contracts defined in internal/runtime/contract.
var (
	_ runtimecontract.SandboxRuntime         = (*Coordinator)(nil)
	_ runtimecontract.AccessProvider         = (*Coordinator)(nil)
	_ runtimecontract.SnapshotCapability     = (*Coordinator)(nil)
	_ runtimecontract.RecoveryReconciler     = (*Coordinator)(nil)
	_ runtimecontract.TerminalFailureHandler = (*Coordinator)(nil)
	_ runtimecontract.AsyncRuntimeReaper     = (*Coordinator)(nil)
)

// Config wires the pluggable artifact, storage, persistence, shared-resource,
// and VMM dependencies of a DirectVM Coordinator.
type Config struct {
	PodUID          string
	Namespace       string
	ResidualProcess runtimecatalog.ResidualProcessKind
	StateRoot       string
	StagingRoot     string

	Artifacts ArtifactStore
	Storage   InstanceStorage
	// RootfsCutter optionally supplies rootfs cuts for separately managed disks
	// when Storage itself does not implement RootfsCutter. Jointly attached
	// disks always use their own PreparedBoot/DiskAttachment cutter.
	RootfsCutter RootfsCutter
	Store        InstanceStore
	VMM          VMM
	VMMState     VMMState

	Network      NetworkManager
	Cgroups      CgroupManager
	Infra        InfraManager
	GuestInfra   GuestInfraDeliverer
	RestoreInfra RestoreInfraQualifier
	StateMover   runtimecontract.StateMover
	VolumeDriver volumecontract.VolumeDriver

	SnapshotChecker    SnapshotEligibilityChecker
	SnapshotCleaner    SnapshotStagingCleaner
	PublishingRecorder PublishingMetadataRecorder

	NodeCapabilities runtimecontract.NodeCapabilities

	// Optional passthrough capabilities surfaced on Backend.Capabilities.
	Cache                   runtimecontract.ArtifactCache
	ImageDelivery           runtimecontract.ImageDelivery
	CheckpointDelivery      runtimecontract.CheckpointDelivery
	ResourceAdmission       runtimecontract.ResourceAdmission
	SnapshotPublishRecovery runtimecontract.SnapshotPublishRecoverer
	SnapshotPins            runtimecontract.SnapshotPinObserver

	Now                func() time.Time
	OnImportStateError func(sandboxUID string, kind runtimecontract.StateKind, err error)
}

type sandboxLockEntry struct {
	ch   chan struct{}
	refs int
}

// Coordinator implements FSEP-0006's engine-neutral DirectVM lifecycle
// coordinator on top of pluggable ArtifactStore, InstanceStorage,
// InstanceStore, VMM, VMMState, and Fastlet's shared resource managers.
type Coordinator struct {
	podUID          string
	namespace       string
	residualProcess runtimecatalog.ResidualProcessKind
	stateRoot       string
	stagingRoot     string

	artifacts    ArtifactStore
	storage      InstanceStorage
	rootfsCutter RootfsCutter
	store        InstanceStore
	vmm          VMM
	vmmState     VMMState

	network      NetworkManager
	cgroups      CgroupManager
	infra        InfraManager
	guestInfra   GuestInfraDeliverer
	restoreInfra RestoreInfraQualifier
	stateMover   runtimecontract.StateMover
	volumeDriver volumecontract.VolumeDriver

	snapshotChecker    SnapshotEligibilityChecker
	snapshotCleaner    SnapshotStagingCleaner
	publishingRecorder PublishingMetadataRecorder

	nodeCaps runtimecontract.NodeCapabilities

	cache                   runtimecontract.ArtifactCache
	imageDelivery           runtimecontract.ImageDelivery
	checkpointDelivery      runtimecontract.CheckpointDelivery
	resourceAdmission       runtimecontract.ResourceAdmission
	snapshotPublishRecovery runtimecontract.SnapshotPublishRecoverer
	snapshotPins            runtimecontract.SnapshotPinObserver

	now                func() time.Time
	onImportStateError func(sandboxUID string, kind runtimecontract.StateKind, err error)

	locksMu sync.Mutex
	locks   map[string]*sandboxLockEntry
}

// New validates Config and constructs a DirectVM Coordinator.
func New(cfg Config) (*Coordinator, error) {
	if cfg.Artifacts == nil {
		return nil, fmt.Errorf("%w: artifact store is required", runtimecontract.ErrInvalidConfig)
	}
	if cfg.Store == nil {
		return nil, fmt.Errorf("%w: instance store is required", runtimecontract.ErrInvalidConfig)
	}
	if cfg.VMM == nil {
		return nil, fmt.Errorf("%w: VMM engine is required", runtimecontract.ErrInvalidConfig)
	}

	nodeCaps := cfg.NodeCapabilities
	if cfg.VMMState == nil {
		nodeCaps.RootfsOnlySnapshots = false
		nodeCaps.NativeRootfsOnlySnapshots = false
	}
	if !nodeCaps.RootfsOnlySnapshots {
		nodeCaps.NativeRootfsOnlySnapshots = false
	}
	nodeCaps.Volumes = cfg.VolumeDriver != nil

	stagingRoot := cfg.StagingRoot
	if stagingRoot == "" && cfg.StateRoot != "" {
		stagingRoot = filepath.Join(cfg.StateRoot, "snapshots")
	}

	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	onImportErr := cfg.OnImportStateError
	if onImportErr == nil {
		onImportErr = func(sandboxUID string, kind runtimecontract.StateKind, err error) {
			klog.ErrorS(err, "directvm restore platform state import degraded",
				"sandboxID", sandboxUID, "stateKind", kind)
		}
	}

	return &Coordinator{
		podUID:                  cfg.PodUID,
		namespace:               cfg.Namespace,
		residualProcess:         cfg.ResidualProcess,
		stateRoot:               cfg.StateRoot,
		stagingRoot:             stagingRoot,
		artifacts:               cfg.Artifacts,
		storage:                 cfg.Storage,
		rootfsCutter:            cfg.RootfsCutter,
		store:                   cfg.Store,
		vmm:                     cfg.VMM,
		vmmState:                cfg.VMMState,
		network:                 cfg.Network,
		cgroups:                 cfg.Cgroups,
		infra:                   cfg.Infra,
		guestInfra:              cfg.GuestInfra,
		restoreInfra:            cfg.RestoreInfra,
		stateMover:              cfg.StateMover,
		volumeDriver:            cfg.VolumeDriver,
		snapshotChecker:         cfg.SnapshotChecker,
		snapshotCleaner:         cfg.SnapshotCleaner,
		publishingRecorder:      cfg.PublishingRecorder,
		nodeCaps:                nodeCaps,
		cache:                   cfg.Cache,
		imageDelivery:           cfg.ImageDelivery,
		checkpointDelivery:      cfg.CheckpointDelivery,
		resourceAdmission:       cfg.ResourceAdmission,
		snapshotPublishRecovery: cfg.SnapshotPublishRecovery,
		snapshotPins:            cfg.SnapshotPins,
		now:                     nowFn,
		onImportStateError:      onImportErr,
		locks:                   make(map[string]*sandboxLockEntry),
	}, nil
}

// Backend assembles the Fastlet-facing runtimecontract.Backend from this
// Coordinator and its configured optional capabilities.
func (c *Coordinator) Backend() runtimecontract.Backend {
	caps := runtimecontract.Capabilities{
		Node:                    c.nodeCaps,
		SnapshotPublishRecovery: c.snapshotPublishRecovery,
		SnapshotPins:            c.snapshotPins,
		Cache:                   c.cache,
		ImageDelivery:           c.imageDelivery,
		CheckpointDelivery:      c.checkpointDelivery,
		Access:                  c,
		ResourceAdmission:       c.resourceAdmission,
		LiveRecovery:            c,
		TerminalFailure:         c,
		AsyncReaper:             c,
	}
	if c.vmmState != nil {
		caps.Snapshots = c
	}
	return runtimecontract.Backend{
		Runtime:      c,
		Capabilities: caps,
	}
}

func (c *Coordinator) lockSandbox(ctx context.Context, sandboxUID string) (func(), error) {
	if sandboxUID == "" {
		return nil, fmt.Errorf("%w: sandbox UID is required", runtimecontract.ErrInvalidConfig)
	}
	c.locksMu.Lock()
	entry := c.locks[sandboxUID]
	if entry == nil {
		entry = &sandboxLockEntry{ch: make(chan struct{}, 1)}
		c.locks[sandboxUID] = entry
	}
	entry.refs++
	c.locksMu.Unlock()

	select {
	case entry.ch <- struct{}{}:
		return func() {
			<-entry.ch
			c.releaseLockRef(sandboxUID, entry)
		}, nil
	case <-ctx.Done():
		c.releaseLockRef(sandboxUID, entry)
		return nil, ctx.Err()
	}
}

func (c *Coordinator) releaseLockRef(sandboxUID string, entry *sandboxLockEntry) {
	c.locksMu.Lock()
	entry.refs--
	if entry.refs == 0 && c.locks[sandboxUID] == entry {
		delete(c.locks, sandboxUID)
	}
	c.locksMu.Unlock()
}

func (c *Coordinator) lookupCurrent(ctx context.Context, sandboxUID string) (InstanceRecord, bool, error) {
	rec, err := c.store.Current(ctx, sandboxUID)
	if err != nil {
		if errors.Is(err, runtimecontract.ErrSandboxNotFound) {
			return InstanceRecord{}, false, nil
		}
		return InstanceRecord{}, false, err
	}
	if rec == nil {
		return InstanceRecord{}, false, nil
	}
	return *rec, true, nil
}

func (c *Coordinator) lookupExact(ctx context.Context, identity fastletapi.SandboxIdentity) (InstanceRecord, bool, error) {
	rec, err := c.store.FindExact(ctx, identity)
	if err != nil {
		if errors.Is(err, runtimecontract.ErrSandboxNotFound) {
			return InstanceRecord{}, false, nil
		}
		return InstanceRecord{}, false, err
	}
	if rec == nil {
		return InstanceRecord{}, false, nil
	}
	return *rec, true, nil
}

func (c *Coordinator) newVMRef(identity fastletapi.SandboxIdentity) VMRef {
	ref := VMRef{
		Identity:    identity,
		ContainerID: identity.RuntimeInstanceID,
	}
	if ref.ContainerID == "" {
		ref.ContainerID = identity.SandboxUID
	}
	if c.stateRoot != "" {
		ref.Dir = filepath.Join(c.stateRoot, "sandboxes", identity.SandboxUID)
		ref.ControlEndpoint = filepath.Join(ref.Dir, "vmm.sock")
	}
	return ref
}

func (c *Coordinator) newDiskRef(identity fastletapi.SandboxIdentity, provider string) DiskRef {
	ref := DiskRef{
		Identity: identity,
		Provider: provider,
	}
	if c.stateRoot != "" {
		ref.Path = filepath.Join(c.stateRoot, "sandboxes", identity.SandboxUID, "rootfs.img")
	}
	return ref
}

func (c *Coordinator) networkOwner(identity fastletapi.SandboxIdentity) fastletnetwork.Owner {
	return fastletnetwork.Owner{
		SandboxUID:         identity.SandboxUID,
		SandboxName:        identity.Name,
		SandboxNamespace:   identity.Namespace,
		InstanceGeneration: identity.InstanceGeneration,
		RuntimeInstanceID:  identity.RuntimeInstanceID,
		AssignmentAttempt:  identity.AssignmentAttempt,
		ResidualProcess:    c.residualProcess,
	}
}

func (c *Coordinator) validatePodScope(identity fastletapi.SandboxIdentity) error {
	if c.podUID != "" && identity.FastletPodUID != "" && identity.FastletPodUID != c.podUID {
		return fmt.Errorf("%w: fastletPodUid %q does not match pod %q",
			ErrIdentityMismatch, identity.FastletPodUID, c.podUID)
	}
	return nil
}

func networkAllocationFromSlot(slot *fastletnetwork.Slot) fastletapi.NetworkAllocation {
	if slot == nil {
		return fastletapi.NetworkAllocation{}
	}
	return fastletapi.NetworkAllocation{
		SlotID:        slot.ID,
		NamespacePath: slot.HostNetNSPath,
		IP:            slot.IP,
		Gateway:       slot.Gateway,
		DNSPath:       slot.DNSPath,
		PrivateCIDR:   slot.PrivateCIDR,
		HostVeth:      slot.HostVeth,
	}
}

func bootParamsForRecord(record InstanceRecord) BootParameters {
	if record.Prepared != nil {
		return record.Prepared.Boot
	}
	return BootParameters{}
}

func activeDiskForRecord(record InstanceRecord) (DiskAttachment, bool) {
	if record.Prepared != nil && record.Prepared.AttachedRootDisk != nil {
		return *record.Prepared.AttachedRootDisk, true
	}
	if record.SeparateDisk != nil {
		return *record.SeparateDisk, true
	}
	return DiskAttachment{}, false
}

func sandboxLimitsFromConfig(cfg fastletapi.RuntimeSandboxConfig) (podcgroup.SandboxLimits, error) {
	cpuLimit, err := resource.ParseQuantity(cfg.Limits.CPU)
	if err != nil || cpuLimit.Sign() <= 0 {
		return podcgroup.SandboxLimits{}, fmt.Errorf("%w: invalid CPU limit %q", runtimecontract.ErrInvalidConfig, cfg.Limits.CPU)
	}
	cpuReq := cpuLimit
	if cfg.CPURequest != "" {
		parsedReq, reqErr := resource.ParseQuantity(cfg.CPURequest)
		if reqErr != nil || parsedReq.Sign() <= 0 {
			return podcgroup.SandboxLimits{}, fmt.Errorf("%w: invalid CPU request %q", runtimecontract.ErrInvalidConfig, cfg.CPURequest)
		}
		cpuReq = parsedReq
	}
	if cfg.Limits.PIDs <= 0 {
		return podcgroup.SandboxLimits{}, fmt.Errorf("%w: invalid PIDs limit %d", runtimecontract.ErrInvalidConfig, cfg.Limits.PIDs)
	}
	return podcgroup.SandboxLimits{
		CPU:        cpuLimit,
		CPURequest: cpuReq,
		PIDs:       cfg.Limits.PIDs,
	}, nil
}

func runtimeObservationFromVM(record InstanceRecord, obs VMObservation, inspectErr error) runtimecontract.RuntimeObservation {
	if record.Phase == InstancePhaseTerminalFailed {
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationTerminalFailed,
			Message: record.FailureMessage,
		}
	}
	if inspectErr != nil {
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationUnknown,
			Message: inspectErr.Error(),
		}
	}
	switch obs.State {
	case VMProcessExited:
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationExitedConfirmed,
			Message: obs.Message,
		}
	case VMProcessRunning:
		if !obs.BootVerified {
			msg := obs.Message
			if msg == "" {
				msg = "VMM process running but boot not yet verified"
			}
			return runtimecontract.RuntimeObservation{
				State:   runtimecontract.ObservationStarting,
				Message: msg,
			}
		}
		if obs.CaptureInFlight || record.CaptureFenced || record.PendingCheckpointExport != nil {
			return runtimecontract.RuntimeObservation{
				State:   runtimecontract.ObservationUnknown,
				Message: "sandbox is fenced by an in-flight capture",
			}
		}
		if record.BootRecoveryPending {
			return runtimecontract.RuntimeObservation{
				State:   runtimecontract.ObservationStarting,
				Message: "sandbox boot recovery is pending",
			}
		}
		if record.RecoveryRequired {
			return runtimecontract.RuntimeObservation{
				State:   runtimecontract.ObservationUnknown,
				Message: "sandbox is fenced pending recovery reconciliation",
			}
		}
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationRunningVerified,
			Message: obs.Message,
		}
	case VMProcessStarting:
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationStarting,
			Message: obs.Message,
		}
	case VMProcessPaused:
		msg := obs.Message
		if msg == "" {
			msg = "VMM process is paused"
		}
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationUnknown,
			Message: msg,
		}
	case VMProcessUnknown:
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationUnknown,
			Message: obs.Message,
		}
	default:
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationUnknown,
			Message: fmt.Sprintf("unrecognized VMM process state %q", obs.State),
		}
	}
}

func projectSandbox(record InstanceRecord, obs runtimecontract.RuntimeObservation, recovered bool) *runtimecontract.Sandbox {
	pid := record.PID
	sb := &runtimecontract.Sandbox{
		Config:                 record.Config,
		Allocation:             record.Allocation,
		Observation:            obs,
		RecoveryRequired:       record.RecoveryRequired,
		BootRecoveryPending:    record.BootRecoveryPending,
		Recovered:              recovered,
		ContainerID:            record.Attempt.ContainerID,
		PID:                    pid,
		CreatedAt:              record.CreatedAt,
		UserProcessStartedAt:   record.UserProcessStartedAt,
		UserProcessStartSource: record.UserProcessStartSource,
	}
	if len(record.InfraServices) > 0 {
		sb.InfraServices = append([]infracontract.ServiceEndpoint(nil), record.InfraServices...)
	}
	if len(record.InfraDiagnostics) > 0 {
		sb.InfraDiagnostics = append([]infracontract.ComponentDiagnostic(nil), record.InfraDiagnostics...)
	}
	return sb
}

func carriedPlatformState(prepared *PreparedBoot) map[runtimecontract.StateKind]string {
	if prepared == nil {
		return nil
	}
	var count int
	count += len(prepared.PlatformState)
	if prepared.StateFiles != nil {
		count += len(prepared.StateFiles.PlatformState)
	}
	if count == 0 {
		return nil
	}
	merged := make(map[runtimecontract.StateKind]string, count)
	for kind, path := range prepared.PlatformState {
		if path != "" {
			merged[kind] = path
		}
	}
	if prepared.StateFiles != nil {
		for kind, path := range prepared.StateFiles.PlatformState {
			if path != "" {
				merged[kind] = path
			}
		}
	}
	if len(merged) == 0 {
		return nil
	}
	return merged
}

func (c *Coordinator) completePendingPlatformStateImport(ctx context.Context, record *InstanceRecord) error {
	if !record.PendingPlatformStateImport {
		return nil
	}
	files := carriedPlatformState(record.Prepared)
	if len(files) > 0 {
		uid := record.Config.Identity.SandboxUID
		isRestore := record.Config.Desired.Restore != nil ||
			(record.Prepared != nil && record.Prepared.Boot.Kind == BootKindCheckpoint)
		if c.stateMover == nil {
			if files[runtimecontract.StateKindVault] != "" {
				return fmt.Errorf("import vault state for sandbox %s: no StateMover configured", uid)
			}
			record.PendingPlatformStateImport = false
			return nil
		}
		importCtx := runtimecontract.WithStateTransferIdentity(ctx, runtimecontract.StateTransferIdentity{
			Identity: record.Config.Identity,
			Network:  record.Allocation.Network,
			Restored: isRestore,
		})
		if isRestore {
			if err := c.importPlatformStateWith(importCtx, uid, files, c.stateMover.ImportState); err != nil {
				return err
			}
		} else if carrier, ok := c.stateMover.(TemplateStateMover); ok {
			if err := c.importPlatformStateWith(importCtx, uid, files, carrier.ImportTemplateState); err != nil {
				return err
			}
		} else if files[runtimecontract.StateKindVault] != "" {
			return fmt.Errorf("import template vault state for sandbox %s: StateMover does not support template state transfer", uid)
		}
	}
	record.PendingPlatformStateImport = false
	return nil
}

func (c *Coordinator) importPlatformStateWith(
	ctx context.Context,
	sandboxUID string,
	files map[runtimecontract.StateKind]string,
	importFn func(context.Context, string, runtimecontract.StateKind, string) error,
) error {
	if importFn == nil || len(files) == 0 {
		return nil
	}
	// Deterministic ordering: vault first, policy second, then any remaining kinds.
	ordered := make([]runtimecontract.StateKind, 0, len(files))
	seen := make(map[runtimecontract.StateKind]struct{}, len(files))
	for _, preferred := range []runtimecontract.StateKind{runtimecontract.StateKindVault, runtimecontract.StateKindPolicy} {
		if path, ok := files[preferred]; ok && path != "" {
			ordered = append(ordered, preferred)
			seen[preferred] = struct{}{}
		}
	}
	extras := make([]string, 0, len(files))
	for kind, path := range files {
		if _, ok := seen[kind]; ok || path == "" {
			continue
		}
		extras = append(extras, string(kind))
	}
	sort.Strings(extras)
	for _, k := range extras {
		ordered = append(ordered, runtimecontract.StateKind(k))
	}
	for _, kind := range ordered {
		if err := importFn(ctx, sandboxUID, kind, files[kind]); err != nil {
			if kind == runtimecontract.StateKindVault {
				// Fail closed on vault state import (OSEP-0040): abort launch
				// and roll back without consuming one-shot checkpoints.
				return fmt.Errorf("import %s state for sandbox %s: %w", kind, sandboxUID, err)
			}
			// Policy import retains its degrade-to-CRD-binding posture.
			c.onImportStateError(sandboxUID, kind, err)
		}
	}
	return nil
}
