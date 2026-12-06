package firecracker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"k8s.io/klog/v2"

	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	infracontract "fast-sandbox/internal/infra/contract"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

func (d *Driver) planSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (plan *directvm.CreateAttempt[*SandboxState], existing *runtimecontract.Sandbox, resultErr error) {
	config := &input.Sandbox
	identity := config.Identity
	spec := config.Desired
	if identity.SandboxUID == "" || identity.FastletPodUID == "" ||
		identity.InstanceGeneration <= 0 || identity.RuntimeInstanceID == "" || identity.AssignmentAttempt <= 0 {
		return nil, nil, fmt.Errorf("%w: complete Firecracker Sandbox identity is required", ErrInvalidConfig)
	}
	d.mu.RLock()
	stateRoot := d.config.StateRoot
	manager := d.networkManager
	runtimeCgroups := d.runtimeCgroups
	d.mu.RUnlock()
	// The cgroup identifies the VMM if Fastlet exits before persisting its PID.
	if spec.RootfsBootDigest != "" && runtimeCgroups == nil {
		return nil, nil, fmt.Errorf("%w: RootfsOnly resource overrides require a runtime cgroup manager", ErrInvalidConfig)
	}
	if manager == nil {
		return nil, nil, fmt.Errorf("%w: firecracker requires the Fastlet network manager", ErrNetworkUnavailable)
	}

	artifactStore := &bootArtifacts{driver: d}
	source, err := artifactStore.ResolveBoot(ctx, *config)
	if err != nil {
		return nil, nil, err
	}

	releaseLifecycle, err := d.lockSandboxEnsure(ctx, stateRoot, identity.SandboxUID)
	if err != nil {
		return nil, nil, err
	}
	defer func() {
		if plan == nil {
			releaseLifecycle()
		}
	}()
	directory, err := sandboxDir(stateRoot, identity.SandboxUID)
	if err != nil {
		return nil, nil, err
	}

	existingState, err := loadState(directory)
	switch {
	case err == nil:
		adopted, err := d.adoptOrReleaseExisting(ctx, config, existingState, directory, runtimeCgroups)
		if err != nil || adopted != nil {
			return nil, adopted, err
		}
	case !errors.Is(err, os.ErrNotExist):
		return nil, nil, fmt.Errorf("read current VM owner: %w", err)
	}
	attempt := directvm.VMRef{Identity: identity, Directory: directory}
	host := &firecrackerAttempt{
		driver: d, config: *config, artifacts: artifactStore, source: source, ref: attempt,
		network: manager, cgroups: runtimeCgroups, started: time.Now(),
	}
	return &directvm.CreateAttempt[*SandboxState]{
		VM: attempt, Record: &SandboxState{Config: *config, Phase: PhasePreparing},
		Source: source, Artifacts: artifactStore, Host: host, Unlock: releaseLifecycle,
	}, nil, nil
}

func (d *Driver) adoptOrReleaseExisting(ctx context.Context, config *fastletapi.RuntimeSandboxConfig, existing *SandboxState, directory string, runtimeCgroups *podcgroup.RuntimeManager) (*SandboxMetadata, error) {
	identity := config.Identity
	if existing.BootRecoveryError != "" {
		return nil, fmt.Errorf("rootfs boot recovery pending: %s", existing.BootRecoveryError)
	}
	previousPodReclaimed := d.podUID != "" && identity.FastletPodUID == d.podUID &&
		existing.Config.Identity.FastletPodUID != d.podUID && existing.Phase == PhaseFailed &&
		existing.PID == 0 && existing.FailureMessage == orphanedCaptureFailure
	if !previousPodReclaimed && !runtimecontract.SameRuntimeIdentity(existing.Config.Identity, identity) &&
		runtimecontract.IdentityOrder(identity, existing.Config.Identity) <= 0 {
		return nil, runtimecontract.ErrSandboxIdentityMismatch
	}
	alive, probeErr := d.probeVM(observability.WithoutTracing(ctx), existing)
	if probeErr == nil && alive {
		if runtimecontract.SameRuntimeIdentity(existing.Config.Identity, identity) && existing.Phase == PhaseRunning {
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
	return nil, d.cleanupStale(ctx, directory, existing)
}

type firecrackerAttempt struct {
	driver        *Driver
	config        fastletapi.RuntimeSandboxConfig
	artifacts     *bootArtifacts
	source        directvm.ArtifactRef
	ref           directvm.VMRef
	network       *fastletnetwork.Manager
	cgroups       *podcgroup.RuntimeManager
	started       time.Time
	acquiredSlot  bool
	preparedInfra bool
}

func (a *firecrackerAttempt) Start(ctx context.Context, prepared directvm.PreparedBoot) (_ *SandboxMetadata, resultErr error) { //nolint:funlen,gocognit,gocyclo,maintidx // Ordered Firecracker host and guest preparation.
	d := a.driver
	config := &a.config
	manager, runtimeCgroups := a.network, a.cgroups
	identity, directory := a.ref.Identity, a.ref.Directory
	stateRoot, restoreRef := d.config.StateRoot, a.source.Reference
	isOCI := strings.HasPrefix(restoreRef, ocitemplate.Prefix)
	rootfsDriveName := rootfsImageName
	if isOCI {
		rootfsDriveName = rootfsDeviceName
	}
	owner := d.networkOwner(config)
	var ociRootfs, rootfsKernel, bootKernelSHA256 string
	var ociPrepareDur time.Duration
	if prepared.AttachedRootfs != nil {
		ociRootfs = prepared.AttachedRootfs.Path
		ociPrepareDur = time.Since(a.started)
	}
	vmstatePath, memoryPath := prepared.State.State, prepared.State.Memory
	restoreMetadata, selectedVMM := prepared.Manifest, a.artifacts.selection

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
	binaryPath, jailerPath := d.config.BinaryPath, d.config.JailerPath
	if selectedVMM != nil {
		binaryPath, jailerPath = selectedVMM.BinaryPath, selectedVMM.JailerPath
	}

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
	a.acquiredSlot = true

	// The per-restore guest data plane: every slot netns translates its
	// slot IP to the SAME baked guest address (clone model). The address
	// comes from the cached manifest guestNetwork; the BakedGuestIP
	// convention is the fallback for hand-seeded caches. Slots are prepared
	// before the image is known, so the NAT rules are applied now.
	guestIP, guestMTU, err := resolveRestoreGuestIP(stateRoot, restoreRef, slot, restoreMetadata)
	if err != nil {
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
			storage := nativeInstanceStorage{stateRoot: stateRoot}
			attachment, prepareErr := storage.Prepare(ctx, directvm.DiskRef{VM: a.ref}, a.source)
			ociRootfs, err = attachment.Path, prepareErr
		}
		if err == nil {
			prepareInstance := func() (string, string, string, error) {
				switch {
				case restoreMetadata.IsRootfsOnly():
					return d.prepareRootfsBootInstance(identity.SandboxUID, directory, ociRootfs, rootfsKernel, rootfsDriveName)
				case isOCI:
					return d.prepareOCIInstance(identity.SandboxUID, directory, ociRootfs, vmstatePath, memoryPath)
				default:
					return d.prepareInstance(stateRoot, identity.SandboxUID, restoreRef, directory, vmstatePath, memoryPath)
				}
			}
			instanceRootfs, jailRoot, apiAddress, err = prepareInstance()
		}
	}
	if err != nil {
		return nil, err
	}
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
		a.preparedInfra = true
		infraStarted := time.Now()
		instance, prepareErr := d.prepareInfra(prepCtx, config)
		if prepareErr == nil {
			prepareErr = directvm.DeliverOfflineInfra(prepCtx, d.runner, instanceRootfs, instance, isOCI)
		}
		infraDur = time.Since(infraStarted)
		prepSpan.SetAttributes(attribute.Int64("fast_sandbox.infra_prepare_ms", infraDur.Milliseconds()))
		if prepareErr != nil {
			return nil, fmt.Errorf("%w: prepare Infra Components: %w", ErrInfraUnavailable, prepareErr)
		}
		// Infra delivery is the only per-instance rootfs mutation left:
		// the guest DNS resolver is no longer injected here — the template
		// bakes /etc/resolv.conf next to the guest network constants it
		// targets (see cmd/sandboxtemplate-builder convert.go), so egress
		// pools inherit the gateway resolver without pre-boot image writes.
		infraServices = instance.Services
		infraDiagnostics = instance.Diagnostics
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
	if err := (instanceStore{driver: d}).Commit(ctx, state); err != nil {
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
			return nil, err
		}
	}
	finishPrep(nil)

	boot := &bootAdapter{
		driver: d, state: state, source: restoreRef, metadata: restoreMetadata,
		rootfsDriveName: rootfsDriveName, binaryPath: binaryPath, jailerPath: jailerPath,
		jailRoot: jailRoot, logDir: logDir, stateFiles: directvm.VMStateFiles{State: vmstatePath, Memory: memoryPath}, acquireDur: acquireDur, rootfsDur: rootfsDur, infraDur: infraDur,
	}
	defer boot.close()
	specification := directvm.VMStartSpec{
		VM:         a.ref,
		Parameters: directvm.BootParameters{Machine: restoreMetadata.Machine, Kernel: rootfsKernel},
		Rootfs:     instanceRootfs, Network: slot, Cgroup: cgroupPath,
	}
	var stateFiles *directvm.VMStateFiles
	if !restoreMetadata.IsRootfsOnly() {
		stateFiles = &directvm.VMStateFiles{State: vmstatePath, Memory: memoryPath}
	}
	if err := directvm.Boot(ctx, boot, boot, boot, specification, stateFiles); err != nil {
		return nil, err
	}
	klog.FromContext(ctx).Info("firecracker sandbox created",
		"rootfsOnly", restoreMetadata.IsRootfsOnly(),
		"total", time.Since(a.started).String(),
		"acquire", acquireDur.String(), "rootfs", rootfsDur.String(), "rootfsMiB", fmt.Sprintf("%.1f", rootfsMiB),
		"infra", infraDur.String(), "launch", boot.launchDur.String(), "configure", boot.configureDur.String(), "boot", boot.bootDur.String(),
	)
	d.publishVMMetadata(logDir, identity)
	return existingMetadata(state), nil
}

func (a *firecrackerAttempt) Rollback(ctx context.Context) error {
	d := a.driver
	var cleanupErr error
	if a.preparedInfra {
		cleanupErr = d.infraMgr.RemoveInstance(&a.config)
	}
	if err := (engineAdapter{driver: d}).Cleanup(ctx, a.ref); err != nil {
		return errors.Join(cleanupErr, err)
	}
	if a.acquiredSlot {
		cleanupErr = errors.Join(cleanupErr, a.network.Release(ctx, d.networkOwner(&a.config)))
	}
	cleanupErr = errors.Join(cleanupErr, removeRuntimeCgroup(a.cgroups, a.ref.Identity.SandboxUID))
	return errors.Join(cleanupErr, d.releaseBootResources(ctx, a.ref, a.source.Reference))
}
