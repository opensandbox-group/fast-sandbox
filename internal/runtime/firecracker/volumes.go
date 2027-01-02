package firecracker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"k8s.io/klog/v2"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/guestcontrol"
	"fast-sandbox/internal/observability"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
	volumecontract "fast-sandbox/internal/volume/contract"
)

const (
	jailerVolumesDir               = "volumes"
	volInitKernelBootArg           = "fsb.vol_init=1"
	defaultGuestCtrlPort           = uint32(1234)
	guestControlMethodCapabilities = "capabilities"
)

var (
	_ directvm.VMMVolumeValidator         = (*VMMEngine)(nil)
	_ directvm.VMMVolumeQuiescer          = (*VMMEngine)(nil)
	_ directvm.SnapshotEligibilityChecker = (*VMMEngine)(nil)

	volumeMountTimeout          = 30 * time.Second
	volumeMountPollInterval     = 25 * time.Millisecond
	volumeQuiesceUnmountTimeout = 5 * time.Second
	volumeQuiesceFreezeLease    = 15 * time.Second
	volumeQuiesceFreezeTimeout  = 15 * time.Second
	volumeQuiesceThawTimeout    = 10 * time.Second

	volumeBindMount         = bindMount
	volumeBindMountReadOnly = bindMountReadOnly
	detachVolumeMount       = detachMount
)

// ValidateVolumeBoot fails fast before VolumeDriver.Prepare runs when a sandbox
// requests volumes against an unsupported boot target (legacy MMIO template or
// Full SandboxSnapshot restore).
func (e *VMMEngine) ValidateVolumeBoot(boot directvm.BootParameters, volumes []fastletapi.SandboxVolumeSpec) error {
	if len(volumes) == 0 {
		return nil
	}
	return validateVolumeBootParams(boot)
}

// CheckSnapshot enforces VMMEngine-level preflight checks without pausing the
// source VM. In Phase 1, Full non-checkpoint snapshots on volume-attached
// sandboxes fail closed.
func (e *VMMEngine) CheckSnapshot(_ context.Context, record directvm.InstanceRecord, input *runtimecontract.SnapshotInput) error {
	if input == nil {
		return nil
	}
	mode := fastletapi.NormalizeSnapshotMode(input.Mode)
	kind := input.Kind
	if kind == "" {
		kind = fastletapi.SnapshotKindTemplate
	}
	if len(record.Volumes) > 0 || len(record.Config.Desired.Volumes) > 0 {
		if mode == fastletapi.SnapshotModeFull && kind != fastletapi.SnapshotKindCheckpoint {
			return fmt.Errorf("%w: Full snapshots are not supported for volume-attached sandboxes", runtimecontract.ErrSnapshotUnsupported)
		}
		if kind == fastletapi.SnapshotKindCheckpoint && !input.KeepPaused {
			return fmt.Errorf("%w: checkpoint snapshot of volume-attached sandbox requires KeepPaused=true", runtimecontract.ErrSnapshotUnsupported)
		}
	}
	return nil
}

func validateVolumeBootParams(boot directvm.BootParameters) error {
	if boot.Kind == directvm.BootKindFull && boot.EngineMetadata[EngineMetadataMemorySnapshot] != "" {
		return fmt.Errorf("%w: volume attachments are not supported on Full snapshot restore", ErrIncompatibleArtifact)
	}
	if boot.EngineMetadata[EngineMetadataPCIEnabled] != engineMetaBoolTrue {
		return fmt.Errorf("%w: volume attachments require a VirtIO-PCI enabled template", ErrIncompatibleArtifact)
	}
	return nil
}

func volumeDriveID(index int) string {
	return fmt.Sprintf("vol_%d", index)
}

func volumeJailFilename(index int) string {
	return fmt.Sprintf("vol-%d.img", index)
}

func volumeChrootDrivePath(index int) string {
	return fmt.Sprintf("/%s/%s", jailerVolumesDir, volumeJailFilename(index))
}

func stageJailVolume(jailRoot string, index int, vol volumecontract.PreparedVolume) (string, error) {
	if strings.TrimSpace(vol.HostSource) == "" {
		return "", fmt.Errorf("%w: prepared volume %q has empty host source", ErrInvalidConfig, vol.ClaimName)
	}
	switch vol.Kind {
	case volumecontract.AttachmentFileBind, volumecontract.AttachmentBlockDevice:
	default:
		return "", fmt.Errorf("%w: unsupported volume attachment kind %q for claim %q", ErrInvalidConfig, vol.Kind, vol.ClaimName)
	}

	volumesDir := filepath.Join(jailRoot, jailerVolumesDir)
	if err := os.MkdirAll(volumesDir, 0o750); err != nil {
		return "", fmt.Errorf("create jail volumes dir: %w", err)
	}
	target := filepath.Join(volumesDir, volumeJailFilename(index))
	f, err := os.OpenFile(target, os.O_CREATE|os.O_RDWR, 0o640)
	if err != nil {
		return "", fmt.Errorf("create jail volume stub %q: %w", target, err)
	}
	if err := f.Close(); err != nil {
		return "", fmt.Errorf("close jail volume stub %q: %w", target, err)
	}

	if vol.ReadOnly {
		if err := volumeBindMountReadOnly(vol.HostSource, target); err != nil {
			return "", fmt.Errorf("bind-mount read-only volume %q (%s -> %s): %w", vol.ClaimName, vol.HostSource, target, err)
		}
	} else {
		if err := volumeBindMount(vol.HostSource, target); err != nil {
			return "", fmt.Errorf("bind-mount volume %q (%s -> %s): %w", vol.ClaimName, vol.HostSource, target, err)
		}
	}
	return volumeChrootDrivePath(index), nil
}

func detachJailVolumeMounts(jailRoot string) {
	volumesDir := filepath.Join(jailRoot, jailerVolumesDir)
	entries, err := os.ReadDir(volumesDir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		_ = detachVolumeMount(filepath.Join(volumesDir, entry.Name()))
	}
}

func (e *VMMEngine) stageVolumeDrives(jailRoot string, volumes []directvm.VolumeAttachment) ([]string, error) {
	if len(volumes) == 0 {
		return nil, nil
	}
	drivePaths := make([]string, len(volumes))
	for i, vol := range volumes {
		if jailRoot != "" {
			drivePath, err := e.cfg.StageJailVolume(jailRoot, i, vol.Prepared)
			if err != nil {
				return nil, err
			}
			drivePaths[i] = drivePath
			continue
		}
		if strings.TrimSpace(vol.Prepared.HostSource) == "" {
			return nil, fmt.Errorf("%w: prepared volume %q has empty host source", ErrInvalidConfig, vol.Prepared.ClaimName)
		}
		switch vol.Prepared.Kind {
		case volumecontract.AttachmentFileBind, volumecontract.AttachmentBlockDevice:
			drivePaths[i] = vol.Prepared.HostSource
		default:
			return nil, fmt.Errorf("%w: unsupported volume attachment kind %q for claim %q", ErrInvalidConfig, vol.Prepared.Kind, vol.Prepared.ClaimName)
		}
	}
	return drivePaths, nil
}

func attachVolumeDrives(ctx context.Context, client *Client, volumes []directvm.VolumeAttachment, drivePaths []string) error {
	for i, vol := range volumes {
		req := DriveRequest{
			DriveID:      volumeDriveID(i),
			PathOnHost:   drivePaths[i],
			IsRootDevice: false,
			IsReadOnly:   vol.Prepared.ReadOnly,
			IOEngine:     vol.Prepared.IOEngine,
			CacheType:    vol.Prepared.CacheType,
		}
		if err := client.AttachDrive(ctx, req); err != nil {
			return fmt.Errorf("attach volume drive %s (%s): %w", req.DriveID, vol.Prepared.ClaimName, err)
		}
	}
	return nil
}

func guestVolumeSpecs(volumes []directvm.VolumeAttachment) []guestcontrol.VolumeSpec {
	specs := make([]guestcontrol.VolumeSpec, 0, len(volumes))
	for _, vol := range volumes {
		mounts := make([]guestcontrol.VolumeMountTarget, 0, len(vol.Mounts))
		for _, m := range vol.Mounts {
			mounts = append(mounts, guestcontrol.VolumeMountTarget{
				MountPath: m.MountPath,
				SubPath:   m.SubPath,
				ReadOnly:  m.ReadOnly,
			})
		}
		specs = append(specs, guestcontrol.VolumeSpec{
			FSUUID:        vol.Prepared.FSUUID,
			ReadOnly:      vol.Prepared.ReadOnly,
			NeedsRecovery: vol.Prepared.NeedsRecovery,
			Mounts:        mounts,
		})
	}
	return specs
}

func appendVolInitBootArg(cmdline string) string {
	for _, field := range strings.Fields(cmdline) {
		if field == volInitKernelBootArg {
			return cmdline
		}
	}
	trimmed := strings.TrimSpace(cmdline)
	if trimmed == "" {
		return volInitKernelBootArg
	}
	return trimmed + " " + volInitKernelBootArg
}

func defaultVolumeGuestControl(gc *artifacts.VMGuestControl) *artifacts.VMGuestControl {
	if gc != nil && gc.Port != 0 {
		return gc
	}
	return &artifacts.VMGuestControl{
		Protocol:  guestcontrol.Protocol,
		Transport: "vsock",
		Port:      defaultGuestCtrlPort,
	}
}

func mountGuestVolumesForVM(
	ctx context.Context,
	_ string,
	pid int,
	guestControl *artifacts.VMGuestControl,
	client *Client,
	volumes []guestcontrol.VolumeSpec,
	expectEntrypointRestart bool,
) error {
	if len(volumes) == 0 {
		return nil
	}
	if pid <= 0 || client == nil {
		return errors.New("guest volume mount requires live VMM PID and API client")
	}
	mountCtx, cancel := context.WithTimeout(ctx, volumeMountTimeout)
	defer cancel()

	guest, err := resolveCaptureGuestByPID(mountCtx, pid, defaultVolumeGuestControl(guestControl), client)
	if err != nil {
		return fmt.Errorf("resolve guest control for volume mount: %w", err)
	}
	guest.Timeout = volumeMountTimeout

	caps, err := waitForGuestControlCapabilities(mountCtx, guest)
	if err != nil {
		return fmt.Errorf("discover guest control capabilities for volume mount: %w", err)
	}
	if _, err := guest.MountVolumes(
		mountCtx,
		guestcontrol.Request{Protocol: guestcontrol.Protocol, Epoch: caps.Epoch},
		volumes,
		expectEntrypointRestart,
	); err != nil {
		return fmt.Errorf("mount guest volumes: %w", err)
	}
	return nil
}

func validateStartSpecVolumes(spec directvm.VMStartSpec) error {
	if len(spec.Volumes) == 0 {
		return nil
	}
	return validateVolumeBootParams(spec.Boot)
}

func (e *VMMEngine) mountStartedVolumes(
	ctx context.Context,
	sandboxID string,
	pid int,
	guestControl *artifacts.VMGuestControl,
	client *Client,
	spec directvm.VMStartSpec,
) (retErr error) {
	if len(spec.Volumes) == 0 {
		return nil
	}
	ctx, endStage := startStage(ctx, "volume.mount")
	defer func() { endStage(retErr) }()
	return e.cfg.MountGuestVolumes(
		ctx,
		sandboxID,
		pid,
		defaultVolumeGuestControl(guestControl),
		client,
		guestVolumeSpecs(spec.Volumes),
		spec.ExpectEntrypointRestart,
	)
}

func (e *VMMEngine) finalizeRestoredVolumes(
	ctx context.Context,
	sandboxID string,
	pid int,
	guestControl *artifacts.VMGuestControl,
	client *Client,
	spec directvm.VMStartSpec,
	drivePaths []string,
) error {
	if spec.Boot.Kind == directvm.BootKindCheckpoint {
		// Guest RAM/vmstate already owns the virtio-blk PCI devices and VFS
		// mount tree; skip PUT /drives and MountVolumes and thaw frozen RW
		// volumes serially after SyncGuestClock.
		return e.thawRestoredCheckpointVolumes(ctx, sandboxID, pid, guestControl, client, spec)
	}
	return e.attachAndMountRestoredVolumes(ctx, sandboxID, pid, guestControl, client, spec, drivePaths)
}

func (e *VMMEngine) attachAndMountRestoredVolumes(
	ctx context.Context,
	sandboxID string,
	pid int,
	guestControl *artifacts.VMGuestControl,
	client *Client,
	spec directvm.VMStartSpec,
	drivePaths []string,
) error {
	if len(spec.Volumes) == 0 {
		return nil
	}
	if err := attachVolumeDrives(ctx, client, spec.Volumes, drivePaths); err != nil {
		return err
	}
	return e.mountStartedVolumes(ctx, sandboxID, pid, guestControl, client, spec)
}

func waitForGuestControlCapabilities(ctx context.Context, guest guestcontrol.Client) (guestcontrol.Response, error) {
	var lastErr error
	req := guestcontrol.Request{Protocol: guestcontrol.Protocol, Method: guestControlMethodCapabilities}
	maxInterval := max(volumeMountPollInterval, time.Millisecond)
	interval := min(2*time.Millisecond, maxInterval)
	for {
		callGuest := guest
		if deadline, ok := ctx.Deadline(); ok {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				if lastErr != nil {
					return guestcontrol.Response{}, lastErr
				}
				return guestcontrol.Response{}, ctx.Err()
			}
			if remaining < callGuest.Timeout {
				callGuest.Timeout = remaining
			}
		}
		caps, err := callGuest.Call(ctx, req)
		if err == nil {
			return caps, nil
		}
		lastErr = err
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return guestcontrol.Response{}, fmt.Errorf("%w (last error: %w)", ctx.Err(), lastErr)
		case <-timer.C:
		}
		interval = min(interval*2, maxInterval)
	}
}

func quiesceGuestVolumesForVM(
	ctx context.Context,
	_ string,
	pid int,
	guestControl *artifacts.VMGuestControl,
	client *Client,
	action guestcontrol.VolumeQuiesceAction,
	lease time.Duration,
) (guestcontrol.VolumeQuiesceResult, error) {
	if pid <= 0 || client == nil {
		return guestcontrol.VolumeQuiesceResult{}, errors.New("guest volume quiesce requires live VMM PID and API client")
	}
	guest, err := resolveCaptureGuestByPID(ctx, pid, defaultVolumeGuestControl(guestControl), client)
	if err != nil {
		return guestcontrol.VolumeQuiesceResult{}, fmt.Errorf("resolve guest control for volume quiesce: %w", err)
	}
	if deadline, ok := ctx.Deadline(); ok {
		if remaining := time.Until(deadline); remaining > 0 {
			guest.Timeout = remaining
		}
	}
	caps, err := guest.Call(ctx, guestcontrol.Request{Protocol: guestcontrol.Protocol, Method: guestControlMethodCapabilities})
	if err != nil {
		return guestcontrol.VolumeQuiesceResult{}, fmt.Errorf("discover guest control capabilities for volume quiesce: %w", err)
	}
	resp, err := guest.QuiesceVolumes(
		ctx,
		guestcontrol.Request{Protocol: guestcontrol.Protocol, Epoch: caps.Epoch},
		action,
		lease,
	)
	if err != nil {
		return guestcontrol.VolumeQuiesceResult{}, fmt.Errorf("quiesce guest volumes (%s): %w", action, err)
	}
	return guestcontrol.VolumeQuiesceResult{
		NeedsRecoveryVolumes:   resp.NeedsRecoveryVolumes,
		VolumeRecoveryRequired: resp.VolumeRecoveryRequired,
		BusyMountDiagnostics:   resp.BusyMountDiagnostics,
	}, nil
}

// QuiesceVolumesForStop runs bounded in-guest quiesce_volumes(unmount) over
// guest-control.sock for sandboxes with attached RWO volumes before VMM.Stop.
func (e *VMMEngine) QuiesceVolumesForStop(
	ctx context.Context,
	vm directvm.VMRef,
	boot directvm.BootParameters,
	volumes []volumecontract.PersistedVolumeAttachment,
) (resOut directvm.VolumeQuiesceResult, retErr error) {
	hasRWO := false
	for _, vol := range volumes {
		if !vol.ReadOnly {
			hasRWO = true
			break
		}
	}
	if !hasRWO {
		return directvm.VolumeQuiesceResult{}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, span := observability.Start(
		ctx,
		"fastlet.firecracker.volume.quiesce",
		attribute.String("fast_sandbox.quiesce_action", string(guestcontrol.VolumeQuiesceUnmount)),
	)
	defer func() { observability.End(span, retErr) }()
	sandboxID := vm.Identity.SandboxUID
	if err := validateSandboxID(sandboxID); err != nil {
		return directvm.VolumeQuiesceResult{}, err
	}

	quiesceCtx, cancel := context.WithTimeout(ctx, volumeQuiesceUnmountTimeout)
	defer cancel()

	dir := e.resolveVMDir(vm)
	var persisted *SandboxState
	if dir != "" {
		if st, err := loadState(dir); err == nil {
			persisted = st
		}
	}
	tracked, hasTracked := e.getTracked(sandboxID)
	endpoint := e.resolveControlEndpoint(vm, dir, persisted, tracked)
	if endpoint == "" {
		return directvm.VolumeQuiesceResult{}, fmt.Errorf("resolve VMM control endpoint for sandbox %s volume quiesce: empty endpoint", sandboxID)
	}
	pid := e.resolvedPID(persisted, tracked, hasTracked)
	if pid <= 0 {
		if recoveredPID, _ := e.recoverRunningPID(quiesceCtx, sandboxID, endpoint); recoveredPID > 0 {
			pid = recoveredPID
		}
	}
	if pid <= 0 {
		return directvm.VolumeQuiesceResult{}, fmt.Errorf("live VMM PID unknown for sandbox %s volume quiesce", sandboxID)
	}

	client := e.cfg.NewClient(endpoint)
	defer client.Close()

	guestControl := e.resolveGuestControlForRestore(directvm.VMStartSpec{VM: vm, Boot: boot})
	res, err := e.cfg.QuiesceGuestVolumes(
		quiesceCtx,
		sandboxID,
		pid,
		defaultVolumeGuestControl(guestControl),
		client,
		guestcontrol.VolumeQuiesceUnmount,
		0,
	)
	if err != nil {
		return directvm.VolumeQuiesceResult{}, err
	}
	return directvm.VolumeQuiesceResult{
		NeedsRecoveryFSUUIDs: slices.Clone(res.NeedsRecoveryVolumes),
		AllRWONeedRecovery:   res.VolumeRecoveryRequired,
		BusyMountDiagnostics: slices.Clone(res.BusyMountDiagnostics),
	}, nil
}

func clonePersistedVolumes(src []volumecontract.PersistedVolumeAttachment) []volumecontract.PersistedVolumeAttachment {
	if len(src) == 0 {
		return nil
	}
	out := make([]volumecontract.PersistedVolumeAttachment, len(src))
	copy(out, src)
	return out
}

func clonePausedVolumeHandles(src []volumecontract.PausedVolumeHandle) []volumecontract.PausedVolumeHandle {
	if len(src) == 0 {
		return nil
	}
	out := make([]volumecontract.PausedVolumeHandle, len(src))
	copy(out, src)
	return out
}

func hasRWOVolumeAttachments(volumes []directvm.VolumeAttachment) bool {
	for _, vol := range volumes {
		if !vol.Prepared.ReadOnly {
			return true
		}
	}
	return false
}

func hasRWOPersistedVolumes(volumes []volumecontract.PersistedVolumeAttachment) bool {
	for _, vol := range volumes {
		if !vol.ReadOnly {
			return true
		}
	}
	return false
}

func hasRWODesiredVolumes(volumes []fastletapi.SandboxVolumeSpec) bool {
	for _, vol := range volumes {
		if !vol.ReadOnly {
			return true
		}
	}
	return false
}

func sandboxHasAnyVolumes(specVolumes []volumecontract.PersistedVolumeAttachment, state *SandboxState) bool {
	if len(specVolumes) > 0 {
		return true
	}
	if state == nil {
		return false
	}
	return len(state.Volumes) > 0 || len(state.Config.Desired.Volumes) > 0
}

func sandboxHasRWOVolumes(specVolumes []volumecontract.PersistedVolumeAttachment, state *SandboxState) bool {
	if hasRWOPersistedVolumes(specVolumes) {
		return true
	}
	if state == nil {
		return false
	}
	return hasRWOPersistedVolumes(state.Volumes) || hasRWODesiredVolumes(state.Config.Desired.Volumes)
}

func (e *VMMEngine) resolveGuestControlForState(state *SandboxState) *artifacts.VMGuestControl {
	if state != nil {
		if manifest, ok, err := resumeSourceManifest(e.cfg.Config.StateRoot, e.ociRoot, state); err == nil && ok && manifest.GuestControl != nil {
			return manifest.GuestControl
		}
	}
	return defaultVolumeGuestControl(nil)
}

func (e *VMMEngine) resolveLivePIDForQuiesce(ctx context.Context, sandboxID string, state *SandboxState, endpoint string) (int, error) {
	tracked, hasTracked := e.getTracked(sandboxID)
	pid := e.resolvedPID(state, tracked, hasTracked)
	if pid <= 0 && endpoint != "" {
		if recoveredPID, _ := e.recoverRunningPID(ctx, sandboxID, endpoint); recoveredPID > 0 {
			pid = recoveredPID
		}
	}
	if pid <= 0 {
		return 0, fmt.Errorf("live VMM PID unknown for sandbox %s volume quiesce", sandboxID)
	}
	return pid, nil
}

func (e *VMMEngine) freezeRWVolumesForPause(ctx context.Context, sandboxID string, state *SandboxState, endpoint string, client *Client) (retErr error) {
	ctx, span := observability.Start(
		ctx,
		"fastlet.firecracker.volume.quiesce",
		attribute.String("fast_sandbox.quiesce_action", string(guestcontrol.VolumeQuiesceFreeze)),
	)
	defer func() { observability.End(span, retErr) }()
	freezeCtx, cancel := context.WithTimeout(ctx, volumeQuiesceFreezeTimeout)
	defer cancel()

	pid, err := e.resolveLivePIDForQuiesce(freezeCtx, sandboxID, state, endpoint)
	if err != nil {
		return err
	}
	guestControl := e.resolveGuestControlForState(state)
	if _, err := e.cfg.QuiesceGuestVolumes(
		freezeCtx,
		sandboxID,
		pid,
		defaultVolumeGuestControl(guestControl),
		client,
		guestcontrol.VolumeQuiesceFreeze,
		volumeQuiesceFreezeLease,
	); err != nil {
		// Best-effort thaw so a partial or timed-out freeze never leaves RW
		// guest superblocks frozen while aborting Pause.
		e.thawRWVolumesBestEffort(ctx, sandboxID, pid, guestControl, client)
		return err
	}
	return nil
}

func (e *VMMEngine) thawRWVolumesForStateBestEffort(ctx context.Context, sandboxID string, state *SandboxState, endpoint string, client *Client) {
	thawCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), volumeQuiesceThawTimeout)
	defer cancel()
	pid, err := e.resolveLivePIDForQuiesce(thawCtx, sandboxID, state, endpoint)
	if err != nil {
		klog.FromContext(ctx).Info("best-effort guest volume thaw skipped: live PID unknown",
			"sandboxUID", sandboxID, "err", err)
		return
	}
	guestControl := e.resolveGuestControlForState(state)
	e.thawRWVolumesBestEffort(thawCtx, sandboxID, pid, guestControl, client)
}

func (e *VMMEngine) thawRWVolumesBestEffort(ctx context.Context, sandboxID string, pid int, guestControl *artifacts.VMGuestControl, client *Client) {
	thawCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), volumeQuiesceThawTimeout)
	defer cancel()
	if _, err := e.cfg.QuiesceGuestVolumes(
		thawCtx,
		sandboxID,
		pid,
		defaultVolumeGuestControl(guestControl),
		client,
		guestcontrol.VolumeQuiesceThaw,
		0,
	); err != nil {
		klog.FromContext(ctx).Info("best-effort guest volume thaw failed",
			"sandboxUID", sandboxID, "pid", pid, "err", err)
	}
}

func (e *VMMEngine) thawRestoredCheckpointVolumes(
	ctx context.Context,
	sandboxID string,
	pid int,
	guestControl *artifacts.VMGuestControl,
	client *Client,
	spec directvm.VMStartSpec,
) (retErr error) {
	if !hasRWOVolumeAttachments(spec.Volumes) {
		return nil
	}
	ctx, endStage := startStage(ctx, "volume.thaw")
	defer func() { endStage(retErr) }()
	thawCtx, cancel := context.WithTimeout(ctx, volumeQuiesceThawTimeout)
	defer cancel()
	if _, err := e.cfg.QuiesceGuestVolumes(
		thawCtx,
		sandboxID,
		pid,
		defaultVolumeGuestControl(guestControl),
		client,
		guestcontrol.VolumeQuiesceThaw,
		0,
	); err != nil {
		return fmt.Errorf("thaw restored checkpoint volumes: %w", err)
	}
	return nil
}
