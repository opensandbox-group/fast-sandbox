package firecracker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"fast-sandbox/internal/fastlet/infra"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

const recoveryProbeTimeout = 3 * time.Second

type engineAdapter struct{ driver *Driver }

type Coordinator = directvm.DirectVM[*SandboxState, bootInputs]

type coordinator = Coordinator

// RuntimeComponents provides Firecracker mechanics. The factory supplies the
// shared Fastlet managers when constructing the direct runtime.
func (d *Driver) RuntimeComponents() Coordinator {
	provider := &bootArtifacts{driver: d}
	return Coordinator{
		Instances: instanceStore{driver: d}, Engine: engineAdapter{driver: d},
		Capture: captureRecovery{driver: d}, Artifacts: provider, AfterInventory: provider.reclaimStaging,
		StateImporter: stateImporter{driver: d}, InfraRunner: d.runner, RestoreInfra: engineAdapter{driver: d}, PrepareInfra: d.prepareInfra,
		TracePrefix: "fastlet.firecracker", ResidualProcess: d.residualProcessKind(),
	}
}

func (d *Driver) coordinator() *Coordinator {
	d.mu.RLock()
	defer d.mu.RUnlock()
	runtime := d.RuntimeComponents()
	runtime.Infra, runtime.Cgroups = d.infraMgr, d.runtimeCgroups
	runtime.PodUID, runtime.Namespace = d.podUID, d.namespace
	if d.networkManager != nil {
		runtime.Network = d.networkManager
	}
	return &runtime
}

// OpenedRuntime binds each Fastlet to a single coordinator.
type OpenedRuntime struct {
	driver  *Driver
	runtime *Coordinator
}

func (d *Driver) SetRegistryProvider(provider registryconfig.Provider) {
	if provider != nil {
		d.registry = provider
	}
}

func (d *Driver) OpenedRuntime() *OpenedRuntime {
	return &OpenedRuntime{driver: d, runtime: d.coordinator()}
}
func (r *OpenedRuntime) Close() error { return r.driver.Close() }
func (r *OpenedRuntime) ProbeCapabilities(ctx context.Context) runtimecontract.CapabilityReport {
	return r.driver.ProbeCapabilities(ctx)
}
func (r *OpenedRuntime) Backend() runtimecontract.Backend { return r.driver.backend(r.runtime) }

func (d *Driver) backend(coordinator *Coordinator) runtimecontract.Backend {
	d.mu.RLock()
	rootfsBoot := d.runtimeCgroups != nil
	nativeCapture := (d.agentClient != nil || d.newAgentClient != nil) && d.SupportsNativeRootfsOnlySnapshots()
	d.mu.RUnlock()
	return runtimecontract.Backend{
		Runtime: coordinator,
		Capabilities: runtimecontract.Capabilities{
			Node: runtimecontract.NodeCapabilities{
				RootfsOnlySnapshots:       os.Getenv("FAST_SANDBOX_OCI_ENABLED") == ociEnabled || nativeCapture,
				NativeRootfsOnlySnapshots: nativeCapture,
				RootfsBootCreate:          rootfsBoot,
				PublishingLocalConsume:    d.SupportsPublishingLocalConsume(),
			},
			Snapshots: d.snapshots(coordinator), Cache: d, ImageDelivery: d, CheckpointDelivery: d,
			ResourceAdmission: coordinator, LiveRecovery: coordinator,
			TerminalFailure: coordinator, ProcessExit: coordinator,
		},
	}
}

// DeliverRestoreInfra preserves the existing Firecracker guest-copy behavior for
// deployed profiles that restore a Full image with a nonempty Infra plan.
func (a engineAdapter) DeliverRestoreInfra(ctx context.Context, disk directvm.DiskAttachment, instance infra.PreparedInstance) error {
	return directvm.CopyGuestFiles(ctx, a.driver.runner, disk, instance)
}

func (a engineAdapter) VerifyRunning(ctx context.Context, state *SandboxState, requested *fastletapi.RuntimeSandboxConfig) error {
	d := a.driver
	if requested.Desired.RootfsBootDigest != state.Config.Desired.RootfsBootDigest {
		return fmt.Errorf("%w: pinned rootfs digest differs for existing Sandbox", ErrInvalidConfig)
	}
	if err := validateExistingRuntimeProfile(existingMetadata(state), requested); err != nil {
		return err
	}
	if err := d.verifyExistingBoot(ctx, state); err != nil {
		return err
	}
	return recoverRuntimeCgroup(d.runtimeCgroups, requested, state.PID)
}

func (a captureRecovery) AbandonPreviousCapture(ctx context.Context, state *SandboxState) (bool, error) {
	return a.driver.abandonOrphanedCapture(ctx, state)
}

func (a engineAdapter) CleanupPrevious(state *SandboxState) error {
	return a.driver.removeJailRoot(state.Config.Identity.SandboxUID)
}

func (a engineAdapter) Stop(ctx context.Context, state *SandboxState) error {
	d := a.driver
	killCtx, finish := startStage(ctx, "delete.kill_vm")
	err := d.stopOwnedVM(killCtx, state, d.runtimeCgroups)
	finish(err)
	return err
}

func (a engineAdapter) ClearRuntimeHandles(state *SandboxState) bool {
	changed := state.PID != 0 || state.APIAddress != "" || state.BootRecoveryError != "" || state.ResumePending
	state.PID, state.APIAddress, state.BootRecoveryError, state.ResumePending = 0, "", "", false
	return changed
}

func (a engineAdapter) InspectAttempt(ctx context.Context, state *SandboxState) directvm.MachineEvidence {
	d := a.driver
	facts := directvm.MachineEvidence{PID: state.PID, CanVerifyBoot: state.Config.Desired.RootfsBootDigest != ""}
	switch {
	case state.PID > 0:
		facts.Launch = directvm.LaunchIdentified
	case state.APIAddress != "":
		facts.Launch = directvm.LaunchPrepared
	}
	if d.recordedVMMExited(state) {
		facts.State = directvm.MachineExited
		return facts
	}
	if state.APIAddress == "" || state.Phase == PhaseStarting && state.PID <= 0 && d.runtimeCgroups != nil {
		return facts
	}
	ctx, cancel := context.WithTimeout(ctx, recoveryProbeTimeout)
	defer cancel()
	if alive, _ := d.probeVM(ctx, state); !alive {
		return facts
	}
	facts.State = directvm.MachineUnconfirmed
	client := d.newClient(state.APIAddress)
	defer client.Close()
	observed, err := client.VMState(ctx)
	if err == nil {
		switch observed {
		case "Not started", "NotStarted":
			facts.State = directvm.MachineNotStarted
		case vmRunning:
			facts.State = directvm.MachineRunning
		case vmPaused:
			facts.State = directvm.MachinePaused
		}
	}
	return facts
}

func (a engineAdapter) VerifyBoot(ctx context.Context, state *SandboxState) error {
	ctx, cancel := context.WithTimeout(ctx, recoveryProbeTimeout)
	defer cancel()
	if state.PID <= 0 {
		if a.driver.runtimeCgroups == nil {
			return unattributedBootError(state)
		}
		return errors.New("rootfs boot has no recorded VMM PID")
	}
	if alive, err := a.driver.probeVM(ctx, state); err != nil || !alive {
		return fmt.Errorf("rootfs VMM is unavailable (PID %d)", state.PID)
	}
	return a.driver.verifyExistingBoot(ctx, state)
}

func (a engineAdapter) AttachProcess(state *SandboxState) error {
	if err := recoverRuntimeCgroup(a.driver.runtimeCgroups, &state.Config, state.PID); err != nil {
		id := state.Config.Identity
		return fmt.Errorf("adopt Firecracker sandbox %s (PID %d, Fastlet Pod %s, phase %s): %w", id.SandboxUID, state.PID, id.FastletPodUID, state.Phase, err)
	}
	return nil
}

func (a engineAdapter) Resume(ctx context.Context, state *SandboxState) error {
	return a.driver.resumePausedVM(ctx, state)
}

func (a engineAdapter) PublishAdoption(state *SandboxState) {
	a.driver.publishVMMetadata(filepath.Dir(state.APIAddress), state.Config.Identity)
}

func (a captureRecovery) DiscardRecoveredStaging(ctx context.Context, state *SandboxState) {
	(captureRecovery{driver: a.driver}).discardRecoveredStaging(ctx, state)
}

func (a *bootArtifacts) reclaimStaging(ctx context.Context) {
	d := a.driver
	reclaimOrphanedSnapshotCacheStaging(d.config.StateRoot)
	d.reclaimOrphanedSnapshotStaging(ctx, d.config.StateRoot, d.podUID)
}

func (a engineAdapter) Cleanup(ctx context.Context, state *SandboxState) error {
	if err := (captureRecovery{driver: a.driver}).cleanupStagingAfterExit(ctx, state); err != nil {
		return fmt.Errorf("clean Firecracker capture staging: %w", err)
	}
	uid := state.Config.Identity.SandboxUID
	if err := a.driver.removeJailRoot(uid); err != nil {
		return err
	}
	a.driver.ensureResidualProcessAbsent(ctx, uid)
	return nil
}

func (d *Driver) CheckSnapshotBacking(ctx context.Context, input *runtimecontract.SnapshotInput, config fastletapi.RuntimeSandboxConfig) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	source, err := restoreReference(config.Desired)
	if err != nil {
		return err
	}
	if err := validateOCISupport(source); err != nil {
		return err
	}
	if input.Kind != fastletapi.SnapshotKindCheckpoint && input.TemplateName == "" && !strings.HasPrefix(source, ocitemplate.Prefix) {
		return fmt.Errorf("%w: templateName is required for a native template snapshot", runtimecontract.ErrInvalidConfig)
	}
	switch fastletapi.NormalizeSnapshotMode(input.Mode) {
	case fastletapi.SnapshotModeFull:
		return nil
	case fastletapi.SnapshotModeRootfsOnly:
		if input.Kind == fastletapi.SnapshotKindCheckpoint {
			return fmt.Errorf("%w: RootfsOnly checkpoints cannot resume a VM", runtimecontract.ErrSnapshotUnsupported)
		}
		if strings.HasPrefix(source, ocitemplate.Prefix) {
			layout := ociSandboxLayout(d.ociRoot(), input.SandboxID)
			_, err := layout.WritableUpper()
			return err
		}
		if !d.SupportsNativeRootfsOnlySnapshots() {
			return fmt.Errorf("%w: native RootfsOnly capture is not qualified on this node", runtimecontract.ErrSnapshotUnsupported)
		}
		return nil
	default:
		return errors.New("unrecognized snapshot mode")
	}
}
