package firecracker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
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
	return Coordinator{
		Instances: instanceStore{driver: d}, Adapter: engineAdapter{driver: d},
		Capture: captureRecovery{driver: d}, Artifacts: &bootArtifacts{driver: d},
		StateImporter: stateImporter{driver: d}, InfraRunner: d.runner, PrepareInfra: d.prepareInfra,
		TracePrefix: "fastlet.firecracker", ResidualProcess: d.residualProcessKind(),
	}
}

func (d *Driver) BindCoordinator(coordinator *Coordinator) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.direct = coordinator
}

func (d *Driver) coordinator() *coordinator {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.direct != nil {
		return d.direct
	}
	runtime := d.RuntimeComponents()
	runtime.Infra, runtime.Cgroups = d.infraMgr, d.runtimeCgroups
	runtime.PodUID, runtime.Namespace = d.podUID, d.namespace
	if d.networkManager != nil {
		runtime.Network = d.networkManager
	}
	return &runtime
}

func (d *Driver) Backend() runtimecontract.Backend {
	d.mu.RLock()
	rootfsBoot := d.runtimeCgroups != nil
	nativeCapture := (d.agentClient != nil || d.newAgentClient != nil) && d.SupportsNativeRootfsOnlySnapshots()
	d.mu.RUnlock()
	coordinator := d.coordinator()
	return runtimecontract.Backend{
		Runtime: coordinator,
		Capabilities: runtimecontract.Capabilities{
			Node: runtimecontract.NodeCapabilities{
				RootfsOnlySnapshots:       os.Getenv("FAST_SANDBOX_OCI_ENABLED") == ociEnabled || nativeCapture,
				NativeRootfsOnlySnapshots: nativeCapture,
				RootfsBootCreate:          rootfsBoot,
			},
			CreateOwner: coordinator, Snapshots: d.snapshots(coordinator), Cache: d, ImageDelivery: d, CheckpointDelivery: d,
			Access: coordinator, ResourceAdmission: coordinator, LiveRecovery: coordinator,
			TerminalFailure: coordinator, ProcessExit: coordinator,
		},
	}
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

func (a engineAdapter) AbandonPreviousCapture(ctx context.Context, state *SandboxState) (bool, error) {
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

func (a engineAdapter) InspectAttempt(ctx context.Context, state *SandboxState) directvm.AttemptEvidence {
	d := a.driver
	facts := directvm.AttemptEvidence{
		PID: state.PID, LaunchRecorded: state.APIAddress != "", ProcessRecorded: state.PID > 0, ProtectedNativeDisk: state.BootMachine != nil && state.BootKernelSHA256 != "",
		Exited: d.recordedVMMExited(state), VerifyBoot: state.Config.Desired.RootfsBootDigest != "",
	}
	if facts.Exited || !facts.LaunchRecorded || state.Phase == PhaseStarting && !facts.ProcessRecorded && d.runtimeCgroups != nil {
		return facts
	}
	// A responsive version endpoint does not guarantee that VM state responds.
	// Bound both requests before they can hold up all inventory recovery.
	ctx, cancel := context.WithTimeout(ctx, recoveryProbeTimeout)
	defer cancel()
	facts.Reachable, _ = d.probeVM(ctx, state)
	if facts.Reachable {
		client := d.newClient(state.APIAddress)
		defer client.Close()
		observed, err := client.VMState(ctx)
		if err == nil {
			facts.BootIncomplete = observed == "Not started" || observed == "NotStarted"
			if observed == vmRunning {
				facts.State = runtimecontract.RuntimeRunning
			}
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

func (a engineAdapter) DiscardRecoveredStaging(ctx context.Context, state *SandboxState) {
	(captureRecovery{driver: a.driver}).discardRecoveredStaging(ctx, state)
}

func (a engineAdapter) AfterRecovery() {
	reclaimOrphanedSnapshotCacheStaging(a.driver.config.StateRoot)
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
