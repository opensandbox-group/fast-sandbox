package directvm

import (
	"context"
	"errors"

	"k8s.io/klog/v2"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// MachineState describes an observation of the exact runtime instance.
type MachineState uint8

const (
	MachineUnreachable MachineState = iota
	MachineUnconfirmed              // The control plane responded without a usable machine state.
	MachineNotStarted
	MachineRunning
	MachinePaused
	MachineExited
)

type LaunchEvidence uint8

const (
	LaunchUnrecorded LaunchEvidence = iota
	LaunchPrepared
	LaunchIdentified
)

type MachineEvidence struct {
	PID           int
	State         MachineState
	Launch        LaunchEvidence
	CanVerifyBoot bool
}

type startingResolution struct {
	exited bool
	retain bool
	held   error
}

var errStartingUnverified = errors.New("interrupted VM boot could not be verified")

// resolveStarting runs under the exact attempt lock. All callers use the
// same evidence before deciding to promote, stop, or hold the attempt.
func (d *DirectVM[Record, BootInputs]) resolveStarting(ctx context.Context, record Record) (startingResolution, error) {
	facts := d.Engine.InspectAttempt(ctx, record)
	if err := ctx.Err(); err != nil {
		return startingResolution{}, err
	}
	retain := facts.CanVerifyBoot && facts.Launch == LaunchIdentified
	if facts.State == MachineExited || facts.State == MachineUnreachable && d.cgroupProvesExit(record) {
		return startingResolution{exited: true, retain: retain}, nil
	}
	if !facts.CanVerifyBoot && facts.Launch == LaunchUnrecorded {
		return startingResolution{exited: true}, nil
	}

	cause := errStartingUnverified
	if facts.CanVerifyBoot {
		verified, err := d.verifyAdoption(ctx, record)
		if verified {
			return startingResolution{}, err
		}
		cause = err
	}
	if err := ctx.Err(); err != nil {
		return startingResolution{}, err
	}
	if facts.State == MachineNotStarted || d.Cgroups != nil && (facts.CanVerifyBoot || facts.Launch != LaunchIdentified) {
		if err := d.Engine.Stop(ctx, record); err == nil {
			return startingResolution{exited: true, retain: retain}, nil
		} else {
			cause = errors.Join(cause, err)
		}
	}
	return startingResolution{held: cause}, d.holdBoot(ctx, record, cause)
}

func (d *DirectVM[Record, BootInputs]) recoverRunning(ctx context.Context, record Record) (bool, error) {
	facts := d.Engine.InspectAttempt(ctx, record)
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if facts.State == MachineExited || facts.State == MachineUnreachable && d.cgroupProvesExit(record) {
		return true, nil
	}
	if facts.CanVerifyBoot {
		verified, err := d.verifyAdoption(ctx, record)
		if verified || ctx.Err() != nil {
			return false, err
		}
		return false, d.holdBoot(ctx, record, err)
	}
	if facts.State == MachineUnreachable {
		return false, nil
	}
	if err := d.Engine.AttachProcess(record); err != nil {
		return false, err
	}
	return false, d.recoverControl(ctx, record, facts.State)
}

func (d *DirectVM[Record, BootInputs]) cgroupProvesExit(record Record) bool {
	return d.Cgroups != nil && d.Cgroups.ConfirmAbsent(record.Lifecycle().Config.Identity.SandboxUID) == nil
}

func (d *DirectVM[Record, BootInputs]) verifyAdoption(ctx context.Context, record Record) (bool, error) {
	if err := d.Engine.VerifyBoot(ctx, record); err != nil {
		return false, err
	}
	if err := d.Engine.AttachProcess(record); err != nil {
		return false, err
	}
	state := record.Lifecycle()
	switch {
	case state.Phase == Starting:
		platform, err := d.recoverBootProtection(ctx, record)
		if err != nil {
			return true, err
		}
		d.importPlatformState(ctx, record, platform)
		state.BootRecoveryError = ""
		if err := d.commitPhase(ctx, record, Running); err != nil {
			return true, err
		}
		d.Engine.PublishAdoption(record)
	case state.BootRecoveryError != "":
		state.BootRecoveryError = ""
		if err := d.Instances.Commit(ctx, record); err != nil {
			return true, err
		}
	}
	return true, d.recoverControl(ctx, record, d.Engine.InspectAttempt(ctx, record).State)
}

func (d *DirectVM[Record, BootInputs]) holdBoot(ctx context.Context, record Record, cause error) error {
	state := record.Lifecycle()
	if state.BootRecoveryError == cause.Error() {
		return nil
	}
	klog.FromContext(ctx).Error(cause, "isolating unverifiable VM boot", "sandboxID", state.Config.Identity.SandboxUID)
	state.BootRecoveryError = cause.Error()
	return d.Instances.Commit(ctx, record)
}

func (d *DirectVM[Record, BootInputs]) recoverControl(ctx context.Context, record Record, observed MachineState) error {
	if observed == MachineRunning {
		if record.Lifecycle().ResumePending {
			record.Lifecycle().ResumePending = false
			return d.Instances.Commit(ctx, record)
		}
		return nil
	}
	return d.resume(ctx, record)
}

func (d *DirectVM[Record, BootInputs]) resume(ctx context.Context, record Record) error {
	state := record.Lifecycle()
	err := d.Engine.Resume(ctx, record)
	if err != nil {
		klog.FromContext(ctx).Error(err, "VM resume pending", "sandboxID", state.Config.Identity.SandboxUID)
	}
	if pending := err != nil; pending != state.ResumePending {
		state.ResumePending = pending
		return d.Instances.Commit(ctx, record)
	}
	return nil
}

// ReconcileSandbox may record a terminal failure. Fastlet retires the
// Action owner before requesting physical cleanup.
func (d *DirectVM[Record, BootInputs]) ReconcileSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	unlock, err := d.Instances.LockLifecycle(ctx, identity)
	if err != nil {
		return err
	}
	defer unlock()
	record, err := d.Instances.FindExact(ctx, identity)
	if err != nil {
		return err
	}
	state := record.Lifecycle()
	if handled, err := d.ReconcileCaptureLocked(ctx, record); handled || err != nil {
		if err == nil && state.Phase == Running && d.Capture != nil {
			d.Capture.DiscardRecoveredStaging(ctx, record)
		}
		return err
	}
	if state.Phase == Starting {
		resolved, err := d.resolveStarting(ctx, record)
		if err != nil {
			return err
		}
		if !resolved.exited {
			return resolved.held
		}
		return d.recordLiveBootExit(ctx, record)
	}
	if state.Phase != Running {
		return nil
	}
	if state.BootRecoveryError == "" {
		if state.ResumePending && d.Engine.InspectAttempt(ctx, record).State != MachineExited {
			return d.resume(ctx, record)
		}
		return nil
	}
	facts := d.Engine.InspectAttempt(ctx, record)
	if facts.State == MachineExited || d.cgroupProvesExit(record) {
		return d.recordLiveBootExit(ctx, record)
	}
	if !facts.CanVerifyBoot {
		return errStartingUnverified
	}
	_, err = d.verifyAdoption(ctx, record)
	return err
}

func (d *DirectVM[Record, BootInputs]) recordLiveBootExit(ctx context.Context, record Record) error {
	d.Engine.ClearRuntimeHandles(record)
	record.Lifecycle().FailureMessage = "VMM exited during boot recovery"
	return d.commitPhase(ctx, record, Failed)
}
