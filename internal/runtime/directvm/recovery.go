package directvm

import (
	"context"
	"errors"

	"k8s.io/klog/v2"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// AttemptEvidence reports what can be attributed to the exact durable owner.
// VerifyBoot indicates that the engine can re-verify the boot independently
// after a lost launch reply. Reachability alone cannot promote Starting.
type AttemptEvidence struct {
	PID                 int
	State               runtimecontract.RuntimeObservation
	Reachable           bool
	Exited              bool
	LaunchRecorded      bool
	BootIncomplete      bool
	ProcessRecorded     bool
	ProtectedNativeDisk bool
	VerifyBoot          bool
}

type startingResolution struct {
	exited bool
	retain bool
	held   error
}

var errStartingUnverified = errors.New("interrupted VM boot could not be verified")

// resolveStarting runs under the exact attempt lock. All callers use the
// same evidence before deciding to promote, stop, or hold the attempt.
func (d *DirectVM[Record, BootData]) resolveStarting(ctx context.Context, record Record) (startingResolution, error) {
	facts := d.Adapter.InspectAttempt(ctx, record)
	if err := ctx.Err(); err != nil {
		return startingResolution{}, err
	}
	retain := facts.VerifyBoot && facts.ProcessRecorded
	if facts.Exited || !facts.Reachable && d.cgroupProvesExit(record) {
		return startingResolution{exited: true, retain: retain}, nil
	}
	if !facts.VerifyBoot && !facts.LaunchRecorded && !facts.ProcessRecorded {
		return startingResolution{exited: true}, nil
	}

	cause := errStartingUnverified
	if facts.VerifyBoot {
		verified, err := d.verifyAdoption(ctx, record)
		if verified {
			return startingResolution{}, err
		}
		cause = err
	}
	if err := ctx.Err(); err != nil {
		return startingResolution{}, err
	}
	if facts.BootIncomplete || d.Cgroups != nil && (facts.VerifyBoot || !facts.ProcessRecorded) {
		if err := d.Adapter.Stop(ctx, record); err == nil {
			return startingResolution{exited: true, retain: retain}, nil
		} else {
			cause = errors.Join(cause, err)
		}
	}
	return startingResolution{held: cause}, d.holdBoot(ctx, record, cause)
}

func (d *DirectVM[Record, BootData]) recoverRunning(ctx context.Context, record Record) (bool, error) {
	facts := d.Adapter.InspectAttempt(ctx, record)
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if facts.Exited || !facts.Reachable && d.cgroupProvesExit(record) {
		return true, nil
	}
	if facts.VerifyBoot {
		verified, err := d.verifyAdoption(ctx, record)
		if verified || ctx.Err() != nil {
			return false, err
		}
		return false, d.holdBoot(ctx, record, err)
	}
	if !facts.Reachable {
		return false, nil
	}
	if err := d.Adapter.AttachProcess(record); err != nil {
		return false, err
	}
	return false, d.resume(ctx, record)
}

func (d *DirectVM[Record, BootData]) cgroupProvesExit(record Record) bool {
	return d.Cgroups != nil && d.Cgroups.ConfirmAbsent(record.Lifecycle().Config.Identity.SandboxUID) == nil
}

func (d *DirectVM[Record, BootData]) verifyAdoption(ctx context.Context, record Record) (bool, error) {
	if err := d.Adapter.VerifyBoot(ctx, record); err != nil {
		return false, err
	}
	if err := d.Adapter.AttachProcess(record); err != nil {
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
		d.Adapter.PublishAdoption(record)
	case state.BootRecoveryError != "":
		state.BootRecoveryError = ""
		if err := d.Instances.Commit(ctx, record); err != nil {
			return true, err
		}
	}
	return true, d.resume(ctx, record)
}

func (d *DirectVM[Record, BootData]) holdBoot(ctx context.Context, record Record, cause error) error {
	state := record.Lifecycle()
	if state.BootRecoveryError == cause.Error() {
		return nil
	}
	klog.FromContext(ctx).Error(cause, "isolating unverifiable VM boot", "sandboxID", state.Config.Identity.SandboxUID)
	state.BootRecoveryError = cause.Error()
	return d.Instances.Commit(ctx, record)
}

func (d *DirectVM[Record, BootData]) resume(ctx context.Context, record Record) error {
	state := record.Lifecycle()
	err := d.Adapter.Resume(ctx, record)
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
func (d *DirectVM[Record, BootData]) ReconcileSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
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
		if err == nil && state.Phase == Running {
			d.Adapter.DiscardRecoveredStaging(ctx, record)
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
		if state.ResumePending && !d.Adapter.InspectAttempt(ctx, record).Exited {
			return d.resume(ctx, record)
		}
		return nil
	}
	facts := d.Adapter.InspectAttempt(ctx, record)
	if facts.Exited || d.cgroupProvesExit(record) {
		return d.recordLiveBootExit(ctx, record)
	}
	if !facts.VerifyBoot {
		return errStartingUnverified
	}
	_, err = d.verifyAdoption(ctx, record)
	return err
}

func (d *DirectVM[Record, BootData]) recordLiveBootExit(ctx context.Context, record Record) error {
	d.Adapter.ClearRuntimeHandles(record)
	record.Lifecycle().FailureMessage = "VMM exited during boot recovery"
	return d.commitPhase(ctx, record, Failed)
}
