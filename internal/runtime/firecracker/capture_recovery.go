package firecracker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"k8s.io/klog/v2"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

var errNoCaptureJournal = errors.New("capture journal does not exist")

type captureRecovery struct{ driver *Driver }

func (c captureRecovery) journal(state *SandboxState) (*captureJournal, error) {
	directory, err := sandboxDir(c.driver.config.StateRoot, state.Config.Identity.SandboxUID)
	if err != nil {
		return nil, err
	}
	path := filepath.Join(directory, "rootfs-capture")
	if _, err := os.Lstat(path); os.IsNotExist(err) {
		return nil, errNoCaptureJournal
	} else if err != nil {
		return nil, err
	}
	journal, err := loadCaptureJournal(path)
	if err != nil {
		return nil, err
	}
	if journal.record.Owner == nil || !runtimecontract.SameRuntimeIdentity(state.Config.Identity, *journal.record.Owner) {
		return nil, errCaptureIdentityMismatch
	}
	return journal, nil
}

func (c captureRecovery) LegacyCaptureFence(_ context.Context, state *SandboxState) (directvm.CaptureFence, error) {
	journal, err := c.journal(state)
	if errors.Is(err, errNoCaptureJournal) {
		return directvm.CaptureFence{}, nil
	}
	if err != nil {
		return directvm.CaptureFence{}, err
	}
	if journal.record.Phase == captureRecovered || journal.record.Phase == captureAborted && state.Phase == PhaseFailed {
		return directvm.CaptureFence{}, nil
	}
	return directvm.CaptureFence{OperationID: journal.record.Request.OperationID, Mode: fastletapi.SnapshotModeRootfsOnly}, nil
}

func (c captureRecovery) ResolveCapture(ctx context.Context, state *SandboxState, fence directvm.CaptureFence) (directvm.CaptureVerdict, error) {
	switch fence.Mode {
	case fastletapi.SnapshotModeRootfsOnly:
		return c.resolveRootfs(ctx, state, fence.OperationID)
	case fastletapi.SnapshotModeFull:
		if c.sourceExited(state) {
			return directvm.SourceExited, nil
		}
		// Full capture has no RootfsOnly journal. Resume only the verified
		// source, including when Pause succeeded but its reply was lost.
		if err := c.verifySourcePeer(ctx, state); err != nil {
			return directvm.CaptureUnresolved, err
		}
		if err := c.driver.resumePausedVM(ctx, state); err != nil {
			return directvm.CaptureUnresolved, err
		}
		// DirectVM commits this engine state together with the fence clear.
		state.ResumePending = false
		return directvm.SourceRecovered, nil
	default:
		return directvm.CaptureUnresolved, fmt.Errorf("unknown capture mode %q", fence.Mode)
	}
}

func (c captureRecovery) resolveRootfs(ctx context.Context, state *SandboxState, operationID string) (directvm.CaptureVerdict, error) {
	journal, err := c.journal(state)
	if err != nil && !errors.Is(err, errNoCaptureJournal) {
		return directvm.CaptureUnresolved, err
	}
	if journal == nil || journal.record.Request.OperationID != operationID && journal.record.Phase == captureRecovered {
		// The engine publishes its journal before any freeze or pause. A
		// missing current journal also allows a previous recovered capture.
		if c.sourceExited(state) {
			return directvm.SourceExited, nil
		}
		return directvm.SourceRecovered, nil
	}
	if journal.record.Request.OperationID != operationID {
		return directvm.CaptureUnresolved, errCaptureIdentityMismatch
	}
	if journal.record.Phase == captureAborted || c.sourceExited(state) {
		if journal.record.Phase != captureAborted && journal.record.Phase != captureRecovered {
			if err := journal.Record(captureAborted); err != nil {
				return directvm.CaptureUnresolved, err
			}
		}
		return directvm.SourceExited, nil
	}
	if err := c.driver.recoverRootfsSource(ctx, state, journal); err != nil {
		return directvm.CaptureUnresolved, err
	}
	return directvm.SourceRecovered, nil
}

// Recovery calls this after the coordinator commits the source outcome while
// still holding the owner lock. A failed discard can be retried on the next
// capture or teardown.
func (c captureRecovery) discardRecoveredStaging(ctx context.Context, state *SandboxState) {
	if state.CaptureFence != nil {
		return
	}
	journal, err := c.journal(state)
	if err != nil || journal.record.Phase != captureRecovered || journal.record.PublicationOwned {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := c.driver.cleanupUnpublishedCapture(cleanupCtx, state, journal); err != nil {
		klog.FromContext(ctx).Error(err, "discard recovered Firecracker capture staging")
	}
}

// Teardown can retry staged artifact cleanup after DirectVM has committed
// source exit. A cleanup failure cannot alter the engine's recovery evidence.
func (c captureRecovery) cleanupStagingAfterExit(ctx context.Context, state *SandboxState) error {
	journal, err := c.journal(state)
	if errors.Is(err, errNoCaptureJournal) {
		return nil
	}
	if err != nil {
		return err
	}
	switch journal.record.Phase {
	case captureRecovered:
		return c.driver.cleanupUnpublishedCapture(ctx, state, journal)
	case captureAborted:
		return c.cleanupAbortedStaging(ctx, state, journal)
	default:
		return directvm.ErrCaptureFenced
	}
}

func (c captureRecovery) cleanupAbortedStaging(ctx context.Context, state *SandboxState, journal *captureJournal) error {
	if journal.record.PublicationOwned {
		return nil
	}
	id := state.Config.Identity
	expected := snapshotStagingPath(c.driver.config.StateRoot, id.FastletPodUID, journal.record.Request.OperationID, true)
	if journal.record.Staging != expected {
		return errors.New("dead capture staging ownership mismatch")
	}
	return c.driver.cleanupSnapshotStaging(ctx, expected)
}

func (c captureRecovery) sourceExited(state *SandboxState) bool {
	absent, err := capturePIDAbsent(state.PID)
	return err == nil && absent && (c.driver.runtimeCgroups == nil ||
		c.driver.runtimeCgroups.ConfirmAbsent(state.Config.Identity.SandboxUID) == nil)
}

func (c captureRecovery) verifySourcePeer(ctx context.Context, state *SandboxState) error {
	identify := c.driver.identifyCapturePeer
	if identify == nil {
		identify = captureProcessIdentity
	}
	_, err := identify(ctx, state.APIAddress, state.PID)
	return err
}

func (c captureRecovery) InspectCaptureSource(ctx context.Context, state *SandboxState) (directvm.VMObservation, error) {
	if state.Phase != PhaseRunning || state.BootRecoveryError != "" {
		return directvm.VMObservation{}, errors.New("capture source boot is unverified")
	}
	if err := c.verifySourcePeer(ctx, state); err != nil {
		return directvm.VMObservation{}, err
	}
	client := c.driver.newClient(state.APIAddress)
	defer client.Close()
	current, err := client.VMState(ctx)
	if err != nil || current != vmRunning {
		return directvm.VMObservation{}, err
	}
	if err := verifyBootMachine(ctx, client, state); err != nil {
		return directvm.VMObservation{}, err
	}
	return directvm.VMObservation{State: runtimecontract.RuntimeRunning, BootVerified: true}, nil
}
