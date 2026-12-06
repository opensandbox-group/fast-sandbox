// Package directvm coordinates the ownership and lifecycle of directly managed VMs.
package directvm

import (
	"context"
	"errors"
	"fmt"
	"time"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/fastlet/network"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type VMRef struct {
	Identity  fastletapi.SandboxIdentity
	Directory string
}

type BootParameters struct {
	Machine artifacts.VMMachine
	Kernel  string
}

type VMStartSpec struct {
	VM         VMRef
	Parameters BootParameters
	Rootfs     string
	Network    *network.Slot
	Cgroup     string
}

type VMStateFiles struct {
	State  string
	Memory string
}

type VMObservation struct {
	State        runtimecontract.RuntimeObservation
	BootVerified bool
}

type VMM interface {
	Start(context.Context, VMStartSpec) error
	Inspect(context.Context, VMRef, BootParameters) (VMObservation, error)
	Stop(context.Context, VMRef) error
	Cleanup(context.Context, VMRef) error
}

type Restorer interface {
	Restore(context.Context, VMStartSpec, VMStateFiles) error
}

// BootCommit retains the backend's on-disk representation during migration.
type BootCommit interface {
	RestorePlatformState(context.Context) error
	CommitRunning(context.Context) error
}

// BootFailure keeps an uncertain attempt eligible for recovery without allowing
// its owner to release disk, slot, cgroup or Infra resources.
type BootFailure struct {
	Cause error
}

func (e *BootFailure) Error() string { return e.Cause.Error() }
func (e *BootFailure) Unwrap() error { return e.Cause }

// Boot advances an already persisted attempt. A failed launch or restore can
// still have produced a live VM, so release is gated on Stop's exit proof.
func Boot(ctx context.Context, engine VMM, restore Restorer, commit BootCommit, spec VMStartSpec, state *VMStateFiles) (resultErr error) {
	defer func() {
		if resultErr == nil {
			return
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := engine.Stop(cleanup, spec.VM); err != nil {
			resultErr = &BootFailure{Cause: errors.Join(resultErr, fmt.Errorf("confirm VM exit before rollback: %w", err))}
		}
	}()

	if state == nil {
		if err := engine.Start(ctx, spec); err != nil {
			return err
		}
	} else if err := restore.Restore(ctx, spec, *state); err != nil {
		return err
	}
	observed, err := engine.Inspect(ctx, spec.VM, spec.Parameters)
	if err != nil {
		return err
	}
	if observed.State != runtimecontract.RuntimeRunning || !observed.BootVerified {
		return fmt.Errorf("VM boot could not be verified for %q", spec.VM.Identity.SandboxUID)
	}
	if err := commit.RestorePlatformState(ctx); err != nil {
		return err
	}
	return commit.CommitRunning(ctx)
}
