// Package directvm coordinates the ownership and lifecycle of directly managed VMs.
package directvm

import (
	"context"
	"errors"
	"fmt"
	"time"

	"fast-sandbox/internal/fastlet/network"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type VMRef struct {
	Identity fastletapi.SandboxIdentity
}

type BootMode string

const (
	BootCold    BootMode = "cold"
	BootRestore BootMode = "restore"
)

type VMStartSpec struct {
	VM                    VMRef
	Network               *network.Slot
	Cgroup                string
	PersistRuntimeHandles func(context.Context) error
}

type VMObservation struct {
	PID          int
	State        runtimecontract.RuntimeObservation
	BootVerified bool
}

// LaunchSession owns temporary engine handles for one prepared attempt.
// Abort must prove that the attempt has no live VM before returning nil.
type LaunchSession interface {
	Start(context.Context, VMStartSpec) error
	Restore(context.Context, VMStartSpec) error
	InspectBoot(context.Context) (VMObservation, error)
	Abort(context.Context) error
	FinishBoot(context.Context, time.Duration)
	DidStart(context.Context)
	Close()
}

// BootFailure keeps an uncertain attempt eligible for recovery without allowing
// its owner to release disk, slot, cgroup or Infra resources.
type BootFailure struct {
	Cause error
}

func (e *BootFailure) Error() string { return e.Cause.Error() }
func (e *BootFailure) Unwrap() error { return e.Cause }

// Boot advances an already persisted attempt. A failed launch or restore can
// still have produced a live VM, so release is gated on the session's exit proof.
func Boot(ctx context.Context, session LaunchSession, spec VMStartSpec, mode BootMode, commit func(context.Context, VMObservation) error) (resultErr error) {
	if mode != BootCold && mode != BootRestore {
		return fmt.Errorf("%w: unsupported VM boot mode %q", runtimecontract.ErrInvalidConfig, mode)
	}
	defer func() {
		if resultErr == nil {
			return
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := session.Abort(cleanup); err != nil {
			resultErr = &BootFailure{Cause: errors.Join(resultErr, fmt.Errorf("confirm VM exit before rollback: %w", err))}
		}
	}()

	if mode == BootCold {
		if err := session.Start(ctx, spec); err != nil {
			return err
		}
	} else if err := session.Restore(ctx, spec); err != nil {
		return err
	}
	observed, err := session.InspectBoot(ctx)
	if err != nil {
		return err
	}
	if observed.State != runtimecontract.RuntimeRunning || !observed.BootVerified {
		return fmt.Errorf("VM boot could not be verified for %q", spec.VM.Identity.SandboxUID)
	}
	return commit(ctx, observed)
}
