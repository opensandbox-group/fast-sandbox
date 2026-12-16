package backendidentity

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"syscall"
	"time"
)

var errSocketReplaced = errors.New("backend socket replaced during verification")

const (
	verifyRetryInitialDelay = 100 * time.Millisecond
	verifyRetryMaxDelay     = 500 * time.Millisecond
)

// IsTransientVerifyError reports errors expected while overlaybd-ublkd is
// restarting and re-attesting its qualification record: missing socket or
// qualification file, Unix dial failure, or mid-check socket replacement.
// Security/digest mismatches and permission failures return false so callers
// fail closed immediately.
func IsTransientVerifyError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.EPERM) {
		return false
	}
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ENOENT) || errors.Is(err, errSocketReplaced) {
		return true
	}
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

// VerifyWithRetry repeats Verify across transient daemon restart windows until
// budget or ctx expires. expectedFn is invoked per attempt so an in-flight
// DaemonSet upgrade that switches the deployed bundle symlink matches the new
// attestation record instead of pinning the pre-rollout digest.
func VerifyWithRetry(ctx context.Context, socket string, budget time.Duration, expectedFn func() (string, error)) error {
	return verifyWithRetry(ctx, socket, budget, expectedFn, Verify)
}

func verifyWithRetry(
	ctx context.Context,
	socket string,
	budget time.Duration,
	expectedFn func() (string, error),
	verifyFn func(context.Context, string, string) error,
) error {
	attempt := func() error {
		expected, err := expectedFn()
		if err != nil {
			return err
		}
		return verifyFn(ctx, socket, expected)
	}
	err := attempt()
	if err == nil || budget <= 0 || !IsTransientVerifyError(err) {
		return err
	}
	deadline := time.Now().Add(budget)
	backoff := verifyRetryInitialDelay
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			if errors.Is(err, ctxErr) {
				return err
			}
			return fmt.Errorf("%w: %w", ctxErr, err)
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return err
		}
		wait := backoff
		if wait > remaining {
			wait = remaining
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			if errors.Is(err, ctx.Err()) {
				return err
			}
			return fmt.Errorf("%w: %w", ctx.Err(), err)
		case <-timer.C:
		}
		err = attempt()
		if err == nil || !IsTransientVerifyError(err) {
			return err
		}
		if backoff < verifyRetryMaxDelay {
			backoff *= 2
			if backoff > verifyRetryMaxDelay {
				backoff = verifyRetryMaxDelay
			}
		}
	}
}
