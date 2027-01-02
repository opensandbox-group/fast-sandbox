package backendidentity

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestVerifyWithRetryRetriesTransientErrorsAndRefreshesExpected(t *testing.T) {
	attempts := 0
	var seenExpected []string
	err := verifyWithRetry(
		t.Context(),
		"/run/fast-sandbox/overlaybd/ublkd.sock",
		3*time.Second,
		func() (string, error) {
			if attempts < 2 {
				return "old-digest", nil
			}
			return "new-digest", nil
		},
		func(_ context.Context, _ string, expected string) error {
			attempts++
			seenExpected = append(seenExpected, expected)
			switch attempts {
			case 1:
				return fmt.Errorf("node backend qualification unavailable: %w", os.ErrNotExist)
			case 2:
				return &net.OpError{Op: "dial", Net: "unix", Err: errors.New("connection refused")}
			case 3:
				return errSocketReplaced
			default:
				if expected != "new-digest" {
					return errors.New("stale digest")
				}
				return nil
			}
		},
	)
	require.NoError(t, err)
	require.Equal(t, 4, attempts)
	require.Equal(t, []string{"old-digest", "old-digest", "new-digest", "new-digest"}, seenExpected)
}

func TestVerifyWithRetryFailsFastOnSecurityErrors(t *testing.T) {
	cases := []struct {
		name string
		err  error
	}{
		{name: "digest mismatch", err: errors.New("backend qualification is stale or mismatched")},
		{name: "dial EACCES", err: &net.OpError{Op: "dial", Net: "unix", Err: &os.SyscallError{Syscall: "connect", Err: syscall.EACCES}}},
		{name: "dial EPERM", err: &net.OpError{Op: "dial", Net: "unix", Err: &os.SyscallError{Syscall: "connect", Err: syscall.EPERM}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			attempts := 0
			err := verifyWithRetry(
				t.Context(),
				"/run/fast-sandbox/overlaybd/ublkd.sock",
				5*time.Second,
				func() (string, error) { return "digest", nil },
				func(context.Context, string, string) error {
					attempts++
					return tc.err
				},
			)
			require.ErrorIs(t, err, tc.err)
			require.Equal(t, 1, attempts)
		})
	}
}

func TestExportedVerifyWithRetryPropagatesExpectedError(t *testing.T) {
	sentinel := errors.New("bundle unreadable")
	err := VerifyWithRetry(t.Context(), "/run/fast-sandbox/overlaybd/ublkd.sock", time.Second, func() (string, error) {
		return "", sentinel
	})
	require.ErrorIs(t, err, sentinel)
}

func TestVerifyWithRetryRespectsContextCancel(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := verifyWithRetry(
		ctx,
		"/run/fast-sandbox/overlaybd/ublkd.sock",
		30*time.Second,
		func() (string, error) { return "digest", nil },
		func(context.Context, string, string) error {
			return fmt.Errorf("node backend qualification unavailable: %w", os.ErrNotExist)
		},
	)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Less(t, time.Since(start), 2*time.Second)
}
