package hostmount

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestSyncReportsWritebackError(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, Sync(dir))

	orig := syncfs
	syncfs = func(int) error { return errors.New("injected EIO") }
	t.Cleanup(func() { syncfs = orig })
	require.ErrorContains(t, Sync(dir), "injected EIO")
}

func stubRelease(t *testing.T, open func(string) (int, error), timeout time.Duration) {
	t.Helper()
	origOpen, origTimeout, origPoll := openExclusive, releaseTimeout, releasePoll
	openExclusive, releaseTimeout, releasePoll = open, timeout, time.Millisecond
	t.Cleanup(func() {
		openExclusive, releaseTimeout, releasePoll = origOpen, origTimeout, origPoll
	})
}

func openTempFD(t *testing.T) int {
	t.Helper()
	path := filepath.Join(t.TempDir(), "dev")
	require.NoError(t, os.WriteFile(path, nil, 0o600))
	fd, err := unix.Open(path, unix.O_RDONLY, 0)
	require.NoError(t, err)
	return fd
}

func TestWaitReleasedRetriesWhileBusy(t *testing.T) {
	calls := 0
	stubRelease(t, func(string) (int, error) {
		calls++
		if calls < 3 {
			return -1, unix.EBUSY
		}
		return openTempFD(t), nil
	}, time.Minute)
	require.NoError(t, WaitReleased(context.Background(), "/dev/ublkb7"))
	require.Equal(t, 3, calls)
}

func TestWaitReleasedFailsClosed(t *testing.T) {
	stubRelease(t, func(string) (int, error) { return -1, unix.EBUSY }, 5*time.Millisecond)
	require.ErrorContains(t, WaitReleased(context.Background(), "/dev/ublkb7"), "still in use after unmount")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stubRelease(t, func(string) (int, error) { return -1, unix.EBUSY }, time.Minute)
	require.ErrorIs(t, WaitReleased(ctx, "/dev/ublkb7"), context.Canceled)

	stubRelease(t, func(string) (int, error) { return -1, unix.EACCES }, time.Minute)
	require.ErrorIs(t, WaitReleased(context.Background(), "/dev/ublkb7"), unix.EACCES)
}

func TestWaitReleasedMissingDevice(t *testing.T) {
	require.NoError(t, WaitReleased(context.Background(), filepath.Join(t.TempDir(), "missing")))
}
