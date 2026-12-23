package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func stubDeviceRelease(t *testing.T, open func(string) (int, error), timeout time.Duration) {
	t.Helper()
	origOpen, origTimeout, origPoll := openDeviceExclusive, deviceReleaseTimeout, deviceReleasePoll
	openDeviceExclusive, deviceReleaseTimeout, deviceReleasePoll = open, timeout, time.Millisecond
	t.Cleanup(func() {
		openDeviceExclusive, deviceReleaseTimeout, deviceReleasePoll = origOpen, origTimeout, origPoll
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

func TestWaitBlockDeviceReleasedRetriesWhileBusy(t *testing.T) {
	calls := 0
	stubDeviceRelease(t, func(string) (int, error) {
		calls++
		if calls < 3 {
			return -1, unix.EBUSY
		}
		return openTempFD(t), nil
	}, time.Minute)
	require.NoError(t, waitBlockDeviceReleased(context.Background(), "/dev/ublkb7"))
	require.Equal(t, 3, calls)
}

func TestWaitBlockDeviceReleasedFailsClosed(t *testing.T) {
	stubDeviceRelease(t, func(string) (int, error) { return -1, unix.EBUSY }, 5*time.Millisecond)
	require.ErrorContains(t, waitBlockDeviceReleased(context.Background(), "/dev/ublkb7"), "still in use after unmount")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stubDeviceRelease(t, func(string) (int, error) { return -1, unix.EBUSY }, time.Minute)
	require.ErrorIs(t, waitBlockDeviceReleased(ctx, "/dev/ublkb7"), context.Canceled)

	stubDeviceRelease(t, func(string) (int, error) { return -1, unix.EACCES }, time.Minute)
	require.ErrorIs(t, waitBlockDeviceReleased(context.Background(), "/dev/ublkb7"), unix.EACCES)
}

func TestWaitBlockDeviceReleasedMissingDevice(t *testing.T) {
	require.NoError(t, waitBlockDeviceReleased(context.Background(), filepath.Join(t.TempDir(), "missing")))
}

func TestUnmountReleasedWaitsAfterUnmount(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "bin")
	require.NoError(t, os.MkdirAll(bin, 0o750))
	marker := filepath.Join(dir, "umounted")
	require.NoError(t, os.WriteFile(filepath.Join(bin, "umount"), []byte("#!/bin/sh\n: > "+marker+"\n"), 0o755))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	orig := waitDeviceReleased
	t.Cleanup(func() { waitDeviceReleased = orig })
	var waited string
	waitDeviceReleased = func(_ context.Context, device string) error {
		require.FileExists(t, marker, "release barrier must run after umount")
		waited = device
		return nil
	}
	require.NoError(t, unmountReleased(context.Background(), "/dev/ublkb7", filepath.Join(dir, "mnt")))
	require.Equal(t, "/dev/ublkb7", waited)
}
