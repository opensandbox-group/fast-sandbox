package main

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

// stubMountTools fakes mount/umount on PATH; umount records that it ran.
func stubMountTools(t *testing.T) (dir, umounted string) {
	t.Helper()
	dir = t.TempDir()
	bin := filepath.Join(dir, "bin")
	require.NoError(t, os.MkdirAll(bin, 0o750))
	umounted = filepath.Join(dir, "umounted")
	require.NoError(t, os.WriteFile(filepath.Join(bin, "mount"), []byte("#!/bin/sh\nexit 0\n"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "umount"), []byte("#!/bin/sh\n: > "+umounted+"\n"), 0o755))
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	return dir, umounted
}

// stubReleaseBarrier returns results in order (nil once exhausted) and
// records each device it was asked to wait for.
func stubReleaseBarrier(t *testing.T, umounted string, results ...error) *[]string {
	t.Helper()
	orig := waitDeviceReleased
	t.Cleanup(func() { waitDeviceReleased = orig })
	var waited []string
	waitDeviceReleased = func(_ context.Context, device string) error {
		require.FileExists(t, umounted, "release barrier must run after umount")
		waited = append(waited, device)
		if len(results) == 0 {
			return nil
		}
		err := results[0]
		results = results[1:]
		return err
	}
	return &waited
}

func TestWritableMountReleaseWaitsAfterUnmount(t *testing.T) {
	dir, umounted := stubMountTools(t)
	waited := stubReleaseBarrier(t, umounted)
	undo := &rollback{}

	mounted, err := mountWritable("/dev/ublkb7", filepath.Join(dir, "mnt"), mountReadWrite, undo)
	require.NoError(t, err)
	require.NoError(t, mounted.release(context.Background()))
	require.NoError(t, mounted.release(context.Background()))
	require.NoError(t, undo.run())
	require.Equal(t, []string{"/dev/ublkb7"}, *waited, "a passed barrier must not be re-run by rollback")
}

func TestWritableMountRollbackKeepsDeviceWhileStillPinned(t *testing.T) {
	dir, umounted := stubMountTools(t)
	pinned := errors.New("still in use")
	waited := stubReleaseBarrier(t, umounted, pinned, pinned)
	undo := &rollback{}
	detached := false
	undo.push("ublk device", func() error { detached = true; return nil })

	mounted, err := mountWritable("/dev/ublkb7", filepath.Join(dir, "mnt"), mountReadWrite, undo)
	require.NoError(t, err)
	require.ErrorIs(t, mounted.release(context.Background()), pinned)

	// The local umount already succeeded, so the mount point looks free; the
	// rollback must still wait for the barrier before detaching the device.
	require.ErrorIs(t, undo.run(), pinned)
	require.False(t, detached, "device must stay attached while another namespace pins it")
	require.Equal(t, []string{"/dev/ublkb7", "/dev/ublkb7"}, *waited)
}

func TestInjectInitScriptReleasesDevice(t *testing.T) {
	dir, umounted := stubMountTools(t)
	waited := stubReleaseBarrier(t, umounted)
	mnt := filepath.Join(dir, "mnt")

	require.NoError(t, injectInitScript(context.Background(), "/dev/ublkb3", mnt, "/sbin/fsb-init", []byte("#!/bin/sh\n"), &rollback{}))
	got, err := os.ReadFile(filepath.Join(mnt, "sbin", "fsb-init"))
	require.NoError(t, err)
	require.Equal(t, "#!/bin/sh\n", string(got))
	require.Equal(t, []string{"/dev/ublkb3"}, *waited)

	pinned := errors.New("still in use")
	stubReleaseBarrier(t, umounted, pinned)
	require.ErrorIs(t, injectInitScript(context.Background(), "/dev/ublkb3", mnt, "/sbin/fsb-init", []byte("x"), &rollback{}), pinned)
}

func TestInjectDirectoryReleasesDevice(t *testing.T) {
	dir, umounted := stubMountTools(t)
	waited := stubReleaseBarrier(t, umounted)
	source := filepath.Join(dir, "src")
	require.NoError(t, os.MkdirAll(filepath.Join(source, "etc"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(source, "etc", "motd"), []byte("hi"), 0o644))
	mnt := filepath.Join(dir, "mnt")

	require.NoError(t, injectDirectory(context.Background(), "/dev/ublkb4", mnt, source, &rollback{}))
	got, err := os.ReadFile(filepath.Join(mnt, "etc", "motd"))
	require.NoError(t, err)
	require.Equal(t, "hi", string(got))
	require.Equal(t, []string{"/dev/ublkb4"}, *waited)
}
