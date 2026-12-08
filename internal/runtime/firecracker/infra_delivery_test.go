package firecracker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	fastletinfra "fast-sandbox/internal/fastlet/infra"
)

// infraRunner records commands and can inject errors by substring or callback.
type infraRunner struct {
	commands []string
	failOn   string
	onRun    func(ctx context.Context, command string, args []string) error
}

func (r *infraRunner) Run(ctx context.Context, command string, args ...string) ([]byte, error) {
	line := command + " " + strings.Join(args, " ")
	r.commands = append(r.commands, line)
	if r.onRun != nil {
		if err := r.onRun(ctx, command, args); err != nil {
			return nil, err
		}
	}
	if r.failOn != "" && strings.Contains(line, r.failOn) {
		return nil, os.ErrPermission
	}
	return nil, nil
}

func infraMounts(t *testing.T) []fastletinfra.Mount {
	t.Helper()
	dir := t.TempDir()
	sandboxInit := filepath.Join(dir, "sandbox-init")
	infraJSON := filepath.Join(dir, "infra.json")
	execd := filepath.Join(dir, "execd")
	for _, path := range []string{sandboxInit, infraJSON, execd} {
		require.NoError(t, os.WriteFile(path, []byte("payload"), 0o755))
	}
	return []fastletinfra.Mount{
		{Source: sandboxInit, Destination: "/.fast/bin/sandbox-init", Options: []string{"ro"}},
		{Source: infraJSON, Destination: "/.fast/run/infra.json", Options: []string{"ro"}},
		{Source: execd, Destination: "/.fast/components/execd/execd", Options: []string{"ro"}},
	}
}

func newTestDeliverer(t *testing.T, runner *infraRunner) (*GuestInfraDeliverer, *int, string) {
	t.Helper()
	mp := filepath.Join(t.TempDir(), "mountpoint")
	loopCalls := 0
	deliverer := NewGuestInfraDeliverer(runner)
	deliverer.ensureLoopDevices = func() error {
		loopCalls++
		return nil
	}
	deliverer.mkTempDir = func() (string, error) {
		if err := os.MkdirAll(mp, 0o700); err != nil {
			return "", err
		}
		return mp, nil
	}
	return deliverer, &loopCalls, mp
}

func TestGuestInfraDelivererValidationAndEmptyPlan(t *testing.T) {
	t.Run("requires runner", func(t *testing.T) {
		err := NewGuestInfraDeliverer(nil).Deliver(context.Background(), "/rootfs.img", fastletinfra.PreparedInstance{Mounts: infraMounts(t)}, false)
		require.ErrorIs(t, err, ErrInvalidConfig)

		var nilDeliverer *GuestInfraDeliverer
		err = nilDeliverer.Deliver(context.Background(), "/rootfs.img", fastletinfra.PreparedInstance{Mounts: infraMounts(t)}, false)
		require.ErrorIs(t, err, ErrInvalidConfig)
	})

	t.Run("requires non-empty rootfs path when mounts exist", func(t *testing.T) {
		runner := &infraRunner{}
		deliverer, loopCalls, _ := newTestDeliverer(t, runner)
		err := deliverer.Deliver(context.Background(), " ", fastletinfra.PreparedInstance{Mounts: infraMounts(t)}, false)
		require.ErrorIs(t, err, ErrInvalidConfig)
		require.Zero(t, *loopCalls)
		require.Empty(t, runner.commands)
	})

	t.Run("empty mounts is a no-op", func(t *testing.T) {
		runner := &infraRunner{}
		deliverer, loopCalls, mp := newTestDeliverer(t, runner)
		require.NoError(t, deliverer.Deliver(context.Background(), "/rootfs.img", fastletinfra.PreparedInstance{}, false))
		require.Zero(t, *loopCalls)
		require.Empty(t, runner.commands)
		_, err := os.Stat(mp)
		require.ErrorIs(t, err, os.ErrNotExist)
	})
}

func TestGuestInfraDelivererFileAndBlockDeviceModes(t *testing.T) {
	cases := []struct {
		name           string
		rootfsPath     string
		blockDevice    bool
		wantLoopCalls  int
		wantMountCmd   string
		forbidLoopFlag bool
	}{
		{
			name:          "file image uses loop mount and prepares loop devices",
			rootfsPath:    "/var/lib/fast-sandbox/rootfs.img",
			blockDevice:   false,
			wantLoopCalls: 1,
			wantMountCmd:  "mount -o loop /var/lib/fast-sandbox/rootfs.img ",
		},
		{
			name:           "block device mounts directly without loop devices",
			rootfsPath:     "/dev/ublkb42",
			blockDevice:    true,
			wantLoopCalls:  0,
			wantMountCmd:   "mount /dev/ublkb42 ",
			forbidLoopFlag: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runner := &infraRunner{}
			deliverer, loopCalls, mp := newTestDeliverer(t, runner)

			err := deliverer.Deliver(context.Background(), tc.rootfsPath, fastletinfra.PreparedInstance{Mounts: infraMounts(t)}, tc.blockDevice)
			require.NoError(t, err)
			require.Equal(t, tc.wantLoopCalls, *loopCalls)
			require.NotEmpty(t, runner.commands)
			require.Equal(t, tc.wantMountCmd+mp, runner.commands[0])
			require.Equal(t, "umount "+mp, runner.commands[len(runner.commands)-1])

			joined := strings.Join(runner.commands, "\n")
			if tc.forbidLoopFlag {
				require.NotContains(t, joined, "-o loop")
			}
			for _, want := range []string{
				"mkdir -p ", "cp -a ",
				"/.fast/bin/sandbox-init", "/.fast/run/infra.json", "/.fast/components/execd/execd",
			} {
				require.Contains(t, joined, want)
			}
			require.Equal(t, 1, strings.Count(joined, "umount "))

			// Mountpoint directory is removed after a clean unmount.
			_, statErr := os.Stat(mp)
			require.ErrorIs(t, statErr, os.ErrNotExist)
		})
	}
}

func TestGuestInfraDelivererSourcePrecedence(t *testing.T) {
	runner := &infraRunner{}
	deliverer, _, mp := newTestDeliverer(t, runner)
	instance := fastletinfra.PreparedInstance{
		Mounts: []fastletinfra.Mount{
			{Source: "/host/sandbox-init", GuestSource: "/pod/sandbox-init", Destination: "/.fast/bin/sandbox-init"},
			{Source: "/host/infra.json", GuestSource: "", Destination: "/.fast/run/infra.json"},
			{Source: "", GuestSource: "/pod/execd", Destination: "/.fast/components/execd/execd"},
			{Source: "", GuestSource: "", Destination: "/.fast/ignored"},
			{Source: "/host/no-dest", Destination: ""},
		},
	}

	require.NoError(t, deliverer.Deliver(context.Background(), "/rootfs.img", instance, false))

	joined := strings.Join(runner.commands, "\n")
	require.Contains(t, joined, "cp -a /pod/sandbox-init "+filepath.Join(mp, "/.fast/bin/sandbox-init"))
	require.NotContains(t, joined, "/host/sandbox-init")
	require.Contains(t, joined, "cp -a /host/infra.json "+filepath.Join(mp, "/.fast/run/infra.json"))
	require.Contains(t, joined, "cp -a /pod/execd "+filepath.Join(mp, "/.fast/components/execd/execd"))
	require.NotContains(t, joined, "/.fast/ignored")
	require.NotContains(t, joined, "/host/no-dest")
}

func TestGuestInfraDelivererCleanupOnCopyFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var unmountCtxErr error
	copyErr := errors.New("cp failed")

	runner := &infraRunner{}
	runner.onRun = func(runCtx context.Context, command string, args []string) error {
		if command == "cp" && strings.Contains(strings.Join(args, " "), "execd") {
			cancel()
			return copyErr
		}
		if command == "umount" {
			unmountCtxErr = runCtx.Err()
		}
		return nil
	}

	deliverer, _, mp := newTestDeliverer(t, runner)
	err := deliverer.Deliver(ctx, "/rootfs.img", fastletinfra.PreparedInstance{Mounts: infraMounts(t)}, false)
	require.ErrorIs(t, err, copyErr)
	require.NoError(t, unmountCtxErr, "cleanup unmount must use an uncanceled context")
	require.Contains(t, strings.Join(runner.commands, "\n"), "umount "+mp)

	_, statErr := os.Stat(mp)
	require.ErrorIs(t, statErr, os.ErrNotExist)
}

func TestGuestInfraDelivererRetainsMountpointWhenUnmountFails(t *testing.T) {
	cases := []struct {
		name     string
		failCopy bool
	}{
		{name: "unmount fails after copy failure", failCopy: true},
		{name: "unmount fails after successful copies", failCopy: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			unmountErr := errors.New("device or resource busy")
			copyErr := errors.New("copy interrupted")

			runner := &infraRunner{}
			deliverer, _, mp := newTestDeliverer(t, runner)
			guestSentinel := filepath.Join(mp, "etc", "guest-sentinel")

			runner.onRun = func(_ context.Context, command string, args []string) error {
				switch command {
				case "mount":
					// Simulate guest rootfs contents mounted at mp.
					require.NoError(t, os.MkdirAll(filepath.Dir(guestSentinel), 0o750))
					require.NoError(t, os.WriteFile(guestSentinel, []byte("precious-guest-data"), 0o600))
				case "cp":
					if tc.failCopy && strings.Contains(strings.Join(args, " "), "execd") {
						return copyErr
					}
				case "umount":
					return unmountErr
				}
				return nil
			}

			err := deliverer.Deliver(context.Background(), "/rootfs.img", fastletinfra.PreparedInstance{Mounts: infraMounts(t)}, false)
			require.ErrorIs(t, err, unmountErr)
			if tc.failCopy {
				require.ErrorIs(t, err, copyErr)
			}
			require.Equal(t, 1, strings.Count(strings.Join(runner.commands, "\n"), "umount "))

			// Mountpoint and simulated guest contents MUST NOT be deleted when umount fails.
			got, readErr := os.ReadFile(guestSentinel)
			require.NoError(t, readErr)
			require.Equal(t, []byte("precious-guest-data"), got)
		})
	}
}
