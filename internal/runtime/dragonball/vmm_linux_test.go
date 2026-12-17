package dragonball

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"fast-sandbox/internal/runtime/directvm"
)

func TestMain(m *testing.M) {
	if os.Getenv("DB_TEST_LAUNCHER") == "1" {
		if err := serveTestLauncher(os.Args[1], os.Args[2]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func serveTestLauncher(token, socket string) error {
	listener, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	defer listener.Close()
	for {
		conn, err := listener.Accept()
		if err != nil {
			return err
		}
		_ = json.NewEncoder(conn).Encode(map[string]any{"pid": os.Getpid(), "token": token, "state": "Running"})
		_ = conn.Close()
	}
}

type testCgroup struct{ pid int }

func (c testCgroup) SandboxProcesses(string) ([]int, bool, error) {
	fd, err := unix.PidfdOpen(c.pid, 0)
	if errors.Is(err, unix.ESRCH) {
		return nil, true, nil
	}
	if err != nil {
		return nil, true, err
	}
	defer unix.Close(fd)
	exited, err := (&ownedProcess{fd: fd}).exited(0)
	if err != nil || exited {
		return nil, true, err
	}
	return []int{c.pid}, true, nil
}

func (c testCgroup) ConfirmAbsent(uid string) error {
	pids, _, err := c.SandboxProcesses(uid)
	if err == nil && len(pids) > 0 {
		err = errors.New("test cgroup is populated")
	}
	return err
}

func TestVMMRecoveryAndCleanupRequireProcessProof(t *testing.T) {
	// Use a short root for sun_path even under a long go test temporary directory.
	root, err := os.MkdirTemp("/tmp", "db-unit-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	store := &instanceStore{root: root, podUID: "pod-a", namespace: "test"}
	require.NoError(t, os.MkdirAll(store.recordsDir(), 0700))
	record := testRecord(store)
	record.Phase = directvm.InstancePhaseStarting
	record.Prepared = &directvm.PreparedBoot{Boot: directvm.BootParameters{Kind: directvm.BootKindCold}}
	disk := filepath.Join(record.Attempt.Dir, "rootfs.img")
	record.SeparateDisk = &directvm.DiskAttachment{Ref: directvm.DiskRef{Identity: record.Attempt.Identity, Path: disk}, Path: disk}
	record.CgroupPath = filepath.Join(root, "leaf")
	require.NoError(t, os.Mkdir(record.CgroupPath, 0700))
	require.NoError(t, os.MkdirAll(record.Attempt.Dir, 0700))
	require.NoError(t, os.WriteFile(disk, []byte("writable disk"), 0600))
	require.NoError(t, store.Commit(t.Context(), record))

	executable, err := os.Executable()
	require.NoError(t, err)
	exeIdentity, err := identityOf(executable)
	require.NoError(t, err)
	cgroupIdentity, err := identityOf(record.CgroupPath)
	require.NoError(t, err)
	launch := launchRecord{Identity: record.Attempt.Identity, Token: strings.Repeat("ab", 32), Executable: exeIdentity,
		CgroupPath: record.CgroupPath, Cgroup: cgroupIdentity}
	launchPath := filepath.Join(record.Attempt.Dir, launchFile)
	_, err = readLaunch(&record)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NoError(t, os.WriteFile(launchPath, []byte("{"), 0600))
	_, err = readLaunch(&record)
	require.ErrorContains(t, err, "decode")
	require.NotErrorIs(t, err, os.ErrNotExist)
	require.NoError(t, writeJSON(launchPath, launch))

	cmd := exec.Command(executable, launch.Token, record.Attempt.ControlEndpoint)
	cmd.Env = append(os.Environ(), "DB_TEST_LAUNCHER=1")
	require.NoError(t, cmd.Start())
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	v := &vmm{store: store, cgroups: testCgroup{cmd.Process.Pid}}

	require.Eventually(t, func() bool {
		obs, err := v.Inspect(t.Context(), record.Attempt, record.Prepared.Boot)
		return err == nil && obs.BootVerified && obs.PID == cmd.Process.Pid
	}, 5*time.Second, 20*time.Millisecond)

	require.NoError(t, os.Remove(record.Attempt.ControlEndpoint))
	obs, err := v.Inspect(t.Context(), record.Attempt, record.Prepared.Boot)
	require.ErrorIs(t, err, directvm.ErrBootRecoveryPending)
	require.Equal(t, directvm.VMProcessUnknown, obs.State)
	require.ErrorIs(t, v.Cleanup(t.Context(), record.Attempt), directvm.ErrExitUnconfirmed)

	wrong := launch
	wrong.Token = strings.Repeat("cd", 32)
	require.NoError(t, writeJSON(launchPath, wrong))
	require.ErrorIs(t, v.Stop(t.Context(), record.Attempt), directvm.ErrExitUnconfirmed)
	require.NoError(t, unix.Kill(cmd.Process.Pid, 0), "the mismatched process must remain alive")

	require.NoError(t, writeJSON(launchPath, launch))
	require.NoError(t, v.Stop(t.Context(), record.Attempt))
	obs, err = v.Inspect(t.Context(), record.Attempt, record.Prepared.Boot)
	require.NoError(t, err)
	require.Equal(t, directvm.VMProcessExited, obs.State)

	log := filepath.Join(record.Attempt.Dir, launchLog)
	require.NoError(t, os.Mkdir(log, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(log, "busy"), nil, 0600))
	require.Error(t, v.Cleanup(t.Context(), record.Attempt))
	require.FileExists(t, launchPath)
	require.NoError(t, os.RemoveAll(log))
	require.NoError(t, v.Cleanup(t.Context(), record.Attempt))
	require.NoError(t, v.Cleanup(t.Context(), record.Attempt))
	require.FileExists(t, disk, "the coordinator owns shared disk release")
	current, err := store.Current(t.Context(), record.Config.Identity.SandboxUID)
	require.NoError(t, err)
	require.NotNil(t, current, "the coordinator owns clearing the durable record")
}
