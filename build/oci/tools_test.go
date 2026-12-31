package oci_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNodeDaemonAttestationDoesNotStopStorage(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("node launcher requires Linux flock and process signals")
	}
	for _, mode := range []string{"success", "attestation-retry", "attestation-failure", "socket-timeout", "daemon-exit"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			socketDir, tools := filepath.Join(dir, "socket"), filepath.Join(dir, "tools")
			require.NoError(t, os.MkdirAll(socketDir, 0700))
			require.NoError(t, os.MkdirAll(tools, 0700))
			// Rewrite only installation paths; exercise the real launcher logic
			// with disposable processes, including its traps and daemon lock.
			raw, err := os.ReadFile("node-daemon.sh")
			require.NoError(t, err)
			script := strings.NewReplacer("/run/fast-sandbox/overlaybd", socketDir, "/opt/fast-sandbox/oci/current/bin", tools).Replace(string(raw))
			launcher := filepath.Join(dir, "launcher.sh")
			require.NoError(t, os.WriteFile(launcher, []byte(script), 0600))
			for name, contents := range map[string]string{
				"overlaybd-ublkd": `#!/bin/sh
echo $$ > "$TEST_NODE_DIR/daemon.pid"
printf '%s\n' "$@" > "$TEST_NODE_DIR/daemon.args"
echo "$2" > "$TEST_NODE_DIR/daemon.sock"
if [ "$TEST_NODE_MODE" = daemon-exit ]; then exit 7; fi
if [ -S "$TEST_NODE_DIR/socket/ready.sock" ]; then
  mv "$TEST_NODE_DIR/socket/ready.sock" "$2"
fi
exec /bin/sleep 60
`,
				"fsb-vm": `#!/bin/sh
echo attempt >> "$TEST_NODE_DIR/attempts"
if [ "$TEST_NODE_MODE" = attestation-retry ] && [ "$(wc -l < "$TEST_NODE_DIR/attempts")" -lt 3 ]; then exit 9; fi
echo record > "$TEST_NODE_DIR/socket/ublkd.sock.qualification.json"
if [ "$TEST_NODE_MODE" = attestation-failure ]; then exit 9; fi
`,
				"sleep": "#!/bin/sh\nexit 0\n",
			} {
				require.NoError(t, os.WriteFile(filepath.Join(tools, name), []byte(contents), 0755))
			}
			if mode == "success" || mode == "attestation-retry" || mode == "attestation-failure" {
				// Startup removes old sockets, so the fake daemon publishes this one.
				listener, err := net.Listen("unix", filepath.Join(socketDir, "ready.sock"))
				require.NoError(t, err)
				defer listener.Close()
			}
			// Fast polling must still yield to the daemon before the timeout.
			if mode != "socket-timeout" {
				require.NoError(t, os.WriteFile(filepath.Join(tools, "sleep"), []byte("#!/bin/sh\nexec /bin/sleep 0.01\n"), 0755))
			}
			logPath := filepath.Join(dir, "launcher.log")
			log, err := os.Create(logPath)
			require.NoError(t, err)
			defer log.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			command := exec.CommandContext(ctx, "sh", launcher)
			command.Env = append(os.Environ(), "TEST_NODE_DIR="+dir, "TEST_NODE_MODE="+mode, "FAST_SANDBOX_STATE_ROOT="+filepath.Join(dir, "state"), "PATH="+tools+":"+os.Getenv("PATH"))
			command.Stdout, command.Stderr = log, log
			require.NoError(t, command.Start())
			t.Cleanup(func() {
				if command.ProcessState != nil {
					return
				}
				_ = command.Process.Kill()
				if raw, err := os.ReadFile(filepath.Join(dir, "daemon.pid")); err == nil {
					if pid, err := strconv.Atoi(strings.TrimSpace(string(raw))); err == nil {
						_ = syscall.Kill(pid, syscall.SIGKILL)
					}
				}
				_ = command.Wait()
			})
			if mode == "daemon-exit" {
				var exit *exec.ExitError
				require.ErrorAs(t, command.Wait(), &exit)
				require.Equal(t, 7, exit.ExitCode(), "must propagate the daemon failure, not a timeout")
				require.NoFileExists(t, filepath.Join(socketDir, "ublkd.sock.qualification.json"))
				return
			}
			record := filepath.Join(socketDir, "ublkd.sock.qualification.json")
			require.Eventually(t, func() bool {
				if mode == "success" || mode == "attestation-retry" {
					_, err := os.Stat(record)
					return err == nil
				}
				raw, _ := os.ReadFile(logPath)
				return strings.Contains(string(raw), "RootfsOnly qualification unavailable")
			}, 5*time.Second, 10*time.Millisecond)
			if mode != "success" && mode != "attestation-retry" {
				require.NoFileExists(t, record, "failed attestation must revoke even a partial record")
			}
			if mode == "attestation-retry" || mode == "attestation-failure" {
				attempts, err := os.ReadFile(filepath.Join(dir, "attempts"))
				require.NoError(t, err)
				require.Equal(t, 3, strings.Count(string(attempts), "attempt\n"))
			}
			pidRaw, err := os.ReadFile(filepath.Join(dir, "daemon.pid"))
			require.NoError(t, err)
			pid, err := strconv.Atoi(strings.TrimSpace(string(pidRaw)))
			require.NoError(t, err)
			require.NoError(t, syscall.Kill(pid, 0), "healthy storage must survive qualification failure")
			require.NoError(t, command.Process.Signal(syscall.SIGTERM))
			var exit *exec.ExitError
			require.ErrorAs(t, command.Wait(), &exit)
			require.Equal(t, 143, exit.ExitCode(), "launcher must preserve termination status")
			require.NoFileExists(t, record, "shutdown must revoke attestation")
			require.Error(t, syscall.Kill(pid, 0), "shutdown must stop the owned daemon")
		})
	}
}

func TestNodeDaemonRecoveryFlagsAndAttestationWindow(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("node launcher requires Linux flock and process signals")
	}
	raw, err := os.ReadFile("node-daemon.sh")
	require.NoError(t, err)

	for _, tc := range []struct {
		name        string
		env         []string
		wantErr     string
		wantArgs    []string
		publishPoll int
	}{
		{
			name:     "defaults enable auto recovery",
			wantArgs: []string{"--recovery", "auto", "--recovery-timeout", "60"},
		},
		{
			name:     "explicit off mode",
			env:      []string{"OVERLAYBD_RECOVERY_MODE=off"},
			wantArgs: []string{"--recovery", "off", "--recovery-timeout", "60"},
		},
		{
			name:        "attestation waits past legacy 100-poll limit during recovery",
			env:         []string{"OVERLAYBD_RECOVERY_MODE=auto"},
			wantArgs:    []string{"--recovery", "auto", "--recovery-timeout", "60"},
			publishPoll: 120,
		},
		{
			name:    "manual mode rejected",
			env:     []string{"OVERLAYBD_RECOVERY_MODE=manual"},
			wantErr: "OVERLAYBD_RECOVERY_MODE must be off or auto",
		},
		{
			name:    "invalid mode rejected",
			env:     []string{"OVERLAYBD_RECOVERY_MODE=bogus"},
			wantErr: "OVERLAYBD_RECOVERY_MODE must be off or auto",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			socketDir, tools := filepath.Join(dir, "socket"), filepath.Join(dir, "tools")
			require.NoError(t, os.MkdirAll(socketDir, 0700))
			require.NoError(t, os.MkdirAll(tools, 0700))
			script := strings.NewReplacer("/run/fast-sandbox/overlaybd", socketDir, "/opt/fast-sandbox/oci/current/bin", tools).Replace(string(raw))
			launcher := filepath.Join(dir, "launcher.sh")
			require.NoError(t, os.WriteFile(launcher, []byte(script), 0600))

			sleepScript := "#!/bin/sh\nexec /bin/sleep 0.01\n"
			if tc.publishPoll > 0 {
				sleepScript = fmt.Sprintf(`#!/bin/sh
n=0
if [ -f "$TEST_NODE_DIR/polls" ]; then n=$(cat "$TEST_NODE_DIR/polls"); fi
n=$((n + 1))
echo "$n" > "$TEST_NODE_DIR/polls"
if [ "$n" -eq %d ] && [ -S "$TEST_NODE_DIR/socket/ready.sock" ] && [ -f "$TEST_NODE_DIR/daemon.sock" ]; then
  mv "$TEST_NODE_DIR/socket/ready.sock" "$(cat "$TEST_NODE_DIR/daemon.sock")"
fi
exit 0
`, tc.publishPoll)
			}
			daemonScript := `#!/bin/sh
echo $$ > "$TEST_NODE_DIR/daemon.pid"
printf '%s\n' "$@" > "$TEST_NODE_DIR/daemon.args"
echo "$2" > "$TEST_NODE_DIR/daemon.sock"
if [ -z "${TEST_DEFER_PUBLISH:-}" ] && [ -S "$TEST_NODE_DIR/socket/ready.sock" ]; then
  mv "$TEST_NODE_DIR/socket/ready.sock" "$2"
fi
exec /bin/sleep 60
`
			for name, contents := range map[string]string{
				"overlaybd-ublkd": daemonScript,
				"fsb-vm":          "#!/bin/sh\necho record > \"$TEST_NODE_DIR/socket/ublkd.sock.qualification.json\"\n",
				"sleep":           sleepScript,
			} {
				require.NoError(t, os.WriteFile(filepath.Join(tools, name), []byte(contents), 0755))
			}
			if tc.wantErr == "" {
				listener, err := net.Listen("unix", filepath.Join(socketDir, "ready.sock"))
				require.NoError(t, err)
				defer listener.Close()
			}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			command := exec.CommandContext(ctx, "sh", launcher)
			env := append(os.Environ(), "TEST_NODE_DIR="+dir, "FAST_SANDBOX_STATE_ROOT="+filepath.Join(dir, "state"), "PATH="+tools+":"+os.Getenv("PATH"))
			if tc.publishPoll > 0 {
				env = append(env, "TEST_DEFER_PUBLISH=1")
			}
			command.Env = append(env, tc.env...)
			if tc.wantErr != "" {
				out, err := command.CombinedOutput()
				require.Error(t, err)
				require.Contains(t, string(out), tc.wantErr)
				require.NoFileExists(t, filepath.Join(dir, "daemon.pid"))
				return
			}
			logPath := filepath.Join(dir, "launcher.log")
			log, err := os.Create(logPath)
			require.NoError(t, err)
			defer log.Close()
			command.Stdout, command.Stderr = log, log
			require.NoError(t, command.Start())
			t.Cleanup(func() {
				if command.ProcessState != nil {
					return
				}
				_ = command.Process.Kill()
				if pidRaw, err := os.ReadFile(filepath.Join(dir, "daemon.pid")); err == nil {
					if pid, err := strconv.Atoi(strings.TrimSpace(string(pidRaw))); err == nil {
						_ = syscall.Kill(pid, syscall.SIGKILL)
					}
				}
				_ = command.Wait()
			})
			record := filepath.Join(socketDir, "ublkd.sock.qualification.json")
			require.Eventually(t, func() bool {
				_, err := os.Stat(record)
				return err == nil
			}, 5*time.Second, 10*time.Millisecond)
			argsRaw, err := os.ReadFile(filepath.Join(dir, "daemon.args"))
			require.NoError(t, err)
			args := strings.Split(strings.TrimSpace(string(argsRaw)), "\n")
			for i := 0; i < len(tc.wantArgs); i += 2 {
				idx := -1
				for j, arg := range args {
					if arg == tc.wantArgs[i] {
						idx = j
						break
					}
				}
				require.NotEqual(t, -1, idx, "missing flag %s in %v", tc.wantArgs[i], args)
				require.Less(t, idx+1, len(args))
				require.Equal(t, tc.wantArgs[i+1], args[idx+1])
			}
			sockRaw, err := os.ReadFile(filepath.Join(dir, "daemon.sock"))
			require.NoError(t, err)
			bootSock := strings.TrimSpace(string(sockRaw))
			linkTarget, err := os.Readlink(filepath.Join(socketDir, "ublkd.sock"))
			require.NoError(t, err)
			require.Equal(t, filepath.Base(bootSock), linkTarget)
			require.NoError(t, command.Process.Signal(syscall.SIGTERM))
			var exit *exec.ExitError
			require.ErrorAs(t, command.Wait(), &exit)
			require.Equal(t, 143, exit.ExitCode())
			require.NoFileExists(t, bootSock)
		})
	}
}

func TestNodeDaemonPersistentStateAndMigration(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("node launcher requires Linux flock and process signals")
	}
	raw, err := os.ReadFile("node-daemon.sh")
	require.NoError(t, err)

	findFlagValue := func(t *testing.T, args []string, flag string) string {
		t.Helper()
		for i, arg := range args {
			if arg == flag {
				require.Less(t, i+1, len(args), "missing value for %s in %v", flag, args)
				return args[i+1]
			}
		}
		require.Failf(t, "missing flag", "flag %s not found in %v", flag, args)
		return ""
	}

	runOnce := func(t *testing.T, stateRoot string, extraEnv ...string) []string {
		t.Helper()
		dir := t.TempDir()
		socketDir, tools := filepath.Join(dir, "socket"), filepath.Join(dir, "tools")
		require.NoError(t, os.MkdirAll(socketDir, 0700))
		require.NoError(t, os.MkdirAll(tools, 0700))
		script := strings.NewReplacer("/run/fast-sandbox/overlaybd", socketDir, "/opt/fast-sandbox/oci/current/bin", tools).Replace(string(raw))
		launcher := filepath.Join(dir, "launcher.sh")
		require.NoError(t, os.WriteFile(launcher, []byte(script), 0600))

		daemonScript := `#!/bin/sh
echo $$ > "$TEST_NODE_DIR/daemon.pid"
printf '%s\n' "$@" > "$TEST_NODE_DIR/daemon.args"
if [ -S "$TEST_NODE_DIR/socket/ready.sock" ]; then
  mv "$TEST_NODE_DIR/socket/ready.sock" "$2"
fi
exec /bin/sleep 60
`
		for name, contents := range map[string]string{
			"overlaybd-ublkd": daemonScript,
			"fsb-vm":          "#!/bin/sh\necho record > \"$TEST_NODE_DIR/socket/ublkd.sock.qualification.json\"\n",
			"sleep":           "#!/bin/sh\nexec /bin/sleep 0.01\n",
		} {
			require.NoError(t, os.WriteFile(filepath.Join(tools, name), []byte(contents), 0755))
		}
		listener, err := net.Listen("unix", filepath.Join(socketDir, "ready.sock"))
		require.NoError(t, err)
		defer listener.Close()

		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		command := exec.CommandContext(ctx, "sh", launcher)
		command.Env = append(os.Environ(), "TEST_NODE_DIR="+dir, "FAST_SANDBOX_STATE_ROOT="+stateRoot, "PATH="+tools+":"+os.Getenv("PATH"))
		command.Env = append(command.Env, extraEnv...)
		logPath := filepath.Join(dir, "launcher.log")
		log, err := os.Create(logPath)
		require.NoError(t, err)
		defer log.Close()
		command.Stdout, command.Stderr = log, log
		require.NoError(t, command.Start())
		t.Cleanup(func() {
			if command.ProcessState != nil {
				return
			}
			_ = command.Process.Kill()
			if pidRaw, err := os.ReadFile(filepath.Join(dir, "daemon.pid")); err == nil {
				if pid, err := strconv.Atoi(strings.TrimSpace(string(pidRaw))); err == nil {
					_ = syscall.Kill(pid, syscall.SIGKILL)
				}
			}
			_ = command.Wait()
		})

		record := filepath.Join(socketDir, "ublkd.sock.qualification.json")
		require.Eventually(t, func() bool {
			_, err := os.Stat(record)
			return err == nil
		}, 5*time.Second, 10*time.Millisecond)

		argsRaw, err := os.ReadFile(filepath.Join(dir, "daemon.args"))
		require.NoError(t, err)
		args := strings.Split(strings.TrimSpace(string(argsRaw)), "\n")

		require.NoError(t, command.Process.Signal(syscall.SIGTERM))
		var exit *exec.ExitError
		require.ErrorAs(t, command.Wait(), &exit)
		require.Equal(t, 143, exit.ExitCode())
		return args
	}

	t.Run("survives cache wipe across restart", func(t *testing.T) {
		stateRoot := filepath.Join(t.TempDir(), "state")
		wantStateDir := filepath.Join(stateRoot, "overlaybd", "daemon", "state")
		wantInstanceID := filepath.Join(stateRoot, "overlaybd", "daemon", "instance-id")
		cacheDir := filepath.Join(stateRoot, "overlaybd", "cache")

		args1 := runOnce(t, stateRoot, "NODE_NAME=node-a")
		tag1 := findFlagValue(t, args1, "--instance-tag")
		require.NotEmpty(t, tag1)
		require.Equal(t, wantStateDir, findFlagValue(t, args1, "--state-dir"))
		require.FileExists(t, wantInstanceID)
		require.NoFileExists(t, filepath.Join(cacheDir, "daemon", "instance-id"))

		stateRecord := filepath.Join(wantStateDir, "7.json")
		require.NoError(t, os.WriteFile(stateRecord, []byte(`{"dev_id":7}`), 0600))

		// Wiping the block cache between restarts must preserve both instance-id and state-dir.
		require.NoError(t, os.RemoveAll(cacheDir))

		args2 := runOnce(t, stateRoot, "NODE_NAME=node-a")
		require.Equal(t, tag1, findFlagValue(t, args2, "--instance-tag"))
		require.Equal(t, wantStateDir, findFlagValue(t, args2, "--state-dir"))
		gotRecord, err := os.ReadFile(stateRecord)
		require.NoError(t, err)
		require.Equal(t, `{"dev_id":7}`, string(gotRecord))
	})

	t.Run("migrates legacy cache daemon state and instance-id once", func(t *testing.T) {
		stateRoot := filepath.Join(t.TempDir(), "state")
		legacyDaemon := filepath.Join(stateRoot, "overlaybd", "cache", "daemon")
		legacyState := filepath.Join(legacyDaemon, "state")
		legacyID := filepath.Join(legacyDaemon, "instance-id")
		require.NoError(t, os.MkdirAll(legacyState, 0700))
		require.NoError(t, os.WriteFile(legacyID, []byte("node-a:/old/cache:legacy-uuid\n"), 0600))
		require.NoError(t, os.WriteFile(filepath.Join(legacyState, "12.json"), []byte(`{"dev_id":12}`), 0600))

		wantStateDir := filepath.Join(stateRoot, "overlaybd", "daemon", "state")
		wantInstanceID := filepath.Join(stateRoot, "overlaybd", "daemon", "instance-id")

		args1 := runOnce(t, stateRoot, "NODE_NAME=node-a")
		require.Equal(t, "node-a:/old/cache:legacy-uuid", findFlagValue(t, args1, "--instance-tag"))
		require.Equal(t, wantStateDir, findFlagValue(t, args1, "--state-dir"))
		gotID, err := os.ReadFile(wantInstanceID)
		require.NoError(t, err)
		require.Equal(t, "node-a:/old/cache:legacy-uuid\n", string(gotID))
		gotState, err := os.ReadFile(filepath.Join(wantStateDir, "12.json"))
		require.NoError(t, err)
		require.Equal(t, `{"dev_id":12}`, string(gotState))
		require.NoFileExists(t, legacyID)
		require.NoDirExists(t, legacyState)

		// Once migrated, stale files under legacy cache/daemon must not overwrite active state.
		require.NoError(t, os.MkdirAll(legacyState, 0700))
		require.NoError(t, os.WriteFile(legacyID, []byte("stale-tag\n"), 0600))
		require.NoError(t, os.WriteFile(filepath.Join(legacyState, "99.json"), []byte(`{"dev_id":99}`), 0600))

		args2 := runOnce(t, stateRoot, "NODE_NAME=node-a")
		require.Equal(t, "node-a:/old/cache:legacy-uuid", findFlagValue(t, args2, "--instance-tag"))
		require.FileExists(t, filepath.Join(wantStateDir, "12.json"))
		require.NoFileExists(t, filepath.Join(wantStateDir, "99.json"))
	})

	t.Run("migrates legacy state even when OVERLAYBD_INSTANCE_TAG is set", func(t *testing.T) {
		stateRoot := filepath.Join(t.TempDir(), "state")
		legacyState := filepath.Join(stateRoot, "overlaybd", "cache", "daemon", "state")
		require.NoError(t, os.MkdirAll(legacyState, 0700))
		require.NoError(t, os.WriteFile(filepath.Join(legacyState, "3.json"), []byte(`{"dev_id":3}`), 0600))

		wantStateDir := filepath.Join(stateRoot, "overlaybd", "daemon", "state")
		args := runOnce(t, stateRoot, "OVERLAYBD_INSTANCE_TAG=explicit-node-tag")
		require.Equal(t, "explicit-node-tag", findFlagValue(t, args, "--instance-tag"))
		require.Equal(t, wantStateDir, findFlagValue(t, args, "--state-dir"))
		gotState, err := os.ReadFile(filepath.Join(wantStateDir, "3.json"))
		require.NoError(t, err)
		require.Equal(t, `{"dev_id":3}`, string(gotState))
		require.NoDirExists(t, legacyState)
	})
}

func TestNodeToolInstallVerifiesBeforePublishing(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("installer uses GNU mv, as in the runtime image")
	}
	source, target := filepath.Join(t.TempDir(), "bundle"), filepath.Join(t.TempDir(), "tools")
	require.NoError(t, os.MkdirAll(filepath.Join(source, "bin"), 0755))
	payload := []byte("#!/bin/sh\necho first\n")
	install := func() ([]byte, error) { return exec.Command("sh", "install-tools.sh", source, target).CombinedOutput() }
	write := func(data []byte) string {
		require.NoError(t, os.WriteFile(filepath.Join(source, "bin/fsb-vm"), data, 0755))
		sums := []byte(fmt.Sprintf("%x  bin/fsb-vm\n", sha256.Sum256(data)))
		require.NoError(t, os.WriteFile(filepath.Join(source, "SHA256SUMS"), sums, 0644))
		revision := fmt.Sprintf("%x", sha256.Sum256(sums))
		require.NoError(t, os.WriteFile(filepath.Join(source, "REVISION"), []byte(revision+"\n"), 0644))
		return revision
	}
	first := write(payload)
	output, err := install()
	require.NoError(t, err, string(output))
	current, err := os.Readlink(filepath.Join(target, "current"))
	require.NoError(t, err)
	require.Equal(t, "releases/"+first, current)
	require.NoError(t, os.WriteFile(filepath.Join(source, "bin/fsb-vm"), []byte("corrupt"), 0755))
	_, err = install()
	require.Error(t, err)
	current, err = os.Readlink(filepath.Join(target, "current"))
	require.NoError(t, err)
	require.Equal(t, "releases/"+first, current)
	second := write([]byte("#!/bin/sh\necho second\n"))
	output, err = install()
	require.NoError(t, err, string(output))
	current, err = os.Readlink(filepath.Join(target, "current"))
	require.NoError(t, err)
	require.Equal(t, "releases/"+second, current)
	retained, err := os.ReadFile(filepath.Join(target, "releases", first, "bin/fsb-vm"))
	require.NoError(t, err)
	require.Equal(t, payload, retained)
}

func TestNodeDaemonCacheRefillSize(t *testing.T) {
	raw, err := os.ReadFile("node-daemon.sh")
	require.NoError(t, err)

	for _, tc := range []struct {
		name       string
		env        []string
		wantRefill uint32
		wantErr    string
	}{
		{
			name:       "defaults to 1 MiB",
			wantRefill: 1048576,
		},
		{
			name:       "empty env defaults to 1 MiB",
			env:        []string{"OVERLAYBD_CACHE_REFILL_SIZE="},
			wantRefill: 1048576,
		},
		{
			name:       "custom override 256 KiB",
			env:        []string{"OVERLAYBD_CACHE_REFILL_SIZE=262144"},
			wantRefill: 262144,
		},
		{
			name:       "minimum valid 4 KiB",
			env:        []string{"OVERLAYBD_CACHE_REFILL_SIZE=4096"},
			wantRefill: 4096,
		},
		{
			name:       "maximum valid 64 MiB",
			env:        []string{"OVERLAYBD_CACHE_REFILL_SIZE=67108864"},
			wantRefill: 67108864,
		},
		{
			name:    "non power of two rejected",
			env:     []string{"OVERLAYBD_CACHE_REFILL_SIZE=300000"},
			wantErr: "OVERLAYBD_CACHE_REFILL_SIZE must be a power of two between 4096 and 67108864",
		},
		{
			name:    "below minimum rejected",
			env:     []string{"OVERLAYBD_CACHE_REFILL_SIZE=2048"},
			wantErr: "OVERLAYBD_CACHE_REFILL_SIZE must be a power of two between 4096 and 67108864",
		},
		{
			name:    "above maximum rejected",
			env:     []string{"OVERLAYBD_CACHE_REFILL_SIZE=134217728"},
			wantErr: "OVERLAYBD_CACHE_REFILL_SIZE must be a power of two between 4096 and 67108864",
		},
		{
			name:    "zero rejected",
			env:     []string{"OVERLAYBD_CACHE_REFILL_SIZE=0"},
			wantErr: "OVERLAYBD_CACHE_REFILL_SIZE must be a power of two between 4096 and 67108864",
		},
		{
			name:    "leading zero rejected",
			env:     []string{"OVERLAYBD_CACHE_REFILL_SIZE=01048576"},
			wantErr: "OVERLAYBD_CACHE_REFILL_SIZE must be a power of two between 4096 and 67108864",
		},
		{
			name:    "non numeric rejected",
			env:     []string{"OVERLAYBD_CACHE_REFILL_SIZE=1Mi"},
			wantErr: "OVERLAYBD_CACHE_REFILL_SIZE must be a power of two between 4096 and 67108864",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			// Keep Unix socket path below the 104-byte sun_path limit on Darwin.
			socketDir, err := os.MkdirTemp("/tmp", "fsb-oci-*")
			require.NoError(t, err)
			t.Cleanup(func() { _ = os.RemoveAll(socketDir) })
			require.NoError(t, os.Chmod(socketDir, 0700))
			tools := filepath.Join(dir, "tools")
			require.NoError(t, os.MkdirAll(tools, 0700))
			script := strings.NewReplacer("/run/fast-sandbox/overlaybd", socketDir, "/opt/fast-sandbox/oci/current/bin", tools).Replace(string(raw))
			launcher := filepath.Join(dir, "launcher.sh")
			require.NoError(t, os.WriteFile(launcher, []byte(script), 0600))

			shims := map[string]string{
				"overlaybd-ublkd": `#!/bin/sh
echo $$ > "$TEST_NODE_DIR/daemon.pid"
if [ -S "$TEST_SOCKET_DIR/ready.sock" ]; then
  mv "$TEST_SOCKET_DIR/ready.sock" "$2"
fi
exec /bin/sleep 60
`,
				"fsb-vm": "#!/bin/sh\necho record > \"$TEST_SOCKET_DIR/ublkd.sock.qualification.json\"\n",
				"sleep":  "#!/bin/sh\nexec /bin/sleep 0.01\n",
			}
			if runtime.GOOS != "linux" {
				shims["flock"] = "#!/bin/sh\nexit 0\n"
			}
			for name, contents := range shims {
				require.NoError(t, os.WriteFile(filepath.Join(tools, name), []byte(contents), 0755))
			}

			if tc.wantErr == "" {
				listener, err := net.Listen("unix", filepath.Join(socketDir, "ready.sock"))
				require.NoError(t, err)
				defer listener.Close()
			}

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			command := exec.CommandContext(ctx, "sh", launcher)
			env := append(os.Environ(), "TEST_NODE_DIR="+dir, "TEST_SOCKET_DIR="+socketDir, "FAST_SANDBOX_STATE_ROOT="+filepath.Join(dir, "state"), "PATH="+tools+":"+os.Getenv("PATH"))
			command.Env = append(env, tc.env...)

			if tc.wantErr != "" {
				out, err := command.CombinedOutput()
				require.Error(t, err)
				require.Contains(t, string(out), tc.wantErr)
				require.NoFileExists(t, filepath.Join(socketDir, "service.json"))
				require.NoFileExists(t, filepath.Join(dir, "daemon.pid"))
				return
			}

			logPath := filepath.Join(dir, "launcher.log")
			log, err := os.Create(logPath)
			require.NoError(t, err)
			defer log.Close()
			command.Stdout, command.Stderr = log, log
			require.NoError(t, command.Start())
			t.Cleanup(func() {
				if command.ProcessState != nil {
					return
				}
				_ = command.Process.Kill()
				if pidRaw, err := os.ReadFile(filepath.Join(dir, "daemon.pid")); err == nil {
					if pid, err := strconv.Atoi(strings.TrimSpace(string(pidRaw))); err == nil {
						_ = syscall.Kill(pid, syscall.SIGKILL)
					}
				}
				_ = command.Wait()
			})

			record := filepath.Join(socketDir, "ublkd.sock.qualification.json")
			require.Eventually(t, func() bool {
				_, err := os.Stat(record)
				return err == nil
			}, 5*time.Second, 10*time.Millisecond)

			serviceRaw, err := os.ReadFile(filepath.Join(socketDir, "service.json"))
			require.NoError(t, err)
			var cfg struct {
				CacheConfig struct {
					RefillSize uint32 `json:"refillSize"`
				} `json:"cacheConfig"`
			}
			require.NoError(t, json.Unmarshal(serviceRaw, &cfg))
			require.Equal(t, tc.wantRefill, cfg.CacheConfig.RefillSize)

			require.NoError(t, command.Process.Signal(syscall.SIGTERM))
			var exit *exec.ExitError
			require.ErrorAs(t, command.Wait(), &exit)
			require.Equal(t, 143, exit.ExitCode())
		})
	}
}

func TestOverlayBDConfigDefaultRefillSize(t *testing.T) {
	raw, err := os.ReadFile("overlaybd.json")
	require.NoError(t, err)
	var cfg struct {
		CacheConfig struct {
			RefillSize uint32 `json:"refillSize"`
		} `json:"cacheConfig"`
	}
	require.NoError(t, json.Unmarshal(raw, &cfg))
	require.Equal(t, uint32(1048576), cfg.CacheConfig.RefillSize)
}

func TestNodeDaemonLogConfig(t *testing.T) {
	raw, err := os.ReadFile("node-daemon.sh")
	require.NoError(t, err)

	for _, tc := range []struct {
		name          string
		customLogFile bool
		env           []string
		wantPath      string
		wantLevel     uint32
		wantSizeMB    uint32
		wantRotateNum int
		wantErr       string
	}{
		{
			name:          "defaults to stdout with stock rotation limits",
			wantPath:      "/dev/stdout",
			wantLevel:     1,
			wantSizeMB:    10,
			wantRotateNum: 3,
		},
		{
			name:          "empty env vars fall back to defaults",
			env:           []string{"OVERLAYBD_LOG_PATH=", "OVERLAYBD_LOG_LEVEL=", "OVERLAYBD_LOG_SIZE_MB=", "OVERLAYBD_LOG_ROTATE_NUM="},
			wantPath:      "/dev/stdout",
			wantLevel:     1,
			wantSizeMB:    10,
			wantRotateNum: 3,
		},
		{
			name:          "stderr override",
			env:           []string{"OVERLAYBD_LOG_PATH=/dev/stderr", "OVERLAYBD_LOG_LEVEL=2"},
			wantPath:      "/dev/stderr",
			wantLevel:     2,
			wantSizeMB:    10,
			wantRotateNum: 3,
		},
		{
			name:          "custom file path creates parent directory and sets rotation",
			customLogFile: true,
			env:           []string{"OVERLAYBD_LOG_LEVEL=0", "OVERLAYBD_LOG_SIZE_MB=100", "OVERLAYBD_LOG_ROTATE_NUM=10"},
			wantLevel:     0,
			wantSizeMB:    100,
			wantRotateNum: 10,
		},
		{
			name:    "relative log path rejected",
			env:     []string{"OVERLAYBD_LOG_PATH=logs/ublkd.log"},
			wantErr: "OVERLAYBD_LOG_PATH must be an absolute file path",
		},
		{
			name:    "trailing slash directory path rejected",
			env:     []string{"OVERLAYBD_LOG_PATH=/var/log/fast-sandbox/"},
			wantErr: "OVERLAYBD_LOG_PATH must be a clean absolute file path",
		},
		{
			name:    "parent traversal segment rejected",
			env:     []string{"OVERLAYBD_LOG_PATH=/var/log/../etc/ublkd.log"},
			wantErr: "OVERLAYBD_LOG_PATH must be a clean absolute file path",
		},
		{
			name:    "trailing parent traversal rejected",
			env:     []string{"OVERLAYBD_LOG_PATH=/var/log/.."},
			wantErr: "OVERLAYBD_LOG_PATH must be a clean absolute file path",
		},
		{
			name:    "json quote injection rejected",
			env:     []string{`OVERLAYBD_LOG_PATH=/tmp/a"b.log`},
			wantErr: "OVERLAYBD_LOG_PATH must be a clean absolute file path",
		},
		{
			name:    "whitespace in path rejected",
			env:     []string{"OVERLAYBD_LOG_PATH=/tmp/ublkd log.txt"},
			wantErr: "OVERLAYBD_LOG_PATH must be a clean absolute file path",
		},
		{
			name:    "out of range log level rejected",
			env:     []string{"OVERLAYBD_LOG_LEVEL=6"},
			wantErr: "OVERLAYBD_LOG_LEVEL must be an integer between 0 and 5",
		},
		{
			name:    "leading zero log level rejected",
			env:     []string{"OVERLAYBD_LOG_LEVEL=01"},
			wantErr: "OVERLAYBD_LOG_LEVEL must be an integer between 0 and 5",
		},
		{
			name:    "zero log size rejected",
			env:     []string{"OVERLAYBD_LOG_SIZE_MB=0"},
			wantErr: "OVERLAYBD_LOG_SIZE_MB must be an integer between 1 and 2047",
		},
		{
			name:    "overflow log size rejected",
			env:     []string{"OVERLAYBD_LOG_SIZE_MB=2048"},
			wantErr: "OVERLAYBD_LOG_SIZE_MB must be an integer between 1 and 2047",
		},
		{
			name:    "leading zero log size rejected",
			env:     []string{"OVERLAYBD_LOG_SIZE_MB=010"},
			wantErr: "OVERLAYBD_LOG_SIZE_MB must be an integer between 1 and 2047",
		},
		{
			name:    "zero rotate num rejected",
			env:     []string{"OVERLAYBD_LOG_ROTATE_NUM=0"},
			wantErr: "OVERLAYBD_LOG_ROTATE_NUM must be an integer between 1 and 100",
		},
		{
			name:    "above max rotate num rejected",
			env:     []string{"OVERLAYBD_LOG_ROTATE_NUM=101"},
			wantErr: "OVERLAYBD_LOG_ROTATE_NUM must be an integer between 1 and 100",
		},
		{
			name:    "non numeric rotate num rejected",
			env:     []string{"OVERLAYBD_LOG_ROTATE_NUM=three"},
			wantErr: "OVERLAYBD_LOG_ROTATE_NUM must be an integer between 1 and 100",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			socketDir, err := os.MkdirTemp("/tmp", "fsb-oci-*")
			require.NoError(t, err)
			t.Cleanup(func() { _ = os.RemoveAll(socketDir) })
			require.NoError(t, os.Chmod(socketDir, 0700))
			tools := filepath.Join(dir, "tools")
			require.NoError(t, os.MkdirAll(tools, 0700))
			script := strings.NewReplacer("/run/fast-sandbox/overlaybd", socketDir, "/opt/fast-sandbox/oci/current/bin", tools).Replace(string(raw))
			launcher := filepath.Join(dir, "launcher.sh")
			require.NoError(t, os.WriteFile(launcher, []byte(script), 0600))

			shims := map[string]string{
				"overlaybd-ublkd": `#!/bin/sh
echo $$ > "$TEST_NODE_DIR/daemon.pid"
if [ -S "$TEST_SOCKET_DIR/ready.sock" ]; then
  mv "$TEST_SOCKET_DIR/ready.sock" "$2"
fi
exec /bin/sleep 60
`,
				"fsb-vm": "#!/bin/sh\necho record > \"$TEST_SOCKET_DIR/ublkd.sock.qualification.json\"\n",
				"sleep":  "#!/bin/sh\nexec /bin/sleep 0.01\n",
			}
			if runtime.GOOS != "linux" {
				shims["flock"] = "#!/bin/sh\nexit 0\n"
			}
			for name, contents := range shims {
				require.NoError(t, os.WriteFile(filepath.Join(tools, name), []byte(contents), 0755))
			}

			if tc.wantErr == "" {
				listener, err := net.Listen("unix", filepath.Join(socketDir, "ready.sock"))
				require.NoError(t, err)
				defer listener.Close()
			}

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			command := exec.CommandContext(ctx, "sh", launcher)
			env := append(os.Environ(), "TEST_NODE_DIR="+dir, "TEST_SOCKET_DIR="+socketDir, "FAST_SANDBOX_STATE_ROOT="+filepath.Join(dir, "state"), "PATH="+tools+":"+os.Getenv("PATH"))
			wantPath := tc.wantPath
			if tc.customLogFile {
				wantPath = filepath.Join(dir, "nested", "logs", "overlaybd-ublkd.log")
				env = append(env, "OVERLAYBD_LOG_PATH="+wantPath)
			}
			command.Env = append(env, tc.env...)

			if tc.wantErr != "" {
				out, err := command.CombinedOutput()
				require.Error(t, err)
				require.Contains(t, string(out), tc.wantErr)
				require.NoFileExists(t, filepath.Join(socketDir, "service.json"))
				require.NoFileExists(t, filepath.Join(dir, "daemon.pid"))
				return
			}

			logPath := filepath.Join(dir, "launcher.log")
			log, err := os.Create(logPath)
			require.NoError(t, err)
			defer log.Close()
			command.Stdout, command.Stderr = log, log
			require.NoError(t, command.Start())
			t.Cleanup(func() {
				if command.ProcessState != nil {
					return
				}
				_ = command.Process.Kill()
				if pidRaw, err := os.ReadFile(filepath.Join(dir, "daemon.pid")); err == nil {
					if pid, err := strconv.Atoi(strings.TrimSpace(string(pidRaw))); err == nil {
						_ = syscall.Kill(pid, syscall.SIGKILL)
					}
				}
				_ = command.Wait()
			})

			record := filepath.Join(socketDir, "ublkd.sock.qualification.json")
			require.Eventually(t, func() bool {
				_, err := os.Stat(record)
				return err == nil
			}, 5*time.Second, 10*time.Millisecond)

			if tc.customLogFile {
				require.DirExists(t, filepath.Dir(wantPath))
			}

			serviceRaw, err := os.ReadFile(filepath.Join(socketDir, "service.json"))
			require.NoError(t, err)
			var cfg struct {
				LogConfig struct {
					LogLevel     uint32 `json:"logLevel"`
					LogPath      string `json:"logPath"`
					LogSizeMB    uint32 `json:"logSizeMB"`
					LogRotateNum int    `json:"logRotateNum"`
				} `json:"logConfig"`
			}
			require.NoError(t, json.Unmarshal(serviceRaw, &cfg))
			require.Equal(t, wantPath, cfg.LogConfig.LogPath)
			require.Equal(t, tc.wantLevel, cfg.LogConfig.LogLevel)
			require.Equal(t, tc.wantSizeMB, cfg.LogConfig.LogSizeMB)
			require.Equal(t, tc.wantRotateNum, cfg.LogConfig.LogRotateNum)

			require.NoError(t, command.Process.Signal(syscall.SIGTERM))
			var exit *exec.ExitError
			require.ErrorAs(t, command.Wait(), &exit)
			require.Equal(t, 143, exit.ExitCode())
		})
	}
}

func TestNodeDaemonCacheSizeAndPoolValidation(t *testing.T) {
	raw, err := os.ReadFile("node-daemon.sh")
	require.NoError(t, err)

	for _, tc := range []struct {
		name        string
		env         []string
		wantCacheGB uint32
		wantArgs    []string
		wantErr     string
	}{
		{
			name:        "defaults cache to 16 GiB and disabled warm pool",
			wantCacheGB: 16,
			wantArgs:    []string{"--pool-low", "0", "--pool-high", "0", "--pool-size-gb", "0"},
		},
		{
			name:        "valid custom cache size and warm pool",
			env:         []string{"OVERLAYBD_CACHE_SIZE_GB=32", "OVERLAYBD_POOL_LOW=2", "OVERLAYBD_POOL_HIGH=4", "OVERLAYBD_POOL_SIZE_GB=10"},
			wantCacheGB: 32,
			wantArgs:    []string{"--pool-low", "2", "--pool-high", "4", "--pool-size-gb", "10"},
		},
		{
			name:        "pool-low 0 with pool-high > 0 and positive pool-size-gb",
			env:         []string{"OVERLAYBD_POOL_LOW=0", "OVERLAYBD_POOL_HIGH=4", "OVERLAYBD_POOL_SIZE_GB=8"},
			wantCacheGB: 16,
			wantArgs:    []string{"--pool-low", "0", "--pool-high", "4", "--pool-size-gb", "8"},
		},
		{
			name:    "zero cache size rejected",
			env:     []string{"OVERLAYBD_CACHE_SIZE_GB=0"},
			wantErr: "OVERLAYBD_CACHE_SIZE_GB must be a positive integer",
		},
		{
			name:    "negative cache size rejected",
			env:     []string{"OVERLAYBD_CACHE_SIZE_GB=-4"},
			wantErr: "OVERLAYBD_CACHE_SIZE_GB must be a positive integer",
		},
		{
			name:    "leading zero cache size rejected",
			env:     []string{"OVERLAYBD_CACHE_SIZE_GB=016"},
			wantErr: "OVERLAYBD_CACHE_SIZE_GB must be a positive integer",
		},
		{
			name:    "non-numeric cache size rejected",
			env:     []string{"OVERLAYBD_CACHE_SIZE_GB=16Gi"},
			wantErr: "OVERLAYBD_CACHE_SIZE_GB must be a positive integer",
		},
		{
			name:    "pool-high below pool-low rejected",
			env:     []string{"OVERLAYBD_POOL_LOW=4", "OVERLAYBD_POOL_HIGH=2", "OVERLAYBD_POOL_SIZE_GB=10"},
			wantErr: "OVERLAYBD_POOL_HIGH must be greater than or equal to OVERLAYBD_POOL_LOW",
		},
		{
			name:    "pool-high > 0 with zero pool-size-gb rejected even when pool-low is 0",
			env:     []string{"OVERLAYBD_POOL_LOW=0", "OVERLAYBD_POOL_HIGH=2", "OVERLAYBD_POOL_SIZE_GB=0"},
			wantErr: "OVERLAYBD_POOL_SIZE_GB must be greater than 0 when pool-high > 0",
		},
		{
			name:    "pool-low > 0 with omitted pool-size-gb rejected",
			env:     []string{"OVERLAYBD_POOL_LOW=2"},
			wantErr: "OVERLAYBD_POOL_SIZE_GB must be greater than 0 when pool-high > 0",
		},
		{
			name:    "negative pool value rejected",
			env:     []string{"OVERLAYBD_POOL_LOW=-1"},
			wantErr: "pool values must be non-negative integers",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			socketDir, err := os.MkdirTemp("/tmp", "fsb-oci-*")
			require.NoError(t, err)
			t.Cleanup(func() { _ = os.RemoveAll(socketDir) })
			require.NoError(t, os.Chmod(socketDir, 0700))
			tools := filepath.Join(dir, "tools")
			require.NoError(t, os.MkdirAll(tools, 0700))
			script := strings.NewReplacer("/run/fast-sandbox/overlaybd", socketDir, "/opt/fast-sandbox/oci/current/bin", tools).Replace(string(raw))
			launcher := filepath.Join(dir, "launcher.sh")
			require.NoError(t, os.WriteFile(launcher, []byte(script), 0600))

			shims := map[string]string{
				"overlaybd-ublkd": `#!/bin/sh
echo $$ > "$TEST_NODE_DIR/daemon.pid"
printf '%s\n' "$@" > "$TEST_NODE_DIR/daemon.args"
if [ -S "$TEST_SOCKET_DIR/ready.sock" ]; then
  mv "$TEST_SOCKET_DIR/ready.sock" "$2"
fi
exec /bin/sleep 60
`,
				"fsb-vm": "#!/bin/sh\necho record > \"$TEST_SOCKET_DIR/ublkd.sock.qualification.json\"\n",
				"sleep":  "#!/bin/sh\nexec /bin/sleep 0.01\n",
			}
			if runtime.GOOS != "linux" {
				shims["flock"] = "#!/bin/sh\nexit 0\n"
			}
			for name, contents := range shims {
				require.NoError(t, os.WriteFile(filepath.Join(tools, name), []byte(contents), 0755))
			}

			if tc.wantErr == "" {
				listener, err := net.Listen("unix", filepath.Join(socketDir, "ready.sock"))
				require.NoError(t, err)
				defer listener.Close()
			}

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			command := exec.CommandContext(ctx, "sh", launcher)
			env := append(os.Environ(), "TEST_NODE_DIR="+dir, "TEST_SOCKET_DIR="+socketDir, "FAST_SANDBOX_STATE_ROOT="+filepath.Join(dir, "state"), "PATH="+tools+":"+os.Getenv("PATH"))
			command.Env = append(env, tc.env...)

			if tc.wantErr != "" {
				out, err := command.CombinedOutput()
				require.Error(t, err)
				require.Contains(t, string(out), tc.wantErr)
				require.NoFileExists(t, filepath.Join(dir, "daemon.pid"))
				return
			}

			logPath := filepath.Join(dir, "launcher.log")
			log, err := os.Create(logPath)
			require.NoError(t, err)
			defer log.Close()
			command.Stdout, command.Stderr = log, log
			require.NoError(t, command.Start())
			t.Cleanup(func() {
				if command.ProcessState != nil {
					return
				}
				_ = command.Process.Kill()
				if pidRaw, err := os.ReadFile(filepath.Join(dir, "daemon.pid")); err == nil {
					if pid, err := strconv.Atoi(strings.TrimSpace(string(pidRaw))); err == nil {
						_ = syscall.Kill(pid, syscall.SIGKILL)
					}
				}
				_ = command.Wait()
			})

			record := filepath.Join(socketDir, "ublkd.sock.qualification.json")
			require.Eventually(t, func() bool {
				_, err := os.Stat(record)
				return err == nil
			}, 5*time.Second, 10*time.Millisecond)

			serviceRaw, err := os.ReadFile(filepath.Join(socketDir, "service.json"))
			require.NoError(t, err)
			var cfg struct {
				CacheConfig struct {
					CacheSizeGB uint32 `json:"cacheSizeGB"`
				} `json:"cacheConfig"`
			}
			require.NoError(t, json.Unmarshal(serviceRaw, &cfg))
			require.Equal(t, tc.wantCacheGB, cfg.CacheConfig.CacheSizeGB)

			argsRaw, err := os.ReadFile(filepath.Join(dir, "daemon.args"))
			require.NoError(t, err)
			args := strings.Split(strings.TrimSpace(string(argsRaw)), "\n")
			for i := 0; i < len(tc.wantArgs); i += 2 {
				idx := -1
				for j, arg := range args {
					if arg == tc.wantArgs[i] {
						idx = j
						break
					}
				}
				require.NotEqual(t, -1, idx, "missing flag %s in %v", tc.wantArgs[i], args)
				require.Less(t, idx+1, len(args))
				require.Equal(t, tc.wantArgs[i+1], args[idx+1])
			}

			require.NoError(t, command.Process.Signal(syscall.SIGTERM))
			var exit *exec.ExitError
			require.ErrorAs(t, command.Wait(), &exit)
			require.Equal(t, 143, exit.ExitCode())
		})
	}
}
