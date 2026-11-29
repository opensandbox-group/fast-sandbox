package network

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestExecRunnerCancellationDoesNotWaitForGrandchildren pins the reset-timeout
// behaviour: a shell that leaves a child holding the output pipe must not keep
// RunInput blocked after the context is canceled. Killing only the direct child
// leaves CombinedOutput waiting for that grandchild, which is how a 2s reset
// timeout became a multi-second stall on a busy node.
func TestExecRunnerCancellationDoesNotWaitForGrandchildren(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	started := time.Now()
	_, err := (ExecRunner{}).RunInput(ctx, nil, "sh", "-c", "sleep 10 & wait")
	elapsed := time.Since(started)

	require.Error(t, err)
	// Without the process-group kill this waits for `sleep 10` (or for
	// execWaitDelay, if only the delay is set), so 1.5s separates the two.
	require.Less(t, elapsed, 1500*time.Millisecond,
		"RunInput waited for a grandchild that inherited the output pipe: %s", elapsed)
}

// TestExecRunnerCancellationReapsGrandchildren checks the stronger property
// directly: the descendant of the killed shell is gone, not merely detached
// from its pipe.
func TestExecRunnerCancellationReapsGrandchildren(t *testing.T) {
	dir := t.TempDir()
	pidFile := filepath.Join(dir, "pid")

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(300 * time.Millisecond)
		cancel()
	}()

	_, err := (ExecRunner{}).RunInput(ctx, nil, "sh", "-c", "sleep 10 & echo $! > "+pidFile+"; wait")
	require.Error(t, err)

	recorded, readErr := os.ReadFile(pidFile)
	require.NoError(t, readErr, "the grandchild pid was not recorded")
	pid, convErr := strconv.Atoi(strings.TrimSpace(string(recorded)))
	require.NoError(t, convErr)

	// The kill is asynchronous with respect to RunInput returning; give the
	// signal a moment before asserting the process is gone.
	require.Eventually(t, func() bool {
		return syscall.Kill(pid, 0) == syscall.ESRCH
	}, 2*time.Second, 50*time.Millisecond, "grandchild %d survived the cancellation", pid)
}

// TestExecRunnerSuccessKeepsOutputAndExitStatus makes sure the process-group
// handling does not perturb the normal path: merged output, stdin, and exit
// status still behave as before.
func TestExecRunnerSuccessKeepsOutputAndExitStatus(t *testing.T) {
	output, err := (ExecRunner{}).RunInput(context.Background(), []byte("transaction\n"), "sh", "-c", "cat; echo done")
	require.NoError(t, err)
	require.Equal(t, "transaction\ndone\n", string(output))

	_, err = (ExecRunner{}).RunInput(context.Background(), nil, "sh", "-c", "echo boom >&2; exit 3")
	require.Error(t, err)
	require.Contains(t, err.Error(), "boom")
	require.Contains(t, err.Error(), "exit status 3")
}
