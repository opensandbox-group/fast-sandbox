package firecracker

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/firecrackervmm"
)

func TestPinBootKernelCachesByFileIdentityAndIsolatesMutation(t *testing.T) {
	stateRoot := t.TempDir()
	source := filepath.Join(t.TempDir(), "vmlinux-6.1")
	require.NoError(t, os.WriteFile(source, []byte("kernel-v1"), 0o600))

	var mu sync.RWMutex
	var cache map[string]cachedKernel
	target1 := filepath.Join(stateRoot, "boot-1")
	sum1, err := pinBootKernelCached(&mu, &cache, stateRoot, source, target1)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("%x", sha256.Sum256([]byte("kernel-v1"))), sum1)

	target2 := filepath.Join(stateRoot, "boot-2")
	sum2, err := pinBootKernelCached(&mu, &cache, stateRoot, source, target2)
	require.NoError(t, err)
	require.Equal(t, sum1, sum2)

	info1, err := os.Stat(target1)
	require.NoError(t, err)
	info2, err := os.Stat(target2)
	require.NoError(t, err)
	require.True(t, os.SameFile(info1, info2), "warm hits must hard-link the cached immutable inode")

	// Existing target must not be overwritten.
	_, err = pinBootKernelCached(&mu, &cache, stateRoot, source, target1)
	require.ErrorIs(t, err, os.ErrExist)

	// In-place source mutation must not alter previously pinned targets, and the
	// next boot must detect the updated file identity and re-pin.
	require.NoError(t, os.WriteFile(source, []byte("kernel-v2-updated"), 0o600))
	raw1, err := os.ReadFile(target1)
	require.NoError(t, err)
	require.Equal(t, "kernel-v1", string(raw1))

	target3 := filepath.Join(stateRoot, "boot-3")
	sum3, err := pinBootKernelCached(&mu, &cache, stateRoot, source, target3)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprintf("%x", sha256.Sum256([]byte("kernel-v2-updated"))), sum3)
	raw3, err := os.ReadFile(target3)
	require.NoError(t, err)
	require.Equal(t, "kernel-v2-updated", string(raw3))
}

func TestPinBootKernelReplacesCorruptExistingDigestCacheEntry(t *testing.T) {
	stateRoot := t.TempDir()
	source := filepath.Join(t.TempDir(), "vmlinux-6.1")
	goodBytes := []byte("verified-kernel-v1")
	require.NoError(t, os.WriteFile(source, goodBytes, 0o600))
	wantSum := fmt.Sprintf("%x", sha256.Sum256(goodBytes))

	// Prepopulate the digest-named cache path with corrupt contents to simulate
	// disk corruption present across a Fastlet restart.
	cacheDir := filepath.Join(stateRoot, pinnedKernelsDir)
	require.NoError(t, os.MkdirAll(cacheDir, 0o750))
	cachedPath := filepath.Join(cacheDir, wantSum)
	require.NoError(t, os.WriteFile(cachedPath, []byte("corrupt-kernel-bytes"), 0o444))

	var mu sync.RWMutex
	var cache map[string]cachedKernel
	target := filepath.Join(stateRoot, "boot-after-restart")
	gotSum, err := pinBootKernelCached(&mu, &cache, stateRoot, source, target)
	require.NoError(t, err)
	require.Equal(t, wantSum, gotSum)

	bootedBytes, err := os.ReadFile(target)
	require.NoError(t, err)
	require.Equal(t, goodBytes, bootedBytes, "VMM must boot verified kernel bytes, never corrupt cached bytes")

	healedCache, err := os.ReadFile(cachedPath)
	require.NoError(t, err)
	require.Equal(t, goodBytes, healedCache, "corrupt cache entry must be atomically replaced with verified bytes")

	// A subsequent restart finding a valid cached file reuses its existing inode.
	healedInfo, err := os.Stat(cachedPath)
	require.NoError(t, err)
	var mu2 sync.RWMutex
	var cache2 map[string]cachedKernel
	target2 := filepath.Join(stateRoot, "boot-second-restart")
	gotSum2, err := pinBootKernelCached(&mu2, &cache2, stateRoot, source, target2)
	require.NoError(t, err)
	require.Equal(t, wantSum, gotSum2)
	target2Info, err := os.Stat(target2)
	require.NoError(t, err)
	require.True(t, os.SameFile(healedInfo, target2Info), "valid pre-existing cache entry should be reused without replacement")
}

func TestBootCompatibilityReusesSelectedVMMVersionWithoutExec(t *testing.T) {
	store := NewArtifactStore(ArtifactStoreConfig{})
	selected := &firecrackervmm.Selection{
		Version:    "1.17.0",
		BinaryPath: "/nonexistent/must-not-exec/firecracker",
	}
	compat := store.bootCompatibility(selected)
	require.Equal(t, artifacts.HostCPUArch(), compat.CPUArch)
	require.Equal(t, artifacts.CPUTemplateNone, compat.CPUTemplate)
	require.Equal(t, "1.17.0", compat.FirecrackerVersion)
	require.Equal(t, artifacts.HostKernelRelease(), compat.HostKernel)
}

func TestWaitForAPISocketDetectsFastSocketWithinBackoff(t *testing.T) {
	socketPath := testAgentSocketPath(t)
	ready := make(chan error, 1)
	started := time.Now()
	go func() {
		ready <- waitForAPISocket(t.Context(), socketPath, time.Second)
	}()
	time.Sleep(3 * time.Millisecond)
	listener, err := net.Listen("unix", socketPath)
	require.NoError(t, err)
	defer listener.Close()
	require.NoError(t, <-ready)
	require.Less(t, time.Since(started), 18*time.Millisecond, "initial 2ms backoff should detect socket faster than old 20ms poll")
}

func TestWaitForAPISocketRequiresListener(t *testing.T) {
	socketPath := testAgentSocketPath(t)
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketPath, Net: "unix"})
	require.NoError(t, err)
	listener.SetUnlinkOnClose(false)
	require.NoError(t, listener.Close())
	require.FileExists(t, socketPath)

	err = waitForAPISocket(t.Context(), socketPath, 10*time.Millisecond)
	require.ErrorContains(t, err, "not ready within")

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, waitForAPISocket(ctx, socketPath, time.Second), context.Canceled)
}
