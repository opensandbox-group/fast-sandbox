package podcgroup

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestRuntimeManagerReadLeafStatsAndReclaim(t *testing.T) {
	root := t.TempDir()
	podRelative := filepath.Join("kubepods", "burstable", "pod"+testPodUID)
	podPath := filepath.Join(root, podRelative)
	aggregatePath := filepath.Join(podPath, "fast-sandbox")
	require.NoError(t, os.MkdirAll(aggregatePath, 0o755))
	prepareFakeV2Controls(t, root)
	prepareFakeV2Controls(t, podPath)
	prepareFakeV2Controls(t, aggregatePath)

	manager, err := NewRuntimeManager(root, testPodUID, RuntimeBudget{
		CPU: resource.MustParse("2"), Memory: resource.MustParse("2Gi"),
	})
	require.NoError(t, err)
	require.NoError(t, manager.Prepare())

	leaf, err := manager.EnsureSandbox("sandbox-reclaim", SandboxLimits{
		CPU: resource.MustParse("2"), CPURequest: resource.MustParse("500m"), PIDs: 128,
	})
	require.NoError(t, err)

	gotPath, err := manager.SandboxFilesystemPath("sandbox-reclaim")
	require.NoError(t, err)
	require.Equal(t, leaf, gotPath)

	require.NoError(t, os.WriteFile(filepath.Join(leaf, "cpu.stat"), []byte("usage_usec 123456\nuser_usec 100000\n"), 0o600))
	usec, err := manager.ReadSandboxCPUUsageUsec("sandbox-reclaim")
	require.NoError(t, err)
	require.Equal(t, uint64(123456), usec)

	require.NoError(t, os.WriteFile(filepath.Join(leaf, "memory.current"), []byte("536870912\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(leaf, "memory.stat"), []byte("anon 268435456\nfile 201326592\nfile_mapped 134217728\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(leaf, "memory.events"), []byte("low 0\noom_kill 2\n"), 0o600))
	memStat, err := manager.ReadSandboxMemoryStat("sandbox-reclaim")
	require.NoError(t, err)
	require.Equal(t, SandboxMemoryStat{
		CurrentBytes:    536870912,
		AnonBytes:       268435456,
		FileMappedBytes: 134217728,
		OOMKills:        2,
	}, memStat)

	// Missing memory.reclaim file maps to ErrMemoryReclaimUnsupported without creating the file.
	err = manager.ReclaimSandboxMemory("sandbox-reclaim", 64<<20)
	require.ErrorIs(t, err, ErrMemoryReclaimUnsupported)
	_, statErr := os.Stat(filepath.Join(leaf, "memory.reclaim"))
	require.ErrorIs(t, statErr, os.ErrNotExist)

	// Existing memory.reclaim accepts bounded byte writes.
	require.NoError(t, os.WriteFile(filepath.Join(leaf, "memory.reclaim"), nil, 0o600))
	require.NoError(t, manager.ReclaimSandboxMemory("sandbox-reclaim", 64<<20))
	requireControl(t, leaf, "memory.reclaim", "67108864")

	// Zero target is a no-op even without the control file.
	require.NoError(t, manager.ReclaimSandboxMemory("missing", 0))

	// A concurrently deleted sandbox leaf directory returns fs.ErrNotExist, NOT
	// ErrMemoryReclaimUnsupported, so global cgroup reclaim stays enabled.
	err = manager.ReclaimSandboxMemory("deleted-sandbox", 64<<20)
	require.ErrorIs(t, err, fs.ErrNotExist)
	require.NotErrorIs(t, err, ErrMemoryReclaimUnsupported)
}
