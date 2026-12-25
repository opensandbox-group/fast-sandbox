package podcgroup

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const testPodUID = "873c13da-c645-461e-93f0-dfc24f63a6ad"

func TestDiscoverV2Cgroupfs(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "cgroup.controllers"), []byte("cpu memory pids"), 0o600))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "kubepods", "burstable", "pod"+testPodUID), 0o755))

	layout, err := Discover(root, testPodUID)
	require.NoError(t, err)
	require.Equal(t, Layout{Version: VersionV2, PodPath: "/kubepods/burstable/pod" + testPodUID}, layout)

	path, err := layout.SandboxPath("sandbox/a")
	require.NoError(t, err)
	require.Equal(t, "/kubepods/burstable/pod"+testPodUID+"/fast-sandbox/fsb-34b27753b28275d8", path)
	require.Equal(t, layout.PodPath+"/fast-sandbox-shims", layout.ShimPath())
	require.NoError(t, layout.EnsureShimGroup(root))
	_, err = os.Stat(filepath.Join(root, "kubepods", "burstable", "pod"+testPodUID, "fast-sandbox-shims"))
	require.NoError(t, err)
}

func TestDiscoverV2Systemd(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "cgroup.controllers"), []byte("cpu memory pids"), 0o600))
	uid := "873c13da_c645_461e_93f0_dfc24f63a6ad"
	require.NoError(t, os.MkdirAll(filepath.Join(root, "kubepods.slice", "kubepods-burstable.slice", "kubepods-burstable-pod"+uid+".slice"), 0o755))

	layout, err := Discover(root, testPodUID)
	require.NoError(t, err)
	require.True(t, layout.Systemd)
	require.Equal(t, VersionV2, layout.Version)

	path, err := layout.SandboxSystemdPath("sandbox-a")
	require.NoError(t, err)
	require.Equal(t, "kubepods-burstable-pod"+uid+".slice:fast-sandbox:fsb-315bbe38938f7266", path)

	filesystemPath, err := layout.SandboxPath("sandbox-a")
	require.NoError(t, err)
	require.Equal(t,
		"/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod"+uid+".slice/fast-sandbox/fsb-315bbe38938f7266",
		filesystemPath,
	)
}

func TestRemoveSandboxGroupsRemovesPlainAndKataLeaves(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "cgroup.controllers"), []byte("cpu memory pids"), 0o600))
	layout := Layout{Version: VersionV2, PodPath: "/kubepods/burstable/pod" + testPodUID}
	path, err := layout.SandboxPath("sandbox-a")
	require.NoError(t, err)
	plain := filepath.Join(root, filepath.FromSlash(strings.TrimPrefix(path, "/")))
	kata := filepath.Join(filepath.Dir(plain), "kata_"+filepath.Base(plain))
	require.NoError(t, os.MkdirAll(plain, 0o755))
	require.NoError(t, os.MkdirAll(kata, 0o755))

	require.NoError(t, layout.RemoveSandboxGroups(root, "sandbox-a"))
	_, err = os.Stat(plain)
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(kata)
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestVerifySandboxProcessesAbsentFindsSystemdScope(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "cgroup.controllers"), nil, 0600))
	require.NoError(t, os.WriteFile(filepath.Join(root, "cgroup.procs"), nil, 0600))
	pod := filepath.Join(root, "kubepods.slice", "kubepods-pod"+strings.ReplaceAll(testPodUID, "-", "_")+".slice")
	leaf := filepath.Join(pod, "fast-sandbox-"+sandboxCgroupName("sandbox-a")+".scope")
	require.NoError(t, os.MkdirAll(leaf, 0755))
	require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.events"), []byte("populated 1\n"), 0600))
	require.ErrorContains(t, VerifySandboxProcessesAbsent(root, testPodUID, "sandbox-a", ""), "populated")
	require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.events"), []byte("populated 0\n"), 0600))
	require.NoError(t, VerifySandboxProcessesAbsent(root, testPodUID, "sandbox-a", ""))
	require.NoError(t, os.RemoveAll(pod))
	literal := filepath.Join(root, "system.slice", filepath.Base(pod)+":fast-sandbox:"+sandboxCgroupName("sandbox-a"))
	require.NoError(t, os.MkdirAll(literal, 0755))
	require.NoError(t, os.WriteFile(filepath.Join(literal, "cgroup.events"), []byte("populated 1\n"), 0600))
	require.ErrorContains(t, VerifySandboxProcessesAbsent(root, testPodUID, "sandbox-a", ""), "populated")
}

func TestVerifySandboxProcessesAbsentUsesV1PIDCount(t *testing.T) {
	root := t.TempDir()
	hierarchy := filepath.Join(root, "pids")
	leaf := filepath.Join(hierarchy, "k8s.io", "sandbox-a")
	require.NoError(t, os.MkdirAll(filepath.Join(leaf, "child"), 0755))
	require.NoError(t, os.WriteFile(filepath.Join(hierarchy, "cgroup.procs"), nil, 0600))
	require.NoError(t, os.WriteFile(filepath.Join(leaf, "cgroup.procs"), nil, 0600))
	verify := func() error {
		return VerifySandboxProcessesAbsent(root, "", "sandbox-a", "/k8s.io/sandbox-a")
	}
	require.ErrorIs(t, verify(), os.ErrNotExist)
	for _, count := range []string{"1\n", "unknown\n"} {
		require.NoError(t, os.WriteFile(filepath.Join(leaf, "pids.current"), []byte(count), 0600))
		require.Error(t, verify())
	}
	require.NoError(t, os.WriteFile(filepath.Join(leaf, "pids.current"), []byte("0\n"), 0600))
	require.NoError(t, verify())
	require.NoError(t, os.RemoveAll(leaf))
	require.NoError(t, verify())
}

func TestVerifySandboxProcessesAbsentResolvesV1CoMountedPidsHierarchy(t *testing.T) {
	root := t.TempDir()
	hierarchy := filepath.Join(root, "cpu,pids")
	podDir := filepath.Join("kubepods", "burstable", "pod"+testPodUID)
	sandboxDir := filepath.Join(hierarchy, podDir, "fast-sandbox", sandboxCgroupName("sandbox-a"))
	require.NoError(t, os.MkdirAll(sandboxDir, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(hierarchy, "cgroup.procs"), nil, 0o600))

	layout, err := Discover(root, testPodUID)
	require.NoError(t, err)
	require.Equal(t, VersionV1, layout.Version)

	require.NoError(t, os.WriteFile(filepath.Join(sandboxDir, "pids.current"), []byte("1\n"), 0o600))
	require.ErrorContains(t, VerifySandboxProcessesAbsent(root, testPodUID, "sandbox-a", ""), "still contains processes")

	require.NoError(t, os.WriteFile(filepath.Join(sandboxDir, "pids.current"), []byte("0\n"), 0o600))
	require.NoError(t, VerifySandboxProcessesAbsent(root, testPodUID, "sandbox-a", ""))

	// A symlink pointing at the same co-mounted hierarchy must not be treated as ambiguous.
	require.NoError(t, os.Symlink(hierarchy, filepath.Join(root, "cpu,cpuacct,pids")))
	require.NoError(t, VerifySandboxProcessesAbsent(root, testPodUID, "sandbox-a", ""))

	// Two distinct pids hierarchies must fail closed rather than picking arbitrarily.
	other := filepath.Join(root, "memory,pids")
	require.NoError(t, os.MkdirAll(other, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(other, "cgroup.procs"), nil, 0o600))
	require.ErrorContains(t, VerifySandboxProcessesAbsent(root, testPodUID, "sandbox-a", ""), "multiple cgroup v1 pids hierarchies")
}

func TestVerifySandboxProcessesAbsentFollowsV1PidsRootSymlink(t *testing.T) {
	root := t.TempDir()
	hierarchy := filepath.Join(root, "cpu,pids")
	slice := "kubepods-pod" + strings.ReplaceAll(testPodUID, "-", "_") + ".slice"
	literal := filepath.Join(hierarchy, "system.slice", slice+":fast-sandbox:"+sandboxCgroupName("sandbox-a"))
	require.NoError(t, os.MkdirAll(literal, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(hierarchy, "cgroup.procs"), nil, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(literal, "pids.current"), []byte("1\n"), 0o600))
	require.NoError(t, os.Symlink(filepath.Base(hierarchy), filepath.Join(root, "pids")))

	require.ErrorContains(t, VerifySandboxProcessesAbsent(root, testPodUID, "sandbox-a", ""), "still contains processes")
}

func TestVerifySandboxProcessesAbsentV1SymlinkIsolation(t *testing.T) {
	setupHierarchy := func(t *testing.T, root, name string) string {
		t.Helper()
		dir := filepath.Join(root, name, "kubepods", "burstable", "pod"+testPodUID, "fast-sandbox", sandboxCgroupName("sandbox-a"))
		require.NoError(t, os.MkdirAll(dir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(root, name, "cgroup.procs"), nil, 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "pids.current"), []byte("1\n"), 0o600))
		return dir
	}

	t.Run("prefers real dir over escaping symlink", func(t *testing.T) {
		root, outside := t.TempDir(), t.TempDir()
		setupHierarchy(t, root, "cpu,pids")
		require.NoError(t, os.WriteFile(filepath.Join(outside, "cgroup.procs"), nil, 0o600))
		require.NoError(t, os.Symlink(outside, filepath.Join(root, "pids")))
		require.ErrorContains(t, VerifySandboxProcessesAbsent(root, testPodUID, "sandbox-a", ""), "still contains processes")
	})

	for _, relative := range []bool{false, true} {
		name := "fails closed on absolute escaping symlink"
		if relative {
			name = "fails closed on relative escaping symlink"
		}
		t.Run(name, func(t *testing.T) {
			parent := t.TempDir()
			root, outside := filepath.Join(parent, "host-cgroup"), filepath.Join(parent, "outside-pids")
			require.NoError(t, os.MkdirAll(root, 0o755))
			require.NoError(t, os.MkdirAll(outside, 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(outside, "cgroup.procs"), nil, 0o600))
			target := outside
			if relative {
				target = filepath.Join("..", "outside-pids")
			}
			require.NoError(t, os.Symlink(target, filepath.Join(root, "pids")))
			require.ErrorContains(t, VerifySandboxProcessesAbsent(root, testPodUID, "sandbox-a", ""), "escapes root")
		})
	}

	t.Run("follows valid in-root symlink", func(t *testing.T) {
		root := t.TempDir()
		sandboxDir := setupHierarchy(t, root, "custom_hierarchy")
		require.NoError(t, os.Symlink("custom_hierarchy", filepath.Join(root, "pids")))
		require.ErrorContains(t, VerifySandboxProcessesAbsent(root, testPodUID, "sandbox-a", ""), "still contains processes")
		require.NoError(t, os.WriteFile(filepath.Join(sandboxDir, "pids.current"), []byte("0\n"), 0o600))
		require.NoError(t, VerifySandboxProcessesAbsent(root, testPodUID, "sandbox-a", ""))
	})
}

func TestVerifyCgroupEmptyDistinguishesMissingDirFromMissingControlFile(t *testing.T) {
	for _, unified := range []bool{true, false} {
		dir := filepath.Join(t.TempDir(), "sandbox.scope")
		require.NoError(t, verifyCgroupEmpty(dir, unified))

		require.NoError(t, os.MkdirAll(dir, 0o755))
		require.ErrorIs(t, verifyCgroupEmpty(dir, unified), os.ErrNotExist)
	}
	require.ErrorIs(t, verifyLiteralCgroupEmpty(filepath.Join(t.TempDir(), "missing-root"), testPodUID, "sandbox-a", true), os.ErrNotExist)
}

func TestDiscoverV1AcrossControllers(t *testing.T) {
	root := t.TempDir()
	relative := filepath.Join("kubepods", "burstable", "pod"+testPodUID)
	for _, controller := range []string{"cpuset,cpu,cpuacct", "memory", "pids"} {
		require.NoError(t, os.MkdirAll(filepath.Join(root, controller, relative), 0o755))
	}
	cpusetPod := filepath.Join(root, "cpuset,cpu,cpuacct", relative)
	require.NoError(t, os.WriteFile(filepath.Join(cpusetPod, "cpuset.cpus"), []byte("0-3\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(cpusetPod, "cpuset.mems"), []byte("0\n"), 0o644))
	cpusetShim := filepath.Join(cpusetPod, "fast-sandbox-shims")
	require.NoError(t, os.MkdirAll(cpusetShim, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(cpusetShim, "cpuset.cpus"), nil, 0o644))

	layout, err := Discover(root, testPodUID)
	require.NoError(t, err)
	require.Equal(t, VersionV1, layout.Version)
	require.Equal(t, "/"+filepath.ToSlash(relative), layout.PodPath)
	require.NoError(t, layout.EnsureShimGroup(root))
	for _, controller := range []string{"cpuset,cpu,cpuacct", "memory", "pids"} {
		_, err = os.Stat(filepath.Join(root, controller, relative, "fast-sandbox-shims"))
		require.NoError(t, err)
	}
	cpus, err := os.ReadFile(filepath.Join(cpusetShim, "cpuset.cpus"))
	require.NoError(t, err)
	require.Equal(t, "0-3\n", string(cpus))
	mems, err := os.ReadFile(filepath.Join(cpusetShim, "cpuset.mems"))
	require.NoError(t, err)
	require.Equal(t, "0\n", string(mems))

	require.NoError(t, os.WriteFile(filepath.Join(cpusetShim, "cpuset.cpus"), []byte("1\n"), 0o644))
	require.NoError(t, layout.EnsureShimGroup(root))
	cpus, err = os.ReadFile(filepath.Join(cpusetShim, "cpuset.cpus"))
	require.NoError(t, err)
	require.Equal(t, "1\n", string(cpus))
}

func TestDiscoverFallbackScansProviderPrefix(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "cgroup.controllers"), []byte("cpu"), 0o600))
	uid := "873c13da_c645_461e_93f0_dfc24f63a6ad"
	require.NoError(t, os.MkdirAll(filepath.Join(root, "provider.slice", "kubelet-kubepods-burstable-pod"+uid+".slice"), 0o755))

	layout, err := Discover(root, testPodUID)
	require.NoError(t, err)
	require.Equal(t, "/provider.slice/kubelet-kubepods-burstable-pod"+uid+".slice", layout.PodPath)
	require.True(t, layout.Systemd)
}

func TestDiscoverRejectsInvalidOrAmbiguousIdentity(t *testing.T) {
	_, err := Discover(t.TempDir(), "../pod")
	require.ErrorContains(t, err, "invalid character")

	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "cgroup.controllers"), []byte("cpu"), 0o600))
	target := "pod" + testPodUID
	require.NoError(t, os.MkdirAll(filepath.Join(root, "one", target), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "two", target), 0o755))
	_, err = Discover(root, testPodUID)
	require.ErrorContains(t, err, "multiple cgroups")
}
