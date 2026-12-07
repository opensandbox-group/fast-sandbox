package podcgroup

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSandboxPopulated(t *testing.T) {
	root := t.TempDir()
	layout := Layout{Version: VersionV2, PodPath: "/kubepods.slice/kubepods-pod-test.slice", Systemd: true}
	const id = "test-sandbox"
	path, err := layout.SandboxPath(id)
	require.NoError(t, err)
	pod := cgroupFilesystemPath(root, layout.PodPath)
	writeEvents := func(path, events string) {
		require.NoError(t, os.MkdirAll(path, 0755))
		require.NoError(t, os.WriteFile(filepath.Join(path, "cgroup.events"), []byte(events), 0600))
	}
	writeEvents(pod, "populated 1\nfrozen 0\n")
	populated, err := layout.SandboxPopulated(root, id)
	require.NoError(t, err)
	require.False(t, populated, "other Pod processes do not populate the Sandbox leaf")

	for _, candidate := range []string{
		cgroupFilesystemPath(root, path),
		cgroupFilesystemPath(root, filepath.Join(filepath.Dir(path), "kata_"+filepath.Base(path))),
		filepath.Join(pod, "fast-sandbox-"+filepath.Base(path)+".scope"),
	} {
		writeEvents(candidate, "populated 1\nfrozen 0\n")
		populated, err = layout.SandboxPopulated(root, id)
		require.NoError(t, err)
		require.True(t, populated, candidate)
		writeEvents(candidate, "frozen 0\n")
		_, err = layout.SandboxPopulated(root, id)
		require.Error(t, err)
		writeEvents(candidate, "populated 0\n")
	}
	populated, err = layout.SandboxPopulated(root, id)
	require.NoError(t, err)
	require.False(t, populated)
	require.NoError(t, os.Remove(filepath.Join(pod, "cgroup.events")))
	_, err = layout.SandboxPopulated(root, id)
	require.Error(t, err, "a lost Pod hierarchy is not exit evidence")
}
