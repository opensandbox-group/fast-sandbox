package main

import (
	"context"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	"github.com/stretchr/testify/require"
)

// The Native OverlayBD source must be pullable, and the fixture init script
// starts the injected helper before printing SANDBOX_READY.
func TestBuildRestoreIntegration(t *testing.T) {
	if os.Getenv("FSB_TEST_BUILD_RESTORE") != "1" {
		t.Skip("set FSB_TEST_BUILD_RESTORE=1 on a Linux KVM host with OverlayBD ublk")
	}
	fixture := func(name string) string {
		t.Helper()
		value := os.Getenv(name)
		require.NotEmpty(t, value, "set %s", name)
		return value
	}
	fixturePath := func(name string) string {
		t.Helper()
		path, err := filepath.Abs(fixture(name))
		require.NoError(t, err)
		return path
	}
	tools := fixturePath("FSB_TEST_OVERLAYBD_TOOLS")
	base := buildOptions{
		source:           fixture("FSB_TEST_BUILD_SOURCE"),
		kernel:           fixturePath("FC_KERNEL"),
		injectDir:        fixturePath("FSB_TEST_INJECT_DIR"),
		initScriptFile:   fixturePath("FSB_TEST_INIT_SCRIPT"),
		guestControlPort: 1234,
		output:           "restore:test",
		vcpu:             1,
		memoryMB:         1024,
		diskSizeGiB:      defaultBuildDiskSizeGiB,
		rootfsDriveID:    defaultRootfsDriveID,
		initPath:         defaultInitPath,
		readyPattern:     "SANDBOX_READY",
		readyTimeout:     3 * time.Minute,
	}
	old := global
	t.Cleanup(func() { global = old })
	global.vmmDir = ""
	global.firecrackerBin = fixturePath("FC_BINARY")
	global.ublkdSocket = fixturePath("FSB_TEST_UBLKD_SOCKET")
	global.overlaybdCreate = filepath.Join(tools, "overlaybd-create")
	global.overlaybdCommit = filepath.Join(tools, "overlaybd-commit")
	global.overlaybdResize = filepath.Join(tools, "overlaybd-resize")
	require.FileExists(t, "/dev/kvm")
	require.FileExists(t, "/dev/ublk-control")
	require.NoError(t, newUblkdClient(global.ublkdSocket).Ping(t.Context()))

	for _, tc := range []struct {
		name    string
		verify  bool
		corrupt bool
	}{
		{name: "valid-unverified"},
		{name: "valid-verified", verify: true},
		{name: "invalid-unverified", corrupt: true},
		{name: "invalid-verified", verify: true, corrupt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, err := os.MkdirTemp("/tmp", "fsb-restore-")
			require.NoError(t, err)
			const maxUnixSocketPath = 107
			padding := maxUnixSocketPath - len(filepath.Join(root, "w", "fc", apiSocketName))
			workDir := filepath.Join(root, strings.Repeat("w", 1+padding))
			require.Len(t, filepath.Join(workDir, "fc", apiSocketName), maxUnixSocketPath)
			// The random suffix added by createBuildWorkDir varies in length.
			prepareWorkDir := func(_ string, _ bool, undo *rollback) (string, error) {
				if err := os.Mkdir(workDir, 0o700); err != nil {
					return "", err
				}
				undo.push("work dir "+workDir, func() error { return os.RemoveAll(workDir) })
				return workDir, nil
			}
			global.buildOutputDir = filepath.Join(root, "artifacts")
			final := artifactLayout{root: filepath.Join(global.buildOutputDir, sanitizeFileName(base.output))}
			t.Cleanup(func() {
				checkBuildRestoreResources(t, root, workDir)
				if t.Failed() {
					t.Logf("build files, if retained: %s", root)
					return
				}
				require.NoError(t, os.RemoveAll(root))
			})
			options := base
			options.verifyRestore = tc.verify
			if tc.corrupt {
				options.snapfilesProgress = func(phase string) error {
					if phase == packPhaseAdding {
						return os.WriteFile(filepath.Join(workDir, "snapshot", inDiskVMState), []byte("invalid Firecracker vmstate"), 0o600)
					}
					return nil
				}
			}
			var buildErr error
			log := captureCommandStdout(t, func() {
				start := time.Now()
				if tc.corrupt {
					buildErr = runBuildWithWorkDir(t.Context(), &options, prepareWorkDir)
					return
				}
				stop, peak := sampleBuildRestoreDiskUsage(root)
				buildErr = runBuildWithWorkDir(t.Context(), &options, prepareWorkDir)
				close(stop)
				t.Logf("build elapsed=%s sampled peak disk=%d bytes (100 ms interval)", time.Since(start).Round(time.Millisecond), <-peak)
			})
			t.Log(log)
			if tc.corrupt && tc.verify {
				require.NoDirExists(t, final.root)
				require.ErrorContains(t, buildErr, buildRestorePhase)
				require.ErrorContains(t, buildErr, "PUT /snapshot/load")
				require.Contains(t, log, `phase="verifying sealed template restore" status=failed`)
			} else {
				require.NoError(t, buildErr)
				require.DirExists(t, final.root)
				if tc.verify {
					require.Contains(t, log, `phase="verifying sealed template restore" status=completed`)
				} else {
					require.NotContains(t, log, buildRestorePhase)
				}
				checkBuildRestoreArtifactIntegrity(t, final)
			}
			require.Contains(t, log, `phase="probing guest-control helper" status=completed`)
			require.NoDirExists(t, workDir)
			staged, err := filepath.Glob(filepath.Join(global.buildOutputDir, ".*.tmp-*"))
			require.NoError(t, err)
			require.Empty(t, staged)
		})
	}
}

func checkBuildRestoreArtifactIntegrity(t *testing.T, layout artifactLayout) {
	t.Helper()
	raw, err := os.ReadFile(layout.manifestPath(layoutIndexName))
	require.NoError(t, err)
	var index layoutIndex
	require.NoError(t, json.Unmarshal(raw, &index))
	require.Len(t, index.Images, 2)
	for _, image := range index.Images {
		manifest, err := os.ReadFile(layout.manifestPath(image.ManifestFile))
		require.NoError(t, err)
		require.Equal(t, image.ManifestDigest, digest.FromBytes(manifest).String())
		require.NoError(t, layout.validateLayout(manifest))
	}
}

func checkBuildRestoreResources(t *testing.T, root, workDir string) {
	t.Helper()
	prefix := root + string(os.PathSeparator)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	devices, err := newUblkdClient(global.ublkdSocket).List(ctx)
	require.NoError(t, err)
	for _, device := range devices {
		require.False(t, strings.HasPrefix(device.Config, prefix), "leaked ublk device: %+v", device)
	}
	mounts, err := os.ReadFile("/proc/self/mountinfo")
	require.NoError(t, err)
	for line := range strings.Lines(string(mounts)) {
		fields := strings.Fields(line)
		require.False(t, len(fields) > 4 && strings.HasPrefix(fields[4], prefix), "leaked build mount: %s", line)
	}
	for _, runtime := range []string{"fc", buildRestoreDir} {
		socket := filepath.Join(workDir, runtime, apiSocketName)
		process, err := findProcessByArgs("--api-sock", socket)
		require.ErrorIs(t, err, os.ErrNotExist, "leaked build process %v serving %s", process, socket)
	}
}

func sampleBuildRestoreDiskUsage(root string) (chan<- struct{}, <-chan int64) {
	stop, peak := make(chan struct{}), make(chan int64, 1)
	go func() {
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		var maxBytes int64
		for {
			maxBytes = max(maxBytes, buildRestoreDiskUsage(root))
			select {
			case <-stop:
				peak <- maxBytes
				return
			case <-ticker.C:
			}
		}
	}()
	return stop, peak
}

func buildRestoreDiskUsage(root string) int64 {
	var allocated int64
	seen := make(map[[2]uint64]bool)
	_ = filepath.WalkDir(root, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			return nil // build files can move or disappear between samples
		}
		if entry.IsDir() && strings.HasPrefix(entry.Name(), "mnt-") {
			return filepath.SkipDir // the backing layer is counted separately
		}
		info, err := entry.Info()
		if err != nil || !info.Mode().IsRegular() {
			return nil
		}
		stat := info.Sys().(*syscall.Stat_t)
		key := [2]uint64{uint64(stat.Dev), stat.Ino}
		if !seen[key] {
			seen[key] = true
			allocated += int64(stat.Blocks) * 512
		}
		return nil
	})
	return allocated
}
