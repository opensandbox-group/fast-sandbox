package firecracker

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/observability/observabilitytest"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/ublkd"
)

func TestOCIRestoreTracksDirtyPagesByDefaultAndHonorsKillSwitch(t *testing.T) {
	t.Run("oci-default-enabled", func(t *testing.T) {
		t.Setenv(artifacts.DisableDiffMemorySnapshotEnv, "")
		fixture := newDriverFixture(t)
		require.NoError(t, fixture.driver.Initialize(context.Background(), ""))
		image := "oci://r.example/templates/base@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		fixture.sandboxSpec.Desired.Image = image
		raw, err := json.Marshal(preparedMetadata(t))
		require.NoError(t, err)
		installPreparedOCI(t, fixture, string(raw))

		_, err = fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
		require.NoError(t, err)
		loads := fixture.server.recordedSnapshotLoads()
		require.Len(t, loads, 1)
		require.True(t, loads[0].TrackDirtyPages)

		state, err := loadState(filepath.Join(fixture.stateRoot, sandboxStateDir, fixture.sandboxSpec.Identity.SandboxUID))
		require.NoError(t, err)
		require.True(t, state.DirtyPagesTracked)
	})

	t.Run("oci-kill-switch-disabled", func(t *testing.T) {
		t.Setenv(artifacts.DisableDiffMemorySnapshotEnv, "yes")
		fixture := newDriverFixture(t)
		require.NoError(t, fixture.driver.Initialize(context.Background(), ""))
		image := "oci://r.example/templates/base@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		fixture.sandboxSpec.Desired.Image = image
		raw, err := json.Marshal(preparedMetadata(t))
		require.NoError(t, err)
		installPreparedOCI(t, fixture, string(raw))

		_, err = fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
		require.NoError(t, err)
		loads := fixture.server.recordedSnapshotLoads()
		require.Len(t, loads, 1)
		require.False(t, loads[0].TrackDirtyPages)

		state, err := loadState(filepath.Join(fixture.stateRoot, sandboxStateDir, fixture.sandboxSpec.Identity.SandboxUID))
		require.NoError(t, err)
		require.False(t, state.DirtyPagesTracked)
	})

	t.Run("native-restore-stays-disabled", func(t *testing.T) {
		t.Setenv(artifacts.DisableDiffMemorySnapshotEnv, "")
		fixture := newDriverFixture(t)
		require.NoError(t, fixture.driver.Initialize(context.Background(), ""))
		fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)

		_, err := fixture.driver.EnsureSandbox(context.Background(), ensureInput(&fixture.sandboxSpec))
		require.NoError(t, err)
		loads := fixture.server.recordedSnapshotLoads()
		require.Len(t, loads, 1)
		require.False(t, loads[0].TrackDirtyPages)

		state, err := loadState(filepath.Join(fixture.stateRoot, sandboxStateDir, fixture.sandboxSpec.Identity.SandboxUID))
		require.NoError(t, err)
		require.False(t, state.DirtyPagesTracked)
	})
}

func seedOCISandboxWithSnapfilesParent(t *testing.T, fixture *driverFixture, dirtyTracked bool) (string, ocitemplate.SnapfilesParent) {
	t.Helper()
	sandboxID := fixture.sandboxSpec.Identity.SandboxUID
	fixture.sandboxSpec.Desired.Image = "oci://r.example/templates/base:v1"
	fixture.sandboxSpec.Limits.Memory = "1Gi"

	sandboxDir := filepath.Join(fixture.stateRoot, sandboxStateDir, sandboxID)
	require.NoError(t, os.MkdirAll(sandboxDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(sandboxDir, rootfsDeviceName), []byte("block-placeholder"), 0o600))
	state := &SandboxState{
		InstanceRecord: InstanceRecord{
			Config:    fixture.sandboxSpec,
			Phase:     PhaseRunning,
			CreatedAt: 1720000000,
		},
		APIAddress:        fixture.server.socket,
		DirtyPagesTracked: dirtyTracked,
	}
	require.NoError(t, saveState(sandboxDir, state))

	ociRoot := fixture.driver.ociRoot()
	home := filepath.Join(ociRoot, "sandboxes", sandboxID)
	require.NoError(t, os.MkdirAll(filepath.Join(home, "upper"), 0o750))

	upperData := filepath.Join(home, "upper", "writable_data")
	upperIndex := filepath.Join(home, "upper", "writable_index")
	f, err := os.Create(upperData)
	require.NoError(t, err)
	require.NoError(t, f.Truncate(1<<20))
	_, err = f.WriteAt([]byte("dirty-rootfs"), 4096)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	require.NoError(t, os.WriteFile(upperIndex, []byte("index-bytes"), 0o600))

	rootfsDigest := digest.FromString("rootfs-base")
	rootfsCfg := map[string]any{
		"repoBlobUrl": "https://r.example/v2/templates/base/blobs",
		"lowers":      []map[string]any{{"digest": rootfsDigest.String(), "size": 512}},
		"upper":       map[string]string{"data": upperData, "index": upperIndex},
	}
	raw, err := json.Marshal(rootfsCfg)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(home, "rootfs.config.v1.json"), raw, 0o600))

	sharedKey := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	sharedHome := filepath.Join(ociRoot, "sandboxes", ".snapfiles", sharedKey)
	require.NoError(t, os.MkdirAll(sharedHome, 0o750))
	snapDigest := digest.FromString("snapfiles-base")
	snapCfg := map[string]any{
		"repoBlobUrl": "https://r.example/v2/templates/snapbase/blobs",
		"lowers":      []map[string]any{{"digest": snapDigest.String(), "size": 4096}},
	}
	raw, err = json.Marshal(snapCfg)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(sharedHome, "snapfiles.config.v1.json"), raw, 0o600))
	bundle := filepath.Join(sharedHome, "mnt")
	require.NoError(t, os.MkdirAll(bundle, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(bundle, snapshotManifestName), mustPreparedManifest(t), 0o600))
	require.NoError(t, os.Symlink(bundle, filepath.Join(home, "mnt")))
	sharedState, err := json.Marshal(map[string]any{"virtual_size_bytes": int64(2 << 30), "device": map[string]string{"dev_path": "/dev/snapfiles"}})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(sharedHome, "state.json"), sharedState, 0o600))

	cliState := map[string]any{
		"format_version":        2,
		"sandbox_id":            sandboxID,
		"shared_snapfiles":      sharedKey,
		"rootfs_base_layers":    1,
		"rootfs_device":         map[string]string{"dev_path": filepath.Join(sandboxDir, rootfsDeviceName)},
		"snapfiles_base_layers": 1,
		"snapfiles_vsize_bytes": int64(2 << 30),
	}
	raw, err = json.Marshal(cliState)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(home, "state.json"), raw, 0o600))

	devices := []ublkd.Device{
		{Dev: filepath.Join(sandboxDir, rootfsDeviceName), Config: filepath.Join(home, "rootfs.config.v1.json"), Writable: true, State: "running", Mode: "exclusive"},
		{Dev: "/dev/snapfiles", Config: filepath.Join(sharedHome, "snapfiles.config.v1.json")},
	}
	fixture.driver.overlaySocket = serveCaptureDevices(t, devices)
	return sandboxID, ocitemplate.SnapfilesParent{
		Repository:       "r.example/templates/snapbase",
		VirtualSizeBytes: 2 << 30,
		BaseLayers:       1,
		Lowers: []oci.Descriptor{{
			MediaType: ocitemplate.OverlayBDLayerMediaType,
			Digest:    snapDigest,
			Size:      4096,
		}},
	}
}

func TestDumpRunningSandboxDiffOnceThenFullFallback(t *testing.T) {
	spans := observabilitytest.Install(t)
	t.Setenv(artifacts.DisableDiffMemorySnapshotEnv, "")
	origProbe := probeSparseHoleDir
	probeSparseHoleDir = func(string) bool { return true }
	t.Cleanup(func() { probeSparseHoleDir = origProbe })

	fixture := newSnapshotDriverFixture(t)
	sandboxID, expectedParent := seedOCISandboxWithSnapfilesParent(t, fixture, true)

	staging1 := filepath.Join(fixture.stateRoot, snapshotStagingDir, "snap-diff-1")
	require.NoError(t, os.MkdirAll(staging1, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(staging1, memorySnapshotName), []byte("stale-leftover-memory-bytes-longer-than-dump"), 0o600))

	plan1 := dumpPlan{
		stateRoot:   fixture.stateRoot,
		binaryName:  filepath.Base(fixture.driver.config.BinaryPath),
		sandboxID:   sandboxID,
		snapshotID:  "snap-diff-1",
		sandboxDir:  filepath.Join(fixture.stateRoot, sandboxStateDir, sandboxID),
		staging:     staging1,
		bootTimeout: 5,
	}
	dumpCtx1, finishDump1 := startStage(context.Background(), "snapshot.dump")
	err := fixture.driver.dumpRunningSandbox(dumpCtx1, &plan1)
	finishDump1(err)
	require.NoError(t, err)
	require.True(t, plan1.diffMemory)
	require.Equal(t, int64(len("memory-dump-data")), plan1.memoryLogicalBytes)
	require.Equal(t, int64(len("memory-dump-data")), plan1.memoryAllocatedBytes)
	require.Len(t, fixture.server.snapshotDumps, 1)
	require.Equal(t, "Diff", fixture.server.snapshotDumps[0].SnapshotType)

	dumpSpans := spans.Named("fastlet.firecracker.snapshot.dump")
	require.Len(t, dumpSpans, 1)
	snapTypeAttr, ok := observabilitytest.Attribute(dumpSpans[0], "fast_sandbox.snapshot_type")
	require.True(t, ok)
	require.Equal(t, "Diff", snapTypeAttr)
	logicalAttr, ok := observabilitytest.IntAttribute(dumpSpans[0], "fast_sandbox.memory_logical_bytes")
	require.True(t, ok)
	require.Equal(t, int64(len("memory-dump-data")), logicalAttr)
	allocatedAttr, ok := observabilitytest.IntAttribute(dumpSpans[0], "fast_sandbox.memory_allocated_bytes")
	require.True(t, ok)
	require.Equal(t, int64(len("memory-dump-data")), allocatedAttr)

	memContent, err := os.ReadFile(filepath.Join(staging1, memorySnapshotName))
	require.NoError(t, err)
	require.Equal(t, "memory-dump-data", string(memContent), "stale target must be unlinked before dump")

	gotParent, err := ocitemplate.ReadSnapfilesParent(staging1)
	require.NoError(t, err)
	require.Equal(t, expectedParent, *gotParent)

	_, err = assembleSnapshotManifest(fixture.stateRoot, fixture.driver.ociRoot(), staging1, plan1.sandboxDir, fastletapi.SnapshotKindCheckpoint)
	require.NoError(t, err)
	rawManifest1, err := os.ReadFile(filepath.Join(staging1, snapshotManifestName))
	require.NoError(t, err)
	decoded1, err := artifacts.DecodeVMManifest(rawManifest1)
	require.NoError(t, err)
	require.NotNil(t, decoded1.MemorySnapshot)
	require.Equal(t, artifacts.VMMemorySnapshot{
		Type:           artifacts.MemorySnapshotTypeDiff,
		LogicalBytes:   int64(len("memory-dump-data")),
		AllocatedBytes: int64(len("memory-dump-data")),
	}, *decoded1.MemorySnapshot)

	persisted, err := loadState(plan1.sandboxDir)
	require.NoError(t, err)
	require.False(t, persisted.DirtyPagesTracked, "KVM dirty bitmap reset must be recorded durably")

	// A second snapshot on the same un-restarted VMM must fall back to Full and
	// omit snapfiles-parent.json so earlier dirty pages are never lost.
	staging2 := filepath.Join(fixture.stateRoot, snapshotStagingDir, "snap-full-2")
	plan2 := dumpPlan{
		stateRoot:   fixture.stateRoot,
		binaryName:  filepath.Base(fixture.driver.config.BinaryPath),
		sandboxID:   sandboxID,
		snapshotID:  "snap-full-2",
		sandboxDir:  plan1.sandboxDir,
		staging:     staging2,
		bootTimeout: 5,
	}
	dumpCtx2, finishDump2 := startStage(context.Background(), "snapshot.dump")
	err = fixture.driver.dumpRunningSandbox(dumpCtx2, &plan2)
	finishDump2(err)
	require.NoError(t, err)
	require.False(t, plan2.diffMemory)
	require.Len(t, fixture.server.snapshotDumps, 2)
	require.Equal(t, "Full", fixture.server.snapshotDumps[1].SnapshotType)
	_, err = os.Stat(filepath.Join(staging2, ocitemplate.SnapfilesParentName))
	require.ErrorIs(t, err, os.ErrNotExist)

	_, err = assembleSnapshotManifest(fixture.stateRoot, fixture.driver.ociRoot(), staging2, plan2.sandboxDir, fastletapi.SnapshotKindCheckpoint)
	require.NoError(t, err)
	rawManifest2, err := os.ReadFile(filepath.Join(staging2, snapshotManifestName))
	require.NoError(t, err)
	decoded2, err := artifacts.DecodeVMManifest(rawManifest2)
	require.NoError(t, err)
	require.NotNil(t, decoded2.MemorySnapshot)
	require.Equal(t, artifacts.MemorySnapshotTypeFull, decoded2.MemorySnapshot.Type)
}

func TestDumpRunningSandboxFallsBackToFullWithoutSparseHoleSupport(t *testing.T) {
	t.Setenv(artifacts.DisableDiffMemorySnapshotEnv, "")
	origProbe := probeSparseHoleDir
	probeSparseHoleDir = func(string) bool { return false }
	t.Cleanup(func() { probeSparseHoleDir = origProbe })

	fixture := newSnapshotDriverFixture(t)
	sandboxID, _ := seedOCISandboxWithSnapfilesParent(t, fixture, true)

	staging := filepath.Join(fixture.stateRoot, snapshotStagingDir, "snap-nosparse")
	plan := dumpPlan{
		stateRoot:   fixture.stateRoot,
		binaryName:  filepath.Base(fixture.driver.config.BinaryPath),
		sandboxID:   sandboxID,
		snapshotID:  "snap-nosparse",
		sandboxDir:  filepath.Join(fixture.stateRoot, sandboxStateDir, sandboxID),
		staging:     staging,
		bootTimeout: 5,
	}
	require.NoError(t, fixture.driver.dumpRunningSandbox(context.Background(), &plan))
	require.False(t, plan.diffMemory)
	require.Len(t, fixture.server.snapshotDumps, 1)
	require.Equal(t, "Full", fixture.server.snapshotDumps[0].SnapshotType)
	_, err := os.Stat(filepath.Join(staging, ocitemplate.SnapfilesParentName))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestCopySparseExtentsStrictPreservesHolesAndZeroedDirtyPages(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "diff-memory.snap")
	const page = int64(4096)
	const total = 4 * page

	srcFile, err := os.Create(source)
	require.NoError(t, err)
	require.NoError(t, srcFile.Truncate(total))
	// Extent [page, 2*page): allocated all-zero dirty page (guest zeroed RAM).
	_, err = srcFile.WriteAt(make([]byte, page), page)
	require.NoError(t, err)
	// Extent [3*page, 4*page): allocated non-zero dirty page.
	_, err = srcFile.WriteAt(bytes.Repeat([]byte{0xab}, int(page)), 3*page)
	require.NoError(t, err)
	require.NoError(t, srcFile.Close())

	extents := [][2]int64{{page, 2 * page}, {3 * page, 4 * page}}
	fakeSeek := func(_ int, offset int64, whence int) (int64, error) {
		switch whence {
		case unix.SEEK_DATA:
			for _, ext := range extents {
				if offset < ext[1] {
					if offset < ext[0] {
						return ext[0], nil
					}
					return offset, nil
				}
			}
			return 0, unix.ENXIO
		case unix.SEEK_HOLE:
			for _, ext := range extents {
				if offset >= ext[0] && offset < ext[1] {
					return ext[1], nil
				}
			}
			return offset, nil
		default:
			return 0, unix.EINVAL
		}
	}

	var wroteRanges [][2]int64
	target := filepath.Join(dir, "relocated-memory.snap")
	noReflink := func(string, string) error { return unix.EXDEV }
	recordingSeek := func(fd int, offset int64, whence int) (int64, error) {
		pos, seekErr := fakeSeek(fd, offset, whence)
		if whence == unix.SEEK_HOLE && seekErr == nil {
			wroteRanges = append(wroteRanges, [2]int64{offset, pos})
		}
		return pos, seekErr
	}
	require.NoError(t, copySparseExtentsStrictWithSeek(source, target, noReflink, recordingSeek))
	require.Equal(t, extents, wroteRanges, "both zero-filled and non-zero dirty extents must be copied without touching holes")

	got, err := os.ReadFile(target)
	require.NoError(t, err)
	require.Len(t, got, int(total))
	require.Equal(t, make([]byte, page), got[page:2*page])
	require.Equal(t, bytes.Repeat([]byte{0xab}, int(page)), got[3*page:4*page])

	// Unsupported SEEK_DATA must fail rather than falling back to zero-skipping scan.
	failedTarget := filepath.Join(dir, "failed-memory.snap")
	err = copySparseExtentsStrictWithSeek(source, failedTarget, noReflink, func(int, int64, int) (int64, error) {
		return 0, unix.EINVAL
	})
	require.ErrorIs(t, err, unix.EINVAL)
	require.NoFileExists(t, failedTarget)
}

func TestDumpFootprintBytesRelaxedForDiffMemory(t *testing.T) {
	t.Setenv(artifacts.DisableDiffMemorySnapshotEnv, "")
	origProbe := probeSparseHoleDir
	probeSparseHoleDir = func(string) bool { return true }
	t.Cleanup(func() { probeSparseHoleDir = origProbe })

	fixture := newSnapshotDriverFixture(t)
	sandboxID, _ := seedOCISandboxWithSnapfilesParent(t, fixture, true)
	plan := dumpPlan{
		stateRoot:  fixture.stateRoot,
		sandboxID:  sandboxID,
		sandboxDir: filepath.Join(fixture.stateRoot, sandboxStateDir, sandboxID),
	}
	upperBytes, err := allocatedUpperBytes(filepath.Join(fixture.driver.ociRoot(), "sandboxes", sandboxID, "upper"))
	require.NoError(t, err)

	diffNeed, err := fixture.driver.dumpFootprintBytes(plan)
	require.NoError(t, err)
	require.Equal(t, 3*upperBytes+(1024<<20)+(512<<20), diffNeed)

	probeSparseHoleDir = func(string) bool { return false }
	noSparseNeed, err := fixture.driver.dumpFootprintBytes(plan)
	require.NoError(t, err)
	require.Equal(t, 3*(upperBytes+(1024<<20))+(512<<20), noSparseNeed)

	probeSparseHoleDir = func(string) bool { return true }
	t.Setenv(artifacts.DisableDiffMemorySnapshotEnv, "true")
	fullNeed, err := fixture.driver.dumpFootprintBytes(plan)
	require.NoError(t, err)
	require.Equal(t, 3*(upperBytes+(1024<<20))+(512<<20), fullNeed)
}

func TestCopySparseZeroSkippingSkipsHolesAndZeroPages(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "full-memory.snap")
	const page = int64(4096)
	const total = 5 * page

	expected := make([]byte, total)
	copy(expected[2*page:3*page], bytes.Repeat([]byte{0xaa}, int(page)))
	copy(expected[3*page:4*page], bytes.Repeat([]byte{0xbb}, int(page)))

	srcFile, err := os.Create(source)
	require.NoError(t, err)
	require.NoError(t, srcFile.Truncate(total))
	// [page, 2*page): allocated all-zero page in Full dump -> must be skipped as hole.
	_, err = srcFile.WriteAt(make([]byte, page), page)
	require.NoError(t, err)
	// [2*page, 4*page): two contiguous non-zero pages -> coalesced write.
	_, err = srcFile.WriteAt(expected[2*page:4*page], 2*page)
	require.NoError(t, err)
	// [4*page, 5*page): allocated all-zero page -> must be skipped as hole.
	_, err = srcFile.WriteAt(make([]byte, page), 4*page)
	require.NoError(t, err)
	require.NoError(t, srcFile.Close())

	noReflink := func(string, string) error { return unix.EXDEV }
	for _, mode := range []string{"extent-seek", "einval-fallback"} {
		t.Run(mode, func(t *testing.T) {
			target := filepath.Join(dir, "relocated-"+mode+".snap")
			seekFn := unix.Seek
			if mode == "einval-fallback" {
				seekFn = func(int, int64, int) (int64, error) { return 0, unix.EINVAL }
			}
			require.NoError(t, copySparseZeroSkippingWithSeek(source, target, noReflink, seekFn))
			got, readErr := os.ReadFile(target)
			require.NoError(t, readErr)
			require.Equal(t, expected, got)
		})
	}
}

func TestProbeSparseHoleDirAndDumpTargetGuards(t *testing.T) {
	dir := t.TempDir()
	require.False(t, probeSparseHoleDir(""))
	require.False(t, probeSparseHoleDir(filepath.Join(dir, "missing")))
	_ = probeSparseHoleDir(dir)
	_ = probeExistingOrAncestorSparseDir(filepath.Join(dir, "not-created-yet", "snap-1"))

	// Unremovable stale dump target must fail closed before pausing the VM.
	fixture := newSnapshotDriverFixture(t)
	sandboxID, _ := seedOCISandboxWithSnapfilesParent(t, fixture, true)
	staging := filepath.Join(fixture.stateRoot, snapshotStagingDir, "snap-blocked")
	nonEmpty := filepath.Join(staging, memorySnapshotName)
	require.NoError(t, os.MkdirAll(nonEmpty, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(nonEmpty, "pin"), []byte("x"), 0o600))

	plan := dumpPlan{
		stateRoot:   fixture.stateRoot,
		binaryName:  filepath.Base(fixture.driver.config.BinaryPath),
		sandboxID:   sandboxID,
		snapshotID:  "snap-blocked",
		sandboxDir:  filepath.Join(fixture.stateRoot, sandboxStateDir, sandboxID),
		staging:     staging,
		bootTimeout: 5,
	}
	err := fixture.driver.dumpRunningSandbox(context.Background(), &plan)
	require.ErrorContains(t, err, "remove stale snapshot dump target")
	require.Empty(t, fixture.server.snapshotDumps)

	// Jailed non-spilled mode must probe jailDumpDir as well as staging.
	origProbe := probeSparseHoleDir
	t.Cleanup(func() { probeSparseHoleDir = origProbe })
	jailDir := filepath.Join(dir, "jail-snapshots")
	probeSparseHoleDir = func(p string) bool { return p != jailDir }
	state, err := loadState(plan.sandboxDir)
	require.NoError(t, err)
	jailedPlan := dumpPlan{sandboxID: sandboxID, staging: dir, jailed: true}
	fixture.driver.resolveDiffSnapshotParent(&jailedPlan, state, true, "", jailDir)
	require.False(t, jailedPlan.diffMemory)

	// Post-dump pack capacity check must reject high-dirty Diff dumps before pack.
	fixture.driver.snapshotCapacityWait = 1
	fixture.driver.snapshotFree = func(string) int64 { return 100 << 20 }
	err = fixture.driver.ensurePostDumpPackCapacity(context.Background(), dumpPlan{
		staging:              dir,
		diffMemory:           true,
		memoryAllocatedBytes: 512 << 20,
	}, true)
	require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
}

func serveCaptureDevices(t *testing.T, devices []ublkd.Device) string {
	t.Helper()
	// Use a short socket path even when the fixture test name is long.
	dir, err := os.MkdirTemp("", "ublk-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	socket := filepath.Join(dir, "s")
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	server := &http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "devices": devices})
	})}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() { require.NoError(t, server.Close()); require.ErrorIs(t, <-done, http.ErrServerClosed) })
	return socket
}
