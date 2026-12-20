// Package drivertest provides the reusable VolumeDriver conformance test suite
// shared across posix and WP-5 drivers (nfs4, juicefs, cephfs), plus a fake
// AttachmentBlockDevice driver for WP-8 VMM integration testing.
package drivertest

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/fsimage"
)

const (
	testNamespace    = "default"
	testNodeA        = "node-a"
	testNodeB        = "node-b"
	claimWS1         = "ws-1"
	claimSharedData  = "shared-data"
	claimRecVol      = "rec-vol"
	claimPauseVol    = "pause-vol"
	claimRecoverVol  = "recover-vol"
	claimAutoDelVol  = "autodel-vol"
	testDiskSize     = 16 << 20 // 16 MiB
	testLargerSize   = 32 << 20 // 32 MiB
	testSmallerSize  = 8 << 20  // 8 MiB
	testSparseOffset = 8 << 20  // 8 MiB into sparse seed
)

// ConformanceHarness wires one VolumeDriver under test for the conformance suite.
type ConformanceHarness struct {
	// NewDriver opens a driver instance targeting mountPath (simulating either a
	// second node or a restarted Fastlet process sharing the same volumeStore).
	NewDriver func(t *testing.T, mountPath string, opts DriverTestOptions) volumecontract.AssembledVolumeBackend
	// SupportsFSImage enables tests that inspect fsimage layout, sparse SEEK_DATA
	// seed cloning, and meta.json.fsUuid decoupling directly on disk.
	SupportsFSImage bool
}

// DriverTestOptions lets the conformance suite customize provisioning hooks
// (for example forcing SEEK_DATA sparse fallback or synthetic ext4 formatting
// when mkfs.ext4 is unavailable on the host).
type DriverTestOptions struct {
	NodeName  string
	Provision fsimage.ProvisionOptions
}

// RunConformanceSuite executes the full OSEP-0037 VolumeDriver conformance
// matrix against any driver implementation.
func RunConformanceSuite(t *testing.T, harness ConformanceHarness) {
	t.Helper()
	require.NotNil(t, harness.NewDriver)

	t.Run("PrepareNewExistingMissingCapacityAndDecoupledUUID", func(t *testing.T) {
		testPrepareLifecycle(t, harness)
	})
	t.Run("RWOROXMutualExclusion", func(t *testing.T) {
		testRWOROXMutualExclusion(t, harness)
	})
	t.Run("NeedsRecoveryBlocksROXUntilRWOMarkMounted", func(t *testing.T) {
		testNeedsRecoveryAndMarkMounted(t, harness)
	})
	t.Run("SyncPauseAndPrepareResumeWithEpochCheck", func(t *testing.T) {
		testSyncPauseAndPrepareResume(t, harness)
	})
	t.Run("RecoverReacquiresLocksAndChecksEpoch", func(t *testing.T) {
		testRecover(t, harness)
	})
	t.Run("ReleaseAutoDeleteHonorsCreatorAndRemainingLeases", func(t *testing.T) {
		testReleaseAutoDelete(t, harness)
	})
	if harness.SupportsFSImage {
		t.Run("SeekDataSparseCopyFallback", func(t *testing.T) {
			testSeekDataFallback(t, harness)
		})
	}
}

// WriteSyntheticExt4Superblock writes a minimal valid ext4 superblock with
// metadata_csum and metadata_csum_seed features enabled so fsimage tests can run
// deterministically even on hosts without mkfs.ext4.
func WriteSyntheticExt4Superblock(path string, sizeBytes int64) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600) //nolint:gosec // test fixture path
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Truncate(sizeBytes); err != nil {
		return err
	}
	var sb [fsimage.Ext4SuperblockSize]byte
	binary.LittleEndian.PutUint16(sb[0x38:0x3A], 0xEF53)
	binary.LittleEndian.PutUint32(sb[0x60:0x64], 0x2000) // EXT4_FEATURE_INCOMPAT_CSUM_SEED
	binary.LittleEndian.PutUint32(sb[0x64:0x68], 0x0400) // EXT4_FEATURE_RO_COMPAT_METADATA_CSUM
	seedUUID := uuid.New()
	copy(sb[0x68:0x78], seedUUID[:])
	csum := ^crc32.Checksum(sb[:0x3FC], crc32.MakeTable(crc32.Castagnoli))
	binary.LittleEndian.PutUint32(sb[0x3FC:0x400], csum)
	if _, err := f.WriteAt(sb[:], fsimage.Ext4SuperblockOffset); err != nil {
		return err
	}
	return fsimage.Fdatasync(f)
}

func syntheticProvisionOptions(cloneOpts fsimage.CloneOptions) fsimage.ProvisionOptions {
	return fsimage.ProvisionOptions{
		Clone: cloneOpts,
		FormatExt4: func(_ context.Context, path string, sizeBytes int64) error {
			return WriteSyntheticExt4Superblock(path, sizeBytes)
		},
		ResizeExt4: func(_ context.Context, path string, sizeBytes int64) error {
			return os.Truncate(path, sizeBytes)
		},
	}
}

func makeIdentity(uid, name string) fastletapi.SandboxIdentity {
	return fastletapi.SandboxIdentity{
		SandboxUID:         uid,
		Namespace:          testNamespace,
		Name:               name,
		InstanceGeneration: 1,
		RuntimeInstanceID:  "rt-" + uid,
		AssignmentAttempt:  1,
		FastletPodUID:      "fastlet-" + uid,
	}
}

func testPrepareLifecycle(t *testing.T, harness ConformanceHarness) {
	ctx := context.Background()
	mountPath := t.TempDir()
	backend := harness.NewDriver(t, mountPath, DriverTestOptions{
		NodeName:  testNodeA,
		Provision: syntheticProvisionOptions(fsimage.CloneOptions{}),
	})
	defer func() { require.NoError(t, backend.Close()) }()

	owner1 := makeIdentity("sbx-1", "sandbox-1")
	owner2 := makeIdentity("sbx-2", "sandbox-2")

	// Missing claim when CreateIfNotExists=false must fail with ErrVolumeNotFound.
	_, err := backend.Driver.Prepare(ctx, owner1, volumecontract.VolumeRequest{
		ClaimName:         "missing-claim",
		CreateIfNotExists: false,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeNotFound)

	// New claim creation stamps DefaultFSUUID and starts at epoch 1.
	initialUUID := uuid.NewString()
	prep1, err := backend.Driver.Prepare(ctx, owner1, volumecontract.VolumeRequest{
		ClaimName:         claimWS1,
		DefaultFSUUID:     initialUUID,
		SizeBytes:         testDiskSize,
		CreateIfNotExists: true,
		CacheType:         volumecontract.CacheTypeUnsafe,
	})
	require.NoError(t, err)
	assert.Equal(t, claimWS1, prep1.ClaimName)
	assert.Equal(t, initialUUID, prep1.FSUUID)
	assert.Equal(t, uint64(1), prep1.VolumeEpoch)
	assert.False(t, prep1.ReadOnly)
	assert.False(t, prep1.NeedsRecovery)
	assert.Equal(t, volumecontract.CacheTypeUnsafe, prep1.CacheType)
	assert.NotEmpty(t, prep1.HostSource)

	if harness.SupportsFSImage {
		f, err := os.Open(prep1.HostSource)
		require.NoError(t, err)
		gotUUID, err := fsimage.ReadSuperblockUUID(f)
		require.NoError(t, f.Close())
		require.NoError(t, err)
		assert.Equal(t, initialUUID, gotUUID)
	}

	require.NoError(t, backend.Driver.Release(ctx, owner1, claimWS1, volumecontract.ReleaseOptions{}))

	// Requesting a larger capacity on an existing claim must fail with capacity mismatch.
	_, err = backend.Driver.Prepare(ctx, owner2, volumecontract.VolumeRequest{
		ClaimName:         claimWS1,
		DefaultFSUUID:     uuid.NewString(),
		SizeBytes:         testLargerSize,
		CreateIfNotExists: true,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeCapacityMismatch)

	// Existing claim with <= size and a DIFFERENT DefaultFSUUID must preserve the
	// authoritative stored FSUUID and increment volumeEpoch.
	prep2, err := backend.Driver.Prepare(ctx, owner2, volumecontract.VolumeRequest{
		ClaimName:         claimWS1,
		DefaultFSUUID:     uuid.NewString(),
		SizeBytes:         testSmallerSize,
		CreateIfNotExists: true,
		CacheType:         volumecontract.CacheTypeWriteback,
	})
	require.NoError(t, err)
	assert.Equal(t, initialUUID, prep2.FSUUID, "durable meta.json.fsUuid must remain authoritative")
	assert.Equal(t, uint64(2), prep2.VolumeEpoch)
	assert.Equal(t, volumecontract.CacheTypeWriteback, prep2.CacheType)

	require.NoError(t, backend.Driver.Release(ctx, owner2, claimWS1, volumecontract.ReleaseOptions{}))
}

func testRWOROXMutualExclusion(t *testing.T, harness ConformanceHarness) {
	ctx := context.Background()
	mountPath := t.TempDir()
	backendA := harness.NewDriver(t, mountPath, DriverTestOptions{
		NodeName:  testNodeA,
		Provision: syntheticProvisionOptions(fsimage.CloneOptions{}),
	})
	defer func() { require.NoError(t, backendA.Close()) }()

	backendB := harness.NewDriver(t, mountPath, DriverTestOptions{
		NodeName:  testNodeB,
		Provision: syntheticProvisionOptions(fsimage.CloneOptions{}),
	})
	defer func() { require.NoError(t, backendB.Close()) }()

	writer := makeIdentity("writer-1", "writer")
	writer2 := makeIdentity("writer-2", "writer-2")
	reader1 := makeIdentity("reader-1", "reader-1")
	reader2 := makeIdentity("reader-2", "reader-2")

	_, err := backendA.Driver.Prepare(ctx, writer, volumecontract.VolumeRequest{
		ClaimName:         claimSharedData,
		DefaultFSUUID:     uuid.NewString(),
		SizeBytes:         testDiskSize,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)

	// Active RWO blocks concurrent RWO and ROX.
	_, err = backendB.Driver.Prepare(ctx, writer2, volumecontract.VolumeRequest{
		ClaimName:         claimSharedData,
		CreateIfNotExists: false,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeInUse)

	_, err = backendB.Driver.Prepare(ctx, reader1, volumecontract.VolumeRequest{
		ClaimName:         claimSharedData,
		ReadOnly:          true,
		CreateIfNotExists: false,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeInUse)

	require.NoError(t, backendA.Driver.Release(ctx, writer, claimSharedData, volumecontract.ReleaseOptions{}))

	// Two concurrent ROX readers must succeed across distinct driver instances.
	ro1, err := backendA.Driver.Prepare(ctx, reader1, volumecontract.VolumeRequest{
		ClaimName: claimSharedData,
		ReadOnly:  true,
	})
	require.NoError(t, err)
	assert.True(t, ro1.ReadOnly)

	ro2, err := backendB.Driver.Prepare(ctx, reader2, volumecontract.VolumeRequest{
		ClaimName: claimSharedData,
		ReadOnly:  true,
	})
	require.NoError(t, err)
	assert.True(t, ro2.ReadOnly)
	assert.Equal(t, ro1.FSUUID, ro2.FSUUID)

	// Active ROX readers block RWO.
	_, err = backendA.Driver.Prepare(ctx, writer2, volumecontract.VolumeRequest{
		ClaimName: claimSharedData,
		ReadOnly:  false,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeInUse)

	// Releasing one ROX reader still leaves the second blocking RWO.
	require.NoError(t, backendA.Driver.Release(ctx, reader1, claimSharedData, volumecontract.ReleaseOptions{}))
	_, err = backendA.Driver.Prepare(ctx, writer2, volumecontract.VolumeRequest{
		ClaimName: claimSharedData,
		ReadOnly:  false,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeInUse)

	// Releasing the last ROX reader unblocks RWO.
	require.NoError(t, backendB.Driver.Release(ctx, reader2, claimSharedData, volumecontract.ReleaseOptions{}))
	rw, err := backendA.Driver.Prepare(ctx, writer2, volumecontract.VolumeRequest{
		ClaimName: claimSharedData,
		ReadOnly:  false,
	})
	require.NoError(t, err)
	assert.False(t, rw.ReadOnly)
	require.NoError(t, backendA.Driver.Release(ctx, writer2, claimSharedData, volumecontract.ReleaseOptions{}))
}

func testNeedsRecoveryAndMarkMounted(t *testing.T, harness ConformanceHarness) {
	ctx := context.Background()
	mountPath := t.TempDir()
	backend := harness.NewDriver(t, mountPath, DriverTestOptions{
		NodeName:  testNodeA,
		Provision: syntheticProvisionOptions(fsimage.CloneOptions{}),
	})
	defer func() { require.NoError(t, backend.Close()) }()

	writer1 := makeIdentity("w1", "writer-1")
	reader1 := makeIdentity("r1", "reader-1")
	writer2 := makeIdentity("w2", "writer-2")

	_, err := backend.Driver.Prepare(ctx, writer1, volumecontract.VolumeRequest{
		ClaimName:         claimRecVol,
		DefaultFSUUID:     uuid.NewString(),
		SizeBytes:         testDiskSize,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)

	// Simulate unmount timeout during RWO teardown -> sets needsRecovery=true.
	require.NoError(t, backend.Driver.Release(ctx, writer1, claimRecVol, volumecontract.ReleaseOptions{
		NeedsRecovery: true,
	}))

	// ROX must fail closed while needsRecovery=true.
	_, err = backend.Driver.Prepare(ctx, reader1, volumecontract.VolumeRequest{
		ClaimName: claimRecVol,
		ReadOnly:  true,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeInUse)
	require.ErrorIs(t, err, volumecontract.ErrVolumeRecoveryRequired)

	// RWO attach succeeds with NeedsRecovery=true.
	prepRW, err := backend.Driver.Prepare(ctx, writer2, volumecontract.VolumeRequest{
		ClaimName: claimRecVol,
		ReadOnly:  false,
	})
	require.NoError(t, err)
	assert.True(t, prepRW.NeedsRecovery)

	// MarkMounted clears needsRecovery on RWO.
	require.NoError(t, backend.Driver.MarkMounted(ctx, writer2, claimRecVol))
	require.NoError(t, backend.Driver.Release(ctx, writer2, claimRecVol, volumecontract.ReleaseOptions{}))

	// Now ROX succeeds and reports NeedsRecovery=false.
	prepRO, err := backend.Driver.Prepare(ctx, reader1, volumecontract.VolumeRequest{
		ClaimName: claimRecVol,
		ReadOnly:  true,
	})
	require.NoError(t, err)
	assert.False(t, prepRO.NeedsRecovery)

	// Even if needsRecovery were present on disk during an ROX mount, ROX
	// MarkMounted must never clear it.
	if harness.SupportsFSImage {
		metaPath := fsimage.Layout{Root: mountPath}.ClaimMetaPath(testNamespace, claimRecVol)
		meta, err := fsimage.ReadMeta(metaPath)
		require.NoError(t, err)
		meta.NeedsRecovery = true
		require.NoError(t, fsimage.WriteMeta(metaPath, meta))

		require.NoError(t, backend.Driver.MarkMounted(ctx, reader1, claimRecVol))
		after, err := fsimage.ReadMeta(metaPath)
		require.NoError(t, err)
		assert.True(t, after.NeedsRecovery, "ROX MarkMounted must never clear needsRecovery")
	}
	require.NoError(t, backend.Driver.Release(ctx, reader1, claimRecVol, volumecontract.ReleaseOptions{}))
}

func testSyncPauseAndPrepareResume(t *testing.T, harness ConformanceHarness) {
	ctx := context.Background()
	mountPath := t.TempDir()
	backendA := harness.NewDriver(t, mountPath, DriverTestOptions{
		NodeName:  testNodeA,
		Provision: syntheticProvisionOptions(fsimage.CloneOptions{}),
	})
	defer func() { require.NoError(t, backendA.Close()) }()

	backendB := harness.NewDriver(t, mountPath, DriverTestOptions{
		NodeName:  testNodeB,
		Provision: syntheticProvisionOptions(fsimage.CloneOptions{}),
	})
	defer func() { require.NoError(t, backendB.Close()) }()

	owner := makeIdentity("pause-sbx", "pause-sandbox")
	other := makeIdentity("other-sbx", "other-sandbox")

	prep, err := backendA.Driver.Prepare(ctx, owner, volumecontract.VolumeRequest{
		ClaimName:         claimPauseVol,
		DefaultFSUUID:     uuid.NewString(),
		SizeBytes:         testDiskSize,
		CreateIfNotExists: true,
		CacheType:         volumecontract.CacheTypeWriteback,
	})
	require.NoError(t, err)

	paused, err := backendA.Driver.SyncPause(ctx, owner, claimPauseVol)
	require.NoError(t, err)
	assert.Equal(t, claimPauseVol, paused.ClaimName)
	assert.Equal(t, prep.FSUUID, paused.FSUUID)
	assert.Equal(t, prep.VolumeEpoch, paused.VolumeEpoch)
	assert.Equal(t, volumecontract.CacheTypeWriteback, paused.CacheType)

	// Retrying a completed SyncPause with the same identity is idempotent.
	pausedRetry, err := backendA.Driver.SyncPause(ctx, owner, claimPauseVol)
	require.NoError(t, err)
	assert.Equal(t, paused, pausedRetry)

	// While paused, another sandbox must still be rejected by durable lease.
	_, err = backendB.Driver.Prepare(ctx, other, volumecontract.VolumeRequest{
		ClaimName: claimPauseVol,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeInUse)

	// PrepareResume with wrong epoch must fail closed.
	staleHandle := paused
	staleHandle.VolumeEpoch = paused.VolumeEpoch + 99
	_, err = backendB.Driver.PrepareResume(ctx, owner, staleHandle)
	require.ErrorIs(t, err, volumecontract.ErrVolumeEpochMismatch)

	// PrepareResume with mismatched or empty FSUUID must fail closed.
	wrongUUIDHandle := paused
	wrongUUIDHandle.FSUUID = uuid.NewString()
	_, err = backendB.Driver.PrepareResume(ctx, owner, wrongUUIDHandle)
	require.ErrorIs(t, err, volumecontract.ErrVolumeFSUUIDMismatch)

	emptyUUIDHandle := paused
	emptyUUIDHandle.FSUUID = ""
	_, err = backendB.Driver.PrepareResume(ctx, owner, emptyUUIDHandle)
	require.ErrorIs(t, err, volumecontract.ErrVolumeFSUUIDMismatch)

	// PrepareResume with equal (InstanceGeneration, AssignmentAttempt) but a
	// conflicting RuntimeInstanceID or FastletPodUID must be fenced.
	conflictingPod := owner
	conflictingPod.RuntimeInstanceID = "rt-hijack"
	conflictingPod.FastletPodUID = "pod-hijack"
	_, err = backendB.Driver.PrepareResume(ctx, conflictingPod, paused)
	require.ErrorIs(t, err, volumecontract.ErrVolumeIdentityFenced)

	// Cross-node PrepareResume under a newer InstanceGeneration succeeds on backendB.
	resumedOwner := owner
	resumedOwner.InstanceGeneration = owner.InstanceGeneration + 1
	resumedOwner.AssignmentAttempt = owner.AssignmentAttempt + 1
	resumedOwner.RuntimeInstanceID = "rt-resumed-" + owner.SandboxUID
	resumedOwner.FastletPodUID = "fastlet-node-b"

	resumed, err := backendB.Driver.PrepareResume(ctx, resumedOwner, paused)
	require.NoError(t, err)
	assert.Equal(t, prep.FSUUID, resumed.FSUUID)
	assert.Equal(t, prep.VolumeEpoch, resumed.VolumeEpoch)
	assert.Equal(t, volumecontract.CacheTypeWriteback, resumed.CacheType)

	// Delayed Release/MarkMounted/SyncPause carrying the stale generation-1
	// identity must be fenced and must not remove the resumed lease or claim.
	err = backendA.Driver.Release(ctx, owner, claimPauseVol, volumecontract.ReleaseOptions{
		DeleteOnTermination: true,
		NeedsRecovery:       true,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeIdentityFenced)

	err = backendB.Driver.Release(ctx, owner, claimPauseVol, volumecontract.ReleaseOptions{
		DeleteOnTermination: true,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeIdentityFenced)

	err = backendB.Driver.MarkMounted(ctx, owner, claimPauseVol)
	require.ErrorIs(t, err, volumecontract.ErrVolumeIdentityFenced)

	_, err = backendB.Driver.SyncPause(ctx, owner, claimPauseVol)
	require.ErrorIs(t, err, volumecontract.ErrVolumeIdentityFenced)

	require.NoError(t, backendB.Driver.MarkMounted(ctx, resumedOwner, claimPauseVol))
	require.NoError(t, backendB.Driver.Release(ctx, resumedOwner, claimPauseVol, volumecontract.ReleaseOptions{}))

	// ROX pause/resume: paused ROX lease still blocks RWO until resumed and released.
	roOwner := makeIdentity("pause-ro-sbx", "pause-ro-sandbox")
	roPrep, err := backendA.Driver.Prepare(ctx, roOwner, volumecontract.VolumeRequest{
		ClaimName: claimPauseVol,
		ReadOnly:  true,
	})
	require.NoError(t, err)
	roPaused, err := backendA.Driver.SyncPause(ctx, roOwner, claimPauseVol)
	require.NoError(t, err)
	assert.True(t, roPaused.ReadOnly)
	assert.Equal(t, roPrep.VolumeEpoch, roPaused.VolumeEpoch)

	_, err = backendB.Driver.Prepare(ctx, other, volumecontract.VolumeRequest{
		ClaimName: claimPauseVol,
		ReadOnly:  false,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeInUse)

	roResumed, err := backendB.Driver.PrepareResume(ctx, roOwner, roPaused)
	require.NoError(t, err)
	assert.True(t, roResumed.ReadOnly)
	assert.Equal(t, roPrep.FSUUID, roResumed.FSUUID)

	// Cross-store replay of PrepareResume with a newer fence against an already
	// Running ROX lease must be fenced rather than overwriting backendB's lease.
	roHijack := roOwner
	roHijack.InstanceGeneration = roOwner.InstanceGeneration + 1
	roHijack.AssignmentAttempt = roOwner.AssignmentAttempt + 1
	roHijack.RuntimeInstanceID = "rt-ro-hijack"
	roHijack.FastletPodUID = "pod-a"
	_, err = backendA.Driver.PrepareResume(ctx, roHijack, roPaused)
	require.ErrorIs(t, err, volumecontract.ErrVolumeIdentityFenced)

	require.NoError(t, backendB.Driver.MarkMounted(ctx, roOwner, claimPauseVol))
	require.NoError(t, backendB.Driver.Release(ctx, roOwner, claimPauseVol, volumecontract.ReleaseOptions{}))
}

func testRecover(t *testing.T, harness ConformanceHarness) {
	ctx := context.Background()
	mountPath := t.TempDir()
	backendOld := harness.NewDriver(t, mountPath, DriverTestOptions{
		NodeName:  testNodeA,
		Provision: syntheticProvisionOptions(fsimage.CloneOptions{}),
	})

	owner := makeIdentity("recover-sbx", "recover-sandbox")
	other := makeIdentity("other-sbx", "other-sandbox")

	prep, err := backendOld.Driver.Prepare(ctx, owner, volumecontract.VolumeRequest{
		ClaimName:         claimRecoverVol,
		DefaultFSUUID:     uuid.NewString(),
		SizeBytes:         testDiskSize,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)

	// Simulate in-place Fastlet restart: old process closes fds (locks released)
	// without calling Release (durable leases remain intact).
	require.NoError(t, backendOld.Close())

	backendNew := harness.NewDriver(t, mountPath, DriverTestOptions{
		NodeName:  testNodeA,
		Provision: syntheticProvisionOptions(fsimage.CloneOptions{}),
	})
	defer func() { require.NoError(t, backendNew.Close()) }()

	// Wrong FSUUID fails recovery.
	_, err = backendNew.Driver.Recover(ctx, owner, volumecontract.PersistedVolumeAttachment{
		ClaimName:   claimRecoverVol,
		HostSource:  prep.HostSource,
		Kind:        prep.Kind,
		FSUUID:      uuid.NewString(),
		ReadOnly:    prep.ReadOnly,
		CacheType:   prep.CacheType,
		VolumeEpoch: prep.VolumeEpoch,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeFSUUIDMismatch)

	// Wrong epoch fails recovery.
	_, err = backendNew.Driver.Recover(ctx, owner, volumecontract.PersistedVolumeAttachment{
		ClaimName:   claimRecoverVol,
		HostSource:  prep.HostSource,
		Kind:        prep.Kind,
		FSUUID:      prep.FSUUID,
		ReadOnly:    prep.ReadOnly,
		CacheType:   prep.CacheType,
		VolumeEpoch: prep.VolumeEpoch + 1,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeEpochMismatch)

	// Matching epoch re-acquires data-plane lock and restores PreparedVolume.
	recovered, err := backendNew.Driver.Recover(ctx, owner, volumecontract.PersistedVolumeAttachment{
		ClaimName:   claimRecoverVol,
		HostSource:  prep.HostSource,
		Kind:        prep.Kind,
		FSUUID:      prep.FSUUID,
		ReadOnly:    prep.ReadOnly,
		CacheType:   prep.CacheType,
		VolumeEpoch: prep.VolumeEpoch,
	})
	require.NoError(t, err)
	assert.Equal(t, prep.FSUUID, recovered.FSUUID)
	assert.Equal(t, prep.VolumeEpoch, recovered.VolumeEpoch)

	// Recovered lock must block another sandbox from preparing the same claim.
	_, err = backendNew.Driver.Prepare(ctx, other, volumecontract.VolumeRequest{
		ClaimName: claimRecoverVol,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeInUse)

	require.NoError(t, backendNew.Driver.Release(ctx, owner, claimRecoverVol, volumecontract.ReleaseOptions{}))
}

func testReleaseAutoDelete(t *testing.T, harness ConformanceHarness) {
	ctx := context.Background()
	mountPath := t.TempDir()
	backend := harness.NewDriver(t, mountPath, DriverTestOptions{
		NodeName:  testNodeA,
		Provision: syntheticProvisionOptions(fsimage.CloneOptions{}),
	})
	defer func() { require.NoError(t, backend.Close()) }()

	creator := makeIdentity("creator-uid", "creator")
	borrower := makeIdentity("borrower-uid", "borrower")

	// Creator creates claim with DeleteOnTermination=false initially.
	_, err := backend.Driver.Prepare(ctx, creator, volumecontract.VolumeRequest{
		ClaimName:           claimAutoDelVol,
		DefaultFSUUID:       uuid.NewString(),
		SizeBytes:           testDiskSize,
		CreateIfNotExists:   true,
		DeleteOnTermination: false,
	})
	require.NoError(t, err)
	require.NoError(t, backend.Driver.Release(ctx, creator, claimAutoDelVol, volumecontract.ReleaseOptions{}))

	// Non-creator attaches and releases with DeleteOnTermination=true: must NOT delete!
	_, err = backend.Driver.Prepare(ctx, borrower, volumecontract.VolumeRequest{
		ClaimName:           claimAutoDelVol,
		DeleteOnTermination: true,
	})
	require.NoError(t, err)
	require.NoError(t, backend.Driver.Release(ctx, borrower, claimAutoDelVol, volumecontract.ReleaseOptions{
		DeleteOnTermination: true,
	}))

	// Claim must still exist for creator to re-attach.
	// Attach both creator and borrower as ROX: creator releasing while borrower
	// still holds an ROX lease must NOT delete the claim.
	_, err = backend.Driver.Prepare(ctx, creator, volumecontract.VolumeRequest{
		ClaimName:         claimAutoDelVol,
		ReadOnly:          true,
		CreateIfNotExists: false,
	})
	require.NoError(t, err)
	_, err = backend.Driver.Prepare(ctx, borrower, volumecontract.VolumeRequest{
		ClaimName:         claimAutoDelVol,
		ReadOnly:          true,
		CreateIfNotExists: false,
	})
	require.NoError(t, err)
	require.NoError(t, backend.Driver.Release(ctx, creator, claimAutoDelVol, volumecontract.ReleaseOptions{
		DeleteOnTermination: true,
	}))
	require.NoError(t, backend.Driver.Release(ctx, borrower, claimAutoDelVol, volumecontract.ReleaseOptions{}))

	// Creator re-attaches as the sole holder and releases with DeleteOnTermination=true
	// -> claim is deleted atomically.
	_, err = backend.Driver.Prepare(ctx, creator, volumecontract.VolumeRequest{
		ClaimName:         claimAutoDelVol,
		CreateIfNotExists: false,
	})
	require.NoError(t, err)

	require.NoError(t, backend.Driver.Release(ctx, creator, claimAutoDelVol, volumecontract.ReleaseOptions{
		DeleteOnTermination: true,
	}))

	// Claim must now be gone, and no .deleting-* leftovers may remain.
	_, err = backend.Driver.Prepare(ctx, borrower, volumecontract.VolumeRequest{
		ClaimName:         claimAutoDelVol,
		CreateIfNotExists: false,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeNotFound)

	if harness.SupportsFSImage {
		entries, err := os.ReadDir(fsimage.Layout{Root: mountPath}.NamespaceDir(testNamespace))
		require.NoError(t, err)
		assert.Empty(t, entries, "autoDelete must leave no claim or .deleting-* directories behind")
	}

	// Idempotent second Release succeeds cleanly.
	require.NoError(t, backend.Driver.Release(ctx, creator, claimAutoDelVol, volumecontract.ReleaseOptions{
		DeleteOnTermination: true,
	}))
}

func testSeekDataFallback(t *testing.T, harness ConformanceHarness) {
	ctx := context.Background()
	mountPath := t.TempDir()
	layout := fsimage.Layout{Root: mountPath}

	require.NoError(t, os.MkdirAll(layout.SeedsDir(), 0o750))
	seedPath := layout.SeedPath(testDiskSize)
	require.NoError(t, WriteSyntheticExt4Superblock(seedPath, testDiskSize))

	// Write a distinctive marker far into the sparse seed so we verify SEEK_DATA
	// preserves distant allocated extents across a multi-MiB hole.
	marker := []byte("OSEP-0037-SPARSE-EXTENT-MARKER")
	f, err := os.OpenFile(seedPath, os.O_RDWR, 0) //nolint:gosec // test fixture path
	require.NoError(t, err)
	_, err = f.WriteAt(marker, testSparseOffset)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	require.NoError(t, os.Chmod(seedPath, 0o444))

	backend := harness.NewDriver(t, mountPath, DriverTestOptions{
		NodeName: testNodeA,
		Provision: syntheticProvisionOptions(fsimage.CloneOptions{
			DisableFICLONE:       true,
			DisableCopyFileRange: true,
		}),
	})
	defer func() { require.NoError(t, backend.Close()) }()

	owner := makeIdentity("sparse-uid", "sparse-sbx")
	wantUUID := uuid.NewString()
	prep, err := backend.Driver.Prepare(ctx, owner, volumecontract.VolumeRequest{
		ClaimName:         "sparse-vol",
		DefaultFSUUID:     wantUUID,
		SizeBytes:         testDiskSize,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)

	info, err := os.Stat(prep.HostSource)
	require.NoError(t, err)
	assert.Equal(t, int64(testDiskSize), info.Size())

	cloned, err := os.Open(prep.HostSource) //nolint:gosec // test output path
	require.NoError(t, err)
	defer cloned.Close()

	gotUUID, err := fsimage.ReadSuperblockUUID(cloned)
	require.NoError(t, err)
	assert.Equal(t, wantUUID, gotUUID)

	gotMarker := make([]byte, len(marker))
	_, err = cloned.ReadAt(gotMarker, testSparseOffset)
	require.NoError(t, err)
	assert.Equal(t, marker, gotMarker)

	// Confirm the hole region before the marker reads back as zeros.
	holeSample := make([]byte, 4096)
	_, err = cloned.ReadAt(holeSample, 4<<20)
	require.NoError(t, err)
	assert.Equal(t, make([]byte, 4096), holeSample)

	require.NoError(t, backend.Driver.Release(ctx, owner, "sparse-vol", volumecontract.ReleaseOptions{}))
}
