package fsimage

import (
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	volumecontract "fast-sandbox/internal/volume/contract"
)

func writeSyntheticExt4(t *testing.T, path string, size int64, incompat, roCompat uint32, magic uint16) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	require.NoError(t, err)
	defer f.Close()
	require.NoError(t, f.Truncate(size))

	var sb [Ext4SuperblockSize]byte
	binary.LittleEndian.PutUint16(sb[ext4MagicOffset:ext4MagicOffset+2], magic)
	binary.LittleEndian.PutUint32(sb[ext4FeatureIncompatOffset:ext4FeatureIncompatOffset+4], incompat)
	binary.LittleEndian.PutUint32(sb[ext4FeatureRoCompatOffset:ext4FeatureRoCompatOffset+4], roCompat)
	orig := uuid.New()
	copy(sb[ext4UUIDOffset:ext4UUIDOffset+ext4UUIDSize], orig[:])
	csum := ^crc32.Checksum(sb[:ext4ChecksumOffset], ext4CRC32CTable)
	binary.LittleEndian.PutUint32(sb[ext4ChecksumOffset:ext4ChecksumOffset+4], csum)

	_, err = f.WriteAt(sb[:], Ext4SuperblockOffset)
	require.NoError(t, err)
}

func TestStampUUIDValidatesFeaturesAndComputesCRC32C(t *testing.T) {
	dir := t.TempDir()
	imgPath := filepath.Join(dir, "disk.ext4")
	writeSyntheticExt4(t, imgPath, 4<<20, ext4FeatureIncompatCsumSeed, ext4FeatureRoCompatMetaCsum, ext4Magic)

	wantUUID := "6f70656e-7361-4e64-826f-782d66736231"
	require.NoError(t, StampUUIDFile(imgPath, wantUUID))

	f, err := os.Open(imgPath)
	require.NoError(t, err)
	defer f.Close()

	gotUUID, err := ReadSuperblockUUID(f)
	require.NoError(t, err)
	assert.Equal(t, wantUUID, gotUUID)

	var sb [Ext4SuperblockSize]byte
	_, err = f.ReadAt(sb[:], Ext4SuperblockOffset)
	require.NoError(t, err)
	wantCsum := ^crc32.Checksum(sb[:ext4ChecksumOffset], ext4CRC32CTable)
	gotCsum := binary.LittleEndian.Uint32(sb[ext4ChecksumOffset : ext4ChecksumOffset+4])
	assert.Equal(t, wantCsum, gotCsum)
}

func TestStampUUIDRejectsInvalidImages(t *testing.T) {
	dir := t.TempDir()
	validUUID := uuid.NewString()

	t.Run("bad magic", func(t *testing.T) {
		p := filepath.Join(dir, "bad-magic.ext4")
		writeSyntheticExt4(t, p, 4<<20, ext4FeatureIncompatCsumSeed, ext4FeatureRoCompatMetaCsum, 0x1234)
		err := StampUUIDFile(p, validUUID)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "magic")
	})

	t.Run("missing csum_seed", func(t *testing.T) {
		p := filepath.Join(dir, "no-seed.ext4")
		writeSyntheticExt4(t, p, 4<<20, 0, ext4FeatureRoCompatMetaCsum, ext4Magic)
		err := StampUUIDFile(p, validUUID)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "CSUM_SEED")
	})

	t.Run("missing metadata_csum", func(t *testing.T) {
		p := filepath.Join(dir, "no-meta-csum.ext4")
		writeSyntheticExt4(t, p, 4<<20, ext4FeatureIncompatCsumSeed, 0, ext4Magic)
		err := StampUUIDFile(p, validUUID)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "METADATA_CSUM")
	})

	t.Run("short image", func(t *testing.T) {
		p := filepath.Join(dir, "short.ext4")
		require.NoError(t, os.WriteFile(p, make([]byte, 512), 0o600))
		err := StampUUIDFile(p, validUUID)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "too small")
	})

	t.Run("invalid uuid", func(t *testing.T) {
		p := filepath.Join(dir, "ok.ext4")
		writeSyntheticExt4(t, p, 4<<20, ext4FeatureIncompatCsumSeed, ext4FeatureRoCompatMetaCsum, ext4Magic)
		err := StampUUIDFile(p, "not-a-uuid")
		require.Error(t, err)
	})
}

func TestStampUUIDRealExt4PassesE2fsck(t *testing.T) {
	mkfsPath, err := exec.LookPath("mkfs.ext4")
	if err != nil {
		t.Skip("mkfs.ext4 not available in PATH")
	}
	e2fsckPath, err := exec.LookPath("e2fsck")
	if err != nil {
		t.Skip("e2fsck not available in PATH")
	}

	ctx := context.Background()
	layout := Layout{Root: t.TempDir()}
	seedSize := int64(64 << 20) // 64 MiB
	opts := ProvisionOptions{
		MkfsPath: mkfsPath,
		Clone: CloneOptions{
			DisableFICLONE:       true,
			DisableCopyFileRange: true,
		},
	}

	require.NoError(t, EnsureSeeds(ctx, layout, NewOFDLocker(), []int64{seedSize}, opts))

	// Exact-size clone + StampUUID -> e2fsck -fn must pass.
	dstExact := filepath.Join(t.TempDir(), "exact.ext4")
	wantUUID := uuid.NewString()
	method, err := ProvisionDisk(ctx, layout, dstExact, seedSize, wantUUID, opts)
	require.NoError(t, err)
	assert.Equal(t, CloneMethodSeekData, method)

	out, err := exec.CommandContext(ctx, e2fsckPath, "-fn", dstExact).CombinedOutput()
	require.NoError(t, err, "e2fsck -fn failed on stamped image: %s", string(out))

	f, err := os.Open(dstExact)
	require.NoError(t, err)
	gotUUID, err := ReadSuperblockUUID(f)
	require.NoError(t, f.Close())
	require.NoError(t, err)
	assert.Equal(t, wantUUID, gotUUID)

	// Arbitrary larger size clone + Truncate + offline resize2fs + StampUUID -> e2fsck -fn.
	if resize2fsPath, lookErr := exec.LookPath("resize2fs"); lookErr == nil {
		opts.Resize2fsPath = resize2fsPath
		dstGrown := filepath.Join(t.TempDir(), "grown.ext4")
		grownUUID := uuid.NewString()
		_, err := ProvisionDisk(ctx, layout, dstGrown, 96<<20, grownUUID, opts)
		require.NoError(t, err)

		out, err := exec.CommandContext(ctx, e2fsckPath, "-fn", dstGrown).CombinedOutput()
		require.NoError(t, err, "e2fsck -fn failed on resized stamped image: %s", string(out))
	}
}

func TestEnsureSeedsAndArbitrarySizeProvisioning(t *testing.T) {
	ctx := context.Background()
	layout := Layout{Root: t.TempDir()}
	var formatted []int64
	var resized []int64

	opts := ProvisionOptions{
		Clone: CloneOptions{
			DisableFICLONE:       true,
			DisableCopyFileRange: true,
		},
		FormatExt4: func(_ context.Context, path string, sizeBytes int64) error {
			formatted = append(formatted, sizeBytes)
			writeSyntheticExt4(t, path, sizeBytes, ext4FeatureIncompatCsumSeed, ext4FeatureRoCompatMetaCsum, ext4Magic)
			return nil
		},
		ResizeExt4: func(_ context.Context, path string, sizeBytes int64) error {
			resized = append(resized, sizeBytes)
			return os.Truncate(path, sizeBytes)
		},
	}

	// Create 8Mi and 32Mi seeds idempotently.
	require.NoError(t, EnsureSeeds(ctx, layout, NewOFDLocker(), []int64{8 << 20, 32 << 20}, opts))
	require.NoError(t, EnsureSeeds(ctx, layout, NewOFDLocker(), []int64{8 << 20, 32 << 20}, opts))
	assert.Equal(t, []int64{8 << 20, 32 << 20}, formatted)

	info, err := os.Stat(layout.SeedPath(8 << 20))
	require.NoError(t, err)
	assert.Equal(t, seedPerm, info.Mode().Perm())

	// Between-tier 20Mi size clones largest seed <= 20Mi (8Mi) and calls ResizeExt4.
	dstMid := filepath.Join(t.TempDir(), "mid.ext4")
	method, err := ProvisionDisk(ctx, layout, dstMid, 20<<20, uuid.NewString(), opts)
	require.NoError(t, err)
	assert.Equal(t, CloneMethodSeekData, method)
	assert.Equal(t, []int64{20 << 20}, resized)
	assert.Len(t, formatted, 2, "must clone seed rather than running mkfs.ext4")

	// Below-smallest-seed 4Mi size formats on demand without calling ResizeExt4.
	dstSmall := filepath.Join(t.TempDir(), "small.ext4")
	_, err = ProvisionDisk(ctx, layout, dstSmall, 4<<20, uuid.NewString(), opts)
	require.NoError(t, err)
	assert.Equal(t, []int64{8 << 20, 32 << 20, 4 << 20}, formatted)
	assert.Len(t, resized, 1)
}

func TestLockersSharedAndExclusiveContention(t *testing.T) {
	for _, locker := range []Locker{NewOFDLocker(), NewFlockLocker()} {
		t.Run(locker.Name(), func(t *testing.T) {
			lockPath := filepath.Join(t.TempDir(), "lock")

			sh1, err := locker.TryLock(lockPath, LockShared)
			require.NoError(t, err)
			sh2, err := locker.TryLock(lockPath, LockShared)
			require.NoError(t, err)

			_, err = locker.TryLock(lockPath, LockExclusive)
			require.ErrorIs(t, err, ErrLockContended)

			require.NoError(t, sh1.Unlock())
			require.NoError(t, sh1.Unlock(), "Unlock must be idempotent")

			// sh2 still blocks exclusive lock.
			_, err = locker.TryLock(lockPath, LockExclusive)
			require.ErrorIs(t, err, ErrLockContended)

			require.NoError(t, sh2.Unlock())

			ex, err := locker.TryLock(lockPath, LockExclusive)
			require.NoError(t, err)

			_, err = locker.TryLock(lockPath, LockShared)
			require.ErrorIs(t, err, ErrLockContended)

			// Blocking Lock succeeds once ex is released asynchronously.
			go func() {
				time.Sleep(15 * time.Millisecond)
				_ = ex.Unlock()
			}()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			ex2, err := locker.Lock(ctx, lockPath, LockExclusive)
			require.NoError(t, err)
			require.NoError(t, ex2.Unlock())
		})
	}
}

func TestFormatAndParseTier(t *testing.T) {
	for _, tc := range []struct {
		size int64
		tier string
	}{
		{size: 1 * gib, tier: "1Gi"},
		{size: 50 * gib, tier: "50Gi"},
		{size: 512 * mib, tier: "512Mi"},
		{size: 64 * kib, tier: "64Ki"},
		{size: 123, tier: "123B"},
	} {
		assert.Equal(t, tc.tier, FormatTier(tc.size))
		parsed, err := ParseTier(tc.tier)
		require.NoError(t, err)
		assert.Equal(t, tc.size, parsed)
	}

	_, err := ParseTier("bad")
	require.Error(t, err)
	_, err = ParseTier("0Gi")
	require.Error(t, err)
}

func newTestStore(t *testing.T, mountPath string, formatErr error) *Store {
	t.Helper()
	store, err := NewStore(StoreConfig{
		DriverKind: "posix",
		MountPath:  mountPath,
		NodeName:   "node-a",
		Locker:     NewOFDLocker(),
		Provision: ProvisionOptions{
			FormatExt4: func(_ context.Context, path string, sizeBytes int64) error {
				if formatErr != nil {
					return formatErr
				}
				writeSyntheticExt4(t, path, sizeBytes, ext4FeatureIncompatCsumSeed, ext4FeatureRoCompatMetaCsum, ext4Magic)
				return nil
			},
			ResizeExt4: func(_ context.Context, path string, sizeBytes int64) error {
				return os.Truncate(path, sizeBytes)
			},
		},
	})
	require.NoError(t, err)
	return store
}

func testIdentity(uid string) fastletapi.SandboxIdentity {
	return fastletapi.SandboxIdentity{
		SandboxUID: uid,
		Namespace:  "default",
		Name:       "sbx-" + uid,
	}
}

func TestPrepareCleansUpOnInvalidRequestAndProvisionError(t *testing.T) {
	ctx := context.Background()
	mountPath := t.TempDir()
	store := newTestStore(t, mountPath, nil)
	defer func() { require.NoError(t, store.Close()) }()

	// Zero size on new claim must fail before creating claimDir.
	_, err := store.Prepare(ctx, testIdentity("u1"), volumecontract.VolumeRequest{
		ClaimName:         "zero-size",
		CreateIfNotExists: true,
		SizeBytes:         0,
	})
	require.ErrorIs(t, err, volumecontract.ErrInvalidVolumeRequest)
	_, statErr := os.Stat(store.Layout().ClaimDir("default", "zero-size"))
	assert.True(t, errors.Is(statErr, os.ErrNotExist), "invalid Prepare must not create orphan claimDir")

	// Invalid UUID must fail before creating claimDir.
	_, err = store.Prepare(ctx, testIdentity("u1"), volumecontract.VolumeRequest{
		ClaimName:         "bad-uuid",
		CreateIfNotExists: true,
		SizeBytes:         4 << 20,
		DefaultFSUUID:     "not-a-uuid",
	})
	require.ErrorIs(t, err, volumecontract.ErrInvalidVolumeRequest)
	_, statErr = os.Stat(store.Layout().ClaimDir("default", "bad-uuid"))
	assert.True(t, errors.Is(statErr, os.ErrNotExist))

	// Provisioning failure must remove newly created lock/leases/claim directories.
	boom := errors.New("mkfs boom")
	failingStore := newTestStore(t, mountPath, boom)
	defer func() { require.NoError(t, failingStore.Close()) }()
	_, err = failingStore.Prepare(ctx, testIdentity("u1"), volumecontract.VolumeRequest{
		ClaimName:         "fail-provision",
		CreateIfNotExists: true,
		SizeBytes:         4 << 20,
	})
	require.ErrorIs(t, err, boom)
	_, statErr = os.Stat(failingStore.Layout().ClaimDir("default", "fail-provision"))
	assert.True(t, errors.Is(statErr, os.ErrNotExist), "failed first-time provision must clean up empty claimDir")
}

func TestReleasePropagatesDiskStatError(t *testing.T) {
	ctx := context.Background()
	mountPath := t.TempDir()
	store := newTestStore(t, mountPath, nil)
	defer func() { require.NoError(t, store.Close()) }()

	owner := testIdentity("stat-u1")
	_, err := store.Prepare(ctx, owner, volumecontract.VolumeRequest{
		ClaimName:         "stat-err",
		SizeBytes:         4 << 20,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)

	// Replace disk.ext4 with a symlink loop so os.Stat returns ELOOP (non-ENOENT).
	diskPath := store.Layout().ClaimDiskPath("default", "stat-err")
	require.NoError(t, os.Remove(diskPath))
	require.NoError(t, os.Symlink(diskPath, diskPath))

	err = store.Release(ctx, owner, "stat-err", volumecontract.ReleaseOptions{})
	require.Error(t, err, "Release must propagate disk stat errors rather than skipping fdatasync")

	// rw.json must remain intact because Release aborted before dropping the lease.
	_, statErr := os.Stat(store.Layout().ClaimRWLeasePath("default", "stat-err"))
	require.NoError(t, statErr)
}

func TestPrepareConcurrentAutoDeleteDoesNotSplitLockInode(t *testing.T) {
	ctx := context.Background()

	t.Run("CreateIfNotExists=false leaves no orphan dir", func(t *testing.T) {
		mountPath := t.TempDir()
		storeA := newTestStore(t, mountPath, nil)
		defer func() { require.NoError(t, storeA.Close()) }()
		storeB := newTestStore(t, mountPath, nil)
		defer func() { require.NoError(t, storeB.Close()) }()

		ownerA := testIdentity("a")
		ownerB := testIdentity("b")
		_, err := storeA.Prepare(ctx, ownerA, volumecontract.VolumeRequest{
			ClaimName:           "race-claim",
			SizeBytes:           4 << 20,
			CreateIfNotExists:   true,
			DeleteOnTermination: true,
		})
		require.NoError(t, err)
		_, err = storeA.SyncPause(ctx, ownerA, "race-claim")
		require.NoError(t, err)

		// Hold leases/.ctl.lock to deterministically stage B behind A's Release.
		ctlLock, err := storeA.Locker().Lock(ctx, storeA.Layout().ClaimLeaseCtlLockPath("default", "race-claim"), LockExclusive)
		require.NoError(t, err)

		errCh := make(chan error, 1)
		go func() {
			_, prepErr := storeB.Prepare(ctx, ownerB, volumecontract.VolumeRequest{
				ClaimName:         "race-claim",
				CreateIfNotExists: false,
			})
			errCh <- prepErr
		}()

		// Give B time to acquire claimDir/lock and block waiting for ctlLock.
		time.Sleep(25 * time.Millisecond)

		// Simulate Release autoDelete rename while holding ctlLock.
		deletingDir := storeA.Layout().ClaimDeletingDir("default", "race-claim", ownerA.SandboxUID)
		require.NoError(t, os.Rename(storeA.Layout().ClaimDir("default", "race-claim"), deletingDir))
		require.NoError(t, ctlLock.Unlock())
		require.NoError(t, os.RemoveAll(deletingDir))

		err = <-errCh
		require.ErrorIs(t, err, volumecontract.ErrVolumeNotFound)
		_, statErr := os.Stat(storeA.Layout().ClaimDir("default", "race-claim"))
		assert.True(t, errors.Is(statErr, os.ErrNotExist), "raced Prepare(CreateIfNotExists=false) must not leave orphan claimDir")
	})

	t.Run("CreateIfNotExists=true holds live lock inode", func(t *testing.T) {
		mountPath := t.TempDir()
		storeA := newTestStore(t, mountPath, nil)
		defer func() { require.NoError(t, storeA.Close()) }()
		storeB := newTestStore(t, mountPath, nil)
		defer func() { require.NoError(t, storeB.Close()) }()

		ownerA := testIdentity("a2")
		ownerB := testIdentity("b2")
		_, err := storeA.Prepare(ctx, ownerA, volumecontract.VolumeRequest{
			ClaimName:           "race-claim2",
			SizeBytes:           4 << 20,
			CreateIfNotExists:   true,
			DeleteOnTermination: true,
		})
		require.NoError(t, err)
		_, err = storeA.SyncPause(ctx, ownerA, "race-claim2")
		require.NoError(t, err)

		ctlLock, err := storeA.Locker().Lock(ctx, storeA.Layout().ClaimLeaseCtlLockPath("default", "race-claim2"), LockExclusive)
		require.NoError(t, err)

		errCh := make(chan error, 1)
		go func() {
			_, prepErr := storeB.Prepare(ctx, ownerB, volumecontract.VolumeRequest{
				ClaimName:         "race-claim2",
				SizeBytes:         4 << 20,
				ReadOnly:          true,
				CreateIfNotExists: true,
			})
			errCh <- prepErr
		}()

		time.Sleep(25 * time.Millisecond)

		deletingDir := storeA.Layout().ClaimDeletingDir("default", "race-claim2", ownerA.SandboxUID)
		require.NoError(t, os.Rename(storeA.Layout().ClaimDir("default", "race-claim2"), deletingDir))
		require.NoError(t, ctlLock.Unlock())
		require.NoError(t, os.RemoveAll(deletingDir))

		require.NoError(t, <-errCh)

		// A third caller attempting an exclusive lock on the recreated claimDir/lock
		// MUST be contended because B re-acquired the lock on the live inode.
		_, lockErr := storeA.Locker().TryLock(storeA.Layout().ClaimLockPath("default", "race-claim2"), LockExclusive)
		require.ErrorIs(t, lockErr, ErrLockContended)
		require.NoError(t, storeB.Release(ctx, ownerB, "race-claim2", volumecontract.ReleaseOptions{}))
	})
}

func TestDeletingDirDoesNotCollideAndRejectsLeadingDot(t *testing.T) {
	layout := Layout{Root: "/mnt"}
	p1 := layout.ClaimDeletingDir("default", "a-b", "c")
	p2 := layout.ClaimDeletingDir("default", "a", "b-c")
	assert.NotEqual(t, p1, p2)

	for _, bad := range []string{"", ".", "..", ".hidden", "a/b", `a\b`, "a\x00b"} {
		require.ErrorIs(t, ValidatePathSegment("claimName", bad), volumecontract.ErrInvalidVolumeRequest)
	}
}

func TestStoreIdempotentPrepareReattachAndCloseFence(t *testing.T) {
	ctx := context.Background()
	mountPath := t.TempDir()
	store := newTestStore(t, mountPath, nil)

	owner := testIdentity("idem-u1")
	prep1, err := store.Prepare(ctx, owner, volumecontract.VolumeRequest{
		ClaimName:         "idem-vol",
		SizeBytes:         8 << 20,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)

	// Idempotent Prepare returns same epoch without double-incrementing.
	prep2, err := store.Prepare(ctx, owner, volumecontract.VolumeRequest{
		ClaimName:         "idem-vol",
		SizeBytes:         8 << 20,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)
	assert.Equal(t, prep1.VolumeEpoch, prep2.VolumeEpoch)

	// Capacity mismatch on already-held Prepare still fails.
	_, err = store.Prepare(ctx, owner, volumecontract.VolumeRequest{
		ClaimName:         "idem-vol",
		SizeBytes:         16 << 20,
		CreateIfNotExists: true,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeCapacityMismatch)

	// Switching readOnly on already-held claim fails with ErrVolumeInUse.
	_, err = store.Prepare(ctx, owner, volumecontract.VolumeRequest{
		ClaimName: "idem-vol",
		ReadOnly:  true,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeInUse)

	// reattachAlreadyHeld enforces expectedEpoch > 0 and matching epoch.
	_, err = store.Recover(ctx, owner, volumecontract.PersistedVolumeAttachment{
		ClaimName:   "idem-vol",
		VolumeEpoch: 0,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeEpochMismatch)

	rec, err := store.Recover(ctx, owner, volumecontract.PersistedVolumeAttachment{
		ClaimName:   "idem-vol",
		VolumeEpoch: prep1.VolumeEpoch,
	})
	require.NoError(t, err)
	assert.Equal(t, prep1.FSUUID, rec.FSUUID)

	// Closing the store fences subsequent Prepare calls.
	require.NoError(t, store.Close())
	_, err = store.Prepare(ctx, owner, volumecontract.VolumeRequest{
		ClaimName: "idem-vol",
	})
	require.ErrorIs(t, err, errStoreClosed)
}

func TestCloneFileDefaultAndZeroSkippingHelpers(t *testing.T) {
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "src.img")
	dstPath := filepath.Join(dir, "dst.img")
	dstZeroPath := filepath.Join(dir, "dst-zero.img")

	const totalSize = 2 << 20
	src, err := os.OpenFile(srcPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	require.NoError(t, err)
	defer src.Close()
	require.NoError(t, src.Truncate(totalSize))
	payload := []byte("clone-payload-check")
	_, err = src.WriteAt(payload, 1<<20)
	require.NoError(t, err)

	dst, err := os.OpenFile(dstPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	require.NoError(t, err)
	defer dst.Close()

	method, err := CloneFile(src, dst, totalSize, CloneOptions{PreferFICLONE: true})
	require.NoError(t, err)
	assert.Contains(t, []CloneMethod{CloneMethodFICLONE, CloneMethodCopyFileRange, CloneMethodSeekData}, method)

	got := make([]byte, len(payload))
	_, err = dst.ReadAt(got, 1<<20)
	require.NoError(t, err)
	assert.Equal(t, payload, got)

	dstZero, err := os.OpenFile(dstZeroPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	require.NoError(t, err)
	defer dstZero.Close()
	require.NoError(t, dstZero.Truncate(totalSize))
	require.NoError(t, copyZeroSkipping(src, dstZero, 0, totalSize, make([]byte, 64<<10)))

	gotZero := make([]byte, len(payload))
	_, err = dstZero.ReadAt(gotZero, 1<<20)
	require.NoError(t, err)
	assert.Equal(t, payload, gotZero)
}

func TestCheckMountIsolated(t *testing.T) {
	dir := t.TempDir()
	sub := filepath.Join(dir, "sub")
	require.NoError(t, os.Mkdir(sub, 0o750))

	isolated, err := CheckMountIsolated(sub)
	require.NoError(t, err)
	assert.False(t, isolated, "ordinary subdirectory shares st_dev with its parent")

	reg := filepath.Join(dir, "file")
	require.NoError(t, os.WriteFile(reg, []byte("x"), 0o600))
	_, err = CheckMountIsolated(reg)
	require.Error(t, err)

	_, err = CheckMountIsolated(filepath.Join(dir, "missing"))
	require.Error(t, err)
}

func TestCleanupEmptyClaimDirDoesNotUnlinkActiveProvisionLocks(t *testing.T) {
	ctx := context.Background()
	mountPath := t.TempDir()

	provisionStarted := make(chan struct{})
	releaseProvision := make(chan struct{})

	storeA, err := NewStore(StoreConfig{
		DriverKind: "posix",
		MountPath:  mountPath,
		NodeName:   "node-a",
		Locker:     NewOFDLocker(),
		Provision: ProvisionOptions{
			FormatExt4: func(_ context.Context, path string, sizeBytes int64) error {
				close(provisionStarted)
				<-releaseProvision
				writeSyntheticExt4(t, path, sizeBytes, ext4FeatureIncompatCsumSeed, ext4FeatureRoCompatMetaCsum, ext4Magic)
				return nil
			},
		},
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, storeA.Close()) }()

	storeB := newTestStore(t, mountPath, nil)
	defer func() { require.NoError(t, storeB.Close()) }()

	ownerA := testIdentity("prov-a")
	prepErrCh := make(chan error, 1)
	go func() {
		_, prepErr := storeA.Prepare(ctx, ownerA, volumecontract.VolumeRequest{
			ClaimName:         "concurrent-prov",
			SizeBytes:         4 << 20,
			CreateIfNotExists: true,
		})
		prepErrCh <- prepErr
	}()

	// Wait until A holds claimDir/lock and leases/.ctl.lock mid-ProvisionDisk
	// (neither disk.ext4 nor meta.json exists yet).
	<-provisionStarted
	lockPath := storeA.Layout().ClaimLockPath("default", "concurrent-prov")
	beforeInfo, err := os.Lstat(lockPath)
	require.NoError(t, err)

	// Concurrent cleanupEmptyClaimDir from another goroutine must abort on lock
	// contention and never unlink A's active lock or .ctl.lock inodes.
	storeB.cleanupEmptyClaimDir("default", "concurrent-prov")

	afterInfo, err := os.Lstat(lockPath)
	require.NoError(t, err)
	assert.True(t, os.SameFile(beforeInfo, afterInfo), "cleanupEmptyClaimDir must not unlink active lock inode")

	close(releaseProvision)
	require.NoError(t, <-prepErrCh)

	// A third caller attempting EX TryLock must still be blocked by A's live lock.
	_, lockErr := storeB.Locker().TryLock(lockPath, LockExclusive)
	require.ErrorIs(t, lockErr, ErrLockContended)
	require.NoError(t, storeA.Release(ctx, ownerA, "concurrent-prov", volumecontract.ReleaseOptions{}))
}
