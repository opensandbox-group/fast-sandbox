package fsimage

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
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
	_, err = ParseTier("-5Gi")
	require.Error(t, err)
	_, err = ParseTier("9000000000Gi")
	require.Error(t, err, "int64 multiplication overflow must be rejected")
	_, err = ParseTier("9000000000000Mi")
	require.Error(t, err, "int64 multiplication overflow must be rejected")
	_, err = ParseTier("9223372036854775807Ki")
	require.Error(t, err, "int64 multiplication overflow must be rejected")
	maxBytes, err := ParseTier(fmt.Sprintf("%dB", math.MaxInt64))
	require.NoError(t, err)
	assert.Equal(t, int64(math.MaxInt64), maxBytes)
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
		SandboxUID:         uid,
		Namespace:          "default",
		Name:               "sbx-" + uid,
		InstanceGeneration: 1,
		AssignmentAttempt:  1,
		RuntimeInstanceID:  "rt-" + uid + "-g1",
		FastletPodUID:      "pod-a",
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

func TestPrepareDiscardsNewClaimWhenLeaseWriteFails(t *testing.T) {
	for _, readOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("readOnly=%v", readOnly), func(t *testing.T) {
			ctx := context.Background()
			store := newTestStore(t, t.TempDir(), nil)
			defer func() { require.NoError(t, store.Close()) }()
			layout := store.Layout()
			owner := testIdentity("creator")
			req := volumecontract.VolumeRequest{
				ClaimName:           "fresh",
				SizeBytes:           4 << 20,
				ReadOnly:            readOnly,
				CreateIfNotExists:   true,
				DeleteOnTermination: true,
			}

			// A directory in place of the lease file fails the atomic rename.
			leasePath := layout.ClaimRWLeasePath("default", "fresh")
			if readOnly {
				leasePath = layout.ClaimROLeasePath("default", "fresh", owner.SandboxUID)
			}
			require.NoError(t, os.MkdirAll(leasePath, dirPerm))

			_, err := store.Prepare(ctx, owner, req)
			require.Error(t, err)
			require.NoFileExists(t, layout.ClaimDiskPath("default", "fresh"))
			require.NoFileExists(t, layout.ClaimMetaPath("default", "fresh"))
			require.NoError(t, store.Release(ctx, owner, "fresh", volumecontract.ReleaseOptions{DeleteOnTermination: true}))

			// The next Sandbox owns the claim it creates, so its Release deletes it.
			require.NoError(t, os.Remove(leasePath))
			next := testIdentity("next")
			_, err = store.Prepare(ctx, next, req)
			require.NoError(t, err)
			require.NoError(t, store.Release(ctx, next, "fresh", volumecontract.ReleaseOptions{DeleteOnTermination: true}))
			require.NoDirExists(t, layout.ClaimDir("default", "fresh"))
		})
	}
}

func TestPrepareKeepsExistingClaimWhenLeaseWriteFails(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, t.TempDir(), nil)
	defer func() { require.NoError(t, store.Close()) }()
	layout := store.Layout()
	req := volumecontract.VolumeRequest{ClaimName: "kept", SizeBytes: 4 << 20, CreateIfNotExists: true}

	creator := testIdentity("creator")
	_, err := store.Prepare(ctx, creator, req)
	require.NoError(t, err)
	require.NoError(t, store.Release(ctx, creator, "kept", volumecontract.ReleaseOptions{}))
	require.NoError(t, os.Mkdir(layout.ClaimRWLeasePath("default", "kept"), dirPerm))

	_, err = store.Prepare(ctx, testIdentity("next"), req)
	require.Error(t, err)
	require.FileExists(t, layout.ClaimDiskPath("default", "kept"))
	require.FileExists(t, layout.ClaimMetaPath("default", "kept"))
}

func TestDiscardUnleasedClaimKeepsLeasedClaim(t *testing.T) {
	ctx := context.Background()
	store := newTestStore(t, t.TempDir(), nil)
	defer func() { require.NoError(t, store.Close()) }()
	owner := testIdentity("creator")
	_, err := store.Prepare(ctx, owner, volumecontract.VolumeRequest{ClaimName: "leased", SizeBytes: 4 << 20, CreateIfNotExists: true})
	require.NoError(t, err)

	require.NoError(t, store.discardUnleasedClaim("default", "leased"))
	require.FileExists(t, store.Layout().ClaimDiskPath("default", "leased"))
	require.FileExists(t, store.Layout().ClaimMetaPath("default", "leased"))
	require.NoError(t, store.Release(ctx, owner, "leased", volumecontract.ReleaseOptions{}))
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

func TestReleaseFailsWhileMountIsNotReady(t *testing.T) {
	ctx := context.Background()
	parent := t.TempDir()
	mountPath := filepath.Join(parent, "mnt")
	require.NoError(t, os.Mkdir(mountPath, 0o755))
	store := newTestStore(t, mountPath, nil)
	defer func() { require.NoError(t, store.Close()) }()

	owner := testIdentity("unmounted-u1")
	_, err := store.Prepare(ctx, owner, volumecontract.VolumeRequest{
		ClaimName:         "unmounted",
		SizeBytes:         4 << 20,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)

	// The shared filesystem goes away and exposes an empty mountpoint, where
	// every claim looks missing.
	mounted := filepath.Join(parent, "mnt-shared")
	require.NoError(t, os.Rename(mountPath, mounted))
	require.NoError(t, os.Mkdir(mountPath, 0o755))
	store.checkMountReady = func() error { return errors.New("volume store is not mounted") }

	err = store.Release(ctx, owner, "unmounted", volumecontract.ReleaseOptions{NeedsRecovery: true})
	require.ErrorContains(t, err, "volume store is not mounted")

	// A claim this store never got to hold, like one whose Prepare failed the
	// same mount check, still rolls back cleanly.
	other := testIdentity("unmounted-u2")
	_, err = store.Prepare(ctx, other, volumecontract.VolumeRequest{ClaimName: "other", SizeBytes: 4 << 20, CreateIfNotExists: true})
	require.ErrorContains(t, err, "volume store is not mounted")
	require.NoError(t, store.Release(ctx, other, "other", volumecontract.ReleaseOptions{}))

	// Once the mount is back, a retry releases the lease and records recovery.
	require.NoError(t, os.Remove(mountPath))
	require.NoError(t, os.Rename(mounted, mountPath))
	store.checkMountReady = nil
	require.NoError(t, store.Release(ctx, owner, "unmounted", volumecontract.ReleaseOptions{NeedsRecovery: true}))
	_, statErr := os.Stat(store.Layout().ClaimRWLeasePath("default", "unmounted"))
	require.ErrorIs(t, statErr, os.ErrNotExist)
	meta, err := ReadMeta(store.Layout().ClaimMetaPath("default", "unmounted"))
	require.NoError(t, err)
	assert.True(t, meta.NeedsRecovery)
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
	assert.NotEqual(t, ClaimDeletingPrefix("a-b", "c"), ClaimDeletingPrefix("a", "b-c"))

	// Long claimName (200 chars) + UUID (36 chars) must still stay well below 255-byte NAME_MAX.
	longClaim := strings.Repeat("a", 200)
	longDel := layout.ClaimDeletingDir("default", longClaim, uuid.NewString())
	assert.LessOrEqual(t, len(filepath.Base(longDel)), maxPathSegmentBytes)

	for _, bad := range []string{"", ".", "..", ".hidden", "a/b", `a\b`, "a\x00b", strings.Repeat("x", 256)} {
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

	// reattachAlreadyHeld enforces expectedFSUUID and expectedEpoch > 0.
	_, err = store.Recover(ctx, owner, volumecontract.PersistedVolumeAttachment{
		ClaimName:   "idem-vol",
		FSUUID:      uuid.NewString(),
		VolumeEpoch: prep1.VolumeEpoch,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeFSUUIDMismatch)

	_, err = store.Recover(ctx, owner, volumecontract.PersistedVolumeAttachment{
		ClaimName:   "idem-vol",
		FSUUID:      prep1.FSUUID,
		VolumeEpoch: 0,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeEpochMismatch)

	rec, err := store.Recover(ctx, owner, volumecontract.PersistedVolumeAttachment{
		ClaimName:   "idem-vol",
		FSUUID:      prep1.FSUUID,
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

func TestStaleIdentityReleaseFencedAcrossResumeWithAutoDelete(t *testing.T) {
	ctx := context.Background()
	mountPath := t.TempDir()
	storeA := newTestStore(t, mountPath, nil)
	defer func() { require.NoError(t, storeA.Close()) }()
	storeB := newTestStore(t, mountPath, nil)
	defer func() { require.NoError(t, storeB.Close()) }()

	gen1 := testIdentity("fence-uid")
	gen2 := gen1
	gen2.InstanceGeneration = 2
	gen2.AssignmentAttempt = 2
	gen2.RuntimeInstanceID = "rt-fence-uid-g2"
	gen2.FastletPodUID = "pod-b"

	// Create an autoDelete claim under gen1, pause, and resume under gen2.
	_, err := storeA.Prepare(ctx, gen1, volumecontract.VolumeRequest{
		ClaimName:           "fenced-auto",
		SizeBytes:           4 << 20,
		CreateIfNotExists:   true,
		DeleteOnTermination: true,
	})
	require.NoError(t, err)

	paused, err := storeA.SyncPause(ctx, gen1, "fenced-auto")
	require.NoError(t, err)

	_, err = storeB.PrepareResume(ctx, gen2, paused)
	require.NoError(t, err)

	// Stale gen1 Release on either store must fail with ErrVolumeIdentityFenced
	// and preserve disk.ext4, meta.json, rw.json, and gen2's active lock.
	err = storeA.Release(ctx, gen1, "fenced-auto", volumecontract.ReleaseOptions{
		DeleteOnTermination: true,
		NeedsRecovery:       true,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeIdentityFenced)

	err = storeB.Release(ctx, gen1, "fenced-auto", volumecontract.ReleaseOptions{
		DeleteOnTermination: true,
		NeedsRecovery:       true,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeIdentityFenced)

	_, statErr := os.Stat(storeB.Layout().ClaimDiskPath("default", "fenced-auto"))
	require.NoError(t, statErr, "stale Release must not delete disk.ext4")
	meta, err := ReadMeta(storeB.Layout().ClaimMetaPath("default", "fenced-auto"))
	require.NoError(t, err)
	assert.False(t, meta.NeedsRecovery, "stale Release must not mutate needsRecovery")

	// Another sandbox must still be blocked by gen2's live lock.
	_, err = storeA.Prepare(ctx, testIdentity("other"), volumecontract.VolumeRequest{
		ClaimName: "fenced-auto",
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeInUse)

	// Valid gen2 Release succeeds and honors autoDelete.
	require.NoError(t, storeB.Release(ctx, gen2, "fenced-auto", volumecontract.ReleaseOptions{
		DeleteOnTermination: true,
	}))
	_, statErr = os.Stat(storeB.Layout().ClaimDir("default", "fenced-auto"))
	assert.True(t, errors.Is(statErr, os.ErrNotExist))
}

func TestInterruptedClaimCreationSelfHeals(t *testing.T) {
	ctx := context.Background()

	t.Run("meta.json plus matching disk.ext4.tmp promotes staged image", func(t *testing.T) {
		mountPath := t.TempDir()
		store := newTestStore(t, mountPath, nil)
		defer func() { require.NoError(t, store.Close()) }()

		claimDir := store.Layout().ClaimDir("default", "staged-meta")
		require.NoError(t, os.MkdirAll(claimDir, dirPerm))
		wantUUID := uuid.NewString()
		tmpDisk := store.Layout().ClaimDiskPath("default", "staged-meta") + ".tmp"
		writeSyntheticExt4(t, tmpDisk, 4<<20, ext4FeatureIncompatCsumSeed, ext4FeatureRoCompatMetaCsum, ext4Magic)
		require.NoError(t, StampUUIDFile(tmpDisk, wantUUID))
		require.NoError(t, WriteMeta(store.Layout().ClaimMetaPath("default", "staged-meta"), ClaimMeta{
			SchemaVersion:       MetaSchemaVersion,
			FSUUID:              wantUUID,
			SizeBytes:           4 << 20,
			VolumeEpoch:         1,
			CreatedAt:           time.Now().UTC(),
			CreatedBySandboxUID: "prev-owner",
		}))

		owner := testIdentity("retry-1")
		prep, err := store.Prepare(ctx, owner, volumecontract.VolumeRequest{
			ClaimName:         "staged-meta",
			SizeBytes:         4 << 20,
			CreateIfNotExists: true,
		})
		require.NoError(t, err)
		assert.Equal(t, wantUUID, prep.FSUUID)
		_, statErr := os.Stat(store.Layout().ClaimDiskPath("default", "staged-meta"))
		require.NoError(t, statErr)
		require.NoError(t, store.Release(ctx, owner, "staged-meta", volumecontract.ReleaseOptions{}))
	})

	t.Run("orphan meta.json without disk.ext4.tmp re-provisions cleanly", func(t *testing.T) {
		mountPath := t.TempDir()
		store := newTestStore(t, mountPath, nil)
		defer func() { require.NoError(t, store.Close()) }()

		require.NoError(t, os.MkdirAll(store.Layout().ClaimDir("default", "orphan-meta"), dirPerm))
		require.NoError(t, WriteMeta(store.Layout().ClaimMetaPath("default", "orphan-meta"), ClaimMeta{
			SchemaVersion:       MetaSchemaVersion,
			FSUUID:              uuid.NewString(),
			SizeBytes:           4 << 20,
			VolumeEpoch:         1,
			CreatedAt:           time.Now().UTC(),
			CreatedBySandboxUID: "prev-owner",
		}))

		owner := testIdentity("retry-2")
		newUUID := uuid.NewString()
		prep, err := store.Prepare(ctx, owner, volumecontract.VolumeRequest{
			ClaimName:         "orphan-meta",
			DefaultFSUUID:     newUUID,
			SizeBytes:         4 << 20,
			CreateIfNotExists: true,
		})
		require.NoError(t, err)
		assert.Equal(t, newUUID, prep.FSUUID)
		require.NoError(t, store.Release(ctx, owner, "orphan-meta", volumecontract.ReleaseOptions{}))
	})

	t.Run("uncommitted disk.ext4 without meta.json re-provisions cleanly", func(t *testing.T) {
		mountPath := t.TempDir()
		store := newTestStore(t, mountPath, nil)
		defer func() { require.NoError(t, store.Close()) }()

		require.NoError(t, os.MkdirAll(store.Layout().ClaimDir("default", "uncommitted-disk"), dirPerm))
		writeSyntheticExt4(t, store.Layout().ClaimDiskPath("default", "uncommitted-disk"), 4<<20, ext4FeatureIncompatCsumSeed, ext4FeatureRoCompatMetaCsum, ext4Magic)

		// CreateIfNotExists=false must still fail on incomplete state.
		_, err := store.Prepare(ctx, testIdentity("ro-check"), volumecontract.VolumeRequest{
			ClaimName:         "uncommitted-disk",
			CreateIfNotExists: false,
		})
		require.Error(t, err)

		// CreateIfNotExists=true heals and re-provisions cleanly.
		owner := testIdentity("retry-3")
		newUUID := uuid.NewString()
		prep, err := store.Prepare(ctx, owner, volumecontract.VolumeRequest{
			ClaimName:         "uncommitted-disk",
			DefaultFSUUID:     newUUID,
			SizeBytes:         4 << 20,
			CreateIfNotExists: true,
		})
		require.NoError(t, err)
		assert.Equal(t, newUUID, prep.FSUUID)
		require.NoError(t, store.Release(ctx, owner, "uncommitted-disk", volumecontract.ReleaseOptions{}))
	})
}

func TestConcurrentReadOnlyPrepareRetriesDoNotLeakLock(t *testing.T) {
	ctx := context.Background()
	mountPath := t.TempDir()
	store := newTestStore(t, mountPath, nil)
	defer func() { require.NoError(t, store.Close()) }()

	seedOwner := testIdentity("seed-writer")
	_, err := store.Prepare(ctx, seedOwner, volumecontract.VolumeRequest{
		ClaimName:         "rox-race",
		SizeBytes:         4 << 20,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)
	require.NoError(t, store.Release(ctx, seedOwner, "rox-race", volumecontract.ReleaseOptions{}))

	reader := testIdentity("rox-reader")
	const workers = 8
	start := make(chan struct{})
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, prepErr := store.Prepare(ctx, reader, volumecontract.VolumeRequest{
				ClaimName: "rox-race",
				ReadOnly:  true,
			})
			errs <- prepErr
		}()
	}
	close(start)
	wg.Wait()
	close(errs)

	for prepErr := range errs {
		require.NoError(t, prepErr)
	}

	// Single Release must drop the only held shared lock so RWO immediately succeeds.
	require.NoError(t, store.Release(ctx, reader, "rox-race", volumecontract.ReleaseOptions{}))

	writer := testIdentity("post-rox-writer")
	_, err = store.Prepare(ctx, writer, volumecontract.VolumeRequest{
		ClaimName: "rox-race",
		ReadOnly:  false,
	})
	require.NoError(t, err, "no leaked shared lock fd may block subsequent RWO Prepare")
	require.NoError(t, store.Release(ctx, writer, "rox-race", volumecontract.ReleaseOptions{}))
}

func TestSyncPauseAndMarkMountedRevalidateFenceUnderControlLock(t *testing.T) {
	ctx := context.Background()

	t.Run("overlapping SyncPause cannot roll back resumed generation lease", func(t *testing.T) {
		mountPath := t.TempDir()
		storeA := newTestStore(t, mountPath, nil)
		defer func() { require.NoError(t, storeA.Close()) }()
		storeB := newTestStore(t, mountPath, nil)
		defer func() { require.NoError(t, storeB.Close()) }()

		gen1 := testIdentity("sp-uid")
		gen2 := gen1
		gen2.InstanceGeneration = 2
		gen2.AssignmentAttempt = 2
		gen2.RuntimeInstanceID = "rt-sp-uid-g2"
		gen2.FastletPodUID = "pod-b"

		prep, err := storeA.Prepare(ctx, gen1, volumecontract.VolumeRequest{
			ClaimName:           "sp-race-vol",
			SizeBytes:           4 << 20,
			CreateIfNotExists:   true,
			DeleteOnTermination: true,
		})
		require.NoError(t, err)

		// Hold leases/.ctl.lock to force SyncPause #1 to block right after
		// passing its pre-lock in-memory check.
		ctlPath := storeA.Layout().ClaimLeaseCtlLockPath("default", "sp-race-vol")
		ctlHold, err := storeA.Locker().Lock(ctx, ctlPath, LockExclusive)
		require.NoError(t, err)

		latePauseErrCh := make(chan error, 1)
		go func() {
			_, spErr := storeA.SyncPause(ctx, gen1, "sp-race-vol")
			latePauseErrCh <- spErr
		}()
		time.Sleep(25 * time.Millisecond)

		// Simulate SyncPause #2 finishing pause and gen2 resuming while #1 waits:
		// write gen2 Running lease, drop gen1's handle, and release ctlHold.
		require.NoError(t, WriteLease(
			storeA.Layout().ClaimRWLeasePath("default", "sp-race-vol"),
			leaseRecordFor(gen2, "node-b", volumecontract.CacheTypeUnsafe, LeaseStateRunning, prep.VolumeEpoch, time.Now().UTC()),
		))
		if removed, found, _ := storeA.deleteHandleMatchingFence(handleKey{"default", "sp-race-vol", gen1.SandboxUID}, fenceFromIdentity(gen1)); found {
			require.NoError(t, removed.lock.Unlock())
		}
		require.NoError(t, ctlHold.Unlock())

		lateErr := <-latePauseErrCh
		require.Error(t, lateErr, "overlapping SyncPause must fail when handle/lease was superseded")

		// Durable rw.json must still belong to gen2 Running.
		rec, err := ReadLease(storeA.Layout().ClaimRWLeasePath("default", "sp-race-vol"))
		require.NoError(t, err)
		assert.Equal(t, LeaseStateRunning, rec.State)
		assert.Equal(t, int64(2), rec.InstanceGeneration)

		// Stale gen1 Release must still be fenced and must NOT delete disk.ext4.
		err = storeA.Release(ctx, gen1, "sp-race-vol", volumecontract.ReleaseOptions{DeleteOnTermination: true})
		require.ErrorIs(t, err, volumecontract.ErrVolumeIdentityFenced)
		_, statErr := os.Stat(storeA.Layout().ClaimDiskPath("default", "sp-race-vol"))
		require.NoError(t, statErr)

		require.NoError(t, storeB.Release(ctx, gen2, "sp-race-vol", volumecontract.ReleaseOptions{DeleteOnTermination: true}))
	})

	t.Run("late MarkMounted cannot clear NeedsRecovery after Release", func(t *testing.T) {
		mountPath := t.TempDir()
		store := newTestStore(t, mountPath, nil)
		defer func() { require.NoError(t, store.Close()) }()

		// Seed NeedsRecovery=true so MarkMounted takes the recovery-clearing path.
		seeder := testIdentity("mm-seeder")
		_, err := store.Prepare(ctx, seeder, volumecontract.VolumeRequest{
			ClaimName:         "mm-race-vol",
			SizeBytes:         4 << 20,
			CreateIfNotExists: true,
		})
		require.NoError(t, err)
		require.NoError(t, store.Release(ctx, seeder, "mm-race-vol", volumecontract.ReleaseOptions{NeedsRecovery: true}))

		owner := testIdentity("mm-uid")
		prep, err := store.Prepare(ctx, owner, volumecontract.VolumeRequest{
			ClaimName: "mm-race-vol",
		})
		require.NoError(t, err)
		require.True(t, prep.NeedsRecovery)

		ctlPath := store.Layout().ClaimLeaseCtlLockPath("default", "mm-race-vol")
		ctlHold, err := store.Locker().Lock(ctx, ctlPath, LockExclusive)
		require.NoError(t, err)

		mmErrCh := make(chan error, 1)
		go func() {
			mmErrCh <- store.MarkMounted(ctx, owner, "mm-race-vol")
		}()
		time.Sleep(25 * time.Millisecond)

		// Simulate Release(NeedsRecovery=true) completing before MarkMounted enters ctlLock.
		metaPath := store.Layout().ClaimMetaPath("default", "mm-race-vol")
		meta, err := ReadMeta(metaPath)
		require.NoError(t, err)
		meta.NeedsRecovery = true
		require.NoError(t, WriteMeta(metaPath, meta))
		require.NoError(t, removeIfExists(store.Layout().ClaimRWLeasePath("default", "mm-race-vol")))
		if removed, found, _ := store.deleteHandleMatchingFence(handleKey{"default", "mm-race-vol", owner.SandboxUID}, fenceFromIdentity(owner)); found {
			require.NoError(t, removed.lock.Unlock())
		}
		require.NoError(t, ctlHold.Unlock())

		require.ErrorIs(t, <-mmErrCh, volumecontract.ErrVolumeNotPrepared)
		after, err := ReadMeta(metaPath)
		require.NoError(t, err)
		assert.True(t, after.NeedsRecovery, "late MarkMounted must not clear NeedsRecovery after Release")
	})

	t.Run("clean RWO MarkMounted fast-path skips control lock", func(t *testing.T) {
		mountPath := t.TempDir()
		store := newTestStore(t, mountPath, nil)
		defer func() { require.NoError(t, store.Close()) }()

		owner := testIdentity("mm-fast-uid")
		prep, err := store.Prepare(ctx, owner, volumecontract.VolumeRequest{
			ClaimName:         "mm-fast-vol",
			SizeBytes:         4 << 20,
			CreateIfNotExists: true,
		})
		require.NoError(t, err)
		require.False(t, prep.NeedsRecovery)

		// Hold an exclusive lock on .ctl.lock: clean RWO MarkMounted must return
		// immediately without acquiring .ctl.lock or reading meta.json.
		ctlPath := store.Layout().ClaimLeaseCtlLockPath("default", "mm-fast-vol")
		ctlHold, err := store.Locker().Lock(ctx, ctlPath, LockExclusive)
		require.NoError(t, err)
		defer func() { _ = ctlHold.Unlock() }()

		fastCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		require.NoError(t, store.MarkMounted(fastCtx, owner, "mm-fast-vol"))
		_ = ctlHold.Unlock()
		require.NoError(t, store.Release(ctx, owner, "mm-fast-vol", volumecontract.ReleaseOptions{DeleteOnTermination: true}))
	})
}

func TestConcurrentReleaseAfterAutoDeleteLeavesNoOrphanDir(t *testing.T) {
	ctx := context.Background()
	mountPath := t.TempDir()
	storeA := newTestStore(t, mountPath, nil)
	defer func() { require.NoError(t, storeA.Close()) }()
	storeB := newTestStore(t, mountPath, nil)
	defer func() { require.NoError(t, storeB.Close()) }()

	owner := testIdentity("rel-race-uid")
	_, err := storeA.Prepare(ctx, owner, volumecontract.VolumeRequest{
		ClaimName:           "rel-race-vol",
		SizeBytes:           4 << 20,
		CreateIfNotExists:   true,
		DeleteOnTermination: true,
	})
	require.NoError(t, err)

	// Hold ctlLock so Release B passes os.Stat(claimDir) and waits on ctlLock
	// while Release A auto-deletes the claim directory.
	ctlPath := storeA.Layout().ClaimLeaseCtlLockPath("default", "rel-race-vol")
	ctlHold, err := storeA.Locker().Lock(ctx, ctlPath, LockExclusive)
	require.NoError(t, err)

	errBCh := make(chan error, 1)
	go func() {
		errBCh <- storeB.Release(ctx, owner, "rel-race-vol", volumecontract.ReleaseOptions{DeleteOnTermination: true})
	}()
	time.Sleep(25 * time.Millisecond)

	deletingDir := storeA.Layout().ClaimDeletingDir("default", "rel-race-vol", owner.SandboxUID)
	require.NoError(t, os.Rename(storeA.Layout().ClaimDir("default", "rel-race-vol"), deletingDir))
	require.NoError(t, ctlHold.Unlock())
	require.NoError(t, os.RemoveAll(deletingDir))

	require.NoError(t, <-errBCh)

	entries, err := os.ReadDir(storeA.Layout().NamespaceDir("default"))
	require.NoError(t, err)
	assert.Empty(t, entries, "concurrent Release behind autoDelete must not recreate orphan claimDir/leases/.ctl.lock")
}

func TestConcurrentROXPrepareResumeRechecksHandleUnderControlLock(t *testing.T) {
	ctx := context.Background()
	mountPath := t.TempDir()
	store := newTestStore(t, mountPath, nil)
	defer func() { require.NoError(t, store.Close()) }()

	seedOwner := testIdentity("rox-res-seed")
	_, err := store.Prepare(ctx, seedOwner, volumecontract.VolumeRequest{
		ClaimName:         "rox-resume-race",
		SizeBytes:         4 << 20,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)
	require.NoError(t, store.Release(ctx, seedOwner, "rox-resume-race", volumecontract.ReleaseOptions{}))

	gen1 := testIdentity("rox-res-uid")
	gen2 := gen1
	gen2.InstanceGeneration = 2
	gen2.AssignmentAttempt = 2
	gen2.RuntimeInstanceID = "rt-rox-res-g2"

	_, err = store.Prepare(ctx, gen1, volumecontract.VolumeRequest{
		ClaimName: "rox-resume-race",
		ReadOnly:  true,
	})
	require.NoError(t, err)
	paused, err := store.SyncPause(ctx, gen1, "rox-resume-race")
	require.NoError(t, err)

	// Hold ctlLock so gen2 passes getHandle, acquires shared lock, and blocks
	// on ctlLock while gen1's handle and lease are already installed.
	ctlPath := store.Layout().ClaimLeaseCtlLockPath("default", "rox-resume-race")
	ctlHold, err := store.Locker().Lock(ctx, ctlPath, LockExclusive)
	require.NoError(t, err)

	gen2ErrCh := make(chan error, 1)
	go func() {
		_, rErr := store.PrepareResume(ctx, gen2, paused)
		gen2ErrCh <- rErr
	}()
	time.Sleep(25 * time.Millisecond)

	// Install gen1's active handle and Running lease before releasing ctlHold,
	// modeling gen1 winning the race ahead of gen2.
	gen1Lock, err := store.Locker().TryLock(store.Layout().ClaimLockPath("default", "rox-resume-race"), LockShared)
	require.NoError(t, err)
	require.NoError(t, WriteLease(
		store.Layout().ClaimROLeasePath("default", "rox-resume-race", gen1.SandboxUID),
		leaseRecordFor(gen1, "node-a", volumecontract.CacheTypeUnsafe, LeaseStateRunning, paused.VolumeEpoch, time.Now().UTC()),
	))
	_, installed, err := store.installHandle(handleKey{"default", "rox-resume-race", gen1.SandboxUID}, &activeHandle{
		lock:      gen1Lock,
		readOnly:  true,
		cacheType: volumecontract.CacheTypeUnsafe,
		fence:     fenceFromIdentity(gen1),
	})
	require.NoError(t, err)
	require.True(t, installed)
	require.NoError(t, ctlHold.Unlock())

	require.ErrorIs(t, <-gen2ErrCh, volumecontract.ErrVolumeIdentityFenced)

	// Durable ROX lease must still belong to gen1 so gen1's MarkMounted/SyncPause
	// remain valid and uncorrupted.
	rec, err := ReadLease(store.Layout().ClaimROLeasePath("default", "rox-resume-race", gen1.SandboxUID))
	require.NoError(t, err)
	assert.Equal(t, int64(1), rec.InstanceGeneration)
	require.NoError(t, store.MarkMounted(ctx, gen1, "rox-resume-race"))
	require.NoError(t, store.Release(ctx, gen1, "rox-resume-race", volumecontract.ReleaseOptions{}))
}

func TestSyncPauseRetriesAfterAlreadyCommittedPausedLease(t *testing.T) {
	ctx := context.Background()
	mountPath := t.TempDir()
	store := newTestStore(t, mountPath, nil)
	defer func() { require.NoError(t, store.Close()) }()

	owner := testIdentity("sp-retry-uid")
	prep, err := store.Prepare(ctx, owner, volumecontract.VolumeRequest{
		ClaimName:         "sp-retry-vol",
		SizeBytes:         4 << 20,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)

	// Simulate WriteLease having already renamed rw.json to Paused before its
	// trailing syncDir failed, leaving the matching active handle installed.
	require.NoError(t, WriteLease(
		store.Layout().ClaimRWLeasePath("default", "sp-retry-vol"),
		leaseRecordFor(owner, "node-a", volumecontract.CacheTypeUnsafe, LeaseStatePaused, prep.VolumeEpoch, time.Now().UTC()),
	))

	paused, err := store.SyncPause(ctx, owner, "sp-retry-vol")
	require.NoError(t, err)
	assert.Equal(t, prep.FSUUID, paused.FSUUID)
	assert.Equal(t, prep.VolumeEpoch, paused.VolumeEpoch)

	// Active handle and claim lock must now be released.
	_, hasHandle := store.getHandle(handleKey{"default", "sp-retry-vol", owner.SandboxUID})
	assert.False(t, hasHandle)
	require.NoError(t, store.Release(ctx, owner, "sp-retry-vol", volumecontract.ReleaseOptions{}))
}

func TestReleaseAutoDeleteRetryPreservesLeaseOnRenameFailure(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("chmod 0500 directory permission test does not fail rename under root")
	}
	ctx := context.Background()
	mountPath := t.TempDir()
	store := newTestStore(t, mountPath, nil)
	defer func() { require.NoError(t, store.Close()) }()

	owner := testIdentity("autodel-retry-uid")
	_, err := store.Prepare(ctx, owner, volumecontract.VolumeRequest{
		ClaimName:           "autodel-retry",
		SizeBytes:           4 << 20,
		CreateIfNotExists:   true,
		DeleteOnTermination: true,
	})
	require.NoError(t, err)

	nsDir := store.Layout().NamespaceDir("default")
	require.NoError(t, os.Chmod(nsDir, 0o500))
	t.Cleanup(func() { _ = os.Chmod(nsDir, 0o750) })

	// First Release fails at os.Rename(claimDir, deletingDir), leaving both the
	// fenced lease and handle intact so retry converges cleanly.
	err = store.Release(ctx, owner, "autodel-retry", volumecontract.ReleaseOptions{DeleteOnTermination: true})
	require.Error(t, err)
	_, statErr := os.Stat(store.Layout().ClaimRWLeasePath("default", "autodel-retry"))
	require.NoError(t, statErr, "failed auto-delete rename must retain rw.json for retry")

	// Restore permissions and retry Release -> claim is deleted cleanly.
	require.NoError(t, os.Chmod(nsDir, 0o750))
	require.NoError(t, store.Release(ctx, owner, "autodel-retry", volumecontract.ReleaseOptions{DeleteOnTermination: true}))

	_, statErr = os.Stat(store.Layout().ClaimDir("default", "autodel-retry"))
	assert.True(t, errors.Is(statErr, os.ErrNotExist), "retry Release must complete auto-delete")
}

func TestReleaseRetriesStagedDeletingDirRemovalAfterRemoveAllFailure(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("chmod 0500 directory permission test does not fail RemoveAll under root")
	}
	ctx := context.Background()
	mountPath := t.TempDir()
	store := newTestStore(t, mountPath, nil)
	defer func() { require.NoError(t, store.Close()) }()

	owner := testIdentity("staged-rm-uid")
	_, err := store.Prepare(ctx, owner, volumecontract.VolumeRequest{
		ClaimName:           "staged-rm-vol",
		SizeBytes:           4 << 20,
		CreateIfNotExists:   true,
		DeleteOnTermination: true,
	})
	require.NoError(t, err)

	// Make claimDir/leases read-only (0500) while leaving nsDir and claimDir
	// writable (0750): os.Rename(claimDir, deletingDir) succeeds, while
	// os.RemoveAll(deletingDir) fails trying to unlink files inside leases/.
	leasesDir := store.Layout().ClaimLeasesDir("default", "staged-rm-vol")
	require.NoError(t, os.Chmod(leasesDir, 0o500))

	err = store.Release(ctx, owner, "staged-rm-vol", volumecontract.ReleaseOptions{DeleteOnTermination: true})
	require.Error(t, err)

	nsDir := store.Layout().NamespaceDir("default")
	entries, err := os.ReadDir(nsDir)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	stagedDir := filepath.Join(nsDir, entries[0].Name())
	assert.True(t, strings.HasPrefix(entries[0].Name(), ClaimDeletingPrefix("staged-rm-vol", owner.SandboxUID)))

	// Repair permissions on the staged leases/ directory and retry Release -> converges cleanly.
	require.NoError(t, os.Chmod(filepath.Join(stagedDir, "leases"), 0o750))
	require.NoError(t, store.Release(ctx, owner, "staged-rm-vol", volumecontract.ReleaseOptions{DeleteOnTermination: true}))

	entries, err = os.ReadDir(nsDir)
	require.NoError(t, err)
	assert.Empty(t, entries, "retry Release must sweep leftover staged .deleting-* directory")
}

func TestStoreRecoverAlreadyHeldRewritesPausedLeaseToRunning(t *testing.T) {
	ctx := context.Background()
	mountPath := t.TempDir()
	store := newTestStore(t, mountPath, nil)
	defer func() { require.NoError(t, store.Close()) }()

	t.Run("rwo", func(t *testing.T) {
		owner := testIdentity("reattach-held-rw")
		prepared, err := store.Prepare(ctx, owner, volumecontract.VolumeRequest{
			ClaimName:         "held-rw-vol",
			SizeBytes:         4 << 20,
			CreateIfNotExists: true,
		})
		require.NoError(t, err)

		// Simulate SyncPause writing a Paused lease and failing its trailing
		// syncDir before dropping the in-memory active handle.
		pausedRec := leaseRecordFor(owner, store.nodeName, prepared.CacheType, LeaseStatePaused, prepared.VolumeEpoch, time.Now().UTC())
		require.NoError(t, WriteLease(store.Layout().ClaimRWLeasePath("default", "held-rw-vol"), pausedRec))

		_, err = store.Recover(ctx, owner, volumecontract.PersistedVolumeAttachment{
			ClaimName:   prepared.ClaimName,
			HostSource:  prepared.HostSource,
			Kind:        prepared.Kind,
			FSUUID:      prepared.FSUUID,
			ReadOnly:    false,
			CacheType:   prepared.CacheType,
			VolumeEpoch: prepared.VolumeEpoch,
		})
		require.NoError(t, err)

		inv, err := ReadLeaseInventory(store.Layout().ClaimLeasesDir("default", "held-rw-vol"))
		require.NoError(t, err)
		require.NotNil(t, inv.RW)
		assert.Equal(t, LeaseStateRunning, inv.RW.State, "Recover on already-held handle must restore durable Running lease")
	})

	t.Run("rox", func(t *testing.T) {
		seeder := testIdentity("reattach-held-ro-seed")
		_, err := store.Prepare(ctx, seeder, volumecontract.VolumeRequest{
			ClaimName:         "held-ro-vol",
			SizeBytes:         4 << 20,
			CreateIfNotExists: true,
		})
		require.NoError(t, err)
		require.NoError(t, store.Release(ctx, seeder, "held-ro-vol", volumecontract.ReleaseOptions{}))

		owner := testIdentity("reattach-held-ro")
		prepared, err := store.Prepare(ctx, owner, volumecontract.VolumeRequest{
			ClaimName: "held-ro-vol",
			ReadOnly:  true,
		})
		require.NoError(t, err)

		pausedRec := leaseRecordFor(owner, store.nodeName, prepared.CacheType, LeaseStatePaused, prepared.VolumeEpoch, time.Now().UTC())
		require.NoError(t, WriteLease(store.Layout().ClaimROLeasePath("default", "held-ro-vol", owner.SandboxUID), pausedRec))

		_, err = store.Recover(ctx, owner, volumecontract.PersistedVolumeAttachment{
			ClaimName:   prepared.ClaimName,
			HostSource:  prepared.HostSource,
			Kind:        prepared.Kind,
			FSUUID:      prepared.FSUUID,
			ReadOnly:    true,
			CacheType:   prepared.CacheType,
			VolumeEpoch: prepared.VolumeEpoch,
		})
		require.NoError(t, err)

		inv, err := ReadLeaseInventory(store.Layout().ClaimLeasesDir("default", "held-ro-vol"))
		require.NoError(t, err)
		roRec, ok := inv.RO[owner.SandboxUID]
		require.True(t, ok)
		assert.Equal(t, LeaseStateRunning, roRec.State, "Recover on already-held ROX handle must restore durable Running lease")
	})
}

func newTestStoreWithLocker(t *testing.T, mountPath, nodeName string, locker Locker) *Store {
	t.Helper()
	store, err := NewStore(StoreConfig{
		DriverKind: "test-fsimage",
		MountPath:  mountPath,
		NodeName:   nodeName,
		Locker:     locker,
		Provision: ProvisionOptions{
			FormatExt4: func(_ context.Context, path string, sizeBytes int64) error {
				writeSyntheticExt4(t, path, sizeBytes, ext4FeatureIncompatCsumSeed, ext4FeatureRoCompatMetaCsum, ext4Magic)
				return nil
			},
		},
	})
	require.NoError(t, err)
	return store
}

func TestROXFanoutUsesSharedControlLockAcrossPrepareAndMarkMounted(t *testing.T) {
	for _, tc := range []struct {
		name   string
		locker Locker
	}{
		{name: "ofd", locker: NewOFDLocker()},
		{name: "flock", locker: NewFlockLocker()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mountPath := t.TempDir()
			storeA := newTestStoreWithLocker(t, mountPath, "node-a", tc.locker)
			defer func() { require.NoError(t, storeA.Close()) }()
			storeB := newTestStoreWithLocker(t, mountPath, "node-b", tc.locker)
			defer func() { require.NoError(t, storeB.Close()) }()

			baseCtx := context.Background()
			seeder := testIdentity("rox-fanout-seeder")
			seeded, err := storeA.Prepare(baseCtx, seeder, volumecontract.VolumeRequest{
				ClaimName:         "rox-fanout-128",
				SizeBytes:         4 << 20,
				CreateIfNotExists: true,
			})
			require.NoError(t, err)
			require.NoError(t, storeA.MarkMounted(baseCtx, seeder, "rox-fanout-128"))
			require.NoError(t, storeA.Release(baseCtx, seeder, "rox-fanout-128", volumecontract.ReleaseOptions{}))

			// Hold an external LockShared on leases/.ctl.lock for the entire
			// 128-way fanout. Any LockExclusive acquisition on .ctl.lock in ROX
			// Prepare or MarkMounted would stall until ctx timeout.
			ctlPath := storeA.Layout().ClaimLeaseCtlLockPath("default", "rox-fanout-128")
			externalSharedCtl, err := tc.locker.TryLock(ctlPath, LockShared)
			require.NoError(t, err)
			defer func() { _ = externalSharedCtl.Unlock() }()

			const fanout = 128
			ctx, cancel := context.WithTimeout(baseCtx, 5*time.Second)
			defer cancel()

			readers := make([]fastletapi.SandboxIdentity, fanout)
			stores := []*Store{storeA, storeB}
			start := make(chan struct{})
			errs := make(chan error, fanout)
			var wg sync.WaitGroup
			for i := range fanout {
				owner := testIdentity(fmt.Sprintf("rox-reader-%03d", i))
				owner.FastletPodUID = fmt.Sprintf("pod-%d", i%len(stores))
				readers[i] = owner
				targetStore := stores[i%len(stores)]
				wg.Add(1)
				go func(st *Store, id fastletapi.SandboxIdentity) {
					defer wg.Done()
					<-start
					prep, prepErr := st.Prepare(ctx, id, volumecontract.VolumeRequest{
						ClaimName: "rox-fanout-128",
						ReadOnly:  true,
					})
					if prepErr != nil {
						errs <- prepErr
						return
					}
					if prep.FSUUID != seeded.FSUUID {
						errs <- fmt.Errorf("unexpected fsUuid %q, want %q", prep.FSUUID, seeded.FSUUID)
						return
					}
					errs <- st.MarkMounted(ctx, id, "rox-fanout-128")
				}(targetStore, owner)
			}
			close(start)
			wg.Wait()
			close(errs)

			for opErr := range errs {
				require.NoError(t, opErr)
			}

			// Drop the external shared hold and verify all 128 readers persisted
			// valid leases and can release concurrently across both stores.
			require.NoError(t, externalSharedCtl.Unlock())

			inv, err := ReadLeaseInventory(storeA.Layout().ClaimLeasesDir("default", "rox-fanout-128"))
			require.NoError(t, err)
			assert.Nil(t, inv.RW)
			assert.Len(t, inv.RO, fanout)

			relErrs := make(chan error, fanout)
			for i := range fanout {
				wg.Add(1)
				go func(st *Store, id fastletapi.SandboxIdentity) {
					defer wg.Done()
					relErrs <- st.Release(baseCtx, id, "rox-fanout-128", volumecontract.ReleaseOptions{})
				}(stores[i%len(stores)], readers[i])
			}
			wg.Wait()
			close(relErrs)
			for relErr := range relErrs {
				require.NoError(t, relErr)
			}

			invAfter, err := ReadLeaseInventory(storeA.Layout().ClaimLeasesDir("default", "rox-fanout-128"))
			require.NoError(t, err)
			assert.True(t, invAfter.Empty())
		})
	}
}

func TestROXLifecycleDoesNotScanUnrelatedROLeasePayloads(t *testing.T) {
	ctx := context.Background()
	mountPath := t.TempDir()
	store := newTestStore(t, mountPath, nil)
	defer func() { require.NoError(t, store.Close()) }()

	seeder := testIdentity("o1-seeder")
	_, err := store.Prepare(ctx, seeder, volumecontract.VolumeRequest{
		ClaimName:         "o1-rox-claim",
		SizeBytes:         4 << 20,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)
	require.NoError(t, store.Release(ctx, seeder, "o1-rox-claim", volumecontract.ReleaseOptions{}))

	// Plant a malformed unrelated ro-*.json file. Any full ReadLeaseInventory
	// scan would fail trying to unmarshal this unrelated reader's file, whereas
	// O(1) point lookups only read rw.json and ro-<owner.SandboxUID>.json.
	unrelatedLease := store.Layout().ClaimROLeasePath("default", "o1-rox-claim", "unrelated-reader")
	require.NoError(t, os.WriteFile(unrelatedLease, []byte("{corrupt-json"), filePerm))

	reader := testIdentity("o1-target-reader")
	prep, err := store.Prepare(ctx, reader, volumecontract.VolumeRequest{
		ClaimName: "o1-rox-claim",
		ReadOnly:  true,
	})
	require.NoError(t, err)
	require.NoError(t, store.MarkMounted(ctx, reader, "o1-rox-claim"))

	paused, err := store.SyncPause(ctx, reader, "o1-rox-claim")
	require.NoError(t, err)
	// Idempotent SyncPause retry (reconstructCompletedPauseUnderCtlLock) must also stay O(1).
	pausedRetry, err := store.SyncPause(ctx, reader, "o1-rox-claim")
	require.NoError(t, err)
	assert.Equal(t, paused, pausedRetry)

	resumedOwner := reader
	resumedOwner.InstanceGeneration = 2
	resumedOwner.AssignmentAttempt = 2
	resumedOwner.RuntimeInstanceID = "rt-o1-g2"
	resumed, err := store.PrepareResume(ctx, resumedOwner, paused)
	require.NoError(t, err)
	assert.Equal(t, prep.FSUUID, resumed.FSUUID)

	// Simulate in-place restart recovery (admitReattachLease) and already-held Recover.
	storeRestarted := newTestStore(t, mountPath, nil)
	defer func() { require.NoError(t, storeRestarted.Close()) }()
	require.NoError(t, store.Close())

	persisted := volumecontract.PersistedVolumeAttachment{
		ClaimName:   resumed.ClaimName,
		HostSource:  resumed.HostSource,
		Kind:        resumed.Kind,
		FSUUID:      resumed.FSUUID,
		ReadOnly:    true,
		CacheType:   resumed.CacheType,
		VolumeEpoch: resumed.VolumeEpoch,
	}
	_, err = storeRestarted.Recover(ctx, resumedOwner, persisted)
	require.NoError(t, err)
	_, err = storeRestarted.Recover(ctx, resumedOwner, persisted)
	require.NoError(t, err)

	require.NoError(t, storeRestarted.Release(ctx, resumedOwner, "o1-rox-claim", volumecontract.ReleaseOptions{}))
	assert.NoFileExists(t, storeRestarted.Layout().ClaimROLeasePath("default", "o1-rox-claim", resumedOwner.SandboxUID))
}

func TestConcurrentSameUIDCrossStoreROXPrepareFencesLoser(t *testing.T) {
	ctx := context.Background()
	mountPath := t.TempDir()
	locker := NewFlockLocker()
	storeA := newTestStoreWithLocker(t, mountPath, "node-a", locker)
	defer func() { require.NoError(t, storeA.Close()) }()
	storeB := newTestStoreWithLocker(t, mountPath, "node-b", locker)
	defer func() { require.NoError(t, storeB.Close()) }()

	seeder := testIdentity("same-uid-seed")
	_, err := storeA.Prepare(ctx, seeder, volumecontract.VolumeRequest{
		ClaimName:         "same-uid-rox",
		SizeBytes:         4 << 20,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)
	require.NoError(t, storeA.Release(ctx, seeder, "same-uid-rox", volumecontract.ReleaseOptions{}))

	for round := range 16 {
		uid := fmt.Sprintf("contested-rox-uid-%02d", round)
		attemptA := fastletapi.SandboxIdentity{
			Namespace:          "default",
			Name:               "sb-" + uid,
			SandboxUID:         uid,
			InstanceGeneration: 1,
			AssignmentAttempt:  1,
			RuntimeInstanceID:  "rt-a",
			FastletPodUID:      "pod-a",
		}
		attemptB := attemptA
		attemptB.AssignmentAttempt = 2
		attemptB.RuntimeInstanceID = "rt-b"
		attemptB.FastletPodUID = "pod-b"

		start := make(chan struct{})
		var errA, errB error
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, errA = storeA.Prepare(ctx, attemptA, volumecontract.VolumeRequest{
				ClaimName: "same-uid-rox",
				ReadOnly:  true,
			})
		}()
		go func() {
			defer wg.Done()
			<-start
			_, errB = storeB.Prepare(ctx, attemptB, volumecontract.VolumeRequest{
				ClaimName: "same-uid-rox",
				ReadOnly:  true,
			})
		}()
		close(start)
		wg.Wait()

		switch {
		case errA == nil:
			require.ErrorIs(t, errB, volumecontract.ErrVolumeIdentityFenced)
			require.NoError(t, storeA.MarkMounted(ctx, attemptA, "same-uid-rox"))
			require.NoError(t, storeA.Release(ctx, attemptA, "same-uid-rox", volumecontract.ReleaseOptions{}))
		case errB == nil:
			require.ErrorIs(t, errA, volumecontract.ErrVolumeIdentityFenced)
			require.NoError(t, storeB.MarkMounted(ctx, attemptB, "same-uid-rox"))
			require.NoError(t, storeB.Release(ctx, attemptB, "same-uid-rox", volumecontract.ReleaseOptions{}))
		default:
			t.Fatalf("round %d: expected one winner, got errA=%v errB=%v", round, errA, errB)
		}
	}
}

func TestConcurrentROXCreateIfNotExistsProvisionsSingleClaim(t *testing.T) {
	ctx := context.Background()
	mountPath := t.TempDir()
	locker := NewFlockLocker()
	storeA := newTestStoreWithLocker(t, mountPath, "node-a", locker)
	defer func() { require.NoError(t, storeA.Close()) }()
	storeB := newTestStoreWithLocker(t, mountPath, "node-b", locker)
	defer func() { require.NoError(t, storeB.Close()) }()

	const workers = 32
	stores := []*Store{storeA, storeB}
	owners := make([]fastletapi.SandboxIdentity, workers)
	uuids := make([]string, workers)
	errs := make([]error, workers)

	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range workers {
		owners[i] = testIdentity(fmt.Sprintf("rox-create-%02d", i))
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			prep, err := stores[idx%len(stores)].Prepare(ctx, owners[idx], volumecontract.VolumeRequest{
				ClaimName:         "rox-lazy-create",
				SizeBytes:         4 << 20,
				ReadOnly:          true,
				CreateIfNotExists: true,
			})
			errs[idx] = err
			uuids[idx] = prep.FSUUID
		}(i)
	}
	close(start)
	wg.Wait()

	for i := range workers {
		require.NoError(t, errs[i])
		assert.NotEmpty(t, uuids[i])
		assert.Equal(t, uuids[0], uuids[i], "all concurrent ROX creators/readers must observe one authoritative fsUuid")
	}

	for i := range workers {
		require.NoError(t, stores[i%len(stores)].Release(ctx, owners[i], "rox-lazy-create", volumecontract.ReleaseOptions{}))
	}
}

func TestAutoDeleteAndWarmPrepareEpochProgression(t *testing.T) {
	ctx := context.Background()
	mountPath := t.TempDir()
	store := newTestStore(t, mountPath, nil)
	defer func() { require.NoError(t, store.Close()) }()

	// Auto-delete release with NeedsRecovery=true must remove the claim cleanly without stranding staging directories.
	ephemeralOwner := testIdentity("auto-del-uid")
	prepEphemeral, err := store.Prepare(ctx, ephemeralOwner, volumecontract.VolumeRequest{
		ClaimName:           "ephemeral-rwo",
		SizeBytes:           4 << 20,
		CreateIfNotExists:   true,
		DeleteOnTermination: true,
	})
	require.NoError(t, err)
	require.Equal(t, uint64(1), prepEphemeral.VolumeEpoch)
	require.NoError(t, store.MarkMounted(ctx, ephemeralOwner, "ephemeral-rwo"))
	require.NoError(t, store.Release(ctx, ephemeralOwner, "ephemeral-rwo", volumecontract.ReleaseOptions{
		DeleteOnTermination: true,
		NeedsRecovery:       true,
	}))
	entries, err := os.ReadDir(store.Layout().NamespaceDir("default"))
	require.NoError(t, err)
	assert.Empty(t, entries)

	// Persistent RWO warm reattach must advance VolumeEpoch atomically while keeping NeedsRecovery=false after clean unmount.
	owner1 := testIdentity("warm-uid-1")
	prep1, err := store.Prepare(ctx, owner1, volumecontract.VolumeRequest{
		ClaimName:         "persistent-rwo",
		SizeBytes:         4 << 20,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)
	require.Equal(t, uint64(1), prep1.VolumeEpoch)
	require.False(t, prep1.NeedsRecovery)
	require.NoError(t, store.MarkMounted(ctx, owner1, "persistent-rwo"))
	require.NoError(t, store.Release(ctx, owner1, "persistent-rwo", volumecontract.ReleaseOptions{}))

	owner2 := testIdentity("warm-uid-2")
	prep2, err := store.Prepare(ctx, owner2, volumecontract.VolumeRequest{
		ClaimName: "persistent-rwo",
		SizeBytes: 4 << 20,
	})
	require.NoError(t, err)
	assert.Equal(t, uint64(2), prep2.VolumeEpoch)
	assert.Equal(t, prep1.FSUUID, prep2.FSUUID)
	assert.False(t, prep2.NeedsRecovery)
	require.NoError(t, store.MarkMounted(ctx, owner2, "persistent-rwo"))
	require.NoError(t, store.Release(ctx, owner2, "persistent-rwo", volumecontract.ReleaseOptions{DeleteOnTermination: true}))
}
