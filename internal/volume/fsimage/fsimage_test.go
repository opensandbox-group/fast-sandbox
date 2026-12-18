package fsimage

import (
	"context"
	"encoding/binary"
	"hash/crc32"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
