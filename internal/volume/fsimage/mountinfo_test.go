package fsimage

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	volumecontract "fast-sandbox/internal/volume/contract"
)

func TestParseMountInfoCapturesRootField(t *testing.T) {
	raw := "100 50 259:1 /var/lib/fast-sandbox/volumes /var/lib/fast-sandbox/volumes rw,relatime shared:1 - ext4 /dev/nvme0n1p1 rw\n" +
		"101 50 0:55 / /mnt/nas rw,relatime shared:2 - nfs4 nas:/export rw,vers=4.1\n"
	entries := ParseMountInfo(raw)
	require.Len(t, entries, 2)
	assert.Equal(t, "/var/lib/fast-sandbox/volumes", entries[0].Root)
	assert.Equal(t, "/", entries[1].Root)
}

func TestStoreEnsureSeedsAndClosedError(t *testing.T) {
	ctx := context.Background()
	mountPath := t.TempDir()
	called := 0

	store, err := NewStore(StoreConfig{
		DriverKind: volumecontract.DriverKind("test-fs"),
		MountPath:  mountPath,
		Locker:     NewOFDLocker(),
		Provision: ProvisionOptions{
			FormatExt4: func(_ context.Context, path string, _ int64) error {
				called++
				return os.WriteFile(path, []byte("seed"), 0o600)
			},
		},
	})
	require.NoError(t, err)

	require.NoError(t, store.EnsureSeeds(ctx, []int64{4 << 20}))
	assert.Equal(t, 1, called)
	_, err = os.Stat(filepath.Join(mountPath, ".seeds", "ext4-4Mi.seed"))
	require.NoError(t, err)

	require.NoError(t, store.Close())
	require.ErrorIs(t, store.EnsureSeeds(ctx, []int64{8 << 20}), errStoreClosed)
}
