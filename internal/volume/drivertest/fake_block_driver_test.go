package drivertest

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	volumecontract "fast-sandbox/internal/volume/contract"
)

func TestFakeBlockDriverPassesConformanceAndExposesBlockDeviceKind(t *testing.T) {
	stores := map[string]*FakeBlockStore{}
	RunConformanceSuite(t, ConformanceHarness{
		SupportsFSImage: false,
		NewDriver: func(_ *testing.T, mountPath string, _ DriverTestOptions) volumecontract.AssembledVolumeBackend {
			store, ok := stores[mountPath]
			if !ok {
				store = NewFakeBlockStore()
				stores[mountPath] = store
			}
			return NewFakeBlockDriver(store).Assembled()
		},
	})

	drv := NewFakeBlockDriver(nil)
	prep, err := drv.Prepare(context.Background(), makeIdentity("blk-1", "blk-sbx"), volumecontract.VolumeRequest{
		ClaimName:         "blk-claim",
		SizeBytes:         testDiskSize,
		CreateIfNotExists: true,
	})
	require.NoError(t, err)
	assert.Equal(t, volumecontract.AttachmentBlockDevice, prep.Kind)
	assert.Equal(t, volumecontract.IOEngineAsync, prep.IOEngine)
	assert.Equal(t, "/dev/fake-blk-0", prep.HostSource)
	require.NoError(t, drv.Close())
}
