package cephfs

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/drivertest"
)

func TestCephFSDriverConformance(t *testing.T) {
	drivertest.RunConformanceSuite(t, drivertest.ConformanceHarness{
		SupportsFSImage: true,
		NewDriver: func(t *testing.T, mountPath string, opts drivertest.DriverTestOptions) volumecontract.AssembledVolumeBackend {
			t.Helper()
			backend, err := Open(context.Background(), Config{
				MountPath:          mountPath,
				NodeName:           opts.NodeName,
				Provision:          opts.Provision,
				StatFS:             func(string) (int64, error) { return volumecatalog.CephSuperMagic, nil },
				CheckMountIsolated: func(string) (bool, error) { return true, nil },
			})
			require.NoError(t, err)
			assert.Equal(t, volumecatalog.DriverKindCephFS, backend.Driver.Name())
			return backend
		},
	})
}

func TestCephFSProbeValidation(t *testing.T) {
	ctx := context.Background()

	t.Run("accepts CEPH_SUPER_MAGIC with distinct st_dev", func(t *testing.T) {
		probe := NewProbe(Config{
			MountPath:          t.TempDir(),
			StatFS:             func(string) (int64, error) { return volumecatalog.CephSuperMagic, nil },
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
		})
		report := probe(ctx)
		assert.True(t, report.Ready())
		assert.Equal(t, volumecatalog.DriverKindCephFS, report.Driver)
	})

	t.Run("rejects wrong fsType", func(t *testing.T) {
		probe := NewProbe(Config{
			MountPath:          t.TempDir(),
			StatFS:             func(string) (int64, error) { return 0xEF53, nil },
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
		})
		report := probe(ctx)
		assert.Equal(t, volumecontract.CapabilityDegraded, report.State)
		assert.Equal(t, "UnexpectedFSType", report.Reason)
	})

	t.Run("rejects unmounted root device", func(t *testing.T) {
		probe := NewProbe(Config{
			MountPath:          t.TempDir(),
			StatFS:             func(string) (int64, error) { return volumecatalog.CephSuperMagic, nil },
			CheckMountIsolated: func(string) (bool, error) { return false, nil },
		})
		report := probe(ctx)
		assert.Equal(t, volumecontract.CapabilityDegraded, report.State)
		assert.Equal(t, "MountPointNotIsolated", report.Reason)
	})

	t.Run("Open rejects Async ioEngine", func(t *testing.T) {
		_, err := Open(ctx, Config{
			MountPath: t.TempDir(),
			IOEngine:  volumecontract.IOEngineAsync,
		})
		require.ErrorIs(t, err, volumecontract.ErrInvalidVolumeRequest)
	})
}
