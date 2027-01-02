package posix

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/drivertest"
	"fast-sandbox/internal/volume/fsimage"
)

func TestPOSIXDriverConformance(t *testing.T) {
	drivertest.RunConformanceSuite(t, drivertest.ConformanceHarness{
		SupportsFSImage: true,
		NewDriver: func(t *testing.T, mountPath string, opts drivertest.DriverTestOptions) volumecontract.AssembledVolumeBackend {
			t.Helper()
			backend, err := Open(context.Background(), Config{
				MountPath:          mountPath,
				NodeName:           opts.NodeName,
				Provision:          opts.Provision,
				CheckMountIsolated: func(string) (bool, error) { return true, nil },
			})
			require.NoError(t, err)
			assert.Equal(t, volumecatalog.DriverKindPOSIX, backend.Driver.Name())
			return backend
		},
	})
}

func TestPOSIXProbeChecksIsolationAndWriteFdatasync(t *testing.T) {
	ctx := context.Background()

	t.Run("ready when mount is isolated and probe passes", func(t *testing.T) {
		mountPath := t.TempDir()
		probe := NewProbe(Config{
			MountPath:          mountPath,
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
		})
		report := probe(ctx)
		assert.True(t, report.Ready())
		assert.Equal(t, volumecatalog.DriverKindPOSIX, report.Driver)
		assert.Equal(t, "Ready", report.Reason)

		entries, err := os.ReadDir(filepath.Join(mountPath, ".probe"))
		require.NoError(t, err)
		assert.Empty(t, entries, "probe must clean up its temporary file")
	})

	t.Run("degraded when mount shares st_dev with parent", func(t *testing.T) {
		mountPath := t.TempDir()
		probe := NewProbe(Config{
			MountPath: mountPath,
			CheckMountIsolated: func(string) (bool, error) {
				return false, nil
			},
		})
		report := probe(ctx)
		assert.False(t, report.Ready())
		assert.Equal(t, volumecontract.CapabilityDegraded, report.State)
		assert.Equal(t, "MountPointNotIsolated", report.Reason)
	})

	t.Run("ready when mount is isolated on separate device", func(t *testing.T) {
		mountPath := t.TempDir()
		probe := NewProbe(Config{
			MountPath: mountPath,
			CheckMountIsolated: func(string) (bool, error) {
				return true, nil
			},
		})
		report := probe(ctx)
		assert.True(t, report.Ready())
	})

	t.Run("degraded when isolation check errors", func(t *testing.T) {
		mountPath := t.TempDir()
		probe := NewProbe(Config{
			MountPath: mountPath,
			CheckMountIsolated: func(string) (bool, error) {
				return false, errors.New("ENOTCONN")
			},
		})
		report := probe(ctx)
		assert.Equal(t, volumecontract.CapabilityDegraded, report.State)
		assert.Equal(t, "MountIsolationCheckFailed", report.Reason)
	})

	t.Run("degraded when mount path is missing", func(t *testing.T) {
		probe := NewProbe(Config{
			MountPath:          filepath.Join(t.TempDir(), "does-not-exist"),
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
		})
		report := probe(ctx)
		assert.Equal(t, volumecontract.CapabilityDegraded, report.State)
		assert.Equal(t, "MountPathUnavailable", report.Reason)
	})

	t.Run("degraded when probe write fails", func(t *testing.T) {
		mountPath := t.TempDir()
		// Pre-create .probe as a regular file so MkdirAll fails deterministically
		// even when tests run as root in CI containers.
		require.NoError(t, os.WriteFile(filepath.Join(mountPath, ".probe"), []byte("blocker"), 0o600))
		probe := NewProbe(Config{
			MountPath:          mountPath,
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
		})
		report := probe(ctx)
		assert.Equal(t, volumecontract.CapabilityDegraded, report.State)
		assert.Equal(t, "ProbeWriteFailed", report.Reason)
	})

	t.Run("rejects csi-pvc with FUSE_SUPER_MAGIC in Probe and Prepare", func(t *testing.T) {
		mountPath := t.TempDir()
		cfg := Config{
			MountPath:          mountPath,
			DeliveryMode:       volumecatalog.DeliveryModeCSIPVC,
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
			StatFS:             func(string) (int64, error) { return volumecatalog.FUSESuperMagic, nil },
		}
		probe := NewProbe(cfg)
		report := probe(ctx)
		assert.Equal(t, volumecontract.CapabilityUnsupported, report.State)
		assert.Equal(t, "FUSEOverCSIPVCRejected", report.Reason)

		backend, err := Open(ctx, cfg)
		require.NoError(t, err)
		defer func() { require.NoError(t, backend.Close()) }()
		_, err = backend.Driver.Prepare(ctx, fastletapi.SandboxIdentity{
			SandboxUID:         "sbx-fuse-csi",
			Namespace:          "default",
			Name:               "fuse-csi",
			InstanceGeneration: 1,
			AssignmentAttempt:  1,
		}, volumecontract.VolumeRequest{
			ClaimName:         "fuse-claim",
			SizeBytes:         4 << 20,
			CreateIfNotExists: true,
		})
		require.ErrorIs(t, err, volumecontract.ErrUnsupportedDriver)
		assert.Contains(t, err.Error(), "FUSEOverCSIPVCRejected")
	})

	t.Run("degraded when context is already canceled", func(t *testing.T) {
		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		probe := NewProbe(Config{
			MountPath:          t.TempDir(),
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
		})
		report := probe(canceledCtx)
		assert.Equal(t, volumecontract.CapabilityDegraded, report.State)
		assert.Equal(t, "ProbeCanceled", report.Reason)
	})
}

func TestPOSIXRejectsWriteThroughWhenNotIsolated(t *testing.T) {
	ctx := context.Background()
	mountPath := t.TempDir()

	backend, err := Open(ctx, Config{
		MountPath: mountPath,
		NodeName:  "node-a",
		CheckMountIsolated: func(string) (bool, error) {
			return false, nil
		},
	})
	require.NoError(t, err)
	defer func() { require.NoError(t, backend.Close()) }()

	report := backend.Probe(ctx)
	assert.Equal(t, volumecontract.CapabilityDegraded, report.State)
	assert.Equal(t, "MountPointNotIsolated", report.Reason)

	// Prepare must refuse to write claims onto an unmounted root directory.
	_, err = backend.Driver.Prepare(ctx, fastletapi.SandboxIdentity{
		SandboxUID:         "sbx-root-guard",
		Namespace:          "default",
		Name:               "root-guard",
		InstanceGeneration: 1,
		AssignmentAttempt:  1,
	}, volumecontract.VolumeRequest{
		ClaimName:         "root-leak",
		SizeBytes:         4 << 20,
		CreateIfNotExists: true,
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeCapabilityUnavailable)

	_, statErr := os.Stat(filepath.Join(mountPath, "claims"))
	assert.True(t, errors.Is(statErr, os.ErrNotExist), "Prepare must not write claims/ when mount is not isolated")

	// EnsureSeeds must likewise fail closed when CheckMountReady fails.
	err = fsimage.EnsureSeeds(ctx, fsimage.Layout{Root: mountPath}, fsimage.NewOFDLocker(), []int64{4 << 20}, fsimage.ProvisionOptions{
		CheckMountReady: buildMountReadyGuard(Config{
			MountPath: mountPath,
			CheckMountIsolated: func(string) (bool, error) {
				return false, nil
			},
		}),
	})
	require.ErrorIs(t, err, volumecontract.ErrVolumeCapabilityUnavailable)
	_, statErr = os.Stat(filepath.Join(mountPath, ".seeds"))
	assert.True(t, errors.Is(statErr, os.ErrNotExist), "EnsureSeeds must not write .seeds/ when mount is not isolated")
}
