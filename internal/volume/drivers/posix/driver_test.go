package posix

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/drivertest"
)

func TestPOSIXDriverConformance(t *testing.T) {
	drivertest.RunConformanceSuite(t, drivertest.ConformanceHarness{
		SupportsFSImage: true,
		NewDriver: func(t *testing.T, mountPath string, opts drivertest.DriverTestOptions) volumecontract.AssembledVolumeBackend {
			t.Helper()
			backend, err := Open(context.Background(), Config{
				MountPath:       mountPath,
				NodeName:        opts.NodeName,
				AllowRootDevice: true,
				Provision:       opts.Provision,
			})
			require.NoError(t, err)
			assert.Equal(t, volumecatalog.DriverKindPOSIX, backend.Driver.Name())
			return backend
		},
	})
}

func TestPOSIXProbeChecksIsolationAndWriteFdatasync(t *testing.T) {
	ctx := context.Background()

	t.Run("ready when allowRootDevice opted in", func(t *testing.T) {
		mountPath := t.TempDir()
		probe := NewProbe(Config{
			MountPath:       mountPath,
			AllowRootDevice: true,
		})
		report := probe(ctx)
		assert.True(t, report.Ready())
		assert.Equal(t, volumecatalog.DriverKindPOSIX, report.Driver)
		assert.Equal(t, "Ready", report.Reason)

		entries, err := os.ReadDir(filepath.Join(mountPath, ".probe"))
		require.NoError(t, err)
		assert.Empty(t, entries, "probe must clean up its temporary file")
	})

	t.Run("degraded when mount shares st_dev with parent without allowRootDevice", func(t *testing.T) {
		mountPath := t.TempDir()
		probe := NewProbe(Config{
			MountPath:       mountPath,
			AllowRootDevice: false,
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
			MountPath:       mountPath,
			AllowRootDevice: false,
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
			MountPath:       filepath.Join(t.TempDir(), "does-not-exist"),
			AllowRootDevice: true,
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
			MountPath:       mountPath,
			AllowRootDevice: true,
		})
		report := probe(ctx)
		assert.Equal(t, volumecontract.CapabilityDegraded, report.State)
		assert.Equal(t, "ProbeWriteFailed", report.Reason)
	})
}
