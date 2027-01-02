package juicefs

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/drivertest"
)

func writeJuiceFSConfig(t *testing.T, dir, name, payload string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(payload), 0o600))
}

func TestJuiceFSDriverConformance(t *testing.T) {
	drivertest.RunConformanceSuite(t, drivertest.ConformanceHarness{
		SupportsFSImage: true,
		NewDriver: func(t *testing.T, mountPath string, opts drivertest.DriverTestOptions) volumecontract.AssembledVolumeBackend {
			t.Helper()
			writeJuiceFSConfig(t, mountPath, ".config", `{"Chunk":{"Writeback":false},"Meta":{"OpenCache":0}}`)
			backend, err := Open(context.Background(), Config{
				MountPath:          mountPath,
				NodeName:           opts.NodeName,
				DeliveryMode:       volumecatalog.DeliveryModeHostPath,
				Provision:          opts.Provision,
				StatFS:             func(string) (int64, error) { return volumecatalog.FUSESuperMagic, nil },
				CheckMountIsolated: func(string) (bool, error) { return true, nil },
			})
			require.NoError(t, err)
			assert.Equal(t, volumecatalog.DriverKindJuiceFS, backend.Driver.Name())
			return backend
		},
	})
}

func TestJuiceFSProbeAndConfigValidation(t *testing.T) {
	ctx := context.Background()

	acceptCases := []struct {
		name     string
		filename string
		payload  string
	}{
		{name: "CE nested defaults ok", filename: ".config", payload: `{"Chunk":{"Writeback":false},"Meta":{"OpenCache":0}}`},
		{name: "EE nested without OpenCache ok", filename: ".jfs.config", payload: `{"Chunk":{"Writeback":false}}`},
		{name: "top-level camelCase ok", filename: ".config", payload: `{"writeback":false,"openCache":0}`},
		{name: "top-level duration zero ok", filename: ".config", payload: `{"writeback":false,"open_cache":"0s"}`},
		{name: "empty JSON defaults ok", filename: ".config", payload: `{}`},
	}
	for _, tc := range acceptCases {
		t.Run("accept/"+tc.name, func(t *testing.T) {
			mountPath := t.TempDir()
			writeJuiceFSConfig(t, mountPath, tc.filename, tc.payload)
			probe := NewProbe(Config{
				MountPath:          mountPath,
				DeliveryMode:       volumecatalog.DeliveryModeHostPath,
				StatFS:             func(string) (int64, error) { return volumecatalog.FUSESuperMagic, nil },
				CheckMountIsolated: func(string) (bool, error) { return true, nil },
			})
			report := probe(ctx)
			assert.True(t, report.Ready(), "expected ready: %+v", report)
		})
	}

	rejectCases := []struct {
		name         string
		deliveryMode string
		fsType       int64
		isolated     bool
		filename     string
		payload      string
		wantState    volumecontract.CapabilityState
		wantReason   string
	}{
		{
			name:         "rejects csi-pvc FUSE delivery",
			deliveryMode: volumecatalog.DeliveryModeCSIPVC,
			fsType:       volumecatalog.FUSESuperMagic,
			isolated:     true,
			filename:     ".config",
			payload:      `{}`,
			wantState:    volumecontract.CapabilityUnsupported,
			wantReason:   "FUSEOverCSIPVCRejected",
		},
		{
			name:       "rejects nested Writeback=true",
			fsType:     volumecatalog.FUSESuperMagic,
			isolated:   true,
			filename:   ".jfs.config",
			payload:    `{"Chunk":{"Writeback":true}}`,
			wantState:  volumecontract.CapabilityDegraded,
			wantReason: "JuiceFSWritebackEnabled",
		},
		{
			name:       "rejects top-level Writeback=true",
			fsType:     volumecatalog.FUSESuperMagic,
			isolated:   true,
			filename:   ".config",
			payload:    `{"writeback":true}`,
			wantState:  volumecontract.CapabilityDegraded,
			wantReason: "JuiceFSWritebackEnabled",
		},
		{
			name:       "rejects nested CE OpenCache>0",
			fsType:     volumecatalog.FUSESuperMagic,
			isolated:   true,
			filename:   ".config",
			payload:    `{"Meta":{"OpenCache":5}}`,
			wantState:  volumecontract.CapabilityDegraded,
			wantReason: "JuiceFSOpenCacheEnabled",
		},
		{
			name:       "rejects top-level duration open_cache>0",
			fsType:     volumecatalog.FUSESuperMagic,
			isolated:   true,
			filename:   ".config",
			payload:    `{"open_cache":"5s"}`,
			wantState:  volumecontract.CapabilityDegraded,
			wantReason: "JuiceFSOpenCacheEnabled",
		},
		{
			name:       "rejects corrupt JSON config",
			fsType:     volumecatalog.FUSESuperMagic,
			isolated:   true,
			filename:   ".config",
			payload:    `{invalid`,
			wantState:  volumecontract.CapabilityDegraded,
			wantReason: "JuiceFSConfigInvalid",
		},
		{
			name:       "rejects missing config file",
			fsType:     volumecatalog.FUSESuperMagic,
			isolated:   true,
			wantState:  volumecontract.CapabilityDegraded,
			wantReason: "JuiceFSConfigMissing",
		},
		{
			name:       "rejects wrong statfs magic",
			fsType:     volumecatalog.NFSSuperMagic,
			isolated:   true,
			filename:   ".config",
			payload:    `{}`,
			wantState:  volumecontract.CapabilityDegraded,
			wantReason: "UnexpectedFSType",
		},
		{
			name:       "rejects unmounted root device",
			fsType:     volumecatalog.FUSESuperMagic,
			isolated:   false,
			filename:   ".config",
			payload:    `{}`,
			wantState:  volumecontract.CapabilityDegraded,
			wantReason: "MountPointNotIsolated",
		},
	}

	for _, tc := range rejectCases {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			mountPath := t.TempDir()
			if tc.filename != "" {
				writeJuiceFSConfig(t, mountPath, tc.filename, tc.payload)
			}
			probe := NewProbe(Config{
				MountPath:          mountPath,
				DeliveryMode:       tc.deliveryMode,
				StatFS:             func(string) (int64, error) { return tc.fsType, nil },
				CheckMountIsolated: func(string) (bool, error) { return tc.isolated, nil },
			})
			report := probe(ctx)
			assert.False(t, report.Ready())
			assert.Equal(t, tc.wantState, report.State)
			assert.Equal(t, tc.wantReason, report.Reason)
		})
	}

	t.Run("Open fails closed on csi-pvc", func(t *testing.T) {
		_, err := Open(ctx, Config{
			MountPath:    t.TempDir(),
			DeliveryMode: volumecatalog.DeliveryModeCSIPVC,
		})
		require.ErrorIs(t, err, volumecontract.ErrUnsupportedDriver)
	})

	t.Run("mount guard caches valid config within TTL while probe stays uncached", func(t *testing.T) {
		mountPath := t.TempDir()
		writeJuiceFSConfig(t, mountPath, ".config", `{"Chunk":{"Writeback":false},"Meta":{"OpenCache":0}}`)
		now := time.Unix(1_700_000_000, 0)
		backend, err := Open(ctx, Config{
			MountPath:          mountPath,
			NodeName:           "node-a",
			DeliveryMode:       volumecatalog.DeliveryModeHostPath,
			Now:                func() time.Time { return now },
			StatFS:             func(string) (int64, error) { return volumecatalog.FUSESuperMagic, nil },
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
		})
		require.NoError(t, err)
		defer func() { require.NoError(t, backend.Close()) }()

		guard := buildMountReadyGuard(Config{
			MountPath:          mountPath,
			DeliveryMode:       volumecatalog.DeliveryModeHostPath,
			Now:                func() time.Time { return now },
			StatFS:             func(string) (int64, error) { return volumecatalog.FUSESuperMagic, nil },
			CheckMountIsolated: func(string) (bool, error) { return true, nil },
		})
		require.NoError(t, guard())

		// Mutate .config: NewProbe must observe it immediately, while the hot-path guard reuses the 5s cache on the same st_dev.
		writeJuiceFSConfig(t, mountPath, ".config", `{"Chunk":{"Writeback":true}}`)
		report := backend.Probe(ctx)
		assert.False(t, report.Ready())
		assert.Equal(t, "JuiceFSWritebackEnabled", report.Reason)

		now = now.Add(2 * time.Second)
		require.NoError(t, guard())

		now = now.Add(4 * time.Second)
		require.ErrorIs(t, guard(), volumecontract.ErrVolumeCapabilityUnavailable)
	})
}
