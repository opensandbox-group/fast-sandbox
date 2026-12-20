package nfs4

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/drivertest"
	"fast-sandbox/internal/volume/fsimage"
)

func writeMountInfo(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "mountinfo")
	require.NoError(t, os.WriteFile(p, []byte(content), 0o600))
	return p
}

func nfsMountInfoLine(mountPoint, fstype, mountOpts, superOpts string) string {
	return "42 20 0:55 / " + mountPoint + " " + mountOpts + " shared:1 - " + fstype + " nas.example:/export " + superOpts + "\n"
}

func TestNFS4DriverConformance(t *testing.T) {
	drivertest.RunConformanceSuite(t, drivertest.ConformanceHarness{
		SupportsFSImage: true,
		NewDriver: func(t *testing.T, mountPath string, opts drivertest.DriverTestOptions) volumecontract.AssembledVolumeBackend {
			t.Helper()
			miPath := writeMountInfo(t, nfsMountInfoLine(mountPath, "nfs4", "rw,relatime", "rw,vers=4.1,rsize=1048576,wsize=1048576,hard"))
			backend, err := Open(context.Background(), Config{
				MountPath:          mountPath,
				NodeName:           opts.NodeName,
				Provision:          opts.Provision,
				StatFS:             func(string) (int64, error) { return volumecatalog.NFSSuperMagic, nil },
				CheckMountIsolated: func(string) (bool, error) { return true, nil },
				MountInfoPath:      miPath,
			})
			require.NoError(t, err)
			assert.Equal(t, volumecatalog.DriverKindNFS4, backend.Driver.Name())
			return backend
		},
	})
}

func TestNFS4ProbeAndMountInfoValidation(t *testing.T) {
	ctx := context.Background()

	t.Run("accepts vers=4.0, 4.1, 4.2", func(t *testing.T) {
		for _, vers := range []string{"4.0", "4.1", "4.2"} {
			t.Run("vers="+vers, func(t *testing.T) {
				mountPath := t.TempDir()
				miPath := writeMountInfo(t, nfsMountInfoLine(mountPath, "nfs4", "rw,relatime", "rw,vers="+vers+",hard,timeo=600,local_lock=none"))
				probe := NewProbe(Config{
					MountPath:          mountPath,
					StatFS:             func(string) (int64, error) { return volumecatalog.NFSSuperMagic, nil },
					CheckMountIsolated: func(string) (bool, error) { return true, nil },
					MountInfoPath:      miPath,
				})
				report := probe(ctx)
				assert.True(t, report.Ready(), "expected ready for vers=%s: %+v", vers, report)
				assert.Equal(t, volumecatalog.DriverKindNFS4, report.Driver)
			})
		}
	})

	cases := []struct {
		name       string
		fsType     int64
		isolated   bool
		mountInfo  func(mp string) string
		wantReason string
	}{
		{
			name:     "rejects NFSv3 fstype",
			fsType:   volumecatalog.NFSSuperMagic,
			isolated: true,
			mountInfo: func(mp string) string {
				return nfsMountInfoLine(mp, "nfs", "rw", "rw,vers=3,hard")
			},
			wantReason: "NFSVersionUnsupported",
		},
		{
			name:     "rejects vers=3 on nfs4 fstype",
			fsType:   volumecatalog.NFSSuperMagic,
			isolated: true,
			mountInfo: func(mp string) string {
				return nfsMountInfoLine(mp, "nfs4", "rw", "rw,vers=3,hard")
			},
			wantReason: "NFSVersionUnsupported",
		},
		{
			name:     "rejects missing vers",
			fsType:   volumecatalog.NFSSuperMagic,
			isolated: true,
			mountInfo: func(mp string) string {
				return nfsMountInfoLine(mp, "nfs4", "rw", "rw,hard")
			},
			wantReason: "NFSVersionUnsupported",
		},
		{
			name:     "rejects nocto in super options",
			fsType:   volumecatalog.NFSSuperMagic,
			isolated: true,
			mountInfo: func(mp string) string {
				return nfsMountInfoLine(mp, "nfs4", "rw", "rw,vers=4.1,nocto")
			},
			wantReason: "NFSNoctoRejected",
		},
		{
			name:     "rejects local_lock=all",
			fsType:   volumecatalog.NFSSuperMagic,
			isolated: true,
			mountInfo: func(mp string) string {
				return nfsMountInfoLine(mp, "nfs4", "rw", "rw,vers=4.1,local_lock=all")
			},
			wantReason: "NFSLocalLockRejected",
		},
		{
			name:     "rejects local_lock=posix",
			fsType:   volumecatalog.NFSSuperMagic,
			isolated: true,
			mountInfo: func(mp string) string {
				return nfsMountInfoLine(mp, "nfs4", "rw", "rw,vers=4.2,local_lock=posix")
			},
			wantReason: "NFSLocalLockRejected",
		},
		{
			name:       "rejects unmounted root device",
			fsType:     volumecatalog.NFSSuperMagic,
			isolated:   false,
			mountInfo:  func(mp string) string { return nfsMountInfoLine(mp, "nfs4", "rw", "rw,vers=4.1") },
			wantReason: "MountPointNotIsolated",
		},
		{
			name:       "rejects wrong statfs magic",
			fsType:     0x58465342,
			isolated:   true,
			mountInfo:  func(mp string) string { return nfsMountInfoLine(mp, "nfs4", "rw", "rw,vers=4.1") },
			wantReason: "UnexpectedFSType",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mountPath := t.TempDir()
			miPath := writeMountInfo(t, tc.mountInfo(mountPath))
			probe := NewProbe(Config{
				MountPath:          mountPath,
				StatFS:             func(string) (int64, error) { return tc.fsType, nil },
				CheckMountIsolated: func(string) (bool, error) { return tc.isolated, nil },
				MountInfoPath:      miPath,
			})
			report := probe(ctx)
			assert.False(t, report.Ready())
			assert.Equal(t, volumecontract.CapabilityDegraded, report.State)
			assert.Equal(t, tc.wantReason, report.Reason)
		})
	}

	t.Run("longest prefix match selects nested nfs4 mount", func(t *testing.T) {
		entries := fsimage.ParseMountInfo(
			nfsMountInfoLine("/mnt/data", "nfs", "rw", "rw,vers=3") +
				nfsMountInfoLine("/mnt/data/sub\\040dir", "nfs4", "rw", "rw,vers=4.1"),
		)
		matched, ok, err := fsimage.MatchMountInfo("/mnt/data/sub dir/volumes", entries)
		require.NoError(t, err)
		require.True(t, ok)
		assert.Equal(t, "nfs4", matched.FSType)
		reason, err := ValidateMountInfo(matched)
		assert.NoError(t, err)
		assert.Empty(t, reason)
	})

	t.Run("Open rejects Async ioEngine", func(t *testing.T) {
		_, err := Open(ctx, Config{
			MountPath: t.TempDir(),
			IOEngine:  volumecontract.IOEngineAsync,
		})
		require.ErrorIs(t, err, volumecontract.ErrInvalidVolumeRequest)
	})
}
