// Package posix implements the local host XFS/ext4 VolumeDriver backed by
// internal/volume/fsimage. It uses F_OFD_SETLK locking, FICLONE ->
// copy_file_range -> SEEK_DATA seed cloning, st_dev mountpoint isolation (with
// an explicit dev/CI allowRootDevice opt-in), and write+fdatasync health probes.
package posix

import (
	"context"
	"fmt"
	"os"
	"time"

	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/fsimage"
)

// Config configures the built-in local POSIX VolumeDriver.
type Config struct {
	MountPath string
	NodeName  string
	// AllowRootDevice explicitly opts into using a directory on the host root
	// filesystem (st_dev == parent st_dev) for single-node development and CI.
	AllowRootDevice bool
	// IOEngine selects Firecracker's drive io_engine ("Sync" default, or "Async"
	// for io_uring-capable local XFS).
	IOEngine  string
	Provision fsimage.ProvisionOptions
	Now       func() time.Time
	// CheckMountIsolated overrides fsimage.CheckMountIsolated in unit tests.
	CheckMountIsolated func(string) (bool, error)
}

// Open constructs the posix VolumeDriver together with its independent
// ProbeFunc and Close callback.
func Open(_ context.Context, cfg Config) (volumecontract.AssembledVolumeBackend, error) {
	if cfg.MountPath == "" {
		return volumecontract.AssembledVolumeBackend{}, fmt.Errorf("%w: posix mount path is required", volumecontract.ErrInvalidVolumeRequest)
	}
	if cfg.IOEngine != "" && cfg.IOEngine != volumecontract.IOEngineSync && cfg.IOEngine != volumecontract.IOEngineAsync {
		return volumecontract.AssembledVolumeBackend{}, fmt.Errorf("%w: unsupported posix ioEngine %q", volumecontract.ErrInvalidVolumeRequest, cfg.IOEngine)
	}

	provision := cfg.Provision
	if !provision.Clone.DisableFICLONE {
		provision.Clone.PreferFICLONE = true
	}

	checkMountReady := buildMountReadyGuard(cfg)
	if provision.CheckMountReady == nil {
		provision.CheckMountReady = checkMountReady
	}

	store, err := fsimage.NewStore(fsimage.StoreConfig{
		DriverKind:      volumecatalog.DriverKindPOSIX,
		MountPath:       cfg.MountPath,
		NodeName:        cfg.NodeName,
		IOEngine:        cfg.IOEngine,
		Locker:          fsimage.NewOFDLocker(),
		Provision:       provision,
		CheckMountReady: checkMountReady,
		Now:             cfg.Now,
	})
	if err != nil {
		return volumecontract.AssembledVolumeBackend{}, err
	}

	return volumecontract.AssembledVolumeBackend{
		Driver: store,
		Probe:  NewProbe(cfg),
		Close:  store.Close,
	}, nil
}

func buildMountReadyGuard(cfg Config) func() error {
	if cfg.AllowRootDevice {
		return nil
	}
	checkIsolated := cfg.CheckMountIsolated
	if checkIsolated == nil {
		checkIsolated = fsimage.CheckMountIsolated
	}
	return func() error {
		isolated, err := checkIsolated(cfg.MountPath)
		if err != nil {
			return fmt.Errorf("%w: check mount isolation for %q: %w", volumecontract.ErrVolumeCapabilityUnavailable, cfg.MountPath, err)
		}
		if !isolated {
			return fmt.Errorf("%w: volume mount path %q shares st_dev with its parent directory (set allowRootDevice=true only for dev/CI)", volumecontract.ErrVolumeCapabilityUnavailable, cfg.MountPath)
		}
		return nil
	}
}

// NewProbe builds an independent readiness ProbeFunc for a posix volumeStore
// mount. Transient mount or I/O failures report CapabilityDegraded so callers
// surface unhealthy readiness without crash-looping Fastlet.
func NewProbe(cfg Config) volumecontract.ProbeFunc {
	layout := fsimage.Layout{Root: cfg.MountPath}
	checkIsolated := cfg.CheckMountIsolated
	if checkIsolated == nil {
		checkIsolated = fsimage.CheckMountIsolated
	}
	return func(ctx context.Context) volumecontract.CapabilityReport {
		report := volumecontract.CapabilityReport{
			Driver: volumecatalog.DriverKindPOSIX,
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				report.State = volumecontract.CapabilityDegraded
				report.Reason = "ProbeCanceled"
				report.Message = err.Error()
				return report
			}
		}
		info, err := os.Stat(cfg.MountPath)
		if err != nil {
			report.State = volumecontract.CapabilityDegraded
			report.Reason = "MountPathUnavailable"
			report.Message = err.Error()
			return report
		}
		if !info.IsDir() {
			report.State = volumecontract.CapabilityDegraded
			report.Reason = "MountPathNotDirectory"
			report.Message = fmt.Sprintf("volume mount path %q is not a directory", cfg.MountPath)
			return report
		}
		if !cfg.AllowRootDevice {
			isolated, isoErr := checkIsolated(cfg.MountPath)
			if isoErr != nil {
				report.State = volumecontract.CapabilityDegraded
				report.Reason = "MountIsolationCheckFailed"
				report.Message = isoErr.Error()
				return report
			}
			if !isolated {
				report.State = volumecontract.CapabilityDegraded
				report.Reason = "MountPointNotIsolated"
				report.Message = fmt.Sprintf("volume mount path %q shares st_dev with its parent directory (set allowRootDevice=true only for dev/CI)", cfg.MountPath)
				return report
			}
		}
		if err := fsimage.ProbeWriteFdatasync(layout); err != nil {
			report.State = volumecontract.CapabilityDegraded
			report.Reason = "ProbeWriteFailed"
			report.Message = err.Error()
			return report
		}
		report.State = volumecontract.CapabilityReady
		report.Reason = "Ready"
		return report
	}
}
