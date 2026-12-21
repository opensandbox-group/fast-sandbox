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
	MountPath    string
	NodeName     string
	DeliveryMode string
	// AllowRootDevice explicitly opts into using a directory on the host root
	// filesystem (st_dev == parent st_dev) for single-node development and CI.
	AllowRootDevice bool
	// IOEngine selects Firecracker's drive io_engine ("Sync" default, or "Async"
	// for io_uring-capable local XFS).
	IOEngine               string
	Provision              fsimage.ProvisionOptions
	OnLeaseConflict        func(ctx context.Context, req volumecontract.VolumeClaimReconcileRequest) error
	ForeignLeaseStaleAfter time.Duration
	Now                    func() time.Time
	// CheckMountIsolated overrides fsimage.CheckMountIsolated in unit tests.
	CheckMountIsolated func(string) (bool, error)
	// StatFS overrides fsimage.StatFSType in unit tests.
	StatFS func(string) (int64, error)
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
		DriverKind:             volumecatalog.DriverKindPOSIX,
		MountPath:              cfg.MountPath,
		NodeName:               cfg.NodeName,
		IOEngine:               cfg.IOEngine,
		Locker:                 fsimage.NewOFDLocker(),
		Provision:              provision,
		CheckMountReady:        checkMountReady,
		OnLeaseConflict:        cfg.OnLeaseConflict,
		ForeignLeaseStaleAfter: cfg.ForeignLeaseStaleAfter,
		Now:                    cfg.Now,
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
	if cfg.AllowRootDevice && cfg.DeliveryMode != volumecatalog.DeliveryModeCSIPVC {
		return nil
	}
	return func() error {
		if _, reason, err := validateMount(cfg); err != nil {
			if reason == "FUSEOverCSIPVCRejected" {
				return fmt.Errorf("%w: %s: %w", volumecontract.ErrUnsupportedDriver, reason, err)
			}
			return fmt.Errorf("%w: %w", volumecontract.ErrVolumeCapabilityUnavailable, err)
		}
		return nil
	}
}

// NewProbe builds an independent readiness ProbeFunc for a posix volumeStore
// mount. Transient mount or I/O failures report CapabilityDegraded so callers
// surface unhealthy readiness without crash-looping Fastlet.
func NewProbe(cfg Config) volumecontract.ProbeFunc {
	layout := fsimage.Layout{Root: cfg.MountPath}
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
		state, reason, err := validateMount(cfg)
		if err != nil {
			report.State = state
			report.Reason = reason
			report.Message = err.Error()
			return report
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

func validateMount(cfg Config) (volumecontract.CapabilityState, string, error) {
	info, err := os.Stat(cfg.MountPath)
	if err != nil {
		return volumecontract.CapabilityDegraded, "MountPathUnavailable", err
	}
	if !info.IsDir() {
		return volumecontract.CapabilityDegraded, "MountPathNotDirectory", fmt.Errorf("volume mount path %q is not a directory", cfg.MountPath)
	}
	if cfg.DeliveryMode == volumecatalog.DeliveryModeCSIPVC {
		statFS := cfg.StatFS
		if statFS == nil {
			statFS = fsimage.StatFSType
		}
		if fsType, statErr := statFS(cfg.MountPath); statErr == nil && fsType == volumecatalog.FUSESuperMagic {
			return volumecontract.CapabilityUnsupported, "FUSEOverCSIPVCRejected", fmt.Errorf("FUSE filesystem (0x%x) at %q cannot use deliveryMode=%q (mount via host systemd + hostPath instead)", fsType, cfg.MountPath, cfg.DeliveryMode)
		} else if statErr != nil {
			return volumecontract.CapabilityDegraded, "StatFSFailed", statErr
		}
	}
	if !cfg.AllowRootDevice {
		checkIsolated := cfg.CheckMountIsolated
		if checkIsolated == nil {
			checkIsolated = fsimage.CheckMountIsolated
		}
		isolated, isoErr := checkIsolated(cfg.MountPath)
		if isoErr != nil {
			return volumecontract.CapabilityDegraded, "MountIsolationCheckFailed", fmt.Errorf("check mount isolation for %q: %w", cfg.MountPath, isoErr)
		}
		if !isolated {
			return volumecontract.CapabilityDegraded, "MountPointNotIsolated", fmt.Errorf("volume mount path %q shares st_dev with its parent directory (set allowRootDevice=true only for dev/CI)", cfg.MountPath)
		}
	}
	return volumecontract.CapabilityReady, "", nil
}
