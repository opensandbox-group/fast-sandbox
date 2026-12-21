// Package juicefs implements the host-mounted JuiceFS CE (>= v1.2.1) / EE
// (>= v5.1+) VolumeDriver backed by internal/volume/fsimage. It uses distributed
// BSD flock(2) locking (FUSE_FLOCK_LOCKS), copy_file_range zero-copy seed
// cloning with SEEK_DATA fallback, IOEngine "Sync", and fails closed on
// csi-pvc FUSE delivery, Writeback=true, or CE OpenCache>0.
package juicefs

import (
	"context"
	"fmt"
	"os"
	"time"

	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/fsimage"
)

// Config configures the built-in JuiceFS VolumeDriver.
type Config struct {
	MountPath    string
	NodeName     string
	DeliveryMode string
	// IOEngine must be empty or "Sync".
	IOEngine               string
	Provision              fsimage.ProvisionOptions
	OnLeaseConflict        func(ctx context.Context, req volumecontract.VolumeClaimReconcileRequest) error
	ForeignLeaseStaleAfter time.Duration
	Now                    func() time.Time
	// Test overrides for host observations.
	CheckMountIsolated func(string) (bool, error)
	StatFS             func(string) (int64, error)
}

// Open constructs the juicefs VolumeDriver together with its independent
// ProbeFunc and Close callback.
func Open(_ context.Context, cfg Config) (volumecontract.AssembledVolumeBackend, error) {
	if cfg.MountPath == "" {
		return volumecontract.AssembledVolumeBackend{}, fmt.Errorf("%w: juicefs mount path is required", volumecontract.ErrInvalidVolumeRequest)
	}
	if cfg.IOEngine != "" && cfg.IOEngine != volumecontract.IOEngineSync {
		return volumecontract.AssembledVolumeBackend{}, fmt.Errorf("%w: juicefs driver requires ioEngine=%q, got %q", volumecontract.ErrInvalidVolumeRequest, volumecontract.IOEngineSync, cfg.IOEngine)
	}
	if cfg.DeliveryMode == volumecatalog.DeliveryModeCSIPVC {
		return volumecontract.AssembledVolumeBackend{}, fmt.Errorf("%w: FUSEOverCSIPVCRejected: JuiceFS/FUSE cannot use deliveryMode=%q (host systemd + hostPath is mandatory)", volumecontract.ErrUnsupportedDriver, cfg.DeliveryMode)
	}

	provision := cfg.Provision
	// JuiceFS uses FUSE_COPY_FILE_RANGE metadata-only zero-copy with SEEK_DATA fallback.
	provision.Clone.DisableFICLONE = true
	provision.Clone.PreferFICLONE = false

	checkMountReady := buildMountReadyGuard(cfg)
	if provision.CheckMountReady == nil {
		provision.CheckMountReady = checkMountReady
	}

	store, err := fsimage.NewStore(fsimage.StoreConfig{
		DriverKind:             volumecatalog.DriverKindJuiceFS,
		MountPath:              cfg.MountPath,
		NodeName:               cfg.NodeName,
		IOEngine:               volumecontract.IOEngineSync,
		Locker:                 fsimage.NewFlockLocker(),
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
	return func() error {
		if _, reason, err := validateMount(cfg); err != nil {
			return fmt.Errorf("%w: %s: %w", volumecontract.ErrVolumeCapabilityUnavailable, reason, err)
		}
		return nil
	}
}

// NewProbe builds an independent readiness ProbeFunc for a juicefs volumeStore mount.
func NewProbe(cfg Config) volumecontract.ProbeFunc {
	layout := fsimage.Layout{Root: cfg.MountPath}
	return func(ctx context.Context) volumecontract.CapabilityReport {
		report := volumecontract.CapabilityReport{
			Driver: volumecatalog.DriverKindJuiceFS,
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
	if cfg.DeliveryMode == volumecatalog.DeliveryModeCSIPVC {
		return volumecontract.CapabilityUnsupported, "FUSEOverCSIPVCRejected", fmt.Errorf("JuiceFS/FUSE cannot use deliveryMode=%q (mount via host systemd + hostPath instead)", cfg.DeliveryMode)
	}

	info, err := os.Stat(cfg.MountPath)
	if err != nil {
		return volumecontract.CapabilityDegraded, "MountPathUnavailable", err
	}
	if !info.IsDir() {
		return volumecontract.CapabilityDegraded, "MountPathNotDirectory", fmt.Errorf("volume mount path %q is not a directory", cfg.MountPath)
	}

	statFS := cfg.StatFS
	if statFS == nil {
		statFS = fsimage.StatFSType
	}
	fsType, err := statFS(cfg.MountPath)
	if err != nil {
		return volumecontract.CapabilityDegraded, "StatFSFailed", err
	}
	if fsType != volumecatalog.FUSESuperMagic {
		return volumecontract.CapabilityDegraded, "UnexpectedFSType", fmt.Errorf("juicefs driver expects FUSE_SUPER_MAGIC (0x%x), got 0x%x for %q", volumecatalog.FUSESuperMagic, fsType, cfg.MountPath)
	}

	checkIsolated := cfg.CheckMountIsolated
	if checkIsolated == nil {
		checkIsolated = fsimage.CheckMountIsolated
	}
	isolated, err := checkIsolated(cfg.MountPath)
	if err != nil {
		return volumecontract.CapabilityDegraded, "MountIsolationCheckFailed", err
	}
	if !isolated {
		return volumecontract.CapabilityDegraded, "MountPointNotIsolated", fmt.Errorf("volume mount path %q shares st_dev with its parent directory", cfg.MountPath)
	}

	if _, reason, err := InspectConfig(cfg.MountPath); err != nil {
		return volumecontract.CapabilityDegraded, reason, err
	}
	return volumecontract.CapabilityReady, "", nil
}
