// Package cephfs implements the kernel CephFS VolumeDriver backed by
// internal/volume/fsimage. It uses fcntl(F_OFD_SETLK) locking, FICLONE /
// copy_file_range seed cloning with SEEK_DATA fallback, and IOEngine "Sync".
package cephfs

import (
	"context"
	"fmt"
	"os"
	"time"

	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/fsimage"
)

// Config configures the built-in kernel CephFS VolumeDriver.
type Config struct {
	MountPath string
	NodeName  string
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

// Open constructs the cephfs VolumeDriver together with its independent
// ProbeFunc and Close callback.
func Open(_ context.Context, cfg Config) (volumecontract.AssembledVolumeBackend, error) {
	if cfg.MountPath == "" {
		return volumecontract.AssembledVolumeBackend{}, fmt.Errorf("%w: cephfs mount path is required", volumecontract.ErrInvalidVolumeRequest)
	}
	if cfg.IOEngine != "" && cfg.IOEngine != volumecontract.IOEngineSync {
		return volumecontract.AssembledVolumeBackend{}, fmt.Errorf("%w: cephfs driver requires ioEngine=%q, got %q", volumecontract.ErrInvalidVolumeRequest, volumecontract.IOEngineSync, cfg.IOEngine)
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
		DriverKind:             volumecatalog.DriverKindCephFS,
		MountPath:              cfg.MountPath,
		NodeName:               cfg.NodeName,
		IOEngine:               volumecontract.IOEngineSync,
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
	return func() error {
		if reason, err := validateMount(cfg); err != nil {
			return fmt.Errorf("%w: %s: %w", volumecontract.ErrVolumeCapabilityUnavailable, reason, err)
		}
		return nil
	}
}

// NewProbe builds an independent readiness ProbeFunc for a cephfs volumeStore mount.
func NewProbe(cfg Config) volumecontract.ProbeFunc {
	layout := fsimage.Layout{Root: cfg.MountPath}
	return func(ctx context.Context) volumecontract.CapabilityReport {
		report := volumecontract.CapabilityReport{
			Driver: volumecatalog.DriverKindCephFS,
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				report.State = volumecontract.CapabilityDegraded
				report.Reason = "ProbeCanceled"
				report.Message = err.Error()
				return report
			}
		}
		if reason, err := validateMount(cfg); err != nil {
			report.State = volumecontract.CapabilityDegraded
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

func validateMount(cfg Config) (string, error) {
	info, err := os.Stat(cfg.MountPath)
	if err != nil {
		return "MountPathUnavailable", err
	}
	if !info.IsDir() {
		return "MountPathNotDirectory", fmt.Errorf("volume mount path %q is not a directory", cfg.MountPath)
	}

	statFS := cfg.StatFS
	if statFS == nil {
		statFS = fsimage.StatFSType
	}
	fsType, err := statFS(cfg.MountPath)
	if err != nil {
		return "StatFSFailed", err
	}
	if fsType != volumecatalog.CephSuperMagic {
		return "UnexpectedFSType", fmt.Errorf("cephfs driver expects CEPH_SUPER_MAGIC (0x%x), got 0x%x for %q", volumecatalog.CephSuperMagic, fsType, cfg.MountPath)
	}

	checkIsolated := cfg.CheckMountIsolated
	if checkIsolated == nil {
		checkIsolated = fsimage.CheckMountIsolated
	}
	isolated, err := checkIsolated(cfg.MountPath)
	if err != nil {
		return "MountIsolationCheckFailed", err
	}
	if !isolated {
		return "MountPointNotIsolated", fmt.Errorf("volume mount path %q shares st_dev with its parent directory", cfg.MountPath)
	}
	return "", nil
}
