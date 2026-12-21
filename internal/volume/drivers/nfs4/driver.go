// Package nfs4 implements the managed Cloud NAS / NFSv4.0+ VolumeDriver
// backed by internal/volume/fsimage. It enforces vers=4.0|4.1|4.2, cto cache
// coherence (rejecting nocto), and remote POSIX byte-range locking (rejecting
// local_lock=all|posix) using fcntl(F_OFD_SETLK) and IOEngine "Sync".
package nfs4

import (
	"context"
	"fmt"
	"os"
	"time"

	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/fsimage"
)

// Config configures the built-in NFSv4.0+ VolumeDriver.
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
	MountInfoPath      string
}

// Open constructs the nfs4 VolumeDriver together with its independent
// ProbeFunc and Close callback.
func Open(_ context.Context, cfg Config) (volumecontract.AssembledVolumeBackend, error) {
	if cfg.MountPath == "" {
		return volumecontract.AssembledVolumeBackend{}, fmt.Errorf("%w: nfs4 mount path is required", volumecontract.ErrInvalidVolumeRequest)
	}
	if cfg.IOEngine != "" && cfg.IOEngine != volumecontract.IOEngineSync {
		return volumecontract.AssembledVolumeBackend{}, fmt.Errorf("%w: nfs4 driver requires ioEngine=%q, got %q", volumecontract.ErrInvalidVolumeRequest, volumecontract.IOEngineSync, cfg.IOEngine)
	}

	provision := cfg.Provision
	// NFSv4.2 uses copy_file_range (CLONE/COPY) with SEEK_DATA fallback on v4.0/v4.1.
	provision.Clone.DisableFICLONE = true
	provision.Clone.PreferFICLONE = false

	checkMountReady := buildMountReadyGuard(cfg)
	if provision.CheckMountReady == nil {
		provision.CheckMountReady = checkMountReady
	}

	store, err := fsimage.NewStore(fsimage.StoreConfig{
		DriverKind:             volumecatalog.DriverKindNFS4,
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

// NewProbe builds an independent readiness ProbeFunc for an nfs4 volumeStore mount.
func NewProbe(cfg Config) volumecontract.ProbeFunc {
	layout := fsimage.Layout{Root: cfg.MountPath}
	return func(ctx context.Context) volumecontract.CapabilityReport {
		report := volumecontract.CapabilityReport{
			Driver: volumecatalog.DriverKindNFS4,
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
	if fsType != volumecatalog.NFSSuperMagic {
		return "UnexpectedFSType", fmt.Errorf("nfs4 driver expects NFS_SUPER_MAGIC (0x%x), got 0x%x for %q", volumecatalog.NFSSuperMagic, fsType, cfg.MountPath)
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

	entry, found, err := fsimage.FindMountInfo(cfg.MountPath, cfg.MountInfoPath)
	if err != nil {
		return "MountInfoReadFailed", err
	}
	if !found {
		return "MountInfoNotFound", fmt.Errorf("no mountinfo entry covers %q", cfg.MountPath)
	}
	return ValidateMountInfo(entry)
}

const reasonNFSVersionUnsupported = "NFSVersionUnsupported"

// ValidateMountInfo enforces NFSv4.0+, cto, and non-local POSIX locking semantics.
func ValidateMountInfo(entry fsimage.MountInfoEntry) (string, error) {
	if entry.FSType != "nfs4" {
		return reasonNFSVersionUnsupported, fmt.Errorf("nfs4 driver requires fstype \"nfs4\", got %q at %q", entry.FSType, entry.MountPoint)
	}
	vers, ok := entry.OptionValue("vers")
	if !ok {
		return reasonNFSVersionUnsupported, fmt.Errorf("nfs4 mount at %q is missing explicit vers option (expected 4.0, 4.1, or 4.2)", entry.MountPoint)
	}
	switch vers {
	case "4.0", "4.1", "4.2":
	default:
		return reasonNFSVersionUnsupported, fmt.Errorf("nfs4 driver requires vers=4.0, 4.1, or 4.2, got vers=%s at %q", vers, entry.MountPoint)
	}
	if entry.HasOption("nocto") {
		return "NFSNoctoRejected", fmt.Errorf("nfs4 mount at %q must not set nocto (close-to-open coherence is required)", entry.MountPoint)
	}
	if localLock, hasLocalLock := entry.OptionValue("local_lock"); hasLocalLock {
		if localLock == "all" || localLock == "posix" {
			return "NFSLocalLockRejected", fmt.Errorf("nfs4 mount at %q must not set local_lock=%s (remote F_OFD_SETLK locking is required)", entry.MountPoint, localLock)
		}
	}
	return "", nil
}
