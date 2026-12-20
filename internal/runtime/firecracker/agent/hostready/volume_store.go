package hostready

import (
	"context"
	"fmt"

	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	volumefactory "fast-sandbox/internal/volume/factory"
	"fast-sandbox/internal/volume/fsimage"
)

// VolumeStoreConfig configures automated node readiness admission for the
// shared-filesystem volumeStore mount.
type VolumeStoreConfig struct {
	MountPath       string
	Driver          string
	DeliveryMode    string
	AllowRootDevice bool
	SeedSizes       []int64
}

// VolumeStoreReport summarizes one CheckVolumeStoreMount evaluation.
// Volume-store health is tracked independently of hostready.Report.Ready so an
// unhealthy shared filesystem withdraws fast-sandbox.io/volume-store-ready
// without affecting fast-sandbox.io/firecracker-node.
type VolumeStoreReport struct {
	Configured bool
	Ready      bool
	Driver     volumecontract.DriverKind
	Reason     string
	Message    string
}

// VolumeStoreDeps injects host observations and backend opening for unit tests.
type VolumeStoreDeps struct {
	NodeName           string
	StatFS             func(string) (int64, error)
	CheckMountIsolated func(string) (bool, error)
	OpenBackend        func(ctx context.Context, cfg volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error)
}

// CheckVolumeStoreMount validates the volumeStore mount boundary, enforces the
// fail-closed CSI-FUSE guard, resolves driver: auto via volumefactory, runs the
// active driver's shared ProbeFunc (including <mountPath>/.probe/ write+fdatasync),
// and initializes missing read-only .seeds/ images using the driver's Locker.
func CheckVolumeStoreMount(ctx context.Context, cfg VolumeStoreConfig, deps VolumeStoreDeps) VolumeStoreReport {
	if cfg.MountPath == "" {
		return VolumeStoreReport{Configured: false}
	}

	driver := volumecontract.DriverKind(cfg.Driver)
	if driver == "" {
		driver = volumecontract.DriverKindAuto
	}
	report := VolumeStoreReport{
		Configured: true,
		Driver:     driver,
	}

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			report.Reason = "ProbeCanceled"
			report.Message = err.Error()
			return report
		}
	}

	// 1. Mountpoint boundary check (exempt only when driver == "posix" && allowRootDevice).
	if !(driver == volumecatalog.DriverKindPOSIX && cfg.AllowRootDevice) {
		checkIsolated := deps.CheckMountIsolated
		if checkIsolated == nil {
			checkIsolated = fsimage.CheckMountIsolated
		}
		isolated, err := checkIsolated(cfg.MountPath)
		if err != nil {
			report.Reason = "MountIsolationCheckFailed"
			report.Message = err.Error()
			return report
		}
		if !isolated {
			report.Reason = "MountPointNotIsolated"
			report.Message = fmt.Sprintf("volume mount path %q shares st_dev with its parent directory (set allowRootDevice=true only with driver=posix for dev/CI)", cfg.MountPath)
			return report
		}
	}

	// 2. Fail-closed CSI-FUSE guard.
	statFS := deps.StatFS
	if statFS == nil {
		statFS = fsimage.StatFSType
	}
	fsType, err := statFS(cfg.MountPath)
	if err != nil {
		report.Reason = "StatFSFailed"
		report.Message = err.Error()
		return report
	}
	if cfg.DeliveryMode == volumecatalog.DeliveryModeCSIPVC && fsType == volumecatalog.FUSESuperMagic {
		report.Reason = "FUSEOverCSIPVCRejected"
		report.Message = fmt.Sprintf("FUSE filesystem (0x%x) at %q cannot use deliveryMode=%q (mount via host systemd + hostPath instead)", fsType, cfg.MountPath, cfg.DeliveryMode)
		return report
	}

	// 3. Resolve driver: auto via volumefactory and execute its shared ProbeFunc.
	openBackend := deps.OpenBackend
	if openBackend == nil {
		factory := volumefactory.New(volumecatalog.Builtin())
		openBackend = factory.OpenVolumeBackend
	}
	assembled, capReport, openErr := openBackend(ctx, volumefactory.BackendConfig{
		Driver:          driver,
		MountPath:       cfg.MountPath,
		NodeName:        deps.NodeName,
		DeliveryMode:    cfg.DeliveryMode,
		AllowRootDevice: cfg.AllowRootDevice,
	})
	if capReport.Driver != "" {
		report.Driver = capReport.Driver
	}
	if openErr != nil {
		if capReport.Reason != "" {
			report.Reason = capReport.Reason
		} else {
			report.Reason = "VolumeBackendOpenFailed"
		}
		if capReport.Message != "" {
			report.Message = capReport.Message
		} else {
			report.Message = openErr.Error()
		}
		return report
	}
	if assembled.Close != nil {
		defer func() { _ = assembled.Close() }()
	}
	if !capReport.Ready() {
		report.Reason = capReport.Reason
		if report.Reason == "" {
			report.Reason = string(capReport.State)
		}
		report.Message = capReport.Message
		return report
	}

	// 4. Initialize missing .seeds/ images using the active driver's own Locker.
	if seedInit, ok := assembled.Driver.(volumecontract.SeedInitializer); ok {
		if err := seedInit.EnsureSeeds(ctx, cfg.SeedSizes); err != nil {
			report.Reason = "SeedInitFailed"
			report.Message = err.Error()
			return report
		}
	}

	report.Ready = true
	report.Reason = "Ready"
	return report
}
