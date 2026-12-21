package factory

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"k8s.io/klog/v2"

	volumecatalog "fast-sandbox/internal/volume/catalog"
	volumecontract "fast-sandbox/internal/volume/contract"
	cephfsdriver "fast-sandbox/internal/volume/drivers/cephfs"
	juicefsdriver "fast-sandbox/internal/volume/drivers/juicefs"
	nfs4driver "fast-sandbox/internal/volume/drivers/nfs4"
	posixdriver "fast-sandbox/internal/volume/drivers/posix"
	"fast-sandbox/internal/volume/fsimage"
)

const (
	reasonVolumeDriverUnsupported = "VolumeDriverUnsupported"
	reasonVolumeBackendOpenFailed = "VolumeBackendOpenFailed"
	reasonVolumeDriverMissing     = "VolumeDriverMissing"
	reasonVolumeProbeMissing      = "VolumeProbeMissing"
)

// Factory resolves driver kinds (including driver: auto) through a Catalog and
// opens the matching VolumeDriver backend with clean LIFO Close semantics.
type Factory struct {
	mu      sync.RWMutex
	catalog *volumecatalog.Catalog
	openers map[volumecontract.DriverKind]DriverOpener
	statFS  StatFSFunc
}

// New creates a Factory backed by cat (defaulting to volumecatalog.Builtin())
// with built-in driver openers pre-registered.
func New(cat *volumecatalog.Catalog) *Factory {
	if cat == nil {
		cat = volumecatalog.Builtin()
	}
	f := &Factory{
		catalog: cat,
		openers: make(map[volumecontract.DriverKind]DriverOpener),
		statFS:  fsimage.StatFSType,
	}
	f.openers[volumecatalog.DriverKindNFS4] = openNFS4Driver
	f.openers[volumecatalog.DriverKindJuiceFS] = openJuiceFSDriver
	f.openers[volumecatalog.DriverKindCephFS] = openCephFSDriver
	f.openers[volumecatalog.DriverKindPOSIX] = openPOSIXDriver
	return f
}

// RegisterOpener registers or overrides the opener for a concrete DriverKind.
func (f *Factory) RegisterOpener(kind volumecontract.DriverKind, opener DriverOpener) error {
	if kind == "" || kind == volumecontract.DriverKindAuto {
		return fmt.Errorf("%w: cannot register opener for %q", volumecontract.ErrUnsupportedDriver, kind)
	}
	if opener == nil {
		return fmt.Errorf("%w: nil opener for driver %q", volumecontract.ErrInvalidVolumeRequest, kind)
	}
	f.mu.Lock()
	f.openers[kind] = opener
	f.mu.Unlock()
	return nil
}

// OpenVolumeBackend resolves the target volume driver, assembles its backend
// and independent ProbeFunc, and evaluates initial readiness.
//
// Explicit concrete drivers with transient CapabilityDegraded probe reports
// stay open and return nil error so Fastlet surfaces degraded volume readiness
// without crash-looping or tearing down running VMs. When Driver is "auto",
// resolving the concrete backend requires statfs(MountPath) to succeed first,
// so an unavailable mount returns CapabilityDegraded with an error. Fatal
// CapabilityUnsupported reports or assembly invariant violations close
// already-opened resources in LIFO order before returning an error.
func (f *Factory) OpenVolumeBackend(ctx context.Context, cfg BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
	if cfg.MountPath == "" {
		report := volumecontract.CapabilityReport{
			Driver:  cfg.Driver,
			State:   volumecontract.CapabilityUnsupported,
			Reason:  "MountPathMissing",
			Message: "volume mount path is required",
		}
		return volumecontract.AssembledVolumeBackend{}, report, fmt.Errorf("%w: volume mount path is required", volumecontract.ErrInvalidVolumeRequest)
	}

	// Reject FUSE mounts delivered via csi-pvc for every driver (including
	// non-JuiceFS FUSE mounts that would otherwise fall through to posix).
	if cfg.DeliveryMode == volumecatalog.DeliveryModeCSIPVC {
		f.mu.RLock()
		statFS := f.statFS
		f.mu.RUnlock()
		if statFS == nil {
			statFS = fsimage.StatFSType
		}
		if fsType, statErr := statFS(cfg.MountPath); statErr == nil && fsType == volumecatalog.FUSESuperMagic {
			report := volumecontract.CapabilityReport{
				Driver:  cfg.Driver,
				State:   volumecontract.CapabilityUnsupported,
				Reason:  "FUSEOverCSIPVCRejected",
				Message: fmt.Sprintf("FUSE filesystem (0x%x) at %q cannot use deliveryMode=%q (mount via host systemd + hostPath instead)", fsType, cfg.MountPath, cfg.DeliveryMode),
			}
			return volumecontract.AssembledVolumeBackend{}, report, fmt.Errorf("%w: %s: %s", volumecontract.ErrUnsupportedDriver, report.Reason, report.Message)
		}
	}

	resolvedKind, err := f.resolveDriverKind(ctx, cfg)
	if err != nil {
		state := volumecontract.CapabilityUnsupported
		reason := reasonVolumeDriverUnsupported
		if !errors.Is(err, volumecontract.ErrUnsupportedDriver) {
			state = volumecontract.CapabilityDegraded
			reason = "VolumeAutoDetectFailed"
		}
		report := volumecontract.CapabilityReport{
			Driver:  cfg.Driver,
			State:   state,
			Reason:  reason,
			Message: err.Error(),
		}
		return volumecontract.AssembledVolumeBackend{}, report, err
	}

	f.mu.RLock()
	opener, ok := f.openers[resolvedKind]
	f.mu.RUnlock()
	if !ok {
		report := volumecontract.CapabilityReport{
			Driver:  resolvedKind,
			State:   volumecontract.CapabilityUnsupported,
			Reason:  reasonVolumeDriverUnsupported,
			Message: fmt.Sprintf("no opener registered for volume driver %q", resolvedKind),
		}
		return volumecontract.AssembledVolumeBackend{}, report, fmt.Errorf("%w: %s", volumecontract.ErrUnsupportedDriver, report.Message)
	}

	cfg.Driver = resolvedKind
	assembled, err := opener(ctx, cfg)
	if err != nil {
		report := volumecontract.CapabilityReport{
			Driver:  resolvedKind,
			State:   volumecontract.CapabilityDegraded,
			Reason:  reasonVolumeBackendOpenFailed,
			Message: err.Error(),
		}
		if errors.Is(err, volumecontract.ErrUnsupportedDriver) {
			report.State = volumecontract.CapabilityUnsupported
			report.Reason = reasonVolumeDriverUnsupported
			return volumecontract.AssembledVolumeBackend{}, report, err
		}
		return volumecontract.AssembledVolumeBackend{}, report, fmt.Errorf("%w: %w", volumecontract.ErrVolumeCapabilityUnavailable, err)
	}

	closeStack := &CloseStack{}
	closeStack.Push(assembled.Close)
	assembled.Close = closeStack.Close

	if assembled.Driver == nil {
		report := volumecontract.CapabilityReport{
			Driver:  resolvedKind,
			State:   volumecontract.CapabilityDegraded,
			Reason:  reasonVolumeDriverMissing,
			Message: "assembled volume backend provides no VolumeDriver",
		}
		baseErr := fmt.Errorf("%w: %s: %s", volumecontract.ErrVolumeCapabilityUnavailable, report.Reason, report.Message)
		return volumecontract.AssembledVolumeBackend{}, report, joinCloseError(baseErr, assembled.Close)
	}
	if assembled.Probe == nil {
		report := volumecontract.CapabilityReport{
			Driver:  resolvedKind,
			State:   volumecontract.CapabilityDegraded,
			Reason:  reasonVolumeProbeMissing,
			Message: "assembled volume backend provides no readiness probe",
		}
		baseErr := fmt.Errorf("%w: %s: %s", volumecontract.ErrVolumeCapabilityUnavailable, report.Reason, report.Message)
		return volumecontract.AssembledVolumeBackend{}, report, joinCloseError(baseErr, assembled.Close)
	}

	report := assembled.Probe(ctx)
	if report.Driver == "" {
		report.Driver = resolvedKind
	}
	switch report.State {
	case volumecontract.CapabilityReady:
		return assembled, report, nil
	case volumecontract.CapabilityDegraded:
		klog.FromContext(ctx).Info("volume backend assembled in degraded state; readiness remains gated by probe",
			"driver", resolvedKind, "mountPath", cfg.MountPath,
			"reason", report.Reason, "message", report.Message)
		return assembled, report, nil
	default:
		baseErr := fmt.Errorf("%w: %s: %s", volumecontract.ErrVolumeCapabilityUnavailable, report.Reason, report.Message)
		return volumecontract.AssembledVolumeBackend{}, report, joinCloseError(baseErr, assembled.Close)
	}
}

func (f *Factory) resolveDriverKind(ctx context.Context, cfg BackendConfig) (volumecontract.DriverKind, error) {
	requested := cfg.Driver
	if requested == "" {
		requested = volumecontract.DriverKindAuto
	}
	if requested != volumecontract.DriverKindAuto {
		def, err := f.catalog.Resolve(requested)
		if err != nil {
			return "", err
		}
		return def.Kind, nil
	}

	f.mu.RLock()
	statFS := f.statFS
	f.mu.RUnlock()
	if statFS == nil {
		statFS = fsimage.StatFSType
	}
	fsType, err := statFS(cfg.MountPath)
	if err != nil {
		return "", fmt.Errorf("%w: %w", volumecontract.ErrVolumeCapabilityUnavailable, err)
	}
	def, err := f.catalog.MatchAuto(ctx, volumecatalog.ProbeInput{
		MountPath:    cfg.MountPath,
		FSType:       fsType,
		DeliveryMode: cfg.DeliveryMode,
	})
	if err != nil {
		return "", err
	}
	return def.Kind, nil
}

func openNFS4Driver(ctx context.Context, cfg BackendConfig) (volumecontract.AssembledVolumeBackend, error) {
	return nfs4driver.Open(ctx, nfs4driver.Config{
		MountPath:              cfg.MountPath,
		NodeName:               cfg.NodeName,
		IOEngine:               cfg.IOEngine,
		Provision:              cfg.Provision,
		OnLeaseConflict:        cfg.OnLeaseConflict,
		ForeignLeaseStaleAfter: cfg.ForeignLeaseStaleAfter,
	})
}

func openJuiceFSDriver(ctx context.Context, cfg BackendConfig) (volumecontract.AssembledVolumeBackend, error) {
	return juicefsdriver.Open(ctx, juicefsdriver.Config{
		MountPath:              cfg.MountPath,
		NodeName:               cfg.NodeName,
		DeliveryMode:           cfg.DeliveryMode,
		IOEngine:               cfg.IOEngine,
		Provision:              cfg.Provision,
		OnLeaseConflict:        cfg.OnLeaseConflict,
		ForeignLeaseStaleAfter: cfg.ForeignLeaseStaleAfter,
	})
}

func openCephFSDriver(ctx context.Context, cfg BackendConfig) (volumecontract.AssembledVolumeBackend, error) {
	return cephfsdriver.Open(ctx, cephfsdriver.Config{
		MountPath:              cfg.MountPath,
		NodeName:               cfg.NodeName,
		IOEngine:               cfg.IOEngine,
		Provision:              cfg.Provision,
		OnLeaseConflict:        cfg.OnLeaseConflict,
		ForeignLeaseStaleAfter: cfg.ForeignLeaseStaleAfter,
	})
}

func openPOSIXDriver(ctx context.Context, cfg BackendConfig) (volumecontract.AssembledVolumeBackend, error) {
	return posixdriver.Open(ctx, posixdriver.Config{
		MountPath:              cfg.MountPath,
		NodeName:               cfg.NodeName,
		DeliveryMode:           cfg.DeliveryMode,
		AllowRootDevice:        cfg.AllowRootDevice,
		IOEngine:               cfg.IOEngine,
		Provision:              cfg.Provision,
		OnLeaseConflict:        cfg.OnLeaseConflict,
		ForeignLeaseStaleAfter: cfg.ForeignLeaseStaleAfter,
	})
}

func joinCloseError(baseErr error, closeFn func() error) error {
	if closeFn == nil {
		return baseErr
	}
	if closeErr := closeFn(); closeErr != nil {
		return errors.Join(baseErr, fmt.Errorf("close volume backend: %w", closeErr))
	}
	return baseErr
}
