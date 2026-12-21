package factory

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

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
	reasonVolumeProbeTimedOut     = "VolumeProbeTimedOut"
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
		if fsType, statErr := f.statFSBounded(ctx, cfg.MountPath, cfg.ProbeTimeout); statErr == nil && fsType == volumecatalog.FUSESuperMagic {
			report := volumecontract.CapabilityReport{
				Driver:  cfg.Driver,
				State:   volumecontract.CapabilityUnsupported,
				Reason:  "FUSEOverCSIPVCRejected",
				Message: fmt.Sprintf("FUSE filesystem (0x%x) at %q cannot use deliveryMode=%q (mount via host systemd + hostPath instead)", fsType, cfg.MountPath, cfg.DeliveryMode),
			}
			return volumecontract.AssembledVolumeBackend{}, report, fmt.Errorf("%w: %s: %s", volumecontract.ErrUnsupportedDriver, report.Reason, report.Message)
		}
	}

	resolvedKind, err := f.resolveDriverKind(ctx, cfg, cfg.ProbeTimeout)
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

	if cfg.ProbeTimeout > 0 {
		// Wrap Probe in a detached bounded single-flight runner only when the
		// caller explicitly opts in (long-lived Fastlet assembly). Callers that
		// reopen a fresh backend on each readiness pass (e.g. hostready) leave
		// ProbeTimeout unset so their outer single-flight guard stays intact.
		assembled.Probe = wrapBoundedSingleFlightProbe(resolvedKind, assembled.Probe, cfg.ProbeTimeout)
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

func (f *Factory) resolveDriverKind(ctx context.Context, cfg BackendConfig, timeout time.Duration) (volumecontract.DriverKind, error) {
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

	fsType, err := f.statFSBounded(ctx, cfg.MountPath, timeout)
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

func (f *Factory) statFSBounded(ctx context.Context, mountPath string, timeout time.Duration) (int64, error) {
	f.mu.RLock()
	statFS := f.statFS
	f.mu.RUnlock()
	if statFS == nil {
		statFS = fsimage.StatFSType
	}
	if timeout <= 0 {
		return statFS(mountPath)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	type statResult struct {
		fsType int64
		err    error
	}
	ch := make(chan statResult, 1)
	go func() {
		fsType, err := statFS(mountPath)
		ch <- statResult{fsType: fsType, err: err}
	}()

	select {
	case res := <-ch:
		return res.fsType, res.err
	case <-waitCtx.Done():
		return 0, fmt.Errorf("statfs %q timed out after %s: %w", mountPath, timeout, waitCtx.Err())
	}
}

type probeFlight struct {
	done     chan struct{}
	timedOut atomic.Bool
	report   volumecontract.CapabilityReport
}

func wrapBoundedSingleFlightProbe(
	driver volumecontract.DriverKind,
	inner volumecontract.ProbeFunc,
	timeout time.Duration,
) volumecontract.ProbeFunc {
	var (
		mu       sync.Mutex
		inFlight *probeFlight
	)
	waitFlight := func(ctx context.Context, flight *probeFlight) volumecontract.CapabilityReport {
		waitCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		select {
		case <-flight.done:
			return flight.report
		case <-waitCtx.Done():
			select {
			case <-flight.done:
				return flight.report
			default:
			}
			flight.timedOut.Store(true)
			return volumecontract.CapabilityReport{
				Driver:  driver,
				State:   volumecontract.CapabilityDegraded,
				Reason:  reasonVolumeProbeTimedOut,
				Message: fmt.Sprintf("volume readiness probe timed out after %s: %v", timeout, waitCtx.Err()),
			}
		}
	}

	return func(ctx context.Context) volumecontract.CapabilityReport {
		if ctx == nil {
			ctx = context.Background()
		}
		mu.Lock()
		if flight := inFlight; flight != nil {
			mu.Unlock()
			if flight.timedOut.Load() {
				return volumecontract.CapabilityReport{
					Driver:  driver,
					State:   volumecontract.CapabilityDegraded,
					Reason:  reasonVolumeProbeTimedOut,
					Message: "previous volume readiness probe is still blocked",
				}
			}
			return waitFlight(ctx, flight)
		}
		flight := &probeFlight{done: make(chan struct{})}
		inFlight = flight
		mu.Unlock()

		probeCtx, probeCancel := context.WithTimeout(context.Background(), timeout)
		go func() {
			defer probeCancel()
			rep := inner(probeCtx)
			if rep.Driver == "" {
				rep.Driver = driver
			}
			flight.report = rep
			close(flight.done)
			mu.Lock()
			if inFlight == flight {
				inFlight = nil
			}
			mu.Unlock()
		}()

		return waitFlight(ctx, flight)
	}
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
