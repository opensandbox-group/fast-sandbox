package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	volumecontract "fast-sandbox/internal/volume/contract"
	volumefactory "fast-sandbox/internal/volume/factory"
)

const (
	reasonVolumeAutoResolveTimedOut = "VolumeProbeTimedOut"
	reasonVolumeBackendClosed       = "VolumeBackendClosed"
	msgVolumeBackendClosed          = "volume backend is closed"
)

func closedAutoVolumeReport() volumecontract.CapabilityReport {
	return volumecontract.CapabilityReport{
		Driver:  volumecontract.DriverKindAuto,
		State:   volumecontract.CapabilityDegraded,
		Reason:  reasonVolumeBackendClosed,
		Message: msgVolumeBackendClosed,
	}
}

type volumeBackendOpener func(context.Context, volumefactory.BackendConfig) (volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error)

func isAutoVolumeDriver(driver volumecontract.DriverKind) bool {
	return driver == "" || driver == volumecontract.DriverKindAuto
}

func isFatalVolumeOpenError(err error) bool {
	return errors.Is(err, volumecontract.ErrUnsupportedDriver) || errors.Is(err, volumecontract.ErrInvalidVolumeRequest)
}

type autoOpenFlight struct {
	done     chan struct{}
	probeCtx context.Context
	timedOut atomic.Bool
	report   volumecontract.CapabilityReport
	err      error
}

// deferredAutoVolumeBackend manages Fastlet's long-lived driver=auto volume
// assembly. It never caches a degraded auto-detected driver (such as a fallback
// posix backend opened before a JuiceFS/NFS mount arrives) and runs discovery
// behind a bounded single-flight guard so stalled statfs/MatchAuto/Probe
// syscalls neither block startup nor pile up goroutines across heartbeats.
type deferredAutoVolumeBackend struct {
	cfg     volumefactory.BackendConfig
	openFn  volumeBackendOpener
	timeout time.Duration

	mu       sync.Mutex
	closed   bool
	resolved *volumecontract.AssembledVolumeBackend
	inFlight *autoOpenFlight
}

var _ volumecontract.VolumeDriver = (*deferredAutoVolumeBackend)(nil)

func newDeferredAutoVolumeBackend(
	cfg volumefactory.BackendConfig,
	openFn volumeBackendOpener,
	timeout time.Duration,
) *deferredAutoVolumeBackend {
	if timeout <= 0 {
		timeout = volumeStartupProbeTimeout
	}
	return &deferredAutoVolumeBackend{
		cfg:     cfg,
		openFn:  openFn,
		timeout: timeout,
	}
}

// startupAttempt runs one bounded resolution pass during Fastlet startup.
// Fatal configuration errors (unsupported driver / invalid request) fail fast;
// transient/degraded/timed-out states leave the backend unresolved so Fastlet
// starts cleanly and re-resolves on subsequent probes or volume operations.
func (b *deferredAutoVolumeBackend) startupAttempt(ctx context.Context) (volumecontract.CapabilityReport, error) {
	_, report, err := b.resolveAttempt(ctx)
	if err != nil && isFatalVolumeOpenError(err) {
		_ = b.Close()
		return report, err
	}
	return report, nil
}

func (b *deferredAutoVolumeBackend) Probe(ctx context.Context) volumecontract.CapabilityReport {
	b.mu.Lock()
	resolved := b.resolved
	closed := b.closed
	b.mu.Unlock()
	if closed {
		return closedAutoVolumeReport()
	}
	if resolved != nil && resolved.Probe != nil {
		return resolved.Probe(ctx)
	}
	resolved, report, _ := b.resolveAttempt(ctx)
	if report.State != "" {
		return report
	}
	if resolved != nil && resolved.Probe != nil {
		return resolved.Probe(ctx)
	}
	return volumecontract.CapabilityReport{
		Driver:  volumecontract.DriverKindAuto,
		State:   volumecontract.CapabilityDegraded,
		Reason:  "VolumeAutoDetectPending",
		Message: "auto-detected volume backend is not yet ready",
	}
}

func (b *deferredAutoVolumeBackend) Close() error {
	b.mu.Lock()
	b.closed = true
	resolved := b.resolved
	b.resolved = nil
	b.mu.Unlock()
	if resolved != nil && resolved.Close != nil {
		return resolved.Close()
	}
	return nil
}

func (b *deferredAutoVolumeBackend) Name() volumecontract.DriverKind {
	b.mu.Lock()
	resolved := b.resolved
	b.mu.Unlock()
	if resolved != nil && resolved.Driver != nil {
		return resolved.Driver.Name()
	}
	return volumecontract.DriverKindAuto
}

func (b *deferredAutoVolumeBackend) Prepare(ctx context.Context, owner fastletapi.SandboxIdentity, req volumecontract.VolumeRequest) (volumecontract.PreparedVolume, error) {
	drv, err := b.requireDriver(ctx)
	if err != nil {
		return volumecontract.PreparedVolume{}, err
	}
	return drv.Prepare(ctx, owner, req)
}

func (b *deferredAutoVolumeBackend) MarkMounted(ctx context.Context, owner fastletapi.SandboxIdentity, claimName string) error {
	drv, err := b.requireDriver(ctx)
	if err != nil {
		return err
	}
	return drv.MarkMounted(ctx, owner, claimName)
}

func (b *deferredAutoVolumeBackend) SyncPause(ctx context.Context, owner fastletapi.SandboxIdentity, claimName string) (volumecontract.PausedVolumeHandle, error) {
	drv, err := b.requireDriver(ctx)
	if err != nil {
		return volumecontract.PausedVolumeHandle{}, err
	}
	return drv.SyncPause(ctx, owner, claimName)
}

func (b *deferredAutoVolumeBackend) PrepareResume(ctx context.Context, owner fastletapi.SandboxIdentity, handle volumecontract.PausedVolumeHandle) (volumecontract.PreparedVolume, error) {
	drv, err := b.requireDriver(ctx)
	if err != nil {
		return volumecontract.PreparedVolume{}, err
	}
	return drv.PrepareResume(ctx, owner, handle)
}

func (b *deferredAutoVolumeBackend) Recover(ctx context.Context, owner fastletapi.SandboxIdentity, persisted volumecontract.PersistedVolumeAttachment) (volumecontract.PreparedVolume, error) {
	drv, err := b.requireDriver(ctx)
	if err != nil {
		return volumecontract.PreparedVolume{}, err
	}
	return drv.Recover(ctx, owner, persisted)
}

func (b *deferredAutoVolumeBackend) Release(ctx context.Context, owner fastletapi.SandboxIdentity, claimName string, opts volumecontract.ReleaseOptions) error {
	drv, err := b.requireDriver(ctx)
	if err != nil {
		return err
	}
	return drv.Release(ctx, owner, claimName, opts)
}

func (b *deferredAutoVolumeBackend) requireDriver(ctx context.Context) (volumecontract.VolumeDriver, error) {
	b.mu.Lock()
	resolved := b.resolved
	closed := b.closed
	b.mu.Unlock()
	if closed {
		return nil, fmt.Errorf("%w: %s", volumecontract.ErrVolumeCapabilityUnavailable, msgVolumeBackendClosed)
	}
	if resolved != nil && resolved.Driver != nil {
		return resolved.Driver, nil
	}
	resolved, _, err := b.resolveAttempt(ctx)
	if err != nil {
		return nil, err
	}
	if resolved == nil || resolved.Driver == nil {
		return nil, fmt.Errorf("%w: auto-detected volume backend is not yet ready", volumecontract.ErrVolumeCapabilityUnavailable)
	}
	return resolved.Driver, nil
}

func (b *deferredAutoVolumeBackend) resolveAttempt(ctx context.Context) (*volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, closedAutoVolumeReport(), fmt.Errorf("%w: %s", volumecontract.ErrVolumeCapabilityUnavailable, msgVolumeBackendClosed)
	}
	if b.resolved != nil {
		resolved := b.resolved
		b.mu.Unlock()
		return resolved, volumecontract.CapabilityReport{}, nil
	}
	if flight := b.inFlight; flight != nil {
		b.mu.Unlock()
		if flight.timedOut.Load() {
			return nil, volumecontract.CapabilityReport{
				Driver:  volumecontract.DriverKindAuto,
				State:   volumecontract.CapabilityDegraded,
				Reason:  reasonVolumeAutoResolveTimedOut,
				Message: "previous volume backend auto-detection is still blocked",
			}, fmt.Errorf("%w: previous volume backend auto-detection is still blocked", volumecontract.ErrVolumeCapabilityUnavailable)
		}
		return b.waitFlight(ctx, flight)
	}

	openCtx, openCancel := context.WithTimeout(context.Background(), b.timeout)
	flight := &autoOpenFlight{done: make(chan struct{}), probeCtx: openCtx}
	b.inFlight = flight
	b.mu.Unlock()

	openCfg := b.cfg
	// Run OpenVolumeBackend synchronously inside this single-flight goroutine
	// so a hung statfs/MatchAuto/Probe syscall keeps inFlight active instead of
	// detaching untracked goroutines on subsequent retries.
	openCfg.ProbeTimeout = 0
	go func() {
		defer openCancel()
		assembled, report, err := b.openFn(openCtx, openCfg)
		b.finishFlight(flight, assembled, report, err)
	}()

	return b.waitFlight(ctx, flight)
}

func (b *deferredAutoVolumeBackend) finishFlight(
	flight *autoOpenFlight,
	assembled volumecontract.AssembledVolumeBackend,
	report volumecontract.CapabilityReport,
	err error,
) {
	if err != nil {
		if assembled.Close != nil {
			_ = assembled.Close()
		}
		if report.State == "" {
			report = volumecontract.CapabilityReport{
				Driver:  volumecontract.DriverKindAuto,
				State:   volumecontract.CapabilityDegraded,
				Reason:  "VolumeAutoDetectFailed",
				Message: err.Error(),
			}
		}
		b.completeFlight(flight, nil, report, err)
		return
	}

	// Never pin a degraded auto-detected backend (e.g. fallback posix before a
	// shared JuiceFS/NFS mount arrives): close it and retry on future calls.
	if report.State != volumecontract.CapabilityReady {
		if assembled.Close != nil {
			_ = assembled.Close()
		}
		degradedErr := fmt.Errorf("%w: auto-detected volume driver %q is %s (%s): %s",
			volumecontract.ErrVolumeCapabilityUnavailable, report.Driver, report.State, report.Reason, report.Message)
		b.completeFlight(flight, nil, report, degradedErr)
		return
	}

	driverKind := report.Driver
	if driverKind == "" && assembled.Driver != nil {
		driverKind = assembled.Driver.Name()
	}
	if assembled.Probe != nil && b.timeout > 0 && !assembled.ProbeBounded {
		assembled.Probe = volumefactory.WrapBoundedSingleFlightProbe(driverKind, assembled.Probe, b.timeout)
		assembled.ProbeBounded = true
	}
	pinned := assembled
	b.completeFlight(flight, &pinned, report, nil)
}

func (b *deferredAutoVolumeBackend) completeFlight(
	flight *autoOpenFlight,
	pinned *volumecontract.AssembledVolumeBackend,
	report volumecontract.CapabilityReport,
	err error,
) {
	var closeLate func() error
	b.mu.Lock()
	if pinned != nil {
		if b.closed {
			closeLate = pinned.Close
			report = closedAutoVolumeReport()
			err = fmt.Errorf("%w: %s", volumecontract.ErrVolumeCapabilityUnavailable, msgVolumeBackendClosed)
		} else {
			b.resolved = pinned
		}
	}
	flight.report = report
	flight.err = err
	close(flight.done)
	if b.inFlight == flight {
		b.inFlight = nil
	}
	b.mu.Unlock()

	if closeLate != nil {
		_ = closeLate()
	}
}

func (b *deferredAutoVolumeBackend) waitFlight(
	ctx context.Context,
	flight *autoOpenFlight,
) (*volumecontract.AssembledVolumeBackend, volumecontract.CapabilityReport, error) {
	select {
	case <-flight.done:
		b.mu.Lock()
		resolved := b.resolved
		b.mu.Unlock()
		return resolved, flight.report, flight.err
	case <-flight.probeCtx.Done():
		select {
		case <-flight.done:
			b.mu.Lock()
			resolved := b.resolved
			b.mu.Unlock()
			return resolved, flight.report, flight.err
		default:
		}
		if errors.Is(flight.probeCtx.Err(), context.DeadlineExceeded) {
			flight.timedOut.Store(true)
		}
		report := volumecontract.CapabilityReport{
			Driver:  volumecontract.DriverKindAuto,
			State:   volumecontract.CapabilityDegraded,
			Reason:  reasonVolumeAutoResolveTimedOut,
			Message: fmt.Sprintf("volume backend auto-detection timed out after %s: %v", b.timeout, flight.probeCtx.Err()),
		}
		return nil, report, fmt.Errorf("%w: %s", volumecontract.ErrVolumeCapabilityUnavailable, report.Message)
	case <-ctx.Done():
		select {
		case <-flight.done:
			b.mu.Lock()
			resolved := b.resolved
			b.mu.Unlock()
			return resolved, flight.report, flight.err
		default:
		}
		report := volumecontract.CapabilityReport{
			Driver:  volumecontract.DriverKindAuto,
			State:   volumecontract.CapabilityDegraded,
			Reason:  "VolumeProbeCanceled",
			Message: fmt.Sprintf("volume backend auto-detection wait canceled: %v", ctx.Err()),
		}
		return nil, report, fmt.Errorf("%w: %w", volumecontract.ErrVolumeCapabilityUnavailable, ctx.Err())
	}
}
