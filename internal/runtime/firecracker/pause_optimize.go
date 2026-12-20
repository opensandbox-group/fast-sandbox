package firecracker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"k8s.io/klog/v2"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/guestcontrol"
	"fast-sandbox/internal/observability"
)

const (
	pauseOptimizeOutcomeApplied            = "applied"
	pauseOptimizeOutcomeTimeoutPartial     = "timeout_partial"
	pauseOptimizeOutcomeSkippedLowRSS      = "skipped_low_rss"
	pauseOptimizeOutcomeSkippedLowCache    = "skipped_low_cache"
	pauseOptimizeOutcomeSkippedNoFPR       = "skipped_no_fpr"
	pauseOptimizeOutcomeSkippedUnsupported = "skipped_unsupported"
	pauseOptimizeOutcomeGuestError         = "guest_error"

	pauseOptimizeMinHostRSSBytes    uint64  = 256 << 20
	pauseOptimizeMinGuestFreedBytes uint64  = 64 << 20
	pauseOptimizeTargetRatio        float64 = 0.80
	pauseOptimizeMinDropDeltaBytes  uint64  = 16 << 20
	pauseOptimizeMinWaveWait                = 2200 * time.Millisecond
	pauseOptimizeSettleWindow               = 400 * time.Millisecond
	pauseOptimizeGuestRPCTimeout            = 1500 * time.Millisecond
	pauseOptimizeTotalBudget                = 3000 * time.Millisecond
	pauseOptimizePollInterval               = 100 * time.Millisecond
)

type pauseOptimizeGuestCaller interface {
	Call(ctx context.Context, req guestcontrol.Request) (guestcontrol.Response, error)
	OptimizePause(ctx context.Context, req guestcontrol.Request, opts *guestcontrol.PauseOptimizeOptions) (guestcontrol.Response, error)
}

// pauseOptimizeHooks overrides OS, guest, and clock primitives for unit tests.
// Nil or zero fields use the production Linux implementations and defaults.
type pauseOptimizeHooks struct {
	guestRPCTimeout time.Duration
	readVMMRSS      func(pid int) (uint64, error)
	resolveGuest    func(ctx context.Context, pid int, gc *artifacts.VMGuestControl, client *Client) (pauseOptimizeGuestCaller, error)
	loadManifest    func(stateRoot, ociRoot string, state *SandboxState) (artifacts.VMManifest, bool, error)
	now             func() time.Time
	sleep           func(ctx context.Context, d time.Duration) error
}

func (e *VMMEngine) pauseOptimizeOps() pauseOptimizeHooks {
	h := pauseOptimizeHooks{
		guestRPCTimeout: pauseOptimizeGuestRPCTimeout,
		readVMMRSS:      readProcStatmRSSBytes,
		resolveGuest: func(ctx context.Context, pid int, gc *artifacts.VMGuestControl, client *Client) (pauseOptimizeGuestCaller, error) {
			return resolveCaptureGuestByPID(ctx, pid, gc, client)
		},
		loadManifest: resumeSourceManifest,
		now:          time.Now,
		sleep:        sleepContext,
	}
	if o := e.cfg.PauseOptimizeHooks; o != nil {
		if o.guestRPCTimeout > 0 {
			h.guestRPCTimeout = o.guestRPCTimeout
		}
		if o.readVMMRSS != nil {
			h.readVMMRSS = o.readVMMRSS
		}
		if o.resolveGuest != nil {
			h.resolveGuest = o.resolveGuest
		}
		if o.loadManifest != nil {
			h.loadManifest = o.loadManifest
		}
		if o.now != nil {
			h.now = o.now
		}
		if o.sleep != nil {
			h.sleep = o.sleep
		}
	}
	return h
}

type pauseOptimizeTelemetry struct {
	outcome              string
	rssBefore            uint64
	rssAfter             uint64
	guestFreed           uint64
	guestCachedBeforeMiB uint64
	guestCachedAfterMiB  uint64
	logErr               error
}

func (e *VMMEngine) maybeOptimizeBeforePause(ctx context.Context, sandboxID string, state *SandboxState, pid int, endpoint string) string {
	h := e.pauseOptimizeOps()
	started := h.now()
	hardDeadline := started.Add(pauseOptimizeTotalBudget)

	optCtx, cancel := context.WithTimeout(ctx, pauseOptimizeTotalBudget)
	defer cancel()
	optCtx, span := observability.Start(optCtx, "fastlet.firecracker.snapshot.pause_optimize")
	defer span.End()

	tel := e.runPauseOptimize(optCtx, h, state, pid, endpoint, hardDeadline)
	reclaimed := saturatingSubU64(tel.rssBefore, tel.rssAfter)
	totalDur := h.now().Sub(started)

	pauseOptimizeAttemptsTotal.WithLabelValues(tel.outcome).Inc()
	pauseOptimizeDurationSeconds.WithLabelValues("total").Observe(totalDur.Seconds())
	if reclaimed > 0 {
		pauseOptimizeReclaimedBytesTotal.Add(float64(reclaimed))
	}
	span.SetAttributes(
		attribute.String("outcome", tel.outcome),
		attribute.Int64("rss_before_mib", int64(tel.rssBefore>>20)),
		attribute.Int64("rss_after_mib", int64(tel.rssAfter>>20)),
		attribute.Int64("reclaimed_mib", int64(reclaimed>>20)),
		attribute.Int64("guest_freed_mib", int64(tel.guestFreed>>20)),
		attribute.Int64("guest_cached_before_mib", int64(tel.guestCachedBeforeMiB)),
		attribute.Int64("guest_cached_after_mib", int64(tel.guestCachedAfterMiB)),
	)
	if tel.logErr != nil {
		klog.InfoS("pre-pause checkpoint optimization fell back to standard pause",
			"sandboxID", sandboxID, "outcome", tel.outcome, "durationMs", totalDur.Milliseconds(), "err", tel.logErr)
	} else {
		klog.V(2).InfoS("pre-pause checkpoint optimization finished",
			"sandboxID", sandboxID, "outcome", tel.outcome,
			"rssBeforeMiB", tel.rssBefore>>20, "rssAfterMiB", tel.rssAfter>>20,
			"reclaimedMiB", reclaimed>>20, "guestFreedMiB", tel.guestFreed>>20,
			"durationMs", totalDur.Milliseconds())
	}
	return tel.outcome
}

func (e *VMMEngine) runPauseOptimize(
	ctx context.Context,
	h pauseOptimizeHooks,
	state *SandboxState,
	pid int,
	endpoint string,
	hardDeadline time.Time,
) pauseOptimizeTelemetry {
	client := e.cfg.NewClient(endpoint)
	defer client.Close()

	guest, rssBefore, outcome, err := e.pauseOptimizePreflight(ctx, h, client, state, pid)
	tel := pauseOptimizeTelemetry{outcome: outcome, rssBefore: rssBefore, rssAfter: rssBefore, logErr: err}
	if outcome != "" {
		return tel
	}

	resp, outcome, err := callGuestOptimizePause(ctx, h, guest)
	if outcome != "" {
		tel.outcome, tel.logErr = outcome, err
		return tel
	}
	if resp.MemoryBefore != nil {
		tel.guestCachedBeforeMiB = resp.MemoryBefore.CachedKiB >> 10
	}
	if resp.MemoryAfter != nil {
		tel.guestCachedAfterMiB = resp.MemoryAfter.CachedKiB >> 10
	}

	tel.guestFreed = computeGuestFreedBytes(resp.MemoryBefore, resp.MemoryAfter)
	if tel.guestFreed < pauseOptimizeMinGuestFreedBytes {
		if currentRSS, readErr := h.readVMMRSS(pid); readErr == nil {
			tel.rssAfter = currentRSS
		}
		tel.outcome = pauseOptimizeOutcomeSkippedLowCache
		return tel
	}

	tel.rssAfter, tel.outcome, tel.logErr = waitPauseOptimizeFPR(ctx, h, pid, rssBefore, tel.guestFreed, hardDeadline)
	return tel
}

func (e *VMMEngine) pauseOptimizePreflight(
	ctx context.Context,
	h pauseOptimizeHooks,
	client *Client,
	state *SandboxState,
	pid int,
) (pauseOptimizeGuestCaller, uint64, string, error) {
	// Live Firecracker balloon configuration is the single source of truth for FPR.
	balloonCfg, err := client.GetBalloon(ctx)
	if err != nil {
		if isAPIStatus(err, http.StatusBadRequest, http.StatusNotFound) {
			return nil, 0, pauseOptimizeOutcomeSkippedNoFPR, nil
		}
		return nil, 0, pauseOptimizeOutcomeGuestError, fmt.Errorf("query balloon config: %w", err)
	}
	if !balloonCfg.FreePageReporting {
		return nil, 0, pauseOptimizeOutcomeSkippedNoFPR, nil
	}
	if pid <= 0 {
		return nil, 0, pauseOptimizeOutcomeGuestError, errors.New("sandbox VMM PID unavailable")
	}
	rssBefore, err := h.readVMMRSS(pid)
	if err != nil {
		return nil, 0, pauseOptimizeOutcomeGuestError, fmt.Errorf("read VMM RSS: %w", err)
	}
	if rssBefore < pauseOptimizeMinHostRSSBytes {
		return nil, rssBefore, pauseOptimizeOutcomeSkippedLowRSS, nil
	}
	manifest, ok, err := h.loadManifest(e.cfg.Config.StateRoot, e.ociRoot, state)
	if err != nil {
		return nil, rssBefore, pauseOptimizeOutcomeGuestError, fmt.Errorf("load source manifest: %w", err)
	}
	if !ok || manifest.GuestControl == nil || manifest.GuestControl.Port != 1234 {
		return nil, rssBefore, pauseOptimizeOutcomeSkippedUnsupported, nil
	}
	guest, err := h.resolveGuest(ctx, pid, manifest.GuestControl, client)
	if err != nil {
		if errors.Is(err, errGuestControlNoVSock) || errors.Is(err, errGuestControlUnsupported) {
			return nil, rssBefore, pauseOptimizeOutcomeSkippedUnsupported, nil
		}
		return nil, rssBefore, pauseOptimizeOutcomeGuestError, fmt.Errorf("resolve guest control: %w", err)
	}
	return guest, rssBefore, "", nil
}

func callGuestOptimizePause(ctx context.Context, h pauseOptimizeHooks, guest pauseOptimizeGuestCaller) (guestcontrol.Response, string, error) {
	guestStarted := h.now()
	rpcCtx, rpcCancel := context.WithTimeout(ctx, h.guestRPCTimeout)
	defer rpcCancel()

	caps, err := guest.Call(rpcCtx, guestcontrol.Request{Protocol: guestcontrol.Protocol, Method: guestControlMethodCapabilities})
	if err != nil {
		pauseOptimizeDurationSeconds.WithLabelValues("guest").Observe(h.now().Sub(guestStarted).Seconds())
		return guestcontrol.Response{}, pauseOptimizeOutcomeGuestError, fmt.Errorf("guest capabilities: %w", err)
	}
	// Omit the optional "optimize" field in Phase 1 so legacy helpers using
	// DisallowUnknownFields() decode cleanly and return "unknown method".
	resp, err := guest.OptimizePause(rpcCtx, guestcontrol.Request{Protocol: guestcontrol.Protocol, Epoch: caps.Epoch}, nil)
	pauseOptimizeDurationSeconds.WithLabelValues("guest").Observe(h.now().Sub(guestStarted).Seconds())
	if err != nil {
		if rpcCtx.Err() == nil && (resp.Error == "unknown method" || errors.Is(err, io.EOF)) {
			return resp, pauseOptimizeOutcomeSkippedUnsupported, nil
		}
		return resp, pauseOptimizeOutcomeGuestError, fmt.Errorf("guest optimize_pause: %w", err)
	}
	return resp, "", nil
}

func waitPauseOptimizeFPR(
	ctx context.Context,
	h pauseOptimizeHooks,
	pid int,
	rssBefore, guestFreed uint64,
	hardDeadline time.Time,
) (uint64, string, error) {
	// Anchor minWaveWait at waitStarted (after drop_caches completes) rather than
	// request start: slow syncfs("/") runs before drop_caches arms Linux's 2s FPR
	// timer, so anchoring earlier would cut off Wave 2 reclamation. When syncfs
	// consumes >800ms of the 3s total budget and reclamation stays below 80%, the
	// hardDeadline exits honestly as timeout_partial without exceeding the SLA.
	waitStarted := h.now()
	targetDrop := uint64(float64(guestFreed) * pauseOptimizeTargetRatio)
	minRSS, rssAfter, lastDropAt := rssBefore, rssBefore, waitStarted
	waitOutcome := pauseOptimizeOutcomeTimeoutPartial
	var waitErr error

	for {
		currentRSS, readErr := h.readVMMRSS(pid)
		if readErr != nil {
			waitOutcome = pauseOptimizeOutcomeGuestError
			waitErr = fmt.Errorf("poll VMM RSS: %w", readErr)
			break
		}
		rssAfter = currentRSS
		if currentRSS < minRSS && minRSS-currentRSS >= pauseOptimizeMinDropDeltaBytes {
			minRSS = currentRSS
			lastDropAt = h.now()
		}
		if saturatingSubU64(rssBefore, rssAfter) >= targetDrop {
			waitOutcome = pauseOptimizeOutcomeApplied
			break
		}
		now := h.now()
		if now.Sub(waitStarted) >= pauseOptimizeMinWaveWait && now.Sub(lastDropAt) >= pauseOptimizeSettleWindow {
			waitOutcome = pauseOptimizeOutcomeApplied
			break
		}
		remaining := hardDeadline.Sub(now)
		if remaining <= 0 || ctx.Err() != nil {
			break
		}
		if err := h.sleep(ctx, min(pauseOptimizePollInterval, remaining)); err != nil {
			break
		}
	}
	pauseOptimizeDurationSeconds.WithLabelValues("fpr_wait").Observe(h.now().Sub(waitStarted).Seconds())
	return rssAfter, waitOutcome, waitErr
}

func computeGuestFreedBytes(before, after *guestcontrol.GuestMemoryStats) uint64 {
	if before == nil || after == nil {
		return 0
	}
	if before.MemFreeKiB > 0 || after.MemFreeKiB > 0 {
		return saturatingSubU64(after.MemFreeKiB, before.MemFreeKiB) * 1024
	}
	return (saturatingSubU64(before.CachedKiB, after.CachedKiB) + saturatingSubU64(before.SReclaimKiB, after.SReclaimKiB)) * 1024
}

func saturatingSubU64(a, b uint64) uint64 {
	if a <= b {
		return 0
	}
	return a - b
}

func readProcStatmRSSBytes(pid int) (uint64, error) {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/statm", pid))
	if err != nil {
		return 0, err
	}
	return parseProcStatmRSSBytes(raw, os.Getpagesize())
}

func parseProcStatmRSSBytes(raw []byte, pageSize int) (uint64, error) {
	if pageSize <= 0 {
		return 0, errors.New("invalid page size")
	}
	fields := strings.Fields(string(raw))
	if len(fields) < 2 {
		return 0, fmt.Errorf("malformed statm content %q", strings.TrimSpace(string(raw)))
	}
	residentPages, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse statm resident pages: %w", err)
	}
	return residentPages * uint64(pageSize), nil
}

func sleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
