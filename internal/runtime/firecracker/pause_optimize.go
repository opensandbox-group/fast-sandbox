package firecracker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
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
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/runtime/directvm"
)

const (
	pauseOptimizeOutcomeApplied            = "applied"
	pauseOptimizeOutcomeTimeoutPartial     = "timeout_partial"
	pauseOptimizeOutcomeSkippedLowRSS      = "skipped_low_rss"
	pauseOptimizeOutcomeSkippedLowCache    = "skipped_low_cache"
	pauseOptimizeOutcomeSkippedNoFPR       = "skipped_no_fpr"
	pauseOptimizeOutcomeSkippedUnsupported = "skipped_unsupported"
	pauseOptimizeOutcomeGuestError         = "guest_error"
	pauseOptimizeLabelOther                = "other"

	pauseOptimizeMinHostRSSBytes     uint64  = 256 << 20
	pauseOptimizeMinGuestFreedBytes  uint64  = 64 << 20
	pauseOptimizeTargetRatio         float64 = 0.80
	pauseOptimizeMinDropDeltaBytes   uint64  = 16 << 20
	pauseOptimizeMinWaveWait                 = 2200 * time.Millisecond
	pauseOptimizeSettleWindow                = 400 * time.Millisecond
	pauseOptimizeGuestRPCTimeout             = 2500 * time.Millisecond
	pauseOptimizeUnfreezeRPCTimeout          = 500 * time.Millisecond
	pauseOptimizeTotalFPRBudget              = 3000 * time.Millisecond
	pauseOptimizeThawSafetyMargin            = 250 * time.Millisecond
	pauseOptimizePollInterval                = 100 * time.Millisecond
	pauseOptimizeFreezeWorkloadsMs   int64   = 500
	pauseOptimizeFreezeLeaseMs       int64   = 7000
	pauseOptimizeSyncRootfsMs        int64   = 1000
	pauseOptimizeDropCachesMs        int64   = 500
	pauseOptimizeCompactMemoryFullMs int64   = 500
)

type pauseOptimizeGuestCaller interface {
	Call(ctx context.Context, req guestcontrol.Request) (guestcontrol.Response, error)
	OptimizePause(ctx context.Context, req guestcontrol.Request, opts *guestcontrol.PauseOptimizeOptions) (guestcontrol.Response, error)
	UnfreezeWorkloads(ctx context.Context, req guestcontrol.Request) (guestcontrol.Response, error)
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
		loadManifest:    resumeSourceManifest,
		now:             time.Now,
		sleep:           sleepContext,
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
	if h.resolveGuest == nil {
		// resolveCaptureGuestByPID defaults guestcontrol.Client.Timeout to 2s,
		// which would silently truncate our 2.5s guestRPCTimeout inside Client.Call.
		rpcTimeout := h.guestRPCTimeout
		h.resolveGuest = func(ctx context.Context, pid int, gc *artifacts.VMGuestControl, client *Client) (pauseOptimizeGuestCaller, error) {
			guest, err := resolveCaptureGuestByPID(ctx, pid, gc, client)
			if err != nil {
				return nil, err
			}
			guest.Timeout = rpcTimeout
			return guest, nil
		}
	}
	return h
}

func shouldOptimizeBeforePause(spec directvm.CaptureSpec, kind fastletapi.SnapshotKind) bool {
	return spec.Optimize && kind == fastletapi.SnapshotKindCheckpoint && fastletapi.NormalizeSnapshotMode(spec.Mode) == fastletapi.SnapshotModeFull
}

func (e *VMMEngine) maybeOptimizeCapture(
	ctx context.Context,
	spec directvm.CaptureSpec,
	kind fastletapi.SnapshotKind,
	sandboxID string,
	state *SandboxState,
	pid int,
	endpoint string,
	isDiff bool,
) (int64, error) {
	if !shouldOptimizeBeforePause(spec, kind) {
		return 0, nil
	}
	_, rssBefore, err := e.maybeOptimizeBeforePause(ctx, sandboxID, state, pid, endpoint, isDiff)
	if err != nil || rssBefore == 0 {
		return 0, err
	}
	if rssBefore > math.MaxInt64 {
		return math.MaxInt64, nil
	}
	return int64(rssBefore), nil
}

func buildPauseOptimizeOptions(isDiff bool) guestcontrol.PauseOptimizeOptions {
	opts := guestcontrol.PauseOptimizeOptions{
		FreezeWorkloadsMs: pauseOptimizeFreezeWorkloadsMs,
		FreezeLeaseMs:     pauseOptimizeFreezeLeaseMs,
		SyncRootfsMs:      pauseOptimizeSyncRootfsMs,
		DropCachesMs:      pauseOptimizeDropCachesMs,
		CompactMemoryMs:   pauseOptimizeCompactMemoryFullMs,
		IsDiffSnapshot:    isDiff,
	}
	if isDiff {
		opts.CompactMemoryMs = 0
	}
	return opts
}

type pauseOptimizeTelemetry struct {
	outcome              string
	isDiff               bool
	compactMemoryEnabled bool
	workloadsFrozen      bool
	frozenCgroup         string
	fprFlushed           bool
	steps                []guestcontrol.OptimizeStepResult
	rssBefore            uint64
	rssAfter             uint64
	guestFreed           uint64
	guestCachedBeforeMiB uint64
	guestCachedAfterMiB  uint64
	logErr               error
	thawErr              error
}

func (e *VMMEngine) maybeOptimizeBeforePause(
	ctx context.Context,
	sandboxID string,
	state *SandboxState,
	pid int,
	endpoint string,
	isDiff bool,
) (string, uint64, error) {
	h := e.pauseOptimizeOps()
	started := h.now()

	optCtx, span := observability.Start(ctx, "fastlet.firecracker.snapshot.pause_optimize")
	defer span.End()

	tel := e.runPauseOptimize(optCtx, h, sandboxID, state, pid, endpoint, isDiff)
	if tel.thawErr != nil {
		tel.outcome = pauseOptimizeOutcomeGuestError
		tel.logErr = tel.thawErr
	}
	reclaimed := saturatingSubU64(tel.rssBefore, tel.rssAfter)
	totalDur := h.now().Sub(started)

	pauseOptimizeAttemptsTotal.WithLabelValues(tel.outcome).Inc()
	pauseOptimizeDurationSeconds.WithLabelValues("total").Observe(totalDur.Seconds())
	if reclaimed > 0 {
		pauseOptimizeReclaimedBytesTotal.Add(float64(reclaimed))
	}

	attrs := []attribute.KeyValue{
		attribute.String("outcome", tel.outcome),
		attribute.Bool("is_diff", tel.isDiff),
		attribute.Bool("workload_frozen", tel.workloadsFrozen),
		attribute.String("frozen_cgroup", tel.frozenCgroup),
		attribute.Bool("compact_memory_enabled", tel.compactMemoryEnabled),
		attribute.Bool("fpr_flushed", tel.fprFlushed),
		attribute.Int64("rss_before_mib", int64(tel.rssBefore>>20)),
		attribute.Int64("rss_after_mib", int64(tel.rssAfter>>20)),
		attribute.Int64("reclaimed_mib", int64(reclaimed>>20)),
		attribute.Int64("guest_freed_mib", int64(tel.guestFreed>>20)),
		attribute.Int64("guest_cached_before_mib", int64(tel.guestCachedBeforeMiB)),
		attribute.Int64("guest_cached_after_mib", int64(tel.guestCachedAfterMiB)),
	}
	for _, step := range tel.steps {
		attrs = append(attrs, attribute.String("step."+step.Step+".outcome", step.Outcome))
	}
	span.SetAttributes(attrs...)

	if tel.thawErr != nil {
		klog.ErrorS(tel.thawErr, "aborting checkpoint capture because workload cgroup thaw could not be confirmed",
			"sandboxID", sandboxID, "isDiff", tel.isDiff, "durationMs", totalDur.Milliseconds())
	} else if tel.logErr != nil {
		klog.InfoS("pre-pause checkpoint optimization fell back to standard pause",
			"sandboxID", sandboxID, "outcome", tel.outcome, "isDiff", tel.isDiff,
			"durationMs", totalDur.Milliseconds(), "err", tel.logErr)
	} else {
		klog.V(2).InfoS("pre-pause checkpoint optimization finished",
			"sandboxID", sandboxID, "outcome", tel.outcome, "isDiff", tel.isDiff,
			"workloadFrozen", tel.workloadsFrozen, "frozenCgroup", tel.frozenCgroup,
			"fprFlushed", tel.fprFlushed,
			"rssBeforeMiB", tel.rssBefore>>20, "rssAfterMiB", tel.rssAfter>>20,
			"reclaimedMiB", reclaimed>>20, "guestFreedMiB", tel.guestFreed>>20,
			"durationMs", totalDur.Milliseconds())
	}
	return tel.outcome, tel.rssBefore, tel.thawErr
}

func (e *VMMEngine) runPauseOptimize(
	ctx context.Context,
	h pauseOptimizeHooks,
	sandboxID string,
	state *SandboxState,
	pid int,
	endpoint string,
	isDiff bool,
) (tel pauseOptimizeTelemetry) {
	opts := buildPauseOptimizeOptions(isDiff)
	tel = pauseOptimizeTelemetry{
		isDiff:               isDiff,
		compactMemoryEnabled: opts.CompactMemoryMs > 0,
	}

	client := e.cfg.NewClient(endpoint)
	defer client.Close()

	guest, rssBefore, outcome, err := e.pauseOptimizePreflight(ctx, h, client, state, pid)
	tel.rssBefore, tel.rssAfter = rssBefore, rssBefore
	if outcome != "" {
		tel.outcome, tel.logErr = outcome, err
		return tel
	}

	// Discover supported methods before sending PauseOptimizeOptions so legacy
	// helpers running DisallowUnknownFields() never disconnect on unknown fields.
	capsCtx, capsCancel := context.WithTimeout(ctx, h.guestRPCTimeout)
	caps, err := guest.Call(capsCtx, guestcontrol.Request{Protocol: guestcontrol.Protocol, Method: guestControlMethodCapabilities})
	capsCancel()
	if err != nil {
		tel.outcome = pauseOptimizeOutcomeGuestError
		tel.logErr = fmt.Errorf("guest capabilities: %w", err)
		return tel
	}
	if !caps.SupportsMethod(guestcontrol.MethodOptimizePause) {
		tel.outcome = pauseOptimizeOutcomeSkippedUnsupported
		return tel
	}
	if !caps.SupportsMethod(guestcontrol.MethodUnfreezeWorkloads) {
		opts.FreezeWorkloadsMs = 0
	}

	// Arm mandatory thaw barrier before dispatching optimize_pause so any error,
	// timeout, or cancellation still requires a live thaw confirmation strictly
	// before dumpFullSnapshotWindow / PauseVM.
	optimizeDispatchedAt := h.now()
	opID := newPauseOptimizeOperationID(h.now)
	mayBeFrozen := opts.FreezeWorkloadsMs > 0
	defer func() {
		if !mayBeFrozen {
			return
		}
		if thawErr := ensureWorkloadsThawed(
			ctx, h, guest, caps.Epoch, opID, optimizeDispatchedAt,
			time.Duration(opts.FreezeLeaseMs)*time.Millisecond, sandboxID,
		); thawErr != nil {
			tel.thawErr = thawErr
		}
	}()

	guestStarted := h.now()
	rpcCtx, rpcCancel := context.WithTimeout(ctx, h.guestRPCTimeout)
	resp, err := guest.OptimizePause(rpcCtx, guestcontrol.Request{Protocol: guestcontrol.Protocol, Epoch: caps.Epoch, OperationID: opID}, &opts)
	rpcCancel()
	pauseOptimizeDurationSeconds.WithLabelValues("guest").Observe(h.now().Sub(guestStarted).Seconds())

	if err != nil {
		if resp.Error == guestcontrol.OptimizeErrorUnsafeKernel {
			mayBeFrozen = false
			tel.outcome = guestcontrol.OptimizeErrorUnsafeKernel
			return tel
		}
		if rpcCtx.Err() == nil && resp.Error == "unknown method" {
			mayBeFrozen = false
			tel.outcome = pauseOptimizeOutcomeSkippedUnsupported
			return tel
		}
		tel.outcome = pauseOptimizeOutcomeGuestError
		tel.logErr = fmt.Errorf("guest optimize_pause: %w", err)
		return tel
	}

	if !resp.WorkloadsFrozen {
		mayBeFrozen = false
	}
	sanitizedSteps := sanitizeOptimizeSteps(resp.OptimizeSteps)
	tel.workloadsFrozen = resp.WorkloadsFrozen
	tel.frozenCgroup = sanitizeFrozenCgroup(resp.FrozenCgroup)
	tel.fprFlushed = resp.FPRFlushed
	tel.steps = sanitizedSteps
	recordPauseOptimizeStepMetrics(sanitizedSteps, resp.WorkloadsFrozen)

	if resp.MemoryBefore != nil {
		tel.guestCachedBeforeMiB = resp.MemoryBefore.CachedKiB >> 10
	}
	if resp.MemoryAfter != nil {
		tel.guestCachedAfterMiB = resp.MemoryAfter.CachedKiB >> 10
	}
	tel.guestFreed = computeGuestFreedBytes(resp.MemoryBefore, resp.MemoryAfter)

	if resp.FPRFlushed || tel.guestFreed < pauseOptimizeMinGuestFreedBytes {
		if currentRSS, readErr := h.readVMMRSS(pid); readErr == nil {
			tel.rssAfter = currentRSS
		}
		tel.outcome = pauseOptimizeOutcomeSkippedLowCache
		if resp.FPRFlushed {
			tel.outcome = pauseOptimizeOutcomeApplied
		}
		return tel
	}

	tel.rssAfter, tel.outcome, tel.logErr = waitPauseOptimizeFPR(ctx, h, pid, rssBefore, tel.guestFreed)
	return tel
}

// sanitizeOptimizeSteps bounds untrusted guest-reported steps to the closed
// OSEP-0039 step and outcome enums so a malicious guest cannot cause Prometheus
// or OTel label cardinality explosion.
func sanitizeOptimizeSteps(raw []guestcontrol.OptimizeStepResult) []guestcontrol.OptimizeStepResult {
	if len(raw) == 0 {
		return nil
	}
	out := make([]guestcontrol.OptimizeStepResult, 0, min(len(raw), 6))
	seen := make(map[string]struct{}, 6)
	for _, s := range raw {
		if !isKnownOptimizeStep(s.Step) {
			continue
		}
		if _, dup := seen[s.Step]; dup {
			continue
		}
		seen[s.Step] = struct{}{}
		dur := max(0, s.DurationMs)
		out = append(out, guestcontrol.OptimizeStepResult{
			Step:       s.Step,
			Outcome:    normalizeOptimizeOutcome(s.Outcome),
			DurationMs: dur,
		})
	}
	return out
}

func isKnownOptimizeStep(step string) bool {
	switch step {
	case guestcontrol.OptimizeStepFreezeWorkloads,
		guestcontrol.OptimizeStepSyncRootfs,
		guestcontrol.OptimizeStepTrimRootfs,
		guestcontrol.OptimizeStepDropCaches,
		guestcontrol.OptimizeStepCompactMemory,
		guestcontrol.OptimizeStepFlushFPR:
		return true
	default:
		return false
	}
}

func normalizeOptimizeOutcome(outcome string) string {
	switch outcome {
	case guestcontrol.OptimizeOutcomeOK,
		guestcontrol.OptimizeOutcomeSkippedDisabled,
		guestcontrol.OptimizeOutcomeSkippedNoCgroup,
		guestcontrol.OptimizeOutcomeSkippedUnsupported,
		guestcontrol.OptimizeOutcomeTimedOut,
		guestcontrol.OptimizeOutcomeError:
		return outcome
	default:
		return pauseOptimizeLabelOther
	}
}

func sanitizeFrozenCgroup(path string) string {
	switch path {
	case "",
		"/sys/fs/cgroup/fsb-workload/opensandbox-workload",
		"/sys/fs/cgroup/opensandbox-workload",
		"/sys/fs/cgroup/fsb-workload":
		return path
	default:
		return pauseOptimizeLabelOther
	}
}

func recordPauseOptimizeStepMetrics(steps []guestcontrol.OptimizeStepResult, workloadsFrozen bool) {
	for _, step := range steps {
		pauseOptimizeStepDurationSeconds.WithLabelValues(step.Step, step.Outcome).Observe(float64(step.DurationMs) / 1000.0)
		if step.Step == guestcontrol.OptimizeStepFreezeWorkloads {
			freezeLabel := pauseOptimizeLabelOther
			switch step.Outcome {
			case guestcontrol.OptimizeOutcomeOK:
				if workloadsFrozen {
					freezeLabel = "frozen"
				}
			case guestcontrol.OptimizeOutcomeSkippedNoCgroup,
				guestcontrol.OptimizeOutcomeSkippedDisabled,
				guestcontrol.OptimizeOutcomeTimedOut,
				guestcontrol.OptimizeOutcomeError:
				freezeLabel = step.Outcome
			}
			pauseOptimizeWorkloadFreezeTotal.WithLabelValues(freezeLabel).Inc()
		}
	}
}

func newPauseOptimizeOperationID(now func() time.Time) string {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err == nil {
		return "opt-" + hex.EncodeToString(raw[:])
	}
	return fmt.Sprintf("opt-%d", now().UnixNano())
}

func ensureWorkloadsThawed(
	ctx context.Context,
	h pauseOptimizeHooks,
	guest pauseOptimizeGuestCaller,
	epoch, opID string,
	dispatchedAt time.Time,
	lease time.Duration,
	sandboxID string,
) error {
	started := h.now()
	defer func() {
		pauseOptimizeDurationSeconds.WithLabelValues("unfreeze").Observe(h.now().Sub(started).Seconds())
	}()

	thawBase := context.WithoutCancel(ctx)
	tryThaw := func() (guestcontrol.Response, error) {
		tCtx, cancel := context.WithTimeout(thawBase, pauseOptimizeUnfreezeRPCTimeout)
		defer cancel()
		return guest.UnfreezeWorkloads(tCtx, guestcontrol.Request{Protocol: guestcontrol.Protocol, Epoch: epoch, OperationID: opID})
	}

	var lastErr error
	for range 2 {
		resp, err := tryThaw()
		if err == nil {
			return nil
		}
		lastErr = err
		if resp.Error == "agent epoch mismatch" {
			return fmt.Errorf("workload cgroup thaw unconfirmed (agent epoch mismatch): %w", err)
		}
	}
	klog.InfoS("workload cgroup thaw unconfirmed; waiting for guest auto-thaw lease before re-probing",
		"sandboxID", sandboxID, "err", lastErr)
	if ctx.Err() != nil {
		return fmt.Errorf("workload cgroup thaw unconfirmed: %w", lastErr)
	}
	if lease <= 0 {
		lease = time.Duration(pauseOptimizeFreezeLeaseMs) * time.Millisecond
	}
	waitUntil := dispatchedAt.Add(lease + pauseOptimizeThawSafetyMargin)
	if rem := waitUntil.Sub(h.now()); rem > 0 {
		if err := h.sleep(ctx, rem); err != nil {
			return fmt.Errorf("workload cgroup thaw unconfirmed while waiting for guest lease: %w", err)
		}
	}
	// If fsb-guest-control exited after setting cgroup.freeze=1, its in-process
	// auto-thaw timer died with it and the startup guard blocks a replacement in
	// this boot. Require a live thaw ACK after the lease window before allowing
	// PauseVM so a frozen workload cgroup is never persisted into a checkpoint.
	if _, err := tryThaw(); err != nil {
		return fmt.Errorf("workload cgroup thaw unconfirmed after lease expiry: %w", err)
	}
	return nil
}

func (e *VMMEngine) pauseOptimizePreflight(
	ctx context.Context,
	h pauseOptimizeHooks,
	client *Client,
	state *SandboxState,
	pid int,
) (pauseOptimizeGuestCaller, uint64, string, error) {
	// Live Firecracker balloon configuration is the single source of truth for FPR.
	preflightCtx, cancel := context.WithTimeout(ctx, h.guestRPCTimeout)
	defer cancel()
	balloonCfg, err := client.GetBalloon(preflightCtx)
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
	guest, err := h.resolveGuest(preflightCtx, pid, manifest.GuestControl, client)
	if err != nil {
		if errors.Is(err, errGuestControlNoVSock) || errors.Is(err, errGuestControlUnsupported) {
			return nil, rssBefore, pauseOptimizeOutcomeSkippedUnsupported, nil
		}
		return nil, rssBefore, pauseOptimizeOutcomeGuestError, fmt.Errorf("resolve guest control: %w", err)
	}
	return guest, rssBefore, "", nil
}

func waitPauseOptimizeFPR(
	ctx context.Context,
	h pauseOptimizeHooks,
	pid int,
	rssBefore, guestFreed uint64,
) (uint64, string, error) {
	waitStarted := h.now()
	hardDeadline := waitStarted.Add(pauseOptimizeTotalFPRBudget)
	targetDrop := uint64(float64(guestFreed) * pauseOptimizeTargetRatio)
	minRSS, rssAfter, lastDropAt := rssBefore, rssBefore, waitStarted
	waves := 0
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
		now := h.now()
		if currentRSS < minRSS && minRSS-currentRSS >= pauseOptimizeMinDropDeltaBytes {
			if waves == 0 || now.Sub(lastDropAt) >= pauseOptimizeSettleWindow {
				waves++
			}
			minRSS = currentRSS
			lastDropAt = now
		}
		if saturatingSubU64(rssBefore, rssAfter) >= targetDrop {
			waitOutcome = pauseOptimizeOutcomeApplied
			break
		}
		// Linux mm/page_reporting.c spaces waves by PAGE_REPORTING_DELAY (2s).
		// Require either a full inter-wave quiet window since the last drop or
		// a short settle window after >=2 distinct waves so the 400ms settle
		// window never mistakes the 2s Wave 1 -> Wave 2 gap for convergence.
		if now.Sub(lastDropAt) >= pauseOptimizeMinWaveWait ||
			(waves >= 2 && now.Sub(waitStarted) >= pauseOptimizeMinWaveWait && now.Sub(lastDropAt) >= pauseOptimizeSettleWindow) {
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
