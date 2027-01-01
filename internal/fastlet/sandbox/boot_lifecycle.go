package sandbox

// boot_lifecycle.go drives a cold Sandbox from the image-pending phase to a
// committed runtime. The Create RPC parks the Sandbox the moment the runtime
// reports ImageDelivering (the artifact delivery runs in the background on the
// node); this worker polls the delivery state and, once the image is
// committed, boots the runtime through the exact same EnsureSandbox -> commit
// -> data-plane sequence the synchronous create path uses. Delivery failures
// surface as a terminal create-failed phase instead of retrying forever.

import (
	"context"
	"errors"
	"fmt"
	"time"

	"k8s.io/klog/v2"

	"fast-sandbox/internal/observability"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

const (
	// initialImageBootPoll is the first delivery poll delay; it doubles up to
	// maxImageBootPoll between polls.
	initialImageBootPoll = 300 * time.Millisecond
	maxImageBootPoll     = 5 * time.Second
	// imageDeliveryFailLimit is the number of consecutive reported delivery
	// failures after which the Sandbox transitions to create-failed.
	imageDeliveryFailLimit = 3
	// imageBootTimeout bounds one EnsureSandbox boot attempt of the worker.
	imageBootTimeout = 5 * time.Minute
)

type imageBootWorker struct {
	metadata *SandboxMetadata
	cancel   context.CancelFunc
	done     chan struct{}
}

func (m *SandboxManager) pinBootSource(desired fastletapi.SandboxDesiredSpec) func() {
	if m.caps.PinBootSource != nil {
		return m.caps.PinBootSource(desired)
	}
	return func() {}
}

// deliveryForCreate selects the asynchronous artifact-delivery path of one
// create/resume: a Sandbox carrying Restore is delivered as a checkpoint set
// (manifestRef + digest), everything else as an image. It reports false when
// the runtime does not implement the matching optional extension, so callers
// fall back to the synchronous path exactly as before.
func (m *SandboxManager) deliveryForCreate(input *fastletapi.EnsureSandboxInput) (func(context.Context) (ImageDeliveryStatus, error), bool) {
	if input == nil {
		return nil, false
	}
	if input.Sandbox.Desired.LocalOnly {
		// Hard-affinity Publishing consumption must resolve strictly from
		// the node-local cache: skip the async remote pull and take the
		// synchronous boot path, whose local-only resolution fails
		// deterministically with ErrorLocalArtifactUnavailable on a miss
		// instead of parking the Sandbox on a doomed background transfer.
		return nil, false
	}
	if restore := input.Sandbox.Desired.Restore; restore != nil {
		delivery := m.caps.CheckpointDelivery
		if delivery == nil {
			return nil, false
		}
		return func(ctx context.Context) (ImageDeliveryStatus, error) {
			return delivery.DeliverCheckpoint(ctx, restore)
		}, true
	}
	delivery := m.caps.ImageDelivery
	if delivery == nil {
		return nil, false
	}
	return func(ctx context.Context) (ImageDeliveryStatus, error) {
		return delivery.DeliverImage(ctx, input.Sandbox.Desired.Image)
	}, true
}

// parkForImageDelivery parks a cold Sandbox: the placeholder transitions to
// image-pending, the boot worker takes over delivery -> boot progression, and
// the Create RPC returns immediately with a Created observation (runtime
// Creating). Callers of a READY completion poll the Sandbox status instead of
// holding the RPC open for the artifact transfer.
func (m *SandboxManager) parkForImageDelivery(ctx context.Context, req *fastletapi.CreateSandboxRequest, input *fastletapi.EnsureSandboxInput, placeholder *SandboxMetadata, started time.Time) (*fastletapi.CreateSandboxResponse, error) {
	sandboxUID := input.Sandbox.Identity.SandboxUID
	message := fmt.Sprintf("sandbox image %q is being delivered to the node", input.Sandbox.Desired.Image)
	if restore := input.Sandbox.Desired.Restore; restore != nil {
		message = fmt.Sprintf("sandbox checkpoint %s is being pulled from the artifact store", restore.ArtifactDigest)
	}
	m.mu.Lock()
	if m.sandboxes[sandboxUID] != placeholder {
		admission := m.admissionStatusLocked()
		m.mu.Unlock()
		return createFailure(fastletError(fastletapi.ErrorConflict, "Sandbox changed before image delivery parked", true), admission)
	}
	if placeholder.Phase == sandboxStateTerminating {
		admission := m.admissionStatusLocked()
		go m.asyncDelete(observability.DetachRequest(ctx), sandboxUID, placeholder)
		m.mu.Unlock()
		return createFailure(fastletError(fastletapi.ErrorConflict, "Sandbox was deleted while image delivery was starting", false), admission)
	}
	placeholder.Phase = sandboxStateImagePending
	m.runtimeMessages[sandboxUID] = message
	status := m.sandboxStatusLocked(placeholder)
	admission := m.admissionStatusLocked()
	m.mu.Unlock()

	m.startImageBootWorker(ctx, placeholder, req, input, started)
	m.recordDiagnostic(sandboxUID, "info", "runtime", sandboxStateImagePending, message)
	klog.InfoS("sandbox parked for async image delivery", "sandboxID", sandboxUID, "image", input.Sandbox.Desired.Image)
	return &fastletapi.CreateSandboxResponse{
		Disposition: fastletapi.CreateDispositionCreated,
		Sandbox:     &status,
		Admission:   admission,
	}, nil
}

// startImageBootWorker parks the delivery progression of a cold Sandbox. It is
// called after the Create RPC decided to park (parkForImageDelivery). One
// worker per Sandbox; a replacement metadata instance cancels its predecessor.
func (m *SandboxManager) startImageBootWorker(ctx context.Context, metadata *SandboxMetadata, req *fastletapi.CreateSandboxRequest, input *fastletapi.EnsureSandboxInput, started time.Time) {
	uid := metadata.Config.Identity.SandboxUID
	ctx, cancel := context.WithCancel(observability.InheritTrace(observability.DetachRequest(ctx), ctx))
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		cancel()
		return
	}
	if existing, found := m.imageBootWorkers[uid]; found {
		if existing.metadata == metadata {
			m.mu.Unlock()
			cancel()
			return
		}
		existing.cancel()
	}
	done := make(chan struct{})
	m.imageBootWorkers[uid] = imageBootWorker{metadata: metadata, cancel: cancel, done: done}
	m.mu.Unlock()

	reqCopy := *req
	reqCopy.ActionBindings = append([]fastletapi.ActionBindingInput(nil), req.ActionBindings...)
	inputCopy := *input
	// Acquire before spawning so the create call cannot drop its pin first.
	release := m.pinBootSource(inputCopy.Sandbox.Desired)
	go func() {
		defer close(done)
		defer release()
		defer cancel()
		m.runImageBootWorker(ctx, metadata, &reqCopy, &inputCopy, started)
	}()
}

// runImageBootWorker polls the async image delivery until it commits, boots
// the runtime, and hands over to the data-plane lifecycle. It owns the
// cleanup of a parked Sandbox that is deleted while the worker is alive.
func (m *SandboxManager) runImageBootWorker(ctx context.Context, metadata *SandboxMetadata, req *fastletapi.CreateSandboxRequest, input *fastletapi.EnsureSandboxInput, started time.Time) { //nolint:gocognit // pre-existing polling state machine; refactor tracked separately
	uid := metadata.Config.Identity.SandboxUID
	deliver, ok := m.deliveryForCreate(input)
	if !ok {
		m.markCreateFailed(metadata, sandboxStateCreateFailed, ErrUnsupportedRuntime, metadata.Config.Desired.Restore != nil)
		return
	}
	defer func() {
		m.mu.Lock()
		if worker, found := m.imageBootWorkers[uid]; found && worker.metadata == metadata {
			delete(m.imageBootWorkers, uid)
		}
		terminating := m.sandboxes[uid] == metadata && metadata.Phase == sandboxStateTerminating
		m.mu.Unlock()
		if terminating {
			go m.asyncDelete(observability.DetachRequest(ctx), uid, metadata)
		}
	}()

	pollDelay := initialImageBootPoll
	failures := 0
	for {
		if ctx.Err() != nil {
			return
		}
		m.mu.Lock()
		current := m.sandboxes[uid]
		if current != metadata || metadata.Phase != sandboxStateImagePending {
			m.mu.Unlock()
			return
		}
		m.mu.Unlock()

		status, err := deliver(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			failures++
			if failures >= imageDeliveryFailLimit {
				m.markCreateFailed(metadata, sandboxStateCreateFailed, fmt.Errorf("deliver sandbox artifacts for %q: %w", uid, err), metadata.Config.Desired.Restore != nil)
				return
			}
			if !sleepImageBootPoll(ctx, pollDelay) {
				return
			}
			pollDelay = min(pollDelay*2, maxImageBootPoll)
			continue
		}
		failures = 0
		if status == ImageDelivering {
			if !sleepImageBootPoll(ctx, pollDelay) {
				return
			}
			pollDelay = min(pollDelay*2, maxImageBootPoll)
			continue
		}

		// Image delivered: boot the runtime inside the worker. The commit
		// below is identical to the synchronous create tail, so lifecycle
		// hooks, data-plane reconciliation, and readiness observations stay
		// the same regardless of the delivery path.
		klog.InfoS("sandbox artifacts delivered; booting runtime", "sandboxID", uid, "image", input.Sandbox.Desired.Image)
		bootStarted := time.Now()
		bootCtx, cancel := context.WithTimeout(ctx, imageBootTimeout)
		result, ensureErr := m.ensureRuntimeForCreate(m.withEarlyActionHooks(bootCtx, metadata, req), bootStarted, input)
		cancel()
		if ensureErr != nil {
			if errors.Is(ensureErr, ErrImageNotReady) {
				// The committed image vanished under us (cache race): the
				// delivery layer restarts the pull on the next poll.
				pollDelay = initialImageBootPoll
				continue
			}
			m.mu.RLock()
			shuttingDown := m.closing
			m.mu.RUnlock()
			if shuttingDown && ctx.Err() != nil {
				return
			}
			m.failImageBoot(ctx, metadata, ensureErr)
			return
		}
		m.mu.Lock()
		stillPending := m.sandboxes[uid] == metadata && metadata.Phase == sandboxStateImagePending
		if stillPending {
			metadata.Phase = sandboxStateCreating
		}
		m.mu.Unlock()
		if !stillPending {
			return
		}
		_, _, dataPlaneReady, commitFailure := m.commitRuntimeCreate(req, *input, metadata, result)
		if commitFailure != nil {
			return
		}
		m.recordRuntimeReadyAndDispatchHooks(observability.DetachRequest(ctx), result, req, dataPlaneReady)
		// The Create request returned when it parked the Sandbox, so the
		// convergence after the boot is not part of its trace.
		m.continueDataPlaneCreation(observability.DetachRequest(ctx), result, bootStarted, dataPlaneReady)
		return
	}
}

// failImageBoot cleans up a failed boot attempt before reporting it. The
// Sandbox stays image-pending during cleanup, so it keeps its admission
// capacity and a concurrent Delete waits for the worker. If cleanup fails, the
// capacity stays charged until Delete reclaims the runtime.
func (m *SandboxManager) failImageBoot(ctx context.Context, metadata *SandboxMetadata, cause error) {
	m.mu.RLock()
	pending := m.sandboxes[metadata.Config.Identity.SandboxUID] == metadata && metadata.Phase == sandboxStateImagePending
	m.mu.RUnlock()
	if !pending {
		return
	}
	phase := sandboxStateCreateFailed
	checkpointPreserved := metadata.Config.Desired.Restore != nil && errors.Is(cause, runtimecontract.ErrCheckpointPreserved)
	if err := m.cleanupFailedCreate(ctx, metadata); err != nil {
		phase = sandboxStateCreateCleanupFailed
		checkpointPreserved = false
		cause = fmt.Errorf("%w; cleanup failed: %w", cause, err)
	}
	m.markCreateFailed(metadata, phase, cause, checkpointPreserved)
}

// markCreateFailed reports a cold Sandbox whose background boot cannot
// converge. The Sandbox stays managed so the Controller observes the failure,
// and the regular delete path removes it. Only create-failed releases its
// admission capacity; create-cleanup-failed keeps it.
func (m *SandboxManager) markCreateFailed(metadata *SandboxMetadata, phase string, cause error, checkpointPreserved bool) {
	uid := metadata.Config.Identity.SandboxUID
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sandboxes[uid] != metadata {
		return
	}
	if metadata.Phase == sandboxStateTerminating {
		return
	}
	metadata.CheckpointPreserved = checkpointPreserved
	m.setCommitmentPhaseLocked(metadata, phase)
	m.runtimeMessages[uid] = cause.Error()
	m.cacheProtection.ProtectHotUntil(metadata.Config.Desired.Image, m.clock.Now().Add(time.Hour))
	m.recordDiagnosticLocked(uid, "error", "runtime", phase, cause.Error())
	klog.ErrorS(cause, "cold Sandbox create failed", "sandboxID", uid, "image", metadata.Config.Desired.Image)
}

func sleepImageBootPoll(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// cancelImageBootWorkerLocked stops the image boot worker of a Sandbox. The
// caller holds m.mu.
func (m *SandboxManager) cancelImageBootWorkerLocked(metadata *SandboxMetadata) {
	uid := metadata.Config.Identity.SandboxUID
	worker, found := m.imageBootWorkers[uid]
	if !found || worker.metadata != metadata {
		return
	}
	delete(m.imageBootWorkers, uid)
	worker.cancel()
}
