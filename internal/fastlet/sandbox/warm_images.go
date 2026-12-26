package sandbox

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
	"unicode/utf8"

	"k8s.io/klog/v2"

	fastletcache "fast-sandbox/internal/fastlet/cache"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

const (
	warmImageStatePulling = "Pulling"
	warmImageStateCached  = "Cached"
	warmImageStateFailed  = "Failed"

	defaultWarmPullConcurrency = 2
	defaultWarmRetryInitial    = 10 * time.Second
	defaultWarmRetryMax        = 5 * time.Minute
	defaultWarmHardPullTimeout = 15 * time.Minute
	warmImageErrorMaxBytes     = 512
)

type warmPullTask struct {
	image      string
	token      uint64
	hardCancel bool
	detached   bool
	cancel     context.CancelFunc
	done       chan struct{}
}

// warmImageReconciler owns the Fastlet-local warmImages desired set, pull
// concurrency, per-image exponential backoff, and tiered cancellation state.
// It keeps its own mutex decoupled from SandboxManager.mu and never holds any
// lock across runtime PullImage calls.
type warmImageReconciler struct {
	podUID          string
	cacheEpoch      string
	cache           runtimecontract.ArtifactCache
	protection      *fastletcache.ProtectionIndex
	clock           Clock
	maxConcurrent   int
	initialBackoff  time.Duration
	maxBackoff      time.Duration
	hardPullTimeout time.Duration
	shutdownGrace   time.Duration

	mu           sync.Mutex
	generation   int64
	revision     string
	desiredOrder []string
	desired      map[string]uint64
	nextToken    uint64
	states       map[string]fastletapi.WarmImageState
	backoff      map[string]time.Duration
	retryAfter   map[string]time.Time
	inFlight     map[string]*warmPullTask
	activeSlots  int
	closed       bool
	notifyCh     chan struct{}
}

func newWarmImageReconciler(
	podUID string,
	cacheEpoch string,
	cache runtimecontract.ArtifactCache,
	protection *fastletcache.ProtectionIndex,
	clock Clock,
	initialImages []string,
) *warmImageReconciler {
	if clock == nil {
		clock = realClock{}
	}
	canonical := fastletapi.CanonicalWarmImages(initialImages)
	desired := make(map[string]uint64, len(canonical))
	states := make(map[string]fastletapi.WarmImageState, len(canonical))
	var nextToken uint64
	for _, image := range canonical {
		nextToken++
		desired[image] = nextToken
		states[image] = fastletapi.WarmImageState{Image: image, State: warmImageStatePulling}
	}
	if protection != nil {
		protection.Replace(fastletcache.ProtectWarm, canonical)
	}
	return &warmImageReconciler{
		podUID:          podUID,
		cacheEpoch:      cacheEpoch,
		cache:           cache,
		protection:      protection,
		clock:           clock,
		maxConcurrent:   defaultWarmPullConcurrency,
		initialBackoff:  defaultWarmRetryInitial,
		maxBackoff:      defaultWarmRetryMax,
		hardPullTimeout: defaultWarmHardPullTimeout,
		shutdownGrace:   reapShutdownGraceTimeout,
		desiredOrder:    canonical,
		desired:         desired,
		nextToken:       nextToken,
		states:          states,
		backoff:         make(map[string]time.Duration),
		retryAfter:      make(map[string]time.Time),
		inFlight:        make(map[string]*warmPullTask),
		notifyCh:        make(chan struct{}, 1),
	}
}

func (w *warmImageReconciler) supportsHardCancel(image string) bool {
	if policy, ok := w.cache.(runtimecontract.WarmImageCancelPolicy); ok {
		return policy.SupportsWarmPullCancel(image)
	}
	return true
}

func (w *warmImageReconciler) notify() {
	select {
	case w.notifyCh <- struct{}{}:
	default:
	}
}

func (w *warmImageReconciler) snapshot() (generation int64, revision string, states []fastletapi.WarmImageState) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.snapshotLocked()
}

func (w *warmImageReconciler) snapshotLocked() (generation int64, revision string, states []fastletapi.WarmImageState) {
	result := make([]fastletapi.WarmImageState, 0, len(w.desiredOrder))
	for _, image := range w.desiredOrder {
		state, found := w.states[image]
		if !found {
			state = fastletapi.WarmImageState{Image: image, State: warmImageStatePulling}
		}
		result = append(result, state)
	}
	return w.generation, w.revision, result
}

func (w *warmImageReconciler) syncErrorResponse(gen int64, rev string, failure *fastletapi.FastletError) (*fastletapi.SyncWarmImagesResponse, error) {
	return &fastletapi.SyncWarmImagesResponse{
		FastletPodUID:  w.podUID,
		CacheEpoch:     w.cacheEpoch,
		PoolGeneration: gen,
		Revision:       rev,
		Error:          failure,
	}, failure
}

func (w *warmImageReconciler) validateSyncRequest(req *fastletapi.SyncWarmImagesRequest) ([]string, *fastletapi.FastletError) {
	if w.cache == nil {
		return nil, &fastletapi.FastletError{
			Code:      fastletapi.ErrorWarmImagesUnsupported,
			Message:   "runtime does not provide an ArtifactCache for in-place warmImages",
			Retryable: false,
		}
	}
	if req == nil || req.Images == nil {
		return nil, &fastletapi.FastletError{
			Code:      fastletapi.ErrorInvalidRequest,
			Message:   "sync warmImages request and images list are required",
			Retryable: false,
		}
	}
	if len(req.Images) > fastletapi.MaxWarmImages {
		return nil, &fastletapi.FastletError{
			Code:      fastletapi.ErrorInvalidRequest,
			Message:   fmt.Sprintf("warmImages count %d exceeds limit %d", len(req.Images), fastletapi.MaxWarmImages),
			Retryable: false,
		}
	}
	if req.PoolGeneration <= 0 {
		return nil, &fastletapi.FastletError{
			Code:      fastletapi.ErrorInvalidRequest,
			Message:   "poolGeneration must be positive",
			Retryable: false,
		}
	}
	if req.FastletPodUID == "" || req.FastletPodUID != w.podUID {
		return nil, &fastletapi.FastletError{
			Code:      fastletapi.ErrorStaleAssignment,
			Message:   fmt.Sprintf("fastlet Pod UID mismatch: got %q, want %q", req.FastletPodUID, w.podUID),
			Retryable: false,
		}
	}
	if req.ExpectedCacheEpoch == "" || req.ExpectedCacheEpoch != w.cacheEpoch {
		return nil, &fastletapi.FastletError{
			Code:      fastletapi.ErrorConflict,
			Message:   fmt.Sprintf("cache epoch mismatch: got %q, want %q", req.ExpectedCacheEpoch, w.cacheEpoch),
			Retryable: true,
		}
	}
	canonical := fastletapi.CanonicalWarmImages(req.Images)
	expectedRevision := fastletapi.WarmImagesRevision(canonical)
	if req.Revision == "" || req.Revision != expectedRevision {
		return nil, &fastletapi.FastletError{
			Code:      fastletapi.ErrorInvalidRequest,
			Message:   fmt.Sprintf("warmImages revision mismatch: got %q, want %q", req.Revision, expectedRevision),
			Retryable: false,
		}
	}
	return canonical, nil
}

func (w *warmImageReconciler) sync(req *fastletapi.SyncWarmImagesRequest) (*fastletapi.SyncWarmImagesResponse, error) {
	canonical, validationErr := w.validateSyncRequest(req)
	if validationErr != nil {
		w.mu.Lock()
		curGen, curRev := w.generation, w.revision
		w.mu.Unlock()
		return w.syncErrorResponse(curGen, curRev, validationErr)
	}

	w.mu.Lock()
	if w.closed {
		curGen, curRev := w.generation, w.revision
		w.mu.Unlock()
		return w.syncErrorResponse(curGen, curRev, &fastletapi.FastletError{
			Code:      fastletapi.ErrorDraining,
			Message:   "fastlet warm-image reconciler is shutting down",
			Retryable: true,
		})
	}
	switch {
	case req.PoolGeneration < w.generation:
		curGen, curRev := w.generation, w.revision
		w.mu.Unlock()
		return w.syncErrorResponse(curGen, curRev, &fastletapi.FastletError{
			Code:      fastletapi.ErrorStaleGeneration,
			Message:   fmt.Sprintf("stale warmImages poolGeneration %d < current %d", req.PoolGeneration, curGen),
			Retryable: false,
		})

	case req.PoolGeneration == w.generation && w.revision != "":
		curGen, curRev := w.generation, w.revision
		w.mu.Unlock()
		if req.Revision == curRev {
			return &fastletapi.SyncWarmImagesResponse{
				FastletPodUID: w.podUID, CacheEpoch: w.cacheEpoch, PoolGeneration: curGen, Revision: curRev,
			}, nil
		}
		return w.syncErrorResponse(curGen, curRev, &fastletapi.FastletError{
			Code:      fastletapi.ErrorConflict,
			Message:   fmt.Sprintf("conflicting warmImages revision %q for generation %d (current %q)", req.Revision, curGen, curRev),
			Retryable: true,
		})

	case req.PoolGeneration > w.generation && w.revision != "" && req.Revision == w.revision:
		w.generation = req.PoolGeneration
		w.desiredOrder = canonical
		curGen, curRev := w.generation, w.revision
		w.mu.Unlock()
		return &fastletapi.SyncWarmImagesResponse{
			FastletPodUID: w.podUID, CacheEpoch: w.cacheEpoch, PoolGeneration: curGen, Revision: curRev,
		}, nil
	}

	cancels := w.applyDesiredDiffLocked(req.PoolGeneration, req.Revision, canonical)
	curGen, curRev := w.generation, w.revision
	w.mu.Unlock()

	for _, cancel := range cancels {
		cancel()
	}
	w.notify()

	return &fastletapi.SyncWarmImagesResponse{
		FastletPodUID:  w.podUID,
		CacheEpoch:     w.cacheEpoch,
		PoolGeneration: curGen,
		Revision:       curRev,
	}, nil
}

func (w *warmImageReconciler) applyDesiredDiffLocked(generation int64, revision string, canonical []string) []context.CancelFunc {
	var cancels []context.CancelFunc
	newSet := make(map[string]struct{}, len(canonical))
	for _, image := range canonical {
		newSet[image] = struct{}{}
	}
	for oldImage := range w.desired {
		if _, keep := newSet[oldImage]; keep {
			continue
		}
		delete(w.states, oldImage)
		delete(w.backoff, oldImage)
		delete(w.retryAfter, oldImage)
		if task := w.inFlight[oldImage]; task != nil {
			task.detached = true
			if task.hardCancel && task.cancel != nil {
				cancels = append(cancels, task.cancel)
			}
		}
	}

	newDesired := make(map[string]uint64, len(canonical))
	for _, image := range canonical {
		if existingToken, kept := w.desired[image]; kept {
			newDesired[image] = existingToken
			continue
		}
		w.nextToken++
		token := w.nextToken
		newDesired[image] = token
		w.states[image] = fastletapi.WarmImageState{Image: image, State: warmImageStatePulling}
		delete(w.backoff, image)
		delete(w.retryAfter, image)
		// If a logically-cancelled pull for this image is still running, re-attach
		// it to the new task token instead of consuming a second concurrency slot.
		if task := w.inFlight[image]; task != nil && !task.hardCancel && task.detached {
			task.token = token
			task.detached = false
		}
	}

	w.generation = generation
	w.revision = revision
	w.desiredOrder = canonical
	w.desired = newDesired
	if w.protection != nil {
		w.protection.Replace(fastletcache.ProtectWarm, canonical)
	}
	return cancels
}

// run drives background warm-image preparation until ctx is cancelled.
func (w *warmImageReconciler) run(ctx context.Context) {
	if w.cache == nil {
		return
	}
	for {
		if ctx.Err() != nil {
			w.waitShutdown()
			return
		}
		nextWakeup := w.dispatchAvailable(ctx)
		if ctx.Err() != nil {
			w.waitShutdown()
			return
		}
		if nextWakeup.IsZero() {
			select {
			case <-ctx.Done():
				w.waitShutdown()
				return
			case <-w.notifyCh:
			}
			continue
		}
		delay := nextWakeup.Sub(w.clock.Now())
		if delay <= 0 {
			continue
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			w.waitShutdown()
			return
		case <-w.notifyCh:
			timer.Stop()
		case <-timer.C:
		}
	}
}

type warmDispatchCandidate struct {
	image   string
	order   int
	isRetry bool
	retryAt time.Time
}

// selectRunnableLocked chooses runnable images in starvation-free order:
//  1. Never-failed images (backoff == 0) first, preserving desiredOrder so
//     cold-start and newly hot-added images are never blocked behind chronic failures.
//  2. Due retries sorted by earliest retryAfter ascending (tie-broken by
//     desiredOrder) so every retry makes bounded progress without ping-pong starvation.
func (w *warmImageReconciler) selectRunnableLocked(now time.Time) ([]warmDispatchCandidate, time.Time) {
	var candidates []warmDispatchCandidate
	var earliestRetry time.Time
	for idx, image := range w.desiredOrder {
		if w.states[image].State == warmImageStateCached || w.inFlight[image] != nil {
			continue
		}
		retryAt, hasRetry := w.retryAfter[image]
		if hasRetry && now.Before(retryAt) {
			if earliestRetry.IsZero() || retryAt.Before(earliestRetry) {
				earliestRetry = retryAt
			}
			continue
		}
		candidates = append(candidates, warmDispatchCandidate{
			image:   image,
			order:   idx,
			isRetry: w.backoff[image] > 0 || hasRetry,
			retryAt: retryAt,
		})
	}
	slices.SortFunc(candidates, func(a, b warmDispatchCandidate) int {
		if a.isRetry != b.isRetry {
			if !a.isRetry {
				return -1
			}
			return 1
		}
		if a.isRetry && !a.retryAt.Equal(b.retryAt) {
			if a.retryAt.Before(b.retryAt) {
				return -1
			}
			return 1
		}
		if a.order < b.order {
			return -1
		}
		if a.order > b.order {
			return 1
		}
		return 0
	})
	return candidates, earliestRetry
}

func (w *warmImageReconciler) dispatchAvailable(parentCtx context.Context) time.Time {
	type launchItem struct {
		task    *warmPullTask
		pullCtx context.Context
		cancel  context.CancelFunc
	}
	var launches []launchItem

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return time.Time{}
	}
	candidates, earliestRetry := w.selectRunnableLocked(w.clock.Now())
	for _, candidate := range candidates {
		if w.activeSlots >= w.maxConcurrent {
			break
		}
		image := candidate.image
		token := w.desired[image]
		hardCancel := w.supportsHardCancel(image)
		var pullCtx context.Context
		var cancel context.CancelFunc
		if hardCancel && w.hardPullTimeout > 0 {
			pullCtx, cancel = context.WithTimeout(parentCtx, w.hardPullTimeout)
		} else {
			// Shared-key backends (e.g. Firecracker native agent.PinImage)
			// coalesce warm pulls with on-demand DeliverImage (30m timeout).
			// Never impose a shorter warm-only deadline that could abort a
			// concurrent CreateSandbox delivery.
			pullCtx, cancel = context.WithCancel(parentCtx)
		}
		task := &warmPullTask{
			image:      image,
			token:      token,
			hardCancel: hardCancel,
			cancel:     cancel,
			done:       make(chan struct{}),
		}
		w.inFlight[image] = task
		w.activeSlots++
		w.states[image] = fastletapi.WarmImageState{Image: image, State: warmImageStatePulling}
		delete(w.retryAfter, image)
		launches = append(launches, launchItem{task: task, pullCtx: pullCtx, cancel: cancel})
	}
	w.mu.Unlock()

	for _, item := range launches {
		go w.executePull(item.pullCtx, item.cancel, item.task)
	}
	return earliestRetry
}

func (w *warmImageReconciler) executePull(pullCtx context.Context, cancel context.CancelFunc, task *warmPullTask) {
	defer func() {
		cancel()
		close(task.done)
	}()
	err := w.cache.PullImage(pullCtx, task.image)

	w.mu.Lock()
	w.activeSlots--
	if w.inFlight[task.image] == task {
		delete(w.inFlight, task.image)
	}
	currentToken, stillDesired := w.desired[task.image]
	if !stillDesired || task.detached || currentToken != task.token {
		w.mu.Unlock()
		w.notify()
		return
	}
	if err == nil {
		recordWarmImagePull(nil)
		w.states[task.image] = fastletapi.WarmImageState{Image: task.image, State: warmImageStateCached}
		delete(w.backoff, task.image)
		delete(w.retryAfter, task.image)
	} else {
		recordWarmImagePull(err)
		msg := truncateWarmError(err.Error())
		w.states[task.image] = fastletapi.WarmImageState{Image: task.image, State: warmImageStateFailed, Message: msg}
		firstFailure := w.backoff[task.image] <= 0
		delay := w.nextBackoffLocked(task.image)
		w.retryAfter[task.image] = w.clock.Now().Add(delay)
		if firstFailure {
			klog.ErrorS(err, "Warm image pull failed; scheduled backoff retry",
				"image", task.image, "retryIn", delay.String())
		} else {
			klog.V(2).InfoS("warm image pull still failing; scheduled backoff retry",
				"image", task.image, "retryIn", delay.String(), "err", err)
		}
	}
	w.mu.Unlock()
	w.notify()
}

func (w *warmImageReconciler) nextBackoffLocked(image string) time.Duration {
	delay := w.backoff[image]
	if delay <= 0 {
		delay = w.initialBackoff
	} else {
		delay = min(delay*2, w.maxBackoff)
	}
	w.backoff[image] = delay
	return delay
}

func (w *warmImageReconciler) waitShutdown() {
	channels := w.cancelAllInFlight()
	if len(channels) == 0 {
		return
	}
	grace := w.shutdownGrace
	if grace <= 0 {
		grace = reapShutdownGraceTimeout
	}
	if !waitDoneChannelsWithTimeout(channels, grace) {
		klog.Warningf("Fastlet warm-image reconciler timed out waiting for %d active worker(s) after %s", len(channels), grace)
	}
}

func (w *warmImageReconciler) cancelAllInFlight() []chan struct{} {
	w.mu.Lock()
	w.closed = true
	cancels := make([]context.CancelFunc, 0, len(w.inFlight))
	channels := make([]chan struct{}, 0, len(w.inFlight))
	for _, task := range w.inFlight {
		task.detached = true
		if task.cancel != nil {
			cancels = append(cancels, task.cancel)
		}
		if task.done != nil {
			channels = append(channels, task.done)
		}
	}
	w.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	w.notify()
	return channels
}

// warmOnce performs one bounded synchronous pass over currently desired
// non-cached images. It preserves the direct WarmCache(ctx) contract for tests
// and standalone callers without mutating stale/removed entries.
func (w *warmImageReconciler) warmOnce(ctx context.Context) error {
	w.mu.Lock()
	targets := make([]struct {
		image string
		token uint64
	}, 0, len(w.desiredOrder))
	for _, image := range w.desiredOrder {
		if w.states[image].State == warmImageStateCached {
			continue
		}
		targets = append(targets, struct {
			image string
			token uint64
		}{image: image, token: w.desired[image]})
	}
	w.mu.Unlock()
	if len(targets) == 0 {
		return nil
	}
	if w.cache == nil {
		return ErrUnsupportedRuntime
	}

	semaphore := make(chan struct{}, w.maxConcurrent)
	var group sync.WaitGroup
	var errMu sync.Mutex
	var result error
	for _, target := range targets {
		group.Add(1)
		go func(image string, token uint64) {
			defer group.Done()
			select {
			case semaphore <- struct{}{}:
				defer func() { <-semaphore }()
			case <-ctx.Done():
				errMu.Lock()
				result = errors.Join(result, ctx.Err())
				errMu.Unlock()
				return
			}
			pullErr := w.cache.PullImage(ctx, image)
			w.mu.Lock()
			currentToken, stillDesired := w.desired[image]
			if stillDesired && currentToken == token {
				if pullErr != nil {
					recordWarmImagePull(pullErr)
					msg := truncateWarmError(pullErr.Error())
					w.states[image] = fastletapi.WarmImageState{Image: image, State: warmImageStateFailed, Message: msg}
				} else {
					recordWarmImagePull(nil)
					w.states[image] = fastletapi.WarmImageState{Image: image, State: warmImageStateCached}
				}
			}
			w.mu.Unlock()
			if pullErr != nil {
				errMu.Lock()
				result = errors.Join(result, fmt.Errorf("warm image %s: %w", image, pullErr))
				errMu.Unlock()
			}
		}(target.image, target.token)
	}
	group.Wait()
	return result
}

func (m *SandboxManager) WarmCache(ctx context.Context) error {
	return m.warmReconciler.warmOnce(ctx)
}

func (m *SandboxManager) RunWarmImageLoop(ctx context.Context) {
	m.warmReconciler.run(ctx)
}

func (m *SandboxManager) SyncWarmImages(req *fastletapi.SyncWarmImagesRequest) (*fastletapi.SyncWarmImagesResponse, error) {
	return m.warmReconciler.sync(req)
}

func (m *SandboxManager) WarmImageStates() []fastletapi.WarmImageState {
	_, _, states := m.warmReconciler.snapshot()
	return states
}

func (m *SandboxManager) WarmImagesSnapshot() (generation int64, revision string, states []fastletapi.WarmImageState) {
	return m.warmReconciler.snapshot()
}

// WarmImagesForHeartbeat assigns the sequence under the snapshot lock so a
// concurrent heartbeat cannot report an older generation with a higher sequence.
func (m *SandboxManager) WarmImagesForHeartbeat() (sequence uint64, generation int64, revision string, states []fastletapi.WarmImageState) {
	w := m.warmReconciler
	w.mu.Lock()
	defer w.mu.Unlock()
	generation, revision, states = w.snapshotLocked()
	return m.NextHeartbeatSequence(), generation, revision, states
}

func (m *SandboxManager) CacheEpoch() string {
	return m.cacheEpoch
}

func appendUniqueCapability(tokens []string, capability string) []string {
	if slices.Contains(tokens, capability) {
		return tokens
	}
	return append(tokens, capability)
}

func truncateWarmError(msg string) string {
	if len(msg) <= warmImageErrorMaxBytes {
		return msg
	}
	cutoff := warmImageErrorMaxBytes
	for cutoff > 0 && !utf8.RuneStart(msg[cutoff]) {
		cutoff--
	}
	return msg[:cutoff]
}
