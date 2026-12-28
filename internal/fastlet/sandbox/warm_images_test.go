package sandbox

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletcache "fast-sandbox/internal/fastlet/cache"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type fakeWarmCacheRuntime struct {
	fakeBackendRuntime
	hardCancel func(image string) bool
	pullFn     func(ctx context.Context, image string) error

	mu    sync.Mutex
	calls map[string]int
}

func newFakeWarmCacheRuntime(pullFn func(context.Context, string) error) *fakeWarmCacheRuntime {
	return &fakeWarmCacheRuntime{
		pullFn: pullFn,
		calls:  make(map[string]int),
	}
}

func (r *fakeWarmCacheRuntime) ListImages(context.Context) ([]string, error) {
	return nil, nil
}

func (r *fakeWarmCacheRuntime) PullImage(ctx context.Context, image string) error {
	r.mu.Lock()
	r.calls[image]++
	r.mu.Unlock()
	if r.pullFn != nil {
		return r.pullFn(ctx, image)
	}
	return nil
}

func (r *fakeWarmCacheRuntime) pullCount(image string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls[image]
}

type fakeWarmCancelPolicyCache struct {
	*fakeWarmCacheRuntime
}

func (c *fakeWarmCancelPolicyCache) SupportsWarmPullCancel(image string) bool {
	if c.hardCancel != nil {
		return c.hardCancel(image)
	}
	return true
}

func newWarmTestManager(t *testing.T, rt runtimecontract.SandboxRuntime, cache runtimecontract.ArtifactCache, cfg SandboxManagerConfig) *SandboxManager {
	t.Helper()
	if cfg.Capacity == 0 {
		cfg.Capacity = 2
	}
	if cfg.FastletPodUID == "" {
		cfg.FastletPodUID = "pod-uid-warm"
	}
	if cfg.CacheEpoch == "" {
		cfg.CacheEpoch = "epoch-warm-1"
	}
	probe := func(context.Context) runtimecontract.CapabilityReport {
		return runtimecontract.CapabilityReport{State: runtimecatalog.CapabilityReady, Reason: "TestReady"}
	}
	mgr, err := NewSandboxManagerWithBackend(
		runtimecontract.Backend{
			Runtime:      rt,
			Capabilities: runtimecontract.Capabilities{Cache: cache},
		},
		probe,
		cfg,
	)
	require.NoError(t, err)
	return mgr
}

func TestSyncWarmImagesValidationAndMonotonicTransitions(t *testing.T) {
	rt := newFakeWarmCacheRuntime(nil)
	mgrNoCache := newWarmTestManager(t, rt, nil, SandboxManagerConfig{})
	require.NotContains(t, mgrNoCache.Capabilities(), fastletapi.CapabilityInPlaceWarmImages)
	_, err := mgrNoCache.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1",
		PoolGeneration: 1, Revision: fastletapi.WarmImagesRevision(nil), Images: []string{},
	})
	var fe *fastletapi.FastletError
	require.ErrorAs(t, err, &fe)
	require.Equal(t, fastletapi.ErrorWarmImagesUnsupported, fe.Code)

	mgr := newWarmTestManager(t, rt, rt, SandboxManagerConfig{})
	require.Contains(t, mgr.Capabilities(), fastletapi.CapabilityInPlaceWarmImages)

	// Invalid requests (nil images, >128, non-positive generation, bad revision).
	_, err = mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1", PoolGeneration: 1,
		Revision: fastletapi.WarmImagesRevision(nil), Images: nil,
	})
	require.ErrorAs(t, err, &fe)
	require.Equal(t, fastletapi.ErrorInvalidRequest, fe.Code)

	tooMany := make([]string, fastletapi.MaxWarmImages+1)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("img-%d:latest", i)
	}
	_, err = mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1", PoolGeneration: 1,
		Revision: fastletapi.WarmImagesRevision(tooMany), Images: tooMany,
	})
	require.ErrorAs(t, err, &fe)
	require.Equal(t, fastletapi.ErrorInvalidRequest, fe.Code)

	// PodUID mismatch and CacheEpoch mismatch.
	imgA := []string{"alpine:latest"}
	revA := fastletapi.WarmImagesRevision(imgA)
	_, err = mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "wrong-pod", ExpectedCacheEpoch: "epoch-warm-1", PoolGeneration: 2, Revision: revA, Images: imgA,
	})
	require.ErrorAs(t, err, &fe)
	require.Equal(t, fastletapi.ErrorStaleAssignment, fe.Code)

	_, err = mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "wrong-epoch", PoolGeneration: 2, Revision: revA, Images: imgA,
	})
	require.ErrorAs(t, err, &fe)
	require.Equal(t, fastletapi.ErrorConflict, fe.Code)

	_, err = mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1", PoolGeneration: 2, Revision: "sha256:bad", Images: imgA,
	})
	require.ErrorAs(t, err, &fe)
	require.Equal(t, fastletapi.ErrorInvalidRequest, fe.Code)

	// Accept initial dynamic generation 2 with [alpine:latest].
	resp, err := mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1", PoolGeneration: 2, Revision: revA, Images: imgA,
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), resp.PoolGeneration)
	require.Equal(t, revA, resp.Revision)

	// Stale generation 1 rejected with no side effects.
	imgB := []string{"ubuntu:24.04"}
	revB := fastletapi.WarmImagesRevision(imgB)
	_, err = mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1", PoolGeneration: 1, Revision: revB, Images: imgB,
	})
	require.ErrorAs(t, err, &fe)
	require.Equal(t, fastletapi.ErrorStaleGeneration, fe.Code)

	// Idempotent replay (same generation, same revision).
	resp, err = mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1", PoolGeneration: 2, Revision: revA, Images: imgA,
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), resp.PoolGeneration)

	// Same generation, conflicting revision rejected.
	_, err = mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1", PoolGeneration: 2, Revision: revB, Images: imgB,
	})
	require.ErrorAs(t, err, &fe)
	require.Equal(t, fastletapi.ErrorConflict, fe.Code)

	var wg sync.WaitGroup
	wg.Go(func() { mgr.RunWarmImageLoop(t.Context()) })
	t.Cleanup(wg.Wait)

	require.Eventually(t, func() bool {
		states := mgr.WarmImageStates()
		return len(states) == 1 && states[0].State == "Cached"
	}, 2*time.Second, 10*time.Millisecond)

	resp, err = mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1", PoolGeneration: 3, Revision: revA, Images: imgA,
	})
	require.NoError(t, err)
	require.Equal(t, int64(3), resp.PoolGeneration)
	gen, rev, states := mgr.WarmImagesSnapshot()
	require.Equal(t, int64(3), gen)
	require.Equal(t, revA, rev)
	require.Equal(t, []fastletapi.WarmImageState{{Image: "alpine:latest", State: "Cached"}}, states)
	require.Equal(t, 1, rt.pullCount("alpine:latest"))
}

func TestWarmImageReconcilerIncrementalDiffAndPinReplacement(t *testing.T) {
	rt := newFakeWarmCacheRuntime(nil)
	mgr := newWarmTestManager(t, rt, rt, SandboxManagerConfig{})
	mgr.cacheProtection.Protect("active-sbx:latest", fastletcache.ProtectActive)

	ctx, cancel := context.WithCancel(context.Background())
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		mgr.RunWarmImageLoop(ctx)
	}()
	defer func() {
		cancel()
		<-loopDone
	}()

	set1 := []string{"img-a:1", "img-b:1"}
	rev1 := fastletapi.WarmImagesRevision(set1)
	_, err := mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1", PoolGeneration: 1, Revision: rev1, Images: set1,
	})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		_, rev, states := mgr.WarmImagesSnapshot()
		return rev == rev1 && len(states) == 2 && states[0].State == "Cached" && states[1].State == "Cached"
	}, 2*time.Second, 10*time.Millisecond)
	require.Empty(t, mgr.PlanCacheEviction([]string{"img-a:1", "img-b:1", "active-sbx:latest"}))

	// Update to [img-b:1, img-c:1]: img-b is not re-pulled; img-a loses ProtectWarm; active-sbx stays protected.
	set2 := []string{"img-b:1", "img-c:1"}
	rev2 := fastletapi.WarmImagesRevision(set2)
	_, err = mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1", PoolGeneration: 2, Revision: rev2, Images: set2,
	})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		_, rev, states := mgr.WarmImagesSnapshot()
		return rev == rev2 && len(states) == 2 && states[0].State == "Cached" && states[1].State == "Cached"
	}, 2*time.Second, 10*time.Millisecond)

	require.Equal(t, 1, rt.pullCount("img-b:1"), "unchanged cached image must not be re-pulled")
	require.Equal(t, 1, rt.pullCount("img-c:1"))
	require.Equal(t, []string{"img-a:1"}, mgr.PlanCacheEviction([]string{"img-a:1", "img-b:1", "img-c:1", "active-sbx:latest"}))

	// Clear to empty []: deterministic non-empty revision, empty states, all ProtectWarm dropped.
	revEmpty := fastletapi.WarmImagesRevision([]string{})
	_, err = mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1", PoolGeneration: 3, Revision: revEmpty, Images: []string{},
	})
	require.NoError(t, err)
	gen, rev, states := mgr.WarmImagesSnapshot()
	require.Equal(t, int64(3), gen)
	require.Equal(t, revEmpty, rev)
	require.Empty(t, states)
	require.Equal(t, []string{"img-a:1", "img-b:1", "img-c:1"}, mgr.PlanCacheEviction([]string{"img-a:1", "img-b:1", "img-c:1", "active-sbx:latest"}))
}

func TestWarmImageReconcilerHardCancelAndNoStaleFailed(t *testing.T) {
	started := make(chan string, 4)
	cancelled := make(chan string, 4)
	rt := newFakeWarmCacheRuntime(func(ctx context.Context, image string) error {
		started <- image
		if image == "slow:1" {
			<-ctx.Done()
			cancelled <- image
			return ctx.Err()
		}
		return nil
	})
	mgr := newWarmTestManager(t, rt, rt, SandboxManagerConfig{})

	ctx, cancel := context.WithCancel(context.Background())
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		mgr.RunWarmImageLoop(ctx)
	}()
	defer func() {
		cancel()
		<-loopDone
	}()

	set1 := []string{"slow:1"}
	_, err := mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1", PoolGeneration: 1,
		Revision: fastletapi.WarmImagesRevision(set1), Images: set1,
	})
	require.NoError(t, err)
	require.Equal(t, "slow:1", <-started)

	// Replace slow:1 with fast:1 -> slow:1 context cancels and never appears as Failed.
	set2 := []string{"fast:1"}
	rev2 := fastletapi.WarmImagesRevision(set2)
	_, err = mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1", PoolGeneration: 2,
		Revision: rev2, Images: set2,
	})
	require.NoError(t, err)
	require.Equal(t, "slow:1", <-cancelled)

	require.Eventually(t, func() bool {
		_, rev, states := mgr.WarmImagesSnapshot()
		return rev == rev2 && len(states) == 1 && states[0].Image == "fast:1" && states[0].State == "Cached"
	}, 2*time.Second, 10*time.Millisecond)
}

func TestWarmImageReconcilerLogicalCancelAndReattach(t *testing.T) {
	started := make(chan string, 8)
	release := map[string]chan struct{}{
		"native-a:1": make(chan struct{}),
		"native-b:1": make(chan struct{}),
	}
	var nativeCancelled atomic.Bool

	base := newFakeWarmCacheRuntime(func(ctx context.Context, image string) error {
		started <- image
		if ch, ok := release[image]; ok {
			select {
			case <-ch:
				return nil
			case <-ctx.Done():
				nativeCancelled.Store(true)
				return ctx.Err()
			}
		}
		return nil
	})
	base.hardCancel = func(image string) bool {
		return image != "native-a:1" && image != "native-b:1"
	}
	cache := &fakeWarmCancelPolicyCache{fakeWarmCacheRuntime: base}
	mgr := newWarmTestManager(t, base, cache, SandboxManagerConfig{})

	ctx, cancel := context.WithCancel(context.Background())
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		mgr.RunWarmImageLoop(ctx)
	}()
	defer func() {
		cancel()
		<-loopDone
	}()

	set1 := []string{"native-a:1", "native-b:1"}
	_, err := mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1", PoolGeneration: 1,
		Revision: fastletapi.WarmImagesRevision(set1), Images: set1,
	})
	require.NoError(t, err)
	<-started
	<-started

	// Remove native-a:1 and add fast-c:1: logical cancel must not cancel native-a:1 ctx.
	set2 := []string{"native-b:1", "fast-c:1"}
	_, err = mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1", PoolGeneration: 2,
		Revision: fastletapi.WarmImagesRevision(set2), Images: set2,
	})
	require.NoError(t, err)
	require.False(t, nativeCancelled.Load(), "logical cancel must not cancel native pull ctx")
	require.Equal(t, []string{"native-a:1"}, mgr.PlanCacheEviction([]string{"native-a:1", "native-b:1", "fast-c:1"}))

	// Re-add native-a:1 while still running -> must re-attach without starting a 2nd PullImage.
	set3 := []string{"native-a:1", "native-b:1", "fast-c:1"}
	rev3 := fastletapi.WarmImagesRevision(set3)
	_, err = mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1", PoolGeneration: 3,
		Revision: rev3, Images: set3,
	})
	require.NoError(t, err)

	close(release["native-a:1"])
	close(release["native-b:1"])

	require.Eventually(t, func() bool {
		_, rev, states := mgr.WarmImagesSnapshot()
		if rev != rev3 || len(states) != 3 {
			return false
		}
		for _, s := range states {
			if s.State != "Cached" {
				return false
			}
		}
		return true
	}, 2*time.Second, 10*time.Millisecond)

	require.Equal(t, 1, base.pullCount("native-a:1"), "re-added native image must re-attach existing in-flight pull")
	require.Equal(t, 1, base.pullCount("native-b:1"))
	require.Equal(t, 1, base.pullCount("fast-c:1"))
	require.False(t, nativeCancelled.Load())
}

func TestWarmImageReconcilerPerImageBackoffAndPreRecoverSync(t *testing.T) {
	var badAttempts atomic.Int32
	rt := newFakeWarmCacheRuntime(func(_ context.Context, image string) error {
		if image == "flaky:1" && badAttempts.Add(1) == 1 {
			return errors.New("registry timeout")
		}
		return nil
	})
	mgr := newWarmTestManager(t, rt, rt, SandboxManagerConfig{
		WarmImages: []string{"startup-static:1"},
	})
	mgr.warmReconciler.initialBackoff = 25 * time.Millisecond
	mgr.warmReconciler.maxBackoff = 100 * time.Millisecond

	set1 := []string{"flaky:1", "healthy:1"}
	rev1 := fastletapi.WarmImagesRevision(set1)
	_, err := mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1", PoolGeneration: 1,
		Revision: rev1, Images: set1,
	})
	require.NoError(t, err)
	require.Equal(t, 0, rt.pullCount("flaky:1"), "must not pull before loop starts")

	ctx, cancel := context.WithCancel(context.Background())
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		mgr.RunWarmImageLoop(ctx)
	}()
	defer func() {
		cancel()
		<-loopDone
	}()

	require.Eventually(t, func() bool {
		_, rev, states := mgr.WarmImagesSnapshot()
		return rev == rev1 && len(states) == 2 && states[0].State == "Cached" && states[1].State == "Cached"
	}, 2*time.Second, 10*time.Millisecond)
	require.Equal(t, 0, rt.pullCount("startup-static:1"))
	require.GreaterOrEqual(t, badAttempts.Load(), int32(2))
}

func TestWarmImageReconcilerConcurrentAtomicSnapshots(t *testing.T) {
	rt := newFakeWarmCacheRuntime(func(ctx context.Context, _ string) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Millisecond):
			return nil
		}
	})
	mgr := newWarmTestManager(t, rt, rt, SandboxManagerConfig{})

	ctx, cancel := context.WithCancel(context.Background())
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		mgr.RunWarmImageLoop(ctx)
	}()
	defer func() {
		cancel()
		<-loopDone
	}()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := int64(1); i <= 40; i++ {
			imgs := []string{fmt.Sprintf("img-%d:1", i%5), fmt.Sprintf("img-%d:2", (i+1)%5)}
			_, _ = mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
				FastletPodUID:      "pod-uid-warm",
				ExpectedCacheEpoch: "epoch-warm-1",
				PoolGeneration:     i,
				Revision:           fastletapi.WarmImagesRevision(imgs),
				Images:             imgs,
			})
		}
	}()

	for range 80 {
		gen, rev, states := mgr.WarmImagesSnapshot()
		if rev != "" {
			require.Positive(t, gen)
			names := make([]string, len(states))
			for i, s := range states {
				names[i] = s.Image
			}
			require.Equal(t, rev, fastletapi.WarmImagesRevision(names), "snapshot revision and state list must stay atomic")
		}
		time.Sleep(time.Millisecond)
	}
	wg.Wait()
}

func TestWarmImageReconcilerSyncRejectedAfterClose(t *testing.T) {
	rt := newFakeWarmCacheRuntime(nil)
	mgr := newWarmTestManager(t, rt, rt, SandboxManagerConfig{})
	require.NoError(t, mgr.Close())

	imgs := []string{"alpine:latest"}
	_, err := mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID:      "pod-uid-warm",
		ExpectedCacheEpoch: "epoch-warm-1",
		PoolGeneration:     1,
		Revision:           fastletapi.WarmImagesRevision(imgs),
		Images:             imgs,
	})
	var failure *fastletapi.FastletError
	require.ErrorAs(t, err, &failure)
	require.Equal(t, fastletapi.ErrorDraining, failure.Code)
	require.True(t, failure.Retryable)
}
func TestWarmImageReconcilerValidationErrorReturnsCurrentGenRev(t *testing.T) {
	rt := newFakeWarmCacheRuntime(nil)
	mgr := newWarmTestManager(t, rt, rt, SandboxManagerConfig{})

	imgs := []string{"alpine:latest"}
	rev := fastletapi.WarmImagesRevision(imgs)
	_, err := mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1",
		PoolGeneration: 5, Revision: rev, Images: imgs,
	})
	require.NoError(t, err)

	// Subsequent validation failure (mismatched revision) must return current (5, rev), not (0, "").
	resp, err := mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1",
		PoolGeneration: 6, Revision: "sha256:bad", Images: imgs,
	})
	var fe *fastletapi.FastletError
	require.ErrorAs(t, err, &fe)
	require.Equal(t, fastletapi.ErrorInvalidRequest, fe.Code)
	require.Equal(t, int64(5), resp.PoolGeneration)
	require.Equal(t, rev, resp.Revision)
}

func TestWarmImageReconcilerLogicalPullHasNoShortDeadline(t *testing.T) {
	deadlineSeen := make(chan bool, 1)
	unblock := make(chan struct{})
	cancelled := make(chan bool, 1)
	rt := newFakeWarmCacheRuntime(func(ctx context.Context, _ string) error {
		_, hasDeadline := ctx.Deadline()
		deadlineSeen <- hasDeadline
		select {
		case <-unblock:
			cancelled <- (ctx.Err() != nil)
			return nil
		case <-ctx.Done():
			cancelled <- true
			return ctx.Err()
		}
	})
	rt.hardCancel = func(string) bool { return false }
	mgr := newWarmTestManager(t, rt, &fakeWarmCancelPolicyCache{fakeWarmCacheRuntime: rt}, SandboxManagerConfig{})
	mgr.warmReconciler.hardPullTimeout = 20 * time.Millisecond // must NOT apply to !hardCancel

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		mgr.RunWarmImageLoop(ctx)
	}()

	set1 := []string{"native-large:v1"}
	_, err := mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1",
		PoolGeneration: 1, Revision: fastletapi.WarmImagesRevision(set1), Images: set1,
	})
	require.NoError(t, err)

	require.False(t, <-deadlineSeen, "shared !hardCancel pull must not set a warm-only deadline shorter than DeliverImage")

	// Wait past hardPullTimeout and logically remove the image; pull ctx must stay alive.
	time.Sleep(40 * time.Millisecond)
	_, err = mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1",
		PoolGeneration: 2, Revision: fastletapi.WarmImagesRevision(nil), Images: []string{},
	})
	require.NoError(t, err)

	close(unblock)
	require.False(t, <-cancelled, "logical cancel must not cancel shared PinImage context")

	cancel()
	<-done
}

func TestWarmImageReconcilerHardPullTimeoutReleasesSlot(t *testing.T) {
	rt := newFakeWarmCacheRuntime(func(ctx context.Context, image string) error {
		if image == "hung:1" {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	})
	mgr := newWarmTestManager(t, rt, rt, SandboxManagerConfig{})
	mgr.warmReconciler.maxConcurrent = 1
	mgr.warmReconciler.hardPullTimeout = 40 * time.Millisecond
	mgr.warmReconciler.initialBackoff = time.Hour

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		mgr.RunWarmImageLoop(ctx)
	}()

	imgs := []string{"hung:1", "fast:2"}
	_, err := mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1",
		PoolGeneration: 1, Revision: fastletapi.WarmImagesRevision(imgs), Images: imgs,
	})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		_, _, states := mgr.WarmImagesSnapshot()
		return len(states) == 2 && states[0].State == "Failed" && states[1].State == "Cached"
	}, 2*time.Second, 10*time.Millisecond)

	cancel()
	<-done
}

func TestWarmImageReconcilerWaitShutdownBoundedOnHungPull(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	rt := newFakeWarmCacheRuntime(func(_ context.Context, _ string) error {
		close(started)
		// Deliberately ignore ctx.Done() to simulate a stuck runtime pull.
		<-release
		return nil
	})
	mgr := newWarmTestManager(t, rt, rt, SandboxManagerConfig{})
	mgr.warmReconciler.shutdownGrace = 50 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		mgr.RunWarmImageLoop(ctx)
	}()

	imgs := []string{"stuck-shutdown:1"}
	_, err := mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1",
		PoolGeneration: 1, Revision: fastletapi.WarmImagesRevision(imgs), Images: imgs,
	})
	require.NoError(t, err)
	<-started

	cancel()
	select {
	case <-done:
	case <-time.After(1 * time.Second):
		close(release)
		t.Fatal("RunWarmImageLoop blocked indefinitely on hung PullImage instead of honoring shutdownGrace")
	}
	close(release)
}

func TestHeartbeatCapabilitiesAdvertisesInPlaceWarmImages(t *testing.T) {
	rt := newFakeWarmCacheRuntime(nil)
	probe := func(context.Context) runtimecontract.CapabilityReport {
		return runtimecontract.CapabilityReport{State: runtimecatalog.CapabilityReady, Reason: "Ready"}
	}

	mgrWithCache, err := NewSandboxManagerWithBackend(
		runtimecontract.Backend{
			Runtime: rt,
			Capabilities: runtimecontract.Capabilities{
				Cache: rt,
				Node:  runtimecontract.NodeCapabilities{Volumes: true},
			},
		},
		probe,
		SandboxManagerConfig{Capacity: 1, FastletPodUID: "uid-cap-1"},
	)
	require.NoError(t, err)
	require.Contains(t, mgrWithCache.HeartbeatCapabilities(true, true), fastletapi.CapabilityInPlaceWarmImages)
	require.Contains(t, mgrWithCache.HeartbeatCapabilities(true, true), fastletapi.CapabilityVolumes)
	// Degraded volume probe drops CapabilityVolumes but keeps CapabilityInPlaceWarmImages.
	degraded := mgrWithCache.HeartbeatCapabilities(true, false)
	require.Contains(t, degraded, fastletapi.CapabilityInPlaceWarmImages)
	require.NotContains(t, degraded, fastletapi.CapabilityVolumes)

	mgrWithoutCache, err := NewSandboxManagerWithBackend(
		runtimecontract.Backend{
			Runtime:      rt,
			Capabilities: runtimecontract.Capabilities{Node: runtimecontract.NodeCapabilities{Volumes: true}},
		},
		probe,
		SandboxManagerConfig{Capacity: 1, FastletPodUID: "uid-cap-2"},
	)
	require.NoError(t, err)
	require.NotContains(t, mgrWithoutCache.HeartbeatCapabilities(true, true), fastletapi.CapabilityInPlaceWarmImages)
}

func TestTruncateWarmErrorPreservesUTF8(t *testing.T) {
	// 300 three-byte Chinese runes = 900 bytes (> 512).
	longMsg := strings.Repeat("镜", 300)
	got := truncateWarmError(longMsg)
	require.LessOrEqual(t, len(got), warmImageErrorMaxBytes)
	require.True(t, utf8.ValidString(got), "truncated error must remain valid UTF-8")
	require.Equal(t, 510, len(got)) // 170 * 3 = 510 <= 512
}

func TestWarmImageDispatchOrder(t *testing.T) {
	now := time.Now()
	w := warmImageReconciler{
		desiredOrder: []string{"retry-b", "fresh-b", "later", "overdue", "retry-a", "fresh-a"},
		retryAfter: map[string]time.Time{
			"retry-b": now,
			"retry-a": now,
			"overdue": now.Add(-time.Second),
			"later":   now.Add(time.Second),
		},
	}
	ready, next := w.selectRunnableLocked(now)
	require.Equal(t, []string{"fresh-b", "fresh-a", "overdue", "retry-b", "retry-a"}, ready)
	require.Equal(t, w.retryAfter["later"], next)
}

func TestWarmImageReconcilerNoStarvationUnderSlowFailingPrefix(t *testing.T) {
	// Reproduce the exact starvation pattern: maxConcurrent=2, 4 prefix images
	// whose pull failure takes LONGER than maxBackoff (so bad:0..1's retry timer
	// expires while bad:2..3 are failing). Both a trailing fresh healthy image
	// and a trailing image that fails once transiently before recovering must
	// still be scheduled and reach Cached without starvation.
	var mu sync.Mutex
	transientAttempts := 0
	rt := newFakeWarmCacheRuntime(func(ctx context.Context, image string) error {
		switch {
		case strings.HasPrefix(image, "bad:"):
			select {
			case <-time.After(35 * time.Millisecond):
				return errors.New("slow registry timeout")
			case <-ctx.Done():
				return ctx.Err()
			}
		case image == "recovering:5":
			mu.Lock()
			transientAttempts++
			attempt := transientAttempts
			mu.Unlock()
			if attempt == 1 {
				return errors.New("transient first failure")
			}
			return nil
		default:
			return nil
		}
	})

	mgr := newWarmTestManager(t, rt, rt, SandboxManagerConfig{})
	mgr.warmReconciler.maxConcurrent = 2
	mgr.warmReconciler.initialBackoff = 10 * time.Millisecond
	mgr.warmReconciler.maxBackoff = 10 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		mgr.RunWarmImageLoop(ctx)
	}()

	// Initial list: 4 slow-failing prefix images + 1 trailing healthy + 1 trailing transient-then-healthy.
	set1 := []string{"bad:0", "bad:1", "bad:2", "bad:3", "healthy:4", "recovering:5"}
	_, err := mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1",
		PoolGeneration: 1, Revision: fastletapi.WarmImagesRevision(set1), Images: set1,
	})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		_, _, states := mgr.WarmImagesSnapshot()
		if len(states) != 6 {
			return false
		}
		return states[4].State == "Cached" && states[5].State == "Cached"
	}, 2*time.Second, 10*time.Millisecond, "trailing healthy and recovering images must not starve behind slow-failing prefix")

	// Hot-add another fresh healthy image at the tail while bad:0..3 are continuously failing.
	set2 := append(append([]string(nil), set1...), "hot-added:6")
	_, err = mgr.SyncWarmImages(&fastletapi.SyncWarmImagesRequest{
		FastletPodUID: "pod-uid-warm", ExpectedCacheEpoch: "epoch-warm-1",
		PoolGeneration: 2, Revision: fastletapi.WarmImagesRevision(set2), Images: set2,
	})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		_, _, states := mgr.WarmImagesSnapshot()
		return len(states) == 7 && states[6].State == "Cached"
	}, 2*time.Second, 10*time.Millisecond, "newly hot-added healthy image must be prioritized ahead of chronically failing prefix")

	cancel()
	<-done
}
