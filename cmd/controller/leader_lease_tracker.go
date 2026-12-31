package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	coordinationv1client "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/klog/v2"
)

const leaderElectionLeaseName = "fast-sandbox-reconciler.sandbox.fast.io"

// leadershipTracker wraps the LeaderElector's resourcelock.Interface so the
// co-located control plane detects renewal failure at RenewDeadline without
// waiting for client-go's ReleaseOnCancel Get/Update calls to time out.
// Without this gate, a former leader stuck in a slow ReleaseOnCancel can keep
// serving RPCs and fire a periodic label Maintain tick after a standby has
// already acquired the expired Lease.
type leadershipTracker struct {
	inner         resourcelock.Interface
	leaseDuration time.Duration
	renewDeadline time.Duration
	retryPeriod   time.Duration

	baseTime     time.Time
	admitting    atomic.Bool
	deadlineNano atomic.Int64

	mu                 sync.Mutex
	leading            bool
	lost               bool
	watchdogStarted    bool
	transitions        int
	hasObservedRead    bool
	lastObservedHolder string
	lastObservedTerm   int
	lastAckStart       time.Time
	lastAckEnd         time.Time
	cycleStart         time.Time
	lostCh             chan struct{}
	wakeCh             chan struct{}
	stopCh             chan struct{}
	stopOnce           sync.Once
}

func newTrackedLeaseResourceLock(
	restConfig *rest.Config,
	namespace, leaseName, podName string,
	leaseDuration, renewDeadline, retryPeriod time.Duration,
) (*leadershipTracker, error) {
	hostID := podName
	if hostID == "" {
		var err error
		hostID, err = os.Hostname()
		if err != nil {
			return nil, fmt.Errorf("resolve hostname for leader election identity: %w", err)
		}
	}
	identity := hostID + "_" + string(uuid.NewUUID())

	cfg := rest.AddUserAgent(rest.CopyConfig(restConfig), "leader-election")
	if renewDeadline > 0 {
		cfg.Timeout = max(time.Second, renewDeadline/2)
	}
	coordinationClient, err := coordinationv1client.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("create coordination client for leader election: %w", err)
	}

	leaseLock := &resourcelock.LeaseLock{
		LeaseMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      leaseName,
		},
		Client: coordinationClient,
		LockConfig: resourcelock.ResourceLockConfig{
			Identity: identity,
		},
	}
	return newLeadershipTracker(leaseLock, leaseDuration, renewDeadline, retryPeriod), nil
}

func newLeadershipTracker(
	inner resourcelock.Interface,
	leaseDuration, renewDeadline, retryPeriod time.Duration,
) *leadershipTracker {
	return &leadershipTracker{
		inner:         inner,
		leaseDuration: encodedLeaseDuration(leaseDuration),
		renewDeadline: renewDeadline,
		retryPeriod:   retryPeriod,
		baseTime:      time.Now(),
		lostCh:        make(chan struct{}),
		wakeCh:        make(chan struct{}, 1),
		stopCh:        make(chan struct{}),
	}
}

func (t *leadershipTracker) Close() {
	t.stopOnce.Do(func() {
		t.admitting.Store(false)
		close(t.stopCh)
	})
}

func (t *leadershipTracker) Lost() <-chan struct{} {
	return t.lostCh
}

func (t *leadershipTracker) SetServing(serving bool) {
	if !serving {
		t.admitting.Store(false)
		return
	}
	t.mu.Lock()
	active := t.isActiveLocked(time.Now())
	t.mu.Unlock()
	if active {
		t.admitting.Store(true)
	}
}

// AdmitRPC gates incoming FastPath RPCs using lock-free monotonic atomics so
// an expired renewal window stops RPC admission immediately even before the
// watchdog goroutine is scheduled.
func (t *leadershipTracker) AdmitRPC() bool {
	if !t.admitting.Load() {
		return false
	}
	if time.Since(t.baseTime).Nanoseconds() >= t.deadlineNano.Load() {
		t.Lose("lease renewal deadline elapsed before RPC admission")
		return false
	}
	return true
}

func (t *leadershipTracker) IsActive() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.isActiveLocked(time.Now())
}

func (t *leadershipTracker) Snapshot() (identity string, transitions int, active bool) {
	now := time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.isActiveLocked(now) {
		if t.leading && !t.lost {
			t.markLostLocked("lease renewal window expired")
		}
		return "", 0, false
	}
	return t.inner.Identity(), t.transitions, true
}

func (t *leadershipTracker) Lose(reason string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.leading && !t.lost {
		t.markLostLocked(reason)
	}
}

func (t *leadershipTracker) Get(ctx context.Context) (*resourcelock.LeaderElectionRecord, []byte, error) {
	attemptStart := time.Now()
	t.mu.Lock()
	if t.leading && !t.lost {
		if !t.isActiveLocked(attemptStart) {
			t.markLostLocked("lease renewal deadline elapsed before lock Get")
		} else {
			t.noteAttemptLocked(attemptStart)
		}
	}
	t.mu.Unlock()

	record, raw, err := t.inner.Get(ctx)
	now := time.Now()

	t.mu.Lock()
	if err == nil && record != nil {
		t.hasObservedRead = true
		t.lastObservedHolder = record.HolderIdentity
		t.lastObservedTerm = record.LeaderTransitions
	} else {
		t.hasObservedRead = false
	}
	if t.leading && !t.lost {
		switch {
		case err == nil && record != nil && record.HolderIdentity != t.inner.Identity():
			t.markLostLocked("leader lease holder changed to " + record.HolderIdentity)
		case !t.isActiveLocked(now):
			t.markLostLocked("lease renewal deadline elapsed after lock Get")
		}
	}
	t.mu.Unlock()
	return record, raw, err
}

func (t *leadershipTracker) Create(ctx context.Context, ler resourcelock.LeaderElectionRecord) error {
	attemptStart := time.Now()
	err := t.inner.Create(ctx, ler)
	if err != nil {
		return err
	}
	if ler.HolderIdentity == t.inner.Identity() {
		if !t.recordWriteSuccess(attemptStart, time.Now(), ler.LeaderTransitions) {
			return errors.New("leader lease expired before initial create completed")
		}
	}
	return nil
}

func (t *leadershipTracker) Update(ctx context.Context, ler resourcelock.LeaderElectionRecord) error {
	if ler.HolderIdentity != t.inner.Identity() {
		// client-go's release() refreshes LeaseLock's cached ResourceVersion via Get
		// and then checks le.IsLeader() against its stale observedRecord rather than
		// the newly fetched record. Refuse to forward an empty-holder release unless
		// the latest read still matches our own identity and leadership term.
		t.mu.Lock()
		canRelease := t.leading &&
			t.hasObservedRead &&
			t.lastObservedHolder == t.inner.Identity() &&
			t.lastObservedTerm == t.transitions &&
			ler.LeaderTransitions == t.transitions
		observedHolder := t.lastObservedHolder
		observedTerm := t.lastObservedTerm
		ownedTerm := t.transitions
		if t.leading && !t.lost {
			t.markLostLocked("releasing leader lease")
		}
		t.mu.Unlock()
		if !canRelease {
			return fmt.Errorf("refuse stale leader lease release by %q: latest observed holder=%q (term=%d, ownedTerm=%d)",
				t.inner.Identity(), observedHolder, observedTerm, ownedTerm)
		}
		return t.inner.Update(ctx, ler)
	}

	attemptStart := time.Now()
	t.mu.Lock()
	if t.lost {
		t.mu.Unlock()
		return errors.New("leadership already lost")
	}
	if t.leading {
		if !t.isActiveLocked(attemptStart) {
			t.markLostLocked("lease renewal deadline elapsed before lock Update")
			t.mu.Unlock()
			return errors.New("lease renewal deadline elapsed")
		}
		t.noteAttemptLocked(attemptStart)
	}
	t.mu.Unlock()

	err := t.inner.Update(ctx, ler)
	now := time.Now()
	if err != nil {
		t.mu.Lock()
		t.hasObservedRead = false
		if t.leading && !t.lost && !t.isActiveLocked(now) {
			t.markLostLocked("lease renewal failed past deadline")
		}
		t.mu.Unlock()
		return err
	}

	if !t.recordWriteSuccess(attemptStart, now, ler.LeaderTransitions) {
		return errors.New("leadership lost before renewal completed")
	}
	return nil
}

func (t *leadershipTracker) RecordEvent(event string) {
	if event == "stopped leading" {
		t.Lose("leader elector recorded stopped leading")
	}
	t.inner.RecordEvent(event)
}

func (t *leadershipTracker) Identity() string {
	return t.inner.Identity()
}

func (t *leadershipTracker) Describe() string {
	return t.inner.Describe()
}

func (t *leadershipTracker) recordWriteSuccess(attemptStart, attemptEnd time.Time, transitions int) bool {
	t.mu.Lock()
	if t.lost {
		t.mu.Unlock()
		return false
	}
	// Reject both initial acquisitions and renewals whose round-trip already
	// consumed the full encoded LeaseDuration, as well as renewals completing
	// after the active renewal deadline expired.
	if !attemptEnd.Before(attemptStart.Add(t.leaseDuration)) {
		if t.leading {
			t.markLostLocked("lease write completed after encoded lease duration elapsed")
		}
		t.mu.Unlock()
		return false
	}
	if t.leading && !t.isActiveLocked(attemptEnd) {
		t.markLostLocked("lease renewal completed after local deadline expired")
		t.mu.Unlock()
		return false
	}
	t.leading = true
	t.transitions = transitions
	t.hasObservedRead = true
	t.lastObservedHolder = t.inner.Identity()
	t.lastObservedTerm = transitions
	t.lastAckStart = attemptStart
	t.lastAckEnd = attemptEnd
	t.cycleStart = time.Time{}
	t.refreshDeadlineAtomicLocked()
	startWatchdog := !t.watchdogStarted
	t.watchdogStarted = true
	t.wakeWatchdogLocked()
	t.mu.Unlock()

	if startWatchdog {
		go t.runWatchdog()
	}
	return true
}

func (t *leadershipTracker) noteAttemptLocked(attemptStart time.Time) {
	if !t.cycleStart.IsZero() {
		return
	}
	t.cycleStart = attemptStart
	t.refreshDeadlineAtomicLocked()
	t.wakeWatchdogLocked()
}

func (t *leadershipTracker) computeDeadlineLocked() time.Time {
	hardCeiling := t.lastAckStart.Add(t.leaseDuration)
	idleCeiling := t.lastAckEnd.Add(2*t.retryPeriod + t.renewDeadline)
	deadline := hardCeiling
	if idleCeiling.Before(deadline) {
		deadline = idleCeiling
	}
	if !t.cycleStart.IsZero() {
		cycleDeadline := t.cycleStart.Add(t.renewDeadline)
		if cycleDeadline.Before(deadline) {
			deadline = cycleDeadline
		}
	}
	return deadline
}

func (t *leadershipTracker) refreshDeadlineAtomicLocked() {
	deadline := t.computeDeadlineLocked()
	t.deadlineNano.Store(deadline.Sub(t.baseTime).Nanoseconds())
}

func (t *leadershipTracker) isActiveLocked(now time.Time) bool {
	if !t.leading || t.lost {
		return false
	}
	return now.Before(t.computeDeadlineLocked())
}

func (t *leadershipTracker) markLostLocked(reason string) {
	if t.lost {
		return
	}
	t.lost = true
	t.admitting.Store(false)
	t.deadlineNano.Store(0)
	klog.InfoS("stepping down from active leadership", "identity", t.inner.Identity(), "reason", reason)
	close(t.lostCh)
}

func (t *leadershipTracker) wakeWatchdogLocked() {
	select {
	case t.wakeCh <- struct{}{}:
	default:
	}
}

func (t *leadershipTracker) runWatchdog() {
	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	defer timer.Stop()

	for {
		t.mu.Lock()
		if t.lost || !t.leading {
			t.mu.Unlock()
			return
		}
		wait := time.Until(t.computeDeadlineLocked())
		if wait <= 0 {
			t.markLostLocked("lease renewal watchdog deadline exceeded")
			t.mu.Unlock()
			return
		}
		t.mu.Unlock()

		timer.Reset(wait)
		select {
		case <-t.stopCh:
			return
		case <-t.lostCh:
			return
		case <-t.wakeCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-timer.C:
			t.mu.Lock()
			if t.leading && !t.lost && !t.isActiveLocked(time.Now()) {
				t.markLostLocked("lease renewal watchdog deadline exceeded")
				t.mu.Unlock()
				return
			}
			t.mu.Unlock()
		}
	}
}
