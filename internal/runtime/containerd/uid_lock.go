package containerd

import (
	"context"
	"fmt"
	"sync"
)

// sandboxUIDLocks serializes EnsureSandbox, DeleteSandbox, and recovery
// convergence per Sandbox UID. Replacement must verify the old attempt's
// teardown before committing the new attempt, and UID-keyed resources
// (containerd objects, residual process, pod cgroup, Infra instances, network
// slot) must never be mutated by two lifecycle operations at once.
//
// Entries are reference-counted and removed once idle so a long-lived Fastlet
// does not accumulate one lock per Sandbox it ever saw.
type sandboxUIDLocks struct {
	mu    sync.Mutex
	locks map[string]*sandboxUIDLock
}

type sandboxUIDLock struct {
	// token is a capacity-1 semaphore: receive to acquire, send to release.
	token   chan struct{}
	waiters int
}

// acquire registers the caller before waiting so an entry is only recycled
// when no holder or waiter remains. The returned release func must be called
// exactly once.
func (l *sandboxUIDLocks) acquire(ctx context.Context, sandboxUID string) (func(), error) {
	l.mu.Lock()
	if l.locks == nil {
		l.locks = make(map[string]*sandboxUIDLock)
	}
	lock, ok := l.locks[sandboxUID]
	if !ok {
		lock = &sandboxUIDLock{token: make(chan struct{}, 1)}
		// Sending while still holding mu is safe: nobody else can see the
		// entry yet, and the buffered channel never blocks its first token.
		lock.token <- struct{}{}
		l.locks[sandboxUID] = lock
	}
	lock.waiters++
	l.mu.Unlock()

	select {
	case <-lock.token:
		return func() { l.release(sandboxUID, lock) }, nil
	case <-ctx.Done():
		l.mu.Lock()
		lock.waiters--
		if lock.waiters == 0 && l.locks[sandboxUID] == lock {
			delete(l.locks, sandboxUID)
		}
		l.mu.Unlock()
		return nil, fmt.Errorf("acquire Sandbox lifecycle lock for %q: %w", sandboxUID, ctx.Err())
	}
}

func (l *sandboxUIDLocks) release(sandboxUID string, lock *sandboxUIDLock) {
	l.mu.Lock()
	lock.waiters--
	// The identity guard keeps a recycled entry from deleting its successor:
	// waiters reaching zero can only happen on the entry's last user, but the
	// map may already hold a newer entry created after this one was orphaned.
	if lock.waiters == 0 && l.locks[sandboxUID] == lock {
		delete(l.locks, sandboxUID)
	}
	l.mu.Unlock()
	lock.token <- struct{}{}
}
