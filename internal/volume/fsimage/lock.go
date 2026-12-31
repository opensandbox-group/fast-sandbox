package fsimage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// ErrLockContended reports that a non-blocking TryLock failed because another
// open file description or host holds a conflicting lock.
var ErrLockContended = errors.New("volume file lock contended")

type LockMode int

const (
	LockShared LockMode = iota + 1
	LockExclusive
)

// LockHandle represents an acquired file lock backed by an open file descriptor.
// Closing or unlocking releases the lock immediately and is idempotent.
type LockHandle interface {
	Unlock() error
	// SameFile reports whether the locked open file descriptor still refers to
	// the same inode currently linked at path (guarding against concurrent
	// directory renames or unlinks while waiting on a secondary lock).
	SameFile(path string) (bool, error)
}

// Locker abstracts the data-plane file-lock primitive so each VolumeDriver can
// select one uniform mechanism (F_OFD_SETLK vs flock) across <claimDir>/lock
// and leases/.ctl.lock.
type Locker interface {
	Name() string
	TryLock(path string, mode LockMode) (LockHandle, error)
	Lock(ctx context.Context, path string, mode LockMode) (LockHandle, error)
}

type fdLockHandle struct {
	once   sync.Once
	f      *os.File
	unlock func(*os.File) error
}

func (h *fdLockHandle) Unlock() error {
	var err error
	h.once.Do(func() {
		if h.f == nil {
			return
		}
		var unlockErr error
		if h.unlock != nil {
			unlockErr = h.unlock(h.f)
		}
		closeErr := h.f.Close()
		h.f = nil
		if unlockErr != nil && closeErr != nil {
			err = errors.Join(unlockErr, closeErr)
			return
		}
		if unlockErr != nil {
			err = unlockErr
			return
		}
		err = closeErr
	})
	return err
}

func (h *fdLockHandle) SameFile(path string) (bool, error) {
	if h.f == nil {
		return false, nil
	}
	fdInfo, err := h.f.Stat()
	if err != nil {
		return false, err
	}
	pathInfo, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return os.SameFile(fdInfo, pathInfo), nil
}

type existingLocker interface {
	TryLockExisting(path string, mode LockMode) (LockHandle, error)
}

func openExistingLockFile(path string) (*os.File, error) {
	f, err := openNoFollow(path, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	return f, nil
}

// tryLockExisting acquires a non-blocking lock only if path already exists,
// without creating directories or lock files. Returns (nil, nil) when path
// does not exist.
func tryLockExisting(locker Locker, path string, mode LockMode) (LockHandle, error) {
	if el, ok := locker.(existingLocker); ok {
		h, err := el.TryLockExisting(path, mode)
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return h, err
	}
	if _, err := os.Lstat(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	return locker.TryLock(path, mode)
}

func openLockFile(path string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(path), dirPerm); err != nil {
		return nil, fmt.Errorf("create lock directory for %q: %w", path, err)
	}
	f, err := openNoFollow(path, os.O_CREATE|os.O_RDWR, filePerm)
	if err != nil {
		return nil, fmt.Errorf("open lock file %q: %w", path, err)
	}
	return f, nil
}

func pollLock(ctx context.Context, locker Locker, path string, mode LockMode) (LockHandle, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	backoff := 2 * time.Millisecond
	const maxBackoff = 50 * time.Millisecond
	for {
		handle, err := locker.TryLock(path, mode)
		if err == nil {
			return handle, nil
		}
		if !errors.Is(err, ErrLockContended) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("acquire %s lock %q: %w", locker.Name(), path, ctx.Err())
		case <-time.After(backoff):
			if backoff < maxBackoff {
				backoff *= 2
				if backoff > maxBackoff {
					backoff = maxBackoff
				}
			}
		}
	}
}

// pollLockExisting waits for an exclusive or shared lock on an already-existing
// file without creating missing directories or lock files. Returns os.ErrNotExist
// if path disappears while waiting.
func pollLockExisting(ctx context.Context, locker Locker, path string, mode LockMode) (LockHandle, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	backoff := 2 * time.Millisecond
	const maxBackoff = 50 * time.Millisecond
	for {
		handle, err := tryLockExisting(locker, path, mode)
		if err == nil {
			if handle == nil {
				return nil, os.ErrNotExist
			}
			return handle, nil
		}
		if !errors.Is(err, ErrLockContended) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("acquire existing %s lock %q: %w", locker.Name(), path, ctx.Err())
		case <-time.After(backoff):
			if backoff < maxBackoff {
				backoff *= 2
				if backoff > maxBackoff {
					backoff = maxBackoff
				}
			}
		}
	}
}
