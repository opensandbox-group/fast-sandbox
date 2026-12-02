package snapshotcapacity

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"golang.org/x/sys/unix"
	"k8s.io/klog/v2"

	runtimecontract "fast-sandbox/internal/runtime/contract"
)

const Directory = "snapshot-reservations"
const LockName = "admission.lock"

const DefaultWait = 15 * time.Second

// PackStateRootEnv and PackLegacyLayerLimit let older pack binaries skip
// optional squashing when they cannot share Fastlet's capacity budget.
const PackStateRootEnv = "FAST_SANDBOX_PACK_CAPACITY_ROOT"
const PackLegacyLayerLimit = math.MaxInt32

type Shortage struct {
	Need     int64
	Free     int64
	Reserved int64
	Cause    error
}

func (e *Shortage) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("%v: %v", e.Unwrap(), e.Cause)
	}
	return fmt.Sprintf("%v: staging needs %d bytes, %d free, %d reserved", e.Unwrap(), e.Need, e.Free, e.Reserved)
}

func (*Shortage) Unwrap() error { return runtimecontract.ErrInsufficientStorage }

// MetadataError classifies allocation failures before capture side effects.
func MetadataError(err error) error {
	if errors.Is(err, unix.ENOSPC) || errors.Is(err, unix.EDQUOT) {
		return &Shortage{Cause: err}
	}
	return err
}

// Physical reports whether freeing filesystem space can help this admission.
func (e *Shortage) Physical() bool { return e.Cause != nil || e.Free < e.Need }

// AdmissionError preserves caller cancellation and classifies an exhausted
// admission deadline as insufficient storage.
func AdmissionError(ctx, admission context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if errors.Is(err, context.DeadlineExceeded) && admission.Err() != nil {
		return fmt.Errorf("%w: snapshot staging admission deadline exceeded", runtimecontract.ErrInsufficientStorage)
	}
	return err
}

type Reservation struct {
	File      *os.File
	stateRoot string
}

func (r *Reservation) Release() { _ = r.File.Close() }

func Reserve(ctx context.Context, stateRoot string, need int64, freeBytes func(string) (int64, error)) (_ *Reservation, resultErr error) {
	defer func() { resultErr = MetadataError(resultErr) }()
	if need <= 0 {
		return nil, fmt.Errorf("invalid snapshot staging footprint: %d bytes", need)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dir := filepath.Join(stateRoot, Directory)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, fmt.Errorf("prepare snapshot staging reservations: %w", err)
	}
	lock, err := lockAdmission(ctx, dir)
	if err != nil {
		return nil, err
	}
	defer lock.Close()

	// Probe free space after checking record locks. A reservation released
	// during the scan may have handed off files that still occupy blocks.
	reserved, err := activeSnapshotReservations(ctx, stateRoot, dir)
	if err != nil {
		return nil, err
	}
	if freeBytes == nil {
		freeBytes = Free
	}
	free, err := freeBytes(stateRoot)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if need > free || reserved > free-need {
		return nil, &Shortage{Need: need, Free: free, Reserved: reserved}
	}

	record, err := os.CreateTemp(dir, "reservation-*")
	if err != nil {
		return nil, fmt.Errorf("create snapshot staging reservation: %w", err)
	}
	discard := func() {
		_ = record.Close()
		if err := os.Remove(record.Name()); err != nil && !errors.Is(err, os.ErrNotExist) {
			klog.ErrorS(err, "remove snapshot staging reservation failed", "path", record.Name())
		}
	}
	// Keep a separate open file description locked through capture and
	// publication. A surviving external writer can also hold its descriptor.
	if err := unix.Flock(int(record.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		discard()
		return nil, fmt.Errorf("lock snapshot staging reservation: %w", err)
	}
	if _, err := record.WriteString(strconv.FormatInt(need, 10)); err != nil {
		discard()
		return nil, fmt.Errorf("write snapshot staging reservation: %w", err)
	}
	// Shared mounts on this host see the write immediately. After a host
	// reboot there are no surviving writers that need a durable record.
	if err := ctx.Err(); err != nil {
		discard()
		return nil, err
	}
	// The next admission reaps the record after its owners and any VMM writer finish.
	return &Reservation{File: record, stateRoot: stateRoot}, nil
}

func lockAdmission(ctx context.Context, dir string) (*os.File, error) {
	// Keep this inode for the lifetime of StateRoot so all Fastlets lock it.
	file, err := openSnapshotCapacityFile(filepath.Join(dir, LockName), unix.O_CREAT)
	if err != nil {
		return nil, fmt.Errorf("open snapshot staging admission lock: %w", err)
	}
	for ctx.Err() == nil {
		err = unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			return file, nil
		}
		if !errors.Is(err, unix.EWOULDBLOCK) && !errors.Is(err, unix.EINTR) {
			_ = file.Close()
			return nil, fmt.Errorf("lock snapshot staging admission: %w", err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(20 * time.Millisecond):
		}
	}
	_ = file.Close()
	return nil, ctx.Err()
}

func openSnapshotCapacityFile(path string, flags int) (*os.File, error) {
	fd, err := unix.Open(path, flags|unix.O_RDWR|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0600)
	if err != nil {
		return nil, err
	}
	file := os.NewFile(uintptr(fd), path)
	info, err := file.Stat()
	if err == nil && !info.Mode().IsRegular() {
		err = fmt.Errorf("%s is not a regular file", path)
	}
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	return file, nil
}

func activeSnapshotReservations(ctx context.Context, stateRoot, dir string) (int64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, fmt.Errorf("list snapshot staging reservations: %w", err)
	}
	var reserved int64
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if entry.Name() == LockName || isWriterDirectory(entry.Name()) || isPackIntent(entry.Name()) {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		bytes, err := snapshotReservationBytes(ctx, stateRoot, path)
		if err != nil {
			return 0, fmt.Errorf("read snapshot staging reservation %s: %w", path, err)
		}
		if bytes > math.MaxInt64-reserved {
			return 0, fmt.Errorf("snapshot staging reservations exceed maximum byte count")
		}
		reserved += bytes
	}
	return reserved, nil
}

func snapshotReservationBytes(ctx context.Context, stateRoot, path string) (int64, error) {
	file, err := openSnapshotCapacityFile(path, 0)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil // The owner finished after the directory read.
	}
	if err != nil {
		return 0, err
	}
	defer file.Close()
	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err == nil {
		finished, err := reapWriter(ctx, stateRoot, path)
		if err != nil {
			return 0, err
		}
		if finished {
			finished, err = reapPack(stateRoot, path)
			if err != nil {
				return 0, err
			}
		}
		if finished {
			// Reclaim only the inactive record. Existing recovery owns other staging.
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return 0, err
			}
			return 0, nil
		}
	} else if !errors.Is(err, unix.EWOULDBLOCK) {
		return 0, err
	}
	data, err := io.ReadAll(io.LimitReader(file, 20)) // A positive int64 needs at most 19 digits.
	if err != nil {
		return 0, err
	}
	bytes, err := strconv.ParseInt(string(data), 10, 64)
	if err != nil || bytes <= 0 || len(data) == 20 {
		return 0, fmt.Errorf("invalid reserved byte count %q", data)
	}
	return bytes, nil
}

func Free(stateRoot string) (int64, error) {
	var stat unix.Statfs_t
	if err := unix.Statfs(stateRoot, &stat); err != nil {
		return 0, fmt.Errorf("statfs snapshot staging filesystem %s: %w", stateRoot, err)
	}
	if stat.Bsize <= 0 || stat.Bavail > uint64(math.MaxInt64/int64(stat.Bsize)) {
		return 0, fmt.Errorf("invalid snapshot staging filesystem capacity at %s", stateRoot)
	}
	return int64(stat.Bavail) * int64(stat.Bsize), nil
}
