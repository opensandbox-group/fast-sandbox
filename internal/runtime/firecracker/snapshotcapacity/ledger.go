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
	"strings"
	"time"

	"golang.org/x/sys/unix"
	"k8s.io/klog/v2"

	runtimecontract "fast-sandbox/internal/runtime/contract"
)

const Directory = "snapshot-reservations"
const LockName = "admission.lock"

const DefaultWait = 15 * time.Second

// CaptureInodes bounds Full and RootfsOnly preparation and capture. The
// largest case is a jailed OCI Full capture: one record, two lifecycle
// lock entries, three staging directories, one pack intent, two dump
// directories, two writer-intent entries, and five snapshot output files.
const CaptureInodes = 16

// PackStateRootEnv and PackLegacyLayerLimit let older pack binaries skip
// optional squashing when they cannot share Fastlet's capacity budget.
const PackStateRootEnv = "FAST_SANDBOX_PACK_CAPACITY_ROOT"
const PackLegacyLayerLimit = math.MaxInt32

type Shortage struct {
	Need     int64
	Free     int64
	Reserved int64
	Inodes   bool
	Cause    error
}

func (e *Shortage) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("%v: %v", e.Unwrap(), e.Cause)
	}
	unit := "bytes"
	if e.Inodes {
		unit = "inodes"
	}
	return fmt.Sprintf("%v: staging needs %d %s, %d free, %d reserved", e.Unwrap(), e.Need, unit, e.Free, e.Reserved)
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

type Footprint struct {
	Bytes  int64
	Inodes int64
}

func Reserve(ctx context.Context, stateRoot string, need Footprint, freeBytes func(string) (int64, error)) (_ *Reservation, resultErr error) {
	defer func() { resultErr = MetadataError(resultErr) }()
	if need.Bytes <= 0 || need.Inodes <= 0 {
		return nil, fmt.Errorf("invalid snapshot staging footprint: %d bytes, %d inodes", need.Bytes, need.Inodes)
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

	// Probe after checking record locks. A reservation released during
	// the scan may have handed off files that still occupy capacity.
	reserved, err := activeSnapshotReservations(ctx, stateRoot, dir)
	if err != nil {
		return nil, err
	}
	free, err := available(stateRoot)
	if err != nil {
		return nil, err
	}
	if freeBytes != nil {
		free.Bytes, err = freeBytes(stateRoot)
		if err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Recover physical inode shortages even during byte contention.
	if need.Inodes > free.Inodes {
		return nil, &Shortage{Need: need.Inodes, Free: free.Inodes, Reserved: reserved.Inodes, Inodes: true}
	}
	if need.Bytes > free.Bytes || reserved.Bytes > free.Bytes-need.Bytes {
		return nil, &Shortage{Need: need.Bytes, Free: free.Bytes, Reserved: reserved.Bytes}
	}
	if reserved.Inodes > free.Inodes-need.Inodes {
		return nil, &Shortage{Need: need.Inodes, Free: free.Inodes, Reserved: reserved.Inodes, Inodes: true}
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
	if _, err := fmt.Fprintf(record, "%d %d", need.Bytes, need.Inodes); err != nil {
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

func activeSnapshotReservations(ctx context.Context, stateRoot, dir string) (Footprint, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return Footprint{}, fmt.Errorf("list snapshot staging reservations: %w", err)
	}
	var reserved Footprint
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return Footprint{}, err
		}
		if entry.Name() == LockName || isWriterDirectory(entry.Name()) || isPackIntent(entry.Name()) {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		footprint, err := snapshotReservationFootprint(ctx, stateRoot, path)
		if err != nil {
			return Footprint{}, fmt.Errorf("read snapshot staging reservation %s: %w", path, err)
		}
		if footprint.Bytes > math.MaxInt64-reserved.Bytes || footprint.Inodes > math.MaxInt64-reserved.Inodes {
			return Footprint{}, fmt.Errorf("snapshot staging reservations exceed maximum capacity")
		}
		reserved.Bytes += footprint.Bytes
		reserved.Inodes += footprint.Inodes
	}
	return reserved, nil
}

func snapshotReservationFootprint(ctx context.Context, stateRoot, path string) (Footprint, error) {
	file, err := openSnapshotCapacityFile(path, 0)
	if errors.Is(err, os.ErrNotExist) {
		return Footprint{}, nil // The owner finished after the directory read.
	}
	if err != nil {
		return Footprint{}, err
	}
	defer file.Close()
	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err == nil {
		finished, err := reapWriter(ctx, stateRoot, path)
		if err != nil {
			return Footprint{}, err
		}
		if finished {
			finished, err = reapPack(stateRoot, path)
			if err != nil {
				return Footprint{}, err
			}
		}
		if finished {
			// Reclaim only the inactive record. Existing recovery owns other staging.
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return Footprint{}, err
			}
			return Footprint{}, nil
		}
	} else if !errors.Is(err, unix.EWOULDBLOCK) {
		return Footprint{}, err
	}
	// Two positive int64 values take at most 39 bytes including the separator.
	data, err := io.ReadAll(io.LimitReader(file, 40))
	if err != nil {
		return Footprint{}, err
	}
	rawBytes, rawInodes, hasInodes := strings.Cut(string(data), " ")
	bytes, err := strconv.ParseInt(rawBytes, 10, 64)
	if err != nil || bytes <= 0 || len(rawBytes) >= 20 {
		return Footprint{}, fmt.Errorf("invalid reserved byte count %q", data)
	}
	inodes := int64(CaptureInodes)
	if hasInodes {
		inodes, err = strconv.ParseInt(rawInodes, 10, 64)
		if err != nil || inodes <= 0 || len(data) == 40 {
			return Footprint{}, fmt.Errorf("invalid reserved inode count %q", data)
		}
	}
	return Footprint{Bytes: bytes, Inodes: inodes}, nil
}

func Free(stateRoot string) (int64, error) {
	free, err := available(stateRoot)
	return free.Bytes, err
}

func available(stateRoot string) (Footprint, error) {
	var stat unix.Statfs_t
	if err := unix.Statfs(stateRoot, &stat); err != nil {
		return Footprint{}, fmt.Errorf("statfs snapshot staging filesystem %s: %w", stateRoot, err)
	}
	if stat.Bsize <= 0 || stat.Bavail > uint64(math.MaxInt64/int64(stat.Bsize)) {
		return Footprint{}, fmt.Errorf("invalid snapshot staging filesystem capacity at %s", stateRoot)
	}
	inodes := int64(math.MaxInt64)
	// Some filesystems do not report an inode count.
	if stat.Files != 0 {
		inodes = int64(min(stat.Ffree, uint64(math.MaxInt64)))
	}
	return Footprint{Bytes: int64(stat.Bavail) * int64(stat.Bsize), Inodes: inodes}, nil
}
