package snapshotcapacity

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"golang.org/x/sys/unix"
)

// PackActiveMarker remains until pack cleanup has released its mount and device.
const PackActiveMarker = ".pack-resources-active"

const packIntentSuffix = ".pack"

func isPackIntent(name string) bool { return strings.HasSuffix(name, packIntentSuffix) }

// TrackPack persists the writeback fence before the pack process can start.
// Its flock covers the process. The pack marker covers any surviving devices.
func (r *Reservation) TrackPack(staging string) error {
	target, err := filepath.Rel(r.stateRoot, filepath.Join(staging, PackActiveMarker))
	if err != nil || !filepath.IsLocal(target) {
		return fmt.Errorf("invalid snapshot pack staging directory %q", staging)
	}
	if err := os.Symlink(target, r.File.Name()+packIntentSuffix); err != nil {
		return fmt.Errorf("track snapshot pack writeback: %w", err)
	}
	return nil
}

func reapPack(stateRoot, record string) (bool, error) {
	intent := record + packIntentSuffix
	marker, err := packMarker(stateRoot, intent)
	if errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if _, err := os.Lstat(marker); !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	return true, os.Remove(intent)
}

func packMarker(stateRoot, intent string) (string, error) {
	target, err := os.Readlink(intent)
	if err != nil {
		return "", err
	}
	if !filepath.IsLocal(target) || filepath.Clean(target) != target || filepath.Base(target) != PackActiveMarker {
		return "", fmt.Errorf("invalid snapshot pack target %q", target)
	}
	return filepath.Join(stateRoot, target), nil
}

// PackRecovery keeps the scan position for a Fastlet's StateRoot.
type PackRecovery struct {
	mu        sync.Mutex
	lastTried string
}

// Recover retries cleanup for abandoned records without holding the
// admission lock. The reservation remains charged throughout cleanup.
func (r *PackRecovery) Recover(ctx context.Context, stateRoot string, cleanup func(context.Context, string) error) (bool, error) {
	if !r.mu.TryLock() {
		return false, nil
	}
	defer r.mu.Unlock()
	dir := filepath.Join(stateRoot, Directory)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false, err
	}
	start := sort.Search(len(entries), func(i int) bool { return entries[i].Name() > r.lastTried })
	recovered := false
	var failures []error
	for offset := range entries {
		if ctx.Err() != nil {
			break
		}
		entry := entries[(start+offset)%len(entries)]
		if !isPackIntent(entry.Name()) {
			continue
		}
		// Move past this record even when it uses up the scan deadline.
		r.lastTried = entry.Name()
		intent := filepath.Join(dir, entry.Name())
		cleaned, err := recoverPackIntent(ctx, stateRoot, intent, cleanup)
		recovered = recovered || cleaned
		if err != nil {
			failures = append(failures, err)
		}
	}
	return recovered, errors.Join(failures...)
}

func recoverPackIntent(ctx context.Context, stateRoot, intent string, cleanup func(context.Context, string) error) (bool, error) {
	file, err := openSnapshotCapacityFile(strings.TrimSuffix(intent, packIntentSuffix), 0)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer file.Close()
	// A live Fastlet or pack child still owns this flock. It also
	// serializes cleanup attempts from different Fastlets.
	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		if errors.Is(err, unix.EWOULDBLOCK) {
			return false, nil
		}
		return false, err
	}
	marker, err := packMarker(stateRoot, intent)
	if err == nil {
		_, err = os.Lstat(marker)
	}
	if errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if err := cleanup(ctx, filepath.Dir(marker)); err != nil {
		return false, err
	}
	return true, nil
}
