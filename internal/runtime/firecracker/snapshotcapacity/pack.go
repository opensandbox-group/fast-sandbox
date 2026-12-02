package snapshotcapacity

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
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
	target, err := os.Readlink(intent)
	if errors.Is(err, os.ErrNotExist) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if !filepath.IsLocal(target) || filepath.Clean(target) != target || filepath.Base(target) != PackActiveMarker {
		return false, fmt.Errorf("invalid snapshot pack target %q", target)
	}
	if _, err := os.Lstat(filepath.Join(stateRoot, target)); !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	return true, os.Remove(intent)
}
