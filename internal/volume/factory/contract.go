// Package factory assembles pluggable VolumeDriver backends with driver: auto
// detection, independent ProbeFunc readiness checks, and LIFO Close semantics.
package factory

import (
	"context"
	"errors"
	"sync"
	"time"

	volumecontract "fast-sandbox/internal/volume/contract"
	"fast-sandbox/internal/volume/fsimage"
)

// BackendConfig carries every volume-backend dependency at construction time
// so OpenVolumeBackend can assemble the selected driver without setters.
type BackendConfig struct {
	// Driver selects a concrete driver kind or DriverKindAuto (default when empty).
	Driver       volumecontract.DriverKind
	MountPath    string
	NodeName     string
	DeliveryMode string
	// AllowRootDevice enables local directory mounts sharing the host root st_dev
	// for single-node posix development and CI environments.
	AllowRootDevice bool
	IOEngine        string
	Provision       fsimage.ProvisionOptions
	// ProbeTimeout bounds both the initial startup readiness probe and
	// subsequent single-flight probes against uninterruptible NFS/FUSE stalls.
	ProbeTimeout           time.Duration
	OnLeaseConflict        func(ctx context.Context, req volumecontract.VolumeClaimReconcileRequest) error
	ForeignLeaseStaleAfter time.Duration
}

// DriverOpener constructs a concrete AssembledVolumeBackend for one DriverKind.
type DriverOpener func(ctx context.Context, cfg BackendConfig) (volumecontract.AssembledVolumeBackend, error)

// StatFSFunc resolves the filesystem magic number (statfs.Type) for mountPath.
type StatFSFunc func(mountPath string) (int64, error)

// CloseStack executes registered cleanup callbacks in strict LIFO order, at
// most once, aggregating all errors with errors.Join.
type CloseStack struct {
	mu      sync.Mutex
	closed  bool
	closers []func() error
}

// Push appends a cleanup callback to be executed in LIFO order on Close.
// Nil callbacks and callbacks pushed after Close has already run are ignored.
func (s *CloseStack) Push(fn func() error) {
	if fn == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closers = append(s.closers, fn)
}

// Close runs all pushed callbacks in reverse registration order exactly once.
func (s *CloseStack) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	closers := s.closers
	s.closers = nil
	s.mu.Unlock()

	var errs []error
	for i := len(closers) - 1; i >= 0; i-- {
		if err := closers[i](); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
