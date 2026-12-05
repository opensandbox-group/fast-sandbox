package firecracker

import (
	"context"
	"errors"
	"time"

	"k8s.io/klog/v2"

	"fast-sandbox/internal/runtime/firecracker/snapshotcapacity"
)

func (d *Driver) snapshotAdmissionContext(ctx context.Context) (context.Context, context.CancelFunc) {
	wait := d.snapshotCapacityWait
	if wait <= 0 {
		wait = snapshotcapacity.DefaultWait
	}
	return context.WithTimeout(ctx, wait)
}

func snapshotStagingFootprint(bytes int64, oci bool) snapshotcapacity.Footprint {
	footprint := snapshotcapacity.Footprint{Bytes: bytes, Inodes: snapshotcapacity.CaptureInodes}
	if oci {
		// Use the Full bound for RootfsOnly too. Count staged metadata
		// and state files (5), pack directories and locks (11), rootfs
		// outputs (3), snapfiles work and recovery entries (9), and
		// config, manifests and index (4). Inherited layers stay remote
		// unless optional squashing obtains its own reservation.
		footprint.Inodes += 5 + 11 + 3 + 9 + 4
	}
	return footprint
}

func (d *Driver) reserveSnapshotStaging(ctx context.Context, stateRoot string, footprint snapshotcapacity.Footprint) (*snapshotcapacity.Reservation, error) {
	var freeBytes func(string) (int64, error)
	if d.snapshotFree != nil {
		freeBytes = func(path string) (int64, error) { return d.snapshotFree(path), nil }
	}
	reservation, err := snapshotcapacity.Reserve(ctx, stateRoot, footprint, freeBytes)
	var shortage *snapshotcapacity.Shortage
	if !errors.As(err, &shortage) || shortage.Reserved == 0 {
		return reservation, err
	}
	recovery, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	recovered, cleanupErr := d.packRecovery.Recover(recovery, stateRoot, d.cleanupSnapshotPack)
	if cleanupErr != nil {
		klog.V(2).InfoS("snapshot pack capacity recovery incomplete", "error", cleanupErr)
	}
	if recovered && ctx.Err() == nil {
		return snapshotcapacity.Reserve(ctx, stateRoot, footprint, freeBytes)
	}
	return reservation, err
}
