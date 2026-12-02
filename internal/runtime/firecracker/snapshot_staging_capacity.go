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

func (d *Driver) reserveSnapshotStaging(ctx context.Context, stateRoot string, need int64) (*snapshotcapacity.Reservation, error) {
	var freeBytes func(string) (int64, error)
	if d.snapshotFree != nil {
		freeBytes = func(path string) (int64, error) { return d.snapshotFree(path), nil }
	}
	reservation, err := snapshotcapacity.Reserve(ctx, stateRoot, need, freeBytes)
	var shortage *snapshotcapacity.Shortage
	if !errors.As(err, &shortage) || shortage.Reserved == 0 {
		return reservation, err
	}
	recovery, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	recovered, cleanupErr := snapshotcapacity.RecoverPacks(recovery, stateRoot, d.cleanupSnapshotPack)
	if cleanupErr != nil {
		klog.V(2).InfoS("snapshot pack capacity recovery incomplete", "error", cleanupErr)
	}
	if recovered && ctx.Err() == nil {
		return snapshotcapacity.Reserve(ctx, stateRoot, need, freeBytes)
	}
	return reservation, err
}
