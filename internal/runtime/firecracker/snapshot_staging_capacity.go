package firecracker

import (
	"context"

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
	return snapshotcapacity.Reserve(ctx, stateRoot, need, freeBytes)
}
