package runtime

import "context"

// LocalFileStorage clones a writable disk from a pinned read-only artifact and reconciles it by DiskRef.
type LocalFileStorage struct{}

func (s *LocalFileStorage) Prepare(context.Context, DiskRef, ArtifactRef) (DiskAttachment, error) {
	// Pin the cached source digest and prefer copy-on-write. Reuse a file only after verifying the attempt owns it.
	return DiskAttachment{}, ErrNotImplemented
}

func (s *LocalFileStorage) Recover(context.Context, DiskRef) (DiskAttachment, error) {
	// Verify the disk against recorded ownership. Preserve the distinction between unknown and absent.
	return DiskAttachment{}, ErrNotImplemented
}

func (s *LocalFileStorage) Release(context.Context, DiskRef) error {
	// Remove the owned writable instance file and retain the shared cached source.
	return ErrNotImplemented
}

func (s *LocalFileStorage) CutRootFS(context.Context, DiskRef, string) (ArtifactRef, error) {
	// Flush and clone the owned writable file inside the capture fence.
	return ArtifactRef{}, ErrNotImplemented
}

var _ InstanceStorage = (*LocalFileStorage)(nil)
var _ RootfsCutter = (*LocalFileStorage)(nil)

// OverlayBDStorage adapts the existing attachment lifecycle to InstanceStorage.
type OverlayBDStorage struct{}

func (s *OverlayBDStorage) Prepare(context.Context, DiskRef, ArtifactRef) (DiskAttachment, error) {
	// Use fsb-vm to create the instance device and record attachment ownership. Reconcile that device after a lost response.
	return DiskAttachment{}, ErrNotImplemented
}

func (s *OverlayBDStorage) Recover(context.Context, DiskRef) (DiskAttachment, error) {
	// Recover the attachment from recorded device configuration and state. Keep an uncertain result distinct from absence.
	return DiskAttachment{}, ErrNotImplemented
}

func (s *OverlayBDStorage) Release(context.Context, DiskRef) error {
	// After VMM unmount, use the existing cleanup flow to detach the device before releasing the writable upper layer.
	return ErrNotImplemented
}

func (s *OverlayBDStorage) CutRootFS(context.Context, DiskRef, string) (ArtifactRef, error) {
	// Verify the recorded attachment and capture its writable upper layer inside the capture fence.
	return ArtifactRef{}, ErrNotImplemented
}

var _ InstanceStorage = (*OverlayBDStorage)(nil)
var _ RootfsCutter = (*OverlayBDStorage)(nil)
