package firecracker

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

func TestPinAndVerifyDiffParentPinsBootSnapfilesLocalLowers(t *testing.T) {
	stateRoot := t.TempDir()
	staging := t.TempDir()

	localHex := strings.Repeat("a", 64)
	localContent := []byte("local-only-canceled-ckpt-snapfiles-layer")
	blobCacheDir := filepath.Join(stateRoot, "oci", "blobs", "sha256")
	require.NoError(t, os.MkdirAll(blobCacheDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(blobCacheDir, localHex), localContent, 0o640))

	remoteHex := strings.Repeat("b", 64)
	candidate := resolvedDiffCandidate{
		parent: ocitemplate.SnapfilesParent{
			Repository:       "r.example/templates/base",
			VirtualSizeBytes: 1 << 30,
			Lowers: []oci.Descriptor{
				{
					MediaType: ocitemplate.OverlayBDLayerMediaType,
					Digest:    digest.NewDigestFromEncoded(digest.SHA256, remoteHex),
					Size:      4096,
				},
				{
					MediaType: ocitemplate.OverlayBDLayerMediaType,
					Digest:    digest.NewDigestFromEncoded(digest.SHA256, localHex),
					Size:      int64(len(localContent)),
				},
			},
		},
		fromBaseline:    false,
		remoteConfirmed: true,
	}

	probeCalls := 0
	ok, reason := pinAndVerifyDiffParent(context.Background(), stateRoot, staging, candidate, func(context.Context, string, []oci.Descriptor) (bool, error) {
		probeCalls++
		return false, nil
	})
	require.True(t, ok, "non-baseline boot parent must succeed without probing remote-only lowers: %s", reason)
	assert.Zero(t, probeCalls, "non-baseline boot parent must not probe remote-only lowers")
	assert.FileExists(t, filepath.Join(staging, parentBlobPinsDirName, localHex), "locally cached boot snapfiles lower must be hardlink-pinned")
	assert.NoFileExists(t, filepath.Join(staging, parentBlobPinsDirName, remoteHex))
}

func TestProvisionalCheckpointPinsSnapfilesParentLowers(t *testing.T) {
	h := newArtifactStoreTestHarness(t)
	store := h.newStore()

	snapHex := strings.Repeat("c", 64)
	snapContent := []byte("boot-snapfiles-parent-layer")
	blobCacheDir := filepath.Join(h.stateRoot, "oci", "blobs", "sha256")
	require.NoError(t, os.MkdirAll(blobCacheDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(blobCacheDir, snapHex), snapContent, 0o640))

	owner := artifacts.CheckpointOwner{SandboxUID: "sb-snap-pin", Namespace: "tenant-a"}
	artifact, _ := seedProvisionalCheckpointStaging(t, h, "snap-parent-pin", owner, "", nil)
	snapParent := ocitemplate.SnapfilesParent{
		Repository:       "r.example/templates/base",
		VirtualSizeBytes: 1 << 30,
		Lowers: []oci.Descriptor{{
			MediaType: ocitemplate.OverlayBDLayerMediaType,
			Digest:    digest.NewDigestFromEncoded(digest.SHA256, snapHex),
			Size:      int64(len(snapContent)),
		}},
	}
	parentRaw, err := json.Marshal(snapParent)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(artifact.StagingDir, ocitemplate.SnapfilesParentName), parentRaw, 0o600))

	recorded, err := store.RecordPublishing(context.Background(), artifact)
	require.NoError(t, err)
	assert.True(t, recorded.LocalConsumable)
	assert.FileExists(t, filepath.Join(artifact.StagingDir, parentBlobPinsDirName, snapHex))

	_, err = store.PublishCheckpoint(context.Background(), owner, recorded)
	require.NoError(t, err)
	assert.NoDirExists(t, filepath.Join(artifact.StagingDir, parentBlobPinsDirName), "snapfiles parent pins must be cleaned after packed_pinned")
}

func TestOCIDelayedCheckpointUploadCanceledInGrace(t *testing.T) {
	h := newArtifactStoreTestHarness(t)
	const packedBlobSize = 512
	h.fsb.onPack = func(bundleDir string, _ []string) error {
		blobDir := filepath.Join(bundleDir, "artifacts", "snapshot_snap-grace-cancel", "blobs", "sha256")
		if err := os.MkdirAll(blobDir, 0o750); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(blobDir, strings.Repeat("a", 64)), make([]byte, packedBlobSize), 0o600)
	}
	store := h.newStore(func(cfg *ArtifactStoreConfig) {
		cfg.OCICheckpointUploadDelay = 5 * time.Second
	})

	owner := artifacts.CheckpointOwner{SandboxUID: "sb-grace-cancel", Namespace: "tenant-a"}
	artifact, _ := seedProvisionalCheckpointStaging(t, h, "snap-grace-cancel", owner, "", nil)
	recorded, err := store.RecordPublishing(context.Background(), artifact)
	require.NoError(t, err)

	beforeCanceled := gatherCounterValue(t, "fast_sandbox_checkpoint_upload_canceled_in_grace_total")
	beforeSaved := gatherCounterValue(t, "fast_sandbox_checkpoint_upload_canceled_in_grace_saved_bytes_total")

	pubCtx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	errCh := make(chan error, 1)
	go func() {
		_, pubErr := store.PublishCheckpoint(pubCtx, owner, recorded)
		errCh <- pubErr
	}()

	require.Eventually(t, func() bool {
		store.oci.publishingMu.Lock()
		defer store.oci.publishingMu.Unlock()
		return len(store.oci.delayedUploads) == 1
	}, 2*time.Second, 10*time.Millisecond, "checkpoint must enter delayed upload window after pack")

	h.ociPub.mu.Lock()
	assert.Equal(t, 0, h.ociPub.pushCalls, "PushPrepared must not run during grace window")
	h.ociPub.mu.Unlock()

	cancel(runtimecontract.ErrPublishingCanceled)
	pubErr := <-errCh
	require.ErrorIs(t, pubErr, context.Canceled)

	h.ociPub.mu.Lock()
	assert.Equal(t, 0, h.ociPub.pushCalls, "canceled checkpoint must incur zero registry uploads")
	h.ociPub.mu.Unlock()

	assert.Equal(t, beforeCanceled+1, gatherCounterValue(t, "fast_sandbox_checkpoint_upload_canceled_in_grace_total"))
	assert.Equal(t, beforeSaved+float64(packedBlobSize), gatherCounterValue(t, "fast_sandbox_checkpoint_upload_canceled_in_grace_saved_bytes_total"))
	assert.NoDirExists(t, artifact.StagingDir, "canceled delayed checkpoint staging must be cleaned up")

	store.oci.publishingMu.Lock()
	assert.Equal(t, 0, store.oci.publishingTasks)
	assert.Equal(t, int64(0), store.oci.publishingPinnedBytes)
	assert.Empty(t, store.oci.delayedUploads)
	store.oci.publishingMu.Unlock()
}

func TestOCIDelayedCheckpointUploadExpiresAndPushes(t *testing.T) {
	h := newArtifactStoreTestHarness(t)
	store := h.newStore(func(cfg *ArtifactStoreConfig) {
		cfg.OCICheckpointUploadDelay = 60 * time.Millisecond
	})

	owner := artifacts.CheckpointOwner{SandboxUID: "sb-grace-expire", Namespace: "tenant-a"}
	artifact, _ := seedProvisionalCheckpointStaging(t, h, "snap-grace-expire", owner, "", nil)
	recorded, err := store.RecordPublishing(context.Background(), artifact)
	require.NoError(t, err)

	started := time.Now()
	published, err := store.PublishCheckpoint(context.Background(), owner, recorded)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, time.Since(started), 50*time.Millisecond)
	assert.True(t, strings.HasPrefix(published.Ref, ocitemplate.Prefix))
	h.ociPub.mu.Lock()
	assert.Equal(t, 1, h.ociPub.pushCalls)
	h.ociPub.mu.Unlock()
}

func TestOCIDelayedCheckpointUploadFlushedOnDrainingAndBypassedWhileDraining(t *testing.T) {
	h := newArtifactStoreTestHarness(t)
	store := h.newStore(func(cfg *ArtifactStoreConfig) {
		cfg.OCICheckpointUploadDelay = 10 * time.Second
	})

	owner1 := artifacts.CheckpointOwner{SandboxUID: "sb-drain-1", Namespace: "tenant-a"}
	art1, _ := seedProvisionalCheckpointStaging(t, h, "snap-drain-1", owner1, "", nil)
	rec1, err := store.RecordPublishing(context.Background(), art1)
	require.NoError(t, err)

	errCh := make(chan error, 1)
	go func() {
		_, pubErr := store.PublishCheckpoint(context.Background(), owner1, rec1)
		errCh <- pubErr
	}()

	require.Eventually(t, func() bool {
		store.oci.publishingMu.Lock()
		defer store.oci.publishingMu.Unlock()
		return len(store.oci.delayedUploads) == 1
	}, 2*time.Second, 10*time.Millisecond)

	store.SetPublishingDraining(true)
	select {
	case pubErr := <-errCh:
		require.NoError(t, pubErr)
	case <-time.After(2 * time.Second):
		t.Fatal("SetPublishingDraining(true) did not flush waiting checkpoint upload")
	}

	// New eviction pauses admitted while draining must bypass the 10s delay.
	owner2 := artifacts.CheckpointOwner{SandboxUID: "sb-drain-2", Namespace: "tenant-a"}
	art2, _ := seedProvisionalCheckpointStaging(t, h, "snap-drain-2", owner2, "", nil)
	rec2, err := store.RecordPublishing(context.Background(), art2)
	require.NoError(t, err)

	started := time.Now()
	_, err = store.PublishCheckpoint(context.Background(), owner2, rec2)
	require.NoError(t, err)
	assert.Less(t, time.Since(started), 2*time.Second, "eviction pause during drain must skip delay window")
}

func TestOCIDelayedCheckpointUploadFIFOFlushOnSoftWatermark(t *testing.T) {
	h := newArtifactStoreTestHarness(t)
	var pushedMu sync.Mutex
	var pushedIDs []string
	h.ociPub.onPush = func(_ context.Context, prepared *ocitemplate.PreparedPublish) error {
		pushedMu.Lock()
		pushedIDs = append(pushedIDs, prepared.Published.Reference)
		pushedMu.Unlock()
		return nil
	}

	// MaxPublishingTasks=4 with 60% soft watermark => softTasks=3.
	// Tasks 1 and 2 stay delayed; admitting task 3 hits softTasks=3 and flushes task 1 FIFO.
	store := h.newStore(func(cfg *ArtifactStoreConfig) {
		cfg.MaxPublishingTasks = 4
		cfg.OCICheckpointUploadDelay = 10 * time.Second
		cfg.OCIDelayedUploadSoftWatermarkPercent = 60
	})

	startDelayed := func(snapID, sbUID string) (context.CancelCauseFunc, <-chan error) {
		owner := artifacts.CheckpointOwner{SandboxUID: sbUID, Namespace: "tenant-a"}
		art, _ := seedProvisionalCheckpointStaging(t, h, snapID, owner, "", nil)
		rec, err := store.RecordPublishing(context.Background(), art)
		require.NoError(t, err)
		ctx, cancel := context.WithCancelCause(context.Background())
		done := make(chan error, 1)
		go func() {
			_, pubErr := store.PublishCheckpoint(ctx, owner, rec)
			done <- pubErr
		}()
		return cancel, done
	}

	cancel1, done1 := startDelayed("snap-fifo-1", "sb-fifo-1")
	defer cancel1(runtimecontract.ErrPublishingCanceled)
	require.Eventually(t, func() bool {
		store.oci.publishingMu.Lock()
		defer store.oci.publishingMu.Unlock()
		return len(store.oci.delayedUploads) == 1 && store.oci.delayedUploads[0].snapshotID == "snap-fifo-1"
	}, 2*time.Second, 10*time.Millisecond)

	cancel2, done2 := startDelayed("snap-fifo-2", "sb-fifo-2")
	defer cancel2(runtimecontract.ErrPublishingCanceled)
	require.Eventually(t, func() bool {
		store.oci.publishingMu.Lock()
		defer store.oci.publishingMu.Unlock()
		return len(store.oci.delayedUploads) == 2 && store.oci.delayedUploads[1].snapshotID == "snap-fifo-2"
	}, 2*time.Second, 10*time.Millisecond)

	// Task 3 brings publishingTasks to 3 (>= 60% of 4), flushing oldest (snap-fifo-1) FIFO.
	cancel3, done3 := startDelayed("snap-fifo-3", "sb-fifo-3")
	defer cancel3(runtimecontract.ErrPublishingCanceled)

	select {
	case err := <-done1:
		require.NoError(t, err, "oldest delayed checkpoint must flush first on soft watermark")
	case <-time.After(2 * time.Second):
		t.Fatal("oldest delayed checkpoint was not flushed on soft watermark")
	}

	select {
	case err := <-done2:
		t.Fatalf("second delayed checkpoint should still wait when first flush relieved watermark; got %v", err)
	case <-time.After(80 * time.Millisecond):
	}

	cancel2(runtimecontract.ErrPublishingCanceled)
	cancel3(runtimecontract.ErrPublishingCanceled)
	<-done2
	<-done3
}

func TestOCIDelayedCheckpointUploadBypassedForTemplateAndProvisionalWaitPush(t *testing.T) {
	t.Run("template-never-delays", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.OCICheckpointUploadDelay = 10 * time.Second
		})
		tplSnapID := "snap-tpl-nodelay"
		tplStaging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, tplSnapID)
		require.NoError(t, os.MkdirAll(tplStaging, 0o700))
		tplRaw, err := json.Marshal(testBootManifestDoc(t, false, nil))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(tplStaging, snapshotManifestName), tplRaw, 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(tplStaging, ocitemplate.RootfsUpperName),
			[]byte(`{"repository":"r.example/templates/base","virtualSizeBytes":1048576}`), 0o600))
		art := directvm.BootArtifact{
			SnapshotID:   tplSnapID,
			Kind:         fastletapi.SnapshotKindTemplate,
			TemplateName: "tpl-nodelay",
			Mode:         fastletapi.SnapshotModeFull,
			StagingDir:   tplStaging,
			Rootfs:       directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOCIFullRef},
			SizeBytes:    4096,
		}
		recorded, err := store.RecordPublishing(context.Background(), art)
		require.NoError(t, err)
		started := time.Now()
		_, err = store.PublishTemplate(context.Background(), "tpl-nodelay", recorded)
		require.NoError(t, err)
		assert.Less(t, time.Since(started), 2*time.Second)
	})

	t.Run("provisionalWaitPush-bypasses-delay", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		h.ociPub.localConsumable = false
		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.OCICheckpointUploadDelay = 10 * time.Second
		})
		owner := artifacts.CheckpointOwner{SandboxUID: "sb-waitpush", Namespace: "tenant-a"}
		art, _ := seedProvisionalCheckpointStaging(t, h, "snap-waitpush", owner, "", nil)
		recorded, err := store.RecordPublishing(context.Background(), art)
		require.NoError(t, err)

		started := time.Now()
		_, err = store.PublishCheckpoint(context.Background(), owner, recorded)
		require.NoError(t, err)
		assert.Less(t, time.Since(started), 2*time.Second, "provisionalWaitPush must not stall behind grace window")
	})
}

func gatherCounterValue(t *testing.T, name string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == name && len(family.Metric) > 0 && family.Metric[0].Counter != nil {
			return family.Metric[0].Counter.GetValue()
		}
	}
	return 0
}

func TestPreparePublishPinsLocalParentsWhenBudgetDegraded(t *testing.T) {
	h := newArtifactStoreTestHarness(t)

	rootfsHex := strings.Repeat("1", 64)
	snapHex := strings.Repeat("2", 64)
	rootfsBlob := []byte("local-only-rootfs-parent-from-canceled-ckpt")
	snapBlob := []byte("local-only-snapfiles-parent-from-canceled-ckpt")
	blobCacheDir := filepath.Join(h.stateRoot, "oci", "blobs", "sha256")
	require.NoError(t, os.MkdirAll(blobCacheDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(blobCacheDir, rootfsHex), rootfsBlob, 0o640))
	require.NoError(t, os.WriteFile(filepath.Join(blobCacheDir, snapHex), snapBlob, 0o640))

	// Saturate pin budget (MaxPublishingPinBytes=1) so RecordPublishing degrades
	// to LocalConsumable=false and skips cache-checkpoint --pin-dir.
	store := h.newStore(func(cfg *ArtifactStoreConfig) {
		cfg.MaxPublishingPinBytes = 1
	})

	tplSnapID := "snap-tpl-degraded-pin"
	tplStaging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, tplSnapID)
	require.NoError(t, os.MkdirAll(tplStaging, 0o700))
	tplRaw, err := json.Marshal(testBootManifestDoc(t, false, nil))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(tplStaging, snapshotManifestName), tplRaw, 0o600))

	upperRaw, err := json.Marshal(ocitemplate.RootfsUpper{
		Repository:       "r.example/templates/base",
		VirtualSizeBytes: 1 << 20,
		Lowers: []oci.Descriptor{{
			MediaType: ocitemplate.OverlayBDLayerMediaType,
			Digest:    digest.NewDigestFromEncoded(digest.SHA256, rootfsHex),
			Size:      int64(len(rootfsBlob)),
		}},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(tplStaging, ocitemplate.RootfsUpperName), upperRaw, 0o600))

	snapParentRaw, err := json.Marshal(ocitemplate.SnapfilesParent{
		Repository:       "r.example/templates/base",
		VirtualSizeBytes: 1 << 30,
		Lowers: []oci.Descriptor{{
			MediaType: ocitemplate.OverlayBDLayerMediaType,
			Digest:    digest.NewDigestFromEncoded(digest.SHA256, snapHex),
			Size:      int64(len(snapBlob)),
		}},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(tplStaging, ocitemplate.SnapfilesParentName), snapParentRaw, 0o600))

	var rootfsPinnedDuringPush, snapPinnedDuringPush bool
	h.ociPub.onPush = func(context.Context, *ocitemplate.PreparedPublish) error {
		_, rootErr := os.Lstat(filepath.Join(tplStaging, parentRootfsPinsDirName, rootfsHex))
		_, snapErr := os.Lstat(filepath.Join(tplStaging, parentBlobPinsDirName, snapHex))
		rootfsPinnedDuringPush = rootErr == nil
		snapPinnedDuringPush = snapErr == nil
		return nil
	}

	art := directvm.BootArtifact{
		SnapshotID:   tplSnapID,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "tpl-degraded-pin",
		Mode:         fastletapi.SnapshotModeFull,
		StagingDir:   tplStaging,
		Rootfs:       directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOCIFullRef},
		SizeBytes:    4096,
	}
	recorded, err := store.RecordPublishing(context.Background(), art)
	require.NoError(t, err)
	assert.False(t, recorded.LocalConsumable, "saturated pin budget must degrade LocalConsumable=false")
	assert.FileExists(t, filepath.Join(tplStaging, parentRootfsPinsDirName, rootfsHex))
	assert.FileExists(t, filepath.Join(tplStaging, parentBlobPinsDirName, snapHex))

	_, err = store.PublishTemplate(context.Background(), "tpl-degraded-pin", recorded)
	require.NoError(t, err)
	assert.True(t, rootfsPinnedDuringPush, "rootfs parent lower must remain pinned throughout PushPrepared")
	assert.True(t, snapPinnedDuringPush, "snapfiles parent lower must remain pinned throughout PushPrepared")
	assert.NoDirExists(t, tplStaging, "staging and parent pins must be cleaned once non-local upload finishes")
}

func TestOCICheckpointUploadDelayEnvParsing(t *testing.T) {
	h := newArtifactStoreTestHarness(t)
	store := h.newStore()

	t.Setenv(ociCheckpointUploadDelayEnv, "")
	assert.Zero(t, store.oci.checkpointUploadDelay())

	t.Setenv(ociCheckpointUploadDelayEnv, "45s")
	assert.Equal(t, 45*time.Second, store.oci.checkpointUploadDelay())

	t.Setenv(ociCheckpointUploadDelayEnv, "0s")
	assert.Zero(t, store.oci.checkpointUploadDelay())

	t.Setenv(ociCheckpointUploadDelayEnv, "-5s")
	assert.Zero(t, store.oci.checkpointUploadDelay())

	t.Setenv(ociCheckpointUploadDelayEnv, "not-a-duration")
	assert.Zero(t, store.oci.checkpointUploadDelay())

	// Explicit config overrides env var.
	t.Setenv(ociCheckpointUploadDelayEnv, "45s")
	overrideStore := h.newStore(func(cfg *ArtifactStoreConfig) {
		cfg.OCICheckpointUploadDelay = 12 * time.Second
	})
	assert.Equal(t, 12*time.Second, overrideStore.oci.checkpointUploadDelay())
}

func TestOCIDelayedCheckpointUploadFlushesOnBlobCacheSoftWatermark(t *testing.T) {
	h := newArtifactStoreTestHarness(t)
	t.Setenv("FAST_SANDBOX_OCI_BLOB_CACHE_SIZE_BYTES", "1000")

	// Pre-populate oci/blobs/sha256 with 650 bytes (>= 60% of 1000).
	blobCacheDir := filepath.Join(h.stateRoot, "oci", "blobs", "sha256")
	require.NoError(t, os.MkdirAll(blobCacheDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(blobCacheDir, strings.Repeat("9", 64)), make([]byte, 650), 0o640))

	store := h.newStore(func(cfg *ArtifactStoreConfig) {
		cfg.OCICheckpointUploadDelay = 10 * time.Second
		cfg.OCIDelayedUploadSoftWatermarkPercent = 60
	})

	owner := artifacts.CheckpointOwner{SandboxUID: "sb-cache-wm", Namespace: "tenant-a"}
	art, _ := seedProvisionalCheckpointStaging(t, h, "snap-cache-wm", owner, "", nil)
	rec, err := store.RecordPublishing(context.Background(), art)
	require.NoError(t, err)

	started := time.Now()
	_, err = store.PublishCheckpoint(context.Background(), owner, rec)
	require.NoError(t, err)
	assert.Less(t, time.Since(started), 2*time.Second, "oci/blobs >= 60% soft watermark must flush delayed checkpoint immediately")
}
