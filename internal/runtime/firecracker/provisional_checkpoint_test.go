package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

func seedProvisionalCheckpointStaging(
	t *testing.T,
	h *artifactStoreTestHarness,
	snapID string,
	owner artifacts.CheckpointOwner,
	spillRoot string,
	parentLowers []oci.Descriptor,
) (directvm.BootArtifact, string) {
	t.Helper()
	staging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, snapID)
	require.NoError(t, os.MkdirAll(staging, 0o700))

	doc := testBootManifestDoc(t, false, &owner)
	raw, err := json.Marshal(doc)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(staging, snapshotManifestName), raw, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(staging, ocitemplate.UpperDataName), make([]byte, 8192), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(staging, ocitemplate.UpperIndexName), make([]byte, 4096), 0o600))

	upper := ocitemplate.RootfsUpper{
		Repository:       "r.example/templates/base",
		VirtualSizeBytes: 1 << 20,
		Lowers:           parentLowers,
	}
	upperRaw, err := json.Marshal(upper)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(staging, ocitemplate.RootfsUpperName), upperRaw, 0o600))

	stateDir := staging
	if spillRoot != "" {
		stateDir = filepath.Join(spillRoot, snapID)
		require.NoError(t, os.MkdirAll(stateDir, 0o700))
	}
	vmstatePath := filepath.Join(stateDir, vmstateSnapshotName)
	memoryPath := filepath.Join(stateDir, memorySnapshotName)
	require.NoError(t, os.WriteFile(vmstatePath, make([]byte, 4096), 0o600))
	require.NoError(t, os.WriteFile(memoryPath, make([]byte, 16384), 0o600))

	return directvm.BootArtifact{
		SnapshotID: snapID,
		SnapshotIdentity: &fastletapi.SnapshotIdentity{
			SnapshotUID: "ckpt-" + snapID,
			Namespace:   owner.Namespace,
			Name:        "ckpt-" + snapID,
			Sandbox:     artifactTestIdentity(owner.SandboxUID, 1, 1),
		},
		Kind:       fastletapi.SnapshotKindCheckpoint,
		Mode:       fastletapi.SnapshotModeFull,
		StagingDir: staging,
		Rootfs:     directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOCIFullRef},
		StateFiles: &directvm.VMStateFiles{
			StatePath:  vmstatePath,
			MemoryPath: memoryPath,
		},
		SizeBytes: 32768,
	}, stateDir
}

func TestProvisionalCheckpointDecouplesPackFromRecordPublishing(t *testing.T) {
	h := newArtifactStoreTestHarness(t)
	spillRoot := t.TempDir()
	t.Setenv(snapshotSpillDirEnv, spillRoot)

	var spillFreed atomic.Int32
	const packedBlobSize = 128
	h.fsb.onPack = func(bundleDir string, _ []string) error {
		blobDir := filepath.Join(bundleDir, "artifacts", "snapshot_snap-prov-1", "blobs", "sha256")
		if err := os.MkdirAll(blobDir, 0o750); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(blobDir, strings.Repeat("e", 64)), make([]byte, packedBlobSize), 0o600)
	}
	store := h.newStore(func(cfg *ArtifactStoreConfig) {
		cfg.OnSpillFreed = func() { spillFreed.Add(1) }
	})

	// Seed a cached parent rootfs lower blob so RecordPublishing pins it before background pack.
	parentHex := strings.Repeat("d", 64)
	parentContent := []byte("parent-rootfs-layer-blob")
	blobCacheDir := filepath.Join(h.stateRoot, "oci/blobs/sha256")
	require.NoError(t, os.MkdirAll(blobCacheDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(blobCacheDir, parentHex), parentContent, 0o640))
	parentLowers := []oci.Descriptor{{
		MediaType: ocitemplate.OverlayBDLayerMediaType,
		Digest:    digest.NewDigestFromEncoded(digest.SHA256, parentHex),
		Size:      int64(len(parentContent)),
	}}

	owner := artifacts.CheckpointOwner{SandboxUID: "sb-prov-1", Namespace: "tenant-a"}
	artifact, spillDir := seedProvisionalCheckpointStaging(t, h, "snap-prov-1", owner, spillRoot, parentLowers)

	recorded, err := store.RecordPublishing(context.Background(), artifact)
	require.NoError(t, err)
	assert.True(t, recorded.LocalConsumable)
	assert.True(t, isProvisionalOCICheckpointRef(recorded.ManifestRef))
	podUID, dest, snapID, ok := ocitemplate.ParseProvisionalCheckpointRef(recorded.ManifestRef)
	require.True(t, ok)
	assert.Equal(t, h.podUID, podUID)
	assert.Equal(t, "r.example/templates/base:snap-prov-1", dest)
	assert.Equal(t, "snap-prov-1", snapID)
	assert.Empty(t, h.fsb.subcommands(), "RecordPublishing must not invoke fsb-vm pack or cache-checkpoint")
	assert.Zero(t, h.ociPub.prepareCalls, "RecordPublishing must not invoke PreparePublish")
	assert.FileExists(t, filepath.Join(artifact.StagingDir, parentRootfsPinsDirName, parentHex))
	assert.DirExists(t, spillDir, "spillDir must remain intact until background pack consumes it")

	// Verify provisional_staged persisted on disk.
	rawTask, err := os.ReadFile(filepath.Join(artifact.StagingDir, publishTaskFileName))
	require.NoError(t, err)
	var persisted persistedPublishTask
	require.NoError(t, json.Unmarshal(rawTask, &persisted))
	assert.Equal(t, publishTaskStageProvisionalStaged, persisted.Stage)
	assert.Equal(t, recorded.ManifestRef, persisted.ProvisionalRef)
	assert.Equal(t, recorded.ArtifactDigest, persisted.ProvisionalDigest)
	assert.Nil(t, persisted.Published)

	// Record budget before PublishCheckpoint (uncompressed upper bound).
	store.oci.publishingMu.Lock()
	provisionalPinned := store.oci.publishingPinnedBytes
	store.oci.publishingMu.Unlock()
	assert.Greater(t, provisionalPinned, int64(0))

	published, err := store.PublishCheckpoint(context.Background(), owner, recorded)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(published.Ref, ocitemplate.Prefix))
	assert.True(t, published.LocalConsumable)
	assert.Equal(t, []string{"pack", "cache-checkpoint"}, h.fsb.subcommands())
	assert.Equal(t, 1, h.ociPub.prepareCalls)
	assert.Equal(t, 1, h.ociPub.pushCalls)
	assert.NoDirExists(t, spillDir, "spillDir must be cleaned after pack completes")
	assert.GreaterOrEqual(t, spillFreed.Load(), int32(1))
	assert.NoDirExists(t, filepath.Join(artifact.StagingDir, parentRootfsPinsDirName), "parent rootfs pins must be released after packed_pinned")
	assert.DirExists(t, filepath.Join(artifact.StagingDir, ".cache-pins"))

	// Budget must shrink from uncompressed provisional estimate to packed blob size.
	store.oci.publishingMu.Lock()
	packedPinned := store.oci.publishingPinnedBytes
	store.oci.publishingMu.Unlock()
	assert.Equal(t, int64(packedBlobSize), packedPinned)
	assert.Less(t, packedPinned, provisionalPinned)

	// Template snapshots must remain synchronous in RecordPublishing.
	tplSnapID := "snap-tpl-sync"
	tplStaging := filepath.Join(h.stateRoot, snapshotStagingDir, h.podUID, tplSnapID)
	require.NoError(t, os.MkdirAll(tplStaging, 0o700))
	tplRaw, err := json.Marshal(testBootManifestDoc(t, false, nil))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(tplStaging, snapshotManifestName), tplRaw, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(tplStaging, ocitemplate.RootfsUpperName),
		[]byte(`{"repository":"r.example/templates/base","virtualSizeBytes":1048576}`), 0o600))
	tplRecorded, err := store.RecordPublishing(context.Background(), directvm.BootArtifact{
		SnapshotID:   tplSnapID,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "tpl-a",
		Mode:         fastletapi.SnapshotModeFull,
		StagingDir:   tplStaging,
		Rootfs:       directvm.ArtifactRef{Provider: ArtifactProviderOCI, Ref: testOCIFullRef},
		SizeBytes:    1024,
	})
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(tplRecorded.ManifestRef, ocitemplate.Prefix), "templates must still resolve final OCI ref synchronously")
}

func TestProvisionalCheckpointResumeWaitsForBackgroundPack(t *testing.T) {
	h := newArtifactStoreTestHarness(t)
	packStarted := make(chan struct{})
	releasePack := make(chan struct{})
	h.fsb.onPack = func(_ string, _ []string) error {
		close(packStarted)
		<-releasePack
		return nil
	}

	var attachedRef string
	owner := artifacts.CheckpointOwner{SandboxUID: "sb-resume-prov", Namespace: "tenant-a"}
	h.fsb.onCreate = func(_ context.Context, sandboxID string, args []string) ([]byte, error) {
		inputRaw, err := os.ReadFile(flagValue(args, "-f"))
		if err != nil {
			return nil, err
		}
		var doc struct {
			Template struct {
				Reference string `json:"reference"`
			} `json:"template"`
		}
		if err := json.Unmarshal(inputRaw, &doc); err != nil {
			return nil, err
		}
		attachedRef = doc.Template.Reference
		seedOCISandboxHome(t, h.ociRoot, h.vmmDir, sandboxID, "/dev/ublkb55", testBootManifestDoc(t, false, &owner), false, nil)
		return nil, nil
	}

	store := h.newStore()
	services := &firecrackerBackendServices{artifacts: store}

	artifact, _ := seedProvisionalCheckpointStaging(t, h, "snap-resume-1", owner, "", nil)
	recorded, err := store.RecordPublishing(context.Background(), artifact)
	require.NoError(t, err)

	publishDone := make(chan directvm.ArtifactRef, 1)
	publishErr := make(chan error, 1)
	go func() {
		ref, err := store.PublishCheckpoint(context.Background(), owner, recorded)
		if err != nil {
			publishErr <- err
			return
		}
		publishDone <- ref
	}()
	<-packStarted

	// While pack is running, DeliverCheckpoint reports ImageDelivering (non-blocking park).
	restoreSpec := &fastletapi.RestoreSpec{
		ManifestRef:    recorded.ManifestRef,
		ArtifactDigest: recorded.ArtifactDigest,
	}
	status, err := services.DeliverCheckpoint(context.Background(), restoreSpec)
	require.NoError(t, err)
	assert.Equal(t, runtimecontract.ImageDelivering, status)

	// Direct PrepareBoot blocks until background pack completes and honors context cancellation.
	resumeID := artifactTestIdentity(owner.SandboxUID, 2, 1)
	resumeCfg := fastletapi.RuntimeSandboxConfig{
		Identity: resumeID,
		Desired: fastletapi.SandboxDesiredSpec{
			Image:     testOCIFullRef,
			LocalOnly: true,
			Restore:   restoreSpec,
		},
		Limits: fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"},
	}
	resolved, err := store.ResolveBoot(context.Background(), resumeCfg)
	require.NoError(t, err)
	assert.Equal(t, ArtifactProviderOCI, resolved.Provider)

	cancelCtx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	_, err = store.PrepareBoot(cancelCtx, testVMRef(resumeID), resolved, resumeCfg)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	prepareDone := make(chan directvm.PreparedBoot, 1)
	prepareErr := make(chan error, 1)
	go func() {
		prep, err := store.PrepareBoot(context.Background(), testVMRef(resumeID), resolved, resumeCfg)
		if err != nil {
			prepareErr <- err
			return
		}
		prepareDone <- prep
	}()

	close(releasePack)

	var published directvm.ArtifactRef
	select {
	case err := <-publishErr:
		require.NoError(t, err)
	case published = <-publishDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for PublishCheckpoint")
	}

	var prepared directvm.PreparedBoot
	select {
	case err := <-prepareErr:
		require.NoError(t, err)
	case prepared = <-prepareDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for PrepareBoot")
	}

	// PrepareBoot must have attached the final immutable OCI ref, never the provisional URI.
	assert.Equal(t, published.Ref, attachedRef)
	assert.Equal(t, published.Ref, prepared.Source.Ref)
	assert.Equal(t, published.Digest, prepared.Source.Digest)

	// Subsequent DeliverCheckpoint & ResolveBoot resolve immediately to ImageDelivered / immutable ref.
	status, err = services.DeliverCheckpoint(context.Background(), restoreSpec)
	require.NoError(t, err)
	assert.Equal(t, runtimecontract.ImageDelivered, status)

	resolvedAfter, err := store.ResolveBoot(context.Background(), resumeCfg)
	require.NoError(t, err)
	assert.Equal(t, published.Ref, resolvedAfter.Ref)
	assert.Equal(t, published.Digest, resolvedAfter.Digest)
}

func TestProvisionalCheckpointCancellationSkipsPackAndWakesWaiters(t *testing.T) {
	h := newArtifactStoreTestHarness(t)
	spillRoot := t.TempDir()
	t.Setenv(snapshotSpillDirEnv, spillRoot)

	var spillFreed atomic.Int32
	const packedBlobSize = 128
	h.fsb.onPack = func(bundleDir string, _ []string) error {
		blobDir := filepath.Join(bundleDir, "artifacts", "snapshot_snap-prov-1", "blobs", "sha256")
		if err := os.MkdirAll(blobDir, 0o750); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(blobDir, strings.Repeat("e", 64)), make([]byte, packedBlobSize), 0o600)
	}
	store := h.newStore(func(cfg *ArtifactStoreConfig) {
		cfg.OnSpillFreed = func() { spillFreed.Add(1) }
	})

	owner := artifacts.CheckpointOwner{SandboxUID: "sb-cancel-prov", Namespace: "tenant-a"}
	artifact, spillDir := seedProvisionalCheckpointStaging(t, h, "snap-cancel-1", owner, spillRoot, nil)

	recorded, err := store.RecordPublishing(context.Background(), artifact)
	require.NoError(t, err)

	resumeID := artifactTestIdentity(owner.SandboxUID, 2, 1)
	resumeCfg := fastletapi.RuntimeSandboxConfig{
		Identity: resumeID,
		Desired: fastletapi.SandboxDesiredSpec{
			Image:     testOCIFullRef,
			LocalOnly: true,
			Restore: &fastletapi.RestoreSpec{
				ManifestRef:    recorded.ManifestRef,
				ArtifactDigest: recorded.ArtifactDigest,
			},
		},
		Limits: fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"},
	}
	resolved, err := store.ResolveBoot(context.Background(), resumeCfg)
	require.NoError(t, err)

	waitErrCh := make(chan error, 1)
	go func() {
		_, err := store.PrepareBoot(context.Background(), testVMRef(resumeID), resolved, resumeCfg)
		waitErrCh <- err
	}()

	// Simulate an active pack resource marker and cancel publishing before pack runs.
	require.NoError(t, os.WriteFile(filepath.Join(artifact.StagingDir, ".pack-resources-active"), []byte(`{}`), 0o600))
	cancelCtx, cancel := context.WithCancelCause(context.Background())
	cancel(runtimecontract.ErrPublishingCanceled)

	_, err = store.PublishCheckpoint(cancelCtx, owner, recorded)
	require.Error(t, err)

	select {
	case waitErr := <-waitErrCh:
		require.ErrorIs(t, waitErr, runtimecontract.ErrLocalArtifactUnavailable)
	case <-time.After(5 * time.Second):
		t.Fatal("waiting PrepareBoot did not wake after cancellation")
	}

	assert.NoDirExists(t, spillDir, "canceled provisional publish must clean spillDir")
	assert.NoDirExists(t, artifact.StagingDir, "canceled provisional publish must clean staging via cleanup-pack")
	assert.GreaterOrEqual(t, spillFreed.Load(), int32(1))
	assert.Equal(t, []string{"cleanup-pack"}, h.fsb.subcommands(), "canceled task must skip pack and run cleanup-pack")

	store.oci.publishingMu.Lock()
	assert.Zero(t, store.oci.publishingTasks)
	assert.Zero(t, store.oci.publishingPinnedBytes)
	store.oci.publishingMu.Unlock()
}

func TestProvisionalCheckpointShutdownAndRestartRecovery(t *testing.T) {
	t.Run("recovers-provisional-staged-and-completes-pack-plus-push", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		spillRoot := t.TempDir()
		t.Setenv(snapshotSpillDirEnv, spillRoot)

		store1 := h.newStore()
		owner := artifacts.CheckpointOwner{SandboxUID: "sb-rec-prov", Namespace: "tenant-a"}
		artifact, spillDir := seedProvisionalCheckpointStaging(t, h, "snap-rec-prov", owner, spillRoot, nil)

		recorded, err := store1.RecordPublishing(context.Background(), artifact)
		require.NoError(t, err)

		// Simulate crash mid-pack leaving .pack-resources-active behind on graceful shutdown.
		require.NoError(t, os.WriteFile(filepath.Join(artifact.StagingDir, ".pack-resources-active"), []byte(`{}`), 0o600))
		shutCtx, cancelShut := context.WithCancelCause(context.Background())
		cancelShut(runtimecontract.ErrFastletShutdown)
		_, err = store1.PublishCheckpoint(shutCtx, owner, recorded)
		require.Error(t, err)

		assert.DirExists(t, spillDir, "shutdown must preserve spillDir for restart recovery")
		assert.FileExists(t, filepath.Join(artifact.StagingDir, publishTaskFileName))

		// Simulate same-Pod Fastlet restart with a fresh ArtifactStore instance.
		store2 := h.newStore()
		tasks, err := store2.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		require.Len(t, tasks, 1)
		assert.True(t, tasks[0].LocalConsumable)
		assert.False(t, tasks[0].AlreadyPublished)
		assert.Equal(t, recorded.ManifestRef, tasks[0].Result.ManifestRef)

		status, err := store2.CheckProvisionalCheckpoint(recorded.ManifestRef, recorded.ArtifactDigest)
		require.NoError(t, err)
		assert.Equal(t, runtimecontract.ImageDelivering, status)

		resumed, err := store2.ResumePublishingTask(context.Background(), artifact.SnapshotID)
		require.NoError(t, err)
		assert.True(t, strings.HasPrefix(resumed.ManifestRef, ocitemplate.Prefix))
		assert.Equal(t, []string{"cleanup-pack", "pack", "cache-checkpoint"}, h.fsb.subcommands())
		assert.NoDirExists(t, spillDir)
		assert.True(t, store2.HasRetainedPublishingPin(artifact.SnapshotID))

		// Provisional reference now resolves immediately to the packed immutable reference.
		status, err = store2.CheckProvisionalCheckpoint(recorded.ManifestRef, recorded.ArtifactDigest)
		require.NoError(t, err)
		assert.Equal(t, runtimecontract.ImageDelivered, status)

		// Another restart after PublishedRemotely still resolves the provisional reference while pin is retained.
		store3 := h.newStore()
		tasks3, err := store3.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		require.Len(t, tasks3, 1)
		assert.True(t, tasks3[0].AlreadyPublished)

		status, err = store3.CheckProvisionalCheckpoint(recorded.ManifestRef, recorded.ArtifactDigest)
		require.NoError(t, err)
		assert.Equal(t, runtimecontract.ImageDelivered, status)
	})

	t.Run("missing-spill-file-on-restart-invalidates-local-consumable", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		spillRoot := t.TempDir()
		t.Setenv(snapshotSpillDirEnv, spillRoot)

		store1 := h.newStore()
		owner := artifacts.CheckpointOwner{SandboxUID: "sb-rec-lost", Namespace: "tenant-a"}
		artifact, spillDir := seedProvisionalCheckpointStaging(t, h, "snap-rec-lost", owner, spillRoot, nil)

		_, err := store1.RecordPublishing(context.Background(), artifact)
		require.NoError(t, err)

		// Wipe tmpfs spill to simulate host reboot / spill loss.
		require.NoError(t, os.RemoveAll(spillDir))

		store2 := h.newStore()
		tasks, err := store2.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		require.Len(t, tasks, 1)
		assert.False(t, tasks[0].LocalConsumable)
		assert.Equal(t, "PublishingArtifactCorrupted", tasks[0].FailedReason)
		assert.Contains(t, tasks[0].FailedMessage, "vmstate.snap")
		assert.NoDirExists(t, artifact.StagingDir)
	})
}

func TestProvisionalCheckpointBudgetFallbackAndPackConcurrency(t *testing.T) {
	t.Run("falls-back-to-synchronous-pack-when-disabled-by-env", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		t.Setenv(ociProvisionalCheckpointEnv, "false")
		store := h.newStore()

		owner := artifacts.CheckpointOwner{SandboxUID: "sb-sync-env", Namespace: "tenant-a"}
		artifact, _ := seedProvisionalCheckpointStaging(t, h, "snap-sync-env", owner, "", nil)
		recorded, err := store.RecordPublishing(context.Background(), artifact)
		require.NoError(t, err)
		assert.True(t, strings.HasPrefix(recorded.ManifestRef, ocitemplate.Prefix))
		assert.Equal(t, []string{"pack", "cache-checkpoint"}, h.fsb.subcommands())
	})

	t.Run("falls-back-to-synchronous-publish-when-pin-budget-exhausted", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.MaxPublishingPinBytes = 1024 // smaller than provisionalPinBytes
		})

		owner := artifacts.CheckpointOwner{SandboxUID: "sb-budget-full", Namespace: "tenant-a"}
		artifact, _ := seedProvisionalCheckpointStaging(t, h, "snap-budget-full", owner, "", nil)
		recorded, err := store.RecordPublishing(context.Background(), artifact)
		require.NoError(t, err)
		assert.True(t, strings.HasPrefix(recorded.ManifestRef, ocitemplate.Prefix), "budget-exhausted checkpoint must fall back to synchronous pack")
		assert.Contains(t, h.fsb.subcommands(), "pack")
	})

	t.Run("bounds-concurrent-background-pack-subprocesses", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		var inFlight atomic.Int32
		var maxInFlight atomic.Int32
		h.fsb.onPack = func(_ string, _ []string) error {
			cur := inFlight.Add(1)
			defer inFlight.Add(-1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(25 * time.Millisecond)
			return nil
		}

		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.MaxConcurrentPacks = 2
		})

		const total = 4
		recorded := make([]directvm.BootArtifact, total)
		owners := make([]artifacts.CheckpointOwner, total)
		for i := range total {
			owner := artifacts.CheckpointOwner{SandboxUID: fmt.Sprintf("sb-pack-cap-%d", i), Namespace: "tenant-a"}
			owners[i] = owner
			art, _ := seedProvisionalCheckpointStaging(t, h, fmt.Sprintf("snap-pack-cap-%d", i), owner, "", nil)
			var err error
			recorded[i], err = store.RecordPublishing(context.Background(), art)
			require.NoError(t, err)
		}

		start := make(chan struct{})
		errs := make([]error, total)
		var wg sync.WaitGroup
		for i := range total {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				_, errs[idx] = store.PublishCheckpoint(context.Background(), owners[idx], recorded[idx])
			}(i)
		}
		close(start)
		wg.Wait()

		for i := range total {
			require.NoError(t, errs[i])
		}
		assert.LessOrEqual(t, maxInFlight.Load(), int32(2), "background fsb-vm pack concurrency must be bounded by MaxConcurrentPacks")
	})
}

func TestProvisionalCheckpointSpillRetainedUntilPackedPinned(t *testing.T) {
	h := newArtifactStoreTestHarness(t)
	spillRoot := t.TempDir()
	t.Setenv(snapshotSpillDirEnv, spillRoot)

	owner := artifacts.CheckpointOwner{SandboxUID: "sb-spill-keep", Namespace: "tenant-a"}
	artifact, spillDir := seedProvisionalCheckpointStaging(t, h, "snap-spill-keep", owner, spillRoot, nil)

	shutCtx, cancelShut := context.WithCancelCause(context.Background())
	var spillExistedInPrepare atomic.Bool
	h.ociPub.onPrepare = func(ctx context.Context, _, _ string) error {
		if _, err := os.Stat(filepath.Join(spillDir, vmstateSnapshotName)); err == nil {
			if _, err2 := os.Stat(filepath.Join(spillDir, memorySnapshotName)); err2 == nil {
				spillExistedInPrepare.Store(true)
			}
		}
		cancelShut(runtimecontract.ErrFastletShutdown)
		return ctx.Err()
	}

	store1 := h.newStore()
	recorded, err := store1.RecordPublishing(context.Background(), artifact)
	require.NoError(t, err)

	_, err = store1.PublishCheckpoint(shutCtx, owner, recorded)
	require.Error(t, err)
	assert.True(t, spillExistedInPrepare.Load(), "spillDir must still exist after fsb-vm pack completes while PreparePublish runs")
	assert.FileExists(t, filepath.Join(spillDir, vmstateSnapshotName), "shutdown before packed_pinned write must keep vmstate.snap intact")
	assert.FileExists(t, filepath.Join(spillDir, memorySnapshotName), "shutdown before packed_pinned write must keep memory.snap intact")

	// Restart recovery must recover provisional_staged cleanly without PublishingArtifactCorrupted.
	h.ociPub.mu.Lock()
	h.ociPub.onPrepare = nil
	h.ociPub.mu.Unlock()

	store2 := h.newStore()
	tasks, err := store2.RecoverPublishingTasks(context.Background())
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	assert.True(t, tasks[0].LocalConsumable)
	assert.Empty(t, tasks[0].FailedReason)

	resumed, err := store2.ResumePublishingTask(context.Background(), artifact.SnapshotID)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(resumed.ManifestRef, ocitemplate.Prefix))
	assert.NoDirExists(t, spillDir, "spillDir must be cleaned once packed_pinned is persisted")
}

func TestProvisionalCheckpointNonLocalWaitsForPush(t *testing.T) {
	t.Run("waits-for-push-before-marking-ready", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		h.ociPub.localConsumable = false

		pushStarted := make(chan struct{})
		releasePush := make(chan struct{})
		h.ociPub.onPush = func(_ context.Context, _ *ocitemplate.PreparedPublish) error {
			close(pushStarted)
			<-releasePush
			return nil
		}

		store := h.newStore()
		owner := artifacts.CheckpointOwner{SandboxUID: "sb-nonlocal-wait", Namespace: "tenant-a"}
		h.fsb.onCreate = func(_ context.Context, sandboxID string, _ []string) ([]byte, error) {
			seedOCISandboxHome(t, h.ociRoot, h.vmmDir, sandboxID, "/dev/ublkb61", testBootManifestDoc(t, false, &owner), false, nil)
			return nil, nil
		}
		artifact, _ := seedProvisionalCheckpointStaging(t, h, "snap-nonlocal-wait", owner, "", nil)

		recorded, err := store.RecordPublishing(context.Background(), artifact)
		require.NoError(t, err)

		pubDone := make(chan directvm.ArtifactRef, 1)
		pubErrCh := make(chan error, 1)
		go func() {
			ref, pubErr := store.PublishCheckpoint(context.Background(), owner, recorded)
			if pubErr != nil {
				pubErrCh <- pubErr
				return
			}
			pubDone <- ref
		}()

		<-pushStarted

		// Pack and PreparePublish finished, but prepared.LocalConsumable was false,
		// so provisional checkpoint must stay ImageDelivering until PushPrepared finishes.
		status, err := store.CheckProvisionalCheckpoint(recorded.ManifestRef, recorded.ArtifactDigest)
		require.NoError(t, err)
		assert.Equal(t, runtimecontract.ImageDelivering, status)

		resumeID := artifactTestIdentity(owner.SandboxUID, 2, 1)
		resumeCfg := fastletapi.RuntimeSandboxConfig{
			Identity: resumeID,
			Desired: fastletapi.SandboxDesiredSpec{
				Image: testOCIFullRef,
				Restore: &fastletapi.RestoreSpec{
					ManifestRef:    recorded.ManifestRef,
					ArtifactDigest: recorded.ArtifactDigest,
				},
			},
			Limits: fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"},
		}
		resolved, err := store.ResolveBoot(context.Background(), resumeCfg)
		require.NoError(t, err)

		prepDone := make(chan error, 1)
		go func() {
			_, prepErr := store.PrepareBoot(context.Background(), testVMRef(resumeID), resolved, resumeCfg)
			prepDone <- prepErr
		}()

		select {
		case prepErr := <-prepDone:
			t.Fatalf("PrepareBoot returned before PushPrepared completed (err=%v)", prepErr)
		case <-time.After(30 * time.Millisecond):
		}

		close(releasePush)
		select {
		case pubErr := <-pubErrCh:
			require.NoError(t, pubErr)
		case published := <-pubDone:
			assert.True(t, strings.HasPrefix(published.Ref, ocitemplate.Prefix))
		case <-time.After(5 * time.Second):
			t.Fatal("PublishCheckpoint did not finish")
		}

		select {
		case prepErr := <-prepDone:
			require.NoError(t, prepErr)
		case <-time.After(5 * time.Second):
			t.Fatal("PrepareBoot did not unblock after PushPrepared completed")
		}

		status, err = store.CheckProvisionalCheckpoint(recorded.ManifestRef, recorded.ArtifactDigest)
		require.NoError(t, err)
		assert.Equal(t, runtimecontract.ImageDelivered, status)
	})

	t.Run("push-failure-wakes-waiting-resume", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		h.ociPub.localConsumable = false
		pushStarted := make(chan struct{})
		releasePush := make(chan struct{})
		h.ociPub.onPush = func(_ context.Context, _ *ocitemplate.PreparedPublish) error {
			select {
			case <-pushStarted:
			default:
				close(pushStarted)
			}
			<-releasePush
			return errors.New("registry 500 push failed")
		}

		store := h.newStore(func(cfg *ArtifactStoreConfig) {
			cfg.OCIPushRetryInitial = time.Millisecond
			cfg.OCIPushRetryMax = 2 * time.Millisecond
			cfg.OCIPublishMaxDuration = 10 * time.Millisecond
		})
		owner := artifacts.CheckpointOwner{SandboxUID: "sb-nonlocal-fail", Namespace: "tenant-a"}
		artifact, _ := seedProvisionalCheckpointStaging(t, h, "snap-nonlocal-fail", owner, "", nil)

		recorded, err := store.RecordPublishing(context.Background(), artifact)
		require.NoError(t, err)

		pubErrCh := make(chan error, 1)
		go func() {
			_, pubErr := store.PublishCheckpoint(context.Background(), owner, recorded)
			pubErrCh <- pubErr
		}()
		<-pushStarted

		resumeID := artifactTestIdentity("sb-nonlocal-fail-res", 1, 1)
		resumeCfg := fastletapi.RuntimeSandboxConfig{
			Identity: resumeID,
			Desired: fastletapi.SandboxDesiredSpec{
				Image: testOCIFullRef,
				Restore: &fastletapi.RestoreSpec{
					ManifestRef:    recorded.ManifestRef,
					ArtifactDigest: recorded.ArtifactDigest,
				},
			},
			Limits: fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "1Gi"},
		}
		resolved, err := store.ResolveBoot(context.Background(), resumeCfg)
		require.NoError(t, err)

		prepErrCh := make(chan error, 1)
		go func() {
			_, prepErr := store.PrepareBoot(context.Background(), testVMRef(resumeID), resolved, resumeCfg)
			prepErrCh <- prepErr
		}()

		close(releasePush)
		require.Error(t, <-pubErrCh)

		select {
		case prepErr := <-prepErrCh:
			require.ErrorIs(t, prepErr, runtimecontract.ErrLocalArtifactUnavailable)
		case <-time.After(5 * time.Second):
			t.Fatal("waiting PrepareBoot hung after non-local provisional push failure")
		}
	})

	t.Run("restart-recovery-preserves-wait-push-gate", func(t *testing.T) {
		h := newArtifactStoreTestHarness(t)
		h.ociPub.localConsumable = false

		// Seed required local blob in cache and staged manifest index so verifyRecoveredPublishStaging passes.
		reqBlob := filepath.Join(h.stateRoot, "oci/blobs/sha256", strings.Repeat("f", 64))
		require.NoError(t, os.MkdirAll(filepath.Dir(reqBlob), 0o750))
		require.NoError(t, os.WriteFile(reqBlob, []byte("cached-blob"), 0o640))
		h.fsb.onPack = func(bundleDir string, _ []string) error {
			artDir := filepath.Join(bundleDir, "artifacts", "snapshot_snap-nonlocal-rec")
			if err := os.MkdirAll(filepath.Join(artDir, "manifest"), 0o750); err != nil {
				return err
			}
			return os.WriteFile(filepath.Join(artDir, "manifest", "index.json"), []byte(`{"schemaVersion":2}`), 0o600)
		}

		shutCtx, cancelShut := context.WithCancelCause(context.Background())
		h.ociPub.onPush = func(ctx context.Context, _ *ocitemplate.PreparedPublish) error {
			cancelShut(runtimecontract.ErrFastletShutdown)
			return ctx.Err()
		}

		store1 := h.newStore()
		owner := artifacts.CheckpointOwner{SandboxUID: "sb-nonlocal-rec", Namespace: "tenant-a"}
		artifact, _ := seedProvisionalCheckpointStaging(t, h, "snap-nonlocal-rec", owner, "", nil)

		recorded, err := store1.RecordPublishing(context.Background(), artifact)
		require.NoError(t, err)

		_, err = store1.PublishCheckpoint(shutCtx, owner, recorded)
		require.Error(t, err)

		// Verify packed_pinned persisted with ProvisionalWaitPush=true.
		rawTask, err := os.ReadFile(filepath.Join(artifact.StagingDir, publishTaskFileName))
		require.NoError(t, err)
		var persisted persistedPublishTask
		require.NoError(t, json.Unmarshal(rawTask, &persisted))
		assert.Equal(t, publishTaskStagePackedPinned, persisted.Stage)
		assert.True(t, persisted.ProvisionalWaitPush)

		// After restart, provisional checkpoint must remain ImageDelivering until resumed push succeeds.
		h.ociPub.mu.Lock()
		h.ociPub.onPush = nil
		h.ociPub.mu.Unlock()

		store2 := h.newStore()
		tasks, err := store2.RecoverPublishingTasks(context.Background())
		require.NoError(t, err)
		require.Len(t, tasks, 1)
		assert.Equal(t, recorded.ManifestRef, tasks[0].Result.ManifestRef)

		status, err := store2.CheckProvisionalCheckpoint(recorded.ManifestRef, recorded.ArtifactDigest)
		require.NoError(t, err)
		assert.Equal(t, runtimecontract.ImageDelivering, status)

		resumed, err := store2.ResumePublishingTask(context.Background(), artifact.SnapshotID)
		require.NoError(t, err)
		assert.True(t, strings.HasPrefix(resumed.ManifestRef, ocitemplate.Prefix))

		status, err = store2.CheckProvisionalCheckpoint(recorded.ManifestRef, recorded.ArtifactDigest)
		require.NoError(t, err)
		assert.Equal(t, runtimecontract.ImageDelivered, status)
	})
}
