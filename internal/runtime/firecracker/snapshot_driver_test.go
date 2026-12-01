package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/observability/observabilitytest"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	agentprotocol "fast-sandbox/internal/runtime/firecracker/agent/protocol"
)

// seedRunningSandbox writes a durable Running Sandbox state plus its
// instance rootfs, pointing the API socket at the fake VMM.
func seedRunningSandbox(t *testing.T, fixture *driverFixture, phase VMPhase) string {
	t.Helper()
	state := &SandboxState{
		Config:     fixture.sandboxSpec,
		Phase:      phase,
		APIAddress: fixture.server.socket,
		CreatedAt:  1720000000,
	}
	dir := filepath.Join(fixture.stateRoot, sandboxStateDir, state.Config.Identity.SandboxUID)
	require.NoError(t, os.MkdirAll(dir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(dir, instanceRootfsName), []byte("instance-rootfs-data"), 0o640))
	require.NoError(t, saveState(dir, state))
	return state.Config.Identity.SandboxUID
}

// snapshotAgentFake records the publication and inspects the staging set at
// call time (the driver removes staging right after).
type snapshotAgentFake struct {
	fakeAgentClient
	kind        string
	key         string
	manifest    map[string]any
	sums        string
	missingFile string
}

func (f *snapshotAgentFake) PublishImage(ctx context.Context, ref, kind, key, dir string) (PublishOutcome, error) {
	if _, err := f.fakeAgentClient.PublishImage(ctx, ref, kind, key, dir); err != nil {
		return PublishOutcome{}, err
	}
	payload, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return PublishOutcome{}, err
	}
	if err := json.Unmarshal(payload, &f.manifest); err != nil {
		return PublishOutcome{}, err
	}
	sums, err := os.ReadFile(filepath.Join(dir, "SHA256SUMS"))
	if err != nil {
		return PublishOutcome{}, err
	}
	f.sums, f.kind, f.key = string(sums), kind, key
	for _, name := range []string{"rootfs.ext4", "vmstate.snap", "memory.snap"} {
		if info, statErr := os.Stat(filepath.Join(dir, name)); statErr != nil || info.Size() == 0 {
			f.missingFile = name
			return PublishOutcome{}, errors.New("incomplete staging set: " + name)
		}
	}
	return PublishOutcome{ManifestRef: "s3://bucket/publish/0123456789abcdef/manifest.json", ArtifactDigest: "digest-" + key}, nil
}

// withSnapshotSpill points the driver at a per-test spill root.
func withSnapshotSpill(t *testing.T) string {
	t.Helper()
	spill := t.TempDir()
	t.Setenv("FAST_SANDBOX_SNAPSHOT_SPILL_DIR", spill)
	return spill
}

func TestCreateSnapshotSpillsDumpOutsideStateRoot(t *testing.T) {
	fixture, agent := newSnapshotFixture(t)
	spill := withSnapshotSpill(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)

	result, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "snap-1", TemplateName: "app-v2",
	})
	require.NoError(t, err)
	require.Equal(t, "digest-app-v2", result.ArtifactDigest)

	// The dump targeted the spill area (absolute paths in direct mode).
	require.Len(t, fixture.server.snapshotDumps, 1)
	require.Equal(t, filepath.Join(spill, "snap-1", jailedDumpVMStateName), fixture.server.snapshotDumps[0].SnapshotPath)
	require.Equal(t, filepath.Join(spill, "snap-1", jailedDumpMemoryName), fixture.server.snapshotDumps[0].MemFilePath)

	// The relocation landed the artifacts in the publish staging: the
	// agent-side manifest assembly saw all three files.
	require.Len(t, agent.manifest["files"].(map[string]any), 3)

	// The spill area is empty again and no dump leaked into the staging
	// placement the driver itself controls (staging is fully removed after
	// publication by CreateSnapshot).
	entries, readErr := os.ReadDir(spill)
	require.NoError(t, readErr)
	require.Empty(t, entries, "the per-snapshot spill directory is removed")
}

// The pause window lock covers pause/dump/resume only: the post-resume
// relocation of the spilled dump (a full memory copy) must not hold back the
// next VM of the Fastlet from pausing.
func TestCreateSnapshotRelocatesSpillOutsidePauseWindowLock(t *testing.T) {
	fixture, _ := newSnapshotFixture(t)
	withSnapshotSpill(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)
	var lockedDuringRelocation []bool
	original := relocateSpilled
	relocateSpilled = func(plan *dumpPlan, source, target string) error {
		free := snapshotMu.TryLock()
		if free {
			snapshotMu.Unlock()
		}
		lockedDuringRelocation = append(lockedDuringRelocation, !free)
		return original(plan, source, target)
	}
	t.Cleanup(func() { relocateSpilled = original })

	_, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "snap-1", TemplateName: "app-v2",
	})
	require.NoError(t, err)
	require.Equal(t, []bool{false, false}, lockedDuringRelocation, "both dump files relocate with the pause window lock released")
}

func TestCreateSnapshotFallsBackWhenSpillUnavailable(t *testing.T) {
	fixture, agent := newSnapshotFixture(t)
	// A spill root that does not exist: the capacity guard fails and the
	// dump falls back to the staging directory (legacy absolute paths).
	t.Setenv("FAST_SANDBOX_SNAPSHOT_SPILL_DIR", filepath.Join(t.TempDir(), "missing"))
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)

	_, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "snap-1", TemplateName: "app-v2",
	})
	require.NoError(t, err)
	require.Len(t, fixture.server.snapshotDumps, 1)
	require.Equal(t, filepath.Join(fixture.stateRoot, snapshotStagingDir, "snap-1", vmstateSnapshotName),
		fixture.server.snapshotDumps[0].SnapshotPath)
	require.Len(t, agent.manifest["files"].(map[string]any), 3)
}

func newSnapshotFixture(t *testing.T) (*driverFixture, *snapshotAgentFake) {
	t.Helper()
	fixture := newSnapshotDriverFixture(t)
	agent := &snapshotAgentFake{}
	fixture.driver.agentSocket = "/run/test/agent.sock"
	fixture.driver.newAgentClient = func(string) (AgentClient, error) { return agent, nil }
	return fixture, agent
}

// newSnapshotDriverFixture prepares a driver with a cached image (including
// its manifest facts) and a running fake VMM, without wiring an agent.
func newSnapshotDriverFixture(t *testing.T) *driverFixture {
	t.Helper()
	fixture := newDriverFixture(t)
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	fixture.server.running = true
	return fixture
}

func TestCreateSnapshotDumpsPublishesAndResumes(t *testing.T) {
	fixture, agent := newSnapshotFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)

	result, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "snap-1", TemplateName: "app-v2",
	})
	require.NoError(t, err)
	require.Equal(t, "snap-1", result.SnapshotID)
	require.Equal(t, "digest-app-v2", result.ArtifactDigest)
	require.Contains(t, result.ManifestRef, "s3://bucket/publish/")
	require.Greater(t, result.SizeBytes, int64(0))

	// The dump paused and resumed the VM and wrote both snapshot files.
	require.Len(t, fixture.server.snapshotDumps, 1)
	require.Equal(t, "Full", fixture.server.snapshotDumps[0].SnapshotType)
	require.True(t, fixture.server.running, "the VM must be resumed")
	require.Contains(t, fixture.server.recordedCalls(), "PATCH /vm")

	// The published manifest copies the source facts verbatim and describes
	// this dump.
	require.Equal(t, "app-v2", agent.key)
	require.Equal(t, fixture.sandboxSpec.Desired.Image,
		agent.manifest["lineage"].(map[string]any)["image"])
	machine := agent.manifest["machine"].(map[string]any)
	require.Equal(t, float64(2), machine["vcpuCount"])
	require.Equal(t, float64(1024), machine["memoryMiB"])
	require.Equal(t, float64(1), machine["rootfsSizeMiB"])
	require.Equal(t, "rootfs.img", machine["rootfsDrivePath"])
	require.Equal(t, "172.30.0.3", agent.manifest["guestNetwork"].(map[string]any)["ip"])
	require.NotContains(t, agent.manifest, "format")
	require.NotContains(t, agent.manifest, "validation")
	files := agent.manifest["files"].(map[string]any)
	require.Len(t, files, 3)
	require.Contains(t, agent.sums, "rootfs.ext4")
	require.Contains(t, agent.sums, "memory.snap")

	// Staging is removed after the publication.
	_, statErr := os.Stat(filepath.Join(fixture.stateRoot, snapshotStagingDir, "snap-1"))
	require.True(t, os.IsNotExist(statErr))
}

func TestCreateSnapshotResumesAfterFailedDump(t *testing.T) {
	fixture, agent := newSnapshotFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)
	fixture.server.mu.Lock()
	fixture.server.failSnapshot = true
	fixture.server.mu.Unlock()

	_, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "snap-1", TemplateName: "app-v2",
	})
	require.Error(t, err)
	require.True(t, fixture.server.running, "the VM must resume even after a failed dump")
	require.Empty(t, agent.fakeAgentClient.publishes, "nothing is published on failure")
	_, statErr := os.Stat(filepath.Join(fixture.stateRoot, snapshotStagingDir, "snap-1"))
	require.True(t, os.IsNotExist(statErr), "failed staging is discarded")
}

func TestCreateSnapshotRequiresRunningSandbox(t *testing.T) {
	fixture, agent := newSnapshotFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseStopped)

	_, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "snap-1", TemplateName: "app-v2",
	})
	require.ErrorIs(t, err, ErrInvalidConfig)
	require.Empty(t, agent.fakeAgentClient.publishes)
}

func TestCreateSnapshotRequiresAgentForPublication(t *testing.T) {
	fixture := newSnapshotDriverFixture(t)
	fixture.prepareCachedImage(t, fixture.sandboxSpec.Desired.Image)
	fixture.server.running = true
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)

	_, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "snap-1", TemplateName: "app-v2",
	})
	require.ErrorIs(t, err, ErrInvalidConfig)
	require.True(t, fixture.server.running, "the VM is resumed even when publication is impossible")
}

func TestCreateSnapshotRequiresSourceManifestFacts(t *testing.T) {
	fixture := newSnapshotDriverFixture(t)
	fixture.server.running = true
	// A hand-seeded cache without machine/guestNetwork facts.
	dir := filepath.Join(fixture.stateRoot, imageCacheDir, imageKey(fixture.sandboxSpec.Desired.Image))
	require.NoError(t, os.MkdirAll(dir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(dir, rootfsImageName), []byte("rootfs"), 0o640))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest.json"), []byte(`{"schemaVersion":1}`), 0o640))
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)

	_, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "snap-1", TemplateName: "app-v2",
	})
	require.ErrorIs(t, err, ErrInvalidConfig)
	require.Contains(t, err.Error(), "manifest")
}

func TestCreateSnapshotRejectsInsufficientStagingBeforePause(t *testing.T) {
	fixture, agent := newSnapshotFixture(t)
	fixture.driver.snapshotCapacityWait = 0 // no GC self-heal wait
	// An absurd memory size makes the footprint exceed any tmpdir's free
	// space without touching the disk.
	fixture.sandboxSpec.Limits.Memory = "99999Gi"
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)

	_, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "snap-1", TemplateName: "app-v2",
	})
	require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
	require.Contains(t, err.Error(), "staging needs")
	// The VM was never paused and nothing was published.
	require.True(t, fixture.server.running)
	require.Empty(t, fixture.server.snapshotDumps)
	require.Empty(t, agent.fakeAgentClient.publishes)
}

func TestCreateSnapshotReclaimsCheckpointCacheBeforePause(t *testing.T) {
	for _, test := range []struct {
		name           string
		initiallyFree  bool
		reclaimed      bool
		commandFailure bool
	}{
		{name: "space already available", initiallyFree: true},
		{name: "reclaim permits capture", reclaimed: true},
		{name: "partial recovery still sufficient", reclaimed: true, commandFailure: true},
		{name: "pinned or busy cache still insufficient", commandFailure: true},
		{name: "successful command still insufficient"},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture, agent := newSnapshotFixture(t)
			fixture.driver.snapshotCapacityWait = 100 * time.Millisecond
			sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)
			plan := dumpPlan{sandboxDir: filepath.Join(fixture.stateRoot, sandboxStateDir, sandboxID)}
			need, err := fixture.driver.dumpFootprintBytes(plan)
			require.NoError(t, err)
			cache := filepath.Join(fixture.stateRoot, "oci/blobs")
			require.NoError(t, os.MkdirAll(filepath.Join(cache, "sha256"), 0700))
			bin := t.TempDir()
			argsFile := filepath.Join(bin, "args")
			script := "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$BLOB_GC_TEST_ARGS\"\n"
			if test.commandFailure {
				script += "exit 1\n"
			}
			require.NoError(t, os.WriteFile(filepath.Join(bin, "fsb-vm"), []byte(script), 0700))
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("BLOB_GC_TEST_ARGS", argsFile)
			t.Setenv("FAST_SANDBOX_OCI_BLOB_CACHE_SIZE_BYTES", "0")
			fixture.driver.snapshotFree = func(root string) int64 {
				require.Equal(t, fixture.stateRoot, root)
				require.Empty(t, fixture.server.snapshotDumps, "capacity recovery must finish before capture")
				_, err := os.Stat(argsFile)
				if test.initiallyFree || (test.reclaimed && err == nil) {
					return need
				}
				return need - 1
			}
			_, err = fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
				SandboxID: sandboxID, SnapshotID: "snap-capacity", TemplateName: "app-v2",
			})
			if test.initiallyFree || test.reclaimed {
				require.NoError(t, err)
				require.Len(t, fixture.server.snapshotDumps, 1)
			} else {
				require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
				require.Empty(t, fixture.server.snapshotDumps)
				require.Empty(t, agent.fakeAgentClient.publishes)
			}
			require.True(t, fixture.server.running)
			if test.initiallyFree {
				require.NoFileExists(t, argsFile, "normal snapshots must not launch cache GC")
			} else {
				args, err := os.ReadFile(argsFile)
				require.NoError(t, err)
				require.Contains(t, string(args), "--blob-cache-dir\n"+cache+"\n")
				require.Contains(t, string(args), "--blob-cache-max-bytes\n0\n")
				require.Contains(t, string(args), "trim-blob-cache\n--min-free-bytes\n"+strconv.FormatInt(need, 10)+"\n")
			}
		})
	}
}

func TestDeleteSnapshotDiscardsStaging(t *testing.T) {
	fixture, _ := newSnapshotFixture(t)
	staging := filepath.Join(fixture.stateRoot, snapshotStagingDir, "snap-1")
	require.NoError(t, os.MkdirAll(staging, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(staging, "manifest.json"), []byte("{}"), 0o644))

	require.NoError(t, fixture.driver.DeleteSnapshot(context.Background(), "snap-1"))
	_, statErr := os.Stat(staging)
	require.True(t, os.IsNotExist(statErr))
	// Idempotent for unknown snapshots.
	require.NoError(t, fixture.driver.DeleteSnapshot(context.Background(), "snap-ghost"))
}

func TestCreateCheckpointPublishesWithoutTemplateIndex(t *testing.T) {
	fixture, agent := newSnapshotFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)

	result, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "ckpt-1", Kind: fastletapi.SnapshotKindCheckpoint,
	})
	require.NoError(t, err)
	require.Equal(t, agentprotocol.PublishKindCheckpoint, agent.kind,
		"the driver must send the agent-protocol kind, not the Fastlet enum string")
	require.Empty(t, agent.key, "a checkpoint publishes no template index key")
	require.Len(t, agent.manifest["files"].(map[string]any), 3)
	require.Contains(t, result.ManifestRef, "/manifest.json")
	require.NotEmpty(t, result.ArtifactDigest)
}

func TestCreateCheckpointRejectsTemplateName(t *testing.T) {
	fixture, _ := newSnapshotFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)

	_, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "ckpt-1", Kind: fastletapi.SnapshotKindCheckpoint, TemplateName: "app-v2",
	})
	require.ErrorContains(t, err, "templateName must be empty")
}

func TestAssembleSnapshotManifestPrefersCheckpointLineage(t *testing.T) {
	fixture := newSnapshotDriverFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)

	// The Sandbox is itself a resume: its durable spec carries the restore
	// reference, and the source image is NOT cached on this node.
	dir := filepath.Join(fixture.stateRoot, sandboxStateDir, sandboxID)
	state, err := loadState(dir)
	require.NoError(t, err)
	restore := &fastletapi.RestoreSpec{ManifestRef: "s3://bucket/publish/abcdef/manifest.json", ArtifactDigest: "lineage-digest"}
	state.Config.Desired.Restore = restore
	state.BootKernelSHA256 = strings.Repeat("b", 64)
	require.NoError(t, saveState(dir, state))

	cacheDir := filepath.Join(fixture.stateRoot, imageCacheDir, imageKey(artifacts.CheckpointReference(restore.ArtifactDigest)))
	require.NoError(t, os.MkdirAll(cacheDir, 0o750))
	sourceDocument := testManifestDocument(t)
	sourceDocument["kernel"].(map[string]any)["sha256"] = strings.Repeat("a", 64)
	sourceDocument["freePageReporting"] = true
	sourceDocument["guestNetwork"].(map[string]any)["ip"] = "10.0.0.2"
	sourceDocument["guestNetwork"].(map[string]any)["gateway"] = "10.0.0.1"
	sourceDocument["machine"].(map[string]any)["vcpuCount"] = 1
	sourceDocument["machine"].(map[string]any)["memoryMiB"] = 512

	lineage, err := json.Marshal(sourceDocument)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(cacheDir, "manifest.json"), lineage, 0o644))

	staging := t.TempDir()
	for _, name := range []string{"rootfs.ext4", "vmstate.snap", "memory.snap"} {
		require.NoError(t, os.WriteFile(filepath.Join(staging, name), []byte("data-"+name), 0o640))
	}
	size, err := assembleSnapshotManifest(fixture.stateRoot, fixture.driver.ociRoot(), staging, dir, fastletapi.SnapshotKindCheckpoint)
	require.NoError(t, err)
	require.Positive(t, size)

	payload, err := os.ReadFile(filepath.Join(staging, "manifest.json"))
	require.NoError(t, err)
	var document map[string]any
	require.NoError(t, json.Unmarshal(payload, &document))
	require.Equal(t, state.BootKernelSHA256, document["kernel"].(map[string]any)["sha256"])
	require.Equal(t, true, document["freePageReporting"], "checkpoints inherit guest FPR support provenance")
	require.Equal(t, "10.0.0.2", document["guestNetwork"].(map[string]any)["ip"],
		"the checkpoint lineage facts ride forward into the new checkpoint")
	require.Equal(t, fixture.sandboxSpec.Desired.Image,
		document["lineage"].(map[string]any)["image"])
}

func TestAssembleSnapshotManifestDropsInheritedEgressVaultMarker(t *testing.T) {
	fixture := newSnapshotDriverFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)

	// The Sandbox is itself a resume from a checkpoint whose manifest carries
	// an egressVault entry; this dump stages no vault file of its own.
	dir := filepath.Join(fixture.stateRoot, sandboxStateDir, sandboxID)
	state, err := loadState(dir)
	require.NoError(t, err)
	restore := &fastletapi.RestoreSpec{ManifestRef: "s3://bucket/publish/abcdef/manifest.json", ArtifactDigest: "lineage-digest"}
	state.Config.Desired.Restore = restore
	require.NoError(t, saveState(dir, state))

	cacheDir := filepath.Join(fixture.stateRoot, imageCacheDir, imageKey(artifacts.CheckpointReference(restore.ArtifactDigest)))
	require.NoError(t, os.MkdirAll(cacheDir, 0o750))
	sourceDocument := testManifestDocument(t)
	sourceDocument["guestNetwork"].(map[string]any)["ip"] = "10.0.0.2"
	sourceDocument["guestNetwork"].(map[string]any)["gateway"] = "10.0.0.1"
	sourceDocument["machine"].(map[string]any)["vcpuCount"] = 1
	sourceDocument["machine"].(map[string]any)["memoryMiB"] = 512
	sourceDocument["platform"] = map[string]any{"stateFiles": map[string]any{"vault.json": map[string]any{"sha256": artifacts.SHA256Of([]byte("stale")), "sizeBytes": 7}}}
	lineage, err := json.Marshal(sourceDocument)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(cacheDir, "manifest.json"), lineage, 0o644))

	staging := t.TempDir()
	for _, name := range []string{"rootfs.ext4", "vmstate.snap", "memory.snap"} {
		require.NoError(t, os.WriteFile(filepath.Join(staging, name), []byte("data-"+name), 0o640))
	}
	_, err = assembleSnapshotManifest(fixture.stateRoot, fixture.driver.ociRoot(), staging, dir, fastletapi.SnapshotKindCheckpoint)
	require.NoError(t, err)

	payload, err := os.ReadFile(filepath.Join(staging, "manifest.json"))
	require.NoError(t, err)
	var document map[string]any
	require.NoError(t, json.Unmarshal(payload, &document))
	require.NotContains(t, document, "egressVault",
		"a source checkpoint's vault marker must not ride forward into a vault-less dump")
}

func TestCreateSnapshotPublishesWithTemplateKind(t *testing.T) {
	fixture, agent := newSnapshotFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)

	_, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "snap-1", Kind: fastletapi.SnapshotKindTemplate, TemplateName: "app-v2",
	})
	require.NoError(t, err)
	require.Equal(t, agentprotocol.PublishKindTemplate, agent.kind)
	require.Equal(t, "app-v2", agent.key)
}

func TestCreateSnapshotDefaultsToTemplateKind(t *testing.T) {
	fixture, agent := newSnapshotFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)

	_, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "snap-1", TemplateName: "app-v2",
	})
	require.NoError(t, err)
	require.Equal(t, agentprotocol.PublishKindTemplate, agent.kind)
}

func TestCreateCheckpointCommitsNodeLocalCache(t *testing.T) {
	fixture, _ := newSnapshotFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)

	result, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "ckpt-1", Kind: fastletapi.SnapshotKindCheckpoint,
	})
	require.NoError(t, err)

	// The published set is addressable locally under the canonical checkpoint
	// reference, so a resume on this node restores without a store pull.
	reference := artifacts.CheckpointReference(result.ArtifactDigest)
	require.NoError(t, verifyRestorableImage(fixture.stateRoot, reference))
	_, statErr := os.Stat(filepath.Join(fixture.stateRoot, imageCacheDir, imageKey(reference), rootfsImageName))
	require.NoError(t, statErr, "checkpoint cache entry missing its rootfs")
	_, statErr = os.Stat(filepath.Join(fixture.stateRoot, snapshotStagingDir, "ckpt-1"))
	require.True(t, os.IsNotExist(statErr), "staging must be consumed by the cache commit")
}

func TestCreateTemplateSnapshotCommitsTemplateCacheNotCheckpointCache(t *testing.T) {
	fixture, _ := newSnapshotFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)

	result, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "snap-1", TemplateName: "app-v2",
	})
	require.NoError(t, err)
	// Template snapshots commit under TemplateName (issue #57), never under
	// the checkpoint reference.
	reference := artifacts.CheckpointReference(result.ArtifactDigest)
	require.ErrorIs(t, verifyRestorableImage(fixture.stateRoot, reference), ErrImageNotReady)
	require.NoError(t, verifyDeliveredImage(fixture.stateRoot, "app-v2", true))
	for _, name := range []string{rootfsImageName, vmstateSnapshotName, memorySnapshotName, snapshotManifestName} {
		_, statErr := os.Stat(filepath.Join(fixture.stateRoot, imageCacheDir, imageKey("app-v2"), name))
		require.NoError(t, statErr, "template cache entry missing %s", name)
	}
	_, statErr := os.Stat(filepath.Join(fixture.stateRoot, snapshotStagingDir, "snap-1"))
	require.True(t, os.IsNotExist(statErr), "staging must be consumed by the cache commit")
}

func TestCommitSnapshotCacheFullTemplatePrewarmsAndGuardsConflicts(t *testing.T) {
	root := t.TempDir()
	driver := &Driver{
		config:        firecrackerConfigForTest(t, root),
		imageUseCount: make(map[string]int64),
	}
	templateName := "full-template-v1"
	staging := filepath.Join(root, snapshotStagingDir, "snap-full-1")
	require.NoError(t, os.MkdirAll(staging, 0o750))

	rootfs := []byte("full-rootfs-bytes")
	vmstate := []byte("full-vmstate-bytes")
	memory := []byte("full-memory-bytes")
	policy := []byte(`{"version":1}`)
	manifest := artifacts.VMManifest{
		SchemaVersion: artifacts.VMManifestVersion,
		Runtime:       "firecracker",
		Machine:       artifacts.VMMachine{VCPUCount: 1, MemoryMiB: 256, RootfsSizeMiB: 1, RootfsDriveID: "rootfs", RootfsDrivePath: "rootfs.img"},
		Kernel:        artifacts.VMKernel{Version: "6.1.177"},
		Compatibility: artifacts.SnapshotCompatibility{CPUArch: "x86_64", CPUTemplate: artifacts.CPUTemplateT2, FirecrackerVersion: "1.16.1"},
		Platform: &artifacts.VMPlatform{
			StateFiles: map[string]artifacts.ManifestFile{
				policyBundleName: {SHA256: artifacts.SHA256Of(policy), SizeBytes: int64(len(policy))},
			},
		},
		Files: map[string]artifacts.ManifestFile{
			publishedRootfsName: {SHA256: artifacts.SHA256Of(rootfs), SizeBytes: int64(len(rootfs))},
			vmstateSnapshotName: {SHA256: artifacts.SHA256Of(vmstate), SizeBytes: int64(len(vmstate))},
			memorySnapshotName:  {SHA256: artifacts.SHA256Of(memory), SizeBytes: int64(len(memory))},
		},
	}
	payload, err := artifacts.MarshalVMManifest(manifest)
	require.NoError(t, err)
	digest := artifacts.SHA256Of(payload)
	require.NoError(t, os.WriteFile(filepath.Join(staging, publishedRootfsName), rootfs, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(staging, vmstateSnapshotName), vmstate, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(staging, memorySnapshotName), memory, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(staging, policyBundleName), policy, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(staging, snapshotManifestName), payload, 0o600))

	require.NoError(t, driver.commitSnapshotCache(templateName, digest, staging, true, nil))
	require.NoError(t, verifyDeliveredImage(root, templateName, true))
	require.Equal(t, int64(1), driver.imageUseCount[imageKey(templateName)])

	// Concurrent replay with the same manifest digest succeeds idempotently.
	stagingReplay := filepath.Join(root, snapshotStagingDir, "snap-full-replay")
	require.NoError(t, os.MkdirAll(stagingReplay, 0o750))
	require.NoError(t, driver.commitSnapshotCache(templateName, digest, stagingReplay, true, nil))
	require.Equal(t, int64(2), driver.imageUseCount[imageKey(templateName)])

	// A conflicting rebuild under the same templateName fails best-effort
	// without disturbing the existing cache entry.
	stagingConflict := filepath.Join(root, snapshotStagingDir, "snap-full-conflict")
	require.NoError(t, os.MkdirAll(stagingConflict, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(stagingConflict, publishedRootfsName), []byte("newer-rootfs"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(stagingConflict, vmstateSnapshotName), vmstate, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(stagingConflict, memorySnapshotName), memory, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(stagingConflict, snapshotManifestName), payload, 0o600))
	require.Error(t, driver.commitSnapshotCache(templateName, "different-digest", stagingConflict, true, nil))
	gotRootfs, err := os.ReadFile(filepath.Join(root, imageCacheDir, imageKey(templateName), rootfsImageName))
	require.NoError(t, err)
	require.Equal(t, rootfs, gotRootfs)
}

// TestRecoverAndGCReclaimInterruptedSnapshotCacheStaging covers an exit after
// moving rootfs.img into images/.staging-* and before the final directory
// rename: both startup recovery and image GC must reclaim orphaned staging
// entries while leaving entries held by active writers untouched.
func TestRecoverAndGCReclaimInterruptedSnapshotCacheStaging(t *testing.T) {
	root := t.TempDir()
	imagesRoot := filepath.Join(root, imageCacheDir)
	driver := &Driver{config: firecrackerConfigForTest(t, root)}

	// Simulate an active writer holding its staging lock after moving rootfs.img.
	activeDir, releaseActive, err := acquireSnapshotCacheStaging(imagesRoot, "active-snap")
	require.NoError(t, err)
	defer func() {
		_ = os.RemoveAll(activeDir)
		releaseActive()
	}()
	require.NoError(t, os.WriteFile(filepath.Join(activeDir, rootfsImageName), []byte("active-rootfs"), 0o600))

	// Simulate a crashed writer: rootfs.img was moved into images/.staging-*
	// before the final rename, then the process exited (lock released without
	// deferred directory/lock cleanup).
	crashedRecoveryDir := filepath.Join(imagesRoot, snapshotCacheStagingPrefix+"crashed-recovery")
	require.NoError(t, os.MkdirAll(crashedRecoveryDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(crashedRecoveryDir, rootfsImageName), []byte("orphaned-rootfs"), 0o600))
	crashedRecoveryLock := crashedRecoveryDir + snapshotCacheLockSuffix
	require.NoError(t, os.WriteFile(crashedRecoveryLock, nil, 0o600))

	// Simulate an active legacy Fastlet (mixed-version rollout) staging under
	// images/.staging-* without a companion .lock file: neither recovery nor GC
	// may synthesize a lock file or remove it.
	legacyDir := filepath.Join(imagesRoot, snapshotCacheStagingPrefix+"legacy-fastlet")
	require.NoError(t, os.MkdirAll(legacyDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(legacyDir, rootfsImageName), []byte("legacy-rootfs"), 0o600))

	// Startup recovery reclaims the orphaned entry and preserves both the
	// active lock holder and the lockless legacy staging directory.
	require.NoError(t, driver.RecoverRuntimeResources(context.Background(), nil, nil))
	require.NoDirExists(t, crashedRecoveryDir)
	require.NoFileExists(t, crashedRecoveryLock)
	require.FileExists(t, filepath.Join(activeDir, rootfsImageName))
	require.FileExists(t, filepath.Join(legacyDir, rootfsImageName))
	require.NoFileExists(t, legacyDir+snapshotCacheLockSuffix)

	// Image GC also reclaims an orphaned staging entry while skipping both the
	// active writer and the lockless legacy directory.
	crashedGCDir := filepath.Join(imagesRoot, snapshotCacheStagingPrefix+"crashed-gc")
	require.NoError(t, os.MkdirAll(crashedGCDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(crashedGCDir, rootfsImageName), []byte("orphaned-gc-rootfs"), 0o600))
	crashedGCLock := crashedGCDir + snapshotCacheLockSuffix
	require.NoError(t, os.WriteFile(crashedGCLock, nil, 0o600))

	_, err = garbageCollectImages(root, defaultImageCacheLimitBytes, nil)
	require.NoError(t, err)
	require.NoDirExists(t, crashedGCDir)
	require.NoFileExists(t, crashedGCLock)
	require.FileExists(t, filepath.Join(activeDir, rootfsImageName))
	require.FileExists(t, filepath.Join(legacyDir, rootfsImageName))
	require.NoFileExists(t, legacyDir+snapshotCacheLockSuffix)
}

// fakeStateMover plays the Handler side of the state transfers: a successful
// export writes the per-kind payload to the driver-provided bundle path (as
// the egress copy would); imports record the handed-over path. A kind with
// no staged payload exports nothing (the "subject held no state of this
// kind" answer).
type fakeStateMover struct {
	mu              sync.Mutex
	exportData      map[runtimecontract.StateKind][]byte
	exportErr       error
	exportErrByKind map[runtimecontract.StateKind]error
	exportCalls     []string
	imports         []string
}

// fakeTemplateCapableMover wraps a fakeStateMover with the template-carry
// capability — the driver probes that capability by interface, so wrap only
// the tests that exercise template carry.
type fakeTemplateCapableMover struct {
	*fakeStateMover
	tmu             sync.Mutex
	templateExports []string
	templateImports []string
}

func (f *fakeTemplateCapableMover) ExportTemplateState(_ context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error {
	f.tmu.Lock()
	f.templateExports = append(f.templateExports, sandboxUID+":"+string(kind)+":"+bundlePath)
	f.tmu.Unlock()
	return f.ExportState(context.Background(), sandboxUID, kind, bundlePath)
}

func (f *fakeTemplateCapableMover) ImportTemplateState(_ context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error {
	f.tmu.Lock()
	f.templateImports = append(f.templateImports, sandboxUID+":"+string(kind)+":"+bundlePath)
	f.tmu.Unlock()
	return nil
}

func (f *fakeTemplateCapableMover) snapshotTemplate() ([]string, []string) {
	f.tmu.Lock()
	defer f.tmu.Unlock()
	return append([]string(nil), f.templateExports...), append([]string(nil), f.templateImports...)
}

func (f *fakeStateMover) ExportState(_ context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.exportCalls = append(f.exportCalls, sandboxUID+":"+string(kind)+":"+bundlePath)
	if err, ok := f.exportErrByKind[kind]; ok {
		return err
	}
	if f.exportErr != nil {
		return f.exportErr
	}
	if data, ok := f.exportData[kind]; ok {
		return os.WriteFile(bundlePath, data, 0o600)
	}
	return nil
}

func (f *fakeStateMover) ImportState(_ context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.imports = append(f.imports, sandboxUID+":"+string(kind)+":"+bundlePath)
	return nil
}

func (f *fakeStateMover) snapshot() ([]string, []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.exportCalls...), append([]string(nil), f.imports...)
}

// vaultMoverWith stages vault content; policyMoverWith stages policy content.
func vaultMoverWith(data []byte) *fakeStateMover {
	return &fakeStateMover{exportData: map[runtimecontract.StateKind][]byte{runtimecontract.StateKindVault: data}}
}

func policyMoverWith(data []byte) *fakeStateMover {
	return &fakeStateMover{exportData: map[runtimecontract.StateKind][]byte{runtimecontract.StateKindPolicy: data}}
}

func TestCreateCheckpointStagesAndPublishesVaultBundle(t *testing.T) {
	fixture, agent := newSnapshotFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)
	mover := vaultMoverWith([]byte(`{"v":1,"revision":3,"vault":{"token":"t"}}`))
	fixture.driver.SetStateMover(mover)

	result, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "ckpt-1", Kind: fastletapi.SnapshotKindCheckpoint,
	})
	require.NoError(t, err)

	// The staged vault file rides the manifest file list, SHA256SUMS, and the
	// egressVault marker.
	files := agent.manifest["files"].(map[string]any)
	require.Len(t, files, 3)
	files = agent.manifest["platform"].(map[string]any)["stateFiles"].(map[string]any)
	require.Contains(t, files, "vault.json")
	require.Contains(t, files, "vault.json")
	require.NotContains(t, agent.manifest, "egressVault")
	require.Contains(t, agent.sums, "vault.json")

	// The node-local cache commit carries the vault file next to the
	// snapshot files, so a same-node restore imports it before the data
	// plane becomes ready.
	reference := artifacts.CheckpointReference(result.ArtifactDigest)
	cached, statErr := os.Stat(filepath.Join(fixture.stateRoot, imageCacheDir, imageKey(reference), "vault.json"))
	require.NoError(t, statErr)
	require.Equal(t, int64(len(mover.exportData[runtimecontract.StateKindVault])), cached.Size())
}

func TestCreateCheckpointWithoutVaultStagesNothing(t *testing.T) {
	fixture, agent := newSnapshotFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)
	fixture.driver.SetStateMover(&fakeStateMover{})

	_, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "ckpt-1", Kind: fastletapi.SnapshotKindCheckpoint,
	})
	require.NoError(t, err)
	require.Len(t, agent.manifest["files"].(map[string]any), 3, "ErrVaultAbsent stages no vault file")
	require.NotContains(t, agent.manifest, "egressVault")
}

func TestCreateCheckpointFailsWhenVaultExportFails(t *testing.T) {
	fixture, _ := newSnapshotFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)
	fixture.driver.SetStateMover(&fakeStateMover{exportErr: errors.New("handler unreachable")})

	_, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "ckpt-1", Kind: fastletapi.SnapshotKindCheckpoint,
	})
	require.ErrorContains(t, err, "export egress vault")
	// The control plane only releases the runtime after the checkpoint is
	// durable, so a failed export leaves the egress-local vault intact for
	// the retry — assert the staging set was discarded without publishing.
	_, statErr := os.Stat(filepath.Join(fixture.stateRoot, snapshotStagingDir, "ckpt-1"))
	require.True(t, os.IsNotExist(statErr))
}

func TestCreateTemplateSnapshotNeverExportsVault(t *testing.T) {
	fixture, agent := newSnapshotFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)
	mover := vaultMoverWith([]byte(`{"secret":true}`))
	fixture.driver.SetStateMover(mover)

	_, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "snap-1", Kind: fastletapi.SnapshotKindTemplate, TemplateName: "app-v2",
	})
	require.NoError(t, err)
	exports, _ := mover.snapshot()
	require.Empty(t, exports, "a template exports neither state kind: the vault would leak credentials, the policy export would seal the source")
	require.Len(t, agent.manifest["files"].(map[string]any), 3)
	require.NotContains(t, agent.manifest, "egressVault")
}

// The recorded policy rides CHECKPOINT bundles only. A template snapshot
// must not export it: the export seals the subject on the egress (relay
// CRUD answers 409 until an import), and a template's completion path
// never imports — the still-running source would lose policy CRUD forever.
func TestCreateTemplateSnapshotNeverExportsPolicy(t *testing.T) {
	fixture, agent := newSnapshotFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)
	mover := policyMoverWith([]byte(`{"defaultAction":"allow"}`))
	fixture.driver.SetStateMover(mover)

	_, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "snap-1", Kind: fastletapi.SnapshotKindTemplate, TemplateName: "app-v2",
	})
	require.NoError(t, err)
	exports, _ := mover.snapshot()
	for _, call := range exports {
		require.NotContains(t, call, "policy:", "a template export would seal the still-running source")
	}
	require.Len(t, agent.manifest["files"].(map[string]any), 3)
	require.NotContains(t, agent.manifest["files"], "policy.json")
}

// A staged policy file rides the checkpoint cache commit like the vault file.
func TestCreateCheckpointStagesPolicyIntoNodeLocalCache(t *testing.T) {
	fixture, _ := newSnapshotFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)
	policy := []byte(`{"defaultAction":"deny"}`)
	fixture.driver.SetStateMover(policyMoverWith(policy))

	result, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "ckpt-1", Kind: fastletapi.SnapshotKindCheckpoint,
	})
	require.NoError(t, err)
	reference := artifacts.CheckpointReference(result.ArtifactDigest)
	cached, statErr := os.Stat(filepath.Join(fixture.stateRoot, imageCacheDir, imageKey(reference), "policy.json"))
	require.NoError(t, statErr)
	require.Equal(t, int64(len(policy)), cached.Size())
}

func TestCreateCheckpointFailsWhenPolicyExportFails(t *testing.T) {
	fixture, agent := newSnapshotFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)
	mover := &fakeStateMover{exportErrByKind: map[runtimecontract.StateKind]error{
		runtimecontract.StateKindPolicy: errors.New("handler unreachable"),
	}}
	fixture.driver.SetStateMover(mover)

	_, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "ckpt-1", Kind: fastletapi.SnapshotKindCheckpoint,
	})
	require.ErrorContains(t, err, "export egress policy")
	require.Empty(t, agent.fakeAgentClient.publishes, "nothing is published on a failed export")
	_, statErr := os.Stat(filepath.Join(fixture.stateRoot, snapshotStagingDir, "ckpt-1"))
	require.True(t, os.IsNotExist(statErr), "failed staging is discarded")
}

// writeCheckpointManifest writes a committed checkpoint manifest with an
// egressVault entry describing content.
func writeCheckpointManifest(t *testing.T, dir string, content []byte, withMarker bool) {
	t.Helper()
	document := testManifestDocument(t)
	if withMarker {
		document["platform"] = map[string]any{"stateFiles": map[string]any{"vault.json": map[string]any{"sha256": artifacts.SHA256Of(content), "sizeBytes": len(content)}}}
	}
	payload, err := json.Marshal(document)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, snapshotManifestName), payload, 0o644))
}

// writeSnapshotManifestWithFiles writes a committed manifest whose files
// list carries the given entries (name -> content).
func writeSnapshotManifestWithFiles(t *testing.T, dir string, entries map[string][]byte) {
	t.Helper()
	files := map[string]any{}
	for name, content := range entries {
		files[name] = map[string]any{"sha256": artifacts.SHA256Of(content), "sizeBytes": len(content)}
	}
	document := testManifestDocument(t)
	document["platform"] = map[string]any{"stateFiles": files}
	payload, err := json.Marshal(document)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, snapshotManifestName), payload, 0o644))
}

func TestImportRestoreVaultDeliversBundleBeforeDataPlane(t *testing.T) {
	fixture := newSnapshotDriverFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)
	mover := &fakeStateMover{}
	fixture.driver.SetStateMover(mover)

	restore := &fastletapi.RestoreSpec{ManifestRef: "s3://bucket/publish/abcdef/manifest.json", ArtifactDigest: "digest"}
	cacheDir := t.TempDir()
	vmstatePath := filepath.Join(cacheDir, vmstateSnapshotName)
	require.NoError(t, os.WriteFile(vmstatePath, []byte("vmstate"), 0o600))
	vaultContent := []byte(`{"vault":true}`)

	// A resumed checkpoint whose bundle carries a provenance-verified vault
	// file: the import hands the exact bundle path to the mover.
	require.NoError(t, os.WriteFile(filepath.Join(cacheDir, vaultBundleName), vaultContent, 0o600))
	writeCheckpointManifest(t, cacheDir, vaultContent, true)
	spec := fixture.sandboxSpec.Desired
	spec.Restore = restore
	fixture.driver.importRestoreVault(context.Background(), spec, "checkpoint:sha256:digest", vmstatePath, sandboxID)
	exports, imports := mover.snapshot()
	require.Empty(t, exports)
	require.Equal(t, []string{sandboxID + ":vault:" + filepath.Join(cacheDir, vaultBundleName)}, imports)

	// A manifest without the egressVault marker never authorizes a delivery,
	// and neither does a digest or size mismatch: unverified credential
	// bytes are never handed to egress.
	mover.imports = nil
	writeCheckpointManifest(t, cacheDir, vaultContent, false)
	fixture.driver.importRestoreVault(context.Background(), spec, "checkpoint:sha256:digest", vmstatePath, sandboxID)
	_, imports = mover.snapshot()
	require.Empty(t, imports)

	mover.imports = nil
	writeCheckpointManifest(t, cacheDir, []byte(`{"vault":"other"}`), true)
	fixture.driver.importRestoreVault(context.Background(), spec, "checkpoint:sha256:digest", vmstatePath, sandboxID)
	_, imports = mover.snapshot()
	require.Empty(t, imports)

	mover.imports = nil
	writeCheckpointManifest(t, cacheDir, vaultContent, true)
	require.NoError(t, os.WriteFile(filepath.Join(cacheDir, vaultBundleName), append(vaultContent, []byte("x")...), 0o600))
	fixture.driver.importRestoreVault(context.Background(), spec, "checkpoint:sha256:digest", vmstatePath, sandboxID)
	_, imports = mover.snapshot()
	require.Empty(t, imports)

	// A manifest that authorizes a vault whose bundle file went missing is a
	// loud degradation, never a silent skip.
	mover.imports = nil
	writeCheckpointManifest(t, cacheDir, vaultContent, true)
	require.NoError(t, os.Remove(filepath.Join(cacheDir, vaultBundleName)))
	fixture.driver.importRestoreVault(context.Background(), spec, "checkpoint:sha256:digest", vmstatePath, sandboxID)
	_, imports = mover.snapshot()
	require.Empty(t, imports)

	// A bundle without a manifest-listed vault imports nothing (vault-less
	// checkpoints).
	mover.imports = nil
	writeCheckpointManifest(t, cacheDir, vaultContent, false)
	fixture.driver.importRestoreVault(context.Background(), spec, "checkpoint:sha256:digest", vmstatePath, sandboxID)
	_, imports = mover.snapshot()
	require.Empty(t, imports)

	// A fresh boot never imports.
	spec.Restore = nil
	fixture.driver.importRestoreVault(context.Background(), spec, "app-v1", vmstatePath, sandboxID)
	_, imports = mover.snapshot()
	require.Empty(t, imports)
}

// The recorded-policy import mirrors the vault's provenance gating, with the
// manifest's policy.json files entry as the authorization.
func TestImportRestorePolicyDeliversBundleBeforeDataPlane(t *testing.T) {
	fixture := newSnapshotDriverFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)
	mover := &fakeStateMover{}
	fixture.driver.SetStateMover(mover)

	fixture.sandboxSpec.Desired.Restore = &fastletapi.RestoreSpec{ManifestRef: "s3://bucket/publish/abcdef/manifest.json", ArtifactDigest: "digest"}
	cacheDir := t.TempDir()
	vmstatePath := filepath.Join(cacheDir, vmstateSnapshotName)
	require.NoError(t, os.WriteFile(vmstatePath, []byte("vmstate"), 0o600))
	policyContent := []byte(`{"egress":[{"action":"allow","target":"example.com"}],"defaultAction":"deny"}`)

	importPolicy := func() []string {
		fixture.driver.importRestorePolicy(context.Background(),
			fixture.sandboxSpec.Desired, "checkpoint:sha256:digest", vmstatePath, sandboxID)
		_, imports := mover.snapshot()
		return imports
	}

	// A provenance-verified policy file is imported: the record lands before
	// the data plane becomes ready and stays authoritative over the
	// SET_BINDING replay.
	require.NoError(t, os.WriteFile(filepath.Join(cacheDir, policyBundleName), policyContent, 0o600))
	writeSnapshotManifestWithFiles(t, cacheDir, map[string][]byte{"policy.json": policyContent})
	require.Equal(t,
		[]string{sandboxID + ":policy:" + filepath.Join(cacheDir, policyBundleName)}, importPolicy())

	// A manifest without the policy.json entry authorizes nothing — the
	// restored subject keeps the bootstrap binding policy.
	mover.mu.Lock()
	mover.imports = nil
	mover.mu.Unlock()
	writeSnapshotManifestWithFiles(t, cacheDir, map[string][]byte{"rootfs.ext4": []byte("x")})
	require.Empty(t, importPolicy())

	// Digest mismatch: never delivered.
	mover.mu.Lock()
	mover.imports = nil
	mover.mu.Unlock()
	writeSnapshotManifestWithFiles(t, cacheDir, map[string][]byte{"policy.json": []byte(`{"defaultAction":"deny"}`)})
	require.Empty(t, importPolicy())

	// Size mismatch: never delivered.
	mover.mu.Lock()
	mover.imports = nil
	mover.mu.Unlock()
	writeSnapshotManifestWithFiles(t, cacheDir, map[string][]byte{"policy.json": policyContent})
	require.NoError(t, os.WriteFile(filepath.Join(cacheDir, policyBundleName), append(policyContent, 'x'), 0o600))
	require.Empty(t, importPolicy())

	// Over-size bundle (beyond the ≈1 MiB bound): never delivered, even with
	// a matching manifest entry.
	mover.mu.Lock()
	mover.imports = nil
	mover.mu.Unlock()
	huge := make([]byte, maxPolicyBundleBytes+1)
	writeSnapshotManifestWithFiles(t, cacheDir, map[string][]byte{"policy.json": huge})
	require.NoError(t, os.WriteFile(filepath.Join(cacheDir, policyBundleName), huge, 0o600))
	require.Empty(t, importPolicy())

	// An authorized-but-missing file is a loud degradation, never a silent
	// skip (it imports nothing either way).
	mover.mu.Lock()
	mover.imports = nil
	mover.mu.Unlock()
	writeSnapshotManifestWithFiles(t, cacheDir, map[string][]byte{"policy.json": policyContent})
	require.NoError(t, os.Remove(filepath.Join(cacheDir, policyBundleName)))
	require.Empty(t, importPolicy())

	// A fresh boot never imports.
	mover.mu.Lock()
	mover.imports = nil
	mover.mu.Unlock()
	spec := fixture.sandboxSpec.Desired
	spec.Restore = nil
	fixture.driver.importRestorePolicy(context.Background(), spec, "app-v1", vmstatePath, sandboxID)
	_, imports := mover.snapshot()
	require.Empty(t, imports)
}

// A capability-carrying mover stages BOTH state files into the template
// bundle seal-free (the snapshot is a complete capture).
func TestCreateTemplateSnapshotStagesSealFreeState(t *testing.T) {
	fixture, agent := newSnapshotFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)
	mover := &fakeTemplateCapableMover{fakeStateMover: &fakeStateMover{
		exportData: map[runtimecontract.StateKind][]byte{
			runtimecontract.StateKindVault:  []byte(`{"v":1,"policy":{},"sealed":false}`),
			runtimecontract.StateKindPolicy: []byte(`{"v":1,"policy":{"defaultAction":"allow"}}`),
		},
	}}
	fixture.driver.SetStateMover(mover)

	_, err := fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "snap-1", Kind: fastletapi.SnapshotKindTemplate, TemplateName: "app-v2",
	})
	require.NoError(t, err)

	exports, _ := mover.snapshotTemplate()
	require.Len(t, exports, 2, "vault and policy both ride the template bundle")
	joined := strings.Join(exports, "\n")
	require.Contains(t, joined, "vault.json")
	require.Contains(t, joined, "policy.json")

	files := agent.manifest["files"].(map[string]any)
	require.Len(t, files, 3)
	files = agent.manifest["platform"].(map[string]any)["stateFiles"].(map[string]any)
	require.Len(t, files, 2)
	require.Contains(t, files, "vault.json")
	require.Contains(t, files, "policy.json")
	require.Contains(t, agent.sums, "vault.json")
	require.Contains(t, agent.sums, "policy.json")
}

// importTemplateCarry hands manifest-provenanced template state to the
// mover for a fresh boot's first registration; restores take the restore
// import path instead.
func TestImportTemplateCarry(t *testing.T) {
	fixture := newSnapshotDriverFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)
	mover := &fakeTemplateCapableMover{fakeStateMover: &fakeStateMover{}}
	fixture.driver.SetStateMover(mover)

	vaultContent := []byte(`{"v":1,"vault":true}`)
	policyContent := []byte(`{"v":1,"policy":{"defaultAction":"allow"}}`)
	cacheDir := filepath.Join(fixture.stateRoot, imageCacheDir, imageKey(fixture.sandboxSpec.Desired.Image))
	require.NoError(t, os.MkdirAll(cacheDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(cacheDir, vaultBundleName), vaultContent, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(cacheDir, policyBundleName), policyContent, 0o600))
	document := testManifestDocument(t)
	document["platform"] = map[string]any{"stateFiles": map[string]any{
		"vault.json":  map[string]any{"sha256": artifacts.SHA256Of(vaultContent), "sizeBytes": len(vaultContent)},
		"policy.json": map[string]any{"sha256": artifacts.SHA256Of(policyContent), "sizeBytes": len(policyContent)},
	}}
	payload, err := json.Marshal(document)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(cacheDir, snapshotManifestName), payload, 0o644))

	spec := fixture.sandboxSpec.Desired // fresh boot from the fixture image
	fixture.driver.importTemplateCarry(context.Background(), spec, spec.Image, cacheDir, sandboxID)
	_, imports := mover.snapshotTemplate()
	require.Len(t, imports, 2, "vault and policy both land for the clone's first registration")

	// A restore takes the restore-import path instead.
	spec.Restore = &fastletapi.RestoreSpec{ManifestRef: "s3://bucket/manifest.json", ArtifactDigest: "d"}
	fixture.driver.importTemplateCarry(context.Background(), spec, "checkpoint:sha256:d", cacheDir, sandboxID)
	_, imports = mover.snapshotTemplate()
	require.Len(t, imports, 2, "the restore path never routes through the template carry")
}

// A template bundle without state files (or without a mover capability) is
// a silent no-op: the clone degrades to the CRD seed.
func TestImportTemplateCarryAbsent(t *testing.T) {
	fixture := newSnapshotDriverFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)
	mover := &fakeStateMover{} // no template-carry capability
	fixture.driver.SetStateMover(mover)

	cacheDir := filepath.Join(fixture.stateRoot, imageCacheDir, imageKey(fixture.sandboxSpec.Desired.Image))
	require.NoError(t, os.MkdirAll(cacheDir, 0o750))
	payload, err := json.Marshal(map[string]any{"schemaVersion": 1, "files": map[string]any{}})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(cacheDir, snapshotManifestName), payload, 0o644))

	spec := fixture.sandboxSpec.Desired
	fixture.driver.importTemplateCarry(context.Background(), spec, spec.Image, cacheDir, sandboxID)
	_, imports := mover.snapshot()
	require.Empty(t, imports, "a mover without the template-carry capability is never invoked")
}

func TestSnapshotStagingRecoveryBeforeRetryAndDelete(t *testing.T) {
	for _, operation := range []string{"retry", "delete"} {
		for _, failed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/fail=%t", operation, failed), func(t *testing.T) {
				fixture := newDriverFixture(t)
				require.NoError(t, os.MkdirAll(filepath.Join(fixture.driver.config.StateRoot, sandboxStateDir, fixture.sandboxSpec.Identity.SandboxUID), 0750))
				require.NoError(t, saveState(filepath.Join(fixture.driver.config.StateRoot, sandboxStateDir, fixture.sandboxSpec.Identity.SandboxUID), &SandboxState{Config: fixture.sandboxSpec, Phase: PhaseStopped}))
				staging := filepath.Join(fixture.driver.config.StateRoot, snapshotStagingDir, "snap-1")
				require.NoError(t, os.MkdirAll(staging, 0750))
				marker := filepath.Join(staging, ".pack-resources-active")
				require.NoError(t, os.WriteFile(marker, []byte("retained"), 0600))
				bin := t.TempDir()
				t.Setenv("TEST_PACK_STAGING", staging)
				t.Setenv("TEST_PACK_FAIL", strconv.FormatBool(failed))
				require.NoError(t, os.WriteFile(filepath.Join(bin, "fsb-vm"), []byte(`#!/bin/sh
set -eu
test -f "$TEST_PACK_STAGING/.pack-resources-active"
printf '%s\n' "$@" > "$TEST_PACK_STAGING/arguments"
if [ "$TEST_PACK_FAIL" = true ]; then exit 7; fi
rm "$TEST_PACK_STAGING/.pack-resources-active"
touch "$TEST_PACK_STAGING/cleaned"
`), 0755))
				t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
				var err error
				if operation == "delete" {
					err = fixture.driver.DeleteSnapshot(context.Background(), "snap-1")
				} else {
					// Invalid live state makes the snapshot fail after stale staging recovery.
					_, err = fixture.driver.CreateSnapshot(context.Background(), &runtimecontract.SnapshotInput{SandboxID: fixture.sandboxSpec.Identity.SandboxUID, SnapshotID: "snap-1", Kind: fastletapi.SnapshotKindCheckpoint})
				}
				if failed {
					require.ErrorContains(t, err, "recover checkpoint pack resources")
					require.FileExists(t, marker)
					raw, readErr := os.ReadFile(filepath.Join(staging, "arguments"))
					require.NoError(t, readErr)
					require.Contains(t, string(raw), "cleanup-pack\n--bundle-dir\n"+staging)
				} else {
					if operation == "delete" {
						require.NoError(t, err)
					}
					require.NoDirExists(t, staging)
				}
			})
		}
	}
}

func TestCreateSnapshotRecordsStageAndPublishSpans(t *testing.T) {
	spans := observabilitytest.Install(t)
	fixture, _ := newSnapshotFixture(t)
	// Seed a masked CPU template so manifest validation succeeds on darwin hosts where HostCPUIdentity is empty.
	manifestPath := cachedManifestPath(fixture.stateRoot, fixture.sandboxSpec.Desired.Image)
	raw, err := os.ReadFile(manifestPath)
	require.NoError(t, err)
	var doc map[string]any
	require.NoError(t, json.Unmarshal(raw, &doc))
	doc["compatibility"].(map[string]any)["cpuTemplate"] = "T2"
	updated, err := json.Marshal(doc)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(manifestPath, updated, 0o600))
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)

	ctx, caller := observability.Start(t.Context(), "fastlet.snapshot.worker")
	_, err = fixture.driver.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{
		SandboxID: sandboxID, SnapshotID: "snap-trace", TemplateName: "app-v2",
		Identity: &fixture.sandboxSpec.Identity,
	})
	caller.End()
	require.NoError(t, err)

	traceID := caller.SpanContext().TraceID()
	for _, name := range []string{
		"fastlet.firecracker.snapshot.dump",
		"fastlet.firecracker.snapshot.state_export",
		"fastlet.firecracker.snapshot.manifest_assemble",
	} {
		recorded := spans.Named(name)
		require.Len(t, recorded, 1, "expected one %s span", name)
		require.Equal(t, traceID, recorded[0].SpanContext().TraceID(), "%s must stay on snapshot trace", name)
		require.Equal(t, caller.SpanContext().SpanID(), recorded[0].Parent().SpanID(), "%s must nest directly under fastlet.snapshot.worker", name)
	}
	for _, removed := range []string{
		"fastlet.firecracker.snapshot",
		"fastlet.firecracker.snapshot.capacity_check",
		"fastlet.firecracker.snapshot.pause_window",
		"fastlet.firecracker.snapshot.publish",
		"fastlet.firecracker.snapshot.cache_commit",
		"firecracker.api PATCH /vm",
		"firecracker.api PUT /snapshot/create",
	} {
		require.Empty(t, spans.Named(removed), "%s wrapper/micro-step should not emit a span", removed)
	}
}

func TestDeleteSandboxRecordsResourceCleanupSpans(t *testing.T) {
	spans := observabilitytest.Install(t)
	fixture, _ := newSnapshotFixture(t)
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)

	ctx, caller := observability.Start(t.Context(), "fastlet.delete.worker")
	err := fixture.driver.DeleteSandbox(ctx, sandboxID)
	caller.End()
	require.NoError(t, err)

	traceID := caller.SpanContext().TraceID()
	for _, name := range []string{
		"fastlet.firecracker.delete.kill_vm",
		"fastlet.firecracker.delete.network_release",
		"fastlet.firecracker.delete.oci_release",
	} {
		recorded := spans.Named(name)
		require.Len(t, recorded, 1, "expected one %s span", name)
		require.Equal(t, traceID, recorded[0].SpanContext().TraceID(), "%s must stay on delete trace", name)
		require.Equal(t, caller.SpanContext().SpanID(), recorded[0].Parent().SpanID(), "%s must nest directly under fastlet.delete.worker", name)
	}
	for _, removed := range []string{
		"fastlet.firecracker.delete",
		"fastlet.network.release",
		"fastlet.firecracker.delete.capture_reconcile",
		"fastlet.firecracker.delete.agent_release",
		"fastlet.firecracker.delete.cgroup_remove",
		"fastlet.firecracker.delete.state_cleanup",
	} {
		require.Empty(t, spans.Named(removed), "%s wrapper/micro-step should not emit a span", removed)
	}
}

func TestNativeMemoryDiffFallsBackToFullAfterMergeFailure(t *testing.T) {
	fixture, agent := newSnapshotFixture(t)
	spill := withSnapshotSpill(t)
	if !artifacts.SupportsMemoryDiffExtents(spill) {
		t.Skip("spill filesystem cannot represent Firecracker diff extents")
	}
	sandboxID := seedRunningSandbox(t, fixture, PhaseRunning)
	dir := filepath.Join(fixture.stateRoot, sandboxStateDir, sandboxID)
	state, err := loadState(dir)
	require.NoError(t, err)
	state.TrackDirtyPages = true
	require.NoError(t, saveState(dir, state))
	// The fake writes a longer diff. Merge must fail without publishing,
	// and the next snapshot must re-establish the baseline with a Full.
	require.NoError(t, os.WriteFile(filepath.Join(dir, memoryDiffBaseName), []byte("short"), 0600))
	snapshot := func(id string) error {
		_, err := fixture.driver.CreateSnapshot(t.Context(), &runtimecontract.SnapshotInput{
			SandboxID: sandboxID, SnapshotID: id, TemplateName: id,
		})
		return err
	}
	require.ErrorContains(t, snapshot("snap-1"), "equal size")
	require.True(t, fixture.server.running)
	require.Empty(t, agent.fakeAgentClient.publishes)
	require.NoError(t, snapshot("snap-2"))
	require.NoError(t, snapshot("snap-3"))
	require.Len(t, fixture.server.snapshotDumps, 3)
	require.Equal(t, "Diff", fixture.server.snapshotDumps[0].SnapshotType)
	require.Equal(t, "Full", fixture.server.snapshotDumps[1].SnapshotType)
	require.Equal(t, "Diff", fixture.server.snapshotDumps[2].SnapshotType)
}

func TestDenseDiffCapacityRejectedBeforePause(t *testing.T) {
	fixture, _ := newSnapshotFixture(t)
	if !artifacts.SupportsMemoryDiffExtents(fixture.stateRoot) {
		t.Skip("requires a staging filesystem that supports Diff")
	}
	fixture.sandboxSpec.Limits.Memory = "4Gi"
	id := seedRunningSandbox(t, fixture, PhaseRunning)
	dir := filepath.Join(fixture.stateRoot, sandboxStateDir, id)
	state, err := loadState(dir)
	require.NoError(t, err)
	state.TrackDirtyPages = true
	require.NoError(t, saveState(dir, state))
	base := filepath.Join(dir, memoryDiffBaseName)
	require.NoError(t, os.WriteFile(base, []byte("base"), 0600))
	fixture.driver.snapshotFree = func(string) int64 { return 6 << 30 }
	fixture.driver.snapshotCapacityWait = time.Millisecond
	_, err = fixture.driver.CreateSnapshot(t.Context(), &runtimecontract.SnapshotInput{
		SandboxID: id, SnapshotID: "snap-1", TemplateName: "app",
	})
	require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
	require.FileExists(t, base)
	require.Empty(t, fixture.server.snapshotDumps)
	require.True(t, fixture.server.running)
}

func TestMemoryDiffDiscardsPreviousOutput(t *testing.T) {
	for _, layout := range []string{"direct", "spill", "jailed-spill"} {
		t.Run(layout, func(t *testing.T) {
			plan := dumpPlan{sandboxDir: t.TempDir(), staging: t.TempDir(), jailed: strings.Contains(layout, "jail"), spilled: strings.Contains(layout, "spill")}
			jail, spill := t.TempDir(), t.TempDir()
			dumpDir, name := plan.staging, memorySnapshotName
			if plan.spilled {
				dumpDir, name = spill, jailedDumpMemoryName
			} else if plan.jailed {
				dumpDir, name = jail, jailedDumpMemoryName
			}
			if !artifacts.SupportsMemoryDiffExtents(dumpDir) {
				t.Skip("requires sparse extents")
			}
			page := os.Getpagesize()
			base := strings.Repeat("B", 2*page)
			require.NoError(t, os.WriteFile(filepath.Join(plan.sandboxDir, memoryDiffBaseName), []byte(base), 0o600))
			output := filepath.Join(dumpDir, name)
			require.NoError(t, os.WriteFile(output, []byte(strings.Repeat("X", len(base))), 0o600))
			parent, err := prepareMemoryCapture(&plan, true, jail, spill)
			require.NoError(t, err)
			require.Equal(t, "Diff", plan.snapshotType)
			writeSparseDumpPage(t, output, page, make([]byte, page))
			target := filepath.Join(t.TempDir(), "merged")
			require.NoError(t, materializeMemoryDiff(parent, output, target))
			got, err := os.ReadFile(target)
			require.NoError(t, err)
			require.True(t, string(got[:page]) == base[:page], "unchanged page must come from the baseline")
			require.Equal(t, make([]byte, page), got[page:])
		})
	}
}

func TestMemoryDiffRejectsUnremovableOutput(t *testing.T) {
	plan := dumpPlan{sandboxDir: t.TempDir(), staging: t.TempDir()}
	if !artifacts.SupportsMemoryDiffExtents(plan.staging) {
		t.Skip("requires sparse extents")
	}
	require.NoError(t, os.WriteFile(filepath.Join(plan.sandboxDir, memoryDiffBaseName), []byte("base"), 0o600))
	output := filepath.Join(plan.staging, memorySnapshotName)
	require.NoError(t, os.Mkdir(output, 0o700))
	_, err := prepareMemoryCapture(&plan, true, "", "")
	require.ErrorContains(t, err, "clear previous memory diff output")
	require.DirExists(t, output)
}

func writeSparseDumpPage(t *testing.T, output string, offset int, data []byte) {
	t.Helper()
	// Firecracker sets the logical size and writes only dirty page offsets.
	f, err := os.OpenFile(output, os.O_CREATE|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	require.NoError(t, f.Truncate(int64(2*os.Getpagesize())))
	_, err = f.WriteAt(data, int64(offset))
	require.NoError(t, err)
	require.NoError(t, f.Close())
}

func TestFailedJailedDiffThenSpilledFullThenJailedDiff(t *testing.T) {
	jail, spill := t.TempDir(), t.TempDir()
	if !artifacts.SupportsMemoryDiffExtents(jail) {
		t.Skip("requires sparse extents")
	}
	page := os.Getpagesize()
	plan := dumpPlan{sandboxDir: t.TempDir(), staging: t.TempDir(), jailed: true}
	require.NoError(t, os.WriteFile(filepath.Join(plan.sandboxDir, memoryDiffBaseName), []byte(strings.Repeat("A", 2*page)), 0o600))
	output := filepath.Join(jail, jailedDumpMemoryName)
	parent, err := prepareMemoryCapture(&plan, true, jail, spill)
	require.NoError(t, err)
	require.Equal(t, "Diff", plan.snapshotType)
	writeSparseDumpPage(t, output, 0, []byte(strings.Repeat("X", page)))
	// No vmstate was produced. Staging fails before moving the memory output.
	require.ErrorContains(t, stageCapturedMemory(&plan, parent, jail, spill), "stage VM state")
	require.FileExists(t, output)
	require.NoFileExists(t, filepath.Join(plan.sandboxDir, memoryDiffBaseName))

	plan.staging, plan.spilled = t.TempDir(), true
	parent, err = prepareMemoryCapture(&plan, true, jail, spill)
	require.NoError(t, err)
	require.Equal(t, "Full", plan.snapshotType)
	b2 := []byte(strings.Repeat("B", 2*page))
	require.NoError(t, os.WriteFile(filepath.Join(spill, jailedDumpMemoryName), b2, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(spill, jailedDumpVMStateName), []byte("state"), 0o600))
	require.NoError(t, stageCapturedMemory(&plan, parent, jail, spill))
	require.NoError(t, initializeMemoryDiffBase(plan.sandboxDir, filepath.Join(plan.staging, memorySnapshotName)))
	require.FileExists(t, output)

	plan.staging, plan.spilled = t.TempDir(), false
	parent, err = prepareMemoryCapture(&plan, true, jail, spill)
	require.NoError(t, err)
	require.Equal(t, "Diff", plan.snapshotType)
	writeSparseDumpPage(t, output, page, make([]byte, page))
	require.NoError(t, os.WriteFile(filepath.Join(jail, jailedDumpVMStateName), []byte("state"), 0o600))
	require.NoError(t, stageCapturedMemory(&plan, parent, jail, spill))
	got, err := os.ReadFile(filepath.Join(plan.staging, memorySnapshotName))
	require.NoError(t, err)
	require.True(t, string(got[:page]) == string(b2[:page]), "untouched first page must come from B2")
	require.Equal(t, make([]byte, page), got[page:])
	require.NoFileExists(t, output)
}

func TestSpillAdmissionRechecksSpaceAcrossSandboxPauseWindows(t *testing.T) {
	first, _ := newSnapshotFixture(t)
	second, _ := newSnapshotFixture(t)
	second.sandboxSpec.Identity.SandboxUID = "second-sandbox"
	firstID := seedRunningSandbox(t, first, PhaseRunning)
	secondID := seedRunningSandbox(t, second, PhaseRunning)
	spill := withSnapshotSpill(t)
	firstOutput := filepath.Join(spill, "first", jailedDumpMemoryName)
	selected, relocating, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var firstCheck, firstMove sync.Once
	stagingChecks := 0
	fallbackCheckedOutsideLock := false
	second.driver.snapshotFree = func(path string) int64 {
		if path == spill {
			if _, err := os.Stat(firstOutput); err == nil {
				return 0 // This spill has room for only one VM dump.
			}
		} else {
			stagingChecks++
			if stagingChecks == 2 && snapshotMu.TryLock() {
				fallbackCheckedOutsideLock = true
				snapshotMu.Unlock()
			}
			firstCheck.Do(func() {
				close(selected)
				<-relocating
			})
		}
		return 8 << 30
	}
	old := relocateSpilled
	relocateSpilled = func(plan *dumpPlan, src, dst string) error {
		if plan.snapshotID == "first" {
			firstMove.Do(func() {
				close(relocating)
				<-release
			})
		}
		return old(plan, src, dst)
	}
	t.Cleanup(func() { relocateSpilled = old })
	capture := func(f *driverFixture, id, name string) error {
		_, err := f.driver.CreateSnapshot(t.Context(), &runtimecontract.SnapshotInput{
			SandboxID: id, SnapshotID: name, TemplateName: name,
		})
		return err
	}
	secondDone, firstDone := make(chan error, 1), make(chan error, 1)
	go func() { secondDone <- capture(second, secondID, "second") }()
	<-selected // Second has selected spill, but has not acquired the pause lock.
	go func() { firstDone <- capture(first, firstID, "first") }()
	err := <-secondDone
	close(release)
	require.NoError(t, <-firstDone)
	require.NoError(t, err)
	require.Equal(t, filepath.Join(second.stateRoot, snapshotStagingDir, "second", memorySnapshotName), second.server.snapshotDumps[0].MemFilePath)
	require.True(t, fallbackCheckedOutsideLock, "staging capacity recovery must run outside the pause lock")
}

func prepareMemoryCapture(plan *dumpPlan, track bool, jailDumpDir, spillDir string) (string, error) {
	plan.selectMemoryCapture(track, jailDumpDir, spillDir)
	return prepareSelectedMemoryCapture(plan, track, jailDumpDir, spillDir)
}

func TestTrackedCaptureCapacityWithoutMemoryLimit(t *testing.T) {
	f, _ := newSnapshotFixture(t)
	if !artifacts.SupportsMemoryDiffExtents(f.stateRoot) {
		t.Skip("requires a staging filesystem that supports Diff")
	}
	f.sandboxSpec.Limits.Memory = ""
	id := seedRunningSandbox(t, f, PhaseRunning)
	dir := filepath.Join(f.stateRoot, sandboxStateDir, id)
	state, err := loadState(dir)
	require.NoError(t, err)
	state.TrackDirtyPages = true
	state.SnapshotMemoryMiB = 4096
	require.NoError(t, saveState(dir, state))
	require.NoError(t, os.WriteFile(filepath.Join(dir, memoryDiffBaseName), []byte("base"), 0600))
	spill := withSnapshotSpill(t)
	f.driver.snapshotFree = func(path string) int64 {
		if path == spill {
			return 1 << 30 // Enough for the historical default, too small for this VM.
		}
		return 6 << 30 // Enough for Full, too small for dense local Diff+merge.
	}
	f.driver.snapshotCapacityWait = time.Millisecond
	_, err = f.driver.CreateSnapshot(t.Context(), &runtimecontract.SnapshotInput{SandboxID: id, SnapshotID: "tracked", TemplateName: "app"})
	require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
	require.Empty(t, f.server.snapshotDumps)
}

func TestFullFallbackCapacityExcludesDiffScratch(t *testing.T) {
	if _, err := os.Stat("/dev/shm"); err != nil {
		t.Skip("requires an accessible tmpfs")
	}
	t.Setenv("TMPDIR", "/dev/shm")
	f, _ := newSnapshotFixture(t)
	id := seedRunningSandbox(t, f, PhaseRunning)
	dir := filepath.Join(f.stateRoot, sandboxStateDir, id)
	state, err := loadState(dir)
	require.NoError(t, err)
	state.TrackDirtyPages = true
	state.SnapshotMemoryMiB = 4096
	require.NoError(t, saveState(dir, state))
	require.NoError(t, os.WriteFile(filepath.Join(dir, memoryDiffBaseName), []byte("base"), 0600))
	if artifacts.SupportsMemoryDiffExtents(f.stateRoot) {
		t.Skip("requires an unsupported Diff filesystem")
	}
	t.Setenv("FAST_SANDBOX_SNAPSHOT_SPILL_DIR", "")
	f.driver.snapshotFree = func(string) int64 { return 6 << 30 }
	f.driver.snapshotCapacityWait = time.Millisecond
	_, err = f.driver.CreateSnapshot(t.Context(), &runtimecontract.SnapshotInput{
		SandboxID: id, SnapshotID: "full", TemplateName: "app",
	})
	require.NoError(t, err)
	require.Len(t, f.server.snapshotDumps, 1)
	require.Equal(t, "Full", f.server.snapshotDumps[0].SnapshotType)
}
