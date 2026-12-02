package firecracker

// snapshot_driver.go implements the optional Snapshotter contract
// (runtimecontract.Snapshotter) for the live firecracker driver: pause the
// running microVM, dump the writable instance rootfs plus the vmstate/memory
// pair, resume the VM on every path, assemble a restore-compatible manifest
// (byte-format shared with the golden-image builder via internal/artifacts),
// and publish the set. Native publication requires the node runtime-agent
// and its store credentials; OCI publication uses the Fastlet registry credentials.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
	"k8s.io/klog/v2"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/firecrackervmm"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	agentpull "fast-sandbox/internal/runtime/firecracker/agent"
	agentprotocol "fast-sandbox/internal/runtime/firecracker/agent/protocol"
	"fast-sandbox/internal/runtime/firecracker/snapshotcapacity"
)

// snapshotStagingDir holds per-snapshot staging directories:
//
//	<StateRoot>/snapshots/<snapshotID>/{rootfs.ext4, vmstate.snap, memory.snap, manifest.json, SHA256SUMS}
const snapshotStagingDir = "snapshots"

const (
	// snapshotCacheStagingPrefix names transient cache-commit staging
	// directories and their companion flock files under <StateRoot>/images/.
	snapshotCacheStagingPrefix = ".staging-"
	snapshotCacheLockSuffix    = ".lock"
)

// publishedRootfsName is the rootfs file name in a published artifact set.
// The instance drive file is rootfs.img; consumers (the agent pull layer)
// rename it back on arrival, exactly as for builder-produced sets.
const publishedRootfsName = "rootfs.ext4"

// jailerSnapshotDumpDir is the directory (inside the jail root) the jailed
// VMM dumps its snapshot files into: a chrooted VMM cannot write outside its
// jail, so the driver addresses the dump files CHROOT-RELATIVELY and moves
// them into the staging directory afterwards. The dump uses dedicated file
// names: the same directory also holds the hard-linked restore snapshots,
// and truncating those through the shared inodes would corrupt the cache.
const (
	jailerSnapshotDumpDir = "snapshots"
	jailedDumpVMStateName = "dump-vmstate.snap"
	jailedDumpMemoryName  = "dump-memory.snap"
	// jailerSpillDirName is the chroot-relative mount point of the snapshot
	// spill root inside a jailed VMM (bind-mounted at instance creation —
	// the jailer clones its mount namespace at process start, so a dump
	// window bind would never be visible to the running VMM).
	jailerSpillDirName = "spill"
)

// snapshotManifestName is the commit-point document of the artifact set.
const snapshotManifestName = "manifest.json"

// snapshotSpillDirEnv names a fast local staging area (tmpfs, an emptyDir
// with medium: Memory, or a local NVMe path) mounted into the fastlet. When
// set (and roomy enough), the paused VMM dumps vmstate/memory THERE and the
// driver moves the files to the publish staging after the resume — the
// memory dump then pays tmpfs bandwidth instead of the (often
// network-backed) StateRoot filesystem, shrinking the business-visible
// pause window from seconds to sub-second. Empty (default) keeps the
// direct-to-staging dump.
const snapshotSpillDirEnv = "FAST_SANDBOX_SNAPSHOT_SPILL_DIR"

// Driver implements the optional snapshot extension.
var _ runtimecontract.Snapshotter = (*Driver)(nil)

// SupportsRootfsOnlySnapshots advertises the rootfs-only capture branch
// (runtimecontract.RootfsOnlySnapshotCapability): SnapshotInput.Mode ==
// RootfsOnly dispatches to the rootfs snapshot coordinator. The Fastlet
// surfaces this as its heartbeat capability, and the control plane refuses
// to dispatch RootfsOnly snapshots without it.
func (d *Driver) SupportsRootfsOnlySnapshots() bool { return true }

// SupportsNativeRootfsOnlySnapshots advertises the node-level eligibility
// predicate: the fastlet runs the managed release chain at the standard
// paths, which implies the exclusive-writer storage contract (#224).
// Fixed-binary or relocated-path fastlets omit the capability and reject at
// admission; per-instance VMM, kernel and storage checks stay at capture
// time.
func (d *Driver) SupportsNativeRootfsOnlySnapshots() bool {
	return filepath.Clean(d.config.VMMDir) == firecrackervmm.DefaultDir &&
		filepath.Clean(d.config.StateRoot) == runtimecatalog.FirecrackerStateRootDir
}

// snapshotMu serializes the pause/dump/resume window across all Sandboxes of
// this driver (one Fastlet process): only one of its VMs is paused at a time,
// and the spill capacity check sees every dump still occupying the spill
// area. The post-resume relocation, manifest assembly and publication run
// outside the lock.
var snapshotMu sync.Mutex

// CreateSnapshot snapshots a running Sandbox in place and publishes the
// artifact set. Native template snapshots publish a name index; OCI templates
// publish an immutable registry reference for later creates; checkpoint snapshots publish an instance-private
// set (no index) that only the owning Sandbox resumes from. The VM is always
// resumed; a failed dump leaves the Sandbox running and discards the staging
// directory without publishing anything.
func (d *Driver) CreateSnapshot(ctx context.Context, input *runtimecontract.SnapshotInput) (*runtimecontract.SnapshotResult, error) {
	if input == nil || input.SandboxID == "" || input.SnapshotID == "" {
		return nil, fmt.Errorf("%w: sandboxId and snapshotId are required", ErrInvalidConfig)
	}
	mode := fastletapi.NormalizeSnapshotMode(input.Mode)
	if mode != fastletapi.SnapshotModeFull && mode != fastletapi.SnapshotModeRootfsOnly {
		return nil, fmt.Errorf("%w: unknown snapshot mode", ErrInvalidConfig)
	}
	if mode == fastletapi.SnapshotModeRootfsOnly {
		return d.createRootfsSnapshot(ctx, input)
	}
	return d.createFullSnapshot(ctx, input)
}

func (d *Driver) createFullSnapshot(ctx context.Context, input *runtimecontract.SnapshotInput) (*runtimecontract.SnapshotResult, error) {
	kind := input.Kind
	if kind == "" {
		kind = fastletapi.SnapshotKindTemplate
	}
	switch kind {
	case fastletapi.SnapshotKindTemplate:
	case fastletapi.SnapshotKindCheckpoint:
		if input.TemplateName != "" {
			return nil, fmt.Errorf("%w: checkpoint snapshots publish no template index; templateName must be empty", ErrInvalidConfig)
		}
	default:
		return nil, fmt.Errorf("%w: unknown snapshot kind %q", ErrInvalidConfig, kind)
	}
	if err := validateSandboxID(input.SnapshotID); err != nil {
		return nil, fmt.Errorf("%w: invalid snapshot id %q", ErrInvalidConfig, input.SnapshotID)
	}
	d.mu.RLock()
	plan := dumpPlan{
		identity:    input.Identity,
		stateRoot:   d.config.StateRoot,
		binaryName:  filepath.Base(d.config.BinaryPath),
		sandboxID:   input.SandboxID,
		snapshotID:  input.SnapshotID,
		jailed:      d.config.JailerPath != "",
		bootTimeout: d.config.BootTimeoutSeconds,
		spillRoot:   d.snapshotSpillRoot(),
	}
	d.mu.RUnlock()
	plan.sandboxDir = filepath.Join(plan.stateRoot, sandboxStateDir, plan.sandboxID)
	ociSnapshot, err := prepareOCISnapshot(plan)
	if err != nil {
		return nil, err
	}
	if !ociSnapshot && kind == fastletapi.SnapshotKindTemplate && input.TemplateName == "" {
		return nil, fmt.Errorf("%w: templateName is required for a native template snapshot", ErrInvalidConfig)
	}
	plan.staging = snapshotStagingPath(plan.stateRoot, d.podUID, plan.snapshotID, ociSnapshot)
	if err := d.cleanupSnapshotStaging(ctx, plan.staging); err != nil {
		return nil, fmt.Errorf("clear stale snapshot staging %s: %w", plan.staging, err)
	}

	dumpErr := d.captureFullSnapshot(ctx, &plan)
	if plan.capacity != nil {
		defer plan.capacity.Release()
	}
	if dumpErr != nil {
		_ = os.RemoveAll(plan.staging)
		return nil, dumpErr
	}
	klog.InfoS("firecracker sandbox dumped",
		"sandboxID", plan.sandboxID, "snapshotId", plan.snapshotID,
		"pauseWindow", plan.pauseWindow.String(), "spillMove", plan.spillMove.String(),
		"spilled", plan.spilled, "rootfsClone", plan.rootfsClone.String(), "rootfsCopy", plan.rootfsCopy.String(),
		"pauseAPI", plan.pauseAPI.String(), "dumpAPI", plan.dumpAPI.String(), "resumeAPI", plan.resumeAPI.String())

	// Both snapshot kinds carry the egress-owned state files (vault,
	// recorded policy) — the snapshot must be a COMPLETE capture:
	//   - Checkpoints export with the subject SEALED: the exports run
	//     inside the pause flow, strictly before the control plane releases
	//     the runtime, and the import re-owns the record at restore. An
	//     export failure fails the checkpoint, so the egress-local files
	//     survive for the retry.
	//   - Templates export SEAL-FREE (HandlerStatus.TemplateStateExport):
	//     a template's completion path never imports, so a sealed export
	//     would lock the still-running source out of its state CRUD — the
	//     record is copied verbatim and the source keeps mutating. A clone
	//     boots with the template's state (landed for its first
	//     registration, re-stamped to the clone's fence). The vault record
	//     rides encrypted at rest; key scoping is the clone-isolation
	//     boundary.
	if kind == fastletapi.SnapshotKindCheckpoint {
		if err := d.stageCheckpointVault(ctx, input.SandboxID, plan.staging); err != nil {
			_ = os.RemoveAll(plan.staging)
			return nil, err
		}
		if err := d.stageCheckpointPolicy(ctx, input.SandboxID, plan.staging); err != nil {
			_ = os.RemoveAll(plan.staging)
			return nil, err
		}
	} else if err := d.stageTemplateState(ctx, input.SandboxID, plan.staging); err != nil {
		_ = os.RemoveAll(plan.staging)
		return nil, err
	}

	sizeBytes, err := assembleSnapshotManifest(plan.stateRoot, d.ociRoot(), plan.staging, plan.sandboxDir, kind)
	if err != nil {
		_ = os.RemoveAll(plan.staging)
		return nil, err
	}
	klog.InfoS("firecracker checkpoint manifest assembled",
		"sandboxID", plan.sandboxID, "snapshotId", plan.snapshotID, "kind", kind,
		"sizeBytes", sizeBytes, "staging", plan.staging)

	if ociSnapshot {
		return d.publishOCISnapshot(ctx, plan, sizeBytes, kind, input.OnPublishing)
	}
	client, err := d.agentClientOrNil()
	if err != nil {
		_ = os.RemoveAll(plan.staging)
		return nil, err
	}
	if client == nil {
		_ = os.RemoveAll(plan.staging)
		return nil, fmt.Errorf("%w: live snapshots require the firecracker runtime-agent for artifact publication", ErrInvalidConfig)
	}
	// The pause window is closed and the staged set is complete: report
	// Publishing before the (potentially long) upload — the caller may
	// admit the next snapshot of this Sandbox from here on.
	if input.OnPublishing != nil {
		input.OnPublishing()
	}
	publishStarted := time.Now()
	outcome, publishErr := client.PublishImage(ctx, "snapshot-"+plan.snapshotID, publishKind(kind), input.TemplateName, plan.staging)
	if publishErr != nil {
		_ = os.RemoveAll(plan.staging)
		return nil, fmt.Errorf("publish snapshot artifacts: %w", publishErr)
	}
	result := &runtimecontract.SnapshotResult{
		SnapshotID:     input.SnapshotID,
		ManifestRef:    outcome.ManifestRef,
		ArtifactDigest: outcome.ArtifactDigest,
		SizeBytes:      sizeBytes,
		Mode:           fastletapi.SnapshotModeFull,
	}
	// Keep the published set in the node-local image cache so a resume or
	// template create that lands on this node boots locally (~ms) instead of
	// pulling the full set back from the store (~16s per 3.5GiB). The commit
	// is best-effort — the store copy is authoritative, and any miss (cache
	// evicted by the image GC, a conflicting same-name template cache, or a
	// restore on another node) falls back to the normal pull path.
	cacheRef := input.TemplateName
	if kind == fastletapi.SnapshotKindCheckpoint {
		if result.ArtifactDigest != "" {
			cacheRef = artifacts.CheckpointReference(result.ArtifactDigest)
		} else {
			cacheRef = ""
		}
	}
	if cacheErr := d.commitSnapshotCache(cacheRef, result.ArtifactDigest, plan.staging, true, nil); cacheErr != nil {
		klog.ErrorS(cacheErr, "snapshot local cache commit failed; subsequent restores will pull from the store",
			"sandboxID", plan.sandboxID, "snapshotId", plan.snapshotID, "kind", kind, "reference", cacheRef, "manifestRef", outcome.ManifestRef)
	}
	_ = os.RemoveAll(plan.staging)
	klog.InfoS("firecracker snapshot published",
		"sandboxID", plan.sandboxID, "snapshotId", plan.snapshotID, "kind", kind, "templateName", input.TemplateName,
		"manifestRef", outcome.ManifestRef, "sizeBytes", sizeBytes, "publish", time.Since(publishStarted).String())
	return result, nil
}

// commitSnapshotCache moves a published artifact set (Full checkpoint, Full
// template, or native RootfsOnly template) from its staging directory into the
// node-local image cache under reference (<stateRoot>/images/<imageKey>/),
// using the standard cache layout (rootfs.img, manifest.json, optional
// vmstate.snap/memory.snap for Full snapshots, and optional
// vault.json/policy.json). The set is assembled in a flock-owned non-digest
// staging subdirectory and renamed into place atomically, so readers and the
// image GC observe either a complete entry or nothing at all, and interrupted
// commits are reclaimed by recovery/GC once the writer exits. Callers remain
// responsible for removing staging.
func (d *Driver) commitSnapshotCache(reference, artifactDigest, staging string, full bool, verified map[string]agentpull.VerifiedFile) error {
	if strings.TrimSpace(reference) == "" {
		return fmt.Errorf("%w: snapshot cache reference is required", ErrInvalidConfig)
	}
	d.mu.RLock()
	stateRoot := d.config.StateRoot
	d.mu.RUnlock()
	if alreadyCommittedSnapshotCache(stateRoot, reference, artifactDigest) {
		d.touchImage(reference)
		return nil
	}
	imagesRoot := filepath.Join(stateRoot, imageCacheDir)
	tmpDir, releaseStaging, err := acquireSnapshotCacheStaging(imagesRoot, filepath.Base(staging))
	if err != nil {
		return err
	}
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.RemoveAll(tmpDir)
		}
		releaseStaging()
	}()
	mappings := map[string]string{
		publishedRootfsName:  rootfsImageName,
		snapshotManifestName: snapshotManifestName,
	}
	if full {
		mappings[vmstateSnapshotName] = vmstateSnapshotName
		mappings[memorySnapshotName] = memorySnapshotName
	}
	// The vault and policy files are optional bundle members; they ride
	// into the cache so the restore path finds them next to the snapshot
	// files. Mirror the assembly/publish stat contract: only absence skips
	// a file — dropping it on a transient error would corrupt the
	// node-local cache asymmetrically against the published set.
	for _, bundleName := range []string{vaultBundleName, policyBundleName} {
		if _, err := os.Stat(filepath.Join(staging, bundleName)); err == nil {
			mappings[bundleName] = bundleName
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("stat staged %s for the cache commit: %w", bundleName, err)
		}
	}
	type trackedOpenFile struct {
		file  *os.File
		proof agentpull.VerifiedFile
	}
	trackedOpen := make(map[string]trackedOpenFile)
	defer func() {
		for _, entry := range trackedOpen {
			_ = entry.file.Close()
		}
	}()
	for from, to := range mappings {
		src := filepath.Join(staging, from)
		if to != snapshotManifestName {
			if f := openVerifiedStagedFile(src, verified[from]); f != nil {
				trackedOpen[to] = trackedOpenFile{file: f, proof: verified[from]}
			}
		}
		dst := filepath.Join(tmpDir, to)
		if err := os.Rename(src, dst); err != nil {
			return fmt.Errorf("stage snapshot cache entry %s: %w", to, err)
		}
		if to != snapshotManifestName {
			agentpull.PrepareCommittedCacheFile(dst)
		}
	}
	cacheDir := filepath.Join(imagesRoot, imageKey(reference))
	if err := os.Rename(tmpDir, cacheDir); err != nil {
		// A concurrent commit won the rename; if it committed the identical
		// manifest digest, the set is already addressable.
		if alreadyCommittedSnapshotCache(stateRoot, reference, artifactDigest) {
			d.touchImage(reference)
			return nil
		}
		return fmt.Errorf("commit snapshot cache entry: %w", err)
	}
	cleanupTmp = false
	for to, entry := range trackedOpen {
		agentpull.RecordVerifiedCacheFile(filepath.Join(cacheDir, to), entry.file, entry.proof.SHA256())
	}
	d.touchImage(reference)
	return nil
}

// acquireSnapshotCacheStaging creates a lock-owned temporary directory under
// imagesRoot so crash recovery and image GC can distinguish active writers
// from orphaned staging directories left behind by an interrupted commit.
func acquireSnapshotCacheStaging(imagesRoot, base string) (string, func(), error) {
	if err := os.MkdirAll(imagesRoot, 0o750); err != nil {
		return "", nil, fmt.Errorf("prepare snapshot cache root: %w", err)
	}
	lockFile, err := os.CreateTemp(imagesRoot, snapshotCacheStagingPrefix+base+"-*"+snapshotCacheLockSuffix)
	if err != nil {
		return "", nil, fmt.Errorf("prepare snapshot cache staging lock: %w", err)
	}
	lockPath := lockFile.Name()
	if err := unix.Flock(int(lockFile.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = lockFile.Close()
		_ = os.Remove(lockPath)
		return "", nil, fmt.Errorf("lock snapshot cache staging: %w", err)
	}
	if !sameLockInode(lockFile, lockPath) {
		_ = unix.Flock(int(lockFile.Fd()), unix.LOCK_UN)
		_ = lockFile.Close()
		return "", nil, errors.New("snapshot cache staging lock was reclaimed before ownership stabilized")
	}
	tmpDir := strings.TrimSuffix(lockPath, snapshotCacheLockSuffix)
	if err := os.Mkdir(tmpDir, 0o750); err != nil {
		_ = os.Remove(lockPath)
		_ = unix.Flock(int(lockFile.Fd()), unix.LOCK_UN)
		_ = lockFile.Close()
		return "", nil, fmt.Errorf("prepare snapshot cache staging: %w", err)
	}
	release := func() {
		_ = os.Remove(lockPath)
		_ = unix.Flock(int(lockFile.Fd()), unix.LOCK_UN)
		_ = lockFile.Close()
	}
	return tmpDir, release, nil
}

// reclaimOrphanedSnapshotCacheStaging removes local cache staging directories
// owned by an existing companion lock file (<stateRoot>/images/.staging-*.lock)
// after an interrupted commit. Lockless .staging-* directories (e.g., active
// writers from an older Fastlet during a mixed-version rollout) are left
// untouched, active lock holders (EWOULDBLOCK) are skipped, and cleanup errors
// are logged rather than failing startup recovery or image GC.
func reclaimOrphanedSnapshotCacheStaging(stateRoot string) {
	imagesRoot := filepath.Join(stateRoot, imageCacheDir)
	entries, err := os.ReadDir(imagesRoot)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			klog.ErrorS(err, "read image cache root for orphaned staging cleanup failed", "imagesRoot", imagesRoot)
		}
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, snapshotCacheStagingPrefix) || !strings.HasSuffix(name, snapshotCacheLockSuffix) {
			continue
		}
		base := strings.TrimSuffix(name, snapshotCacheLockSuffix)
		if base == snapshotCacheStagingPrefix {
			continue
		}
		dirPath := filepath.Join(imagesRoot, base)
		lockPath := filepath.Join(imagesRoot, name)
		fd, openErr := unix.Open(lockPath, unix.O_RDWR|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
		if openErr != nil {
			if !errors.Is(openErr, os.ErrNotExist) && !errors.Is(openErr, unix.ENOENT) {
				klog.ErrorS(openErr, "open snapshot cache staging lock failed", "lockPath", lockPath)
			}
			continue
		}
		lockFile := os.NewFile(uintptr(fd), lockPath)
		lockErr := unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB)
		if lockErr != nil {
			_ = lockFile.Close()
			if !errors.Is(lockErr, unix.EWOULDBLOCK) && !errors.Is(lockErr, unix.EAGAIN) {
				klog.ErrorS(lockErr, "lock snapshot cache staging failed", "lockPath", lockPath)
			}
			continue
		}
		if !sameLockInode(lockFile, lockPath) {
			_ = unix.Flock(fd, unix.LOCK_UN)
			_ = lockFile.Close()
			continue
		}
		if removeErr := os.RemoveAll(dirPath); removeErr != nil {
			// Retain lockPath so a later recovery/GC sweep can retry reclaiming dirPath.
			klog.ErrorS(removeErr, "reclaim orphaned snapshot cache staging failed", "stagingDir", dirPath)
		} else if removeErr := os.Remove(lockPath); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			klog.ErrorS(removeErr, "remove snapshot cache staging lock failed", "lockPath", lockPath)
		}
		_ = unix.Flock(fd, unix.LOCK_UN)
		_ = lockFile.Close()
	}
}

func openVerifiedStagedFile(path string, proof agentpull.VerifiedFile) *os.File {
	if proof.SHA256() == "" {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	if !proof.MatchesFile(f) {
		_ = f.Close()
		return nil
	}
	return f
}

func sameLockInode(file *os.File, path string) bool {
	fdInfo, err := file.Stat()
	if err != nil {
		return false
	}
	pathInfo, err := os.Lstat(path)
	if err != nil {
		return false
	}
	return os.SameFile(fdInfo, pathInfo)
}

func alreadyCommittedSnapshotCache(stateRoot, reference, artifactDigest string) bool {
	if artifactDigest == "" {
		return false
	}
	digest, ok, err := agentpull.CachedManifestDigest(stateRoot, reference)
	if err != nil || !ok || digest != artifactDigest {
		return false
	}
	return verifyRestorableImage(stateRoot, reference) == nil
}

// publishKind maps the Fastlet-side snapshot kind onto the runtime-agent's
// publish protocol. The two enums are deliberately separate layers (the
// Fastlet kind travels FastPath->Fastlet as JSON; the publish kind travels
// driver->agent), so the mapping is explicit: a raw string cast here would
// silently send "Checkpoint" where the agent expects "checkpoint".
func publishKind(kind fastletapi.SnapshotKind) string {
	if kind == fastletapi.SnapshotKindCheckpoint {
		return agentprotocol.PublishKindCheckpoint
	}
	return agentprotocol.PublishKindTemplate
}

// DeleteSnapshot discards the staging directory of a snapshot. It never
// unpublishes stored objects. A missing directory is a successful no-op.
func (d *Driver) DeleteSnapshot(ctx context.Context, snapshotID string) error {
	if err := validateSandboxID(snapshotID); err != nil {
		return fmt.Errorf("%w: invalid snapshot id %q", ErrInvalidConfig, snapshotID)
	}
	d.mu.RLock()
	stateRoot := d.config.StateRoot
	d.mu.RUnlock()
	staging := filepath.Join(stateRoot, snapshotStagingDir, snapshotID)
	if err := d.cleanupSnapshotStaging(ctx, staging); err != nil {
		return fmt.Errorf("remove snapshot staging %s: %w", staging, err)
	}
	return nil
}

// captureFullSnapshot admits the dump and retries failures allocating
// pre-pause metadata without extending the admission deadline.
func (d *Driver) captureFullSnapshot(ctx context.Context, plan *dumpPlan) error {
	need, err := d.dumpFootprintBytes(*plan)
	if err != nil {
		return fmt.Errorf("estimate snapshot staging footprint: %w", err)
	}
	admission, cancel := d.snapshotAdmissionContext(ctx)
	defer cancel()
	var lastShortage *snapshotcapacity.Shortage
	var reclaimedBytes, reclaimedMetadata bool
	for {
		plan.capacity, err = d.reserveSnapshotStaging(admission, plan.stateRoot, need)
		if err == nil {
			err = d.dumpRunningSandbox(ctx, plan)
		}
		var shortage *snapshotcapacity.Shortage
		if !errors.As(err, &shortage) {
			if plan.capacity != nil {
				return err
			}
			if lastShortage != nil && errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
				klog.InfoS("firecracker snapshot staging space insufficient; parking the task", "stateRoot", plan.stateRoot, "error", lastShortage)
				return lastShortage
			}
			return snapshotcapacity.AdmissionError(ctx, admission, err)
		}
		if plan.capacity != nil {
			_ = os.RemoveAll(plan.staging)
			plan.capacity.Release()
			plan.capacity = nil
		}
		lastShortage = shortage
		metadata := shortage.Cause != nil
		if metadata && !reclaimedMetadata || !reclaimedBytes && shortage.Physical() {
			reclaimedBytes = true
			reclaimedMetadata = reclaimedMetadata || metadata
			d.TriggerImageGC()
			if err := d.reclaimCheckpointBlobs(admission, need, metadata); err != nil {
				klog.InfoS("checkpoint blob capacity recovery incomplete", "error", err)
			}
			continue
		}
		select {
		case <-admission.Done():
		case <-time.After(3 * time.Second):
		}
	}
}

// dumpFootprintBytes computes the full artifact set size: the instance
// rootfs logical size plus the guest memory with margin.
func (d *Driver) dumpFootprintBytes(plan dumpPlan) (int64, error) {
	state, err := loadState(plan.sandboxDir)
	if err != nil {
		return 0, err
	}
	if state.Config.Limits.Memory == "" {
		return 0, fmt.Errorf("sandbox spec carries no memory size")
	}
	mib, err := parseMemMiB(state.Config.Limits.Memory)
	if err != nil {
		return 0, err
	}
	if int64(mib) > math.MaxInt64>>20 {
		return 0, errors.New("snapshot memory footprint is too large")
	}
	memoryBytes := int64(mib) << 20
	source, err := restoreReference(state.Config.Desired)
	if err != nil {
		return 0, err
	}
	isOCI := strings.HasPrefix(source, "oci://")
	rootfs := filepath.Join(plan.sandboxDir, instanceRootfsName)
	if plan.jailed {
		rootfs = filepath.Join(plan.jailRoot(), rootfsImageName)
	}
	if isOCI {
		rootfs = filepath.Join(filepath.Dir(rootfs), rootfsDeviceName)
	}
	info, err := d.stat(rootfs)
	if err != nil {
		return 0, err
	}
	rootBytes := info.Size()
	if isOCI {
		// Frozen upper extents, snapfiles and compressed output are staged;
		// remote parent data is never materialized in local scratch space.
		home := filepath.Join(d.ociRoot(), "sandboxes", plan.sandboxID, "upper")
		upperBytes, err := allocatedUpperBytes(home)
		if err != nil {
			return 0, err
		}
		if upperBytes > (math.MaxInt64-(512<<20))/3-memoryBytes {
			return 0, errors.New("OCI snapshot staging footprint is too large")
		}
		return 3*(upperBytes+memoryBytes) + (512 << 20), nil
	}
	// vmstate is small; the margin covers filesystem overhead.
	margin := (64 << 20) + memoryBytes/8
	if rootBytes < 0 || rootBytes > math.MaxInt64-memoryBytes-margin {
		return 0, errors.New("native snapshot staging footprint is out of range")
	}
	return rootBytes + memoryBytes + margin, nil
}

// dumpPlan carries one serialized pause/dump/resume execution. spilled
// reports whether the dump landed on the fast spill area; pauseWindow
// covers pause→resume (the business-visible interruption), spillMove the
// post-resume relocation into the publish staging.
type dumpPlan struct {
	capacity      *snapshotcapacity.Reservation
	identity      *fastletapi.SandboxIdentity
	stateRoot     string
	binaryName    string
	sandboxID     string
	snapshotID    string
	sandboxDir    string
	staging       string
	jailed        bool
	bootTimeout   int32
	spillRoot     string
	spilled       bool
	pauseWindow   time.Duration
	spillMove     time.Duration
	rootfsClone   time.Duration
	rootfsCopy    time.Duration
	verifiedFiles map[string]agentpull.VerifiedFile
	pauseAPI      time.Duration
	dumpAPI       time.Duration
	resumeAPI     time.Duration
}

// jailRoot returns the jail root of the plan's Sandbox (jailer mode only).
func (p dumpPlan) jailRoot() string {
	return jailerRoot(filepath.Join(p.stateRoot, jailerChrootBaseDir), p.binaryName, truncatedSandboxID(p.sandboxID))
}

// snapshotSpillRoot returns the configured spill root ("" disables
// spilling). It is read per call so tests can inject without racing the
// driver lock.
func (d *Driver) snapshotSpillRoot() string {
	return strings.TrimSpace(os.Getenv(snapshotSpillDirEnv))
}

// spillDirFor resolves the per-snapshot spill directory and applies the
// capacity guard. It returns "" when spilling is disabled or the area
// cannot hold the dump (the caller falls back to the
// direct-to-staging dump). The guard needs the VM's memory size: unknown
// sizes fall back rather than risk a mid-dump ENOSPC.
func spillDirFor(plan *dumpPlan, memoryQuantity string) string {
	root := plan.spillRoot
	if root == "" {
		return ""
	}
	if err := validateSandboxID(plan.snapshotID); err != nil {
		return ""
	}
	// A spill on the StateRoot filesystem uses the normal tracked dump.
	// Separate bind mounts can still share one superblock and byte budget.
	var staging, spill syscall.Stat_t
	if syscall.Stat(plan.stateRoot, &staging) != nil || syscall.Stat(root, &spill) != nil || staging.Dev == spill.Dev {
		return ""
	}
	if plan.jailed {
		var visible syscall.Stat_t
		mount := filepath.Join(plan.jailRoot(), jailerSpillDirName)
		if syscall.Stat(mount, &visible) != nil || visible.Dev != spill.Dev || visible.Ino != spill.Ino {
			return ""
		}
	}
	memBytes := int64(512 << 20)
	if memoryQuantity != "" {
		if mib, err := parseMemMiB(memoryQuantity); err == nil && mib > 0 {
			memBytes = int64(mib) << 20
		} else {
			return ""
		}
	}
	// vmstate is small; the margin covers filesystem overhead growth.
	need := memBytes + memBytes/8 + (64 << 20)
	var stat syscall.Statfs_t
	if err := syscall.Statfs(root, &stat); err != nil {
		return ""
	}
	free := int64(stat.Bavail) * int64(stat.Bsize)
	if free < need {
		klog.InfoS("firecracker snapshot spill area too small, falling back to staging dump",
			"spillRoot", root, "freeBytes", free, "needBytes", need)
		return ""
	}
	dir := filepath.Join(root, plan.snapshotID)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return ""
	}
	// Check the final destination too. A nested mount can differ from its
	// spill root, including inside the jail's bind mount.
	var target syscall.Stat_t
	if syscall.Stat(dir, &target) != nil || target.Dev == staging.Dev {
		return ""
	}
	if plan.jailed {
		var visible syscall.Stat_t
		path := filepath.Join(plan.jailRoot(), jailerSpillDirName, plan.snapshotID)
		if syscall.Stat(path, &visible) != nil || visible.Dev != target.Dev || visible.Ino != target.Ino {
			_ = os.Remove(dir)
			return ""
		}
	}
	return dir
}

// dumpRunningSandbox performs the pause/dump/resume window. The rootfs copy
// and the vmstate/memory dump both happen inside the pause window for
// consistency; when a spill area is available the dump lands THERE and the
// relocation into the publish staging runs after the resume, so the pause
// window pays the spill area's bandwidth (tmpfs/local NVMe) instead of the
// StateRoot filesystem. The Sandbox keeps running on every failure path,
// with a failed resume joined after (and never masking) the dump error.
func (d *Driver) dumpRunningSandbox(ctx context.Context, plan *dumpPlan) error { //nolint:gocognit,maintidx // pre-existing pause/dump/resume window; refactor tracked separately
	releaseLifecycle, err := lockSandboxMutation(ctx, plan.stateRoot, plan.sandboxID)
	if err != nil {
		return snapshotcapacity.MetadataError(err)
	}
	defer releaseLifecycle()
	snapshotMu.Lock()
	locked := true
	releasePauseWindow := func() {
		if locked {
			locked = false
			snapshotMu.Unlock()
		}
	}
	defer releasePauseWindow()

	state, err := loadState(plan.sandboxDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: %s", runtimecontract.ErrSandboxNotFound, plan.sandboxID)
		}
		return err
	}
	if plan.identity != nil && !runtimecontract.SameRuntimeIdentity(*plan.identity, state.Config.Identity) {
		return errors.New("snapshot source runtime identity changed")
	}
	if state.Phase != PhaseRunning || state.BootRecoveryError != "" {
		return fmt.Errorf("%w: sandbox runtime is %q, must be Running", ErrInvalidConfig, state.Phase)
	}
	if state.APIAddress == "" {
		return fmt.Errorf("%w: sandbox state carries no API socket", ErrInvalidConfig)
	}
	if err := os.MkdirAll(plan.staging, 0o750); err != nil {
		return snapshotcapacity.MetadataError(err)
	}

	// Resolve the spill area BEFORE pausing: an unspillable dump falls back
	// up front, never mid-window.
	spillDir := spillDirFor(plan, state.Config.Limits.Memory)
	plan.spilled = spillDir != ""
	if plan.spilled {
		defer os.RemoveAll(spillDir)
	}
	klog.InfoS("firecracker sandbox dump starting",
		"sandboxID", plan.sandboxID, "snapshotId", plan.snapshotID,
		"staging", plan.staging, "jailed", plan.jailed, "spilled", plan.spilled)

	// The instance root drive: the state-directory copy in direct mode, the
	// jail-root copy in jailer mode.
	rootfs := filepath.Join(plan.sandboxDir, instanceRootfsName)
	dumpParent := plan.staging
	dumpTarget := spillDir
	if plan.jailed {
		rootfs = filepath.Join(plan.jailRoot(), rootfsImageName)
		dumpParent = filepath.Join(plan.jailRoot(), jailerSnapshotDumpDir)
		if err := os.MkdirAll(dumpParent, 0o750); err != nil {
			return snapshotcapacity.MetadataError(err)
		}
		dumpTarget = filepath.Join("/", jailerSpillDirName, plan.snapshotID)
	}

	sourceRef, err := restoreReference(state.Config.Desired)
	if err != nil {
		return err
	}
	ociRoot := strings.HasPrefix(sourceRef, "oci://")
	if ociRoot {
		rootfs = filepath.Join(filepath.Dir(rootfs), rootfsDeviceName)
		if err := plan.capacity.TrackPack(plan.staging); err != nil {
			return snapshotcapacity.MetadataError(err)
		}
	}
	// Clone the instance rootfs BEFORE pausing when the filesystem supports
	// reflinks: the clone is atomic at the extent level (concurrent guest
	// writes COW into new extents and never touch the copy), and
	// disk-behind-memory is the crash-consistent direction — so a slow
	// reflink (seconds on a loaded host) no longer sits in the
	// business-visible pause window. Filesystems without reflinks keep the
	// in-window full copy: it is not atomic and must happen while paused.
	stagedRootfs := filepath.Join(plan.staging, publishedRootfsName)
	rootfsCloned := false
	reflinkStarted := time.Now()
	if !ociRoot {
		if err := reflinkOnly(rootfs, stagedRootfs); err == nil {
			rootfsCloned = true
		}
	}
	plan.rootfsClone = time.Since(reflinkStarted)

	client := d.newClient(state.APIAddress)
	defer client.Close()
	dumpClient := client
	var dumpDir string
	if !plan.spilled {
		// A private target lets admission fence an abandoned request without
		// touching the jail's restore files or a later attempt's output.
		dumpDir, err = os.MkdirTemp(dumpParent, ".vmm-dump-")
		if err != nil {
			return snapshotcapacity.MetadataError(fmt.Errorf("prepare private snapshot dump directory: %w", err))
		}
		defer os.RemoveAll(dumpDir)
		socket, err := plan.capacity.ArmWriter(state.APIAddress, dumpDir)
		if err != nil {
			return snapshotcapacity.MetadataError(fmt.Errorf("register snapshot VMM writer: %w", err))
		}
		defer socket.Close()
		dumpClient = NewClient(snapshotcapacity.WriterSocket(socket))
		defer dumpClient.Close()
		dumpTarget = dumpDir
		if plan.jailed {
			dumpTarget = filepath.Join("/", jailerSnapshotDumpDir, filepath.Base(dumpDir))
		}
	}

	pauseStarted := time.Now()
	if err := client.Pause(ctx); err != nil {
		plan.pauseWindow = time.Since(pauseStarted)
		return fmt.Errorf("pause microVM: %w", err)
	}
	plan.pauseAPI = time.Since(pauseStarted)
	klog.InfoS("firecracker sandbox paused for dump",
		"sandboxID", plan.sandboxID, "snapshotId", plan.snapshotID, "spilled", plan.spilled,
		"rootfsCloned", rootfsCloned)
	dumpErr := func() error {
		if !rootfsCloned && !ociRoot {
			copyStarted := time.Now()
			if err := copyReflinkOrCopy(rootfs, stagedRootfs); err != nil {
				return fmt.Errorf("copy instance rootfs: %w", err)
			}
			plan.rootfsCopy = time.Since(copyStarted)
		}
		dumpStarted := time.Now()
		err := dumpClient.CreateSnapshot(ctx, SnapshotCreateRequest{
			SnapshotType: "Full",
			SnapshotPath: filepath.Join(dumpTarget, jailedDumpVMStateName),
			MemFilePath:  filepath.Join(dumpTarget, jailedDumpMemoryName),
		})
		plan.dumpAPI = time.Since(dumpStarted)
		if err != nil {
			return fmt.Errorf("create Firecracker snapshot: %w", err)
		}
		if !plan.spilled {
			plan.capacity.FinishWriter()
		}
		if ociRoot {
			copyStarted := time.Now()
			if err := captureOCIUpper(d.ociRoot(), plan.sandboxID, plan.staging); err != nil {
				return fmt.Errorf("freeze OverlayBD private upper: %w", err)
			}
			plan.rootfsCopy = time.Since(copyStarted)
		}
		return nil
	}()
	// The VM resumes regardless of the dump outcome: the business-visible
	// pause window closes here.
	resumeStarted := time.Now()
	_, resumeErr := resumeVM(ctx, client, plan.bootTimeout)
	// The pause window is closed: the next VM of this Fastlet may pause while
	// this dump is moved out of the jail / spill area (its own directory).
	releasePauseWindow()
	if resumeErr != nil {
		plan.pauseWindow = time.Since(pauseStarted)
		if dumpErr != nil {
			return errors.Join(dumpErr, fmt.Errorf("resume microVM after failed dump: %w", resumeErr))
		}
		return fmt.Errorf("resume microVM after snapshot: %w", resumeErr)
	}
	plan.resumeAPI = time.Since(resumeStarted)
	plan.pauseWindow = time.Since(pauseStarted)
	if dumpErr != nil {
		return dumpErr
	}
	klog.InfoS("firecracker sandbox resumed after dump",
		"sandboxID", plan.sandboxID, "snapshotId", plan.snapshotID, "pauseWindow", plan.pauseWindow.String(),
		"rootfsClone", plan.rootfsClone.String(), "rootfsCopy", plan.rootfsCopy.String(),
		"pauseAPI", plan.pauseAPI.String(), "dumpAPI", plan.dumpAPI.String(), "resumeAPI", plan.resumeAPI.String())
	if !plan.spilled {
		for dumped, staged := range map[string]string{
			jailedDumpVMStateName: vmstateSnapshotName,
			jailedDumpMemoryName:  memorySnapshotName,
		} {
			if err := os.Rename(filepath.Join(dumpDir, dumped), filepath.Join(plan.staging, staged)); err != nil {
				return fmt.Errorf("move dumped %s into staging: %w", dumped, err)
			}
		}
		return nil
	}

	// Spilled: relocate the dump into the publish staging OUTSIDE the pause
	// window (cross-device tmpfs→StateRoot is a plain copy). The jail's
	// spill bind persists with the sandbox and is released at its deletion.
	moveStarted := time.Now()
	for dumped, staged := range map[string]string{
		jailedDumpVMStateName: vmstateSnapshotName,
		jailedDumpMemoryName:  memorySnapshotName,
	} {
		if err := relocateSpilled(plan, filepath.Join(spillDir, dumped), filepath.Join(plan.staging, staged)); err != nil {
			return fmt.Errorf("move spilled %s into the staging directory: %w", dumped, err)
		}
	}
	plan.spillMove = time.Since(moveStarted)
	return nil
}

// vaultBundleName / policyBundleName are the staged state bundle files of a
// snapshot set. The names are owned by the shared protocol package: the
// publisher uploads and the pull layer materializes the same names, so a
// rename anywhere must go through there.
const (
	vaultBundleName  = agentprotocol.VaultBundleName
	policyBundleName = agentprotocol.PolicyBundleName
)

// stageCheckpointVault exports the subject's egress vault into the checkpoint
// staging directory (no-op without a mover). The Handler copies the file
// itself: a successful export with no file at the target simply means the
// subject held no vault; any transfer failure fails the checkpoint so the
// egress-local file survives for the retry.
func (d *Driver) stageCheckpointVault(ctx context.Context, sandboxUID, staging string) error {
	d.mu.RLock()
	mover := d.stateMover
	d.mu.RUnlock()
	if mover == nil {
		return nil //nolint:nilerr // no mover wired: state transfers disabled
	}
	if err := mover.ExportState(ctx, sandboxUID, runtimecontract.StateKindVault, filepath.Join(staging, vaultBundleName)); err != nil {
		return fmt.Errorf("export egress vault for the checkpoint bundle: %w", err)
	}
	return nil
}

// stageCheckpointPolicy exports the subject's egress-recorded network policy
// into the checkpoint staging directory (no-op without a mover). Checkpoint
// snapshots only — the export seals the subject on the egress side, and a
// template's completion path never imports, so a template export would
// leave the still-running source without policy CRUD. Same failure posture
// as the vault: a transfer failure fails the checkpoint so the egress-local
// file survives for the retry.
func (d *Driver) stageCheckpointPolicy(ctx context.Context, sandboxUID, staging string) error {
	d.mu.RLock()
	mover := d.stateMover
	d.mu.RUnlock()
	if mover == nil {
		return nil //nolint:nilerr // no mover wired: state transfers disabled
	}
	if err := mover.ExportState(ctx, sandboxUID, runtimecontract.StateKindPolicy, filepath.Join(staging, policyBundleName)); err != nil {
		return fmt.Errorf("export egress policy for the snapshot bundle: %w", err)
	}
	return nil
}

// stageTemplateState exports the subject's egress state files (vault,
// recorded policy) into the template staging directory WITHOUT sealing the
// subject — the HandlerStatus.TemplateStateExport semantics, so the
// still-running source keeps full relay CRUD (a template's completion path
// never imports). A silent no-op without a mover or when the mover carries
// no template-carry capability. A Handler WITHOUT the capability is a LOUD
// failure (the mover surfaces it): a snapshot must be a complete capture,
// and publishing a state-less template as if it were the source's state is
// exactly the regression to avoid. Any transfer failure fails the template
// with the handler's reason.
func (d *Driver) stageTemplateState(ctx context.Context, sandboxUID, staging string) error {
	d.mu.RLock()
	mover := d.stateMover
	d.mu.RUnlock()
	if mover == nil {
		return nil //nolint:nilerr // no mover wired: state transfers disabled
	}
	carrier, ok := mover.(interface {
		ExportTemplateState(ctx context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error
	})
	if !ok {
		return nil //nolint:nilerr // mover without the template-carry capability
	}
	for _, state := range []struct {
		kind  runtimecontract.StateKind
		name  string
		stage func() error
	}{
		{runtimecontract.StateKindVault, "vault", func() error {
			return carrier.ExportTemplateState(ctx, sandboxUID, runtimecontract.StateKindVault, filepath.Join(staging, vaultBundleName))
		}},
		{runtimecontract.StateKindPolicy, "policy", func() error {
			return carrier.ExportTemplateState(ctx, sandboxUID, runtimecontract.StateKindPolicy, filepath.Join(staging, policyBundleName))
		}},
	} {
		if err := state.stage(); err != nil {
			return fmt.Errorf("export egress %s for the template bundle: %w", state.name, err)
		}
	}
	return nil
}

// importTemplateCarry lands a template-borne state record as the fresh
// subject's seed, for a fresh boot whose template bundle carries state files
// (the clone boots with the template's state, re-stamped to the clone's
// fence at its first registration). Resume restores take the restore-import
// path instead; the landing is a silent no-op without a mover, without the
// mover's template-carry capability, or when the template bundle carries no
// state. Provenance is manifest-enforced exactly like the restore import
// (sha256 + size, stat-first bounded); every rejected posture degrades the
// clone to the CRD seed and never fails the create.
func (d *Driver) importTemplateCarry(ctx context.Context, spec fastletapi.SandboxDesiredSpec, restoreRef, bundleDir, sandboxUID string) {
	if spec.Restore != nil {
		return //nolint:nilerr // restores take the restore-import path
	}
	d.mu.RLock()
	mover := d.stateMover
	d.mu.RUnlock()
	if mover == nil {
		return
	}
	carrier, ok := mover.(interface {
		ImportTemplateState(ctx context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error
	})
	if !ok {
		return //nolint:nilerr // mover without the template-carry capability
	}
	for _, state := range []struct {
		kind      runtimecontract.StateKind
		bundle    string
		maxBytes  int64
		marker    func(string) (*fileMarker, bool, error)
		sentinelM error
		sentinelU error
	}{
		{runtimecontract.StateKindVault, vaultBundleName, maxVaultBundleBytes, vaultManifestMarker, errVaultBundleMissing, errVaultBundleUnlisted},
		{runtimecontract.StateKindPolicy, policyBundleName, maxPolicyBundleBytes, policyManifestMarker, errPolicyBundleMissing, errPolicyBundleUnlisted},
	} {
		bundlePath := filepath.Join(bundleDir, state.bundle)
		marker, markerPresent, markerErr := state.marker(bundleDir)
		if markerErr != nil {
			klog.ErrorS(markerErr, "read the template manifest for the "+string(state.kind)+" provenance failed; the clone degrades to the CRD seed",
				"sandboxID", sandboxUID, "template", restoreRef)
			continue
		}
		importRestoreBundle(ctx, importPlan{
			sandboxUID: sandboxUID,
			sharedDir:  d.stateImportDir(restoreRef, sandboxUID),
			restoreRef: restoreRef, path: bundlePath, marker: marker, markerPresent: markerPresent,
			maxBytes: state.maxBytes,
			subject:  "template " + string(state.kind),
			degrade:  "the clone degrades to the CRD seed",
			importIt: func(path string) error {
				return carrier.ImportTemplateState(ctx, sandboxUID, state.kind, path)
			},
			sentinelMissing:  state.sentinelM,
			sentinelUnlisted: state.sentinelU,
			sentinelMismatch: errPolicyBundleMismatch,
		})
	}
}

// maxVaultBundleBytes bounds the vault bundle file buffered for provenance
// verification. The vault is decoupled from the binding-input cap, so the
// bound is its own (generous) limit; nothing larger is ever legitimate.
const maxVaultBundleBytes = 4 << 20

// maxPolicyBundleBytes bounds the policy bundle file buffered for provenance
// verification (≈1 MiB): the egress caps recorded policy files at
// MaxEncodedPolicyFileBytes (≈68 KiB), so nothing larger is ever legitimate.
const maxPolicyBundleBytes = 1 << 20

// importRestoreVault delivers a restored checkpoint's vault bundle file to
// egress — before the data plane becomes ready. Only a resumed checkpoint
// carries the file (golden-image caches never do); a nil mover is a no-op.
// The committed manifest's platform.stateFiles entry is the provenance:
// an authorized-but-missing file, a read failure, a marker/size/digest
// mismatch, or an import failure all degrade the subject's vault
// fail-closed and observably — mirroring the corrupt vault file posture at
// registration. The Handler reads the bundle file itself; the driver only
// verifies it and hands over the path.
func (d *Driver) importRestoreVault(ctx context.Context, spec fastletapi.SandboxDesiredSpec, restoreRef, vmstatePath, sandboxUID string) {
	if spec.Restore == nil {
		return
	}
	d.mu.RLock()
	mover := d.stateMover
	d.mu.RUnlock()
	if mover == nil {
		return
	}
	bundleDir := filepath.Dir(vmstatePath)
	vaultPath := filepath.Join(bundleDir, vaultBundleName)

	marker, markerPresent, markerErr := vaultManifestMarker(bundleDir)
	if markerErr != nil {
		klog.ErrorS(markerErr, "read the checkpoint manifest for the vault provenance failed; the restored Sandbox vault degrades",
			"sandboxID", sandboxUID, "checkpoint", restoreRef, "file", vaultPath)
		return
	}

	importRestoreBundle(ctx, importPlan{
		sandboxUID: sandboxUID,
		sharedDir:  d.stateImportDir(restoreRef, sandboxUID),
		restoreRef: restoreRef, path: vaultPath, marker: marker, markerPresent: markerPresent,
		maxBytes: maxVaultBundleBytes,
		subject:  "vault",
		degrade:  "the restored Sandbox vault degrades",
		importIt: func(path string) error {
			return mover.ImportState(ctx, sandboxUID, runtimecontract.StateKindVault, path)
		},
		sentinelMissing:  errVaultBundleMissing,
		sentinelUnlisted: errVaultBundleUnlisted,
		sentinelMismatch: errVaultBundleMismatch,
	})
}

// importRestorePolicy delivers a restored checkpoint's recorded-policy bundle
// file to egress — before the data plane becomes ready, so the imported
// record is authoritative over the SET_BINDING replay that seeds the
// bootstrap binding input. Only a resumed checkpoint carries the file; a nil
// mover is a no-op. The committed manifest's policy.json files entry is the
// enforced provenance (sha256 + size, stat-first bounded): anything
// unverified is never delivered, and the restored subject keeps the
// bootstrap binding policy — the pre-transfer semantics, observably.
func (d *Driver) importRestorePolicy(ctx context.Context, spec fastletapi.SandboxDesiredSpec, restoreRef, vmstatePath, sandboxUID string) {
	if spec.Restore == nil {
		return
	}
	d.mu.RLock()
	mover := d.stateMover
	d.mu.RUnlock()
	if mover == nil {
		return
	}
	bundleDir := filepath.Dir(vmstatePath)
	policyPath := filepath.Join(bundleDir, policyBundleName)

	marker, markerPresent, markerErr := policyManifestMarker(bundleDir)
	if markerErr != nil {
		klog.ErrorS(markerErr, "read the snapshot manifest for the policy provenance failed; the restored Sandbox keeps the bootstrap binding policy",
			"sandboxID", sandboxUID, "checkpoint", restoreRef, "file", policyPath)
		return
	}

	importRestoreBundle(ctx, importPlan{
		sandboxUID: sandboxUID,
		sharedDir:  d.stateImportDir(restoreRef, sandboxUID),
		restoreRef: restoreRef, path: policyPath, marker: marker, markerPresent: markerPresent,
		maxBytes: maxPolicyBundleBytes,
		subject:  "policy",
		degrade:  "the restored Sandbox keeps the bootstrap binding policy",
		importIt: func(path string) error {
			return mover.ImportState(ctx, sandboxUID, runtimecontract.StateKindPolicy, path)
		},
		sentinelMissing:  errPolicyBundleMissing,
		sentinelUnlisted: errPolicyBundleUnlisted,
		sentinelMismatch: errPolicyBundleMismatch,
	})
}

// importPlan carries one restore-side state bundle delivery: the verified
// hand-over of a manifest-provenanced bundle file to the mover.
type importPlan struct {
	sharedDir     string // OCI mounts are container-private; handlers need a shared file.
	sandboxUID    string
	restoreRef    string
	path          string
	marker        *fileMarker
	markerPresent bool
	maxBytes      int64
	// subject names the state slice in log lines ("vault", "policy");
	// degrade names the observable consequence of a failed delivery.
	subject string
	degrade string
	// importIt performs the handler hand-over once provenance holds (the
	// caller's closure captures the mover and the state kind).
	importIt func(string) error
	// sentinels mark the degradation cause in the log line.
	sentinelMissing, sentinelUnlisted, sentinelMismatch error
}

// importRestoreBundle verifies one staged bundle file against its manifest
// provenance and hands it to the mover. Every rejected posture (missing
// file, unlisted file, size/digest mismatch, read or import failure) is a
// logged degradation that never fails the restore: the control plane has
// already resumed the Sandbox, and the subject's state on the handler
// degrades fail-closed (vault) or to the binding-input fallback (policy) —
// both observable.
func importRestoreBundle(ctx context.Context, plan importPlan) {
	info, statErr := os.Stat(plan.path)
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			if plan.markerPresent {
				// The manifest authorizes state but the bundle file is
				// gone (partial cache damage): never a silent skip.
				klog.ErrorS(plan.sentinelMissing, "snapshot manifest authorizes "+plan.subject+" but the bundle file is missing; "+plan.degrade,
					"sandboxID", plan.sandboxUID, "checkpoint", plan.restoreRef, "file", plan.path)
			}
			return //nolint:nilerr // no manifest-listed state: nothing to import
		}
		klog.ErrorS(statErr, "read bundled egress "+plan.subject+" failed; "+plan.degrade,
			"sandboxID", plan.sandboxUID, "checkpoint", plan.restoreRef, "file", plan.path)
		return //nolint:nilerr // already logged
	}
	if !plan.markerPresent {
		klog.ErrorS(plan.sentinelUnlisted, "bundled "+plan.subject+" file is not listed by the snapshot manifest; "+plan.degrade,
			"sandboxID", plan.sandboxUID, "checkpoint", plan.restoreRef, "file", plan.path)
		return //nolint:nilerr // unverified state bytes are never delivered
	}
	// Stat-first bounds: the whole file is never buffered before the size
	// contract holds, so a corrupted/replaced file cannot grow the driver's
	// memory arbitrarily.
	if info.Size() != plan.marker.SizeBytes || info.Size() > plan.maxBytes {
		klog.ErrorS(plan.sentinelMismatch, "bundled "+plan.subject+" size mismatches the manifest entry; "+plan.degrade,
			"sandboxID", plan.sandboxUID, "checkpoint", plan.restoreRef, "file", plan.path,
			"stagedBytes", info.Size(), "manifestBytes", plan.marker.SizeBytes)
		return //nolint:nilerr // already logged
	}
	bundleData, readErr := os.ReadFile(plan.path)
	if readErr != nil {
		klog.ErrorS(readErr, "read bundled egress "+plan.subject+" failed; "+plan.degrade,
			"sandboxID", plan.sandboxUID, "checkpoint", plan.restoreRef, "file", plan.path)
		return //nolint:nilerr // already logged
	}
	if plan.marker.SHA256 != artifacts.SHA256Of(bundleData) {
		klog.ErrorS(plan.sentinelMismatch, "bundled "+plan.subject+" digest mismatches the manifest entry; "+plan.degrade,
			"sandboxID", plan.sandboxUID, "checkpoint", plan.restoreRef, "file", plan.path)
		return //nolint:nilerr // unverified state bytes are never delivered
	}
	if importErr := deliverStateBundle(plan, bundleData); importErr != nil {
		klog.ErrorS(importErr, "egress "+plan.subject+" import failed; "+plan.degrade,
			"sandboxID", plan.sandboxUID, "checkpoint", plan.restoreRef)
	}
}

// stateImportDir selects an ordinary shared directory for OCI state handoff.
// Native bundles already live on the shared filesystem.
func (d *Driver) stateImportDir(reference, sandboxUID string) string {
	if !strings.HasPrefix(reference, ocitemplate.Prefix) {
		return ""
	}
	return filepath.Join(d.config.StateRoot, sandboxStateDir, sandboxUID)
}

func deliverStateBundle(plan importPlan, verified []byte) error {
	if plan.sharedDir == "" {
		return plan.importIt(plan.path)
	}
	staging, err := os.MkdirTemp(plan.sharedDir, "state-import-")
	if err != nil {
		return fmt.Errorf("stage verified state for handler: %w", err)
	}
	defer func() {
		if err := os.RemoveAll(staging); err != nil {
			klog.ErrorS(err, "remove temporary state import directory failed", "directory", staging)
		}
	}()
	path := filepath.Join(staging, filepath.Base(plan.path))
	if err := os.WriteFile(path, verified, 0600); err != nil {
		return fmt.Errorf("write verified state for handler: %w", err)
	}
	return plan.importIt(path)
}

// fileMarker is a manifest provenance entry: a sha256 + size pair that
// authorizes exactly one bundle file content.
type fileMarker = artifacts.ManifestFile

// sentinel degradation causes of the restore import; the log line carries
// the specifics.
var (
	errVaultBundleMissing  = errors.New("vault bundle file missing")
	errVaultBundleUnlisted = errors.New("vault bundle file not listed by the manifest")
	errVaultBundleMismatch = errors.New("vault bundle does not match the manifest entry")

	errPolicyBundleMissing  = errors.New("policy bundle file missing")
	errPolicyBundleUnlisted = errors.New("policy bundle file not listed by the manifest")
	errPolicyBundleMismatch = errors.New("policy bundle does not match the manifest entry")
)

// vaultManifestMarker resolves vault provenance from platform.stateFiles.
func vaultManifestMarker(bundleDir string) (*fileMarker, bool, error) {
	return stateFileMarker(bundleDir, vaultBundleName)
}

func policyManifestMarker(bundleDir string) (*fileMarker, bool, error) {
	return stateFileMarker(bundleDir, policyBundleName)
}

func stateFileMarker(bundleDir, name string) (*fileMarker, bool, error) {
	raw, err := os.ReadFile(filepath.Join(bundleDir, snapshotManifestName))
	if err != nil {
		return nil, false, err
	}
	document, err := artifacts.DecodeVMManifest(raw)
	if err != nil {
		return nil, false, err
	}
	if document.Platform == nil {
		return nil, false, nil
	}
	entry, exists := document.Platform.StateFiles[name]
	if !exists {
		return nil, false, nil
	}
	return &entry, true, nil
}

// stagedBundleFiles validates the optional state bundle files of the staged
// set and returns the full bundle file list. Mirrors the publish side
// (PublishImage): only absence skips a file, any other stat failure fails
// the assembly — a transient error here would otherwise produce a manifest
// that omits a staged file while the publish still uploads the orphaned
// bytes. The state files ride the bundle OPAQUELY: the manifest only
// references them (files + SHA256SUMS), the driver never parses their
// content, and the egress import re-stamps them at restore.
func stagedBundleFiles(staging string) ([]string, error) {
	bundleFiles := []string{publishedRootfsName, vmstateSnapshotName, memorySnapshotName}
	for _, bundleName := range []string{vaultBundleName, policyBundleName} {
		if _, statErr := os.Stat(filepath.Join(staging, bundleName)); errors.Is(statErr, os.ErrNotExist) {
			continue
		} else if statErr != nil {
			return nil, fmt.Errorf("stat staged %s: %w", bundleName, statErr)
		}
		bundleFiles = append(bundleFiles, bundleName)
	}
	return bundleFiles, nil
}

func manifestSection(document map[string]json.RawMessage, name string) (map[string]json.RawMessage, error) {
	section := map[string]json.RawMessage{}
	if value := document[name]; len(value) > 0 {
		if err := json.Unmarshal(value, &section); err != nil {
			return nil, err
		}
	}
	if section == nil {
		section = map[string]json.RawMessage{}
	}
	return section, nil
}

type snapshotManifestEntries struct {
	Files, StateFiles     map[string]artifacts.ManifestFile
	RootfsSize, SizeBytes int64
	Cache                 map[string]string
	Names                 []string
}

func collectSnapshotManifestEntries(staging string, isOCI bool) (snapshotManifestEntries, error) {
	bundleFiles, err := stagedBundleFiles(staging)
	if err != nil {
		return snapshotManifestEntries{}, err
	}

	if isOCI {
		bundleFiles = bundleFiles[1:]
	}
	files, stateFiles := map[string]artifacts.ManifestFile{}, map[string]artifacts.ManifestFile{}
	var sizeBytes, rootfsSize int64
	cache := map[string]string{}
	for _, name := range bundleFiles {
		file, err := artifacts.FileEntry(filepath.Join(staging, name), cache)
		if err != nil {
			return snapshotManifestEntries{}, err
		}
		sizeBytes += file.SizeBytes
		switch name {
		case vaultBundleName, policyBundleName:
			stateFiles[name] = file
		default:
			if !isOCI {
				files[name] = file
			}
		}
		if name == publishedRootfsName {
			rootfsSize = file.SizeBytes
		}
	}
	if isOCI {
		upper, err := ocitemplate.ReadRootfsUpper(staging)
		if err != nil {
			return snapshotManifestEntries{}, err
		}
		rootfsSize = upper.VirtualSizeBytes
		sizeBytes += rootfsSize
	}
	return snapshotManifestEntries{Files: files, StateFiles: stateFiles, RootfsSize: rootfsSize, SizeBytes: sizeBytes, Cache: cache, Names: bundleFiles}, nil
}

func assembleSnapshotManifest(stateRoot, ociRoot, staging, sandboxDir string, kind fastletapi.SnapshotKind) (int64, error) {
	state, err := loadState(sandboxDir)
	if err != nil {
		return 0, err
	}
	document, sourceRef, err := snapshotSourceDocument(stateRoot, ociRoot, state)
	if err != nil {
		return 0, err
	}
	isOCI := strings.HasPrefix(sourceRef, ocitemplate.Prefix)
	entries, err := collectSnapshotManifestEntries(staging, isOCI)
	if err != nil {
		return 0, err
	}
	rootfsSize := entries.RootfsSize
	files, stateFiles := entries.Files, entries.StateFiles
	// Modify only the actual disk capacity, preserving unknown machine fields.
	machine, err := manifestSection(document, "machine")
	if err != nil {
		return 0, err
	}
	if rootfsSize > 0 {
		machine["rootfsSizeMiB"], err = json.Marshal((rootfsSize + (1 << 20) - 1) >> 20)
		if err != nil {
			return 0, err
		}
	}
	document["machine"], err = json.Marshal(machine)
	if err != nil {
		return 0, err
	}
	// imageDigest continues to anchor the original build, not the latest dump.
	lineage, err := manifestSection(document, "lineage")
	if err != nil {
		return 0, err
	}
	image, err := json.Marshal(state.Config.Desired.Image)
	if err != nil {
		return 0, err
	}
	lineage["image"] = image
	document["lineage"], err = json.Marshal(lineage)
	if err != nil {
		return 0, err
	}
	platform, err := manifestSection(document, "platform")
	if err != nil {
		return 0, err
	}
	if err := setSnapshotResourceLimits(platform, state.Config.Limits); err != nil {
		return 0, err
	}
	delete(platform, "snapshotMode")
	delete(platform, "checkpoint")
	if kind == fastletapi.SnapshotKindCheckpoint {
		platform["checkpoint"], err = json.Marshal(artifacts.CheckpointOwner{SandboxUID: state.Config.Identity.SandboxUID, Namespace: state.Config.Identity.Namespace})
		if err != nil {
			return 0, err
		}
	}
	delete(platform, "stateFiles")
	if len(stateFiles) > 0 {
		platform["stateFiles"], err = json.Marshal(stateFiles)
		if err != nil {
			return 0, err
		}
	}
	document["platform"], err = json.Marshal(platform)
	if err != nil {
		return 0, err
	}
	delete(document, "files")
	if !isOCI {
		document["files"], err = json.Marshal(files)
		if err != nil {
			return 0, err
		}
	}
	if !isOCI {
		if err = artifacts.WriteSHA256SUMS(staging, entries.Names, entries.Cache); err != nil {
			return 0, err
		}
	}
	payload, err := json.MarshalIndent(document, "", "  ")
	if err != nil {
		return 0, err
	}
	if _, err = artifacts.DecodeVMManifest(payload); err != nil {
		return 0, err
	}
	if err = os.WriteFile(filepath.Join(staging, snapshotManifestName), append(payload, '\n'), 0644); err != nil { //nolint:gosec // published metadata, readable by the runtime-agent
		return 0, err
	}
	return entries.SizeBytes, nil
}

// relocateSpilled is the post-resume relocation of one spilled dump file
// (a variable so tests can observe it).
var relocateSpilled = func(_ *dumpPlan, source, target string) error {
	return copyFile(source, target)
}

func readSourceManifest(stateRoot, ociRoot, image, sandboxID string) ([]byte, error) {
	var payload []byte
	var err error
	if strings.HasPrefix(image, ocitemplate.Prefix) {
		payload, err = readPreparedOCIManifest(ociRoot, sandboxID)
	} else {
		payload, err = os.ReadFile(cachedManifestPath(stateRoot, image))
	}
	if err != nil {
		return nil, fmt.Errorf("read source image manifest: %w", err)
	}
	document, err := artifacts.DecodeVMManifest(payload)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	if document.GuestNetwork == nil {
		return nil, fmt.Errorf("%w: source image manifest carries no guestNetwork", ErrInvalidConfig)
	}
	return payload, nil
}

// OCI pack paths are Pod-private so cleanup cannot affect a replacement Pod.
func snapshotStagingPath(stateRoot, podUID, snapshotID string, oci bool) string {
	if oci {
		return filepath.Join(stateRoot, snapshotStagingDir, podUID, snapshotID)
	}
	return filepath.Join(stateRoot, snapshotStagingDir, snapshotID)
}

// Sparse upper logical sizes include holes; budget capacity against the allocated blocks that will actually be copied.
func allocatedUpperBytes(home string) (int64, error) {
	var total int64
	for _, name := range []string{"writable_data", "writable_index"} {
		info, err := os.Stat(filepath.Join(home, name))
		if err != nil {
			return 0, err
		}
		bytes := info.Size()
		if stat, ok := info.Sys().(*syscall.Stat_t); ok {
			if stat.Blocks < 0 || stat.Blocks > math.MaxInt64/512 {
				return 0, fmt.Errorf("invalid allocated block count for %s", name)
			}
			bytes = stat.Blocks * 512
		}
		if bytes < 0 || bytes > math.MaxInt64-total {
			return 0, fmt.Errorf("invalid allocated upper size for %s", name)
		}
		total += bytes
	}
	return total, nil
}

func snapshotSourceDocument(stateRoot, ociRoot string, state *SandboxState) (map[string]json.RawMessage, string, error) {
	// Capture follows source lineage: new instances read the template, while checkpoint-restored instances read the cached checkpoint; the original image may no longer be on this node.
	sourceRef, err := restoreReference(state.Config.Desired)
	if err != nil {
		return nil, "", err
	}
	raw, err := readSourceManifest(stateRoot, ociRoot, sourceRef, state.Config.Identity.SandboxUID)
	if err != nil {
		return nil, "", err
	}

	var document map[string]json.RawMessage
	if err = json.Unmarshal(raw, &document); err != nil {
		return nil, "", err
	}
	// Never upgrade an old live instance from a template inspected only now.
	if err := setSnapshotKernelDigest(document, state.BootKernelSHA256); err != nil {
		return nil, "", err
	}
	if state.Config.Desired.RootfsBootDigest != "" {
		if state.BootMachine == nil {
			return nil, "", errors.New("missing actual rootfs boot machine")
		}
		if err := setSnapshotMachineShape(document, *state.BootMachine); err != nil {
			return nil, "", err
		}
	}
	if state.BootCompatibility != nil {
		document["compatibility"], err = json.Marshal(state.BootCompatibility)
		if err != nil {
			return nil, "", err
		}
	}
	return document, sourceRef, nil
}

// Preserve kernel extension fields while carrying the running VM's provenance.
func setSnapshotKernelDigest(document map[string]json.RawMessage, sum string) error {
	var kernel map[string]json.RawMessage
	if err := json.Unmarshal(document["kernel"], &kernel); err != nil {
		return err
	}
	if kernel == nil {
		return errors.New("source kernel metadata missing")
	}
	delete(kernel, "sha256")
	if sum != "" {
		kernel["sha256"], _ = json.Marshal(sum)
	}
	encoded, err := json.Marshal(kernel)
	if err != nil {
		return err
	}
	document["kernel"] = encoded
	return nil
}

func setSnapshotMachineShape(document map[string]json.RawMessage, machine artifacts.VMMachine) error {
	fields, err := manifestSection(document, "machine")
	if err != nil {
		return err
	}
	fields["vcpuCount"], err = json.Marshal(machine.VCPUCount)
	if err != nil {
		return err
	}
	fields["memoryMiB"], err = json.Marshal(machine.MemoryMiB)
	if err != nil {
		return err
	}
	document["machine"], err = json.Marshal(fields)
	return err
}
