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
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"go.opentelemetry.io/otel/attribute"
	oteltrace "go.opentelemetry.io/otel/trace"
	"golang.org/x/sys/unix"
	"k8s.io/klog/v2"
	"oras.land/oras-go/v2/registry/remote/auth"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/firecrackervmm"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	agentpull "fast-sandbox/internal/runtime/firecracker/agent"
	agentprotocol "fast-sandbox/internal/runtime/firecracker/agent/protocol"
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

// standardVMMDir and standardFirecrackerStateRoot define the managed node
// topology that implies the exclusive-writer storage contract for native
// RootfsOnly capture. Vars so unit tests can exercise qualified paths in a temp
// root without writing to host paths.
var (
	standardVMMDir               = firecrackervmm.DefaultDir
	standardFirecrackerStateRoot = runtimecatalog.FirecrackerStateRootDir
)

func supportsNativeRootfsOnlyTopology(vmmDir, stateRoot string) bool {
	return filepath.Clean(vmmDir) == standardVMMDir &&
		filepath.Clean(stateRoot) == standardFirecrackerStateRoot
}

// validateSnapshotInput validates the mode, kind, and identifier constraints
// shared by CheckSnapshot and CreateSnapshot. CheckSnapshot runs before a
// snapshotID is generated, so requireSnapshotID is false there.
func validateSnapshotInput(input *runtimecontract.SnapshotInput, requireSnapshotID bool) (fastletapi.SnapshotMode, fastletapi.SnapshotKind, error) {
	if input == nil || input.SandboxID == "" {
		return "", "", fmt.Errorf("%w: sandboxId is required", ErrInvalidConfig)
	}
	if err := validateSandboxID(input.SandboxID); err != nil {
		return "", "", err
	}
	if requireSnapshotID {
		if input.SnapshotID == "" {
			return "", "", fmt.Errorf("%w: sandboxId and snapshotId are required", ErrInvalidConfig)
		}
		if err := validateSandboxID(input.SnapshotID); err != nil {
			return "", "", fmt.Errorf("%w: invalid snapshot id %q", ErrInvalidConfig, input.SnapshotID)
		}
	} else if input.SnapshotID != "" {
		if err := validateSandboxID(input.SnapshotID); err != nil {
			return "", "", fmt.Errorf("%w: invalid snapshot id %q", ErrInvalidConfig, input.SnapshotID)
		}
	}
	mode := fastletapi.NormalizeSnapshotMode(input.Mode)
	if mode != fastletapi.SnapshotModeFull && mode != fastletapi.SnapshotModeRootfsOnly {
		return "", "", fmt.Errorf("%w: unknown snapshot mode %q", ErrInvalidConfig, input.Mode)
	}
	kind := input.Kind
	if kind == "" {
		kind = fastletapi.SnapshotKindTemplate
	}
	switch kind {
	case fastletapi.SnapshotKindTemplate:
	case fastletapi.SnapshotKindCheckpoint:
		if mode == fastletapi.SnapshotModeRootfsOnly {
			return "", "", fmt.Errorf("%w: RootfsOnly snapshots support templates only", ErrInvalidConfig)
		}
		if input.TemplateName != "" {
			return "", "", fmt.Errorf("%w: checkpoint snapshots publish no template index; templateName must be empty", ErrInvalidConfig)
		}
	default:
		return "", "", fmt.Errorf("%w: unknown snapshot kind %q", ErrInvalidConfig, kind)
	}
	return mode, kind, nil
}

func checkRootfsVMMSelectionEligibility(selected *firecrackervmm.Selection, vmmDir string) error {
	if !selected.IsManaged(vmmDir) {
		return fmt.Errorf("%w: RootfsOnly capture requires a managed VMM release layout", runtimecontract.ErrSnapshotUnsupported)
	}
	if selected.Version != managedRootfsCaptureVersion {
		return fmt.Errorf("%w: RootfsOnly capture requires Firecracker %s; running %s",
			runtimecontract.ErrSnapshotUnsupported, managedRootfsCaptureVersion, selected.Version)
	}
	return nil
}

type snapshotCacheMapping struct {
	from string
	to   string
}

type trackedOpenCacheFile struct {
	file  *os.File
	proof agentpull.VerifiedFile
}

// snapshotCacheMappings returns the ordered staging-to-cache file mappings for
// a snapshot set, with the rootfs entry first and optional vault/policy
// bundles included when present in staging.
func snapshotCacheMappings(staging string, full bool) ([]snapshotCacheMapping, error) {
	mappings := make([]snapshotCacheMapping, 0, 6)
	mappings = append(mappings,
		snapshotCacheMapping{from: publishedRootfsName, to: rootfsImageName},
		snapshotCacheMapping{from: snapshotManifestName, to: snapshotManifestName},
	)
	if full {
		mappings = append(mappings,
			snapshotCacheMapping{from: vmstateSnapshotName, to: vmstateSnapshotName},
			snapshotCacheMapping{from: memorySnapshotName, to: memorySnapshotName},
		)
	}
	// The vault and policy files are optional bundle members; they ride
	// into the cache so the restore path finds them next to the snapshot
	// files. Mirror the assembly/publish stat contract: only absence skips
	// a file — dropping it on a transient error would corrupt the
	// node-local cache asymmetrically against the published set.
	for _, bundleName := range []string{vaultBundleName, policyBundleName} {
		if _, err := os.Stat(filepath.Join(staging, bundleName)); err == nil {
			mappings = append(mappings, snapshotCacheMapping{from: bundleName, to: bundleName})
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("stat staged %s for the cache commit: %w", bundleName, err)
		}
	}
	return mappings, nil
}

func stageSnapshotCacheFiles(staging, tmpDir string, mappings []snapshotCacheMapping, verified map[string]agentpull.VerifiedFile) (bool, map[string]trackedOpenCacheFile, error) {
	trackedOpen := make(map[string]trackedOpenCacheFile)
	pinned := true
	for _, mapping := range mappings {
		src := filepath.Join(staging, mapping.from)
		if mapping.to != snapshotManifestName {
			if f := openVerifiedStagedFile(src, verified[mapping.from]); f != nil {
				trackedOpen[mapping.to] = trackedOpenCacheFile{file: f, proof: verified[mapping.from]}
			}
		}
		dst := filepath.Join(tmpDir, mapping.to)
		linked, err := linkOrCopyFile(src, dst)
		if err != nil {
			for _, entry := range trackedOpen {
				_ = entry.file.Close()
			}
			return false, nil, fmt.Errorf("stage snapshot cache entry %s: %w", mapping.to, err)
		}
		if !linked {
			pinned = false
		}
		if mapping.to != snapshotManifestName {
			agentpull.PrepareCommittedCacheFile(dst)
		}
	}
	return pinned, trackedOpen, nil
}

// commitSnapshotCacheFiles commits the staged snapshot artifact set into the
// node-local image cache (<StateRoot>/images/<imageKey>/). The staged files
// are linked into a lock-owned commit directory rather than moved, so the
// staging directory stays intact for the subsequent remote upload while the
// shared inodes pin the cache entry against image-cache GC eviction
// (st_nlink >= 2) until the upload window closes and staging is removed. The
// boolean result reports whether every committed file is a real hardlink: a
// cross-filesystem copy fallback produces nlink-1 entries the GC cannot pin,
// so the caller must treat such a commit as unpinned and degrade local
// consumption instead of advertising it.
func commitSnapshotCacheFiles(stateRoot, reference, artifactDigest, staging string, full bool, verified map[string]agentpull.VerifiedFile, onTouch func(string)) (bool, error) {
	touch := func(ref string) {
		if onTouch != nil {
			onTouch(ref)
		}
	}
	if strings.TrimSpace(reference) == "" {
		return false, fmt.Errorf("%w: snapshot cache reference is required", ErrInvalidConfig)
	}
	if alreadyCommittedSnapshotCache(stateRoot, reference, artifactDigest) {
		if !relinkCommittedCacheToStaging(stateRoot, reference, staging, full) {
			return false, nil
		}
		touch(reference)
		return true, nil
	}
	imagesRoot := filepath.Join(stateRoot, imageCacheDir)
	tmpDir, releaseStaging, err := acquireSnapshotCacheStaging(imagesRoot, filepath.Base(staging))
	if err != nil {
		return false, err
	}
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.RemoveAll(tmpDir)
		}
		releaseStaging()
	}()
	mappings, err := snapshotCacheMappings(staging, full)
	if err != nil {
		return false, err
	}
	pinned, trackedOpen, err := stageSnapshotCacheFiles(staging, tmpDir, mappings, verified)
	if err != nil {
		return false, err
	}
	defer func() {
		for _, entry := range trackedOpen {
			_ = entry.file.Close()
		}
	}()
	cacheDir := filepath.Join(imagesRoot, imageKey(reference))
	if err := os.Rename(tmpDir, cacheDir); err != nil {
		// A concurrent commit won the rename; if it committed the identical
		// manifest digest, the set is already addressable — but this task
		// still needs its own pin on the cached files.
		if alreadyCommittedSnapshotCache(stateRoot, reference, artifactDigest) {
			if !relinkCommittedCacheToStaging(stateRoot, reference, staging, full) {
				return false, nil
			}
			touch(reference)
			return true, nil
		}
		return false, fmt.Errorf("commit snapshot cache entry: %w", err)
	}
	cleanupTmp = false
	for to, entry := range trackedOpen {
		agentpull.RecordVerifiedCacheFile(filepath.Join(cacheDir, to), entry.file, entry.proof.SHA256())
	}
	touch(reference)
	return pinned, nil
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

// linkOrCopyFile links src into dst, reporting whether the result is a real
// hardlink. A plain-copy fallback (distinct filesystems — only possible in
// non-standard layouts, since staging and the image cache share StateRoot)
// yields an nlink-1 file the image-cache GC cannot pin, and the caller must
// treat the commit as unpinned.
func linkOrCopyFile(src, dst string) (bool, error) {
	if err := os.Link(src, dst); err == nil {
		return true, nil
	}
	return false, copyFile(src, dst)
}

func relinkTempPath(staging, name string) string {
	var nonce [8]byte
	_, _ = rand.Read(nonce[:])
	return filepath.Join(staging, ".relink-"+name+"-"+hex.EncodeToString(nonce[:]))
}

// relinkCommittedCacheToStaging establishes a task-owned pin on an
// already-committed cache entry by linking each cached inode into this task's
// staging directory (via a per-call unique temporary name and atomic rename).
// Linking cache -> staging instead of replacing cache files leaves the
// committed cache untouched for concurrent readers, lets multiple concurrent
// publishing tasks stack independent hardlink pins on the same cached inodes
// (releasing one task leaves the others pinned), and synchronizes with image
// GC via imageCachePinMu so the cache entry cannot be evicted mid-relink.
func relinkCommittedCacheToStaging(stateRoot, reference, staging string, full bool) bool {
	mappings, err := snapshotCacheMappings(staging, full)
	if err != nil {
		return false
	}
	cacheDir := filepath.Join(stateRoot, imageCacheDir, imageKey(reference))

	imageCachePinMu.RLock()
	defer imageCachePinMu.RUnlock()

	type relinkOp struct {
		tmp    string
		staged string
	}
	ops := make([]relinkOp, 0, len(mappings))
	cleanup := func(pending []relinkOp) {
		for _, op := range pending {
			_ = os.Remove(op.tmp)
		}
	}
	// Phase 1: hardlink every cached file into a unique temp name inside
	// staging. Any failure leaves both staging and the cache untouched.
	for _, mapping := range mappings {
		staged := filepath.Join(staging, mapping.from)
		stagedInfo, err := os.Stat(staged)
		if err != nil {
			cleanup(ops)
			return false
		}
		cached := filepath.Join(cacheDir, mapping.to)
		cachedInfo, err := os.Stat(cached)
		if err != nil {
			cleanup(ops)
			return false
		}
		if os.SameFile(stagedInfo, cachedInfo) {
			continue
		}
		tmp := relinkTempPath(staging, mapping.from)
		if err := os.Link(cached, tmp); err != nil {
			cleanup(ops)
			return false
		}
		ops = append(ops, relinkOp{tmp: tmp, staged: staged})
	}
	// Phase 2: atomically swap each staging entry onto the cached inode.
	for i, op := range ops {
		if err := os.Rename(op.tmp, op.staged); err != nil {
			cleanup(ops[i:])
			return false
		}
	}
	return true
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

// defaultSnapshotCapacityWait bounds the best-effort GC + recheck window
// when the staging filesystem cannot hold the artifact set (a field so
// tests can shorten it).
const defaultSnapshotCapacityWait = 15 * time.Second

func ensureStagingSpaceWith(
	ctx context.Context,
	stateRoot string,
	need int64,
	freeBytes func(string) int64,
	wait time.Duration,
	triggerGC func(),
	reclaimBlobs func(context.Context, int64) error,
) error {
	if freeBytes == nil {
		freeBytes = stagingFree
	}
	if freeBytes(stateRoot) >= need {
		return nil
	}
	if triggerGC != nil {
		triggerGC()
	}
	if wait <= 0 {
		wait = defaultSnapshotCapacityWait
	}
	recoveryCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	if reclaimBlobs != nil {
		if err := reclaimBlobs(recoveryCtx, need); err != nil {
			klog.FromContext(ctx).Info("checkpoint blob capacity recovery incomplete", "err", err)
		}
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if freeBytes(stateRoot) >= need {
			return nil
		}
		select {
		case <-recoveryCtx.Done():
			free := freeBytes(stateRoot)
			klog.FromContext(ctx).Info("firecracker snapshot staging space insufficient",
				"stateRoot", stateRoot, "needBytes", need, "freeBytes", free)
			return fmt.Errorf("%w: staging needs %d bytes, %d free", runtimecontract.ErrInsufficientStorage, need, free)
		case <-time.After(3 * time.Second):
		}
	}
}

func dumpFootprintForCaptureWithDiff(
	stateRoot, ociRoot string,
	plan dumpPlan,
	statFn func(string) (os.FileInfo, error),
	spillFreeFn func(string) int64,
	diffEligible *bool,
) (need int64, assumedSpillDirect, assumedDiff bool, memBytes int64, err error) {
	if statFn == nil {
		statFn = os.Stat
	}
	state, err := loadState(plan.sandboxDir)
	if err != nil {
		return 0, false, false, 0, err
	}
	if state.Config.Limits.Memory == "" {
		return 0, false, false, 0, fmt.Errorf("sandbox spec carries no memory size")
	}
	mib, err := parseMemMiB(state.Config.Limits.Memory)
	if err != nil {
		return 0, false, false, 0, err
	}
	rootfs := filepath.Join(plan.sandboxDir, instanceRootfsName)
	if plan.jailed {
		rootfs = filepath.Join(plan.jailRoot(), rootfsImageName)
	}
	if source, e := restoreReference(state.Config.Desired); e == nil && isOCICheckpointOrTemplateRef(source) {
		rootfs = filepath.Join(filepath.Dir(rootfs), rootfsDeviceName)
	}
	info, err := statFn(rootfs)
	if err != nil {
		return 0, false, false, 0, err
	}
	rootBytes := info.Size()
	memBytes = int64(mib) << 20
	if source, e := restoreReference(state.Config.Desired); e == nil && isOCICheckpointOrTemplateRef(source) {
		// Frozen upper extents, snapfiles and compressed output are staged;
		// remote parent data is never materialized in local scratch space.
		home := filepath.Join(ociRoot, "sandboxes", plan.sandboxID, "upper")
		upperBytes, err := allocatedUpperBytes(home)
		if err != nil {
			return 0, false, false, 0, err
		}
		useDiff := false
		if diffEligible != nil {
			useDiff = *diffEligible && canUseDiffMemoryForFootprintWith(ociRoot, plan, state)
		} else {
			useDiff = canUseDiffMemoryForFootprintWith(ociRoot, plan, state)
		}
		if useDiff {
			return 3*upperBytes + memBytes + (512 << 20), false, true, memBytes, nil
		}
		memFactor := int64(3)
		if canSpillDirectForFootprintWith(plan, stateRoot, memBytes, spillFreeFn) {
			memFactor = 2
			assumedSpillDirect = true
		}
		return 3*upperBytes + memFactor*memBytes + (512 << 20), assumedSpillDirect, false, memBytes, nil
	}
	// vmstate is small; the margin covers filesystem overhead.
	return rootBytes + memBytes + (64 << 20) + memBytes/8, false, false, memBytes, nil
}

// stagingFree reports the free bytes of the filesystem holding the
// snapshot staging directory (the StateRoot).
func stagingFree(stateRoot string) int64 {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(stateRoot, &stat); err != nil {
		return 0
	}
	return int64(stat.Bavail) * int64(stat.Bsize)
}

// dumpPlan carries one serialized pause/dump/resume execution. spilled
// reports whether the dump landed on the fast spill area; pauseWindow
// covers pause→resume (the business-visible interruption).
type dumpPlan struct {
	identity             *fastletapi.SandboxIdentity
	snapshotIdentity     *fastletapi.SnapshotIdentity
	templateName         string
	stateRoot            string
	binaryName           string
	sandboxID            string
	snapshotID           string
	sandboxDir           string
	staging              string
	jailed               bool
	bootTimeout          int32
	spillRoot            string
	spillDir             string
	ociSnapshot          bool
	keepPaused           bool
	freezeRWVolumes      bool
	spilled              bool
	diffMemory           bool
	diffFallbackReason   string
	memoryLogicalBytes   int64
	memoryAllocatedBytes int64
	pauseWindow          time.Duration
	verifiedFiles        map[string]agentpull.VerifiedFile
	// rootfsHash delivers the proof of the reflinked staged rootfs, hashed
	// in the background from the clone on, so the hash runs during the
	// pause, the dump and the relocation instead of after them.
	rootfsHash chan stagedProof
}

// stagedProof is the outcome of one background staged-file hash.
type stagedProof struct {
	path  string
	proof agentpull.VerifiedFile
	err   error
}

// hashStagedRootfs hashes the staged rootfs in the background (a variable
// so tests can observe it).
var hashStagedRootfs = agentpull.HashAndTrackFile

// startRootfsHash hashes the staged rootfs in the background. Only for a
// reflink clone: it is immutable from the clone on (guest writes COW into
// the instance's own extents), so hashing it concurrently with the pause
// window is safe. The assembly still checks the proof against the file.
func (p *dumpPlan) startRootfsHash(path string) {
	p.rootfsHash = make(chan stagedProof, 1)
	go func(out chan<- stagedProof) {
		_, _, proof, err := hashStagedRootfs(path)
		out <- stagedProof{path: path, proof: proof, err: err}
	}(p.rootfsHash)
}

// discardStaging drops the staged set of a failed snapshot, after the
// background rootfs hash (which reads from it) has finished.
func (p *dumpPlan) discardStaging() {
	p.awaitRootfsHash()
	_ = os.RemoveAll(p.staging)
}

// awaitRootfsHash waits for the background rootfs hash (if any) and records
// its proof for the manifest assembly. A failed hash is dropped: the
// assembly hashes the file itself.
func (p *dumpPlan) awaitRootfsHash() {
	if p.rootfsHash == nil {
		return
	}
	result := <-p.rootfsHash
	p.rootfsHash = nil
	if result.err != nil {
		klog.InfoS("background rootfs hash failed; the manifest assembly hashes it", "path", result.path, "err", result.err)
		return
	}
	if p.verifiedFiles == nil {
		p.verifiedFiles = map[string]agentpull.VerifiedFile{}
	}
	p.verifiedFiles[filepath.Base(result.path)] = result.proof
}

// spillDirect reports whether OCI packing reads vmstate/memory straight from spillDir.
func (p dumpPlan) spillDirect() bool {
	return p.ociSnapshot && p.spilled && p.spillDir != ""
}

func (p dumpPlan) snapshotFilePath(spillName, stagedName string) string {
	if p.spillDirect() {
		return filepath.Join(p.spillDir, spillName)
	}
	return filepath.Join(p.staging, stagedName)
}

func (p dumpPlan) vmstateFilePath() string {
	return p.snapshotFilePath(jailedDumpVMStateName, vmstateSnapshotName)
}

func (p dumpPlan) memoryFilePath() string {
	return p.snapshotFilePath(jailedDumpMemoryName, memorySnapshotName)
}

func (p *dumpPlan) cleanupSpill() {
	if p.spillDir != "" {
		_ = os.RemoveAll(p.spillDir)
		p.spillDir = ""
	}
}

// jailRoot returns the jail root of the plan's Sandbox (jailer mode only).
func (p dumpPlan) jailRoot() string {
	return jailerRoot(filepath.Join(p.stateRoot, jailerChrootBaseDir), p.binaryName, truncatedSandboxID(p.sandboxID))
}

var distinctFilesystems = pathsOnDistinctFilesystems

func pathsOnDistinctFilesystems(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	var statA, statB syscall.Stat_t
	if err := syscall.Stat(a, &statA); err != nil {
		return false
	}
	if err := syscall.Stat(b, &statB); err != nil {
		return false
	}
	return statA.Dev != statB.Dev
}

func spillMemoryBytes(memoryQuantity string) (int64, bool) {
	if memoryQuantity == "" {
		return 512 << 20, true
	}
	mib, err := parseMemMiB(memoryQuantity)
	if err != nil || mib <= 0 {
		return 0, false
	}
	return int64(mib) << 20, true
}

func spillAreaHasCapacityWith(root string, memBytes int64, freeFn func(string) int64) (free, need int64, ok bool) {
	if freeFn == nil {
		freeFn = stagingFree
	}
	need = spillNeedBytes(memBytes)
	free = freeFn(root)
	return free, need, free >= need
}

func canSpillDirectForFootprintWith(plan dumpPlan, stateRoot string, memBytes int64, freeFn func(string) int64) bool {
	if plan.spillRoot == "" || memBytes <= 0 {
		return false
	}
	if !distinctFilesystems(plan.spillRoot, stateRoot) {
		return false
	}
	if _, _, ok := spillAreaHasCapacityWith(plan.spillRoot, memBytes, freeFn); !ok {
		return false
	}
	if plan.jailed {
		info, err := os.Stat(filepath.Join(plan.jailRoot(), jailerSpillDirName))
		if err != nil || !info.IsDir() {
			return false
		}
	}
	return true
}

func finalizeStagedDump(plan *dumpPlan, dumpSpan oteltrace.Span, spillDir, jailDumpDir string) error {
	if !plan.spilled {
		if plan.jailed {
			// Move the chroot-local dump into the staging directory: the
			// jailed VMM wrote under its own credentials, but the files are
			// regular and movable by this (privileged) driver.
			for dumped, staged := range map[string]string{
				jailedDumpVMStateName: vmstateSnapshotName,
				jailedDumpMemoryName:  memorySnapshotName,
			} {
				if err := os.Rename(filepath.Join(jailDumpDir, dumped), filepath.Join(plan.staging, staged)); err != nil {
					return fmt.Errorf("move dumped %s out of the jail root: %w", dumped, err)
				}
			}
		}
		recordMemoryDumpStats(dumpSpan, plan)
		return nil
	}

	if plan.spillDirect() {
		// OCI pack reads spillDir directly and removes it on completion.
		dumpSpan.SetAttributes(
			attribute.Bool("fast_sandbox.spill_direct", true),
			attribute.Int64("fast_sandbox.spill_relocate_ms", 0),
		)
		recordMemoryDumpStats(dumpSpan, plan)
		return nil
	}

	// Spilled: relocate the dump into the publish staging OUTSIDE the pause
	// window (cross-device tmpfs→StateRoot is a plain copy). The jail's
	// spill bind persists with the sandbox and is released at its deletion.
	relocateStarted := time.Now()
	for dumped, staged := range map[string]string{
		jailedDumpVMStateName: vmstateSnapshotName,
		jailedDumpMemoryName:  memorySnapshotName,
	} {
		if err := relocateSpilled(plan, filepath.Join(spillDir, dumped), filepath.Join(plan.staging, staged)); err != nil {
			plan.cleanupSpill()
			return fmt.Errorf("move spilled %s into the staging directory: %w", dumped, err)
		}
	}
	plan.cleanupSpill()
	dumpSpan.SetAttributes(
		attribute.Bool("fast_sandbox.spill_direct", false),
		attribute.Int64("fast_sandbox.spill_relocate_ms", time.Since(relocateStarted).Milliseconds()),
	)
	recordMemoryDumpStats(dumpSpan, plan)
	return nil
}

func recordMemoryDumpStats(span oteltrace.Span, plan *dumpPlan) {
	snapshotType := artifacts.MemorySnapshotTypeFull
	if plan.diffMemory {
		snapshotType = artifacts.MemorySnapshotTypeDiff
	}
	span.SetAttributes(attribute.String("fast_sandbox.snapshot_type", snapshotType))
	logical, allocated, err := artifacts.AllocatedFileBytes(plan.memoryFilePath())
	if err != nil {
		return
	}
	plan.memoryLogicalBytes = logical
	plan.memoryAllocatedBytes = allocated
	span.SetAttributes(
		attribute.Int64("fast_sandbox.memory_logical_bytes", logical),
		attribute.Int64("fast_sandbox.memory_allocated_bytes", allocated),
	)
}

// vaultBundleName / policyBundleName are the staged state bundle files of a
// snapshot set. The names are owned by the shared protocol package: the
// publisher uploads and the pull layer materializes the same names, so a
// rename anywhere must go through there.
const (
	vaultBundleName  = agentprotocol.VaultBundleName
	policyBundleName = agentprotocol.PolicyBundleName
)

// maxVaultBundleBytes bounds the vault bundle file buffered for provenance
// verification. The vault is decoupled from the binding-input cap, so the
// bound is its own (generous) limit; nothing larger is ever legitimate.
const maxVaultBundleBytes = 4 << 20

// maxPolicyBundleBytes bounds the policy bundle file buffered for provenance
// verification (≈1 MiB): the egress caps recorded policy files at
// MaxEncodedPolicyFileBytes (≈68 KiB), so nothing larger is ever legitimate.
const maxPolicyBundleBytes = 1 << 20

// importPlan carries one restore-side state bundle delivery: the verified
// hand-over of a manifest-provenanced bundle file to the mover.
type importPlan struct {
	sharedDir string // OCI mounts are container-private; handlers need a shared file.
	path      string
	importIt  func(string) error
}

func deliverStateBundle(plan importPlan, verified []byte) error {
	if plan.sharedDir == "" {
		return plan.importIt(plan.path)
	}
	if err := os.MkdirAll(plan.sharedDir, 0o755); err != nil {
		return fmt.Errorf("create shared state import directory: %w", err)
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
	if err := os.WriteFile(path, verified, 0o600); err != nil {
		return fmt.Errorf("write verified state for handler: %w", err)
	}
	return plan.importIt(path)
}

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
	MemorySnapshot        *artifacts.VMMemorySnapshot
	Cache                 map[string]string
	Names                 []string
	// Verified holds the proof of every hashed staged file (staged name ->
	// digest bound to the file identity it was computed on).
	Verified map[string]agentpull.VerifiedFile
}

func inspectStagedMemorySnapshot(staging, memoryPath string, isOCI bool) *artifacts.VMMemorySnapshot {
	if memoryPath == "" {
		memoryPath = filepath.Join(staging, memorySnapshotName)
	}
	logical, allocated, err := artifacts.AllocatedFileBytes(memoryPath)
	if err != nil || logical <= 0 {
		return nil
	}
	snapType := artifacts.MemorySnapshotTypeFull
	if isOCI {
		if _, parentErr := os.Stat(filepath.Join(staging, ocitemplate.SnapfilesParentName)); parentErr == nil {
			snapType = artifacts.MemorySnapshotTypeDiff
		}
	}
	return &artifacts.VMMemorySnapshot{
		Type:           snapType,
		LogicalBytes:   logical,
		AllocatedBytes: allocated,
	}
}

func statStagedOCISnapshotFile(staging, name, vmstatePath, memoryPath string) (int64, error) {
	fullPath := filepath.Join(staging, name)
	switch name {
	case vmstateSnapshotName:
		if vmstatePath != "" {
			fullPath = vmstatePath
		}
	case memorySnapshotName:
		if memoryPath != "" {
			fullPath = memoryPath
		}
	}
	info, err := os.Stat(fullPath)
	if err != nil {
		return 0, err
	}
	if !info.Mode().IsRegular() {
		return 0, fmt.Errorf("staged %s is not a regular file", name)
	}
	return info.Size(), nil
}

// manifestHashedNames returns the staged files whose digest goes into the
// manifest. The memory and vmstate of an OCI set are sized, not hashed.
func manifestHashedNames(bundleFiles []string, isOCI bool) []string {
	names := make([]string, 0, len(bundleFiles))
	for _, name := range bundleFiles {
		if isOCI && (name == vmstateSnapshotName || name == memorySnapshotName) {
			continue
		}
		names = append(names, name)
	}
	return names
}

// collectSnapshotManifestEntries describes the staged files of a snapshot
// set. Digests proven earlier (known) are reused while their proof still
// matches the file; the other files are hashed concurrently.
func collectSnapshotManifestEntries(staging, vmstatePath, memoryPath string, isOCI bool, known map[string]agentpull.VerifiedFile) (snapshotManifestEntries, error) {
	bundleFiles, err := stagedBundleFiles(staging)
	if err != nil {
		return snapshotManifestEntries{}, err
	}

	if isOCI {
		bundleFiles = bundleFiles[1:]
	}
	files, stateFiles := map[string]artifacts.ManifestFile{}, map[string]artifacts.ManifestFile{}
	var sizeBytes, rootfsSize int64
	cache, verified, err := hashStagedFiles(staging, manifestHashedNames(bundleFiles, isOCI), known)
	if err != nil {
		return snapshotManifestEntries{}, err
	}
	for _, name := range bundleFiles {
		if isOCI && (name == vmstateSnapshotName || name == memorySnapshotName) {
			size, statErr := statStagedOCISnapshotFile(staging, name, vmstatePath, memoryPath)
			if statErr != nil {
				return snapshotManifestEntries{}, statErr
			}
			sizeBytes += size
			continue
		}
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
	return snapshotManifestEntries{
		Files:          files,
		StateFiles:     stateFiles,
		RootfsSize:     rootfsSize,
		SizeBytes:      sizeBytes,
		MemorySnapshot: inspectStagedMemorySnapshot(staging, memoryPath, isOCI),
		Cache:          cache,
		Names:          bundleFiles,
		Verified:       verified,
	}, nil
}

// hashStagedFile hashes one staged file and proves the file identity it
// hashed (a variable so tests can count the reads).
var hashStagedFile = agentpull.HashAndTrackFile

// hashStagedFiles returns the checksum cache of the named staged files
// (path -> sha256) and their proofs (name -> VerifiedFile). A file whose
// proof in known still matches it is not read again. The other files are
// hashed concurrently, so the set costs its largest file instead of the sum
// of all of them; SHA256File and HashAndTrackFile use per-call buffers.
func hashStagedFiles(staging string, names []string, known map[string]agentpull.VerifiedFile) (map[string]string, map[string]agentpull.VerifiedFile, error) {
	cache := make(map[string]string, len(names))
	verified := make(map[string]agentpull.VerifiedFile, len(names))
	// Known digests go into the maps before any hashing goroutine starts:
	// from then on only the goroutines write them, under the lock.
	var misses []string
	for _, name := range names {
		path := filepath.Join(staging, name)
		if proof, ok := known[name]; ok && proofHolds(path, proof) {
			cache[path] = proof.SHA256()
			verified[name] = proof
			continue
		}
		misses = append(misses, name)
	}
	var (
		mu   sync.Mutex
		wg   sync.WaitGroup
		errs []error
	)
	for _, name := range misses {
		path := filepath.Join(staging, name)
		wg.Add(1)
		go func() {
			defer wg.Done()
			sum, _, proof, err := hashStagedFile(path)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, fmt.Errorf("checksum %s: %w", name, err))
				return
			}
			cache[path] = sum
			verified[name] = proof
		}()
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, nil, err
	}
	return cache, verified, nil
}

// proofHolds reports whether path is still the unmodified file proof was
// computed on.
func proofHolds(path string, proof agentpull.VerifiedFile) bool {
	file, err := os.Open(path)
	if err != nil {
		return false
	}
	defer file.Close()
	return proof.MatchesFile(file)
}

// assembleSnapshotManifestWithFiles writes the manifest and SHA256SUMS of a
// staged snapshot set (see collectSnapshotManifestEntries for known).
func assembleSnapshotManifestWithFiles(stateRoot, ociRoot, staging, sandboxDir string, kind fastletapi.SnapshotKind, vmstatePath, memoryPath string, known map[string]agentpull.VerifiedFile) (int64, error) {
	state, err := loadState(sandboxDir)
	if err != nil {
		return 0, err
	}
	document, sourceRef, err := snapshotSourceDocument(stateRoot, ociRoot, state)
	if err != nil {
		return 0, err
	}
	isOCI := isOCICheckpointOrTemplateRef(sourceRef)
	entries, err := collectSnapshotManifestEntries(staging, vmstatePath, memoryPath, isOCI, known)
	if err != nil {
		return 0, err
	}
	rootfsSize := entries.RootfsSize
	stateFiles := entries.StateFiles
	// Preserve unknown machine fields while recording the running VM configuration.
	machine, err := manifestSection(document, "machine")
	if err != nil {
		return 0, err
	}
	setMachinePCI(machine, state.BootPCIEnabled)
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
	delete(platform, "pausedVolumes")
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
	if err := applyManifestFileSections(document, staging, entries, isOCI); err != nil {
		return 0, err
	}
	payload, err := json.MarshalIndent(document, "", "  ")
	if err != nil {
		return 0, err
	}
	if _, err = artifacts.DecodeVMManifest(payload); err != nil {
		return 0, err
	}
	if err = os.WriteFile(filepath.Join(staging, snapshotManifestName), append(payload, '\n'), 0o644); err != nil { //nolint:gosec // published metadata, readable by the runtime-agent
		return 0, err
	}
	return entries.SizeBytes, nil
}

func applyManifestFileSections(document map[string]json.RawMessage, staging string, entries snapshotManifestEntries, isOCI bool) error {
	delete(document, "memorySnapshot")
	if entries.MemorySnapshot != nil {
		raw, err := json.Marshal(entries.MemorySnapshot)
		if err != nil {
			return err
		}
		document["memorySnapshot"] = raw
	}
	delete(document, "files")
	if isOCI {
		return nil
	}
	rawFiles, err := json.Marshal(entries.Files)
	if err != nil {
		return err
	}
	document["files"] = rawFiles
	return artifacts.WriteSHA256SUMS(staging, entries.Names, entries.Cache)
}

// relocateSpilled is the post-resume relocation of one spilled dump file
// (a variable so tests can observe it).
var relocateSpilled = func(plan *dumpPlan, source, target string) error {
	if filepath.Base(target) == memorySnapshotName {
		if plan != nil && plan.diffMemory {
			return copySparseExtentsStrict(source, target)
		}
		return copySparseZeroSkipping(source, target)
	}
	return copyFile(source, target)
}

// Firecracker opens existing memory targets with truncate(false); fail closed
// if a stale target cannot be removed before CreateSnapshot.
func unlinkStaleDumpTargets(plan *dumpPlan, vmstateTarget, memoryTarget, spillDir, jailDumpDir string) error {
	hostVMStateDump, hostMemoryDump := vmstateTarget, memoryTarget
	if plan.jailed {
		if plan.spilled {
			hostVMStateDump = filepath.Join(spillDir, jailedDumpVMStateName)
			hostMemoryDump = filepath.Join(spillDir, jailedDumpMemoryName)
		} else {
			hostVMStateDump = filepath.Join(jailDumpDir, jailedDumpVMStateName)
			hostMemoryDump = filepath.Join(jailDumpDir, jailedDumpMemoryName)
		}
	}
	for _, target := range []string{hostVMStateDump, hostMemoryDump} {
		if err := os.Remove(target); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove stale snapshot dump target %s: %w", target, err)
		}
	}
	return nil
}

const (
	// defaultMaxLiveSnapfilesLayers caps repeated live-VM Diff snapfiles chains
	// when optional squash cannot compact them (matching fsb-vm's
	// defaultMaxRootfsLayers). Exceeding this cap triggers one Full rebase back
	// to a single layer, after which subsequent snapshots resume Diff.
	defaultMaxLiveSnapfilesLayers = 24
	dirtyCaptureMetaFileName      = ".dirty-capture.json"
	parentBlobPinsDirName         = ".parent-blob-pins"
	remoteParentProbeTimeout      = 10 * time.Second
	diffFallbackDisabled          = "disabled"
	diffFallbackNoSnapfilesParent = "no_snapfiles_parent"
)

// maxLiveSnapfilesLayers is a package var so unit tests can exercise the
// layer-cap Full rebase path without constructing 24 layers.
var maxLiveSnapfilesLayers = defaultMaxLiveSnapfilesLayers

type dirtyCaptureMeta struct {
	Identity fastletapi.SandboxIdentity `json:"identity"`
	Epoch    uint64                     `json:"epoch"`
}

func writeDirtyCaptureMeta(staging string, identity fastletapi.SandboxIdentity, epoch uint64) error {
	if staging == "" || epoch == 0 {
		return nil
	}
	raw, err := json.Marshal(dirtyCaptureMeta{
		Identity: identity,
		Epoch:    epoch,
	})
	if err != nil {
		return err
	}
	return writeFileAtomicInDir(staging, dirtyCaptureMetaFileName, raw, 0o600)
}

func readDirtyCaptureMeta(staging string) (dirtyCaptureMeta, bool, error) {
	if staging == "" {
		return dirtyCaptureMeta{}, false, nil
	}
	raw, err := os.ReadFile(filepath.Join(staging, dirtyCaptureMetaFileName))
	if errors.Is(err, os.ErrNotExist) {
		return dirtyCaptureMeta{}, false, nil
	}
	if err != nil {
		return dirtyCaptureMeta{}, false, err
	}
	var meta dirtyCaptureMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return dirtyCaptureMeta{}, false, err
	}
	if meta.Epoch == 0 || meta.Identity.SandboxUID == "" {
		return dirtyCaptureMeta{}, false, nil
	}
	return meta, true, nil
}

type resolvedDiffCandidate struct {
	parent           ocitemplate.SnapfilesParent
	fromBaseline     bool
	sameRepoAsBoot   bool
	remoteConfirmed  bool
	localOnlyDigests map[string]struct{}
	fallbackReason   string
}

func selectDiffCandidateFromState(ociRoot, sandboxID string, state *SandboxState) (resolvedDiffCandidate, bool) {
	if state == nil || !diffMemorySnapshotEnabled() {
		return resolvedDiffCandidate{fallbackReason: diffFallbackDisabled}, false
	}
	if state.DirtyBaseline != nil {
		b := state.DirtyBaseline
		if !b.TrackingEnabled {
			return resolvedDiffCandidate{fallbackReason: "dirty_tracking_disabled"}, false
		}
		if !b.Ready || b.Parent == nil {
			return resolvedDiffCandidate{fallbackReason: "baseline_unready"}, false
		}
		if err := b.Parent.Validate(); err != nil {
			return resolvedDiffCandidate{fallbackReason: "invalid_baseline_parent"}, false
		}
		if maxLiveSnapfilesLayers > 0 && len(b.Parent.Lowers) >= maxLiveSnapfilesLayers {
			return resolvedDiffCandidate{fallbackReason: "layer_cap_rebase"}, false
		}
		localOnly := make(map[string]struct{}, len(b.LocalOnlyDigests))
		for _, d := range b.LocalOnlyDigests {
			localOnly[d] = struct{}{}
		}
		bootParent, hasBoot, _ := readOCISnapfilesParent(ociRoot, sandboxID)
		return resolvedDiffCandidate{
			parent:           *cloneSnapfilesParent(b.Parent),
			fromBaseline:     true,
			sameRepoAsBoot:   hasBoot && bootParent.Repository == b.Parent.Repository,
			remoteConfirmed:  b.RemoteConfirmed,
			localOnlyDigests: localOnly,
		}, true
	}
	if !state.DirtyPagesTracked {
		return resolvedDiffCandidate{fallbackReason: "dirty_tracking_disabled"}, false
	}
	candidate, ok, err := readOCISnapfilesParent(ociRoot, sandboxID)
	if err != nil {
		return resolvedDiffCandidate{fallbackReason: "parent_unavailable"}, false
	}
	if !ok {
		return resolvedDiffCandidate{fallbackReason: diffFallbackNoSnapfilesParent}, false
	}
	if maxLiveSnapfilesLayers > 0 && len(candidate.Lowers) >= maxLiveSnapfilesLayers {
		return resolvedDiffCandidate{fallbackReason: "layer_cap_rebase"}, false
	}
	return resolvedDiffCandidate{
		parent:          candidate,
		fromBaseline:    false,
		remoteConfirmed: true,
	}, true
}

func diffSnapshotParentFor(ociRoot, sandboxID string, state *SandboxState, logFallback bool, probeFn func(string) bool, dirs ...string) (resolvedDiffCandidate, bool) {
	candidate, ok := selectDiffCandidateFromState(ociRoot, sandboxID, state)
	if !ok {
		if logFallback && candidate.fallbackReason != "" && candidate.fallbackReason != diffFallbackDisabled && candidate.fallbackReason != diffFallbackNoSnapfilesParent {
			klog.V(2).InfoS("falling back to full memory snapshot", "sandboxID", sandboxID, "reason", candidate.fallbackReason)
		}
		return candidate, false
	}
	for _, dir := range dirs {
		if dir != "" && !probeFn(dir) {
			if logFallback {
				klog.V(2).InfoS("falling back to full memory snapshot; filesystem lacks 4KiB SEEK_HOLE support", "sandboxID", sandboxID)
			}
			return resolvedDiffCandidate{fallbackReason: "no_seek_hole"}, false
		}
	}
	return candidate, true
}

func canUseDiffMemoryForFootprintWith(ociRoot string, plan dumpPlan, state *SandboxState) bool {
	stagingCheck := plan.staging
	if stagingCheck == "" {
		stagingCheck = plan.stateRoot
	}
	jailCheck := ""
	if plan.jailed && plan.spillRoot == "" {
		jailCheck = plan.jailRoot()
	}
	candidate, ok := diffSnapshotParentFor(ociRoot, plan.sandboxID, state, false, probeExistingOrAncestorSparseDir, stagingCheck, plan.spillRoot, jailCheck)
	if !ok {
		return false
	}
	if candidate.fromBaseline && len(candidate.localOnlyDigests) > 0 && plan.stateRoot != "" {
		blobCacheDir := filepath.Join(plan.stateRoot, "oci/blobs/sha256")
		for _, layer := range candidate.parent.Lowers {
			if _, mustLocal := candidate.localOnlyDigests[layer.Digest.String()]; !mustLocal {
				continue
			}
			info, err := os.Lstat(filepath.Join(blobCacheDir, layer.Digest.Encoded()))
			if err != nil || !info.Mode().IsRegular() || info.Size() != layer.Size {
				return false
			}
		}
	}
	return true
}

// pinAndVerifyDiffParent prepares a resolved live-VM Diff parent before pausing
// the VM: locally cached layers are hardlink-pinned into staging/.parent-blob-pins
// under the blob cache's shared flock (matching fsb-vm's cachedLowers/trimBlobCache
// protocol) so concurrent LRU eviction cannot unlink the cache pathname before
// fsb-vm pack runs; missing local-only layers fail closed to Full; unpinned
// remote-confirmed layers (including base layers when the parent repository
// moved away from the boot template repository) are verified with a live HEAD
// probe after releasing the local cache lock.
func pinAndVerifyDiffParent(
	ctx context.Context,
	stateRoot, staging string,
	candidate resolvedDiffCandidate,
	probeRemote func(context.Context, string, []oci.Descriptor) (bool, error),
) (bool, string) {
	blobCacheRoot := filepath.Join(stateRoot, "oci/blobs")
	blobCacheDir := filepath.Join(blobCacheRoot, "sha256")
	pinDir := filepath.Join(staging, parentBlobPinsDirName)
	var missingRemoteCheck []oci.Descriptor
	cleanupPins := func() {
		_ = os.RemoveAll(pinDir)
	}
	var unlockCache func()
	if stateRoot != "" {
		if info, statErr := os.Stat(blobCacheRoot); statErr == nil && info.IsDir() {
			var lockErr error
			unlockCache, lockErr = lockBlobCacheShared(ctx, blobCacheRoot)
			if lockErr != nil {
				return false, "parent_pin_lock_failed"
			}
		} else if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
			return false, "parent_pin_failed"
		}
	}
	releaseCacheLock := func() {
		if unlockCache != nil {
			unlockCache()
			unlockCache = nil
		}
	}
	defer releaseCacheLock()

	for i, layer := range candidate.parent.Lowers {
		_, mustLocal := candidate.localOnlyDigests[layer.Digest.String()]
		pinned, err := pinLocalParentBlob(blobCacheDir, pinDir, layer)
		if err != nil {
			cleanupPins()
			return false, "parent_pin_failed"
		}
		if pinned || !candidate.fromBaseline {
			continue
		}
		isProtectedBootBase := i < candidate.parent.BaseLayers && candidate.sameRepoAsBoot
		if mustLocal || (!candidate.remoteConfirmed && len(candidate.localOnlyDigests) == 0 && !isProtectedBootBase) {
			cleanupPins()
			return false, "local_parent_blob_missing"
		}
		// Unpinned layers that live in a different repository from the boot
		// template (or any non-base layer) must be verified live in
		// candidate.parent.Repository before pausing.
		if !isProtectedBootBase {
			missingRemoteCheck = append(missingRemoteCheck, layer)
		}
	}
	releaseCacheLock()

	if len(missingRemoteCheck) == 0 {
		return true, ""
	}
	if probeRemote == nil {
		cleanupPins()
		return false, "remote_parent_probe_unavailable"
	}
	probeCtx, cancel := context.WithTimeout(ctx, remoteParentProbeTimeout)
	defer cancel()
	exists, err := probeRemote(probeCtx, candidate.parent.Repository, missingRemoteCheck)
	if err != nil {
		cleanupPins()
		return false, "remote_parent_probe_failed"
	}
	if !exists {
		cleanupPins()
		return false, "remote_parent_blob_missing"
	}
	return true, ""
}

const (
	blobCacheLocksDirName    = ".locks"
	blobCacheLockName        = "cache"
	blobCacheLockWaitTimeout = 30 * time.Second
	blobCacheLockPollInitial = 5 * time.Millisecond
	blobCacheLockPollMax     = 50 * time.Millisecond
)

// lockBlobCacheShared acquires the same shared flock on
// <blobCacheRoot>/.locks/cache.lock used by fsb-vm's cachedLowers/trimBlobCache
// so parent blob pins cannot race with concurrent LRU eviction.
func lockBlobCacheShared(ctx context.Context, blobCacheRoot string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lockDir := filepath.Join(blobCacheRoot, blobCacheLocksDirName)
	if err := os.MkdirAll(lockDir, 0o750); err != nil {
		return nil, err
	}
	lockPath := filepath.Join(lockDir, blobCacheLockName+".lock")
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	waitCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		waitCtx, cancel = context.WithTimeout(ctx, blobCacheLockWaitTimeout)
		defer cancel()
	}
	delay := blobCacheLockPollInitial
	for {
		err = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_SH|syscall.LOCK_NB)
		if err == nil {
			return func() {
				_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
				_ = lockFile.Close()
			}, nil
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			_ = lockFile.Close()
			return nil, err
		}
		timer := time.NewTimer(delay)
		select {
		case <-waitCtx.Done():
			timer.Stop()
			_ = lockFile.Close()
			return nil, waitCtx.Err()
		case <-timer.C:
		}
		if delay < blobCacheLockPollMax {
			delay = min(delay*2, blobCacheLockPollMax)
		}
	}
}

func pinLocalParentBlob(blobCacheDir, pinDir string, layer oci.Descriptor) (bool, error) {
	if blobCacheDir == "" || layer.Size <= 0 {
		return false, nil
	}
	if err := layer.Digest.Validate(); err != nil {
		return false, err
	}
	src := filepath.Join(blobCacheDir, layer.Digest.Encoded())
	info, err := os.Lstat(src)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() || info.Size() != layer.Size {
		return false, nil
	}
	if err := os.MkdirAll(pinDir, 0o700); err != nil {
		return false, err
	}
	dst := filepath.Join(pinDir, layer.Digest.Encoded())
	if err := os.Link(src, dst); err != nil {
		if errors.Is(err, os.ErrExist) {
			if existing, statErr := os.Lstat(dst); statErr == nil && os.SameFile(info, existing) {
				return true, nil
			}
			_ = os.Remove(dst)
			if err = os.Link(src, dst); err == nil {
				return true, nil
			}
		}
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func probeRemoteSnapfilesBlobs(ctx context.Context, repository string, blobs []oci.Descriptor, provider registryconfig.Provider) (bool, error) {
	if len(blobs) == 0 {
		return true, nil
	}
	if provider == nil {
		provider = defaultRegistryProvider()
	}
	probeRef := strings.TrimPrefix(strings.TrimSpace(repository), ocitemplate.Prefix) + ":probe"
	plainHTTP, err := ociPlainHTTPForReferenceWithProvider(probeRef, provider)
	if err != nil {
		return false, err
	}
	credFn := func(_ context.Context, reference string) (auth.Credential, error) {
		value, _, credErr := provider.Credentials(reference)
		if credErr != nil {
			return auth.EmptyCredential, credErr
		}
		return ocitemplate.BasicCredential(value.Username, value.Password, value.IdentityToken)
	}
	var opts []ocitemplate.RepositoryOption
	if plainHTTP {
		opts = append(opts, ocitemplate.WithPlainHTTP(true))
	}
	return ocitemplate.ProbeRemoteBlobsExist(ctx, repository, blobs, credFn, opts...)
}

func resolveDiffSnapshotParentFor(ociRootPath string, plan *dumpPlan, state *SandboxState, ociRoot bool, spillDir, jailDumpDir string, prevalidated *resolvedDiffCandidate) ocitemplate.SnapfilesParent {
	if !ociRoot {
		return ocitemplate.SnapfilesParent{}
	}
	if prevalidated == nil {
		return ocitemplate.SnapfilesParent{}
	}
	spillCheck, jailCheck := "", ""
	if plan.spilled {
		spillCheck = spillDir
	} else if plan.jailed {
		jailCheck = jailDumpDir
	}
	for _, dir := range []string{plan.staging, spillCheck, jailCheck} {
		if dir != "" && !probeSparseHoleDir(dir) {
			plan.diffFallbackReason = "no_seek_hole"
			_ = os.RemoveAll(filepath.Join(plan.staging, parentBlobPinsDirName))
			klog.V(2).InfoS("falling back to full memory snapshot; filesystem lacks 4KiB SEEK_HOLE support", "sandboxID", plan.sandboxID)
			return ocitemplate.SnapfilesParent{}
		}
	}
	plan.diffMemory = true
	return prevalidated.parent
}

// Both Diff and Full CreateSnapshot reset KVM's dirty bitmap; persist
// consumption and advance the dirty epoch before invoking Firecracker.
func consumeDirtyTrackingForSnapshotWithEpoch(sandboxDir string, state *SandboxState, snapshotID string, diffMemory bool) (string, uint64, bool, error) {
	snapshotType, epoch, trackingEnabled, changed := applyDirtyEpochConsumption(state, snapshotID, diffMemory)
	if changed {
		if err := saveStateAtomic(sandboxDir, state); err != nil {
			return "", 0, false, fmt.Errorf("persist dirty-page tracking consumption: %w", err)
		}
	}
	return snapshotType, epoch, trackingEnabled, nil
}

func readSourceManifest(stateRoot, ociRoot, image, sandboxID string) ([]byte, error) {
	var payload []byte
	var err error
	if isOCICheckpointOrTemplateRef(image) {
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
		if stat, ok := info.Sys().(*syscall.Stat_t); ok {
			total += stat.Blocks * 512
		} else {
			total += info.Size()
		}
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
	if err := setSnapshotKernelProvenance(document, state.BootKernelSHA256, state.bootKernelCmdline()); err != nil {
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
func setSnapshotKernelProvenance(document map[string]json.RawMessage, sum, cmdline string) error {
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
	if cmdline != "" {
		kernel["cmdline"], _ = json.Marshal(cmdline)
	}
	encoded, err := json.Marshal(kernel)
	if err != nil {
		return err
	}
	document["kernel"] = encoded
	return nil
}

// A mutable source tag can now name a different template. Publish the transport
// used at launch, including MMIO for instances started before PCI was recorded.
func setMachinePCI(machine map[string]json.RawMessage, enabled bool) {
	if enabled {
		machine["pciEnabled"] = json.RawMessage("true")
	} else {
		delete(machine, "pciEnabled")
	}
}

func setSnapshotMachineShape(document map[string]json.RawMessage, machine artifacts.VMMachine) error {
	fields, err := manifestSection(document, "machine")
	if err != nil {
		return err
	}
	setMachinePCI(fields, machine.PCIEnabled)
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
