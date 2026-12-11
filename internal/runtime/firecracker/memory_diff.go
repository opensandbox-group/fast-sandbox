package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"k8s.io/klog/v2"

	"fast-sandbox/internal/artifacts"
)

const (
	memoryDiffBaseName = "memory-diff-base"
	nativeTrackingName = "native-dirty-tracking"
)

func configureNativeRestore(ctx context.Context, dir, jailRoot, memoryPath, instanceID string, load func(string, bool) error) error {
	marker := filepath.Join(dir, nativeTrackingName)
	if err := os.Remove(marker); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("clear native dirty tracking: %w", err)
	}
	if os.Getenv("FAST_SANDBOX_NATIVE_MEMORY_DIFF") != "1" || instanceID == "" {
		return load(memoryPath, false)
	}
	pinned, pinErr := pinRestoreMemory(dir, jailRoot, memoryPath)
	if pinErr != nil {
		klog.FromContext(ctx).V(1).Info("cannot pin native restore memory", "err", pinErr)
		if _, err := os.Lstat(filepath.Join(dir, memoryDiffBaseName)); !errors.Is(err, os.ErrNotExist) {
			return load(memoryPath, false)
		}
	} else if jailRoot == "" {
		memoryPath = pinned
	}
	err := load(memoryPath, true)
	if rejectsNativeDirtyTracking(err) {
		// A non-jailed retry still loads memory through the pinned path.
		err = load(memoryPath, false)
		_ = os.Remove(filepath.Join(dir, memoryDiffBaseName))
		return err
	}
	if err != nil {
		return err
	}
	if err := os.WriteFile(marker, []byte(instanceID), 0o600); err != nil {
		_ = os.Remove(marker)
		klog.FromContext(ctx).Info("cannot record native dirty tracking; snapshots will use Full", "err", err)
	}
	return nil
}

func nativeTrackingActive(dir, instanceID string) bool {
	if instanceID == "" {
		return false
	}
	marker, err := os.ReadFile(filepath.Join(dir, nativeTrackingName))
	return err == nil && string(marker) == instanceID
}

func rejectsNativeDirtyTracking(err error) bool {
	if err == nil {
		return false
	}
	const prefix = "load Firecracker snapshot: firecracker PUT /snapshot/load failed with 400 "
	response, ok := strings.CutPrefix(err.Error(), prefix)
	if !ok {
		return false
	}
	_, body, ok := strings.Cut(response, ": ")
	var fault struct {
		Message string `json:"fault_message"`
	}
	return ok && json.Unmarshal([]byte(body), &fault) == nil &&
		strings.Contains(fault.Message, "unknown field `track_dirty_pages`")
}

// Pin the inode before load so concurrent cache replacement cannot retarget
// the first Diff. The jail already owns the file its chroot will load.
func pinRestoreMemory(directory, jailRoot, memory string) (string, error) {
	source := memory
	if jailRoot != "" {
		source = filepath.Join(jailRoot, jailerChrootSnapshotsDir, memorySnapshotName)
	}
	if err := initializeMemoryDiffBase(directory, source); err != nil {
		return memory, err
	}
	base := filepath.Join(directory, memoryDiffBaseName)
	// link(2) can pin a symlink itself. Its target could change, and a
	// relative link has a different parent in the sandbox directory.
	info, err := os.Lstat(base)
	if err != nil {
		return memory, err
	}
	if !info.Mode().IsRegular() {
		return memory, errors.Join(errors.New("restore memory baseline is not a regular file"), os.Remove(base))
	}
	return base, nil
}

func initializeMemoryDiffBase(directory, memory string) error {
	base := filepath.Join(directory, memoryDiffBaseName)
	if err := os.Remove(base); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.Link(memory, base)
}

// takeMemoryDiffBase invalidates the old baseline before Firecracker can
// reset its dirty log. Failure or interruption then forces a Full next time.
func takeMemoryDiffBase(directory, staging string) (string, error) {
	base := filepath.Join(directory, memoryDiffBaseName)
	basePath := filepath.Join(staging, ".memory-diff-parent")
	if err := os.Rename(base, basePath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		// A separately mounted staging directory cannot take this inode.
		// Invalidate the base before Full resets Firecracker's dirty log.
		if errors.Is(err, syscall.EXDEV) {
			return "", os.Remove(base)
		}
		return "", err
	}
	return basePath, nil
}

func (targets dumpTargets) hostMemoryPath() string {
	if targets.spillDir != "" {
		return filepath.Join(targets.spillDir, jailedDumpMemoryName)
	}
	if targets.jailDumpDir != "" {
		return filepath.Join(targets.jailDumpDir, jailedDumpMemoryName)
	}
	return targets.memoryTarget
}

// Return the baseline size for the pre-pause merge capacity check.
func nativeDiffBytes(plan *dumpPlan, targets dumpTargets) int64 {
	if !plan.nativeTracking {
		return 0
	}
	var base, staging syscall.Stat_t
	if syscall.Stat(filepath.Join(plan.sandboxDir, memoryDiffBaseName), &base) != nil ||
		syscall.Stat(plan.staging, &staging) != nil || base.Dev != staging.Dev {
		return 0
	}
	if !artifacts.SupportsMemoryDiffExtents(filepath.Dir(targets.hostMemoryPath())) {
		return 0
	}
	return base.Size
}

func materializeMemoryDiff(basePath, diffPath, targetPath string) error {
	merged := targetPath + ".merged"
	defer os.Remove(merged)
	if err := copySparseZeroSkipping(basePath, merged); err != nil {
		return fmt.Errorf("copy memory diff base: %w", err)
	}
	if err := artifacts.ApplyMemoryDiff(merged, diffPath); err != nil {
		return fmt.Errorf("apply Firecracker memory diff: %w", err)
	}
	return os.Rename(merged, targetPath)
}

// Merge before relocating so sparse holes still distinguish unchanged pages.
func stageNativeDiff(plan *dumpPlan, targets dumpTargets) error {
	source := targets.hostMemoryPath()
	if err := materializeMemoryDiff(plan.nativeBase, source, plan.memoryFilePath()); err != nil {
		return err
	}
	if plan.jailed || plan.spilled {
		defer os.Remove(source)
		vmstate := filepath.Join(targets.jailDumpDir, jailedDumpVMStateName)
		if plan.spilled {
			vmstate = filepath.Join(targets.spillDir, jailedDumpVMStateName)
			return relocateSpilled(plan, vmstate, plan.vmstateFilePath())
		}
		return os.Rename(vmstate, plan.vmstateFilePath())
	}
	return nil
}
