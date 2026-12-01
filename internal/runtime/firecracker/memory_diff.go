package firecracker

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"fast-sandbox/internal/artifacts"
)

const diffSnapshotType = "Diff"

const memoryDiffBaseName = "memory-diff-base"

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

func (plan *dumpPlan) memoryDumpPath(jailDumpDir, spillDir string) string {
	switch {
	case plan.spilled:
		return filepath.Join(spillDir, jailedDumpMemoryName)
	case plan.jailed:
		return filepath.Join(jailDumpDir, jailedDumpMemoryName)
	default:
		return filepath.Join(plan.staging, memorySnapshotName)
	}
}

// Resolve the actual capture mode before checking free space, without consuming the base.
func (plan *dumpPlan) selectMemoryCapture(track bool, jailDumpDir, spillDir string) {
	plan.snapshotType = "Full"
	if !track {
		return
	}
	var base, staging syscall.Stat_t
	if syscall.Stat(filepath.Join(plan.sandboxDir, memoryDiffBaseName), &base) != nil ||
		syscall.Stat(plan.staging, &staging) != nil || base.Dev != staging.Dev {
		return
	}
	if artifacts.SupportsMemoryDiffExtents(filepath.Dir(plan.memoryDumpPath(jailDumpDir, spillDir))) {
		plan.snapshotType = diffSnapshotType
	}
}

func prepareSelectedMemoryCapture(plan *dumpPlan, trackDirtyPages bool, jailDumpDir, spillDir string) (string, error) {
	if !trackDirtyPages {
		return "", nil
	}
	basePath, err := takeMemoryDiffBase(plan.sandboxDir, plan.staging)
	if err != nil {
		return "", fmt.Errorf("invalidate memory diff base: %w", err)
	}
	if basePath == "" {
		plan.snapshotType = "Full"
		return "", nil
	}
	if plan.snapshotType == diffSnapshotType {
		// Firecracker resizes its output without clearing existing extents.
		// Start with a fresh inode so untouched pages remain holes.
		if err := syscall.Unlink(plan.memoryDumpPath(jailDumpDir, spillDir)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("clear previous memory diff output: %w", err)
		}
	}
	return basePath, nil
}

func materializeMemoryDiff(basePath, diffPath, targetPath string) error {
	merged := targetPath + ".merged"
	defer os.Remove(merged)
	if err := copyReflinkOrCopy(basePath, merged); err != nil {
		return fmt.Errorf("copy memory diff base: %w", err)
	}
	if err := artifacts.ApplyMemoryDiff(merged, diffPath); err != nil {
		return fmt.Errorf("apply Firecracker memory diff: %w", err)
	}
	return os.Rename(merged, targetPath)
}

// stageCapturedMemory runs after resume, while the per-sandbox mutation lock
// is still held. Apply directly from spill so an ordinary copy cannot fill
// the sparse diff's holes before they are interpreted.
func stageCapturedMemory(plan *dumpPlan, basePath, jailDumpDir, spillDir string) error {
	memory := filepath.Join(plan.staging, memorySnapshotName)
	vmstate := filepath.Join(plan.staging, vmstateSnapshotName)
	sourceMemory, sourceVMState := memory, vmstate
	move := os.Rename
	switch {
	case plan.spilled:
		sourceMemory = filepath.Join(spillDir, jailedDumpMemoryName)
		sourceVMState = filepath.Join(spillDir, jailedDumpVMStateName)
		move = func(src, dst string) error {
			started := time.Now()
			err := relocateSpilled(plan, src, dst)
			plan.spillMove += time.Since(started)
			return err
		}
	case plan.jailed:
		sourceMemory = filepath.Join(jailDumpDir, jailedDumpMemoryName)
		sourceVMState = filepath.Join(jailDumpDir, jailedDumpVMStateName)
	}
	if sourceVMState != vmstate {
		if err := move(sourceVMState, vmstate); err != nil {
			return fmt.Errorf("stage VM state: %w", err)
		}
	}
	if plan.snapshotType == diffSnapshotType {
		mergeStarted := time.Now()
		err := materializeMemoryDiff(basePath, sourceMemory, memory)
		plan.memoryMerge = time.Since(mergeStarted)
		if plan.jailed && !plan.spilled {
			_ = os.Remove(sourceMemory)
		}
		return err
	}
	if sourceMemory != memory {
		if err := move(sourceMemory, memory); err != nil {
			return fmt.Errorf("stage guest memory: %w", err)
		}
	}
	return nil
}
