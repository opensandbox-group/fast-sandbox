package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/klog/v2"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/artifacts"
)

const oci2rootfsBin = "oci2rootfs"

func logNativeStage(stage string, buildStarted, stageStarted time.Time, err error, extra ...any) int64 {
	durationMs := time.Since(stageStarted).Milliseconds()
	fields := append([]any{
		"stage", stage,
		"durationMs", durationMs,
		"elapsedMs", time.Since(buildStarted).Milliseconds(),
	}, extra...)
	if err != nil {
		klog.ErrorS(err, "native build stage failed", fields...)
	} else {
		klog.InfoS("native build stage completed", fields...)
	}
	return durationMs
}

func buildNativeTemplate(ctx context.Context, spec apiv1alpha2.SandboxTemplateSpec, workdir, kernel string) error {
	credentials, err := loadPublishCredentials(os.Getenv(publishCredentialsDirEnv))
	if err != nil {
		return err
	}
	started := time.Now()
	mode := effectiveSnapshotMode(spec.Output.Mode)

	stageStarted := time.Now()
	sourceDigest, sourceKind, err := pullOCILayout(ctx, spec, workdir)
	pullMs := logNativeStage("pull", started, stageStarted, err,
		"source", sourceKind, "imageDigest", sourceDigest)
	if err != nil {
		return err
	}

	stageStarted = time.Now()
	rootfs, rootfsGiB, mitmCA, e2fsckRepaired, err := stageConvert(ctx, spec, workdir)
	convertMs := logNativeStage("convert", started, stageStarted, err,
		"rootfsGiB", rootfsGiB, "e2fsckRepaired", e2fsckRepaired)
	if err != nil {
		return err
	}

	stageStarted = time.Now()
	vmstate, memory, phases, err := stageBootAndSnapshot(ctx, spec, workdir, kernel, rootfs)
	bootMs := logNativeStage("snapshot", started, stageStarted, err,
		"mode", mode, "cpuTemplate", phases.CPUTemplate, "freePageReporting", phases.FreePageReporting)
	if err != nil {
		return err
	}

	stageStarted = time.Now()
	manifestBytes, err := stageManifest(manifestInput{
		Spec:         spec,
		SourceDigest: sourceDigest,
		Kernel:       kernel,
		Rootfs:       rootfs,
		VMState:      vmstate,
		Memory:       memory,
		Workdir:      workdir,
		Phases:       phases,
		MitmCA:       mitmCA,
	})
	artifactDigest := ""
	if err == nil {
		artifactDigest = artifacts.SHA256Of(manifestBytes)
	}
	manifestMs := logNativeStage("manifest", started, stageStarted, err,
		"files", len(templateFiles(spec.Output.Mode)), "artifactDigest", artifactDigest)
	if err != nil {
		return err
	}

	publishMs := int64(0)
	manifestRef := ""
	if spec.Output.Publish != "" {
		stageStarted = time.Now()
		var stats publishStats
		manifestRef, stats, err = publish(ctx, spec, workdir, manifestBytes, credentials)
		publishMs = logNativeStage("publish", started, stageStarted, err,
			"objects", stats.objects, "indexKeys", stats.indexKeys, "retries", stats.retries)
		if err != nil {
			return err
		}
	} else if os.Getenv(allowNoPublishEnv) == "" {
		return errors.New("output.publish is required (set SANDBOX_TEMPLATE_ALLOW_NO_PUBLISH=1 to skip publishing)")
	}

	klog.InfoS("sandbox template build stages",
		"format", spec.Output.Format,
		"mode", mode,
		"pullMs", pullMs,
		"convertMs", convertMs,
		"bootToReadyMs", phases.BootToReadyMs,
		"snapshotCreateMs", phases.SnapshotCreateMs,
		"restoreToHeartbeatMs", phases.RestoreToHeartbeatMs,
		"bootMs", bootMs,
		"manifestMs", manifestMs,
		"publishMs", publishMs,
		"totalMs", time.Since(started).Milliseconds(),
		"artifactDigest", artifactDigest)

	return patchPodAnnotations(ctx, manifestRef, artifactDigest, mode)
}

func stageConvert(ctx context.Context, spec apiv1alpha2.SandboxTemplateSpec, workdir string) (string, int, []mitmCALineage, bool, error) {
	rootfs := filepath.Join(workdir, rootfsImageName)
	layoutDir := filepath.Join(workdir, "oci-layout")
	rootfsGiB, err := sizeGiB(spec.Output.RootfsSize)
	if err != nil {
		return "", 0, nil, false, err
	}
	if err := runCmdContext(ctx, oci2rootfsBin, layoutDir, "--output", rootfs,
		"--size", fmt.Sprintf("%dG", rootfsGiB), "--platform", "linux/amd64"); err != nil {
		return "", 0, nil, false, fmt.Errorf("oci2rootfs: %w", err)
	}
	// e2fsck exit code 1 means inconsistencies were repaired (common with oci2rootfs hardlinks).
	e2fsckRepaired := false
	if output, err := exec.CommandContext(ctx, "e2fsck", "-fy", rootfs).CombinedOutput(); err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
			return "", 0, nil, false, fmt.Errorf("e2fsck: %w: %s", err, output)
		}
		e2fsckRepaired = true
	}
	ensureLoopDevices(ctx)

	mountPoint := filepath.Join(workdir, ".rootfs-mount")
	if err := os.MkdirAll(mountPoint, 0o755); err != nil {
		return "", 0, nil, false, err
	}
	if err := runCmdContext(ctx, "mount", "-o", "loop", rootfs, mountPoint); err != nil {
		return "", 0, nil, false, fmt.Errorf("loop mount rootfs: %w", err)
	}
	mitmCA, err := injectRuntime(spec, workdir, mountPoint)
	if err != nil {
		_ = exec.Command("umount", mountPoint).Run()
		_ = os.RemoveAll(mountPoint)
		return "", 0, nil, false, err
	}
	if err := runCmd("umount", mountPoint); err != nil {
		return "", 0, nil, false, fmt.Errorf("umount rootfs: %w", err)
	}
	_ = os.RemoveAll(mountPoint)
	if err := runCmdContext(ctx, "e2fsck", "-fn", rootfs); err != nil {
		return "", 0, nil, false, fmt.Errorf("e2fsck verify: %w", err)
	}
	return rootfs, rootfsGiB, mitmCA, e2fsckRepaired, nil
}

// CRI privileged Pods do not populate host /dev loop nodes; create them best-effort.
func ensureLoopDevices(ctx context.Context) {
	createNode := func(path, kind string, major, minor int) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		_ = exec.CommandContext(ctx, "mknod", path, kind, strconv.Itoa(major), strconv.Itoa(minor)).Run()
	}
	createNode("/dev/loop-control", "c", 10, 237)
	for i := range 8 {
		createNode(fmt.Sprintf("/dev/loop%d", i), "b", 7, i)
	}
}

// oci2rootfs --size takes SI gigabytes (10^9), so round up to guarantee at least
// the declared Kubernetes quantity.
func sizeGiB(quantity string) (int, error) {
	if quantity == "" {
		return 30, nil
	}
	parsed, err := resource.ParseQuantity(quantity)
	if err != nil {
		return 0, fmt.Errorf("invalid rootfsSize %q: %w", quantity, err)
	}
	n := parsed.Value()
	if n < 1024*1024*1024 {
		return 1, nil
	}
	siGiB := (n + 1e9 - 1) / 1e9
	if siGiB > int64(^uint(0)>>1) {
		return 0, fmt.Errorf("rootfsSize %q out of range", quantity)
	}
	return int(siGiB), nil
}
