package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	buildRestorePhase = "verifying sealed template restore"
	// Match the cold-boot "fc" directory length to fit the same Unix socket limit.
	buildRestoreDir = "vr"
)

func validateBuildRestoreOptions(options *buildOptions) error {
	if options.guestControlPort != 1234 {
		return errors.New("--verify-restore requires --guest-control-port 1234")
	}
	if strings.TrimSpace(options.injectDir) == "" || strings.TrimSpace(options.initScriptFile) == "" {
		return errors.New("--verify-restore requires --inject-dir and --init-script-file to start the guest-control helper")
	}
	info, err := os.Lstat(options.injectDir)
	if err != nil {
		return fmt.Errorf("--inject-dir %s: %w", options.injectDir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("--inject-dir %s must be a directory", options.injectDir)
	}
	return nil
}

func finalizeBuildArtifacts(ctx context.Context, staging, final artifactLayout, progress *buildProgress, undo *rollback, verify func(*rollback) error) error {
	if verify != nil {
		progress.start(buildRestorePhase)
		start := len(undo.steps)
		verifyErr := verify(undo)
		if err := errors.Join(verifyErr, undo.runFrom(start)); err != nil {
			return fmt.Errorf("%s: %w", buildRestorePhase, err)
		}
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("%s: %w", buildRestorePhase, err)
		}
	}
	progress.start("finalizing local artifacts")
	return publishArtifactLayout(staging, final)
}

func verifyBuildRestore(ctx context.Context, ublkd *ublkdClient, staging artifactLayout, names outputNames, pair manifestDigests, workDir string, keepWorkDir bool, undo *rollback) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	rootImage, err := staging.readBuildImage(names.rootfsName(), pair.rootfs)
	if err != nil {
		return err
	}
	snapImage, err := staging.readBuildImage(names.snapfilesName(), pair.snapfiles)
	if err != nil {
		return err
	}
	verifyDir := filepath.Join(workDir, buildRestoreDir)
	if err := os.Mkdir(verifyDir, 0o750); err != nil {
		return fmt.Errorf("create restore workspace %s: %w", verifyDir, err)
	}
	undo.push("restore work dir "+verifyDir, func() error {
		if keepWorkDir {
			return nil
		}
		return os.RemoveAll(verifyDir)
	})
	layout := sandboxLayout{
		runtime:    verifyDir,
		mountPoint: filepath.Join(verifyDir, "mnt-snapfiles"),
		apiSocket:  filepath.Join(verifyDir, apiSocketName),
		serialLog:  filepath.Join(verifyDir, serialLogName),
	}
	recoverOwned := func(ctx context.Context, config string) (int, error) {
		return releaseOwnedDevicesByConfig(ctx, ublkd, config)
	}
	snapConfig, err := writeConfig(filepath.Join(verifyDir, snapfilesConfigName), OverlayBDBSConfig{
		Lowers:     localLowers(snapImage),
		ResultFile: filepath.Join(verifyDir, "snapfiles."+overlaybdResultName),
	})
	if err != nil {
		return err
	}
	snapfiles := trackDevice(snapConfig, ublkd.Del, recoverOwned, undo)
	if err := snapfiles.add(ctx, ublkd.Add); err != nil {
		return fmt.Errorf("attach sealed snapfiles %s: %w", snapConfig, err)
	}
	// Cancellation can interrupt mount after the kernel has attached it.
	undo.push("mount "+layout.mountPoint, func() error {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		if err := unmountContext(cleanup, layout.mountPoint); err != nil {
			return err
		}
		return waitDeviceReleased(cleanup, snapfiles.devPath)
	})
	if err := mountReadOnlyContext(ctx, snapfiles.devPath, layout.mountPoint); err != nil {
		return err
	}
	metadata, err := loadManifest(filepath.Join(layout.mountPoint, inDiskManifest))
	if err != nil {
		return err
	}
	if err := validateManifest(metadata, global.firecrackerBin, "", false); err != nil {
		return fmt.Errorf("validate sealed VM manifest: %w", err)
	}
	if metadata.IsRootfsOnly() || metadata.GuestControl == nil {
		return errors.New("sealed VM manifest must describe a Full snapshot with guest control")
	}
	if metadata.GuestControl.Port != 1234 {
		return fmt.Errorf("sealed VM manifest records guest-control port %d, want 1234", metadata.GuestControl.Port)
	}
	rootSize, err := bytesToGiBCeil(metadata.Machine.RootfsSizeMiB << 20)
	if err != nil {
		return err
	}
	rootConfig, err := writeBuildRootfsConfig(ctx, verifyDir, rootImage, rootSize)
	if err != nil {
		return err
	}
	rootfs := trackDevice(rootConfig, ublkd.Del, recoverOwned, undo)
	if err := rootfs.add(ctx, ublkd.Add); err != nil {
		return fmt.Errorf("attach sealed rootfs %s: %w", rootConfig, err)
	}
	if _, err := linkRootfsDrive(layout.runtime, rootfs.devPath); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	process, err := launchFirecracker(global.firecrackerBin, layout.runtime, layout.apiSocket, "fsb-vm-verify", layout.serialLog, metadata.Machine.PCIEnabled)
	if err != nil {
		return err
	}
	undo.push(fmt.Sprintf("restore VM (pid %d, socket %s)", process.PID, layout.apiSocket), func() error {
		return terminateProcess(process, firecrackerStopGrace)
	})
	// Firecracker reopens the TAP recorded in the snapshot. The build borrows
	// that preconfigured TAP, so the verifier acquires and removes no TAP.
	if err := resumeVM(ctx, layout, metadata, noneProvider{}); err != nil {
		return err
	}
	version, err := probeRootfsHelper(ctx, filepath.Join(layout.runtime, buildGuestControlSocket), metadata.GuestControl.Port)
	if err != nil {
		return fmt.Errorf("probe restored guest-control helper: %w", err)
	}
	if version != metadata.GuestControl.HelperVersion {
		return fmt.Errorf("restored guest-control helper version %q differs from sealed manifest version %q", version, metadata.GuestControl.HelperVersion)
	}
	return ctx.Err()
}
