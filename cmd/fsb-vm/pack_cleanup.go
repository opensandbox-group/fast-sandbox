package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/opencontainers/go-digest"
	"github.com/spf13/cobra"
)

const (
	packActiveMarker  = ".pack-resources-active"
	packPhasePrepared = "prepared"
	packPhaseAdding   = "adding"
	packPhaseAttached = "attached"
	packPhaseReleased = "released"
)

type packResources struct {
	Work     string `json:"work"`
	UpperDir string `json:"upper_dir,omitempty"`
	Phase    string `json:"phase"`
}

func writePackResources(marker, work, upperDir, phase string) error {
	raw, err := json.Marshal(packResources{Work: work, UpperDir: upperDir, Phase: phase})
	if err != nil {
		return err
	}
	return writeFileAtomic(marker, raw, 0600)
}

func removeSnapfilesUpperFiles(dir string) error {
	if dir == "" {
		return nil
	}
	if !filepath.IsAbs(dir) {
		return fmt.Errorf("retained snapfiles upper dir %q must be absolute", dir)
	}
	data, index := buildUpperPaths(dir, "snapfiles")
	var errs []error
	for _, path := range []string{data, index} {
		info, err := os.Lstat(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if !info.Mode().IsRegular() {
			errs = append(errs, fmt.Errorf("retained snapfiles upper %q is not a regular file", path))
			continue
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// The lock lives outside the bundle, so removing staging cannot unlink a live lock.
func lockPackBundle(bundle string) (func(), error) {
	absolute, err := filepath.Abs(bundle)
	if err != nil {
		return nil, err
	}
	return tryLock(filepath.Dir(absolute), "pack-"+digest.FromString(absolute).Encoded())
}

func newPackCleanupCommand() *cobra.Command {
	var bundle string
	command := &cobra.Command{Use: "cleanup-pack", Short: "Release retained checkpoint pack devices before removing staging", RunE: func(cmd *cobra.Command, _ []string) error {
		release, err := lockPackBundle(bundle)
		if err != nil {
			return err
		}
		defer release()
		return recoverPack(cmd.Context(), bundle, newUblkdClient(global.ublkdSocket), unmount)
	}}
	command.Flags().StringVar(&bundle, "bundle-dir", "", "checkpoint directory passed to pack")
	_ = command.MarkFlagRequired("bundle-dir")
	return command
}

func recoverPack(ctx context.Context, bundle string, devices deviceReleaser, unmount func(string) error) error {
	marker := filepath.Join(bundle, packActiveMarker)
	raw, err := os.ReadFile(marker)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	// Never let a corrupted marker select another build's devices or directories.
	var record packResources
	if err := json.Unmarshal(raw, &record); err != nil {
		return err
	}
	switch record.Phase {
	case packPhasePrepared, packPhaseAdding, packPhaseAttached, packPhaseReleased:
	default:
		return fmt.Errorf("unknown retained pack phase %q", record.Phase)
	}
	root, err := filepath.EvalSymlinks(global.buildWorkDir)
	if err != nil {
		return err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(record.Work))
	if err != nil {
		return err
	}
	if parent != root || !strings.HasPrefix(filepath.Base(record.Work), "snapshot_") {
		return fmt.Errorf("retained pack work %q is outside the configured pack work root", record.Work)
	}
	work, err := filepath.EvalSymlinks(record.Work)
	if err != nil {
		if record.Phase == packPhaseReleased && errors.Is(err, os.ErrNotExist) {
			// A dangling link is not proof that this work directory was removed.
			if _, statErr := os.Lstat(record.Work); errors.Is(statErr, os.ErrNotExist) {
				if err := removeSnapfilesUpperFiles(record.UpperDir); err != nil {
					return err
				}
				return os.Remove(marker)
			}
		}
		return fmt.Errorf("resolve retained pack work: %w", err)
	}
	if filepath.Dir(work) != root || !strings.HasPrefix(filepath.Base(work), "snapshot_") {
		return fmt.Errorf("retained pack work %q is outside the configured pack work root", work)
	}
	if err := unmount(filepath.Join(work, "mnt-snapfiles")); err != nil {
		return err
	}
	config := filepath.Join(record.Work, snapfilesConfigName)
	if record.Phase == packPhaseAdding {
		// List omits pending Adds. Fence them before inspecting visible devices.
		fencer, ok := devices.(interface {
			FenceAdd(context.Context, string) error
		})
		if !ok {
			return fmt.Errorf("pack device add may still be in flight; retaining backing files")
		}
		if err := fencer.FenceAdd(ctx, config); err != nil {
			return err
		}
	}
	_, err = releaseOwnedDevicesByConfig(ctx, devices, config)
	if err != nil {
		return err
	}
	if err := removeSnapfilesUpperFiles(record.UpperDir); err != nil {
		return err
	}

	if err := os.RemoveAll(work); err != nil {
		return err
	}
	return os.Remove(marker)
}
