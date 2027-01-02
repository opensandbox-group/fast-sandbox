package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFinalizeBuildArtifactsBlocksOnRestoreCleanup(t *testing.T) {
	staging, final, err := createStagedArtifactLayout(t.TempDir(), "test")
	require.NoError(t, err)
	blob, err := staging.installBytes([]byte("sealed lower"), overlaybdPlainLayerMediaType)
	require.NoError(t, err)
	workDir := t.TempDir()
	config, upper := filepath.Join(workDir, "verify.config.json"), filepath.Join(workDir, "verify.upper.data")
	for _, path := range []string{config, upper} {
		require.NoError(t, os.WriteFile(path, []byte("device backing file"), 0o600))
	}
	undo := &rollback{}
	undo.push("staging "+staging.root, func() error { return os.RemoveAll(staging.root) })
	undo.push("work dir "+workDir, func() error { return os.RemoveAll(workDir) })
	var log bytes.Buffer
	progress := &buildProgress{output: &log}
	busy := errors.New("device is still in use")
	var order []string
	err = finalizeBuildArtifacts(t.Context(), staging, final, progress, undo, func(undo *rollback) error {
		device := trackDevice(config, func(cleanup context.Context, id int) error {
			require.NoError(t, cleanup.Err())
			require.Equal(t, 17, id)
			order = append(order, "detach")
			return busy
		}, func(cleanup context.Context, ownedConfig string) (int, error) {
			require.NoError(t, cleanup.Err())
			require.Equal(t, config, ownedConfig)
			order = append(order, "recover by config")
			return 1, busy
		}, undo)
		if err := device.add(t.Context(), func(context.Context, string) (int, string, error) { return 17, "/dev/ublkb17", nil }); err != nil {
			return err
		}
		undo.push("restore VM", func() error {
			order = append(order, "stop VM")
			return nil
		})
		return nil
	})
	progress.finish(err)
	require.NoDirExists(t, final.root, "cleanup failure must block local publication")
	require.ErrorIs(t, err, busy)
	for _, path := range []string{config, workDir, staging.root} {
		require.ErrorContains(t, err, path)
	}
	require.Contains(t, log.String(), `phase="verifying sealed template restore" status=failed`)
	require.Contains(t, log.String(), `reason="`)
	require.Equal(t, []string{"stop VM", "detach", "recover by config"}, order)
	require.NoError(t, undo.run()) // runBuild's outer rollback
	require.NoDirExists(t, final.root)
	for _, path := range []string{config, upper, staging.blobPath(blob.Digest)} {
		require.FileExists(t, path)
	}
}

func TestFinalizeBuildArtifactsCleansUpAfterCancellation(t *testing.T) {
	staging, final, err := createStagedArtifactLayout(t.TempDir(), "test")
	require.NoError(t, err)
	undo := &rollback{}
	undo.push("staging "+staging.root, func() error { return os.RemoveAll(staging.root) })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var stopped bool
	err = finalizeBuildArtifacts(ctx, staging, final, &buildProgress{output: &bytes.Buffer{}}, undo, func(undo *rollback) error {
		undo.push("restore VM", func() error {
			stopped = true
			return nil
		})
		cancel()
		return ctx.Err()
	})
	require.True(t, stopped)
	require.ErrorIs(t, err, context.Canceled)
	require.NoDirExists(t, final.root)
	require.DirExists(t, staging.root)
	require.NoError(t, undo.run())
	require.NoDirExists(t, staging.root)
}
