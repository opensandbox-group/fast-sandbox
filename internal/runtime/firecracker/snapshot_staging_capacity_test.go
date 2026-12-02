package firecracker

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type snapshotCapacityPublisher struct {
	AgentClient
	publish func(context.Context, string) error
}

func (p snapshotCapacityPublisher) PublishImage(ctx context.Context, request, kind, key, dir string) (PublishOutcome, error) {
	if err := p.publish(ctx, dir); err != nil {
		return PublishOutcome{}, err
	}
	return p.AgentClient.PublishImage(ctx, request, kind, key, dir)
}

func awaitSnapshotCapacity[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(10 * time.Second):
		t.Fatal("timed out at snapshot capacity barrier")
		var zero T
		return zero
	}
}

func TestSnapshotStagingCapacityConcurrentCaptures(t *testing.T) {
	for _, tc := range []struct {
		name string
		fits int64
		kind fastletapi.SnapshotKind
	}{
		{name: "template waits for checkpoint", fits: 1, kind: fastletapi.SnapshotKindCheckpoint},
		{name: "both templates fit", fits: 2, kind: fastletapi.SnapshotKindTemplate},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, agent := newSnapshotFixture(t)
			b, _ := newSnapshotFixture(t)
			b.stateRoot = a.stateRoot
			b.driver.config.StateRoot = a.stateRoot
			b.sandboxSpec.Identity.SandboxUID = "sandbox-2"
			aID := seedRunningSandbox(t, a, PhaseRunning)
			bID := seedRunningSandbox(t, b, PhaseRunning)
			need, err := a.driver.dumpFootprintBytes(dumpPlan{sandboxDir: filepath.Join(a.stateRoot, sandboxStateDir, aID)})
			require.NoError(t, err)
			b.driver.snapshotCapacityWait = 100 * time.Millisecond
			b.driver.gcTrigger = make(chan struct{}, 1)

			// Hold A before any staging write until B starts its admission attempt.
			unlock, err := lockSandboxLifecycle(t.Context(), a.stateRoot, aID)
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			var captures sync.WaitGroup
			var unlockOnce sync.Once
			defer func() {
				cancel()
				unlockOnce.Do(unlock)
				captures.Wait()
			}()
			aProbed, bProbed, publishing, published := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
			var aProbeOnce, bProbeOnce sync.Once
			a.driver.snapshotFree = func(string) int64 {
				aProbeOnce.Do(func() { close(aProbed) })
				return tc.fits * need
			}
			b.driver.snapshotFree = func(string) int64 {
				bProbeOnce.Do(func() {
					close(bProbed)
					select {
					case <-publishing:
					case <-ctx.Done():
					}
				})
				return tc.fits * need
			}
			a.driver.newAgentClient = func(string) (AgentClient, error) {
				return snapshotCapacityPublisher{AgentClient: agent, publish: func(ctx context.Context, _ string) error {
					close(publishing)
					select {
					case <-published:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}}, nil
			}
			aInput := &runtimecontract.SnapshotInput{SandboxID: aID, SnapshotID: "snap-a", Kind: tc.kind}
			if tc.kind == fastletapi.SnapshotKindTemplate {
				aInput.TemplateName = "app-a"
			}
			bInput := &runtimecontract.SnapshotInput{SandboxID: bID, SnapshotID: "snap-b", TemplateName: "app-b"}
			aDone, bDone := make(chan error, 1), make(chan error, 1)
			captures.Go(func() {
				_, err := a.driver.CreateSnapshot(ctx, aInput)
				aDone <- err
			})
			awaitSnapshotCapacity(t, aProbed)
			captures.Go(func() {
				_, err := b.driver.CreateSnapshot(ctx, bInput)
				bDone <- err
			})
			awaitSnapshotCapacity(t, bProbed)
			require.NoDirExists(t, filepath.Join(a.stateRoot, snapshotStagingDir, aInput.SnapshotID))
			unlockOnce.Do(unlock)
			awaitSnapshotCapacity(t, publishing)
			bErr := awaitSnapshotCapacity(t, bDone)
			close(published)
			require.NoError(t, awaitSnapshotCapacity(t, aDone))
			require.NoDirExists(t, filepath.Join(a.stateRoot, snapshotStagingDir, aInput.SnapshotID))
			if tc.fits == 1 {
				require.ErrorIs(t, bErr, runtimecontract.ErrInsufficientStorage)
				require.NotContains(t, b.server.recordedCalls(), "PATCH /vm")
				require.Empty(t, b.driver.gcTrigger, "reservation contention should not trigger cache GC")
				bInput.SnapshotID = "snap-b-retry"
				_, err := b.driver.CreateSnapshot(t.Context(), bInput)
				require.NoError(t, err)
			} else {
				require.NoError(t, bErr)
			}
			require.Contains(t, b.server.recordedCalls(), "PATCH /vm")
		})
	}
}

const snapshotCapacityProcessRoot = "FAST_SANDBOX_TEST_SNAPSHOT_CAPACITY_ROOT"
const snapshotCapacityTestAllocation = 32 << 20

func TestSnapshotStagingCapacityAcrossProcesses(t *testing.T) {
	root := t.TempDir()
	owner, sendOwner := startSnapshotCapacityProcess(t, root)
	_, sendContender := startSnapshotCapacityProcess(t, root)
	sendOwner("reserve", "reserved")
	records, err := filepath.Glob(filepath.Join(root, snapshotCapacityDir, "reservation-*"))
	require.NoError(t, err)
	require.Len(t, records, 1)
	sendContender("reserve", "insufficient")
	before, err := stagingFree(root)
	require.NoError(t, err)
	sendOwner("write", "written")
	require.NoError(t, owner.Process.Kill())
	var exit *exec.ExitError
	require.ErrorAs(t, owner.Wait(), &exit)
	require.Equal(t, syscall.SIGKILL, exit.Sys().(syscall.WaitStatus).Signal())
	require.FileExists(t, records[0])

	sendContender("reserve", "reserved")
	require.NoFileExists(t, records[0], "the next process reaps the exited owner's record")
	sendContender("release", "released")
	assertSnapshotResidueConsumesCapacity(t, root, before, filepath.Join(root, snapshotStagingDir, "abandoned", memorySnapshotName))
}

func startSnapshotCapacityProcess(t *testing.T, root string) (*exec.Cmd, func(string, string)) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSnapshotStagingCapacityProcessHelper$")
	cmd.Env = append(os.Environ(), snapshotCapacityProcessRoot+"="+root)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	require.NoError(t, err)
	out, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		_ = in.Close()
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	scan := bufio.NewScanner(out)
	return cmd, func(action, want string) {
		t.Helper()
		_, err := fmt.Fprintln(in, action)
		require.NoError(t, err)
		line := make(chan string, 1)
		go func() {
			scan.Scan()
			line <- scan.Text()
		}()
		require.Equal(t, want, awaitSnapshotCapacity(t, line))
	}
}

func TestSnapshotStagingCapacityProcessHelper(t *testing.T) {
	root := os.Getenv(snapshotCapacityProcessRoot)
	if root == "" {
		t.Skip("subprocess fixture")
	}
	const need = int64(1 << 20)
	d := &Driver{snapshotFree: func(string) int64 { return need }}
	var release func()
	commands := bufio.NewScanner(os.Stdin)
	for commands.Scan() {
		switch commands.Text() {
		case "reserve":
			var err error
			release, err = d.reserveSnapshotStaging(t.Context(), root, need)
			if errors.Is(err, runtimecontract.ErrInsufficientStorage) {
				fmt.Println("insufficient")
				continue
			}
			require.NoError(t, err)
			t.Cleanup(release)
			fmt.Println("reserved")
		case "write":
			path := filepath.Join(root, snapshotStagingDir, "abandoned", memorySnapshotName)
			require.NoError(t, os.MkdirAll(filepath.Dir(path), 0700))
			file, err := os.Create(path)
			require.NoError(t, err)
			require.NoError(t, unix.Fallocate(int(file.Fd()), 0, 0, snapshotCapacityTestAllocation))
			require.NoError(t, file.Close())
			fmt.Println("written")
		case "release":
			release()
			fmt.Println("released")
		default:
			t.Fatalf("unknown subprocess action %q", commands.Text())
		}
	}
	require.NoError(t, commands.Err())
}

func assertSnapshotResidueConsumesCapacity(t *testing.T, root string, before int64, path string) {
	t.Helper()
	require.FileExists(t, path)
	after, err := stagingFree(root)
	require.NoError(t, err)
	require.Less(t, after, before-snapshotCapacityTestAllocation/2)
	d := &Driver{}
	_, err = d.reserveSnapshotStaging(t.Context(), root, before-snapshotCapacityTestAllocation/2)
	var shortage *snapshotCapacityShortage
	require.ErrorAs(t, err, &shortage)
	require.Zero(t, shortage.reserved, "only the remaining files use space")
	require.FileExists(t, path, "admission must leave capture recovery to its owner")
}

func TestSnapshotStagingCapacitySharedWithRootfsOnly(t *testing.T) {
	t.Setenv(ociSnapshotRepositoryEnv, "")
	fixture, _ := newSnapshotFixture(t)
	d := fixture.driver
	fullID := seedRunningSandbox(t, fixture, PhaseRunning)
	full := &runtimecontract.SnapshotInput{SandboxID: fullID, SnapshotID: "snap-full", TemplateName: "app-full"}
	need, err := d.dumpFootprintBytes(dumpPlan{sandboxDir: filepath.Join(fixture.stateRoot, sandboxStateDir, fullID)})
	require.NoError(t, err)
	d.snapshotFree = func(string) int64 { return need }
	d.snapshotCapacityWait = 50 * time.Millisecond

	fixture.sandboxSpec.Identity.SandboxUID = "rootfs-source"
	fixture.sandboxSpec.Desired.Image = "oci://r.example/templates/base:seed"
	rootfsID := seedRunningSandbox(t, fixture, PhaseRunning)
	rootfs := &runtimecontract.SnapshotInput{SandboxID: rootfsID, SnapshotID: "snap-rootfs", Mode: fastletapi.SnapshotModeRootfsOnly}
	seedSnapshotCapacityOCI(t, fixture, rootfsID)
	staging := snapshotStagingPath(fixture.stateRoot, d.podUID, rootfs.SnapshotID, true)
	require.NoError(t, os.MkdirAll(staging, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(staging, "old-cut"), []byte("leftover"), 0600))
	var rootfsErr error
	full.OnPublishing = func() {
		device, _, _, release, err := d.prepareRootfsCut(t.Context(), rootfs, fixture.sandboxSpec.Desired.Image, false)
		if err == nil {
			_ = device.Close()
			release()
		}
		rootfsErr = err
	}
	_, err = d.CreateSnapshot(t.Context(), full)
	require.NoError(t, err)
	require.ErrorIs(t, rootfsErr, runtimecontract.ErrInsufficientStorage)
	require.NoDirExists(t, staging, "per-operation cleanup precedes admission")
	require.NoDirExists(t, filepath.Join(fixture.stateRoot, sandboxStateDir, rootfsID, "rootfs-capture"))

	// The same RootfsOnly preparation boundary admits a cut once Full finishes.
	device, _, _, release, err := d.prepareRootfsCut(t.Context(), rootfs, fixture.sandboxSpec.Desired.Image, false)
	require.NoError(t, err)
	t.Cleanup(release)
	defer device.Close()
	full.OnPublishing = nil
	full.SnapshotID = "full-contender"
	full.TemplateName = "app-contender"
	calls := fixture.server.recordedCalls()
	_, err = d.CreateSnapshot(t.Context(), full)
	require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
	require.Equal(t, calls, fixture.server.recordedCalls(), "Full must not pause during the RootfsOnly reservation")
	release()
	_, err = d.CreateSnapshot(t.Context(), full)
	require.NoError(t, err)
}

func seedSnapshotCapacityOCI(t *testing.T, fixture *driverFixture, sandboxID string) {
	t.Helper()
	home := filepath.Join(fixture.driver.ociRoot(), "sandboxes", sandboxID)
	upper := filepath.Join(home, "upper")
	require.NoError(t, os.MkdirAll(upper, 0700))
	data, index := filepath.Join(upper, "writable_data"), filepath.Join(upper, "writable_index")
	require.NoError(t, os.WriteFile(data, []byte("upper data"), 0600))
	require.NoError(t, os.WriteFile(index, []byte("upper index"), 0600))
	require.NoError(t, os.MkdirAll(filepath.Join(home, "mnt"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(home, "mnt", snapshotManifestName), mustPreparedManifest(t), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(home, "state.json"), []byte(`{"rootfs_base_layers":1}`), 0600))
	config, err := json.Marshal(map[string]any{
		"repoBlobUrl": "https://r.example/v2/templates/base/blobs",
		"lowers":      []map[string]any{{"digest": "sha256:" + strings.Repeat("a", 64), "size": 123}},
		"upper":       map[string]string{"data": data, "index": index},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(home, "rootfs.config.v1.json"), config, 0600))
	device := filepath.Join(fixture.stateRoot, sandboxStateDir, sandboxID, rootfsDeviceName)
	require.NoError(t, os.WriteFile(device, nil, 0600))
}

func TestSnapshotStagingCapacityReleasedAfterFullFailure(t *testing.T) {
	for _, failure := range []string{"dump", "publisher", "cancellation"} {
		t.Run(failure, func(t *testing.T) {
			fixture, agent := newSnapshotFixture(t)
			d := fixture.driver
			id := seedRunningSandbox(t, fixture, PhaseRunning)
			need, err := d.dumpFootprintBytes(dumpPlan{sandboxDir: filepath.Join(fixture.stateRoot, sandboxStateDir, id)})
			require.NoError(t, err)
			d.snapshotFree = func(string) int64 { return need }
			d.snapshotCapacityWait = 50 * time.Millisecond
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			publishErr := errors.New("injected publisher failure")
			failPublish := true
			switch failure {
			case "dump":
				fixture.server.mu.Lock()
				fixture.server.failSnapshot = true
				fixture.server.mu.Unlock()
			case "publisher", "cancellation":
				d.newAgentClient = func(string) (AgentClient, error) {
					return snapshotCapacityPublisher{AgentClient: agent, publish: func(ctx context.Context, _ string) error {
						if !failPublish {
							return nil
						}
						if failure == "cancellation" {
							cancel()
							return ctx.Err()
						}
						return publishErr
					}}, nil
				}
			}
			input := &runtimecontract.SnapshotInput{SandboxID: id, SnapshotID: "failed", TemplateName: "app"}
			_, err = d.CreateSnapshot(ctx, input)
			switch failure {
			case "dump":
				require.ErrorContains(t, err, "create Firecracker snapshot")
			case "publisher":
				require.ErrorIs(t, err, publishErr)
			case "cancellation":
				require.ErrorIs(t, err, context.Canceled)
			}
			require.NoDirExists(t, snapshotStagingPath(fixture.stateRoot, d.podUID, input.SnapshotID, false))
			fixture.server.mu.Lock()
			running := fixture.server.running
			fixture.server.failSnapshot = false
			fixture.server.mu.Unlock()
			require.True(t, running)
			failPublish = false
			input.SnapshotID = "retry"
			_, err = d.CreateSnapshot(t.Context(), input)
			require.NoError(t, err)
		})
	}
}

func TestSnapshotStagingCapacityCancelWait(t *testing.T) {
	fixture, _ := newSnapshotFixture(t)
	d := fixture.driver
	id := seedRunningSandbox(t, fixture, PhaseRunning)
	need, err := d.dumpFootprintBytes(dumpPlan{sandboxDir: filepath.Join(fixture.stateRoot, sandboxStateDir, id)})
	require.NoError(t, err)
	d.snapshotFree = func(string) int64 { return need }
	release, err := d.reserveSnapshotStaging(t.Context(), fixture.stateRoot, need)
	require.NoError(t, err)
	t.Cleanup(release)

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	input := &runtimecontract.SnapshotInput{SandboxID: id, SnapshotID: "waiting", TemplateName: "app"}
	_, err = d.CreateSnapshot(ctx, input)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotContains(t, fixture.server.recordedCalls(), "PATCH /vm")
	release()
	_, err = d.CreateSnapshot(t.Context(), input)
	require.NoError(t, err)
}

func TestSnapshotStagingCapacityReleasedAfterOCIFailure(t *testing.T) {
	for _, cleanupFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("cleanupFails=%t", cleanupFails), func(t *testing.T) {
			fixture := newSnapshotDriverFixture(t)
			d := fixture.driver
			d.podUID = "pod-1"
			d.snapshotCapacityWait = 50 * time.Millisecond
			t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
			t.Setenv(ociSnapshotRepositoryEnv, "")
			fixture.sandboxSpec.Desired.Image = "oci://r.example/templates/base:seed"
			input := &runtimecontract.SnapshotInput{SnapshotID: "snap-oci"}
			staging := snapshotStagingPath(fixture.stateRoot, d.podUID, input.SnapshotID, true)
			residue := filepath.Join(staging, "pack-residue")
			if !cleanupFails {
				fixture.server.socket = startFakeFirecracker(t, func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/snapshot/create" {
						if err := os.Mkdir(filepath.Join(staging, ".pack-owner.json"), 0700); err != nil {
							http.Error(w, err.Error(), http.StatusInternalServerError)
							return
						}
					}
					fixture.server.handle(w, r)
				})
			} else {
				installOCIRegistryConfig(t, registryconfig.Credential{Host: "r.example", Username: "test", Password: "test"})
				t.Setenv("TEST_SNAPSHOT_STAGING", staging)
				bin := t.TempDir()
				t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
				script := `#!/bin/sh
set -eu
for arg do
  if [ "$arg" = cleanup-pack ]; then
    echo 'injected cleanup failure' >&2
    exit 1
  fi
done
touch "$TEST_SNAPSHOT_STAGING/.pack-resources-active"
dd if=/dev/urandom of="$TEST_SNAPSHOT_STAGING/pack-residue" bs=1048576 count=32 2>/dev/null
echo 'injected pack failure' >&2
exit 1
`
				require.NoError(t, os.WriteFile(filepath.Join(bin, "fsb-vm"), []byte(script), 0700))
			}
			input.SandboxID = seedRunningSandbox(t, fixture, PhaseRunning)
			seedSnapshotCapacityOCI(t, fixture, input.SandboxID)
			need, err := d.dumpFootprintBytes(dumpPlan{sandboxID: input.SandboxID, sandboxDir: filepath.Join(fixture.stateRoot, sandboxStateDir, input.SandboxID)})
			require.NoError(t, err)
			d.snapshotFree = func(string) int64 { return need }
			before, err := stagingFree(fixture.stateRoot)
			require.NoError(t, err)
			_, err = d.CreateSnapshot(t.Context(), input)
			if cleanupFails {
				require.ErrorContains(t, err, "injected pack failure")
				_, err = d.CreateSnapshot(t.Context(), input)
				require.ErrorContains(t, err, "injected cleanup failure")
				assertSnapshotResidueConsumesCapacity(t, fixture.stateRoot, before, residue)
			} else {
				require.ErrorContains(t, err, ".pack-owner.json")
				require.NoDirExists(t, staging)
			}
			release, err := d.reserveSnapshotStaging(t.Context(), fixture.stateRoot, need)
			require.NoError(t, err, "OCI publication must return the reservation even if recovery retains staging")
			release()
		})
	}
}

func TestSnapshotStagingCapacityInvalidInputsFailBeforePause(t *testing.T) {
	for _, scenario := range []string{"invalid estimate", "invalid admission directory", "invalid live record"} {
		t.Run(scenario, func(t *testing.T) {
			fixture, _ := newSnapshotFixture(t)
			dir := filepath.Join(fixture.stateRoot, snapshotCapacityDir)
			var want string
			switch scenario {
			case "invalid estimate":
				fixture.sandboxSpec.Limits.Memory = "invalid"
				want = "estimate snapshot staging footprint"
			case "invalid admission directory":
				require.NoError(t, os.WriteFile(dir, nil, 0600))
				want = "prepare snapshot staging reservations"
			case "invalid live record":
				require.NoError(t, os.Mkdir(dir, 0700))
				file, err := os.Create(filepath.Join(dir, "reservation-invalid"))
				require.NoError(t, err)
				defer file.Close()
				require.NoError(t, unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB))
				want = "invalid reserved byte count"
			}
			id := seedRunningSandbox(t, fixture, PhaseRunning)
			_, err := fixture.driver.CreateSnapshot(t.Context(), &runtimecontract.SnapshotInput{SandboxID: id, SnapshotID: "snap", TemplateName: "app"})
			require.ErrorContains(t, err, want)
			require.NotErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
			require.NotContains(t, fixture.server.recordedCalls(), "PATCH /vm")
		})
	}
}
