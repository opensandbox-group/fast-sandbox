package firecracker

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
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

	"fast-sandbox/internal/guestcontrol"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/firecracker/snapshotcapacity"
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
		name          string
		fits          int64
		first, second fastletapi.SnapshotKind
	}{
		{name: "template waits for checkpoint", fits: 1, first: fastletapi.SnapshotKindCheckpoint, second: fastletapi.SnapshotKindTemplate},
		{name: "checkpoint waits for template", fits: 1, first: fastletapi.SnapshotKindTemplate, second: fastletapi.SnapshotKindCheckpoint},
		{name: "both templates fit", fits: 2, first: fastletapi.SnapshotKindTemplate, second: fastletapi.SnapshotKindTemplate},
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
			aInput := &runtimecontract.SnapshotInput{SandboxID: aID, SnapshotID: "snap-a", Kind: tc.first}
			if tc.first == fastletapi.SnapshotKindTemplate {
				aInput.TemplateName = "app-a"
			}
			bInput := &runtimecontract.SnapshotInput{SandboxID: bID, SnapshotID: "snap-b", Kind: tc.second}
			if tc.second == fastletapi.SnapshotKindTemplate {
				bInput.TemplateName = "app-b"
			}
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
const snapshotCapacityWriterSocket = "FAST_SANDBOX_TEST_SNAPSHOT_CAPACITY_WRITER_SOCKET"
const snapshotCapacityTestAllocation = 32 << 20

func TestSnapshotStagingCapacityAcrossProcesses(t *testing.T) {
	root := t.TempDir()
	owner, sendOwner := startSnapshotCapacityProcess(t, root)
	_, sendContender := startSnapshotCapacityProcess(t, root)
	sendOwner("reserve", "reserved")
	records, err := filepath.Glob(filepath.Join(root, snapshotcapacity.Directory, "reservation-*"))
	require.NoError(t, err)
	require.Len(t, records, 1)
	sendContender("reserve", "insufficient")
	sendOwner("write", "written")
	require.NoError(t, owner.Process.Kill())
	var exit *exec.ExitError
	require.ErrorAs(t, owner.Wait(), &exit)
	require.Equal(t, syscall.SIGKILL, exit.Sys().(syscall.WaitStatus).Signal())
	require.FileExists(t, records[0])

	sendContender("reserve", "reserved")
	require.NoFileExists(t, records[0], "the next process reaps the exited owner's record")
	sendContender("release", "released")
	assertSnapshotResidueConsumesCapacity(t, root, filepath.Join(root, snapshotStagingDir, "abandoned", memorySnapshotName))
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
	if socket := os.Getenv(snapshotCapacityWriterSocket); socket != "" {
		require.NoError(t, runSnapshotCapacityWriter(t, t.Context(), root, socket))
		return
	}
	const need = int64(1 << 20)
	d := &Driver{snapshotFree: func(string) int64 { return need }}
	var reservation *snapshotcapacity.Reservation
	commands := bufio.NewScanner(os.Stdin)
	for commands.Scan() {
		switch commands.Text() {
		case "reserve":
			var err error
			reservation, err = d.reserveSnapshotStaging(t.Context(), root, snapshotStagingFootprint(need, false))
			if errors.Is(err, runtimecontract.ErrInsufficientStorage) {
				fmt.Println("insufficient")
				continue
			}
			require.NoError(t, err)
			t.Cleanup(reservation.Release)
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
			reservation.Release()
			fmt.Println("released")
		default:
			t.Fatalf("unknown subprocess action %q", commands.Text())
		}
	}
	require.NoError(t, commands.Err())
}

func assertSnapshotResidueConsumesCapacity(t *testing.T, root, path string) {
	t.Helper()
	info, err := os.Stat(path)
	require.NoError(t, err)
	// Measure the retained file itself so other writers on the test filesystem
	// cannot skew a comparison between two free-space samples.
	require.Greater(t, info.Sys().(*syscall.Stat_t).Blocks*512, int64(snapshotCapacityTestAllocation/2))
	free, err := snapshotcapacity.Free(root)
	require.NoError(t, err)
	d := &Driver{snapshotFree: func(string) int64 { return free }}
	_, err = d.reserveSnapshotStaging(t.Context(), root, snapshotStagingFootprint(free+1, false))
	var shortage *snapshotcapacity.Shortage
	require.ErrorAs(t, err, &shortage)
	require.Zero(t, shortage.Reserved, "only the remaining files use space")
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
		device, plan, _, err := d.prepareRootfsCut(t.Context(), rootfs, fixture.sandboxSpec.Desired.Image, false)
		if err == nil {
			_ = device.Close()
			plan.capacity.Release()
		}
		rootfsErr = err
	}
	_, err = d.CreateSnapshot(t.Context(), full)
	require.NoError(t, err)
	require.ErrorIs(t, rootfsErr, runtimecontract.ErrInsufficientStorage)
	require.NoDirExists(t, staging, "per-operation cleanup precedes admission")
	require.NoDirExists(t, filepath.Join(fixture.stateRoot, sandboxStateDir, rootfsID, "rootfs-capture"))

	// The same RootfsOnly preparation boundary admits a cut once Full finishes.
	device, plan, _, err := d.prepareRootfsCut(t.Context(), rootfs, fixture.sandboxSpec.Desired.Image, false)
	require.NoError(t, err)
	t.Cleanup(plan.capacity.Release)
	defer device.Close()
	full.OnPublishing = nil
	full.SnapshotID = "full-contender"
	full.TemplateName = "app-contender"
	calls := fixture.server.recordedCalls()
	_, err = d.CreateSnapshot(t.Context(), full)
	require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
	require.Equal(t, calls, fixture.server.recordedCalls(), "Full must not pause during the RootfsOnly reservation")
	plan.capacity.Release()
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
	reservation, err := d.reserveSnapshotStaging(t.Context(), fixture.stateRoot, snapshotStagingFootprint(need, false))
	require.NoError(t, err)
	t.Cleanup(reservation.Release)

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	input := &runtimecontract.SnapshotInput{SandboxID: id, SnapshotID: "waiting", TemplateName: "app"}
	_, err = d.CreateSnapshot(ctx, input)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotContains(t, fixture.server.recordedCalls(), "PATCH /vm")
	reservation.Release()
	_, err = d.CreateSnapshot(t.Context(), input)
	require.NoError(t, err)
}

func TestSnapshotStagingCapacityTracksOCIPackWriteback(t *testing.T) {
	for _, cleanupFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("cleanupFails=%t", cleanupFails), func(t *testing.T) {
			fixture, _ := newSnapshotFixture(t)
			nativeSource := fixture.sandboxSpec
			d := fixture.driver
			d.podUID = "pod-1"
			d.snapshotCapacityWait = 250 * time.Millisecond
			t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
			t.Setenv(ociSnapshotRepositoryEnv, "")
			fixture.sandboxSpec.Desired.Image = "oci://r.example/templates/base:seed"
			input := &runtimecontract.SnapshotInput{SnapshotID: "snap-oci"}
			staging := snapshotStagingPath(fixture.stateRoot, d.podUID, input.SnapshotID, true)
			residue := filepath.Join(staging, "pack-residue")
			detached := filepath.Join(t.TempDir(), "detached")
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
				t.Setenv("TEST_SNAPSHOT_PACK_DETACHED", detached)
				bin := t.TempDir()
				t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
				script := `#!/bin/sh
set -eu
for arg do
  if [ "$arg" = cleanup-pack ]; then
    if [ -e "$TEST_SNAPSHOT_PACK_DETACHED" ]; then
      rm "$TEST_SNAPSHOT_STAGING/.pack-resources-active"
      exit 0
    fi
    echo 'injected cleanup failure' >&2
    exit 1
  fi
done
[ -d "$FAST_SANDBOX_PACK_CAPACITY_ROOT/snapshot-reservations" ]
[ -f /proc/self/fd/3 ]
[ "${*#*--max-rootfs-layers=2147483647}" != "$*" ]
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
			_, err = d.CreateSnapshot(t.Context(), input)
			if cleanupFails {
				require.ErrorContains(t, err, "injected pack failure")
				require.ErrorContains(t, err, "injected cleanup failure")
				writer, err := os.OpenFile(residue, os.O_WRONLY, 0600)
				require.NoError(t, err)
				defer writer.Close()
				fixture.sandboxSpec = nativeSource
				fixture.sandboxSpec.Identity.SandboxUID = "contender"
				id := seedRunningSandbox(t, fixture, PhaseRunning)
				calls := fixture.server.recordedCalls()
				contender := &runtimecontract.SnapshotInput{SandboxID: id, SnapshotID: "second", TemplateName: "second"}
				_, err = d.CreateSnapshot(t.Context(), contender)
				var shortage *snapshotcapacity.Shortage
				require.ErrorAs(t, err, &shortage)
				require.Equal(t, need, shortage.Reserved, "pack process exit does not end device writeback")
				require.Equal(t, calls, fixture.server.recordedCalls())
				require.NoError(t, unix.Fallocate(int(writer.Fd()), 0, snapshotCapacityTestAllocation, 1<<20))
				require.NoError(t, writer.Close())
				require.NoError(t, os.WriteFile(detached, nil, 0600))
				result, err := d.CreateSnapshot(t.Context(), contender)
				require.NoError(t, err, "a different snapshot retries cleanup while the original Fastlet is still alive")
				require.NotEmpty(t, result.ManifestRef)
				require.NoFileExists(t, filepath.Join(staging, snapshotcapacity.PackActiveMarker))
			} else {
				require.ErrorContains(t, err, ".pack-owner.json")
				require.NoDirExists(t, staging)
			}
			reservation, err := d.reserveSnapshotStaging(t.Context(), fixture.stateRoot, snapshotStagingFootprint(need, false))
			require.NoError(t, err, "pack resource recovery permits another capture")
			reservation.Release()
		})
	}
}

func TestSnapshotStagingPackRecoveryKeepsAdmissionOpen(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	root := t.TempDir()
	staging := filepath.Join(root, "old-pack")
	require.NoError(t, os.Mkdir(staging, 0700))
	marker := filepath.Join(staging, snapshotcapacity.PackActiveMarker)
	require.NoError(t, os.WriteFile(marker, nil, 0600))
	free := func(string) (int64, error) { return 2, nil }
	pack, err := snapshotcapacity.Reserve(ctx, root, snapshotcapacity.Footprint{Bytes: 1, Inodes: 1}, free)
	require.NoError(t, err)
	defer pack.Release()
	require.NoError(t, pack.TrackPack(staging))
	mustSkip := func(context.Context, string) error {
		return errors.New("unexpected concurrent pack cleanup")
	}
	var recovery, otherFastlet snapshotcapacity.PackRecovery
	recovered, err := recovery.Recover(ctx, root, mustSkip)
	require.NoError(t, err)
	require.False(t, recovered, "the live pack owns its record")
	pack.Release()

	started, finish := make(chan string, 1), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := recovery.Recover(ctx, root, func(ctx context.Context, path string) error {
			started <- path
			select {
			case <-finish:
				return os.Remove(marker)
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		done <- err
	}()
	require.Equal(t, staging, awaitSnapshotCapacity(t, started))
	recovered, err = otherFastlet.Recover(ctx, root, mustSkip)
	require.NoError(t, err)
	require.False(t, recovered, "the recovering Fastlet owns its record")
	admission, stop := context.WithTimeout(ctx, 250*time.Millisecond)
	defer stop()
	other, err := snapshotcapacity.Reserve(admission, root, snapshotcapacity.Footprint{Bytes: 1, Inodes: 1}, free)
	require.NoError(t, err, "an unrelated capture fits while cleanup is running")
	other.Release()
	_, err = snapshotcapacity.Reserve(admission, root, snapshotcapacity.Footprint{Bytes: 2, Inodes: 1}, free)
	require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage, "the old pack is still charged")
	close(finish)
	require.NoError(t, awaitSnapshotCapacity(t, done))
	next, err := snapshotcapacity.Reserve(ctx, root, snapshotcapacity.Footprint{Bytes: 2, Inodes: 1}, free)
	require.NoError(t, err)
	next.Release()
}

func TestSnapshotStagingPackRecoveryAdvancesPastTimeout(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	free := func(string) (int64, error) { return 2, nil }
	first, err := snapshotcapacity.Reserve(ctx, root, snapshotcapacity.Footprint{Bytes: 1, Inodes: 1}, free)
	require.NoError(t, err)
	defer first.Release()
	second, err := snapshotcapacity.Reserve(ctx, root, snapshotcapacity.Footprint{Bytes: 1, Inodes: 1}, free)
	require.NoError(t, err)
	defer second.Release()
	if first.File.Name() > second.File.Name() {
		first, second = second, first
	}
	slowBundle := filepath.Join(root, "slow")
	readyBundle := filepath.Join(root, "ready")
	slowMarker := filepath.Join(slowBundle, snapshotcapacity.PackActiveMarker)
	readyMarker := filepath.Join(readyBundle, snapshotcapacity.PackActiveMarker)
	for _, marker := range []string{slowMarker, readyMarker} {
		require.NoError(t, os.Mkdir(filepath.Dir(marker), 0700))
		require.NoError(t, os.WriteFile(marker, nil, 0600))
	}
	require.NoError(t, first.TrackPack(slowBundle))
	require.NoError(t, second.TrackPack(readyBundle))
	first.Release()
	second.Release()

	var attempts []string
	var recovery snapshotcapacity.PackRecovery
	recoverRound := func() bool {
		scan, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		recovered, err := recovery.Recover(scan, root, func(ctx context.Context, bundle string) error {
			attempts = append(attempts, bundle)
			if bundle == slowBundle {
				<-ctx.Done()
				return ctx.Err()
			}
			return os.Remove(readyMarker)
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		return recovered
	}
	require.False(t, recoverRound())
	require.Equal(t, []string{slowBundle}, attempts)
	_, err = snapshotcapacity.Reserve(ctx, root, snapshotcapacity.Footprint{Bytes: 1, Inodes: 1}, free)
	require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)

	require.True(t, recoverRound())
	require.Equal(t, []string{slowBundle, readyBundle, slowBundle}, attempts)
	require.FileExists(t, slowMarker)
	require.NoFileExists(t, readyMarker)
	next, err := snapshotcapacity.Reserve(ctx, root, snapshotcapacity.Footprint{Bytes: 1, Inodes: 1}, free)
	require.NoError(t, err, "the later pack released enough space for admission")
	next.Release()
	_, err = snapshotcapacity.Reserve(ctx, root, snapshotcapacity.Footprint{Bytes: 2, Inodes: 1}, free)
	var shortage *snapshotcapacity.Shortage
	require.ErrorAs(t, err, &shortage)
	require.EqualValues(t, 1, shortage.Reserved, "the timed-out pack remains charged")
}

func TestSnapshotStagingCapacityInvalidInputsFailBeforePause(t *testing.T) {
	for _, scenario := range []string{"invalid estimate", "invalid admission directory", "invalid live record"} {
		t.Run(scenario, func(t *testing.T) {
			fixture, _ := newSnapshotFixture(t)
			dir := filepath.Join(fixture.stateRoot, snapshotcapacity.Directory)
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

func TestSnapshotStagingCapacityRetainsAbandonedVMMWriter(t *testing.T) {
	for _, crash := range []bool{false, true} {
		name := "canceled request"
		if crash {
			name = "Fastlet SIGKILL"
		}
		t.Run(name, func(t *testing.T) {
			fixture, _ := newSnapshotFixture(t)
			id := seedRunningSandbox(t, fixture, PhaseRunning)
			contender := &runtimecontract.SnapshotInput{SandboxID: id, SnapshotID: "contender", TemplateName: "contender"}
			need, err := fixture.driver.dumpFootprintBytes(dumpPlan{sandboxDir: filepath.Join(fixture.stateRoot, sandboxStateDir, id)})
			require.NoError(t, err)
			fixture.driver.snapshotFree = func(string) int64 { return need }
			fixture.driver.snapshotCapacityWait = 200 * time.Millisecond
			spill := t.TempDir()
			t.Setenv(snapshotSpillDirEnv, spill)

			started := make(chan string, 1)
			finish := make(chan struct{})
			wrote := make(chan error, 1)
			var api sync.Mutex
			socket := startFakeFirecracker(t, func(w http.ResponseWriter, r *http.Request) {
				// Firecracker, unlike net/http, waits for each VMM response
				// before processing any other connection.
				api.Lock()
				defer api.Unlock()
				switch r.URL.Path {
				case "/snapshot/create":
					var request SnapshotCreateRequest
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
						wrote <- err
						return
					}
					file, err := os.Create(request.MemFilePath)
					if err == nil {
						err = unix.Fallocate(int(file.Fd()), 0, 0, 1<<20)
					}
					if err != nil {
						wrote <- err
						return
					}
					started <- request.MemFilePath
					select {
					case <-finish:
						err = unix.Fallocate(int(file.Fd()), 0, 1<<20, 1<<20)
					case <-t.Context().Done():
					}
					wrote <- errors.Join(err, file.Close())
					w.WriteHeader(http.StatusNoContent)
				case "/":
					_, _ = w.Write([]byte(`{"state":"Running"}`))
				default:
					w.WriteHeader(http.StatusNoContent)
				}
			})

			var stopOwner func()
			if crash {
				owner := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestSnapshotStagingCapacityProcessHelper$")
				owner.Env = append(os.Environ(), snapshotCapacityProcessRoot+"="+fixture.stateRoot, snapshotCapacityWriterSocket+"="+socket)
				owner.Stderr = os.Stderr
				require.NoError(t, owner.Start())
				t.Cleanup(func() {
					if owner.ProcessState == nil {
						_ = owner.Process.Kill()
						_ = owner.Wait()
					}
				})
				stopOwner = func() {
					require.NoError(t, owner.Process.Kill())
					var exit *exec.ExitError
					require.ErrorAs(t, owner.Wait(), &exit)
					require.Equal(t, syscall.SIGKILL, exit.Sys().(syscall.WaitStatus).Signal())
				}
			} else {
				ctx, cancel := context.WithCancel(t.Context())
				t.Cleanup(cancel)
				done := make(chan error, 1)
				go func() { done <- runSnapshotCapacityWriter(t, ctx, fixture.stateRoot, socket) }()
				stopOwner = func() {
					cancel()
					require.ErrorIs(t, awaitSnapshotCapacity(t, done), context.Canceled)
				}
			}
			path := awaitSnapshotCapacity(t, started)
			require.Equal(t, filepath.Join(fixture.stateRoot, snapshotStagingDir, "dump-owner"), filepath.Dir(filepath.Dir(path)))
			entries, err := os.ReadDir(spill)
			require.NoError(t, err)
			require.Empty(t, entries, "same-volume spill uses tracked staging")
			stopOwner()
			_, err = fixture.driver.CreateSnapshot(t.Context(), contender)
			var shortage *snapshotcapacity.Shortage
			require.ErrorAs(t, err, &shortage)
			require.Equal(t, need, shortage.Reserved)
			require.NotContains(t, fixture.server.recordedCalls(), "PATCH /vm")
			require.NoFileExists(t, path, "the abandoned request cannot reopen its target")

			close(finish)
			require.NoError(t, awaitSnapshotCapacity(t, wrote), "independent VMM still wrote after its owner exited")
			_, err = fixture.driver.CreateSnapshot(t.Context(), contender)
			require.NoError(t, err, "the reservation can be reclaimed while the VMM remains alive")
			require.Contains(t, fixture.server.recordedCalls(), "PUT /snapshot/create")
		})
	}
}

func runSnapshotCapacityWriter(t *testing.T, ctx context.Context, root, socket string) error {
	t.Helper()
	fixture, _ := newSnapshotFixture(t)
	fixture.stateRoot, fixture.driver.config.StateRoot = root, root
	fixture.driver.newClient = NewClient
	fixture.server.socket = socket
	fixture.sandboxSpec.Identity.SandboxUID = "dump-owner"
	id := seedRunningSandbox(t, fixture, PhaseRunning)
	_, err := fixture.driver.CreateSnapshot(ctx, &runtimecontract.SnapshotInput{SandboxID: id, SnapshotID: "dump-owner", TemplateName: "dump-owner"})
	return err
}

func TestSnapshotStagingCapacityReapsExitedVMM(t *testing.T) {
	root := t.TempDir()
	socket := filepath.Join(root, "api.sock")
	vmm, err := net.Listen("unix", socket)
	require.NoError(t, err)
	t.Cleanup(func() { _ = vmm.Close() })
	d := &Driver{snapshotFree: func(string) int64 { return 1 }}
	reservation, err := d.reserveSnapshotStaging(t.Context(), root, snapshotStagingFootprint(1, false))
	require.NoError(t, err)
	t.Cleanup(reservation.Release)
	dumpDir, err := os.MkdirTemp(root, ".vmm-dump-")
	require.NoError(t, err)
	pin, err := reservation.ArmWriter(socket, dumpDir)
	require.NoError(t, err)
	require.NoError(t, pin.Close())
	reservation.Release()
	require.NoError(t, vmm.Close())
	require.NoFileExists(t, socket)

	next, err := d.reserveSnapshotStaging(t.Context(), root, snapshotStagingFootprint(1, false))
	require.NoError(t, err)
	defer next.Release()
	require.NoFileExists(t, reservation.File.Name())
	require.NoDirExists(t, dumpDir)
}

func TestSnapshotStagingAdmissionDeadlineIncludesFirstLock(t *testing.T) {
	fixture, _ := newSnapshotFixture(t)
	d := fixture.driver
	d.snapshotCapacityWait = 75 * time.Millisecond
	id := seedRunningSandbox(t, fixture, PhaseRunning)
	seedSnapshotCapacityOCI(t, fixture, id)
	lockDir := filepath.Join(fixture.stateRoot, snapshotcapacity.Directory)
	require.NoError(t, os.Mkdir(lockDir, 0700))
	lock, err := os.Create(filepath.Join(lockDir, snapshotcapacity.LockName))
	require.NoError(t, err)
	defer lock.Close()
	require.NoError(t, unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB))

	for _, mode := range []fastletapi.SnapshotMode{fastletapi.SnapshotModeFull, fastletapi.SnapshotModeRootfsOnly} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			input := &runtimecontract.SnapshotInput{SandboxID: id, SnapshotID: "contender", TemplateName: "contender", Mode: mode}
			var err error
			if mode == fastletapi.SnapshotModeFull {
				_, err = d.CreateSnapshot(ctx, input)
			} else {
				release, lockErr := lockSandboxLifecycle(ctx, fixture.stateRoot, id)
				require.NoError(t, lockErr)
				defer release()
				_, _, _, err = d.prepareRootfsCut(ctx, input, "oci://r.example/templates/base:seed", false)
			}
			require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
			require.ErrorContains(t, err, "admission deadline exceeded")
			require.NoError(t, ctx.Err(), "the admission deadline must precede the task deadline")
			require.Empty(t, fixture.server.recordedCalls())
			require.NoDirExists(t, filepath.Join(fixture.stateRoot, snapshotStagingDir))
		})
	}
}

func TestSnapshotStagingAdmissionWithExhaustedInodes(t *testing.T) {
	mount := os.Getenv("FAST_SANDBOX_TEST_SNAPSHOT_ENOSPC_ROOT")
	bin := os.Getenv("FAST_SANDBOX_TEST_FSB_VM_BIN")
	if mount == "" || bin == "" {
		t.Skip("requires a dedicated tmpfs with limited inodes and a built fsb-vm binary")
	}
	require.FileExists(t, filepath.Join(bin, "fsb-vm"))
	for _, tc := range []struct {
		name       string
		want       string
		layout     string
		freeInodes uint64
		reclaim    bool
		oci        bool
	}{
		{name: "absent directory after upgrade", reclaim: true},
		{name: "absent lock after upgrade", layout: "directory", reclaim: true},
		{name: "reclaim inodes for dump", layout: "lock", freeInodes: 6, reclaim: true},
		{name: "reclaim inodes for OCI pack", layout: "lock", freeInodes: 16, reclaim: true, oci: true},
		{name: "ledger stays full", want: "prepare snapshot staging reservations"},
		{name: "no inodes left for the dump", layout: "lock", freeInodes: 6, want: "inodes"},
		{name: "room for capture but not OCI pack", layout: "lock", freeInodes: 16, want: "inodes", oci: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, err := os.MkdirTemp(mount, "staging-")
			require.NoError(t, err)
			t.Cleanup(func() { _ = os.RemoveAll(root) })
			t.Setenv("TMPDIR", root)
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("FAST_SANDBOX_OCI_BLOB_CACHE_SIZE_BYTES", "1073741824")
			t.Setenv(snapshotSpillDirEnv, filepath.Join(root, "no-spill"))
			fixture, _ := newSnapshotFixture(t)
			d := fixture.driver
			d.snapshotCapacityWait = 600 * time.Millisecond
			d.gcTrigger = make(chan struct{}, 1)
			fixture.sandboxSpec.Limits.Memory = "128Mi"
			if tc.oci {
				t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
				t.Setenv(ociSnapshotRepositoryEnv, "")
				installOCIRegistryConfig(t, registryconfig.Credential{Host: "r.example", Username: "test", Password: "test"})
				fixture.sandboxSpec.Desired.Image = "oci://r.example/templates/base:seed"
			}
			id := seedRunningSandbox(t, fixture, PhaseRunning)
			seedSnapshotCapacityOCI(t, fixture, id)
			release, err := lockSandboxLifecycle(t.Context(), fixture.stateRoot, id)
			require.NoError(t, err)
			release()
			require.NoError(t, os.Mkdir(filepath.Join(fixture.stateRoot, snapshotStagingDir), 0700))
			precreateSnapshotCapacityLedger(t, fixture.stateRoot, tc.layout)
			cache := filepath.Join(fixture.stateRoot, "oci", "blobs")
			blobs := filepath.Join(cache, "sha256")
			require.NoError(t, os.MkdirAll(blobs, 0700))
			cacheLock := filepath.Join(cache, ".locks", "cache.lock")
			require.NoError(t, os.MkdirAll(filepath.Dir(cacheLock), 0700))
			require.NoError(t, os.WriteFile(cacheLock, nil, 0600))
			filler := blobs
			if !tc.reclaim {
				filler = filepath.Join(root, "non-cache-files")
				require.NoError(t, os.Mkdir(filler, 0700))
			}
			free, err := snapshotcapacity.Free(fixture.stateRoot)
			require.NoError(t, err)
			need, err := d.dumpFootprintBytes(dumpPlan{sandboxID: id, sandboxDir: filepath.Join(fixture.stateRoot, sandboxStateDir, id)})
			require.NoError(t, err)
			require.Greater(t, free, need, "the cache already meets the production byte threshold")
			filled := fillSnapshotInodes(t, filler, tc.freeInodes)
			require.Less(t, filled, 4096, "the cache already meets the production file limit")
			full := &runtimecontract.SnapshotInput{SandboxID: id, SnapshotID: "full", TemplateName: "full"}
			_, err = d.CreateSnapshot(t.Context(), full)
			if !tc.reclaim {
				require.Empty(t, fixture.server.recordedCalls(), "inode shortage must be detected before the VMM receives any requests")
			}
			require.Len(t, d.gcTrigger, 1, "the metadata error triggered capacity recovery")
			if tc.reclaim {
				if tc.oci {
					// The real pack command rejects the fake VMM's tiny memory file.
					require.ErrorContains(t, err, "package OCI snapshot")
					require.ErrorContains(t, err, "does not match")
				} else {
					require.NoError(t, err)
				}
				require.Contains(t, fixture.server.recordedCalls(), "PUT /snapshot/create")
				remaining, err := os.ReadDir(blobs)
				require.NoError(t, err)
				require.Less(t, len(remaining), filled, "production trim freed inodes")
				return
			}
			require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
			require.ErrorContains(t, err, tc.want)
			if tc.freeInodes == 0 {
				rootfs := &runtimecontract.SnapshotInput{SandboxID: id, SnapshotID: "rootfs", TemplateName: "rootfs", Mode: fastletapi.SnapshotModeRootfsOnly}
				_, _, _, err = d.prepareRootfsCut(t.Context(), rootfs, "oci://r.example/templates/base:seed", false)
				require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
			}
			require.NoDirExists(t, filepath.Join(fixture.stateRoot, snapshotStagingDir, "full"))
		})
	}
}

func TestSnapshotStagingRootfsOnlyClassifiesExhaustedMetadata(t *testing.T) {
	mount := os.Getenv("FAST_SANDBOX_TEST_SNAPSHOT_ENOSPC_ROOT")
	if mount == "" {
		t.Skip("requires a dedicated tmpfs with limited inodes")
	}
	for _, tc := range []struct {
		name           string
		freeInodes     uint64
		want           string
		admissionFails bool
	}{
		{name: "no inodes left for a rootfs cut", freeInodes: 5, want: "inodes", admissionFails: true},
		{name: "room for rootfs cut but not OCI pack", freeInodes: 16, want: "inodes", admissionFails: true},
		{name: "journal directory", want: "prepare RootfsOnly journal"},
		{name: "staging directory", freeInodes: 2, want: "prepare RootfsOnly staging"},
		{name: "staging owner record", freeInodes: 3, want: "prepare RootfsOnly staging"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, err := os.MkdirTemp(mount, "rootfs-")
			require.NoError(t, err)
			t.Cleanup(func() { _ = os.RemoveAll(root) })
			t.Setenv("TMPDIR", root)
			fixture, _ := newSnapshotFixture(t)
			d := fixture.driver
			d.podUID = "pod-1"
			input := &runtimecontract.SnapshotInput{
				SandboxID: seedRunningSandbox(t, fixture, PhaseRunning), SnapshotID: "rootfs",
				Mode: fastletapi.SnapshotModeRootfsOnly, Identity: &fixture.sandboxSpec.Identity,
			}
			seedSnapshotCapacityOCI(t, fixture, input.SandboxID)
			unlock, err := lockSandboxLifecycle(t.Context(), fixture.stateRoot, input.SandboxID)
			require.NoError(t, err)
			defer unlock()
			precreateSnapshotCapacityLedger(t, fixture.stateRoot, "lock")
			require.NoError(t, os.MkdirAll(filepath.Join(fixture.stateRoot, snapshotStagingDir, d.podUID), 0700))
			filler := filepath.Join(root, "filler")
			require.NoError(t, os.Mkdir(filler, 0700))
			if tc.admissionFails {
				fillSnapshotInodes(t, filler, tc.freeInodes)
			}

			device, plan, _, err := d.prepareRootfsCut(t.Context(), input, "oci://r.example/templates/base:seed", false)
			if tc.admissionFails {
				require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
				require.ErrorContains(t, err, tc.want)
				require.Nil(t, device)
				require.NoDirExists(t, filepath.Join(fixture.stateRoot, sandboxStateDir, input.SandboxID, "rootfs-capture"))
				require.Empty(t, fixture.server.recordedCalls())
				return
			}
			require.NoError(t, err)
			defer device.Close()
			defer plan.capacity.Release()
			// Writers outside the ledger can still exhaust capacity after admission.
			fillSnapshotInodes(t, filler, tc.freeInodes)
			record := captureRecord{
				Owner: input.Identity, Incarnation: "test-vmm", Device: device.Name(), Staging: plan.staging,
				Request: guestcontrol.Request{Protocol: guestcontrol.Protocol, Epoch: "test", Generation: 1, OperationID: input.SnapshotID},
			}
			journal, err := prepareRootfsCapture(plan.sandboxDir, &record, device, false)
			require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
			require.ErrorContains(t, err, tc.want)
			require.Nil(t, journal)
			require.NoDirExists(t, filepath.Join(plan.sandboxDir, "rootfs-capture"))
			require.NoDirExists(t, plan.staging)
			require.Empty(t, fixture.server.recordedCalls())
		})
	}
}

func TestSnapshotStagingCapacityReservesInodesAcrossCaptures(t *testing.T) {
	mount := os.Getenv("FAST_SANDBOX_TEST_SNAPSHOT_ENOSPC_ROOT")
	if mount == "" {
		t.Skip("requires a dedicated tmpfs with limited inodes")
	}
	root, err := os.MkdirTemp(mount, "contended-")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	precreateSnapshotCapacityLedger(t, root, "lock")
	filler := filepath.Join(root, "filler")
	require.NoError(t, os.Mkdir(filler, 0700))
	oci := snapshotStagingFootprint(1, true)
	native := snapshotStagingFootprint(1, false)
	fillSnapshotInodes(t, filler, uint64(oci.Inodes+native.Inodes))

	a, b := &Driver{}, &Driver{}
	first, err := a.reserveSnapshotStaging(t.Context(), root, oci)
	require.NoError(t, err)
	t.Cleanup(first.Release)
	_, err = b.reserveSnapshotStaging(t.Context(), root, native)
	var shortage *snapshotcapacity.Shortage
	require.ErrorAs(t, err, &shortage)
	require.True(t, shortage.Inodes)
	require.False(t, shortage.Physical())
	require.Equal(t, oci.Inodes, shortage.Reserved)

	first.Release()
	second, err := b.reserveSnapshotStaging(t.Context(), root, native)
	require.NoError(t, err)
	t.Cleanup(second.Release)
}

func precreateSnapshotCapacityLedger(t *testing.T, stateRoot, layout string) {
	t.Helper()
	if layout == "" {
		return
	}
	dir := filepath.Join(stateRoot, snapshotcapacity.Directory)
	require.NoError(t, os.Mkdir(dir, 0700))
	if layout == "lock" {
		require.NoError(t, os.WriteFile(filepath.Join(dir, snapshotcapacity.LockName), nil, 0600))
	}
}

func fillSnapshotInodes(t *testing.T, path string, remaining uint64) int {
	t.Helper()
	var stat unix.Statfs_t
	require.NoError(t, unix.Statfs(path, &stat))
	require.Greater(t, stat.Ffree, remaining)
	require.Less(t, stat.Ffree, uint64(1024), "test mount must have a small inode limit")
	count := int(stat.Ffree - remaining)
	for i := range count {
		require.NoError(t, os.WriteFile(filepath.Join(path, fmt.Sprintf("%064x", i)), nil, 0600))
	}
	require.NoError(t, unix.Statfs(path, &stat))
	require.Equal(t, remaining, stat.Ffree)
	return count
}
