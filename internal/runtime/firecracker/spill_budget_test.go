package firecracker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/guestcontrol"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

func testBudgetEffectiveFree(b *spillBudget, root string) (effectiveFree, inflightBytes int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	inflightBytes = b.inflightRemainingLocked()
	effectiveFree = b.freeBytesFn(root) - inflightBytes
	if effectiveFree < 0 {
		effectiveFree = 0
	}
	return effectiveFree, inflightBytes
}

func TestSpillBudgetUnit(t *testing.T) {
	const GiB = int64(1 << 30)

	t.Run("reserves_prevents_oversubscription_and_falls_back_after_wait", func(t *testing.T) {
		spillRoot := t.TempDir()
		var free atomic.Int64
		free.Store(10 * GiB)
		budget := newSpillBudget(4, 30*time.Millisecond, func(string) int64 { return free.Load() }, func(string) int64 { return 10 * GiB })

		resA, err := budget.acquire(t.Context(), true, spillRoot, 6*GiB)
		require.NoError(t, err)
		require.True(t, resA.spilled)
		require.Equal(t, 1, resA.inflightCount)
		require.Equal(t, 6*GiB, resA.inflightBytes)

		// Second request needs 6 GiB while only 4 GiB remains; waits briefly then falls back.
		resB, err := budget.acquire(t.Context(), true, spillRoot, 6*GiB)
		require.NoError(t, err)
		assert.False(t, resB.spilled)
		assert.Equal(t, "insufficient_capacity", resB.fallbackReason)
		assert.GreaterOrEqual(t, resB.waitDuration, 20*time.Millisecond)
		resB.reservation.Release()

		// Releasing A frees its in-flight reservation so C can spill immediately.
		resA.reservation.Release()
		resC, err := budget.acquire(t.Context(), true, spillRoot, 6*GiB)
		require.NoError(t, err)
		assert.True(t, resC.spilled)
		assert.Empty(t, resC.fallbackReason)
		resC.reservation.Release()
	})

	t.Run("filesystem_smaller_than_need_falls_back_immediately", func(t *testing.T) {
		spillRoot := t.TempDir()
		budget := newSpillBudget(4, 10*time.Second, func(string) int64 { return 4 * GiB }, func(string) int64 { return 4 * GiB })

		started := time.Now()
		res, err := budget.acquire(t.Context(), true, spillRoot, 6*GiB)
		require.NoError(t, err)
		defer res.reservation.Release()

		assert.False(t, res.spilled)
		assert.Equal(t, "spill_filesystem_too_small", res.fallbackReason)
		assert.Less(t, time.Since(started), 200*time.Millisecond, "must not wait when total /spill capacity can never fit need")
	})

	t.Run("wakes_waiter_when_inflight_releases", func(t *testing.T) {
		spillRoot := t.TempDir()
		budget := newSpillBudget(4, 5*time.Second, func(string) int64 { return 10 * GiB }, func(string) int64 { return 10 * GiB })

		resA, err := budget.acquire(t.Context(), true, spillRoot, 6*GiB)
		require.NoError(t, err)
		require.True(t, resA.spilled)

		done := make(chan spillAcquireResult, 1)
		go func() {
			r, acqErr := budget.acquire(t.Context(), true, spillRoot, 6*GiB)
			require.NoError(t, acqErr)
			done <- r
		}()

		time.Sleep(30 * time.Millisecond)
		resA.reservation.Release()

		select {
		case resB := <-done:
			assert.True(t, resB.spilled)
			assert.Less(t, resB.waitDuration, time.Second)
			resB.reservation.Release()
		case <-time.After(2 * time.Second):
			t.Fatal("waiter was not woken when in-flight reservation released")
		}
	})

	t.Run("wakes_waiter_on_notify_freed_after_pack_cleanup", func(t *testing.T) {
		spillRoot := t.TempDir()
		var free atomic.Int64
		// Simulate a finished spillDirect file occupying 8 GiB on a 10 GiB /spill.
		free.Store(2 * GiB)
		budget := newSpillBudget(4, 5*time.Second, func(string) int64 { return free.Load() }, func(string) int64 { return 10 * GiB })

		done := make(chan spillAcquireResult, 1)
		go func() {
			r, acqErr := budget.acquire(t.Context(), true, spillRoot, 6*GiB)
			require.NoError(t, acqErr)
			done <- r
		}()

		time.Sleep(30 * time.Millisecond)
		// Simulate OCI pack finishing and deleting the previous spill directory.
		free.Store(10 * GiB)
		budget.NotifyFreed()

		select {
		case resB := <-done:
			assert.True(t, resB.spilled)
			assert.Less(t, resB.waitDuration, time.Second)
			resB.reservation.Release()
		case <-time.After(2 * time.Second):
			t.Fatal("waiter was not woken by NotifyFreed")
		}
	})

	t.Run("ignores_stale_files_until_tracking_enabled_then_avoids_double_counting", func(t *testing.T) {
		spillRoot := t.TempDir()
		spillDir := filepath.Join(spillRoot, "snap-active")
		require.NoError(t, os.MkdirAll(spillDir, 0o750))

		// Seed a stale dump file left by a prior failed attempt before acquiring.
		memPath := filepath.Join(spillDir, jailedDumpMemoryName)
		require.NoError(t, os.WriteFile(memPath, make([]byte, 4<<20), 0o600))
		_, staleAllocated, err := artifacts.AllocatedFileBytes(memPath)
		require.NoError(t, err)
		require.Greater(t, staleAllocated, int64(0))

		const total = int64(20 << 20) // 20 MiB
		const need = int64(10 << 20)  // 10 MiB
		var free atomic.Int64
		free.Store(total - staleAllocated)

		budget := newSpillBudget(4, time.Second, func(string) int64 { return free.Load() }, func(string) int64 { return total })
		res, err := budget.acquire(t.Context(), true, spillRoot, need)
		require.NoError(t, err)
		defer res.reservation.Release()

		// Before stale targets are unlinked and EnableOnDiskTracking is called,
		// stale blocks must NOT be subtracted from the reservation (prevents double credit).
		effBeforeUnlink, inflightBeforeUnlink := testBudgetEffectiveFree(budget, spillRoot)
		assert.Equal(t, need, inflightBeforeUnlink, "stale blocks must not reduce in-flight reservation before unlink")
		assert.Equal(t, total-staleAllocated-need, effBeforeUnlink)

		// Unlink stale dump, reflect freed space in statfs, then enable on-disk tracking.
		require.NoError(t, os.Remove(memPath))
		free.Store(total)
		res.reservation.EnableOnDiskTracking(spillDir)

		effClean, inflightClean := testBudgetEffectiveFree(budget, spillRoot)
		assert.Equal(t, total-need, effClean)
		assert.Equal(t, need, inflightClean)

		// Write 4 MiB of fresh dump output and reflect the exact allocated bytes in statfs free.
		require.NoError(t, os.WriteFile(memPath, make([]byte, 4<<20), 0o600))
		_, allocated, err := artifacts.AllocatedFileBytes(memPath)
		require.NoError(t, err)
		require.Greater(t, allocated, int64(0))
		free.Store(total - allocated)

		effDuring, inflightDuring := testBudgetEffectiveFree(budget, spillRoot)
		assert.Equal(t, total-need, effDuring, "effective free must stay constant as bytes transition from reserved to on-disk")
		assert.Equal(t, need-allocated, inflightDuring)
	})

	t.Run("honors_context_cancellation_while_waiting", func(t *testing.T) {
		budget := newSpillBudget(1, 5*time.Second, func(string) int64 { return 10 * GiB }, func(string) int64 { return 10 * GiB })

		resA, err := budget.acquire(t.Context(), false, "", 0)
		require.NoError(t, err)
		defer resA.reservation.Release()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
		defer cancel()
		_, err = budget.acquire(ctx, false, "", 0)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

func startSnapshotHookFakeVMM(t *testing.T, onSnapshotCreate func(SnapshotCreateRequest)) (string, *atomic.Int32, *atomic.Int32) {
	t.Helper()
	var pauseCalls atomic.Int32
	var resumedCalls atomic.Int32
	var stateMu sync.Mutex
	state := vmRunning

	socket := startFakeFirecracker(t, func(w http.ResponseWriter, r *http.Request) {
		call := r.Method + " " + r.URL.Path
		switch call {
		case "GET /version":
			_ = json.NewEncoder(w).Encode(map[string]string{"firecracker_version": managedRootfsCaptureVersion})
		case "GET /":
			stateMu.Lock()
			cur := state
			stateMu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]string{"state": cur})
		case "PATCH /vm":
			var req map[string]string
			_ = json.NewDecoder(r.Body).Decode(&req)
			stateMu.Lock()
			switch req["state"] {
			case vmPaused:
				state = vmPaused
				pauseCalls.Add(1)
			case "Resumed":
				state = vmRunning
				resumedCalls.Add(1)
			}
			stateMu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case "PUT /snapshot/create":
			var req SnapshotCreateRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			if onSnapshotCreate != nil {
				onSnapshotCreate(req)
			}
			if req.SnapshotPath != "" {
				_ = os.WriteFile(req.SnapshotPath, []byte("vmstate-bytes"), 0o600)
			}
			if req.MemFilePath != "" {
				_ = os.WriteFile(req.MemFilePath, []byte("memory-bytes"), 0o600)
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	})
	return socket, &pauseCalls, &resumedCalls
}

func seedConcurrentSandbox(t *testing.T, stateRoot, imageRef, uid, snapID, socket string) directvm.CaptureSpec {
	t.Helper()
	dir := filepath.Join(stateRoot, sandboxStateDir, uid)
	require.NoError(t, os.MkdirAll(dir, 0o750))
	disk := filepath.Join(dir, instanceRootfsName)
	require.NoError(t, os.WriteFile(disk, []byte("live-rootfs-"+uid), 0o640))

	id := testIdentity(uid)
	require.NoError(t, saveState(dir, &SandboxState{
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: id,
			Desired:  fastletapi.SandboxDesiredSpec{Image: imageRef},
			Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "512Mi", PIDs: 256},
		},
		Phase:      PhaseRunning,
		PID:        5001,
		APIAddress: socket,
	}))

	return directvm.CaptureSpec{
		VM:           directvm.VMRef{Identity: id, Dir: dir, ControlEndpoint: socket},
		SnapshotID:   snapID,
		Mode:         fastletapi.SnapshotModeFull,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "tmpl-" + uid,
		Disk:         directvm.DiskAttachment{Ref: directvm.DiskRef{Identity: id, Path: disk, Provider: ArtifactProviderNative}, Path: disk},
		StagingDir:   filepath.Join(stateRoot, snapshotStagingDir, snapID),
	}
}

func TestVMMEngineConcurrentFullDumps(t *testing.T) {
	t.Run("independent_sandboxes_execute_pause_windows_concurrently_on_spill", func(t *testing.T) {
		stateRoot := t.TempDir()
		spillRoot := t.TempDir()
		t.Setenv(snapshotSpillDirEnv, spillRoot)

		imageRef := "app:v1"
		seedNativeCacheEntry(t, stateRoot, imageRef, testBootManifestDoc(t, false, nil), false, true)

		// Rendezvous barrier: both VMs must enter CreateSnapshot concurrently to proceed.
		enteredA := make(chan struct{})
		enteredB := make(chan struct{})
		var memPathA, memPathB string
		sockA, _, resA := startSnapshotHookFakeVMM(t, func(req SnapshotCreateRequest) {
			memPathA = req.MemFilePath
			close(enteredA)
			select {
			case <-enteredB:
			case <-time.After(3 * time.Second):
			}
		})
		sockB, _, resB := startSnapshotHookFakeVMM(t, func(req SnapshotCreateRequest) {
			memPathB = req.MemFilePath
			close(enteredB)
			select {
			case <-enteredA:
			case <-time.After(3 * time.Second):
			}
		})

		specA := seedConcurrentSandbox(t, stateRoot, imageRef, "sb-conc-a", "snap-conc-a", sockA)
		specB := seedConcurrentSandbox(t, stateRoot, imageRef, "sb-conc-b", "snap-conc-b", sockB)

		engine := NewVMMEngine(VMMEngineConfig{
			Config:             testVMMConfig(stateRoot),
			SnapshotFree:       func(string) int64 { return 20 << 30 },
			SpillFree:          func(string) int64 { return 20 << 30 },
			SpillTotal:         func(string) int64 { return 20 << 30 },
			MaxConcurrentDumps: 2,
			SpillBudgetWait:    time.Second,
		})

		var wg sync.WaitGroup
		errs := make([]error, 2)
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, errs[0] = engine.Capture(t.Context(), specA)
		}()
		go func() {
			defer wg.Done()
			_, errs[1] = engine.Capture(t.Context(), specB)
		}()

		select {
		case <-enteredA:
		case <-time.After(3 * time.Second):
			t.Fatal("sandbox A did not enter CreateSnapshot")
		}
		select {
		case <-enteredB:
		case <-time.After(3 * time.Second):
			t.Fatal("sandbox B was serialized behind sandbox A instead of dumping concurrently")
		}

		wg.Wait()
		require.NoError(t, errs[0])
		require.NoError(t, errs[1])
		assert.Equal(t, int32(1), resA.Load())
		assert.Equal(t, int32(1), resB.Load())
		assert.True(t, isPathWithinDir(memPathA, spillRoot), "sandbox A should dump to spill dir, got %s", memPathA)
		assert.True(t, isPathWithinDir(memPathB, spillRoot), "sandbox B should dump to spill dir, got %s", memPathB)
	})

	t.Run("respects_max_concurrent_dumps_limit", func(t *testing.T) {
		stateRoot := t.TempDir()
		spillRoot := t.TempDir()
		t.Setenv(snapshotSpillDirEnv, spillRoot)

		imageRef := "app:v1"
		seedNativeCacheEntry(t, stateRoot, imageRef, testBootManifestDoc(t, false, nil), false, true)

		var active atomic.Int32
		var peak atomic.Int32
		recordPeak := func(v int32) {
			for {
				cur := peak.Load()
				if v <= cur || peak.CompareAndSwap(cur, v) {
					return
				}
			}
		}

		const totalSandboxes = 4
		const maxConcurrent = 2
		specs := make([]directvm.CaptureSpec, totalSandboxes)
		for i := range totalSandboxes {
			sock, _, _ := startSnapshotHookFakeVMM(t, func(SnapshotCreateRequest) {
				cur := active.Add(1)
				recordPeak(cur)
				time.Sleep(60 * time.Millisecond)
				active.Add(-1)
			})
			uid := "sb-cap-" + string(rune('a'+i))
			snapID := "snap-cap-" + string(rune('a'+i))
			specs[i] = seedConcurrentSandbox(t, stateRoot, imageRef, uid, snapID, sock)
		}

		engine := NewVMMEngine(VMMEngineConfig{
			Config:             testVMMConfig(stateRoot),
			SnapshotFree:       func(string) int64 { return 20 << 30 },
			SpillFree:          func(string) int64 { return 20 << 30 },
			SpillTotal:         func(string) int64 { return 20 << 30 },
			MaxConcurrentDumps: maxConcurrent,
			SpillBudgetWait:    time.Second,
		})

		var wg sync.WaitGroup
		errs := make([]error, totalSandboxes)
		for i := range totalSandboxes {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				_, errs[idx] = engine.Capture(t.Context(), specs[idx])
			}(i)
		}
		wg.Wait()
		for i, err := range errs {
			require.NoError(t, err, "capture %d failed", i)
		}
		assert.Equal(t, int32(maxConcurrent), peak.Load(), "peak concurrent dumps must equal MaxConcurrentDumps")
	})

	t.Run("rootfs_only_capture_is_not_blocked_by_active_full_dump", func(t *testing.T) {
		stateRoot := t.TempDir()
		spillRoot := t.TempDir()
		t.Setenv(snapshotSpillDirEnv, spillRoot)

		fullImage := "app-full:v1"
		seedNativeCacheEntry(t, stateRoot, fullImage, testBootManifestDoc(t, false, nil), false, true)
		rootfsImage := "app-rootfs:v1"
		rootfsDoc := testBootManifestDoc(t, true, nil)
		rootfsDoc["guestControl"] = map[string]any{
			"protocol":      guestcontrol.Protocol,
			"transport":     "vsock",
			"port":          1234,
			"helperVersion": "v1",
		}
		seedNativeCacheEntry(t, stateRoot, rootfsImage, rootfsDoc, true, true)

		fullEntered := make(chan struct{})
		releaseFull := make(chan struct{})
		fullSock, _, _ := startSnapshotHookFakeVMM(t, func(SnapshotCreateRequest) {
			close(fullEntered)
			<-releaseFull
		})
		fullSpec := seedConcurrentSandbox(t, stateRoot, fullImage, "sb-full-blocker", "snap-full-blocker", fullSock)

		// Prepare a RootfsOnly sandbox on the same VMMEngine.
		rfUID := "sb-rootfs-fast"
		rfDir := filepath.Join(stateRoot, sandboxStateDir, rfUID)
		require.NoError(t, os.MkdirAll(rfDir, 0o750))
		rfDisk := filepath.Join(rfDir, instanceRootfsName)
		require.NoError(t, os.WriteFile(rfDisk, []byte("rootfs-disk-payload"), 0o640))
		rfServer := newVMMFakeServer(t)
		rfServer.state = vmRunning
		rfID := testIdentity(rfUID)
		require.NoError(t, saveState(rfDir, &SandboxState{
			Config: fastletapi.RuntimeSandboxConfig{
				Identity: rfID,
				Desired:  fastletapi.SandboxDesiredSpec{Image: rootfsImage},
				Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "512Mi", PIDs: 256},
			},
			Phase:            PhaseRunning,
			PID:              4202,
			APIAddress:       rfServer.socket,
			BootKernelSHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		}))

		guest := &fakeRootfsGuest{epoch: "epoch-1", generation: 1}
		engine := NewVMMEngine(VMMEngineConfig{
			Config:             testVMMConfig(stateRoot),
			SnapshotFree:       func(string) int64 { return 20 << 30 },
			SpillFree:          func(string) int64 { return 20 << 30 },
			SpillTotal:         func(string) int64 { return 20 << 30 },
			MaxConcurrentDumps: 1, // Even with MaxConcurrentDumps=1, RootfsOnly must not wait on Full dumps.
			RootfsCaptureHooks: &rootfsCaptureHooks{
				qualifySource: func(context.Context, *SandboxState, artifacts.VMManifest, *Client) (string, error) {
					return "boot-1/4202/100", nil
				},
				openGuest: func(context.Context, *SandboxState, artifacts.VMManifest, *Client) (rootfsCaptureGuest, guestcontrol.Response, error) {
					return guest, guestcontrol.Response{
						Protocol:       guestcontrol.Protocol,
						Epoch:          guest.epoch,
						Generation:     guest.generation,
						HelperVersion:  "v1",
						ProtectedMount: "/",
						Filesystem:     rootfsFilesystem,
						MaxLeaseMillis: 30000,
					}, nil
				},
				buildLease: func(_ *SandboxState, client *Client, _ *os.File, _ captureRecord, journal *captureJournal) (rootfsCaptureLease, captureRecoveryTarget) {
					l := &fakeRootfsLease{client: client, journal: journal}
					return l, l
				},
				preFlush: func(context.Context, *os.File, bool, string, string) error { return nil },
				flush:    func(*os.File, bool) error { return nil },
				nativeID: func(*os.File) (uint64, uint64, error) { return 1, 1001, nil },
			},
		})

		fullDone := make(chan error, 1)
		go func() {
			_, err := engine.Capture(t.Context(), fullSpec)
			fullDone <- err
		}()
		select {
		case <-fullEntered:
		case <-time.After(3 * time.Second):
			t.Fatal("full dump never entered CreateSnapshot")
		}

		// Run RootfsOnly while the Full dump is still blocked inside CreateSnapshot.
		rfStaging := filepath.Join(stateRoot, snapshotStagingDir, "snap-rootfs-fast")
		rfSpec := directvm.CaptureSpec{
			VM:           directvm.VMRef{Identity: rfID, Dir: rfDir, ControlEndpoint: rfServer.socket},
			SnapshotID:   "snap-rootfs-fast",
			Mode:         fastletapi.SnapshotModeRootfsOnly,
			Kind:         fastletapi.SnapshotKindTemplate,
			TemplateName: "tmpl-rootfs",
			Disk:         directvm.DiskAttachment{Ref: directvm.DiskRef{Identity: rfID, Path: rfDisk, Provider: ArtifactProviderNative}, Path: rfDisk},
			StagingDir:   rfStaging,
			CutRootFS: func(_ context.Context, dir string) (directvm.ArtifactRef, error) {
				dst := filepath.Join(dir, publishedRootfsName)
				require.NoError(t, os.WriteFile(dst, []byte("cut-rootfs"), 0o640))
				return directvm.ArtifactRef{Ref: dst, Provider: ArtifactProviderNative, Mode: fastletapi.SnapshotModeRootfsOnly}, nil
			},
		}

		rfDone := make(chan error, 1)
		go func() {
			_, err := engine.Capture(t.Context(), rfSpec)
			rfDone <- err
		}()

		select {
		case err := <-rfDone:
			require.NoError(t, err)
		case <-time.After(3 * time.Second):
			close(releaseFull)
			t.Fatal("RootfsOnly capture was blocked by an active Full dump")
		}

		close(releaseFull)
		require.NoError(t, <-fullDone)
	})
}

func TestVMMEngineFallbackRechecksStateRootBeforePause(t *testing.T) {
	origDistinct := distinctFilesystems
	distinctFilesystems = func(a, b string) bool { return a != "" && b != "" && a != b }
	defer func() { distinctFilesystems = origDistinct }()

	stateRoot := t.TempDir()
	spillRoot := t.TempDir()
	t.Setenv(snapshotSpillDirEnv, spillRoot)
	ociRoot := ociRootForPod(stateRoot, "pod-fallback")

	uid := "sb-oci-fallback"
	dir := filepath.Join(stateRoot, sandboxStateDir, uid)
	require.NoError(t, os.MkdirAll(dir, 0o750))
	device := filepath.Join(dir, rootfsDeviceName)
	require.NoError(t, os.WriteFile(device, []byte("dev"), 0o640))

	// Seed OCI sandbox upper files so dumpFootprintForCapture takes the OCI Full branch.
	upperDir := filepath.Join(ociRoot, "sandboxes", uid, "upper")
	require.NoError(t, os.MkdirAll(upperDir, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(upperDir, "writable_data"), nil, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(upperDir, "writable_index"), nil, 0o600))

	sock, pauseCalls, _ := startSnapshotHookFakeVMM(t, nil)
	id := testIdentity(uid)
	const memBytes = int64(512 << 20)
	require.NoError(t, saveState(dir, &SandboxState{
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: id,
			Desired:  fastletapi.SandboxDesiredSpec{Image: "oci://registry.example/ns/app:v1"},
			Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "512Mi", PIDs: 256},
		},
		Phase:      PhaseRunning,
		PID:        6001,
		APIAddress: sock,
	}))

	// Total /spill capacity can fit the dump (so precheck optimistically sizes
	// StateRoot for spillDirect: 2*RAM + 512Mi = 1536 MiB), while live free
	// /spill stays 0 through SpillBudgetWait, forcing fallback to StateRoot
	// (needs 3*RAM + 512Mi = 2048 MiB) which must be rejected before Pause.
	engine := NewVMMEngine(VMMEngineConfig{
		Config:               testVMMConfig(stateRoot),
		PodUID:               "pod-fallback",
		OCIRoot:              ociRoot,
		SnapshotFree:         func(string) int64 { return 2*memBytes + (512 << 20) + (16 << 20) },
		SnapshotCapacityWait: 10 * time.Millisecond,
		SpillFree:            func(string) int64 { return 0 },
		SpillTotal:           func(string) int64 { return 10 << 30 },
		SpillBudgetWait:      15 * time.Millisecond,
	})

	spec := directvm.CaptureSpec{
		VM:           directvm.VMRef{Identity: id, Dir: dir, ControlEndpoint: sock},
		SnapshotID:   "snap-oci-fallback",
		Mode:         fastletapi.SnapshotModeFull,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "tmpl-oci",
		Disk:         directvm.DiskAttachment{Ref: directvm.DiskRef{Identity: id, Path: device, Provider: ArtifactProviderOCI}, Path: device},
		StagingDir:   filepath.Join(stateRoot, snapshotStagingDir, "snap-oci-fallback"),
	}

	_, err := engine.Capture(t.Context(), spec)
	require.Error(t, err)
	assert.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
	assert.Equal(t, int32(0), pauseCalls.Load(), "fallback StateRoot shortage must reject before pausing the VM")
}

func TestVMMEngineTransientSpillSaturationWaitsInsteadOfEarlyStateRootReject(t *testing.T) {
	origDistinct := distinctFilesystems
	distinctFilesystems = func(a, b string) bool { return a != "" && b != "" && a != b }
	defer func() { distinctFilesystems = origDistinct }()

	stateRoot := t.TempDir()
	spillRoot := t.TempDir()
	t.Setenv(snapshotSpillDirEnv, spillRoot)
	ociRoot := ociRootForPod(stateRoot, "pod-wait-spill")

	uid := "sb-oci-wait-spill"
	dir := filepath.Join(stateRoot, sandboxStateDir, uid)
	require.NoError(t, os.MkdirAll(dir, 0o750))
	device := filepath.Join(dir, rootfsDeviceName)
	require.NoError(t, os.WriteFile(device, []byte("dev"), 0o640))

	// Seed full OCI sandbox files so Capture succeeds end-to-end once /spill clears.
	home := filepath.Join(ociRoot, "sandboxes", uid)
	upperDir := filepath.Join(home, "upper")
	mntDir := filepath.Join(home, "mnt")
	require.NoError(t, os.MkdirAll(upperDir, 0o750))
	require.NoError(t, os.MkdirAll(mntDir, 0o750))
	upperData := filepath.Join(upperDir, "writable_data")
	upperIndex := filepath.Join(upperDir, "writable_index")
	require.NoError(t, os.WriteFile(upperData, []byte("upper-data"), 0o600))
	require.NoError(t, os.WriteFile(upperIndex, []byte("upper-index"), 0o600))
	obdRaw, err := json.Marshal(map[string]any{
		"repoBlobUrl": "https://r.example/v2/templates/base/blobs",
		"lowers":      []map[string]any{{"digest": "sha256:" + strings.Repeat("1", 64), "size": 4096}},
		"upper":       map[string]string{"data": upperData, "index": upperIndex},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(home, "rootfs.config.v1.json"), obdRaw, 0o600))
	ociStateRaw, err := json.Marshal(map[string]any{
		"format_version":     2,
		"sandbox_id":         uid,
		"phase":              "running",
		"rootfs_ref":         "r.example/templates/base:v1",
		"rootfs_base_layers": 1,
		"rootfs_device": map[string]any{
			"config":   filepath.Join(home, "rootfs.config.v1.json"),
			"dev_id":   42,
			"dev_path": device,
		},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(home, "state.json"), ociStateRaw, 0o600))
	manifestRaw, err := json.Marshal(testBootManifestDoc(t, false, nil))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(mntDir, snapshotManifestName), manifestRaw, 0o600))

	sock, _, resumedCalls := startSnapshotHookFakeVMM(t, nil)
	id := testIdentity(uid)
	const memBytes = int64(512 << 20)
	require.NoError(t, saveState(dir, &SandboxState{
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: id,
			Desired:  fastletapi.SandboxDesiredSpec{Image: "oci://registry.example/ns/app:v1"},
			Limits:   fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "512Mi", PIDs: 256},
		},
		Phase:            PhaseRunning,
		PID:              6002,
		APIAddress:       sock,
		BootKernelSHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	}))

	// StateRoot fits spillDirect (2*RAM + 512Mi) but NOT StateRoot-only fallback (3*RAM + 512Mi).
	// /spill total is 1 GiB (fits one 512Mi dump needing 640 MiB), initially saturated by
	// another in-flight reservation that releases after 40ms.
	const spillTotal = int64(1 << 30)
	engine := NewVMMEngine(VMMEngineConfig{
		Config:               testVMMConfig(stateRoot),
		PodUID:               "pod-wait-spill",
		OCIRoot:              ociRoot,
		UpperCopyPolicy:      &upperCopyPolicy{},
		SnapshotFree:         func(string) int64 { return 2*memBytes + (512 << 20) + (32 << 20) },
		SnapshotCapacityWait: 15 * time.Millisecond,
		SpillFree:            func(string) int64 { return spillTotal },
		SpillTotal:           func(string) int64 { return spillTotal },
		MaxConcurrentDumps:   4,
		SpillBudgetWait:      2 * time.Second,
	})

	holder, err := engine.spillBudget.acquire(t.Context(), true, spillRoot, spillNeedBytes(memBytes))
	require.NoError(t, err)
	require.True(t, holder.spilled)
	go func() {
		time.Sleep(40 * time.Millisecond)
		holder.reservation.Release()
	}()

	spec := directvm.CaptureSpec{
		VM:           directvm.VMRef{Identity: id, Dir: dir, ControlEndpoint: sock},
		SnapshotID:   "snap-oci-wait-spill",
		Mode:         fastletapi.SnapshotModeFull,
		Kind:         fastletapi.SnapshotKindTemplate,
		TemplateName: "tmpl-oci",
		Disk:         directvm.DiskAttachment{Ref: directvm.DiskRef{Identity: id, Path: device, Provider: ArtifactProviderOCI}, Path: device},
		StagingDir:   filepath.Join(stateRoot, snapshotStagingDir, "snap-oci-wait-spill"),
	}

	artifact, err := engine.Capture(t.Context(), spec)
	require.NoError(t, err, "transient /spill saturation must wait for spill budget instead of failing early on StateRoot-only footprint")
	assert.Equal(t, int32(1), resumedCalls.Load())
	require.NotNil(t, artifact.StateFiles)
	assert.True(t, isPathWithinDir(artifact.StateFiles.MemoryPath, spillRoot), "capture should spillDirect after waiting, got %s", artifact.StateFiles.MemoryPath)
}

func TestArtifactStoreNotifiesSpillFreed(t *testing.T) {
	spillRoot := t.TempDir()
	t.Setenv(snapshotSpillDirEnv, spillRoot)

	var freedCount atomic.Int32
	store := NewArtifactStore(ArtifactStoreConfig{
		Config:       testVMMConfig(t.TempDir()),
		OnSpillFreed: func() { freedCount.Add(1) },
	})

	// 1. DeleteSnapshotStaging removes the snapshot's spill directory and fires OnSpillFreed.
	snapID := "snap-notify-1"
	dir1 := filepath.Join(spillRoot, snapID)
	require.NoError(t, os.MkdirAll(dir1, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(dir1, jailedDumpMemoryName), []byte("mem"), 0o600))

	require.NoError(t, store.DeleteSnapshotStaging(t.Context(), snapID))
	assert.NoDirExists(t, dir1)
	assert.Equal(t, int32(1), freedCount.Load())

	// 2. Direct spill cleanup on OCI provider fires OnSpillFreed.
	dir2 := filepath.Join(spillRoot, "snap-notify-2")
	require.NoError(t, os.MkdirAll(dir2, 0o750))
	statePath := filepath.Join(dir2, jailedDumpVMStateName)
	require.NoError(t, os.WriteFile(statePath, []byte("state"), 0o600))

	store.oci.cleanupDirectSpillDir(&directvm.VMStateFiles{StatePath: statePath})
	assert.NoDirExists(t, dir2)
	assert.Equal(t, int32(2), freedCount.Load())
}

func TestCollectSnapshotManifestEntriesOCIAllocatedSizeBytes(t *testing.T) {
	stateRoot := t.TempDir()
	ociRoot := ociRootForPod(stateRoot, "pod-oci-size")
	uid := "sb-oci-size"
	sandboxDir := filepath.Join(stateRoot, sandboxStateDir, uid)
	require.NoError(t, os.MkdirAll(sandboxDir, 0o750))

	home := filepath.Join(ociRoot, "sandboxes", uid)
	mntDir := filepath.Join(home, "mnt")
	require.NoError(t, os.MkdirAll(mntDir, 0o750))
	manifestDoc := testBootManifestDoc(t, false, nil)
	manifestRaw, err := json.Marshal(manifestDoc)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(mntDir, snapshotManifestName), manifestRaw, 0o600))

	require.NoError(t, saveState(sandboxDir, &SandboxState{
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: testIdentity(uid),
			Desired:  fastletapi.SandboxDesiredSpec{Image: "oci://r.example/templates/base:v1"},
			Limits:   fastletapi.SandboxRuntimeLimits{CPU: "4", Memory: "8Gi", PIDs: 256},
		},
		Phase:            PhaseRunning,
		BootKernelSHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	}))

	staging := t.TempDir()
	spillDir := t.TempDir()

	// Write a 60 GiB logical rootfs upper metadata with small allocated upper files.
	const virtualDiskBytes = int64(60) << 30
	upperMeta, err := json.Marshal(ocitemplate.RootfsUpper{
		Repository:       "r.example/templates/base",
		VirtualSizeBytes: virtualDiskBytes,
		Lowers: []oci.Descriptor{{
			MediaType: ocitemplate.OverlayBDLayerMediaType,
			Digest:    digest.Digest("sha256:" + strings.Repeat("1", 64)),
			Size:      4096,
		}},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(staging, ocitemplate.RootfsUpperName), upperMeta, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(staging, ocitemplate.UpperDataName), make([]byte, 32<<10), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(staging, ocitemplate.UpperIndexName), make([]byte, 8<<10), 0o600))
	vaultPayload := []byte(`{"vault":"secret-ref"}`)
	require.NoError(t, os.WriteFile(filepath.Join(staging, vaultBundleName), vaultPayload, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(staging, ocitemplate.SnapfilesParentName), []byte(`{"repository":"r.example/templates/base"}`), 0o600))

	// Write vmstate and a sparse 8 GiB memory.snap with only 64 KiB allocated.
	vmstatePath := filepath.Join(spillDir, jailedDumpVMStateName)
	memoryPath := filepath.Join(spillDir, jailedDumpMemoryName)
	require.NoError(t, os.WriteFile(vmstatePath, make([]byte, 16<<10), 0o600))
	memFile, err := os.Create(memoryPath)
	require.NoError(t, err)
	const logicalMemBytes = int64(8) << 30
	_, err = memFile.WriteAt(make([]byte, 64<<10), 0)
	require.NoError(t, err)
	require.NoError(t, memFile.Truncate(logicalMemBytes))
	require.NoError(t, memFile.Close())

	_, allocVMState, err := artifacts.AllocatedFileBytes(vmstatePath)
	require.NoError(t, err)
	logicalMem, allocMem, err := artifacts.AllocatedFileBytes(memoryPath)
	require.NoError(t, err)
	require.Equal(t, logicalMemBytes, logicalMem)
	require.Less(t, allocMem, int64(4<<20), "test filesystem must allocate sparse holes")
	_, allocUpperData, err := artifacts.AllocatedFileBytes(filepath.Join(staging, ocitemplate.UpperDataName))
	require.NoError(t, err)
	_, allocUpperIndex, err := artifacts.AllocatedFileBytes(filepath.Join(staging, ocitemplate.UpperIndexName))
	require.NoError(t, err)
	wantSize := allocVMState + allocMem + allocUpperData + allocUpperIndex + int64(len(vaultPayload))

	entries, err := collectSnapshotManifestEntries(staging, vmstatePath, memoryPath, true)
	require.NoError(t, err)
	assert.Equal(t, virtualDiskBytes, entries.RootfsSize, "RootfsSize must preserve virtual disk size for machine.rootfsSizeMiB")
	assert.Equal(t, wantSize, entries.SizeBytes, "OCI SizeBytes must sum allocated bytes rather than virtual disk + logical sparse RAM")
	require.NotNil(t, entries.MemorySnapshot)
	assert.Equal(t, artifacts.MemorySnapshotTypeDiff, entries.MemorySnapshot.Type)
	assert.Equal(t, logicalMemBytes, entries.MemorySnapshot.LogicalBytes)
	assert.Equal(t, allocMem, entries.MemorySnapshot.AllocatedBytes)

	assembledSize, err := assembleSnapshotManifestWithFiles(stateRoot, ociRoot, staging, sandboxDir, fastletapi.SnapshotKindCheckpoint, vmstatePath, memoryPath)
	require.NoError(t, err)
	assert.Equal(t, wantSize, assembledSize)

	rawManifest, err := os.ReadFile(filepath.Join(staging, snapshotManifestName))
	require.NoError(t, err)
	decoded, err := artifacts.DecodeVMManifest(rawManifest)
	require.NoError(t, err)
	assert.Equal(t, int64(60<<10), decoded.Machine.RootfsSizeMiB, "machine.rootfsSizeMiB must remain 60 GiB in MiB")

	// Non-ENOENT stat errors (e.g. ELOOP symlink loop) on upper files must fail rather than silently count as 0.
	loopPath := filepath.Join(staging, ocitemplate.UpperDataName)
	require.NoError(t, os.Remove(loopPath))
	require.NoError(t, os.Symlink(loopPath, loopPath))
	_, err = collectSnapshotManifestEntries(staging, vmstatePath, memoryPath, true)
	require.Error(t, err)
	assert.ErrorContains(t, err, ocitemplate.UpperDataName)
}

func TestDiffSpillNeedBytesUnit(t *testing.T) {
	const GiB = int64(1 << 30)
	const MiB = int64(1 << 20)

	full8GiB := spillNeedBytes(8 * GiB)
	assert.Equal(t, full8GiB, diffSpillNeedBytes(8*GiB, 0), "unobserved live memory falls back to full limit")
	assert.Equal(t, full8GiB, diffSpillNeedBytes(8*GiB, -1), "negative live memory falls back to full limit")
	assert.Equal(t, full8GiB, diffSpillNeedBytes(8*GiB, 8*GiB+32*MiB), "live memory above limit is capped at full limit")
	assert.Equal(t, spillNeedBytes(200*MiB), diffSpillNeedBytes(8*GiB, 200*MiB))
	assert.Less(t, diffSpillNeedBytes(8*GiB, 200*MiB), GiB)

	assert.True(t, isSpillENOSPCError(syscall.ENOSPC))
	assert.True(t, isSpillENOSPCError(&APIError{
		Method:     http.MethodPut,
		Path:       "/snapshot/create",
		StatusCode: http.StatusBadRequest,
		Body:       `{"fault_message":"Cannot create snapshot: No space left on device (os error 28)"}`,
	}))
	assert.True(t, isSpillENOSPCError(errors.New("write failed: ENOSPC")))
	assert.False(t, isSpillENOSPCError(errors.New("connection refused")))

	cgDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(cgDir, "memory.current"), []byte("134217728\n"), 0o600))
	cur, err := readCgroupMemoryCurrentBytes(cgDir)
	require.NoError(t, err)
	assert.Equal(t, int64(128*MiB), cur)
	_, err = readCgroupMemoryCurrentBytes(filepath.Join(cgDir, "missing"))
	require.Error(t, err)
}

func seedOCIDiffSpillSandbox(
	t *testing.T,
	stateRoot, ociRoot, uid, snapID, socket, memoryLimit, cgroupPath string,
) directvm.CaptureSpec {
	t.Helper()
	dir := filepath.Join(stateRoot, sandboxStateDir, uid)
	require.NoError(t, os.MkdirAll(dir, 0o750))
	device := filepath.Join(dir, rootfsDeviceName)
	require.NoError(t, os.WriteFile(device, []byte("dev"), 0o640))

	home := filepath.Join(ociRoot, "sandboxes", uid)
	upperDir := filepath.Join(home, "upper")
	mntDir := filepath.Join(home, "mnt")
	require.NoError(t, os.MkdirAll(upperDir, 0o750))
	require.NoError(t, os.MkdirAll(mntDir, 0o750))
	upperData := filepath.Join(upperDir, "writable_data")
	upperIndex := filepath.Join(upperDir, "writable_index")
	require.NoError(t, os.WriteFile(upperData, make([]byte, 16<<10), 0o600))
	require.NoError(t, os.WriteFile(upperIndex, make([]byte, 4<<10), 0o600))

	obdRaw, err := json.Marshal(map[string]any{
		"repoBlobUrl": "https://r.example/v2/templates/base/blobs",
		"lowers":      []map[string]any{{"digest": "sha256:" + strings.Repeat("1", 64), "size": 4096}},
		"upper":       map[string]string{"data": upperData, "index": upperIndex},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(home, "rootfs.config.v1.json"), obdRaw, 0o600))
	ociStateRaw, err := json.Marshal(map[string]any{
		"format_version":        2,
		"sandbox_id":            uid,
		"phase":                 "running",
		"rootfs_ref":            "r.example/templates/base:v1",
		"rootfs_base_layers":    1,
		"shared_snapfiles":      "shared-base",
		"snapfiles_base_layers": 1,
		"snapfiles_vsize_bytes": int64(8 << 30),
		"rootfs_device": map[string]any{
			"config":   filepath.Join(home, "rootfs.config.v1.json"),
			"dev_id":   42,
			"dev_path": device,
		},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(home, "state.json"), ociStateRaw, 0o600))
	sharedSnapDir := filepath.Join(ociRoot, "sandboxes", ".snapfiles", "shared-base")
	require.NoError(t, os.MkdirAll(sharedSnapDir, 0o750))
	snapConfigRaw, err := json.Marshal(map[string]any{
		"repoBlobUrl": "https://r.example/v2/templates/base/blobs",
		"lowers":      []map[string]any{{"digest": "sha256:" + strings.Repeat("2", 64), "size": 4096}},
	})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(sharedSnapDir, "snapfiles.config.v1.json"), snapConfigRaw, 0o600))

	manifestDoc := testBootManifestDoc(t, false, nil)
	manifestDoc["machine"].(map[string]any)["rootfsSizeMiB"] = 61440
	manifestRaw, err := json.Marshal(manifestDoc)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(mntDir, snapshotManifestName), manifestRaw, 0o600))

	id := testIdentity(uid)
	state := &SandboxState{
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: id,
			Desired:  fastletapi.SandboxDesiredSpec{Image: "oci://r.example/templates/base:v1"},
			Limits:   fastletapi.SandboxRuntimeLimits{CPU: "4", Memory: memoryLimit, PIDs: 256},
		},
		Phase:             PhaseRunning,
		DirtyPagesTracked: true,
		PID:               0,
		APIAddress:        socket,
		BootKernelSHA256:  "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	}
	if cgroupPath != "" {
		state.Direct = &directInstanceEnvelope{CgroupPath: cgroupPath}
	}
	require.NoError(t, saveState(dir, state))

	return directvm.CaptureSpec{
		VM:         directvm.VMRef{Identity: id, Dir: dir, ControlEndpoint: socket},
		SnapshotID: snapID,
		Mode:       fastletapi.SnapshotModeFull,
		Kind:       fastletapi.SnapshotKindCheckpoint,
		Disk:       directvm.DiskAttachment{Ref: directvm.DiskRef{Identity: id, Path: device, Provider: ArtifactProviderOCI}, Path: device},
		StagingDir: filepath.Join(stateRoot, snapshotStagingDir, snapID),
	}
}

func TestVMMEngineDiffSpillBudgetReservation(t *testing.T) {
	const GiB = int64(1 << 30)
	const MiB = int64(1 << 20)

	origDistinct := distinctFilesystems
	distinctFilesystems = func(a, b string) bool { return a != "" && b != "" && a != b }
	defer func() { distinctFilesystems = origDistinct }()

	t.Run("diff_memory_uses_live_rss_on_small_spill_tmpfs_and_allows_concurrency", func(t *testing.T) {
		prevProbe := probeSparseHoleDir
		probeSparseHoleDir = func(string) bool { return true }
		defer func() { probeSparseHoleDir = prevProbe }()

		stateRoot := t.TempDir()
		spillRoot := t.TempDir()
		t.Setenv(snapshotSpillDirEnv, spillRoot)
		ociRoot := ociRootForPod(stateRoot, "pod-diff-spill")

		const count = 4
		entered := make(chan struct{}, count)
		release := make(chan struct{})
		specs := make([]directvm.CaptureSpec, count)
		snapTypes := make([]string, count)
		memPaths := make([]string, count)

		for i := range count {
			idx := i
			sock, _, _ := startSnapshotHookFakeVMM(t, func(req SnapshotCreateRequest) {
				snapTypes[idx] = req.SnapshotType
				memPaths[idx] = req.MemFilePath
				entered <- struct{}{}
				<-release
			})
			uid := "sb-diff-conc-" + string(rune('a'+i))
			snapID := "snap-diff-conc-" + string(rune('a'+i))
			specs[i] = seedOCIDiffSpillSandbox(t, stateRoot, ociRoot, uid, snapID, sock, "8Gi", "")
		}

		// 8 GiB /spill cannot even fit ONE full 8 GiB reservation (9.06 GiB),
		// but with 150 MiB live RSS (~233 MiB per diff reservation), all 4
		// concurrent 8 GiB diff dumps fit comfortably on /spill at once.
		engine := NewVMMEngine(VMMEngineConfig{
			Config:              testVMMConfig(stateRoot),
			PodUID:              "pod-diff-spill",
			OCIRoot:             ociRoot,
			UpperCopyPolicy:     &upperCopyPolicy{},
			SnapshotFree:        func(string) int64 { return 64 * GiB },
			SpillFree:           func(string) int64 { return 8 * GiB },
			SpillTotal:          func(string) int64 { return 8 * GiB },
			ReadLiveMemoryBytes: func(string, int) (int64, error) { return 150 * MiB, nil },
			MaxConcurrentDumps:  count,
			SpillBudgetWait:     5 * time.Second,
		})

		var wg sync.WaitGroup
		artifactsOut := make([]directvm.BootArtifact, count)
		errs := make([]error, count)
		for i := range count {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				artifactsOut[idx], errs[idx] = engine.Capture(t.Context(), specs[idx])
			}(i)
		}

		for range count {
			select {
			case <-entered:
			case <-time.After(3 * time.Second):
				close(release)
				t.Fatal("all 4 concurrent 8 GiB Diff dumps should enter CreateSnapshot simultaneously on 8 GiB /spill")
			}
		}
		_, inflightBytes := testBudgetEffectiveFree(engine.spillBudget, spillRoot)
		assert.LessOrEqual(t, inflightBytes, int64(count)*diffSpillNeedBytes(8*GiB, 150*MiB))
		assert.Less(t, inflightBytes, 2*GiB, "4 concurrent 8 GiB Diff dumps must not reserve 36 GiB")

		close(release)
		wg.Wait()

		for i := range count {
			require.NoError(t, errs[i])
			assert.Equal(t, "Diff", snapTypes[i])
			assert.True(t, isPathWithinDir(memPaths[i], spillRoot), "dump %d must land on /spill, got %s", i, memPaths[i])
			assert.Less(t, artifactsOut[i].SizeBytes, int64(1*MiB), "OCI Full Diff SizeBytes must not include 60 GiB virtual disk")
		}
	})

	t.Run("diff_memory_falls_back_to_cgroup_memory_current", func(t *testing.T) {
		prevProbe := probeSparseHoleDir
		probeSparseHoleDir = func(string) bool { return true }
		defer func() { probeSparseHoleDir = prevProbe }()

		stateRoot := t.TempDir()
		spillRoot := t.TempDir()
		t.Setenv(snapshotSpillDirEnv, spillRoot)
		ociRoot := ociRootForPod(stateRoot, "pod-diff-cg")

		cgDir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(cgDir, "memory.current"), []byte("134217728\n"), 0o600))

		var gotType, gotMemPath string
		sock, _, _ := startSnapshotHookFakeVMM(t, func(req SnapshotCreateRequest) {
			gotType = req.SnapshotType
			gotMemPath = req.MemFilePath
		})
		spec := seedOCIDiffSpillSandbox(t, stateRoot, ociRoot, "sb-diff-cg", "snap-diff-cg", sock, "8Gi", cgDir)

		engine := NewVMMEngine(VMMEngineConfig{
			Config:          testVMMConfig(stateRoot),
			PodUID:          "pod-diff-cg",
			OCIRoot:         ociRoot,
			UpperCopyPolicy: &upperCopyPolicy{},
			SnapshotFree:    func(string) int64 { return 64 * GiB },
			SpillFree:       func(string) int64 { return 8 * GiB },
			SpillTotal:      func(string) int64 { return 8 * GiB },
			SpillBudgetWait: time.Second,
		})

		_, err := engine.Capture(t.Context(), spec)
		require.NoError(t, err)
		assert.Equal(t, "Diff", gotType)
		assert.True(t, isPathWithinDir(gotMemPath, spillRoot))
	})

	t.Run("diff_fallback_to_full_releases_tightened_spill_and_uses_stateroot", func(t *testing.T) {
		stateRoot := t.TempDir()
		spillRoot := t.TempDir()
		t.Setenv(snapshotSpillDirEnv, spillRoot)
		ociRoot := ociRootForPod(stateRoot, "pod-diff-degrade")

		var gotType, gotMemPath string
		sock, _, _ := startSnapshotHookFakeVMM(t, func(req SnapshotCreateRequest) {
			gotType = req.SnapshotType
			gotMemPath = req.MemFilePath
		})
		spec := seedOCIDiffSpillSandbox(t, stateRoot, ociRoot, "sb-diff-degrade", "snap-diff-degrade", sock, "8Gi", "")

		// /spill is 8 GiB: fits tightened Diff (~233 MiB), cannot fit Full (9.06 GiB).
		engine := NewVMMEngine(VMMEngineConfig{
			Config:              testVMMConfig(stateRoot),
			PodUID:              "pod-diff-degrade",
			OCIRoot:             ociRoot,
			UpperCopyPolicy:     &upperCopyPolicy{},
			SnapshotFree:        func(string) int64 { return 64 * GiB },
			SpillFree:           func(string) int64 { return 8 * GiB },
			SpillTotal:          func(string) int64 { return 8 * GiB },
			ReadLiveMemoryBytes: func(string, int) (int64, error) { return 150 * MiB, nil },
			SpillBudgetWait:     time.Second,
		})

		// Pass sparse probe on staging and spillRoot, then fail ONLY on the exact
		// per-snapshot spillDir inside resolveDiffSnapshotParentFor so the initial
		// tightened Diff reservation is acquired first and reacquireFullDumpSlotAfterDiffFallback
		// must release it and fall back to StateRoot.
		targetSpillDir := filepath.Clean(filepath.Join(spillRoot, "snap-diff-degrade"))
		var probeHitTarget bool
		var inflightAtDegrade int64
		prevProbe := probeSparseHoleDir
		probeSparseHoleDir = func(dir string) bool {
			if filepath.Clean(dir) == targetSpillDir {
				probeHitTarget = true
				_, inflightAtDegrade = testBudgetEffectiveFree(engine.spillBudget, spillRoot)
				return false
			}
			return true
		}
		defer func() { probeSparseHoleDir = prevProbe }()

		artifact, err := engine.Capture(t.Context(), spec)
		require.NoError(t, err)
		require.True(t, probeHitTarget, "probe must reach the per-snapshot spillDir after acquiring a tightened Diff slot")
		assert.Equal(t, diffSpillNeedBytes(8*GiB, 150*MiB), inflightAtDegrade, "tightened Diff spill reservation must be held before degradation")
		assert.Equal(t, "Full", gotType)
		assert.True(t, isPathWithinDir(gotMemPath, spec.StagingDir), "degraded Full dump must fall back to StateRoot staging, got %s", gotMemPath)
		assert.NoDirExists(t, targetSpillDir)
		assert.NoFileExists(t, filepath.Join(spec.StagingDir, ocitemplate.SnapfilesParentName))
		require.NotNil(t, artifact.StateFiles)
		assert.True(t, isPathWithinDir(artifact.StateFiles.MemoryPath, spec.StagingDir))
		_, inflightBytes := testBudgetEffectiveFree(engine.spillBudget, spillRoot)
		assert.Zero(t, inflightBytes)
	})

	t.Run("diff_memory_reads_runtime_cgroups_and_preserves_pre_optimize_rss_floor", func(t *testing.T) {
		prevProbe := probeSparseHoleDir
		probeSparseHoleDir = func(string) bool { return true }
		defer func() { probeSparseHoleDir = prevProbe }()

		stateRoot := t.TempDir()
		spillRoot := t.TempDir()
		t.Setenv(snapshotSpillDirEnv, spillRoot)
		ociRoot := ociRootForPod(stateRoot, "pod-diff-opt")

		// 1. Verify RuntimeCgroups branch of readLiveSandboxMemoryBytes and ReadLiveMemoryBytes error fallback.
		cgID := testIdentity("sb-cg-mgr")
		cgMgr, leaf := interruptedStartCgroup(t, cgID)
		require.NoError(t, os.WriteFile(filepath.Join(leaf, "memory.current"), []byte("268435456\n"), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(leaf, "memory.stat"), []byte("anon 134217728\nfile_mapped 67108864\n"), 0o600))

		cgEngine := NewVMMEngine(VMMEngineConfig{
			Config:         testVMMConfig(stateRoot),
			RuntimeCgroups: cgMgr,
		})
		gotLive, ok := cgEngine.readLiveSandboxMemoryBytes(cgID.SandboxUID, nil, 0)
		require.True(t, ok)
		assert.Equal(t, int64(256*MiB), gotLive)

		errHookEngine := NewVMMEngine(VMMEngineConfig{
			Config:              testVMMConfig(stateRoot),
			RuntimeCgroups:      cgMgr,
			ReadLiveMemoryBytes: func(string, int) (int64, error) { return 0, errors.New("statm unavailable") },
		})
		_, ok = errHookEngine.readLiveSandboxMemoryBytes(cgID.SandboxUID, nil, 0)
		assert.False(t, ok, "explicit ReadLiveMemoryBytes error must degrade cleanly")

		// 2. Verify optimize=true retains pre-FPR rssBefore as the lower bound for /spill reservation.
		var observedInflight int64
		var engine *VMMEngine
		sock := startFakeFirecracker(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.Method + " " + r.URL.Path {
			case "GET /version":
				_ = json.NewEncoder(w).Encode(map[string]string{"firecracker_version": managedRootfsCaptureVersion})
			case "GET /":
				_ = json.NewEncoder(w).Encode(map[string]string{"state": vmRunning})
			case "GET /balloon":
				_ = json.NewEncoder(w).Encode(BalloonConfigResponse{FreePageReporting: true})
			case "PATCH /vm":
				w.WriteHeader(http.StatusNoContent)
			case "PUT /snapshot/create":
				var req SnapshotCreateRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				_, observedInflight = testBudgetEffectiveFree(engine.spillBudget, spillRoot)
				_ = os.WriteFile(req.SnapshotPath, []byte("vmstate-opt"), 0o600)
				_ = os.WriteFile(req.MemFilePath, []byte("memory-opt"), 0o600)
				w.WriteHeader(http.StatusNoContent)
			default:
				http.NotFound(w, r)
			}
		})

		spec := seedOCIDiffSpillSandbox(t, stateRoot, ociRoot, "sb-diff-opt", "snap-diff-opt", sock, "8Gi", "")
		spec.Optimize = true
		optState, err := loadState(spec.VM.Dir)
		require.NoError(t, err)
		optState.PID = 4242
		require.NoError(t, saveState(spec.VM.Dir, optState))

		// Pre-FPR RSS is 2 GiB (optimize skipped after reading rssBefore because guest is unavailable),
		// while post-optimize live RSS hook reports 150 MiB. Reservation must honor max(2 GiB, 150 MiB).
		engine = NewVMMEngine(VMMEngineConfig{
			Config:              testVMMConfig(stateRoot),
			PodUID:              "pod-diff-opt",
			OCIRoot:             ociRoot,
			UpperCopyPolicy:     &upperCopyPolicy{},
			SnapshotFree:        func(string) int64 { return 64 * GiB },
			SpillFree:           func(string) int64 { return 8 * GiB },
			SpillTotal:          func(string) int64 { return 8 * GiB },
			ReadLiveMemoryBytes: func(string, int) (int64, error) { return 150 * MiB, nil },
			PauseOptimizeHooks: &pauseOptimizeHooks{
				readVMMRSS: func(int) (uint64, error) { return uint64(2 * GiB), nil },
				loadManifest: func(string, string, *SandboxState) (artifacts.VMManifest, bool, error) {
					return artifacts.VMManifest{}, false, nil
				},
			},
			SpillBudgetWait: time.Second,
		})

		_, err = engine.Capture(t.Context(), spec)
		require.NoError(t, err)
		assert.Equal(t, diffSpillNeedBytes(8*GiB, 2*GiB), observedInflight,
			"optimize=true must reserve using max(rssBefore, post-FPR liveBytes)")
	})

	t.Run("spill_enospc_during_diff_dump_retries_full_on_stateroot", func(t *testing.T) {
		prevProbe := probeSparseHoleDir
		probeSparseHoleDir = func(string) bool { return true }
		defer func() { probeSparseHoleDir = prevProbe }()

		stateRoot := t.TempDir()
		spillRoot := t.TempDir()
		t.Setenv(snapshotSpillDirEnv, spillRoot)
		ociRoot := ociRootForPod(stateRoot, "pod-enospc")

		var calls []SnapshotCreateRequest
		var resumedCalls atomic.Int32
		socket := startFakeFirecracker(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.Method + " " + r.URL.Path {
			case "GET /version":
				_ = json.NewEncoder(w).Encode(map[string]string{"firecracker_version": managedRootfsCaptureVersion})
			case "GET /":
				_ = json.NewEncoder(w).Encode(map[string]string{"state": vmRunning})
			case "PATCH /vm":
				var req map[string]string
				_ = json.NewDecoder(r.Body).Decode(&req)
				if req["state"] == "Resumed" {
					resumedCalls.Add(1)
				}
				w.WriteHeader(http.StatusNoContent)
			case "PUT /snapshot/create":
				var req SnapshotCreateRequest
				_ = json.NewDecoder(r.Body).Decode(&req)
				calls = append(calls, req)
				if len(calls) == 1 {
					// Simulate partial file written before tmpfs ENOSPC.
					_ = os.WriteFile(req.MemFilePath, []byte("partial"), 0o600)
					w.WriteHeader(http.StatusBadRequest)
					_, _ = w.Write([]byte(`{"fault_message":"Cannot create snapshot: No space left on device (os error 28)"}`))
					return
				}
				_ = os.WriteFile(req.SnapshotPath, []byte("vmstate-full"), 0o600)
				_ = os.WriteFile(req.MemFilePath, []byte("memory-full"), 0o600)
				w.WriteHeader(http.StatusNoContent)
			default:
				http.NotFound(w, r)
			}
		})

		spec := seedOCIDiffSpillSandbox(t, stateRoot, ociRoot, "sb-enospc", "snap-enospc", socket, "8Gi", "")

		engine := NewVMMEngine(VMMEngineConfig{
			Config:              testVMMConfig(stateRoot),
			PodUID:              "pod-enospc",
			OCIRoot:             ociRoot,
			UpperCopyPolicy:     &upperCopyPolicy{},
			SnapshotFree:        func(string) int64 { return 64 * GiB },
			SpillFree:           func(string) int64 { return 8 * GiB },
			SpillTotal:          func(string) int64 { return 8 * GiB },
			ReadLiveMemoryBytes: func(string, int) (int64, error) { return 150 * MiB, nil },
			SpillBudgetWait:     time.Second,
		})

		artifact, err := engine.Capture(t.Context(), spec)
		require.NoError(t, err)
		require.Len(t, calls, 2)
		assert.Equal(t, "Diff", calls[0].SnapshotType)
		assert.True(t, isPathWithinDir(calls[0].MemFilePath, spillRoot))
		assert.Equal(t, "Full", calls[1].SnapshotType, "retry after spill ENOSPC must upgrade to Full because KVM dirty bitmap may be cleared")
		assert.True(t, isPathWithinDir(calls[1].MemFilePath, spec.StagingDir))
		assert.Equal(t, int32(1), resumedCalls.Load())
		assert.NoDirExists(t, filepath.Join(spillRoot, "snap-enospc"))
		assert.NoFileExists(t, filepath.Join(spec.StagingDir, ocitemplate.SnapfilesParentName))
		require.NotNil(t, artifact.StateFiles)
		assert.True(t, isPathWithinDir(artifact.StateFiles.MemoryPath, spec.StagingDir))

		meta, ok, err := readDirtyCaptureMeta(spec.StagingDir)
		require.NoError(t, err)
		require.True(t, ok)
		assert.Equal(t, uint64(2), meta.Epoch, "retry must advance dirty capture epoch")
		_, inflightBytes := testBudgetEffectiveFree(engine.spillBudget, spillRoot)
		assert.Zero(t, inflightBytes)
	})

	t.Run("spill_enospc_with_insufficient_stateroot_resumes_vm_and_fails", func(t *testing.T) {
		prevProbe := probeSparseHoleDir
		probeSparseHoleDir = func(string) bool { return true }
		defer func() { probeSparseHoleDir = prevProbe }()

		stateRoot := t.TempDir()
		spillRoot := t.TempDir()
		t.Setenv(snapshotSpillDirEnv, spillRoot)
		ociRoot := ociRootForPod(stateRoot, "pod-enospc-nospace")

		var createCalls atomic.Int32
		var resumedCalls atomic.Int32
		var stateRootFree atomic.Int64
		stateRootFree.Store(64 * GiB)

		socket := startFakeFirecracker(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.Method + " " + r.URL.Path {
			case "GET /version":
				_ = json.NewEncoder(w).Encode(map[string]string{"firecracker_version": managedRootfsCaptureVersion})
			case "GET /":
				_ = json.NewEncoder(w).Encode(map[string]string{"state": vmRunning})
			case "PATCH /vm":
				var req map[string]string
				_ = json.NewDecoder(r.Body).Decode(&req)
				if req["state"] == "Resumed" {
					resumedCalls.Add(1)
				}
				w.WriteHeader(http.StatusNoContent)
			case "PUT /snapshot/create":
				createCalls.Add(1)
				// Shrink StateRoot free space before returning ENOSPC so fallback rejects fast.
				stateRootFree.Store(1 * GiB)
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"fault_message":"No space left on device (os error 28)"}`))
			default:
				http.NotFound(w, r)
			}
		})

		spec := seedOCIDiffSpillSandbox(t, stateRoot, ociRoot, "sb-enospc-low", "snap-enospc-low", socket, "8Gi", "")

		engine := NewVMMEngine(VMMEngineConfig{
			Config:              testVMMConfig(stateRoot),
			PodUID:              "pod-enospc-nospace",
			OCIRoot:             ociRoot,
			UpperCopyPolicy:     &upperCopyPolicy{},
			SnapshotFree:        func(string) int64 { return stateRootFree.Load() },
			SpillFree:           func(string) int64 { return 8 * GiB },
			SpillTotal:          func(string) int64 { return 8 * GiB },
			ReadLiveMemoryBytes: func(string, int) (int64, error) { return 150 * MiB, nil },
			SpillBudgetWait:     time.Second,
		})

		_, err := engine.Capture(t.Context(), spec)
		require.ErrorIs(t, err, runtimecontract.ErrInsufficientStorage)
		assert.Equal(t, int32(1), createCalls.Load())
		assert.Equal(t, int32(1), resumedCalls.Load(), "VM must be resumed on failed ENOSPC fallback")
		assert.NoDirExists(t, filepath.Join(spillRoot, "snap-enospc-low"))
		_, inflightBytes := testBudgetEffectiveFree(engine.spillBudget, spillRoot)
		assert.Zero(t, inflightBytes)
	})
}
