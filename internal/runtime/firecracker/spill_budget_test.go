package firecracker

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/guestcontrol"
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
