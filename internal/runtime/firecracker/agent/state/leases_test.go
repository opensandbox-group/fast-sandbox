package state

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	agentprotocol "fast-sandbox/internal/runtime/firecracker/agent/protocol"
)

var fixedTime = time.Unix(1720000000, 0)

func newTestState(t *testing.T) *State {
	t.Helper()
	state, err := New(t.TempDir(), WithNow(func() time.Time { return fixedTime }))
	require.NoError(t, err)
	t.Cleanup(func() { _ = state.Close() })
	return state
}

func identity(requestID, podUID string) agentprotocol.Identity {
	return agentprotocol.Identity{RequestID: requestID, Namespace: "tenant-a", PodUID: podUID}
}

func pinDigest(image string) string { return "sha256:" + image }

func TestPinImageLifecycleAndReplay(t *testing.T) {
	state := newTestState(t)

	calls := 0
	digest, err := state.PinImage(identity("req-1", "pod-1"), "img-a", func() (string, error) {
		calls++
		return pinDigest("img-a"), nil
	})
	require.NoError(t, err)
	require.Equal(t, pinDigest("img-a"), digest)

	// Replay of the same request id returns the recorded digest without
	// re-executing the side effect.
	digest, err = state.PinImage(identity("req-1", "pod-1"), "img-a", func() (string, error) {
		calls++
		return "", errors.New("must not run")
	})
	require.NoError(t, err)
	require.Equal(t, pinDigest("img-a"), digest)
	require.Equal(t, 1, calls)

	snapshot := state.Snapshot()
	require.Equal(t, 1, snapshot.PinCount)
	require.Equal(t, 1, snapshot.ImageCount)

	require.NoError(t, state.UnpinImage(identity("req-2", "pod-1"), "img-a"))
	require.Equal(t, 0, state.Snapshot().PinCount)
}

func TestPinImageIdempotentReplayAcrossRestart(t *testing.T) {
	root := t.TempDir()
	first, err := New(root, WithNow(func() time.Time { return fixedTime }))
	require.NoError(t, err)
	digest, err := first.PinImage(identity("req-1", "pod-1"), "img-a", func() (string, error) {
		return pinDigest("img-a"), nil
	})
	require.NoError(t, err)
	require.NoError(t, first.Close())

	recovered, err := New(root, WithNow(func() time.Time { return fixedTime }))
	require.NoError(t, err)
	defer recovered.Close()
	calls := 0
	replayed, err := recovered.PinImage(identity("req-1", "pod-1"), "img-a", func() (string, error) {
		calls++
		return "", errors.New("must not run")
	})
	require.NoError(t, err)
	require.Equal(t, digest, replayed)
	require.Equal(t, 0, calls)
	require.Equal(t, 1, recovered.Snapshot().PinCount)
}

func TestPinImageReplayImageConflict(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%t", restart), func(t *testing.T) {
			root := t.TempDir()
			state, err := New(root)
			require.NoError(t, err)
			defer func() { _ = state.Close() }()
			_, err = state.PinImage(identity("req-1", "pod-1"), "img-a", func() (string, error) {
				return pinDigest("img-a"), nil
			})
			require.NoError(t, err)
			if restart {
				require.NoError(t, state.Close())
				state, err = New(root)
				require.NoError(t, err)
			}
			_, err = state.PinImage(identity("req-1", "pod-1"), "img-b", func() (string, error) {
				t.Fatal("a conflicting replay must not pull another image")
				return "", nil
			})
			require.ErrorIs(t, err, ErrConflict)
			require.Equal(t, 1, state.Snapshot().PinCount)
			require.Equal(t, 1, state.Snapshot().ImageCount)
		})
	}
}

func TestPinImageReplayCrossPodConflict(t *testing.T) {
	state := newTestState(t)
	_, err := state.PinImage(identity("req-1", "pod-1"), "img-a", func() (string, error) {
		return pinDigest("img-a"), nil
	})
	require.NoError(t, err)

	_, err = state.PinImage(identity("req-1", "pod-2"), "img-a", func() (string, error) {
		return "", errors.New("must not run")
	})
	require.ErrorIs(t, err, ErrConflict)
}

func TestPinImageReplayDifferentOpConflict(t *testing.T) {
	state := newTestState(t)
	_, err := state.PinImage(identity("req-1", "pod-1"), "img-a", func() (string, error) {
		return pinDigest("img-a"), nil
	})
	require.NoError(t, err)
	require.ErrorIs(t, state.UnpinImage(identity("req-1", "pod-1"), "img-a"), ErrConflict)
}

func TestPinImageConcurrentDedup(t *testing.T) {
	state := newTestState(t)

	started := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	var calls int
	var callsMu sync.Mutex
	var wg sync.WaitGroup
	results := make([]string, 8)
	errorsSeen := make([]error, 8)
	for index := 0; index < len(results); index++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			results[index], errorsSeen[index] = state.PinImage(identity("req-1", "pod-1"), "img-a", func() (string, error) {
				callsMu.Lock()
				calls++
				callsMu.Unlock()
				close(started)
				<-release
				return pinDigest("img-a"), nil
			})
		}(index)
	}
	<-started
	conflict := make(chan error, 1)
	go func() {
		_, err := state.PinImage(identity("req-1", "pod-1"), "img-b", func() (string, error) {
			return "", errors.New("must not run")
		})
		conflict <- err
	}()
	select {
	case err := <-conflict:
		require.ErrorIs(t, err, ErrConflict)
	case <-time.After(time.Second):
		close(release)
		wg.Wait()
		t.Fatal("a conflicting image must not wait for the in-flight pull")
	}
	close(release)
	wg.Wait()

	for index := 0; index < len(results); index++ {
		require.NoError(t, errorsSeen[index])
		require.Equal(t, pinDigest("img-a"), results[index])
	}
	require.Equal(t, 1, calls)
	require.Equal(t, 1, state.Snapshot().PinCount)
}

func TestUnpinImageClampsAtZero(t *testing.T) {
	root := t.TempDir()
	state, err := New(root)
	require.NoError(t, err)
	require.NoError(t, state.UnpinImage(identity("req-1", "pod-1"), "img-a"))
	require.NoError(t, state.UnpinImage(identity("req-2", "pod-1"), "img-a"))
	require.Equal(t, 0, state.Snapshot().PinCount)
	require.NoError(t, state.Close())

	recovered, err := New(root)
	require.NoError(t, err)
	defer recovered.Close()
	require.Equal(t, 0, recovered.Snapshot().PinCount)
}

func TestLeaseDevicesLifecycle(t *testing.T) {
	state := newTestState(t)
	do := func(leaseID string) (agentprotocol.Lease, error) {
		return agentprotocol.Lease{
			LeaseID: leaseID, SandboxID: "sandbox-1", Image: "img-a", PodUID: "pod-1",
			Namespace: "tenant-a", RootfsDev: "/cache/img-a/rootfs.img", CreatedAt: fixedTime,
		}, nil
	}
	lease, err := state.LeaseDevices(identity("req-1", "pod-1"), "sandbox-1", "img-a", 4096, false, do)
	require.NoError(t, err)
	require.NotEmpty(t, lease.LeaseID)
	require.Equal(t, "sandbox-1", lease.SandboxID)

	// Business idempotency: a different request id for the same sandbox
	// returns the existing lease without creating a second one.
	replayed, err := state.LeaseDevices(identity("req-2", "pod-1"), "sandbox-1", "img-a", 4096, false, do)
	require.NoError(t, err)
	require.Equal(t, lease, replayed)
	require.Equal(t, 1, state.Snapshot().LeaseCount)
	require.Equal(t, 1, state.Snapshot().PinCount+1) // leaseCount contributes 1

	require.NoError(t, state.ReleaseDevices(identity("req-3", "pod-1"), lease.LeaseID))
	require.Equal(t, 0, state.Snapshot().LeaseCount)
}

func TestLeaseDevicesCrossPodSandboxConflict(t *testing.T) {
	state := newTestState(t)
	do := func(leaseID string) (agentprotocol.Lease, error) {
		return agentprotocol.Lease{
			LeaseID: leaseID, SandboxID: "sandbox-1", Image: "img-a", PodUID: "pod-1", RootfsDev: "/r", CreatedAt: fixedTime,
		}, nil
	}
	_, err := state.LeaseDevices(identity("req-1", "pod-1"), "sandbox-1", "img-a", 4096, false, do)
	require.NoError(t, err)
	_, err = state.LeaseDevices(identity("req-2", "pod-2"), "sandbox-1", "img-a", 4096, false, do)
	require.ErrorIs(t, err, ErrConflict)
}

func TestReleaseDevicesOwnershipConflict(t *testing.T) {
	state := newTestState(t)
	do := func(leaseID string) (agentprotocol.Lease, error) {
		return agentprotocol.Lease{
			LeaseID: leaseID, SandboxID: "sandbox-1", Image: "img-a", PodUID: "pod-1", RootfsDev: "/r", CreatedAt: fixedTime,
		}, nil
	}
	lease, err := state.LeaseDevices(identity("req-1", "pod-1"), "sandbox-1", "img-a", 4096, false, do)
	require.NoError(t, err)
	require.ErrorIs(t, state.ReleaseDevices(identity("req-2", "pod-2"), lease.LeaseID), ErrConflict)
	require.Equal(t, 1, state.Snapshot().LeaseCount)
}

func TestReleaseDevicesUnknownLeaseIsNoOp(t *testing.T) {
	state := newTestState(t)
	require.NoError(t, state.ReleaseDevices(identity("req-1", "pod-1"), "missing"))
	require.NoError(t, state.ReleaseDevices(identity("req-1", "pod-1"), "missing"))
	require.Equal(t, 0, state.Snapshot().LeaseCount)
}

func TestJournalWritesIntentBeforeExecution(t *testing.T) {
	root := t.TempDir()
	state, err := New(root, WithNow(func() time.Time { return fixedTime }))
	require.NoError(t, err)
	defer func() { _ = state.Close() }()
	journalPath := filepath.Join(root, "agent", JournalFileName)
	_, err = state.PinImage(identity("req-1", "pod-1"), "img-a", func() (string, error) {
		payload, readErr := os.ReadFile(journalPath)
		require.NoError(t, readErr)
		require.Contains(t, string(payload), `"op":"pin-image"`)
		require.Contains(t, string(payload), `"requestId":"req-1"`)
		require.NotContains(t, string(payload), `"result"`)
		return pinDigest("img-a"), nil
	})
	require.NoError(t, err)
	payload, err := os.ReadFile(journalPath)
	require.NoError(t, err)
	require.Contains(t, string(payload), `"result"`)
	require.Contains(t, string(payload), pinDigest("img-a"))
}

func TestRecoverRebuildsLeasesAndCounts(t *testing.T) {
	root := t.TempDir()
	state, err := New(root, WithNow(func() time.Time { return fixedTime }), WithUUID(func() (string, error) { return "lease-1", nil }))
	require.NoError(t, err)
	_, err = state.PinImage(identity("req-1", "pod-1"), "img-a", func() (string, error) {
		return pinDigest("img-a"), nil
	})
	require.NoError(t, err)
	_, err = state.PinImage(identity("req-2", "pod-1"), "img-b", func() (string, error) {
		return pinDigest("img-b"), nil
	})
	require.NoError(t, err)
	lease, err := state.LeaseDevices(identity("req-3", "pod-1"), "sandbox-1", "img-a", 4096, false, func(leaseID string) (agentprotocol.Lease, error) {
		return agentprotocol.Lease{
			LeaseID: leaseID, SandboxID: "sandbox-1", Image: "img-a", PodUID: "pod-1",
			Namespace: "tenant-a", RootfsDev: "/cache/img-a/rootfs.img", CreatedAt: fixedTime,
		}, nil
	})
	require.NoError(t, err)
	require.NoError(t, state.Close())

	recovered, err := New(root, WithNow(func() time.Time { return fixedTime }))
	require.NoError(t, err)
	defer recovered.Close()

	snapshot := recovered.Snapshot()
	require.Equal(t, 1, snapshot.LeaseCount)
	require.Equal(t, 2, snapshot.PinCount)
	require.Equal(t, 2, snapshot.ImageCount)
	recoveredLease, ok := recovered.GetLease(lease.LeaseID)
	require.True(t, ok)
	require.Equal(t, "sandbox-1", recoveredLease.SandboxID)
	require.Equal(t, "/cache/img-a/rootfs.img", recoveredLease.RootfsDev)
	// The lease pins its image on top of the pin count.
	require.Equal(t, 3, snapshot.PinCount+snapshot.LeaseCount)

	// Release after recovery works against the rebuilt lease.
	require.NoError(t, recovered.ReleaseDevices(identity("req-4", "pod-1"), lease.LeaseID))
	require.Equal(t, 0, recovered.Snapshot().LeaseCount)
	require.Equal(t, 2, recovered.Snapshot().PinCount)
}

func TestRecoverDropsInFlightIntent(t *testing.T) {
	root := t.TempDir()
	state, err := New(root)
	require.NoError(t, err)
	journalPath := filepath.Join(root, "agent", JournalFileName)
	// Simulate a crash after the intent line of a pin that never completed.
	require.NoError(t, os.WriteFile(journalPath, []byte(
		`{"requestId":"req-1","op":"pin-image","podUid":"pod-1","namespace":"tenant-a","args":{"image":"img-a"},"at":"2026-08-27T00:00:00Z"}`+"\n",
	), 0o640))
	require.NoError(t, state.Close())

	recovered, err := New(root)
	require.NoError(t, err)
	defer recovered.Close()
	require.Equal(t, 0, recovered.Snapshot().PinCount)
	// The dropped intent is not idempotent: the op can run again.
	digest, err := recovered.PinImage(identity("req-1", "pod-1"), "img-a", func() (string, error) {
		return pinDigest("img-a"), nil
	})
	require.NoError(t, err)
	require.Equal(t, pinDigest("img-a"), digest)
}

func TestRecoverTruncatesPartialTail(t *testing.T) {
	root := t.TempDir()
	state, err := New(root)
	require.NoError(t, err)
	journalPath := filepath.Join(root, "agent", JournalFileName)
	complete := `{"requestId":"req-1","op":"pin-image","podUid":"pod-1","args":{"image":"img-a"},"at":"2026-08-27T00:00:00Z"}` + "\n" +
		`{"requestId":"req-1","op":"pin-image","podUid":"pod-1","result":{"manifestDigest":"d"},"at":"2026-08-27T00:00:00Z"}` + "\n"
	partial := `{"requestId":"req-2","op":"unpin-image","podUid":"pod-1","args":{"image":"img-`
	require.NoError(t, os.WriteFile(journalPath, []byte(complete+partial), 0o640))
	require.NoError(t, state.Close())

	recovered, err := New(root)
	require.NoError(t, err)
	defer recovered.Close()
	require.Equal(t, 1, recovered.Snapshot().PinCount)
	require.Equal(t, 1, recovered.Snapshot().ImageCount)
	payload, err := os.ReadFile(journalPath)
	require.NoError(t, err)
	require.Equal(t, complete, string(payload))
}

// A crash during the very first append leaves only a partial line. It is
// truncated like any other torn tail, so later entries start on a clean line
// and the journal still replays after the next restart.
func TestRecoverTruncatesPartialFirstLine(t *testing.T) {
	root := t.TempDir()
	state, err := New(root)
	require.NoError(t, err)
	journalPath := filepath.Join(root, "agent", JournalFileName)
	partial := `{"requestId":"req-1","op":"pin-image","podUid":"pod-1","args":{"image":"img-`
	require.NoError(t, os.WriteFile(journalPath, []byte(partial), 0o640))
	require.NoError(t, state.Close())

	recovered, err := New(root)
	require.NoError(t, err)
	payload, err := os.ReadFile(journalPath)
	require.NoError(t, err)
	require.Empty(t, payload)
	_, err = recovered.PinImage(identity("req-2", "pod-1"), "img-a", func() (string, error) {
		return pinDigest("img-a"), nil
	})
	require.NoError(t, err)
	require.NoError(t, recovered.Close())

	restarted, err := New(root)
	require.NoError(t, err)
	defer restarted.Close()
	require.Equal(t, 1, restarted.Snapshot().PinCount)
}

func TestRecoverFailsOnMidFileCorruption(t *testing.T) {
	root := t.TempDir()
	state, err := New(root)
	require.NoError(t, err)
	journalPath := filepath.Join(root, "agent", JournalFileName)
	require.NoError(t, os.WriteFile(journalPath, []byte(
		`{"requestId":"req-1","op":"pin-image","podUid":"pod-1","args":{"image":"img-a"},"at":"2026-08-27T00:00:00Z"}`+"\n"+
			"this is not json\n"+
			`{"requestId":"req-2","op":"pin-image","podUid":"pod-1","args":{"image":"img-b"},"at":"2026-08-27T00:00:00Z"}`+"\n",
	), 0o640))
	require.NoError(t, state.Close())

	_, err = New(root)
	require.Error(t, err)
}

func TestSnapshotHealthCounts(t *testing.T) {
	state := newTestState(t)
	_, err := state.PinImage(identity("req-1", "pod-1"), "img-a", func() (string, error) {
		return pinDigest("img-a"), nil
	})
	require.NoError(t, err)
	_, err = state.PinImage(identity("req-2", "pod-1"), "img-a", func() (string, error) {
		return pinDigest("img-a"), nil
	})
	require.NoError(t, err)
	_, err = state.LeaseDevices(identity("req-3", "pod-1"), "sandbox-1", "img-a", 4096, false, func(leaseID string) (agentprotocol.Lease, error) {
		return agentprotocol.Lease{
			LeaseID: leaseID, SandboxID: "sandbox-1", Image: "img-a", PodUID: "pod-1", RootfsDev: "/r", CreatedAt: fixedTime,
		}, nil
	})
	require.NoError(t, err)

	snapshot := state.Snapshot()
	require.Equal(t, 1, snapshot.ImageCount)
	require.Equal(t, 1, snapshot.LeaseCount)
	require.Equal(t, 2, snapshot.PinCount)
	require.Len(t, snapshot.Leases, 1)
}

func TestFailedSideEffectIsRetryable(t *testing.T) {
	state := newTestState(t)
	calls := 0
	_, err := state.PinImage(identity("req-1", "pod-1"), "img-a", func() (string, error) {
		calls++
		return "", fmt.Errorf("transient failure")
	})
	require.Error(t, err)
	require.Equal(t, 0, state.Snapshot().PinCount)

	digest, err := state.PinImage(identity("req-1", "pod-1"), "img-a", func() (string, error) {
		calls++
		return pinDigest("img-a"), nil
	})
	require.NoError(t, err)
	require.Equal(t, pinDigest("img-a"), digest)
	require.Equal(t, 2, calls)
	require.Equal(t, 1, state.Snapshot().PinCount)
}

func TestJournalReplayOrderingAcrossOps(t *testing.T) {
	root := t.TempDir()
	state, err := New(root, WithUUID(func() (string, error) { return "lease-1", nil }))
	require.NoError(t, err)
	_, err = state.PinImage(identity("req-1", "pod-1"), "img-a", func() (string, error) {
		return pinDigest("img-a"), nil
	})
	require.NoError(t, err)
	lease, err := state.LeaseDevices(identity("req-2", "pod-1"), "sandbox-1", "img-a", 4096, false, func(leaseID string) (agentprotocol.Lease, error) {
		return agentprotocol.Lease{
			LeaseID: leaseID, SandboxID: "sandbox-1", Image: "img-a", PodUID: "pod-1", RootfsDev: "/r", CreatedAt: fixedTime,
		}, nil
	})
	require.NoError(t, err)
	require.NoError(t, state.ReleaseDevices(identity("req-3", "pod-1"), lease.LeaseID))
	require.NoError(t, state.Close())

	recovered, err := New(root)
	require.NoError(t, err)
	defer recovered.Close()
	snapshot := recovered.Snapshot()
	require.Equal(t, 0, snapshot.LeaseCount)
	require.Equal(t, 1, snapshot.PinCount)
}

func TestInflightRejectsMismatchedOpAndPodUID(t *testing.T) {
	state := newTestState(t)
	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := state.PinImage(identity("req-inflight", "pod-1"), "img-a", func() (string, error) {
			close(started)
			<-release
			return pinDigest("img-a"), nil
		})
		done <- err
	}()
	<-started

	// Different op reusing the in-flight RequestID must fail immediately with ErrConflict.
	require.ErrorIs(t, state.UnpinImage(identity("req-inflight", "pod-1"), "img-a"), ErrConflict)

	// Different PodUID reusing the in-flight RequestID must fail immediately with ErrConflict.
	_, err := state.PinImage(identity("req-inflight", "pod-2"), "img-a", func() (string, error) {
		t.Fatal("cross-pod collision must not execute side effect")
		return "", nil
	})
	require.ErrorIs(t, err, ErrConflict)

	close(release)
	require.NoError(t, <-done)
}

func TestCheckpointZeroRefEntriesPrunedAndCompletedBounded(t *testing.T) {
	root := t.TempDir()
	st, err := New(root, WithNow(func() time.Time { return fixedTime }), WithCompletedCap(3))
	require.NoError(t, err)

	ckpt := "checkpoint:sha256:0123456789abcdef"
	_, err = st.PinImage(identity("req-1", "pod-1"), ckpt, func() (string, error) {
		return "0123456789abcdef", nil
	})
	require.NoError(t, err)
	require.Equal(t, 1, st.Snapshot().ImageCount)

	lease, err := st.LeaseDevices(identity("req-2", "pod-1"), "sb-ckpt", ckpt, 1024, false, func(leaseID string) (agentprotocol.Lease, error) {
		return agentprotocol.Lease{
			LeaseID: leaseID, SandboxID: "sb-ckpt", Image: ckpt, PodUID: "pod-1", RootfsDev: "/r", CreatedAt: fixedTime,
		}, nil
	})
	require.NoError(t, err)

	// Unpinning while lease is still active retains the checkpoint entry.
	require.NoError(t, st.UnpinImage(identity("req-3", "pod-1"), ckpt))
	require.Equal(t, 1, st.Snapshot().ImageCount)

	// Releasing the last lease drops refs to 0/0 and prunes the checkpoint entry,
	// while also pushing completed entries past cap=3 (evicting req-1).
	require.NoError(t, st.ReleaseDevices(identity("req-4", "pod-1"), lease.LeaseID))
	require.Equal(t, 0, st.Snapshot().ImageCount, "zero-ref checkpoint entries must be pruned from s.images")

	st.mu.Lock()
	completedLen := len(st.completed)
	_, hasOldest := st.completed["req-1"]
	_, hasNewest := st.completed["req-4"]
	st.mu.Unlock()
	require.Equal(t, 3, completedLen)
	require.False(t, hasOldest, "oldest completed request must be evicted once FIFO cap is exceeded")
	require.True(t, hasNewest)

	require.NoError(t, st.Close())
	recovered, err := New(root, WithCompletedCap(3))
	require.NoError(t, err)
	defer recovered.Close()
	require.Equal(t, 0, recovered.Snapshot().ImageCount, "journal replay must also prune zero-ref checkpoint entries")
}
