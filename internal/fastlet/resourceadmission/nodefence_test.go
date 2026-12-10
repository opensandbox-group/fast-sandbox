package resourceadmission

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWithNodeFenceCarriesTheProbeIntoEverySample(t *testing.T) {
	reader := &sequenceReader{samples: []Sample{
		{MemoryCurrentBytes: 50, MemoryLimitBytes: 100},
		{MemoryCurrentBytes: 50, MemoryLimitBytes: 100},
	}}
	fenced := WithNodeFence(reader, func() (bool, bool) { return true, true })

	sample, err := fenced.Read()
	require.NoError(t, err)
	require.True(t, sample.NodeCordoned)
	require.True(t, sample.NodeCordonedObserved)
	require.Equal(t, uint64(50), sample.MemoryCurrentBytes, "the memory sample is preserved")

	uncordoned := WithNodeFence(reader, func() (bool, bool) { return false, true })
	sample, err = uncordoned.Read()
	require.NoError(t, err)
	require.False(t, sample.NodeCordoned)
	require.True(t, sample.NodeCordonedObserved)
}

func TestWithNodeFenceKeepsTheFenceWhenTheMemoryReadFails(t *testing.T) {
	reader := &sequenceReader{
		samples: []Sample{{}},
		errs:    []error{errors.New("cgroup removed")},
	}
	sample, err := WithNodeFence(reader, func() (bool, bool) { return true, true }).Read()
	require.Error(t, err)
	require.True(t, sample.NodeCordoned, "the fence must survive a failed memory read")
}

func TestWithNodeFenceWithoutProbeIsANoOp(t *testing.T) {
	reader := &sequenceReader{samples: []Sample{{MemoryCurrentBytes: 50, MemoryLimitBytes: 100}}}
	require.Same(t, reader, WithNodeFence(reader, nil).(*sequenceReader))
	require.Nil(t, WithNodeFence(nil, func() (bool, bool) { return true, true }))
}

// TestCachedNodeFenceKeepsReadIndependentOfASlowProbe pins the property the
// inline fence lacked: Read serves the cached observation and never waits
// on the probe, so a wedged agent cannot delay the memory-pressure verdict.
func TestCachedNodeFenceKeepsReadIndependentOfASlowProbe(t *testing.T) {
	release := make(chan struct{})
	var calls atomic.Int32
	probe := func() (bool, bool) {
		calls.Add(1)
		<-release
		return true, true
	}
	reader := &sequenceReader{samples: []Sample{
		{MemoryCurrentBytes: 50, MemoryLimitBytes: 100},
		{MemoryCurrentBytes: 50, MemoryLimitBytes: 100},
	}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fenced := WithCachedNodeFence(ctx, reader, probe, time.Hour) // only the initial refresh

	type result struct {
		sample Sample
		err    error
	}
	done := make(chan result, 1)
	go func() {
		sample, err := fenced.Read()
		done <- result{sample: sample, err: err}
	}()
	select {
	case got := <-done:
		require.NoError(t, got.err)
		require.False(t, got.sample.NodeCordonedObserved, "before the first refresh the fence is unobserved")
		require.Equal(t, uint64(50), got.sample.MemoryCurrentBytes)
	case <-time.After(time.Second):
		t.Fatal("Read blocked on the cordon probe; the memory verdict must not wait on the agent")
	}

	close(release)
	require.Eventually(t, func() bool {
		sample, err := fenced.Read()
		return err == nil && sample.NodeCordonedObserved && sample.NodeCordoned
	}, time.Second, 5*time.Millisecond, "the cached observation must update after the probe returns")
	require.GreaterOrEqual(t, calls.Load(), int32(1))
}

// TestCachedNodeFenceWithoutProbeIsANoOp keeps local-mode Fastlets on their
// historical path.
func TestCachedNodeFenceWithoutProbeIsANoOp(t *testing.T) {
	reader := &sequenceReader{samples: []Sample{{MemoryCurrentBytes: 50, MemoryLimitBytes: 100}}}
	require.Same(t, reader, WithCachedNodeFence(context.Background(), reader, nil, time.Second).(*sequenceReader))
	require.Nil(t, WithCachedNodeFence(context.Background(), nil, func() (bool, bool) { return true, true }, time.Second))
}
