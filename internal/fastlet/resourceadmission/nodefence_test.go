package resourceadmission

import (
	"errors"
	"testing"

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
