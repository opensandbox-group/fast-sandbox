package placement

import (
	"testing"

	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
)

func TestSetPoolEarlyRemovalAnnotationPreservesValidRecordOnInvalidWrite(t *testing.T) {
	pool := &apiv1alpha2.SandboxPool{}
	reservation := &PoolEarlyRemoval{OldPodUID: "old-uid", DrainID: "old-drain"}
	require.NoError(t, SetPoolEarlyRemovalAnnotation(pool, reservation))
	for _, broken := range []PoolEarlyRemoval{{OldPodUID: "old-uid"}, {DrainID: "old-drain"}} {
		require.ErrorContains(t, SetPoolEarlyRemovalAnnotation(pool, &broken), "oldPodUID and drainID are required")
		persisted, held, err := PoolEarlyRemovalFromAnnotation(pool)
		require.NoError(t, err)
		require.True(t, held)
		require.Equal(t, *reservation, persisted)
	}
}
