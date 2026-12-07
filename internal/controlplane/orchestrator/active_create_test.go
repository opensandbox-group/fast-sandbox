package orchestrator

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"
)

func TestActiveCreateTrackerIsScopedAndReferenceCounted(t *testing.T) {
	o := &Orchestrator{}
	key := types.NamespacedName{Namespace: "default", Name: "sandbox-a"}
	first := o.BeginFastPathCreate(key)
	second := o.BeginFastPathCreate(key)
	require.True(t, o.FastPathCreateActive(key))
	require.False(t, o.FastPathCreateActive(types.NamespacedName{Namespace: "other", Name: key.Name}))
	first()
	first()
	require.True(t, o.FastPathCreateActive(key))
	second()
	require.False(t, o.FastPathCreateActive(key))
	require.Empty(t, o.activeCreates)
}

func TestActiveCreateTrackerConcurrentRelease(t *testing.T) {
	o := &Orchestrator{}
	key := types.NamespacedName{Namespace: "default", Name: "sandbox-a"}
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			release := o.BeginFastPathCreate(key)
			_ = o.FastPathCreateActive(key)
			release()
		}()
	}
	wg.Wait()
	require.False(t, o.FastPathCreateActive(key))
	require.Empty(t, o.activeCreates)
}

func TestActivePauseTrackerIsScopedAndReferenceCounted(t *testing.T) {
	o := &Orchestrator{}
	key := types.NamespacedName{Namespace: "default", Name: "sandbox-a"}
	first := o.BeginFastPathPause(key)
	second := o.BeginFastPathPause(key)
	require.True(t, o.FastPathPauseActive(key))
	require.False(t, o.FastPathCreateActive(key), "pause tracker must be independent from create tracker")
	require.False(t, o.FastPathPauseActive(types.NamespacedName{Namespace: "other", Name: key.Name}))
	first()
	first()
	require.True(t, o.FastPathPauseActive(key))
	second()
	require.False(t, o.FastPathPauseActive(key))
	require.Empty(t, o.activePauses)
}

func TestActivePauseTrackerConcurrentRelease(t *testing.T) {
	o := &Orchestrator{}
	key := types.NamespacedName{Namespace: "default", Name: "sandbox-a"}
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			release := o.BeginFastPathPause(key)
			_ = o.FastPathPauseActive(key)
			release()
		}()
	}
	wg.Wait()
	require.False(t, o.FastPathPauseActive(key))
	require.Empty(t, o.activePauses)
}
