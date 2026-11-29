package server

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	agentstate "fast-sandbox/internal/runtime/firecracker/agent/state"
)

// TestServiceHealthHostReadyProbe wires the node-readiness outcome into
// Health: the flag and summary follow the probe, and the agent's own OK
// stays independent of the host verdict (a not-yet-labeled node still
// serves pulls).
func TestServiceHealthHostReadyProbe(t *testing.T) {
	stateRoot := t.TempDir()
	state, err := agentstate.New(stateRoot)
	require.NoError(t, err)
	t.Cleanup(func() { _ = state.Close() })

	ready := false
	summary := "check pending"
	service := NewService(newFakePuller(), state, stateRoot, WithHostReadyProbe(func() (bool, string) { return ready, summary }))
	health, err := service.Health(context.Background())
	require.NoError(t, err)
	require.True(t, health.OK)
	require.NotNil(t, health.HostReady)
	require.False(t, *health.HostReady)
	require.Equal(t, "check pending", health.HostState)

	ready = true
	summary = "9 checks: 9 pass, 0 warn, 0 fail"
	health, err = service.Health(context.Background())
	require.NoError(t, err)
	require.True(t, health.OK, "agent health stays green regardless of the host verdict")
	require.NotNil(t, health.HostReady)
	require.True(t, *health.HostReady)
	require.Equal(t, summary, health.HostState)
}

// TestServiceHealthNodeCordonProbe wires the node's cordon state next to
// hostReady. An unobserved node stays absent (not "uncordoned"), so a
// Fastlet without a node reconciler cannot mistake silence for a fence.
func TestServiceHealthNodeCordonProbe(t *testing.T) {
	stateRoot := t.TempDir()
	state, err := agentstate.New(stateRoot)
	require.NoError(t, err)
	t.Cleanup(func() { _ = state.Close() })

	cordoned := false
	observed := false
	service := NewService(newFakePuller(), state, stateRoot, WithNodeCordonProbe(func() (bool, bool) {
		return cordoned, observed
	}))
	health, err := service.Health(context.Background())
	require.NoError(t, err)
	require.Nil(t, health.HostUnschedulable, "an unread node is reported as absent")

	observed = true
	health, err = service.Health(context.Background())
	require.NoError(t, err)
	require.NotNil(t, health.HostUnschedulable)
	require.False(t, *health.HostUnschedulable)

	cordoned = true
	health, err = service.Health(context.Background())
	require.NoError(t, err)
	require.NotNil(t, health.HostUnschedulable)
	require.True(t, *health.HostUnschedulable)
}

func TestServiceHealthWithoutHostReadyProbe(t *testing.T) {
	stateRoot := t.TempDir()
	state, err := agentstate.New(stateRoot)
	require.NoError(t, err)
	t.Cleanup(func() { _ = state.Close() })

	service := NewService(newFakePuller(), state, stateRoot)
	health, err := service.Health(context.Background())
	require.NoError(t, err)
	require.Nil(t, health.HostReady, "no readiness probe configured = readiness manager disabled")
	require.Empty(t, health.HostState)
	require.Nil(t, health.HostUnschedulable, "no cordon probe configured = node reconciler disabled")
}
