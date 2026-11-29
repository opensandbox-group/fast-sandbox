package firecracker

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	agentprotocol "fast-sandbox/internal/runtime/firecracker/agent/protocol"
)

// TestNodeCordonProbeLocalModeIsNil pins the no-agent path: a Fastlet without
// a runtime-agent keeps its historical admission behaviour.
func TestNodeCordonProbeLocalModeIsNil(t *testing.T) {
	services := &firecrackerBackendServices{}
	require.Nil(t, services.nodeCordonProbe())
}

// TestNodeCordonProbeReadsTheAgentHostHealth is the Fastlet side of the #282
// signal chain: cordoned/observed come straight from the agent health
// endpoint, and an unobserved node (agent without the reconciler) reports
// observed=false rather than "uncordoned".
func TestNodeCordonProbeReadsTheAgentHostHealth(t *testing.T) {
	cordoned := true
	services := &firecrackerBackendServices{
		agentSocket: "/run/agent.sock",
		agentClient: &fakeAgentClient{hostHealth: agentprotocol.HealthResponse{OK: true, HostUnschedulable: &cordoned}},
	}
	probe := services.nodeCordonProbe()
	require.NotNil(t, probe)
	gotCordoned, observed := probe()
	require.True(t, observed)
	require.True(t, gotCordoned)

	unobserved := &firecrackerBackendServices{
		agentSocket: "/run/agent.sock",
		agentClient: &fakeAgentClient{hostHealth: agentprotocol.HealthResponse{OK: true}},
	}
	_, observed = unobserved.nodeCordonProbe()()
	require.False(t, observed, "an agent without the node reconciler reports no observation")
}

// TestNodeCordonProbeSurvivesAnUnreachableAgent keeps a dead agent from
// fencing or wedging the node: the probe degrades to "not observed".
func TestNodeCordonProbeSurvivesAnUnreachableAgent(t *testing.T) {
	services := &firecrackerBackendServices{
		agentSocket: "/run/agent.sock",
		agentClient: &fakeAgentClient{healthErr: errors.New("agent down")},
	}
	probe := services.nodeCordonProbe()
	require.NotNil(t, probe)
	cordoned, observed := probe()
	require.False(t, cordoned)
	require.False(t, observed)
}
