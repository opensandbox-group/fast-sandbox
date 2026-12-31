package server

import (
	"slices"
	"strconv"
	"sync"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

type heartbeatStatus struct {
	mu       sync.Mutex
	bootID   string
	version  string
	statuses []fastletapi.SandboxStatus
	byID     map[string]int
}

func (s *FastletServer) versionHeartbeatStatuses(heartbeat *fastletapi.HeartbeatResponse, requestedVersion string) {
	state := &s.heartbeatStatus
	state.mu.Lock()
	defer state.mu.Unlock()

	// Sequence and version must describe the same publication, even when
	// concurrent requests finish sampling in a different order.
	heartbeat.Sequence = s.sandboxManager.NextHeartbeatSequence()
	if state.version == "" || !state.matches(heartbeat.SandboxStatuses) {
		state.version = state.bootID + ":" + strconv.FormatUint(heartbeat.Sequence, 10)
		state.statuses = heartbeat.SandboxStatuses
		if state.byID == nil {
			state.byID = make(map[string]int, len(state.statuses))
		}
		clear(state.byID)
		for i, status := range state.statuses {
			state.byID[status.SandboxID] = i
		}
	}
	heartbeat.SandboxStatusesVersion = state.version
	if requestedVersion == state.version {
		heartbeat.SandboxStatusesUnchanged = true
		heartbeat.SandboxStatuses = nil
	}
}

func (s *heartbeatStatus) matches(statuses []fastletapi.SandboxStatus) bool {
	if len(statuses) != len(s.statuses) {
		return false
	}
	for _, status := range statuses {
		index, ok := s.byID[status.SandboxID]
		if !ok || !equalSandboxStatus(s.statuses[index], status) {
			return false
		}
	}
	return true
}

func equalSandboxStatus(a, b fastletapi.SandboxStatus) bool {
	return a.SandboxID == b.SandboxID &&
		a.InstanceGeneration == b.InstanceGeneration &&
		a.RuntimeInstanceID == b.RuntimeInstanceID &&
		a.AssignmentAttempt == b.AssignmentAttempt &&
		a.RouteGeneration == b.RouteGeneration &&
		a.AcceptedGeneration == b.AcceptedGeneration &&
		a.AppliedGeneration == b.AppliedGeneration &&
		a.Runtime == b.Runtime &&
		a.DataPlane == b.DataPlane &&
		slices.Equal(a.InfraComponents, b.InfraComponents) &&
		slices.Equal(a.ActionBindings, b.ActionBindings) &&
		a.ActiveCheckpointUID == b.ActiveCheckpointUID &&
		a.CreatedAt == b.CreatedAt
}
