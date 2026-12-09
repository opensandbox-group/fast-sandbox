package contract

import (
	"testing"

	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func TestNodeCapabilitiesHeartbeatTokens(t *testing.T) {
	tests := []struct {
		name   string
		caps   NodeCapabilities
		tokens []string
	}{
		{
			name:   "all false reports nothing",
			caps:   NodeCapabilities{},
			tokens: nil,
		},
		{
			name:   "native without rootfs-only is suppressed",
			caps:   NodeCapabilities{NativeRootfsOnlySnapshots: true},
			tokens: nil,
		},
		{
			name:   "rootfs-only alone",
			caps:   NodeCapabilities{RootfsOnlySnapshots: true},
			tokens: []string{fastletapi.CapabilityRootfsOnlySnapshots},
		},
		{
			name: "native rides on rootfs-only",
			caps: NodeCapabilities{RootfsOnlySnapshots: true, NativeRootfsOnlySnapshots: true},
			tokens: []string{
				fastletapi.CapabilityRootfsOnlySnapshots,
				fastletapi.CapabilityNativeRootfsOnlySnapshots,
			},
		},
		{
			name:   "publishing local consume is independent of snapshots",
			caps:   NodeCapabilities{PublishingLocalConsume: true},
			tokens: []string{fastletapi.CapabilityPublishingLocalConsume},
		},
		{
			name:   "rootfs boot create is independent of snapshots",
			caps:   NodeCapabilities{RootfsBootCreate: true},
			tokens: []string{fastletapi.CapabilityRootfsBootCreate},
		},
		{
			name: "full declaration is deterministic",
			caps: NodeCapabilities{
				RootfsBootCreate:          true,
				NativeRootfsOnlySnapshots: true,
				PublishingLocalConsume:    true,
				RootfsOnlySnapshots:       true,
			},
			tokens: []string{
				fastletapi.CapabilityRootfsOnlySnapshots,
				fastletapi.CapabilityNativeRootfsOnlySnapshots,
				fastletapi.CapabilityPublishingLocalConsume,
				fastletapi.CapabilityRootfsBootCreate,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.tokens, tt.caps.HeartbeatTokens())
		})
	}
}

func TestValidateSandboxProfile(t *testing.T) {
	base := fastletapi.RuntimeSandboxConfig{
		Identity: fastletapi.SandboxIdentity{SandboxUID: "sandbox-a"},
		Desired: fastletapi.SandboxDesiredSpec{
			RuntimeProfileHash: "runtime-a", ResourceProfileHash: "resources-a", InfraRevision: "infra-a",
		},
		Limits: fastletapi.SandboxRuntimeLimits{CPU: "2", Memory: "5Gi", PIDs: 256},
	}

	t.Run("nil inputs are rejected", func(t *testing.T) {
		existing := &Sandbox{Config: base}
		require.ErrorIs(t, ValidateSandboxProfile(nil, &base), ErrSandboxProfileMismatch)
		require.ErrorIs(t, ValidateSandboxProfile(existing, nil), ErrSandboxProfileMismatch)
		require.ErrorIs(t, ValidateSandboxProfile(nil, nil), ErrSandboxProfileMismatch)
	})

	t.Run("matching config passes", func(t *testing.T) {
		existing := &Sandbox{Config: base}
		require.NoError(t, ValidateSandboxProfile(existing, &base))
	})

	for name, mutate := range map[string]func(*fastletapi.RuntimeSandboxConfig){
		"runtime profile hash":  func(c *fastletapi.RuntimeSandboxConfig) { c.Desired.RuntimeProfileHash = "runtime-b" },
		"resource profile hash": func(c *fastletapi.RuntimeSandboxConfig) { c.Desired.ResourceProfileHash = "resources-b" },
		"infra revision":        func(c *fastletapi.RuntimeSandboxConfig) { c.Desired.InfraRevision = "infra-b" },
		"limits":                func(c *fastletapi.RuntimeSandboxConfig) { c.Limits.Memory = "6Gi" },
	} {
		t.Run(name+" drift is rejected", func(t *testing.T) {
			existing := &Sandbox{Config: base}
			requested := base
			mutate(&requested)
			err := ValidateSandboxProfile(existing, &requested)
			require.ErrorIs(t, err, ErrSandboxProfileMismatch)
			require.ErrorContains(t, err, "sandbox-a")
		})
	}
}

func TestObservationStateSemantics(t *testing.T) {
	allStates := []ObservationState{
		ObservationStarting,
		ObservationRunningVerified,
		ObservationExitedConfirmed,
		ObservationTerminalFailed,
		ObservationUnknown,
	}

	t.Run("declared states are valid", func(t *testing.T) {
		for _, state := range allStates {
			require.Truef(t, state.Valid(), "state %q must be valid", state)
		}
		require.False(t, ObservationState("").Valid())
		require.False(t, ObservationState("running").Valid())
	})

	t.Run("only verified running proves traffic eligibility", func(t *testing.T) {
		for _, state := range allStates {
			observation := RuntimeObservation{State: state}
			require.Equalf(t, state == ObservationRunningVerified, observation.VerifiedRunning(),
				"state %q verified-running mismatch", state)
		}
	})

	t.Run("terminal states prove the attempt is gone", func(t *testing.T) {
		for _, state := range allStates {
			observation := RuntimeObservation{State: state}
			require.Equalf(t,
				state == ObservationExitedConfirmed || state == ObservationTerminalFailed,
				observation.Terminal(), "state %q terminal mismatch", state)
		}
	})
}
