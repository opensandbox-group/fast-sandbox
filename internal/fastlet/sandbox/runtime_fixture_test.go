package sandbox

import (
	"io"
	"os"
	"strconv"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/fastletsettings"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/testutil"
)

type RuntimeDriver = testutil.RuntimeFixture

func NewSandboxManager(runtime RuntimeDriver) *SandboxManager {
	manager, _ := NewSandboxManagerWithConfig(runtime, SandboxManagerConfig{Capacity: capacityFromEnvironment()})
	return manager
}

func NewSandboxManagerWithConfig(runtime RuntimeDriver, config SandboxManagerConfig) (*SandboxManager, error) {
	backend := testutil.BackendForFixture(runtime)
	backend.Capabilities.Node.RootfsBootCreate = config.RuntimeName == apiv1alpha2.RuntimeFirecracker &&
		config.ResourceAdmission != nil && config.ResourceAdmission.Version == fastletsettings.BoundedFirecrackerVersion
	return NewSandboxManagerWithBackend(backend, runtime, config)
}

func (m *SandboxManager) Close() error {
	return m.probe.(io.Closer).Close()
}

func capacityFromEnvironment() int {
	capVal := 5
	if capStr := os.Getenv("FASTLET_CAPACITY"); capStr != "" {
		if v, err := strconv.Atoi(capStr); err == nil && v > 0 {
			capVal = v
		}
	}
	return capVal
}

func fixtureSnapshot(s *SandboxMetadata) *runtimecontract.RuntimeSnapshot {
	return &runtimecontract.RuntimeSnapshot{
		Observation:            s.Observation,
		RecoveryRequired:       s.RecoveryRequired,
		BootRecoveryPending:    s.BootRecoveryPending,
		Recovered:              s.Recovered,
		Config:                 s.Config,
		Allocation:             s.Allocation,
		ContainerID:            s.ContainerID,
		PID:                    s.PID,
		Phase:                  s.Phase,
		RuntimeMessage:         s.RuntimeMessage,
		CreatedAt:              s.CreatedAt,
		UserProcessStartedAt:   s.UserProcessStartedAt,
		UserProcessStartSource: s.UserProcessStartSource,
		InfraServices:          s.InfraServices,
		InfraDiagnostics:       s.InfraDiagnostics,
	}
}
