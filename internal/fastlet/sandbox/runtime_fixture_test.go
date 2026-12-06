package sandbox

import (
	"io"
	"os"
	"strconv"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/fastletsettings"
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
