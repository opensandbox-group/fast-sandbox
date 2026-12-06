package sandbox

import (
	"context"

	"k8s.io/apimachinery/pkg/api/resource"
)

// RunningSandboxMemory describes a running Sandbox's identity and configured
// memory limit for optional L1 soft memory reclamation.
type RunningSandboxMemory struct {
	SandboxUID string
	MemoryMiB  int
}

// MemoryReclaimHooks bridges optional experimental L1 soft memory reclamation
// into SandboxManager without importing a concrete reclaimer implementation.
//
// Lock ordering: ForgetSandbox may be invoked while SandboxManager.mu is held
// and MUST NOT call back into SandboxManager. MarkActive and BeginSnapshot are
// always invoked without SandboxManager.mu held.
type MemoryReclaimHooks interface {
	MarkActive(sandboxUID, source string)
	ForgetSandbox(sandboxUID string)
	BeginSnapshot(ctx context.Context, sandboxUID string) (release func(), err error)
}

// SetMemoryReclaimHooks installs optional L1 soft memory reclamation hooks.
func (m *SandboxManager) SetMemoryReclaimHooks(hooks MemoryReclaimHooks) {
	m.mu.Lock()
	m.reclaimHooks = hooks
	m.mu.Unlock()
}

func (m *SandboxManager) memoryReclaimHooks() MemoryReclaimHooks {
	m.mu.RLock()
	hooks := m.reclaimHooks
	m.mu.RUnlock()
	return hooks
}

// ListRunningSandboxesForReclaim returns all currently running, non-fenced
// Sandboxes managed by this Fastlet along with their configured memory limit.
func (m *SandboxManager) ListRunningSandboxesForReclaim() []RunningSandboxMemory {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make([]RunningSandboxMemory, 0, len(m.sandboxes))
	for uid, metadata := range m.sandboxes {
		if metadata == nil || metadata.Phase != sandboxStateRunning || metadata.RecoveryRequired {
			continue
		}
		memMiB := 0
		if metadata.Config.Limits.Memory != "" {
			if qty, err := resource.ParseQuantity(metadata.Config.Limits.Memory); err == nil && qty.Value() > 0 {
				memMiB = int(qty.Value() >> 20)
			}
		}
		result = append(result, RunningSandboxMemory{
			SandboxUID: uid,
			MemoryMiB:  memMiB,
		})
	}
	return result
}
