package sandbox

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/klog/v2"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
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
// and MUST NOT call back into SandboxManager. MarkActive, BeginSnapshot, and
// ReconcileRecovered are always invoked without SandboxManager.mu held.
type MemoryReclaimHooks interface {
	MarkActive(sandboxUID, source string)
	ForgetSandbox(sandboxUID string)
	BeginSnapshot(ctx context.Context, sandboxUID string) (release func(), err error)
	ReconcileRecovered(ctx context.Context, sandboxUIDs []string)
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

func (m *SandboxManager) beginSnapshotReclaimFence(ctx context.Context, task *snapshotTask) (func(), func(), error) {
	noop := func() {}
	releaseReclaimFence := noop
	hooks := m.memoryReclaimHooks()
	if hooks == nil {
		return noop, noop, nil
	}
	sandboxUID := task.identity.Sandbox.SandboxUID
	release, fenceErr := hooks.BeginSnapshot(ctx, sandboxUID)
	if release != nil {
		releaseReclaimFence = release
	}
	if fenceErr != nil {
		if fastletapi.NormalizeSnapshotMode(task.mode) == fastletapi.SnapshotModeFull {
			releaseReclaimFence()
			err := fmt.Errorf("prepare sandbox balloon before snapshot: %w", fenceErr)
			klog.ErrorS(fenceErr, "Sandbox snapshot aborted because memory reclaim fence failed before VM pause",
				"sandboxID", sandboxUID, "snapshotID", task.snapshotID, "kind", task.kind)
			return noop, noop, err
		}
		klog.InfoS("sandbox RootfsOnly snapshot proceeding despite balloon cleanup warning; reclaim fence remains active",
			"sandboxID", sandboxUID, "snapshotID", task.snapshotID, "err", fenceErr)
	}
	releaseOnPublishing := releaseReclaimFence
	if keepPausedForSnapshotKind(task.kind) {
		releaseOnPublishing = noop
	}
	return releaseOnPublishing, releaseReclaimFence, nil
}

func (m *SandboxManager) reconcileRecoveredMemoryReclaim(ctx context.Context, recovered map[string]*SandboxMetadata) {
	hooks := m.memoryReclaimHooks()
	if hooks == nil || len(recovered) == 0 {
		return
	}
	uids := make([]string, 0, len(recovered))
	for uid, metadata := range recovered {
		if metadata == nil || metadata.RecoveryRequired ||
			metadata.Phase == sandboxStateRuntimeFailed ||
			metadata.Phase == sandboxStateRuntimeExited ||
			metadata.Phase == sandboxStateRuntimeUnavailable {
			continue
		}
		uids = append(uids, uid)
	}
	if len(uids) > 0 {
		hooks.ReconcileRecovered(ctx, uids)
	}
}

func (m *SandboxManager) reconcileRecoveredSandboxAsync(ctx context.Context, sandboxUID string) {
	if sandboxUID == "" {
		return
	}
	hooks := m.memoryReclaimHooks()
	if hooks == nil {
		return
	}
	go hooks.ReconcileRecovered(context.WithoutCancel(ctx), []string{sandboxUID})
}

func (m *SandboxManager) hasPausedCheckpointLocked(identity fastletapi.SandboxIdentity) bool {
	for _, task := range m.snapshots {
		if task == nil || task.kind != fastletapi.SnapshotKindCheckpoint || !sameSnapshotSandboxClaim(task.identity.Sandbox, identity) {
			continue
		}
		if task.phase == fastletapi.SnapshotPhaseCreating ||
			task.phase == fastletapi.SnapshotPhasePublishing ||
			task.phase == fastletapi.SnapshotPhaseSucceeded {
			return true
		}
	}
	return false
}

// ListRunningSandboxesForReclaim returns all currently running, non-fenced
// Sandboxes managed by this Fastlet along with their configured memory limit.
func (m *SandboxManager) ListRunningSandboxesForReclaim() []RunningSandboxMemory {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make([]RunningSandboxMemory, 0, len(m.sandboxes))
	for uid, metadata := range m.sandboxes {
		if metadata == nil || metadata.Phase != sandboxStateRunning || metadata.RecoveryRequired || m.hasPausedCheckpointLocked(metadata.Config.Identity) {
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
