package sandbox

import (
	"context"
	"errors"
	"fmt"
	"slices"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	dataplane "fast-sandbox/internal/dataplane/contract"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type SandboxMetadata = runtimecontract.Metadata
type RuntimeDriver = runtimecontract.Driver
type RuntimeArtifactCache = runtimecontract.ArtifactCache
type RuntimeResourceRecoverer = runtimecontract.ResourceRecoverer
type RuntimeResourceAdmission = runtimecontract.ResourceAdmission
type RuntimeTerminalFailureHandler = runtimecontract.TerminalFailureHandler
type AccessDescriptorProvider = runtimecontract.AccessDescriptorProvider
type CapabilityReport = runtimecontract.CapabilityReport
type RoutePublication = dataplane.RoutePublication
type RoutePublisher = dataplane.RoutePublisher
type ImageDelivery = runtimecontract.ImageDelivery
type ImageDeliveryStatus = runtimecontract.ImageDeliveryStatus
type CheckpointDelivery = runtimecontract.CheckpointDelivery
type RuntimeSnapshotter = runtimecontract.Snapshotter
type SnapshotResult = runtimecontract.SnapshotResult
type SnapshotPublishingInfo = runtimecontract.SnapshotPublishingInfo
type RuntimeSnapshotInput = runtimecontract.SnapshotInput

const (
	ImageDelivering = runtimecontract.ImageDelivering
	ImageDelivered  = runtimecontract.ImageDelivered
)

var (
	ErrUnsupportedRuntime       = runtimecontract.ErrUnsupportedRuntime
	ErrSandboxNotFound          = runtimecontract.ErrSandboxNotFound
	ErrRuntimeNotInitialized    = runtimecontract.ErrRuntimeNotInitialized
	ErrNetworkUnavailable       = runtimecontract.ErrNetworkUnavailable
	ErrInfraUnavailable         = runtimecontract.ErrInfraUnavailable
	ErrIncompatibleArtifact     = runtimecontract.ErrIncompatibleArtifact
	ErrSandboxProfileMismatch   = runtimecontract.ErrSandboxProfileMismatch
	ErrInvalidConfig            = runtimecontract.ErrInvalidConfig
	ErrImageNotReady            = runtimecontract.ErrImageNotReady
	ErrSnapshotUnsupported      = runtimecontract.ErrSnapshotUnsupported
	ErrInsufficientStorage      = runtimecontract.ErrInsufficientStorage
	ErrLocalArtifactUnavailable = runtimecontract.ErrLocalArtifactUnavailable
)

// Fastlet copies backend facts into its own lifecycle record. During the
// migration the legacy driver continues supplying records for Firecracker.
func metadataFromRuntime(snapshot *runtimecontract.RuntimeSnapshot) *SandboxMetadata {
	return &SandboxMetadata{
		Observation: snapshot.Observation,
		RecoveryRequired: snapshot.RecoveryRequired || snapshot.Observation == runtimecontract.RuntimeUnknown ||
			snapshot.Observation == runtimecontract.RuntimeStarting || snapshot.Observation == runtimecontract.RuntimeExited,
		BootRecoveryPending: snapshot.BootRecoveryPending, Recovered: snapshot.Recovered,
		Config: snapshot.Config, Allocation: snapshot.Allocation,
		ContainerID: snapshot.ContainerID, PID: snapshot.PID, Phase: snapshot.Phase,
		RuntimeMessage: snapshot.RuntimeMessage, CreatedAt: snapshot.CreatedAt,
		UserProcessStartedAt: snapshot.UserProcessStartedAt, UserProcessStartSource: snapshot.UserProcessStartSource,
		InfraServices: slices.Clone(snapshot.InfraServices), InfraDiagnostics: slices.Clone(snapshot.InfraDiagnostics),
	}
}

func (m *SandboxManager) ensureRuntimeSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*SandboxMetadata, error) {
	if m.backend.Runtime == nil {
		return m.legacyRuntime.EnsureSandbox(ctx, input)
	}
	snapshot, err := m.backend.Runtime.EnsureSandbox(ctx, runtimecontract.SpecFromInput(input))
	if err != nil {
		return nil, err
	}
	if snapshot == nil || !runtimecontract.SameSandboxInstance(snapshot.Config.Identity, input.Sandbox.Identity) {
		return nil, runtimecontract.ErrSandboxIdentityMismatch
	}
	if snapshot.Observation == runtimecontract.RuntimeExited || snapshot.Observation == runtimecontract.RuntimeFailed {
		return nil, fmt.Errorf("%w: Sandbox task exited before it became available", runtimecontract.ErrRuntimeCapabilityUnavailable)
	}
	return metadataFromRuntime(snapshot), nil
}

func (m *SandboxManager) inspectRuntimeSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) (*SandboxMetadata, error) {
	if m.backend.Runtime == nil {
		return m.legacyRuntime.InspectSandbox(ctx, identity.SandboxUID)
	}
	snapshot, err := m.backend.Runtime.InspectSandbox(ctx, identity.InstanceRef())
	if err != nil {
		return nil, err
	}
	if snapshot == nil || !runtimecontract.SameSandboxInstance(snapshot.Config.Identity, identity) {
		return nil, runtimecontract.ErrSandboxIdentityMismatch
	}
	return metadataFromRuntime(snapshot), nil
}

func (m *SandboxManager) deleteRuntimeSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	if m.backend.Runtime == nil {
		return m.legacyRuntime.DeleteSandbox(ctx, identity.SandboxUID)
	}
	return m.backend.Runtime.DeleteSandbox(ctx, identity.InstanceRef())
}

func (m *SandboxManager) runtimeRecoveryReconciler() runtimecontract.RecoveryReconciler {
	if m.backend.Runtime != nil {
		return m.backend.Capabilities.LiveRecovery
	}
	reconciler, _ := m.runtime.(runtimecontract.RecoveryReconciler)
	return reconciler
}

func (m *SandboxManager) runtimeAccess(ctx context.Context, identity fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
	if m.backend.Runtime != nil {
		return m.backend.Runtime.GetAccessDescriptor(ctx, identity.InstanceRef())
	}
	provider, ok := m.runtime.(AccessDescriptorProvider)
	if !ok {
		return dataplane.AccessDescriptor{}, fmt.Errorf("runtime does not provide an AccessDescriptor")
	}
	return provider.GetAccessDescriptor(identity.SandboxUID)
}

func (m *SandboxManager) retireRecoveredRuntime(ctx context.Context, metadata *SandboxMetadata) error {
	if metadata == nil {
		return errors.New("runtime recovery cannot retire an owner without metadata")
	}
	if !m.requiresStrictActionHandling(metadata.Config.ActionsAPIVersion) {
		return nil
	}
	if m.actionManager == nil {
		return errors.New("strict Action Handler is unavailable; runtime recovery is blocked")
	}
	return m.actionManager.DeleteOwned(ctx, actionAttachment(metadata))
}

func (m *SandboxManager) checkRuntimeRecoveryReadiness(ctx context.Context) error {
	report := m.runtime.ProbeCapabilities(ctx)
	if report.State != runtimecatalog.CapabilityReady {
		return fmt.Errorf("runtime capability is not ready: %s: %s", report.Reason, report.Message)
	}
	return nil
}

func (m *SandboxManager) recoverRuntimeInventory(ctx context.Context) ([]*SandboxMetadata, error) {
	if m.backend.Runtime == nil {
		return m.recoverLegacyInventory(ctx)
	}
	if err := m.checkRuntimeRecoveryReadiness(ctx); err != nil {
		return nil, err
	}
	inventory, err := m.backend.Runtime.Recover(ctx, func(ctx context.Context, sandbox runtimecontract.RecoveredSandbox) error {
		return m.retireRecoveredRuntime(ctx, &SandboxMetadata{Config: sandbox.Config, Allocation: sandbox.Allocation})
	})
	if err != nil {
		return nil, fmt.Errorf("recover runtime resources: %w", err)
	}
	if !inventory.Complete {
		return nil, errors.New("runtime recovery returned an incomplete inventory")
	}
	managed := make([]*SandboxMetadata, 0, len(inventory.Sandboxes))
	for _, snapshot := range inventory.Sandboxes {
		if snapshot == nil {
			return nil, errors.New("runtime recovery returned an empty Sandbox")
		}
		managed = append(managed, metadataFromRuntime(snapshot))
	}
	return managed, nil
}

func (m *SandboxManager) recoverLegacyInventory(ctx context.Context) ([]*SandboxMetadata, error) {
	managed, err := m.legacyRuntime.ListManagedSandboxes(ctx)
	if err != nil {
		return nil, err
	}
	if err := m.checkRuntimeRecoveryReadiness(ctx); err != nil {
		return nil, err
	}
	recoverer, ok := m.legacyRuntime.(RuntimeResourceRecoverer)
	if !ok {
		return managed, nil
	}
	if err := recoverer.RecoverRuntimeResources(ctx, managed, m.retireRecoveredRuntime); err != nil {
		return nil, fmt.Errorf("recover runtime resources: %w", err)
	}
	managed, err = m.legacyRuntime.ListManagedSandboxes(ctx)
	if err != nil {
		return nil, fmt.Errorf("list Sandboxes after runtime resource recovery: %w", err)
	}
	return managed, nil
}

const runtimeStoppedMessage = "runtime reported stopped"

func backendForNode(node runtimecontract.NodeDriver) (runtimecontract.Backend, RuntimeDriver, error) {
	var backend runtimecontract.Backend
	if provider, ok := node.(interface {
		Backend() runtimecontract.Backend
	}); ok {
		backend = provider.Backend()
	}
	legacy, _ := node.(RuntimeDriver)
	if backend.Runtime == nil && legacy == nil {
		return backend, nil, ErrRuntimeNotInitialized
	}
	return backend, legacy, nil
}

func cacheForBackend(node runtimecontract.NodeDriver, backend runtimecontract.Backend) RuntimeArtifactCache {
	if backend.Runtime != nil {
		return backend.Capabilities.Cache
	}
	cache, _ := node.(RuntimeArtifactCache)
	return cache
}
