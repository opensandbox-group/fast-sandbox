package sandbox

// legacy_driver_bridge.go is a transitional adapter that wraps a legacy
// runtimecontract.Driver into an FSEP-0006 runtimecontract.Backend + ProbeFunc
// so existing unit tests keep passing without modification.
//
// Production code must never call these constructors. Remove this entire file
// in FSEP-0006 PR-12b once legacy test mocks migrate to Backend.

import (
	"context"
	"fmt"
	"strings"

	dataplane "fast-sandbox/internal/dataplane/contract"
	"fast-sandbox/internal/fastletsettings"
	infracontract "fast-sandbox/internal/infra/contract"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// NewSandboxManager constructs a SandboxManager backed by a legacy Driver.
//
// Deprecated: use NewSandboxManagerWithBackend instead; remove in PR-12b.
func NewSandboxManager(runtime RuntimeDriver) *SandboxManager {
	manager, _ := NewSandboxManagerWithConfig(runtime, SandboxManagerConfig{Capacity: capacityFromEnvironment()})
	return manager
}

// NewSandboxManagerWithConfig adapts a legacy Driver to Backend + ProbeFunc
// and delegates to NewSandboxManagerWithBackend.
//
// Deprecated: use NewSandboxManagerWithBackend instead; remove in PR-12b.
func NewSandboxManagerWithConfig(runtime RuntimeDriver, config SandboxManagerConfig) (*SandboxManager, error) {
	if runtime == nil {
		return nil, ErrRuntimeNotInitialized
	}
	backend, probe := bridgeLegacyDriver(runtime, config)
	return NewSandboxManagerWithBackend(backend, probe, config)
}

func bridgeLegacyDriver(driver RuntimeDriver, config SandboxManagerConfig) (runtimecontract.Backend, runtimecontract.ProbeFunc) {
	adapter := &legacyDriverBackend{driver: driver}
	var caps runtimecontract.Capabilities

	if snapshotter, ok := driver.(RuntimeSnapshotter); ok {
		var checker SnapshotChecker
		if c, ok := driver.(SnapshotChecker); ok {
			checker = c
		}
		caps.Snapshots = &legacySnapshotCapability{snapshotter: snapshotter, checker: checker}
		if capable, ok := driver.(runtimecontract.RootfsOnlySnapshotCapability); ok && capable.SupportsRootfsOnlySnapshots() {
			caps.Node.RootfsOnlySnapshots = true
			if native, ok := driver.(runtimecontract.NativeRootfsOnlySnapshotCapability); ok && native.SupportsNativeRootfsOnlySnapshots() {
				caps.Node.NativeRootfsOnlySnapshots = true
			}
		}
		if localConsume, ok := driver.(runtimecontract.PublishingLocalConsumeCapability); ok && localConsume.SupportsPublishingLocalConsume() {
			caps.Node.PublishingLocalConsume = true
		}
	}
	if capable, ok := driver.(RootfsBootCreateCapability); ok && capable.SupportsRootfsBootCreate() &&
		config.ResourceAdmission != nil && config.ResourceAdmission.Version == fastletsettings.BoundedFirecrackerVersion {
		caps.Node.RootfsBootCreate = true
	}
	if recoverer, ok := driver.(SnapshotPublishRecoverer); ok {
		caps.SnapshotPublishRecovery = recoverer
	}
	if observer, ok := driver.(SnapshotPinObserver); ok {
		caps.SnapshotPins = observer
	}
	if cache, ok := driver.(RuntimeArtifactCache); ok {
		caps.Cache = cache
	}
	if delivery, ok := driver.(ImageDelivery); ok {
		caps.ImageDelivery = delivery
	}
	if delivery, ok := driver.(CheckpointDelivery); ok {
		caps.CheckpointDelivery = delivery
	}
	if provider, ok := driver.(AccessDescriptorProvider); ok {
		caps.Access = &legacyAccessProvider{provider: provider}
	}
	if admission, ok := driver.(RuntimeResourceAdmission); ok {
		caps.ResourceAdmission = admission
	}
	if reconciler, ok := driver.(runtimecontract.RecoveryReconciler); ok {
		caps.LiveRecovery = reconciler
	}
	if handler, ok := driver.(RuntimeTerminalFailureHandler); ok {
		caps.TerminalFailure = handler
	}

	return runtimecontract.Backend{
		Runtime:      adapter,
		Capabilities: caps,
	}, driver.ProbeCapabilities
}

type legacyDriverBackend struct {
	driver RuntimeDriver
}

func (b *legacyDriverBackend) EnsureSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
	metadata, err := b.driver.EnsureSandbox(ctx, input)
	if err != nil {
		return nil, err
	}
	return b.sandboxFromMetadata(metadata), nil
}

func (b *legacyDriverBackend) InspectSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
	metadata, err := b.driver.InspectSandbox(ctx, identity.SandboxUID)
	if err != nil {
		return nil, err
	}
	return b.sandboxFromMetadata(metadata), nil
}

func (b *legacyDriverBackend) DeleteSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	return b.driver.DeleteSandbox(ctx, identity.SandboxUID)
}

func (b *legacyDriverBackend) ListSandboxes(ctx context.Context) ([]*runtimecontract.Sandbox, error) {
	managed, err := b.driver.ListManagedSandboxes(ctx)
	if err != nil {
		return nil, err
	}
	return b.projectList(managed), nil
}

func (b *legacyDriverBackend) Recover(ctx context.Context, retireOwner runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error) {
	managed, err := b.driver.ListManagedSandboxes(ctx)
	if err != nil {
		return nil, err
	}
	if recoverer, ok := b.driver.(RuntimeResourceRecoverer); ok {
		var legacyRetire runtimecontract.ResourceRecoveryOwnerRetirer
		if retireOwner != nil {
			legacyRetire = func(retireCtx context.Context, metadata *SandboxMetadata) error {
				return retireOwner(retireCtx, b.sandboxFromMetadata(metadata))
			}
		}
		if err := recoverer.RecoverRuntimeResources(ctx, managed, legacyRetire); err != nil {
			return nil, fmt.Errorf("recover runtime resources: %w", err)
		}
		managed, err = b.driver.ListManagedSandboxes(ctx)
		if err != nil {
			return nil, fmt.Errorf("list Sandboxes after runtime resource recovery: %w", err)
		}
	}
	return b.projectList(managed), nil
}

func (b *legacyDriverBackend) projectList(managed []*SandboxMetadata) []*runtimecontract.Sandbox {
	sandboxes := make([]*runtimecontract.Sandbox, 0, len(managed))
	for _, meta := range managed {
		if meta == nil {
			continue
		}
		sandboxes = append(sandboxes, b.sandboxFromMetadata(meta))
	}
	return sandboxes
}

func (b *legacyDriverBackend) sandboxFromMetadata(meta *SandboxMetadata) *runtimecontract.Sandbox {
	if meta == nil {
		return nil
	}
	sb := &runtimecontract.Sandbox{
		Config:                 meta.Config,
		Allocation:             meta.Allocation,
		Observation:            b.observationFromMetadata(meta),
		RecoveryRequired:       meta.RecoveryRequired,
		BootRecoveryPending:    meta.BootRecoveryPending,
		Recovered:              meta.Recovered,
		ContainerID:            meta.ContainerID,
		PID:                    meta.PID,
		CreatedAt:              meta.CreatedAt,
		UserProcessStartedAt:   meta.UserProcessStartedAt,
		UserProcessStartSource: meta.UserProcessStartSource,
	}
	if len(meta.InfraServices) > 0 {
		sb.InfraServices = append([]infracontract.ServiceEndpoint(nil), meta.InfraServices...)
	}
	if len(meta.InfraDiagnostics) > 0 {
		sb.InfraDiagnostics = append([]infracontract.ComponentDiagnostic(nil), meta.InfraDiagnostics...)
	}
	return sb
}

func (b *legacyDriverBackend) observationFromMetadata(meta *SandboxMetadata) runtimecontract.RuntimeObservation {
	phase := strings.TrimSpace(meta.Phase)
	message := meta.RuntimeMessage
	if message == "" {
		message = phase
	}
	switch {
	case phase == sandboxStateRuntimeFailed:
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationTerminalFailed,
			Message: meta.RuntimeMessage,
		}
	case strings.EqualFold(phase, "stopped"):
		if checker, ok := b.driver.(interface{ SandboxRuntimeExited(string) bool }); ok {
			if checker.SandboxRuntimeExited(meta.Config.Identity.SandboxUID) {
				msg := meta.RuntimeMessage
				if msg == "" {
					msg = "runtime reported stopped and its dedicated cgroup is empty"
				}
				return runtimecontract.RuntimeObservation{
					State:   runtimecontract.ObservationExitedConfirmed,
					Message: msg,
				}
			}
			return runtimecontract.RuntimeObservation{
				State:   runtimecontract.ObservationUnknown,
				Message: message,
			}
		}
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationExitedConfirmed,
			Message: message,
		}
	case strings.EqualFold(phase, "running"):
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationRunningVerified,
			Message: message,
		}
	case strings.EqualFold(phase, "created") || phase == sandboxStateCreating:
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationStarting,
			Message: message,
		}
	default:
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationUnknown,
			Message: message,
		}
	}
}

type legacyAccessProvider struct {
	provider AccessDescriptorProvider
}

func (p *legacyAccessProvider) GetAccessDescriptor(_ context.Context, identity fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
	return p.provider.GetAccessDescriptor(identity.SandboxUID)
}

type legacySnapshotCapability struct {
	snapshotter RuntimeSnapshotter
	checker     SnapshotChecker
}

func (s *legacySnapshotCapability) CreateSnapshot(ctx context.Context, input *RuntimeSnapshotInput) (*SnapshotResult, error) {
	return s.snapshotter.CreateSnapshot(ctx, input)
}

func (s *legacySnapshotCapability) DeleteSnapshot(ctx context.Context, snapshotID string) error {
	return s.snapshotter.DeleteSnapshot(ctx, snapshotID)
}

func (s *legacySnapshotCapability) CheckSnapshot(ctx context.Context, input *RuntimeSnapshotInput) error {
	if s.checker == nil {
		return nil
	}
	return s.checker.CheckSnapshot(ctx, input)
}
