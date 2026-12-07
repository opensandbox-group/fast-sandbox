package directvm

import (
	"context"
	"errors"
	"fmt"
	"time"

	"fast-sandbox/internal/observability"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type BootArtifact[Publication any] struct {
	Publication    Publication
	StagingDir     string
	SizeBytes      int64
	ResourceLimits *fastletapi.SandboxResourceVector
}

// SnapshotEngine stages a complete artifact after restoring the source VM
// from its capture fence. The engine owns quiescence and capture recovery.
type SnapshotEngine[Publication any] interface {
	PrepareCapture(context.Context, *runtimecontract.SnapshotInput) error
	Capture(context.Context, *runtimecontract.SnapshotInput, CaptureWindow) (BootArtifact[Publication], error)
}

type SnapshotPublisher[Publication any] interface {
	PublishTemplate(context.Context, *runtimecontract.SnapshotInput, BootArtifact[Publication]) (*runtimecontract.SnapshotResult, error)
	PublishCheckpoint(context.Context, *runtimecontract.SnapshotInput, BootArtifact[Publication]) (*runtimecontract.SnapshotResult, error)
}

type CaptureFence struct {
	OperationID string                  `json:"operationID"`
	Mode        fastletapi.SnapshotMode `json:"mode"`
}

type CaptureVerdict uint8

const (
	CaptureUnresolved CaptureVerdict = iota
	SourceRecovered
	SourceExited
)

// CaptureRecovery supplies engine evidence for the exact attempt and operation.
// LegacyCaptureFence reads pre-upgrade evidence when the instance has no fence.
type CaptureRecovery[Record OwnedInstance] interface {
	LegacyCaptureFence(context.Context, Record) (CaptureFence, error)
	AbandonPreviousCapture(context.Context, Record) (bool, error)
	DiscardRecoveredStaging(context.Context, Record)
	ResolveCapture(context.Context, Record, CaptureFence) (CaptureVerdict, error)
	InspectCaptureSource(context.Context, Record) (VMObservation, error)
}

var ErrCaptureFenced = errors.New("capture fence requires reconciliation")

type CaptureSource interface {
	CheckCaptureTarget(context.Context, *runtimecontract.SnapshotInput) (fastletapi.RuntimeSandboxConfig, error)
	RunCapture(context.Context, *runtimecontract.SnapshotInput, CapturePreparation, CaptureStep) error
}

type CapturePreparation func(context.Context, *runtimecontract.SnapshotInput, fastletapi.RuntimeSandboxConfig) error

// CaptureWindow controls access to the source while its lifecycle lock pins local staging inputs.
// The engine enters immediately before quiescing and releases as soon as the source is safe.
type CaptureWindow interface {
	Enter(context.Context) error
	Release(context.Context) error
}
type CaptureStep func(context.Context, *runtimecontract.SnapshotInput, CaptureWindow) error

// SnapshotControl handles backend-specific admission and local artifact cleanup.
type SnapshotControl interface {
	CheckSnapshotBacking(context.Context, *runtimecontract.SnapshotInput, fastletapi.RuntimeSandboxConfig) error
	DeleteSnapshot(context.Context, string) error
}

type Snapshots[Publication any] struct {
	Source    CaptureSource
	Engine    SnapshotEngine[Publication]
	Publisher SnapshotPublisher[Publication]
	Control   SnapshotControl
}

func (s Snapshots[P]) CheckSnapshot(ctx context.Context, input *runtimecontract.SnapshotInput) error {
	config, err := s.Source.CheckCaptureTarget(ctx, input)
	if err != nil {
		return err
	}
	return s.Control.CheckSnapshotBacking(ctx, input, config)
}

func (s Snapshots[P]) DeleteSnapshot(ctx context.Context, id string) error {
	return s.Control.DeleteSnapshot(ctx, id)
}

// Capture publishes only after the coordinator has verified the source outcome
// and released its lifecycle lock.
func (s Snapshots[P]) CreateSnapshot(ctx context.Context, input *runtimecontract.SnapshotInput) (*runtimecontract.SnapshotResult, error) {
	if err := validateCapture(input); err != nil {
		return nil, err
	}
	if input.Identity == nil {
		return nil, runtimecontract.ErrInvalidConfig
	}
	id := *input.Identity
	ctx = observability.WithIdentity(ctx, observability.Identity{
		Namespace: id.Namespace, SandboxName: id.Name, SandboxUID: id.SandboxUID,
		FastletPodUID: id.FastletPodUID, InstanceGeneration: id.InstanceGeneration,
		AssignmentAttempt: id.AssignmentAttempt, RouteGeneration: id.RouteGeneration,
	})
	prepare := func(ctx context.Context, exact *runtimecontract.SnapshotInput, config fastletapi.RuntimeSandboxConfig) error {
		if err := s.Control.CheckSnapshotBacking(ctx, exact, config); err != nil {
			return err
		}
		return s.Engine.PrepareCapture(ctx, exact)
	}
	var artifact BootArtifact[P]
	err := s.Source.RunCapture(ctx, input, prepare, func(ctx context.Context, exact *runtimecontract.SnapshotInput, window CaptureWindow) error {
		var err error
		artifact, err = s.Engine.Capture(ctx, exact, window)
		return err
	})
	if err != nil {
		return nil, err
	}
	var result *runtimecontract.SnapshotResult
	if input.Kind == fastletapi.SnapshotKindCheckpoint {
		result, err = s.Publisher.PublishCheckpoint(ctx, input, artifact)
	} else {
		result, err = s.Publisher.PublishTemplate(ctx, input, artifact)
	}
	if err == nil && result != nil && result.ResourceLimits == nil {
		result.ResourceLimits = artifact.ResourceLimits
	}
	return result, err
}

func validateCapture(input *runtimecontract.SnapshotInput) error {
	if input == nil || input.SandboxID == "" || input.SnapshotID == "" {
		return runtimecontract.ErrInvalidConfig
	}
	switch fastletapi.NormalizeSnapshotMode(input.Mode) {
	case fastletapi.SnapshotModeFull, fastletapi.SnapshotModeRootfsOnly:
	default:
		return fmt.Errorf("%w: unknown snapshot mode", runtimecontract.ErrInvalidConfig)
	}
	switch input.Kind {
	case "", fastletapi.SnapshotKindTemplate:
	case fastletapi.SnapshotKindCheckpoint:
		if input.TemplateName != "" {
			return fmt.Errorf("%w: templateName must be empty for checkpoints", runtimecontract.ErrInvalidConfig)
		}
		if fastletapi.NormalizeSnapshotMode(input.Mode) == fastletapi.SnapshotModeRootfsOnly {
			return fmt.Errorf("%w: checkpoints require full VM state", runtimecontract.ErrInvalidConfig)
		}
	default:
		return fmt.Errorf("%w: unknown snapshot kind", runtimecontract.ErrInvalidConfig)
	}
	return nil
}

// CheckCaptureTarget checks the source before Fastlet registers its worker.
// RunCapture repeats the check under the attempt lock before preparation.
func (d *DirectVM[Record, BootInputs]) CheckCaptureTarget(ctx context.Context, input *runtimecontract.SnapshotInput) (fastletapi.RuntimeSandboxConfig, error) {
	if err := d.validateCaptureTarget(input); err != nil {
		return fastletapi.RuntimeSandboxConfig{}, err
	}
	record, err := d.findCaptureTarget(ctx, *input.Identity)
	if err != nil {
		return fastletapi.RuntimeSandboxConfig{}, err
	}
	return record.Lifecycle().Config, nil
}

func (d *DirectVM[Record, BootInputs]) validateCaptureTarget(input *runtimecontract.SnapshotInput) error {
	if d.Capture == nil || input == nil || input.Identity == nil || input.SandboxID == "" ||
		input.Identity.SandboxUID != input.SandboxID || input.SnapshotID == "" {
		return runtimecontract.ErrInvalidConfig
	}
	return nil
}

func (d *DirectVM[Record, BootInputs]) findCaptureTarget(ctx context.Context, identity fastletapi.SandboxIdentity) (Record, error) {
	record, err := d.Instances.FindExact(ctx, identity)
	if err != nil {
		return record, err
	}
	if err := d.CheckCaptureFence(ctx, record); err != nil {
		return record, fmt.Errorf("%w: %w", runtimecontract.ErrRuntimeCapabilityUnavailable, err)
	}
	observation, err := d.observeUnfenced(ctx, record)
	if err != nil {
		return record, err
	}
	if observation.Observation != runtimecontract.RuntimeRunning || observation.RecoveryRequired {
		return record, fmt.Errorf("%w: Sandbox does not have a verified, unfenced VMM", runtimecontract.ErrRuntimeCapabilityUnavailable)
	}
	return record, nil
}

// RunCapture revalidates the source before preparing and fencing the attempt.
// The source can recover independently of staging or publication.
func (d *DirectVM[Record, BootInputs]) RunCapture(ctx context.Context, input *runtimecontract.SnapshotInput, prepare CapturePreparation, stage CaptureStep) error {
	if err := d.validateCaptureTarget(input); err != nil {
		return err
	}
	identity := *input.Identity
	unlock, err := d.Instances.LockLifecycle(ctx, identity)
	if err != nil {
		return err
	}
	defer unlock()
	record, err := d.findCaptureTarget(ctx, identity)
	if err != nil {
		return err
	}
	if prepare != nil {
		if err := prepare(ctx, input, record.Lifecycle().Config); err != nil {
			return err
		}
	}
	window := &captureWindow[Record, BootInputs]{vm: d, identity: identity, input: input,
		fence: CaptureFence{OperationID: input.SnapshotID, Mode: fastletapi.NormalizeSnapshotMode(input.Mode)}}
	stageErr := stage(ctx, input, window)
	if !window.entered {
		if stageErr != nil {
			return stageErr
		}
		return errors.New("capture completed without fencing the source")
	}
	if window.closed {
		return stageErr
	}
	recoveryCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	return errors.Join(stageErr, window.Release(recoveryCtx))
}

type captureWindow[R OwnedInstance, B any] struct {
	vm              *DirectVM[R, B]
	identity        fastletapi.SandboxIdentity
	input           *runtimecontract.SnapshotInput
	fence           CaptureFence
	entered, closed bool
}

func (w *captureWindow[R, B]) Enter(ctx context.Context) error {
	if w.entered {
		return ErrCaptureFenced
	}
	record, err := w.vm.findCaptureTarget(ctx, w.identity)
	if err != nil {
		return err
	}
	if w.input.SuspendSource != nil {
		if err := w.input.SuspendSource(ctx); err != nil {
			return err
		}
	}
	record.Lifecycle().CaptureFence = &w.fence
	// A lost commit response is reconciled from disk by RunCapture.
	w.entered = true
	return w.vm.Instances.Commit(ctx, record)
}

func (w *captureWindow[R, B]) Release(ctx context.Context) error {
	if !w.entered || w.closed {
		return ErrCaptureFenced
	}
	record, err := w.vm.Instances.FindExact(ctx, w.identity)
	if err != nil {
		return err
	}
	current := record.Lifecycle().CaptureFence
	if current == nil || *current != w.fence {
		return ErrCaptureFenced
	}
	verdict, err := w.vm.resolveCapture(ctx, record, w.fence)
	if err != nil {
		return err
	}
	w.closed = true
	if verdict != SourceRecovered {
		return errors.New("capture source exited before publication")
	}
	if w.input.SourceReleased != nil {
		w.input.SourceReleased()
	}
	return nil
}

func (d *DirectVM[Record, BootInputs]) captureFence(ctx context.Context, record Record) (CaptureFence, error) {
	if fence := record.Lifecycle().CaptureFence; fence != nil {
		if fence.OperationID == "" {
			return CaptureFence{}, errors.New("persisted capture fence has no operation ID")
		}
		return *fence, nil
	}
	if d.Capture == nil {
		return CaptureFence{}, nil
	}
	return d.Capture.LegacyCaptureFence(ctx, record)
}

// CheckCaptureFence is also used by Ensure while it holds the instance lock.
func (d *DirectVM[Record, BootInputs]) CheckCaptureFence(ctx context.Context, record Record) error {
	if fence, err := d.captureFence(ctx, record); fence.OperationID != "" || err != nil {
		return errors.Join(ErrCaptureFenced, err)
	}
	return nil
}

// ReconcileCaptureLocked lets live reconciliation use the same boundary as
// startup recovery. The caller holds the matching instance lock.
func (d *DirectVM[Record, BootInputs]) ReconcileCaptureLocked(ctx context.Context, record Record) (bool, error) {
	fence, err := d.captureFence(ctx, record)
	if err != nil || fence.OperationID == "" {
		return false, err
	}
	_, err = d.reconcileCapture(ctx, record)
	return true, err
}

// RecordCaptureExitLocked is also used for a previous Pod after node cleanup
// has verified absence. That path never signals the previous Pod's process.
func (d *DirectVM[Record, BootInputs]) RecordCaptureExitLocked(ctx context.Context, record Record, message string) error {
	state := record.Lifecycle()
	d.Engine.ClearRuntimeHandles(record)
	state.Phase = Failed
	state.FailureMessage = message
	state.CaptureFence = nil
	return d.Instances.Commit(ctx, record)
}

// reconcileCapture runs under the lifecycle lock and imports a legacy fence
// before taking any recovery action on it.
func (d *DirectVM[Record, BootInputs]) reconcileCapture(ctx context.Context, record Record) (CaptureVerdict, error) {
	fence, err := d.captureFence(ctx, record)
	if err != nil {
		return CaptureUnresolved, fmt.Errorf("read capture fence: %w", err)
	}
	if fence.OperationID == "" {
		return SourceRecovered, nil
	}
	if record.Lifecycle().CaptureFence == nil {
		record.Lifecycle().CaptureFence = &fence
		if err := d.Instances.Commit(ctx, record); err != nil {
			return CaptureUnresolved, err
		}
	}
	return d.resolveCapture(ctx, record, fence)
}

func (d *DirectVM[Record, BootInputs]) resolveCapture(ctx context.Context, record Record, fence CaptureFence) (CaptureVerdict, error) {
	if d.Capture == nil {
		return CaptureUnresolved, ErrCaptureFenced
	}
	verdict, err := d.Capture.ResolveCapture(ctx, record, fence)
	if err != nil {
		return CaptureUnresolved, errors.Join(ErrCaptureFenced, err)
	}
	state := record.Lifecycle()
	switch verdict {
	case SourceRecovered:
		observation, err := d.Capture.InspectCaptureSource(ctx, record)
		if err != nil || observation.State != runtimecontract.RuntimeRunning || !observation.BootVerified {
			return CaptureUnresolved, errors.Join(ErrCaptureFenced, err)
		}
	case SourceExited:
		if err := d.RecordCaptureExitLocked(ctx, record, "capture source exited"); err != nil {
			return CaptureUnresolved, err
		}
		return verdict, nil
	default:
		return CaptureUnresolved, ErrCaptureFenced
	}
	state.CaptureFence = nil
	if err := d.Instances.Commit(ctx, record); err != nil {
		return CaptureUnresolved, err
	}
	return verdict, nil
}
