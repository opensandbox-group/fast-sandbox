package fastpath

import (
	"context"
	"errors"
	"math"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/lifecycle"
)

func (s *Server) retentionConfig() lifecycle.RetentionConfig {
	return s.Retention.Normalized()
}

func apiPausedRetentionFromProto(policy *fastpathv2.PausedRetentionPolicy) (*apiv1alpha2.PausedRetentionPolicy, error) {
	if policy == nil {
		return nil, nil //nolint:nilnil // Omitted policy selects the cluster default.
	}
	switch policy.Mode {
	case fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_UNSPECIFIED:
		if policy.DurationSeconds != 0 {
			return nil, errors.New("paused_retention.mode is required when duration_seconds is set")
		}
		return nil, nil //nolint:nilnil // Unspecified selects the cluster default.
	case fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_DURATION:
		const maxDurationSeconds = math.MaxInt64 / int64(time.Second)
		if policy.DurationSeconds <= 0 {
			return nil, errors.New("paused_retention.duration_seconds must be positive when mode is DURATION")
		}
		if policy.DurationSeconds > maxDurationSeconds {
			return nil, errors.New("paused_retention.duration_seconds exceeds maximum supported duration")
		}
		return &apiv1alpha2.PausedRetentionPolicy{
			Mode:     apiv1alpha2.PausedRetentionModeDuration,
			Duration: &metav1.Duration{Duration: time.Duration(policy.DurationSeconds) * time.Second},
		}, nil
	case fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_UNLIMITED:
		if policy.DurationSeconds != 0 {
			return nil, errors.New("paused_retention.duration_seconds must be zero when mode is UNLIMITED")
		}
		return &apiv1alpha2.PausedRetentionPolicy{
			Mode: apiv1alpha2.PausedRetentionModeUnlimited,
		}, nil
	default:
		return nil, errors.New("paused_retention.mode is invalid")
	}
}

func protoPausedRetention(policy *apiv1alpha2.PausedRetentionPolicy) *fastpathv2.PausedRetentionPolicy {
	if policy == nil {
		return nil
	}
	switch policy.Mode {
	case apiv1alpha2.PausedRetentionModeDuration:
		var seconds int64
		if policy.Duration != nil {
			seconds = int64(policy.Duration.Duration / time.Second)
		}
		return &fastpathv2.PausedRetentionPolicy{
			Mode:            fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_DURATION,
			DurationSeconds: seconds,
		}
	case apiv1alpha2.PausedRetentionModeUnlimited:
		return &fastpathv2.PausedRetentionPolicy{
			Mode: fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_UNLIMITED,
		}
	default:
		return nil
	}
}

func populateSandboxInfoLifecycle(info *fastpathv2.SandboxInfo, sandbox *apiv1alpha2.Sandbox, cfg lifecycle.RetentionConfig) {
	if info == nil || sandbox == nil {
		return
	}
	info.PausedRetention = protoPausedRetention(lifecycle.EffectivePausedRetention(sandbox, cfg))
	// Desired state (and an unconsumed pause lifecycle record for pending
	// declarative resumes) determines which clock is currently authoritative.
	// Right after ResumeSandbox commits spec.state=Running, status.runtime.state
	// may still read Paused/Publishing until the controller begins restoring,
	// yet the fresh runtime deadline is already active.
	pausedClockActive := sandbox.Spec.State == apiv1alpha2.SandboxStatePaused ||
		sandbox.Annotations[lifecycle.AnnotationPause] != "" ||
		lifecycle.LegacyPausedCheckpoint(sandbox)
	if pausedClockActive {
		info.ExpiresAtUnixSeconds = 0
		if pausedExp := lifecycle.EffectiveExpiration(sandbox, cfg); pausedExp != nil {
			info.PausedExpiresAtUnixSeconds = pausedExp.Unix()
		}
		return
	}
	info.PausedExpiresAtUnixSeconds = 0
	if rtExp := lifecycle.RuntimeExpiration(sandbox); rtExp != nil {
		info.ExpiresAtUnixSeconds = rtExp.Unix()
	}
}

func equalInt64Ptr(a, b *int64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func (s *Server) handleResumeAlreadyRunning(sandbox *apiv1alpha2.Sandbox, request *fastpathv2.ResumeSandboxRequest) (*fastpathv2.ResumeSandboxResponse, error) {
	resume, err := lifecycle.ReadResume(sandbox)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "read resume decision: %v", err)
	}
	if request.RequestId != "" && resume != nil && resume.RequestID == request.RequestId {
		if request.ExpectedGeneration > 0 &&
			sandbox.Generation != request.ExpectedGeneration &&
			resume.PreGeneration != request.ExpectedGeneration {
			return nil, status.Errorf(codes.Aborted, "Sandbox generation changed: expected %d, current %d", request.ExpectedGeneration, sandbox.Generation)
		}
		if request.ExpectedCheckpointId != "" && resume.CheckpointID != request.ExpectedCheckpointId {
			return nil, status.Errorf(codes.Aborted, "checkpoint changed: expected %s, current %s", request.ExpectedCheckpointId, resume.CheckpointID)
		}
		if !equalInt64Ptr(request.ExpiresAtUnixSeconds, resume.ExplicitDeadline) {
			return nil, status.Error(codes.FailedPrecondition, "resume request_id replay does not match the original deadline")
		}
		return &fastpathv2.ResumeSandboxResponse{Sandbox: s.sandboxInfoFromCRD(sandbox), Generation: sandbox.Generation}, nil
	}
	if err := checkExpectedGeneration(sandbox, request.ExpectedGeneration); err != nil {
		return nil, err
	}
	if sandboxExpirationPending(sandbox, s.clockNow(), s.retentionConfig()) {
		return nil, status.Error(codes.FailedPrecondition, "Sandbox desired lifetime expired and cannot be resumed; use resetRevision to start a fresh instance")
	}
	if request.ExpectedCheckpointId != "" {
		if resume == nil || resume.CheckpointID != request.ExpectedCheckpointId {
			currentID := ""
			if resume != nil {
				currentID = resume.CheckpointID
			}
			return nil, status.Errorf(codes.Aborted, "checkpoint changed: expected %s, current %s", request.ExpectedCheckpointId, currentID)
		}
	}
	if request.ExpiresAtUnixSeconds != nil {
		if resume == nil || !equalInt64Ptr(request.ExpiresAtUnixSeconds, resume.ExplicitDeadline) {
			return nil, status.Error(codes.FailedPrecondition, "Sandbox is already Running; use UpdateSandbox to modify expiration")
		}
	}
	return &fastpathv2.ResumeSandboxResponse{Sandbox: s.sandboxInfoFromCRD(sandbox), Generation: sandbox.Generation}, nil
}

func (s *Server) resolveCreatePausedRetention(request *fastpathv2.CreateSandboxRequest) (*apiv1alpha2.PausedRetentionPolicy, error) {
	requested, err := apiPausedRetentionFromProto(request.PausedRetention)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	resolved, err := lifecycle.ResolvePausedRetention(requested, s.retentionConfig())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return resolved, nil
}

func checkUpdatablePausedRetentionRuntimeState(state apiv1alpha2.RuntimeState) error {
	switch state {
	case apiv1alpha2.RuntimeFailed, apiv1alpha2.RuntimeStopped, apiv1alpha2.RuntimeStopping:
		return status.Errorf(codes.FailedPrecondition, "Sandbox runtime is %q and paused_retention cannot be updated; use resetRevision to start a fresh instance", state)
	default:
		return nil
	}
}

func (s *Server) applyPausedRetentionUpdate(sandbox *apiv1alpha2.Sandbox, update *fastpathv2.PausedRetentionPolicy) error {
	if update == nil || update.Mode == fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_UNSPECIFIED {
		return status.Error(codes.InvalidArgument, "paused_retention mode is required (DURATION or UNLIMITED)")
	}
	requested, err := apiPausedRetentionFromProto(update)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	cfg := s.retentionConfig()
	if err := lifecycle.ValidatePausedRetention(requested, cfg); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	if sandbox.DeletionTimestamp != nil {
		return status.Error(codes.FailedPrecondition, "Sandbox is being deleted")
	}
	if lifecycle.PausedExpired(sandbox) {
		return status.Error(codes.FailedPrecondition, "Sandbox paused checkpoint retention has expired; use resetRevision to start a fresh instance")
	}
	if sandbox.Annotations[lifecycle.AnnotationExpiration] != "" {
		return status.Error(codes.FailedPrecondition, "Sandbox lifetime has expired; use resetRevision to start a fresh instance")
	}
	if err := checkUpdatablePausedRetentionRuntimeState(sandbox.Status.Runtime.State); err != nil {
		return err
	}
	// Reject updates during pre-release pause capture so metadata.generation stays
	// stable for FastPath's generation-fenced rollbackPauseState.
	if (sandbox.Spec.State == apiv1alpha2.SandboxStatePaused || sandbox.Annotations[lifecycle.AnnotationPause] != "") &&
		sandbox.Status.Runtime.Checkpoint == nil {
		return status.Error(codes.FailedPrecondition, "Sandbox pause is in progress; retry updating paused_retention after pause completes")
	}
	if err := lifecycle.ApplyPausedRetentionUpdate(sandbox, requested, s.clockNow(), cfg); err != nil {
		if errors.Is(err, lifecycle.ErrExpired) {
			return status.Error(codes.FailedPrecondition, "Sandbox paused checkpoint retention has expired")
		}
		if errors.Is(err, lifecycle.ErrPausedRetentionElapsed) {
			return status.Error(codes.InvalidArgument, err.Error())
		}
		return status.Errorf(codes.Internal, "apply paused_retention update: %v", err)
	}
	return nil
}

func (s *Server) commitResumeSandbox(ctx context.Context, sandbox *apiv1alpha2.Sandbox, request *fastpathv2.ResumeSandboxRequest) (*apiv1alpha2.Sandbox, error) {
	key := client.ObjectKeyFromObject(sandbox)
	var updated apiv1alpha2.Sandbox
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.Sandbox
		if err := s.K8sClient.Get(ctx, key, &current); err != nil {
			return err
		}
		mutated, err := s.applyResumeMutation(ctx, &current, request)
		if err != nil {
			return err
		}
		if mutated {
			if err := s.K8sClient.Update(ctx, &current); err != nil {
				return err
			}
		}
		updated = current
		return nil
	})
	if err != nil {
		if status.Code(err) != codes.Unknown {
			return nil, err
		}
		return nil, grpcKubernetesError(err)
	}
	return &updated, nil
}

func (s *Server) applyResumeMutation(ctx context.Context, current *apiv1alpha2.Sandbox, request *fastpathv2.ResumeSandboxRequest) (bool, error) {
	if err := checkReferenceUID(current, request.Sandbox.ExpectedUid); err != nil {
		return false, err
	}
	now := s.clockNow()
	cfg := s.retentionConfig()
	alreadyRunning, err := validateResumePreconditions(current, request, now, cfg)
	if err != nil {
		return false, err
	}
	if alreadyRunning {
		_, err := s.handleResumeAlreadyRunning(current, request)
		return false, err
	}
	if err := s.applyResumeCheckpointTransition(current, request, now, cfg); err != nil {
		return false, err
	}
	if current.Annotations != nil {
		delete(current.Annotations, assignment.AnnotationPauseFence)
	}
	applyStateTraceAnnotations(ctx, current, apiv1alpha2.SandboxStateRunning)
	return true, nil
}

func checkResumableRuntimeState(state apiv1alpha2.RuntimeState) error {
	switch state {
	case apiv1alpha2.RuntimeFailed, apiv1alpha2.RuntimeStopped, apiv1alpha2.RuntimeStopping:
		return status.Errorf(codes.FailedPrecondition, "Sandbox runtime is %q and cannot be resumed; use resetRevision to start a fresh instance", state)
	default:
		return nil
	}
}

func (s *Server) applyResumeCheckpointTransition(current *apiv1alpha2.Sandbox, request *fastpathv2.ResumeSandboxRequest, now time.Time, cfg lifecycle.RetentionConfig) error {
	if current.Status.Runtime.Checkpoint == nil {
		lifecycle.CancelPreReleasePause(current)
		return nil
	}
	pause, err := lifecycle.ReadPause(current)
	if err != nil {
		return status.Errorf(codes.Internal, "read pause lifecycle record: %v", err)
	}
	deadline, err := lifecycle.ResumeDeadline(current, pause, request.ExpiresAtUnixSeconds, now, cfg)
	if err != nil {
		if errors.Is(err, lifecycle.ErrInvalidResumeDeadline) {
			return status.Error(codes.InvalidArgument, err.Error())
		}
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	if err := lifecycle.AcceptResume(current, pause, request.RequestId, request.ExpiresAtUnixSeconds, deadline); err != nil {
		return status.Errorf(codes.Internal, "record resume decision: %v", err)
	}
	return nil
}
