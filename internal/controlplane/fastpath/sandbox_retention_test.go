package fastpath

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/lifecycle"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func succeededCheckpointFn(digest string) func(*fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
	return func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
		return &fastletapi.CreateSnapshotResponse{
			Disposition: fastletapi.CreateDispositionCreated,
			Snapshot: &fastletapi.SnapshotStatus{
				SnapshotID:     "snap-" + req.Identity.SnapshotUID,
				Phase:          fastletapi.SnapshotPhaseSucceeded,
				ManifestRef:    "s3://bucket/ckpt/" + digest + "/manifest.json",
				ArtifactDigest: "sha256:" + digest,
				SizeBytes:      1024,
			},
		}, nil
	}
}

func TestCreateSandboxMaterializesAndValidatesPausedRetention(t *testing.T) {
	server, k8sClient, _, _ := newV2Server(t)
	server.Retention = lifecycle.RetentionConfig{
		DefaultPausedRetention:    90 * 24 * time.Hour,
		DefaultPausedRetentionSet: true,
		MaxPausedRetention:        0,
		DefaultResumeTimeout:      30 * time.Minute,
	}

	// Omitted paused_retention materializes 90d default onto Sandbox CR.
	reqDefault := createRequest("ret-default")
	resp, err := server.CreateSandbox(t.Context(), reqDefault)
	require.NoError(t, err)
	require.Equal(t, fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_DURATION, resp.Sandbox.GetPausedRetention().GetMode())
	require.Equal(t, int64((90*24*time.Hour)/time.Second), resp.Sandbox.GetPausedRetention().GetDurationSeconds())
	var stored apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "ret-default"}, &stored))
	require.NotNil(t, stored.Spec.PausedRetention)
	require.Equal(t, apiv1alpha2.PausedRetentionModeDuration, stored.Spec.PausedRetention.Mode)
	require.Equal(t, 90*24*time.Hour, stored.Spec.PausedRetention.Duration.Duration)

	// Replaying same request_id with different paused_retention is AlreadyExists.
	conflictReq := createRequest("ret-default")
	conflictReq.PausedRetention = &fastpathv2.PausedRetentionPolicy{Mode: fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_UNLIMITED}
	_, err = server.CreateSandbox(t.Context(), conflictReq)
	require.Equal(t, codes.AlreadyExists, status.Code(err))

	// Explicit Unlimited succeeds when uncapped.
	reqUnlimited := createRequest("ret-unlimited")
	reqUnlimited.PausedRetention = &fastpathv2.PausedRetentionPolicy{Mode: fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_UNLIMITED}
	resp, err = server.CreateSandbox(t.Context(), reqUnlimited)
	require.NoError(t, err)
	require.Equal(t, fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_UNLIMITED, resp.Sandbox.GetPausedRetention().GetMode())

	// Cluster max cap rejects Unlimited and over-cap durations.
	server.Retention = lifecycle.RetentionConfig{
		DefaultPausedRetention:    7 * 24 * time.Hour,
		DefaultPausedRetentionSet: true,
		MaxPausedRetention:        30 * 24 * time.Hour,
	}
	reqBadUnlimited := createRequest("ret-bad-unlimited")
	reqBadUnlimited.PausedRetention = &fastpathv2.PausedRetentionPolicy{Mode: fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_UNLIMITED}
	_, err = server.CreateSandbox(t.Context(), reqBadUnlimited)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	reqOverCap := createRequest("ret-over-cap")
	reqOverCap.PausedRetention = &fastpathv2.PausedRetentionPolicy{
		Mode:            fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_DURATION,
		DurationSeconds: int64((31 * 24 * time.Hour) / time.Second),
	}
	_, err = server.CreateSandbox(t.Context(), reqOverCap)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestPauseResumeOvernightAcrossRuntimeExpiryAndReplay(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	server, _, _, fastlet := newV2Server(t)
	server.now = func() time.Time { return now }
	server.Retention = lifecycle.RetentionConfig{
		DefaultPausedRetention:    24 * time.Hour,
		DefaultPausedRetentionSet: true,
		DefaultResumeTimeout:      30 * time.Minute,
	}
	fastlet.createSnapFn = succeededCheckpointFn("overnight")

	createReq := createRequest("overnight")
	createReq.ExpiresAtUnixSeconds = now.Add(time.Hour).Unix()
	createReq.PausedRetention = &fastpathv2.PausedRetentionPolicy{
		Mode:            fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_DURATION,
		DurationSeconds: int64((24 * time.Hour) / time.Second),
	}
	created, err := server.CreateSandbox(t.Context(), createReq)
	require.NoError(t, err)
	require.Equal(t, createReq.ExpiresAtUnixSeconds, created.Sandbox.GetExpiresAtUnixSeconds())
	require.Zero(t, created.Sandbox.GetPausedExpiresAtUnixSeconds())

	// Pause 20 minutes into the 1-hour runtime window.
	now = now.Add(20 * time.Minute)
	pauseResp, err := server.PauseSandbox(t.Context(), &fastpathv2.PauseSandboxRequest{
		RequestId: "pause-overnight",
		Sandbox:   expectedReference("overnight", "default"),
	})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_PAUSED, pauseResp.Sandbox.GetRuntime().GetState())
	require.Zero(t, pauseResp.Sandbox.GetExpiresAtUnixSeconds(), "paused Sandbox must not expose stale runtime deadline")
	require.Equal(t, now.Add(24*time.Hour).Unix(), pauseResp.Sandbox.GetPausedExpiresAtUnixSeconds())

	// UpdateSandbox(expireTime) is rejected while Paused.
	_, err = server.UpdateSandbox(t.Context(), &fastpathv2.UpdateSandboxRequest{
		Sandbox: expectedReference("overnight", "default"),
		Update:  &fastpathv2.UpdateSandboxRequest_ExpiresAtUnixSeconds{ExpiresAtUnixSeconds: now.Add(2 * time.Hour).Unix()},
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))

	// Next morning (14h later): past original 1h runtime deadline, inside 24h paused retention.
	now = now.Add(14 * time.Hour)
	getResp, err := server.GetSandbox(t.Context(), &fastpathv2.GetSandboxRequest{Sandbox: expectedReference("overnight", "default")})
	require.NoError(t, err)
	require.Zero(t, getResp.Sandbox.GetExpiresAtUnixSeconds())
	require.Positive(t, getResp.Sandbox.GetPausedExpiresAtUnixSeconds())

	// Explicit invalid deadline rejected without touching Paused state.
	zero := int64(0)
	_, err = server.ResumeSandbox(t.Context(), &fastpathv2.ResumeSandboxRequest{
		Sandbox:              expectedReference("overnight", "default"),
		ExpiresAtUnixSeconds: &zero,
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Resume with explicit 45m deadline commits atomically and supports idempotent replay.
	explicit := now.Add(45 * time.Minute).Unix()
	preGen := getResp.Generation
	ckptID := getResp.Sandbox.GetCheckpoint().GetCheckpointId()
	resumeReq := &fastpathv2.ResumeSandboxRequest{
		RequestId:            "resume-morning",
		Sandbox:              expectedReference("overnight", "default"),
		ExpectedGeneration:   preGen,
		ExpectedCheckpointId: ckptID,
		ExpiresAtUnixSeconds: &explicit,
	}
	resumeResp, err := server.ResumeSandbox(t.Context(), resumeReq)
	require.NoError(t, err)
	require.Equal(t, fastpathv2.SandboxState_SANDBOX_STATE_RUNNING, resumeResp.Sandbox.GetState())
	require.Equal(t, explicit, resumeResp.Sandbox.GetExpiresAtUnixSeconds())
	require.Zero(t, resumeResp.Sandbox.GetPausedExpiresAtUnixSeconds())

	// Replay after clock moves past the original explicit deadline still succeeds idempotently.
	now = time.Unix(explicit, 0).Add(time.Minute)
	replayResp, err := server.ResumeSandbox(t.Context(), resumeReq)
	require.NoError(t, err)
	require.Equal(t, explicit, replayResp.Sandbox.GetExpiresAtUnixSeconds())

	// Replay with mismatched deadline under same request_id is rejected.
	different := now.Add(time.Hour).Unix()
	badReplay := &fastpathv2.ResumeSandboxRequest{
		RequestId:            "resume-morning",
		Sandbox:              expectedReference("overnight", "default"),
		ExpectedGeneration:   preGen,
		ExpectedCheckpointId: ckptID,
		ExpiresAtUnixSeconds: &different,
	}
	_, err = server.ResumeSandbox(t.Context(), badReplay)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}

func TestResumeSandboxOmittedDeadlineUsesClusterDefaultAndRejectsExpiredRetention(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	server, _, _, fastlet := newV2Server(t)
	server.now = func() time.Time { return now }
	server.Retention = lifecycle.RetentionConfig{
		DefaultPausedRetention:    2 * time.Hour,
		DefaultPausedRetentionSet: true,
		DefaultResumeTimeout:      30 * time.Minute,
	}
	fastlet.createSnapFn = succeededCheckpointFn("default-resume")

	// Sandbox A: finite runtime -> omitted resume gets fresh 30m default window.
	reqA := createRequest("sb-default-resume")
	reqA.ExpiresAtUnixSeconds = now.Add(5 * time.Second).Unix()
	_, err := server.CreateSandbox(t.Context(), reqA)
	require.NoError(t, err)

	_, err = server.PauseSandbox(t.Context(), &fastpathv2.PauseSandboxRequest{Sandbox: expectedReference("sb-default-resume", "default")})
	require.NoError(t, err)

	now = now.Add(time.Hour) // Past original 5s deadline, within 2h paused retention.
	resA, err := server.ResumeSandbox(t.Context(), &fastpathv2.ResumeSandboxRequest{Sandbox: expectedReference("sb-default-resume", "default")})
	require.NoError(t, err)
	require.Equal(t, now.Add(30*time.Minute).Unix(), resA.Sandbox.GetExpiresAtUnixSeconds())

	// Sandbox B: paused retention expires -> Resume fails with FailedPrecondition.
	reqB := createRequest("sb-expired-ret")
	reqB.ExpiresAtUnixSeconds = now.Add(time.Minute).Unix()
	_, err = server.CreateSandbox(t.Context(), reqB)
	require.NoError(t, err)

	_, err = server.PauseSandbox(t.Context(), &fastpathv2.PauseSandboxRequest{Sandbox: expectedReference("sb-expired-ret", "default")})
	require.NoError(t, err)

	now = now.Add(2*time.Hour + time.Second)
	_, err = server.ResumeSandbox(t.Context(), &fastpathv2.ResumeSandboxRequest{Sandbox: expectedReference("sb-expired-ret", "default")})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}

func TestPauseSandboxCaptureFailureAppliesOneShotRollbackGrace(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	server, k8sClient, _, fastlet := newV2Server(t)
	server.now = func() time.Time { return now }
	server.Retention = lifecycle.RetentionConfig{
		DefaultPausedRetention:    24 * time.Hour,
		DefaultPausedRetentionSet: true,
		PauseRollbackGrace:        2 * time.Minute,
		PauseRollbackGraceSet:     true,
	}

	req := createRequest("sb-grace")
	req.ExpiresAtUnixSeconds = now.Add(10 * time.Second).Unix()
	_, err := server.CreateSandbox(t.Context(), req)
	require.NoError(t, err)

	// Capture fails 30s after start (past original deadline): rollback grants one-shot 2m grace.
	fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
		now = now.Add(30 * time.Second)
		return &fastletapi.CreateSnapshotResponse{
			Disposition: fastletapi.CreateDispositionCreated,
			Snapshot: &fastletapi.SnapshotStatus{
				SnapshotID: "snap-" + req.Identity.SnapshotUID,
				Phase:      fastletapi.SnapshotPhaseFailed,
				Reason:     "DumpFailed",
				Message:    "simulated dump failure",
			},
		}, nil
	}
	_, err = server.PauseSandbox(t.Context(), &fastpathv2.PauseSandboxRequest{Sandbox: expectedReference("sb-grace", "default")})
	require.Error(t, err)

	var current apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "sb-grace"}, &current))
	require.Equal(t, apiv1alpha2.SandboxStateRunning, current.Spec.State)
	require.NotNil(t, current.Spec.ExpireTime)
	firstGraceDeadline := now.Add(2 * time.Minute)
	require.Equal(t, firstGraceDeadline.UTC(), current.Spec.ExpireTime.UTC())
	require.Equal(t, "true", current.Annotations[lifecycle.AnnotationPauseGraceApplied])

	// Second failure without explicit Renew does NOT extend grace again.
	now = now.Add(time.Minute)
	fastlet.createSnapFn = func(req *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
		now = now.Add(2 * time.Minute)
		return &fastletapi.CreateSnapshotResponse{
			Disposition: fastletapi.CreateDispositionCreated,
			Snapshot: &fastletapi.SnapshotStatus{
				SnapshotID: "snap-" + req.Identity.SnapshotUID,
				Phase:      fastletapi.SnapshotPhaseFailed,
				Reason:     "DumpFailed",
				Message:    "simulated dump failure 2",
			},
		}, nil
	}
	_, err = server.PauseSandbox(t.Context(), &fastpathv2.PauseSandboxRequest{Sandbox: expectedReference("sb-grace", "default")})
	require.Error(t, err)

	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "sb-grace"}, &current))
	require.Equal(t, apiv1alpha2.SandboxStateRunning, current.Spec.State)
	require.Equal(t, firstGraceDeadline.UTC(), current.Spec.ExpireTime.UTC())

	// Explicit UpdateSandbox(expireTime) clears the one-shot grace marker.
	renewed := metav1.NewTime(now.Add(10 * time.Second))
	_, err = server.UpdateSandbox(t.Context(), &fastpathv2.UpdateSandboxRequest{
		Sandbox: expectedReference("sb-grace", "default"),
		Update:  &fastpathv2.UpdateSandboxRequest_ExpiresAtUnixSeconds{ExpiresAtUnixSeconds: renewed.Unix()},
	})
	require.NoError(t, err)
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "sb-grace"}, &current))
	require.Empty(t, current.Annotations[lifecycle.AnnotationPauseGraceApplied])
}

func TestCreateSandboxRejectsOverflowPausedRetentionSeconds(t *testing.T) {
	server, _, _, _ := newV2Server(t)
	server.Retention = lifecycle.RetentionConfig{
		DefaultPausedRetention:    24 * time.Hour,
		DefaultPausedRetentionSet: true,
		MaxPausedRetention:        7 * 24 * time.Hour,
	}
	req := createRequest("sb-overflow")
	req.PausedRetention = &fastpathv2.PausedRetentionPolicy{
		Mode:            fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_DURATION,
		DurationSeconds: 18446744074, // overflows int64(d)*time.Second to ~290ms without upper bound check
	}
	_, err := server.CreateSandbox(t.Context(), req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestSandboxInfoAndUpdateDuringPendingDeclarativeResume(t *testing.T) {
	now := time.Date(2026, time.December, 10, 18, 0, 0, 0, time.UTC)
	server, k8sClient, _, _ := newV2Server(t)
	server.Retention = lifecycle.RetentionConfig{
		DefaultPausedRetention:    24 * time.Hour,
		DefaultPausedRetentionSet: true,
	}
	server.now = func() time.Time { return now }

	origExpire := metav1.NewTime(now.Add(time.Hour))
	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-decl-resume", Namespace: "default", UID: "uid-decl-resume"},
		Spec: apiv1alpha2.SandboxSpec{
			Image:      "alpine:3.19",
			PoolRef:    "pool-a",
			State:      apiv1alpha2.SandboxStateRunning,
			ExpireTime: &origExpire,
		},
	}
	pause, err := lifecycle.AcceptPause(sb, "", now, server.retentionConfig())
	require.NoError(t, err)
	// Declaratively flip spec.state back to Running while AnnotationPause is not yet consumed.
	sb.Spec.State = apiv1alpha2.SandboxStateRunning
	require.NoError(t, k8sClient.Create(t.Context(), sb))

	getResp, err := server.GetSandbox(t.Context(), &fastpathv2.GetSandboxRequest{
		Sandbox: expectedReference("sb-decl-resume", "default"),
	})
	require.NoError(t, err)
	require.Zero(t, getResp.GetSandbox().GetExpiresAtUnixSeconds())
	require.Equal(t, pause.PausedExpireTime.Unix(), getResp.GetSandbox().GetPausedExpiresAtUnixSeconds())

	_, err = server.UpdateSandbox(t.Context(), &fastpathv2.UpdateSandboxRequest{
		Sandbox: expectedReference("sb-decl-resume", "default"),
		Update: &fastpathv2.UpdateSandboxRequest_ExpiresAtUnixSeconds{
			ExpiresAtUnixSeconds: now.Add(2 * time.Hour).Unix(),
		},
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}

func TestResumeSandboxRollbackRestoresPausedLifecycleAndDeadline(t *testing.T) {
	now := time.Date(2026, time.December, 10, 18, 0, 0, 0, time.UTC)
	server, k8sClient, _, fastlet := newV2Server(t)
	server.now = func() time.Time { return now }
	server.Retention = lifecycle.RetentionConfig{
		DefaultPausedRetention:    24 * time.Hour,
		DefaultPausedRetentionSet: true,
		DefaultResumeTimeout:      30 * time.Minute,
	}
	fastlet.createSnapFn = succeededCheckpointFn("rollback-ret")

	req := createRequest("sb-resume-rollback")
	req.ExpiresAtUnixSeconds = now.Add(time.Hour).Unix()
	_, err := server.CreateSandbox(t.Context(), req)
	require.NoError(t, err)

	_, err = server.PauseSandbox(t.Context(), &fastpathv2.PauseSandboxRequest{
		Sandbox: expectedReference("sb-resume-rollback", "default"),
	})
	require.NoError(t, err)

	key := types.NamespacedName{Namespace: "default", Name: "sb-resume-rollback"}
	var pausedBefore apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(t.Context(), key, &pausedBefore))
	origExpire := pausedBefore.Spec.ExpireTime.DeepCopy()
	origPauseAnn := pausedBefore.Annotations[lifecycle.AnnotationPause]
	origPausedExpire := pausedBefore.Status.Runtime.PausedExpireTime.DeepCopy()
	require.NotEmpty(t, origPauseAnn)
	require.NotNil(t, origPausedExpire)

	// Reject resume admission before runtime side effects; rollback must restore
	// spec.state=Paused, original expireTime, AnnotationPause, and clear AnnotationResume.
	fastlet.mu.Lock()
	fastlet.createFailures = map[string]error{
		"10.0.0.1": &fastletapi.CreateCallError{
			Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
			Failure: &fastletapi.FastletError{
				Code:      fastletapi.ErrorCapacityRejected,
				Reason:    fastletapi.AdmissionReasonSlotFull,
				Message:   "no capacity",
				Retryable: true,
			},
		},
	}
	fastlet.mu.Unlock()

	explicit := now.Add(2 * time.Hour).Unix()
	_, err = server.ResumeSandbox(t.Context(), &fastpathv2.ResumeSandboxRequest{
		RequestId:            "req-resume-reject",
		Sandbox:              expectedReference("sb-resume-rollback", "default"),
		ExpiresAtUnixSeconds: &explicit,
	})
	require.Equal(t, codes.ResourceExhausted, status.Code(err))

	var after apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(t.Context(), key, &after))
	require.Equal(t, apiv1alpha2.SandboxStatePaused, after.Spec.State)
	require.Equal(t, origExpire, after.Spec.ExpireTime)
	require.Equal(t, origPauseAnn, after.Annotations[lifecycle.AnnotationPause])
	require.Empty(t, after.Annotations[lifecycle.AnnotationResume])
	require.NotNil(t, after.Status.Runtime.PausedExpireTime)
	require.Equal(t, origPausedExpire.UTC(), after.Status.Runtime.PausedExpireTime.UTC())
}

func TestUpdateSandboxRejectsPausedExpiredSandbox(t *testing.T) {
	now := time.Date(2026, time.December, 10, 18, 0, 0, 0, time.UTC)
	server, k8sClient, _, _ := newV2Server(t)
	server.now = func() time.Time { return now }

	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sb-paused-expired",
			Namespace: "default",
			UID:       "uid-paused-expired",
		},
		Spec: apiv1alpha2.SandboxSpec{
			Image:   "alpine:3.19",
			PoolRef: "pool-a",
			State:   apiv1alpha2.SandboxStateRunning,
		},
	}
	lifecycle.MarkPausedExpired(sb)
	require.NoError(t, k8sClient.Create(t.Context(), sb))

	_, err := server.UpdateSandbox(t.Context(), &fastpathv2.UpdateSandboxRequest{
		Sandbox: expectedReference("sb-paused-expired", "default"),
		Update: &fastpathv2.UpdateSandboxRequest_ExpiresAtUnixSeconds{
			ExpiresAtUnixSeconds: now.Add(time.Hour).Unix(),
		},
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}
