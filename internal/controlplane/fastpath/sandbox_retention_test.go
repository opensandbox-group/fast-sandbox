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
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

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
	now := time.Now().UTC().Truncate(time.Second)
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
	now := time.Now().UTC().Truncate(time.Second)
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
	now := time.Now().UTC().Truncate(time.Second)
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

	_, err = server.UpdateSandbox(t.Context(), &fastpathv2.UpdateSandboxRequest{
		Sandbox: expectedReference("sb-paused-expired", "default"),
		Update: &fastpathv2.UpdateSandboxRequest_PausedRetention{
			PausedRetention: &fastpathv2.PausedRetentionPolicy{
				Mode:            fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_DURATION,
				DurationSeconds: int64((48 * time.Hour) / time.Second),
			},
		},
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}

func TestUpdateSandboxPausedRetention(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	server, k8sClient, _, fastlet := newV2Server(t)
	server.now = func() time.Time { return now }
	server.Retention = lifecycle.RetentionConfig{
		DefaultPausedRetention:    24 * time.Hour,
		DefaultPausedRetentionSet: true,
		MaxPausedRetention:        7 * 24 * time.Hour,
		DefaultResumeTimeout:      30 * time.Minute,
	}
	fastlet.createSnapFn = succeededCheckpointFn("mut-ret")

	req := createRequest("sb-mut-ret")
	req.ExpiresAtUnixSeconds = now.Add(time.Hour).Unix()
	createResp, err := server.CreateSandbox(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, int64((24*time.Hour)/time.Second), createResp.GetSandbox().GetPausedRetention().GetDurationSeconds())

	// Reject UNSPECIFIED and over-cap policies.
	_, err = server.UpdateSandbox(t.Context(), &fastpathv2.UpdateSandboxRequest{
		Sandbox: expectedReference("sb-mut-ret", "default"),
		Update: &fastpathv2.UpdateSandboxRequest_PausedRetention{
			PausedRetention: &fastpathv2.PausedRetentionPolicy{
				Mode: fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_UNSPECIFIED,
			},
		},
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	_, err = server.UpdateSandbox(t.Context(), &fastpathv2.UpdateSandboxRequest{
		Sandbox: expectedReference("sb-mut-ret", "default"),
		Update: &fastpathv2.UpdateSandboxRequest_PausedRetention{
			PausedRetention: &fastpathv2.PausedRetentionPolicy{
				Mode: fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_UNLIMITED,
			},
		},
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	_, err = server.UpdateSandbox(t.Context(), &fastpathv2.UpdateSandboxRequest{
		Sandbox: expectedReference("sb-mut-ret", "default"),
		Update: &fastpathv2.UpdateSandboxRequest_PausedRetention{
			PausedRetention: &fastpathv2.PausedRetentionPolicy{
				Mode:            fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_DURATION,
				DurationSeconds: int64((30 * 24 * time.Hour) / time.Second),
			},
		},
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Update while Running to 48h and verify subsequent Pause uses 48h.
	_, err = server.UpdateSandbox(t.Context(), &fastpathv2.UpdateSandboxRequest{
		Sandbox: expectedReference("sb-mut-ret", "default"),
		Update: &fastpathv2.UpdateSandboxRequest_PausedRetention{
			PausedRetention: &fastpathv2.PausedRetentionPolicy{
				Mode:            fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_DURATION,
				DurationSeconds: int64((48 * time.Hour) / time.Second),
			},
		},
	})
	require.NoError(t, err)

	pauseAt := now.Add(5 * time.Minute)
	server.now = func() time.Time { return pauseAt }
	pauseResp, err := server.PauseSandbox(t.Context(), &fastpathv2.PauseSandboxRequest{
		Sandbox: expectedReference("sb-mut-ret", "default"),
	})
	require.NoError(t, err)
	require.Equal(t, pauseAt.Add(48*time.Hour).Unix(), pauseResp.GetSandbox().GetPausedExpiresAtUnixSeconds())

	key := types.NamespacedName{Namespace: "default", Name: "sb-mut-ret"}
	var pausedBefore apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(t.Context(), key, &pausedBefore))
	origPauseID := lifecycle.PauseID(&pausedBefore)
	require.NotEmpty(t, origPauseID)

	// Advance 10h into pause; extend to 72h and verify GetSandbox immediately returns pauseAt + 72h.
	server.now = func() time.Time { return pauseAt.Add(10 * time.Hour) }
	_, err = server.UpdateSandbox(t.Context(), &fastpathv2.UpdateSandboxRequest{
		Sandbox: expectedReference("sb-mut-ret", "default"),
		Update: &fastpathv2.UpdateSandboxRequest_PausedRetention{
			PausedRetention: &fastpathv2.PausedRetentionPolicy{
				Mode:            fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_DURATION,
				DurationSeconds: int64((72 * time.Hour) / time.Second),
			},
		},
	})
	require.NoError(t, err)

	getResp, err := server.GetSandbox(t.Context(), &fastpathv2.GetSandboxRequest{
		Sandbox: expectedReference("sb-mut-ret", "default"),
	})
	require.NoError(t, err)
	require.Equal(t, int64((72*time.Hour)/time.Second), getResp.GetSandbox().GetPausedRetention().GetDurationSeconds())
	require.Equal(t, pauseAt.Add(72*time.Hour).Unix(), getResp.GetSandbox().GetPausedExpiresAtUnixSeconds())

	var pausedAfter apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(t.Context(), key, &pausedAfter))
	require.Equal(t, origPauseID, lifecycle.PauseID(&pausedAfter))

	// Shorten below elapsed 10h fails fast with InvalidArgument.
	_, err = server.UpdateSandbox(t.Context(), &fastpathv2.UpdateSandboxRequest{
		Sandbox: expectedReference("sb-mut-ret", "default"),
		Update: &fastpathv2.UpdateSandboxRequest_PausedRetention{
			PausedRetention: &fastpathv2.PausedRetentionPolicy{
				Mode:            fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_DURATION,
				DurationSeconds: int64((8 * time.Hour) / time.Second),
			},
		},
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// Anti-resurrection: once pauseAt + 72h has elapsed (before reconciler expires it), update is rejected.
	server.now = func() time.Time { return pauseAt.Add(72 * time.Hour) }
	_, err = server.UpdateSandbox(t.Context(), &fastpathv2.UpdateSandboxRequest{
		Sandbox: expectedReference("sb-mut-ret", "default"),
		Update: &fastpathv2.UpdateSandboxRequest_PausedRetention{
			PausedRetention: &fastpathv2.PausedRetentionPolicy{
				Mode:            fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_DURATION,
				DurationSeconds: int64((96 * time.Hour) / time.Second),
			},
		},
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}

func TestUpdateSandboxPausedRetentionRejectsTerminalAndDeleting(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	server, k8sClient, _, _ := newV2Server(t)
	server.now = func() time.Time { return now }

	for _, tc := range []struct {
		name  string
		state apiv1alpha2.RuntimeState
	}{
		{name: "sb-stopped", state: apiv1alpha2.RuntimeStopped},
		{name: "sb-failed", state: apiv1alpha2.RuntimeFailed},
		{name: "sb-stopping", state: apiv1alpha2.RuntimeStopping},
	} {
		sb := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: tc.name, Namespace: "default", UID: types.UID("uid-" + tc.name)},
			Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:3.19", PoolRef: "pool-a", State: apiv1alpha2.SandboxStateRunning},
			Status:     apiv1alpha2.SandboxStatus{Runtime: apiv1alpha2.RuntimeStatus{State: tc.state}},
		}
		require.NoError(t, k8sClient.Create(t.Context(), sb))

		_, err := server.UpdateSandbox(t.Context(), &fastpathv2.UpdateSandboxRequest{
			Sandbox: expectedReference(tc.name, "default"),
			Update: &fastpathv2.UpdateSandboxRequest_PausedRetention{
				PausedRetention: &fastpathv2.PausedRetentionPolicy{
					Mode:            fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_DURATION,
					DurationSeconds: 3600,
				},
			},
		})
		require.Equal(t, codes.FailedPrecondition, status.Code(err), tc.name)
	}
}

func TestUpdateSandboxPausedRetentionRejectsPreReleasePausingAndAllowsPublishing(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	server, k8sClient, _, _ := newV2Server(t)
	server.now = func() time.Time { return now }
	cfg := lifecycle.RetentionConfig{
		DefaultPausedRetention:    24 * time.Hour,
		DefaultPausedRetentionSet: true,
	}
	server.Retention = cfg

	// Pre-release Pausing (AnnotationPause present, Checkpoint == nil) must be rejected
	// so metadata.generation stays stable for FastPath rollbackPauseState.
	pausing := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-pre-release-pausing", Namespace: "default", UID: "uid-pre-release-pausing"},
		Spec: apiv1alpha2.SandboxSpec{
			Image:   "alpine:3.19",
			PoolRef: "pool-a",
			State:   apiv1alpha2.SandboxStateRunning,
			PausedRetention: &apiv1alpha2.PausedRetentionPolicy{
				Mode:     apiv1alpha2.PausedRetentionModeDuration,
				Duration: &metav1.Duration{Duration: 24 * time.Hour},
			},
		},
		Status: apiv1alpha2.SandboxStatus{
			Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePausing},
		},
	}
	_, err := lifecycle.AcceptPause(pausing, "pause-req-1", now, cfg)
	require.NoError(t, err)
	origPauseAnn := pausing.Annotations[lifecycle.AnnotationPause]
	require.NoError(t, k8sClient.Create(t.Context(), pausing))

	_, err = server.UpdateSandbox(t.Context(), &fastpathv2.UpdateSandboxRequest{
		Sandbox: expectedReference("sb-pre-release-pausing", "default"),
		Update: &fastpathv2.UpdateSandboxRequest_PausedRetention{
			PausedRetention: &fastpathv2.PausedRetentionPolicy{
				Mode:            fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_DURATION,
				DurationSeconds: int64((48 * time.Hour) / time.Second),
			},
		},
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))

	var afterPausing apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(t.Context(), types.NamespacedName{Namespace: "default", Name: "sb-pre-release-pausing"}, &afterPausing))
	require.Equal(t, 24*time.Hour, afterPausing.Spec.PausedRetention.Duration.Duration)
	require.Equal(t, origPauseAnn, afterPausing.Annotations[lifecycle.AnnotationPause])

	// Once a checkpoint is persisted (Publishing), updating paused_retention is allowed.
	afterPausing.Status.Runtime.State = apiv1alpha2.RuntimePublishing
	afterPausing.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
		CheckpointID: "ckpt-pub-1",
		ManifestRef:  "s3://bucket/pub1/manifest.json",
		PublishState: apiv1alpha2.CheckpointPublishStatePublishing,
		PausedAt:     &metav1.Time{Time: now},
	}
	require.NoError(t, k8sClient.Status().Update(t.Context(), &afterPausing))

	server.now = func() time.Time { return now.Add(time.Hour) }
	_, err = server.UpdateSandbox(t.Context(), &fastpathv2.UpdateSandboxRequest{
		Sandbox: expectedReference("sb-pre-release-pausing", "default"),
		Update: &fastpathv2.UpdateSandboxRequest_PausedRetention{
			PausedRetention: &fastpathv2.PausedRetentionPolicy{
				Mode:            fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_DURATION,
				DurationSeconds: int64((48 * time.Hour) / time.Second),
			},
		},
	})
	require.NoError(t, err)

	getResp, err := server.GetSandbox(t.Context(), &fastpathv2.GetSandboxRequest{
		Sandbox: expectedReference("sb-pre-release-pausing", "default"),
	})
	require.NoError(t, err)
	require.Equal(t, now.Add(48*time.Hour).Unix(), getResp.GetSandbox().GetPausedExpiresAtUnixSeconds())
}

func TestUpdateSandboxPausedRetentionIgnoresStaleRouteCache(t *testing.T) {
	t.Run("pause_checkpoint_status_lag", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Second)
		server, k8sClient, _, fastlet := newV2Server(t)
		server.now = func() time.Time { return now }
		server.Retention = lifecycle.RetentionConfig{
			DefaultPausedRetention:    24 * time.Hour,
			DefaultPausedRetentionSet: true,
		}

		req := createRequest("sb-stale-pause-cache")
		req.ExpiresAtUnixSeconds = now.Add(time.Hour).Unix()
		_, err := server.CreateSandbox(t.Context(), req)
		require.NoError(t, err)

		key := types.NamespacedName{Namespace: "default", Name: "sb-stale-pause-cache"}
		var step1Snapshot *apiv1alpha2.Sandbox
		fastlet.createSnapFn = func(snapReq *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
			// Simulate APIServer bumping metadata.generation on Step-1 patchSandboxState
			// while Status.Runtime.Checkpoint is still nil before Status().Update commits it.
			var cur apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Get(t.Context(), key, &cur))
			cur.Generation = 2
			require.NoError(t, k8sClient.Update(t.Context(), &cur))
			step1Snapshot = cur.DeepCopy()
			step1Snapshot.Status.Runtime.State = apiv1alpha2.RuntimePausing
			step1Snapshot.Status.Runtime.Checkpoint = nil
			return succeededCheckpointFn("stale-cache-1")(snapReq)
		}

		pauseResp, err := server.PauseSandbox(t.Context(), &fastpathv2.PauseSandboxRequest{
			Sandbox: expectedReference("sb-stale-pause-cache", "default"),
		})
		require.NoError(t, err)
		require.Equal(t, int64(2), pauseResp.GetGeneration())
		require.NotNil(t, step1Snapshot)

		// RouteCache lags behind Status().Update: same generation=2, but Checkpoint is still nil.
		server.RouteCache = fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(step1Snapshot).Build()

		server.now = func() time.Time { return now.Add(time.Minute) }
		_, err = server.UpdateSandbox(t.Context(), &fastpathv2.UpdateSandboxRequest{
			Sandbox:            expectedReference("sb-stale-pause-cache", "default"),
			ExpectedGeneration: pauseResp.GetGeneration(),
			Update: &fastpathv2.UpdateSandboxRequest_PausedRetention{
				PausedRetention: &fastpathv2.PausedRetentionPolicy{
					Mode:            fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_DURATION,
					DurationSeconds: int64((72 * time.Hour) / time.Second),
				},
			},
		})
		require.NoError(t, err)

		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(t.Context(), key, &persisted))
		require.Equal(t, 72*time.Hour, persisted.Spec.PausedRetention.Duration.Duration)
		require.Equal(t, now.Add(72*time.Hour).UTC(), lifecycle.PausedExpiration(&persisted, server.Retention).UTC())
	})

	t.Run("reset_stopped_status_lag", func(t *testing.T) {
		now := time.Now().UTC().Truncate(time.Second)
		server, k8sClient, _, _ := newV2Server(t)
		server.now = func() time.Time { return now }
		server.Retention = lifecycle.RetentionConfig{
			DefaultPausedRetention:    24 * time.Hour,
			DefaultPausedRetentionSet: true,
		}

		key := types.NamespacedName{Namespace: "default", Name: "sb-stale-reset-cache"}
		live := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{
				Name:       key.Name,
				Namespace:  key.Namespace,
				UID:        "uid-stale-reset-cache",
				Generation: 3,
			},
			Spec: apiv1alpha2.SandboxSpec{
				Image:   "alpine:3.19",
				PoolRef: "pool-a",
				State:   apiv1alpha2.SandboxStateRunning,
				PausedRetention: &apiv1alpha2.PausedRetentionPolicy{
					Mode:     apiv1alpha2.PausedRetentionModeDuration,
					Duration: &metav1.Duration{Duration: 24 * time.Hour},
				},
			},
			Status: apiv1alpha2.SandboxStatus{
				Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimeReady},
			},
		}
		require.NoError(t, k8sClient.Create(t.Context(), live))
		require.NoError(t, k8sClient.Status().Update(t.Context(), live))

		// RouteCache lags behind reconcileReset's Status().Update: same generation=3, but RuntimeState is still Stopped.
		stale := live.DeepCopy()
		stale.Status.Runtime.State = apiv1alpha2.RuntimeStopped
		server.RouteCache = fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(stale).Build()

		_, err := server.UpdateSandbox(t.Context(), &fastpathv2.UpdateSandboxRequest{
			Sandbox:            expectedReference(key.Name, key.Namespace),
			ExpectedGeneration: 3,
			Update: &fastpathv2.UpdateSandboxRequest_PausedRetention{
				PausedRetention: &fastpathv2.PausedRetentionPolicy{
					Mode:            fastpathv2.PausedRetentionMode_PAUSED_RETENTION_MODE_DURATION,
					DurationSeconds: int64((72 * time.Hour) / time.Second),
				},
			},
		})
		require.NoError(t, err)

		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(t.Context(), key, &persisted))
		require.Equal(t, 72*time.Hour, persisted.Spec.PausedRetention.Duration.Duration)
	})
}
