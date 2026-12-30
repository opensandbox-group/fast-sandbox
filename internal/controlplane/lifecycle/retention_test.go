package lifecycle

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
)

func TestRetentionConfigDefaultsAndValidation(t *testing.T) {
	norm := (RetentionConfig{}).Normalized()
	require.Equal(t, DefaultPausedRetention, norm.DefaultPausedRetention)
	require.Equal(t, DefaultResumeTimeout, norm.DefaultResumeTimeout)
	require.Equal(t, DefaultPauseTimeout, norm.PauseTimeout)
	require.Equal(t, DefaultPauseRollbackGrace, norm.PauseRollbackGrace)
	require.NoError(t, norm.Validate())

	unlimitedDefault := RetentionConfig{
		DefaultPausedRetention:    0,
		DefaultPausedRetentionSet: true,
	}
	require.NoError(t, unlimitedDefault.Validate())
	require.Equal(t, apiv1alpha2.PausedRetentionModeUnlimited, unlimitedDefault.DefaultPausedRetentionPolicy().Mode)

	cappedUnlimitedDefault := RetentionConfig{
		DefaultPausedRetention:    0,
		DefaultPausedRetentionSet: true,
		MaxPausedRetention:        24 * time.Hour,
	}
	require.Error(t, cappedUnlimitedDefault.Validate())

	exceedsCap := RetentionConfig{
		DefaultPausedRetention:    48 * time.Hour,
		DefaultPausedRetentionSet: true,
		MaxPausedRetention:        24 * time.Hour,
	}
	require.Error(t, exceedsCap.Validate())
}

func TestResolvePausedRetention(t *testing.T) {
	cfg := RetentionConfig{
		DefaultPausedRetention:    90 * 24 * time.Hour,
		DefaultPausedRetentionSet: true,
		MaxPausedRetention:        30 * 24 * time.Hour,
	}
	// Default exceeds max: rejected.
	_, err := ResolvePausedRetention(nil, cfg)
	require.Error(t, err)

	cfg.DefaultPausedRetention = 7 * 24 * time.Hour
	resolved, err := ResolvePausedRetention(nil, cfg)
	require.NoError(t, err)
	require.Equal(t, apiv1alpha2.PausedRetentionModeDuration, resolved.Mode)
	require.Equal(t, 7*24*time.Hour, resolved.Duration.Duration)

	_, err = ResolvePausedRetention(&apiv1alpha2.PausedRetentionPolicy{Mode: apiv1alpha2.PausedRetentionModeUnlimited}, cfg)
	require.Error(t, err)

	_, err = ResolvePausedRetention(&apiv1alpha2.PausedRetentionPolicy{
		Mode:     apiv1alpha2.PausedRetentionModeDuration,
		Duration: &metav1.Duration{Duration: 31 * 24 * time.Hour},
	}, cfg)
	require.Error(t, err)

	explicit, err := ResolvePausedRetention(&apiv1alpha2.PausedRetentionPolicy{
		Mode:     apiv1alpha2.PausedRetentionModeDuration,
		Duration: &metav1.Duration{Duration: 24 * time.Hour},
	}, cfg)
	require.NoError(t, err)
	require.Equal(t, 24*time.Hour, explicit.Duration.Duration)
}

func TestDualClockPauseAndResumeLifecycle(t *testing.T) {
	base := time.Date(2026, time.December, 10, 18, 59, 59, 0, time.UTC)
	runtimeDeadline := metav1.NewTime(base.Add(time.Second))
	cfg := DefaultRetentionConfig()

	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{UID: types.UID("uid-1"), ResourceVersion: "10", Generation: 3},
		Spec: apiv1alpha2.SandboxSpec{
			State:      apiv1alpha2.SandboxStateRunning,
			ExpireTime: &runtimeDeadline,
			PausedRetention: &apiv1alpha2.PausedRetentionPolicy{
				Mode:     apiv1alpha2.PausedRetentionModeDuration,
				Duration: &metav1.Duration{Duration: 24 * time.Hour},
			},
		},
	}

	// Pause accepted 1s before runtime expiry switches effective clock to paused retention.
	pause, err := AcceptPause(sb, "pause-1", base, cfg)
	require.NoError(t, err)
	require.Equal(t, apiv1alpha2.SandboxStatePaused, sb.Spec.State)
	require.NotNil(t, pause.PausedExpireTime)
	require.Equal(t, base.Add(24*time.Hour), pause.PausedExpireTime.Time)

	// Next morning: past old runtime deadline, well within 24h paused retention.
	morning := base.Add(14 * time.Hour)
	require.False(t, Expired(sb, morning, cfg))
	require.Equal(t, pause.PausedExpireTime.UTC(), EffectiveExpiration(sb, cfg).UTC())

	// Omitted resume deadline grants a fresh DefaultResumeTimeout (30m), NOT 1s leftover.
	resumeDL, err := ResumeDeadline(sb, pause, nil, morning, cfg)
	require.NoError(t, err)
	require.Equal(t, morning.Add(DefaultResumeTimeout), resumeDL.Time)

	// Explicit future deadline is used verbatim.
	explicitUnix := morning.Add(45 * time.Minute).Unix()
	explicitDL, err := ResumeDeadline(sb, pause, &explicitUnix, morning, cfg)
	require.NoError(t, err)
	require.Equal(t, morning.Add(45*time.Minute), explicitDL.Time)

	// Explicit zero or past timestamp is rejected.
	zero := int64(0)
	_, err = ResumeDeadline(sb, pause, &zero, morning, cfg)
	require.ErrorIs(t, err, ErrInvalidResumeDeadline)
	past := morning.Add(-time.Second).Unix()
	_, err = ResumeDeadline(sb, pause, &past, morning, cfg)
	require.ErrorIs(t, err, ErrInvalidResumeDeadline)

	// After 24h paused retention elapses, Sandbox is expired.
	require.True(t, Expired(sb, base.Add(24*time.Hour), cfg))

	// AcceptResume installs fresh deadline and clears pause state.
	sb.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{CheckpointID: "ckpt-1"}
	require.NoError(t, AcceptResume(sb, pause, "resume-1", &explicitUnix, explicitDL))
	require.Equal(t, apiv1alpha2.SandboxStateRunning, sb.Spec.State)
	require.Equal(t, explicitDL.Time, sb.Spec.ExpireTime.Time)
	require.Empty(t, sb.Annotations[AnnotationPause])
	require.NotEmpty(t, sb.Annotations[AnnotationResume])
}

func TestPauseRollbackOneShotGrace(t *testing.T) {
	base := time.Date(2026, time.December, 10, 18, 59, 50, 0, time.UTC)
	origDeadline := metav1.NewTime(base.Add(10 * time.Second))
	cfg := DefaultRetentionConfig()
	cfg.PauseTimeout = 3 * time.Minute
	cfg.PauseRollbackGrace = 2 * time.Minute

	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{UID: types.UID("uid-grace"), ResourceVersion: "5", Generation: 2},
		Spec:       apiv1alpha2.SandboxSpec{State: apiv1alpha2.SandboxStateRunning, ExpireTime: &origDeadline},
	}

	_, err := AcceptPause(sb, "p1", base, cfg)
	require.NoError(t, err)
	require.False(t, PauseTimedOut(sb, base.Add(2*time.Minute), cfg))
	require.True(t, PauseTimedOut(sb, base.Add(3*time.Minute), cfg))

	// Pre-capture deterministic rejection (grantGrace=false) does NOT extend deadline.
	noGraceClone := sb.DeepCopy()
	got := ApplyPauseRollback(noGraceClone, base.Add(30*time.Second), cfg, false)
	require.Equal(t, origDeadline.UTC(), got.UTC())
	require.Empty(t, noGraceClone.Annotations[AnnotationPauseGraceApplied])

	// Capture failure/timeout past original deadline (grantGrace=true) grants one-shot 2m grace.
	failAt := base.Add(40 * time.Second)
	got = ApplyPauseRollback(sb, failAt, cfg, true)
	require.Equal(t, apiv1alpha2.SandboxStateRunning, sb.Spec.State)
	require.Equal(t, failAt.Add(2*time.Minute), got.Time)
	require.Equal(t, "true", sb.Annotations[AnnotationPauseGraceApplied])

	// Second consecutive pause failure before explicit Renew does NOT extend grace again.
	retryAt := failAt.Add(time.Minute)
	_, err = AcceptPause(sb, "p2", retryAt, cfg)
	require.NoError(t, err)
	secondFailAt := failAt.Add(3 * time.Minute)
	got2 := ApplyPauseRollback(sb, secondFailAt, cfg, true)
	require.Equal(t, failAt.Add(2*time.Minute).UTC(), got2.UTC(), "one-shot grace must not repeat without Renew/Resume")

	// Explicit ClearPauseGrace (simulating Renew) re-arms grace for a future failure.
	ClearPauseGrace(sb)
	renewed := metav1.NewTime(secondFailAt.Add(10 * time.Second))
	sb.Spec.ExpireTime = &renewed
	_, err = AcceptPause(sb, "p3", secondFailAt, cfg)
	require.NoError(t, err)
	thirdFailAt := secondFailAt.Add(30 * time.Second)
	got3 := ApplyPauseRollback(sb, thirdFailAt, cfg, true)
	require.Equal(t, thirdFailAt.Add(2*time.Minute), got3.Time)
}

func TestAcceptPauseReplacesUnconsumedPauseRecordAfterDeclarativeCancel(t *testing.T) {
	now := time.Date(2026, time.December, 10, 18, 0, 0, 0, time.UTC)
	cfg := DefaultRetentionConfig()
	expireAt := metav1.NewTime(now.Add(time.Hour))
	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			UID:             "uid-re-pause",
			ResourceVersion: "10",
			Generation:      1,
		},
		Spec: apiv1alpha2.SandboxSpec{
			State:      apiv1alpha2.SandboxStateRunning,
			ExpireTime: &expireAt,
		},
	}

	first, err := AcceptPause(sb, "req-1", now, cfg)
	require.NoError(t, err)
	require.Equal(t, apiv1alpha2.SandboxStatePaused, sb.Spec.State)

	// Simulate declarative cancel flipping spec.state back to Running while the
	// old AnnotationPause is still unconsumed.
	sb.Spec.State = apiv1alpha2.SandboxStateRunning
	sb.ResourceVersion = "11"
	sb.Generation = 2

	second, err := AcceptPause(sb, "req-2", now.Add(10*time.Second), cfg)
	require.NoError(t, err)
	require.Equal(t, apiv1alpha2.SandboxStatePaused, sb.Spec.State)
	require.NotEqual(t, first.ID, second.ID)
	require.Equal(t, "req-2", second.RequestID)

	// If the runtime deadline has already passed during the declarative cancel,
	// AcceptPause must reject with ErrExpired instead of reviving it.
	sb.Spec.State = apiv1alpha2.SandboxStateRunning
	sb.ResourceVersion = "12"
	sb.Generation = 3
	_, err = AcceptPause(sb, "req-3", now.Add(2*time.Hour), cfg)
	require.ErrorIs(t, err, ErrExpired)
}

func TestEffectivePausedRetentionClampsDirectCRDPoliciesToClusterMax(t *testing.T) {
	now := time.Date(2026, time.December, 10, 18, 0, 0, 0, time.UTC)
	cfg := RetentionConfig{
		DefaultPausedRetention:    24 * time.Hour,
		DefaultPausedRetentionSet: true,
		MaxPausedRetention:        7 * 24 * time.Hour,
	}

	// Direct CRD with Unlimited is clamped to MaxPausedRetention.
	unlimitedSB := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "crd-unlimited", UID: "uid-crd-unlimited", Generation: 1, ResourceVersion: "1"},
		Spec: apiv1alpha2.SandboxSpec{
			State: apiv1alpha2.SandboxStateRunning,
			PausedRetention: &apiv1alpha2.PausedRetentionPolicy{
				Mode: apiv1alpha2.PausedRetentionModeUnlimited,
			},
		},
	}
	eff := EffectivePausedRetention(unlimitedSB, cfg)
	require.Equal(t, apiv1alpha2.PausedRetentionModeDuration, eff.Mode)
	require.NotNil(t, eff.Duration)
	require.Equal(t, 7*24*time.Hour, eff.Duration.Duration)

	pauseRec, err := AcceptPause(unlimitedSB, "", now, cfg)
	require.NoError(t, err)
	require.NotNil(t, pauseRec.PausedExpireTime)
	require.Equal(t, now.Add(7*24*time.Hour), pauseRec.PausedExpireTime.Time)

	// Direct CRD with oversized Duration is clamped to MaxPausedRetention.
	oversizedSB := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "crd-oversized", UID: "uid-crd-oversized", Generation: 1, ResourceVersion: "1"},
		Spec: apiv1alpha2.SandboxSpec{
			State: apiv1alpha2.SandboxStatePaused,
			PausedRetention: &apiv1alpha2.PausedRetentionPolicy{
				Mode:     apiv1alpha2.PausedRetentionModeDuration,
				Duration: &metav1.Duration{Duration: 365 * 24 * time.Hour},
			},
		},
		Status: apiv1alpha2.SandboxStatus{
			Runtime: apiv1alpha2.RuntimeStatus{
				State: apiv1alpha2.RuntimePaused,
				Checkpoint: &apiv1alpha2.CheckpointStatus{
					CheckpointID: "ckpt-1",
					PausedAt:     &metav1.Time{Time: now},
				},
			},
		},
	}
	effOver := EffectivePausedRetention(oversizedSB, cfg)
	require.Equal(t, apiv1alpha2.PausedRetentionModeDuration, effOver.Mode)
	require.NotNil(t, effOver.Duration)
	require.Equal(t, 7*24*time.Hour, effOver.Duration.Duration)

	pausedExp := PausedExpiration(oversizedSB, cfg)
	require.NotNil(t, pausedExp)
	require.Equal(t, now.Add(7*24*time.Hour), pausedExp.Time)
}

func TestEffectivePausedRetentionNormalizesMalformedDirectCRDPolicies(t *testing.T) {
	cfg := RetentionConfig{
		DefaultPausedRetention:    24 * time.Hour,
		DefaultPausedRetentionSet: true,
	}

	// Duration mode with missing or non-positive duration falls back to cluster default.
	for _, policy := range []*apiv1alpha2.PausedRetentionPolicy{
		{Mode: apiv1alpha2.PausedRetentionModeDuration},
		{Mode: apiv1alpha2.PausedRetentionModeDuration, Duration: &metav1.Duration{Duration: 0}},
		{Mode: apiv1alpha2.PausedRetentionModeDuration, Duration: &metav1.Duration{Duration: -time.Minute}},
		{Mode: apiv1alpha2.PausedRetentionMode("Invalid")},
	} {
		sb := &apiv1alpha2.Sandbox{Spec: apiv1alpha2.SandboxSpec{PausedRetention: policy}}
		eff := EffectivePausedRetention(sb, cfg)
		require.Equal(t, apiv1alpha2.PausedRetentionModeDuration, eff.Mode)
		require.NotNil(t, eff.Duration)
		require.Equal(t, 24*time.Hour, eff.Duration.Duration)
	}

	// Unlimited mode with stray duration ignores the duration.
	sb := &apiv1alpha2.Sandbox{
		Spec: apiv1alpha2.SandboxSpec{
			PausedRetention: &apiv1alpha2.PausedRetentionPolicy{
				Mode:     apiv1alpha2.PausedRetentionModeUnlimited,
				Duration: &metav1.Duration{Duration: 10 * time.Minute},
			},
		},
	}
	eff := EffectivePausedRetention(sb, cfg)
	require.Equal(t, apiv1alpha2.PausedRetentionModeUnlimited, eff.Mode)
	require.Nil(t, eff.Duration)
}

func TestLoweredMaxPausedRetentionCapsPersistedPauseDeadlines(t *testing.T) {
	now := time.Date(2026, time.December, 10, 18, 0, 0, 0, time.UTC)
	uncapped := RetentionConfig{
		DefaultPausedRetention:    0,
		DefaultPausedRetentionSet: true,
	}

	// Previously Unlimited pause persisted with PausedExpireTime == nil.
	unlimSB := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "persisted-unlim", UID: "uid-pu", Generation: 1, ResourceVersion: "1"},
		Spec: apiv1alpha2.SandboxSpec{
			State:           apiv1alpha2.SandboxStateRunning,
			PausedRetention: &apiv1alpha2.PausedRetentionPolicy{Mode: apiv1alpha2.PausedRetentionModeUnlimited},
		},
	}
	recU, err := AcceptPause(unlimSB, "", now, uncapped)
	require.NoError(t, err)
	require.Nil(t, recU.PausedExpireTime)

	// Previously 90d pause persisted with PausedExpireTime == now + 90d.
	longSB := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "persisted-90d", UID: "uid-p90", Generation: 1, ResourceVersion: "1"},
		Spec: apiv1alpha2.SandboxSpec{
			State: apiv1alpha2.SandboxStateRunning,
			PausedRetention: &apiv1alpha2.PausedRetentionPolicy{
				Mode:     apiv1alpha2.PausedRetentionModeDuration,
				Duration: &metav1.Duration{Duration: 90 * 24 * time.Hour},
			},
		},
	}
	recL, err := AcceptPause(longSB, "", now, uncapped)
	require.NoError(t, err)
	require.Equal(t, now.Add(90*24*time.Hour), recL.PausedExpireTime.Time)

	// Operator lowers --max-paused-retention to 7d.
	lowered := RetentionConfig{
		DefaultPausedRetention:    7 * 24 * time.Hour,
		DefaultPausedRetentionSet: true,
		MaxPausedRetention:        7 * 24 * time.Hour,
	}
	wantCap := now.Add(7 * 24 * time.Hour)
	for _, sb := range []*apiv1alpha2.Sandbox{unlimSB, longSB} {
		pe := PausedExpiration(sb, lowered)
		require.NotNil(t, pe)
		require.Equal(t, wantCap, pe.Time)
		ee := EffectiveExpiration(sb, lowered)
		require.NotNil(t, ee)
		require.Equal(t, wantCap, ee.Time)
		require.False(t, Expired(sb, wantCap.Add(-time.Second), lowered))
		require.True(t, Expired(sb, wantCap, lowered))
	}
}

func TestPauseRecordOptimizeSingleUseLifecycle(t *testing.T) {
	now := time.Date(2026, time.December, 20, 10, 0, 0, 0, time.UTC)
	cfg := DefaultRetentionConfig()

	newRunning := func() *apiv1alpha2.Sandbox {
		return &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sb-opt", UID: types.UID("uid-opt"), ResourceVersion: "1", Generation: 2},
			Spec:       apiv1alpha2.SandboxSpec{State: apiv1alpha2.SandboxStateRunning},
		}
	}

	// AcceptPauseWithOptions persists Optimize=true; replay preserves it without mutating.
	sb := newRunning()
	rec, err := AcceptPauseWithOptions(sb, "pause-opt-1", now, cfg, PauseOptions{Optimize: true})
	require.NoError(t, err)
	require.True(t, rec.Optimize)

	readBack, err := ReadPause(sb)
	require.NoError(t, err)
	require.NotNil(t, readBack)
	require.True(t, readBack.Optimize)

	replayed, err := AcceptPauseWithOptions(sb, "pause-opt-2", now.Add(time.Second), cfg, PauseOptions{Optimize: false})
	require.NoError(t, err)
	require.True(t, replayed.Optimize, "idempotent replay while already Paused must preserve original PauseRecord")

	// Default AcceptPause (used by declarative CR pause) leaves Optimize=false.
	declSB := newRunning()
	declRec, err := AcceptPause(declSB, "", now, cfg)
	require.NoError(t, err)
	require.False(t, declRec.Optimize)

	// Legacy PauseRecord JSON lacking "optimize" unmarshals with Optimize=false.
	legacySB := newRunning()
	legacySB.Annotations = map[string]string{
		AnnotationPause: `{"id":"uid-opt/1/2","preGeneration":2,"acceptedAt":"2026-12-20T10:00:00.000000Z"}`,
	}
	legacyRec, err := ReadPause(legacySB)
	require.NoError(t, err)
	require.NotNil(t, legacyRec)
	require.False(t, legacyRec.Optimize)

	// Every lifecycle exit path clears AnnotationPause and therefore Optimize.
	exitPaths := []struct {
		name  string
		apply func(s *apiv1alpha2.Sandbox)
	}{
		{
			name: "accept_resume",
			apply: func(s *apiv1alpha2.Sandbox) {
				s.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{CheckpointID: "ckpt-1"}
				p, readErr := ReadPause(s)
				require.NoError(t, readErr)
				dl := metav1.NewTime(now.Add(30 * time.Minute))
				require.NoError(t, AcceptResume(s, p, "resume-1", nil, &dl))
			},
		},
		{
			name: "cancel_pre_release_pause",
			apply: func(s *apiv1alpha2.Sandbox) {
				CancelPreReleasePause(s)
			},
		},
		{
			name: "apply_pause_rollback",
			apply: func(s *apiv1alpha2.Sandbox) {
				ApplyPauseRollback(s, now.Add(time.Minute), cfg, false)
			},
		},
		{
			name: "clear_pause_expiration",
			apply: func(s *apiv1alpha2.Sandbox) {
				ClearPause(s)
			},
		},
		{
			name: "clear_reset_revision",
			apply: func(s *apiv1alpha2.Sandbox) {
				Clear(s)
			},
		},
	}
	for _, tc := range exitPaths {
		t.Run(tc.name, func(t *testing.T) {
			s := newRunning()
			_, pErr := AcceptPauseWithOptions(s, "req-"+tc.name, now, cfg, PauseOptions{Optimize: true})
			require.NoError(t, pErr)
			tc.apply(s)
			after, readErr := ReadPause(s)
			require.NoError(t, readErr)
			require.Nil(t, after, "exit path %s must clear PauseRecord", tc.name)
		})
	}
}

func TestApplyPausedRetentionUpdate(t *testing.T) {
	now := time.Date(2026, time.December, 29, 10, 0, 0, 0, time.UTC)
	cfg := RetentionConfig{
		DefaultPausedRetention:    24 * time.Hour,
		DefaultPausedRetentionSet: true,
	}

	// Running Sandbox: updates spec.pausedRetention for subsequent pauses.
	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-mut", UID: "uid-mut", Generation: 1, ResourceVersion: "1"},
		Spec: apiv1alpha2.SandboxSpec{
			State: apiv1alpha2.SandboxStateRunning,
			PausedRetention: &apiv1alpha2.PausedRetentionPolicy{
				Mode:     apiv1alpha2.PausedRetentionModeDuration,
				Duration: &metav1.Duration{Duration: 24 * time.Hour},
			},
		},
	}
	err := ApplyPausedRetentionUpdate(sb, &apiv1alpha2.PausedRetentionPolicy{
		Mode:     apiv1alpha2.PausedRetentionModeDuration,
		Duration: &metav1.Duration{Duration: 48 * time.Hour},
	}, now, cfg)
	require.NoError(t, err)
	require.Equal(t, 48*time.Hour, sb.Spec.PausedRetention.Duration.Duration)

	// Pause at now: deadline is now + 48h.
	pauseRec, err := AcceptPause(sb, "p1", now, cfg)
	require.NoError(t, err)
	origPauseID := pauseRec.ID
	require.Equal(t, now.Add(48*time.Hour), pauseRec.PausedExpireTime.Time)

	// Extend while paused at now + 10h: recomputed from pause.AcceptedAt (not now), PauseID preserved.
	later := now.Add(10 * time.Hour)
	err = ApplyPausedRetentionUpdate(sb, &apiv1alpha2.PausedRetentionPolicy{
		Mode:     apiv1alpha2.PausedRetentionModeDuration,
		Duration: &metav1.Duration{Duration: 72 * time.Hour},
	}, later, cfg)
	require.NoError(t, err)
	updatedRec, err := ReadPause(sb)
	require.NoError(t, err)
	require.Equal(t, origPauseID, updatedRec.ID)
	require.Equal(t, now.Add(72*time.Hour).UTC(), updatedRec.PausedExpireTime.UTC())

	// Shorten below elapsed duration (10h elapsed, requesting 8h) fails fast with ErrPausedRetentionElapsed.
	err = ApplyPausedRetentionUpdate(sb, &apiv1alpha2.PausedRetentionPolicy{
		Mode:     apiv1alpha2.PausedRetentionModeDuration,
		Duration: &metav1.Duration{Duration: 8 * time.Hour},
	}, later, cfg)
	require.ErrorIs(t, err, ErrPausedRetentionElapsed)
	// Previous deadline must remain intact.
	require.Equal(t, now.Add(72*time.Hour).UTC(), PausedExpiration(sb, cfg).UTC())

	// Switch to Unlimited clears PausedExpireTime.
	err = ApplyPausedRetentionUpdate(sb, &apiv1alpha2.PausedRetentionPolicy{
		Mode: apiv1alpha2.PausedRetentionModeUnlimited,
	}, later, cfg)
	require.NoError(t, err)
	require.Nil(t, PausedExpiration(sb, cfg))

	// Switch back to finite 20h (> 10h elapsed) sets deadline to now + 20h.
	err = ApplyPausedRetentionUpdate(sb, &apiv1alpha2.PausedRetentionPolicy{
		Mode:     apiv1alpha2.PausedRetentionModeDuration,
		Duration: &metav1.Duration{Duration: 20 * time.Hour},
	}, later, cfg)
	require.NoError(t, err)
	require.Equal(t, now.Add(20*time.Hour).UTC(), PausedExpiration(sb, cfg).UTC())

	// Anti-resurrection: once old deadline (now + 20h) has elapsed, extending fails with ErrExpired.
	err = ApplyPausedRetentionUpdate(sb, &apiv1alpha2.PausedRetentionPolicy{
		Mode:     apiv1alpha2.PausedRetentionModeDuration,
		Duration: &metav1.Duration{Duration: 96 * time.Hour},
	}, now.Add(20*time.Hour), cfg)
	require.ErrorIs(t, err, ErrExpired)

	// LegacyPausedCheckpoint without AnnotationPause materializes PauseRecord and updates deadline.
	legacyPausedAt := metav1.NewTime(now)
	legacyOldExpire := metav1.NewTime(now.Add(24 * time.Hour))
	legacy := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-legacy", UID: "uid-legacy", Generation: 2, ResourceVersion: "5"},
		Spec:       apiv1alpha2.SandboxSpec{State: apiv1alpha2.SandboxStatePaused},
		Status: apiv1alpha2.SandboxStatus{
			Runtime: apiv1alpha2.RuntimeStatus{
				State:            apiv1alpha2.RuntimePaused,
				PausedExpireTime: &legacyOldExpire,
				Checkpoint: &apiv1alpha2.CheckpointStatus{
					CheckpointID: "ckpt-legacy",
					PausedAt:     &legacyPausedAt,
				},
			},
		},
	}
	err = ApplyPausedRetentionUpdate(legacy, &apiv1alpha2.PausedRetentionPolicy{
		Mode:     apiv1alpha2.PausedRetentionModeDuration,
		Duration: &metav1.Duration{Duration: 72 * time.Hour},
	}, now.Add(2*time.Hour), cfg)
	require.NoError(t, err)
	require.Equal(t, now.Add(72*time.Hour).UTC(), PausedExpiration(legacy, cfg).UTC())
}

func TestSyncPausedRetentionDeadline(t *testing.T) {
	now := time.Date(2026, time.December, 29, 10, 0, 0, 0, time.UTC)
	cfg := RetentionConfig{
		DefaultPausedRetention:    24 * time.Hour,
		DefaultPausedRetentionSet: true,
	}
	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-sync", UID: "uid-sync", Generation: 1, ResourceVersion: "1"},
		Spec: apiv1alpha2.SandboxSpec{
			State: apiv1alpha2.SandboxStateRunning,
			PausedRetention: &apiv1alpha2.PausedRetentionPolicy{
				Mode:     apiv1alpha2.PausedRetentionModeDuration,
				Duration: &metav1.Duration{Duration: 24 * time.Hour},
			},
		},
	}
	_, err := AcceptPause(sb, "", now, cfg)
	require.NoError(t, err)
	require.False(t, PausedRetentionNeedsSync(sb, now.Add(time.Hour), cfg))

	// Declarative CRD edit to 72h while unexpired -> needs sync and updates PauseRecord.
	sb.Spec.PausedRetention.Duration = &metav1.Duration{Duration: 72 * time.Hour}
	require.True(t, PausedRetentionNeedsSync(sb, now.Add(time.Hour), cfg))
	changed, err := SyncPausedRetentionDeadline(sb, now.Add(time.Hour), cfg)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, now.Add(72*time.Hour).UTC(), PausedExpiration(sb, cfg).UTC())
	require.False(t, PausedRetentionNeedsSync(sb, now.Add(time.Hour), cfg))

	// Declarative CRD edit to Unlimited -> clears deadline.
	sb.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{Mode: apiv1alpha2.PausedRetentionModeUnlimited}
	changed, err = SyncPausedRetentionDeadline(sb, now.Add(2*time.Hour), cfg)
	require.NoError(t, err)
	require.True(t, changed)
	require.Nil(t, PausedExpiration(sb, cfg))

	// Declarative CRD edit back to 10h at now+2h -> sets deadline to now+10h.
	sb.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{
		Mode:     apiv1alpha2.PausedRetentionModeDuration,
		Duration: &metav1.Duration{Duration: 10 * time.Hour},
	}
	changed, err = SyncPausedRetentionDeadline(sb, now.Add(2*time.Hour), cfg)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, now.Add(10*time.Hour).UTC(), PausedExpiration(sb, cfg).UTC())

	// Anti-resurrection: after old deadline (now+10h) elapses, patching spec to 96h must NOT sync.
	sb.Spec.PausedRetention = &apiv1alpha2.PausedRetentionPolicy{
		Mode:     apiv1alpha2.PausedRetentionModeDuration,
		Duration: &metav1.Duration{Duration: 96 * time.Hour},
	}
	require.False(t, PausedRetentionNeedsSync(sb, now.Add(10*time.Hour), cfg))
	changed, err = SyncPausedRetentionDeadline(sb, now.Add(10*time.Hour), cfg)
	require.NoError(t, err)
	require.False(t, changed)
	require.Equal(t, now.Add(10*time.Hour).UTC(), PausedExpiration(sb, cfg).UTC())
}
