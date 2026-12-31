package lifecycle

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
)

const (
	AnnotationPause                  = "sandbox.fast.io/pause-lifecycle"
	AnnotationResume                 = "sandbox.fast.io/resume-decision"
	AnnotationExpiration             = "sandbox.fast.io/expiration-claim"
	AnnotationExpirationCleanup      = "sandbox.fast.io/expiration-cleanup"
	AnnotationPauseGraceApplied      = "sandbox.fast.io/pause-grace-applied"
	AnnotationPausedExpired          = "sandbox.fast.io/paused-expired"
	AnnotationVolumeReconcilePending = "sandbox.fast.io/volume-reconcile-pending"

	annotationValueTrue = "true"

	DefaultPausedRetention    = 90 * 24 * time.Hour
	DefaultMaxPausedRetention = time.Duration(0)
	DefaultResumeTimeout      = 30 * time.Minute
	DefaultPauseTimeout       = 5 * time.Minute
	DefaultPauseRollbackGrace = 2 * time.Minute
)

var (
	ErrExpired                = errors.New("Sandbox lifetime has expired")
	ErrInvalidResumeDeadline  = errors.New("expires_at_unix_seconds must be in the future")
	ErrPausedRetentionElapsed = errors.New("paused_retention duration has already elapsed since pause acceptance; delete the sandbox explicitly instead")
)

// RetentionConfig holds control-plane lifecycle retention and pause-recovery
// parameters. Zero values default to DefaultRetentionConfig unless the
// corresponding *Set flag explicitly selects 0 (Unlimited / disabled).
type RetentionConfig struct {
	DefaultPausedRetention    time.Duration
	DefaultPausedRetentionSet bool
	MaxPausedRetention        time.Duration
	DefaultResumeTimeout      time.Duration
	PauseTimeout              time.Duration
	PauseRollbackGrace        time.Duration
	PauseRollbackGraceSet     bool
}

func DefaultRetentionConfig() RetentionConfig {
	return RetentionConfig{
		DefaultPausedRetention:    DefaultPausedRetention,
		DefaultPausedRetentionSet: true,
		MaxPausedRetention:        DefaultMaxPausedRetention,
		DefaultResumeTimeout:      DefaultResumeTimeout,
		PauseTimeout:              DefaultPauseTimeout,
		PauseRollbackGrace:        DefaultPauseRollbackGrace,
		PauseRollbackGraceSet:     true,
	}
}

func (c RetentionConfig) Normalized() RetentionConfig {
	out := c
	if !out.DefaultPausedRetentionSet && out.DefaultPausedRetention == 0 {
		out.DefaultPausedRetention = DefaultPausedRetention
	}
	if out.DefaultResumeTimeout == 0 {
		out.DefaultResumeTimeout = DefaultResumeTimeout
	}
	if out.PauseTimeout == 0 {
		out.PauseTimeout = DefaultPauseTimeout
	}
	if !out.PauseRollbackGraceSet && out.PauseRollbackGrace == 0 {
		out.PauseRollbackGrace = DefaultPauseRollbackGrace
	}
	return out
}

func (c RetentionConfig) Validate() error {
	norm := c.Normalized()
	if norm.DefaultPausedRetention < 0 {
		return errors.New("default-paused-retention cannot be negative")
	}
	if norm.MaxPausedRetention < 0 {
		return errors.New("max-paused-retention cannot be negative")
	}
	if norm.MaxPausedRetention > 0 {
		if norm.DefaultPausedRetention == 0 {
			return errors.New("default-paused-retention cannot be unlimited (0) when max-paused-retention is set")
		}
		if norm.DefaultPausedRetention > norm.MaxPausedRetention {
			return fmt.Errorf("default-paused-retention (%s) exceeds max-paused-retention (%s)", norm.DefaultPausedRetention, norm.MaxPausedRetention)
		}
	}
	if norm.DefaultResumeTimeout <= 0 {
		return errors.New("default-resume-timeout must be positive")
	}
	if norm.PauseTimeout <= 0 {
		return errors.New("pause-timeout must be positive")
	}
	if norm.PauseRollbackGrace < 0 {
		return errors.New("pause-rollback-grace cannot be negative")
	}
	return nil
}

func (c RetentionConfig) DefaultPausedRetentionPolicy() *apiv1alpha2.PausedRetentionPolicy {
	norm := c.Normalized()
	if norm.DefaultPausedRetention == 0 {
		return &apiv1alpha2.PausedRetentionPolicy{Mode: apiv1alpha2.PausedRetentionModeUnlimited}
	}
	return &apiv1alpha2.PausedRetentionPolicy{
		Mode:     apiv1alpha2.PausedRetentionModeDuration,
		Duration: &metav1.Duration{Duration: norm.DefaultPausedRetention},
	}
}

func ValidatePausedRetention(policy *apiv1alpha2.PausedRetentionPolicy, cfg RetentionConfig) error {
	if policy == nil {
		return nil
	}
	norm := cfg.Normalized()
	switch policy.Mode {
	case apiv1alpha2.PausedRetentionModeDuration:
		if policy.Duration == nil || policy.Duration.Duration <= 0 {
			return errors.New("paused_retention duration must be positive when mode is Duration")
		}
		if norm.MaxPausedRetention > 0 && policy.Duration.Duration > norm.MaxPausedRetention {
			return fmt.Errorf("paused_retention duration (%s) exceeds cluster maximum (%s)", policy.Duration.Duration, norm.MaxPausedRetention)
		}
		return nil
	case apiv1alpha2.PausedRetentionModeUnlimited:
		if policy.Duration != nil {
			return errors.New("paused_retention duration must be omitted when mode is Unlimited")
		}
		if norm.MaxPausedRetention > 0 {
			return fmt.Errorf("paused_retention mode Unlimited is forbidden when max-paused-retention (%s) is set", norm.MaxPausedRetention)
		}
		return nil
	default:
		return fmt.Errorf("unsupported paused_retention mode %q", policy.Mode)
	}
}

// ResolvePausedRetention validates an optional caller-supplied policy and
// materializes the cluster default when omitted.
func ResolvePausedRetention(requested *apiv1alpha2.PausedRetentionPolicy, cfg RetentionConfig) (*apiv1alpha2.PausedRetentionPolicy, error) {
	if requested == nil {
		policy := cfg.DefaultPausedRetentionPolicy()
		if err := ValidatePausedRetention(policy, cfg); err != nil {
			return nil, err
		}
		return policy, nil
	}
	if err := ValidatePausedRetention(requested, cfg); err != nil {
		return nil, err
	}
	return requested.DeepCopy(), nil
}

// EffectivePausedRetention returns the paused-retention policy enforced for
// sandbox, falling back to the cluster default when omitted or malformed on a
// direct CRD write (CRDs ship without CEL for Kubernetes 1.22+ compatibility)
// and clamping to MaxPausedRetention when configured.
func EffectivePausedRetention(sandbox *apiv1alpha2.Sandbox, cfg RetentionConfig) *apiv1alpha2.PausedRetentionPolicy {
	var policy *apiv1alpha2.PausedRetentionPolicy
	if sandbox != nil && sandbox.Spec.PausedRetention != nil {
		raw := sandbox.Spec.PausedRetention
		switch raw.Mode {
		case apiv1alpha2.PausedRetentionModeDuration:
			if raw.Duration != nil && raw.Duration.Duration > 0 {
				policy = raw.DeepCopy()
			}
		case apiv1alpha2.PausedRetentionModeUnlimited:
			policy = &apiv1alpha2.PausedRetentionPolicy{Mode: apiv1alpha2.PausedRetentionModeUnlimited}
		}
	}
	if policy == nil {
		policy = cfg.DefaultPausedRetentionPolicy()
	}
	return clampPausedRetention(policy, cfg)
}

func clampPausedRetention(policy *apiv1alpha2.PausedRetentionPolicy, cfg RetentionConfig) *apiv1alpha2.PausedRetentionPolicy {
	if policy == nil {
		return nil
	}
	norm := cfg.Normalized()
	if norm.MaxPausedRetention <= 0 {
		return policy
	}
	switch policy.Mode {
	case apiv1alpha2.PausedRetentionModeUnlimited:
		return &apiv1alpha2.PausedRetentionPolicy{
			Mode:     apiv1alpha2.PausedRetentionModeDuration,
			Duration: &metav1.Duration{Duration: norm.MaxPausedRetention},
		}
	case apiv1alpha2.PausedRetentionModeDuration:
		if policy.Duration == nil || policy.Duration.Duration > norm.MaxPausedRetention {
			return &apiv1alpha2.PausedRetentionPolicy{
				Mode:     apiv1alpha2.PausedRetentionModeDuration,
				Duration: &metav1.Duration{Duration: norm.MaxPausedRetention},
			}
		}
	}
	return policy
}

// PauseRecord tracks one accepted pause transition independently of checkpoint
// retry epochs.
type PauseRecord struct {
	ID                 string           `json:"id"`
	RequestID          string           `json:"requestID,omitempty"`
	PreGeneration      int64            `json:"preGeneration"`
	AcceptedAt         metav1.MicroTime `json:"acceptedAt"`
	OriginalExpireTime *metav1.Time     `json:"originalExpireTime,omitempty"`
	SpecExpireTime     *metav1.Time     `json:"specExpireTime,omitempty"`
	PausedExpireTime   *metav1.Time     `json:"pausedExpireTime,omitempty"`
	// Optimize records whether best-effort pre-pause checkpoint optimization
	// was requested for this single pause transition.
	Optimize bool `json:"optimize,omitempty"`
}

// PauseOptions carries optional per-transition intent persisted on PauseRecord.
type PauseOptions struct {
	Optimize bool
}

// ResumeRecord tracks the committed decision of an accepted Resume for
// idempotent retries.
type ResumeRecord struct {
	PauseID          string       `json:"pauseID"`
	RequestID        string       `json:"requestID,omitempty"`
	CheckpointID     string       `json:"checkpointID,omitempty"`
	PreGeneration    int64        `json:"preGeneration"`
	Deadline         *metav1.Time `json:"deadline,omitempty"`
	ExplicitDeadline *int64       `json:"explicitDeadline,omitempty"`
}

func ReadPause(sandbox *apiv1alpha2.Sandbox) (*PauseRecord, error) {
	if sandbox == nil {
		return nil, nil //nolint:nilnil // Absent record is a valid lifecycle state.
	}
	encoded := sandbox.Annotations[AnnotationPause]
	if encoded == "" {
		return nil, nil //nolint:nilnil // Absent record is a valid lifecycle state.
	}
	var record PauseRecord
	if err := json.Unmarshal([]byte(encoded), &record); err != nil {
		return nil, fmt.Errorf("invalid pause lifecycle record: %w", err)
	}
	if record.ID == "" || record.AcceptedAt.IsZero() {
		return nil, errors.New("invalid pause lifecycle identity or acceptance time")
	}
	return &record, nil
}

// PauseID returns the persisted PauseRecord.ID on sandbox, or "" when absent
// or unreadable.
func PauseID(sandbox *apiv1alpha2.Sandbox) string {
	record, err := ReadPause(sandbox)
	if err != nil || record == nil {
		return ""
	}
	return record.ID
}

func ReadResume(sandbox *apiv1alpha2.Sandbox) (*ResumeRecord, error) {
	if sandbox == nil {
		return nil, nil //nolint:nilnil // Absent record is a valid lifecycle state.
	}
	encoded := sandbox.Annotations[AnnotationResume]
	if encoded == "" {
		return nil, nil //nolint:nilnil // Absent record is a valid lifecycle state.
	}
	var record ResumeRecord
	if err := json.Unmarshal([]byte(encoded), &record); err != nil {
		return nil, fmt.Errorf("invalid resume decision record: %w", err)
	}
	return &record, nil
}

// RuntimeExpiration returns the active runtime deadline, honoring a newer
// AcceptedResetRevision as an explicit recovery override.
func RuntimeExpiration(sandbox *apiv1alpha2.Sandbox) *metav1.Time {
	if sandbox == nil || sandbox.Spec.ExpireTime == nil {
		return nil
	}
	if accepted := sandbox.Status.Runtime.AcceptedResetRevision; accepted != nil && accepted.After(sandbox.Spec.ExpireTime.Time) {
		return nil
	}
	return sandbox.Spec.ExpireTime
}

// LegacyPausedCheckpoint reports whether sandbox holds a pre-upgrade
// Paused/Publishing checkpoint with neither AnnotationPause nor
// AnnotationResume materialized yet.
func LegacyPausedCheckpoint(sandbox *apiv1alpha2.Sandbox) bool {
	if sandbox == nil || sandbox.Status.Runtime.Checkpoint == nil {
		return false
	}
	if sandbox.Annotations[AnnotationPause] != "" || sandbox.Annotations[AnnotationResume] != "" {
		return false
	}
	return sandbox.Status.Runtime.State == apiv1alpha2.RuntimePaused ||
		sandbox.Status.Runtime.State == apiv1alpha2.RuntimePublishing
}

func pausedAnchor(sandbox *apiv1alpha2.Sandbox) *metav1.Time {
	if sandbox == nil {
		return nil
	}
	if sandbox.Status.Runtime.Checkpoint != nil && sandbox.Status.Runtime.Checkpoint.PausedAt != nil {
		return sandbox.Status.Runtime.Checkpoint.PausedAt
	}
	return sandbox.Status.Runtime.LastTransitionTime
}

func boundPausedDeadline(anchor time.Time, persisted *metav1.Time, cfg RetentionConfig) *metav1.Time {
	norm := cfg.Normalized()
	if norm.MaxPausedRetention <= 0 || anchor.IsZero() {
		return persisted.DeepCopy()
	}
	capDeadline := ceilSecond(anchor.UTC().Add(norm.MaxPausedRetention))
	if persisted == nil || persisted.Time.After(capDeadline.Time) {
		return &capDeadline
	}
	return persisted.DeepCopy()
}

func computePausedDeadline(anchor time.Time, policy *apiv1alpha2.PausedRetentionPolicy, cfg RetentionConfig) *metav1.Time {
	if anchor.IsZero() {
		return nil
	}
	clamped := clampPausedRetention(policy, cfg)
	if clamped == nil || clamped.Mode != apiv1alpha2.PausedRetentionModeDuration || clamped.Duration == nil {
		return nil
	}
	deadline := ceilSecond(anchor.UTC().Add(clamped.Duration.Duration))
	return &deadline
}

func equalTimePtr(a, b *metav1.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Time.Equal(b.Time)
}

func legacyPausedDeadline(sandbox *apiv1alpha2.Sandbox, cfg RetentionConfig) *metav1.Time {
	anchor := pausedAnchor(sandbox)
	if sandbox.Status.Runtime.PausedExpireTime != nil {
		if anchor != nil {
			return boundPausedDeadline(anchor.Time, sandbox.Status.Runtime.PausedExpireTime, cfg)
		}
		return sandbox.Status.Runtime.PausedExpireTime.DeepCopy()
	}
	policy := EffectivePausedRetention(sandbox, cfg)
	if policy.Mode != apiv1alpha2.PausedRetentionModeDuration || policy.Duration == nil {
		return nil
	}
	if anchor == nil {
		return nil
	}
	deadline := ceilSecond(anchor.Add(policy.Duration.Duration))
	return &deadline
}

// PausedExpiration returns the active paused-retention deadline when the
// Sandbox is in a paused lifecycle state.
func PausedExpiration(sandbox *apiv1alpha2.Sandbox, cfg RetentionConfig) *metav1.Time {
	if sandbox == nil || sandbox.Spec.State != apiv1alpha2.SandboxStatePaused {
		return nil
	}
	pause, err := ReadPause(sandbox)
	if err != nil {
		// Fail closed on malformed record rather than deleting a paused Sandbox.
		return nil
	}
	if pause != nil {
		return boundPausedDeadline(pause.AcceptedAt.Time, pause.PausedExpireTime, cfg)
	}
	if sandbox.Status.Runtime.PausedExpireTime != nil ||
		sandbox.Status.Runtime.State == apiv1alpha2.RuntimePaused ||
		sandbox.Status.Runtime.State == apiv1alpha2.RuntimePublishing {
		return legacyPausedDeadline(sandbox, cfg)
	}
	return nil
}

// EffectiveExpiration returns the single authoritative deadline currently
// governing the Sandbox: paused retention while an accepted pause is active
// (including pre-upgrade paused CRs and pending declarative resumes before
// AcceptResume consumes the pause record), and runtime expireTime otherwise.
func EffectiveExpiration(sandbox *apiv1alpha2.Sandbox, cfg RetentionConfig) *metav1.Time {
	if sandbox == nil {
		return nil
	}
	if sandbox.Annotations[AnnotationPause] != "" {
		pause, err := ReadPause(sandbox)
		if err != nil {
			return nil
		}
		return boundPausedDeadline(pause.AcceptedAt.Time, pause.PausedExpireTime, cfg)
	}
	if (sandbox.Spec.State == apiv1alpha2.SandboxStatePaused &&
		(sandbox.Status.Runtime.State == apiv1alpha2.RuntimePaused || sandbox.Status.Runtime.State == apiv1alpha2.RuntimePublishing)) ||
		LegacyPausedCheckpoint(sandbox) {
		return legacyPausedDeadline(sandbox, cfg)
	}
	return RuntimeExpiration(sandbox)
}

func Expired(sandbox *apiv1alpha2.Sandbox, now time.Time, cfg RetentionConfig) bool {
	deadline := EffectiveExpiration(sandbox, cfg)
	return deadline != nil && !now.Before(deadline.Time)
}

func RequeueAfterForExpiration(deadline *metav1.Time, now time.Time, maxInterval time.Duration) time.Duration {
	if deadline == nil {
		return 0
	}
	remaining := deadline.Sub(now)
	if remaining <= 0 {
		return time.Millisecond
	}
	if remaining < maxInterval {
		return remaining
	}
	return maxInterval
}

// AcceptPause commits the pause lifecycle record atomically alongside
// spec.state=Paused. Idempotent when spec.state is already Paused with an
// active PauseRecord; if spec.state was declaratively flipped back to Running
// before the previous record was consumed, a fresh PauseRecord is created and
// spec.state is persisted as Paused.
func AcceptPause(sandbox *apiv1alpha2.Sandbox, requestID string, now time.Time, cfg RetentionConfig) (*PauseRecord, error) {
	return AcceptPauseWithOptions(sandbox, requestID, now, cfg, PauseOptions{})
}

// AcceptPauseWithOptions commits the pause lifecycle record with optional
// single-use transition hints atomically alongside spec.state=Paused.
func AcceptPauseWithOptions(sandbox *apiv1alpha2.Sandbox, requestID string, now time.Time, cfg RetentionConfig, opts PauseOptions) (*PauseRecord, error) {
	if sandbox.Annotations[AnnotationExpiration] != "" {
		return nil, ErrExpired
	}
	existing, err := ReadPause(sandbox)
	if err != nil {
		return nil, err
	}
	if existing != nil && sandbox.Spec.State == apiv1alpha2.SandboxStatePaused {
		return existing, nil
	}
	if Expired(sandbox, now, cfg) {
		return nil, ErrExpired
	}
	if existing != nil {
		if rt := RuntimeExpiration(sandbox); rt != nil && !now.Before(rt.Time) {
			return nil, ErrExpired
		}
	}
	anchor := now.UTC()
	if (sandbox.Status.Runtime.State == apiv1alpha2.RuntimePaused || sandbox.Status.Runtime.State == apiv1alpha2.RuntimePublishing) &&
		sandbox.Status.Runtime.Checkpoint != nil && sandbox.Status.Runtime.Checkpoint.PausedAt != nil {
		anchor = sandbox.Status.Runtime.Checkpoint.PausedAt.UTC()
	}
	policy := EffectivePausedRetention(sandbox, cfg)
	pausedDeadline := computePausedDeadline(anchor, policy, cfg)
	record := &PauseRecord{
		ID:                 fmt.Sprintf("%s/%s/%d", sandbox.UID, sandbox.ResourceVersion, sandbox.Generation),
		RequestID:          requestID,
		PreGeneration:      sandbox.Generation,
		AcceptedAt:         metav1.NewMicroTime(anchor),
		OriginalExpireTime: RuntimeExpiration(sandbox).DeepCopy(),
		SpecExpireTime:     sandbox.Spec.ExpireTime.DeepCopy(),
		PausedExpireTime:   pausedDeadline,
		Optimize:           opts.Optimize,
	}
	if err := setRecord(sandbox, AnnotationPause, record); err != nil {
		return nil, err
	}
	sandbox.Spec.State = apiv1alpha2.SandboxStatePaused
	return record, nil
}

// ApplyPausedRetentionUpdate updates spec.pausedRetention and, when an active
// pause is in effect, atomically recomputes PauseRecord.PausedExpireTime from
// pause acceptance. It rejects resurrecting an already-expired pause and
// rejects shortening an active pause below now so callers delete explicitly.
func ApplyPausedRetentionUpdate(sandbox *apiv1alpha2.Sandbox, requested *apiv1alpha2.PausedRetentionPolicy, now time.Time, cfg RetentionConfig) error {
	if requested == nil {
		return errors.New("paused_retention is required")
	}
	if err := ValidatePausedRetention(requested, cfg); err != nil {
		return err
	}
	if sandbox.Annotations[AnnotationExpiration] != "" || PausedExpired(sandbox) {
		return ErrExpired
	}
	pause, err := ReadPause(sandbox)
	if err != nil {
		return err
	}
	if pause != nil {
		if Expired(sandbox, now, cfg) {
			return ErrExpired
		}
		newDeadline := computePausedDeadline(pause.AcceptedAt.Time, requested, cfg)
		if newDeadline != nil && !newDeadline.Time.After(now) {
			return ErrPausedRetentionElapsed
		}
		pause.PausedExpireTime = newDeadline.DeepCopy()
		if err := setRecord(sandbox, AnnotationPause, pause); err != nil {
			return err
		}
		sandbox.Spec.PausedRetention = requested.DeepCopy()
		return nil
	}
	if LegacyPausedCheckpoint(sandbox) {
		if Expired(sandbox, now, cfg) {
			return ErrExpired
		}
		if sandbox.Spec.State == apiv1alpha2.SandboxStatePaused {
			anchorTime := now.UTC()
			if anchor := pausedAnchor(sandbox); anchor != nil && !anchor.IsZero() {
				anchorTime = anchor.UTC()
			}
			newDeadline := computePausedDeadline(anchorTime, requested, cfg)
			if newDeadline != nil && !newDeadline.Time.After(now) {
				return ErrPausedRetentionElapsed
			}
			record := &PauseRecord{
				ID:                 fmt.Sprintf("%s/%s/%d", sandbox.UID, sandbox.ResourceVersion, sandbox.Generation),
				PreGeneration:      sandbox.Generation,
				AcceptedAt:         metav1.NewMicroTime(anchorTime),
				OriginalExpireTime: RuntimeExpiration(sandbox).DeepCopy(),
				SpecExpireTime:     sandbox.Spec.ExpireTime.DeepCopy(),
				PausedExpireTime:   newDeadline,
			}
			if err := setRecord(sandbox, AnnotationPause, record); err != nil {
				return err
			}
		}
		sandbox.Spec.PausedRetention = requested.DeepCopy()
		return nil
	}
	sandbox.Spec.PausedRetention = requested.DeepCopy()
	return nil
}

// PausedRetentionNeedsSync reports whether a paused Sandbox's spec.pausedRetention
// diverges from the active PauseRecord deadline and the pause has not yet
// expired under its existing deadline.
func PausedRetentionNeedsSync(sandbox *apiv1alpha2.Sandbox, now time.Time, cfg RetentionConfig) bool {
	if sandbox == nil || sandbox.Spec.State != apiv1alpha2.SandboxStatePaused || sandbox.Annotations[AnnotationExpiration] != "" {
		return false
	}
	pause, err := ReadPause(sandbox)
	if err != nil || pause == nil {
		return false
	}
	currentDeadline := boundPausedDeadline(pause.AcceptedAt.Time, pause.PausedExpireTime, cfg)
	if currentDeadline != nil && !now.Before(currentDeadline.Time) {
		return false
	}
	wantDeadline := computePausedDeadline(pause.AcceptedAt.Time, EffectivePausedRetention(sandbox, cfg), cfg)
	return !equalTimePtr(currentDeadline, wantDeadline)
}

// SyncPausedRetentionDeadline reconciles a declarative spec.pausedRetention
// update into the active PauseRecord. It never extends a pause that has already
// elapsed under its previous deadline.
func SyncPausedRetentionDeadline(sandbox *apiv1alpha2.Sandbox, now time.Time, cfg RetentionConfig) (bool, error) {
	if sandbox == nil || sandbox.Spec.State != apiv1alpha2.SandboxStatePaused || sandbox.Annotations[AnnotationExpiration] != "" {
		return false, nil
	}
	pause, err := ReadPause(sandbox)
	if err != nil || pause == nil {
		return false, err
	}
	currentDeadline := boundPausedDeadline(pause.AcceptedAt.Time, pause.PausedExpireTime, cfg)
	wantDeadline := computePausedDeadline(pause.AcceptedAt.Time, EffectivePausedRetention(sandbox, cfg), cfg)
	if equalTimePtr(currentDeadline, wantDeadline) {
		return false, nil
	}
	if currentDeadline != nil && !now.Before(currentDeadline.Time) {
		return false, nil
	}
	pause.PausedExpireTime = wantDeadline.DeepCopy()
	if err := setRecord(sandbox, AnnotationPause, pause); err != nil {
		return false, err
	}
	return true, nil
}

// PauseTimedOut reports whether a pre-release pause (no committed checkpoint)
// has exceeded the configured pause capture timeout.
func PauseTimedOut(sandbox *apiv1alpha2.Sandbox, now time.Time, cfg RetentionConfig) bool {
	if sandbox == nil || sandbox.Spec.State != apiv1alpha2.SandboxStatePaused || sandbox.Status.Runtime.Checkpoint != nil {
		return false
	}
	pause, err := ReadPause(sandbox)
	if err != nil || pause == nil {
		return false
	}
	norm := cfg.Normalized()
	return !now.Before(pause.AcceptedAt.Add(norm.PauseTimeout))
}

// ApplyPauseRollback reverts spec.state to Running after a pre-release pause
// failure or timeout. When grantGrace is true and the Sandbox has not yet
// consumed its one-shot rollback grace in the current runtime epoch, a near or
// passed original deadline is extended to now + PauseRollbackGrace.
func ApplyPauseRollback(sandbox *apiv1alpha2.Sandbox, now time.Time, cfg RetentionConfig, grantGrace bool) *metav1.Time {
	pause, _ := ReadPause(sandbox)
	var original *metav1.Time
	if pause != nil {
		original = pause.OriginalExpireTime.DeepCopy()
	} else {
		original = RuntimeExpiration(sandbox).DeepCopy()
	}
	sandbox.Spec.State = apiv1alpha2.SandboxStateRunning
	ClearPause(sandbox)
	if original == nil {
		sandbox.Spec.ExpireTime = nil
		return nil
	}
	norm := cfg.Normalized()
	graceApplied := sandbox.Annotations != nil && sandbox.Annotations[AnnotationPauseGraceApplied] != ""
	if grantGrace && !graceApplied && norm.PauseRollbackGrace > 0 {
		floor := ceilSecond(now.UTC().Add(norm.PauseRollbackGrace))
		if floor.After(original.Time) {
			sandbox.Spec.ExpireTime = &floor
			if sandbox.Annotations == nil {
				sandbox.Annotations = make(map[string]string)
			}
			sandbox.Annotations[AnnotationPauseGraceApplied] = annotationValueTrue
			return sandbox.Spec.ExpireTime.DeepCopy()
		}
	}
	sandbox.Spec.ExpireTime = original.DeepCopy()
	return sandbox.Spec.ExpireTime.DeepCopy()
}

// CancelPreReleasePause cancels an in-flight pause before any checkpoint is
// committed and restores the original runtime expiry without granting grace.
func CancelPreReleasePause(sandbox *apiv1alpha2.Sandbox) {
	pause, _ := ReadPause(sandbox)
	sandbox.Spec.State = apiv1alpha2.SandboxStateRunning
	if pause != nil {
		sandbox.Spec.ExpireTime = pause.OriginalExpireTime.DeepCopy()
	}
	ClearPause(sandbox)
}

// ResumeDeadline computes the fresh runtime deadline for resuming a
// checkpointed Sandbox.
func ResumeDeadline(sandbox *apiv1alpha2.Sandbox, pause *PauseRecord, explicitUnix *int64, now time.Time, cfg RetentionConfig) (*metav1.Time, error) {
	if explicitUnix != nil {
		deadline := time.Unix(*explicitUnix, 0).UTC()
		if *explicitUnix <= 0 || !deadline.After(now) {
			return nil, ErrInvalidResumeDeadline
		}
		value := metav1.NewTime(deadline)
		return &value, nil
	}
	var hadDeadline bool
	if pause != nil {
		hadDeadline = pause.OriginalExpireTime != nil
	} else {
		hadDeadline = RuntimeExpiration(sandbox) != nil
	}
	if !hadDeadline {
		return nil, nil //nolint:nilnil // Unlimited Sandboxes stay unlimited on omitted resume deadline.
	}
	norm := cfg.Normalized()
	value := ceilSecond(now.UTC().Add(norm.DefaultResumeTimeout))
	return &value, nil
}

// AcceptResume commits spec.state=Running, the fresh runtime deadline, pause
// consumption, and the idempotent resume decision in one CR update.
func AcceptResume(sandbox *apiv1alpha2.Sandbox, pause *PauseRecord, requestID string, explicitUnix *int64, deadline *metav1.Time) error {
	pauseID := ""
	if pause != nil {
		pauseID = pause.ID
	}
	var explicitCopy *int64
	if explicitUnix != nil {
		v := *explicitUnix
		explicitCopy = &v
	}
	record := &ResumeRecord{
		PauseID:          pauseID,
		RequestID:        requestID,
		PreGeneration:    sandbox.Generation,
		Deadline:         deadline.DeepCopy(),
		ExplicitDeadline: explicitCopy,
	}
	if sandbox.Status.Runtime.Checkpoint != nil {
		record.CheckpointID = sandbox.Status.Runtime.Checkpoint.CheckpointID
	}
	if err := setRecord(sandbox, AnnotationResume, record); err != nil {
		return err
	}
	sandbox.Spec.State = apiv1alpha2.SandboxStateRunning
	sandbox.Spec.ExpireTime = deadline.DeepCopy()
	ClearPause(sandbox)
	ClearPauseGrace(sandbox)
	return nil
}

func ClearPause(sandbox *apiv1alpha2.Sandbox) {
	if sandbox != nil && sandbox.Annotations != nil {
		delete(sandbox.Annotations, AnnotationPause)
	}
}

func ClearPauseGrace(sandbox *apiv1alpha2.Sandbox) {
	if sandbox != nil && sandbox.Annotations != nil {
		delete(sandbox.Annotations, AnnotationPauseGraceApplied)
	}
}

func PausedExpired(sandbox *apiv1alpha2.Sandbox) bool {
	return sandbox != nil && sandbox.Annotations != nil && sandbox.Annotations[AnnotationPausedExpired] != ""
}

func MarkPausedExpired(sandbox *apiv1alpha2.Sandbox) {
	if sandbox == nil {
		return
	}
	if sandbox.Annotations == nil {
		sandbox.Annotations = make(map[string]string)
	}
	sandbox.Annotations[AnnotationPausedExpired] = annotationValueTrue
}

func VolumeReconcilePending(sandbox *apiv1alpha2.Sandbox) bool {
	return sandbox != nil && sandbox.Annotations != nil && sandbox.Annotations[AnnotationVolumeReconcilePending] != ""
}

func MarkVolumeReconcilePending(sandbox *apiv1alpha2.Sandbox) {
	if sandbox == nil {
		return
	}
	if sandbox.Annotations == nil {
		sandbox.Annotations = make(map[string]string)
	}
	sandbox.Annotations[AnnotationVolumeReconcilePending] = annotationValueTrue
}

func Clear(sandbox *apiv1alpha2.Sandbox) {
	if sandbox == nil || sandbox.Annotations == nil {
		return
	}
	delete(sandbox.Annotations, AnnotationPause)
	delete(sandbox.Annotations, AnnotationResume)
	delete(sandbox.Annotations, AnnotationPauseGraceApplied)
	delete(sandbox.Annotations, AnnotationPausedExpired)
}

func setRecord(sandbox *apiv1alpha2.Sandbox, name string, record any) error {
	encoded, err := json.Marshal(record)
	if err != nil {
		return err
	}
	if sandbox.Annotations == nil {
		sandbox.Annotations = make(map[string]string)
	}
	sandbox.Annotations[name] = string(encoded)
	return nil
}

func ceilSecond(t time.Time) metav1.Time {
	utc := t.UTC()
	truncated := utc.Truncate(time.Second)
	if truncated.Before(utc) {
		truncated = truncated.Add(time.Second)
	}
	return metav1.NewTime(truncated)
}
