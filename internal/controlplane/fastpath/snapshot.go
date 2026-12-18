package fastpath

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	oteltrace "go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	orchestration "fast-sandbox/internal/controlplane/orchestrator"
	"fast-sandbox/internal/controlplane/reconciler"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// templateNamePattern mirrors the SandboxSnapshot CRD templateName validation
// (itself the SandboxTemplate indexKey pattern).
var templateNamePattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*(/[a-zA-Z0-9._-]+)*(:[a-zA-Z0-9._-]{1,127})?$`)

func validateTemplateName(name string) error {
	if name == "" {
		return errors.New("template_name is required")
	}
	if len(name) > 255 || !templateNamePattern.MatchString(name) {
		return fmt.Errorf("template_name %q is invalid", name)
	}
	return nil
}

// validateSnapshotMode accepts the defined proto enum values only. proto3
// preserves unrecognized enum numbers, so an out-of-band value must be
// rejected before it reaches the hash or the persisted intent.
func validateSnapshotMode(mode fastpathv2.SnapshotMode) error {
	switch mode {
	case fastpathv2.SnapshotMode_SNAPSHOT_MODE_UNSPECIFIED,
		fastpathv2.SnapshotMode_SNAPSHOT_MODE_FULL,
		fastpathv2.SnapshotMode_SNAPSHOT_MODE_ROOTFS_ONLY:
		return nil
	default:
		return fmt.Errorf("unknown snapshot mode %d", int32(mode))
	}
}

// snapshotSpecMode resolves the proto mode onto the CRD spec value: only
// ROOT_FS_ONLY changes the persisted intent; UNSPECIFIED and FULL both mean
// Full.
func snapshotSpecMode(mode fastpathv2.SnapshotMode) apiv1alpha2.SandboxSnapshotMode {
	if mode == fastpathv2.SnapshotMode_SNAPSHOT_MODE_ROOTFS_ONLY {
		return apiv1alpha2.SandboxSnapshotModeRootfsOnly
	}
	return apiv1alpha2.SandboxSnapshotModeFull
}

// protoSnapshotMode maps the CRD mode back onto the proto enum. The status
// mode is the fastlet-confirmed artifact class; an absent value is a legacy
// Full snapshot.
func protoSnapshotMode(mode apiv1alpha2.SandboxSnapshotMode) fastpathv2.SnapshotMode {
	if apiv1alpha2.NormalizeSandboxSnapshotMode(mode) == apiv1alpha2.SandboxSnapshotModeRootfsOnly {
		return fastpathv2.SnapshotMode_SNAPSHOT_MODE_ROOTFS_ONLY
	}
	return fastpathv2.SnapshotMode_SNAPSHOT_MODE_FULL
}

// SnapshotSpecHash returns a deterministic digest of the immutable snapshot
// intent. The transport-only request_id is excluded from the identity. The
// caller must have normalized the namespace (CreateSandboxSnapshot rewrites
// an omitted namespace to the server default before hashing, mirroring
// CreateSandbox), so an omitted-namespace request and its explicit replay
// hash identically. Mode is normalized the same way: UNSPECIFIED (absent)
// and explicit FULL are the same effective intent, so both collapse to
// UNSPECIFIED before hashing — the field is then omitted from the
// marshaled bytes and every Full request, including replays of pre-mode
// requests, keeps its historical hash.
func SnapshotSpecHash(request *fastpathv2.CreateSandboxSnapshotRequest) (string, error) {
	if request == nil {
		return "", errors.New("snapshot request is required")
	}
	normalized := proto.Clone(request).(*fastpathv2.CreateSandboxSnapshotRequest)
	normalized.RequestId = ""
	if normalized.Mode == fastpathv2.SnapshotMode_SNAPSHOT_MODE_FULL {
		normalized.Mode = fastpathv2.SnapshotMode_SNAPSHOT_MODE_UNSPECIFIED
	}
	payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(normalized)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:]), nil
}

func snapshotFromCreateRequest(request *fastpathv2.CreateSandboxSnapshotRequest, sandbox *apiv1alpha2.Sandbox, specHash string) *apiv1alpha2.SandboxSnapshot {
	labels := map[string]string{assignment.LabelCreatedBy: "fastpath"}
	for name, value := range request.Metadata {
		labels[metadataLabelKey(name)] = value
	}
	annotations := map[string]string{
		assignment.AnnotationRequestID:       request.RequestId,
		assignment.AnnotationCreateSpecHash:  specHash,
		assignment.AnnotationSnapshotPoolRef: sandbox.Spec.PoolRef,
	}
	if sandbox.Spec.Image != "" {
		annotations[assignment.AnnotationSnapshotSourceImage] = reconciler.CanonicalOCIReference(sandbox.Spec.Image)
	}
	spec := apiv1alpha2.SandboxSnapshotSpec{
		SandboxRef: apiv1alpha2.SandboxRef{
			Name: sandbox.Name, Namespace: sandbox.Namespace, UID: sandbox.UID,
		},
		TemplateName: request.TemplateName,
		Mode:         snapshotSpecMode(request.Mode),
	}
	if request.TtlSecondsAfterFinished != nil {
		ttl := *request.TtlSecondsAfterFinished
		spec.TTLSecondsAfterFinished = &ttl
	}
	if request.DeleteManifestOnTtl != nil {
		del := *request.DeleteManifestOnTtl
		spec.DeleteManifestOnTTL = &del
	}
	return &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name: request.RequestId, Namespace: sandbox.Namespace, Labels: labels,
			Finalizers:  []string{assignment.SnapshotCleanupFinalizer},
			Annotations: annotations,
		},
		Spec: spec,
	}
}

func (s *Server) CreateSandboxSnapshot(ctx context.Context, request *fastpathv2.CreateSandboxSnapshotRequest) (*fastpathv2.CreateSandboxSnapshotResponse, error) {
	if request == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if err := ValidateRequestID(request.RequestId); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if request.TemplateName != "" {
		if err := validateTemplateName(request.TemplateName); err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
	}
	if err := validateSnapshotMode(request.Mode); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := validateMetadata(request.Metadata); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if request.TtlSecondsAfterFinished != nil && *request.TtlSecondsAfterFinished < 0 {
		return nil, status.Error(codes.InvalidArgument, "ttl_seconds_after_finished must be non-negative")
	}
	// Normalize the namespace on the request itself (CreateSandbox pattern)
	// so the spec hash of an omitted-namespace request matches its explicit
	// replay under a configured default namespace.
	if request.Sandbox != nil && request.Sandbox.NamespacedName != nil && request.Sandbox.NamespacedName.Namespace == "" {
		request.Sandbox.NamespacedName.Namespace = s.defaultNamespace()
	}
	sandbox, err := s.sandboxFromReference(ctx, request.Sandbox)
	if err != nil {
		return nil, err
	}
	if request.TemplateName == "" && !strings.HasPrefix(sandbox.Spec.Image, ocitemplate.Prefix) {
		return nil, status.Error(codes.InvalidArgument, "template_name is required for a native snapshot")
	}
	// Rootfs-only admission is gated by fastlet capability, not by the
	// artifact path: the orchestrator requires rootfsOnlySnapshots for an
	// OCI source and nativeRootfsOnlySnapshots for a native one, and the
	// Fastlet re-checks the effective source authoritatively (fail-closed).
	ctx = observability.WithIdentity(ctx, observability.Identity{
		RequestID: request.RequestId, Namespace: sandbox.Namespace, SandboxName: sandbox.Name, SandboxUID: string(sandbox.UID),
	})
	if sandbox.Status.Runtime.State != apiv1alpha2.RuntimeReady {
		// The CR status is a lagging projection: a Sandbox created with
		// completion=READY can be serving while the reconciler has not
		// written Ready yet. Confirm against the assigned fastlet (the
		// authoritative runtime observation) before rejecting.
		live, _, _, inspectErr := s.inspectAssignedSandbox(ctx, sandbox)
		if inspectErr != nil || live == nil || live.Runtime == nil || live.Runtime.State != fastpathv2.RuntimeState_RUNTIME_STATE_READY {
			return nil, status.Errorf(codes.FailedPrecondition, "Sandbox runtime is %q; snapshot requires a Ready Sandbox", sandbox.Status.Runtime.State)
		}
	}
	specHash, err := SnapshotSpecHash(request)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "hash snapshot request: %v", err)
	}
	if err := s.checkSnapshotReentrancy(ctx, sandbox, request.TemplateName, snapshotSelfKey(sandbox.Namespace, request.RequestId)); err != nil {
		return nil, err
	}
	snapshot := snapshotFromCreateRequest(request, sandbox, specHash)
	// The Controller reconcile that may trigger this intent first runs under
	// WithoutTracing; persist the request's trace so it can continue it. Only
	// a sampled trace is worth persisting: the trigger ignores an unsampled
	// parent, which would only clutter the object.
	if oteltrace.SpanContextFromContext(ctx).IsSampled() {
		requestTrace := observability.TraceFromContext(ctx)
		snapshot.Annotations[assignment.AnnotationTraceParent] = requestTrace.Parent
		if requestTrace.State != "" {
			snapshot.Annotations[assignment.AnnotationTraceState] = requestTrace.State
		}
	}
	snapshot, err = s.acceptSnapshotIntent(ctx, snapshot)
	if err != nil {
		return nil, err
	}
	return s.triggerSnapshot(ctx, snapshot, sandbox)
}

// checkSnapshotReentrancy rejects the request while any non-terminal snapshot
// holds the same Sandbox or the same template name. The template-name check
// is cluster-wide because the published image index is a global key
// (index/<sha256(templateName)>.json): two namespaces snapshotting to one
// name would silently overwrite each other's artifacts. This is a UX
// pre-check only — the authoritative Sandbox fence lives on the Fastlet and
// the cache may lag a concurrent create — so a residual cross-namespace race
// degrades to last-writer-wins at publish time rather than breaking
// correctness of a single snapshot.
func (s *Server) checkSnapshotReentrancy(ctx context.Context, sandbox *apiv1alpha2.Sandbox, templateName, selfKey string) error {
	if s.RouteCache == nil || sandbox.UID == "" {
		return s.checkSnapshotReentrancyUnfiltered(ctx, sandbox, templateName, selfKey)
	}

	// Both lookups span every watched namespace. Snapshot objects can refer
	// to a source in another namespace, and template keys are global.
	for _, match := range [...]struct{ field, value string }{
		{reconciler.SnapshotSandboxUIDIndex, string(sandbox.UID)},
		{reconciler.SnapshotTemplateNameIndex, templateName},
	} {
		if match.value == "" {
			continue
		}
		var list apiv1alpha2.SandboxSnapshotList
		if err := s.RouteCache.List(ctx, &list, client.MatchingFields{match.field: match.value}); err != nil {
			klog.FromContext(ctx).V(4).Info("Snapshot conflict index lookup failed; scanning snapshots", "index", match.field, "err", err)
			return s.checkSnapshotReentrancyUnfiltered(ctx, sandbox, templateName, selfKey)
		}
		if err := snapshotReentrancyConflict(list.Items, sandbox, templateName, selfKey); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) checkSnapshotReentrancyUnfiltered(ctx context.Context, sandbox *apiv1alpha2.Sandbox, templateName, selfKey string) error {
	if s.RouteCache != nil {
		var list apiv1alpha2.SandboxSnapshotList
		if err := s.RouteCache.List(ctx, &list); err == nil {
			return snapshotReentrancyConflict(list.Items, sandbox, templateName, selfKey)
		}
	}
	var list apiv1alpha2.SandboxSnapshotList
	if err := s.K8sClient.List(ctx, &list); err != nil {
		return grpcKubernetesError(err)
	}
	return snapshotReentrancyConflict(list.Items, sandbox, templateName, selfKey)
}

func snapshotReentrancyConflict(items []apiv1alpha2.SandboxSnapshot, sandbox *apiv1alpha2.Sandbox, templateName, selfKey string) error {
	for index := range items {
		item := &items[index]
		if snapshotSelfKey(item.Namespace, item.Name) == selfKey || item.Status.Phase.Terminal() {
			continue
		}
		sandboxMatch := item.Spec.SandboxRef.Namespace == sandbox.Namespace &&
			item.Spec.SandboxRef.Name == sandbox.Name && item.Spec.SandboxRef.UID == sandbox.UID
		// The sandbox fence covers only the pause window: a snapshot in
		// Publishing no longer touches the VM and does not block the next
		// snapshot of this Sandbox (the template check below still applies
		// to it).
		if sandboxMatch && item.Status.Phase != apiv1alpha2.SandboxSnapshotPhasePublishing {
			return status.Errorf(codes.FailedPrecondition, "Sandbox already has snapshot %q in phase %q; retry once it reaches Publishing", item.Name, item.Status.Phase)
		}
		// The template-name fence holds to terminal: concurrent publishers
		// of one index key would race last-writer-wins on the store.
		if templateName != "" && item.Spec.TemplateName == templateName {
			return status.Errorf(codes.FailedPrecondition, "template name %q is held by snapshot %s/%s in phase %q; retry after it terminates", templateName, item.Namespace, item.Name, item.Status.Phase)
		}
	}
	return nil
}

func snapshotSelfKey(namespace, name string) string { return namespace + "/" + name }

// acceptSnapshotIntent persists the snapshot intent idempotently: an
// AlreadyExists with the same request-id and spec hash replays the persisted
// object, anything else is a conflict.
func (s *Server) acceptSnapshotIntent(ctx context.Context, snapshot *apiv1alpha2.SandboxSnapshot) (*apiv1alpha2.SandboxSnapshot, error) {
	createCtx, createSpan := observability.Start(ctx, "fastpath.snapshot.intent_create")
	createErr := s.K8sClient.Create(createCtx, snapshot)
	observability.End(createSpan, createErr)
	if createErr == nil {
		// A durable intent write: operators must be able to see that a
		// snapshot object now exists even if the trigger later fails.
		klog.FromContext(ctx).Info("snapshot intent created", "snapshot", snapshot.Name)
		return snapshot, nil
	} else if !apierrors.IsAlreadyExists(createErr) {
		return nil, grpcKubernetesError(createErr)
	}
	var existing apiv1alpha2.SandboxSnapshot
	getErr := s.K8sClient.Get(ctx, client.ObjectKeyFromObject(snapshot), &existing)
	if getErr != nil {
		return nil, grpcKubernetesError(errors.Join(createErr, getErr))
	}
	if existing.Annotations[assignment.AnnotationRequestID] != snapshot.Annotations[assignment.AnnotationRequestID] ||
		existing.Annotations[assignment.AnnotationCreateSpecHash] != snapshot.Annotations[assignment.AnnotationCreateSpecHash] {
		return nil, status.Errorf(codes.AlreadyExists, "SandboxSnapshot name %q belongs to another snapshot intent", snapshot.Name)
	}
	return existing.DeepCopy(), nil
}

// defaultSnapshotPollBackoff paces ObserveSnapshot retries when an older
// Fastlet or a non-local-consumable task returns before reaching the
// consumable point.
var defaultSnapshotPollBackoff = []time.Duration{
	100 * time.Millisecond,
	250 * time.Millisecond,
	500 * time.Millisecond,
	time.Second,
}

// triggerSnapshot performs the direct Fastlet call after the intent is
// persisted and blocks until the snapshot reaches a consumable point
// (Publishing with LocalConsumable=true, or Succeeded) or fails. Deterministic
// rejections mark the object Failed; ambient unavailability on initial trigger
// keeps the intent Pending for the Controller.
func (s *Server) triggerSnapshot(ctx context.Context, snapshot *apiv1alpha2.SandboxSnapshot, sandbox *apiv1alpha2.Sandbox) (*fastpathv2.CreateSandboxSnapshotResponse, error) {
	orchestrator, err := s.orchestrator()
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if isDeletingWithoutArtifactRetention(snapshot) {
		return nil, status.Error(codes.FailedPrecondition, "SandboxSnapshot is being deleted")
	}
	if resp, done, doneErr := s.consumableOrFailedSnapshotResponse(snapshot, nil); done {
		return resp, doneErr
	}
	if snapshot.DeletionTimestamp != nil {
		return nil, status.Error(codes.FailedPrecondition, "SandboxSnapshot is being deleted")
	}
	oteltrace.SpanFromContext(ctx).SetAttributes(
		attribute.String("fast_sandbox.snapshot_name", snapshot.Name),
		attribute.String("fast_sandbox.snapshot_uid", string(snapshot.UID)),
		attribute.String("fast_sandbox.snapshot_mode", string(apiv1alpha2.NormalizeSandboxSnapshotMode(snapshot.Spec.Mode))),
	)
	// A missing envelope only means the Sandbox has no durable placement
	// right now: the trigger failed transitively, and the response still
	// reports a meaningful Pending instead of an unspecified phase.
	envelope, envelopeErr := assignment.EffectiveAssignment(sandbox)
	if envelopeErr != nil {
		klog.FromContext(ctx).Error(envelopeErr, "Failed to read effective assignment while projecting snapshot trigger status", "sandbox", sandbox.Name)
	}
	immediateObserve := snapshot.Status.SnapshotID != ""
	if !immediateObserve {
		observed, callErr := orchestrator.CreateSnapshot(ctx, snapshot, sandbox)
		patchCtx := ctx
		var cancelPatch context.CancelFunc
		if ctx.Err() != nil {
			patchCtx, cancelPatch = context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		}
		updated, patchErr := s.patchSnapshotObservation(patchCtx, snapshot, envelope, observed)
		if cancelPatch != nil {
			cancelPatch()
		}
		if patchErr != nil {
			klog.FromContext(ctx).Error(patchErr, "Patch initial SandboxSnapshot status", "snapshot", snapshot.Name)
		} else {
			snapshot = updated
		}
		if callErr != nil {
			if code, reason, message, deterministic := snapshotRejection(callErr); deterministic {
				if _, markErr := s.markSnapshotFailed(ctx, client.ObjectKeyFromObject(snapshot), reason, message); markErr != nil {
					klog.FromContext(ctx).Error(markErr, "Mark SandboxSnapshot Failed", "snapshot", snapshot.Name)
				}
				return nil, status.Error(code, message)
			}
			if ctx.Err() != nil {
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			klog.FromContext(ctx).Error(callErr, "SandboxSnapshot intent persisted; Controller will trigger", "snapshot", snapshot.Name)
			return &fastpathv2.CreateSandboxSnapshotResponse{Snapshot: snapshotInfo(snapshot)}, nil
		}
		if resp, done, doneErr := s.consumableOrFailedSnapshotResponse(snapshot, observed); done {
			if snapshot.Status.Phase.Terminal() {
				ackTerminalSnapshotBestEffort(ctx, orchestrator, snapshot, sandbox)
			}
			return resp, doneErr
		}
	}
	return s.waitSnapshotConsumable(ctx, orchestrator, snapshot, sandbox, envelope, immediateObserve)
}

func ackTerminalSnapshotBestEffort(ctx context.Context, orchestrator *orchestration.Orchestrator, snapshot *apiv1alpha2.SandboxSnapshot, sandbox *apiv1alpha2.Sandbox) {
	if orchestrator == nil || snapshot == nil || sandbox == nil || snapshot.Status.SnapshotID == "" {
		return
	}
	ackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if delErr := orchestrator.DeleteSnapshot(ackCtx, snapshot, sandbox); delErr != nil {
		var failure *fastletapi.FastletError
		if !errors.As(delErr, &failure) || failure.Code != fastletapi.ErrorNotFound {
			klog.FromContext(ctx).Error(delErr, "Terminal snapshot task cleanup deferred", "snapshot", snapshot.Name)
		}
	}
}

func (s *Server) consumableOrFailedSnapshotResponse(snapshot *apiv1alpha2.SandboxSnapshot, observed *fastletapi.SnapshotStatus) (*fastpathv2.CreateSandboxSnapshotResponse, bool, error) {
	if snapshot.Status.Phase == apiv1alpha2.SandboxSnapshotPhaseFailed || (observed != nil && observed.Phase == fastletapi.SnapshotPhaseFailed) {
		return nil, true, failedSnapshotError(snapshot, observed)
	}
	if snapshot.Status.Phase == apiv1alpha2.SandboxSnapshotPhaseSucceeded {
		return &fastpathv2.CreateSandboxSnapshotResponse{Snapshot: snapshotInfo(snapshot)}, true, nil
	}
	if snapshot.Status.Phase == apiv1alpha2.SandboxSnapshotPhasePublishing && snapshot.Status.LocalConsumable {
		if snapshot.DeletionTimestamp == nil {
			s.recordPublishingSnapshot(snapshot)
		}
		return &fastpathv2.CreateSandboxSnapshotResponse{Snapshot: snapshotInfo(snapshot)}, true, nil
	}
	return nil, false, nil
}

func isDeletingWithoutArtifactRetention(snapshot *apiv1alpha2.SandboxSnapshot) bool {
	return snapshot != nil && snapshot.DeletionTimestamp != nil &&
		snapshot.Annotations[assignment.AnnotationSnapshotRetainArtifact] != assignment.SnapshotRetainArtifactTrue
}

func (s *Server) waitSnapshotConsumable(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	snapshot *apiv1alpha2.SandboxSnapshot,
	sandbox *apiv1alpha2.Sandbox,
	envelope *assignment.AssignmentEnvelope,
	immediate bool,
) (*fastpathv2.CreateSandboxSnapshotResponse, error) {
	for attempt := 0; ; attempt++ {
		if err := s.waitSnapshotPollTick(ctx, attempt, immediate); err != nil {
			return nil, err
		}
		observed, obsErr := orchestrator.ObserveSnapshot(ctx, snapshot, sandbox)
		if obsErr != nil {
			if resp, updated, terminalErr, stop := s.handleObserveSnapshotError(ctx, snapshot, obsErr); stop {
				return resp, terminalErr
			} else if updated != nil {
				snapshot = updated
			}
			continue
		}
		if observed != nil && snapshotObservationChanged(snapshot, observed) {
			if updated, patchErr := s.patchSnapshotObservation(ctx, snapshot, envelope, observed); patchErr != nil {
				klog.FromContext(ctx).Error(patchErr, "Patch observed SandboxSnapshot status", "snapshot", snapshot.Name)
			} else {
				snapshot = updated
			}
		}
		if resp, done, doneErr := s.consumableOrFailedSnapshotResponse(snapshot, observed); done {
			if snapshot.Status.Phase.Terminal() {
				ackTerminalSnapshotBestEffort(ctx, orchestrator, snapshot, sandbox)
			}
			return resp, doneErr
		}
		// Even when InspectSnapshot keeps returning the same non-terminal phase
		// (e.g. a wedged Creating task), re-read durable status and enforce the
		// active deadline so a deadline-less caller cannot poll forever.
		if resp, updated, terminalErr, stop := s.recheckDurableSnapshotAndDeadline(ctx, snapshot); stop {
			return resp, terminalErr
		} else if updated != nil {
			snapshot = updated
		}
	}
}

func (s *Server) waitSnapshotPollTick(ctx context.Context, attempt int, immediate bool) error {
	if immediate && attempt == 0 {
		if err := ctx.Err(); err != nil {
			return status.FromContextError(err).Err()
		}
		return nil
	}
	backoffAttempt := attempt
	if immediate {
		backoffAttempt = attempt - 1
	}
	timer := time.NewTimer(s.pollBackoffForAttempt(backoffAttempt))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case <-timer.C:
		return nil
	}
}

func (s *Server) handleObserveSnapshotError(ctx context.Context, snapshot *apiv1alpha2.SandboxSnapshot, obsErr error) (*fastpathv2.CreateSandboxSnapshotResponse, *apiv1alpha2.SandboxSnapshot, error, bool) {
	if ctx.Err() != nil {
		return nil, nil, status.FromContextError(ctx.Err()).Err(), true
	}
	// Check durable CR status before classifying Fastlet errors: when a short
	// TTL or concurrent controller reconcile acknowledges and deletes the
	// Fastlet task right as it reaches Succeeded, ObserveSnapshot returns
	// ErrorNotFound even though the durable CR already carries the completed
	// snapshot status.
	resp, refreshed, err, stop := s.checkDurableSnapshotStatus(ctx, snapshot)
	if stop {
		return resp, refreshed, err, true
	}
	if refreshed != nil {
		snapshot = refreshed
	}
	if code, reason, message, deterministic := snapshotRejection(obsErr); deterministic {
		if _, markErr := s.markSnapshotFailed(ctx, client.ObjectKeyFromObject(snapshot), reason, message); markErr != nil {
			klog.FromContext(ctx).Error(markErr, "Mark SandboxSnapshot Failed", "snapshot", snapshot.Name)
		}
		return nil, nil, status.Error(code, message), true
	}
	if deadlineErr, exceeded := s.checkSnapshotActiveDeadline(ctx, snapshot); exceeded {
		return nil, snapshot, deadlineErr, true
	}
	klog.FromContext(ctx).V(2).Info("transient ObserveSnapshot failure while waiting for consumable point; retrying",
		"snapshot", snapshot.Name, "err", obsErr)
	return nil, snapshot, nil, false
}

func (s *Server) recheckDurableSnapshotAndDeadline(ctx context.Context, snapshot *apiv1alpha2.SandboxSnapshot) (*fastpathv2.CreateSandboxSnapshotResponse, *apiv1alpha2.SandboxSnapshot, error, bool) {
	resp, refreshed, err, stop := s.checkDurableSnapshotStatus(ctx, snapshot)
	if stop {
		return resp, refreshed, err, true
	}
	if refreshed != nil {
		snapshot = refreshed
	}
	if deadlineErr, exceeded := s.checkSnapshotActiveDeadline(ctx, snapshot); exceeded {
		return nil, snapshot, deadlineErr, true
	}
	return nil, snapshot, nil, false
}

func (s *Server) checkDurableSnapshotStatus(ctx context.Context, snapshot *apiv1alpha2.SandboxSnapshot) (*fastpathv2.CreateSandboxSnapshotResponse, *apiv1alpha2.SandboxSnapshot, error, bool) {
	if s.K8sClient == nil {
		return nil, nil, nil, false
	}
	var current apiv1alpha2.SandboxSnapshot
	if err := s.K8sClient.Get(ctx, client.ObjectKeyFromObject(snapshot), &current); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil, status.Error(codes.NotFound, "SandboxSnapshot was deleted while waiting for completion"), true
		}
		return nil, nil, nil, false
	}
	if isDeletingWithoutArtifactRetention(&current) {
		return nil, &current, status.Error(codes.FailedPrecondition, "SandboxSnapshot is being deleted"), true
	}
	if resp, done, doneErr := s.consumableOrFailedSnapshotResponse(&current, nil); done {
		return resp, &current, doneErr, true
	}
	if current.DeletionTimestamp != nil {
		return nil, &current, status.Error(codes.FailedPrecondition, "SandboxSnapshot is being deleted"), true
	}
	return nil, &current, nil, false
}

func (s *Server) checkSnapshotActiveDeadline(ctx context.Context, snapshot *apiv1alpha2.SandboxSnapshot) (error, bool) {
	if snapshot == nil || snapshot.CreationTimestamp.IsZero() || snapshot.Status.Phase.Terminal() {
		return nil, false
	}
	deadline := reconciler.SnapshotActiveDeadline
	if snapshot.Status.SnapshotID == "" {
		deadline = reconciler.SnapshotPendingDeadline
	}
	elapsed := s.clockNow().Sub(snapshot.CreationTimestamp.Time)
	if elapsed <= deadline {
		return nil, false
	}
	message := fmt.Sprintf("snapshot did not reach a terminal phase within %s; reentrancy fence released, retry with a new request", elapsed.Round(time.Second))
	if _, markErr := s.markSnapshotFailed(ctx, client.ObjectKeyFromObject(snapshot), "SnapshotDeadlineExceeded", message); markErr != nil {
		klog.FromContext(ctx).Error(markErr, "Mark SandboxSnapshot Failed after active deadline", "snapshot", snapshot.Name)
	}
	return status.Error(codes.DeadlineExceeded, message), true
}

func snapshotObservationChanged(snapshot *apiv1alpha2.SandboxSnapshot, observed *fastletapi.SnapshotStatus) bool {
	return observed.Phase == fastletapi.SnapshotPhaseSucceeded ||
		observed.Phase == fastletapi.SnapshotPhaseFailed ||
		(observed.Phase == fastletapi.SnapshotPhasePublishing && observed.LocalConsumable) ||
		apiv1alpha2.SandboxSnapshotPhase(observed.Phase) != snapshot.Status.Phase ||
		observed.LocalConsumable != snapshot.Status.LocalConsumable
}

func (s *Server) pollBackoffForAttempt(attempt int) time.Duration {
	schedule := s.snapshotPollBackoff
	if len(schedule) == 0 {
		schedule = defaultSnapshotPollBackoff
	}
	if attempt < 0 {
		return schedule[0]
	}
	if attempt >= len(schedule) {
		return schedule[len(schedule)-1]
	}
	return schedule[attempt]
}

func (s *Server) patchSnapshotObservation(
	ctx context.Context,
	snapshot *apiv1alpha2.SandboxSnapshot,
	envelope *assignment.AssignmentEnvelope,
	observed *fastletapi.SnapshotStatus,
) (*apiv1alpha2.SandboxSnapshot, error) {
	patchCtx, patchSpan := observability.Start(ctx, "fastpath.snapshot.status_patch")
	updated, patchErr := s.patchSnapshotStatus(patchCtx, client.ObjectKeyFromObject(snapshot), func(status *apiv1alpha2.SandboxSnapshotStatus) {
		if envelope != nil {
			status.FastletName = envelope.FastletName
			status.FastletPodUID = types.UID(envelope.FastletPodUID)
			// Pin the trigger placement once so Controller observations stay
			// on this fastlet across a later Sandbox reassignment.
			if status.Triggered == nil {
				status.Triggered = &apiv1alpha2.SnapshotTrigger{
					FastletName: envelope.FastletName, FastletPodUID: envelope.FastletPodUID,
					RuntimeInstanceID:  envelope.RuntimeInstanceID,
					InstanceGeneration: envelope.InstanceGeneration, AssignmentAttempt: envelope.Attempt,
				}
			}
		}
		if observed != nil {
			orchestration.ProjectSnapshotStatus(status, snapshot.Spec.Mode, observed)
		} else if status.Phase == "" {
			status.Phase = apiv1alpha2.SandboxSnapshotPhasePending
			status.Message = "SandboxSnapshot intent is persisted and will be triggered by the Controller"
		}
	})
	observability.End(patchSpan, patchErr)
	return updated, patchErr
}

func (s *Server) markSnapshotFailed(ctx context.Context, key client.ObjectKey, reason, message string) (*apiv1alpha2.SandboxSnapshot, error) {
	if reason == "" {
		reason = "SnapshotFailed"
	}
	return s.patchSnapshotStatus(ctx, key, func(status *apiv1alpha2.SandboxSnapshotStatus) {
		now := metav1.Now()
		status.LocalConsumable = false
		status.Phase = apiv1alpha2.SandboxSnapshotPhaseFailed
		status.Message = message
		if status.CompletedAt == nil {
			status.CompletedAt = &now
		}
		apiMeta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type: apiv1alpha2.SandboxSnapshotConditionCompleted, Status: metav1.ConditionFalse,
			Reason: reason, Message: message, LastTransitionTime: now,
		})
	})
}

func failedSnapshotError(snapshot *apiv1alpha2.SandboxSnapshot, observed *fastletapi.SnapshotStatus) error {
	reason := ""
	if observed != nil && observed.Reason != "" {
		reason = observed.Reason
	} else if snapshot != nil {
		if cond := apiMeta.FindStatusCondition(snapshot.Status.Conditions, apiv1alpha2.SandboxSnapshotConditionCompleted); cond != nil && cond.Status == metav1.ConditionFalse {
			reason = cond.Reason
		}
	}
	message := ""
	if snapshot != nil && snapshot.Status.Message != "" {
		message = snapshot.Status.Message
	} else if observed != nil && observed.Message != "" {
		message = observed.Message
	}
	if message == "" {
		message = "snapshot failed"
	}
	return status.Error(snapshotFailureCode(reason), message)
}

func snapshotFailureCode(reason string) codes.Code {
	switch reason {
	case "InsufficientStorage":
		return codes.ResourceExhausted
	case string(fastletapi.ErrorSnapshotUnsupported):
		return codes.Unimplemented
	case string(fastletapi.ErrorSnapshotInProgress), "SnapshotModeDrift", "SandboxDeleting", "SandboxUIDMismatch":
		return codes.FailedPrecondition
	case string(fastletapi.ErrorNotFound), "SandboxNotFound", "SnapshotLost":
		return codes.NotFound
	case string(fastletapi.ErrorConflict), string(fastletapi.ErrorStaleAssignment), string(fastletapi.ErrorStaleGeneration), string(fastletapi.ErrorGenerationFenced):
		return codes.Aborted
	case "SnapshotDeadlineExceeded":
		return codes.DeadlineExceeded
	default:
		return codes.Internal
	}
}

// snapshotRejection classifies a Fastlet snapshot trigger/observe failure. A
// deterministic rejection terminates the snapshot (Failed) — including
// ErrorSnapshotInProgress, the Fastlet's non-reentrancy guard, which the
// client is expected to surface rather than re-trigger blindly. Everything
// else — the transient ErrorDraining state a rolling or restarting Fastlet
// reports, transport failures, and unclassified errors — is retried by the
// Controller.
func snapshotRejection(err error) (codes.Code, string, string, bool) {
	var failure *fastletapi.FastletError
	if !errors.As(err, &failure) {
		return codes.Unavailable, "", err.Error(), false
	}
	switch failure.Code {
	case fastletapi.ErrorSnapshotInProgress:
		return codes.FailedPrecondition, string(failure.Code), failure.Error(), true
	case fastletapi.ErrorSnapshotUnsupported:
		return codes.Unimplemented, string(failure.Code), failure.Error(), true
	case fastletapi.ErrorNotFound:
		return codes.NotFound, string(failure.Code), failure.Error(), true
	case fastletapi.ErrorConflict, fastletapi.ErrorStaleAssignment, fastletapi.ErrorStaleGeneration, fastletapi.ErrorGenerationFenced:
		return codes.Aborted, string(failure.Code), failure.Error(), true
	default:
		return codes.Unavailable, string(failure.Code), failure.Error(), false
	}
}

func (s *Server) GetSandboxSnapshot(ctx context.Context, request *fastpathv2.GetSandboxSnapshotRequest) (*fastpathv2.GetSandboxSnapshotResponse, error) {
	if request == nil || request.Snapshot == nil || request.Snapshot.Name == "" {
		return nil, status.Error(codes.InvalidArgument, "snapshot namespaced name is required")
	}
	key := client.ObjectKey{Namespace: request.Snapshot.Namespace, Name: request.Snapshot.Name}
	if key.Namespace == "" {
		key.Namespace = s.defaultNamespace()
	}
	snapshot, err := s.snapshotByKey(ctx, key)
	if err != nil {
		return nil, err
	}
	if request.ExpectedUid != "" && string(snapshot.UID) != request.ExpectedUid {
		return nil, status.Errorf(codes.Aborted, "SandboxSnapshot UID changed: expected %s, current %s", request.ExpectedUid, snapshot.UID)
	}
	return &fastpathv2.GetSandboxSnapshotResponse{Snapshot: snapshotInfo(snapshot)}, nil
}

func (s *Server) DeleteSandboxSnapshot(ctx context.Context, request *fastpathv2.DeleteSandboxSnapshotRequest) (*fastpathv2.DeleteSandboxSnapshotResponse, error) {
	if request == nil || request.Snapshot == nil || request.Snapshot.NamespacedName == nil || request.Snapshot.NamespacedName.Name == "" {
		return nil, status.Error(codes.InvalidArgument, "snapshot reference is required")
	}
	key := client.ObjectKey{
		Namespace: request.Snapshot.NamespacedName.Namespace, Name: request.Snapshot.NamespacedName.Name,
	}
	if key.Namespace == "" {
		key.Namespace = s.defaultNamespace()
	}
	snapshot, err := s.snapshotByKey(ctx, key)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return &fastpathv2.DeleteSandboxSnapshotResponse{}, nil
		}
		return nil, err
	}
	if request.Snapshot.ExpectedUid != "" && string(snapshot.UID) != request.Snapshot.ExpectedUid {
		return nil, status.Errorf(codes.Aborted, "SandboxSnapshot UID changed: expected %s, current %s", request.Snapshot.ExpectedUid, snapshot.UID)
	}
	uid := snapshot.UID
	hasRetainAnnotation := snapshot.Annotations[assignment.AnnotationSnapshotRetainArtifact] == assignment.SnapshotRetainArtifactTrue
	if !snapshot.DeletionTimestamp.IsZero() && request.RetainArtifact != hasRetainAnnotation {
		return nil, status.Errorf(codes.FailedPrecondition, "SandboxSnapshot %q is already terminating with retain_artifact=%t", snapshot.Name, hasRetainAnnotation)
	}
	if request.RetainArtifact != hasRetainAnnotation {
		// Either set retain-artifact="true" when requested, or clear any stale
		// retain-artifact annotation left behind by an interrupted non-atomic
		// TTL update before an explicit retain_artifact=false delete.
		if err := s.setSnapshotRetainArtifact(ctx, key, uid, request.RetainArtifact); err != nil {
			return nil, err
		}
	}
	if err := s.K8sClient.Delete(ctx, snapshot, client.Preconditions{UID: &uid}); err != nil && !apierrors.IsNotFound(err) {
		return nil, grpcKubernetesError(err)
	}
	s.evictRecentPublishingSnapshot(snapshot)
	klog.FromContext(ctx).Info("fastpath sandbox snapshot deleted", "snapshot", snapshot.Name, "retainArtifact", request.RetainArtifact)
	return &fastpathv2.DeleteSandboxSnapshotResponse{}, nil
}

func (s *Server) setSnapshotRetainArtifact(ctx context.Context, key client.ObjectKey, uid types.UID, retain bool) error {
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.SandboxSnapshot
		if err := s.K8sClient.Get(ctx, key, &current); err != nil {
			return client.IgnoreNotFound(err)
		}
		if uid != "" && current.UID != uid {
			return status.Errorf(codes.Aborted, "SandboxSnapshot UID changed: expected %s, current %s", uid, current.UID)
		}
		currentlyRetained := current.Annotations[assignment.AnnotationSnapshotRetainArtifact] == assignment.SnapshotRetainArtifactTrue
		if retain == currentlyRetained {
			return nil
		}
		if !current.DeletionTimestamp.IsZero() {
			return status.Errorf(codes.FailedPrecondition, "SandboxSnapshot %q is already terminating with retain_artifact=%t", current.Name, currentlyRetained)
		}
		if retain {
			if current.Annotations == nil {
				current.Annotations = map[string]string{}
			}
			current.Annotations[assignment.AnnotationSnapshotRetainArtifact] = assignment.SnapshotRetainArtifactTrue
		} else {
			delete(current.Annotations, assignment.AnnotationSnapshotRetainArtifact)
		}
		return s.K8sClient.Update(ctx, &current)
	})
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return grpcKubernetesError(err)
}

func (s *Server) DeleteSnapshotManifest(ctx context.Context, request *fastpathv2.DeleteSnapshotManifestRequest) (*fastpathv2.DeleteSnapshotManifestResponse, error) {
	if request == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	namespace := strings.TrimSpace(request.Namespace)
	if namespace == "" {
		namespace = s.defaultNamespace()
	}
	input, err := reconciler.ValidateDeleteSnapshotManifestInput(reconciler.DeleteSnapshotManifestInput{
		Namespace:      namespace,
		PoolRef:        request.PoolRef,
		ManifestRef:    request.ManifestRef,
		SnapshotID:     request.SnapshotId,
		ArtifactDigest: request.ArtifactDigest,
	})
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if s.ManifestDeleter == nil {
		return nil, status.Error(codes.Unimplemented, "snapshot manifest deletion is not configured on this FastPath server")
	}
	if err := s.ManifestDeleter.DeleteManifest(ctx, input); err != nil {
		switch {
		case errors.Is(err, reconciler.ErrSnapshotManifestInUse):
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		case errors.Is(err, reconciler.ErrInvalidSnapshotManifestDelete):
			return nil, status.Error(codes.InvalidArgument, err.Error())
		case errors.Is(err, ocitemplate.ErrManifestOwnershipMismatch):
			klog.FromContext(ctx).Info("snapshot manifest deletion rejected due to manifest ownership mismatch",
				"namespace", input.Namespace, "pool", input.PoolRef, "manifestRef", input.ManifestRef, "err", err.Error())
			return nil, status.Error(codes.FailedPrecondition, "manifest does not match a deletable snapshot publication target")
		case apierrors.IsNotFound(err):
			klog.FromContext(ctx).Info("snapshot manifest deletion missing pool or registry credentials",
				"namespace", input.Namespace, "pool", input.PoolRef, "err", err.Error())
			return nil, status.Error(codes.FailedPrecondition, "pool or registry credentials not found")
		case apierrors.IsForbidden(err), apierrors.IsUnauthorized(err):
			klog.FromContext(ctx).Error(err, "snapshot manifest deletion denied by Kubernetes API",
				"namespace", input.Namespace, "pool", input.PoolRef)
			return nil, status.Error(codes.PermissionDenied, "snapshot manifest deletion is not permitted")
		case ctx.Err() != nil:
			return nil, status.FromContextError(ctx.Err()).Err()
		default:
			klog.FromContext(ctx).Error(err, "delete snapshot manifest failed",
				"namespace", input.Namespace, "pool", input.PoolRef, "manifestRef", input.ManifestRef)
			return nil, status.Error(codes.Internal, "internal error deleting snapshot manifest")
		}
	}
	s.deleteRecentPublishingSnapshot(input.Namespace, input.ManifestRef)
	klog.FromContext(ctx).Info("fastpath snapshot manifest deleted",
		"namespace", input.Namespace, "pool", input.PoolRef, "manifestRef", input.ManifestRef, "snapshotID", input.SnapshotID)
	return &fastpathv2.DeleteSnapshotManifestResponse{}, nil
}

func (s *Server) snapshotByKey(ctx context.Context, key client.ObjectKey) (*apiv1alpha2.SandboxSnapshot, error) {
	if s.RouteCache != nil {
		var cached apiv1alpha2.SandboxSnapshot
		if err := s.RouteCache.Get(ctx, key, &cached); err == nil {
			return &cached, nil
		} else if !apierrors.IsNotFound(err) {
			return nil, grpcKubernetesError(err)
		}
	}
	var snapshot apiv1alpha2.SandboxSnapshot
	if err := s.K8sClient.Get(ctx, key, &snapshot); err != nil {
		return nil, grpcKubernetesError(err)
	}
	return &snapshot, nil
}

func (s *Server) patchSnapshotStatus(ctx context.Context, key client.ObjectKey, mutate func(*apiv1alpha2.SandboxSnapshotStatus)) (*apiv1alpha2.SandboxSnapshot, error) {
	var result *apiv1alpha2.SandboxSnapshot
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.SandboxSnapshot
		if err := s.K8sClient.Get(ctx, key, &current); err != nil {
			return err
		}
		before := current.DeepCopy().Status
		// Terminal phases are monotonic: after a conflict-triggered re-read,
		// applying an older in-flight observation would roll a terminal
		// object back to Creating while the Controller has already stopped.
		if before.Phase.Terminal() {
			result = current.DeepCopy()
			return nil
		}
		mutate(&current.Status)
		if reflect.DeepEqual(before, current.Status) {
			result = current.DeepCopy()
			return nil
		}
		if err := s.K8sClient.Status().Update(ctx, &current); err != nil {
			return err
		}
		result = current.DeepCopy()
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func snapshotInfo(snapshot *apiv1alpha2.SandboxSnapshot) *fastpathv2.SandboxSnapshotInfo {
	info := &fastpathv2.SandboxSnapshotInfo{
		Identity: &fastpathv2.SandboxIdentity{
			Uid: string(snapshot.UID), Name: snapshot.Name, Namespace: snapshot.Namespace,
		},
		SandboxName:     snapshot.Spec.SandboxRef.Name,
		SandboxUid:      string(snapshot.Spec.SandboxRef.UID),
		TemplateName:    snapshot.Spec.TemplateName,
		Mode:            protoSnapshotMode(snapshot.Status.Mode),
		Phase:           protoSnapshotPhase(snapshot.Status.Phase),
		Message:         snapshot.Status.Message,
		FastletName:     snapshot.Status.FastletName,
		ManifestRef:     snapshot.Status.ManifestRef,
		ArtifactDigest:  snapshot.Status.ArtifactDigest,
		SizeBytes:       snapshot.Status.SizeBytes,
		SnapshotId:      snapshot.Status.SnapshotID,
		LocalConsumable: snapshot.Status.LocalConsumable,
	}
	if !snapshot.CreationTimestamp.IsZero() {
		info.CreatedUnixSeconds = snapshot.CreationTimestamp.Unix()
	}
	if snapshot.Status.CompletedAt != nil {
		info.CompletedUnixSeconds = snapshot.Status.CompletedAt.Unix()
	}
	return info
}

func protoSnapshotPhase(phase apiv1alpha2.SandboxSnapshotPhase) fastpathv2.SnapshotPhase {
	switch phase {
	case apiv1alpha2.SandboxSnapshotPhasePending:
		return fastpathv2.SnapshotPhase_SNAPSHOT_PHASE_PENDING
	case apiv1alpha2.SandboxSnapshotPhaseCreating:
		return fastpathv2.SnapshotPhase_SNAPSHOT_PHASE_CREATING
	case apiv1alpha2.SandboxSnapshotPhasePublishing:
		return fastpathv2.SnapshotPhase_SNAPSHOT_PHASE_PUBLISHING
	case apiv1alpha2.SandboxSnapshotPhaseSucceeded:
		return fastpathv2.SnapshotPhase_SNAPSHOT_PHASE_SUCCEEDED
	case apiv1alpha2.SandboxSnapshotPhaseFailed:
		return fastpathv2.SnapshotPhase_SNAPSHOT_PHASE_FAILED
	default:
		return fastpathv2.SnapshotPhase_SNAPSHOT_PHASE_UNSPECIFIED
	}
}
