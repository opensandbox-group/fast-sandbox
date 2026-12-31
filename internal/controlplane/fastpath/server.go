package fastpath

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	kvalidation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/lifecycle"
	orchestration "fast-sandbox/internal/controlplane/orchestrator"
	"fast-sandbox/internal/controlplane/placement"
	"fast-sandbox/internal/controlplane/reconciler"
	routeauth "fast-sandbox/internal/dataplane/auth"
	dataplane "fast-sandbox/internal/dataplane/contract"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/pkg/util/idgen"
)

type Server struct {
	fastpathv2.UnimplementedFastPathServiceServer
	K8sClient         client.Client
	RouteCache        client.Client
	Orchestrator      *orchestration.Orchestrator
	DiagnosticsClient interface {
		SandboxDiagnostics(context.Context, string, *fastletapi.SandboxDiagnosticsRequest) (*fastletapi.SandboxDiagnosticsResponse, error)
	}
	CredentialIssuer    *routeauth.Issuer
	SandboxProxyBaseURL string
	DefaultNamespace    string
	Retention           lifecycle.RetentionConfig
	// ManifestDeleter executes DeleteSnapshotManifest directly after verifying
	// Pool registry allowlist and active consumers.
	ManifestDeleter SnapshotManifestDeleter
	// VolumeClaimTracker enforces backend-independent RWO/ROX claim admission
	// before persisting Sandbox CRs with spec.volumes.
	VolumeClaimTracker *VolumeClaimTracker

	recentSnapshotsMu   sync.Mutex
	recentSnapshots     map[snapshotHotKey]recentPublishingSnapshot
	recentSnapshotTTL   time.Duration
	snapshotPollBackoff []time.Duration
	now                 func() time.Time

	proactiveDeleteMu      sync.Mutex
	proactiveDeleteQueue   chan *apiv1alpha2.Sandbox
	proactiveDeleteWorkers int
	proactiveDeleteDone    func(types.NamespacedName, error)
}

// SnapshotManifestDeleter deletes a published OCI snapshot manifest pair.
type SnapshotManifestDeleter interface {
	DeleteManifest(ctx context.Context, input reconciler.DeleteSnapshotManifestInput) error
}

type snapshotHotKey struct {
	namespace string
	// reference is the consumer-facing lookup key: status.manifestRef for
	// oci:// snapshots or spec.templateName for native ones.
	reference string
}

type recentPublishingSnapshot struct {
	snapshotName  string
	fastletName   string
	fastletPodUID string
	createdAt     metav1.Time
	recordedAt    time.Time
	durable       bool
}

var _ fastpathv2.FastPathServiceServer = &Server{}

const (
	metadataLabelPrefix             = "metadata.sandbox.fast.io/"
	maxCreateCandidateAttempts      = 32
	assignmentProjectionWaitTimeout = 2 * time.Second
	maxProactiveDeleteWorkers       = 64
	maxProactiveDeleteQueue         = 2048
	proactiveDeleteTimeout          = 5 * time.Second
	defaultRecentPublishingTTL      = 60 * time.Second
)

type createCompletion struct {
	api     fastpathv2.CreateCompletion
	fastlet fastletapi.CreateCompletion
}

type plannedCreate struct {
	sandbox            *apiv1alpha2.Sandbox
	candidates         []placement.FastletInfo
	assignment         assignment.AssignmentEnvelope
	parameters         orchestration.RuntimeParameters
	affinity           placement.FastletAffinity
	sourceSnapshotName string
	poolRuntime        apiv1alpha2.RuntimeName
}

type acceptedCreate struct {
	sandbox     *apiv1alpha2.Sandbox
	candidates  []placement.FastletInfo
	assignment  assignment.AssignmentEnvelope
	parameters  orchestration.RuntimeParameters
	affinity    placement.FastletAffinity
	poolRuntime apiv1alpha2.RuntimeName
	created     bool
}

func (s *Server) CreateSandbox(ctx context.Context, request *fastpathv2.CreateSandboxRequest) (_ *fastpathv2.CreateSandboxResponse, resultErr error) {
	return s.createSandbox(ctx, request, nil, "", "", "", createAffinityHint{})
}

type createAffinityHint struct {
	resolved              bool
	affinity              placement.FastletAffinity
	sourceSnapshotName    string
	matchedActiveSnapshot string
}

type parsedCreateRequest struct {
	volumes  []apiv1alpha2.SandboxVolumeSpec
	bindings []apiv1alpha2.ActionBinding
}

func (s *Server) createSandbox(ctx context.Context, request *fastpathv2.CreateSandboxRequest, parsed *parsedCreateRequest, rootfsDigest, overrideIntentHash string, replayUID types.UID, affinityHint createAffinityHint) (_ *fastpathv2.CreateSandboxResponse, resultErr error) {
	started := time.Now()
	acceptedObserved := false
	var acceptedPath string
	var runtimeStarted time.Time
	defer func() {
		success := "true"
		if resultErr != nil {
			success = "false"
		}
		createSandboxDuration.WithLabelValues("v2", success).Observe(time.Since(started).Seconds())
		createRuntimeReadyLatency.WithLabelValues(grpcMetricResult(resultErr)).Observe(time.Since(started).Seconds())
		if !acceptedObserved {
			observeCreateAccepted("rejected", started, resultErr)
		}
		logCreateSummary(ctx, started, runtimeStarted, acceptedPath, resultErr)
	}()

	if parsed == nil {
		var err error
		parsed, err = s.parseCreateRequest(request)
		if err != nil {
			return nil, err
		}
	}
	completion, err := parseCreateCompletion(request.Completion)
	if err != nil {
		return nil, err
	}
	pool, err := s.getPool(ctx, request.Namespace, request.PoolRef)
	if err != nil {
		return nil, err
	}
	bindings, sensitiveInputs, err := validatePoolActionBindings(request.ActionBindings, parsed.bindings, pool)
	if err != nil {
		return nil, err
	}
	resources, err := apiSandboxResourceRequirements(request.Resources)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	volumes := parsed.volumes
	pausedRetention, err := s.resolveCreatePausedRetention(request)
	if err != nil {
		return nil, err
	}
	// Inject identity before any downstream logging: helper calls on this
	// path log through the ctx logger and must carry request_id/namespace.
	ctx = observability.WithIdentity(ctx, observability.Identity{RequestID: request.RequestId, Namespace: request.Namespace, SandboxName: request.RequestId})
	createSpecHash, err := CreateSpecHash(request)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "hash create request: %v", err)
	}
	orchestrator, err := s.orchestrator()
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	if err := validateRootfsCreatePool(rootfsDigest, pool, orchestrator); err != nil {
		return nil, err
	}
	sandbox := newSandboxCRD(request, bindings, resources, volumes, pausedRetention, createSpecHash)
	sandbox.UID = replayUID
	if rootfsDigest != "" {
		sandbox.Annotations[assignment.AnnotationRootfsBootDigest] = rootfsDigest
		sandbox.Annotations[assignment.AnnotationCreateSpecHash] = createSpecHash + ":" + rootfsDigest + ":" + overrideIntentHash
	}
	volumeReservation, err := s.reserveSandboxVolumes(ctx, sandbox)
	if err != nil {
		return nil, err
	}
	defer volumeReservation.Cancel()
	releaseCreate := orchestrator.BeginFastPathCreate(client.ObjectKeyFromObject(sandbox))
	defer releaseCreate()
	parameters, err := fastPathRuntimeParameters(pool, sandbox)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "resolve Sandbox resources: %v", err)
	}
	parameters.SensitiveActionInputs = sensitiveInputs
	orchestrator.UseCompatibleFastlets(&parameters, pool)
	assignment.ProjectResolvedResourceAnnotations(sandbox, pool.Spec.SandboxResources.Hash(), parameters.ResolvedResources)
	plan, selectionErr, forceReplay, fatalErr := s.planCreateSelection(ctx, orchestrator, request, sandbox, parameters, affinityHint, pool.Spec.Runtime)
	if fatalErr != nil {
		return nil, fatalErr
	}
	// A failed Create must not leave a new intent for the Controller to execute.
	// Capacity exhaustion (or a terminating-snapshot check when an intent
	// already exists) may still race with an earlier attempt, so look up the
	// same request ID and resume only that already-durable identity.
	if selectionErr != nil || replayUID != "" || forceReplay {
		return s.resumeReplayCreate(ctx, plan.planned, selectionErr, volumeReservation, completion, started, &acceptedPath, &acceptedObserved, &runtimeStarted)
	}
	accepted, err := s.acceptCreateIntent(ctx, plan.planned, volumeReservation)
	if err != nil {
		return nil, err
	}
	acceptedPath = acceptedCreateMetricPath(accepted.created)
	if err := s.verifyActiveOCISnapshotNotDeleting(ctx, accepted, plan.matchedActiveSnapshot); err != nil {
		return nil, err
	}
	observeCreateAccepted(acceptedPath, started, nil)
	acceptedObserved = true
	return s.provisionAcceptedCreate(ctx, accepted, completion, &runtimeStarted)
}

func validateRootfsCreatePool(rootfsDigest string, pool *apiv1alpha2.SandboxPool, orchestrator *orchestration.Orchestrator) error {
	if rootfsDigest == "" {
		return nil
	}
	if pool.Spec.Runtime != apiv1alpha2.RuntimeFirecracker || orchestrator.EffectivePlacementMode(pool.Spec.SandboxResources.ResourceMode()) != apiv1alpha2.SandboxResourceModeResourceAware {
		return status.Error(codes.InvalidArgument, "rootfs resource overrides require active ResourceAware placement on a Firecracker pool")
	}
	return nil
}

func acceptedCreateMetricPath(created bool) string {
	if created {
		return "crd"
	}
	return "idempotent"
}

func (s *Server) resumeReplayCreate(
	ctx context.Context,
	planned plannedCreate,
	selectionErr error,
	volumeReservation *VolumeClaimReservation,
	completion createCompletion,
	started time.Time,
	acceptedPath *string,
	acceptedObserved *bool,
	runtimeStarted *time.Time,
) (*fastpathv2.CreateSandboxResponse, error) {
	accepted, err := s.loadReplayCandidate(ctx, planned, selectionErr)
	if err != nil {
		return nil, err
	}
	volumeReservation.Commit(accepted.sandbox)
	*acceptedPath = "idempotent"
	observeCreateAccepted(*acceptedPath, started, nil)
	*acceptedObserved = true
	*runtimeStarted = time.Now()
	observed, provisionErr := s.provisionRuntime(ctx, accepted, completion.fastlet)
	if provisionErr != nil {
		return nil, provisionErr
	}
	return &fastpathv2.CreateSandboxResponse{
		Sandbox: s.sandboxInfoFromFastlet(accepted.sandbox, observed), Generation: accepted.sandbox.Generation, Completion: completion.api,
	}, nil
}

type createSelectionPlan struct {
	planned               plannedCreate
	matchedActiveSnapshot string
}

func (s *Server) planCreateSelection(
	ctx context.Context,
	orchestrator *orchestration.Orchestrator,
	request *fastpathv2.CreateSandboxRequest,
	sandbox *apiv1alpha2.Sandbox,
	parameters orchestration.RuntimeParameters,
	affinityHint createAffinityHint,
	poolRuntime apiv1alpha2.RuntimeName,
) (createSelectionPlan, error, bool, error) {
	resolvedAffinity, resolvedSource, matchedActiveSnapshot, affinityErr := s.resolveCreateAffinity(ctx, request, affinityHint, poolRuntime)
	forceReplay := false
	if affinityErr != nil {
		isReplay, replayErr := s.hasExistingSandboxIntent(ctx, client.ObjectKeyFromObject(sandbox))
		if replayErr != nil {
			return createSelectionPlan{}, nil, false, replayErr
		}
		if !isReplay {
			return createSelectionPlan{}, nil, false, affinityErr
		}
		resolvedAffinity = placement.FastletAffinity{}
		resolvedSource = ""
		matchedActiveSnapshot = ""
		forceReplay = true
	}
	rankedFastlets, envelope, selectionErr := s.selectFastletsForPool(ctx, orchestrator, sandbox, request.RequestId, parameters, resolvedAffinity, resolvedSource)
	if selectionErr != nil && status.Code(selectionErr) != codes.ResourceExhausted && !forceReplay {
		return createSelectionPlan{}, nil, false, selectionErr
	}
	if selectionErr == nil && forceReplay {
		selectionErr = affinityErr
	}
	return createSelectionPlan{
		planned: plannedCreate{
			sandbox: sandbox, candidates: rankedFastlets, assignment: envelope,
			parameters: parameters, affinity: resolvedAffinity, sourceSnapshotName: resolvedSource, poolRuntime: poolRuntime,
		},
		matchedActiveSnapshot: matchedActiveSnapshot,
	}, selectionErr, forceReplay, nil
}

func (s *Server) provisionAcceptedCreate(ctx context.Context, accepted *acceptedCreate, completion createCompletion, runtimeStarted *time.Time) (*fastpathv2.CreateSandboxResponse, error) {
	if len(accepted.candidates) == 0 {
		return nil, status.Error(codes.Unavailable, "Sandbox intent is persisted but assignment is not ready")
	}
	*runtimeStarted = time.Now()
	observed, err := s.provisionRuntime(ctx, accepted, completion.fastlet)
	if err != nil {
		return nil, err
	}
	return &fastpathv2.CreateSandboxResponse{
		Sandbox: s.sandboxInfoFromFastlet(accepted.sandbox, observed), Generation: accepted.sandbox.Generation, Completion: completion.api,
	}, nil
}

func logCreateSummary(ctx context.Context, started, runtimeStarted time.Time, path string, err error) {
	if err != nil || runtimeStarted.IsZero() {
		return
	}
	klog.FromContext(ctx).Info("fastpath sandbox created",
		"path", path, "total", time.Since(started).String(),
		"prep", runtimeStarted.Sub(started).String(), "runtime", time.Since(runtimeStarted).String())
}

func (s *Server) parseCreateRequest(request *fastpathv2.CreateSandboxRequest) (*parsedCreateRequest, error) {
	if request == nil || request.Image == "" || request.PoolRef == "" {
		return nil, status.Error(codes.InvalidArgument, "image and pool_ref are required")
	}
	if request.Namespace == "" {
		request.Namespace = s.defaultNamespace()
	}
	if err := ValidateRequestID(request.RequestId); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	bindings, err := parseCreateOptions(request, s.clockNow())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	volumes, err := apiSandboxVolumes(request.Volumes)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := validateAnnotations(request.Annotations); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return &parsedCreateRequest{volumes: volumes, bindings: bindings}, nil
}

func validatePoolActionBindings(rawBindings []*fastpathv2.ActionBinding, bindings []apiv1alpha2.ActionBinding, pool *apiv1alpha2.SandboxPool) ([]apiv1alpha2.ActionBinding, map[string]string, error) {
	if err := pool.Spec.ValidateActionHandlers(); err != nil {
		return nil, nil, status.Errorf(codes.FailedPrecondition, "invalid Pool Action Handlers: %v", err)
	}
	if err := (&apiv1alpha2.SandboxSpec{ActionBindings: bindings}).ValidateActionBindings(pool.Spec.ActionHandlers); err != nil {
		return nil, nil, status.Error(codes.InvalidArgument, err.Error())
	}
	sensitiveInputs, err := extractSensitiveActionInputs(rawBindings, pool.Spec.ActionHandlers)
	if err != nil {
		return nil, nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return bindings, sensitiveInputs, nil
}

func extractSensitiveActionInputs(items []*fastpathv2.ActionBinding, handlers []apiv1alpha2.ActionHandler) (map[string]string, error) {
	execHandlers := make(map[string]struct{}, len(handlers))
	for _, h := range handlers {
		if h.Exec != nil {
			execHandlers[h.Name] = struct{}{}
		}
	}
	var result map[string]string
	total := 0
	for _, item := range items {
		if item == nil || item.SensitiveInput == "" {
			continue
		}
		if _, isExec := execHandlers[item.Handler]; !isExec {
			return nil, fmt.Errorf("sensitive_input is only supported for exec Action Handlers (%q is not an exec handler)", item.Handler)
		}
		if len(item.SensitiveInput) > apiv1alpha2.MaxActionBindingInputBytes {
			return nil, fmt.Errorf("action Binding %q sensitive_input exceeds %d bytes", item.Handler, apiv1alpha2.MaxActionBindingInputBytes)
		}
		total += len(item.SensitiveInput)
		if total > apiv1alpha2.MaxSandboxActionBindingInputBytes {
			return nil, fmt.Errorf("action Binding sensitive_inputs exceed %d bytes", apiv1alpha2.MaxSandboxActionBindingInputBytes)
		}
		if result == nil {
			result = make(map[string]string)
		}
		result[item.Handler] = item.SensitiveInput
	}
	return result, nil
}

func newSandboxCRD(request *fastpathv2.CreateSandboxRequest, bindings []apiv1alpha2.ActionBinding, resources *apiv1alpha2.SandboxResourceRequirements, volumes []apiv1alpha2.SandboxVolumeSpec, pausedRetention *apiv1alpha2.PausedRetentionPolicy, createSpecHash string) *apiv1alpha2.Sandbox {
	return sandboxFromCreateRequest(request, bindings, resources, volumes, pausedRetention, createSpecHash)
}

func apiSandboxResourceRequirements(resources *fastpathv2.SandboxResourceRequirements) (*apiv1alpha2.SandboxResourceRequirements, error) {
	if resources == nil {
		// A nil value means the Sandbox intentionally inherits the Pool defaults.
		//nolint:nilnil
		return nil, nil
	}
	if resources.Limits == nil || resources.Limits.Cpu == "" || resources.Limits.Memory == "" {
		return nil, errors.New("resources.limits.cpu and resources.limits.memory are required")
	}
	cpu, err := resource.ParseQuantity(resources.Limits.Cpu)
	if err != nil {
		return nil, fmt.Errorf("invalid resources.limits.cpu: %w", err)
	}
	memory, err := resource.ParseQuantity(resources.Limits.Memory)
	if err != nil {
		return nil, fmt.Errorf("invalid resources.limits.memory: %w", err)
	}
	if cpu.Sign() <= 0 || memory.Sign() <= 0 || cpu.MilliValue() < 10 {
		return nil, errors.New("resources limits must be positive and CPU must be at least 10m")
	}
	return &apiv1alpha2.SandboxResourceRequirements{Limits: apiv1alpha2.SandboxComputeResources{CPU: cpu, Memory: memory}}, nil
}

func fastPathRuntimeParameters(pool *apiv1alpha2.SandboxPool, sandbox *apiv1alpha2.Sandbox) (orchestration.RuntimeParameters, error) {
	parameters := orchestration.RuntimeParameters{
		FastletRevision: pool.Status.FastletRevision,
		ResourceMode:    pool.Spec.SandboxResources.ResourceMode(),
	}
	resolved, demand, err := orchestration.ResolveSandboxResources(pool, sandbox)
	if err != nil {
		return orchestration.RuntimeParameters{}, err
	}
	parameters.ResolvedResources, parameters.ResourceDemand = resolved, demand
	return parameters, nil
}

func (s *Server) clockNow() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

func (s *Server) recentPublishingTTL() time.Duration {
	if s.recentSnapshotTTL > 0 {
		return s.recentSnapshotTTL
	}
	return defaultRecentPublishingTTL
}

func (s *Server) recordPublishingSnapshot(snapshot *apiv1alpha2.SandboxSnapshot) {
	if snapshot == nil || !snapshot.DeletionTimestamp.IsZero() ||
		snapshot.Status.Phase != apiv1alpha2.SandboxSnapshotPhasePublishing ||
		!snapshot.Status.LocalConsumable || snapshot.Status.ManifestRef == "" ||
		snapshot.Status.Triggered == nil || snapshot.Status.Triggered.FastletName == "" || snapshot.Status.Triggered.FastletPodUID == "" {
		return
	}
	now := s.clockNow()
	ttl := s.recentPublishingTTL()
	s.recentSnapshotsMu.Lock()
	defer s.recentSnapshotsMu.Unlock()
	if s.recentSnapshots == nil {
		s.recentSnapshots = make(map[snapshotHotKey]recentPublishingSnapshot)
	}
	for k, existing := range s.recentSnapshots {
		if now.Sub(existing.recordedAt) > ttl {
			delete(s.recentSnapshots, k)
		}
	}
	entry := recentPublishingSnapshot{
		snapshotName:  snapshot.Name,
		fastletName:   snapshot.Status.Triggered.FastletName,
		fastletPodUID: snapshot.Status.Triggered.FastletPodUID,
		createdAt:     snapshot.CreationTimestamp,
		recordedAt:    now,
		durable:       snapshot.ResourceVersion != "" || snapshot.UID != "" || snapshot.Spec.TTLSecondsAfterFinished != nil,
	}
	s.recentSnapshots[snapshotHotKey{namespace: snapshot.Namespace, reference: reconciler.CanonicalOCIReference(snapshot.Status.ManifestRef)}] = entry
	// Native snapshots are consumed by template name, so the zero-lag hot
	// map carries the name as a second reference for the same task. OCI
	// snapshots publish no image-name index and must not claim names.
	if templateName := snapshot.Spec.TemplateName; templateName != "" && isNativeSnapshotManifestRef(snapshot.Status.ManifestRef) {
		s.recentSnapshots[snapshotHotKey{namespace: snapshot.Namespace, reference: templateName}] = entry
	}
}

func (s *Server) deleteRecentPublishingSnapshot(namespace, reference, expectedSnapshotName string) {
	s.recentSnapshotsMu.Lock()
	defer s.recentSnapshotsMu.Unlock()
	key := snapshotHotKey{namespace: namespace, reference: reconciler.CanonicalOCIReference(reference)}
	if expectedSnapshotName != "" {
		entry, ok := s.recentSnapshots[key]
		if !ok || entry.snapshotName != expectedSnapshotName {
			return
		}
	}
	delete(s.recentSnapshots, key)
}

func (s *Server) evictRecentPublishingSnapshot(snapshot *apiv1alpha2.SandboxSnapshot) {
	if snapshot == nil {
		return
	}
	s.recentSnapshotsMu.Lock()
	defer s.recentSnapshotsMu.Unlock()
	evict := func(reference string) {
		if reference == "" {
			return
		}
		key := snapshotHotKey{namespace: snapshot.Namespace, reference: reconciler.CanonicalOCIReference(reference)}
		if entry, ok := s.recentSnapshots[key]; ok && entry.snapshotName == snapshot.Name {
			delete(s.recentSnapshots, key)
		}
	}
	evict(snapshot.Status.ManifestRef)
	if snapshot.Spec.TemplateName != "" && isNativeSnapshotManifestRef(snapshot.Status.ManifestRef) {
		evict(snapshot.Spec.TemplateName)
	}
}

func (s *Server) lookupRecentPublishingSnapshotEntry(namespace, reference string, staleNames map[string]struct{}, supersededBy *apiv1alpha2.SandboxSnapshot) (placement.FastletAffinity, string, bool, bool) {
	now := s.clockNow()
	ttl := s.recentPublishingTTL()
	key := snapshotHotKey{namespace: namespace, reference: reconciler.CanonicalOCIReference(reference)}
	s.recentSnapshotsMu.Lock()
	defer s.recentSnapshotsMu.Unlock()
	entry, ok := s.recentSnapshots[key]
	if !ok {
		return placement.FastletAffinity{}, "", false, false
	}
	superseded := supersededBy != nil && !entry.createdAt.IsZero() && supersededBy.CreationTimestamp.After(entry.createdAt.Time)
	if _, stale := staleNames[entry.snapshotName]; stale || superseded || now.Sub(entry.recordedAt) > ttl {
		delete(s.recentSnapshots, key)
		return placement.FastletAffinity{}, "", false, false
	}
	return placement.FastletAffinity{
		Mode:        placement.AffinityRequired,
		FastletName: entry.fastletName,
		PodUID:      entry.fastletPodUID,
	}, entry.snapshotName, entry.durable, true
}

func isDigestOCITemplate(image string) bool {
	return strings.HasPrefix(image, ocitemplate.Prefix) && strings.Contains(image, "@sha256:")
}

// isNativeSnapshotManifestRef reports whether a snapshot's published
// reference is a native (s3://) manifest URI, the only kind a native
// template-name alias can address.
func isNativeSnapshotManifestRef(manifestRef string) bool {
	return strings.HasPrefix(manifestRef, "s3://")
}

func (s *Server) resolveCreateAffinity(ctx context.Context, request *fastpathv2.CreateSandboxRequest, hint createAffinityHint, poolRuntime apiv1alpha2.RuntimeName) (placement.FastletAffinity, string, string, error) {
	if hint.resolved {
		return hint.affinity, hint.sourceSnapshotName, hint.matchedActiveSnapshot, nil
	}
	return s.resolveSnapshotAffinity(ctx, request.Namespace, request.Image, poolRuntime)
}

func (s *Server) resolveSnapshotAffinity(ctx context.Context, namespace, image string, poolRuntime apiv1alpha2.RuntimeName) (placement.FastletAffinity, string, string, error) {
	if image == "" {
		return placement.FastletAffinity{}, "", "", nil
	}
	// oci:// digest references match snapshots by status.manifestRef; native
	// snapshots are consumed by template name (the full grammar accepted by
	// validateTemplateName, including path-qualified names) and match
	// spec.templateName. Native names are only meaningful on Firecracker
	// pools: a container image in another pool sharing the string must not
	// inherit the snapshot's affinity. Any unmatched reference simply finds
	// no snapshot and schedules normally.
	indexKey := reconciler.SnapshotManifestRefIndex
	matchByTemplate := false
	if isDigestOCITemplate(image) {
		image = reconciler.CanonicalOCIReference(image)
	} else {
		if strings.HasPrefix(image, ocitemplate.Prefix) || poolRuntime != apiv1alpha2.RuntimeFirecracker {
			return placement.FastletAffinity{}, "", "", nil
		}
		indexKey = reconciler.SnapshotTemplateNameIndex
		matchByTemplate = true
	}
	var staleNames map[string]struct{}
	if s.RouteCache != nil {
		items := s.listCachedSnapshots(ctx, namespace, indexKey, image)
		if len(items) > 0 {
			affinity, source, activeName, stale, resolved, err := s.applyCachedSnapshotAffinity(ctx, namespace, image, matchByTemplate, items)
			if err != nil || resolved {
				return affinity, source, activeName, err
			}
			staleNames = stale
		}
	}
	if affinity, sourceName, durable, ok := s.lookupRecentPublishingSnapshotEntry(namespace, image, staleNames, nil); ok {
		return s.confirmRecentPublishingSnapshot(ctx, namespace, image, matchByTemplate, affinity, sourceName, durable)
	}
	return placement.FastletAffinity{}, "", "", nil
}

// confirmRecentPublishingSnapshot revalidates a RouteCache-miss hot-map hit
// against K8sClient so a snapshot that already finished and disappeared via
// short TTL (or cross-replica deletion) does not keep imposing hard
// AffinityRequired / LocalOnly placement for the remainder of the 60s hot-map
// window.
func (s *Server) confirmRecentPublishingSnapshot(
	ctx context.Context,
	namespace, image string,
	matchByTemplate bool,
	affinity placement.FastletAffinity,
	sourceName string,
	durable bool,
) (placement.FastletAffinity, string, string, error) {
	resolved, resolvedSource, activeName, _, err := s.confirmRecentPublishingSnapshotWithStatus(
		ctx, namespace, image, matchByTemplate, affinity, sourceName, durable,
	)
	return resolved, resolvedSource, activeName, err
}

func (s *Server) confirmRecentPublishingSnapshotWithStatus(
	ctx context.Context,
	namespace, image string,
	matchByTemplate bool,
	affinity placement.FastletAffinity,
	sourceName string,
	durable bool,
) (placement.FastletAffinity, string, string, bool, error) {
	if !durable || s.K8sClient == nil || sourceName == "" {
		return affinity, sourceName, sourceName, true, nil
	}
	var live apiv1alpha2.SandboxSnapshot
	if err := s.K8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: sourceName}, &live); err != nil {
		if apierrors.IsNotFound(err) {
			s.deleteRecentPublishingSnapshot(namespace, image, sourceName)
			return placement.FastletAffinity{}, "", "", false, nil
		}
		return placement.FastletAffinity{}, "", "", false, grpcKubernetesError(err)
	}
	resolved, resolvedSource, activeName, _, ok, err := s.applyCachedSnapshotAffinity(ctx, namespace, image, matchByTemplate, []apiv1alpha2.SandboxSnapshot{live})
	if err != nil || ok {
		return resolved, resolvedSource, activeName, ok, err
	}
	s.evictRecentPublishingSnapshot(&live)
	s.deleteRecentPublishingSnapshot(namespace, image, sourceName)
	return placement.FastletAffinity{}, "", "", false, nil
}

func (s *Server) listCachedSnapshots(ctx context.Context, namespace, indexKey, image string) []apiv1alpha2.SandboxSnapshot {
	var list apiv1alpha2.SandboxSnapshotList
	err := s.RouteCache.List(ctx, &list,
		client.InNamespace(namespace),
		client.MatchingFields{indexKey: image},
	)
	if err != nil {
		// Fake clients in tests (or an unindexed cache) may not register the
		// field index; fall back to an in-memory namespace scan.
		klog.FromContext(ctx).V(4).Info("snapshot affinity index lookup failed; scanning RouteCache namespace", "index", indexKey, "namespace", namespace, "err", err)
		list = apiv1alpha2.SandboxSnapshotList{}
		err = s.RouteCache.List(ctx, &list, client.InNamespace(namespace))
	}
	if err != nil {
		return nil
	}
	return list.Items
}

func (s *Server) applyCachedSnapshotAffinity(ctx context.Context, namespace, image string, matchByTemplate bool, items []apiv1alpha2.SandboxSnapshot) (placement.FastletAffinity, string, string, map[string]struct{}, bool, error) {
	sel := selectSnapshotAffinityResult(items, image, matchByTemplate)
	if sel.hasSucceeded {
		if !matchByTemplate {
			s.deleteRecentPublishingSnapshot(namespace, image, "")
			activeName := ""
			if sel.succeededSnapshot != nil {
				activeName = sel.succeededSnapshot.Name
			}
			return sel.affinity, "", activeName, sel.staleNames, true, nil
		}
		if hotAffinity, hotSource, hotDurable, ok := s.lookupRecentPublishingSnapshotEntry(namespace, image, sel.observedNames, sel.succeededSnapshot); ok {
			confirmedAffinity, confirmedSource, confirmedActive, valid, err := s.confirmRecentPublishingSnapshotWithStatus(
				ctx, namespace, image, matchByTemplate, hotAffinity, hotSource, hotDurable,
			)
			if err != nil {
				return placement.FastletAffinity{}, "", "", sel.staleNames, false, err
			}
			if valid {
				return confirmedAffinity, confirmedSource, confirmedActive, sel.staleNames, true, nil
			}
		}
		return sel.affinity, "", "", sel.staleNames, true, nil
	}
	if sel.affinity.Mode != placement.AffinityNone {
		return sel.affinity, sel.sourceSnapshotName, sel.sourceSnapshotName, sel.staleNames, true, nil
	}
	if !matchByTemplate && sel.hasTerminatingDeleting {
		s.deleteRecentPublishingSnapshot(namespace, image, "")
		return placement.FastletAffinity{}, "", "", sel.staleNames, true, status.Errorf(codes.FailedPrecondition, "SandboxSnapshot for %q is being deleted", image)
	}
	return placement.FastletAffinity{}, "", "", sel.staleNames, false, nil
}

func (s *Server) hasExistingSandboxIntent(ctx context.Context, key client.ObjectKey) (bool, error) {
	if s.K8sClient == nil {
		return false, nil
	}
	var existing apiv1alpha2.Sandbox
	err := s.K8sClient.Get(ctx, key, &existing)
	if err == nil {
		return true, nil
	}
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	return false, grpcKubernetesError(err)
}

// verifyActiveOCISnapshotNotDeleting closes the TOCTOU window between
// CreateSandbox checking RouteCache and DeleteSandboxSnapshot marking the
// source OCI snapshot for deletion. Only a snapshot terminating without
// retain-artifact="true" is rejected: a TTL-expired CR that retained its
// remote manifest leaves the OCI artifact valid. When the CR is already
// NotFound (indistinguishable here between TTL-retained expiry and completed
// deletion), admission relies on upper-layer retirement (e.g. opensandbox-server)
// and Fastlet's manifest-404 rollback before side effects.
func (s *Server) verifyActiveOCISnapshotNotDeleting(ctx context.Context, accepted *acceptedCreate, snapshotName string) error {
	if snapshotName == "" || accepted == nil || !accepted.created || accepted.sandbox == nil || !isDigestOCITemplate(accepted.sandbox.Spec.Image) || s.K8sClient == nil {
		return nil
	}
	var current apiv1alpha2.SandboxSnapshot
	if err := s.K8sClient.Get(ctx, client.ObjectKey{Namespace: accepted.sandbox.Namespace, Name: snapshotName}, &current); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		rejection := grpcKubernetesError(err)
		if rollbackErr := s.rollbackRejectedCreate(ctx, accepted, rejection); rollbackErr != nil {
			return rollbackErr
		}
		return rejection
	}
	if current.DeletionTimestamp.IsZero() || current.Annotations[assignment.AnnotationSnapshotRetainArtifact] == assignment.SnapshotRetainArtifactTrue {
		return nil
	}
	rejection := status.Errorf(codes.FailedPrecondition, "SandboxSnapshot %q for %q is being deleted", snapshotName, accepted.sandbox.Spec.Image)
	if rollbackErr := s.rollbackRejectedCreate(ctx, accepted, rejection); rollbackErr != nil {
		return rollbackErr
	}
	return rejection
}

type snapshotAffinitySelection struct {
	affinity               placement.FastletAffinity
	sourceSnapshotName     string
	hasSucceeded           bool
	hasTerminatingDeleting bool
	staleNames             map[string]struct{}
	observedNames          map[string]struct{}
	succeededSnapshot      *apiv1alpha2.SandboxSnapshot
	publishing             placement.FastletAffinity
	publishingSnapshot     *apiv1alpha2.SandboxSnapshot
}

func (sel *snapshotAffinitySelection) recordObserved(name string) {
	if sel.observedNames == nil {
		sel.observedNames = make(map[string]struct{})
	}
	sel.observedNames[name] = struct{}{}
}

func (sel *snapshotAffinitySelection) recordStale(name string) {
	if sel.staleNames == nil {
		sel.staleNames = make(map[string]struct{})
	}
	sel.staleNames[name] = struct{}{}
}

func (sel *snapshotAffinitySelection) considerSucceeded(item *apiv1alpha2.SandboxSnapshot, matchByTemplate bool) {
	sel.hasSucceeded = true
	if matchByTemplate {
		if isNewerNativeSnapshot(item, sel.succeededSnapshot) {
			sel.succeededSnapshot = item
			sel.affinity, _ = snapshotTriggerAffinity(item, placement.AffinityPreferred)
		}
		return
	}
	if sel.affinity.Mode == placement.AffinityNone {
		sel.succeededSnapshot = item
		sel.affinity, _ = snapshotTriggerAffinity(item, placement.AffinityPreferred)
	}
}

func (sel *snapshotAffinitySelection) considerPublishing(item *apiv1alpha2.SandboxSnapshot, matchByTemplate bool) {
	if item.Status.Phase != apiv1alpha2.SandboxSnapshotPhasePublishing || !item.Status.LocalConsumable {
		return
	}
	candidate, ok := snapshotTriggerAffinity(item, placement.AffinityRequired)
	if !ok {
		return
	}
	if sel.publishingSnapshot == nil || (matchByTemplate && isNewerNativeSnapshot(item, sel.publishingSnapshot)) {
		sel.publishing = candidate
		sel.publishingSnapshot = item
		sel.sourceSnapshotName = item.Name
	}
}

func matchesSnapshotImage(item *apiv1alpha2.SandboxSnapshot, image string, matchByTemplate bool) bool {
	if matchByTemplate {
		// Template names address native snapshots only: an OCI snapshot may
		// carry an optional spec.templateName but publishes no image-name
		// index, so treating it as a native alias would pin unrelated creates
		// to its producer.
		return item.Spec.TemplateName == image && isNativeSnapshotManifestRef(item.Status.ManifestRef)
	}
	return reconciler.CanonicalOCIReference(item.Status.ManifestRef) == reconciler.CanonicalOCIReference(image)
}

func snapshotTriggerAffinity(item *apiv1alpha2.SandboxSnapshot, mode placement.AffinityMode) (placement.FastletAffinity, bool) {
	triggered := item.Status.Triggered
	if triggered == nil || triggered.FastletName == "" || triggered.FastletPodUID == "" {
		return placement.FastletAffinity{}, false
	}
	return placement.FastletAffinity{
		Mode:        mode,
		FastletName: triggered.FastletName,
		PodUID:      triggered.FastletPodUID,
	}, true
}

func compareOptionalTimes(a, b *metav1.Time) (int, bool) {
	if a == nil || b == nil {
		return 0, false
	}
	if a.After(b.Time) {
		return 1, true
	}
	if b.After(a.Time) {
		return -1, true
	}
	return 0, true
}

// isNewerNativeSnapshot defines an immutable total recency order across native
// snapshots sharing a templateName, breaking Kubernetes 1-second
// CreationTimestamp ties without relying on mutable ResourceVersion updates.
func isNewerNativeSnapshot(candidate, current *apiv1alpha2.SandboxSnapshot) bool {
	if current == nil {
		return true
	}
	if candidate.CreationTimestamp.After(current.CreationTimestamp.Time) {
		return true
	}
	if current.CreationTimestamp.After(candidate.CreationTimestamp.Time) {
		return false
	}
	if cmp, ok := compareOptionalTimes(candidate.Status.CompletedAt, current.Status.CompletedAt); ok && cmp != 0 {
		return cmp > 0
	}
	if cmp, ok := compareOptionalTimes(candidate.Status.StartedAt, current.Status.StartedAt); ok && cmp != 0 {
		return cmp > 0
	}
	if candidate.Name != current.Name {
		return candidate.Name > current.Name
	}
	return candidate.UID > current.UID
}

// publishingSupersedesSucceeded decides whether an active native Publishing
// alias should take precedence over a Succeeded alias for the same
// templateName using only immutable fields. If both refer to the identical
// content-addressed ManifestRef, Succeeded wins (the artifact is already live
// in S3). Otherwise, within the same 1-second CreationTimestamp bucket, an
// earlier-started Publishing snapshot yields to a strictly later-started
// Succeeded snapshot, and any remaining same-second tie favors Publishing so
// same-second republication pins to its live producer.
func publishingSupersedesSucceeded(publishing, succeeded *apiv1alpha2.SandboxSnapshot) bool {
	if publishing.Status.ManifestRef != "" && publishing.Status.ManifestRef == succeeded.Status.ManifestRef {
		return false
	}
	if publishing.CreationTimestamp.After(succeeded.CreationTimestamp.Time) {
		return true
	}
	if succeeded.CreationTimestamp.After(publishing.CreationTimestamp.Time) {
		return false
	}
	if cmp, ok := compareOptionalTimes(publishing.Status.StartedAt, succeeded.Status.StartedAt); ok && cmp != 0 {
		return cmp > 0
	}
	return true
}

func selectSnapshotAffinityResult(items []apiv1alpha2.SandboxSnapshot, image string, matchByTemplate bool) snapshotAffinitySelection {
	var sel snapshotAffinitySelection
	for index := range items {
		item := &items[index]
		if !matchesSnapshotImage(item, image, matchByTemplate) {
			continue
		}
		sel.recordObserved(item.Name)
		if !item.DeletionTimestamp.IsZero() || item.Status.Phase == apiv1alpha2.SandboxSnapshotPhaseFailed {
			sel.recordStale(item.Name)
			if !matchByTemplate && !item.DeletionTimestamp.IsZero() && item.Annotations[assignment.AnnotationSnapshotRetainArtifact] != assignment.SnapshotRetainArtifactTrue {
				sel.hasTerminatingDeleting = true
			}
			continue
		}
		if item.Status.Phase == apiv1alpha2.SandboxSnapshotPhaseSucceeded {
			sel.considerSucceeded(item, matchByTemplate)
			continue
		}
		sel.considerPublishing(item, matchByTemplate)
	}
	// Native template names are mutable aliases: prefer a live Publishing
	// alias that supersedes any Succeeded alias; immutable oci:// digest
	// references keep succeeded-wins.
	if matchByTemplate && sel.publishingSnapshot != nil && sel.succeededSnapshot != nil &&
		publishingSupersedesSucceeded(sel.publishingSnapshot, sel.succeededSnapshot) {
		sel.affinity = sel.publishing
		sel.hasSucceeded = false
		return sel
	}
	if sel.hasSucceeded {
		sel.sourceSnapshotName = ""
		return sel
	}
	sel.affinity = sel.publishing
	return sel
}

func grpcAffinityRejectionError(err *placement.AffinityRejectionError) error {
	if err == nil {
		return nil
	}
	switch err.Reason {
	case placement.AffinityFastletFull:
		return status.Error(codes.ResourceExhausted, err.Error())
	case placement.AffinityFastletNotReady:
		return status.Error(codes.Unavailable, err.Error())
	case placement.AffinityFastletGone, placement.AffinityFastletIncompatible:
		return status.Error(codes.FailedPrecondition, err.Error())
	default:
		return status.Error(codes.FailedPrecondition, err.Error())
	}
}

func (s *Server) selectFastletsForPool(ctx context.Context, orchestrator *orchestration.Orchestrator, sandbox *apiv1alpha2.Sandbox, stableKey string, parameters orchestration.RuntimeParameters, affinity placement.FastletAffinity, sourceSnapshotName string) ([]placement.FastletInfo, assignment.AssignmentEnvelope, error) {
	finishCandidates := observeCreateStage("candidate_selection")
	rankedFastlets, err := orchestrator.FastPathCandidatesWithAffinity(sandbox, stableKey, parameters, nil, affinity)
	finishCandidates(err)
	if err != nil {
		var affinityErr *placement.AffinityRejectionError
		if errors.As(err, &affinityErr) {
			return nil, assignment.AssignmentEnvelope{}, grpcAffinityRejectionError(affinityErr)
		}
		if errors.Is(err, orchestration.ErrNoCandidate) {
			return nil, assignment.AssignmentEnvelope{}, status.Error(codes.ResourceExhausted, err.Error())
		}
		return nil, assignment.AssignmentEnvelope{}, err
	}
	rankedFastlets = compatibleCandidates(rankedFastlets, parameters.FastletRevision)
	if len(rankedFastlets) == 0 {
		if affinity.Mode == placement.AffinityRequired {
			return nil, assignment.AssignmentEnvelope{}, status.Error(codes.FailedPrecondition, "required Fastlet does not have the current Pool compatibility revision")
		}
		return nil, assignment.AssignmentEnvelope{}, status.Error(codes.ResourceExhausted, "no Fastlet has the current Pool compatibility revision")
	}
	runtimeInstanceID, err := idgen.GenerateRequestID()
	if err != nil {
		return nil, assignment.AssignmentEnvelope{}, status.Errorf(codes.Internal, "generate runtime instance ID: %v", err)
	}
	envelope, err := orchestration.AssignmentForCandidate(rankedFastlets[0], 1, apiv1alpha2.InitialInstanceGeneration, 1, runtimeInstanceID)
	if err != nil {
		return nil, assignment.AssignmentEnvelope{}, status.Errorf(codes.FailedPrecondition, "invalid Fastlet candidate: %v", err)
	}
	if err := assignment.SetAssignmentAnnotation(sandbox, envelope); err != nil {
		return nil, assignment.AssignmentEnvelope{}, status.Errorf(codes.Internal, "encode assignment: %v", err)
	}
	if affinity.Mode == placement.AffinityRequired {
		if err := assignment.SetPlacementAffinityAnnotation(sandbox, assignment.PlacementAffinity{
			Mode:               assignment.PlacementAffinityModeRequired,
			FastletName:        affinity.FastletName,
			FastletPodUID:      affinity.PodUID,
			SourceSnapshotName: sourceSnapshotName,
			SourceManifestRef:  sandbox.Spec.Image,
		}); err != nil {
			return nil, assignment.AssignmentEnvelope{}, status.Errorf(codes.Internal, "encode placement affinity: %v", err)
		}
	}
	return rankedFastlets, envelope, nil
}

func (s *Server) acceptCreateIntent(ctx context.Context, plan plannedCreate, volumeReservation *VolumeClaimReservation) (*acceptedCreate, error) {
	crdContext, finishCRDCreate := startCreateStage(ctx, "crd_create")
	createErr := s.K8sClient.Create(crdContext, plan.sandbox)
	finishCRDCreate(createErr)
	if createErr == nil {
		accepted := &acceptedCreate{sandbox: plan.sandbox, candidates: plan.candidates, assignment: plan.assignment, parameters: plan.parameters, affinity: plan.affinity, poolRuntime: plan.poolRuntime, created: true}
		volumeReservation.Commit(accepted.sandbox)
		return accepted, nil
	}
	accepted, found, err := s.loadExistingCreateIntent(ctx, plan)
	if err != nil {
		// If the CR already existed (found == true), this call did not persist
		// a new object; otherwise a failed read-back after a non-definitive
		// Create error leaves persistence ambiguous.
		if !found && !isDefinitiveCreateRejection(createErr) {
			volumeReservation.RetainAmbiguous(s.K8sClient, plan.sandbox)
		}
		return nil, err
	}
	if found {
		volumeReservation.Commit(accepted.sandbox)
		return accepted, nil
	}
	return nil, grpcKubernetesError(createErr)
}

func isDefinitiveCreateRejection(err error) bool {
	return apierrors.IsInvalid(err) ||
		apierrors.IsBadRequest(err) ||
		apierrors.IsForbidden(err) ||
		apierrors.IsUnauthorized(err) ||
		apierrors.IsNotFound(err) ||
		apierrors.IsMethodNotSupported(err) ||
		apierrors.IsRequestEntityTooLargeError(err) ||
		apierrors.IsUnsupportedMediaType(err) ||
		apierrors.IsNotAcceptable(err)
}

func (s *Server) loadExistingCreateIntent(ctx context.Context, plan plannedCreate) (accepted *acceptedCreate, found bool, err error) {
	ctx, span := observability.Start(ctx, "fastpath.create.intent_adopt")
	defer func() { observability.End(span, err) }()
	var existing apiv1alpha2.Sandbox
	getContext, finishRead := startCreateStage(ctx, "idempotency_read")
	err = s.K8sClient.Get(getContext, client.ObjectKeyFromObject(plan.sandbox), &existing)
	finishRead(err)
	if apierrors.IsNotFound(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, grpcKubernetesError(err)
	}
	if (plan.sandbox.UID != "" && existing.UID != plan.sandbox.UID) || existing.Annotations[assignment.AnnotationRequestID] != plan.sandbox.Annotations[assignment.AnnotationRequestID] ||
		existing.Annotations[assignment.AnnotationCreateSpecHash] != plan.sandbox.Annotations[assignment.AnnotationCreateSpecHash] {
		return nil, true, status.Errorf(codes.AlreadyExists, "Sandbox name %q belongs to another create intent", plan.sandbox.Name)
	}
	if existing.Spec.State == apiv1alpha2.SandboxStatePaused || existing.Status.Runtime.State == apiv1alpha2.RuntimePaused {
		// A paused Sandbox is resumed through ResumeSandbox (same identity,
		// same checkpoint); creating it again would boot a fresh instance.
		return nil, true, status.Errorf(codes.FailedPrecondition, "Sandbox %q is paused; call ResumeSandbox to resume it", plan.sandbox.Name)
	}
	if existing.DeletionTimestamp != nil {
		return nil, true, status.Error(codes.FailedPrecondition, assignment.ErrSandboxDeleting.Error())
	}
	// An idempotent retry can encounter an intent written by an older server.
	// Protect it before allowing another side-effecting runtime operation.
	if !slices.Contains(existing.Finalizers, assignment.CleanupFinalizer) {
		existing.Finalizers = append(existing.Finalizers, assignment.CleanupFinalizer)
		if err := s.K8sClient.Update(ctx, &existing); err != nil {
			return nil, true, grpcKubernetesError(err)
		}
	}
	existingEnvelope, err := assignment.AssignmentFromAnnotation(&existing)
	if err != nil {
		return nil, true, status.Errorf(codes.Unavailable, "read existing Sandbox assignment: %v", err)
	}
	if existingEnvelope == nil {
		initialized, ok, initErr := s.initializeUnassignedExistingCreate(ctx, &existing, plan)
		if initErr != nil {
			return nil, true, initErr
		}
		if ok {
			existingEnvelope = &initialized
		}
	}
	if existingEnvelope == nil {
		return &acceptedCreate{sandbox: existing.DeepCopy(), parameters: plan.parameters, poolRuntime: plan.poolRuntime}, true, nil
	}
	selected, ok := s.Orchestrator.Registry.GetFastletByID(placement.NewFastletID(existing.Namespace, existingEnvelope.FastletName))
	if !ok {
		return nil, true, status.Error(codes.Unavailable, orchestration.ErrAssignedFastletUnavailable.Error())
	}
	return &acceptedCreate{
		sandbox: existing.DeepCopy(), candidates: []placement.FastletInfo{selected}, assignment: *existingEnvelope, parameters: plan.parameters, poolRuntime: plan.poolRuntime,
	}, true, nil
}

func (s *Server) provisionRuntime(ctx context.Context, accepted *acceptedCreate, completion fastletapi.CreateCompletion) (*fastletapi.SandboxStatus, error) {
	tried := make(map[placement.FastletID]struct{})
	requiredAffinity := hasRequiredAffinity(accepted)
	manifest404FallbackTried := false
	for index := 0; index < len(accepted.candidates) && len(tried) < maxCreateCandidateAttempts; index++ {
		candidate := accepted.candidates[index]
		if _, duplicate := tried[candidate.ID]; duplicate {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}
		tried[candidate.ID] = struct{}{}
		if index > 0 {
			orchestration.RecordTopKRetry("attempt")
			if err := s.advanceCreateAssignment(ctx, accepted, candidate); err != nil {
				return nil, err
			}
		}
		finishFastletCreate := observeCreateStage("fastlet_create")
		response, callErr := s.Orchestrator.CreateRuntimeOnCandidateWithCompletion(ctx, accepted.sandbox, candidate, accepted.assignment, completion, accepted.parameters)
		finishFastletCreate(callErr)
		if callErr == nil && response != nil && response.Sandbox != nil {
			return response.Sandbox, nil
		}
		if callErr == nil {
			return nil, status.Error(codes.Unavailable, "Fastlet Create returned no Sandbox observation; Sandbox intent is persisted for Controller recovery")
		}
		if observed, done, err := s.handleProvisionCandidateFailure(ctx, accepted, candidate, completion, callErr, requiredAffinity, &manifest404FallbackTried); done {
			return observed, err
		}
		if isNodeRuntimeUnavailableRejection(callErr) && candidate.NodeName != "" {
			accepted.candidates = pruneCandidatesOnNode(accepted.candidates, index, candidate.NodeName)
		}
		hasBudget := len(tried) < maxCreateCandidateAttempts
		if accepted.created && index+1 == len(accepted.candidates) && hasBudget {
			// Only a definite rejection permits widening placement. Unknown
			// outcomes and replayed intents must retain their durable identity.
			if err := s.refreshCreateCandidates(ctx, accepted, candidate, tried); err != nil {
				return nil, err
			}
		}
		if index+1 < len(accepted.candidates) && hasBudget {
			orchestration.RecordTopKRetry("candidate_rejected")
			klog.FromContext(ctx).Info("fastlet candidate rejected; advancing to the next candidate",
				"fastlet", candidate.ID, "sandbox", accepted.sandbox.Name, "err", callErr)
			continue
		}
		return s.finishRejectedCreate(ctx, accepted, callErr)
	}
	return nil, status.Error(codes.ResourceExhausted, orchestration.ErrNoCandidate.Error())
}

func (s *Server) handleProvisionCandidateFailure(
	ctx context.Context,
	accepted *acceptedCreate,
	candidate placement.FastletInfo,
	completion fastletapi.CreateCompletion,
	callErr error,
	requiredAffinity bool,
	manifest404FallbackTried *bool,
) (*fastletapi.SandboxStatus, bool, error) {
	if requiredAffinity {
		return nil, true, s.handleRequiredAffinityProvisionFailure(ctx, accepted, callErr)
	}
	if shouldTryManifest404Fallback(accepted, callErr, *manifest404FallbackTried) {
		*manifest404FallbackTried = true
		if observed, handled, fallbackErr := s.tryManifest404PublishingFallback(ctx, accepted, candidate, completion); handled {
			return observed, true, fallbackErr
		}
	}
	if err, retryable := s.handleProvisionFailure(ctx, accepted, callErr); !retryable {
		return nil, true, err
	}
	return nil, false, nil
}

func isNodeRuntimeUnavailableRejection(err error) bool {
	var failure *fastletapi.FastletError
	return errors.As(err, &failure) &&
		failure.Code == fastletapi.ErrorRuntimeUnavailable &&
		failure.Reason == fastletapi.AdmissionReasonNodeRuntimeUnavailable &&
		fastletapi.CreateDispositionFromError(err) == fastletapi.CreateDispositionRejectedBeforeSideEffects
}

func pruneCandidatesOnNode(candidates []placement.FastletInfo, currentIndex int, nodeName string) []placement.FastletInfo {
	if currentIndex+1 >= len(candidates) || nodeName == "" {
		return candidates
	}
	pruned := make([]placement.FastletInfo, 0, len(candidates))
	pruned = append(pruned, candidates[:currentIndex+1]...)
	for _, candidate := range candidates[currentIndex+1:] {
		if candidate.NodeName == nodeName {
			continue
		}
		pruned = append(pruned, candidate)
	}
	return pruned
}

func hasRequiredAffinity(accepted *acceptedCreate) bool {
	if accepted == nil {
		return false
	}
	if accepted.affinity.Mode == placement.AffinityRequired {
		return true
	}
	_, required, err := orchestration.RequiredAffinity(accepted.sandbox)
	return err == nil && required
}

func shouldTryManifest404Fallback(accepted *acceptedCreate, callErr error, alreadyTried bool) bool {
	if alreadyTried || accepted.affinity.Mode != placement.AffinityNone {
		return false
	}
	// Only a pre-side-effects rejection proves the first Fastlet never
	// booted the Sandbox; falling back on an unknown outcome could execute
	// the same Sandbox on a second Fastlet.
	if fastletapi.CreateDispositionFromError(callErr) != fastletapi.CreateDispositionRejectedBeforeSideEffects ||
		!isRegistryManifestNotFoundError(callErr) {
		return false
	}
	// oci:// digest references fall back on registry manifest 404s; native
	// template names fall back on Firecracker pools only so a non-Firecracker
	// image 404 cannot inherit a same-namespace native snapshot's affinity.
	image := accepted.sandbox.Spec.Image
	if isDigestOCITemplate(image) {
		return true
	}
	return accepted.poolRuntime == apiv1alpha2.RuntimeFirecracker &&
		image != "" && !strings.HasPrefix(image, ocitemplate.Prefix)
}

func (s *Server) handleRequiredAffinityProvisionFailure(ctx context.Context, accepted *acceptedCreate, callErr error) error {
	if volErr, ok := fastletVolumeStatusError(callErr); ok {
		if err := s.rollbackRejectedCreate(ctx, accepted, callErr); err != nil {
			return err
		}
		return volErr
	}
	if orchestration.IsTerminalSandboxActionFailure(callErr) {
		if err := s.rollbackRejectedCreate(ctx, accepted, callErr); err != nil {
			return err
		}
		return status.Errorf(codes.FailedPrecondition, "Sandbox Action failed: %v", callErr)
	}
	var affinityErr *placement.AffinityRejectionError
	if errors.As(callErr, &affinityErr) {
		if err := s.rollbackRejectedCreate(ctx, accepted, callErr); err != nil {
			return err
		}
		return grpcAffinityRejectionError(affinityErr)
	}
	return s.handleRequiredAffinityFastletError(ctx, accepted, callErr)
}

func (s *Server) handleRequiredAffinityFastletError(ctx context.Context, accepted *acceptedCreate, callErr error) error {
	var failure *fastletapi.FastletError
	if !errors.As(callErr, &failure) {
		return status.Errorf(codes.Unavailable, "Sandbox intent is persisted and Controller will retry: %v", callErr)
	}
	rejectedBeforeSideEffects := fastletapi.CreateDispositionFromError(callErr) == fastletapi.CreateDispositionRejectedBeforeSideEffects
	code, msg, matched := classifyRequiredAffinityFastletError(failure, callErr, rejectedBeforeSideEffects)
	if !matched {
		return status.Errorf(codes.Unavailable, "Sandbox intent is persisted and Controller will retry: %v", callErr)
	}
	if rejectedBeforeSideEffects {
		if err := s.rollbackRejectedCreate(ctx, accepted, callErr); err != nil {
			return err
		}
	}
	return status.Error(code, msg)
}

func classifyRequiredAffinityFastletError(failure *fastletapi.FastletError, callErr error, rejectedBeforeSideEffects bool) (codes.Code, string, bool) {
	switch failure.Code {
	case fastletapi.ErrorLocalArtifactUnavailable:
		return codes.FailedPrecondition, fmt.Sprintf("required local snapshot artifact unavailable on Fastlet: %v", callErr), true
	case fastletapi.ErrorCapacityRejected:
		return codes.ResourceExhausted, fmt.Sprintf("required affinity Fastlet rejected admission: %v", callErr), true
	}
	if !rejectedBeforeSideEffects || !orchestration.IsCandidateRejection(callErr) {
		return codes.Unavailable, "", false
	}
	if failure.Code == fastletapi.ErrorProfileMismatch {
		return codes.FailedPrecondition, fmt.Sprintf("required affinity Fastlet incompatible: %v", callErr), true
	}
	return codes.Unavailable, fmt.Sprintf("required affinity Fastlet rejected admission: %v", callErr), true
}

func isRegistryManifestNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	var failure *fastletapi.FastletError
	if !errors.As(err, &failure) {
		return false
	}
	if failure.Code == fastletapi.ErrorLocalArtifactUnavailable {
		return false
	}
	if failure.Code != fastletapi.ErrorRuntimeUnavailable && failure.Code != fastletapi.ErrorNotFound {
		return false
	}
	lower := strings.ToLower(failure.Message)
	return strings.Contains(lower, "manifest_unknown") ||
		strings.Contains(lower, "manifest unknown") ||
		strings.Contains(lower, "404") ||
		strings.Contains(lower, "not found")
}

func (s *Server) findPublishingSnapshotFromAPIServer(ctx context.Context, namespace, image string, poolRuntime apiv1alpha2.RuntimeName) (*apiv1alpha2.SandboxSnapshot, placement.FastletAffinity, bool) {
	if s.K8sClient == nil || image == "" {
		return nil, placement.FastletAffinity{}, false
	}
	matchByTemplate := !isDigestOCITemplate(image)
	if matchByTemplate && (strings.HasPrefix(image, ocitemplate.Prefix) || poolRuntime != apiv1alpha2.RuntimeFirecracker) {
		return nil, placement.FastletAffinity{}, false
	}
	var list apiv1alpha2.SandboxSnapshotList
	if err := s.K8sClient.List(ctx, &list, client.InNamespace(namespace)); err != nil {
		klog.FromContext(ctx).V(2).Info("fallback SandboxSnapshot list after manifest 404 failed", "namespace", namespace, "err", err)
		return nil, placement.FastletAffinity{}, false
	}
	sel := selectSnapshotAffinityResult(list.Items, image, matchByTemplate)
	// The recency-aware selection already resolves which artifact is
	// current: a Required result means a live Publishing task (newer than
	// any succeeded alias for native names, or with no succeeded sibling
	// for oci:// refs), which is exactly the case this fallback rescues.
	if sel.affinity.Mode != placement.AffinityRequired || sel.sourceSnapshotName == "" {
		return nil, placement.FastletAffinity{}, false
	}
	for index := range list.Items {
		item := &list.Items[index]
		if item.Name == sel.sourceSnapshotName && matchesSnapshotImage(item, image, matchByTemplate) {
			return item.DeepCopy(), sel.affinity, true
		}
	}
	return nil, placement.FastletAffinity{}, false
}

func (s *Server) tryManifest404PublishingFallback(
	ctx context.Context,
	accepted *acceptedCreate,
	failedCandidate placement.FastletInfo,
	completion fastletapi.CreateCompletion,
) (*fastletapi.SandboxStatus, bool, error) {
	matched, required, ok := s.findPublishingSnapshotFromAPIServer(ctx, accepted.sandbox.Namespace, accepted.sandbox.Spec.Image, accepted.poolRuntime)
	if !ok {
		return nil, false, nil
	}
	s.recordPublishingSnapshot(matched)
	if failedCandidate.PodName == required.FastletName && failedCandidate.PodUID == required.PodUID {
		return nil, false, nil
	}
	// For an adopted durable CR (!accepted.created), persist the recovered
	// required affinity before candidate checks so the Controller never drifts
	// it or keeps retrying the non-producing Fastlet if the producer is full.
	if !accepted.created {
		updated, err := s.persistPlacementAffinity(ctx, client.ObjectKeyFromObject(accepted.sandbox), assignment.PlacementAffinity{
			Mode:               assignment.PlacementAffinityModeRequired,
			FastletName:        required.FastletName,
			FastletPodUID:      required.PodUID,
			SourceSnapshotName: matched.Name,
			SourceManifestRef:  accepted.sandbox.Spec.Image,
		})
		if err != nil {
			return nil, true, grpcKubernetesError(err)
		}
		accepted.sandbox = updated
		accepted.affinity = required
	}
	candidates, err := s.Orchestrator.FastPathCandidatesWithAffinity(accepted.sandbox, accepted.sandbox.Name, accepted.parameters, nil, required)
	if err != nil {
		if rollbackErr := s.rollbackRejectedCreate(ctx, accepted, err); rollbackErr != nil {
			return nil, true, rollbackErr
		}
		var affinityErr *placement.AffinityRejectionError
		if errors.As(err, &affinityErr) {
			return nil, true, grpcAffinityRejectionError(affinityErr)
		}
		if errors.Is(err, orchestration.ErrNoCandidate) {
			return nil, true, status.Error(codes.ResourceExhausted, err.Error())
		}
		return nil, true, err
	}
	candidates = compatibleCandidates(candidates, accepted.parameters.FastletRevision)
	if len(candidates) == 0 {
		if rollbackErr := s.rollbackRejectedCreate(ctx, accepted, errors.New("required Fastlet revision mismatch")); rollbackErr != nil {
			return nil, true, rollbackErr
		}
		return nil, true, status.Error(codes.FailedPrecondition, "required Fastlet does not have the current Pool compatibility revision")
	}
	target := candidates[0]
	if accepted.created {
		updated, err := s.persistPlacementAffinity(ctx, client.ObjectKeyFromObject(accepted.sandbox), assignment.PlacementAffinity{
			Mode:               assignment.PlacementAffinityModeRequired,
			FastletName:        required.FastletName,
			FastletPodUID:      required.PodUID,
			SourceSnapshotName: matched.Name,
			SourceManifestRef:  accepted.sandbox.Spec.Image,
		})
		if err != nil {
			if rollbackErr := s.rollbackRejectedCreate(ctx, accepted, err); rollbackErr != nil {
				return nil, true, rollbackErr
			}
			return nil, true, grpcKubernetesError(err)
		}
		accepted.sandbox = updated
		accepted.affinity = required
	}
	if err := s.advanceCreateAssignment(ctx, accepted, target); err != nil {
		return nil, true, err
	}
	finishFastletCreate := observeCreateStage("fastlet_create")
	response, callErr := s.Orchestrator.CreateRuntimeOnCandidateWithCompletion(ctx, accepted.sandbox, target, accepted.assignment, completion, accepted.parameters)
	finishFastletCreate(callErr)
	if callErr == nil && response != nil && response.Sandbox != nil {
		return response.Sandbox, true, nil
	}
	if callErr == nil {
		return nil, true, status.Error(codes.Unavailable, "Fastlet Create returned no Sandbox observation; Sandbox intent is persisted for Controller recovery")
	}
	return nil, true, s.handleRequiredAffinityProvisionFailure(ctx, accepted, callErr)
}

func (s *Server) persistPlacementAffinity(ctx context.Context, key client.ObjectKey, affinity assignment.PlacementAffinity) (*apiv1alpha2.Sandbox, error) {
	var updated *apiv1alpha2.Sandbox
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		var current apiv1alpha2.Sandbox
		if err := s.K8sClient.Get(ctx, key, &current); err != nil {
			return err
		}
		if current.DeletionTimestamp != nil {
			return assignment.ErrSandboxDeleting
		}
		before := current.DeepCopy()
		if err := assignment.SetPlacementAffinityAnnotation(&current, affinity); err != nil {
			return err
		}
		if err := s.K8sClient.Patch(ctx, &current, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
		updated = current.DeepCopy()
		return nil
	})
	return updated, err
}

func (s *Server) handleProvisionFailure(ctx context.Context, accepted *acceptedCreate, callErr error) (error, bool) {
	if volErr, ok := fastletVolumeStatusError(callErr); ok {
		if err := s.rollbackRejectedCreate(ctx, accepted, callErr); err != nil {
			return err, false
		}
		return volErr, false
	}
	if orchestration.IsTerminalSandboxActionFailure(callErr) {
		if accepted.created {
			uid := accepted.sandbox.UID
			rollbackContext, rollbackSpan := observability.Start(ctx, "fastpath.create.rollback")
			delErr := s.K8sClient.Delete(rollbackContext, accepted.sandbox, client.Preconditions{UID: &uid})
			observability.End(rollbackSpan, client.IgnoreNotFound(delErr))
			if delErr != nil && !apierrors.IsNotFound(delErr) {
				klog.FromContext(ctx).Error(delErr, "delete Sandbox CR after terminal Action failure", "sandbox", accepted.sandbox.Name)
			} else {
				s.markDeletedSandboxReleasing(accepted.sandbox, delErr)
			}
		}
		return status.Errorf(codes.FailedPrecondition, "Sandbox Action failed: %v", callErr), false
	}
	// A local reservation conflict happens before the Fastlet RPC. It is a
	// definitive rejection only while this call owns the newly created intent,
	// so candidate retry or rollback cannot disrupt an idempotent replay that
	// is already using the durable assignment.
	ownedLocalRejection := accepted.created && errors.Is(callErr, orchestration.ErrLocalReservationConflict)
	if !orchestration.IsCandidateRejection(callErr) && !ownedLocalRejection {
		return status.Errorf(codes.Unavailable, "Sandbox intent is persisted and Controller will retry: %v", callErr), false
	}
	return nil, true
}

func (s *Server) finishRejectedCreate(ctx context.Context, accepted *acceptedCreate, rejection error) (*fastletapi.SandboxStatus, error) {
	if !accepted.created {
		return nil, status.Errorf(codes.Unavailable, "existing Sandbox intent retained after assigned Fastlet rejection: %v", rejection)
	}
	if err := s.rollbackRejectedCreate(ctx, accepted, rejection); err != nil {
		return nil, err
	}
	return nil, status.Errorf(codes.ResourceExhausted, "all Fastlet candidates rejected admission: %v", rejection)
}

// Only an intent created by this call can be rolled back after every attempted
// Fastlet has proven that it performed no runtime side effects. The finalizer
// keeps the deletion safe if the Controller observed the CRD concurrently.
func (s *Server) rollbackRejectedCreate(ctx context.Context, accepted *acceptedCreate, rejection error) error {
	if !accepted.created {
		return nil
	}
	uid := accepted.sandbox.UID
	ctx, span := observability.Start(ctx, "fastpath.create.rollback")
	err := s.K8sClient.Delete(ctx, accepted.sandbox, client.Preconditions{UID: &uid})
	observability.End(span, client.IgnoreNotFound(err))
	if err != nil && !apierrors.IsNotFound(err) {
		return status.Errorf(codes.Unavailable, "all Fastlet candidates rejected and intent rollback failed: rejection=%v rollback=%v", rejection, err)
	}
	s.markDeletedSandboxReleasing(accepted.sandbox, err)
	return nil
}

func (s *Server) reserveSandboxVolumes(ctx context.Context, sandbox *apiv1alpha2.Sandbox) (*VolumeClaimReservation, error) {
	if s.VolumeClaimTracker == nil || sandbox == nil || len(sandbox.Spec.Volumes) == 0 {
		return &VolumeClaimReservation{done: true}, nil
	}
	// Always reserve with an empty UID (pending token) until the full
	// CreateSpecHash is verified by acceptCreateIntent/loadExistingCreateIntent,
	// so a conflicting replay carrying a prior UID cannot overwrite or evict
	// the live Sandbox's durable claim ownership.
	return s.VolumeClaimTracker.Reserve(
		ctx, sandbox.Namespace, sandbox.Name, "",
		sandbox.Annotations[assignment.AnnotationCreateSpecHash], sandbox.Spec.Volumes,
	)
}

func (s *Server) markDeletedSandboxReleasing(sandbox *apiv1alpha2.Sandbox, deleteErr error) {
	if s.VolumeClaimTracker == nil || sandbox == nil || len(sandbox.Spec.Volumes) == 0 {
		return
	}
	if apierrors.IsNotFound(deleteErr) {
		s.VolumeClaimTracker.Release(sandbox.Namespace, sandbox.Name, sandbox.UID)
		return
	}
	s.VolumeClaimTracker.MarkReleasing(sandbox)
}

// refreshCreateCandidates keeps refresh selection registry-only and preserves
// the original profiles; the caller advances the durable assignment with CAS.
func (s *Server) refreshCreateCandidates(ctx context.Context, accepted *acceptedCreate, candidate placement.FastletInfo, tried map[placement.FastletID]struct{}) error {
	parameters := orchestration.RuntimeParameters{
		RuntimeName: candidate.RuntimeName, RuntimeProfileHash: accepted.assignment.RuntimeProfileHash,
		ResourceProfileHash: accepted.assignment.ResourceProfileHash, InfraRevision: accepted.assignment.InfraRevision,
		FastletRevision: candidate.FastletRevision,
		ResourceMode:    accepted.parameters.ResourceMode,
		ResourceDemand:  accepted.parameters.ResourceDemand,
	}
	if accepted.parameters.PoolUID != "" {
		parameters = accepted.parameters
	}
	finishSelection := observeCreateStage("candidate_selection")
	more, selectionErr := s.Orchestrator.FastPathCandidatesMatching(accepted.sandbox, accepted.sandbox.Name, parameters, tried)
	finishSelection(selectionErr)
	if selectionErr != nil && !errors.Is(selectionErr, orchestration.ErrNoCandidate) {
		return status.Errorf(codes.Unavailable, "candidate refresh failed; intent retained: %v", selectionErr)
	}
	more = compatibleCandidates(more, parameters.FastletRevision)
	remaining := maxCreateCandidateAttempts - len(tried)
	if len(more) > remaining {
		more = more[:remaining]
	}
	accepted.candidates = append(accepted.candidates, more...)
	return nil
}

func (s *Server) advanceCreateAssignment(ctx context.Context, accepted *acceptedCreate, candidate placement.FastletInfo) error {
	runtimeInstanceID, err := idgen.GenerateRequestID()
	if err != nil {
		return status.Errorf(codes.Internal, "generate runtime instance ID: %v", err)
	}
	next, err := orchestration.AssignmentForCandidate(candidate, accepted.assignment.Attempt+1, accepted.assignment.InstanceGeneration, accepted.assignment.RouteGeneration+1, runtimeInstanceID)
	if err != nil {
		return status.Errorf(codes.FailedPrecondition, "invalid Fastlet candidate: %v", err)
	}
	sandbox, err := s.casCreateAssignment(ctx, accepted, next)
	if err != nil {
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		if errors.Is(err, assignment.ErrAssignmentProjectionConflict) {
			return status.Errorf(codes.Aborted, "assignment status projection did not converge: %v", err)
		}
		return status.Errorf(codes.Aborted, "assignment changed concurrently: %v", err)
	}
	accepted.sandbox, accepted.assignment = sandbox, next
	return nil
}

// Consecutive proven rejections can advance the annotation faster than the
// reconciler projects it. Retain both the complete annotation CAS and strict
// EffectiveAssignment check; only wait for this one projection error.
func (s *Server) casCreateAssignment(ctx context.Context, accepted *acceptedCreate, next assignment.AssignmentEnvelope) (sandbox *apiv1alpha2.Sandbox, err error) {
	key := client.ObjectKeyFromObject(accepted.sandbox)
	ctx, span := observability.Start(ctx, "fastpath.create.assignment_cas")
	defer func() { observability.End(span, err) }()
	sandbox, err = assignment.CASAssignmentAnnotation(ctx, s.K8sClient, key, accepted.assignment, next)
	if !errors.Is(err, assignment.ErrAssignmentProjectionConflict) {
		return sandbox, err
	}
	stageCtx, finish := startCreateStage(ctx, "assignment_projection_wait")
	waitCtx, cancel := context.WithTimeout(stageCtx, assignmentProjectionWaitTimeout)
	defer cancel()
	klog.FromContext(ctx).Info("waiting for assignment status projection",
		"sandbox", key.Name, "attempt", accepted.assignment.Attempt,
		"routeGeneration", accepted.assignment.RouteGeneration, "err", err)
	err = (wait.Backoff{
		Duration: 10 * time.Millisecond, Factor: 2, Jitter: .1, Cap: 200 * time.Millisecond, Steps: 32,
	}).DelayFunc().Until(waitCtx, true, true, func(ctx context.Context) (bool, error) {
		var attemptErr error
		sandbox, attemptErr = assignment.CASAssignmentAnnotation(ctx, s.K8sClient, key, accepted.assignment, next)
		if errors.Is(attemptErr, assignment.ErrAssignmentProjectionConflict) {
			return false, nil
		}
		return attemptErr == nil, attemptErr
	})
	if ctx.Err() != nil {
		err = ctx.Err()
	} else if errors.Is(err, context.DeadlineExceeded) {
		err = fmt.Errorf("projection did not converge within %s: %w", assignmentProjectionWaitTimeout, assignment.ErrAssignmentProjectionConflict)
	}
	finish(err)
	klog.FromContext(ctx).Info("assignment status projection wait finished",
		"sandbox", key.Name, "attempt", accepted.assignment.Attempt,
		"routeGeneration", accepted.assignment.RouteGeneration, "err", err)
	return sandbox, err
}

func (s *Server) withReferenceIdentity(ctx context.Context, ref *fastpathv2.SandboxReference) context.Context {
	if ref == nil || ref.NamespacedName == nil || ref.NamespacedName.Name == "" {
		return ctx
	}
	namespace := ref.NamespacedName.Namespace
	if namespace == "" {
		namespace = s.defaultNamespace()
	}
	return observability.WithIdentity(ctx, observability.Identity{
		Namespace:   namespace,
		SandboxName: ref.NamespacedName.Name,
		SandboxUID:  ref.ExpectedUid,
	})
}

func (s *Server) GetSandbox(ctx context.Context, request *fastpathv2.GetSandboxRequest) (*fastpathv2.GetSandboxResponse, error) {
	if request == nil || request.Sandbox == nil {
		return nil, status.Error(codes.InvalidArgument, "sandbox reference is required")
	}
	ctx = s.withReferenceIdentity(ctx, request.Sandbox)
	sandbox, err := s.sandboxFromReferenceAtGeneration(ctx, request.Sandbox, request.ExpectedGeneration)
	if err != nil {
		return nil, err
	}
	ctx = observability.WithIdentity(ctx, observability.Identity{
		Namespace:   sandbox.Namespace,
		SandboxName: sandbox.Name,
		SandboxUID:  string(sandbox.UID),
	})
	if err := checkGenerationFloor(sandbox, request.ExpectedGeneration); err != nil {
		return nil, err
	}
	// Pause states belong to the controller FSM. The runtime may already be
	// released while its assignment is still present, and Fastlet cannot
	// report these states even before release.
	if sandbox.Status.Runtime.State == apiv1alpha2.RuntimePausing ||
		sandbox.Status.Runtime.State == apiv1alpha2.RuntimePublishing ||
		sandbox.Status.Runtime.State == apiv1alpha2.RuntimePaused {
		return &fastpathv2.GetSandboxResponse{Sandbox: s.sandboxInfoFromCRD(sandbox), Generation: sandbox.Generation}, nil
	}
	// Without a durable assignment there is no live runtime to inspect: a
	// paused Sandbox (no placement) and a resume waiting for capacity both
	// project the durable CRD state instead of failing the read.
	envelope, assignmentErr := assignment.EffectiveAssignment(sandbox)
	if assignmentErr != nil || envelope == nil {
		return &fastpathv2.GetSandboxResponse{Sandbox: s.sandboxInfoFromCRD(sandbox), Generation: sandbox.Generation}, nil //nolint:nilerr // intentional degraded read: project durable CRD state when assignment is absent or unreadable
	}
	info, _, _, err := s.inspectAssignedSandbox(ctx, sandbox)
	if err != nil {
		return nil, err
	}
	return &fastpathv2.GetSandboxResponse{Sandbox: info, Generation: sandbox.Generation}, nil
}

func (s *Server) ListSandboxes(ctx context.Context, request *fastpathv2.ListSandboxesRequest) (*fastpathv2.ListSandboxesResponse, error) {
	if request == nil {
		request = &fastpathv2.ListSandboxesRequest{}
	}
	namespace := request.Namespace
	if namespace == "" {
		namespace = s.defaultNamespace()
	}
	if request.PageSize < 0 || request.PageSize > 500 {
		return nil, status.Error(codes.InvalidArgument, "page_size must be between 0 and 500")
	}
	if err := validateMetadata(request.Metadata); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	options := []client.ListOption{client.InNamespace(namespace)}
	if len(request.Metadata) > 0 {
		selector := make(map[string]string, len(request.Metadata))
		for name, value := range request.Metadata {
			selector[metadataLabelKey(name)] = value
		}
		options = append(options, client.MatchingLabels(selector))
	}
	if request.PageSize > 0 {
		options = append(options, client.Limit(request.PageSize))
	}
	if request.PageToken != "" {
		options = append(options, client.Continue(request.PageToken))
	}
	reader := s.K8sClient
	fromCache := s.RouteCache != nil && request.PageSize == 0 && request.PageToken == ""
	if fromCache {
		reader = s.RouteCache
		// Summaries copy only scalar fields. Keep the shared cache objects read-only.
		options = append(options, client.UnsafeDisableDeepCopy)
	}
	var list apiv1alpha2.SandboxList
	if err := reader.List(ctx, &list, options...); err != nil {
		return nil, grpcKubernetesError(err)
	}
	nextPageToken := list.Continue
	if fromCache {
		// controller-runtime's cache always sets Continue="continue-not-supported" on List.
		nextPageToken = ""
	}
	response := &fastpathv2.ListSandboxesResponse{Items: make([]*fastpathv2.SandboxSummary, 0, len(list.Items)), NextPageToken: nextPageToken}
	for index := range list.Items {
		response.Items = append(response.Items, &fastpathv2.SandboxSummary{Identity: protoIdentity(&list.Items[index]), Generation: list.Items[index].Generation})
	}
	return response, nil
}

func (s *Server) UpdateSandbox(ctx context.Context, request *fastpathv2.UpdateSandboxRequest) (*fastpathv2.UpdateSandboxResponse, error) {
	if request == nil || request.Sandbox == nil {
		return nil, status.Error(codes.InvalidArgument, "sandbox reference is required")
	}
	if err := validateMetadata(request.MetadataUpsert); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	for _, name := range request.MetadataDeleteKeys {
		if problems := kvalidation.IsDNS1123Label(name); len(problems) > 0 {
			return nil, status.Errorf(codes.InvalidArgument, "metadata delete key %q is invalid: %s", name, problems[0])
		}
	}
	initial, err := s.sandboxFromReferenceAtGeneration(ctx, request.Sandbox, request.ExpectedGeneration)
	if err != nil {
		return nil, err
	}
	ctx = observability.WithIdentity(ctx, observability.Identity{
		RequestID: initial.Annotations[assignment.AnnotationRequestID], Namespace: initial.Namespace,
		SandboxName: initial.Name, SandboxUID: string(initial.UID), InstanceGeneration: initial.Generation,
	})
	key := client.ObjectKeyFromObject(initial)
	var updated apiv1alpha2.Sandbox
	firstAttempt := true
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var sandbox apiv1alpha2.Sandbox
		if firstAttempt {
			sandbox = *initial.DeepCopy()
			firstAttempt = false
		} else {
			if err := s.K8sClient.Get(ctx, key, &sandbox); err != nil {
				return err
			}
		}
		if err := checkExpectedGeneration(&sandbox, request.ExpectedGeneration); err != nil {
			return err
		}
		if err := checkReferenceUID(&sandbox, request.Sandbox.ExpectedUid); err != nil {
			return err
		}
		if err := s.applySandboxUpdate(ctx, &sandbox, request); err != nil {
			return err
		}
		if sandbox.Labels == nil {
			sandbox.Labels = make(map[string]string)
		}
		for name, value := range request.MetadataUpsert {
			sandbox.Labels[metadataLabelKey(name)] = value
		}
		for _, name := range request.MetadataDeleteKeys {
			delete(sandbox.Labels, metadataLabelKey(name))
		}
		if err := s.K8sClient.Update(ctx, &sandbox); err != nil {
			return err
		}
		updated = *sandbox.DeepCopy()
		return nil
	})
	if err != nil {
		if status.Code(err) != codes.Unknown {
			return nil, err
		}
		return nil, grpcKubernetesError(err)
	}
	klog.FromContext(ctx).Info("fastpath sandbox updated", "committedGeneration", updated.Generation)
	return &fastpathv2.UpdateSandboxResponse{Sandbox: protoIdentity(&updated), CommittedGeneration: updated.Generation}, nil
}

func (s *Server) applySandboxUpdate(ctx context.Context, sandbox *apiv1alpha2.Sandbox, request *fastpathv2.UpdateSandboxRequest) error {
	switch value := request.Update.(type) {
	case nil:
		return nil
	case *fastpathv2.UpdateSandboxRequest_ExpiresAtUnixSeconds:
		if sandbox.Spec.State == apiv1alpha2.SandboxStatePaused || sandbox.Annotations[lifecycle.AnnotationPause] != "" {
			return status.Error(codes.FailedPrecondition, "expireTime cannot change while Sandbox is Paused; pass expires_at_unix_seconds on ResumeSandbox instead")
		}
		if lifecycle.PausedExpired(sandbox) {
			return status.Error(codes.FailedPrecondition, "Sandbox paused checkpoint retention has expired; use resetRevision to start a fresh instance")
		}
		if value.ExpiresAtUnixSeconds < 0 || value.ExpiresAtUnixSeconds > 0 && !time.Unix(value.ExpiresAtUnixSeconds, 0).After(s.clockNow()) {
			return status.Error(codes.InvalidArgument, "expires_at_unix_seconds must be zero or in the future")
		}
		if value.ExpiresAtUnixSeconds == 0 {
			sandbox.Spec.ExpireTime = nil
		} else {
			expires := metav1.NewTime(time.Unix(value.ExpiresAtUnixSeconds, 0).UTC())
			sandbox.Spec.ExpireTime = &expires
		}
		lifecycle.ClearPauseGrace(sandbox)
	case *fastpathv2.UpdateSandboxRequest_ResetRevision:
		parsed, err := time.Parse(time.RFC3339Nano, value.ResetRevision)
		if err != nil {
			return status.Errorf(codes.InvalidArgument, "invalid reset_revision: %v", err)
		}
		if current := sandbox.Spec.ResetRevision; current == nil || parsed.After(current.Time) {
			sandbox.Spec.ResetRevision = &metav1.Time{Time: parsed}
		}
	case *fastpathv2.UpdateSandboxRequest_FailurePolicy:
		if value.FailurePolicy != fastpathv2.FailurePolicy_MANUAL && value.FailurePolicy != fastpathv2.FailurePolicy_AUTO_RECREATE {
			return status.Error(codes.InvalidArgument, "failure_policy is invalid")
		}
		sandbox.Spec.FailurePolicy = toFailurePolicy(value.FailurePolicy)
	case *fastpathv2.UpdateSandboxRequest_RecoveryTimeoutSeconds:
		if value.RecoveryTimeoutSeconds < 0 || value.RecoveryTimeoutSeconds > 86400 {
			return status.Error(codes.InvalidArgument, "recovery_timeout_seconds must be between 0 and 86400")
		}
		sandbox.Spec.RecoveryTimeoutSeconds = value.RecoveryTimeoutSeconds
	case *fastpathv2.UpdateSandboxRequest_ActionBindings:
		return s.applyActionBindingsUpdate(ctx, sandbox, value.ActionBindings)
	default:
		return status.Error(codes.InvalidArgument, "unknown Sandbox update")
	}
	return nil
}

func (s *Server) applyActionBindingsUpdate(ctx context.Context, sandbox *apiv1alpha2.Sandbox, update *fastpathv2.ReplaceActionBindings) error {
	if update == nil {
		return status.Error(codes.InvalidArgument, "action_bindings is required")
	}
	for _, item := range update.Items {
		if item != nil && item.SensitiveInput != "" {
			return status.Error(codes.InvalidArgument, "sensitive_input is only supported at Sandbox creation")
		}
	}
	bindings, err := apiActionBindings(update.Items)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	pool, err := s.getPool(ctx, sandbox.Namespace, sandbox.Spec.PoolRef)
	if err != nil {
		return err
	}
	probe := apiv1alpha2.SandboxSpec{ActionBindings: bindings}
	if err := probe.ValidateActionBindings(pool.Spec.ActionHandlers); err != nil {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	if err := validateExecActionBindingsImmutable(sandbox.Spec.ActionBindings, bindings, pool.Spec.ActionHandlers); err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	sandbox.Spec.ActionBindings = bindings
	return nil
}

// validateExecActionBindingsImmutable rejects adding, removing, or modifying
// input for any exec ActionHandler binding after Sandbox creation.
func validateExecActionBindingsImmutable(existing, updated []apiv1alpha2.ActionBinding, handlers []apiv1alpha2.ActionHandler) error {
	execHandlers := make(map[string]struct{})
	for _, h := range handlers {
		if h.Exec != nil {
			execHandlers[h.Name] = struct{}{}
		}
	}
	if len(execHandlers) == 0 {
		return nil
	}
	oldInputs := make(map[string]string)
	for _, b := range existing {
		if _, isExec := execHandlers[b.Handler]; isExec {
			oldInputs[b.Handler] = b.Input
		}
	}
	newInputs := make(map[string]string)
	for _, b := range updated {
		if _, isExec := execHandlers[b.Handler]; isExec {
			newInputs[b.Handler] = b.Input
		}
	}
	for name, newVal := range newInputs {
		oldVal, existed := oldInputs[name]
		if !existed {
			return fmt.Errorf("exec Action Binding %q cannot be added after Sandbox creation", name)
		}
		if oldVal != newVal {
			return fmt.Errorf("exec Action Binding %q is immutable after Sandbox creation", name)
		}
	}
	for name := range oldInputs {
		if _, stillPresent := newInputs[name]; !stillPresent {
			return fmt.Errorf("exec Action Binding %q cannot be removed after Sandbox creation", name)
		}
	}
	return nil
}

func (s *Server) DeleteSandbox(ctx context.Context, request *fastpathv2.DeleteRequest) (*fastpathv2.DeleteResponse, error) {
	if request == nil || request.Sandbox == nil {
		return nil, status.Error(codes.InvalidArgument, "sandbox reference is required")
	}
	sandbox, err := s.sandboxFromReference(ctx, request.Sandbox)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return &fastpathv2.DeleteResponse{}, nil
		}
		return nil, err
	}
	uid := sandbox.UID
	alreadyDeleting := sandbox.DeletionTimestamp != nil
	ctx = observability.WithIdentity(ctx, observability.Identity{
		Namespace: sandbox.Namespace, SandboxName: sandbox.Name, SandboxUID: string(sandbox.UID),
	})
	delCtx, delSpan := observability.Start(ctx, "fastpath.delete.crd_delete")
	err = s.K8sClient.Delete(delCtx, sandbox, client.Preconditions{UID: &uid})
	observability.End(delSpan, client.IgnoreNotFound(err))
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, grpcKubernetesError(err)
	}
	s.markDeletedSandboxReleasing(sandbox, err)
	if err == nil && !alreadyDeleting {
		s.dispatchProactiveRuntimeDelete(sandbox)
	}
	klog.FromContext(ctx).Info("fastpath sandbox deleted")
	return &fastpathv2.DeleteResponse{}, nil
}

// dispatchProactiveRuntimeDelete kicks off best-effort Fastlet runtime teardown
// immediately after DeletionTimestamp is persisted so VM/binding cleanup runs in
// parallel with controller watch delivery instead of queueing behind first-pass
// SandboxReconciler workers. SandboxReconciler remains the durable finalizer owner.
func (s *Server) dispatchProactiveRuntimeDelete(sandbox *apiv1alpha2.Sandbox) {
	if s.Orchestrator == nil || sandbox == nil || sandbox.UID == "" {
		return
	}
	envelope, err := assignment.AssignmentFromAnnotation(sandbox)
	if err != nil || envelope == nil {
		return
	}
	target := sandbox.DeepCopy()
	target.Status.Placement = envelope.StatusPlacement()
	target.Status.Runtime.Generation = envelope.InstanceGeneration
	target.Status.DataPlane.RouteGeneration = envelope.RouteGeneration

	s.proactiveDeleteMu.Lock()
	if s.proactiveDeleteQueue == nil {
		s.proactiveDeleteQueue = make(chan *apiv1alpha2.Sandbox, maxProactiveDeleteQueue)
	}
	select {
	case s.proactiveDeleteQueue <- target:
		if s.proactiveDeleteWorkers < maxProactiveDeleteWorkers {
			s.proactiveDeleteWorkers++
			go s.runProactiveDeleteWorker()
		}
	default:
	}
	s.proactiveDeleteMu.Unlock()
}

func (s *Server) runProactiveDeleteWorker() {
	for {
		var target *apiv1alpha2.Sandbox
		s.proactiveDeleteMu.Lock()
		select {
		case target = <-s.proactiveDeleteQueue:
		default:
			s.proactiveDeleteWorkers--
			s.proactiveDeleteMu.Unlock()
			return
		}
		doneHook := s.proactiveDeleteDone
		s.proactiveDeleteMu.Unlock()

		bgCtx, cancel := context.WithTimeout(observability.WithoutTracing(context.Background()), proactiveDeleteTimeout)
		delErr := s.Orchestrator.DeleteRuntime(bgCtx, target)
		cancel()
		if doneHook != nil {
			doneHook(client.ObjectKeyFromObject(target), delErr)
		}
	}
}

func (s *Server) ResolveEndpoint(ctx context.Context, request *fastpathv2.ResolveEndpointRequest) (*fastpathv2.ResolveEndpointResponse, error) {
	if request == nil || request.Sandbox == nil || request.Target == nil {
		return nil, status.Error(codes.InvalidArgument, "sandbox reference and endpoint target are required")
	}
	ctx = s.withReferenceIdentity(ctx, request.Sandbox)
	sandbox, err := s.sandboxFromReferenceAtGeneration(ctx, request.Sandbox, request.ExpectedGeneration)
	if err != nil {
		return nil, err
	}
	ctx = observability.WithIdentity(ctx, observability.Identity{
		Namespace:   sandbox.Namespace,
		SandboxName: sandbox.Name,
		SandboxUID:  string(sandbox.UID),
	})
	if err := checkGenerationFloor(sandbox, request.ExpectedGeneration); err != nil {
		return nil, err
	}
	port, componentName, protocol, err := s.resolveEndpointTarget(ctx, sandbox, request.Target)
	if err != nil {
		return nil, err
	}
	ctx = observability.WithIdentity(ctx, observability.Identity{TargetPort: port})
	info, envelope, fastlet, err := s.inspectAssignedSandbox(ctx, sandbox)
	if err != nil {
		return nil, err
	}
	if !info.Ready {
		return nil, status.Error(codes.FailedPrecondition, "Sandbox interaction is not Ready")
	}
	if componentName != "" && !componentReady(info.InfraComponents, componentName) {
		return nil, status.Errorf(codes.FailedPrecondition, "Infra Component %q route is not Ready", componentName)
	}
	credential, claims, err := s.issueRouteCredential(ctx, sandbox, port, componentName, protocol)
	if err != nil {
		return nil, err
	}
	baseURL := strings.TrimRight(s.SandboxProxyBaseURL, "/")
	if request.AccessMode == fastpathv2.EndpointAccessMode_DIRECT_FASTLET_PROXY {
		baseURL = "http://" + fastlet.PodIP + ":5780"
	}
	if baseURL == "" {
		return nil, status.Error(codes.FailedPrecondition, "Sandbox Proxy base URL is not configured")
	}
	path := dataplane.RoutePath(string(sandbox.UID), port)
	if componentName != "" {
		path = dataplane.ComponentRoutePath(string(sandbox.UID), componentName)
	}
	_ = envelope
	return &fastpathv2.ResolveEndpointResponse{
		SandboxUid: string(sandbox.UID),
		Endpoint: &fastpathv2.ResolvedEndpoint{
			ComponentName: componentName, Protocol: protocol, Port: port,
		},
		ProxyEndpoint:   baseURL + path,
		RequiredHeaders: map[string]string{dataplane.HeaderRouteCredential: credential},
		RouteGeneration: claims.RouteGeneration, ExpiresAtUnixSeconds: claims.ExpiresAt,
		Annotations: protoCallerAnnotations(sandbox.Annotations),
	}, nil
}

func (s *Server) GetPool(ctx context.Context, request *fastpathv2.GetPoolRequest) (*fastpathv2.PoolInfo, error) {
	if request == nil || request.PoolName == "" {
		return nil, status.Error(codes.InvalidArgument, "pool_name is required")
	}
	namespace := request.Namespace
	if namespace == "" {
		namespace = s.defaultNamespace()
	}
	pool, err := s.getPool(ctx, namespace, request.PoolName)
	if err != nil {
		return nil, err
	}
	return poolInfo(pool), nil
}

func (s *Server) ListPools(ctx context.Context, request *fastpathv2.ListPoolsRequest) (*fastpathv2.ListPoolsResponse, error) {
	namespace := s.defaultNamespace()
	if request != nil && request.Namespace != "" {
		namespace = request.Namespace
	}
	var pools apiv1alpha2.SandboxPoolList
	if err := s.K8sClient.List(ctx, &pools, client.InNamespace(namespace)); err != nil {
		return nil, grpcKubernetesError(err)
	}
	sort.Slice(pools.Items, func(i, j int) bool { return pools.Items[i].Name < pools.Items[j].Name })
	response := &fastpathv2.ListPoolsResponse{Items: make([]*fastpathv2.PoolInfo, 0, len(pools.Items))}
	for index := range pools.Items {
		response.Items = append(response.Items, poolInfo(&pools.Items[index]))
	}
	return response, nil
}

func poolInfo(pool *apiv1alpha2.SandboxPool) *fastpathv2.PoolInfo {
	limits, _ := pool.Spec.SandboxResources.LimitResources()
	resourceProfile := &fastpathv2.SandboxResourceProfileInfo{
		Limits: &fastpathv2.ComputeResourceProfile{Cpu: limits.CPU.String(), Memory: limits.Memory.String()},
		Pids:   pool.Spec.SandboxResources.PIDs,
	}
	switch pool.Spec.SandboxResources.ResourceMode() {
	case apiv1alpha2.SandboxResourceModeLegacySlot:
		resourceProfile.Mode = fastpathv2.SandboxResourceMode_SANDBOX_RESOURCE_MODE_LEGACY_SLOT
	case apiv1alpha2.SandboxResourceModeResourceAware:
		resourceProfile.Mode = fastpathv2.SandboxResourceMode_SANDBOX_RESOURCE_MODE_RESOURCE_AWARE
		requests, _ := pool.Spec.SandboxResources.RequestResources()
		resourceProfile.Requests = &fastpathv2.ComputeResourceProfile{
			Cpu: requests.CPU.String(), Memory: requests.Memory.String(),
		}
		resourceProfile.OvercommitRatio = &fastpathv2.ComputeResourceProfile{
			Cpu:    pool.Spec.SandboxResources.OvercommitRatio.CPU.String(),
			Memory: pool.Spec.SandboxResources.OvercommitRatio.Memory.String(),
		}
	default:
		resourceProfile.Mode = fastpathv2.SandboxResourceMode_SANDBOX_RESOURCE_MODE_UNSPECIFIED
	}
	info := &fastpathv2.PoolInfo{
		Namespace: pool.Namespace, Name: pool.Name, Runtime: string(pool.Spec.Runtime),
		SandboxCpu: limits.CPU.String(), SandboxMemory: limits.Memory.String(),
		SandboxPids: pool.Spec.SandboxResources.PIDs, MaxSandboxesPerPod: pool.Spec.MaxSandboxesPerPod,
		TotalFastlets: pool.Status.CurrentPods, ReadyFastlets: pool.Status.ReadyPods, IdleFastlets: pool.Status.IdleFastlets,
		RuntimeRevision: pool.Status.RuntimeRevision, InfraRevision: pool.Status.InfraRevision,
		FastletRevision: pool.Status.FastletRevision, PreparedFastlets: pool.Status.PreparedFastlets,
		SandboxResourceProfile: resourceProfile,
	}
	for _, component := range pool.Spec.InfraComponents {
		healthKind := "TCP"
		if component.Process.HealthCheck.HTTPGet != nil {
			healthKind = "HTTP"
		}
		info.Components = append(info.Components, &fastpathv2.ComponentCapability{
			Name: component.Name, Protocol: component.Endpoint.Protocol, Port: uint32(component.Endpoint.Port), HealthKind: healthKind,
		})
	}
	for _, image := range pool.Status.WarmImages {
		info.WarmImages = append(info.WarmImages, &fastpathv2.WarmImageInfo{
			Image: image.Image, DesiredFastlets: image.DesiredFastlets, CachedFastlets: image.CachedFastlets,
			PullingFastlets: image.PullingFastlets, FailedFastlets: image.FailedFastlets,
			ObservedGeneration: image.ObservedGeneration, LastError: image.LastError,
		})
	}
	return info
}

func (s *Server) GetSandboxDiagnostics(ctx context.Context, request *fastpathv2.SandboxDiagnosticsRequest) (*fastpathv2.SandboxDiagnosticsResponse, error) {
	if request == nil || request.SandboxName == "" || request.Limit < 0 || request.Limit > 128 {
		return nil, status.Error(codes.InvalidArgument, "sandbox_name is required and limit must be between 0 and 128")
	}
	namespace := request.Namespace
	if namespace == "" {
		namespace = s.defaultNamespace()
	}
	ctx = observability.WithIdentity(ctx, observability.Identity{
		Namespace:   namespace,
		SandboxName: request.SandboxName,
	})
	var sandbox apiv1alpha2.Sandbox
	if err := s.K8sClient.Get(ctx, client.ObjectKey{Name: request.SandboxName, Namespace: namespace}, &sandbox); err != nil {
		return nil, grpcKubernetesError(err)
	}
	ctx = observability.WithIdentity(ctx, observability.Identity{
		Namespace:   sandbox.Namespace,
		SandboxName: sandbox.Name,
		SandboxUID:  string(sandbox.UID),
	})
	response := &fastpathv2.SandboxDiagnosticsResponse{}
	envelope, annotationErr := assignment.AssignmentFromAnnotation(&sandbox)
	if annotationErr != nil {
		response.AssignmentState, response.FastletError = "invalid-annotation", annotationErr.Error()
		return response, nil //nolint:nilerr // diagnostics endpoint reports the error in the response instead of failing the call
	}
	if envelope == nil {
		response.Sandbox = s.sandboxInfoFromCRD(&sandbox)
		response.AssignmentState, response.FastletError = "unassigned", "Sandbox has no durable assignment"
		return response, nil
	}
	response.AssignmentState = "annotation-authoritative"
	if _, projectionErr := assignment.EffectiveAssignment(&sandbox); projectionErr != nil {
		response.AssignmentState, response.FastletError = "status-projection-conflict", projectionErr.Error()
	} else if sandbox.Status.Placement.FastletName == "" {
		response.AssignmentState = "status-projection-pending"
	} else {
		response.AssignmentState = "synchronized"
	}
	response.RuntimeInstanceId, response.AssignmentAttempt = envelope.RuntimeInstanceID, envelope.Attempt
	if s.Orchestrator == nil || s.Orchestrator.Registry == nil || s.DiagnosticsClient == nil {
		response.FastletError = appendDiagnosticError(response.FastletError, "Fastlet diagnostics client is not configured")
		return response, nil
	}
	fastlet, found := s.Orchestrator.Registry.GetFastletByID(placement.NewFastletID(sandbox.Namespace, envelope.FastletName))
	if !found || fastlet.PodUID != envelope.FastletPodUID {
		response.FastletError = appendDiagnosticError(response.FastletError, "assigned Fastlet is unavailable or replaced")
		return response, nil
	}
	fastletResponse, err := s.DiagnosticsClient.SandboxDiagnostics(ctx, fastlet.PodIP, &fastletapi.SandboxDiagnosticsRequest{
		Identity: internalIdentity(&sandbox, envelope), Limit: int(request.Limit),
	})
	if err != nil {
		response.FastletError = appendDiagnosticError(response.FastletError, err.Error())
		return response, nil
	}
	response.FastletReachable = true
	if fastletResponse.Sandbox != nil {
		response.Sandbox = s.sandboxInfoFromFastlet(&sandbox, fastletResponse.Sandbox)
	}
	for _, event := range fastletResponse.Events {
		response.Events = append(response.Events, &fastpathv2.SandboxDiagnosticEvent{
			TimestampUnixNano: event.Timestamp.UnixNano(), Level: event.Level, Source: event.Source, Phase: event.Phase, Message: event.Message,
		})
	}
	return response, nil
}

func (s *Server) inspectAssignedSandbox(ctx context.Context, sandbox *apiv1alpha2.Sandbox) (*fastpathv2.SandboxInfo, *assignment.AssignmentEnvelope, placement.FastletInfo, error) {
	envelope, err := assignment.EffectiveAssignment(sandbox)
	if err != nil || envelope == nil {
		return nil, nil, placement.FastletInfo{}, status.Error(codes.Unavailable, "Sandbox assignment is not ready")
	}
	if s.Orchestrator == nil || s.Orchestrator.Registry == nil || s.Orchestrator.FastletClient == nil {
		return nil, nil, placement.FastletInfo{}, status.Error(codes.FailedPrecondition, "Fastlet inspect client is not configured")
	}
	fastlet, found := s.Orchestrator.Registry.GetFastletByID(placement.NewFastletID(sandbox.Namespace, envelope.FastletName))
	if !found || fastlet.PodUID != envelope.FastletPodUID || fastlet.PodIP == "" {
		return nil, nil, placement.FastletInfo{}, status.Error(codes.Unavailable, "assigned Fastlet is unavailable")
	}
	response, err := s.Orchestrator.FastletClient.InspectSandbox(ctx, fastlet.PodIP, &fastletapi.InspectSandboxRequest{Identity: internalIdentity(sandbox, envelope)})
	if err != nil {
		return nil, nil, placement.FastletInfo{}, status.Errorf(codes.Unavailable, "inspect assigned Fastlet: %v", err)
	}
	if response == nil || response.Sandbox == nil {
		return nil, nil, placement.FastletInfo{}, status.Error(codes.Unavailable, "assigned Fastlet returned no Sandbox state")
	}
	return s.sandboxInfoFromFastlet(sandbox, response.Sandbox), envelope, fastlet, nil
}

func (s *Server) sandboxInfoFromFastlet(sandbox *apiv1alpha2.Sandbox, observed *fastletapi.SandboxStatus) *fastpathv2.SandboxInfo {
	info := sandboxInfoFromFastlet(sandbox, observed)
	populateSandboxInfoLifecycle(info, sandbox, s.retentionConfig())
	return info
}

func sandboxInfoFromFastlet(sandbox *apiv1alpha2.Sandbox, observed *fastletapi.SandboxStatus) *fastpathv2.SandboxInfo {
	info := &fastpathv2.SandboxInfo{
		Identity: protoIdentity(sandbox), AppliedGeneration: observed.AppliedGeneration,
		Runtime:     &fastpathv2.RuntimeInfo{State: protoRuntimeState(observed.Runtime.State)},
		DataPlane:   &fastpathv2.DataPlaneInfo{State: protoDataPlaneState(observed.DataPlane.State)},
		State:       protoSandboxState(sandbox.Spec.State),
		Resources:   protoSandboxResources(sandbox.Spec.Resources),
		Volumes:     protoSandboxVolumes(sandbox.Spec.Volumes),
		Annotations: protoCallerAnnotations(sandbox.Annotations),
	}
	if sandbox.Status.Runtime.CheckpointActive() {
		info.Checkpoint = protoCheckpoint(sandbox.Status.Runtime.Checkpoint)
	}
	for _, diagnostic := range observed.InfraComponents {
		state := fastpathv2.InfraComponentState_INFRA_COMPONENT_STATE_STARTING
		switch diagnostic.State {
		case "Ready":
			state = fastpathv2.InfraComponentState_INFRA_COMPONENT_STATE_READY
		case "Failed":
			state = fastpathv2.InfraComponentState_INFRA_COMPONENT_STATE_FAILED
		}
		info.InfraComponents = append(info.InfraComponents, &fastpathv2.InfraComponentInfo{Name: diagnostic.Component, State: state, Message: diagnostic.Message})
	}
	for _, binding := range observed.ActionBindings {
		state := fastpathv2.ActionState_ACTION_STATE_PENDING
		switch binding.State {
		case "Applying":
			state = fastpathv2.ActionState_ACTION_STATE_APPLYING
		case "Ready":
			state = fastpathv2.ActionState_ACTION_STATE_READY
		case "Failed":
			state = fastpathv2.ActionState_ACTION_STATE_FAILED
		}
		transition := int64(0)
		if !binding.LastTransitionTime.IsZero() {
			transition = binding.LastTransitionTime.Unix()
		}
		info.ActionBindings = append(info.ActionBindings, &fastpathv2.ActionBindingInfo{
			Handler: binding.Handler, State: state, LastTransitionUnixSeconds: transition, Message: binding.Message,
		})
	}
	info.Ready = liveOverallReady(info, sandbox)
	return info
}

func liveOverallReady(info *fastpathv2.SandboxInfo, sandbox *apiv1alpha2.Sandbox) bool {
	if info == nil || sandbox == nil || info.AppliedGeneration != sandbox.Generation || info.Runtime == nil || info.Runtime.State != fastpathv2.RuntimeState_RUNTIME_STATE_READY ||
		info.DataPlane == nil || info.DataPlane.State != fastpathv2.DataPlaneState_DATA_PLANE_STATE_READY {
		return false
	}
	if len(info.ActionBindings) != len(sandbox.Spec.ActionBindings) {
		return false
	}
	for _, component := range info.InfraComponents {
		if component.State != fastpathv2.InfraComponentState_INFRA_COMPONENT_STATE_READY {
			return false
		}
	}
	for index, binding := range info.ActionBindings {
		if binding.Handler != sandbox.Spec.ActionBindings[index].Handler || binding.State != fastpathv2.ActionState_ACTION_STATE_READY {
			return false
		}
	}
	return true
}

func protoRuntimeState(state fastletapi.RuntimeState) fastpathv2.RuntimeState {
	switch state {
	case fastletapi.RuntimeStatePending:
		return fastpathv2.RuntimeState_RUNTIME_STATE_PENDING
	case fastletapi.RuntimeStateCreating:
		return fastpathv2.RuntimeState_RUNTIME_STATE_CREATING
	case fastletapi.RuntimeStateReady:
		return fastpathv2.RuntimeState_RUNTIME_STATE_READY
	case fastletapi.RuntimeStateStopping:
		return fastpathv2.RuntimeState_RUNTIME_STATE_STOPPING
	case fastletapi.RuntimeStateStopped:
		return fastpathv2.RuntimeState_RUNTIME_STATE_STOPPED
	case fastletapi.RuntimeStateFailed:
		return fastpathv2.RuntimeState_RUNTIME_STATE_FAILED
	case fastletapi.RuntimeStateUnavailable:
		return fastpathv2.RuntimeState_RUNTIME_STATE_UNAVAILABLE
	default:
		return fastpathv2.RuntimeState_RUNTIME_STATE_UNKNOWN
	}
}

// protoCRDRuntimeState projects the durable CRD runtime state, including the
// pause-FSM states that never cross the Fastlet protocol.
func protoCRDRuntimeState(state apiv1alpha2.RuntimeState) fastpathv2.RuntimeState {
	switch state {
	case apiv1alpha2.RuntimePending:
		return fastpathv2.RuntimeState_RUNTIME_STATE_PENDING
	case apiv1alpha2.RuntimeCreating:
		return fastpathv2.RuntimeState_RUNTIME_STATE_CREATING
	case apiv1alpha2.RuntimeReady:
		return fastpathv2.RuntimeState_RUNTIME_STATE_READY
	case apiv1alpha2.RuntimePausing:
		return fastpathv2.RuntimeState_RUNTIME_STATE_PAUSING
	case apiv1alpha2.RuntimePublishing:
		return fastpathv2.RuntimeState_RUNTIME_STATE_PUBLISHING
	case apiv1alpha2.RuntimePaused:
		return fastpathv2.RuntimeState_RUNTIME_STATE_PAUSED
	case apiv1alpha2.RuntimeResuming:
		return fastpathv2.RuntimeState_RUNTIME_STATE_RESUMING
	case apiv1alpha2.RuntimeStopping:
		return fastpathv2.RuntimeState_RUNTIME_STATE_STOPPING
	case apiv1alpha2.RuntimeStopped:
		return fastpathv2.RuntimeState_RUNTIME_STATE_STOPPED
	case apiv1alpha2.RuntimeFailed:
		return fastpathv2.RuntimeState_RUNTIME_STATE_FAILED
	case apiv1alpha2.RuntimeUnavailable:
		return fastpathv2.RuntimeState_RUNTIME_STATE_UNAVAILABLE
	default:
		return fastpathv2.RuntimeState_RUNTIME_STATE_UNKNOWN
	}
}

func protoSandboxState(state apiv1alpha2.SandboxState) fastpathv2.SandboxState {
	switch state {
	case apiv1alpha2.SandboxStatePaused:
		return fastpathv2.SandboxState_SANDBOX_STATE_PAUSED
	default:
		// The CRD defaults to Running; an omitted field is a running intent.
		return fastpathv2.SandboxState_SANDBOX_STATE_RUNNING
	}
}

func protoCheckpointPublishState(state apiv1alpha2.CheckpointPublishState) fastpathv2.CheckpointPublishState {
	if apiv1alpha2.NormalizeCheckpointPublishState(state) == apiv1alpha2.CheckpointPublishStatePublishing {
		return fastpathv2.CheckpointPublishState_CHECKPOINT_PUBLISH_STATE_PUBLISHING
	}
	return fastpathv2.CheckpointPublishState_CHECKPOINT_PUBLISH_STATE_PUBLISHED
}

func protoCheckpoint(checkpoint *apiv1alpha2.CheckpointStatus) *fastpathv2.CheckpointInfo {
	if checkpoint == nil {
		return nil
	}
	info := &fastpathv2.CheckpointInfo{
		CheckpointId:   checkpoint.CheckpointID,
		ManifestRef:    checkpoint.ManifestRef,
		ArtifactDigest: checkpoint.ArtifactDigest,
		SizeBytes:      checkpoint.SizeBytes,
		FastletName:    checkpoint.FastletName,
		PublishState:   protoCheckpointPublishState(checkpoint.PublishState),
	}
	if checkpoint.PausedAt != nil {
		info.PausedUnixSeconds = checkpoint.PausedAt.Unix()
	}
	return info
}

func (s *Server) sandboxInfoFromCRD(sandbox *apiv1alpha2.Sandbox) *fastpathv2.SandboxInfo {
	info := sandboxInfoFromCRD(sandbox)
	populateSandboxInfoLifecycle(info, sandbox, s.retentionConfig())
	return info
}

// sandboxInfoFromCRD projects the durable CRD state. It is the observation
// surface of a paused Sandbox (no live Fastlet to inspect) and the immediate
// response of PauseSandbox/ResumeSandbox.
func sandboxInfoFromCRD(sandbox *apiv1alpha2.Sandbox) *fastpathv2.SandboxInfo {
	if sandbox == nil {
		return nil
	}
	info := &fastpathv2.SandboxInfo{
		Identity:          protoIdentity(sandbox),
		AppliedGeneration: sandbox.Status.ObservedGeneration,
		Runtime:           &fastpathv2.RuntimeInfo{State: protoCRDRuntimeState(sandbox.Status.Runtime.State)},
		DataPlane:         &fastpathv2.DataPlaneInfo{State: protoCRDDataPlaneState(sandbox.Status.DataPlane.State)},
		State:             protoSandboxState(sandbox.Spec.State),
		Resources:         protoSandboxResources(sandbox.Spec.Resources),
		Volumes:           protoSandboxVolumes(sandbox.Spec.Volumes),
		Annotations:       protoCallerAnnotations(sandbox.Annotations),
	}
	if sandbox.Status.Runtime.CheckpointActive() {
		info.Checkpoint = protoCheckpoint(sandbox.Status.Runtime.Checkpoint)
	}
	for _, component := range sandbox.Status.InfraComponents {
		state := fastpathv2.InfraComponentState_INFRA_COMPONENT_STATE_STARTING
		switch component.State {
		case apiv1alpha2.InfraComponentReady:
			state = fastpathv2.InfraComponentState_INFRA_COMPONENT_STATE_READY
		case apiv1alpha2.InfraComponentFailed:
			state = fastpathv2.InfraComponentState_INFRA_COMPONENT_STATE_FAILED
		}
		info.InfraComponents = append(info.InfraComponents, &fastpathv2.InfraComponentInfo{Name: component.Name, State: state, Message: component.Message})
	}
	for _, binding := range sandbox.Status.ActionBindings {
		state := fastpathv2.ActionState_ACTION_STATE_PENDING
		switch binding.State {
		case apiv1alpha2.ActionApplying:
			state = fastpathv2.ActionState_ACTION_STATE_APPLYING
		case apiv1alpha2.ActionReady:
			state = fastpathv2.ActionState_ACTION_STATE_READY
		case apiv1alpha2.ActionFailed:
			state = fastpathv2.ActionState_ACTION_STATE_FAILED
		}
		transition := int64(0)
		if binding.LastTransitionTime != nil {
			transition = binding.LastTransitionTime.Unix()
		}
		info.ActionBindings = append(info.ActionBindings, &fastpathv2.ActionBindingInfo{
			Handler: binding.Handler, State: state, LastTransitionUnixSeconds: transition, Message: binding.Message,
		})
	}
	info.Ready = apiMeta.IsStatusConditionTrue(sandbox.Status.Conditions, orchestration.ConditionReady)
	return info
}

func protoSandboxResources(resources *apiv1alpha2.SandboxResourceRequirements) *fastpathv2.SandboxResourceRequirements {
	if resources == nil {
		return nil
	}
	return &fastpathv2.SandboxResourceRequirements{Limits: &fastpathv2.ComputeResourceProfile{
		Cpu: resources.Limits.CPU.String(), Memory: resources.Limits.Memory.String(),
	}}
}

func protoCRDDataPlaneState(state apiv1alpha2.DataPlaneState) fastpathv2.DataPlaneState {
	switch state {
	case apiv1alpha2.DataPlanePending:
		return fastpathv2.DataPlaneState_DATA_PLANE_STATE_PENDING
	case apiv1alpha2.DataPlanePublishing:
		return fastpathv2.DataPlaneState_DATA_PLANE_STATE_PUBLISHING
	case apiv1alpha2.DataPlaneReady:
		return fastpathv2.DataPlaneState_DATA_PLANE_STATE_READY
	case apiv1alpha2.DataPlaneDraining:
		return fastpathv2.DataPlaneState_DATA_PLANE_STATE_DRAINING
	case apiv1alpha2.DataPlaneFailed:
		return fastpathv2.DataPlaneState_DATA_PLANE_STATE_FAILED
	case apiv1alpha2.DataPlaneUnavailable:
		return fastpathv2.DataPlaneState_DATA_PLANE_STATE_UNAVAILABLE
	default:
		return fastpathv2.DataPlaneState_DATA_PLANE_STATE_UNKNOWN
	}
}

func protoDataPlaneState(state fastletapi.DataPlaneState) fastpathv2.DataPlaneState {
	switch state {
	case fastletapi.DataPlaneStatePending:
		return fastpathv2.DataPlaneState_DATA_PLANE_STATE_PENDING
	case fastletapi.DataPlaneStatePublishing:
		return fastpathv2.DataPlaneState_DATA_PLANE_STATE_PUBLISHING
	case fastletapi.DataPlaneStateReady:
		return fastpathv2.DataPlaneState_DATA_PLANE_STATE_READY
	case fastletapi.DataPlaneStateDraining:
		return fastpathv2.DataPlaneState_DATA_PLANE_STATE_DRAINING
	case fastletapi.DataPlaneStateFailed:
		return fastpathv2.DataPlaneState_DATA_PLANE_STATE_FAILED
	case fastletapi.DataPlaneStateUnavailable:
		return fastpathv2.DataPlaneState_DATA_PLANE_STATE_UNAVAILABLE
	default:
		return fastpathv2.DataPlaneState_DATA_PLANE_STATE_UNKNOWN
	}
}

func (s *Server) sandboxFromReference(ctx context.Context, reference *fastpathv2.SandboxReference) (*apiv1alpha2.Sandbox, error) {
	return s.sandboxFromReferenceAtGeneration(ctx, reference, 0)
}

func (s *Server) sandboxFromReferenceAtGeneration(ctx context.Context, reference *fastpathv2.SandboxReference, expectedGeneration int64) (*apiv1alpha2.Sandbox, error) {
	if reference == nil {
		return nil, status.Error(codes.InvalidArgument, "sandbox reference is required")
	}
	if expectedGeneration < 0 {
		return nil, status.Error(codes.InvalidArgument, "expected_generation cannot be negative")
	}
	if reference.NamespacedName == nil || reference.NamespacedName.Name == "" {
		return nil, status.Error(codes.InvalidArgument, "namespaced_name.name is required")
	}
	namespace := reference.NamespacedName.Namespace
	if namespace == "" {
		namespace = s.defaultNamespace()
	}
	sandbox, err := s.findSandboxByName(ctx, client.ObjectKey{Namespace: namespace, Name: reference.NamespacedName.Name}, expectedGeneration)
	if err != nil {
		return nil, err
	}
	if err := checkReferenceUID(sandbox, reference.ExpectedUid); err != nil {
		return nil, err
	}
	return sandbox, nil
}

func (s *Server) findSandboxByName(ctx context.Context, key client.ObjectKey, expectedGeneration int64) (*apiv1alpha2.Sandbox, error) {
	if s.RouteCache != nil {
		var cached apiv1alpha2.Sandbox
		err := s.RouteCache.Get(ctx, key, &cached)
		if err == nil && cached.Generation >= expectedGeneration {
			return &cached, nil
		}
		if err != nil && !apierrors.IsNotFound(err) {
			return nil, grpcKubernetesError(err)
		}
	}
	var sandbox apiv1alpha2.Sandbox
	if err := s.K8sClient.Get(ctx, key, &sandbox); err != nil {
		return nil, grpcKubernetesError(err)
	}
	return &sandbox, nil
}

func (s *Server) resolveEndpointTarget(ctx context.Context, sandbox *apiv1alpha2.Sandbox, target *fastpathv2.EndpointTarget) (uint32, string, string, error) {
	pool, err := s.getPool(ctx, sandbox.Namespace, sandbox.Spec.PoolRef)
	if err != nil {
		return 0, "", "", err
	}
	switch value := target.Target.(type) {
	case *fastpathv2.EndpointTarget_ComponentName:
		for _, component := range pool.Spec.InfraComponents {
			if component.Name == value.ComponentName {
				return uint32(component.Endpoint.Port), component.Name, component.Endpoint.Protocol, nil
			}
		}
		return 0, "", "", status.Errorf(codes.NotFound, "Infra Component %q is not declared", value.ComponentName)
	case *fastpathv2.EndpointTarget_Port:
		if value.Port == 0 || value.Port > 65535 {
			return 0, "", "", status.Error(codes.InvalidArgument, "port must be between 1 and 65535")
		}
		for _, component := range pool.Spec.InfraComponents {
			if uint32(component.Endpoint.Port) == value.Port {
				return 0, "", "", status.Errorf(codes.FailedPrecondition, "port %d belongs to Infra Component %s; resolve by name", value.Port, component.Name)
			}
		}
		return value.Port, "", "HTTP", nil
	default:
		return 0, "", "", status.Error(codes.InvalidArgument, "unknown endpoint target")
	}
}

func (s *Server) issueRouteCredential(ctx context.Context, sandbox *apiv1alpha2.Sandbox, targetPort uint32, componentName, protocol string) (string, routeauth.Claims, error) {
	if s.CredentialIssuer == nil {
		return "", routeauth.Claims{}, status.Error(codes.FailedPrecondition, "route credential issuer is not configured")
	}
	envelope, err := assignment.EffectiveAssignment(sandbox)
	if err != nil || envelope == nil {
		return "", routeauth.Claims{}, status.Error(codes.Unavailable, "Sandbox assignment is not ready")
	}
	claims := routeauth.Claims{
		Namespace: sandbox.Namespace, SandboxUID: string(sandbox.UID), TargetPort: targetPort,
		TargetKind: routeauth.TargetKindPort, Protocol: protocol, FastletPodUID: envelope.FastletPodUID,
		AssignmentAttempt: envelope.Attempt, RouteGeneration: envelope.RouteGeneration,
	}
	if componentName != "" {
		claims.TargetKind, claims.ComponentName = routeauth.TargetKindComponent, componentName
	}
	credential, claims, err := s.CredentialIssuer.Issue(claims)
	if err != nil {
		return "", routeauth.Claims{}, status.Errorf(codes.Internal, "issue route credential: %v", err)
	}
	return credential, claims, nil
}

func sandboxFromCreateRequest(request *fastpathv2.CreateSandboxRequest, bindings []apiv1alpha2.ActionBinding, resources *apiv1alpha2.SandboxResourceRequirements, volumes []apiv1alpha2.SandboxVolumeSpec, pausedRetention *apiv1alpha2.PausedRetentionPolicy, createSpecHash string) *apiv1alpha2.Sandbox {
	environment := make([]corev1.EnvVar, 0, len(request.Envs))
	for name, value := range request.Envs {
		environment = append(environment, corev1.EnvVar{Name: name, Value: value})
	}
	sort.Slice(environment, func(i, j int) bool { return environment[i].Name < environment[j].Name })
	labels := map[string]string{assignment.LabelCreatedBy: "fastpath"}
	for name, value := range request.Metadata {
		labels[metadataLabelKey(name)] = value
	}
	var expiresAt *metav1.Time
	if request.ExpiresAtUnixSeconds > 0 {
		value := metav1.NewTime(time.Unix(request.ExpiresAtUnixSeconds, 0).UTC())
		expiresAt = &value
	}
	recoveryTimeout := request.RecoveryTimeoutSeconds
	if recoveryTimeout == 0 {
		recoveryTimeout = 60
	}
	annotations := make(map[string]string, len(request.Annotations)+2)
	for name, value := range request.Annotations {
		if !isReservedAnnotationKey(name) {
			annotations[name] = value
		}
	}
	annotations[assignment.AnnotationRequestID] = request.RequestId
	annotations[assignment.AnnotationCreateSpecHash] = createSpecHash
	return &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name: request.RequestId, Namespace: request.Namespace, Labels: labels,
			Finalizers:  []string{assignment.CleanupFinalizer},
			Annotations: annotations,
		},
		Spec: apiv1alpha2.SandboxSpec{
			Image: request.Image, PoolRef: request.PoolRef, Command: request.Command, Args: request.Args,
			Envs: environment, WorkingDir: request.WorkingDir, ExpireTime: expiresAt,
			PausedRetention: pausedRetention,
			FailurePolicy:   toFailurePolicy(request.FailurePolicy), RecoveryTimeoutSeconds: recoveryTimeout,
			ActionBindings: bindings,
			Resources:      resources,
			Volumes:        volumes,
		},
	}
}

const (
	maxCallerAnnotations      = 32
	maxCallerAnnotationValue  = 4 << 10
	maxCallerAnnotationsTotal = 16 << 10
)

var reservedAnnotationDomains = [...]string{
	"sandbox.fast.io",
	"fast-sandbox.io",
	"kubernetes.io",
	"k8s.io",
}

func isReservedAnnotationKey(key string) bool {
	domain := key
	if prefix, _, hasSlash := strings.Cut(key, "/"); hasSlash {
		domain = prefix
	}
	for _, root := range reservedAnnotationDomains {
		if domain == root || strings.HasSuffix(domain, "."+root) {
			return true
		}
	}
	return false
}

func validateAnnotations(annotations map[string]string) error {
	if len(annotations) > maxCallerAnnotations {
		return fmt.Errorf("annotations count %d exceeds maximum %d", len(annotations), maxCallerAnnotations)
	}
	totalBytes := 0
	for key, value := range annotations {
		if problems := kvalidation.IsQualifiedName(key); len(problems) > 0 {
			return fmt.Errorf("annotation key %q is invalid: %s", key, problems[0])
		}
		if isReservedAnnotationKey(key) {
			return fmt.Errorf("annotation key %q uses a reserved system domain", key)
		}
		if !utf8.ValidString(value) {
			return fmt.Errorf("annotation value for %q must be valid UTF-8", key)
		}
		if len(value) > maxCallerAnnotationValue {
			return fmt.Errorf("annotation value for %q exceeds %d bytes", key, maxCallerAnnotationValue)
		}
		totalBytes += len(key) + len(value)
		if totalBytes > maxCallerAnnotationsTotal {
			return fmt.Errorf("annotations total size exceeds %d bytes", maxCallerAnnotationsTotal)
		}
	}
	return nil
}

func protoCallerAnnotations(annotations map[string]string) map[string]string {
	if len(annotations) == 0 {
		return nil
	}
	var out map[string]string
	for key, value := range annotations {
		if isReservedAnnotationKey(key) {
			continue
		}
		if out == nil {
			out = make(map[string]string)
		}
		out[key] = value
	}
	return out
}

func apiSandboxVolumes(volumes []*fastpathv2.SandboxVolume) ([]apiv1alpha2.SandboxVolumeSpec, error) {
	if len(volumes) == 0 {
		return nil, nil
	}
	result := make([]apiv1alpha2.SandboxVolumeSpec, 0, len(volumes))
	for index, volume := range volumes {
		if volume == nil {
			return nil, fmt.Errorf("volume %d must not be nil", index)
		}
		var cacheMode apiv1alpha2.VolumeCacheMode
		switch volume.CacheMode {
		case fastpathv2.VolumeCacheMode_VOLUME_CACHE_UNSPECIFIED, fastpathv2.VolumeCacheMode_VOLUME_CACHE_UNSAFE:
			cacheMode = apiv1alpha2.VolumeCacheModeUnsafe
		case fastpathv2.VolumeCacheMode_VOLUME_CACHE_WRITEBACK:
			cacheMode = apiv1alpha2.VolumeCacheModeWriteback
		default:
			return nil, fmt.Errorf("volume %q cache_mode %v is invalid", volume.Name, volume.CacheMode)
		}
		mounts := make([]apiv1alpha2.SandboxVolumeMountSpec, 0, len(volume.Mounts))
		for mountIndex, mount := range volume.Mounts {
			if mount == nil {
				return nil, fmt.Errorf("volume %q mount %d must not be nil", volume.Name, mountIndex)
			}
			mounts = append(mounts, apiv1alpha2.SandboxVolumeMountSpec{
				MountPath: mount.MountPath,
				SubPath:   mount.SubPath,
				ReadOnly:  mount.ReadOnly,
			})
		}
		result = append(result, apiv1alpha2.SandboxVolumeSpec{
			Name:                volume.Name,
			ClaimName:           volume.ClaimName,
			FSUUID:              volume.FsUuid,
			SizeBytes:           volume.SizeBytes,
			ReadOnly:            volume.ReadOnly,
			CreateIfNotExists:   volume.CreateIfNotExists,
			DeleteOnTermination: volume.DeleteOnTermination,
			CacheMode:           cacheMode,
			Mounts:              mounts,
		})
	}
	if err := (&apiv1alpha2.SandboxSpec{Volumes: result}).ValidateVolumes(); err != nil {
		return nil, err
	}
	return result, nil
}

func protoSandboxVolumes(volumes []apiv1alpha2.SandboxVolumeSpec) []*fastpathv2.SandboxVolume {
	if len(volumes) == 0 {
		return nil
	}
	result := make([]*fastpathv2.SandboxVolume, 0, len(volumes))
	for _, volume := range volumes {
		cacheMode := fastpathv2.VolumeCacheMode_VOLUME_CACHE_UNSAFE
		if volume.CacheMode == apiv1alpha2.VolumeCacheModeWriteback {
			cacheMode = fastpathv2.VolumeCacheMode_VOLUME_CACHE_WRITEBACK
		}
		mounts := make([]*fastpathv2.SandboxVolumeMount, 0, len(volume.Mounts))
		for _, mount := range volume.Mounts {
			mounts = append(mounts, &fastpathv2.SandboxVolumeMount{
				MountPath: mount.MountPath,
				SubPath:   mount.SubPath,
				ReadOnly:  mount.ReadOnly,
			})
		}
		result = append(result, &fastpathv2.SandboxVolume{
			Name:                volume.Name,
			ClaimName:           volume.ClaimName,
			FsUuid:              volume.FSUUID,
			SizeBytes:           volume.SizeBytes,
			ReadOnly:            volume.ReadOnly,
			CreateIfNotExists:   volume.CreateIfNotExists,
			DeleteOnTermination: volume.DeleteOnTermination,
			CacheMode:           cacheMode,
			Mounts:              mounts,
		})
	}
	return result
}

func apiActionBindings(bindings []*fastpathv2.ActionBinding) ([]apiv1alpha2.ActionBinding, error) {
	if len(bindings) > 16 {
		return nil, errors.New("at most 16 Action Bindings are allowed")
	}
	seen := make(map[string]struct{}, len(bindings))
	result := make([]apiv1alpha2.ActionBinding, 0, len(bindings))
	total := 0
	for _, binding := range bindings {
		if binding == nil || binding.Handler == "" {
			return nil, errors.New("Action Binding Handler is required")
		}
		if problems := kvalidation.IsDNS1123Label(binding.Handler); len(problems) > 0 {
			return nil, fmt.Errorf("action Binding Handler %q is invalid: %s", binding.Handler, problems[0])
		}
		if _, found := seen[binding.Handler]; found {
			return nil, fmt.Errorf("duplicate Action Binding Handler %q", binding.Handler)
		}
		seen[binding.Handler] = struct{}{}
		if len(binding.Input) > apiv1alpha2.MaxActionBindingInputBytes {
			return nil, fmt.Errorf("action Binding %s input exceeds %d bytes", binding.Handler, apiv1alpha2.MaxActionBindingInputBytes)
		}
		total += len(binding.Input)
		if total > apiv1alpha2.MaxSandboxActionBindingInputBytes {
			return nil, fmt.Errorf("action Binding inputs exceed %d bytes", apiv1alpha2.MaxSandboxActionBindingInputBytes)
		}
		result = append(result, apiv1alpha2.ActionBinding{Handler: binding.Handler, Input: binding.Input})
	}
	return result, nil
}

func (s *Server) initializeUnassignedExistingCreate(
	ctx context.Context,
	existing *apiv1alpha2.Sandbox,
	plan plannedCreate,
) (assignment.AssignmentEnvelope, bool, error) {
	requiredAffinity, hasRequired, affinityErr := orchestration.RequiredAffinity(existing)
	if affinityErr != nil {
		return assignment.AssignmentEnvelope{}, false, status.Errorf(codes.FailedPrecondition, "invalid placement affinity on existing Sandbox: %v", affinityErr)
	}
	candidates := plan.candidates
	desiredAssignment := plan.assignment
	persistRequired := !hasRequired && plan.affinity.Mode == placement.AffinityRequired
	if hasRequired && !matchesRequiredFastlet(candidates, desiredAssignment, requiredAffinity) {
		orchestrator, orchErr := s.orchestrator()
		if orchErr != nil {
			return assignment.AssignmentEnvelope{}, false, status.Error(codes.FailedPrecondition, orchErr.Error())
		}
		var selectErr error
		candidates, desiredAssignment, selectErr = s.selectFastletsForPool(
			ctx, orchestrator, existing.DeepCopy(), existing.Name, plan.parameters, requiredAffinity, "",
		)
		if selectErr != nil {
			return assignment.AssignmentEnvelope{}, false, selectErr
		}
	}
	if len(candidates) == 0 {
		return assignment.AssignmentEnvelope{}, false, nil
	}
	if sandboxExpirationPending(existing, time.Now(), s.retentionConfig()) {
		return assignment.AssignmentEnvelope{}, false, status.Errorf(codes.FailedPrecondition, "Sandbox %q has expired", existing.Name)
	}
	if existing.Status.Placement.FastletName != "" {
		// ClearAssignment removes the annotation before it advances the fences
		// in status, so they cannot be used yet.
		return assignment.AssignmentEnvelope{}, false, status.Error(codes.Unavailable, "Sandbox assignment is being released")
	}
	// The Sandbox may have run before, so its fences come from status and not
	// from the plan for a new Sandbox.
	desiredAssignment, err := orchestration.AssignmentForUnassigned(existing, candidates[0], desiredAssignment.RuntimeInstanceID)
	if err != nil {
		return assignment.AssignmentEnvelope{}, false, status.Errorf(codes.FailedPrecondition, "invalid Fastlet candidate: %v", err)
	}
	if persistRequired {
		updated, persistErr := s.persistPlacementAffinity(ctx, client.ObjectKeyFromObject(existing), assignment.PlacementAffinity{
			Mode:               assignment.PlacementAffinityModeRequired,
			FastletName:        plan.affinity.FastletName,
			FastletPodUID:      plan.affinity.PodUID,
			SourceSnapshotName: plan.sourceSnapshotName,
			SourceManifestRef:  existing.Spec.Image,
		})
		if persistErr != nil {
			return assignment.AssignmentEnvelope{}, false, grpcKubernetesError(persistErr)
		}
		*existing = *updated
	}
	initialized, _, initializeErr := assignment.InitializeAssignmentAnnotation(
		ctx, s.K8sClient, client.ObjectKeyFromObject(existing), desiredAssignment,
	)
	if initializeErr != nil {
		return assignment.AssignmentEnvelope{}, false, grpcKubernetesError(initializeErr)
	}
	*existing = *initialized
	envelope, err := assignment.AssignmentFromAnnotation(existing)
	if err != nil {
		return assignment.AssignmentEnvelope{}, false, status.Errorf(codes.Unavailable, "read initialized Sandbox assignment: %v", err)
	}
	if envelope == nil {
		return assignment.AssignmentEnvelope{}, false, nil
	}
	return *envelope, true, nil
}

func matchesRequiredFastlet(candidates []placement.FastletInfo, desired assignment.AssignmentEnvelope, required placement.FastletAffinity) bool {
	if len(candidates) == 0 || desired.FastletName != required.FastletName {
		return false
	}
	return required.PodUID == "" || desired.FastletPodUID == required.PodUID
}

func parseCreateOptions(request *fastpathv2.CreateSandboxRequest, now time.Time) ([]apiv1alpha2.ActionBinding, error) {
	if request.ExpiresAtUnixSeconds < 0 || request.ExpiresAtUnixSeconds > 0 && !time.Unix(request.ExpiresAtUnixSeconds, 0).After(now) {
		return nil, errors.New("expires_at_unix_seconds must be zero or in the future")
	}
	if request.RecoveryTimeoutSeconds < 0 || request.RecoveryTimeoutSeconds > 86400 {
		return nil, errors.New("recovery_timeout_seconds must be between 0 and 86400")
	}
	if request.FailurePolicy != fastpathv2.FailurePolicy_MANUAL && request.FailurePolicy != fastpathv2.FailurePolicy_AUTO_RECREATE {
		return nil, errors.New("failure_policy is invalid")
	}
	bindings, err := apiActionBindings(request.ActionBindings)
	if err != nil {
		return nil, err
	}
	if err := validateMetadata(request.Metadata); err != nil {
		return nil, err
	}
	return bindings, nil
}

func (s *Server) getPool(ctx context.Context, namespace, name string) (*apiv1alpha2.SandboxPool, error) {
	key := client.ObjectKey{Namespace: namespace, Name: name}
	if s.RouteCache != nil {
		var cached apiv1alpha2.SandboxPool
		if err := s.RouteCache.Get(ctx, key, &cached); err == nil {
			return &cached, nil
		} else if !apierrors.IsNotFound(err) {
			return nil, grpcKubernetesError(err)
		}
	}
	var pool apiv1alpha2.SandboxPool
	if err := s.K8sClient.Get(ctx, key, &pool); err != nil {
		return nil, grpcKubernetesError(err)
	}
	return &pool, nil
}

func validateMetadata(metadata map[string]string) error {
	for name, value := range metadata {
		if problems := kvalidation.IsDNS1123Label(name); len(problems) > 0 {
			return fmt.Errorf("metadata key %q must be a DNS label: %s", name, problems[0])
		}
		if problems := kvalidation.IsValidLabelValue(value); len(problems) > 0 {
			return fmt.Errorf("metadata value for %q is invalid: %s", name, problems[0])
		}
	}
	return nil
}

func checkExpectedGeneration(sandbox *apiv1alpha2.Sandbox, expected int64) error {
	if expected < 0 {
		return status.Error(codes.InvalidArgument, "expected_generation cannot be negative")
	}
	if expected > 0 && sandbox.Generation != expected {
		return status.Errorf(codes.Aborted, "Sandbox generation changed: expected %d, current %d", expected, sandbox.Generation)
	}
	return nil
}

func checkReferenceUID(sandbox *apiv1alpha2.Sandbox, expectedUID string) error {
	if expectedUID != "" && string(sandbox.UID) != expectedUID {
		return status.Errorf(codes.Aborted, "Sandbox UID changed: expected %s, current %s", expectedUID, sandbox.UID)
	}
	return nil
}

func checkGenerationFloor(sandbox *apiv1alpha2.Sandbox, expected int64) error {
	if expected < 0 {
		return status.Error(codes.InvalidArgument, "expected_generation cannot be negative")
	}
	if expected > 0 && sandbox.Generation < expected {
		return status.Errorf(codes.Aborted, "Sandbox generation has not reached the expected floor: expected at least %d, current %d", expected, sandbox.Generation)
	}
	return nil
}

func compatibleCandidates(candidates []placement.FastletInfo, revision string) []placement.FastletInfo {
	if revision == "" {
		return candidates
	}
	result := make([]placement.FastletInfo, 0, len(candidates))
	for _, candidate := range candidates {
		if candidate.FastletRevision == revision {
			result = append(result, candidate)
		}
	}
	return result
}

func componentReady(components []*fastpathv2.InfraComponentInfo, name string) bool {
	for _, component := range components {
		if component.Name == name {
			return component.State == fastpathv2.InfraComponentState_INFRA_COMPONENT_STATE_READY
		}
	}
	return false
}

func protoIdentity(sandbox *apiv1alpha2.Sandbox) *fastpathv2.SandboxIdentity {
	return &fastpathv2.SandboxIdentity{Uid: string(sandbox.UID), Name: sandbox.Name, Namespace: sandbox.Namespace}
}

func internalIdentity(sandbox *apiv1alpha2.Sandbox, envelope *assignment.AssignmentEnvelope) fastletapi.SandboxIdentity {
	return fastletapi.SandboxIdentity{
		SandboxUID: string(sandbox.UID), Namespace: sandbox.Namespace, Name: sandbox.Name,
		FastletPodUID: envelope.FastletPodUID, InstanceGeneration: envelope.InstanceGeneration,
		RuntimeInstanceID: envelope.RuntimeInstanceID, AssignmentAttempt: envelope.Attempt, RouteGeneration: envelope.RouteGeneration,
	}
}

func metadataLabelKey(name string) string { return metadataLabelPrefix + name }

func parseCreateCompletion(value fastpathv2.CreateCompletion) (createCompletion, error) {
	switch value {
	case fastpathv2.CreateCompletion_CREATE_COMPLETION_UNSPECIFIED, fastpathv2.CreateCompletion_CREATE_COMPLETION_READY:
		return createCompletion{api: fastpathv2.CreateCompletion_CREATE_COMPLETION_READY, fastlet: fastletapi.CreateCompletionReady}, nil
	case fastpathv2.CreateCompletion_CREATE_COMPLETION_RUNTIME_READY:
		return createCompletion{api: value, fastlet: fastletapi.CreateCompletionRuntimeReady}, nil
	default:
		return createCompletion{}, status.Errorf(codes.InvalidArgument, "completion %d is invalid", value)
	}
}

func toFailurePolicy(policy fastpathv2.FailurePolicy) apiv1alpha2.FailurePolicy {
	if policy == fastpathv2.FailurePolicy_AUTO_RECREATE {
		return apiv1alpha2.FailurePolicyAutoRecreate
	}
	return apiv1alpha2.FailurePolicyManual
}

func appendDiagnosticError(existing, next string) string {
	if existing == "" {
		return next
	}
	return existing + "; " + next
}

func grpcKubernetesError(err error) error {
	switch {
	case apierrors.IsNotFound(err):
		return status.Error(codes.NotFound, err.Error())
	case apierrors.IsAlreadyExists(err):
		return status.Error(codes.AlreadyExists, err.Error())
	case apierrors.IsConflict(err):
		return status.Error(codes.Aborted, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

func (s *Server) orchestrator() (*orchestration.Orchestrator, error) {
	if s.Orchestrator == nil {
		return nil, errors.New("Sandbox orchestrator is not configured")
	}
	return s.Orchestrator, nil
}

func (s *Server) defaultNamespace() string {
	if s.DefaultNamespace != "" {
		return s.DefaultNamespace
	}
	return "fast-sandbox"
}

func (s *Server) loadReplayCandidate(ctx context.Context, plan plannedCreate, selectionErr error) (*acceptedCreate, error) {
	accepted, found, existingErr := s.loadExistingCreateIntent(ctx, plan)
	if existingErr != nil {
		return nil, existingErr
	}
	if !found {
		if plan.sandbox.UID != "" {
			return nil, status.Error(codes.NotFound, "Sandbox was deleted during create replay")
		}
		return nil, selectionErr
	}
	if len(accepted.candidates) == 0 {
		if selectionErr == nil {
			return nil, status.Error(codes.Unavailable, "Sandbox assignment is not ready")
		}
		return nil, selectionErr
	}
	return accepted, nil
}
