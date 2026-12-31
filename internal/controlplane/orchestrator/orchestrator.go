package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	infracatalog "fast-sandbox/internal/catalog/infra"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/placement"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/pkg/util/idgen"
)

var (
	ErrNoCandidate                = errors.New("no eligible Fastlet for the Sandbox request")
	ErrInvalidActionDesiredState  = errors.New("Sandbox Action desired state is invalid")
	ErrAssignedFastletUnavailable = errors.New("assigned Fastlet is unavailable or was replaced")
	ErrUnknownFastletOutcome      = errors.New("Fastlet operation outcome is unknown")
	ErrLocalReservationConflict   = errors.New("FastPath local in-flight reservation conflicts with the durable assignment")
	ErrVolumesUnsupported         = errors.New("spec.volumes is not yet supported")
)

func validateSandboxVolumes(sandbox *apiv1alpha2.Sandbox) error {
	if sandbox == nil {
		return nil
	}
	if err := sandbox.Spec.ValidateVolumes(); err != nil {
		return err
	}
	if len(sandbox.Spec.Volumes) > 0 {
		return ErrVolumesUnsupported
	}
	return nil
}

const (
	ConditionReady       = apiv1alpha2.SandboxConditionReady
	ReasonFastletPodLost = "FastletPodLost"
	ReasonExpired        = "Expired"

	ReasonInvalidSandboxResources   = "InvalidSandboxResources"
	ReasonLimitExceedsFastletBudget = "LimitExceedsFastletBudget"
)

// SandboxResourceResolutionError is a caller-owned resource intent that
// cannot be admitted under an otherwise valid Pool policy. Callers may isolate
// this Sandbox without treating the Pool or controller as unhealthy.
type SandboxResourceResolutionError struct {
	Reason string
	Err    error
}

func (e *SandboxResourceResolutionError) Error() string {
	if e == nil || e.Err == nil {
		return "Sandbox resources are not admissible"
	}
	return e.Err.Error()
}

func (e *SandboxResourceResolutionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

type FastletClient interface {
	Heartbeat(context.Context, string, *fastletapi.HeartbeatRequest) (*fastletapi.HeartbeatResponse, error)
	CreateSandbox(context.Context, string, *fastletapi.CreateSandboxRequest) (*fastletapi.CreateSandboxResponse, error)
	InspectSandbox(context.Context, string, *fastletapi.InspectSandboxRequest) (*fastletapi.InspectSandboxResponse, error)
	DeleteSandbox(context.Context, string, *fastletapi.DeleteSandboxRequest) (*fastletapi.DeleteSandboxResponse, error)
	CreateSnapshot(context.Context, string, *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error)
	InspectSnapshot(context.Context, string, *fastletapi.InspectSnapshotRequest) (*fastletapi.InspectSnapshotResponse, error)
	DeleteSnapshot(context.Context, string, *fastletapi.DeleteSnapshotRequest) (*fastletapi.DeleteSnapshotResponse, error)
}

type Registry interface {
	ApplyHeartbeat(placement.FastletID, string, *fastletapi.HeartbeatResponse, time.Time) error
	TopK(placement.CandidateRequest, int) []placement.FastletInfo
	SelectCandidates(placement.CandidateRequest, int) ([]placement.FastletInfo, error)
	GetFastletByID(placement.FastletID) (placement.FastletInfo, bool)
	RecordFeedback(placement.FastletID, placement.LocalFeedback)
}

type localReservationRegistry interface {
	ReserveLocal(placement.FastletID, placement.ResourceDemand) bool
	ReleaseLocal(placement.FastletID, placement.ResourceDemand)
}

type Orchestrator struct {
	Client                        client.Client
	Registry                      Registry
	FastletClient                 FastletClient
	Catalog                       *runtimecatalog.Catalog
	TopK                          int
	Now                           func() time.Time
	DisableResourceAwarePlacement bool
	activeCreatesMu               sync.Mutex
	activeCreates                 map[types.NamespacedName]int
	activePausesMu                sync.Mutex
	activePauses                  map[types.NamespacedName]int
	activeResumesMu               sync.Mutex
	activeResumes                 map[types.NamespacedName]int
}

// RuntimeParameters are used only by the declarative Controller to validate a
// Pool against the watched Fastlet profile. Fastlet remains authoritative for
// the concrete CPU/memory/PID values it injects into the runtime request.
type RuntimeParameters struct {
	PoolUID               string
	RuntimeName           apiv1alpha2.RuntimeName
	RuntimeProfileHash    string
	ResourceProfileHash   string
	InfraRevision         string
	FastletRevision       string
	ResourceMode          apiv1alpha2.SandboxResourceMode
	ResourceDemand        placement.ResourceDemand
	ResolvedResources     *fastletapi.ResolvedSandboxResources
	SensitiveActionInputs map[string]string
}

// UseCompatibleFastlets scopes mixed placement to the owning Pool. The
// assignment retains the actual runtime and Infra profiles of its candidate.
func (o *Orchestrator) UseCompatibleFastlets(parameters *RuntimeParameters, pool *apiv1alpha2.SandboxPool) {
	if pool.UID == "" || o.EffectivePlacementMode(parameters.ResourceMode) != apiv1alpha2.SandboxResourceModeResourceAware {
		return
	}
	parameters.PoolUID = string(pool.UID)
	parameters.RuntimeName = pool.Spec.Runtime
	parameters.ResourceProfileHash = pool.Spec.SandboxResources.Hash()
	parameters.RuntimeProfileHash = ""
	parameters.InfraRevision = ""
	parameters.FastletRevision = ""
}

func (o *Orchestrator) ResolveRuntime(ctx context.Context, sandbox *apiv1alpha2.Sandbox) (RuntimeParameters, error) {
	if sandbox == nil {
		return RuntimeParameters{}, errors.New("Sandbox is required")
	}
	var pool apiv1alpha2.SandboxPool
	if err := o.Client.Get(ctx, types.NamespacedName{Namespace: sandbox.Namespace, Name: sandbox.Spec.PoolRef}, &pool); err != nil {
		return RuntimeParameters{}, fmt.Errorf("get SandboxPool %s: %w", sandbox.Spec.PoolRef, err)
	}
	if err := pool.Spec.ValidateRuntime(); err != nil {
		return RuntimeParameters{}, fmt.Errorf("resolve Pool runtime: %w", err)
	}
	if err := pool.Spec.ValidateActionHandlers(); err != nil {
		return RuntimeParameters{}, fmt.Errorf("resolve Pool Action Handlers: %w", err)
	}
	if err := sandbox.Spec.ValidateActionBindings(pool.Spec.ActionHandlers); err != nil {
		return RuntimeParameters{}, err
	}
	if err := validateSandboxVolumes(sandbox); err != nil {
		return RuntimeParameters{}, err
	}
	catalog := o.Catalog
	if catalog == nil {
		catalog = runtimecatalog.Builtin()
	}
	profile, err := catalog.Resolve(pool.Spec.Runtime)
	if err != nil {
		return RuntimeParameters{}, fmt.Errorf("resolve runtime profile: %w", err)
	}
	if err := pool.Spec.ValidateResourceContract(); err != nil {
		return RuntimeParameters{}, fmt.Errorf("resolve Sandbox resources: %w", err)
	}
	infraPlan, err := infracatalog.Compile(pool.Spec.InfraComponents, profile)
	if err != nil {
		return RuntimeParameters{}, fmt.Errorf("compile Infra Components: %w", err)
	}
	runtimeProfileHash := strings.TrimPrefix(pool.Status.RuntimeRevision, "sha256:")
	if runtimeProfileHash == "" {
		// The Pool controller normally publishes the resolved environment
		// revision before a Fastlet can register. Retain the definition hash as
		// a compatibility fallback for unit tests and pre-v1alpha2 objects.
		runtimeProfileHash = profile.ProfileHash
	}
	parameters := RuntimeParameters{
		RuntimeName: pool.Spec.Runtime, RuntimeProfileHash: runtimeProfileHash,
		ResourceProfileHash: pool.Spec.SandboxResources.Hash(),
		InfraRevision:       infraPlan.Revision,
		FastletRevision:     pool.Status.FastletRevision,
		ResourceMode:        pool.Spec.SandboxResources.ResourceMode(),
	}
	o.UseCompatibleFastlets(&parameters, &pool)
	resolved, demand, err := ResolveSandboxResources(&pool, sandbox)
	if err != nil {
		return RuntimeParameters{}, fmt.Errorf("resolve Sandbox resources: %w", err)
	}
	parameters.ResolvedResources, parameters.ResourceDemand = resolved, demand
	if err := validateResolvedResourceAnnotations(sandbox, parameters); err != nil {
		return RuntimeParameters{}, err
	}
	return parameters, nil
}

// ResolveSandboxResources compiles the caller limit and Pool policy into the
// one request/limit contract consumed by placement and Fastlet admission.
func ResolveSandboxResources(pool *apiv1alpha2.SandboxPool, sandbox *apiv1alpha2.Sandbox) (*fastletapi.ResolvedSandboxResources, placement.ResourceDemand, error) {
	if pool == nil || sandbox == nil {
		return nil, placement.ResourceDemand{}, errors.New("Pool and Sandbox are required")
	}
	if err := apiv1alpha2.ValidateSandboxResourceProfile(pool.Spec.SandboxResources); err != nil {
		return nil, placement.ResourceDemand{}, err
	}
	mode := pool.Spec.SandboxResources.ResourceMode()
	limits, err := pool.Spec.SandboxResources.ResolveLimits(sandbox.Spec.Resources)
	if err != nil {
		return nil, placement.ResourceDemand{}, &SandboxResourceResolutionError{Reason: ReasonInvalidSandboxResources, Err: err}
	}
	if mode != apiv1alpha2.SandboxResourceModeResourceAware {
		return nil, placement.ResourceDemand{}, nil
	}
	requests, err := pool.Spec.SandboxResources.DeriveRequests(limits)
	if err != nil {
		return nil, placement.ResourceDemand{}, &SandboxResourceResolutionError{Reason: ReasonInvalidSandboxResources, Err: err}
	}
	_, runtimeBudget, err := pool.Spec.SandboxResources.ResolveFastletCapacity(pool.Spec.MaxSandboxesPerPod)
	if err != nil {
		return nil, placement.ResourceDemand{}, err
	}
	if limits.CPU.Cmp(runtimeBudget.CPU) > 0 || limits.Memory.Cmp(runtimeBudget.Memory) > 0 {
		return nil, placement.ResourceDemand{}, &SandboxResourceResolutionError{
			Reason: ReasonLimitExceedsFastletBudget,
			Err:    fmt.Errorf("Sandbox limits %s/%s exceed Fastlet Sandbox runtime budget %s/%s", limits.CPU.String(), limits.Memory.String(), runtimeBudget.CPU.String(), runtimeBudget.Memory.String()),
		}
	}
	return &fastletapi.ResolvedSandboxResources{
		Requests: fastletapi.SandboxResourceVector{CPU: requests.CPU.String(), Memory: requests.Memory.String()},
		Limits:   fastletapi.SandboxRuntimeLimits{CPU: limits.CPU.String(), Memory: limits.Memory.String(), PIDs: pool.Spec.SandboxResources.PIDs},
	}, placement.ResourceDemand{CPU: requests.CPU, Memory: requests.Memory}, nil
}

func (o *Orchestrator) Candidates(ctx context.Context, sandbox *apiv1alpha2.Sandbox, stableKey string) ([]placement.FastletInfo, RuntimeParameters, error) {
	return o.CandidatesWithAffinity(ctx, sandbox, stableKey, placement.FastletAffinity{})
}

func (o *Orchestrator) CandidatesWithAffinity(ctx context.Context, sandbox *apiv1alpha2.Sandbox, stableKey string, affinity placement.FastletAffinity) ([]placement.FastletInfo, RuntimeParameters, error) {
	parameters, err := o.ResolveRuntime(ctx, sandbox)
	if err != nil {
		return nil, RuntimeParameters{}, err
	}
	candidates, err := o.selectCandidates(placement.CandidateRequest{
		Namespace: sandbox.Namespace, PoolName: sandbox.Spec.PoolRef, PoolUID: parameters.PoolUID,
		RuntimeName: parameters.RuntimeName, RuntimeProfileHash: parameters.RuntimeProfileHash,
		ResourceProfileHash: parameters.ResourceProfileHash, InfraRevision: parameters.InfraRevision,
		FastletRevision: parameters.FastletRevision,
		ResourceMode:    o.EffectivePlacementMode(parameters.ResourceMode), Demand: parameters.ResourceDemand,
		Image: sandbox.Spec.Image, StableKey: stableKey, RequiredCapability: requiredCreateCapability(sandbox),
		Affinity: affinity,
	})
	if err != nil {
		return nil, parameters, err
	}
	return candidates, parameters, nil
}

// FastPathCandidates is intentionally registry-only. Calling it cannot issue
// a Kubernetes API request, which keeps the first-create happy path at two IOs.
func (o *Orchestrator) FastPathCandidates(sandbox *apiv1alpha2.Sandbox, stableKey string) ([]placement.FastletInfo, error) {
	return o.FastPathCandidatesMatching(sandbox, stableKey, RuntimeParameters{}, nil)
}

// FastPathCandidatesMatching filters before Top-K without additional Kubernetes IO.
// Exclusions are scoped to this create and do not change Registry admission.
func (o *Orchestrator) FastPathCandidatesMatching(sandbox *apiv1alpha2.Sandbox, stableKey string, parameters RuntimeParameters, excluded map[placement.FastletID]struct{}) ([]placement.FastletInfo, error) {
	return o.FastPathCandidatesWithAffinity(sandbox, stableKey, parameters, excluded, placement.FastletAffinity{})
}

// FastPathCandidatesWithAffinity applies native Required/Preferred Fastlet
// affinity in the placement registry without issuing Kubernetes API calls.
func (o *Orchestrator) FastPathCandidatesWithAffinity(sandbox *apiv1alpha2.Sandbox, stableKey string, parameters RuntimeParameters, excluded map[placement.FastletID]struct{}, affinity placement.FastletAffinity) ([]placement.FastletInfo, error) {
	if sandbox == nil {
		return nil, errors.New("Sandbox is required")
	}
	return o.selectCandidates(placement.CandidateRequest{
		Namespace: sandbox.Namespace, PoolName: sandbox.Spec.PoolRef, PoolUID: parameters.PoolUID,
		Image: sandbox.Spec.Image, StableKey: stableKey, RequiredCapability: requiredCreateCapability(sandbox),
		RuntimeName: parameters.RuntimeName, RuntimeProfileHash: parameters.RuntimeProfileHash,
		ResourceProfileHash: parameters.ResourceProfileHash, InfraRevision: parameters.InfraRevision,
		FastletRevision: parameters.FastletRevision, ExcludedFastlets: excluded,
		ResourceMode: o.EffectivePlacementMode(parameters.ResourceMode), Demand: parameters.ResourceDemand,
		Affinity: affinity,
	})
}

// EffectivePlacementMode includes the controller-wide placement switch.
func (o *Orchestrator) EffectivePlacementMode(mode apiv1alpha2.SandboxResourceMode) apiv1alpha2.SandboxResourceMode {
	if o.DisableResourceAwarePlacement && mode == apiv1alpha2.SandboxResourceModeResourceAware {
		return apiv1alpha2.SandboxResourceModeLegacySlot
	}
	return mode
}

// RequiredAffinity returns the durable hard-affinity constraint bound to a
// Sandbox, if any. A resuming Publishing checkpoint pins its producing Fastlet;
// an initial create carrying AnnotationPlacementAffinity pins its snapshot
// Fastlet. A Published checkpoint resume deliberately ignores any initial
// create annotation so it can fail over to remote artifacts.
func RequiredAffinity(sandbox *apiv1alpha2.Sandbox) (placement.FastletAffinity, bool, error) {
	if sandbox == nil {
		return placement.FastletAffinity{}, false, nil
	}
	if checkpoint := ResumeCheckpoint(sandbox); checkpoint != nil {
		if apiv1alpha2.NormalizeCheckpointPublishState(checkpoint.PublishState) == apiv1alpha2.CheckpointPublishStatePublishing {
			return placement.FastletAffinity{
				Mode:        placement.AffinityRequired,
				FastletName: checkpoint.FastletName,
				PodUID:      string(checkpoint.FastletPodUID),
			}, true, nil
		}
		return placement.FastletAffinity{}, false, nil
	}
	pinned, err := assignment.PlacementAffinityFromAnnotation(sandbox)
	if err != nil {
		return placement.FastletAffinity{}, false, err
	}
	if pinned != nil && pinned.Mode == assignment.PlacementAffinityModeRequired {
		return placement.FastletAffinity{
			Mode:        placement.AffinityRequired,
			FastletName: pinned.FastletName,
			PodUID:      pinned.FastletPodUID,
		}, true, nil
	}
	return placement.FastletAffinity{}, false, nil
}

func requiredCreateCapability(sandbox *apiv1alpha2.Sandbox) string {
	if sandbox.Annotations[assignment.AnnotationRootfsBootDigest] != "" && ResumeCheckpoint(sandbox) == nil {
		return fastletapi.CapabilityRootfsBootCreate
	}
	return ""
}

func (o *Orchestrator) selectCandidates(request placement.CandidateRequest) ([]placement.FastletInfo, error) {
	if o.Registry == nil {
		if request.Affinity.Mode == placement.AffinityRequired {
			placement.RecordPlacementAffinity(placement.AffinityRequired, string(placement.AffinityFastletGone))
			return nil, &placement.AffinityRejectionError{
				Reason:      placement.AffinityFastletGone,
				FastletName: request.Affinity.FastletName,
				PodUID:      request.Affinity.PodUID,
				Message:     "placement registry is not configured",
			}
		}
		return nil, ErrNoCandidate
	}
	if request.Now.IsZero() {
		request.Now = o.now()
	}
	if request.Affinity.Mode == placement.AffinityRequired {
		// Promised LocalOnly creates/resumes for in-flight Publishing artifacts
		// may still land on a draining producing Fastlet while capacity remains.
		request.AllowDraining = true
	}
	k := o.TopK
	if k <= 0 {
		k = 3
	}
	candidates, err := o.Registry.SelectCandidates(request, k)
	if err != nil {
		return nil, err
	}
	if len(candidates) == 0 {
		return nil, ErrNoCandidate
	}
	return candidates, nil
}

func AssignmentForCandidate(candidate placement.FastletInfo, attempt, instanceGeneration, routeGeneration int64, runtimeInstanceID string) (assignment.AssignmentEnvelope, error) {
	envelope := assignment.AssignmentEnvelope{
		Version:     assignment.AssignmentEnvelopeVersion,
		FastletName: candidate.PodName, FastletPodUID: candidate.PodUID, NodeName: candidate.NodeName,
		Attempt: attempt, InstanceGeneration: instanceGeneration, RouteGeneration: routeGeneration,
		RuntimeInstanceID:  runtimeInstanceID,
		RuntimeProfileHash: candidate.RuntimeProfileHash, ResourceProfileHash: candidate.ResourceProfileHash,
		InfraRevision: candidate.InfraRevision,
	}
	if err := envelope.Validate(); err != nil {
		return assignment.AssignmentEnvelope{}, err
	}
	if candidate.PodIP == "" || candidate.InfraRevision == "" {
		return assignment.AssignmentEnvelope{}, errors.New("candidate endpoint and Infra revision are required")
	}
	return envelope, nil
}

// AssignDeclarative preserves the standalone Controller deployment mode. It
// first honors any FastPath-written annotation, then performs Pool validation
// and registry selection only when no durable assignment exists.
func (o *Orchestrator) AssignDeclarative(ctx context.Context, sandbox *apiv1alpha2.Sandbox, stableKey string) (*apiv1alpha2.Sandbox, bool, error) {
	return o.AssignDeclarativeWithAffinity(ctx, sandbox, stableKey, placement.FastletAffinity{})
}

// AssignDeclarativeWithAffinity assigns an unassigned Sandbox using native
// placement affinity (Required or Preferred) before Top-K truncation. When no
// explicit affinity is passed, any durable hard affinity recorded on the
// Sandbox (Publishing checkpoint or AnnotationPlacementAffinity) is enforced.
func (o *Orchestrator) AssignDeclarativeWithAffinity(ctx context.Context, sandbox *apiv1alpha2.Sandbox, stableKey string, affinity placement.FastletAffinity) (*apiv1alpha2.Sandbox, bool, error) {
	if sandbox == nil || sandbox.UID == "" {
		return nil, false, errors.New("persisted Sandbox UID is required")
	}
	// Reconciles read from the informer cache, which may still contain the
	// released assignment's fences after ClearAssignment writes to the API.
	// Use the durable object before selecting a new runtime identity.
	var current apiv1alpha2.Sandbox
	if err := o.Client.Get(ctx, client.ObjectKeyFromObject(sandbox), &current); err != nil {
		return nil, false, err
	}
	if current.UID != sandbox.UID {
		return nil, false, assignment.ErrAssignmentAnnotationChanged
	}
	sandbox = &current
	// Only validate the spec here: an existing assignment may be a volume
	// Sandbox that FastPath admitted, and a new placement is still refused by
	// ResolveRuntime during candidate selection.
	if err := sandbox.Spec.ValidateVolumes(); err != nil {
		return nil, false, err
	}
	envelope, err := assignment.AssignmentFromAnnotation(sandbox)
	if err != nil {
		return nil, false, err
	}
	if envelope != nil {
		projected, err := assignment.ProjectAssignmentToStatus(ctx, o.Client, client.ObjectKeyFromObject(sandbox))
		return projected, false, err
	}

	if affinity.Mode == placement.AffinityNone {
		required, hasRequired, err := RequiredAffinity(sandbox)
		if err != nil {
			return nil, false, err
		}
		if hasRequired {
			affinity = required
		}
	}
	candidates, parameters, err := o.CandidatesWithAffinity(ctx, sandbox, stableKey, affinity)
	if err != nil {
		return nil, false, err
	}
	runtimeInstanceID, err := idgen.GenerateRequestID()
	if err != nil {
		return nil, false, fmt.Errorf("generate runtime instance ID: %w", err)
	}
	attempt := sandbox.Status.Placement.Attempt + 1
	generation := max(sandbox.Status.Runtime.Generation, apiv1alpha2.InitialInstanceGeneration)
	routeGeneration := max(sandbox.Status.DataPlane.RouteGeneration, int64(1))
	desired, err := AssignmentForCandidate(candidates[0], attempt, generation, routeGeneration, runtimeInstanceID)
	if err != nil {
		return nil, false, err
	}
	_, won, err := assignment.InitializeAssignmentAnnotationWithMetadata(
		ctx, o.Client, client.ObjectKeyFromObject(sandbox), desired,
		assignment.ResolvedResourceAnnotations(parameters.ResourceProfileHash, parameters.ResolvedResources),
	)
	if err != nil {
		return nil, false, err
	}
	projected, err := assignment.ProjectAssignmentToStatus(ctx, o.Client, client.ObjectKeyFromObject(sandbox))
	return projected, won, err
}

func validateResolvedResourceAnnotations(sandbox *apiv1alpha2.Sandbox, parameters RuntimeParameters) error {
	return assignment.ValidateResolvedResourceAnnotations(sandbox, parameters.ResourceProfileHash, parameters.ResolvedResources)
}

// ReassignDeclarativeAfterRejection atomically moves a durable assignment to
// a different eligible Fastlet. Sandboxes bound by hard placement affinity
// never drift away from their pinned Fastlet; if a durable assignment somehow
// points elsewhere before any runtime runs, it may only CAS back to the single
// required target. When no alternative exists it deliberately preserves the
// current annotation, so CRD-first never exposes an unassigned window between
// rejection and a later Pool scale-up or heartbeat refresh.
func (o *Orchestrator) ReassignDeclarativeAfterRejection(ctx context.Context, sandbox *apiv1alpha2.Sandbox, stableKey string) (*apiv1alpha2.Sandbox, bool, error) {
	if sandbox == nil || sandbox.UID == "" {
		return nil, false, errors.New("persisted Sandbox UID is required")
	}
	required, hasRequiredAffinity, err := RequiredAffinity(sandbox)
	if err != nil {
		return nil, false, err
	}
	current, err := assignment.AssignmentFromAnnotation(sandbox)
	if err != nil {
		return nil, false, err
	}
	if current == nil {
		return sandbox.DeepCopy(), false, nil
	}
	var affinity placement.FastletAffinity
	if hasRequiredAffinity {
		if current.FastletName == required.FastletName && current.FastletPodUID == required.PodUID {
			return sandbox.DeepCopy(), false, nil
		}
		affinity = required
	}
	candidates, _, err := o.CandidatesWithAffinity(ctx, sandbox, stableKey, affinity)
	if errors.Is(err, ErrNoCandidate) {
		return sandbox.DeepCopy(), false, nil
	}
	if err != nil {
		return nil, false, err
	}
	for _, candidate := range candidates {
		if candidate.PodName == current.FastletName && candidate.PodUID == current.FastletPodUID {
			continue
		}
		runtimeInstanceID, err := idgen.GenerateRequestID()
		if err != nil {
			return nil, false, fmt.Errorf("generate runtime instance ID: %w", err)
		}
		next, err := AssignmentForCandidate(candidate, current.Attempt+1, current.InstanceGeneration, current.RouteGeneration+1, runtimeInstanceID)
		if err != nil {
			return nil, false, err
		}
		updated, err := assignment.CASAssignmentAnnotation(ctx, o.Client, client.ObjectKeyFromObject(sandbox), *current, next)
		if err != nil {
			return nil, false, err
		}
		// A major identity transition: the sandbox moves to a different
		// fastlet with attempt+1 / routeGeneration+1. Always traceable.
		klog.FromContext(ctx).Info("reassigned sandbox to a different Fastlet after runtime rejection",
			"sandbox", sandbox.Name, "fromFastlet", current.FastletName, "toFastlet", candidate.PodName,
			"attempt", next.Attempt, "routeGeneration", next.RouteGeneration)
		return updated, true, nil
	}
	return sandbox.DeepCopy(), false, nil
}

// CreateRuntime performs exactly one Fastlet call. It never reads a Pool and
// never writes Kubernetes status, so FastPath can use it as IO 2.
func (o *Orchestrator) CreateRuntime(ctx context.Context, sandbox *apiv1alpha2.Sandbox) (*fastletapi.CreateSandboxResponse, error) {
	fastlet, envelope, identity, err := o.assignedTarget(sandbox)
	if err != nil {
		return nil, err
	}
	parameters, err := o.ResolveRuntime(ctx, sandbox)
	if err != nil {
		return nil, err
	}
	return o.createRuntimeOnTarget(ctx, sandbox, fastlet, envelope, identity, "", parameters, true)
}

// CreateRuntimeOnCandidate is used immediately after FastPath wins an
// annotation Create/CAS. The annotation is revalidated, while a concurrently
// stale status projection is deliberately ignored.
func (o *Orchestrator) CreateRuntimeOnCandidate(ctx context.Context, sandbox *apiv1alpha2.Sandbox, fastlet placement.FastletInfo, envelope assignment.AssignmentEnvelope) (*fastletapi.CreateSandboxResponse, error) {
	parameters, err := o.ResolveRuntime(ctx, sandbox)
	if err != nil {
		return nil, err
	}
	return o.CreateRuntimeOnCandidateWithCompletion(ctx, sandbox, fastlet, envelope, "", parameters)
}

func (o *Orchestrator) CreateRuntimeOnCandidateWithCompletion(ctx context.Context, sandbox *apiv1alpha2.Sandbox, fastlet placement.FastletInfo, envelope assignment.AssignmentEnvelope, completion fastletapi.CreateCompletion, parameters RuntimeParameters) (*fastletapi.CreateSandboxResponse, error) {
	current, err := assignment.AssignmentFromAnnotation(sandbox)
	if err != nil {
		return nil, err
	}
	if current == nil || *current != envelope {
		return nil, assignment.ErrAssignmentAnnotationChanged
	}
	if fastlet.PodName != envelope.FastletName || fastlet.PodUID != envelope.FastletPodUID || fastlet.PodIP == "" ||
		fastlet.RuntimeProfileHash != envelope.RuntimeProfileHash || fastlet.ResourceProfileHash != envelope.ResourceProfileHash ||
		fastlet.InfraRevision != envelope.InfraRevision {
		return nil, ErrAssignedFastletUnavailable
	}
	identity := fastletapi.SandboxIdentity{
		SandboxUID: string(sandbox.UID), Namespace: sandbox.Namespace, Name: sandbox.Name,
		InstanceGeneration: envelope.InstanceGeneration, RuntimeInstanceID: envelope.RuntimeInstanceID,
		AssignmentAttempt: envelope.Attempt, RouteGeneration: envelope.RouteGeneration, FastletPodUID: envelope.FastletPodUID,
	}
	return o.createRuntimeOnTarget(ctx, sandbox, fastlet, envelope, identity, completion, parameters, false)
}

func (o *Orchestrator) createRuntimeOnTarget(ctx context.Context, sandbox *apiv1alpha2.Sandbox, fastlet placement.FastletInfo, envelope assignment.AssignmentEnvelope, identity fastletapi.SandboxIdentity, completion fastletapi.CreateCompletion, parameters RuntimeParameters, declarative bool) (*fastletapi.CreateSandboxResponse, error) {
	requiredAffinity, hasRequiredAffinity, err := RequiredAffinity(sandbox)
	if err != nil {
		return nil, err
	}
	if hasRequiredAffinity && (envelope.FastletName != requiredAffinity.FastletName || envelope.FastletPodUID != requiredAffinity.PodUID) {
		placement.RecordPlacementAffinity(placement.AffinityRequired, string(placement.AffinityFastletGone))
		return nil, &placement.AffinityRejectionError{
			Reason:      placement.AffinityFastletGone,
			FastletName: requiredAffinity.FastletName,
			PodUID:      requiredAffinity.PodUID,
			Message:     fmt.Sprintf("assigned Fastlet %s/%s does not match required affinity %s/%s", envelope.FastletName, envelope.FastletPodUID, requiredAffinity.FastletName, requiredAffinity.PodUID),
		}
	}
	if err := o.checkCreateCapability(sandbox, fastlet, envelope); err != nil {
		return nil, err
	}
	if declarative {
		if err := validateSandboxVolumes(sandbox); err != nil {
			return nil, err
		}
	} else if sandbox != nil {
		if err := sandbox.Spec.ValidateVolumes(); err != nil {
			return nil, err
		}
	}
	releaseLocal, err := o.reserveLocalForCreate(sandbox, fastlet, identity, parameters.ResourceDemand, declarative, requiredAffinity, hasRequiredAffinity)
	if err != nil {
		return nil, err
	}
	defer releaseLocal()
	bindings, err := compileActionBindings(sandbox.Spec.ActionBindings)
	if err != nil {
		return nil, err
	}
	attachSensitiveActionInputs(bindings, parameters.SensitiveActionInputs)
	spec := fastletapi.SandboxDesiredSpec{
		Image:              sandbox.Spec.Image,
		RuntimeProfileHash: envelope.RuntimeProfileHash, ResourceProfileHash: envelope.ResourceProfileHash,
		InfraRevision: envelope.InfraRevision,
		Command:       sandbox.Spec.Command, Args: sandbox.Spec.Args, Env: envMap(sandbox.Spec.Envs), WorkingDir: sandbox.Spec.WorkingDir,
		Volumes:   fastletSandboxVolumes(sandbox.Spec.Volumes),
		LocalOnly: hasRequiredAffinity,
	}
	// A Sandbox resuming from a pause checkpoint restores its memory lineage
	// instead of booting the image from scratch: the checkpoint reference
	// rides in the create so Fastlet delivers the artifact set and the driver
	// loads vmstate/memory from it (cross-host included).
	if checkpoint := ResumeCheckpoint(sandbox); checkpoint != nil {
		spec.Restore = &fastletapi.RestoreSpec{
			ManifestRef:    checkpoint.ManifestRef,
			ArtifactDigest: checkpoint.ArtifactDigest,
		}
	}
	if spec.Restore == nil {
		spec.RootfsBootDigest = sandbox.Annotations[assignment.AnnotationRootfsBootDigest]
	}
	request := &fastletapi.CreateSandboxRequest{
		RequestID: sandbox.Annotations[assignment.AnnotationRequestID], Identity: identity,
		SpecGeneration: sandbox.Generation, ActionBindings: bindings, Completion: completion,
		Sandbox:   spec,
		Resources: parameters.ResolvedResources,
	}
	response, createErr := o.FastletClient.CreateSandbox(ctx, fastlet.PodIP, request)
	// A Created observation may be runtime-Creating: the Fastlet parks cold
	// Sandboxes (asynchronous image delivery) and returns immediately. The
	// Controller observes the Sandbox until it converges, so this is an
	// accepted create, not a failure.
	if createErr == nil && response != nil &&
		(response.Disposition == fastletapi.CreateDispositionCreated || response.Disposition == fastletapi.CreateDispositionExisting) &&
		response.Sandbox != nil &&
		(response.Sandbox.Runtime.State == fastletapi.RuntimeStateReady || response.Sandbox.Runtime.State == fastletapi.RuntimeStateCreating) {
		o.recordAdmissionSnapshot(fastlet, response)
		return response, nil
	}
	if createErr == nil {
		createErr = ErrUnknownFastletOutcome
	} else {
		var failure *fastletapi.FastletError
		if !errors.As(createErr, &failure) {
			createErr = fmt.Errorf("%w: %w", ErrUnknownFastletOutcome, createErr)
		}
	}
	if IsTerminalSandboxActionFailure(createErr) {
		o.recordAdmissionSnapshot(fastlet, response)
		return response, createErr
	}
	o.recordFeedback(fastlet, response, createErr)
	return response, createErr
}

func (o *Orchestrator) checkCreateCapability(sandbox *apiv1alpha2.Sandbox, fastlet placement.FastletInfo, envelope assignment.AssignmentEnvelope) error {
	capability := requiredCreateCapability(sandbox)
	if capability == "" {
		return nil
	}
	current, ok := o.Registry.GetFastletByID(fastlet.ID)
	if ok && current.PodUID == envelope.FastletPodUID && current.SupportsCapability(capability) {
		return nil
	}
	failure := &fastletapi.FastletError{
		Code:      fastletapi.ErrorCapacityRejected,
		Reason:    fastletapi.AdmissionReasonUnsupportedProtocol,
		Message:   "assigned Fastlet does not advertise " + capability,
		Retryable: true,
	}
	if !ok || current.PodUID != envelope.FastletPodUID {
		failure.Reason = fastletapi.AdmissionReasonTelemetryStale
		failure.Message = "assigned Fastlet disappeared or was replaced in the placement registry"
	}
	return &fastletapi.CreateCallError{Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects, Failure: failure}
}

func (o *Orchestrator) reserveLocalForCreate(
	sandbox *apiv1alpha2.Sandbox,
	fastlet placement.FastletInfo,
	identity fastletapi.SandboxIdentity,
	demand placement.ResourceDemand,
	declarative bool,
	requiredAffinity placement.FastletAffinity,
	hasRequiredAffinity bool,
) (func(), error) {
	local, ok := o.Registry.(localReservationRegistry)
	if !ok || !createNeedsLocalReservation(sandbox, fastlet, identity) {
		return func() {}, nil
	}
	if local.ReserveLocal(fastlet.ID, demand) {
		return func() { local.ReleaseLocal(fastlet.ID, demand) }, nil
	}
	if hasRequiredAffinity {
		placement.RecordPlacementAffinity(placement.AffinityRequired, string(placement.AffinityFastletFull))
		return nil, &placement.AffinityRejectionError{
			Reason:      placement.AffinityFastletFull,
			FastletName: requiredAffinity.FastletName,
			PodUID:      requiredAffinity.PodUID,
			Message:     fmt.Sprintf("required Fastlet %s has no local capacity available for reservation", fastlet.PodName),
		}
	}
	if declarative {
		// A Sandbox reconciler owns one serialized durable operation. No
		// Fastlet RPC has started, so it may safely select another target.
		failure := &fastletapi.FastletError{Code: fastletapi.ErrorCapacityRejected, Reason: fastletapi.AdmissionReasonSlotFull, Message: "Controller local capacity view rejects the assigned Fastlet", Retryable: true}
		return nil, &fastletapi.CreateCallError{Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects, Failure: failure}
	}
	// This is a conflict in one FastPath replica's eventually-consistent
	// cache, not a rejection reported by the assigned Fastlet. Treating it
	// as a candidate rejection would allow a concurrent idempotent Create
	// to move the durable assignment while another call is already using it.
	return nil, fmt.Errorf("%w: fastlet=%s", ErrLocalReservationConflict, fastlet.ID)
}

func (o *Orchestrator) recordAdmissionSnapshot(fastlet placement.FastletInfo, response *fastletapi.CreateSandboxResponse) {
	if response == nil {
		return
	}
	admission := response.Admission
	feedback := localFeedbackForFastlet(fastlet)
	feedback.Admission, feedback.Sandbox, feedback.ObservedAt = &admission, response.Sandbox, o.now()
	o.Registry.RecordFeedback(fastlet.ID, feedback)
}

func createNeedsLocalReservation(sandbox *apiv1alpha2.Sandbox, fastlet placement.FastletInfo, identity fastletapi.SandboxIdentity) bool {
	if sandbox != nil {
		switch sandbox.Status.Runtime.State {
		case apiv1alpha2.RuntimeCreating, apiv1alpha2.RuntimeReady:
			return false
		}
	}
	status, found := fastlet.SandboxStatuses[identity.SandboxUID]
	return !found || status.InstanceGeneration != identity.InstanceGeneration || status.AssignmentAttempt != identity.AssignmentAttempt
}

// EnsureRuntime performs the side-effecting create/ensure operation. A
// structured observation is returned whenever Fastlet can identify the local
// Sandbox, including normal Pending or unavailable states.
func (o *Orchestrator) EnsureRuntime(ctx context.Context, sandbox *apiv1alpha2.Sandbox) (*fastletapi.SandboxStatus, error) {
	response, err := o.CreateRuntime(ctx, sandbox)
	if response != nil && response.Sandbox != nil {
		return response.Sandbox, nil
	}
	if err == nil {
		return nil, ErrUnknownFastletOutcome
	}
	return nil, err
}

// ReconcileBindings sends CRD-persisted desired input to the assigned Fastlet.
// Fastlet remains the only lifecycle Hook dispatcher.
func (o *Orchestrator) ReconcileBindings(ctx context.Context, sandbox *apiv1alpha2.Sandbox) (*fastletapi.SandboxStatus, error) {
	var pool apiv1alpha2.SandboxPool
	if err := o.Client.Get(ctx, types.NamespacedName{Namespace: sandbox.Namespace, Name: sandbox.Spec.PoolRef}, &pool); err != nil {
		return nil, fmt.Errorf("get SandboxPool for Actions: %w", err)
	}
	if err := pool.Spec.ValidateActionHandlers(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidActionDesiredState, err)
	}
	if err := sandbox.Spec.ValidateActionBindings(pool.Spec.ActionHandlers); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidActionDesiredState, err)
	}
	inputs, err := compileActionBindings(sandbox.Spec.ActionBindings)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidActionDesiredState, err)
	}
	fastlet, _, identity, err := o.assignedTarget(sandbox)
	if err != nil {
		return nil, err
	}
	client, ok := o.FastletClient.(interface {
		ReconcileBindings(context.Context, string, *fastletapi.ReconcileBindingsRequest) (*fastletapi.ReconcileBindingsResponse, error)
	})
	if !ok {
		return nil, errors.New("Fastlet client does not support Sandbox Actions")
	}
	response, callErr := client.ReconcileBindings(ctx, fastlet.PodIP, &fastletapi.ReconcileBindingsRequest{
		Identity: identity, SpecGeneration: sandbox.Generation, ActionBindings: inputs,
	})
	if response != nil && response.Sandbox != nil {
		return response.Sandbox, nil
	}
	if callErr != nil {
		return nil, callErr
	}
	return nil, ErrUnknownFastletOutcome
}

func (o *Orchestrator) ObserveRuntime(ctx context.Context, sandbox *apiv1alpha2.Sandbox) (*fastletapi.SandboxStatus, error) {
	fastlet, _, identity, err := o.assignedTarget(sandbox)
	if err != nil {
		return nil, err
	}
	response, inspectErr := o.FastletClient.InspectSandbox(ctx, fastlet.PodIP, &fastletapi.InspectSandboxRequest{Identity: identity})
	if inspectErr != nil {
		return nil, inspectErr
	}
	if response == nil || response.Sandbox == nil {
		return nil, ErrUnknownFastletOutcome
	}
	return response.Sandbox, nil
}

// DefaultDeleteWaitMillis bounds how long DeleteRuntimeAndWait asks Fastlet to
// await synchronous teardown before returning so volume-bearing deletions can
// release CleanupFinalizer and RWO volume claims in one reconcile pass instead
// of falling back to a 1s DeletionPollInterval requeue.
const DefaultDeleteWaitMillis int64 = 350

func (o *Orchestrator) DeleteRuntime(ctx context.Context, sandbox *apiv1alpha2.Sandbox) error {
	_, err := o.deleteRuntime(ctx, sandbox, false, 0)
	return err
}

// DeleteRuntimeAndWait initiates runtime deletion and asks Fastlet to await
// synchronous teardown for up to DefaultDeleteWaitMillis. When released is
// true, callers may skip RuntimeGone InspectSandbox polling.
func (o *Orchestrator) DeleteRuntimeAndWait(ctx context.Context, sandbox *apiv1alpha2.Sandbox) (bool, error) {
	return o.deleteRuntime(ctx, sandbox, false, DefaultDeleteWaitMillis)
}

// DeletePausedRuntime asks Fastlet to synchronously fence routes/actions, stop
// the checkpointed VMM, and release admission capacity while reaping resources
// asynchronously. When released is true, callers do not need RuntimeGone polling.
func (o *Orchestrator) DeletePausedRuntime(ctx context.Context, sandbox *apiv1alpha2.Sandbox) (bool, error) {
	return o.deleteRuntime(ctx, sandbox, true, 0)
}

func (o *Orchestrator) deleteRuntime(ctx context.Context, sandbox *apiv1alpha2.Sandbox, releasePaused bool, waitMillis int64) (bool, error) {
	fastlet, _, identity, err := o.assignedTarget(sandbox)
	if err != nil {
		return false, err
	}
	response, err := o.FastletClient.DeleteSandbox(ctx, fastlet.PodIP, &fastletapi.DeleteSandboxRequest{
		Identity:      identity,
		ReleasePaused: releasePaused,
		WaitMillis:    waitMillis,
	})
	if response != nil {
		admission := response.Admission
		feedback := localFeedbackForFastlet(fastlet)
		feedback.Admission, feedback.ObservedAt = &admission, o.now()
		var failure *fastletapi.FastletError
		if errors.As(err, &failure) {
			feedback.Code, feedback.Reason = failure.Code, failure.Reason
		}
		o.Registry.RecordFeedback(fastlet.ID, feedback)
	}
	if err != nil {
		return false, err
	}
	if response != nil && response.RuntimeReleased {
		// ResourceAware mode already applied the monotonic Admission update via
		// RecordFeedback above. LegacySlot mode lacks a revision fence, so
		// refresh via Heartbeat whenever synchronous deletion confirms release
		// (normal teardown, reset, or paused runtime release) since callers skip
		// RuntimeGone.
		if response.Admission.Resources == nil {
			o.refreshFastletCapacityAfterDelete(ctx, fastlet)
		}
		return true, nil
	}
	return false, nil
}

func (o *Orchestrator) refreshFastletCapacityAfterDelete(ctx context.Context, fastlet placement.FastletInfo) {
	refreshCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	heartbeat, refreshErr := o.FastletClient.Heartbeat(refreshCtx, fastlet.PodIP, &fastletapi.HeartbeatRequest{
		Cache: fastletapi.CacheCursor{Epoch: fastlet.CacheEpoch, Revision: fastlet.CacheRevision},
	})
	if refreshErr == nil {
		refreshErr = o.Registry.ApplyHeartbeat(fastlet.ID, fastlet.PodUID, heartbeat, time.Now())
	}
	// A newer periodic heartbeat may have won the race. On other failures,
	// retain the existing observation and let periodic probing recover;
	// a failed refresh must not undo confirmed runtime deletion.
	if refreshErr != nil && !errors.Is(refreshErr, placement.ErrStaleHeartbeat) {
		klog.ErrorS(refreshErr, "Refresh Fastlet capacity after runtime deletion", "fastlet", fastlet.ID, "podUID", fastlet.PodUID)
	}
}

func (o *Orchestrator) RuntimeGone(ctx context.Context, sandbox *apiv1alpha2.Sandbox) (bool, error) {
	fastlet, _, identity, err := o.assignedTarget(sandbox)
	if err != nil {
		return false, err
	}
	response, err := o.FastletClient.InspectSandbox(ctx, fastlet.PodIP, &fastletapi.InspectSandboxRequest{Identity: identity})
	if err != nil {
		var failure *fastletapi.FastletError
		if errors.As(err, &failure) && failure.Code == fastletapi.ErrorNotFound {
			// Release the scheduler's stale full-capacity observation before a
			// paused Sandbox can resume. Delete is asynchronous, so refresh only
			// after Inspect confirms absence, using the normal heartbeat fences.
			o.refreshFastletCapacityAfterDelete(ctx, fastlet)
			return true, nil
		}
		return false, err
	}
	if response == nil || response.Sandbox == nil {
		return false, ErrUnknownFastletOutcome
	}
	return false, nil
}

func (o *Orchestrator) ClearAssignment(ctx context.Context, sandbox *apiv1alpha2.Sandbox, advanceInstance bool) (*apiv1alpha2.Sandbox, error) {
	if sandbox == nil {
		return nil, errors.New("Sandbox is required")
	}
	envelope, err := assignment.AssignmentFromAnnotation(sandbox)
	if err != nil {
		return nil, err
	}
	if envelope == nil {
		if sandbox.Status.Placement.FastletName == "" {
			return sandbox.DeepCopy(), nil
		}
		return o.clearAssignmentProjection(ctx, sandbox, nil, advanceInstance)
	}
	updated, _, err := assignment.RemoveAssignmentAnnotation(ctx, o.Client, client.ObjectKeyFromObject(sandbox), *envelope)
	if err != nil {
		return nil, err
	}
	return o.clearAssignmentProjection(ctx, updated, envelope, advanceInstance)
}

func (o *Orchestrator) clearAssignmentProjection(ctx context.Context, sandbox *apiv1alpha2.Sandbox, envelope *assignment.AssignmentEnvelope, advanceInstance bool) (*apiv1alpha2.Sandbox, error) {
	key := client.ObjectKeyFromObject(sandbox)
	var result *apiv1alpha2.Sandbox
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		var current apiv1alpha2.Sandbox
		if err := o.Client.Get(ctx, key, &current); err != nil {
			return err
		}
		active, err := assignment.AssignmentFromAnnotation(&current)
		if err != nil {
			return err
		}
		if active != nil {
			return assignment.ErrAssignmentAnnotationChanged
		}
		if current.Status.Placement.FastletName == "" {
			result = current.DeepCopy()
			return nil
		}
		generation := max(current.Status.Runtime.Generation, apiv1alpha2.InitialInstanceGeneration)
		routeGeneration := max(current.Status.DataPlane.RouteGeneration, int64(1)) + 1
		if envelope != nil {
			generation = max(generation, envelope.InstanceGeneration)
			routeGeneration = max(routeGeneration, envelope.RouteGeneration+1)
		}
		if advanceInstance {
			generation = apiv1alpha2.NextInstanceGeneration(generation)
		}
		before := current.DeepCopy()
		attempt := current.Status.Placement.Attempt
		if envelope != nil {
			attempt = max(attempt, envelope.Attempt)
		}
		current.Status.Placement = apiv1alpha2.PlacementStatus{Attempt: attempt}
		current.Status.Runtime.Generation = generation
		current.Status.DataPlane.RouteGeneration = routeGeneration
		// This projection is deliberately fence-only. SandboxReconciler owns
		// Runtime/DataPlane/Ready business state and will publish the outcome of
		// expiration, reset, or recovery in its own status mutation.
		if err := o.Client.Status().Patch(ctx, &current, client.MergeFrom(before)); err != nil {
			return err
		}
		result = current.DeepCopy()
		return nil
	})
	return result, err
}

// ProjectObservedStatus is a pure projection used by SandboxReconciler while
// it owns the single business-status write for one reconcile pass.
func ProjectObservedStatus(status *apiv1alpha2.SandboxStatus, sandbox *apiv1alpha2.Sandbox, observed *fastletapi.SandboxStatus) { //nolint:gocognit // pre-existing status projection logic; refactor tracked separately
	if status == nil || observed == nil {
		return
	}
	now := metav1.Now()
	setRuntimeStatus(&status.Runtime, apiv1alpha2.RuntimeState(observed.Runtime.State), observed.Runtime.Message, now)
	setDataPlaneStatus(&status.DataPlane, apiv1alpha2.DataPlaneState(observed.DataPlane.State), observed.DataPlane.Message, now)
	// ObservedGeneration follows the Kubernetes convention: the Controller has
	// processed this Spec generation, regardless of whether applying it is
	// Pending, Ready, or Failed. Fastlet's applied generation remains a live-only
	// convergence fence and is deliberately not duplicated into CRD status.
	status.ObservedGeneration = sandbox.Generation
	if observed.Runtime.State == fastletapi.RuntimeStateReady {
		status.Placement.Recovery = nil
	}

	previous := make(map[string]apiv1alpha2.InfraComponentStatus, len(status.InfraComponents))
	for _, component := range status.InfraComponents {
		previous[component.Name] = component
	}
	components := make([]apiv1alpha2.InfraComponentStatus, 0, len(observed.InfraComponents))
	for _, diagnostic := range observed.InfraComponents {
		state := apiv1alpha2.InfraComponentStarting
		switch diagnostic.State {
		case "Ready":
			state = apiv1alpha2.InfraComponentReady
		case "Failed":
			state = apiv1alpha2.InfraComponentFailed
		}
		component := apiv1alpha2.InfraComponentStatus{Name: diagnostic.Component, State: state, Message: diagnostic.Message}
		if old, found := previous[component.Name]; found && old.State == component.State && old.Message == component.Message {
			component.LastTransitionTime = old.LastTransitionTime
		} else {
			component.LastTransitionTime = &now
		}
		components = append(components, component)
	}
	status.InfraComponents = components
	previousActions := make(map[string]apiv1alpha2.ActionBindingStatus, len(status.ActionBindings))
	for _, action := range status.ActionBindings {
		previousActions[action.Handler] = action
	}
	actions := make([]apiv1alpha2.ActionBindingStatus, 0, len(observed.ActionBindings))
	for _, observedAction := range observed.ActionBindings {
		action := apiv1alpha2.ActionBindingStatus{
			Handler: observedAction.Handler, State: apiv1alpha2.ActionState(observedAction.State), Message: observedAction.Message,
		}
		currentGeneration := observedAction.ObservedSpecGeneration == sandbox.Generation ||
			(observedAction.ObservedSpecGeneration == 0 && observed.AppliedGeneration == sandbox.Generation)
		if !currentGeneration {
			action.State = apiv1alpha2.ActionPending
			action.Message = "Action Binding has not applied the current Sandbox generation"
		}
		old, found := previousActions[action.Handler]
		samePublicState := found && old.State == action.State && old.Message == action.Message
		// Fastlet owns the Binding lifecycle and can observe Ready -> Applying ->
		// Ready between Controller polls. Prefer its newer transition time even
		// when the final public state and message are unchanged. An observation
		// from an older Spec generation must not advance or roll back the current
		// Binding timestamp.
		if currentGeneration && !observedAction.LastTransitionTime.IsZero() {
			transition := metav1.NewTime(observedAction.LastTransitionTime)
			if !found || old.LastTransitionTime == nil || transition.After(old.LastTransitionTime.Time) {
				action.LastTransitionTime = &transition
			}
		}
		if action.LastTransitionTime == nil {
			if samePublicState {
				action.LastTransitionTime = old.LastTransitionTime
			} else {
				action.LastTransitionTime = &now
			}
		}
		actions = append(actions, action)
	}
	status.ActionBindings = actions
	ready, reason, message := overallReady(sandbox, status)
	if ready && observed.AppliedGeneration != sandbox.Generation {
		ready, reason, message = false, "GenerationNotApplied", "Fastlet has not applied the current Sandbox generation"
	}
	setReadyCondition(status, sandbox.Generation, ready, reason, message)
}

func setRuntimeStatus(status *apiv1alpha2.RuntimeStatus, state apiv1alpha2.RuntimeState, message string, now metav1.Time) {
	if status.State != state || status.Message != message || status.LastTransitionTime == nil {
		status.LastTransitionTime = &now
	}
	status.State, status.Message = state, message
}

func setDataPlaneStatus(status *apiv1alpha2.DataPlaneStatus, state apiv1alpha2.DataPlaneState, message string, now metav1.Time) {
	if status.State != state || status.Message != message || status.LastTransitionTime == nil {
		status.LastTransitionTime = &now
	}
	status.State, status.Message = state, message
}

func overallReady(sandbox *apiv1alpha2.Sandbox, status *apiv1alpha2.SandboxStatus) (bool, string, string) {
	if status.Runtime.State != apiv1alpha2.RuntimeReady {
		return false, "RuntimeNotReady", status.Runtime.Message
	}
	if status.DataPlane.State != apiv1alpha2.DataPlaneReady {
		return false, "DataPlaneNotReady", status.DataPlane.Message
	}
	for _, component := range status.InfraComponents {
		if component.State != apiv1alpha2.InfraComponentReady {
			return false, "InfraComponentNotReady", component.Name + " is " + string(component.State)
		}
	}
	if len(status.ActionBindings) != len(sandbox.Spec.ActionBindings) {
		return false, "ActionBindingNotReady", "Action Binding status has not converged"
	}
	for index, binding := range sandbox.Spec.ActionBindings {
		observed := status.ActionBindings[index]
		if observed.Handler != binding.Handler || observed.State != apiv1alpha2.ActionReady {
			return false, "ActionBindingNotReady", binding.Handler + " is not Ready"
		}
	}
	if status.ObservedGeneration != sandbox.Generation {
		return false, "GenerationNotObserved", "Fastlet has not applied the current Sandbox generation"
	}
	return true, "Ready", "Runtime, data plane, Infra Components, and Action Bindings are Ready"
}

func (o *Orchestrator) assignedTarget(sandbox *apiv1alpha2.Sandbox) (placement.FastletInfo, assignment.AssignmentEnvelope, fastletapi.SandboxIdentity, error) {
	if sandbox == nil || sandbox.UID == "" {
		return placement.FastletInfo{}, assignment.AssignmentEnvelope{}, fastletapi.SandboxIdentity{}, ErrAssignedFastletUnavailable
	}
	envelope, err := assignment.EffectiveAssignment(sandbox)
	if err != nil {
		return placement.FastletInfo{}, assignment.AssignmentEnvelope{}, fastletapi.SandboxIdentity{}, err
	}
	if envelope == nil {
		return placement.FastletInfo{}, assignment.AssignmentEnvelope{}, fastletapi.SandboxIdentity{}, ErrAssignedFastletUnavailable
	}
	fastlet, ok := o.Registry.GetFastletByID(placement.NewFastletID(sandbox.Namespace, envelope.FastletName))
	if !ok || fastlet.PodUID != envelope.FastletPodUID || fastlet.PodIP == "" ||
		fastlet.RuntimeProfileHash != envelope.RuntimeProfileHash || fastlet.ResourceProfileHash != envelope.ResourceProfileHash ||
		fastlet.InfraRevision != envelope.InfraRevision {
		return placement.FastletInfo{}, assignment.AssignmentEnvelope{}, fastletapi.SandboxIdentity{}, ErrAssignedFastletUnavailable
	}
	identity := fastletapi.SandboxIdentity{
		SandboxUID: string(sandbox.UID), Namespace: sandbox.Namespace, Name: sandbox.Name,
		InstanceGeneration: envelope.InstanceGeneration, RuntimeInstanceID: envelope.RuntimeInstanceID,
		AssignmentAttempt: envelope.Attempt, RouteGeneration: envelope.RouteGeneration, FastletPodUID: envelope.FastletPodUID,
	}
	return fastlet, *envelope, identity, nil
}

func envMap(values []corev1.EnvVar) map[string]string {
	result := make(map[string]string, len(values))
	for _, value := range values {
		result[value.Name] = value.Value
	}
	return result
}

func fastletSandboxVolumes(volumes []apiv1alpha2.SandboxVolumeSpec) []fastletapi.SandboxVolumeSpec {
	if len(volumes) == 0 {
		return nil
	}
	result := make([]fastletapi.SandboxVolumeSpec, 0, len(volumes))
	for _, volume := range volumes {
		cacheMode := fastletapi.VolumeCacheModeUnsafe
		if volume.CacheMode == apiv1alpha2.VolumeCacheModeWriteback {
			cacheMode = fastletapi.VolumeCacheModeWriteback
		}
		mounts := make([]fastletapi.SandboxVolumeMountSpec, 0, len(volume.Mounts))
		for _, mount := range volume.Mounts {
			mounts = append(mounts, fastletapi.SandboxVolumeMountSpec{
				MountPath: mount.MountPath,
				SubPath:   mount.SubPath,
				ReadOnly:  mount.ReadOnly,
			})
		}
		result = append(result, fastletapi.SandboxVolumeSpec{
			Name:                volume.Name,
			ClaimName:           volume.ClaimName,
			FSUUID:              volume.FSUUID,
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

// IsTerminalSandboxActionFailure reports a per-Sandbox terminal Action failure
// (such as an exec Action Handler triggering FailSandbox). It must not penalize
// the Fastlet candidate or trigger candidate retries.
func IsTerminalSandboxActionFailure(err error) bool {
	var failure *fastletapi.FastletError
	return errors.As(err, &failure) && failure.Code == fastletapi.ErrorActionFailed
}

func IsCandidateRejection(err error) bool {
	var failure *fastletapi.FastletError
	if !errors.As(err, &failure) || fastletapi.CreateDispositionFromError(err) != fastletapi.CreateDispositionRejectedBeforeSideEffects {
		return false
	}
	switch failure.Code {
	case fastletapi.ErrorCapacityRejected, fastletapi.ErrorDraining, fastletapi.ErrorRuntimeUnavailable, fastletapi.ErrorNetworkUnavailable, fastletapi.ErrorInfraUnavailable, fastletapi.ErrorProfileMismatch:
		return true
	default:
		return false
	}
}

func (o *Orchestrator) recordFeedback(fastlet placement.FastletInfo, response *fastletapi.CreateSandboxResponse, err error) {
	var failure *fastletapi.FastletError
	if !errors.As(err, &failure) {
		return
	}
	// The feedback blacklists the fastlet for a short window (scheduling-
	// visible via RejectedUntil); leave one line explaining why.
	klog.V(2).InfoS("recording fastlet rejection feedback; candidate penalized", "fastlet", fastlet.ID, "code", failure.Code)
	feedback := localFeedbackForFastlet(fastlet)
	feedback.Code, feedback.Reason, feedback.ObservedAt = failure.Code, failure.Reason, o.now()
	if response != nil {
		admission := response.Admission
		feedback.Admission = &admission
		feedback.Sandbox = response.Sandbox
	}
	o.Registry.RecordFeedback(fastlet.ID, feedback)
}

func localFeedbackForFastlet(fastlet placement.FastletInfo) placement.LocalFeedback {
	feedback := placement.LocalFeedback{PodUID: fastlet.PodUID}
	if resources := fastlet.Admission.Resources; resources != nil {
		feedback.BaseResourceEpoch = resources.Epoch
		feedback.BaseResourceRevision = resources.Revision
	}
	return feedback
}

func (o *Orchestrator) now() time.Time {
	if o.Now != nil {
		return o.Now()
	}
	return time.Now()
}

func setReadyCondition(status *apiv1alpha2.SandboxStatus, generation int64, ready bool, reason, message string) {
	conditionStatus := metav1.ConditionFalse
	if ready {
		conditionStatus = metav1.ConditionTrue
	}
	apiMeta.SetStatusCondition(&status.Conditions, metav1.Condition{
		Type: ConditionReady, Status: conditionStatus, Reason: reason, Message: message,
		ObservedGeneration: generation, LastTransitionTime: metav1.Now(),
	})
}

func attachSensitiveActionInputs(bindings []fastletapi.ActionBindingInput, sensitive map[string]string) {
	if len(sensitive) == 0 {
		return
	}
	for index := range bindings {
		if secret, ok := sensitive[bindings[index].Handler]; ok {
			bindings[index].SensitiveInput = secret
		}
	}
}

func compileActionBindings(bindings []apiv1alpha2.ActionBinding) ([]fastletapi.ActionBindingInput, error) {
	result := make([]fastletapi.ActionBindingInput, 0, len(bindings))
	total := 0
	for _, binding := range bindings {
		total += len(binding.Input)
		if len(binding.Input) > apiv1alpha2.MaxActionBindingInputBytes || total > apiv1alpha2.MaxSandboxActionBindingInputBytes {
			return nil, fmt.Errorf("action Binding inputs exceed configured size limits")
		}
		result = append(result, fastletapi.ActionBindingInput{Handler: binding.Handler, Input: binding.Input})
	}
	return result, nil
}

func IsNotFound(err error) bool {
	if apierrors.IsNotFound(err) {
		return true
	}
	var fastletErr *fastletapi.FastletError
	return errors.As(err, &fastletErr) && fastletErr.Code == fastletapi.ErrorNotFound
}
