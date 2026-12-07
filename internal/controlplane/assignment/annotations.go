package assignment

import (
	"encoding/json"
	"errors"
	"fmt"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

const (
	AnnotationRootfsBootDigest = "fast-sandbox.io/rootfs-boot-digest"
	// SnapshotCleanupFinalizer protects published OCI artifacts until deletion succeeds.
	SnapshotCleanupFinalizer = "sandbox.fast.io/snapshot-cleanup"
	// AnnotationSnapshotPoolRef pins the credential scope independently of the source Sandbox.
	AnnotationSnapshotPoolRef = "sandbox.fast.io/snapshot-pool-ref"
	// LabelCreatedBy records which component created the sandbox.
	LabelCreatedBy = "sandbox.fast.io/created-by"
	// AnnotationRequestID stores the FastPath Create idempotency key.
	AnnotationRequestID = "sandbox.fast.io/request-id"
	// AnnotationCreateSpecHash binds a request ID to its immutable create intent.
	AnnotationCreateSpecHash = "sandbox.fast.io/create-spec-hash"
	// AnnotationTraceParent persists the W3C traceparent of the API request
	// behind a one-shot intent, so a Controller trigger that reaches the
	// Fastlet first continues that request's trace instead of running under
	// the reconciler's unsampled context. AnnotationTraceState carries the
	// tracestate that rode with it; both travel together.
	AnnotationTraceParent = "sandbox.fast.io/traceparent"
	AnnotationTraceState  = "sandbox.fast.io/tracestate"
	// AnnotationTraceTarget scopes AnnotationTraceParent on a reusable Sandbox
	// CR to the specific spec.state transition (Paused or Running) that wrote
	// it, so an earlier transition's trace never leaks into a later reconcile.
	AnnotationTraceTarget = "sandbox.fast.io/trace-target"
	// AnnotationResourcePolicyHash identifies the Pool policy used to derive
	// the diagnostic request projection.
	AnnotationResourcePolicyHash    = "fast-sandbox.io/resource-policy-hash"
	AnnotationResolvedRequestCPU    = "fast-sandbox.io/resolved-request-cpu"
	AnnotationResolvedRequestMemory = "fast-sandbox.io/resolved-request-memory"
	AnnotationResolvedLimitCPU      = "fast-sandbox.io/resolved-limit-cpu"
	AnnotationResolvedLimitMemory   = "fast-sandbox.io/resolved-limit-memory"
	// AnnotationPlacementAffinity persists a hard placement affinity constraint
	// (e.g. a Publishing snapshot create) on a Sandbox so the reconciler never
	// drifts it to another Fastlet after a transient rejection.
	AnnotationPlacementAffinity   = "sandbox.fast.io/placement-affinity"
	PlacementAffinityModeRequired = "Required"
)

// PlacementAffinity is the durable JSON payload stored under
// AnnotationPlacementAffinity.
type PlacementAffinity struct {
	Mode          string `json:"mode"`
	FastletName   string `json:"fastletName"`
	FastletPodUID string `json:"fastletPodUid"`
}

func (a PlacementAffinity) Validate() error {
	if a.Mode != PlacementAffinityModeRequired {
		return fmt.Errorf("unsupported placement affinity mode %q", a.Mode)
	}
	if a.FastletName == "" {
		return errors.New("fastletName is required")
	}
	if a.FastletPodUID == "" {
		return errors.New("fastletPodUid is required")
	}
	return nil
}

func EncodePlacementAffinity(affinity PlacementAffinity) (string, error) {
	if err := affinity.Validate(); err != nil {
		return "", fmt.Errorf("invalid placement affinity annotation: %w", err)
	}
	payload, err := json.Marshal(affinity)
	if err != nil {
		return "", fmt.Errorf("encode placement affinity annotation: %w", err)
	}
	return string(payload), nil
}

func ParsePlacementAffinity(value string) (*PlacementAffinity, error) {
	if value == "" {
		return nil, nil //nolint:nilnil // empty annotation means no placement affinity exists; absence is optional, not an error
	}
	var affinity PlacementAffinity
	if err := json.Unmarshal([]byte(value), &affinity); err != nil {
		return nil, fmt.Errorf("decode placement affinity annotation: %w", err)
	}
	if err := affinity.Validate(); err != nil {
		return nil, fmt.Errorf("invalid placement affinity annotation: %w", err)
	}
	return &affinity, nil
}

func SetPlacementAffinityAnnotation(sandbox *apiv1alpha2.Sandbox, affinity PlacementAffinity) error {
	if sandbox == nil {
		return errors.New("sandbox is required")
	}
	value, err := EncodePlacementAffinity(affinity)
	if err != nil {
		return err
	}
	if sandbox.Annotations == nil {
		sandbox.Annotations = make(map[string]string)
	}
	sandbox.Annotations[AnnotationPlacementAffinity] = value
	return nil
}

func PlacementAffinityFromAnnotation(sandbox *apiv1alpha2.Sandbox) (*PlacementAffinity, error) {
	if sandbox == nil {
		return nil, errors.New("sandbox is required")
	}
	value := ""
	if sandbox.Annotations != nil {
		value = sandbox.Annotations[AnnotationPlacementAffinity]
	}
	return ParsePlacementAffinity(value)
}

// ResolvedResourceAnnotations returns the canonical diagnostic projection of
// one resolved ResourceAware request. The immutable assignment remains the
// execution contract; these annotations make the derived values inspectable.
func ResolvedResourceAnnotations(policyHash string, resources *fastletapi.ResolvedSandboxResources) map[string]string {
	if resources == nil {
		return nil
	}
	return map[string]string{
		AnnotationResourcePolicyHash:    policyHash,
		AnnotationResolvedRequestCPU:    resources.Requests.CPU,
		AnnotationResolvedRequestMemory: resources.Requests.Memory,
		AnnotationResolvedLimitCPU:      resources.Limits.CPU,
		AnnotationResolvedLimitMemory:   resources.Limits.Memory,
	}
}

// ProjectResolvedResourceAnnotations applies the canonical diagnostic
// projection before a new Sandbox is persisted.
func ProjectResolvedResourceAnnotations(sandbox *apiv1alpha2.Sandbox, policyHash string, resources *fastletapi.ResolvedSandboxResources) {
	if sandbox == nil {
		return
	}
	annotations := ResolvedResourceAnnotations(policyHash, resources)
	if len(annotations) == 0 {
		return
	}
	if sandbox.Annotations == nil {
		sandbox.Annotations = make(map[string]string, len(annotations))
	}
	for name, value := range annotations {
		sandbox.Annotations[name] = value
	}
}
