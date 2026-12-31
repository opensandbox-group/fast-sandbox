package assignment

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

const (
	AnnotationRootfsBootDigest = "fast-sandbox.io/rootfs-boot-digest"
	// SnapshotCleanupFinalizer protects published OCI artifacts until deletion succeeds.
	SnapshotCleanupFinalizer = "sandbox.fast.io/snapshot-cleanup"
	// AnnotationSnapshotPoolRef pins the credential scope independently of the source Sandbox.
	AnnotationSnapshotPoolRef = "sandbox.fast.io/snapshot-pool-ref"
	// AnnotationSnapshotSourceImage pins the source Sandbox's spec.image onto a
	// child SandboxSnapshot so detached Publishing snapshots continue guarding
	// their parent OCI manifestRef after the source Sandbox is deleted.
	AnnotationSnapshotSourceImage = "sandbox.fast.io/snapshot-source-image"
	// AnnotationSnapshotRetainArtifact, when set to "true", instructs
	// SandboxSnapshot deletion to remove the CR and best-effort node-local
	// state without deleting the published remote OCI manifest.
	AnnotationSnapshotRetainArtifact = "sandbox.fast.io/snapshot-retain-artifact"
	// SnapshotRetainArtifactTrue is the enabled value for AnnotationSnapshotRetainArtifact.
	SnapshotRetainArtifactTrue = "true"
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
	// AnnotationPauseFence records the request ID and pre-mutation generation
	// of a PauseSandbox transition so short-timeout replays carrying the same
	// request_id and expected_generation remain idempotent after spec.state
	// bumps metadata.generation.
	AnnotationPauseFence = "sandbox.fast.io/pause-fence"
)

// PlacementAffinity is the durable JSON payload stored under
// AnnotationPlacementAffinity.
type PlacementAffinity struct {
	Mode               string `json:"mode"`
	FastletName        string `json:"fastletName"`
	FastletPodUID      string `json:"fastletPodUid"`
	SourceSnapshotName string `json:"sourceSnapshotName,omitempty"`
	SourceManifestRef  string `json:"sourceManifestRef,omitempty"`
}

// PauseFence is the durable JSON payload stored under AnnotationPauseFence.
type PauseFence struct {
	RequestID     string `json:"requestId"`
	PreGeneration int64  `json:"preGeneration"`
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

// ClearPlacementAffinityAnnotation removes AnnotationPlacementAffinity using an
// optimistic-lock patch once the bootstrap Publishing snapshot has succeeded.
func ClearPlacementAffinityAnnotation(ctx context.Context, k8sClient client.Client, key client.ObjectKey, expectedUID types.UID) (*apiv1alpha2.Sandbox, bool, error) {
	var updated *apiv1alpha2.Sandbox
	cleared := false
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		var current apiv1alpha2.Sandbox
		if err := k8sClient.Get(ctx, key, &current); err != nil {
			return err
		}
		if expectedUID != "" && current.UID != expectedUID {
			return ErrAssignmentAnnotationChanged
		}
		if current.Annotations == nil || current.Annotations[AnnotationPlacementAffinity] == "" {
			updated = current.DeepCopy()
			cleared = false
			return nil
		}
		before := current.DeepCopy()
		delete(current.Annotations, AnnotationPlacementAffinity)
		if err := k8sClient.Patch(ctx, &current, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
		updated = current.DeepCopy()
		cleared = true
		return nil
	})
	return updated, cleared, err
}

func EncodePauseFence(fence PauseFence) (string, error) {
	if fence.RequestID == "" {
		return "", errors.New("pause fence requestId is required")
	}
	if fence.PreGeneration <= 0 {
		return "", errors.New("pause fence preGeneration must be positive")
	}
	payload, err := json.Marshal(fence)
	if err != nil {
		return "", fmt.Errorf("encode pause fence annotation: %w", err)
	}
	return string(payload), nil
}

func ParsePauseFence(value string) (*PauseFence, error) {
	if value == "" {
		return nil, nil //nolint:nilnil // absence of pause fence is optional
	}
	var fence PauseFence
	if err := json.Unmarshal([]byte(value), &fence); err != nil {
		return nil, fmt.Errorf("decode pause fence annotation: %w", err)
	}
	if fence.RequestID == "" || fence.PreGeneration <= 0 {
		return nil, errors.New("invalid pause fence annotation")
	}
	return &fence, nil
}

// MatchesPauseFence reports whether a generation-fenced PauseSandbox retry
// matches the exact Pause transition that moved spec.state to Paused from
// expectedGeneration. Any subsequent spec mutation (Generation > PreGeneration+1)
// or different request_id fails closed.
func MatchesPauseFence(sandbox *apiv1alpha2.Sandbox, requestID string, expectedGeneration int64) bool {
	if sandbox == nil || requestID == "" || expectedGeneration <= 0 || sandbox.Spec.State != apiv1alpha2.SandboxStatePaused {
		return false
	}
	if sandbox.Annotations == nil {
		return false
	}
	fence, err := ParsePauseFence(sandbox.Annotations[AnnotationPauseFence])
	if err != nil || fence == nil {
		return false
	}
	if fence.RequestID != requestID || fence.PreGeneration != expectedGeneration {
		return false
	}
	return sandbox.Generation == fence.PreGeneration+1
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

// ValidateResolvedResourceAnnotations verifies that any previously recorded
// resolved-resource annotations still match the newly resolved policy and
// resources, rejecting post-assignment resource intent mutations (for example
// patching spec.resources while a ResourceAware Sandbox is paused).
func ValidateResolvedResourceAnnotations(sandbox *apiv1alpha2.Sandbox, policyHash string, resources *fastletapi.ResolvedSandboxResources) error {
	if sandbox == nil || resources == nil || len(sandbox.Annotations) == 0 {
		return nil
	}
	for name, want := range ResolvedResourceAnnotations(policyHash, resources) {
		if got, recorded := sandbox.Annotations[name]; recorded && got != want {
			return fmt.Errorf("Sandbox resource intent changed after assignment: annotation %s=%q, resolved value=%q", name, got, want)
		}
	}
	return nil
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
