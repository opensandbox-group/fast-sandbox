package fastpath

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	orchestration "fast-sandbox/internal/controlplane/orchestrator"
	"fast-sandbox/internal/controlplane/placement"
	"fast-sandbox/internal/controlplane/reconciler"
	routeauth "fast-sandbox/internal/dataplane/auth"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/observability/observabilitytest"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

type fastpathRegistry struct {
	mu         sync.Mutex
	candidates []placement.FastletInfo
	fastlets   map[placement.FastletID]placement.FastletInfo
	feedback   []recordedFeedback
	requests   []placement.CandidateRequest
	reserve    func(placement.FastletID, placement.ResourceDemand) bool
}

func TestRootfsCreatePinsDigestAndInheritsFractionalCPU(t *testing.T) {
	s, k, registry, fastlet := newV2Server(t)
	registry.candidates[0].Capabilities = []string{fastletapi.CapabilityRootfsBootCreate}
	registry.fastlets[registry.candidates[0].ID] = registry.candidates[0]
	ctx := t.Context()
	pool := &apiv1alpha2.SandboxPool{}
	require.NoError(t, k.Get(ctx, types.NamespacedName{Namespace: "default", Name: "pool-a"}, pool))
	pool.Spec.Runtime = apiv1alpha2.RuntimeFirecracker
	pool.Spec.SandboxResources = apiv1alpha2.NewResourceAwareSandboxResourceProfile(resource.MustParse("1"), resource.MustParse("4Gi"), resource.MustParse("1"), resource.MustParse("1"), 128)
	require.NoError(t, k.Update(ctx, pool))
	sum := fmt.Sprintf("%064x", 7)
	snap := &apiv1alpha2.SandboxSnapshot{ObjectMeta: metav1.ObjectMeta{Name: "snapshot", Namespace: "default"}, Spec: apiv1alpha2.SandboxSnapshotSpec{TemplateName: "catalog-key"}, Status: apiv1alpha2.SandboxSnapshotStatus{Phase: apiv1alpha2.SandboxSnapshotPhaseSucceeded, Mode: apiv1alpha2.SandboxSnapshotModeRootfsOnly, ManifestRef: "s3://test/key/manifest.json", ArtifactDigest: sum}}
	require.NoError(t, k.Create(ctx, snap))
	req := &fastpathv2.CreateRootfsSandboxRequest{Create: createRequest("from-rootfs"), Source: &fastpathv2.CreateRootfsSandboxRequest_SnapshotName{SnapshotName: "snapshot"}, SourceLimits: &fastpathv2.ComputeResourceProfile{Cpu: "500m", Memory: "1Gi"}}
	req.Create.Resources = &fastpathv2.SandboxResourceRequirements{Limits: &fastpathv2.ComputeResourceProfile{Memory: "2Gi"}}
	_, err := s.CreateRootfsSandbox(ctx, req)
	require.Equal(t, codes.InvalidArgument, status.Code(err), "must reject wrong native index")
	require.Empty(t, fastlet.createRequests)
	req.Create.Image = "catalog-key"
	req.SourceLimits.Cpu = ""
	_, err = s.CreateRootfsSandbox(ctx, req)
	require.Equal(t, codes.InvalidArgument, status.Code(err), "missing CPU quota cannot be inferred from the machine")
	require.Empty(t, fastlet.createRequests)
	req.SourceLimits.Cpu = "500m"
	snap.Status.Mode = apiv1alpha2.SandboxSnapshotModeFull
	require.NoError(t, k.Update(ctx, snap))
	_, err = s.CreateRootfsSandbox(ctx, req)
	require.Equal(t, codes.InvalidArgument, status.Code(err), "Full source cannot be resized")
	require.Empty(t, fastlet.createRequests)
	snap.Status.Mode = apiv1alpha2.SandboxSnapshotModeRootfsOnly
	require.NoError(t, k.Update(ctx, snap))
	s.Orchestrator.DisableResourceAwarePlacement = true
	_, err = s.CreateRootfsSandbox(ctx, req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.True(t, apierrors.IsNotFound(k.Get(ctx, client.ObjectKey{Namespace: req.Create.Namespace, Name: req.Create.RequestId}, &apiv1alpha2.Sandbox{})))
	require.Empty(t, fastlet.createRequests)
	s.Orchestrator.DisableResourceAwarePlacement = false
	req.SourceLimits = nil
	snap.Status.ResourceLimits = &apiv1alpha2.SnapshotResourceLimits{CPU: "500m", Memory: "1Gi"}
	require.NoError(t, k.Update(ctx, snap))
	response, err := s.CreateRootfsSandbox(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "500m", response.Sandbox.Resources.Limits.Cpu)
	require.Equal(t, "2Gi", response.Sandbox.Resources.Limits.Memory)
	require.Len(t, fastlet.createRequests, 1)
	require.Equal(t, sum, fastlet.createRequests[0].Sandbox.RootfsBootDigest)
	require.NoError(t, k.Delete(ctx, snap))
	for _, memory := range []string{"2048Mi", "2147483648", "2147483648e0"} {
		req.Create.Resources.Limits.Memory = memory
		replay, err := s.CreateRootfsSandbox(ctx, req)
		require.NoError(t, err, memory)
		require.Equal(t, response.Sandbox.Identity.Uid, replay.Sandbox.Identity.Uid)
		require.Equal(t, sum, fastlet.createRequests[len(fastlet.createRequests)-1].Sandbox.RootfsBootDigest)
	}
	req.Create.Resources.Limits.Cpu = "500m"
	_, err = s.CreateRootfsSandbox(ctx, req)
	require.Equal(t, codes.AlreadyExists, status.Code(err), "explicit CPU differs from inherited CPU")
	req.Create.Resources.Limits.Cpu = ""
	req.Create.Resources.Limits.Memory = "3Gi"
	_, err = s.CreateRootfsSandbox(ctx, req)
	require.Equal(t, codes.AlreadyExists, status.Code(err))
}

func TestRootfsCreateFromNativeTemplate(t *testing.T) {
	s, k, registry, fastlet := newV2Server(t)
	registry.candidates[0].Capabilities = []string{fastletapi.CapabilityRootfsBootCreate}
	registry.fastlets[registry.candidates[0].ID] = registry.candidates[0]
	ctx := t.Context()
	pool := &apiv1alpha2.SandboxPool{}
	require.NoError(t, k.Get(ctx, client.ObjectKey{Namespace: "default", Name: "pool-a"}, pool))
	pool.Spec.Runtime = apiv1alpha2.RuntimeFirecracker
	pool.Spec.SandboxResources = apiv1alpha2.NewResourceAwareSandboxResourceProfile(resource.MustParse("1"), resource.MustParse("4Gi"), resource.MustParse("1"), resource.MustParse("1"), 128)
	require.NoError(t, k.Update(ctx, pool))
	template := &apiv1alpha2.SandboxTemplate{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "golden"},
		Spec:       apiv1alpha2.SandboxTemplateSpec{IndexKey: "catalog-key", Machine: apiv1alpha2.MachineSpec{VCPU: "1", Memory: "1Gi"}},
		Status:     apiv1alpha2.SandboxTemplateStatus{Phase: apiv1alpha2.SandboxTemplatePhaseSucceeded, Mode: apiv1alpha2.SandboxSnapshotModeFull, ArtifactDigest: fmt.Sprintf("%064x", 7), ManifestRef: "s3://test/key/manifest.json"},
	}
	require.NoError(t, k.Create(ctx, template))
	req := &fastpathv2.CreateRootfsSandboxRequest{Create: createRequest("from-template"), Source: &fastpathv2.CreateRootfsSandboxRequest_TemplateName{TemplateName: template.Name}}
	req.Create.Image = template.Spec.IndexKey
	req.Create.Resources = &fastpathv2.SandboxResourceRequirements{Limits: &fastpathv2.ComputeResourceProfile{Memory: "2Gi"}}
	_, err := s.CreateRootfsSandbox(ctx, req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.Empty(t, fastlet.createRequests)
	template.Status.Mode = apiv1alpha2.SandboxSnapshotModeRootfsOnly
	require.NoError(t, k.Update(ctx, template))
	resp, err := s.CreateRootfsSandbox(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "1", resp.Sandbox.Resources.Limits.Cpu)
	require.Equal(t, "2Gi", resp.Sandbox.Resources.Limits.Memory)
	require.Equal(t, template.Status.ArtifactDigest, fastlet.createRequests[0].Sandbox.RootfsBootDigest)
}

func TestCanonicalCPUOverride(t *testing.T) {
	for _, input := range []string{"0.5", "500m", "5e-1"} {
		got, err := canonicalOverrideQuantity(input, resource.DecimalSI)
		require.NoError(t, err)
		require.Equal(t, "500m", got)
	}
}

type recordedFeedback struct {
	id       placement.FastletID
	feedback placement.LocalFeedback
}

func (r *fastpathRegistry) SelectCandidates(request placement.CandidateRequest, k int) ([]placement.FastletInfo, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.requests = append(r.requests, request)
	var selected []placement.FastletInfo
	for _, candidate := range r.candidates {
		if _, excluded := request.ExcludedFastlets[candidate.ID]; excluded {
			continue
		}
		if request.PoolUID != "" && candidate.PoolUID != request.PoolUID ||
			request.FastletRevision != "" && candidate.FastletRevision != request.FastletRevision ||
			request.RuntimeProfileHash != "" && candidate.RuntimeProfileHash != request.RuntimeProfileHash ||
			request.ResourceProfileHash != "" && candidate.ResourceProfileHash != request.ResourceProfileHash ||
			request.InfraRevision != "" && candidate.InfraRevision != request.InfraRevision {
			continue
		}
		if request.Affinity.Mode == placement.AffinityRequired {
			if candidate.PodName == request.Affinity.FastletName && candidate.PodUID == request.Affinity.PodUID {
				return []placement.FastletInfo{candidate}, nil
			}
			continue
		}
		selected = append(selected, candidate)
	}
	if request.Affinity.Mode == placement.AffinityRequired {
		return nil, &placement.AffinityRejectionError{
			Reason:      placement.AffinityFastletGone,
			FastletName: request.Affinity.FastletName,
			PodUID:      request.Affinity.PodUID,
		}
	}
	if request.Affinity.Mode == placement.AffinityPreferred && request.Affinity.FastletName != "" {
		for index, candidate := range selected {
			if candidate.PodName == request.Affinity.FastletName &&
				(request.Affinity.PodUID == "" || candidate.PodUID == request.Affinity.PodUID) {
				if index > 0 {
					copy(selected[1:index+1], selected[:index])
					selected[0] = candidate
				}
				break
			}
		}
	}
	if k > 0 && len(selected) > k {
		selected = selected[:k]
	}
	return selected, nil
}

func TestCreatePassesResourceDemandToInitialAndRefreshedPlacement(t *testing.T) {
	server, k8sClient, registry, fastlet := newV2Server(t)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "pool-a"}, &pool))
	pool.Spec.SandboxResources = apiv1alpha2.NewResourceAwareSandboxResourceProfile(
		resource.MustParse("2"), resource.MustParse("5Gi"), resource.MustParse("8"), resource.MustParse("1.25"), 128,
	)
	pool.UID = "pool-uid"
	pool.Status.FastletRevision = "old-revision"
	require.NoError(t, k8sClient.Update(t.Context(), &pool))

	previousPool := testCandidate("previous-pool-fastlet", "previous-pool-pod", "10.0.0.9")
	previousPool.PoolUID = "previous-pool-uid"
	previousPool.ResourceProfileHash = pool.Spec.SandboxResources.Hash()
	registry.candidates = []placement.FastletInfo{previousPool}
	fastlet.createFailures = make(map[string]error)
	for i := 0; i < 4; i++ {
		candidate := testCandidate(fmt.Sprintf("fastlet-%d", i), fmt.Sprintf("pod-%d", i), fmt.Sprintf("10.0.0.%d", i+1))
		candidate.PoolUID = string(pool.UID)
		candidate.ResourceProfileHash = pool.Spec.SandboxResources.Hash()
		candidate.FastletRevision, candidate.RuntimeProfileHash, candidate.InfraRevision = "old-revision", "old-runtime", "old-infra"
		if i == 3 {
			candidate.FastletRevision, candidate.RuntimeProfileHash, candidate.InfraRevision = "new-revision", "new-runtime", "new-infra"
		}
		registry.candidates = append(registry.candidates, candidate)
		registry.fastlets[candidate.ID] = candidate
		if i < 3 {
			fastlet.createFailures[candidate.PodIP] = capacityRejection()
		}
	}

	_, err := server.CreateSandbox(context.Background(), createRequest("resource-aware-refresh"))
	require.NoError(t, err)
	require.Equal(t, []string{"10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"}, fastlet.createIPs)
	registry.mu.Lock()
	requests := append([]placement.CandidateRequest(nil), registry.requests...)
	registry.mu.Unlock()
	require.Len(t, requests, 2, "the fourth candidate is discovered through one registry refresh")
	for _, request := range requests {
		require.Equal(t, apiv1alpha2.SandboxResourceModeResourceAware, request.ResourceMode)
		require.Equal(t, string(pool.UID), request.PoolUID)
		require.Equal(t, pool.Spec.Runtime, request.RuntimeName)
		require.Equal(t, pool.Spec.SandboxResources.Hash(), request.ResourceProfileHash)
		require.Empty(t, request.FastletRevision)
		require.Empty(t, request.RuntimeProfileHash)
		require.Empty(t, request.InfraRevision)
		require.Equal(t, "250m", request.Demand.CPU.String())
		require.Equal(t, "4Gi", request.Demand.Memory.String())
	}
}

func TestDefiniteRejectionsRefreshCandidatesBeyondInitialTopK(t *testing.T) {
	for _, ambiguous := range []bool{false, true} {
		t.Run(fmt.Sprint("ambiguous=", ambiguous), func(t *testing.T) {
			server, k8sClient, registry, fastlet := newV2Server(t)
			registry.candidates = nil
			fastlet.createFailures = make(map[string]error)
			for i := 0; i < 4; i++ {
				candidate := testCandidate(fmt.Sprintf("fastlet-%d", i), fmt.Sprintf("pod-%d", i), fmt.Sprintf("10.0.0.%d", i+1))
				registry.candidates = append(registry.candidates, candidate)
				registry.fastlets[candidate.ID] = candidate
				if i < 3 {
					fastlet.createFailures[candidate.PodIP] = capacityRejection()
				} else if ambiguous {
					fastlet.createFailures[candidate.PodIP] = errors.New("response lost")
				}
			}
			_, err := server.CreateSandbox(context.Background(), createRequest("refresh"))
			if ambiguous {
				require.Equal(t, codes.Unavailable, status.Code(err))
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, []string{"10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4"}, fastlet.createIPs)
			var persisted apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "refresh"}, &persisted))
			envelope, err := assignment.AssignmentFromAnnotation(&persisted)
			require.NoError(t, err)
			require.Equal(t, int64(4), envelope.Attempt)
			require.Equal(t, int64(4), envelope.RouteGeneration)
			require.Equal(t, int64(1), envelope.InstanceGeneration)
			require.Equal(t, "fastlet-3", envelope.FastletName)
			require.Len(t, registry.feedback, 3+boolToInt(!ambiguous), "each rejection and definite success are fed back exactly once")
			for i := 0; i < 3; i++ {
				require.Equal(t, placement.FastletID(fmt.Sprintf("fastlet-%d", i)), registry.feedback[i].id)
				require.Equal(t, fastletapi.ErrorCapacityRejected, registry.feedback[i].feedback.Code)
			}
			if !ambiguous {
				require.Equal(t, placement.FastletID("fastlet-3"), registry.feedback[3].id)
				require.NotNil(t, registry.feedback[3].feedback.Sandbox)
			}
		})
	}
}

func boolToInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

func capacityRejection() error {
	return &fastletapi.CreateCallError{
		Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
		Failure:     &fastletapi.FastletError{Code: fastletapi.ErrorCapacityRejected, Message: "full", Retryable: true},
	}
}

func TestCandidateRefreshIsBoundedAndRollsBackRejectedIntent(t *testing.T) {
	server, k8sClient, registry, fastlet := newV2Server(t)
	registry.candidates = nil
	for i := 0; i < maxCreateCandidateAttempts+5; i++ {
		candidate := testCandidate(fmt.Sprintf("fastlet-%d", i), fmt.Sprintf("pod-%d", i), fmt.Sprintf("10.0.0.%d", i+1))
		registry.candidates = append(registry.candidates, candidate)
	}
	fastlet.createFailure = capacityRejection()
	_, err := server.CreateSandbox(context.Background(), createRequest("bounded"))
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	require.Len(t, fastlet.createIPs, maxCreateCandidateAttempts)
	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "bounded"}, &persisted))
	require.NotNil(t, persisted.DeletionTimestamp)
	require.Contains(t, persisted.Finalizers, assignment.CleanupFinalizer)
	require.Equal(t, apiv1alpha2.RuntimeState(""), persisted.Status.Runtime.State)
}

func TestCandidateRefreshKeepsAssignmentProfiles(t *testing.T) {
	server, _, registry, fastlet := newV2Server(t)
	for i := 1; i < 5; i++ {
		candidate := testCandidate(fmt.Sprintf("fastlet-%d", i), fmt.Sprintf("pod-%d", i), fmt.Sprintf("10.0.0.%d", i+1))
		if i == 3 {
			candidate.ResourceProfileHash = "different"
		}
		registry.candidates = append(registry.candidates, candidate)
	}
	fastlet.createFailures = map[string]error{"10.0.0.1": capacityRejection(), "10.0.0.2": capacityRejection(), "10.0.0.3": capacityRejection()}
	_, err := server.CreateSandbox(context.Background(), createRequest("profiles"))
	require.NoError(t, err)
	require.Equal(t, []string{"10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.5"}, fastlet.createIPs)
}

func TestPoolRevisionIsFilteredBeforeInitialTopK(t *testing.T) {
	server, k8sClient, registry, fastlet := newV2Server(t)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "pool-a"}, &pool))
	pool.Status.FastletRevision = "current"
	require.NoError(t, k8sClient.Client.Update(context.Background(), &pool))
	registry.candidates = nil
	for i := 0; i < 4; i++ {
		candidate := testCandidate(fmt.Sprintf("fastlet-%d", i), fmt.Sprintf("pod-%d", i), fmt.Sprintf("10.0.0.%d", i+1))
		candidate.FastletRevision = "old"
		if i == 3 {
			candidate.FastletRevision = "current"
		}
		registry.candidates = append(registry.candidates, candidate)
	}
	_, err := server.CreateSandbox(context.Background(), createRequest("revision"))
	require.NoError(t, err)
	require.Equal(t, []string{"10.0.0.4"}, fastlet.createIPs)
}

func (r *fastpathRegistry) GetFastletByID(id placement.FastletID) (placement.FastletInfo, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	value, ok := r.fastlets[id]
	return value, ok
}

func (r *fastpathRegistry) RecordFeedback(id placement.FastletID, feedback placement.LocalFeedback) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.feedback = append(r.feedback, recordedFeedback{id: id, feedback: feedback})
}

func (r *fastpathRegistry) ReserveLocal(id placement.FastletID, _ string, demand placement.ResourceDemand) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.reserve != nil {
		return r.reserve(id, demand)
	}
	return true
}

func (r *fastpathRegistry) ReleaseLocal(placement.FastletID, string, placement.ResourceDemand) {}

type fastpathFastlet struct {
	mu                      sync.Mutex
	beforeCreate            func(*fastletapi.CreateSandboxRequest)
	createFailure           error
	createFailures          map[string]error
	createRequests          []*fastletapi.CreateSandboxRequest
	createIPs               []string
	createPhase             string
	nilCreateReply          bool
	inspectStatus           *fastletapi.SandboxStatus
	inspectError            error
	inspectCalls            int
	diagnostics             *fastletapi.SandboxDiagnosticsResponse
	diagnosticsErr          error
	snapshotErr             error
	snapshotStatus          *fastletapi.SnapshotStatus
	snapshotCreateFn        func(context.Context, *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error)
	snapshotSpecs           []fastletapi.SnapshotSpec
	snapshotInspectErr      error
	snapshotInspectStatuses []*fastletapi.SnapshotStatus
	snapshotInspectCalls    int
	deletedRuntimes         map[string]bool
	deleteCalls             int
	deleteReqs              []*fastletapi.DeleteSandboxRequest
	deleteFn                func(*fastletapi.DeleteSandboxRequest) (*fastletapi.DeleteSandboxResponse, error)
	heartbeatCalls          int
	deleteSnapReqs          []*fastletapi.DeleteSnapshotRequest
	deleteSnapFn            func(*fastletapi.DeleteSnapshotRequest) error
	createSnapFn            func(*fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error)
	inspectSnapFn           func(*fastletapi.InspectSnapshotRequest) (*fastletapi.InspectSnapshotResponse, error)
	invokeResponse          *fastletapi.InvokeHandlerResponse
	invokeFailure           error
	invokeRequests          []*fastletapi.InvokeHandlerRequest
	invokeIPs               []string
}

func (f *fastpathFastlet) CreateSandbox(_ context.Context, fastletIP string, request *fastletapi.CreateSandboxRequest) (*fastletapi.CreateSandboxResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.beforeCreate != nil {
		f.beforeCreate(request)
	}
	delete(f.deletedRuntimes, request.Identity.SandboxUID)
	f.createRequests = append(f.createRequests, request)
	f.createIPs = append(f.createIPs, fastletIP)
	if f.createFailure != nil {
		return &fastletapi.CreateSandboxResponse{Disposition: fastletapi.CreateDispositionFromError(f.createFailure)}, f.createFailure
	}
	if failure := f.createFailures[fastletIP]; failure != nil {
		return &fastletapi.CreateSandboxResponse{Disposition: fastletapi.CreateDispositionFromError(failure)}, failure
	}
	if f.nilCreateReply {
		return nil, nil
	}
	phase := f.createPhase
	if phase == "" {
		phase = "running"
	}
	bindings := make([]fastletapi.ActionBindingStatus, 0, len(request.ActionBindings))
	for _, binding := range request.ActionBindings {
		bindings = append(bindings, fastletapi.ActionBindingStatus{Handler: binding.Handler, State: "Ready"})
	}
	observed := testObservedStatus(request.Identity.SandboxUID, phase, request.SpecGeneration, bindings)
	observed.RuntimeInstanceID = request.Identity.RuntimeInstanceID
	return &fastletapi.CreateSandboxResponse{Disposition: fastletapi.CreateDispositionCreated, Sandbox: observed}, nil
}

func (f *fastpathFastlet) InspectSandbox(_ context.Context, _ string, request *fastletapi.InspectSandboxRequest) (*fastletapi.InspectSandboxResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.inspectCalls++
	if f.inspectError != nil {
		return nil, f.inspectError
	}
	if f.deletedRuntimes[request.Identity.SandboxUID] {
		failure := &fastletapi.FastletError{Code: fastletapi.ErrorNotFound, Message: "sandbox not found"}
		return &fastletapi.InspectSandboxResponse{Error: failure}, failure
	}
	if f.inspectStatus != nil {
		copy := *f.inspectStatus
		return &fastletapi.InspectSandboxResponse{Sandbox: &copy}, nil
	}
	return &fastletapi.InspectSandboxResponse{Sandbox: testObservedStatus(request.Identity.SandboxUID, "running", 1, nil)}, nil
}

func (f *fastpathFastlet) DeleteSandbox(_ context.Context, _ string, request *fastletapi.DeleteSandboxRequest) (*fastletapi.DeleteSandboxResponse, error) {
	f.mu.Lock()
	f.deleteCalls++
	if f.deletedRuntimes == nil {
		f.deletedRuntimes = map[string]bool{}
	}
	if request != nil {
		copied := *request
		f.deleteReqs = append(f.deleteReqs, &copied)
		f.deletedRuntimes[request.Identity.SandboxUID] = true
	}
	fn := f.deleteFn
	f.mu.Unlock()
	if fn != nil {
		return fn(request)
	}
	return &fastletapi.DeleteSandboxResponse{}, nil
}

func (f *fastpathFastlet) CreateSnapshot(ctx context.Context, _ string, request *fastletapi.CreateSnapshotRequest) (*fastletapi.CreateSnapshotResponse, error) {
	f.mu.Lock()
	snapshotErr := f.snapshotErr
	snapshotStatus := f.snapshotStatus
	createFn := f.snapshotCreateFn
	createSnapFn := f.createSnapFn
	f.snapshotSpecs = append(f.snapshotSpecs, request.Snapshot)
	f.mu.Unlock()
	if createFn != nil {
		return createFn(ctx, request)
	}
	if createSnapFn != nil {
		return createSnapFn(request)
	}
	if snapshotErr != nil {
		return &fastletapi.CreateSnapshotResponse{Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects}, snapshotErr
	}
	if snapshotStatus != nil {
		copied := *snapshotStatus
		if copied.SnapshotID == "" {
			copied.SnapshotID = "snap-" + request.Identity.SnapshotUID
		}
		if copied.Mode == "" {
			copied.Mode = fastletapi.NormalizeSnapshotMode(request.Snapshot.Mode)
		}
		return &fastletapi.CreateSnapshotResponse{
			Disposition: fastletapi.CreateDispositionCreated,
			Snapshot:    &copied,
		}, nil
	}
	if request.Snapshot.Kind == fastletapi.SnapshotKindCheckpoint {
		return &fastletapi.CreateSnapshotResponse{
			Disposition: fastletapi.CreateDispositionCreated,
			Snapshot: &fastletapi.SnapshotStatus{
				SnapshotID:      "snap-" + request.Identity.SnapshotUID,
				Phase:           fastletapi.SnapshotPhasePublishing,
				LocalConsumable: true,
				ManifestRef:     "oci://registry.example/checkpoints/" + request.Identity.SnapshotUID + "@sha256:ckpt",
				ArtifactDigest:  "sha256:ckpt",
				SizeBytes:       1024,
			},
		}, nil
	}
	return &fastletapi.CreateSnapshotResponse{
		Disposition: fastletapi.CreateDispositionCreated,
		Snapshot: &fastletapi.SnapshotStatus{
			SnapshotID: "snap-" + request.Identity.SnapshotUID, Phase: fastletapi.SnapshotPhaseSucceeded,
			Mode: fastletapi.NormalizeSnapshotMode(request.Snapshot.Mode),
		},
	}, nil
}

func (f *fastpathFastlet) InspectSnapshot(_ context.Context, _ string, request *fastletapi.InspectSnapshotRequest) (*fastletapi.InspectSnapshotResponse, error) {
	f.mu.Lock()
	f.snapshotInspectCalls++
	inspectSnapFn := f.inspectSnapFn
	if inspectSnapFn != nil {
		f.mu.Unlock()
		return inspectSnapFn(request)
	}
	defer f.mu.Unlock()
	if f.snapshotInspectErr != nil {
		return nil, f.snapshotInspectErr
	}
	if len(f.snapshotInspectStatuses) > 0 {
		next := *f.snapshotInspectStatuses[0]
		if len(f.snapshotInspectStatuses) > 1 {
			f.snapshotInspectStatuses = f.snapshotInspectStatuses[1:]
		}
		if next.SnapshotID == "" {
			next.SnapshotID = "snap-" + request.Identity.SnapshotUID
		}
		return &fastletapi.InspectSnapshotResponse{Snapshot: &next}, nil
	}
	return &fastletapi.InspectSnapshotResponse{Snapshot: &fastletapi.SnapshotStatus{
		SnapshotID: "snap-" + request.Identity.SnapshotUID, Phase: fastletapi.SnapshotPhaseSucceeded,
	}}, nil
}

func (f *fastpathFastlet) DeleteSnapshot(_ context.Context, _ string, request *fastletapi.DeleteSnapshotRequest) (*fastletapi.DeleteSnapshotResponse, error) {
	f.mu.Lock()
	if request != nil {
		copyReq := *request
		f.deleteSnapReqs = append(f.deleteSnapReqs, &copyReq)
	}
	fn := f.deleteSnapFn
	f.mu.Unlock()
	if fn != nil {
		if err := fn(request); err != nil {
			return nil, err
		}
	}
	return &fastletapi.DeleteSnapshotResponse{}, nil
}

func (f *fastpathFastlet) ReconcileBindings(_ context.Context, _ string, request *fastletapi.ReconcileBindingsRequest) (*fastletapi.ReconcileBindingsResponse, error) {
	bindings := make([]fastletapi.ActionBindingStatus, 0, len(request.ActionBindings))
	for _, binding := range request.ActionBindings {
		bindings = append(bindings, fastletapi.ActionBindingStatus{Handler: binding.Handler, State: "Ready"})
	}
	return &fastletapi.ReconcileBindingsResponse{Sandbox: testObservedStatus(request.Identity.SandboxUID, "running", request.SpecGeneration, bindings)}, nil
}

func (f *fastpathFastlet) InvokeHandler(_ context.Context, fastletIP string, request *fastletapi.InvokeHandlerRequest) (*fastletapi.InvokeHandlerResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.invokeRequests = append(f.invokeRequests, request)
	f.invokeIPs = append(f.invokeIPs, fastletIP)
	if f.invokeFailure != nil {
		return nil, f.invokeFailure
	}
	if f.invokeResponse != nil {
		return f.invokeResponse, nil
	}
	return &fastletapi.InvokeHandlerResponse{Status: http.StatusOK, Body: []byte(`{"ok":true}`)}, nil
}

func testObservedStatus(uid, phase string, generation int64, bindings []fastletapi.ActionBindingStatus) *fastletapi.SandboxStatus {
	runtime := fastletapi.RuntimeStateReady
	dataPlane := fastletapi.DataPlaneStateReady
	switch phase {
	case "creating":
		runtime, dataPlane = fastletapi.RuntimeStateCreating, fastletapi.DataPlaneStatePending
	case "infra-pending":
		dataPlane = fastletapi.DataPlaneStatePublishing
	case "infra-unavailable":
		dataPlane = fastletapi.DataPlaneStateUnavailable
	}
	return &fastletapi.SandboxStatus{
		SandboxID: uid, AcceptedGeneration: generation, AppliedGeneration: generation,
		Runtime: fastletapi.RuntimeObservation{State: runtime}, DataPlane: fastletapi.DataPlaneObservation{State: dataPlane},
		ActionBindings: bindings,
	}
}

func (f *fastpathFastlet) SandboxDiagnostics(context.Context, string, *fastletapi.SandboxDiagnosticsRequest) (*fastletapi.SandboxDiagnosticsResponse, error) {
	if f.diagnostics != nil || f.diagnosticsErr != nil {
		return f.diagnostics, f.diagnosticsErr
	}
	return &fastletapi.SandboxDiagnosticsResponse{}, nil
}

type countingUIDClient struct {
	client.Client
	mu          sync.Mutex
	creates     int
	gets        int
	lists       int
	patches     int
	createError error
	createFn    func(context.Context, client.Object, ...client.CreateOption) error
	getError    error
	patchError  error
}

func (c *countingUIDClient) Create(ctx context.Context, object client.Object, options ...client.CreateOption) error {
	c.mu.Lock()
	c.creates++
	createFn := c.createFn
	createErr := c.createError
	if createFn == nil && createErr != nil {
		c.mu.Unlock()
		return createErr
	}
	if sandbox, ok := object.(*apiv1alpha2.Sandbox); ok {
		if sandbox.UID == "" {
			sandbox.UID = types.UID("uid-" + sandbox.Name)
		}
		if sandbox.Generation == 0 {
			sandbox.Generation = 1
		}
	}
	if snapshot, ok := object.(*apiv1alpha2.SandboxSnapshot); ok && snapshot.UID == "" {
		snapshot.UID = types.UID("snapshot-uid-" + snapshot.Name)
	}
	c.mu.Unlock()
	if createFn != nil {
		return createFn(ctx, object, options...)
	}
	return c.Client.Create(ctx, object, options...)
}

func (c *countingUIDClient) Get(ctx context.Context, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
	c.mu.Lock()
	c.gets++
	getErr := c.getError
	c.mu.Unlock()
	if getErr != nil {
		return getErr
	}
	return c.Client.Get(ctx, key, object, options...)
}

func (c *countingUIDClient) List(ctx context.Context, list client.ObjectList, options ...client.ListOption) error {
	c.mu.Lock()
	c.lists++
	c.mu.Unlock()
	return c.Client.List(ctx, list, options...)
}

func (c *countingUIDClient) Patch(ctx context.Context, object client.Object, patch client.Patch, options ...client.PatchOption) error {
	c.mu.Lock()
	c.patches++
	patchError := c.patchError
	c.mu.Unlock()
	if patchError != nil {
		return patchError
	}
	return c.Client.Patch(ctx, object, patch, options...)
}

func (c *countingUIDClient) counts() (int, int, int, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.creates, c.gets, c.lists, c.patches
}

func TestCreateHappyPathUsesOneRemoteWriteAndOneFastletCall(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	response, err := server.CreateSandbox(context.Background(), createRequest("request-a"))
	require.NoError(t, err)
	require.Equal(t, "request-a", response.Sandbox.GetIdentity().GetName())
	require.True(t, response.Sandbox.Ready)
	require.Equal(t, fastpathv2.CreateCompletion_CREATE_COMPLETION_READY, response.Completion)

	creates, gets, lists, patches := k8sClient.counts()
	require.Equal(t, 1, creates)
	require.Zero(t, gets, "Pool lookup is served by the local cache")
	require.Zero(t, lists)
	require.Zero(t, patches)
	fastlet.mu.Lock()
	require.Len(t, fastlet.createRequests, 1)
	require.Equal(t, response.Sandbox.GetIdentity().GetUid(), fastlet.createRequests[0].Identity.SandboxUID)
	require.Equal(t, fastletapi.CreateCompletionReady, fastlet.createRequests[0].Completion)
	fastlet.mu.Unlock()

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "request-a"}, &persisted))
	require.Empty(t, persisted.Status.Placement.FastletName, "Controller projection is asynchronous")
	envelope, err := assignment.AssignmentFromAnnotation(&persisted)
	require.NoError(t, err)
	require.Equal(t, "fastlet-a", envelope.FastletName)
}

func TestCreateResourceAwareSandboxPersistsLimitsAndForwardsResolvedResources(t *testing.T) {
	server, k8sClient, registry, fastlet := newV2Server(t)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "pool-a"}, &pool))
	pool.Spec.SandboxResources = apiv1alpha2.NewResourceAwareSandboxResourceProfile(
		resource.MustParse("1"), resource.MustParse("4Gi"), resource.MustParse("4"), resource.MustParse("2"), 128,
	)
	require.NoError(t, k8sClient.Update(context.Background(), &pool))

	request := createRequest("sized-sandbox")
	request.Resources = &fastpathv2.SandboxResourceRequirements{Limits: &fastpathv2.ComputeResourceProfile{
		Cpu: "2", Memory: "6Gi",
	}}
	response, err := server.CreateSandbox(context.Background(), request)
	require.NoError(t, err)
	require.Equal(t, "2", response.Sandbox.Resources.Limits.Cpu)
	require.Equal(t, "6Gi", response.Sandbox.Resources.Limits.Memory)

	fastlet.mu.Lock()
	require.Len(t, fastlet.createRequests, 1)
	forwarded := fastlet.createRequests[0].Resources
	fastlet.mu.Unlock()
	require.NotNil(t, forwarded)
	require.Equal(t, "500m", forwarded.Requests.CPU)
	require.Equal(t, "3Gi", forwarded.Requests.Memory)
	require.Equal(t, "2", forwarded.Limits.CPU)
	require.Equal(t, "6Gi", forwarded.Limits.Memory)
	require.Equal(t, int64(128), forwarded.Limits.PIDs)

	registry.mu.Lock()
	require.Equal(t, int64(500), registry.requests[0].Demand.CPU.MilliValue())
	expectedMemory := resource.MustParse("3Gi")
	require.Equal(t, expectedMemory.Value(), registry.requests[0].Demand.Memory.Value())
	registry.mu.Unlock()

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sized-sandbox"}, &persisted))
	require.Equal(t, "2", persisted.Spec.Resources.Limits.CPU.String())
	require.Equal(t, "6Gi", persisted.Spec.Resources.Limits.Memory.String())
	require.Equal(t, pool.Spec.SandboxResources.Hash(), persisted.Annotations[assignment.AnnotationResourcePolicyHash])
	require.Equal(t, "500m", persisted.Annotations[assignment.AnnotationResolvedRequestCPU])
	require.Equal(t, "3Gi", persisted.Annotations[assignment.AnnotationResolvedRequestMemory])
	require.Equal(t, "2", persisted.Annotations[assignment.AnnotationResolvedLimitCPU])
	require.Equal(t, "6Gi", persisted.Annotations[assignment.AnnotationResolvedLimitMemory])
}

func TestCreateRejectsPerSandboxResourcesForLegacyPool(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	request := createRequest("legacy-sized")
	request.Resources = &fastpathv2.SandboxResourceRequirements{Limits: &fastpathv2.ComputeResourceProfile{
		Cpu: "1", Memory: "1Gi",
	}}

	_, err := server.CreateSandbox(context.Background(), request)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	creates, _, _, _ := k8sClient.counts()
	require.Zero(t, creates)
	require.Empty(t, fastlet.createRequests)
}

func TestCreateRejectsLimitAboveDerivedSandboxRuntimeBudget(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "pool-a"}, &pool))
	pool.Spec.MaxSandboxesPerPod = 4
	pool.Spec.SandboxResources = apiv1alpha2.NewResourceAwareSandboxResourceProfile(
		resource.MustParse("1"), resource.MustParse("4Gi"), resource.MustParse("4"), resource.MustParse("2"), 128,
	)
	require.NoError(t, k8sClient.Update(context.Background(), &pool))
	request := createRequest("oversized-sandbox")
	request.Resources = &fastpathv2.SandboxResourceRequirements{Limits: &fastpathv2.ComputeResourceProfile{
		Cpu: "2", Memory: "6Gi",
	}}

	_, err := server.CreateSandbox(context.Background(), request)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.Contains(t, err.Error(), "exceed Fastlet Sandbox runtime budget")
	creates, _, _, _ := k8sClient.counts()
	require.Zero(t, creates)
	require.Empty(t, fastlet.createRequests)
}

func TestGetAndListCacheHitsAvoidDurableKubernetesReads(t *testing.T) {
	server, k8sClient, _, _ := newV2Server(t)
	created, err := server.CreateSandbox(context.Background(), createRequest("sandbox-a"))
	require.NoError(t, err)

	_, err = server.GetSandbox(context.Background(), &fastpathv2.GetSandboxRequest{
		Sandbox: expectedReference("sandbox-a", "default"), ExpectedGeneration: created.Generation,
	})
	require.NoError(t, err)
	_, err = server.ListSandboxes(context.Background(), &fastpathv2.ListSandboxesRequest{Namespace: "default"})
	require.NoError(t, err)

	_, gets, lists, _ := k8sClient.counts()
	require.Zero(t, gets)
	require.Zero(t, lists)
}

func TestNameCacheMissFallsBackToOneDurableGet(t *testing.T) {
	server, k8sClient, _, _ := newV2Server(t)
	_, err := server.CreateSandbox(context.Background(), createRequest("sandbox-a"))
	require.NoError(t, err)
	emptyCache := fake.NewClientBuilder().WithScheme(k8sClient.Client.Scheme()).Build()
	server.RouteCache = emptyCache

	_, err = server.GetSandbox(context.Background(), &fastpathv2.GetSandboxRequest{
		Sandbox: expectedReference("sandbox-a", "default"),
	})
	require.NoError(t, err)
	_, gets, lists, _ := k8sClient.counts()
	require.Equal(t, 1, gets)
	require.Zero(t, lists)
}

func TestCreateCompletionRuntimeReadyIsForwarded(t *testing.T) {
	server, _, _, fastlet := newV2Server(t)
	request := createRequest("runtime-ready")
	request.Completion = fastpathv2.CreateCompletion_CREATE_COMPLETION_RUNTIME_READY
	fastlet.createPhase = "infra-pending"
	response, err := server.CreateSandbox(context.Background(), request)
	require.NoError(t, err)
	require.False(t, response.Sandbox.Ready)
	require.Equal(t, fastpathv2.CreateCompletion_CREATE_COMPLETION_RUNTIME_READY, response.Completion)
	fastlet.mu.Lock()
	require.Equal(t, fastletapi.CreateCompletionRuntimeReady, fastlet.createRequests[0].Completion)
	fastlet.mu.Unlock()
}

func TestCreateCompletionRejectsUnknownEnum(t *testing.T) {
	server, _, _, fastlet := newV2Server(t)
	request := createRequest("invalid-completion")
	request.Completion = fastpathv2.CreateCompletion(99)
	_, err := server.CreateSandbox(context.Background(), request)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.Empty(t, fastlet.createRequests)
}

func TestCreateNilFastletReplyIsProtocolFailureWithoutNilFormatting(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	fastlet.nilCreateReply = true
	_, err := server.CreateSandbox(context.Background(), createRequest("nil-reply"))
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.NotContains(t, err.Error(), "<nil>")
	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "nil-reply"}, &persisted))
}

func TestCreateRetryUsesSameCRDAndRuntimeIdentity(t *testing.T) {
	server, _, _, fastlet := newV2Server(t)
	first, err := server.CreateSandbox(context.Background(), createRequest("request-a"))
	require.NoError(t, err)
	second, err := server.CreateSandbox(context.Background(), createRequest("request-a"))
	require.NoError(t, err)
	require.Equal(t, first.Sandbox.GetIdentity().GetUid(), second.Sandbox.GetIdentity().GetUid())
	fastlet.mu.Lock()
	require.Equal(t, fastlet.createRequests[0].Identity.RuntimeInstanceID, fastlet.createRequests[1].Identity.RuntimeInstanceID)
	fastlet.mu.Unlock()

	conflict := createRequest("request-a")
	conflict.Image = "ubuntu:24.04"
	_, err = server.CreateSandbox(context.Background(), conflict)
	require.Equal(t, codes.AlreadyExists, status.Code(err))
}

func TestNoCandidateAndExplicitRejection(t *testing.T) {
	server, k8sClient, registry, fastlet := newV2Server(t)
	registry.candidates = nil
	_, err := server.CreateSandbox(context.Background(), createRequest("no-candidate"))
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	creates, _, _, _ := k8sClient.counts()
	require.Equal(t, 0, creates)
	var pending apiv1alpha2.Sandbox
	require.True(t, apierrors.IsNotFound(k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "no-candidate"}, &pending)))

	registry.candidates = []placement.FastletInfo{testCandidate("fastlet-a", "pod-a", "10.0.0.1")}
	fastlet.createFailure = &fastletapi.CreateCallError{Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects, Failure: &fastletapi.FastletError{Code: fastletapi.ErrorCapacityRejected, Message: "full", Retryable: true}}
	_, err = server.CreateSandbox(context.Background(), createRequest("rejected"))
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "rejected"}, &persisted))
	require.NotNil(t, persisted.DeletionTimestamp)
	require.Contains(t, persisted.Finalizers, assignment.CleanupFinalizer)
	require.Equal(t, apiv1alpha2.RuntimeState(""), persisted.Status.Runtime.State)
}

func TestIdempotentRetryAssignsPreexistingUnassignedIntent(t *testing.T) {
	server, k8sClient, registry, _ := newV2Server(t)
	request := createRequest("pending-retry")
	createSpecHash, err := CreateSpecHash(request)
	require.NoError(t, err)
	persistedIntent := newSandboxCRD(request, nil, nil, nil, nil, createSpecHash)
	require.NoError(t, k8sClient.Create(context.Background(), persistedIntent))

	candidate := testCandidate("fastlet-b", "pod-b", "10.0.0.2")
	registry.candidates = []placement.FastletInfo{candidate}
	registry.fastlets[candidate.ID] = candidate
	response, err := server.CreateSandbox(context.Background(), request)
	require.NoError(t, err)
	require.Equal(t, "pending-retry", response.Sandbox.GetIdentity().GetName())

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: request.RequestId}, &persisted))
	envelope, err := assignment.AssignmentFromAnnotation(&persisted)
	require.NoError(t, err)
	require.NotNil(t, envelope)
	require.Equal(t, candidate.PodName, envelope.FastletName)
}

func TestCreateReplayAfterReleaseKeepsAdvancedFences(t *testing.T) {
	server, k8sClient, _, _ := newV2Server(t)
	ctx := context.Background()
	request := createRequest("replay-after-release")
	_, err := server.CreateSandbox(ctx, request)
	require.NoError(t, err)
	key := types.NamespacedName{Namespace: "default", Name: request.RequestId}
	projected, err := assignment.ProjectAssignmentToStatus(ctx, k8sClient, key)
	require.NoError(t, err)
	released, err := server.Orchestrator.ClearAssignment(ctx, projected, true)
	require.NoError(t, err)
	require.Equal(t, int64(2), released.Status.Runtime.Generation)

	_, err = server.CreateSandbox(ctx, request)
	require.NoError(t, err)

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Client.Get(ctx, key, &persisted))
	envelope, err := assignment.AssignmentFromAnnotation(&persisted)
	require.NoError(t, err)
	require.NotNil(t, envelope)
	require.Equal(t, released.Status.Runtime.Generation, envelope.InstanceGeneration)
	require.Equal(t, released.Status.Placement.Attempt+1, envelope.Attempt)
	require.Equal(t, released.Status.DataPlane.RouteGeneration, envelope.RouteGeneration)
}

func TestCreateReplayDoesNotAssignReleasingOrExpiredSandbox(t *testing.T) {
	for _, test := range []struct {
		name    string
		release func(*testing.T, *Server, *countingUIDClient, *apiv1alpha2.Sandbox)
		code    codes.Code
	}{
		{"status fences not advanced yet", func(t *testing.T, _ *Server, k8sClient *countingUIDClient, sandbox *apiv1alpha2.Sandbox) {
			envelope, err := assignment.AssignmentFromAnnotation(sandbox)
			require.NoError(t, err)
			_, _, err = assignment.RemoveAssignmentAnnotation(context.Background(), k8sClient, client.ObjectKeyFromObject(sandbox), *envelope)
			require.NoError(t, err)
		}, codes.Unavailable},
		{"expired", func(t *testing.T, server *Server, k8sClient *countingUIDClient, sandbox *apiv1alpha2.Sandbox) {
			released, err := server.Orchestrator.ClearAssignment(context.Background(), sandbox, false)
			require.NoError(t, err)
			released.Spec.ExpireTime = &metav1.Time{Time: time.Now().Add(-time.Minute)}
			require.NoError(t, k8sClient.Update(context.Background(), released))
		}, codes.FailedPrecondition},
	} {
		t.Run(test.name, func(t *testing.T) {
			server, k8sClient, _, _ := newV2Server(t)
			ctx := context.Background()
			request := createRequest("replay-refused")
			_, err := server.CreateSandbox(ctx, request)
			require.NoError(t, err)
			key := types.NamespacedName{Namespace: "default", Name: request.RequestId}
			projected, err := assignment.ProjectAssignmentToStatus(ctx, k8sClient, key)
			require.NoError(t, err)
			test.release(t, server, k8sClient, projected)

			_, err = server.CreateSandbox(ctx, request)
			require.Equal(t, test.code, status.Code(err), "%v", err)

			var persisted apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Client.Get(ctx, key, &persisted))
			require.Empty(t, persisted.Annotations[assignment.AnnotationAssignment])
		})
	}
}

func TestExplicitRejectionCASesToSecondCandidate(t *testing.T) {
	server, k8sClient, registry, fastlet := newV2Server(t)
	second := testCandidate("fastlet-b", "pod-b", "10.0.0.2")
	registry.candidates = append(registry.candidates, second)
	registry.fastlets[second.ID] = second
	fastlet.createFailures = map[string]error{"10.0.0.1": &fastletapi.CreateCallError{
		Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
		Failure:     &fastletapi.FastletError{Code: fastletapi.ErrorCapacityRejected, Message: "full", Retryable: true},
	}}

	_, err := server.CreateSandbox(context.Background(), createRequest("request-a"))
	require.NoError(t, err)
	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "request-a"}, &persisted))
	envelope, err := assignment.AssignmentFromAnnotation(&persisted)
	require.NoError(t, err)
	require.Equal(t, "fastlet-b", envelope.FastletName)
	require.Equal(t, int64(2), envelope.Attempt)
	require.Equal(t, int64(2), envelope.RouteGeneration)
}

func TestCreateSandboxRecordsTopKRetryStagesOnCallerTrace(t *testing.T) {
	spans := observabilitytest.Install(t)
	server, _, registry, fastlet := newV2Server(t)
	second := testCandidate("fastlet-b", "pod-b", "10.0.0.2")
	registry.candidates = append(registry.candidates, second)
	registry.fastlets[second.ID] = second
	fastlet.createFailures = map[string]error{"10.0.0.1": &fastletapi.CreateCallError{
		Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
		Failure:     &fastletapi.FastletError{Code: fastletapi.ErrorCapacityRejected, Message: "full", Retryable: true},
	}}
	// Stands in for the span the gRPC interceptor owns in production.
	ctx, rpc := observability.Start(t.Context(), "grpc.server /fastpath.v2.FastPathService/CreateSandbox")
	defer rpc.End()

	_, err := server.CreateSandbox(ctx, createRequest("request-a"))
	require.NoError(t, err)

	for name, count := range map[string]int{
		"fastpath.create.crd_create": 1, "fastpath.create.assignment_cas": 1,
	} {
		matched := spans.Named(name)
		require.Len(t, matched, count, name)
		for _, span := range matched {
			require.Equal(t, rpc.SpanContext().TraceID(), span.SpanContext().TraceID(), name)
			require.Equal(t, rpc.SpanContext().SpanID(), span.Parent().SpanID(), name)
		}
	}
	require.Empty(t, spans.Named("fastpath.create.candidate_selection"), "sub-millisecond candidate selection stays metrics-only")
	require.Empty(t, spans.Named("fastpath.create.fastlet_create"), "fastlet_create is a 1:1 wrapper around fastlet.client and should not duplicate spans")
	require.Len(t, spans.Named("fastpath.create.rollback"), 0, "a successful retry never rolls the intent back")
}

func TestFallbackCASConflictAbortsBeforeCallingSecondCandidate(t *testing.T) {
	server, k8sClient, registry, fastlet := newV2Server(t)
	second := testCandidate("fastlet-b", "pod-b", "10.0.0.2")
	registry.candidates = append(registry.candidates, second)
	registry.fastlets[second.ID] = second
	fastlet.createFailures = map[string]error{"10.0.0.1": &fastletapi.CreateCallError{
		Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
		Failure:     &fastletapi.FastletError{Code: fastletapi.ErrorCapacityRejected, Message: "full", Retryable: true},
	}}
	k8sClient.patchError = apierrors.NewConflict(schema.GroupResource{Group: apiv1alpha2.GroupVersion.Group, Resource: "sandboxes"}, "request-a", errors.New("assignment changed"))

	_, err := server.CreateSandbox(context.Background(), createRequest("request-a"))
	require.Equal(t, codes.Aborted, status.Code(err))
	fastlet.mu.Lock()
	require.Equal(t, []string{"10.0.0.1"}, fastlet.createIPs)
	fastlet.mu.Unlock()

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "request-a"}, &persisted))
	envelope, err := assignment.AssignmentFromAnnotation(&persisted)
	require.NoError(t, err)
	require.Equal(t, "fastlet-a", envelope.FastletName)
}

func TestExistingIntentExplicitRejectionIsNeverDeleted(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	fastlet.createFailure = errors.New("transport response lost")
	_, err := server.CreateSandbox(context.Background(), createRequest("existing-intent"))
	require.Equal(t, codes.Unavailable, status.Code(err))

	fastlet.createFailure = &fastletapi.CreateCallError{
		Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
		Failure:     &fastletapi.FastletError{Code: fastletapi.ErrorCapacityRejected, Message: "still full", Retryable: true},
	}
	_, err = server.CreateSandbox(context.Background(), createRequest("existing-intent"))
	require.Equal(t, codes.Unavailable, status.Code(err))

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "existing-intent"}, &persisted))
}

func TestNewIntentLocalReservationConflictRollsBackBeforeReturningFailure(t *testing.T) {
	server, k8sClient, registry, fastlet := newV2Server(t)
	second := testCandidate("fastlet-b", "pod-b", "10.0.0.2")
	registry.candidates = append(registry.candidates, second)
	registry.fastlets[second.ID] = second
	registry.reserve = func(placement.FastletID, placement.ResourceDemand) bool { return false }

	request := createRequest("local-conflict")
	_, err := server.CreateSandbox(context.Background(), request)
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	require.Empty(t, fastlet.createIPs)

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: request.RequestId}, &persisted))
	require.NotNil(t, persisted.DeletionTimestamp)
	require.Contains(t, persisted.Finalizers, assignment.CleanupFinalizer)
	require.Equal(t, apiv1alpha2.RuntimeState(""), persisted.Status.Runtime.State)
}

func TestConcurrentIdempotentCreatesNeverMoveAssignmentOnLocalConflict(t *testing.T) {
	server, k8sClient, registry, fastlet := newV2Server(t)
	secondCandidate := testCandidate("fastlet-b", "pod-b", "10.0.0.2")
	registry.candidates = append(registry.candidates, secondCandidate)
	registry.fastlets[secondCandidate.ID] = secondCandidate
	var reservations atomic.Int32
	registry.reserve = func(placement.FastletID, placement.ResourceDemand) bool {
		return reservations.Add(1) == 1
	}
	firstReachedFastlet := make(chan struct{})
	releaseFirst := make(chan struct{})
	fastlet.beforeCreate = func(*fastletapi.CreateSandboxRequest) {
		close(firstReachedFastlet)
		<-releaseFirst
	}

	request := createRequest("concurrent-idempotent")
	firstResult := make(chan error, 1)
	go func() {
		_, err := server.CreateSandbox(context.Background(), request)
		firstResult <- err
	}()
	select {
	case <-firstReachedFastlet:
	case <-time.After(2 * time.Second):
		t.Fatal("first Create did not reach the assigned Fastlet")
	}

	_, secondErr := server.CreateSandbox(context.Background(), createRequest("concurrent-idempotent"))
	require.Equal(t, codes.Unavailable, status.Code(secondErr))
	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: request.RequestId}, &persisted),
		"an idempotent replay must not roll back the first call's intent")
	require.Nil(t, persisted.DeletionTimestamp)
	close(releaseFirst)
	require.NoError(t, <-firstResult)

	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: request.RequestId}, &persisted))
	envelope, err := assignment.AssignmentFromAnnotation(&persisted)
	require.NoError(t, err)
	require.Equal(t, "fastlet-a", envelope.FastletName)
	require.Equal(t, int64(1), envelope.Attempt)
	require.Equal(t, []string{"10.0.0.1"}, fastlet.createIPs)
}

func TestAmbiguousFailureNeverReassigns(t *testing.T) {
	server, k8sClient, registry, fastlet := newV2Server(t)
	second := testCandidate("fastlet-b", "pod-b", "10.0.0.2")
	registry.candidates = append(registry.candidates, second)
	registry.fastlets[second.ID] = second
	fastlet.createFailure = errors.New("transport response lost")
	_, err := server.CreateSandbox(context.Background(), createRequest("request-a"))
	require.Equal(t, codes.Unavailable, status.Code(err))
	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "request-a"}, &persisted))
	envelope, err := assignment.AssignmentFromAnnotation(&persisted)
	require.NoError(t, err)
	require.Equal(t, "fastlet-a", envelope.FastletName)
}

func TestOrderedActionBindingsCreateAndAtomicReplace(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	request := createRequest("action-sandbox")
	request.ActionBindings = []*fastpathv2.ActionBinding{
		{Handler: "audit", Input: `{"z":1,"a":2}`},
		{Handler: "egress", Input: `{"allow":["example.com"]}`},
	}
	created, err := server.CreateSandbox(context.Background(), request)
	require.NoError(t, err)
	fastlet.mu.Lock()
	require.Equal(t, []string{"audit", "egress"}, []string{fastlet.createRequests[0].ActionBindings[0].Handler, fastlet.createRequests[0].ActionBindings[1].Handler})
	require.Equal(t, `{"z":1,"a":2}`, fastlet.createRequests[0].ActionBindings[0].Input)
	fastlet.mu.Unlock()

	updated, err := server.UpdateSandbox(context.Background(), &fastpathv2.UpdateSandboxRequest{
		Sandbox: expectedReference(created.Sandbox.GetIdentity().GetName(), "default"), ExpectedGeneration: created.Generation,
		Update: &fastpathv2.UpdateSandboxRequest_ActionBindings{ActionBindings: &fastpathv2.ReplaceActionBindings{Items: []*fastpathv2.ActionBinding{
			{Handler: "egress", Input: `{"allow":[]}`},
		}}},
	})
	require.NoError(t, err)
	require.NotZero(t, updated.CommittedGeneration)
	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "action-sandbox"}, &persisted))
	require.Len(t, persisted.Spec.ActionBindings, 1)
	require.Equal(t, "egress", persisted.Spec.ActionBindings[0].Handler)
}

func TestCreateRejectsUndeclaredOrDuplicateActionBindings(t *testing.T) {
	server, _, _, _ := newV2Server(t)
	undeclared := createRequest("undeclared")
	undeclared.ActionBindings = []*fastpathv2.ActionBinding{{Handler: "missing", Input: `{}`}}
	_, err := server.CreateSandbox(context.Background(), undeclared)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	duplicate := createRequest("duplicate")
	duplicate.ActionBindings = []*fastpathv2.ActionBinding{{Handler: "egress", Input: `{}`}, {Handler: "egress", Input: `null`}}
	_, err = server.CreateSandbox(context.Background(), duplicate)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestGetUsesLiveFastletStateAndGenerationFence(t *testing.T) {
	server, _, _, fastlet := newV2Server(t)
	created, err := server.CreateSandbox(context.Background(), createRequest("sandbox-a"))
	require.NoError(t, err)
	fastlet.inspectStatus = testObservedStatus(created.Sandbox.GetIdentity().GetUid(), "infra-pending", created.Generation, nil)
	response, err := server.GetSandbox(context.Background(), &fastpathv2.GetSandboxRequest{
		Sandbox: expectedReference("sandbox-a", "default"), ExpectedGeneration: created.Generation,
	})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_READY, response.Sandbox.Runtime.State)
	require.Equal(t, fastpathv2.DataPlaneState_DATA_PLANE_STATE_PUBLISHING, response.Sandbox.DataPlane.State)
	require.False(t, response.Sandbox.Ready)

	_, err = server.GetSandbox(context.Background(), &fastpathv2.GetSandboxRequest{Sandbox: expectedReference("sandbox-a", "default"), ExpectedGeneration: created.Generation + 1})
	require.Equal(t, codes.Aborted, status.Code(err))
}

func TestSandboxReferenceExpectedUIDFencesAllMutatingAndRoutingAPIs(t *testing.T) {
	server, _, _, _ := newV2Server(t)
	created, err := server.CreateSandbox(context.Background(), createRequest("sandbox-a"))
	require.NoError(t, err)
	wrong := &fastpathv2.SandboxReference{
		NamespacedName: &fastpathv2.NamespacedName{Namespace: "default", Name: "sandbox-a"},
		ExpectedUid:    "replacement-uid",
	}

	_, err = server.GetSandbox(context.Background(), &fastpathv2.GetSandboxRequest{Sandbox: wrong})
	require.Equal(t, codes.Aborted, status.Code(err))
	_, err = server.UpdateSandbox(context.Background(), &fastpathv2.UpdateSandboxRequest{
		Sandbox: wrong, ExpectedGeneration: created.Generation,
		Update: &fastpathv2.UpdateSandboxRequest_ExpiresAtUnixSeconds{ExpiresAtUnixSeconds: time.Now().Add(time.Hour).Unix()},
	})
	require.Equal(t, codes.Aborted, status.Code(err))
	_, err = server.ResolveEndpoint(context.Background(), &fastpathv2.ResolveEndpointRequest{
		Sandbox: wrong, Target: &fastpathv2.EndpointTarget{Target: &fastpathv2.EndpointTarget_Port{Port: 8080}},
	})
	require.Equal(t, codes.Aborted, status.Code(err))
	_, err = server.DeleteSandbox(context.Background(), &fastpathv2.DeleteRequest{Sandbox: wrong})
	require.Equal(t, codes.Aborted, status.Code(err))
}

func TestUpdateSandboxResetRevisionIsMonotonic(t *testing.T) {
	server, k8sClient, _, _ := newV2Server(t)
	ctx := t.Context()
	key := client.ObjectKey{Namespace: "default", Name: "sandbox-a"}
	_, err := server.CreateSandbox(ctx, createRequest(key.Name))
	require.NoError(t, err)

	const first = "2026-12-20T12:00:00.000000001Z"
	const second = "2026-12-20T12:00:00.000000002Z"
	for _, step := range []struct{ revision, want string }{
		{first, first},
		{second, second},
		{"2026-12-20T07:00:00.000000002-05:00", second},
		{"2026-12-20T13:00:00.000000001+01:00", second},
		{first, second},
	} {
		_, err := server.UpdateSandbox(ctx, &fastpathv2.UpdateSandboxRequest{
			Sandbox: expectedReference(key.Name, key.Namespace),
			Update:  &fastpathv2.UpdateSandboxRequest_ResetRevision{ResetRevision: step.revision},
		})
		require.NoError(t, err)
		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(ctx, key, &persisted))
		require.NotNil(t, persisted.Spec.ResetRevision)
		require.Equal(t, step.want, persisted.Spec.ResetRevision.UTC().Format(time.RFC3339Nano), step.revision)
	}
}

func TestUpdateSandboxKeepsNewerResetRevisionOnConflict(t *testing.T) {
	server, k8sClient, _, _ := newV2Server(t)
	ctx := t.Context()
	key := client.ObjectKey{Namespace: "default", Name: "sandbox-a"}
	_, err := server.CreateSandbox(ctx, createRequest(key.Name))
	require.NoError(t, err)
	var stale apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(ctx, key, &stale))

	const newer = "2026-12-20T12:00:01Z"
	_, err = server.UpdateSandbox(ctx, &fastpathv2.UpdateSandboxRequest{
		Sandbox: expectedReference(key.Name, key.Namespace),
		Update:  &fastpathv2.UpdateSandboxRequest_ResetRevision{ResetRevision: newer},
	})
	require.NoError(t, err)

	// A cache hit at the original resource version forces a conflict on the first write.
	server.RouteCache = fake.NewClientBuilder().WithScheme(k8sClient.Scheme()).WithObjects(&stale).Build()
	_, getsBefore, _, _ := k8sClient.counts()
	_, err = server.UpdateSandbox(ctx, &fastpathv2.UpdateSandboxRequest{
		Sandbox:        expectedReference(key.Name, key.Namespace),
		Update:         &fastpathv2.UpdateSandboxRequest_ResetRevision{ResetRevision: "2026-12-20T12:00:00Z"},
		MetadataUpsert: map[string]string{"team": "runtime"},
	})
	require.NoError(t, err)
	_, getsAfter, _, _ := k8sClient.counts()
	require.Greater(t, getsAfter, getsBefore, "retry must read the latest Sandbox")

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(ctx, key, &persisted))
	require.NotNil(t, persisted.Spec.ResetRevision)
	require.Equal(t, newer, persisted.Spec.ResetRevision.UTC().Format(time.RFC3339Nano))
	require.Equal(t, "runtime", persisted.Labels[metadataLabelKey("team")])
}

func TestMetadataUpdateDoesNotChangeSpecGeneration(t *testing.T) {
	server, k8sClient, _, _ := newV2Server(t)
	created, err := server.CreateSandbox(context.Background(), createRequest("sandbox-a"))
	require.NoError(t, err)
	updated, err := server.UpdateSandbox(context.Background(), &fastpathv2.UpdateSandboxRequest{
		Sandbox: expectedReference("sandbox-a", "default"), ExpectedGeneration: created.Generation,
		MetadataUpsert: map[string]string{"team": "runtime"},
	})
	require.NoError(t, err)
	require.Equal(t, created.Generation, updated.CommittedGeneration)
	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sandbox-a"}, &persisted))
	require.Equal(t, "runtime", persisted.Labels[metadataLabelKey("team")])
}

func TestGetPoolCacheMissFallsBackToAPIReader(t *testing.T) {
	server, k8sClient, _, _ := newV2Server(t)
	emptyCache := fake.NewClientBuilder().WithScheme(k8sClient.Client.Scheme()).Build()
	server.RouteCache = emptyCache
	pool, err := server.GetPool(context.Background(), &fastpathv2.GetPoolRequest{Namespace: "default", PoolName: "pool-a"})
	require.NoError(t, err)
	require.Equal(t, "pool-a", pool.Name)
	_, gets, _, _ := k8sClient.counts()
	require.Equal(t, 1, gets)
}

func TestDeleteOnlyCommitsDesiredState(t *testing.T) {
	server, k8sClient, _, _ := newV2Server(t)
	created, err := server.CreateSandbox(context.Background(), createRequest("sandbox-a"))
	require.NoError(t, err)
	var sandbox apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sandbox-a"}, &sandbox))
	sandbox.Finalizers = []string{"sandbox.fast.io/cleanup"}
	require.NoError(t, k8sClient.Client.Update(context.Background(), &sandbox))
	deleted, err := server.DeleteSandbox(context.Background(), &fastpathv2.DeleteRequest{Sandbox: &fastpathv2.SandboxReference{
		NamespacedName: &fastpathv2.NamespacedName{Name: created.Sandbox.GetIdentity().GetName(), Namespace: "default"},
		ExpectedUid:    created.Sandbox.GetIdentity().GetUid(),
	}})
	require.NoError(t, err)
	require.NotNil(t, deleted)
	require.NoError(t, k8sClient.Client.Get(context.Background(), client.ObjectKeyFromObject(&sandbox), &sandbox))
	require.NotNil(t, sandbox.DeletionTimestamp)
}

func TestGetAndListPoolsExposeCapabilitiesWithoutRegistryProjection(t *testing.T) {
	server, _, _, _ := newV2Server(t)
	info, err := server.GetPool(context.Background(), &fastpathv2.GetPoolRequest{Namespace: "default", PoolName: "pool-a"})
	require.NoError(t, err)
	require.Equal(t, "container", info.Runtime)
	require.Equal(t, "500m", info.SandboxCpu)
	require.Equal(t, fastpathv2.SandboxResourceMode_SANDBOX_RESOURCE_MODE_LEGACY_SLOT, info.SandboxResourceProfile.Mode)
	require.Nil(t, info.SandboxResourceProfile.Requests)
	require.Equal(t, "500m", info.SandboxResourceProfile.Limits.Cpu)
	require.Equal(t, "512Mi", info.SandboxResourceProfile.Limits.Memory)
	require.Equal(t, int64(128), info.SandboxResourceProfile.Pids)
	require.Equal(t, int32(2), info.ReadyFastlets)
	require.Equal(t, "execd", info.Components[0].Name)
	require.Equal(t, uint32(44772), info.Components[0].Port)
	require.Equal(t, "alpine:latest", info.WarmImages[0].Image)

	listed, err := server.ListPools(context.Background(), &fastpathv2.ListPoolsRequest{Namespace: "default"})
	require.NoError(t, err)
	require.Len(t, listed.Items, 1)
}

func TestPoolInfoExposesResourceAwareRequestsAndLimits(t *testing.T) {
	pool := discoveryPool("pool-aware", "default")
	pool.Spec.SandboxResources = apiv1alpha2.NewResourceAwareSandboxResourceProfile(
		resource.MustParse("2"), resource.MustParse("10Gi"), resource.MustParse("2"), resource.MustParse("2"), 256,
	)

	info := poolInfo(pool)
	require.Equal(t, "2", info.SandboxCpu)
	require.Equal(t, "10Gi", info.SandboxMemory)
	require.Equal(t, fastpathv2.SandboxResourceMode_SANDBOX_RESOURCE_MODE_RESOURCE_AWARE, info.SandboxResourceProfile.Mode)
	require.Equal(t, "1", info.SandboxResourceProfile.Requests.Cpu)
	require.Equal(t, "5Gi", info.SandboxResourceProfile.Requests.Memory)
	require.Equal(t, "2", info.SandboxResourceProfile.Limits.Cpu)
	require.Equal(t, "10Gi", info.SandboxResourceProfile.Limits.Memory)
	require.Equal(t, "2", info.SandboxResourceProfile.OvercommitRatio.Cpu)
	require.Equal(t, "2", info.SandboxResourceProfile.OvercommitRatio.Memory)
	require.Equal(t, int64(256), info.SandboxResourceProfile.Pids)
}

func TestGetSandboxDiagnosticsAfterPause(t *testing.T) {
	server, _, _, fastlet := newV2Server(t)
	fastlet.createSnapFn = succeededCheckpointFn("sandbox-a")
	ctx := t.Context()
	ref := expectedReference("sandbox-a", "default")
	_, err := server.CreateSandbox(ctx, createRequest("sandbox-a"))
	require.NoError(t, err)
	_, err = server.PauseSandbox(ctx, &fastpathv2.PauseSandboxRequest{Sandbox: ref})
	require.NoError(t, err)
	got, err := server.GetSandbox(ctx, &fastpathv2.GetSandboxRequest{Sandbox: ref})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_PAUSED, got.Sandbox.GetRuntime().GetState())
	require.NotEmpty(t, got.Sandbox.GetCheckpoint().GetCheckpointId())

	diagnostics, err := server.GetSandboxDiagnostics(ctx, &fastpathv2.SandboxDiagnosticsRequest{SandboxName: "sandbox-a", Namespace: "default"})
	require.NoError(t, err)
	require.Equal(t, "unassigned", diagnostics.AssignmentState)
	require.False(t, diagnostics.FastletReachable)
	require.Equal(t, "Sandbox has no durable assignment", diagnostics.FastletError)
	require.Empty(t, diagnostics.Events)
	require.NotNil(t, diagnostics.Sandbox)
	require.Equal(t, got.Sandbox.GetIdentity().GetUid(), diagnostics.Sandbox.GetIdentity().GetUid())
	require.Equal(t, got.Sandbox.GetRuntime().GetState(), diagnostics.Sandbox.GetRuntime().GetState())
	require.Equal(t, got.Sandbox.GetCheckpoint().GetCheckpointId(), diagnostics.Sandbox.GetCheckpoint().GetCheckpointId())
	require.False(t, diagnostics.Sandbox.GetReady())
}

func TestGetSandboxDiagnosticsUsesAnnotationAndDegrades(t *testing.T) {
	server, _, _, fastlet := newV2Server(t)
	created, err := server.CreateSandbox(context.Background(), createRequest("sandbox-a"))
	require.NoError(t, err)
	fastlet.diagnostics = &fastletapi.SandboxDiagnosticsResponse{
		Sandbox: testObservedStatus(created.Sandbox.GetIdentity().GetUid(), "running", created.Generation, nil),
		Events:  []fastletapi.SandboxDiagnosticEvent{{Timestamp: metav1.Now().Time, Level: "info", Source: "runtime", Phase: "running", Message: "ready"}},
	}
	diagnostics, err := server.GetSandboxDiagnostics(context.Background(), &fastpathv2.SandboxDiagnosticsRequest{SandboxName: "sandbox-a", Namespace: "default"})
	require.NoError(t, err)
	require.True(t, diagnostics.FastletReachable)
	require.Equal(t, "status-projection-pending", diagnostics.AssignmentState)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_READY, diagnostics.Sandbox.GetRuntime().GetState())
	require.Equal(t, "ready", diagnostics.Events[0].Message)

	fastlet.diagnostics, fastlet.diagnosticsErr = nil, errors.New("connection refused")
	diagnostics, err = server.GetSandboxDiagnostics(context.Background(), &fastpathv2.SandboxDiagnosticsRequest{SandboxName: "sandbox-a", Namespace: "default"})
	require.NoError(t, err)
	require.False(t, diagnostics.FastletReachable)
	require.Contains(t, diagnostics.FastletError, "connection refused")
	require.Empty(t, diagnostics.Events)
}

func newV2Server(t *testing.T) (*Server, *countingUIDClient, *fastpathRegistry, *fastpathFastlet) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	pool := discoveryPool("pool-a", "default")
	baseClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&apiv1alpha2.Sandbox{}).WithObjects(pool).Build()
	k8sClient := &countingUIDClient{Client: baseClient}
	candidate := testCandidate("fastlet-a", "pod-a", "10.0.0.1")
	registry := &fastpathRegistry{candidates: []placement.FastletInfo{candidate}, fastlets: map[placement.FastletID]placement.FastletInfo{candidate.ID: candidate}}
	fastlet := &fastpathFastlet{}
	orchestrator := &orchestration.Orchestrator{Client: k8sClient, Registry: registry, FastletClient: fastlet}
	return &Server{K8sClient: k8sClient, RouteCache: baseClient, Orchestrator: orchestrator, DiagnosticsClient: fastlet, VolumeClaimTracker: NewVolumeClaimTracker()}, k8sClient, registry, fastlet
}

func discoveryPool(name, namespace string) *apiv1alpha2.SandboxPool {
	return &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Runtime: apiv1alpha2.RuntimeContainer, Capacity: apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 1}, MaxSandboxesPerPod: 8,
			SandboxResources: apiv1alpha2.NewLegacySandboxResourceProfile(resource.MustParse("500m"), resource.MustParse("512Mi"), 128),
			ActionHandlers:   []apiv1alpha2.ActionHandler{{Name: "audit", TargetHTTPPort: 18081}, {Name: "egress", TargetHTTPPort: 18080}},
			InfraComponents: []apiv1alpha2.InfraComponent{{
				Name: "execd", Endpoint: apiv1alpha2.InfraEndpoint{Protocol: "HTTP", Port: 44772},
				Process: apiv1alpha2.InfraProcess{HealthCheck: apiv1alpha2.InfraHealthCheck{HTTPGet: &apiv1alpha2.InfraHTTPGet{Path: "/health"}}},
			}},
		},
		Status: apiv1alpha2.SandboxPoolStatus{
			CurrentPods: 3, ReadyPods: 2, IdleFastlets: 1, InfraRevision: "sha256:infra", PreparedFastlets: 2,
			WarmImages: []apiv1alpha2.WarmImageStatus{{Image: "alpine:latest", DesiredFastlets: 3, CachedFastlets: 2}},
		},
	}
}

func testCandidate(name, uid, ip string) placement.FastletInfo {
	return placement.FastletInfo{
		ID: placement.FastletID(name), PodName: name, PodUID: uid, PodIP: ip, NodeName: "node-a",
		RuntimeName: apiv1alpha2.RuntimeContainer, RuntimeProfileHash: "runtime-hash", ResourceProfileHash: "resource-hash",
		InfraRevision: "infra-hash", InfraReady: true,
	}
}

func createRequest(requestID string) *fastpathv2.CreateSandboxRequest {
	return &fastpathv2.CreateSandboxRequest{
		Image: "alpine:latest", PoolRef: "pool-a", Namespace: "default", RequestId: requestID,
		Envs: map[string]string{"A": "B"}, WorkingDir: "/workspace", Completion: fastpathv2.CreateCompletion_CREATE_COMPLETION_READY,
	}
}

func expectedReference(name, namespace string) *fastpathv2.SandboxReference {
	return &fastpathv2.SandboxReference{NamespacedName: &fastpathv2.NamespacedName{Name: name, Namespace: namespace}}
}

func TestSandboxFromCreateRequestUsesCanonicalFields(t *testing.T) {
	request := createRequest("request-a")
	bindings, err := apiActionBindings(request.ActionBindings)
	require.NoError(t, err)
	sandbox := sandboxFromCreateRequest(request, bindings, nil, nil, nil, "create-hash")
	require.Equal(t, request.RequestId, sandbox.Name)
	require.Equal(t, request.Image, sandbox.Spec.Image)
	require.Equal(t, request.PoolRef, sandbox.Spec.PoolRef)
	require.Equal(t, []metav1.Condition(nil), sandbox.Status.Conditions)
}

func TestCreateRejectsExpiredDeadlineBeforeCRDWrite(t *testing.T) {
	server, k8sClient, _, _ := newV2Server(t)
	request := createRequest("expired")
	request.ExpiresAtUnixSeconds = time.Now().Add(-time.Minute).Unix()
	_, err := server.CreateSandbox(context.Background(), request)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	creates, _, _, _ := k8sClient.counts()
	require.Zero(t, creates)
}

func TestPauseSandboxPersistsDesiredStateIdempotently(t *testing.T) {
	server, k8sClient, _, _ := newV2Server(t)
	_, err := server.CreateSandbox(context.Background(), createRequest("sandbox-pause"))
	require.NoError(t, err)

	response, err := server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		RequestId: "pause-1", Sandbox: expectedReference("sandbox-pause", "default"),
	})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.SandboxState_SANDBOX_STATE_PAUSED, response.Sandbox.State)

	// Replaying an effective pause is idempotent and never bumps the spec.
	replayed, err := server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		RequestId: "pause-1", Sandbox: expectedReference("sandbox-pause", "default"),
	})
	require.NoError(t, err)
	require.Equal(t, response.Generation, replayed.Generation)

	var sandbox apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sandbox-pause"}, &sandbox))
	require.Equal(t, apiv1alpha2.SandboxStatePaused, sandbox.Spec.State)

	_, err = server.PauseSandbox(context.Background(), &fastpathv2.PauseSandboxRequest{
		Sandbox: expectedReference("sandbox-pause", "default"), ExpectedGeneration: sandbox.Generation + 5,
	})
	require.Equal(t, codes.Aborted, status.Code(err))
}

func TestResumeSandboxRequiresCheckpointAndFences(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	sandbox := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "paused-a", Namespace: "default", UID: types.UID("uid-paused-a")},
		Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a", State: apiv1alpha2.SandboxStatePaused},
	}
	require.NoError(t, k8sClient.Create(context.Background(), sandbox))

	var current apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "paused-a"}, &current))
	current.Status.Runtime = apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePaused}
	require.NoError(t, k8sClient.Status().Update(context.Background(), &current))

	// Released without a checkpoint: resume is impossible (reset is the way out).
	_, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{Sandbox: expectedReference("paused-a", "default")})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))

	require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "paused-a"}, &current))
	current.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{
		CheckpointID: "ckpt-1", ManifestRef: "s3://bucket/publish/abc/manifest.json", ArtifactDigest: "deadbeef",
	}
	require.NoError(t, k8sClient.Status().Update(context.Background(), &current))

	_, err = server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		Sandbox: expectedReference("paused-a", "default"), ExpectedCheckpointId: "other",
	})
	require.Equal(t, codes.Aborted, status.Code(err))

	response, err := server.ResumeSandbox(context.Background(), &fastpathv2.ResumeSandboxRequest{
		Sandbox: expectedReference("paused-a", "default"), ExpectedCheckpointId: "ckpt-1",
	})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.SandboxState_SANDBOX_STATE_RUNNING, response.Sandbox.State)
	require.Equal(t, fastpathv2.RuntimeState_RUNTIME_STATE_READY, response.Sandbox.Runtime.State)
	require.True(t, response.Sandbox.Ready)
	require.Nil(t, response.Sandbox.Checkpoint, "synchronous Ready resume must clear the one-shot checkpoint")

	require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "paused-a"}, &current))
	require.Equal(t, apiv1alpha2.SandboxStateRunning, current.Spec.State)
	require.Equal(t, apiv1alpha2.RuntimeReady, current.Status.Runtime.State)
	require.Nil(t, current.Status.Runtime.Checkpoint)
	require.Equal(t, "fastlet-a", current.Status.Placement.FastletName)
	fastlet.mu.Lock()
	require.Len(t, fastlet.createRequests, 1)
	require.Equal(t, fastletapi.CreateCompletionReady, fastlet.createRequests[0].Completion)
	require.NotNil(t, fastlet.createRequests[0].Sandbox.Restore)
	require.Equal(t, "deadbeef", fastlet.createRequests[0].Sandbox.Restore.ArtifactDigest)
	fastlet.mu.Unlock()
}

func TestFastPathPersistsCleanupFinalizerBeforeRuntimeCreate(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	fastlet.beforeCreate = func(request *fastletapi.CreateSandboxRequest) {
		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: request.Identity.Namespace, Name: request.Identity.Name}, &persisted))
		require.Contains(t, persisted.Finalizers, assignment.CleanupFinalizer)
	}
	_, err := server.CreateSandbox(context.Background(), createRequest("protected-create"))
	require.NoError(t, err)
	var sandbox apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "protected-create"}, &sandbox))
	require.Contains(t, sandbox.Finalizers, assignment.CleanupFinalizer)
	require.Len(t, fastlet.createRequests, 1)
	// Delete before the Controller has ever reconciled: the intent must survive.
	require.NoError(t, k8sClient.Delete(context.Background(), &sandbox))
	require.NoError(t, k8sClient.Get(context.Background(), client.ObjectKeyFromObject(&sandbox), &sandbox))
	require.NotNil(t, sandbox.DeletionTimestamp)
	_, err = server.CreateSandbox(context.Background(), createRequest("protected-create"))
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Len(t, fastlet.createRequests, 1, "a deleting intent must not be reprovisioned")
}

func TestIdempotentCreateProtectsIntentWrittenByOlderServer(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	request := createRequest("legacy-intent")
	_, err := server.CreateSandbox(context.Background(), request)
	require.NoError(t, err)
	var current apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: request.RequestId}, &current))
	current.Finalizers = nil
	require.NoError(t, k8sClient.Update(context.Background(), &current))
	fastlet.beforeCreate = func(req *fastletapi.CreateSandboxRequest) {
		var persisted apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), client.ObjectKeyFromObject(&current), &persisted))
		require.Contains(t, persisted.Finalizers, assignment.CleanupFinalizer)
	}
	_, err = server.CreateSandbox(context.Background(), request)
	require.NoError(t, err)
}

func TestGetSandboxPauseStatesIgnoreReleasedAssignment(t *testing.T) {
	for _, test := range []struct {
		name       string
		runtime    apiv1alpha2.RuntimeState
		desired    apiv1alpha2.SandboxState
		failure    error
		checkpoint bool
		want       fastpathv2.RuntimeState
	}{
		{"pausing-release-window", apiv1alpha2.RuntimePausing, apiv1alpha2.SandboxStatePaused, &fastletapi.FastletError{Code: fastletapi.ErrorNotFound}, true, fastpathv2.RuntimeState_RUNTIME_STATE_PAUSING},
		{"pausing-snapshot-in-progress", apiv1alpha2.RuntimePausing, apiv1alpha2.SandboxStatePaused, errors.New("connection refused"), false, fastpathv2.RuntimeState_RUNTIME_STATE_PAUSING},
		{"paused-assignment-not-cleared", apiv1alpha2.RuntimePaused, apiv1alpha2.SandboxStatePaused, &fastletapi.FastletError{Code: fastletapi.ErrorNotFound}, true, fastpathv2.RuntimeState_RUNTIME_STATE_PAUSED},
		{"paused-live-status-must-not-override", apiv1alpha2.RuntimePaused, apiv1alpha2.SandboxStatePaused, nil, true, fastpathv2.RuntimeState_RUNTIME_STATE_PAUSED},
		{"resume-intent-awaiting-reconcile", apiv1alpha2.RuntimePaused, apiv1alpha2.SandboxStateRunning, &fastletapi.FastletError{Code: fastletapi.ErrorNotFound}, true, fastpathv2.RuntimeState_RUNTIME_STATE_PAUSED},
	} {
		t.Run(test.name, func(t *testing.T) {
			server, k8sClient, _, fastlet := newV2Server(t)
			_, err := server.CreateSandbox(context.Background(), createRequest("sandbox-a"))
			require.NoError(t, err)
			var current apiv1alpha2.Sandbox
			key := types.NamespacedName{Namespace: "default", Name: "sandbox-a"}
			require.NoError(t, k8sClient.Get(context.Background(), key, &current))
			envelope, err := assignment.EffectiveAssignment(&current)
			require.NoError(t, err)
			require.NotNil(t, envelope, "exercise the release window with a retained assignment")
			current.Spec.State = test.desired
			require.NoError(t, k8sClient.Update(context.Background(), &current))
			current.Status.Runtime.State = test.runtime
			current.Status.DataPlane.State = apiv1alpha2.DataPlaneUnavailable
			current.Status.Conditions = nil
			if test.checkpoint {
				current.Status.Runtime.Checkpoint = &apiv1alpha2.CheckpointStatus{CheckpointID: "checkpoint-a", ManifestRef: "oci://r.example/ns/t@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", ArtifactDigest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
			}
			require.NoError(t, k8sClient.Status().Update(context.Background(), &current))
			fastlet.inspectError = test.failure
			fastlet.inspectCalls = 0
			response, err := server.GetSandbox(context.Background(), &fastpathv2.GetSandboxRequest{Sandbox: expectedReference("sandbox-a", "default")})
			require.NoError(t, err)
			require.Equal(t, test.want, response.Sandbox.Runtime.State)
			require.False(t, response.Sandbox.Ready)
			require.Equal(t, 0, fastlet.inspectCalls)
			require.Equal(t, current.Generation, response.Generation)
			if test.checkpoint {
				require.NotNil(t, response.Sandbox.Checkpoint)
				require.Equal(t, "checkpoint-a", response.Sandbox.Checkpoint.CheckpointId)
			}
			_, err = server.GetSandbox(context.Background(), &fastpathv2.GetSandboxRequest{Sandbox: expectedReference("sandbox-a", "default"), ExpectedGeneration: current.Generation + 1})
			require.Equal(t, codes.Aborted, status.Code(err))
		})
	}
}

func TestGetSandboxRunningInspectFailuresRemainUnavailable(t *testing.T) {
	for _, failure := range []error{&fastletapi.FastletError{Code: fastletapi.ErrorNotFound}, errors.New("connection refused")} {
		server, _, _, fastlet := newV2Server(t)
		_, err := server.CreateSandbox(context.Background(), createRequest("sandbox-a"))
		require.NoError(t, err)
		fastlet.inspectError = failure
		_, err = server.GetSandbox(context.Background(), &fastpathv2.GetSandboxRequest{Sandbox: expectedReference("sandbox-a", "default")})
		require.Equal(t, codes.Unavailable, status.Code(err))
	}
}

func TestGetSandboxRecordsIdentityAttributesAcrossAllPaths(t *testing.T) {
	const spanName = "grpc.server /fastpath.v2.FastPathService/GetSandbox"
	assertIdentity := func(t *testing.T, spans *observabilitytest.Recorder, wantNamespace, wantName, wantUID string) {
		t.Helper()
		recorded := spans.Named(spanName)
		require.NotEmpty(t, recorded)
		span := recorded[len(recorded)-1]
		ns, ok := observabilitytest.Attribute(span, "fast_sandbox.namespace")
		require.True(t, ok, "missing fast_sandbox.namespace")
		require.Equal(t, wantNamespace, ns)
		name, ok := observabilitytest.Attribute(span, "fast_sandbox.sandbox_name")
		require.True(t, ok, "missing fast_sandbox.sandbox_name")
		require.Equal(t, wantName, name)
		uid, ok := observabilitytest.Attribute(span, "fast_sandbox.sandbox_uid")
		if wantUID == "" {
			require.False(t, ok, "unexpected fast_sandbox.sandbox_uid")
		} else {
			require.True(t, ok, "missing fast_sandbox.sandbox_uid")
			require.Equal(t, wantUID, uid)
		}
	}

	t.Run("not-found-with-expected-uid", func(t *testing.T) {
		spans := observabilitytest.Install(t)
		server, _, _, _ := newV2Server(t)
		ctx, rpc := observability.Start(t.Context(), spanName)
		_, err := server.GetSandbox(ctx, &fastpathv2.GetSandboxRequest{
			Sandbox: &fastpathv2.SandboxReference{
				NamespacedName: &fastpathv2.NamespacedName{Name: "missing-sb"},
				ExpectedUid:    "uid-expected",
			},
		})
		rpc.End()
		require.Equal(t, codes.NotFound, status.Code(err))
		assertIdentity(t, spans, server.defaultNamespace(), "missing-sb", "uid-expected")
	})

	t.Run("paused-early-return", func(t *testing.T) {
		spans := observabilitytest.Install(t)
		server, k8sClient, _, fastlet := newV2Server(t)
		created, err := server.CreateSandbox(context.Background(), createRequest("sandbox-paused"))
		require.NoError(t, err)
		var current apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sandbox-paused"}, &current))
		current.Status.Runtime.State = apiv1alpha2.RuntimePaused
		require.NoError(t, k8sClient.Status().Update(context.Background(), &current))
		fastlet.inspectCalls = 0

		ctx, rpc := observability.Start(t.Context(), spanName)
		_, err = server.GetSandbox(ctx, &fastpathv2.GetSandboxRequest{Sandbox: expectedReference("sandbox-paused", "default")})
		rpc.End()
		require.NoError(t, err)
		require.Zero(t, fastlet.inspectCalls)
		assertIdentity(t, spans, "default", "sandbox-paused", created.Sandbox.Identity.Uid)
	})

	t.Run("unassigned-early-return", func(t *testing.T) {
		spans := observabilitytest.Install(t)
		server, k8sClient, _, fastlet := newV2Server(t)
		created, err := server.CreateSandbox(context.Background(), createRequest("sandbox-unassigned"))
		require.NoError(t, err)
		var current apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sandbox-unassigned"}, &current))
		delete(current.Annotations, assignment.AnnotationAssignment)
		require.NoError(t, k8sClient.Update(context.Background(), &current))
		fastlet.inspectCalls = 0

		ctx, rpc := observability.Start(t.Context(), spanName)
		_, err = server.GetSandbox(ctx, &fastpathv2.GetSandboxRequest{Sandbox: expectedReference("sandbox-unassigned", "default")})
		rpc.End()
		require.NoError(t, err)
		require.Zero(t, fastlet.inspectCalls)
		assertIdentity(t, spans, "default", "sandbox-unassigned", created.Sandbox.Identity.Uid)
	})

	t.Run("generation-floor-error", func(t *testing.T) {
		spans := observabilitytest.Install(t)
		server, _, _, _ := newV2Server(t)
		created, err := server.CreateSandbox(context.Background(), createRequest("sandbox-gen"))
		require.NoError(t, err)

		ctx, rpc := observability.Start(t.Context(), spanName)
		_, err = server.GetSandbox(ctx, &fastpathv2.GetSandboxRequest{
			Sandbox:            expectedReference("sandbox-gen", "default"),
			ExpectedGeneration: created.Generation + 10,
		})
		rpc.End()
		require.Equal(t, codes.Aborted, status.Code(err))
		assertIdentity(t, spans, "default", "sandbox-gen", created.Sandbox.Identity.Uid)
	})

	t.Run("assigned-running", func(t *testing.T) {
		spans := observabilitytest.Install(t)
		server, _, _, _ := newV2Server(t)
		created, err := server.CreateSandbox(context.Background(), createRequest("sandbox-running"))
		require.NoError(t, err)

		ctx, rpc := observability.Start(t.Context(), spanName)
		_, err = server.GetSandbox(ctx, &fastpathv2.GetSandboxRequest{Sandbox: expectedReference("sandbox-running", "default")})
		rpc.End()
		require.NoError(t, err)
		assertIdentity(t, spans, "default", "sandbox-running", created.Sandbox.Identity.Uid)
	})
}

func TestResolveEndpointAndDiagnosticsRecordIdentityAttributes(t *testing.T) {
	t.Run("resolve-endpoint-not-found", func(t *testing.T) {
		const spanName = "grpc.server /fastpath.v2.FastPathService/ResolveEndpoint"
		spans := observabilitytest.Install(t)
		server, _, _, _ := newV2Server(t)
		ctx, rpc := observability.Start(t.Context(), spanName)
		_, err := server.ResolveEndpoint(ctx, &fastpathv2.ResolveEndpointRequest{
			Sandbox: &fastpathv2.SandboxReference{
				NamespacedName: &fastpathv2.NamespacedName{Name: "missing-ep"},
				ExpectedUid:    "uid-missing",
			},
			Target: &fastpathv2.EndpointTarget{Target: &fastpathv2.EndpointTarget_Port{Port: 8080}},
		})
		rpc.End()
		require.Equal(t, codes.NotFound, status.Code(err))
		recorded := spans.Named(spanName)
		require.Len(t, recorded, 1)
		ns, ok := observabilitytest.Attribute(recorded[0], "fast_sandbox.namespace")
		require.True(t, ok)
		require.Equal(t, server.defaultNamespace(), ns)
		name, ok := observabilitytest.Attribute(recorded[0], "fast_sandbox.sandbox_name")
		require.True(t, ok)
		require.Equal(t, "missing-ep", name)
		uid, ok := observabilitytest.Attribute(recorded[0], "fast_sandbox.sandbox_uid")
		require.True(t, ok)
		require.Equal(t, "uid-missing", uid)
	})

	t.Run("resolve-endpoint-resolved-records-uid-and-port", func(t *testing.T) {
		const spanName = "grpc.server /fastpath.v2.FastPathService/ResolveEndpoint"
		spans := observabilitytest.Install(t)
		server, _, _, _ := newV2Server(t)
		_, privateKey, err := ed25519.GenerateKey(nil)
		require.NoError(t, err)
		issuer, err := routeauth.NewIssuer(privateKey, time.Minute, time.Now)
		require.NoError(t, err)
		server.CredentialIssuer = issuer
		server.SandboxProxyBaseURL = "https://proxy.example.test"
		created, err := server.CreateSandbox(context.Background(), createRequest("sandbox-ep"))
		require.NoError(t, err)

		ctx, rpc := observability.Start(t.Context(), spanName)
		_, err = server.ResolveEndpoint(ctx, &fastpathv2.ResolveEndpointRequest{
			Sandbox: expectedReference("sandbox-ep", "default"),
			Target:  &fastpathv2.EndpointTarget{Target: &fastpathv2.EndpointTarget_Port{Port: 8080}},
		})
		rpc.End()
		require.NoError(t, err)
		recorded := spans.Named(spanName)
		require.Len(t, recorded, 1)
		ns, ok := observabilitytest.Attribute(recorded[0], "fast_sandbox.namespace")
		require.True(t, ok)
		require.Equal(t, "default", ns)
		name, ok := observabilitytest.Attribute(recorded[0], "fast_sandbox.sandbox_name")
		require.True(t, ok)
		require.Equal(t, "sandbox-ep", name)
		uid, ok := observabilitytest.Attribute(recorded[0], "fast_sandbox.sandbox_uid")
		require.True(t, ok)
		require.Equal(t, created.Sandbox.Identity.Uid, uid)
		port, ok := observabilitytest.IntAttribute(recorded[0], "fast_sandbox.target_port")
		require.True(t, ok)
		require.Equal(t, int64(8080), port)
	})

	t.Run("diagnostics-not-found", func(t *testing.T) {
		const spanName = "grpc.server /fastpath.v2.FastPathService/GetSandboxDiagnostics"
		spans := observabilitytest.Install(t)
		server, _, _, _ := newV2Server(t)
		ctx, rpc := observability.Start(t.Context(), spanName)
		_, err := server.GetSandboxDiagnostics(ctx, &fastpathv2.SandboxDiagnosticsRequest{
			SandboxName: "missing-diag",
		})
		rpc.End()
		require.Equal(t, codes.NotFound, status.Code(err))
		recorded := spans.Named(spanName)
		require.Len(t, recorded, 1)
		ns, ok := observabilitytest.Attribute(recorded[0], "fast_sandbox.namespace")
		require.True(t, ok)
		require.Equal(t, server.defaultNamespace(), ns)
		name, ok := observabilitytest.Attribute(recorded[0], "fast_sandbox.sandbox_name")
		require.True(t, ok)
		require.Equal(t, "missing-diag", name)
		_, ok = observabilitytest.Attribute(recorded[0], "fast_sandbox.sandbox_uid")
		require.False(t, ok)
	})

	t.Run("diagnostics-unassigned-early-return", func(t *testing.T) {
		const spanName = "grpc.server /fastpath.v2.FastPathService/GetSandboxDiagnostics"
		spans := observabilitytest.Install(t)
		server, k8sClient, _, _ := newV2Server(t)
		created, err := server.CreateSandbox(context.Background(), createRequest("sandbox-diag"))
		require.NoError(t, err)
		var current apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sandbox-diag"}, &current))
		delete(current.Annotations, assignment.AnnotationAssignment)
		require.NoError(t, k8sClient.Update(context.Background(), &current))

		ctx, rpc := observability.Start(t.Context(), spanName)
		resp, err := server.GetSandboxDiagnostics(ctx, &fastpathv2.SandboxDiagnosticsRequest{
			Namespace:   "default",
			SandboxName: "sandbox-diag",
		})
		rpc.End()
		require.NoError(t, err)
		require.Equal(t, "unassigned", resp.AssignmentState)
		recorded := spans.Named(spanName)
		require.Len(t, recorded, 1)
		ns, ok := observabilitytest.Attribute(recorded[0], "fast_sandbox.namespace")
		require.True(t, ok)
		require.Equal(t, "default", ns)
		name, ok := observabilitytest.Attribute(recorded[0], "fast_sandbox.sandbox_name")
		require.True(t, ok)
		require.Equal(t, "sandbox-diag", name)
		uid, ok := observabilitytest.Attribute(recorded[0], "fast_sandbox.sandbox_uid")
		require.True(t, ok)
		require.Equal(t, created.Sandbox.Identity.Uid, uid)
	})
}

func (*fastpathRegistry) ApplyHeartbeat(placement.FastletID, string, *fastletapi.HeartbeatResponse, time.Time) error {
	return nil
}
func (f *fastpathFastlet) Heartbeat(context.Context, string, *fastletapi.HeartbeatRequest) (*fastletapi.HeartbeatResponse, error) {
	f.mu.Lock()
	f.heartbeatCalls++
	f.mu.Unlock()
	return &fastletapi.HeartbeatResponse{}, nil
}

func newAffinityTestServer(t *testing.T, objects ...client.Object) (*Server, *countingUIDClient, *placement.InMemoryRegistry, *fastpathFastlet) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	pool := discoveryPool("pool-a", "default")
	pool.Spec.Runtime = apiv1alpha2.RuntimeFirecracker
	pool.Spec.SandboxResources = apiv1alpha2.NewResourceAwareSandboxResourceProfile(
		resource.MustParse("1"), resource.MustParse("4Gi"), resource.MustParse("1"), resource.MustParse("1"), 128,
	)
	pool.UID = "pool-a-uid"
	allObjects := append([]client.Object{pool}, objects...)
	baseClient := fake.NewClientBuilder().WithScheme(scheme).
		WithIndex(&apiv1alpha2.SandboxSnapshot{}, reconciler.SnapshotManifestRefIndex, reconciler.SnapshotManifestRefIndexValues).
		WithIndex(&apiv1alpha2.SandboxSnapshot{}, reconciler.SnapshotTemplateNameIndex, reconciler.SnapshotTemplateNameIndexValues).
		WithStatusSubresource(&apiv1alpha2.Sandbox{}, &apiv1alpha2.SandboxSnapshot{}).
		WithObjects(allObjects...).
		Build()
	k8sClient := &countingUIDClient{Client: baseClient}
	registry := placement.NewInMemoryRegistry()
	fastlet := &fastpathFastlet{}
	orchestrator := &orchestration.Orchestrator{Client: k8sClient, Registry: registry, FastletClient: fastlet, TopK: 2}
	return &Server{K8sClient: k8sClient, RouteCache: baseClient, Orchestrator: orchestrator, DiagnosticsClient: fastlet}, k8sClient, registry, fastlet
}

func registerAffinityFastlet(t *testing.T, registry *placement.InMemoryRegistry, pool *apiv1alpha2.SandboxPool, name, podUID, ip string, capacity, used int, ready bool, capabilities ...string) {
	t.Helper()
	id := placement.NewFastletID(pool.Namespace, name)
	seq := uint64(1)
	if existing, ok := registry.GetFastletByID(id); ok && existing.PodUID == podUID {
		seq = existing.HeartbeatSequence + 1
	}
	cpuCap := resource.MustParse(fmt.Sprintf("%d", max(capacity, 1)*4))
	memCap := resource.MustParse(fmt.Sprintf("%dGi", max(capacity, 1)*8))
	cpuUsed := resource.MustParse(fmt.Sprintf("%d", used))
	memUsed := resource.MustParse(fmt.Sprintf("%dGi", used*4))
	registry.UpsertPod(placement.FastletInfo{
		ID:                  id,
		Namespace:           pool.Namespace,
		PoolName:            pool.Name,
		PoolUID:             string(pool.UID),
		PodName:             name,
		PodUID:              podUID,
		PodIP:               ip,
		NodeName:            "node-" + name,
		PodReady:            ready,
		RuntimeName:         pool.Spec.Runtime,
		RuntimeProfileHash:  "runtime-hash",
		ResourceProfileHash: pool.Spec.SandboxResources.Hash(),
		InfraRevision:       "infra-hash",
		ResourceCapacity:    placement.ResourceDemand{CPU: cpuCap, Memory: memCap},
	})
	require.NoError(t, registry.ApplyHeartbeat(id, podUID, &fastletapi.HeartbeatResponse{
		FastletStatus: fastletapi.FastletStatus{
			FastletPodUID:       podUID,
			RuntimeReady:        ready,
			InfraReady:          ready,
			RuntimeProfileHash:  "runtime-hash",
			ResourceProfileHash: pool.Spec.SandboxResources.Hash(),
			InfraRevision:       "infra-hash",
			Capabilities:        capabilities,
			Admission: fastletapi.AdmissionStatus{
				Capacity: capacity,
				Used:     used,
				Resources: &fastletapi.ResourceAdmissionStatus{
					Version:  "v2",
					Epoch:    "epoch-1",
					Revision: seq,
					State:    fastletapi.AdmissionStateOpen,
					Capacity: fastletapi.SandboxResourceVector{CPU: cpuCap.String(), Memory: memCap.String()},
					Committed: fastletapi.SandboxResourceVector{
						CPU:    cpuUsed.String(),
						Memory: memUsed.String(),
					},
				},
			},
		},
		Sequence: seq,
	}, time.Now()))
}

func TestCreateSandboxPublishingSnapshotUsesHardAffinityAndLocalOnly(t *testing.T) {
	digest := strings.Repeat("1", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
	snap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-pub", Namespace: "default"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
			LocalConsumable: true,
			ManifestRef:     manifestRef,
			ArtifactDigest:  digest,
			Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-b", FastletPodUID: "pod-b"},
		},
	}
	server, k8sClient, registry, fastlet := newAffinityTestServer(t, snap)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
	registerAffinityFastlet(t, registry, &pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, true)
	registerAffinityFastlet(t, registry, &pool, "fastlet-b", "pod-b", "10.0.0.2", 8, 2, true)

	req := createRequest("sb-from-pub")
	req.Image = manifestRef
	resp, err := server.CreateSandbox(t.Context(), req)
	require.NoError(t, err)
	require.NotNil(t, resp)

	fastlet.mu.Lock()
	require.Equal(t, []string{"10.0.0.2"}, fastlet.createIPs, "must land directly on producing fastlet-b")
	require.Len(t, fastlet.createRequests, 1)
	require.True(t, fastlet.createRequests[0].Sandbox.LocalOnly, "hard-affinity create must set LocalOnly=true")
	fastlet.mu.Unlock()

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "sb-from-pub"}, &persisted))
	pinned, err := assignment.PlacementAffinityFromAnnotation(&persisted)
	require.NoError(t, err)
	require.NotNil(t, pinned)
	require.Equal(t, assignment.PlacementAffinityModeRequired, pinned.Mode)
	require.Equal(t, "fastlet-b", pinned.FastletName)
	require.Equal(t, "pod-b", pinned.FastletPodUID)
}

func TestCreateSandboxNativePublishingSnapshotUsesHardAffinityByTemplateName(t *testing.T) {
	// Native snapshots are consumed by template name (CreateSandbox with
	// image=<TemplateName>), not by a manifestRef digest identity.
	nativeSnap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-nat-pub", Namespace: "default"},
		Spec:       apiv1alpha2.SandboxSnapshotSpec{TemplateName: "nat-tpl"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
			LocalConsumable: true,
			ManifestRef:     "s3://bucket/publish/abcd1234abcd1234/manifest.json",
			ArtifactDigest:  strings.Repeat("4", 64),
			Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-b", FastletPodUID: "pod-b"},
		},
	}
	server, k8sClient, registry, fastlet := newAffinityTestServer(t, nativeSnap)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
	registerAffinityFastlet(t, registry, &pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, true)
	registerAffinityFastlet(t, registry, &pool, "fastlet-b", "pod-b", "10.0.0.2", 8, 2, true)

	req := createRequest("sb-native-pub")
	req.Image = "nat-tpl"
	resp, err := server.CreateSandbox(t.Context(), req)
	require.NoError(t, err)
	require.NotNil(t, resp)

	fastlet.mu.Lock()
	require.Equal(t, []string{"10.0.0.2"}, fastlet.createIPs, "native Publishing snapshot must pin the create to its producing fastlet")
	require.Len(t, fastlet.createRequests, 1)
	require.True(t, fastlet.createRequests[0].Sandbox.LocalOnly, "hard-affinity native create must set LocalOnly=true")
	fastlet.mu.Unlock()

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "sb-native-pub"}, &persisted))
	pinned, err := assignment.PlacementAffinityFromAnnotation(&persisted)
	require.NoError(t, err)
	require.NotNil(t, pinned)
	require.Equal(t, assignment.PlacementAffinityModeRequired, pinned.Mode)
	require.Equal(t, "fastlet-b", pinned.FastletName)

	// Once the snapshot Succeeds, the template name soft-affinities to the
	// producing fastlet without LocalOnly and falls back when it is full.
	succeeded := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-nat-done", Namespace: "default"},
		Spec:       apiv1alpha2.SandboxSnapshotSpec{TemplateName: "nat-done"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:          apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			ManifestRef:    "s3://bucket/publish/beef5678beef5678/manifest.json",
			ArtifactDigest: strings.Repeat("5", 64),
			Triggered:      &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-a", FastletPodUID: "pod-a"},
		},
	}
	require.NoError(t, k8sClient.Create(t.Context(), succeeded))
	server2, k8sClient2, registry2, fastlet2 := newAffinityTestServer(t, nativeSnap, succeeded)
	require.NoError(t, k8sClient2.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
	registerAffinityFastlet(t, registry2, &pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, true)
	registerAffinityFastlet(t, registry2, &pool, "fastlet-b", "pod-b", "10.0.0.2", 8, 2, true)

	req2 := createRequest("sb-native-done")
	req2.Image = "nat-done"
	_, err = server2.CreateSandbox(t.Context(), req2)
	require.NoError(t, err)
	fastlet2.mu.Lock()
	require.Equal(t, []string{"10.0.0.1"}, fastlet2.createIPs, "Succeeded native snapshot must soft-affinity to its producing fastlet")
	require.False(t, fastlet2.createRequests[0].Sandbox.LocalOnly)
	fastlet2.mu.Unlock()

	// An unknown template name carries no snapshot affinity and schedules freely.
	req3 := createRequest("sb-native-unknown")
	req3.Image = "unrelated-template"
	_, err = server2.CreateSandbox(t.Context(), req3)
	require.NoError(t, err)
	fastlet2.mu.Lock()
	require.Len(t, fastlet2.createIPs, 2)
	require.False(t, fastlet2.createRequests[1].Sandbox.LocalOnly)
	fastlet2.mu.Unlock()
}

func TestNativeSnapshotAffinityRecencyAndFallback(t *testing.T) {
	// Native template names are mutable aliases: when a newer locally
	// consumable Publishing snapshot reuses the template name of an older
	// Succeeded snapshot, the create must pin to the NEW producer (Required)
	// instead of soft-affiniting to the stale artifact's node.
	oldSucceeded := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-alias-old", Namespace: "default", CreationTimestamp: metav1.NewTime(time.Now().Add(-time.Hour))},
		Spec:       apiv1alpha2.SandboxSnapshotSpec{TemplateName: "alias-tpl"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:          apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			ManifestRef:    "s3://bucket/publish/0000000000000000/manifest.json",
			ArtifactDigest: strings.Repeat("6", 64),
			Triggered:      &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-a", FastletPodUID: "pod-a"},
		},
	}
	newPublishing := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-alias-new", Namespace: "default", CreationTimestamp: metav1.NewTime(time.Now())},
		Spec:       apiv1alpha2.SandboxSnapshotSpec{TemplateName: "team/alias-tpl:v1"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
			LocalConsumable: true,
			ManifestRef:     "s3://bucket/publish/ffffffffffffffff/manifest.json",
			ArtifactDigest:  strings.Repeat("7", 64),
			Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-b", FastletPodUID: "pod-b"},
		},
	}
	server, k8sClient, registry, fastlet := newAffinityTestServer(t, oldSucceeded, newPublishing)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
	registerAffinityFastlet(t, registry, &pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, true)
	registerAffinityFastlet(t, registry, &pool, "fastlet-b", "pod-b", "10.0.0.2", 8, 2, true)

	// Path-qualified template names are part of the native grammar and
	// resolve through the same affinity lookup.
	req := createRequest("sb-alias-new")
	req.Image = "team/alias-tpl:v1"
	_, err := server.CreateSandbox(t.Context(), req)
	require.NoError(t, err)
	fastlet.mu.Lock()
	require.Equal(t, []string{"10.0.0.2"}, fastlet.createIPs, "the newer publishing alias must win over the older succeeded snapshot")
	require.True(t, fastlet.createRequests[0].Sandbox.LocalOnly)
	fastlet.mu.Unlock()

	// Native template-name affinity is Firecracker-only: the same string as
	// a container image on a container pool must not inherit the snapshot's
	// producer pin.
	containerAffinity, _ := server.resolveSnapshotAffinityWithSource(t.Context(), "default", "team/alias-tpl:v1", apiv1alpha2.RuntimeContainer)
	require.Equal(t, placement.AffinityNone, containerAffinity.Mode, "non-Firecracker pools must not resolve native template-name affinity")

	// The authoritative APIServer fallback (used when another FastPath
	// replica's informer has not synced the Publishing status yet) resolves
	// the native publishing snapshot by template name while it is the
	// current alias (newer than any succeeded sibling).
	fallbackSnapshot, fallbackAffinity, fallbackOK := server.findPublishingSnapshotFromAPIServer(t.Context(), "default", "team/alias-tpl:v1", apiv1alpha2.RuntimeFirecracker)
	require.True(t, fallbackOK, "the authoritative fallback must find the publishing native snapshot")
	require.Equal(t, "snap-alias-new", fallbackSnapshot.Name)
	require.Equal(t, placement.AffinityRequired, fallbackAffinity.Mode)
	require.Equal(t, "fastlet-b", fallbackAffinity.FastletName)

	// Non-Firecracker pools must not match native snapshots via the 404 fallback.
	nonFCFallback, _, nonFCOK := server.findPublishingSnapshotFromAPIServer(t.Context(), "default", "team/alias-tpl:v1", apiv1alpha2.RuntimeContainer)
	require.False(t, nonFCOK, "non-Firecracker pools must not rescue native template snapshots")
	require.Nil(t, nonFCFallback)

	// Once the newer alias also reaches Succeeded, soft affinity must target
	// the NEWEST artifact's producer (not the first matching object), so a
	// create issued after a republication boots the republished rootfs.
	newerSucceeded := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-alias-new-done", Namespace: "default", CreationTimestamp: metav1.NewTime(time.Now())},
		Spec:       apiv1alpha2.SandboxSnapshotSpec{TemplateName: "team/alias-tpl:v1"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:          apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			ManifestRef:    "s3://bucket/publish/ffffffffffffffff/manifest.json",
			ArtifactDigest: strings.Repeat("7", 64),
			Triggered:      &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-b", FastletPodUID: "pod-b"},
		},
	}
	require.NoError(t, k8sClient.Create(t.Context(), newerSucceeded))
	require.NoError(t, k8sClient.Status().Update(t.Context(), newerSucceeded))
	sel := selectSnapshotAffinityResult(
		[]apiv1alpha2.SandboxSnapshot{*oldSucceeded, *newerSucceeded}, "team/alias-tpl:v1", true)
	require.True(t, sel.hasSucceeded)
	require.Equal(t, placement.AffinityPreferred, sel.affinity.Mode)
	require.Equal(t, "fastlet-b", sel.affinity.FastletName, "the newest succeeded alias must provide the soft affinity")
	require.Empty(t, sel.staleNames)

	// With the newer alias Succeeded, the publishing snapshot is superseded:
	// the fallback correctly stands down (the S3 index is already written).
	rescued, _, stillOK := server.findPublishingSnapshotFromAPIServer(t.Context(), "default", "team/alias-tpl:v1", apiv1alpha2.RuntimeFirecracker)
	require.False(t, stillOK, "a superseded publishing snapshot must not be rescued")
	require.Nil(t, rescued)

	// The fallback gate accepts native template names on Firecracker pools
	// alongside oci:// refs, but only for pre-side-effects not-found pulls:
	// an unknown outcome (e.g. a reset after the first Fastlet booted the VM)
	// must never trigger a reroute that could double-execute the Sandbox.
	nativeNotFound := &fastletapi.CreateCallError{
		Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
		Failure:     &fastletapi.FastletError{Code: fastletapi.ErrorNotFound, Message: "native artifact set not found in the store"},
	}
	accepted := &acceptedCreate{
		sandbox:     &apiv1alpha2.Sandbox{Spec: apiv1alpha2.SandboxSpec{Image: "team/alias-tpl:v1"}},
		poolRuntime: apiv1alpha2.RuntimeFirecracker,
	}
	require.True(t, shouldTryManifest404Fallback(accepted, nativeNotFound, false))
	require.False(t, shouldTryManifest404Fallback(accepted, nil, false), "unknown outcomes must not trigger the native fallback")
	unknownOutcome := &fastletapi.CreateCallError{
		Disposition: fastletapi.CreateDispositionUnknown,
		Failure:     &fastletapi.FastletError{Code: fastletapi.ErrorRuntimeUnavailable, Message: "connection reset after boot"},
	}
	require.False(t, shouldTryManifest404Fallback(accepted, unknownOutcome, false))
	containerAccepted := &acceptedCreate{
		sandbox:     &apiv1alpha2.Sandbox{Spec: apiv1alpha2.SandboxSpec{Image: "team/alias-tpl:v1"}},
		poolRuntime: apiv1alpha2.RuntimeContainer,
	}
	require.False(t, shouldTryManifest404Fallback(containerAccepted, nativeNotFound, false), "non-Firecracker pools must not fall back on native template names")
	accepted.sandbox.Spec.Image = ocitemplate.Prefix + "r.example/ns@sha256:" + strings.Repeat("8", 64)
	require.True(t, shouldTryManifest404Fallback(accepted, nativeNotFound, false), "the fence is provider-agnostic: an oci ref with a pre-side-effects not-found pull also falls back")
	containerAccepted.sandbox.Spec.Image = accepted.sandbox.Spec.Image
	require.True(t, shouldTryManifest404Fallback(containerAccepted, nativeNotFound, false), "oci digest fallback remains available across runtimes")
}

func TestNativeTemplateRepublicationHotMapAndRecencyTieBreakers(t *testing.T) {
	t0 := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	t.Run("unseen-republishing-hot-map-survives-older-succeeded-in-routecache", func(t *testing.T) {
		oldSucceeded := &apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: "snap-s1", Namespace: "default", CreationTimestamp: metav1.NewTime(t0)},
			Spec:       apiv1alpha2.SandboxSnapshotSpec{TemplateName: "repub-tpl"},
			Status: apiv1alpha2.SandboxSnapshotStatus{
				Phase:          apiv1alpha2.SandboxSnapshotPhaseSucceeded,
				ManifestRef:    "s3://bucket/publish/1111111111111111/manifest.json",
				ArtifactDigest: strings.Repeat("1", 64),
				Triggered:      &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-old", FastletPodUID: "pod-old"},
			},
		}
		server, k8sClient, _, _ := newAffinityTestServer(t, oldSucceeded)

		// S2 is recorded in recentSnapshots before RouteCache's informer syncs it.
		newPublishing := &apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: "snap-s2", Namespace: "default", CreationTimestamp: metav1.NewTime(t0.Add(time.Minute))},
			Spec:       apiv1alpha2.SandboxSnapshotSpec{TemplateName: "repub-tpl"},
			Status: apiv1alpha2.SandboxSnapshotStatus{
				Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
				LocalConsumable: true,
				ManifestRef:     "s3://bucket/publish/2222222222222222/manifest.json",
				ArtifactDigest:  strings.Repeat("2", 64),
				Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-new", FastletPodUID: "pod-new"},
			},
		}
		server.recordPublishingSnapshot(newPublishing)

		// First lookup: RouteCache only has S1 (Succeeded); S2 must not be evicted and must win.
		aff, src := server.resolveSnapshotAffinityWithSource(t.Context(), "default", "repub-tpl", apiv1alpha2.RuntimeFirecracker)
		require.Equal(t, placement.AffinityRequired, aff.Mode)
		require.Equal(t, "fastlet-new", aff.FastletName)
		require.Equal(t, "snap-s2", src)

		// Second lookup confirms S2 was retained in recentSnapshots, not deleted on the first hit.
		aff2, src2 := server.resolveSnapshotAffinityWithSource(t.Context(), "default", "repub-tpl", apiv1alpha2.RuntimeFirecracker)
		require.Equal(t, placement.AffinityRequired, aff2.Mode)
		require.Equal(t, "snap-s2", src2)

		// Once S2 reaches Succeeded in RouteCache, recentSnapshots is evicted and RouteCache's soft affinity wins.
		s2Done := newPublishing.DeepCopy()
		s2Done.Status.Phase = apiv1alpha2.SandboxSnapshotPhaseSucceeded
		require.NoError(t, k8sClient.Create(t.Context(), s2Done))
		require.NoError(t, k8sClient.Status().Update(t.Context(), s2Done))

		aff3, src3 := server.resolveSnapshotAffinityWithSource(t.Context(), "default", "repub-tpl", apiv1alpha2.RuntimeFirecracker)
		require.Equal(t, placement.AffinityPreferred, aff3.Mode)
		require.Equal(t, "fastlet-new", aff3.FastletName)
		require.Empty(t, src3)
		_, _, stillHot := server.lookupRecentPublishingSnapshot("default", "repub-tpl", nil, nil)
		require.False(t, stillHot, "settled S2 must be evicted from recentSnapshots")
	})

	t.Run("same-second-republication-and-multiple-publishing-use-immutable-tie-breakers", func(t *testing.T) {
		// Unrelated label/annotation updates bump ResourceVersion on an older
		// Succeeded snapshot; recency must ignore mutable ResourceVersion and
		// use immutable fields (CreationTimestamp, StartedAt/CompletedAt, Name).
		sameSecSucceeded := apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: "snap-1", Namespace: "default", CreationTimestamp: metav1.NewTime(t0), ResourceVersion: "9999"},
			Spec:       apiv1alpha2.SandboxSnapshotSpec{TemplateName: "same-sec"},
			Status: apiv1alpha2.SandboxSnapshotStatus{
				Phase:       apiv1alpha2.SandboxSnapshotPhaseSucceeded,
				ManifestRef: "s3://bucket/publish/1111/manifest.json",
				StartedAt:   &metav1.Time{Time: t0},
				CompletedAt: &metav1.Time{Time: t0},
				Triggered:   &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-1", FastletPodUID: "pod-1"},
			},
		}
		sameSecPubOlder := apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: "snap-2", Namespace: "default", CreationTimestamp: metav1.NewTime(t0), ResourceVersion: "12"},
			Spec:       apiv1alpha2.SandboxSnapshotSpec{TemplateName: "same-sec"},
			Status: apiv1alpha2.SandboxSnapshotStatus{
				Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
				LocalConsumable: true,
				ManifestRef:     "s3://bucket/publish/2222/manifest.json",
				StartedAt:       &metav1.Time{Time: t0},
				Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-2", FastletPodUID: "pod-2"},
			},
		}
		sameSecPubNewer := apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: "snap-3", Namespace: "default", CreationTimestamp: metav1.NewTime(t0), ResourceVersion: "15"},
			Spec:       apiv1alpha2.SandboxSnapshotSpec{TemplateName: "same-sec"},
			Status: apiv1alpha2.SandboxSnapshotStatus{
				Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
				LocalConsumable: true,
				ManifestRef:     "s3://bucket/publish/3333/manifest.json",
				StartedAt:       &metav1.Time{Time: t0.Add(time.Second)},
				Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-3", FastletPodUID: "pod-3"},
			},
		}

		// Regardless of slice order or high ResourceVersion on the older Succeeded
		// object, the newest Publishing snapshot wins.
		sel := selectSnapshotAffinityResult([]apiv1alpha2.SandboxSnapshot{sameSecPubOlder, sameSecSucceeded, sameSecPubNewer}, "same-sec", true)
		require.False(t, sel.hasSucceeded)
		require.Equal(t, placement.AffinityRequired, sel.affinity.Mode)
		require.Equal(t, "fastlet-3", sel.affinity.FastletName)
		require.Equal(t, "snap-3", sel.sourceSnapshotName)

		// Among multiple Succeeded snapshots in the same second, a high
		// ResourceVersion from an unrelated metadata edit on snap-1 must NOT
		// beat the newer snap-2.
		sameSecSucceededNewer := apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: "snap-2", Namespace: "default", CreationTimestamp: metav1.NewTime(t0), ResourceVersion: "12"},
			Spec:       apiv1alpha2.SandboxSnapshotSpec{TemplateName: "same-sec"},
			Status: apiv1alpha2.SandboxSnapshotStatus{
				Phase:       apiv1alpha2.SandboxSnapshotPhaseSucceeded,
				ManifestRef: "s3://bucket/publish/2222/manifest.json",
				StartedAt:   &metav1.Time{Time: t0},
				CompletedAt: &metav1.Time{Time: t0.Add(time.Second)},
				Triggered:   &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-2", FastletPodUID: "pod-2"},
			},
		}
		selSucc := selectSnapshotAffinityResult([]apiv1alpha2.SandboxSnapshot{sameSecSucceeded, sameSecSucceededNewer}, "same-sec", true)
		require.True(t, selSucc.hasSucceeded)
		require.Equal(t, placement.AffinityPreferred, selSucc.affinity.Mode)
		require.Equal(t, "fastlet-2", selSucc.affinity.FastletName)

		// When a Succeeded snapshot started strictly after a same-second
		// Publishing snapshot, Succeeded supersedes Publishing.
		laterStartedSucc := sameSecSucceeded
		laterStartedSucc.Status.StartedAt = &metav1.Time{Time: t0.Add(2 * time.Second)}
		selSuccNewer := selectSnapshotAffinityResult([]apiv1alpha2.SandboxSnapshot{laterStartedSucc, sameSecPubNewer}, "same-sec", true)
		require.True(t, selSuccNewer.hasSucceeded)
		require.Equal(t, placement.AffinityPreferred, selSuccNewer.affinity.Mode)
		require.Equal(t, "fastlet-1", selSuccNewer.affinity.FastletName)
	})

	t.Run("404-fallback-ignores-oci-snapshot-sharing-template-name", func(t *testing.T) {
		ociSharingName := &apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: "snap-oci-same-name", Namespace: "default", CreationTimestamp: metav1.NewTime(t0)},
			Spec:       apiv1alpha2.SandboxSnapshotSpec{TemplateName: "shared-name"},
			Status: apiv1alpha2.SandboxSnapshotStatus{
				Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
				LocalConsumable: true,
				ManifestRef:     ocitemplate.Prefix + "r.example/ns@sha256:" + strings.Repeat("a", 64),
				Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-a", FastletPodUID: "pod-a"},
			},
		}
		server, _, _, _ := newAffinityTestServer(t, ociSharingName)
		matched, _, ok := server.findPublishingSnapshotFromAPIServer(t.Context(), "default", "shared-name", apiv1alpha2.RuntimeFirecracker)
		require.False(t, ok, "an OCI snapshot carrying spec.templateName must never match native 404 fallback")
		require.Nil(t, matched)
	})
}

func TestCreateSandboxSucceededSnapshotUsesSoftAffinityAndFallsBackWhenFull(t *testing.T) {
	digest := strings.Repeat("2", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
	snap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-done", Namespace: "default"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:          apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			ManifestRef:    manifestRef,
			ArtifactDigest: digest,
			Triggered:      &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-5", FastletPodUID: "pod-5"},
		},
	}
	server, k8sClient, registry, fastlet := newAffinityTestServer(t, snap)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
	// Register 6 fastlets with TopK=2; fastlet-5 is busier than others but still has capacity.
	for i := 0; i < 6; i++ {
		used := 0
		if i == 5 {
			used = 4
		}
		registerAffinityFastlet(t, registry, &pool, fmt.Sprintf("fastlet-%d", i), fmt.Sprintf("pod-%d", i), fmt.Sprintf("10.0.0.%d", i+1), 8, used, true)
	}

	req := createRequest("sb-soft-hit")
	req.Image = manifestRef
	_, err := server.CreateSandbox(t.Context(), req)
	require.NoError(t, err)

	fastlet.mu.Lock()
	require.Equal(t, []string{"10.0.0.6"}, fastlet.createIPs, "soft affinity must prefer fastlet-5 ahead of TopK truncation")
	require.False(t, fastlet.createRequests[0].Sandbox.LocalOnly, "Succeeded snapshot must not set LocalOnly")
	fastlet.mu.Unlock()

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "sb-soft-hit"}, &persisted))
	pinned, err := assignment.PlacementAffinityFromAnnotation(&persisted)
	require.NoError(t, err)
	require.Nil(t, pinned, "soft affinity must not write AnnotationPlacementAffinity")

	// Now fill fastlet-5 to capacity: Succeeded soft affinity must fall back seamlessly to another fastlet.
	registerAffinityFastlet(t, registry, &pool, "fastlet-5", "pod-5", "10.0.0.6", 8, 8, true)
	req2 := createRequest("sb-soft-fallback")
	req2.Image = manifestRef
	_, err = server.CreateSandbox(t.Context(), req2)
	require.NoError(t, err)

	fastlet.mu.Lock()
	require.Len(t, fastlet.createIPs, 2)
	require.NotEqual(t, "10.0.0.6", fastlet.createIPs[1], "full preferred fastlet must fall back to another node")
	require.False(t, fastlet.createRequests[1].Sandbox.LocalOnly)
	fastlet.mu.Unlock()
}

func TestCreateSandboxSucceededWinsOverPublishingAndIsolatesNamespaces(t *testing.T) {
	digest := strings.Repeat("3", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
	pubSnap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-a-pub", Namespace: "default"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
			LocalConsumable: true,
			ManifestRef:     manifestRef,
			ArtifactDigest:  digest,
			Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-gone", FastletPodUID: "pod-gone"},
		},
	}
	succSnap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-b-succ", Namespace: "default"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:          apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			ManifestRef:    manifestRef,
			ArtifactDigest: digest,
			Triggered:      &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-b", FastletPodUID: "pod-b"},
		},
	}
	foreignPub := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-foreign", Namespace: "other-ns"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
			LocalConsumable: true,
			ManifestRef:     ocitemplate.Prefix + "r.example/ns/repo@sha256:" + strings.Repeat("4", 64),
			ArtifactDigest:  strings.Repeat("4", 64),
			Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-gone", FastletPodUID: "pod-gone"},
		},
	}
	server, k8sClient, registry, fastlet := newAffinityTestServer(t, pubSnap, succSnap, foreignPub)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
	registerAffinityFastlet(t, registry, &pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, true)
	registerAffinityFastlet(t, registry, &pool, "fastlet-b", "pod-b", "10.0.0.2", 8, 0, true)

	// Succeeded wins over Publishing for the same digest -> Preferred on fastlet-b, not Required on fastlet-gone.
	req := createRequest("sb-succ-wins")
	req.Image = manifestRef
	_, err := server.CreateSandbox(t.Context(), req)
	require.NoError(t, err)
	fastlet.mu.Lock()
	require.Equal(t, []string{"10.0.0.2"}, fastlet.createIPs)
	require.False(t, fastlet.createRequests[0].Sandbox.LocalOnly)
	fastlet.mu.Unlock()

	// Cross-namespace snapshot in other-ns must NOT trigger Required affinity in default.
	reqForeign := createRequest("sb-cross-ns")
	reqForeign.Image = foreignPub.Status.ManifestRef
	_, err = server.CreateSandbox(t.Context(), reqForeign)
	require.NoError(t, err)
	fastlet.mu.Lock()
	require.Len(t, fastlet.createRequests, 2)
	require.False(t, fastlet.createRequests[1].Sandbox.LocalOnly)
	fastlet.mu.Unlock()
}

func TestCreateSandboxHardAffinityPreSelectionFailureCreatesNoCRD(t *testing.T) {
	digest := strings.Repeat("5", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
	tests := []struct {
		name     string
		setup    func(*testing.T, *placement.InMemoryRegistry, *apiv1alpha2.SandboxPool)
		wantCode codes.Code
	}{
		{
			name: "full",
			setup: func(t *testing.T, registry *placement.InMemoryRegistry, pool *apiv1alpha2.SandboxPool) {
				registerAffinityFastlet(t, registry, pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 8, true)
				registerAffinityFastlet(t, registry, pool, "fastlet-b", "pod-b", "10.0.0.2", 8, 0, true)
			},
			wantCode: codes.ResourceExhausted,
		},
		{
			name: "not-ready",
			setup: func(t *testing.T, registry *placement.InMemoryRegistry, pool *apiv1alpha2.SandboxPool) {
				registerAffinityFastlet(t, registry, pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, false)
				registerAffinityFastlet(t, registry, pool, "fastlet-b", "pod-b", "10.0.0.2", 8, 0, true)
			},
			wantCode: codes.Unavailable,
		},
		{
			name: "gone-or-uid-changed",
			setup: func(t *testing.T, registry *placement.InMemoryRegistry, pool *apiv1alpha2.SandboxPool) {
				registerAffinityFastlet(t, registry, pool, "fastlet-a", "pod-a-new", "10.0.0.1", 8, 0, true)
				registerAffinityFastlet(t, registry, pool, "fastlet-b", "pod-b", "10.0.0.2", 8, 0, true)
			},
			wantCode: codes.FailedPrecondition,
		},
		{
			name: "incompatible-pool",
			setup: func(t *testing.T, registry *placement.InMemoryRegistry, pool *apiv1alpha2.SandboxPool) {
				otherPool := pool.DeepCopy()
				otherPool.Name = "pool-other"
				otherPool.UID = "pool-other-uid"
				registerAffinityFastlet(t, registry, otherPool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, true)
				registerAffinityFastlet(t, registry, pool, "fastlet-b", "pod-b", "10.0.0.2", 8, 0, true)
			},
			wantCode: codes.FailedPrecondition,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			snap := &apiv1alpha2.SandboxSnapshot{
				ObjectMeta: metav1.ObjectMeta{Name: "snap-pub", Namespace: "default"},
				Status: apiv1alpha2.SandboxSnapshotStatus{
					Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
					LocalConsumable: true,
					ManifestRef:     manifestRef,
					ArtifactDigest:  digest,
					Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-a", FastletPodUID: "pod-a"},
				},
			}
			server, k8sClient, registry, fastlet := newAffinityTestServer(t, snap)
			var pool apiv1alpha2.SandboxPool
			require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
			tc.setup(t, registry, &pool)

			req := createRequest("sb-reject-" + tc.name)
			req.Image = manifestRef
			_, err := server.CreateSandbox(t.Context(), req)
			require.Equal(t, tc.wantCode, status.Code(err))

			creates, _, _, _ := k8sClient.counts()
			require.Zero(t, creates, "pre-selection failure must never create a Sandbox CRD")
			fastlet.mu.Lock()
			require.Empty(t, fastlet.createRequests, "pre-selection failure must never call any Fastlet")
			fastlet.mu.Unlock()
		})
	}
}

func TestCreateSandboxHardAffinityProvisionRejectionNeverSwitchesCandidate(t *testing.T) {
	digest := strings.Repeat("6", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
	tests := []struct {
		name     string
		err      error
		wantCode codes.Code
	}{
		{
			name: "local-artifact-unavailable",
			err: &fastletapi.CreateCallError{
				Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
				Failure:     &fastletapi.FastletError{Code: fastletapi.ErrorLocalArtifactUnavailable, Message: "manifest missing locally"},
			},
			wantCode: codes.FailedPrecondition,
		},
		{
			name:     "capacity-rejected",
			err:      capacityRejection(),
			wantCode: codes.ResourceExhausted,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			snap := &apiv1alpha2.SandboxSnapshot{
				ObjectMeta: metav1.ObjectMeta{Name: "snap-pub", Namespace: "default"},
				Status: apiv1alpha2.SandboxSnapshotStatus{
					Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
					LocalConsumable: true,
					ManifestRef:     manifestRef,
					ArtifactDigest:  digest,
					Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-a", FastletPodUID: "pod-a"},
				},
			}
			server, k8sClient, registry, fastlet := newAffinityTestServer(t, snap)
			var pool apiv1alpha2.SandboxPool
			require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
			registerAffinityFastlet(t, registry, &pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, true)
			registerAffinityFastlet(t, registry, &pool, "fastlet-b", "pod-b", "10.0.0.2", 8, 0, true)
			fastlet.createFailures = map[string]error{"10.0.0.1": tc.err}

			req := createRequest("sb-prov-" + tc.name)
			req.Image = manifestRef
			_, err := server.CreateSandbox(t.Context(), req)
			require.Equal(t, tc.wantCode, status.Code(err))

			fastlet.mu.Lock()
			require.Equal(t, []string{"10.0.0.1"}, fastlet.createIPs, "hard affinity must never switch to fastlet-b")
			fastlet.mu.Unlock()

			// Newly created CRD was rolled back (Delete issued; CleanupFinalizer sets DeletionTimestamp).
			var rolledBack apiv1alpha2.Sandbox
			err = k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: req.RequestId}, &rolledBack)
			require.NoError(t, err)
			require.NotNil(t, rolledBack.DeletionTimestamp, "rejected hard-affinity create must roll back newly created CRD")
		})
	}
}

func TestCreateSandboxHardAffinityHotMapExpiryAndStaleEviction(t *testing.T) {
	digest := strings.Repeat("8", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
	server, k8sClient, _, _ := newAffinityTestServer(t)
	now := time.Now()
	server.now = func() time.Time { return now }
	server.recentSnapshotTTL = 30 * time.Second

	snap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-hot", Namespace: "default"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
			LocalConsumable: true,
			ManifestRef:     manifestRef,
			ArtifactDigest:  digest,
			Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-a", FastletPodUID: "pod-a"},
		},
	}
	server.recordPublishingSnapshot(snap)
	got, _ := server.resolveSnapshotAffinityWithSource(t.Context(), "default", manifestRef, apiv1alpha2.RuntimeFirecracker)
	require.Equal(t, placement.AffinityRequired, got.Mode)
	require.Equal(t, "fastlet-a", got.FastletName)

	// Once RouteCache observes the same snapshot as Failed, the stale hot-map entry must be ignored & evicted.
	failed := snap.DeepCopy()
	failed.Status.Phase = apiv1alpha2.SandboxSnapshotPhaseFailed
	failed.Status.LocalConsumable = false
	require.NoError(t, k8sClient.Create(t.Context(), failed))
	require.NoError(t, k8sClient.Status().Update(t.Context(), failed))
	got, _ = server.resolveSnapshotAffinityWithSource(t.Context(), "default", manifestRef, apiv1alpha2.RuntimeFirecracker)
	require.Equal(t, placement.AffinityNone, got.Mode)

	// Re-record under a fresh digest and verify TTL expiration.
	digest2 := strings.Repeat("9", 64)
	manifestRef2 := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest2
	snap2 := snap.DeepCopy()
	snap2.Name = "snap-hot-2"
	snap2.Status.ManifestRef = manifestRef2
	snap2.Status.ArtifactDigest = digest2
	server.recordPublishingSnapshot(snap2)
	got2, _ := server.resolveSnapshotAffinityWithSource(t.Context(), "default", manifestRef2, apiv1alpha2.RuntimeFirecracker)
	require.Equal(t, placement.AffinityRequired, got2.Mode)
	now = now.Add(31 * time.Second)
	got2, _ = server.resolveSnapshotAffinityWithSource(t.Context(), "default", manifestRef2, apiv1alpha2.RuntimeFirecracker)
	require.Equal(t, placement.AffinityNone, got2.Mode)
}

func TestCreateSandboxAdoptedIntentRecoversPublishingAffinityOnManifest404(t *testing.T) {
	digest := strings.Repeat("e", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
	snap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-pub", Namespace: "default"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
			LocalConsumable: true,
			ManifestRef:     manifestRef,
			ArtifactDigest:  digest,
			Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-b", FastletPodUID: "pod-b"},
		},
	}
	server, k8sClient, registry, fastlet := newAffinityTestServer(t, snap)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
	registerAffinityFastlet(t, registry, &pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, true)
	registerAffinityFastlet(t, registry, &pool, "fastlet-b", "pod-b", "10.0.0.2", 8, 2, true)

	// Pre-seed a durable Sandbox CR created during an earlier cross-replica lag
	// attempt that exited before persistPlacementAffinity: assigned to non-producing
	// fastlet-a with no AnnotationPlacementAffinity.
	req := createRequest("sb-adopted-404")
	req.Image = manifestRef
	specHash, err := CreateSpecHash(req)
	require.NoError(t, err)
	preExisting := sandboxFromCreateRequest(req, nil, nil, nil, nil, specHash)
	require.NoError(t, assignment.SetAssignmentAnnotation(preExisting, assignment.AssignmentEnvelope{
		Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-a", FastletPodUID: "pod-a", NodeName: "node-fastlet-a",
		Attempt: 1, InstanceGeneration: 1, RouteGeneration: 1, RuntimeInstanceID: "runtime-initial",
		RuntimeProfileHash: "runtime-hash", ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-hash",
	}))
	require.NoError(t, k8sClient.Create(t.Context(), preExisting))

	fastlet.createFailures = map[string]error{
		"10.0.0.1": &fastletapi.CreateCallError{
			Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
			Failure:     &fastletapi.FastletError{Code: fastletapi.ErrorRuntimeUnavailable, Message: "pull manifest failed: 404 Not Found (MANIFEST_UNKNOWN)", Retryable: true},
		},
	}

	// Retry with the same request_id adopts the existing CR (accepted.created=false),
	// gets 404 from fastlet-a, durably repairs AnnotationPlacementAffinity + assignment
	// to fastlet-b, and succeeds with LocalOnly=true.
	resp, err := server.CreateSandbox(t.Context(), req)
	require.NoError(t, err)
	require.NotNil(t, resp)

	fastlet.mu.Lock()
	require.Equal(t, []string{"10.0.0.1", "10.0.0.2"}, fastlet.createIPs)
	require.False(t, fastlet.createRequests[0].Sandbox.LocalOnly)
	require.True(t, fastlet.createRequests[1].Sandbox.LocalOnly)
	fastlet.mu.Unlock()

	var repaired apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: req.RequestId}, &repaired))
	pinned, err := assignment.PlacementAffinityFromAnnotation(&repaired)
	require.NoError(t, err)
	require.NotNil(t, pinned)
	require.Equal(t, "fastlet-b", pinned.FastletName)
	require.Equal(t, "pod-b", pinned.FastletPodUID)
	envelope, err := assignment.AssignmentFromAnnotation(&repaired)
	require.NoError(t, err)
	require.Equal(t, "fastlet-b", envelope.FastletName)
	require.Equal(t, int64(2), envelope.Attempt)

	// Adopted CR when producing fastlet-b is currently full: must still persist
	// AnnotationPlacementAffinity (for Controller recovery), keep the adopted CR
	// (no delete), and return ResourceExhausted.
	registerAffinityFastlet(t, registry, &pool, "fastlet-b", "pod-b", "10.0.0.2", 8, 8, true)
	reqFull := createRequest("sb-adopted-404-full")
	reqFull.Image = manifestRef
	specHashFull, err := CreateSpecHash(reqFull)
	require.NoError(t, err)
	preExistingFull := sandboxFromCreateRequest(reqFull, nil, nil, nil, nil, specHashFull)
	require.NoError(t, assignment.SetAssignmentAnnotation(preExistingFull, assignment.AssignmentEnvelope{
		Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-a", FastletPodUID: "pod-a", NodeName: "node-fastlet-a",
		Attempt: 1, InstanceGeneration: 1, RouteGeneration: 1, RuntimeInstanceID: "runtime-initial-full",
		RuntimeProfileHash: "runtime-hash", ResourceProfileHash: pool.Spec.SandboxResources.Hash(), InfraRevision: "infra-hash",
	}))
	require.NoError(t, k8sClient.Create(t.Context(), preExistingFull))

	_, err = server.CreateSandbox(t.Context(), reqFull)
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	var persistedFull apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: reqFull.RequestId}, &persistedFull))
	require.Nil(t, persistedFull.DeletionTimestamp, "adopted CR must not be deleted when producer is full")
	pinnedFull, err := assignment.PlacementAffinityFromAnnotation(&persistedFull)
	require.NoError(t, err)
	require.NotNil(t, pinnedFull, "required affinity must still be durably persisted on adopted CR")
	require.Equal(t, "fastlet-b", pinnedFull.FastletName)
}

func TestCreateSandboxManifest404RollsBackNewCRDWhenAffinityPatchFails(t *testing.T) {
	digest := strings.Repeat("f", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
	snap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-pub", Namespace: "default"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
			LocalConsumable: true,
			ManifestRef:     manifestRef,
			ArtifactDigest:  digest,
			Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-b", FastletPodUID: "pod-b"},
		},
	}
	server, k8sClient, registry, fastlet := newAffinityTestServer(t, snap)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
	server.RouteCache = fake.NewClientBuilder().WithScheme(k8sClient.Client.Scheme()).
		WithIndex(&apiv1alpha2.SandboxSnapshot{}, reconciler.SnapshotManifestRefIndex, reconciler.SnapshotManifestRefIndexValues).
		WithObjects(&pool).
		Build()
	registerAffinityFastlet(t, registry, &pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, true)
	registerAffinityFastlet(t, registry, &pool, "fastlet-b", "pod-b", "10.0.0.2", 8, 4, true)
	fastlet.createFailures = map[string]error{
		"10.0.0.1": &fastletapi.CreateCallError{
			Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
			Failure:     &fastletapi.FastletError{Code: fastletapi.ErrorRuntimeUnavailable, Message: "pull manifest failed: 404 Not Found", Retryable: true},
		},
	}
	k8sClient.patchError = errors.New("simulated persistent patch failure")

	req := createRequest("sb-404-patch-fail")
	req.Image = manifestRef
	_, err := server.CreateSandbox(t.Context(), req)
	require.Error(t, err)

	var rolledBack apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: req.RequestId}, &rolledBack))
	require.NotNil(t, rolledBack.DeletionTimestamp, "newly created CR must be rolled back if recovered affinity cannot be persisted")
}

func TestCreateSandboxCrossReplicaManifest404FallsBackToPublishingFastlet(t *testing.T) {
	digest := strings.Repeat("7", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
	snap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-pub", Namespace: "default"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
			LocalConsumable: true,
			ManifestRef:     manifestRef,
			ArtifactDigest:  digest,
			Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-b", FastletPodUID: "pod-b"},
		},
	}
	server, k8sClient, registry, fastlet := newAffinityTestServer(t, snap)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
	// Simulate cross-replica Informer lag: RouteCache has the pool, NOT the new Publishing snapshot.
	laggingCache := fake.NewClientBuilder().WithScheme(k8sClient.Client.Scheme()).
		WithIndex(&apiv1alpha2.SandboxSnapshot{}, reconciler.SnapshotManifestRefIndex, reconciler.SnapshotManifestRefIndexValues).
		WithObjects(&pool).
		Build()
	server.RouteCache = laggingCache

	// fastlet-a has lower load so unpinned scheduling picks fastlet-a first; fastlet-a returns registry 404.
	registerAffinityFastlet(t, registry, &pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, true)
	registerAffinityFastlet(t, registry, &pool, "fastlet-b", "pod-b", "10.0.0.2", 8, 4, true)
	fastlet.createFailures = map[string]error{
		"10.0.0.1": &fastletapi.CreateCallError{
			Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
			Failure:     &fastletapi.FastletError{Code: fastletapi.ErrorRuntimeUnavailable, Message: "pull manifest failed: 404 Not Found (MANIFEST_UNKNOWN)", Retryable: true},
		},
	}

	req := createRequest("sb-404-fallback")
	req.Image = manifestRef
	resp, err := server.CreateSandbox(t.Context(), req)
	require.NoError(t, err)
	require.NotNil(t, resp)

	fastlet.mu.Lock()
	require.Equal(t, []string{"10.0.0.1", "10.0.0.2"}, fastlet.createIPs)
	require.False(t, fastlet.createRequests[0].Sandbox.LocalOnly, "initial unpinned attempt had LocalOnly=false")
	require.True(t, fastlet.createRequests[1].Sandbox.LocalOnly, "404 fallback retry must set LocalOnly=true")
	fastlet.mu.Unlock()

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "sb-404-fallback"}, &persisted))
	pinned, err := assignment.PlacementAffinityFromAnnotation(&persisted)
	require.NoError(t, err)
	require.NotNil(t, pinned)
	require.Equal(t, "fastlet-b", pinned.FastletName)
	require.Equal(t, "pod-b", pinned.FastletPodUID)
	envelope, err := assignment.AssignmentFromAnnotation(&persisted)
	require.NoError(t, err)
	require.Equal(t, "fastlet-b", envelope.FastletName)
	require.Equal(t, int64(2), envelope.Attempt)
	_, _, lists, _ := k8sClient.counts()
	require.Equal(t, 1, lists, "exactly one fallback K8sClient.List should execute on manifest 404")

	// Hot map was warmed by the fallback: next create on the same replica goes straight to fastlet-b with 0 extra K8s lists!
	req2 := createRequest("sb-after-warm")
	req2.Image = manifestRef
	_, err = server.CreateSandbox(t.Context(), req2)
	require.NoError(t, err)
	_, _, listsAfter, _ := k8sClient.counts()
	require.Equal(t, 1, listsAfter, "warmed hot map avoids repeat APIServer fallback")
	fastlet.mu.Lock()
	require.Equal(t, "10.0.0.2", fastlet.createIPs[2])
	require.True(t, fastlet.createRequests[2].Sandbox.LocalOnly)
	fastlet.mu.Unlock()
}

func TestCreateSandboxPrunesRollingNodeCandidatesAndFailsFastWhenAllRolling(t *testing.T) {
	registerOnNode := func(t *testing.T, registry *placement.InMemoryRegistry, pool *apiv1alpha2.SandboxPool, name, podUID, ip, nodeName string, used int) {
		t.Helper()
		id := placement.NewFastletID(pool.Namespace, name)
		cpuCap := resource.MustParse("8")
		memCap := resource.MustParse("8Gi")
		cpuUsed := resource.MustParse(fmt.Sprintf("%d", used))
		memUsed := resource.MustParse(fmt.Sprintf("%dMi", used*512))
		registry.UpsertPod(placement.FastletInfo{
			ID:                  id,
			Namespace:           pool.Namespace,
			PoolName:            pool.Name,
			PoolUID:             string(pool.UID),
			PodName:             name,
			PodUID:              podUID,
			PodIP:               ip,
			NodeName:            nodeName,
			PodReady:            true,
			RuntimeName:         pool.Spec.Runtime,
			RuntimeProfileHash:  "runtime-hash",
			ResourceProfileHash: pool.Spec.SandboxResources.Hash(),
			InfraRevision:       "infra-hash",
			ResourceCapacity:    placement.ResourceDemand{CPU: cpuCap, Memory: memCap},
		})
		require.NoError(t, registry.ApplyHeartbeat(id, podUID, &fastletapi.HeartbeatResponse{
			FastletStatus: fastletapi.FastletStatus{
				FastletPodUID:       podUID,
				RuntimeReady:        true,
				InfraReady:          true,
				RuntimeProfileHash:  "runtime-hash",
				ResourceProfileHash: pool.Spec.SandboxResources.Hash(),
				InfraRevision:       "infra-hash",
				Admission: fastletapi.AdmissionStatus{
					Capacity: 8,
					Used:     used,
					Resources: &fastletapi.ResourceAdmissionStatus{
						Version:   "v2",
						Epoch:     "epoch-1",
						Revision:  1,
						State:     fastletapi.AdmissionStateOpen,
						Capacity:  fastletapi.SandboxResourceVector{CPU: cpuCap.String(), Memory: memCap.String()},
						Committed: fastletapi.SandboxResourceVector{CPU: cpuUsed.String(), Memory: memUsed.String()},
					},
				},
			},
			Sequence: 1,
		}, time.Now()))
	}

	nodeUnavailableErr := &fastletapi.CreateCallError{
		Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
		Failure: &fastletapi.FastletError{
			Code:      fastletapi.ErrorRuntimeUnavailable,
			Reason:    fastletapi.AdmissionReasonNodeRuntimeUnavailable,
			Message:   "node runtime is draining (/run/fast-sandbox/firecracker/draining)",
			Retryable: true,
		},
	}

	t.Run("skips_sibling_on_rolling_node_and_fails_over_to_healthy_node", func(t *testing.T) {
		server, k8sClient, registry, fastlet := newAffinityTestServer(t)
		var pool apiv1alpha2.SandboxPool
		require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
		// Place two lightly loaded Fastlets on rolling node-a and one busier Fastlet on healthy node-b
		// so initial TopK ranks both node-a Fastlets ahead of node-b.
		registerOnNode(t, registry, &pool, "fastlet-a1", "pod-a1", "10.0.0.1", "node-a", 0)
		registerOnNode(t, registry, &pool, "fastlet-a2", "pod-a2", "10.0.0.2", "node-a", 0)
		registerOnNode(t, registry, &pool, "fastlet-b1", "pod-b1", "10.0.0.3", "node-b", 4)

		fastlet.createFailures = map[string]error{
			"10.0.0.1": nodeUnavailableErr,
			"10.0.0.2": nodeUnavailableErr,
		}

		resp, err := server.CreateSandbox(t.Context(), createRequest("sb-rollout-failover"))
		require.NoError(t, err)
		require.NotNil(t, resp)

		fastlet.mu.Lock()
		require.Len(t, fastlet.createIPs, 2, "must skip sibling Fastlet on rolling node-a after first rejection")
		require.Contains(t, []string{"10.0.0.1", "10.0.0.2"}, fastlet.createIPs[0])
		require.Equal(t, "10.0.0.3", fastlet.createIPs[1])
		fastlet.mu.Unlock()
	})

	t.Run("fails_fast_with_resource_exhausted_when_all_nodes_rolling", func(t *testing.T) {
		server, k8sClient, registry, fastlet := newAffinityTestServer(t)
		var pool apiv1alpha2.SandboxPool
		require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
		registerOnNode(t, registry, &pool, "fastlet-a1", "pod-a1", "10.0.0.1", "node-a", 0)
		registerOnNode(t, registry, &pool, "fastlet-a2", "pod-a2", "10.0.0.2", "node-a", 0)

		fastlet.createFailures = map[string]error{
			"10.0.0.1": nodeUnavailableErr,
			"10.0.0.2": nodeUnavailableErr,
		}

		req := createRequest("sb-all-rolling")
		_, err := server.CreateSandbox(t.Context(), req)
		require.Equal(t, codes.ResourceExhausted, status.Code(err))

		fastlet.mu.Lock()
		require.Len(t, fastlet.createIPs, 1, "must prune remaining candidates on node-a and fail fast")
		fastlet.mu.Unlock()

		var persisted apiv1alpha2.Sandbox
		getErr := k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: req.RequestId}, &persisted)
		require.True(t, apierrors.IsNotFound(getErr) || persisted.DeletionTimestamp != nil, "rejected Sandbox CR must be rolled back")
	})
}

func testProtoVolume(claimName string, readOnly bool) *fastpathv2.SandboxVolume {
	return &fastpathv2.SandboxVolume{
		Name:      "vol-" + claimName,
		ClaimName: claimName,
		SizeBytes: apiv1alpha2.MinSandboxVolumeSize,
		ReadOnly:  readOnly,
		CacheMode: fastpathv2.VolumeCacheMode_VOLUME_CACHE_UNSAFE,
		Mounts:    []*fastpathv2.SandboxVolumeMount{{MountPath: "/mnt/" + claimName}},
	}
}

func TestCreateSandboxVolumeValidation(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)

	invalid := &fastpathv2.SandboxVolume{
		Name:      "workspace",
		ClaimName: "ws-1",
		SizeBytes: 1024, // below 64 MiB minimum
		Mounts:    []*fastpathv2.SandboxVolumeMount{{MountPath: "/mnt/workspace"}},
	}
	req := createRequest("sb-invalid-vol")
	req.Volumes = []*fastpathv2.SandboxVolume{invalid}
	_, err := server.CreateSandbox(t.Context(), req)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	var list apiv1alpha2.SandboxList
	require.NoError(t, k8sClient.List(t.Context(), &list))
	require.Empty(t, list.Items)
	fastlet.mu.Lock()
	require.Empty(t, fastlet.createRequests)
	fastlet.mu.Unlock()
}

func TestCreateSandboxVolumeAdmissionDeleteWaitAndReconcilerRelease(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	server.VolumeClaimTracker.ReleaseWaitTimeout = 2 * time.Second

	// 1. Create first RWO sandbox; verify Volumes persisted on CR, sent to Fastlet, and returned in SandboxInfo.
	req1 := createRequest("sb-vol-1")
	req1.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-1", false)}
	resp1, err := server.CreateSandbox(t.Context(), req1)
	require.NoError(t, err)
	require.Len(t, resp1.Sandbox.Volumes, 1)
	require.Equal(t, "ws-1", resp1.Sandbox.Volumes[0].ClaimName)

	var persisted1 apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "sb-vol-1"}, &persisted1))
	require.Len(t, persisted1.Spec.Volumes, 1)
	require.Equal(t, "ws-1", persisted1.Spec.Volumes[0].ClaimName)

	fastlet.mu.Lock()
	require.Len(t, fastlet.createRequests, 1)
	require.Len(t, fastlet.createRequests[0].Sandbox.Volumes, 1)
	require.Equal(t, "ws-1", fastlet.createRequests[0].Sandbox.Volumes[0].ClaimName)
	fastlet.mu.Unlock()

	// 2. Conflicting RWO and ROX creates fail fast before CR persistence or Fastlet call.
	reqConflictRWO := createRequest("sb-vol-conflict-rwo")
	reqConflictRWO.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-1", false)}
	_, err = server.CreateSandbox(t.Context(), reqConflictRWO)
	requireVolumeInUseError(t, err, "ws-1")

	reqConflictROX := createRequest("sb-vol-conflict-rox")
	reqConflictROX.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-1", true)}
	_, err = server.CreateSandbox(t.Context(), reqConflictROX)
	requireVolumeInUseError(t, err, "ws-1")

	var list apiv1alpha2.SandboxList
	require.NoError(t, k8sClient.List(t.Context(), &list))
	require.Len(t, list.Items, 1, "conflicting creates must not persist Sandbox CRs")
	fastlet.mu.Lock()
	require.Len(t, fastlet.createRequests, 1)
	fastlet.mu.Unlock()

	// 3. Idempotent retry of sb-vol-1 succeeds re-entrantly; conflicting same-name intent returns AlreadyExists without releasing ws-1.
	replayResp, err := server.CreateSandbox(t.Context(), req1)
	require.NoError(t, err)
	require.Equal(t, resp1.Sandbox.Identity.Uid, replayResp.Sandbox.Identity.Uid)

	conflictingSameName := createRequest("sb-vol-1")
	conflictingSameName.Image = "ubuntu:latest"
	conflictingSameName.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-1", false)}
	_, err = server.CreateSandbox(t.Context(), conflictingSameName)
	require.Equal(t, codes.AlreadyExists, status.Code(err))

	// ws-1 must still be held by sb-vol-1.
	_, err = server.CreateSandbox(t.Context(), reqConflictRWO)
	requireVolumeInUseError(t, err, "ws-1")

	// 4. DeleteSandbox returns immediately (non-blocking) and transitions claim to Releasing.
	_, err = server.DeleteSandbox(t.Context(), &fastpathv2.DeleteRequest{
		Sandbox: &fastpathv2.SandboxReference{
			NamespacedName: &fastpathv2.NamespacedName{Namespace: "default", Name: "sb-vol-1"},
		},
	})
	require.NoError(t, err)

	// 5. Immediate CreateSandbox on the same claimName waits until finalizer removal releases the Releasing channel.
	rec := &reconciler.SandboxReconciler{
		Client:                    k8sClient,
		Orchestrator:              server.Orchestrator,
		OnSandboxFinalizerRemoved: server.VolumeClaimTracker.Release,
	}
	create2Done := make(chan struct {
		resp *fastpathv2.CreateSandboxResponse
		err  error
	}, 1)
	go func() {
		req2 := createRequest("sb-vol-2")
		req2.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-1", false)}
		r, e := server.CreateSandbox(t.Context(), req2)
		create2Done <- struct {
			resp *fastpathv2.CreateSandboxResponse
			err  error
		}{resp: r, err: e}
	}()

	time.Sleep(25 * time.Millisecond)
	_, err = rec.Reconcile(t.Context(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "sb-vol-1"}})
	require.NoError(t, err)

	select {
	case res := <-create2Done:
		require.NoError(t, res.err)
		require.Equal(t, "sb-vol-2", res.resp.Sandbox.Identity.Name)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for CreateSandbox to wake after finalizer removal")
	}
}

func TestCreateSandboxVolumeRollbackOnCRCreateAndFastletFailures(t *testing.T) {
	t.Run("CR create failure immediately releases pending reservation", func(t *testing.T) {
		server, k8sClient, _, _ := newV2Server(t)
		k8sClient.mu.Lock()
		k8sClient.createError = errors.New("etcd unavailable")
		k8sClient.mu.Unlock()

		req1 := createRequest("sb-cr-fail")
		req1.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-cr", false)}
		_, err := server.CreateSandbox(t.Context(), req1)
		require.Error(t, err)

		k8sClient.mu.Lock()
		k8sClient.createError = nil
		k8sClient.mu.Unlock()

		// Claim must be immediately free with no Releasing wait.
		req2 := createRequest("sb-cr-ok")
		req2.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-cr", false)}
		_, err = server.CreateSandbox(t.Context(), req2)
		require.NoError(t, err)
	})

	t.Run("transient Fastlet Unavailable retains Active claim reservation", func(t *testing.T) {
		server, _, _, fastlet := newV2Server(t)
		fastlet.createFailure = errors.New("connection reset by peer")

		req1 := createRequest("sb-fl-unavailable")
		req1.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-retain", false)}
		_, err := server.CreateSandbox(t.Context(), req1)
		require.Equal(t, codes.Unavailable, status.Code(err))

		// Because the Sandbox CR remains persisted for Controller recovery, the claim must remain Active.
		fastlet.createFailure = nil
		req2 := createRequest("sb-fl-conflict")
		req2.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-retain", false)}
		_, err = server.CreateSandbox(t.Context(), req2)
		requireVolumeInUseError(t, err, "ws-retain")
	})

	t.Run("definitive Fastlet VolumeInUse fails without candidate retries and transitions to Releasing", func(t *testing.T) {
		server, k8sClient, registry, fastlet := newV2Server(t)
		second := testCandidate("fastlet-b", "pod-b", "10.0.0.2")
		registry.candidates = append(registry.candidates, second)
		registry.fastlets[second.ID] = second

		fastlet.createFailure = &fastletapi.CreateCallError{
			Disposition: fastletapi.CreateDispositionRejectedBeforeSideEffects,
			Failure: &fastletapi.FastletError{
				Code:    fastletapi.ErrorVolumeInUse,
				Message: "data-plane lock held",
			},
		}

		req1 := createRequest("sb-fl-vol-in-use")
		req1.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-dp", false)}
		_, err := server.CreateSandbox(t.Context(), req1)
		requireVolumeInUseError(t, err, "")

		fastlet.mu.Lock()
		require.Len(t, fastlet.createRequests, 1, "VolumeInUse must not retry other Fastlet candidates")
		fastlet.mu.Unlock()

		// CR was marked for deletion with CleanupFinalizer; once finalizer is removed, a new create succeeds.
		var deleting apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "sb-fl-vol-in-use"}, &deleting))
		require.NotNil(t, deleting.DeletionTimestamp)

		fastlet.createFailure = nil
		rec := &reconciler.SandboxReconciler{
			Client:                    k8sClient,
			Orchestrator:              server.Orchestrator,
			OnSandboxFinalizerRemoved: server.VolumeClaimTracker.Release,
		}
		_, err = rec.Reconcile(t.Context(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "sb-fl-vol-in-use"}})
		require.NoError(t, err)

		req2 := createRequest("sb-fl-vol-retry")
		req2.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-dp", false)}
		_, err = server.CreateSandbox(t.Context(), req2)
		require.NoError(t, err)
	})

	t.Run("FailedNeedsCleanup volume errors roll back CR and release claims", func(t *testing.T) {
		for _, tc := range []struct {
			name           string
			fastletCode    fastletapi.FastletErrorCode
			expectedCode   codes.Code
			expectedReason string
		}{
			{
				name:           "VolumeNotFound",
				fastletCode:    fastletapi.ErrorVolumeNotFound,
				expectedCode:   codes.NotFound,
				expectedReason: fastpathv2.ReasonVolumeNotFound,
			},
			{
				name:           "VolumeCapacityMismatch",
				fastletCode:    fastletapi.ErrorVolumeCapacityMismatch,
				expectedCode:   codes.InvalidArgument,
				expectedReason: fastpathv2.ReasonVolumeCapacityMismatch,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				server, k8sClient, _, fastlet := newV2Server(t)
				fastlet.createFailure = &fastletapi.CreateCallError{
					Disposition: fastletapi.CreateDispositionFailedNeedsCleanup,
					Failure: &fastletapi.FastletError{
						Code:    tc.fastletCode,
						Message: "volume attach failed on second drive",
					},
				}

				req1 := createRequest("sb-cleanup-" + strings.ToLower(tc.name))
				req1.Volumes = []*fastpathv2.SandboxVolume{
					testProtoVolume("ws-good", false),
					testProtoVolume("ws-bad", false),
				}
				_, err := server.CreateSandbox(t.Context(), req1)
				requireVolumeStatusError(t, err, tc.expectedCode, tc.expectedReason, "")

				var deleting apiv1alpha2.Sandbox
				require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: req1.RequestId}, &deleting))
				require.NotNil(t, deleting.DeletionTimestamp, "FailedNeedsCleanup volume error must mark newly created CR for deletion")

				fastlet.createFailure = nil
				rec := &reconciler.SandboxReconciler{
					Client:                    k8sClient,
					Orchestrator:              server.Orchestrator,
					OnSandboxFinalizerRemoved: server.VolumeClaimTracker.Release,
				}
				_, err = rec.Reconcile(t.Context(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: req1.RequestId}})
				require.NoError(t, err)

				req2 := createRequest("sb-after-cleanup-" + strings.ToLower(tc.name))
				req2.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-good", false)}
				_, err = server.CreateSandbox(t.Context(), req2)
				require.NoError(t, err)
			})
		}
	})

	t.Run("required affinity volume error with FailedNeedsCleanup rolls back CR and returns structured error", func(t *testing.T) {
		server, k8sClient, registry, fastlet := newV2Server(t)
		registry.candidates[0].Capabilities = []string{fastletapi.CapabilityRootfsBootCreate}
		registry.fastlets[registry.candidates[0].ID] = registry.candidates[0]

		var pool apiv1alpha2.SandboxPool
		require.NoError(t, k8sClient.Get(t.Context(), types.NamespacedName{Namespace: "default", Name: "pool-a"}, &pool))
		pool.Spec.Runtime = apiv1alpha2.RuntimeFirecracker
		pool.Spec.SandboxResources = apiv1alpha2.NewResourceAwareSandboxResourceProfile(resource.MustParse("1"), resource.MustParse("4Gi"), resource.MustParse("1"), resource.MustParse("1"), 128)
		require.NoError(t, k8sClient.Update(t.Context(), &pool))

		snap := &apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "snap-pub-vol"},
			Spec:       apiv1alpha2.SandboxSnapshotSpec{TemplateName: "catalog-key"},
			Status: apiv1alpha2.SandboxSnapshotStatus{
				Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
				LocalConsumable: true,
				Mode:            apiv1alpha2.SandboxSnapshotModeRootfsOnly,
				ManifestRef:     "s3://test/key/manifest.json",
				ArtifactDigest:  fmt.Sprintf("%064x", 9),
				Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-a", FastletPodUID: "pod-a"},
				ResourceLimits:  &apiv1alpha2.SnapshotResourceLimits{CPU: "500m", Memory: "1Gi"},
			},
		}
		require.NoError(t, k8sClient.Create(t.Context(), snap))

		fastlet.createFailure = &fastletapi.CreateCallError{
			Disposition: fastletapi.CreateDispositionFailedNeedsCleanup,
			Failure: &fastletapi.FastletError{
				Code:    fastletapi.ErrorVolumeNotFound,
				Message: "missing volume claim",
			},
		}

		req := &fastpathv2.CreateRootfsSandboxRequest{
			Create: createRequest("sb-req-aff-vol"),
			Source: &fastpathv2.CreateRootfsSandboxRequest_SnapshotName{SnapshotName: "snap-pub-vol"},
		}
		req.Create.Image = "catalog-key"
		req.Create.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-aff", false)}

		_, err := server.CreateRootfsSandbox(t.Context(), req)
		requireVolumeStatusError(t, err, codes.NotFound, fastpathv2.ReasonVolumeNotFound, "")

		var deleting apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "sb-req-aff-vol"}, &deleting))
		require.NotNil(t, deleting.DeletionTimestamp)

		fastlet.createFailure = nil
		rec := &reconciler.SandboxReconciler{
			Client:                    k8sClient,
			Orchestrator:              server.Orchestrator,
			OnSandboxFinalizerRemoved: server.VolumeClaimTracker.Release,
		}
		_, err = rec.Reconcile(t.Context(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "sb-req-aff-vol"}})
		require.NoError(t, err)

		nextReq := createRequest("sb-after-aff")
		nextReq.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-aff", false)}
		_, err = server.CreateSandbox(t.Context(), nextReq)
		require.NoError(t, err)
	})
}

func TestCreateRootfsSandboxConflictingReplayPreservesLiveRWOClaim(t *testing.T) {
	server, k8sClient, registry, _ := newV2Server(t)
	registry.candidates[0].Capabilities = []string{fastletapi.CapabilityRootfsBootCreate}
	registry.fastlets[registry.candidates[0].ID] = registry.candidates[0]

	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(t.Context(), types.NamespacedName{Namespace: "default", Name: "pool-a"}, &pool))
	pool.Spec.Runtime = apiv1alpha2.RuntimeFirecracker
	pool.Spec.SandboxResources = apiv1alpha2.NewResourceAwareSandboxResourceProfile(resource.MustParse("1"), resource.MustParse("4Gi"), resource.MustParse("1"), resource.MustParse("1"), 128)
	require.NoError(t, k8sClient.Update(t.Context(), &pool))

	snap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "snap-rootfs-vol"},
		Spec:       apiv1alpha2.SandboxSnapshotSpec{TemplateName: "catalog-key"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:          apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			Mode:           apiv1alpha2.SandboxSnapshotModeRootfsOnly,
			ManifestRef:    "s3://test/key/manifest.json",
			ArtifactDigest: fmt.Sprintf("%064x", 11),
			ResourceLimits: &apiv1alpha2.SnapshotResourceLimits{CPU: "500m", Memory: "1Gi"},
		},
	}
	require.NoError(t, k8sClient.Create(t.Context(), snap))

	reqLive := &fastpathv2.CreateRootfsSandboxRequest{
		Create: createRequest("sb-live"),
		Source: &fastpathv2.CreateRootfsSandboxRequest_SnapshotName{SnapshotName: "snap-rootfs-vol"},
	}
	reqLive.Create.Image = "catalog-key"
	reqLive.Create.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-live", false)}
	liveResp, err := server.CreateRootfsSandbox(t.Context(), reqLive)
	require.NoError(t, err)

	// Valid idempotent replay succeeds without disrupting ws-live.
	replayResp, err := server.CreateRootfsSandbox(t.Context(), reqLive)
	require.NoError(t, err)
	require.Equal(t, liveResp.Sandbox.Identity.Uid, replayResp.Sandbox.Identity.Uid)

	// Conflicting replay with same RequestId/Source/Resources but different Volumes must fail with AlreadyExists
	// and must NEVER evict or orphan ws-live from VolumeClaimTracker.
	reqConflict := &fastpathv2.CreateRootfsSandboxRequest{
		Create: createRequest("sb-live"),
		Source: &fastpathv2.CreateRootfsSandboxRequest_SnapshotName{SnapshotName: "snap-rootfs-vol"},
	}
	reqConflict.Create.Image = "catalog-key"
	reqConflict.Create.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-other", false)}
	_, err = server.CreateRootfsSandbox(t.Context(), reqConflict)
	require.Equal(t, codes.AlreadyExists, status.Code(err))

	// A second RWO writer on ws-live MUST still be blocked with ReasonVolumeInUse.
	reqSecondWriter := createRequest("sb-second-writer")
	reqSecondWriter.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-live", false)}
	_, err = server.CreateSandbox(t.Context(), reqSecondWriter)
	requireVolumeInUseError(t, err, "ws-live")

	// ws-other must remain free (pending token was canceled cleanly).
	reqOther := createRequest("sb-other-ok")
	reqOther.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-other", false)}
	_, err = server.CreateSandbox(t.Context(), reqOther)
	require.NoError(t, err)
}

func TestCreateSandboxAmbiguousCRCreateRetainsReservationUntilReconciled(t *testing.T) {
	t.Run("committed CR with lost response and expired caller ctx promotes to Active", func(t *testing.T) {
		server, k8sClient, _, _ := newV2Server(t)
		defer server.VolumeClaimTracker.Close()

		ctx, cancel := context.WithCancel(t.Context())
		k8sClient.mu.Lock()
		k8sClient.createFn = func(createCtx context.Context, obj client.Object, opts ...client.CreateOption) error {
			// Persist the CR as if apiserver committed it, then drop response and expire caller ctx.
			if err := k8sClient.Client.Create(context.Background(), obj, opts...); err != nil {
				return err
			}
			cancel()
			return context.DeadlineExceeded
		}
		k8sClient.mu.Unlock()

		// Wrap Get to respect caller ctx cancellation while letting detached background probe succeed.
		origClient := k8sClient.Client
		k8sClient.Client = &ctxAwareGetClient{Client: origClient}

		req1 := createRequest("sb-ambig-committed")
		req1.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-ambig", false)}
		_, err := server.CreateSandbox(ctx, req1)
		require.Error(t, err)

		// Reset create hook; a second RWO writer MUST still be blocked with ReasonVolumeInUse.
		k8sClient.mu.Lock()
		k8sClient.createFn = nil
		k8sClient.mu.Unlock()

		req2 := createRequest("sb-ambig-conflict")
		req2.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-ambig", false)}
		_, err = server.CreateSandbox(t.Context(), req2)
		requireVolumeInUseError(t, err, "ws-ambig")
	})

	t.Run("ambiguous write with temporary apiserver outage retains hold until NotFound is confirmed", func(t *testing.T) {
		server, k8sClient, _, _ := newV2Server(t)
		server.VolumeClaimTracker.ambiguousPollInterval = 15 * time.Millisecond
		defer server.VolumeClaimTracker.Close()

		k8sClient.mu.Lock()
		k8sClient.createFn = func(context.Context, client.Object, ...client.CreateOption) error {
			// Do not persist CR; simulate network failure on both Create and Get.
			k8sClient.mu.Lock()
			k8sClient.getError = errors.New("apiserver temporarily unreachable")
			k8sClient.mu.Unlock()
			return errors.New("connection reset by peer")
		}
		k8sClient.mu.Unlock()

		req1 := createRequest("sb-ambig-outage")
		req1.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-outage", false)}
		_, err := server.CreateSandbox(t.Context(), req1)
		require.Error(t, err)

		// While apiserver read-back is failing, the pending hold MUST stay in place.
		k8sClient.mu.Lock()
		k8sClient.createFn = nil
		k8sClient.mu.Unlock()

		// Use RouteCache (not affected by getError) for getPool; Reserve must fail fast with ReasonVolumeInUse.
		reqConflict := createRequest("sb-outage-conflict")
		reqConflict.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-outage", false)}
		_, err = server.CreateSandbox(t.Context(), reqConflict)
		requireVolumeInUseError(t, err, "ws-outage")

		// Restore apiserver connectivity; background probe confirms NotFound and releases the hold.
		k8sClient.mu.Lock()
		k8sClient.getError = nil
		k8sClient.mu.Unlock()

		require.Eventually(t, func() bool {
			reqRetry := createRequest("sb-outage-recovered")
			reqRetry.Volumes = []*fastpathv2.SandboxVolume{testProtoVolume("ws-outage", false)}
			_, retryErr := server.CreateSandbox(t.Context(), reqRetry)
			return retryErr == nil
		}, 2*time.Second, 20*time.Millisecond)
	})
}

type ctxAwareGetClient struct {
	client.Client
}

func (c *ctxAwareGetClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func TestDeleteSandboxProactivelyDispatchesFastletRuntimeDelete(t *testing.T) {
	server, k8sClient, _, fastlet := newV2Server(t)
	created, err := server.CreateSandbox(t.Context(), createRequest("sb-proactive-del"))
	require.NoError(t, err)

	var sandbox apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Client.Get(t.Context(), types.NamespacedName{Namespace: "default", Name: "sb-proactive-del"}, &sandbox))
	sandbox.Finalizers = []string{"sandbox.fast.io/cleanup"}
	// Simulate unprojected status in RouteCache to verify proactive dispatch
	// still resolves the authoritative assignment annotation.
	sandbox.Status.Placement = apiv1alpha2.PlacementStatus{}
	require.NoError(t, k8sClient.Client.Status().Update(t.Context(), &sandbox))
	require.NoError(t, k8sClient.Client.Update(t.Context(), &sandbox))

	doneCh := make(chan error, 1)
	server.proactiveDeleteDone = func(key types.NamespacedName, delErr error) {
		if key.Name == "sb-proactive-del" {
			doneCh <- delErr
		}
	}

	_, err = server.DeleteSandbox(t.Context(), &fastpathv2.DeleteRequest{
		Sandbox: &fastpathv2.SandboxReference{
			NamespacedName: &fastpathv2.NamespacedName{Name: "sb-proactive-del", Namespace: "default"},
			ExpectedUid:    created.Sandbox.GetIdentity().GetUid(),
		},
	})
	require.NoError(t, err)

	select {
	case delErr := <-doneCh:
		require.NoError(t, delErr)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for proactive Fastlet runtime delete")
	}

	fastlet.mu.Lock()
	require.Len(t, fastlet.deleteReqs, 1)
	require.Equal(t, created.Sandbox.GetIdentity().GetUid(), fastlet.deleteReqs[0].Identity.SandboxUID)
	require.False(t, fastlet.deleteReqs[0].ReleasePaused)
	require.Zero(t, fastlet.deleteReqs[0].WaitMillis)
	fastlet.mu.Unlock()
}

func TestNativeTemplateHotSnapshotRevalidatedWhenOlderSucceededRemainsInRouteCache(t *testing.T) {
	now := time.Unix(1_800_000_000, 0).UTC()
	older := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "snap-old",
			Namespace:         "default",
			CreationTimestamp: metav1.NewTime(now.Add(-10 * time.Minute)),
		},
		Spec: apiv1alpha2.SandboxSnapshotSpec{TemplateName: "native-tpl"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:       apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			ManifestRef: "s3://bucket/native-tpl/old.json",
			Triggered:   &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-old", FastletPodUID: "uid-old"},
		},
	}
	server, _, _, _ := newAffinityTestServer(t, older)
	server.now = func() time.Time { return now }

	// Record a newer durable Publishing snapshot in the hot map, then simulate TTL deletion
	// so K8sClient returns NotFound while RouteCache still holds snap-old.
	newer := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "snap-ttl-gone",
			Namespace:         "default",
			UID:               "uid-snap-ttl-gone",
			CreationTimestamp: metav1.NewTime(now.Add(-time.Second)),
		},
		Spec: apiv1alpha2.SandboxSnapshotSpec{TemplateName: "native-tpl"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
			LocalConsumable: true,
			ManifestRef:     "s3://bucket/native-tpl/new.json",
			Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-gone", FastletPodUID: "uid-gone"},
		},
	}
	server.recordPublishingSnapshot(newer)

	affinity, source, _, err := server.resolveSnapshotAffinity(t.Context(), "default", "native-tpl", apiv1alpha2.RuntimeFirecracker)
	require.NoError(t, err)
	require.NotEqual(t, placement.AffinityRequired, affinity.Mode, "TTL-deleted snapshot must not stay hard-pinned")
	require.Empty(t, source)
	_, _, stillHot := server.lookupRecentPublishingSnapshot("default", "native-tpl", nil, nil)
	require.False(t, stillHot)
}

func TestValidateCreateRequestUsesServerClock(t *testing.T) {
	server, _, _, _ := newV2Server(t)
	fixedNow := time.Unix(1_700_000_000, 0).UTC()
	server.now = func() time.Time { return fixedNow }

	req := createRequest("clock-sb")
	req.ExpiresAtUnixSeconds = fixedNow.Add(10 * time.Second).Unix()
	require.NoError(t, server.validateCreateRequest(req))

	req.ExpiresAtUnixSeconds = fixedNow.Unix()
	require.Error(t, server.validateCreateRequest(req))
}

func TestLoadExistingCreateIntentHonorsPersistedRequiredAffinity(t *testing.T) {
	server, k8sClient, registry, _ := newV2Server(t)
	pinned := testCandidate("pinned", "pinned", "10.0.0.9")
	other := testCandidate("other", "other", "10.0.0.2")
	registry.candidates = []placement.FastletInfo{other, pinned}
	registry.fastlets[pinned.ID] = pinned
	registry.fastlets[other.ID] = other

	req := createRequest("sb-pinned-replay")
	specHash, err := CreateSpecHash(req)
	require.NoError(t, err)
	existing := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:       req.RequestId,
			Namespace:  "default",
			UID:        "uid-pinned",
			Finalizers: []string{assignment.CleanupFinalizer},
			Annotations: map[string]string{
				assignment.AnnotationRequestID:      req.RequestId,
				assignment.AnnotationCreateSpecHash: specHash,
			},
		},
		Spec: apiv1alpha2.SandboxSpec{Image: req.Image, PoolRef: req.PoolRef},
	}
	require.NoError(t, assignment.SetPlacementAffinityAnnotation(existing, assignment.PlacementAffinity{
		Mode:          assignment.PlacementAffinityModeRequired,
		FastletName:   pinned.PodName,
		FastletPodUID: pinned.PodUID,
	}))
	require.NoError(t, k8sClient.Create(t.Context(), existing))

	otherEnv, err := orchestration.AssignmentForCandidate(other, 1, 1, 1, "rt-other")
	require.NoError(t, err)
	plan := plannedCreate{
		sandbox:    existing.DeepCopy(),
		candidates: []placement.FastletInfo{other},
		assignment: otherEnv,
		parameters: orchestration.RuntimeParameters{
			RuntimeName:         other.RuntimeName,
			RuntimeProfileHash:  other.RuntimeProfileHash,
			ResourceProfileHash: other.ResourceProfileHash,
			InfraRevision:       other.InfraRevision,
		},
		poolRuntime: apiv1alpha2.RuntimeContainer,
	}
	accepted, found, err := server.loadExistingCreateIntent(t.Context(), plan)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, pinned.PodName, accepted.assignment.FastletName)
	require.Equal(t, pinned.PodUID, accepted.assignment.FastletPodUID)
}

func (s *Server) validateCreateRequest(request *fastpathv2.CreateSandboxRequest) error {
	_, err := s.parseCreateRequest(request)
	return err
}

func (s *Server) lookupRecentPublishingSnapshot(namespace, reference string, staleNames map[string]struct{}, supersededBy *apiv1alpha2.SandboxSnapshot) (placement.FastletAffinity, string, bool) {
	aff, name, _, ok := s.lookupRecentPublishingSnapshotEntry(namespace, reference, staleNames, supersededBy)
	return aff, name, ok
}

func TestDeleteRecentPublishingSnapshotDoesNotEvictNewerSnapshot(t *testing.T) {
	server, _, _, _ := newV2Server(t)
	newer := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-new", Namespace: "default"},
		Spec:       apiv1alpha2.SandboxSnapshotSpec{TemplateName: "shared-tpl"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
			LocalConsumable: true,
			ManifestRef:     "s3://bucket/shared-tpl/v2/manifest.json",
			Triggered: &apiv1alpha2.SnapshotTrigger{
				FastletName:   "fastlet-b",
				FastletPodUID: "pod-b",
			},
		},
	}
	server.recordPublishingSnapshot(newer)
	server.deleteRecentPublishingSnapshot("default", "shared-tpl", "snap-old")

	aff, name, ok := server.lookupRecentPublishingSnapshot("default", "shared-tpl", nil, nil)
	require.True(t, ok, "conditional delete for snap-old must not evict snap-new")
	require.Equal(t, "snap-new", name)
	require.Equal(t, "fastlet-b", aff.FastletName)
}
