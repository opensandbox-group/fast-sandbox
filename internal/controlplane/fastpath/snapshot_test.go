package fastpath

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	orchestration "fast-sandbox/internal/controlplane/orchestrator"
	"fast-sandbox/internal/controlplane/placement"
	"fast-sandbox/internal/controlplane/reconciler"
	"fast-sandbox/internal/observability"
	"fast-sandbox/internal/observability/observabilitytest"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// newSnapshotServer builds a Server whose default namespace holds one
// Ready, assigned Sandbox on fastlet-a.
func newSnapshotServer(t *testing.T) (*Server, *countingUIDClient, *fastpathFastlet) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	baseClient := fake.NewClientBuilder().WithScheme(scheme).
		WithIndex(&apiv1alpha2.SandboxSnapshot{}, reconciler.SnapshotManifestRefIndex, reconciler.SnapshotManifestRefIndexValues).
		WithIndex(&apiv1alpha2.SandboxSnapshot{}, reconciler.SnapshotNonTerminalIndex, reconciler.SnapshotNonTerminalIndexValues).
		WithIndex(&apiv1alpha2.SandboxSnapshot{}, reconciler.SnapshotTemplateNameIndex, reconciler.SnapshotTemplateNameIndexValues).
		WithStatusSubresource(&apiv1alpha2.Sandbox{}, &apiv1alpha2.SandboxSnapshot{}).
		WithObjects(assignedReadySandbox(t, "sandbox-a", "sandbox-uid-a"), assignedReadySandbox(t, "sandbox-b", "sandbox-uid-b"), assignedReadySandbox(t, "sandbox-c", "sandbox-uid-c")).
		Build()
	k8sClient := &countingUIDClient{Client: baseClient}
	candidate := testCandidate("fastlet-a", "pod-a", "10.0.0.1")
	registry := &fastpathRegistry{
		candidates: []placement.FastletInfo{candidate},
		fastlets:   map[placement.FastletID]placement.FastletInfo{candidate.ID: candidate},
	}
	fastlet := &fastpathFastlet{}
	orchestrator := &orchestration.Orchestrator{Client: k8sClient, Registry: registry, FastletClient: fastlet}
	return &Server{K8sClient: k8sClient, RouteCache: baseClient, Orchestrator: orchestrator, snapshotPollBackoff: []time.Duration{time.Millisecond, 2 * time.Millisecond}}, k8sClient, fastlet
}

func assignedReadySandbox(t *testing.T, name, uid string) *apiv1alpha2.Sandbox {
	t.Helper()
	sandbox := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default", UID: types.UID(uid)},
		Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a"},
	}
	envelope := assignment.AssignmentEnvelope{
		Version: assignment.AssignmentEnvelopeVersion, FastletName: "fastlet-a", FastletPodUID: "pod-a", NodeName: "node-a",
		Attempt: 1, InstanceGeneration: 1, RouteGeneration: 1, RuntimeInstanceID: "runtime-" + name,
		RuntimeProfileHash: "runtime-hash", ResourceProfileHash: "resource-hash", InfraRevision: "infra-hash",
	}
	require.NoError(t, assignment.SetAssignmentAnnotation(sandbox, envelope))
	sandbox.Status = apiv1alpha2.SandboxStatus{
		Placement: apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1},
		Runtime:   apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimeReady, Generation: 1},
		DataPlane: apiv1alpha2.DataPlaneStatus{State: apiv1alpha2.DataPlaneReady, RouteGeneration: 1},
	}
	return sandbox
}

func snapshotCreateRequest(requestID, templateName string) *fastpathv2.CreateSandboxSnapshotRequest {
	return snapshotCreateRequestOn("sandbox-a", "sandbox-uid-a", requestID, templateName)
}

func snapshotCreateRequestOn(sandbox, uid, requestID, templateName string) *fastpathv2.CreateSandboxSnapshotRequest {
	return &fastpathv2.CreateSandboxSnapshotRequest{
		RequestId: requestID, TemplateName: templateName,
		Sandbox: &fastpathv2.SandboxReference{
			NamespacedName: &fastpathv2.NamespacedName{Name: sandbox, Namespace: "default"},
			ExpectedUid:    uid,
		},
	}
}

func TestCreateSandboxSnapshotPersistsTriggersAndProjects(t *testing.T) {
	server, k8sClient, _ := newSnapshotServer(t)
	response, err := server.CreateSandboxSnapshot(context.Background(), snapshotCreateRequest("snap-a", "app-v2"))
	require.NoError(t, err)
	require.Equal(t, "snap-a", response.Snapshot.Identity.GetName())
	require.Equal(t, fastpathv2.SnapshotPhase_SNAPSHOT_PHASE_SUCCEEDED, response.Snapshot.Phase)
	require.Equal(t, "app-v2", response.Snapshot.TemplateName)
	require.Equal(t, "fastlet-a", response.Snapshot.FastletName)
	require.NotEmpty(t, response.Snapshot.Identity.GetUid())

	var persisted apiv1alpha2.SandboxSnapshot
	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "snap-a"}, &persisted))
	require.Equal(t, "sandbox-a", persisted.Spec.SandboxRef.Name)
	require.Equal(t, types.UID("sandbox-uid-a"), persisted.Spec.SandboxRef.UID)
	require.Equal(t, "app-v2", persisted.Spec.TemplateName)
	require.NotEmpty(t, persisted.Annotations[assignment.AnnotationCreateSpecHash])
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseSucceeded, persisted.Status.Phase)
	require.Equal(t, "fastlet-a", persisted.Status.FastletName)
	require.NotEmpty(t, persisted.Status.SnapshotID)
	require.Contains(t, persisted.Finalizers, assignment.SnapshotCleanupFinalizer, "protect artifacts before the direct Fastlet trigger")
	require.Equal(t, "pool-a", persisted.Annotations[assignment.AnnotationSnapshotPoolRef])
}

func TestCreateSandboxSnapshotReplaysIdempotently(t *testing.T) {
	server, k8sClient, _ := newSnapshotServer(t)
	_, err := server.CreateSandboxSnapshot(context.Background(), snapshotCreateRequest("snap-a", "app-v2"))
	require.NoError(t, err)
	response, err := server.CreateSandboxSnapshot(context.Background(), snapshotCreateRequest("snap-a", "app-v2"))
	require.NoError(t, err)
	require.Equal(t, "snap-a", response.Snapshot.Identity.GetName())
	var list apiv1alpha2.SandboxSnapshotList
	require.NoError(t, k8sClient.Client.List(context.Background(), &list, client.InNamespace("default")))
	require.Len(t, list.Items, 1, "replay must not persist a second object")
}

func TestCreateOCISnapshotWithoutTemplateName(t *testing.T) {
	server, k8sClient, _ := newSnapshotServer(t)
	for _, name := range []string{"sandbox-a", "sandbox-b"} {
		var sandbox apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: name}, &sandbox))
		sandbox.Spec.Image = "oci://r.example/ns/template:base"
		require.NoError(t, k8sClient.Update(t.Context(), &sandbox))
		request := snapshotCreateRequest("snapshot-"+name, "")
		request.Sandbox.NamespacedName.Name = name
		request.Sandbox.ExpectedUid = string(sandbox.UID)
		response, err := server.CreateSandboxSnapshot(t.Context(), request)
		require.NoError(t, err, "independent unnamed OCI snapshots must not share a template-name fence")
		require.NotEmpty(t, response.Snapshot.SnapshotId)
		require.Empty(t, response.Snapshot.TemplateName)
	}
}

func TestNativeSnapshotStillRequiresTemplateName(t *testing.T) {
	server, _, _ := newSnapshotServer(t)
	_, err := server.CreateSandboxSnapshot(t.Context(), snapshotCreateRequest("snapshot-a", ""))
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.ErrorContains(t, err, "template_name is required for a native snapshot")
}

func snapshotModeRequest(requestID, templateName string, mode fastpathv2.SnapshotMode) *fastpathv2.CreateSandboxSnapshotRequest {
	request := snapshotCreateRequest(requestID, templateName)
	request.Mode = mode
	return request
}

// setSandboxImage repoints one fixture Sandbox at a different image.
func setSandboxImage(t *testing.T, server *Server, name, image string) {
	t.Helper()
	var sandbox apiv1alpha2.Sandbox
	require.NoError(t, server.K8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: name}, &sandbox))
	sandbox.Spec.Image = image
	require.NoError(t, server.K8sClient.Update(t.Context(), &sandbox))
}

// grantRootfsOnlyCapability marks the assigned fastlet as rootfs-only
// capable with an observed heartbeat, mirroring a heartbeat that carries
// the capability.
func grantRootfsOnlyCapability(t *testing.T, server *Server) {
	t.Helper()
	registry, ok := server.Orchestrator.Registry.(*fastpathRegistry)
	require.True(t, ok)
	registry.mu.Lock()
	defer registry.mu.Unlock()
	id := placement.NewFastletID("default", "fastlet-a")
	candidate := registry.fastlets[id]
	candidate.Capabilities = []string{fastletapi.CapabilityRootfsOnlySnapshots}
	candidate.LastHeartbeat = time.Now()
	registry.fastlets[id] = candidate
}

func TestCreateSandboxSnapshotRejectsUnknownMode(t *testing.T) {
	server, _, _ := newSnapshotServer(t)
	_, err := server.CreateSandboxSnapshot(t.Context(), snapshotModeRequest("snapshot-a", "app-v2", fastpathv2.SnapshotMode(42)))
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	require.ErrorContains(t, err, "unknown snapshot mode")
}

func TestCreateSandboxSnapshotRootfsOnlyForNativeRequiresCapability(t *testing.T) {
	// Version skew, confirmed: the assigned fastlet observed a heartbeat and
	// advertises only the OCI rootfs-only capability (an old build without
	// native capture support). The gate is the same capability fence as the
	// OCI path: deterministic Unimplemented, the one-shot object terminates
	// Failed, and no dispatch ever reaches the fastlet.
	server, k8sClient, fastlet := newSnapshotServer(t)
	markFastletObserved(t, server, []string{fastletapi.CapabilityRootfsOnlySnapshots})

	_, err := server.CreateSandboxSnapshot(t.Context(), snapshotModeRequest("snap-rootfs", "app-v2", fastpathv2.SnapshotMode_SNAPSHOT_MODE_ROOTFS_ONLY))
	require.Equal(t, codes.Unimplemented, status.Code(err))
	require.ErrorContains(t, err, "does not advertise capability")
	require.ErrorContains(t, err, fastletapi.CapabilityNativeRootfsOnlySnapshots)

	fastlet.mu.Lock()
	defer fastlet.mu.Unlock()
	require.Empty(t, fastlet.snapshotSpecs, "the gated dispatch must never reach the fastlet")
	var persisted apiv1alpha2.SandboxSnapshot
	require.NoError(t, k8sClient.Client.Get(t.Context(), types.NamespacedName{Namespace: "default", Name: "snap-rootfs"}, &persisted))
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseFailed, persisted.Status.Phase)
	require.Equal(t, apiv1alpha2.SandboxSnapshotModeRootfsOnly, persisted.Spec.Mode)
}

func TestCreateSandboxSnapshotRootfsOnlyForNative(t *testing.T) {
	// Native (S3 artifact) sandboxes follow the same capability-based gate
	// as the OCI path: an assigned fastlet advertising the native rootfs-only
	// capability accepts the request, the intent is persisted, and the
	// dispatch carries the RootfsOnly mode.
	server, k8sClient, fastlet := newSnapshotServer(t)
	markFastletObserved(t, server, []string{fastletapi.CapabilityRootfsOnlySnapshots, fastletapi.CapabilityNativeRootfsOnlySnapshots})

	request := snapshotModeRequest("snap-rootfs", "app-v2", fastpathv2.SnapshotMode_SNAPSHOT_MODE_ROOTFS_ONLY)
	response, err := server.CreateSandboxSnapshot(t.Context(), request)
	require.NoError(t, err)
	require.Equal(t, fastpathv2.SnapshotMode_SNAPSHOT_MODE_ROOTFS_ONLY, response.Snapshot.Mode)

	fastlet.mu.Lock()
	dispatched := append([]fastletapi.SnapshotSpec(nil), fastlet.snapshotSpecs...)
	fastlet.mu.Unlock()
	require.Len(t, dispatched, 1)
	require.Equal(t, fastletapi.SnapshotModeRootfsOnly, dispatched[0].Mode)

	var persisted apiv1alpha2.SandboxSnapshot
	require.NoError(t, k8sClient.Client.Get(t.Context(), types.NamespacedName{Namespace: "default", Name: "snap-rootfs"}, &persisted))
	require.Equal(t, apiv1alpha2.SandboxSnapshotModeRootfsOnly, persisted.Spec.Mode)
	require.Equal(t, apiv1alpha2.SandboxSnapshotModeRootfsOnly, persisted.Status.Mode)

	// The identical replay is idempotent and reports the produced mode.
	response, err = server.CreateSandboxSnapshot(t.Context(), request)
	require.NoError(t, err)
	require.Equal(t, fastpathv2.SnapshotMode_SNAPSHOT_MODE_ROOTFS_ONLY, response.Snapshot.Mode)
}

func TestCreateSandboxSnapshotRootfsOnlyForOCI(t *testing.T) {
	server, k8sClient, fastlet := newSnapshotServer(t)
	setSandboxImage(t, server, "sandbox-a", ocitemplate.Prefix+"r.example/ns/template:base")
	grantRootfsOnlyCapability(t, server)

	request := snapshotModeRequest("snap-rootfs", "", fastpathv2.SnapshotMode_SNAPSHOT_MODE_ROOTFS_ONLY)
	response, err := server.CreateSandboxSnapshot(t.Context(), request)
	require.NoError(t, err)
	require.Equal(t, fastpathv2.SnapshotMode_SNAPSHOT_MODE_ROOTFS_ONLY, response.Snapshot.Mode)

	fastlet.mu.Lock()
	dispatched := append([]fastletapi.SnapshotSpec(nil), fastlet.snapshotSpecs...)
	fastlet.mu.Unlock()
	require.Len(t, dispatched, 1)
	require.Equal(t, fastletapi.SnapshotModeRootfsOnly, dispatched[0].Mode)

	var persisted apiv1alpha2.SandboxSnapshot
	require.NoError(t, k8sClient.Client.Get(t.Context(), types.NamespacedName{Namespace: "default", Name: "snap-rootfs"}, &persisted))
	require.Equal(t, apiv1alpha2.SandboxSnapshotModeRootfsOnly, persisted.Spec.Mode)
	require.Equal(t, apiv1alpha2.SandboxSnapshotModeRootfsOnly, persisted.Status.Mode)

	// The identical replay is idempotent and reports the produced mode.
	response, err = server.CreateSandboxSnapshot(t.Context(), request)
	require.NoError(t, err)
	require.Equal(t, fastpathv2.SnapshotMode_SNAPSHOT_MODE_ROOTFS_ONLY, response.Snapshot.Mode)
}

// markFastletObserved stamps the registry candidate with an observed
// heartbeat whose capability list mirrors the argument.
func markFastletObserved(t *testing.T, server *Server, capabilities []string) {
	t.Helper()
	registry, ok := server.Orchestrator.Registry.(*fastpathRegistry)
	require.True(t, ok)
	registry.mu.Lock()
	defer registry.mu.Unlock()
	id := placement.NewFastletID("default", "fastlet-a")
	candidate := registry.fastlets[id]
	candidate.Capabilities = capabilities
	candidate.LastHeartbeat = time.Now()
	registry.fastlets[id] = candidate
}

func TestCreateSandboxSnapshotRootfsOnlyRequiresFastletCapability(t *testing.T) {
	// Version skew, confirmed: the assigned fastlet's heartbeat observed and
	// advertises no rootfs-only capability (an old build). The intent is
	// persisted, the dispatch is gated, and the one-shot object terminates
	// Failed — the fastlet can never silently produce a Full artifact from a
	// RootfsOnly request.
	server, k8sClient, fastlet := newSnapshotServer(t)
	setSandboxImage(t, server, "sandbox-a", ocitemplate.Prefix+"r.example/ns/template:base")
	markFastletObserved(t, server, nil)

	_, err := server.CreateSandboxSnapshot(t.Context(), snapshotModeRequest("snap-rootfs", "", fastpathv2.SnapshotMode_SNAPSHOT_MODE_ROOTFS_ONLY))
	require.Equal(t, codes.Unimplemented, status.Code(err))
	require.ErrorContains(t, err, "does not advertise capability")
	require.ErrorContains(t, err, fastletapi.CapabilityRootfsOnlySnapshots)

	fastlet.mu.Lock()
	defer fastlet.mu.Unlock()
	require.Empty(t, fastlet.snapshotSpecs, "the gated dispatch must never reach the fastlet")
	var persisted apiv1alpha2.SandboxSnapshot
	require.NoError(t, k8sClient.Client.Get(t.Context(), types.NamespacedName{Namespace: "default", Name: "snap-rootfs"}, &persisted))
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseFailed, persisted.Status.Phase)
	require.Equal(t, apiv1alpha2.SandboxSnapshotModeRootfsOnly, persisted.Spec.Mode)
}

func TestCreateSandboxSnapshotUnobservedCapabilityStaysPendingUntilHeartbeat(t *testing.T) {
	// After a control-plane restart the registry entry can exist without any
	// heartbeat: the capability is unobserved, not absent. The one-shot
	// intent must stay Pending (retryable), and the same request_id must
	// dispatch once the capable heartbeat lands.
	server, k8sClient, fastlet := newSnapshotServer(t)
	setSandboxImage(t, server, "sandbox-a", ocitemplate.Prefix+"r.example/ns/template:base")

	request := snapshotModeRequest("snap-rootfs", "", fastpathv2.SnapshotMode_SNAPSHOT_MODE_ROOTFS_ONLY)
	response, err := server.CreateSandboxSnapshot(t.Context(), request)
	require.NoError(t, err, "an unobserved capability must not fail the one-shot intent")
	require.Equal(t, fastpathv2.SnapshotPhase_SNAPSHOT_PHASE_PENDING, response.Snapshot.Phase)
	fastlet.mu.Lock()
	specs := len(fastlet.snapshotSpecs)
	fastlet.mu.Unlock()
	require.Zero(t, specs, "dispatch still fails closed until support is confirmed")

	// The capable heartbeat lands; the replay of the SAME request dispatches.
	grantRootfsOnlyCapability(t, server)
	response, err = server.CreateSandboxSnapshot(t.Context(), request)
	require.NoError(t, err, "the pending intent must recover once the capability is observed")
	require.Equal(t, fastpathv2.SnapshotPhase_SNAPSHOT_PHASE_SUCCEEDED, response.Snapshot.Phase)
	fastlet.mu.Lock()
	defer fastlet.mu.Unlock()
	require.Len(t, fastlet.snapshotSpecs, 1)
	require.Equal(t, fastletapi.SnapshotModeRootfsOnly, fastlet.snapshotSpecs[0].Mode)
	var persisted apiv1alpha2.SandboxSnapshot
	require.NoError(t, k8sClient.Client.Get(t.Context(), types.NamespacedName{Namespace: "default", Name: "snap-rootfs"}, &persisted))
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseSucceeded, persisted.Status.Phase)
}

func TestSnapshotSpecHashNormalizesFullMode(t *testing.T) {
	legacy := snapshotCreateRequest("snap-a", "app-v2")
	explicitFull := snapshotModeRequest("snap-a", "app-v2", fastpathv2.SnapshotMode_SNAPSHOT_MODE_FULL)
	rootfsOnly := snapshotModeRequest("snap-a", "app-v2", fastpathv2.SnapshotMode_SNAPSHOT_MODE_ROOTFS_ONLY)

	legacyHash, err := SnapshotSpecHash(legacy)
	require.NoError(t, err)
	explicitHash, err := SnapshotSpecHash(explicitFull)
	require.NoError(t, err)
	rootfsHash, err := SnapshotSpecHash(rootfsOnly)
	require.NoError(t, err)
	require.Equal(t, legacyHash, explicitHash, "explicit FULL must hash identically to an absent mode (legacy replay compatibility)")
	require.NotEqual(t, legacyHash, rootfsHash, "ROOT_FS_ONLY is a distinct intent")
}

func TestCreateSandboxSnapshotModeChangingReplayRejected(t *testing.T) {
	server, k8sClient, _ := newSnapshotServer(t)
	setSandboxImage(t, server, "sandbox-a", ocitemplate.Prefix+"r.example/ns/template:base")
	grantRootfsOnlyCapability(t, server)

	// A legacy (absent-mode) request accepted first.
	_, err := server.CreateSandboxSnapshot(t.Context(), snapshotCreateRequest("snap-a", ""))
	require.NoError(t, err)
	// An explicit FULL replay keeps the historical hash: still idempotent.
	_, err = server.CreateSandboxSnapshot(t.Context(), snapshotModeRequest("snap-a", "", fastpathv2.SnapshotMode_SNAPSHOT_MODE_FULL))
	require.NoError(t, err, "explicit FULL must replay a legacy Full intent")
	// Changing the effective mode on the same request_id is spec drift.
	_, err = server.CreateSandboxSnapshot(t.Context(), snapshotModeRequest("snap-a", "", fastpathv2.SnapshotMode_SNAPSHOT_MODE_ROOTFS_ONLY))
	require.Equal(t, codes.AlreadyExists, status.Code(err))
	require.ErrorContains(t, err, "belongs to another snapshot intent")

	// The drift fence also holds in the other direction.
	setSandboxImage(t, server, "sandbox-b", ocitemplate.Prefix+"r.example/ns/template:base")
	request := snapshotModeRequest("snap-b", "", fastpathv2.SnapshotMode_SNAPSHOT_MODE_ROOTFS_ONLY)
	request.Sandbox.NamespacedName.Name = "sandbox-b"
	request.Sandbox.ExpectedUid = "sandbox-uid-b"
	_, err = server.CreateSandboxSnapshot(t.Context(), request)
	require.NoError(t, err)
	request.Mode = fastpathv2.SnapshotMode_SNAPSHOT_MODE_FULL
	_, err = server.CreateSandboxSnapshot(t.Context(), request)
	require.Equal(t, codes.AlreadyExists, status.Code(err))

	var list apiv1alpha2.SandboxSnapshotList
	require.NoError(t, k8sClient.Client.List(t.Context(), &list))
	require.Len(t, list.Items, 2, "replays must not persist additional objects")
}

func TestSnapshotInfoReportsLegacyFullMode(t *testing.T) {
	// A pre-mode SandboxSnapshot (no status.mode) reports FULL, never
	// UNSPECIFIED: clients branch on the artifact class.
	info := snapshotInfo(&apiv1alpha2.SandboxSnapshot{})
	require.Equal(t, fastpathv2.SnapshotMode_SNAPSHOT_MODE_FULL, info.Mode)
	info = snapshotInfo(&apiv1alpha2.SandboxSnapshot{Status: apiv1alpha2.SandboxSnapshotStatus{Mode: apiv1alpha2.SandboxSnapshotModeRootfsOnly}})
	require.Equal(t, fastpathv2.SnapshotMode_SNAPSHOT_MODE_ROOTFS_ONLY, info.Mode)
}

func TestCreateSandboxSnapshotOmittedNamespaceReplayMatchesExplicit(t *testing.T) {
	server, k8sClient, _ := newSnapshotServer(t)
	server.DefaultNamespace = "tenant-default"
	request := snapshotCreateRequest("snap-a", "app-v2")
	request.Sandbox.NamespacedName.Namespace = ""
	request.Sandbox.NamespacedName.Name = "sandbox-b" // lives in tenant-default
	request.Sandbox.ExpectedUid = "sandbox-uid-b"
	tenantSandbox := assignedReadySandbox(t, "sandbox-b", "sandbox-uid-b")
	tenantSandbox.Namespace = "tenant-default"
	require.NoError(t, k8sClient.Client.Create(context.Background(), tenantSandbox))

	_, err := server.CreateSandboxSnapshot(context.Background(), request)
	require.NoError(t, err)
	// The explicit-namespace replay must resolve to the same spec hash.
	request.Sandbox.NamespacedName.Namespace = "tenant-default"
	_, err = server.CreateSandboxSnapshot(context.Background(), request)
	require.NoError(t, err, "omitted-namespace replay must hash identically to the explicit form")
	var list apiv1alpha2.SandboxSnapshotList
	require.NoError(t, k8sClient.Client.List(context.Background(), &list, client.InNamespace("tenant-default")))
	require.Len(t, list.Items, 1)
}

func TestCreateSandboxSnapshotRejectsConflictingReplay(t *testing.T) {
	server, _, _ := newSnapshotServer(t)
	_, err := server.CreateSandboxSnapshot(context.Background(), snapshotCreateRequest("snap-a", "app-v2"))
	require.NoError(t, err)
	_, err = server.CreateSandboxSnapshot(context.Background(), snapshotCreateRequest("snap-a", "app-v3"))
	require.Equal(t, codes.AlreadyExists, status.Code(err))
}

type snapshotListClient struct {
	client.Client
	list func(context.Context, client.ObjectList, ...client.ListOption) error
}

func (c snapshotListClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return c.list(ctx, list, opts...)
}

func TestCreateSandboxSnapshotReentrancyReadPaths(t *testing.T) {
	const (
		indexQuery = "cache:status.nonTerminal=true"
		cacheList  = "cache:"
		directList = "direct:"
	)
	readErr := errors.New("snapshot list failed")
	directErr := apierrors.NewConflict(apiv1alpha2.GroupVersion.WithResource("sandboxsnapshots").GroupResource(), "", errors.New("direct list conflict"))
	source := apiv1alpha2.SandboxRef{Namespace: "default", Name: "sandbox-a", UID: "sandbox-uid-a"}
	sourceHolder := reentrancySnapshot("other", "source-holder", source, "app-v2", apiv1alpha2.SandboxSnapshotPhasePending)
	templateHolder := reentrancySnapshot("other", "template-holder", apiv1alpha2.SandboxRef{Namespace: "other", Name: "sandbox-x", UID: "uid-x"}, "app-v2", apiv1alpha2.SandboxSnapshotPhasePending)
	tests := []struct {
		name          string
		holder        *apiv1alpha2.SandboxSnapshot
		errors        map[string]error
		noCache       bool
		noUID         bool
		emptyTemplate bool
		calls         []string
		code          codes.Code
		message       string
	}{
		{name: "index miss", calls: []string{indexQuery}},
		{name: "empty template", emptyTemplate: true, calls: []string{indexQuery}},
		{name: "source conflict", holder: &sourceHolder, calls: []string{indexQuery}, code: codes.FailedPrecondition, message: "source-holder"},
		{name: "template conflict", holder: &templateHolder, calls: []string{indexQuery}, code: codes.FailedPrecondition, message: "other/template-holder"},
		{
			name: "index error", holder: &sourceHolder, errors: map[string]error{indexQuery: readErr},
			calls: []string{indexQuery, cacheList}, code: codes.FailedPrecondition, message: "source-holder",
		},
		{
			name: "cache list error", holder: &templateHolder, errors: map[string]error{indexQuery: readErr, cacheList: readErr},
			calls: []string{indexQuery, cacheList, directList}, code: codes.FailedPrecondition, message: "other/template-holder",
		},
		{
			name: "direct list error", errors: map[string]error{indexQuery: readErr, cacheList: readErr, directList: directErr},
			calls: []string{indexQuery, cacheList, directList}, code: codes.Aborted, message: directErr.Error(),
		},
		{name: "no route cache", noCache: true, calls: []string{directList}},
		{name: "empty source UID", noUID: true, holder: &sourceHolder, calls: []string{indexQuery}, code: codes.FailedPrecondition, message: "source-holder"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			server, k8sClient, _ := newSnapshotServer(t)
			request := snapshotCreateRequest("snap-new", "app-v2")
			if tt.emptyTemplate {
				setSandboxImage(t, server, "sandbox-a", ocitemplate.Prefix+"r.example/ns/template:base")
				request.TemplateName = ""
			}
			if tt.noUID {
				var sandbox apiv1alpha2.Sandbox
				require.NoError(t, k8sClient.Client.Get(ctx, client.ObjectKey{Namespace: "default", Name: "sandbox-a"}, &sandbox))
				sandbox.UID = ""
				require.NoError(t, k8sClient.Client.Update(ctx, &sandbox))
				request.Sandbox.ExpectedUid = ""
				request.TemplateName = "another-template"
			}
			if tt.holder != nil {
				holder := tt.holder.DeepCopy()
				phase := holder.Status.Phase
				if tt.noUID {
					holder.Spec.SandboxRef.UID = ""
				}
				require.NoError(t, k8sClient.Client.Create(ctx, holder))
				holder.Status.Phase = phase
				require.NoError(t, k8sClient.Client.Status().Update(ctx, holder))
			}
			var calls []string
			probe := func(base client.Client, reader string) client.Client {
				return snapshotListClient{Client: base, list: func(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
					if _, ok := list.(*apiv1alpha2.SandboxSnapshotList); !ok {
						return base.List(ctx, list, opts...)
					}
					options := (&client.ListOptions{}).ApplyOptions(opts)
					require.Empty(t, options.Namespace)
					call := reader + ":"
					if options.FieldSelector != nil {
						call += options.FieldSelector.String()
					}
					calls = append(calls, call)
					if err := tt.errors[call]; err != nil {
						return err
					}
					return base.List(ctx, list, opts...)
				}}
			}
			server.K8sClient = probe(k8sClient, "direct")
			if tt.noCache {
				server.RouteCache = nil
			} else {
				server.RouteCache = probe(server.RouteCache, "cache")
			}
			_, err := server.CreateSandboxSnapshot(ctx, request)
			require.Equal(t, tt.calls, calls)
			require.Equal(t, tt.code, status.Code(err), "%v", err)
			if tt.code != codes.OK {
				require.ErrorContains(t, err, tt.message)
				var snapshot apiv1alpha2.SandboxSnapshot
				require.True(t, apierrors.IsNotFound(k8sClient.Client.Get(ctx, client.ObjectKey{Namespace: "default", Name: request.RequestId}, &snapshot)))
				creates, _, _, _ := k8sClient.counts()
				require.Zero(t, creates, "a failed precheck must not attempt to persist intent")
			}
		})
	}
}

func TestCreateSandboxSnapshotRejectsAlternatingConflictsBeforeIntent(t *testing.T) {
	ctx := t.Context()
	server, k8sClient, fastlet := newSnapshotServer(t)
	fastlet.snapshotErr = &fastletapi.FastletError{Code: fastletapi.ErrorSnapshotInProgress, Message: "busy"}
	request := snapshotCreateRequest("snap-new", "app-v2")
	key := client.ObjectKey{Namespace: "default", Name: request.RequestId}

	base := k8sClient.Client
	var sandbox apiv1alpha2.Sandbox
	require.NoError(t, base.Get(ctx, client.ObjectKey{Namespace: "default", Name: "sandbox-a"}, &sandbox))
	templateHolder := reentrancySnapshot("other", "template-holder", apiv1alpha2.SandboxRef{
		Namespace: "other", Name: "sandbox-x", UID: "uid-x",
	}, request.TemplateName, apiv1alpha2.SandboxSnapshotPhasePublishing)
	sourceHolder := reentrancySnapshot("default", "source-holder", apiv1alpha2.SandboxRef{
		Namespace: sandbox.Namespace, Name: sandbox.Name, UID: sandbox.UID,
	}, "another-template", apiv1alpha2.SandboxSnapshotPhaseCreating)
	put := func(snapshot *apiv1alpha2.SandboxSnapshot) {
		phase := snapshot.Status.Phase
		require.NoError(t, base.Create(ctx, snapshot))
		snapshot.Status.Phase = phase
		require.NoError(t, base.Status().Update(ctx, snapshot))
	}
	assertFullListRejects := func() {
		reader := &Server{RouteCache: base}
		err := reader.checkSnapshotReentrancyUnfiltered(ctx, &sandbox, request.TemplateName, key.String())
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
	}
	put(&templateHolder)
	assertFullListRejects()

	lists := 0
	server.RouteCache = snapshotListClient{Client: base, list: func(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
		err := base.List(ctx, list, opts...)
		if _, ok := list.(*apiv1alpha2.SandboxSnapshotList); ok {
			lists++
			if lists == 1 {
				// Overlap the holds so there is a conflict at every read point.
				put(&sourceHolder)
				assertFullListRejects()
				templateHolder.Status.Phase = apiv1alpha2.SandboxSnapshotPhaseSucceeded
				require.NoError(t, base.Status().Update(ctx, &templateHolder))
				assertFullListRejects()
			}
		}
		return err
	}}

	_, err := server.CreateSandboxSnapshot(ctx, request)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	creates, _, _, _ := k8sClient.counts()
	require.Zero(t, creates, "the precheck must reject before attempting to persist intent")
	require.Equal(t, 1, lists)
	require.ErrorContains(t, err, "other/template-holder")
	require.True(t, apierrors.IsNotFound(base.Get(ctx, key, &apiv1alpha2.SandboxSnapshot{})))
}

func TestCreateSandboxSnapshotRejectsNotReadySandbox(t *testing.T) {
	server, _, fastlet := newSnapshotServer(t)
	// Both the lagging CR projection AND the live fastlet observation report
	// a non-Ready runtime: the request must be rejected before any CR write.
	fastlet.mu.Lock()
	fastlet.inspectStatus = testObservedStatus("sandbox-uid-a", "creating", 1, nil)
	fastlet.mu.Unlock()
	var sandbox apiv1alpha2.Sandbox
	require.NoError(t, server.K8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sandbox-a"}, &sandbox))
	sandbox.Status.Runtime.State = apiv1alpha2.RuntimeCreating
	require.NoError(t, server.K8sClient.Status().Update(context.Background(), &sandbox))

	_, err := server.CreateSandboxSnapshot(context.Background(), snapshotCreateRequest("snap-a", "app-v2"))
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	var list apiv1alpha2.SandboxSnapshotList
	require.NoError(t, server.K8sClient.List(context.Background(), &list))
	require.Empty(t, list.Items, "rejected request must not persist an object")
}

func TestCreateSandboxSnapshotAcceptsReadyBehindLaggingProjection(t *testing.T) {
	server, _, _ := newSnapshotServer(t)
	// The fastlet reports the runtime Running (the default fixture) while
	// the CR projection still says Creating: the snapshot must proceed.
	var sandbox apiv1alpha2.Sandbox
	require.NoError(t, server.K8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "sandbox-a"}, &sandbox))
	sandbox.Status.Runtime.State = apiv1alpha2.RuntimeCreating
	require.NoError(t, server.K8sClient.Status().Update(context.Background(), &sandbox))

	response, err := server.CreateSandboxSnapshot(context.Background(), snapshotCreateRequest("snap-a", "app-v2"))
	require.NoError(t, err)
	require.Equal(t, "snap-a", response.Snapshot.Identity.GetName())
}

func TestCreateSandboxSnapshotRejectsNonTerminalPredecessor(t *testing.T) {
	server, _, _ := newSnapshotServer(t)
	// Seed an in-flight Creating predecessor on sandbox-a.
	inFlight := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-first", Namespace: "default"},
		Spec: apiv1alpha2.SandboxSnapshotSpec{
			SandboxRef:   apiv1alpha2.SandboxRef{Name: "sandbox-a", Namespace: "default", UID: "sandbox-uid-a"},
			TemplateName: "app-v2",
		},
		Status: apiv1alpha2.SandboxSnapshotStatus{Phase: apiv1alpha2.SandboxSnapshotPhaseCreating},
	}
	require.NoError(t, server.K8sClient.Create(context.Background(), inFlight))
	require.NoError(t, server.K8sClient.Status().Update(context.Background(), inFlight))

	_, err := server.CreateSandboxSnapshot(context.Background(), snapshotCreateRequest("snap-second", "app-v3"))
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Contains(t, err.Error(), "snap-first")

	// The template-name fence is cluster-wide: a non-terminal holder in
	// another namespace on a different Sandbox is rejected too.
	other := snapshotCreateRequest("snap-second", "app-v9")
	other.Sandbox.NamespacedName.Name = "sandbox-b"
	other.Sandbox.ExpectedUid = "sandbox-uid-b"
	var foreign apiv1alpha2.SandboxSnapshot
	foreign.Namespace = "other-ns"
	foreign.Name = "snap-foreign"
	foreign.Spec = apiv1alpha2.SandboxSnapshotSpec{
		SandboxRef:   apiv1alpha2.SandboxRef{Name: "sandbox-x", Namespace: "other-ns", UID: "uid-x"},
		TemplateName: "app-v9",
	}
	foreign.Status.Phase = apiv1alpha2.SandboxSnapshotPhaseCreating
	require.NoError(t, server.K8sClient.Create(context.Background(), &foreign))
	require.NoError(t, server.K8sClient.Status().Update(context.Background(), &foreign))

	_, err = server.CreateSandboxSnapshot(context.Background(), other)
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Contains(t, err.Error(), "template name")
	require.Contains(t, err.Error(), "other-ns/snap-foreign")
}

func TestCreateSandboxSnapshotPublishingHolderReleasesSandboxFenceOnly(t *testing.T) {
	server, _, _ := newSnapshotServer(t)
	_, err := server.CreateSandboxSnapshot(context.Background(), snapshotCreateRequest("snap-first", "app-v2"))
	require.NoError(t, err)
	var holder apiv1alpha2.SandboxSnapshot
	require.NoError(t, server.K8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "snap-first"}, &holder))
	holder.Status.Phase = apiv1alpha2.SandboxSnapshotPhasePublishing
	require.NoError(t, server.K8sClient.Status().Update(context.Background(), &holder))

	// Same Sandbox, different template: the pause window is over, admitted.
	_, err = server.CreateSandboxSnapshot(context.Background(), snapshotCreateRequest("snap-second", "app-v9"))
	require.NoError(t, err)

	// Same template name (even though the sandbox fence is released): the
	// index key stays exclusive until the holder terminates.
	_, err = server.CreateSandboxSnapshot(context.Background(), snapshotCreateRequest("snap-third", "app-v2"))
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	require.Contains(t, err.Error(), "template name")
}

func TestCreateSandboxSnapshotAllowsRequestAfterTerminalPredecessor(t *testing.T) {
	server, _, _ := newSnapshotServer(t)
	_, err := server.CreateSandboxSnapshot(context.Background(), snapshotCreateRequest("snap-first", "app-v2"))
	require.NoError(t, err)
	var first apiv1alpha2.SandboxSnapshot
	require.NoError(t, server.K8sClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "snap-first"}, &first))
	first.Status.Phase = apiv1alpha2.SandboxSnapshotPhaseFailed
	require.NoError(t, server.K8sClient.Status().Update(context.Background(), &first))

	_, err = server.CreateSandboxSnapshot(context.Background(), snapshotCreateRequest("snap-second", "app-v2"))
	require.NoError(t, err)
}

func TestCreateSandboxSnapshotDeterministicRejectionMarksFailed(t *testing.T) {
	server, k8sClient, fastlet := newSnapshotServer(t)
	fastlet.mu.Lock()
	fastlet.snapshotErr = &fastletapi.FastletError{Code: fastletapi.ErrorSnapshotInProgress, Message: "busy"}
	fastlet.mu.Unlock()

	_, err := server.CreateSandboxSnapshot(context.Background(), snapshotCreateRequest("snap-a", "app-v2"))
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	var persisted apiv1alpha2.SandboxSnapshot
	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "snap-a"}, &persisted))
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseFailed, persisted.Status.Phase)
	require.NotNil(t, persisted.Status.CompletedAt)
}

func TestCreateSandboxSnapshotUnreachableFastletKeepsPending(t *testing.T) {
	server, k8sClient, fastlet := newSnapshotServer(t)
	fastlet.mu.Lock()
	fastlet.snapshotErr = errors.New("connection refused")
	fastlet.mu.Unlock()

	response, err := server.CreateSandboxSnapshot(context.Background(), snapshotCreateRequest("snap-a", "app-v2"))
	require.NoError(t, err, "intent is persisted; the Controller retries")
	require.Equal(t, fastpathv2.SnapshotPhase_SNAPSHOT_PHASE_PENDING, response.Snapshot.Phase)
	var persisted apiv1alpha2.SandboxSnapshot
	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "snap-a"}, &persisted))
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhasePending, persisted.Status.Phase)
}

func TestCreateSandboxSnapshotUnassignedSandboxReportsPending(t *testing.T) {
	server, k8sClient, _ := newSnapshotServer(t)
	unassigned := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sandbox-free", Namespace: "default", UID: types.UID("sandbox-uid-free")},
		Spec:       apiv1alpha2.SandboxSpec{Image: "alpine:latest", PoolRef: "pool-a"},
		Status: apiv1alpha2.SandboxStatus{
			Runtime:   apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimeReady, Generation: 1},
			DataPlane: apiv1alpha2.DataPlaneStatus{State: apiv1alpha2.DataPlaneReady, RouteGeneration: 1},
		},
	}
	require.NoError(t, k8sClient.Client.Create(context.Background(), unassigned))
	require.NoError(t, k8sClient.Client.Status().Update(context.Background(), unassigned))

	request := snapshotCreateRequest("snap-free", "app-free")
	request.Sandbox.NamespacedName.Name = "sandbox-free"
	request.Sandbox.ExpectedUid = "sandbox-uid-free"
	response, err := server.CreateSandboxSnapshot(context.Background(), request)
	require.NoError(t, err, "the intent is persisted; the Controller converges once the Sandbox is placed")
	require.Equal(t, fastpathv2.SnapshotPhase_SNAPSHOT_PHASE_PENDING, response.Snapshot.Phase)

	var persisted apiv1alpha2.SandboxSnapshot
	require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "snap-free"}, &persisted))
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhasePending, persisted.Status.Phase)
}

func TestGetAndDeleteSandboxSnapshot(t *testing.T) {
	server, _, _ := newSnapshotServer(t)
	created, err := server.CreateSandboxSnapshot(context.Background(), snapshotCreateRequest("snap-a", "app-v2"))
	require.NoError(t, err)

	fetched, err := server.GetSandboxSnapshot(context.Background(), &fastpathv2.GetSandboxSnapshotRequest{
		Snapshot: &fastpathv2.NamespacedName{Name: "snap-a", Namespace: "default"}, ExpectedUid: created.Snapshot.Identity.GetUid(),
	})
	require.NoError(t, err)
	require.Equal(t, fastpathv2.SnapshotPhase_SNAPSHOT_PHASE_SUCCEEDED, fetched.Snapshot.Phase)

	_, err = server.GetSandboxSnapshot(context.Background(), &fastpathv2.GetSandboxSnapshotRequest{
		Snapshot: &fastpathv2.NamespacedName{Name: "snap-a", Namespace: "default"}, ExpectedUid: "wrong-uid",
	})
	require.Equal(t, codes.Aborted, status.Code(err))

	_, err = server.DeleteSandboxSnapshot(context.Background(), &fastpathv2.DeleteSandboxSnapshotRequest{
		Snapshot: &fastpathv2.SandboxReference{
			NamespacedName: &fastpathv2.NamespacedName{Name: "snap-a", Namespace: "default"}, ExpectedUid: "wrong-uid",
		},
	})
	require.Equal(t, codes.Aborted, status.Code(err), "delete must honor expected_uid like get")
	var survivors apiv1alpha2.SandboxSnapshotList
	require.NoError(t, server.K8sClient.List(context.Background(), &survivors, client.InNamespace("default")))
	require.Len(t, survivors.Items, 1, "a UID-mismatched delete must not remove the object")

	_, err = server.DeleteSandboxSnapshot(context.Background(), &fastpathv2.DeleteSandboxSnapshotRequest{
		Snapshot: &fastpathv2.SandboxReference{NamespacedName: &fastpathv2.NamespacedName{Name: "snap-a", Namespace: "default"}},
	})
	require.NoError(t, err)
	var list apiv1alpha2.SandboxSnapshotList
	require.NoError(t, server.K8sClient.List(context.Background(), &list, client.InNamespace("default")))
	require.Len(t, list.Items, 1)
	require.NotNil(t, list.Items[0].DeletionTimestamp, "finalizer must wait for cleanup")
	_, err = server.CreateSandboxSnapshot(t.Context(), snapshotCreateRequest("snap-a", "app-v2"))
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "a deleting snapshot cannot restart publication")

	_, err = server.DeleteSandboxSnapshot(context.Background(), &fastpathv2.DeleteSandboxSnapshotRequest{
		Snapshot: &fastpathv2.SandboxReference{NamespacedName: &fastpathv2.NamespacedName{Name: "snap-a", Namespace: "default"}},
	})
	require.NoError(t, err, "delete is idempotent")
}

func TestCreateSandboxSnapshotAndPauseRecordStageSpans(t *testing.T) {
	spans := observabilitytest.Install(t)
	server, _, _ := newSnapshotServer(t)

	snapCtx, snapRPC := observability.Start(t.Context(), "grpc.server /fastpath.v2.FastPathService/CreateSandboxSnapshot")
	_, err := server.CreateSandboxSnapshot(snapCtx, snapshotCreateRequest("snap-trace", "app-v2"))
	snapRPC.End()
	require.NoError(t, err)

	for _, stage := range []string{
		"fastpath.snapshot.intent_create",
		"fastpath.snapshot.status_patch",
	} {
		recorded := spans.Named(stage)
		require.Len(t, recorded, 1, "expected one %s span", stage)
		require.Equal(t, snapRPC.SpanContext().TraceID(), recorded[0].SpanContext().TraceID())
		require.Equal(t, snapRPC.SpanContext().SpanID(), recorded[0].Parent().SpanID())
	}
	for _, omitted := range []string{
		"fastpath.snapshot.reentrancy_check",
		"fastpath.snapshot.fastlet_trigger",
	} {
		require.Empty(t, spans.Named(omitted), "%s wrapper/micro-step should not emit a standalone span", omitted)
	}

	// Idempotent replay succeeds without adding a redundant intent_adopt span.
	replayCtx, replayRPC := observability.Start(t.Context(), "grpc.server /fastpath.v2.FastPathService/CreateSandboxSnapshot")
	_, err = server.CreateSandboxSnapshot(replayCtx, snapshotCreateRequest("snap-trace", "app-v2"))
	replayRPC.End()
	require.NoError(t, err)
	require.Empty(t, spans.Named("fastpath.snapshot.intent_adopt"))

	// PauseSandbox attaches lifecycle identity directly to the gRPC span without a 1:1 wrapper.
	pauseCtx, pauseRPC := observability.Start(t.Context(), "grpc.server /fastpath.v2.FastPathService/PauseSandbox")
	_, err = server.PauseSandbox(pauseCtx, &fastpathv2.PauseSandboxRequest{
		RequestId: "pause-trace",
		Sandbox:   &fastpathv2.SandboxReference{NamespacedName: &fastpathv2.NamespacedName{Name: "sandbox-b", Namespace: "default"}},
	})
	pauseRPC.End()
	require.NoError(t, err)
	require.Empty(t, spans.Named("fastpath.pause.patch_state"))
	pauseSpans := spans.Named("grpc.server /fastpath.v2.FastPathService/PauseSandbox")
	require.Len(t, pauseSpans, 1)
	uidAttr, ok := observabilitytest.Attribute(pauseSpans[0], "fast_sandbox.sandbox_uid")
	require.True(t, ok)
	require.Equal(t, "sandbox-uid-b", uidAttr)

	// DeleteSandbox spans the CRD deletion with Sandbox identity.
	delCtx, delRPC := observability.Start(t.Context(), "grpc.server /fastpath.v2.FastPathService/DeleteSandbox")
	_, err = server.DeleteSandbox(delCtx, &fastpathv2.DeleteRequest{
		Sandbox: &fastpathv2.SandboxReference{NamespacedName: &fastpathv2.NamespacedName{Name: "sandbox-b", Namespace: "default"}},
	})
	delRPC.End()
	require.NoError(t, err)
	deleted := spans.Named("fastpath.delete.crd_delete")
	require.Len(t, deleted, 1)
	require.Equal(t, delRPC.SpanContext().TraceID(), deleted[0].SpanContext().TraceID())
	require.Equal(t, delRPC.SpanContext().SpanID(), deleted[0].Parent().SpanID())
}

func TestCreateSandboxSnapshotPersistsRequestTraceForControllerTrigger(t *testing.T) {
	observabilitytest.Install(t)
	server, k8sClient, _ := newSnapshotServer(t)
	persistedSnapshot := func(name string) apiv1alpha2.SandboxSnapshot {
		var persisted apiv1alpha2.SandboxSnapshot
		require.NoError(t, k8sClient.Client.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: name}, &persisted))
		return persisted
	}

	// A request that arrived with vendor state: both W3C fields are persisted,
	// as a direct Fast-Path hop would have forwarded both.
	incoming := httptest.NewRequest("POST", "http://fastpath/fastpath.v2.FastPathService/CreateSandboxSnapshot", nil)
	incoming.Header.Set("Traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	incoming.Header.Set("Tracestate", "vendor=abc")
	snapCtx, snapRPC := observability.Start(observability.ExtractHTTP(incoming.Context(), incoming.Header), "grpc.server /fastpath.v2.FastPathService/CreateSandboxSnapshot")
	_, err := server.CreateSandboxSnapshot(snapCtx, snapshotCreateRequest("snap-trace-parent", "app-v2"))
	snapRPC.End()
	require.NoError(t, err)
	persisted := persistedSnapshot("snap-trace-parent")
	parent := persisted.Annotations[assignment.AnnotationTraceParent]
	require.Equal(t, fmt.Sprintf("00-%s-%s-01", snapRPC.SpanContext().TraceID(), snapRPC.SpanContext().SpanID()), parent,
		"the intent must carry the sampled W3C traceparent of the request that created it")
	require.Equal(t, "vendor=abc", persisted.Annotations[assignment.AnnotationTraceState])

	// A replay is a no-op on the persisted intent: a later request must not
	// re-parent a trigger that may already be running under the original trace.
	replayCtx, replayRPC := observability.Start(t.Context(), "grpc.server /fastpath.v2.FastPathService/CreateSandboxSnapshot")
	_, err = server.CreateSandboxSnapshot(replayCtx, snapshotCreateRequest("snap-trace-parent", "app-v2"))
	replayRPC.End()
	require.NoError(t, err)
	require.Equal(t, parent, persistedSnapshot("snap-trace-parent").Annotations[assignment.AnnotationTraceParent])
	require.Equal(t, "vendor=abc", persistedSnapshot("snap-trace-parent").Annotations[assignment.AnnotationTraceState])

	// Without vendor state only the parent is written; no empty annotation.
	plainCtx, _ := observability.Start(t.Context(), "grpc.server /fastpath.v2.FastPathService/CreateSandboxSnapshot")
	_, err = server.CreateSandboxSnapshot(plainCtx, snapshotCreateRequestOn("sandbox-b", "sandbox-uid-b", "snap-trace-plain", "app-v3"))
	require.NoError(t, err)
	require.Regexp(t, `^00-[0-9a-f]{32}-[0-9a-f]{16}-01$`, persistedSnapshot("snap-trace-plain").Annotations[assignment.AnnotationTraceParent])
	require.NotContains(t, persistedSnapshot("snap-trace-plain").Annotations, assignment.AnnotationTraceState)

	// An unsampled request has nothing for the trigger to continue; neither
	// field is written. (Another Sandbox: earlier snapshots hold their fences.)
	_, err = server.CreateSandboxSnapshot(observability.WithoutTracing(t.Context()), snapshotCreateRequestOn("sandbox-c", "sandbox-uid-c", "snap-trace-unsampled", "app-v4"))
	require.NoError(t, err)
	require.NotContains(t, persistedSnapshot("snap-trace-unsampled").Annotations, assignment.AnnotationTraceParent)
	require.NotContains(t, persistedSnapshot("snap-trace-unsampled").Annotations, assignment.AnnotationTraceState)
}

func TestCreateSandboxSnapshotReturnsSynchronouslyAtPublishingLocalConsumable(t *testing.T) {
	server, k8sClient, fastlet := newSnapshotServer(t)
	setSandboxImage(t, server, "sandbox-a", ocitemplate.Prefix+"r.example/ns/template:base")
	grantRootfsOnlyCapability(t, server)

	digest := strings.Repeat("a", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/template@sha256:" + digest
	fastlet.mu.Lock()
	fastlet.snapshotStatus = &fastletapi.SnapshotStatus{
		SnapshotID:      "snap-local-pub",
		Mode:            fastletapi.SnapshotModeRootfsOnly,
		Phase:           fastletapi.SnapshotPhasePublishing,
		ManifestRef:     manifestRef,
		ArtifactDigest:  digest,
		SizeBytes:       2048,
		LocalConsumable: true,
		ResourceLimits:  &fastletapi.SandboxResourceVector{CPU: "500m", Memory: "1Gi"},
	}
	fastlet.mu.Unlock()

	resp, err := server.CreateSandboxSnapshot(t.Context(), snapshotModeRequest("snap-pub", "", fastpathv2.SnapshotMode_SNAPSHOT_MODE_ROOTFS_ONLY))
	require.NoError(t, err)
	require.Equal(t, fastpathv2.SnapshotPhase_SNAPSHOT_PHASE_PUBLISHING, resp.Snapshot.Phase)
	require.True(t, resp.Snapshot.LocalConsumable)
	require.Equal(t, manifestRef, resp.Snapshot.ManifestRef)
	require.Equal(t, digest, resp.Snapshot.ArtifactDigest)
	require.Equal(t, int64(2048), resp.Snapshot.SizeBytes)
	require.Zero(t, fastlet.snapshotInspectCalls, "consumable CreateSnapshot response must return immediately without polling")

	var persisted apiv1alpha2.SandboxSnapshot
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "snap-pub"}, &persisted))
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhasePublishing, persisted.Status.Phase)
	require.True(t, persisted.Status.LocalConsumable)
	require.Equal(t, manifestRef, persisted.Status.ManifestRef)
	require.NotNil(t, persisted.Status.Triggered)
	require.Equal(t, "fastlet-a", persisted.Status.Triggered.FastletName)
	require.Equal(t, "pod-a", persisted.Status.Triggered.FastletPodUID)
	require.NotNil(t, persisted.Status.ResourceLimits)

	// Hot map is populated before return: even with an empty RouteCache (simulating
	// Informer lag on the same replica), resolveSnapshotAffinity hits Required immediately.
	server.RouteCache = fake.NewClientBuilder().WithScheme(k8sClient.Client.Scheme()).Build()
	affinity, _ := server.resolveSnapshotAffinityWithSource(t.Context(), "default", manifestRef, apiv1alpha2.RuntimeFirecracker)
	require.Equal(t, placement.AffinityRequired, affinity.Mode)
	require.Equal(t, "fastlet-a", affinity.FastletName)
	require.Equal(t, "pod-a", affinity.PodUID)

	// Cross-namespace isolation on the hot map.
	otherNS, _ := server.resolveSnapshotAffinityWithSource(t.Context(), "other", manifestRef, apiv1alpha2.RuntimeFirecracker)
	require.Equal(t, placement.AffinityNone, otherNS.Mode)

	// Idempotent replay of a Publishing && LocalConsumable snapshot returns immediately.
	replay, err := server.CreateSandboxSnapshot(t.Context(), snapshotModeRequest("snap-pub", "", fastpathv2.SnapshotMode_SNAPSHOT_MODE_ROOTFS_ONLY))
	require.NoError(t, err)
	require.Equal(t, fastpathv2.SnapshotPhase_SNAPSHOT_PHASE_PUBLISHING, replay.Snapshot.Phase)
	require.True(t, replay.Snapshot.LocalConsumable)
	require.Zero(t, fastlet.snapshotInspectCalls)
}

func TestCreateSandboxSnapshotPollsWhenNotLocallyConsumableUntilSucceeded(t *testing.T) {
	server, k8sClient, fastlet := newSnapshotServer(t)
	fastlet.mu.Lock()
	fastlet.snapshotStatus = &fastletapi.SnapshotStatus{
		SnapshotID: "snap-legacy",
		Phase:      fastletapi.SnapshotPhasePending,
		Mode:       fastletapi.SnapshotModeFull,
	}
	fastlet.snapshotInspectStatuses = []*fastletapi.SnapshotStatus{
		{SnapshotID: "snap-legacy", Phase: fastletapi.SnapshotPhaseCreating, Mode: fastletapi.SnapshotModeFull},
		{SnapshotID: "snap-legacy", Phase: fastletapi.SnapshotPhasePublishing, LocalConsumable: false, Mode: fastletapi.SnapshotModeFull},
		{
			SnapshotID:     "snap-legacy",
			Phase:          fastletapi.SnapshotPhaseSucceeded,
			Mode:           fastletapi.SnapshotModeFull,
			ManifestRef:    "s3://bucket/publish/snap-legacy/manifest.json",
			ArtifactDigest: strings.Repeat("c", 64),
			SizeBytes:      4096,
		},
	}
	fastlet.mu.Unlock()

	resp, err := server.CreateSandboxSnapshot(t.Context(), snapshotCreateRequest("snap-poll", "app-v2"))
	require.NoError(t, err)
	require.Equal(t, fastpathv2.SnapshotPhase_SNAPSHOT_PHASE_SUCCEEDED, resp.Snapshot.Phase)
	require.False(t, resp.Snapshot.LocalConsumable)
	require.Equal(t, "s3://bucket/publish/snap-legacy/manifest.json", resp.Snapshot.ManifestRef)
	require.Equal(t, 3, fastlet.snapshotInspectCalls)

	var persisted apiv1alpha2.SandboxSnapshot
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "snap-poll"}, &persisted))
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseSucceeded, persisted.Status.Phase)
	require.Equal(t, int64(4096), persisted.Status.SizeBytes)
}

func TestCreateSandboxSnapshotFailedReturnsErrorNotFakeSuccess(t *testing.T) {
	for _, tc := range []struct {
		name     string
		reason   string
		message  string
		wantCode codes.Code
	}{
		{"insufficient-storage", "InsufficientStorage", "staging needs 1Gi, 100Mi free", codes.ResourceExhausted},
		{"generic-worker-failure", "", "pack failed", codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, k8sClient, fastlet := newSnapshotServer(t)
			fastlet.mu.Lock()
			fastlet.snapshotStatus = &fastletapi.SnapshotStatus{
				SnapshotID: "snap-fail",
				Phase:      fastletapi.SnapshotPhaseFailed,
				Reason:     tc.reason,
				Message:    tc.message,
				Mode:       fastletapi.SnapshotModeFull,
			}
			fastlet.mu.Unlock()

			resp, err := server.CreateSandboxSnapshot(t.Context(), snapshotCreateRequest("snap-fail", "app-v2"))
			require.Nil(t, resp)
			require.Equal(t, tc.wantCode, status.Code(err))
			require.ErrorContains(t, err, tc.message)

			var persisted apiv1alpha2.SandboxSnapshot
			require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "snap-fail"}, &persisted))
			require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseFailed, persisted.Status.Phase)
			require.False(t, persisted.Status.LocalConsumable)

			// Replaying the failed request_id must still return the error, not fake success.
			resp, err = server.CreateSandboxSnapshot(t.Context(), snapshotCreateRequest("snap-fail", "app-v2"))
			require.Nil(t, resp)
			require.Equal(t, tc.wantCode, status.Code(err))
		})
	}
}

func TestCreateSandboxSnapshotContextTimeoutPreservesIntentAndReplayConverges(t *testing.T) {
	server, k8sClient, fastlet := newSnapshotServer(t)
	setSandboxImage(t, server, "sandbox-a", ocitemplate.Prefix+"r.example/ns/template:base")
	digest := strings.Repeat("d", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/template@sha256:" + digest

	fastlet.mu.Lock()
	fastlet.snapshotStatus = &fastletapi.SnapshotStatus{
		SnapshotID: "snap-slow",
		Phase:      fastletapi.SnapshotPhaseCreating,
		Mode:       fastletapi.SnapshotModeFull,
	}
	fastlet.snapshotInspectStatuses = []*fastletapi.SnapshotStatus{
		{SnapshotID: "snap-slow", Phase: fastletapi.SnapshotPhaseCreating, Mode: fastletapi.SnapshotModeFull},
	}
	fastlet.mu.Unlock()

	shortCtx, cancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
	defer cancel()
	resp, err := server.CreateSandboxSnapshot(shortCtx, snapshotCreateRequest("snap-timeout", ""))
	require.Nil(t, resp)
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))

	// Intent and initial Creating status remain persisted for Controller and client replay.
	var persisted apiv1alpha2.SandboxSnapshot
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "snap-timeout"}, &persisted))
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseCreating, persisted.Status.Phase)
	require.Equal(t, "snap-slow", persisted.Status.SnapshotID)
	require.NotNil(t, persisted.Status.Triggered)

	// Task finishes local pack and enters Publishing && LocalConsumable; client replays same request_id.
	fastlet.mu.Lock()
	fastlet.snapshotInspectStatuses = []*fastletapi.SnapshotStatus{
		{
			SnapshotID:      "snap-slow",
			Phase:           fastletapi.SnapshotPhasePublishing,
			Mode:            fastletapi.SnapshotModeFull,
			ManifestRef:     manifestRef,
			ArtifactDigest:  digest,
			LocalConsumable: true,
		},
	}
	fastlet.mu.Unlock()

	replay, err := server.CreateSandboxSnapshot(t.Context(), snapshotCreateRequest("snap-timeout", ""))
	require.NoError(t, err)
	require.Equal(t, fastpathv2.SnapshotPhase_SNAPSHOT_PHASE_PUBLISHING, replay.Snapshot.Phase)
	require.True(t, replay.Snapshot.LocalConsumable)
	require.Equal(t, manifestRef, replay.Snapshot.ManifestRef)
	require.Len(t, fastlet.snapshotSpecs, 1, "replay of already-admitted snapshot observes instead of re-triggering")
}

func TestCreateSandboxSnapshotPollObservesDurableTerminalStatusOnTransientObserveFailure(t *testing.T) {
	server, k8sClient, fastlet := newSnapshotServer(t)
	fastlet.mu.Lock()
	fastlet.snapshotStatus = &fastletapi.SnapshotStatus{
		SnapshotID: "snap-lost-node",
		Phase:      fastletapi.SnapshotPhaseCreating,
		Mode:       fastletapi.SnapshotModeFull,
	}
	fastlet.snapshotInspectErr = errors.New("connection refused")
	fastlet.mu.Unlock()

	// Simulate the reconciler marking the CR Failed/SnapshotDeadlineExceeded
	// while FastPath's ObserveSnapshot keeps failing transiently.
	go func() {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			var current apiv1alpha2.SandboxSnapshot
			if err := k8sClient.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "snap-durable-fail"}, &current); err == nil && current.Status.SnapshotID != "" {
				now := metav1.Now()
				current.Status.Phase = apiv1alpha2.SandboxSnapshotPhaseFailed
				current.Status.Message = "snapshot exceeded active deadline"
				current.Status.CompletedAt = &now
				apiMeta.SetStatusCondition(&current.Status.Conditions, metav1.Condition{
					Type: apiv1alpha2.SandboxSnapshotConditionCompleted, Status: metav1.ConditionFalse,
					Reason: "SnapshotDeadlineExceeded", Message: current.Status.Message, LastTransitionTime: now,
				})
				if err := k8sClient.Status().Update(context.Background(), &current); err == nil {
					return
				}
			}
			time.Sleep(time.Millisecond)
		}
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	resp, err := server.CreateSandboxSnapshot(ctx, snapshotCreateRequest("snap-durable-fail", "app-v2"))
	require.Nil(t, resp)
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	require.ErrorContains(t, err, "snapshot exceeded active deadline")
}

func TestCreateSandboxSnapshotPollEnforcesActiveDeadlineWithoutController(t *testing.T) {
	server, k8sClient, fastlet := newSnapshotServer(t)
	now := time.Now()
	server.now = func() time.Time { return now }

	// Seed an aged admitted snapshot whose pinned fastlet is unreachable and no
	// reconciler updates the CR.
	req := snapshotCreateRequest("snap-aged", "app-v2")
	specHash, err := SnapshotSpecHash(req)
	require.NoError(t, err)
	aged := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "snap-aged",
			Namespace:         "default",
			CreationTimestamp: metav1.NewTime(now.Add(-(reconciler.SnapshotActiveDeadline + time.Minute))),
			Annotations: map[string]string{
				assignment.AnnotationRequestID:      req.RequestId,
				assignment.AnnotationCreateSpecHash: specHash,
			},
		},
		Spec: apiv1alpha2.SandboxSnapshotSpec{
			SandboxRef:   apiv1alpha2.SandboxRef{Name: "sandbox-a", Namespace: "default", UID: "sandbox-uid-a"},
			TemplateName: "app-v2",
			Mode:         apiv1alpha2.SandboxSnapshotModeFull,
		},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			SnapshotID: "snap-aged-id",
			Phase:      apiv1alpha2.SandboxSnapshotPhaseCreating,
			Triggered:  &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-a", FastletPodUID: "pod-a"},
		},
	}
	require.NoError(t, k8sClient.Create(t.Context(), aged))
	require.NoError(t, k8sClient.Status().Update(t.Context(), aged))
	fastlet.mu.Lock()
	fastlet.snapshotInspectErr = errors.New("connection refused")
	fastlet.mu.Unlock()

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	resp, err := server.CreateSandboxSnapshot(ctx, req)
	require.Nil(t, resp)
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))

	var persisted apiv1alpha2.SandboxSnapshot
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "snap-aged"}, &persisted))
	require.Equal(t, apiv1alpha2.SandboxSnapshotPhaseFailed, persisted.Status.Phase)
	cond := apiMeta.FindStatusCondition(persisted.Status.Conditions, apiv1alpha2.SandboxSnapshotConditionCompleted)
	require.NotNil(t, cond)
	require.Equal(t, "SnapshotDeadlineExceeded", cond.Reason)
}

func TestCreateSandboxSnapshotPollObservesDurableFailureOnWedgedCreatingObservation(t *testing.T) {
	server, k8sClient, fastlet := newSnapshotServer(t)
	fastlet.mu.Lock()
	fastlet.snapshotStatus = &fastletapi.SnapshotStatus{
		SnapshotID: "snap-wedged",
		Phase:      fastletapi.SnapshotPhaseCreating,
		Mode:       fastletapi.SnapshotModeFull,
	}
	fastlet.snapshotInspectStatuses = []*fastletapi.SnapshotStatus{
		{SnapshotID: "snap-wedged", Phase: fastletapi.SnapshotPhaseCreating, Mode: fastletapi.SnapshotModeFull},
	}
	fastlet.mu.Unlock()

	// Fastlet keeps reporting unchanged Creating, while the reconciler marks
	// the durable CR Failed/SnapshotDeadlineExceeded.
	go func() {
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			var current apiv1alpha2.SandboxSnapshot
			if err := k8sClient.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: "snap-wedged"}, &current); err == nil && current.Status.SnapshotID != "" {
				now := metav1.Now()
				current.Status.Phase = apiv1alpha2.SandboxSnapshotPhaseFailed
				current.Status.Message = "wedged snapshot exceeded deadline"
				current.Status.CompletedAt = &now
				apiMeta.SetStatusCondition(&current.Status.Conditions, metav1.Condition{
					Type: apiv1alpha2.SandboxSnapshotConditionCompleted, Status: metav1.ConditionFalse,
					Reason: "SnapshotDeadlineExceeded", Message: current.Status.Message, LastTransitionTime: now,
				})
				if err := k8sClient.Status().Update(context.Background(), &current); err == nil {
					return
				}
			}
			time.Sleep(time.Millisecond)
		}
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	resp, err := server.CreateSandboxSnapshot(ctx, snapshotCreateRequest("snap-wedged", "app-v2"))
	require.Nil(t, resp)
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	require.ErrorContains(t, err, "wedged snapshot exceeded deadline")
}
