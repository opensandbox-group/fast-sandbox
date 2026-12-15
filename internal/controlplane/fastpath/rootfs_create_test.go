package fastpath

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

func TestCreateRootfsSandboxPublishingLocalConsumableHardAffinity(t *testing.T) {
	digest := strings.Repeat("a", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
	snap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-rootfs-pub", Namespace: "default"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
			Mode:            apiv1alpha2.SandboxSnapshotModeRootfsOnly,
			LocalConsumable: true,
			ManifestRef:     manifestRef,
			ArtifactDigest:  digest,
			ResourceLimits:  &apiv1alpha2.SnapshotResourceLimits{CPU: "500m", Memory: "1Gi"},
			Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-b", FastletPodUID: "pod-b"},
		},
	}
	server, k8sClient, registry, fastlet := newAffinityTestServer(t, snap)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
	registerAffinityFastlet(t, registry, &pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, true, fastletapi.CapabilityRootfsBootCreate)
	registerAffinityFastlet(t, registry, &pool, "fastlet-b", "pod-b", "10.0.0.2", 8, 3, true, fastletapi.CapabilityRootfsBootCreate)

	req := &fastpathv2.CreateRootfsSandboxRequest{
		Create: createRequest("rootfs-from-pub"),
		Source: &fastpathv2.CreateRootfsSandboxRequest_SnapshotName{SnapshotName: snap.Name},
	}
	req.Create.Image = manifestRef
	req.Create.Resources = &fastpathv2.SandboxResourceRequirements{Limits: &fastpathv2.ComputeResourceProfile{Memory: "2Gi"}}

	resp, err := server.CreateRootfsSandbox(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, "500m", resp.Sandbox.Resources.Limits.Cpu)
	require.Equal(t, "2Gi", resp.Sandbox.Resources.Limits.Memory)

	fastlet.mu.Lock()
	require.Equal(t, []string{"10.0.0.2"}, fastlet.createIPs, "Publishing RootfsOnly snapshot must land on producing fastlet-b")
	require.True(t, fastlet.createRequests[0].Sandbox.LocalOnly)
	require.Equal(t, digest, fastlet.createRequests[0].Sandbox.RootfsBootDigest)
	fastlet.mu.Unlock()

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "rootfs-from-pub"}, &persisted))
	pinned, err := assignment.PlacementAffinityFromAnnotation(&persisted)
	require.NoError(t, err)
	require.NotNil(t, pinned)
	require.Equal(t, assignment.PlacementAffinityModeRequired, pinned.Mode)
	require.Equal(t, "fastlet-b", pinned.FastletName)
	require.Equal(t, "pod-b", pinned.FastletPodUID)

	// When fastlet-b is full, Publishing RootfsOnly create must fail with ResourceExhausted and create no CRD.
	registerAffinityFastlet(t, registry, &pool, "fastlet-b", "pod-b", "10.0.0.2", 8, 8, true, fastletapi.CapabilityRootfsBootCreate)
	createsBefore, _, _, _ := k8sClient.counts()
	reqFull := &fastpathv2.CreateRootfsSandboxRequest{
		Create: createRequest("rootfs-pub-full"),
		Source: &fastpathv2.CreateRootfsSandboxRequest_SnapshotName{SnapshotName: snap.Name},
	}
	reqFull.Create.Image = manifestRef
	_, err = server.CreateRootfsSandbox(t.Context(), reqFull)
	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	createsAfter, _, _, _ := k8sClient.counts()
	require.Equal(t, createsBefore, createsAfter, "hard-affinity pre-selection failure must not persist a CRD")
}

func TestCreateRootfsSandboxSucceededUsesSoftAffinityAndFallsBack(t *testing.T) {
	digest := strings.Repeat("b", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
	snap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-rootfs-done", Namespace: "default"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:          apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			Mode:           apiv1alpha2.SandboxSnapshotModeRootfsOnly,
			ManifestRef:    manifestRef,
			ArtifactDigest: digest,
			ResourceLimits: &apiv1alpha2.SnapshotResourceLimits{CPU: "500m", Memory: "1Gi"},
			Triggered:      &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-4", FastletPodUID: "pod-4"},
		},
	}
	server, k8sClient, registry, fastlet := newAffinityTestServer(t, snap)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
	for i := 0; i < 5; i++ {
		used := 0
		if i == 4 {
			used = 3
		}
		registerAffinityFastlet(t, registry, &pool, fmt.Sprintf("fastlet-%d", i), fmt.Sprintf("pod-%d", i), fmt.Sprintf("10.0.0.%d", i+1), 8, used, true, fastletapi.CapabilityRootfsBootCreate)
	}

	req := &fastpathv2.CreateRootfsSandboxRequest{
		Create: createRequest("rootfs-soft-hit"),
		Source: &fastpathv2.CreateRootfsSandboxRequest_SnapshotName{SnapshotName: snap.Name},
	}
	req.Create.Image = manifestRef
	_, err := server.CreateRootfsSandbox(t.Context(), req)
	require.NoError(t, err)
	fastlet.mu.Lock()
	require.Equal(t, []string{"10.0.0.5"}, fastlet.createIPs, "Succeeded RootfsOnly snapshot must prefer producing fastlet-4")
	require.False(t, fastlet.createRequests[0].Sandbox.LocalOnly)
	fastlet.mu.Unlock()

	// Fill fastlet-4 -> soft affinity falls back to another fastlet.
	registerAffinityFastlet(t, registry, &pool, "fastlet-4", "pod-4", "10.0.0.5", 8, 8, true, fastletapi.CapabilityRootfsBootCreate)
	reqFallback := &fastpathv2.CreateRootfsSandboxRequest{
		Create: createRequest("rootfs-soft-fallback"),
		Source: &fastpathv2.CreateRootfsSandboxRequest_SnapshotName{SnapshotName: snap.Name},
	}
	reqFallback.Create.Image = manifestRef
	_, err = server.CreateRootfsSandbox(t.Context(), reqFallback)
	require.NoError(t, err)
	fastlet.mu.Lock()
	require.Len(t, fastlet.createIPs, 2)
	require.NotEqual(t, "10.0.0.5", fastlet.createIPs[1])
	require.False(t, fastlet.createRequests[1].Sandbox.LocalOnly)
	fastlet.mu.Unlock()
}

func TestCreateRootfsSandboxRejectsNonConsumableOrDeletingSnapshots(t *testing.T) {
	digest := strings.Repeat("c", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
	now := metav1.Now()
	cases := []struct {
		name     string
		snap     *apiv1alpha2.SandboxSnapshot
		wantCode codes.Code
	}{
		{
			name: "publishing-not-local-consumable",
			snap: &apiv1alpha2.SandboxSnapshot{
				ObjectMeta: metav1.ObjectMeta{Name: "snap-pub-false", Namespace: "default"},
				Status: apiv1alpha2.SandboxSnapshotStatus{
					Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
					Mode:            apiv1alpha2.SandboxSnapshotModeRootfsOnly,
					LocalConsumable: false,
					ManifestRef:     manifestRef,
					ArtifactDigest:  digest,
					ResourceLimits:  &apiv1alpha2.SnapshotResourceLimits{CPU: "500m", Memory: "1Gi"},
					Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-a", FastletPodUID: "pod-a"},
				},
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "publishing-missing-triggered",
			snap: &apiv1alpha2.SandboxSnapshot{
				ObjectMeta: metav1.ObjectMeta{Name: "snap-pub-notrigger", Namespace: "default"},
				Status: apiv1alpha2.SandboxSnapshotStatus{
					Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
					Mode:            apiv1alpha2.SandboxSnapshotModeRootfsOnly,
					LocalConsumable: true,
					ManifestRef:     manifestRef,
					ArtifactDigest:  digest,
					ResourceLimits:  &apiv1alpha2.SnapshotResourceLimits{CPU: "500m", Memory: "1Gi"},
				},
			},
			wantCode: codes.FailedPrecondition,
		},
		{
			name: "publishing-deleting",
			snap: &apiv1alpha2.SandboxSnapshot{
				ObjectMeta: metav1.ObjectMeta{Name: "snap-pub-del", Namespace: "default", DeletionTimestamp: &now, Finalizers: []string{assignment.SnapshotCleanupFinalizer}},
				Status: apiv1alpha2.SandboxSnapshotStatus{
					Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
					Mode:            apiv1alpha2.SandboxSnapshotModeRootfsOnly,
					LocalConsumable: true,
					ManifestRef:     manifestRef,
					ArtifactDigest:  digest,
					ResourceLimits:  &apiv1alpha2.SnapshotResourceLimits{CPU: "500m", Memory: "1Gi"},
					Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-a", FastletPodUID: "pod-a"},
				},
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "creating-phase",
			snap: &apiv1alpha2.SandboxSnapshot{
				ObjectMeta: metav1.ObjectMeta{Name: "snap-creating", Namespace: "default"},
				Status: apiv1alpha2.SandboxSnapshotStatus{
					Phase:          apiv1alpha2.SandboxSnapshotPhaseCreating,
					Mode:           apiv1alpha2.SandboxSnapshotModeRootfsOnly,
					ManifestRef:    manifestRef,
					ArtifactDigest: digest,
					ResourceLimits: &apiv1alpha2.SnapshotResourceLimits{CPU: "500m", Memory: "1Gi"},
				},
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "failed-phase",
			snap: &apiv1alpha2.SandboxSnapshot{
				ObjectMeta: metav1.ObjectMeta{Name: "snap-failed", Namespace: "default"},
				Status: apiv1alpha2.SandboxSnapshotStatus{
					Phase:          apiv1alpha2.SandboxSnapshotPhaseFailed,
					Mode:           apiv1alpha2.SandboxSnapshotModeRootfsOnly,
					ManifestRef:    manifestRef,
					ArtifactDigest: digest,
					ResourceLimits: &apiv1alpha2.SnapshotResourceLimits{CPU: "500m", Memory: "1Gi"},
				},
			},
			wantCode: codes.InvalidArgument,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server, k8sClient, registry, fastlet := newAffinityTestServer(t, tc.snap)
			var pool apiv1alpha2.SandboxPool
			require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
			registerAffinityFastlet(t, registry, &pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, true, fastletapi.CapabilityRootfsBootCreate)

			req := &fastpathv2.CreateRootfsSandboxRequest{
				Create: createRequest("rootfs-rej-" + tc.name),
				Source: &fastpathv2.CreateRootfsSandboxRequest_SnapshotName{SnapshotName: tc.snap.Name},
			}
			req.Create.Image = manifestRef
			_, err := server.CreateRootfsSandbox(t.Context(), req)
			require.Equal(t, tc.wantCode, status.Code(err))
			creates, _, _, _ := k8sClient.counts()
			require.Zero(t, creates)
			fastlet.mu.Lock()
			require.Empty(t, fastlet.createRequests)
			fastlet.mu.Unlock()
		})
	}
}

func TestCreateRootfsSandboxAllowsIdempotentReplayWhileSnapshotTerminating(t *testing.T) {
	digest := strings.Repeat("d", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
	snap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "snap-rootfs-replay",
			Namespace:  "default",
			Finalizers: []string{assignment.SnapshotCleanupFinalizer},
		},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:          apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			Mode:           apiv1alpha2.SandboxSnapshotModeRootfsOnly,
			ManifestRef:    manifestRef,
			ArtifactDigest: digest,
			ResourceLimits: &apiv1alpha2.SnapshotResourceLimits{CPU: "500m", Memory: "1Gi"},
		},
	}
	server, k8sClient, registry, _ := newAffinityTestServer(t, snap)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
	registerAffinityFastlet(t, registry, &pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, true, fastletapi.CapabilityRootfsBootCreate)

	req := &fastpathv2.CreateRootfsSandboxRequest{
		Create: createRequest("rootfs-replay-ok"),
		Source: &fastpathv2.CreateRootfsSandboxRequest_SnapshotName{SnapshotName: snap.Name},
	}
	req.Create.Image = manifestRef
	firstResp, err := server.CreateRootfsSandbox(t.Context(), req)
	require.NoError(t, err)

	// Mark the RootfsOnly snapshot terminating while rootfs-replay-ok holds it.
	require.NoError(t, k8sClient.Delete(t.Context(), snap))

	// Matching idempotent replay must still succeed.
	replayReq := &fastpathv2.CreateRootfsSandboxRequest{
		Create: createRequest("rootfs-replay-ok"),
		Source: &fastpathv2.CreateRootfsSandboxRequest_SnapshotName{SnapshotName: snap.Name},
	}
	replayReq.Create.Image = manifestRef
	replayResp, err := server.CreateRootfsSandbox(t.Context(), replayReq)
	require.NoError(t, err)
	require.Equal(t, firstResp.GetSandbox().GetIdentity().GetUid(), replayResp.GetSandbox().GetIdentity().GetUid())

	// New consumer against the terminating RootfsOnly snapshot is still rejected.
	newReq := &fastpathv2.CreateRootfsSandboxRequest{
		Create: createRequest("rootfs-new-rejected"),
		Source: &fastpathv2.CreateRootfsSandboxRequest_SnapshotName{SnapshotName: snap.Name},
	}
	newReq.Create.Image = manifestRef
	_, err = server.CreateRootfsSandbox(t.Context(), newReq)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}
