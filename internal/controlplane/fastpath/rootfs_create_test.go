package fastpath

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/reconciler"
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

func TestCreateRootfsSandboxArtifactWithoutSnapshotCR(t *testing.T) {
	server, k8sClient, registry, fastlet := newAffinityTestServer(t)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
	registerAffinityFastlet(t, registry, &pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, true, fastletapi.CapabilityRootfsBootCreate)

	digest := strings.Repeat("e", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
	artifactSrc := &fastpathv2.CreateRootfsSandboxRequest_Artifact{
		Artifact: &fastpathv2.RootfsArtifactSource{ManifestRef: manifestRef, ArtifactDigest: digest},
	}
	sourceLimits := &fastpathv2.ComputeResourceProfile{Cpu: "500m", Memory: "1Gi"}

	// 1. Omitted overrides inherit both dimensions from source_limits with zero Snapshot CR reads.
	_, getsBefore, listsBefore, _ := k8sClient.counts()
	reqInheritAll := &fastpathv2.CreateRootfsSandboxRequest{
		Create:       createRequest("rootfs-art-inherit-all"),
		Source:       artifactSrc,
		SourceLimits: sourceLimits,
	}
	reqInheritAll.Create.Image = manifestRef
	resp, err := server.CreateRootfsSandbox(t.Context(), reqInheritAll)
	require.NoError(t, err)
	require.Equal(t, "500m", resp.GetSandbox().GetResources().GetLimits().GetCpu())
	require.Equal(t, "1Gi", resp.GetSandbox().GetResources().GetLimits().GetMemory())
	_, getsAfter, listsAfter, _ := k8sClient.counts()
	require.Equal(t, getsBefore+1, getsAfter, "steady-state artifact create must only perform the Sandbox idempotency Get")
	require.Equal(t, listsBefore, listsAfter, "steady-state artifact create must perform zero etcd Lists")

	// 2. Single-dimension override inherits the omitted dimension; expired affinity_snapshot_name degrades silently.
	reqSingle := &fastpathv2.CreateRootfsSandboxRequest{
		Create:               createRequest("rootfs-art-single"),
		Source:               artifactSrc,
		SourceLimits:         sourceLimits,
		AffinitySnapshotName: "expired-snapshot-cr",
	}
	reqSingle.Create.Image = manifestRef
	reqSingle.Create.Resources = &fastpathv2.SandboxResourceRequirements{Limits: &fastpathv2.ComputeResourceProfile{Memory: "2Gi"}}
	respSingle, err := server.CreateRootfsSandbox(t.Context(), reqSingle)
	require.NoError(t, err)
	require.Equal(t, "500m", respSingle.GetSandbox().GetResources().GetLimits().GetCpu())
	require.Equal(t, "2Gi", respSingle.GetSandbox().GetResources().GetLimits().GetMemory())

	// 3. Full override succeeds even when source_limits is omitted.
	reqFullOverride := &fastpathv2.CreateRootfsSandboxRequest{
		Create: createRequest("rootfs-art-full-override"),
		Source: artifactSrc,
	}
	reqFullOverride.Create.Image = manifestRef
	reqFullOverride.Create.Resources = &fastpathv2.SandboxResourceRequirements{
		Limits: &fastpathv2.ComputeResourceProfile{Cpu: "1", Memory: "2Gi"},
	}
	respFull, err := server.CreateRootfsSandbox(t.Context(), reqFullOverride)
	require.NoError(t, err)
	require.Equal(t, "1", respFull.GetSandbox().GetResources().GetLimits().GetCpu())
	require.Equal(t, "2Gi", respFull.GetSandbox().GetResources().GetLimits().GetMemory())

	// 4. Missing omitted dimension in source_limits fails closed with InvalidArgument.
	reqMissingLimit := &fastpathv2.CreateRootfsSandboxRequest{
		Create:       createRequest("rootfs-art-missing-limit"),
		Source:       artifactSrc,
		SourceLimits: &fastpathv2.ComputeResourceProfile{Memory: "1Gi"},
	}
	reqMissingLimit.Create.Image = manifestRef
	reqMissingLimit.Create.Resources = &fastpathv2.SandboxResourceRequirements{Limits: &fastpathv2.ComputeResourceProfile{Memory: "2Gi"}}
	_, err = server.CreateRootfsSandbox(t.Context(), reqMissingLimit)
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	// 5. Native s3:// RootfsOnly artifact without CR also succeeds.
	nativeDigest := strings.Repeat("9", 64)
	reqNative := &fastpathv2.CreateRootfsSandboxRequest{
		Create: createRequest("rootfs-art-native"),
		Source: &fastpathv2.CreateRootfsSandboxRequest_Artifact{
			Artifact: &fastpathv2.RootfsArtifactSource{
				ManifestRef:    "s3://snapshots/osb-snap-1/manifest.json",
				ArtifactDigest: nativeDigest,
			},
		},
		SourceLimits: sourceLimits,
	}
	reqNative.Create.Image = "osb-snap-1"
	respNative, err := server.CreateRootfsSandbox(t.Context(), reqNative)
	require.NoError(t, err)
	require.Equal(t, "500m", respNative.GetSandbox().GetResources().GetLimits().GetCpu())
	require.Equal(t, "1Gi", respNative.GetSandbox().GetResources().GetLimits().GetMemory())

	fastlet.mu.Lock()
	require.Len(t, fastlet.createRequests, 4)
	require.Equal(t, digest, fastlet.createRequests[0].Sandbox.RootfsBootDigest)
	require.Equal(t, nativeDigest, fastlet.createRequests[3].Sandbox.RootfsBootDigest)
	fastlet.mu.Unlock()
}

func TestCreateRootfsSandboxArtifactIdempotentReplayAcrossCRExpiry(t *testing.T) {
	digest := strings.Repeat("a", 32) + strings.Repeat("b", 32)
	manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
	snap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-art-pub", Namespace: "default"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
			Mode:            apiv1alpha2.SandboxSnapshotModeRootfsOnly,
			LocalConsumable: true,
			ManifestRef:     manifestRef,
			ArtifactDigest:  digest,
			Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-b", FastletPodUID: "pod-b"},
		},
	}
	server, k8sClient, registry, fastlet := newAffinityTestServer(t, snap)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
	registerAffinityFastlet(t, registry, &pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, true, fastletapi.CapabilityRootfsBootCreate)
	registerAffinityFastlet(t, registry, &pool, "fastlet-b", "pod-b", "10.0.0.2", 8, 2, true, fastletapi.CapabilityRootfsBootCreate)

	firstReq := &fastpathv2.CreateRootfsSandboxRequest{
		Create: createRequest("rootfs-art-replay"),
		Source: &fastpathv2.CreateRootfsSandboxRequest_Artifact{
			Artifact: &fastpathv2.RootfsArtifactSource{
				ManifestRef:    " " + manifestRef + " ",
				ArtifactDigest: " " + strings.ToUpper(digest) + " ",
			},
		},
		SourceLimits:         &fastpathv2.ComputeResourceProfile{Cpu: "500m", Memory: "1Gi"},
		AffinitySnapshotName: snap.Name,
	}
	firstReq.Create.Image = manifestRef
	firstReq.Create.Resources = &fastpathv2.SandboxResourceRequirements{Limits: &fastpathv2.ComputeResourceProfile{Memory: "2Gi"}}
	firstResp, err := server.CreateRootfsSandbox(t.Context(), firstReq)
	require.NoError(t, err)
	fastlet.mu.Lock()
	require.Equal(t, []string{"10.0.0.2"}, fastlet.createIPs)
	require.True(t, fastlet.createRequests[0].Sandbox.LocalOnly)
	fastlet.mu.Unlock()

	// Expire the SandboxSnapshot CR completely from etcd/cache.
	require.NoError(t, k8sClient.Delete(t.Context(), snap))

	// Retry after CR expiry without affinity_snapshot_name and with equivalent quantities.
	replayNoHint := &fastpathv2.CreateRootfsSandboxRequest{
		Create: createRequest("rootfs-art-replay"),
		Source: &fastpathv2.CreateRootfsSandboxRequest_Artifact{
			Artifact: &fastpathv2.RootfsArtifactSource{ManifestRef: manifestRef, ArtifactDigest: digest},
		},
		SourceLimits: &fastpathv2.ComputeResourceProfile{Cpu: "0.5", Memory: "1024Mi"},
	}
	replayNoHint.Create.Image = manifestRef
	replayNoHint.Create.Resources = &fastpathv2.SandboxResourceRequirements{Limits: &fastpathv2.ComputeResourceProfile{Memory: "2048Mi"}}
	replayResp, err := server.CreateRootfsSandbox(t.Context(), replayNoHint)
	require.NoError(t, err)
	require.Equal(t, firstResp.GetSandbox().GetIdentity().GetUid(), replayResp.GetSandbox().GetIdentity().GetUid())

	// Conflicting inherited CPU in source_limits under the same request_id must be rejected.
	conflictReq := &fastpathv2.CreateRootfsSandboxRequest{
		Create: createRequest("rootfs-art-replay"),
		Source: &fastpathv2.CreateRootfsSandboxRequest_Artifact{
			Artifact: &fastpathv2.RootfsArtifactSource{ManifestRef: manifestRef, ArtifactDigest: digest},
		},
		SourceLimits: &fastpathv2.ComputeResourceProfile{Cpu: "1", Memory: "1Gi"},
	}
	conflictReq.Create.Image = manifestRef
	conflictReq.Create.Resources = &fastpathv2.SandboxResourceRequirements{Limits: &fastpathv2.ComputeResourceProfile{Memory: "2Gi"}}
	_, err = server.CreateRootfsSandbox(t.Context(), conflictReq)
	require.Equal(t, codes.AlreadyExists, status.Code(err))
}

func TestCreateRootfsSandboxArtifactAffinityWatchLagAndSucceededSoftAffinity(t *testing.T) {
	digest := strings.Repeat("7", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
	pubSnap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-lag-pub", Namespace: "default"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
			Mode:            apiv1alpha2.SandboxSnapshotModeRootfsOnly,
			LocalConsumable: true,
			ManifestRef:     manifestRef,
			ArtifactDigest:  digest,
			Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-b", FastletPodUID: "pod-b"},
		},
	}
	server, k8sClient, registry, fastlet := newAffinityTestServer(t, pubSnap)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))

	// Replace RouteCache with a lagging cache that has not observed pubSnap yet (multi-replica watch lag).
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	laggingCache := fake.NewClientBuilder().WithScheme(scheme).
		WithIndex(&apiv1alpha2.SandboxSnapshot{}, reconciler.SnapshotManifestRefIndex, reconciler.SnapshotManifestRefIndexValues).
		WithIndex(&apiv1alpha2.SandboxSnapshot{}, reconciler.SnapshotTemplateNameIndex, reconciler.SnapshotTemplateNameIndexValues).
		WithObjects(&pool).
		Build()
	server.RouteCache = laggingCache

	registerAffinityFastlet(t, registry, &pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, true, fastletapi.CapabilityRootfsBootCreate)
	registerAffinityFastlet(t, registry, &pool, "fastlet-b", "pod-b", "10.0.0.2", 8, 3, true, fastletapi.CapabilityRootfsBootCreate)

	req := &fastpathv2.CreateRootfsSandboxRequest{
		Create: createRequest("rootfs-art-watch-lag"),
		Source: &fastpathv2.CreateRootfsSandboxRequest_Artifact{
			Artifact: &fastpathv2.RootfsArtifactSource{ManifestRef: manifestRef, ArtifactDigest: digest},
		},
		SourceLimits:         &fastpathv2.ComputeResourceProfile{Cpu: "500m", Memory: "1Gi"},
		AffinitySnapshotName: pubSnap.Name,
	}
	req.Create.Image = manifestRef
	_, err := server.CreateRootfsSandbox(t.Context(), req)
	require.NoError(t, err)
	fastlet.mu.Lock()
	require.Equal(t, []string{"10.0.0.2"}, fastlet.createIPs, "affinity_snapshot_name must rescue cross-replica Publishing watch lag")
	require.True(t, fastlet.createRequests[0].Sandbox.LocalOnly)
	fastlet.mu.Unlock()

	var persisted apiv1alpha2.Sandbox
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "rootfs-art-watch-lag"}, &persisted))
	pinned, err := assignment.PlacementAffinityFromAnnotation(&persisted)
	require.NoError(t, err)
	require.NotNil(t, pinned)
	require.Equal(t, assignment.PlacementAffinityModeRequired, pinned.Mode)
	require.Equal(t, pubSnap.Name, pinned.SourceSnapshotName)

	// Succeeded CR in RouteCache without affinity_snapshot_name applies Preferred affinity and falls back when full.
	doneDigest := strings.Repeat("8", 64)
	doneRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + doneDigest
	doneSnap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-done-cached", Namespace: "default"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:          apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			Mode:           apiv1alpha2.SandboxSnapshotModeRootfsOnly,
			ManifestRef:    doneRef,
			ArtifactDigest: doneDigest,
			Triggered:      &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-b", FastletPodUID: "pod-b"},
		},
	}
	serverDone, k8sDone, regDone, flDone := newAffinityTestServer(t, doneSnap)
	require.NoError(t, k8sDone.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
	registerAffinityFastlet(t, regDone, &pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, true, fastletapi.CapabilityRootfsBootCreate)
	registerAffinityFastlet(t, regDone, &pool, "fastlet-b", "pod-b", "10.0.0.2", 8, 3, true, fastletapi.CapabilityRootfsBootCreate)

	_, _, listsBefore, _ := k8sDone.counts()
	reqSoft := &fastpathv2.CreateRootfsSandboxRequest{
		Create: createRequest("rootfs-art-soft"),
		Source: &fastpathv2.CreateRootfsSandboxRequest_Artifact{
			Artifact: &fastpathv2.RootfsArtifactSource{ManifestRef: doneRef, ArtifactDigest: doneDigest},
		},
		SourceLimits: &fastpathv2.ComputeResourceProfile{Cpu: "500m", Memory: "1Gi"},
	}
	reqSoft.Create.Image = doneRef
	_, err = serverDone.CreateRootfsSandbox(t.Context(), reqSoft)
	require.NoError(t, err)
	_, _, listsAfter, _ := k8sDone.counts()
	require.Equal(t, listsBefore, listsAfter, "Succeeded soft affinity must use RouteCache without etcd List")
	flDone.mu.Lock()
	require.Equal(t, []string{"10.0.0.2"}, flDone.createIPs)
	require.False(t, flDone.createRequests[0].Sandbox.LocalOnly)
	flDone.mu.Unlock()
}

func TestCreateRootfsSandboxArtifactValidationAndTerminatingFences(t *testing.T) {
	digest := strings.Repeat("6", 64)
	otherDigest := strings.Repeat("5", 64)
	manifestRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + digest
	now := metav1.Now()

	terminatingNonRetain := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "snap-del-nonretain",
			Namespace:         "default",
			DeletionTimestamp: &now,
			Finalizers:        []string{assignment.SnapshotCleanupFinalizer},
		},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:          apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			Mode:           apiv1alpha2.SandboxSnapshotModeRootfsOnly,
			ManifestRef:    manifestRef,
			ArtifactDigest: digest,
		},
	}
	unrelatedFull := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-unrelated-full", Namespace: "default"},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:          apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			Mode:           apiv1alpha2.SandboxSnapshotModeFull,
			ManifestRef:    ocitemplate.Prefix + "r.example/ns/repo@sha256:" + otherDigest,
			ArtifactDigest: otherDigest,
			Triggered:      &apiv1alpha2.SnapshotTrigger{FastletName: "fastlet-b", FastletPodUID: "pod-b"},
		},
	}

	server, k8sClient, registry, fastlet := newAffinityTestServer(t, terminatingNonRetain, unrelatedFull)
	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
	registerAffinityFastlet(t, registry, &pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, true, fastletapi.CapabilityRootfsBootCreate)

	sourceLimits := &fastpathv2.ComputeResourceProfile{Cpu: "500m", Memory: "1Gi"}
	errorCases := []struct {
		name     string
		buildReq func() *fastpathv2.CreateRootfsSandboxRequest
		wantCode codes.Code
	}{
		{
			name: "missing-source",
			buildReq: func() *fastpathv2.CreateRootfsSandboxRequest {
				r := &fastpathv2.CreateRootfsSandboxRequest{Create: createRequest("rej-no-src"), SourceLimits: sourceLimits}
				r.Create.Image = manifestRef
				return r
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "affinity-hint-without-artifact",
			buildReq: func() *fastpathv2.CreateRootfsSandboxRequest {
				r := &fastpathv2.CreateRootfsSandboxRequest{
					Create:               createRequest("rej-hint-snap"),
					Source:               &fastpathv2.CreateRootfsSandboxRequest_SnapshotName{SnapshotName: "any"},
					AffinitySnapshotName: "hint",
				}
				r.Create.Image = manifestRef
				return r
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "malformed-digest",
			buildReq: func() *fastpathv2.CreateRootfsSandboxRequest {
				r := &fastpathv2.CreateRootfsSandboxRequest{
					Create: createRequest("rej-bad-digest"),
					Source: &fastpathv2.CreateRootfsSandboxRequest_Artifact{
						Artifact: &fastpathv2.RootfsArtifactSource{ManifestRef: manifestRef, ArtifactDigest: "not-hex"},
					},
					SourceLimits: sourceLimits,
				}
				r.Create.Image = manifestRef
				return r
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "oci-image-mismatch",
			buildReq: func() *fastpathv2.CreateRootfsSandboxRequest {
				r := &fastpathv2.CreateRootfsSandboxRequest{
					Create: createRequest("rej-img-mismatch"),
					Source: &fastpathv2.CreateRootfsSandboxRequest_Artifact{
						Artifact: &fastpathv2.RootfsArtifactSource{ManifestRef: manifestRef, ArtifactDigest: digest},
					},
					SourceLimits: sourceLimits,
				}
				r.Create.Image = ocitemplate.Prefix + "r.example/ns/repo@sha256:" + otherDigest
				return r
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "oci-digest-mismatch",
			buildReq: func() *fastpathv2.CreateRootfsSandboxRequest {
				r := &fastpathv2.CreateRootfsSandboxRequest{
					Create: createRequest("rej-dig-mismatch"),
					Source: &fastpathv2.CreateRootfsSandboxRequest_Artifact{
						Artifact: &fastpathv2.RootfsArtifactSource{ManifestRef: manifestRef, ArtifactDigest: otherDigest},
					},
					SourceLimits: sourceLimits,
				}
				r.Create.Image = manifestRef
				return r
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "unknown-scheme",
			buildReq: func() *fastpathv2.CreateRootfsSandboxRequest {
				r := &fastpathv2.CreateRootfsSandboxRequest{
					Create: createRequest("rej-scheme"),
					Source: &fastpathv2.CreateRootfsSandboxRequest_Artifact{
						Artifact: &fastpathv2.RootfsArtifactSource{ManifestRef: "https://example.com/manifest.json", ArtifactDigest: digest},
					},
					SourceLimits: sourceLimits,
				}
				r.Create.Image = "https://example.com/manifest.json"
				return r
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "s3-manifest-with-oci-image",
			buildReq: func() *fastpathv2.CreateRootfsSandboxRequest {
				r := &fastpathv2.CreateRootfsSandboxRequest{
					Create: createRequest("rej-s3-oci"),
					Source: &fastpathv2.CreateRootfsSandboxRequest_Artifact{
						Artifact: &fastpathv2.RootfsArtifactSource{ManifestRef: "s3://bucket/manifest.json", ArtifactDigest: digest},
					},
					SourceLimits: sourceLimits,
				}
				r.Create.Image = manifestRef
				return r
			},
			wantCode: codes.InvalidArgument,
		},
		{
			name: "terminating-non-retain-via-cache",
			buildReq: func() *fastpathv2.CreateRootfsSandboxRequest {
				r := &fastpathv2.CreateRootfsSandboxRequest{
					Create: createRequest("rej-term-cache"),
					Source: &fastpathv2.CreateRootfsSandboxRequest_Artifact{
						Artifact: &fastpathv2.RootfsArtifactSource{ManifestRef: manifestRef, ArtifactDigest: digest},
					},
					SourceLimits: sourceLimits,
				}
				r.Create.Image = manifestRef
				return r
			},
			wantCode: codes.FailedPrecondition,
		},
		{
			name: "terminating-non-retain-via-hint",
			buildReq: func() *fastpathv2.CreateRootfsSandboxRequest {
				r := &fastpathv2.CreateRootfsSandboxRequest{
					Create: createRequest("rej-term-hint"),
					Source: &fastpathv2.CreateRootfsSandboxRequest_Artifact{
						Artifact: &fastpathv2.RootfsArtifactSource{ManifestRef: manifestRef, ArtifactDigest: digest},
					},
					SourceLimits:         sourceLimits,
					AffinitySnapshotName: terminatingNonRetain.Name,
				}
				r.Create.Image = manifestRef
				return r
			},
			wantCode: codes.FailedPrecondition,
		},
	}

	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			createsBefore, _, _, _ := k8sClient.counts()
			_, err := server.CreateRootfsSandbox(t.Context(), tc.buildReq())
			require.Equal(t, tc.wantCode, status.Code(err))
			createsAfter, _, _, _ := k8sClient.counts()
			require.Equal(t, createsBefore, createsAfter)
		})
	}
	fastlet.mu.Lock()
	require.Empty(t, fastlet.createRequests)
	fastlet.mu.Unlock()

	// Terminating Succeeded CR with retain-artifact=true (TTL/CR retirement) must allow artifact restore,
	// and an unrelated affinity_snapshot_name must be ignored cleanly.
	retainDigest := strings.Repeat("4", 64)
	retainRef := ocitemplate.Prefix + "r.example/ns/repo@sha256:" + retainDigest
	terminatingRetained := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "snap-del-retained",
			Namespace:         "default",
			DeletionTimestamp: &now,
			Finalizers:        []string{assignment.SnapshotCleanupFinalizer},
			Annotations:       map[string]string{assignment.AnnotationSnapshotRetainArtifact: assignment.SnapshotRetainArtifactTrue},
		},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:          apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			Mode:           apiv1alpha2.SandboxSnapshotModeRootfsOnly,
			ManifestRef:    retainRef,
			ArtifactDigest: retainDigest,
		},
	}
	serverRetain, k8sRetain, regRetain, _ := newAffinityTestServer(t, terminatingRetained, unrelatedFull)
	require.NoError(t, k8sRetain.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "pool-a"}, &pool))
	registerAffinityFastlet(t, regRetain, &pool, "fastlet-a", "pod-a", "10.0.0.1", 8, 0, true, fastletapi.CapabilityRootfsBootCreate)

	for i, hintName := range []string{"", terminatingRetained.Name, unrelatedFull.Name} {
		reqOK := &fastpathv2.CreateRootfsSandboxRequest{
			Create: createRequest(fmt.Sprintf("ok-retain-%d", i)),
			Source: &fastpathv2.CreateRootfsSandboxRequest_Artifact{
				Artifact: &fastpathv2.RootfsArtifactSource{ManifestRef: retainRef, ArtifactDigest: retainDigest},
			},
			SourceLimits:         sourceLimits,
			AffinitySnapshotName: hintName,
		}
		reqOK.Create.Image = retainRef
		_, err := serverRetain.CreateRootfsSandbox(t.Context(), reqOK)
		require.NoError(t, err, "hint=%q", hintName)
	}
}
