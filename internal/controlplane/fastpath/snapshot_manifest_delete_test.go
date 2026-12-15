package fastpath

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/controllerinternal"
	"fast-sandbox/internal/controlplane/placement"
	"fast-sandbox/internal/controlplane/reconciler"
)

func (s *Server) resolveSnapshotAffinityWithSource(ctx context.Context, namespace, image string, poolRuntime apiv1alpha2.RuntimeName) (placement.FastletAffinity, string) {
	affinity, source, _, err := s.resolveSnapshotAffinity(ctx, namespace, image, poolRuntime)
	if err != nil {
		return placement.FastletAffinity{}, ""
	}
	return affinity, source
}

type stubFastPathManifestDeleter struct {
	err   error
	calls []reconciler.DeleteSnapshotManifestInput
}

func (s *stubFastPathManifestDeleter) DeleteManifest(_ context.Context, input reconciler.DeleteSnapshotManifestInput) error {
	s.calls = append(s.calls, input)
	return s.err
}

func TestDeleteSnapshotManifestRPC(t *testing.T) {
	digest := strings.Repeat("a", 64)
	manifestRef := "oci://registry.example.com/snapshots/demo@sha256:" + digest

	t.Run("unimplemented when deleter not configured", func(t *testing.T) {
		srv := &Server{DefaultNamespace: "default"}
		_, err := srv.DeleteSnapshotManifest(t.Context(), &fastpathv2.DeleteSnapshotManifestRequest{
			PoolRef:     "pool-a",
			ManifestRef: manifestRef,
			SnapshotId:  "snap-1",
		})
		require.Equal(t, codes.Unimplemented, status.Code(err))
	})

	t.Run("validation rejects non-OCI or missing fields", func(t *testing.T) {
		srv := &Server{DefaultNamespace: "default", ManifestDeleter: &stubFastPathManifestDeleter{}}
		_, err := srv.DeleteSnapshotManifest(t.Context(), &fastpathv2.DeleteSnapshotManifestRequest{
			PoolRef:     "pool-a",
			ManifestRef: "s3://bucket/manifest.json",
			SnapshotId:  "snap-1",
		})
		require.Equal(t, codes.InvalidArgument, status.Code(err))
	})

	t.Run("maps in-use and unavailable errors cleanly", func(t *testing.T) {
		srvInUse := &Server{
			DefaultNamespace: "default",
			ManifestDeleter: &stubFastPathManifestDeleter{
				err: &reconciler.SnapshotManifestInUseError{ManifestRef: manifestRef, Sandboxes: 1},
			},
		}
		_, err := srvInUse.DeleteSnapshotManifest(t.Context(), &fastpathv2.DeleteSnapshotManifestRequest{
			PoolRef:     "pool-a",
			ManifestRef: manifestRef,
			SnapshotId:  "snap-1",
		})
		require.Equal(t, codes.FailedPrecondition, status.Code(err))

		srvUnavail := &Server{
			DefaultNamespace: "default",
			ManifestDeleter:  &stubFastPathManifestDeleter{err: controllerinternal.ErrControllerInternalUnavailable},
		}
		_, err = srvUnavail.DeleteSnapshotManifest(t.Context(), &fastpathv2.DeleteSnapshotManifestRequest{
			PoolRef:     "pool-a",
			ManifestRef: manifestRef,
			SnapshotId:  "snap-1",
		})
		require.Equal(t, codes.Unavailable, status.Code(err))
	})

	t.Run("delegates cleanly and evicts hot map on success", func(t *testing.T) {
		stub := &stubFastPathManifestDeleter{}
		srv := &Server{DefaultNamespace: "tenant-a", ManifestDeleter: stub}
		srv.recordPublishingSnapshot(&apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: "snap-1", Namespace: "tenant-a"},
			Status: apiv1alpha2.SandboxSnapshotStatus{
				Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
				LocalConsumable: true,
				ManifestRef:     manifestRef,
				Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fl-1", FastletPodUID: "pod-1"},
			},
		})
		_, err := srv.DeleteSnapshotManifest(t.Context(), &fastpathv2.DeleteSnapshotManifestRequest{
			PoolRef:     "pool-a",
			ManifestRef: manifestRef,
			SnapshotId:  "snap-1",
		})
		require.NoError(t, err)
		require.Len(t, stub.calls, 1)
		require.Equal(t, "tenant-a", stub.calls[0].Namespace)
		require.Equal(t, digest, stub.calls[0].ArtifactDigest)
		_, _, stillHot := srv.lookupRecentPublishingSnapshot("tenant-a", manifestRef, nil, nil)
		require.False(t, stillHot)
	})
}

func TestDeleteSandboxSnapshotRetainArtifactAndHotMapEviction(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	manifestRef := "oci://registry.example.com/snapshots/demo@sha256:" + strings.Repeat("b", 64)
	snap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "snap-retain",
			Namespace:  "default",
			UID:        types.UID("uid-retain"),
			Finalizers: []string{assignment.SnapshotCleanupFinalizer},
		},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
			LocalConsumable: true,
			ManifestRef:     manifestRef,
			Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fl-1", FastletPodUID: "pod-1"},
		},
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(snap).Build()
	srv := &Server{K8sClient: k8sClient, RouteCache: k8sClient, DefaultNamespace: "default"}
	srv.recordPublishingSnapshot(snap)

	_, err := srv.DeleteSandboxSnapshot(t.Context(), &fastpathv2.DeleteSandboxSnapshotRequest{
		Snapshot: &fastpathv2.SandboxReference{
			NamespacedName: &fastpathv2.NamespacedName{Namespace: "default", Name: "snap-retain"},
			ExpectedUid:    "uid-retain",
		},
		RetainArtifact: true,
	})
	require.NoError(t, err)

	var got apiv1alpha2.SandboxSnapshot
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "snap-retain"}, &got))
	require.False(t, got.DeletionTimestamp.IsZero())
	require.Equal(t, "true", got.Annotations[assignment.AnnotationSnapshotRetainArtifact])

	_, _, stillHot := srv.lookupRecentPublishingSnapshot("default", manifestRef, nil, nil)
	require.False(t, stillHot)
}

func TestResolveSnapshotAffinityRejectsTerminatingDeletingOCISnapshot(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	manifestRef := "oci://registry.example.com/snapshots/demo@sha256:" + strings.Repeat("c", 64)
	now := metav1.Now()

	t.Run("terminating without retain-artifact is rejected", func(t *testing.T) {
		snap := &apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "snap-del",
				Namespace:         "default",
				DeletionTimestamp: &now,
				Finalizers:        []string{assignment.SnapshotCleanupFinalizer},
			},
			Status: apiv1alpha2.SandboxSnapshotStatus{
				Phase:       apiv1alpha2.SandboxSnapshotPhaseSucceeded,
				ManifestRef: manifestRef,
			},
		}
		cacheClient := fake.NewClientBuilder().WithScheme(scheme).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, reconciler.SnapshotManifestRefIndex, reconciler.SnapshotManifestRefIndexValues).
			WithObjects(snap).Build()
		srv := &Server{RouteCache: cacheClient}

		_, _, _, err := srv.resolveSnapshotAffinity(t.Context(), "default", manifestRef, apiv1alpha2.RuntimeFirecracker)
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
	})

	t.Run("terminating WITH retain-artifact=true stays consumable", func(t *testing.T) {
		snap := &apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "snap-ttl-retain",
				Namespace:         "default",
				DeletionTimestamp: &now,
				Finalizers:        []string{assignment.SnapshotCleanupFinalizer},
				Annotations:       map[string]string{assignment.AnnotationSnapshotRetainArtifact: "true"},
			},
			Status: apiv1alpha2.SandboxSnapshotStatus{
				Phase:       apiv1alpha2.SandboxSnapshotPhaseSucceeded,
				ManifestRef: manifestRef,
			},
		}
		cacheClient := fake.NewClientBuilder().WithScheme(scheme).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, reconciler.SnapshotManifestRefIndex, reconciler.SnapshotManifestRefIndexValues).
			WithObjects(snap).Build()
		srv := &Server{RouteCache: cacheClient}

		_, _, _, err := srv.resolveSnapshotAffinity(t.Context(), "default", manifestRef, apiv1alpha2.RuntimeFirecracker)
		require.NoError(t, err)
	})
}

func TestCreateSnapshotFromRequestPersistsSourceImageAndTTL(t *testing.T) {
	parentRef := "oci://registry.example.com/snapshots/demo@sha256:" + strings.Repeat("d", 64)
	ttl := int32(300)
	delOnTTL := false
	req := &fastpathv2.CreateSandboxSnapshotRequest{
		RequestId:               "snap-child",
		TtlSecondsAfterFinished: &ttl,
		DeleteManifestOnTtl:     &delOnTTL,
	}
	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-1", Namespace: "default", UID: types.UID("sb-uid")},
		Spec:       apiv1alpha2.SandboxSpec{Image: parentRef, PoolRef: "pool-a"},
	}
	snap := snapshotFromCreateRequest(req, sb, "hash-1")
	require.Equal(t, parentRef, snap.Annotations[assignment.AnnotationSnapshotSourceImage])
	require.NotNil(t, snap.Spec.TTLSecondsAfterFinished)
	require.Equal(t, int32(300), *snap.Spec.TTLSecondsAfterFinished)
	require.NotNil(t, snap.Spec.DeleteManifestOnTTL)
	require.False(t, *snap.Spec.DeleteManifestOnTTL)
}
