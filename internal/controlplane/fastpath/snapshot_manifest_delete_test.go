package fastpath

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	"fast-sandbox/internal/controlplane/placement"
	"fast-sandbox/internal/controlplane/reconciler"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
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

	t.Run("maps in-use, missing secret, forbidden, and internal errors cleanly", func(t *testing.T) {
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

		srvNotFound := &Server{
			DefaultNamespace: "default",
			ManifestDeleter: &stubFastPathManifestDeleter{
				err: apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, "pool-a-registry"),
			},
		}
		_, err = srvNotFound.DeleteSnapshotManifest(t.Context(), &fastpathv2.DeleteSnapshotManifestRequest{
			PoolRef:     "pool-a",
			ManifestRef: manifestRef,
			SnapshotId:  "snap-1",
		})
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		require.NotContains(t, err.Error(), "pool-a-registry")

		srvDenied := &Server{
			DefaultNamespace: "default",
			ManifestDeleter: &stubFastPathManifestDeleter{
				err: apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, "pool-a-registry", errors.New("forbidden")),
			},
		}
		_, err = srvDenied.DeleteSnapshotManifest(t.Context(), &fastpathv2.DeleteSnapshotManifestRequest{
			PoolRef:     "pool-a",
			ManifestRef: manifestRef,
			SnapshotId:  "snap-1",
		})
		require.Equal(t, codes.PermissionDenied, status.Code(err))

		srvInternal := &Server{
			DefaultNamespace: "default",
			ManifestDeleter: &stubFastPathManifestDeleter{
				err: errors.New("secret backend error"),
			},
		}
		_, err = srvInternal.DeleteSnapshotManifest(t.Context(), &fastpathv2.DeleteSnapshotManifestRequest{
			PoolRef:     "pool-a",
			ManifestRef: manifestRef,
			SnapshotId:  "snap-1",
		})
		require.Equal(t, codes.Internal, status.Code(err))
		require.NotContains(t, err.Error(), "secret backend error")

		srvOwnership := &Server{
			DefaultNamespace: "default",
			ManifestDeleter: &stubFastPathManifestDeleter{
				err: ocitemplate.ErrManifestOwnershipMismatch,
			},
		}
		_, err = srvOwnership.DeleteSnapshotManifest(t.Context(), &fastpathv2.DeleteSnapshotManifestRequest{
			PoolRef:     "pool-a",
			ManifestRef: manifestRef,
			SnapshotId:  "snap-1",
		})
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		require.Contains(t, err.Error(), "manifest does not match a deletable snapshot publication target")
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

	// Explicit retain_artifact=false must clear any stale retain-artifact=true
	// annotation left behind before DeletionTimestamp was set (e.g., interrupted TTL update).
	staleRetained := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "snap-stale-retain",
			Namespace:   "default",
			UID:         types.UID("uid-stale-retain"),
			Finalizers:  []string{assignment.SnapshotCleanupFinalizer},
			Annotations: map[string]string{assignment.AnnotationSnapshotRetainArtifact: assignment.SnapshotRetainArtifactTrue},
		},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:       apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			ManifestRef: manifestRef,
		},
	}
	require.NoError(t, k8sClient.Create(t.Context(), staleRetained))
	_, err = srv.DeleteSandboxSnapshot(t.Context(), &fastpathv2.DeleteSandboxSnapshotRequest{
		Snapshot: &fastpathv2.SandboxReference{
			NamespacedName: &fastpathv2.NamespacedName{Namespace: "default", Name: "snap-stale-retain"},
			ExpectedUid:    "uid-stale-retain",
		},
		RetainArtifact: false,
	})
	require.NoError(t, err)
	require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKey{Namespace: "default", Name: "snap-stale-retain"}, &got))
	require.False(t, got.DeletionTimestamp.IsZero())
	require.Empty(t, got.Annotations[assignment.AnnotationSnapshotRetainArtifact])

	// Switching retain_artifact mode after DeletionTimestamp is already set must
	// return FailedPrecondition, while repeating the active mode remains idempotent.
	_, err = srv.DeleteSandboxSnapshot(t.Context(), &fastpathv2.DeleteSandboxSnapshotRequest{
		Snapshot: &fastpathv2.SandboxReference{
			NamespacedName: &fastpathv2.NamespacedName{Namespace: "default", Name: "snap-stale-retain"},
			ExpectedUid:    "uid-stale-retain",
		},
		RetainArtifact: true,
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))

	_, err = srv.DeleteSandboxSnapshot(t.Context(), &fastpathv2.DeleteSandboxSnapshotRequest{
		Snapshot: &fastpathv2.SandboxReference{
			NamespacedName: &fastpathv2.NamespacedName{Namespace: "default", Name: "snap-stale-retain"},
			ExpectedUid:    "uid-stale-retain",
		},
		RetainArtifact: false,
	})
	require.NoError(t, err)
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

func TestCreateSandboxSnapshotNegativeTTLAndHashCompatibility(t *testing.T) {
	neg := int32(-1)
	srv := &Server{DefaultNamespace: "default"}
	_, err := srv.CreateSandboxSnapshot(t.Context(), &fastpathv2.CreateSandboxSnapshotRequest{
		RequestId: "snap-neg-ttl",
		Sandbox: &fastpathv2.SandboxReference{
			NamespacedName: &fastpathv2.NamespacedName{Namespace: "default", Name: "sb-1"},
		},
		TtlSecondsAfterFinished: &neg,
	})
	require.Equal(t, codes.InvalidArgument, status.Code(err))

	baseReq := &fastpathv2.CreateSandboxSnapshotRequest{
		RequestId: "req-1",
		Sandbox: &fastpathv2.SandboxReference{
			NamespacedName: &fastpathv2.NamespacedName{Namespace: "default", Name: "sb-1"},
		},
		TemplateName: "tpl-a",
	}
	fullReq := &fastpathv2.CreateSandboxSnapshotRequest{
		RequestId: "req-2",
		Sandbox: &fastpathv2.SandboxReference{
			NamespacedName: &fastpathv2.NamespacedName{Namespace: "default", Name: "sb-1"},
		},
		TemplateName: "tpl-a",
		Mode:         fastpathv2.SnapshotMode_SNAPSHOT_MODE_FULL,
	}
	h1, err := SnapshotSpecHash(baseReq)
	require.NoError(t, err)
	h2, err := SnapshotSpecHash(fullReq)
	require.NoError(t, err)
	require.Equal(t, h1, h2)
}

func TestVerifyActiveOCISnapshotNotDeletingRollbackPaths(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	manifestRef := "oci://registry.example.com/snapshots/demo@sha256:" + strings.Repeat("e", 64)
	now := metav1.Now()

	newSandbox := func(name string) *apiv1alpha2.Sandbox {
		return &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{
				Name:       name,
				Namespace:  "default",
				UID:        types.UID("uid-" + name),
				Finalizers: []string{assignment.CleanupFinalizer},
			},
			Spec: apiv1alpha2.SandboxSpec{Image: manifestRef, PoolRef: "pool-a"},
		}
	}

	t.Run("rolls back newly created Sandbox when live snapshot is terminating without retain-artifact", func(t *testing.T) {
		sb := newSandbox("sb-rollback-del")
		deletingSnap := &apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "snap-del",
				Namespace:         "default",
				DeletionTimestamp: &now,
				Finalizers:        []string{assignment.SnapshotCleanupFinalizer},
			},
			Status: apiv1alpha2.SandboxSnapshotStatus{Phase: apiv1alpha2.SandboxSnapshotPhaseSucceeded, ManifestRef: manifestRef},
		}
		k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(sb, deletingSnap).Build()
		srv := &Server{K8sClient: k8sClient}

		err := srv.verifyActiveOCISnapshotNotDeleting(t.Context(), &acceptedCreate{sandbox: sb, created: true}, "snap-del")
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		var after apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKeyFromObject(sb), &after))
		require.False(t, after.DeletionTimestamp.IsZero(), "rolled-back Sandbox must be marked deleting")
	})

	t.Run("rolls back newly created Sandbox when live Get returns transient error", func(t *testing.T) {
		sb := newSandbox("sb-rollback-err")
		k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(sb).WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*apiv1alpha2.SandboxSnapshot); ok {
					return errors.New("apiserver timeout")
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}).Build()
		srv := &Server{K8sClient: k8sClient}

		err := srv.verifyActiveOCISnapshotNotDeleting(t.Context(), &acceptedCreate{sandbox: sb, created: true}, "snap-err")
		require.Error(t, err)
		var after apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKeyFromObject(sb), &after))
		require.False(t, after.DeletionTimestamp.IsZero(), "rolled-back Sandbox must be marked deleting")
	})

	t.Run("allows Sandbox when snapshot is NotFound (TTL-reaped) or marked retain-artifact=true", func(t *testing.T) {
		sbNotFound := newSandbox("sb-ttl-gone")
		k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(sbNotFound).Build()
		srv := &Server{K8sClient: k8sClient}
		require.NoError(t, srv.verifyActiveOCISnapshotNotDeleting(t.Context(), &acceptedCreate{sandbox: sbNotFound, created: true}, "snap-gone"))
		var kept apiv1alpha2.Sandbox
		require.NoError(t, k8sClient.Get(t.Context(), client.ObjectKeyFromObject(sbNotFound), &kept))

		sbRetained := newSandbox("sb-retained")
		retainedSnap := &apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "snap-retained",
				Namespace:         "default",
				DeletionTimestamp: &now,
				Finalizers:        []string{assignment.SnapshotCleanupFinalizer},
				Annotations:       map[string]string{assignment.AnnotationSnapshotRetainArtifact: assignment.SnapshotRetainArtifactTrue},
			},
		}
		k8sClient2 := fake.NewClientBuilder().WithScheme(scheme).WithObjects(sbRetained, retainedSnap).Build()
		srv2 := &Server{K8sClient: k8sClient2}
		require.NoError(t, srv2.verifyActiveOCISnapshotNotDeleting(t.Context(), &acceptedCreate{sandbox: sbRetained, created: true}, "snap-retained"))
		require.NoError(t, k8sClient2.Get(t.Context(), client.ObjectKeyFromObject(sbRetained), &kept))
	})
}

func TestCreateSandboxAllowsIdempotentReplayWhileOCISnapshotTerminating(t *testing.T) {
	srv, k8sClient, _, _ := newV2Server(t)
	srv.RouteCache = k8sClient
	ctx := t.Context()

	var pool apiv1alpha2.SandboxPool
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "pool-a"}, &pool))
	pool.Spec.Runtime = apiv1alpha2.RuntimeFirecracker
	require.NoError(t, k8sClient.Update(ctx, &pool))

	digest := strings.Repeat("7", 64)
	manifestRef := "oci://registry.example.com/snapshots/demo@sha256:" + digest
	snap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "snap-replay",
			Namespace:  "default",
			Finalizers: []string{assignment.SnapshotCleanupFinalizer},
		},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:          apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			ManifestRef:    manifestRef,
			ArtifactDigest: digest,
		},
	}
	require.NoError(t, k8sClient.Create(ctx, snap))

	req := createRequest("sb-replay-ok")
	req.Image = manifestRef
	firstResp, err := srv.CreateSandbox(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, firstResp.GetSandbox())

	// Mark the snapshot terminating (held by finalizer while sb-replay-ok lives).
	require.NoError(t, k8sClient.Delete(ctx, snap))

	// Matching idempotent replay must still succeed (no new consumer created).
	replayResp, err := srv.CreateSandbox(ctx, createRequestWithImage("sb-replay-ok", manifestRef))
	require.NoError(t, err)
	require.Equal(t, firstResp.GetSandbox().GetIdentity().GetUid(), replayResp.GetSandbox().GetIdentity().GetUid())

	// Conflicting intent under the same request_id still returns AlreadyExists.
	conflictReq := createRequestWithImage("sb-replay-ok", manifestRef)
	conflictReq.WorkingDir = "/different"
	_, err = srv.CreateSandbox(ctx, conflictReq)
	require.Equal(t, codes.AlreadyExists, status.Code(err))

	// Brand-new consumer against the terminating snapshot is rejected.
	_, err = srv.CreateSandbox(ctx, createRequestWithImage("sb-brand-new", manifestRef))
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}

func createRequestWithImage(id, image string) *fastpathv2.CreateSandboxRequest {
	req := createRequest(id)
	req.Image = image
	return req
}

func TestShortTTLRetainedSnapshotWaiterAndHotMapInvalidation(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	digest := strings.Repeat("8", 64)
	manifestRef := "oci://registry.example.com/snapshots/demo@sha256:" + digest
	now := metav1.Now()

	t.Run("retained TTL-terminating Succeeded snapshot still returns completion on poll and ObserveSnapshot NotFound", func(t *testing.T) {
		ttlZero := int32(0)
		retainedTerminating := &apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "snap-ttl-0",
				Namespace:         "default",
				UID:               types.UID("uid-ttl-0"),
				DeletionTimestamp: &now,
				Finalizers:        []string{assignment.SnapshotCleanupFinalizer},
				Annotations:       map[string]string{assignment.AnnotationSnapshotRetainArtifact: assignment.SnapshotRetainArtifactTrue},
			},
			Spec: apiv1alpha2.SandboxSnapshotSpec{
				TTLSecondsAfterFinished: &ttlZero,
			},
			Status: apiv1alpha2.SandboxSnapshotStatus{
				Phase:          apiv1alpha2.SandboxSnapshotPhaseSucceeded,
				SnapshotID:     "snap-id-0",
				ManifestRef:    manifestRef,
				ArtifactDigest: digest,
			},
		}
		k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(retainedTerminating).Build()
		srv := &Server{K8sClient: k8sClient, RouteCache: k8sClient}

		resp, _, doneErr, stop := srv.checkDurableSnapshotStatus(t.Context(), retainedTerminating)
		require.True(t, stop)
		require.NoError(t, doneErr)
		require.Equal(t, manifestRef, resp.GetSnapshot().GetManifestRef())

		inFlightCopy := retainedTerminating.DeepCopy()
		inFlightCopy.DeletionTimestamp = nil
		inFlightCopy.Status.Phase = apiv1alpha2.SandboxSnapshotPhaseCreating
		obsResp, _, obsErr, obsStop := srv.handleObserveSnapshotError(
			t.Context(),
			inFlightCopy,
			&fastletapi.FastletError{Code: fastletapi.ErrorNotFound, Message: "snapshot task already acked"},
		)
		require.True(t, obsStop)
		require.NoError(t, obsErr)
		require.Equal(t, manifestRef, obsResp.GetSnapshot().GetManifestRef())
	})

	t.Run("TTL-expired snapshot evicts recentSnapshots hot map instead of imposing stale hard affinity", func(t *testing.T) {
		ttlShort := int32(1)
		publishing := &apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "snap-hot-ttl",
				Namespace: "default",
				UID:       types.UID("uid-hot-ttl"),
			},
			Spec: apiv1alpha2.SandboxSnapshotSpec{
				TTLSecondsAfterFinished: &ttlShort,
			},
			Status: apiv1alpha2.SandboxSnapshotStatus{
				Phase:           apiv1alpha2.SandboxSnapshotPhasePublishing,
				LocalConsumable: true,
				ManifestRef:     manifestRef,
				ArtifactDigest:  digest,
				Triggered:       &apiv1alpha2.SnapshotTrigger{FastletName: "fl-full", FastletPodUID: "pod-full"},
			},
		}
		emptyAfterTTL := fake.NewClientBuilder().WithScheme(scheme).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, reconciler.SnapshotManifestRefIndex, reconciler.SnapshotManifestRefIndexValues).
			Build()
		srv := &Server{K8sClient: emptyAfterTTL, RouteCache: emptyAfterTTL}
		srv.recordPublishingSnapshot(publishing)

		aff, src, active, err := srv.resolveSnapshotAffinity(t.Context(), "default", manifestRef, apiv1alpha2.RuntimeFirecracker)
		require.NoError(t, err)
		require.Equal(t, placement.AffinityNone, aff.Mode)
		require.Empty(t, src)
		require.Empty(t, active)
		_, _, stillHot := srv.lookupRecentPublishingSnapshot("default", manifestRef, nil, nil)
		require.False(t, stillHot, "TTL-expired CR must be evicted from recentSnapshots on first create lookup")
	})
}
