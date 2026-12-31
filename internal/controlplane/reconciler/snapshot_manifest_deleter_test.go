package reconciler

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/assignment"
	orchestration "fast-sandbox/internal/controlplane/orchestrator"
	"fast-sandbox/internal/ocitemplate"
	"fast-sandbox/internal/registryconfig"
)

func newSnapshotDeleterTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, apiv1alpha2.AddToScheme(scheme))
	return scheme
}

func testSandboxPool(namespace, poolName string) *apiv1alpha2.SandboxPool {
	return &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      poolName,
			UID:       types.UID("pool-uid-" + poolName),
		},
	}
}

func compiledRegistrySecretForTest(t *testing.T, namespace, poolName string) *corev1.Secret {
	t.Helper()
	compiled, err := registryconfig.NewCompiled([]registryconfig.Credential{{
		Host:          "registry.example.com",
		Username:      "reader",
		Password:      "read-pass",
		WriteUsername: "writer",
		WritePassword: "write-pass",
	}})
	require.NoError(t, err)
	payload, err := json.Marshal(compiled)
	require.NoError(t, err)
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      registrySecretName(poolName),
			Labels:    map[string]string{poolLabelKey: poolName, "fast-sandbox.io/registry-config": "compiled"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: apiv1alpha2.GroupVersion.String(),
				Kind:       "SandboxPool",
				Name:       poolName,
				UID:        types.UID("pool-uid-" + poolName),
			}},
		},
		Data: map[string][]byte{registryconfig.SecretKey: payload},
	}
}

func TestSnapshotManifestDeleterActiveConsumerProtection(t *testing.T) {
	scheme := newSnapshotDeleterTestScheme(t)
	digest := strings.Repeat("c", 64)
	manifestRef := "oci://registry.example.com/snapshots/demo@sha256:" + digest
	input := DeleteSnapshotManifestInput{
		Namespace:      "default",
		PoolRef:        "pool-a",
		ManifestRef:    manifestRef,
		SnapshotID:     "snap-parent",
		ArtifactDigest: digest,
	}

	t.Run("blocks while active or deleting Sandbox references manifestRef", func(t *testing.T) {
		now := metav1.Now()
		deletingSB := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "sb-deleting",
				Namespace:         "default",
				UID:               types.UID("sb-uid-1"),
				DeletionTimestamp: &now,
				Finalizers:        []string{assignment.CleanupFinalizer},
			},
			Spec: apiv1alpha2.SandboxSpec{Image: manifestRef, PoolRef: "pool-a"},
		}
		k8sClient := fake.NewClientBuilder().WithScheme(scheme).
			WithIndex(&apiv1alpha2.Sandbox{}, SandboxImageIndex, SandboxImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotSourceImageIndex, SnapshotSourceImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotManifestRefIndex, SnapshotManifestRefIndexValues).
			WithObjects(compiledRegistrySecretForTest(t, "default", "pool-a"), testSandboxPool("default", "pool-a"), deletingSB).
			Build()

		deleteCalls := 0
		deleter := &SnapshotManifestDeleter{
			Client: k8sClient,
			DeletePair: func(context.Context, string, string, ocitemplate.CredentialFunc, ...ocitemplate.RepositoryOption) error {
				deleteCalls++
				return nil
			},
		}
		err := deleter.DeleteManifest(t.Context(), input)
		require.ErrorIs(t, err, ErrSnapshotManifestInUse)
		require.Zero(t, deleteCalls)
	})

	t.Run("blocks while detached Publishing child snapshot depends on manifestRef after source Sandbox deletion", func(t *testing.T) {
		childSnap := &apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "snap-child",
				Namespace:   "default",
				Annotations: map[string]string{assignment.AnnotationSnapshotSourceImage: manifestRef},
			},
			Spec: apiv1alpha2.SandboxSnapshotSpec{
				SandboxRef: apiv1alpha2.SandboxRef{Name: "deleted-sb", Namespace: "default", UID: types.UID("gone")},
			},
			Status: apiv1alpha2.SandboxSnapshotStatus{
				Phase: apiv1alpha2.SandboxSnapshotPhasePublishing,
			},
		}
		k8sClient := fake.NewClientBuilder().WithScheme(scheme).
			WithIndex(&apiv1alpha2.Sandbox{}, SandboxImageIndex, SandboxImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotSourceImageIndex, SnapshotSourceImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotManifestRefIndex, SnapshotManifestRefIndexValues).
			WithObjects(compiledRegistrySecretForTest(t, "default", "pool-a"), testSandboxPool("default", "pool-a"), childSnap).
			Build()

		deleter := &SnapshotManifestDeleter{
			Client: k8sClient,
			DeletePair: func(context.Context, string, string, ocitemplate.CredentialFunc, ...ocitemplate.RepositoryOption) error {
				t.Fatal("DeletePair must not be called while detached child snapshot is Publishing")
				return nil
			},
		}
		err := deleter.DeleteManifest(t.Context(), input)
		require.ErrorIs(t, err, ErrSnapshotManifestInUse)
		var inUse *SnapshotManifestInUseError
		require.ErrorAs(t, err, &inUse)
		require.Equal(t, 1, inUse.ChildSnapshots)
	})

	t.Run("durable reader catches newly created Sandbox missing from stale cache", func(t *testing.T) {
		staleCache := fake.NewClientBuilder().WithScheme(scheme).
			WithIndex(&apiv1alpha2.Sandbox{}, SandboxImageIndex, SandboxImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotSourceImageIndex, SnapshotSourceImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotManifestRefIndex, SnapshotManifestRefIndexValues).
			WithObjects(compiledRegistrySecretForTest(t, "default", "pool-a"), testSandboxPool("default", "pool-a")).
			Build()
		liveSB := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sb-just-created", Namespace: "default"},
			Spec:       apiv1alpha2.SandboxSpec{Image: manifestRef, PoolRef: "pool-a"},
		}
		durable := fake.NewClientBuilder().WithScheme(scheme).
			WithObjects(compiledRegistrySecretForTest(t, "default", "pool-a"), testSandboxPool("default", "pool-a"), liveSB).
			Build()

		deleter := &SnapshotManifestDeleter{
			Client:        staleCache,
			DurableReader: durable,
			DeletePair: func(context.Context, string, string, ocitemplate.CredentialFunc, ...ocitemplate.RepositoryOption) error {
				t.Fatal("DeletePair must not run when durable reader sees a live Sandbox")
				return nil
			},
		}
		err := deleter.DeleteManifest(t.Context(), input)
		require.ErrorIs(t, err, ErrSnapshotManifestInUse)
	})

	t.Run("succeeds once child snapshot is terminal and uses write credentials even when Succeeded owner CR exists", func(t *testing.T) {
		ownerSnap := &apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: "snap-parent-cr", Namespace: "default"},
			Status: apiv1alpha2.SandboxSnapshotStatus{
				Phase:       apiv1alpha2.SandboxSnapshotPhaseSucceeded,
				ManifestRef: manifestRef,
			},
		}
		childDone := &apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "snap-child-done",
				Namespace:   "default",
				Annotations: map[string]string{assignment.AnnotationSnapshotSourceImage: manifestRef},
			},
			Status: apiv1alpha2.SandboxSnapshotStatus{
				Phase: apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			},
		}
		k8sClient := fake.NewClientBuilder().WithScheme(scheme).
			WithIndex(&apiv1alpha2.Sandbox{}, SandboxImageIndex, SandboxImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotSourceImageIndex, SnapshotSourceImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotManifestRefIndex, SnapshotManifestRefIndexValues).
			WithObjects(compiledRegistrySecretForTest(t, "default", "pool-a"), testSandboxPool("default", "pool-a"), ownerSnap, childDone).
			Build()

		var capturedUser, capturedPass, capturedRef, capturedID string
		deleter := &SnapshotManifestDeleter{
			Client:        k8sClient,
			DurableReader: k8sClient,
			DeletePair: func(ctx context.Context, reference, id string, credentials ocitemplate.CredentialFunc, _ ...ocitemplate.RepositoryOption) error {
				capturedRef = reference
				capturedID = id
				cred, err := credentials(ctx, "registry.example.com/snapshots/demo")
				require.NoError(t, err)
				capturedUser, capturedPass = cred.Username, cred.Password
				return nil
			},
		}
		require.NoError(t, deleter.DeleteManifest(t.Context(), input))
		require.Equal(t, manifestRef, capturedRef)
		require.Equal(t, "snap-parent", capturedID)
		require.Equal(t, "writer", capturedUser)
		require.Equal(t, "write-pass", capturedPass)
	})

	t.Run("rejects unmatched registry host or repository prefix (SSRF guard)", func(t *testing.T) {
		scopedCompiled, err := registryconfig.NewCompiled([]registryconfig.Credential{{
			Host:             "registry.example.com",
			RepositoryPrefix: "tenant-a/",
			WriteUsername:    "writer",
			WritePassword:    "write-pass",
		}})
		require.NoError(t, err)
		payload, err := json.Marshal(scopedCompiled)
		require.NoError(t, err)
		scopedSecret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: registrySecretName("pool-scoped")},
			Data:       map[string][]byte{registryconfig.SecretKey: payload},
		}
		k8sClient := fake.NewClientBuilder().WithScheme(scheme).
			WithIndex(&apiv1alpha2.Sandbox{}, SandboxImageIndex, SandboxImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotSourceImageIndex, SnapshotSourceImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotManifestRefIndex, SnapshotManifestRefIndexValues).
			WithObjects(testSandboxPool("default", "pool-scoped"), scopedSecret).
			Build()
		deleter := &SnapshotManifestDeleter{
			Client:        k8sClient,
			DurableReader: k8sClient,
			DeletePair: func(context.Context, string, string, ocitemplate.CredentialFunc, ...ocitemplate.RepositoryOption) error {
				t.Fatal("DeletePair must not be called for unmatched registry reference")
				return nil
			},
		}

		// Arbitrary internal host (SSRF target) is rejected fail-closed.
		err = deleter.DeleteManifest(t.Context(), DeleteSnapshotManifestInput{
			Namespace:   "default",
			PoolRef:     "pool-scoped",
			ManifestRef: "oci://169.254.169.254/latest/meta-data@sha256:" + digest,
			SnapshotID:  "snap-ssrf",
		})
		require.ErrorIs(t, err, ErrInvalidSnapshotManifestDelete)

		// Same host but another tenant's repositoryPrefix is rejected fail-closed.
		err = deleter.DeleteManifest(t.Context(), DeleteSnapshotManifestInput{
			Namespace:   "default",
			PoolRef:     "pool-scoped",
			ManifestRef: "oci://registry.example.com/tenant-b/snapshots@sha256:" + digest,
			SnapshotID:  "snap-cross-tenant",
		})
		require.ErrorIs(t, err, ErrInvalidSnapshotManifestDelete)
	})

	t.Run("legacy child snapshot without source-image annotation still blocks via spec.sandboxRef", func(t *testing.T) {
		sourceSB := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sb-legacy-src", Namespace: "default", UID: types.UID("legacy-uid")},
			Spec:       apiv1alpha2.SandboxSpec{Image: manifestRef, PoolRef: "pool-a"},
		}
		legacyChild := &apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: "snap-legacy-child", Namespace: "default"},
			Spec: apiv1alpha2.SandboxSnapshotSpec{
				SandboxRef: apiv1alpha2.SandboxRef{Name: "sb-legacy-src", Namespace: "default", UID: types.UID("legacy-uid")},
			},
			Status: apiv1alpha2.SandboxSnapshotStatus{Phase: apiv1alpha2.SandboxSnapshotPhasePublishing},
		}
		k8sClient := fake.NewClientBuilder().WithScheme(scheme).
			WithObjects(sourceSB, legacyChild).
			Build()
		deleter := &SnapshotManifestDeleter{DurableReader: k8sClient}
		err := deleter.checkDurableConsumers(t.Context(), k8sClient, "default", manifestRef, []string{manifestRef}, "")
		require.ErrorIs(t, err, ErrSnapshotManifestInUse)
		var inUse *SnapshotManifestInUseError
		require.ErrorAs(t, err, &inUse)
		require.Equal(t, 1, inUse.Sandboxes)
		require.Equal(t, 1, inUse.ChildSnapshots)
	})

	t.Run("explicit OCI host parser blocks docker.io shorthand SSRF and accepts short registry hosts", func(t *testing.T) {
		dockerAndShort, err := registryconfig.NewCompiled([]registryconfig.Credential{
			{Host: "docker.io", WriteUsername: "dh-user", WritePassword: "dh-pass"},
			{Host: "registry", RepositoryPrefix: "snapshots/", WriteUsername: "short-user", WritePassword: "short-pass", PlainHTTP: true},
		})
		require.NoError(t, err)
		payload, err := json.Marshal(dockerAndShort)
		require.NoError(t, err)
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: registrySecretName("pool-explicit")},
			Data:       map[string][]byte{registryconfig.SecretKey: payload},
		}
		k8sClient := fake.NewClientBuilder().WithScheme(scheme).
			WithIndex(&apiv1alpha2.Sandbox{}, SandboxImageIndex, SandboxImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotSourceImageIndex, SnapshotSourceImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotManifestRefIndex, SnapshotManifestRefIndexValues).
			WithObjects(testSandboxPool("default", "pool-explicit"), secret).
			Build()

		deleteCalls := 0
		deleter := &SnapshotManifestDeleter{
			Client:        k8sClient,
			DurableReader: k8sClient,
			DeletePair: func(context.Context, string, string, ocitemplate.CredentialFunc, ...ocitemplate.RepositoryOption) error {
				deleteCalls++
				return nil
			},
		}

		// oci://internal-svc/repo@... must NOT match docker.io as a shorthand namespace.
		err = deleter.DeleteManifest(t.Context(), DeleteSnapshotManifestInput{
			Namespace:   "default",
			PoolRef:     "pool-explicit",
			ManifestRef: "oci://internal-svc/repo@sha256:" + digest,
			SnapshotID:  "snap-internal",
		})
		require.ErrorIs(t, err, ErrInvalidSnapshotManifestDelete)
		require.Zero(t, deleteCalls)

		// Explicit short-host rule Host="registry" must match oci://registry/snapshots/demo@...
		require.NoError(t, deleter.DeleteManifest(t.Context(), DeleteSnapshotManifestInput{
			Namespace:   "default",
			PoolRef:     "pool-explicit",
			ManifestRef: "oci://registry/snapshots/demo@sha256:" + digest,
			SnapshotID:  "snap-short",
		}))
		require.Equal(t, 1, deleteCalls)
	})

	t.Run("protects active pause checkpoint manifestRef and mixed-case OCI host consumers", func(t *testing.T) {
		pausedSB := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sb-paused", Namespace: "default"},
			Spec:       apiv1alpha2.SandboxSpec{Image: "oci://registry.example.com/templates/base@sha256:" + strings.Repeat("0", 64), PoolRef: "pool-a"},
			Status: apiv1alpha2.SandboxStatus{
				Runtime: apiv1alpha2.RuntimeStatus{
					State: apiv1alpha2.RuntimePaused,
					Checkpoint: &apiv1alpha2.CheckpointStatus{
						CheckpointID:   "ckpt-1",
						ManifestRef:    manifestRef,
						ArtifactDigest: digest,
					},
				},
			},
		}
		upperHostRef := "oci://REGISTRY.EXAMPLE.COM/snapshots/demo@sha256:" + digest
		upperSB := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sb-upper", Namespace: "default"},
			Spec:       apiv1alpha2.SandboxSpec{Image: upperHostRef, PoolRef: "pool-a"},
		}
		for _, tc := range []struct {
			name string
			sb   *apiv1alpha2.Sandbox
		}{
			{name: "active pause checkpoint", sb: pausedSB},
			{name: "uppercase registry host", sb: upperSB},
		} {
			t.Run(tc.name, func(t *testing.T) {
				k8sClient := fake.NewClientBuilder().WithScheme(scheme).
					WithIndex(&apiv1alpha2.Sandbox{}, SandboxImageIndex, SandboxImageIndexValues).
					WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotSourceImageIndex, SnapshotSourceImageIndexValues).
					WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotManifestRefIndex, SnapshotManifestRefIndexValues).
					WithObjects(compiledRegistrySecretForTest(t, "default", "pool-a"), testSandboxPool("default", "pool-a"), tc.sb).
					Build()
				deleter := &SnapshotManifestDeleter{
					Client:        k8sClient,
					DurableReader: k8sClient,
					DeletePair: func(context.Context, string, string, ocitemplate.CredentialFunc, ...ocitemplate.RepositoryOption) error {
						t.Fatal("DeletePair must not run while consumer exists")
						return nil
					},
				}
				err := deleter.DeleteManifest(t.Context(), input)
				require.ErrorIs(t, err, ErrSnapshotManifestInUse)
			})
		}
	})

	t.Run("verifies SandboxPool existence before reading Secret and enforces Secret ownership", func(t *testing.T) {
		secretReads := 0
		orphanSecret := compiledRegistrySecretForTest(t, "default", "no-such-pool")
		noPoolClient := fake.NewClientBuilder().WithScheme(scheme).
			WithObjects(orphanSecret).
			WithInterceptorFuncs(interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*corev1.Secret); ok {
						secretReads++
					}
					return c.Get(ctx, key, obj, opts...)
				},
			}).Build()
		deleter := &SnapshotManifestDeleter{
			Client:        noPoolClient,
			DurableReader: noPoolClient,
			DeletePair: func(context.Context, string, string, ocitemplate.CredentialFunc, ...ocitemplate.RepositoryOption) error {
				t.Fatal("DeletePair must not run when SandboxPool does not exist")
				return nil
			},
		}
		err := deleter.DeleteManifest(t.Context(), DeleteSnapshotManifestInput{
			Namespace:   "default",
			PoolRef:     "no-such-pool",
			ManifestRef: manifestRef,
			SnapshotID:  "snap-no-pool",
		})
		require.True(t, apierrors.IsNotFound(err))
		require.Zero(t, secretReads, "Secret must never be read when target SandboxPool does not exist")

		foreignSecret := compiledRegistrySecretForTest(t, "default", "pool-a")
		foreignSecret.OwnerReferences = []metav1.OwnerReference{{
			APIVersion: "apps/v1",
			Kind:       "Deployment",
			Name:       "unrelated-app",
			UID:        types.UID("deploy-uid"),
		}}
		foreignClient := fake.NewClientBuilder().WithScheme(scheme).
			WithObjects(testSandboxPool("default", "pool-a"), foreignSecret).
			Build()
		foreignDeleter := &SnapshotManifestDeleter{
			Client:        foreignClient,
			DurableReader: foreignClient,
			DeletePair: func(context.Context, string, string, ocitemplate.CredentialFunc, ...ocitemplate.RepositoryOption) error {
				t.Fatal("DeletePair must not run for Secret not owned by SandboxPool")
				return nil
			},
		}
		err = foreignDeleter.DeleteManifest(t.Context(), input)
		require.ErrorIs(t, err, ErrInvalidSnapshotManifestDelete)
	})

	t.Run("confirms cached consumer hits against DurableReader to eliminate stale-cache false positives", func(t *testing.T) {
		staleDeletedSB := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sb-just-deleted", Namespace: "default"},
			Spec:       apiv1alpha2.SandboxSpec{Image: manifestRef, PoolRef: "pool-a"},
		}
		staleCache := fake.NewClientBuilder().WithScheme(scheme).
			WithIndex(&apiv1alpha2.Sandbox{}, SandboxImageIndex, SandboxImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotSourceImageIndex, SnapshotSourceImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotManifestRefIndex, SnapshotManifestRefIndexValues).
			WithObjects(testSandboxPool("default", "pool-a"), compiledRegistrySecretForTest(t, "default", "pool-a"), staleDeletedSB).
			Build()
		durable := fake.NewClientBuilder().WithScheme(scheme).
			WithObjects(testSandboxPool("default", "pool-a"), compiledRegistrySecretForTest(t, "default", "pool-a")).
			Build()

		deleteCalls := 0
		deleter := &SnapshotManifestDeleter{
			Client:        staleCache,
			DurableReader: durable,
			DeletePair: func(context.Context, string, string, ocitemplate.CredentialFunc, ...ocitemplate.RepositoryOption) error {
				deleteCalls++
				return nil
			},
		}
		require.NoError(t, deleter.DeleteManifest(t.Context(), input))
		require.Equal(t, 1, deleteCalls)
	})

	t.Run("protects tag-based OCI consumers and rejects malformed snapshot_id upfront", func(t *testing.T) {
		_, err := ValidateDeleteSnapshotManifestInput(DeleteSnapshotManifestInput{
			Namespace:   "default",
			PoolRef:     "pool-a",
			ManifestRef: manifestRef,
			SnapshotID:  "bad/id",
		})
		require.ErrorIs(t, err, ErrInvalidSnapshotManifestDelete)

		taggedSB := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sb-tagged", Namespace: "default"},
			Spec:       apiv1alpha2.SandboxSpec{Image: "oci://registry.example.com/snapshots/demo:snap-parent", PoolRef: "pool-a"},
		}
		k8sClient := fake.NewClientBuilder().WithScheme(scheme).
			WithIndex(&apiv1alpha2.Sandbox{}, SandboxImageIndex, SandboxImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotSourceImageIndex, SnapshotSourceImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotManifestRefIndex, SnapshotManifestRefIndexValues).
			WithObjects(testSandboxPool("default", "pool-a"), compiledRegistrySecretForTest(t, "default", "pool-a"), taggedSB).
			Build()
		deleter := &SnapshotManifestDeleter{
			Client:        k8sClient,
			DurableReader: k8sClient,
			DeletePair: func(context.Context, string, string, ocitemplate.CredentialFunc, ...ocitemplate.RepositoryOption) error {
				t.Fatal("DeletePair must not run while tag-based consumer exists")
				return nil
			},
		}
		require.ErrorIs(t, deleter.DeleteManifest(t.Context(), input), ErrSnapshotManifestInUse)
	})

	t.Run("canonicalizes tagged-digest inputs and fails closed on detached legacy snapshots", func(t *testing.T) {
		activeSB := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sb-digest", Namespace: "default"},
			Spec:       apiv1alpha2.SandboxSpec{Image: manifestRef, PoolRef: "pool-a"},
		}
		taggedDigestClient := fake.NewClientBuilder().WithScheme(scheme).
			WithIndex(&apiv1alpha2.Sandbox{}, SandboxImageIndex, SandboxImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotSourceImageIndex, SnapshotSourceImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotManifestRefIndex, SnapshotManifestRefIndexValues).
			WithObjects(testSandboxPool("default", "pool-a"), compiledRegistrySecretForTest(t, "default", "pool-a"), activeSB).
			Build()
		taggedDigestDeleter := &SnapshotManifestDeleter{
			Client:        taggedDigestClient,
			DurableReader: taggedDigestClient,
			DeletePair: func(context.Context, string, string, ocitemplate.CredentialFunc, ...ocitemplate.RepositoryOption) error {
				t.Fatal("DeletePair must not bypass digest consumers via tagged-digest manifest_ref")
				return nil
			},
		}
		err := taggedDigestDeleter.DeleteManifest(t.Context(), DeleteSnapshotManifestInput{
			Namespace:   "default",
			PoolRef:     "pool-a",
			ManifestRef: "oci://registry.example.com/snapshots/demo:unused@sha256:" + digest,
			SnapshotID:  "snap-parent",
		})
		require.ErrorIs(t, err, ErrSnapshotManifestInUse)

		// Unresolved detached legacy snapshot (no source-image annotation, source Sandbox deleted) fails closed.
		detachedLegacyChild := &apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: "snap-legacy-detached", Namespace: "default"},
			Spec: apiv1alpha2.SandboxSnapshotSpec{
				SandboxRef: apiv1alpha2.SandboxRef{Name: "sb-deleted-before-upgrade", Namespace: "default", UID: types.UID("gone-uid")},
			},
			Status: apiv1alpha2.SandboxSnapshotStatus{Phase: apiv1alpha2.SandboxSnapshotPhasePublishing},
		}
		detachedClient := fake.NewClientBuilder().WithScheme(scheme).
			WithIndex(&apiv1alpha2.Sandbox{}, SandboxImageIndex, SandboxImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotSourceImageIndex, SnapshotSourceImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotManifestRefIndex, SnapshotManifestRefIndexValues).
			WithObjects(testSandboxPool("default", "pool-a"), compiledRegistrySecretForTest(t, "default", "pool-a"), detachedLegacyChild).
			Build()
		detachedDeleter := &SnapshotManifestDeleter{
			Client:        detachedClient,
			DurableReader: detachedClient,
			DeletePair: func(context.Context, string, string, ocitemplate.CredentialFunc, ...ocitemplate.RepositoryOption) error {
				t.Fatal("DeletePair must hold while detached legacy snapshot is in flight")
				return nil
			},
		}
		require.ErrorIs(t, detachedDeleter.DeleteManifest(t.Context(), input), ErrSnapshotManifestInUse)

		// Live source Sandbox on an unrelated image does not trigger false positives for legacy snapshots.
		unrelatedSB := &apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sb-unrelated", Namespace: "default", UID: types.UID("unrelated-uid")},
			Spec:       apiv1alpha2.SandboxSpec{Image: "oci://registry.example.com/snapshots/other@sha256:" + strings.Repeat("9", 64), PoolRef: "pool-a"},
		}
		unrelatedLegacyChild := &apiv1alpha2.SandboxSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: "snap-legacy-unrelated", Namespace: "default"},
			Spec: apiv1alpha2.SandboxSnapshotSpec{
				SandboxRef: apiv1alpha2.SandboxRef{Name: "sb-unrelated", Namespace: "default", UID: types.UID("unrelated-uid")},
			},
			Status: apiv1alpha2.SandboxSnapshotStatus{Phase: apiv1alpha2.SandboxSnapshotPhasePublishing},
		}
		unrelatedClient := fake.NewClientBuilder().WithScheme(scheme).
			WithIndex(&apiv1alpha2.Sandbox{}, SandboxImageIndex, SandboxImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotSourceImageIndex, SnapshotSourceImageIndexValues).
			WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotManifestRefIndex, SnapshotManifestRefIndexValues).
			WithObjects(testSandboxPool("default", "pool-a"), compiledRegistrySecretForTest(t, "default", "pool-a"), unrelatedSB, unrelatedLegacyChild).
			Build()
		deleteCalls := 0
		unrelatedDeleter := &SnapshotManifestDeleter{
			Client:        unrelatedClient,
			DurableReader: unrelatedClient,
			DeletePair: func(context.Context, string, string, ocitemplate.CredentialFunc, ...ocitemplate.RepositoryOption) error {
				deleteCalls++
				return nil
			},
		}
		require.NoError(t, unrelatedDeleter.DeleteManifest(t.Context(), input))
		require.Equal(t, 1, deleteCalls)
	})
}

func TestSandboxSnapshotReconcilerTerminalTTLDefaultRetainsManifest(t *testing.T) {
	scheme := newSnapshotDeleterTestScheme(t)
	digest := strings.Repeat("d", 64)
	manifestRef := "oci://registry.example.com/snapshots/demo@sha256:" + digest
	completedAt := metav1.NewTime(time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC))
	ttlSec := int32(600)
	snap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "snap-ttl-retain",
			Namespace:   "default",
			UID:         types.UID("snap-ttl-uid"),
			Finalizers:  []string{SandboxSnapshotFinalizerName},
			Annotations: map[string]string{assignment.AnnotationSnapshotPoolRef: "pool-a"},
		},
		Spec: apiv1alpha2.SandboxSnapshotSpec{
			TTLSecondsAfterFinished: &ttlSec,
		},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:          apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			SnapshotID:     "snap-id-ttl",
			ManifestRef:    manifestRef,
			ArtifactDigest: digest,
			CompletedAt:    &completedAt,
		},
	}
	// Active Sandbox referencing manifestRef: TTL CR cleanup with default
	// DeleteManifestOnTTL=false must STILL delete the CR immediately without
	// calling DeletePair.
	activeSB := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-active", Namespace: "default"},
		Spec:       apiv1alpha2.SandboxSpec{Image: manifestRef, PoolRef: "pool-a"},
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&apiv1alpha2.SandboxSnapshot{}).
		WithIndex(&apiv1alpha2.Sandbox{}, SandboxImageIndex, SandboxImageIndexValues).
		WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotSourceImageIndex, SnapshotSourceImageIndexValues).
		WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotManifestRefIndex, SnapshotManifestRefIndexValues).
		WithObjects(compiledRegistrySecretForTest(t, "default", "pool-a"), testSandboxPool("default", "pool-a"), snap, activeSB).
		Build()

	deleteCalls := 0
	now := completedAt.Add(5 * time.Minute)
	reconciler := &SandboxSnapshotReconciler{
		Client:        k8sClient,
		DurableReader: k8sClient,
		ManifestDeleter: &SnapshotManifestDeleter{
			Client:        k8sClient,
			DurableReader: k8sClient,
			DeletePair: func(context.Context, string, string, ocitemplate.CredentialFunc, ...ocitemplate.RepositoryOption) error {
				deleteCalls++
				return nil
			},
		},
		Orchestrator: &orchestration.Orchestrator{},
		Now:          func() time.Time { return now },
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: snap.Name}}
	// Before TTL expiry: requeues for the remaining 5m and leaves CR intact.
	res, err := reconciler.Reconcile(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, 5*time.Minute, res.RequeueAfter)

	// After TTL expiry: annotates retain-artifact=true and marks CR deleting.
	now = completedAt.Add(11 * time.Minute)
	_, err = reconciler.Reconcile(t.Context(), req)
	require.NoError(t, err)

	var afterTTL apiv1alpha2.SandboxSnapshot
	require.NoError(t, k8sClient.Get(t.Context(), req.NamespacedName, &afterTTL))
	require.False(t, afterTTL.DeletionTimestamp.IsZero())
	require.Equal(t, "true", afterTTL.Annotations[assignment.AnnotationSnapshotRetainArtifact])

	// Reconciling deletion removes the finalizer and CR without calling DeletePair.
	_, err = reconciler.Reconcile(t.Context(), req)
	require.NoError(t, err)
	require.Zero(t, deleteCalls)
	err = k8sClient.Get(t.Context(), req.NamespacedName, &afterTTL)
	require.True(t, apierrors.IsNotFound(err))
}

func TestSandboxSnapshotReconcilerDeletionHoldsUntilConsumersClear(t *testing.T) {
	scheme := newSnapshotDeleterTestScheme(t)
	digest := strings.Repeat("e", 64)
	manifestRef := "oci://registry.example.com/snapshots/demo@sha256:" + digest
	now := metav1.Now()
	snap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "snap-held",
			Namespace:         "default",
			UID:               types.UID("snap-held-uid"),
			DeletionTimestamp: &now,
			Finalizers:        []string{SandboxSnapshotFinalizerName},
			Annotations:       map[string]string{assignment.AnnotationSnapshotPoolRef: "pool-a"},
		},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:          apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			SnapshotID:     "snap-id-held",
			ManifestRef:    manifestRef,
			ArtifactDigest: digest,
		},
	}
	activeSB := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-consumer", Namespace: "default"},
		Spec:       apiv1alpha2.SandboxSpec{Image: manifestRef, PoolRef: "pool-a"},
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&apiv1alpha2.SandboxSnapshot{}).
		WithIndex(&apiv1alpha2.Sandbox{}, SandboxImageIndex, SandboxImageIndexValues).
		WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotSourceImageIndex, SnapshotSourceImageIndexValues).
		WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotManifestRefIndex, SnapshotManifestRefIndexValues).
		WithObjects(compiledRegistrySecretForTest(t, "default", "pool-a"), testSandboxPool("default", "pool-a"), snap, activeSB).
		Build()

	deleteCalls := 0
	reconciler := &SandboxSnapshotReconciler{
		Client:        k8sClient,
		DurableReader: k8sClient,
		ManifestDeleter: &SnapshotManifestDeleter{
			Client:        k8sClient,
			DurableReader: k8sClient,
			DeletePair: func(context.Context, string, string, ocitemplate.CredentialFunc, ...ocitemplate.RepositoryOption) error {
				deleteCalls++
				return nil
			},
		},
		Orchestrator: &orchestration.Orchestrator{},
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: snap.Name}}

	// While activeSB exists: DeletePair is held and finalizer remains.
	res, err := reconciler.Reconcile(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, SnapshotDeletionBlockedRequeueInterval, res.RequeueAfter)
	require.Zero(t, deleteCalls)
	var held apiv1alpha2.SandboxSnapshot
	require.NoError(t, k8sClient.Get(t.Context(), req.NamespacedName, &held))
	require.Contains(t, held.Finalizers, SandboxSnapshotFinalizerName)

	// Watch mapping enqueues the terminating snapshot when activeSB disappears.
	enqueued := reconciler.mapSandboxToDeletingSnapshots(t.Context(), activeSB)
	require.Equal(t, []ctrl.Request{req}, enqueued)

	// Once activeSB is deleted: DeletePair executes and finalizer/CR are removed.
	require.NoError(t, k8sClient.Delete(t.Context(), activeSB))
	_, err = reconciler.Reconcile(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, 1, deleteCalls)
	err = k8sClient.Get(t.Context(), req.NamespacedName, &held)
	require.True(t, apierrors.IsNotFound(err))
}

func TestSandboxSnapshotReconcilerTTLWithDeleteManifestEnabled(t *testing.T) {
	scheme := newSnapshotDeleterTestScheme(t)
	digest := strings.Repeat("f", 64)
	manifestRef := "oci://registry.example.com/snapshots/demo@sha256:" + digest
	completedAt := metav1.NewTime(time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC))
	ttlSec := int32(60)
	delOnTTL := true
	snap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "snap-ttl-del",
			Namespace:   "default",
			UID:         types.UID("snap-ttl-del-uid"),
			Finalizers:  []string{SandboxSnapshotFinalizerName},
			Annotations: map[string]string{assignment.AnnotationSnapshotPoolRef: "pool-a"},
		},
		Spec: apiv1alpha2.SandboxSnapshotSpec{
			TTLSecondsAfterFinished: &ttlSec,
			DeleteManifestOnTTL:     &delOnTTL,
		},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:          apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			SnapshotID:     "snap-id-ttl-del",
			ManifestRef:    manifestRef,
			ArtifactDigest: digest,
			CompletedAt:    &completedAt,
		},
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&apiv1alpha2.SandboxSnapshot{}).
		WithIndex(&apiv1alpha2.Sandbox{}, SandboxImageIndex, SandboxImageIndexValues).
		WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotSourceImageIndex, SnapshotSourceImageIndexValues).
		WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotManifestRefIndex, SnapshotManifestRefIndexValues).
		WithObjects(compiledRegistrySecretForTest(t, "default", "pool-a"), testSandboxPool("default", "pool-a"), snap).
		Build()

	deleteCalls := 0
	reconciler := &SandboxSnapshotReconciler{
		Client:        k8sClient,
		DurableReader: k8sClient,
		ManifestDeleter: &SnapshotManifestDeleter{
			Client:        k8sClient,
			DurableReader: k8sClient,
			DeletePair: func(context.Context, string, string, ocitemplate.CredentialFunc, ...ocitemplate.RepositoryOption) error {
				deleteCalls++
				return nil
			},
		},
		Orchestrator: &orchestration.Orchestrator{},
		Now:          func() time.Time { return completedAt.Add(2 * time.Minute) },
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: snap.Name}}

	_, err := reconciler.Reconcile(t.Context(), req)
	require.NoError(t, err)
	var deleting apiv1alpha2.SandboxSnapshot
	require.NoError(t, k8sClient.Get(t.Context(), req.NamespacedName, &deleting))
	require.False(t, deleting.DeletionTimestamp.IsZero())
	require.Empty(t, deleting.Annotations[assignment.AnnotationSnapshotRetainArtifact])

	_, err = reconciler.Reconcile(t.Context(), req)
	require.NoError(t, err)
	require.Equal(t, 1, deleteCalls)
	require.True(t, apierrors.IsNotFound(k8sClient.Get(t.Context(), req.NamespacedName, &deleting)))
}

func TestMapChildSnapshotToDeletingParents(t *testing.T) {
	scheme := newSnapshotDeleterTestScheme(t)
	parentRef := "oci://registry.example.com/snapshots/demo@sha256:" + strings.Repeat("1", 64)
	now := metav1.Now()
	parentSnap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "snap-parent",
			Namespace:         "default",
			DeletionTimestamp: &now,
			Finalizers:        []string{SandboxSnapshotFinalizerName},
		},
		Status: apiv1alpha2.SandboxSnapshotStatus{
			Phase:       apiv1alpha2.SandboxSnapshotPhaseSucceeded,
			ManifestRef: parentRef,
		},
	}
	childSnap := &apiv1alpha2.SandboxSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "snap-child",
			Namespace:   "default",
			Annotations: map[string]string{assignment.AnnotationSnapshotSourceImage: parentRef},
		},
		Status: apiv1alpha2.SandboxSnapshotStatus{Phase: apiv1alpha2.SandboxSnapshotPhaseSucceeded},
	}
	k8sClient := fake.NewClientBuilder().WithScheme(scheme).
		WithIndex(&apiv1alpha2.SandboxSnapshot{}, SnapshotManifestRefIndex, SnapshotManifestRefIndexValues).
		WithObjects(parentSnap, childSnap).
		Build()

	r := &SandboxSnapshotReconciler{Client: k8sClient}
	got := r.mapChildSnapshotToDeletingParents(t.Context(), childSnap)
	require.Equal(t, []ctrl.Request{{NamespacedName: types.NamespacedName{Namespace: "default", Name: "snap-parent"}}}, got)
}

var _ client.Object = &apiv1alpha2.SandboxSnapshot{}
