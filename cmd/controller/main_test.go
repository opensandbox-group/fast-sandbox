package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/fastletauth"
)

func TestSandboxInformerCache(t *testing.T) {
	const namespace = "tenant-a"
	gv := apiv1alpha2.GroupVersion
	apiPath := "/apis/" + gv.String()
	namespacedPath := apiPath + "/namespaces/" + namespace
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{gv})
	mapper.AddSpecific(gv.WithKind("Sandbox"), gv.WithResource("sandboxes"), gv.WithResource("sandbox"), meta.RESTScopeNamespace)
	mapper.AddSpecific(gv.WithKind("SandboxList"), gv.WithResource("sandboxes"), gv.WithResource("sandbox"), meta.RESTScopeNamespace)
	mapper.AddSpecific(gv.WithKind("SandboxPool"), gv.WithResource("sandboxpools"), gv.WithResource("sandboxpool"), meta.RESTScopeNamespace)

	for _, tc := range []struct {
		name       string
		namespaces string
		path       string
	}{
		{name: "cluster-wide", path: apiPath},
		{name: "namespaced", namespaces: namespace, path: namespacedPath},
	} {
		t.Run(tc.name, func(t *testing.T) {
			initial := sandboxCacheFixture(namespace)
			bare := initial.DeepCopy()
			bare.Name, bare.UID, bare.ManagedFields = "without-managed-fields", "uid-bare", nil
			if tc.namespaces == "" {
				bare.Namespace = "tenant-b"
			}
			updated := initial.DeepCopy()
			updated.ResourceVersion = "11"
			updated.Generation++
			updated.Spec.State = apiv1alpha2.SandboxStateRunning
			relisted := updated.DeepCopy()
			relisted.ResourceVersion = "12"
			relisted.Status.ObservedGeneration = updated.Generation
			pool := apiv1alpha2.SandboxPool{ObjectMeta: metav1.ObjectMeta{
				Name: "pool", Namespace: namespace, ResourceVersion: "10", ManagedFields: initial.ManagedFields,
			}}

			var listed atomic.Pointer[apiv1alpha2.Sandbox]
			listed.Store(initial)
			events := make(chan metav1.WatchEvent, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("sendInitialEvents") == "true" {
					// Exercise the ordinary LIST path used when WatchList is unavailable.
					http.Error(w, "WatchList unavailable", http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				encoder := json.NewEncoder(w)
				isWatch := r.URL.Query().Get("watch") == "true"
				switch r.URL.Path {
				case namespacedPath + "/sandboxes/" + initial.Name:
					_ = encoder.Encode(initial)
				case tc.path + "/sandboxes":
					if isWatch {
						serveSandboxCacheWatch(w, r, events)
						return
					}
					current := listed.Load()
					_ = encoder.Encode(apiv1alpha2.SandboxList{
						TypeMeta: metav1.TypeMeta{APIVersion: gv.String(), Kind: "SandboxList"},
						ListMeta: metav1.ListMeta{ResourceVersion: current.ResourceVersion},
						Items:    []apiv1alpha2.Sandbox{*current, *bare},
					})
				case tc.path + "/sandboxpools":
					if isWatch {
						serveSandboxCacheWatch(w, r, nil)
						return
					}
					_ = encoder.Encode(apiv1alpha2.SandboxPoolList{
						TypeMeta: metav1.TypeMeta{APIVersion: gv.String(), Kind: "SandboxPoolList"},
						ListMeta: metav1.ListMeta{ResourceVersion: pool.ResourceVersion},
						Items:    []apiv1alpha2.SandboxPool{pool},
					})
				default:
					t.Errorf("unexpected cache request %s %s", r.Method, r.URL)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			config := &rest.Config{Host: server.URL}
			opts := controllerCacheOptions(parseCacheNamespaces(tc.namespaces))
			opts.Scheme, opts.Mapper = scheme, mapper
			c, err := cache.New(config, opts)
			require.NoError(t, err)
			_, err = c.GetInformer(ctx, &apiv1alpha2.Sandbox{})
			require.NoError(t, err)
			_, err = c.GetInformer(ctx, &apiv1alpha2.SandboxPool{})
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() { done <- c.Start(ctx) }()
			defer func() {
				cancel()
				require.NoError(t, <-done)
			}()

			require.True(t, c.WaitForCacheSync(ctx), "initial cache sync")
			assertSandboxCacheContents(t, ctx, c, initial, bare)
			var cachedPool apiv1alpha2.SandboxPool
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(&pool), &cachedPool))
			require.Equal(t, pool.ManagedFields, cachedPool.ManagedFields)
			direct, err := client.New(config, client.Options{Scheme: scheme, Mapper: mapper})
			require.NoError(t, err)
			var live apiv1alpha2.Sandbox
			require.NoError(t, direct.Get(ctx, client.ObjectKeyFromObject(initial), &live))
			require.Equal(t, initial.ManagedFields, live.ManagedFields)

			events <- metav1.WatchEvent{Type: string(watch.Modified), Object: runtime.RawExtension{Object: updated}}
			assertSandboxCacheContents(t, ctx, c, updated, bare)

			listed.Store(relisted)
			events <- metav1.WatchEvent{Type: string(watch.Error), Object: runtime.RawExtension{Object: &metav1.Status{
				TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"},
				Status:   metav1.StatusFailure,
				Reason:   metav1.StatusReasonExpired,
				Code:     http.StatusGone,
			}}}
			assertSandboxCacheContents(t, ctx, c, relisted, bare)
		})
	}
}

func sandboxCacheFixture(namespace string) *apiv1alpha2.Sandbox {
	deleted := metav1.NewTime(time.Unix(1_700_000_000, 0))
	return &apiv1alpha2.Sandbox{
		TypeMeta: metav1.TypeMeta{APIVersion: apiv1alpha2.GroupVersion.String(), Kind: "Sandbox"},
		ObjectMeta: metav1.ObjectMeta{
			Name: "paused", Namespace: namespace, UID: "uid-paused", Generation: 3, ResourceVersion: "10",
			DeletionTimestamp: &deleted,
			Finalizers:        []string{"sandbox.fast.io/finalizer"},
			Annotations:       map[string]string{"sandbox.fast.io/owner": "test"},
			ManagedFields: []metav1.ManagedFieldsEntry{{
				Manager: "controller", Operation: metav1.ManagedFieldsOperationUpdate,
				APIVersion: apiv1alpha2.GroupVersion.String(), FieldsType: "FieldsV1",
				FieldsV1: &metav1.FieldsV1{Raw: []byte(`{"f:spec":{"f:state":{}}}`)},
			}},
		},
		Spec: apiv1alpha2.SandboxSpec{PoolRef: "pool", Image: "example.invalid/image:1", State: apiv1alpha2.SandboxStatePaused},
		Status: apiv1alpha2.SandboxStatus{ObservedGeneration: 3, Runtime: apiv1alpha2.RuntimeStatus{
			State: apiv1alpha2.RuntimePaused,
			Checkpoint: &apiv1alpha2.CheckpointStatus{
				CheckpointID: "checkpoint", ManifestRef: "s3://example/checkpoint", PublishState: apiv1alpha2.CheckpointPublishStatePublished,
			},
		}},
	}
}

func serveSandboxCacheWatch(w http.ResponseWriter, r *http.Request, events <-chan metav1.WatchEvent) {
	controller := http.NewResponseController(w)
	if err := controller.Flush(); err != nil {
		return
	}
	encoder := json.NewEncoder(w)
	for {
		select {
		case <-r.Context().Done():
			return
		case event := <-events:
			if encoder.Encode(event) != nil || controller.Flush() != nil {
				return
			}
		}
	}
}

func assertSandboxCacheContents(t *testing.T, ctx context.Context, c cache.Cache, changed, bare *apiv1alpha2.Sandbox) {
	t.Helper()
	var got apiv1alpha2.Sandbox
	key := client.ObjectKeyFromObject(changed)
	require.Eventually(t, func() bool {
		return c.Get(ctx, key, &got) == nil && got.ResourceVersion == changed.ResourceVersion
	}, 10*time.Second, 10*time.Millisecond, "cache did not observe resourceVersion %s", changed.ResourceVersion)
	want := changed.DeepCopy()
	want.ManagedFields = nil
	require.Nil(t, got.ManagedFields, "cached Sandbox still contains managedFields at resourceVersion %s", got.ResourceVersion)
	require.Equal(t, *want, got)
	var list apiv1alpha2.SandboxList
	require.NoError(t, c.List(ctx, &list))
	require.ElementsMatch(t, []apiv1alpha2.Sandbox{*want, *bare}, list.Items)
}

// TestValidateFastletAuthSubjects pins the startup contract: configurations
// that would deterministically reject every later Fastlet call must surface
// at boot, not as Forbidden on every control operation at runtime.
func TestValidateFastletAuthSubjects(t *testing.T) {
	identity := fastletauth.PodServiceAccountIdentity{Namespace: "fast-sandbox-system", ServiceAccount: "fast-sandbox-fastpath"}

	// The platform default contains the platform identities.
	require.NoError(t, validateFastletAuthSubjects(fastletauth.DefaultAllowedSubjects, identity))

	// The effective default derives from the control plane's own namespace,
	// so a same-convention deployment outside fast-sandbox-system is valid.
	customSubjects := fastletauth.PlatformSubjectsForNamespace("auth-ns")
	require.NoError(t, validateFastletAuthSubjects(customSubjects,
		fastletauth.PodServiceAccountIdentity{Namespace: "auth-ns", ServiceAccount: "fast-sandbox-controller"}))

	// An allow list that excludes this process's own minting identity.
	err := validateFastletAuthSubjects([]string{"system:serviceaccount:fast-sandbox-system:fast-sandbox-controller"}, identity)
	require.ErrorContains(t, err, "every Fastlet call would fail with Forbidden")

	// A subject no ServiceAccount token can ever present (missing the
	// system:serviceaccount: prefix).
	err = validateFastletAuthSubjects([]string{"fast-sandbox-fastpath"}, identity)
	require.ErrorContains(t, err, "no ServiceAccount token can present it")

	// A subject with a malformed namespace:name shape.
	err = validateFastletAuthSubjects([]string{"system:serviceaccount:only-a-namespace"}, identity)
	require.ErrorContains(t, err, "not a parseable service account identity")

	// A derived default still fails when the deployment's own ServiceAccount
	// does not follow the platform naming convention.
	err = validateFastletAuthSubjects(customSubjects,
		fastletauth.PodServiceAccountIdentity{Namespace: "auth-ns", ServiceAccount: "controller"})
	require.ErrorContains(t, err, "system:serviceaccount:auth-ns:controller")
}

func TestParseFastletProxyResources(t *testing.T) {
	tests := []struct {
		name          string
		requestCPU    string
		requestMemory string
		limitCPU      string
		limitMemory   string
		want          [4]string
		wantError     string
	}{
		{
			name: "custom resources", requestCPU: "250m", requestMemory: "1Gi", limitCPU: "1", limitMemory: "4Gi",
			want: [4]string{"250m", "1Gi", "1", "4Gi"},
		},
		{
			name: "invalid quantity", requestCPU: "bad", requestMemory: "64Mi", limitCPU: "250m", limitMemory: "256Mi",
			wantError: "--fastlet-proxy-request-cpu must be a Kubernetes resource quantity",
		},
		{
			name: "zero quantity", requestCPU: "0", requestMemory: "64Mi", limitCPU: "250m", limitMemory: "256Mi",
			wantError: "--fastlet-proxy-request-cpu must be greater than zero",
		},
		{
			name: "request exceeds limit", requestCPU: "2", requestMemory: "1Gi", limitCPU: "1", limitMemory: "4Gi",
			wantError: "fastlet proxy request cpu=2 exceeds limit 1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resources, err := parseFastletProxyResources(tt.requestCPU, tt.requestMemory, tt.limitCPU, tt.limitMemory)
			if tt.wantError != "" {
				require.ErrorContains(t, err, tt.wantError)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want[0], resources.Requests.Cpu().String())
			require.Equal(t, tt.want[1], resources.Requests.Memory().String())
			require.Equal(t, tt.want[2], resources.Limits.Cpu().String())
			require.Equal(t, tt.want[3], resources.Limits.Memory().String())
		})
	}
}

func TestControllerTuningDefaultsAndValidation(t *testing.T) {
	require.Equal(t, 32, defaultSandboxReconcileWorkers)
	require.Equal(t, 8, defaultSnapshotReconcileWorkers)
	require.Equal(t, 100.0, defaultKubeClientQPS)
	require.Equal(t, 200, defaultKubeClientBurst)

	require.NoError(t, validateSandboxReconcileWorkers(defaultSandboxReconcileWorkers))
	require.ErrorContains(t, validateSandboxReconcileWorkers(0), "greater than zero")
	require.ErrorContains(t, validateSandboxReconcileWorkers(-1), "greater than zero")

	require.NoError(t, validateSnapshotReconcileWorkers(defaultSnapshotReconcileWorkers))
	require.ErrorContains(t, validateSnapshotReconcileWorkers(0), "greater than zero")
	require.ErrorContains(t, validateSnapshotReconcileWorkers(-1), "greater than zero")

	require.NoError(t, validateKubeClientTuning(defaultKubeClientQPS, defaultKubeClientBurst))
	require.NoError(t, validateKubeClientTuning(0, 0))
	require.ErrorContains(t, validateKubeClientTuning(100, 0), "must be set together")
	require.ErrorContains(t, validateKubeClientTuning(0, 200), "must be set together")
	require.ErrorContains(t, validateKubeClientTuning(-1, 10), "must not be negative")

	var tuned rest.Config
	applyKubeClientTuning(&tuned, defaultKubeClientQPS, defaultKubeClientBurst)
	require.Equal(t, float32(100), tuned.QPS)
	require.Equal(t, 200, tuned.Burst)

	var untuned rest.Config
	applyKubeClientTuning(&untuned, 0, 0)
	require.Zero(t, untuned.QPS)
	require.Zero(t, untuned.Burst)
}
