package basicvalidation

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/test/e2e/support/suiteenv"
)

func TestSandboxCRDValidation(t *testing.T) {
	suiteenv.RequireBasic(t)

	feature := features.New("sandbox-crd-validation").
		WithLabel("suite", "basicvalidation").
		WithLabel("tier", "smoke").
		Assess("reject invalid sandbox specs and accept a valid spec", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			k8sClient := testSuite.MustKubeClient(t)
			namespace := testSuite.AllocateNamespace("validation")

			if err := k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}); err != nil {
				t.Fatalf("create namespace: %v", err)
			}
			defer suiteenv.DeleteNamespace(ctx, t, k8sClient, namespace)

			cases := []struct {
				name        string
				sandboxName string
				spec        map[string]any
				wantErr     []string
			}{
				{
					name:        "missing image",
					sandboxName: "test-no-image",
					spec:        map[string]any{"poolRef": "test-pool"},
					wantErr:     []string{"image", "Required"},
				},
				{
					name:        "missing poolRef",
					sandboxName: "test-no-poolref",
					spec:        map[string]any{"image": "nginx:alpine"},
					wantErr:     []string{"poolRef", "Required"},
				},
				{
					name:        "empty image",
					sandboxName: "test-empty-image",
					spec:        map[string]any{"image": "", "poolRef": "test-pool"},
					wantErr:     []string{"image", "at least 1 chars"},
				},
				{
					name:        "empty poolRef",
					sandboxName: "test-empty-poolref",
					spec:        map[string]any{"image": "nginx:alpine", "poolRef": ""},
					wantErr:     []string{"poolRef", "at least 1 chars"},
				},
				{
					name:        "invalid failurePolicy",
					sandboxName: "test-invalid-failure-policy",
					spec: map[string]any{
						"image":         "nginx:alpine",
						"poolRef":       "test-pool",
						"failurePolicy": "InvalidPolicy",
					},
					wantErr: []string{"failurePolicy", "Unsupported value"},
				},
				{
					name:        "env missing name",
					sandboxName: "test-env-no-name",
					spec: map[string]any{
						"image":   "nginx:alpine",
						"poolRef": "test-pool",
						"envs": []any{
							map[string]any{"value": "test-value"},
						},
					},
					wantErr: []string{"envs", "name", "Required"},
				},
				{
					name:        "pausedRetention Duration with zero duration",
					sandboxName: "test-paused-retention-zero",
					spec: map[string]any{
						"image":   "nginx:alpine",
						"poolRef": "test-pool",
						"pausedRetention": map[string]any{
							"mode":     "Duration",
							"duration": "0s",
						},
					},
					wantErr: []string{"positive"},
				},
				{
					name:        "pausedRetention Unlimited with duration",
					sandboxName: "test-paused-retention-unlimited-duration",
					spec: map[string]any{
						"image":   "nginx:alpine",
						"poolRef": "test-pool",
						"pausedRetention": map[string]any{
							"mode":     "Unlimited",
							"duration": "10m",
						},
					},
					wantErr: []string{"omitted"},
				},
			}

			for _, tc := range cases {
				sb := sandboxObject(namespace, tc.sandboxName, tc.spec)
				err := k8sClient.Create(ctx, sb)
				if err == nil {
					t.Fatalf("Create(%s) error = nil, want validation failure", tc.name)
				}
				statusErr, ok := err.(*apierrors.StatusError)
				if !ok {
					t.Fatalf("Create(%s) error type = %T, want *apierrors.StatusError", tc.name, err)
				}
				message := statusErr.ErrStatus.Message
				for _, want := range tc.wantErr {
					if !strings.Contains(message, want) {
						t.Fatalf("Create(%s) error = %q, want substring %q", tc.name, message, want)
					}
				}
			}

			validSandbox := &apiv1alpha2.Sandbox{
				TypeMeta: metav1.TypeMeta{
					APIVersion: apiv1alpha2.GroupVersion.String(),
					Kind:       "Sandbox",
				},
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-valid-sandbox",
					Namespace: namespace,
				},
				Spec: apiv1alpha2.SandboxSpec{
					Image:                  "nginx:alpine",
					PoolRef:                "test-pool",
					FailurePolicy:          apiv1alpha2.FailurePolicyManual,
					RecoveryTimeoutSeconds: 60,
				},
			}
			if err := k8sClient.Create(ctx, validSandbox); err != nil {
				t.Fatalf("create valid sandbox: %v", err)
			}

			return ctx
		}).
		Assess("enforce pausedRetention immutability, duration equivalence, and paused expireTime guard", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			k8sClient := testSuite.MustKubeClient(t)
			namespace := testSuite.AllocateNamespace("retention-cel")

			if err := k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}); err != nil {
				t.Fatalf("create namespace: %v", err)
			}
			defer suiteenv.DeleteNamespace(ctx, t, k8sClient, namespace)

			sb := sandboxObject(namespace, "test-paused-retention-cel", map[string]any{
				"image":   "nginx:alpine",
				"poolRef": "test-pool",
				"pausedRetention": map[string]any{
					"mode":     "Duration",
					"duration": "24h",
				},
			})
			if err := k8sClient.Create(ctx, sb); err != nil {
				t.Fatalf("create sandbox with 24h pausedRetention: %v", err)
			}

			// Equivalent duration forms ("24h0m0s", "1440m") must be accepted so Go
			// serialization never breaks controller metadata updates.
			for _, equivalent := range []string{"24h0m0s", "1440m"} {
				current := sandboxObject(namespace, "test-paused-retention-cel", nil)
				if err := k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "test-paused-retention-cel"}, current); err != nil {
					t.Fatalf("get sandbox before equivalent update %q: %v", equivalent, err)
				}
				if err := unstructured.SetNestedField(current.Object, equivalent, "spec", "pausedRetention", "duration"); err != nil {
					t.Fatalf("set equivalent duration %q: %v", equivalent, err)
				}
				if err := k8sClient.Update(ctx, current); err != nil {
					t.Fatalf("update with equivalent duration %q failed: %v", equivalent, err)
				}
			}

			// Changing the parsed duration value must be rejected as immutable.
			current := sandboxObject(namespace, "test-paused-retention-cel", nil)
			if err := k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "test-paused-retention-cel"}, current); err != nil {
				t.Fatalf("get sandbox before mutating duration: %v", err)
			}
			if err := unstructured.SetNestedField(current.Object, "25h", "spec", "pausedRetention", "duration"); err != nil {
				t.Fatalf("set mutated duration: %v", err)
			}
			err := k8sClient.Update(ctx, current)
			if err == nil || !strings.Contains(err.Error(), "immutable") {
				t.Fatalf("mutating pausedRetention.duration error = %v, want immutable rejection", err)
			}

			// Mutating spec.expireTime while spec.state remains Paused must be rejected.
			if err := k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "test-paused-retention-cel"}, current); err != nil {
				t.Fatalf("get sandbox before pausing: %v", err)
			}
			if err := unstructured.SetNestedField(current.Object, "Paused", "spec", "state"); err != nil {
				t.Fatalf("set state=Paused: %v", err)
			}
			if err := k8sClient.Update(ctx, current); err != nil {
				t.Fatalf("set state=Paused failed: %v", err)
			}
			if err := k8sClient.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "test-paused-retention-cel"}, current); err != nil {
				t.Fatalf("get paused sandbox: %v", err)
			}
			if err := unstructured.SetNestedField(current.Object, time.Now().UTC().Add(time.Hour).Format(time.RFC3339), "spec", "expireTime"); err != nil {
				t.Fatalf("set expireTime while Paused: %v", err)
			}
			err = k8sClient.Update(ctx, current)
			if err == nil || !strings.Contains(err.Error(), "Paused") {
				t.Fatalf("updating expireTime while Paused error = %v, want Paused CEL rejection", err)
			}

			return ctx
		}).
		Feature()

	testSuite.Env().Test(t, feature)
}

func sandboxObject(namespace, name string, spec map[string]any) *unstructured.Unstructured {
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   apiv1alpha2.GroupVersion.Group,
		Version: apiv1alpha2.GroupVersion.Version,
		Kind:    "Sandbox",
	})
	sb.SetNamespace(namespace)
	sb.SetName(name)
	sb.Object["spec"] = spec
	return sb
}
