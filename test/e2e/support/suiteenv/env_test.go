package suiteenv

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	e2eenv "fast-sandbox/test/e2e/env"
)

func TestNewUsesExplicitKubeconfig(t *testing.T) {
	env := New(WithKubeconfig("/tmp/test-kubeconfig"))

	if got := env.Config().KubeconfigFile(); got != "/tmp/test-kubeconfig" {
		t.Fatalf("expected kubeconfig to be preserved, got %q", got)
	}
}

func TestNewFallsBackToDefaultControllerNamespace(t *testing.T) {
	env := New()

	if got := env.ControllerNamespace(); got != DefaultControllerNamespace {
		t.Fatalf("expected default controller namespace %q, got %q", DefaultControllerNamespace, got)
	}
}

func TestAllocateNamespaceUsesPrefixAndSanitizesName(t *testing.T) {
	env := New(WithNamespacePrefix("fsb-e2e"))

	first := env.AllocateNamespace("Basic Validation")
	second := env.AllocateNamespace("Basic Validation")

	if first == second {
		t.Fatalf("expected allocated namespaces to be unique, both were %q", first)
	}
	if first[:8] != "fsb-e2e-" {
		t.Fatalf("expected namespace %q to use configured prefix", first)
	}
	if second[:8] != "fsb-e2e-" {
		t.Fatalf("expected namespace %q to use configured prefix", second)
	}
	if containsUppercase(first) || containsUppercase(second) {
		t.Fatalf("expected allocated namespaces to be lowercase, got %q and %q", first, second)
	}
}

func TestAllocateNamespaceIsUniqueAcrossSuiteRuns(t *testing.T) {
	first := New(WithNamespacePrefix("fsb-e2e")).AllocateNamespace("port")
	second := New(WithNamespacePrefix("fsb-e2e")).AllocateNamespace("port")
	if first == second {
		t.Fatalf("separate suite runs reused namespace %q", first)
	}
}

func TestRunCleanupsRunsInReverseRegistrationOrder(t *testing.T) {
	env := New()
	var order []string

	env.RegisterCleanup(func(context.Context) error {
		order = append(order, "first")
		return nil
	})
	env.RegisterCleanup(func(context.Context) error {
		order = append(order, "second")
		return nil
	})

	if err := env.RunCleanups(context.Background()); err != nil {
		t.Fatalf("expected cleanups to succeed, got error: %v", err)
	}

	if len(order) != 2 || order[0] != "second" || order[1] != "first" {
		t.Fatalf("expected reverse cleanup order, got %v", order)
	}
}

func TestRunCleanupsReturnsFirstError(t *testing.T) {
	env := New()
	want := errors.New("cleanup failed")

	env.RegisterCleanup(func(context.Context) error {
		return want
	})

	if err := env.RunCleanups(context.Background()); !errors.Is(err, want) {
		t.Fatalf("expected cleanup error %v, got %v", want, err)
	}
}

func TestFastletImageUsesDefaultWhenUnset(t *testing.T) {
	t.Setenv("FAST_SANDBOX_FASTLET_IMAGE", "")
	t.Setenv("FASTLET_IMAGE", "")

	if got := FastletImage(); got != "fast-sandbox/fastlet:dev" {
		t.Fatalf("expected default fastlet image, got %q", got)
	}
}

func TestFastletImagePrefersFastSandboxSpecificEnv(t *testing.T) {
	t.Setenv("FASTLET_IMAGE", "fallback:dev")
	t.Setenv("FAST_SANDBOX_FASTLET_IMAGE", "preferred:dev")

	if got := FastletImage(); got != "preferred:dev" {
		t.Fatalf("expected FAST_SANDBOX_FASTLET_IMAGE to win, got %q", got)
	}
}

func TestActionFixtureImage(t *testing.T) {
	t.Setenv("FAST_SANDBOX_ACTION_FIXTURE_IMAGE", "")
	if got := ActionFixtureImage(); got != "fast-sandbox/sandbox-action-fixture:dev" {
		t.Fatalf("unexpected default Action fixture image %q", got)
	}
	t.Setenv("FAST_SANDBOX_ACTION_FIXTURE_IMAGE", "registry.example/action-fixture:test")
	if got := ActionFixtureImage(); got != "registry.example/action-fixture:test" {
		t.Fatalf("expected Action fixture override, got %q", got)
	}
}

func TestSmallSandboxResourceProfileIsComplete(t *testing.T) {
	profile := SmallSandboxResourceProfile()
	if profile.CPU.Sign() <= 0 || profile.Memory.Sign() <= 0 || profile.PIDs <= 0 {
		t.Fatalf("small Sandbox resource profile must be fully positive: %+v", profile)
	}
}

func TestRequireBasicUsesBasicProfile(t *testing.T) {
	original := requireProfile
	t.Cleanup(func() {
		requireProfile = original
	})

	var got e2eenv.Profile
	requireProfile = func(t testing.TB, profile e2eenv.Profile) *e2eenv.Manager {
		got = profile
		return nil
	}

	RequireBasic(t)

	if got != e2eenv.ProfileBasic {
		t.Fatalf("profile = %q, want %q", got, e2eenv.ProfileBasic)
	}
}

func TestRequireGVisorUsesGVisorProfile(t *testing.T) {
	original := requireProfile
	t.Cleanup(func() {
		requireProfile = original
	})

	var got e2eenv.Profile
	requireProfile = func(t testing.TB, profile e2eenv.Profile) *e2eenv.Manager {
		got = profile
		return nil
	}

	RequireGVisor(t)

	if got != e2eenv.ProfileGVisor {
		t.Fatalf("profile = %q, want %q", got, e2eenv.ProfileGVisor)
	}
}

func TestRequireKataProfiles(t *testing.T) {
	tests := []struct {
		name    string
		require func(testing.TB) *e2eenv.Manager
		want    e2eenv.Profile
	}{
		{name: "qemu", require: RequireKataQemu, want: e2eenv.ProfileKataQemu},
		{name: "clh", require: RequireKataClh, want: e2eenv.ProfileKataClh},
		{name: "fc", require: RequireKataFc, want: e2eenv.ProfileKataFc},
		{name: "dragonball", require: RequireKataDragonball, want: e2eenv.ProfileKataDragonball},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			original := requireProfile
			t.Cleanup(func() {
				requireProfile = original
			})

			var got e2eenv.Profile
			requireProfile = func(t testing.TB, profile e2eenv.Profile) *e2eenv.Manager {
				got = profile
				return nil
			}

			tt.require(t)

			if got != tt.want {
				t.Fatalf("profile = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestDeleteNamespaceDetachesFromCanceledContext(t *testing.T) {
	t.Setenv("FAST_SANDBOX_E2E_PRESERVE_NAMESPACE", "")

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("add core scheme: %v", err)
	}
	if err := apiv1alpha2.AddToScheme(scheme); err != nil {
		t.Fatalf("add fast-sandbox scheme: %v", err)
	}

	kube := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "fsb-e2e-test"}},
		&apiv1alpha2.SandboxPool{
			ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: "fsb-e2e-test"},
			Status:     apiv1alpha2.SandboxPoolStatus{ReadyPods: 1, CurrentPods: 1},
		},
		&apiv1alpha2.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: "sb-a", Namespace: "fsb-e2e-test"},
			Status: apiv1alpha2.SandboxStatus{
				Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePending},
			},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "pool-a-fastlet", Namespace: "fsb-e2e-test"},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		},
		&corev1.Event{
			ObjectMeta:     metav1.ObjectMeta{Name: "ev-1", Namespace: "fsb-e2e-test"},
			Type:           corev1.EventTypeWarning,
			Reason:         "FailedScheduling",
			Message:        "insufficient memory",
			InvolvedObject: corev1.ObjectReference{Kind: "Pod", Name: "pool-a-fastlet"},
		},
	).Build()

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	DumpNamespaceDiagnostics(canceledCtx, t, kube, "fsb-e2e-test")
	DeleteNamespace(canceledCtx, t, kube, "fsb-e2e-test")

	var ns corev1.Namespace
	if err := kube.Get(context.Background(), types.NamespacedName{Name: "fsb-e2e-test"}, &ns); !apierrors.IsNotFound(err) {
		t.Fatalf("expected namespace to be deleted despite canceled caller ctx, got err=%v", err)
	}
}

func containsUppercase(value string) bool {
	for _, r := range value {
		if r >= 'A' && r <= 'Z' {
			return true
		}
	}
	return false
}
