package fixtures

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
)

func TestCreateSandboxPoolSetsNamespace(t *testing.T) {
	fixture := newFixtureHarness(t)
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a"},
	}

	created, err := fixture.CreateSandboxPool(context.Background(), "tenant-a", pool)
	if err != nil {
		t.Fatalf("expected create to succeed, got error: %v", err)
	}
	if created.Namespace != "tenant-a" {
		t.Fatalf("expected namespace to be set, got %q", created.Namespace)
	}

	stored := &apiv1alpha2.SandboxPool{}
	if err := fixture.client.Get(context.Background(), types.NamespacedName{Name: "pool-a", Namespace: "tenant-a"}, stored); err != nil {
		t.Fatalf("expected created pool to be persisted, got error: %v", err)
	}
}

func TestCreateSandboxSetsNamespace(t *testing.T) {
	fixture := newFixtureHarness(t)
	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-a"},
		Spec: apiv1alpha2.SandboxSpec{
			Image:   "busybox:latest",
			PoolRef: "pool-a",
		},
	}

	created, err := fixture.CreateSandbox(context.Background(), "tenant-a", sb)
	if err != nil {
		t.Fatalf("expected create to succeed, got error: %v", err)
	}
	if created.Namespace != "tenant-a" {
		t.Fatalf("expected namespace to be set, got %q", created.Namespace)
	}
}

func TestWaitForSandboxRuntimeStateReturnsUpdatedSandbox(t *testing.T) {
	fixture := newFixtureHarness(t)
	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-running", Namespace: "tenant-a"},
		Spec: apiv1alpha2.SandboxSpec{
			Image:   "busybox:latest",
			PoolRef: "pool-a",
		},
		Status: apiv1alpha2.SandboxStatus{
			Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePending},
		},
	}
	if err := fixture.client.Create(context.Background(), sb); err != nil {
		t.Fatalf("expected sandbox seed create to succeed, got error: %v", err)
	}

	go func() {
		time.Sleep(20 * time.Millisecond)
		current := &apiv1alpha2.Sandbox{}
		if err := fixture.client.Get(context.Background(), types.NamespacedName{Name: "sb-running", Namespace: "tenant-a"}, current); err != nil {
			return
		}
		current.Status.Runtime.State = apiv1alpha2.RuntimeReady
		_ = fixture.client.Update(context.Background(), current)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	got, err := fixture.WaitForSandboxRuntimeState(ctx, types.NamespacedName{Name: "sb-running", Namespace: "tenant-a"}, apiv1alpha2.RuntimeReady)
	if err != nil {
		t.Fatalf("expected wait to succeed, got error: %v", err)
	}
	if got.Status.Runtime.State != apiv1alpha2.RuntimeReady {
		t.Fatalf("expected ready runtime state, got %q", got.Status.Runtime.State)
	}
}

func TestWaitForSandboxUsesPredicate(t *testing.T) {
	fixture := newFixtureHarness(t)
	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-predicate", Namespace: "tenant-a"},
		Spec: apiv1alpha2.SandboxSpec{
			Image:   "busybox:latest",
			PoolRef: "pool-a",
		},
		Status: apiv1alpha2.SandboxStatus{
			Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePending},
		},
	}
	if err := fixture.client.Create(context.Background(), sb); err != nil {
		t.Fatalf("expected sandbox seed create to succeed, got error: %v", err)
	}

	go func() {
		time.Sleep(20 * time.Millisecond)
		current := &apiv1alpha2.Sandbox{}
		if err := fixture.client.Get(context.Background(), types.NamespacedName{Name: "sb-predicate", Namespace: "tenant-a"}, current); err != nil {
			return
		}
		current.Status.Runtime.State = apiv1alpha2.RuntimeReady
		current.Status.Placement = apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
		_ = fixture.client.Update(context.Background(), current)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	got, err := fixture.WaitForSandbox(ctx, types.NamespacedName{Name: "sb-predicate", Namespace: "tenant-a"}, func(sb *apiv1alpha2.Sandbox) bool {
		return sb.Status.Placement.FastletName != "" && sb.Status.Runtime.State == apiv1alpha2.RuntimeReady
	})
	if err != nil {
		t.Fatalf("expected predicate wait to succeed, got error: %v", err)
	}
	if got.Status.Placement.FastletName != "fastlet-a" {
		t.Fatalf("expected assigned pod to be observed, got %q", got.Status.Placement.FastletName)
	}
}

func TestEnsureSandboxRemainsUnassignedFailsOnAssignment(t *testing.T) {
	fixture := newFixtureHarness(t)
	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-assigned", Namespace: "tenant-a"},
		Spec: apiv1alpha2.SandboxSpec{
			Image:   "busybox:latest",
			PoolRef: "pool-a",
		},
	}
	if err := fixture.client.Create(context.Background(), sb); err != nil {
		t.Fatalf("expected sandbox seed create to succeed, got error: %v", err)
	}

	go func() {
		time.Sleep(20 * time.Millisecond)
		current := &apiv1alpha2.Sandbox{}
		if err := fixture.client.Get(context.Background(), types.NamespacedName{Name: "sb-assigned", Namespace: "tenant-a"}, current); err != nil {
			return
		}
		current.Status.Placement = apiv1alpha2.PlacementStatus{FastletName: "fastlet-a", FastletPodUID: "pod-a", Attempt: 1}
		_ = fixture.client.Update(context.Background(), current)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	if err := fixture.EnsureSandboxRemainsUnassigned(ctx, types.NamespacedName{Name: "sb-assigned", Namespace: "tenant-a"}, 200*time.Millisecond); err == nil {
		t.Fatal("expected unassigned check to fail once sandbox is assigned")
	}
}

func TestWaitForReadyFastletPodsReturnsReadyPods(t *testing.T) {
	fixture := newFixtureHarness(t)
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-ready", Namespace: "tenant-a"},
		Status: apiv1alpha2.SandboxPoolStatus{
			ReadyPods: 0,
		},
	}
	if err := fixture.client.Create(context.Background(), pool); err != nil {
		t.Fatalf("expected pool seed create to succeed, got error: %v", err)
	}

	go func() {
		time.Sleep(20 * time.Millisecond)
		current := &apiv1alpha2.SandboxPool{}
		if err := fixture.client.Get(context.Background(), types.NamespacedName{Name: "pool-ready", Namespace: "tenant-a"}, current); err != nil {
			return
		}
		current.Status.ReadyPods = 2
		_ = fixture.client.Update(context.Background(), current)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	got, err := fixture.WaitForReadyFastletPods(ctx, types.NamespacedName{Name: "pool-ready", Namespace: "tenant-a"}, 1)
	if err != nil {
		t.Fatalf("expected ready pod wait to succeed, got error: %v", err)
	}
	if got.Status.ReadyPods != 2 {
		t.Fatalf("expected ready pods to be observed, got %d", got.Status.ReadyPods)
	}
}

func TestWaitForReadyFastletPodsFallsBackToReadyFastletPods(t *testing.T) {
	fixture := newFixtureHarness(t)
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-fallback", Namespace: "tenant-a"},
		Status: apiv1alpha2.SandboxPoolStatus{
			ReadyPods: 0,
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pool-fallback-fastlet",
			Namespace: "tenant-a",
			Labels: map[string]string{
				"fast-sandbox.io/pool": "pool-fallback",
			},
		},
		Status: corev1.PodStatus{
			Conditions: []corev1.PodCondition{{
				Type:   corev1.PodReady,
				Status: corev1.ConditionTrue,
			}},
		},
	}
	if err := fixture.client.Create(context.Background(), pool); err != nil {
		t.Fatalf("expected pool seed create to succeed, got error: %v", err)
	}
	if err := fixture.client.Create(context.Background(), pod); err != nil {
		t.Fatalf("expected pod seed create to succeed, got error: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	got, err := fixture.WaitForReadyFastletPods(ctx, types.NamespacedName{Name: "pool-fallback", Namespace: "tenant-a"}, 1)
	if err != nil {
		t.Fatalf("expected ready pod wait to succeed via pod fallback, got error: %v", err)
	}
	if got.Name != "pool-fallback" {
		t.Fatalf("expected fallback wait to return the pool object, got %q", got.Name)
	}
}

func TestWaitForSandboxTimeoutIncludesObservationDetails(t *testing.T) {
	fixture := newFixtureHarness(t)
	sb := &apiv1alpha2.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "switch-work-3", Namespace: "tenant-a"},
		Spec: apiv1alpha2.SandboxSpec{
			Image:   "alpine:latest",
			PoolRef: "resource-drain-pool",
		},
		Status: apiv1alpha2.SandboxStatus{
			Runtime: apiv1alpha2.RuntimeStatus{State: apiv1alpha2.RuntimePending, Message: "waiting for candidate"},
			Conditions: []metav1.Condition{{
				Type:    "Ready",
				Status:  metav1.ConditionFalse,
				Reason:  "NoCandidate",
				Message: "No Ready Fastlet currently accepts this Pool/profile",
			}},
		},
	}
	if err := fixture.client.Create(context.Background(), sb); err != nil {
		t.Fatalf("create sandbox: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, err := fixture.WaitForSandbox(ctx, types.NamespacedName{Namespace: "tenant-a", Name: "switch-work-3"}, func(current *apiv1alpha2.Sandbox) bool {
		return current.Status.Runtime.State == apiv1alpha2.RuntimeReady
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	for _, want := range []string{"tenant-a/switch-work-3", "placement=unassigned", "runtime=Pending", "NoCandidate"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("timeout error %q missing %q", err.Error(), want)
		}
	}
}

func TestWaitForReadyFastletPodsTimeoutIncludesCounts(t *testing.T) {
	fixture := newFixtureHarness(t)
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-short", Namespace: "tenant-a"},
		Status:     apiv1alpha2.SandboxPoolStatus{ReadyPods: 1},
	}
	if err := fixture.client.Create(context.Background(), pool); err != nil {
		t.Fatalf("create pool: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, err := fixture.WaitForReadyFastletPods(ctx, types.NamespacedName{Namespace: "tenant-a", Name: "pool-short"}, 3)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	for _, want := range []string{"tenant-a/pool-short", "statusReady=1", "podReady=0"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("timeout error %q missing %q", err.Error(), want)
		}
	}
}

func newFixtureHarness(t *testing.T) *FixtureClient {
	t.Helper()

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add client-go scheme: %v", err)
	}
	if err := apiv1alpha2.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add fast-sandbox scheme: %v", err)
	}

	return New(
		fake.NewClientBuilder().WithScheme(scheme).Build(),
		WithPollInterval(10*time.Millisecond),
	)
}
