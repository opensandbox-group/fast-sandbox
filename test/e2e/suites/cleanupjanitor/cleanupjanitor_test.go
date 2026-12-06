package cleanupjanitor

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/test/e2e/support/fixtures"
	"fast-sandbox/test/e2e/support/suiteenv"
)

func TestNamespaceAware(t *testing.T) {
	suiteenv.RequireBasic(t)

	feature := features.New("namespace-aware").
		WithLabel("suite", "cleanupjanitor").
		WithLabel("tier", "smoke").
		Assess("janitor correctly handles non-default namespace sandboxes", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			k8sClient := testSuite.MustKubeClient(t)
			fixture := fixtures.New(k8sClient, fixtures.WithPollInterval(250*time.Millisecond))

			namespace := testSuite.AllocateNamespace("nsaware")
			if err := k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}); err != nil {
				t.Fatalf("create namespace: %v", err)
			}
			defer suiteenv.DeleteNamespace(ctx, t, k8sClient, namespace)

			pool := createCleanupPool(namespace, "ns-test-pool")
			if _, err := fixture.CreateSandboxPool(ctx, namespace, pool); err != nil {
				t.Fatalf("create sandbox pool: %v", err)
			}

			poolWaitCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
			defer cancel()
			if _, err := fixture.WaitForReadyFastletPods(poolWaitCtx, types.NamespacedName{Name: pool.Name, Namespace: namespace}, 1); err != nil {
				t.Fatalf("wait for ready fastlet pods: %v", err)
			}

			sandbox := createCleanupSandbox(namespace, "sb-ns-test", pool.Name)
			if _, err := fixture.CreateSandbox(ctx, namespace, sandbox); err != nil {
				t.Fatalf("create sandbox: %v", err)
			}

			assigned := waitForAssignedSandbox(ctx, t, fixture, namespace, "sb-ns-test")
			if assigned.Status.Placement.FastletName == "" {
				t.Fatalf("sandbox not assigned")
			}

			// Wait for the Janitor scan cycle to observe the orphan
			select {
			case <-ctx.Done():
				t.Fatalf("context cancelled during janitor wait: %v", ctx.Err())
			case <-time.After(10 * time.Second):
			}

			existingSandbox := &apiv1alpha2.Sandbox{}
			if err := k8sClient.Get(ctx, types.NamespacedName{Name: "sb-ns-test", Namespace: namespace}, existingSandbox); err != nil {
				t.Fatalf("sandbox should still exist after janitor scan: %v", err)
			}

			return ctx
		}).
		Feature()

	testSuite.Env().Test(t, feature)
}

func TestJanitorRecovery(t *testing.T) {
	sourceNode := os.Getenv("FSB_TEST_JANITOR_SOURCE_NODE")
	replacementNode := os.Getenv("FSB_TEST_JANITOR_REPLACEMENT_NODE")
	if sourceNode == "" && replacementNode == "" {
		suiteenv.RequireBasic(t)
	} else {
		require.NotEmpty(t, sourceNode, "prepared two-node cluster requires both node names")
		require.NotEmpty(t, replacementNode, "prepared two-node cluster requires both node names")
		require.NotEqual(t, sourceNode, replacementNode)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 7*time.Minute)
	defer cancel()
	kube := testSuite.MustKubeClient(t)
	fixture := fixtures.New(kube, fixtures.WithPollInterval(250*time.Millisecond))
	namespace := testSuite.AllocateNamespace("orphan")
	require.NoError(t, kube.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}))
	t.Cleanup(func() { suiteenv.DeleteNamespace(context.Background(), t, kube, namespace) })

	pool := createCleanupPool(namespace, "owner-replacement")
	if sourceNode != "" {
		pool.Spec.FastletTemplate.Spec.NodeSelector = map[string]string{"kubernetes.io/hostname": sourceNode}
	}
	_, err := fixture.CreateSandboxPool(ctx, namespace, pool)
	require.NoError(t, err)
	sandbox := createCleanupSandbox(namespace, "sb-orphan", pool.Name)
	sandbox.Spec.FailurePolicy = apiv1alpha2.FailurePolicyAutoRecreate
	sandbox.Spec.RecoveryTimeoutSeconds = 10
	_, err = fixture.CreateSandbox(ctx, namespace, sandbox)
	require.NoError(t, err)

	key := types.NamespacedName{Namespace: namespace, Name: sandbox.Name}
	original, err := fixture.WaitForSandboxRuntimeState(ctx, key, apiv1alpha2.RuntimeReady)
	require.NoError(t, err)
	oldPod := &corev1.Pod{}
	oldPodKey := types.NamespacedName{Namespace: namespace, Name: original.Status.Placement.FastletName}
	require.NoError(t, kube.Get(ctx, oldPodKey, oldPod))
	if sourceNode != "" {
		require.Equal(t, sourceNode, oldPod.Spec.NodeName)
	}
	id := string(original.UID)
	hasContainer, hasTask, err := containerdSandboxPresent(ctx, oldPod.Spec.NodeName, id)
	require.NoError(t, err)
	require.True(t, hasContainer && hasTask, "the original Sandbox must own a real container and task")

	// Stop the old Fastlet before deletion so its graceful shutdown cannot
	// retire the runtime instead of exercising the node Janitor.
	output, err := exec.CommandContext(ctx, "kubectl", "-n", namespace, "exec", oldPod.Name, "-c", "fastlet", "--", "kill", "-STOP", "1").CombinedOutput()
	require.NoError(t, err, "%s", output)
	if replacementNode != "" {
		current := &apiv1alpha2.SandboxPool{}
		require.NoError(t, kube.Get(ctx, types.NamespacedName{Namespace: namespace, Name: pool.Name}, current))
		previous := current.DeepCopy()
		current.Spec.FastletTemplate.Spec.NodeSelector = map[string]string{"kubernetes.io/hostname": replacementNode}
		require.NoError(t, kube.Patch(ctx, current, client.MergeFrom(previous)))
	}
	err = kube.Delete(ctx, oldPod, client.GracePeriodSeconds(0))
	require.True(t, err == nil || apierrors.IsNotFound(err), "delete stopped Fastlet: %v", err)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		err := kube.Get(ctx, oldPodKey, &corev1.Pod{})
		assert.True(c, apierrors.IsNotFound(err), "old Pod still exists: %v", err)
	}, 30*time.Second, 250*time.Millisecond)
	hasContainer, hasTask, err = containerdSandboxPresent(ctx, oldPod.Spec.NodeName, id)
	require.NoError(t, err)
	require.True(t, hasContainer && hasTask, "deleting the old Pod must leave a real orphan for Janitor")
	t.Logf("old Pod UID=%s node=%s gone; orphan container and task still exist for Sandbox=%s", oldPod.UID, oldPod.Spec.NodeName, id)

	current, err := fixture.WaitForSandbox(ctx, key, func(s *apiv1alpha2.Sandbox) bool {
		return s.Status.Runtime.State == apiv1alpha2.RuntimeReady &&
			s.Status.Placement.FastletPodUID != oldPod.UID && s.Status.Placement.FastletPodUID != "" &&
			s.Status.Placement.Attempt > original.Status.Placement.Attempt
	})
	require.NoError(t, err)
	require.Equal(t, original.UID, current.UID)
	newPod := &corev1.Pod{}
	require.NoError(t, kube.Get(ctx, types.NamespacedName{Namespace: namespace, Name: current.Status.Placement.FastletName}, newPod))
	if replacementNode != "" {
		require.Equal(t, replacementNode, newPod.Spec.NodeName)
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			hasContainer, hasTask, err := containerdSandboxPresent(ctx, oldPod.Spec.NodeName, id)
			assert.NoError(c, err)
			assert.False(c, hasContainer || hasTask, "old node still has an orphan container or task")
		}, 3*time.Minute, time.Second)
	}
	hasContainer, hasTask, err = containerdSandboxPresent(ctx, newPod.Spec.NodeName, id)
	require.NoError(t, err)
	require.True(t, hasContainer && hasTask, "Janitor must keep the replacement owner's container and task")
	t.Logf("new Pod UID=%s node=%s Sandbox=%s attempt=%d has a live task after old-owner cleanup", newPod.UID, newPod.Spec.NodeName, id, current.Status.Placement.Attempt)
}

func containerdSandboxPresent(ctx context.Context, node, uid string) (bool, bool, error) {
	list := func(kind string) (bool, error) {
		out, err := exec.CommandContext(ctx, "docker", "exec", node, "ctr", "-n", "k8s.io", kind, "ls", "-q").CombinedOutput()
		if err != nil {
			return false, fmt.Errorf("query %s on %s: %w: %s", kind, node, err, out)
		}
		for _, id := range strings.Fields(string(out)) {
			if id == uid {
				return true, nil
			}
		}
		return false, nil
	}
	container, err := list("containers")
	if err != nil {
		return false, false, err
	}
	task, err := list("tasks")
	return container, task, err
}

func createCleanupPool(namespace, name string) *apiv1alpha2.SandboxPool {
	return &apiv1alpha2.SandboxPool{
		TypeMeta: metav1.TypeMeta{
			APIVersion: apiv1alpha2.GroupVersion.String(),
			Kind:       "SandboxPool",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Capacity: apiv1alpha2.PoolCapacity{
				PoolMin: 1,
				PoolMax: 1,
			},
			MaxSandboxesPerPod: 2,
			Runtime:            apiv1alpha2.RuntimeContainer,
			SandboxResources:   suiteenv.SmallSandboxResourceProfile(),
			FastletTemplate: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:  "fastlet",
						Image: suiteenv.FastletImage(),
					}},
				},
			},
		},
	}
}

func createCleanupSandbox(namespace, name, pool string) *apiv1alpha2.Sandbox {
	return &apiv1alpha2.Sandbox{
		TypeMeta: metav1.TypeMeta{
			APIVersion: apiv1alpha2.GroupVersion.String(),
			Kind:       "Sandbox",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
		},
		Spec: apiv1alpha2.SandboxSpec{
			Image:   "docker.io/library/alpine:latest",
			Command: []string{"/bin/sleep", "3600"},
			PoolRef: pool,
		},
	}
}

func waitForAssignedSandbox(ctx context.Context, t *testing.T, fixture *fixtures.FixtureClient, namespace, name string) *apiv1alpha2.Sandbox {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	sandbox, err := fixture.WaitForSandbox(waitCtx, types.NamespacedName{Name: name, Namespace: namespace}, func(sb *apiv1alpha2.Sandbox) bool {
		return sb.Status.Placement.FastletName != "" && sb.Status.Runtime.State == apiv1alpha2.RuntimeReady
	})
	if err != nil {
		t.Fatalf("wait for assigned sandbox %s/%s: %v", namespace, name, err)
	}
	return sandbox
}
