package gpu

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	opensandbox "github.com/alibaba/OpenSandbox/sdks/sandbox/go"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
	podresources "k8s.io/component-helpers/resource"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/placement"
	"fast-sandbox/pkg/sandboxclient"
	e2eenv "fast-sandbox/test/e2e/env"
	"fast-sandbox/test/e2e/support/fixtures"
	"fast-sandbox/test/e2e/support/suiteenv"
)

const (
	nvidiaGPUResource corev1.ResourceName = "nvidia.com/gpu"
	cudaProbeScript                       = `
import subprocess
import torch

assert torch.cuda.is_available(), "CUDA is not available"
assert torch.cuda.device_count() == 1, f"expected 1 GPU, got {torch.cuda.device_count()}"
uuids = subprocess.check_output(["nvidia-smi", "--query-gpu=uuid", "--format=csv,noheader"], text=True).split()
assert len(uuids) == 1, f"expected 1 nvidia-smi UUID, got {uuids}"
x = torch.ones((32, 32), device="cuda")
y = x @ x
torch.cuda.synchronize()
assert y.sum().item() == 32768, f"unexpected matmul sum: {y.sum().item()}"
print("FSB_GPU_UUID=" + uuids[0], flush=True)
print("FSB_GPU_CUDA_OK", flush=True)
`
)

type gpuE2EConfig struct {
	image        string
	nodeName     string
	fastletImage string
	execdImage   string
	blockerImage string
}

func requireGPUConfig(t *testing.T) gpuE2EConfig {
	t.Helper()
	image := firstEnv("FSB_GPU_K8S_E2E_IMAGE", "FSB_GPU_E2E_IMAGE")
	if image == "" {
		t.Skip("set FSB_GPU_K8S_E2E_IMAGE (or FSB_GPU_E2E_IMAGE) to run Kubernetes GPU E2E tests against a GPU cluster")
	}
	blockerImage := strings.TrimSpace(os.Getenv("FSB_GPU_E2E_BLOCKER_IMAGE"))
	if blockerImage == "" {
		blockerImage = "docker.io/library/alpine:latest"
	}
	return gpuE2EConfig{
		image:        image,
		nodeName:     strings.TrimSpace(os.Getenv("FSB_GPU_K8S_E2E_NODE")),
		fastletImage: suiteenv.FastletImage(),
		execdImage:   strings.TrimSpace(os.Getenv("FSB_GPU_E2E_EXECD_IMAGE")),
		blockerImage: blockerImage,
	}
}

func firstEnv(keys ...string) string {
	for _, key := range keys {
		if value := strings.TrimSpace(os.Getenv(key)); value != "" {
			return value
		}
	}
	return ""
}

func selectGPUNode(ctx context.Context, t *testing.T, k8sClient ctrlclient.Client, preferredNode string) (string, int64) {
	t.Helper()
	var nodes corev1.NodeList
	require.NoError(t, k8sClient.List(ctx, &nodes), "list cluster nodes")
	var allPods corev1.PodList
	require.NoError(t, k8sClient.List(ctx, &allPods), "list cluster Pods to check free GPUs")

	usedByNode := make(map[string]int64)
	for index := range allPods.Items {
		pod := &allPods.Items[index]
		if pod.Spec.NodeName == "" || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		requests := podresources.PodRequests(pod, podresources.PodResourcesOptions{UseStatusResources: true})
		if gpuQty, ok := requests[nvidiaGPUResource]; ok {
			usedByNode[pod.Spec.NodeName] += gpuQty.Value()
		}
	}

	var chosen string
	var chosenFree int64
	for index := range nodes.Items {
		node := &nodes.Items[index]
		if preferredNode != "" && node.Name != preferredNode {
			continue
		}
		if node.Spec.Unschedulable || !nodeReady(node) {
			continue
		}
		allocatableQty := node.Status.Allocatable[nvidiaGPUResource]
		allocatable := allocatableQty.Value()
		if allocatable < 1 {
			continue
		}
		free := allocatable - usedByNode[node.Name]
		if free < 1 {
			continue
		}
		// Prefer a single-GPU node when no explicit node name is configured.
		if chosen == "" || (preferredNode == "" && allocatable == 1 && chosenFree > 1) {
			chosen = node.Name
			chosenFree = free
		}
	}
	require.NotEmpty(t, chosen, "no Ready schedulable node with free %s found (preferred=%q)", nvidiaGPUResource, preferredNode)
	t.Logf("selected GPU node %s with %d free GPU(s)", chosen, chosenFree)
	return chosen, chosenFree
}

func nodeReady(node *corev1.Node) bool {
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func execdComponent(cfg gpuE2EConfig) apiv1alpha2.InfraComponent {
	component := fixtures.OpenSandboxExecdComponent()
	if cfg.execdImage != "" && component.Artifact != nil && component.Artifact.Source.Image != nil {
		component.Artifact.Source.Image.Reference = cfg.execdImage
	}
	return component
}

func newGPUPool(namespace, name, nodeName string, poolMin, poolMax, maxSandboxesPerPod int32, cfg gpuE2EConfig) *apiv1alpha2.SandboxPool {
	profile := apiv1alpha2.NewLegacySandboxResourceProfile(
		resource.MustParse("1"),
		resource.MustParse("4Gi"),
		512,
	)
	profile.GPUs = 1
	return &apiv1alpha2.SandboxPool{
		TypeMeta:   metav1.TypeMeta{APIVersion: apiv1alpha2.GroupVersion.String(), Kind: "SandboxPool"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Capacity:           apiv1alpha2.PoolCapacity{PoolMin: poolMin, PoolMax: poolMax},
			MaxSandboxesPerPod: maxSandboxesPerPod,
			Runtime:            apiv1alpha2.RuntimeContainer,
			SandboxResources:   profile,
			InfraComponents:    []apiv1alpha2.InfraComponent{execdComponent(cfg)},
			FastletTemplate: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					NodeSelector: map[string]string{"kubernetes.io/hostname": nodeName},
					Containers:   []corev1.Container{{Name: "fastlet", Image: cfg.fastletImage}},
				},
			},
		},
	}
}

func cleanupNamespaceAndWaitGPUsFree(t *testing.T, k8sClient ctrlclient.Client, fixture *fixtures.FixtureClient, namespace, poolName string) {
	t.Helper()
	if strings.TrimSpace(os.Getenv("FAST_SANDBOX_E2E_PRESERVE_NAMESPACE")) == "1" {
		t.Logf("preserving e2e namespace %s because FAST_SANDBOX_E2E_PRESERVE_NAMESPACE=1", namespace)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	var sandboxes apiv1alpha2.SandboxList
	if err := k8sClient.List(ctx, &sandboxes, ctrlclient.InNamespace(namespace)); err == nil {
		for index := range sandboxes.Items {
			sandbox := &sandboxes.Items[index]
			if err := k8sClient.Delete(ctx, sandbox); err != nil && !apierrors.IsNotFound(err) {
				t.Logf("cleanup delete Sandbox %s/%s: %v", namespace, sandbox.Name, err)
			}
		}
		for index := range sandboxes.Items {
			key := types.NamespacedName{Namespace: namespace, Name: sandboxes.Items[index].Name}
			if err := fixture.WaitForSandboxDeleted(ctx, key); err != nil {
				t.Logf("cleanup wait Sandbox %s deleted: %v", key, err)
			}
		}
	}

	poolKey := types.NamespacedName{Namespace: namespace, Name: poolName}
	_ = updatePool(ctx, k8sClient, poolKey, func(pool *apiv1alpha2.SandboxPool) {
		pool.Spec.Capacity.PoolMin = 0
		pool.Spec.Capacity.PoolMax = 0
		pool.Spec.Capacity.BufferMin = 0
		pool.Spec.Capacity.BufferMax = 0
	})
	pool := &apiv1alpha2.SandboxPool{ObjectMeta: metav1.ObjectMeta{Name: poolName, Namespace: namespace}}
	if err := k8sClient.Delete(ctx, pool); err != nil && !apierrors.IsNotFound(err) {
		t.Logf("cleanup delete Pool %s: %v", poolKey, err)
	}
	// Wait for Fastlet Pods to disappear so the next test starts with free GPUs.
	if err := waitForPoolPodCount(ctx, k8sClient, namespace, poolName, 0); err != nil {
		t.Logf("cleanup wait for zero Fastlet Pods in %s: %v", namespace, err)
	}
	suiteenv.DeleteNamespace(ctx, t, k8sClient, namespace)
}

func newFastPathAndExecd(t *testing.T, ctx context.Context, namespace string) (fastpathv2.FastPathServiceClient, *sandboxclient.OpenSandboxExecd) {
	t.Helper()
	grpcEndpoint, fastPathForward, err := e2eenv.StartControllerPortForward(ctx, testSuite.ControllerNamespace())
	require.NoError(t, err, "start FastPath port-forward")
	t.Cleanup(func() { _ = fastPathForward.Cleanup() })

	dialCtx, cancelDial := context.WithTimeout(ctx, 20*time.Second)
	defer cancelDial()
	connection, err := grpc.DialContext(dialCtx, grpcEndpoint, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	require.NoError(t, err, "dial FastPath")
	t.Cleanup(func() { _ = connection.Close() })

	proxyBase, proxyForward, err := e2eenv.StartSandboxProxyPortForward(ctx, testSuite.ControllerNamespace())
	require.NoError(t, err, "start Sandbox Proxy port-forward")
	t.Cleanup(func() { _ = proxyForward.Cleanup() })

	fastPath := fastpathv2.NewFastPathServiceClient(connection)
	adapter := &sandboxclient.OpenSandboxExecd{
		Resolver:      &sandboxclient.EndpointResolver{Control: fastPath, DefaultNamespace: namespace, ProxyBaseURL: proxyBase},
		ComponentName: "execd",
	}
	return fastPath, adapter
}

func createReadyGPUSandbox(
	ctx context.Context,
	t *testing.T,
	client fastpathv2.FastPathServiceClient,
	namespace, poolName, requestID, image string,
	command []string,
	failurePolicy fastpathv2.FailurePolicy,
) *fastpathv2.CreateSandboxResponse {
	t.Helper()
	if len(command) == 0 {
		command = []string{"/bin/sleep", "3600"}
	}
	request := &fastpathv2.CreateSandboxRequest{
		RequestId:     requestID,
		Namespace:     namespace,
		PoolRef:       poolName,
		Image:         image,
		Command:       command,
		FailurePolicy: failurePolicy,
		Completion:    fastpathv2.CreateCompletion_CREATE_COMPLETION_READY,
	}
	var created *fastpathv2.CreateSandboxResponse
	err := wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 2*time.Minute, true, func(pollCtx context.Context) (bool, error) {
		attemptCtx, cancelAttempt := context.WithTimeout(pollCtx, 90*time.Second)
		defer cancelAttempt()
		response, err := client.CreateSandbox(attemptCtx, request)
		switch status.Code(err) {
		case codes.ResourceExhausted, codes.Unavailable:
			return false, nil
		case codes.OK:
			created = response
			return true, nil
		default:
			return false, err
		}
	})
	require.NoError(t, err, "create Ready GPU Sandbox %s/%s", namespace, requestID)
	require.Equal(t, fastpathv2.CreateCompletion_CREATE_COMPLETION_READY, created.GetCompletion())
	require.True(t, created.GetSandbox().GetReady())
	return created
}

func deleteSandboxAndWait(ctx context.Context, t *testing.T, k8sClient ctrlclient.Client, fixture *fixtures.FixtureClient, namespace, name string) {
	t.Helper()
	key := types.NamespacedName{Namespace: namespace, Name: name}
	sandbox := &apiv1alpha2.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}}
	err := k8sClient.Delete(ctx, sandbox)
	if err != nil && !apierrors.IsNotFound(err) {
		require.NoError(t, err, "delete Sandbox %s", key)
	}
	deleteCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	require.NoError(t, fixture.WaitForSandboxDeleted(deleteCtx, key), "wait for Sandbox %s deletion", key)
}

func runExecdCommand(ctx context.Context, adapter *sandboxclient.OpenSandboxExecd, namespace, sandboxName, command string) (string, string, int, error) {
	execd, _, err := adapter.Client(ctx, sandboxclient.SandboxRef{Name: sandboxName, Namespace: namespace})
	if err != nil {
		return "", "", -1, err
	}
	var stdout strings.Builder
	var stderr strings.Builder
	exitCode := -1
	err = execd.RunCommand(ctx, opensandbox.RunCommandRequest{Command: command}, func(event opensandbox.StreamEvent) error {
		var payload struct {
			Type     string `json:"type"`
			Text     string `json:"text"`
			ExitCode *int   `json:"exit_code"`
		}
		if unmarshalErr := json.Unmarshal([]byte(event.Data), &payload); unmarshalErr != nil {
			return unmarshalErr
		}
		if payload.Type == "" {
			payload.Type = event.Event
		}
		switch payload.Type {
		case "stdout":
			stdout.WriteString(payload.Text)
		case "stderr":
			stderr.WriteString(payload.Text)
		case "execution_complete":
			if payload.ExitCode == nil {
				exitCode = 0
			} else {
				exitCode = *payload.ExitCode
			}
		}
		return nil
	})
	return stdout.String(), stderr.String(), exitCode, err
}

func probeCUDAAndGPUUUID(ctx context.Context, t *testing.T, adapter *sandboxclient.OpenSandboxExecd, namespace, sandboxName string) string {
	t.Helper()
	args, err := sandboxclient.ShellJoin([]string{"-c", cudaProbeScript})
	require.NoError(t, err)
	command := `PY=$(command -v python3 || command -v python); "$PY" ` + args
	var uuid string
	var lastOut, lastErr string
	var lastExit int
	var lastRunErr error
	err = wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 90*time.Second, true, func(pollCtx context.Context) (bool, error) {
		attemptCtx, cancel := context.WithTimeout(pollCtx, 45*time.Second)
		defer cancel()
		stdout, stderr, exitCode, runErr := runExecdCommand(attemptCtx, adapter, namespace, sandboxName, command)
		lastOut, lastErr, lastExit, lastRunErr = stdout, stderr, exitCode, runErr
		if runErr != nil {
			return false, nil
		}
		if exitCode != 0 || !strings.Contains(stdout, "FSB_GPU_CUDA_OK") {
			return false, fmt.Errorf("CUDA probe failed (exit=%d): stdout=%q stderr=%q", exitCode, stdout, stderr)
		}
		for _, line := range strings.Split(stdout, "\n") {
			if strings.HasPrefix(line, "FSB_GPU_UUID=") {
				uuid = strings.TrimSpace(strings.TrimPrefix(line, "FSB_GPU_UUID="))
				break
			}
		}
		if uuid == "" {
			return false, fmt.Errorf("CUDA probe output missing FSB_GPU_UUID: stdout=%q stderr=%q", stdout, stderr)
		}
		return true, nil
	})
	require.NoError(t, err, "CUDA probe on %s/%s failed (exit=%d err=%v): stdout=%q stderr=%q", namespace, sandboxName, lastExit, lastRunErr, lastOut, lastErr)
	t.Logf("%s/%s CUDA OK on GPU %s", namespace, sandboxName, uuid)
	return uuid
}

func listPoolPods(ctx context.Context, k8sClient ctrlclient.Client, namespace, poolName string) ([]corev1.Pod, error) {
	var pods corev1.PodList
	if err := k8sClient.List(ctx, &pods,
		ctrlclient.InNamespace(namespace),
		ctrlclient.MatchingLabels{"fast-sandbox.io/pool": poolName},
	); err != nil {
		return nil, err
	}
	return pods.Items, nil
}

func waitForPoolPodCount(ctx context.Context, k8sClient ctrlclient.Client, namespace, poolName string, want int) error {
	return wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 2*time.Minute, true, func(pollCtx context.Context) (bool, error) {
		pods, err := listPoolPods(pollCtx, k8sClient, namespace, poolName)
		if err != nil {
			return false, nil
		}
		return len(pods) == want, nil
	})
}

func updatePool(ctx context.Context, k8sClient ctrlclient.Client, key types.NamespacedName, mutate func(*apiv1alpha2.SandboxPool)) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current apiv1alpha2.SandboxPool
		if err := k8sClient.Get(ctx, key, &current); err != nil {
			return err
		}
		mutate(&current)
		return k8sClient.Update(ctx, &current)
	})
}

func setFastletRolloutEnv(pool *apiv1alpha2.SandboxPool, revision string) {
	const envName = "FAST_SANDBOX_E2E_ROLLOUT_REV"
	container := &pool.Spec.FastletTemplate.Spec.Containers[0]
	for index := range container.Env {
		if container.Env[index].Name == envName {
			container.Env[index].Value = revision
			return
		}
	}
	container.Env = append(container.Env, corev1.EnvVar{Name: envName, Value: revision})
}

func isPodReady(pod *corev1.Pod) bool {
	if pod == nil || pod.Status.Phase != corev1.PodRunning || pod.DeletionTimestamp != nil {
		return false
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			return condition.Status == corev1.ConditionTrue
		}
	}
	return false
}

func isUnschedulablePending(pod *corev1.Pod) bool {
	if pod == nil || pod.Spec.NodeName != "" || pod.Status.Phase != corev1.PodPending || pod.DeletionTimestamp != nil {
		return false
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodScheduled && condition.Status == corev1.ConditionFalse && condition.Reason == corev1.PodReasonUnschedulable {
			return true
		}
	}
	return false
}

func podTemplateHash(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	return pod.Annotations[placement.AnnotationPodTemplateHash]
}
