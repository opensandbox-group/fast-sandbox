package gpu

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/test/e2e/support/fixtures"
)

// TestGPUExecActionFailureReclaimsDevice verifies that when an exec Action
// Handler exhausts retries on a live GPU Sandbox, READY Create fails with an
// Action error, Fastlet reclaims the GPU, and the next Sandbox receives the
// same device and passes CUDA.
func TestGPUExecActionFailureReclaimsDevice(t *testing.T) {
	cfg := requireGPUConfig(t)
	feature := features.New("gpu-exec-action-failure-reclaims-device").
		WithLabel("suite", "gpu").WithLabel("tier", "p0").
		Assess("failed exec Action on a GPU Sandbox returns ActionFailed and frees the GPU for reuse", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			k8sClient := testSuite.MustKubeClient(t)
			fixture := fixtures.New(k8sClient, fixtures.WithPollInterval(250*time.Millisecond))
			nodeName, _ := selectGPUNode(ctx, t, k8sClient, cfg.nodeName)

			namespace := testSuite.AllocateNamespace("exec-fail")
			require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}))
			const poolName = "gpu-exec-fail-pool"
			defer cleanupNamespaceAndWaitGPUsFree(t, k8sClient, fixture, namespace, poolName)

			pool := newGPUPool(namespace, poolName, nodeName, 1, 1, 1, cfg)
			pool.Spec.ActionHandlers = []apiv1alpha2.ActionHandler{{
				Name:  "fail-init",
				Hooks: []apiv1alpha2.LifecycleHook{apiv1alpha2.LifecycleHookDataPlaneReady},
				Exec: &apiv1alpha2.ExecActionHandler{
					Command:        []string{"/usr/bin/false"},
					TimeoutSeconds: 3,
					MaxRetries:     1,
				},
			}}
			_, err := fixture.CreateSandboxPool(ctx, namespace, pool)
			require.NoError(t, err)
			poolKey := types.NamespacedName{Namespace: namespace, Name: poolName}
			readyCtx, cancelReady := context.WithTimeout(ctx, 3*time.Minute)
			defer cancelReady()
			_, err = fixture.WaitForReadyFastletPods(readyCtx, poolKey, 1)
			require.NoError(t, err)
			_, err = fixture.WaitForPoolCondition(readyCtx, poolKey, apiv1alpha2.PoolConditionRuntimeReady, metav1.ConditionTrue)
			require.NoError(t, err)

			pods, err := listPoolPods(ctx, k8sClient, namespace, poolName)
			require.NoError(t, err)
			require.Len(t, pods, 1)
			initialPodUID := pods[0].UID

			fastPath, execd := newFastPathAndExecd(t, ctx, namespace)

			// Capture the exact GPU UUID assigned to this single-slot Fastlet first.
			baseline := createReadyGPUSandbox(ctx, t, fastPath, namespace, poolName, "gpu-baseline", cfg.image, nil, fastpathv2.FailurePolicy_MANUAL)
			expectedUUID := probeCUDAAndGPUUUID(ctx, t, execd, namespace, baseline.GetSandbox().GetIdentity().GetName())
			deleteSandboxAndWait(ctx, t, k8sClient, fixture, namespace, baseline.GetSandbox().GetIdentity().GetName())

			const failedID = "gpu-exec-action-fails"
			failReq := &fastpathv2.CreateSandboxRequest{
				RequestId:      failedID,
				Namespace:      namespace,
				PoolRef:        poolName,
				Image:          cfg.image,
				Command:        []string{"/bin/sleep", "3600"},
				Completion:     fastpathv2.CreateCompletion_CREATE_COMPLETION_READY,
				ActionBindings: []*fastpathv2.ActionBinding{{Handler: "fail-init", Input: "{}"}},
			}
			var actionErr error
			err = wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 90*time.Second, true, func(pollCtx context.Context) (bool, error) {
				attemptCtx, cancelAttempt := context.WithTimeout(pollCtx, 60*time.Second)
				defer cancelAttempt()
				_, createErr := fastPath.CreateSandbox(attemptCtx, failReq)
				switch status.Code(createErr) {
				case codes.ResourceExhausted, codes.Unavailable:
					return false, nil
				default:
					actionErr = createErr
					return true, nil
				}
			})
			require.NoError(t, err, "wait for single-slot GPU Fastlet capacity after baseline deletion")
			require.Equal(t, codes.FailedPrecondition, status.Code(actionErr), "expected FailedPrecondition for failed exec Action, got: %v", actionErr)
			require.Contains(t, status.Convert(actionErr).Message(), "Sandbox Action failed")

			cleanupCtx, cancelCleanup := context.WithTimeout(ctx, 90*time.Second)
			defer cancelCleanup()
			require.NoError(t, fixture.WaitForSandboxDeleted(cleanupCtx, types.NamespacedName{Namespace: namespace, Name: failedID}))

			reused := createReadyGPUSandbox(ctx, t, fastPath, namespace, poolName, "gpu-slot-reused", cfg.image, nil, fastpathv2.FailurePolicy_MANUAL)
			reusedKey := types.NamespacedName{Namespace: namespace, Name: reused.GetSandbox().GetIdentity().GetName()}
			placed, err := fixture.WaitForSandbox(cleanupCtx, reusedKey, func(sandbox *apiv1alpha2.Sandbox) bool {
				return sandbox.Status.Placement.FastletPodUID != ""
			})
			require.NoError(t, err)
			require.Equal(t, initialPodUID, placed.Status.Placement.FastletPodUID)
			reusedUUID := probeCUDAAndGPUUUID(ctx, t, execd, namespace, reused.GetSandbox().GetIdentity().GetName())
			require.Equal(t, expectedUUID, reusedUUID, "next Sandbox must reuse the exact GPU freed after Action failure")
			return ctx
		}).Feature()
	testSuite.Env().Test(t, feature)
}

// TestGPUTaskExitPreservesFailedRecordAndReusesDevice verifies that when a
// running GPU Sandbox task exits unexpectedly, Controller observes Failed, the
// failed record remains visible while Fastlet reclaims the GPU, and a new
// Sandbox reuses the same GPU and passes CUDA.
func TestGPUTaskExitPreservesFailedRecordAndReusesDevice(t *testing.T) {
	cfg := requireGPUConfig(t)
	feature := features.New("gpu-task-exit-preserves-failed-and-reuses-device").
		WithLabel("suite", "gpu").WithLabel("tier", "p0").
		Assess("unexpected GPU task exit reports Failed, retains failed CR, and lets next Sandbox reuse the GPU", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			k8sClient := testSuite.MustKubeClient(t)
			fixture := fixtures.New(k8sClient, fixtures.WithPollInterval(250*time.Millisecond))
			nodeName, _ := selectGPUNode(ctx, t, k8sClient, cfg.nodeName)

			namespace := testSuite.AllocateNamespace("task-exit")
			require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}))
			const poolName = "gpu-task-exit-pool"
			defer cleanupNamespaceAndWaitGPUsFree(t, k8sClient, fixture, namespace, poolName)

			pool := newGPUPool(namespace, poolName, nodeName, 1, 1, 1, cfg)
			_, err := fixture.CreateSandboxPool(ctx, namespace, pool)
			require.NoError(t, err)
			poolKey := types.NamespacedName{Namespace: namespace, Name: poolName}
			readyCtx, cancelReady := context.WithTimeout(ctx, 3*time.Minute)
			defer cancelReady()
			_, err = fixture.WaitForReadyFastletPods(readyCtx, poolKey, 1)
			require.NoError(t, err)
			_, err = fixture.WaitForPoolCondition(readyCtx, poolKey, apiv1alpha2.PoolConditionRuntimeReady, metav1.ConditionTrue)
			require.NoError(t, err)

			pods, err := listPoolPods(ctx, k8sClient, namespace, poolName)
			require.NoError(t, err)
			require.Len(t, pods, 1)
			podUID := pods[0].UID

			fastPath, execd := newFastPathAndExecd(t, ctx, namespace)
			exitCmd := []string{"/bin/sh", "-c", "while [ ! -f /tmp/fsb-exit-now ]; do sleep 0.2; done; exit 137"}
			crashing := createReadyGPUSandbox(ctx, t, fastPath, namespace, poolName, "gpu-task-exit", cfg.image, exitCmd, fastpathv2.FailurePolicy_MANUAL)
			crashingName := crashing.GetSandbox().GetIdentity().GetName()
			originalUUID := probeCUDAAndGPUUUID(ctx, t, execd, namespace, crashingName)

			// Trigger immediate unexpected PID 1 exit inside the running GPU container.
			triggerCtx, cancelTrigger := context.WithTimeout(ctx, 15*time.Second)
			defer cancelTrigger()
			_, _, _, _ = runExecdCommand(triggerCtx, execd, namespace, crashingName, "touch /tmp/fsb-exit-now")

			failedKey := types.NamespacedName{Namespace: namespace, Name: crashingName}
			failCtx, cancelFail := context.WithTimeout(ctx, 90*time.Second)
			defer cancelFail()
			failedSandbox, err := fixture.WaitForSandboxRuntimeState(failCtx, failedKey, apiv1alpha2.RuntimeFailed)
			require.NoError(t, err, "Controller must observe RuntimeFailed after GPU task exits")
			require.Equal(t, podUID, failedSandbox.Status.Placement.FastletPodUID)

			// Keep the failed Sandbox CR intact while verifying GPU reuse on the same Fastlet.
			reused := createReadyGPUSandbox(ctx, t, fastPath, namespace, poolName, "gpu-after-task-exit", cfg.image, nil, fastpathv2.FailurePolicy_MANUAL)
			reusedName := reused.GetSandbox().GetIdentity().GetName()
			reusedSandbox, err := fixture.WaitForSandbox(ctx, types.NamespacedName{Namespace: namespace, Name: reusedName}, func(sandbox *apiv1alpha2.Sandbox) bool {
				return sandbox.Status.Placement.FastletPodUID != ""
			})
			require.NoError(t, err)
			require.Equal(t, podUID, reusedSandbox.Status.Placement.FastletPodUID)
			reusedUUID := probeCUDAAndGPUUUID(ctx, t, execd, namespace, reusedName)
			require.Equal(t, originalUUID, reusedUUID, "next Sandbox must reuse the exact GPU reclaimed from the failed task")

			var retained apiv1alpha2.Sandbox
			require.NoError(t, k8sClient.Get(ctx, failedKey, &retained), "failed Sandbox record must remain visible until explicitly deleted")
			require.Equal(t, apiv1alpha2.RuntimeFailed, retained.Status.Runtime.State)

			deleteSandboxAndWait(ctx, t, k8sClient, fixture, namespace, crashingName)
			deleteSandboxAndWait(ctx, t, k8sClient, fixture, namespace, reusedName)
			return ctx
		}).Feature()
	testSuite.Env().Test(t, feature)
}
