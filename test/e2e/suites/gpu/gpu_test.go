package gpu

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/placement"
	"fast-sandbox/test/e2e/support/fixtures"
)

// TestGPUExecActionFailureReclaimsDevice verifies P0 Case 2:
// when an exec Action Handler exhausts retries on a live GPU Sandbox, READY Create
// fails with an Action error, Fastlet reclaims the GPU, and the next Sandbox
// receives the same device and passes CUDA.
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
			failReqCtx, cancelFailReq := context.WithTimeout(ctx, 60*time.Second)
			defer cancelFailReq()
			_, err = fastPath.CreateSandbox(failReqCtx, &fastpathv2.CreateSandboxRequest{
				RequestId:      failedID,
				Namespace:      namespace,
				PoolRef:        poolName,
				Image:          cfg.image,
				Command:        []string{"/bin/sleep", "3600"},
				Completion:     fastpathv2.CreateCompletion_CREATE_COMPLETION_READY,
				ActionBindings: []*fastpathv2.ActionBinding{{Handler: "fail-init", Input: "{}"}},
			})
			require.Equal(t, codes.FailedPrecondition, status.Code(err), "expected FailedPrecondition for failed exec Action, got: %v", err)
			require.Contains(t, status.Convert(err).Message(), "Sandbox Action failed")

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

// TestGPURolloutHoldsPendingReplacementWhenGPUStarved verifies P0 Case 3:
// with poolMin=2 on a fully occupied GPU node (1 old Ready Fastlet + 1 unschedulable
// Pending Pod), updating the Pool stabilizes on a single Pending replacement Pod
// with a stable UID across repeated reconciles and does not disrupt the running Sandbox.
func TestGPURolloutHoldsPendingReplacementWhenGPUStarved(t *testing.T) {
	cfg := requireGPUConfig(t)
	feature := features.New("gpu-rollout-holds-pending-replacement").
		WithLabel("suite", "gpu").WithLabel("tier", "p0").
		Assess("GPU-starved rollout keeps one stable Pending replacement Pod without interrupting the old Sandbox", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			k8sClient := testSuite.MustKubeClient(t)
			fixture := fixtures.New(k8sClient, fixtures.WithPollInterval(250*time.Millisecond))
			nodeName, freeGPUs := selectGPUNode(ctx, t, k8sClient, cfg.nodeName)

			namespace := testSuite.AllocateNamespace("starved-rollout")
			require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}))
			const poolName = "gpu-starved-rollout-pool"
			defer cleanupNamespaceAndWaitGPUsFree(t, k8sClient, fixture, namespace, poolName)

			pool := newGPUPool(namespace, poolName, nodeName, 2, 2, int32(freeGPUs), cfg)
			_, err := fixture.CreateSandboxPool(ctx, namespace, pool)
			require.NoError(t, err)
			poolKey := types.NamespacedName{Namespace: namespace, Name: poolName}
			readyCtx, cancelReady := context.WithTimeout(ctx, 3*time.Minute)
			defer cancelReady()
			_, err = fixture.WaitForReadyFastletPods(readyCtx, poolKey, 1)
			require.NoError(t, err)
			_, err = fixture.WaitForPoolCondition(readyCtx, poolKey, apiv1alpha2.PoolConditionRuntimeReady, metav1.ConditionTrue)
			require.NoError(t, err)

			var oldPod corev1.Pod
			require.NoError(t, wait.PollUntilContextTimeout(readyCtx, 250*time.Millisecond, 60*time.Second, true, func(pollCtx context.Context) (bool, error) {
				pods, listErr := listPoolPods(pollCtx, k8sClient, namespace, poolName)
				if listErr != nil || len(pods) != 2 {
					return false, nil
				}
				var readyCount, pendingCount int
				for index := range pods {
					if isPodReady(&pods[index]) {
						oldPod = pods[index]
						readyCount++
					} else if isUnschedulablePending(&pods[index]) {
						pendingCount++
					}
				}
				return readyCount == 1 && pendingCount == 1, nil
			}), "expected 1 Ready Fastlet and 1 Unschedulable Pending Fastlet")
			oldHash := podTemplateHash(&oldPod)
			require.NotEmpty(t, oldHash)

			fastPath, execd := newFastPathAndExecd(t, ctx, namespace)
			held := createReadyGPUSandbox(ctx, t, fastPath, namespace, poolName, "gpu-hold", cfg.image, nil, fastpathv2.FailurePolicy_MANUAL)
			heldName := held.GetSandbox().GetIdentity().GetName()
			initialUUID := probeCUDAAndGPUUUID(ctx, t, execd, namespace, heldName)

			require.NoError(t, updatePool(ctx, k8sClient, poolKey, func(current *apiv1alpha2.SandboxPool) {
				setFastletRolloutEnv(current, "v2")
			}))

			var replacement corev1.Pod
			require.NoError(t, wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 90*time.Second, true, func(pollCtx context.Context) (bool, error) {
				pods, listErr := listPoolPods(pollCtx, k8sClient, namespace, poolName)
				if listErr != nil || len(pods) != 2 {
					return false, nil
				}
				var foundOld bool
				var foundNew corev1.Pod
				for index := range pods {
					pod := pods[index]
					if pod.UID == oldPod.UID {
						foundOld = isPodReady(&pod)
						continue
					}
					if podTemplateHash(&pod) != oldHash && isUnschedulablePending(&pod) {
						foundNew = pod
					}
				}
				if foundOld && foundNew.UID != "" {
					replacement = foundNew
					return true, nil
				}
				return false, nil
			}), "expected Pool to converge to 1 old Ready Fastlet + 1 new-template Pending replacement")

			// Observe across multiple controller reconcile intervals (default 10s).
			observeUntil := time.Now().Add(25 * time.Second)
			for time.Now().Before(observeUntil) {
				pods, listErr := listPoolPods(ctx, k8sClient, namespace, poolName)
				require.NoError(t, listErr)
				require.Len(t, pods, 2, "Pending replacement must not multiply or thrash")
				var sawOld, sawReplacement bool
				for index := range pods {
					pod := &pods[index]
					switch pod.UID {
					case oldPod.UID:
						sawOld = true
						require.True(t, isPodReady(pod), "old Fastlet must stay Ready")
						require.False(t, placement.PodDrainRequested(pod), "old Fastlet must not be drained while poolMin=2 replica is unschedulable")
					case replacement.UID:
						sawReplacement = true
						require.Equal(t, corev1.PodPending, pod.Status.Phase)
					default:
						t.Fatalf("unexpected Pod %s (%s) created during GPU-starved rollout", pod.Name, pod.UID)
					}
				}
				require.True(t, sawOld && sawReplacement)

				var currentSandbox apiv1alpha2.Sandbox
				require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: heldName}, &currentSandbox))
				require.Equal(t, apiv1alpha2.RuntimeReady, currentSandbox.Status.Runtime.State)
				time.Sleep(2 * time.Second)
			}

			// Verify the old Sandbox kept uninterrupted CUDA access throughout.
			afterUUID := probeCUDAAndGPUUUID(ctx, t, execd, namespace, heldName)
			require.Equal(t, initialUUID, afterUUID)
			return ctx
		}).Feature()
	testSuite.Env().Test(t, feature)
}

// TestGPUScaleDownWithPendingReplacement verifies P0 Case 4:
// scaling down from poolMin=2 to 1 with a Pending replacement converges to one
// healthy Fastlet that accepts work; clearing Sandbox demand and scaling to 0
// cancels the Pending replacement and drains the old Fastlet cleanly.
func TestGPUScaleDownWithPendingReplacement(t *testing.T) {
	cfg := requireGPUConfig(t)
	feature := features.New("gpu-scaledown-with-pending-replacement").
		WithLabel("suite", "gpu").WithLabel("tier", "p0").
		Assess("scaling down to 1 leaves a serving Fastlet and scaling to 0 removes Pending and old Pods", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			k8sClient := testSuite.MustKubeClient(t)
			fixture := fixtures.New(k8sClient, fixtures.WithPollInterval(250*time.Millisecond))
			nodeName, freeGPUs := selectGPUNode(ctx, t, k8sClient, cfg.nodeName)

			namespace := testSuite.AllocateNamespace("scaledown")
			require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}))
			const poolName = "gpu-scaledown-pool"
			defer cleanupNamespaceAndWaitGPUsFree(t, k8sClient, fixture, namespace, poolName)

			pool := newGPUPool(namespace, poolName, nodeName, 2, 2, int32(freeGPUs), cfg)
			_, err := fixture.CreateSandboxPool(ctx, namespace, pool)
			require.NoError(t, err)
			poolKey := types.NamespacedName{Namespace: namespace, Name: poolName}
			readyCtx, cancelReady := context.WithTimeout(ctx, 3*time.Minute)
			defer cancelReady()
			_, err = fixture.WaitForReadyFastletPods(readyCtx, poolKey, 1)
			require.NoError(t, err)
			_, err = fixture.WaitForPoolCondition(readyCtx, poolKey, apiv1alpha2.PoolConditionRuntimeReady, metav1.ConditionTrue)
			require.NoError(t, err)

			fastPath, execd := newFastPathAndExecd(t, ctx, namespace)
			kept := createReadyGPUSandbox(ctx, t, fastPath, namespace, poolName, "gpu-keep", cfg.image, nil, fastpathv2.FailurePolicy_MANUAL)
			keptName := kept.GetSandbox().GetIdentity().GetName()

			// Introduce a Pending new-template replacement Pod while poolMin=2.
			pods, err := listPoolPods(ctx, k8sClient, namespace, poolName)
			require.NoError(t, err)
			var oldPod corev1.Pod
			for index := range pods {
				if isPodReady(&pods[index]) {
					oldPod = pods[index]
				}
			}
			require.NotEmpty(t, oldPod.UID)
			oldHash := podTemplateHash(&oldPod)

			require.NoError(t, updatePool(ctx, k8sClient, poolKey, func(current *apiv1alpha2.SandboxPool) {
				setFastletRolloutEnv(current, "v2")
			}))
			require.NoError(t, wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 90*time.Second, true, func(pollCtx context.Context) (bool, error) {
				currentPods, listErr := listPoolPods(pollCtx, k8sClient, namespace, poolName)
				if listErr != nil || len(currentPods) != 2 {
					return false, nil
				}
				for index := range currentPods {
					if currentPods[index].UID != oldPod.UID && podTemplateHash(&currentPods[index]) != oldHash && isUnschedulablePending(&currentPods[index]) {
						return true, nil
					}
				}
				return false, nil
			}), "expected Pending v2 replacement Pod before scale-down")

			// Scale down to 1: once the occupied old Sandbox exits, the Pool must converge to 1 serving Fastlet.
			require.NoError(t, updatePool(ctx, k8sClient, poolKey, func(current *apiv1alpha2.SandboxPool) {
				current.Spec.Capacity.PoolMin = 1
				current.Spec.Capacity.PoolMax = 1
			}))
			deleteSandboxAndWait(ctx, t, k8sClient, fixture, namespace, keptName)

			var servingPod corev1.Pod
			require.NoError(t, wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 3*time.Minute, true, func(pollCtx context.Context) (bool, error) {
				currentPods, listErr := listPoolPods(pollCtx, k8sClient, namespace, poolName)
				if listErr != nil || len(currentPods) != 1 {
					return false, nil
				}
				if !isPodReady(&currentPods[0]) || placement.PodDrainRequested(&currentPods[0]) {
					return false, nil
				}
				servingPod = currentPods[0]
				return true, nil
			}), "expected exactly one Ready non-draining Fastlet after scaling to 1")

			afterScale1 := createReadyGPUSandbox(ctx, t, fastPath, namespace, poolName, "gpu-after-scale1", cfg.image, nil, fastpathv2.FailurePolicy_MANUAL)
			afterScale1Name := afterScale1.GetSandbox().GetIdentity().GetName()
			_ = probeCUDAAndGPUUUID(ctx, t, execd, namespace, afterScale1Name)

			// Trigger another Pending replacement Pod, then clear demand and scale to 0.
			servingHash := podTemplateHash(&servingPod)
			require.NoError(t, updatePool(ctx, k8sClient, poolKey, func(current *apiv1alpha2.SandboxPool) {
				setFastletRolloutEnv(current, "v3")
			}))
			require.NoError(t, wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 90*time.Second, true, func(pollCtx context.Context) (bool, error) {
				currentPods, listErr := listPoolPods(pollCtx, k8sClient, namespace, poolName)
				if listErr != nil {
					return false, nil
				}
				for index := range currentPods {
					if currentPods[index].UID != servingPod.UID && podTemplateHash(&currentPods[index]) != servingHash && isUnschedulablePending(&currentPods[index]) {
						return true, nil
					}
				}
				return false, nil
			}), "expected Pending v3 replacement Pod before scaling to 0")

			deleteSandboxAndWait(ctx, t, k8sClient, fixture, namespace, afterScale1Name)
			require.NoError(t, updatePool(ctx, k8sClient, poolKey, func(current *apiv1alpha2.SandboxPool) {
				current.Spec.Capacity.PoolMin = 0
				current.Spec.Capacity.PoolMax = 0
				current.Spec.Capacity.BufferMin = 0
				current.Spec.Capacity.BufferMax = 0
			}))
			require.NoError(t, waitForPoolPodCount(ctx, k8sClient, namespace, poolName, 0), "expected Pending replacement cancelled and old Fastlet drained to 0 Pods")
			return ctx
		}).Feature()
	testSuite.Env().Test(t, feature)
}

// TestGPURollingUpgradeCompletesOnSingleGPU verifies P0 Case 5:
// on a fully utilized GPU node, a rolling upgrade drains the old Fastlet without
// killing its running Sandbox, and once that Sandbox exits, the replacement
// Fastlet acquires the freed GPU, becomes Ready, and passes CUDA.
func TestGPURollingUpgradeCompletesOnSingleGPU(t *testing.T) {
	cfg := requireGPUConfig(t)
	feature := features.New("gpu-rolling-upgrade-single-gpu").
		WithLabel("suite", "gpu").WithLabel("tier", "p0").
		Assess("rolling upgrade drains old GPU Fastlet and advances replacement to Ready CUDA once old Sandbox exits", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			k8sClient := testSuite.MustKubeClient(t)
			fixture := fixtures.New(k8sClient, fixtures.WithPollInterval(250*time.Millisecond))
			nodeName, freeGPUs := selectGPUNode(ctx, t, k8sClient, cfg.nodeName)

			namespace := testSuite.AllocateNamespace("upgrade")
			require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}))
			const poolName = "gpu-upgrade-pool"
			defer cleanupNamespaceAndWaitGPUsFree(t, k8sClient, fixture, namespace, poolName)

			pool := newGPUPool(namespace, poolName, nodeName, 1, 1, int32(freeGPUs), cfg)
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
			oldPod := pods[0]
			oldHash := podTemplateHash(&oldPod)
			require.NotEmpty(t, oldHash)

			fastPath, execd := newFastPathAndExecd(t, ctx, namespace)
			oldSandbox := createReadyGPUSandbox(ctx, t, fastPath, namespace, poolName, "gpu-old", cfg.image, nil, fastpathv2.FailurePolicy_MANUAL)
			oldSandboxName := oldSandbox.GetSandbox().GetIdentity().GetName()
			oldUUID := probeCUDAAndGPUUUID(ctx, t, execd, namespace, oldSandboxName)

			require.NoError(t, updatePool(ctx, k8sClient, poolKey, func(current *apiv1alpha2.SandboxPool) {
				setFastletRolloutEnv(current, "v2")
			}))

			var surgePod corev1.Pod
			require.NoError(t, wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 90*time.Second, true, func(pollCtx context.Context) (bool, error) {
				currentPods, listErr := listPoolPods(pollCtx, k8sClient, namespace, poolName)
				if listErr != nil || len(currentPods) != 2 {
					return false, nil
				}
				var oldDraining bool
				var pendingSurge corev1.Pod
				for index := range currentPods {
					pod := currentPods[index]
					if pod.UID == oldPod.UID {
						oldDraining = placement.PodDrainRequested(&pod) &&
							pod.Annotations[placement.AnnotationDrainReason] == placement.DrainReasonPlannedUpgrade
						continue
					}
					if podTemplateHash(&pod) != oldHash && isUnschedulablePending(&pod) {
						pendingSurge = pod
					}
				}
				if oldDraining && pendingSurge.UID != "" {
					surgePod = pendingSurge
					return true, nil
				}
				return false, nil
			}), "expected old GPU Fastlet to start planned-upgrade drain once surge Pod is GPU-blocked")

			// The running Sandbox on the draining Fastlet must remain healthy until it exits.
			stdout, stderr, exitCode, execErr := runExecdCommand(ctx, execd, namespace, oldSandboxName, "printf still-alive")
			require.NoError(t, execErr, "stderr=%q", stderr)
			require.Equal(t, 0, exitCode)
			require.Equal(t, "still-alive", stdout)

			// Deleting the old Sandbox simulates normal exit and lets the drained Fastlet release its GPU.
			deleteSandboxAndWait(ctx, t, k8sClient, fixture, namespace, oldSandboxName)

			var replacement corev1.Pod
			require.NoError(t, wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 3*time.Minute, true, func(pollCtx context.Context) (bool, error) {
				currentPods, listErr := listPoolPods(pollCtx, k8sClient, namespace, poolName)
				if listErr != nil || len(currentPods) != 1 {
					return false, nil
				}
				pod := currentPods[0]
				if pod.UID == oldPod.UID || podTemplateHash(&pod) == oldHash || !isPodReady(&pod) {
					return false, nil
				}
				replacement = pod
				return true, nil
			}), "expected replacement Fastlet %s to acquire freed GPU and become Ready", surgePod.Name)
			require.Equal(t, surgePod.UID, replacement.UID)

			newSandbox := createReadyGPUSandbox(ctx, t, fastPath, namespace, poolName, "gpu-new", cfg.image, nil, fastpathv2.FailurePolicy_MANUAL)
			newSandboxName := newSandbox.GetSandbox().GetIdentity().GetName()
			placed, err := fixture.WaitForSandbox(ctx, types.NamespacedName{Namespace: namespace, Name: newSandboxName}, func(sandbox *apiv1alpha2.Sandbox) bool {
				return sandbox.Status.Placement.FastletPodUID != ""
			})
			require.NoError(t, err)
			require.Equal(t, replacement.UID, placed.Status.Placement.FastletPodUID)
			newUUID := probeCUDAAndGPUUUID(ctx, t, execd, namespace, newSandboxName)
			if freeGPUs == 1 {
				require.Equal(t, oldUUID, newUUID)
			}
			return ctx
		}).Feature()
	testSuite.Env().Test(t, feature)
}

// TestGPUTaskExitPreservesFailedRecordAndReusesDevice verifies P0 Case 6:
// when a running GPU Sandbox task exits unexpectedly, Controller observes Failed,
// the failed record remains visible while Fastlet reclaims the GPU, and a new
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

// TestGPUPlacementConstraintBlocksDrainAndKeepsOldFastlet verifies P1 Case 7:
// when a replacement GPU Fastlet is blocked by a node selector or an existing
// Pod's required podAntiAffinity, Controller does not drain the old Fastlet and
// the old Fastlet continues accepting new GPU Sandboxes.
func TestGPUPlacementConstraintBlocksDrainAndKeepsOldFastlet(t *testing.T) {
	cfg := requireGPUConfig(t)
	feature := features.New("gpu-placement-constraint-blocks-drain").
		WithLabel("suite", "gpu").WithLabel("tier", "p1").
		Assess("unsatisfiable nodeSelector or required podAntiAffinity keeps old GPU Fastlet serving", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			k8sClient := testSuite.MustKubeClient(t)
			fixture := fixtures.New(k8sClient, fixtures.WithPollInterval(250*time.Millisecond))
			nodeName, freeGPUs := selectGPUNode(ctx, t, k8sClient, cfg.nodeName)

			namespace := testSuite.AllocateNamespace("placement-block")
			require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}))
			const poolName = "gpu-placement-block-pool"
			defer cleanupNamespaceAndWaitGPUsFree(t, k8sClient, fixture, namespace, poolName)

			pool := newGPUPool(namespace, poolName, nodeName, 1, 1, int32(freeGPUs), cfg)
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
			oldPod := pods[0]
			oldHash := podTemplateHash(&oldPod)
			fastPath, execd := newFastPathAndExecd(t, ctx, namespace)

			assertOldFastletKeepsServing := func(phaseName, sandboxID string, matchReplacement func(*corev1.Pod) bool) {
				t.Helper()
				require.NoError(t, wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 90*time.Second, true, func(pollCtx context.Context) (bool, error) {
					currentPods, listErr := listPoolPods(pollCtx, k8sClient, namespace, poolName)
					if listErr != nil {
						return false, nil
					}
					for index := range currentPods {
						pod := &currentPods[index]
						if pod.UID != oldPod.UID && podTemplateHash(pod) != oldHash && isUnschedulablePending(pod) && matchReplacement(pod) {
							return true, nil
						}
					}
					return false, nil
				}), "%s: expected an Unschedulable replacement Pod", phaseName)

				observeUntil := time.Now().Add(15 * time.Second)
				for time.Now().Before(observeUntil) {
					var currentOld corev1.Pod
					require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: oldPod.Name}, &currentOld))
					require.False(t, placement.PodDrainRequested(&currentOld), "%s: old Fastlet must not be drained when replacement cannot schedule on its node", phaseName)
					require.True(t, isPodReady(&currentOld))
					time.Sleep(2 * time.Second)
				}

				created := createReadyGPUSandbox(ctx, t, fastPath, namespace, poolName, sandboxID, cfg.image, nil, fastpathv2.FailurePolicy_MANUAL)
				createdName := created.GetSandbox().GetIdentity().GetName()
				placed, waitErr := fixture.WaitForSandbox(ctx, types.NamespacedName{Namespace: namespace, Name: createdName}, func(sandbox *apiv1alpha2.Sandbox) bool {
					return sandbox.Status.Placement.FastletPodUID != ""
				})
				require.NoError(t, waitErr)
				require.Equal(t, oldPod.UID, placed.Status.Placement.FastletPodUID, "%s: old Fastlet must continue admitting new Sandboxes", phaseName)
				_ = probeCUDAAndGPUUUID(ctx, t, execd, namespace, createdName)
				deleteSandboxAndWait(ctx, t, k8sClient, fixture, namespace, createdName)
			}

			// Phase A: unsatisfiable nodeSelector on the replacement template.
			require.NoError(t, updatePool(ctx, k8sClient, poolKey, func(current *apiv1alpha2.SandboxPool) {
				if current.Spec.FastletTemplate.Spec.NodeSelector == nil {
					current.Spec.FastletTemplate.Spec.NodeSelector = map[string]string{}
				}
				current.Spec.FastletTemplate.Spec.NodeSelector["fast-sandbox.io/e2e-unsatisfiable"] = "true"
			}))
			assertOldFastletKeepsServing("nodeSelector", "gpu-blocked-selector", func(pod *corev1.Pod) bool {
				return pod.Spec.NodeSelector["fast-sandbox.io/e2e-unsatisfiable"] == "true"
			})

			// Phase B: existing Pod on the same node declares required podAntiAffinity against the replacement label.
			const antiAffinityKey = "fast-sandbox.io/e2e-anti-affinity"
			const antiAffinityVal = "blocked"
			blocker := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "gpu-anti-affinity-blocker", Namespace: namespace},
				Spec: corev1.PodSpec{
					NodeSelector:  map[string]string{"kubernetes.io/hostname": nodeName},
					RestartPolicy: corev1.RestartPolicyNever,
					Affinity: &corev1.Affinity{
						PodAntiAffinity: &corev1.PodAntiAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
								TopologyKey:   "kubernetes.io/hostname",
								LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{antiAffinityKey: antiAffinityVal}},
							}},
						},
					},
					Containers: []corev1.Container{{
						Name:    "blocker",
						Image:   cfg.blockerImage,
						Command: []string{"/bin/sleep", "3600"},
					}},
				},
			}
			require.NoError(t, k8sClient.Create(ctx, blocker))
			defer func() {
				if delErr := k8sClient.Delete(context.Background(), blocker); delErr != nil && !apierrors.IsNotFound(delErr) && !strings.Contains(delErr.Error(), "not found") {
					t.Logf("cleanup blocker Pod: %v", delErr)
				}
			}()
			require.NoError(t, wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 90*time.Second, true, func(pollCtx context.Context) (bool, error) {
				var current corev1.Pod
				if getErr := k8sClient.Get(pollCtx, types.NamespacedName{Namespace: namespace, Name: blocker.Name}, &current); getErr != nil {
					return false, nil
				}
				return current.Status.Phase == corev1.PodRunning && current.Spec.NodeName == nodeName, nil
			}), "wait for podAntiAffinity blocker Pod on %s", nodeName)

			require.NoError(t, updatePool(ctx, k8sClient, poolKey, func(current *apiv1alpha2.SandboxPool) {
				delete(current.Spec.FastletTemplate.Spec.NodeSelector, "fast-sandbox.io/e2e-unsatisfiable")
				if current.Spec.FastletTemplate.Labels == nil {
					current.Spec.FastletTemplate.Labels = map[string]string{}
				}
				current.Spec.FastletTemplate.Labels[antiAffinityKey] = antiAffinityVal
			}))
			assertOldFastletKeepsServing("podAntiAffinity", "gpu-blocked-anti-affinity", func(pod *corev1.Pod) bool {
				return pod.Labels[antiAffinityKey] == antiAffinityVal && pod.Spec.NodeSelector["fast-sandbox.io/e2e-unsatisfiable"] == ""
			})
			return ctx
		}).Feature()
	testSuite.Env().Test(t, feature)
}
