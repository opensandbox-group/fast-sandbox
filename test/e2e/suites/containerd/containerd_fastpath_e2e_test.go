package containerd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os/exec"
	"strings"
	"testing"
	"time"

	opensandbox "github.com/alibaba/OpenSandbox/sdks/sandbox/go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	dataplane "fast-sandbox/internal/dataplane/contract"
	"fast-sandbox/pkg/sandboxclient"
	e2eenv "fast-sandbox/test/e2e/env"
	"fast-sandbox/test/e2e/support/fixtures"
	"fast-sandbox/test/e2e/support/suiteenv"
)

const (
	containerdTestImage = "docker.io/library/alpine:latest"
	httpTestPort        = 8080
)

func TestContainerdFastPathFullLifecycleAndFencing(t *testing.T) {
	suiteenv.RequireBasic(t)

	feature := features.New("containerd-fastpath-full-lifecycle").
		WithLabel("suite", "containerd").
		WithLabel("tier", "e2e").
		Assess("exercises full containerd lifecycle, data plane, fencing, and capability bounds through FastPath", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			k8sClient := testSuite.MustKubeClient(t)
			fixture := fixtures.New(k8sClient, fixtures.WithPollInterval(250*time.Millisecond))
			namespace := testSuite.AllocateNamespace("containerd-fp")
			createNamespace(ctx, t, k8sClient, namespace)
			defer suiteenv.DeleteNamespace(context.Background(), t, k8sClient, namespace)

			pool := containerdResourceAwarePool(namespace, "containerd-fp-pool")
			if _, err := fixture.CreateSandboxPool(ctx, namespace, pool); err != nil {
				t.Fatalf("create containerd ResourceAware Pool: %v", err)
			}
			poolWaitCtx, cancelPool := context.WithTimeout(ctx, 3*time.Minute)
			defer cancelPool()
			if _, err := fixture.WaitForReadyFastletPods(poolWaitCtx, types.NamespacedName{Namespace: namespace, Name: pool.Name}, 1); err != nil {
				t.Fatalf("wait for ready Fastlet Pod: %v", err)
			}

			fastPath, closeFastPath := dialFastPath(ctx, t)
			defer closeFastPath()
			proxyBase, closeProxy := startSandboxProxy(ctx, t)
			defer closeProxy()

			waitForPoolWarmImageViaFastPath(ctx, t, fastPath, namespace, pool.Name, containerdTestImage)
			listPoolsResp, err := fastPath.ListPools(ctx, &fastpathv2.ListPoolsRequest{Namespace: namespace})
			if err != nil {
				t.Fatalf("ListPools: %v", err)
			}
			foundPool := false
			for _, item := range listPoolsResp.GetItems() {
				if item.GetName() == pool.Name {
					foundPool = true
					if item.GetRuntime() != string(apiv1alpha2.RuntimeContainer) {
						t.Fatalf("ListPools runtime = %q, want %q", item.GetRuntime(), apiv1alpha2.RuntimeContainer)
					}
				}
			}
			if !foundPool {
				t.Fatalf("ListPools did not include %s/%s", namespace, pool.Name)
			}

			reqID := namespace + "-primary"
			createReq := &fastpathv2.CreateSandboxRequest{
				RequestId:  reqID,
				Namespace:  namespace,
				PoolRef:    pool.Name,
				Image:      containerdTestImage,
				Command:    []string{"/bin/sh", "-c", httpServerCommand("containerd-v1", httpTestPort)},
				Envs:       map[string]string{"FSB_E2E_ENV": "fastpath-containerd"},
				WorkingDir: "/tmp",
				Metadata:   map[string]string{"suite": "containerd", "tier": "fastpath"},
				Completion: fastpathv2.CreateCompletion_CREATE_COMPLETION_READY,
				Resources: &fastpathv2.SandboxResourceRequirements{
					Limits: &fastpathv2.ComputeResourceProfile{Cpu: "200m", Memory: "128Mi"},
				},
			}
			createdResp := createSandboxWhenFastletEligible(ctx, t, fastPath, createReq)
			sbInfo := createdResp.GetSandbox()
			sbName := sbInfo.GetIdentity().GetName()
			sbUID := sbInfo.GetIdentity().GetUid()
			if sbName == "" || sbUID == "" {
				t.Fatalf("CreateSandbox returned empty identity: %+v", sbInfo)
			}
			if !sbInfo.GetReady() || sbInfo.GetRuntime().GetState() != fastpathv2.RuntimeState_RUNTIME_STATE_READY {
				t.Fatalf("CreateSandbox CREATE_COMPLETION_READY returned non-ready sandbox: %+v", sbInfo)
			}

			replayCtx, cancelReplay := context.WithTimeout(ctx, 30*time.Second)
			replayResp, err := fastPath.CreateSandbox(replayCtx, createReq)
			cancelReplay()
			if err != nil {
				t.Fatalf("idempotent CreateSandbox replay: %v", err)
			}
			if replayResp.GetSandbox().GetIdentity().GetUid() != sbUID {
				t.Fatalf("idempotent replay UID=%q, want %q", replayResp.GetSandbox().GetIdentity().GetUid(), sbUID)
			}
			conflictReq := &fastpathv2.CreateSandboxRequest{
				RequestId: reqID, Namespace: namespace, PoolRef: pool.Name,
				Image: "docker.io/library/busybox:latest", Command: []string{"/bin/sleep", "60"},
			}
			_, err = fastPath.CreateSandbox(ctx, conflictReq)
			assertGRPCCode(t, "CreateSandbox with conflicting request_id", err, codes.AlreadyExists)

			assigned := waitForSandboxReadyCR(ctx, t, fixture, namespace, sbName)
			nodeName := fastletNodeName(ctx, t, k8sClient, namespace, assigned.Status.Placement.FastletName)
			initialPID := assertContainerdTaskAndCgroupLimits(ctx, t, nodeName, sbUID, "20000 100000", "134217728", "128")
			t.Logf("verified real containerd task pid=%s and cgroup limits on node %s", initialPID, nodeName)

			getResp, err := fastPath.GetSandbox(ctx, &fastpathv2.GetSandboxRequest{
				Sandbox: &fastpathv2.SandboxReference{
					NamespacedName: &fastpathv2.NamespacedName{Namespace: namespace, Name: sbName},
					ExpectedUid:    sbUID,
				},
			})
			if err != nil {
				t.Fatalf("GetSandbox: %v", err)
			}
			if getResp.GetSandbox().GetRuntime().GetState() != fastpathv2.RuntimeState_RUNTIME_STATE_READY {
				t.Fatalf("GetSandbox state=%v, want READY", getResp.GetSandbox().GetRuntime().GetState())
			}
			_, err = fastPath.GetSandbox(ctx, &fastpathv2.GetSandboxRequest{
				Sandbox: &fastpathv2.SandboxReference{
					NamespacedName: &fastpathv2.NamespacedName{Namespace: namespace, Name: sbName},
					ExpectedUid:    "00000000-0000-0000-0000-000000000000",
				},
			})
			assertGRPCCode(t, "GetSandbox with mismatched expected_uid", err, codes.Aborted)

			listResp, err := fastPath.ListSandboxes(ctx, &fastpathv2.ListSandboxesRequest{
				Namespace: namespace, Metadata: map[string]string{"suite": "containerd", "tier": "fastpath"},
			})
			if err != nil {
				t.Fatalf("ListSandboxes: %v", err)
			}
			if len(listResp.GetItems()) != 1 || listResp.GetItems()[0].GetIdentity().GetUid() != sbUID {
				t.Fatalf("ListSandboxes filtered mismatch: %+v", listResp.GetItems())
			}
			emptyList, err := fastPath.ListSandboxes(ctx, &fastpathv2.ListSandboxesRequest{
				Namespace: namespace, Metadata: map[string]string{"suite": "nonexistent"},
			})
			if err != nil {
				t.Fatalf("ListSandboxes empty filter: %v", err)
			}
			if len(emptyList.GetItems()) != 0 {
				t.Fatalf("expected 0 sandboxes for unmatched metadata filter, got %d", len(emptyList.GetItems()))
			}

			diagResp, err := fastPath.GetSandboxDiagnostics(ctx, &fastpathv2.SandboxDiagnosticsRequest{
				Namespace: namespace, SandboxName: sbName, Limit: 20,
			})
			if err != nil {
				t.Fatalf("GetSandboxDiagnostics: %v", err)
			}
			if !diagResp.GetFastletReachable() || diagResp.GetRuntimeInstanceId() == "" {
				t.Fatalf("unexpected diagnostics: reachable=%v runtimeInstanceID=%q err=%q",
					diagResp.GetFastletReachable(), diagResp.GetRuntimeInstanceId(), diagResp.GetFastletError())
			}

			portAccess := resolvePortEndpoint(ctx, t, fastPath, namespace, sbName, sbUID, httpTestPort)
			assertProxyGET(ctx, t, proxyBase, portAccess, "/", "containerd-v1|fastpath-containerd|/tmp")
			assertProxyMissingHeadersRejected(ctx, t, proxyBase, portAccess)
			assertExecdWorkloadAndFiles(ctx, t, fastPath, proxyBase, namespace, sbName, "execd-ok|dns-ok")

			assertUnsupportedContainerdOpsRejected(ctx, t, fastPath, namespace, sbName, sbUID)
			assertProxyGET(ctx, t, proxyBase, portAccess, "/", "containerd-v1|fastpath-containerd|/tmp")

			// Re-read current generation after the rejected PauseSandbox, which
			// currently persists and rolls back spec.state (incrementing metadata.generation).
			preUpdateResp, err := fastPath.GetSandbox(ctx, &fastpathv2.GetSandboxRequest{
				Sandbox: &fastpathv2.SandboxReference{
					NamespacedName: &fastpathv2.NamespacedName{Namespace: namespace, Name: sbName},
					ExpectedUid:    sbUID,
				},
			})
			if err != nil {
				t.Fatalf("GetSandbox before UpdateSandbox: %v", err)
			}
			_, err = fastPath.UpdateSandbox(ctx, &fastpathv2.UpdateSandboxRequest{
				Sandbox: &fastpathv2.SandboxReference{
					NamespacedName: &fastpathv2.NamespacedName{Namespace: namespace, Name: sbName},
					ExpectedUid:    sbUID,
				},
				ExpectedGeneration: preUpdateResp.GetGeneration() + 99,
				MetadataUpsert:     map[string]string{"should": "fail"},
			})
			assertGRPCCode(t, "UpdateSandbox with stale expected_generation", err, codes.Aborted)

			metaUpdateResp, err := fastPath.UpdateSandbox(ctx, &fastpathv2.UpdateSandboxRequest{
				Sandbox: &fastpathv2.SandboxReference{
					NamespacedName: &fastpathv2.NamespacedName{Namespace: namespace, Name: sbName},
					ExpectedUid:    sbUID,
				},
				ExpectedGeneration: preUpdateResp.GetGeneration(),
				MetadataUpsert:     map[string]string{"updated": "yes"},
				MetadataDeleteKeys: []string{"tier"},
			})
			if err != nil {
				t.Fatalf("UpdateSandbox metadata: %v", err)
			}
			if metaUpdateResp.GetCommittedGeneration() != preUpdateResp.GetGeneration() {
				t.Fatalf("metadata-only UpdateSandbox committed generation = %d, want %d", metaUpdateResp.GetCommittedGeneration(), preUpdateResp.GetGeneration())
			}
			// Unpaginated ListSandboxes reads from RouteCache, which observes the
			// direct Kubernetes UpdateSandbox write asynchronously.
			waitForCondition(t, 30*time.Second, "RouteCache reflects updated and deleted metadata", func() (bool, error) {
				updatedList, listErr := fastPath.ListSandboxes(ctx, &fastpathv2.ListSandboxesRequest{
					Namespace: namespace, Metadata: map[string]string{"suite": "containerd", "updated": "yes"},
				})
				if listErr != nil {
					return false, listErr
				}
				if len(updatedList.GetItems()) != 1 || updatedList.GetItems()[0].GetIdentity().GetUid() != sbUID {
					return false, fmt.Errorf("updated metadata filter returned %d item(s)", len(updatedList.GetItems()))
				}
				deletedKeyList, listErr := fastPath.ListSandboxes(ctx, &fastpathv2.ListSandboxesRequest{
					Namespace: namespace, Metadata: map[string]string{"tier": "fastpath"},
				})
				if listErr != nil {
					return false, listErr
				}
				if len(deletedKeyList.GetItems()) != 0 {
					return false, fmt.Errorf("deleted metadata key filter still returned %d item(s)", len(deletedKeyList.GetItems()))
				}
				return true, nil
			})

			oldRouteGen := portAccess.GetRouteGeneration()
			resetTime := time.Now().UTC().Format(time.RFC3339Nano)
			if _, err := fastPath.UpdateSandbox(ctx, &fastpathv2.UpdateSandboxRequest{
				Sandbox: &fastpathv2.SandboxReference{
					NamespacedName: &fastpathv2.NamespacedName{Namespace: namespace, Name: sbName},
					ExpectedUid:    sbUID,
				},
				Update: &fastpathv2.UpdateSandboxRequest_ResetRevision{ResetRevision: resetTime},
			}); err != nil {
				t.Fatalf("UpdateSandbox ResetRevision: %v", err)
			}

			var newAccess *fastpathv2.ResolveEndpointResponse
			waitForCondition(t, 2*time.Minute, "new route generation after ResetRevision", func() (bool, error) {
				resp, resolveErr := fastPath.ResolveEndpoint(ctx, &fastpathv2.ResolveEndpointRequest{
					Sandbox: &fastpathv2.SandboxReference{
						NamespacedName: &fastpathv2.NamespacedName{Namespace: namespace, Name: sbName},
						ExpectedUid:    sbUID,
					},
					Target: &fastpathv2.EndpointTarget{Target: &fastpathv2.EndpointTarget_Port{Port: httpTestPort}},
				})
				if resolveErr != nil {
					return false, resolveErr
				}
				if resp.GetRouteGeneration() <= oldRouteGen {
					return false, nil
				}
				newAccess = resp
				return true, nil
			})
			resetPID := assertContainerdTaskRunning(ctx, t, nodeName, sbUID)
			if resetPID == initialPID {
				t.Fatalf("expected ResetRevision to replace containerd task PID, still %s", resetPID)
			}
			// Prove the replacement route serves traffic first so stale-credential
			// rejection cannot be masked by a transient 502/503 during reset convergence.
			assertProxyGET(ctx, t, proxyBase, newAccess, "/", "containerd-v1|fastpath-containerd|/tmp")
			assertProxyCredentialRejected(ctx, t, proxyBase, portAccess)
			assertExecdWorkloadAndFiles(ctx, t, fastPath, proxyBase, namespace, sbName, "execd-ok|dns-ok")

			_, err = fastPath.DeleteSandbox(ctx, &fastpathv2.DeleteRequest{
				Sandbox: &fastpathv2.SandboxReference{
					NamespacedName: &fastpathv2.NamespacedName{Namespace: namespace, Name: sbName},
					ExpectedUid:    "00000000-0000-0000-0000-000000000000",
				},
			})
			assertGRPCCode(t, "DeleteSandbox with mismatched expected_uid", err, codes.Aborted)
			assertContainerdTaskRunning(ctx, t, nodeName, sbUID)

			if _, err := fastPath.DeleteSandbox(ctx, &fastpathv2.DeleteRequest{
				Sandbox: &fastpathv2.SandboxReference{
					NamespacedName: &fastpathv2.NamespacedName{Namespace: namespace, Name: sbName},
					ExpectedUid:    sbUID,
				},
			}); err != nil {
				t.Fatalf("DeleteSandbox: %v", err)
			}
			waitForSandboxDeletedViaFastPath(ctx, t, fastPath, namespace, sbName)
			assertProxyRouteDeleted(ctx, t, proxyBase, newAccess)
			assertContainerdAbsent(ctx, t, nodeName, sbUID)

			return ctx
		}).
		Feature()

	testSuite.Env().Test(t, feature)
}

func TestContainerdFastPathRestartRecoveryAndForceKill(t *testing.T) {
	suiteenv.RequireBasic(t)

	feature := features.New("containerd-fastpath-restart-and-force-kill").
		WithLabel("suite", "containerd").
		WithLabel("tier", "e2e").
		Assess("containerd sandboxes survive Fastlet restart and converge on SIGKILL delete via FastPath", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			k8sClient := testSuite.MustKubeClient(t)
			fixture := fixtures.New(k8sClient, fixtures.WithPollInterval(250*time.Millisecond))
			namespace := testSuite.AllocateNamespace("containerd-rec")
			createNamespace(ctx, t, k8sClient, namespace)
			defer suiteenv.DeleteNamespace(context.Background(), t, k8sClient, namespace)

			pool := containerdResourceAwarePool(namespace, "containerd-rec-pool")
			if _, err := fixture.CreateSandboxPool(ctx, namespace, pool); err != nil {
				t.Fatalf("create recovery Pool: %v", err)
			}
			poolWaitCtx, cancelPool := context.WithTimeout(ctx, 3*time.Minute)
			defer cancelPool()
			if _, err := fixture.WaitForReadyFastletPods(poolWaitCtx, types.NamespacedName{Namespace: namespace, Name: pool.Name}, 1); err != nil {
				t.Fatalf("wait for ready Fastlet Pod: %v", err)
			}

			fastPath, closeFastPath := dialFastPath(ctx, t)
			defer closeFastPath()
			proxyBase, closeProxy := startSandboxProxy(ctx, t)
			defer closeProxy()

			createdResp := createSandboxWhenFastletEligible(ctx, t, fastPath, &fastpathv2.CreateSandboxRequest{
				RequestId:  namespace + "-survive",
				Namespace:  namespace,
				PoolRef:    pool.Name,
				Image:      containerdTestImage,
				Command:    []string{"/bin/sh", "-c", httpServerCommand("survive-restart", httpTestPort)},
				Completion: fastpathv2.CreateCompletion_CREATE_COMPLETION_READY,
			})
			surviveName := createdResp.GetSandbox().GetIdentity().GetName()
			surviveUID := createdResp.GetSandbox().GetIdentity().GetUid()
			assigned := waitForSandboxReadyCR(ctx, t, fixture, namespace, surviveName)
			fastletPodName := assigned.Status.Placement.FastletName
			fastletPodUID := string(assigned.Status.Placement.FastletPodUID)
			nodeName := fastletNodeName(ctx, t, k8sClient, namespace, fastletPodName)

			beforePID := assertContainerdTaskRunning(ctx, t, nodeName, surviveUID)
			beforeAccess := resolvePortEndpoint(ctx, t, fastPath, namespace, surviveName, surviveUID, httpTestPort)
			assertProxyGET(ctx, t, proxyBase, beforeAccess, "/", "survive-restart")

			initialRestarts := fastletContainerRestartCount(ctx, t, k8sClient, namespace, fastletPodName)
			_, _ = runKubectl(ctx, "exec", "-n", namespace, fastletPodName, "-c", "fastlet", "--", "kill", "1")
			waitForFastletContainerRestart(ctx, t, k8sClient, namespace, fastletPodName, fastletPodUID, initialRestarts)

			afterPID := assertContainerdTaskRunning(ctx, t, nodeName, surviveUID)
			if afterPID != beforePID {
				t.Fatalf("containerd task PID changed across Fastlet restart: before=%s after=%s", beforePID, afterPID)
			}
			afterAccess := resolvePortEndpoint(ctx, t, fastPath, namespace, surviveName, surviveUID, httpTestPort)
			assertProxyGET(ctx, t, proxyBase, afterAccess, "/", "survive-restart")
			assertExecdCommandOutput(ctx, t, fastPath, proxyBase, namespace, surviveName, "printf survived-execd", "survived-execd")

			if _, err := fastPath.DeleteSandbox(ctx, &fastpathv2.DeleteRequest{
				Sandbox: &fastpathv2.SandboxReference{
					NamespacedName: &fastpathv2.NamespacedName{Namespace: namespace, Name: surviveName},
					ExpectedUid:    surviveUID,
				},
			}); err != nil {
				t.Fatalf("DeleteSandbox survive: %v", err)
			}
			waitForSandboxDeletedViaFastPath(ctx, t, fastPath, namespace, surviveName)
			assertContainerdAbsent(ctx, t, nodeName, surviveUID)

			// Use a pool without InfraComponents so the TERM-ignoring shell runs
			// directly as container PID 1 instead of under sandbox-init (which would
			// kill children after 5s before containerd's 10s waitStopTimeout fires).
			unwrappedPool := containerdUnwrappedPool(namespace, "containerd-sigkill-pool")
			if _, err := fixture.CreateSandboxPool(ctx, namespace, unwrappedPool); err != nil {
				t.Fatalf("create unwrapped Pool: %v", err)
			}
			unwrappedWaitCtx, cancelUnwrapped := context.WithTimeout(ctx, 3*time.Minute)
			defer cancelUnwrapped()
			if _, err := fixture.WaitForReadyFastletPods(unwrappedWaitCtx, types.NamespacedName{Namespace: namespace, Name: unwrappedPool.Name}, 1); err != nil {
				t.Fatalf("wait for unwrapped Fastlet Pod: %v", err)
			}

			trapResp := createSandboxWhenFastletEligible(ctx, t, fastPath, &fastpathv2.CreateSandboxRequest{
				RequestId:  namespace + "-sigkill",
				Namespace:  namespace,
				PoolRef:    unwrappedPool.Name,
				Image:      containerdTestImage,
				Command:    []string{"/bin/sh", "-c", "trap '' TERM; printf 'TRAP_READY\\n'; while true; do sleep 1; done"},
				Completion: fastpathv2.CreateCompletion_CREATE_COMPLETION_RUNTIME_READY,
			})
			trapName := trapResp.GetSandbox().GetIdentity().GetName()
			trapUID := trapResp.GetSandbox().GetIdentity().GetUid()
			trapCR := waitForSandboxRuntimeReadyCR(ctx, t, fixture, namespace, trapName)
			trapFastletPod := trapCR.Status.Placement.FastletName
			trapNode := fastletNodeName(ctx, t, k8sClient, namespace, trapFastletPod)
			waitForFastletSandboxLog(ctx, t, namespace, trapFastletPod, trapUID, "TRAP_READY")
			assertContainerdTaskRunning(ctx, t, trapNode, trapUID)

			deleteStarted := time.Now()
			if _, err := fastPath.DeleteSandbox(ctx, &fastpathv2.DeleteRequest{
				Sandbox: &fastpathv2.SandboxReference{
					NamespacedName: &fastpathv2.NamespacedName{Namespace: namespace, Name: trapName},
					ExpectedUid:    trapUID,
				},
			}); err != nil {
				t.Fatalf("DeleteSandbox sigkill: %v", err)
			}
			waitForSandboxDeletedViaFastPath(ctx, t, fastPath, namespace, trapName)
			if elapsed := time.Since(deleteStarted); elapsed < 9*time.Second {
				t.Fatalf("DeleteSandbox completed in %v, expected containerd 10s waitStopTimeout before SIGKILL escalation", elapsed)
			}
			assertContainerdAbsent(ctx, t, trapNode, trapUID)

			return ctx
		}).
		Feature()

	testSuite.Env().Test(t, feature)
}

func containerdUnwrappedPool(namespace, name string) *apiv1alpha2.SandboxPool {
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
			Capacity:           apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 1},
			MaxSandboxesPerPod: 2,
			Runtime:            apiv1alpha2.RuntimeContainer,
			SandboxResources:   suiteenv.SmallSandboxResourceProfile(),
			FastletTemplate: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:            "fastlet",
						Image:           suiteenv.FastletImage(),
						ImagePullPolicy: corev1.PullIfNotPresent,
					}},
				},
			},
		},
	}
}

func containerdResourceAwarePool(namespace, name string) *apiv1alpha2.SandboxPool {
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
			Capacity:           apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 1},
			MaxSandboxesPerPod: 2,
			Runtime:            apiv1alpha2.RuntimeContainer,
			WarmImages:         []string{containerdTestImage},
			InfraComponents:    []apiv1alpha2.InfraComponent{fixtures.OpenSandboxExecdComponent()},
			SandboxResources: apiv1alpha2.NewResourceAwareSandboxResourceProfile(
				resource.MustParse("500m"), resource.MustParse("256Mi"),
				resource.MustParse("2"), resource.MustParse("1.5"), 128,
			),
			FastletTemplate: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:            "fastlet",
						Image:           suiteenv.FastletImage(),
						ImagePullPolicy: corev1.PullIfNotPresent,
					}},
				},
			},
		},
	}
}

func createNamespace(ctx context.Context, t *testing.T, k8sClient client.Client, name string) {
	t.Helper()
	if err := k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}); err != nil {
		t.Fatalf("create namespace %s: %v", name, err)
	}
}

func dialFastPath(ctx context.Context, t *testing.T) (fastpathv2.FastPathServiceClient, func()) {
	t.Helper()
	grpcEndpoint, forward, err := e2eenv.StartControllerPortForward(ctx, testSuite.ControllerNamespace())
	if err != nil {
		t.Fatalf("start FastPath port-forward: %v", err)
	}
	dialCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	conn, err := grpc.DialContext(dialCtx, grpcEndpoint, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		_ = forward.Cleanup()
		t.Fatalf("dial FastPath %s: %v", grpcEndpoint, err)
	}
	return fastpathv2.NewFastPathServiceClient(conn), func() {
		_ = conn.Close()
		_ = forward.Cleanup()
	}
}

func startSandboxProxy(ctx context.Context, t *testing.T) (string, func()) {
	t.Helper()
	proxyBase, forward, err := e2eenv.StartSandboxProxyPortForward(ctx, testSuite.ControllerNamespace())
	if err != nil {
		t.Fatalf("start Sandbox Proxy port-forward: %v", err)
	}
	return proxyBase, func() {
		_ = forward.Cleanup()
	}
}

func createSandboxWhenFastletEligible(
	ctx context.Context,
	t *testing.T,
	fastPath fastpathv2.FastPathServiceClient,
	req *fastpathv2.CreateSandboxRequest,
) *fastpathv2.CreateSandboxResponse {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		callCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
		resp, err := fastPath.CreateSandbox(callCtx, req)
		cancel()
		if err == nil {
			return resp
		}
		if status.Code(err) != codes.ResourceExhausted && status.Code(err) != codes.Unavailable {
			t.Fatalf("CreateSandbox %s: %v", req.GetRequestId(), err)
		}
		lastErr = err
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("CreateSandbox %s never observed an eligible Fastlet: %v", req.GetRequestId(), lastErr)
	return nil
}

func httpServerCommand(body string, port int) string {
	return fmt.Sprintf(
		`PAYLOAD="%s|${FSB_E2E_ENV:-}|$(pwd)"; printf '%%s\n' '#!/bin/sh' "printf 'HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n%%s\n' \"$PAYLOAD\"" > /serve.sh; chmod +x /serve.sh; exec nc -lk -p %d -e /serve.sh`,
		body, port,
	)
}

func waitForPoolWarmImageViaFastPath(ctx context.Context, t *testing.T, fastPath fastpathv2.FastPathServiceClient, namespace, poolName, image string) {
	t.Helper()
	waitForCondition(t, 2*time.Minute, fmt.Sprintf("FastPath GetPool %s/%s warm image cached", namespace, poolName), func() (bool, error) {
		poolInfo, err := fastPath.GetPool(ctx, &fastpathv2.GetPoolRequest{Namespace: namespace, PoolName: poolName})
		if err != nil {
			return false, err
		}
		if poolInfo.GetRuntime() != string(apiv1alpha2.RuntimeContainer) {
			return false, fmt.Errorf("pool runtime=%q, want container", poolInfo.GetRuntime())
		}
		if poolInfo.GetReadyFastlets() < 1 {
			return false, nil
		}
		if poolInfo.GetSandboxResourceProfile().GetMode() != fastpathv2.SandboxResourceMode_SANDBOX_RESOURCE_MODE_RESOURCE_AWARE {
			return false, fmt.Errorf("pool resource mode=%v, want RESOURCE_AWARE", poolInfo.GetSandboxResourceProfile().GetMode())
		}
		hasExecd := false
		for _, comp := range poolInfo.GetComponents() {
			if comp.GetName() == "execd" {
				hasExecd = true
			}
		}
		if !hasExecd {
			return false, nil
		}
		for _, warm := range poolInfo.GetWarmImages() {
			if warm.GetImage() == image && warm.GetCachedFastlets() >= 1 && warm.GetFailedFastlets() == 0 {
				return true, nil
			}
		}
		return false, nil
	})
}

func waitForSandboxRuntimeReadyCR(ctx context.Context, t *testing.T, fixture *fixtures.FixtureClient, namespace, name string) *apiv1alpha2.Sandbox {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	sb, err := fixture.WaitForSandbox(waitCtx, types.NamespacedName{Namespace: namespace, Name: name}, func(current *apiv1alpha2.Sandbox) bool {
		return current.Status.Placement.FastletName != "" &&
			current.Status.Runtime.State == apiv1alpha2.RuntimeReady
	})
	if err != nil {
		t.Fatalf("wait for Sandbox %s/%s RuntimeReady: %v", namespace, name, err)
	}
	return sb
}

func waitForFastletSandboxLog(ctx context.Context, t *testing.T, namespace, fastletPod, sandboxUID, substr string) {
	t.Helper()
	logPath := "/var/log/fast-sandbox/" + sandboxUID + ".log"
	waitForCondition(t, 30*time.Second, fmt.Sprintf("sandbox log %s containing %q", logPath, substr), func() (bool, error) {
		output, err := runKubectl(ctx, "exec", "-n", namespace, fastletPod, "-c", "fastlet", "--", "cat", logPath)
		if err != nil {
			return false, err
		}
		return strings.Contains(output, substr), nil
	})
}

func waitForSandboxReadyCR(ctx context.Context, t *testing.T, fixture *fixtures.FixtureClient, namespace, name string) *apiv1alpha2.Sandbox {
	t.Helper()
	waitCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	sb, err := fixture.WaitForSandbox(waitCtx, types.NamespacedName{Namespace: namespace, Name: name}, func(current *apiv1alpha2.Sandbox) bool {
		return current.Status.Placement.FastletName != "" &&
			current.Status.Runtime.State == apiv1alpha2.RuntimeReady &&
			current.Status.DataPlane.State == apiv1alpha2.DataPlaneReady
	})
	if err != nil {
		t.Fatalf("wait for Sandbox %s/%s Ready: %v", namespace, name, err)
	}
	return sb
}

func fastletNodeName(ctx context.Context, t *testing.T, k8sClient client.Client, namespace, podName string) string {
	t.Helper()
	var pod corev1.Pod
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: podName}, &pod); err != nil {
		t.Fatalf("get Fastlet Pod %s/%s: %v", namespace, podName, err)
	}
	if pod.Spec.NodeName == "" {
		t.Fatalf("Fastlet Pod %s/%s has empty nodeName", namespace, podName)
	}
	return pod.Spec.NodeName
}

func assertContainerdTaskRunning(ctx context.Context, t *testing.T, nodeName, sandboxUID string) string {
	t.Helper()
	output := runDockerExec(ctx, t, nodeName, "ctr", "-n", "k8s.io", "tasks", "list")
	for _, line := range strings.Split(output, "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 3 && fields[0] == sandboxUID && fields[2] == "RUNNING" {
			return fields[1]
		}
	}
	t.Fatalf("sandbox task %q is not RUNNING in containerd on node %s:\n%s", sandboxUID, nodeName, output)
	return ""
}

func assertContainerdTaskAndCgroupLimits(ctx context.Context, t *testing.T, nodeName, sandboxUID, wantCPU, wantMem, wantPIDs string) string {
	t.Helper()
	pid := assertContainerdTaskRunning(ctx, t, nodeName, sandboxUID)
	cgroupOutput := runDockerExec(ctx, t, nodeName, "cat", fmt.Sprintf("/proc/%s/cgroup", pid))
	cgroupPath := ""
	for _, line := range strings.Split(cgroupOutput, "\n") {
		if strings.HasPrefix(line, "0::") {
			cgroupPath = strings.TrimSpace(strings.TrimPrefix(line, "0::"))
			break
		}
	}
	if cgroupPath == "" {
		t.Fatalf("cgroup v2 path not found for sandbox %s pid=%s: %s", sandboxUID, pid, cgroupOutput)
	}
	base := "/sys/fs/cgroup" + cgroupPath
	if got := strings.TrimSpace(runDockerExec(ctx, t, nodeName, "cat", base+"/cpu.max")); got != wantCPU {
		t.Fatalf("sandbox cpu.max = %q, want %q", got, wantCPU)
	}
	if got := strings.TrimSpace(runDockerExec(ctx, t, nodeName, "cat", base+"/memory.max")); got != wantMem {
		t.Fatalf("sandbox memory.max = %q, want %q", got, wantMem)
	}
	if got := strings.TrimSpace(runDockerExec(ctx, t, nodeName, "cat", base+"/pids.max")); got != wantPIDs {
		t.Fatalf("sandbox pids.max = %q, want %q", got, wantPIDs)
	}
	return pid
}

func assertContainerdAbsent(ctx context.Context, t *testing.T, nodeName, sandboxUID string) {
	t.Helper()
	waitForCondition(t, 30*time.Second, fmt.Sprintf("containerd container and task %s absent on %s", sandboxUID, nodeName), func() (bool, error) {
		containers := runDockerExec(ctx, t, nodeName, "ctr", "-n", "k8s.io", "containers", "list", "-q")
		for _, line := range strings.Split(containers, "\n") {
			if strings.TrimSpace(line) == sandboxUID {
				return false, nil
			}
		}
		tasks := runDockerExec(ctx, t, nodeName, "ctr", "-n", "k8s.io", "tasks", "list")
		for _, line := range strings.Split(tasks, "\n") {
			fields := strings.Fields(line)
			if len(fields) >= 1 && fields[0] == sandboxUID {
				return false, nil
			}
		}
		return true, nil
	})
}

func resolvePortEndpoint(ctx context.Context, t *testing.T, fastPath fastpathv2.FastPathServiceClient, namespace, name, uid string, port uint32) *fastpathv2.ResolveEndpointResponse {
	t.Helper()
	resp, err := fastPath.ResolveEndpoint(ctx, &fastpathv2.ResolveEndpointRequest{
		Sandbox: &fastpathv2.SandboxReference{
			NamespacedName: &fastpathv2.NamespacedName{Namespace: namespace, Name: name},
			ExpectedUid:    uid,
		},
		Target: &fastpathv2.EndpointTarget{Target: &fastpathv2.EndpointTarget_Port{Port: port}},
	})
	if err != nil {
		t.Fatalf("ResolveEndpoint %s/%s:%d: %v", namespace, name, port, err)
	}
	return resp
}

func buildProxyURL(proxyBase, endpointPath, suffix string) (string, error) {
	parsed, err := url.Parse(endpointPath)
	if err != nil {
		return "", err
	}
	routePath := strings.TrimRight(parsed.Path, "/")
	if suffix != "" && suffix != "/" {
		routePath += "/" + strings.TrimLeft(suffix, "/")
	}
	return strings.TrimRight(proxyBase, "/") + routePath, nil
}

func assertProxyGET(ctx context.Context, t *testing.T, proxyBase string, access *fastpathv2.ResolveEndpointResponse, path, want string) {
	t.Helper()
	targetURL, err := buildProxyURL(proxyBase, access.GetProxyEndpoint(), path)
	if err != nil {
		t.Fatalf("build proxy URL: %v", err)
	}
	httpClient := &http.Client{Timeout: 5 * time.Second}
	waitForCondition(t, 45*time.Second, fmt.Sprintf("proxy GET %s -> %q", targetURL, want), func() (bool, error) {
		req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
		if reqErr != nil {
			return false, reqErr
		}
		for k, v := range access.GetRequiredHeaders() {
			req.Header.Set(k, v)
		}
		resp, doErr := httpClient.Do(req)
		if doErr != nil {
			return false, doErr
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return false, fmt.Errorf("status=%d body=%q", resp.StatusCode, string(body))
		}
		return strings.Contains(string(body), want), nil
	})
}

func assertProxyMissingHeadersRejected(ctx context.Context, t *testing.T, proxyBase string, access *fastpathv2.ResolveEndpointResponse) {
	t.Helper()
	targetURL, err := buildProxyURL(proxyBase, access.GetProxyEndpoint(), "/")
	if err != nil {
		t.Fatalf("build proxy URL: %v", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("unauthenticated proxy request failed to connect: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 401/403 without route headers, got %d", resp.StatusCode)
	}
}

func assertProxyCredentialRejected(ctx context.Context, t *testing.T, proxyBase string, access *fastpathv2.ResolveEndpointResponse) {
	t.Helper()
	assertProxyErrorStatus(ctx, t, proxyBase, access, http.StatusForbidden, dataplane.ProxyErrorCredentialRejected)
}

func assertProxyRouteDeleted(ctx context.Context, t *testing.T, proxyBase string, access *fastpathv2.ResolveEndpointResponse) {
	t.Helper()
	assertProxyErrorStatus(ctx, t, proxyBase, access, http.StatusNotFound, dataplane.ProxyErrorRouteUnavailable)
}

func assertProxyErrorStatus(ctx context.Context, t *testing.T, proxyBase string, access *fastpathv2.ResolveEndpointResponse, wantStatus int, wantProxyErr string) {
	t.Helper()
	targetURL, err := buildProxyURL(proxyBase, access.GetProxyEndpoint(), "/")
	if err != nil {
		t.Fatalf("build proxy URL: %v", err)
	}
	httpClient := &http.Client{Timeout: 5 * time.Second}
	waitForCondition(t, 45*time.Second, fmt.Sprintf("proxy route %s -> %d (%s)", targetURL, wantStatus, wantProxyErr), func() (bool, error) {
		req, reqErr := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
		if reqErr != nil {
			return false, reqErr
		}
		for k, v := range access.GetRequiredHeaders() {
			req.Header.Set(k, v)
		}
		resp, doErr := httpClient.Do(req)
		if doErr != nil {
			return false, doErr
		}
		proxyErr := resp.Header.Get(dataplane.HeaderProxyError)
		_ = resp.Body.Close()
		if resp.StatusCode == wantStatus && proxyErr == wantProxyErr {
			return true, nil
		}
		return false, fmt.Errorf("status=%d %s=%q", resp.StatusCode, dataplane.HeaderProxyError, proxyErr)
	})
}

func assertExecdWorkloadAndFiles(ctx context.Context, t *testing.T, fastPath fastpathv2.FastPathServiceClient, proxyBase, namespace, sbName, wantOut string) {
	t.Helper()
	assertExecdCommandOutput(ctx, t, fastPath, proxyBase, namespace, sbName,
		`printf "execd-ok|%s" "$(test -s /etc/resolv.conf && echo dns-ok || echo dns-missing)"`,
		wantOut,
	)

	adapter := &sandboxclient.OpenSandboxExecd{
		Resolver:      &sandboxclient.EndpointResolver{Control: fastPath, DefaultNamespace: namespace, ProxyBaseURL: proxyBase},
		ComponentName: "execd",
	}
	execd, _, err := adapter.Client(ctx, sandboxclient.SandboxRef{Name: sbName, Namespace: namespace})
	if err != nil {
		t.Fatalf("resolve Execd client: %v", err)
	}
	if err := execd.UploadFile(ctx, strings.NewReader("containerd-fastpath-file"), opensandbox.UploadFileOptions{
		FileName: "probe.txt", Metadata: opensandbox.FileMetadata{Path: "/tmp/probe.txt", Mode: 0o644},
	}); err != nil {
		t.Fatalf("Execd UploadFile: %v", err)
	}
	reader, err := execd.DownloadFile(ctx, "/tmp/probe.txt", "")
	if err != nil {
		t.Fatalf("Execd DownloadFile: %v", err)
	}
	defer reader.Close()
	var buf bytes.Buffer
	if _, err := io.Copy(&buf, reader); err != nil {
		t.Fatalf("read Execd download: %v", err)
	}
	if buf.String() != "containerd-fastpath-file" {
		t.Fatalf("Execd download = %q, want containerd-fastpath-file", buf.String())
	}
}

func assertExecdCommandOutput(ctx context.Context, t *testing.T, fastPath fastpathv2.FastPathServiceClient, proxyBase, namespace, sbName, command, want string) {
	t.Helper()
	adapter := &sandboxclient.OpenSandboxExecd{
		Resolver:      &sandboxclient.EndpointResolver{Control: fastPath, DefaultNamespace: namespace, ProxyBaseURL: proxyBase},
		ComponentName: "execd",
	}
	waitForCondition(t, 45*time.Second, fmt.Sprintf("Execd command on %s/%s -> %q", namespace, sbName, want), func() (bool, error) {
		execd, _, err := adapter.Client(ctx, sandboxclient.SandboxRef{Name: sbName, Namespace: namespace})
		if err != nil {
			return false, err
		}
		var stdout strings.Builder
		var exitCode *int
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
			if payload.Type == "stdout" {
				stdout.WriteString(payload.Text)
			}
			if payload.Type == "execution_complete" {
				exitCode = payload.ExitCode
				if exitCode == nil {
					zero := 0
					exitCode = &zero
				}
			}
			return nil
		})
		if err != nil {
			return false, err
		}
		if exitCode == nil || *exitCode != 0 {
			return false, fmt.Errorf("exitCode=%v stdout=%q", exitCode, stdout.String())
		}
		if stdout.String() != want {
			return false, fmt.Errorf("stdout=%q, want %q", stdout.String(), want)
		}
		return true, nil
	})
}

func assertUnsupportedContainerdOpsRejected(ctx context.Context, t *testing.T, fastPath fastpathv2.FastPathServiceClient, namespace, sbName, sbUID string) {
	t.Helper()
	ref := &fastpathv2.SandboxReference{
		NamespacedName: &fastpathv2.NamespacedName{Namespace: namespace, Name: sbName},
		ExpectedUid:    sbUID,
	}
	_, err := fastPath.CreateSandboxSnapshot(ctx, &fastpathv2.CreateSandboxSnapshotRequest{
		RequestId: namespace + "-snap-full", Sandbox: ref, TemplateName: "unsupported-tpl", Mode: fastpathv2.SnapshotMode_SNAPSHOT_MODE_FULL,
	})
	assertGRPCCode(t, "CreateSandboxSnapshot(FULL) on containerd", err, codes.Unimplemented)
	_, err = fastPath.CreateSandboxSnapshot(ctx, &fastpathv2.CreateSandboxSnapshotRequest{
		RequestId: namespace + "-snap-rootfs", Sandbox: ref, TemplateName: "unsupported-rootfs", Mode: fastpathv2.SnapshotMode_SNAPSHOT_MODE_ROOTFS_ONLY,
	})
	assertGRPCCode(t, "CreateSandboxSnapshot(ROOTFS_ONLY) on containerd", err, codes.Unimplemented)
	_, err = fastPath.PauseSandbox(ctx, &fastpathv2.PauseSandboxRequest{
		RequestId: namespace + "-pause", Sandbox: ref,
	})
	assertGRPCCode(t, "PauseSandbox on containerd", err, codes.Unimplemented)
	// ResumeSandbox is an idempotent desired-state API: calling it on a running,
	// never-paused Sandbox must return OK with the live Ready state untouched.
	resumeResp, err := fastPath.ResumeSandbox(ctx, &fastpathv2.ResumeSandboxRequest{
		RequestId: namespace + "-resume", Sandbox: ref,
	})
	if err != nil {
		t.Fatalf("idempotent ResumeSandbox on running containerd sandbox: %v", err)
	}
	if resumeResp.GetSandbox().GetRuntime().GetState() != fastpathv2.RuntimeState_RUNTIME_STATE_READY {
		t.Fatalf("ResumeSandbox state=%v, want READY", resumeResp.GetSandbox().GetRuntime().GetState())
	}
}

func assertGRPCCode(t *testing.T, action string, err error, want codes.Code) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected %s to fail with %s, got nil error", action, want)
	}
	if got := status.Code(err); got != want {
		t.Fatalf("%s gRPC status code = %s, want %s (err: %v)", action, got, want, err)
	}
}

func waitForSandboxDeletedViaFastPath(ctx context.Context, t *testing.T, fastPath fastpathv2.FastPathServiceClient, namespace, name string) {
	t.Helper()
	waitForCondition(t, 2*time.Minute, fmt.Sprintf("FastPath GetSandbox %s/%s NotFound", namespace, name), func() (bool, error) {
		_, err := fastPath.GetSandbox(ctx, &fastpathv2.GetSandboxRequest{
			Sandbox: &fastpathv2.SandboxReference{
				NamespacedName: &fastpathv2.NamespacedName{Namespace: namespace, Name: name},
			},
		})
		if err == nil {
			return false, nil
		}
		if status.Code(err) == codes.NotFound {
			return true, nil
		}
		return false, err
	})
}

func fastletContainerRestartCount(ctx context.Context, t *testing.T, k8sClient client.Client, namespace, podName string) int32 {
	t.Helper()
	var pod corev1.Pod
	if err := k8sClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: podName}, &pod); err != nil {
		t.Fatalf("get Fastlet Pod %s/%s: %v", namespace, podName, err)
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == "fastlet" {
			return cs.RestartCount
		}
	}
	t.Fatalf("fastlet container status not found on Pod %s/%s", namespace, podName)
	return 0
}

func waitForFastletContainerRestart(ctx context.Context, t *testing.T, k8sClient client.Client, namespace, podName, podUID string, initialRestarts int32) {
	t.Helper()
	if err := wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 2*time.Minute, true, func(pollCtx context.Context) (bool, error) {
		var pod corev1.Pod
		if err := k8sClient.Get(pollCtx, types.NamespacedName{Namespace: namespace, Name: podName}, &pod); err != nil {
			return false, err
		}
		if string(pod.UID) != podUID {
			return false, fmt.Errorf("Fastlet Pod UID changed during container restart: %s != %s", pod.UID, podUID)
		}
		ready := false
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
				ready = true
			}
		}
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.Name == "fastlet" && cs.RestartCount > initialRestarts && cs.Ready && ready {
				return true, nil
			}
		}
		return false, nil
	}); err != nil {
		t.Fatalf("wait for Fastlet Pod %s/%s container restart: %v", namespace, podName, err)
	}
}

func runDockerExec(ctx context.Context, t *testing.T, nodeName string, args ...string) string {
	t.Helper()
	commandArgs := append([]string{"exec", nodeName}, args...)
	output, err := exec.CommandContext(ctx, "docker", commandArgs...).CombinedOutput()
	if err != nil {
		t.Fatalf("docker exec %s %v failed: %v\n%s", nodeName, args, err, string(output))
	}
	return string(output)
}

func runKubectl(ctx context.Context, args ...string) (string, error) {
	output, err := exec.CommandContext(ctx, "kubectl", args...).CombinedOutput()
	return string(output), err
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, check func() (bool, error)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ok, err := check()
		if ok && err == nil {
			return
		}
		lastErr = err
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s (last err: %v)", desc, lastErr)
}
