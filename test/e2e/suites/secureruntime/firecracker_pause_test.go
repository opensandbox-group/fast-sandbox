package secureruntime

import (
	"context"
	"crypto/rand"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	fastpath "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/registryconfig"
	"fast-sandbox/test/e2e/env"
	"fast-sandbox/test/e2e/support/fixtures"
	"fast-sandbox/test/e2e/support/suiteenv"
)

// The pre-provisioned cluster must have a direct Firecracker node and an OCI
// Full template whose guest serves an instance marker on TCP 18080.
func TestDirectFirecrackerFastPathPauseResume(t *testing.T) {
	image := os.Getenv("FSB_TEST_FIRECRACKER_OCI_TEMPLATE")
	if image == "" {
		t.Skip("requires a prepared direct Firecracker OCI Full template and kind cluster")
	}
	registry, _, _ := strings.Cut(strings.TrimPrefix(image, "oci://"), "/")
	require.NotEmpty(t, registry)
	ctx, cancel := context.WithTimeout(t.Context(), 7*time.Minute)
	defer cancel()
	client := testSuite.MustKubeClient(t)
	fixture := fixtures.New(client, fixtures.WithPollInterval(250*time.Millisecond))
	namespace := testSuite.AllocateNamespace("direct-firecracker")
	require.NoError(t, client.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}))
	t.Cleanup(func() { suiteenv.DeleteNamespace(context.Background(), t, client, namespace) })
	require.NoError(t, client.Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: registryconfig.ConfigMapName, Namespace: namespace},
		Data:       map[string]string{registryconfig.ConfigMapKey: "registries:\n- host: \"" + registry + "\"\n  plainHTTP: true\n"},
	}))
	pool := newSecureRuntimePool(namespace, "direct-oci", apiv1alpha2.RuntimeFirecracker, 1, 1)
	pool.Spec.FastletTemplate.Spec.NodeSelector = map[string]string{"fast-sandbox.io/firecracker-node": "true"}
	pool.Spec.MaxSandboxesPerPod = 1
	pool.Spec.SandboxResources = apiv1alpha2.NewLegacySandboxResourceProfile(resource.MustParse("1"), resource.MustParse("384Mi"), 128)
	pool.Spec.FastletTemplate.Spec.Containers[0].Env = []corev1.EnvVar{
		{Name: "FAST_SANDBOX_OCI_ENABLED", Value: "true"},
		{Name: "FAST_SANDBOX_OCI_SNAPSHOT_REPOSITORY", Value: registry + "/fsep/fastpath-snapshots"},
	}
	_, err := fixture.CreateSandboxPool(ctx, namespace, pool)
	require.NoError(t, err)
	poolKey := types.NamespacedName{Namespace: namespace, Name: pool.Name}
	readyCtx, stopWaiting := context.WithTimeout(ctx, 2*time.Minute)
	defer stopWaiting()
	_, err = fixture.WaitForReadyFastletPods(readyCtx, poolKey, 1)
	require.NoError(t, err)
	_, err = fixture.WaitForPoolCondition(readyCtx, poolKey, apiv1alpha2.PoolConditionRuntimeReady, metav1.ConditionTrue)
	require.NoError(t, err)

	endpoint, fpForward, err := env.StartControllerPortForward(ctx, testSuite.ControllerNamespace())
	require.NoError(t, err)
	defer fpForward.Cleanup()
	proxyBase, proxyForward, err := env.StartSandboxProxyPortForward(ctx, testSuite.ControllerNamespace())
	require.NoError(t, err)
	defer proxyForward.Cleanup()
	binary := os.Getenv("FSB_TEST_FASTCTL")
	if binary == "" {
		manager, err := env.NewManager(env.ProfileBasic)
		require.NoError(t, err)
		binary, err = manager.BuildFastctl(ctx)
		require.NoError(t, err)
	}
	cli := env.NewFastctl(env.WithFastctlBinary(binary), env.WithFastctlEndpoint(endpoint), env.WithFastctlNamespace(namespace))
	const name = "pausable"
	output, err := cli.RunWhenCapacityAvailable(ctx, name, env.FastctlConfig{Image: image, PoolRef: pool.Name})
	require.NoError(t, err, "%s", output)
	key := types.NamespacedName{Namespace: namespace, Name: name}
	before, err := fixture.WaitForSandbox(ctx, key, firecrackerSandboxReady)
	require.NoError(t, err)
	t.Logf("created Sandbox UID=%s Pod=%s attempt=%d", before.UID, before.Status.Placement.FastletName, before.Status.Placement.Attempt)

	conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	fastPath := fastpath.NewFastPathServiceClient(conn)
	ref := &fastpath.SandboxReference{
		NamespacedName: &fastpath.NamespacedName{Namespace: namespace, Name: name},
		ExpectedUid:    string(before.UID),
	}
	marker := rand.Text()
	firecrackerProxyMarker(ctx, t, fastPath, ref, proxyBase, http.MethodPut, marker)
	require.Equal(t, marker, firecrackerProxyMarker(ctx, t, fastPath, ref, proxyBase, http.MethodGet, ""))
	_, err = fastPath.PauseSandbox(ctx, &fastpath.PauseSandboxRequest{Sandbox: ref})
	require.NoError(t, err)
	paused, err := fixture.WaitForSandboxRuntimeState(ctx, key, apiv1alpha2.RuntimePaused)
	require.NoError(t, err)
	checkpoint := paused.Status.Runtime.Checkpoint
	require.NotNil(t, checkpoint)
	require.NotEmpty(t, checkpoint.CheckpointID)
	require.NotEmpty(t, checkpoint.ArtifactDigest)
	require.True(t, strings.HasPrefix(checkpoint.ManifestRef, "oci://"))
	require.Empty(t, paused.Status.Placement.FastletPodUID)
	_, err = secureRuntimeKubectl(ctx, "exec", "-n", namespace, before.Status.Placement.FastletName, "-c", "fastlet", "--",
		"sh", "-ec", "test ! -e /var/lib/fast-sandbox/firecracker/sandboxes/\"$1\"/meta.json", "sh", string(before.UID))
	require.NoError(t, err, "Pause must release the old runtime before Resume")
	t.Logf("checkpoint persisted and old runtime released: %s", checkpoint.ManifestRef)

	_, err = fastPath.ResumeSandbox(ctx, &fastpath.ResumeSandboxRequest{Sandbox: ref, ExpectedCheckpointId: checkpoint.CheckpointID})
	require.NoError(t, err)
	after, err := fixture.WaitForSandbox(ctx, key, func(s *apiv1alpha2.Sandbox) bool {
		return firecrackerSandboxReady(s) && s.Status.Placement.Attempt > before.Status.Placement.Attempt
	})
	require.NoError(t, err)
	require.Equal(t, before.UID, after.UID)
	require.Equal(t, marker, firecrackerProxyMarker(ctx, t, fastPath, ref, proxyBase, http.MethodGet, ""))
	t.Logf("resumed Sandbox UID=%s attempt=%d with the same guest marker", after.UID, after.Status.Placement.Attempt)
	require.NoError(t, cli.Delete(ctx, name))
	require.NoError(t, fixture.WaitForSandboxDeleted(ctx, key))
}

func firecrackerSandboxReady(s *apiv1alpha2.Sandbox) bool {
	return s.Status.Runtime.State == apiv1alpha2.RuntimeReady && s.Status.DataPlane.State == apiv1alpha2.DataPlaneReady
}

func firecrackerProxyMarker(ctx context.Context, t *testing.T, client fastpath.FastPathServiceClient, sandbox *fastpath.SandboxReference, proxyBase, method, value string) string {
	t.Helper()
	route, err := client.ResolveEndpoint(ctx, &fastpath.ResolveEndpointRequest{
		Sandbox: sandbox, Target: &fastpath.EndpointTarget{Target: &fastpath.EndpointTarget_Port{Port: 18080}},
	})
	require.NoError(t, err)
	target, err := url.Parse(route.ProxyEndpoint)
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(ctx, method, proxyBase+target.RequestURI(), strings.NewReader(value))
	require.NoError(t, err)
	for key, value := range route.RequiredHeaders {
		req.Header.Set(key, value)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 256))
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, "%s", body)
	return strings.TrimSpace(string(body))
}
