package main

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	fastpathv2 "fast-sandbox/api/proto/v2"
	"fast-sandbox/internal/controlplane"
)

func TestResolveLeaderElectionAndOptionalBoolFlag(t *testing.T) {
	var unset optionalBoolFlag
	require.Contains(t, unset.String(), "auto")
	require.True(t, unset.IsBoolFlag())

	enabled, err := resolveLeaderElection(controlplane.RoleAll, unset)
	require.NoError(t, err)
	require.True(t, enabled)

	enabled, err = resolveLeaderElection(controlplane.RoleController, unset)
	require.NoError(t, err)
	require.True(t, enabled)

	enabled, err = resolveLeaderElection(controlplane.RoleFastPath, unset)
	require.NoError(t, err)
	require.False(t, enabled)

	var optOut optionalBoolFlag
	require.NoError(t, optOut.Set("false"))
	require.Equal(t, "false", optOut.String())
	enabled, err = resolveLeaderElection(controlplane.RoleAll, optOut)
	require.NoError(t, err)
	require.False(t, enabled)

	var optIn optionalBoolFlag
	require.NoError(t, optIn.Set("true"))
	require.Equal(t, "true", optIn.String())
	_, err = resolveLeaderElection(controlplane.RoleFastPath, optIn)
	require.ErrorContains(t, err, "--leader-elect=true is not supported with --role=fastpath")

	var invalid optionalBoolFlag
	require.Error(t, invalid.Set("not-a-bool"))
}

func TestValidateLeaderElectionTimings(t *testing.T) {
	require.NoError(t, validateLeaderElectionTimings(
		defaultLeaderElectLeaseDuration,
		defaultLeaderElectRenewDeadline,
		defaultLeaderElectRetryPeriod,
	))
	require.ErrorContains(t, validateLeaderElectionTimings(0, 10*time.Second, 2*time.Second), "must be positive")
	require.ErrorContains(t, validateLeaderElectionTimings(500*time.Millisecond, 300*time.Millisecond, 100*time.Millisecond), "whole number of seconds")
	require.ErrorContains(t, validateLeaderElectionTimings(1900*time.Millisecond, 1650*time.Millisecond, 100*time.Millisecond), "whole number of seconds")
	require.ErrorContains(t, validateLeaderElectionTimings(10*time.Second, 10*time.Second, 2*time.Second), "must be greater than --leader-elect-renew-deadline")
	require.ErrorContains(t, validateLeaderElectionTimings(15*time.Second, 2*time.Second, 2*time.Second), "must be greater than --leader-elect-retry-period")
}

func TestResolveLeaderPodIdentity(t *testing.T) {
	missingNSFile := filepath.Join(t.TempDir(), "missing-namespace")

	// Explicit Downward API env vars succeed both in-cluster and out-of-cluster.
	id, err := resolveLeaderPodIdentity("fast-sandbox-system", "fast-sandbox-controller-abc", "workstation.local", missingNSFile)
	require.NoError(t, err)
	require.Equal(t, types.NamespacedName{Namespace: "fast-sandbox-system", Name: "fast-sandbox-controller-abc"}, id)

	// Out-of-cluster without POD_NAME/POD_NAMESPACE must never guess host machine HOSTNAME.
	_, err = resolveLeaderPodIdentity("", "", "workstation.local", missingNSFile)
	require.ErrorContains(t, err, "requires POD_NAME and POD_NAMESPACE")
	require.ErrorContains(t, err, "--leader-elect=false")

	// In-cluster fallback supports image-only upgrades before Downward API env vars roll out.
	nsFile := filepath.Join(t.TempDir(), "namespace")
	require.NoError(t, os.WriteFile(nsFile, []byte("opensandbox-system\n"), 0o600))
	id, err = resolveLeaderPodIdentity("", "", "fast-sandbox-controller-xyz", nsFile)
	require.NoError(t, err)
	require.Equal(t, types.NamespacedName{Namespace: "opensandbox-system", Name: "fast-sandbox-controller-xyz"}, id)

	// Incomplete in-cluster identity still fails closed.
	_, err = resolveLeaderPodIdentity("", "", "", nsFile)
	require.ErrorContains(t, err, "incomplete")
}

func TestLeaderPodLabelerClaimMaintainAndRelease(t *testing.T) {
	const ns = "fast-sandbox-system"
	pod0 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "fast-sandbox-controller-0",
			Namespace: ns,
			Labels: map[string]string{
				"app":             "fast-sandbox-controller",
				leaderPodLabelKey: leaderPodLabelValue,
			},
		},
	}
	pod1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "fast-sandbox-controller-1",
			Namespace: ns,
			Labels:    map[string]string{"app": "fast-sandbox-controller"},
		},
	}
	pod2 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "fast-sandbox-controller-2",
			Namespace: ns,
			Labels:    map[string]string{"app": "fast-sandbox-controller"},
		},
	}
	otherNSPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "unrelated-pod",
			Namespace: "other-system",
			Labels:    map[string]string{leaderPodLabelKey: leaderPodLabelValue},
		},
	}

	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod0, pod1, pod2, otherNSPod).Build()
	labeler := &leaderPodLabeler{
		client:       k8sClient,
		self:         types.NamespacedName{Namespace: ns, Name: pod1.Name},
		syncInterval: 20 * time.Millisecond,
	}

	require.NoError(t, labeler.Claim(t.Context()))

	assertPodLeaderLabel := func(namespace, name, want string) {
		t.Helper()
		var got corev1.Pod
		require.NoError(t, k8sClient.Get(t.Context(), types.NamespacedName{Namespace: namespace, Name: name}, &got))
		require.Equal(t, want, got.Labels[leaderPodLabelKey])
	}

	assertPodLeaderLabel(ns, pod0.Name, "")
	assertPodLeaderLabel(ns, pod1.Name, leaderPodLabelValue)
	assertPodLeaderLabel(ns, pod2.Name, "")
	assertPodLeaderLabel("other-system", otherNSPod.Name, leaderPodLabelValue)

	// Maintain loop self-heals if the active leader's label is stripped or a zombie peer is relabeled.
	var current1 corev1.Pod
	require.NoError(t, k8sClient.Get(t.Context(), types.NamespacedName{Namespace: ns, Name: pod1.Name}, &current1))
	orig1 := current1.DeepCopy()
	delete(current1.Labels, leaderPodLabelKey)
	require.NoError(t, k8sClient.Patch(t.Context(), &current1, client.MergeFrom(orig1)))

	maintainCtx, cancelMaintain := context.WithCancel(t.Context())
	maintainDone := make(chan struct{})
	go func() {
		defer close(maintainDone)
		labeler.Maintain(maintainCtx)
	}()

	require.Eventually(t, func() bool {
		var refreshed corev1.Pod
		if err := k8sClient.Get(t.Context(), types.NamespacedName{Namespace: ns, Name: pod1.Name}, &refreshed); err != nil {
			return false
		}
		return refreshed.Labels[leaderPodLabelKey] == leaderPodLabelValue
	}, time.Second, 10*time.Millisecond)

	cancelMaintain()
	<-maintainDone

	require.NoError(t, labeler.Release(t.Context()))
	assertPodLeaderLabel(ns, pod1.Name, "")
	// Idempotent second release.
	require.NoError(t, labeler.Release(t.Context()))

	// Terminating Pod must refuse to re-advertise leader label.
	terminatingPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "fast-sandbox-controller-terminating",
			Namespace:  ns,
			Finalizers: []string{"test/hold"},
		},
	}
	require.NoError(t, k8sClient.Create(t.Context(), terminatingPod))
	require.NoError(t, k8sClient.Delete(t.Context(), terminatingPod))
	terminatingLabeler := &leaderPodLabeler{
		client: k8sClient,
		self:   types.NamespacedName{Namespace: ns, Name: terminatingPod.Name},
	}
	require.ErrorContains(t, terminatingLabeler.Claim(t.Context()), "terminating")
}

func TestActiveStandbyFastPathFailoverLifecycle(t *testing.T) {
	const ns = "fast-sandbox-system"
	pod0Key := types.NamespacedName{Namespace: ns, Name: "fast-sandbox-controller-0"}
	pod1Key := types.NamespacedName{Namespace: ns, Name: "fast-sandbox-controller-1"}

	k8sClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: pod0Key.Name, Namespace: ns}},
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: pod1Key.Name, Namespace: ns}},
	).Build()

	svc0 := &blockingPoolService{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	grpc0 := grpc.NewServer()
	fastpathv2.RegisterFastPathServiceServer(grpc0, svc0)
	labeler0 := &leaderPodLabeler{client: k8sClient, self: pod0Key, syncInterval: 50 * time.Millisecond}

	var addr0 atomic.Value
	srv0 := &fastPathServer{
		address:        "127.0.0.1:0",
		leaderElection: true,
		grpcServer:     grpc0,
		listenGRPC: func(ctx context.Context) (net.Listener, error) {
			lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
			if err == nil {
				addr0.Store(lis.Addr().String())
			}
			return lis, err
		},
		onServing:            labeler0.Claim,
		maintainWhileServing: labeler0.Maintain,
		beforeShutdown:       labeler0.Release,
		fastDrainBudget:      25 * time.Millisecond,
		gracefulStopTimeout:  2 * time.Second,
	}

	var standbyListenCalled atomic.Bool
	grpc1 := grpc.NewServer()
	fastpathv2.RegisterFastPathServiceServer(grpc1, panickingFastPathService{})
	labeler1 := &leaderPodLabeler{client: k8sClient, self: pod1Key, syncInterval: 50 * time.Millisecond}
	var addr1 atomic.Value
	srv1 := &fastPathServer{
		address:        "127.0.0.1:0",
		leaderElection: true,
		grpcServer:     grpc1,
		listenGRPC: func(ctx context.Context) (net.Listener, error) {
			standbyListenCalled.Store(true)
			lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
			if err == nil {
				addr1.Store(lis.Addr().String())
			}
			return lis, err
		},
		onServing:            labeler1.Claim,
		maintainWhileServing: labeler1.Maintain,
		beforeShutdown:       labeler1.Release,
		gracefulStopTimeout:  2 * time.Second,
	}

	// Standby replica has NeedLeaderElection()==true, so controller-runtime does
	// not call srv1.Start until srv0 releases the Lease; its listener stays closed.
	require.True(t, srv0.NeedLeaderElection())
	require.True(t, srv1.NeedLeaderElection())
	require.False(t, standbyListenCalled.Load())

	ctx0, cancel0 := context.WithCancel(t.Context())
	errCh0 := make(chan error, 1)
	go func() { errCh0 <- srv0.Start(ctx0) }()

	require.Eventually(t, func() bool {
		var p0 corev1.Pod
		if err := k8sClient.Get(t.Context(), pod0Key, &p0); err != nil {
			return false
		}
		return addr0.Load() != nil && p0.Labels[leaderPodLabelKey] == leaderPodLabelValue
	}, 2*time.Second, 10*time.Millisecond)

	conn0, err := grpc.NewClient(addr0.Load().(string), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn0.Close()
	client0 := fastpathv2.NewFastPathServiceClient(conn0)

	inFlightCh := make(chan error, 1)
	go func() {
		resp, callErr := client0.GetPool(context.Background(), &fastpathv2.GetPoolRequest{PoolName: "draining"})
		if callErr == nil && resp.GetName() != "draining" {
			inFlightCh <- os.ErrInvalid
			return
		}
		inFlightCh <- callErr
	}()

	select {
	case <-svc0.started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for in-flight RPC on leader 0")
	}

	// Trigger leader 0 shutdown: it must clear fast-sandbox.io/leader immediately
	// AND return from Start(ctx0) after fastDrainBudget so controller-runtime can
	// release the Lease without waiting up to 20s for the slow RPC, while
	// WaitForDrain() keeps draining the slow in-flight RPC in the background.
	cancel0()
	require.Eventually(t, func() bool {
		var p0 corev1.Pod
		if getErr := k8sClient.Get(t.Context(), pod0Key, &p0); getErr != nil {
			return false
		}
		return p0.Labels[leaderPodLabelKey] == ""
	}, time.Second, 10*time.Millisecond, "leader label must be removed immediately")

	select {
	case startErr := <-errCh0:
		require.NoError(t, startErr)
	case <-time.After(time.Second):
		t.Fatal("Start(ctx0) blocked Lease release instead of detaching slow RPC drain")
	}

	drainDone0 := make(chan error, 1)
	go func() { drainDone0 <- srv0.WaitForDrain() }()
	select {
	case drainErr := <-drainDone0:
		t.Fatalf("WaitForDrain exited before slow in-flight RPC completed: %v", drainErr)
	case <-time.After(30 * time.Millisecond):
	}

	// Standby replica 1 immediately wins the Lease and serves new traffic WHILE
	// leader 0 is still finishing its detached slow RPC drain.
	ctx1, cancel1 := context.WithCancel(t.Context())
	defer cancel1()
	errCh1 := make(chan error, 1)
	go func() { errCh1 <- srv1.Start(ctx1) }()

	require.Eventually(t, func() bool {
		var p1 corev1.Pod
		if getErr := k8sClient.Get(t.Context(), pod1Key, &p1); getErr != nil {
			return false
		}
		return standbyListenCalled.Load() && addr1.Load() != nil && p1.Labels[leaderPodLabelKey] == leaderPodLabelValue
	}, 2*time.Second, 10*time.Millisecond)

	conn1, err := grpc.NewClient(addr1.Load().(string), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn1.Close()
	resp1, err := fastpathv2.NewFastPathServiceClient(conn1).GetPool(t.Context(), &fastpathv2.GetPoolRequest{PoolName: "promoted"})
	require.NoError(t, err)
	require.Equal(t, "promoted", resp1.GetName())

	// Now let leader 0's slow RPC complete and verify WaitForDrain finishes cleanly.
	close(svc0.release)
	require.NoError(t, <-inFlightCh)
	require.NoError(t, <-drainDone0)

	cancel1()
	require.NoError(t, <-errCh1)
	require.NoError(t, srv1.WaitForDrain())
}

func TestAllInOneAndNetworkPolicyManifestContracts(t *testing.T) {
	readConfig := func(rel string) []byte {
		t.Helper()
		abs, err := filepath.Abs(filepath.Join("..", "..", "config", rel))
		require.NoError(t, err)
		raw, err := os.ReadFile(abs)
		require.NoError(t, err)
		return raw
	}

	// 1. Base controller Deployment selector omits control-plane-role (preserving in-place --role=all <-> --role=controller migration),
	//    and all-in-one strategic merge patch adds RollingUpdate, Downward API env vars, and terminationGracePeriodSeconds.
	var foundBaseController bool
	for _, doc := range strings.Split(string(readConfig("manager/controller.yaml")), "\n---\n") {
		var deploy appsv1.Deployment
		require.NoError(t, yaml.Unmarshal([]byte(doc), &deploy))
		if deploy.Kind != "Deployment" || deploy.Name != "fast-sandbox-controller" {
			continue
		}
		foundBaseController = true
		require.NotContains(t, deploy.Spec.Selector.MatchLabels, "fast-sandbox.io/control-plane-role")

		baseJSON, err := yaml.YAMLToJSON([]byte(doc))
		require.NoError(t, err)
		patchJSON, err := yaml.YAMLToJSON(readConfig("all-in-one/controller-all-in-one.yaml"))
		require.NoError(t, err)
		mergedJSON, err := strategicpatch.StrategicMergePatch(baseJSON, patchJSON, appsv1.Deployment{})
		require.NoError(t, err)

		var merged appsv1.Deployment
		require.NoError(t, json.Unmarshal(mergedJSON, &merged))
		require.Equal(t, appsv1.RollingUpdateDeploymentStrategyType, merged.Spec.Strategy.Type)
		require.NotNil(t, merged.Spec.Template.Spec.TerminationGracePeriodSeconds)
		require.GreaterOrEqual(t, *merged.Spec.Template.Spec.TerminationGracePeriodSeconds, int64(60))

		envNames := make(map[string]bool)
		for _, env := range merged.Spec.Template.Spec.Containers[0].Env {
			envNames[env.Name] = true
		}
		require.True(t, envNames["POD_NAME"])
		require.True(t, envNames["POD_NAMESPACE"])
		require.True(t, envNames["POD_UID"])
	}
	require.True(t, foundBaseController)

	// 2. All-in-one Service selects fast-sandbox.io/leader=true even at replicas: 1.
	var svc corev1.Service
	require.NoError(t, yaml.Unmarshal(readConfig("all-in-one/service-all-in-one.yaml"), &svc))
	require.Equal(t, leaderPodLabelValue, svc.Spec.Selector[leaderPodLabelKey])

	// 3. All-in-one PDB uses maxUnavailable: 1 without minAvailable or role-locked matchLabels.
	var pdb policyv1.PodDisruptionBudget
	require.NoError(t, yaml.Unmarshal(readConfig("all-in-one/controller-pdb-all-in-one.yaml"), &pdb))
	require.Nil(t, pdb.Spec.MinAvailable)
	require.NotNil(t, pdb.Spec.MaxUnavailable)
	require.Equal(t, int32(1), pdb.Spec.MaxUnavailable.IntVal)
	require.NotContains(t, pdb.Spec.Selector.MatchLabels, "fast-sandbox.io/control-plane-role")

	// 4. NetworkPolicy covers control-plane-role: all on Fastlet (:5758), FastPath (:9090), and Controller (:9091).
	policies := make(map[string]networkingv1.NetworkPolicy)
	for _, doc := range strings.Split(string(readConfig("network-policy/default.yaml")), "\n---\n") {
		var np networkingv1.NetworkPolicy
		require.NoError(t, yaml.Unmarshal([]byte(doc), &np))
		if np.Name != "" {
			policies[np.Name] = np
		}
	}
	require.Contains(t, policies["fast-sandbox-fastpath-ingress"].Spec.PodSelector.MatchExpressions[0].Values, "all")
	require.Contains(t, policies["fast-sandbox-controller-ingress"].Spec.PodSelector.MatchExpressions[0].Values, "all")
	require.Contains(t, policies["sandbox-fastlet-ingress"].Spec.Ingress[0].From[0].PodSelector.MatchExpressions[0].Values, "all")
}
