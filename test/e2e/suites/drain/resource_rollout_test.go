package drain

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	fastpathv2 "fast-sandbox/api/proto/v2"
	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/placement"
	e2eenv "fast-sandbox/test/e2e/env"
	"fast-sandbox/test/e2e/support/fixtures"
	"fast-sandbox/test/e2e/support/suiteenv"
)

func TestResourceAwareRolloutRecoversOneEarlyRemoval(t *testing.T) {
	suiteenv.RequireBasic(t)
	feature := features.New("resource-aware-early-removal").WithLabel("suite", "drain").
		Assess("preserve a single reservation across controller replacement", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			checkResourceAwareEarlyRemoval(ctx, t, false)
			return ctx
		}).Feature()
	testSuite.Env().Test(t, feature)
}

func TestResourceAwareRolloutRetargetsHeldRemoval(t *testing.T) {
	suiteenv.RequireBasic(t)
	feature := features.New("resource-aware-retarget").WithLabel("suite", "drain").
		Assess("keep the old UID reservation while changing the desired revision", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			checkResourceAwareEarlyRemoval(ctx, t, true)
			return ctx
		}).Feature()
	testSuite.Env().Test(t, feature)
}

func checkResourceAwareEarlyRemoval(ctx context.Context, t *testing.T, retarget bool) {
	t.Helper()
	kube := testSuite.MustKubeClient(t)
	var nodes corev1.NodeList
	requireNoError(t, kube.List(ctx, &nodes), "list nodes for hard anti-affinity")
	var workers []string
	for _, node := range nodes.Items {
		if _, controlPlane := node.Labels["node-role.kubernetes.io/control-plane"]; !controlPlane && !node.Spec.Unschedulable {
			workers = append(workers, node.Name)
		}
	}
	if len(workers) < 2 {
		t.Skip("fixed 2/2 early removal requires two schedulable worker nodes")
	}
	namespace := testSuite.AllocateNamespace("early-removal")
	requireNoError(t, kube.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}), "create early removal namespace")
	defer suiteenv.DeleteNamespace(ctx, t, kube, namespace)
	fixture := fixtures.New(kube, fixtures.WithPollInterval(250*time.Millisecond))
	pool := resourceAwareDrainPool(namespace)
	pool.Spec.MaxSandboxesPerPod = 3
	pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 2, PoolMax: 2, BufferMin: 2, BufferMax: 4}
	pool.Spec.UpgradeStrategy = &apiv1alpha2.PoolUpgradeStrategy{MaxSurge: 1}
	var nodeTerms []corev1.NodeSelectorTerm
	for _, worker := range workers[:2] {
		nodeTerms = append(nodeTerms, corev1.NodeSelectorTerm{MatchFields: []corev1.NodeSelectorRequirement{{
			Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{worker},
		}}})
	}
	pool.Spec.FastletTemplate.Spec.Affinity = &corev1.Affinity{
		NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
			NodeSelectorTerms: nodeTerms,
		}},
		PodAntiAffinity: &corev1.PodAntiAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
			LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"fast-sandbox.io/pool": pool.Name}}, TopologyKey: "kubernetes.io/hostname",
		}}},
	}
	_, err := fixture.CreateSandboxPool(ctx, namespace, pool)
	requireNoError(t, err, "create stable fixed Pool")
	poolKey := client.ObjectKeyFromObject(pool)
	waitCtx, cancel := context.WithTimeout(ctx, 6*time.Minute)
	defer cancel()
	_, err = fixture.WaitForReadyFastletPods(waitCtx, poolKey, 2)
	requireNoError(t, err, "wait for old replicas")
	original := drainSandbox(namespace, "original", pool.Name, "docker.io/library/alpine:latest")
	requireNoError(t, kube.Create(ctx, original), "create long-lived old Sandbox")
	busyUID := waitAssigned(ctx, t, fixture, original).Status.Placement.FastletPodUID
	labels := client.MatchingLabels{"fast-sandbox.io/pool": pool.Name}
	var pods corev1.PodList
	requireNoError(t, kube.List(ctx, &pods, client.InNamespace(namespace), labels), "list old Fastlets")
	var idle corev1.Pod
	for _, pod := range pods.Items {
		if pod.UID != busyUID {
			idle = pod
			break
		}
	}
	if idle.UID == "" {
		t.Fatal("missing idle old Fastlet")
	}
	idleKey := client.ObjectKeyFromObject(&idle)
	const holdFinalizer = "drain-e2e.fast-sandbox.io/hold-early-removal"
	requireNoError(t, addPodFinalizer(ctx, kube, idleKey, holdFinalizer), "hold old Fastlet removal across leader change")
	defer func() { _ = removePodFinalizer(ctx, kube, idleKey, holdFinalizer) }()
	oldRevision := idle.Annotations[placement.AnnotationPodTemplateHash]
	requireNoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := kube.Get(ctx, poolKey, pool); err != nil {
			return err
		}
		pool.Spec.MaxSandboxesPerPod = 1
		return kube.Update(ctx, pool)
	}), "start compatible rollout with a smaller target template")

	var surge corev1.Pod
	var drainID string
	requireNoError(t, wait.PollUntilContextTimeout(waitCtx, 250*time.Millisecond, 130*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := kube.Get(ctx, poolKey, pool); err != nil {
			return false, err
		}
		if err := kube.List(ctx, &pods, client.InNamespace(namespace), labels); err != nil {
			return false, err
		}
		for _, pod := range pods.Items {
			if pod.Annotations[placement.AnnotationPodTemplateHash] != oldRevision {
				surge = pod
			}
		}
		reservation, held, err := placement.PoolEarlyRemovalFromAnnotation(pool)
		if err != nil || !held || surge.UID == "" || surge.Spec.NodeName != "" {
			return false, err
		}
		if reservation.OldPodUID != string(idle.UID) {
			return false, fmt.Errorf("unexpected reserved Fastlet UID %s, want %s", reservation.OldPodUID, idle.UID)
		}
		drainID = reservation.DrainID
		if err := kube.Get(ctx, idleKey, &idle); err != nil {
			return false, err
		}
		return idle.Annotations[placement.AnnotationDrainAckedID] == drainID && idle.DeletionTimestamp != nil, nil
	}), "wait for acknowledged early removal with the original surge still Pending")
	firstSurge := surge.UID
	requireNoError(t, wait.PollUntilContextTimeout(waitCtx, 250*time.Millisecond, 15*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := kube.Get(ctx, poolKey, pool); err != nil {
			return false, err
		}
		upgrade := pool.Status.Upgrade
		reservation, held, err := placement.PoolEarlyRemovalFromAnnotation(pool)
		return upgrade != nil && upgrade.Phase == apiv1alpha2.PoolUpgradePhaseBlocked &&
			upgrade.Desired == 2 && upgrade.Updated == 1 && upgrade.Ready == 0 && upgrade.Outdated == 1 && upgrade.Surge == 1 &&
			strings.Contains(upgrade.Message, surge.Name) && held && reservation.OldPodUID == string(idle.UID), err
	}), "report the scheduler still blocked while keeping the single removal reservation")
	restartControllerLeader(ctx, t, kube)
	requireNoError(t, kube.Get(ctx, poolKey, pool), "read Pool after leader change")
	reservation, held, err := placement.PoolEarlyRemovalFromAnnotation(pool)
	requireNoError(t, err, "decode the removal reservation after leader change")
	if !held || reservation.OldPodUID != string(idle.UID) || reservation.DrainID != drainID {
		t.Fatalf("leader change lost early-removal reservation: %+v", reservation)
	}
	if retarget {
		surge = retargetPendingSurge(waitCtx, t, kube, pool, surge, reservation)
		firstSurge = surge.UID
	}
	requireNoError(t, removePodFinalizer(ctx, kube, idleKey, holdFinalizer), "free the blocked node")
	requireNoError(t, wait.PollUntilContextTimeout(waitCtx, 250*time.Millisecond, 100*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := kube.Get(ctx, client.ObjectKeyFromObject(&surge), &surge); err != nil {
			return false, err
		}
		if err := kube.Get(ctx, poolKey, pool); err != nil {
			return false, err
		}
		_, held, err := placement.PoolEarlyRemovalFromAnnotation(pool)
		return surge.UID == firstSurge && podReady(&surge) && !held, err
	}), "observe the same surge UID becoming available and releasing the reservation")
	t.Logf("retired old Fastlet %s with drain ID %s; Pending surge %s filled the reserved position", idle.UID, drainID, firstSurge)
	checkMixedResourceAdmission(waitCtx, t, kube, fixture, pool, busyUID, firstSurge)
	finishResourceAwareRollout(waitCtx, t, kube, fixture, pool, original, busyUID, surge.Annotations[placement.AnnotationPodTemplateHash])
}

func retargetPendingSurge(ctx context.Context, t *testing.T, kube client.Client, pool *apiv1alpha2.SandboxPool,
	obsolete corev1.Pod, reservation placement.PoolEarlyRemoval,
) corev1.Pod {
	t.Helper()
	poolKey := client.ObjectKeyFromObject(pool)
	requireNoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := kube.Get(ctx, poolKey, pool); err != nil {
			return err
		}
		pool.Spec.FastletTemplate.Annotations = map[string]string{"drain-e2e.fast-sandbox.io/retarget": "latest"}
		return kube.Update(ctx, pool)
	}), "retarget the Pool while the first surge is unbound")
	var replacement corev1.Pod
	requireNoError(t, wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 60*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := kube.Get(ctx, poolKey, pool); err != nil {
			return false, err
		}
		upgrade := pool.Status.Upgrade
		current, held, err := placement.PoolEarlyRemovalFromAnnotation(pool)
		if err != nil {
			return false, err
		}
		if !held || current != reservation {
			return false, fmt.Errorf("retarget changed the held removal: %+v", current)
		}
		if upgrade == nil {
			return false, nil
		}
		var old corev1.Pod
		if err := kube.Get(ctx, client.ObjectKeyFromObject(&obsolete), &old); !apierrors.IsNotFound(err) {
			return false, err
		}
		var pods corev1.PodList
		if err := kube.List(ctx, &pods, client.InNamespace(pool.Namespace), client.MatchingLabels{"fast-sandbox.io/pool": pool.Name}); err != nil {
			return false, err
		}
		for _, pod := range pods.Items {
			if upgrade.TargetRevision != reservation.TargetRevision &&
				pod.Annotations[placement.AnnotationPodTemplateHash] == upgrade.TargetRevision && pod.UID != obsolete.UID && pod.Spec.NodeName == "" {
				replacement = pod
				return true, nil
			}
		}
		return false, nil
	}), "remove the obsolete unbound surge while retaining the original reservation")
	t.Logf("retarget removed obsolete Pending surge %s and created %s while the reservation for %s stayed held",
		obsolete.UID, replacement.UID, reservation.OldPodUID)
	return replacement
}

func checkMixedResourceAdmission(ctx context.Context, t *testing.T, kube client.Client, fixture *fixtures.FixtureClient,
	pool *apiv1alpha2.SandboxPool, old, replacement types.UID,
) {
	t.Helper()
	endpoint, forward, err := e2eenv.StartControllerPortForward(ctx, testSuite.ControllerNamespace())
	requireNoError(t, err, "port-forward FastPath")
	defer func() { _ = forward.Cleanup() }()
	conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	requireNoError(t, err, "dial FastPath")
	defer conn.Close()
	fastPath := fastpathv2.NewFastPathServiceClient(conn)
	admitted := map[types.UID]int{}
	for i := range 3 {
		name := fmt.Sprintf("mixed-%d", i)
		sandbox := drainSandbox(pool.Namespace, name, pool.Name, "docker.io/library/alpine:latest")
		if i == 2 {
			requireNoError(t, kube.Create(ctx, sandbox), "create declarative Sandbox during mixed rollout")
		} else {
			request := &fastpathv2.CreateSandboxRequest{RequestId: name, Namespace: pool.Namespace, PoolRef: pool.Name,
				Image: sandbox.Spec.Image, Command: sandbox.Spec.Command}
			requireNoError(t, wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 35*time.Second, true, func(ctx context.Context) (bool, error) {
				_, err := fastPath.CreateSandbox(ctx, request)
				switch status.Code(err) {
				case codes.Unavailable, codes.ResourceExhausted:
					return false, nil
				default:
					return err == nil, err
				}
			}), "create FastPath Sandbox during mixed rollout")
		}
		admitted[waitAssigned(ctx, t, fixture, sandbox).Status.Placement.FastletPodUID]++
	}
	if admitted[old] == 0 || admitted[replacement] == 0 {
		t.Fatalf("mixed admission should use the old and new Fastlets, got %v", admitted)
	}
	t.Logf("mixed admission assignments: %v", admitted)
	for i := range 3 {
		key := client.ObjectKey{Namespace: pool.Namespace, Name: fmt.Sprintf("mixed-%d", i)}
		var sandbox apiv1alpha2.Sandbox
		requireNoError(t, kube.Get(ctx, key, &sandbox), "read mixed admission Sandbox")
		requireNoError(t, kube.Delete(ctx, &sandbox), "release mixed admission probe")
		requireNoError(t, fixture.WaitForSandboxDeleted(ctx, key), "wait for released mixed admission probe")
	}
}

func finishResourceAwareRollout(ctx context.Context, t *testing.T, kube client.Client, fixture *fixtures.FixtureClient,
	pool *apiv1alpha2.SandboxPool, original *apiv1alpha2.Sandbox, old types.UID, targetRevision string,
) {
	t.Helper()
	poolKey := client.ObjectKeyFromObject(pool)
	requireNoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := kube.Get(ctx, poolKey, pool); err != nil {
			return err
		}
		pool.Spec.Capacity.BufferMin = 1
		return kube.Update(ctx, pool)
	}), "allow a single replacement to take new requests")
	var pods corev1.PodList
	requireNoError(t, wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 60*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := kube.List(ctx, &pods, client.InNamespace(pool.Namespace), client.MatchingLabels{"fast-sandbox.io/pool": pool.Name}); err != nil {
			return false, err
		}
		for i := range pods.Items {
			pod := &pods.Items[i]
			drainID := pod.Annotations[placement.AnnotationDrainID]
			if pod.UID == old && placement.PodDrainRequested(pod) && drainID != "" && pod.Annotations[placement.AnnotationDrainAckedID] == drainID {
				return true, nil
			}
		}
		return false, nil
	}), "wait for old Fastlet to stop new admission")
	key := client.ObjectKeyFromObject(original)
	requireNoError(t, kube.Get(ctx, key, original), "read existing workload after old Fastlet drain")
	if original.Status.Runtime.State != apiv1alpha2.RuntimeReady || original.Status.Placement.FastletPodUID != old {
		t.Fatalf("drain disrupted an existing assignment: %+v", original.Status)
	}
	requireNoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := kube.Get(ctx, key, original); err != nil {
			return err
		}
		expiry := metav1.NewTime(time.Now().Add(5 * time.Second))
		original.Spec.ExpireTime = &expiry
		return kube.Update(ctx, original)
	}), "give old Sandbox a short TTL")
	stopped, err := fixture.WaitForSandbox(ctx, key, func(current *apiv1alpha2.Sandbox) bool {
		return current.Status.Runtime.State == apiv1alpha2.RuntimeStopped
	})
	requireNoError(t, err, "wait for the old Sandbox runtime to stop at TTL")
	t.Logf("Sandbox %s stopped at TTL after serving on old Fastlet %s", stopped.UID, old)
	requireNoError(t, wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 100*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := kube.Get(ctx, poolKey, pool); err != nil {
			return false, err
		}
		upgrade := pool.Status.Upgrade
		_, held, err := placement.PoolEarlyRemovalFromAnnotation(pool)
		return pool.Status.FastletRevision == targetRevision && upgrade != nil && upgrade.Phase == apiv1alpha2.PoolUpgradePhaseCompleted &&
			upgrade.Outdated == 0 && upgrade.Ready >= upgrade.Desired && !held, err
	}), "wait for new-only admission and both replacement Pods")
}

func TestResourceAwareScaleDownSwitchesToEmptyFastlet(t *testing.T) {
	suiteenv.RequireBasic(t)
	feature := features.New("resource-aware-switch-drain").WithLabel("suite", "drain").
		Assess("recover an occupied Fastlet before retiring an empty Fastlet", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			checkResourceAwareDrainSwitch(ctx, t, true)
			return ctx
		}).Feature()
	testSuite.Env().Test(t, feature)
}

func TestResourceAwareScaleDownSwitchesAfterEmptyObservation(t *testing.T) {
	suiteenv.RequireBasic(t)
	feature := features.New("resource-aware-switch-empty").WithLabel("suite", "drain").
		Assess("switch ordinary drain when the alternate empties without new demand", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			checkResourceAwareDrainSwitch(ctx, t, false)
			return ctx
		}).Feature()
	testSuite.Env().Test(t, feature)
}

func checkResourceAwareDrainSwitch(ctx context.Context, t *testing.T, checkArrival bool) {
	t.Helper()
	kube := testSuite.MustKubeClient(t)
	namespace := testSuite.AllocateNamespace("switch-drain")
	requireNoError(t, kube.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}), "create drain switch namespace")
	defer suiteenv.DeleteNamespace(ctx, t, kube, namespace)
	fixture := fixtures.New(kube, fixtures.WithPollInterval(250*time.Millisecond))
	pool := resourceAwareDrainPool(namespace)
	pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 3, PoolMax: 3, BufferMax: 1}
	_, err := fixture.CreateSandboxPool(ctx, namespace, pool)
	requireNoError(t, err, "create three-Fastlet Pool")
	poolKey := client.ObjectKeyFromObject(pool)
	waitCtx, cancel := context.WithTimeout(ctx, 6*time.Minute)
	defer cancel()
	_, err = fixture.WaitForReadyFastletPods(waitCtx, poolKey, 3)
	requireNoError(t, err, "wait for three Fastlets")

	retained := prepareDrainSwitchWorkloads(waitCtx, t, kube, fixture, pool, checkArrival)
	original, toEmpty := retained[0], retained[1]
	for i, sandbox := range retained {
		delay := 10 * time.Minute
		if i == 0 {
			delay = 4 * time.Minute
		}
		expires := metav1.NewTime(time.Now().Add(delay))
		requireNoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
			if err := kube.Get(ctx, client.ObjectKeyFromObject(sandbox), sandbox); err != nil {
				return err
			}
			sandbox.Spec.ExpireTime = &expires
			return kube.Update(ctx, sandbox)
		}), "set Sandbox expiry for deterministic drain ranking")
	}
	fromKey := client.ObjectKey{Namespace: namespace, Name: original.Status.Placement.FastletName}
	toKey := client.ObjectKey{Namespace: namespace, Name: toEmpty.Status.Placement.FastletName}
	const hold = "drain-e2e.fast-sandbox.io/observe-switch"
	requireNoError(t, addPodFinalizer(ctx, kube, toKey, hold), "keep the new drain visible through Delete")
	defer func() { _ = removePodFinalizer(ctx, kube, toKey, hold) }()
	requireNoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := kube.Get(ctx, poolKey, pool); err != nil {
			return err
		}
		pool.Spec.Capacity.PoolMin = 2
		return kube.Update(ctx, pool)
	}), "allow one ordinary removal")
	from := waitForDrainingPod(waitCtx, t, kube, namespace, pool.Name, 100*time.Second)
	if from.Name != fromKey.Name || from.Annotations[placement.AnnotationDrainAckedID] != from.Annotations[placement.AnnotationDrainID] {
		t.Fatalf("expected the first matching drain ACK on the Fastlet with earliest TTL, got %s", from.Name)
	}

	var arriving *apiv1alpha2.Sandbox
	if checkArrival {
		arriving = drainSandbox(namespace, "arrives-before-switch", pool.Name, "docker.io/library/alpine:latest")
		requireNoError(t, kube.Create(ctx, arriving), "create a Sandbox before the alternate could be selected")
		arriving = waitAssigned(waitCtx, t, fixture, arriving)
		if arriving.Status.Placement.FastletPodUID != toEmpty.Status.Placement.FastletPodUID {
			t.Fatalf("the arriving Sandbox did not use the alternate Fastlet: %+v", arriving.Status.Placement)
		}
	}
	requireNoError(t, kube.Delete(ctx, toEmpty), "release the alternate Fastlet's original workload")
	requireNoError(t, fixture.WaitForSandboxDeleted(waitCtx, client.ObjectKeyFromObject(toEmpty)), "observe the original workload exit")
	if arriving != nil {
		verifyCandidateStillServing(waitCtx, t, kube, toKey, arriving)
		requireNoError(t, kube.Delete(ctx, arriving), "make the alternate Fastlet fully empty")
		requireNoError(t, fixture.WaitForSandboxDeleted(waitCtx, client.ObjectKeyFromObject(arriving)), "observe the arriving workload exit")
	}
	var to corev1.Pod
	requireNoError(t, wait.PollUntilContextTimeout(waitCtx, 250*time.Millisecond, 80*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := kube.Get(ctx, fromKey, &from); err != nil {
			return false, err
		}
		if err := kube.Get(ctx, toKey, &to); err != nil {
			return false, err
		}
		id := to.Annotations[placement.AnnotationDrainID]
		return !placement.PodDrainRequested(&from) && podReady(&from) && to.DeletionTimestamp != nil &&
			id != "" && to.Annotations[placement.AnnotationDrainAckedID] == id, nil
	}), "observe recovery of the first Fastlet and matching empty ACK before deleting the second")
	if !checkArrival && !strings.HasSuffix(from.Annotations["fast-sandbox.io/pool-recovery"], "/switch") {
		t.Fatalf("expected recovery to switch candidates, got %q", from.Annotations["fast-sandbox.io/pool-recovery"])
	}
	requireNoError(t, kube.Get(ctx, client.ObjectKeyFromObject(original), original), "read preserved Sandbox")
	if original.Status.Runtime.State != apiv1alpha2.RuntimeReady || original.Status.Placement.FastletPodUID != from.UID {
		t.Fatalf("drain switch changed the original assignment: %+v", original.Status)
	}
	t.Logf("recovered occupied Fastlet %s; removed %s with ACK %s", from.UID, to.UID, to.Annotations[placement.AnnotationDrainAckedID])
}

func verifyCandidateStillServing(ctx context.Context, t *testing.T, kube client.Client, key client.ObjectKey, sandbox *apiv1alpha2.Sandbox) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		var candidate corev1.Pod
		requireNoError(t, kube.Get(ctx, key, &candidate), "read alternate Fastlet with new Sandbox")
		if placement.PodDrainRequested(&candidate) || candidate.DeletionTimestamp != nil {
			t.Fatalf("alternate Fastlet %s drained with new Sandbox %s still assigned", candidate.UID, sandbox.UID)
		}
		requireNoError(t, kube.Get(ctx, client.ObjectKeyFromObject(sandbox), sandbox), "read arriving Sandbox")
		if sandbox.Status.Runtime.State != apiv1alpha2.RuntimeReady || sandbox.Status.Placement.FastletPodUID != candidate.UID {
			t.Fatalf("arriving Sandbox changed runtime or assignment: %+v", sandbox.Status)
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Logf("alternate Fastlet kept serving the newly assigned Sandbox %s before switching", sandbox.UID)
}

func prepareDrainSwitchWorkloads(ctx context.Context, t *testing.T, kube client.Client, fixture *fixtures.FixtureClient,
	pool *apiv1alpha2.SandboxPool, checkArrival bool,
) []*apiv1alpha2.Sandbox {
	t.Helper()
	seen := map[types.UID]bool{}
	var retained, extra []*apiv1alpha2.Sandbox
	for i := range 6 {
		sandbox := drainSandbox(pool.Namespace, fmt.Sprintf("switch-work-%d", i), pool.Name, "docker.io/library/alpine:latest")
		requireNoError(t, kube.Create(ctx, sandbox), "create workload for drain switch")
		placed := waitAssigned(ctx, t, fixture, sandbox)
		uid := placed.Status.Placement.FastletPodUID
		if seen[uid] {
			extra = append(extra, placed)
		} else {
			seen[uid] = true
			retained = append(retained, placed)
		}
	}
	if len(retained) != 3 {
		t.Fatalf("expected all three old Fastlets to have work, got %v", seen)
	}
	for _, sandbox := range extra {
		// Keep the third Fastlet full so the next Create must reach the alternate.
		if checkArrival && sandbox.Status.Placement.FastletPodUID == retained[2].Status.Placement.FastletPodUID {
			continue
		}
		requireNoError(t, kube.Delete(ctx, sandbox), "free one slot on a drain candidate")
		requireNoError(t, fixture.WaitForSandboxDeleted(ctx, client.ObjectKeyFromObject(sandbox)), "wait for duplicate workload exit")
	}
	return retained
}

func TestResourceAwarePartialSurgeBatch(t *testing.T) {
	suiteenv.RequireBasic(t)
	feature := features.New("resource-aware-partial-surge").WithLabel("suite", "drain").
		Assess("use one ready replacement while the rest of the surge stays unschedulable", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			checkResourceAwarePartialSurge(ctx, t)
			return ctx
		}).Feature()
	testSuite.Env().Test(t, feature)
}

func checkResourceAwarePartialSurge(ctx context.Context, t *testing.T) {
	t.Helper()
	kube := testSuite.MustKubeClient(t)
	namespace := testSuite.AllocateNamespace("partial-surge")
	requireNoError(t, kube.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}), "create partial-surge namespace")
	defer suiteenv.DeleteNamespace(ctx, t, kube, namespace)
	fixture := fixtures.New(kube, fixtures.WithPollInterval(250*time.Millisecond))
	pool := resourceAwareDrainPool(namespace)
	pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 5, PoolMax: 5, BufferMin: 1, BufferMax: 12}
	pool.Spec.UpgradeStrategy = &apiv1alpha2.PoolUpgradeStrategy{MaxSurge: 3}
	_, err := fixture.CreateSandboxPool(ctx, namespace, pool)
	requireNoError(t, err, "create five-Fastlet Pool")
	key := client.ObjectKeyFromObject(pool)
	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	_, err = fixture.WaitForReadyFastletPods(waitCtx, key, 5)
	requireNoError(t, err, "wait for five original Fastlets")
	labels := client.MatchingLabels{"fast-sandbox.io/pool": pool.Name}
	var originals corev1.PodList
	requireNoError(t, kube.List(ctx, &originals, client.InNamespace(namespace), labels), "list original Fastlets")
	oldRevision := originals.Items[0].Annotations[placement.AnnotationPodTemplateHash]
	node := originals.Items[0].Spec.NodeName
	const targetLabel = "drain-e2e.fast-sandbox.io/partial-surge"
	requireNoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := kube.Get(ctx, key, pool); err != nil {
			return err
		}
		pool.Spec.FastletTemplate.Labels = map[string]string{targetLabel: "target"}
		pool.Spec.FastletTemplate.Spec.NodeSelector = map[string]string{"kubernetes.io/hostname": node}
		pool.Spec.FastletTemplate.Spec.Affinity = &corev1.Affinity{
			PodAntiAffinity: &corev1.PodAntiAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
				TopologyKey: "kubernetes.io/hostname", LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{targetLabel: "target"}},
			}}},
		}
		return kube.Update(ctx, pool)
	}), "allow only one desired Fastlet to schedule")

	var peak, pending int
	var replacement types.UID
	var firstBlocked time.Time
	requireNoError(t, wait.PollUntilContextTimeout(waitCtx, 250*time.Millisecond, 90*time.Second, true, func(ctx context.Context) (bool, error) {
		var pods corev1.PodList
		if err := kube.List(ctx, &pods, client.InNamespace(namespace), labels); err != nil {
			return false, err
		}
		live, old, drainingOld, blocked, adopted := observePartialSurge(pods.Items, oldRevision)
		pending, replacement = blocked, adopted
		peak = max(peak, live)
		if live > 8 {
			return false, fmt.Errorf("the Pool has %d non-terminating Fastlets above the 5+3 limit", live)
		}
		if old == 4 && drainingOld > 0 {
			return false, fmt.Errorf("%d remaining old Fastlets stopped serving without a usable replacement", drainingOld)
		}
		if pending < 2 {
			firstBlocked = time.Time{}
			return false, nil
		}
		if firstBlocked.IsZero() {
			firstBlocked = time.Now()
		}
		if err := kube.Get(ctx, key, pool); err != nil {
			return false, err
		}
		reservation, held, err := placement.PoolEarlyRemovalFromAnnotation(pool)
		if err != nil {
			return false, err
		}
		if held {
			return false, fmt.Errorf("changed scheduling declarations triggered an early removal: %+v", reservation)
		}
		return peak == 8 && old == 4 && replacement != "" && time.Since(firstBlocked) >= 35*time.Second, nil
	}), "observe bounded surge, one normal replacement and no early removal with changed affinity")
	t.Logf("5+3 non-terminating Fastlets peaked at %d; adopted Ready replacement %s while %d target Pods stayed unschedulable", peak, replacement, pending)
}

func observePartialSurge(pods []corev1.Pod, oldRevision string) (live, old, drainingOld, pending int, replacement types.UID) {
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil {
			continue
		}
		live++
		if pod.Annotations[placement.AnnotationPodTemplateHash] == oldRevision {
			old++
			if placement.PodDrainRequested(&pod) {
				drainingOld++
			}
		} else if podReady(&pod) && pod.Annotations["fast-sandbox.io/pool-adoption"] != "" {
			replacement = pod.UID
		} else if pod.Spec.NodeName == "" {
			for _, condition := range pod.Status.Conditions {
				if condition.Type == corev1.PodScheduled && condition.Status == corev1.ConditionFalse && condition.Reason == corev1.PodReasonUnschedulable {
					pending++
					break
				}
			}
		}
	}
	return live, old, drainingOld, pending, replacement
}

func TestResourceAwareRolloutRetiresWithFullReplacement(t *testing.T) {
	suiteenv.RequireBasic(t)
	feature := features.New("resource-aware-full-replacement").WithLabel("suite", "drain").
		Assess("retire the drained old Fastlet while the adopted replacement is full", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			checkResourceAwareFullReplacement(ctx, t)
			return ctx
		}).Feature()
	testSuite.Env().Test(t, feature)
}

func checkResourceAwareFullReplacement(ctx context.Context, t *testing.T) {
	t.Helper()
	kube := testSuite.MustKubeClient(t)
	namespace := testSuite.AllocateNamespace("full-replacement")
	requireNoError(t, kube.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}), "create rollout namespace")
	defer suiteenv.DeleteNamespace(ctx, t, kube, namespace)
	fixture := fixtures.New(kube, fixtures.WithPollInterval(250*time.Millisecond))
	pool := resourceAwareDrainPool(namespace)
	pool.Spec.MaxSandboxesPerPod = 2
	pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 1}
	_, err := fixture.CreateSandboxPool(ctx, namespace, pool)
	requireNoError(t, err, "create 1/1 Pool with no buffer")
	key := client.ObjectKeyFromObject(pool)
	ctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	_, err = fixture.WaitForReadyFastletPods(ctx, key, 1)
	requireNoError(t, err, "wait for original Fastlet")
	oldSandbox := drainSandbox(namespace, "original", pool.Name, "docker.io/library/alpine:latest")
	requireNoError(t, kube.Create(ctx, oldSandbox), "create workload on old Fastlet")
	oldPlacement := waitAssigned(ctx, t, fixture, oldSandbox).Status.Placement
	oldKey := client.ObjectKey{Namespace: namespace, Name: oldPlacement.FastletName}
	requireNoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := kube.Get(ctx, key, pool); err != nil {
			return err
		}
		pool.Spec.MaxSandboxesPerPod = 1
		return kube.Update(ctx, pool)
	}), "roll out single-slot Fastlets")

	var replacement corev1.Pod
	var old corev1.Pod
	requireNoError(t, wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 70*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := kube.Get(ctx, oldKey, &old); err != nil {
			return false, err
		}
		id := old.Annotations[placement.AnnotationDrainID]
		if old.Annotations[placement.AnnotationDrainReason] != placement.DrainReasonPlannedUpgrade || id == "" {
			return false, nil
		}
		var pods corev1.PodList
		if err := kube.List(ctx, &pods, client.InNamespace(namespace), client.MatchingLabels{"fast-sandbox.io/pool": pool.Name}); err != nil {
			return false, err
		}
		for _, pod := range pods.Items {
			if pod.Annotations["fast-sandbox.io/pool-adoption"] == string(old.UID)+"/"+id && podReady(&pod) {
				replacement = pod
				return true, nil
			}
		}
		return false, nil
	}), "observe durable adoption while the original Sandbox keeps running")
	busy := drainSandbox(namespace, "fills-replacement", pool.Name, "docker.io/library/alpine:latest")
	requireNoError(t, kube.Create(ctx, busy), "fill the adopted replacement")
	if placement := waitAssigned(ctx, t, fixture, busy).Status.Placement; placement.FastletPodUID != replacement.UID {
		t.Fatalf("expected single-slot replacement %s, got %s", replacement.UID, placement.FastletPodUID)
	}
	t.Logf("old Pod %s drain %s; adopted single-slot Pod %s now runs Sandbox %s",
		old.UID, old.Annotations[placement.AnnotationDrainID], replacement.UID, busy.Name)

	// Let periodic Fastlet observations include the newly committed slot
	// before the original Sandbox releases the old Fastlet.
	requireNoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := kube.Get(ctx, client.ObjectKeyFromObject(oldSandbox), oldSandbox); err != nil {
			return err
		}
		expiry := metav1.NewTime(time.Now().Add(25 * time.Second))
		oldSandbox.Spec.ExpireTime = &expiry
		return kube.Update(ctx, oldSandbox)
	}), "schedule old Sandbox expiration after the full replacement is observed")
	_, err = fixture.WaitForSandbox(ctx, client.ObjectKeyFromObject(oldSandbox), func(current *apiv1alpha2.Sandbox) bool {
		return current.Status.Runtime.State == apiv1alpha2.RuntimeStopped
	})
	requireNoError(t, err, "wait for the original Sandbox to expire")
	t.Logf("original Sandbox stopped at TTL on %s", old.UID)
	requireNoError(t, wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		err := kube.Get(ctx, oldKey, &old)
		if err != nil && !apierrors.IsNotFound(err) {
			return false, err
		}
		if !apierrors.IsNotFound(err) {
			return false, nil
		}
		if err := kube.Get(ctx, key, pool); err != nil {
			return false, err
		}
		return pool.Status.FastletRevision == replacement.Annotations[placement.AnnotationPodTemplateHash] &&
			pool.Status.Upgrade != nil && pool.Status.Upgrade.Phase == apiv1alpha2.PoolUpgradePhaseCompleted, nil
	}), "old Fastlet must be deleted and rollout must complete with the replacement still full")
	if status := waitAssigned(ctx, t, fixture, busy).Status; status.Runtime.State != apiv1alpha2.RuntimeReady ||
		status.Placement.FastletPodUID != replacement.UID {
		t.Fatalf("replacement Sandbox lost its runtime or assignment: %+v", status)
	}
}

func TestResourceAwareRolloutRestoresDrainingTarget(t *testing.T) {
	suiteenv.RequireBasic(t)
	feature := features.New("resource-aware-rollback-drain").WithLabel("suite", "drain").
		Assess("restore the original Fastlet after its template becomes current again", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			checkResourceAwareRollbackDrain(ctx, t)
			return ctx
		}).Feature()
	testSuite.Env().Test(t, feature)
}

func checkResourceAwareRollbackDrain(ctx context.Context, t *testing.T) {
	t.Helper()
	kube := testSuite.MustKubeClient(t)
	namespace := testSuite.AllocateNamespace("rollback-drain")
	requireNoError(t, kube.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}), "create rollback namespace")
	defer suiteenv.DeleteNamespace(ctx, t, kube, namespace)
	fixture := fixtures.New(kube, fixtures.WithPollInterval(250*time.Millisecond))
	pool := resourceAwareDrainPool(namespace)
	pool.Spec.MaxSandboxesPerPod = 2
	pool.Spec.Capacity = apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 1}
	pool.Spec.UpgradeStrategy = &apiv1alpha2.PoolUpgradeStrategy{MaxSurge: 1}
	_, err := fixture.CreateSandboxPool(ctx, namespace, pool)
	requireNoError(t, err, "create 1/1 Pool")
	key := client.ObjectKeyFromObject(pool)
	ctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	_, err = fixture.WaitForReadyFastletPods(ctx, key, 1)
	requireNoError(t, err, "wait for original Fastlet")
	original := drainSandbox(namespace, "original", pool.Name, "docker.io/library/alpine:latest")
	requireNoError(t, kube.Create(ctx, original), "create original Sandbox")
	original = waitAssigned(ctx, t, fixture, original)

	oldKey := client.ObjectKey{Namespace: namespace, Name: original.Status.Placement.FastletName}
	var old, replacement corev1.Pod
	requireNoError(t, kube.Get(ctx, oldKey, &old), "read original Fastlet")
	oldUID, oldRevision := old.UID, old.Annotations[placement.AnnotationPodTemplateHash]
	setSlots := func(slots int32) error {
		return retry.RetryOnConflict(retry.DefaultRetry, func() error {
			if err := kube.Get(ctx, key, pool); err != nil {
				return err
			}
			pool.Spec.MaxSandboxesPerPod = slots
			return kube.Update(ctx, pool)
		})
	}
	requireNoError(t, setSlots(1), "roll out the single-slot template")
	var oldDrainID string
	requireNoError(t, wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 60*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := kube.Get(ctx, oldKey, &old); err != nil {
			return false, err
		}
		oldDrainID = old.Annotations[placement.AnnotationDrainID]
		if old.Annotations[placement.AnnotationDrainReason] != placement.DrainReasonPlannedUpgrade ||
			oldDrainID == "" || old.Annotations[placement.AnnotationDrainAckedID] != oldDrainID {
			return false, nil
		}
		var pods corev1.PodList
		if err := kube.List(ctx, &pods, client.InNamespace(namespace), client.MatchingLabels{"fast-sandbox.io/pool": pool.Name}); err != nil {
			return false, err
		}
		for _, pod := range pods.Items {
			if pod.Annotations["fast-sandbox.io/pool-adoption"] == string(oldUID)+"/"+oldDrainID && podReady(&pod) {
				replacement = pod
				return true, nil
			}
		}
		return false, nil
	}), "observe B Ready and owning A's slot after the matching drain ACK")
	replacementKey := client.ObjectKeyFromObject(&replacement)
	onReplacement := drainSandbox(namespace, "on-replacement", pool.Name, original.Spec.Image)
	requireNoError(t, kube.Create(ctx, onReplacement), "create a Sandbox while only B admits")
	onReplacement = waitAssigned(ctx, t, fixture, onReplacement)
	if onReplacement.Status.Placement.FastletPodUID != replacement.UID {
		t.Fatalf("expected a Sandbox on B %s, got %s", replacement.UID, onReplacement.Status.Placement.FastletPodUID)
	}
	t.Logf("A=%s drain=%s, B=%s adoption=%s", oldUID, oldDrainID, replacement.UID, replacement.Annotations["fast-sandbox.io/pool-adoption"])

	rolledBack := time.Now()
	requireNoError(t, setSlots(2), "restore the exact A template")
	requireNoError(t, wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := kube.Get(ctx, oldKey, &old); err != nil {
			return false, err
		}
		if old.UID != oldUID || old.DeletionTimestamp != nil {
			return false, fmt.Errorf("original A %s was replaced or deleted", oldUID)
		}
		if err := kube.Get(ctx, replacementKey, &replacement); err != nil {
			return false, err
		}
		id := replacement.Annotations[placement.AnnotationDrainID]
		return podReady(&old) && !placement.PodDrainRequested(&old) &&
			strings.HasSuffix(old.Annotations["fast-sandbox.io/pool-recovery"], "/"+oldDrainID) &&
			replacement.Annotations["fast-sandbox.io/pool-adoption"] == "" && replacement.Annotations["fast-sandbox.io/pool-surge"] == "true" &&
			id != "" && replacement.Annotations[placement.AnnotationDrainAckedID] == id, nil
	}), "restore the same A and release B's adoption before retiring B")
	t.Logf("A=%s recovered after %v, B=%s acknowledged drain=%s", oldUID, time.Since(rolledBack), replacement.UID,
		replacement.Annotations[placement.AnnotationDrainAckedID])

	endpoint, forward, err := e2eenv.StartControllerPortForward(ctx, testSuite.ControllerNamespace())
	requireNoError(t, err, "port-forward FastPath for the post-rollback request")
	defer func() { _ = forward.Cleanup() }()
	conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	requireNoError(t, err, "dial FastPath")
	defer conn.Close()
	probe := drainSandbox(namespace, "after-rollback", pool.Name, original.Spec.Image)
	fastPath := fastpathv2.NewFastPathServiceClient(conn)
	requireNoError(t, wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		_, err := fastPath.CreateSandbox(ctx, &fastpathv2.CreateSandboxRequest{
			RequestId: probe.Name, Namespace: namespace, PoolRef: pool.Name, Image: probe.Spec.Image, Command: probe.Spec.Command,
		})
		if status.Code(err) == codes.Unavailable || status.Code(err) == codes.ResourceExhausted {
			return false, nil
		}
		return err == nil, err
	}), "create a FastPath Sandbox after rollback")
	probe = waitAssigned(ctx, t, fixture, probe)
	if probe.Status.Placement.FastletPodUID != oldUID {
		t.Fatalf("post-rollback Sandbox must use A=%s, got %s", oldUID, probe.Status.Placement.FastletPodUID)
	}
	for _, sandbox := range []*apiv1alpha2.Sandbox{original, onReplacement} {
		priorUID := sandbox.Status.Placement.FastletPodUID
		requireNoError(t, kube.Get(ctx, client.ObjectKeyFromObject(sandbox), sandbox), "read the running Sandbox after rollback")
		if sandbox.Status.Runtime.State != apiv1alpha2.RuntimeReady || sandbox.Status.Placement.FastletPodUID != priorUID {
			t.Fatalf("rollback disrupted Sandbox %s: %+v", sandbox.Name, sandbox.Status)
		}
	}
	t.Logf("FastPath Sandbox %s is Ready on original A=%s while the B Sandbox is still Ready", probe.UID, oldUID)

	requireNoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := kube.Get(ctx, client.ObjectKeyFromObject(onReplacement), onReplacement); err != nil {
			return err
		}
		expiry := metav1.NewTime(time.Now().Add(5 * time.Second))
		onReplacement.Spec.ExpireTime = &expiry
		return kube.Update(ctx, onReplacement)
	}), "expire B's Sandbox")
	_, err = fixture.WaitForSandbox(ctx, client.ObjectKeyFromObject(onReplacement), func(current *apiv1alpha2.Sandbox) bool {
		return current.Status.Runtime.State == apiv1alpha2.RuntimeStopped
	})
	requireNoError(t, err, "wait for B's Sandbox to stop naturally")
	requireNoError(t, wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 45*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := kube.Get(ctx, replacementKey, &replacement); !apierrors.IsNotFound(err) {
			return false, err
		}
		if err := kube.Get(ctx, key, pool); err != nil {
			return false, err
		}
		upgrade := pool.Status.Upgrade
		_, held, err := placement.PoolEarlyRemovalFromAnnotation(pool)
		return pool.Status.FastletRevision == oldRevision && upgrade != nil &&
			upgrade.TargetRevision == oldRevision && upgrade.Phase == apiv1alpha2.PoolUpgradePhaseCompleted && !held, err
	}), "complete rollback on the original revision after B retires")
	for _, sandbox := range []*apiv1alpha2.Sandbox{original, probe, onReplacement} {
		requireNoError(t, kube.Delete(ctx, sandbox), "remove test Sandbox")
		requireNoError(t, fixture.WaitForSandboxDeleted(ctx, client.ObjectKeyFromObject(sandbox)), "wait for test Sandbox cleanup")
	}
}
