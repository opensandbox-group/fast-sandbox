package basicvalidation

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/fastlet/cache"
	"fast-sandbox/internal/fastletsettings"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	e2eenv "fast-sandbox/test/e2e/env"
	"fast-sandbox/test/e2e/support/fixtures"
	"fast-sandbox/test/e2e/support/suiteenv"
)

const (
	// Both tags are preloaded in kind so the runtime cache checks work offline.
	initialImage     = "docker.io/library/alpine:latest"
	addedImage       = "docker.io/library/alpine:3.19"
	settingsRevision = "fast-sandbox.io/settings-revision"
)

func TestPoolWarmImagesReachRuntimeCacheInventory(t *testing.T) {
	suiteenv.RequireBasic(t)
	feature := features.New("pool-warm-images").
		WithLabel("suite", "basic-validation").
		WithLabel("tier", "smoke").
		Assess("Fastlet asynchronously prepares Pool warmImages and reports the real runtime inventory", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			c := testSuite.MustKubeClient(t)
			pool := warmImagePool(testSuite.AllocateNamespace("warm-images"), "")
			_, baseURL := startWarmImagePool(ctx, t, c, pool)
			waitForWarmImages(ctx, t, c, pool, baseURL, 1)
			return ctx
		}).Feature()
	testSuite.Env().Test(t, feature)
}

func TestPoolWarmImagesInPlaceHotUpdate(t *testing.T) {
	suiteenv.RequireBasic(t)
	feature := features.New("pool-warm-images-in-place").
		WithLabel("suite", "basic-validation").
		WithLabel("tier", "smoke").
		Assess("push-v1 updates warmImages in place without recreating the Fastlet Pod", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			c := testSuite.MustKubeClient(t)
			pool := warmImagePool(testSuite.AllocateNamespace("warm-images-inplace"), apiv1alpha2.WarmImagesModePushV1)
			pod, baseURL := startWarmImagePool(ctx, t, c, pool)
			hb, initial := waitForWarmImages(ctx, t, c, pool, baseURL, 1)
			if !slices.Contains(hb.Capabilities, fastletapi.CapabilityInPlaceWarmImages) {
				t.Fatalf("missing in-place warmImages capability: %v", hb.Capabilities)
			}

			patch := client.MergeFrom(pool.DeepCopy())
			pool.Spec.WarmImages = []string{initialImage, addedImage}
			if err := c.Patch(ctx, pool, patch); err != nil {
				t.Fatalf("add warm image: %v", err)
			}
			hb, updated := waitForWarmImages(ctx, t, c, pool, baseURL, 2)
			assertPodUnchangedInPlace(ctx, t, c, pod, initial, updated)

			// An unrelated spec change must advance the Pool condition without another push.
			patch = client.MergeFrom(pool.DeepCopy())
			pool.Spec.Capacity.PoolMax = 2
			if err := c.Patch(ctx, pool, patch); err != nil {
				t.Fatalf("update poolMax: %v", err)
			}
			err := wait.PollUntilContextTimeout(ctx, 250*time.Millisecond, 3*time.Minute, true, func(ctx context.Context) (bool, error) {
				if err := c.Get(ctx, client.ObjectKeyFromObject(pool), updated); err != nil {
					return false, err
				}
				cond := meta.FindStatusCondition(updated.Status.Conditions, apiv1alpha2.PoolConditionWarmImagesSynced)
				if cond == nil || cond.ObservedGeneration < pool.Generation {
					return false, nil
				}
				if cond.Status != metav1.ConditionTrue || cond.Reason != apiv1alpha2.ReasonWarmImagesAllSynced || !warmImagePoolStatusReady(updated, pool.Spec.WarmImages) {
					return false, fmt.Errorf("poolMax edit regressed warmImages: %+v, %+v", cond, updated.Status.WarmImages)
				}
				return true, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			after, err := fetchFastletHeartbeat(ctx, baseURL)
			if err != nil {
				t.Fatal(err)
			}
			if after.WarmImagesGeneration != hb.WarmImagesGeneration {
				t.Fatalf("poolMax edit changed warmImagesGeneration from %d to %d", hb.WarmImagesGeneration, after.WarmImagesGeneration)
			}
			assertPodUnchangedInPlace(ctx, t, c, pod, initial, updated)

			patch = client.MergeFrom(pool.DeepCopy())
			pool.Spec.WarmImages = nil
			if err := c.Patch(ctx, pool, patch); err != nil {
				t.Fatalf("clear warm images: %v", err)
			}
			_, updated = waitForWarmImages(ctx, t, c, pool, baseURL, 2)
			assertPodUnchangedInPlace(ctx, t, c, pod, initial, updated)
			return ctx
		}).Feature()
	testSuite.Env().Test(t, feature)
}

func TestPoolWarmImagesInvalidModeReportsCondition(t *testing.T) {
	suiteenv.RequireBasic(t)
	feature := features.New("pool-warm-images-invalid-mode").
		WithLabel("suite", "basic-validation").
		WithLabel("tier", "smoke").
		Assess("unsupported warm-images-mode reports WarmImagesSynced=False and blocks Fastlet creation", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			c := testSuite.MustKubeClient(t)
			ns := testSuite.AllocateNamespace("warm-images-invalid-mode")
			createNamespace(ctx, t, c, ns)
			defer suiteenv.DeleteNamespace(ctx, t, c, ns)

			pool := warmImagePool(ns, "unsupported-mode")
			if err := c.Create(ctx, pool); err != nil {
				t.Fatalf("create invalid-mode Pool: %v", err)
			}
			waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			updated, err := fixtures.New(c).WaitForPoolCondition(waitCtx, client.ObjectKeyFromObject(pool), apiv1alpha2.PoolConditionWarmImagesSynced, metav1.ConditionFalse)
			if err != nil {
				t.Fatal(err)
			}
			cond := meta.FindStatusCondition(updated.Status.Conditions, apiv1alpha2.PoolConditionWarmImagesSynced)
			if cond.Reason != apiv1alpha2.ReasonInvalidWarmImagesMode {
				t.Fatalf("unexpected WarmImagesSynced condition: %+v", cond)
			}

			var pods corev1.PodList
			if err := c.List(ctx, &pods, client.InNamespace(ns), client.MatchingLabels{"fast-sandbox.io/pool": pool.Name}); err != nil {
				t.Fatal(err)
			}
			if len(pods.Items) != 0 {
				t.Fatalf("invalid mode created %d Fastlet Pods", len(pods.Items))
			}
			return ctx
		}).Feature()
	testSuite.Env().Test(t, feature)
}

func TestPoolWarmImagesInPlaceResourceAwareWithActiveSandbox(t *testing.T) {
	suiteenv.RequireBasic(t)
	feature := features.New("pool-warm-images-resource-aware-in-place").
		WithLabel("suite", "basic-validation").
		WithLabel("tier", "smoke").
		Assess("ResourceAware push-v1 Pool updates warmImages in place while an active Sandbox stays Ready", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			c := testSuite.MustKubeClient(t)
			ns := testSuite.AllocateNamespace("warm-images-ra-inplace")
			pool := warmImagePool(ns, apiv1alpha2.WarmImagesModePushV1)
			pool.Spec.MaxSandboxesPerPod = 2
			pool.Spec.SandboxResources = apiv1alpha2.NewResourceAwareSandboxResourceProfile(
				resource.MustParse("150m"), resource.MustParse("96Mi"), resource.MustParse("5"), resource.MustParse("1.5"), 64,
			)
			pool.Spec.FastletTemplate.Spec.Containers[0].Env = []corev1.EnvVar{
				{Name: "FAST_SANDBOX_MEMORY_HIGH_WATERMARK", Value: "0.99"},
				{Name: "FAST_SANDBOX_MEMORY_LOW_WATERMARK", Value: "0.95"},
				{Name: "FAST_SANDBOX_MEMORY_PSI_AVG10_THRESHOLD", Value: "0"},
				{Name: "FAST_SANDBOX_NODE_MEMORY_LOW_WATERMARK", Value: "0"},
				{Name: "FAST_SANDBOX_NODE_MEMORY_RECOVERY_WATERMARK", Value: "0"},
			}
			pod, baseURL := startWarmImagePool(ctx, t, c, pool)
			_, initial := waitForWarmImages(ctx, t, c, pool, baseURL, 1)

			sandbox := &apiv1alpha2.Sandbox{
				ObjectMeta: metav1.ObjectMeta{Name: "active-warm-sb", Namespace: ns},
				Spec:       apiv1alpha2.SandboxSpec{Image: initialImage, Command: []string{"/bin/sleep", "3600"}, PoolRef: pool.Name},
			}
			if err := c.Create(ctx, sandbox); err != nil {
				t.Fatalf("create active Sandbox: %v", err)
			}
			key := client.ObjectKeyFromObject(sandbox)
			fixture := fixtures.New(c)
			defer func() {
				delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				defer cancel()
				if err := c.Delete(delCtx, sandbox); client.IgnoreNotFound(err) != nil {
					t.Errorf("delete active Sandbox: %v", err)
				} else if err := fixture.WaitForSandboxDeleted(delCtx, key); err != nil {
					t.Error(err)
				}
			}()

			waitCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
			defer cancel()
			ready, err := fixture.WaitForSandboxRuntimeState(waitCtx, key, apiv1alpha2.RuntimeReady)
			if err != nil {
				t.Fatal(err)
			}
			if ready.Status.Placement.FastletPodUID != pod.UID {
				t.Fatalf("Sandbox placed on Fastlet %q, want %q", ready.Status.Placement.FastletPodUID, pod.UID)
			}

			patch := client.MergeFrom(pool.DeepCopy())
			pool.Spec.WarmImages = []string{initialImage, addedImage}
			if err := c.Patch(ctx, pool, patch); err != nil {
				t.Fatalf("add warm image: %v", err)
			}
			_, updated := waitForWarmImages(ctx, t, c, pool, baseURL, 2)
			assertPodUnchangedInPlace(ctx, t, c, pod, initial, updated)

			var after apiv1alpha2.Sandbox
			if err := c.Get(ctx, key, &after); err != nil {
				t.Fatal(err)
			}
			if after.Status.Runtime.State != apiv1alpha2.RuntimeReady || after.Status.Placement.FastletPodUID != pod.UID ||
				after.Status.Placement.Attempt != ready.Status.Placement.Attempt {
				t.Fatalf("Sandbox disrupted: state=%s placement=%+v, was %+v", after.Status.Runtime.State, after.Status.Placement, ready.Status.Placement)
			}
			return ctx
		}).Feature()
	testSuite.Env().Test(t, feature)
}

func TestPoolWarmImagesRollbackToStaticMode(t *testing.T) {
	suiteenv.RequireBasic(t)
	feature := features.New("pool-warm-images-rollback-static").
		WithLabel("suite", "basic-validation").
		WithLabel("tier", "smoke").
		Assess("removing push-v1 restores static warm-images.json and clears WarmImagesSynced", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			c := testSuite.MustKubeClient(t)
			pool := warmImagePool(testSuite.AllocateNamespace("warm-images-rollback"), apiv1alpha2.WarmImagesModePushV1)
			pod, baseURL := startWarmImagePool(ctx, t, c, pool)
			waitForWarmImages(ctx, t, c, pool, baseURL, 1)

			patch := client.MergeFrom(pool.DeepCopy())
			delete(pool.Spec.FastletTemplate.Annotations, apiv1alpha2.WarmImagesModeAnnotation)
			if err := c.Patch(ctx, pool, patch); err != nil {
				t.Fatalf("restore static mode: %v", err)
			}
			var pods corev1.PodList
			var current apiv1alpha2.SandboxPool
			err := wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 3*time.Minute, true, func(ctx context.Context) (bool, error) {
				if err := c.Get(ctx, client.ObjectKeyFromObject(pool), &current); err != nil {
					return false, err
				}
				if err := c.List(ctx, &pods, client.InNamespace(pool.Namespace), client.MatchingLabels{"fast-sandbox.io/pool": pool.Name}); err != nil {
					return false, err
				}
				return len(pods.Items) == 1 && pods.Items[0].UID != pod.UID && pods.Items[0].DeletionTimestamp == nil &&
					pods.Items[0].Annotations[apiv1alpha2.WarmImagesModeAnnotation] == "" &&
					meta.FindStatusCondition(current.Status.Conditions, apiv1alpha2.PoolConditionWarmImagesSynced) == nil &&
					warmImagePoolStatusReady(&current, pool.Spec.WarmImages), nil
			})
			if err != nil {
				t.Fatalf("rollback: %v (pods=%d, warmImages=%+v)", err, len(pods.Items), current.Status.WarmImages)
			}
			if got := readSettingsWarmImages(ctx, t, c, &pods.Items[0]); !strings.Contains(got, initialImage) {
				t.Fatalf("static warm-images.json = %q, want %q", got, initialImage)
			}
			return ctx
		}).Feature()
	testSuite.Env().Test(t, feature)
}

func warmImagePool(namespace, mode string) *apiv1alpha2.SandboxPool {
	pool := &apiv1alpha2.SandboxPool{
		ObjectMeta: metav1.ObjectMeta{Name: "warm-image-pool", Namespace: namespace},
		Spec: apiv1alpha2.SandboxPoolSpec{
			Capacity:           apiv1alpha2.PoolCapacity{PoolMin: 1, PoolMax: 1},
			MaxSandboxesPerPod: 1,
			Runtime:            apiv1alpha2.RuntimeContainer,
			SandboxResources:   suiteenv.SmallSandboxResourceProfile(),
			WarmImages:         []string{initialImage},
			FastletTemplate: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name: "fastlet", Image: suiteenv.FastletImage(), ImagePullPolicy: corev1.PullIfNotPresent,
			}}}},
		},
	}
	if mode != "" {
		pool.Spec.FastletTemplate.Annotations = map[string]string{apiv1alpha2.WarmImagesModeAnnotation: mode}
	}
	return pool
}

func startWarmImagePool(ctx context.Context, t *testing.T, c client.Client, pool *apiv1alpha2.SandboxPool) (*corev1.Pod, string) {
	t.Helper()
	createNamespace(ctx, t, c, pool.Namespace)
	t.Cleanup(func() { suiteenv.DeleteNamespace(ctx, t, c, pool.Namespace) })
	if err := c.Create(ctx, pool); err != nil {
		t.Fatalf("create Pool: %v", err)
	}
	waitForPoolReady(ctx, t, fixtures.New(c), pool.Namespace, pool.Name)
	pod := mustSinglePoolPod(ctx, t, c, pool)
	if pool.Spec.FastletTemplate.Annotations[apiv1alpha2.WarmImagesModeAnnotation] == apiv1alpha2.WarmImagesModePushV1 {
		if got := readSettingsWarmImages(ctx, t, c, pod); got != "[]" {
			t.Fatalf("push-v1 warm-images.json = %q, want []", got)
		}
		if pod.Annotations[settingsRevision] == "" {
			t.Fatal("missing Fastlet settings revision")
		}
	}
	baseURL, forward, err := e2eenv.StartPodPortForward(ctx, pool.Namespace, pod.Name, 5758)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := forward.Cleanup(); err != nil {
			t.Errorf("cleanup port-forward: %v", err)
		}
	})
	return pod, baseURL
}

func mustSinglePoolPod(ctx context.Context, t *testing.T, c client.Client, pool *apiv1alpha2.SandboxPool) *corev1.Pod {
	t.Helper()
	var pods corev1.PodList
	if err := c.List(ctx, &pods, client.InNamespace(pool.Namespace), client.MatchingLabels{"fast-sandbox.io/pool": pool.Name}); err != nil {
		t.Fatal(err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("Fastlet Pod count = %d, want 1", len(pods.Items))
	}
	return &pods.Items[0]
}

func readSettingsWarmImages(ctx context.Context, t *testing.T, c client.Client, pod *corev1.Pod) string {
	t.Helper()
	for _, vol := range pod.Spec.Volumes {
		if vol.Name == fastletsettings.VolumeName && vol.ConfigMap != nil {
			var cm corev1.ConfigMap
			if err := c.Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: vol.ConfigMap.Name}, &cm); err != nil {
				t.Fatal(err)
			}
			return cm.Data[fastletsettings.WarmImagesKey]
		}
	}
	t.Fatalf("Fastlet Pod %s has no settings ConfigMap", pod.Name)
	return ""
}

func assertPodUnchangedInPlace(ctx context.Context, t *testing.T, c client.Client, pod *corev1.Pod, initial, updated *apiv1alpha2.SandboxPool) {
	t.Helper()
	current := mustSinglePoolPod(ctx, t, c, updated)
	if current.Name != pod.Name || current.UID != pod.UID || current.DeletionTimestamp != nil {
		t.Fatalf("Fastlet Pod replaced or deleting: %s (%s), want %s (%s)", current.Name, current.UID, pod.Name, pod.UID)
	}
	if current.Annotations[settingsRevision] != pod.Annotations[settingsRevision] {
		t.Fatalf("Fastlet settings revision changed from %s to %s", pod.Annotations[settingsRevision], current.Annotations[settingsRevision])
	}
	rev := initial.Status.FastletRevision
	if rev == "" || updated.Status.FastletRevision != rev {
		t.Fatalf("Fastlet revision changed from %q to %q", rev, updated.Status.FastletRevision)
	}
	if u := updated.Status.Upgrade; u != nil && (u.Outdated > 0 || u.Surge > 0 || u.TargetRevision != rev) {
		t.Fatalf("unexpected Pool upgrade: %+v", u)
	}
}

func warmImagePoolStatusReady(pool *apiv1alpha2.SandboxPool, images []string) bool {
	if len(pool.Status.WarmImages) != len(images) {
		return false
	}
	for _, image := range images {
		if !slices.Contains(pool.Status.WarmImages, apiv1alpha2.WarmImageStatus{
			Image: image, DesiredFastlets: 1, CachedFastlets: 1, ObservedGeneration: pool.Generation,
		}) {
			return false
		}
	}
	return true
}

func waitForWarmImages(
	ctx context.Context, t *testing.T, c client.Client, pool *apiv1alpha2.SandboxPool, baseURL string, pulls float64,
) (*fastletapi.HeartbeatResponse, *apiv1alpha2.SandboxPool) {
	t.Helper()
	images := pool.Spec.WarmImages
	revision := fastletapi.WarmImagesRevision(images)
	dynamic := pool.Spec.FastletTemplate.Annotations[apiv1alpha2.WarmImagesModeAnnotation] == apiv1alpha2.WarmImagesModePushV1
	var hb *fastletapi.HeartbeatResponse
	var current apiv1alpha2.SandboxPool
	var cond *metav1.Condition
	var lastErr error
	err := wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 3*time.Minute, true, func(ctx context.Context) (bool, error) {
		if lastErr = c.Get(ctx, client.ObjectKeyFromObject(pool), &current); lastErr != nil {
			return false, nil
		}
		cond = meta.FindStatusCondition(current.Status.Conditions, apiv1alpha2.PoolConditionWarmImagesSynced)
		if dynamic && (cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != apiv1alpha2.ReasonWarmImagesAllSynced || cond.ObservedGeneration != pool.Generation) {
			return false, nil
		}
		if !warmImagePoolStatusReady(&current, images) {
			return false, nil
		}
		hb, lastErr = fetchFastletHeartbeat(ctx, baseURL)
		if lastErr != nil || (len(images) > 0 && !hb.Cache.Complete) {
			return false, nil
		}
		if dynamic && (hb.WarmImagesRevision != revision || len(hb.WarmImages) != len(images)) {
			return false, nil
		}
		for _, img := range images {
			if !slices.Contains(hb.Cache.Images, cache.NormalizeReference(img)) ||
				(dynamic && !slices.Contains(hb.WarmImages, fastletapi.WarmImageState{Image: img, State: "Cached"})) {
				return false, nil
			}
		}
		got, err := fetchSuccessfulWarmImagePulls(ctx, baseURL)
		if err != nil {
			lastErr = err
			return false, nil
		}
		if !dynamic {
			return got > 0, nil
		}
		if got != pulls {
			return false, fmt.Errorf("warm image pull successes = %.0f, want %.0f", got, pulls)
		}
		return true, nil
	})
	if err != nil {
		t.Fatalf("waiting for %v: %v (last error=%v condition=%+v status=%+v)", images, err, lastErr, cond, current.Status.WarmImages)
	}
	return hb, &current
}

func fetchFastletHeartbeat(ctx context.Context, baseURL string) (*fastletapi.HeartbeatResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/api/v2/fastlet/heartbeat?fullCache=true", nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("heartbeat status=%d", resp.StatusCode)
	}
	var hb fastletapi.HeartbeatResponse
	if err := json.NewDecoder(resp.Body).Decode(&hb); err != nil {
		return nil, err
	}
	return &hb, nil
}

func fetchSuccessfulWarmImagePulls(ctx context.Context, baseURL string) (float64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/metrics", nil)
	if err != nil {
		return 0, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("metrics status=%d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err
	}
	for line := range strings.SplitSeq(string(body), "\n") {
		if !strings.HasPrefix(line, `fast_sandbox_warm_image_pull_total{result="success"}`) {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			return 0, fmt.Errorf("unexpected warm image metric: %q", line)
		}
		return strconv.ParseFloat(fields[1], 64)
	}
	return 0, nil
}
