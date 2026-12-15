package fixtures

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
)

func (f *FixtureClient) CreateSandboxPool(ctx context.Context, namespace string, pool *apiv1alpha2.SandboxPool) (*apiv1alpha2.SandboxPool, error) {
	if pool.Namespace == "" {
		pool.Namespace = namespace
	}
	if err := f.client.Create(ctx, pool); err != nil {
		return nil, err
	}
	return pool, nil
}

func (f *FixtureClient) WaitForPoolCondition(ctx context.Context, name types.NamespacedName, conditionType string, status metav1.ConditionStatus) (*apiv1alpha2.SandboxPool, error) {
	ticker := time.NewTicker(f.pollInterval)
	defer ticker.Stop()
	var lastCondition *metav1.Condition
	for {
		pool := &apiv1alpha2.SandboxPool{}
		if err := f.client.Get(ctx, name, pool); err == nil {
			lastCondition = apiMeta.FindStatusCondition(pool.Status.Conditions, conditionType)
			if lastCondition != nil && lastCondition.Status == status {
				return pool, nil
			}
		}

		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("wait for SandboxPool condition %s=%s (last=%v): %w", conditionType, status, lastCondition, ctx.Err())
		case <-ticker.C:
		}
	}
}

func (f *FixtureClient) WaitForReadyFastletPods(ctx context.Context, name types.NamespacedName, minReady int32) (*apiv1alpha2.SandboxPool, error) {
	ticker := time.NewTicker(f.pollInterval)
	defer ticker.Stop()

	var lastStatusReady, lastPodReady int32
	var lastErr error
	for {
		pool := &apiv1alpha2.SandboxPool{}
		if err := f.client.Get(ctx, name, pool); err == nil {
			lastErr = nil
			lastStatusReady = pool.Status.ReadyPods
			if pool.Status.ReadyPods >= minReady {
				return pool, nil
			}
			readyPods, podErr := f.countReadyFastletPods(ctx, name)
			if podErr == nil {
				lastPodReady = readyPods
				if readyPods >= minReady {
					return pool, nil
				}
			} else {
				lastErr = podErr
			}
		} else {
			lastErr = err
		}

		select {
		case <-ctx.Done():
			if lastErr != nil {
				return nil, fmt.Errorf("wait for %d ready fastlet pods in pool %s/%s (statusReady=%d, podReady=%d, lastErr=%s): %w", minReady, name.Namespace, name.Name, lastStatusReady, lastPodReady, lastErr.Error(), ctx.Err())
			}
			return nil, fmt.Errorf("wait for %d ready fastlet pods in pool %s/%s (statusReady=%d, podReady=%d): %w", minReady, name.Namespace, name.Name, lastStatusReady, lastPodReady, ctx.Err())
		case <-ticker.C:
		}
	}
}

func (f *FixtureClient) countReadyFastletPods(ctx context.Context, name types.NamespacedName) (int32, error) {
	podList := &corev1.PodList{}
	if err := f.client.List(ctx, podList,
		client.InNamespace(name.Namespace),
		client.MatchingLabels{"fast-sandbox.io/pool": name.Name},
	); err != nil {
		return 0, err
	}

	var ready int32
	for _, pod := range podList.Items {
		if isPodReady(pod) {
			ready++
		}
	}
	return ready, nil
}

func isPodReady(pod corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}
