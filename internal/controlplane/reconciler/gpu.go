package reconciler

import (
	"fmt"
	"path/filepath"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"tags.cncf.io/container-device-interface/pkg/cdi"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/controlplane/placement"
	"fast-sandbox/internal/runtimeenv"
)

const nvidiaGPU corev1.ResourceName = "nvidia.com/gpu"

func reservedGPUStoragePaths() map[string]string {
	return map[string]string{
		"gpu-pod-resources": runtimecatalog.GPUPodResourcesMountPath,
		"gpu-cdi-etc":       cdi.DefaultStaticDir,
		"gpu-cdi-run":       cdi.DefaultDynamicDir,
		"gpu-leases":        runtimecatalog.GPUStateRoot,
	}
}

func gpuFastletReady(pod *corev1.Pod, info placement.FastletInfo, now time.Time) bool {
	return pod.Status.Phase == corev1.PodRunning && pod.DeletionTimestamp == nil &&
		podConditionTrue(pod.Status.Conditions, corev1.PodReady) && !placement.PodDrainRequested(pod) &&
		info.PodReady && info.RuntimeReady && info.InfraReady && !info.Draining && !info.DrainRequested &&
		!info.LastHeartbeat.IsZero() && now.Sub(info.LastHeartbeat) <= placement.DefaultObservationStaleAfter
}

func gpuCurrentTemplatePodsReady(pods []corev1.Pod, desiredPodHash string, observed map[string]placement.FastletInfo, now time.Time) bool {
	found := false
	for i := range pods {
		pod := &pods[i]
		if !fastletPodTemplateCurrent(pod, desiredPodHash) {
			continue
		}
		if !gpuFastletReady(pod, observed[podIdentity(pod)], now) {
			return false
		}
		found = true
	}
	return found
}

// A GPU Pool has a fixed device cost per slot; both existing slot scheduling and
// Pool scaling therefore use the same Kubernetes-reserved device capacity.
func applyGPUResources(pool *apiv1alpha2.SandboxPool, plan runtimeenv.ResolvedRuntimePlan, pod *corev1.PodSpec) error {
	if err := pool.Spec.ValidateGPUContract(); err != nil {
		return err
	}
	count := pool.Spec.SandboxResources.GPUs
	if count == 0 {
		return nil
	}
	if requirements := pool.Spec.SandboxResources.GPURequirements; requirements != nil && requirements.Model != "" {
		if err := mergeNodeSelector(pod, map[string]string{"nvidia.com/gpu.product": requirements.Model}); err != nil {
			return fmt.Errorf("GPU model node selection: %w", err)
		}
	}
	owner := &pod.Containers[0]
	total := int64(count) * int64(pool.Spec.MaxSandboxesPerPod)
	quantity := *resource.NewQuantity(total, resource.DecimalSI)
	if owner.Resources.Requests == nil {
		owner.Resources.Requests = corev1.ResourceList{}
	}
	if owner.Resources.Limits == nil {
		owner.Resources.Limits = corev1.ResourceList{}
	}
	owner.Resources.Requests[nvidiaGPU] = quantity
	owner.Resources.Limits[nvidiaGPU] = quantity
	owner.Env = append(owner.Env, corev1.EnvVar{Name: "FAST_SANDBOX_GPU_CONTAINER_NAME", Value: owner.Name}, corev1.EnvVar{Name: "FAST_SANDBOX_GPU_EXPECTED_DEVICES", Value: strconv.FormatInt(total, 10)})
	directory := corev1.HostPathDirectory
	create := corev1.HostPathDirectoryOrCreate
	requirements := []runtimecatalog.HostPathRequirement{
		{Name: "gpu-pod-resources", HostPath: filepath.Join(plan.Kubelet.Root, "pod-resources"), MountPath: runtimecatalog.GPUPodResourcesMountPath, Type: directory, ReadOnly: true},
		{Name: "gpu-cdi-etc", HostPath: cdi.DefaultStaticDir, MountPath: cdi.DefaultStaticDir, Type: create, ReadOnly: true},
		{Name: "gpu-cdi-run", HostPath: cdi.DefaultDynamicDir, MountPath: cdi.DefaultDynamicDir, Type: create, ReadOnly: true},
		{Name: "gpu-leases", HostPath: runtimecatalog.GPUStateRoot, MountPath: runtimecatalog.GPUStateRoot, Type: create},
	}
	if plan.Kubelet.Root == "" {
		return fmt.Errorf("GPU Pool requires a kubelet root in the runtime environment")
	}
	return mergeRuntimeHostPaths(pod, owner, requirements)
}

// validateActiveGPUAllocation blocks live per-Pod GPU count and slot-factor
// changes while child Fastlet Pods exist, because each GPU Fastlet reserves a
// fixed device count while slot scheduling derives capacity from the current Pool spec.
func validateActiveGPUAllocation(pool *apiv1alpha2.SandboxPool, pods []corev1.Pod) error {
	wanted := int64(pool.Spec.SandboxResources.GPUs) * int64(pool.Spec.MaxSandboxesPerPod)
	for i := range pods {
		pod := &pods[i]
		if !metav1.IsControlledBy(pod, pool) || len(pod.Spec.Containers) == 0 {
			continue
		}
		var existing int64
		for j := range pod.Spec.Containers {
			qty := pod.Spec.Containers[j].Resources.Requests[nvidiaGPU]
			existing += qty.Value()
		}
		if existing != wanted && (existing > 0 || wanted > 0) {
			return fmt.Errorf(
				"cannot change per-Pod GPU allocation from %d to %d while Fastlet Pods are active; revert the Pool spec, scale to zero first, or create a new Pool",
				existing, wanted,
			)
		}
		if existing > 0 && wanted > 0 {
			if raw, ok := containerEnvValue(fastletContainerForPod(pool, pod).Env, "FASTLET_CAPACITY"); ok {
				capVal, err := strconv.ParseInt(raw, 10, 64)
				if err == nil && capVal == int64(pool.Spec.MaxSandboxesPerPod) {
					continue
				}
				if err == nil && capVal > 0 && existing%capVal == 0 {
					return fmt.Errorf("cannot change GPU allocation from gpus=%d/maxSandboxesPerPod=%d to gpus=%d/maxSandboxesPerPod=%d while Fastlet Pods are active; revert the Pool spec, scale to zero first, or create a new Pool",
						existing/capVal, capVal, pool.Spec.SandboxResources.GPUs, pool.Spec.MaxSandboxesPerPod)
				}
				return fmt.Errorf("cannot change maxSandboxesPerPod from %q to %d on an active GPU Pool; revert the Pool spec, scale to zero first, or create a new Pool",
					raw, pool.Spec.MaxSandboxesPerPod)
			}
		}
	}
	return nil
}

func fastletContainerForPod(pool *apiv1alpha2.SandboxPool, pod *corev1.Pod) *corev1.Container {
	var byTemplate, byCap *corev1.Container
	templateName := ""
	if len(pool.Spec.FastletTemplate.Spec.Containers) > 0 {
		templateName = pool.Spec.FastletTemplate.Spec.Containers[0].Name
	}
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		if name, ok := containerEnvValue(c.Env, "FAST_SANDBOX_GPU_CONTAINER_NAME"); ok && name != "" && name == c.Name {
			return c
		}
		if byTemplate == nil && templateName != "" && c.Name == templateName {
			byTemplate = c
		}
		if _, ok := containerEnvValue(c.Env, "FASTLET_CAPACITY"); byCap == nil && ok {
			byCap = c
		}
	}
	if byTemplate != nil {
		return byTemplate
	}
	if byCap != nil {
		return byCap
	}
	return &pod.Spec.Containers[0]
}

func containerEnvValue(env []corev1.EnvVar, name string) (string, bool) {
	for _, item := range env {
		if item.Name == name {
			return item.Value, true
		}
	}
	return "", false
}
