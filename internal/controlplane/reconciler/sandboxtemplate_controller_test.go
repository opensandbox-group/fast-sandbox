package reconciler

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/artifactstore"
	"fast-sandbox/internal/runtimeenv"
)

func newSandboxTemplate(namespace, name string) *apiv1alpha2.SandboxTemplate {
	return &apiv1alpha2.SandboxTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, UID: "template-uid", Generation: 1},
		Spec: apiv1alpha2.SandboxTemplateSpec{
			Image:  "registry.example.com/sandbox:v1.0.0",
			Kernel: "vmlinux.bin",
			Machine: apiv1alpha2.MachineSpec{
				VCPU:   "4",
				Memory: "8Gi",
			},
			Readiness: apiv1alpha2.ReadinessSpec{WarmupSeconds: 60},
			Output: apiv1alpha2.OutputSpec{
				RootfsSize: "30Gi",
				Format:     apiv1alpha2.ArtifactFormatNative,
				Publish:    "s3://bucket/sandbox-images/",
			},
		},
	}
}

func newPublishSecret(namespace, name string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Data: map[string][]byte{
			"accessKeyId":     []byte("AKID"),
			"secretAccessKey": []byte("SKEY"),
			"endpoint":        []byte("https://s3.example.com"),
			"region":          []byte("cn-hangzhou"),
		},
	}
}

func newSandboxTemplateReconciler(t *testing.T, objects ...client.Object) *SandboxTemplateReconciler {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := apiv1alpha2.AddToScheme(scheme); err != nil {
		t.Fatalf("add v1alpha2 scheme: %v", err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add core scheme: %v", err)
	}
	if err := rbacv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add rbac scheme: %v", err)
	}
	return &SandboxTemplateReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).
			WithStatusSubresource(&apiv1alpha2.SandboxTemplate{}).
			WithObjects(objects...).Build(),
		Scheme:       scheme,
		BuilderImage: "fast-sandbox/sandboxtemplate-builder:dev",
		BuildTTL:     time.Hour,
	}
}

func reconcileOnce(t *testing.T, r *SandboxTemplateReconciler, key client.ObjectKey) ctrl.Result {
	t.Helper()
	result, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	if err != nil {
		t.Fatalf("reconcile: %v (%T) isNotFound=%v", err, err, apierrors.IsNotFound(err))
	}
	return result
}

func listBuilderPods(t *testing.T, r *SandboxTemplateReconciler, namespace string) []corev1.Pod {
	t.Helper()
	var pods corev1.PodList
	if err := r.List(context.Background(), &pods, client.InNamespace(namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	return pods.Items
}

// builderPodOwnerRefs returns the controller owner reference the reconcile
// loop stamps on build Pods (same shape as ctrl.SetControllerReference).
func builderPodOwnerRefs(template *apiv1alpha2.SandboxTemplate) []metav1.OwnerReference {
	return []metav1.OwnerReference{{
		APIVersion: apiv1alpha2.GroupVersion.String(),
		Kind:       "SandboxTemplate",
		Name:       template.Name,
		UID:        template.UID,
		Controller: ptr(true),
	}}
}

func TestSandboxTemplateReconcileCreatesPodAndTracksPhase(t *testing.T) {
	namespace, name := "tenant-a", "golden"
	template := newSandboxTemplate(namespace, name)
	template.Spec.Output.PublishSecretRef = &corev1.LocalObjectReference{Name: "publish-creds"}
	secret := newPublishSecret(namespace, "publish-creds")
	reconciler := newSandboxTemplateReconciler(t, template, secret)
	key := client.ObjectKey{Namespace: namespace, Name: name}

	// First reconcile: Pending → Building, and a build Pod is created in
	// the template's namespace with the publish credentials injected.
	reconcileOnce(t, reconciler, key)
	var updated apiv1alpha2.SandboxTemplate
	if err := reconciler.Get(context.Background(), key, &updated); err != nil {
		t.Fatalf("get template: %v", err)
	}
	if updated.Status.Phase != apiv1alpha2.SandboxTemplatePhaseBuilding {
		t.Fatalf("expected Building phase, got %s", updated.Status.Phase)
	}
	pods := listBuilderPods(t, reconciler, namespace)
	if len(pods) != 1 {
		t.Fatalf("expected one build pod in %s, got %d", namespace, len(pods))
	}
	pod := &pods[0]
	requireComponentLogging(t, &pod.Spec, "build")
	if pod.Namespace != namespace {
		t.Fatalf("expected the build pod in the template namespace, got %q", pod.Namespace)
	}
	if pod.Name != buildPodName(&updated) {
		t.Fatalf("expected deterministic pod name, got %q", pod.Name)
	}
	if pod.Labels[sandboxTemplateBuildLabel] != name {
		t.Fatalf("build pod missing template label")
	}
	if pod.Labels[sandboxTemplateNamespaceLabel] != namespace {
		t.Fatalf("build pod missing template namespace label")
	}
	if pod.Labels[sandboxTemplateGenerationLabel] != "1" {
		t.Fatalf("build pod missing generation label, got %q", pod.Labels[sandboxTemplateGenerationLabel])
	}
	// The Pod carries a controller owner reference to the template: deleting
	// the template cascades to it via the garbage collector.
	if len(pod.OwnerReferences) != 1 ||
		pod.OwnerReferences[0].UID != updated.UID ||
		pod.OwnerReferences[0].Controller == nil || !*pod.OwnerReferences[0].Controller {
		t.Fatalf("expected the build pod to be owned by the template, got %+v", pod.OwnerReferences)
	}
	// The builder RBAC is provisioned in the template's namespace.
	sa := &corev1.ServiceAccount{}
	if err := reconciler.Get(context.Background(), client.ObjectKey{Namespace: namespace, Name: sandboxTemplateBuilderServiceAccount}, sa); err != nil {
		t.Fatalf("expected builder serviceaccount in %s: %v", namespace, err)
	}
	binding := &rbacv1.RoleBinding{}
	if err := reconciler.Get(context.Background(), client.ObjectKey{Namespace: namespace, Name: sandboxTemplateBuilderServiceAccount}, binding); err != nil {
		t.Fatalf("expected builder rolebinding in %s: %v", namespace, err)
	}
	if binding.RoleRef.Name != sandboxTemplateBuilderServiceAccount || len(binding.Subjects) != 1 {
		t.Fatalf("unexpected builder rolebinding: %+v", binding)
	}

	// Protocol contract: the serialized SANDBOX_TEMPLATE_SPEC round-trips to
	// exactly the template's spec — the builder parses it as
	// SandboxTemplateSpec (not the wrapping CR).
	specJSON := ""
	for _, entry := range pod.Spec.Containers[0].Env {
		if entry.Name == builderImageEnv {
			specJSON = entry.Value
		}
	}
	if specJSON == "" {
		t.Fatalf("build pod missing %s env", builderImageEnv)
	}
	var specInPod apiv1alpha2.SandboxTemplateSpec
	if err := json.Unmarshal([]byte(specJSON), &specInPod); err != nil {
		t.Fatalf("SANDBOX_TEMPLATE_SPEC is not valid SandboxTemplateSpec JSON: %v", err)
	}
	if !reflect.DeepEqual(specInPod, template.Spec) {
		t.Fatalf("spec JSON round-trip mismatch:\n got %+v\nwant %+v", specInPod, template.Spec)
	}
	// The publish credentials are MOUNTED, not env-injected: the secret
	// volume carries the reference, and the builder is pointed at the mount.
	foundCredentialsVolume := false
	for _, volume := range pod.Spec.Volumes {
		if volume.Name != "publish-credentials" {
			continue
		}
		if volume.Secret == nil || volume.Secret.SecretName != "publish-creds" {
			t.Fatalf("expected a publish-credentials volume for secret publish-creds, got %+v", volume.VolumeSource)
		}
		foundCredentialsVolume = true
	}
	if !foundCredentialsVolume {
		t.Fatalf("expected a publish-credentials volume, got %+v", pod.Spec.Volumes)
	}
	foundCredentialsMount := false
	for _, mount := range pod.Spec.Containers[0].VolumeMounts {
		if mount.Name == "publish-credentials" && mount.MountPath == sandboxTemplatePublishSecretDir && mount.ReadOnly {
			foundCredentialsMount = true
		}
	}
	if !foundCredentialsMount {
		t.Fatalf("expected a read-only publish-credentials mount at %s, got %+v", sandboxTemplatePublishSecretDir, pod.Spec.Containers[0].VolumeMounts)
	}
	credentialsDirEnv := ""
	for _, entry := range pod.Spec.Containers[0].Env {
		if entry.ValueFrom != nil && entry.ValueFrom.SecretKeyRef != nil {
			t.Fatalf("secret %s/%s must not be env-injected", entry.ValueFrom.SecretKeyRef.Name, entry.ValueFrom.SecretKeyRef.Key)
		}
		if entry.Name == publishCredentialsDirEnv {
			credentialsDirEnv = entry.Value
		}
	}
	if credentialsDirEnv != sandboxTemplatePublishSecretDir {
		t.Fatalf("expected %s=%s, got %q", publishCredentialsDirEnv, sandboxTemplatePublishSecretDir, credentialsDirEnv)
	}

	// A duplicate reconcile must be a no-op (deterministic name + AlreadyExists).
	reconcileOnce(t, reconciler, key)
	if pods := listBuilderPods(t, reconciler, namespace); len(pods) != 1 {
		t.Fatalf("expected exactly one build pod after duplicate reconcile, got %d", len(pods))
	}

	// Pod succeeds with reported annotations → phase becomes Succeeded and
	// manifestRef/artifactDigest are consumed before cleanup.
	pod.Annotations = map[string]string{
		sandboxTemplateManifestRefAnnot:                   "s3://bucket/sandbox-images/abc123/manifest.json",
		sandboxTemplateArtifactDigestAnn:                  "deadbeef",
		apiv1alpha2.SandboxTemplateArtifactModeAnnotation: "RootfsOnly",
	}
	if err := reconciler.Update(context.Background(), pod); err != nil {
		t.Fatalf("update pod metadata: %v", err)
	}
	pod.Status.Phase = corev1.PodSucceeded
	if err := reconciler.Status().Update(context.Background(), pod); err != nil {
		t.Fatalf("update pod status: %v", err)
	}
	reconcileOnce(t, reconciler, key)
	if err := reconciler.Get(context.Background(), key, &updated); err != nil {
		t.Fatalf("get template: %v", err)
	}
	if updated.Status.Phase != apiv1alpha2.SandboxTemplatePhaseSucceeded {
		t.Fatalf("expected Succeeded phase, got %s", updated.Status.Phase)
	}
	if updated.Status.LastBuildTime == nil {
		t.Fatalf("expected LastBuildTime to be set")
	}
	if updated.Status.ManifestRef != "s3://bucket/sandbox-images/abc123/manifest.json" {
		t.Fatalf("expected ManifestRef to be consumed, got %q", updated.Status.ManifestRef)
	}
	if updated.Status.Mode != apiv1alpha2.SandboxSnapshotModeRootfsOnly {
		t.Fatalf("expected builder-reported RootfsOnly mode, got %q", updated.Status.Mode)
	}
	if updated.Status.ArtifactDigest != "deadbeef" {
		t.Fatalf("expected ArtifactDigest to be consumed, got %q", updated.Status.ArtifactDigest)
	}
	foundSucceeded := false
	for _, condition := range updated.Status.Conditions {
		if condition.Type == apiv1alpha2.SandboxTemplateConditionBuildSucceeded && condition.Status == "True" {
			foundSucceeded = true
			if condition.LastTransitionTime == nil {
				t.Fatalf("expected LastTransitionTime on the success condition")
			}
		}
	}
	if !foundSucceeded {
		t.Fatalf("expected a True BuildSucceeded condition on success")
	}

	// Terminal builds are no-ops, and the finished Pod is cleaned up.
	result := reconcileOnce(t, reconciler, key)
	if result.RequeueAfter != 0 {
		t.Fatalf("expected no requeue for terminal build, got %v", result.RequeueAfter)
	}
	if pods := listBuilderPods(t, reconciler, namespace); len(pods) != 0 {
		t.Fatalf("expected the finished pod to be cleaned up, got %d", len(pods))
	}
}

func TestSandboxTemplateReconcileFailedPod(t *testing.T) {
	waiting := func(reason, message string) corev1.ContainerStatus {
		return corev1.ContainerStatus{Name: "build", State: corev1.ContainerState{
			Waiting: &corev1.ContainerStateWaiting{Reason: reason, Message: message},
		}}
	}
	terminated := func(name, reason, message string, exitCode int32) corev1.ContainerStatus {
		return corev1.ContainerStatus{Name: name, State: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{Reason: reason, Message: message, ExitCode: exitCode},
		}}
	}
	cleanExit := terminated("sidecar", "Completed", "", 0)
	creating := waiting("ContainerCreating", "")
	for _, test := range []struct {
		name       string
		reason     string
		message    string
		containers []corev1.ContainerStatus
		want       string
	}{
		{
			name:       "eviction while waiting",
			reason:     "Evicted",
			message:    "Pod ephemeral local storage usage exceeds the total limit of containers 14Gi. ",
			containers: []corev1.ContainerStatus{creating},
			want:       "Evicted: Pod ephemeral local storage usage exceeds the total limit of containers 14Gi.",
		},
		{
			name:       "deadline with clean sidecar",
			reason:     "DeadlineExceeded",
			message:    "Pod was active longer than specified deadline",
			containers: []corev1.ContainerStatus{cleanExit, creating},
			want:       "DeadlineExceeded: Pod was active longer than specified deadline",
		},
		{
			name:    "no container statuses",
			reason:  "Evicted",
			message: "out of storage",
			want:    "Evicted: out of storage",
		},
		{
			name:       "reason alone",
			reason:     "DeadlineExceeded",
			containers: []corev1.ContainerStatus{waiting("PodInitializing", "")},
			want:       "DeadlineExceeded",
		},
		{
			name:       "duplicate waiting detail",
			reason:     " Evicted ",
			message:    "out of storage",
			containers: []corev1.ContainerStatus{waiting("Evicted", "out of storage")},
			want:       "Evicted: out of storage",
		},
		{
			name:       "actionable waiting error",
			reason:     "DeadlineExceeded",
			containers: []corev1.ContainerStatus{cleanExit, waiting("CreateContainerConfigError", "missing secret")},
			want:       "DeadlineExceeded | CreateContainerConfigError: missing secret",
		},
		{
			name:       "nonzero exit",
			reason:     "Evicted",
			message:    "out of storage",
			containers: []corev1.ContainerStatus{cleanExit, terminated("build", "Error", "write failed", 1)},
			want:       "Evicted: out of storage | Error (exit code 1): write failed",
		},
		{
			name:       "eviction with terminated builder",
			reason:     "Evicted",
			message:    "out of storage ",
			containers: []corev1.ContainerStatus{terminated("build", "Error", "", 143)},
			want:       "Evicted: out of storage | Error (exit code 143)",
		},
		{
			name:   "repeated container errors",
			reason: "DeadlineExceeded",
			containers: []corev1.ContainerStatus{
				terminated("build", "Error", "stopped", 143),
				terminated("sidecar", "Error", "stopped", 143),
			},
			want: "DeadlineExceeded | Error (exit code 143): stopped",
		},
		{
			name:       "only exit code is new",
			reason:     "Error",
			message:    "write failed",
			containers: []corev1.ContainerStatus{terminated("build", "Error", "write failed", 1)},
			want:       "Error: write failed | Error (exit code 1): write failed",
		},
		{
			name:   "same reason with different exits",
			reason: "Evicted",
			containers: []corev1.ContainerStatus{
				terminated("build", "Error", "write failed", 1),
				terminated("sidecar", "Error", "stopped", 143),
			},
			want: "Evicted | Error (exit code 1): write failed | Error (exit code 143): stopped",
		},
		{
			name:   "same reason and exit with different messages",
			reason: "Evicted",
			containers: []corev1.ContainerStatus{
				terminated("build", "Error", "write failed", 1),
				terminated("sidecar", "Error", "stopped", 1),
			},
			want: "Evicted | Error (exit code 1): write failed | Error (exit code 1): stopped",
		},
		{
			name:   "different reasons with the same exit",
			reason: "DeadlineExceeded",
			containers: []corev1.ContainerStatus{
				terminated("build", "OOMKilled", "", 137),
				terminated("sidecar", "Error", "", 137),
			},
			want: "DeadlineExceeded | OOMKilled (exit code 137) | Error (exit code 137)",
		},
		{
			name:       "empty termination reason",
			reason:     "Evicted",
			message:    "out of storage",
			containers: []corev1.ContainerStatus{terminated("build", "", "boom", 1)},
			want:       "Evicted: out of storage | (exit code 1): boom",
		},
		{
			name:       "waiting reason matches pod but message differs",
			reason:     "Evicted",
			message:    "node low on disk",
			containers: []corev1.ContainerStatus{waiting("Evicted", "container evicted")},
			want:       "Evicted: node low on disk | Evicted: container evicted",
		},
		{
			name:       "no pod reason with exit",
			containers: []corev1.ContainerStatus{terminated("build", "", "boom", 1)},
			want:       "build pod failed (exit code 1): boom",
		},
		{
			name:       "no pod reason while waiting",
			containers: []corev1.ContainerStatus{waiting("CreateContainerConfigError", "missing secret")},
			want:       "CreateContainerConfigError: missing secret",
		},
		{name: "no diagnostics", want: "build pod failed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			template := newSandboxTemplate("tenant-a", "broken")
			r := newSandboxTemplateReconciler(t, template)
			key := client.ObjectKeyFromObject(template)
			reconcileOnce(t, r, key)
			pods := listBuilderPods(t, r, template.Namespace)
			require.Len(t, pods, 1)
			pod := &pods[0]
			pod.Status = corev1.PodStatus{
				Phase:             corev1.PodFailed,
				Reason:            test.reason,
				Message:           test.message,
				ContainerStatuses: test.containers,
				StartTime:         ptr(metav1.Now()),
			}
			require.NoError(t, r.Status().Update(context.Background(), pod))

			reconcileOnce(t, r, key)
			var updated apiv1alpha2.SandboxTemplate
			require.NoError(t, r.Get(context.Background(), key, &updated))
			require.Equal(t, apiv1alpha2.SandboxTemplatePhaseFailed, updated.Status.Phase)
			condition := findBuildCondition(t, &updated)
			require.Equal(t, corev1.ConditionFalse, condition.Status)
			require.Equal(t, "PodFailed", condition.Reason)
			require.Equal(t, test.want, condition.Message)
			require.Len(t, listBuilderPods(t, r, template.Namespace), 1)
		})
	}
}

func TestSandboxTemplateReconcileIgnoresStaleGenerationPod(t *testing.T) {
	namespace, name := "tenant-a", "stale"
	template := newSandboxTemplate(namespace, name)
	reconciler := newSandboxTemplateReconciler(t, template)
	key := client.ObjectKey{Namespace: namespace, Name: name}

	// First reconcile creates a Pod for generation 1.
	reconcileOnce(t, reconciler, key)
	pods := listBuilderPods(t, reconciler, namespace)
	if len(pods) != 1 {
		t.Fatalf("expected one build pod, got %d", len(pods))
	}

	// Spec changes: generation 2, status reset. The running Pod for
	// generation 1 is superseded and deleted immediately; a fresh Pod for
	// generation 2 is created instead (no concurrent stale builders).
	if err := reconciler.Get(context.Background(), key, template); err != nil {
		t.Fatalf("get template: %v", err)
	}
	template.Generation = 2
	if err := reconciler.Update(context.Background(), template); err != nil {
		t.Fatalf("update template: %v", err)
	}
	reconcileOnce(t, reconciler, key)
	pods = listBuilderPods(t, reconciler, namespace)
	if len(pods) != 1 {
		t.Fatalf("expected the stale pod to be deleted and one fresh pod created, got %d", len(pods))
	}
	if pods[0].Labels[sandboxTemplateGenerationLabel] != "2" {
		t.Fatalf("expected a generation-2 build pod, got %q", pods[0].Labels[sandboxTemplateGenerationLabel])
	}
	reconcileOnce(t, reconciler, key)
	var updated apiv1alpha2.SandboxTemplate
	if err := reconciler.Get(context.Background(), key, &updated); err != nil {
		t.Fatalf("get template: %v", err)
	}
	if updated.Status.Phase != apiv1alpha2.SandboxTemplatePhaseBuilding {
		t.Fatalf("expected Building phase after generation bump, got %s", updated.Status.Phase)
	}
}

func TestSandboxTemplateReconcileBuildTTLRetainsPod(t *testing.T) {
	namespace, name := "tenant-a", "ttl"
	template := newSandboxTemplate(namespace, name)
	reconciler := newSandboxTemplateReconciler(t, template)
	key := client.ObjectKey{Namespace: namespace, Name: name}

	reconcileOnce(t, reconciler, key)
	pods := listBuilderPods(t, reconciler, namespace)
	pod := &pods[0]
	pod.Status.Phase = corev1.PodSucceeded
	pod.Status.Conditions = []corev1.PodCondition{{
		Type:               corev1.PodReady,
		Status:             corev1.ConditionFalse,
		Reason:             "PodCompleted",
		LastTransitionTime: metav1.Now(),
	}}
	if err := reconciler.Status().Update(context.Background(), pod); err != nil {
		t.Fatalf("update pod status: %v", err)
	}

	// Within BuildTTL the finished Pod is retained (annotations still
	// inspectable); beyond TTL it is cleaned up.
	reconcileOnce(t, reconciler, key)
	if pods := listBuilderPods(t, reconciler, namespace); len(pods) != 1 {
		t.Fatalf("expected the finished pod to be retained within BuildTTL, got %d", len(pods))
	}
	pod.Status.Conditions = []corev1.PodCondition{{
		Type:               corev1.PodReady,
		Status:             corev1.ConditionFalse,
		Reason:             "PodCompleted",
		LastTransitionTime: metav1.NewTime(time.Now().Add(-2 * time.Hour)),
	}}
	if err := reconciler.Status().Update(context.Background(), pod); err != nil {
		t.Fatalf("update pod status: %v", err)
	}
	reconcileOnce(t, reconciler, key)
	if pods := listBuilderPods(t, reconciler, namespace); len(pods) != 0 {
		t.Fatalf("expected the finished pod to be cleaned up after BuildTTL, got %d", len(pods))
	}
}

func TestSandboxTemplateReconcileFailedPodRetainedForTTL(t *testing.T) {
	namespace, name := "tenant-a", "failed-ttl"
	template := newSandboxTemplate(namespace, name)
	reconciler := newSandboxTemplateReconciler(t, template)
	key := client.ObjectKey{Namespace: namespace, Name: name}

	reconcileOnce(t, reconciler, key)
	pods := listBuilderPods(t, reconciler, namespace)
	pod := &pods[0]
	// Real kubelet failure shape: failed pods never carry the PodCompleted
	// Ready condition (the kubelet marks it PodFailed), so the completion
	// time must come from the container's Terminated state — without that
	// fallback the failed Pod would be deleted immediately and its builder
	// logs would be unrecoverable.
	pod.Status.Phase = corev1.PodFailed
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "build",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, Message: "boom", FinishedAt: metav1.Now(),
		}},
	}}
	if err := reconciler.Status().Update(context.Background(), pod); err != nil {
		t.Fatalf("update pod status: %v", err)
	}

	reconcileOnce(t, reconciler, key)
	if pods := listBuilderPods(t, reconciler, namespace); len(pods) != 1 {
		t.Fatalf("expected the failed pod to be retained within BuildTTL, got %d", len(pods))
	}
	// The terminal reconcile requeues for the retention expiry so a quiet
	// cluster still reaps the retained pod.
	if result := reconcileOnce(t, reconciler, key); result.RequeueAfter <= 0 {
		t.Fatalf("expected a requeue for BuildTTL expiry, got %v", result.RequeueAfter)
	}

	pods = listBuilderPods(t, reconciler, namespace)
	pod = &pods[0]
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "build",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, FinishedAt: metav1.NewTime(time.Now().Add(-2 * time.Hour)),
		}},
	}}
	if err := reconciler.Status().Update(context.Background(), pod); err != nil {
		t.Fatalf("update pod status: %v", err)
	}
	reconcileOnce(t, reconciler, key)
	if pods := listBuilderPods(t, reconciler, namespace); len(pods) != 0 {
		t.Fatalf("expected the failed pod to be cleaned up after BuildTTL, got %d", len(pods))
	}
}

func TestSandboxTemplateBuildPodOwnedByTemplate(t *testing.T) {
	namespace, name := "tenant-a", "gone"
	template := newSandboxTemplate(namespace, name)
	reconciler := newSandboxTemplateReconciler(t, template)
	key := client.ObjectKey{Namespace: namespace, Name: name}

	reconcileOnce(t, reconciler, key)
	pods := listBuilderPods(t, reconciler, namespace)
	if len(pods) != 1 {
		t.Fatalf("expected one build pod, got %d", len(pods))
	}
	// The build Pod is owned by the template, so deleting the template
	// cascades to it via the garbage collector — no finalizer needed.
	foundOwner := false
	for _, ref := range pods[0].OwnerReferences {
		if ref.APIVersion == "sandbox.fast.io/v1alpha2" && ref.Kind == "SandboxTemplate" &&
			ref.UID == template.UID && ref.Controller != nil && *ref.Controller {
			foundOwner = true
		}
	}
	if !foundOwner {
		t.Fatalf("expected a controller owner reference to the template, got %+v", pods[0].OwnerReferences)
	}
	// Without a finalizer the template disappears immediately on delete.
	if err := reconciler.Delete(context.Background(), template); err != nil {
		t.Fatalf("delete template: %v", err)
	}
	reconcileOnce(t, reconciler, key)
	if err := reconciler.Get(context.Background(), key, &apiv1alpha2.SandboxTemplate{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected the template to be gone without a finalizer, got %v", err)
	}
}

func TestSandboxTemplateReconcileFailsStuckPendingPod(t *testing.T) {
	namespace, name := "tenant-a", "stuck"
	template := newSandboxTemplate(namespace, name)
	// Preset a build Pod that never got scheduled: old and still Pending.
	stale := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      buildPodName(template),
			Namespace: namespace,
			Labels: map[string]string{
				sandboxTemplateBuildLabel:      name,
				sandboxTemplateNamespaceLabel:  namespace,
				sandboxTemplateGenerationLabel: "1",
			},
			OwnerReferences:   builderPodOwnerRefs(template),
			CreationTimestamp: metav1.NewTime(time.Now().Add(-podPendingTimeout - time.Minute)),
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "build"}}},
	}
	stale.Status.Phase = corev1.PodPending
	reconciler := newSandboxTemplateReconciler(t, template, stale)
	key := client.ObjectKey{Namespace: namespace, Name: name}

	reconcileOnce(t, reconciler, key)
	var updated apiv1alpha2.SandboxTemplate
	if err := reconciler.Get(context.Background(), key, &updated); err != nil {
		t.Fatalf("get template: %v", err)
	}
	if updated.Status.Phase != apiv1alpha2.SandboxTemplatePhaseFailed {
		t.Fatalf("expected Failed phase for a stuck Pending pod, got %s", updated.Status.Phase)
	}
	found := false
	for _, condition := range updated.Status.Conditions {
		if condition.Type == apiv1alpha2.SandboxTemplateConditionBuildSucceeded &&
			condition.Status == "False" && condition.Reason == "PodPendingTimeout" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected a PodPendingTimeout failure condition")
	}
}

func TestSandboxTemplateReconcileSelfHealsPendingPhase(t *testing.T) {
	namespace, name := "tenant-a", "recover"
	template := newSandboxTemplate(namespace, name)
	// Pod exists and runs, but the template status was never flipped to
	// Building (e.g. controller restarted between create and status update).
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      buildPodName(template),
			Namespace: namespace,
			Labels: map[string]string{
				sandboxTemplateBuildLabel:      name,
				sandboxTemplateNamespaceLabel:  namespace,
				sandboxTemplateGenerationLabel: "1",
			},
			OwnerReferences: builderPodOwnerRefs(template),
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "build"}}},
	}
	reconciler := newSandboxTemplateReconciler(t, template, pod)
	key := client.ObjectKey{Namespace: namespace, Name: name}

	reconcileOnce(t, reconciler, key)
	var updated apiv1alpha2.SandboxTemplate
	if err := reconciler.Get(context.Background(), key, &updated); err != nil {
		t.Fatalf("get template: %v", err)
	}
	if updated.Status.Phase != apiv1alpha2.SandboxTemplatePhaseBuilding {
		t.Fatalf("expected the Pending phase to self-heal to Building, got %s", updated.Status.Phase)
	}
}

func TestSandboxTemplatePendingTimeoutDeletesPod(t *testing.T) {
	namespace, name := "tenant-a", "leak"
	template := newSandboxTemplate(namespace, name)
	stale := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      buildPodName(template),
			Namespace: namespace,
			Labels: map[string]string{
				sandboxTemplateBuildLabel:      name,
				sandboxTemplateNamespaceLabel:  namespace,
				sandboxTemplateGenerationLabel: "1",
			},
			OwnerReferences:   builderPodOwnerRefs(template),
			CreationTimestamp: metav1.NewTime(time.Now().Add(-podPendingTimeout - time.Minute)),
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "build"}}},
	}
	stale.Status.Phase = corev1.PodPending
	reconciler := newSandboxTemplateReconciler(t, template, stale)
	key := client.ObjectKey{Namespace: namespace, Name: name}

	reconcileOnce(t, reconciler, key)
	if pods := listBuilderPods(t, reconciler, namespace); len(pods) != 0 {
		t.Fatalf("expected the stuck Pending pod to be deleted, got %d", len(pods))
	}
}

func TestSandboxTemplateEnsureBuilderRBACConvergesDrift(t *testing.T) {
	namespace, name := "tenant-a", "converge"
	// A tenant pre-created a same-named Role with broader rules and a
	// RoleBinding pointing at a different role/subject, plus a builder SA
	// carrying platform-managed imagePullSecrets.
	wideRole := &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: sandboxTemplateBuilderServiceAccount, Namespace: namespace},
		Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{""},
			Resources: []string{"pods"},
			Verbs:     []string{"*"},
		}},
	}
	otherBinding := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: sandboxTemplateBuilderServiceAccount, Namespace: namespace},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "some-other-role"},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: "someone-else", Namespace: namespace}},
	}
	sa := &corev1.ServiceAccount{
		ObjectMeta:       metav1.ObjectMeta{Name: sandboxTemplateBuilderServiceAccount, Namespace: namespace},
		ImagePullSecrets: []corev1.LocalObjectReference{{Name: "regcred"}},
	}
	template := newSandboxTemplate(namespace, name)
	reconciler := newSandboxTemplateReconciler(t, template, wideRole, otherBinding, sa)
	key := client.ObjectKey{Namespace: namespace, Name: name}

	reconcileOnce(t, reconciler, key)

	// The Role is converged back onto pods/patch, the RoleBinding onto the
	// builder SA — drift is corrected, not trusted.
	var role rbacv1.Role
	if err := reconciler.Get(context.Background(), client.ObjectKey{Namespace: namespace, Name: sandboxTemplateBuilderServiceAccount}, &role); err != nil {
		t.Fatalf("get role: %v", err)
	}
	want := []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: []string{"patch"}}}
	if !reflect.DeepEqual(role.Rules, want) {
		t.Fatalf("expected the role to be converged to pods/patch, got %+v", role.Rules)
	}
	var binding rbacv1.RoleBinding
	if err := reconciler.Get(context.Background(), client.ObjectKey{Namespace: namespace, Name: sandboxTemplateBuilderServiceAccount}, &binding); err != nil {
		t.Fatalf("get rolebinding: %v", err)
	}
	if binding.RoleRef.Name != sandboxTemplateBuilderServiceAccount ||
		len(binding.Subjects) != 1 || binding.Subjects[0].Name != sandboxTemplateBuilderServiceAccount {
		t.Fatalf("expected the rolebinding to be converged onto the builder SA, got %+v / %+v", binding.RoleRef, binding.Subjects)
	}
	// Platform-managed additions to the SA (imagePullSecrets) survive.
	var saAfter corev1.ServiceAccount
	if err := reconciler.Get(context.Background(), client.ObjectKey{Namespace: namespace, Name: sandboxTemplateBuilderServiceAccount}, &saAfter); err != nil {
		t.Fatalf("get serviceaccount: %v", err)
	}
	if len(saAfter.ImagePullSecrets) != 1 || saAfter.ImagePullSecrets[0].Name != "regcred" {
		t.Fatalf("expected SA imagePullSecrets to be preserved, got %+v", saAfter.ImagePullSecrets)
	}
}

func TestSandboxTemplateReconcileReplacesLeftoverPodOfDeletedTemplate(t *testing.T) {
	namespace, name := "tenant-a", "recreate"
	template := newSandboxTemplate(namespace, name)
	// A Pod left over by a previously deleted same-named template: same
	// deterministic name and labels, but a different owner UID. The
	// recreated template must not adopt it.
	leftover := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      buildPodName(template),
			Namespace: namespace,
			Labels: map[string]string{
				sandboxTemplateBuildLabel:      name,
				sandboxTemplateNamespaceLabel:  namespace,
				sandboxTemplateGenerationLabel: "1",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "sandbox.fast.io/v1alpha2",
				Kind:       "SandboxTemplate",
				Name:       name,
				UID:        "old-template-uid",
				Controller: ptr(true),
			}},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "build"}}},
	}
	reconciler := newSandboxTemplateReconciler(t, template, leftover)
	key := client.ObjectKey{Namespace: namespace, Name: name}

	reconcileOnce(t, reconciler, key)
	pods := listBuilderPods(t, reconciler, namespace)
	if len(pods) != 1 {
		t.Fatalf("expected exactly one pod after replacing the leftover, got %d", len(pods))
	}
	// The leftover was deleted and replaced by a Pod owned by the new
	// template UID (fake client deletes synchronously, so one reconcile is
	// enough to observe the replacement).
	owned := false
	for _, ref := range pods[0].OwnerReferences {
		if ref.UID == template.UID && ref.Controller != nil && *ref.Controller {
			owned = true
		}
	}
	if !owned {
		t.Fatalf("expected the leftover to be replaced by a pod owned by the new template, got %+v", pods[0].OwnerReferences)
	}
}

func TestSandboxTemplateReconcileDefaultsPublishFromArtifactStore(t *testing.T) {
	namespace, name := "tenant-a", "platform-default"
	template := newSandboxTemplate(namespace, name)
	template.Spec.Output.Publish = ""
	template.Spec.Output.PublishSecretRef = &corev1.LocalObjectReference{Name: "publish-creds"}
	secret := newPublishSecret(namespace, "publish-creds")
	reconciler := newSandboxTemplateReconciler(t, template, secret)
	dir := t.TempDir()
	writeArtifactStoreFile(t, dir, artifactstore.StoreKey, "s3://platform/store\n")
	writeArtifactStoreFile(t, dir, artifactstore.EndpointKey, "http://minio.fast-sandbox-system.svc:9000")
	reconciler.ArtifactStore = artifactstore.Loader{Dir: dir}
	key := client.ObjectKey{Namespace: namespace, Name: name}

	reconcileOnce(t, reconciler, key)
	pods := listBuilderPods(t, reconciler, namespace)
	if len(pods) != 1 {
		t.Fatalf("expected one build pod, got %d", len(pods))
	}
	spec := builderSpecFromPod(t, &pods[0])
	if spec.Output.Publish != "s3://platform/store" {
		t.Fatalf("expected an empty publish to default to the platform store, got %q", spec.Output.Publish)
	}
	// The platform endpoint overrides the publish secret's endpoint so the
	// build targets the same address the node agents pull from.
	endpoint := builderEnvEntry(&pods[0], "AWS_ENDPOINT_URL")
	if endpoint == nil || endpoint.Value != "http://minio.fast-sandbox-system.svc:9000" || endpoint.ValueFrom != nil {
		t.Fatalf("expected AWS_ENDPOINT_URL to be the platform endpoint literal, got %+v", endpoint)
	}
	// The credential pair still comes from the publish secret, mounted as a
	// volume rather than env-injected.
	accessKey := builderEnvEntry(&pods[0], "AWS_ACCESS_KEY_ID")
	if accessKey != nil {
		t.Fatalf("expected no env-injected credential, got %+v", accessKey)
	}
	mounted := false
	for _, volume := range pods[0].Spec.Volumes {
		if volume.Name == "publish-credentials" && volume.Secret != nil && volume.Secret.SecretName == "publish-creds" {
			mounted = true
		}
	}
	if !mounted {
		t.Fatalf("expected the publish secret to be mounted, got %+v", pods[0].Spec.Volumes)
	}
}

func TestSandboxTemplateReconcileToleratesTrailingSlash(t *testing.T) {
	namespace, name := "tenant-a", "slash"
	template := newSandboxTemplate(namespace, name)
	template.Spec.Output.Publish = "s3://platform/store/"
	dir := t.TempDir()
	writeArtifactStoreFile(t, dir, artifactstore.StoreKey, "s3://platform/store")
	reconciler := newSandboxTemplateReconciler(t, template)
	reconciler.ArtifactStore = artifactstore.Loader{Dir: dir}
	key := client.ObjectKey{Namespace: namespace, Name: name}

	reconcileOnce(t, reconciler, key)
	var updated apiv1alpha2.SandboxTemplate
	if err := reconciler.Get(context.Background(), key, &updated); err != nil {
		t.Fatalf("get template: %v", err)
	}
	if updated.Status.Phase != apiv1alpha2.SandboxTemplatePhaseBuilding {
		t.Fatalf("expected a trailing slash to match the platform store, got phase %s", updated.Status.Phase)
	}
}

func TestSandboxTemplateReconcileRejectsPublishMismatch(t *testing.T) {
	namespace, name := "tenant-a", "drift"
	template := newSandboxTemplate(namespace, name)
	dir := t.TempDir()
	writeArtifactStoreFile(t, dir, artifactstore.StoreKey, "s3://platform/store")
	reconciler := newSandboxTemplateReconciler(t, template)
	reconciler.ArtifactStore = artifactstore.Loader{Dir: dir}
	key := client.ObjectKey{Namespace: namespace, Name: name}

	reconcileOnce(t, reconciler, key)
	updated := getSandboxTemplate(t, reconciler, key)
	if updated.Status.Phase != apiv1alpha2.SandboxTemplatePhaseFailed {
		t.Fatalf("expected a publish mismatch to fail the build, got phase %s", updated.Status.Phase)
	}
	condition := findBuildCondition(t, &updated)
	// The message must name both stores so the drift is fixable from the CR.
	if condition.Reason != "InvalidOutput" || !strings.Contains(condition.Message, "s3://bucket/sandbox-images/") ||
		!strings.Contains(condition.Message, "s3://platform/store") {
		t.Fatalf("expected an InvalidOutput condition naming both stores, got %+v", condition)
	}
	if pods := listBuilderPods(t, reconciler, namespace); len(pods) != 0 {
		t.Fatalf("expected no build pod for a mismatched publish, got %d", len(pods))
	}
}

func TestSandboxTemplateReconcileRequiresPublishWithoutPlatformStore(t *testing.T) {
	namespace, name := "tenant-a", "no-store"
	template := newSandboxTemplate(namespace, name)
	template.Spec.Output.Publish = ""
	reconciler := newSandboxTemplateReconciler(t, template)
	key := client.ObjectKey{Namespace: namespace, Name: name}

	reconcileOnce(t, reconciler, key)
	updated := getSandboxTemplate(t, reconciler, key)
	if updated.Status.Phase != apiv1alpha2.SandboxTemplatePhaseFailed {
		t.Fatalf("expected a missing publish target to fail the build, got phase %s", updated.Status.Phase)
	}
	condition := findBuildCondition(t, &updated)
	if condition.Reason != reasonArtifactStoreUnconfigured ||
		!strings.Contains(condition.Message, "no platform artifact store") {
		t.Fatalf("expected a retryable ArtifactStoreUnconfigured condition, got %+v", condition)
	}
}

func TestSandboxTemplateReconcileHealsWhenStoreAppears(t *testing.T) {
	namespace, name := "tenant-a", "wait-for-store"
	dir := t.TempDir()
	template := newSandboxTemplate(namespace, name)
	template.Spec.Output.Publish = ""
	reconciler := newSandboxTemplateReconciler(t, template)
	reconciler.ArtifactStore = artifactstore.Loader{Dir: dir}
	key := client.ObjectKey{Namespace: namespace, Name: name}

	// The platform store is not configured yet: the build fails, but with a
	// retry so a ConfigMap appearing later heals the template without a spec
	// change (the store is read live per reconcile).
	result := reconcileOnce(t, reconciler, key)
	if result.RequeueAfter != artifactStoreRetryInterval {
		t.Fatalf("expected a retry when the store is unconfigured, got %v", result.RequeueAfter)
	}

	writeArtifactStoreFile(t, dir, artifactstore.StoreKey, "s3://platform/late\n")
	reconcileOnce(t, reconciler, key)
	updated := getSandboxTemplate(t, reconciler, key)
	if updated.Status.Phase != apiv1alpha2.SandboxTemplatePhaseBuilding {
		t.Fatalf("expected the template to heal once the store appears, got phase %s", updated.Status.Phase)
	}
	pods := listBuilderPods(t, reconciler, namespace)
	if len(pods) != 1 {
		t.Fatalf("expected one build pod after the store appeared, got %d", len(pods))
	}
	if got := builderSpecFromPod(t, &pods[0]).Output.Publish; got != "s3://platform/late" {
		t.Fatalf("expected the late store to be used, got %q", got)
	}
}

func TestSandboxTemplateReconcileFollowsMountedArtifactStore(t *testing.T) {
	namespace, name := "tenant-a", "live-config"
	dir := t.TempDir()
	writeArtifactStoreFile(t, dir, artifactstore.StoreKey, "s3://platform/first\n")
	writeArtifactStoreFile(t, dir, artifactstore.EndpointKey, "http://minio-1:9000")
	template := newSandboxTemplate(namespace, name)
	template.Spec.Output.Publish = ""
	reconciler := newSandboxTemplateReconciler(t, template)
	reconciler.ArtifactStore = artifactstore.Loader{Dir: dir}
	key := client.ObjectKey{Namespace: namespace, Name: name}

	reconcileOnce(t, reconciler, key)
	pods := listBuilderPods(t, reconciler, namespace)
	if len(pods) != 1 {
		t.Fatalf("expected one build pod, got %d", len(pods))
	}
	if got := builderSpecFromPod(t, &pods[0]).Output.Publish; got != "s3://platform/first" {
		t.Fatalf("expected the mounted store, got %q", got)
	}
	if got := builderEnvEntry(&pods[0], "AWS_ENDPOINT_URL"); got == nil || got.Value != "http://minio-1:9000" {
		t.Fatalf("expected the mounted endpoint, got %+v", got)
	}

	// A ConfigMap edit (projected file swap) must reach the next build: bump
	// the generation so a fresh pod is created without a controller restart.
	writeArtifactStoreFile(t, dir, artifactstore.StoreKey, "s3://platform/second")
	writeArtifactStoreFile(t, dir, artifactstore.EndpointKey, "http://minio-2:9000\n")
	current := getSandboxTemplate(t, reconciler, key)
	current.Generation = 2
	if err := reconciler.Update(context.Background(), &current); err != nil {
		t.Fatalf("update template: %v", err)
	}
	reconcileOnce(t, reconciler, key)
	pods = listBuilderPods(t, reconciler, namespace)
	if len(pods) != 1 {
		t.Fatalf("expected one generation-2 build pod, got %d", len(pods))
	}
	if got := builderSpecFromPod(t, &pods[0]).Output.Publish; got != "s3://platform/second" {
		t.Fatalf("expected the updated store to apply without a restart, got %q", got)
	}
	if got := builderEnvEntry(&pods[0], "AWS_ENDPOINT_URL"); got == nil || got.Value != "http://minio-2:9000" {
		t.Fatalf("expected the updated endpoint to apply without a restart, got %+v", got)
	}
}

func writeArtifactStoreFile(t *testing.T, dir, key, value string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, key), []byte(value), 0o644); err != nil {
		t.Fatalf("write artifact store %s: %v", key, err)
	}
}

func getSandboxTemplate(t *testing.T, r *SandboxTemplateReconciler, key client.ObjectKey) apiv1alpha2.SandboxTemplate {
	t.Helper()
	var template apiv1alpha2.SandboxTemplate
	if err := r.Get(context.Background(), key, &template); err != nil {
		t.Fatalf("get template: %v", err)
	}
	return template
}

func findBuildCondition(t *testing.T, template *apiv1alpha2.SandboxTemplate) apiv1alpha2.SandboxTemplateCondition {
	t.Helper()
	for _, condition := range template.Status.Conditions {
		if condition.Type == apiv1alpha2.SandboxTemplateConditionBuildSucceeded {
			return condition
		}
	}
	t.Fatalf("expected a BuildSucceeded condition, got %+v", template.Status.Conditions)
	return apiv1alpha2.SandboxTemplateCondition{}
}

func builderSpecFromPod(t *testing.T, pod *corev1.Pod) apiv1alpha2.SandboxTemplateSpec {
	t.Helper()
	entry := builderEnvEntry(pod, builderImageEnv)
	if entry == nil {
		t.Fatalf("build pod missing %s env", builderImageEnv)
	}
	var spec apiv1alpha2.SandboxTemplateSpec
	if err := json.Unmarshal([]byte(entry.Value), &spec); err != nil {
		t.Fatalf("SANDBOX_TEMPLATE_SPEC is not valid SandboxTemplateSpec JSON: %v", err)
	}
	return spec
}

func builderEnvEntry(pod *corev1.Pod, name string) *corev1.EnvVar {
	for index := range pod.Spec.Containers[0].Env {
		if pod.Spec.Containers[0].Env[index].Name == name {
			return &pod.Spec.Containers[0].Env[index]
		}
	}
	return nil
}

// TestSandboxTemplateReconcileMountsMitmCertificate: the egressMitmCertificate
// Secret is projected key-only into the build Pod — the rest of the Secret
// (which may carry the CA private key) never enters the build.
// TestSandboxTemplateReconcileInvalidMitmCertificateCleansStalePod: an
// egressMitmCertificate selector with an empty Secret name fails the build
// terminally, and the in-flight Pod of the superseded generation is deleted
// first — it must never outlive a terminal Failed template.
func TestSandboxTemplateReconcileInvalidMitmCertificateCleansStalePod(t *testing.T) {
	namespace, name := "tenant-a", "invalid-mitm"
	template := newSandboxTemplate(namespace, name)
	reconciler := newSandboxTemplateReconciler(t, template)
	key := client.ObjectKey{Namespace: namespace, Name: name}

	// First reconcile creates a Pod for generation 1.
	reconcileOnce(t, reconciler, key)
	if pods := listBuilderPods(t, reconciler, namespace); len(pods) != 1 {
		t.Fatalf("expected one build pod, got %d", len(pods))
	}

	// Spec changes: generation 2 with an invalid MITM certificate selector.
	if err := reconciler.Get(context.Background(), key, template); err != nil {
		t.Fatalf("get template: %v", err)
	}
	template.Generation = 2
	template.Spec.EgressMITMCertificate = &apiv1alpha2.MITMCertificateSpec{
		SecretRef: corev1.LocalObjectReference{Name: ""},
	}
	if err := reconciler.Update(context.Background(), template); err != nil {
		t.Fatalf("update template: %v", err)
	}
	reconcileOnce(t, reconciler, key)

	if pods := listBuilderPods(t, reconciler, namespace); len(pods) != 0 {
		t.Fatalf("expected the stale pod to be deleted and no fresh pod created, got %d", len(pods))
	}
	var updated apiv1alpha2.SandboxTemplate
	if err := reconciler.Get(context.Background(), key, &updated); err != nil {
		t.Fatalf("get template: %v", err)
	}
	if updated.Status.Phase != apiv1alpha2.SandboxTemplatePhaseFailed {
		t.Fatalf("expected Failed phase, got %s", updated.Status.Phase)
	}
	found := false
	for _, condition := range updated.Status.Conditions {
		if condition.Type == apiv1alpha2.SandboxTemplateConditionBuildSucceeded &&
			condition.Status == corev1.ConditionFalse && condition.Reason == "InvalidMITMCertificate" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected an InvalidMITMCertificate failure condition, got %+v", updated.Status.Conditions)
	}
}

// A generation that fails output validation must still replace the builder
// of the previous generation, which would otherwise publish obsolete
// artifacts after the template has already failed.
func TestSandboxTemplateReconcileInvalidOutputCleansStalePod(t *testing.T) {
	namespace, name := "tenant-a", "invalid-output"
	template := newSandboxTemplate(namespace, name)
	dir := t.TempDir()
	writeArtifactStoreFile(t, dir, artifactstore.StoreKey, "s3://bucket/sandbox-images/")
	reconciler := newSandboxTemplateReconciler(t, template)
	reconciler.ArtifactStore = artifactstore.Loader{Dir: dir}
	key := client.ObjectKey{Namespace: namespace, Name: name}

	reconcileOnce(t, reconciler, key)
	if pods := listBuilderPods(t, reconciler, namespace); len(pods) != 1 {
		t.Fatalf("expected one build pod, got %d", len(pods))
	}

	// Generation 2 publishes somewhere other than the platform store.
	if err := reconciler.Get(context.Background(), key, template); err != nil {
		t.Fatalf("get template: %v", err)
	}
	template.Generation = 2
	template.Spec.Output.Publish = "s3://elsewhere/store"
	if err := reconciler.Update(context.Background(), template); err != nil {
		t.Fatalf("update template: %v", err)
	}
	reconcileOnce(t, reconciler, key)

	updated := getSandboxTemplate(t, reconciler, key)
	if condition := findBuildCondition(t, &updated); updated.Status.Phase != apiv1alpha2.SandboxTemplatePhaseFailed || condition.Reason != "InvalidOutput" {
		t.Fatalf("expected an InvalidOutput failure, got phase %s and %+v", updated.Status.Phase, condition)
	}
	if pods := listBuilderPods(t, reconciler, namespace); len(pods) != 0 {
		t.Fatalf("expected the generation 1 build pod to be deleted, got %d pods", len(pods))
	}
}

func TestSandboxTemplateReconcileMountsMitmCertificate(t *testing.T) {
	namespace, name := "tenant-a", "golden-mitm"
	template := newSandboxTemplate(namespace, name)
	template.Spec.EgressMITMCertificate = &apiv1alpha2.MITMCertificateSpec{
		SecretRef: corev1.LocalObjectReference{Name: "mitm-ca"},
		Key:       "tls-ca.crt",
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "mitm-ca", Namespace: namespace},
		Data: map[string][]byte{
			"tls-ca.crt":  []byte("CERT"),
			"private.key": []byte("KEY"),
		},
	}
	reconciler := newSandboxTemplateReconciler(t, template, secret)
	reconcileOnce(t, reconciler, client.ObjectKey{Namespace: namespace, Name: name})
	pods := listBuilderPods(t, reconciler, namespace)
	if len(pods) != 1 {
		t.Fatalf("expected one build pod in %s, got %d", namespace, len(pods))
	}
	pod := &pods[0]

	var volume *corev1.Volume
	for index := range pod.Spec.Volumes {
		if pod.Spec.Volumes[index].Name == "mitm-certificate" {
			volume = &pod.Spec.Volumes[index]
			break
		}
	}
	if volume == nil || volume.Secret == nil {
		t.Fatalf("expected a mitm-certificate secret volume, got %+v", pod.Spec.Volumes)
	}
	if volume.Secret.SecretName != "mitm-ca" {
		t.Fatalf("expected the mitm-ca secret, got %+v", volume.Secret)
	}
	// Only the certificate key may be projected: the private key never
	// enters the build Pod.
	wantItems := []corev1.KeyToPath{{Key: "tls-ca.crt", Path: apiv1alpha2.EgressMITMCertItemName}}
	if !reflect.DeepEqual(volume.Secret.Items, wantItems) {
		t.Fatalf("expected key-only projection %v, got %+v", wantItems, volume.Secret.Items)
	}

	mountFound := false
	for _, mount := range pod.Spec.Containers[0].VolumeMounts {
		if mount.Name == "mitm-certificate" {
			mountFound = mount.MountPath == apiv1alpha2.EgressMITMCertMountDir && mount.ReadOnly
		}
	}
	if !mountFound {
		t.Fatalf("expected a read-only mitm-certificate mount at %s, got %+v",
			apiv1alpha2.EgressMITMCertMountDir, pod.Spec.Containers[0].VolumeMounts)
	}

	entry := builderEnvEntry(pod, apiv1alpha2.EgressMITMCertDirEnv)
	if entry == nil || entry.Value != apiv1alpha2.EgressMITMCertMountDir {
		t.Fatalf("expected the %s env pointing at %s, got %+v",
			apiv1alpha2.EgressMITMCertDirEnv, apiv1alpha2.EgressMITMCertMountDir, entry)
	}

	// The serialized spec still carries the reference so the builder bakes
	// the certificate during injectRuntime.
	if got := builderSpecFromPod(t, pod).EgressMITMCertificate; got == nil || got.SecretRef.Name != "mitm-ca" || got.Key != "tls-ca.crt" {
		t.Fatalf("expected egressMitmCertificate in the builder spec, got %+v", got)
	}
}

// TestSandboxTemplateReconcileDefaultsMitmCertificateKey: an empty key
// mirrors the CRD default (ca.crt) for paths that bypass admission.
func TestSandboxTemplateReconcileDefaultsMitmCertificateKey(t *testing.T) {
	namespace, name := "tenant-b", "golden-mitm-default"
	template := newSandboxTemplate(namespace, name)
	template.Spec.EgressMITMCertificate = &apiv1alpha2.MITMCertificateSpec{
		SecretRef: corev1.LocalObjectReference{Name: "mitm-ca"},
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "mitm-ca", Namespace: namespace},
		Data:       map[string][]byte{"ca.crt": []byte("CERT")},
	}
	reconciler := newSandboxTemplateReconciler(t, template, secret)
	reconcileOnce(t, reconciler, client.ObjectKey{Namespace: namespace, Name: name})
	pods := listBuilderPods(t, reconciler, namespace)
	if len(pods) != 1 {
		t.Fatalf("expected one build pod in %s, got %d", namespace, len(pods))
	}
	for _, volume := range pods[0].Spec.Volumes {
		if volume.Name != "mitm-certificate" || volume.Secret == nil {
			continue
		}
		wantItems := []corev1.KeyToPath{{Key: apiv1alpha2.EgressMITMCertDefaultKey, Path: apiv1alpha2.EgressMITMCertItemName}}
		if !reflect.DeepEqual(volume.Secret.Items, wantItems) {
			t.Fatalf("expected the default key projection %v, got %+v", wantItems, volume.Secret.Items)
		}
		return
	}
	t.Fatalf("expected a mitm-certificate secret volume, got %+v", pods[0].Spec.Volumes)
}

func TestSandboxTemplateBuildPodEphemeralStorage(t *testing.T) {
	const (
		oci    = apiv1alpha2.ArtifactFormatOverlayBD
		native = apiv1alpha2.ArtifactFormatNative
	)
	for _, tc := range []struct {
		name                  string
		format                apiv1alpha2.ArtifactFormat
		memory, rootfs, limit string
	}{
		{"large rootfs", oci, "8Gi", "24Gi", "42Gi"},
		{"equal memory and rootfs", oci, "8Gi", "8Gi", "26Gi"},
		{"small rootfs", oci, "8Gi", "4Gi", "22Gi"},
		{"minimal rootfs", oci, "8Gi", "1Gi", "19Gi"},
		{"smaller guest", oci, "4Gi", "8Gi", "18Gi"},
		{"equivalent Mi", oci, "8192Mi", "1024Mi", "19Gi"},
		{"floor", oci, "1Gi", "1Gi", "10Gi"},
		{"invalid memory", oci, "bad", "24Gi", "26Gi"},
		{"invalid rootfs", oci, "8Gi", "bad", "10Gi"},
		{"native", native, "8Gi", "8Gi", "18Gi"},
		{"native floor", native, "1Gi", "1Gi", "10Gi"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			template := newSandboxTemplate("default", "storage")
			template.Spec.Machine.Memory = tc.memory
			template.Spec.Output.Format = tc.format
			template.Spec.Output.RootfsSize = tc.rootfs
			if tc.format == oci {
				template.Spec.Output.Publish = "oci://registry.example.com/templates/alpine"
				template.Spec.Output.PublishSecretRef = &corev1.LocalObjectReference{Name: "registry"}
			}
			r := newSandboxTemplateReconciler(t, template)
			output, err := r.effectiveOutput(template.Spec.Output, "")
			require.NoError(t, err)
			require.NoError(t, r.createBuildPod(context.Background(), template, output, ""))
			pods := listBuilderPods(t, r, template.Namespace)
			require.Len(t, pods, 1)
			resources := pods[0].Spec.Containers[0].Resources
			limit := resources.Limits[corev1.ResourceEphemeralStorage]
			request := resources.Requests[corev1.ResourceEphemeralStorage]
			require.True(t, limit.Equal(resource.MustParse(tc.limit)), "limit = %s, want %s", limit.String(), tc.limit)
			require.True(t, request.Equal(resource.MustParse("5Gi")), "request = %s, want 5Gi", request.String())
		})
	}
}

func TestSandboxTemplateOCIOutputAndDeviceMount(t *testing.T) {
	template := newSandboxTemplate("default", "oci-template")
	template.Spec.Output.Format = apiv1alpha2.ArtifactFormatOverlayBD
	template.Spec.Output.Publish = "oci://registry.example.com/templates/alpine"
	template.Spec.Output.PublishSecretRef = &corev1.LocalObjectReference{Name: "registry"}
	r := newSandboxTemplateReconciler(t, template)
	output, err := r.effectiveOutput(template.Spec.Output, "s3://native/store")
	if err != nil {
		t.Fatal(err)
	}
	if err = r.createBuildPod(context.Background(), template, output, ""); err != nil {
		t.Fatal(err)
	}
	var pod corev1.Pod
	if err = r.Get(context.Background(), client.ObjectKey{Namespace: template.Namespace, Name: buildPodName(template)}, &pod); err != nil {
		t.Fatal(err)
	}
	found := false
	for _, mount := range pod.Spec.Containers[0].VolumeMounts {
		if mount.Name == "host-dev" && mount.MountPath == "/dev" {
			found = true
		}
	}
	if !found {
		t.Fatal("OCI builder must see dynamically created host ublk devices")
	}
	requireComponentLogging(t, &pod.Spec, "build")
	output.Format = apiv1alpha2.ArtifactFormatNative
	if _, err = r.effectiveOutput(output, "s3://native/store"); err == nil {
		t.Fatal("native OCI output must fail")
	}
}

func TestOutputFormatMismatchFailsBeforeCreatingPod(t *testing.T) {
	for _, test := range []struct {
		name    string
		format  apiv1alpha2.ArtifactFormat
		publish string
		message string
	}{
		{"overlaybd-s3", apiv1alpha2.ArtifactFormatOverlayBD, "s3://bucket/sandbox-images/", "overlaybd requires output.publish=oci://"},
		{"overlaybd-default-store", apiv1alpha2.ArtifactFormatOverlayBD, "", "overlaybd requires output.publish=oci://"},
		{"native-oci", apiv1alpha2.ArtifactFormatNative, "oci://registry.example.com/templates/alpine", "OCI templates require overlaybd format"},
	} {
		t.Run(test.name, func(t *testing.T) {
			template := newSandboxTemplate("default", "overlaybd-s3")
			template.Spec.Output.Format = test.format
			template.Spec.Output.Publish = test.publish
			r := newSandboxTemplateReconciler(t, template)
			reconcileOnce(t, r, client.ObjectKeyFromObject(template))
			var current apiv1alpha2.SandboxTemplate
			if err := r.Get(context.Background(), client.ObjectKeyFromObject(template), &current); err != nil {
				t.Fatal(err)
			}
			condition := findBuildCondition(t, &current)
			if current.Status.Phase != apiv1alpha2.SandboxTemplatePhaseFailed || condition.Reason != "InvalidOutput" || !strings.Contains(condition.Message, test.message) {
				t.Fatalf("expected invalid output failure: %+v", current.Status)
			}
			var pods corev1.PodList
			if err := r.List(context.Background(), &pods); err != nil {
				t.Fatal(err)
			}
			if len(pods.Items) != 0 {
				t.Fatal("invalid output format launched a Pod")
			}
		})
	}
}

func TestOCIMissingPublishSecretFailsBeforeCreatingPod(t *testing.T) {
	for _, name := range []string{"nil", "", "  "} {
		t.Run(name, func(t *testing.T) {
			template := newSandboxTemplate("default", "oci-no-secret")
			template.Spec.Output.Format = apiv1alpha2.ArtifactFormatOverlayBD
			template.Spec.Output.Publish = "oci://registry.example.com/templates/alpine"
			if name != "nil" {
				template.Spec.Output.PublishSecretRef = &corev1.LocalObjectReference{Name: name}
			}
			r := newSandboxTemplateReconciler(t, template)
			reconcileOnce(t, r, client.ObjectKeyFromObject(template))
			var current apiv1alpha2.SandboxTemplate
			if err := r.Get(context.Background(), client.ObjectKeyFromObject(template), &current); err != nil {
				t.Fatal(err)
			}
			if current.Status.Phase != apiv1alpha2.SandboxTemplatePhaseFailed || !strings.Contains(findBuildCondition(t, &current).Message, "publishSecretRef") {
				t.Fatalf("expected missing-secret failure: %+v", current.Status)
			}
			var pods corev1.PodList
			if err := r.List(context.Background(), &pods); err != nil {
				t.Fatal(err)
			}
			if len(pods.Items) != 0 {
				t.Fatal("invalid OCI output launched a Pod")
			}
		})
	}
}

func TestOCITemplateBuildUUIDPersistsPerPodAndChangesOnRebuild(t *testing.T) {
	ctx := context.Background()
	template := newSandboxTemplate("default", "oci-rebuild")
	template.Spec.Output.Format = apiv1alpha2.ArtifactFormatOverlayBD
	template.Spec.Output.Publish = "oci://registry.example.com/templates/alpine"
	template.Spec.Output.PublishSecretRef = &corev1.LocalObjectReference{Name: "registry"}
	r := newSandboxTemplateReconciler(t, template)
	key := client.ObjectKeyFromObject(template)
	reconcileOnce(t, r, key)
	readID := func(template *apiv1alpha2.SandboxTemplate) string {
		var pod corev1.Pod
		require.NoError(t, r.Get(ctx, client.ObjectKey{Namespace: template.Namespace, Name: buildPodName(template)}, &pod))
		id := ""
		for _, env := range pod.Spec.Containers[0].Env {
			switch env.Name {
			case buildIDEnvName:
				id = env.Value
			case builderImageEnv:
				var spec apiv1alpha2.SandboxTemplateSpec
				require.NoError(t, json.Unmarshal([]byte(env.Value), &spec))
				require.Equal(t, template.Spec.Output.Publish, spec.Output.Publish, "user spec remains repository-only")
			}
		}
		parsed, err := uuid.Parse(id)
		require.NoError(t, err)
		require.Equal(t, uuid.Version(4), parsed.Version())
		return id
	}
	first := readID(template)
	// Even competing Pod creates retain the UUID persisted by the winning create.
	require.NoError(t, r.createBuildPod(ctx, template, template.Spec.Output, ""))
	reconcileOnce(t, r, key)
	require.Equal(t, first, readID(template))
	var updated apiv1alpha2.SandboxTemplate
	require.NoError(t, r.Get(ctx, key, &updated))
	updated.Generation++
	updated.Spec.Machine.Memory = "4Gi"
	require.NoError(t, r.Update(ctx, &updated))
	reconcileOnce(t, r, key)
	second := readID(&updated)
	require.NotEqual(t, first, second, "new generations must not overwrite the previous pair")
	reconcileOnce(t, r, key)
	require.Equal(t, second, readID(&updated))
}

func TestOCIInvalidPublishFailsBeforeCreatingPod(t *testing.T) {
	for _, publish := range []string{"oci://registry.example.com/templates:tag", "oci://registry.example.com/templates@sha256:" + strings.Repeat("a", 64), "oci://registry.example.com/", "oci://registry.example.com/templates:"} {
		t.Run(publish, func(t *testing.T) {
			template := newSandboxTemplate("default", "oci-invalid-target")
			template.Spec.Output.Format = apiv1alpha2.ArtifactFormatOverlayBD
			template.Spec.Output.Publish = publish
			template.Spec.Output.PublishSecretRef = &corev1.LocalObjectReference{Name: "registry"}
			r := newSandboxTemplateReconciler(t, template)
			reconcileOnce(t, r, client.ObjectKeyFromObject(template))
			var current apiv1alpha2.SandboxTemplate
			require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(template), &current))
			require.Equal(t, apiv1alpha2.SandboxTemplatePhaseFailed, current.Status.Phase)
			condition := findBuildCondition(t, &current)
			require.Equal(t, "InvalidOutput", condition.Reason)
			require.Contains(t, condition.Message, "without a tag or digest")
			var pods corev1.PodList
			require.NoError(t, r.List(context.Background(), &pods))
			require.Empty(t, pods.Items)
		})
	}
}

func TestBuildPodMountsOptionalRegistryConfigMap(t *testing.T) {
	template := newSandboxTemplate("default", "oci-plain-http-mount")
	template.Spec.Output.Format = apiv1alpha2.ArtifactFormatOverlayBD
	template.Spec.Output.Publish = "oci://opensandbox-bench-registry.default.svc:5000/templates"
	template.Spec.Output.PublishSecretRef = &corev1.LocalObjectReference{Name: "registry"}
	r := newSandboxTemplateReconciler(t, template)
	reconcileOnce(t, r, client.ObjectKeyFromObject(template))

	var pods corev1.PodList
	require.NoError(t, r.List(context.Background(), &pods))
	require.Len(t, pods.Items, 1)
	pod := pods.Items[0]

	var foundVol *corev1.Volume
	for i := range pod.Spec.Volumes {
		if pod.Spec.Volumes[i].Name == "registry-config" {
			foundVol = &pod.Spec.Volumes[i]
			break
		}
	}
	require.NotNil(t, foundVol)
	require.NotNil(t, foundVol.ConfigMap)
	require.Equal(t, "fast-sandbox-registry", foundVol.ConfigMap.Name)
	require.NotNil(t, foundVol.ConfigMap.Optional)
	require.True(t, *foundVol.ConfigMap.Optional)

	var foundMount bool
	for _, mount := range pod.Spec.Containers[0].VolumeMounts {
		if mount.Name == "registry-config" && mount.MountPath == sandboxTemplateRegistryConfigDir && mount.ReadOnly {
			foundMount = true
		}
	}
	require.True(t, foundMount)
	require.Equal(t, sandboxTemplateRegistryConfigDir+"/registries.yaml", envValue(pod.Spec.Containers[0].Env, registryConfigFileEnv))
}

func TestBuildPodEscapesDollarSignsInTemplateSpec(t *testing.T) {
	template := newSandboxTemplate("default", "dollar-escape")
	template.Spec.Entrypoint = []string{
		"/bin/sh",
		"-c",
		`set -eu; printf '%s\n' "$$" > /tmp/pid; cut -d ' ' -f 22 /proc/$$/stat > /tmp/start; echo $(POD_NAMESPACE) $(SANDBOX_TEMPLATE_WORKDIR) $(UNKNOWN) $HOME; exec sleep 86400`,
	}
	template.Spec.Envs = []corev1.EnvVar{
		{Name: "LITERAL_DOUBLE_DOLLAR", Value: "$$"},
		{Name: "LITERAL_REF", Value: "$(POD_NAMESPACE)/$(SANDBOX_TEMPLATE_WORKDIR)/$(UNKNOWN)"},
		{Name: "LITERAL_SINGLE_DOLLAR", Value: "$HOME/price=$100$"},
	}

	r := newSandboxTemplateReconciler(t, template)
	reconcileOnce(t, r, client.ObjectKeyFromObject(template))

	var pods corev1.PodList
	require.NoError(t, r.List(context.Background(), &pods))
	require.Len(t, pods.Items, 1)

	rawEnv := envValue(pods.Items[0].Spec.Containers[0].Env, builderImageEnv)
	require.NotEmpty(t, rawEnv)

	envMap := map[string]string{
		"POD_NAMESPACE":           "default",
		workdirEnvName:            sandboxTemplateBuildDir,
		"KUBERNETES_SERVICE_HOST": "10.96.0.1",
	}
	expanded := expandKubeEnvValue(rawEnv, envMap)

	var got apiv1alpha2.SandboxTemplateSpec
	require.NoError(t, json.Unmarshal([]byte(expanded), &got))
	require.Equal(t, template.Spec, got)
}

// expandKubeEnvValue mirrors Kubernetes's expansion.Expand for EnvVar.Value:
// "$$" becomes "$", "$(NAME)" expands via mapping when present (otherwise stays
// literal), and any other "$x" stays literal.
func expandKubeEnvValue(input string, mapping map[string]string) string {
	var out strings.Builder
	for i := 0; i < len(input); i++ {
		if input[i] != '$' || i+1 >= len(input) {
			out.WriteByte(input[i])
			continue
		}
		switch input[i+1] {
		case '$':
			out.WriteByte('$')
			i++
		case '(':
			end := strings.IndexByte(input[i+2:], ')')
			if end < 0 {
				out.WriteString("$(")
				i++
				continue
			}
			name := input[i+2 : i+2+end]
			if val, ok := mapping[name]; ok {
				out.WriteString(val)
			} else {
				out.WriteString("$(")
				out.WriteString(name)
				out.WriteByte(')')
			}
			i += 2 + end
		default:
			out.WriteByte('$')
			out.WriteByte(input[i+1])
			i++
		}
	}
	return out.String()
}

// TestSandboxTemplateBuildNodeSelectorAnnotation: the build node selector
// annotation is merged into the build Pod's nodeSelector, the platform KVM
// selector always wins, and no annotation keeps the platform-only selector.
func TestSandboxTemplateBuildNodeSelectorAnnotation(t *testing.T) {
	for _, test := range []struct {
		name       string
		annotation *string
		want       map[string]string
	}{
		{"no-annotation", nil, map[string]string{sandboxTemplateKVMNodeLabel: "true"}},
		{"merged", ptr(`{"example.com/cpu-family":"family-a","zone":"a"}`), map[string]string{
			sandboxTemplateKVMNodeLabel: "true", "example.com/cpu-family": "family-a", "zone": "a",
		}},
		{"kvm-preserved", ptr(`{"sandbox.fast.io/kvm":"false","cpu":"intel"}`), map[string]string{
			sandboxTemplateKVMNodeLabel: "true", "cpu": "intel",
		}},
		{"empty-object", ptr(`{}`), map[string]string{sandboxTemplateKVMNodeLabel: "true"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			template := newSandboxTemplate("tenant-a", "selector")
			if test.annotation != nil {
				template.Annotations = map[string]string{BuildNodeSelectorAnnotation: *test.annotation}
			}
			r := newSandboxTemplateReconciler(t, template)
			key := client.ObjectKeyFromObject(template)
			reconcileOnce(t, r, key)
			updated := getSandboxTemplate(t, r, key)
			require.Equal(t, apiv1alpha2.SandboxTemplatePhaseBuilding, updated.Status.Phase)
			pods := listBuilderPods(t, r, "tenant-a")
			require.Len(t, pods, 1)
			require.Equal(t, test.want, pods[0].Spec.NodeSelector)
		})
	}
}

func TestSandboxTemplateBuildPodMetadata(t *testing.T) {
	for _, name := range []string{"empty", "populated"} {
		t.Run(name, func(t *testing.T) {
			withMetadata := name == "populated"
			template := newSandboxTemplate("tenant-a", "metadata")
			wantLabels := map[string]string{
				sandboxTemplateBuildLabel:      template.Name,
				sandboxTemplateNamespaceLabel:  template.Namespace,
				sandboxTemplateGenerationLabel: "1",
			}
			if withMetadata {
				template.Labels = map[string]string{
					"example.com/team":             "training",
					sandboxTemplateBuildLabel:      "other",
					sandboxTemplateNamespaceLabel:  "other",
					sandboxTemplateGenerationLabel: "99",
				}
				template.Annotations = map[string]string{
					"example.com/cost-center":                         "research",
					BuildNodeSelectorAnnotation:                       `{"zone":"a"}`,
					PCIEnabledAnnotation:                              "true",
					sandboxTemplateManifestRefAnnot:                   "s3://stale/manifest.json",
					sandboxTemplateArtifactDigestAnn:                  "stale-digest",
					apiv1alpha2.SandboxTemplateArtifactModeAnnotation: "RootfsOnly",
					corev1.LastAppliedConfigAnnotation:                "{}",
				}
				wantLabels["example.com/team"] = "training"
			}
			r := newSandboxTemplateReconciler(t, template)
			key := client.ObjectKeyFromObject(template)
			reconcileOnce(t, r, key)
			pods := listBuilderPods(t, r, template.Namespace)
			require.Len(t, pods, 1)
			require.Equal(t, wantLabels, pods[0].Labels)
			if withMetadata {
				require.Equal(t, map[string]string{"example.com/cost-center": "research"}, pods[0].Annotations)
				require.Equal(t, "a", pods[0].Spec.NodeSelector["zone"])
				pciEnv := builderEnvEntry(&pods[0], builderPCIEnabledEnvName)
				require.NotNil(t, pciEnv)
				require.Equal(t, "1", pciEnv.Value)
			} else {
				require.Empty(t, pods[0].Annotations)
				require.Nil(t, builderEnvEntry(&pods[0], builderPCIEnabledEnvName))
			}
			updated := getSandboxTemplate(t, r, key)
			require.Equal(t, template.Labels, updated.Labels)
			require.Equal(t, template.Annotations, updated.Annotations)
		})
	}
}

func TestSandboxTemplateMetadataEditPreservesBuild(t *testing.T) {
	template := newSandboxTemplate("tenant-a", "metadata-edit")
	template.Labels = map[string]string{"example.com/team": "original"}
	template.Annotations = map[string]string{"example.com/cost-center": "original"}
	r := newSandboxTemplateReconciler(t, template)
	key := client.ObjectKeyFromObject(template)
	reconcileOnce(t, r, key)
	pods := listBuilderPods(t, r, template.Namespace)
	require.Len(t, pods, 1)
	original := pods[0]

	for _, phase := range []corev1.PodPhase{corev1.PodRunning, corev1.PodSucceeded} {
		pod := original.DeepCopy()
		require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(pod), pod))
		pod.Status.Phase = phase
		pod.Status.StartTime = ptr(metav1.Now())
		require.NoError(t, r.Status().Update(context.Background(), pod))
		reconcileOnce(t, r, key)

		updated := getSandboxTemplate(t, r, key)
		status := updated.Status.DeepCopy()
		updated.Labels["example.com/team"] = string(phase)
		updated.Annotations["example.com/cost-center"] = string(phase)
		require.NoError(t, r.Update(context.Background(), &updated))
		reconcileOnce(t, r, key)
		pods = listBuilderPods(t, r, template.Namespace)
		require.Len(t, pods, 1)
		require.Equal(t, original.UID, pods[0].UID)
		require.Equal(t, original.Labels, pods[0].Labels)
		require.Equal(t, original.Annotations, pods[0].Annotations)
		require.Equal(t, *status, getSandboxTemplate(t, r, key).Status)
	}
}

// TestSandboxTemplateInvalidBuildNodeSelectorFailsBeforeCreatingPod: an
// invalid annotation fails the build terminally with no Pod; fixing the
// annotation (no generation bump) retries the build.
func TestSandboxTemplateInvalidBuildNodeSelectorFailsBeforeCreatingPod(t *testing.T) {
	for _, test := range []struct {
		name, value, message string
	}{
		{"not-json", `cpu=amd`, "must be a JSON object"},
		{"nested", `{"cpu":{"family":"amd"}}`, "must be a JSON object"},
		{"non-string", `{"cpu":1}`, "must be a JSON object"},
		{"array", `["cpu"]`, "must be a JSON object"},
		{"null", `null`, "must be a JSON object"},
		{"null-value", `{"cpu":null}`, "must be a JSON object"},
		{"bad-key", `{"bad key!":"amd"}`, "not a valid node selector"},
		{"bad-value", `{"cpu":"family a"}`, "not a valid node selector"},
	} {
		t.Run(test.name, func(t *testing.T) {
			template := newSandboxTemplate("tenant-a", "bad-selector")
			template.Annotations = map[string]string{BuildNodeSelectorAnnotation: test.value}
			r := newSandboxTemplateReconciler(t, template)
			key := client.ObjectKeyFromObject(template)
			reconcileOnce(t, r, key)
			updated := getSandboxTemplate(t, r, key)
			require.Equal(t, apiv1alpha2.SandboxTemplatePhaseFailed, updated.Status.Phase)
			condition := findBuildCondition(t, &updated)
			require.Equal(t, reasonInvalidBuildNodeSelector, condition.Reason)
			require.Equal(t, corev1.ConditionFalse, condition.Status)
			require.Contains(t, condition.Message, test.message)
			require.Empty(t, listBuilderPods(t, r, "tenant-a"))

			// Still invalid: stays Failed without a Pod.
			reconcileOnce(t, r, key)
			require.Empty(t, listBuilderPods(t, r, "tenant-a"))

			// Fixing the annotation retries the same generation.
			updated = getSandboxTemplate(t, r, key)
			updated.Annotations[BuildNodeSelectorAnnotation] = `{"cpu":"amd"}`
			require.NoError(t, r.Update(context.Background(), &updated))
			reconcileOnce(t, r, key)
			healed := getSandboxTemplate(t, r, key)
			require.Equal(t, apiv1alpha2.SandboxTemplatePhaseBuilding, healed.Status.Phase)
			pods := listBuilderPods(t, r, "tenant-a")
			require.Len(t, pods, 1)
			require.Equal(t, "amd", pods[0].Spec.NodeSelector["cpu"])
			require.Equal(t, "true", pods[0].Spec.NodeSelector[sandboxTemplateKVMNodeLabel])
		})
	}
}

// TestSandboxTemplateBuildNodeSelectorLayersOnRuntimeEnvironment: the
// annotation is layered over the Firecracker runtime environment's
// nodeSelector. Keys only in the environment stay, keys only in the
// annotation are added, the annotation wins a collision, and the KVM label
// stays true even when the annotation tries to change it.
func TestSandboxTemplateBuildNodeSelectorLayersOnRuntimeEnvironment(t *testing.T) {
	runtimeEnvironments := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: runtimeenv.ConfigMapName, Namespace: runtimeenv.SystemNamespace},
		Data: map[string]string{runtimeenv.ConfigMapKey: `
version: v1alpha2
environments:
  default:
    nodeSelector:
      example.com/runtime: firecracker
      example.com/cpu-family: any
    runtimes:
      firecracker:
        firecracker:
          kernelPath: /opt/fast-sandbox/firecracker/kernels
`},
	}
	for _, test := range []struct {
		name       string
		annotation *string
		want       map[string]string
	}{
		{"environment-only", nil, map[string]string{
			sandboxTemplateKVMNodeLabel: "true",
			"example.com/runtime":       "firecracker",
			"example.com/cpu-family":    "any",
		}},
		{"annotation-narrows-and-wins", ptr(`{"example.com/cpu-family":"family-a","sandbox.fast.io/kvm":"false","zone":"a"}`), map[string]string{
			sandboxTemplateKVMNodeLabel: "true",
			"example.com/runtime":       "firecracker",
			"example.com/cpu-family":    "family-a",
			"zone":                      "a",
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			template := newSandboxTemplate("tenant-a", "layered")
			if test.annotation != nil {
				template.Annotations = map[string]string{BuildNodeSelectorAnnotation: *test.annotation}
			}
			r := newSandboxTemplateReconciler(t, template, runtimeEnvironments.DeepCopy())
			key := client.ObjectKeyFromObject(template)
			reconcileOnce(t, r, key)
			require.Equal(t, apiv1alpha2.SandboxTemplatePhaseBuilding, getSandboxTemplate(t, r, key).Status.Phase)
			pods := listBuilderPods(t, r, "tenant-a")
			require.Len(t, pods, 1)
			require.Equal(t, test.want, pods[0].Spec.NodeSelector)
		})
	}
}

func TestSandboxTemplatePCIEnabledAnnotation(t *testing.T) {
	for _, test := range []struct {
		name       string
		format     apiv1alpha2.ArtifactFormat
		mode       apiv1alpha2.SandboxSnapshotMode
		publish    string
		annotation *string
		wantEnv    bool
	}{
		{
			name:    "native-absent-defaults-to-mmio",
			format:  apiv1alpha2.ArtifactFormatNative,
			publish: "s3://bucket/sandbox-images/",
		},
		{
			name:       "native-true-enables-pci",
			format:     apiv1alpha2.ArtifactFormatNative,
			publish:    "s3://bucket/sandbox-images/",
			annotation: ptr("true"),
			wantEnv:    true,
		},
		{
			name:       "native-rootfs-only-true-enables-pci",
			format:     apiv1alpha2.ArtifactFormatNative,
			mode:       apiv1alpha2.SandboxSnapshotModeRootfsOnly,
			publish:    "s3://bucket/sandbox-images/",
			annotation: ptr("true"),
			wantEnv:    true,
		},
		{
			name:       "native-false-keeps-mmio",
			format:     apiv1alpha2.ArtifactFormatNative,
			publish:    "s3://bucket/sandbox-images/",
			annotation: ptr("false"),
		},
		{
			name:       "overlaybd-true-enables-pci",
			format:     apiv1alpha2.ArtifactFormatOverlayBD,
			publish:    "oci://registry.example.com/templates/alpine",
			annotation: ptr("true"),
			wantEnv:    true,
		},
		{
			name:    "overlaybd-absent-keeps-mmio",
			format:  apiv1alpha2.ArtifactFormatOverlayBD,
			publish: "oci://registry.example.com/templates/alpine",
		},
		{
			name:       "overlaybd-false-keeps-mmio",
			format:     apiv1alpha2.ArtifactFormatOverlayBD,
			publish:    "oci://registry.example.com/templates/alpine",
			annotation: ptr("false"),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			template := newSandboxTemplate("tenant-a", "pci-optin")
			template.Spec.Output.Format = test.format
			template.Spec.Output.Mode = test.mode
			template.Spec.Output.Publish = test.publish
			if test.format == apiv1alpha2.ArtifactFormatOverlayBD {
				template.Spec.Output.PublishSecretRef = &corev1.LocalObjectReference{Name: "docker-creds"}
			}
			if test.annotation != nil {
				template.Annotations = map[string]string{PCIEnabledAnnotation: *test.annotation}
			}
			r := newSandboxTemplateReconciler(t, template)
			key := client.ObjectKeyFromObject(template)
			reconcileOnce(t, r, key)

			updated := getSandboxTemplate(t, r, key)
			require.Equal(t, apiv1alpha2.SandboxTemplatePhaseBuilding, updated.Status.Phase)
			pods := listBuilderPods(t, r, "tenant-a")
			require.Len(t, pods, 1)
			require.NotContains(t, pods[0].Annotations, PCIEnabledAnnotation)

			wantName, otherName := "FSB_NATIVE_PCI_ENABLED", "FSB_PCI_ENABLED"
			if test.format == apiv1alpha2.ArtifactFormatOverlayBD {
				wantName, otherName = otherName, wantName
			}
			require.Nil(t, builderEnvEntry(&pods[0], otherName))
			entry := builderEnvEntry(&pods[0], wantName)
			if test.wantEnv {
				require.NotNil(t, entry)
				require.Equal(t, "1", entry.Value)
			} else {
				require.Nil(t, entry)
			}
		})
	}
}

func TestSandboxTemplateInvalidPCIEnabledFailsBeforeCreatingPod(t *testing.T) {
	for _, value := range []string{"yes", "", "1", "0", "True", " true "} {
		t.Run("value="+value, func(t *testing.T) {
			template := newSandboxTemplate("tenant-a", "bad-pci")
			template.Annotations = map[string]string{PCIEnabledAnnotation: value}
			r := newSandboxTemplateReconciler(t, template)
			key := client.ObjectKeyFromObject(template)
			reconcileOnce(t, r, key)

			updated := getSandboxTemplate(t, r, key)
			require.Equal(t, apiv1alpha2.SandboxTemplatePhaseFailed, updated.Status.Phase)
			condition := findBuildCondition(t, &updated)
			require.Equal(t, reasonInvalidPCIEnabled, condition.Reason)
			require.Equal(t, corev1.ConditionFalse, condition.Status)
			require.Contains(t, condition.Message, PCIEnabledAnnotation)
			require.Contains(t, condition.Message, `"true" or "false"`)
			require.Empty(t, listBuilderPods(t, r, "tenant-a"))

			// Still invalid: stays Failed without a Pod.
			reconcileOnce(t, r, key)
			require.Empty(t, listBuilderPods(t, r, "tenant-a"))

			// Fixing the annotation retries the same generation.
			updated = getSandboxTemplate(t, r, key)
			updated.Annotations[PCIEnabledAnnotation] = "true"
			require.NoError(t, r.Update(context.Background(), &updated))
			reconcileOnce(t, r, key)

			healed := getSandboxTemplate(t, r, key)
			require.Equal(t, apiv1alpha2.SandboxTemplatePhaseBuilding, healed.Status.Phase)
			pods := listBuilderPods(t, r, "tenant-a")
			require.Len(t, pods, 1)
			entry := builderEnvEntry(&pods[0], builderPCIEnabledEnvName)
			require.NotNil(t, entry)
			require.Equal(t, "1", entry.Value)
		})
	}
}

func TestSandboxTemplateInvalidPCIEnabledRecoveryForOverlayBD(t *testing.T) {
	for _, fix := range []struct {
		name  string
		apply func(annotations map[string]string)
	}{
		{name: "set-false", apply: func(a map[string]string) { a[PCIEnabledAnnotation] = "false" }},
		{name: "remove-annotation", apply: func(a map[string]string) { delete(a, PCIEnabledAnnotation) }},
	} {
		t.Run(fix.name, func(t *testing.T) {
			template := newSandboxTemplate("tenant-a", "oci-pci")
			template.Spec.Output.Format = apiv1alpha2.ArtifactFormatOverlayBD
			template.Spec.Output.Publish = "oci://registry.example.com/templates/alpine"
			template.Spec.Output.PublishSecretRef = &corev1.LocalObjectReference{Name: "docker-creds"}
			template.Annotations = map[string]string{PCIEnabledAnnotation: "yes"}

			r := newSandboxTemplateReconciler(t, template)
			key := client.ObjectKeyFromObject(template)
			reconcileOnce(t, r, key)

			updated := getSandboxTemplate(t, r, key)
			require.Equal(t, apiv1alpha2.SandboxTemplatePhaseFailed, updated.Status.Phase)
			condition := findBuildCondition(t, &updated)
			require.Equal(t, reasonInvalidPCIEnabled, condition.Reason)
			require.Equal(t, corev1.ConditionFalse, condition.Status)
			require.Contains(t, condition.Message, PCIEnabledAnnotation)
			require.Empty(t, listBuilderPods(t, r, "tenant-a"))

			// Still invalid: stays Failed without a Pod.
			reconcileOnce(t, r, key)
			require.Empty(t, listBuilderPods(t, r, "tenant-a"))

			// Fixing the annotation retries the same generation on MMIO.
			updated = getSandboxTemplate(t, r, key)
			fix.apply(updated.Annotations)
			require.NoError(t, r.Update(context.Background(), &updated))
			reconcileOnce(t, r, key)

			healed := getSandboxTemplate(t, r, key)
			require.Equal(t, apiv1alpha2.SandboxTemplatePhaseBuilding, healed.Status.Phase)
			pods := listBuilderPods(t, r, "tenant-a")
			require.Len(t, pods, 1)
			require.Nil(t, builderEnvEntry(&pods[0], builderPCIEnabledEnvName))
			require.Nil(t, builderEnvEntry(&pods[0], builderOCIPCIEnabledEnvName))
		})
	}
}

func TestBuildPodNameAndTemplateLabelValueTrimTrailingPunctuationOnTruncation(t *testing.T) {
	// Index 39 is '.' so name[:40] ends with '.'; appending "-<hash>" without trimming would produce invalid ".-".
	base39 := strings.Repeat("a", 39)
	dotAt40A := base39 + ".alpha-suffix"
	dotAt40B := base39 + ".bravo-suffix"

	tmplA := &apiv1alpha2.SandboxTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: dotAt40A, Generation: 3},
	}
	tmplB := &apiv1alpha2.SandboxTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: dotAt40B, Generation: 3},
	}

	podNameA := buildPodName(tmplA)
	podNameB := buildPodName(tmplB)
	require.NotContains(t, podNameA, ".-")
	require.NotEqual(t, podNameA, podNameB, "sha256 must cover the full original template name")
	require.Empty(t, validation.IsDNS1123Subdomain(podNameA))
	require.Empty(t, validation.IsDNS1123Subdomain(podNameB))

	// Trailing '-' at index 39 must keep the historical "<prefix>--<hash>" Pod
	// name and label value so rolling controller upgrades still match in-flight
	// builder Pods.
	hyphenAt40 := base39 + "-alpha-suffix"
	hyphenTmpl := &apiv1alpha2.SandboxTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: hyphenAt40, Generation: 3},
	}
	hyphenPodName := buildPodName(hyphenTmpl)
	require.Contains(t, hyphenPodName, base39+"--")
	require.Empty(t, validation.IsDNS1123Subdomain(hyphenPodName))

	labelDot := templateLabelValue(dotAt40A)
	labelHyphen := templateLabelValue(hyphenAt40)
	require.Contains(t, labelDot, base39+".-")
	require.Contains(t, labelHyphen, base39+"--")
	require.Empty(t, validation.IsValidLabelValue(labelDot))
	require.Empty(t, validation.IsValidLabelValue(labelHyphen))
}

func TestEffectiveOutputRejectsBlankPublishSecretRefAcrossFormats(t *testing.T) {
	r := &SandboxTemplateReconciler{}
	for _, secretName := range []string{"", "   "} {
		_, err := r.effectiveOutput(apiv1alpha2.OutputSpec{
			Format:           apiv1alpha2.ArtifactFormatNative,
			Publish:          "s3://bucket/store",
			PublishSecretRef: &corev1.LocalObjectReference{Name: secretName},
		}, "s3://bucket/store")
		require.ErrorContains(t, err, "publishSecretRef")
	}
}
