package suiteenv

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/e2e-framework/klient/conf"
	envpkg "sigs.k8s.io/e2e-framework/pkg/env"
	"sigs.k8s.io/e2e-framework/pkg/envconf"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	e2eenv "fast-sandbox/test/e2e/env"
)

const (
	DefaultControllerNamespace = "fast-sandbox-system"
	defaultNamespacePrefix     = "fsb-e2e"
	maxNamespaceLength         = 63
	defaultFastletImage        = "fast-sandbox/fastlet:dev"
	defaultActionFixtureImage  = "fast-sandbox/sandbox-action-fixture:dev"
)

var requireProfile = e2eenv.Require

type CleanupFunc func(context.Context) error

type Option func(*SuiteEnv)

type SuiteEnv struct {
	env                 envpkg.Environment
	cfg                 *envconf.Config
	controllerNamespace string
	namespacePrefix     string
	runID               string
	cleanups            []CleanupFunc
	namespaceCounter    uint64
}

func New(opts ...Option) *SuiteEnv {
	cfg := envconf.New()
	suiteEnv := &SuiteEnv{
		cfg:                 cfg,
		controllerNamespace: DefaultControllerNamespace,
		namespacePrefix:     defaultNamespacePrefix,
		runID:               newRunID(),
	}

	for _, opt := range opts {
		opt(suiteEnv)
	}

	if cfg.KubeconfigFile() == "" {
		if kubeconfig := os.Getenv("KUBECONFIG"); kubeconfig != "" {
			cfg.WithKubeconfigFile(kubeconfig)
		}
	}
	if suiteEnv.controllerNamespace == "" {
		suiteEnv.controllerNamespace = DefaultControllerNamespace
	}
	if suiteEnv.namespacePrefix == "" {
		suiteEnv.namespacePrefix = defaultNamespacePrefix
	}

	suiteEnv.env = envpkg.NewWithConfig(cfg)
	return suiteEnv
}

func WithKubeconfig(path string) Option {
	return func(env *SuiteEnv) {
		env.cfg.WithKubeconfigFile(path)
	}
}

func WithNamespacePrefix(prefix string) Option {
	return func(env *SuiteEnv) {
		env.namespacePrefix = sanitizeDNSLabel(prefix)
	}
}

func (e *SuiteEnv) Env() envpkg.Environment {
	return e.env
}

func (e *SuiteEnv) Config() *envconf.Config {
	return e.cfg
}

func (e *SuiteEnv) ControllerNamespace() string {
	return e.controllerNamespace
}

func (e *SuiteEnv) AllocateNamespace(name string) string {
	suffix := atomic.AddUint64(&e.namespaceCounter, 1)
	base := strings.Join(filterEmpty([]string{
		sanitizeDNSLabel(e.namespacePrefix),
		sanitizeDNSLabel(name),
	}), "-")
	uniqueSuffix := fmt.Sprintf("-%s-%d", e.runID, suffix)
	namespace := base + uniqueSuffix
	if len(namespace) <= maxNamespaceLength {
		return namespace
	}

	maxBaseLength := maxNamespaceLength - len(uniqueSuffix)
	if maxBaseLength < 1 {
		return namespace[len(namespace)-maxNamespaceLength:]
	}
	return strings.Trim(base[:maxBaseLength], "-") + uniqueSuffix
}

func (e *SuiteEnv) RegisterCleanup(fn CleanupFunc) {
	if fn == nil {
		return
	}
	e.cleanups = append(e.cleanups, fn)
}

func (e *SuiteEnv) RunCleanups(ctx context.Context) error {
	var firstErr error
	for i := len(e.cleanups) - 1; i >= 0; i-- {
		if err := e.cleanups[i](ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	e.cleanups = nil
	return firstErr
}

func RequireBasic(t testing.TB) *e2eenv.Manager {
	t.Helper()
	return requireProfile(t, e2eenv.ProfileBasic)
}

func RequireGVisor(t testing.TB) *e2eenv.Manager {
	t.Helper()
	return requireProfile(t, e2eenv.ProfileGVisor)
}

func RequireKataQemu(t testing.TB) *e2eenv.Manager {
	t.Helper()
	return requireProfile(t, e2eenv.ProfileKataQemu)
}

func RequireKataClh(t testing.TB) *e2eenv.Manager {
	t.Helper()
	return requireProfile(t, e2eenv.ProfileKataClh)
}

func RequireKataFc(t testing.TB) *e2eenv.Manager {
	t.Helper()
	return requireProfile(t, e2eenv.ProfileKataFc)
}

func RequireKataDragonball(t testing.TB) *e2eenv.Manager {
	t.Helper()
	return requireProfile(t, e2eenv.ProfileKataDragonball)
}

func (e *SuiteEnv) MustKubeClient(t *testing.T) client.Client {
	t.Helper()

	cfg, err := conf.New(e.cfg.KubeconfigFile())
	if err != nil {
		t.Fatalf("resolve kubeconfig: %v", err)
	}

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("add core scheme: %v", err)
	}
	if err := apiv1alpha2.AddToScheme(scheme); err != nil {
		t.Fatalf("add fast-sandbox scheme: %v", err)
	}

	k8sClient, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("create kube client: %v", err)
	}
	return k8sClient
}

func DeleteNamespace(ctx context.Context, t *testing.T, kubeClient client.Client, namespace string) {
	t.Helper()
	if t.Failed() {
		DumpNamespaceDiagnostics(ctx, t, kubeClient, namespace)
	}
	if strings.TrimSpace(os.Getenv("FAST_SANDBOX_E2E_PRESERVE_NAMESPACE")) == "1" {
		t.Logf("preserving e2e namespace %s because FAST_SANDBOX_E2E_PRESERVE_NAMESPACE=1", namespace)
		return
	}

	deleteCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	ns := &corev1.Namespace{}
	ns.Name = namespace
	if err := kubeClient.Delete(deleteCtx, ns); err != nil && !errors.IsNotFound(err) {
		t.Fatalf("delete namespace %s: %v", namespace, err)
	}
}

// DumpNamespaceDiagnostics logs the Pools, Sandboxes, Pods, and recent Events
// in namespace before teardown removes them.
func DumpNamespaceDiagnostics(ctx context.Context, t testing.TB, kubeClient client.Client, namespace string) {
	t.Helper()
	if kubeClient == nil || namespace == "" {
		return
	}
	// Diagnostics run after a test failure or timeout, so detach from the
	// caller's possibly expired context.
	dumpCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()

	t.Logf("=== namespace diagnostics: %s ===", namespace)
	dumpPools(dumpCtx, t, kubeClient, namespace)
	dumpSandboxes(dumpCtx, t, kubeClient, namespace)
	dumpPods(dumpCtx, t, kubeClient, namespace)
	dumpEvents(dumpCtx, t, kubeClient, namespace)
}

func dumpPools(ctx context.Context, t testing.TB, kubeClient client.Client, namespace string) {
	var pools apiv1alpha2.SandboxPoolList
	if err := kubeClient.List(ctx, &pools, client.InNamespace(namespace)); err != nil {
		t.Logf("  pools: list error: %v", err)
		return
	}
	for i := range pools.Items {
		pool := &pools.Items[i]
		upgrade := ""
		if pool.Status.Upgrade != nil {
			upgrade = fmt.Sprintf(" upgrade=%s(outdated=%d,ready=%d/%d)", pool.Status.Upgrade.Phase, pool.Status.Upgrade.Outdated, pool.Status.Upgrade.Ready, pool.Status.Upgrade.Desired)
		}
		t.Logf("  pool/%s ready=%d/%d capacity=[%d..%d] conditions=[%s]%s",
			pool.Name, pool.Status.ReadyPods, pool.Status.CurrentPods,
			pool.Spec.Capacity.PoolMin, pool.Spec.Capacity.PoolMax,
			formatMetaConditions(pool.Status.Conditions), upgrade)
	}
}

func dumpSandboxes(ctx context.Context, t testing.TB, kubeClient client.Client, namespace string) {
	var sandboxes apiv1alpha2.SandboxList
	if err := kubeClient.List(ctx, &sandboxes, client.InNamespace(namespace)); err != nil {
		t.Logf("  sandboxes: list error: %v", err)
		return
	}
	for i := range sandboxes.Items {
		sb := &sandboxes.Items[i]
		t.Logf("  sandbox/%s deleting=%t placement=%s(%s)#%d runtime=%s(%q) conditions=[%s]",
			sb.Name, sb.DeletionTimestamp != nil,
			sb.Status.Placement.FastletName, sb.Status.Placement.FastletPodUID, sb.Status.Placement.Attempt,
			sb.Status.Runtime.State, sb.Status.Runtime.Message,
			formatMetaConditions(sb.Status.Conditions))
	}
}

func dumpPods(ctx context.Context, t testing.TB, kubeClient client.Client, namespace string) {
	var pods corev1.PodList
	if err := kubeClient.List(ctx, &pods, client.InNamespace(namespace)); err != nil {
		t.Logf("  pods: list error: %v", err)
		return
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		ready := false
		for _, condition := range pod.Status.Conditions {
			if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
				ready = true
				break
			}
		}
		containers := summarizePodContainers(pod.Status.ContainerStatuses)
		drain := summarizeDrainAnnotations(pod.Annotations)
		t.Logf("  pod/%s uid=%s phase=%s ready=%t deleting=%t node=%s%s%s",
			pod.Name, pod.UID, pod.Status.Phase, ready, pod.DeletionTimestamp != nil, pod.Spec.NodeName, drain, containers)
	}
}

func dumpEvents(ctx context.Context, t testing.TB, kubeClient client.Client, namespace string) {
	var events corev1.EventList
	if err := kubeClient.List(ctx, &events, client.InNamespace(namespace)); err != nil {
		t.Logf("  events: list error: %v", err)
		return
	}
	sort.Slice(events.Items, func(i, j int) bool {
		return eventTimestamp(&events.Items[i]).Before(eventTimestamp(&events.Items[j]))
	})
	const maxEvents = 30
	start := max(0, len(events.Items)-maxEvents)
	for i := start; i < len(events.Items); i++ {
		ev := &events.Items[i]
		t.Logf("  event %s %s/%s %s: %s", ev.Type, ev.InvolvedObject.Kind, ev.InvolvedObject.Name, ev.Reason, ev.Message)
	}
}

func eventTimestamp(event *corev1.Event) time.Time {
	switch {
	case !event.LastTimestamp.IsZero():
		return event.LastTimestamp.Time
	case !event.EventTime.IsZero():
		return event.EventTime.Time
	default:
		return event.CreationTimestamp.Time
	}
}

func summarizePodContainers(statuses []corev1.ContainerStatus) string {
	var details []string
	for _, status := range statuses {
		switch {
		case status.State.Waiting != nil:
			details = append(details, fmt.Sprintf("%s=Waiting(%s:%s)", status.Name, status.State.Waiting.Reason, status.State.Waiting.Message))
		case status.State.Terminated != nil:
			details = append(details, fmt.Sprintf("%s=Terminated(%s,exit=%d:%s)", status.Name, status.State.Terminated.Reason, status.State.Terminated.ExitCode, status.State.Terminated.Message))
		case !status.Ready:
			details = append(details, fmt.Sprintf("%s=NotReady(restarts=%d)", status.Name, status.RestartCount))
		}
	}
	if len(details) == 0 {
		return ""
	}
	return " containers=[" + strings.Join(details, ", ") + "]"
}

func summarizeDrainAnnotations(annotations map[string]string) string {
	if len(annotations) == 0 {
		return ""
	}
	var details []string
	for _, key := range []string{
		"fast-sandbox.io/drain-reason",
		"fast-sandbox.io/drain-id",
		"fast-sandbox.io/drain-acked-id",
	} {
		if value := annotations[key]; value != "" {
			details = append(details, strings.TrimPrefix(key, "fast-sandbox.io/")+"="+value)
		}
	}
	if len(details) == 0 {
		return ""
	}
	return " drain=[" + strings.Join(details, ",") + "]"
}

func formatMetaConditions(conditions []metav1.Condition) string {
	items := make([]string, 0, len(conditions))
	for _, condition := range conditions {
		entry := fmt.Sprintf("%s=%s", condition.Type, condition.Status)
		if condition.Reason != "" || condition.Message != "" {
			entry += fmt.Sprintf("(%s:%s)", condition.Reason, condition.Message)
		}
		items = append(items, entry)
	}
	return strings.Join(items, ", ")
}

func FastletImage() string {
	for _, key := range []string{"FAST_SANDBOX_FASTLET_IMAGE", "FASTLET_IMAGE"} {
		if value := strings.TrimSpace(os.Getenv(key)); value != "" {
			return value
		}
	}
	return defaultFastletImage
}

func ActionFixtureImage() string {
	if value := strings.TrimSpace(os.Getenv("FAST_SANDBOX_ACTION_FIXTURE_IMAGE")); value != "" {
		return value
	}
	return defaultActionFixtureImage
}

// SmallSandboxResourceProfile keeps e2e Pool capacity arithmetic realistic
// while fitting several isolated Fastlet Pods on a single-node kind cluster.
func SmallSandboxResourceProfile() apiv1alpha2.SandboxResourceProfile {
	return apiv1alpha2.NewLegacySandboxResourceProfile(
		resource.MustParse("50m"), resource.MustParse("64Mi"), 64,
	)
}

func sanitizeDNSLabel(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	if value == "" {
		return "suite"
	}

	var b strings.Builder
	lastDash := false
	for _, r := range value {
		isAlphaNum := (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9')
		if isAlphaNum {
			b.WriteRune(r)
			lastDash = false
			continue
		}
		if !lastDash && b.Len() > 0 {
			b.WriteByte('-')
			lastDash = true
		}
	}

	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "suite"
	}
	return out
}

func filterEmpty(values []string) []string {
	filtered := make([]string, 0, len(values))
	for _, value := range values {
		if value != "" {
			filtered = append(filtered, value)
		}
	}
	return filtered
}

func newRunID() string {
	var value [4]byte
	if _, err := rand.Read(value[:]); err == nil {
		return hex.EncodeToString(value[:])
	}
	return strconv.FormatUint(uint64(time.Now().UnixNano())&0xffffffff, 16)
}
