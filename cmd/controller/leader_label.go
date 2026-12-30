package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"fast-sandbox/internal/controlplane"
)

const (
	leaderPodLabelKey   = "fast-sandbox.io/leader"
	leaderPodLabelValue = "true"

	inClusterNamespacePath = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

	defaultLeaderElectLeaseDuration  = 15 * time.Second
	defaultLeaderElectRenewDeadline  = 10 * time.Second
	defaultLeaderElectRetryPeriod    = 2 * time.Second
	defaultManagerGracefulShutdown   = 30 * time.Second
	defaultLeaderLabelReleaseTimeout = 3 * time.Second
	defaultLeaderLabelSyncInterval   = 10 * time.Second
)

// optionalBoolFlag distinguishes an unset boolean flag (falling back to the
// role-specific default) from an explicit --leader-elect=true/false override.
type optionalBoolFlag struct {
	set   bool
	value bool
}

func (f *optionalBoolFlag) String() string {
	if !f.set {
		return "auto (true for controller and all, false for fastpath)"
	}
	return strconv.FormatBool(f.value)
}

func (f *optionalBoolFlag) Set(raw string) error {
	parsed, err := strconv.ParseBool(raw)
	if err != nil {
		return fmt.Errorf("parse boolean value %q: %w", raw, err)
	}
	f.set = true
	f.value = parsed
	return nil
}

func (f *optionalBoolFlag) IsBoolFlag() bool { return true }

func resolveLeaderElection(role controlplane.Role, override optionalBoolFlag) (bool, error) {
	enabled := role.LeaderElection()
	if override.set {
		enabled = override.value
	}
	if role == controlplane.RoleFastPath && enabled {
		return false, errors.New("--leader-elect=true is not supported with --role=fastpath; FastPath replicas are multi-active")
	}
	return enabled, nil
}

func validateLeaderElectionTimings(leaseDuration, renewDeadline, retryPeriod time.Duration) error {
	if leaseDuration <= 0 || renewDeadline <= 0 || retryPeriod <= 0 {
		return errors.New("leader election lease-duration, renew-deadline, and retry-period must be positive")
	}
	if leaseDuration <= renewDeadline {
		return fmt.Errorf("--leader-elect-lease-duration (%s) must be greater than --leader-elect-renew-deadline (%s)", leaseDuration, renewDeadline)
	}
	if renewDeadline <= retryPeriod {
		return fmt.Errorf("--leader-elect-renew-deadline (%s) must be greater than --leader-elect-retry-period (%s)", renewDeadline, retryPeriod)
	}
	return nil
}

// resolveLeaderPodIdentity determines the Pod namespace and name used to
// advertise fast-sandbox.io/leader=true when --role=all runs with leader
// election. Explicit Downward API env vars win; in-cluster Pods without
// Downward API env vars fall back to the projected ServiceAccount namespace
// file and Pod HOSTNAME so image-only upgrades do not crash-loop, whereas
// out-of-cluster processes refuse to guess the host machine's hostname.
func resolveLeaderPodIdentity(podNamespaceEnv, podNameEnv, hostnameEnv, namespaceFile string) (types.NamespacedName, error) {
	podNamespace := strings.TrimSpace(podNamespaceEnv)
	podName := strings.TrimSpace(podNameEnv)
	if podNamespace != "" && podName != "" {
		return types.NamespacedName{Namespace: podNamespace, Name: podName}, nil
	}

	rawNamespace, err := os.ReadFile(namespaceFile)
	if err != nil {
		return types.NamespacedName{}, errors.New("--role=all with --leader-elect=true outside a Kubernetes Pod requires POD_NAME and POD_NAMESPACE (or pass --leader-elect=false for out-of-cluster runs)")
	}
	if podNamespace == "" {
		podNamespace = strings.TrimSpace(string(rawNamespace))
	}
	if podName == "" {
		podName = strings.TrimSpace(hostnameEnv)
	}
	if podNamespace == "" || podName == "" {
		return types.NamespacedName{}, fmt.Errorf("resolve leader Pod identity: incomplete namespace=%q name=%q (inject POD_NAME and POD_NAMESPACE via Downward API)", podNamespace, podName)
	}
	return types.NamespacedName{Namespace: podNamespace, Name: podName}, nil
}

// leaderPodLabeler routes ClusterIP traffic for Service/fast-sandbox-fastpath
// exclusively to the active --role=all Leader while allowing Standby Pods to
// stay Ready for Deployment RollingUpdates. All reads and patches use a direct
// uncached API client so failover never acts on a lagging watch cache.
type leaderPodLabeler struct {
	client       client.Client
	self         types.NamespacedName
	syncInterval time.Duration
}

func (l *leaderPodLabeler) Claim(ctx context.Context) error {
	if err := l.clearStalePeerLabels(ctx); err != nil {
		return err
	}
	return l.setSelfLabel(ctx)
}

func (l *leaderPodLabeler) Maintain(ctx context.Context) {
	interval := l.syncInterval
	if interval <= 0 {
		interval = defaultLeaderLabelSyncInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := l.Claim(ctx); err != nil && ctx.Err() == nil {
				klog.ErrorS(err, "Reconcile leader Pod label", "pod", l.self.String())
			}
		}
	}
}

func (l *leaderPodLabeler) Release(ctx context.Context) error {
	return retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		var pod corev1.Pod
		if err := l.client.Get(ctx, l.self, &pod); err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return fmt.Errorf("get leader Pod %s for label release: %w", l.self, err)
		}
		if pod.Labels[leaderPodLabelKey] == "" {
			return nil
		}
		original := pod.DeepCopy()
		delete(pod.Labels, leaderPodLabelKey)
		if err := l.client.Patch(ctx, &pod, client.MergeFrom(original)); err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return fmt.Errorf("clear leader label on Pod %s: %w", l.self, err)
		}
		return nil
	})
}

func (l *leaderPodLabeler) clearStalePeerLabels(ctx context.Context) error {
	var labeledPods corev1.PodList
	if err := l.client.List(ctx, &labeledPods,
		client.InNamespace(l.self.Namespace),
		client.MatchingLabels{leaderPodLabelKey: leaderPodLabelValue},
	); err != nil {
		return fmt.Errorf("list Pods carrying %s in namespace %s: %w", leaderPodLabelKey, l.self.Namespace, err)
	}
	for i := range labeledPods.Items {
		peerName := labeledPods.Items[i].Name
		if peerName == l.self.Name {
			continue
		}
		peerKey := types.NamespacedName{Namespace: l.self.Namespace, Name: peerName}
		err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
			var peer corev1.Pod
			if getErr := l.client.Get(ctx, peerKey, &peer); getErr != nil {
				if apierrors.IsNotFound(getErr) {
					return nil
				}
				return getErr
			}
			if peer.Labels[leaderPodLabelKey] == "" {
				return nil
			}
			original := peer.DeepCopy()
			delete(peer.Labels, leaderPodLabelKey)
			if patchErr := l.client.Patch(ctx, &peer, client.MergeFrom(original)); patchErr != nil && !apierrors.IsNotFound(patchErr) {
				return patchErr
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("clear stale leader label from peer Pod %s: %w", peerKey, err)
		}
		klog.InfoS("cleared stale leader label from peer Pod", "peerPod", peerKey.String(), "leaderPod", l.self.String())
	}
	return nil
}

func (l *leaderPodLabeler) setSelfLabel(ctx context.Context) error {
	return retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		var pod corev1.Pod
		if err := l.client.Get(ctx, l.self, &pod); err != nil {
			return fmt.Errorf("get leader Pod %s: %w", l.self, err)
		}
		if pod.DeletionTimestamp != nil {
			return fmt.Errorf("leader Pod %s is terminating; refusing to advertise %s=%s", l.self, leaderPodLabelKey, leaderPodLabelValue)
		}
		if pod.Labels[leaderPodLabelKey] == leaderPodLabelValue {
			return nil
		}
		original := pod.DeepCopy()
		if pod.Labels == nil {
			pod.Labels = make(map[string]string, 1)
		}
		pod.Labels[leaderPodLabelKey] = leaderPodLabelValue
		if err := l.client.Patch(ctx, &pod, client.MergeFrom(original)); err != nil {
			return fmt.Errorf("set leader label on Pod %s: %w", l.self, err)
		}
		klog.InfoS("advertised leader Pod label", "pod", l.self.String(), "label", leaderPodLabelKey)
		return nil
	})
}
