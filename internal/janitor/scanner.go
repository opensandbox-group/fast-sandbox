package janitor

import (
	"context"
	"errors"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
)

type fastletPodLookupKey struct {
	namespace string
	name      string
	uid       string
}

// scanPodCache deduplicates Fastlet Pod liveness lookups within one Scan pass
// while leaving pre-delete revalidation in doCleanup uncached.
type scanPodCache struct {
	byKey map[fastletPodLookupKey]bool
	// liveUIDs records only proven-live Pod UIDs so UID-only backends (such as
	// OCIBackend) can skip a cluster-wide Pod LIST after another backend has
	// already verified the same Fastlet Pod UID in this pass. Negative lookups
	// at a specific (namespace, name) coordinate are never generalized to UID.
	liveUIDs map[string]struct{}
}

func newScanPodCache() *scanPodCache {
	return &scanPodCache{
		byKey:    make(map[fastletPodLookupKey]bool),
		liveUIDs: make(map[string]struct{}),
	}
}

func fastletPodKey(resource ResourceIdentity) fastletPodLookupKey {
	if resource.FastletPodName != "" && resource.FastletPodNamespace != "" {
		return fastletPodLookupKey{
			namespace: resource.FastletPodNamespace,
			name:      resource.FastletPodName,
			uid:       resource.FastletPodUID,
		}
	}
	return fastletPodLookupKey{uid: resource.FastletPodUID}
}

func (j *Janitor) Scan(ctx context.Context) {
	j.scanMu.Lock()
	defer j.scanMu.Unlock()
	j.scanLocked(ctx)
}

// runPeriodicScan skips overlapping periodic ticks if a scan is already
// in flight; event-driven Pod-deletion callers use Scan so deletion signals
// still serialize after an in-flight pass rather than being dropped.
func (j *Janitor) runPeriodicScan(ctx context.Context) {
	if !j.scanMu.TryLock() {
		return
	}
	defer j.scanMu.Unlock()
	j.scanLocked(ctx)
}

func (j *Janitor) scanLocked(ctx context.Context) {
	podCache := newScanPodCache()
	for _, backend := range j.backends {
		if ctx.Err() != nil {
			return
		}
		resources, err := backend.Scan(ctx)
		if err != nil {
			klog.ErrorS(err, "Janitor backend scan failed", "backend", backend.Name())
			continue
		}
		for _, resource := range resources {
			if ctx.Err() != nil {
				return
			}
			decision, err := j.cleanupDecisionWithPodCache(ctx, resource, podCache)
			if err != nil {
				klog.ErrorS(err, "Janitor authority check failed closed", "backend", resource.Backend, "resource", resource.ResourceID)
				continue
			}
			if !decision.Eligible {
				klog.V(2).InfoS("janitor scan skip; resource not eligible for cleanup", "backend", resource.Backend, "resource", resource.ResourceID, "reason", decision.Reason)
				continue
			}
			klog.InfoS("enqueuing orphan node resource", "backend", resource.Backend, "resource", resource.ResourceID, "reason", decision.Reason)
			j.queue.Add(CleanupTask{Resource: resource})
		}
	}
}

// cleanupDecision is shared by discovery and pre-delete revalidation. Any API
// or identity ambiguity fails closed.
func (j *Janitor) cleanupDecision(ctx context.Context, resource ResourceIdentity) (CleanupDecision, error) {
	return j.cleanupDecisionWithPodCache(ctx, resource, nil)
}

func (j *Janitor) cleanupDecisionWithPodCache(ctx context.Context, resource ResourceIdentity, podCache *scanPodCache) (CleanupDecision, error) {
	if resource.Backend == "" || resource.ResourceID == "" || resource.FastletPodUID == "" {
		return CleanupDecision{}, errors.New("resource is missing backend, ID, or Fastlet Pod UID")
	}
	if resource.CreatedAt.IsZero() || j.now().Sub(resource.CreatedAt) < j.orphanTimeout() {
		return CleanupDecision{Reason: "OrphanGracePeriod"}, nil
	}
	podExists, err := j.exactFastletPodExistsCached(ctx, resource, podCache)
	if err != nil {
		return CleanupDecision{}, err
	}
	if podExists {
		return CleanupDecision{Reason: "FastletPodStillExists"}, nil
	}
	if resource.SandboxUID == "" {
		return CleanupDecision{Eligible: true, Reason: "UnboundResourceFromLostPod"}, nil
	}

	sandbox, found, err := j.findSandbox(ctx, resource)
	if err != nil {
		return CleanupDecision{}, err
	}
	if !found || string(sandbox.UID) != resource.SandboxUID {
		return CleanupDecision{Eligible: true, Reason: "SandboxIdentityMissing"}, nil
	}
	placement := sandbox.Status.Placement
	if placement.FastletName == "" {
		return CleanupDecision{Eligible: true, Reason: "SandboxUnassigned"}, nil
	}
	if string(placement.FastletPodUID) != resource.FastletPodUID {
		return CleanupDecision{Eligible: true, Reason: "AssignmentMoved"}, nil
	}
	if resource.InstanceGeneration <= 0 || resource.AssignmentAttempt <= 0 {
		return CleanupDecision{Reason: "InvalidResourceFence"}, nil
	}
	currentGeneration := sandbox.Status.Runtime.Generation
	if currentGeneration < apiv1alpha2.InitialInstanceGeneration {
		currentGeneration = apiv1alpha2.InitialInstanceGeneration
	}
	if currentGeneration > resource.InstanceGeneration || placement.Attempt > resource.AssignmentAttempt {
		return CleanupDecision{Eligible: true, Reason: "ResourceFenceSuperseded"}, nil
	}
	if currentGeneration < resource.InstanceGeneration || placement.Attempt < resource.AssignmentAttempt {
		return CleanupDecision{Reason: "ResourceFenceAheadOfControlPlane"}, nil
	}
	if sandbox.Status.Runtime.State == apiv1alpha2.RuntimeUnavailable && sandbox.Status.Placement.Recovery != nil {
		return CleanupDecision{Eligible: true, Reason: "SandboxMarkedLost"}, nil
	}
	return CleanupDecision{Reason: "AssignmentStillAuthoritative"}, nil
}

func (j *Janitor) exactFastletPodExistsCached(ctx context.Context, resource ResourceIdentity, cache *scanPodCache) (bool, error) {
	if cache == nil {
		return j.exactFastletPodExists(ctx, resource)
	}
	key := fastletPodKey(resource)
	if exists, ok := cache.byKey[key]; ok {
		return exists, nil
	}
	if key.name == "" && key.namespace == "" {
		if _, live := cache.liveUIDs[key.uid]; live {
			cache.byKey[key] = true
			return true, nil
		}
	}
	exists, err := j.exactFastletPodExists(ctx, resource)
	if err != nil {
		return false, err
	}
	cache.byKey[key] = exists
	if exists {
		cache.liveUIDs[resource.FastletPodUID] = struct{}{}
	}
	return exists, nil
}

func (j *Janitor) exactFastletPodExists(ctx context.Context, resource ResourceIdentity) (bool, error) {
	if j.kubeClient == nil {
		return false, errors.New("Kubernetes Pod client is not configured")
	}
	if resource.FastletPodName != "" && resource.FastletPodNamespace != "" {
		pod, err := j.kubeClient.CoreV1().Pods(resource.FastletPodNamespace).Get(ctx, resource.FastletPodName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return string(pod.UID) == resource.FastletPodUID && pod.DeletionTimestamp == nil, nil
	}
	listOpts := metav1.ListOptions{}
	if j.nodeName != "" {
		listOpts.FieldSelector = "spec.nodeName=" + j.nodeName
	}
	pods, err := j.kubeClient.CoreV1().Pods("").List(ctx, listOpts)
	if err != nil {
		return false, err
	}
	for index := range pods.Items {
		pod := &pods.Items[index]
		if string(pod.UID) == resource.FastletPodUID && pod.DeletionTimestamp == nil {
			return true, nil
		}
	}
	return false, nil
}

func (j *Janitor) findSandbox(ctx context.Context, resource ResourceIdentity) (*apiv1alpha2.Sandbox, bool, error) {
	if j.K8sClient == nil {
		return nil, false, errors.New("Sandbox client is not configured")
	}
	if resource.SandboxName != "" && resource.SandboxNamespace != "" {
		var sandbox apiv1alpha2.Sandbox
		err := j.K8sClient.Get(ctx, types.NamespacedName{Namespace: resource.SandboxNamespace, Name: resource.SandboxName}, &sandbox)
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		if err != nil {
			return nil, false, err
		}
		return &sandbox, true, nil
	}
	var list apiv1alpha2.SandboxList
	if err := j.K8sClient.List(ctx, &list); err != nil {
		return nil, false, err
	}
	for index := range list.Items {
		if string(list.Items[index].UID) == resource.SandboxUID {
			return list.Items[index].DeepCopy(), true, nil
		}
	}
	return nil, false, nil
}

func (resource ResourceIdentity) String() string {
	return fmt.Sprintf("%s/%s", resource.Backend, resource.ResourceID)
}
