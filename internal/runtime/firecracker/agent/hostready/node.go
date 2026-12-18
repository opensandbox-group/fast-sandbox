package hostready

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
)

// The scheduling labels the reconciler manages. They already existed in
// the cluster semantics (the SandboxTemplate builder selects
// sandbox.fast.io/kvm, the fastlet pods and pools select
// fast-sandbox.io/firecracker-node); the agent turns them from
// manually-applied static labels into readiness-driven ones.
const (
	// LabelKVM marks the node as able to run Firecracker workloads (the
	// SandboxTemplate builder schedules on it).
	LabelKVM = "sandbox.fast.io/kvm"
	// LabelFirecrackerNode marks the node as ready for firecracker
	// fastlets (pools nodeSelector onto it).
	LabelFirecrackerNode = "fast-sandbox.io/firecracker-node"
	// LabelCPUTemplate marks which snapshot CPU template tier the node
	// restores: "T2", "T2A", or "none" (identity-matched unmasked
	// snapshots only). See docs/guides/snapshot-cpu-compatibility.md.
	LabelCPUTemplate = "sandbox.fast.io/cpu-template"
	// LabelCPUIdentity carries the vendor-family-model identity of a
	// "none"-tier node. Set only alongside LabelCPUTemplate: "none".
	LabelCPUIdentity = "sandbox.fast.io/cpu-identity"
	// LabelCPUStepping carries the CPU stepping of a "none"-tier node.
	// Restore admission matches unmasked snapshots on vendor, family, model
	// and stepping, so LabelCPUIdentity and LabelCPUStepping together are
	// the scheduling key for them: two steppings of one model share an
	// identity label but not each other's snapshots. Set only alongside
	// LabelCPUIdentity; a separate label keeps identity-only selectors
	// working.
	LabelCPUStepping = "sandbox.fast.io/cpu-stepping"
	// ConditionFirecrackerReady is the Node condition reporting the last
	// check pass (True when ready, False with the failing summary).
	ConditionFirecrackerReady = "FirecrackerReady"
)

// NodeClient abstracts the node API surface the reconciler needs (tests
// fake it; production wraps client-go).
type NodeClient interface {
	GetNode(ctx context.Context, name string) (*corev1.Node, error)
	PatchNode(ctx context.Context, name string, patch []byte) error
	PatchNodeStatus(ctx context.Context, name string, patch []byte) error
}

// NodeWatcher is the optional watch half of the node API surface. Clients
// that implement it get an event-driven cordon observer; others fall back
// to the short-interval GetNode loop. Kept separate from NodeClient so the
// labels/condition path does not require watch support in every fake.
type NodeWatcher interface {
	WatchNode(ctx context.Context, name string) (watch.Interface, error)
}

// ClientsetNodeClient adapts a client-go clientset.
type ClientsetNodeClient struct {
	Clientset kubernetes.Interface
}

// GetNode fetches one node.
func (c ClientsetNodeClient) GetNode(ctx context.Context, name string) (*corev1.Node, error) {
	return c.Clientset.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
}

// WatchNode watches exactly one Node (fieldSelector on metadata.name, so
// the API server filters server-side). The agent's ServiceAccount already
// carries nodes get/list/watch.
func (c ClientsetNodeClient) WatchNode(ctx context.Context, name string) (watch.Interface, error) {
	return c.Clientset.CoreV1().Nodes().Watch(ctx, metav1.ListOptions{
		FieldSelector: "metadata.name=" + name,
	})
}

// PatchNode applies a strategic merge patch to the node metadata.
func (c ClientsetNodeClient) PatchNode(ctx context.Context, name string, patch []byte) error {
	_, err := c.Clientset.CoreV1().Nodes().Patch(ctx, name, types.StrategicMergePatchType, patch, metav1.PatchOptions{})
	return err
}

// PatchNodeStatus applies a strategic merge patch to the node status
// subresource (conditions live there).
func (c ClientsetNodeClient) PatchNodeStatus(ctx context.Context, name string, patch []byte) error {
	_, err := c.Clientset.CoreV1().Nodes().Patch(ctx, name, types.StrategicMergePatchType, patch, metav1.PatchOptions{}, "status")
	return err
}

// NodeReconciler converges one node's labels and condition onto the
// readiness report. Patches are computed against the observed node, so an
// unchanged pass is a no-op (the 5-minute recheck does not churn the API).
// The same GetNode observes spec.unschedulable, so the agent reports a
// cordon without a second read and without any new RBAC.
type NodeReconciler struct {
	client   NodeClient
	nodeName string

	mu            sync.RWMutex
	unschedulable bool
	observed      bool
}

// NewNodeReconciler builds the reconciler for one node.
func NewNodeReconciler(client NodeClient, nodeName string) *NodeReconciler {
	return &NodeReconciler{client: client, nodeName: nodeName}
}

// Apply converges labels + condition onto the report outcome. cpuTemplate
// is the node's compatibility tier ("T2"/"T2A"/"none") for the
// LabelCPUTemplate scheduling label; empty removes the label. cpuIdentity
// (vendor-family-model) and cpuStepping accompany it on "none" nodes.
func (r *NodeReconciler) Apply(ctx context.Context, report Report, cpuTemplate, cpuIdentity, cpuStepping string) error {
	node, err := r.client.GetNode(ctx, r.nodeName)
	if err != nil {
		return fmt.Errorf("get node %s: %w", r.nodeName, err)
	}
	r.recordCordon(node.Spec.Unschedulable)
	if patch := labelPatch(node, report.Ready, cpuTemplate, cpuIdentity, cpuStepping); patch != nil {
		if err := r.client.PatchNode(ctx, r.nodeName, patch); err != nil {
			return fmt.Errorf("patch node %s labels: %w", r.nodeName, err)
		}
	}
	if patch, ok := conditionPatch(node, report, time.Now()); ok {
		if err := r.client.PatchNodeStatus(ctx, r.nodeName, patch); err != nil {
			return fmt.Errorf("patch node %s status: %w", r.nodeName, err)
		}
	}
	return nil
}

// ObserveCordon reads the Node solely for spec.unschedulable. It runs on a
// short cadence independent of the full readiness pass, so a cordon fences
// admission in seconds instead of waiting for the next (minutes-long) pass.
// A failed read keeps the last observation; the caller does not treat an
// error as "uncordoned".
func (r *NodeReconciler) ObserveCordon(ctx context.Context) {
	node, err := r.client.GetNode(ctx, r.nodeName)
	if err != nil {
		klog.V(1).ErrorS(err, "node cordon observation failed; keeping the last state", "node", r.nodeName)
		return
	}
	r.recordCordon(node.Spec.Unschedulable)
}

// Cordon watch tuning. The watch is event-driven; the resync re-read
// bounds how long a missed event can survive an API-server restart, and
// the backoff prevents a hot reconnect loop against a failing API server.
const (
	cordonWatchMinBackoff = time.Second
	cordonWatchMaxBackoff = 30 * time.Second
	cordonWatchResync     = 10 * time.Minute
)

// WatchCordon observes spec.unschedulable until the context is canceled.
// A client that supports watch gets the event-driven path: one Node watch
// scoped by metadata.name delivers a cordon or uncordon within seconds,
// and the initial GetNode covers the window before the first watch event
// (cold start). Clients without watch support (tests, minimal RBAC) keep
// the short-interval GetNode loop, so the observation degrades to the old
// behaviour instead of disappearing.
func (r *NodeReconciler) WatchCordon(ctx context.Context, pollInterval time.Duration) {
	watcher, ok := r.client.(NodeWatcher)
	if !ok {
		r.pollCordon(ctx, pollInterval)
		return
	}
	r.ObserveCordon(ctx)
	backoff := cordonWatchMinBackoff
	for ctx.Err() == nil {
		err := r.watchCordonOnce(ctx, watcher)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			klog.V(1).ErrorS(err, "node cordon watch failed; retrying", "node", r.nodeName, "backoff", backoff)
			if backoff < cordonWatchMaxBackoff {
				backoff *= 2
				if backoff > cordonWatchMaxBackoff {
					backoff = cordonWatchMaxBackoff
				}
			}
		} else {
			backoff = cordonWatchMinBackoff
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
	}
}

// pollCordon is the fallback observer for clients without watch support:
// one GetNode immediately and then every interval.
func (r *NodeReconciler) pollCordon(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = DefaultCordonWatchInterval
	}
	r.ObserveCordon(ctx)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.ObserveCordon(ctx)
		}
	}
}

// watchCordonOnce runs one watch session: the initial GetNode establishes
// the observation, every Node event updates it, and a periodic re-read
// recovers events missed across API-server restarts. A closed channel, an
// Error event, or a canceled context ends the session; the caller backs
// off and reconnects.
func (r *NodeReconciler) watchCordonOnce(ctx context.Context, watcher NodeWatcher) error {
	events, err := watcher.WatchNode(ctx, r.nodeName)
	if err != nil {
		return err
	}
	defer events.Stop()
	r.ObserveCordon(ctx)
	resync := time.NewTicker(cordonWatchResync)
	defer resync.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-resync.C:
			r.ObserveCordon(ctx)
		case event, ok := <-events.ResultChan():
			if !ok {
				return nil
			}
			switch event.Type {
			case watch.Added, watch.Modified:
				node, ok := event.Object.(*corev1.Node)
				if !ok || node.Name != r.nodeName {
					continue
				}
				r.recordCordon(node.Spec.Unschedulable)
			case watch.Deleted:
				klog.V(1).InfoS("node deleted; keeping the last cordon observation", "node", r.nodeName)
			case watch.Error:
				return fmt.Errorf("node watch error event: %v", event.Object)
			}
		}
	}
}

// recordCordon stores the cordon observed by the pass. A failed read keeps
// the previous observation: the agent cannot tell "uncordoned" from "cannot
// read", and the Fastlet fence must not flap on a transient API error.
func (r *NodeReconciler) recordCordon(unschedulable bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.unschedulable = unschedulable
	r.observed = true
}

// Cordoned reports whether the last observed Node carried spec.unschedulable
// (kubectl cordon), and whether any pass has observed the Node yet. The
// second value is false while the reconciler has not read the Node, so
// consumers can tell "not cordoned" from "unknown".
func (r *NodeReconciler) Cordoned() (bool, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.unschedulable, r.observed
}

// labelPatch returns the metadata patch moving the labels to the desired
// state, or nil when they already match. Removal uses a null value (the
// strategic merge delete form).
func labelPatch(node *corev1.Node, ready bool, cpuTemplate, cpuIdentity, cpuStepping string) []byte {
	desired := map[string]string{
		LabelKVM:             "",
		LabelFirecrackerNode: "",
		LabelCPUTemplate:     "",
		LabelCPUIdentity:     "",
		LabelCPUStepping:     "",
	}
	if ready {
		desired[LabelKVM] = "true"
		desired[LabelFirecrackerNode] = "true"
		if cpuTemplate != "" {
			desired[LabelCPUTemplate] = cpuTemplate
		}
		if cpuTemplate == "none" && cpuIdentity != "" {
			desired[LabelCPUIdentity] = cpuIdentity
			if cpuStepping != "" {
				desired[LabelCPUStepping] = cpuStepping
			}
		}
	}
	labels := map[string]interface{}{}
	changed := false
	for key, value := range desired {
		current, exists := node.Labels[key]
		if value == "" {
			// Removal: only when the label is present.
			if exists {
				labels[key] = nil
				changed = true
			}
			continue
		}
		if !exists || current != value {
			labels[key] = value
			changed = true
		}
	}
	if !changed {
		return nil
	}
	payload, err := json.Marshal(map[string]interface{}{"metadata": map[string]interface{}{"labels": labels}})
	if err != nil {
		return nil
	}
	return payload
}

// conditionPatch returns the status patch for the FirecrackerReady
// condition, or nil when the node already reflects the report. The
// transition time only advances when the status flips; the heartbeat and
// message refresh whenever the summary drifts.
func conditionPatch(node *corev1.Node, report Report, now time.Time) ([]byte, bool) {
	desiredStatus := corev1.ConditionFalse
	reason := "HostNotReady"
	if report.Ready {
		desiredStatus = corev1.ConditionTrue
		reason = "HostReady"
	}
	var existing *corev1.NodeCondition
	for i := range node.Status.Conditions {
		if node.Status.Conditions[i].Type == ConditionFirecrackerReady {
			existing = &node.Status.Conditions[i]
			break
		}
	}
	if existing != nil &&
		existing.Status == desiredStatus &&
		existing.Reason == reason &&
		existing.Message == report.Summary {
		return nil, false
	}
	transition := metav1.NewTime(now)
	if existing != nil && existing.Status == desiredStatus && !existing.LastTransitionTime.IsZero() {
		transition = existing.LastTransitionTime
	}
	condition := map[string]interface{}{
		"type":               ConditionFirecrackerReady,
		"status":             string(desiredStatus),
		"reason":             reason,
		"message":            report.Summary,
		"lastHeartbeatTime":  metav1.NewTime(now).Format(time.RFC3339),
		"lastTransitionTime": transition.Format(time.RFC3339),
	}
	payload, err := json.Marshal(map[string]interface{}{
		"status": map[string]interface{}{"conditions": []interface{}{condition}},
	})
	if err != nil {
		return nil, false
	}
	return payload, true
}
