package placement

import (
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/artifacts"
	fastletcache "fast-sandbox/internal/fastlet/cache"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

type FastletID string

func NewFastletID(namespace, name string) FastletID {
	// Keep the historical default-namespace ID stable for in-process callers;
	// every other namespace is explicitly qualified so watched Pods cannot
	// overwrite each other in the cluster-wide Registry.
	if namespace == "" || namespace == "default" {
		return FastletID(name)
	}
	return FastletID(namespace + "/" + name)
}

const DefaultObservationStaleAfter = 45 * time.Second

type ResourceDemand struct {
	CPU    resource.Quantity
	Memory resource.Quantity
}

type resourceRevision struct {
	Epoch    string
	Revision uint64
}

var (
	ErrFastletNotFound  = errors.New("Fastlet is not present in the Pod watch store")
	ErrStalePodIdentity = errors.New("Fastlet Pod UID does not match the watched Pod")
	ErrStaleHeartbeat   = errors.New("Fastlet heartbeat sequence is stale")
	ErrProfileMismatch  = errors.New("Fastlet heartbeat profile does not match the watched Pod")
)

// FastletInfo is a local, eventually-consistent scheduling view. Capacity and
// cache fields are hints learned from Heartbeat; Fastlet admission remains the
// only authority that can consume a slot.
type FastletInfo struct {
	ID        FastletID
	Namespace string
	PodName   string
	PodUID    string
	PodIP     string
	NodeName  string
	PoolName  string
	PoolUID   string

	RuntimeName         apiv1alpha2.RuntimeName
	RuntimeProfileHash  string
	ResourceProfileHash string
	InfraRevision       string
	FastletRevision     string
	InfraReady          bool
	PreparedArtifacts   []string
	WarmImages          []fastletapi.WarmImageState
	// Capabilities are the heartbeat-advertised feature capabilities
	// (fastletapi.CapabilityXxx). Dispatch sites gate on them so a request
	// whose semantics an old Fastlet would silently ignore never reaches
	// that Fastlet; an absent list means baseline-only behavior.
	Capabilities           []string
	PodReady               bool
	RuntimeReady           bool
	NodeRuntimeUnavailable bool
	DrainRequested         bool
	Draining               bool
	AwaitingSurgeAdmission bool

	Admission fastletapi.AdmissionStatus
	// ResourceCapacity is the Controller-resolved Sandbox commitment capacity
	// projected on the watched Pod. ResourceReceivedAt is local receive time
	// for the versioned Fastlet resource-admission snapshot.
	ResourceCapacity   ResourceDemand
	ResourceCommitted  ResourceDemand
	InFlightResources  ResourceDemand
	InFlightSlots      int
	ResourceReceivedAt time.Time
	resourceFence      resourceRevision

	Images          []string
	CacheEpoch      string
	CacheRevision   uint64
	CacheComplete   bool
	SandboxStatuses map[string]fastletapi.SandboxStatus

	HeartbeatSequence uint64
	LastHeartbeat     time.Time
	PodObservedAt     time.Time
	RejectedUntil     time.Time
}

// HeartbeatTarget identifies a Fastlet Pod and its last accepted cache cursor.
type HeartbeatTarget struct {
	ID      FastletID
	PodUID  string
	PodName string
	PodIP   string
	Cache   fastletapi.CacheCursor
}

func (i *FastletInfo) HeartbeatTarget() HeartbeatTarget {
	return HeartbeatTarget{
		ID:      i.ID,
		PodUID:  i.PodUID,
		PodName: i.PodName,
		PodIP:   i.PodIP,
		Cache:   fastletapi.CacheCursor{Epoch: i.CacheEpoch, Revision: i.CacheRevision},
	}
}

func (i FastletInfo) Used() int {
	return i.Admission.Used
}

func (i FastletInfo) Capacity() int {
	return i.Admission.Capacity
}

func (i FastletInfo) SchedulingUsed() int {
	return i.Admission.Used + i.InFlightSlots
}

// SupportsCapability reports whether the Fastlet explicitly advertised the
// capability in a heartbeat. Absence is authoritative baseline behavior:
// the caller must fail closed, never assume an old Fastlet understands the
// feature.
func (i FastletInfo) SupportsCapability(capability string) bool {
	for _, item := range i.Capabilities {
		if item == capability {
			return true
		}
	}
	return false
}

// FastletRegistry is the scheduling view consumed by the Pool controller.
type FastletRegistry interface {
	GetAllFastlets() []FastletInfo
	GetFastletByID(id FastletID) (FastletInfo, bool)
}

type AffinityMode string

const (
	AffinityNone      AffinityMode = ""
	AffinityPreferred AffinityMode = "Preferred"
	AffinityRequired  AffinityMode = "Required"
)

type FastletAffinity struct {
	Mode        AffinityMode
	FastletName string
	PodUID      string
}

type AffinityRejectionReason string

const (
	AffinityFastletGone         AffinityRejectionReason = "AffinityFastletGone"
	AffinityFastletNotReady     AffinityRejectionReason = "AffinityFastletNotReady"
	AffinityFastletIncompatible AffinityRejectionReason = "AffinityFastletIncompatible"
	AffinityFastletFull         AffinityRejectionReason = "AffinityFastletFull"
)

type AffinityRejectionError struct {
	Reason      AffinityRejectionReason
	FastletName string
	PodUID      string
	Message     string
}

func (e *AffinityRejectionError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("required affinity Fastlet %s rejected (%s)", e.FastletName, e.Reason)
}

type CandidateRequest struct {
	RequiredCapability  string
	Namespace           string
	PoolName            string
	PoolUID             string
	RuntimeName         apiv1alpha2.RuntimeName
	RuntimeProfileHash  string
	ResourceProfileHash string
	InfraRevision       string
	FastletRevision     string
	ResourceMode        apiv1alpha2.SandboxResourceMode
	Demand              ResourceDemand
	Image               string
	StableKey           string
	Now                 time.Time
	// ExcludedFastlets is request-local; selection never reserves capacity.
	ExcludedFastlets map[FastletID]struct{}
	Affinity         FastletAffinity
	// AllowDraining permits AffinityRequired selection on a draining Fastlet
	// while capacity remains (promised LocalOnly creates/resumes for in-flight
	// Publishing artifacts). Unpinned and AffinityPreferred traffic never sets this.
	AllowDraining bool
}

type LocalFeedback struct {
	PodUID               string
	BaseResourceEpoch    string
	BaseResourceRevision uint64
	Code                 fastletapi.FastletErrorCode
	Reason               fastletapi.AdmissionReason
	Admission            *fastletapi.AdmissionStatus
	Sandbox              *fastletapi.SandboxStatus
	ObservedAt           time.Time
	RetryAfter           time.Duration
}

type fastletSlot struct {
	mu   sync.RWMutex
	info FastletInfo
}

type rankedFastlet struct {
	slot        *fastletSlot
	id          FastletID
	affinityHit bool
	imageHit    bool
	loadBucket  int
	serverOrder uint64
	stableOrder uint64
}

const (
	// defaultNodeRuntimeFeedbackTTL fences every Fastlet for the same runtime
	// on a rolling node after one Fastlet reports AdmissionReasonNodeRuntimeUnavailable.
	// 30s bridges the default 20s (+/-20%, up to 24s) periodic heartbeat interval
	// without an unfenced gap, while fresh healthy heartbeats clear the fence early
	// once recovery settles past nodeRuntimeClearGrace.
	defaultNodeRuntimeFeedbackTTL = 30 * time.Second
	nodeRuntimeClearGrace         = 2 * time.Second
)

type nodeRuntimeKey struct {
	nodeName    string
	runtimeName apiv1alpha2.RuntimeName
}

type nodeRuntimeFence struct {
	blockedAt    time.Time
	blockedUntil time.Time
}

type InMemoryRegistry struct {
	mu                 sync.RWMutex
	fastlets           map[FastletID]*fastletSlot
	fastletsByNode     map[string]map[*fastletSlot]struct{}
	nodeRuntimeBlocked map[nodeRuntimeKey]nodeRuntimeFence
	nodeRuntimeFenceCh chan struct{}
	staleAfter         atomic.Int64
	clock              func() time.Time
	serverSeed         string
}

func NewInMemoryRegistry() *InMemoryRegistry {
	registry := &InMemoryRegistry{
		fastlets:           make(map[FastletID]*fastletSlot),
		fastletsByNode:     make(map[string]map[*fastletSlot]struct{}),
		nodeRuntimeBlocked: make(map[nodeRuntimeKey]nodeRuntimeFence),
		nodeRuntimeFenceCh: make(chan struct{}, 1),
		clock:              time.Now,
	}
	registry.staleAfter.Store(int64(DefaultObservationStaleAfter))
	return registry
}

// NodeRuntimeFenceNotify returns a signal channel pulsed whenever a node-level
// runtime fence is recorded or a heartbeat reports NodeRuntimeUnavailable=true.
func (r *InMemoryRegistry) NodeRuntimeFenceNotify() <-chan struct{} {
	return r.nodeRuntimeFenceCh
}

func (r *InMemoryRegistry) signalNodeRuntimeFence() {
	if r.nodeRuntimeFenceCh == nil {
		return
	}
	select {
	case r.nodeRuntimeFenceCh <- struct{}{}:
	default:
	}
}

func (r *InMemoryRegistry) SetStaleAfter(duration time.Duration) { r.staleAfter.Store(int64(duration)) }

// SetServerSeed gives one FastPath replica a stable, soft node preference.
// It changes ranking within a coarse load bucket and never creates ownership.
func (r *InMemoryRegistry) SetServerSeed(seed string) { r.serverSeed = seed }

// ReserveLocal records one request that this FastPath has selected but whose
// Fastlet response has not arrived yet. It prevents concurrent local creates
// from all consuming the same eventually-consistent free capacity.
func (r *InMemoryRegistry) ReserveLocal(id FastletID, podUID string, demand ResourceDemand) bool {
	if podUID == "" {
		return false
	}
	r.mu.RLock()
	slot := r.fastlets[id]
	r.mu.RUnlock()
	if slot == nil {
		return false
	}
	slot.mu.Lock()
	defer slot.mu.Unlock()
	if slot.info.PodUID != podUID || slot.info.SchedulingUsed() >= slot.info.Capacity() {
		return false
	}
	if demand.CPU.Sign() > 0 && demand.Memory.Sign() > 0 {
		cpu := slot.info.ResourceCommitted.CPU.MilliValue() + slot.info.InFlightResources.CPU.MilliValue() + demand.CPU.MilliValue()
		memory := slot.info.ResourceCommitted.Memory.Value() + slot.info.InFlightResources.Memory.Value() + demand.Memory.Value()
		if cpu > slot.info.ResourceCapacity.CPU.MilliValue() || memory > slot.info.ResourceCapacity.Memory.Value() {
			return false
		}
		slot.info.InFlightResources.CPU.Add(demand.CPU)
		slot.info.InFlightResources.Memory.Add(demand.Memory)
	}
	slot.info.InFlightSlots++
	return true
}

func (r *InMemoryRegistry) ReleaseLocal(id FastletID, podUID string, demand ResourceDemand) {
	if podUID == "" {
		return
	}
	r.mu.RLock()
	slot := r.fastlets[id]
	r.mu.RUnlock()
	if slot == nil {
		return
	}
	slot.mu.Lock()
	defer slot.mu.Unlock()
	if slot.info.PodUID != podUID || slot.info.InFlightSlots <= 0 {
		return
	}
	slot.info.InFlightSlots--
	if slot.info.InFlightSlots == 0 {
		slot.info.InFlightResources = ResourceDemand{}
		return
	}
	if demand.CPU.Sign() > 0 && demand.Memory.Sign() > 0 {
		slot.info.InFlightResources.CPU.Sub(demand.CPU)
		slot.info.InFlightResources.Memory.Sub(demand.Memory)
		if slot.info.InFlightResources.CPU.Sign() < 0 {
			slot.info.InFlightResources.CPU = resource.Quantity{}
		}
		if slot.info.InFlightResources.Memory.Sign() < 0 {
			slot.info.InFlightResources.Memory = resource.Quantity{}
		}
	}
}

// UpsertPod is fed only by the Kubernetes Pod informer. Replacing a Pod UID
// clears all heartbeat state so a reused endpoint can never inherit readiness,
// capacity, or cache facts from the previous Pod instance.
func (r *InMemoryRegistry) UpsertPod(info FastletInfo) {
	if info.ID == "" {
		return
	}
	r.mu.Lock()
	slot := r.fastlets[info.ID]
	if slot == nil {
		slot = &fastletSlot{}
		r.fastlets[info.ID] = slot
	}
	slot.mu.Lock()
	defer slot.mu.Unlock()
	if oldNode := slot.info.NodeName; oldNode != info.NodeName {
		r.removeNodeSlotLocked(oldNode, slot)
		if info.NodeName != "" {
			nodeSlots := r.fastletsByNode[info.NodeName]
			if nodeSlots == nil {
				nodeSlots = make(map[*fastletSlot]struct{})
				r.fastletsByNode[info.NodeName] = nodeSlots
			}
			nodeSlots[slot] = struct{}{}
		}
	}
	// Keep the slot locked until its Pod state matches the published node membership.
	r.mu.Unlock()

	if slot.info.PodUID != "" && slot.info.PodUID == info.PodUID {
		preserveHeartbeat(&info, slot.info)
	}
	if info.SandboxStatuses == nil {
		info.SandboxStatuses = make(map[string]fastletapi.SandboxStatus)
	}
	slot.info = cloneInfo(info)
}

func preserveHeartbeat(target *FastletInfo, previous FastletInfo) {
	target.RuntimeReady = previous.RuntimeReady
	target.NodeRuntimeUnavailable = previous.NodeRuntimeUnavailable
	target.InfraReady = previous.InfraReady
	target.Draining = target.DrainRequested || previous.Draining
	target.Admission = previous.Admission
	target.ResourceReceivedAt = previous.ResourceReceivedAt
	target.ResourceCommitted = cloneDemand(previous.ResourceCommitted)
	target.InFlightResources = cloneDemand(previous.InFlightResources)
	target.InFlightSlots = previous.InFlightSlots
	target.resourceFence = previous.resourceFence
	target.Images = append([]string(nil), previous.Images...)
	target.PreparedArtifacts = append([]string(nil), previous.PreparedArtifacts...)
	target.WarmImages = cloneWarmImageStates(previous.WarmImages)
	target.Capabilities = append([]string(nil), previous.Capabilities...)
	target.CacheEpoch = previous.CacheEpoch
	target.CacheRevision = previous.CacheRevision
	target.CacheComplete = previous.CacheComplete
	target.SandboxStatuses = cloneStatuses(previous.SandboxStatuses)
	target.HeartbeatSequence = previous.HeartbeatSequence
	target.LastHeartbeat = previous.LastHeartbeat
	target.RejectedUntil = previous.RejectedUntil
}

func (r *InMemoryRegistry) ApplyHeartbeat(id FastletID, expectedPodUID string, heartbeat *fastletapi.HeartbeatResponse, observedAt time.Time) error {
	if heartbeat == nil {
		return errors.New("heartbeat is nil")
	}
	r.mu.RLock()
	slot := r.fastlets[id]
	r.mu.RUnlock()
	if slot == nil {
		return ErrFastletNotFound
	}
	slot.mu.Lock()
	if slot.info.PodUID == "" || slot.info.PodUID != expectedPodUID || heartbeat.FastletPodUID != expectedPodUID {
		slot.mu.Unlock()
		return ErrStalePodIdentity
	}
	if heartbeat.Cache.Epoch == slot.info.CacheEpoch && heartbeat.Sequence <= slot.info.HeartbeatSequence {
		slot.mu.Unlock()
		return ErrStaleHeartbeat
	}
	if (slot.info.RuntimeProfileHash != "" && heartbeat.RuntimeProfileHash != slot.info.RuntimeProfileHash) ||
		(slot.info.ResourceProfileHash != "" && heartbeat.ResourceProfileHash != slot.info.ResourceProfileHash) ||
		(slot.info.InfraRevision != "" && heartbeat.InfraRevision != slot.info.InfraRevision) {
		slot.info.RuntimeReady = false
		slot.info.LastHeartbeat = observedAt
		slot.mu.Unlock()
		return ErrProfileMismatch
	}

	slot.info.RuntimeReady = heartbeat.RuntimeReady
	slot.info.NodeRuntimeUnavailable = heartbeat.NodeRuntimeUnavailable
	slot.info.InfraReady = heartbeat.InfraReady
	slot.info.Draining = slot.info.DrainRequested || heartbeat.Draining
	slot.info.PreparedArtifacts = append([]string(nil), heartbeat.PreparedArtifacts...)
	slot.info.WarmImages = cloneWarmImageStates(heartbeat.WarmImages)
	slot.info.Capabilities = append([]string(nil), heartbeat.Capabilities...)
	applyHeartbeatAdmission(&slot.info, heartbeat.Admission, observedAt)
	applyAdmissionResources(&slot.info)
	if slot.info.RuntimeProfileHash == "" {
		slot.info.RuntimeProfileHash = heartbeat.RuntimeProfileHash
	}
	if slot.info.ResourceProfileHash == "" {
		slot.info.ResourceProfileHash = heartbeat.ResourceProfileHash
	}
	if slot.info.InfraRevision == "" {
		slot.info.InfraRevision = heartbeat.InfraRevision
	}
	slot.info.SandboxStatuses = make(map[string]fastletapi.SandboxStatus, len(heartbeat.SandboxStatuses))
	for _, status := range heartbeat.SandboxStatuses {
		slot.info.SandboxStatuses[status.SandboxID] = status
	}
	if heartbeat.Cache.Full {
		slot.info.CacheComplete = heartbeat.Cache.Complete
		if heartbeat.Cache.Complete {
			slot.info.Images = fastletcache.NormalizeInventory(heartbeat.Cache.Images)
		} else {
			slot.info.Images = nil
		}
	} else if heartbeat.Cache.Epoch != slot.info.CacheEpoch || heartbeat.Cache.Revision != slot.info.CacheRevision {
		// A revision gap without a full snapshot must never be used as an
		// authoritative cache hit.
		slot.info.CacheComplete = false
		slot.info.Images = nil
	}
	slot.info.CacheEpoch = heartbeat.Cache.Epoch
	slot.info.CacheRevision = heartbeat.Cache.Revision
	slot.info.HeartbeatSequence = heartbeat.Sequence
	slot.info.LastHeartbeat = observedAt
	if resourceRejectionCleared(slot.info) {
		slot.info.RejectedUntil = time.Time{}
	}
	nodeName := slot.info.NodeName
	runtimeName := slot.info.RuntimeName
	slot.mu.Unlock()

	if nodeName != "" {
		if heartbeat.NodeRuntimeUnavailable {
			r.signalNodeRuntimeFence()
		} else {
			r.maybeClearNodeRuntimeFence(nodeRuntimeKey{nodeName: nodeName, runtimeName: runtimeName}, observedAt)
		}
	}
	return nil
}

func applyHeartbeatAdmission(info *FastletInfo, incoming fastletapi.AdmissionStatus, observedAt time.Time) {
	resourceStatus := incoming.Resources
	if resourceStatus == nil {
		if info.Admission.Resources == nil {
			info.Admission = cloneAdmission(incoming)
		}
		return
	}
	current := info.Admission.Resources
	accept := current == nil || resourceStatus.Epoch != current.Epoch || resourceStatus.Revision >= current.Revision
	if resourceStatus.Epoch == info.resourceFence.Epoch && resourceStatus.Revision <= info.resourceFence.Revision {
		accept = current != nil && resourceStatus.Epoch == current.Epoch && resourceStatus.Revision == current.Revision &&
			current.State == resourceStatus.State && current.Reason == resourceStatus.Reason
	}
	if accept {
		info.Admission = cloneAdmission(incoming)
	}
	if accepted := info.Admission.Resources; accepted != nil && accepted.Epoch == resourceStatus.Epoch && accepted.Revision == resourceStatus.Revision {
		info.ResourceReceivedAt = observedAt
	}
}

func (r *InMemoryRegistry) RecordFeedback(id FastletID, feedback LocalFeedback) {
	r.mu.RLock()
	slot := r.fastlets[id]
	r.mu.RUnlock()
	if slot == nil {
		return
	}
	if feedback.ObservedAt.IsZero() {
		feedback.ObservedAt = r.clock()
	}
	if feedback.RetryAfter <= 0 {
		feedback.RetryAfter = 5 * time.Second
	}
	slot.mu.Lock()
	if feedback.PodUID != "" && slot.info.PodUID != feedback.PodUID {
		slot.mu.Unlock()
		return
	}
	nodeName := slot.info.NodeName
	runtimeName := slot.info.RuntimeName
	admissionAccepted := feedback.Admission == nil || feedback.Admission.Resources == nil
	if feedback.Admission != nil && feedback.Admission.Resources != nil {
		admissionAccepted = applyFeedbackAdmission(&slot.info, *feedback.Admission, feedback)
		if admissionAccepted {
			applyAdmissionResources(&slot.info)
		}
	}
	if admissionAccepted && feedback.Sandbox != nil && feedback.Sandbox.SandboxID != "" {
		if slot.info.SandboxStatuses == nil {
			slot.info.SandboxStatuses = make(map[string]fastletapi.SandboxStatus)
		}
		status := cloneSandboxStatus(*feedback.Sandbox)
		current, exists := slot.info.SandboxStatuses[status.SandboxID]
		if !exists || sandboxObservationAtOrAfter(status, current) {
			slot.info.SandboxStatuses[status.SandboxID] = status
		}
	}
	isNodeRuntimeRejection := feedback.Code == fastletapi.ErrorRuntimeUnavailable &&
		feedback.Reason == fastletapi.AdmissionReasonNodeRuntimeUnavailable
	if admissionAccepted {
		applyFeedbackRejectionLocked(&slot.info, feedback, isNodeRuntimeRejection)
	}
	slot.mu.Unlock()

	if nodeName != "" && isNodeRuntimeRejection {
		ttl := max(defaultNodeRuntimeFeedbackTTL, feedback.RetryAfter)
		r.recordNodeRuntimeFence(nodeRuntimeKey{nodeName: nodeName, runtimeName: runtimeName}, feedback.ObservedAt, feedback.ObservedAt.Add(ttl))
	}
}

func applyFeedbackRejectionLocked(info *FastletInfo, feedback LocalFeedback, isNodeRuntimeRejection bool) {
	switch feedback.Code {
	case fastletapi.ErrorCapacityRejected, fastletapi.ErrorDraining, fastletapi.ErrorRuntimeUnavailable, fastletapi.ErrorNetworkUnavailable, fastletapi.ErrorInfraUnavailable:
		// Node-level runtime unavailability is tracked in nodeRuntimeBlocked
		// so unpinned traffic avoids the whole node while AffinityRequired
		// (LocalOnly) traffic is not blocked by per-Fastlet RejectedUntil.
		if !isNodeRuntimeRejection || info.NodeName == "" {
			info.RejectedUntil = feedback.ObservedAt.Add(feedback.RetryAfter)
		}
	default:
		if resourceRejectionCleared(*info) {
			info.RejectedUntil = time.Time{}
		}
	}
}

func (r *InMemoryRegistry) recordNodeRuntimeFence(key nodeRuntimeKey, observedAt, blockedUntil time.Time) {
	r.mu.Lock()
	if r.nodeRuntimeBlocked == nil {
		r.nodeRuntimeBlocked = make(map[nodeRuntimeKey]nodeRuntimeFence)
	}
	current := r.nodeRuntimeBlocked[key]
	if observedAt.After(current.blockedAt) {
		current.blockedAt = observedAt
	}
	if blockedUntil.After(current.blockedUntil) {
		current.blockedUntil = blockedUntil
	}
	r.nodeRuntimeBlocked[key] = current
	r.mu.Unlock()
	r.signalNodeRuntimeFence()
}

func (r *InMemoryRegistry) maybeClearNodeRuntimeFence(key nodeRuntimeKey, observedAt time.Time) {
	r.mu.RLock()
	fence, exists := r.nodeRuntimeBlocked[key]
	hasExpired := false
	for _, candidateFence := range r.nodeRuntimeBlocked {
		if !observedAt.Before(candidateFence.blockedUntil) {
			hasExpired = true
			break
		}
	}
	r.mu.RUnlock()
	if (!exists || observedAt.Before(fence.blockedAt.Add(nodeRuntimeClearGrace))) && !hasExpired {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	for candidateKey, candidateFence := range r.nodeRuntimeBlocked {
		if !observedAt.Before(candidateFence.blockedUntil) {
			delete(r.nodeRuntimeBlocked, candidateKey)
		}
	}
	fence, exists = r.nodeRuntimeBlocked[key]
	if !exists {
		return
	}
	// Require a brief settle grace so an in-flight pre-drain heartbeat from a
	// sibling Fastlet cannot prematurely clear a freshly recorded node fence.
	if observedAt.Before(fence.blockedAt.Add(nodeRuntimeClearGrace)) {
		return
	}
	staleAfter := time.Duration(r.staleAfter.Load())
	for slot := range r.fastletsByNode[key.nodeName] {
		slot.mu.RLock()
		stillUnavailable := slot.info.NodeName == key.nodeName &&
			slot.info.RuntimeName == key.runtimeName &&
			HasFreshNodeRuntimeUnavailable(slot.info, observedAt, staleAfter)
		slot.mu.RUnlock()
		if stillUnavailable {
			return
		}
	}
	delete(r.nodeRuntimeBlocked, key)
}

func applyFeedbackAdmission(info *FastletInfo, incoming fastletapi.AdmissionStatus, feedback LocalFeedback) bool {
	resourceStatus := incoming.Resources
	if resourceStatus == nil {
		return false
	}
	current := info.Admission.Resources
	if current != nil {
		if resourceStatus.Epoch == current.Epoch {
			if resourceStatus.Revision < current.Revision {
				return false
			}
		} else if feedback.BaseResourceEpoch != current.Epoch || feedback.BaseResourceRevision != current.Revision {
			return false
		}
	}
	info.Admission = cloneAdmission(incoming)
	info.ResourceReceivedAt = feedback.ObservedAt
	if feedback.Code == fastletapi.ErrorCapacityRejected || resourceStatus.State == fastletapi.AdmissionStateBlocked || resourceStatus.State == fastletapi.AdmissionStateUnknown {
		info.resourceFence = resourceRevision{Epoch: resourceStatus.Epoch, Revision: resourceStatus.Revision}
	}
	return true
}

func sandboxObservationAtOrAfter(incoming, current fastletapi.SandboxStatus) bool {
	if incoming.InstanceGeneration != current.InstanceGeneration {
		return incoming.InstanceGeneration > current.InstanceGeneration
	}
	if incoming.AssignmentAttempt != current.AssignmentAttempt {
		return incoming.AssignmentAttempt > current.AssignmentAttempt
	}
	if incoming.AcceptedGeneration != current.AcceptedGeneration {
		return incoming.AcceptedGeneration > current.AcceptedGeneration
	}
	return incoming.AppliedGeneration >= current.AppliedGeneration
}

func resourceRejectionCleared(info FastletInfo) bool {
	status := info.Admission.Resources
	if status == nil {
		return true
	}
	if status.State != fastletapi.AdmissionStateOpen {
		return false
	}
	return info.resourceFence.Epoch == "" || status.Epoch != info.resourceFence.Epoch || status.Revision > info.resourceFence.Revision
}

func (r *InMemoryRegistry) TopK(request CandidateRequest, k int) []FastletInfo {
	selected, err := r.SelectCandidates(request, k)
	if err != nil {
		return nil
	}
	return selected
}

func (r *InMemoryRegistry) SelectCandidates(request CandidateRequest, k int) ([]FastletInfo, error) {
	if request.Now.IsZero() {
		request.Now = r.clock()
	}
	staleAfter := time.Duration(r.staleAfter.Load())
	switch request.Affinity.Mode {
	case AffinityRequired:
		return r.selectRequired(request, staleAfter)
	case AffinityNone, AffinityPreferred:
		return r.selectRanked(request, k, staleAfter), nil
	default:
		return nil, &AffinityRejectionError{
			Reason:      AffinityFastletIncompatible,
			FastletName: request.Affinity.FastletName,
			PodUID:      request.Affinity.PodUID,
			Message:     fmt.Sprintf("unsupported placement affinity mode %q", request.Affinity.Mode),
		}
	}
}

func (r *InMemoryRegistry) selectRequired(request CandidateRequest, staleAfter time.Duration) ([]FastletInfo, error) {
	reject := func(reason AffinityRejectionReason, message string) ([]FastletInfo, error) {
		RecordPlacementAffinity(AffinityRequired, string(reason))
		return nil, &AffinityRejectionError{
			Reason:      reason,
			FastletName: request.Affinity.FastletName,
			PodUID:      request.Affinity.PodUID,
			Message:     message,
		}
	}
	if request.Affinity.FastletName == "" || request.Affinity.PodUID == "" {
		return reject(AffinityFastletGone, "required affinity must specify both fastletName and podUID")
	}
	id := NewFastletID(request.Namespace, request.Affinity.FastletName)
	r.mu.RLock()
	slot := r.fastlets[id]
	r.mu.RUnlock()
	if slot == nil {
		return reject(AffinityFastletGone, fmt.Sprintf("required Fastlet %s is not present in the placement registry", request.Affinity.FastletName))
	}

	slot.mu.RLock()
	if reason, message := requiredAffinityRejection(slot.info, request, staleAfter); reason != "" {
		slot.mu.RUnlock()
		return reject(reason, message)
	}
	selected := cloneInfo(slot.info)
	slot.mu.RUnlock()

	if request.ResourceMode == apiv1alpha2.SandboxResourceModeResourceAware && selected.NodeName != "" {
		if r.hasFreshHostMemoryPressureOnNode(selected.NodeName, request.Now, staleAfter) {
			return reject(AffinityFastletFull, fmt.Sprintf("required Fastlet %s host node %s is blocked by memory pressure", selected.PodName, selected.NodeName))
		}
	}

	RecordPlacementAffinity(AffinityRequired, "hit")
	return []FastletInfo{selected}, nil
}

func requiredAffinityRejection(info FastletInfo, request CandidateRequest, staleAfter time.Duration) (AffinityRejectionReason, string) {
	if info.Namespace != request.Namespace || info.PodName != request.Affinity.FastletName || info.PodUID != request.Affinity.PodUID {
		return AffinityFastletGone, fmt.Sprintf("required Fastlet %s PodUID mismatch (want %s, got %s)", request.Affinity.FastletName, request.Affinity.PodUID, info.PodUID)
	}
	if info.PoolName != request.PoolName || (request.PoolUID != "" && info.PoolUID != request.PoolUID) {
		return AffinityFastletIncompatible, fmt.Sprintf("required Fastlet %s belongs to pool %s, not %s", info.PodName, info.PoolName, request.PoolName)
	}
	// Check readiness and heartbeat freshness before heartbeat-derived
	// capabilities so a restarted control plane stays retryable until the first
	// heartbeat arrives.
	if info.AwaitingSurgeAdmission || !info.PodReady || !info.RuntimeReady || !info.InfraReady ||
		(!request.AllowDraining && (info.Draining || info.DrainRequested)) {
		return AffinityFastletNotReady, fmt.Sprintf("required Fastlet %s is not ready or is draining", info.PodName)
	}
	if info.LastHeartbeat.IsZero() || request.Now.Sub(info.LastHeartbeat) > staleAfter {
		return AffinityFastletNotReady, fmt.Sprintf("required Fastlet %s heartbeat is missing or stale", info.PodName)
	}
	if reason, msg := requiredAffinityCompatibilityRejection(info, request); reason != "" {
		return reason, msg
	}
	return requiredAffinityCapacityRejection(info, request, staleAfter)
}

func requiredAffinityCompatibilityRejection(info FastletInfo, request CandidateRequest) (AffinityRejectionReason, string) {
	if request.RequiredCapability != "" && !info.SupportsCapability(request.RequiredCapability) {
		return AffinityFastletIncompatible, fmt.Sprintf("required Fastlet %s does not advertise capability %q", info.PodName, request.RequiredCapability)
	}
	if request.RuntimeName != "" && info.RuntimeName != request.RuntimeName {
		return AffinityFastletIncompatible, fmt.Sprintf("required Fastlet %s runtime %q does not match %q", info.PodName, info.RuntimeName, request.RuntimeName)
	}
	if request.RuntimeProfileHash != "" && info.RuntimeProfileHash != request.RuntimeProfileHash {
		return AffinityFastletIncompatible, fmt.Sprintf("required Fastlet %s runtime profile hash mismatch", info.PodName)
	}
	if request.ResourceProfileHash != "" && info.ResourceProfileHash != request.ResourceProfileHash {
		return AffinityFastletIncompatible, fmt.Sprintf("required Fastlet %s resource profile hash mismatch", info.PodName)
	}
	if request.InfraRevision != "" && info.InfraRevision != request.InfraRevision {
		return AffinityFastletIncompatible, fmt.Sprintf("required Fastlet %s infra revision mismatch", info.PodName)
	}
	if request.FastletRevision != "" && info.FastletRevision != request.FastletRevision {
		return AffinityFastletIncompatible, fmt.Sprintf("required Fastlet %s revision mismatch", info.PodName)
	}
	return "", ""
}

func requiredAffinityCapacityRejection(info FastletInfo, request CandidateRequest, staleAfter time.Duration) (AffinityRejectionReason, string) {
	if _, excluded := request.ExcludedFastlets[info.ID]; excluded {
		return AffinityFastletFull, fmt.Sprintf("required Fastlet %s is excluded after a prior rejection", info.PodName)
	}
	if request.Now.Before(info.RejectedUntil) {
		return AffinityFastletFull, fmt.Sprintf("required Fastlet %s is in rejection cooldown", info.PodName)
	}
	if info.Capacity() <= 0 || info.SchedulingUsed() >= info.Capacity() {
		return AffinityFastletFull, fmt.Sprintf("required Fastlet %s has no free sandbox slots", info.PodName)
	}
	if request.ResourceMode != apiv1alpha2.SandboxResourceModeResourceAware {
		return "", ""
	}
	status := info.Admission.Resources
	if status == nil || status.Version != "v2" || info.ResourceReceivedAt.IsZero() ||
		request.Now.Sub(info.ResourceReceivedAt) > staleAfter || status.State == fastletapi.AdmissionStateUnknown {
		return AffinityFastletNotReady, fmt.Sprintf("required Fastlet %s resource admission telemetry is unavailable or stale", info.PodName)
	}
	if status.State != fastletapi.AdmissionStateOpen {
		return AffinityFastletFull, fmt.Sprintf("required Fastlet %s resource admission is blocked (%s)", info.PodName, status.Reason)
	}
	if !ResourceSchedulability(info, request.Now, staleAfter).Fits(request.Demand) {
		return AffinityFastletFull, fmt.Sprintf("required Fastlet %s has insufficient CPU or memory capacity", info.PodName)
	}
	return "", ""
}

func (r *InMemoryRegistry) hasFreshHostMemoryPressureOnNode(nodeName string, now time.Time, staleAfter time.Duration) bool {
	r.mu.RLock()
	nodeSlots := r.fastletsByNode[nodeName]
	slots := make([]*fastletSlot, 0, len(nodeSlots))
	for slot := range nodeSlots {
		slots = append(slots, slot)
	}
	r.mu.RUnlock()
	for _, slot := range slots {
		slot.mu.RLock()
		blocked := slot.info.NodeName == nodeName && HasFreshHostMemoryPressure(slot.info, now, staleAfter)
		slot.mu.RUnlock()
		if blocked {
			return true
		}
	}
	return false
}

func (r *InMemoryRegistry) selectRanked(request CandidateRequest, k int, staleAfter time.Duration) []FastletInfo {
	r.mu.RLock()
	slots := make([]*fastletSlot, 0, len(r.fastlets))
	for _, slot := range r.fastlets {
		slots = append(slots, slot)
	}
	r.mu.RUnlock()

	heartbeats := heartbeatAgeSummary{}
	var rejected rejectionSummary
	var blockedNodes map[string]struct{}
	if request.ResourceMode == apiv1alpha2.SandboxResourceModeResourceAware {
		blockedNodes = resourceBlockedNodes(slots, request.Now, staleAfter)
	}
	runtimeBlocked := r.runtimeBlockedNodes(slots, request.Now, staleAfter)
	wantPreferred := request.Affinity.Mode == AffinityPreferred && request.Affinity.FastletName != ""
	imageKeys := prepareImageLookupKeys(request.Image, request.RuntimeName)
	ranked := make([]rankedFastlet, 0, len(slots))
	for _, slot := range slots {
		slot.mu.RLock()
		info := slot.info
		heartbeats.observe(info.LastHeartbeat, request.Now, staleAfter)
		if reason := hardFilter(&info, &request, staleAfter, blockedNodes, runtimeBlocked); reason != filterPass {
			slot.mu.RUnlock()
			rejected[reason] = true
			continue
		}
		load := dominantResourceLoad(info, request)
		serverOrder := uint64(0)
		if r.serverSeed != "" {
			serverOrder = stableOrder(r.serverSeed, info.ID)
		}
		affinityHit := wantPreferred &&
			info.PodName == request.Affinity.FastletName &&
			(request.Affinity.PodUID == "" || info.PodUID == request.Affinity.PodUID)
		ranked = append(ranked, rankedFastlet{
			slot:        slot,
			id:          info.ID,
			affinityHit: affinityHit,
			imageHit:    imageHitPrepared(info, imageKeys),
			loadBucket:  int(load * 10),
			serverOrder: serverOrder,
			stableOrder: stableOrder(request.StableKey, info.ID),
		})
		slot.mu.RUnlock()
	}
	recordHeartbeatAgeSummary(heartbeats)
	sort.Slice(ranked, func(i, j int) bool {
		left, right := ranked[i], ranked[j]
		if left.affinityHit != right.affinityHit {
			return left.affinityHit
		}
		if left.imageHit != right.imageHit {
			return left.imageHit
		}
		if left.loadBucket != right.loadBucket {
			return left.loadBucket < right.loadBucket
		}
		if left.serverOrder != right.serverOrder {
			return left.serverOrder < right.serverOrder
		}
		if left.stableOrder != right.stableOrder {
			return left.stableOrder < right.stableOrder
		}
		return left.id < right.id
	})
	eligibleCount := len(ranked)
	selectedImageHit := eligibleCount > 0 && ranked[0].imageHit
	if wantPreferred {
		if eligibleCount > 0 && ranked[0].affinityHit {
			RecordPlacementAffinity(AffinityPreferred, "hit")
		} else {
			RecordPlacementAffinity(AffinityPreferred, "miss")
		}
	}
	if k > 0 && len(ranked) > k {
		ranked = ranked[:k]
	}
	selected := make([]FastletInfo, len(ranked))
	for index := range ranked {
		// Ranking is advisory; re-read and deep-clone only the bounded result.
		// A concurrent heartbeat may make this view newer than the rank, while
		// Fastlet atomic Create remains authoritative for actual admission.
		ranked[index].slot.mu.RLock()
		selected[index] = cloneInfo(ranked[index].slot.info)
		ranked[index].slot.mu.RUnlock()
	}
	recordTopK(len(slots), eligibleCount, request.Image, selectedImageHit)
	if eligibleCount == 0 {
		rejected.recordNoCandidate()
	}
	return selected
}

func hardFilter(info *FastletInfo, request *CandidateRequest, staleAfter time.Duration, blockedNodes map[string]struct{}, runtimeBlockedNodes map[nodeRuntimeKey]struct{}) filterResult {
	if info.Namespace != request.Namespace || info.PoolName != request.PoolName || (request.PoolUID != "" && info.PoolUID != request.PoolUID) {
		return outsidePool
	}
	if _, excluded := request.ExcludedFastlets[info.ID]; excluded {
		return excludedFastlet
	}
	if info.LastHeartbeat.IsZero() {
		return missingHeartbeat
	}
	if request.Now.Sub(info.LastHeartbeat) > staleAfter {
		return staleHeartbeat
	}
	if request.RequiredCapability != "" && !info.SupportsCapability(request.RequiredCapability) {
		return missingCapability
	}
	if info.Draining {
		return drainingFastlet
	}
	if !info.RuntimeReady || info.NodeRuntimeUnavailable {
		return unavailableRuntime
	}
	if info.AwaitingSurgeAdmission || !info.PodReady || !info.InfraReady {
		return notReady
	}
	if info.NodeName != "" {
		if _, blocked := runtimeBlockedNodes[nodeRuntimeKey{nodeName: info.NodeName, runtimeName: info.RuntimeName}]; blocked {
			return unavailableRuntime
		}
	}
	if request.Now.Before(info.RejectedUntil) {
		return rejectionCooldown
	}
	if info.Capacity() <= 0 || info.SchedulingUsed() >= info.Capacity() {
		return noFreeSlots
	}
	if !matchesProfile(info, request) {
		return incompatibleProfile
	}
	if request.ResourceMode == apiv1alpha2.SandboxResourceModeResourceAware {
		if _, blocked := blockedNodes[info.NodeName]; blocked {
			return hostMemoryPressure
		}
		view, reason := resourceSchedulability(info, request.Now, staleAfter)
		if reason != filterPass {
			return reason
		}
		return view.fitResult(request.Demand)
	}
	return filterPass
}

func matchesProfile(info *FastletInfo, request *CandidateRequest) bool {
	return (request.RuntimeName == "" || info.RuntimeName == request.RuntimeName) &&
		(request.RuntimeProfileHash == "" || info.RuntimeProfileHash == request.RuntimeProfileHash) &&
		(request.ResourceProfileHash == "" || info.ResourceProfileHash == request.ResourceProfileHash) &&
		(request.InfraRevision == "" || info.InfraRevision == request.InfraRevision) &&
		(request.FastletRevision == "" || info.FastletRevision == request.FastletRevision)
}

// HasFreshNodeRuntimeUnavailable reports whether a fresh heartbeat indicates
// that node-level runtime daemons are draining or restarting on info.NodeName.
func HasFreshNodeRuntimeUnavailable(info FastletInfo, now time.Time, staleAfter time.Duration) bool {
	return info.NodeName != "" && info.NodeRuntimeUnavailable &&
		!info.LastHeartbeat.IsZero() && now.Sub(info.LastHeartbeat) <= staleAfter
}

// FencedNodeRuntimeFastlets returns ready Fastlets with a PodIP whose
// (NodeName, RuntimeName) currently has an active node-runtime fence or a fresh
// NodeRuntimeUnavailable heartbeat. fastletcontrol.Loop uses this to run fast
// recovery probes only against fenced nodes so DaemonSet wave handoffs do not
// overlap stale fences.
func (r *InMemoryRegistry) FencedNodeRuntimeFastlets(now time.Time) []FastletInfo {
	if now.IsZero() {
		now = r.clock()
	}
	staleAfter := time.Duration(r.staleAfter.Load())
	r.mu.RLock()
	slots := make([]*fastletSlot, 0, len(r.fastlets))
	for _, slot := range r.fastlets {
		slots = append(slots, slot)
	}
	r.mu.RUnlock()

	blocked := r.runtimeBlockedNodes(slots, now, staleAfter)
	if len(blocked) == 0 {
		return nil
	}
	var targets []FastletInfo
	for _, slot := range slots {
		slot.mu.RLock()
		info := slot.info
		if info.PodReady && info.PodIP != "" && info.NodeName != "" {
			if _, fenced := blocked[nodeRuntimeKey{nodeName: info.NodeName, runtimeName: info.RuntimeName}]; fenced {
				targets = append(targets, cloneInfo(info))
			}
		}
		slot.mu.RUnlock()
	}
	return targets
}

func (r *InMemoryRegistry) runtimeBlockedNodes(slots []*fastletSlot, now time.Time, staleAfter time.Duration) map[nodeRuntimeKey]struct{} {
	var blocked map[nodeRuntimeKey]struct{}
	r.mu.RLock()
	for key, fence := range r.nodeRuntimeBlocked {
		if now.Before(fence.blockedUntil) {
			if blocked == nil {
				blocked = make(map[nodeRuntimeKey]struct{})
			}
			blocked[key] = struct{}{}
		}
	}
	r.mu.RUnlock()
	for _, slot := range slots {
		slot.mu.RLock()
		if HasFreshNodeRuntimeUnavailable(slot.info, now, staleAfter) {
			if blocked == nil {
				blocked = make(map[nodeRuntimeKey]struct{})
			}
			blocked[nodeRuntimeKey{nodeName: slot.info.NodeName, runtimeName: slot.info.RuntimeName}] = struct{}{}
		}
		slot.mu.RUnlock()
	}
	return blocked
}

func resourceBlockedNodes(slots []*fastletSlot, now time.Time, staleAfter time.Duration) map[string]struct{} {
	blocked := make(map[string]struct{})
	for _, slot := range slots {
		slot.mu.RLock()
		if HasFreshHostMemoryPressure(slot.info, now, staleAfter) {
			blocked[slot.info.NodeName] = struct{}{}
		}
		slot.mu.RUnlock()
	}
	return blocked
}

// FreshHostMemoryPressureNodes returns the host-wide pressure fence reported by
// any fresh Fastlet observation, independent of Pool ownership.
func FreshHostMemoryPressureNodes(infos []FastletInfo, now time.Time, staleAfter time.Duration) map[string]struct{} {
	blocked := make(map[string]struct{})
	for _, info := range infos {
		if HasFreshHostMemoryPressure(info, now, staleAfter) {
			blocked[info.NodeName] = struct{}{}
		}
	}
	return blocked
}

// HasFreshHostMemoryPressure reports whether one observation blocks every
// Fastlet on the same host. Pool scaling uses the same predicate as placement
// so aggregate capacity never includes a sibling Fastlet that Top-K rejects.
func HasFreshHostMemoryPressure(info FastletInfo, now time.Time, staleAfter time.Duration) bool {
	status := info.Admission.Resources
	return info.NodeName != "" && status != nil && status.Version == "v2" &&
		status.State == fastletapi.AdmissionStateBlocked &&
		(status.Reason == fastletapi.AdmissionReasonHostMemoryPressure || status.Reason == fastletapi.AdmissionReasonNodeMemoryPressure) &&
		!info.ResourceReceivedAt.IsZero() && now.Sub(info.ResourceReceivedAt) <= staleAfter &&
		!info.LastHeartbeat.IsZero() && now.Sub(info.LastHeartbeat) <= staleAfter
}

type SchedulabilityView struct {
	Schedulable   bool
	FreeSlots     int32
	FreeResources ResourceDemand
}

func (v SchedulabilityView) Fits(demand ResourceDemand) bool {
	return v.Schedulable && v.fitResult(demand) == filterPass
}

func (v SchedulabilityView) fitResult(demand ResourceDemand) filterResult {
	switch {
	case demand.CPU.Sign() <= 0 || demand.Memory.Sign() <= 0:
		return invalidDemand
	case demand.CPU.Cmp(v.FreeResources.CPU) > 0:
		return insufficientCPU
	case demand.Memory.Cmp(v.FreeResources.Memory) > 0:
		return insufficientMemory
	default:
		return filterPass
	}
}

// ResourceAdmissionHealthy reports whether a Fastlet has a fresh, open
// resource admission ledger. A full Fastlet can still be healthy.
func ResourceAdmissionHealthy(info FastletInfo, now time.Time, staleAfter time.Duration) bool {
	status := info.Admission.Resources
	return !info.AwaitingSurgeAdmission && info.PodReady && info.RuntimeReady && info.InfraReady && !info.Draining && !info.DrainRequested &&
		!info.LastHeartbeat.IsZero() && now.Sub(info.LastHeartbeat) <= staleAfter && !now.Before(info.RejectedUntil) &&
		status != nil && status.Version == "v2" && !info.ResourceReceivedAt.IsZero() &&
		now.Sub(info.ResourceReceivedAt) <= staleAfter && status.State == fastletapi.AdmissionStateOpen
}

// ResourceSchedulability is the shared Fastlet capacity view used by placement,
// Pool scaling, and the operator summary. Profile and node-pressure filters are
// deliberately applied by their callers.
func ResourceSchedulability(info FastletInfo, now time.Time, staleAfter time.Duration) SchedulabilityView {
	view, _ := resourceSchedulability(&info, now, staleAfter)
	return view
}

func resourceSchedulability(info *FastletInfo, now time.Time, staleAfter time.Duration) (SchedulabilityView, filterResult) {
	if !ResourceAdmissionHealthy(*info, now, staleAfter) {
		return SchedulabilityView{}, resourceAdmissionClosed
	}
	free := ResourceDemand{CPU: info.ResourceCapacity.CPU.DeepCopy(), Memory: info.ResourceCapacity.Memory.DeepCopy()}
	free.CPU.Sub(info.ResourceCommitted.CPU)
	free.CPU.Sub(info.InFlightResources.CPU)
	free.Memory.Sub(info.ResourceCommitted.Memory)
	free.Memory.Sub(info.InFlightResources.Memory)
	freeSlots := int32(max(0, info.Capacity()-info.SchedulingUsed()))
	switch {
	case freeSlots <= 0:
		return SchedulabilityView{}, noFreeSlots
	case free.CPU.Sign() <= 0:
		return SchedulabilityView{}, insufficientCPU
	case free.Memory.Sign() <= 0:
		return SchedulabilityView{}, insufficientMemory
	}
	return SchedulabilityView{Schedulable: true, FreeSlots: freeSlots, FreeResources: free}, filterPass
}

// EffectiveFreeCapacity returns the immediately schedulable Sandbox count for
// a resource-aware Fastlet. It combines the slot ledger, static commitment,
// dynamic pressure state, and local receive-time freshness.
func EffectiveFreeCapacity(info FastletInfo, demand ResourceDemand, now time.Time, staleAfter time.Duration) int32 {
	view := ResourceSchedulability(info, now, staleAfter)
	if !view.Fits(demand) {
		return 0
	}
	cpuFree := view.FreeResources.CPU.MilliValue() / demand.CPU.MilliValue()
	memoryFree := view.FreeResources.Memory.Value() / demand.Memory.Value()
	free := min(int64(view.FreeSlots), cpuFree, memoryFree)
	if free <= 0 {
		return 0
	}
	return int32(free)
}

func dominantResourceLoad(info FastletInfo, request CandidateRequest) float64 {
	slotLoad := float64(info.SchedulingUsed()) / float64(info.Capacity())
	if request.ResourceMode != apiv1alpha2.SandboxResourceModeResourceAware {
		return slotLoad
	}
	cpuLoad := float64(info.ResourceCommitted.CPU.MilliValue()+info.InFlightResources.CPU.MilliValue()) / float64(info.ResourceCapacity.CPU.MilliValue())
	memoryLoad := float64(info.ResourceCommitted.Memory.Value()+info.InFlightResources.Memory.Value()) / float64(info.ResourceCapacity.Memory.Value())
	return max(slotLoad, cpuLoad, memoryLoad)
}

type normalizedImageKeys struct {
	firecracker string
	container   string
}

func prepareImageLookupKeys(image string, runtimeName apiv1alpha2.RuntimeName) normalizedImageKeys {
	if image == "" {
		return normalizedImageKeys{}
	}
	switch runtimeName {
	case apiv1alpha2.RuntimeFirecracker:
		return normalizedImageKeys{firecracker: artifacts.ImageIndexKey(image)}
	case "":
		return normalizedImageKeys{
			firecracker: artifacts.ImageIndexKey(image),
			container:   fastletcache.NormalizeReference(image),
		}
	default:
		return normalizedImageKeys{container: fastletcache.NormalizeReference(image)}
	}
}

func imageHitPrepared(info FastletInfo, keys normalizedImageKeys) bool {
	if !info.CacheComplete {
		return false
	}
	key := keys.container
	if info.RuntimeName == apiv1alpha2.RuntimeFirecracker {
		// Firecracker reports cache directory keys derived from the exact reference.
		key = keys.firecracker
	}
	if key == "" {
		return false
	}
	index := sort.SearchStrings(info.Images, key)
	return index < len(info.Images) && info.Images[index] == key
}

func stableOrder(key string, id FastletID) uint64 {
	hash := fnv.New64a()
	_, _ = hash.Write([]byte(key))
	_, _ = hash.Write([]byte{'|'})
	_, _ = hash.Write([]byte(id))
	return hash.Sum64()
}

func (r *InMemoryRegistry) fastletSlots() []*fastletSlot {
	r.mu.RLock()
	slots := make([]*fastletSlot, 0, len(r.fastlets))
	for _, slot := range r.fastlets {
		slots = append(slots, slot)
	}
	r.mu.RUnlock()
	return slots
}

// HeartbeatTargets snapshots the probe fields together under each slot's read lock.
func (r *InMemoryRegistry) HeartbeatTargets() []HeartbeatTarget {
	slots := r.fastletSlots()
	result := make([]HeartbeatTarget, 0, len(slots))
	for _, slot := range slots {
		slot.mu.RLock()
		result = append(result, slot.info.HeartbeatTarget())
		slot.mu.RUnlock()
	}
	return result
}

func (r *InMemoryRegistry) GetAllFastlets() []FastletInfo {
	slots := r.fastletSlots()
	result := make([]FastletInfo, 0, len(slots))
	for _, slot := range slots {
		slot.mu.RLock()
		result = append(result, cloneInfo(slot.info))
		slot.mu.RUnlock()
	}
	return result
}

func (r *InMemoryRegistry) GetFastletByID(id FastletID) (FastletInfo, bool) {
	r.mu.RLock()
	slot := r.fastlets[id]
	r.mu.RUnlock()
	if slot == nil {
		return FastletInfo{}, false
	}
	slot.mu.RLock()
	result := cloneInfo(slot.info)
	slot.mu.RUnlock()
	return result, true
}

func (r *InMemoryRegistry) RemoveIfPodUID(id FastletID, podUID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	slot := r.fastlets[id]
	if slot == nil {
		return
	}
	slot.mu.RLock()
	defer slot.mu.RUnlock()
	if slot.info.PodUID == podUID {
		delete(r.fastlets, id)
		r.removeNodeSlotLocked(slot.info.NodeName, slot)
	}
}

func (r *InMemoryRegistry) removeNodeSlotLocked(nodeName string, slot *fastletSlot) {
	nodeSlots := r.fastletsByNode[nodeName]
	delete(nodeSlots, slot)
	if len(nodeSlots) == 0 {
		delete(r.fastletsByNode, nodeName)
	}
}

func cloneInfo(info FastletInfo) FastletInfo {
	info.Admission = cloneAdmission(info.Admission)
	info.ResourceCapacity = ResourceDemand{CPU: info.ResourceCapacity.CPU.DeepCopy(), Memory: info.ResourceCapacity.Memory.DeepCopy()}
	info.ResourceCommitted = cloneDemand(info.ResourceCommitted)
	info.InFlightResources = cloneDemand(info.InFlightResources)
	info.Images = append([]string(nil), info.Images...)
	info.PreparedArtifacts = append([]string(nil), info.PreparedArtifacts...)
	info.WarmImages = cloneWarmImageStates(info.WarmImages)
	info.Capabilities = append([]string(nil), info.Capabilities...)
	info.SandboxStatuses = cloneStatuses(info.SandboxStatuses)
	return info
}

func cloneDemand(demand ResourceDemand) ResourceDemand {
	return ResourceDemand{CPU: demand.CPU.DeepCopy(), Memory: demand.Memory.DeepCopy()}
}

func applyAdmissionResources(info *FastletInfo) {
	if info == nil || info.Admission.Resources == nil {
		return
	}
	status := info.Admission.Resources
	capacity, capacityOK := parseResourceVector(status.Capacity)
	committed, committedOK := parseResourceVector(status.Committed)
	if !capacityOK || !committedOK {
		info.ResourceReceivedAt = time.Time{}
		return
	}
	// The Pod annotation is the Controller projection; the Fastlet snapshot
	// must agree before its ledger can become scheduling input.
	if info.ResourceCapacity.CPU.Sign() > 0 && (capacity.CPU.Cmp(info.ResourceCapacity.CPU) != 0 || capacity.Memory.Cmp(info.ResourceCapacity.Memory) != 0) {
		info.ResourceReceivedAt = time.Time{}
		return
	}
	info.ResourceCapacity = capacity
	info.ResourceCommitted = committed
}

func parseResourceVector(vector fastletapi.SandboxResourceVector) (ResourceDemand, bool) {
	cpu, err := resource.ParseQuantity(vector.CPU)
	if err != nil || cpu.Sign() < 0 {
		return ResourceDemand{}, false
	}
	memory, err := resource.ParseQuantity(vector.Memory)
	if err != nil || memory.Sign() < 0 {
		return ResourceDemand{}, false
	}
	return ResourceDemand{CPU: cpu, Memory: memory}, true
}

func cloneAdmission(admission fastletapi.AdmissionStatus) fastletapi.AdmissionStatus {
	if admission.Resources != nil {
		resources := *admission.Resources
		admission.Resources = &resources
	}
	return admission
}

func cloneWarmImageStates(values []fastletapi.WarmImageState) []fastletapi.WarmImageState {
	return append([]fastletapi.WarmImageState(nil), values...)
}

func cloneStatuses(statuses map[string]fastletapi.SandboxStatus) map[string]fastletapi.SandboxStatus {
	if statuses == nil {
		return make(map[string]fastletapi.SandboxStatus)
	}
	result := make(map[string]fastletapi.SandboxStatus, len(statuses))
	for key, status := range statuses {
		result[key] = cloneSandboxStatus(status)
	}
	return result
}

func cloneSandboxStatus(status fastletapi.SandboxStatus) fastletapi.SandboxStatus {
	status.InfraComponents = append([]fastletapi.InfraComponentDiagnostic(nil), status.InfraComponents...)
	status.ActionBindings = append([]fastletapi.ActionBindingStatus(nil), status.ActionBindings...)
	return status
}
