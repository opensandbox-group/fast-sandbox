package orchestrator

import (
	"sync"

	"k8s.io/apimachinery/pkg/types"
)

// BeginFastPathCreate marks RPC ownership before the intent becomes visible.
// The colocated reconciler may project status but must defer runtime calls.
// This is process-local coordination; durable assignment CAS still fences
// separate processes, and a crash drops the tracker for controller recovery.
func (o *Orchestrator) BeginFastPathCreate(key types.NamespacedName) func() {
	o.activeCreatesMu.Lock()
	if o.activeCreates == nil {
		o.activeCreates = make(map[types.NamespacedName]int)
	}
	o.activeCreates[key]++
	o.activeCreatesMu.Unlock()
	return sync.OnceFunc(func() {
		o.activeCreatesMu.Lock()
		defer o.activeCreatesMu.Unlock()
		if o.activeCreates[key] <= 1 {
			delete(o.activeCreates, key)
		} else {
			o.activeCreates[key]--
		}
	})
}

func (o *Orchestrator) FastPathCreateActive(key types.NamespacedName) bool {
	o.activeCreatesMu.Lock()
	defer o.activeCreatesMu.Unlock()
	return o.activeCreates[key] > 0
}

// BeginFastPathPause marks synchronous PauseSandbox RPC ownership so the
// colocated reconciler yields status and runtime mutations until the RPC exits.
// This is process-local coordination; a crash drops the tracker so the
// controller finishes convergence seamlessly.
func (o *Orchestrator) BeginFastPathPause(key types.NamespacedName) func() {
	o.activePausesMu.Lock()
	if o.activePauses == nil {
		o.activePauses = make(map[types.NamespacedName]int)
	}
	o.activePauses[key]++
	o.activePausesMu.Unlock()
	return sync.OnceFunc(func() {
		o.activePausesMu.Lock()
		defer o.activePausesMu.Unlock()
		if o.activePauses[key] <= 1 {
			delete(o.activePauses, key)
		} else {
			o.activePauses[key]--
		}
	})
}

func (o *Orchestrator) FastPathPauseActive(key types.NamespacedName) bool {
	o.activePausesMu.Lock()
	defer o.activePausesMu.Unlock()
	return o.activePauses[key] > 0
}

// BeginFastPathResume marks synchronous ResumeSandbox RPC ownership so the
// colocated reconciler yields status, checkpoint probe, placement, and runtime
// mutations until the RPC exits. This is process-local coordination; durable
// assignment CAS still fences separate processes, and a crash drops the
// tracker so the controller finishes convergence seamlessly.
func (o *Orchestrator) BeginFastPathResume(key types.NamespacedName) func() {
	o.activeResumesMu.Lock()
	if o.activeResumes == nil {
		o.activeResumes = make(map[types.NamespacedName]int)
	}
	o.activeResumes[key]++
	o.activeResumesMu.Unlock()
	return sync.OnceFunc(func() {
		o.activeResumesMu.Lock()
		defer o.activeResumesMu.Unlock()
		if o.activeResumes[key] <= 1 {
			delete(o.activeResumes, key)
		} else {
			o.activeResumes[key]--
		}
	})
}

func (o *Orchestrator) FastPathResumeActive(key types.NamespacedName) bool {
	o.activeResumesMu.Lock()
	defer o.activeResumesMu.Unlock()
	return o.activeResumes[key] > 0
}
