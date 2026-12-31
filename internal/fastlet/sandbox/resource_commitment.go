package sandbox

import apiv1alpha2 "fast-sandbox/api/v1alpha2"

type resourceCommitment struct {
	requests apiv1alpha2.SandboxComputeResources
	valid    bool
}

// The manager holds mu when changing a live ledger. Uncharged terminal records
// keep their requests because Delete can move them back into a charged phase.
type resourceCommitmentLedger struct {
	entries map[string]resourceCommitment
	total   apiv1alpha2.SandboxComputeResources
	invalid int
}

func countsResourceCommitment(phase string) bool {
	return phase != sandboxStateCreateFailed && phase != sandboxStateRuntimeFailed
}

func (l *resourceCommitmentLedger) register(uid string, phase string, entry resourceCommitment) {
	if l.entries == nil {
		l.entries = make(map[string]resourceCommitment)
	}
	l.entries[uid] = entry
	l.update(entry, false, countsResourceCommitment(phase))
}

func (l *resourceCommitmentLedger) update(entry resourceCommitment, wasCounted, counted bool) {
	if wasCounted == counted {
		return
	}
	if !entry.valid {
		if counted {
			l.invalid++
		} else {
			l.invalid--
		}
		return
	}
	if counted {
		l.total.CPU.Add(entry.requests.CPU)
		l.total.Memory.Add(entry.requests.Memory)
	} else {
		l.total.CPU.Sub(entry.requests.CPU)
		l.total.Memory.Sub(entry.requests.Memory)
	}
}

func (l *resourceCommitmentLedger) read() (apiv1alpha2.SandboxComputeResources, bool) {
	if l.invalid != 0 {
		return apiv1alpha2.SandboxComputeResources{}, false
	}
	return apiv1alpha2.SandboxComputeResources{
		CPU: l.total.CPU.DeepCopy(), Memory: l.total.Memory.DeepCopy(),
	}, true
}

func (m *SandboxManager) setCommitmentPhaseLocked(metadata *SandboxMetadata, phase string) {
	if entry, ok := m.resourceCommitments.entries[metadata.Config.Identity.SandboxUID]; ok {
		m.resourceCommitments.update(entry, countsResourceCommitment(metadata.Phase), countsResourceCommitment(phase))
	}
	metadata.Phase = phase
	if (phase == sandboxStateRuntimeFailed || phase == sandboxStateRuntimeExited) && m.reclaimHooks != nil {
		m.reclaimHooks.ForgetSandbox(metadata.Config.Identity.SandboxUID)
	}
}

// Callers fence the current record by pointer before removing it.
func (m *SandboxManager) removeSandboxLocked(uid string) {
	if entry, ok := m.resourceCommitments.entries[uid]; ok {
		m.resourceCommitments.update(entry, countsResourceCommitment(m.sandboxes[uid].Phase), false)
		delete(m.resourceCommitments.entries, uid)
	}
	delete(m.sandboxes, uid)
	delete(m.releasePausedDeletes, uid)
	if m.reclaimHooks != nil {
		m.reclaimHooks.ForgetSandbox(uid)
	}
}

func (m *SandboxManager) rebuildResourceCommitments(recovered map[string]*SandboxMetadata) resourceCommitmentLedger {
	var ledger resourceCommitmentLedger
	if m.resourceAdmission != nil {
		ledger.entries = make(map[string]resourceCommitment, len(recovered))
		for uid, metadata := range recovered {
			requests, err := m.requestsForRuntimeConfig(&metadata.Config)
			ledger.register(uid, metadata.Phase, resourceCommitment{requests: requests, valid: err == nil})
		}
	}
	return ledger
}
