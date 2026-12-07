package directvm

import (
	infracontract "fast-sandbox/internal/infra/contract"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// Phase values are part of the shipped Firecracker state encoding.
type Phase string

const (
	Preparing Phase = "Preparing"
	Starting  Phase = "Starting"
	Running   Phase = "Running"
	Stopped   Phase = "Stopped"
	Failed    Phase = "runtime-failed"
)

// InstanceRecord is embedded in the engine record to preserve the flat on-disk encoding.
type InstanceRecord struct {
	Config            fastletapi.RuntimeSandboxConfig     `json:"config"`
	Allocation        fastletapi.RuntimeAllocation        `json:"allocation"`
	Phase             Phase                               `json:"phase"`
	BootSource        *ArtifactRef                        `json:"bootSource,omitempty"`
	CreatedAt         int64                               `json:"createdAt"`
	FailureMessage    string                              `json:"failureMessage,omitempty"`
	InfraServices     []infracontract.ServiceEndpoint     `json:"infraServices,omitempty"`
	InfraDiagnostics  []infracontract.ComponentDiagnostic `json:"infraDiagnostics,omitempty"`
	CaptureFence      *CaptureFence                       `json:"captureFence,omitempty"`
	ResumePending     bool                                `json:"resumePending,omitempty"`
	BootRecoveryError string                              `json:"bootRecoveryError,omitempty"`
	ResourcesReleased bool                                `json:"resourcesReleased,omitempty"`
}

func (r *InstanceRecord) Lifecycle() *InstanceRecord { return r }

type OwnedInstance interface {
	Lifecycle() *InstanceRecord
}

func (r *InstanceRecord) Sandbox() *runtimecontract.Sandbox {
	result := &runtimecontract.Sandbox{
		Config: r.Config, Allocation: r.Allocation, ContainerID: r.Config.Identity.SandboxUID,
		Phase: string(r.Phase), CreatedAt: r.CreatedAt, RuntimeMessage: r.FailureMessage,
		InfraServices: r.InfraServices, InfraDiagnostics: r.InfraDiagnostics,
		UserProcessStartSource: fastletapi.UserProcessStartRuntimeDirect,
	}
	switch r.Phase {
	case Preparing, Starting:
		result.Observation = runtimecontract.RuntimeStarting
	case Running:
		result.Observation = runtimecontract.RuntimeRunning
	case Stopped:
		result.Observation = runtimecontract.RuntimeExited
	case Failed:
		result.Observation = runtimecontract.RuntimeFailed
	}
	switch {
	case r.BootRecoveryError != "":
		result.Observation, result.RuntimeMessage = runtimecontract.RuntimeUnknown, r.BootRecoveryError
		result.RecoveryRequired, result.BootRecoveryPending = true, true
	case r.ResumePending:
		result.Observation, result.RuntimeMessage = runtimecontract.RuntimeUnknown, "VMM resume pending"
		result.RecoveryRequired = true
	}
	return result
}

func projectLiveState(out *runtimecontract.Sandbox, phase Phase, facts MachineEvidence) {
	switch {
	case facts.State == MachineExited:
		out.Phase = string(Stopped)
		out.Observation = runtimecontract.RuntimeExited
	case phase == Running && facts.State == MachineRunning:
		out.Observation = runtimecontract.RuntimeRunning
	case phase == Starting && facts.State != MachineUnreachable:
		out.Observation = runtimecontract.RuntimeStarting
	default:
		out.Observation = runtimecontract.RuntimeUnknown
		out.RecoveryRequired = true
	}
}
