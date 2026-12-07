package containerd

import (
	"context"
	"errors"
	"fmt"
	"time"

	tasksapi "github.com/containerd/containerd/api/services/tasks/v1"
	tasktypes "github.com/containerd/containerd/api/types/task"
	containerd "github.com/containerd/containerd/v2/client"

	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type launchRecord struct {
	PID                 uint32
	PodCgroup           string `json:",omitempty"`
	CreatedAt           int64
	Image               string
	RuntimeProfileHash  string
	ResourceProfileHash string
	InfraRevision       string
	Limits              fastletapi.SandboxRuntimeLimits
	CPURequest          string
}

// Record the launch evidence before Start can outlive its RPC response.
func (r *Driver) recordLaunch(config *fastletapi.RuntimeSandboxConfig, pid uint32, createdAt time.Time) error {
	anchor, err := r.readOwner(config.Identity.SandboxUID)
	if err != nil || anchor == nil {
		return err
	}
	if !runtimecontract.SameSandboxInstance(anchor.Identity, config.Identity) {
		return runtimecontract.ErrSandboxIdentityMismatch
	}
	launch := launchRecord{
		PID: pid, CreatedAt: createdAt.Unix(), Image: config.Desired.Image,
		RuntimeProfileHash: config.Desired.RuntimeProfileHash, ResourceProfileHash: config.Desired.ResourceProfileHash,
		InfraRevision: config.Desired.InfraRevision, Limits: config.Limits, CPURequest: config.CPURequest,
	}
	if r.podCgroup != nil {
		if populated, err := r.podCgroup.SandboxPopulated(r.hostCgroupRoot(), anchor.Identity.SandboxUID); err == nil && populated {
			launch.PodCgroup = r.podCgroup.PodPath
		}
	}
	anchor.Launch = &launch
	return r.writeOwner(*anchor)
}

func (r *Driver) hostCgroupRoot() string {
	if r.cgroupRoot != "" {
		return r.cgroupRoot
	}
	return podcgroup.HostRoot
}

func (r *Driver) missingOwnerSnapshot(ctx context.Context, anchor *ownerRecord) (*SandboxMetadata, error) {
	launch := anchor.Launch
	id := anchor.Identity.SandboxUID
	meta := &SandboxMetadata{
		Config: fastletapi.RuntimeSandboxConfig{
			Identity: anchor.Identity, ActionsAPIVersion: anchor.ActionsAPIVersion,
			Desired: fastletapi.SandboxDesiredSpec{
				Image: launch.Image, RuntimeProfileHash: launch.RuntimeProfileHash,
				ResourceProfileHash: launch.ResourceProfileHash, InfraRevision: launch.InfraRevision,
			},
			Limits: launch.Limits, CPURequest: launch.CPURequest,
		},
		ContainerID: id, CreatedAt: launch.CreatedAt,
		Phase: string(containerd.Unknown), Observation: runtimecontract.RuntimeUnknown, RecoveryRequired: true,
		RuntimeMessage: errMissingOwnerExitUnconfirmed.Error(),
	}
	if r.networkManager != nil {
		if slot, ok := r.networkManager.Lookup(id); ok {
			if !slot.OwnedBy(anchor.Identity) {
				return nil, fmt.Errorf("%w: containerd owner %s conflicts with its slot", fastletnetwork.ErrStateInconsistent, id)
			}
			meta.Allocation.Network = networkAllocation(slot)
		}
	}
	if r.confirmMissingOwnerExit(ctx, anchor) {
		meta.Phase = string(containerd.Stopped)
		meta.Observation = runtimecontract.RuntimeExited
		meta.RecoveryRequired = false
		meta.RuntimeMessage = ""
	}
	return meta, nil
}

func (r *Driver) confirmMissingOwnerExit(ctx context.Context, anchor *ownerRecord) bool {
	probe, cancel := context.WithTimeout(r.withNamespace(ctx), waitStopTimeout)
	defer cancel()
	// Tasks.Get needs the missing container. Tasks.List can omit failed shim
	// reads, so an empty result still needs positive prior kernel evidence.
	list, err := r.client.TaskService().List(probe, &tasksapi.ListTasksRequest{})
	if err != nil {
		return false
	}
	launch := anchor.Launch
	id := anchor.Identity.SandboxUID
	var stopped bool
	for _, task := range list.GetTasks() {
		if task.GetID() != id {
			continue
		}
		if task.GetStatus() != tasktypes.Status_STOPPED || launch.PID == 0 || task.GetPid() != launch.PID {
			return false
		}
		stopped = true
	}
	if launch.PodCgroup == "" {
		return stopped
	}
	if r.podCgroup == nil || r.podCgroup.PodPath != launch.PodCgroup {
		return false
	}
	populated, err := r.podCgroup.SandboxPopulated(r.hostCgroupRoot(), id)
	return err == nil && !populated
}

var errMissingOwnerExitUnconfirmed = errors.New("containerd metadata is missing and the original task exit is unconfirmed")
