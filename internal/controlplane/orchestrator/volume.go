package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"sort"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/controlplane/placement"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

type volumeReconcileFastletClient interface {
	ReconcileVolume(context.Context, string, *fastletapi.ReconcileVolumeRequest) (*fastletapi.ReconcileVolumeResponse, error)
}

type allFastletsRegistry interface {
	GetAllFastlets() []placement.FastletInfo
}

// ReconcileDeletedSandboxVolumes dispatches fenced volume orphan reclamation
// for every volume on an unassigned deleting Sandbox through an eligible
// Fastlet strictly within the same (namespace, spec.poolRef).
//
// Target selection prefers the last checkpoint's Fastlet when it belongs to
// the same (namespace, poolRef), is Ready, and advertises
// CapabilityVolumeReconcile, then falls back to other eligible Fastlets in the
// same pool (preferring non-draining instances). It never crosses pool
// boundaries.
func (o *Orchestrator) ReconcileDeletedSandboxVolumes(ctx context.Context, sandbox *apiv1alpha2.Sandbox) error {
	if sandbox == nil || len(sandbox.Spec.Volumes) == 0 {
		return nil
	}
	if o == nil || o.Registry == nil {
		return errors.New("orchestrator registry is not configured")
	}
	client, ok := o.FastletClient.(volumeReconcileFastletClient)
	if !ok || client == nil {
		return errors.New("Fastlet client does not support volume orphan reconciliation")
	}

	candidates := o.selectVolumeReconcileFastlets(sandbox)
	if len(candidates) == 0 {
		return fmt.Errorf("%w: no ready %s-capable Fastlet in pool %s/%s",
			ErrNoCandidate, fastletapi.CapabilityVolumeReconcile, sandbox.Namespace, sandbox.Spec.PoolRef)
	}

	for index := range sandbox.Spec.Volumes {
		vol := sandbox.Spec.Volumes[index]
		req := &fastletapi.ReconcileVolumeRequest{
			Namespace:          sandbox.Namespace,
			ClaimName:          vol.ClaimName,
			ExpectedSandboxUID: string(sandbox.UID),
		}
		var lastErr error
		reconciled := false
		for _, candidate := range candidates {
			resp, err := client.ReconcileVolume(ctx, candidate.PodIP, req)
			if err == nil && (resp == nil || resp.Error == nil) {
				reconciled = true
				break
			}
			if err != nil {
				lastErr = fmt.Errorf("reconcile volume %s/%s via fastlet %s: %w", sandbox.Namespace, vol.ClaimName, candidate.PodName, err)
			} else {
				lastErr = fmt.Errorf("reconcile volume %s/%s via fastlet %s: %w", sandbox.Namespace, vol.ClaimName, candidate.PodName, resp.Error)
			}
		}
		if !reconciled {
			return lastErr
		}
	}
	return nil
}

func (o *Orchestrator) selectVolumeReconcileFastlets(sandbox *apiv1alpha2.Sandbox) []placement.FastletInfo {
	eligible := func(info placement.FastletInfo) bool {
		return info.Namespace == sandbox.Namespace &&
			info.PoolName == sandbox.Spec.PoolRef &&
			info.PodIP != "" &&
			info.PodReady &&
			info.RuntimeReady &&
			!info.NodeRuntimeUnavailable &&
			info.SupportsCapability(fastletapi.CapabilityVolumeReconcile)
	}

	var ordered []placement.FastletInfo
	seen := make(map[placement.FastletID]struct{})

	if checkpoint := sandbox.Status.Runtime.Checkpoint; checkpoint != nil && checkpoint.FastletName != "" {
		preferredID := placement.NewFastletID(sandbox.Namespace, checkpoint.FastletName)
		if info, ok := o.Registry.GetFastletByID(preferredID); ok && eligible(info) {
			ordered = append(ordered, info)
			seen[info.ID] = struct{}{}
		}
	}

	lister, ok := o.Registry.(allFastletsRegistry)
	if !ok {
		return ordered
	}

	var others []placement.FastletInfo
	for _, info := range lister.GetAllFastlets() {
		if _, exists := seen[info.ID]; exists {
			continue
		}
		if !eligible(info) {
			continue
		}
		others = append(others, info)
	}
	sort.Slice(others, func(i, j int) bool {
		if others[i].Draining != others[j].Draining {
			return !others[i].Draining
		}
		return others[i].PodName < others[j].PodName
	})
	return append(ordered, others...)
}
