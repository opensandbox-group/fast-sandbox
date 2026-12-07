package placement

import (
	"encoding/json"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
)

const (
	AnnotationDraining         = "fast-sandbox.io/draining"
	AnnotationDrainStartedAt   = "fast-sandbox.io/drain-started-at"
	AnnotationDrainID          = "fast-sandbox.io/drain-id"
	AnnotationDrainReason      = "fast-sandbox.io/drain-reason"
	AnnotationDrainAckedAt     = "fast-sandbox.io/drain-acked-at"
	AnnotationDrainAckedID     = "fast-sandbox.io/drain-acked-id"
	AnnotationPodTemplateHash  = "fast-sandbox.io/pod-template-hash"
	AnnotationPoolEarlyRemoval = "fast-sandbox.io/pool-early-removal"
	AnnotationSurgeAdmission   = "fast-sandbox.io/surge-admission"
	SurgeAdmissionPending      = "pending"
	SurgeAdmissionOpen         = "open"

	DrainReasonScaleDown      = "scale-down"
	DrainReasonPlannedUpgrade = "planned-upgrade"
)

// PoolEarlyRemoval reserves one steady position on the Pool while an idle
// outdated Fastlet Pod is retired ahead of an unschedulable replacement.
type PoolEarlyRemoval struct {
	OldPodName     string `json:"oldPodName"`
	OldPodUID      string `json:"oldPodUID"`
	DrainID        string `json:"drainID"`
	TargetRevision string `json:"targetRevision"`
	// ReadyTargetPodsBefore records the Ready count when the slot was reserved.
	ReadyTargetPodsBefore int32 `json:"readyTargetPodsBefore"`
}

func PodDrainRequested(pod *corev1.Pod) bool {
	return pod != nil && pod.Annotations[AnnotationDraining] == "true"
}

func PodAwaitingSurgeAdmission(pod *corev1.Pod) bool {
	return pod != nil && pod.Annotations[AnnotationSurgeAdmission] == SurgeAdmissionPending
}

func PoolEarlyRemovalFromAnnotation(pool *apiv1alpha2.SandboxPool) (PoolEarlyRemoval, bool, error) {
	if pool == nil {
		return PoolEarlyRemoval{}, false, nil
	}
	raw, exists := pool.Annotations[AnnotationPoolEarlyRemoval]
	if !exists {
		return PoolEarlyRemoval{}, false, nil
	}
	var reservation PoolEarlyRemoval
	if err := json.Unmarshal([]byte(raw), &reservation); err != nil {
		return PoolEarlyRemoval{}, false, fmt.Errorf("parse %s annotation: %w", AnnotationPoolEarlyRemoval, err)
	}
	if err := reservation.validate(); err != nil {
		return PoolEarlyRemoval{}, false, err
	}
	return reservation, true, nil
}

func SetPoolEarlyRemovalAnnotation(pool *apiv1alpha2.SandboxPool, reservation *PoolEarlyRemoval) error {
	if pool == nil {
		return errors.New("SandboxPool is required")
	}
	if reservation == nil {
		delete(pool.Annotations, AnnotationPoolEarlyRemoval)
		return nil
	}
	if err := reservation.validate(); err != nil {
		return err
	}
	payload, err := json.Marshal(reservation)
	if err != nil {
		return fmt.Errorf("encode %s annotation: %w", AnnotationPoolEarlyRemoval, err)
	}
	if pool.Annotations == nil {
		pool.Annotations = make(map[string]string)
	}
	pool.Annotations[AnnotationPoolEarlyRemoval] = string(payload)
	return nil
}

func (r PoolEarlyRemoval) validate() error {
	if r.OldPodUID == "" || r.DrainID == "" {
		return fmt.Errorf("invalid %s annotation: oldPodUID and drainID are required", AnnotationPoolEarlyRemoval)
	}
	return nil
}
