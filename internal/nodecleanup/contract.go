// Package nodecleanup provides the narrow node-local control channel used by
// Fastlet to ask NodeJanitor to clean runtime processes which are outside the
// Fastlet Pod PID namespace.
package nodecleanup

import (
	"context"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
)

const (
	DefaultSocketPath   = "/run/fast-sandbox/janitor/control.sock"
	EnsureAbsentPath    = "/v1/runtime-processes/ensure-absent"
	ReconcileVolumePath = "/v1/volumes/reconcile"
)

type EnsureAbsentRequest struct {
	Kind      runtimecatalog.ResidualProcessKind `json:"kind"`
	SandboxID string                             `json:"sandboxID"`
}

// ReconcileVolumeRequest asks NodeJanitor to execute fenced dead-lease
// verification and optional reclamation for a single shared-filesystem claim.
type ReconcileVolumeRequest struct {
	Namespace          string `json:"namespace"`
	ClaimName          string `json:"claimName"`
	ExpectedSandboxUID string `json:"expectedSandboxUID,omitempty"`
}

type RuntimeProcessCleaner interface {
	EnsureRuntimeProcessesAbsent(context.Context, runtimecatalog.ResidualProcessKind, string) error
}

type VolumeReconciler interface {
	ReconcileVolume(context.Context, ReconcileVolumeRequest) error
}
