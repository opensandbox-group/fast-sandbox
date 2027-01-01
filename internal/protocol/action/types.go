// Package action defines the versioned Pod-local Action Handler protocol.
package action

const APIVersion = "sandbox.fast.io/actions/v1"

// HeaderSandboxUID is the trusted sandbox identity header the Fastlet
// injects on relayed handler requests. The relayed method/path/body are
// caller-controlled, so Handlers must scope per-subject state by this
// platform-endorsed value (fence-validated by the Fastlet) instead of any
// caller-controlled path segment.
const HeaderSandboxUID = "X-Sandbox-Uid"

type Operation string

const (
	OperationSetBinding    Operation = "SET_BINDING"
	OperationLifecycleHook Operation = "LIFECYCLE_HOOK"
	OperationRemoveBinding Operation = "REMOVE_BINDING"
	// Vault snapshot transfer across pause/resume (OSEP-0022 "Vault
	// Lifecycle"): export copies the subject's vault file into the snapshot
	// bundle strictly before the runtime teardown; import lands the
	// re-stamped bundle file before data-plane-ready at restore — the only
	// authorized incarnation transfer. Driver-invoked via the Fastlet.
	OperationVaultExport Operation = "VAULT_EXPORT"
	OperationVaultImport Operation = "VAULT_IMPORT"
	// Policy snapshot transfer across pause/resume: export copies the
	// subject's recorded network policy file into the snapshot bundle
	// strictly before the runtime teardown (for checkpoint AND template
	// snapshots — the policy is desired state, not a secret, so a template
	// clone inherits it); import lands the re-stamped bundle file before
	// data-plane-ready at restore, and the imported record stays
	// authoritative over later binding replays. The envelope shape is the
	// vault transfer's (SnapshotTransfer{Path}, registered fence), served by
	// the same egress Handler.
	OperationPolicyExport      Operation = "POLICY_EXPORT"
	OperationPolicyImport      Operation = "POLICY_IMPORT"
	OperationVaultAbortExport  Operation = "VAULT_ABORT_EXPORT"
	OperationPolicyAbortExport Operation = "POLICY_ABORT_EXPORT"
)

type LifecycleHook string

const (
	LifecycleHookRuntimeReady   LifecycleHook = "sandbox.runtime-ready"
	LifecycleHookDataPlaneReady LifecycleHook = "sandbox.data-plane-ready"
)

type SandboxIdentity struct {
	UID       string `json:"uid"`
	Name      string `json:"name"`
	Namespace string `json:"namespace,omitempty"`
}

type Revision struct {
	SpecGeneration    int64  `json:"specGeneration"`
	RuntimeInstanceID string `json:"runtimeInstanceId,omitempty"`
	AttachmentID      string `json:"attachmentId,omitempty"`
	RouteGeneration   int64  `json:"routeGeneration,omitempty"`
}

type NetworkAttachment struct {
	IP          string `json:"ip,omitempty"`
	Gateway     string `json:"gateway,omitempty"`
	PrivateCIDR string `json:"privateCidr,omitempty"`
	HostVeth    string `json:"hostVeth,omitempty"`
}

type Attachment struct {
	Network NetworkAttachment `json:"network"`
}

// BindingPayload uses pointer presence deliberately. A non-nil Input sets the
// exact opaque value (including "" or the literal "null"); nil removes a
// Binding from a still-live Sandbox.
type BindingPayload struct {
	Input *string `json:"input"`
}

type LifecycleHookPayload struct {
	Name     LifecycleHook `json:"name"`
	Sequence int64         `json:"sequence"`
}

// SnapshotTransfer scopes (OSEP-0040): distinguish pause checkpoints
// (bound to sandbox.uid) from reusable templates (pool-keyring scoped).
const (
	SnapshotScopeCheckpoint = "checkpoint"
	SnapshotScopeTemplate   = "template"
)

type CheckpointExport struct {
	UID               string `json:"uid"`
	Epoch             uint64 `json:"epoch"`
	HandlerInstanceID string `json:"handlerInstanceId"`
}

// SnapshotTransfer names the driver-provided staging file for one subject's
// state snapshot: the export target inside the snapshot bundle, or the
// bundle source at restore. One file per invocation; the path is Pod-local
// and validated by the Handler (absolute, no parent traversal). The bytes
// never cross the envelope: the Handler copies/reads the file itself.
type SnapshotTransfer struct {
	Path       string            `json:"path,omitempty"`
	Checkpoint *CheckpointExport `json:"checkpoint,omitempty"`
	// Seal governs the subject latch on export (absent = sealed, the
	// checkpoint semantics): a sealed subject answers its relay surface
	// with 409 until an import re-owns the record — the pause window must
	// stay consistent. Template carries export with seal=false: the
	// template's completion path never imports, so sealing would lock the
	// still-running source out of its state CRUD; the record is copied
	// verbatim and the source keeps mutating. Handlers without the
	// template-carry capability ignore the field and always seal — callers
	// gate seal=false on the HandlerStatus.TemplateStateExport flag.
	Seal *bool `json:"seal,omitempty"`
	// Scope explicitly declares the transfer security domain ("checkpoint"
	// or "template") when the Handler advertises ScopedStateTransfer=true.
	Scope string `json:"scope,omitempty"`
}

type Request struct {
	APIVersion   string                `json:"apiVersion"`
	Operation    Operation             `json:"operation"`
	InvocationID string                `json:"invocationId"`
	Sandbox      SandboxIdentity       `json:"sandbox"`
	Revision     Revision              `json:"revision"`
	Attachment   Attachment            `json:"attachment"`
	Binding      *BindingPayload       `json:"binding,omitempty"`
	Hook         *LifecycleHookPayload `json:"hook,omitempty"`
	Snapshot     *SnapshotTransfer     `json:"snapshot,omitempty"`
}

type HandlerStatus struct {
	APIVersion string `json:"apiVersion"`
	Ready      bool   `json:"ready"`
	InstanceID string `json:"instanceId"`
	Message    string `json:"message,omitempty"`
	// VaultTransfer reports that the Handler can carry a subject's vault
	// file across pause/resume (VAULT_EXPORT / VAULT_IMPORT): it serves the
	// vault operations and persists vault files. Absent (older Handler
	// builds) decodes as false: vault transfer is skipped and the
	// checkpoint proceeds without a vault — the pre-transfer semantics.
	VaultTransfer bool `json:"vaultTransfer,omitempty"`
	// PolicyTransfer reports that the Handler can carry a subject's
	// recorded network policy file across pause/resume (POLICY_EXPORT /
	// POLICY_IMPORT): it serves the policy operations and persists policy
	// files. Absent (older Handler builds) decodes as false: policy
	// transfer is skipped and the snapshot records the CRD binding input
	// only — the pre-transfer semantics, where SET_BINDING is the only
	// policy channel.
	PolicyTransfer bool `json:"policyTransfer,omitempty"`
	// Echo a positive epoch with the Handler instance on checkpoint exports and aborts.
	CheckpointExportEpoch uint64 `json:"checkpointExportEpoch,omitempty"`
	// TemplateStateExport reports that the Handler supports the TEMPLATE
	// state-carry semantics on top of the transfer operations: seal-free
	// exports (SnapshotTransfer.Seal=false — the source keeps its relay
	// CRUD; a template's completion path never imports) and imports that
	// land a template-borne record for the NEXT registration of a fresh
	// subject (a clone boots with the template's state). Absent decodes as
	// false: template state transfers for a state kind supported by the
	// Handler fail closed rather than sealing the source or publishing an
	// incomplete template without its state.
	TemplateStateExport bool `json:"templateStateExport,omitempty"`
	// ScopedStateTransfer reports that the Handler understands
	// SnapshotTransfer.Scope ("checkpoint" | "template") on state transfer
	// envelopes (OSEP-0040). Absent decodes as false: Fastlet omits Scope to
	// stay wire-compatible with older Handlers.
	ScopedStateTransfer bool `json:"scopedStateTransfer,omitempty"`
	// VaultSealed reports that the Handler seals persisted and exported vault
	// artifacts at rest under an active keyring (OSEP-0040).
	VaultSealed bool `json:"vaultSealed,omitempty"`
	// VaultActiveKid is the non-sensitive active KEK identifier for new seals.
	VaultActiveKid string `json:"vaultActiveKid,omitempty"`
	// VaultKeyIDs lists loaded non-sensitive decrypt KEK identifiers.
	VaultKeyIDs []string `json:"vaultKeyIds,omitempty"`
	// VaultKeyringReloadError surfaces a live keyring Secret hot-reload error
	// while the last-known-good keyring stays active.
	VaultKeyringReloadError string `json:"vaultKeyringReloadError,omitempty"`
}
