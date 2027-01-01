package action

// vault_transfer.go implements the Fastlet side of the driver-invoked egress
// state transfers (runtimecontract.StateMover): the subject's vault file
// moves across pause/resume as VAULT_EXPORT / VAULT_IMPORT (OSEP-0022 "Vault
// Lifecycle") and the recorded network policy file as POLICY_EXPORT /
// POLICY_IMPORT, both on the Pool-declared vault-capable Action Handler over
// the existing Pod-loopback Sandbox Actions channel — one handler serves both
// surfaces, so there is no second env knob. The envelope carries the bundle
// file PATH (snapshot.path) — the Handler copies/reads the file itself
// through its commit protocol, so no state bytes ever cross this process.
// The envelope fence is the Sandbox's currently registered fence, so a stale
// invocation is rejected by the Handler.
//
// The default handler name matches the OSEP-0022 fast-sandbox profile
// convention ("egress"); pools without that handler never transfer state
// files, and a successful export without a bundle file simply means the
// subject held no state of that kind.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strconv"

	"k8s.io/klog/v2"

	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// AttachmentIDForIdentity computes the deterministic opaque attachment fence
// shared between SandboxManager binding registration and recovery-time
// StateMover transfers.
func AttachmentIDForIdentity(identity fastletapi.SandboxIdentity) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d\x00%d\x00%d\x00%s",
		identity.FastletPodUID, identity.AssignmentAttempt, identity.InstanceGeneration,
		identity.RouteGeneration, identity.RuntimeInstanceID)))
	return "sha256:" + hex.EncodeToString(sum[:])
}

func attachmentFromTransferIdentity(id runtimecontract.StateTransferIdentity) Attachment {
	identity := id.Identity
	network := id.Network
	return Attachment{
		ID:                 AttachmentIDForIdentity(identity),
		FastletPodUID:      identity.FastletPodUID,
		InstanceGeneration: identity.InstanceGeneration,
		AssignmentAttempt:  identity.AssignmentAttempt,
		RuntimeInstanceID:  identity.RuntimeInstanceID,
		RouteGeneration:    identity.RouteGeneration,
		SandboxUID:         identity.SandboxUID,
		SandboxName:        identity.Name,
		Namespace:          identity.Namespace,
		Restored:           id.Restored,
		IP:                 network.IP,
		Gateway:            network.Gateway,
		NetNSPath:          network.NamespacePath,
		PrivateCIDR:        network.PrivateCIDR,
		HostVeth:           network.HostVeth,
	}
}

// vaultTransferEnvVar optionally overrides the name of the Pool-declared
// Action Handler that serves the egress vault and policy surfaces.
const vaultTransferEnvVar = "FAST_SANDBOX_VAULT_HANDLER"

// defaultVaultHandler is the conventional name of the egress Action Handler.
const defaultVaultHandler = "egress"

// SetVaultHandler configures the Pool-declared Action Handler name that
// serves the egress vault and policy surfaces. An empty name disables the
// transfers.
func (m *Manager) SetVaultHandler(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.vaultHandler = name
}

// VaultHandler returns the configured vault handler name.
func (m *Manager) VaultHandler() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.vaultHandler
}

// VaultHandlerFromEnv resolves the vault handler name from the environment,
// defaulting to the egress convention.
func VaultHandlerFromEnv() string {
	if name := os.Getenv(vaultTransferEnvVar); name != "" {
		return name
	}
	return defaultVaultHandler
}

var _ runtimecontract.StateMover = (*Manager)(nil)
var _ runtimecontract.CheckpointStateMover = (*Manager)(nil)

// PlanCheckpointExport freezes both capabilities before either export. A
// restart may change the current Handler's advertised kinds during rollback.
func (m *Manager) PlanCheckpointExport(ctx context.Context, source fastletapi.SandboxIdentity) (runtimecontract.CheckpointExport, error) {
	m.mu.RLock()
	name := m.vaultHandler
	handler, declared := m.byName[name]
	state := m.states[source.SandboxUID]
	m.mu.RUnlock()
	if name == "" || !declared {
		return runtimecontract.CheckpointExport{}, nil
	}
	// Wait for any SET_BINDING in flight. After a live binding removal
	// egress can still hold a Vault, so ask it even with no desired input.
	if state == nil {
		return runtimecontract.CheckpointExport{}, errors.New("checkpoint export requires registered Action state")
	}
	if !state.lockOperations(ctx) {
		return runtimecontract.CheckpointExport{}, ctx.Err()
	}
	defer state.unlockOperations()
	status, err := m.caller.Status(ctx, handler.TargetHTTPPort)
	if err != nil {
		return runtimecontract.CheckpointExport{}, fmt.Errorf("checkpoint export capability probe: %w", err)
	}
	state.mu.RLock()
	defer state.mu.RUnlock()
	if state.terminating || state.desiredGeneration <= 0 || state.attachment.ID != AttachmentIDForIdentity(source) {
		return runtimecontract.CheckpointExport{}, errors.New("checkpoint export requires a current source attachment")
	}
	binding := state.bindings[name]
	if binding != nil || state.desiresLocked(name) {
		if binding == nil || binding.appliedGeneration != state.desiredGeneration ||
			binding.attachmentID != state.attachment.ID || binding.handlerInstanceID != status.InstanceID {
			return runtimecontract.CheckpointExport{}, errors.New("checkpoint export requires Handler binding replay")
		}
	} else if acked, removed := state.removed[name]; removed && acked != status.InstanceID {
		// The restarted Handler refuses to export files of a subject it does
		// not know, so it has to see the removal again first.
		return runtimecontract.CheckpointExport{}, errors.New("checkpoint export requires Handler removal replay")
	}
	return runtimecontract.CheckpointExport{
		Handler: name, HandlerInstanceID: status.InstanceID,
		Vault: status.VaultTransfer, Policy: status.PolicyTransfer, Epoch: status.CheckpointExportEpoch,
	}, nil
}

func (m *Manager) AbortCheckpointExport(ctx context.Context, source runtimecontract.StateTransferIdentity, export runtimecontract.CheckpointExport) error {
	if export.Epoch == 0 {
		return fmt.Errorf("cannot abort legacy checkpoint export: %w", runtimecontract.ErrRuntimeCapabilityUnavailable)
	}
	var result error
	if export.Vault {
		result = m.checkpointTransfer(ctx, source, export, actionapi.OperationVaultAbortExport, "")
	}
	if export.Policy {
		result = errors.Join(result, m.checkpointTransfer(ctx, source, export, actionapi.OperationPolicyAbortExport, ""))
	}
	return result
}

// Use the durable source identity even when the current Action registration
// is missing (startup) or belongs to a successor. No state bytes are sent.
func (m *Manager) checkpointTransfer(ctx context.Context, source runtimecontract.StateTransferIdentity, export runtimecontract.CheckpointExport, op actionapi.Operation, path string) error {
	m.mu.RLock()
	handler, declared := m.byName[export.Handler]
	m.mu.RUnlock()
	if !declared || export.Handler == "" {
		return fmt.Errorf("%s: checkpoint Handler unavailable", op)
	}
	status, err := m.caller.Status(ctx, handler.TargetHTTPPort)
	if err != nil {
		return fmt.Errorf("%s capability probe: %w", op, err)
	}
	abort := op == actionapi.OperationVaultAbortExport || op == actionapi.OperationPolicyAbortExport
	if !stateTransferCapable(status, op) || (export.Epoch > 0 && status.CheckpointExportEpoch == 0) || (!abort && status.InstanceID != export.HandlerInstanceID) {
		return fmt.Errorf("%s: checkpoint Handler changed or capability unavailable", op)
	}
	att := attachmentFromTransferIdentity(source)
	id := stableInvocationID(op, export.Handler, export.HandlerInstanceID, 0, att, export.UID, strconv.FormatUint(export.Epoch, 10))
	req := buildRequest(op, id, 0, att)
	req.Snapshot = &actionapi.SnapshotTransfer{Path: path}
	if export.Epoch > 0 {
		req.Snapshot.Checkpoint = &actionapi.CheckpointExport{UID: export.UID, Epoch: export.Epoch, HandlerInstanceID: export.HandlerInstanceID}
	}
	if status.ScopedStateTransfer {
		req.Snapshot.Scope = actionapi.SnapshotScopeCheckpoint
	}
	if err := m.caller.Invoke(ctx, handler.TargetHTTPPort, req); err != nil {
		return fmt.Errorf("%s for Sandbox %s: %w", op, att.SandboxUID, err)
	}
	return nil
}

// ExportState copies the subject's state file of kind into the driver-provided
// bundle target (the StateMover entry point the driver invokes per kind).
func (m *Manager) ExportState(ctx context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error {
	if source, ok := runtimecontract.StateTransferIdentityFromContext(ctx); ok && source.Checkpoint != nil {
		export := *source.Checkpoint
		if source.Identity.SandboxUID != sandboxUID {
			return errors.New("checkpoint export subject mismatch")
		}
		switch kind {
		case runtimecontract.StateKindVault:
			if !export.Vault {
				return nil
			}
			return m.checkpointTransfer(ctx, source, export, actionapi.OperationVaultExport, bundlePath)
		case runtimecontract.StateKindPolicy:
			if !export.Policy {
				return nil
			}
			return m.checkpointTransfer(ctx, source, export, actionapi.OperationPolicyExport, bundlePath)
		default:
			return fmt.Errorf("export state: unknown state kind %q", kind)
		}
	}
	switch kind {
	case runtimecontract.StateKindVault:
		return m.ExportVault(ctx, sandboxUID, bundlePath)
	case runtimecontract.StateKindPolicy:
		return m.ExportPolicy(ctx, sandboxUID, bundlePath)
	default:
		return fmt.Errorf("export state: unknown state kind %q", kind)
	}
}

// ImportState lands the bundle source file as the subject's state of kind,
// re-stamped by the Handler with the restored runtime fence.
func (m *Manager) ImportState(ctx context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error {
	switch kind {
	case runtimecontract.StateKindVault:
		return m.ImportVault(ctx, sandboxUID, bundlePath)
	case runtimecontract.StateKindPolicy:
		return m.ImportPolicy(ctx, sandboxUID, bundlePath)
	default:
		return fmt.Errorf("import state: unknown state kind %q", kind)
	}
}

// ExportVault copies the subject's vault file into the driver-provided
// bundle target. The Handler seals the subject on success; any non-2xx
// answer (unknown subject, stale fence, copy failure) is a transfer failure
// that fails the checkpoint.
func (m *Manager) ExportVault(ctx context.Context, sandboxUID, bundlePath string) error {
	return m.invokeStateTransfer(ctx, actionapi.OperationVaultExport, sandboxUID, bundlePath)
}

// ImportVault lands the bundle source file as the subject's vault,
// re-stamped by the Handler with the restored runtime fence. A failure is
// returned to the driver, which logs it and proceeds — the restored
// subject's vault then degrades (fail-closed, observable).
func (m *Manager) ImportVault(ctx context.Context, sandboxUID, bundlePath string) error {
	return m.invokeStateTransfer(ctx, actionapi.OperationVaultImport, sandboxUID, bundlePath)
}

// ExportPolicy copies the subject's recorded network policy file into the
// driver-provided bundle target. The same failure semantics as ExportVault:
// a non-2xx answer fails the snapshot so the egress-local file survives for
// the retry.
func (m *Manager) ExportPolicy(ctx context.Context, sandboxUID, bundlePath string) error {
	return m.invokeStateTransfer(ctx, actionapi.OperationPolicyExport, sandboxUID, bundlePath)
}

// ImportPolicy lands the bundle source file as the subject's recorded
// network policy, re-stamped by the Handler with the restored runtime fence.
// A failure is returned to the driver, which logs it and proceeds — the
// restored subject then keeps the binding-input policy of the SET_BINDING
// replay (the bootstrap fallback, observable).
func (m *Manager) ImportPolicy(ctx context.Context, sandboxUID, bundlePath string) error {
	return m.invokeStateTransfer(ctx, actionapi.OperationPolicyImport, sandboxUID, bundlePath)
}

// ExportTemplateState copies the subject's state file of kind into the
// bundle target WITHOUT sealing the subject (the template-carry semantics:
// the source keeps full relay CRUD — a template's completion path never
// imports, so a sealed export would lock it out). A Handler without the
// TemplateStateExport capability is a LOUD failure, never a silent skip:
// a snapshot must be a complete capture, and a state-less template must
// not pass as the source's state. Any Handler-side failure fails the
// snapshot for the same reason.
func (m *Manager) ExportTemplateState(ctx context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error {
	switch kind {
	case runtimecontract.StateKindVault:
		return m.invokeTemplateTransfer(ctx, actionapi.OperationVaultExport, sandboxUID, bundlePath, true)
	case runtimecontract.StateKindPolicy:
		return m.invokeTemplateTransfer(ctx, actionapi.OperationPolicyExport, sandboxUID, bundlePath, true)
	default:
		return fmt.Errorf("export template state: unknown state kind %q", kind)
	}
}

// ImportTemplateState lands a template-borne state record as the FRESH
// subject's seed (land-for-next-registration): a clone booted from a
// template whose bundle carries state starts with the template's state,
// re-stamped to the clone's registration at first SET_BINDING. Against a
// Handler without the capability the transfer fails and the CALLER decides
// the landing posture (the driver degrades the clone to the CRD seed — the
// bundle can only carry state when the exporting egress was capable).
func (m *Manager) ImportTemplateState(ctx context.Context, sandboxUID string, kind runtimecontract.StateKind, bundlePath string) error {
	switch kind {
	case runtimecontract.StateKindVault:
		return m.invokeTemplateTransfer(ctx, actionapi.OperationVaultImport, sandboxUID, bundlePath, false)
	case runtimecontract.StateKindPolicy:
		return m.invokeTemplateTransfer(ctx, actionapi.OperationPolicyImport, sandboxUID, bundlePath, false)
	default:
		return fmt.Errorf("import template state: unknown state kind %q", kind)
	}
}

// invokeTemplateTransfer sends one template-carry transfer invocation. The
// shape mirrors invokeStateTransfer: each state kind is gated on
// stateTransferCapable first (failing closed on OperationVaultImport and
// skipping unsupported exports / policy imports), and capable handlers must
// additionally advertise TemplateStateExport so template exports carry
// Seal=false and template imports use land-for-next-registration semantics.
//
// OperationVaultImport fails closed when the vault handler is undeclared or
// lacks VaultTransfer / TemplateStateExport capability (OSEP-0040).
func (m *Manager) invokeTemplateTransfer(ctx context.Context, operation actionapi.Operation, sandboxUID, bundlePath string, unsealedExport bool) error {
	m.mu.RLock()
	name := m.vaultHandler
	handler, declared := m.byName[name]
	m.mu.RUnlock()
	if name == "" || !declared {
		if operation == actionapi.OperationVaultImport {
			return fmt.Errorf("%s template state transfer for Sandbox %s: vault Action Handler %q is not configured or declared on this Pool",
				operation, sandboxUID, name)
		}
		return nil
	}
	invocation, err := m.stateInvocation(ctx, operation, name, sandboxUID, bundlePath)
	if err != nil {
		return err
	}
	status, err := m.caller.Status(ctx, handler.TargetHTTPPort)
	if err != nil {
		return fmt.Errorf("%s template state transfer capability probe for Sandbox %s: %w", operation, sandboxUID, err)
	}
	if !stateTransferCapable(status, operation) {
		if operation == actionapi.OperationVaultImport {
			return fmt.Errorf("%s template state transfer for Sandbox %s: Action Handler %s does not support vault transfer (vaultTransfer=false)",
				operation, sandboxUID, name)
		}
		klog.Infof("template state transfer skipped: Action Handler %s carries no %s state (%s transfer not declared); proceeding without it",
			name, stateKindOfOperation(operation), operation)
		return nil
	}
	if !status.TemplateStateExport {
		// Fail LOUD: the handler holds this state kind, so a snapshot must be a
		// complete capture rather than publishing a state-less template as if
		// it were the source's state (opensandbox#2312).
		return fmt.Errorf("%s template state transfer for Sandbox %s: Action Handler %s does not support seal-free template carry (templateStateExport=false); the template snapshot is refused rather than published without its state — upgrade the egress per opensandbox#2312",
			operation, sandboxUID, name)
	}
	if unsealedExport {
		falseValue := false
		invocation.Snapshot.Seal = &falseValue
	}
	if status.ScopedStateTransfer {
		invocation.Snapshot.Scope = actionapi.SnapshotScopeTemplate
	}
	if err := m.caller.Invoke(ctx, handler.TargetHTTPPort, invocation); err != nil {
		return fmt.Errorf("%s template state transfer for Sandbox %s: %w", operation, sandboxUID, err)
	}
	return nil
}

// stateTransferCapable reports whether a Handler status declares the
// capability of one state kind's operation pair. Each kind probes its own
// flag: a Handler may serve the policy surface without vault persistence
// (and vice versa).
func stateTransferCapable(status actionapi.HandlerStatus, operation actionapi.Operation) bool {
	switch operation {
	case actionapi.OperationVaultExport, actionapi.OperationVaultImport, actionapi.OperationVaultAbortExport:
		return status.VaultTransfer
	case actionapi.OperationPolicyExport, actionapi.OperationPolicyImport, actionapi.OperationPolicyAbortExport:
		return status.PolicyTransfer
	default:
		return false
	}
}

// stateKindOfOperation names the state kind an operation pair belongs to
// (log lines use it; unknown operations degrade to the operation string).
func stateKindOfOperation(operation actionapi.Operation) string {
	switch operation {
	case actionapi.OperationVaultExport, actionapi.OperationVaultImport, actionapi.OperationVaultAbortExport:
		return string(runtimecontract.StateKindVault)
	case actionapi.OperationPolicyExport, actionapi.OperationPolicyImport, actionapi.OperationPolicyAbortExport:
		return string(runtimecontract.StateKindPolicy)
	default:
		return string(operation)
	}
}

// invokeStateTransfer sends one state-transfer invocation on the actions
// channel. Exports and policy imports remain silent no-ops without a capable
// handler, while OperationVaultImport fails closed when the artifact carries
// vault.json so credentials are never silently dropped (OSEP-0040).
func (m *Manager) invokeStateTransfer(ctx context.Context, operation actionapi.Operation, sandboxUID, bundlePath string) error {
	m.mu.RLock()
	name := m.vaultHandler
	handler, declared := m.byName[name]
	m.mu.RUnlock()
	if name == "" || !declared {
		if operation == actionapi.OperationVaultImport {
			return fmt.Errorf("%s state transfer for Sandbox %s: vault Action Handler %q is not configured or declared on this Pool",
				operation, sandboxUID, name)
		}
		// The Pool cannot hold egress state at all: nothing to transfer.
		return nil
	}
	invocation, err := m.stateInvocation(ctx, operation, name, sandboxUID, bundlePath)
	if err != nil {
		return err
	}
	// Capability probe before the invocation, per kind: a Handler without
	// the kind's transfer skips exports and policy imports, but fails closed
	// on OperationVaultImport when a checkpoint carries vault.json.
	status, err := m.caller.Status(ctx, handler.TargetHTTPPort)
	if err != nil {
		return fmt.Errorf("%s state transfer capability probe for Sandbox %s: %w", operation, sandboxUID, err)
	}
	if !stateTransferCapable(status, operation) {
		if operation == actionapi.OperationVaultImport {
			return fmt.Errorf("%s state transfer for Sandbox %s: Action Handler %s does not support vault transfer (vaultTransfer=false)",
				operation, sandboxUID, name)
		}
		klog.Infof("state transfer skipped: Action Handler %s carries no %s state (%s transfer not declared); proceeding without it",
			name, stateKindOfOperation(operation), operation)
		return nil
	}
	if status.ScopedStateTransfer {
		invocation.Snapshot.Scope = actionapi.SnapshotScopeCheckpoint
	}
	if err := m.caller.Invoke(ctx, handler.TargetHTTPPort, invocation); err != nil {
		return fmt.Errorf("%s state transfer for Sandbox %s: %w", operation, sandboxUID, err)
	}
	return nil
}

// stateInvocation builds the transfer envelope from the Sandbox's currently
// registered fence, falling back to durable StateTransferIdentity on ctx when
// Fastlet startup Recover() runs before RegisterDesired populates m.states.
func (m *Manager) stateInvocation(ctx context.Context, operation actionapi.Operation, handlerName, sandboxUID, bundlePath string) (actionapi.Request, error) {
	m.mu.RLock()
	state := m.states[sandboxUID]
	m.mu.RUnlock()
	var (
		attachment Attachment
		generation int64
	)
	if state != nil {
		if !state.lockOperations(ctx) {
			return actionapi.Request{}, ctx.Err()
		}
		state.mu.RLock()
		attachment = state.attachment
		generation = state.desiredGeneration
		state.mu.RUnlock()
		state.unlockOperations()
	} else if transferID, ok := runtimecontract.StateTransferIdentityFromContext(ctx); ok &&
		transferID.Identity.SandboxUID == sandboxUID &&
		transferID.Identity.RuntimeInstanceID != "" {
		attachment = attachmentFromTransferIdentity(transferID)
	} else {
		return actionapi.Request{}, fmt.Errorf("%s state transfer: Sandbox %s has no registered Action state", operation, sandboxUID)
	}
	instance, err := m.handlerInstance(handlerName)
	if err != nil {
		instance = ""
	}
	request := buildRequest(operation, stableInvocationID(operation, handlerName, instance, generation, attachment, "", bundlePath), generation, attachment)
	request.Snapshot = &actionapi.SnapshotTransfer{Path: bundlePath}
	return request, nil
}
