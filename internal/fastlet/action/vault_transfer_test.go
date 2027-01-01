package action

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	actionapi "fast-sandbox/internal/protocol/action"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// newVaultTransferManager wires a manager declaring the egress handler with
// vault and policy transfer enabled, and registers one Sandbox's Action state.
func newVaultTransferManager(t *testing.T) (*Manager, *fakeCaller) {
	t.Helper()
	caller := &fakeCaller{instanceID: "handler-1", vaultTransfer: true, policyTransfer: true}
	manager, err := NewManager([]apiv1alpha2.ActionHandler{{Name: "egress", TargetHTTPPort: 18080}}, caller)
	require.NoError(t, err)
	manager.SetVaultHandler("egress")
	manager.probe(context.Background())
	_, _, reconcileErr := manager.Reconcile(context.Background(), attachment("a"), 1, []DesiredInput{input("egress", "v1")})
	require.NoError(t, reconcileErr)
	return manager, caller
}

// stateCalls returns the recorded state-transfer invocations, excluding the
// SET_BINDING traffic the registration itself emits.
func stateCalls(caller *fakeCaller) []recordedRequest {
	var calls []recordedRequest
	for _, request := range caller.snapshot() {
		switch request.request.Operation {
		case actionapi.OperationVaultExport, actionapi.OperationVaultImport,
			actionapi.OperationPolicyExport, actionapi.OperationPolicyImport:
			calls = append(calls, request)
		}
	}
	return calls
}

func TestExportVaultSendsEnvelopeOpWithBundlePath(t *testing.T) {
	manager, caller := newVaultTransferManager(t)

	require.NoError(t, manager.ExportVault(context.Background(), "a", "/state/snapshots/ckpt-1/vault.json"))
	requests := stateCalls(caller)
	require.Len(t, requests, 1)
	require.Equal(t, int32(18080), requests[0].port)
	require.Equal(t, actionapi.OperationVaultExport, requests[0].request.Operation)
	require.Equal(t, "/state/snapshots/ckpt-1/vault.json", requests[0].request.Snapshot.Path)
	require.Equal(t, "a", requests[0].request.Sandbox.UID)
	// The envelope fence is the registered fence: the Handler matches it
	// against the registration and rejects stale invocations itself.
	require.Equal(t, "runtime-a", requests[0].request.Revision.RuntimeInstanceID)
	require.Empty(t, requests[0].request.Binding)
}

func TestImportVaultSendsEnvelopeOpWithBundlePath(t *testing.T) {
	manager, caller := newVaultTransferManager(t)

	require.NoError(t, manager.ImportVault(context.Background(), "a", "/state/images/ckpt/vault.json"))
	requests := stateCalls(caller)
	require.Len(t, requests, 1)
	require.Equal(t, actionapi.OperationVaultImport, requests[0].request.Operation)
	require.Equal(t, "/state/images/ckpt/vault.json", requests[0].request.Snapshot.Path)
}

func TestVaultTransferSurfacesHandlerFailure(t *testing.T) {
	manager, caller := newVaultTransferManager(t)
	caller.mu.Lock()
	caller.fail = map[actionapi.Operation]int{actionapi.OperationVaultExport: 1}
	caller.mu.Unlock()

	err := manager.ExportVault(context.Background(), "a", "/tmp/vault.json")
	require.ErrorContains(t, err, "VAULT_EXPORT state transfer")
}

func TestVaultTransferSkipsWhenDisabledOrUndeclared(t *testing.T) {
	t.Run("transfer disabled", func(t *testing.T) {
		caller := &fakeCaller{instanceID: "handler-1"}
		manager, err := NewManager([]apiv1alpha2.ActionHandler{{Name: "egress", TargetHTTPPort: 18080}}, caller)
		require.NoError(t, err)
		manager.probe(context.Background())
		_, _, reconcileErr := manager.Reconcile(context.Background(), attachment("a"), 1, []DesiredInput{input("egress", "v1")})
		require.NoError(t, reconcileErr)
		require.NoError(t, manager.ExportVault(context.Background(), "a", "/tmp/vault.json"), "no vault handler configured: nothing to transfer")
		require.Empty(t, stateCalls(caller))
	})
	t.Run("handler undeclared by the Pool", func(t *testing.T) {
		caller := &fakeCaller{instanceID: "handler-1"}
		manager, err := NewManager([]apiv1alpha2.ActionHandler{{Name: "audit", TargetHTTPPort: 18081}}, caller)
		require.NoError(t, err)
		manager.probe(context.Background())
		manager.SetVaultHandler("egress")
		_, _, reconcileErr := manager.Reconcile(context.Background(), attachment("a"), 1, []DesiredInput{input("audit", "v1")})
		require.NoError(t, reconcileErr)
		require.NoError(t, manager.ExportVault(context.Background(), "a", "/tmp/vault.json"), "a pool without the vault handler can never hold vault state")
		require.Empty(t, stateCalls(caller))
	})
}

func TestVaultTransferFailsForUnregisteredSandbox(t *testing.T) {
	manager, caller := newVaultTransferManager(t)

	err := manager.ExportVault(context.Background(), "ghost", "/tmp/vault.json")
	require.ErrorContains(t, err, "no registered Action state")
	require.Empty(t, stateCalls(caller))
}

// A Handler without the vaultTransfer capability skips ExportVault (pause
// proceeds without a vault) while failing closed on ImportVault when an
// artifact carries vault.json (OSEP-0040).
func TestVaultTransferSkipsWhenHandlerNotVaultCapable(t *testing.T) {
	manager, caller := newVaultTransferManager(t)
	caller.mu.Lock()
	caller.vaultTransfer = false
	caller.mu.Unlock()

	require.NoError(t, manager.ExportVault(context.Background(), "a", "/tmp/vault.json"))
	err := manager.ImportVault(context.Background(), "a", "/tmp/vault.json")
	require.ErrorContains(t, err, "vaultTransfer=false")
	require.Empty(t, stateCalls(caller))
}

func TestVaultImportFailsClosedWhenHandlerDisabledOrUndeclared(t *testing.T) {
	t.Run("vault handler disabled", func(t *testing.T) {
		caller := &fakeCaller{instanceID: "handler-1", vaultTransfer: true, templateStateExport: true}
		manager, err := NewManager([]apiv1alpha2.ActionHandler{{Name: "egress", TargetHTTPPort: 18080}}, caller)
		require.NoError(t, err)
		manager.probe(context.Background())

		err = manager.ImportVault(context.Background(), "a", "/tmp/vault.json")
		require.ErrorContains(t, err, "not configured or declared")
		err = manager.ImportTemplateState(context.Background(), "a", runtimecontract.StateKindVault, "/tmp/vault.json")
		require.ErrorContains(t, err, "not configured or declared")
		// Policy import keeps existing skip behavior when no vault handler is configured.
		require.NoError(t, manager.ImportPolicy(context.Background(), "a", "/tmp/policy.json"))
		require.Empty(t, stateCalls(caller))
	})

	t.Run("vault handler undeclared on pool", func(t *testing.T) {
		caller := &fakeCaller{instanceID: "handler-1", vaultTransfer: true, templateStateExport: true}
		manager, err := NewManager([]apiv1alpha2.ActionHandler{{Name: "audit", TargetHTTPPort: 18081}}, caller)
		require.NoError(t, err)
		manager.SetVaultHandler("egress")
		manager.probe(context.Background())

		err = manager.ImportVault(context.Background(), "a", "/tmp/vault.json")
		require.ErrorContains(t, err, "not configured or declared")
		err = manager.ImportTemplateState(context.Background(), "a", runtimecontract.StateKindVault, "/tmp/vault.json")
		require.ErrorContains(t, err, "not configured or declared")
		require.Empty(t, stateCalls(caller))
	})

	t.Run("template vault import rejects missing vaultTransfer capability", func(t *testing.T) {
		manager, caller := newVaultTransferManager(t)
		caller.mu.Lock()
		caller.vaultTransfer = false
		caller.templateStateExport = true
		caller.mu.Unlock()

		err := manager.ImportTemplateState(context.Background(), "a", runtimecontract.StateKindVault, "/tmp/vault.json")
		require.ErrorContains(t, err, "vaultTransfer=false")
		require.Empty(t, stateCalls(caller))
	})
}

func TestStateTransferScopeGatedOnScopedStateTransfer(t *testing.T) {
	t.Run("legacy handler without scopedStateTransfer omits Scope", func(t *testing.T) {
		manager, caller := newVaultTransferManager(t)
		caller.mu.Lock()
		caller.templateStateExport = true
		caller.scopedStateTransfer = false
		caller.mu.Unlock()

		require.NoError(t, manager.ExportVault(context.Background(), "a", "/tmp/cp-exp.json"))
		require.NoError(t, manager.ImportVault(context.Background(), "a", "/tmp/cp-imp.json"))
		require.NoError(t, manager.ExportTemplateState(context.Background(), "a", runtimecontract.StateKindVault, "/tmp/tpl-exp.json"))
		require.NoError(t, manager.ImportTemplateState(context.Background(), "a", runtimecontract.StateKindVault, "/tmp/tpl-imp.json"))
		for _, call := range stateCalls(caller) {
			require.Empty(t, call.request.Snapshot.Scope)
		}
	})

	t.Run("capable handler receives checkpoint and template Scope", func(t *testing.T) {
		manager, caller := newVaultTransferManager(t)
		caller.mu.Lock()
		caller.templateStateExport = true
		caller.scopedStateTransfer = true
		caller.mu.Unlock()

		require.NoError(t, manager.ExportVault(context.Background(), "a", "/tmp/cp-exp.json"))
		require.NoError(t, manager.ImportVault(context.Background(), "a", "/tmp/cp-imp.json"))
		require.NoError(t, manager.ExportTemplateState(context.Background(), "a", runtimecontract.StateKindVault, "/tmp/tpl-exp.json"))
		require.NoError(t, manager.ImportTemplateState(context.Background(), "a", runtimecontract.StateKindVault, "/tmp/tpl-imp.json"))

		calls := stateCalls(caller)
		require.Len(t, calls, 4)
		require.Equal(t, actionapi.SnapshotScopeCheckpoint, calls[0].request.Snapshot.Scope)
		require.Equal(t, actionapi.SnapshotScopeCheckpoint, calls[1].request.Snapshot.Scope)
		require.Equal(t, actionapi.SnapshotScopeTemplate, calls[2].request.Snapshot.Scope)
		require.Equal(t, actionapi.SnapshotScopeTemplate, calls[3].request.Snapshot.Scope)
	})
}

func TestStateTransferFallsBackToDurableIdentityWhenActionStateUnregistered(t *testing.T) {
	caller := &fakeCaller{
		instanceID:          "handler-1",
		vaultTransfer:       true,
		policyTransfer:      true,
		templateStateExport: true,
		scopedStateTransfer: true,
	}
	manager, err := NewManager([]apiv1alpha2.ActionHandler{{Name: "egress", TargetHTTPPort: 18080}}, caller)
	require.NoError(t, err)
	manager.SetVaultHandler("egress")
	manager.probe(context.Background())

	id := fastletapi.SandboxIdentity{
		SandboxUID:         "sb-recover-1",
		Name:               "sandbox-recover",
		Namespace:          "tenant-a",
		FastletPodUID:      "pod-1",
		InstanceGeneration: 3,
		AssignmentAttempt:  2,
		RuntimeInstanceID:  "rt-recover-1",
		RouteGeneration:    4,
	}
	netAlloc := fastletapi.NetworkAllocation{
		IP:          "10.42.0.9",
		Gateway:     "10.42.0.1",
		PrivateCIDR: "10.42.0.0/24",
		HostVeth:    "veth9",
	}
	ctx := runtimecontract.WithStateTransferIdentity(context.Background(), runtimecontract.StateTransferIdentity{
		Identity: id,
		Network:  netAlloc,
		Restored: true,
	})

	require.NoError(t, manager.ImportVault(ctx, id.SandboxUID, "/state/vault.json"))
	calls := stateCalls(caller)
	require.Len(t, calls, 1)
	req := calls[0].request
	require.Equal(t, actionapi.OperationVaultImport, req.Operation)
	require.Equal(t, id.SandboxUID, req.Sandbox.UID)
	require.Equal(t, id.Name, req.Sandbox.Name)
	require.Equal(t, id.Namespace, req.Sandbox.Namespace)
	require.Equal(t, id.RuntimeInstanceID, req.Revision.RuntimeInstanceID)
	require.Equal(t, AttachmentIDForIdentity(id), req.Revision.AttachmentID)
	require.Equal(t, id.RouteGeneration, req.Revision.RouteGeneration)
	require.Equal(t, netAlloc.IP, req.Attachment.Network.IP)
	require.Equal(t, actionapi.SnapshotScopeCheckpoint, req.Snapshot.Scope)

	// Mismatched UID on context still fails closed.
	err = manager.ImportVault(ctx, "different-uid", "/state/vault.json")
	require.ErrorContains(t, err, "no registered Action state")
}

// An unreachable Handler is not a capability answer: the probe failure fails
// the checkpoint so the egress-local vault survives for the retry.
func TestVaultTransferFailsWhenCapabilityProbeFails(t *testing.T) {
	manager, caller := newVaultTransferManager(t)
	caller.mu.Lock()
	caller.statusErr = errors.New("handler unreachable")
	caller.mu.Unlock()

	err := manager.ExportVault(context.Background(), "a", "/tmp/vault.json")
	require.ErrorContains(t, err, "capability probe")
	require.Empty(t, stateCalls(caller))
}

func TestVaultHandlerFromEnvDefaultsToEgress(t *testing.T) {
	t.Setenv("FAST_SANDBOX_VAULT_HANDLER", "")
	require.Equal(t, "egress", VaultHandlerFromEnv())
	t.Setenv("FAST_SANDBOX_VAULT_HANDLER", "secret-vault")
	require.Equal(t, "secret-vault", VaultHandlerFromEnv())
}

// The policy transfer rides the same handler and envelope shape as the
// vault, with its own POLICY_EXPORT / POLICY_IMPORT operations.
func TestPolicyTransferSendsEnvelopeOpWithBundlePath(t *testing.T) {
	manager, caller := newVaultTransferManager(t)

	require.NoError(t, manager.ExportPolicy(context.Background(), "a", "/state/snapshots/ckpt-1/policy.json"))
	requests := stateCalls(caller)
	require.Len(t, requests, 1)
	require.Equal(t, int32(18080), requests[0].port)
	require.Equal(t, actionapi.OperationPolicyExport, requests[0].request.Operation)
	require.Equal(t, "/state/snapshots/ckpt-1/policy.json", requests[0].request.Snapshot.Path)
	require.Equal(t, "a", requests[0].request.Sandbox.UID)
	require.Equal(t, "runtime-a", requests[0].request.Revision.RuntimeInstanceID,
		"the envelope fence is the registered fence, shared with the vault transfer")
	require.Empty(t, requests[0].request.Binding)

	require.NoError(t, manager.ImportPolicy(context.Background(), "a", "/state/images/ckpt/policy.json"))
	requests = stateCalls(caller)
	require.Len(t, requests, 2)
	require.Equal(t, actionapi.OperationPolicyImport, requests[1].request.Operation)
	require.Equal(t, "/state/images/ckpt/policy.json", requests[1].request.Snapshot.Path)
}

// The StateMover entry point dispatches per kind and rejects unknown kinds.
func TestStateMoverDispatchesPerKind(t *testing.T) {
	manager, caller := newVaultTransferManager(t)

	require.NoError(t, manager.ExportState(context.Background(), "a", "vault", "/tmp/vault.json"))
	require.NoError(t, manager.ExportState(context.Background(), "a", "policy", "/tmp/policy.json"))
	requests := stateCalls(caller)
	require.Len(t, requests, 2)
	require.Equal(t, actionapi.OperationVaultExport, requests[0].request.Operation)
	require.Equal(t, actionapi.OperationPolicyExport, requests[1].request.Operation)

	require.ErrorContains(t, manager.ExportState(context.Background(), "a", "bogus", "/tmp/x.json"), "unknown state kind")
	require.ErrorContains(t, manager.ImportState(context.Background(), "a", "bogus", "/tmp/x.json"), "unknown state kind")
	require.Len(t, stateCalls(caller), 2, "unknown kinds never reach the handler")
}

// The capability probe is per kind: a Handler that serves the policy surface
// but carries no vault persistence still transfers policy and skips vault —
// and vice versa.
func TestStateTransferCapabilityProbeIsPerKind(t *testing.T) {
	t.Run("policy-capable handler skips vault", func(t *testing.T) {
		caller := &fakeCaller{instanceID: "handler-1", policyTransfer: true}
		manager, err := NewManager([]apiv1alpha2.ActionHandler{{Name: "egress", TargetHTTPPort: 18080}}, caller)
		require.NoError(t, err)
		manager.SetVaultHandler("egress")
		manager.probe(context.Background())
		_, _, reconcileErr := manager.Reconcile(context.Background(), attachment("a"), 1, []DesiredInput{input("egress", "v1")})
		require.NoError(t, reconcileErr)

		require.NoError(t, manager.ExportVault(context.Background(), "a", "/tmp/vault.json"),
			"a handler without vault transfer is skipped (pre-transfer semantics)")
		require.NoError(t, manager.ExportPolicy(context.Background(), "a", "/tmp/policy.json"))
		requests := stateCalls(caller)
		require.Len(t, requests, 1)
		require.Equal(t, actionapi.OperationPolicyExport, requests[0].request.Operation,
			"only the policy operation reached the handler")
	})
	t.Run("vault-capable handler skips policy", func(t *testing.T) {
		caller := &fakeCaller{instanceID: "handler-1", vaultTransfer: true}
		manager, err := NewManager([]apiv1alpha2.ActionHandler{{Name: "egress", TargetHTTPPort: 18080}}, caller)
		require.NoError(t, err)
		manager.SetVaultHandler("egress")
		manager.probe(context.Background())
		_, _, reconcileErr := manager.Reconcile(context.Background(), attachment("a"), 1, []DesiredInput{input("egress", "v1")})
		require.NoError(t, reconcileErr)

		require.NoError(t, manager.ExportPolicy(context.Background(), "a", "/tmp/policy.json"),
			"a handler without policy transfer is skipped (pre-transfer semantics)")
		require.NoError(t, manager.ImportPolicy(context.Background(), "a", "/tmp/policy.json"))
		requests := stateCalls(caller)
		require.Empty(t, requests)
	})
}

// A policy transfer failure surfaces to the driver like the vault's.
func TestPolicyTransferSurfacesHandlerFailure(t *testing.T) {
	manager, caller := newVaultTransferManager(t)
	caller.mu.Lock()
	caller.fail = map[actionapi.Operation]int{actionapi.OperationPolicyExport: 1}
	caller.mu.Unlock()

	err := manager.ExportPolicy(context.Background(), "a", "/tmp/policy.json")
	require.ErrorContains(t, err, "POLICY_EXPORT state transfer")
}

// The template-carry channel is gated per state kind (stateTransferCapable)
// and then on TemplateStateExport: a Handler without the kind's transfer
// skips exports and policy imports (while failing closed on vault imports),
// whereas a state-capable Handler without TemplateStateExport fails closed
// rather than sealing the source or dropping state.
func TestTemplateStateTransferCapabilityGated(t *testing.T) {
	t.Run("handler without state kind transfer skips exports and policy import but fails closed on vault import", func(t *testing.T) {
		manager, caller := newVaultTransferManager(t)
		caller.mu.Lock()
		caller.policyTransfer = false
		caller.vaultTransfer = false
		caller.templateStateExport = false
		caller.mu.Unlock()

		require.NoError(t, manager.ExportTemplateState(context.Background(), "a", runtimecontract.StateKindPolicy, "/tmp/policy.json"))
		require.NoError(t, manager.ExportTemplateState(context.Background(), "a", runtimecontract.StateKindVault, "/tmp/vault.json"))
		require.NoError(t, manager.ImportTemplateState(context.Background(), "a", runtimecontract.StateKindPolicy, "/tmp/policy.json"))
		err := manager.ImportTemplateState(context.Background(), "a", runtimecontract.StateKindVault, "/tmp/vault.json")
		require.ErrorContains(t, err, "vaultTransfer=false")
		require.Empty(t, stateCalls(caller))
	})
	t.Run("policy-only template handler skips vault export without invoking handler", func(t *testing.T) {
		manager, caller := newVaultTransferManager(t)
		caller.mu.Lock()
		caller.policyTransfer = true
		caller.vaultTransfer = false
		caller.templateStateExport = true
		caller.mu.Unlock()

		require.NoError(t, manager.ExportTemplateState(context.Background(), "a", runtimecontract.StateKindVault, "/tmp/vault.json"))
		require.NoError(t, manager.ExportTemplateState(context.Background(), "a", runtimecontract.StateKindPolicy, "/tmp/policy.json"))
		calls := stateCalls(caller)
		require.Len(t, calls, 1)
		require.Equal(t, actionapi.OperationPolicyExport, calls[0].request.Operation)
	})
	t.Run("no capability: loud failure, never a state-less template", func(t *testing.T) {
		manager, caller := newVaultTransferManager(t)
		caller.mu.Lock()
		caller.policyTransfer = true
		caller.vaultTransfer = true
		caller.templateStateExport = false
		caller.mu.Unlock()

		err := manager.ExportTemplateState(context.Background(), "a", "policy", "/tmp/policy.json")
		require.ErrorContains(t, err, "templateStateExport=false")
		require.ErrorContains(t, err, "refused rather than published without its state")
		require.Empty(t, stateCalls(caller), "a sealing handler is never asked for a template carry")
	})
	t.Run("capability declared: seal-free export + import", func(t *testing.T) {
		manager, caller := newVaultTransferManager(t)
		caller.mu.Lock()
		caller.templateStateExport = true
		caller.mu.Unlock()

		require.NoError(t, manager.ExportTemplateState(context.Background(), "a", "policy", "/state/snap-1/policy.json"))
		require.NoError(t, manager.ExportTemplateState(context.Background(), "a", "vault", "/state/snap-1/vault.json"))
		require.NoError(t, manager.ImportTemplateState(context.Background(), "a", "policy", "/state/images/tpl/policy.json"))
		requests := stateCalls(caller)
		require.Len(t, requests, 3)
		require.Equal(t, actionapi.OperationPolicyExport, requests[0].request.Operation)
		require.NotNil(t, requests[0].request.Snapshot.Seal)
		require.False(t, *requests[0].request.Snapshot.Seal, "template exports never seal the source")
		require.Equal(t, actionapi.OperationVaultExport, requests[1].request.Operation)
		require.False(t, *requests[1].request.Snapshot.Seal)
		require.Equal(t, actionapi.OperationPolicyImport, requests[2].request.Operation)
		require.Nil(t, requests[2].request.Snapshot.Seal, "imports carry no seal flag")
	})
	t.Run("unknown kind rejected", func(t *testing.T) {
		manager, _ := newVaultTransferManager(t)
		require.ErrorContains(t, manager.ExportTemplateState(context.Background(), "a", "bogus", "/tmp/x"), "unknown state kind")
	})
}

func checkpointManager(t *testing.T) (*Manager, *fakeCaller, fastletapi.SandboxIdentity) {
	t.Helper()
	caller := &fakeCaller{instanceID: "handler-1", vaultTransfer: true, policyTransfer: true}
	manager := readyManager(t, []apiv1alpha2.ActionHandler{{Name: "egress", TargetHTTPPort: 18080}}, caller)
	manager.SetVaultHandler("egress")
	id := fastletapi.SandboxIdentity{SandboxUID: "a", RuntimeInstanceID: "runtime-a", FastletPodUID: "pod", RouteGeneration: 1}
	att := attachment("a")
	att.ID = AttachmentIDForIdentity(id)
	_, _, err := manager.Reconcile(context.Background(), att, 1, []DesiredInput{input("egress", "v1")})
	require.NoError(t, err)
	return manager, caller, id
}

func TestCheckpointExportWaitsForBindingReplay(t *testing.T) {
	manager, caller, id := checkpointManager(t)
	ctx := context.Background()
	caller.instanceID = "handler-2"
	_, err := manager.PlanCheckpointExport(ctx, id)
	require.ErrorContains(t, err, "replay")
	att := attachment("a")
	att.ID = AttachmentIDForIdentity(id)
	manager.probe(ctx)
	_, _, err = manager.Reconcile(ctx, att, 1, []DesiredInput{input("egress", "v1")})
	require.NoError(t, err)
	plan, err := manager.PlanCheckpointExport(ctx, id)
	require.NoError(t, err)
	require.Equal(t, "handler-2", plan.HandlerInstanceID)
	_, _, err = manager.Reconcile(ctx, att, 2, nil)
	require.NoError(t, err)
	plan, err = manager.PlanCheckpointExport(ctx, id)
	require.NoError(t, err)
	require.True(t, plan.Vault && plan.Policy, "removing a live binding can leave state on egress")
}

func TestRemovedBindingReplaysAfterHandlerRestart(t *testing.T) {
	manager, caller, id := checkpointManager(t)
	ctx := context.Background()
	att := attachment("a")
	att.ID = AttachmentIDForIdentity(id)
	_, _, err := manager.Reconcile(ctx, att, 2, nil)
	require.NoError(t, err)
	manager.probe(ctx)
	settled := len(caller.snapshot())

	// The restarted Handler has forgotten the subject but kept its files, so
	// exporting before it sees the removal again would be refused forever.
	caller.instanceID = "handler-2"
	_, err = manager.PlanCheckpointExport(ctx, id)
	require.ErrorContains(t, err, "replay")
	require.Len(t, caller.snapshot(), settled)
	manager.probe(ctx)
	require.Eventually(t, func() bool {
		plan, planErr := manager.PlanCheckpointExport(ctx, id)
		return planErr == nil && plan.HandlerInstanceID == "handler-2"
	}, 2*time.Second, time.Millisecond)
	calls := caller.snapshot()
	require.Len(t, calls, settled+1)
	replay := calls[settled].request
	require.Equal(t, actionapi.OperationSetBinding, replay.Operation)
	require.Nil(t, replay.Binding.Input)
	require.Equal(t, att.ID, replay.Revision.AttachmentID)
	statuses, _ := manager.Statuses("a")
	require.Empty(t, statuses, "a removed Binding has no status")

	// Same instance: nothing left to replay. The terminal cleanup still
	// reaches the Handler, or a resume would meet the source's old fence.
	manager.probe(ctx)
	_, _, err = manager.Reconcile(ctx, att, 3, nil)
	require.NoError(t, err)
	require.Len(t, caller.snapshot(), settled+1)
	require.NoError(t, manager.Delete(ctx, "a"))
	calls = caller.snapshot()
	require.Len(t, calls, settled+2)
	require.Equal(t, actionapi.OperationRemoveBinding, calls[settled+1].request.Operation)
}

func TestRemovedBindingReplayRetriesAndYieldsToNewInput(t *testing.T) {
	manager, caller, id := checkpointManager(t)
	ctx := context.Background()
	att := attachment("a")
	att.ID = AttachmentIDForIdentity(id)
	_, _, err := manager.Reconcile(ctx, att, 2, nil)
	require.NoError(t, err)

	// A sealed subject refuses the removal until its checkpoint is canceled.
	manager.retryInitialBackoff, manager.retryMaxBackoff = time.Hour, time.Hour
	settled := len(caller.snapshot())
	caller.fail = map[actionapi.Operation]int{actionapi.OperationSetBinding: 1}
	caller.instanceID = "handler-2"
	manager.probe(ctx)
	require.Eventually(t, func() bool { return len(caller.snapshot()) == settled+1 }, 2*time.Second, time.Millisecond)
	_, err = manager.PlanCheckpointExport(ctx, id)
	require.ErrorContains(t, err, "replay")

	// Binding the Handler again replaces the removal, including its cleanup.
	_, _, err = manager.Reconcile(ctx, att, 3, []DesiredInput{input("egress", "v2")})
	require.NoError(t, err)
	_, err = manager.PlanCheckpointExport(ctx, id)
	require.NoError(t, err)
	calls := caller.snapshot()
	require.Equal(t, "v2", *calls[len(calls)-1].request.Binding.Input)
	require.NoError(t, manager.Delete(ctx, "a"))
	removals := 0
	for _, call := range caller.snapshot() {
		if call.request.Operation == actionapi.OperationRemoveBinding {
			removals++
		}
	}
	require.Equal(t, 1, removals)
}

func TestUnboundSandboxIsNeverRegisteredWithHandler(t *testing.T) {
	caller := &fakeCaller{instanceID: "handler-1", vaultTransfer: true, policyTransfer: true, exportEpoch: 1}
	manager := readyManager(t, []apiv1alpha2.ActionHandler{{Name: "egress", TargetHTTPPort: 18080}}, caller)
	manager.SetVaultHandler("egress")
	ctx := context.Background()
	id := fastletapi.SandboxIdentity{SandboxUID: "a", RuntimeInstanceID: "runtime-a", FastletPodUID: "pod", RouteGeneration: 1}
	att := attachment("a")
	att.ID = AttachmentIDForIdentity(id)
	_, _, err := manager.Reconcile(ctx, att, 1, nil)
	require.NoError(t, err)
	caller.instanceID = "handler-2"
	manager.probe(ctx)
	_, _, err = manager.Reconcile(ctx, att, 2, nil)
	require.NoError(t, err)
	_, err = manager.PlanCheckpointExport(ctx, id)
	require.NoError(t, err)
	require.NoError(t, manager.Delete(ctx, "a"))
	require.Empty(t, caller.snapshot(), "a null SET_BINDING would impose deny-first on this Sandbox")
}

func TestRemovalBeforeFirstConvergenceDoesNotBlockCheckpoint(t *testing.T) {
	ctx := context.Background()
	id := fastletapi.SandboxIdentity{SandboxUID: "a", RuntimeInstanceID: "runtime-a", FastletPodUID: "pod", RouteGeneration: 1}
	att := attachment("a")
	att.ID = AttachmentIDForIdentity(id)
	setup := func(t *testing.T) (*Manager, *fakeCaller) {
		t.Helper()
		caller := &fakeCaller{instanceID: "handler-1", vaultTransfer: true, policyTransfer: true, exportEpoch: 1, fail: map[actionapi.Operation]int{}}
		manager := readyManager(t, []apiv1alpha2.ActionHandler{handler("egress", 18080, apiv1alpha2.LifecycleHookDataPlaneReady)}, caller)
		manager.SetVaultHandler("egress")
		return manager, caller
	}
	operations := func(caller *fakeCaller) (ops []actionapi.Operation) {
		for _, call := range caller.snapshot() {
			ops = append(ops, call.request.Operation)
		}
		return ops
	}

	t.Run("never delivered", func(t *testing.T) {
		manager, caller := setup(t)
		parked := att
		parked.IP = ""
		_, _, err := manager.Reconcile(ctx, parked, 1, []DesiredInput{input("egress", "v1")})
		require.NoError(t, err)
		_, _, err = manager.Reconcile(ctx, att, 2, nil)
		require.NoError(t, err)
		_, err = manager.PlanCheckpointExport(ctx, id)
		require.NoError(t, err)
		require.NoError(t, manager.Delete(ctx, "a"))
		require.Empty(t, caller.snapshot(), "a null SET_BINDING would impose deny-first on this Sandbox")
	})
	for name, failed := range map[string]actionapi.Operation{
		"hook failed":              actionapi.OperationLifecycleHook,
		"binding not acknowledged": actionapi.OperationSetBinding,
	} {
		t.Run(name, func(t *testing.T) {
			manager, caller := setup(t)
			manager.retryInitialBackoff, manager.retryMaxBackoff = time.Hour, time.Hour
			_, err := manager.recordHook("a", att, actionapi.LifecycleHookDataPlaneReady, 1)
			require.NoError(t, err)
			caller.fail[failed] = 1
			_, _, err = manager.Reconcile(ctx, att, 1, []DesiredInput{input("egress", "v1")})
			require.ErrorContains(t, err, "injected failure")

			// The Handler can hold the subject, so it has to see the removal.
			settled := len(caller.snapshot())
			_, _, err = manager.Reconcile(ctx, att, 2, nil)
			require.NoError(t, err)
			calls := caller.snapshot()
			require.Len(t, calls, settled+1)
			require.Equal(t, actionapi.OperationSetBinding, calls[settled].request.Operation)
			require.Nil(t, calls[settled].request.Binding.Input)
			_, err = manager.PlanCheckpointExport(ctx, id)
			require.NoError(t, err)
			require.NoError(t, manager.Delete(ctx, "a"))
			require.Equal(t, actionapi.OperationRemoveBinding, operations(caller)[settled+1])
		})
	}
	t.Run("deleted before removal", func(t *testing.T) {
		manager, caller := setup(t)
		manager.retryInitialBackoff, manager.retryMaxBackoff = time.Hour, time.Hour
		caller.fail[actionapi.OperationSetBinding] = 2
		_, _, err := manager.Reconcile(ctx, att, 1, []DesiredInput{input("egress", "v1")})
		require.Error(t, err)
		_, _, err = manager.Reconcile(ctx, att, 2, nil)
		require.Error(t, err)
		_, err = manager.PlanCheckpointExport(ctx, id)
		require.ErrorContains(t, err, "replay")
		require.NoError(t, manager.Delete(ctx, "a"))
		require.Equal(t, []actionapi.Operation{actionapi.OperationSetBinding, actionapi.OperationSetBinding, actionapi.OperationRemoveBinding}, operations(caller))
	})
}

// The Handler can apply a removal whose response is lost. Binding it again
// must replay the Hooks, or the subject stays deny-first behind a Ready status.
func TestRebindAfterUnconfirmedRemovalReplaysHooks(t *testing.T) {
	ctx := context.Background()
	caller := &fakeCaller{instanceID: "handler-1", fail: map[actionapi.Operation]int{}}
	manager := readyManager(t, []apiv1alpha2.ActionHandler{handler("egress", 18080, apiv1alpha2.LifecycleHookDataPlaneReady)}, caller)
	manager.retryInitialBackoff, manager.retryMaxBackoff = time.Hour, time.Hour
	att := attachment("a")
	_, err := manager.recordHook("a", att, actionapi.LifecycleHookDataPlaneReady, 1)
	require.NoError(t, err)
	_, _, err = manager.Reconcile(ctx, att, 1, []DesiredInput{input("egress", "v1")})
	require.NoError(t, err)
	caller.fail[actionapi.OperationSetBinding] = 1
	_, _, err = manager.Reconcile(ctx, att, 2, nil)
	require.ErrorContains(t, err, "injected failure")

	settled := len(caller.snapshot())
	statuses, _, err := manager.Reconcile(ctx, att, 3, []DesiredInput{input("egress", "v1")})
	require.NoError(t, err)
	require.Equal(t, string(apiv1alpha2.ActionReady), statuses[0].State)
	calls := caller.snapshot()[settled:]
	require.Len(t, calls, 2)
	require.Equal(t, actionapi.OperationSetBinding, calls[0].request.Operation)
	require.Equal(t, actionapi.OperationLifecycleHook, calls[1].request.Operation)
}

// A generation bump must not count a failed Hook as applied.
func TestGenerationUpdateRetriesFailedHook(t *testing.T) {
	ctx := context.Background()
	for _, removed := range []bool{false, true} {
		t.Run(fmt.Sprintf("after unconfirmed removal=%t", removed), func(t *testing.T) {
			caller := &fakeCaller{instanceID: "handler-1", fail: map[actionapi.Operation]int{}}
			manager := readyManager(t, []apiv1alpha2.ActionHandler{handler("egress", 18080, apiv1alpha2.LifecycleHookDataPlaneReady)}, caller)
			manager.retryInitialBackoff, manager.retryMaxBackoff = time.Hour, time.Hour
			att := attachment("a")
			_, err := manager.recordHook("a", att, actionapi.LifecycleHookDataPlaneReady, 1)
			require.NoError(t, err)
			if removed {
				_, _, err = manager.Reconcile(ctx, att, 1, []DesiredInput{input("egress", "v1")})
				require.NoError(t, err)
				caller.fail[actionapi.OperationSetBinding] = 1
				_, _, err = manager.Reconcile(ctx, att, 2, nil)
				require.Error(t, err)
			}
			caller.fail[actionapi.OperationLifecycleHook] = 1
			_, _, err = manager.Reconcile(ctx, att, 3, []DesiredInput{input("egress", "v1")})
			require.ErrorContains(t, err, "injected failure")

			settled := len(caller.snapshot())
			statuses, _, err := manager.Reconcile(ctx, att, 4, []DesiredInput{input("egress", "v2")})
			require.NoError(t, err)
			require.Equal(t, string(apiv1alpha2.ActionReady), statuses[0].State)
			calls := caller.snapshot()[settled:]
			require.Len(t, calls, 2)
			require.Equal(t, actionapi.OperationLifecycleHook, calls[1].request.Operation)

			// A Hook that succeeded is not replayed by a later update.
			_, _, err = manager.Reconcile(ctx, att, 5, []DesiredInput{input("egress", "v3")})
			require.NoError(t, err)
			require.Len(t, caller.snapshot(), settled+3)
		})
	}
}

func TestEarlyRemovalUsesReverseDeclarationOrder(t *testing.T) {
	ctx := context.Background()
	setup := func(t *testing.T) (*Manager, *fakeCaller) {
		t.Helper()
		caller := &fakeCaller{instanceID: "handler-1", fail: map[actionapi.Operation]int{actionapi.OperationLifecycleHook: 1}}
		manager := readyManager(t, []apiv1alpha2.ActionHandler{
			handler("b", 2), handler("c", 3, apiv1alpha2.LifecycleHookRuntimeReady), handler("a", 1),
		}, caller)
		manager.retryInitialBackoff, manager.retryMaxBackoff = time.Hour, time.Hour
		_, err := manager.recordHook("a", attachment("a"), actionapi.LifecycleHookRuntimeReady, 1)
		require.NoError(t, err)
		return manager, caller
	}
	ports := func(calls []recordedRequest, op actionapi.Operation) (ports []int32) {
		for _, call := range calls {
			if call.request.Operation == op && (call.request.Binding == nil || call.request.Binding.Input == nil) {
				ports = append(ports, call.port)
			}
		}
		return ports
	}
	bindings := []DesiredInput{input("a", "1"), input("b", "1"), input("c", "1")}

	t.Run("never converged", func(t *testing.T) {
		manager, caller := setup(t)
		_, _, err := manager.Reconcile(ctx, attachment("a"), 1, bindings)
		require.Error(t, err)
		_, _, err = manager.Reconcile(ctx, attachment("a"), 2, nil)
		require.NoError(t, err)
		require.Equal(t, []int32{3, 2, 1}, ports(caller.snapshot(), actionapi.OperationSetBinding))
	})
	t.Run("added to a converged list", func(t *testing.T) {
		manager, caller := setup(t)
		_, _, err := manager.Reconcile(ctx, attachment("a"), 1, bindings[1:2])
		require.NoError(t, err)
		_, _, err = manager.Reconcile(ctx, attachment("a"), 2, bindings)
		require.Error(t, err)
		_, _, err = manager.Reconcile(ctx, attachment("a"), 3, nil)
		require.NoError(t, err)
		require.Equal(t, []int32{3, 2, 1}, ports(caller.snapshot(), actionapi.OperationSetBinding))
	})
	t.Run("deleted before removal", func(t *testing.T) {
		manager, caller := setup(t)
		_, _, err := manager.Reconcile(ctx, attachment("a"), 1, bindings)
		require.Error(t, err)
		caller.fail[actionapi.OperationSetBinding] = 1
		_, _, err = manager.Reconcile(ctx, attachment("a"), 2, nil)
		require.Error(t, err)
		require.NoError(t, manager.Delete(ctx, "a"))
		require.Equal(t, []int32{3, 2, 1}, ports(caller.snapshot(), actionapi.OperationRemoveBinding))
	})
	t.Run("added to a converged list, deleted before removal", func(t *testing.T) {
		manager, caller := setup(t)
		_, _, err := manager.Reconcile(ctx, attachment("a"), 1, bindings[1:2])
		require.NoError(t, err)
		_, _, err = manager.Reconcile(ctx, attachment("a"), 2, bindings)
		require.Error(t, err)
		caller.fail[actionapi.OperationSetBinding] = 1
		_, _, err = manager.Reconcile(ctx, attachment("a"), 3, nil)
		require.Error(t, err)
		require.NoError(t, manager.Delete(ctx, "a"))
		require.Equal(t, []int32{3, 2, 1}, ports(caller.snapshot(), actionapi.OperationRemoveBinding))
	})
}

func TestCheckpointAbortKeepsSourceFenceAndTransferKinds(t *testing.T) {
	ctx := context.Background()
	manager, caller, id := checkpointManager(t)
	caller.exportEpoch = 7
	caller.scopedStateTransfer = true
	plan, err := manager.PlanCheckpointExport(ctx, id)
	require.NoError(t, err)
	plan.UID = "checkpoint-a"
	source := runtimecontract.StateTransferIdentity{Identity: id, Checkpoint: &plan}
	exportCtx := runtimecontract.WithStateTransferIdentity(ctx, source)
	require.NoError(t, manager.ExportState(exportCtx, "a", runtimecontract.StateKindVault, "/tmp/a.json"))
	original := stateCalls(caller)[0].request
	require.Equal(t, source.Identity.RuntimeInstanceID, original.Revision.RuntimeInstanceID)
	require.Equal(t, AttachmentIDForIdentity(source.Identity), original.Revision.AttachmentID)
	require.Equal(t, actionapi.SnapshotScopeCheckpoint, original.Snapshot.Scope)
	require.Equal(t, &actionapi.CheckpointExport{UID: plan.UID, Epoch: 7, HandlerInstanceID: "handler-1"}, original.Snapshot.Checkpoint)

	caller.instanceID = "handler-2"
	require.Error(t, manager.ExportState(exportCtx, "a", runtimecontract.StateKindPolicy, "/tmp/b.json"))
	caller.fail = map[actionapi.Operation]int{actionapi.OperationVaultAbortExport: 1}
	require.ErrorContains(t, manager.AbortCheckpointExport(ctx, source, plan), "VAULT_ABORT_EXPORT")
	calls := caller.snapshot()
	a, b := calls[len(calls)-2].request, calls[len(calls)-1].request
	require.Equal(t, actionapi.OperationVaultAbortExport, a.Operation)
	require.Equal(t, actionapi.OperationPolicyAbortExport, b.Operation)
	for _, req := range []actionapi.Request{a, b} {
		require.Equal(t, original.Revision, req.Revision)
		require.Equal(t, original.Snapshot.Checkpoint, req.Snapshot.Checkpoint)
		require.Empty(t, req.Snapshot.Path)
	}
	require.NoError(t, manager.AbortCheckpointExport(ctx, source, plan))
	retry := caller.snapshot()
	require.Equal(t, a.InvocationID, retry[len(retry)-2].request.InvocationID)
	caller.policyTransfer = false
	require.ErrorContains(t, manager.AbortCheckpointExport(ctx, source, plan), "POLICY_ABORT_EXPORT")
	caller.exportEpoch = 0
	require.Error(t, manager.AbortCheckpointExport(ctx, source, plan))
}

func TestLegacyCheckpointTransferDoesNotClaimAbort(t *testing.T) {
	manager, caller, id := checkpointManager(t)
	plan, err := manager.PlanCheckpointExport(context.Background(), id)
	require.NoError(t, err)
	source := runtimecontract.StateTransferIdentity{Identity: id, Checkpoint: &plan}
	ctx := runtimecontract.WithStateTransferIdentity(context.Background(), source)
	require.NoError(t, manager.ExportState(ctx, "a", runtimecontract.StateKindVault, "/tmp/a.json"))
	require.Nil(t, stateCalls(caller)[0].request.Snapshot.Checkpoint)
	require.ErrorIs(t, manager.AbortCheckpointExport(ctx, source, plan), runtimecontract.ErrRuntimeCapabilityUnavailable)
	manager.SetVaultHandler("")
	plan, err = manager.PlanCheckpointExport(ctx, id)
	require.NoError(t, err)
	require.False(t, plan.Vault || plan.Policy)
}

func TestHandlerErrorTransientClassification(t *testing.T) {
	for _, code := range []int{500, 502, 503, 504, 408, 429} {
		err := &HandlerHTTPError{StatusCode: code, Message: "busy"}
		require.True(t, err.IsTransient(), "HTTP %d must be classified transient", code)
		require.Contains(t, err.Error(), "action Handler returned HTTP")
	}
	for _, code := range []int{400, 401, 403, 404, 409} {
		err := &HandlerHTTPError{StatusCode: code, Message: "bad vault"}
		require.False(t, err.IsTransient(), "HTTP %d must be classified deterministic", code)
	}
	notReady := &HandlerNotReadyError{Message: "starting"}
	require.True(t, notReady.IsTransient())
	require.Contains(t, notReady.Error(), "action Handler is not ready: starting")

	// APIVersion mismatch in HTTPCaller.Status must NOT be wrapped as transient
	// HandlerNotReadyError, whereas ready=false MUST be transient.
	var respBody string
	caller := &HTTPCaller{client: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader(respBody)),
		}, nil
	})}}
	respBody = `{"apiVersion":"sandbox.fast.io/actions/v99","instanceId":"i1","ready":true}`
	_, err := caller.Status(context.Background(), 18080)
	require.ErrorContains(t, err, "unsupported apiVersion")
	var transient interface{ IsTransient() bool }
	require.False(t, errors.As(err, &transient), "apiVersion skew must not be classified as transient")

	respBody = `{"apiVersion":"` + actionapi.APIVersion + `","instanceId":"i1","ready":false,"message":"warming up"}`
	_, err = caller.Status(context.Background(), 18080)
	require.Error(t, err)
	require.True(t, errors.As(err, &transient) && transient.IsTransient(), "ready=false must be classified as transient")
}
