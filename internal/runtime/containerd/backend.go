package containerd

import (
	"context"
	"errors"
	"fmt"

	containerd "github.com/containerd/containerd/v2/client"
	"k8s.io/klog/v2"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	dataplane "fast-sandbox/internal/dataplane/contract"
	"fast-sandbox/internal/fastlet/gpu"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	infracontract "fast-sandbox/internal/infra/contract"
	"fast-sandbox/internal/nodecleanup"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

// GPUConfig enables exclusive NVIDIA GPU discovery, CDI validation, and
// durable device leases for the containerd container runtime.
type GPUConfig struct {
	Profile         apiv1alpha2.SandboxResourceProfile
	ContainerName   string
	ExpectedDevices int
}

// BackendConfig carries every dependency of the containerd backend at
// construction time: there are no setters and no environment lookups on the
// assembled path. FastletNamespace is the Kubernetes namespace of the Fastlet
// Pod used for ownership labels; the containerd daemon namespace comes from
// Profile.Containerd.Namespace. The two are deliberately separate fields.
type BackendConfig struct {
	// Profile is the resolved runtime plan. Profile.Containerd must be set.
	Profile runtimecatalog.RuntimeProfile
	// SocketPath is the containerd daemon socket; empty selects
	// defaultContainerdSocket.
	SocketPath string
	// Client is an optional pre-built containerd client (in-process tests).
	// When nil, OpenBackend opens one against SocketPath and owns closing it.
	Client *containerd.Client
	// FastletPodName and FastletPodUID identify the Fastlet Pod for ownership
	// labels and Pod-scoped inventory.
	FastletPodName   string
	FastletPodUID    string
	FastletNamespace string
	// PodCgroup is an optional pre-discovered Pod cgroup layout used as-is
	// (the caller owns its preparation). When nil and FastletPodUID is set,
	// assembly discovers the layout and prepares the runc shim group.
	PodCgroup *podcgroup.Layout
	// NetworkManager, InfraManager, RegistryProvider, and NodeCleanup inject
	// the Fastlet collaborators used by this backend; any field may be nil
	// where the corresponding feature is not configured.
	NetworkManager   *fastletnetwork.Manager
	InfraManager     *fastletinfra.Manager
	RegistryProvider registryconfig.Provider
	NodeCleanup      nodecleanup.RuntimeProcessCleaner
	// OwnerAnchorRoot overrides defaultOwnerAnchorRoot when set.
	OwnerAnchorRoot string
	// GPU enables exclusive NVIDIA GPU allocation when non-nil with GPUs > 0.
	GPU *GPUConfig
}

// AssembledBackend carries the configured backend plus its independently
// wired probe and close. Fastlet startup gates recovery readiness and
// diagnostics on Probe; Close is the single owner of the concrete resources
// the assembly opened — it releases only a containerd client that OpenBackend
// opened itself, never a caller-provided one.
type AssembledBackend struct {
	Backend runtimecontract.Backend
	Probe   runtimecontract.ProbeFunc
	Close   func() error
}

// OpenBackend assembles the containerd runtimecontract.Backend from cfg.
// Every fallible construction step (profile resolution, Pod cgroup
// preparation) runs before the daemon client is opened, so a failed assembly
// cannot leak an opened client.
func OpenBackend(ctx context.Context, cfg BackendConfig) (AssembledBackend, error) {
	runtime, err := newRuntime(cfg.Profile)
	if err != nil {
		return AssembledBackend{}, err
	}
	runtime.socketPath = cfg.SocketPath
	if runtime.socketPath == "" {
		runtime.socketPath = defaultContainerdSocket
	}
	runtime.fastletPodName = cfg.FastletPodName
	runtime.fastletPodUID = cfg.FastletPodUID
	runtime.fastletNamespace = cfg.FastletNamespace
	runtime.networkManager = cfg.NetworkManager
	runtime.infraMgr = cfg.InfraManager
	runtime.registryProvider = cfg.RegistryProvider
	runtime.nodeCleanup = cfg.NodeCleanup
	runtime.ownerAnchorRoot = cfg.OwnerAnchorRoot
	if cfg.PodCgroup != nil {
		runtime.podCgroup = cfg.PodCgroup
	} else if err := runtime.preparePodCgroup(); err != nil {
		return AssembledBackend{}, err
	}

	klog.FromContext(ctx).Info("assembling containerd runtime backend",
		"runtime", runtime.runtimeName, "profileHash", runtime.runtimeProfileHash,
		"handler", runtime.config.Handler, "containerdNamespace", runtime.containerdNamespace(),
		"fastletNamespace", runtime.fastletNamespace, "fastletPodUID", runtime.fastletPodUID)

	ownsClient := false
	if cfg.Client != nil {
		runtime.client = cfg.Client
	} else {
		client, err := openContainerdClient(runtime.socketPath, runtime.containerdNamespace())
		if err != nil {
			return AssembledBackend{}, fmt.Errorf("failed to create containerd client: %w", err)
		}
		runtime.client = client
		ownsClient = true
	}

	if cfg.GPU != nil && cfg.GPU.Profile.GPUs > 0 {
		if err := runtime.ConfigureGPU(ctx, cfg.GPU.Profile, cfg.GPU.ContainerName, cfg.GPU.ExpectedDevices); err != nil {
			if ownsClient && runtime.client != nil {
				err = errors.Join(err, runtime.client.Close())
			}
			return AssembledBackend{}, err
		}
	}

	runtime.probe = runtime.probeCapabilities
	capabilities := runtimecontract.Capabilities{
		// Containerd cannot snapshot a running Sandbox or create from a
		// RootfsOnly artifact, so Node stays empty and every capability
		// the profile does not serve stays nil: Fastlet then rejects the
		// corresponding requests instead of falling back partially.
		Node:              runtimecontract.NodeCapabilities{},
		Cache:             runtime,
		Access:            runtime,
		ResourceAdmission: runtime,
	}
	if runtime.gpuManager != nil {
		capabilities.TerminalFailure = runtime
	}
	return AssembledBackend{
		Backend: runtimecontract.Backend{
			Runtime:      runtime,
			Capabilities: capabilities,
		},
		Probe: runtime.probe,
		Close: func() error {
			var closeErr error
			if ownsClient && runtime.client != nil {
				closeErr = runtime.client.Close()
			}
			if runtime.gpuManager != nil {
				closeErr = errors.Join(closeErr, runtime.gpuManager.Close())
			}
			return closeErr
		},
	}, nil
}

// BackendRuntime implements the containerd runtime contract over per-UID
// locks, durable owner anchors, and the verified teardown chain.
//
// probe is the health check Recover gates on; OpenBackend binds it to the
// same probe it exposes on AssembledBackend.
type BackendRuntime struct {
	gpuManager         *gpu.Manager
	gpuCgroupRoot      string
	socketPath         string
	client             *containerd.Client
	fastletPodName     string
	fastletPodUID      string
	fastletNamespace   string
	podCgroup          *podcgroup.Layout
	infraMgr           *fastletinfra.Manager
	runtimeName        apiv1alpha2.RuntimeName
	runtimeProfileHash string
	config             RuntimeConfig
	networkManager     *fastletnetwork.Manager
	registryProvider   registryconfig.Provider
	residualProcess    runtimecatalog.ResidualProcessKind
	nodeCleanup        nodecleanup.RuntimeProcessCleaner
	// ownerAnchorRoot overrides defaultOwnerAnchorRoot when set.
	ownerAnchorRoot string
	// lifecycleLocks serializes Ensure/Delete/recovery per Sandbox UID; the
	// zero value is ready to use.
	lifecycleLocks sandboxUIDLocks
	probe          runtimecontract.ProbeFunc
}

var (
	_ runtimecontract.SandboxRuntime    = (*BackendRuntime)(nil)
	_ runtimecontract.AccessProvider    = (*BackendRuntime)(nil)
	_ runtimecontract.ArtifactCache     = (*BackendRuntime)(nil)
	_ runtimecontract.ResourceAdmission = (*BackendRuntime)(nil)
)

// EnsureSandbox creates or adopts one Sandbox attempt idempotently through
// the shared per-UID locked lifecycle: an existing runtime is fenced by the
// exact SandboxIdentity and the shared profile-drift comparison behind
// runtimecontract.ValidateSandboxProfile, a stale attempt is torn down before
// the replacement is created, and the owner anchor is committed before any
// external side effect.
func (r *BackendRuntime) EnsureSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*runtimecontract.Sandbox, error) {
	metadata, taskAbsent, err := r.ensureSandboxMetadata(ctx, input)
	if err != nil {
		return nil, err
	}
	return r.projectSandbox(metadata, taskAbsent), nil
}

// InspectSandbox observes one exact Sandbox attempt. A container that does
// not exist or belongs to a different SandboxIdentity reports
// ErrSandboxNotFound so a stale caller never learns about another attempt; a
// failed observation propagates unchanged so ownership decisions are never
// made on partial state.
func (r *BackendRuntime) InspectSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) (*runtimecontract.Sandbox, error) {
	if identity.SandboxUID == "" {
		return nil, fmt.Errorf("%w: sandbox UID is required", runtimecontract.ErrInvalidConfig)
	}
	if err := r.validatePodScope(identity); err != nil {
		return nil, err
	}
	metadata, taskAbsent, err := r.inspectSandboxByID(ctx, identity.SandboxUID)
	if err != nil {
		return nil, err
	}
	observedIdentity := metadata.Config.Identity
	runtimecontract.NormalizeLegacyIdentity(&observedIdentity)
	if !runtimecontract.SameRuntimeIdentity(observedIdentity, identity) {
		return nil, ErrSandboxNotFound
	}
	return r.projectSandbox(metadata, taskAbsent), nil
}

// ListSandboxes returns the complete, read-only inventory of the Sandboxes
// this Fastlet manages. Any single unreadable container fails the whole call:
// a missing entry cannot prove that a bound slot is orphaned.
func (r *BackendRuntime) ListSandboxes(ctx context.Context) ([]*runtimecontract.Sandbox, error) {
	observations, err := r.observeManagedSandboxes(ctx)
	if err != nil {
		return nil, err
	}
	sandboxes := make([]*runtimecontract.Sandbox, 0, len(observations))
	for _, observation := range observations {
		sandboxes = append(sandboxes, r.projectSandbox(observation.metadata, observation.taskAbsent))
	}
	return sandboxes, nil
}

// DeleteSandbox verifies the exact SandboxIdentity inside the per-UID
// deletion boundary before any destructive step, fencing every durable owner
// record: the live container, the owner anchor, and any bound network slot.
// A request whose identity no longer matches is rejected without touching any
// resource, so an expired delete can never damage a newer attempt; a UID with
// no surviving ownership evidence is idempotently absent, while a surviving
// legacy slot-only binding is fenced against the request and released by its
// owner instead of being left behind.
func (r *BackendRuntime) DeleteSandbox(ctx context.Context, identity fastletapi.SandboxIdentity) error {
	if identity.SandboxUID == "" {
		return fmt.Errorf("%w: sandbox UID is required", runtimecontract.ErrInvalidConfig)
	}
	if err := r.validatePodScope(identity); err != nil {
		return err
	}
	release, err := r.lifecycleLocks.acquire(ctx, identity.SandboxUID)
	if err != nil {
		return err
	}
	defer release()

	lease, hasGPULease, err := r.lookupGPULease(identity.SandboxUID)
	if err != nil {
		return err
	}
	if hasGPULease && lease.Owner.FastletPodUID != r.fastletPodUID {
		// A failed Create can retry cleanup before it can retry admission.
		// Reconcile the old lease without ever deleting the foreign runtime.
		return r.releaseGPULease(ctx, lease)
	}
	if hasGPULease && !lease.MatchesOwner(identity) {
		if err := r.reclaimEarlierLocalGPULease(ctx, lease, identity); err != nil {
			return err
		}
		hasGPULease = false
	}

	current, currentIsGPU, err := r.lookupOwnedIdentity(ctx, identity.SandboxUID)
	if err != nil {
		return err
	}
	slot, hasSlot := r.lookupNetworkSlot(identity.SandboxUID)
	if current == nil && !hasSlot && !hasGPULease {
		return nil
	}
	if current != nil {
		ownedIdentity := *current
		isGPU := hasGPULease || currentIsGPU
		if !isGPU {
			runtimecontract.NormalizeLegacyIdentity(&ownedIdentity)
		}
		podMismatch := isGPU && (ownedIdentity.FastletPodUID == "" || ownedIdentity.FastletPodUID != r.fastletPodUID)
		if podMismatch || !runtimecontract.SameRuntimeIdentity(ownedIdentity, identity) {
			err := fmt.Errorf("%w: delete target %s does not match durable attempt", ErrIdentityMismatch, identity.SandboxUID)
			logIdentityRejection(ctx, err, "rejected expired Sandbox delete: durable attempt does not match the requested identity",
				identity, ownedIdentity)
			return err
		}
	}
	// The fence must cover every durable owner record: a bound slot whose
	// owner records a different attempt must never be released here, so the
	// teardown scope cannot drift onto another attempt's slot. A Destroying
	// slot is invisible to Lookup and converges by its recorded owner.
	if hasSlot && !r.slotOwnerMatchesIdentity(slot.Owner, identity) {
		err := fmt.Errorf("%w: delete target %s does not own bound network slot %s", ErrIdentityMismatch, identity.SandboxUID, slot.ID)
		logIdentityRejection(ctx, err, "rejected Sandbox delete: bound network slot belongs to another attempt",
			identity, identityFromOwner(slot.Owner, r.fastletPodUID), "slotID", slot.ID)
		return err
	}
	return r.deleteSandboxLocked(ctx, identity.SandboxUID)
}

// Recover reconciles the Pod-scoped inventory after a Fastlet restart. It is
// double-gated: the independent health probe must report ready, and both the
// containerd inventory and the owner anchor evidence must load completely,
// before any destructive slot reconciliation runs. Anchors whose container is
// confirmed gone hand RetireOwner the attempt so Action retirement completes
// before their resources are released; a retirement failure keeps those
// resources and the anchor intact for retry. The returned projection is the
// re-read live inventory, marked Recovered.
func (r *BackendRuntime) Recover(ctx context.Context, retireOwner runtimecontract.RetireOwner) ([]*runtimecontract.Sandbox, error) {
	logger := klog.FromContext(ctx)
	if r.probe == nil {
		err := fmt.Errorf("%w: no independent runtime health probe is configured", runtimecontract.ErrRuntimeCapabilityUnavailable)
		logger.Error(err, "blocked Sandbox recovery: runtime health probe is not configured")
		return nil, err
	}
	if report := r.probe(ctx); !report.Ready() {
		err := fmt.Errorf("%w: runtime health probe reports %s: %s", runtimecontract.ErrRuntimeCapabilityUnavailable, report.Reason, report.Message)
		logger.Error(err, "blocked Sandbox recovery on an unhealthy runtime probe",
			"state", report.State, "reason", report.Reason, "profileHash", report.ProfileHash)
		return nil, err
	}
	observations, err := r.observeManagedSandboxes(ctx)
	if err != nil {
		err = fmt.Errorf("%w: runtime inventory is incomplete: %w", runtimecontract.ErrRuntimeCapabilityUnavailable, err)
		logger.Error(err, "blocked Sandbox recovery on an incomplete runtime inventory")
		return nil, err
	}
	managed := make([]*SandboxMetadata, 0, len(observations))
	for _, observation := range observations {
		managed = append(managed, observation.metadata)
	}
	if _, err := r.anchorStore().list(); err != nil {
		err = fmt.Errorf("%w: owner anchor evidence is incomplete: %w", runtimecontract.ErrRuntimeCapabilityUnavailable, err)
		logger.Error(err, "blocked Sandbox recovery on incomplete owner anchor evidence")
		return nil, err
	}
	if err := r.recoverRuntimeResources(ctx, managed, retireOwner); err != nil {
		return nil, err
	}
	live, err := r.observeManagedSandboxes(ctx)
	if err != nil {
		return nil, fmt.Errorf("re-read runtime inventory after recovery: %w", err)
	}
	sandboxes := make([]*runtimecontract.Sandbox, 0, len(live))
	for _, observation := range live {
		sandbox := r.projectSandbox(observation.metadata, observation.taskAbsent)
		sandbox.Recovered = true
		sandboxes = append(sandboxes, sandbox)
	}
	logger.Info("runtime recovery converged", "sandboxes", len(sandboxes))
	return sandboxes, nil
}

// GetAccessDescriptor enforces runtime-owned route eligibility for one exact
// Sandbox attempt: the attempt must be observed under the exact identity,
// verified running, and unfenced, and its bound network slot must belong to
// the same attempt. Fastlet revalidates Infra readiness before it publishes
// the route.
func (r *BackendRuntime) GetAccessDescriptor(ctx context.Context, identity fastletapi.SandboxIdentity) (dataplane.AccessDescriptor, error) {
	if identity.SandboxUID == "" {
		return dataplane.AccessDescriptor{}, fmt.Errorf("%w: sandbox UID is required", runtimecontract.ErrInvalidConfig)
	}
	if err := r.validatePodScope(identity); err != nil {
		return dataplane.AccessDescriptor{}, err
	}
	sandbox, err := r.InspectSandbox(ctx, identity)
	if err != nil {
		return dataplane.AccessDescriptor{}, err
	}
	if !sandbox.Observation.VerifiedRunning() || sandbox.RecoveryRequired {
		err := fmt.Errorf("%w: sandbox %s is not route eligible: observation=%s recoveryRequired=%t",
			runtimecontract.ErrRuntimeCapabilityUnavailable, identity.SandboxUID, sandbox.Observation.State, sandbox.RecoveryRequired)
		logIdentityRejection(ctx, err, "rejected route eligibility for a Sandbox that is not verified running",
			identity, sandbox.Config.Identity,
			"observation", sandbox.Observation.State, "recoveryRequired", sandbox.RecoveryRequired)
		return dataplane.AccessDescriptor{}, err
	}
	if r.networkManager == nil {
		return dataplane.AccessDescriptor{}, ErrNetworkUnavailable
	}
	slot, exists := r.networkManager.Lookup(identity.SandboxUID)
	if !exists {
		return dataplane.AccessDescriptor{}, ErrSandboxNotFound
	}
	if !r.slotOwnerMatchesIdentity(slot.Owner, sandbox.Config.Identity) {
		err := fmt.Errorf("%w: bound network slot %s belongs to a different attempt", ErrIdentityMismatch, slot.ID)
		logIdentityRejection(ctx, err, "rejected route eligibility: bound network slot belongs to another attempt",
			identity, sandbox.Config.Identity, "slotID", slot.ID)
		return dataplane.AccessDescriptor{}, err
	}
	if slot.ID != sandbox.Allocation.Network.SlotID {
		err := fmt.Errorf("%w: bound network slot %s does not match the observed allocation slot %q",
			ErrIdentityMismatch, slot.ID, sandbox.Allocation.Network.SlotID)
		logIdentityRejection(ctx, err, "rejected route eligibility: observed allocation does not match the bound slot",
			identity, sandbox.Config.Identity, "slotID", slot.ID)
		return dataplane.AccessDescriptor{}, err
	}
	if err := slot.Access.Validate(); err != nil {
		return dataplane.AccessDescriptor{}, fmt.Errorf("%w: %w", ErrNetworkUnavailable, err)
	}
	return slot.Access, nil
}

// slotOwnerMatchesIdentity checks whether a persisted network slot owner
// belongs to identity. Legacy slots acquired before runtimeInstanceId was
// labeled carry an empty RuntimeInstanceID while durable identities are
// normalized to LegacyRuntimeInstanceID(uid) across the Backend boundary.
func (r *BackendRuntime) slotOwnerMatchesIdentity(slotOwner fastletnetwork.Owner, identity fastletapi.SandboxIdentity) bool {
	expected := r.ownerFromIdentity(identity)
	if slotOwner.Equal(expected) {
		return true
	}
	return slotOwner.RuntimeInstanceID == "" &&
		identity.RuntimeInstanceID == runtimecontract.LegacyRuntimeInstanceID(identity.SandboxUID) &&
		slotOwner.SandboxUID == expected.SandboxUID &&
		slotOwner.InstanceGeneration == expected.InstanceGeneration &&
		slotOwner.AssignmentAttempt == expected.AssignmentAttempt
}

// validatePodScope fences identity-addressed operations to the current Fastlet
// Pod. Both sides are optional so runtimes without a Pod scope keep working.
func (r *BackendRuntime) validatePodScope(identity fastletapi.SandboxIdentity) error {
	if r.fastletPodUID != "" && identity.FastletPodUID != "" && identity.FastletPodUID != r.fastletPodUID {
		return fmt.Errorf("%w: fastletPodUid %q does not match pod %q",
			ErrIdentityMismatch, identity.FastletPodUID, r.fastletPodUID)
	}
	return nil
}

// lookupOwnedIdentity resolves the identity that currently owns the
// UID-keyed resources, preferring the live container over the durable owner
// anchor. A nil identity with a nil error means nothing is owned under this
// UID and the delete is idempotent. Any unreadable evidence fails closed.
// The caller holds the Sandbox UID lifecycle lock.
func (r *BackendRuntime) lookupOwnedIdentity(ctx context.Context, sandboxUID string) (*fastletapi.SandboxIdentity, bool, error) {
	if r.client == nil {
		return nil, false, ErrRuntimeNotInitialized
	}
	live, err := r.loadSandboxMetadata(ctx, sandboxUID)
	if err != nil {
		return nil, false, err
	}
	if live != nil {
		identity := live.Config.Identity
		return &identity, live.Allocation.GPU != nil, nil
	}
	anchor, err := r.anchorStore().load(sandboxUID)
	if err != nil {
		return nil, false, err
	}
	if anchor != nil {
		identity := anchor.Identity
		return &identity, anchor.Allocation.GPU != nil, nil
	}
	return nil, false, nil
}

// logIdentityRejection emits the single structured record for a fencing
// decision: both identities in full plus any requested context, so an
// operator can tell which attempt was protected without enabling debug logs.
func logIdentityRejection(ctx context.Context, err error, message string, requested, current fastletapi.SandboxIdentity, extra ...any) {
	values := append([]any{
		"sandboxUID", requested.SandboxUID,
		"runtimeInstanceID", requested.RuntimeInstanceID,
		"instanceGeneration", requested.InstanceGeneration,
		"attempt", requested.AssignmentAttempt,
		"currentRuntimeInstanceID", current.RuntimeInstanceID,
		"currentInstanceGeneration", current.InstanceGeneration,
		"currentAttempt", current.AssignmentAttempt,
		"currentFastletPodUID", current.FastletPodUID,
	}, extra...)
	klog.FromContext(ctx).Error(err, message, values...)
}

// projectSandbox projects containerd's observation into the runtime-owned
// Sandbox projection. Fastlet-owned bookkeeping (Action bindings,
// accepted/applied generations) is deliberately absent: Fastlet derives it
// from its own admission state, not from the runtime.
func (r *BackendRuntime) projectSandbox(metadata *SandboxMetadata, taskAbsent bool) *runtimecontract.Sandbox {
	config := metadata.Config
	runtimecontract.NormalizeLegacyIdentity(&config.Identity)
	sandbox := &runtimecontract.Sandbox{
		Config:                 config,
		Allocation:             metadata.Allocation,
		Observation:            r.observationFromPhase(metadata.Phase, metadata.RuntimeMessage, taskAbsent),
		RecoveryRequired:       metadata.RecoveryRequired,
		BootRecoveryPending:    metadata.BootRecoveryPending,
		Recovered:              metadata.Recovered,
		ContainerID:            metadata.ContainerID,
		PID:                    metadata.PID,
		CreatedAt:              metadata.CreatedAt,
		UserProcessStartedAt:   metadata.UserProcessStartedAt,
		UserProcessStartSource: metadata.UserProcessStartSource,
	}
	if len(metadata.InfraServices) > 0 {
		sandbox.InfraServices = append([]infracontract.ServiceEndpoint(nil), metadata.InfraServices...)
	}
	if len(metadata.InfraDiagnostics) > 0 {
		sandbox.InfraDiagnostics = append([]infracontract.ComponentDiagnostic(nil), metadata.InfraDiagnostics...)
	}
	return sandbox
}

// observationFromPhase maps the raw containerd task state recorded in
// Metadata.Phase onto the typed observation vocabulary. taskAbsent marks that
// the containerd task object was confirmed missing rather than observed
// stopped: for runtimes with a residual process kind the workload may outlive
// its containerd objects, so absence alone must fence the attempt until node
// cleanup establishes the exit, never confirm it. Ambiguous or unrecognized
// states map to ObservationUnknown with a diagnostic message: they must never
// be reported as verified running, because route publication and cleanup
// decisions hang off this verdict.
func (r *BackendRuntime) observationFromPhase(phase, message string, taskAbsent bool) runtimecontract.RuntimeObservation {
	if phase == gpuFailedPhase {
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationTerminalFailed,
			Message: message,
		}
	}
	if taskAbsent && r.residualProcess != runtimecatalog.ResidualProcessNone {
		return runtimecontract.RuntimeObservation{
			State: runtimecontract.ObservationUnknown,
			Message: fmt.Sprintf("containerd task is absent: the residual %s process may outlive its containerd objects until node cleanup confirms its exit",
				r.residualProcess),
		}
	}
	switch containerd.ProcessStatus(phase) {
	case containerd.Running:
		return runtimecontract.RuntimeObservation{State: runtimecontract.ObservationRunningVerified}
	case containerd.Created:
		return runtimecontract.RuntimeObservation{State: runtimecontract.ObservationStarting}
	case containerd.Stopped:
		return runtimecontract.RuntimeObservation{State: runtimecontract.ObservationExitedConfirmed}
	case containerd.Paused, containerd.Pausing:
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationUnknown,
			Message: fmt.Sprintf("containerd task is %q: exit is not confirmed and serving cannot be verified", phase),
		}
	default:
		return runtimecontract.RuntimeObservation{
			State:   runtimecontract.ObservationUnknown,
			Message: fmt.Sprintf("unrecognized containerd task state %q", phase),
		}
	}
}

// sandboxFromAnchor projects a recovery anchor into the Sandbox handed to
// RetireOwner. The anchor records the attempt identity and its acquired
// allocation but not the desired spec, so retirement decisions must not
// depend on one; the observation carries the confirmed absence the recovery
// path already proved.
func sandboxFromAnchor(anchor *ownerAnchor) *runtimecontract.Sandbox {
	identity := anchor.Identity
	runtimecontract.NormalizeLegacyIdentity(&identity)
	return &runtimecontract.Sandbox{
		Config:      fastletapi.RuntimeSandboxConfig{Identity: identity},
		Allocation:  anchor.Allocation,
		Observation: runtimecontract.RuntimeObservation{State: runtimecontract.ObservationExitedConfirmed, Message: "sandbox container is confirmed absent during recovery"},
		Recovered:   true,
	}
}
