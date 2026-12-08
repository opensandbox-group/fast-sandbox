package containerd

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	runtimeoptions "github.com/containerd/containerd/api/types/runtimeoptions/v1"
	containerd "github.com/containerd/containerd/v2/client"
	"github.com/containerd/containerd/v2/core/containers"
	"github.com/containerd/containerd/v2/core/remotes/docker"
	"github.com/containerd/containerd/v2/core/snapshots"
	"github.com/containerd/containerd/v2/pkg/cio"
	"github.com/containerd/containerd/v2/pkg/namespaces"
	"github.com/containerd/containerd/v2/pkg/oci"
	"github.com/containerd/errdefs"
	"github.com/opencontainers/runtime-spec/specs-go"
	"google.golang.org/grpc"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/klog/v2"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	dataplane "fast-sandbox/internal/dataplane/contract"
	"fast-sandbox/internal/fastlet/infra"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	"fast-sandbox/internal/nodecleanup"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	"fast-sandbox/internal/registryconfig"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

type Driver struct {
	socketPath         string
	client             *containerd.Client
	fastletPodName     string
	fastletPodUID      string
	fastletNamespace   string
	podCgroup          *podcgroup.Layout
	infraMgr           *infra.Manager
	runtimeName        apiv1alpha2.RuntimeName // runtime profile identifier
	runtimeProfileHash string
	config             RuntimeConfig // cached runtime configuration
	networkManager     *fastletnetwork.Manager
	registryProvider   registryconfig.Provider
	residualProcess    runtimecatalog.ResidualProcessKind
	nodeCleanup        nodecleanup.RuntimeProcessCleaner
	// ownerAnchorRoot overrides defaultOwnerAnchorRoot when set.
	ownerAnchorRoot string
	// lifecycleLocks serializes Ensure/Delete/recovery per Sandbox UID; the
	// zero value is ready to use.
	lifecycleLocks sandboxUIDLocks
}

const (
	// defaultOperationTimeout is the timeout for container operations.
	// Set to 120s to accommodate secure runtimes (gVisor, Kata) which may take
	// longer to create/start sandbox containers than standard runc.
	// gVisor in particular can take 60-90 seconds in nested virtualization environments.
	defaultOperationTimeout = 120 * time.Second
	waitStopTimeout         = 10 * time.Second
	// defaultContainerdSocket is the daemon socket used when the caller does
	// not pin one explicitly.
	defaultContainerdSocket = "/run/containerd/containerd.sock"
)

func New(profile runtimecatalog.RuntimeProfile) (*Driver, error) {
	if profile.Containerd == nil {
		return nil, fmt.Errorf("containerd runtime profile %q has no private configuration", profile.Name)
	}
	config := RuntimeConfig{
		Namespace: profile.Containerd.Namespace, Snapshotter: profile.Containerd.Snapshotter,
		Handler: profile.Containerd.Handler, RuntimePath: profile.Containerd.RuntimePath,
		ConfigPath: profile.Containerd.ConfigPath, NeedsTTY: profile.Containerd.NeedsTTY,
		OptionsType: profile.Containerd.OptionsType,
	}
	driver := newWithConfig(profile.Name, profile.ProfileHash, config)
	driver.residualProcess = profile.ResidualProcess
	return driver, nil
}

func newWithConfig(rt apiv1alpha2.RuntimeName, profileHash string, cfg RuntimeConfig) *Driver {
	return &Driver{
		runtimeName:        rt,
		runtimeProfileHash: profileHash,
		config:             cfg,
	}
}

func (r *Driver) Initialize(ctx context.Context, socketPath string) error {
	r.socketPath = socketPath
	if r.socketPath == "" {
		r.socketPath = defaultContainerdSocket
	}
	r.fastletPodName = os.Getenv("POD_NAME")
	r.fastletPodUID = os.Getenv("POD_UID")
	if err := r.preparePodCgroup(); err != nil {
		return err
	}

	klog.InfoS("initializing runtime", "handler", r.config.Handler, "containerdNamespace", r.containerdNamespace())

	client, err := openContainerdClient(r.socketPath, r.containerdNamespace())
	if err != nil {
		return fmt.Errorf("failed to create containerd client: %w", err)
	}

	r.client = client

	return nil
}

// preparePodCgroup discovers the Fastlet Pod cgroup layout unless one was
// injected before, and prepares the runc shim group below the Pod. Sandbox
// cgroup aggregation is disabled outside Kubernetes: without a Pod UID there
// is nothing to discover.
func (r *Driver) preparePodCgroup() error {
	if r.podCgroup != nil {
		return nil
	}
	if r.fastletPodUID == "" {
		klog.InfoS("POD_UID is not set; Sandbox cgroup aggregation is disabled outside Kubernetes")
		return nil
	}
	layout, err := podcgroup.Discover(podcgroup.HostRoot, r.fastletPodUID)
	if err != nil {
		return fmt.Errorf("discover Fastlet Pod cgroup: %w", err)
	}
	r.podCgroup = &layout
	if r.runtimeName == apiv1alpha2.RuntimeContainer {
		if err := layout.EnsureShimGroup(podcgroup.HostRoot); err != nil {
			return fmt.Errorf("prepare Fastlet shim cgroup: %w", err)
		}
	}
	klog.InfoS("discovered Fastlet Pod cgroup", "version", layout.Version, "path", layout.PodPath, "systemd", layout.Systemd)
	return nil
}

// openContainerdClient dials the daemon socket with the driver's daemon
// namespace and the create-path RPC instrumentation.
func openContainerdClient(socketPath, containerdNamespace string) (*containerd.Client, error) {
	return containerd.New(
		socketPath,
		containerd.WithDefaultNamespace(containerdNamespace),
		containerd.WithExtraDialOpts([]grpc.DialOption{
			grpc.WithChainUnaryInterceptor(containerdCreateRPCInterceptor),
		}),
	)
}

func (r *Driver) CreateSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput, allocation fastletapi.RuntimeAllocation) (_ *SandboxMetadata, resultErr error) {
	config := &input.Sandbox
	identity := config.Identity
	spec := config.Desired
	network := allocation.Network
	totalStart := time.Now()
	ctx, finishTotal := startContainerdCreateStage(ctx, string(r.runtimeName), "total")
	defer func() { finishTotal(resultErr) }()
	logger := klog.FromContext(ctx).WithValues("sandboxID", identity.SandboxUID)

	logger.Info("creating sandbox", "image", spec.Image, "runtime", r.config.Handler, "netns", network.NamespacePath)
	ctx, cancel := context.WithTimeout(ctx, defaultOperationTimeout)
	defer cancel()
	ctx = r.withNamespace(ctx)
	ctx = withContainerdCreateRPCMetrics(ctx, string(r.runtimeName))

	pullStart := time.Now()
	imageContext, finishImage := startContainerdCreateStage(ctx, string(r.runtimeName), "image")
	image, err := r.prepareImage(imageContext, spec.Image)
	finishImage(err)
	if err != nil {
		logger.Error(err, "Failed to prepare image")
		return nil, err
	}
	pullDuration := time.Since(pullStart)

	containerID := identity.SandboxUID
	specContext, finishSpec := startContainerdCreateStage(ctx, string(r.runtimeName), "spec")
	specOpts, infraInstance, err := r.prepareSpecOpts(specContext, config, allocation, image)
	finishSpec(err)
	if err != nil {
		return nil, fmt.Errorf("invalid sandbox resource profile: %w", err)
	}
	created := false
	if infraInstance != nil {
		defer func() {
			if !created {
				if removeErr := r.infraMgr.RemoveInstance(config); removeErr != nil {
					logger.V(2).Info("infra instance removal on failed create leaked resources", "err", removeErr)
				}
			}
		}()
	}
	labels := r.prepareLabels(config, allocation)

	createStart := time.Now()

	containerContext, finishContainer := startContainerdCreateStage(ctx, string(r.runtimeName), "container")
	container, err := r.client.NewContainer(
		containerContext,
		containerID,
		instrumentContainerOption(string(r.runtimeName), "container_image_opt", containerd.WithImage(image)),
		instrumentContainerOption(string(r.runtimeName), "container_snapshotter_opt", containerd.WithSnapshotter(r.snapshotter())),
		instrumentContainerOption(string(r.runtimeName), "snapshot_prepare_opt", containerd.WithNewSnapshot(snapShotName(containerID), image)),
		instrumentContainerOption(string(r.runtimeName), "container_runtime_opt", containerd.WithRuntime(r.config.Handler, r.getRuntimeOptions())),
		instrumentContainerOption(string(r.runtimeName), "spec_generate_opt", containerd.WithNewSpec(specOpts...)),
		instrumentContainerOption(string(r.runtimeName), "container_labels_opt", containerd.WithContainerLabels(labels)),
	)
	finishContainer(err)
	if err != nil {
		logger.Error(err, "Failed to create container object")
		return nil, fmt.Errorf("failed to create container: %w", err)
	}
	createDuration := time.Since(createStart)

	logStarted := time.Now()
	_, finishLog := startContainerdCreateStage(ctx, string(r.runtimeName), "log")
	logDir := "/var/log/fast-sandbox"
	if err := os.MkdirAll(logDir, 0755); err != nil {
		finishLog(err)
		return nil, fmt.Errorf("failed to create log dir: %w", err)
	}
	logPath := filepath.Join(logDir, fmt.Sprintf("%s.log", containerID))

	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		finishLog(err)
		return nil, fmt.Errorf("failed to open log file: %w", err)
	}
	finishLog(nil)
	logDuration := time.Since(logStarted)

	var cioOpts []cio.Opt
	if r.config.NeedsTTY {
		cioOpts = append(cioOpts, cio.WithTerminal)
	}
	cioOpts = append(cioOpts, cio.WithStreams(nil, logFile, logFile))

	var taskOpts []containerd.NewTaskOpts
	if r.config.RuntimePath != "" {
		taskOpts = append(taskOpts, containerd.WithRuntimePath(r.config.RuntimePath))
	}
	// WithShimCgroup mutates the runc-v2 task options and therefore is only
	// valid for the built-in runc profile. Other shims still place their main
	// workload/VMM through the OCI cgroupsPath below the Fastlet Pod.
	if r.podCgroup != nil && r.runtimeName == apiv1alpha2.RuntimeContainer {
		taskOpts = append(taskOpts, containerd.WithShimCgroup(r.podCgroup.ShimPath()))
	}

	taskCreateStarted := time.Now()
	taskContext, finishTaskCreate := startContainerdCreateStage(ctx, string(r.runtimeName), "task_create")
	ioCreator := cio.NewCreator(cioOpts...)
	instrumentedIOCreator := func(id string) (cio.IO, error) {
		_, finishIO := startContainerdCreateStage(taskContext, string(r.runtimeName), "task_io")
		taskIO, createErr := ioCreator(id)
		finishIO(createErr)
		return taskIO, createErr
	}
	task, err := container.NewTask(taskContext, instrumentedIOCreator, taskOpts...)
	finishTaskCreate(err)
	if err != nil {
		logger.Error(err, "Failed to create containerd task", "logPath", logPath)
		logFile.Close()
		if deleteErr := container.Delete(ctx, containerd.WithSnapshotCleanup); deleteErr != nil {
			logger.V(2).Info("container cleanup on failed task create leaked resources", "err", deleteErr)
		}
		return nil, fmt.Errorf("failed to create task: %w", err)
	}
	taskCreateDuration := time.Since(taskCreateStarted)

	taskStartStarted := time.Now()
	taskStartContext, finishTaskStart := startContainerdCreateStage(ctx, string(r.runtimeName), "task_start")
	err = task.Start(taskStartContext)
	finishTaskStart(err)
	if err != nil {
		logger.Error(err, "Failed to start containerd task")
		if _, deleteErr := task.Delete(ctx, containerd.WithProcessKill); deleteErr != nil {
			logger.V(2).Info("task cleanup on failed start leaked resources", "err", deleteErr)
		}
		if deleteErr := container.Delete(ctx, containerd.WithSnapshotCleanup); deleteErr != nil {
			logger.V(2).Info("container cleanup on failed start leaked resources", "err", deleteErr)
		}
		return nil, fmt.Errorf("failed to start task: %w", err)
	}
	userProcessStartedAt, userProcessStartSource := userProcessStartAfterTaskStart(infraInstance, time.Now())
	taskStartDuration := time.Since(taskStartStarted)

	totalDuration := time.Since(totalStart)

	// One structured summary replaces per-stage narration; failed stages are
	// reported by their own error logs.
	logger.Info("sandbox created",
		"pid", task.Pid(),
		"totalMs", totalDuration.Milliseconds(),
		"pullMs", pullDuration.Milliseconds(),
		"createMs", createDuration.Milliseconds(),
		"logMs", logDuration.Milliseconds(),
		"taskCreateMs", taskCreateDuration.Milliseconds(),
		"taskStartMs", taskStartDuration.Milliseconds(),
	)

	metadata := &SandboxMetadata{
		Config:                 *config,
		Allocation:             allocation,
		ContainerID:            containerID,
		Phase:                  "running",
		CreatedAt:              time.Now().Unix(),
		PID:                    int(task.Pid()),
		UserProcessStartedAt:   userProcessStartedAt,
		UserProcessStartSource: userProcessStartSource,
	}
	if infraInstance != nil {
		metadata.InfraServices = append([]infra.ServiceEndpoint(nil), infraInstance.Services...)
	}
	created = true
	logger.Info("sandbox created successfully", "pid", task.Pid())
	return metadata, nil
}

// EnsureSandbox is idempotent for a Sandbox runtime identity. It returns the
// existing managed runtime when a retry observes an already-created Sandbox.
// A failed observation of the existing runtime propagates: only a confirmed
// ErrSandboxNotFound falls through to acquisition and creation. Replacement
// and creation serialize against DeleteSandbox through the per-UID lifecycle
// lock, and the new attempt's owner anchor is committed before any external
// side effect so a crash at any point stays trackable and recoverable.
func (r *Driver) EnsureSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*SandboxMetadata, error) {
	if input == nil {
		return nil, fmt.Errorf("%w: Sandbox input is required", runtimecontract.ErrInvalidConfig)
	}
	config := &input.Sandbox
	identity := config.Identity
	releaseLifecycle, err := r.lifecycleLocks.acquire(ctx, identity.SandboxUID)
	if err != nil {
		return nil, err
	}
	defer releaseLifecycle()

	inspectContext, finishInspect := startContainerdCreateStage(ctx, string(r.runtimeName), "inspect_existing")
	existing, err := r.InspectSandbox(inspectContext, identity.SandboxUID)
	inspectErr := err
	if errors.Is(err, ErrSandboxNotFound) {
		inspectErr = nil
	}
	finishInspect(inspectErr)
	if err == nil {
		existingIdentity := existing.Config.Identity
		runtimecontract.NormalizeLegacyIdentity(&existingIdentity)
		if runtimecontract.SameRuntimeIdentity(existingIdentity, identity) {
			if err := validateExistingRuntimeProfile(existing, config); err != nil {
				return nil, err
			}
			if err := r.ensureOwnerAnchor(existing); err != nil {
				return nil, err
			}
			existing.UserProcessStartSource = fastletapi.UserProcessStartExistingRuntime
			return existing, nil
		}
		klog.FromContext(ctx).Info("replacing stale Sandbox runtime owned by a previous instance",
			"sandboxUID", identity.SandboxUID,
			"existingFastletPodUID", existing.Config.Identity.FastletPodUID,
			"requestedFastletPodUID", identity.FastletPodUID,
			"existingInstanceGeneration", existing.Config.Identity.InstanceGeneration,
			"existingAssignmentAttempt", existing.Config.Identity.AssignmentAttempt,
			"requestedInstanceGeneration", identity.InstanceGeneration,
			"requestedAssignmentAttempt", identity.AssignmentAttempt)
		if err := r.deleteSandboxLocked(ctx, identity.SandboxUID); err != nil {
			return nil, fmt.Errorf("replace stale Sandbox runtime: %w", err)
		}
		err = ErrSandboxNotFound
	}
	if !errors.Is(err, ErrSandboxNotFound) {
		return nil, err
	}
	return r.createAnchoredSandbox(ctx, input)
}

// createAnchoredSandbox acquires the network slot and creates the container
// only after the owner anchor is durably committed. The caller holds the
// Sandbox UID lifecycle lock. Every failure after the anchor was written
// converges through the shared teardown so no acquired resource outlives an
// untracked owner.
func (r *Driver) createAnchoredSandbox(ctx context.Context, input *fastletapi.EnsureSandboxInput) (*SandboxMetadata, error) {
	config := &input.Sandbox
	identity := config.Identity
	store := r.anchorStore()
	// A retained anchor records an unfinished teardown of this UID (an
	// interrupted delete or a failed create whose cleanup did not converge).
	// It must complete before new ownership is committed: otherwise a
	// same-attempt retry would create over uncleared residual state, and a
	// newer-attempt retry would erase the pending-teardown record on the
	// owner conflict it is about to hit. A convergence failure keeps the
	// record and fails the create.
	if err := r.convergeRetainedAnchorLocked(ctx, identity.SandboxUID); err != nil {
		return nil, err
	}
	// The Creating anchor precedes slot acquisition: acquiring a slot is the
	// first external side effect, and a crash after it must still record the
	// owner of the bound slot.
	if err := store.save(&ownerAnchor{Version: ownerAnchorVersion, Phase: ownerAnchorPhaseCreating, Identity: identity}); err != nil {
		return nil, fmt.Errorf("persist owner anchor before resource acquisition: %w", err)
	}

	var allocation fastletapi.RuntimeAllocation
	var owner fastletnetwork.Owner
	if r.networkManager != nil {
		owner = r.networkOwner(config)
		networkContext, finishNetwork := startContainerdCreateStage(ctx, string(r.runtimeName), "network_acquire")
		slot, acquireErr := r.networkManager.Acquire(networkContext, owner)
		finishNetwork(acquireErr)
		if acquireErr != nil {
			return nil, errors.Join(
				fmt.Errorf("%w: %w", ErrNetworkUnavailable, acquireErr),
				r.removeOwnerAnchorBestEffort(identity.SandboxUID),
			)
		}
		allocation = allocationFromSlot(slot)
	}
	if err := store.save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive,
		Identity: identity, Allocation: allocation,
	}); err != nil {
		teardownErr := r.teardownSandboxLocked(ctx, &sandboxTeardown{sandboxID: identity.SandboxUID, owner: owner})
		return nil, errors.Join(fmt.Errorf("persist owner anchor after slot acquisition: %w", err), teardownErr)
	}

	metadata, createErr := r.CreateSandbox(ctx, input, allocation)
	if createErr != nil {
		teardownErr := r.teardownSandboxLocked(ctx, &sandboxTeardown{
			sandboxID: identity.SandboxUID, anchor: &ownerAnchor{Identity: identity}, owner: owner,
		})
		return nil, errors.Join(createErr, teardownErr)
	}
	return metadata, nil
}

// ensureOwnerAnchor aligns the durable owner anchor with an already-created
// Sandbox. Runtimes created before anchors existed get one backfilled so the
// next teardown stays trackable after a crash. A pending Deleting anchor for
// the live attempt is never revived: the teardown it records must converge
// through the delete path first.
func (r *Driver) ensureOwnerAnchor(existing *SandboxMetadata) error {
	identity := existing.Config.Identity
	store := r.anchorStore()
	anchor, err := store.load(identity.SandboxUID)
	if err != nil {
		return err
	}
	if anchor != nil && anchor.Phase == ownerAnchorPhaseDeleting && sameAnchorAttempt(anchor.Identity, identity) {
		return fmt.Errorf("sandbox %q has a pending teardown owner anchor; the recorded delete must converge first", identity.SandboxUID)
	}
	if anchor != nil && anchor.Phase == ownerAnchorPhaseActive &&
		sameAnchorAttempt(anchor.Identity, identity) && anchor.Allocation == existing.Allocation {
		return nil
	}
	if err := store.save(&ownerAnchor{
		Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive,
		Identity: identity, Allocation: existing.Allocation,
	}); err != nil {
		return fmt.Errorf("persist owner anchor for sandbox %q: %w", identity.SandboxUID, err)
	}
	return nil
}

func (r *Driver) removeOwnerAnchorBestEffort(sandboxUID string) error {
	if err := r.anchorStore().remove(sandboxUID); err != nil {
		return fmt.Errorf("remove owner anchor for sandbox %q: %w", sandboxUID, err)
	}
	return nil
}

// convergeRetainedAnchorLocked finishes the teardown recorded by a retained
// anchor before the create path commits new ownership. The caller holds the
// UID lifecycle lock and has already observed that no container lives under
// this UID, so the per-UID cleanup cannot touch a surviving attempt.
func (r *Driver) convergeRetainedAnchorLocked(ctx context.Context, sandboxUID string) error {
	anchor, err := r.anchorStore().load(sandboxUID)
	if err != nil || anchor == nil {
		return err
	}
	scope := &sandboxTeardown{sandboxID: sandboxUID, anchor: anchor}
	if slot, hasSlot := r.lookupNetworkSlot(sandboxUID); hasSlot {
		scope.owner = slot.Owner
	} else {
		scope.owner = r.ownerFromIdentity(anchor.Identity)
	}
	if err := r.teardownSandboxLocked(ctx, scope); err != nil {
		return fmt.Errorf("converge retained teardown of sandbox %q: %w", sandboxUID, err)
	}
	return nil
}

func userProcessStartAfterTaskStart(instance *infra.PreparedInstance, observedAt time.Time) (time.Time, fastletapi.UserProcessStartSource) {
	if instance != nil && instance.WrapperRequired {
		return time.Time{}, fastletapi.UserProcessStartSandboxInitUnreported
	}
	return observedAt, fastletapi.UserProcessStartRuntimeDirect
}

func validateExistingRuntimeProfile(existing *SandboxMetadata, requested *fastletapi.RuntimeSandboxConfig) error {
	return runtimecontract.ValidateProfile(existing, requested)
}

func (r *Driver) prepareImage(ctx context.Context, imageName string) (containerd.Image, error) {
	image, err := r.client.GetImage(ctx, imageName)
	if err != nil {
		image, err = r.pullImage(ctx, imageName)
		if err != nil {
			return nil, err
		}
		return image, nil
	}
	unpacked, err := image.IsUnpacked(ctx, r.snapshotter())
	if err != nil {
		return nil, fmt.Errorf("inspect image %q in snapshotter %q: %w", imageName, r.snapshotter(), err)
	}
	if !unpacked {
		if err := image.Unpack(ctx, r.snapshotter()); err != nil {
			return nil, fmt.Errorf("unpack image %q in snapshotter %q: %w", imageName, r.snapshotter(), err)
		}
	}
	return image, nil
}

func (r *Driver) SetRegistryProvider(provider registryconfig.Provider) {
	r.registryProvider = provider
}

func (r *Driver) pullImage(ctx context.Context, imageName string) (containerd.Image, error) {
	options := []containerd.RemoteOpt{containerd.WithPullUnpack, containerd.WithPullSnapshotter(r.snapshotter())}
	if r.registryProvider != nil {
		credential, found, err := r.registryProvider.Credentials(imageName)
		if err != nil {
			return nil, err
		}
		if found {
			secret := credential.Password
			if credential.IdentityToken != "" {
				secret = credential.IdentityToken
			}
			resolver := docker.NewResolver(docker.ResolverOptions{
				Credentials: func(string) (string, string, error) {
					return credential.Username, secret, nil
				},
			})
			options = append(options, containerd.WithResolver(resolver))
		}
	}
	return r.client.Pull(ctx, imageName, options...)
}

func (r *Driver) prepareSpecOpts(ctx context.Context, config *fastletapi.RuntimeSandboxConfig, allocation fastletapi.RuntimeAllocation, image containerd.Image) ([]oci.SpecOpts, *infra.PreparedInstance, error) {
	spec := &config.Desired
	network := allocation.Network
	originalArgs := append(spec.Command, spec.Args...)

	var mounts []specs.Mount
	var infraInstance *infra.PreparedInstance
	if r.infraMgr != nil {
		prepared, err := r.infraMgr.PrepareInstance(ctx, config)
		if err != nil {
			return nil, nil, fmt.Errorf("prepare Infra Component instance: %w", err)
		}
		infraInstance = &prepared
		for _, mount := range prepared.Mounts {
			mounts = append(mounts, specs.Mount{Source: mount.Source, Destination: mount.Destination, Type: "bind", Options: append([]string(nil), mount.Options...)})
		}
	}

	specOpts := []oci.SpecOpts{
		oci.WithImageConfig(image),
		oci.WithEnv(envMapToSlice(spec.Env)),
	}
	if len(originalArgs) > 0 {
		specOpts = append(specOpts, oci.WithProcessArgs(originalArgs...))
	}
	resourceOpts, err := sandboxResourceSpecOpts(&config.Limits)
	if err != nil {
		return nil, nil, err
	}
	specOpts = append(specOpts, resourceOpts...)
	if r.podCgroup != nil {
		cgroupOpt, err := r.sandboxCgroupSpecOpt(config.Identity.SandboxUID)
		if err != nil {
			return nil, nil, fmt.Errorf("derive Sandbox cgroup path: %w", err)
		}
		specOpts = append(specOpts, cgroupOpt)
	}

	if r.config.NeedsTTY {
		specOpts = append(specOpts, oci.WithTTY)
	}

	if spec.WorkingDir != "" {
		specOpts = append(specOpts, oci.WithProcessCwd(spec.WorkingDir))
	}

	if network.DNSPath != "" {
		mounts = append(mounts, specs.Mount{
			Source: network.DNSPath, Destination: "/etc/resolv.conf", Type: "bind",
			Options: []string{"ro", "rbind", "nosuid", "nodev", "noexec"},
		})
	}
	if len(mounts) > 0 {
		specOpts = append(specOpts, oci.WithMounts(mounts))
	}
	if infraInstance != nil && infraInstance.WrapperRequired {
		specOpts = append(specOpts, withSandboxInit())
	}

	networkNamespace := specs.LinuxNamespace{Type: specs.NetworkNamespace, Path: network.NamespacePath}
	specOpts = append(specOpts, oci.WithLinuxNamespace(networkNamespace))

	return specOpts, infraInstance, nil
}

func (r *Driver) sandboxCgroupSpecOpt(sandboxID string) (oci.SpecOpts, error) {
	if r.podCgroup == nil {
		return nil, errors.New("Fastlet Pod cgroup is not initialized")
	}
	path, err := r.podCgroup.SandboxPath(sandboxID)
	if r.runtimeName == apiv1alpha2.RuntimeContainer || r.runtimeName == apiv1alpha2.RuntimeGVisor {
		path, err = r.podCgroup.SandboxSystemdPath(sandboxID)
	}
	if err != nil {
		return nil, err
	}
	return oci.WithCgroup(path), nil
}

func withSandboxInit() oci.SpecOpts {
	return func(_ context.Context, _ oci.Client, _ *containers.Container, spec *oci.Spec) error {
		if spec.Process == nil || len(spec.Process.Args) == 0 || spec.Process.Args[0] == "" {
			return errors.New("user image has no entrypoint for sandbox-init to supervise")
		}
		original := append([]string(nil), spec.Process.Args...)
		originalUser := spec.Process.User
		wrapper := []string{
			infra.SandboxInitContainerPath, "--config", infra.InstanceConfigPath,
			"--user-uid", strconv.FormatUint(uint64(originalUser.UID), 10),
			"--user-gid", strconv.FormatUint(uint64(originalUser.GID), 10),
		}
		if len(originalUser.AdditionalGids) > 0 {
			groups := make([]string, len(originalUser.AdditionalGids))
			for index, group := range originalUser.AdditionalGids {
				groups[index] = strconv.FormatUint(uint64(group), 10)
			}
			wrapper = append(wrapper, "--user-additional-gids", strings.Join(groups, ","))
		}
		wrapper = append(wrapper, "--")
		spec.Process.Args = append(wrapper, original...)
		// The supervisor must read the root-only per-instance configuration.
		// It restores originalUser only on the user child process.
		spec.Process.User = specs.User{}
		return nil
	}
}

func sandboxResourceSpecOpts(config *fastletapi.SandboxRuntimeLimits) ([]oci.SpecOpts, error) {
	var opts []oci.SpecOpts
	if config.CPU != "" {
		cpu, err := resource.ParseQuantity(config.CPU)
		if err != nil {
			return nil, fmt.Errorf("cpu %q: %w", config.CPU, err)
		}
		if cpu.Sign() <= 0 {
			return nil, fmt.Errorf("cpu must be greater than zero")
		}
		const period uint64 = 100000
		quota := cpu.MilliValue() * int64(period) / 1000
		if quota < 1000 {
			quota = 1000
		}
		opts = append(opts, oci.WithCPUCFS(quota, period))
	}
	if config.Memory != "" {
		memory, err := resource.ParseQuantity(config.Memory)
		if err != nil {
			return nil, fmt.Errorf("memory %q: %w", config.Memory, err)
		}
		if memory.Sign() <= 0 {
			return nil, fmt.Errorf("memory must be greater than zero")
		}
		opts = append(opts, oci.WithMemoryLimit(uint64(memory.Value())))
	}
	if config.PIDs > 0 {
		opts = append(opts, oci.WithPidsLimit(config.PIDs))
	}
	return opts, nil
}

func (r *Driver) getRuntimeOptions() *runtimeoptions.Options {
	// If OptionsType is set, include TypeUrl (required for gVisor)
	if r.config.OptionsType != "" {
		return &runtimeoptions.Options{
			TypeUrl:    r.config.OptionsType,
			ConfigPath: r.config.ConfigPath,
		}
	}

	if r.config.ConfigPath != "" {
		return &runtimeoptions.Options{
			ConfigPath: r.config.ConfigPath,
		}
	}

	return nil
}

func (r *Driver) prepareLabels(config *fastletapi.RuntimeSandboxConfig, allocation fastletapi.RuntimeAllocation) map[string]string {
	identity := config.Identity
	spec := config.Desired
	limits := config.Limits
	network := allocation.Network
	routeGeneration := identity.RouteGeneration
	if routeGeneration <= 0 {
		routeGeneration = 1
	}
	labels := map[string]string{
		"fast-sandbox.io/managed":               "true",
		"fast-sandbox.io/fastlet-name":          r.fastletPodName,
		"fast-sandbox.io/fastlet-uid":           r.fastletPodUID,
		"fast-sandbox.io/namespace":             r.fastletNamespace,
		"fast-sandbox.io/id":                    identity.SandboxUID,
		"fast-sandbox.io/sandbox-namespace":     identity.Namespace,
		"fast-sandbox.io/sandbox-name":          identity.Name,
		"fast-sandbox.io/runtime-profile-hash":  spec.RuntimeProfileHash,
		"fast-sandbox.io/resource-profile-hash": spec.ResourceProfileHash,
		"fast-sandbox.io/infra-revision":        spec.InfraRevision,
		"fast-sandbox.io/resource-cpu":          limits.CPU,
		"fast-sandbox.io/resource-memory":       limits.Memory,
		"fast-sandbox.io/resource-pids":         strconv.FormatInt(limits.PIDs, 10),
		"fast-sandbox.io/instance-generation":   strconv.FormatInt(identity.InstanceGeneration, 10),
		"fast-sandbox.io/runtime-instance-id":   identity.RuntimeInstanceID,
		"fast-sandbox.io/assignment-attempt":    strconv.FormatInt(identity.AssignmentAttempt, 10),
		"fast-sandbox.io/route-generation":      strconv.FormatInt(routeGeneration, 10),
		"fast-sandbox.io/network-slot-id":       network.SlotID,
		"fast-sandbox.io/network-netns-path":    network.NamespacePath,
		"fast-sandbox.io/network-ip":            network.IP,
		"fast-sandbox.io/network-gateway":       network.Gateway,
		"fast-sandbox.io/network-dns-path":      network.DNSPath,
	}
	if network.PrivateCIDR != "" {
		labels["fast-sandbox.io/network-private-cidr"] = network.PrivateCIDR
	}
	if network.HostVeth != "" {
		labels["fast-sandbox.io/network-host-veth"] = network.HostVeth
	}
	return labels
}

func (r *Driver) SetNetworkManager(manager *fastletnetwork.Manager) {
	r.networkManager = manager
}

func (r *Driver) SetInfraManager(manager *infra.Manager) {
	r.infraMgr = manager
}

func (r *Driver) SetNamespace(ns string) {
	r.fastletNamespace = ns
}

func (r *Driver) SetNodeCleanupClient(client nodecleanup.RuntimeProcessCleaner) {
	r.nodeCleanup = client
}

// SetOwnerAnchorRoot overrides the durable owner anchor directory. It must be
// a host-backed directory writable by the Fastlet Pod; tests inject temporary
// directories.
func (r *Driver) SetOwnerAnchorRoot(root string) {
	r.ownerAnchorRoot = root
}

func (r *Driver) anchorStore() *ownerAnchorStore {
	root := r.ownerAnchorRoot
	if root == "" {
		root = defaultOwnerAnchorRoot
	}
	return &ownerAnchorStore{root: root, fastletPodUID: r.fastletPodUID}
}

// ownerFromIdentity rebuilds the fenced slot owner of a recorded attempt. It
// reuses networkOwner so anchor-derived and acquire-derived owners normalize
// legacy zero counters identically.
func (r *Driver) ownerFromIdentity(identity fastletapi.SandboxIdentity) fastletnetwork.Owner {
	return r.networkOwner(&fastletapi.RuntimeSandboxConfig{Identity: identity})
}

func (r *Driver) lookupNetworkSlot(sandboxUID string) (*fastletnetwork.Slot, bool) {
	if r.networkManager == nil {
		return nil, false
	}
	return r.networkManager.Lookup(sandboxUID)
}

// loadSandboxMetadata observes the container labels of a Sandbox without
// touching its task. Only a confirmed NotFound reports absence; any other
// failure is an error so ownership decisions are never made on partial state.
func (r *Driver) loadSandboxMetadata(ctx context.Context, sandboxID string) (*SandboxMetadata, error) {
	ctx = r.withNamespace(ctx)
	container, err := r.client.LoadContainer(ctx, sandboxID)
	if err != nil {
		if errdefs.IsNotFound(err) {
			return nil, nil //nolint:nilnil // a confirmed NotFound reports absence, not an observation failure
		}
		return nil, fmt.Errorf("load sandbox container %q: %w", sandboxID, err)
	}
	info, err := container.Info(ctx)
	if err != nil {
		if errdefs.IsNotFound(err) {
			return nil, nil //nolint:nilnil // the container was deleted between load and metadata read
		}
		return nil, fmt.Errorf("read sandbox container %q metadata: %w", sandboxID, err)
	}
	return sandboxMetadataFromInfo(sandboxID, info), nil
}

func (r *Driver) ensureResidualProcessAbsent(ctx context.Context, sandboxID string) error {
	if r.residualProcess == runtimecatalog.ResidualProcessNone {
		return nil
	}
	if r.nodeCleanup == nil {
		return fmt.Errorf("verify %s residual process cleanup for sandbox %q: node cleanup client is not configured", r.residualProcess, sandboxID)
	}
	if err := r.nodeCleanup.EnsureRuntimeProcessesAbsent(ctx, r.residualProcess, sandboxID); err != nil {
		return fmt.Errorf("verify %s residual process cleanup for sandbox %q: %w", r.residualProcess, sandboxID, err)
	}
	return nil
}

// inspectSandboxByID observes one Sandbox by its containerd container ID. It
// returns the durable metadata plus the task-absence fact the Backend
// projection needs: for runtimes with a residual process kind, a missing task
// does not confirm the runtime exit.
func (r *Driver) inspectSandboxByID(ctx context.Context, sandboxID string) (*SandboxMetadata, bool, error) {
	if r.client == nil {
		return nil, false, ErrRuntimeNotInitialized
	}
	ctx = r.withNamespace(ctx)
	container, err := r.client.LoadContainer(ctx, sandboxID)
	if err != nil {
		if errdefs.IsNotFound(err) {
			return nil, false, fmt.Errorf("%w: %w", ErrSandboxNotFound, err)
		}
		// A transient observation failure does not prove absence: callers must
		// not rebuild a sandbox on top of a container that cannot be read.
		return nil, false, fmt.Errorf("load sandbox container %q: %w", sandboxID, err)
	}
	info, err := container.Info(ctx)
	if err != nil {
		if errdefs.IsNotFound(err) {
			return nil, false, fmt.Errorf("%w: %w", ErrSandboxNotFound, err)
		}
		return nil, false, fmt.Errorf("read sandbox container %q metadata: %w", sandboxID, err)
	}
	return inspectSandboxContainer(ctx, container, info)
}

func (r *Driver) InspectSandbox(ctx context.Context, sandboxID string) (*SandboxMetadata, error) {
	// The legacy face keeps the raw task status in Phase and drops the
	// task-absence fact: Fastlet's status projection keys its exited detection
	// off that raw value.
	metadata, _, err := r.inspectSandboxByID(ctx, sandboxID)
	return metadata, err
}

// inspectSandboxContainer maps container metadata into durable sandbox
// metadata and observes the task. It reports whether the containerd task was
// confirmed absent rather than observed stopped: only that fact lets the
// Backend projection fence residual runtimes whose workload may outlive its
// containerd objects. Any failed task observation is an error so callers
// never mistake an unreadable live sandbox for an exited one.
func inspectSandboxContainer(ctx context.Context, container containerd.Container, info containers.Container) (*SandboxMetadata, bool, error) {
	metadata := sandboxMetadataFromInfo(container.ID(), info)
	task, err := container.Task(ctx, nil)
	if err != nil {
		if errdefs.IsNotFound(err) {
			return metadata, true, nil
		}
		return nil, false, fmt.Errorf("load task for sandbox %q: %w", container.ID(), err)
	}
	metadata.PID = int(task.Pid())
	status, err := task.Status(ctx)
	if err != nil {
		if errdefs.IsNotFound(err) {
			// The task was reaped between loading and reading its status.
			metadata.PID = 0
			return metadata, true, nil
		}
		return nil, false, fmt.Errorf("observe task status for sandbox %q: %w", container.ID(), err)
	}
	metadata.Phase = string(status.Status)
	return metadata, false, nil
}

func sandboxMetadataFromInfo(sandboxID string, info containers.Container) *SandboxMetadata {
	metadata := &SandboxMetadata{
		Config: fastletapi.RuntimeSandboxConfig{
			Desired: fastletapi.SandboxDesiredSpec{
				Image:               info.Image,
				RuntimeProfileHash:  info.Labels["fast-sandbox.io/runtime-profile-hash"],
				ResourceProfileHash: info.Labels["fast-sandbox.io/resource-profile-hash"],
				InfraRevision:       info.Labels["fast-sandbox.io/infra-revision"],
			},
			Limits: fastletapi.SandboxRuntimeLimits{
				CPU: info.Labels["fast-sandbox.io/resource-cpu"], Memory: info.Labels["fast-sandbox.io/resource-memory"],
			},
			Identity: fastletapi.SandboxIdentity{
				SandboxUID: sandboxID, Namespace: info.Labels["fast-sandbox.io/sandbox-namespace"],
				Name: info.Labels["fast-sandbox.io/sandbox-name"], FastletPodUID: info.Labels["fast-sandbox.io/fastlet-uid"],
				RuntimeInstanceID: info.Labels["fast-sandbox.io/runtime-instance-id"],
			},
		},
		Allocation: fastletapi.RuntimeAllocation{Network: fastletapi.NetworkAllocation{
			SlotID: info.Labels["fast-sandbox.io/network-slot-id"], NamespacePath: info.Labels["fast-sandbox.io/network-netns-path"],
			IP: info.Labels["fast-sandbox.io/network-ip"], Gateway: info.Labels["fast-sandbox.io/network-gateway"],
			DNSPath: info.Labels["fast-sandbox.io/network-dns-path"], PrivateCIDR: info.Labels["fast-sandbox.io/network-private-cidr"],
			HostVeth: info.Labels["fast-sandbox.io/network-host-veth"],
		}},
		ContainerID: sandboxID,
		CreatedAt:   info.CreatedAt.Unix(),
		Phase:       "stopped",
	}
	metadata.Config.Limits.PIDs, _ = strconv.ParseInt(info.Labels["fast-sandbox.io/resource-pids"], 10, 64)
	metadata.Config.Identity.InstanceGeneration, _ = strconv.ParseInt(info.Labels["fast-sandbox.io/instance-generation"], 10, 64)
	metadata.Config.Identity.AssignmentAttempt, _ = strconv.ParseInt(info.Labels["fast-sandbox.io/assignment-attempt"], 10, 64)
	metadata.Config.Identity.RouteGeneration, _ = strconv.ParseInt(info.Labels["fast-sandbox.io/route-generation"], 10, 64)
	return metadata
}

// RecoverRuntimeResources reconciles the network slot pool against the
// complete runtime inventory and the persisted owner anchors. Anchor evidence
// is read fail-closed: one unreadable or corrupt record aborts recovery
// before destructive slot reconciliation. Anchors recording an unfinished
// teardown converge through the shared teardown chain before Reconcile, so
// their bound slots are released by owner instead of being destroyed as
// orphans; live attempts are only re-anchored, never cleaned up, during
// recovery.
func (r *Driver) RecoverRuntimeResources(ctx context.Context, managed []*SandboxMetadata, _ runtimecontract.ResourceRecoveryOwnerRetirer) error {
	// The legacy Driver contract predates the Action retirement boundary: the
	// caller's callback is dropped until the factory switches to the Backend
	// assembly, whose Recover retires owners before resource release.
	return r.recoverRuntimeResources(ctx, managed, nil)
}

// recoverRuntimeResources implements the reconciliation documented on
// RecoverRuntimeResources and hands retireOwner every anchor whose container
// is confirmed gone, so Action retirement completes before the teardown
// releases any resource. A retireOwner failure must leave the anchor and its
// resources intact for retry. Anchor convergence and backfill are independent
// of networking — anchors are committed before slot acquisition and can own
// containerd, cgroup, and residual-process state without one — while the slot
// verification and Reconcile steps require the manager.
func (r *Driver) recoverRuntimeResources(ctx context.Context, managed []*SandboxMetadata, retireOwner runtimecontract.RetireOwner) error {
	store := r.anchorStore()
	anchors, err := store.list()
	if err != nil {
		return fmt.Errorf("inventory Sandbox owner anchors: %w", err)
	}
	liveByUID := make(map[string]*SandboxMetadata, len(managed))
	for _, metadata := range managed {
		if metadata == nil {
			continue
		}
		liveByUID[metadata.Config.Identity.SandboxUID] = metadata
	}
	anchoredByUID := make(map[string]struct{}, len(anchors))

	convergedTeardowns := 0
	for _, anchor := range anchors {
		sandboxUID := anchor.Identity.SandboxUID
		anchoredByUID[sandboxUID] = struct{}{}
		releaseLifecycle, err := r.lifecycleLocks.acquire(ctx, sandboxUID)
		if err != nil {
			return err
		}
		converged, err := r.recoverAnchoredSandbox(ctx, anchor, liveByUID[sandboxUID], retireOwner)
		releaseLifecycle()
		if err != nil {
			return fmt.Errorf("recover owner anchor for sandbox %q: %w", sandboxUID, err)
		}
		if converged {
			convergedTeardowns++
		}
	}

	owners := make([]fastletnetwork.Owner, 0, len(liveByUID))
	if r.networkManager != nil {
		for _, metadata := range liveByUID {
			identity := metadata.Config.Identity
			network := metadata.Allocation.Network
			slot, exists := r.networkManager.Lookup(identity.SandboxUID)
			if !exists || network.SlotID == "" || network.SlotID != slot.ID ||
				network.NamespacePath != slot.HostNetNSPath || network.IP != slot.IP {
				return fmt.Errorf("%w: runtime sandbox %s does not match its durable network descriptor", fastletnetwork.ErrStateInconsistent, identity.SandboxUID)
			}
			owners = append(owners, r.networkOwner(&metadata.Config))
		}
	}

	// Runtimes created before owner anchors existed keep working: backfill
	// their anchors so a crash mid-teardown stays trackable after upgrade.
	for sandboxUID, metadata := range liveByUID {
		if _, anchored := anchoredByUID[sandboxUID]; anchored {
			continue
		}
		releaseLifecycle, err := r.lifecycleLocks.acquire(ctx, sandboxUID)
		if err != nil {
			return err
		}
		err = store.save(&ownerAnchor{
			Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive,
			Identity: metadata.Config.Identity, Allocation: metadata.Allocation,
		})
		releaseLifecycle()
		if err != nil {
			return fmt.Errorf("backfill owner anchor for sandbox %q: %w", sandboxUID, err)
		}
	}

	if r.networkManager != nil {
		if err := r.networkManager.Reconcile(ctx, owners); err != nil {
			return err
		}
	}
	if len(anchors) > 0 || convergedTeardowns > 0 {
		klog.FromContext(ctx).Info("reconciled runtime resources with owner anchors",
			"ownerAnchors", len(anchors), "convergedTeardowns", convergedTeardowns,
			"liveSandboxes", len(owners))
	}
	return nil
}

// recoverAnchoredSandbox converges one persisted owner anchor against the
// live containerd inventory. It reports whether the anchor's teardown
// completed during recovery. The caller holds the Sandbox UID lifecycle lock.
func (r *Driver) recoverAnchoredSandbox(ctx context.Context, anchor *ownerAnchor, live *SandboxMetadata, retireOwner runtimecontract.RetireOwner) (bool, error) {
	sandboxUID := anchor.Identity.SandboxUID
	switch {
	case live == nil:
		// The containerd container is confirmed gone. A residual runtime
		// process (kata-fc VMs) can still outlive its containerd objects, so
		// confirm its exit before retiring the Action owner: retiring while
		// the runtime can still serve would delete Actions for a live Sandbox.
		// Then finish the recorded teardown by owner so the bound slot and
		// per-UID resources are released by their owner instead of orphan
		// reconciliation. A failure here or in retireOwner keeps the anchor
		// and its resources intact for the next recovery.
		if err := r.ensureResidualProcessAbsent(ctx, sandboxUID); err != nil {
			return false, err
		}
		if retireOwner != nil {
			if err := retireOwner(ctx, sandboxFromAnchor(anchor)); err != nil {
				return false, fmt.Errorf("retire Action owner before recovering resources of sandbox %q: %w", sandboxUID, err)
			}
		}
		scope := &sandboxTeardown{sandboxID: sandboxUID, anchor: anchor, owner: r.ownerFromIdentity(anchor.Identity)}
		if err := r.teardownSandboxLocked(ctx, scope); err != nil {
			return false, err
		}
		return true, nil
	case !sameAnchorAttempt(anchor.Identity, live.Config.Identity):
		if !anchorIdentityOlder(anchor.Identity, live.Config.Identity) {
			return false, fmt.Errorf("%w: owner anchor records sandbox %q attempt %d/%d but the live runtime is attempt %d/%d",
				fastletnetwork.ErrStateInconsistent, sandboxUID,
				anchor.Identity.InstanceGeneration, anchor.Identity.AssignmentAttempt,
				live.Config.Identity.InstanceGeneration, live.Config.Identity.AssignmentAttempt)
		}
		// A replacement created a newer attempt while the stale anchor
		// survived. The live attempt must not be touched: release only the
		// stale attempt's slot (owner equality makes this safe), then
		// re-anchor the live attempt.
		if err := r.releaseStaleAnchorSlot(ctx, anchor); err != nil {
			return false, err
		}
		if err := r.anchorStore().save(&ownerAnchor{
			Version: ownerAnchorVersion, Phase: ownerAnchorPhaseActive,
			Identity: live.Config.Identity, Allocation: live.Allocation,
		}); err != nil {
			return false, fmt.Errorf("re-anchor live sandbox %q after stale anchor: %w", sandboxUID, err)
		}
		klog.FromContext(ctx).Info("re-anchored live Sandbox over a stale owner anchor",
			"sandboxUID", sandboxUID,
			"staleInstanceGeneration", anchor.Identity.InstanceGeneration,
			"staleAssignmentAttempt", anchor.Identity.AssignmentAttempt,
			"liveInstanceGeneration", live.Config.Identity.InstanceGeneration,
			"liveAssignmentAttempt", live.Config.Identity.AssignmentAttempt)
		return false, nil
	case anchor.Phase == ownerAnchorPhaseDeleting:
		// A teardown was durably requested but its container survived the
		// crash. Exit is not confirmed, so recovery holds the anchor and the
		// ordinary delete path converges it behind its own fences.
		return false, nil
	case anchor.Phase == ownerAnchorPhaseCreating:
		// A Creating anchor can only predate a container that never committed;
		// align it to the observed attempt.
		anchor.Phase = ownerAnchorPhaseActive
		anchor.Allocation = live.Allocation
		if err := r.anchorStore().save(anchor); err != nil {
			return false, fmt.Errorf("activate owner anchor for sandbox %q: %w", sandboxUID, err)
		}
		return false, nil
	default:
		return false, nil
	}
}

// releaseStaleAnchorSlot releases the slot still bound by a stale attempt. An
// owner conflict means the slot is already owned by the live attempt; any
// other failure must keep recovery pending instead of hiding the slot.
func (r *Driver) releaseStaleAnchorSlot(ctx context.Context, anchor *ownerAnchor) error {
	err := r.networkManager.Release(ctx, r.ownerFromIdentity(anchor.Identity))
	if errors.Is(err, fastletnetwork.ErrOwnerConflict) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("release stale network slot of sandbox %q: %w", anchor.Identity.SandboxUID, err)
	}
	return nil
}

func (r *Driver) RuntimeResourceAvailable() bool {
	return r.networkManager == nil || r.networkManager.Snapshot().Clean > 0
}

func (r *Driver) GetAccessDescriptor(sandboxID string) (dataplane.AccessDescriptor, error) {
	if r.networkManager == nil {
		return dataplane.AccessDescriptor{}, ErrNetworkUnavailable
	}
	slot, exists := r.networkManager.Lookup(sandboxID)
	if !exists {
		return dataplane.AccessDescriptor{}, ErrSandboxNotFound
	}
	return slot.Access, nil
}

func (r *Driver) networkOwner(config *fastletapi.RuntimeSandboxConfig) fastletnetwork.Owner {
	identity := config.Identity
	generation := identity.InstanceGeneration
	if generation <= 0 {
		generation = 1
	}
	attempt := identity.AssignmentAttempt
	if attempt <= 0 {
		attempt = 1
	}
	return fastletnetwork.Owner{
		SandboxUID: identity.SandboxUID, SandboxName: identity.Name, SandboxNamespace: identity.Namespace,
		InstanceGeneration: generation, RuntimeInstanceID: identity.RuntimeInstanceID,
		AssignmentAttempt: attempt, ResidualProcess: r.residualProcess,
	}
}

// sandboxObservation carries one managed container's durable metadata plus
// the task-absence fact the Backend projection needs.
type sandboxObservation struct {
	metadata   *SandboxMetadata
	taskAbsent bool
}

// observeManagedSandboxes inventories the Sandboxes this Fastlet manages in
// its containerd namespace, with each container's task-absence fact.
// Upstream recovery treats a missing inventory entry as an orphaned network
// slot, so an unreadable container must fail the whole inventory instead of
// being skipped: only a confirmed NotFound (the container was deleted between
// listing and inspection) may be skipped.
func (r *Driver) observeManagedSandboxes(ctx context.Context) ([]sandboxObservation, error) {
	if r.client == nil {
		return nil, ErrRuntimeNotInitialized
	}
	ctx = r.withNamespace(ctx)
	listed, err := r.client.Containers(ctx)
	if err != nil {
		return nil, fmt.Errorf("list containers: %w", err)
	}
	observations := make([]sandboxObservation, 0, len(listed))
	for _, container := range listed {
		info, err := container.Info(ctx)
		if err != nil {
			if errdefs.IsNotFound(err) {
				continue
			}
			return nil, fmt.Errorf("read container %q metadata: %w", container.ID(), err)
		}
		if info.Labels["fast-sandbox.io/managed"] != "true" {
			continue
		}
		if r.fastletPodUID != "" && info.Labels["fast-sandbox.io/fastlet-uid"] != r.fastletPodUID {
			continue
		}
		metadata, taskAbsent, err := inspectSandboxContainer(ctx, container, info)
		if err != nil {
			return nil, err
		}
		observations = append(observations, sandboxObservation{metadata: metadata, taskAbsent: taskAbsent})
	}
	return observations, nil
}

func (r *Driver) ListManagedSandboxes(ctx context.Context) ([]*SandboxMetadata, error) {
	// The legacy face keeps the raw task status in Phase and drops the
	// task-absence fact: Fastlet's status projection keys its exited detection
	// off that raw value.
	observations, err := r.observeManagedSandboxes(ctx)
	if err != nil {
		return nil, err
	}
	managed := make([]*SandboxMetadata, 0, len(observations))
	for _, observation := range observations {
		managed = append(managed, observation.metadata)
	}
	return managed, nil
}

func (r *Driver) ProbeCapabilities(ctx context.Context) CapabilityReport {
	report := CapabilityReport{Runtime: r.runtimeName, ProfileHash: r.runtimeProfileHash, State: runtimecatalog.CapabilityDegraded}
	if r.client == nil {
		report.Reason = "RuntimeDriverNotInitialized"
		report.Message = "containerd client is not initialized"
		return report
	}
	if _, err := r.client.Version(ctx); err != nil {
		report.Reason = "ContainerdUnavailable"
		report.Message = err.Error()
		return report
	}
	if err := r.client.SnapshotService(r.snapshotter()).Walk(ctx, func(context.Context, snapshots.Info) error { return nil }); err != nil {
		report.Reason = "ContainerdSnapshotterUnavailable"
		report.Message = fmt.Sprintf("containerd snapshotter %q is unavailable: %v", r.snapshotter(), err)
		return report
	}
	report.State = runtimecatalog.CapabilityReady
	report.Reason = "RuntimeDriverReady"
	report.Message = "containerd runtime driver is ready"
	return report
}

func (r *Driver) ListImages(ctx context.Context) ([]string, error) {
	ctx = r.withNamespace(ctx)
	images, err := r.client.ListImages(ctx)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, img := range images {
		names = append(names, img.Name())
	}
	return names, nil
}

func (r *Driver) PullImage(ctx context.Context, image string) error {
	ctx = r.withNamespace(ctx)
	_, err := r.prepareImage(ctx, image)
	return err
}

func (r *Driver) Close() error {
	if r.client != nil {
		return r.client.Close()
	}
	return nil
}

func (r *Driver) containerdNamespace() string {
	if r.config.Namespace != "" {
		return r.config.Namespace
	}
	return runtimecatalog.DefaultContainerdNamespace
}

func (r *Driver) snapshotter() string {
	if r.config.Snapshotter != "" {
		return r.config.Snapshotter
	}
	return "overlayfs"
}

func (r *Driver) withNamespace(ctx context.Context) context.Context {
	return namespaces.WithNamespace(ctx, r.containerdNamespace())
}

func envMapToSlice(env map[string]string) []string {
	var res []string
	for k, v := range env {
		res = append(res, fmt.Sprintf("%s=%s", k, v))
	}
	return res
}

func snapShotName(containerID string) string {
	return containerID + "-snapshot"
}
