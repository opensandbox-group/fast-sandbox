//go:build firecracker

package firecracker

// Real pause/checkpoint chain E2E for OCI-rooted sandboxes: repeatedly dump,
// publish a checkpoint (fsb-vm pack + push) and restore from the published
// manifestRef, asserting every published rootfs manifest stays within the
// pack squash bound. Run scripts/firecracker-oci-chain-e2e.sh to wire up the
// host (Linux, root, KVM, TUN, registry, overlaybd-ublkd).
//
// Environment: FC_OCI_TEMPLATE_REF (required), FC_CHAIN_CYCLES (default
// 100), FC_CHAIN_MAX_LAYERS (default 24, must match the fsb-vm pack
// default), FAST_SANDBOX_OCI_SNAPSHOT_REPOSITORY, FAST_SANDBOX_OCI_PLAIN_HTTP,
// FAST_SANDBOX_REGISTRY_CONFIG_PATH.

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	orasreg "oras.land/oras-go/v2/registry"
	"oras.land/oras-go/v2/registry/remote"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/ocitemplate"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

func TestFirecrackerOCICheckpointChainE2E(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("requires root: netns, tap, and iptables setup")
	}
	if _, err := os.Stat("/dev/kvm"); err != nil {
		t.Skip("requires /dev/kvm")
	}
	if _, err := os.Stat("/dev/net/tun"); err != nil {
		t.Skip("requires /dev/net/tun")
	}
	templateRef := envOr("FC_OCI_TEMPLATE_REF", "")
	if templateRef == "" {
		t.Skip("requires FC_OCI_TEMPLATE_REF (oci:// template pair published by the E2E script)")
	}
	// The script exports this too; set it here so the test cannot silently
	// exercise a disabled OCI path.
	t.Setenv("FAST_SANDBOX_OCI_ENABLED", "true")
	cycles := 100
	if value := os.Getenv("FC_CHAIN_CYCLES"); value != "" {
		parsed, err := strconv.Atoi(value)
		require.NoError(t, err)
		require.Greater(t, parsed, 1)
		cycles = parsed
	}
	// Must match the fsb-vm pack --max-rootfs-layers default; every cycle
	// appends a layer, so the candidate chain reaches the cap and the pack
	// squash must keep every published manifest at or below it.
	bound := 24
	if value := os.Getenv("FC_CHAIN_MAX_LAYERS"); value != "" {
		parsed, err := strconv.Atoi(value)
		require.NoError(t, err)
		require.Greater(t, parsed, 2)
		bound = parsed
	}

	binary := envOr("FC_BINARY", "")
	kernel := envOr("FC_KERNEL", "")
	jailer := envOr("FC_JAILER", "")
	verifyRootfsCapture := os.Getenv("FSB_TEST_OCI_FULL_ROOTFS_CAPTURE") == "1"
	vmmDir := os.Getenv("FC_VMM_DIR")
	if verifyRootfsCapture {
		require.Equal(t, "/opt/fast-sandbox/firecracker", vmmDir)
		require.Equal(t, runtimecatalog.FirecrackerStateRootDir, os.Getenv("FC_STATE_ROOT"))
	}
	require.NotEmpty(t, binary, "FC_BINARY")
	require.NotEmpty(t, kernel, "FC_KERNEL")
	require.FileExists(t, binary)
	require.FileExists(t, kernel)
	if jailer != "" {
		require.FileExists(t, jailer)
	}
	if rootfs := envOr("FC_ROOTFS", ""); rootfs != "" {
		require.FileExists(t, rootfs, "FC_ROOTFS")
	}

	ctx := context.Background()
	stateRoot := os.Getenv("FC_STATE_ROOT")
	if stateRoot == "" {
		stateRoot = t.TempDir()
	} else {
		require.NoError(t, os.MkdirAll(stateRoot, 0o750))
	}
	bootArgs := "console=ttyS0 reboot=k panic=1 pci=off net.ifnames=0 biosdevname=0 random.trust_cpu=on"
	podUID := "oci-chain-pod-" + strconv.FormatInt(time.Now().UnixNano(), 16)

	netStateRoot := t.TempDir()
	var slotCounter atomic.Int64
	purgeStaleFSBResources(t)
	manager, err := fastletnetwork.NewManager(fastletnetwork.Config{
		Capacity: 1, PodUID: podUID,
		StateRoot: netStateRoot, NetNSRoot: "/run/netns", HostNetNSRoot: "/run/fast-sandbox/netns",
		IDGenerator:      func() (string, error) { return fmt.Sprintf("e2e-slot-%d", slotCounter.Add(1)), nil },
		Now:              time.Now,
		ReplenishTimeout: time.Minute,
	}, fastletnetwork.NewGuestVMNetNSDriver(fastletnetwork.LinuxDriverConfig{}),
		newMemoryStateStore())
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll("/run/netns", 0o755))
	require.NoError(t, os.MkdirAll("/run/fast-sandbox/netns", 0o755))
	require.NoError(t, manager.Initialize(ctx))

	profile := runtimecatalog.RuntimeProfile{
		Name: apiv1alpha2.RuntimeFirecracker, ProfileHash: "e2e-profile",
		Firecracker: &runtimecatalog.FirecrackerConfig{
			BinaryPath: binary, VMMDir: vmmDir, KernelPath: kernel, StateRoot: stateRoot, RootfsPath: envOr("FC_ROOTFS", "/unused-oci-rootfs"),
			JailerPath:   jailer,
			DefaultVCPUs: 1, DefaultMemory: "512Mi", BootTimeoutSeconds: 120,
			BootArgs: bootArgs,
		},
		Capabilities: runtimecatalog.Capabilities{DefaultState: runtimecatalog.CapabilityReady},
	}
	driver, err := New(profile)
	require.NoError(t, err)
	driver.SetNetworkManager(manager)
	var infraPayload string
	if os.Getenv("FSB_TEST_OCI_RESTORE_INFRA") == "1" {
		sandboxInit := filepath.Join(t.TempDir(), "sandbox-init")
		infraPayload = "#!/bin/sh\n# " + rand.Text() + "\n"
		require.NoError(t, os.WriteFile(sandboxInit, []byte(infraPayload), 0755))
		driver.SetInfraManager(newE2EInfraManager(t, profile, sandboxInit))
	}
	driver.SetFastletPodUID(podUID)
	require.NoError(t, driver.Initialize(ctx, ""))
	t.Cleanup(func() {
		_ = driver.DeleteSandbox(context.Background(), ociChainSandboxID)
		_ = driver.Close()
	})

	backend := driver.Backend()
	manifestRef, artifactDigest := templateRef, ""
	var priorIdentity fastletapi.SandboxIdentity
	var rootfsRef, fullTemplateRef string
	maxObserved, squashes, prevLayers := 0, 0, 0
	var totalRestore, totalCheckpoint, totalDelete time.Duration
	chainStart := time.Now()
	for cycle := 1; cycle <= cycles; cycle++ {
		spec := ociChainSpec(podUID)
		spec.Identity.InstanceGeneration = int64(cycle)
		spec.Identity.RuntimeInstanceID = fmt.Sprintf("oci-chain-ri-%d", cycle)
		if cycle == 1 {
			spec.Desired.Image = templateRef
		} else {
			spec.Desired.Restore = &fastletapi.RestoreSpec{ManifestRef: manifestRef, ArtifactDigest: artifactDigest}
		}
		if infraPayload != "" {
			spec.Desired.InfraRevision = driver.infraMgr.Revision()
		}
		cycleCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
		restoreStart := time.Now()
		metadata, err := backend.Runtime.EnsureSandbox(cycleCtx, runtimecontract.SpecFromInput(ensureInput(spec)))
		restoreDur := time.Since(restoreStart)
		require.NoErrorf(t, err, "cycle %d: restore", cycle)
		if infraPayload != "" {
			t.Run(fmt.Sprintf("guest-infra-cycle-%d", cycle), func(t *testing.T) {
				attachment, err := ociSandboxLayout(driver.ociRoot(), spec.Identity.SandboxUID).ReadState()
				require.NoError(t, err)
				output, err := exec.CommandContext(cycleCtx, "debugfs", "-R", "cat /.fast/bin/sandbox-init", attachment.Rootfs.Path).CombinedOutput()
				require.NoError(t, err)
				require.Contains(t, string(output), infraPayload)
				t.Logf("host device %s contains the current Infra payload %q", attachment.Rootfs.Path, infraPayload)
				assertRestoredGuestInfra(t, cycleCtx, metadata.Allocation.Network.IP, infraPayload)
			})
		}
		if cycle == 1 {
			replayed, err := backend.Runtime.EnsureSandbox(cycleCtx, runtimecontract.SpecFromInput(ensureInput(spec)))
			require.NoError(t, err)
			require.Equal(t, metadata.PID, replayed.PID)
			require.Equal(t, metadata.Allocation.Network.SlotID, replayed.Allocation.Network.SlotID)
			t.Logf("same identity replay retained VM pid=%d slot=%s after an unacknowledged create", replayed.PID, replayed.Allocation.Network.SlotID)
		}
		require.Positive(t, metadata.PID, "cycle %d: VM must be running", cycle)
		require.Equal(t, runtimecontract.RuntimeRunning, metadata.Observation)
		assertAdopted := func(runtime runtimecontract.SandboxRuntime) {
			inventory, err := runtime.Recover(cycleCtx, nil)
			require.NoError(t, err)
			require.Len(t, inventory.Sandboxes, 1)
			require.Equal(t, spec.Identity, inventory.Sandboxes[0].Config.Identity)
			require.Equal(t, metadata.PID, inventory.Sandboxes[0].PID)
			require.False(t, inventory.Sandboxes[0].RecoveryRequired)
		}
		assertAdopted(backend.Runtime)
		if cycle > 1 {
			require.ErrorIs(t, backend.Runtime.DeleteSandbox(cycleCtx, priorIdentity.InstanceRef()), runtimecontract.ErrSandboxIdentityMismatch)
			observed, err := backend.Runtime.InspectSandbox(cycleCtx, spec.Identity.InstanceRef())
			require.NoError(t, err)
			require.Equal(t, metadata.PID, observed.PID)
		}
		priorIdentity = spec.Identity
		if cycle == 2 && verifyRootfsCapture {
			rootfsRef = verifyRootfsCaptureAfterOCIFullRestore(t, cycleCtx, driver, backend, spec.Identity, metadata)
			full := &runtimecontract.SnapshotInput{SandboxID: spec.Identity.SandboxUID, SnapshotID: "full-after-restore", Identity: &spec.Identity, Mode: fastletapi.SnapshotModeFull, Kind: fastletapi.SnapshotKindTemplate, TemplateName: "full-after-restore"}
			require.NoError(t, backend.Capabilities.Snapshots.CheckSnapshot(cycleCtx, full))
			published, err := backend.Capabilities.Snapshots.CreateSnapshot(cycleCtx, full)
			require.NoError(t, err)
			require.NotEmpty(t, published.ManifestRef)
			fullTemplateRef = published.ManifestRef
		}

		snapshotID := fmt.Sprintf("chain-%06d", cycle)
		// CreateSnapshot covers the pause window plus offline pack + push;
		// the driver's klog line breaks the pause window down further.
		checkpointStart := time.Now()
		input := &runtimecontract.SnapshotInput{
			SandboxID:  spec.Identity.SandboxUID,
			SnapshotID: snapshotID,
			Kind:       fastletapi.SnapshotKindCheckpoint,
			Identity:   &spec.Identity,
		}
		require.NoError(t, backend.Capabilities.Snapshots.CheckSnapshot(cycleCtx, input))
		result, err := backend.Capabilities.Snapshots.CreateSnapshot(cycleCtx, input)
		checkpointDur := time.Since(checkpointStart)
		require.NoErrorf(t, err, "cycle %d: checkpoint", cycle)

		layers := fetchPublishedRootfsLayers(t, result.ManifestRef)
		deleteStart := time.Now()
		require.NoError(t, backend.Runtime.DeleteSandbox(context.Background(), spec.Identity.InstanceRef()))
		waitForCleanSlot(t, manager, 1)
		deleteDur := time.Since(deleteStart)
		totalRestore, totalCheckpoint, totalDelete = totalRestore+restoreDur, totalCheckpoint+checkpointDur, totalDelete+deleteDur
		t.Logf("CHAIN cycle=%d layers=%d restore=%s checkpoint=%s delete=%s manifestRef=%s",
			cycle, layers, restoreDur.Round(time.Millisecond), checkpointDur.Round(time.Millisecond),
			deleteDur.Round(time.Millisecond), result.ManifestRef)
		require.LessOrEqualf(t, layers, bound, "cycle %d exceeds the layer bound", cycle)
		// Every cycle writes one layer, so a published count below the
		// previous cycle's proves the pack squash merged the chain.
		if prevLayers > 0 && layers < prevLayers {
			squashes++
		}
		prevLayers = layers
		maxObserved = max(maxObserved, layers)
		cancel()
		manifestRef, artifactDigest = result.ManifestRef, result.ArtifactDigest
	}
	if fullTemplateRef != "" {
		for _, artifact := range []struct {
			name, ref string
			full      bool
		}{
			{"full-template-clone", fullTemplateRef, true}, {"oci-rootfs-after-full", rootfsRef, false},
		} {
			t.Run(artifact.name, func(t *testing.T) {
				spec := ociChainSpec(podUID)
				spec.Identity.SandboxUID = artifact.name
				spec.Identity.Name = spec.Identity.SandboxUID
				spec.Identity.RuntimeInstanceID = artifact.name + "-runtime"
				spec.Desired.Image = artifact.ref
				if infraPayload != "" {
					spec.Desired.InfraRevision = driver.infraMgr.Revision()
				}
				defer func() {
					require.NoError(t, backend.Runtime.DeleteSandbox(ctx, spec.Identity.InstanceRef()))
					waitForCleanSlot(t, manager, 1)
				}()
				booted, err := backend.Runtime.EnsureSandbox(ctx, runtimecontract.SpecFromInput(ensureInput(spec)))
				require.NoError(t, err)
				require.Equal(t, runtimecontract.RuntimeRunning, booted.Observation)
				require.Positive(t, booted.PID)
				layout := ociSandboxLayout(driver.ociRoot(), spec.Identity.SandboxUID)
				attached, err := layout.ReadState()
				require.NoError(t, err)
				require.Equal(t, artifact.full, attached.SharedSnapfiles != "", "only Full clones attach a shared snapfiles lease")
				probeCtx, cancelProbe := context.WithTimeout(ctx, time.Minute)
				defer cancelProbe()
				require.Eventually(t, func() bool {
					out, err := exec.CommandContext(probeCtx, "ping", "-c", "1", "-W", "1", booted.Allocation.Network.IP).CombinedOutput()
					return err == nil && len(out) > 0
				}, 45*time.Second, time.Second, "cloned guest must respond on its private slot")
				t.Logf("cloned %s from %s: pid=%d slot=%s", artifact.name, artifact.ref, booted.PID, booted.Allocation.Network.SlotID)
			})
		}
	}
	wall := time.Since(chainStart)
	t.Logf("CHAIN summary cycles=%d maxLayers=%d wall=%s avgCycle=%s avgRestore=%s avgCheckpoint=%s avgDelete=%s",
		cycles, maxObserved, wall.Round(time.Second),
		(wall / time.Duration(cycles)).Round(time.Millisecond),
		(totalRestore / time.Duration(cycles)).Round(time.Millisecond),
		(totalCheckpoint / time.Duration(cycles)).Round(time.Millisecond),
		(totalDelete / time.Duration(cycles)).Round(time.Millisecond))
	// A working squash collapses the candidate chain at the cap before
	// publication, so the observed maximum stays below the bound; require a
	// squash to have happened instead of an exact published maximum.
	if cycles >= bound {
		require.Greaterf(t, squashes, 0, "the cap must trigger a squash within %d cycles", cycles)
	}
}

// Verify that a Full OCI checkpoint restore still uses the same joint attachment
// for RootfsOnly capture, including the on-disk recovery fence.
// Read through the restored guest so its own filesystem cache participates.
func assertRestoredGuestInfra(t *testing.T, ctx context.Context, slotIP, want string) {
	t.Helper()
	url := "http://" + net.JoinHostPort(slotIP, "18080") + "/infra"
	client := &http.Client{Timeout: 2 * time.Second}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	require.NoError(t, err)
	require.EventuallyWithT(t, func(attempt *assert.CollectT) {
		resp, err := client.Do(req)
		require.NoError(attempt, err)
		defer resp.Body.Close()
		body, err := io.ReadAll(io.LimitReader(resp.Body, 256))
		require.NoError(attempt, err)
		require.Equal(attempt, http.StatusOK, resp.StatusCode, "%s", body)
		require.Equal(attempt, want, string(body))
	}, 15*time.Second, 250*time.Millisecond)
	t.Logf("restored guest read the current Infra payload %q", want)
}

func verifyRootfsCaptureAfterOCIFullRestore(t *testing.T, ctx context.Context, driver *Driver, backend runtimecontract.Backend, owner fastletapi.SandboxIdentity, restored *runtimecontract.Sandbox) string {
	t.Helper()
	layout := ociSandboxLayout(driver.ociRoot(), owner.SandboxUID)
	attachment, err := layout.ReadState()
	require.NoError(t, err)
	require.NotEmpty(t, attachment.SharedSnapfiles)
	manifest, err := readPreparedOCIMetadata(layout, attachment)
	require.NoError(t, err)
	require.False(t, manifest.IsRootfsOnly())
	require.NotNil(t, manifest.GuestControl)
	disk, err := os.Stat(attachment.Rootfs.Path)
	require.NoError(t, err)
	require.NotEqual(t, os.FileMode(0), disk.Mode()&os.ModeDevice)

	input := &runtimecontract.SnapshotInput{
		SandboxID: owner.SandboxUID, SnapshotID: "rootfs-after-oci-full",
		Identity: &owner, Mode: fastletapi.SnapshotModeRootfsOnly, Kind: fastletapi.SnapshotKindTemplate,
	}
	require.NoError(t, backend.Capabilities.Snapshots.CheckSnapshot(ctx, input))
	result, err := backend.Capabilities.Snapshots.CreateSnapshot(ctx, input)
	require.NoError(t, err)
	require.Equal(t, fastletapi.SnapshotModeRootfsOnly, result.Mode)
	require.True(t, strings.HasPrefix(result.ManifestRef, ocitemplate.Prefix))
	require.Positive(t, fetchPublishedRootfsLayers(t, result.ManifestRef))

	journal, err := loadCaptureJournal(filepath.Join(driver.config.StateRoot, sandboxStateDir, owner.SandboxUID, "rootfs-capture"))
	require.NoError(t, err)
	require.Equal(t, captureRecovered, journal.record.Phase)
	require.Equal(t, 1, journal.record.Version, "OverlayBD must keep its existing journal format")
	require.Equal(t, owner, *journal.record.Owner)
	journalDisk, err := os.Stat(journal.record.Device)
	require.NoError(t, err)
	require.True(t, os.SameFile(disk, journalDisk), "capture journal must identify the provider device")
	observed, err := backend.Runtime.InspectSandbox(ctx, owner.InstanceRef())
	require.NoError(t, err)
	require.Equal(t, runtimecontract.RuntimeRunning, observed.Observation)
	require.Equal(t, restored.PID, observed.PID)
	require.Equal(t, restored.Allocation.Network.SlotID, observed.Allocation.Network.SlotID)
	current, err := layout.ReadState()
	require.NoError(t, err)
	require.Equal(t, attachment.Rootfs.Path, current.Rootfs.Path)
	require.Equal(t, attachment.SharedSnapfiles, current.SharedSnapfiles)
	t.Logf("OCI Full restore -> RootfsOnly passed: pid=%d slot=%s retained device=%s, manifest=%s",
		observed.PID, observed.Allocation.Network.SlotID, attachment.Rootfs.Path, result.ManifestRef)
	return result.ManifestRef
}

const ociChainSandboxID = "oci-chain-sandbox"

func ociChainSpec(podUID string) *fastletapi.RuntimeSandboxConfig {
	return &fastletapi.RuntimeSandboxConfig{
		Desired: fastletapi.SandboxDesiredSpec{
			RuntimeProfileHash: "e2e-profile", ResourceProfileHash: "e2e-resource",
		},
		Limits: fastletapi.SandboxRuntimeLimits{CPU: "1", Memory: "512Mi"},
		Identity: fastletapi.SandboxIdentity{SandboxUID: ociChainSandboxID, Name: ociChainSandboxID, Namespace: "e2e",
			InstanceGeneration: 1, RuntimeInstanceID: "oci-chain-ri", AssignmentAttempt: 1,
			FastletPodUID: podUID},
	}
}

// fetchPublishedRootfsLayers reads the rootfs pinned by the published pair.
func fetchPublishedRootfsLayers(t *testing.T, manifestRef string) int {
	t.Helper()
	published, err := orasreg.ParseReference(strings.TrimPrefix(manifestRef, ocitemplate.Prefix))
	require.NoError(t, err)
	repo, err := remote.NewRepository(published.Registry + "/" + published.Repository)
	require.NoError(t, err)
	repo.PlainHTTP = ociPlainHTTP()
	payload, err := ocitemplate.ResolveFrom(t.Context(), published, repo)
	require.NoError(t, err)
	pair, err := ocitemplate.Decode(payload)
	require.NoError(t, err)
	require.NotNil(t, pair)
	rootfsRef, err := orasreg.ParseReference(pair.Rootfs)
	require.NoError(t, err)
	descriptor, err := repo.Manifests().Resolve(context.Background(), rootfsRef.Reference)
	require.NoErrorf(t, err, "resolve rootfs manifest %s", rootfsRef.Reference)
	manifestReader, err := repo.Manifests().Fetch(t.Context(), descriptor)
	require.NoError(t, err)
	defer manifestReader.Close()
	var manifest struct {
		Layers []json.RawMessage `json:"layers"`
	}
	require.NoError(t, json.NewDecoder(manifestReader).Decode(&manifest))
	return len(manifest.Layers)
}
