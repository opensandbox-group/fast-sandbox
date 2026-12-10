//go:build linux && amd64 && dragonball_kvm

package dragonball

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
	"k8s.io/apimachinery/pkg/api/resource"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	infracatalog "fast-sandbox/internal/catalog/infra"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	routeauth "fast-sandbox/internal/dataplane/auth"
	dataplane "fast-sandbox/internal/dataplane/contract"
	"fast-sandbox/internal/dataplane/fastletproxy"
	fastletinfra "fast-sandbox/internal/fastlet/infra"
	fastletnetwork "fast-sandbox/internal/fastlet/network"
	"fast-sandbox/internal/fastlet/podcgroup"
	fastletsandbox "fast-sandbox/internal/fastlet/sandbox"
	fastletserver "fast-sandbox/internal/fastlet/server"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
	"fast-sandbox/internal/runtime/firecracker"
)

const (
	labCIDR      = "198.18.77.0/29"
	labNamespace = "dragonball-kvm"
	labPort      = 44772
	labCreate    = "/api/v2/fastlet/create"
	labDelete    = "/api/v2/fastlet/delete"
)

func TestDragonballColdBootKVM(t *testing.T) {
	require.NoError(t, probeKVM())
	require.NoError(t, probeTUN())
	root, pod := os.Getenv("DB_KVM_STATE"), os.Getenv("DB_KVM_POD_UID")
	require.NotEmpty(t, root, "run scripts/dragonball-kvm-e2e.sh to prepare isolated test resources")
	require.NotEmpty(t, pod)
	if mode := os.Getenv("DB_KVM_FASTLET"); mode != "" {
		runLabFastlet(t, root, pod, mode == "interrupt")
		return
	}

	proxyStore := fastletproxy.NewStore()
	controlPath := filepath.Join(root, "proxy.sock")
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() {
		stopped <- (&fastletproxy.ControlServer{Store: proxyStore, SocketPath: controlPath}).Serve(ctx)
	}()
	t.Cleanup(func() { cancel(); require.NoError(t, <-stopped) })
	control := fastletproxy.NewControlClient(controlPath)
	require.Eventually(t, func() bool { _, err := control.Snapshot(ctx); return err == nil }, 5*time.Second, 20*time.Millisecond)
	public, private, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	issuer, err := routeauth.NewIssuer(private, time.Minute, time.Now)
	require.NoError(t, err)
	verifier, err := routeauth.NewVerifier(public, time.Now)
	require.NoError(t, err)
	proxy := httptest.NewServer(&fastletproxy.Proxy{Store: proxyStore, Verifier: verifier})
	t.Cleanup(proxy.Close)
	client := &http.Client{Timeout: 60 * time.Second}
	store := &instanceStore{root: filepath.Join(root, "state"), podUID: pod, namespace: labNamespace}

	original := labIdentity(pod, "vm-a", 1)
	address, revision, stop := startLabFastlet(t, root, "normal", 1)
	require.Equal(t, fastletapi.CreateDispositionCreated, labCreateReady(t, client, address, revision, original))
	first := labRunning(t, store, original)
	slot := checkLabResources(t, root, first)
	require.Equal(t, http.StatusOK, labPing(t, proxy.URL, issuer, original))
	t.Logf("cold boot: pod=%s attempt=%s PID=%d disk=%s slot=%s/%s cgroup=%s Execd HTTP 200",
		pod, original.RuntimeInstanceID, first.PID, first.SeparateDisk.Path, slot.ID, slot.GuestTap, first.CgroupPath)

	stop()
	address, _, stop = startLabFastlet(t, root, "normal", 2)
	require.Equal(t, first.PID, labRunning(t, store, original).PID)
	require.Eventually(t, func() bool { return labPing(t, proxy.URL, issuer, original) == http.StatusOK }, 20*time.Second, 100*time.Millisecond)
	t.Logf("same-Pod recovery retained PID %d and restored the Execd route", first.PID)
	route, err := proxyStore.Lookup(original.SandboxUID)
	require.NoError(t, err)

	stop()
	runningSocket := first.Attempt.ControlEndpoint
	require.NoError(t, os.Rename(runningSocket, runningSocket+".held"))
	address, _, stop = startLabFastlet(t, root, "normal", 3)
	fencedRunning := labRunning(t, store, original)
	require.True(t, fencedRunning.RecoveryRequired)
	require.True(t, fencedRunning.BootRecoveryPending)
	require.Equal(t, first.PID, fencedRunning.PID)
	require.Equal(t, slot.ID, checkLabResources(t, root, fencedRunning).ID)
	_, err = proxyStore.Lookup(original.SandboxUID)
	require.ErrorIs(t, err, fastletproxy.ErrRouteDraining)
	require.Equal(t, http.StatusServiceUnavailable, labPing(t, proxy.URL, issuer, original))
	labCheckCapacityHeld(t, client, address, pod, revision)

	require.NoError(t, os.Rename(runningSocket+".held", runningSocket))
	labWaitForRoute(t, client, address, proxy.URL, issuer, original)
	resumed, err := proxyStore.Lookup(original.SandboxUID)
	require.NoError(t, err)
	require.Equal(t, route.RouteKey, resumed.RouteKey)
	require.Equal(t, route.RouteSpec, resumed.RouteSpec)
	verified := labRunning(t, store, original)
	require.Equal(t, first.PID, verified.PID)
	require.False(t, verified.RecoveryRequired)
	require.False(t, verified.BootRecoveryPending)
	t.Logf("Running recovery: Fastlet started with PID %d and capacity retained, suspended the existing route, and resumed the same route after verification", first.PID)
	labDeleteAndCheck(t, client, address, store, proxyStore, first, slot)
	stop()

	replacement := labIdentity(pod, original.SandboxUID, 2)
	address, _, stop = startLabFastlet(t, root, "interrupt", 4)
	replacementRequest := labCreateRequest(replacement, revision)
	requestBody, err := json.Marshal(replacementRequest)
	require.NoError(t, err)
	createDone := make(chan error, 1)
	go func() {
		response, err := client.Post(address+labCreate, "application/json", bytes.NewReader(requestBody))
		if response != nil {
			_ = response.Body.Close()
		}
		createDone <- err
	}()
	var pid int
	require.Eventually(t, func() bool {
		return readJSON(filepath.Join(root, "boot-confirmed.json"), &pid) == nil
	}, 45*time.Second, 50*time.Millisecond, "launcher should be confirmed before the Fastlet process is killed")
	starting, err := store.FindExact(ctx, replacement)
	require.NoError(t, err)
	require.NotNil(t, starting)
	require.Equal(t, directvm.InstancePhaseStarting, starting.Phase)
	require.Zero(t, starting.PID)
	starting.PID = pid
	nextSlot := checkLabResources(t, root, *starting)
	require.Equal(t, slot.IP, nextSlot.IP, "the released slot address should be reusable")
	require.Contains(t, []int{http.StatusNotFound, http.StatusServiceUnavailable}, labPing(t, proxy.URL, issuer, replacement))
	stop()
	require.Error(t, <-createDone, "killed Fastlet cannot reply to the in-flight Create")

	socket := starting.Attempt.ControlEndpoint
	require.NoError(t, os.Rename(socket, socket+".held"))
	address, _, _ = startLabFastlet(t, root, "normal", 5)
	fenced, err := store.FindExact(ctx, replacement)
	require.NoError(t, err)
	require.NotNil(t, fenced)
	require.True(t, fenced.RecoveryRequired)
	require.True(t, fenced.BootRecoveryPending)
	labCheckCapacityHeld(t, client, address, pod, revision)
	retry := replacementRequest
	retry.Completion = ""
	var replay fastletapi.CreateSandboxResponse
	_ = labPost(t, client, address+labCreate, retry, &replay)
	checkLabResources(t, root, *starting)
	require.Contains(t, []int{http.StatusNotFound, http.StatusServiceUnavailable}, labPing(t, proxy.URL, issuer, replacement))

	require.NoError(t, os.Rename(socket+".held", socket))
	labWaitForRoute(t, client, address, proxy.URL, issuer, replacement)
	adopted := labRunning(t, store, replacement)
	require.Equal(t, pid, adopted.PID)
	require.Equal(t, starting.SeparateDisk.Path, adopted.SeparateDisk.Path)
	require.Equal(t, starting.Allocation.Network.SlotID, adopted.Allocation.Network.SlotID)
	t.Logf("interrupted Create: held PID %d while the socket was absent, then adopted it and restored Execd HTTP 200", pid)

	var stale fastletapi.DeleteSandboxResponse
	status := labPost(t, client, address+labDelete, fastletapi.DeleteSandboxRequest{Identity: original}, &stale)
	require.Equal(t, http.StatusConflict, status)
	checkLabResources(t, root, adopted)
	require.Equal(t, http.StatusOK, labPing(t, proxy.URL, issuer, replacement))
	require.Equal(t, http.StatusForbidden, labPing(t, proxy.URL, issuer, original))
	labDeleteAndCheck(t, client, address, store, proxyStore, adopted, nextSlot)
}

func labCheckCapacityHeld(t *testing.T, client *http.Client, address, pod, revision string) {
	t.Helper()
	denied := labCreateRequest(labIdentity(pod, "vm-b", 1), revision)
	denied.Completion = ""
	var rejected fastletapi.CreateSandboxResponse
	status := labPost(t, client, address+labCreate, denied, &rejected)
	require.GreaterOrEqual(t, status, 400)
	require.Equal(t, 1, rejected.Admission.Used, "uncertain attempt must retain its capacity")
}

func labWaitForRoute(t *testing.T, client *http.Client, address, proxyURL string, issuer *routeauth.Issuer, identity fastletapi.SandboxIdentity) {
	t.Helper()
	require.Eventually(t, func() bool {
		heartbeat, err := client.Get(address + fastletapi.HeartbeatPath)
		if err == nil {
			_ = heartbeat.Body.Close()
		}
		return err == nil && labPing(t, proxyURL, issuer, identity) == http.StatusOK
	}, 30*time.Second, 150*time.Millisecond, "route should return after the original launcher can be verified")
}

func labIdentity(pod, uid string, generation int64) fastletapi.SandboxIdentity {
	return fastletapi.SandboxIdentity{
		SandboxUID: uid, Name: uid, Namespace: labNamespace, FastletPodUID: pod,
		RuntimeInstanceID:  fmt.Sprintf("%s-%d", uid, generation),
		InstanceGeneration: generation, AssignmentAttempt: generation, RouteGeneration: generation,
	}
}

func labProfile() apiv1alpha2.SandboxResourceProfile {
	cpu, memory := resource.MustParse("1"), resource.MustParse("256Mi")
	return apiv1alpha2.SandboxResourceProfile{CPU: &cpu, Memory: &memory, PIDs: 128}
}

func labCreateRequest(identity fastletapi.SandboxIdentity, revision string) fastletapi.CreateSandboxRequest {
	return fastletapi.CreateSandboxRequest{
		RequestID: identity.RuntimeInstanceID, Identity: identity, SpecGeneration: 1, Completion: fastletapi.CreateCompletionReady,
		Sandbox: fastletapi.SandboxDesiredSpec{Image: LocalImage, ResourceProfileHash: labProfile().Hash(), InfraRevision: revision},
	}
}

func labCreateReady(t *testing.T, client *http.Client, address, revision string, id fastletapi.SandboxIdentity) fastletapi.CreateDisposition {
	t.Helper()
	var response fastletapi.CreateSandboxResponse
	status := labPost(t, client, address+labCreate, labCreateRequest(id, revision), &response)
	require.Equal(t, http.StatusOK, status, "%+v", response.Error)
	require.Nil(t, response.Error)
	return response.Disposition
}

func labPost(t *testing.T, client *http.Client, url string, payload, result any) int {
	t.Helper()
	body, err := json.Marshal(payload)
	require.NoError(t, err)
	response, err := client.Post(url, "application/json", bytes.NewReader(body))
	require.NoError(t, err)
	defer response.Body.Close()
	require.NoError(t, json.NewDecoder(response.Body).Decode(result))
	return response.StatusCode
}

func labPing(t *testing.T, url string, issuer *routeauth.Issuer, id fastletapi.SandboxIdentity) int {
	t.Helper()
	token, _, err := issuer.Issue(routeauth.Claims{
		Namespace: id.Namespace, SandboxUID: id.SandboxUID, FastletPodUID: id.FastletPodUID,
		AssignmentAttempt: id.AssignmentAttempt, RouteGeneration: id.RouteGeneration,
		TargetKind: routeauth.TargetKindComponent, ComponentName: "execd", TargetPort: labPort, Protocol: "HTTP",
	})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+dataplane.ComponentRoutePath(id.SandboxUID, "execd")+"/ping", nil)
	require.NoError(t, err)
	req.Header = fastletproxy.RouteHeaders(fastletproxy.Route{RouteKey: fastletproxy.RouteKey{SandboxUID: id.SandboxUID, RouteGeneration: id.RouteGeneration},
		RouteSpec: fastletproxy.RouteSpec{Namespace: id.Namespace, FastletPodUID: id.FastletPodUID, AssignmentAttempt: id.AssignmentAttempt}})
	req.Header.Set(dataplane.HeaderRouteCredential, token)
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, response.Body)
	return response.StatusCode
}

func labRunning(t *testing.T, store *instanceStore, id fastletapi.SandboxIdentity) directvm.InstanceRecord {
	t.Helper()
	record, err := store.FindExact(t.Context(), id)
	require.NoError(t, err)
	require.NotNil(t, record)
	require.Equal(t, directvm.InstancePhaseRunning, record.Phase)
	require.Positive(t, record.PID)
	return *record
}

func checkLabResources(t *testing.T, root string, record directvm.InstanceRecord) *fastletnetwork.Slot {
	t.Helper()
	require.FileExists(t, record.SeparateDisk.Path)
	members, err := os.ReadFile(filepath.Join(record.CgroupPath, "cgroup.procs"))
	require.NoError(t, err)
	require.Equal(t, strconv.Itoa(record.PID), strings.TrimSpace(string(members)))
	launch, err := readLaunch(&record)
	require.NoError(t, err)
	require.NotNil(t, launch)
	networkStore := fastletnetwork.NewFileStateStore(filepath.Join(root, "network"))
	slots, err := networkStore.LoadAll(t.Context())
	require.NoError(t, err)
	require.Len(t, slots, 1)
	slot := slots[0]
	require.Equal(t, record.Allocation.Network.SlotID, slot.ID)
	require.Equal(t, record.Attempt.Identity.RuntimeInstanceID, slot.Owner.RuntimeInstanceID)
	actual, err := os.Stat(fmt.Sprintf("/proc/%d/ns/net", record.PID))
	require.NoError(t, err)
	expected, err := os.Stat(slot.NetNSPath)
	require.NoError(t, err)
	require.True(t, os.SameFile(expected, actual))
	output, err := exec.Command("ip", "-n", slot.NetNSName, "link", "show", "dev", slot.GuestTap).CombinedOutput()
	require.NoError(t, err, "%s", output)
	return slot
}

func labDeleteAndCheck(t *testing.T, client *http.Client, address string, store *instanceStore,
	routes *fastletproxy.Store, record directvm.InstanceRecord, slot *fastletnetwork.Slot) {
	t.Helper()
	req := fastletapi.DeleteSandboxRequest{Identity: record.Attempt.Identity}
	fd, err := unix.PidfdOpen(record.PID, 0)
	require.NoError(t, err)
	defer unix.Close(fd)
	var result fastletapi.DeleteSandboxResponse
	require.Equal(t, http.StatusOK, labPost(t, client, address+labDelete, req, &result), "%+v", result.Error)
	require.Eventually(t, func() bool {
		_, err := store.Current(t.Context(), req.Identity.SandboxUID)
		return errors.Is(err, runtimecontract.ErrSandboxNotFound)
	}, 20*time.Second, 50*time.Millisecond)
	for _, path := range []string{record.Attempt.ControlEndpoint, record.SeparateDisk.Path, record.CgroupPath, slot.NetNSPath} {
		_, err := os.Lstat(path)
		require.ErrorIs(t, err, os.ErrNotExist, "%s", path)
	}
	exited, err := (&ownedProcess{fd: fd}).exited(0)
	require.NoError(t, err)
	require.True(t, exited)
	_, err = routes.Lookup(req.Identity.SandboxUID)
	require.Error(t, err)
	require.Eventually(t, func() bool {
		response, err := client.Get(address + fastletapi.HeartbeatPath)
		if err != nil {
			return false
		}
		defer response.Body.Close()
		var heartbeat fastletapi.HeartbeatResponse
		return json.NewDecoder(response.Body).Decode(&heartbeat) == nil && heartbeat.Admission.Used == 0
	}, 10*time.Second, 50*time.Millisecond)
	require.Equal(t, http.StatusOK, labPost(t, client, address+labDelete, req, &result))
	require.Zero(t, result.Admission.Used)
	t.Logf("deleted attempt=%s: launcher, socket, disk, cgroup, slot and route gone", req.Identity.RuntimeInstanceID)
}

type labEndpoint struct {
	Address       string
	InfraRevision string
}

func startLabFastlet(t *testing.T, root, mode string, sequence int) (string, string, func()) {
	t.Helper()
	executable, err := os.Executable()
	require.NoError(t, err)
	readyFile := filepath.Join(root, "fastlet-address")
	if err := os.Remove(readyFile); err != nil {
		require.ErrorIs(t, err, os.ErrNotExist)
	}
	log, err := os.Create(filepath.Join(root, fmt.Sprintf("fastlet-%d.log", sequence)))
	require.NoError(t, err)
	cmd := exec.Command(executable, "-test.run=^TestDragonballColdBootKVM$", "-test.v")
	cmd.Env = append(os.Environ(), "DB_KVM_FASTLET="+mode)
	cmd.Stdout, cmd.Stderr = log, log
	require.NoError(t, cmd.Start())
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	stop := func() {
		_ = cmd.Process.Kill()
		<-done
		_ = log.Close()
	}
	t.Cleanup(stop)
	var endpoint labEndpoint
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-done:
			body, _ := os.ReadFile(log.Name())
			t.Fatalf("Fastlet child exited: %s", body)
		default:
		}
		if readJSON(readyFile, &endpoint) == nil {
			return "http://" + endpoint.Address, endpoint.InfraRevision, stop
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("Fastlet did not start, see %s", log.Name())
	return "", "", stop
}

func runLabFastlet(t *testing.T, root, pod string, interrupt bool) {
	cgroups, err := podcgroup.NewRuntimeManager(os.Getenv("DB_KVM_CGROUP_ROOT"), pod, podcgroup.RuntimeBudget{
		CPU: resource.MustParse("2"), Memory: resource.MustParse("512Mi"),
	})
	require.NoError(t, err)
	require.NoError(t, cgroups.Prepare())
	network := fastletnetwork.DefaultConfig(1, pod)
	network.PodNamespace, network.PrivateCIDR = labNamespace, labCIDR
	network.EgressDevice = "lo"
	network.StateRoot = filepath.Join(root, "network")
	network.HostNetNSRoot = network.NetNSRoot
	manager, err := fastletnetwork.NewManager(network, fastletnetwork.NewGuestVMNetNSDriver(fastletnetwork.LinuxDriverConfig{}),
		fastletnetwork.NewFileStateStore(network.StateRoot))
	require.NoError(t, err)
	infra := labInfra(t, root)
	cfg := Config{
		PodUID: pod, Namespace: labNamespace, StateRoot: filepath.Join(root, "state"), PrivateCIDR: labCIDR,
		LauncherPath: os.Getenv("DB_LAUNCHER"), KernelPath: os.Getenv("DB_KERNEL"), KernelSHA256: os.Getenv("DB_KVM_KERNEL_SHA256"),
		RootfsPath: os.Getenv("DB_ROOTFS"), RootfsSHA256: os.Getenv("DB_KVM_ROOTFS_SHA256"),
		Network: manager, Cgroups: cgroups, Infra: infra, Storage: labStorage{firecracker.NewLocalFileStorage()},
		GuestInfra: labGuestInfra{firecracker.NewGuestInfraDeliverer(fastletnetwork.ExecRunner{})},
	}
	var wrap func(directvm.VMM) directvm.VMM
	if interrupt {
		wrap = func(v directvm.VMM) directvm.VMM {
			return interruptAfterStart{VMM: v, marker: filepath.Join(root, "boot-confirmed.json")}
		}
	}
	backend, probe, err := openBackend(cfg, wrap)
	require.NoError(t, err)
	report := probe(t.Context())
	require.True(t, report.Ready(), report.Message)
	require.NoError(t, manager.Initialize(t.Context()))
	profile := labProfile()
	sandboxManager, err := fastletsandbox.NewSandboxManagerWithBackend(backend, probe, fastletsandbox.SandboxManagerConfig{
		Capacity: 1, RuntimeName: "dragonball", ResourceProfile: &profile, FastletPodUID: pod, RecoverOnStart: true,
		RoutePublisher: fastletproxy.NewRoutePublisher(fastletproxy.NewControlClient(filepath.Join(root, "proxy.sock"))), InfraManager: infra, InfraRevision: infra.Revision(),
	})
	require.NoError(t, err)
	require.NoError(t, sandboxManager.Recover(t.Context()))
	require.NoError(t, sandboxManager.PrepareInfra(t.Context()))
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	require.NoError(t, writeJSON(filepath.Join(root, "fastlet-address"), labEndpoint{Address: listener.Addr().String(), InfraRevision: infra.Revision()}))
	require.NoError(t, fastletserver.NewFastletServer(listener.Addr().String(), sandboxManager).Serve(listener))
}

type interruptAfterStart struct {
	directvm.VMM
	marker string
}

func (v interruptAfterStart) Start(ctx context.Context, spec directvm.VMStartSpec) error {
	if err := v.VMM.Start(ctx, spec); err != nil {
		return err
	}
	obs, err := v.VMM.Inspect(ctx, spec.VM, spec.Boot)
	if err != nil {
		return err
	}
	if !obs.BootVerified {
		return fmt.Errorf("Dragonball not running: %+v", obs)
	}
	if err := writeJSON(v.marker, obs.PID); err != nil {
		return err
	}
	<-ctx.Done()
	return ctx.Err()
}

func labInfra(t *testing.T, root string) *fastletinfra.Manager {
	t.Helper()
	infraRoot := filepath.Join(root, "infra")
	store, err := fastletinfra.NewArtifactStore(infraRoot, infraRoot)
	require.NoError(t, err)
	component := infracatalog.Component{
		Name: "execd", Delivery: runtimecatalog.InfraDeliveryGuestCopy,
		Artifact: infracatalog.Artifact{
			Source: infracatalog.ArtifactSource{Type: infracatalog.SourceArchive, Reference: "https://localhost/execd.tar.gz",
				Digest: "sha256:" + os.Getenv("DB_KVM_ARCHIVE_SHA256")},
			Mappings: []infracatalog.ArtifactMapping{{SourcePath: "/execd", TargetPath: "/.fast/components/execd/execd"}},
		},
		Process: infracatalog.Process{
			Command:       []string{"/.fast/components/execd/execd", "--port", "44772"},
			RestartPolicy: infracatalog.RestartOnFailure,
			Readiness:     infracatalog.ReadinessProbe{Type: infracatalog.ProbeHTTP, Path: "/ping", Timeout: 15 * time.Second},
		},
		Endpoint: infracatalog.Endpoint{Protocol: "HTTP", Port: labPort},
	}
	manager, err := fastletinfra.NewManagerWithConfig(fastletinfra.ManagerConfig{
		Plan:           infracatalog.Plan{Components: []infracatalog.Component{component}},
		RuntimeProfile: runtimecatalog.RuntimeProfile{Name: "dragonball"}, Store: store,
		Resolver: labArchive(filepath.Join(root, "execd.tar.gz")), SandboxInitPath: filepath.Join(root, "sandbox-init"),
	})
	require.NoError(t, err)
	return manager
}

type labArchive string

func (a labArchive) Prepare(ctx context.Context, source infracatalog.ArtifactSource, store *fastletinfra.ArtifactStore) (fastletinfra.PreparedSource, error) {
	return store.StageTree(ctx, source.Digest, true, true, func() (io.ReadCloser, error) { return os.Open(string(a)) })
}

type labStorage struct{ *firecracker.LocalFileStorage }

func (s labStorage) Prepare(ctx context.Context, ref directvm.DiskRef, source directvm.ArtifactRef) (directvm.DiskAttachment, error) {
	path, err := s.LocalFileStorage.Prepare(ctx, ref.Path, source.Ref)
	return directvm.DiskAttachment{Ref: ref, Path: path}, err
}

func (s labStorage) Recover(ctx context.Context, ref directvm.DiskRef) (directvm.DiskAttachment, error) {
	path, err := s.LocalFileStorage.Recover(ctx, ref.Path)
	return directvm.DiskAttachment{Ref: ref, Path: path}, err
}

func (s labStorage) Release(ctx context.Context, ref directvm.DiskRef) error {
	if err := s.LocalFileStorage.Release(ctx, ref.Path); err != nil {
		return err
	}
	dir := filepath.Dir(ref.Path)
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	prefix := "." + filepath.Base(ref.Path) + ".tmp-"
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasPrefix(entry.Name(), prefix) {
			if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil {
				return err
			}
		}
	}
	return nil
}

type labGuestInfra struct {
	*firecracker.GuestInfraDeliverer
}

func (g labGuestInfra) DeliverOffline(ctx context.Context, _ directvm.VMRef, disk directvm.DiskAttachment, prepared fastletinfra.PreparedInstance) error {
	return g.Deliver(ctx, disk.Path, prepared, false)
}
