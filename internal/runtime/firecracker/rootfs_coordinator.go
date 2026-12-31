package firecracker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"fast-sandbox/internal/artifacts"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/guestcontrol"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	agentpull "fast-sandbox/internal/runtime/firecracker/agent"
	"fast-sandbox/internal/ublkd"
	volumecontract "fast-sandbox/internal/volume/contract"
)

var (
	verifyCaptureProcessIdentity = captureProcessIdentity
	verifyCaptureNativeIdentity  = captureNativeIdentity
	resolveCaptureDrivePath      = defaultResolveCaptureDrivePath
)

func defaultResolveCaptureDrivePath(pid int, drivePath string) string {
	if filepath.IsAbs(drivePath) {
		return filepath.Join(fmt.Sprintf("/proc/%d/root", pid), drivePath)
	}
	return filepath.Join(fmt.Sprintf("/proc/%d/cwd", pid), drivePath)
}

type vmConfigDrive struct {
	DriveID  string `json:"drive_id"`
	Path     string `json:"path_on_host"`
	Engine   string `json:"io_engine"`
	IsRoot   bool   `json:"is_root_device"`
	ReadOnly bool   `json:"is_read_only"`
}

func isAllowedCaptureVolumeDrive(d vmConfigDrive, persistedVolumes []volumecontract.PersistedVolumeAttachment) bool {
	if d.IsRoot || d.Path == "" {
		return false
	}
	cleaned := filepath.Clean(d.Path)
	if cleaned == d.Path {
		const prefix = "/" + jailerVolumesDir + "/vol-"
		const suffix = ".img"
		if strings.HasPrefix(d.Path, prefix) && strings.HasSuffix(d.Path, suffix) {
			idx := d.Path[len(prefix) : len(d.Path)-len(suffix)]
			if isASCIIDigits(idx) && (d.DriveID == "" || d.DriveID == "vol_"+idx) {
				return true
			}
		}
	}
	for i, vol := range persistedVolumes {
		if vol.HostSource != "" && filepath.Clean(vol.HostSource) == cleaned &&
			(d.DriveID == "" || d.DriveID == volumeDriveID(i)) {
			return true
		}
	}
	return false
}

func isASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func selectRootfsCaptureDrive(drives []vmConfigDrive, persistedVolumes []volumecontract.PersistedVolumeAttachment) (vmConfigDrive, error) {
	var (
		rootfs      vmConfigDrive
		rootfsCount int
	)
	for _, drive := range drives {
		if isAllowedCaptureVolumeDrive(drive, persistedVolumes) {
			continue
		}
		rootfsCount++
		rootfs = drive
	}
	if rootfsCount != 1 || rootfs.ReadOnly {
		return vmConfigDrive{}, fmt.Errorf("%w: capture requires one writable rootfs drive", errCaptureIdentityMismatch)
	}
	return rootfs, nil
}

func captureFileHash(path string) (string, error) {
	f, e := os.Open(path)
	if e != nil {
		return "", e
	}
	defer f.Close()
	h := sha256.New()
	if _, e = io.Copy(h, f); e != nil {
		return "", e
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

type productionCaptureLease struct {
	stateRoot  string
	ociRoot    string
	apiAddress string
	state      *SandboxState
	client     *Client
	device     *os.File
	record     captureRecord
	journal    *captureJournal
	boundary   rootfsCaptureBoundary
}

func (l *productionCaptureLease) resolvedStateRoot() string {
	return l.stateRoot
}

func (l *productionCaptureLease) resolvedOCIRoot() string {
	return l.ociRoot
}

func (l *productionCaptureLease) resolvedAPIAddress(current *SandboxState) string {
	if l.apiAddress != "" {
		return l.apiAddress
	}
	return current.APIAddress
}

func (l *productionCaptureLease) VerifyIdentity(ctx context.Context, r captureRecord) error {
	if r.Owner == nil || !runtimecontract.SameRuntimeIdentity(*r.Owner, l.state.Config.Identity) {
		return fmt.Errorf("%w: capture durable owner differs from source", errCaptureIdentityMismatch)
	}
	current, err := loadState(filepath.Join(l.resolvedStateRoot(), sandboxStateDir, l.state.Config.Identity.SandboxUID))
	if err != nil {
		return err
	}
	if !runtimecontract.SameRuntimeIdentity(current.Config.Identity, l.state.Config.Identity) || current.PID != l.state.PID || current.APIAddress != l.state.APIAddress {
		return fmt.Errorf("%w: capture runtime ownership changed", errCaptureIdentityMismatch)
	}
	identity, err := verifyCaptureProcessIdentity(ctx, l.resolvedAPIAddress(current), current.PID)
	if err != nil {
		return err
	}
	if identity != r.Incarnation {
		return fmt.Errorf("%w: capture VMM incarnation changed", errCaptureIdentityMismatch)
	}
	var config struct {
		Drives []vmConfigDrive `json:"drives"`
	}
	if err = l.client.do(ctx, "GET", "/vm/config", nil, &config); err != nil {
		return err
	}
	rootDrive, err := selectRootfsCaptureDrive(config.Drives, current.Volumes)
	if err != nil {
		return err
	}
	path := resolveCaptureDrivePath(current.PID, rootDrive.Path)
	actual, err := os.Stat(path)
	if err != nil {
		return err
	}
	held, err := l.device.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(actual, held) {
		return fmt.Errorf("%w: capture drive is not the owned block device", errCaptureIdentityMismatch)
	}
	if r.Backend == captureBackendNative {
		dev, ino, err := verifyCaptureNativeIdentity(l.device)
		if err != nil {
			return err
		}
		if dev != r.FileDevice || ino != r.FileInode {
			return fmt.Errorf("%w: native rootfs inode changed", errCaptureIdentityMismatch)
		}
	} else if actual.Mode()&os.ModeDevice == 0 || actual.Mode()&os.ModeCharDevice != 0 {
		return fmt.Errorf("%w: capture drive is not a block device", errCaptureIdentityMismatch)
	}
	expected, err := os.Stat(r.Device)
	if err != nil {
		return err
	}
	if !os.SameFile(expected, held) {
		return fmt.Errorf("%w: capture device ownership changed", errCaptureIdentityMismatch)
	}
	engine := rootDrive.Engine
	if engine == "" {
		engine = "Sync"
	}
	l.boundary = rootfsCaptureBoundary{IOEngine: engine, Filesystem: rootfsFilesystem, FilesystemExclusive: true}
	return l.boundary.validate()
}

func (l *productionCaptureLease) Verify(ctx context.Context) (rootfsCaptureBoundary, error) {
	if err := l.VerifyIdentity(ctx, l.record); err != nil {
		return rootfsCaptureBoundary{}, err
	}
	if l.record.Backend != captureBackendNative {
		// A block-device rootfs.dev is insufficient to copy upper: verify that the daemon binds the device to the same config.
		devices, err := ublkd.ListSocket(ctx, filepath.Join(runtimecatalog.OCISocketDir, "ublkd.sock"))
		if err != nil {
			return rootfsCaptureBoundary{}, err
		}
		held, err := l.device.Stat()
		if err != nil {
			return rootfsCaptureBoundary{}, err
		}
		expectedConfig := filepath.Join(l.resolvedOCIRoot(), "sandboxes", l.state.Config.Identity.SandboxUID, "rootfs.config.v1.json")
		matched := false
		for _, dev := range devices {
			actual, e := os.Stat(dev.Dev)
			if e == nil && os.SameFile(actual, held) && dev.Config == expectedConfig && dev.Writable && dev.State == "running" && dev.Mode == "exclusive" {
				matched = true
			}
		}
		if !matched {
			return rootfsCaptureBoundary{}, errors.New("OverlayBD device is not exclusively bound to the captured upper config")
		}
	}
	state, err := l.client.VMState(ctx)
	if err != nil {
		return rootfsCaptureBoundary{}, err
	}
	if state != vmRunning {
		return rootfsCaptureBoundary{}, errors.New("capture source must be Running")
	}
	return l.boundary, nil
}

func (l *productionCaptureLease) VMState(ctx context.Context) (string, error) {
	return l.client.VMState(ctx)
}
func (l *productionCaptureLease) Resume(ctx context.Context) error { return l.client.Resume(ctx) }
func (l *productionCaptureLease) Release() error                   { return nil } // This adapter does not own the lock; the coordinator releases the outer lock after the staging handoff.
func (l *productionCaptureLease) Quarantine(err error) error       { return l.journal.Quarantine(err) }

func captureGuestForVM(ctx context.Context, pid int, m artifacts.VMManifest, c *Client) (guestcontrol.Client, guestcontrol.Response, error) {
	var empty guestcontrol.Response
	guest, err := resolveCaptureGuestByPID(ctx, pid, m.GuestControl, c)
	if err != nil {
		return guest, empty, err
	}
	caps, err := guest.Call(ctx, guestcontrol.Request{Protocol: guestcontrol.Protocol, Method: guestControlMethodCapabilities})
	if err != nil {
		return guest, caps, err
	}
	if err := validateCaptureHelper(m.GuestControl, caps); err != nil {
		return guest, caps, err
	}
	if caps.ProtectedMount != "/" || caps.Filesystem != rootfsFilesystem || caps.MaxLeaseMillis < 10000 || caps.Generation == math.MaxUint64 {
		return guest, caps, errors.New("guest root protection is incompatible")
	}
	return guest, caps, nil
}

var (
	errGuestControlUnsupported = errors.New("template missing supported guest control")
	errGuestControlNoVSock     = errors.New("VMM has no vsock device")
)

// Capture and restart recovery share actual vsock path resolution; the Guest need not be running here.
func resolveCaptureGuestByPID(ctx context.Context, pid int, gc *artifacts.VMGuestControl, c *Client) (guestcontrol.Client, error) {
	if gc == nil || gc.Port != 1234 {
		return guestcontrol.Client{}, errGuestControlUnsupported
	}
	var config struct {
		VSock *struct {
			Path string `json:"uds_path"`
		} `json:"vsock"`
	}
	if err := c.do(ctx, "GET", "/vm/config", nil, &config); err != nil {
		return guestcontrol.Client{}, err
	}
	if config.VSock == nil {
		return guestcontrol.Client{}, errGuestControlNoVSock
	}
	// Restore may retain a build-time socket name; use the actual VMM configuration rather than guessing a new path.
	socket := config.VSock.Path
	if filepath.IsAbs(socket) {
		socket = filepath.Join(fmt.Sprintf("/proc/%d/root", pid), socket)
	} else {
		socket = filepath.Join(fmt.Sprintf("/proc/%d/cwd", pid), socket)
	}
	return guestcontrol.Client{SocketPath: socket, Port: gc.Port, Timeout: 2 * time.Second}, nil
}

// Record admitted quotas separately from guest hardware, dropping stale parent limits.
func setSnapshotResourceLimits(platform map[string]json.RawMessage, limits fastletapi.SandboxRuntimeLimits) error {
	// Legacy instances can lack recorded limits. Never replay their parent's quota.
	if limits.CPU == "" && limits.Memory == "" {
		delete(platform, "resourceLimits")
		return nil
	}
	raw, err := json.Marshal(artifacts.VMResourceLimits{CPU: limits.CPU, Memory: limits.Memory})
	if err == nil {
		platform["resourceLimits"] = raw
	}
	return err
}

// Preserve upstream extension fields when updating metadata owned by this capture.
func marshalRootfsSnapshotManifest(source []byte, manifest artifacts.VMManifest, limits fastletapi.SandboxRuntimeLimits) ([]byte, error) {
	if err := manifest.Validate(); err != nil {
		return nil, err
	}
	var document map[string]json.RawMessage
	if err := json.Unmarshal(source, &document); err != nil {
		return nil, err
	}
	if err := setSnapshotMachineShape(document, manifest.Machine); err != nil {
		return nil, err
	}
	platform := map[string]json.RawMessage{}
	if raw := document["platform"]; len(raw) > 0 && string(raw) != "null" {
		if err := json.Unmarshal(raw, &platform); err != nil {
			return nil, err
		}
	}
	delete(platform, "checkpoint")
	delete(platform, "pausedVolumes")
	if err := setSnapshotResourceLimits(platform, limits); err != nil {
		return nil, err
	}
	delete(platform, "stateFiles")
	platform["snapshotMode"] = json.RawMessage(`"rootfsOnly"`)
	if len(manifest.Platform.StateFiles) > 0 {
		raw, err := json.Marshal(manifest.Platform.StateFiles)
		if err != nil {
			return nil, err
		}
		platform["stateFiles"] = raw
	}
	raw, err := json.Marshal(platform)
	if err != nil {
		return nil, err
	}
	document["platform"] = raw
	if err := setSnapshotKernelProvenance(document, manifest.Kernel.SHA256, manifest.Kernel.Cmdline); err != nil {
		return nil, err
	}
	delete(document, "memorySnapshot")
	delete(document, "files")
	if len(manifest.Files) > 0 {
		files, err := json.Marshal(manifest.Files)
		if err != nil {
			return nil, err
		}
		document["files"] = files
	}
	return json.MarshalIndent(document, "", "  ")
}

func writeRootfsCapturedManifest(staging string, raw []byte, manifest artifacts.VMManifest, limits fastletapi.SandboxRuntimeLimits) (map[string]agentpull.VerifiedFile, error) {
	var err error
	if manifest.Platform == nil {
		manifest.Platform = &artifacts.VMPlatform{}
	} else {
		platformCopy := *manifest.Platform
		manifest.Platform = &platformCopy
	}
	manifest.Platform.SnapshotMode = "rootfsOnly"
	manifest.Platform.Checkpoint = nil
	manifest.Platform.PausedVolumes = nil
	manifest.Platform.StateFiles = nil
	manifest.MemorySnapshot = nil
	manifest.Files = nil
	// A native cut owns an entire disk file; OCI cuts own upper metadata instead.
	hashCache := map[string]string{}
	verified := map[string]agentpull.VerifiedFile{}
	rootfsPath := filepath.Join(staging, publishedRootfsName)
	if _, err := os.Stat(rootfsPath); err == nil {
		sum, size, tracked, err := agentpull.HashAndTrackFile(rootfsPath)
		if err != nil {
			return nil, err
		}
		hashCache[rootfsPath] = sum
		verified[publishedRootfsName] = tracked
		manifest.Files = map[string]artifacts.ManifestFile{
			publishedRootfsName: {SHA256: sum, SizeBytes: size},
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	for _, name := range []string{vaultBundleName, policyBundleName} {
		bundlePath := filepath.Join(staging, name)
		if _, e := os.Stat(bundlePath); e == nil {
			sum, size, tracked, e := agentpull.HashAndTrackFile(bundlePath)
			if e != nil {
				return nil, e
			}
			hashCache[bundlePath] = sum
			verified[name] = tracked
			if manifest.Platform.StateFiles == nil {
				manifest.Platform.StateFiles = map[string]artifacts.ManifestFile{}
			}
			manifest.Platform.StateFiles[name] = artifacts.ManifestFile{SHA256: sum, SizeBytes: size}
		} else if !os.IsNotExist(e) {
			return nil, e
		}
	}
	if len(manifest.Files) > 0 {
		names := []string{publishedRootfsName}
		for _, name := range []string{vaultBundleName, policyBundleName} {
			if _, ok := manifest.Platform.StateFiles[name]; ok {
				names = append(names, name)
			}
		}
		if err := artifacts.WriteSHA256SUMS(staging, names, hashCache); err != nil {
			return nil, err
		}
	}
	metadata, err := marshalRootfsSnapshotManifest(raw, manifest, limits)
	if err != nil {
		return nil, err
	}
	if err = os.WriteFile(filepath.Join(staging, snapshotManifestName), metadata, 0o600); err != nil {
		return nil, err
	}
	return verified, nil
}

func prepareRootfsJournal(dir string, record captureRecord) (*captureJournal, error) {
	journalPath := filepath.Join(dir, "rootfs-capture")
	if old, e := loadCaptureJournal(journalPath); e == nil && old.record.Phase == captureRecovered {
		if !old.record.PublicationOwned {
			if _, err := os.Lstat(old.record.Staging); !os.IsNotExist(err) {
				return nil, errors.New("unpublished capture staging must be cleaned before replacing journal")
			}
		}
		if err := os.RemoveAll(journalPath); err != nil {
			return nil, err
		}
		if err := syncCaptureDirectory(dir); err != nil {
			return nil, err
		}
	}
	journal, err := newCaptureJournal(journalPath, record)
	if err != nil {
		return nil, err
	}
	return journal, nil
}

const (
	captureBackendNative     = "native"
	vmPaused                 = "Paused"
	vmRunning                = "Running"
	rootfsDeviceName         = "rootfs.dev"
	rootfsFirecrackerVersion = "1.16.1"
	rootfsFilesystem         = "ext4"
)

func qualifyBootKernel(actual, qualified string) error {
	if actual == "" {
		return errors.New("running kernel provenance is missing; rebuild legacy Full templates and recreate the sandbox")
	}
	if actual != qualified {
		return errors.New("running guest kernel does not match qualified artifact")
	}
	return nil
}

func validateCaptureHelper(expected *artifacts.VMGuestControl, actual guestcontrol.Response) error {
	if expected == nil || actual.HelperVersion == "" || actual.HelperVersion != expected.HelperVersion {
		return errors.New("running helper version does not match template; rebuild with a verified helper")
	}
	return nil
}

func recordRootfsBootMetadata(manifest *artifacts.VMManifest, state *SandboxState, helperVersion string) error {
	// A mutable source tag may now select a different transport and kernel command line.
	cmdline := state.bootKernelCmdline()
	if cmdline == "" && manifest.Machine.PCIEnabled != state.BootPCIEnabled {
		return errors.New("source PCI setting differs from the running VM and its boot kernel command line is missing")
	}
	if state.Config.Desired.RootfsBootDigest != "" {
		if state.BootMachine == nil {
			return errors.New("missing actual rootfs boot machine")
		}
		manifest.Machine.VCPUCount, manifest.Machine.MemoryMiB = state.BootMachine.VCPUCount, state.BootMachine.MemoryMiB
	}
	manifest.Machine.PCIEnabled = state.BootPCIEnabled
	if cmdline != "" {
		manifest.Kernel.Cmdline = cmdline
	}
	manifest.Kernel.SHA256 = state.BootKernelSHA256
	manifest.GuestControl.HelperVersion = helperVersion
	return nil
}

func checkCaptureFenceInDir(sandboxDir, id string) error {
	directory := filepath.Join(sandboxDir, "rootfs-capture")
	if _, err := os.Lstat(directory); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	journal, err := loadCaptureJournal(directory)
	if err == nil && journal.record.Phase != captureRecovered && journal.record.Phase != captureAborted {
		err = fmt.Errorf("rootfs capture requires reconciliation (%s)", journal.record.Phase)
	}
	if err != nil {
		return fmt.Errorf("sandbox %s capture fence: %w", id, err)
	}
	return nil
}
