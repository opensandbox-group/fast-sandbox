// Package ocistorage describes the per-Sandbox OverlayBD attachment persisted by fsb-vm.
package ocistorage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/ocitemplate"
	"fast-sandbox/internal/ublkd"
)

const (
	StateFileName    = "state.json"
	BundleDirName    = "mnt"
	RootfsConfigName = "rootfs.config.v1.json"
	UpperDirName     = "upper"
	ManifestName     = "manifest.json"
)

// Layout addresses a single attachment under its caller's ownership scope.
type Layout struct {
	Home         string
	BundleDir    string
	RootfsConfig string
	UpperDir     string
}

func NewLayout(home string) Layout {
	return Layout{
		Home:         home,
		BundleDir:    filepath.Join(home, BundleDirName),
		RootfsConfig: filepath.Join(home, RootfsConfigName),
		UpperDir:     filepath.Join(home, UpperDirName),
	}
}

// State is a read-only view of the attachment record. An incomplete record
// can still own resources for cleanup even when it lacks a rootfs device path.
type attachmentDevice struct {
	Path   string `json:"dev_path"`
	Config string `json:"config"`
}

// AttachmentOwner is recorded by fsb-vm before an external runtime can acquire devices.
type AttachmentOwner struct {
	Owner string `json:"attachment_owner,omitempty"`
}

type State struct {
	AttachmentOwner
	Snapfiles *attachmentDevice `json:"snapfiles_device,omitempty"`
	Rootfs    struct {
		Path string `json:"dev_path"`
	} `json:"rootfs_device"`
	RootfsMetadataSHA256      string          `json:"rootfs_metadata_sha256"`
	RootfsBaseLayers          int             `json:"rootfs_base_layers"`
	SharedSnapfiles           string          `json:"shared_snapfiles,omitempty"`
	SnapfilesBaseLayers       int             `json:"snapfiles_base_layers,omitempty"`
	SnapfilesVirtualSizeBytes int64           `json:"snapfiles_vsize_bytes,omitempty"`
	TemplateMetadata          json.RawMessage `json:"template_metadata"`
	VMM                       json.RawMessage `json:"vmm"`
}

func (l Layout) ReadState() (State, error) {
	path := filepath.Join(l.Home, StateFileName)
	raw, err := os.ReadFile(path)
	if err != nil {
		return State{}, err
	}
	var state State
	if err = json.Unmarshal(raw, &state); err != nil {
		return State{}, fmt.Errorf("parse sandbox state %s: %w", path, err)
	}
	return state, nil
}

// VerifyBootDevices checks the exact live devices and the lease on shared snapshot files.
func (l Layout) VerifyBootDevices(state State, devices []ublkd.Device) error {
	if !hasBootDevice(devices, l.RootfsConfig, state.Rootfs.Path) {
		return fmt.Errorf("no verified OverlayBD attachment for %s", l.RootfsConfig)
	}
	if state.RootfsMetadataSHA256 != "" {
		raw, err := l.ReadManifest()
		if err != nil {
			return err
		}
		if artifacts.SHA256Of(raw) != state.RootfsMetadataSHA256 {
			return errors.New("materialized rootfs manifest checksum mismatch")
		}
		return nil
	}
	return l.verifySnapfilesLease(state, devices)
}

func hasBootDevice(devices []ublkd.Device, config, path string) bool {
	for _, device := range devices {
		if path != "" && device.Dev == path && device.Config == config {
			return true
		}
	}
	return false
}

func (l Layout) verifySnapfilesLease(state State, devices []ublkd.Device) error {
	key := state.SharedSnapfiles
	if key == "" {
		if state.Snapfiles != nil && hasBootDevice(devices, filepath.Join(l.Home, "snapfiles.config.v1.json"), state.Snapfiles.Path) {
			return nil
		}
		return errors.New("missing snapfiles lease")
	}
	if filepath.Base(key) != key || key == "." || key == ".." {
		return fmt.Errorf("invalid snapfiles lease %q", key)
	}
	shared := filepath.Join(filepath.Dir(l.Home), ".snapfiles", key)
	target, err := os.Readlink(l.BundleDir)
	if err != nil {
		return err
	}
	if target != filepath.Join(shared, BundleDirName) {
		return errors.New("snapfiles alias does not match lease")
	}
	raw, err := os.ReadFile(filepath.Join(shared, StateFileName))
	if err != nil {
		return err
	}
	var generation struct {
		RootfsOnly bool              `json:"rootfs_only"`
		Device     *attachmentDevice `json:"device"`
	}
	if err := json.Unmarshal(raw, &generation); err != nil {
		return err
	}
	if generation.Device == nil && generation.RootfsOnly {
		info, err := os.Stat(filepath.Join(target, ManifestName))
		if err != nil {
			return err
		}
		if info.Mode().IsRegular() {
			return nil
		}
	}
	if generation.Device != nil && hasBootDevice(devices, filepath.Join(shared, "snapfiles.config.v1.json"), generation.Device.Path) {
		return nil
	}
	return fmt.Errorf("no verified snapfiles device for lease %s", key)
}

func (l Layout) ReadManifest() ([]byte, error) {
	return os.ReadFile(filepath.Join(l.BundleDir, ManifestName))
}

// OverlayBDBSConfig is overlaybd's device config (config.v1.json). The schema
// matches accelerated-container-image pkg/types/types.go so the generated
// files are consumable by the same overlaybd runtime (ADR-003). A config with
// an empty upper describes a read-only device; a populated upper makes the
// device writable.
type OverlayBDBSConfig struct {
	RepoBlobURL string                   `json:"repoBlobUrl"`
	Lowers      []OverlayBDBSConfigLower `json:"lowers"`
	Upper       OverlayBDBSConfigUpper   `json:"upper"`
	ResultFile  string                   `json:"resultFile"`
}

// OverlayBDBSConfigLower is a lower layer entry. Remote layers are addressed
// by digest+size and fetched from RepoBlobURL at runtime.
type OverlayBDBSConfigLower struct {
	Digest string `json:"digest,omitempty"`
	Size   int64  `json:"size,omitempty"`
	File   string `json:"file,omitempty"`
	Dir    string `json:"dir,omitempty"`
}

// OverlayBDBSConfigUpper is the writable top layer (index/data on the local
// filesystem). Vsize is the virtual device size in GiB. When CreateIfMissing is
// true, overlaybd-ublkd creates the empty LSMT RW upper layer in-process via
// LSMT::create_file_rw (containerd/overlaybd#487) instead of spawning an
// external overlaybd-create subprocess on the hot create path.
type OverlayBDBSConfigUpper struct {
	Index           string `json:"index,omitempty"`
	Data            string `json:"data,omitempty"`
	Vsize           int    `json:"vsize,omitempty"`
	CreateIfMissing bool   `json:"createIfMissing,omitempty"`
	RWType          string `json:"rwType,omitempty"`
}

func (l Layout) readWritableRootfsConfig() (OverlayBDBSConfig, error) {
	raw, err := os.ReadFile(l.RootfsConfig)
	if err != nil {
		return OverlayBDBSConfig{}, err
	}
	var config OverlayBDBSConfig
	if err = json.Unmarshal(raw, &config); err != nil {
		return OverlayBDBSConfig{}, fmt.Errorf("parse rootfs config %s: %w", l.RootfsConfig, err)
	}
	for _, path := range []string{config.Upper.Data, config.Upper.Index} {
		relative, err := filepath.Rel(l.UpperDir, path)
		if err != nil || relative == "." || !filepath.IsLocal(relative) {
			return OverlayBDBSConfig{}, fmt.Errorf("rootfs upper outside sandbox directory")
		}
	}
	return config, nil
}

// WritableUpper resolves both files from this attachment's persisted config.
func (l Layout) WritableUpper() (OverlayBDBSConfigUpper, error) {
	config, err := l.readWritableRootfsConfig()
	return config.Upper, err
}

// StageRootfsUpper stages the owned writable layer and the metadata needed to
// repack it. The caller must keep the guest quiesced and the drive flushed
// throughout staging and use a directory private to this capture.
func (l Layout) StageRootfsUpper(ctx context.Context, staging string, virtualSizeBytes int64, stageFile func(context.Context, string, string) error) error {
	config, err := l.readWritableRootfsConfig()
	if err != nil {
		return err
	}
	repository, err := repositoryFromBlobURL(config.RepoBlobURL)
	if err != nil {
		return err
	}
	if virtualSizeBytes <= 0 {
		return errors.New("rootfs virtual size must be positive")
	}
	upper := ocitemplate.RootfsUpper{Repository: repository, VirtualSizeBytes: virtualSizeBytes}
	for _, lower := range config.Lowers {
		upper.Lowers = append(upper.Lowers, oci.Descriptor{MediaType: ocitemplate.OverlayBDLayerMediaType, Digest: digest.Digest(lower.Digest), Size: lower.Size})
	}
	// The template base boundary was recorded at attach time from the
	// published rootfs manifest; carrying it into the upper keeps the squash
	// policy from ever merging shared template base layers.
	state, err := l.ReadState()
	if err != nil {
		return err
	}
	upper.BaseLayers = state.RootfsBaseLayers
	if err = upper.Validate(); err != nil {
		return err
	}
	for _, entry := range []struct{ source, name string }{{config.Upper.Data, ocitemplate.UpperDataName}, {config.Upper.Index, ocitemplate.UpperIndexName}} {
		if err = stageFile(ctx, entry.source, filepath.Join(staging, entry.name)); err != nil {
			return err
		}
	}
	raw, err := json.Marshal(upper)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(staging, ocitemplate.RootfsUpperName), raw, 0600)
}

func repositoryFromBlobURL(blobURL string) (string, error) {
	endpoint, err := url.Parse(blobURL)
	if err != nil || endpoint.Host == "" || !strings.HasPrefix(endpoint.Path, "/v2/") || !strings.HasSuffix(endpoint.Path, "/blobs") {
		return "", fmt.Errorf("invalid OverlayBD parent blob URL")
	}
	return endpoint.Host + strings.TrimSuffix(strings.TrimPrefix(endpoint.Path, "/v2"), "/blobs"), nil
}

// ReadSnapfilesParent inspects the shared snapfiles lease recorded by fsb-vm
// at create time so a Diff memory snapshot can build a layered snapfiles image
// without re-writing untouched parent memory blocks. Returns ok=false when the
// sandbox has no OverlayBD snapfiles parent (e.g. a RootfsOnly boot).
func (l Layout) ReadSnapfilesParent() (ocitemplate.SnapfilesParent, bool, error) {
	state, err := l.ReadState()
	if err != nil {
		return ocitemplate.SnapfilesParent{}, false, err
	}
	key := state.SharedSnapfiles
	if key == "" {
		return ocitemplate.SnapfilesParent{}, false, nil
	}
	if filepath.Base(key) != key || key == "." || key == ".." || strings.ContainsAny(key, `/\`) {
		return ocitemplate.SnapfilesParent{}, false, fmt.Errorf("invalid shared snapfiles key %q", key)
	}
	sharedHome := filepath.Join(filepath.Dir(l.Home), ".snapfiles", key)
	vsizeBytes := state.SnapfilesVirtualSizeBytes
	if vsizeBytes <= 0 {
		if sharedRaw, readErr := os.ReadFile(filepath.Join(sharedHome, StateFileName)); readErr == nil {
			var shared struct {
				VirtualSizeBytes int64 `json:"virtual_size_bytes,omitempty"`
				RootfsOnly       bool  `json:"rootfs_only,omitempty"`
			}
			if json.Unmarshal(sharedRaw, &shared) == nil {
				if shared.RootfsOnly {
					return ocitemplate.SnapfilesParent{}, false, nil
				}
				vsizeBytes = shared.VirtualSizeBytes
			}
		}
	}
	if vsizeBytes <= 0 {
		return ocitemplate.SnapfilesParent{}, false, nil
	}
	configRaw, err := os.ReadFile(filepath.Join(sharedHome, "snapfiles.config.v1.json"))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ocitemplate.SnapfilesParent{}, false, nil
		}
		return ocitemplate.SnapfilesParent{}, false, err
	}
	var config OverlayBDBSConfig
	if err = json.Unmarshal(configRaw, &config); err != nil {
		return ocitemplate.SnapfilesParent{}, false, err
	}
	repository, err := repositoryFromBlobURL(config.RepoBlobURL)
	if err != nil {
		return ocitemplate.SnapfilesParent{}, false, err
	}
	parent := ocitemplate.SnapfilesParent{
		Repository:       repository,
		VirtualSizeBytes: vsizeBytes,
		BaseLayers:       state.SnapfilesBaseLayers,
	}
	for _, lower := range config.Lowers {
		parent.Lowers = append(parent.Lowers, oci.Descriptor{
			MediaType: ocitemplate.OverlayBDLayerMediaType,
			Digest:    digest.Digest(lower.Digest),
			Size:      lower.Size,
		})
	}
	if err = parent.Validate(); err != nil {
		return ocitemplate.SnapfilesParent{}, false, err
	}
	return parent, true, nil
}

// LockAttachment uses the same per-Sandbox file for CLI mutation and VM capture.
// The inode must remain in place across cleanup and retries.
func (l Layout) LockAttachment(exclusive bool) (func(), error) {
	dir := filepath.Join(filepath.Dir(l.Home), ".locks")
	if err := os.MkdirAll(dir, 0750); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(filepath.Join(dir, filepath.Base(l.Home)+".lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	how := syscall.LOCK_SH
	if exclusive {
		how = syscall.LOCK_EX
	}
	if err := syscall.Flock(int(file.Fd()), how|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		return nil, err
	}
	return func() { _ = file.Close() }, nil
}

// RootfsCutter pins the verified writable attachment against concurrent fsb-vm teardown.
type RootfsCutter struct {
	layout   Layout
	size     int64
	copyFile func(context.Context, string, string) error
	unlock   func()
}

func (l Layout) BindRootfs(ctx context.Context, owner string, device *os.File, socket string, copyFile func(context.Context, string, string) error) (*RootfsCutter, error) {
	unlock, err := l.LockAttachment(false)
	if err != nil {
		return nil, err
	}
	if err = l.verifyWritable(ctx, owner, device, socket); err != nil {
		unlock()
		return nil, err
	}
	raw, err := l.ReadManifest()
	if err == nil {
		manifest, decodeErr := artifacts.DecodeVMManifest(raw)
		if decodeErr == nil {
			return &RootfsCutter{layout: l, unlock: unlock, size: manifest.Machine.RootfsSizeMiB << 20, copyFile: copyFile}, nil
		}
		err = decodeErr
	}
	unlock()
	return nil, err
}

func (l Layout) verifyWritable(ctx context.Context, owner string, device *os.File, socket string) error {
	record, err := l.ReadState()
	if err != nil {
		return err
	}
	if record.Owner != owner {
		return errors.New("OverlayBD attachment owner changed")
	}
	held, err := device.Stat()
	if err != nil {
		return err
	}
	devices, err := ublkd.ListSocket(ctx, socket)
	if err != nil {
		return err
	}
	if err = l.VerifyBootDevices(record, devices); err != nil {
		return err
	}
	for _, current := range devices {
		if current.Config != l.RootfsConfig || !current.Writable || current.State != "running" || current.Mode != "exclusive" {
			continue
		}
		info, err := os.Stat(current.Dev)
		if err == nil && os.SameFile(info, held) {
			return nil
		}
	}
	return errors.New("OverlayBD writable attachment does not match the open root disk")
}

func (c *RootfsCutter) Cut(ctx context.Context, staging string) error {
	if c == nil || c.unlock == nil {
		return errors.New("rootfs cut requires an active attachment lease")
	}
	return c.layout.StageRootfsUpper(ctx, staging, c.size, c.copyFile)
}

func (c *RootfsCutter) Close() {
	if c != nil && c.unlock != nil {
		c.unlock()
		c.unlock = nil
	}
}
