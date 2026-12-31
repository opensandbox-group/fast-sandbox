package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/spf13/cobra"
	"golang.org/x/sys/unix"
	"oras.land/oras-go/v2/registry/remote"
	"oras.land/oras-go/v2/registry/remote/auth"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/ocitemplate"
)

// Checkpoint rootfs chain policy: at maxRootfsLayers, merge the newest
// squashLayers layers into one; template base layers stay at the bottom.
const (
	packMemorySnapshotName = "memory.snap"
	defaultMaxRootfsLayers = 24
	defaultSquashLayers    = 16
	squashFetchWorkers     = 2
	memfilePageBytes       = 4096
	memfilePatchBufferSize = 4 << 20
	memfileZeroWriteChunk  = 1 << 20
)

type packInputOverrides struct {
	vmstateFile string
	memoryFile  string
}

type packTiming struct {
	rootfsMs      int64
	snapCaptureMs int64
	snapSealMs    int64
}

func (t packTiming) emit(started time.Time) {
	fmt.Fprintf(os.Stderr, "fsb-vm pack timing: rootfs_ms=%d snap_capture_ms=%d snap_seal_ms=%d total_ms=%d\n",
		t.rootfsMs, t.snapCaptureMs, t.snapSealMs, time.Since(started).Milliseconds())
}

// pack exports an already captured checkpoint. It never boots a new VM.
func newPackCommand() *cobra.Command {
	var bundle, output string
	var vmstateFile, memoryFile string
	var maxLayers, squashLayers int
	var rootfsOnly bool
	cmd := &cobra.Command{Use: "pack", Short: "Package a captured snapshot as an OverlayBD artifact", RunE: func(cmd *cobra.Command, _ []string) error {
		if squashLayers < 2 {
			return fmt.Errorf("--squash-layers must be at least 2, got %d", squashLayers)
		}
		if maxLayers <= squashLayers {
			return fmt.Errorf("--max-rootfs-layers (%d) must exceed --squash-layers (%d)", maxLayers, squashLayers)
		}
		if rootfsOnly && (vmstateFile != "" || memoryFile != "") {
			return errors.New("--vmstate-file and --memory-file are incompatible with --rootfs-only")
		}
		return packCapturedBundleWithInputs(cmd.Context(), bundle, output, maxLayers, squashLayers, rootfsOnly, packInputOverrides{
			vmstateFile: vmstateFile,
			memoryFile:  memoryFile,
		})
	}}
	cmd.Flags().BoolVar(&rootfsOnly, "rootfs-only", false, "package an explicit rootfsOnly template as a single rootfs image without RAM or VM state")
	cmd.Flags().StringVar(&bundle, "bundle-dir", "", "captured checkpoint directory")
	cmd.Flags().StringVar(&output, "output", "", "local logical output name:tag")
	cmd.Flags().StringVar(&vmstateFile, "vmstate-file", "", "optional vmstate snapshot file path overriding <bundle-dir>/vmstate.snap")
	cmd.Flags().StringVar(&memoryFile, "memory-file", "", "optional memory snapshot file path overriding <bundle-dir>/memory.snap")
	cmd.Flags().IntVar(&maxLayers, "max-rootfs-layers", defaultMaxRootfsLayers, "squash the inherited rootfs layer chain once it reaches this many layers")
	cmd.Flags().IntVar(&squashLayers, "squash-layers", defaultSquashLayers, "number of newest rootfs layers merged per squash")
	_ = cmd.MarkFlagRequired("bundle-dir")
	_ = cmd.MarkFlagRequired("output")
	return cmd
}

func packCapturedBundleWithInputs(ctx context.Context, bundle, outputName string, maxLayers, squashLayers int, rootfsOnly bool, inputs packInputOverrides) (resultErr error) {
	packStarted := time.Now()
	releaseBundle, err := lockPackBundle(bundle)
	if err != nil {
		return err
	}
	defer releaseBundle()
	if err := recoverPack(ctx, bundle, newUblkdClient(global.ublkdSocket), unmount); err != nil {
		return err
	}
	output, err := parseOutput(outputName)
	if err != nil {
		return err
	}
	metadata, upper, err := validatePackBundleModeWithInputs(bundle, rootfsOnly, inputs)
	if err != nil {
		return err
	}
	snapParent, hasSnapParent, err := validatePackSnapfilesParent(bundle, metadata, rootfsOnly)
	if err != nil {
		return err
	}
	extras, err := packSnapshotExtras(bundle)
	if err != nil {
		return err
	}
	name := sanitizeFileName(outputName)
	release, err := tryLock(global.buildOutputDir, name)
	if err != nil {
		return err
	}
	defer release()
	layout, final, err := createStagedArtifactLayout(global.buildOutputDir, name)
	if err != nil {
		return err
	}
	undo := &rollback{}
	activeMarker := filepath.Join(bundle, packActiveMarker)
	defer func() {
		if e := undo.run(); e != nil {
			resultErr = errors.Join(resultErr, e)
		} else if e := os.Remove(activeMarker); e != nil && !os.IsNotExist(e) {
			resultErr = errors.Join(resultErr, e)
		}
	}()
	undo.push("staging "+layout.root, func() error { return os.RemoveAll(layout.root) })
	work, err := createBuildWorkDir(name, false, undo)
	if err != nil {
		return err
	}
	if rootfsOnly {
		return packRootfsOnlyBundle(ctx, bundle, work, layout, final, output, metadata, extras, upper, maxLayers, squashLayers, packStarted)
	}
	var snapParentPtr *ocitemplate.SnapfilesParent
	if hasSnapParent {
		snapParentPtr = &snapParent
	}
	return packFullBundle(ctx, bundle, work, layout, final, output, metadata, extras, upper, snapParentPtr, inputs, activeMarker, maxLayers, squashLayers, undo, packStarted)
}

func packRootfsOnlyBundle(ctx context.Context, bundle, work string, layout, final artifactLayout, output outputNames, metadata []byte, extras map[string]string, upper *ocitemplate.RootfsUpper, maxLayers, squashLayers int, packStarted time.Time) error {
	rootfsConfig, err := ocitemplate.EncodeRootfsConfig(minimalImageConfig(), metadata, extras)
	if err != nil {
		return err
	}
	rootfsStarted := time.Now()
	rootLayers, err := packRootfs(ctx, bundle, work, layout, upper)
	timing := packTiming{rootfsMs: time.Since(rootfsStarted).Milliseconds()}
	if err != nil {
		return err
	}
	if err := mergePackRemoteSources(layout.root, upper, nil); err != nil {
		return err
	}
	rootLayers, err = squashRootfsTail(ctx, layout, rootLayers, upper, maxLayers, squashLayers)
	if err != nil {
		return err
	}
	if err := writeRootfsMetadataImage(layout, output, rootLayers, rootfsConfig, upper.BaseLayers); err != nil {
		return err
	}
	if err := publishArtifactLayout(layout, final); err != nil {
		return err
	}
	timing.emit(packStarted)
	return nil
}

func packFullBundle(ctx context.Context, bundle, work string, layout, final artifactLayout, output outputNames, metadata []byte, extras map[string]string, upper *ocitemplate.RootfsUpper, snapParent *ocitemplate.SnapfilesParent, inputs packInputOverrides, activeMarker string, maxLayers, squashLayers int, undo *rollback, packStarted time.Time) error {
	vmstatePath, memfilePath := resolvePackSnapshotPaths(bundle, inputs)
	// Rootfs and snapfiles touch disjoint files; pack concurrently and merge
	// remote-sources.json once both finish.
	packCtx, cancelPack := context.WithCancel(ctx)
	defer cancelPack()
	var (
		timing         packTiming
		rootLayers     []ocispec.Descriptor
		rootErr        error
		snapLayers     []ocispec.Descriptor
		snapBaseLayers int
		snapVsizeBytes int64
		snapErr        error
		firstErr       error
		firstErrOnce   sync.Once
		wg             sync.WaitGroup
	)
	recordFailure := func(err error) {
		firstErrOnce.Do(func() {
			firstErr = err
		})
		cancelPack()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		rootfsStarted := time.Now()
		rootLayers, rootErr = packRootfs(packCtx, bundle, work, layout, upper)
		timing.rootfsMs = time.Since(rootfsStarted).Milliseconds()
		if rootErr != nil {
			recordFailure(rootErr)
		}
	}()
	snapLayers, snapBaseLayers, snapVsizeBytes, snapErr = captureAndSealSnapfiles(packCtx, work, layout, metadata, extras, snapParent, vmstatePath, memfilePath, activeMarker, undo, &timing)
	if snapErr != nil {
		recordFailure(snapErr)
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	if err := mergePackRemoteSources(layout.root, upper, snapParent); err != nil {
		return err
	}
	// Run optional compactions only after both mandatory packers finish so
	// checkSquashCapacity sees the free space remaining for the host.
	var err error
	rootLayers, err = squashRootfsTail(ctx, layout, rootLayers, upper, maxLayers, squashLayers)
	if err != nil {
		return err
	}
	snapLayers, err = squashSnapfilesTail(ctx, layout, snapLayers, snapParent, maxLayers, squashLayers)
	if err != nil {
		return err
	}
	baseLayers := 0
	if upper != nil {
		baseLayers = upper.BaseLayers
	}
	if _, err = writeTemplatePairLayers(layout, output, rootLayers, snapLayers, "checkpoint", nil, baseLayers, snapBaseLayers, snapVsizeBytes); err != nil {
		return err
	}
	if err = publishArtifactLayout(layout, final); err != nil {
		return err
	}
	timing.emit(packStarted)
	// Device and mount releases are idempotent; keep rollback armed until every
	// kernel resource has been released, then discard only the scratch directory.
	return nil
}

func mergePackRemoteSources(layoutRoot string, upper *ocitemplate.RootfsUpper, snapParent *ocitemplate.SnapfilesParent) error {
	if upper != nil {
		if err := mergeRemoteSources(layoutRoot, upper.Repository, upper.Lowers); err != nil {
			return err
		}
	}
	if snapParent != nil {
		if err := mergeRemoteSources(layoutRoot, snapParent.Repository, snapParent.Lowers); err != nil {
			return err
		}
	}
	return nil
}

func resolvePackSnapshotPaths(bundle string, inputs packInputOverrides) (vmstatePath, memfilePath string) {
	vmstatePath = inputs.vmstateFile
	if vmstatePath == "" {
		vmstatePath = filepath.Join(bundle, "vmstate.snap")
	}
	memfilePath = inputs.memoryFile
	if memfilePath == "" {
		memfilePath = filepath.Join(bundle, packMemorySnapshotName)
	}
	return vmstatePath, memfilePath
}

func captureAndSealSnapfiles(ctx context.Context, work string, layout artifactLayout, metadata []byte, extras map[string]string, snapParent *ocitemplate.SnapfilesParent, vmstatePath, memfilePath, activeMarker string, undo *rollback, timing *packTiming) ([]ocispec.Descriptor, int, int64, error) {
	ublkd := newUblkdClient(global.ublkdSocket)
	options := &buildOptions{snapshotManifest: metadata, snapshotExtras: extras, snapfilesProgress: func(phase string) error { return writePackResources(activeMarker, work, phase) }}
	// Preserve backing files if this process is killed or resource rollback fails.
	if err := writePackResources(activeMarker, work, packPhasePrepared); err != nil {
		return nil, 0, 0, err
	}
	captureStarted := time.Now()
	var (
		snapVsizeBytes int64
		err            error
	)
	if snapParent != nil {
		snapVsizeBytes = snapParent.VirtualSizeBytes
		err = captureIncrementalSnapfiles(ctx, ublkd, options, work, snapParent, vmstatePath, memfilePath, undo)
	} else {
		snapVsizeBytes, err = captureSnapfiles(ctx, ublkd, options, work, vmstatePath, memfilePath, undo)
	}
	if timing != nil {
		timing.snapCaptureMs = time.Since(captureStarted).Milliseconds()
	}
	if err != nil {
		return nil, 0, 0, err
	}
	sealStarted := time.Now()
	snap, err := sealUpper(ctx, layout, work, "snapfiles", true)
	if timing != nil {
		timing.snapSealMs = time.Since(sealStarted).Milliseconds()
	}
	if err != nil {
		return nil, 0, 0, err
	}
	if snapParent == nil {
		return []ocispec.Descriptor{snap}, 0, snapVsizeBytes, nil
	}
	snapLayers := append(append([]ocispec.Descriptor{}, snapParent.Lowers...), snap)
	return snapLayers, snapParent.BaseLayers, snapVsizeBytes, nil
}

func writeRootfsMetadataImage(layout artifactLayout, output outputNames, layers []ocispec.Descriptor, config []byte, baseLayers int) error {
	desc, err := layout.installBytes(config, ocispec.MediaTypeImageConfig)
	if err != nil {
		return err
	}
	annotations := map[string]string{ocitemplate.AnnotationRootfsMetadata: ocitemplate.RootfsMetadataVersion}
	if baseLayers > 0 {
		annotations[ocitemplate.AnnotationRootfsBaseLayers] = strconv.Itoa(baseLayers)
	}
	payload, manifest, err := assembleManifest(desc, layers, annotations)
	if err != nil {
		return err
	}
	name := output.rootfsName()
	file := sanitizeFileName(name) + ".json"
	if err := writeFileAtomic(layout.manifestPath(file), payload, 0o640); err != nil {
		return err
	}
	return layout.writeLayoutIndex(layoutIndex{
		SourceRef: "checkpoint",
		Images:    []layoutIndexEntry{{Name: name, ManifestFile: file, ManifestDigest: manifest.Digest.String()}},
	})
}

// State files keep the native snapshot names and opaque contents in snapfiles.
func packSnapshotExtras(bundle string) (map[string]string, error) {
	extras := map[string]string{}
	for _, name := range []string{inDiskVault, inDiskPolicy} {
		path := filepath.Join(bundle, name)
		if _, err := os.Stat(path); err == nil {
			extras[name] = path
		} else if !os.IsNotExist(err) {
			return nil, fmt.Errorf("stat snapshot %s: %w", name, err)
		}
	}
	return extras, nil
}

func validatePackBundleModeWithInputs(bundle string, rootfsOnly bool, inputs packInputOverrides) ([]byte, *ocitemplate.RootfsUpper, error) {
	metadata, err := os.ReadFile(filepath.Join(bundle, inDiskManifest))
	if err != nil {
		return nil, nil, err
	}
	manifest, err := artifacts.DecodeVMManifest(metadata)
	if err != nil {
		return nil, nil, err
	}
	if manifest.IsRootfsOnly() != rootfsOnly {
		return nil, nil, errors.New("snapshot mode does not match --rootfs-only")
	}
	machine := manifest.Machine

	upper, upperErr := ocitemplate.ReadRootfsUpper(bundle)
	if upperErr != nil && !errors.Is(upperErr, os.ErrNotExist) {
		return nil, nil, upperErr
	}
	type requiredFile struct {
		label string
		path  string
		size  int64
	}
	var required []requiredFile
	if rootfsOnly {
		if upper == nil {
			return nil, nil, errors.New("rootfsOnly requires an OverlayBD upper")
		}
		for _, name := range []string{"vmstate.snap", packMemorySnapshotName} {
			if _, err := os.Lstat(filepath.Join(bundle, name)); !errors.Is(err, os.ErrNotExist) {
				return nil, nil, fmt.Errorf("rootfsOnly forbids %s or cannot verify its absence", name)
			}
		}
		required = []requiredFile{{label: "manifest.json", path: filepath.Join(bundle, "manifest.json")}}
	} else {
		vmstatePath, memfilePath := resolvePackSnapshotPaths(bundle, inputs)
		required = []requiredFile{
			{label: "vmstate.snap", path: vmstatePath},
			{label: packMemorySnapshotName, path: memfilePath, size: int64(machine.MemoryMiB) << 20},
			{label: "manifest.json", path: filepath.Join(bundle, "manifest.json")},
		}
	}
	if upper != nil {
		if upper.VirtualSizeBytes != int64(machine.RootfsSizeMiB)<<20 {
			return nil, nil, fmt.Errorf("rootfs upper size does not match machine metadata")
		}
		required = append(required,
			requiredFile{label: ocitemplate.UpperDataName, path: filepath.Join(bundle, ocitemplate.UpperDataName)},
			requiredFile{label: ocitemplate.UpperIndexName, path: filepath.Join(bundle, ocitemplate.UpperIndexName)},
		)
	} else {
		required = append(required, requiredFile{
			label: "rootfs.ext4",
			path:  filepath.Join(bundle, "rootfs.ext4"),
			size:  int64(machine.RootfsSizeMiB) << 20,
		})
	}
	for _, entry := range required {
		info, err := os.Stat(entry.path)
		if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
			return nil, nil, fmt.Errorf("checkpoint is missing non-empty regular %s", entry.label)
		}
		if entry.size > 0 && info.Size() != entry.size {
			return nil, nil, fmt.Errorf("checkpoint %s size %d does not match machine metadata %d", entry.label, info.Size(), entry.size)
		}
	}

	return metadata, upper, nil
}

func validatePackSnapfilesParent(bundle string, metadata []byte, rootfsOnly bool) (ocitemplate.SnapfilesParent, bool, error) {
	parent, err := ocitemplate.ReadSnapfilesParent(bundle)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ocitemplate.SnapfilesParent{}, false, nil
		}
		return ocitemplate.SnapfilesParent{}, false, err
	}
	if rootfsOnly {
		return ocitemplate.SnapfilesParent{}, false, errors.New("rootfsOnly forbids snapfiles parent")
	}
	manifest, err := artifacts.DecodeVMManifest(metadata)
	if err != nil {
		return ocitemplate.SnapfilesParent{}, false, err
	}
	memBytes := int64(manifest.Machine.MemoryMiB) << 20
	if parent.VirtualSizeBytes < memBytes || parent.VirtualSizeBytes%(1<<30) != 0 {
		return ocitemplate.SnapfilesParent{}, false, fmt.Errorf("snapfiles parent size %d cannot hold guest memory %d", parent.VirtualSizeBytes, memBytes)
	}
	return *parent, true, nil
}

func mergeRemoteSources(layoutRoot, repository string, lowers []ocispec.Descriptor) error {
	sources := map[string]string{}
	path := filepath.Join(layoutRoot, ocitemplate.RemoteSourcesName)
	if raw, err := os.ReadFile(path); err == nil {
		if err = json.Unmarshal(raw, &sources); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for _, lower := range lowers {
		sources[lower.Digest.String()] = repository
	}
	raw, err := json.Marshal(sources)
	if err != nil {
		return err
	}
	return os.WriteFile(path, raw, 0600)
}

// captureIncrementalSnapfiles mounts the parent snapfiles stack under a fresh
// hybrid writable upper, patches only the SEEK_DATA extents of a Diff
// memory.snap into the preallocated memfile, updates vmstate/manifest/state
// files, and detaches the upper for sealing.
func captureIncrementalSnapfiles(ctx context.Context, ublkd *ublkdClient, options *buildOptions, workDir string, parent *ocitemplate.SnapfilesParent, vmstatePath, memfilePath string, undo *rollback) error {
	snapConfig, err := writeIncrementalSnapfilesConfig(ctx, workDir, parent)
	if err != nil {
		return err
	}
	snapfiles := trackDevice(snapConfig, ublkd.Del, func(ctx context.Context, config string) (int, error) {
		return releaseOwnedDevicesByConfig(ctx, ublkd, config)
	}, undo)
	progress := func(phase string) error {
		if options.snapfilesProgress != nil {
			return options.snapfilesProgress(phase)
		}
		return nil
	}
	if err := progress(packPhaseAdding); err != nil {
		return err
	}
	if err := snapfiles.add(ctx, ublkd.Add); err != nil {
		return err
	}
	if err := progress(packPhaseAttached); err != nil {
		return err
	}
	snapMount := filepath.Join(workDir, "mnt-snapfiles")
	mounted, err := mountWritable(snapfiles.devPath, snapMount, mountSnapfilesReadWrite, undo)
	if err != nil {
		return err
	}
	if err := patchSnapfilesMemfile(memfilePath, filepath.Join(snapMount, inDiskMemfile)); err != nil {
		return err
	}
	if err := copyFile(vmstatePath, filepath.Join(snapMount, inDiskVMState), 0o640); err != nil {
		return err
	}
	if err := writeFileAtomicNoSync(filepath.Join(snapMount, inDiskManifest), options.snapshotManifest, 0o600); err != nil {
		return fmt.Errorf("write manifest.json: %w", err)
	}
	for _, name := range []string{inDiskVault, inDiskPolicy} {
		target := filepath.Join(snapMount, name)
		if source, ok := options.snapshotExtras[name]; ok {
			if err := copyFile(source, target, 0600); err != nil {
				return err
			}
		} else if err := os.Remove(target); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove stale %s: %w", name, err)
		}
	}
	// Single checked writeback boundary before unmount catches delayed ublk ENOSPC/EIO.
	if err := syncFilesystemChecked(snapMount); err != nil {
		return err
	}
	if err := mounted.release(ctx); err != nil {
		return err
	}
	if err := snapfiles.detach(ctx); err != nil {
		return err
	}
	return progress(packPhaseReleased)
}

func patchSnapfilesMemfile(diffPath, targetPath string) error {
	return patchSnapfilesMemfileWithSeek(diffPath, targetPath, unix.Seek)
}

func copySparseMemfile(srcPath, dstPath string, mode os.FileMode) error {
	return copySparseMemfileWithSeek(srcPath, dstPath, mode, unix.Seek)
}

func copySparseMemfileWithSeek(srcPath, dstPath string, mode os.FileMode, seek func(int, int64, int) (int64, error)) error {
	return artifacts.CopyFileSparseZeroSkippingNoSync(srcPath, dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode, seek)
}

func punchHoleFD(fd int, offset, length int64) error {
	for {
		err := unix.Fallocate(fd, unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, offset, length)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		return err
	}
}

func patchSnapfilesMemfileWithSeek(diffPath, targetPath string, seek func(int, int64, int) (int64, error)) error {
	return patchSnapfilesMemfileWithHooks(diffPath, targetPath, seek, punchHoleFD)
}

func patchSnapfilesMemfileWithHooks(diffPath, targetPath string, seek func(int, int64, int) (int64, error), punchHole func(int, int64, int64) error) error {
	srcInfo, err := os.Stat(diffPath)
	if err != nil {
		return err
	}
	dstInfo, err := os.Lstat(targetPath)
	if err != nil {
		return fmt.Errorf("inspect parent memfile %s: %w", targetPath, err)
	}
	if !dstInfo.Mode().IsRegular() {
		return fmt.Errorf("parent memfile %s is not a regular file", targetPath)
	}
	if dstInfo.Size() != srcInfo.Size() {
		return fmt.Errorf("parent memfile size %d does not match diff snapshot size %d", dstInfo.Size(), srcInfo.Size())
	}
	src, err := os.Open(diffPath)
	if err != nil {
		return err
	}
	defer src.Close()
	// Open without O_TRUNC so untouched blocks keep their parent layer mapping.
	dst, err := os.OpenFile(targetPath, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	dstClosed := false
	defer func() {
		if !dstClosed {
			_ = dst.Close()
		}
	}()
	length := srcInfo.Size()
	writeback := artifacts.NewAsyncWritebackKicker(int(dst.Fd()))
	patcher := memfileExtentPatcher{
		src:       src,
		dst:       dst,
		buffer:    make([]byte, memfilePatchBufferSize),
		zeroPage:  make([]byte, memfilePageBytes),
		writeback: &writeback,
		punchHole: punchHole,
	}
	for offset := int64(0); offset < length; {
		data, seekErr := seek(int(src.Fd()), offset, unix.SEEK_DATA)
		if errors.Is(seekErr, unix.ENXIO) {
			break
		}
		if seekErr != nil {
			return fmt.Errorf("seek diff memory data extent: %w", seekErr)
		}
		hole, seekErr := seek(int(src.Fd()), data, unix.SEEK_HOLE)
		if seekErr != nil {
			return fmt.Errorf("seek diff memory hole extent: %w", seekErr)
		}
		if hole > length {
			hole = length
		}
		if hole <= data {
			return fmt.Errorf("invalid diff memory extent [%d, %d)", data, hole)
		}
		if err := patcher.patchExtent(data, hole); err != nil {
			return err
		}
		offset = hole
	}
	writeback.Flush()
	dstClosed = true
	return dst.Close()
}

type memfileExtentPatcher struct {
	src              *os.File
	dst              *os.File
	buffer           []byte
	zeroPage         []byte
	fallbackZeros    []byte
	writeback        *artifacts.AsyncWritebackKicker
	punchHole        func(int, int64, int64) error
	punchUnsupported bool
	zeroStart        int64
	zeroLen          int64
}

func (p *memfileExtentPatcher) writeAt(buf []byte, off int64) error {
	if len(buf) == 0 {
		return nil
	}
	if _, err := p.dst.WriteAt(buf, off); err != nil {
		return err
	}
	p.writeback.Record(off, int64(len(buf)))
	return nil
}

func (p *memfileExtentPatcher) writeZeros(off, length int64) error {
	if length <= 0 {
		return nil
	}
	if p.fallbackZeros == nil {
		p.fallbackZeros = make([]byte, memfileZeroWriteChunk)
	}
	for rem := length; rem > 0; {
		n := int64(len(p.fallbackZeros))
		if rem < n {
			n = rem
		}
		if err := p.writeAt(p.fallbackZeros[:n], off); err != nil {
			return err
		}
		off += n
		rem -= n
	}
	return nil
}

// flushZeroRun clears an aligned all-zero SEEK_DATA run by punching an ext4
// hole so the upper OverlayBD layer records only extent-tree metadata instead
// of writing zero data blocks, while still masking parent-layer blocks.
func (p *memfileExtentPatcher) flushZeroRun() error {
	if p.zeroLen <= 0 {
		return nil
	}
	off, length := p.zeroStart, p.zeroLen
	p.zeroStart = 0
	p.zeroLen = 0
	if p.punchUnsupported || p.punchHole == nil {
		return p.writeZeros(off, length)
	}
	err := p.punchHole(int(p.dst.Fd()), off, length)
	if err == nil {
		return nil
	}
	if errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOSYS) {
		p.punchUnsupported = true
		return p.writeZeros(off, length)
	}
	return fmt.Errorf("punch hole in memfile [%d, %d): %w", off, off+length, err)
}

func (p *memfileExtentPatcher) patchExtent(data, hole int64) error {
	pos := data
	// Unaligned head bytes cannot be punched without touching adjacent parent
	// data outside [data, hole); write them directly to reach a 4 KiB boundary.
	if rem := pos % memfilePageBytes; rem != 0 {
		head := min(memfilePageBytes-rem, hole-pos)
		if _, err := p.src.ReadAt(p.buffer[:head], pos); err != nil {
			return err
		}
		if err := p.writeAt(p.buffer[:head], pos); err != nil {
			return err
		}
		pos += head
	}

	for pos < hole {
		chunkLen := min(int64(len(p.buffer)), hole-pos)
		chunk := p.buffer[:chunkLen]
		if _, err := p.src.ReadAt(chunk, pos); err != nil {
			return err
		}
		if err := p.patchChunk(chunk, pos); err != nil {
			return err
		}
		pos += chunkLen
	}
	return p.flushZeroRun()
}

func (p *memfileExtentPatcher) patchChunk(chunk []byte, baseOffset int64) error {
	runStart := -1
	for off := 0; off < len(chunk); off += memfilePageBytes {
		end := min(off+memfilePageBytes, len(chunk))
		if end-off == memfilePageBytes && bytes.Equal(chunk[off:end], p.zeroPage) {
			if runStart >= 0 {
				if err := p.writeAt(chunk[runStart:off], baseOffset+int64(runStart)); err != nil {
					return err
				}
				runStart = -1
			}
			if p.zeroLen == 0 {
				p.zeroStart = baseOffset + int64(off)
			}
			p.zeroLen += memfilePageBytes
			continue
		}
		if err := p.flushZeroRun(); err != nil {
			return err
		}
		if runStart < 0 {
			runStart = off
		}
	}
	if runStart >= 0 {
		return p.writeAt(chunk[runStart:], baseOffset+int64(runStart))
	}
	return nil
}

func squashSnapfilesTail(ctx context.Context, layout artifactLayout, snapLayers []ocispec.Descriptor, parent *ocitemplate.SnapfilesParent, maxLayers, squashLayers int) ([]ocispec.Descriptor, error) {
	if parent == nil {
		return snapLayers, nil
	}
	equivalent := &ocitemplate.RootfsUpper{
		Repository:       parent.Repository,
		VirtualSizeBytes: parent.VirtualSizeBytes,
		Lowers:           parent.Lowers,
		BaseLayers:       parent.BaseLayers,
	}
	return squashTail(ctx, layout, snapLayers, equivalent, maxLayers, squashLayers, "snapfiles")
}

func packRootfs(ctx context.Context, bundle, work string, layout artifactLayout, upper *ocitemplate.RootfsUpper) ([]ocispec.Descriptor, error) {
	compressed := filepath.Join(work, "rootfs.zfile")
	var (
		rootLayers   []ocispec.Descriptor
		commitDigest digest.Digest
		err          error
	)
	if upper != nil {
		commitDigest, err = commitLayer(ctx, filepath.Join(bundle, ocitemplate.UpperDataName), filepath.Join(bundle, ocitemplate.UpperIndexName), compressed, true)
		if err != nil {
			return nil, err
		}
		rootLayers = append(rootLayers, upper.Lowers...)
	} else {
		rawLayer := filepath.Join(work, "rootfs.sealed")
		importer := exec.CommandContext(ctx, "overlaybd-import-raw", filepath.Join(bundle, "rootfs.ext4"), filepath.Join(work, "rootfs.data"), filepath.Join(work, "rootfs.index"), rawLayer)
		if output, e := importer.CombinedOutput(); e != nil {
			return nil, fmt.Errorf("import checkpoint rootfs: %w: %s", e, output)
		}
		args := append(overlaybdCommitCompressArgs("rootfs"), "--commit_sealed", rawLayer, compressed)
		commitDigest, err = runOverlaybdCommit(ctx, compressed, args...)
		if err != nil {
			return nil, fmt.Errorf("compress checkpoint rootfs: %w", err)
		}
	}
	root, err := installCommittedLayerWithDigest(layout, compressed, true, commitDigest)
	if err != nil {
		return nil, err
	}
	rootLayers = append(rootLayers, root)
	return rootLayers, nil
}

// squashRootfsTail merges the newest inherited layers into one whenever the
// chain reaches maxLayers, keeping the template base layers at the bottom.
// Squashing repeats until the published chain is below the bound. A failed
// optimization keeps the un-squashed chain; failed cleanup aborts publication.
func squashRootfsTail(ctx context.Context, layout artifactLayout, rootLayers []ocispec.Descriptor, upper *ocitemplate.RootfsUpper, maxLayers, squashLayers int) ([]ocispec.Descriptor, error) {
	return squashTail(ctx, layout, rootLayers, upper, maxLayers, squashLayers, "rootfs")
}

func squashTail(ctx context.Context, layout artifactLayout, rootLayers []ocispec.Descriptor, upper *ocitemplate.RootfsUpper, maxLayers, squashLayers int, role string) ([]ocispec.Descriptor, error) {
	if upper == nil {
		return rootLayers, nil
	}
	for len(rootLayers) >= maxLayers {
		next, err := squashOnce(ctx, layout, rootLayers, upper, packCredentials, squashLayers, role)
		if err != nil {
			if errors.Is(err, errSquashCleanup) {
				return nil, err
			}
			return rootLayers, squashMiss(err)
		}
		if len(next) == len(rootLayers) {
			// The surviving margin cannot absorb another merge; publish as-is.
			return rootLayers, nil
		}
		rootLayers = next
	}
	return rootLayers, nil
}

// squashOnce merges the newest non-base layers into one. It returns the input
// unchanged when no merge is possible.
func squashOnce(ctx context.Context, layout artifactLayout, rootLayers []ocispec.Descriptor, upper *ocitemplate.RootfsUpper, resolveCredentials func() (ocitemplate.CredentialFunc, error), squashLayers int, role string) (_ []ocispec.Descriptor, resultErr error) {
	tailCount := squashLayers
	if tailCount > len(rootLayers)-1 {
		tailCount = len(rootLayers) - 1
	}
	// Never merge into the immutable template base stack: baseLayers is the
	// boundary recorded at capture time (0 = unknown, legacy chains keep the
	// positional rule).
	if base := upper.BaseLayers; base > 0 {
		if room := len(rootLayers) - base; tailCount > room {
			tailCount = room
		}
	}
	if tailCount < 2 {
		return rootLayers, nil
	}
	bottom := rootLayers[:len(rootLayers)-tailCount]
	tail := rootLayers[len(rootLayers)-tailCount:]
	missing, err := checkSquashCapacity(layout, tail, upper.VirtualSizeBytes)
	if err != nil {
		return rootLayers, err
	}
	defer func() {
		if resultErr != nil {
			for _, input := range missing {
				if input.tempPath != "" {
					removeSquashFile(input.tempPath, &resultErr)
				}
				if input.staged {
					removeSquashFile(layout.blobPath(input.desc.Digest), &resultErr)
				}
			}
		}
	}()
	if err := stageSquashInputs(ctx, layout, upper.Repository, resolveCredentials, missing); err != nil {
		return nil, err
	}
	merged := filepath.Join(layout.blobDir(), fmt.Sprintf(".squash-%s.tmp", digest.FromString(filepath.Base(layout.root)).Encoded()))
	// The packaged overlaybd-merge takes an image config path plus an output
	// path: the config names the tail blobs as a private read-only stack and
	// the tool flattens it into one zfile layer (--compress is its default).
	mergeConfig, err := writeSquashMergeConfig(layout, tail)
	if err != nil {
		return nil, err
	}
	defer removeSquashFile(mergeConfig, &resultErr)
	if err = ensureMergeServiceConfig(); err != nil {
		return nil, err
	}
	arguments := []string{mergeConfig, merged}
	command := exec.CommandContext(ctx, global.overlaybdMerge, arguments...)
	var stderr bytes.Buffer
	command.Stderr = &stderr
	command.Stdout = io.Discard
	defer removeSquashFile(merged, &resultErr)
	if err := command.Run(); err != nil {
		return nil, fmt.Errorf("overlaybd-merge: %w: %s", err, stderr.String())
	}
	desc, err := installCommittedLayer(layout, merged, true)
	if err != nil {
		return nil, err
	}
	fmt.Fprintf(os.Stderr, "squashed %d %s layers into %s\n", tailCount, role, desc.Digest)
	removeSquashedBlobs(layout, tail, bottom, desc)
	return append(bottom, desc), nil
}

// overlaybdMergeConfig is the image config consumed by the packaged
// overlaybd-merge: a read-only stack of local layer files, bottom-first.
type overlaybdMergeConfig struct {
	Lowers []overlaybdMergeLayer `json:"lowers"`
}

type overlaybdMergeLayer struct {
	File string `json:"file"`
}

// writeSquashMergeConfig materializes the merge input config beside the
// output, referencing the tail blobs as local files so the merge itself
// never touches the network or the registry.
func writeSquashMergeConfig(layout artifactLayout, tail []ocispec.Descriptor) (string, error) {
	config := overlaybdMergeConfig{Lowers: make([]overlaybdMergeLayer, 0, len(tail))}
	for _, layer := range tail {
		config.Lowers = append(config.Lowers, overlaybdMergeLayer{File: layout.blobPath(layer.Digest)})
	}
	raw, err := json.Marshal(config)
	if err != nil {
		return "", err
	}
	return writeSquashTempConfig(layout, raw)
}

// ensureMergeServiceConfig creates the overlaybd service config when the
// host has none yet: the pinned overlaybd-merge validates the default path
// at argument parsing even when a custom service config is passed, so pack
// materializes a minimal local-only config there. Existing files are never
// modified.
func ensureMergeServiceConfig() error {
	if err := os.MkdirAll(filepath.Dir(global.overlaybdServiceConfig), 0o755); err != nil {
		return err
	}
	file, err := os.OpenFile(global.overlaybdServiceConfig, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		if os.IsExist(err) {
			return nil
		}
		return err
	}
	defer file.Close()
	_, err = file.WriteString(`{"enableAudit":false,"logPath":""}`)
	return err
}

func writeSquashTempConfig(layout artifactLayout, raw []byte) (string, error) {
	if err := os.MkdirAll(layout.blobDir(), 0o750); err != nil {
		return "", err
	}
	config, err := os.CreateTemp(layout.blobDir(), ".squash-*.json")
	if err != nil {
		return "", err
	}
	name := config.Name()
	_, writeErr := config.Write(raw)
	if err := errors.Join(writeErr, config.Close()); err != nil {
		removeSquashFile(name, &err)
		return "", err
	}
	return name, nil
}

// removeSquashedBlobs drops the tail blobs the merge absorbed so a standalone
// pack does not accumulate unreferenced inherited layers in the artifact
// store. Digests still referenced by the surviving chain are kept.
func removeSquashedBlobs(layout artifactLayout, tail, bottom []ocispec.Descriptor, merged ocispec.Descriptor) {
	keep := map[digest.Digest]bool{merged.Digest: true}
	for _, layer := range bottom {
		keep[layer.Digest] = true
	}
	for _, layer := range tail {
		if keep[layer.Digest] {
			continue
		}
		if err := os.Remove(layout.blobPath(layer.Digest)); err != nil && !os.IsNotExist(err) {
			fmt.Fprintf(os.Stderr, "warning: remove squashed layer blob %s: %v\n", layer.Digest, err)
		}
	}
}

// squashMiss turns a failed squash into an optimization miss.
func squashMiss(err error) error {
	fmt.Fprintf(os.Stderr, "layer squash skipped: %v\n", err)
	return nil
}

type squashInput struct {
	desc     ocispec.Descriptor
	tempPath string
	staged   bool
}

func stageSquashInputs(ctx context.Context, layout artifactLayout, repository string, resolveCredentials func() (ocitemplate.CredentialFunc, error), missing []squashInput) error {
	var jobs chan *squashInput
	var firstRemote digest.Digest
	for i := range missing {
		if err := ctx.Err(); err != nil {
			return err
		}
		input := &missing[i]
		reused, err := tryReuseCachedSquashBlob(ctx, layout, input.desc, layout.blobPath(input.desc.Digest))
		if err != nil {
			return err
		}
		input.staged = reused
		if !reused {
			if jobs == nil {
				jobs = make(chan *squashInput, len(missing)-i)
				firstRemote = input.desc.Digest
			}
			jobs <- input
		}
	}
	if jobs == nil {
		return nil
	}
	close(jobs)
	if err := ctx.Err(); err != nil {
		return err
	}
	credentials, err := resolveCredentials()
	if err != nil {
		return err
	}
	// Fetch uses each blob descriptor. The reference digest only identifies
	// the parent repository for the registry and credential helpers.
	repo, _, err := ocitemplate.Repository(repository+"@"+firstRemote.String(), credentials, ocitemplate.WithPlainHTTP(global.plainHTTP))
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var workers sync.WaitGroup
	for range min(squashFetchWorkers, len(jobs)) {
		workers.Go(func() {
			for input := range jobs {
				if ctx.Err() != nil {
					return
				}
				if err := downloadSquashInput(ctx, layout, repo, input); err != nil {
					cancel(err)
					return
				}
			}
		})
	}
	// The worker owns its input's paths until it exits, including on cancellation.
	workers.Wait()
	return context.Cause(ctx)
}

func downloadSquashInput(ctx context.Context, layout artifactLayout, repo *remote.Repository, input *squashInput) error {
	desc := input.desc
	stream, err := repo.Blobs().Fetch(ctx, desc)
	if err != nil {
		return err
	}
	defer stream.Close()
	if err := os.MkdirAll(layout.blobDir(), 0o750); err != nil {
		return err
	}
	temp, err := os.CreateTemp(layout.blobDir(), ".fetch-*.tmp")
	if err != nil {
		return err
	}
	input.tempPath = temp.Name()
	verifier := desc.Digest.Verifier()
	size, copyErr := io.Copy(io.MultiWriter(temp, verifier), io.LimitReader(stream, desc.Size+1))
	if err := errors.Join(copyErr, temp.Close()); err != nil {
		return err
	}
	if size != desc.Size || !verifier.Verified() {
		return fmt.Errorf("blob %s: digest or size mismatch", desc.Digest)
	}
	if err := os.Rename(input.tempPath, layout.blobPath(desc.Digest)); err != nil {
		return err
	}
	input.tempPath = ""
	input.staged = true
	return nil
}

// tryReuseCachedSquashBlob hardlinks a verified local blob cache entry into
// layout so squashing inherited layers from a recent or still-Publishing
// snapshot does not require a registry download.
func tryReuseCachedSquashBlob(ctx context.Context, layout artifactLayout, desc ocispec.Descriptor, target string) (bool, error) {
	if global.blobCacheMaxBytes <= 0 || desc.Digest.Validate() != nil || desc.Digest.Algorithm() != digest.SHA256 || desc.Size <= 0 {
		return false, nil
	}
	unlock, err := lockShared(ctx, blobCacheRoot(), "cache")
	if err != nil {
		return false, nil
	}
	defer unlock()

	cached := blobCachePath(desc.Digest)
	linfo, err := os.Lstat(cached)
	if err != nil || !linfo.Mode().IsRegular() || linfo.Size() != desc.Size {
		return false, nil
	}
	file, err := os.Open(cached)
	if err != nil {
		return false, nil
	}
	info, statErr := file.Stat()
	if statErr != nil || !os.SameFile(linfo, info) {
		_ = file.Close()
		return false, nil
	}
	verifier := desc.Digest.Verifier()
	n, copyErr := io.Copy(verifier, io.LimitReader(file, desc.Size+1))
	_ = file.Close()
	if copyErr != nil || n != desc.Size || !verifier.Verified() {
		return false, nil
	}
	if err := os.MkdirAll(layout.blobDir(), 0o750); err != nil {
		return false, err
	}
	if err := os.Link(cached, target); err != nil {
		return false, nil
	}
	now := time.Now()
	_ = os.Chtimes(cached, now, now)
	return true, nil
}

// packCredentials resolves pull credentials from the node's overlaybd
// credential file, like the runtime's own on-demand block reads.
func packCredentials() (ocitemplate.CredentialFunc, error) {
	config, err := readCredentials(global.credFile)
	if err != nil {
		return nil, err
	}
	return func(_ context.Context, reference string) (auth.Credential, error) {
		ref, err := parseRegistryReference(reference)
		if err != nil {
			return auth.EmptyCredential, err
		}
		credential, _, err := credentialFor(config, ref)
		return credential, err
	}, nil
}

var errSquashCleanup = errors.New("optional squash cleanup failed")

func removeSquashFile(path string, resultErr *error) {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		*resultErr = errors.Join(*resultErr, errSquashCleanup, err)
	}
}

// Reserve missing compressed inputs plus two full virtual-disk outputs (merge
// and blob installation), allowing 12.5% encoding overhead and 64 MiB metadata.
// Compressed input sizes cannot bound a decompressed/re-encoded merge output.
func checkSquashCapacity(layout artifactLayout, tail []ocispec.Descriptor, virtualBytes int64) ([]squashInput, error) {
	const headroom int64 = 64 << 20
	if virtualBytes <= 0 || virtualBytes > (math.MaxInt64-headroom)/3 {
		return nil, errors.New("unknown or overflowing squash virtual size")
	}
	required := 2*(virtualBytes+virtualBytes/8) + headroom
	seen := make(map[digest.Digest]int64, len(tail))
	var missing []squashInput
	for _, layer := range tail {
		if layer.Size < 0 || layer.Digest.Validate() != nil {
			return nil, errors.New("invalid squash layer descriptor")
		}
		if size, ok := seen[layer.Digest]; ok {
			if size != layer.Size {
				return nil, fmt.Errorf("squash blob %s has conflicting sizes %d and %d", layer.Digest, size, layer.Size)
			}
			continue
		}
		seen[layer.Digest] = layer.Size
		if info, err := os.Stat(layout.blobPath(layer.Digest)); os.IsNotExist(err) {
			if layer.Size > math.MaxInt64-required {
				return nil, errors.New("squash capacity overflows")
			}
			required += layer.Size
			missing = append(missing, squashInput{desc: layer})
		} else if err != nil {
			return nil, err
		} else if !info.Mode().IsRegular() || info.Size() != layer.Size {
			return nil, errors.New("existing squash blob has invalid size/type")
		}
	}
	free, err := squashAvailableBytes(layout.root)
	if err != nil {
		return nil, err
	}
	if free < required {
		return nil, fmt.Errorf("insufficient space for optional rootfs squash: need %d bytes, have %d", required, free)
	}
	return missing, nil
}

var squashAvailableBytes = func(path string) (int64, error) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		return 0, err
	}
	if stat.Bsize <= 0 || uint64(stat.Bavail) > uint64(math.MaxInt64)/uint64(stat.Bsize) {
		return 0, errors.New("invalid filesystem capacity")
	}
	return int64(stat.Bavail) * int64(stat.Bsize), nil
}
