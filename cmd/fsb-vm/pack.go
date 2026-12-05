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

	"github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/spf13/cobra"
	"oras.land/oras-go/v2/registry/remote/auth"

	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/ocitemplate"
	"fast-sandbox/internal/runtime/firecracker/snapshotcapacity"
)

// Checkpoint rootfs chain policy: at maxRootfsLayers, merge the newest
// squashLayers layers into one; template base layers stay at the bottom.
const (
	packMemorySnapshotName = "memory.snap"
	defaultMaxRootfsLayers = 24
	defaultSquashLayers    = 16
)

// pack exports an already captured checkpoint. It never boots a new VM.
func newPackCommand() *cobra.Command {
	var bundle, output string
	var maxLayers, squashLayers int
	var rootfsOnly bool
	cmd := &cobra.Command{Use: "pack", Short: "Package a captured snapshot as an OverlayBD artifact", RunE: func(cmd *cobra.Command, _ []string) error {
		if squashLayers < 2 {
			return fmt.Errorf("--squash-layers must be at least 2, got %d", squashLayers)
		}
		if maxLayers <= squashLayers {
			return fmt.Errorf("--max-rootfs-layers (%d) must exceed --squash-layers (%d)", maxLayers, squashLayers)
		}
		stateRoot := os.Getenv(snapshotcapacity.PackStateRootEnv)
		if stateRoot != "" && maxLayers == snapshotcapacity.PackLegacyLayerLimit {
			maxLayers = defaultMaxRootfsLayers
		}
		return packCapturedBundle(cmd.Context(), bundle, output, maxLayers, squashLayers, rootfsOnly, stateRoot)
	}}
	cmd.Flags().BoolVar(&rootfsOnly, "rootfs-only", false, "package an explicit rootfsOnly template as a single rootfs image without RAM or VM state")
	cmd.Flags().StringVar(&bundle, "bundle-dir", "", "captured checkpoint directory")
	cmd.Flags().StringVar(&output, "output", "", "local logical output name:tag")
	cmd.Flags().IntVar(&maxLayers, "max-rootfs-layers", defaultMaxRootfsLayers, "squash the inherited rootfs layer chain once it reaches this many layers")
	cmd.Flags().IntVar(&squashLayers, "squash-layers", defaultSquashLayers, "number of newest rootfs layers merged per squash")
	_ = cmd.MarkFlagRequired("bundle-dir")
	_ = cmd.MarkFlagRequired("output")
	return cmd
}

func packCapturedBundle(ctx context.Context, bundle, outputName string, maxLayers, squashLayers int, rootfsOnly bool, stateRoot string) (resultErr error) {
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
	metadata, upper, err := validatePackBundleMode(bundle, rootfsOnly)
	if err != nil {
		return err
	}
	extras, err := packSnapshotExtras(bundle)
	if err != nil {
		return err
	}
	var rootfsConfig []byte
	if rootfsOnly {
		rootfsConfig, err = ocitemplate.EncodeRootfsConfig(minimalImageConfig(), metadata, extras)
		if err != nil {
			return err
		}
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
		resultErr = errors.Join(resultErr, undo.run())
	}()
	undo.push("staging "+layout.root, func() error { return os.RemoveAll(layout.root) })
	work, err := createBuildWorkDir(name, false, undo)
	if err != nil {
		return err
	}
	rootLayers, err := packRootfs(ctx, bundle, work, layout, upper)
	if err != nil {
		return err
	}
	if rootfsOnly {
		rootLayers, err = squashRootfsTail(ctx, layout, rootLayers, upper, maxLayers, squashLayers, stateRoot)
		if err != nil {
			return err
		}
		if err := writeRootfsMetadataImage(layout, output, rootLayers, rootfsConfig, upper.BaseLayers); err != nil {
			return err
		}
		return publishArtifactLayout(layout, final)
	}
	ublkd := newUblkdClient(global.ublkdSocket)
	options := &buildOptions{snapshotManifest: metadata, snapshotExtras: extras, snapfilesProgress: func(phase string) error { return writePackResources(activeMarker, work, phase) }}
	// Preserve backing files if this process is killed or resource rollback fails.
	// Rollback clears the marker after unmount and detach, before deleting work.
	undo.push("pack device marker", func() error {
		if err := os.Remove(activeMarker); !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return nil
	})
	if err = writePackResources(activeMarker, work, packPhasePrepared); err != nil {
		return err
	}
	if err = captureSnapfiles(ctx, ublkd, options, work, filepath.Join(bundle, "vmstate.snap"), filepath.Join(bundle, packMemorySnapshotName), undo); err != nil {
		return err
	}
	snap, err := sealUpper(ctx, layout, work, "snapfiles", true)
	if err != nil {
		return err
	}
	// Complete mandatory snapfiles before optional compaction can consume space.
	rootLayers, err = squashRootfsTail(ctx, layout, rootLayers, upper, maxLayers, squashLayers, stateRoot)
	if err != nil {
		return err
	}
	baseLayers := 0
	if upper != nil {
		baseLayers = upper.BaseLayers
	}
	if _, err = writeTemplatePair(layout, output, rootLayers, snap, "checkpoint", nil, baseLayers); err != nil {
		return err
	}
	if err = publishArtifactLayout(layout, final); err != nil {
		return err
	}
	// Device and mount releases are idempotent; keep rollback armed until every
	// kernel resource has been released, then discard only the scratch directory.
	return nil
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
	for _, name := range []string{"vault.json", "policy.json"} {
		path := filepath.Join(bundle, name)
		if _, err := os.Stat(path); err == nil {
			extras[name] = path
		} else if !os.IsNotExist(err) {
			return nil, fmt.Errorf("stat snapshot %s: %w", name, err)
		}
	}
	return extras, nil
}

func validatePackBundleMode(bundle string, rootfsOnly bool) ([]byte, *ocitemplate.RootfsUpper, error) {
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
	required := []string{"vmstate.snap", packMemorySnapshotName, "manifest.json"}
	sizes := map[string]int64{packMemorySnapshotName: int64(machine.MemoryMiB) << 20}
	if rootfsOnly {
		if upper == nil {
			return nil, nil, errors.New("rootfsOnly requires an OverlayBD upper")
		}
		for _, name := range []string{"vmstate.snap", packMemorySnapshotName} {
			if _, err := os.Lstat(filepath.Join(bundle, name)); !errors.Is(err, os.ErrNotExist) {
				return nil, nil, fmt.Errorf("rootfsOnly forbids %s or cannot verify its absence", name)
			}
		}
		required = []string{"manifest.json"}
		sizes = map[string]int64{}
	}
	if upper != nil {
		if upper.VirtualSizeBytes != int64(machine.RootfsSizeMiB)<<20 {
			return nil, nil, fmt.Errorf("rootfs upper size does not match machine metadata")
		}
		required = append(required, ocitemplate.UpperDataName, ocitemplate.UpperIndexName)
	} else {
		required = append(required, "rootfs.ext4")
		sizes["rootfs.ext4"] = int64(machine.RootfsSizeMiB) << 20
	}
	for _, name := range required {
		if info, err := os.Stat(filepath.Join(bundle, name)); err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
			return nil, nil, fmt.Errorf("checkpoint is missing non-empty regular %s", name)
		}
	}
	for name, want := range sizes {
		info, err := os.Stat(filepath.Join(bundle, name))
		if err != nil {
			return nil, nil, err
		}
		if info.Size() != want {
			return nil, nil, fmt.Errorf("checkpoint %s size %d does not match machine metadata %d", name, info.Size(), want)
		}
	}

	return metadata, upper, nil
}

func packRootfs(ctx context.Context, bundle, work string, layout artifactLayout, upper *ocitemplate.RootfsUpper) ([]ocispec.Descriptor, error) {
	compressed := filepath.Join(work, "rootfs.zfile")
	var rootLayers []ocispec.Descriptor
	if upper != nil {
		if err := commitLayer(ctx, filepath.Join(bundle, ocitemplate.UpperDataName), filepath.Join(bundle, ocitemplate.UpperIndexName), compressed, true); err != nil {
			return nil, err
		}
		rootLayers = append(rootLayers, upper.Lowers...)
		sources := map[string]string{}
		for _, lower := range upper.Lowers {
			sources[lower.Digest.String()] = upper.Repository
		}
		raw, e := json.Marshal(sources)
		if e != nil {
			return nil, e
		}
		if err := os.WriteFile(filepath.Join(layout.root, ocitemplate.RemoteSourcesName), raw, 0600); err != nil {
			return nil, err
		}
	} else {
		rawLayer := filepath.Join(work, "rootfs.sealed")
		importer := exec.CommandContext(ctx, "overlaybd-import-raw", filepath.Join(bundle, "rootfs.ext4"), filepath.Join(work, "rootfs.data"), filepath.Join(work, "rootfs.index"), rawLayer)
		if output, e := importer.CombinedOutput(); e != nil {
			return nil, fmt.Errorf("import checkpoint rootfs: %w: %s", e, output)
		}
		if output, e := exec.CommandContext(ctx, global.overlaybdCommit, "-f", "-z", "--commit_sealed", rawLayer, compressed).CombinedOutput(); e != nil {
			return nil, fmt.Errorf("compress checkpoint rootfs: %w: %s", e, output)
		}
	}
	root, err := installCommittedLayer(layout, compressed, true)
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
func squashRootfsTail(ctx context.Context, layout artifactLayout, rootLayers []ocispec.Descriptor, upper *ocitemplate.RootfsUpper, maxLayers, squashLayers int, stateRoot string) ([]ocispec.Descriptor, error) {
	if upper == nil {
		return rootLayers, nil
	}
	// Credentials are resolved lazily so all-local chains never touch the
	// credential file, and at most once per squash.
	var credentials ocitemplate.CredentialFunc
	resolveCredentials := func() (ocitemplate.CredentialFunc, error) {
		if credentials == nil {
			resolved, err := packCredentials()
			if err != nil {
				return nil, err
			}
			credentials = resolved
		}
		return credentials, nil
	}
	for len(rootLayers) >= maxLayers {
		next, err := squashOnce(ctx, layout, rootLayers, upper, resolveCredentials, squashLayers, stateRoot)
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
func squashOnce(ctx context.Context, layout artifactLayout, rootLayers []ocispec.Descriptor, upper *ocitemplate.RootfsUpper, resolveCredentials func() (ocitemplate.CredentialFunc, error), squashLayers int, stateRoot string) (_ []ocispec.Descriptor, resultErr error) {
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
	reservation, err := reserveSquashCapacity(ctx, stateRoot, layout, tail, upper.VirtualSizeBytes)
	if err != nil {
		return rootLayers, err
	}
	if reservation != nil {
		defer reservation.Release()
	}
	fetched := make([]string, 0, len(tail))
	defer func() {
		// A failed optional squash must not strand remote downloads. Existing
		// blobs are identified before fetch and are never removed here.
		for _, path := range fetched {
			if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
				resultErr = errors.Join(resultErr, errSquashCleanup, err)
			}
		}
	}()
	for _, layer := range tail {
		path := layout.blobPath(layer.Digest)
		before, statErr := os.Stat(path)
		if statErr != nil && !os.IsNotExist(statErr) {
			return nil, statErr
		}
		if err := ensureLocalBlob(ctx, layout, upper.Repository, resolveCredentials, layer); err != nil {
			return nil, err
		}
		if before == nil {
			fetched = append(fetched, path)
		}
	}
	merged := filepath.Join(layout.blobDir(), fmt.Sprintf(".squash-%s.tmp", digest.FromString(filepath.Base(layout.root)).Encoded()))
	// The packaged overlaybd-merge takes an image config path plus an output
	// path: the config names the tail blobs as a private read-only stack and
	// the tool flattens it into one zfile layer (--compress is its default).
	mergeConfig, err := writeSquashMergeConfig(layout, tail)
	if err != nil {
		return nil, err
	}
	defer os.Remove(mergeConfig)
	if err = ensureMergeServiceConfig(); err != nil {
		return nil, err
	}
	arguments := []string{mergeConfig, merged}
	command := exec.CommandContext(ctx, global.overlaybdMerge, arguments...)
	if reservation != nil {
		command.ExtraFiles = []*os.File{reservation.File}
	}
	var stderr bytes.Buffer
	command.Stderr = &stderr
	command.Stdout = io.Discard
	defer os.Remove(merged)
	if err := command.Run(); err != nil {
		return nil, fmt.Errorf("overlaybd-merge: %w: %s", err, stderr.String())
	}
	desc, err := installCommittedLayer(layout, merged, true)
	if err != nil {
		return nil, err
	}
	fmt.Fprintf(os.Stderr, "squashed %d rootfs layers into %s\n", tailCount, desc.Digest)
	removeSquashedBlobs(layout, tail, bottom, desc)
	fetched = nil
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
	if _, err = config.Write(raw); err != nil {
		_ = config.Close()
		_ = os.Remove(name)
		return "", err
	}
	return name, config.Close()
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

// ensureLocalBlob fetches one inherited layer blob from the parent
// repository when it is not already in the layout blob store. Credentials are
// resolved through resolveCredentials only when a fetch is actually needed.
func ensureLocalBlob(ctx context.Context, layout artifactLayout, repository string, resolveCredentials func() (ocitemplate.CredentialFunc, error), desc ocispec.Descriptor) error {
	path := layout.blobPath(desc.Digest)
	if info, err := os.Stat(path); err == nil {
		if !info.Mode().IsRegular() || info.Size() != desc.Size {
			return errors.New("existing squash blob has invalid size/type")
		}
		return nil
	} else if !os.IsNotExist(err) {
		return err
	}
	credentials, err := resolveCredentials()
	if err != nil {
		return err
	}
	repo, _, err := ocitemplate.Repository(repository+"@"+desc.Digest.String(), credentials, ocitemplate.WithPlainHTTP(global.plainHTTP))
	if err != nil {
		return err
	}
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
	tempName := temp.Name()
	defer os.Remove(tempName)
	verifier := desc.Digest.Verifier()
	if desc.Size < 0 || desc.Size == math.MaxInt64 {
		_ = temp.Close()
		return errors.New("invalid squash blob size")
	}
	size, err := io.Copy(io.MultiWriter(temp, verifier), io.LimitReader(stream, desc.Size+1))
	if err != nil {
		_ = temp.Close()
		return err
	}
	if err = temp.Close(); err != nil {
		return err
	}
	if size != desc.Size || !verifier.Verified() {
		return fmt.Errorf("blob %s: digest or size mismatch", desc.Digest)
	}
	return os.Rename(tempName, path)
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

func reserveSquashCapacity(ctx context.Context, stateRoot string, layout artifactLayout, tail []ocispec.Descriptor, virtualBytes int64) (*snapshotcapacity.Reservation, error) {
	required, err := squashFootprint(layout, tail, virtualBytes)
	if err != nil {
		return nil, err
	}
	if stateRoot != "" {
		admission, cancel := context.WithTimeout(ctx, snapshotcapacity.DefaultWait)
		defer cancel()
		// Besides fetched layers, budget the record, merge config and
		// output, and the temporary zfile used to install the merged blob.
		footprint := snapshotcapacity.Footprint{Bytes: required, Inodes: int64(len(tail)) + 4}
		return snapshotcapacity.Reserve(admission, stateRoot, footprint, squashAvailableBytes)
	}
	free, err := squashAvailableBytes(layout.root)
	if err != nil {
		return nil, err
	}
	if free < required {
		return nil, fmt.Errorf("insufficient space for optional rootfs squash: need %d bytes, have %d", required, free)
	}
	return nil, nil //nolint:nilnil // Standalone pack uses a free-space check without a shared reservation.
}

// Account for missing compressed inputs plus two full virtual-disk outputs (merge
// and blob installation), allowing 12.5% encoding overhead and 64 MiB metadata.
// Compressed input sizes cannot bound a decompressed/re-encoded merge output.
func squashFootprint(layout artifactLayout, tail []ocispec.Descriptor, virtualBytes int64) (int64, error) {
	const headroom int64 = 64 << 20
	if virtualBytes <= 0 || virtualBytes > (math.MaxInt64-headroom)/3 {
		return 0, errors.New("unknown or overflowing squash virtual size")
	}
	required := 2*(virtualBytes+virtualBytes/8) + headroom
	seen := make(map[digest.Digest]bool)
	for _, layer := range tail {
		if layer.Size < 0 || layer.Digest.Validate() != nil {
			return 0, errors.New("invalid squash layer descriptor")
		}
		if seen[layer.Digest] {
			continue
		}
		seen[layer.Digest] = true
		if info, err := os.Stat(layout.blobPath(layer.Digest)); os.IsNotExist(err) {
			if layer.Size > math.MaxInt64-required {
				return 0, errors.New("squash capacity overflows")
			}
			required += layer.Size
		} else if err != nil {
			return 0, err
		} else if !info.Mode().IsRegular() || info.Size() != layer.Size {
			return 0, errors.New("existing squash blob has invalid size/type")
		}
	}
	return required, nil
}

var squashAvailableBytes = snapshotcapacity.Free
