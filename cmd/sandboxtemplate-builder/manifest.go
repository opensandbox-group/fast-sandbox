package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/artifacts"
)

const (
	rootfsDirName   = "rootfs"
	rootfsImageName = "rootfs.ext4"
	vmstateFileName = "vmstate.snap"
	memoryFileName  = "memory.snap"
	// Relative path baked into vmstate so consumers restore with cwd = instance state dir.
	snapshotDriveName = "rootfs.img"
)

type manifestInput struct {
	Spec         apiv1alpha2.SandboxTemplateSpec
	SourceDigest string
	Kernel       string
	Rootfs       string
	VMState      string
	Memory       string
	Workdir      string
	Phases       snapshotPhaseTimings
	MitmCA       []mitmCALineage
}

func stageManifest(in manifestInput) ([]byte, error) {
	cache := map[string]string{}
	rootfsGiB, err := sizeGiB(in.Spec.Output.RootfsSize)
	if err != nil {
		return nil, err
	}
	manifest, err := buildManifest(in, cache, rootfsGiB)
	if err != nil {
		return nil, err
	}
	if err := applyNativeBootProvenance(&manifest, in.Phases, in.Kernel); err != nil {
		return nil, err
	}
	manifestBytes, err := artifacts.MarshalVMManifest(manifest)
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(in.Workdir, artifacts.VMManifestName), manifestBytes, 0o644); err != nil { //nolint:gosec // published artifact manifest, world-readable by design
		return nil, err
	}
	if err := artifacts.WriteSHA256SUMS(in.Workdir, templateFiles(in.Spec.Output.Mode), cache); err != nil {
		return nil, err
	}
	return manifestBytes, nil
}

func buildManifest(in manifestInput, cache map[string]string, rootfsGiB int) (artifacts.VMManifest, error) {
	var empty artifacts.VMManifest
	vcpuCount, memMiB, err := parseMachineResources(in.Spec.Machine)
	if err != nil {
		return empty, err
	}
	machine := artifacts.VMMachine{
		VCPUCount:       vcpuCount,
		MemoryMiB:       memMiB,
		RootfsSizeMiB:   int64(rootfsGiB) << 10,
		RootfsDriveID:   rootfsDirName,
		RootfsDrivePath: snapshotDriveName,
	}
	document := artifacts.NewVMManifest(machine, kernelVersion(in.Kernel), firecrackerBin, compatibilityCPUTemplate(in.Phases.CPUTemplate))
	fpr := in.Phases.FreePageReporting
	document.FreePageReporting = &fpr
	document.Lineage = &artifacts.VMLineage{
		Image:       in.Spec.Image,
		ImageDigest: in.SourceDigest,
		CreatedAt:   time.Now().UTC().Format(time.RFC3339),
	}
	document.Platform = templatePlatform(in.Spec, in.MitmCA)
	if in.Spec.Output.Mode == apiv1alpha2.SandboxSnapshotModeRootfsOnly {
		document.Platform.SnapshotMode = "rootfsOnly"
	}
	netCfg, err := resolveBakedGuestNetwork()
	if err != nil {
		return empty, err
	}
	document.GuestNetwork = &artifacts.VMGuestNetwork{
		Iface:   bakedGuestIface,
		MAC:     netCfg.MAC,
		IP:      netCfg.IP,
		Gateway: netCfg.Gateway,
		Netmask: netCfg.Netmask,
		MTU:     netCfg.MTU,
	}
	document.Files = map[string]artifacts.ManifestFile{}
	paths := map[string]string{
		rootfsImageName: in.Rootfs,
		vmstateFileName: in.VMState,
		memoryFileName:  in.Memory,
	}
	for _, name := range templateFiles(in.Spec.Output.Mode) {
		entry, err := artifacts.FileEntry(paths[name], cache)
		if err != nil {
			return empty, err
		}
		document.Files[name] = entry
	}
	return document, nil
}

func templatePlatform(spec apiv1alpha2.SandboxTemplateSpec, ca []mitmCALineage) *artifacts.VMPlatform {
	platform := &artifacts.VMPlatform{
		Execd:      spec.Execd,
		Entrypoint: spec.Entrypoint,
		Init:       spec.Init,
	}
	if len(spec.Envs) > 0 {
		platform.Envs = make(map[string]string, len(spec.Envs))
		for _, env := range spec.Envs {
			platform.Envs[env.Name] = env.Value
		}
	}
	if len(ca) > 0 {
		platform.EgressMitmCA = &artifacts.MITMCALineage{Certificates: ca}
	}
	return platform
}

func compatibilityCPUTemplate(cpuTemplate string) string {
	if cpuTemplate == "" {
		return artifacts.CPUTemplateNone
	}
	return cpuTemplate
}

func templateFiles(mode apiv1alpha2.SandboxSnapshotMode) []string {
	if mode == apiv1alpha2.SandboxSnapshotModeRootfsOnly {
		return []string{rootfsImageName}
	}
	return []string{rootfsImageName, vmstateFileName, memoryFileName}
}

func applyNativeBootProvenance(manifest *artifacts.VMManifest, phases snapshotPhaseTimings, kernel string) error {
	if phases.GuestControl == nil {
		return fmt.Errorf("native guest control requires a successful freeze/thaw probe")
	}
	entry, err := artifacts.FileEntry(kernel, nil)
	if err != nil {
		return err
	}
	if phases.KernelSHA256 != entry.SHA256 || strings.TrimSpace(phases.KernelCmdline) == "" {
		return fmt.Errorf("native snapshot kernel provenance is missing or changed")
	}
	manifest.Machine.PCIEnabled = phases.PCIEnabled
	manifest.Kernel.SHA256 = phases.KernelSHA256
	manifest.Kernel.Cmdline = phases.KernelCmdline
	manifest.GuestControl = phases.GuestControl
	return nil
}
