package main

import (
	"context"
	"debug/elf"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	"fast-sandbox/internal/artifacts"
	"fast-sandbox/internal/guestcontrol"
)

const (
	guestControlPort       = 1234
	guestControlSocketName = "guest-control.sock"
	guestControlGuestPath  = "usr/local/sbin/fsb-guest-control"
)

// Overridden by tests to point at a fixture ELF binary.
var guestControlHelperPath = "/usr/local/lib/fsb-guest-control"

func injectGuestControl(spec apiv1alpha2.SandboxTemplateSpec, rootfs string) (bool, error) {
	if spec.Output.Format != apiv1alpha2.ArtifactFormatOverlayBD && spec.Output.Format != apiv1alpha2.ArtifactFormatNative {
		return false, nil
	}
	if err := validateStaticELF(guestControlHelperPath); err != nil {
		return false, err
	}
	payload, err := os.ReadFile(guestControlHelperPath)
	if err != nil {
		return false, err
	}
	root, err := os.OpenRoot(rootfs)
	if err != nil {
		return false, err
	}
	defer root.Close()
	if err := ensureTrustedDirs(root, filepath.Dir(guestControlGuestPath), false); err != nil {
		return false, err
	}
	if err := writeTrustedExecdFile(root, guestControlGuestPath, payload, 0o755); err != nil {
		return false, err
	}
	return true, nil
}

func validateStaticELF(path string) error {
	binary, err := elf.Open(path)
	if err != nil {
		return err
	}
	defer binary.Close()
	want := elf.EM_X86_64
	if runtime.GOARCH == "arm64" {
		want = elf.EM_AARCH64
	}
	if binary.Machine != want {
		return fmt.Errorf("helper architecture %s does not match builder", binary.Machine)
	}
	for _, program := range binary.Progs {
		if program.Type == elf.PT_INTERP {
			return errors.New("guest helper must be statically linked")
		}
	}
	return nil
}

func probeNativeGuestControl(workdir string) (*artifacts.VMGuestControl, error) {
	version, err := guestcontrol.ProbeRootFilesystem(context.Background(), filepath.Join(workdir, guestControlSocketName), guestControlPort)
	if err != nil {
		return nil, fmt.Errorf("native guest helper probe: %w", err)
	}
	return &artifacts.VMGuestControl{
		Protocol:      guestcontrol.Protocol,
		Transport:     "vsock",
		Port:          guestControlPort,
		HelperVersion: version,
	}, nil
}

func verifyRestoredHelper(workdir string, control *artifacts.VMGuestControl) error {
	version, err := guestcontrol.ProbeRootFilesystem(context.Background(), filepath.Join(workdir, guestControlSocketName), control.Port)
	if err != nil {
		return fmt.Errorf("restored native guest helper probe: %w", err)
	}
	if version != control.HelperVersion {
		return errors.New("restored helper version changed")
	}
	return nil
}
