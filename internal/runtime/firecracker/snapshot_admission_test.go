package firecracker

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/firecrackervmm"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
)

func seedCheckSnapshotState(t *testing.T, stateRoot string, state *SandboxState) {
	t.Helper()
	dir := filepath.Join(stateRoot, sandboxStateDir, state.Config.Identity.SandboxUID)
	require.NoError(t, os.MkdirAll(dir, 0o750))
	require.NoError(t, saveState(dir, state))
}

func managedVMMSelection(vmmDir, version string) *firecrackervmm.Selection {
	return &firecrackervmm.Selection{
		Version:    version,
		BinaryPath: filepath.Join(vmmDir, "versions", version, "firecracker"),
	}
}

func TestDriverSupportsRootfsBootCreateCapability(t *testing.T) {
	var driver Driver
	var capability runtimecontract.RootfsBootCreateCapability = &driver
	require.True(t, capability.SupportsRootfsBootCreate())
}

func TestDriverCheckSnapshot(t *testing.T) {
	baseIdentity := fastletapi.SandboxIdentity{
		SandboxUID: "sb-1", Namespace: "default", Name: "demo", FastletPodUID: "pod-1",
		InstanceGeneration: 1, RuntimeInstanceID: "rt-1", AssignmentAttempt: 1, RouteGeneration: 1,
	}
	staleIdentity := baseIdentity
	staleIdentity.RuntimeInstanceID = "rt-stale"

	overlaybdImage := "oci://registry.example/ns/template:v1"
	nativeImage := "golden-v1"

	for _, tc := range []struct {
		name              string
		overlaybdEnabled        string
		vmmDir            string
		standardTopology  bool
		seedState         bool
		stateImage        string
		statePhase        VMPhase
		bootRecoveryError string
		stateVMMVersion   string
		omitStateVMM      bool
		input             *runtimecontract.SnapshotInput
		wantErr           error
		wantErrContains   string
	}{
		{
			name:            "oci-full-template-without-template-name",
			overlaybdEnabled:      "true",
			vmmDir:          firecrackervmm.DefaultDir,
			seedState:       true,
			stateImage:      overlaybdImage,
			statePhase:      PhaseRunning,
			stateVMMVersion: managedRootfsCaptureVersion,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeFull,
			},
		},
		{
			name:            "oci-rootfs-only-qualified-vmm",
			overlaybdEnabled:      "true",
			vmmDir:          firecrackervmm.DefaultDir,
			seedState:       true,
			stateImage:      overlaybdImage,
			statePhase:      PhaseRunning,
			stateVMMVersion: managedRootfsCaptureVersion,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeRootfsOnly,
			},
		},
		{
			name:            "oci-rootfs-only-rejects-unqualified-vmm-version",
			overlaybdEnabled:      "true",
			vmmDir:          firecrackervmm.DefaultDir,
			seedState:       true,
			stateImage:      overlaybdImage,
			statePhase:      PhaseRunning,
			stateVMMVersion: "1.16.1",
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeRootfsOnly,
			},
			wantErr:         runtimecontract.ErrSnapshotUnsupported,
			wantErrContains: managedRootfsCaptureVersion,
		},
		{
			name:            "oci-full-rejects-when-oci-disabled",
			overlaybdEnabled:      "false",
			vmmDir:          firecrackervmm.DefaultDir,
			seedState:       true,
			stateImage:      overlaybdImage,
			statePhase:      PhaseRunning,
			stateVMMVersion: managedRootfsCaptureVersion,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeFull,
			},
			wantErr:         ErrInvalidConfig,
			wantErrContains: "FAST_SANDBOX_OVERLAYBD_ENABLED=true",
		},
		{
			name:       "native-full-template-missing-template-name",
			seedState:  true,
			stateImage: nativeImage,
			statePhase: PhaseRunning,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeFull,
			},
			wantErr:         ErrInvalidConfig,
			wantErrContains: "templateName is required",
		},
		{
			name:       "native-full-template-with-template-name",
			seedState:  true,
			stateImage: nativeImage,
			statePhase: PhaseRunning,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeFull, TemplateName: "app-v2",
			},
		},
		{
			name:             "native-rootfs-only-qualified-node-passes",
			vmmDir:           firecrackervmm.DefaultDir,
			standardTopology: true,
			seedState:        true,
			stateImage:       nativeImage,
			statePhase:       PhaseRunning,
			stateVMMVersion:  managedRootfsCaptureVersion,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeRootfsOnly, TemplateName: "app-rootfs-v1",
			},
		},
		{
			name:             "native-rootfs-only-qualified-node-missing-template-name",
			vmmDir:           firecrackervmm.DefaultDir,
			standardTopology: true,
			seedState:        true,
			stateImage:       nativeImage,
			statePhase:       PhaseRunning,
			stateVMMVersion:  managedRootfsCaptureVersion,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeRootfsOnly,
			},
			wantErr:         ErrInvalidConfig,
			wantErrContains: "templateName is required",
		},
		{
			name:             "native-rootfs-only-unqualified-state-root-rejected",
			vmmDir:           firecrackervmm.DefaultDir,
			standardTopology: false,
			seedState:        true,
			stateImage:       nativeImage,
			statePhase:       PhaseRunning,
			stateVMMVersion:  managedRootfsCaptureVersion,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeRootfsOnly, TemplateName: "app-rootfs-v1",
			},
			wantErr:         runtimecontract.ErrSnapshotUnsupported,
			wantErrContains: "native RootfsOnly capture is not qualified",
		},
		{
			name:             "native-rootfs-only-fixed-binary-rejected",
			vmmDir:           "",
			standardTopology: true,
			seedState:        true,
			stateImage:       nativeImage,
			statePhase:       PhaseRunning,
			omitStateVMM:     true,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeRootfsOnly, TemplateName: "app-rootfs-v1",
			},
			wantErr: runtimecontract.ErrSnapshotUnsupported,
		},
		{
			name:             "native-rootfs-only-unmanaged-vmm-instance-rejected",
			vmmDir:           firecrackervmm.DefaultDir,
			standardTopology: true,
			seedState:        true,
			stateImage:       nativeImage,
			statePhase:       PhaseRunning,
			omitStateVMM:     true,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeRootfsOnly, TemplateName: "app-rootfs-v1",
			},
			wantErr:         runtimecontract.ErrSnapshotUnsupported,
			wantErrContains: "managed VMM",
		},
		{
			name:       "checkpoint-native-passes-without-template-name",
			seedState:  true,
			stateImage: nativeImage,
			statePhase: PhaseRunning,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindCheckpoint, Mode: fastletapi.SnapshotModeFull,
			},
		},
		{
			name:       "checkpoint-rejects-template-name",
			seedState:  true,
			stateImage: nativeImage,
			statePhase: PhaseRunning,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindCheckpoint, Mode: fastletapi.SnapshotModeFull, TemplateName: "bad",
			},
			wantErr:         ErrInvalidConfig,
			wantErrContains: "templateName must be empty",
		},
		{
			name:       "checkpoint-rejects-rootfs-only",
			seedState:  true,
			stateImage: nativeImage,
			statePhase: PhaseRunning,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindCheckpoint, Mode: fastletapi.SnapshotModeRootfsOnly,
			},
			wantErr:         ErrInvalidConfig,
			wantErrContains: "templates only",
		},
		{
			name:      "sandbox-not-found",
			seedState: false,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-missing", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindTemplate, TemplateName: "app-v2",
			},
			wantErr: runtimecontract.ErrSandboxNotFound,
		},
		{
			name:       "stale-identity-rejected",
			seedState:  true,
			stateImage: nativeImage,
			statePhase: PhaseRunning,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &staleIdentity,
				Kind: fastletapi.SnapshotKindTemplate, TemplateName: "app-v2",
			},
			wantErr:         ErrInvalidConfig,
			wantErrContains: "identity changed",
		},
		{
			name:       "non-running-phase-rejected",
			seedState:  true,
			stateImage: nativeImage,
			statePhase: PhaseStopped,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindTemplate, TemplateName: "app-v2",
			},
			wantErrContains: "not running",
		},
		{
			name:              "boot-recovery-pending-rejected",
			seedState:         true,
			stateImage:        nativeImage,
			statePhase:        PhaseRunning,
			bootRecoveryError: "pending recovery",
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindTemplate, TemplateName: "app-v2",
			},
			wantErrContains: "not running",
		},
		{
			name:      "unknown-mode-rejected",
			seedState: false,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Mode: "FutureMode",
			},
			wantErr: ErrInvalidConfig,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.overlaybdEnabled != "" {
				t.Setenv("FAST_SANDBOX_OVERLAYBD_ENABLED", tc.overlaybdEnabled)
			}
			stateRoot := t.TempDir()
			if tc.standardTopology {
				origStateRoot := standardFirecrackerStateRoot
				standardFirecrackerStateRoot = stateRoot
				t.Cleanup(func() { standardFirecrackerStateRoot = origStateRoot })
			}
			driver := &Driver{
				config: runtimecatalog.FirecrackerConfig{
					StateRoot: stateRoot,
					VMMDir:    tc.vmmDir,
				},
			}
			var metaBefore []byte
			if tc.seedState {
				state := &SandboxState{
					Phase:             tc.statePhase,
					BootRecoveryError: tc.bootRecoveryError,
					Config: fastletapi.RuntimeSandboxConfig{
						Identity: baseIdentity,
						Desired:  fastletapi.SandboxDesiredSpec{Image: tc.stateImage},
					},
				}
				if !tc.omitStateVMM && tc.stateVMMVersion != "" {
					state.VMM = managedVMMSelection(tc.vmmDir, tc.stateVMMVersion)
				}
				seedCheckSnapshotState(t, stateRoot, state)
				var err error
				metaBefore, err = os.ReadFile(filepath.Join(stateRoot, sandboxStateDir, baseIdentity.SandboxUID, sandboxMetaName))
				require.NoError(t, err)
			}

			err := driver.CheckSnapshot(t.Context(), tc.input)
			if tc.wantErr != nil || tc.wantErrContains != "" {
				require.Error(t, err)
				if tc.wantErr != nil {
					require.ErrorIs(t, err, tc.wantErr)
				}
				if tc.wantErrContains != "" {
					require.ErrorContains(t, err, tc.wantErrContains)
				}
			} else {
				require.NoError(t, err)
			}

			// Verify zero side effects: no staging directory created and meta.json untouched.
			require.NoDirExists(t, filepath.Join(stateRoot, snapshotStagingDir))
			if tc.seedState {
				metaAfter, readErr := os.ReadFile(filepath.Join(stateRoot, sandboxStateDir, baseIdentity.SandboxUID, sandboxMetaName))
				require.NoError(t, readErr)
				require.Equal(t, metaBefore, metaAfter)
			}
		})
	}
}
