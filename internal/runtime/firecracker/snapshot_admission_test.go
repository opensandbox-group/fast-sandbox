package firecracker

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	apiv1alpha2 "fast-sandbox/api/v1alpha2"
	runtimecatalog "fast-sandbox/internal/catalog/runtime"
	"fast-sandbox/internal/firecrackervmm"
	fastletapi "fast-sandbox/internal/protocol/fastlet"
	runtimecontract "fast-sandbox/internal/runtime/contract"
	"fast-sandbox/internal/runtime/directvm"
)

func seedCheckSnapshotState(t *testing.T, stateRoot string, state *SandboxState) {
	t.Helper()
	dir := filepath.Join(stateRoot, sandboxStateDir, state.Config.Identity.SandboxUID)
	require.NoError(t, os.MkdirAll(dir, 0o750))
	require.NoError(t, saveState(dir, state))
}

func TestBackendSupportsRootfsBootCreateCapability(t *testing.T) {
	cfg := firecrackerConfigForTest(t, t.TempDir())
	assembled, err := OpenBackend(t.Context(), BackendConfig{
		Profile: runtimecatalog.RuntimeProfile{
			Name: apiv1alpha2.RuntimeFirecracker, Firecracker: &cfg,
			Capabilities: runtimecatalog.Capabilities{DefaultState: runtimecatalog.CapabilityReady},
		},
		BoundedRootfsBoot: true,
		CheckStorage:      func(context.Context, string) error { return nil },
	})
	require.NoError(t, err)
	defer func() { _ = assembled.Close() }()
	require.True(t, assembled.Backend.Capabilities.Node.RootfsBootCreate)
}

func TestBackendCheckSnapshot(t *testing.T) {
	baseIdentity := fastletapi.SandboxIdentity{
		SandboxUID: "sb-1", Namespace: "default", Name: "demo", FastletPodUID: "pod-1",
		InstanceGeneration: 1, RuntimeInstanceID: "rt-1", AssignmentAttempt: 1, RouteGeneration: 1,
	}
	staleIdentity := baseIdentity
	staleIdentity.RuntimeInstanceID = "rt-stale"
	missingIdentity := baseIdentity
	missingIdentity.SandboxUID = "sb-missing"

	ociImage := "oci://registry.example/ns/template:v1"
	nativeImage := "golden-v1"

	for _, tc := range []struct {
		name              string
		ociEnabled        string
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
			ociEnabled:      "true",
			vmmDir:          firecrackervmm.DefaultDir,
			seedState:       true,
			stateImage:      ociImage,
			statePhase:      PhaseRunning,
			stateVMMVersion: managedRootfsCaptureVersion,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeFull,
			},
		},
		{
			name:            "oci-rootfs-only-qualified-vmm",
			ociEnabled:      "true",
			vmmDir:          firecrackervmm.DefaultDir,
			seedState:       true,
			stateImage:      ociImage,
			statePhase:      PhaseRunning,
			stateVMMVersion: managedRootfsCaptureVersion,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeRootfsOnly,
			},
		},
		{
			name:            "oci-rootfs-only-rejects-unqualified-vmm-version",
			ociEnabled:      "true",
			vmmDir:          firecrackervmm.DefaultDir,
			seedState:       true,
			stateImage:      ociImage,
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
			ociEnabled:      "false",
			vmmDir:          firecrackervmm.DefaultDir,
			seedState:       true,
			stateImage:      ociImage,
			statePhase:      PhaseRunning,
			stateVMMVersion: managedRootfsCaptureVersion,
			input: &runtimecontract.SnapshotInput{
				SandboxID: "sb-1", Identity: &baseIdentity,
				Kind: fastletapi.SnapshotKindTemplate, Mode: fastletapi.SnapshotModeFull,
			},
			wantErr:         ErrInvalidConfig,
			wantErrContains: "FAST_SANDBOX_OCI_ENABLED=true",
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
			wantErrContains: "templateName",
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
				SandboxID: "sb-missing", Identity: &missingIdentity,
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
			wantErrContains: "identity",
		},
		{
			name:       "non-running-phase-rejected",
			seedState:  true,
			stateImage: nativeImage,
			statePhase: PhaseStarting,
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
			wantErr: directvm.ErrBootRecoveryPending,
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
			if tc.ociEnabled != "" {
				t.Setenv("FAST_SANDBOX_OCI_ENABLED", tc.ociEnabled)
			}
			stateRoot := t.TempDir()
			if tc.standardTopology {
				origStateRoot := standardFirecrackerStateRoot
				standardFirecrackerStateRoot = stateRoot
				t.Cleanup(func() { standardFirecrackerStateRoot = origStateRoot })
			}
			cfg := firecrackerConfigForTest(t, stateRoot)
			cfg.VMMDir = tc.vmmDir
			assembled, openErr := OpenBackend(t.Context(), BackendConfig{
				Profile: runtimecatalog.RuntimeProfile{
					Name: apiv1alpha2.RuntimeFirecracker, Firecracker: &cfg,
					Capabilities: runtimecatalog.Capabilities{DefaultState: runtimecatalog.CapabilityReady},
				},
				FastletPodUID: baseIdentity.FastletPodUID,
				CheckStorage:  func(context.Context, string) error { return nil },
				ProbeProcess:  func(int) error { return nil },
			})
			require.NoError(t, openErr)
			defer func() { _ = assembled.Close() }()

			var metaBefore []byte
			if tc.seedState {
				socket := startFakeFirecracker(t, func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					if r.URL.Path == "/version" {
						version := tc.stateVMMVersion
						if version == "" {
							version = "1.17.0"
						}
						_, _ = w.Write([]byte(`{"firecracker_version":"` + version + `"}`))
						return
					}
					_, _ = w.Write([]byte(`{"id":"sb-1","state":"Running","vmm_version":"1.17.0"}`))
				})
				dir := filepath.Join(stateRoot, sandboxStateDir, baseIdentity.SandboxUID)
				require.NoError(t, os.MkdirAll(dir, 0o750))
				require.NoError(t, os.WriteFile(filepath.Join(dir, rootfsImageName), []byte("rootfs"), 0o600))
				state := &SandboxState{
					Phase:             tc.statePhase,
					PID:               os.Getpid(),
					APIAddress:        socket,
					BootRecoveryError: tc.bootRecoveryError,
					Config: fastletapi.RuntimeSandboxConfig{
						Identity: baseIdentity,
						Desired:  fastletapi.SandboxDesiredSpec{Image: tc.stateImage},
					},
				}
				if !tc.omitStateVMM && tc.stateVMMVersion != "" {
					state.VMM = managedVMMSelection(tc.vmmDir, tc.stateVMMVersion)
				}
				if strings.HasPrefix(tc.stateImage, "oci://") {
					ociSandboxDir := filepath.Join(ociRootForPod(stateRoot, baseIdentity.FastletPodUID), "sandboxes", baseIdentity.SandboxUID)
					require.NoError(t, os.MkdirAll(ociSandboxDir, 0o750))
					require.NoError(t, os.WriteFile(filepath.Join(ociSandboxDir, "state.json"), []byte(`{"sandbox_id":"sb-1","rootfs_device":{"dev_path":"/dev/ublkb0"}}`), 0o600))
					engineMeta := map[string]string{EngineMetadataSourceRef: tc.stateImage}
					if state.VMM != nil {
						engineMeta[EngineMetadataVMMVersion] = state.VMM.Version
						engineMeta[EngineMetadataVMMBinaryPath] = state.VMM.BinaryPath
					}
					state.Direct = &directInstanceEnvelope{
						Attempt: directvm.VMRef{Identity: baseIdentity, Dir: dir, ControlEndpoint: socket},
						Phase:   directvm.InstancePhaseRunning,
						Source:  directvm.ArtifactRef{Ref: tc.stateImage, Provider: ArtifactProviderOCI},
						Prepared: &directvm.PreparedBoot{
							Source:           directvm.ArtifactRef{Ref: tc.stateImage, Provider: ArtifactProviderOCI},
							AttachedRootDisk: &directvm.DiskAttachment{Ref: directvm.DiskRef{Identity: baseIdentity, Provider: ArtifactProviderOCI, Device: "/dev/ublkb0"}, Path: "/dev/ublkb0"},
							Boot:             directvm.BootParameters{EngineMetadata: engineMeta},
						},
					}
				}
				seedCheckSnapshotState(t, stateRoot, state)
				var err error
				metaBefore, err = os.ReadFile(filepath.Join(stateRoot, sandboxStateDir, baseIdentity.SandboxUID, sandboxMetaName))
				require.NoError(t, err)
			}

			err := assembled.Backend.Capabilities.Snapshots.CheckSnapshot(t.Context(), tc.input)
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
