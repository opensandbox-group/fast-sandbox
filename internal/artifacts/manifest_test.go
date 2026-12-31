package artifacts

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestCompatibilityCPUTemplate: the node-side tier resolution behind the
// scheduling label — allowlist membership maps to the template, everything
// else (Turin, an unknown version) lands on "none".
func TestCompatibilityCPUTemplate(t *testing.T) {
	tests := []struct {
		name     string
		version  string
		identity CPUIdentity
		want     string
	}{
		{name: "cascade lake", version: "1.16.1", identity: CPUIdentity{Vendor: VendorGenuineIntel, Family: 6, Model: 85, Stepping: 7}, want: "T2"},
		{name: "ice lake", version: "1.16.1", identity: CPUIdentity{Vendor: VendorGenuineIntel, Family: 6, Model: 106, Stepping: 6}, want: "T2"},
		{name: "milan", version: "1.16.1", identity: CPUIdentity{Vendor: VendorAuthenticAMD, Family: 25, Model: 1, Stepping: 1}, want: "T2A"},
		{name: "turin", version: "1.16.1", identity: CPUIdentity{Vendor: VendorAuthenticAMD, Family: 26, Model: 17}, want: "none"},
		{name: "skylake wrong stepping", version: "1.16.1", identity: CPUIdentity{Vendor: VendorGenuineIntel, Family: 6, Model: 85, Stepping: 5}, want: "none"},
		{name: "unknown version", version: "9.9.9", identity: CPUIdentity{Vendor: VendorGenuineIntel, Family: 6, Model: 85, Stepping: 7}, want: "none"},
	}
	for _, test := range tests {
		if got := CompatibilityCPUTemplate(test.version, test.identity); got != test.want {
			t.Fatalf("%s: CompatibilityCPUTemplate = %q, want %q", test.name, got, test.want)
		}
	}
}

// TestParseFirecrackerVersion: both historical output shapes parse — the
// attached "v1.16.1" token (current releases) and the bare "v" token
// followed by the version (older releases).
func TestParseFirecrackerVersion(t *testing.T) {
	tests := []struct {
		name   string
		output string
		want   string
	}{
		{name: "attached v-token", output: "Firecracker v1.16.1\n", want: "1.16.1"},
		{name: "bare v-token", output: "Firecracker v 1.16.1\n", want: "1.16.1"},
		{name: "no version", output: "Firecracker\n", want: unknownProvenanceValue},
		{name: "empty", output: "", want: unknownProvenanceValue},
	}
	for _, test := range tests {
		if got := parseFirecrackerVersion(test.output); got != test.want {
			t.Fatalf("%s: parseFirecrackerVersion(%q) = %q, want %q", test.name, test.output, got, test.want)
		}
	}
}

// TestParseCPUIdentityIntel: a standard /proc/cpuinfo processor block yields
// the full structured identity, stepping included.
func TestParseCPUIdentityIntel(t *testing.T) {
	payload := []byte("processor\t: 0\n" +
		"vendor_id\t: GenuineIntel\n" +
		"cpu family\t: 6\n" +
		"model\t\t: 85\n" +
		"model name\t: Intel(R) Xeon(R) Platinum 8269CY CPU @ 2.60GHz\n" +
		"stepping\t: 7\n")
	identity := parseCPUIdentity(payload)
	if identity.Vendor != "GenuineIntel" || identity.Family != 6 || identity.Model != 85 || identity.Stepping != 7 {
		t.Fatalf("identity = %+v, want GenuineIntel family 6 model 85 stepping 7", identity)
	}
	if identity.ModelName != "Intel(R) Xeon(R) Platinum 8269CY CPU @ 2.60GHz" {
		t.Fatalf("model name = %q", identity.ModelName)
	}
}

// TestCPUIdentityLabel: the scheduling-label rendering of the none-tier
// identity; an unknown vendor renders empty (no label).
func TestCPUIdentityLabel(t *testing.T) {
	if got, want := CPUIdentityLabel(CPUIdentity{Vendor: VendorAuthenticAMD, Family: 26, Model: 17}), "AuthenticAMD-26-17"; got != want {
		t.Fatalf("CPUIdentityLabel = %q, want %q", got, want)
	}
	if got := CPUIdentityLabel(CPUIdentity{Vendor: "unknown"}); got != "" {
		t.Fatalf("CPUIdentityLabel = %q, want empty", got)
	}
}

// TestCPUSteppingLabel: the stepping rides beside the identity label,
// stepping 0 included; an unknown vendor renders empty, as the identity.
func TestCPUSteppingLabel(t *testing.T) {
	if got := CPUSteppingLabel(CPUIdentity{Vendor: VendorAuthenticAMD, Family: 26, Model: 17}); got != "0" {
		t.Fatalf("CPUSteppingLabel = %q, want 0", got)
	}
	if got := CPUSteppingLabel(CPUIdentity{Vendor: VendorGenuineIntel, Family: 6, Model: 143, Stepping: 8}); got != "8" {
		t.Fatalf("CPUSteppingLabel = %q, want 8", got)
	}
	if got := CPUSteppingLabel(CPUIdentity{Vendor: "unknown", Stepping: 3}); got != "" {
		t.Fatalf("CPUSteppingLabel = %q, want empty", got)
	}
}

// TestMatchRestoreCompatibility covers the tiered admission contract: the
// template allowlist tier, the unmasked identity-equality tier, legacy
// manifests, and the Firecracker version gate.
func TestMatchRestoreCompatibility(t *testing.T) {
	intelCL := CPUIdentity{Vendor: VendorGenuineIntel, Family: 6, Model: 85, Stepping: 7}
	amdTurin := CPUIdentity{Vendor: VendorAuthenticAMD, Family: 26, Model: 17}

	t2CLSnapshot := SnapshotCompatibility{
		Vendor: VendorGenuineIntel, CPUFamily: 6, CPUModel: 85, CPUStepping: 7,
		CPUTemplate: "T2", FirecrackerVersion: "1.16.1",
	}

	tests := []struct {
		name    string
		compat  SnapshotCompatibility
		local   CPUIdentity
		fcLocal string
		wantErr error
	}{
		{
			name:    "T2 snapshot restores on another allowlisted model (identity tier replaced)",
			compat:  t2CLSnapshot,
			local:   CPUIdentity{Vendor: VendorGenuineIntel, Family: 6, Model: 106, Stepping: 6},
			fcLocal: "1.16.1",
		},
		{
			name:    "T2 snapshot restores on a same-model different-stepping host",
			compat:  t2CLSnapshot,
			local:   CPUIdentity{Vendor: VendorGenuineIntel, Family: 6, Model: 85, Stepping: 4},
			fcLocal: "1.16.1",
		},
		{
			name:    "T2 snapshot rejected on a host outside the allowlist",
			compat:  t2CLSnapshot,
			local:   amdTurin,
			fcLocal: "1.16.1",
			wantErr: ErrCPUIncompatible,
		},
		{
			name:    "T2 snapshot rejected on same vendor/family/model but unlisted stepping",
			compat:  t2CLSnapshot,
			local:   CPUIdentity{Vendor: VendorGenuineIntel, Family: 6, Model: 85, Stepping: 5},
			fcLocal: "1.16.1",
			wantErr: ErrCPUIncompatible,
		},
		{
			name:    "T2A snapshot restores on Milan",
			compat:  SnapshotCompatibility{Vendor: VendorAuthenticAMD, CPUTemplate: "T2A", FirecrackerVersion: "1.16.1"},
			local:   CPUIdentity{Vendor: VendorAuthenticAMD, Family: 25, Model: 1, Stepping: 1},
			fcLocal: "1.16.1",
		},
		{
			name:    "T2A snapshot rejected on Turin",
			compat:  SnapshotCompatibility{Vendor: VendorAuthenticAMD, CPUFamily: 26, CPUModel: 17, CPUTemplate: "T2A", FirecrackerVersion: "1.16.1"},
			local:   amdTurin,
			fcLocal: "1.16.1",
			wantErr: ErrCPUIncompatible,
		},
		{
			name:    "unmasked snapshot restores on the identical identity",
			compat:  SnapshotCompatibility{Vendor: VendorAuthenticAMD, CPUFamily: 26, CPUModel: 17, CPUStepping: 0, CPUTemplate: "none", FirecrackerVersion: "1.16.1"},
			local:   amdTurin,
			fcLocal: "1.16.1",
		},
		{
			name:    "unmasked snapshot rejected on unmatched stepping (exact FMS)",
			compat:  SnapshotCompatibility{Vendor: VendorAuthenticAMD, CPUFamily: 26, CPUModel: 17, CPUStepping: 0, CPUTemplate: "none", FirecrackerVersion: "1.16.1"},
			local:   CPUIdentity{Vendor: VendorAuthenticAMD, Family: 26, Model: 17, Stepping: 2},
			fcLocal: "1.16.1",
			wantErr: ErrCPUIncompatible,
		},
		{
			name:    "unmasked snapshot rejected when both identities are unresolved (fail closed)",
			compat:  SnapshotCompatibility{Vendor: "unknown", CPUTemplate: "none", FirecrackerVersion: "1.16.1"},
			local:   CPUIdentity{Vendor: "unknown"},
			fcLocal: "1.16.1",
			wantErr: ErrCPUIncompatible,
		},
		{
			name:    "unmasked snapshot rejected on a different model",
			compat:  SnapshotCompatibility{Vendor: VendorGenuineIntel, CPUFamily: 6, CPUModel: 85, CPUTemplate: "none", FirecrackerVersion: "1.16.1"},
			local:   amdTurin,
			fcLocal: "1.16.1",
			wantErr: ErrCPUIncompatible,
		},
		{
			name:    "firecracker version gate fires before the CPU tier",
			compat:  t2CLSnapshot,
			local:   intelCL,
			fcLocal: "1.17.0",
			wantErr: ErrFirecrackerVersionMismatch,
		},
		{
			name:    "unknown template row for an unmatched version",
			compat:  SnapshotCompatibility{Vendor: VendorGenuineIntel, CPUTemplate: "T2", FirecrackerVersion: "9.9.9"},
			local:   intelCL,
			fcLocal: "9.9.9",
			wantErr: ErrUnknownCPUTemplate,
		},
		{
			name:    "legacy manifest reports the legacy sentinel",
			compat:  SnapshotCompatibility{},
			local:   intelCL,
			fcLocal: "1.16.1",
			wantErr: ErrLegacyCompatibility,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := MatchRestoreCompatibility(test.compat, test.local, test.fcLocal)
			if test.wantErr == nil {
				if err != nil {
					t.Fatalf("MatchRestoreCompatibility() = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("MatchRestoreCompatibility() = %v, want %v", err, test.wantErr)
			}
		})
	}
}

// TestParseCPUIdentitySharedAcrossModelNames: 8163 and 8269CY carry
// different marketing strings but the same CPUID identity (family 6, model
// 85) — the identity fields, not the name, are what consumers match.
func TestParseCPUIdentitySharedAcrossModelNames(t *testing.T) {
	skylake := parseCPUIdentity([]byte("vendor_id\t: GenuineIntel\ncpu family\t: 6\nmodel\t\t: 85\nmodel name\t: Intel(R) Xeon(R) Platinum 8163 CPU @ 2.50GHz\n"))
	cascadelake := parseCPUIdentity([]byte("vendor_id\t: GenuineIntel\ncpu family\t: 6\nmodel\t\t: 85\nmodel name\t: Intel(R) Xeon(R) Platinum 8269CY CPU @ 2.50GHz\n"))
	if skylake.Vendor != cascadelake.Vendor || skylake.Family != cascadelake.Family || skylake.Model != cascadelake.Model {
		t.Fatalf("identities diverge: %+v vs %+v", skylake, cascadelake)
	}
	if skylake.ModelName == cascadelake.ModelName {
		t.Fatalf("marketing strings should differ: %q", skylake.ModelName)
	}
}

// TestParseCPUIdentityAMD: a Genoa host parses with the AMD vendor identity.
func TestParseCPUIdentityAMD(t *testing.T) {
	payload := []byte("processor\t: 0\n" +
		"vendor_id\t: AuthenticAMD\n" +
		"cpu family\t: 25\n" +
		"model\t\t: 17\n" +
		"model name\t: AMD EPYC 9T24 96-Core Processor\n")
	identity := parseCPUIdentity(payload)
	if identity.Vendor != "AuthenticAMD" || identity.Family != 25 || identity.Model != 17 {
		t.Fatalf("identity = %+v, want AuthenticAMD family 25 model 17", identity)
	}
}

// TestParseCPUIdentityUnparsable: missing fields keep the unknown
// provenance placeholders instead of failing.
func TestParseCPUIdentityUnparsable(t *testing.T) {
	identity := parseCPUIdentity([]byte("not a cpuinfo payload\n"))
	if identity.Vendor != unknownProvenanceValue || identity.Family != 0 || identity.Model != 0 || identity.ModelName != "" {
		t.Fatalf("identity = %+v, want unknown vendor and zeroed identity", identity)
	}
	// The first processor block wins over later ones.
	duplicated := parseCPUIdentity([]byte("vendor_id\t: GenuineIntel\ncpu family\t: 6\nmodel\t\t: 85\nmodel name\t: first\nvendor_id\t: AuthenticAMD\ncpu family\t: 25\nmodel\t\t: 17\nmodel name\t: second\n"))
	if duplicated.Vendor != "GenuineIntel" || duplicated.Family != 6 || duplicated.Model != 85 || duplicated.ModelName != "first" {
		t.Fatalf("identity = %+v, want the first block only", duplicated)
	}
}

func TestVMManifestContract(t *testing.T) {
	valid := VMManifest{SchemaVersion: VMManifestVersion, Runtime: "firecracker", Machine: VMMachine{VCPUCount: 2, MemoryMiB: 1024, RootfsSizeMiB: 20480, RootfsDriveID: "rootfs", RootfsDrivePath: VMRootfsDrivePath}, Kernel: VMKernel{Version: "6.1.177"}, Compatibility: SnapshotCompatibility{CPUArch: "x86_64", FirecrackerVersion: "1.16.1", CPUTemplate: CPUTemplateNone, Vendor: VendorGenuineIntel, CPUFamily: 6, CPUModel: 85, CPUStepping: 7}}
	raw, err := MarshalVMManifest(valid)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeVMManifest(raw)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Machine != valid.Machine || decoded.Platform != nil || decoded.FreePageReporting != nil {
		t.Fatalf("standalone contract changed: %+v", decoded)
	}
	for _, supported := range []bool{true, false} {
		document := valid
		document.FreePageReporting = &supported
		raw, err := MarshalVMManifest(document)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := DecodeVMManifest(raw)
		if err != nil {
			t.Fatal(err)
		}
		if decoded.FreePageReporting == nil || *decoded.FreePageReporting != supported {
			t.Fatalf("freePageReporting = %v, want recorded %t", decoded.FreePageReporting, supported)
		}
	}
	memDoc := valid
	memDoc.MemorySnapshot = &VMMemorySnapshot{Type: MemorySnapshotTypeDiff, LogicalBytes: 1 << 30, AllocatedBytes: 16 << 10}
	raw, err = MarshalVMManifest(memDoc)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err = DecodeVMManifest(raw)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.MemorySnapshot == nil || *decoded.MemorySnapshot != *memDoc.MemorySnapshot {
		t.Fatalf("memorySnapshot = %+v, want %+v", decoded.MemorySnapshot, memDoc.MemorySnapshot)
	}
	for _, test := range []struct {
		name   string
		change func(*VMManifest)
	}{
		{"unsupported version", func(m *VMManifest) { m.SchemaVersion = 99 }},
		{"missing version", func(m *VMManifest) { m.SchemaVersion = 0 }},
		{"runtime", func(m *VMManifest) { m.Runtime = "other" }},
		{"cpu", func(m *VMManifest) { m.Machine.VCPUCount = 0 }},
		{"memory", func(m *VMManifest) { m.Machine.MemoryMiB = 0 }},
		{"disk", func(m *VMManifest) { m.Machine.RootfsSizeMiB = 0 }},
		{"overflow", func(m *VMManifest) { m.Machine.RootfsSizeMiB = 1 << 60 }},
		{"drive", func(m *VMManifest) { m.Machine.RootfsDrivePath = "/dev/ublkb0" }},
		{"kernel", func(m *VMManifest) { m.Kernel.Version = "" }},
		{"arch", func(m *VMManifest) { m.Compatibility.CPUArch = "" }},
		{"version", func(m *VMManifest) { m.Compatibility.FirecrackerVersion = "unknown" }},
		{"cpu identity", func(m *VMManifest) { m.Compatibility.Vendor = "unknown" }},
		{"cpu template", func(m *VMManifest) { m.Compatibility.CPUTemplate = "other" }},
		{"network", func(m *VMManifest) { m.GuestNetwork = &VMGuestNetwork{Iface: "eth0"} }},
		{"owner", func(m *VMManifest) { m.Platform = &VMPlatform{Checkpoint: &CheckpointOwner{SandboxUID: "owner"}} }},
		{"memorySnapshot-type", func(m *VMManifest) {
			m.MemorySnapshot = &VMMemorySnapshot{Type: "Unknown", LogicalBytes: 4096, AllocatedBytes: 0}
		}},
		{"memorySnapshot-allocated-exceeds-logical", func(m *VMManifest) {
			m.MemorySnapshot = &VMMemorySnapshot{Type: MemorySnapshotTypeDiff, LogicalBytes: 4096, AllocatedBytes: 8192}
		}},
		{"memorySnapshot-on-rootfsOnly", func(m *VMManifest) {
			m.Platform = &VMPlatform{SnapshotMode: "rootfsOnly"}
			m.Kernel.Cmdline = "console=ttyS0 root=/dev/vda rw init=/init"
			m.MemorySnapshot = &VMMemorySnapshot{Type: MemorySnapshotTypeFull, LogicalBytes: 4096, AllocatedBytes: 0}
		}},
		{"pausedVolumes-without-checkpoint", func(m *VMManifest) {
			m.Platform = &VMPlatform{
				PausedVolumes: []PausedVolumeHandle{{ClaimName: "ws", FSUUID: "1111-2222", VolumeEpoch: 1}},
			}
		}},
		{"pausedVolumes-empty-claim", func(m *VMManifest) {
			m.Platform = &VMPlatform{
				Checkpoint:    &CheckpointOwner{SandboxUID: "sb-1", Namespace: "default"},
				PausedVolumes: []PausedVolumeHandle{{ClaimName: "", FSUUID: "1111-2222", VolumeEpoch: 1}},
			}
		}},
		{"pausedVolumes-zero-epoch", func(m *VMManifest) {
			m.Platform = &VMPlatform{
				Checkpoint:    &CheckpointOwner{SandboxUID: "sb-1", Namespace: "default"},
				PausedVolumes: []PausedVolumeHandle{{ClaimName: "ws", FSUUID: "1111-2222", VolumeEpoch: 0}},
			}
		}},
		{"pausedVolumes-duplicate-claim", func(m *VMManifest) {
			m.Platform = &VMPlatform{
				Checkpoint: &CheckpointOwner{SandboxUID: "sb-1", Namespace: "default"},
				PausedVolumes: []PausedVolumeHandle{
					{ClaimName: "ws", FSUUID: "1111-2222", VolumeEpoch: 1},
					{ClaimName: "ws", FSUUID: "3333-4444", VolumeEpoch: 1},
				},
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			doc := valid
			test.change(&doc)
			raw, err := json.Marshal(doc)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = DecodeVMManifest(raw); err == nil {
				t.Fatal("invalid contract accepted")
			}
		})
	}

	for _, test := range []struct {
		name   string
		change func(*VMManifest)
	}{
		{"valid-checkpoint-pausedVolumes", func(m *VMManifest) {
			m.Platform = &VMPlatform{
				Checkpoint: &CheckpointOwner{SandboxUID: "sb-1", Namespace: "default"},
				PausedVolumes: []PausedVolumeHandle{
					{ClaimName: "ws-rw", FSUUID: "11111111-2222-3333-4444-555555555555", ReadOnly: false, CacheType: "Unsafe", VolumeEpoch: 2},
					{ClaimName: "ws-ro", FSUUID: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", ReadOnly: true, CacheType: "Writeback", VolumeEpoch: 1},
				},
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			doc := valid
			test.change(&doc)
			raw, err := MarshalVMManifest(doc)
			if err != nil {
				t.Fatalf("MarshalVMManifest failed: %v", err)
			}
			decoded, err := DecodeVMManifest(raw)
			if err != nil {
				t.Fatalf("DecodeVMManifest failed: %v", err)
			}
			if decoded.Platform == nil || len(decoded.Platform.PausedVolumes) != 2 || decoded.Platform.PausedVolumes[0].VolumeEpoch != 2 {
				t.Fatalf("unexpected decoded pausedVolumes: %+v", decoded.Platform)
			}
		})
	}

	sparseFile := filepath.Join(t.TempDir(), "sparse-memory.snap")
	f, err := os.Create(sparseFile)
	if err != nil {
		t.Fatal(err)
	}
	const logical = int64(64 << 20)
	if _, err := f.WriteAt([]byte("dirty"), 32<<20); err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(logical); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	gotLogical, gotAllocated, err := AllocatedFileBytes(sparseFile)
	if err != nil {
		t.Fatal(err)
	}
	if gotLogical != logical || gotAllocated <= 0 || gotAllocated >= 4<<20 {
		t.Fatalf("AllocatedFileBytes = (%d, %d), want (%d, (0, 4MiB))", gotLogical, gotAllocated, logical)
	}
}

func TestParseDiffMemoryDisabled(t *testing.T) {
	for _, tc := range []struct {
		raw      string
		disabled bool
		valid    bool
	}{
		{"", false, true},
		{"0", false, true},
		{"false", false, true},
		{"NO", false, true},
		{"off", false, true},
		{"1", true, true},
		{"TRUE", true, true},
		{"yes", true, true},
		{"On", true, true},
		{"invalid", false, false},
	} {
		disabled, valid := ParseDiffMemoryDisabled(tc.raw)
		require.Equal(t, tc.disabled, disabled, tc.raw)
		require.Equal(t, tc.valid, valid, tc.raw)
	}

	var warned string
	t.Setenv(DisableDiffMemorySnapshotEnv, "bogus")
	require.True(t, DiffMemorySnapshotEnabled(func(msg string) { warned = msg }))
	require.Contains(t, warned, DisableDiffMemorySnapshotEnv)

	t.Setenv(DisableDiffMemorySnapshotEnv, "yes")
	require.False(t, DiffMemorySnapshotEnabled(nil))
}

func TestRootfsManifestRetainsArchitectureButNotCPUState(t *testing.T) {
	m := VMManifest{SchemaVersion: 1, Runtime: "firecracker", Machine: VMMachine{VCPUCount: 1, MemoryMiB: 256, RootfsSizeMiB: 1024, RootfsDrivePath: VMRootfsDrivePath}, Kernel: VMKernel{Version: "6.1.177", Cmdline: "root=/dev/vda rw init=/init"}, Compatibility: SnapshotCompatibility{CPUArch: "aarch64", FirecrackerVersion: "1.16.1"}, Platform: &VMPlatform{SnapshotMode: "rootfsOnly"}}
	require.NoError(t, m.Validate())
	full := m
	full.Platform = nil
	require.Error(t, full.Validate(), "Full must still require CPU provenance")
	for _, mutate := range []func(*VMManifest){
		func(v *VMManifest) { v.Compatibility.CPUArch = "riscv64" },
		func(v *VMManifest) { v.Kernel.Cmdline = "" },
		func(v *VMManifest) { v.Files = map[string]ManifestFile{"memory.snap": {}} },
		func(v *VMManifest) { v.GuestControl = &VMGuestControl{Protocol: "typo"} },
	} {
		copy := m
		mutate(&copy)
		require.Error(t, copy.Validate())
	}
}

func TestBundleChecksumsRejectAmbiguousExpectations(t *testing.T) {
	sum := strings.Repeat("a", 64)
	entries, err := ParseSHA256SUMS([]byte("# bundle\n" + sum + "  ./firecracker\n" + sum + " *libexec/overlaybd-ublkd\n"))
	require.NoError(t, err)
	require.Equal(t, sum, entries["firecracker"])
	require.Equal(t, sum, entries["libexec/overlaybd-ublkd"])
	for _, raw := range []string{"", sum + "  ../firecracker", sum + "  /firecracker", strings.Repeat("z", 64) + "  firecracker", sum + "  firecracker\n" + sum + "  ./firecracker"} {
		_, err := ParseSHA256SUMS([]byte(raw))
		require.Error(t, err)
	}
}

func TestFirecracker117TemplateCompatibility(t *testing.T) {
	for _, cpu := range []CPUIdentity{
		{Vendor: VendorGenuineIntel, Family: 6, Model: 85, Stepping: 7},
		{Vendor: VendorAuthenticAMD, Family: 25, Model: 1, Stepping: 1},
	} {
		template := CompatibilityCPUTemplate("1.17.0", cpu)
		require.Equal(t, CompatibilityCPUTemplate("1.16.1", cpu), template)
		compat := SnapshotCompatibility{FirecrackerVersion: "1.17.0", CPUTemplate: template}
		require.NoError(t, MatchRestoreCompatibility(compat, cpu, "1.17.0"))
		require.ErrorIs(t, MatchRestoreCompatibility(compat, cpu, "1.16.1"), ErrFirecrackerVersionMismatch)
	}
}

func TestParseCPUIdentityPreservesZeroModelAndSteppingOnCoreZero(t *testing.T) {
	payload := []byte(
		"processor\t: 0\n" +
			"vendor_id\t: AuthenticAMD\n" +
			"cpu family\t: 26\n" +
			"model\t\t: 0\n" +
			"stepping\t: 0\n" +
			"model name\t: Core Zero\n\n" +
			"processor\t: 1\n" +
			"vendor_id\t: AuthenticAMD\n" +
			"cpu family\t: 26\n" +
			"model\t\t: 17\n" +
			"stepping\t: 4\n" +
			"model name\t: Core One\n",
	)
	got := parseCPUIdentity(payload)
	require.Equal(t, CPUIdentity{
		Vendor:    VendorAuthenticAMD,
		Family:    26,
		Model:     0,
		Stepping:  0,
		ModelName: "Core Zero",
	}, got)

	// Without a blank line, explicit zero values on processor 0 still win.
	noBlank := []byte(
		"vendor_id\t: GenuineIntel\n" +
			"cpu family\t: 6\n" +
			"model\t\t: 0\n" +
			"stepping\t: 0\n" +
			"vendor_id\t: GenuineIntel\n" +
			"cpu family\t: 6\n" +
			"model\t\t: 85\n" +
			"stepping\t: 7\n",
	)
	gotNoBlank := parseCPUIdentity(noBlank)
	require.Equal(t, 0, gotNoBlank.Model)
	require.Equal(t, 0, gotNoBlank.Stepping)
}

func TestFirecrackerVersionStatCachingAndTimeout(t *testing.T) {
	dir := t.TempDir()
	counterFile := filepath.Join(dir, "count")
	bin := filepath.Join(dir, "firecracker")
	writeScript := func(body string) {
		t.Helper()
		tmp := bin + ".tmp"
		require.NoError(t, os.WriteFile(tmp, []byte("#!/bin/sh\n"+body), 0o755))
		require.NoError(t, os.Rename(tmp, bin))
	}

	writeScript("printf 'x' >> '" + counterFile + "'\necho 'Firecracker v1.16.1'\n")
	require.Equal(t, "1.16.1", FirecrackerVersion(bin))
	require.Equal(t, "1.16.1", FirecrackerVersion(bin))
	counts, err := os.ReadFile(counterFile)
	require.NoError(t, err)
	require.Len(t, counts, 1, "unchanged binary must hit stat-identity cache")

	// Atomic binary upgrade replaces the inode and invalidates the cached version.
	writeScript("printf 'x' >> '" + counterFile + "'\necho 'Firecracker v1.17.0'\n")
	require.Equal(t, "1.17.0", FirecrackerVersion(bin))
	counts, err = os.ReadFile(counterFile)
	require.NoError(t, err)
	require.Len(t, counts, 2)

	// Hanging binary is bounded by timeout and returns unknown.
	hangBin := filepath.Join(dir, "firecracker-hang")
	require.NoError(t, os.WriteFile(hangBin, []byte("#!/bin/sh\nsleep 10\n"), 0o755))
	require.Equal(t, unknownProvenanceValue, firecrackerVersionWithTimeout(hangBin, 50*time.Millisecond))
}
