package firecracker

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	fastletapi "fast-sandbox/internal/protocol/fastlet"
)

// longSandboxUID is a full 36-character Sandbox CR UID; the jail directory
// name only carries its first 32 characters.
const longSandboxUID = "6f9c1e8a-3b2d-4c5e-8f70-a1b2c3d4e5f6"

// writeVMMetadataRecordForTest publishes a record through the production
// primitives (compose, create, write) in one synchronous step.
func writeVMMetadataRecordForTest(t *testing.T, directory string, metadata VMMetadata) {
	t.Helper()
	payload, err := composeVMMetadata(metadata)
	require.NoError(t, err)
	file, err := createVMMetadataRecord(directory)
	require.NoError(t, err)
	require.NoError(t, writeVMMetadataPayload(file, payload))
}

// readVMMetadataForTest reads and decodes the record after provisioning.
func readVMMetadataForTest(t *testing.T, path string) VMMetadata {
	t.Helper()
	payload, err := os.ReadFile(path)
	require.NoError(t, err, "the discovery record must exist after provisioning returns")
	var decoded VMMetadata
	require.NoError(t, json.Unmarshal(payload, &decoded))
	return decoded
}

// holdMetadataPayload blocks the payload write inside the driver's publisher:
// entered closes once a write is in flight (and blocked), release unblocks
// it. The gate passes through exactly once, so later publications — a
// replacement VM's own publisher — are never delayed.
func holdMetadataPayload(entered, release chan struct{}) func(*os.File, []byte) error {
	var gate sync.Mutex
	held := false
	return func(file *os.File, payload []byte) error {
		gate.Lock()
		first := !held
		held = true
		gate.Unlock()
		if first {
			close(entered)
			<-release
		}
		return writeVMMetadataPayload(file, payload)
	}
}

func TestWriteVMMetadataRecordSchema(t *testing.T) {
	directory := t.TempDir()
	writeVMMetadataRecordForTest(t, directory, VMMetadata{
		Version: vmMetadataVersion, UID: longSandboxUID,
		Namespace: "team-a", Name: "sbx-7d9f2c", PlacementAttempt: 2,
	})
	path := filepath.Join(directory, vmMetadataName)
	payload, err := os.ReadFile(path)
	require.NoError(t, err)
	var fields map[string]any
	require.NoError(t, json.Unmarshal(payload, &fields))
	require.Equal(t, float64(1), fields["version"])
	require.Equal(t, longSandboxUID, fields["uid"])
	require.Equal(t, "team-a", fields["namespace"])
	require.Equal(t, "sbx-7d9f2c", fields["name"])
	require.Equal(t, float64(2), fields["placementAttempt"])
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o640), info.Mode().Perm())
}

func TestWriteVMMetadataRecordOmitsZeroPlacementAttempt(t *testing.T) {
	directory := t.TempDir()
	writeVMMetadataRecordForTest(t, directory, VMMetadata{
		Version: vmMetadataVersion, UID: longSandboxUID, Namespace: "team-a", Name: "sbx-7d9f2c",
	})
	payload, err := os.ReadFile(filepath.Join(directory, vmMetadataName))
	require.NoError(t, err)
	require.NotContains(t, string(payload), "placementAttempt")
}

func TestWriteVMMetadataRecordIsWriteOnce(t *testing.T) {
	directory := t.TempDir()
	first := VMMetadata{Version: vmMetadataVersion, UID: longSandboxUID, Namespace: "team-a", Name: "sbx-7d9f2c", PlacementAttempt: 1}
	writeVMMetadataRecordForTest(t, directory, first)
	// A stale publisher's create hits EEXIST and is treated as already
	// published: the record is never rewritten.
	_, err := createVMMetadataRecord(directory)
	require.True(t, os.IsExist(err))
	payload, err := os.ReadFile(filepath.Join(directory, vmMetadataName))
	require.NoError(t, err)
	var decoded VMMetadata
	require.NoError(t, json.Unmarshal(payload, &decoded))
	require.Equal(t, first, decoded)
}

func TestVMMetadataRejectsInvalid(t *testing.T) {
	_, err := composeVMMetadata(VMMetadata{})
	require.ErrorIs(t, err, ErrInvalidConfig)
	_, err = createVMMetadataRecord("")
	require.ErrorIs(t, err, ErrInvalidConfig)
}

func TestVMMEnginePublishVMMetadataDoesNotWaitForPayload(t *testing.T) {
	directory := t.TempDir()
	entered := make(chan struct{})
	release := make(chan struct{})
	engine := NewVMMEngine(VMMEngineConfig{
		Config:                 firecrackerConfigForTest(t, t.TempDir()),
		WriteVMMetadataPayload: holdMetadataPayload(entered, release),
	})
	identity := fastletapi.SandboxIdentity{
		SandboxUID:        "sandbox-1",
		Namespace:         "tenant-a",
		Name:              "sandbox-1",
		AssignmentAttempt: 1,
	}

	engine.publishVMMetadata(directory, identity)
	// The publisher is provably blocked mid-write while publishVMMetadata has
	// already returned: provisioning never waits for the payload.
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the payload write never started")
	}

	payload, err := os.ReadFile(filepath.Join(directory, vmMetadataName))
	require.NoError(t, err)
	require.Empty(t, payload, "the record is created before the payload lands")

	close(release)
	engine.metadataWG.Wait()
	require.Equal(t, VMMetadata{
		Version: vmMetadataVersion, UID: "sandbox-1", Namespace: "tenant-a",
		Name: "sandbox-1", PlacementAttempt: 1,
	}, readVMMetadataForTest(t, filepath.Join(directory, vmMetadataName)))
}

func TestStaleMetadataPublisherCannotWriteReplacementRecord(t *testing.T) {
	stateRoot := t.TempDir()
	entered := make(chan struct{})
	release := make(chan struct{})
	engine := NewVMMEngine(VMMEngineConfig{
		Config:                 firecrackerConfigForTest(t, stateRoot),
		WriteVMMetadataPayload: holdMetadataPayload(entered, release),
	})

	truncatedID := truncatedSandboxID(longSandboxUID)
	require.Len(t, truncatedID, 32)
	jailDir := jailerRoot(filepath.Join(stateRoot, jailerChrootBaseDir), "firecracker", truncatedID)
	require.NoError(t, os.MkdirAll(jailDir, 0o750))

	first := fastletapi.SandboxIdentity{
		SandboxUID:        longSandboxUID,
		Namespace:         "team-a",
		Name:              "sbx-7d9f2c",
		AssignmentAttempt: 1,
	}
	engine.publishVMMetadata(jailDir, first)
	<-entered // the first publisher is blocked mid-write

	// The replacement reuses the same truncated jail directory name: the
	// stale publisher's handle must keep pointing at the removed jail, never
	// at the recreated one.
	require.NoError(t, os.RemoveAll(jailDir))
	require.NoError(t, os.MkdirAll(jailDir, 0o750))
	replacement := first
	replacement.AssignmentAttempt = 2
	engine.publishVMMetadata(jailDir, replacement)

	// Only now unblock the stale publisher and let every write settle.
	close(release)
	engine.metadataWG.Wait()

	path := filepath.Join(jailDir, vmMetadataName)
	require.Equal(t, VMMetadata{
		Version: vmMetadataVersion, UID: longSandboxUID, Namespace: "team-a",
		Name: "sbx-7d9f2c", PlacementAttempt: 2,
	}, readVMMetadataForTest(t, path), "the stale publisher must not write the replacement's record")
}
