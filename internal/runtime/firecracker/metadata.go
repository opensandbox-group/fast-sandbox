package firecracker

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// vmMetadataName is the write-once discovery record next to the process log
// (the jail root in jailer mode, the state directory in direct mode). It
// carries the full Sandbox UID, which the jail directory name truncates to
// 32 characters. The reader contract: docs/reference/vm-metadata.md.
const vmMetadataName = "fast-sandbox.json"

const vmMetadataVersion = 1

// VMMetadata is the immutable per-VM discovery record for node-local agents;
// it carries no lifecycle state.
type VMMetadata struct {
	Version          int    `json:"version"`
	UID              string `json:"uid"`
	Namespace        string `json:"namespace"`
	Name             string `json:"name"`
	PlacementAttempt int64  `json:"placementAttempt,omitempty"`
}

// composeVMMetadata validates the record fields and emits the JSON payload.
func composeVMMetadata(metadata VMMetadata) ([]byte, error) {
	if metadata.UID == "" {
		return nil, fmt.Errorf("%w: VM metadata requires a Sandbox UID", ErrInvalidConfig)
	}
	return json.Marshal(metadata)
}

// createVMMetadataRecord creates the write-once record file (0o640). O_EXCL:
// an existing record is never rewritten; the caller treats an existing record
// as already published.
func createVMMetadataRecord(directory string) (*os.File, error) {
	if directory == "" {
		return nil, fmt.Errorf("%w: VM metadata requires a directory", ErrInvalidConfig)
	}
	return os.OpenFile(filepath.Join(directory, vmMetadataName), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)
}

// writeVMMetadataPayload emits the payload with a single write call: readers
// see either the full content or a short prefix and retry. No fsync — the
// worst case on power loss is one uncollected console.
func writeVMMetadataPayload(file *os.File, payload []byte) error {
	if _, err := file.Write(payload); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}
