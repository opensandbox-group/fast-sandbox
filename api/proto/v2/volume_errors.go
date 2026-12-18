package fastpathv2

// ErrorDomainFastPath is the gRPC ErrorInfo domain used for structured
// FastPath status errors.
const ErrorDomainFastPath = "sandbox.fast.io/fastpath"

// Structured volume error reason tokens matching VolumeErrorReason enum names.
// They align with opensandbox-server HTTP error mapping:
//   - ReasonVolumeInUse            -> 409 VOLUME::IN_USE
//   - ReasonVolumeCapacityMismatch -> 400 VOLUME::CAPACITY_MISMATCH
//   - ReasonVolumeNotFound         -> 404 VOLUME::PVC_NOT_FOUND
const (
	ReasonVolumeInUse            = "REASON_VOLUME_IN_USE"
	ReasonVolumeCapacityMismatch = "REASON_VOLUME_CAPACITY_MISMATCH"
	ReasonVolumeNotFound         = "REASON_VOLUME_NOT_FOUND"
)
