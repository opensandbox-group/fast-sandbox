package resourceadmission

// nodefence.go carries the node-level cordon into the memory observer. The
// Fastlet cannot read the Node itself (only the firecracker runtime-agent
// may), so the probe reports what the agent last observed; the observer
// turns it into the resource-admission fence, reusing the heartbeat path
// that already carries HOST_MEMORY_PRESSURE.

// NodeFenceProbe reports the node's cordon state (spec.unschedulable) as
// observed through the node-level runtime-agent. cordoned is the last
// observed state; observed is false when the Fastlet cannot see the node at
// all (no agent socket, agent unreachable, or an agent that does not run
// the node reconciler).
type NodeFenceProbe func() (cordoned bool, observed bool)

// WithNodeFence returns a Reader whose samples carry the node's cordon
// state. The probe runs on every sample, so a cordon (or its removal) is
// reflected as soon as the agent has observed it and the Fastlet's next
// heartbeat carries the new admission state. A nil reader or probe is
// returned unchanged, which keeps local-mode Fastlets on their historical
// path.
func WithNodeFence(reader Reader, probe NodeFenceProbe) Reader {
	if reader == nil || probe == nil {
		return reader
	}
	return fenceReader{reader: reader, probe: probe}
}

type fenceReader struct {
	reader Reader
	probe  NodeFenceProbe
}

func (r fenceReader) Read() (Sample, error) {
	sample, err := r.reader.Read()
	cordoned, observed := r.probe()
	sample.NodeCordoned, sample.NodeCordonedObserved = observed && cordoned, observed
	return sample, err
}
