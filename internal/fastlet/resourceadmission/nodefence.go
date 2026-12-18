package resourceadmission

import (
	"context"
	"sync"
	"time"
)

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
// path. Use this inline form only when the probe is cheap (a local cached
// read); a probe that may take a network round trip belongs in
// WithCachedNodeFence.
func WithNodeFence(reader Reader, probe NodeFenceProbe) Reader {
	if reader == nil || probe == nil {
		return reader
	}
	return fenceReader{reader: reader, probe: probe}
}

// WithCachedNodeFence is WithNodeFence for probes that may take a network
// round trip: a background goroutine refreshes the observation every
// interval and Read serves the cached value, so a slow or wedged agent
// cannot delay the memory-pressure verdict. Until the first refresh
// completes, samples report "not observed" — the same input the observer
// sees for an unreachable agent. A nil reader or probe is returned
// unchanged.
func WithCachedNodeFence(ctx context.Context, reader Reader, probe NodeFenceProbe, interval time.Duration) Reader {
	if reader == nil || probe == nil {
		return reader
	}
	if interval <= 0 {
		interval = time.Second
	}
	cached := &cachedFenceReader{reader: reader}
	go cached.refresh(ctx, probe, interval)
	return cached
}

type cachedFenceReader struct {
	reader Reader

	mu       sync.RWMutex
	cordoned bool
	observed bool
}

func (r *cachedFenceReader) refresh(ctx context.Context, probe NodeFenceProbe, interval time.Duration) {
	refresh := func() {
		cordoned, observed := probe()
		r.mu.Lock()
		r.cordoned = cordoned
		r.observed = observed
		r.mu.Unlock()
	}
	refresh()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			refresh()
		}
	}
}

func (r *cachedFenceReader) Read() (Sample, error) {
	sample, err := r.reader.Read()
	r.mu.RLock()
	cordoned, observed := r.cordoned, r.observed
	r.mu.RUnlock()
	sample.NodeCordoned, sample.NodeCordonedObserved = observed && cordoned, observed
	return sample, err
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
