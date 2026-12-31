package server

// Service implements the Backend interface: it ties the pull layer
// (agent.Client), the durable state (agent/state), and the shared
// node cache (<StateRoot>/images/<sha256(image)>/) together. The native stage returns cache file paths as devices.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sync/singleflight"

	runtimecontract "fast-sandbox/internal/runtime/contract"
	agentpull "fast-sandbox/internal/runtime/firecracker/agent"
	agentprotocol "fast-sandbox/internal/runtime/firecracker/agent/protocol"
	agentstate "fast-sandbox/internal/runtime/firecracker/agent/state"
)

// imagePuller pulls a published image into the node cache. The pull client
// satisfies it; tests inject a fake.
type imagePuller interface {
	PullImage(ctx context.Context, stateRoot, image string) error
	PullImageAtDigest(ctx context.Context, stateRoot, image, digest string) error
	// PullCheckpoint materializes an instance-private checkpoint set
	// addressed by manifest ref + digest (no image index).
	PullCheckpoint(ctx context.Context, stateRoot, reference, manifestRef, artifactDigest string) error
}

// artifactPublisher publishes a node-local artifact set to the store. The
// pull client satisfies it too; the service only wires it when the injected
// puller also publishes (tests inject a bare fake puller).
type artifactPublisher interface {
	PublishImage(ctx context.Context, kind, key, dir string) (agentpull.PublishResult, error)
}

// publishPreparer validates a staged artifact set and returns its final
// identity without uploading. Optional: agents built from pullers without
// the method reject the prepare RPC and the driver keeps native Publishing
// on the wait-for-Succeeded path.
type publishPreparer interface {
	PreparePublishImage(ctx context.Context, kind, key, dir string) (agentpull.PublishResult, error)
}

// compatibilityPlaceholder is the stage-1 compatibility class.
const compatibilityPlaceholder = "native-stage-1"

// Service is the concrete agent backend.
type Service struct {
	pull      imagePuller
	publisher artifactPublisher
	preparer  publishPreparer
	state     *agentstate.State
	stateRoot string
	now       func() time.Time
	// p2pUp reports the peer-distribution state; nil when P2P is off.
	p2pUp func() bool
	// hostReady reports the node-readiness check outcome (ready flag +
	// summary); nil when the hostready manager is not running.
	hostReady func() (bool, string)
	// ensures single-flights concurrent ensures of one cache entry, so a
	// Pin racing a Lease of the same image runs one pull (see ensureOnce).
	ensures singleflight.Group
}

// NewService assembles the stage-1 backend. When the pull client also
// implements artifactPublisher it is wired as the publish path.
func NewService(pull imagePuller, state *agentstate.State, stateRoot string, options ...ServiceOption) *Service {
	service := &Service{pull: pull, state: state, stateRoot: stateRoot, now: time.Now}
	if publisher, ok := pull.(artifactPublisher); ok {
		service.publisher = publisher
	}
	if preparer, ok := pull.(publishPreparer); ok {
		service.preparer = preparer
	}
	for _, option := range options {
		option(service)
	}
	return service
}

// ServiceOption configures the service (tests).
type ServiceOption func(*Service)

// WithServiceClock overrides the clock.
func WithServiceClock(now func() time.Time) ServiceOption {
	return func(service *Service) { service.now = now }
}

// WithP2PProbe wires the peer-distribution state into Health. Informational
// only: a broken gateway keeps pulls on the direct S3 fallback path.
func WithP2PProbe(p2pUp func() bool) ServiceOption {
	return func(service *Service) { service.p2pUp = p2pUp }
}

// WithHostReadyProbe wires the node-readiness check outcome into Health
// (the flag behind the node labels and the FirecrackerReady condition).
// Like P2P it is informational: the agent serves pulls regardless of the
// host verdict.
func WithHostReadyProbe(hostReady func() (bool, string)) ServiceOption {
	return func(service *Service) { service.hostReady = hostReady }
}

// PinImage pulls the image (if not already cached) and records one pin.
// Replays preserve the recorded pin and ensure its artifact set is cached.
// A request that carries manifestRef + artifactDigest pins a checkpoint artifact set
// addressed directly instead of resolving the image index.
func (s *Service) PinImage(ctx context.Context, request agentprotocol.PinImageRequest) (agentprotocol.PinImageResponse, error) {
	direct := request.ManifestRef != "" || request.ArtifactDigest != ""
	if direct && (request.ManifestRef == "" || request.ArtifactDigest == "") {
		return agentprotocol.PinImageResponse{}, invalidRequest("manifestRef and artifactDigest must be set together")
	}
	ensured := false
	digest, err := s.state.PinImage(request.Identity, request.Image, func() (string, error) {
		ensured = true
		if direct {
			if err := s.ensureCheckpoint(ctx, request.Image, request.ManifestRef, request.ArtifactDigest); err != nil {
				return "", err
			}
			return request.ArtifactDigest, nil
		}
		if err := s.ensureImage(ctx, request.Image, ""); err != nil {
			return "", err
		}
		manifestDigest, ok, err := agentpull.CachedManifestDigest(s.stateRoot, request.Image)
		if err != nil {
			return "", err
		}
		if !ok {
			return "", fmt.Errorf("image %q committed without a local manifest", request.Image)
		}
		return manifestDigest, nil
	})
	if err != nil {
		return agentprotocol.PinImageResponse{}, err
	}
	if direct && request.ArtifactDigest != digest {
		return agentprotocol.PinImageResponse{}, fmt.Errorf("%w: request id %q was committed with a different artifact digest", agentstate.ErrConflict, request.RequestID)
	}
	if !ensured {
		if err := s.restorePinnedImage(ctx, request, digest); err != nil {
			return agentprotocol.PinImageResponse{}, err
		}
	}
	return agentprotocol.PinImageResponse{ManifestDigest: digest, Ready: true}, nil
}

// restorePinnedImage restores volatile cache data for an already journaled pin.
// The pull checks the saved digest before publishing any replacement artifacts.
func (s *Service) restorePinnedImage(ctx context.Context, request agentprotocol.PinImageRequest, digest string) error {
	if request.ManifestRef != "" {
		return s.ensureCheckpoint(ctx, request.Image, request.ManifestRef, digest)
	}
	err := s.ensureImage(ctx, request.Image, digest)
	if errors.Is(err, agentpull.ErrImageDigestMismatch) {
		return fmt.Errorf("%w: replay of %q: %w", agentstate.ErrConflict, request.Image, err)
	}
	return err
}

// UnpinImage drops one pin reference.
func (s *Service) UnpinImage(_ context.Context, request agentprotocol.UnpinImageRequest) error {
	return s.state.UnpinImage(request.Identity, request.Image)
}

// LeaseDevices returns the native cache file paths as the device lease of
// one Sandbox. The image is ensured (pulled if needed) before the lease is
// committed.
func (s *Service) LeaseDevices(ctx context.Context, request agentprotocol.LeaseDevicesRequest) (agentprotocol.LeaseDevicesResponse, error) {
	lease, err := s.state.LeaseDevices(
		request.Identity, request.SandboxID, request.Image,
		request.MemSizeMiB, request.RootfsWritable,
		func(leaseID string) (agentprotocol.Lease, error) {
			// ensureImage verifies a committed pull (cacheComplete checks
			// the manifest and every artifact digest), so the manifest is
			// known to exist here; the response reads its digest once
			// below.
			if err := s.ensureImage(ctx, request.Image, ""); err != nil {
				return agentprotocol.Lease{}, err
			}
			return agentprotocol.Lease{
				LeaseID: leaseID, SandboxID: request.SandboxID, Image: request.Image,
				PodUID: request.PodUID, Namespace: request.Namespace,
				RootfsDev: agentpull.ImageRootfsPath(s.stateRoot, request.Image),
				MemDev:    imageMemoryPath(s.stateRoot, request.Image),
				CreatedAt: s.now(),
			}, nil
		},
	)
	if err != nil {
		return agentprotocol.LeaseDevicesResponse{}, err
	}
	return agentprotocol.LeaseDevicesResponse{
		LeaseID: lease.LeaseID, RootfsDev: lease.RootfsDev, MemDev: lease.MemDev,
		ManifestDigest: s.manifestDigestFor(lease.Image),
	}, nil
}

// ReleaseDevices drops a device lease.
func (s *Service) ReleaseDevices(_ context.Context, request agentprotocol.ReleaseDevicesRequest) error {
	return s.state.ReleaseDevices(request.Identity, request.LeaseID)
}

// ListLeases returns every lease on the node.
func (s *Service) ListLeases(_ context.Context, _ agentprotocol.Identity) ([]agentprotocol.Lease, error) {
	return s.state.Snapshot().Leases, nil
}

// Compatibility returns the stage-1 placeholder compatibility class.
func (s *Service) Compatibility(_ context.Context) (string, error) {
	return compatibilityPlaceholder, nil
}

// Health reports the agent state and the cache footprint.
func (s *Service) Health(_ context.Context) (agentprotocol.HealthResponse, error) {
	snapshot := s.state.Snapshot()
	response := agentprotocol.HealthResponse{
		OK:         true,
		CacheBytes: cacheBytes(s.stateRoot),
		LeaseCount: snapshot.LeaseCount,
		PinCount:   snapshot.PinCount,
		ImageCount: snapshot.ImageCount,
	}
	if s.p2pUp != nil {
		response.P2PUp = s.p2pUp()
	}
	if s.hostReady != nil {
		ready, summary := s.hostReady()
		response.HostReady = &ready
		response.HostState = summary
	}
	return response, nil
}

// PublishImage publishes a node-local snapshot artifact set. A template set
// is written under the requested index key; a checkpoint set writes no index
// and is addressed by the returned manifestRef + artifactDigest. A store
// without a write credential is refused with ErrorForbidden (pulls keep
// working); the staging directory must hold a complete native set including
// the manifest.
func (s *Service) PublishImage(ctx context.Context, request agentprotocol.PublishImageRequest) (agentprotocol.PublishImageResponse, error) {
	if s.publisher == nil {
		return agentprotocol.PublishImageResponse{}, forbidden("artifact publishing is not configured on this agent")
	}
	result, err := s.publisher.PublishImage(ctx, request.Kind, request.Key, request.Dir)
	if err != nil {
		if errors.Is(err, agentpull.ErrNotWritable) {
			return agentprotocol.PublishImageResponse{}, forbidden("%v", err)
		}
		if os.IsNotExist(err) {
			return agentprotocol.PublishImageResponse{}, invalidRequest("staged artifact set is incomplete: %v", err)
		}
		return agentprotocol.PublishImageResponse{}, err
	}
	return agentprotocol.PublishImageResponse{ManifestRef: result.ManifestRef, ArtifactDigest: result.ArtifactDigest}, nil
}

// PreparePublishImage validates a staged artifact set and returns the
// manifest reference and digest the subsequent publish will produce,
// without uploading. It performs no store I/O, so the driver can commit the
// node-local cache and advertise local consumption before the upload runs.
func (s *Service) PreparePublishImage(ctx context.Context, request agentprotocol.PublishImageRequest) (agentprotocol.PublishImageResponse, error) {
	if s.preparer == nil {
		return agentprotocol.PublishImageResponse{}, forbidden("artifact publish preparation is not configured on this agent")
	}
	result, err := s.preparer.PreparePublishImage(ctx, request.Kind, request.Key, request.Dir)
	if err != nil {
		if errors.Is(err, agentpull.ErrNotWritable) {
			return agentprotocol.PublishImageResponse{}, forbidden("%v", err)
		}
		if os.IsNotExist(err) {
			return agentprotocol.PublishImageResponse{}, invalidRequest("staged artifact set is incomplete: %v", err)
		}
		return agentprotocol.PublishImageResponse{}, err
	}
	return agentprotocol.PublishImageResponse{ManifestRef: result.ManifestRef, ArtifactDigest: result.ArtifactDigest}, nil
}

// manifestDigestFor re-reads the committed manifest digest of an image.
func (s *Service) manifestDigestFor(image string) string {
	digest, ok, err := agentpull.CachedManifestDigest(s.stateRoot, image)
	if err != nil || !ok {
		return ""
	}
	return digest
}

// ensureImage pulls the image unless the cache already holds a committed
// pull. stageFile prewarms the process-local verified-digest cache from its
// verified open file descriptor, so the post-pull ImageReady check verifies
// full artifact-set presence without re-hashing unchanged multi-GiB files.
func (s *Service) ensureImage(ctx context.Context, image, digest string) error {
	// One key per cache directory, whatever digest a caller pins: there is
	// only ever one writer per directory. A caller that shared another
	// caller's run re-checks its own condition afterwards; when that run was
	// for another digest (it succeeded, or failed with a digest mismatch)
	// and does not satisfy this caller, it runs its own ensure.
	for {
		shared, err := s.ensureOnce(ctx, "image\x00"+image, func() error { return s.ensureImageOnce(ctx, image, digest) })
		if !shared {
			return err
		}
		if err != nil && !errors.Is(err, agentpull.ErrImageDigestMismatch) {
			return err
		}
		if ready, readyErr := agentpull.ImageReadyAtDigest(s.stateRoot, image, digest); readyErr == nil && ready {
			return nil
		}
	}
}

// ensureOnce runs ensure once for all concurrent callers with the same key
// and reports whether this caller shared another caller's run. Without it, a
// Pin and a Lease of one image (or two Leases) each find the cache incomplete
// and download the same multi-GiB set into the same cache directory at the
// same time: twice the store traffic, and two writers racing on the same
// temporary files and renames.
//
// The shared run uses the context of the caller that started it. When that
// caller is cancelled, a waiter whose own context is still live retries
// instead of inheriting the cancellation.
func (s *Service) ensureOnce(ctx context.Context, key string, ensure func() error) (bool, error) {
	for {
		_, err, shared := s.ensures.Do(key, func() (any, error) { return nil, ensure() })
		if shared && err != nil && ctx.Err() == nil &&
			(errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
			continue
		}
		return shared, err
	}
}

func (s *Service) ensureImageOnce(ctx context.Context, image, digest string) error {
	ready, err := agentpull.ImageReadyAtDigest(s.stateRoot, image, digest)
	if err != nil {
		return err
	}
	if ready {
		return nil
	}
	if digest == "" {
		err = s.pull.PullImage(ctx, s.stateRoot, image)
	} else {
		err = s.pull.PullImageAtDigest(ctx, s.stateRoot, image, digest)
	}
	if err != nil {
		return err
	}
	ready, err = agentpull.ImageReadyAtDigest(s.stateRoot, image, digest)
	if err != nil {
		return err
	}
	if !ready {
		return fmt.Errorf("%w: %q", runtimecontract.ErrImageNotReady, image)
	}
	return nil
}

// ensureCheckpoint pulls a checkpoint artifact set (addressed by manifest
// ref + digest, e.g. the canonical checkpoint reference) unless the cache
// already holds the complete committed non-rootfsOnly set matching
// artifactDigest.
func (s *Service) ensureCheckpoint(ctx context.Context, reference, manifestRef, artifactDigest string) error {
	// The digest is part of the key: callers that disagree on the set
	// behind a reference must not share each other's result.
	_, err := s.ensureOnce(ctx, "checkpoint\x00"+reference+"\x00"+artifactDigest, func() error {
		return s.ensureCheckpointOnce(ctx, reference, manifestRef, artifactDigest)
	})
	return err
}

func (s *Service) ensureCheckpointOnce(ctx context.Context, reference, manifestRef, artifactDigest string) error {
	ready, err := agentpull.CheckpointReady(s.stateRoot, reference, artifactDigest)
	if err != nil {
		return err
	}
	if ready {
		return nil
	}
	if err := s.pull.PullCheckpoint(ctx, s.stateRoot, reference, manifestRef, artifactDigest); err != nil {
		return err
	}
	ready, err = agentpull.CheckpointReady(s.stateRoot, reference, artifactDigest)
	if err != nil {
		return err
	}
	if !ready {
		return fmt.Errorf("%w: checkpoint %q", runtimecontract.ErrImageNotReady, reference)
	}
	return nil
}

// imageMemoryPath returns the cached native memory snapshot path of an
// image, or "" when the artifact set has none.
func imageMemoryPath(stateRoot, image string) string {
	path := filepath.Join(filepath.Dir(agentpull.ImageRootfsPath(stateRoot, image)), "memory.snap")
	if info, err := os.Stat(path); err == nil && !info.IsDir() {
		return path
	}
	return ""
}

var _ Backend = (*Service)(nil)
