package fastletproxy

import (
	"context"
	"errors"
	"net/http"
	"sync"

	dataplane "fast-sandbox/internal/dataplane/contract"
)

type RoutePublisher struct {
	client        *ControlClient
	mu            sync.Mutex
	revision      uint64
	revisionKnown bool
}

func NewRoutePublisher(client *ControlClient) *RoutePublisher {
	return &RoutePublisher{client: client}
}

func (p *RoutePublisher) recordRevision(revision uint64) {
	p.mu.Lock()
	p.revision = revision
	p.revisionKnown = true
	p.mu.Unlock()
}

func (p *RoutePublisher) cachedRevision() (uint64, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.revision, p.revisionKnown
}

func (p *RoutePublisher) invalidateRevision() {
	p.mu.Lock()
	p.revisionKnown = false
	p.mu.Unlock()
}

func (p *RoutePublisher) ApplyRoute(ctx context.Context, publication dataplane.RoutePublication) error {
	revision, err := p.client.applyWithRevision(ctx, routeFromPublication(publication))
	if err != nil {
		p.invalidateRevision()
		return err
	}
	p.recordRevision(revision)
	return nil
}

func (p *RoutePublisher) RemoveRoute(ctx context.Context, publication dataplane.RoutePublication) error {
	revision, err := p.client.markDrainingWithRevision(ctx, publication.SandboxUID, publication.RouteGeneration)
	var controlError *ControlError
	if err != nil {
		if !errors.As(err, &controlError) || controlError.StatusCode != http.StatusNotFound {
			p.invalidateRevision()
			return err
		}
	} else {
		p.recordRevision(revision)
	}
	revision, err = p.client.deleteWithRevision(ctx, publication.SandboxUID, publication.RouteGeneration)
	if err != nil {
		if errors.As(err, &controlError) && controlError.StatusCode == http.StatusNotFound {
			return nil
		}
		p.invalidateRevision()
		return err
	}
	p.recordRevision(revision)
	return nil
}

func (p *RoutePublisher) ReconcileRoutes(ctx context.Context, publications []dataplane.RoutePublication) error {
	snapshot, err := p.client.Snapshot(ctx)
	if err != nil {
		p.invalidateRevision()
		return err
	}
	p.recordRevision(snapshot.Revision)
	desired := make(map[string]dataplane.RoutePublication, len(publications))
	for _, publication := range publications {
		desired[publication.SandboxUID] = publication
	}
	for _, route := range snapshot.Routes {
		if _, exists := desired[route.SandboxUID]; exists {
			continue
		}
		revision, delErr := p.client.deleteWithRevision(ctx, route.SandboxUID, route.RouteGeneration)
		if delErr != nil {
			p.invalidateRevision()
			return delErr
		}
		p.recordRevision(revision)
	}
	for _, publication := range publications {
		if publication.Suspended {
			if err := p.SuspendRoute(ctx, publication); err != nil {
				return err
			}
			continue
		}
		if err := p.ResumeRoute(ctx, publication); err != nil {
			return err
		}
		if err := p.ApplyRoute(ctx, publication); err != nil {
			return err
		}
	}
	return nil
}

func routeFromPublication(publication dataplane.RoutePublication) Route {
	return Route{
		RouteKey: RouteKey{SandboxUID: publication.SandboxUID, RouteGeneration: publication.RouteGeneration},
		RouteSpec: RouteSpec{
			Namespace: publication.Namespace, FastletPodUID: publication.FastletPodUID,
			AssignmentAttempt: publication.AssignmentAttempt, Access: publication.Access,
			State: RouteReady, Components: publication.Components,
		},
	}
}

var _ dataplane.RoutePublisher = (*RoutePublisher)(nil)

func (p *RoutePublisher) SuspendRoute(ctx context.Context, publication dataplane.RoutePublication) error {
	return p.setSuspended(ctx, publication, true)
}
func (p *RoutePublisher) ResumeRoute(ctx context.Context, publication dataplane.RoutePublication) error {
	return p.setSuspended(ctx, publication, false)
}
func (p *RoutePublisher) setSuspended(ctx context.Context, publication dataplane.RoutePublication, suspended bool) error {
	revision, hadCached := p.cachedRevision()
	if !hadCached {
		var err error
		revision, err = p.client.Revision(ctx)
		if err != nil {
			return err
		}
	}
	nextRevision, err := p.client.setSuspendedWithRevision(ctx, publication.SandboxUID, publication.RouteGeneration, revision, suspended)
	if err == nil {
		p.recordRevision(nextRevision)
		return nil
	}
	var controlErr *ControlError
	if hadCached && errors.As(err, &controlErr) && controlErr.StatusCode == http.StatusConflict {
		freshRevision, revErr := p.client.Revision(ctx)
		if revErr != nil {
			p.invalidateRevision()
			return revErr
		}
		nextRevision, err = p.client.setSuspendedWithRevision(ctx, publication.SandboxUID, publication.RouteGeneration, freshRevision, suspended)
		if err == nil {
			p.recordRevision(nextRevision)
			return nil
		}
	}
	p.invalidateRevision()
	return err
}

var _ dataplane.RecoveryRoutePublisher = (*RoutePublisher)(nil)
