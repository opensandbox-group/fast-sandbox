package fastletproxy

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"reflect"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	dataplane "fast-sandbox/internal/dataplane/contract"
)

type RouteState string

const (
	RouteReady     RouteState = "Ready"
	RouteDraining  RouteState = "Draining"
	RouteSuspended RouteState = "Suspended"
)

var (
	ErrRouteNotFound = errors.New("sandbox route not found")
	ErrRouteStale    = errors.New("stale sandbox route generation")
	ErrRouteConflict = errors.New("conflicting sandbox route")
	ErrRouteDraining = errors.New("sandbox route is draining")
)

type RouteKey struct {
	SandboxUID      string `json:"sandboxUid"`
	RouteGeneration int64  `json:"routeGeneration"`
}

// RouteSpec is the mutable route value associated with a generation-fenced
// Sandbox key. Target ports are deliberately absent: one AccessDescriptor
// admits arbitrary validated ports and the signed credential narrows each
// external request.
type RouteSpec struct {
	Namespace         string                              `json:"namespace"`
	FastletPodUID     string                              `json:"fastletPodUid"`
	AssignmentAttempt int64                               `json:"assignmentAttempt"`
	Access            dataplane.AccessDescriptor          `json:"access"`
	State             RouteState                          `json:"state"`
	Components        map[string]dataplane.ComponentRoute `json:"components,omitempty"`
}

type Route struct {
	RouteKey  `json:"key"`
	RouteSpec `json:"spec"`
}

func (r Route) validate() error {
	if r.Namespace == "" || r.SandboxUID == "" || r.FastletPodUID == "" ||
		r.AssignmentAttempt <= 0 || r.RouteGeneration <= 0 || r.Access.Kind == "" {
		return fmt.Errorf("%w: incomplete route identity", ErrRouteConflict)
	}
	if err := r.Access.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrRouteConflict, err)
	}
	if r.State == "" {
		r.State = RouteReady
	}
	if r.State != RouteReady && r.State != RouteDraining && r.State != RouteSuspended {
		return fmt.Errorf("%w: invalid route state %q", ErrRouteConflict, r.State)
	}
	return nil
}

type EventType string

const (
	EventApplied  EventType = "Applied"
	EventDeleted  EventType = "Deleted"
	EventDraining EventType = "Draining"
)

type Event struct {
	Revision uint64     `json:"revision"`
	Type     EventType  `json:"type"`
	Key      RouteKey   `json:"key"`
	Spec     *RouteSpec `json:"spec,omitempty"`
}

type Snapshot struct {
	Revision uint64  `json:"revision"`
	Routes   []Route `json:"routes"`
}

type routeAvailability struct {
	generation int64
	suspended  bool
}

const defaultMaxDeletedTombstones = 65536

type routeEntry struct {
	route              Route
	transport          *http.Transport
	directIPValid      bool
	componentUpstreams map[string]string
	lastActivityNano   atomic.Int64
}

// newRouteTransport builds an upstream HTTP transport scoped to one fenced
// Route instance. Fastlet recycles guest network slot IPs across Sandbox
// deletions and pause/resume cycles without a graceful guest TCP FIN, so idle
// keep-alive sockets must never be shared across SandboxUID or RouteGeneration
// boundaries. DirectIP traffic targets local guest network slots directly, so
// proxy environment lookup is disabled.
func newRouteTransport() *http.Transport {
	return &http.Transport{
		Proxy:               nil,
		ForceAttemptHTTP2:   false,
		DisableCompression:  true,
		MaxIdleConns:        16,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     30 * time.Second,
	}
}

// Store keeps generation tombstones after deletion. This prevents a delayed
// ApplyRoute from resurrecting an old runtime even though no active route is
// currently present. Active entries are immutable *routeEntry values in
// sync.Map, so stable data-plane lookups do not take writeMu. The mutex only
// serializes control-plane transitions and their revision/watcher ordering.
type Store struct {
	writeMu              sync.Mutex
	active               sync.Map // Sandbox UID string -> immutable *routeEntry
	availability         map[string]routeAvailability
	highWater            map[string]int64
	deletedOrder         []string
	maxDeletedTombstones int
	revision             uint64
	nextWatcher          uint64
	watchers             map[uint64]chan Event
	activity             *activityHub
}

func NewStore() *Store {
	store := &Store{
		availability:         make(map[string]routeAvailability),
		highWater:            make(map[string]int64),
		maxDeletedTombstones: defaultMaxDeletedTombstones,
		watchers:             make(map[uint64]chan Event),
		activity:             newActivityHub(),
	}
	return store
}

func (s *Store) Apply(route Route) (uint64, error) {
	if route.State == "" {
		route.State = RouteReady
	}
	if err := route.validate(); err != nil {
		return 0, err
	}
	var retired *http.Transport
	defer func() {
		if retired != nil {
			retired.CloseIdleConnections()
		}
	}()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	// An Apply already in flight when suspension began may populate the
	// route, but must not reopen it. Suspension also covers absent routes.
	if availability, ok := s.availability[route.SandboxUID]; ok {
		if route.RouteGeneration < availability.generation {
			return s.revision, ErrRouteStale
		}
		if route.RouteGeneration == availability.generation && availability.suspended {
			route.State = RouteSuspended
		}
	}
	high := s.highWater[route.SandboxUID]
	if route.RouteGeneration < high {
		return s.revision, ErrRouteStale
	}
	existing, hasExisting := s.loadEntry(route.SandboxUID)
	if hasExisting && route.RouteGeneration == existing.route.RouteGeneration {
		if reflect.DeepEqual(existing.route, route) {
			return s.revision, nil
		}
		return s.revision, ErrRouteConflict
	}
	if route.RouteGeneration == high && high != 0 {
		// Equal to a deletion tombstone, but no active route exists.
		return s.revision, ErrRouteStale
	}
	if hasExisting {
		retired = existing.transport
	}
	s.highWater[route.SandboxUID] = route.RouteGeneration
	var transport *http.Transport
	if route.State == RouteReady {
		transport = newRouteTransport()
	}
	s.storeEntryLocked(route, transport)
	s.revision++
	s.publishLocked(Event{Revision: s.revision, Type: EventApplied, Key: route.RouteKey, Spec: routeSpecPtr(route.RouteSpec)})
	return s.revision, nil
}

func (s *Store) MarkDraining(sandboxUID string, generation int64) (uint64, error) {
	var retired *http.Transport
	defer func() {
		if retired != nil {
			retired.CloseIdleConnections()
		}
	}()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	entry, ok := s.loadEntry(sandboxUID)
	if !ok {
		if generation < s.highWater[sandboxUID] {
			return s.revision, ErrRouteStale
		}
		return s.revision, ErrRouteNotFound
	}
	route := entry.route
	if generation < route.RouteGeneration {
		return s.revision, ErrRouteStale
	}
	if generation > route.RouteGeneration {
		return s.revision, ErrRouteConflict
	}
	if route.State == RouteDraining {
		return s.revision, nil
	}
	retired = entry.transport
	route.State = RouteDraining
	s.storeEntryLocked(route, nil)
	s.revision++
	s.publishLocked(Event{Revision: s.revision, Type: EventDraining, Key: route.RouteKey, Spec: routeSpecPtr(route.RouteSpec)})
	return s.revision, nil
}

func (s *Store) Delete(sandboxUID string, generation int64) (uint64, error) {
	if sandboxUID == "" || generation <= 0 {
		return 0, ErrRouteConflict
	}
	var retired *http.Transport
	defer func() {
		if retired != nil {
			retired.CloseIdleConnections()
		}
	}()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	high := s.highWater[sandboxUID]
	if generation < high {
		return s.revision, ErrRouteStale
	}
	entry, exists := s.loadEntry(sandboxUID)
	if generation == high && !exists {
		return s.revision, nil
	}
	if exists {
		retired = entry.transport
	}
	s.highWater[sandboxUID] = generation
	s.active.Delete(sandboxUID)
	s.activity.forget(sandboxUID)
	s.recordDeletedTombstoneLocked(sandboxUID)
	s.revision++
	s.publishLocked(Event{Revision: s.revision, Type: EventDeleted, Key: RouteKey{SandboxUID: sandboxUID, RouteGeneration: generation}})
	return s.revision, nil
}

func (s *Store) recordDeletedTombstoneLocked(sandboxUID string) {
	limit := s.maxDeletedTombstones
	if limit <= 0 {
		limit = defaultMaxDeletedTombstones
	}
	s.deletedOrder = append(s.deletedOrder, sandboxUID)
	for len(s.deletedOrder) > limit {
		evictUID := s.deletedOrder[0]
		s.deletedOrder[0] = ""
		s.deletedOrder = s.deletedOrder[1:]
		if evictUID == sandboxUID {
			continue
		}
		if _, active := s.active.Load(evictUID); active {
			continue
		}
		delete(s.highWater, evictUID)
		delete(s.availability, evictUID)
	}
	if cap(s.deletedOrder) > 2*limit && len(s.deletedOrder) <= limit {
		compacted := make([]string, len(s.deletedOrder), limit+16)
		copy(compacted, s.deletedOrder)
		s.deletedOrder = compacted
	}
}

func (s *Store) Lookup(sandboxUID string) (Route, error) {
	entry, err := s.lookupEntryReadOnly(sandboxUID)
	if err != nil {
		return Route{}, err
	}
	return cloneRoute(entry.route), nil
}

func (s *Store) lookupEntryReadOnly(sandboxUID string) (*routeEntry, error) {
	entry, ok := s.loadEntryPtr(sandboxUID)
	if !ok {
		return nil, ErrRouteNotFound
	}
	if entry.route.State == RouteDraining || entry.route.State == RouteSuspended {
		return nil, ErrRouteDraining
	}
	return entry, nil
}

// CloseIdleConnections closes pooled upstream keep-alive connections across all
// currently active routes.
func (s *Store) CloseIdleConnections() {
	s.active.Range(func(_, value any) bool {
		if entry, ok := value.(*routeEntry); ok && entry != nil && entry.transport != nil {
			entry.transport.CloseIdleConnections()
		}
		return true
	})
}

func (s *Store) Revision() uint64 {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	return s.revision
}

func (s *Store) Snapshot() Snapshot {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	routes := make([]Route, 0)
	s.active.Range(func(_, value any) bool {
		entry, ok := value.(*routeEntry)
		if ok && entry != nil {
			routes = append(routes, cloneRoute(entry.route))
		}
		return true
	})
	sort.Slice(routes, func(i, j int) bool { return routes[i].SandboxUID < routes[j].SandboxUID })
	return Snapshot{Revision: s.revision, Routes: routes}
}

func (s *Store) Subscribe() (<-chan Event, func()) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.nextWatcher++
	id := s.nextWatcher
	ch := make(chan Event, 64)
	s.watchers[id] = ch
	return ch, func() {
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		if current, ok := s.watchers[id]; ok {
			delete(s.watchers, id)
			close(current)
		}
	}
}

func (s *Store) publishLocked(event Event) {
	for id, watcher := range s.watchers {
		select {
		case watcher <- event:
		default:
			delete(s.watchers, id)
			close(watcher)
		}
	}
}

func (s *Store) loadEntryPtr(sandboxUID string) (*routeEntry, bool) {
	value, exists := s.active.Load(sandboxUID)
	if !exists {
		return nil, false
	}
	entry, valid := value.(*routeEntry)
	if !valid || entry == nil {
		return nil, false
	}
	return entry, true
}

func (s *Store) loadEntry(sandboxUID string) (*routeEntry, bool) {
	return s.loadEntryPtr(sandboxUID)
}

func (s *Store) storeEntryLocked(route Route, transport *http.Transport) {
	cloned := cloneRoute(route)
	directIPValid := cloned.Access.Kind == dataplane.AccessKindDirectIP && net.ParseIP(cloned.Access.Address) != nil
	var componentUpstreams map[string]string
	if directIPValid && len(cloned.Components) > 0 {
		componentUpstreams = make(map[string]string, len(cloned.Components))
		for name, component := range cloned.Components {
			componentUpstreams[name] = net.JoinHostPort(cloned.Access.Address, strconv.Itoa(int(component.Port)))
		}
	}
	stored := &routeEntry{
		route:              cloned,
		transport:          transport,
		directIPValid:      directIPValid,
		componentUpstreams: componentUpstreams,
	}
	s.active.Store(route.SandboxUID, stored)
}

func cloneRoute(route Route) Route {
	clone := route
	if route.Components != nil {
		clone.Components = make(map[string]dataplane.ComponentRoute, len(route.Components))
		for name, component := range route.Components {
			clone.Components[name] = component
		}
	}
	return clone
}

func routeSpecPtr(spec RouteSpec) *RouteSpec {
	clone := spec
	if spec.Components != nil {
		clone.Components = make(map[string]dataplane.ComponentRoute, len(spec.Components))
		for name, component := range spec.Components {
			clone.Components[name] = component
		}
	}
	return &clone
}

// SetSuspended uses optimistic control revisions so a delayed suspend/resume
// cannot override a newer transition. Delete tombstones remain irreversible.
func (s *Store) SetSuspended(uid string, generation int64, revision uint64, suspended bool) (uint64, error) {
	var retired *http.Transport
	defer func() {
		if retired != nil {
			retired.CloseIdleConnections()
		}
	}()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if uid == "" || generation <= 0 || revision != s.revision {
		return s.revision, ErrRouteConflict
	}
	entry, exists := s.loadEntry(uid)
	var route Route
	if exists {
		route = entry.route
	}
	high := s.highWater[uid]
	if generation < high || generation < s.availability[uid].generation || (generation == high && high != 0 && !exists) {
		return s.revision, ErrRouteStale
	}
	if exists && route.RouteGeneration == generation && route.State == RouteDraining {
		return s.revision, ErrRouteConflict
	}
	// Retain the availability generation after resume to fence older Apply calls.
	s.availability[uid] = routeAvailability{generation: generation, suspended: suspended}
	s.revision++ // Fence late requests even when the route is not installed yet.
	if exists {
		transport := entry.transport
		// A newer owner must install its own full route before becoming ready.
		if suspended || route.RouteGeneration < generation {
			route.State = RouteSuspended
			retired = transport
			transport = nil
		} else {
			route.State = RouteReady
			if transport == nil {
				transport = newRouteTransport()
			}
		}
		s.storeEntryLocked(route, transport)
		s.publishLocked(Event{Revision: s.revision, Type: EventApplied, Key: route.RouteKey, Spec: routeSpecPtr(route.RouteSpec)})
	}
	return s.revision, nil
}
