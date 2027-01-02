package fastletproxy

import (
	"sync"
	"sync/atomic"
	"time"
)

const defaultActivityCoalesceWindow = 500 * time.Millisecond

// ActivityEvent notifies subscribers that an authenticated inbound request
// arrived at Fastlet Proxy for SandboxUID.
type ActivityEvent struct {
	SandboxUID        string `json:"sandboxUid"`
	TimestampUnixNano int64  `json:"timestampUnixNano"`
}

// activityHub fans out per-sandbox inbound request signals to optional
// local-UDS subscribers (such as experimental soft memory reclamation).
// When no subscriber is attached, Record is a single atomic check.
type activityHub struct {
	watcherCount atomic.Int32
	coalesce     time.Duration
	now          func() time.Time

	mu       sync.Mutex
	nextID   uint64
	watchers map[uint64]chan ActivityEvent
	lastSent map[string]time.Time
}

func newActivityHub() *activityHub {
	return &activityHub{
		coalesce: defaultActivityCoalesceWindow,
		now:      time.Now,
		watchers: make(map[uint64]chan ActivityEvent),
		lastSent: make(map[string]time.Time),
	}
}

func (h *activityHub) recordEntry(entry *routeEntry) {
	if h == nil || entry == nil || entry.route.SandboxUID == "" || h.watcherCount.Load() == 0 {
		return
	}
	now := h.now()
	nowNano := now.UnixNano()
	last := entry.lastActivityNano.Load()
	if last != 0 && h.coalesce > 0 && nowNano-last < h.coalesce.Nanoseconds() {
		return
	}
	if !entry.lastActivityNano.CompareAndSwap(last, nowNano) {
		return
	}
	h.emit(ActivityEvent{
		SandboxUID:        entry.route.SandboxUID,
		TimestampUnixNano: nowNano,
	})
}

func (h *activityHub) emit(event ActivityEvent) {
	h.mu.Lock()
	for _, ch := range h.watchers {
		select {
		case ch <- event:
		default:
			// Never block the data plane on a slow subscriber.
		}
	}
	h.mu.Unlock()
}

func (h *activityHub) record(sandboxUID string) {
	if h == nil || sandboxUID == "" || h.watcherCount.Load() == 0 {
		return
	}
	now := h.now()
	h.mu.Lock()
	if len(h.watchers) == 0 {
		h.mu.Unlock()
		return
	}
	if last, ok := h.lastSent[sandboxUID]; ok && h.coalesce > 0 && now.Sub(last) < h.coalesce {
		h.mu.Unlock()
		return
	}
	h.lastSent[sandboxUID] = now
	event := ActivityEvent{
		SandboxUID:        sandboxUID,
		TimestampUnixNano: now.UnixNano(),
	}
	for _, ch := range h.watchers {
		select {
		case ch <- event:
		default:
			// Never block the data plane on a slow subscriber.
		}
	}
	h.mu.Unlock()
}

func (h *activityHub) subscribe() (<-chan ActivityEvent, func()) {
	h.mu.Lock()
	h.nextID++
	id := h.nextID
	ch := make(chan ActivityEvent, 256)
	h.watchers[id] = ch
	h.watcherCount.Add(1)
	h.mu.Unlock()

	return ch, func() {
		h.mu.Lock()
		if current, ok := h.watchers[id]; ok {
			delete(h.watchers, id)
			h.watcherCount.Add(-1)
			close(current)
		}
		h.mu.Unlock()
	}
}

func (h *activityHub) forget(sandboxUID string) {
	if h == nil || sandboxUID == "" {
		return
	}
	h.mu.Lock()
	delete(h.lastSent, sandboxUID)
	h.mu.Unlock()
}

// RecordActivity records an authenticated inbound request for sandboxUID.
func (s *Store) RecordActivity(sandboxUID string) {
	if s == nil {
		return
	}
	if entry, ok := s.loadEntryPtr(sandboxUID); ok {
		s.activity.recordEntry(entry)
		return
	}
	s.activity.record(sandboxUID)
}

func (s *Store) recordActivityEntry(entry *routeEntry) {
	if s == nil || entry == nil {
		return
	}
	s.activity.recordEntry(entry)
}

// SubscribeActivity registers a watcher for coalesced inbound request activity.
func (s *Store) SubscribeActivity() (<-chan ActivityEvent, func()) {
	if s == nil || s.activity == nil {
		ch := make(chan ActivityEvent)
		close(ch)
		return ch, func() {}
	}
	return s.activity.subscribe()
}
