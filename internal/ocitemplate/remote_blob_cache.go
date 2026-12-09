package ocitemplate

import (
	"container/list"
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/opencontainers/go-digest"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/registry"
	"oras.land/oras-go/v2/registry/remote/auth"
)

const (
	// confirmedRemoteBlobCacheTTL bounds how long a positively verified remote
	// blob in the destination repository may be assumed present during
	// synchronous PreparePublish without issuing a network HEAD/Mount probe.
	//
	// Background PushPrepared revalidates cache-only hits asynchronously once
	// confirmedRemoteBlobRevalidateInterval has elapsed, refreshing TTL on
	// Exists==true (sliding expiration) and self-healing via Mount/upload +
	// cache invalidation if a blob was garbage-collected remotely. Tune higher
	// to reduce cold probes for infrequently used base templates; tune lower if
	// the destination repository runs aggressive short-window GC.
	confirmedRemoteBlobCacheTTL = 6 * time.Hour

	// confirmedRemoteBlobRevalidateInterval suppresses redundant background
	// Exists HEAD probes during first-attempt PushPrepared when a blob was
	// already confirmed remotely within this short window, cutting registry QPS
	// under high-frequency snapshots of the same base template. Retries
	// (attempt > 1) and entries older than this interval always revalidate via
	// Exists. Set to 0 to revalidate every cache-only hit on every PushPrepared.
	confirmedRemoteBlobRevalidateInterval = 10 * time.Minute

	// confirmedRemoteBlobCacheMaxEntries caps memory growth of the in-process
	// confirmed-remote blob LRU cache. At ~150 bytes/entry, 4096 entries covers
	// hundreds of multi-layer base templates within <1 MiB of heap.
	confirmedRemoteBlobCacheMaxEntries = 4096

	// preparePublishProbeConcurrency caps parallel remote Exists/Mount probes
	// per PreparePublish (and concurrent Exists revalidations per PushPrepared)
	// after the first uncached descriptor primes registry auth. 4 keeps
	// registry QPS and connection bursts modest while cutting cold 10–20 layer
	// probe latency from N RTTs to roughly ceil((N-1)/4)+1 RTTs.
	preparePublishProbeConcurrency = 4

	// verifiedLocalBlobCacheMaxEntries bounds the in-process LRU of immutable
	// local blob inodes ((dev, ino, size, digest)) already produced by this
	// process's verified staging or SHA-256 verified from localBlobCacheDir.
	verifiedLocalBlobCacheMaxEntries = 4096
)

type confirmedRemoteBlobKey struct {
	registry        string
	repository      string
	plainHTTP       bool
	credFingerprint [32]byte
	digest          digest.Digest
}

type confirmedRemoteBlobEntry struct {
	key         confirmedRemoteBlobKey
	confirmedAt time.Time
	expiresAt   time.Time
}

type confirmedRemoteBlobCache struct {
	mu         sync.Mutex
	maxEntries int
	ttl        time.Duration
	now        func() time.Time
	order      *list.List
	entries    map[confirmedRemoteBlobKey]*list.Element
}

func newConfirmedRemoteBlobCache(maxEntries int, ttl time.Duration) *confirmedRemoteBlobCache {
	return &confirmedRemoteBlobCache{
		maxEntries: maxEntries,
		ttl:        ttl,
		now:        time.Now,
		order:      list.New(),
		entries:    make(map[confirmedRemoteBlobKey]*list.Element),
	}
}

func (c *confirmedRemoteBlobCache) Has(key confirmedRemoteBlobKey) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.entries[key]
	if !ok {
		return false
	}
	entry := elem.Value.(*confirmedRemoteBlobEntry)
	if !c.now().Before(entry.expiresAt) {
		c.order.Remove(elem)
		delete(c.entries, key)
		return false
	}
	c.order.MoveToFront(elem)
	return true
}

// HasFresh reports whether key is cached, unexpired, and was confirmed remotely
// within maxAge.
func (c *confirmedRemoteBlobCache) HasFresh(key confirmedRemoteBlobKey, maxAge time.Duration) bool {
	if c == nil || maxAge <= 0 {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, ok := c.entries[key]
	if !ok {
		return false
	}
	now := c.now()
	entry := elem.Value.(*confirmedRemoteBlobEntry)
	if !now.Before(entry.expiresAt) {
		c.order.Remove(elem)
		delete(c.entries, key)
		return false
	}
	if !now.Before(entry.confirmedAt.Add(maxAge)) {
		return false
	}
	c.order.MoveToFront(elem)
	return true
}

func (c *confirmedRemoteBlobCache) Put(key confirmedRemoteBlobKey) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.maxEntries <= 0 || c.ttl <= 0 {
		return
	}
	now := c.now()
	expiresAt := now.Add(c.ttl)
	if elem, ok := c.entries[key]; ok {
		entry := elem.Value.(*confirmedRemoteBlobEntry)
		entry.confirmedAt = now
		entry.expiresAt = expiresAt
		c.order.MoveToFront(elem)
		return
	}
	elem := c.order.PushFront(&confirmedRemoteBlobEntry{
		key:         key,
		confirmedAt: now,
		expiresAt:   expiresAt,
	})
	c.entries[key] = elem
	for len(c.entries) > c.maxEntries {
		oldest := c.order.Back()
		if oldest == nil {
			break
		}
		c.order.Remove(oldest)
		delete(c.entries, oldest.Value.(*confirmedRemoteBlobEntry).key)
	}
}

func (c *confirmedRemoteBlobCache) Delete(key confirmedRemoteBlobKey) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.entries[key]; ok {
		c.order.Remove(elem)
		delete(c.entries, key)
	}
}

func (c *confirmedRemoteBlobCache) Reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.order.Init()
	clear(c.entries)
}

var defaultConfirmedRemoteBlobCache = newConfirmedRemoteBlobCache(
	confirmedRemoteBlobCacheMaxEntries,
	confirmedRemoteBlobCacheTTL,
)

func destinationCredFingerprint(ctx context.Context, ref registry.Reference, credentials CredentialFunc) ([32]byte, bool) {
	cred := auth.EmptyCredential
	if credentials != nil {
		resolved, err := credentials(ctx, ref.String())
		if err != nil {
			return [32]byte{}, false
		}
		cred = resolved
	}
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%d:%s\x00%d:%s\x00%d:%s\x00%d:%s",
		len(cred.Username), cred.Username,
		len(cred.Password), cred.Password,
		len(cred.RefreshToken), cred.RefreshToken,
		len(cred.AccessToken), cred.AccessToken,
	)
	var sum [32]byte
	h.Sum(sum[:0])
	return sum, true
}

func makeConfirmedRemoteBlobKey(ref registry.Reference, plainHTTP bool, credFingerprint [32]byte, sum digest.Digest) confirmedRemoteBlobKey {
	return confirmedRemoteBlobKey{
		registry:        ref.Registry,
		repository:      ref.Repository,
		plainHTTP:       plainHTTP,
		credFingerprint: credFingerprint,
		digest:          sum,
	}
}

type verifiedLocalBlobKey struct {
	dev    uint64
	ino    uint64
	size   int64
	digest digest.Digest
}

type verifiedLocalBlobCache struct {
	mu         sync.Mutex
	maxEntries int
	order      *list.List
	entries    map[verifiedLocalBlobKey]*list.Element
}

func newVerifiedLocalBlobCache(maxEntries int) *verifiedLocalBlobCache {
	return &verifiedLocalBlobCache{
		maxEntries: maxEntries,
		order:      list.New(),
		entries:    make(map[verifiedLocalBlobKey]*list.Element),
	}
}

func makeVerifiedLocalBlobKey(info os.FileInfo, desc oci.Descriptor) (verifiedLocalBlobKey, bool) {
	if info == nil || !info.Mode().IsRegular() || info.Size() != desc.Size {
		return verifiedLocalBlobKey{}, false
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return verifiedLocalBlobKey{}, false
	}
	return verifiedLocalBlobKey{
		dev:    uint64(st.Dev),
		ino:    uint64(st.Ino),
		size:   info.Size(),
		digest: desc.Digest,
	}, true
}

func (c *verifiedLocalBlobCache) Has(info os.FileInfo, desc oci.Descriptor) bool {
	if c == nil {
		return false
	}
	key, ok := makeVerifiedLocalBlobKey(info, desc)
	if !ok {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	elem, exists := c.entries[key]
	if !exists {
		return false
	}
	c.order.MoveToFront(elem)
	return true
}

func (c *verifiedLocalBlobCache) Record(info os.FileInfo, desc oci.Descriptor) {
	if c == nil {
		return
	}
	key, ok := makeVerifiedLocalBlobKey(info, desc)
	if !ok {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.maxEntries <= 0 {
		return
	}
	if elem, exists := c.entries[key]; exists {
		c.order.MoveToFront(elem)
		return
	}
	elem := c.order.PushFront(key)
	c.entries[key] = elem
	for len(c.entries) > c.maxEntries {
		oldest := c.order.Back()
		if oldest == nil {
			break
		}
		c.order.Remove(oldest)
		delete(c.entries, oldest.Value.(verifiedLocalBlobKey))
	}
}

func (c *verifiedLocalBlobCache) Reset() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.order.Init()
	clear(c.entries)
}

var defaultVerifiedLocalBlobCache = newVerifiedLocalBlobCache(verifiedLocalBlobCacheMaxEntries)
