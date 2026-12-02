package nats_service

import (
	"sync"
	"time"
)

// Default lifetimes of a chunked response in the cache. A response stays while its pieces are being fetched (each
// fetch restarts the idle timer, as before), but never longer than the maximum lifetime, whatever the fetches.
const (
	DefaultResponseIdleTTL     = 3 * time.Minute
	DefaultResponseMaxLifetime = 10 * time.Minute
	DefaultCacheSweepInterval  = time.Minute
)

// responseCache holds the pieces of chunked responses until they expire. Every read and write is one locked
// operation, so a piece lookup can never see an entry that a sweep removed half-way through. Expired entries are
// never served, and the sweep removes them whether or not unexpired entries remain.
type responseCache struct {
	mu          sync.Mutex
	entries     map[string]*cachedResponse
	bytes       int64 // memory reachable from the cached pieces (capacity of their backing arrays)
	idleTTL     time.Duration
	maxLifetime time.Duration
	now         func() time.Time
}

type cachedResponse struct {
	chunks     [][]byte
	bytes      int64
	created    time.Time
	lastAccess time.Time
}

func newResponseCache(idleTTL, maxLifetime time.Duration) *responseCache {
	return &responseCache{entries: map[string]*cachedResponse{}, idleTTL: idleTTL, maxLifetime: maxLifetime, now: time.Now}
}

func (c *responseCache) expired(e *cachedResponse, now time.Time) bool {
	return now.Sub(e.lastAccess) >= c.idleTTL || now.Sub(e.created) >= c.maxLifetime
}

// set caches the pieces of one response. bytes is the memory they keep reachable.
func (c *responseCache) set(id string, chunks [][]byte, bytes int64) {
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if old, ok := c.entries[id]; ok {
		c.bytes -= old.bytes
	}
	c.entries[id] = &cachedResponse{chunks: chunks, bytes: bytes, created: now, lastAccess: now}
	c.bytes += bytes
}

// chunk returns piece index of response id and the number of pieces. found is false when the response is unknown
// or expired (an expired entry is removed); the index is checked against the piece count by the caller.
func (c *responseCache) chunk(id string, index int) (data []byte, count int, found bool) {
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[id]
	if !ok {
		return nil, 0, false
	}
	if c.expired(e, now) {
		c.removeLocked(id, e)
		return nil, 0, false
	}
	if index < 0 || index >= len(e.chunks) {
		return nil, len(e.chunks), true
	}
	e.lastAccess = now
	return e.chunks[index], len(e.chunks), true
}

// deleteExpired removes every expired entry and reports how many it removed.
func (c *responseCache) deleteExpired() int {
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for id, e := range c.entries {
		if c.expired(e, now) {
			c.removeLocked(id, e)
			n++
		}
	}
	return n
}

func (c *responseCache) removeLocked(id string, e *cachedResponse) {
	delete(c.entries, id)
	c.bytes -= e.bytes
}

func (c *responseCache) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}

// cachedBytes is the memory held by cached responses. Expired responses are removed first: they are never served
// again, so their memory is released, and stops being counted, at the moment they expire, not at the next sweep.
func (c *responseCache) cachedBytes() int64 {
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, e := range c.entries {
		if c.expired(e, now) {
			c.removeLocked(id, e)
		}
	}
	return c.bytes
}
