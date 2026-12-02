package nats_service

import (
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (f *fakeClock) now() time.Time { f.mu.Lock(); defer f.mu.Unlock(); return f.t }
func (f *fakeClock) add(d time.Duration) {
	f.mu.Lock()
	f.t = f.t.Add(d)
	f.mu.Unlock()
}

func testCache(idle, max time.Duration) (*responseCache, *fakeClock) {
	clk := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	c := newResponseCache(idle, max)
	c.now = clk.now
	return c, clk
}

// TestResponseCacheIdleExpiry: a response nobody fetches expires idleTTL after it was cached, is never served
// afterwards, and its memory is no longer counted once removed.
func TestResponseCacheIdleExpiry(t *testing.T) {
	c, clk := testCache(time.Minute, 10*time.Minute)
	c.set("a", [][]byte{{1}, {2}}, 1000)
	if c.cachedBytes() != 1000 {
		t.Fatalf("bytes %d", c.cachedBytes())
	}
	clk.add(59 * time.Second)
	if _, _, ok := c.chunk("a", 1); !ok {
		t.Fatal("served before the idle TTL: want found")
	}
	clk.add(59 * time.Second) // 59 s after the last fetch: still there
	if _, _, ok := c.chunk("a", 0); !ok {
		t.Fatal("a fetch restarts the idle timer")
	}
	clk.add(time.Minute)
	if _, _, ok := c.chunk("a", 0); ok {
		t.Fatal("served after the idle TTL")
	}
	if c.len() != 0 || c.cachedBytes() != 0 {
		t.Fatalf("expired entry still counted: %d entries, %d bytes", c.len(), c.cachedBytes())
	}
}

// TestResponseCacheMaxLifetime: repeated fetches cannot keep a response beyond its maximum lifetime.
func TestResponseCacheMaxLifetime(t *testing.T) {
	c, clk := testCache(time.Minute, 3*time.Minute)
	c.set("a", [][]byte{{1}}, 10)
	for i := 0; i < 5; i++ { // a fetch every 30 s: 2.5 minutes
		clk.add(30 * time.Second)
		if _, _, ok := c.chunk("a", 0); !ok {
			t.Fatalf("fetch %d within the lifetime refused", i)
		}
	}
	clk.add(30 * time.Second)
	if _, _, ok := c.chunk("a", 0); ok {
		t.Fatal("served after the maximum lifetime")
	}
}

// TestResponseCacheSweepWhenAllExpired: the sweep removes expired entries even when no unexpired entry is left
// (ttlcache's Len counted only unexpired items, so the old sweep never ran in that state).
func TestResponseCacheSweepWhenAllExpired(t *testing.T) {
	c, clk := testCache(time.Minute, 10*time.Minute)
	c.set("a", [][]byte{{1}}, 100)
	c.set("b", [][]byte{{1}}, 200)
	clk.add(2 * time.Minute)
	if n := c.deleteExpired(); n != 2 || c.len() != 0 || c.cachedBytes() != 0 {
		t.Fatalf("removed %d, left %d entries and %d bytes", n, c.len(), c.cachedBytes())
	}
}

// TestResponseCacheHighestChunkDoesNotDelete: fetching the last piece does not remove the response; a client may
// fetch pieces again (for example after a lost reply).
func TestResponseCacheHighestChunkDoesNotDelete(t *testing.T) {
	c, _ := testCache(time.Minute, time.Minute*10)
	c.set("a", [][]byte{{1}, {2}, {3}}, 3)
	for _, i := range []int{2, 0, 2, 1} {
		if d, n, ok := c.chunk("a", i); !ok || n != 3 || len(d) != 1 {
			t.Fatalf("piece %d: %v %d %v", i, d, n, ok)
		}
	}
}

// TestResponseCacheLookupAndSweepRace: concurrent piece lookups and sweeps never observe a half-removed entry (the
// v1.4.47 handler looked the entry up twice; an expiry in between was a nil dereference). Run with -race.
func TestResponseCacheLookupAndSweepRace(t *testing.T) {
	c, clk := testCache(time.Millisecond, time.Second)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if d, n, ok := c.chunk("a", 0); ok && n > 0 && len(d) != 1 {
					t.Error("served a broken piece")
					return
				}
			}
		}()
	}
	for i := 0; i < 2000; i++ {
		c.set("a", [][]byte{{1}}, 1)
		clk.add(time.Millisecond)
		c.deleteExpired()
	}
	close(stop)
	wg.Wait()
}

func gz(t *testing.T, data []byte) []byte {
	t.Helper()
	var b bytes.Buffer
	w := gzip.NewWriter(&b)
	_, _ = w.Write(data)
	_ = w.Close()
	return b.Bytes()
}

// TestGunzipLimited: exact output within the limit (sized from the trailer, so no regrowth), refusal one byte over
// it, and a gzip bomb refused without allocating more than the limit.
func TestGunzipLimited(t *testing.T) {
	data := make([]byte, 3<<20)
	_, _ = rand.Read(data)
	z := gz(t, data)
	pieces := [][]byte{z[:1000], z[1000 : len(z)-2], z[len(z)-2:]} // trailer split across pieces
	if got := trailerSize(pieces); got != len(data) {
		t.Fatalf("trailer size %d", got)
	}
	for _, limit := range []int{0, len(data)} {
		ns := &NatService{}
		held := &heldBytes{ns: ns}
		out, err := gunzipLimited(pieces, limit, held)
		if err != nil || !bytes.Equal(out, data) || cap(out) != len(data) {
			t.Fatalf("limit %d: %d bytes cap %d %v", limit, len(out), cap(out), err)
		}
		if ns.InProgressBytes() != int64(cap(out)) { // the output buffer is counted, at its capacity
			t.Fatalf("limit %d: counted %d, buffer %d", limit, ns.InProgressBytes(), cap(out))
		}
		held.release()
		if ns.InProgressBytes() != 0 {
			t.Fatalf("released, still counted %d", ns.InProgressBytes())
		}
	}
	if _, err := gunzipLimited(pieces, len(data)-1, nil); !errors.Is(err, ErrRequestTooLarge) {
		t.Fatalf("one byte over the limit: %v", err)
	}

	bomb := gz(t, make([]byte, 64<<20)) // 64 MiB of zeros: about 64 KiB gzipped
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, err := gunzipLimited([][]byte{bomb}, 1<<20, nil)
	runtime.ReadMemStats(&after)
	if !errors.Is(err, ErrRequestTooLarge) {
		t.Fatalf("bomb: %v", err)
	}
	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 4<<20 {
		t.Fatalf("bomb refused after allocating %d bytes (limit 1 MiB)", alloc)
	}
	t.Logf("gzip bomb (%d bytes expanding to 64 MiB) refused at 1 MiB; bytes allocated %d", len(bomb), after.TotalAlloc-before.TotalAlloc)

	// a trailer that lies (claims 1 GiB) cannot make the buffer exceed the limit
	liar := append([]byte{}, z...)
	copy(liar[len(liar)-4:], []byte{0, 0, 0, 0x40})
	if _, err := gunzipLimited([][]byte{liar}, 2<<20, nil); !errors.Is(err, ErrRequestTooLarge) {
		t.Fatalf("lying trailer: %v", err)
	}

	// without a limit (every service that does not call SetRequestLimits), a tiny message whose trailer claims about
	// 4 GiB must not allocate that: the buffer is sized by what deflate can produce from its bytes
	tiny := gz(t, []byte("hello"))
	copy(tiny[len(tiny)-4:], []byte{0xff, 0xff, 0xff, 0xff})
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, _ = gunzipLimited([][]byte{tiny}, 0, nil) // the false size then fails gzip's own length check
	runtime.ReadMemStats(&after)
	if alloc := after.TotalAlloc - before.TotalAlloc; alloc > 1<<20 {
		t.Fatalf("a %d-byte message claiming 4 GiB allocated %d bytes", len(tiny), alloc)
	}
}

// TestSetRequestLimitsValidation: negative values are refused.
func TestSetRequestLimitsValidation(t *testing.T) {
	ns := &NatService{}
	if err := ns.SetRequestLimits(-1, 0, 0, 0); err == nil {
		t.Fatal("negative limit accepted")
	}
	if err := ns.SetRequestLimits(10, 20, 2, 0); err != nil || ns.limits.wait != DefaultReassemblyWait || cap(ns.limits.slots) != 2 {
		t.Fatalf("%v %+v", err, ns.limits)
	}
	if err := ns.SetResponseCacheLifetime(0, time.Minute, time.Second); err == nil {
		t.Fatal("zero idle TTL accepted")
	}
}

// TestResponseCacheReleasedAtExpiry: reading the cache's size removes responses that have expired, so their memory is
// released when they expire, not at the next sweep; unexpired ones stay and are served.
func TestResponseCacheReleasedAtExpiry(t *testing.T) {
	c, clk := testCache(time.Minute, 10*time.Minute)
	c.set("a", [][]byte{{1}}, 100)
	clk.add(30 * time.Second)
	c.set("b", [][]byte{{1}}, 200)
	clk.add(31 * time.Second) // a idle 61 s: expired; b idle 31 s
	if got := c.cachedBytes(); got != 200 || c.len() != 1 {
		t.Fatalf("after a expired: %d bytes, %d entries; want 200, 1 (no sweep ran)", got, c.len())
	}
	if _, _, ok := c.chunk("b", 0); !ok {
		t.Fatal("unexpired response not served")
	}
}
