package nats_service

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	common "github.com/transactrx/nats-service/pkg/nats-service-common"
)

// The legacy chunk responder (<base>_.chunked_<uuid>) serves the pieces of a chunked answer from the service's chunk
// cache. These tests need a NATS server you started for them (NATS_URL, as the integration tests); without one they
// skip, and a skip is not a pass.

const chunkTestThreshold = 1024 * 300 // maxRespSizeToChunk, as the integration tests

type chunkFixture struct {
	ns   *NatService
	nc   *nats.Conn
	base string
	big  []byte // the endpoint's answer: incompressible, chunked into 3 pieces
}

func startChunkFixture(t *testing.T) *chunkFixture {
	t.Helper()
	u := os.Getenv("NATS_URL")
	if u == "" {
		t.Skip("NATS_URL not set (start an isolated local NATS server for these tests)")
	}
	f := &chunkFixture{base: "chunkrsp" + uuid.New().String()[:8] + ".api", big: make([]byte, 2*chunkTestThreshold+12345)}
	_, _ = rand.Read(f.big)
	ns, err := NewLowLevelDebug(f.base, "chunkrspq", u, "", "", 1024*2, chunkTestThreshold, false)
	if err != nil {
		t.Skipf("NATS not available: %v", err)
	}
	if err := ns.AddEndpoint("big", func(m *NatsMessage) *NatsServiceError { m.ResponseBody = f.big; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := ns.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ns.Shutdown() })
	f.ns = ns
	if f.nc, err = nats.Connect(u); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.nc.Close)
	return f
}

// chunked asks the endpoint for its answer and returns the chunk responder's subject, the cache id and the piece count.
func (f *chunkFixture) chunked(t *testing.T) (subject, id string, count int) {
	subject, id, count, _ = f.chunkedAnswer(t)
	return subject, id, count
}

// chunkedAnswer is chunked plus whether the pieces carry the gzipped answer (answers over 2 KiB are compressed before
// they are chunked; the client decompresses after reassembly).
func (f *chunkFixture) chunkedAnswer(t *testing.T) (subject, id string, count int, gzipped bool) {
	t.Helper()
	m, err := f.nc.RequestMsg(&nats.Msg{Subject: f.base + ".big", Header: nats.Header{}}, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	count, _ = strconv.Atoi(m.Header.Get(common.CHUNKED_LENGTH))
	subject, id = m.Header.Get(common.CHUNKED_SUBJECT), m.Header.Get(common.CHUNKS_ID)
	if subject == "" || id == "" || count != 3 || len(m.Data) != 0 {
		t.Fatalf("expected a chunked answer of 3 pieces, got subject %q id %q count %d, %d body bytes", subject, id, count, len(m.Data))
	}
	return subject, id, count, m.Header.Get(common.COMPRESSED_HEADER) == common.GZIP_COMPRESSION_TYPE
}

// answer reassembles pieces and undoes the compression, as the client does.
func (f *chunkFixture) answer(t *testing.T, raw []byte, gzipped bool) []byte {
	t.Helper()
	if !gzipped {
		return raw
	}
	b, err := common.GUnzipBytes(raw)
	if err != nil {
		t.Fatalf("gunzip %d reassembled bytes: %v", len(raw), err)
	}
	return b
}

// piece sends one chunk request with the given headers (a nil value leaves the header out).
func (f *chunkFixture) piece(t *testing.T, subject string, id, index *string) (status string, data []byte) {
	t.Helper()
	req := &nats.Msg{Subject: subject, Header: nats.Header{}}
	if id != nil {
		req.Header.Set(common.CHUNKS_ID, *id)
	}
	if index != nil {
		req.Header.Set(common.CHUNK_INDEX, *index)
	}
	m, err := f.nc.RequestMsg(req, 5*time.Second)
	if err != nil {
		t.Fatalf("chunk request (id %v, index %v): %v", deref(id), deref(index), err)
	}
	return m.Header.Get(common.STATUS), m.Data
}

func deref(s *string) string {
	if s == nil {
		return "<missing>"
	}
	return strconv.Quote(*s)
}

func sp(s string) *string { return &s }

// alive proves the service still answers: a complete legacy chunked transfer, byte for byte.
func (f *chunkFixture) alive(t *testing.T) {
	t.Helper()
	subject, id, count, gzipped := f.chunkedAnswer(t)
	var raw []byte
	for i := 0; i < count; i++ {
		st, d := f.piece(t, subject, &id, sp(strconv.Itoa(i)))
		if st != "200" {
			t.Fatalf("piece %d: status %q %s", i, st, d)
		}
		raw = append(raw, d...)
	}
	if got := f.answer(t, raw, gzipped); !bytes.Equal(got, f.big) {
		t.Fatalf("reassembled answer is %d bytes, not the %d bytes answered", len(got), len(f.big))
	}
}

func TestChunkResponderServesValidPieces(t *testing.T) {
	f := startChunkFixture(t)
	f.alive(t)
	// the pieces in order, then again in reverse order: the cache entry stays readable until it expires, and each
	// piece is the same bytes every time
	subject, id, count, gzipped := f.chunkedAnswer(t)
	pieces := make([][]byte, count)
	for i := range pieces {
		st, d := f.piece(t, subject, &id, sp(strconv.Itoa(i)))
		if st != "200" || (i < count-1 && len(d) != chunkTestThreshold) {
			t.Fatalf("piece %d: status %q, %d bytes", i, st, len(d))
		}
		pieces[i] = d
	}
	if got := f.answer(t, bytes.Join(pieces, nil), gzipped); !bytes.Equal(got, f.big) {
		t.Fatal("in-order pieces do not reassemble to the answer")
	}
	for i := count - 1; i >= 0; i-- {
		if st, d := f.piece(t, subject, &id, sp(strconv.Itoa(i))); st != "200" || !bytes.Equal(d, pieces[i]) {
			t.Fatalf("piece %d again: status %q, %d bytes", i, st, len(d))
		}
	}
}

func TestChunkResponderRefusesBadRequests(t *testing.T) {
	f := startChunkFixture(t)
	subject, id, count := f.chunked(t)
	cases := []struct {
		name      string
		id, index *string
		want      string // in the 400 answer's body
	}{
		{"index = piece count", &id, sp(strconv.Itoa(count)), "out of range"},
		{"index beyond the count", &id, sp(strconv.Itoa(count + 1)), "out of range"},
		{"index -1", &id, sp("-1"), "out of range"},
		{"index at the int maximum", &id, sp("2147483647"), "out of range"},
		{"index below the int minimum", &id, sp("-9223372036854775808"), "out of range"},
		{"index not a number", &id, sp("x"), "missing header: " + common.CHUNK_INDEX},
		{"index over int64", &id, sp("99999999999999999999"), "missing header: " + common.CHUNK_INDEX},
		{"index missing", &id, nil, "missing header: " + common.CHUNK_INDEX},
		{"index empty", &id, sp(""), "missing header: " + common.CHUNK_INDEX},
		{"id unknown", sp(uuid.New().String()), sp("0"), "is not in memory"},
		{"id unknown, index -1", sp(uuid.New().String()), sp("-1"), "is not in memory"},
		{"id missing", nil, sp("0"), "missing header: " + common.CHUNKS_ID},
		{"no headers", nil, nil, "missing header"},
	}
	for _, c := range cases {
		st, d := f.piece(t, subject, c.id, c.index)
		if st != "400" || !strings.Contains(string(d), c.want) {
			t.Errorf("%s: status %q body %s (want 400 with %q)", c.name, st, d, c.want)
		}
	}
	f.alive(t) // the service survived every one of them
}

// An expired cache entry is refused like an unknown one. The entry is stored with a short lifetime here; the library
// stores answers for 3 minutes.
func TestChunkResponderRefusesExpiredEntries(t *testing.T) {
	f := startChunkFixture(t)
	subject := f.ns.chunkedSubscription.Subject
	id := uuid.New().String()
	f.ns.chunkCache.Set(id, [][]byte{[]byte("a"), []byte("b")}, 50*time.Millisecond)
	if st, d := f.piece(t, subject, &id, sp("1")); st != "200" || string(d) != "b" {
		t.Fatalf("before expiry: status %q body %q", st, d)
	}
	time.Sleep(200 * time.Millisecond)
	for _, idx := range []string{"0", "1", "2", "-1"} {
		if st, d := f.piece(t, subject, &id, sp(idx)); st != "400" || !strings.Contains(string(d), "is not in memory") {
			t.Errorf("after expiry, index %s: status %q body %s", idx, st, d)
		}
	}
	f.alive(t)
}

// The piece is served from the entry the request was validated against: an entry that expires or is removed after
// validation cannot be looked up a second time (and found missing) before the piece is read.
func TestChunkResponderUsesTheValidatedEntry(t *testing.T) {
	f := startChunkFixture(t)
	id := uuid.New().String()
	f.ns.chunkCache.Set(id, [][]byte{[]byte("only")}, time.Minute)
	req := &nats.Msg{Subject: "unused", Header: nats.Header{}}
	req.Header.Set(common.CHUNKS_ID, id)
	req.Header.Set(common.CHUNK_INDEX, "0")
	chunks, gotID, idx, _, err := f.ns.validateAndGetChunkRequestInfo(req)
	if err != nil || gotID != id || idx != 0 || len(chunks) != 1 {
		t.Fatalf("validation: %v %q %d %d", err, gotID, idx, len(chunks))
	}
	f.ns.chunkCache.Delete(id) // as if it expired right after validation
	if string(chunks[idx]) != "only" {
		t.Fatalf("validated piece: %q", chunks[idx])
	}
}

// Valid transfers and bad requests at the same time, for the race detector: nothing panics, every valid transfer is
// exact, every bad request gets a 400.
func TestChunkResponderUnderConcurrentAbuse(t *testing.T) {
	f := startChunkFixture(t)
	subject, id, count, gzipped := f.chunkedAnswer(t)
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for r := 0; r < 25; r++ {
				for _, idx := range []string{strconv.Itoa(count), "-1", strconv.Itoa(count + w)} {
					req := &nats.Msg{Subject: subject, Header: nats.Header{}}
					req.Header.Set(common.CHUNKS_ID, id)
					req.Header.Set(common.CHUNK_INDEX, idx)
					m, err := f.nc.RequestMsg(req, 5*time.Second)
					if err != nil || m.Header.Get(common.STATUS) != "400" {
						errs <- fmt.Errorf("worker %d index %s: %v %v", w, idx, err, m)
						return
					}
				}
				var got []byte
				for i := 0; i < count; i++ {
					req := &nats.Msg{Subject: subject, Header: nats.Header{}}
					req.Header.Set(common.CHUNKS_ID, id)
					req.Header.Set(common.CHUNK_INDEX, strconv.Itoa(i))
					m, err := f.nc.RequestMsg(req, 5*time.Second)
					if err != nil || m.Header.Get(common.STATUS) != "200" {
						errs <- fmt.Errorf("worker %d piece %d: %v", w, i, err)
						return
					}
					got = append(got, m.Data...)
				}
				if dec, err := common.GUnzipBytes(got); !gzipped || err != nil || !bytes.Equal(dec, f.big) {
					errs <- fmt.Errorf("worker %d round %d: reassembled answer differs", w, r)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	f.alive(t)
}
