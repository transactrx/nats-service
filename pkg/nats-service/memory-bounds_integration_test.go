package nats_service_test

import (
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	nats_service "github.com/transactrx/nats-service/pkg/nats-service"
	nats_service_client "github.com/transactrx/nats-service/pkg/nats-service-client"
	nats_service_common "github.com/transactrx/nats-service/pkg/nats-service-common"
)

func boundsNATS(t *testing.T) string {
	u := os.Getenv("NATS_URL")
	if u == "" {
		u = "nats://localhost:4222"
	}
	return u
}

// boundedService starts a service with one echo endpoint (counting executions) and one endpoint answering size
// random bytes, with the given limits applied before Start.
func boundedService(t *testing.T, base string, answer []byte, setup func(*nats_service.NatService)) (*nats_service.NatService, *atomic.Int64) {
	t.Helper()
	ns, err := nats_service.NewLowLevelDebug(base, "q-"+base, boundsNATS(t), "", "", 1024*2, 1024*300, false)
	if err != nil {
		t.Skipf("NATS not available: %v", err)
	}
	var runs atomic.Int64
	_ = ns.AddEndpoint("echo", func(m *nats_service.NatsMessage) *nats_service.NatsServiceError {
		runs.Add(1)
		m.ResponseBody = []byte(fmt.Sprintf("%d", len(m.Body)))
		return nil
	})
	_ = ns.AddEndpoint("download", func(m *nats_service.NatsMessage) *nats_service.NatsServiceError {
		runs.Add(1)
		m.ResponseBody = answer
		return nil
	})
	if setup != nil {
		setup(ns)
	}
	if err := ns.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ns.Shutdown() })
	return ns, &runs
}

func gzipBytes(data []byte) []byte {
	var b bytes.Buffer
	w := gzip.NewWriter(&b)
	_, _ = w.Write(data)
	_ = w.Close()
	return b.Bytes()
}

// rawUpload sends body with the library's request-chunk protocol (pieces served from an inbox, delay before each
// piece) and reports the reply status and how many pieces the service pulled.
func rawUpload(t *testing.T, nc *nats.Conn, subject string, body []byte, gzipped bool, piece int, delay time.Duration) (string, int) {
	t.Helper()
	pieces := nats_service_common.ChunkByteArray(body, piece)
	inbox := nats.NewInbox()
	var served atomic.Int64
	sub, err := nc.Subscribe(inbox, func(m *nats.Msg) {
		i, _ := strconv.Atoi(m.Header.Get(nats_service_common.CHUNK_INDEX))
		time.Sleep(delay)
		served.Add(1)
		r := &nats.Msg{Data: pieces[i], Header: nats.Header{}}
		r.Header.Set(nats_service_common.STATUS, "200")
		_ = m.RespondMsg(r)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	msg := &nats.Msg{Subject: subject, Header: nats.Header{}}
	if gzipped {
		msg.Header.Set(nats_service_common.COMPRESSED_HEADER, nats_service_common.GZIP_COMPRESSION_TYPE)
	}
	msg.Header.Set(nats_service_common.CHUNKED_SUBJECT, inbox)
	msg.Header.Set(nats_service_common.CHUNKED_LENGTH, strconv.Itoa(len(pieces)))
	msg.Header.Set(nats_service_common.CHUNKS_ID, "up-"+strconv.FormatInt(time.Now().UnixNano(), 36))
	res, err := nc.RequestMsg(msg, time.Minute)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	return res.Header.Get(nats_service_common.STATUS), int(served.Load())
}

// TestOversizedUploadsAreRefusedEarly: with request limits set, an upload over the wire limit is refused (413)
// after at most one piece beyond the limit, a gzip body that expands beyond the decompressed limit is refused
// (413), neither reaches the endpoint, and a body within the limits is delivered exactly by the ordinary client.
func TestOversizedUploadsAreRefusedEarly(t *testing.T) {
	nurl := boundsNATS(t)
	_, runs := boundedService(t, "bounds.up", nil, func(ns *nats_service.NatService) {
		if err := ns.SetRequestLimits(1<<20+64<<10, 1<<20, 0, 0); err != nil { // wire: gzip overhead allowed
			t.Fatal(err)
		}
	})
	nc, err := nats.Connect(nurl)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()

	big := make([]byte, 4<<20)
	_, _ = rand.Read(big)
	status, served := rawUpload(t, nc, "bounds.up.echo", big, false, 64<<10, 0)
	if status != "413" || served > 18 {
		t.Fatalf("4 MiB upload over a 1 MiB limit: status %s after %d of 64 pieces", status, served)
	}
	t.Logf("4 MiB upload, 1 MiB limit: 413 after %d of 64 pieces", served)

	bomb := gzipBytes(make([]byte, 64<<20)) // 64 MiB of zeros, about 64 KiB gzipped: one plain message
	m := &nats.Msg{Subject: "bounds.up.echo", Data: bomb, Header: nats.Header{}}
	m.Header.Set(nats_service_common.COMPRESSED_HEADER, nats_service_common.GZIP_COMPRESSION_TYPE)
	res, err := nc.RequestMsg(m, 10*time.Second)
	if err != nil || res.Header.Get(nats_service_common.STATUS) != "413" {
		t.Fatalf("gzip bomb: %v %v", err, res)
	}
	var nse nats_service.NatsServiceError
	if err := json.Unmarshal(res.Data, &nse); err != nil || nse.Status != 413 {
		t.Fatalf("gzip bomb error body: %s", res.Data)
	}
	status, _ = rawUpload(t, nc, "bounds.up.echo", gzipBytes(make([]byte, 64<<20)), true, 16<<10, 0) // chunked bomb
	if status != "413" {
		t.Fatalf("chunked gzip bomb: status %s", status)
	}
	if runs.Load() != 0 {
		t.Fatalf("refused uploads ran the endpoint %d times", runs.Load())
	}

	c, err := nats_service_client.NewLowLevelClientWithChunkingAndCompressionDebug(nurl, 1024*2, 64<<10, "", "", false)
	if err != nil {
		t.Fatal(err)
	}
	ok := big[:1<<20]
	r, ne, err := c.DoRequest("", "bounds.up.echo", nil, ok, 10*time.Second)
	if err != nil || ne != nil || string(r.Data) != strconv.Itoa(len(ok)) {
		t.Fatalf("1 MiB upload within the limits: %v %+v", err, ne)
	}
	if runs.Load() != 1 {
		t.Fatalf("endpoint runs %d, want 1", runs.Load())
	}
}

// TestReassemblyIsBounded: with one reassembly slot, a second upload waits for the first and is refused (503)
// when the wait ends first; it never runs. Uploads that get a slot in time all complete.
func TestReassemblyIsBounded(t *testing.T) {
	nurl := boundsNATS(t)
	_, runs := boundedService(t, "bounds.slots", nil, func(ns *nats_service.NatService) {
		if err := ns.SetRequestLimits(0, 0, 1, 300*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	})
	nc, err := nats.Connect(nurl)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	body := make([]byte, 256<<10)
	_, _ = rand.Read(body)
	var wg sync.WaitGroup
	statuses := make([]string, 2)
	for i := range statuses {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			time.Sleep(time.Duration(i) * 100 * time.Millisecond)
			statuses[i], _ = rawUpload(t, nc, "bounds.slots.echo", body, false, 64<<10, 250*time.Millisecond) // about 1 s
		}(i)
	}
	wg.Wait()
	if statuses[0] != "200" || statuses[1] != "503" || runs.Load() != 1 {
		t.Fatalf("statuses %v, runs %d; want [200 503], 1", statuses, runs.Load())
	}
	// sequential uploads each get the slot
	for i := 0; i < 3; i++ {
		if s, _ := rawUpload(t, nc, "bounds.slots.echo", body, false, 64<<10, 0); s != "200" {
			t.Fatalf("sequential upload %d: %s", i, s)
		}
	}
}

// TestResponseCacheLifetimes: an abandoned response is removed after its idle TTL and its memory is no longer
// counted; repeated fetches keep a response only until its maximum lifetime; fetching the last piece does not remove
// it; expired responses are never served; ordinary clients still download exactly.
func TestResponseCacheLifetimes(t *testing.T) {
	nurl := boundsNATS(t)
	answer := make([]byte, 700<<10) // incompressible: 3 pieces
	_, _ = rand.Read(answer)
	ns, _ := boundedService(t, "bounds.cache", answer, func(ns *nats_service.NatService) {
		if err := ns.SetResponseCacheLifetime(500*time.Millisecond, 1500*time.Millisecond, 100*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	})
	if b := ns.ResponseRetentionBound(); b != 1600*time.Millisecond {
		t.Fatalf("retention bound %v", b)
	}
	nc, err := nats.Connect(nurl)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	ask := func() (string, string, int) {
		res, err := nc.RequestMsg(&nats.Msg{Subject: "bounds.cache.download", Header: nats.Header{}}, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		n, _ := strconv.Atoi(res.Header.Get(nats_service_common.CHUNKED_LENGTH))
		return res.Header.Get(nats_service_common.CHUNKED_SUBJECT), res.Header.Get(nats_service_common.CHUNKS_ID), n
	}
	piece := func(subject, id string, i int) string {
		m := &nats.Msg{Subject: subject, Header: nats.Header{}}
		m.Header.Set(nats_service_common.CHUNKS_ID, id)
		m.Header.Set(nats_service_common.CHUNK_INDEX, strconv.Itoa(i))
		res, err := nc.RequestMsg(m, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		return res.Header.Get(nats_service_common.STATUS)
	}

	// abandoned
	subject, id, n := ask()
	if ns.CachedResponseBytes() < int64(len(answer)) {
		t.Fatalf("cached bytes %d after a %d-byte answer", ns.CachedResponseBytes(), len(answer))
	}
	time.Sleep(700 * time.Millisecond) // idle TTL 500 ms + one sweep
	if got := ns.CachedResponseBytes(); got != 0 {
		t.Fatalf("abandoned response still counted: %d bytes", got)
	}
	if s := piece(subject, id, 0); s != "400" {
		t.Fatalf("expired response served: %s", s)
	}

	// repeated fetches, including the last piece, until the maximum lifetime
	subject, id, n = ask()
	start := time.Now()
	served := 0
	for time.Since(start) < 1300*time.Millisecond {
		if s := piece(subject, id, (served)%n); s != "200" {
			t.Fatalf("fetch %d at %v within the lifetime: %s", served, time.Since(start), s)
		}
		served++
		time.Sleep(200 * time.Millisecond)
	}
	time.Sleep(time.Until(start.Add(1700 * time.Millisecond)))
	if s := piece(subject, id, 0); s != "400" {
		t.Fatalf("served after the maximum lifetime despite fetches: %s", s)
	}
	if got := ns.CachedResponseBytes(); got != 0 {
		t.Fatalf("expired response still counted: %d bytes", got)
	}
	t.Logf("fetched %d times (last piece included); removed at the 1.5 s maximum lifetime", served)

	// ordinary client: exact
	c, err := nats_service_client.NewLowLevelClientWithChunkingAndCompressionDebug(nurl, 1024*2, 1024*8, "", "", false)
	if err != nil {
		t.Fatal(err)
	}
	r, ne, err := c.DoRequest("", "bounds.cache.download", nil, nil, 5*time.Second)
	if err != nil || ne != nil || !bytes.Equal(r.Data, answer) {
		t.Fatalf("client download: %v %+v", err, ne)
	}
}

// TestInProgressBytes: the library counts a request's body while the endpoint runs, and an answer with its gzip copy
// from the endpoint's return until it is cached, however long compression takes; afterwards only the cache counts
// the answer, and nothing stays counted in InProgressBytes.
func TestInProgressBytes(t *testing.T) {
	nurl := boundsNATS(t)
	answer := make([]byte, 16<<20) // incompressible: gzipping it takes a measurable time
	_, _ = rand.Read(answer)
	inHold := make(chan int64, 1)
	release := make(chan struct{})
	var atHook []int64 // InProgressBytes when the library reported each answer counted
	var hookMu sync.Mutex
	ns, _ := boundedService(t, "bounds.held", answer, func(ns *nats_service.NatService) {
		if err := ns.SetResponseCountedHook(func(*nats_service.NatsMessage) {
			hookMu.Lock()
			atHook = append(atHook, ns.InProgressBytes())
			hookMu.Unlock()
		}); err != nil {
			t.Fatal(err)
		}
		_ = ns.AddEndpoint("hold", func(m *nats_service.NatsMessage) *nats_service.NatsServiceError {
			inHold <- ns.InProgressBytes()
			<-release
			m.ResponseBody = []byte("ok")
			return nil
		})
	})
	nc, err := nats.Connect(nurl)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	waitZero := func(what string) {
		t.Helper()
		for i := 0; ns.InProgressBytes() != 0; i++ {
			if i > 200 {
				t.Fatalf("%s: %d bytes still counted", what, ns.InProgressBytes())
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	body := make([]byte, 4<<20)
	_, _ = rand.Read(body)
	done := make(chan string, 1)
	go func() { s, _ := rawUpload(t, nc, "bounds.held.hold", gzipBytes(body), true, 256<<10, 0); done <- s }()
	if n := <-inHold; n < int64(len(body)) {
		t.Fatalf("while the endpoint runs: %d bytes counted, body %d", n, len(body))
	} else {
		t.Logf("4 MiB upload while its endpoint runs: %d bytes counted", n)
	}
	close(release)
	if s := <-done; s != "200" {
		t.Fatalf("upload: %s", s)
	}
	waitZero("after the upload")

	var peak atomic.Int64
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			if n := ns.InProgressBytes(); n > peak.Load() {
				peak.Store(n)
			}
			time.Sleep(100 * time.Microsecond)
		}
	}()
	c, err := nats_service_client.NewLowLevelClientWithChunkingAndCompressionDebug(nurl, 1024*2, 300<<10, "", "", false)
	if err != nil {
		t.Fatal(err)
	}
	r, ne, err := c.DoRequest("", "bounds.held.download", nil, nil, 30*time.Second)
	close(stop)
	if err != nil || ne != nil || !bytes.Equal(r.Data, answer) {
		t.Fatalf("download: %v %+v", err, ne)
	}
	waitZero("after the download")
	hookMu.Lock()
	// the hook ran once per successful answer (the upload's, then the download's), each time with the answer counted:
	// for the download, the 16 MiB answer and its gzip copy at the largest size (3 x 16 MiB + 64 KiB)
	if len(atHook) != 2 || atHook[1] < int64(3*len(answer)+64<<10) {
		t.Fatalf("hook calls %v; want 2, the second with at least %d counted", atHook, 3*len(answer)+64<<10)
	}
	hookMu.Unlock()
	// while it was gzipped: the answer plus the gzip copy at its largest possible size
	if want := int64(3 * len(answer)); peak.Load() < want {
		t.Fatalf("answer counted at most %d bytes while it was gzipped, want at least %d", peak.Load(), want)
	}
	if ns.CachedResponseBytes() < int64(len(answer)) {
		t.Fatalf("cache counts %d after the download", ns.CachedResponseBytes())
	}
	t.Logf("16 MiB answer: %d bytes counted while gzipped, then %d cached and 0 in progress", peak.Load(), ns.CachedResponseBytes())
}

// TestPrecompressedAnswer: an endpoint that gzipped its answer itself (PRECOMPRESSED_HEADER) has it sent as gzipped,
// chunked as usual and not compressed again: the ordinary client gets the original bytes, the marker never reaches the
// wire, and the library counts only the answer's own buffer (no gzip copy to reserve).
func TestPrecompressedAnswer(t *testing.T) {
	nurl := boundsNATS(t)
	original := make([]byte, 5<<20) // incompressible: 18 pieces of 300 KiB
	_, _ = rand.Read(original)
	gz := gzipBytes(original)
	var counted atomic.Int64
	ns, _ := boundedService(t, "bounds.pre", nil, func(ns *nats_service.NatService) {
		_ = ns.AddEndpoint("pre", func(m *nats_service.NatsMessage) *nats_service.NatsServiceError {
			m.ResponseHeader = nats.Header{}
			m.ResponseHeader.Set(nats_service_common.PRECOMPRESSED_HEADER, nats_service_common.GZIP_COMPRESSION_TYPE)
			m.ResponseBody = gz
			return nil
		})
		var nsp *nats_service.NatService = ns
		_ = ns.SetResponseCountedHook(func(*nats_service.NatsMessage) { counted.Store(nsp.InProgressBytes()) })
	})
	c, err := nats_service_client.NewLowLevelClientWithChunkingAndCompressionDebug(nurl, 1024*2, 300<<10, "", "", false)
	if err != nil {
		t.Fatal(err)
	}
	r, ne, err := c.DoRequest("", "bounds.pre.pre", nil, nil, 30*time.Second)
	if err != nil || ne != nil || !bytes.Equal(r.Data, original) {
		t.Fatalf("precompressed answer: %v %+v", err, ne)
	}
	if v := r.Header.Get(nats_service_common.PRECOMPRESSED_HEADER); v != "" {
		t.Fatalf("the marker reached the wire: %q", v)
	}
	if got := counted.Load(); got != int64(cap(gz)) {
		t.Fatalf("counted %d when the answer was handed over, want only its buffer %d", got, cap(gz))
	}
	if ns.CachedResponseBytes() != int64(cap(gz)) {
		t.Fatalf("cache counts %d, want the answer's buffer %d", ns.CachedResponseBytes(), cap(gz))
	}
}

// TestChunkedBodyKeepsItsSlotUntilAnswered: with one reassembly slot, a second chunked (large) upload is reassembled
// only after the first one's endpoint has answered, so at most one large body is in memory at once; a body sent in
// one message is not held back by it.
func TestChunkedBodyKeepsItsSlotUntilAnswered(t *testing.T) {
	nurl := boundsNATS(t)
	var mu sync.Mutex
	var events []string
	_, _ = boundedService(t, "bounds.keep", nil, func(ns *nats_service.NatService) {
		if err := ns.SetRequestLimits(0, 0, 1, 10*time.Second); err != nil {
			t.Fatal(err)
		}
		_ = ns.AddEndpoint("hold", func(m *nats_service.NatsMessage) *nats_service.NatsServiceError {
			mu.Lock()
			events = append(events, "start "+string(m.Body[:1]))
			mu.Unlock()
			time.Sleep(400 * time.Millisecond)
			mu.Lock()
			events = append(events, "end "+string(m.Body[:1]))
			mu.Unlock()
			m.ResponseBody = []byte("ok")
			return nil
		})
	})
	nc, err := nats.Connect(nurl)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	var wg sync.WaitGroup
	for i, tag := range []string{"A", "B"} {
		wg.Add(1)
		go func(i int, tag string) {
			defer wg.Done()
			time.Sleep(time.Duration(i) * 100 * time.Millisecond)
			body := append([]byte(tag), make([]byte, 256<<10)...)
			if s, _ := rawUpload(t, nc, "bounds.keep.hold", body, false, 64<<10, 0); s != "200" {
				t.Errorf("upload %s: %s", tag, s)
			}
		}(i, tag)
	}
	time.Sleep(200 * time.Millisecond) // A's endpoint runs; B waits for the slot
	// a gzipped body in one message has its own slots: answered while A's endpoint still runs
	small := &nats.Msg{Subject: "bounds.keep.echo", Data: gzipBytes(make([]byte, 8<<10)), Header: nats.Header{}}
	small.Header.Set(nats_service_common.COMPRESSED_HEADER, nats_service_common.GZIP_COMPRESSION_TYPE)
	t0 := time.Now()
	if res, err := nc.RequestMsg(small, time.Second); err != nil || res.Header.Get(nats_service_common.STATUS) != "200" {
		t.Fatalf("small gzipped body while a large one held its slot: %v", err)
	} else if d := time.Since(t0); d > 150*time.Millisecond {
		t.Fatalf("small gzipped body waited %v behind the large one", d)
	}
	wg.Wait()
	if got := fmt.Sprint(events); got != "[start A end A start B end B]" {
		t.Fatalf("events %s: the second large body was handled while the first was in memory", got)
	}
}

// TestOneMessageBodiesStayBounded: a gzipped body sent in one message cannot evade the limits: it is refused (413)
// beyond the decompressed limit, and one over 1 MiB is a large body that keeps its slot until its endpoint has
// answered, so with one slot a second such body is decompressed only after the first was answered. A small gzipped
// body uses the other slots and is not held back.
func TestOneMessageBodiesStayBounded(t *testing.T) {
	nurl := boundsNATS(t)
	var mu sync.Mutex
	var events []string
	_, _ = boundedService(t, "bounds.one", nil, func(ns *nats_service.NatService) {
		if err := ns.SetRequestLimits(1<<20, 4<<20, 1, 10*time.Second); err != nil {
			t.Fatal(err)
		}
		_ = ns.AddEndpoint("hold", func(m *nats_service.NatsMessage) *nats_service.NatsServiceError {
			mu.Lock()
			events = append(events, "start "+string(m.Body[:1]))
			mu.Unlock()
			time.Sleep(400 * time.Millisecond)
			mu.Lock()
			events = append(events, "end "+string(m.Body[:1]))
			mu.Unlock()
			m.ResponseBody = []byte("ok")
			return nil
		})
	})
	nc, err := nats.Connect(nurl)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	send := func(subject string, body []byte, timeout time.Duration) string {
		m := &nats.Msg{Subject: subject, Data: gzipBytes(body), Header: nats.Header{}}
		m.Header.Set(nats_service_common.COMPRESSED_HEADER, nats_service_common.GZIP_COMPRESSION_TYPE)
		res, err := nc.RequestMsg(m, timeout)
		if err != nil {
			return err.Error()
		}
		return res.Header.Get(nats_service_common.STATUS)
	}
	if s := send("bounds.one.hold", make([]byte, 5<<20), 5*time.Second); s != "413" { // 5 MiB of zeros, a few KiB gzipped
		t.Fatalf("one message expanding beyond the decompressed limit: %s", s)
	}
	var wg sync.WaitGroup
	for i, tag := range []string{"A", "B"} {
		wg.Add(1)
		go func(i int, tag string) {
			defer wg.Done()
			time.Sleep(time.Duration(i) * 100 * time.Millisecond)
			if s := send("bounds.one.hold", append([]byte(tag), make([]byte, 2<<20)...), 5*time.Second); s != "200" {
				t.Errorf("2 MiB one-message body %s: %s", tag, s)
			}
		}(i, tag)
	}
	time.Sleep(200 * time.Millisecond) // A's endpoint runs and A keeps its slot
	t0 := time.Now()
	if s := send("bounds.one.echo", make([]byte, 64<<10), time.Second); s != "200" {
		t.Fatalf("small gzipped body: %s", s)
	}
	small := time.Since(t0)
	wg.Wait()
	if got := fmt.Sprint(events); got != "[start A end A start B end B]" {
		t.Fatalf("events %s: a second large body was decompressed while the first was in memory", got)
	}
	if small > 150*time.Millisecond { // small bodies have their own slots
		t.Fatalf("small gzipped body waited %v behind a large one", small)
	}
}
