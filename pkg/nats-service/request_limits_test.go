package nats_service_test

import (
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"encoding/json"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	nats_service "github.com/transactrx/nats-service/pkg/nats-service"
	client "github.com/transactrx/nats-service/pkg/nats-service-client"
	common "github.com/transactrx/nats-service/pkg/nats-service-common"
)

// Request-limit tests need a NATS server you started for them (NATS_URL, as the integration test). Without one they
// skip; a skip is not a pass.

type limitsFixture struct {
	t     *testing.T
	nc    *nats.Conn
	base  string
	calls atomic.Int64
	hold  chan struct{} // the "slow" endpoint blocks until it is closed
	gate  sync.Once
}

func startLimited(t *testing.T, l *nats_service.RequestLimits) *limitsFixture {
	t.Helper()
	u := os.Getenv("NATS_URL")
	if u == "" {
		t.Skip("NATS_URL not set (start an isolated local NATS server for these tests)")
	}
	f := &limitsFixture{t: t, base: "rl" + uuid.New().String()[:8] + ".api", hold: make(chan struct{})}
	svc, err := nats_service.NewLowLevelDebug(f.base, "rlq", u, "", "", 1024*2, 1024*300, false)
	if err != nil {
		t.Skipf("NATS not available: %v", err)
	}
	if l != nil {
		if err := svc.SetRequestLimits(*l); err != nil {
			t.Fatal(err)
		}
	}
	count := func(h nats_service.NatsEndpointFunc) nats_service.NatsEndpointFunc {
		return func(m *nats_service.NatsMessage) *nats_service.NatsServiceError { f.calls.Add(1); return h(m) }
	}
	must := func(err error) {
		if err != nil {
			t.Fatal(err)
		}
	}
	must(svc.AddEndpoint("echo", count(func(m *nats_service.NatsMessage) *nats_service.NatsServiceError {
		m.ResponseBody = m.Body
		return nil
	})))
	must(svc.AddEndpoint("slow", count(func(m *nats_service.NatsMessage) *nats_service.NatsServiceError {
		<-f.hold
		m.ResponseBody = []byte("done")
		return nil
	})))
	must(svc.AddEndpoint("app413", count(func(m *nats_service.NatsMessage) *nats_service.NatsServiceError {
		e := nats_service.NewValidationError("too large for the application", 413, nil)
		e.Status = 413
		return &e
	})))
	must(svc.AddEndpoint("huge", count(func(m *nats_service.NatsMessage) *nats_service.NatsServiceError {
		m.ResponseBody = make([]byte, 1<<20)
		_, _ = rand.Read(m.ResponseBody)
		return nil
	})))
	must(svc.Start())
	t.Cleanup(func() {
		f.release()
		_ = svc.Shutdown()
		nc := svc.GetNatsService()
		nc.SetClosedHandler(func(*nats.Conn) {}) // the library's closed handler calls os.Exit
		nc.Close()
	})
	if f.nc, err = nats.Connect(u); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.nc.Close)
	return f
}

func (f *limitsFixture) release() { f.gate.Do(func() { close(f.hold) }) }

func gzipped(b []byte) []byte {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, _ = w.Write(b)
	_ = w.Close()
	return buf.Bytes()
}

// refusal checks that reply is the library's pre-handler refusal with status and reason, by header and by body.
func refusal(t *testing.T, name string, reply *nats.Msg, status int, reason string) {
	t.Helper()
	var e nats_service.NatsServiceError
	_ = json.Unmarshal(reply.Data, &e)
	got, ok := nats_service.RefusedBeforeHandler(&e)
	if reply.Header.Get("status") != strconv.Itoa(status) || reply.Header.Get(nats_service.RefusedHeader) != reason || !ok || got != reason || e.Status != status {
		t.Errorf("%s: status %q header %q body %s; want %d %s", name, reply.Header.Get("status"), reply.Header.Get(nats_service.RefusedHeader), reply.Data, status, reason)
	}
}

// chunkServer serves pieces on an inbox like the client does, and counts the pieces requested.
func chunkServer(t *testing.T, nc *nats.Conn, pieces [][]byte) (string, *atomic.Int64) {
	inbox := nats.NewInbox()
	var served atomic.Int64
	sub, err := nc.Subscribe(inbox, func(m *nats.Msg) {
		served.Add(1)
		i, _ := strconv.Atoi(m.Header.Get(common.CHUNK_INDEX))
		r := &nats.Msg{Header: nats.Header{}}
		if i >= 0 && i < len(pieces) {
			r.Data = pieces[i]
		}
		r.Header.Set(common.STATUS, "200")
		_ = m.RespondMsg(r)
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	return inbox, &served
}

func chunkedRequest(subject, inbox, count string, gzippedBody bool) *nats.Msg {
	m := &nats.Msg{Subject: subject, Header: nats.Header{}}
	m.Header.Set(common.CHUNKED_SUBJECT, inbox)
	m.Header.Set(common.CHUNKED_LENGTH, count)
	m.Header.Set(common.CHUNKS_ID, "test-"+uuid.New().String())
	if gzippedBody {
		m.Header.Set(common.COMPRESSED_HEADER, common.GZIP_COMPRESSION_TYPE)
	}
	return m
}

func split(b []byte, size int) [][]byte {
	var out [][]byte
	for len(b) > 0 {
		n := min(size, len(b))
		out = append(out, b[:n])
		b = b[n:]
	}
	return out
}

// TestRequestLimitsSizeRefusalsNeverCallTheHandler: every size and metadata refusal happens before the handler, is
// marked as such, and allocates far less than the request would expand to.
func TestRequestLimitsSizeRefusalsNeverCallTheHandler(t *testing.T) {
	f := startLimited(t, &nats_service.RequestLimits{MaxWireBytes: 64 << 10, MaxBodyBytes: 256 << 10, MaxChunks: 16})
	echo := f.base + ".echo"
	ask := func(m *nats.Msg) *nats.Msg {
		r, err := f.nc.RequestMsg(m, 10*time.Second)
		if err != nil {
			t.Fatalf("%s: %v", m.Subject, err)
		}
		return r
	}

	refusal(t, "plain over the wire limit", ask(&nats.Msg{Subject: echo, Data: make([]byte, 64<<10+1)}), 413, nats_service.RefusalWireTooLarge)
	refusal(t, "plain over the wire limit with a message id", ask(&nats.Msg{Subject: echo, Header: nats.Header{"_Message_Id": {"m1"}}, Data: make([]byte, 64<<10+1)}), 413, nats_service.RefusalWireTooLarge)

	bomb := gzipped(make([]byte, 64<<20)) // 64 MiB of zeros, about 64 KiB compressed: within the wire limit
	if len(bomb) > 64<<10 {
		t.Fatalf("bomb is %d bytes", len(bomb))
	}
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	before := ms.TotalAlloc
	m := &nats.Msg{Subject: echo, Header: nats.Header{}, Data: bomb}
	m.Header.Set(common.COMPRESSED_HEADER, common.GZIP_COMPRESSION_TYPE)
	refusal(t, "gzip bomb, single message", ask(m), 413, nats_service.RefusalBodyTooLarge)
	runtime.ReadMemStats(&ms)
	if alloc := ms.TotalAlloc - before; alloc > 32<<20 {
		t.Errorf("refusing a 64 MiB bomb allocated %d MiB in this process (decompression must stop at the limit)", alloc>>20)
	} else {
		t.Logf("64 MiB gzip bomb refused; %.1f MiB allocated in the whole test process meanwhile", float64(alloc)/(1<<20))
	}

	// chunked bomb: pieces of 8 KiB of a gzip of 256 MiB of zeros; refused once the running total passes 64 KiB
	big := gzipped(make([]byte, 256<<20))
	pieces := split(big, 8<<10)
	inbox, served := chunkServer(t, f.nc, pieces)
	refusal(t, "chunked gzip bomb over the wire limit", ask(chunkedRequest(echo, inbox, strconv.Itoa(min(len(pieces), 16)), true)), 413, nats_service.RefusalWireTooLarge)
	if n := served.Load(); n > 9 {
		t.Errorf("%d pieces fetched; the limit is reached at the 9th of 8 KiB", n)
	} else {
		t.Logf("chunked bomb (%d bytes compressed): refused after fetching %d pieces", len(big), n)
	}

	// chunk counts are checked before any piece is fetched, separately from bytes
	inbox, served = chunkServer(t, f.nc, [][]byte{[]byte("x")})
	for _, c := range []string{"abc", "0", "-3", "", "99999999999999999999999", "1.5"} {
		refusal(t, "piece count "+strconv.Quote(c), ask(chunkedRequest(echo, inbox, c, false)), 400, nats_service.RefusalInvalidChunks)
	}
	refusal(t, "17 pieces, MaxChunks 16", ask(chunkedRequest(echo, inbox, "17", false)), 413, nats_service.RefusalTooManyChunks)
	if n := served.Load(); n != 0 {
		t.Errorf("%d pieces fetched for refused counts", n)
	}

	// a body within the limits, chunked and gzipped by the real client, arrives exactly
	c := client.NewClientFromConnectionWithOptions(f.nc, 2048, 8192, false)
	body := bytes.Repeat([]byte("0123456789abcdef"), 16<<10) // 256 KiB, the body limit; compressible
	resp, se, err := c.DoRequest("", echo, nil, body, 10*time.Second)
	if err != nil || se != nil || !bytes.Equal(resp.Data, body) {
		t.Fatalf("body at the limit: %v %+v", err, se)
	}
	if n := f.calls.Load(); n != 1 {
		t.Fatalf("handler called %d times; only the request within the limits may reach it", n)
	}

	// an application's own 413 is not a library refusal
	r := ask(&nats.Msg{Subject: f.base + ".app413"})
	var e nats_service.NatsServiceError
	_ = json.Unmarshal(r.Data, &e)
	if _, ok := nats_service.RefusedBeforeHandler(&e); ok || r.Header.Get(nats_service.RefusedHeader) != "" || e.Status != 413 {
		t.Fatalf("application 413 looked like a library refusal: %v %s", r.Header, r.Data)
	}

	// response chunking is unchanged with limits on: a 1 MiB random answer arrives through the client
	resp, se, err = c.DoRequest("", f.base+".huge", nil, nil, 10*time.Second)
	if err != nil || se != nil || len(resp.Data) != 1<<20 {
		t.Fatalf("chunked answer with limits on: %v %+v", err, se)
	}
}

// TestRequestLimitsAdmission: requests beyond MaxInFlight wait (at most MaxWaiting, at most AdmissionWait) or are
// refused at once; refused requests never reach the handler; a flood does not create a goroutine per request.
func TestRequestLimitsAdmission(t *testing.T) {
	f := startLimited(t, &nats_service.RequestLimits{MaxInFlight: 2, MaxWaiting: 2, AdmissionWait: 2 * time.Second})
	slow := f.base + ".slow"
	inbox := nats.NewInbox()
	replies := make(chan *nats.Msg, 1000)
	sub, _ := f.nc.ChanSubscribe(inbox, replies)
	defer sub.Unsubscribe()
	for i := 0; i < 2; i++ {
		_ = f.nc.PublishRequest(slow, inbox, nil)
	}
	deadline := time.Now().Add(5 * time.Second)
	for f.calls.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if f.calls.Load() != 2 {
		t.Fatalf("%d handlers running, want 2", f.calls.Load())
	}
	g0 := runtime.NumGoroutine()
	const flood = 300
	for i := 0; i < flood; i++ {
		_ = f.nc.PublishRequest(slow, inbox, nil)
	}
	_ = f.nc.Flush()
	refused := map[string]int{}
	timer := time.After(5 * time.Second)
	for len(refused) == 0 || refused[nats_service.RefusalOverloaded] < flood-2 {
		select {
		case r := <-replies:
			refused[r.Header.Get(nats_service.RefusedHeader)]++
		case <-timer:
			t.Fatalf("immediate refusals: %v", refused)
		}
	}
	g1 := runtime.NumGoroutine()
	t.Logf("flood of %d with 2 slots busy: %v refused at once; goroutines %d -> %d", flood, refused, g0, g1)
	if g1-g0 > 2+8 { // the two waiting requests, plus slack for the NATS client
		t.Errorf("goroutines grew by %d during the flood", g1-g0)
	}
	// the two waiting requests time out after AdmissionWait
	got := map[string]int{}
	timer = time.After(5 * time.Second)
	for got[nats_service.RefusalAdmissionTimeout] < 2 {
		select {
		case r := <-replies:
			got[r.Header.Get(nats_service.RefusedHeader)]++
		case <-timer:
			t.Fatalf("admission timeouts: %v", got)
		}
	}
	if n := f.calls.Load(); n != 2 {
		t.Fatalf("handler called %d times; refused requests must never reach it", n)
	}
	// a waiting request is admitted when a slot frees within AdmissionWait
	_ = f.nc.PublishRequest(slow, inbox, nil)
	time.Sleep(200 * time.Millisecond)
	f.release()
	ok := 0
	timer = time.After(5 * time.Second)
	for ok < 3 {
		select {
		case r := <-replies:
			if string(r.Data) == "done" {
				ok++
			} else {
				t.Fatalf("unexpected reply %v %s", r.Header, r.Data)
			}
		case <-timer:
			t.Fatalf("%d of 3 answers", ok)
		}
	}
}

// TestRequestLimitsDocsShareAdmission: _api_docs is served by the request/reply subscription, so it waits for or is
// refused an admission slot like any endpoint; _discovery.all and _stats have their own subscriptions and answer.
func TestRequestLimitsDocsShareAdmission(t *testing.T) {
	f := startLimited(t, &nats_service.RequestLimits{MaxInFlight: 1})
	_ = f.nc.PublishRequest(f.base+".slow", nats.NewInbox(), nil)
	deadline := time.Now().Add(5 * time.Second)
	for f.calls.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	r, err := f.nc.Request(f.base+"._api_docs", nil, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	refusal(t, "_api_docs with the only slot busy", r, 503, nats_service.RefusalOverloaded)
	if r, err := f.nc.Request(f.base+"._stats", nil, 5*time.Second); err != nil || r.Header.Get(nats_service.RefusedHeader) != "" {
		t.Fatalf("_stats: %v %v", err, r)
	}
	inbox := nats.NewInbox()
	sub, _ := f.nc.SubscribeSync(inbox)
	_ = f.nc.PublishRequest(nats_service.DiscoverySubject, inbox, nil)
	found := false
	for !found {
		m, err := sub.NextMsg(2 * time.Second)
		if err != nil {
			break
		}
		found = bytes.Contains(m.Data, []byte(f.base))
	}
	if !found {
		t.Fatal("_discovery.all did not answer for this service")
	}
	f.release()
	time.Sleep(100 * time.Millisecond)
	if r, err := f.nc.Request(f.base+"._api_docs", nil, 5*time.Second); err != nil || r.Header.Get("status") != "200" {
		t.Fatalf("_api_docs with a free slot: %v %v", err, r)
	}
}

// TestRequestLimitsZeroValueIsLegacy: a service given RequestLimits{} runs the legacy path (no limiter), so even a
// request over any would-be limit reaches the handler as before.
func TestRequestLimitsZeroValueIsLegacy(t *testing.T) {
	f := startLimited(t, &nats_service.RequestLimits{})
	r, err := f.nc.RequestMsg(&nats.Msg{Subject: f.base + ".echo", Data: make([]byte, 512<<10)}, 10*time.Second)
	if err != nil || r.Header.Get(nats_service.RefusedHeader) != "" || f.calls.Load() != 1 {
		t.Fatalf("zero limits: %v %v calls %d", err, r, f.calls.Load())
	}
}

// TestRequestLimitsOversizeIsRefusedBeforeAdmission: with every slot taken, a single message over MaxWireBytes is
// refused for its size at once (it never waits holding its data), while a small one waits for admission.
func TestRequestLimitsOversizeIsRefusedBeforeAdmission(t *testing.T) {
	f := startLimited(t, &nats_service.RequestLimits{MaxWireBytes: 1024, MaxInFlight: 1, MaxWaiting: 4, AdmissionWait: 300 * time.Millisecond})
	_ = f.nc.PublishRequest(f.base+".slow", nats.NewInbox(), nil)
	deadline := time.Now().Add(5 * time.Second)
	for f.calls.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	start := time.Now()
	r, err := f.nc.RequestMsg(&nats.Msg{Subject: f.base + ".echo", Data: make([]byte, 2048)}, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	refusal(t, "oversized message with the slot busy", r, 413, nats_service.RefusalWireTooLarge)
	if d := time.Since(start); d > 200*time.Millisecond {
		t.Errorf("oversized message waited %v before its refusal", d)
	}
	r, err = f.nc.RequestMsg(&nats.Msg{Subject: f.base + ".echo", Data: make([]byte, 16)}, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	refusal(t, "small message with the slot busy", r, 503, nats_service.RefusalAdmissionTimeout)
	if n := f.calls.Load(); n != 1 {
		t.Fatalf("handler called %d times", n)
	}
}
