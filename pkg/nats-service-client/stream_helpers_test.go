package nats_service_client_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math/rand"
	"net"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	nats_service "github.com/transactrx/nats-service/pkg/nats-service"
	nats_service_client "github.com/transactrx/nats-service/pkg/nats-service-client"
)

func natsURL() string {
	if u := os.Getenv("NATS_URL"); u != "" {
		return u
	}
	return "nats://localhost:4222"
}

func queueName() string {
	if q := os.Getenv("NATS_QUEUE_NAME"); q != "" {
		return q
	}
	return "testing"
}

// rawConn connects without the library's ClosedHandler (which exits the process).
func rawConn(t *testing.T, u string) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(u, nats.MaxReconnects(-1), nats.ReconnectWait(100*time.Millisecond))
	if err != nil {
		t.Skipf("NATS not available at %s: %v", u, err)
	}
	t.Cleanup(nc.Close)
	return nc
}

func uniqueBase(prefix string) string {
	return prefix + "." + strings.ReplaceAll(uuid.New().String()[:8], "-", "")
}

// testService builds a started service with the given stream endpoints and a
// legacy "ping" endpoint.
func testService(t *testing.T, base, u string, cfg *nats_service.StreamConfig, eps ...nats_service.StreamEndpoint) *nats_service.NatService {
	t.Helper()
	ns, err := nats_service.NewLowLevelDebug(base, queueName(), u, "", "", 1024*2, 1024*300, false)
	if err != nil {
		t.Skipf("NATS not available: %v", err)
	}
	if err := ns.AddEndpoint("ping", func(m *nats_service.NatsMessage) *nats_service.NatsServiceError {
		m.ResponseBody = []byte("pong")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if cfg != nil {
		if err := ns.EnableStreaming(*cfg); err != nil {
			t.Fatal(err)
		}
		for _, ep := range eps {
			if err := ns.AddStreamEndpoint(ep); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := ns.Start(); err != nil {
		t.Fatal(err)
	}
	// Make sure the server registered the subscriptions before the test publishes.
	if err := ns.GetNatsService().Flush(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ns.Shutdown() })
	return ns
}

func streamClient(t *testing.T, nc *nats.Conn) *nats_service_client.Client {
	return nats_service_client.NewClientFromConnection(nc)
}

// prng is an incompressible, reproducible byte source.
type prng struct {
	r    *rand.Rand
	left int64
}

func newPRNG(seed, size int64) *prng { return &prng{r: rand.New(rand.NewSource(seed)), left: size} }

func (p *prng) Read(b []byte) (int, error) {
	if p.left <= 0 {
		return 0, io.EOF
	}
	if int64(len(b)) > p.left {
		b = b[:p.left]
	}
	n, _ := p.r.Read(b)
	p.left -= int64(n)
	return n, nil
}

func prngSHA(seed, size int64) string {
	h := sha256.New()
	_, _ = io.Copy(h, newPRNG(seed, size))
	return hex.EncodeToString(h.Sum(nil))
}

// hashWriter counts and hashes what it receives, optionally slowly.
type hashWriter struct {
	mu    sync.Mutex
	h     interface{ Write([]byte) (int, error) }
	sum   func() []byte
	n     int64
	delay time.Duration
	every int64 // sleep after every `every` bytes
	since int64
}

func newHashWriter() *hashWriter {
	h := sha256.New()
	return &hashWriter{h: h, sum: func() []byte { return h.Sum(nil) }}
}

func (w *hashWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	w.h.Write(p)
	w.n += int64(len(p))
	w.since += int64(len(p))
	sleep := w.delay > 0 && w.every > 0 && w.since >= w.every
	if sleep {
		w.since = 0
	}
	w.mu.Unlock()
	if sleep {
		time.Sleep(w.delay)
	}
	return len(p), nil
}

func (w *hashWriter) SHA() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return hex.EncodeToString(w.sum())
}
func (w *hashWriter) N() int64 { w.mu.Lock(); defer w.mu.Unlock(); return w.n }

// hashUpload is an upload handler that hashes the body and returns JSON
// {"bytes":n,"sha256":"..."}.
func hashUpload(req *nats_service.StreamRequest, body io.Reader) *nats_service.NatsServiceError {
	h := sha256.New()
	n, err := io.Copy(h, body)
	if err != nil {
		e := nats_service.NewServerError("upload failed", 5000, err)
		return &e
	}
	req.ResponseBody, _ = json.Marshal(map[string]any{"bytes": n, "sha256": hex.EncodeToString(h.Sum(nil))})
	return nil
}

// prngDownload writes size pseudo-random bytes for seed taken from the open body.
func prngDownload(size int64) nats_service.DownloadHandlerFunc {
	return func(req *nats_service.StreamRequest, body io.Writer) *nats_service.NatsServiceError {
		var seed int64 = 1
		if len(req.Body) > 0 {
			_ = json.Unmarshal(req.Body, &seed)
		}
		req.ResponseSize = size
		req.ResponseHeader.Set("Content-Type", "application/octet-stream")
		if _, err := io.Copy(body, newPRNG(seed, size)); err != nil {
			e := nats_service.NewServerError("download failed", 5000, err)
			return &e
		}
		return nil
	}
}

func waitFor(t *testing.T, what string, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", d, what)
}

// tcpProxy forwards to a NATS server and can cut every connection.
type tcpProxy struct {
	ln     net.Listener
	target string
	mu     sync.Mutex
	conns  []net.Conn
	paused bool
}

func newTCPProxy(t *testing.T, natsURL string) *tcpProxy {
	t.Helper()
	u, err := url.Parse(natsURL)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &tcpProxy{ln: ln, target: u.Host}
	go p.serve()
	t.Cleanup(func() { ln.Close(); p.cut() })
	return p
}

func (p *tcpProxy) URL() string { return "nats://" + p.ln.Addr().String() }

func (p *tcpProxy) serve() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		paused := p.paused
		p.mu.Unlock()
		if paused {
			c.Close()
			continue
		}
		s, err := net.Dial("tcp", p.target)
		if err != nil {
			c.Close()
			continue
		}
		p.mu.Lock()
		p.conns = append(p.conns, c, s)
		p.mu.Unlock()
		go func() { _, _ = io.Copy(s, c); s.Close() }()
		go func() { _, _ = io.Copy(c, s); c.Close() }()
	}
}

// cut closes every proxied connection; pause keeps refusing new ones.
func (p *tcpProxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		c.Close()
	}
	p.conns = nil
}

func (p *tcpProxy) setPaused(v bool) { p.mu.Lock(); p.paused = v; p.mu.Unlock() }

func isStatus(err *nats_service.NatsServiceError, status int) bool {
	return err != nil && err.Status == status
}

func asAbort(err error) (*nats_service_client.StreamAbortError, bool) {
	var a *nats_service_client.StreamAbortError
	ok := errors.As(err, &a)
	return a, ok
}
