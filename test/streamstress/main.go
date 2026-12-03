// Command streamstress measures the opt-in streaming extension: a service
// process that reports its own peak memory, and a client that runs concurrent
// verified uploads and downloads while timing legacy request/reply calls.
//
// Use only against an isolated local NATS server:
//
//	nats-server -a 127.0.0.1 -p 14222 &
//	go run ./test/streamstress -mode server -url nats://127.0.0.1:14222 &
//	go run ./test/streamstress -mode client -url nats://127.0.0.1:14222 -transfers 8 -size 536870912
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	ns "github.com/transactrx/nats-service/pkg/nats-service"
	client "github.com/transactrx/nats-service/pkg/nats-service-client"
	common "github.com/transactrx/nats-service/pkg/nats-service-common"
)

type openBody struct {
	Seed int64 `json:"seed"`
	Size int64 `json:"size"`
}

type prng struct {
	r    *rand.Rand
	left int64
}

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

func newPRNG(seed, size int64) *prng { return &prng{r: rand.New(rand.NewSource(seed)), left: size} }

func prngSHA(seed, size int64) string {
	h := sha256.New()
	_, _ = io.Copy(h, newPRNG(seed, size))
	return hex.EncodeToString(h.Sum(nil))
}

// memPeaks samples the Go runtime; HeapInuse and Sys are what the process holds.
type memPeaks struct {
	mu                        sync.Mutex
	heapInuse, heapAlloc, sys uint64
	goroutines                int
	samples                   int64
	baseHeapInuse, baseSys    uint64
	activeTransfersAtHeapPeak int
	activeTransfersMax        int
}

func (m *memPeaks) sample(active int) {
	var s runtime.MemStats
	runtime.ReadMemStats(&s)
	g := runtime.NumGoroutine()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.samples++
	if s.HeapInuse > m.heapInuse {
		m.heapInuse = s.HeapInuse
		m.activeTransfersAtHeapPeak = active
	}
	if s.HeapAlloc > m.heapAlloc {
		m.heapAlloc = s.HeapAlloc
	}
	if s.Sys > m.sys {
		m.sys = s.Sys
	}
	if g > m.goroutines {
		m.goroutines = g
	}
	if active > m.activeTransfersMax {
		m.activeTransfersMax = active
	}
}

func (m *memPeaks) reset() {
	runtime.GC()
	var s runtime.MemStats
	runtime.ReadMemStats(&s)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.heapInuse, m.heapAlloc, m.sys, m.goroutines, m.samples = 0, 0, 0, 0, 0
	m.activeTransfersAtHeapPeak, m.activeTransfersMax = 0, 0
	m.baseHeapInuse, m.baseSys = s.HeapInuse, s.Sys
}

func mib(b uint64) float64 { return float64(b) / (1 << 20) }

func runServer(url, base string, cfg ns.StreamConfig) {
	svc, err := ns.NewLowLevelDebug(base, "stressq", url, "", "", 1024*2, 1024*300, false)
	if err != nil {
		log.Fatal(err)
	}
	peaks := &memPeaks{}
	must := func(err error) {
		if err != nil {
			log.Fatal(err)
		}
	}
	must(svc.AddEndpoint("ping", func(m *ns.NatsMessage) *ns.NatsServiceError { m.ResponseBody = []byte("pong"); return nil }))
	must(svc.AddEndpoint("memreset", func(m *ns.NatsMessage) *ns.NatsServiceError { peaks.reset(); return nil }))
	must(svc.AddEndpoint("memreport", func(m *ns.NatsMessage) *ns.NatsServiceError {
		peaks.mu.Lock()
		defer peaks.mu.Unlock()
		m.ResponseBody, _ = json.Marshal(map[string]any{
			"peakHeapInuseMiB": mib(peaks.heapInuse), "peakHeapAllocMiB": mib(peaks.heapAlloc), "peakSysMiB": mib(peaks.sys),
			"baselineHeapInuseMiB": mib(peaks.baseHeapInuse), "baselineSysMiB": mib(peaks.baseSys),
			"peakGoroutines": peaks.goroutines, "samples": peaks.samples,
			"activeTransfersMax": peaks.activeTransfersMax, "activeTransfersAtHeapPeak": peaks.activeTransfersAtHeapPeak,
		})
		return nil
	}))
	must(svc.EnableStreaming(cfg))
	must(svc.AddStreamEndpoint(ns.StreamEndpoint{Path: "up", Upload: func(req *ns.StreamRequest, body io.Reader) *ns.NatsServiceError {
		h := sha256.New()
		n, err := io.Copy(h, body)
		if err != nil {
			e := ns.NewServerError("upload failed", 500, err)
			return &e
		}
		req.ResponseBody, _ = json.Marshal(map[string]any{"bytes": n, "sha256": hex.EncodeToString(h.Sum(nil))})
		return nil
	}}))
	must(svc.AddStreamEndpoint(ns.StreamEndpoint{Path: "down", Download: func(req *ns.StreamRequest, body io.Writer) *ns.NatsServiceError {
		var ob openBody
		if err := json.Unmarshal(req.Body, &ob); err != nil {
			e := ns.NewValidationError("bad open body", 400, err)
			return &e
		}
		req.ResponseSize = ob.Size
		if _, err := io.Copy(body, newPRNG(ob.Seed, ob.Size)); err != nil {
			e := ns.NewServerError("download failed", 500, err)
			return &e
		}
		return nil
	}}))
	must(svc.Start())
	go func() {
		for range time.Tick(10 * time.Millisecond) {
			peaks.sample(svc.ActiveStreamTransfers())
		}
	}()
	fmt.Println("READY")
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	_ = svc.Shutdown()
}

// paced limits throughput to rate bytes per second (0 = unlimited) on a
// reader (upload source) or a writer (download destination, which makes the
// client a slow consumer and exercises backpressure).
type paced struct {
	r     io.Reader
	w     io.Writer
	rate  float64
	start time.Time
	n     int64
}

func (p *paced) wait(n int) {
	if p.rate <= 0 {
		return
	}
	if p.start.IsZero() {
		p.start = time.Now()
	}
	p.n += int64(n)
	if ahead := time.Duration(float64(p.n)/p.rate*float64(time.Second)) - time.Since(p.start); ahead > 0 {
		time.Sleep(ahead)
	}
}

func (p *paced) Read(b []byte) (int, error) {
	if len(b) > 64<<10 {
		b = b[:64<<10]
	}
	n, err := p.r.Read(b)
	p.wait(n)
	return n, err
}

func (p *paced) Write(b []byte) (int, error) {
	n, err := p.w.Write(b)
	p.wait(n)
	return n, err
}

type latencies struct {
	mu       sync.Mutex
	samples  []time.Duration
	failures int
}

func (l *latencies) summary() map[string]any {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := append([]time.Duration(nil), l.samples...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	pct := func(p float64) float64 {
		if len(s) == 0 {
			return 0
		}
		return float64(s[int(p*float64(len(s)-1))].Microseconds()) / 1000
	}
	return map[string]any{"requests": len(s) + l.failures, "failures": l.failures, "p50Ms": pct(0.5), "p99Ms": pct(0.99), "maxMs": pct(1)}
}

func legacyLoad(ctx context.Context, cl *client.Client, base string, every time.Duration, l *latencies) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			start := time.Now()
			resp, svcErr, err := cl.DoRequest("", base+".ping", nil, nil, 5*time.Second)
			d := time.Since(start)
			l.mu.Lock()
			if err != nil || svcErr != nil || string(resp.Data) != "pong" {
				l.failures++
			} else {
				l.samples = append(l.samples, d)
			}
			l.mu.Unlock()
		}
	}
}

func runClient(url, base string, transfers int, size int64, legacyEvery time.Duration, separate bool, rate float64) {
	nc, err := nats.Connect(url, nats.MaxReconnects(-1))
	if err != nil {
		log.Fatal(err)
	}
	defer nc.Close()
	cl := client.NewClientFromConnection(nc)
	legacyCl := cl
	if separate {
		// The legacy caller uses its own connection, as a separate process would.
		lnc, err := nats.Connect(url, nats.MaxReconnects(-1))
		if err != nil {
			log.Fatal(err)
		}
		defer lnc.Close()
		legacyCl = client.NewClientFromConnection(lnc)
	}
	if _, _, err := cl.DoRequest("", base+".memreset", nil, nil, 10*time.Second); err != nil {
		log.Fatal(err)
	}

	// Baseline: legacy calls alone.
	baseline := &latencies{}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	legacyLoad(ctx, legacyCl, base, legacyEvery, baseline)
	cancel()

	// Streaming load with legacy calls running alongside.
	underLoad := &latencies{}
	ctx, cancel = context.WithCancel(context.Background())
	go legacyLoad(ctx, legacyCl, base, legacyEvery, underLoad)
	var wg sync.WaitGroup
	var ok, failed atomic.Int64
	var failures sync.Map
	var spans sync.Map
	start := time.Now()
	span := func(name string, t0 time.Time) {
		spans.Store(name, fmt.Sprintf("%.2f-%.2fs", t0.Sub(start).Seconds(), time.Since(start).Seconds()))
	}
	for i := 0; i < transfers; i++ {
		wg.Add(2)
		go func(seed int64) {
			defer wg.Done()
			defer span(fmt.Sprintf("upload-%d", seed), time.Now())
			res, svcErr, err := cl.Upload(context.Background(), common.StreamOpenSubject(base, "up"), nil, &paced{r: newPRNG(seed, size), rate: rate}, &client.StreamOptions{DeclaredSize: size})
			if err != nil || svcErr != nil || res.SHA256 != prngSHA(seed, size) {
				failed.Add(1)
				failures.Store(fmt.Sprintf("upload-%d", seed), fmt.Sprint(err, svcErr))
				return
			}
			ok.Add(1)
		}(int64(i))
		go func(seed int64) {
			defer wg.Done()
			defer span(fmt.Sprintf("download-%d", seed), time.Now())
			body, _ := json.Marshal(openBody{Seed: seed, Size: size})
			h := sha256.New()
			res, svcErr, err := cl.Download(context.Background(), common.StreamOpenSubject(base, "down"), nil, &paced{w: h, rate: rate}, &client.StreamOptions{Body: body})
			if err != nil || svcErr != nil || res.Bytes != size || hex.EncodeToString(h.Sum(nil)) != prngSHA(seed, size) {
				failed.Add(1)
				failures.Store(fmt.Sprintf("download-%d", seed), fmt.Sprint(err, svcErr))
				return
			}
			ok.Add(1)
		}(int64(1000 + i))
	}
	wg.Wait()
	elapsed := time.Since(start)
	cancel()

	resp, _, err := cl.DoRequest("", base+".memreport", nil, nil, 10*time.Second)
	if err != nil {
		log.Fatal(err)
	}
	var mem map[string]any
	_ = json.Unmarshal(resp.Data, &mem)
	timeline := map[string]string{}
	spans.Range(func(k, v any) bool { timeline[k.(string)] = v.(string); return true })
	fails := map[string]string{}
	failures.Range(func(k, v any) bool { fails[k.(string)] = v.(string); return true })
	out := map[string]any{
		"transfers":           transfers * 2,
		"bytesPerTransfer":    size,
		"totalGiB":            float64(size) * float64(transfers*2) / (1 << 30),
		"verifiedOK":          ok.Load(),
		"failed":              failed.Load(),
		"failures":            fails,
		"timeline":            timeline,
		"elapsedSeconds":      elapsed.Seconds(),
		"aggregateMiBps":      float64(size) * float64(transfers*2) / (1 << 20) / elapsed.Seconds(),
		"serviceMemory":       mem,
		"legacyBaseline":      baseline.summary(),
		"legacyDuringStreams": underLoad.summary(),
	}
	b, _ := json.MarshalIndent(out, "", "  ")
	fmt.Println(string(b))
}

func main() {
	mode := flag.String("mode", "", "server or client")
	url := flag.String("url", "nats://127.0.0.1:14222", "isolated local NATS URL")
	base := flag.String("base", "stress.api", "service base path")
	transfers := flag.Int("transfers", 8, "client: concurrent uploads and as many concurrent downloads")
	size := flag.Int64("size", 64<<20, "client: bytes per transfer")
	every := flag.Duration("legacy-every", 20*time.Millisecond, "client: interval between legacy ping requests")
	rate := flag.Float64("rate-mibps", 0, "client: per-transfer rate limit in MiB/s (0 = unlimited)")
	separate := flag.Bool("separate-legacy-conn", true, "client: legacy calls use their own NATS connection (another caller)")
	chunk := flag.Int("chunk", 0, "server: StreamConfig.ChunkSize (0 = default)")
	window := flag.Int("window", 0, "server: StreamConfig.Window (0 = default)")
	maxConc := flag.Int("max-concurrent", 0, "server: StreamConfig.MaxConcurrentTransfers (0 = default)")
	shared := flag.Bool("shared-conn", false, "server: StreamConfig.SharedConnection")
	flag.Parse()
	switch *mode {
	case "server":
		runServer(*url, *base, ns.StreamConfig{ChunkSize: *chunk, Window: *window, MaxConcurrentTransfers: *maxConc, SharedConnection: *shared})
	case "client":
		runClient(*url, *base, *transfers, *size, *every, *separate, *rate*(1<<20))
	default:
		flag.Usage()
		os.Exit(2)
	}
}
