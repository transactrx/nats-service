package nats_service_client_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	nats_service "github.com/transactrx/nats-service/pkg/nats-service"
	nats_service_client "github.com/transactrx/nats-service/pkg/nats-service-client"
	common "github.com/transactrx/nats-service/pkg/nats-service-common"
)

func TestStreamDisabledByDefault(t *testing.T) {
	nc := rawConn(t, natsURL())
	base := uniqueBase("streamoff")
	ns := testService(t, base, natsURL(), nil)

	if err := ns.AddStreamEndpoint(nats_service.StreamEndpoint{Path: "up", Upload: hashUpload}); !errors.Is(err, nats_service.ConfigError) {
		t.Fatalf("AddStreamEndpoint without EnableStreaming: got %v, want ConfigError", err)
	}

	cl := streamClient(t, nc)
	_, svcErr, err := cl.Upload(context.Background(), common.StreamOpenSubject(base, "up"), nil, strings.NewReader("x"), &nats_service_client.StreamOptions{OpenTimeout: 2 * time.Second})
	if !errors.Is(err, common.ErrStreamNotSupported) || svcErr != nil {
		t.Fatalf("upload to a service without streaming: err=%v svcErr=%v, want ErrStreamNotSupported", err, svcErr)
	}

	// Discovery and docs carry no stream information.
	docs, err := cl.GetStreamEndpoints(base, 2*time.Second)
	if err != nil || len(docs) != 0 {
		t.Fatalf("stream docs of a legacy service: %v %v", docs, err)
	}
	resp, _, err := cl.DoRequest("", base+"."+nats_service.ApiDocsSubjectSuffix, nil, nil, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(resp.Data, []byte(`"streams"`)) {
		t.Fatalf("legacy _api_docs mentions streams: %s", resp.Data)
	}
	stats, err := nc.Request(base+"."+nats_service.StatsSubjectSuffix, nil, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(stats.Data, []byte(`"streams"`)) || bytes.Contains(stats.Data, []byte("_.stream")) {
		t.Fatalf("legacy _stats mentions streams: %s", stats.Data)
	}
}

func TestStreamConfigValidation(t *testing.T) {
	ns, err := nats_service.NewLowLevelDebug(uniqueBase("streamcfg"), queueName(), natsURL(), "", "", 2048, 300*1024, false)
	if err != nil {
		t.Skipf("NATS not available: %v", err)
	}
	if err := ns.EnableStreaming(nats_service.StreamConfig{ChunkSize: 10}); !errors.Is(err, nats_service.ConfigError) {
		t.Fatalf("tiny chunk: %v", err)
	}
	if err := ns.EnableStreaming(nats_service.StreamConfig{IdleTimeout: time.Second, HeartbeatInterval: 2 * time.Second}); !errors.Is(err, nats_service.ConfigError) {
		t.Fatalf("heartbeat >= idle: %v", err)
	}
	if err := ns.EnableStreaming(nats_service.StreamConfig{}); err != nil {
		t.Fatal(err)
	}
	if err := ns.EnableStreaming(nats_service.StreamConfig{}); !errors.Is(err, nats_service.ConfigError) {
		t.Fatalf("second EnableStreaming: %v", err)
	}
	bad := []nats_service.StreamEndpoint{
		{Path: "a.*", Upload: hashUpload},
		{Path: "a.:id", Upload: hashUpload},
		{Path: "a/b", Upload: hashUpload},
		{Path: "a..b", Upload: hashUpload},
		{Path: "ok"},
		{Path: "ok", Upload: hashUpload, Download: prngDownload(1)},
		{Path: "ok", Upload: hashUpload, MaxBytes: -1},
	}
	for _, ep := range bad {
		if err := ns.AddStreamEndpoint(ep); !errors.Is(err, nats_service.ConfigError) {
			t.Fatalf("AddStreamEndpoint(%+v) = %v, want ConfigError", ep.Path, err)
		}
	}
	if err := ns.AddStreamEndpoint(nats_service.StreamEndpoint{Path: "files.upload", Upload: hashUpload}); err != nil {
		t.Fatal(err)
	}
	if err := ns.AddStreamEndpoint(nats_service.StreamEndpoint{Path: "files.upload", Upload: hashUpload}); !errors.Is(err, nats_service.ConfigError) {
		t.Fatalf("duplicate: %v", err)
	}
	// A service whose only endpoints are streams can start.
	if err := ns.Start(); err != nil {
		t.Fatal(err)
	}
	defer ns.Shutdown()
	if err := ns.AddStreamEndpoint(nats_service.StreamEndpoint{Path: "late", Upload: hashUpload}); !errors.Is(err, nats_service.ConfigError) {
		t.Fatalf("after Start: %v", err)
	}
}

func TestStreamLargeIncompressible(t *testing.T) {
	nc := rawConn(t, natsURL())
	base := uniqueBase("streambig")
	const size = 64 << 20
	testService(t, base, natsURL(), &nats_service.StreamConfig{},
		nats_service.StreamEndpoint{Path: "up", Upload: hashUpload, Description: "hash an upload"},
		nats_service.StreamEndpoint{Path: "down", Download: prngDownload(size)},
	)
	cl := streamClient(t, nc)

	res, svcErr, err := cl.Upload(context.Background(), common.StreamOpenSubject(base, "up"), nil, newPRNG(7, size), &nats_service_client.StreamOptions{DeclaredSize: size})
	if err != nil || svcErr != nil {
		t.Fatalf("upload: %v %v", err, svcErr)
	}
	want := prngSHA(7, size)
	var body struct {
		Bytes  int64  `json:"bytes"`
		SHA256 string `json:"sha256"`
	}
	_ = json.Unmarshal(res.Body, &body)
	if res.Bytes != size || res.SHA256 != want || body.Bytes != size || body.SHA256 != want {
		t.Fatalf("upload result %+v body %+v, want %d bytes sha %s", res, body, size, want)
	}

	w := newHashWriter()
	seed, _ := json.Marshal(int64(9))
	res, svcErr, err = cl.Download(context.Background(), common.StreamOpenSubject(base, "down"), nil, w, &nats_service_client.StreamOptions{Body: seed})
	if err != nil || svcErr != nil {
		t.Fatalf("download: %v %v", err, svcErr)
	}
	want = prngSHA(9, size)
	if res.Bytes != size || res.SHA256 != want || w.SHA() != want || res.Size != size || res.Header.Get("Content-Type") != "application/octet-stream" {
		t.Fatalf("download result %+v writer sha %s, want %s", res, w.SHA(), want)
	}
}

func TestStreamEmptyAndSmall(t *testing.T) {
	nc := rawConn(t, natsURL())
	base := uniqueBase("streamempty")
	testService(t, base, natsURL(), &nats_service.StreamConfig{},
		nats_service.StreamEndpoint{Path: "up", Upload: hashUpload},
		nats_service.StreamEndpoint{Path: "down0", Download: prngDownload(0)},
		nats_service.StreamEndpoint{Path: "down1", Download: prngDownload(1)},
	)
	cl := streamClient(t, nc)
	empty := sha256.Sum256(nil)
	res, svcErr, err := cl.Upload(context.Background(), common.StreamOpenSubject(base, "up"), nil, bytes.NewReader(nil), nil)
	if err != nil || svcErr != nil || res.Bytes != 0 || res.SHA256 != hex.EncodeToString(empty[:]) {
		t.Fatalf("empty upload: %+v %v %v", res, svcErr, err)
	}
	w := newHashWriter()
	res, svcErr, err = cl.Download(context.Background(), common.StreamOpenSubject(base, "down0"), nil, w, nil)
	if err != nil || svcErr != nil || res.Bytes != 0 || w.N() != 0 {
		t.Fatalf("empty download: %+v %v %v", res, svcErr, err)
	}
	w = newHashWriter()
	res, svcErr, err = cl.Download(context.Background(), common.StreamOpenSubject(base, "down1"), nil, w, nil)
	if err != nil || svcErr != nil || res.Bytes != 1 || w.SHA() != prngSHA(1, 1) {
		t.Fatalf("1-byte download: %+v %v %v", res, svcErr, err)
	}
}

func TestStreamHandlerOutcomes(t *testing.T) {
	nc := rawConn(t, natsURL())
	base := uniqueBase("streamoutcome")
	var authBytes atomic.Int64
	ns := testService(t, base, natsURL(), &nats_service.StreamConfig{ChunkSize: 64 * 1024},
		nats_service.StreamEndpoint{Path: "auth", Upload: func(req *nats_service.StreamRequest, body io.Reader) *nats_service.NatsServiceError {
			if req.Header.Get("X-Api-Key") != "good" {
				e := nats_service.NewAuthorizationError("invalid api key", 4031, nil)
				return &e
			}
			n, _ := io.Copy(io.Discard, body)
			authBytes.Add(n)
			return nil
		}},
		nats_service.StreamEndpoint{Path: "lazy", Upload: func(req *nats_service.StreamRequest, body io.Reader) *nats_service.NatsServiceError {
			buf := make([]byte, 10)
			_, _ = body.Read(buf) // reads a little, then claims success
			return nil
		}},
		nats_service.StreamEndpoint{Path: "fails", Upload: func(req *nats_service.StreamRequest, body io.Reader) *nats_service.NatsServiceError {
			buf := make([]byte, 100<<10)
			_, _ = io.ReadFull(body, buf)
			e := nats_service.NewServerError("disk full", 5007, nil)
			return &e
		}},
		nats_service.StreamEndpoint{Path: "limited", MaxBytes: 1 << 20, Upload: hashUpload},
		nats_service.StreamEndpoint{Path: "notfound", Download: func(req *nats_service.StreamRequest, body io.Writer) *nats_service.NatsServiceError {
			return &nats_service.NatsServiceError{Status: 404, ErrorMessage: "file not found", ApiStatusCode: 4041}
		}},
		nats_service.StreamEndpoint{Path: "breaks", Download: func(req *nats_service.StreamRequest, body io.Writer) *nats_service.NatsServiceError {
			_, _ = io.Copy(body, newPRNG(1, 3<<20))
			e := nats_service.NewServerError("storage read failed", 5008, nil)
			return &e
		}},
		nats_service.StreamEndpoint{Path: "panics", Download: func(req *nats_service.StreamRequest, body io.Writer) *nats_service.NatsServiceError {
			panic("boom")
		}},
	)
	cl := streamClient(t, nc)
	ctx := context.Background()
	sub := func(p string) string { return common.StreamOpenSubject(base, p) }

	// Authorization stays in the handler; a rejected upload moves no bytes.
	_, svcErr, err := cl.Upload(ctx, sub("auth"), nats_service_client.Header{"X-Api-Key": {"bad"}}, newPRNG(1, 8<<20), nil)
	if err != nil || !isStatus(svcErr, 403) || svcErr.ApiStatusCode != 4031 {
		t.Fatalf("bad key: %v %+v", err, svcErr)
	}
	res, svcErr, err := cl.Upload(ctx, sub("auth"), nats_service_client.Header{"X-Api-Key": {"good"}}, newPRNG(1, 1<<20), nil)
	if err != nil || svcErr != nil || res.Bytes != 1<<20 || authBytes.Load() != 1<<20 {
		t.Fatalf("good key: %+v %v %v bytes=%d", res, svcErr, err, authBytes.Load())
	}

	_, svcErr, err = cl.Upload(ctx, sub("lazy"), nil, newPRNG(1, 2<<20), nil)
	if err != nil || !isStatus(svcErr, 500) {
		t.Fatalf("handler that skips the body: %v %+v", err, svcErr)
	}
	_, svcErr, err = cl.Upload(ctx, sub("fails"), nil, newPRNG(1, 4<<20), nil)
	if err != nil || !isStatus(svcErr, 500) || svcErr.ApiStatusCode != 5007 {
		t.Fatalf("handler failure mid-upload: %v %+v", err, svcErr)
	}
	_, svcErr, err = cl.Upload(ctx, sub("limited"), nil, newPRNG(1, 2<<20), &nats_service_client.StreamOptions{DeclaredSize: 2 << 20})
	if err != nil || !isStatus(svcErr, 413) {
		t.Fatalf("declared over limit: %v %+v", err, svcErr)
	}
	_, svcErr, err = cl.Upload(ctx, sub("limited"), nil, newPRNG(1, 2<<20), nil)
	if a, ok := asAbort(err); !ok || a.Status != 413 || svcErr != nil {
		t.Fatalf("undeclared over limit: %v %+v", err, svcErr)
	}
	_, svcErr, err = cl.Upload(ctx, sub("limited"), nil, newPRNG(1, 1000), &nats_service_client.StreamOptions{DeclaredSize: 999})
	if a, ok := asAbort(err); !ok || a.Status != 400 {
		t.Fatalf("declared size mismatch: %v %+v", err, svcErr)
	}

	_, svcErr, err = cl.Download(ctx, sub("notfound"), nil, newHashWriter(), nil)
	if err != nil || !isStatus(svcErr, 404) || svcErr.ApiStatusCode != 4041 {
		t.Fatalf("download rejected before writing: %v %+v", err, svcErr)
	}
	_, svcErr, err = cl.Download(ctx, sub("breaks"), nil, newHashWriter(), nil)
	if a, ok := asAbort(err); !ok || a.Status != 500 || a.ServiceError.ApiStatusCode != 5008 || svcErr != nil {
		t.Fatalf("download failing mid-stream: %v %+v", err, svcErr)
	}
	_, svcErr, err = cl.Download(ctx, sub("panics"), nil, newHashWriter(), nil)
	if err != nil || !isStatus(svcErr, 500) {
		t.Fatalf("panicking handler: %v %+v", err, svcErr)
	}
	_, svcErr, err = cl.Download(ctx, sub("missing"), nil, newHashWriter(), nil)
	if err != nil || !isStatus(svcErr, 404) {
		t.Fatalf("unknown stream path: %v %+v", err, svcErr)
	}
	_, svcErr, err = cl.Download(ctx, sub("auth"), nil, newHashWriter(), nil)
	if err != nil || !isStatus(svcErr, 400) {
		t.Fatalf("wrong direction: %v %+v", err, svcErr)
	}
	waitFor(t, "no active transfers", 5*time.Second, func() bool { return ns.ActiveStreamTransfers() == 0 })
}

func TestStreamConcurrentTransfers(t *testing.T) {
	nc := rawConn(t, natsURL())
	base := uniqueBase("streamconc")
	const size = 8 << 20
	ns := testService(t, base, natsURL(), &nats_service.StreamConfig{MaxConcurrentTransfers: 32},
		nats_service.StreamEndpoint{Path: "up", Upload: hashUpload},
		nats_service.StreamEndpoint{Path: "down", Download: prngDownload(size)},
	)
	cl := streamClient(t, nc)
	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for i := 0; i < 16; i++ {
		wg.Add(2)
		go func(seed int64) {
			defer wg.Done()
			res, svcErr, err := cl.Upload(context.Background(), common.StreamOpenSubject(base, "up"), nil, newPRNG(seed, size), nil)
			if err != nil || svcErr != nil || res.SHA256 != prngSHA(seed, size) {
				errs <- fmt.Errorf("upload %d: %v %v", seed, err, svcErr)
			}
		}(int64(i))
		go func(seed int64) {
			defer wg.Done()
			w := newHashWriter()
			b, _ := json.Marshal(seed)
			res, svcErr, err := cl.Download(context.Background(), common.StreamOpenSubject(base, "down"), nil, w, &nats_service_client.StreamOptions{Body: b})
			if err != nil || svcErr != nil || w.SHA() != prngSHA(seed, size) || res.Bytes != size {
				errs <- fmt.Errorf("download %d: %v %v", seed, err, svcErr)
			}
		}(int64(100 + i))
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	waitFor(t, "no active transfers", 5*time.Second, func() bool { return ns.ActiveStreamTransfers() == 0 })
}

func TestStreamBusyRejection(t *testing.T) {
	nc := rawConn(t, natsURL())
	base := uniqueBase("streambusy")
	release := make(chan struct{})
	started := make(chan struct{}, 4)
	testService(t, base, natsURL(), &nats_service.StreamConfig{MaxConcurrentTransfers: 2},
		nats_service.StreamEndpoint{Path: "hold", Upload: func(req *nats_service.StreamRequest, body io.Reader) *nats_service.NatsServiceError {
			buf := make([]byte, 1)
			_, _ = body.Read(buf) // commit
			started <- struct{}{}
			<-release
			_, _ = io.Copy(io.Discard, body)
			return nil
		}},
	)
	cl := streamClient(t, nc)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, svcErr, err := cl.Upload(context.Background(), common.StreamOpenSubject(base, "hold"), nil, newPRNG(1, 1<<20), nil); err != nil || svcErr != nil {
				t.Errorf("held upload: %v %v", err, svcErr)
			}
		}()
	}
	<-started
	<-started
	_, svcErr, err := cl.Upload(context.Background(), common.StreamOpenSubject(base, "hold"), nil, newPRNG(1, 10), nil)
	if err != nil || !isStatus(svcErr, 503) {
		t.Fatalf("third transfer: %v %+v, want 503", err, svcErr)
	}
	close(release)
	wg.Wait()

	stats := instanceStats(t, nc, base)
	if len(stats) != 1 || len(stats[0].Streams) != 1 || stats[0].Streams[0].BusyRejections != 1 {
		t.Fatalf("stats: %+v", stats)
	}
}

func TestStreamSlowReaders(t *testing.T) {
	nc := rawConn(t, natsURL())
	base := uniqueBase("streamslow")
	cfg := &nats_service.StreamConfig{ChunkSize: 64 * 1024, Window: 2, IdleTimeout: time.Second, HeartbeatInterval: 200 * time.Millisecond}
	testService(t, base, natsURL(), cfg,
		nats_service.StreamEndpoint{Path: "slowup", Upload: func(req *nats_service.StreamRequest, body io.Reader) *nats_service.NatsServiceError {
			h := sha256.New()
			buf := make([]byte, 64*1024)
			for i := 0; ; i++ {
				n, err := body.Read(buf)
				h.Write(buf[:n])
				if err == io.EOF {
					break
				}
				if err != nil {
					e := nats_service.NewServerError("read", 500, err)
					return &e
				}
				if i < 3 {
					time.Sleep(1500 * time.Millisecond) // longer than the idle timeout
				}
			}
			req.ResponseBody = []byte(hex.EncodeToString(h.Sum(nil)))
			return nil
		}},
		nats_service.StreamEndpoint{Path: "down", Download: prngDownload(1 << 20)},
	)
	cl := streamClient(t, nc)
	opts := &nats_service_client.StreamOptions{IdleTimeout: time.Second, HeartbeatInterval: 200 * time.Millisecond, Window: 2, MaxChunkSize: 64 * 1024}

	res, svcErr, err := cl.Upload(context.Background(), common.StreamOpenSubject(base, "slowup"), nil, newPRNG(3, 1<<20), opts)
	if err != nil || svcErr != nil || string(res.Body) != prngSHA(3, 1<<20) {
		t.Fatalf("slow service reader: %v %v", err, svcErr)
	}
	w := newHashWriter()
	w.delay, w.every = 1500*time.Millisecond, 256*1024
	res, svcErr, err = cl.Download(context.Background(), common.StreamOpenSubject(base, "down"), nil, w, opts)
	if err != nil || svcErr != nil || w.SHA() != prngSHA(1, 1<<20) {
		t.Fatalf("slow client writer: %v %v", err, svcErr)
	}
}

func TestStreamCancellation(t *testing.T) {
	nc := rawConn(t, natsURL())
	base := uniqueBase("streamcancel")
	handlerErr := make(chan error, 2)
	ns := testService(t, base, natsURL(), &nats_service.StreamConfig{},
		nats_service.StreamEndpoint{Path: "up", Upload: func(req *nats_service.StreamRequest, body io.Reader) *nats_service.NatsServiceError {
			_, err := io.Copy(io.Discard, body)
			handlerErr <- err
			if req.Context().Err() == nil {
				handlerErr <- errors.New("handler context not cancelled")
			}
			e := nats_service.NewServerError("aborted", 500, err)
			return &e
		}},
		nats_service.StreamEndpoint{Path: "down", Download: func(req *nats_service.StreamRequest, body io.Writer) *nats_service.NatsServiceError {
			_, err := io.Copy(body, newPRNG(1, 1<<40)) // effectively endless
			handlerErr <- err
			e := nats_service.NewServerError("aborted", 500, err)
			return &e
		}},
	)
	cl := streamClient(t, nc)

	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(300 * time.Millisecond); cancel() }()
	_, _, err := cl.Upload(ctx, common.StreamOpenSubject(base, "up"), nil, newPRNG(1, 1<<40), nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("upload cancel: %v", err)
	}
	if herr := <-handlerErr; !errors.Is(herr, common.ErrStreamAborted) {
		t.Fatalf("upload handler saw %v, want ErrStreamAborted", herr)
	}

	ctx, cancel = context.WithCancel(context.Background())
	go func() { time.Sleep(300 * time.Millisecond); cancel() }()
	_, _, err = cl.Download(ctx, common.StreamOpenSubject(base, "down"), nil, io.Discard, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("download cancel: %v", err)
	}
	if herr := <-handlerErr; !errors.Is(herr, common.ErrStreamAborted) {
		t.Fatalf("download handler saw %v, want ErrStreamAborted", herr)
	}
	waitFor(t, "no active transfers", 5*time.Second, func() bool { return ns.ActiveStreamTransfers() == 0 })
	select {
	case e := <-handlerErr:
		t.Fatal(e)
	default:
	}
	stats := instanceStats(t, nc, base)
	var cancelled int64
	for _, s := range stats[0].Streams {
		cancelled += s.Cancelled
	}
	if cancelled != 2 {
		t.Fatalf("cancelled counter %d, want 2", cancelled)
	}
}

func TestStreamShutdownAbortsTransfers(t *testing.T) {
	nc := rawConn(t, natsURL())
	base := uniqueBase("streamshut")
	ns, err := nats_service.NewLowLevelDebug(base, queueName(), natsURL(), "", "", 2048, 300*1024, false)
	if err != nil {
		t.Skip(err)
	}
	_ = ns.EnableStreaming(nats_service.StreamConfig{})
	_ = ns.AddStreamEndpoint(nats_service.StreamEndpoint{Path: "down", Download: func(req *nats_service.StreamRequest, body io.Writer) *nats_service.NatsServiceError {
		_, err := io.Copy(body, newPRNG(1, 1<<40))
		e := nats_service.NewServerError("stopped", 500, err)
		return &e
	}})
	if err := ns.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { time.Sleep(300 * time.Millisecond); _ = ns.Shutdown() }()
	_, svcErr, err := streamClient(t, nc).Download(context.Background(), common.StreamOpenSubject(base, "down"), nil, io.Discard, nil)
	if a, ok := asAbort(err); !ok || a.Status != 503 || svcErr != nil {
		t.Fatalf("shutdown: %v %+v", err, svcErr)
	}
	waitFor(t, "no active transfers", 5*time.Second, func() bool { return ns.ActiveStreamTransfers() == 0 })
}

func TestStreamDrain(t *testing.T) {
	nc := rawConn(t, natsURL())
	base := uniqueBase("streamdrain")
	ns := testService(t, base, natsURL(), &nats_service.StreamConfig{},
		nats_service.StreamEndpoint{Path: "down", Download: prngDownload(16 << 20)})
	cl := streamClient(t, nc)
	done := make(chan error, 1)
	go func() {
		w := newHashWriter()
		w.delay, w.every = 50*time.Millisecond, 1<<20
		_, svcErr, err := cl.Download(context.Background(), common.StreamOpenSubject(base, "down"), nil, w, nil)
		if svcErr != nil {
			err = fmt.Errorf("%+v", svcErr)
		}
		done <- err
	}()
	waitFor(t, "transfer started", 5*time.Second, func() bool { return ns.ActiveStreamTransfers() == 1 })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := ns.DrainStreams(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("in-flight transfer during drain: %v", err)
	}
	// New opens are no longer served by this (only) instance.
	_, _, err := cl.Download(context.Background(), common.StreamOpenSubject(base, "down"), nil, io.Discard, &nats_service_client.StreamOptions{OpenTimeout: time.Second})
	if !errors.Is(err, common.ErrStreamNotSupported) {
		t.Fatalf("open after drain: %v", err)
	}
}

func TestStreamDiscoveryAndStats(t *testing.T) {
	nc := rawConn(t, natsURL())
	base := uniqueBase("streamdisc")
	ns := testService(t, base, natsURL(), &nats_service.StreamConfig{},
		nats_service.StreamEndpoint{Path: "files.upload", Description: "Upload a file", MaxBytes: 1 << 30,
			Headers:  []nats_service.HeaderDoc{{Name: "X-Api-Key", Required: true}},
			Response: &nats_service.ResponseDoc{ContentType: "application/json"}, Upload: hashUpload},
		nats_service.StreamEndpoint{Path: "files.download", Description: "Download a file", Download: prngDownload(1 << 20)},
	)
	ns.SetDescription("stream test")
	cl := streamClient(t, nc)

	// _discovery.all: legacy fields plus capabilities.
	inbox := nats.NewInbox()
	sub, _ := nc.SubscribeSync(inbox)
	_ = nc.PublishRequest(nats_service.DiscoverySubject, inbox, nil)
	var info nats_service.ServiceInfoWithCapabilities
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && info.ServiceName != base {
		m, err := sub.NextMsg(time.Until(deadline))
		if err != nil {
			break
		}
		info = nats_service.ServiceInfoWithCapabilities{}
		_ = json.Unmarshal(m.Data, &info)
	}
	if info.ServiceName != base || len(info.Capabilities) != 1 || info.Capabilities[0] != nats_service.StreamCapabilityV1 || info.ApiDocsSubject != base+"._api_docs" {
		t.Fatalf("discovery: %+v", info)
	}

	// _api_docs: streams listed separately from endpoints.
	resp, _, err := cl.DoRequest("", base+"._api_docs", nil, nil, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var docs nats_service.ApiDocsWithStreams
	if err := json.Unmarshal(resp.Data, &docs); err != nil {
		t.Fatal(err)
	}
	if len(docs.Endpoints) != 1 || docs.Endpoints[0].Path != "ping" {
		t.Fatalf("endpoints must only list request/reply endpoints: %+v", docs.Endpoints)
	}
	if len(docs.Streams) != 2 || docs.Streams[0].OpenSubject != common.StreamOpenSubject(base, "files.upload") ||
		docs.Streams[0].Direction != "upload" || docs.Streams[0].Protocol != nats_service.StreamProtocolV1 ||
		docs.Streams[0].MaxBytes != 1<<30 || docs.Streams[0].ChunkSize != nats_service.DefaultStreamChunkSize ||
		docs.Streams[1].Direction != "download" {
		t.Fatalf("streams: %+v", docs.Streams)
	}
	found, err := cl.GetStreamEndpoints(base, 2*time.Second)
	if err != nil || len(found) != 2 {
		t.Fatalf("GetStreamEndpoints: %v %v", found, err)
	}

	// Use the documented subject, then read stats.
	if _, svcErr, err := cl.Download(context.Background(), found[1].OpenSubject, nil, io.Discard, nil); err != nil || svcErr != nil {
		t.Fatal(err, svcErr)
	}
	// The client completes when the final frame verifies; the service records the transfer once it receives the
	// final ack (docs/streaming.md, rule 7), so its stats can lag the client's return briefly.
	var stats []nats_service.InstanceStatsWithStreams
	var epStat *nats_service.EndpointStatsSnapshot
	deadline = time.Now().Add(5 * time.Second)
	for {
		stats = instanceStats(t, nc, base)
		if len(stats) != 1 {
			t.Fatalf("stats instances: %d", len(stats))
		}
		epStat = nil
		for i := range stats[0].Endpoints {
			if stats[0].Endpoints[i].Subject == found[1].OpenSubject {
				epStat = &stats[0].Endpoints[i]
			}
		}
		if (epStat != nil && epStat.Success == 1) || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if epStat == nil || epStat.Success != 1 {
		t.Fatalf("stream endpoint missing from stats endpoints: %+v", stats[0].Endpoints)
	}
	var down nats_service.StreamStatsSnapshot
	for _, s := range stats[0].Streams {
		if s.Direction == "download" {
			down = s
		}
	}
	if down.Bytes != 1<<20 || down.Active != 0 {
		t.Fatalf("stream counters: %+v", stats[0].Streams)
	}
}

func instanceStats(t *testing.T, nc *nats.Conn, base string) []nats_service.InstanceStatsWithStreams {
	t.Helper()
	inbox := nats.NewInbox()
	sub, err := nc.SubscribeSync(inbox)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	_ = nc.PublishRequest(base+"."+nats_service.StatsSubjectSuffix, inbox, nil)
	var out []nats_service.InstanceStatsWithStreams
	for {
		m, err := sub.NextMsg(500 * time.Millisecond)
		if err != nil {
			return out
		}
		var s nats_service.InstanceStatsWithStreams
		if err := json.Unmarshal(m.Data, &s); err != nil {
			t.Fatal(err)
		}
		// The routed "<base>.>" queue subscription also answers _stats with a
		// 404 (existing behaviour); keep only real instance replies.
		if s.InstanceId == "" {
			continue
		}
		out = append(out, s)
	}
}

func TestStreamMultipleInstances(t *testing.T) {
	nc := rawConn(t, natsURL())
	base := uniqueBase("streammulti")
	const size = 4 << 20
	// Capacity is not under test here: 48 transfers may all land on one instance.
	cfg := &nats_service.StreamConfig{MaxConcurrentTransfers: 64}
	a := testService(t, base, natsURL(), cfg,
		nats_service.StreamEndpoint{Path: "up", Upload: hashUpload},
		nats_service.StreamEndpoint{Path: "down", Download: prngDownload(size)})
	b := testService(t, base, natsURL(), cfg,
		nats_service.StreamEndpoint{Path: "up", Upload: hashUpload},
		nats_service.StreamEndpoint{Path: "down", Download: prngDownload(size)})
	cl := streamClient(t, nc)
	var wg sync.WaitGroup
	var failures atomic.Int64
	for i := 0; i < 24; i++ {
		wg.Add(2)
		go func(seed int64) {
			defer wg.Done()
			res, svcErr, err := cl.Upload(context.Background(), common.StreamOpenSubject(base, "up"), nil, newPRNG(seed, size), nil)
			if err != nil || svcErr != nil || res.SHA256 != prngSHA(seed, size) {
				failures.Add(1)
				t.Errorf("upload %d: %v %v", seed, err, svcErr)
			}
		}(int64(i))
		go func(seed int64) {
			defer wg.Done()
			w := newHashWriter()
			body, _ := json.Marshal(seed)
			_, svcErr, err := cl.Download(context.Background(), common.StreamOpenSubject(base, "down"), nil, w, &nats_service_client.StreamOptions{Body: body})
			if err != nil || svcErr != nil || w.SHA() != prngSHA(seed, size) {
				failures.Add(1)
				t.Errorf("download %d: %v %v", seed, err, svcErr)
			}
		}(int64(1000 + i))
	}
	wg.Wait()
	stats := instanceStats(t, nc, base)
	if len(stats) != 2 {
		t.Fatalf("want 2 instances in stats, got %d", len(stats))
	}
	perInstance := map[string]int64{}
	for _, s := range stats {
		for _, ep := range s.Endpoints {
			if strings.Contains(ep.Subject, "_.stream.v1.open.") {
				perInstance[s.InstanceId] += ep.Success
			}
		}
	}
	var total int64
	for id, n := range perInstance {
		if n == 0 {
			t.Errorf("instance %s served no transfer", id)
		}
		total += n
	}
	if total != 48 || failures.Load() != 0 {
		t.Fatalf("transfers per instance %v (total %d), failures %d", perInstance, total, failures.Load())
	}
	t.Logf("48 transfers split across instances: %v", perInstance)
	if a.ActiveStreamTransfers()+b.ActiveStreamTransfers() != 0 {
		t.Fatal("active transfers left")
	}
}

func TestStreamLostConnection(t *testing.T) {
	proxy := newTCPProxy(t, natsURL())
	base := uniqueBase("streamlost")
	cfg := &nats_service.StreamConfig{IdleTimeout: 2 * time.Second, HeartbeatInterval: 300 * time.Millisecond}
	ns := testService(t, base, natsURL(), cfg,
		nats_service.StreamEndpoint{Path: "up", Upload: hashUpload},
		nats_service.StreamEndpoint{Path: "down", Download: prngDownload(1 << 40)})
	opts := &nats_service_client.StreamOptions{IdleTimeout: 2 * time.Second, HeartbeatInterval: 300 * time.Millisecond}

	for _, dir := range []string{"up", "down"} {
		clientNC := rawConn(t, proxy.URL())
		cl := streamClient(t, clientNC)
		go func() {
			time.Sleep(500 * time.Millisecond)
			proxy.setPaused(true) // the client cannot reconnect
			proxy.cut()
		}()
		start := time.Now()
		var err error
		var svcErr *nats_service.NatsServiceError
		if dir == "up" {
			_, svcErr, err = cl.Upload(context.Background(), common.StreamOpenSubject(base, "up"), nil, newPRNG(1, 1<<40), opts)
		} else {
			_, svcErr, err = cl.Download(context.Background(), common.StreamOpenSubject(base, "down"), nil, io.Discard, opts)
		}
		if err == nil || svcErr != nil {
			t.Fatalf("%s after connection loss: err=%v svcErr=%v", dir, err, svcErr)
		}
		if !errors.Is(err, common.ErrStreamIdleTimeout) {
			t.Fatalf("%s: got %v, want ErrStreamIdleTimeout", dir, err)
		}
		t.Logf("%s failed after %s: %v", dir, time.Since(start).Round(time.Millisecond), err)
		waitFor(t, "service released the transfer", 5*time.Second, func() bool { return ns.ActiveStreamTransfers() == 0 })
		proxy.setPaused(false)
	}
	stats := instanceStats(t, rawConn(t, natsURL()), base)
	var idle int64
	for _, s := range stats[0].Streams {
		idle += s.IdleTimeouts
	}
	if idle != 2 {
		t.Fatalf("idle timeouts on the service: %d, want 2", idle)
	}
}

func TestStreamBriefDisconnectNeverCorrupts(t *testing.T) {
	proxy := newTCPProxy(t, natsURL())
	base := uniqueBase("streamblip")
	const size = 32 << 20
	ns := testService(t, base, natsURL(), &nats_service.StreamConfig{IdleTimeout: 3 * time.Second, HeartbeatInterval: 300 * time.Millisecond},
		nats_service.StreamEndpoint{Path: "up", Upload: hashUpload},
		nats_service.StreamEndpoint{Path: "down", Download: prngDownload(size)})
	clientNC := rawConn(t, proxy.URL())
	cl := streamClient(t, clientNC)
	opts := &nats_service_client.StreamOptions{IdleTimeout: 3 * time.Second, HeartbeatInterval: 300 * time.Millisecond}
	outcomes := map[string]int{}
	for i := 0; i < 6; i++ {
		go func() { time.Sleep(time.Duration(100+50*i) * time.Millisecond); proxy.cut() }()
		w := newHashWriter()
		var err error
		var svcErr *nats_service.NatsServiceError
		var res *nats_service_client.StreamResult
		if i%2 == 0 {
			res, svcErr, err = cl.Upload(context.Background(), common.StreamOpenSubject(base, "up"), nil, newPRNG(int64(i), size), opts)
			if err == nil && svcErr == nil && res.SHA256 != prngSHA(int64(i), size) {
				t.Fatalf("upload %d reported success with wrong data", i)
			}
		} else {
			body, _ := json.Marshal(int64(i))
			res, svcErr, err = cl.Download(context.Background(), common.StreamOpenSubject(base, "down"), nil, w, &nats_service_client.StreamOptions{Body: body, IdleTimeout: 3 * time.Second, HeartbeatInterval: 300 * time.Millisecond})
			if err == nil && svcErr == nil && w.SHA() != prngSHA(int64(i), size) {
				t.Fatalf("download %d reported success with wrong data", i)
			}
		}
		switch {
		case err == nil && svcErr == nil:
			outcomes["verified success"]++
		case svcErr != nil:
			outcomes[fmt.Sprintf("service error %d", svcErr.Status)]++
		default:
			outcomes[shortErr(err)]++
		}
		waitFor(t, "service released the transfer", 6*time.Second, func() bool { return ns.ActiveStreamTransfers() == 0 })
		waitFor(t, "client reconnected", 6*time.Second, clientNC.IsConnected)
	}
	t.Logf("outcomes across 6 transfers with a connection cut: %v", outcomes)
}

func shortErr(err error) string {
	for _, e := range []error{common.ErrStreamProtocol, common.ErrStreamIdleTimeout, common.ErrStreamAborted, common.ErrStreamChecksum, nats.ErrTimeout, nats.ErrConnectionClosed} {
		if errors.Is(err, e) {
			return e.Error()
		}
	}
	return err.Error()
}
