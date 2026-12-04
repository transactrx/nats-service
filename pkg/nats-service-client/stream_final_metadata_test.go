package nats_service_client_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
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

// Final metadata: the opt-in extension of stream protocol v1 that delivers application headers after a download's
// last byte (docs/streaming.md, "Final metadata").

func prngMD5(seed, size int64) string {
	h := md5.New()
	_, _ = io.Copy(h, newPRNG(seed, size))
	return hex.EncodeToString(h.Sum(nil))
}

// md5Download writes size pseudo-random bytes, computing their MD5 while writing, and puts it in the final metadata
// when the transfer agreed to it; otherwise it says so in a response header (before the first byte). gate, when not
// nil, is waited on after the first MiB: the client must have received bytes before the handler goes on.
func md5Download(size int64, agreed *atomic.Int64, gate <-chan struct{}) nats_service.DownloadHandlerFunc {
	return func(req *nats_service.StreamRequest, body io.Writer) *nats_service.NatsServiceError {
		if req.FinalMetadataAgreed() {
			agreed.Add(1)
		} else {
			req.ResponseHeader.Set("x-md5-delivery", "unavailable")
		}
		h := md5.New()
		w := io.MultiWriter(body, h)
		src := newPRNG(3, size)
		if _, err := io.CopyN(w, src, 1<<20); err != nil {
			e := nats_service.NewServerError("download failed", 5000, err)
			return &e
		}
		if gate != nil {
			select {
			case <-gate:
			case <-req.Context().Done():
				e := nats_service.NewServerError("cancelled", 5000, req.Context().Err())
				return &e
			}
		}
		if _, err := io.Copy(w, src); err != nil {
			e := nats_service.NewServerError("download failed", 5000, err)
			return &e
		}
		req.FinalHeader = nats.Header{}
		req.FinalHeader.Set("MD5_HEX", hex.EncodeToString(h.Sum(nil)))
		return nil
	}
}

func TestStreamFinalMetadata(t *testing.T) {
	nc := rawConn(t, natsURL())
	base := uniqueBase("streamfinal")
	const size = 8<<20 + 13
	var agreed, plainAgreed atomic.Int64
	gate := make(chan struct{})
	handlerErr := make(chan error, 4)
	testService(t, base, natsURL(), &nats_service.StreamConfig{},
		nats_service.StreamEndpoint{Path: "md5", FinalMetadata: true, Download: md5Download(size, &agreed, nil)},
		nats_service.StreamEndpoint{Path: "gated", FinalMetadata: true, Download: md5Download(size, &agreed, gate)},
		nats_service.StreamEndpoint{Path: "plain", Download: md5Download(size, &plainAgreed, nil)},
		nats_service.StreamEndpoint{Path: "big", FinalMetadata: true, Download: func(req *nats_service.StreamRequest, body io.Writer) *nats_service.NatsServiceError {
			_, _ = body.Write([]byte("abc"))
			req.FinalHeader = nats.Header{}
			req.FinalHeader.Set("x-large", strings.Repeat("v", common.MaxFinalMetadataBytes))
			return nil
		}},
		nats_service.StreamEndpoint{Path: "failafter", FinalMetadata: true, Download: func(req *nats_service.StreamRequest, body io.Writer) *nats_service.NatsServiceError {
			_, _ = io.CopyN(body, newPRNG(1, 1<<20), 1<<20)
			req.FinalHeader = nats.Header{}
			req.FinalHeader.Set("MD5_HEX", "must-never-arrive")
			e := nats_service.NewServerError("source failed after 1 MiB", 5000, errors.New("synthetic"))
			return &e
		}},
		nats_service.StreamEndpoint{Path: "endless", FinalMetadata: true, Download: func(req *nats_service.StreamRequest, body io.Writer) *nats_service.NatsServiceError {
			_, err := io.Copy(body, newPRNG(1, 1<<40))
			handlerErr <- err
			e := nats_service.NewServerError("aborted", 500, err)
			return &e
		}},
	)
	cl := streamClient(t, nc)
	want := prngMD5(3, size)
	withMeta := &nats_service_client.StreamOptions{FinalMetadata: true}

	// asked and agreed: every byte, then the MD5 computed while sending
	w := newHashWriter()
	res, se, err := cl.Download(context.Background(), common.StreamOpenSubject(base, "md5"), nil, w, withMeta)
	if err != nil || se != nil {
		t.Fatalf("download: %v %+v", err, se)
	}
	if !res.FinalMetadata || res.Trailer.Get("MD5_HEX") != want || res.Bytes != size || res.SHA256 != prngSHA(3, size) || w.N() != size {
		t.Fatalf("agreed: final %v trailer %v bytes %d sha %s", res.FinalMetadata, res.Trailer, res.Bytes, res.SHA256)
	}
	if res.Header.Get("x-md5-delivery") != "" || res.Header.Get(common.STREAM_FINAL_METADATA) != "" {
		t.Fatalf("accept headers: %v", res.Header)
	}

	// progressive: the client holds bytes before the handler has written past the first MiB
	var first sync.Once
	fw := &firstWriter{hashWriter: newHashWriter(), onFirst: func() { first.Do(func() { close(gate) }) }}
	res, se, err = cl.Download(context.Background(), common.StreamOpenSubject(base, "gated"), nil, fw, withMeta)
	if err != nil || se != nil || res.Trailer.Get("MD5_HEX") != want || fw.N() != size {
		t.Fatalf("gated download: %v %+v %v", err, se, res)
	}

	// not asked: the protocol v1 the client saw before (no trailer, handler told)
	before := agreed.Load()
	res, se, err = cl.Download(context.Background(), common.StreamOpenSubject(base, "md5"), nil, io.Discard, nil)
	if err != nil || se != nil || res.FinalMetadata || res.Trailer != nil || res.Header.Get("x-md5-delivery") != "unavailable" || agreed.Load() != before {
		t.Fatalf("not asked: %v %+v final %v trailer %v header %v", err, se, res.FinalMetadata, res.Trailer, res.Header)
	}

	// asked, endpoint without the extension: nothing agreed, nothing delivered, the download itself unchanged
	res, se, err = cl.Download(context.Background(), common.StreamOpenSubject(base, "plain"), nil, io.Discard, withMeta)
	if err != nil || se != nil || res.FinalMetadata || res.Trailer != nil || res.Bytes != size || plainAgreed.Load() != 0 {
		t.Fatalf("plain endpoint: %v %+v final %v trailer %v", err, se, res.FinalMetadata, res.Trailer)
	}

	// metadata over the limit: the transfer fails, never completes without it
	res, se, err = cl.Download(context.Background(), common.StreamOpenSubject(base, "big"), nil, io.Discard, withMeta)
	if err == nil || res != nil {
		t.Fatalf("oversized metadata completed: %v %+v %v", err, se, res)
	}
	if a, ok := asAbort(err); !ok || a.Status != 500 {
		t.Fatalf("oversized metadata: %v", err)
	}

	// handler failure after bytes: abort, no trailer
	res, se, err = cl.Download(context.Background(), common.StreamOpenSubject(base, "failafter"), nil, io.Discard, withMeta)
	if err == nil || res != nil {
		t.Fatalf("failed handler completed: %v %+v %v", err, se, res)
	}

	// cancellation: prompt, the handler's writes fail, the transfer is released
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(300 * time.Millisecond); cancel() }()
	t0 := time.Now()
	res, _, err = cl.Download(ctx, common.StreamOpenSubject(base, "endless"), nil, io.Discard, withMeta)
	if !errors.Is(err, context.Canceled) || res != nil {
		t.Fatalf("cancel: %v %v", err, res)
	}
	select {
	case herr := <-handlerErr:
		if !errors.Is(herr, common.ErrStreamAborted) {
			t.Fatalf("handler saw %v", herr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler not stopped within 5 s of the cancellation")
	}
	t.Logf("cancellation returned after %v", time.Since(t0).Round(time.Millisecond))
}

type firstWriter struct {
	*hashWriter
	onFirst func()
}

func (f *firstWriter) Write(p []byte) (int, error) {
	n, err := f.hashWriter.Write(p)
	f.onFirst()
	return n, err
}

func TestStreamFinalMetadataUploadRefused(t *testing.T) {
	ns, err := nats_service.NewLowLevelDebug(uniqueBase("streamfinalup"), queueName(), natsURL(), "", "", 2048, 300*1024, false)
	if err != nil {
		t.Skipf("NATS not available: %v", err)
	}
	defer func() { _ = ns.Shutdown() }()
	if err := ns.EnableStreaming(nats_service.StreamConfig{}); err != nil {
		t.Fatal(err)
	}
	err = ns.AddStreamEndpoint(nats_service.StreamEndpoint{Path: "up", FinalMetadata: true, Upload: hashUpload})
	if !errors.Is(err, nats_service.ConfigError) {
		t.Fatalf("FinalMetadata on an upload endpoint: %v", err)
	}
}

// TestStreamFinalMetadataWire drives the protocol by hand: without the open's flag the accept and the final frame
// carry nothing new; with it, the accept says so and the final frame carries the metadata.
func TestStreamFinalMetadataWire(t *testing.T) {
	nc := rawConn(t, natsURL())
	base := uniqueBase("streamfinalwire")
	var agreed atomic.Int64
	testService(t, base, natsURL(), &nats_service.StreamConfig{},
		nats_service.StreamEndpoint{Path: "md5", FinalMetadata: true, Download: md5Download(3<<20, &agreed, nil)})
	for _, ask := range []bool{false, true} {
		h := nats.Header{}
		h.Set(common.STREAM_DIRECTION, common.STREAM_DOWNLOAD)
		h.Set(common.STREAM_WINDOW, "8")
		h.Set(common.STREAM_CHUNK_SIZE, "65536")
		if ask {
			h.Set(common.STREAM_FINAL_METADATA, "1")
		}
		p, accept := openRaw(t, nc, common.StreamOpenSubject(base, "md5"), h)
		if p.accept == nil {
			t.Fatalf("no accept: %v", accept.Header)
		}
		if got := accept.Header.Get(common.STREAM_FINAL_METADATA); (got == "1") != ask {
			t.Fatalf("asked %v: accept %s = %q", ask, common.STREAM_FINAL_METADATA, got)
		}
		var final *nats.Msg
		for final == nil {
			m, err := p.frames.NextMsg(5 * time.Second)
			if err != nil {
				t.Fatalf("asked %v: %v", ask, err)
			}
			if m.Header.Get(common.STREAM_OP) != common.STREAM_OP_DATA {
				continue
			}
			ack := nats.Header{}
			ack.Set(common.STREAM_ACK, m.Header.Get(common.STREAM_SEQ))
			ack.Set(common.STREAM_WINDOW, "8")
			p.send(common.STREAM_OP_ACK, ack, nil)
			if m.Header.Get(common.STREAM_EOF) == "true" {
				final = m
			}
		}
		var app []string
		for k := range final.Header {
			if common.FinalMetadataHeader(k) {
				app = append(app, k)
			}
		}
		if ask && (len(app) != 1 || final.Header.Get("MD5_HEX") != prngMD5(3, 3<<20)) {
			t.Fatalf("asked: final frame headers %v", final.Header)
		}
		if !ask && len(app) != 0 {
			t.Fatalf("not asked: final frame carries application headers %v", app)
		}
	}
}

// TestStreamFinalMetadataNeedsVerifiedStream: a final frame whose SHA-256 does not match fails the download; its
// metadata is never returned.
func TestStreamFinalMetadataNeedsVerifiedStream(t *testing.T) {
	nc := rawConn(t, natsURL())
	subject := common.StreamOpenSubject(uniqueBase("streamfinalforged"), "dl")
	sub, err := nc.Subscribe(subject, func(open *nats.Msg) {
		acc := &nats.Msg{Header: nats.Header{}}
		for k, v := range map[string]string{common.STATUS: "200", common.STREAM_VERSION: "1", common.STREAM_OP: common.STREAM_OP_ACCEPT,
			common.STREAM_ID: "forged", common.STREAM_DIRECTION: common.STREAM_DOWNLOAD, common.STREAM_SUBJECT: nats.NewInbox(),
			common.STREAM_WINDOW: "8", common.STREAM_CHUNK_SIZE: "65536", common.STREAM_FINAL_METADATA: "1"} {
			acc.Header.Set(k, v)
		}
		_ = open.RespondMsg(acc)
		f := &nats.Msg{Subject: open.Header.Get(common.STREAM_SUBJECT), Header: nats.Header{}, Data: []byte("abc")}
		for k, v := range map[string]string{common.STREAM_VERSION: "1", common.STREAM_OP: common.STREAM_OP_DATA, common.STREAM_ID: "forged",
			common.STREAM_SEQ: "1", common.STREAM_EOF: "true", common.STREAM_BYTES: "3", common.STREAM_SHA256: strings.Repeat("0", 64),
			"MD5_HEX": "900150983cd24fb0d6963f7d28e17f72"} {
			f.Header.Set(k, v)
		}
		_ = nc.PublishMsg(f)
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	res, se, err := streamClient(t, nc).Download(context.Background(), subject, nil, io.Discard, &nats_service_client.StreamOptions{FinalMetadata: true})
	if res != nil || se != nil || !errors.Is(err, common.ErrStreamChecksum) {
		t.Fatalf("forged final frame: %v %+v %v", res, se, err)
	}
}

func TestStreamFinalMetadataDiscovery(t *testing.T) {
	nc := rawConn(t, natsURL())
	var n atomic.Int64
	withBase, withoutBase := uniqueBase("streamfinaldocs"), uniqueBase("streamplaindocs")
	testService(t, withBase, natsURL(), &nats_service.StreamConfig{},
		nats_service.StreamEndpoint{Path: "md5", FinalMetadata: true, Download: md5Download(1, &n, nil)},
		nats_service.StreamEndpoint{Path: "up", Upload: hashUpload})
	testService(t, withoutBase, natsURL(), &nats_service.StreamConfig{},
		nats_service.StreamEndpoint{Path: "dl", Download: prngDownload(1)})
	cl := streamClient(t, nc)
	docs, err := cl.GetStreamEndpoints(withBase, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, d := range docs {
		got[d.Path] = d.FinalMetadata
	}
	if !got["md5"] || got["up"] || len(got) != 2 {
		t.Fatalf("docs finalMetadata: %v", got)
	}
	raw, err := nc.Request(withoutBase+"."+nats_service.ApiDocsSubjectSuffix, nil, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(gunzipIfNeeded(t, raw)), "finalMetadata") {
		t.Fatal("a service without the extension documents finalMetadata")
	}
	caps := func(base string) []string {
		inbox := nats.NewInbox()
		s, _ := nc.SubscribeSync(inbox)
		defer s.Unsubscribe()
		_ = nc.PublishRequest("_discovery.all", inbox, nil)
		deadline := time.Now().Add(3 * time.Second)
		for {
			m, err := s.NextMsg(time.Until(deadline))
			if err != nil {
				t.Fatalf("no discovery reply from %s", base)
			}
			var info nats_service.ServiceInfoWithCapabilities
			if json.Unmarshal(m.Data, &info) == nil && info.SubjectPrefix == base {
				return info.Capabilities
			}
		}
	}
	if c := caps(withBase); strings.Join(c, ",") != nats_service.StreamCapabilityV1+","+nats_service.StreamCapabilityFinalMetadata {
		t.Fatalf("capabilities with the extension: %v", c)
	}
	if c := caps(withoutBase); strings.Join(c, ",") != nats_service.StreamCapabilityV1 {
		t.Fatalf("capabilities without it: %v", c)
	}
}

func gunzipIfNeeded(t *testing.T, m *nats.Msg) []byte {
	t.Helper()
	if m.Header.Get(common.COMPRESSED_HEADER) != common.GZIP_COMPRESSION_TYPE {
		return m.Data
	}
	zr, err := gzip.NewReader(bytes.NewReader(m.Data))
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(zr)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
