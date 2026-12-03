package nats_service_client_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	nats_service "github.com/transactrx/nats-service/pkg/nats-service"
	common "github.com/transactrx/nats-service/pkg/nats-service-common"
)

// rawPeer drives the protocol by hand to send malformed frames.
type rawPeer struct {
	t      *testing.T
	nc     *nats.Conn
	inbox  string
	frames *nats.Subscription
	accept *nats.Msg
}

func openRaw(t *testing.T, nc *nats.Conn, subject string, h nats.Header) (*rawPeer, *nats.Msg) {
	t.Helper()
	p := &rawPeer{t: t, nc: nc, inbox: nats.NewInbox()}
	var err error
	if p.frames, err = nc.SubscribeSync(p.inbox); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.frames.Unsubscribe() })
	m := &nats.Msg{Subject: subject, Header: nats.Header{}}
	m.Header.Set(common.STREAM_VERSION, "1")
	m.Header.Set(common.STREAM_OP, common.STREAM_OP_OPEN)
	m.Header.Set(common.STREAM_SUBJECT, p.inbox)
	for k, v := range h {
		m.Header[k] = v
	}
	for k, v := range h {
		if len(v) == 1 && v[0] == "" {
			m.Header.Del(k)
		}
	}
	reply, err := nc.RequestMsg(m, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if reply.Header.Get(common.STREAM_OP) == common.STREAM_OP_ACCEPT {
		p.accept = reply
	}
	return p, reply
}

func (p *rawPeer) send(op string, h nats.Header, data []byte) {
	m := &nats.Msg{Subject: p.accept.Header.Get(common.STREAM_SUBJECT), Header: nats.Header{}, Data: data}
	m.Header.Set(common.STREAM_VERSION, "1")
	m.Header.Set(common.STREAM_OP, op)
	m.Header.Set(common.STREAM_ID, p.accept.Header.Get(common.STREAM_ID))
	for k, v := range h {
		m.Header[k] = v
	}
	if err := p.nc.PublishMsg(m); err != nil {
		p.t.Fatal(err)
	}
}

func (p *rawPeer) data(seq int, payload []byte, extra ...string) {
	h := nats.Header{}
	h.Set(common.STREAM_SEQ, strconv.Itoa(seq))
	for i := 0; i+1 < len(extra); i += 2 {
		h.Set(extra[i], extra[i+1])
	}
	p.send(common.STREAM_OP_DATA, h, payload)
}

// waitAbort returns the first abort or result frame (skipping acks and pings).
func (p *rawPeer) waitTerminal(d time.Duration) *nats.Msg {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		m, err := p.frames.NextMsg(time.Until(deadline))
		if err != nil {
			break
		}
		switch m.Header.Get(common.STREAM_OP) {
		case common.STREAM_OP_ABORT, common.STREAM_OP_RESULT:
			return m
		}
	}
	p.t.Fatalf("no abort/result frame within %s", d)
	return nil
}

func TestStreamMalformedOpen(t *testing.T) {
	nc := rawConn(t, natsURL())
	base := uniqueBase("streambadopen")
	testService(t, base, natsURL(), &nats_service.StreamConfig{},
		nats_service.StreamEndpoint{Path: "up", MaxBytes: 100, Upload: hashUpload},
		nats_service.StreamEndpoint{Path: "down", Download: prngDownload(10)})
	up, down := common.StreamOpenSubject(base, "up"), common.StreamOpenSubject(base, "down")
	cases := []struct {
		name    string
		subject string
		h       nats.Header
		status  string
	}{
		{"missing version", up, nats.Header{common.STREAM_VERSION: {""}, common.STREAM_DIRECTION: {"upload"}}, "400"},
		{"future version", up, nats.Header{common.STREAM_VERSION: {"2"}, common.STREAM_DIRECTION: {"upload"}}, "400"},
		{"wrong op", up, nats.Header{common.STREAM_OP: {"data"}, common.STREAM_DIRECTION: {"upload"}}, "400"},
		{"unknown path", common.StreamOpenSubject(base, "nope"), nats.Header{common.STREAM_DIRECTION: {"upload"}}, "404"},
		{"wrong direction", up, nats.Header{common.STREAM_DIRECTION: {"download"}}, "400"},
		{"missing subject", up, nats.Header{common.STREAM_DIRECTION: {"upload"}, common.STREAM_SUBJECT: {""}}, "400"},
		{"wildcard subject", up, nats.Header{common.STREAM_DIRECTION: {"upload"}, common.STREAM_SUBJECT: {"evil.>"}}, "400"},
		{"bad size", up, nats.Header{common.STREAM_DIRECTION: {"upload"}, common.STREAM_SIZE: {"-5"}}, "400"},
		{"size over limit", up, nats.Header{common.STREAM_DIRECTION: {"upload"}, common.STREAM_SIZE: {"101"}}, "413"},
		{"bad window", down, nats.Header{common.STREAM_DIRECTION: {"download"}, common.STREAM_WINDOW: {"0"}}, "400"},
		{"tiny chunk", down, nats.Header{common.STREAM_DIRECTION: {"download"}, common.STREAM_CHUNK_SIZE: {"10"}}, "400"},
	}
	for _, c := range cases {
		_, reply := openRaw(t, nc, c.subject, c.h)
		var e nats_service.NatsServiceError
		if reply.Header.Get("status") != c.status || json.Unmarshal(reply.Data, &e) != nil || strconv.Itoa(e.Status) != c.status {
			t.Errorf("%s: status %q body %s, want %s", c.name, reply.Header.Get("status"), reply.Data, c.status)
		}
	}

	// A legacy request/reply client calling a stream subject gets an ordinary error.
	resp, svcErr, err := streamClient(t, nc).DoRequest("", up, nil, []byte("hello"), 2*time.Second)
	if err != nil || resp != nil || !isStatus(svcErr, 400) {
		t.Fatalf("legacy DoRequest on a stream subject: %v %+v %v", resp, svcErr, err)
	}
}

func TestStreamMalformedFrames(t *testing.T) {
	nc := rawConn(t, natsURL())
	base := uniqueBase("streambadframe")
	handlerErrs := make(chan error, 16)
	ns := testService(t, base, natsURL(), &nats_service.StreamConfig{ChunkSize: 4096, Window: 2, IdleTimeout: 2 * time.Second, HeartbeatInterval: 200 * time.Millisecond},
		nats_service.StreamEndpoint{Path: "up", Upload: func(req *nats_service.StreamRequest, body io.Reader) *nats_service.NatsServiceError {
			_, err := io.Copy(io.Discard, body)
			handlerErrs <- err
			if err != nil {
				e := nats_service.NewServerError("upload failed", 500, err)
				return &e
			}
			return nil
		}},
		nats_service.StreamEndpoint{Path: "stall", Upload: func(req *nats_service.StreamRequest, body io.Reader) *nats_service.NatsServiceError {
			b := make([]byte, 1)
			_, _ = body.Read(b) // commit, then stop reading
			<-req.Context().Done()
			handlerErrs <- errors.New("stalled handler released")
			return nil
		}},
		nats_service.StreamEndpoint{Path: "down", Download: prngDownload(64 * 1024)},
	)
	up := common.StreamOpenSubject(base, "up")
	uploadHeaders := nats.Header{common.STREAM_DIRECTION: {"upload"}}
	sum := func(b []byte) string { s := sha256.Sum256(b); return hex.EncodeToString(s[:]) }

	expectAbort := func(name string, p *rawPeer, status string, want error) {
		t.Helper()
		m := p.waitTerminal(5 * time.Second)
		if m.Header.Get(common.STREAM_OP) != common.STREAM_OP_ABORT || m.Header.Get("status") != status {
			t.Errorf("%s: got op %q status %q body %s, want abort %s", name, m.Header.Get(common.STREAM_OP), m.Header.Get("status"), m.Data, status)
		}
		if want != nil {
			select {
			case err := <-handlerErrs:
				if !errors.Is(err, want) {
					t.Errorf("%s: handler saw %v, want %v", name, err, want)
				}
			case <-time.After(3 * time.Second):
				t.Errorf("%s: handler did not return", name)
			}
		}
	}

	// Sequence gap (frame 1 lost).
	p, _ := openRaw(t, nc, up, uploadHeaders)
	p.data(2, []byte("x"))
	expectAbort("gap", p, "400", common.ErrStreamProtocol)

	// Duplicate frame.
	p, _ = openRaw(t, nc, up, uploadHeaders)
	p.data(1, []byte("x"))
	p.data(1, []byte("x"))
	expectAbort("duplicate", p, "400", common.ErrStreamProtocol)

	// Chunk larger than the negotiated chunk size.
	p, _ = openRaw(t, nc, up, uploadHeaders)
	p.data(1, make([]byte, 5000))
	expectAbort("oversize", p, "400", common.ErrStreamProtocol)

	// Wrong checksum on the final frame: the handler never sees io.EOF.
	p, _ = openRaw(t, nc, up, uploadHeaders)
	p.data(1, []byte("hello"), common.STREAM_EOF, "true", common.STREAM_BYTES, "5", common.STREAM_SHA256, sum([]byte("HELLO")))
	expectAbort("checksum", p, "400", common.ErrStreamChecksum)

	// Wrong byte count on the final frame.
	p, _ = openRaw(t, nc, up, uploadHeaders)
	p.data(1, []byte("hello"), common.STREAM_EOF, "true", common.STREAM_BYTES, "6", common.STREAM_SHA256, sum([]byte("hello")))
	expectAbort("byte count", p, "400", common.ErrStreamChecksum)

	// Final frame without totals.
	p, _ = openRaw(t, nc, up, uploadHeaders)
	p.data(1, []byte("hello"), common.STREAM_EOF, "true")
	expectAbort("final without totals", p, "400", common.ErrStreamProtocol)

	// Unknown op and missing version on the transfer subject.
	p, _ = openRaw(t, nc, up, uploadHeaders)
	p.send("explode", nil, nil)
	expectAbort("unknown op", p, "400", common.ErrStreamProtocol)
	p, _ = openRaw(t, nc, up, uploadHeaders)
	p.send(common.STREAM_OP_DATA, nats.Header{common.STREAM_VERSION: {"9"}, common.STREAM_SEQ: {"1"}}, []byte("x"))
	expectAbort("bad version", p, "400", common.ErrStreamProtocol)

	// Ack sent to the receiving side.
	p, _ = openRaw(t, nc, up, uploadHeaders)
	p.send(common.STREAM_OP_ACK, nats.Header{common.STREAM_ACK: {"0"}}, nil)
	expectAbort("ack to receiver", p, "400", common.ErrStreamProtocol)

	// Lost trailing frames: the sender's ping reports a sequence the receiver
	// never got (regression: both sides used to wait forever, kept alive by
	// heartbeats, when a reconnect dropped the last frames of the window).
	p, _ = openRaw(t, nc, up, uploadHeaders)
	p.data(1, []byte("a"))
	p.send(common.STREAM_OP_PING, nats.Header{common.STREAM_SEQ: {"3"}}, nil)
	expectAbort("lost frames", p, "400", common.ErrStreamProtocol)

	// Credit violation: the stalled handler granted 2 chunks; send 3.
	p, _ = openRaw(t, nc, common.StreamOpenSubject(base, "stall"), uploadHeaders)
	if w := p.accept.Header.Get(common.STREAM_WINDOW); w != "2" {
		t.Fatalf("window %q", w)
	}
	p.data(1, []byte("a"))
	p.data(2, []byte("b"))
	time.Sleep(100 * time.Millisecond) // handler consumed chunk 1 (one byte), so credit is 1+2=3
	p.data(3, []byte("c"))
	p.data(4, []byte("d"))
	expectAbort("credit", p, "400", nil)
	<-handlerErrs

	// Frames for an unknown transfer are ignored without side effects.
	m := &nats.Msg{Subject: base + common.StreamSubjectInfix + "xfer.nobody.nothing", Header: nats.Header{}}
	m.Header.Set(common.STREAM_VERSION, "1")
	m.Header.Set(common.STREAM_OP, common.STREAM_OP_DATA)
	_ = nc.PublishMsg(m)

	// Download: an ack beyond what was sent aborts.
	p, _ = openRaw(t, nc, common.StreamOpenSubject(base, "down"), nats.Header{common.STREAM_DIRECTION: {"download"}, common.STREAM_WINDOW: {"1"}, common.STREAM_CHUNK_SIZE: {"4096"}})
	p.send(common.STREAM_OP_ACK, nats.Header{common.STREAM_ACK: {"50"}}, nil)
	expectAbort("ack beyond sent", p, "400", nil)

	// A client that goes silent is timed out and released.
	p, _ = openRaw(t, nc, up, uploadHeaders)
	expectAbort("silent client", p, "408", common.ErrStreamIdleTimeout)

	waitFor(t, "no active transfers", 5*time.Second, func() bool { return ns.ActiveStreamTransfers() == 0 })
	stats := instanceStats(t, nc, base)
	var protocol, checksum, idle int64
	for _, s := range stats[0].Streams {
		protocol += s.ProtocolErrors
		checksum += s.ChecksumFailures
		idle += s.IdleTimeouts
	}
	if protocol != 10 || checksum != 2 || idle != 1 {
		t.Fatalf("counters protocol=%d checksum=%d idle=%d, want 10/2/1", protocol, checksum, idle)
	}

	// The service still works after all of that.
	res, svcErr, err := streamClient(t, nc).Upload(context.Background(), up, nil, strings.NewReader("still fine"), nil)
	if err != nil || svcErr != nil || res.Bytes != 10 {
		t.Fatalf("upload after malformed traffic: %v %v", err, svcErr)
	}
}
