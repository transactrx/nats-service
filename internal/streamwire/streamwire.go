// Package streamwire implements the frame engine of the opt-in streaming
// protocol v1 shared by the service and the client. It owns one side of one
// transfer: credit-based flow control, sequence checks, SHA-256 and byte
// accounting, heartbeats, idle timeout and abort. It never retransmits.
package streamwire

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	common "github.com/transactrx/nats-service/pkg/nats-service-common"
)

// Role says which way the payload flows from this side's point of view.
type Role int

const (
	// Sender publishes data frames and receives acks.
	Sender Role = iota
	// Receiver receives data frames and publishes acks.
	Receiver
)

// MaxWindow caps any window announced by a peer.
const MaxWindow = 1024

// HeaderHeadroom is reserved in each message for headers when deriving the
// largest chunk from the connection's max_payload.
const HeaderHeadroom = 8 * 1024

// ErrDone is the terminal state of a transfer that completed normally.
var ErrDone = errors.New("stream transfer finished")

// ErrResult is the terminal state of a client upload that received a result frame.
var ErrResult = errors.New("stream result received")

// StatusError is a local failure with the status reported to the peer.
type StatusError struct {
	Status  int
	Message string
	Err     error
}

func (e *StatusError) Error() string { return fmt.Sprintf("%s (status %d)", e.Message, e.Status) }
func (e *StatusError) Unwrap() error { return e.Err }

// AbortError is an abort frame received from the peer.
type AbortError struct {
	Status int
	Body   []byte // NatsServiceError JSON
}

func (e *AbortError) Error() string {
	return fmt.Sprintf("%v: status %d: %s", common.ErrStreamAborted, e.Status, string(e.Body))
}
func (e *AbortError) Unwrap() error { return common.ErrStreamAborted }

// WriteError wraps a failure of the destination writer in Drain.
type WriteError struct{ Err error }

func (e *WriteError) Error() string { return "stream destination write failed: " + e.Err.Error() }
func (e *WriteError) Unwrap() error { return e.Err }

// errorBody mirrors nats_service.NatsServiceError (same JSON field names).
type errorBody struct {
	Status        int    `json:"status"`
	ErrorMessage  string `json:"errorMessage"`
	ApiStatusCode int    `json:"apiStatusCode"`
	InternalErr   string `json:"internalError"`
}

// ErrorJSON renders the NatsServiceError JSON used by every error body.
func ErrorJSON(status int, message string, internal string) []byte {
	b, _ := json.Marshal(errorBody{Status: status, ErrorMessage: message, ApiStatusCode: status, InternalErr: internal})
	return b
}

// Options configures one side of one transfer.
type Options struct {
	Conn      *nats.Conn
	Role      Role
	ID        string // may be empty until Configure
	Peer      string // subject to send frames to; may be empty until Configure
	ChunkSize int    // max payload per data frame (both roles)
	Window    int    // receiver: chunks granted beyond the cumulative ack; sender: initial credit
	Idle      time.Duration
	Heartbeat time.Duration
	MessageID string
}

type frame struct {
	seq   int64
	data  []byte
	final bool
	bytes int64
	sha   string
	meta  nats.Header // final frame: application headers (final metadata), if any
}

// Transfer is one side of one transfer. Deliver must be called with every
// frame addressed to this side (from a subscription callback).
type Transfer struct {
	nc        *nats.Conn
	role      Role
	idle      time.Duration
	heartbeat time.Duration
	msgID     string

	mu        sync.Mutex
	cond      *sync.Cond
	id        string
	peer      string
	chunkSize int
	window    int
	done      chan struct{}
	err       error
	result    *nats.Msg
	started   bool
	stopHB    chan struct{}

	// sender
	acked     int64
	sent      int64
	buf       []byte
	shash     hash.Hash
	sbytes    int64
	closed    bool
	finalMeta nats.Header // sent with the final frame (SetFinalMetadata)

	// receiver
	data     chan frame
	recvSeq  int64
	consumed int64
	gotFinal bool
	cur      []byte
	curFrame frame
	haveCur  bool
	eof      bool
	rhash    hash.Hash
	rbytes   int64
	gotMeta  nats.Header // final metadata, set only once the stream verified

	lastRecv atomic.Int64
	lastSent atomic.Int64
}

// New creates one side of a transfer. Call Start once the peer is known.
func New(o Options) *Transfer {
	if o.Window <= 0 {
		o.Window = 1
	}
	if o.Window > MaxWindow {
		o.Window = MaxWindow
	}
	t := &Transfer{
		nc:        o.Conn,
		role:      o.Role,
		idle:      o.Idle,
		heartbeat: o.Heartbeat,
		msgID:     o.MessageID,
		id:        o.ID,
		peer:      o.Peer,
		chunkSize: o.ChunkSize,
		window:    o.Window,
		done:      make(chan struct{}),
		stopHB:    make(chan struct{}),
		shash:     sha256.New(),
		rhash:     sha256.New(),
	}
	t.cond = sync.NewCond(&t.mu)
	if o.Role == Receiver {
		// One slot per granted chunk: the credit check in Deliver guarantees
		// the channel never needs more.
		t.data = make(chan frame, o.Window)
	}
	return t
}

// Configure sets what the accept frame told this side. For a sender, window
// and chunkSize are the receiver's; for a receiver only id and peer change.
func (t *Transfer) Configure(id, peer string, window, chunkSize int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.id = id
	t.peer = peer
	if t.role == Sender {
		if window > MaxWindow {
			window = MaxWindow
		}
		if window > 0 {
			t.window = window
		}
		if chunkSize > 0 {
			t.chunkSize = chunkSize
		}
	}
}

// ID returns the transfer id.
func (t *Transfer) ID() string { t.mu.Lock(); defer t.mu.Unlock(); return t.id }

// Done is closed when the transfer reaches a terminal state.
func (t *Transfer) Done() <-chan struct{} { return t.done }

// Err returns the terminal state (nil while running, ErrDone on success).
func (t *Transfer) Err() error { t.mu.Lock(); defer t.mu.Unlock(); return t.err }

// Result returns the result frame received by a client upload, if any.
func (t *Transfer) Result() *nats.Msg { t.mu.Lock(); defer t.mu.Unlock(); return t.result }

// Bytes and SHA256 return what this side sent (sender) or received (receiver).
func (t *Transfer) Bytes() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.role == Sender {
		return t.sbytes
	}
	return t.rbytes
}

func (t *Transfer) SHA256() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.role == Sender {
		return hex.EncodeToString(t.shash.Sum(nil))
	}
	return hex.EncodeToString(t.rhash.Sum(nil))
}

// FinalMetadata returns the application headers of the final frame once the stream verified (receiver), or nil.
func (t *Transfer) FinalMetadata() nats.Header { t.mu.Lock(); defer t.mu.Unlock(); return t.gotMeta }

// SetFinalMetadata sets application headers for the final frame (sender). Only names accepted by
// common.FinalMetadataHeader are sent; the caller checks common.MaxFinalMetadataBytes. Call before CloseWrite.
func (t *Transfer) SetFinalMetadata(h nats.Header) {
	m := nats.Header{}
	for k, v := range h {
		if common.FinalMetadataHeader(k) && len(v) > 0 {
			m[k] = append([]string(nil), v...)
		}
	}
	t.mu.Lock()
	t.finalMeta = m
	t.mu.Unlock()
}

// EOF reports whether a receiver read and verified the whole stream.
func (t *Transfer) EOF() bool { t.mu.Lock(); defer t.mu.Unlock(); return t.eof }

// Start begins heartbeats and idle supervision.
func (t *Transfer) Start() {
	t.mu.Lock()
	if t.started {
		t.mu.Unlock()
		return
	}
	t.started = true
	t.mu.Unlock()
	now := time.Now().UnixNano()
	t.lastRecv.Store(now)
	t.lastSent.Store(now)
	go t.supervise()
}

// Stop ends heartbeats without changing the terminal state.
func (t *Transfer) Stop() {
	t.mu.Lock()
	defer t.mu.Unlock()
	select {
	case <-t.stopHB:
	default:
		close(t.stopHB)
	}
}

func (t *Transfer) supervise() {
	if t.heartbeat <= 0 || t.idle <= 0 {
		return
	}
	tick := time.NewTicker(t.heartbeat / 2)
	defer tick.Stop()
	for {
		select {
		case <-t.done:
			return
		case <-t.stopHB:
			return
		case <-tick.C:
			now := time.Now().UnixNano()
			if time.Duration(now-t.lastRecv.Load()) > t.idle {
				t.Abort(408, fmt.Sprintf("no stream frame from peer for %s", t.idle), common.ErrStreamIdleTimeout)
				return
			}
			if time.Duration(now-t.lastSent.Load()) >= t.heartbeat {
				if t.role == Receiver {
					t.mu.Lock()
					consumed := t.consumed
					t.mu.Unlock()
					t.sendAck(consumed)
				} else {
					// The ping carries the last sequence sent. NATS delivers one
					// publisher's messages in order, so a receiver that has not
					// seen that sequence knows frames were lost (for example
					// during a reconnect) instead of waiting forever for them.
					t.mu.Lock()
					h := nats.Header{}
					h.Set(common.STREAM_SEQ, strconv.FormatInt(t.sent, 10))
					t.mu.Unlock()
					t.sendControl(common.STREAM_OP_PING, h)
				}
			}
		}
	}
}

// finish records the first terminal state; it returns true for the caller
// that set it.
func (t *Transfer) finish(err error) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.err != nil {
		return false
	}
	t.err = err
	close(t.done)
	t.cond.Broadcast()
	return true
}

// Complete marks a successful end.
func (t *Transfer) Complete() { t.finish(ErrDone) }

// Abort fails the transfer locally and tells the peer, unless it already ended.
func (t *Transfer) Abort(status int, message string, cause error) {
	t.AbortWithBody(status, ErrorJSON(status, message, fmt.Sprint(cause)), &StatusError{Status: status, Message: message, Err: cause})
}

// AbortWithBody is Abort with a caller-supplied NatsServiceError body.
func (t *Transfer) AbortWithBody(status int, body []byte, local error) {
	if !t.finish(local) {
		return
	}
	h := nats.Header{}
	h.Set(common.STATUS, strconv.Itoa(status))
	t.publish(common.STREAM_OP_ABORT, h, body)
}

// Fail ends the transfer locally without notifying the peer.
func (t *Transfer) Fail(err error) { t.finish(err) }

func (t *Transfer) baseHeader(op string) nats.Header {
	h := nats.Header{}
	h.Set(common.STREAM_VERSION, common.STREAM_PROTOCOL_VERSION)
	h.Set(common.STREAM_OP, op)
	t.mu.Lock()
	h.Set(common.STREAM_ID, t.id)
	t.mu.Unlock()
	if t.msgID != "" {
		h.Set(common.MESSAGE_ID, t.msgID)
	}
	return h
}

func (t *Transfer) publish(op string, extra nats.Header, data []byte) error {
	t.mu.Lock()
	peer := t.peer
	t.mu.Unlock()
	if peer == "" {
		return nil
	}
	h := t.baseHeader(op)
	for k, v := range extra {
		h[k] = v
	}
	err := t.nc.PublishMsg(&nats.Msg{Subject: peer, Header: h, Data: data})
	if err == nil {
		t.lastSent.Store(time.Now().UnixNano())
	}
	return err
}

func (t *Transfer) sendControl(op string, extra nats.Header) { _ = t.publish(op, extra, nil) }

func (t *Transfer) sendAck(consumed int64) {
	h := nats.Header{}
	h.Set(common.STREAM_ACK, strconv.FormatInt(consumed, 10))
	t.mu.Lock()
	h.Set(common.STREAM_WINDOW, strconv.Itoa(t.window))
	t.mu.Unlock()
	_ = t.publish(common.STREAM_OP_ACK, h, nil)
}

// SendResult publishes a result frame (service side of an upload) and
// completes the transfer. It does nothing if the transfer already ended.
func (t *Transfer) SendResult(h nats.Header, body []byte) bool {
	if !t.finish(ErrDone) {
		return false
	}
	_ = t.publish(common.STREAM_OP_RESULT, h, body)
	return true
}

func (t *Transfer) protocolAbort(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	t.Abort(400, "stream protocol violation: "+msg, fmt.Errorf("%w: %s", common.ErrStreamProtocol, msg))
}

func headerInt(m *nats.Msg, name string) (int64, bool) {
	v := m.Header.Get(name)
	if v == "" {
		return 0, false
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

// Deliver handles one frame addressed to this side. It never blocks.
func (t *Transfer) Deliver(m *nats.Msg) {
	select {
	case <-t.done:
		return
	default:
	}
	t.lastRecv.Store(time.Now().UnixNano())
	if m.Header == nil || m.Header.Get(common.STREAM_VERSION) != common.STREAM_PROTOCOL_VERSION {
		t.protocolAbort("missing or unsupported %s", common.STREAM_VERSION)
		return
	}
	if id := m.Header.Get(common.STREAM_ID); id != "" && t.ID() != "" && id != t.ID() {
		t.protocolAbort("frame for transfer %q", id)
		return
	}
	switch op := m.Header.Get(common.STREAM_OP); op {
	case common.STREAM_OP_PING:
		if t.role == Receiver {
			if sent, ok := headerInt(m, common.STREAM_SEQ); ok {
				t.mu.Lock()
				received := t.recvSeq
				t.mu.Unlock()
				if sent > received {
					t.protocolAbort("sender reports sequence %d sent, only %d received (frames lost)", sent, received)
				}
			}
		}
	case common.STREAM_OP_ACK:
		t.onAck(m)
	case common.STREAM_OP_DATA:
		t.onData(m)
	case common.STREAM_OP_ABORT:
		status, _ := strconv.Atoi(m.Header.Get(common.STATUS))
		body := append([]byte(nil), m.Data...)
		t.finish(&AbortError{Status: status, Body: body})
	case common.STREAM_OP_RESULT:
		if t.role != Sender {
			t.protocolAbort("result frame sent to a receiver")
			return
		}
		t.mu.Lock()
		t.result = m
		t.mu.Unlock()
		t.finish(ErrResult)
	default:
		t.protocolAbort("unknown %s %q", common.STREAM_OP, op)
	}
}

func (t *Transfer) onAck(m *nats.Msg) {
	if t.role != Sender {
		t.protocolAbort("ack sent to a receiver")
		return
	}
	ack, ok := headerInt(m, common.STREAM_ACK)
	if !ok {
		t.protocolAbort("ack without a valid %s", common.STREAM_ACK)
		return
	}
	w, wok := headerInt(m, common.STREAM_WINDOW)
	t.mu.Lock()
	if ack > t.sent {
		t.mu.Unlock()
		t.protocolAbort("ack %d beyond last sent %d", ack, t.sent)
		return
	}
	if ack > t.acked {
		t.acked = ack
	}
	if wok && w > 0 {
		if w > MaxWindow {
			w = MaxWindow
		}
		t.window = int(w)
	}
	t.cond.Broadcast()
	t.mu.Unlock()
}

func (t *Transfer) onData(m *nats.Msg) {
	if t.role != Receiver {
		t.protocolAbort("data sent to a sender")
		return
	}
	seq, ok := headerInt(m, common.STREAM_SEQ)
	if !ok {
		t.protocolAbort("data without a valid %s", common.STREAM_SEQ)
		return
	}
	f := frame{seq: seq, data: m.Data, final: m.Header.Get(common.STREAM_EOF) == "true"}
	if f.final {
		b, bok := headerInt(m, common.STREAM_BYTES)
		sha := m.Header.Get(common.STREAM_SHA256)
		if !bok || len(sha) != 64 {
			t.protocolAbort("final frame without %s and %s", common.STREAM_BYTES, common.STREAM_SHA256)
			return
		}
		f.bytes, f.sha = b, sha
		for k, v := range m.Header {
			if common.FinalMetadataHeader(k) {
				if f.meta == nil {
					f.meta = nats.Header{}
				}
				f.meta[k] = append([]string(nil), v...)
			}
		}
	}
	t.mu.Lock()
	switch {
	case t.gotFinal:
		t.mu.Unlock()
		t.protocolAbort("data after the final frame")
		return
	case seq != t.recvSeq+1:
		expected := t.recvSeq + 1
		t.mu.Unlock()
		t.protocolAbort("sequence %d, expected %d (lost or duplicated frame)", seq, expected)
		return
	case seq > t.consumed+int64(t.window):
		t.mu.Unlock()
		t.protocolAbort("sequence %d exceeds credit %d", seq, t.consumed+int64(t.window))
		return
	case len(m.Data) > t.chunkSize:
		t.mu.Unlock()
		t.protocolAbort("chunk of %d bytes exceeds %d", len(m.Data), t.chunkSize)
		return
	}
	t.recvSeq = seq
	if f.final {
		t.gotFinal = true
	}
	t.mu.Unlock()
	select {
	case t.data <- f:
	default:
		t.protocolAbort("receive buffer full")
	}
}

// ---- sender side ----

// Write implements io.Writer: it fills chunks and sends each full chunk when
// the receiver has granted credit, blocking otherwise.
func (t *Transfer) Write(p []byte) (int, error) {
	written := 0
	for len(p) > 0 {
		t.mu.Lock()
		if t.err != nil {
			err := t.err
			t.mu.Unlock()
			return written, err
		}
		if t.closed {
			t.mu.Unlock()
			return written, errors.New("stream already closed for writing")
		}
		if t.buf == nil {
			t.buf = make([]byte, 0, t.chunkSize)
		}
		n := t.chunkSize - len(t.buf)
		if n > len(p) {
			n = len(p)
		}
		t.buf = append(t.buf, p[:n]...)
		t.shash.Write(p[:n])
		t.sbytes += int64(n)
		full := len(t.buf) >= t.chunkSize
		t.mu.Unlock()
		p = p[n:]
		written += n
		if full {
			if err := t.sendData(false); err != nil {
				return written, err
			}
		}
	}
	return written, nil
}

// CloseWrite sends the remaining bytes as the final frame with the totals.
func (t *Transfer) CloseWrite() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	t.mu.Unlock()
	return t.sendData(true)
}

func (t *Transfer) sendData(final bool) error {
	t.mu.Lock()
	for t.err == nil && t.sent+1 > t.acked+int64(t.window) {
		t.cond.Wait()
	}
	if t.err != nil {
		err := t.err
		t.mu.Unlock()
		return err
	}
	t.sent++
	h := nats.Header{}
	h.Set(common.STREAM_SEQ, strconv.FormatInt(t.sent, 10))
	if final {
		for k, v := range t.finalMeta {
			h[k] = v
		}
		h.Set(common.STREAM_EOF, "true")
		h.Set(common.STREAM_BYTES, strconv.FormatInt(t.sbytes, 10))
		h.Set(common.STREAM_SHA256, hex.EncodeToString(t.shash.Sum(nil)))
	}
	payload := t.buf
	t.mu.Unlock()
	// PublishMsg copies the payload into the connection buffer, so buf can be reused.
	err := t.publish(common.STREAM_OP_DATA, h, payload)
	t.mu.Lock()
	t.buf = t.buf[:0]
	t.mu.Unlock()
	if err != nil {
		t.Abort(500, "unable to publish stream data", err)
		return t.Err()
	}
	return nil
}

// WaitAcked blocks until the receiver acknowledged everything sent (the final
// frame included) or the transfer ended.
func (t *Transfer) WaitAcked() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	for t.err == nil && t.acked < t.sent {
		t.cond.Wait()
	}
	if t.err != nil {
		return t.err
	}
	return nil
}

// ---- receiver side ----

// Read implements io.Reader over the verified stream. It returns io.EOF only
// after the final frame's byte count and SHA-256 matched.
func (t *Transfer) Read(p []byte) (int, error) {
	for {
		if t.haveCur && len(t.cur) > 0 {
			n := copy(p, t.cur)
			t.cur = t.cur[n:]
			if len(t.cur) == 0 {
				if err := t.chunkConsumed(); err != nil {
					return n, err
				}
			}
			return n, nil
		}
		if t.EOF() {
			return 0, io.EOF
		}
		if err := t.nextChunk(); err != nil {
			return 0, err
		}
		if len(t.cur) == 0 {
			if err := t.chunkConsumed(); err != nil {
				return 0, err
			}
		}
	}
}

// Drain writes the stream to w chunk by chunk, acknowledging each chunk only
// after w accepted it. Failures of w are returned as *WriteError.
func (t *Transfer) Drain(w io.Writer) (int64, error) {
	var total int64
	for {
		if t.EOF() {
			return total, nil
		}
		if err := t.nextChunk(); err != nil {
			return total, err
		}
		if len(t.cur) > 0 {
			n, err := w.Write(t.cur)
			total += int64(n)
			if err == nil && n < len(t.cur) {
				err = io.ErrShortWrite
			}
			if err != nil {
				return total, &WriteError{Err: err}
			}
			t.cur = t.cur[:0]
		}
		if err := t.chunkConsumed(); err != nil {
			return total, err
		}
	}
}

func (t *Transfer) nextChunk() error {
	select {
	case f := <-t.data:
		t.mu.Lock()
		t.rhash.Write(f.data)
		t.rbytes += int64(len(f.data))
		t.mu.Unlock()
		t.curFrame = f
		t.cur = f.data
		t.haveCur = true
		return nil
	case <-t.done:
		return t.Err()
	}
}

func (t *Transfer) chunkConsumed() error {
	f := t.curFrame
	t.haveCur = false
	t.cur = nil
	if f.final {
		t.mu.Lock()
		gotBytes := t.rbytes
		gotSHA := hex.EncodeToString(t.rhash.Sum(nil))
		t.mu.Unlock()
		if gotBytes != f.bytes || gotSHA != f.sha {
			msg := fmt.Sprintf("received %d bytes sha256 %s, sender reported %d bytes sha256 %s", gotBytes, gotSHA, f.bytes, f.sha)
			t.Abort(400, "stream checksum mismatch", fmt.Errorf("%w: %s", common.ErrStreamChecksum, msg))
			return t.Err()
		}
	}
	t.mu.Lock()
	t.consumed = f.seq
	if f.final {
		t.eof = true
		t.gotMeta = f.meta
	}
	t.mu.Unlock()
	t.sendAck(f.seq)
	return nil
}
