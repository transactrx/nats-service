package nats_service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/transactrx/nats-service/internal/streamwire"
	common "github.com/transactrx/nats-service/pkg/nats-service-common"
)

// Opt-in streaming (protocol v1). Nothing here runs unless the service calls
// EnableStreaming and AddStreamEndpoint. See docs/streaming.md.

// StreamCapabilityV1 is advertised in discovery by services with stream endpoints.
const StreamCapabilityV1 = "stream/1"

// StreamCapabilityFinalMetadata is added to the discovery capabilities of a service with at least one download
// endpoint that offers final metadata (StreamEndpoint.FinalMetadata).
const StreamCapabilityFinalMetadata = "stream/1/final-metadata"

// StreamProtocolV1 names the wire protocol in stream endpoint documentation.
const StreamProtocolV1 = "nats-service-stream/1"

// Streaming defaults.
const (
	DefaultStreamChunkSize              = 256 * 1024
	DefaultStreamWindow                 = 8
	DefaultStreamMaxConcurrentTransfers = 16
	DefaultStreamIdleTimeout            = 30 * time.Second
	DefaultStreamHeartbeatInterval      = 5 * time.Second
)

// StreamConfig bounds the resources used by streaming on one service instance.
// Zero values select the defaults above.
type StreamConfig struct {
	// ChunkSize is the largest payload of one data frame. It is lowered to fit
	// the NATS server's max_payload when the service starts.
	ChunkSize int
	// Window is the number of chunks a receiver accepts beyond its last
	// acknowledgement: the upload receive buffer, and the cap on the window a
	// downloading client may request.
	Window int
	// MaxConcurrentTransfers caps active transfers on this instance; further
	// opens are rejected with status 503 (never queued).
	MaxConcurrentTransfers int
	// IdleTimeout aborts a transfer when no frame arrives from the peer for this long.
	IdleTimeout time.Duration
	// HeartbeatInterval is how often an otherwise idle side sends a keepalive.
	HeartbeatInterval time.Duration
	// SharedConnection makes stream traffic use the service's main NATS
	// connection. By default streaming opens a second connection with the same
	// options, so file transfers never queue ahead of request/reply traffic
	// on one TCP connection.
	SharedConnection bool
}

func (c StreamConfig) withDefaults() StreamConfig {
	if c.ChunkSize == 0 {
		c.ChunkSize = DefaultStreamChunkSize
	}
	if c.Window == 0 {
		c.Window = DefaultStreamWindow
	}
	if c.MaxConcurrentTransfers == 0 {
		c.MaxConcurrentTransfers = DefaultStreamMaxConcurrentTransfers
	}
	if c.IdleTimeout == 0 {
		c.IdleTimeout = DefaultStreamIdleTimeout
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = DefaultStreamHeartbeatInterval
	}
	return c
}

// UploadHandlerFunc consumes an upload. body returns io.EOF only after the
// whole stream arrived and its byte count and SHA-256 were verified; any other
// error means the upload failed and must not be committed. Returning nil
// without reading body to io.EOF is reported to the client as a 500.
type UploadHandlerFunc func(req *StreamRequest, body io.Reader) *NatsServiceError

// DownloadHandlerFunc produces a download by writing to body. Response headers
// and ResponseSize must be set before the first Write. A non-nil error before
// the first Write is an ordinary error reply; after it, the client receives an
// abort with that error.
type DownloadHandlerFunc func(req *StreamRequest, body io.Writer) *NatsServiceError

// StreamEndpoint registers one stream endpoint. Exactly one of Upload or
// Download must be set.
type StreamEndpoint struct {
	// Path is a literal, dot-separated path (letters, digits, '_' and '-').
	// Wildcards and :params are not supported; pass identifiers in headers.
	Path        string
	Description string
	Headers     []HeaderDoc
	Response    *ResponseDoc
	// MaxBytes rejects uploads larger than this many bytes with 413 (0 = no limit).
	MaxBytes int64
	// FinalMetadata (download endpoints only) offers the opt-in final-metadata extension: when the client asks for
	// it (StreamOptions.FinalMetadata), the accept says so and the headers the handler puts in
	// StreamRequest.FinalHeader travel with the final data frame, after every byte; the client gets them only once
	// the whole stream verified. A client that does not ask sees exactly the protocol v1 it saw before.
	FinalMetadata bool
	Upload        UploadHandlerFunc
	Download      DownloadHandlerFunc
}

// StreamRequest is the context handed to a stream handler. Its fields mirror
// NatsMessage; application authorization uses Header exactly as before.
type StreamRequest struct {
	// Body is the small open payload sent with the request (not the stream).
	Body      []byte
	Header    nats.Header
	Path      string
	MessageId string
	UserId    string
	Logger    *log.Logger
	// DeclaredSize is the upload size announced by the client, or -1.
	DeclaredSize int64
	// ResponseHeader is returned to the client (download: with the accept,
	// upload: with the result).
	ResponseHeader nats.Header
	// ResponseBody is the upload result body; it must fit in one NATS message.
	ResponseBody []byte
	// ResponseSize is the download size to announce to the client, or -1.
	ResponseSize int64
	// FinalHeader is sent with a download's final frame when FinalMetadataAgreed (at most
	// common.MaxFinalMetadataBytes of application headers; a larger set aborts the transfer with 500). It is
	// ignored otherwise. The handler sets it before returning nil.
	FinalHeader nats.Header

	finalAgreed bool
	ctx         context.Context
}

// FinalMetadataAgreed reports whether this download sends final metadata: its endpoint offers it and the client
// asked. A handler that cannot deliver a value otherwise (for example a checksum known only after the last byte) can
// say so in its response headers when this is false.
func (r *StreamRequest) FinalMetadataAgreed() bool { return r.finalAgreed }

// Context is cancelled when the client cancels, the transfer times out or
// fails, or the service shuts down.
func (r *StreamRequest) Context() context.Context { return r.ctx }

// StreamEndpointDoc documents a stream endpoint in the _api_docs reply.
type StreamEndpointDoc struct {
	Path                   string       `json:"path"`
	OpenSubject            string       `json:"openSubject"`
	Direction              string       `json:"direction"`
	Protocol               string       `json:"protocol"`
	Description            string       `json:"description,omitempty"`
	Headers                []HeaderDoc  `json:"headers,omitempty"`
	Response               *ResponseDoc `json:"response,omitempty"`
	MaxBytes               int64        `json:"maxBytes,omitempty"`
	ChunkSize              int          `json:"chunkSize"`
	Window                 int          `json:"window"`
	MaxConcurrentTransfers int          `json:"maxConcurrentTransfers"`
	// FinalMetadata is true for a download endpoint that offers final metadata (omitted otherwise).
	FinalMetadata bool `json:"finalMetadata,omitempty"`
}

// ServiceInfoWithCapabilities is the discovery reply of a service with stream
// endpoints: the unchanged ServiceInfo fields plus "capabilities".
type ServiceInfoWithCapabilities struct {
	ServiceInfo
	Capabilities []string `json:"capabilities,omitempty"`
}

// ApiDocsWithStreams is the _api_docs reply of a service with stream endpoints:
// the unchanged ApiDocsResponse fields plus a separate "streams" list, so
// clients that only know "endpoints" never mistake a stream for a request/reply
// endpoint.
type ApiDocsWithStreams struct {
	ApiDocsResponse
	Streams []StreamEndpointDoc `json:"streams,omitempty"`
}

// StreamStatsSnapshot holds the streaming counters of one stream endpoint.
type StreamStatsSnapshot struct {
	Subject          string `json:"subject"`
	Direction        string `json:"direction"`
	Active           int64  `json:"active"`
	Bytes            int64  `json:"bytes"`
	BusyRejections   int64  `json:"busyRejections"`
	Cancelled        int64  `json:"cancelled"`
	IdleTimeouts     int64  `json:"idleTimeouts"`
	ChecksumFailures int64  `json:"checksumFailures"`
	ProtocolErrors   int64  `json:"protocolErrors"`
}

// InstanceStatsWithStreams is the _stats reply of a service with stream
// endpoints: the unchanged InstanceStatsResponse (whose endpoints list also
// holds one entry per stream endpoint) plus the streaming counters.
type InstanceStatsWithStreams struct {
	InstanceStatsResponse
	Streams []StreamStatsSnapshot `json:"streams,omitempty"`
}

type streamCounters struct {
	active, bytes, busy, cancelled, idle, checksum, protocol atomic.Int64
}

type streamEndpoint struct {
	StreamEndpoint
	direction   string
	openSubject string
	stats       *EndPointStats
	counters    streamCounters
}

type streamManager struct {
	ns          *NatService
	nc          *nats.Conn // stream traffic; ns.nc unless a dedicated connection was opened
	ownConn     bool
	cfg         StreamConfig
	endpoints   []*streamEndpoint
	byPath      map[string]*streamEndpoint
	instanceKey string
	openPrefix  string
	xferPrefix  string
	openSub     *nats.Subscription
	xferSub     *nats.Subscription

	mu        sync.Mutex
	transfers map[string]*serverTransfer
	active    int
	closing   bool
	wg        sync.WaitGroup
}

// EnableStreaming turns on the opt-in streaming extension for this service.
// It must be called before AddStreamEndpoint and Start. Without it the service
// behaves exactly as before.
func (ns *NatService) EnableStreaming(cfg StreamConfig) error {
	if ns.streams != nil {
		return fmt.Errorf("streaming already enabled: %w", ConfigError)
	}
	if ns.subscription != nil {
		return fmt.Errorf("EnableStreaming must be called before Start: %w", ConfigError)
	}
	if cfg.ChunkSize < 0 || cfg.Window < 0 || cfg.MaxConcurrentTransfers < 0 || cfg.IdleTimeout < 0 || cfg.HeartbeatInterval < 0 {
		return fmt.Errorf("stream limits must not be negative: %w", ConfigError)
	}
	cfg = cfg.withDefaults()
	if cfg.ChunkSize < 1024 {
		return fmt.Errorf("stream chunk size must be at least 1024 bytes: %w", ConfigError)
	}
	if cfg.Window > streamwire.MaxWindow {
		return fmt.Errorf("stream window must be at most %d: %w", streamwire.MaxWindow, ConfigError)
	}
	if cfg.HeartbeatInterval >= cfg.IdleTimeout {
		return fmt.Errorf("stream heartbeat interval must be shorter than the idle timeout: %w", ConfigError)
	}
	key := uuid.New().String()
	ns.streams = &streamManager{
		ns:          ns,
		cfg:         cfg,
		byPath:      make(map[string]*streamEndpoint),
		instanceKey: key,
		openPrefix:  common.StreamOpenPrefix(ns.basePath),
		xferPrefix:  common.StreamTransferPrefix(ns.basePath, key),
		transfers:   make(map[string]*serverTransfer),
	}
	return nil
}

// AddStreamEndpoint registers an upload or download stream endpoint.
// EnableStreaming must have been called; registration closes at Start.
func (ns *NatService) AddStreamEndpoint(ep StreamEndpoint) error {
	if ns.streams == nil {
		return fmt.Errorf("streaming is not enabled; call EnableStreaming first: %w", ConfigError)
	}
	if ns.subscription != nil {
		return fmt.Errorf("stream endpoints must be added before Start: %w", ConfigError)
	}
	ep.Path = strings.TrimSpace(ep.Path)
	if !common.ValidStreamPath(ep.Path) {
		return fmt.Errorf("invalid stream path %q (dot-separated letters, digits, '_' or '-'): %w", ep.Path, ConfigError)
	}
	if (ep.Upload == nil) == (ep.Download == nil) {
		return fmt.Errorf("stream endpoint %q needs exactly one of Upload or Download: %w", ep.Path, ConfigError)
	}
	if ep.MaxBytes < 0 {
		return fmt.Errorf("stream endpoint %q has a negative MaxBytes: %w", ep.Path, ConfigError)
	}
	if ep.FinalMetadata && ep.Download == nil {
		return fmt.Errorf("stream endpoint %q: FinalMetadata applies to download endpoints only (an upload's result already follows the stream): %w", ep.Path, ConfigError)
	}
	if _, dup := ns.streams.byPath[ep.Path]; dup {
		return fmt.Errorf("stream endpoint already in use: %w", ConfigError)
	}
	dir := common.STREAM_UPLOAD
	if ep.Download != nil {
		dir = common.STREAM_DOWNLOAD
	}
	open := common.StreamOpenSubject(ns.basePath, ep.Path)
	se := &streamEndpoint{StreamEndpoint: ep, direction: dir, openSubject: open, stats: NewEndPointStats(open)}
	ns.streams.endpoints = append(ns.streams.endpoints, se)
	ns.streams.byPath[ep.Path] = se
	return nil
}

// DrainStreams stops accepting new transfers on this instance (other
// instances in the queue group keep serving opens) and waits until the active
// transfers finish or ctx ends. Call it before Shutdown for a graceful stop.
func (ns *NatService) DrainStreams(ctx context.Context) error {
	sm := ns.streams
	if sm == nil {
		return nil
	}
	sm.mu.Lock()
	sm.closing = true
	sub := sm.openSub
	sm.mu.Unlock()
	if sub != nil {
		_ = sub.Unsubscribe()
	}
	done := make(chan struct{})
	go func() { sm.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ActiveStreamTransfers returns the number of transfers in progress on this instance.
func (ns *NatService) ActiveStreamTransfers() int {
	if ns.streams == nil {
		return 0
	}
	ns.streams.mu.Lock()
	defer ns.streams.mu.Unlock()
	return ns.streams.active
}

// hasFinalMetadataEndpoints reports whether a download endpoint offers final metadata.
func (ns *NatService) hasFinalMetadataEndpoints() bool {
	if ns.streams == nil {
		return false
	}
	for _, ep := range ns.streams.endpoints {
		if ep.FinalMetadata && ep.direction == common.STREAM_DOWNLOAD {
			return true
		}
	}
	return false
}

func (ns *NatService) hasStreamEndpoints() bool {
	return ns.streams != nil && len(ns.streams.endpoints) > 0
}

func (sm *streamManager) start() error {
	nc := sm.ns.nc
	if !sm.cfg.SharedConnection {
		opts := sm.ns.nc.Opts
		opts.Name = opts.Name + "-streams"
		// Losing this connection must not end the process (the main
		// connection's ClosedHandler exits); stream opens then get "no
		// responders" while request/reply keeps working.
		opts.ClosedCB = func(c *nats.Conn) {
			log.Printf("stream connection closed: %v", c.LastError())
		}
		dedicated, err := opts.Connect()
		if err != nil {
			return fmt.Errorf("stream connection: %w", err)
		}
		nc = dedicated
		sm.ownConn = true
	}
	sm.nc = nc
	limit := int(nc.MaxPayload()) - streamwire.HeaderHeadroom
	if limit < 1024 {
		return fmt.Errorf("NATS max_payload %d is too small for streaming", nc.MaxPayload())
	}
	if sm.cfg.ChunkSize > limit {
		sm.cfg.ChunkSize = limit
	}
	xfer, err := nc.Subscribe(sm.xferPrefix+">", sm.handleTransferFrame)
	if err != nil {
		sm.closeConn()
		return fmt.Errorf("stream transfer subscription: %w", err)
	}
	// Every frame is bounded by credit; keep the client-side pending limits
	// above the worst case so NATS never drops a frame for being slow.
	worst := sm.cfg.MaxConcurrentTransfers * (sm.cfg.Window + 4) * (sm.cfg.ChunkSize + streamwire.HeaderHeadroom)
	if worst > nats.DefaultSubPendingBytesLimit {
		_ = xfer.SetPendingLimits(nats.DefaultSubPendingMsgsLimit, worst)
	}
	open, err := nc.QueueSubscribe(sm.openPrefix+">", sm.ns.queueName, sm.handleOpen)
	if err != nil {
		_ = xfer.Unsubscribe()
		sm.closeConn()
		return fmt.Errorf("stream open subscription: %w", err)
	}
	if err := nc.Flush(); err != nil {
		_ = open.Unsubscribe()
		_ = xfer.Unsubscribe()
		sm.closeConn()
		return fmt.Errorf("stream subscriptions: %w", err)
	}
	sm.mu.Lock()
	sm.xferSub, sm.openSub = xfer, open
	sm.mu.Unlock()
	log.Printf("Registered %d stream endpoint(s) on %s> (transfers on %s>)", len(sm.endpoints), sm.openPrefix, sm.xferPrefix)
	return nil
}

func (sm *streamManager) shutdown() {
	sm.mu.Lock()
	sm.closing = true
	open, xfer := sm.openSub, sm.xferSub
	active := make([]*serverTransfer, 0, len(sm.transfers))
	for _, st := range sm.transfers {
		active = append(active, st)
	}
	sm.mu.Unlock()
	if open != nil {
		_ = open.Unsubscribe()
	}
	for _, st := range active {
		st.t.Abort(503, "service shutting down", errors.New("service shutting down"))
	}
	if xfer != nil {
		_ = xfer.Unsubscribe()
	}
	sm.closeConn()
}

// closeConn flushes the aborts and closes a dedicated stream connection.
func (sm *streamManager) closeConn() {
	if sm.ownConn && sm.nc != nil {
		_ = sm.nc.FlushTimeout(2 * time.Second)
		sm.nc.Close()
	}
}

func (sm *streamManager) handleTransferFrame(m *nats.Msg) {
	id := strings.TrimPrefix(m.Subject, sm.xferPrefix)
	sm.mu.Lock()
	st := sm.transfers[id]
	sm.mu.Unlock()
	if st == nil {
		if sm.ns.debug {
			log.Printf("stream: frame for unknown transfer %q ignored", id)
		}
		return
	}
	st.t.Deliver(m)
}

func replyError(m *nats.Msg, messageID string, svcErr NatsServiceError) {
	resp := nats.Msg{Header: nats.Header{}}
	resp.Header.Set(common.STATUS, strconv.Itoa(svcErr.Status))
	if messageID != "" {
		resp.Header.Set(common.MESSAGE_ID, messageID)
	}
	resp.Data, _ = json.Marshal(svcErr)
	_ = m.RespondMsg(&resp)
}

func streamError(status int, message string, internal string) NatsServiceError {
	return NatsServiceError{Status: status, ErrorMessage: message, ApiStatusCode: status, InternalErr: internal}
}

func validReplySubject(s string) bool {
	return s != "" && !strings.ContainsAny(s, " \t\r\n*>")
}

func (sm *streamManager) handleOpen(m *nats.Msg) {
	if m.Reply == "" {
		return
	}
	messageID, userID := "", ""
	if m.Header != nil {
		messageID = m.Header.Get(common.MESSAGE_ID)
		userID = m.Header.Get(common.USER_ID)
	}
	if messageID == "" {
		messageID = uuid.New().String()
	}
	if m.Header == nil || m.Header.Get(common.STREAM_VERSION) != common.STREAM_PROTOCOL_VERSION {
		replyError(m, messageID, streamError(400, "unsupported or missing stream protocol version", "expected "+common.STREAM_VERSION+"="+common.STREAM_PROTOCOL_VERSION))
		return
	}
	if m.Header.Get(common.STREAM_OP) != common.STREAM_OP_OPEN {
		replyError(m, messageID, streamError(400, "expected an open frame", "got "+common.STREAM_OP+"="+m.Header.Get(common.STREAM_OP)))
		return
	}
	ep := sm.byPath[strings.TrimPrefix(m.Subject, sm.openPrefix)]
	if ep == nil {
		replyError(m, messageID, NewEndpointNotFoundError(m.Subject))
		return
	}
	if d := m.Header.Get(common.STREAM_DIRECTION); d != ep.direction {
		replyError(m, messageID, streamError(400, fmt.Sprintf("stream endpoint is a %s, request asked for %q", ep.direction, d), ""))
		return
	}
	peer := m.Header.Get(common.STREAM_SUBJECT)
	if !validReplySubject(peer) {
		replyError(m, messageID, streamError(400, "missing or invalid "+common.STREAM_SUBJECT, ""))
		return
	}
	declared := int64(-1)
	if v := m.Header.Get(common.STREAM_SIZE); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 0 {
			replyError(m, messageID, streamError(400, "invalid "+common.STREAM_SIZE, v))
			return
		}
		declared = n
	}
	if ep.direction == common.STREAM_UPLOAD && ep.MaxBytes > 0 && declared > ep.MaxBytes {
		replyError(m, messageID, streamError(413, fmt.Sprintf("upload of %d bytes exceeds the limit of %d", declared, ep.MaxBytes), ""))
		return
	}
	window, chunk := sm.cfg.Window, sm.cfg.ChunkSize
	if ep.direction == common.STREAM_DOWNLOAD {
		// The client is the receiver: never exceed what it can buffer.
		if v := m.Header.Get(common.STREAM_WINDOW); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n <= 0 {
				replyError(m, messageID, streamError(400, "invalid "+common.STREAM_WINDOW, v))
				return
			}
			if n < window {
				window = n
			}
		}
		if v := m.Header.Get(common.STREAM_CHUNK_SIZE); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n < 1024 {
				replyError(m, messageID, streamError(400, "invalid "+common.STREAM_CHUNK_SIZE+" (minimum 1024)", v))
				return
			}
			if n < chunk {
				chunk = n
			}
		}
	}

	id := uuid.New().String()
	role := streamwire.Receiver
	if ep.direction == common.STREAM_DOWNLOAD {
		role = streamwire.Sender
	}
	st := &serverTransfer{
		sm: sm, ep: ep, open: m, messageID: messageID, userID: userID, declared: declared,
		finalAgreed: ep.direction == common.STREAM_DOWNLOAD && ep.FinalMetadata && m.Header.Get(common.STREAM_FINAL_METADATA) == "1",
		t: streamwire.New(streamwire.Options{
			Conn: sm.nc, Role: role, ID: id, Peer: peer, ChunkSize: chunk, Window: window,
			Idle: sm.cfg.IdleTimeout, Heartbeat: sm.cfg.HeartbeatInterval, MessageID: messageID,
		}),
		window: window, chunk: chunk,
	}

	sm.mu.Lock()
	switch {
	case sm.closing:
		sm.mu.Unlock()
		replyError(m, messageID, streamError(503, "service is shutting down", ""))
		return
	case sm.active >= sm.cfg.MaxConcurrentTransfers:
		sm.mu.Unlock()
		ep.counters.busy.Add(1)
		replyError(m, messageID, streamError(503, fmt.Sprintf("stream capacity reached (%d active transfers)", sm.cfg.MaxConcurrentTransfers), ""))
		return
	}
	sm.active++
	sm.transfers[id] = st
	sm.wg.Add(1)
	sm.mu.Unlock()
	ep.counters.active.Add(1)
	go st.run()
}

type serverTransfer struct {
	sm        *streamManager
	ep        *streamEndpoint
	open      *nats.Msg
	t         *streamwire.Transfer
	messageID string
	userID    string
	declared  int64
	window    int
	chunk     int
	// finalAgreed: a download whose endpoint offers final metadata and whose client asked for it
	finalAgreed bool

	commitOnce sync.Once
	committed  atomic.Bool
	cancel     context.CancelFunc // cancels the handler's context
}

// commit sends the accept reply; called on the handler's first Read or Write.
func (st *serverTransfer) commit(req *StreamRequest) {
	st.commitOnce.Do(func() {
		h := nats.Header{}
		if st.ep.direction == common.STREAM_DOWNLOAD {
			for k, v := range req.ResponseHeader {
				if strings.HasPrefix(k, "_Stream_") {
					continue
				}
				h[k] = append([]string(nil), v...)
			}
			if req.ResponseSize >= 0 {
				h.Set(common.STREAM_SIZE, strconv.FormatInt(req.ResponseSize, 10))
			}
			if st.finalAgreed {
				h.Set(common.STREAM_FINAL_METADATA, "1")
			}
		}
		if h.Get(common.STATUS) == "" {
			h.Set(common.STATUS, "200")
		}
		h.Set(common.MESSAGE_ID, st.messageID)
		h.Set(common.STREAM_VERSION, common.STREAM_PROTOCOL_VERSION)
		h.Set(common.STREAM_OP, common.STREAM_OP_ACCEPT)
		h.Set(common.STREAM_ID, st.t.ID())
		h.Set(common.STREAM_DIRECTION, st.ep.direction)
		h.Set(common.STREAM_SUBJECT, st.sm.xferPrefix+st.t.ID())
		h.Set(common.STREAM_WINDOW, strconv.Itoa(st.window))
		h.Set(common.STREAM_CHUNK_SIZE, strconv.Itoa(st.chunk))
		st.committed.Store(true)
		if err := st.open.RespondMsg(&nats.Msg{Header: h}); err != nil {
			st.t.Abort(500, "unable to send stream accept", err)
			return
		}
		st.t.Start()
	})
}

type uploadReader struct {
	st  *serverTransfer
	req *StreamRequest
	n   int64
}

func (r *uploadReader) Read(p []byte) (int, error) {
	r.st.commit(r.req)
	n, err := r.st.t.Read(p)
	r.n += int64(n)
	if max := r.st.ep.MaxBytes; max > 0 && r.n > max {
		r.st.t.Abort(413, fmt.Sprintf("upload exceeds the limit of %d bytes", max), fmt.Errorf("%w: upload too large", common.ErrStreamIncomplete))
		err = r.st.t.Err()
	} else if err == io.EOF && r.st.declared >= 0 && r.n != r.st.declared {
		r.st.t.Abort(400, fmt.Sprintf("upload announced %d bytes but sent %d", r.st.declared, r.n), common.ErrStreamIncomplete)
		err = r.st.t.Err()
	}
	if err != nil && err != io.EOF {
		r.st.cancel() // the handler's context is cancelled before it sees the failure
	}
	return n, err
}

type downloadWriter struct {
	st  *serverTransfer
	req *StreamRequest
}

func (w *downloadWriter) Write(p []byte) (int, error) {
	w.st.commit(w.req)
	n, err := w.st.t.Write(p)
	if err != nil {
		w.st.cancel() // the handler's context is cancelled before it sees the failure
	}
	return n, err
}

func (st *serverTransfer) release() {
	sm := st.sm
	sm.mu.Lock()
	delete(sm.transfers, st.t.ID())
	sm.active--
	sm.mu.Unlock()
	st.ep.counters.active.Add(-1)
	sm.wg.Done()
}

// statusOf maps a failed transfer to the status recorded in stats.
func (st *serverTransfer) statusOf(err error) int {
	var abort *streamwire.AbortError
	var local *streamwire.StatusError
	switch {
	case errors.As(err, &abort):
		st.ep.counters.cancelled.Add(1)
		if abort.Status > 0 {
			return abort.Status
		}
		return 499
	case errors.Is(err, common.ErrStreamIdleTimeout):
		st.ep.counters.idle.Add(1)
		return 408
	case errors.Is(err, common.ErrStreamChecksum):
		st.ep.counters.checksum.Add(1)
		return 400
	case errors.Is(err, common.ErrStreamProtocol):
		st.ep.counters.protocol.Add(1)
		return 400
	case errors.As(err, &local):
		return local.Status
	}
	return 500
}

func (st *serverTransfer) run() {
	start := time.Now()
	status := 500
	defer func() {
		if r := recover(); r != nil {
			log.Printf("ERROR: stream handler %s panicked: %v\n%s", st.ep.openSubject, r, debug.Stack())
			if st.committed.Load() {
				st.t.Abort(500, "stream handler failed", fmt.Errorf("panic: %v", r))
			} else {
				replyError(st.open, st.messageID, streamError(500, "stream handler failed", fmt.Sprint(r)))
				st.t.Fail(errors.New("handler panic"))
			}
			status = 500
		}
		st.t.Stop()
		st.release()
		st.ep.counters.bytes.Add(st.t.Bytes())
		st.ep.stats.AddTransactionLatencyWithStatus(time.Since(start).Microseconds(), status)
	}()

	ctx, cancel := context.WithCancel(context.Background())
	st.cancel = cancel
	defer cancel()
	go func() {
		select {
		case <-st.t.Done():
			cancel()
		case <-ctx.Done():
		}
	}()
	req := &StreamRequest{
		Body: st.open.Data, Header: st.open.Header, Path: st.open.Subject,
		MessageId: st.messageID, UserId: st.userID, Logger: createLogger(st.messageID),
		DeclaredSize: st.declared, ResponseHeader: nats.Header{}, ResponseSize: -1, ctx: ctx,
		finalAgreed: st.finalAgreed,
	}
	if st.ep.direction == common.STREAM_UPLOAD {
		status = st.runUpload(req)
	} else {
		status = st.runDownload(req)
	}
	if st.sm.ns.debug {
		req.Logger.Printf("stream %s %s: status %d, %d bytes in %s", st.ep.direction, st.ep.openSubject, status, st.t.Bytes(), time.Since(start).Round(time.Millisecond))
	}
}

func (st *serverTransfer) runUpload(req *StreamRequest) int {
	reader := &uploadReader{st: st, req: req}
	svcErr := st.ep.Upload(req, reader)
	if !st.committed.Load() {
		// The handler answered without accepting the body: ordinary reply.
		if svcErr == nil {
			e := streamError(500, "upload handler returned without reading the body", "")
			svcErr = &e
		}
		replyError(st.open, st.messageID, *svcErr)
		st.t.Fail(errors.New("upload rejected before commit"))
		return svcErr.Status
	}
	if err := st.t.Err(); err != nil {
		return st.statusOf(err)
	}
	if svcErr == nil && !st.t.EOF() {
		e := streamError(500, "upload handler returned before reading the whole body", "")
		svcErr = &e
	}
	h := nats.Header{}
	var body []byte
	status := 200
	if svcErr != nil {
		status = svcErr.Status
		h.Set(common.STATUS, strconv.Itoa(status))
		body, _ = json.Marshal(svcErr)
	} else {
		for k, v := range req.ResponseHeader {
			if strings.HasPrefix(k, "_Stream_") {
				continue
			}
			h[k] = append([]string(nil), v...)
		}
		if h.Get(common.STATUS) == "" {
			h.Set(common.STATUS, "200")
		}
		status, _ = strconv.Atoi(h.Get(common.STATUS))
		body = req.ResponseBody
		if len(body) > st.chunk {
			e := streamError(500, fmt.Sprintf("upload result body of %d bytes exceeds %d", len(body), st.chunk), "")
			status = 500
			h = nats.Header{}
			h.Set(common.STATUS, "500")
			body, _ = json.Marshal(e)
		}
	}
	h.Set(common.MESSAGE_ID, st.messageID)
	h.Set(common.STREAM_BYTES, strconv.FormatInt(st.t.Bytes(), 10))
	h.Set(common.STREAM_SHA256, st.t.SHA256())
	if st.t.EOF() {
		h.Set(common.STREAM_EOF, "true")
	}
	if !st.t.SendResult(h, body) {
		return st.statusOf(st.t.Err())
	}
	return status
}

func (st *serverTransfer) runDownload(req *StreamRequest) int {
	writer := &downloadWriter{st: st, req: req}
	svcErr := st.ep.Download(req, writer)
	if !st.committed.Load() {
		if svcErr != nil {
			replyError(st.open, st.messageID, *svcErr)
			st.t.Fail(errors.New("download rejected before commit"))
			return svcErr.Status
		}
		st.commit(req) // empty body
	}
	if err := st.t.Err(); err != nil {
		return st.statusOf(err)
	}
	if svcErr != nil {
		body, _ := json.Marshal(svcErr)
		st.t.AbortWithBody(svcErr.Status, body, &streamwire.StatusError{Status: svcErr.Status, Message: svcErr.ErrorMessage})
		return svcErr.Status
	}
	if st.finalAgreed && len(req.FinalHeader) > 0 {
		if n := common.FinalMetadataSize(req.FinalHeader); n > common.MaxFinalMetadataBytes {
			e := streamError(500, fmt.Sprintf("final metadata of %d bytes exceeds %d", n, common.MaxFinalMetadataBytes), "")
			body, _ := json.Marshal(e)
			st.t.AbortWithBody(500, body, &streamwire.StatusError{Status: 500, Message: e.ErrorMessage})
			return 500
		}
		st.t.SetFinalMetadata(req.FinalHeader)
	}
	if err := st.t.CloseWrite(); err != nil {
		return st.statusOf(err)
	}
	if err := st.t.WaitAcked(); err != nil {
		return st.statusOf(err)
	}
	st.t.Complete()
	return 200
}

// ---- discovery, documentation and stats integration ----

func (sm *streamManager) docs() []StreamEndpointDoc {
	docs := make([]StreamEndpointDoc, 0, len(sm.endpoints))
	for _, ep := range sm.endpoints {
		docs = append(docs, StreamEndpointDoc{
			Path: ep.Path, OpenSubject: ep.openSubject, Direction: ep.direction, Protocol: StreamProtocolV1,
			Description: ep.Description, Headers: ep.Headers, Response: ep.Response, MaxBytes: ep.MaxBytes,
			ChunkSize: sm.cfg.ChunkSize, Window: sm.cfg.Window, MaxConcurrentTransfers: sm.cfg.MaxConcurrentTransfers,
			FinalMetadata: ep.FinalMetadata && ep.direction == common.STREAM_DOWNLOAD,
		})
	}
	return docs
}

func (sm *streamManager) statsSnapshots() ([]EndpointStatsSnapshot, []StreamStatsSnapshot) {
	eps := make([]EndpointStatsSnapshot, 0, len(sm.endpoints))
	streams := make([]StreamStatsSnapshot, 0, len(sm.endpoints))
	for _, ep := range sm.endpoints {
		eps = append(eps, ep.stats.GetStats())
		streams = append(streams, StreamStatsSnapshot{
			Subject: ep.openSubject, Direction: ep.direction,
			Active: ep.counters.active.Load(), Bytes: ep.counters.bytes.Load(),
			BusyRejections: ep.counters.busy.Load(), Cancelled: ep.counters.cancelled.Load(),
			IdleTimeouts: ep.counters.idle.Load(), ChecksumFailures: ep.counters.checksum.Load(),
			ProtocolErrors: ep.counters.protocol.Load(),
		})
	}
	return eps, streams
}
