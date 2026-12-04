package nats_service_client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/transactrx/nats-service/internal/streamwire"
	nats_service "github.com/transactrx/nats-service/pkg/nats-service"
	common "github.com/transactrx/nats-service/pkg/nats-service-common"
)

// Opt-in streaming client (protocol v1). See docs/streaming.md.

// Client-side streaming defaults.
const (
	DefaultStreamOpenTimeout       = 30 * time.Second
	DefaultStreamIdleTimeout       = 30 * time.Second
	DefaultStreamHeartbeatInterval = 5 * time.Second
	DefaultStreamDownloadWindow    = 8
	DefaultStreamMaxChunkSize      = 256 * 1024
)

// StreamOptions tunes one Upload or Download. A nil *StreamOptions selects the defaults.
type StreamOptions struct {
	// CorrelationId becomes the _Message_Id header; a UUID is generated when empty.
	CorrelationId string
	// Body is a small open payload (for example JSON metadata); it is not the stream.
	Body []byte
	// DeclaredSize announces the upload size; the service rejects a different
	// actual size. Zero or negative means not announced.
	DeclaredSize int64
	// Window is how many chunks a download may have in flight (client memory
	// is at most Window x chunk size). Default 8.
	Window int
	// MaxChunkSize is the largest download chunk this client accepts. Default 256 KiB.
	MaxChunkSize int
	// OpenTimeout bounds the wait for the service to accept or reject the
	// stream (the handler's authorization runs before it accepts). Default 30s.
	OpenTimeout time.Duration
	// IdleTimeout aborts the transfer when no frame arrives from the service
	// for this long. Default 30s.
	IdleTimeout time.Duration
	// HeartbeatInterval is how often an idle client sends a keepalive. Default 5s.
	HeartbeatInterval time.Duration
	// FinalMetadata (Download only) asks the endpoint for final metadata, the opt-in extension of protocol v1:
	// application headers the service sends after the last byte (for example a checksum it computed while sending).
	// StreamResult.FinalMetadata reports whether the service agreed; a service or endpoint without the extension
	// streams exactly as before and delivers none. Default false: the open is unchanged.
	FinalMetadata bool
}

func (o *StreamOptions) withDefaults() StreamOptions {
	var r StreamOptions
	if o != nil {
		r = *o
	}
	if strings.TrimSpace(r.CorrelationId) == "" {
		r.CorrelationId = uuid.New().String()
	}
	if r.Window <= 0 {
		r.Window = DefaultStreamDownloadWindow
	}
	if r.Window > streamwire.MaxWindow {
		r.Window = streamwire.MaxWindow
	}
	if r.MaxChunkSize <= 0 {
		r.MaxChunkSize = DefaultStreamMaxChunkSize
	}
	if r.OpenTimeout <= 0 {
		r.OpenTimeout = DefaultStreamOpenTimeout
	}
	if r.IdleTimeout <= 0 {
		r.IdleTimeout = DefaultStreamIdleTimeout
	}
	if r.HeartbeatInterval <= 0 {
		r.HeartbeatInterval = DefaultStreamHeartbeatInterval
	}
	if r.HeartbeatInterval >= r.IdleTimeout {
		r.HeartbeatInterval = r.IdleTimeout / 3
	}
	return r
}

// StreamResult describes a completed transfer.
type StreamResult struct {
	Status    int
	Header    Header
	Body      []byte // upload: the service's result body
	Bytes     int64  // bytes transferred, as verified by the receiving side
	SHA256    string // lowercase hex SHA-256 of the transferred bytes
	Size      int64  // download: size announced by the service, -1 if none
	MessageId string
	// FinalMetadata (download) is true when the client asked for final metadata and the service agreed on its
	// accept. False means none was delivered: not asked, or the service, its library version or the endpoint does
	// not offer it. A caller that needs a value only final metadata carries must treat false as "not delivered".
	FinalMetadata bool
	// Trailer holds the final metadata when FinalMetadata is true (possibly empty). It is set only after every byte
	// arrived and the stream's byte count and SHA-256 verified; nil otherwise.
	Trailer Header
}

// Upload streams body to a stream upload endpoint. subject is the endpoint's
// openSubject from discovery (nats_service_common.StreamOpenSubject).
//
// Returns a result when the service verified every byte and its handler
// succeeded; a service error when the service rejected or failed the upload;
// otherwise an error (cancellation, idle timeout, checksum, protocol, or
// ErrStreamNotSupported when nothing serves the subject). Nothing is retried:
// after a failure the service may have processed part of the stream.
func (cl *Client) Upload(ctx context.Context, subject string, header Header, body io.Reader, opts *StreamOptions) (*StreamResult, *nats_service.NatsServiceError, error) {
	o := opts.withDefaults()
	t := streamwire.New(streamwire.Options{
		Conn: cl.nc, Role: streamwire.Sender, ChunkSize: o.MaxChunkSize, Window: 1,
		Idle: o.IdleTimeout, Heartbeat: o.HeartbeatInterval, MessageID: o.CorrelationId,
	})
	inbox := cl.nc.NewInbox()
	sub, err := cl.nc.Subscribe(inbox, t.Deliver)
	if err != nil {
		return nil, nil, fmt.Errorf("stream inbox subscription: %w", err)
	}
	defer sub.Unsubscribe()

	open := cl.streamOpenMsg(subject, header, inbox, common.STREAM_UPLOAD, o)
	if o.DeclaredSize > 0 {
		open.Header.Set(common.STREAM_SIZE, strconv.FormatInt(o.DeclaredSize, 10))
	}
	accept, svcErr, err := cl.openStream(ctx, open, o)
	if err != nil || svcErr != nil {
		return nil, svcErr, err
	}
	window, _ := strconv.Atoi(accept.Header.Get(common.STREAM_WINDOW))
	chunk, _ := strconv.Atoi(accept.Header.Get(common.STREAM_CHUNK_SIZE))
	maxChunk := int(cl.nc.MaxPayload()) - streamwire.HeaderHeadroom
	if window <= 0 || chunk <= 0 || chunk > maxChunk {
		return nil, nil, fmt.Errorf("%w: invalid accept (window %q, chunk %q)", common.ErrStreamProtocol, accept.Header.Get(common.STREAM_WINDOW), accept.Header.Get(common.STREAM_CHUNK_SIZE))
	}
	t.Configure(accept.Header.Get(common.STREAM_ID), accept.Header.Get(common.STREAM_SUBJECT), window, chunk)
	t.Start()
	defer t.Stop()
	stopWatch := watchCancel(ctx, t)
	defer stopWatch()

	_, copyErr := io.Copy(t, body)
	if copyErr == nil {
		copyErr = t.CloseWrite()
	} else if t.Err() == nil {
		// The caller's reader failed: tell the service the upload is abandoned.
		t.Abort(499, "client could not read the upload source", copyErr)
	}
	<-t.Done()

	if res := t.Result(); res != nil {
		status, _ := strconv.Atoi(res.Header.Get(common.STATUS))
		if status < 200 || status >= 300 {
			return nil, parseServiceError(res.Data, status), nil
		}
		result := &StreamResult{
			Status: status, Header: streamHeader(res.Header), Body: res.Data, Size: -1,
			SHA256: res.Header.Get(common.STREAM_SHA256), MessageId: res.Header.Get(common.MESSAGE_ID),
		}
		result.Bytes, _ = strconv.ParseInt(res.Header.Get(common.STREAM_BYTES), 10, 64)
		if res.Header.Get(common.STREAM_EOF) != "true" || result.Bytes != t.Bytes() || result.SHA256 != t.SHA256() {
			return result, nil, fmt.Errorf("%w: service verified %d bytes sha256 %s, client sent %d bytes sha256 %s",
				common.ErrStreamChecksum, result.Bytes, result.SHA256, t.Bytes(), t.SHA256())
		}
		return result, nil, nil
	}
	return nil, nil, streamFailure(ctx, t.Err(), copyErr)
}

// Download streams a download endpoint's body into w. Bytes are written to w
// as they arrive; on failure w may hold a partial body and must be discarded.
// A nil error means every byte arrived and its count and SHA-256 matched.
func (cl *Client) Download(ctx context.Context, subject string, header Header, w io.Writer, opts *StreamOptions) (*StreamResult, *nats_service.NatsServiceError, error) {
	o := opts.withDefaults()
	maxChunk := int(cl.nc.MaxPayload()) - streamwire.HeaderHeadroom
	if o.MaxChunkSize > maxChunk {
		o.MaxChunkSize = maxChunk
	}
	t := streamwire.New(streamwire.Options{
		Conn: cl.nc, Role: streamwire.Receiver, ChunkSize: o.MaxChunkSize, Window: o.Window,
		Idle: o.IdleTimeout, Heartbeat: o.HeartbeatInterval, MessageID: o.CorrelationId,
	})
	inbox := cl.nc.NewInbox()
	sub, err := cl.nc.Subscribe(inbox, t.Deliver)
	if err != nil {
		return nil, nil, fmt.Errorf("stream inbox subscription: %w", err)
	}
	defer sub.Unsubscribe()
	pendingBytes := (o.Window + 4) * (o.MaxChunkSize + streamwire.HeaderHeadroom)
	if pendingBytes > nats.DefaultSubPendingBytesLimit {
		_ = sub.SetPendingLimits(nats.DefaultSubPendingMsgsLimit, pendingBytes)
	}

	open := cl.streamOpenMsg(subject, header, inbox, common.STREAM_DOWNLOAD, o)
	open.Header.Set(common.STREAM_WINDOW, strconv.Itoa(o.Window))
	open.Header.Set(common.STREAM_CHUNK_SIZE, strconv.Itoa(o.MaxChunkSize))
	if o.FinalMetadata {
		open.Header.Set(common.STREAM_FINAL_METADATA, "1")
	}
	accept, svcErr, err := cl.openStream(ctx, open, o)
	if err != nil || svcErr != nil {
		return nil, svcErr, err
	}
	t.Configure(accept.Header.Get(common.STREAM_ID), accept.Header.Get(common.STREAM_SUBJECT), 0, 0)
	t.Start()
	defer t.Stop()
	stopWatch := watchCancel(ctx, t)
	defer stopWatch()

	status, _ := strconv.Atoi(accept.Header.Get(common.STATUS))
	result := &StreamResult{Status: status, Header: streamHeader(accept.Header), Size: -1, MessageId: accept.Header.Get(common.MESSAGE_ID)}
	if v := accept.Header.Get(common.STREAM_SIZE); v != "" {
		result.Size, _ = strconv.ParseInt(v, 10, 64)
	}
	result.FinalMetadata = o.FinalMetadata && accept.Header.Get(common.STREAM_FINAL_METADATA) == "1"

	_, drainErr := t.Drain(w)
	if drainErr != nil {
		var werr *streamwire.WriteError
		if errors.As(drainErr, &werr) {
			t.Abort(499, "client could not write the download", werr.Err)
			return nil, nil, drainErr
		}
		return nil, nil, streamFailure(ctx, t.Err(), nil)
	}
	t.Complete()
	result.Bytes, result.SHA256 = t.Bytes(), t.SHA256()
	if result.FinalMetadata {
		result.Trailer = streamHeader(t.FinalMetadata())
	}
	if result.Size >= 0 && result.Size != result.Bytes {
		return result, nil, fmt.Errorf("%w: service announced %d bytes and sent %d", common.ErrStreamIncomplete, result.Size, result.Bytes)
	}
	return result, nil, nil
}

// GetStreamEndpoints returns the stream endpoints a service documents in its
// _api_docs reply (empty for services without streaming).
func (cl *Client) GetStreamEndpoints(basePath string, timeout time.Duration) ([]nats_service.StreamEndpointDoc, error) {
	resp, svcErr, err := cl.DoRequest("", basePath+"."+nats_service.ApiDocsSubjectSuffix, nil, nil, timeout)
	if err != nil {
		return nil, err
	}
	if svcErr != nil {
		return nil, fmt.Errorf("service error: %s (status %d)", svcErr.ErrorMessage, svcErr.Status)
	}
	var docs nats_service.ApiDocsWithStreams
	if err := json.Unmarshal(resp.Data, &docs); err != nil {
		return nil, fmt.Errorf("failed to parse API docs: %w", err)
	}
	return docs.Streams, nil
}

func (cl *Client) streamOpenMsg(subject string, header Header, inbox, direction string, o StreamOptions) *nats.Msg {
	m := &nats.Msg{Subject: subject, Header: nats.Header{}, Data: o.Body}
	for key, values := range header {
		for _, v := range values {
			m.Header.Add(key, v)
		}
	}
	m.Header.Set(common.MESSAGE_ID, o.CorrelationId)
	m.Header.Set(common.USER_ID, cl.nc.Opts.User)
	m.Header.Set(common.STREAM_VERSION, common.STREAM_PROTOCOL_VERSION)
	m.Header.Set(common.STREAM_OP, common.STREAM_OP_OPEN)
	m.Header.Set(common.STREAM_DIRECTION, direction)
	m.Header.Set(common.STREAM_SUBJECT, inbox)
	return m
}

func (cl *Client) openStream(ctx context.Context, open *nats.Msg, o StreamOptions) (*nats.Msg, *nats_service.NatsServiceError, error) {
	octx, cancel := context.WithTimeout(ctx, o.OpenTimeout)
	defer cancel()
	reply, err := cl.nc.RequestMsgWithContext(octx, open)
	if err != nil {
		switch {
		case errors.Is(err, nats.ErrNoResponders):
			return nil, nil, fmt.Errorf("%w: %s: %v", common.ErrStreamNotSupported, open.Subject, err)
		case ctx.Err() != nil:
			return nil, nil, ctx.Err()
		}
		return nil, nil, fmt.Errorf("stream open %s: %w", open.Subject, err)
	}
	if reply.Header != nil && reply.Header.Get(common.STREAM_OP) == common.STREAM_OP_ACCEPT &&
		reply.Header.Get(common.STREAM_VERSION) == common.STREAM_PROTOCOL_VERSION {
		if reply.Header.Get(common.STREAM_ID) == "" || reply.Header.Get(common.STREAM_SUBJECT) == "" {
			return nil, nil, fmt.Errorf("%w: accept without %s or %s", common.ErrStreamProtocol, common.STREAM_ID, common.STREAM_SUBJECT)
		}
		return reply, nil, nil
	}
	status := 0
	if reply.Header != nil {
		status, _ = strconv.Atoi(reply.Header.Get(common.STATUS))
	}
	return nil, parseServiceError(reply.Data, status), nil
}

// watchCancel aborts the transfer when ctx ends; the returned func stops watching.
func watchCancel(ctx context.Context, t *streamwire.Transfer) func() {
	stop := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			t.Abort(499, "cancelled by client", ctx.Err())
		case <-t.Done():
		case <-stop:
		}
	}()
	return func() { close(stop) }
}

func parseServiceError(data []byte, status int) *nats_service.NatsServiceError {
	e := &nats_service.NatsServiceError{}
	if err := json.Unmarshal(data, e); err != nil || e.Status == 0 {
		e = &nats_service.NatsServiceError{Status: status, ErrorMessage: string(data), ApiStatusCode: status}
	}
	return e
}

func streamFailure(ctx context.Context, terminal, local error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var abort *streamwire.AbortError
	if errors.As(terminal, &abort) {
		e := parseServiceError(abort.Body, abort.Status)
		return &StreamAbortError{Status: abort.Status, ServiceError: e}
	}
	if terminal == nil || terminal == streamwire.ErrDone {
		if local != nil {
			return local
		}
		return common.ErrStreamIncomplete
	}
	return terminal
}

// StreamAbortError is returned when the service aborted a transfer after it
// started (handler failure, shutdown, limits, protocol violation detected by
// the service). It unwraps to nats_service_common.ErrStreamAborted.
type StreamAbortError struct {
	Status       int
	ServiceError *nats_service.NatsServiceError
}

func (e *StreamAbortError) Error() string {
	return fmt.Sprintf("%v: status %d: %s", common.ErrStreamAborted, e.Status, e.ServiceError.ErrorMessage)
}
func (e *StreamAbortError) Unwrap() error { return common.ErrStreamAborted }

func streamHeader(h nats.Header) Header {
	out := Header{}
	for k, v := range h {
		if strings.HasPrefix(k, "_Stream_") {
			continue
		}
		for _, x := range v {
			out.Add(k, x)
		}
	}
	return out
}
