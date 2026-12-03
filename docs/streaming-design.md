# Opt-in streaming: design

Status: implemented on `feat/opt-in-streaming` (local only). This note was
written before the code; [streaming.md](streaming.md) is the user guide and
holds the compatibility evidence.

## Goal

Let a service move files of any size through NATS with bounded memory, without
changing anything for the services and clients that use the library today.

## What the existing library already gives us (and what we reuse)

| Capability | Where | Reused by streaming as |
|---|---|---|
| Service constructor, one NATS connection, queue group | `New`, `NewLowLevel*` | Same `*NatService`, same connection, same `queueName` for the stream open subscription |
| Endpoint registration with documentation | `AddEndpointWithDoc`, `HeaderDoc`, `ResponseDoc` | `AddStreamEndpoint` takes the same doc types |
| Discovery `_discovery.all`, docs `<base>._api_docs`, stats `<base>._stats` | `discovery.go` | Same subjects and handlers; stream information is added **only** when a stream endpoint is registered |
| Per-endpoint stats | `EndPointStats` | One `EndPointStats` per stream endpoint, reported in the same `endpoints` list |
| Error body and `status` header | `NatsServiceError` | Every stream rejection or abort carries the same JSON and header |
| Correlation headers | `_Message_Id`, `_User_Id` | Sent and logged the same way |
| Service-owned subjects outside the routed prefix | chunk responder `<base>_.chunked_<uuid>` | Stream subjects live under the same `<base>_.` prefix, so the routed `<base>.>` subscription never sees them |
| Client from env or existing connection | `NewClient`, `NewClientFromConnection` | `Upload`/`Download` are methods on the same `*Client` |

## Public API added (all additive)

Server, package `nats_service`:

```go
type StreamConfig struct {
    ChunkSize              int           // default 256 KiB, capped by the server's max_payload
    Window                 int           // chunks in flight per transfer; default 8
    MaxConcurrentTransfers int           // per instance; default 16; extra opens get 503
    IdleTimeout            time.Duration // default 30s without any frame from the peer
    HeartbeatInterval      time.Duration // default 5s
    SharedConnection       bool          // default false: stream traffic gets its own connection
}
func (ns *NatService) EnableStreaming(cfg StreamConfig) error
func (ns *NatService) AddStreamEndpoint(ep StreamEndpoint) error // requires EnableStreaming
func (ns *NatService) DrainStreams(ctx context.Context) error   // optional, before Shutdown
func (ns *NatService) ActiveStreamTransfers() int

type StreamEndpoint struct {
    Path        string // dot-separated literal tokens; no wildcards or :params
    Description string
    Headers     []HeaderDoc
    Response    *ResponseDoc
    MaxBytes    int64 // uploads: 0 = unlimited
    Upload      UploadHandlerFunc   // exactly one of Upload / Download
    Download    DownloadHandlerFunc
}
type UploadHandlerFunc   func(req *StreamRequest, body io.Reader) *NatsServiceError
type DownloadHandlerFunc func(req *StreamRequest, body io.Writer) *NatsServiceError
type StreamRequest struct {
    Body []byte; Header nats.Header; Path, MessageId, UserId string; Logger *log.Logger
    DeclaredSize   int64       // upload size announced by the client, -1 if unknown
    ResponseHeader nats.Header // copied to the client
    ResponseBody   []byte      // upload result body (must fit one message)
    ResponseSize   int64       // download size to announce, -1 if unknown
}
func (r *StreamRequest) Context() context.Context // cancelled on client cancel, timeout or shutdown
```

Discovery types (new wrappers, legacy structs untouched): `ServiceInfoWithCapabilities`,
`ApiDocsWithStreams`, `StreamEndpointDoc`, `InstanceStatsWithStreams`,
`StreamStatsSnapshot`, constant `StreamCapabilityV1 = "stream/1"`.

Client, package `nats_service_client`:

```go
func (cl *Client) Upload(ctx context.Context, subject string, header Header, body io.Reader, opts *StreamOptions) (*StreamResult, *nats_service.NatsServiceError, error)
func (cl *Client) Download(ctx context.Context, subject string, header Header, w io.Writer, opts *StreamOptions) (*StreamResult, *nats_service.NatsServiceError, error)
func (cl *Client) GetStreamEndpoints(basePath string, timeout time.Duration) ([]nats_service.StreamEndpointDoc, error)
```

The three return values follow `DoRequest`: `*NatsServiceError` when the service
rejected the open or answered an upload with an error; `error` for transport,
timeout, cancellation, checksum and protocol failures, and `*StreamAbortError`
(unwraps to `ErrStreamAborted`) when the service aborted a transfer after it
started. Client defaults are exported as `DefaultStream*` constants.

Shared, package `nats_service_common`: `_Stream_*` header names, `StreamOpenSubject(base, path)`,
and sentinel errors (`ErrStreamNotSupported`, `ErrStreamIdleTimeout`, `ErrStreamChecksum`,
`ErrStreamProtocol`, `ErrStreamIncomplete`, `ErrStreamAborted`).

Placement: the same module and existing packages (the server API needs the
`NatService` internals that discovery and stats use); the frame engine shared by
both sides is in `internal/streamwire`. No new `go.mod`, no new dependency.

## Protocol v1 (summary; full spec in streaming.md)

Subjects:

- open: `<base>_.stream.v1.open.<path>`, queue subscription with the service's queue group;
- transfer: `<base>_.stream.v1.xfer.<instanceKey>.<transferId>`, one plain wildcard
  subscription per instance. The open reply names this subject, so every later
  frame of the transfer reaches the instance that accepted it, whatever the
  number of instances in the queue group;
- client side: a fresh `_INBOX` subscription per transfer.

Frames are NATS messages; control data travels in `_Stream_*` headers, payload
bytes are raw. Operations: `open`, `accept`, `data`, `ack`, `ping`, `abort`, `result`.

- The receiver grants credit: the sender may send sequence `s` only when
  `s <= acked + window`. Acks are cumulative and sent after the application has
  consumed the chunk, so the receiver never holds more than `window` chunks.
- Sequences are contiguous; a gap, duplicate, oversize chunk or credit
  violation aborts the transfer (no retransmission, no replay).
- The final `data` frame carries `_Stream_Eof`, total bytes and SHA-256 hex;
  the receiver verifies both before reporting end of stream.
- Both sides send a heartbeat (`ping`, or a repeated `ack`) when idle; no frame
  for `IdleTimeout` aborts the transfer and frees its resources. The sender's
  ping carries its last sequence, so frames lost at the end of the window are
  detected instead of both sides waiting forever (found in validation).
- Cancellation: `abort` with a `status` header and a `NatsServiceError` body,
  in either direction.
- The open reply is deferred until the handler commits (first `Read`/`Write`) or
  returns, so a handler's authorization error is an ordinary error reply and no
  file bytes move before the application accepted the request.
- Upload success (`result` with 2xx) is sent only after the handler returned nil
  **and** the full body was read and verified.

## Resource bounds

Per instance, independent of file size:

- stream traffic uses a second connection with the service connection's options
  (opt out with `SharedConnection`), so file data never queues ahead of
  request/reply replies on one TCP connection;
- uploads: at most `Window x ChunkSize` buffered per transfer (8 x 256 KiB = 2 MiB);
- downloads: one `ChunkSize` assembly buffer per transfer; NATS output is
  blocked by credit, so at most `Window` chunks are in flight;
- at most `MaxConcurrentTransfers` transfers (16 x 2 MiB = 32 MiB by default);
  extra opens get 503 immediately (no queueing, no retry by the library).

Client per transfer: upload one chunk; download `Window x ChunkSize`.

## Compatibility strategy

- No existing exported identifier, signature, default, subject, header, or
  error changes; legacy structs gain no fields (stream data uses new wrapper types).
- `EnableStreaming` + `AddStreamEndpoint` are the only way to activate streaming.
  Without them `Start` registers exactly the same subscriptions as before and
  discovery/docs/stats replies are byte-identical.
- `Start` additionally accepts a service whose only endpoints are stream
  endpoints (before, zero endpoints was an error and it still is).
- Legacy clients never see stream endpoints in `endpoints`; they are listed in a
  separate `streams` array that only appears for opt-in services.
- A legacy client sending a request to a stream subject gets a normal 400
  `NatsServiceError`; a new client opening a stream on a legacy service gets
  `ErrStreamNotSupported` (NATS "no responders").
- Application authorization stays in the handler (API keys or account headers
  arrive in `req.Header` exactly as in `NatsMessage.Header`). NATS
  authentication and the unguessable transfer ids are not a substitute.
- Exactly-once is not claimed: on any failure the client returns an error and
  never re-sends; the handler decides what a partial upload means.
- The pre-existing chunking defects stay out of this branch (separate review).
