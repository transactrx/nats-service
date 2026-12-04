# Opt-in streaming (protocol v1)

Streaming moves files of any size between a client and a service with memory
bounded by chunk size, window and concurrency, never by file size. It is an
extension: a service that does not call `EnableStreaming` behaves exactly as
before, byte for byte (see [Compatibility evidence](#compatibility-evidence)).

Design rationale: [streaming-design.md](streaming-design.md).

- [When to use it](#when-to-use-it)
- [Service example](#service-example)
- [Client example](#client-example)
- [Discovery, documentation and statistics](#discovery-documentation-and-statistics)
- [Failure semantics](#failure-semantics)
- [Resource bounds and tuning](#resource-bounds-and-tuning)
- [Final metadata (opt-in)](#final-metadata-opt-in): values a download learns only after its last byte, such as a checksum
- [Protocol specification](#protocol-specification) (for other implementations, such as the Java client)
- [Compatibility evidence](#compatibility-evidence)
- [Streaming correctness and memory results](#streaming-correctness-and-memory-results)
- [Adopting it in backend-files](#adopting-it-in-backend-files)
- [Limitations](#limitations)

## When to use it

Use the existing request/reply endpoints (`AddEndpoint…` and `DoRequest`) for
messages. Use a stream endpoint when a body can be large: an upload the service
should consume progressively (`io.Reader`), or a download it should produce
progressively (`io.Writer`). Both kinds of endpoint live in the same
`NatService`, on the same base path, discovery entry, docs and stats.

## Service example

```go
svc, err := nats_service.New("files.api") // NATS_URL, NATS_QUEUE_NAME as today
if err != nil { log.Fatal(err) }

// Request/reply endpoints are registered exactly as before.
_ = svc.AddEndpointWithDoc("ping", "Health check", nil, nil, nil, ping)

// Streaming is off until enabled explicitly. Zero values pick the defaults.
if err := svc.EnableStreaming(nats_service.StreamConfig{MaxConcurrentTransfers: 16}); err != nil {
    log.Fatal(err)
}

err = svc.AddStreamEndpoint(nats_service.StreamEndpoint{
    Path:        "files.upload",
    Description: "Upload a file (header X-Api-Key, header fileName)",
    Headers:     []nats_service.HeaderDoc{{Name: "X-Api-Key", Required: true}, {Name: "fileName", Required: true}},
    Response:    &nats_service.ResponseDoc{ContentType: "application/json"},
    MaxBytes:    5 << 30,
    Upload: func(req *nats_service.StreamRequest, body io.Reader) *nats_service.NatsServiceError {
        // Application authorization, exactly as in a request/reply handler.
        if !validKey(req.Header.Get("X-Api-Key")) {
            e := nats_service.NewAuthorizationError("invalid api key", 4031, nil)
            return &e // ordinary error reply: no file bytes were sent
        }
        tmp, _ := os.CreateTemp(dir, "upload-*")
        defer os.Remove(tmp.Name())
        // Read returns io.EOF only after byte count and SHA-256 were verified.
        if _, err := io.Copy(tmp, body); err != nil {
            e := nats_service.NewServerError("upload failed", 5001, err)
            return &e // never commit a body whose read failed
        }
        tmp.Close()
        _ = os.Rename(tmp.Name(), finalPath(req.Header.Get("fileName")))
        req.ResponseBody = []byte(`{"stored":true}`)
        return nil
    },
})

err = svc.AddStreamEndpoint(nats_service.StreamEndpoint{
    Path: "files.download",
    Download: func(req *nats_service.StreamRequest, body io.Writer) *nats_service.NatsServiceError {
        f, err := os.Open(pathFor(req.Header.Get("fileId")))
        if err != nil {
            e := nats_service.NatsServiceError{Status: 404, ErrorMessage: "file not found", ApiStatusCode: 4041}
            return &e // before the first Write: ordinary error reply
        }
        defer f.Close()
        st, _ := f.Stat()
        req.ResponseSize = st.Size()                           // optional, verified by the client
        req.ResponseHeader.Set("Content-Type", "application/pdf") // before the first Write
        if _, err := io.Copy(body, f); err != nil {           // blocks while the client is slow
            e := nats_service.NewServerError("read failed", 5002, err)
            return &e // after the first Write: the client receives an abort
        }
        return nil
    },
})

_ = svc.Start()
// Graceful stop: stop taking new transfers, let active ones finish, then Shutdown.
ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
_ = svc.DrainStreams(ctx)
cancel()
_ = svc.Shutdown()
```

`req.Context()` is cancelled when the client cancels, the transfer times out
or fails, or the service shuts down; it is already cancelled when a failing
`Read` or `Write` returns.

## Client example

```go
cl, _ := nats_service_client.NewClient() // existing constructors

// The open subject comes from discovery (StreamEndpointDoc.OpenSubject) or:
up := nats_service_common.StreamOpenSubject("files.api", "files.upload")

f, _ := os.Open("big.bin")
st, _ := f.Stat()
res, svcErr, err := cl.Upload(ctx, up,
    nats_service_client.Header{"X-Api-Key": {key}, "fileName": {"big.bin"}}, f,
    &nats_service_client.StreamOptions{DeclaredSize: st.Size()})
switch {
case err != nil: // transport, timeout, cancellation, checksum, or a service abort (*StreamAbortError)
case svcErr != nil: // the service rejected or failed the upload (same type as DoRequest)
default: // res.Bytes and res.SHA256 were verified by the service; res.Body is its answer
}

out, _ := os.Create("copy.pdf")
res, svcErr, err = cl.Download(ctx, nats_service_common.StreamOpenSubject("files.api", "files.download"),
    nats_service_client.Header{"fileId": {"F1"}}, out, nil)
// err == nil && svcErr == nil: every byte arrived, count and SHA-256 matched.
// Otherwise out may hold a partial body: discard it.
```

Nothing is retried. A failed upload may have been partly consumed by the
service; whether to try again is the caller's decision (the library does not
claim exactly-once delivery).

## Discovery, documentation and statistics

Stream endpoints use the existing discovery subjects. The legacy fields keep
their values and order; stream information is added only when a stream
endpoint is registered.

| Subject | Legacy reply | Added for services with stream endpoints |
|---|---|---|
| `_discovery.all` | `ServiceInfo` | `"capabilities": ["stream/1"]` (type `ServiceInfoWithCapabilities`); `"stream/1/final-metadata"` is added only when a download endpoint offers [final metadata](#final-metadata-opt-in) |
| `<base>._api_docs` | `ApiDocsResponse` | `"streams": [StreamEndpointDoc…]` (type `ApiDocsWithStreams`); `endpoints` still lists only request/reply endpoints |
| `<base>._stats` | `InstanceStatsResponse` | one `endpoints` entry per stream endpoint (subject = open subject; success/failure/latency per transfer) and `"streams": [StreamStatsSnapshot…]` with active transfers, bytes, busy rejections, cancellations, idle timeouts, checksum and protocol errors |

```json
"streams": [{
  "path": "files.upload",
  "openSubject": "files.api_.stream.v1.open.files.upload",
  "direction": "upload",
  "protocol": "nats-service-stream/1",
  "description": "Upload a file (header X-Api-Key, header fileName)",
  "headers": [{"name": "X-Api-Key", "required": true}, {"name": "fileName", "required": true}],
  "maxBytes": 5368709120,
  "chunkSize": 262144, "window": 8, "maxConcurrentTransfers": 16
}]
```

`Client.GetStreamEndpoints(basePath, timeout)` returns that list. The
`nats-discover` CLI is unchanged: its JSON output of `_api_docs` will include
`streams` once it is built with this library version; its table view and
`--stats` aggregation already show stream endpoints as subjects.

## Failure semantics

| Situation | Service handler sees | Client gets |
|---|---|---|
| Handler returns an error before the first `Read`/`Write` (authorization, not found) | — | `svcErr` with the handler's error; no file bytes moved |
| Capacity reached (`MaxConcurrentTransfers`) | handler not called | `svcErr` 503 |
| Service shutting down, or `DrainStreams` in progress | handler not called | `svcErr` 503 on open, or `*StreamAbortError` 503 for active transfers |
| Upload larger than `MaxBytes` (declared: on open; undeclared: when reached) | `Read` error | `svcErr` 413, or `*StreamAbortError` 413 |
| Upload size differs from `DeclaredSize` | `Read` error | `*StreamAbortError` 400 |
| Upload handler returns nil without reading to `io.EOF` | — | `svcErr` 500 (a 2xx result always means every byte was verified) |
| Upload handler fails after reading started | — | `svcErr` with the handler's error |
| Download handler fails after the first `Write` | — | `*StreamAbortError` with the handler's error |
| Client cancels `ctx` | `Read`/`Write` error wrapping `ErrStreamAborted`; context cancelled | `ctx.Err()` |
| Byte count or SHA-256 mismatch | upload: `Read` error `ErrStreamChecksum` | download: `ErrStreamChecksum`; upload: `*StreamAbortError` 400 |
| Lost, duplicated, oversize or uncredited frame | `ErrStreamProtocol` | `ErrStreamProtocol` or `*StreamAbortError` 400 |
| Peer silent for `IdleTimeout` (connection lost, process died) | `ErrStreamIdleTimeout`; transfer released | `ErrStreamIdleTimeout` |
| Nothing serves the open subject (legacy library, streaming off, service down) | — | `ErrStreamNotSupported` |
| Legacy `DoRequest` sent to a stream subject | — | ordinary `NatsServiceError` 400 |

## Resource bounds and tuning

Per service instance, independent of file sizes:

| Resource | Bound |
|---|---|
| Upload receive buffers | `Window x ChunkSize` per transfer (default 8 x 256 KiB = 2 MiB) |
| Download send buffer | one `ChunkSize` per transfer; at most `Window` chunks in flight |
| Transfers | `MaxConcurrentTransfers` (default 16); further opens get 503 at once, never queued |
| Total streaming buffers | about `MaxConcurrentTransfers x Window x ChunkSize` (default 32 MiB) |
| Goroutines | 3 per active transfer (handler, heartbeat, cancellation watch) |
| Subscriptions | 2 per instance (open + transfer), on a dedicated connection |
| Idle transfer lifetime | `IdleTimeout` after the last frame from the peer (default 30 s) |

Client: an upload holds one chunk; a download at most `StreamOptions.Window x MaxChunkSize`.

`ChunkSize` is lowered to fit the NATS server's `max_payload` minus 8 KiB for
headers. `Window` trades memory and latency for throughput on high-latency
links: per transfer, throughput is at most `Window x ChunkSize / RTT`
(8 x 256 KiB at 20 ms RTT is about 100 MiB/s). A smaller window also shortens
the queue in front of other traffic at saturation (see the measurements).

By default stream traffic uses a second NATS connection opened with the
service connection's options (named `<APPID>-streams`), so file data never
queues ahead of request/reply replies on one TCP connection.
`StreamConfig.SharedConnection` turns that off. Losing the stream connection
for good does not stop the process (unlike the main connection's existing
handler); opens then get `ErrStreamNotSupported` while request/reply continues.

## Final metadata (opt-in)

Some values exist only after a download's last byte: a checksum the service
computes while reading its source, a trailer of an upstream HTTP answer. A
download's response headers go out on the accept, before the first byte, so
protocol v1 alone cannot carry them. Final metadata is an opt-in extension of
protocol v1 for that case: application headers sent with the final data frame,
after every byte.

```go
// service
svc.AddStreamEndpoint(nats_service.StreamEndpoint{
	Path: "files.download", FinalMetadata: true,
	Download: func(req *nats_service.StreamRequest, w io.Writer) *nats_service.NatsServiceError {
		h := md5.New()
		if _, err := io.Copy(io.MultiWriter(w, h), src); err != nil { /* error */ }
		if req.FinalMetadataAgreed() {
			req.FinalHeader = nats.Header{}
			req.FinalHeader.Set("MD5_HEX", hex.EncodeToString(h.Sum(nil)))
		}
		return nil
	},
})

// client
res, svcErr, err := cl.Download(ctx, subject, hdr, w, &nats_service_client.StreamOptions{FinalMetadata: true})
if err == nil && svcErr == nil && res.FinalMetadata {
	md5hex := res.Trailer.Get("MD5_HEX") // delivered after every byte verified
}
```

- **Negotiated per transfer.** The client asks with `_Stream_Final_Metadata: 1`
  on the open (`StreamOptions.FinalMetadata`). The service agrees with
  `_Stream_Final_Metadata: 1` on the accept, only for a download endpoint
  registered with `FinalMetadata: true`. `StreamRequest.FinalMetadataAgreed()`
  tells the handler; `StreamResult.FinalMetadata` tells the client.
- **Nothing changes unless both agree.** A client that does not ask, a service
  on an earlier version, or an endpoint without the option: the open, the
  accept and every frame are exactly protocol v1, and `StreamResult.FinalMetadata`
  is false with a nil `Trailer`. A client that needs the value must treat false
  as "not delivered"; the handler can say why in its response headers (it knows
  before the first byte).
- **Delivered only after verification.** The metadata travels as application
  headers (no `_` prefix, not `status`) on the final data frame, next to
  `_Stream_Eof`, `_Stream_Bytes` and `_Stream_Sha256`. The client returns it in
  `StreamResult.Trailer` only after the byte count and SHA-256 matched; a
  transfer that fails for any reason returns no result and no metadata.
- **Bounded.** At most `MaxFinalMetadataBytes` (4,096) of headers; a handler
  that sets more aborts the transfer with 500 instead of completing without it.
  `FinalMetadata` on an upload endpoint is a configuration error (an upload's
  result already follows the stream).
- **Discovery:** the endpoint's `streams` entry has `"finalMetadata": true`
  (omitted otherwise) and `_discovery.all` lists `stream/1/final-metadata`.

Compatibility: [test/finalmetacompat](../test/finalmetacompat) downloads the same
stream with every combination of a v1.5.0 or new service and a v1.5.0 client,
a new client not asking and a new client asking. Every cell delivers the same
verified bytes and accept headers; final metadata appears only for new-new when
asked, and equals the MD5 of the bytes received.

## Protocol specification

Version 1. All frames are NATS messages with headers; header values are
decimal integers, lowercase hex, or the literals listed. Error bodies are the
existing `NatsServiceError` JSON (`status`, `errorMessage`, `apiStatusCode`,
`internalError`) with the `status` header, as in request/reply.

### Subjects

| Subject | Subscriber | Purpose |
|---|---|---|
| `<base>_.stream.v1.open.<path>` | service, queue group = the service's queue name | open requests |
| `<base>_.stream.v1.xfer.<instanceKey>.<transferId>` | service, one wildcard subscription per instance | frames from the client to the instance that accepted the transfer |
| a fresh `_INBOX.<id>` per transfer | client | frames from the service |

`<base>_.` is the prefix the chunk responder already uses (`<base>_.chunked_<uuid>`),
so the routed `<base>.>` subscription never sees stream traffic. NATS
permissions must allow services to subscribe to `<base>_.stream.v1.>` and
publish to `_INBOX.>`, and clients to publish to `<base>_.stream.v1.>`.

```mermaid
flowchart LR
  C[Client] -- "open (request)" --> Q["&lt;base&gt;_.stream.v1.open.&lt;path&gt;<br/>queue group"]
  Q --> A[Instance A]
  Q -.-> B[Instance B]
  A -- "accept names &lt;base&gt;_.stream.v1.xfer.A.&lt;id&gt;" --> C
  C -- "data / ack / ping / abort" --> X["&lt;base&gt;_.stream.v1.xfer.A.&lt;id&gt;<br/>only instance A"]
  X --> A
  A -- "data / ack / ping / abort / result" --> I["client _INBOX per transfer"]
  I --> C
```

### Headers

| Header | Frames | Value |
|---|---|---|
| `_Stream_Version` | all | `1` |
| `_Stream_Op` | all | `open`, `accept`, `data`, `ack`, `ping`, `abort`, `result` |
| `_Stream_Id` | all after open | transfer id chosen by the service |
| `_Stream_Direction` | open, accept | `upload` or `download` |
| `_Stream_Subject` | open, accept | where the peer must send its frames |
| `_Stream_Seq` | data; ping from the sender | 1-based contiguous sequence; in a ping, the last sequence sent |
| `_Stream_Ack` | ack | highest sequence consumed (cumulative) |
| `_Stream_Window` | open (download), accept, ack | chunks the receiver accepts beyond `_Stream_Ack` |
| `_Stream_Chunk_Size` | open (download), accept | largest data payload (minimum 1024) |
| `_Stream_Eof` | final data; result | `true` |
| `_Stream_Bytes`, `_Stream_Sha256` | final data; result | total bytes, SHA-256 hex of the whole stream |
| `_Stream_Size` | open (upload), accept (download) | announced size (optional) |
| `_Stream_Final_Metadata` | open (download, optional), accept (download) | `1`: the client asks for, and the service agrees to, [final metadata](#final-metadata-opt-in) on the final data frame |
| `status`, `_Message_Id`, `_User_Id` | as in request/reply | |

Application headers (for example API keys) travel on the open request and are
handed to the handler unchanged. Response headers come back on the accept
(download) or the result (upload).

### Upload

```mermaid
sequenceDiagram
  participant C as Client (sender)
  participant S as Service instance (receiver)
  C->>C: subscribe _INBOX.x
  C->>S: open (request) Direction=upload, Subject=_INBOX.x, app headers
  Note over S: admission, then handler runs<br/>(authorization before any data)
  alt handler rejects before reading
    S-->>C: reply status=4xx/5xx + NatsServiceError
  else handler calls Read
    S-->>C: accept (reply) Id, Subject=xfer.A.id, Window=W, Chunk_Size=K
    loop while credit: seq <= acked + W
      C->>S: data Seq=n (<= K bytes)
      S->>C: ack Ack=n after the handler consumed chunk n
    end
    C->>S: data Seq=last, Eof=true, Bytes, Sha256
    Note over S: verify count + SHA-256, then Read returns io.EOF
    S->>C: ack Ack=last
    S->>C: result status, app headers, Bytes, Sha256, Eof, body
  end
```

### Download

```mermaid
sequenceDiagram
  participant C as Client (receiver)
  participant S as Service instance (sender)
  C->>C: subscribe _INBOX.y
  C->>S: open (request) Direction=download, Subject=_INBOX.y, Window=W, Chunk_Size=K
  alt handler fails before writing
    S-->>C: reply status=4xx/5xx + NatsServiceError
  else handler calls Write
    S-->>C: accept status, app headers, Size?, Subject=xfer.A.id, Window<=W, Chunk_Size<=K
    loop while credit
      S->>C: data Seq=n
      C->>S: ack Ack=n after the client's writer accepted chunk n
    end
    S->>C: data Seq=last, Eof=true, Bytes, Sha256
    Note over C: verify, then ack the final frame
    C->>S: ack Ack=last
  end
```

### Rules

1. Flow control: the sender may send sequence `s` only if `s <= acked + window`.
   The receiver acknowledges a chunk only after the application consumed it, so it
   never buffers more than `window` chunks. A frame beyond credit is a protocol violation.
2. Sequences start at 1 and are contiguous. A gap, a duplicate, data after the
   final frame, or a chunk larger than `_Stream_Chunk_Size` aborts the transfer.
   There is no retransmission.
3. The final data frame (possibly empty) carries `_Stream_Eof`, `_Stream_Bytes`
   and `_Stream_Sha256`. The receiver compares them with what it received before
   reporting the end of the stream; a mismatch aborts with status 400.
4. Heartbeats: a side that sent nothing for `HeartbeatInterval` sends a `ping`
   (sender, carrying `_Stream_Seq` = last sequence sent) or repeats its last
   `ack` (receiver; this also repairs a lost ack). NATS delivers one
   publisher's messages in order, so a receiver that gets a ping for a sequence
   it has not received knows frames were lost and aborts. A side that receives
   no frame for `IdleTimeout` aborts with status 408 and releases the transfer.
5. `abort` is terminal in either direction and carries `status` plus a
   `NatsServiceError` body. Client cancellation uses status 499; shutdown 503.
6. An upload's `result` is the only success signal. A 2xx result is sent only
   after the handler returned nil and the whole stream was read and verified.
   It is published to the client inbox; if it is lost, the client fails with
   an idle timeout (the upload may have succeeded: no exactly-once claim).
7. A download succeeds on the client when the final frame verifies; the
   service records success when it receives the final ack.

## Compatibility evidence

Commands (isolated local NATS only):

```bash
nats-server -a 127.0.0.1 -p 14222 -m 18222 &
NATS_URL=nats://127.0.0.1:14222 NATS_QUEUE_NAME=testing go test -race -count=1 ./...
NATS_URL=nats://127.0.0.1:14222 test/streamcompat/run.sh v1.4.47
```

1. **Existing tests unchanged.** No existing test file was modified. The
   whole suite passes on this branch under `-race`: the 40 pre-existing
   test/subtest results plus the new streaming tests; 0 failures, 0 skips,
   0 data races.
2. **Wire comparison** ([test/streamcompat](../test/streamcompat)). One harness
   service (echo, compressed, chunked 1 MiB response, compressible 1 MB
   response, 500/403 errors, custom 201 status, `:param`, wildcard, 404,
   100 KiB chunked request) is built against v1.4.47 and against this branch.
   A probe built against each client library runs 33 probes per cell: 13
   through `DoRequest`, raw wire replies (headers and body digests, each chunk
   of a chunked response, the chunk responder's error), `_discovery.all`,
   `_api_docs` and `_stats`. Every cell is compared with legacy client against
   legacy server ([out/](../test/streamcompat/out)):

   | Client library | Service library | Differences |
   |---|---|---|
   | v1.4.47 | v1.4.47 | baseline |
   | this branch | v1.4.47 | none (0 of 33) |
   | v1.4.47 | this branch, streaming off | none (0 of 33) |
   | this branch | this branch, streaming off | none (0 of 33) |
   | v1.4.47 | this branch, streaming on | only the documented additions (5 probes) |
   | this branch | this branch, streaming on | only the documented additions (5 probes) |

   With streaming on, the five differences are: `_discovery.all` gains
   `capabilities` after the unchanged fields; `_api_docs` gains `streams` after
   the unchanged fields (its `endpoints` array is identical, hence the larger
   raw size); `_stats` gains the stream endpoint entry and `streams` (legacy
   entries identical); and a legacy `DoRequest` on a stream subject gets a 400
   `NatsServiceError` instead of "no responders".
3. **Subscriptions** (NATS monitoring `connz`). v1.4.47 and this branch with
   streaming off register exactly `_discovery.all`, `<base>.>` (queue),
   `<base>._stats`, `<base>_.chunked_<uuid>`. Streaming on adds only
   `<base>_.stream.v1.open.>` (queue) and `<base>_.stream.v1.xfer.<uuid>.>`, on
   the separate `<APPID>-streams` connection.
4. **Disabled by default** (`TestStreamDisabledByDefault`):
   `AddStreamEndpoint` without `EnableStreaming` is a `ConfigError`; an upload
   to such a service gets `ErrStreamNotSupported`; docs and stats carry no
   stream fields.
5. **API surface.** No existing exported identifier, signature, default,
   subject, header, or error changed; legacy structs gained no fields. The only
   edits to existing files are: the `streams` field (unexported) on
   `NatService`; `Start` also accepts a service whose only endpoints are
   streams, and starts the stream subscriptions when there are any; `Shutdown`
   stops streams first when enabled; the three discovery handlers marshal the
   wrapper types only when stream endpoints exist.
6. **Dependencies.** No new module; `vendor/` unchanged; both builds use
   `nats.go v1.42.0`.

## Streaming correctness and memory results

Tests (`pkg/nats-service-client/stream*_test.go`, all against the local NATS):

| Test | What it proves |
|---|---|
| `TestStreamLargeIncompressible` | 64 MiB pseudo-random upload and download, SHA-256 verified end to end, declared size, response headers |
| `TestStreamEmptyAndSmall` | 0-byte and 1-byte streams |
| `TestStreamConcurrentTransfers` | 16 uploads + 16 downloads of 8 MiB at once, all verified |
| `TestStreamHandlerOutcomes` | authorization rejection moves no bytes; partial read, mid-stream failure, `MaxBytes` (declared/undeclared), size mismatch, 404 before write, failure after write, handler panic, unknown path, wrong direction |
| `TestStreamBusyRejection` | 503 at `MaxConcurrentTransfers`, counted in stats |
| `TestStreamSlowReaders` | a service reader and a client writer pausing 1.5 s per chunk with a 1 s idle timeout still complete (heartbeats) |
| `TestStreamCancellation` | client cancellation reaches the handler (error and context) for both directions; transfers released |
| `TestStreamShutdownAbortsTransfers`, `TestStreamDrain` | shutdown aborts with 503; drain lets in-flight transfers finish and stops new opens |
| `TestStreamMalformedOpen` | 11 malformed opens answered with 400/404/413; legacy `DoRequest` on a stream subject |
| `TestStreamMalformedFrames` | gap, duplicate, oversize, wrong checksum, wrong byte count, missing totals, unknown op, bad version, ack to receiver, lost trailing frames, credit violation, ack beyond sent, silent peer; frames for unknown transfers ignored; counters exact; service still works after |
| `TestStreamDiscoveryAndStats` | capabilities, separate `streams` docs, documented subject usable, stats entries and counters |
| `TestStreamMultipleInstances` | two instances in one queue group: 48 transfers split across both, every frame reached its owner |
| `TestStreamLostConnection` | client connection cut for good: both sides fail with idle timeout within about 2.5 s, service releases the transfer |
| `TestStreamBriefDisconnectNeverCorrupts` | 6 transfers with the connection cut mid-stream: outcomes were verified success or an explicit error, never a wrong success or a hang |

A defect found and fixed during validation: when a reconnect dropped the last
frames inside the credit window, both sides waited forever, kept alive by each
other's heartbeats. The sender's ping now carries its last sequence (rule 4);
the race-detector run that hung for 10 minutes before now completes, and
`TestStreamMalformedFrames` covers the case deterministically.

Memory and legacy latency (`test/streamstress`, one service process, one
client process, one isolated local nats-server, all on one Apple-silicon
laptop; 8 uploads and 8 downloads at once; legacy `ping` every 20 ms; raw
results in [evidence/streaming](evidence/streaming)):

| Scenario | Data | Verified | Throughput | Service peak heap in use | Service peak RSS | Legacy p50 / p99 / max, failures |
|---|---|---|---|---|---|---|
| idle baseline | — | — | — | 1.5 MiB | 12-13 MiB | 0.5-1.4 / 1.7-3.1 / 2.8-8.7 ms, 0 |
| 16 x 64 MiB | 1 GiB | 16/16 | 1149 MiB/s | 32.0 MiB | 47 MiB | 10.2 / 28.6 / 30.1 ms, 0 of 43 |
| 16 x 512 MiB | 8 GiB | 16/16 | 1094 MiB/s | 29.3 MiB | 49 MiB | 12.9 / 35.5 / 49.5 ms, 0 of 362 |
| 16 x 2 GiB | 32 GiB | 16/16 | 1113 MiB/s | 37.7 MiB | 59 MiB | 12.3 / 45.6 / 74.6 ms, 0 of 1406 |
| 16 x 512 MiB, `Window: 2` | 8 GiB | 16/16 | 1248 MiB/s | 19.0 MiB | 37 MiB | 3.0 / 9.1 / 14.7 ms, 0 of 328 |
| 16 x 512 MiB, `SharedConnection` | 8 GiB | 16/16 | 1130 MiB/s | 44.1 MiB | 59 MiB | 11.4 / 37.9 / 53.0 ms, 0 of 345 |
| 16 x 64 MiB paced at 6 MiB/s each | 1 GiB | 16/16 | 94 MiB/s | 13.8 MiB | 29 MiB | 0.45 / 2.1 / 14.4 ms, 0 of 539 |
| same, `SharedConnection` | 1 GiB | 16/16 | 94 MiB/s | 14.7 MiB | 30 MiB | 0.46 / 3.6 / 21.6 ms, 0 of 541 |

Reading the numbers:

- Memory does not grow with file size: a 32-fold increase per transfer (64 MiB
  to 2 GiB) leaves the peak heap between 29 and 38 MiB, close to the
  configured bound (16 transfers; 8 uploads x 2 MiB of receive window) plus
  garbage-collector headroom. Peak RSS stayed under 60 MiB.
- No legacy request failed in any run. At a realistic rate (94 MiB/s) legacy
  latency is at baseline. When the laptop is saturated at about 1.1 GiB/s
  (client, service and nats-server competing for the same CPUs), legacy p50
  rises to 10-13 ms; a dedicated client connection did not remove it, and a
  smaller window reduced it to 3 ms, so it comes from data queued in
  nats-server and the shared machine, not from the protocol blocking replies.
  These are single-machine measurements, not a production capacity claim.

## Adopting it in backend-files

backend-files is not changed by this work. When the library is released and
adoption is approved, the bridge (`internal/natsbridge`) can serve its two
large routes as streams while keeping every HTTP handler and all business
logic, because the bridge already forwards each NATS request to the local HTTP
listener:

1. Keep the existing request/reply routes for the small operations
   (`lockFile`, `getFiles`, ... ). Their behaviour and the `LibraryBounded`
   gate are separate decisions.
2. `EnableStreaming(StreamConfig{...})` with limits taken from the bridge's
   configuration, then two stream endpoints next to `Endpoints()`:
   - `files.getFileContent` (download): the handler takes `lockId` from a
     header (stream paths have no `:params`), builds the same
     `GET <target>/filesystem/getFileContent/<lockId>` request the bridge sends
     today with the caller's headers, copies HTTP status and headers into
     `req.ResponseHeader` (non-2xx before the body: return a
     `NatsServiceError`), sets `ResponseSize` from `Content-Length`, and
     `io.Copy`s `res.Body` into the stream writer.
   - `files.setFileContent` (upload): `POST <target>/filesystem/setFileContent/<lockId>`
     with the stream reader as the request body (`ContentLength` =
     `DeclaredSize` when announced) and the HTTP answer as `ResponseBody`. A
     failing read (checksum, cancellation, timeout) makes the HTTP client
     abort the request body, so the handler sees an incomplete upload; check
     that `setFileContent` does not commit a partial body in that case before
     adopting it.
3. The memory reservation (`LargeAnswer`, `reserveWait`, the response-limit
   variables) is then unnecessary for these routes: memory is bounded by
   `MaxConcurrentTransfers x Window x ChunkSize`.
4. Document the new subjects with the existing `Doc` strings, verify NATS
   permissions for `<base>_.stream.v1.>` in each environment, and validate in
   an isolated environment before any shared one, keeping
   `BACKEND_FILES_NATS_ENABLED` off until then.

## Implementing the protocol in another language

Everything is plain NATS core: request/reply for the open, publish and
subscribe for frames, headers for control, raw bytes for data, JSON only for
error bodies. A Java implementation needs `Connection.request` with headers,
a dispatcher on a per-transfer inbox, SHA-256, and the rules above.
`pkg/nats-service-client/stream_malformed_test.go` drives the protocol by
hand and serves as an executable example of every frame. nats-service-java is
not changed by this work.

## Limitations

- No retransmission or resume: any lost frame fails the transfer, and the
  caller restarts it from the beginning.
- No compression inside streams (already-compressed or binary files are the
  target). The open body and the upload result must each fit in one message.
- Stream paths are literal; identifiers travel in headers.
- An upload whose `result` frame is lost fails on the client by idle timeout
  even though the service may have committed it; a download whose final ack is
  lost is recorded as a failure on the service although the client succeeded.
- Transfer ids are unguessable but frames are not signed: any NATS client that
  can publish to `<base>_.stream.v1.>` and learns a transfer id could disrupt
  that transfer. This matches the existing chunk responder's model; NATS
  permissions remain the boundary, and application authorization stays in the
  handler.
- Measured on one machine with a local nats-server; not yet measured in a
  shared environment.
