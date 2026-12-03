# Opt-in request limits (request/reply)

A service built with this library un-gzips and reassembles every request/reply request before its handler runs:
- a chunked request's pieces are fetched and joined with no size limit, trusting the announced piece count;
- a gzipped body is decompressed in full;
- the subscription callback starts one goroutine per request.

One small gzip bomb can therefore exhaust a process's memory before any handler or authorization runs. `RequestLimits`
bounds this for services that opt in. **Nothing changes for services that do not.**

## API

```go
type RequestLimits struct {
	MaxWireBytes  int64         // request data as received (one message, or the sum of a chunked request's pieces)
	MaxBodyBytes  int64         // body handed to the handler, after gzip decompression
	MaxChunks     int           // largest piece count a chunked request may announce
	MaxInFlight   int           // requests admitted at once, from before reassembly until the reply is sent
	MaxWaiting    int           // requests that may wait for a slot (one goroutine each)
	AdmissionWait time.Duration // how long a waiting request waits for a slot
}

func (ns *NatService) SetRequestLimits(l RequestLimits) error

func RefusedBeforeHandler(e *NatsServiceError) (reason string, ok bool)

const RefusedHeader = "_Refused_Before_Handler"
const RefusedInternalPrefix = "nats-service: refused before handler: "
// reasons: request-too-large, body-too-large, too-many-chunks, invalid-chunk-metadata, unreadable-request,
// overloaded, admission-timeout
```

### Zero values

| Field | 0 means |
|---|---|
| `MaxWireBytes`, `MaxBodyBytes`, `MaxChunks` | no limit for that measure |
| `MaxInFlight` | no admission control: one goroutine per request, as before. `MaxWaiting` and `AdmissionWait` must then be 0 |
| `MaxWaiting` (with `MaxInFlight > 0`) | no waiting: a request that finds every slot taken is refused at once (`overloaded`). `AdmissionWait` must then be 0 |
| `AdmissionWait` | must be 0 exactly when `MaxWaiting` is 0, and > 0 when it is not |
| the whole struct, `RequestLimits{}` | **exactly like never calling `SetRequestLimits`**: no limiter is installed and the legacy code runs. Allowed at any time on a service without limits; before `Start` it also removes limits set earlier |

`SetRequestLimits` returns an error wrapping `ConfigError` for negative values, for inconsistent waiting settings,
and for any non-zero call (or any attempt to remove limits) after `Start`.

## Behaviour with limits set

All checks run before the allocation they protect. The handler is not called for any refusal.

1. **Admission** (`MaxInFlight`): decided in the subscription callback, before a goroutine is started for the
   request.
   - First, with `MaxWireBytes` set, a single message already over it is refused inline (`request-too-large`, 413).
     It never takes a slot or waits, so a waiting request holds at most `MaxWireBytes` of data. A chunked request's
     first message carries only metadata.
   - If a slot is free, the request gets one and a goroutine. It keeps the slot until its reply has been sent.
   - If no slot is free, the request becomes one of at most `MaxWaiting` waiting goroutines for up to
     `AdmissionWait`; otherwise it is refused inline (`overloaded`, 503).
   - A waiting request that gets no slot in time is refused (`admission-timeout`, 503).
   - So at most `MaxInFlight + MaxWaiting` request goroutines exist at once.
2. **Chunked request metadata:** the announced piece count must parse as an integer of at least 1, or the request is
   refused (`invalid-chunk-metadata`, 400). Non-numbers, `0`, negatives, decimals and values beyond the integer range
   all count. A count over `MaxChunks` is refused (`too-many-chunks`, 413). Both checks happen before any piece is
   fetched. The count is a number of messages, not a size; pieces can be empty, so it is checked separately from
   the byte limits.
3. **Wire bytes:**
   - A single message over `MaxWireBytes` is refused (`request-too-large`, 413).
   - A chunked request's pieces are fetched one at a time (30 s each, as before). Each piece is checked against what
     remains of `MaxWireBytes` before it is kept, and the remaining pieces are never requested once the limit is
     passed.
   - A piece that cannot be fetched gives `unreadable-request` (400).
4. **Body bytes:**
   - A gzipped body is decompressed through a reader that stops after `MaxBodyBytes + 1` bytes; over the limit it is
     refused (`body-too-large`, 413).
   - An uncompressed body over `MaxBodyBytes` is refused the same way.
   - Invalid gzip data gives `unreadable-request` (400).

### Telling a refusal from an application error

Every refusal reply:
- is a normal `NatsServiceError` with `status` and `apiStatusCode` 413, 503 or 400;
- carries the header `_Refused_Before_Handler: <reason>`;
- has an `internalError` that starts with `nats-service: refused before handler: <reason>`.

`RefusedBeforeHandler(e)` recognises only these. An application's own 413 or 503 is **not** a refusal, and a generic
status code proves nothing about whether a handler ran. The client package returns no headers with errors, so client
users rely on `internalError`.

A refused request did not run, so it is safe to send again. A request whose reply was lost, or that timed out, is
still "outcome unknown", as before.

### What shares admission

`<base>._api_docs` is served by the request/reply subscription. **With admission limits set, a docs request can wait
for a slot or be refused (`overloaded`, `admission-timeout`) like any endpoint request.** `_discovery.all` and
`<base>._stats` have their own subscriptions and are not admitted or limited. A request that matches no endpoint is
answered 404 inline, as before.

### Memory accounting: an estimate, not a process bound

The limits bound what the library holds for request bodies. They do not bound process memory. For one admitted
request, an estimate of the library's peak is:
- **Chunked wire data:** up to `MaxWireBytes` of pieces, plus their joined copy of the same size while they are
  joined, so about 2 × `MaxWireBytes`.
- **A single message:** already allocated by the NATS client before any check, at most the server's `max_payload`.
- **Decompression:** the compressed input (≤ `MaxWireBytes`), the gzip reader's state (tens of KiB), and an output
  buffer that grows by doubling. That buffer can reach about 2 × (`MaxBodyBytes` + 1) of capacity before the limit
  is detected.

So roughly max(2 × `MaxWireBytes`, `MaxWireBytes` + 2 × `MaxBodyBytes`) per admitted request, times `MaxInFlight`.
Each waiting request adds its received message (at most `MaxWireBytes`, or `max_payload` without it) and a goroutine
stack.

Not covered by these limits, and unchanged:
- the handler's own allocations and the reply;
- the response compression copy and the response chunk cache, which keeps chunked answers for up to about 4
  minutes;
- the NATS client's subscription pending buffer (messages read before the callback sees them; nats.go defaults);
- the garbage collector's lag in returning freed memory.

## Compatibility

Compatibility was checked, not assumed from the API being additive. The evidence is in `test/limitscompat`, the
existing tests and the new tests, run against an isolated local NATS on 2026-12-03. It applies to this repository's
tests and the probed behaviours; other consumers were not tested.

- **Code changes outside the new file** (`nats-service.go`):
  - a `requestLimits` field;
  - in the subscription callback, `go ns.handleEndpointCall(endPoint, msg)` runs exactly as before when no limits are
    set, and only otherwise goes to the limiter;
  - `handleEndpointCall` is now a one-line wrapper calling the unchanged flow (`handleEndpointCallWith`) with the
    unchanged `createNatsMessageFromRequest`. The only addition in that flow is a check for the limiter's own
    refusal, which the legacy parser never returns.
- **Not changed:** constructors, defaults, response compression and chunking, the chunk responder and its cache,
  discovery, stats, connection options and the client package.
- **Existing tests:** all 40 existing tests pass unchanged on `Development` and on this branch (`go test -race ./...`
  with NATS), and no existing test file was modified.
- **Old and new clients and servers** (`test/limitscompat/run.sh`): 32 probes compared with legacy client →
  legacy server (v1.4.47):
  - echo, compressed request, compressed response, chunked and compressed 100 KiB request, 1 MiB chunked response
    and its raw pieces, unknown chunk id, errors 500, 403 and 404, status 201, parameters, wildcard, no-headers;
  - `_discovery.all`, `_api_docs`, `_stats`;
  - the NATS server's subscription list for the service.

  **0 differences** for: new client → old server; old and new client → new server with limits never set; with
  `SetRequestLimits(RequestLimits{})`; and with limits set above every probe's size. The subscription lists are
  identical in every cell.
- **Opt-in tests** (`request_limits_test.go`, `request_limits_internal_test.go`):
  - every refusal reason, with the handler call count checked;
  - an oversized message refused at once for its size while every slot is taken;
  - a 64 MiB gzip bomb refused while the whole test process allocated 2.1 MiB;
  - a chunked bomb refused after 9 pieces of 8 KiB;
  - invalid and oversized piece counts refused with no piece fetched;
  - a flood of 300 requests with 2 slots busy: 298 refused at once, goroutines grew by 2;
  - admission timeout, and admission after a slot frees;
  - `_api_docs` refused while `_discovery.all` and `_stats` answer;
  - an application 413 not recognised as a refusal;
  - response chunking unchanged with limits on;
  - the zero value running the legacy path.

Remaining uncertainty:
- Consumers outside this repository were not run.
- The matrix covers the behaviours probed, not every possible request.
- Only the in-repository legacy behaviour was compared at the code level.
