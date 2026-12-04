# Final metadata (opt-in) — release evidence, 2026-12-04

Branch `feat/stream-final-metadata` from `Development` (= v1.5.0 content). Local runs against an isolated nats-server
v2.9.19 on 127.0.0.1 (macOS, Go as installed); CI runs the same suite on Linux on the pull request.

## Library suite (`go test -mod=vendor -race -count=1 ./...`)

- 58 top-level tests and 12 subtests passed, 0 failed, 0 skipped, 0 data races: the v1.5.0 suite plus 5 new tests (TestStreamFinalMetadata, TestStreamFinalMetadataUploadRefused, TestStreamFinalMetadataWire, TestStreamFinalMetadataNeedsVerifiedStream, TestStreamFinalMetadataDiscovery).
- One existing test changed, not its assertions: TestStreamDiscoveryAndStats read `_stats` right after a download returned, but the service records a transfer only when the final ack arrives (rule 7). It failed once on CI (run 47345522753, `Success:0`) and now waits up to 5 s for the recorded success; 20/20 local runs with `-race` and the next CI run passed.
- CI on Linux (GitHub Actions `Go`, docker compose with nats-server): run 47346096903 on `b453354`, both packages `ok`.
- `go build -mod=vendor ./...`: exit 0. `go vet -mod=vendor ./...`: the single pre-existing finding in `cmd/nats-service-example/main.go:39` (unbuffered os.Signal channel), unchanged since v1.4.47.

## Legacy behaviour (request/reply, chunking, discovery) — unchanged

The existing matrices, run with this checkout as "new" and each previous release as "old":

- `test/streamcompat/run.sh v1.5.0`: exit 0; probe-new-vs-old 0 (unexpected: none), probe-old-vs-new-off 0 (unexpected: none), probe-new-vs-new-off 0 (unexpected: none), probe-old-vs-new-on 5 (unexpected: none), probe-new-vs-new-on 5 (unexpected: none)
- `test/streamcompat/run.sh v1.4.47`: exit 0; probe-new-vs-old 0 (unexpected: none), probe-old-vs-new-off 0 (unexpected: none), probe-new-vs-new-off 0 (unexpected: none), probe-old-vs-new-on 5 (unexpected: none), probe-new-vs-new-on 5 (unexpected: none)
- `test/limitscompat/run.sh v1.5.0`: exit 0; probe-new-vs-old 0, probe-old-vs-new-unset 0, probe-new-vs-new-unset 0, probe-old-vs-new-zero 0, probe-new-vs-new-zero 0, probe-old-vs-new-on 0, probe-new-vs-new-on 0
- `test/limitscompat/run.sh v1.4.47`: exit 0; probe-new-vs-old 0, probe-old-vs-new-unset 0, probe-new-vs-new-unset 0, probe-old-vs-new-zero 0, probe-new-vs-new-zero 0, probe-old-vs-new-on 0, probe-new-vs-new-on 0

(streamcompat's differences are the documented additions of a service with streaming enabled, identical to the
v1.5.0 baseline; none unexpected. limitscompat: 0 differing probes in every cell.)

## Final metadata across versions (`test/finalmetacompat/run.sh v1.5.0`)

The same 3 MiB + 7 download in every combination; each cell must deliver the same verified bytes and accept headers,
and final metadata only where both sides are new and the probe asked:

| Cell | Bytes | SHA-256 | Final metadata agreed | Trailer MD5 = MD5 received |
|---|---|---|---|---|
| server-new-probe-new-ask | 3145735 | ff508b624b08140d… | True | yes |
| server-new-probe-new-noask | 3145735 | ff508b624b08140d… | False | — |
| server-new-probe-old | 3145735 | ff508b624b08140d… | n/a (v1.5.0 client) | — |
| server-old-probe-new-ask | 3145735 | ff508b624b08140d… | False | — |
| server-old-probe-new-noask | 3145735 | ff508b624b08140d… | False | — |
| server-old-probe-old | 3145735 | ff508b624b08140d… | n/a (v1.5.0 client) | — |

Result: 6 cells, 0 failed checks.

## What the new tests cover (`pkg/nats-service-client/stream_final_metadata_test.go`)

- asked and agreed: an 8 MiB + 13 download, then the MD5 the handler computed while writing, after every byte;
- progressive: the handler blocks after 1 MiB until the client has received bytes (first bytes before the source is read);
- not asked: the accept and the result are protocol v1 (`FinalMetadata` false, `Trailer` nil); the handler is told;
- endpoint without the option, client asking: nothing agreed, the download unchanged;
- metadata over 4,096 bytes: the transfer is aborted with 500, never completed without it;
- handler failure after 1 MiB: abort, no result, no metadata;
- cancellation: the client returns `context.Canceled` after 300 ms, the handler's writes fail (`ErrStreamAborted`);
- raw wire: without the open's flag, the accept has no `_Stream_Final_Metadata` and the final frame no application
  header; with it, both are present;
- a forged final frame with metadata and a wrong SHA-256: checksum error, no result, no metadata;
- `FinalMetadata` on an upload endpoint: `ConfigError`;
- discovery: `finalMetadata: true` only on the offering endpoint, absent from services without it;
  `stream/1/final-metadata` in capabilities only when offered.

