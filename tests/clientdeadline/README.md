# Client deadline acceptance tests

Run `go test -race ./...` from this directory. Tests start isolated embedded NATS servers on loopback with ephemeral ports; no credentials, Docker, external broker or production subjects are used.

This separate test module keeps the library's production `go.mod` and vendored dependency versions unchanged. It uses NATS server 2.11.5 / client 1.43.0; the root build and existing tests continue to verify the library's vendored client 1.42.0. CI runs both suites.

Coverage includes one deadline across initial reply and chunks, cancellation during both waits, compressed/uncompressed complete response parity, request chunk reconstruction and subscription cleanup, legacy timeout identity, invalid contexts and malformed/truncated responses.
