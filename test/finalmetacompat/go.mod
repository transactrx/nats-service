// Separate module so the repository's own build never compiles this harness.
// run.sh points it at the previous release and at this checkout in turn.
module finalmetacompat

go 1.25.2

require github.com/transactrx/nats-service v1.5.0
