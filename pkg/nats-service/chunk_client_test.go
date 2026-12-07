package nats_service_test

import (
	"bytes"
	"crypto/rand"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	nats_service "github.com/transactrx/nats-service/pkg/nats-service"
	nats_service_client "github.com/transactrx/nats-service/pkg/nats-service-client"
)

// A legacy chunked answer reaches the public client byte for byte: compressible and incompressible answers above the
// chunking threshold, and one just below it (not chunked). Needs NATS_URL, as the integration tests.
func TestLegacyChunkedAnswersReachTheClientExactly(t *testing.T) {
	u := os.Getenv("NATS_URL")
	if u == "" {
		t.Skip("NATS_URL not set (start an isolated local NATS server for these tests)")
	}
	base := "chunkcli" + uuid.New().String()[:8] + ".api"
	random := make([]byte, 1024*1024+7)
	_, _ = rand.Read(random)
	// Sizes around the thresholds. Answers over 2 KiB are gzipped first, and the gzipped size decides chunking: random
	// bytes grow slightly (1 MiB: 4 pieces; 300 KiB - 1 and 300 KiB: just over the threshold, 2 pieces), repetitive
	// text shrinks below it (one message).
	answers := map[string][]byte{
		"random":      random,
		"repetitive":  bytes.Repeat([]byte("legacy chunking "), 1024*1024/16),
		"belowchunk":  random[:1024*300-1],
		"exactchunk":  random[:1024*300],
		"belowgzip":   random[:1024*2],
		"emptyanswer": {},
	}
	svc, err := nats_service.NewLowLevelDebug(base, "chunkcliq", u, "", "", 1024*2, 1024*300, false)
	if err != nil {
		t.Skipf("NATS not available: %v", err)
	}
	for name, body := range answers {
		body := body
		if err := svc.AddEndpoint(name, func(m *nats_service.NatsMessage) *nats_service.NatsServiceError {
			m.ResponseBody = body
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := svc.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = svc.Shutdown() }()
	cl, err := nats_service_client.NewLowLevelClientWithChunkingAndCompression(u, 1024*2, 1024*300, "", "")
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range answers {
		m, se, err := cl.DoRequest("", base+"."+name, nil, nil, 10*time.Second)
		if err != nil || se != nil {
			t.Fatalf("%s: %v %+v", name, err, se)
		}
		if !bytes.Equal(m.Data, want) {
			t.Errorf("%s: client got %d bytes, the endpoint answered %d", name, len(m.Data), len(want))
		}
	}
}
