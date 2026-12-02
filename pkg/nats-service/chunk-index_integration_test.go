package nats_service_test

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	nats_service "github.com/transactrx/nats-service/pkg/nats-service"
	nats_service_client "github.com/transactrx/nats-service/pkg/nats-service-client"
	nats_service_common "github.com/transactrx/nats-service/pkg/nats-service-common"
)

// TestMalformedChunkRequestsAreRefused: requests on the service's chunk subject with an index outside the cached
// response (equal to the chunk count, negative, not a number) or for an unknown id are answered 400. The process
// keeps serving: before the fix, the first such request ended the process. The endpoint is never executed by them,
// the valid chunks are still served, and concurrent normal multi-chunk requests are delivered exactly.
func TestMalformedChunkRequestsAreRefused(t *testing.T) {
	natsURL := os.Getenv("NATS_URL")
	if natsURL == "" {
		natsURL = "nats://localhost:4222"
	}
	queueName := "testing-chunk-index"

	payload := make([]byte, 700*1024) // incompressible: gzip leaves it above 2 x 300 KiB, so 3 chunks
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	var executions atomic.Int64

	natService, err := nats_service.NewLowLevelDebug("chunkidx.api", queueName, natsURL, "", "", 1024*2, 1024*300, false)
	if err != nil {
		t.Skipf("Skipping test as NATS is not available: %v", err)
	}
	if err := natService.AddEndpoint("download", func(msg *nats_service.NatsMessage) *nats_service.NatsServiceError {
		executions.Add(1)
		msg.ResponseBody = payload
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := natService.Start(); err != nil {
		t.Fatal(err)
	}
	defer natService.Shutdown()

	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()

	// One raw request: the reply carries the chunk metadata instead of the body.
	reply, err := nc.RequestMsg(&nats.Msg{Subject: "chunkidx.api.download", Header: nats.Header{}}, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	subject := reply.Header.Get(nats_service_common.CHUNKED_SUBJECT)
	chunksID := reply.Header.Get(nats_service_common.CHUNKS_ID)
	count, _ := strconv.Atoi(reply.Header.Get(nats_service_common.CHUNKED_LENGTH))
	if subject == "" || chunksID == "" || count < 2 {
		t.Fatalf("response was not chunked: subject %q id %q count %d", subject, chunksID, count)
	}

	askChunk := func(id, index string) (*nats.Msg, error) {
		req := &nats.Msg{Subject: subject, Header: nats.Header{}}
		if id != "" {
			req.Header.Set(nats_service_common.CHUNKS_ID, id)
		}
		if index != "" {
			req.Header.Set(nats_service_common.CHUNK_INDEX, index)
		}
		return nc.RequestMsg(req, 5*time.Second)
	}

	before := executions.Load()
	for _, bad := range []struct{ id, index string }{
		{chunksID, strconv.Itoa(count)}, // the reproduced crash: index equal to the chunk count
		{chunksID, "-1"},
		{chunksID, strconv.Itoa(count + 7)},
		{chunksID, "x"},
		{chunksID, ""},
		{"", "0"},
		{"unknown-chunks-id", "0"},
	} {
		msg, err := askChunk(bad.id, bad.index)
		if err != nil {
			t.Fatalf("chunk request id %q index %q: no answer (%v); the service may have ended", bad.id, bad.index, err)
		}
		if msg.Header.Get(nats_service_common.STATUS) != "400" {
			t.Fatalf("chunk request id %q index %q: status %q, want 400", bad.id, bad.index, msg.Header.Get(nats_service_common.STATUS))
		}
		var nse nats_service.NatsServiceError
		if err := json.Unmarshal(msg.Data, &nse); err != nil || nse.Status != 400 {
			t.Fatalf("chunk request id %q index %q: body %q", bad.id, bad.index, msg.Data)
		}
	}
	if got := executions.Load(); got != before {
		t.Fatalf("malformed chunk requests executed the endpoint %d times", got-before)
	}

	// The valid chunks of the same response are still served and reassemble to the endpoint's body.
	var gz bytes.Buffer
	for i := 0; i < count; i++ {
		msg, err := askChunk(chunksID, strconv.Itoa(i))
		if err != nil || msg.Header.Get(nats_service_common.STATUS) != "200" {
			t.Fatalf("valid chunk %d: %v %v", i, err, msg)
		}
		gz.Write(msg.Data)
	}
	body, err := nats_service_common.GUnzipBytes(gz.Bytes())
	if err != nil || !bytes.Equal(body, payload) {
		t.Fatalf("reassembled %d bytes (%v), want %d exact", len(body), err, len(payload))
	}

	// Normal multi-chunk requests through the client, concurrently with more malformed chunk requests.
	client, err := nats_service_client.NewLowLevelClientWithChunkingAndCompressionDebug(natsURL, 1024*2, 1024*8, "", "", false)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan string, 64)
	for i := 0; i < 16; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			res, nse, err := client.DoRequest("", "chunkidx.api.download", nil, nil, 30*time.Second)
			if err != nil || nse != nil || res == nil || !bytes.Equal(res.Data, payload) {
				errs <- "concurrent download not exact"
			}
		}()
		go func(i int) {
			defer wg.Done()
			index := count
			if i%2 == 1 {
				index = -1
			}
			msg, err := askChunk(chunksID, strconv.Itoa(index))
			if err != nil || msg.Header.Get(nats_service_common.STATUS) != "400" {
				errs <- "concurrent malformed chunk request not refused"
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
	if got := executions.Load(); got != before+16 {
		t.Fatalf("endpoint executions %d, want %d", got, before+16)
	}
}
