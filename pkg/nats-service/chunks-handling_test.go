package nats_service

import (
	"strconv"
	"testing"
	"time"

	"github.com/jellydator/ttlcache/v3"
	"github.com/nats-io/nats.go"
	nats_service_common "github.com/transactrx/nats-service/pkg/nats-service-common"
)

// TestChunkRequestIndexOutOfRange: a chunk request whose _Chunk_Index is not one of the cached chunks must be refused,
// not index the slice. Before the fix, an index equal to the chunk count or a negative index passed validation and
// the handler panicked inside the NATS subscription callback, which ends the whole process.
func TestChunkRequestIndexOutOfRange(t *testing.T) {
	ns := &NatService{chunkCache: ttlcache.New[string, [][]byte]()}
	ns.chunkCache.Set("chunks-1", [][]byte{[]byte("a"), []byte("b"), []byte("c")}, time.Minute)

	for _, index := range []int{3, 4, -1, -3} {
		t.Run(strconv.Itoa(index), func(t *testing.T) {
			req := &nats.Msg{Subject: "x", Header: nats.Header{}}
			req.Header.Set(nats_service_common.CHUNKS_ID, "chunks-1")
			req.Header.Set(nats_service_common.CHUNK_INDEX, strconv.Itoa(index))
			func() {
				defer func() {
					if r := recover(); r != nil {
						t.Errorf("handling chunk index %d panicked: %v", index, r)
					}
				}()
				ns.handleChunkDataRequest(req)
			}()
			if _, _, _, err := ns.validateAndGetChunkRequestInfo(req); err == nil {
				t.Errorf("chunk index %d of 3 was accepted", index)
			}
		})
	}

	for index := 0; index < 3; index++ {
		req := &nats.Msg{Subject: "x", Header: nats.Header{}}
		req.Header.Set(nats_service_common.CHUNKS_ID, "chunks-1")
		req.Header.Set(nats_service_common.CHUNK_INDEX, strconv.Itoa(index))
		if _, got, _, err := ns.validateAndGetChunkRequestInfo(req); err != nil || got != index {
			t.Fatalf("valid chunk index %d refused: %d %v", index, got, err)
		}
	}
}
