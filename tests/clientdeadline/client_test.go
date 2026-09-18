package clientdeadline_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	client "github.com/transactrx/nats-service/pkg/nats-service-client"
	common "github.com/transactrx/nats-service/pkg/nats-service-common"
)

func fixture(t *testing.T) (*client.Client, *nats.Conn) {
	t.Helper()
	s, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true})
	if err != nil {
		t.Fatal(err)
	}
	go s.Start()
	if !s.ReadyForConnections(5 * time.Second) {
		t.Fatal("broker did not start")
	}
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	return client.NewClientFromConnection(nc), nc
}
func subscribe(t *testing.T, nc *nats.Conn, subject string, handler nats.MsgHandler) {
	t.Helper()
	if _, err := nc.Subscribe(subject, handler); err != nil {
		t.Fatal(err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
}
func respond(m *nats.Msg, data []byte) {
	_ = m.RespondMsg(&nats.Msg{Header: nats.Header{common.STATUS: []string{"200"}}, Data: data})
}
func chunkReply(m *nats.Msg, count int, compressed bool) {
	h := nats.Header{common.STATUS: []string{"200"}, common.CHUNKED_SUBJECT: []string{"chunks"}, common.CHUNKS_ID: []string{"fixture"}, common.CHUNKED_LENGTH: []string{strconv.Itoa(count)}}
	if compressed {
		h.Set(common.COMPRESSED_HEADER, common.GZIP_COMPRESSION_TYPE)
	}
	_ = m.RespondMsg(&nats.Msg{Header: h})
}
func zip(t *testing.T, data []byte) []byte {
	t.Helper()
	var out bytes.Buffer
	w := gzip.NewWriter(&out)
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func TestCompleteResponseParity(t *testing.T) {
	for _, compressed := range []bool{false, true} {
		for _, chunked := range []bool{false, true} {
			for _, legacy := range []bool{false, true} {
				t.Run(fmt.Sprintf("gzip=%v/chunks=%v/legacy=%v", compressed, chunked, legacy), func(t *testing.T) {
					cl, nc := fixture(t)
					want := bytes.Repeat([]byte("complete fixture with varied characters 0123456789"), 300)
					wire := want
					if compressed {
						wire = zip(t, want)
					}
					chunks := common.ChunkByteArray(wire, 17)
					subscribe(t, nc, "chunks", func(m *nats.Msg) { i, _ := strconv.Atoi(m.Header.Get(common.CHUNK_INDEX)); respond(m, chunks[i]) })
					subscribe(t, nc, "read", func(m *nats.Msg) {
						if chunked {
							chunkReply(m, len(chunks), compressed)
							return
						}
						h := nats.Header{common.STATUS: []string{"200"}}
						if compressed {
							h.Set(common.COMPRESSED_HEADER, common.GZIP_COMPRESSION_TYPE)
						}
						_ = m.RespondMsg(&nats.Msg{Header: h, Data: wire})
					})
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					var got *client.NatsResponseMessage
					var err error
					if legacy {
						got, _, err = cl.DoRequest("parity", "read", nil, []byte("request"), 5*time.Second)
					} else {
						got, _, err = cl.DoRequestContext(ctx, "parity", "read", nil, []byte("request"))
					}
					if err != nil {
						t.Fatal(err)
					}
					if got == nil || !bytes.Equal(got.Data, want) {
						t.Fatalf("incomplete reply: got %v", got)
					}
				})
			}
		}
	}
}

func TestOneDeadlineAcrossInitialReplyAndChunks(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(fmt.Sprintf("legacy=%v", legacy), func(t *testing.T) {
			cl, nc := fixture(t)
			var requests atomic.Int32
			subscribe(t, nc, "read", func(m *nats.Msg) { time.Sleep(80 * time.Millisecond); chunkReply(m, 4, false) })
			subscribe(t, nc, "chunks", func(m *nats.Msg) { requests.Add(1); time.Sleep(90 * time.Millisecond); respond(m, []byte("data")) })
			ctx, cancel := context.WithTimeout(context.Background(), 220*time.Millisecond)
			defer cancel()
			started := time.Now()
			var got *client.NatsResponseMessage
			var err error
			if legacy {
				got, _, err = cl.DoRequest("timeout", "read", nil, nil, 220*time.Millisecond)
			} else {
				got, _, err = cl.DoRequestContext(ctx, "timeout", "read", nil, nil)
			}
			expected := error(context.DeadlineExceeded)
			if legacy {
				expected = nats.ErrTimeout
			}
			if !errors.Is(err, expected) || got != nil {
				t.Fatalf("got response=%v error=%v; want %v", got, err, expected)
			}
			if elapsed := time.Since(started); elapsed > 400*time.Millisecond {
				t.Fatalf("budget restarted: %s", elapsed)
			}
			if requests.Load() != 2 {
				t.Fatalf("expected to stop in second chunk, got %d", requests.Load())
			}
		})
	}
}

func TestCancelInitialAndChunkWait(t *testing.T) {
	for _, chunked := range []bool{false, true} {
		t.Run(fmt.Sprintf("chunks=%v", chunked), func(t *testing.T) {
			cl, nc := fixture(t)
			waiting := make(chan struct{}, 1)
			subscribe(t, nc, "read", func(m *nats.Msg) {
				if chunked {
					chunkReply(m, 2, false)
				} else {
					waiting <- struct{}{}
				}
			})
			subscribe(t, nc, "chunks", func(m *nats.Msg) { waiting <- struct{}{} })
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				got, _, err := cl.DoRequestContext(ctx, "cancel", "read", nil, nil)
				if got != nil {
					done <- fmt.Errorf("partial reply")
					return
				}
				done <- err
			}()
			select {
			case <-waiting:
			case <-time.After(time.Second):
				t.Fatal("request did not reach wait")
			}
			started := time.Now()
			cancel()
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			case <-time.After(500 * time.Millisecond):
				t.Fatal("cancel did not interrupt wait")
			}
			if time.Since(started) > 500*time.Millisecond {
				t.Fatal("slow cancellation")
			}
		})
	}
}

func TestRequestChunkServingAndCleanup(t *testing.T) {
	for _, compressed := range []bool{false, true} {
		t.Run(fmt.Sprintf("gzip=%v", compressed), func(t *testing.T) {
			_, nc := fixture(t)
			threshold := 1 << 20
			if compressed {
				threshold = 1
			}
			cl := client.NewClientFromConnectionWithOptions(nc, threshold, 8, false)
			want := bytes.Repeat([]byte("request chunks with full reconstruction"), 500)
			received := make(chan []byte, 1)
			subscribe(t, nc, "read", func(m *nats.Msg) {
				count, _ := strconv.Atoi(m.Header.Get(common.CHUNKED_LENGTH))
				var raw []byte
				for i := 0; i < count; i++ {
					h := nats.Header{common.CHUNK_INDEX: []string{strconv.Itoa(i)}}
					part, err := nc.RequestMsg(&nats.Msg{Subject: m.Header.Get(common.CHUNKED_SUBJECT), Header: h}, time.Second)
					if err != nil {
						received <- nil
						return
					}
					raw = append(raw, part.Data...)
				}
				if compressed {
					r, err := gzip.NewReader(bytes.NewReader(raw))
					if err != nil {
						received <- nil
						return
					}
					raw, err = io.ReadAll(r)
					_ = r.Close()
					if err != nil {
						received <- nil
						return
					}
				}
				received <- raw
				respond(m, []byte("ok"))
			})
			got, _, err := cl.DoRequest("upload", "read", nil, want, 5*time.Second)
			if err != nil || got == nil || string(got.Data) != "ok" {
				t.Fatalf("response=%v err=%v", got, err)
			}
			if !bytes.Equal(<-received, want) {
				t.Fatal("request chunk payload differs")
			}
			if got := nc.NumSubscriptions(); got != 2 {
				t.Fatalf("temporary subscription remains: %d (want read + reply inbox)", got)
			}
		})
	}
}

func TestRequestChunkCleanupOnEveryExit(t *testing.T) {
	for _, mode := range []string{"cancel", "deadline", "service-error", "malformed-reply", "no-responders"} {
		t.Run(mode, func(t *testing.T) {
			_, nc := fixture(t)
			cl := client.NewClientFromConnectionWithOptions(nc, 1<<20, 8, false)
			subjectSeen := make(chan string, 1)
			if mode != "no-responders" {
				subscribe(t, nc, "read", func(m *nats.Msg) {
					subjectSeen <- m.Header.Get(common.CHUNKED_SUBJECT)
					if mode == "service-error" {
						body, _ := json.Marshal(map[string]any{"Status": 503, "ApiStatusCode": 503, "ErrorMessage": "unavailable"})
						_ = m.RespondMsg(&nats.Msg{Header: nats.Header{common.STATUS: []string{"503"}}, Data: body})
					}
					if mode == "malformed-reply" {
						_ = m.RespondMsg(&nats.Msg{Header: nats.Header{common.STATUS: []string{"500"}}, Data: []byte("not JSON")})
					}
				})
			}
			// Initialize the shared request inbox before counting temporary subscriptions.
			_, _ = nc.Request("missing", nil, time.Second)
			baseline := nc.NumSubscriptions()
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				got, se, err := cl.DoRequestContext(ctx, "cleanup", "read", nil, bytes.Repeat([]byte("x"), 64))
				if got != nil {
					done <- fmt.Errorf("unexpected success")
					return
				}
				if se == nil && err == nil {
					done <- fmt.Errorf("missing error")
					return
				}
				done <- nil
			}()
			if mode == "cancel" {
				select {
				case <-subjectSeen:
					cancel()
				case <-time.After(time.Second):
					t.Fatal("request not seen")
				}
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("request still running")
			}
			if err := nc.Flush(); err != nil {
				t.Fatal(err)
			}
			if got := nc.NumSubscriptions(); got != baseline {
				t.Fatalf("subscription leaked: got %d want %d", got, baseline)
			}
		})
	}
}

func TestInvalidOrExpiredContextDoesNotSend(t *testing.T) {
	cl, nc := fixture(t)
	var seen atomic.Int32
	subscribe(t, nc, "read", func(m *nats.Msg) { seen.Add(1); respond(m, nil) })
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, stop := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer stop()
	for _, ctx := range []context.Context{nil, canceled, expired} {
		if reply, _, err := cl.DoRequestContext(ctx, "invalid", "read", nil, nil); err == nil || reply != nil {
			t.Fatalf("response=%v err=%v", reply, err)
		}
	}
	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}
	if seen.Load() != 0 {
		t.Fatal("sent a canceled request")
	}
}

func TestInvalidResponseIsNotSuccessful(t *testing.T) {
	for _, mode := range []string{"gzip", "gzip-truncated", "zero-chunks", "negative-chunks"} {
		t.Run(mode, func(t *testing.T) {
			cl, nc := fixture(t)
			compressed := zip(t, []byte("complete payload"))
			subscribe(t, nc, "read", func(m *nats.Msg) {
				if mode == "zero-chunks" {
					chunkReply(m, 0, false)
					return
				}
				if mode == "negative-chunks" {
					chunkReply(m, -1, false)
					return
				}
				data := []byte("invalid gzip")
				if mode == "gzip-truncated" {
					data = compressed[:len(compressed)-4]
				}
				_ = m.RespondMsg(&nats.Msg{Header: nats.Header{common.STATUS: []string{"200"}, common.COMPRESSED_HEADER: []string{common.GZIP_COMPRESSION_TYPE}}, Data: data})
			})
			reply, _, err := cl.DoRequest("invalid", "read", nil, nil, time.Second)
			if err == nil || reply != nil {
				t.Fatalf("response=%v err=%v", reply, err)
			}
		})
	}
}
