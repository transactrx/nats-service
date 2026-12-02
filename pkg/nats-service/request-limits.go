package nats_service

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"
)

// Errors of request reassembly. The endpoint is never called when one occurs; the caller receives a
// NatsServiceError with status 413 (too large) or 503 (busy).
var (
	ErrRequestTooLarge = errors.New("request too large")
	ErrReassemblyBusy  = errors.New("too many requests being reassembled")
)

// oneMessageHoldBytes: a body sent in a single message that decompresses beyond this (the NATS server's default
// payload limit) keeps its reassembly slot until its answer has been sent or cached, as a chunked one does, so a small
// gzipped message cannot leave a large body in memory outside the slot bound.
const oneMessageHoldBytes = 1 << 20

// DefaultReassemblyWait is how long a request waits for a reassembly slot when the number of requests reassembled
// at once is limited.
const DefaultReassemblyWait = 30 * time.Second

// requestLimits bound the memory a request can take before its endpoint runs. Zero values mean no limit (the
// behaviour of earlier versions).
type requestLimits struct {
	maxWireBytes         int           // the reassembled body as sent (gzipped or not)
	maxDecompressedBytes int           // the body after gunzip
	slots                chan struct{} // large bodies in memory (chunked, or over 1 MiB); nil: reassembly not limited
	oneSlots             chan struct{} // small bodies sent in one message being decompressed
	wait                 time.Duration
}

// SetRequestLimits bounds what a request may allocate before its endpoint runs. Call it before Start.
//   - maxWireBytes: the reassembled body as the caller sent it (after the client's gzip). Pieces are pulled only
//     while the running total stays within it; one piece too many ends the transfer.
//   - maxDecompressedBytes: the body after gunzip; decompression stops at the limit (a small gzipped message can
//     expand to any size).
//   - maxConcurrentReassembly: requests that may be pulling pieces or decompressing at once; the others wait up to
//     reassemblyWait (DefaultReassemblyWait when 0) and are then refused with 503. A chunked request (a body sent in
//     pieces: a large one) keeps its slot until its answer has been sent or cached, so at most this many large bodies
//     are in memory at any time, not only while they are being reassembled. A body sent in one message releases its
//     slot as soon as it is decompressed, from a separate set of slots, so a small body never waits for a large one.
//     A body in one message whose gzip trailer gives more than 1 MiB is treated as a large body; one that turns out
//     larger than its trailer said keeps its slot until answered as well.
//
// Zero means no limit for each. A refused request never reaches the endpoint; the caller gets status 413 or 503.
func (ns *NatService) SetRequestLimits(maxWireBytes, maxDecompressedBytes, maxConcurrentReassembly int, reassemblyWait time.Duration) error {
	if maxWireBytes < 0 || maxDecompressedBytes < 0 || maxConcurrentReassembly < 0 || reassemblyWait < 0 {
		return fmt.Errorf("request limits must not be negative: %w", ConfigError)
	}
	if ns.subscription != nil {
		return fmt.Errorf("request limits must be set before Start: %w", ConfigError)
	}
	l := requestLimits{maxWireBytes: maxWireBytes, maxDecompressedBytes: maxDecompressedBytes, wait: reassemblyWait}
	if l.wait == 0 {
		l.wait = DefaultReassemblyWait
	}
	if maxConcurrentReassembly > 0 {
		l.slots = make(chan struct{}, maxConcurrentReassembly)
		l.oneSlots = make(chan struct{}, maxConcurrentReassembly)
	}
	ns.limits = l
	return nil
}

// acquireReassembly takes a reassembly slot (of the large-body or the small-body set); the returned function frees it.
func (ns *NatService) acquireReassembly(large bool) (func(), error) {
	slots := ns.limits.oneSlots
	if large {
		slots = ns.limits.slots
	}
	if slots == nil {
		return func() {}, nil
	}
	t := time.NewTimer(ns.limits.wait)
	defer t.Stop()
	select {
	case slots <- struct{}{}:
		return func() { <-slots }, nil
	case <-t.C:
		return nil, fmt.Errorf("%w: waited %v for a reassembly slot", ErrReassemblyBusy, ns.limits.wait)
	}
}

// heldBytes is what one request has added to ns.inProgress (InProgressBytes); release removes all of it when the
// request's answer has been sent or cached.
type heldBytes struct {
	ns    *NatService
	n     int64
	after []func() // run by release: a reassembly slot a chunked request keeps until its answer is sent or cached
}

func (h *heldBytes) add(n int) {
	if h == nil || n == 0 {
		return
	}
	h.n += int64(n)
	h.ns.inProgress.Add(int64(n))
}

func (h *heldBytes) release() {
	h.ns.inProgress.Add(-h.n)
	h.n = 0
	for _, f := range h.after {
		f()
	}
	h.after = nil
}

// gunzipLimited decompresses the gzip stream formed by pieces into one buffer of at most limit bytes (0: no
// limit). The output buffer is sized from the gzip trailer's length field (capped at the limit), so a stream whose
// trailer is honest is decompressed without regrowing. Every output buffer is counted in held (nil: not counted)
// before it is allocated.
func gunzipLimited(pieces [][]byte, limit int, held *heldBytes) ([]byte, error) {
	readers := make([]io.Reader, len(pieces))
	total := 0
	for i, p := range pieces {
		readers[i] = bytes.NewReader(p)
		total += len(p)
	}
	r, err := gzip.NewReader(io.MultiReader(readers...))
	if err != nil {
		return nil, fmt.Errorf("failed to create gzip reader: %w", err)
	}
	defer r.Close()
	// The trailer's size is the sender's claim: the buffer is never sized beyond what deflate can produce from these
	// bytes (maxDeflateRatio), so a false trailer cannot make it allocate more than the real output could need, with
	// or without a limit; nor beyond the limit.
	hint := trailerSize(pieces)
	if hint > total*maxDeflateRatio {
		hint = total * maxDeflateRatio
	}
	if limit > 0 && hint > limit {
		hint = limit
	}
	held.add(max(hint, 512))
	buf := make([]byte, 0, max(hint, 512))
	for {
		if len(buf) == cap(buf) {
			// Full: grow only if the stream has more (the trailer's size is usually exact, so usually it has not).
			var probe [1]byte
			n, err := io.ReadFull(r, probe[:])
			if n == 0 {
				if err == io.EOF || err == io.ErrUnexpectedEOF {
					return buf, nil
				}
				return nil, fmt.Errorf("failed to read gzip data: %w", err)
			}
			if limit > 0 && len(buf) >= limit {
				return nil, fmt.Errorf("%w: the body expands beyond %d bytes", ErrRequestTooLarge, limit)
			}
			grown := 2 * cap(buf)
			if limit > 0 && grown > limit {
				grown = limit
			}
			held.add(grown)
			old := cap(buf)
			buf = append(append(make([]byte, 0, grown), buf...), probe[0])
			held.add(-old)
			continue
		}
		n, err := r.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if err == io.EOF {
			return buf, nil
		}
		if err != nil {
			return nil, fmt.Errorf("failed to read gzip data: %w", err)
		}
	}
}

// maxDeflateRatio bounds deflate's expansion: a compressed byte decodes to at most about 1032 bytes (RFC 1951: a
// 258-byte match in under 2 bits).
const maxDeflateRatio = 1032

// trailerSize reads the gzip trailer's ISIZE (the uncompressed length modulo 2^32) from the last 4 bytes of the
// stream. It is only a sizing hint.
func trailerSize(pieces [][]byte) int {
	var tail [4]byte
	n := 0
	for i := len(pieces) - 1; i >= 0 && n < 4; i-- {
		p := pieces[i]
		for j := len(p) - 1; j >= 0 && n < 4; j-- {
			tail[3-n] = p[j]
			n++
		}
	}
	if n < 4 {
		return 0
	}
	return int(binary.LittleEndian.Uint32(tail[:]))
}

// join copies pieces into one exactly sized buffer.
func join(pieces [][]byte) []byte {
	if len(pieces) == 1 {
		return pieces[0]
	}
	total := 0
	for _, p := range pieces {
		total += len(p)
	}
	out := make([]byte, 0, total)
	for _, p := range pieces {
		out = append(out, p...)
	}
	return out
}
