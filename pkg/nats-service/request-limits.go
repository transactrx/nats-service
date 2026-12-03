package nats_service

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	nats_service_common "github.com/transactrx/nats-service/pkg/nats-service-common"
)

// RequestLimits bounds what the library admits and allocates for request/reply requests before their handler runs.
// It is opt-in: a service that never calls SetRequestLimits, or calls it with the zero value, runs exactly the code
// it ran before (see docs/request-limits.md). Every field's zero value means "no limit" for that field.
//
// It covers only the request/reply subscription (<base>.>, which includes <base>._api_docs). Streams, the
// discovery (_discovery.all) and stats (<base>._stats) subscriptions, response compression and chunking, and the
// response chunk cache are not affected.
type RequestLimits struct {
	// MaxWireBytes is the largest request payload as received: one message's data, or the sum of a chunked
	// request's pieces (compressed bytes when the request is gzipped). Pieces are fetched one at a time, and the
	// running total is checked before each piece is kept, so no more than MaxWireBytes of pieces are ever held.
	MaxWireBytes int64
	// MaxBodyBytes is the largest request body handed to the handler: after gzip decompression, or as received when
	// the request is not compressed. Decompression stops after MaxBodyBytes+1 bytes.
	MaxBodyBytes int64
	// MaxChunks is the largest piece count a chunked request may announce. It is checked before any piece is
	// fetched, separately from the byte limits (pieces can be empty, so a count is not a size).
	MaxChunks int
	// MaxInFlight is the number of requests admitted at once. A request holds its slot from before its pieces are
	// fetched until its reply has been sent. Admission is decided in the subscription callback, before a goroutine
	// is started for the request.
	MaxInFlight int
	// MaxWaiting is the number of requests that may wait for a slot when all MaxInFlight slots are taken; each
	// waiting request has one goroutine and holds its received message (with MaxWireBytes set, a single message over
	// it is refused before it may wait). 0 means no waiting: a request that finds no free slot is refused at once.
	// It needs MaxInFlight > 0.
	MaxWaiting int
	// AdmissionWait is how long a waiting request waits for a slot before it is refused. It must be > 0 when
	// MaxWaiting > 0, and 0 when MaxWaiting is 0.
	AdmissionWait time.Duration
}

// Refusal reasons, in the reply header RefusedHeader and after RefusedInternalPrefix in internalError.
const (
	RefusalWireTooLarge     = "request-too-large"      // 413: MaxWireBytes
	RefusalBodyTooLarge     = "body-too-large"         // 413: MaxBodyBytes
	RefusalTooManyChunks    = "too-many-chunks"        // 413: MaxChunks
	RefusalInvalidChunks    = "invalid-chunk-metadata" // 400: a piece count that is not a positive integer
	RefusalUnreadable       = "unreadable-request"     // 400: a piece could not be fetched, or the gzip data is invalid
	RefusalOverloaded       = "overloaded"             // 503: no free slot and no room to wait
	RefusalAdmissionTimeout = "admission-timeout"      // 503: no slot within AdmissionWait
)

// RefusedHeader is set on every reply the library sends for a request it refused before calling the handler; its
// value is the refusal reason. RefusedInternalPrefix starts the internalError of such a reply, for callers that only
// see the NatsServiceError (the client package returns no headers with errors).
const (
	RefusedHeader         = "_Refused_Before_Handler"
	RefusedInternalPrefix = "nats-service: refused before handler: "
)

// RefusedBeforeHandler reports whether e is the library's refusal of a request whose handler was never called, and
// why. It recognises only replies produced by RequestLimits; any other error, including an application's own 413 or
// 503, returns ok == false. A refused request did not run, so it is safe to send again.
func RefusedBeforeHandler(e *NatsServiceError) (reason string, ok bool) {
	if e == nil || !strings.HasPrefix(e.InternalErr, RefusedInternalPrefix) {
		return "", false
	}
	reason, _, _ = strings.Cut(strings.TrimPrefix(e.InternalErr, RefusedInternalPrefix), ":")
	switch reason {
	case RefusalWireTooLarge, RefusalBodyTooLarge, RefusalTooManyChunks, RefusalInvalidChunks, RefusalUnreadable,
		RefusalOverloaded, RefusalAdmissionTimeout:
		return reason, true
	}
	return "", false
}

// SetRequestLimits enables request limits. It must be called before Start. The zero value is a no-op at any time:
// it behaves exactly like never calling the method. Negative values, MaxWaiting or AdmissionWait without
// MaxInFlight, MaxWaiting without AdmissionWait (or the reverse), and non-zero limits after Start return an error
// wrapping ConfigError.
func (ns *NatService) SetRequestLimits(l RequestLimits) error {
	if l == (RequestLimits{}) {
		if ns.requestLimits != nil && ns.subscription != nil {
			return fmt.Errorf("request limits cannot be removed after Start: %w", ConfigError)
		}
		ns.requestLimits = nil
		return nil
	}
	if ns.subscription != nil {
		return fmt.Errorf("SetRequestLimits must be called before Start: %w", ConfigError)
	}
	switch {
	case l.MaxWireBytes < 0, l.MaxBodyBytes < 0, l.MaxChunks < 0, l.MaxInFlight < 0, l.MaxWaiting < 0, l.AdmissionWait < 0:
		return fmt.Errorf("request limits must not be negative: %w", ConfigError)
	case l.MaxInFlight == 0 && (l.MaxWaiting != 0 || l.AdmissionWait != 0):
		return fmt.Errorf("MaxWaiting and AdmissionWait need MaxInFlight: %w", ConfigError)
	case (l.MaxWaiting == 0) != (l.AdmissionWait == 0):
		return fmt.Errorf("MaxWaiting and AdmissionWait must be set together: %w", ConfigError)
	}
	rl := &requestLimiter{l: l}
	if l.MaxInFlight > 0 {
		rl.slots = make(chan struct{}, l.MaxInFlight)
	}
	ns.requestLimits = rl
	return nil
}

type requestLimiter struct {
	l       RequestLimits
	slots   chan struct{} // nil without MaxInFlight
	waiting atomic.Int64
}

// errAnswered: the limited parse already replied (a refusal); handleEndpointCallWith must not reply again.
var errAnswered = errors.New("request refused before the handler")

// dispatch is the subscription callback's step for a matched endpoint when limits are set. It runs on the
// subscription's delivery goroutine: admission is decided here, before any per-request goroutine exists, so at most
// MaxInFlight + MaxWaiting request goroutines run at once. A refusal from here is sent inline.
func (rl *requestLimiter) dispatch(ns *NatService, ep *NatsEndpoint, msg *nats.Msg) {
	// A single message already over MaxWireBytes is refused here, inline, so it never takes a slot or waits: waiting
	// requests then hold at most MaxWireBytes each (a chunked request's first message carries only metadata).
	if rl.l.MaxWireBytes > 0 && int64(len(msg.Data)) > rl.l.MaxWireBytes &&
		(msg.Header == nil || msg.Header.Get(nats_service_common.CHUNKED_SUBJECT) == "") {
		ns.refuse(ep, msg, 413, RefusalWireTooLarge, fmt.Sprintf("request exceeds the limit of %d bytes", rl.l.MaxWireBytes), nil)
		return
	}
	if rl.slots == nil {
		go ns.handleEndpointCallWith(ep, msg, ns.createLimitedNatsMessage)
		return
	}
	select {
	case rl.slots <- struct{}{}:
		go func() {
			defer func() { <-rl.slots }()
			ns.handleEndpointCallWith(ep, msg, ns.createLimitedNatsMessage)
		}()
		return
	default:
	}
	if rl.l.MaxWaiting == 0 {
		ns.refuse(ep, msg, 503, RefusalOverloaded, "service busy", nil)
		return
	}
	if rl.waiting.Add(1) > int64(rl.l.MaxWaiting) {
		rl.waiting.Add(-1)
		ns.refuse(ep, msg, 503, RefusalOverloaded, "service busy", nil)
		return
	}
	go func() {
		t := time.NewTimer(rl.l.AdmissionWait)
		defer t.Stop()
		select {
		case rl.slots <- struct{}{}:
			rl.waiting.Add(-1)
			defer func() { <-rl.slots }()
			ns.handleEndpointCallWith(ep, msg, ns.createLimitedNatsMessage)
		case <-t.C:
			rl.waiting.Add(-1)
			ns.refuse(ep, msg, 503, RefusalAdmissionTimeout, "service busy", nil)
		}
	}()
}

// refuse replies to a request whose handler will not be called, and counts it in the endpoint's stats.
func (ns *NatService) refuse(ep *NatsEndpoint, msg *nats.Msg, status int, reason, message string, cause error) {
	messageID := ""
	if msg.Header != nil {
		messageID = msg.Header.Get(nats_service_common.MESSAGE_ID)
	}
	if messageID == "" {
		messageID = uuid.New().String()
	}
	internal := RefusedInternalPrefix + reason
	if cause != nil {
		internal += ": " + cause.Error()
	}
	body, _ := json.Marshal(NatsServiceError{Status: status, ErrorMessage: message, ApiStatusCode: status, InternalErr: internal})
	reply := &nats.Msg{Header: nats.Header{}, Data: body}
	reply.Header.Set(nats_service_common.STATUS, strconv.Itoa(status))
	reply.Header.Set(nats_service_common.MESSAGE_ID, messageID)
	reply.Header.Set(RefusedHeader, reason)
	if err := msg.RespondMsg(reply); err != nil {
		log.Printf("%s - request on %s refused (%s), reply failed: %v", messageID, msg.Subject, reason, err)
	} else {
		log.Printf("%s - request on %s refused before the handler: %s", messageID, msg.Subject, reason)
	}
	ns.getOrCreateEndpointStats(ep.path).AddTransactionLatencyWithStatus(0, status)
}

// createLimitedNatsMessage is createNatsMessageFromRequest with the limits applied before each allocation. On a
// refusal it replies itself and returns errAnswered.
func (ns *NatService) createLimitedNatsMessage(ep *NatsEndpoint, msg *nats.Msg) (*NatsMessage, error) {
	l := ns.requestLimits.l
	refuse := func(status int, reason, message string, cause error) (*NatsMessage, error) {
		ns.refuse(ep, msg, status, reason, message, cause)
		return nil, errAnswered
	}
	messageID, userID := "", ""
	if msg.Header != nil && msg.Header.Get(nats_service_common.MESSAGE_ID) != "" {
		messageID = msg.Header.Get(nats_service_common.MESSAGE_ID)
		userID = msg.Header.Get(nats_service_common.USER_ID)
	} else {
		messageID = uuid.New().String()
	}
	data := msg.Data
	if msg.Header != nil && msg.Header.Get(nats_service_common.CHUNKED_SUBJECT) != "" {
		count, err := strconv.Atoi(strings.TrimSpace(msg.Header.Get(nats_service_common.CHUNKED_LENGTH)))
		switch {
		case err != nil || count < 1: // not a number, out of int range, zero or negative
			return refuse(400, RefusalInvalidChunks, "invalid chunk count", err)
		case l.MaxChunks > 0 && count > l.MaxChunks:
			return refuse(413, RefusalTooManyChunks, fmt.Sprintf("request announces %d chunks, more than the limit of %d", count, l.MaxChunks), nil)
		}
		var fetchErr error
		data, fetchErr = ns.fetchRequestChunks(msg, messageID, count, l.MaxWireBytes)
		if errors.Is(fetchErr, errWireLimit) {
			return refuse(413, RefusalWireTooLarge, fmt.Sprintf("request exceeds the limit of %d bytes", l.MaxWireBytes), nil)
		}
		if fetchErr != nil {
			return refuse(400, RefusalUnreadable, "error parsing request", fetchErr)
		}
	} else if l.MaxWireBytes > 0 && int64(len(data)) > l.MaxWireBytes {
		return refuse(413, RefusalWireTooLarge, fmt.Sprintf("request exceeds the limit of %d bytes", l.MaxWireBytes), nil)
	}
	if msg.Header != nil && msg.Header.Get(nats_service_common.COMPRESSED_HEADER) == nats_service_common.GZIP_COMPRESSION_TYPE {
		body, err := gunzipLimited(data, l.MaxBodyBytes)
		if errors.Is(err, errBodyLimit) {
			return refuse(413, RefusalBodyTooLarge, fmt.Sprintf("request body exceeds the limit of %d bytes", l.MaxBodyBytes), nil)
		}
		if err != nil {
			return refuse(400, RefusalUnreadable, "error parsing request", err)
		}
		data = body
	} else if l.MaxBodyBytes > 0 && int64(len(data)) > l.MaxBodyBytes {
		return refuse(413, RefusalBodyTooLarge, fmt.Sprintf("request body exceeds the limit of %d bytes", l.MaxBodyBytes), nil)
	}
	msg.Data = data
	natsMessage := NatsMessage{Body: data, Header: msg.Header, Path: msg.Subject, MessageId: messageID, UserId: userID,
		Logger: createLogger(messageID), OriginalMessage: msg}
	if ep.paramRegex != nil {
		var err error
		if natsMessage.Parameters, err = extractParams(ep.paramRegex, msg.Subject, ns.basePath+"."+ep.path); err != nil {
			return nil, err
		}
	} else {
		natsMessage.Parameters = make(map[string]string)
	}
	return &natsMessage, nil
}

var (
	errWireLimit = errors.New("request wire limit")
	errBodyLimit = errors.New("request body limit")
)

// fetchRequestChunks is downloadRequestChunks with a byte limit: each piece is checked against what remains of
// maxWire before it is kept, and the pieces are joined once into a buffer of their exact total size.
func (ns *NatService) fetchRequestChunks(msg *nats.Msg, messageID string, count int, maxWire int64) ([]byte, error) {
	subject := msg.Header.Get(nats_service_common.CHUNKED_SUBJECT)
	chunksID := msg.Header.Get(nats_service_common.CHUNKS_ID)
	pieces := make([][]byte, 0, min(count, 1024))
	var total int64
	for i := 0; i < count; i++ {
		req := nats.Msg{Subject: subject, Header: nats.Header{}}
		req.Header.Set(nats_service_common.CHUNKS_ID, chunksID)
		req.Header.Set(nats_service_common.CHUNK_INDEX, strconv.Itoa(i))
		req.Header.Set(nats_service_common.MESSAGE_ID, messageID)
		piece, err := ns.nc.RequestMsg(&req, 30*time.Second)
		if err != nil {
			return nil, fmt.Errorf("request chunk %d: %w", i, err)
		}
		if piece.Header.Get(nats_service_common.STATUS) != "200" {
			return nil, fmt.Errorf("request chunk %d: status %q", i, piece.Header.Get(nats_service_common.STATUS))
		}
		if maxWire > 0 && int64(len(piece.Data)) > maxWire-total {
			return nil, errWireLimit
		}
		total += int64(len(piece.Data))
		pieces = append(pieces, piece.Data)
	}
	out := make([]byte, 0, total)
	for _, p := range pieces {
		out = append(out, p...)
	}
	return out, nil
}

// gunzipLimited decompresses data, stopping after maxBody+1 bytes (maxBody 0: no limit).
func gunzipLimited(data []byte, maxBody int64) ([]byte, error) {
	r, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("failed to create gzip reader: %w", err)
	}
	defer r.Close()
	var src io.Reader = r
	if maxBody > 0 {
		src = io.LimitReader(r, maxBody+1)
	}
	var out bytes.Buffer
	if _, err := out.ReadFrom(src); err != nil {
		return nil, fmt.Errorf("failed to read gzip data: %w", err)
	}
	if maxBody > 0 && int64(out.Len()) > maxBody {
		return nil, errBodyLimit
	}
	return out.Bytes(), nil
}
