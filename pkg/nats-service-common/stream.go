package nats_service_common

import (
	"errors"
	"strings"
)

// Streaming protocol v1 (opt-in). Nothing in this file is used by the legacy
// request/reply path; see docs/streaming.md for the specification.

// STREAM_PROTOCOL_VERSION is the value of STREAM_VERSION for protocol v1.
const STREAM_PROTOCOL_VERSION = "1"

// Header names used by stream frames. Values are decimal integers, lowercase
// hex, or the literal strings documented next to each name.
const (
	STREAM_VERSION    = "_Stream_Version"    // "1"
	STREAM_OP         = "_Stream_Op"         // open | accept | data | ack | ping | abort | result
	STREAM_ID         = "_Stream_Id"         // transfer id chosen by the server
	STREAM_DIRECTION  = "_Stream_Direction"  // upload | download
	STREAM_SUBJECT    = "_Stream_Subject"    // subject the peer must send its frames to
	STREAM_SEQ        = "_Stream_Seq"        // data: 1-based contiguous sequence
	STREAM_ACK        = "_Stream_Ack"        // ack: highest sequence consumed (cumulative)
	STREAM_WINDOW     = "_Stream_Window"     // chunks the receiver accepts beyond STREAM_ACK
	STREAM_CHUNK_SIZE = "_Stream_Chunk_Size" // maximum payload bytes per data frame
	STREAM_EOF        = "_Stream_Eof"        // "true" on the final data frame
	STREAM_BYTES      = "_Stream_Bytes"      // total payload bytes of the stream
	STREAM_SHA256     = "_Stream_Sha256"     // lowercase hex SHA-256 of the stream
	STREAM_SIZE       = "_Stream_Size"       // announced total size (optional)

	// STREAM_FINAL_METADATA negotiates the opt-in final-metadata extension of protocol v1 (download only): "1" on
	// the open asks for it, "1" on the accept agrees. When agreed, the final data frame may carry application
	// headers (the stream's final metadata, for example a checksum the sender computed while sending), delivered to
	// the receiver after the whole stream verified. Without both, nothing changes on the wire.
	STREAM_FINAL_METADATA = "_Stream_Final_Metadata"
)

// MaxFinalMetadataBytes bounds the application headers of a final frame (names, values and separators). They share
// the frame's header headroom with the protocol headers.
const MaxFinalMetadataBytes = 4096

// FinalMetadataHeader reports whether name may travel as final metadata: application headers only, never the
// protocol's own ("_"-prefixed) headers or "status".
func FinalMetadataHeader(name string) bool {
	return name != "" && !strings.HasPrefix(name, "_") && !strings.EqualFold(name, "status")
}

// FinalMetadataSize is the size MaxFinalMetadataBytes limits: each header line as "name: value\r\n".
func FinalMetadataSize(h map[string][]string) int {
	n := 0
	for k, vs := range h {
		for _, v := range vs {
			n += len(k) + len(v) + 4
		}
	}
	return n
}

// Stream operations (values of STREAM_OP).
const (
	STREAM_OP_OPEN   = "open"
	STREAM_OP_ACCEPT = "accept"
	STREAM_OP_DATA   = "data"
	STREAM_OP_ACK    = "ack"
	STREAM_OP_PING   = "ping"
	STREAM_OP_ABORT  = "abort"
	STREAM_OP_RESULT = "result"
)

// Stream directions (values of STREAM_DIRECTION).
const (
	STREAM_UPLOAD   = "upload"
	STREAM_DOWNLOAD = "download"
)

// StreamSubjectInfix separates a service's base path from its stream subjects.
// It reuses the "<base>_." convention of the chunk responder, so stream
// subjects are never delivered to the routed "<base>.>" subscription.
const StreamSubjectInfix = "_.stream.v1."

// StreamOpenSubject returns the subject a client opens a stream on.
func StreamOpenSubject(basePath, path string) string {
	return basePath + StreamSubjectInfix + "open." + path
}

// StreamOpenPrefix returns the prefix shared by all open subjects of a service.
func StreamOpenPrefix(basePath string) string {
	return basePath + StreamSubjectInfix + "open."
}

// StreamTransferPrefix returns the prefix of an instance's transfer subjects.
func StreamTransferPrefix(basePath, instanceKey string) string {
	return basePath + StreamSubjectInfix + "xfer." + instanceKey + "."
}

// ValidStreamPath reports whether path is a literal, dot-separated stream path.
func ValidStreamPath(path string) bool {
	if path == "" {
		return false
	}
	for _, tok := range strings.Split(path, ".") {
		if tok == "" {
			return false
		}
		for _, r := range tok {
			ok := r == '_' || r == '-' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9')
			if !ok {
				return false
			}
		}
	}
	return true
}

var (
	// ErrStreamNotSupported means nothing answers the open subject: the
	// service is not running, runs a library without streaming, or has not
	// enabled the stream endpoint.
	ErrStreamNotSupported = errors.New("stream endpoint not available")
	// ErrStreamIdleTimeout means no frame arrived from the peer within the idle timeout.
	ErrStreamIdleTimeout = errors.New("stream idle timeout")
	// ErrStreamChecksum means the received byte count or SHA-256 does not match the sender's.
	ErrStreamChecksum = errors.New("stream checksum mismatch")
	// ErrStreamProtocol means a frame violated the protocol (gap, credit, size, header).
	ErrStreamProtocol = errors.New("stream protocol violation")
	// ErrStreamIncomplete means the stream ended before all bytes were transferred.
	ErrStreamIncomplete = errors.New("stream incomplete")
	// ErrStreamAborted means the peer aborted the transfer.
	ErrStreamAborted = errors.New("stream aborted by peer")
)
