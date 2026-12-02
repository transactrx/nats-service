package nats_service

import (
	"encoding/json"
	"errors"
	"fmt"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	nats_service_common "github.com/transactrx/nats-service/pkg/nats-service-common"
	"log"
	"runtime/debug"
	"strconv"
	"time"
)

func (ns *NatService) startChunkResponder() error {

	subject := ns.basePath + "_.chunked_" + uuid.New().String()
	subscribe, err := ns.nc.Subscribe(subject, ns.handleChunkDataRequest)
	if err != nil {
		return err
	}
	if !subscribe.IsValid() {
		return fmt.Errorf("invalid subscription, possibly due to permissions")
	}
	ns.chunkedSubscription = subscribe
	go ns.cleanCacheService()
	return nil
}

// cleanCacheService removes expired responses every sweep interval, also when every cached response has expired.
// It ends once the chunk subscription is gone and the cache is empty.
func (ns *NatService) cleanCacheService() {

	defer func() {
		if r := recover(); r != nil {
			log.Printf("ERROR: cleanCacheService experienced a fatal error: %s. Stack trace\n%s\n", r, debug.Stack())
		}
	}()

	for {
		time.Sleep(ns.sweepInterval)
		if n := ns.chunkCache.deleteExpired(); n > 0 && ns.debug {
			log.Printf("cleanCacheService: removed %d expired responses, %d cached", n, ns.chunkCache.len())
		}
		if !ns.chunkedSubscription.IsValid() && ns.chunkCache.len() == 0 {
			log.Print("cleanCacheService: chunkedSubscription is not valid and the cache is empty, exiting")
			return
		}
	}
}

// chunk request handler
func (ns *NatService) handleChunkDataRequest(chunkReq *nats.Msg) {

	responseMsg := nats.Msg{Header: nats.Header{}}
	chunksId, chunkIndex, data, logger, err := ns.validateAndGetChunkRequestInfo(chunkReq)
	if err != nil {
		log.Printf("Unable to validate chunk request: %s", err)
		return
	}

	logger.Printf("handleChunkDataRequest: chunksId: %s, chunkIndex: %d", chunksId, chunkIndex)

	responseMsg.Data = data // from the same cache lookup that validated the request
	responseMsg.Header.Set(nats_service_common.STATUS, "200")
	err = chunkReq.RespondMsg(&responseMsg)
	if err != nil {
		logger.Printf("handleChunkDataRequest: error sending response: %s", err)
	}

}

// validation functions, They respond to the request if there is an error
func validateChunkStringHeader(req *nats.Msg, headerName string, errStatus int) (string, error) {
	header := req.Header.Get(headerName)
	if header == "" {

		natsErr := NatsServiceError{
			Status:        errStatus,
			ErrorMessage:  "missing header: " + headerName,
			ApiStatusCode: errStatus,
			InternalErr:   "400",
		}
		errorData, err := json.Marshal(natsErr)
		if err != nil {
			log.Printf("Unable to marshal error: %s", err)
		}
		respMsg := nats.Msg{Data: errorData, Header: nats.Header{}}
		respMsg.Header.Set(nats_service_common.STATUS, "400")
		err = req.RespondMsg(&respMsg)

		return "", fmt.Errorf("missing header: %s", headerName)
	}
	return header, nil
}
func validateChunkIntHeader(req *nats.Msg, headerName string, errStatus int) (int, error) {
	header := req.Header.Get(headerName)
	if header == "" {

		natsErr := NatsServiceError{
			Status:        errStatus,
			ErrorMessage:  "missing header: " + headerName,
			ApiStatusCode: errStatus,
			InternalErr:   "400",
		}
		errorData, err := json.Marshal(natsErr)
		if err != nil {
			log.Printf("Unable to marshal error: %s", err)
		}
		respMsg := nats.Msg{Data: errorData, Header: nats.Header{}}
		respMsg.Header.Set(nats_service_common.STATUS, "400")
		err = req.RespondMsg(&respMsg)

		return -1, fmt.Errorf("missing header: %s", headerName)
	}
	intHeader, err := strconv.Atoi(header)
	if err != nil {
		natsErr := NatsServiceError{
			Status:        errStatus,
			ErrorMessage:  "missing header: " + headerName,
			ApiStatusCode: errStatus,
			InternalErr:   "400",
		}
		errorData, err := json.Marshal(natsErr)
		if err != nil {
			log.Printf("Unable to marshal error: %s", err)
		}
		respMsg := nats.Msg{Data: errorData, Header: nats.Header{}}
		respMsg.Header.Set(nats_service_common.STATUS, "400")
		err = req.RespondMsg(&respMsg)

		return -1, fmt.Errorf("header: %s must be an integer", headerName)
	}
	return intHeader, nil
}

// validateAndGetChunkRequestInfo checks a chunk request and returns the requested piece, found in one cache lookup.
// It answers the request itself when the request is invalid.
func (ns *NatService) validateAndGetChunkRequestInfo(chunkReq *nats.Msg) (string, int, []byte, *log.Logger, error) {
	//check if header is not null
	if chunkReq.Header == nil {
		natsErr := NatsServiceError{Status: 400, ErrorMessage: "missing header", ApiStatusCode: 400}
		errorData, err := json.Marshal(natsErr)
		if err != nil {
			return "", -1, nil, nil, err
		}
		respMsg := nats.Msg{Data: errorData, Header: nats.Header{}}
		respMsg.Header.Set(nats_service_common.STATUS, "400")
		err = chunkReq.RespondMsg(&respMsg)
		if err != nil {
			return "", -1, nil, nil, err
		}
		return "", -1, nil, nil, errors.New("missing header")
	}
	chunksId, err := validateChunkStringHeader(chunkReq, nats_service_common.CHUNKS_ID, 400)
	if err != nil {
		return "", -1, nil, nil, err
	}
	chunkIndex, err := validateChunkIntHeader(chunkReq, nats_service_common.CHUNK_INDEX, 400)
	if err != nil {
		return "", -1, nil, nil, err
	}

	data, count, found := ns.chunkCache.chunk(chunksId, chunkIndex)
	if !found {
		natsErr := NatsServiceError{Status: 400, ErrorMessage: fmt.Sprintf("chunksId %s is not in memory", chunkReq.Header.Get(nats_service_common.CHUNKS_ID)), ApiStatusCode: 400}
		errorData, err := json.Marshal(natsErr)
		if err != nil {
			return "", -1, nil, nil, err
		}
		respMsg := nats.Msg{Data: errorData, Header: nats.Header{}}
		respMsg.Header.Set(nats_service_common.STATUS, "400")
		err = chunkReq.RespondMsg(&respMsg)
		if err != nil {
			return "", -1, nil, nil, err
		}
		return "", -1, nil, nil, errors.New("CHUNKS_ID not in cache")
	}

	if chunkIndex < 0 || chunkIndex >= count {
		natsErr := NatsServiceError{Status: 400, ErrorMessage: fmt.Sprintf("chunkIndex %d is out of range", chunkIndex), ApiStatusCode: 400}
		errorData, err := json.Marshal(natsErr)
		if err != nil {
			return "", -1, nil, nil, err
		}
		respMsg := nats.Msg{Data: errorData, Header: nats.Header{}}
		respMsg.Header.Set(nats_service_common.STATUS, "400")
		err = chunkReq.RespondMsg(&respMsg)
		if err != nil {
			return "", -1, nil, nil, err
		}
		return "", -1, nil, nil, errors.New("CHUNK_INDEX out of range")
	}
	//chunksId, chunkIndex, logger, err
	msgId := chunkReq.Header.Get(nats_service_common.MESSAGE_ID)
	if msgId == "" {
		msgId = uuid.New().String()
	}

	return chunksId, chunkIndex, data, createLogger(msgId), nil

}

// downloadRequestChunks downloads chunked request data from the client.
// This mirrors the client-side downloadChunks but runs on the server to
// reassemble chunked request payloads. It returns the pieces as received (no
// copy into a growing buffer) and stops as soon as their total would exceed
// maxBytes (0: no limit). Every piece received is counted in held.
func (ns *NatService) downloadRequestChunks(subject, messageId, chunksId, count string, maxBytes int, held *heldBytes, logger *log.Logger) ([][]byte, error) {
	chunksCount, err := strconv.Atoi(count)
	if err != nil {
		logger.Printf("Error parsing request chunks count: %s", err)
		return nil, err
	}
	if chunksCount < 0 || (maxBytes > 0 && chunksCount > maxBytes) {
		return nil, fmt.Errorf("%w: %d request chunks", ErrRequestTooLarge, chunksCount)
	}

	pieces := make([][]byte, 0, min(chunksCount, 4096))
	total := 0

	for i := 0; i < chunksCount; i++ {
		request := nats.Msg{
			Subject: subject,
			Header:  nats.Header{},
		}

		request.Header.Set(nats_service_common.CHUNKS_ID, chunksId)
		request.Header.Set(nats_service_common.CHUNK_INDEX, strconv.Itoa(i))
		request.Header.Set(nats_service_common.MESSAGE_ID, messageId)

		msg, err := ns.nc.RequestMsg(&request, 30*time.Second)
		if err != nil {
			logger.Printf("Error downloading request chunk %d: %s", i, err)
			return nil, err
		}
		held.add(cap(msg.Data))

		if msg.Header.Get(nats_service_common.STATUS) == "200" {
			total += len(msg.Data)
			if maxBytes > 0 && total > maxBytes {
				return nil, fmt.Errorf("%w: more than %d bytes after %d of %d chunks", ErrRequestTooLarge, maxBytes, i+1, chunksCount)
			}
			pieces = append(pieces, msg.Data)
		} else {
			natsError := &NatsServiceError{}
			parsError := json.Unmarshal(msg.Data, natsError)
			if parsError != nil {
				return nil, fmt.Errorf("invalid response from client chunk server: %s, %w", msg.Data, parsError)
			}
			return nil, fmt.Errorf("unable to retrieve request chunk %d: %v", i, natsError)
		}
	}

	return pieces, nil
}
