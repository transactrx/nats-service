//go:build newlib

package main

import (
	"io"

	ns "github.com/transactrx/nats-service/pkg/nats-service"
)

func enableStreams(svc *ns.NatService) {
	if err := svc.EnableStreaming(ns.StreamConfig{}); err != nil {
		panic(err)
	}
	if err := svc.AddStreamEndpoint(ns.StreamEndpoint{Path: "files.upload", Description: "upload", Upload: func(r *ns.StreamRequest, b io.Reader) *ns.NatsServiceError {
		_, _ = io.Copy(io.Discard, b)
		return nil
	}}); err != nil {
		panic(err)
	}
}
