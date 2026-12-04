//go:build newlib

package main

import (
	"github.com/nats-io/nats.go"
	ns "github.com/transactrx/nats-service/pkg/nats-service"
)

func endpoint() ns.StreamEndpoint {
	return ns.StreamEndpoint{Path: "dl", FinalMetadata: true, Download: download}
}

func setFinal(req *ns.StreamRequest, md5hex string) {
	if req.FinalMetadataAgreed() {
		req.FinalHeader = nats.Header{}
		req.FinalHeader.Set("MD5_HEX", md5hex)
	}
}
