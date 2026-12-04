//go:build newlib

package main

import client "github.com/transactrx/nats-service/pkg/nats-service-client"

func options(ask bool) *client.StreamOptions { return &client.StreamOptions{FinalMetadata: ask} }

func final(res *client.StreamResult, out map[string]any) {
	out["finalMetadata"] = res.FinalMetadata
	if res.Trailer != nil {
		out["trailerMD5"] = res.Trailer.Get("MD5_HEX")
	}
}
