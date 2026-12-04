//go:build !newlib

package main

import ns "github.com/transactrx/nats-service/pkg/nats-service"

func endpoint() ns.StreamEndpoint { return ns.StreamEndpoint{Path: "dl", Download: download} }

func setFinal(*ns.StreamRequest, string) {}
