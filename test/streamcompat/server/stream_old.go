//go:build !newlib

package main

import (
	"log"

	ns "github.com/transactrx/nats-service/pkg/nats-service"
)

func enableStreams(*ns.NatService) { log.Fatal("-stream needs the new library (build tag newlib)") }
