//go:build !newlib

package main

import (
	"log"

	ns "github.com/transactrx/nats-service/pkg/nats-service"
)

func setLimits(*ns.NatService, string) {
	log.Fatal("-limits zero|on needs the new library (build tag newlib)")
}
