//go:build newlib

package main

import (
	"log"
	"time"

	ns "github.com/transactrx/nats-service/pkg/nats-service"
)

func setLimits(svc *ns.NatService, mode string) {
	var l ns.RequestLimits
	switch mode {
	case "zero":
	case "on": // larger than every probe: the protection is active but refuses nothing here
		l = ns.RequestLimits{MaxWireBytes: 8 << 20, MaxBodyBytes: 8 << 20, MaxChunks: 4096, MaxInFlight: 64, MaxWaiting: 256,
			AdmissionWait: 5 * time.Second}
	default:
		log.Fatalf("unknown -limits %q", mode)
	}
	if err := svc.SetRequestLimits(l); err != nil {
		log.Fatal(err)
	}
}
