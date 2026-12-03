// Compatibility harness server for request limits: the same legacy endpoints built against either library version;
// -limits zero calls SetRequestLimits(RequestLimits{}), -limits on enables limits large enough for every probe (new
// library only, build tag newlib).
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"strings"
	"syscall"

	ns "github.com/transactrx/nats-service/pkg/nats-service"
)

func deterministic(seed int64, n int) []byte {
	b := make([]byte, n)
	rand.New(rand.NewSource(seed)).Read(b)
	return b
}

func main() {
	url := flag.String("url", "nats://127.0.0.1:14222", "isolated local NATS URL")
	limits := flag.String("limits", "unset", "unset, zero or on (zero and on need the new library)")
	flag.Parse()
	svc, err := ns.NewLowLevelDebug("compat.api", "compatq", *url, "", "", 1024*2, 1024*300, false)
	if err != nil {
		log.Fatal(err)
	}
	svc.SetDescription("compat harness")
	svc.SetRepositoryURL("https://example.invalid/compat")
	must := func(err error) {
		if err != nil {
			log.Fatal(err)
		}
	}
	must(svc.AddEndpoint("echo", func(m *ns.NatsMessage) *ns.NatsServiceError { m.ResponseBody = m.Body; return nil }))
	must(svc.AddEndpointWithDoc("big", "5000 compressible bytes", []ns.HeaderDoc{{Name: "X-Api-Key", Required: true}}, nil,
		&ns.ResponseDoc{ContentType: "text/plain"}, func(m *ns.NatsMessage) *ns.NatsServiceError {
			m.ResponseBody = []byte(strings.Repeat("abcde", 1000))
			return nil
		}))
	must(svc.AddEndpoint("huge", func(m *ns.NatsMessage) *ns.NatsServiceError { m.ResponseBody = deterministic(1, 1<<20); return nil }))
	must(svc.AddEndpoint("hugetext", func(m *ns.NatsMessage) *ns.NatsServiceError {
		m.ResponseBody = []byte(strings.Repeat("0123456789", 100000))
		return nil
	}))
	must(svc.AddEndpoint("err", func(m *ns.NatsMessage) *ns.NatsServiceError {
		e := ns.NewServerError("simulated", 5001, fmt.Errorf("boom"))
		return &e
	}))
	must(svc.AddEndpoint("auth", func(m *ns.NatsMessage) *ns.NatsServiceError {
		e := ns.NewAuthorizationError("denied", 4031, nil)
		return &e
	}))
	must(svc.AddEndpoint("status201", func(m *ns.NatsMessage) *ns.NatsServiceError {
		m.ResponseHeader = map[string][]string{"status": {"201"}, "X-Custom": {"v"}}
		m.ResponseBody = []byte("created")
		return nil
	}))
	must(svc.AddEndpointWithDocs([]ns.EndpointRegistration{{Path: "users.:userId", Description: "params",
		Parameters: []ns.ParameterDoc{{Name: "userId", Example: "U1"}},
		Handler: func(m *ns.NatsMessage) *ns.NatsServiceError {
			m.ResponseBody = []byte("hello " + m.Parameters["userId"])
			return nil
		}}}))
	must(svc.AddEndpoint("wild.*.x", func(m *ns.NatsMessage) *ns.NatsServiceError { m.ResponseBody = []byte(m.Path); return nil }))
	must(svc.AddEndpoint("digest", func(m *ns.NatsMessage) *ns.NatsServiceError {
		s := sha256.Sum256(m.Body)
		m.ResponseBody = []byte(fmt.Sprintf("%d %s", len(m.Body), hex.EncodeToString(s[:])))
		return nil
	}))
	if *limits != "unset" {
		setLimits(svc, *limits)
	}
	must(svc.Start())
	must(svc.GetNatsService().Flush())
	fmt.Println("READY")
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	_ = svc.Shutdown()
}
