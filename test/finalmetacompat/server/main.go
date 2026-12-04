// Harness service for the final-metadata compatibility matrix: one stream download endpoint "dl" that writes
// 3 MiB + 7 pseudo-random bytes, computing their MD5 while writing. Built against the previous release it is a plain
// protocol v1 endpoint; built with the newlib tag it offers final metadata and sends the MD5 when the client asks.
package main

import (
	"crypto/md5"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"syscall"

	ns "github.com/transactrx/nats-service/pkg/nats-service"
)

const size = 3<<20 + 7

func payload() io.Reader { return io.LimitReader(rand.New(rand.NewSource(42)), size) }

func download(req *ns.StreamRequest, w io.Writer) *ns.NatsServiceError {
	h := md5.New()
	req.ResponseHeader.Set("x-harness", "finalmetacompat")
	if _, err := io.Copy(io.MultiWriter(w, h), payload()); err != nil {
		e := ns.NewServerError("download failed", 5000, err)
		return &e
	}
	setFinal(req, hex.EncodeToString(h.Sum(nil)))
	return nil
}

func main() {
	url := flag.String("url", "nats://127.0.0.1:14222", "isolated NATS")
	base := flag.String("base", "fmc.api", "base path")
	flag.Parse()
	svc, err := ns.NewLowLevelDebug(*base, "fmc", *url, "", "", 2048, 300*1024, false)
	if err != nil {
		log.Fatal(err)
	}
	if err := svc.EnableStreaming(ns.StreamConfig{}); err != nil {
		log.Fatal(err)
	}
	if err := svc.AddStreamEndpoint(endpoint()); err != nil {
		log.Fatal(err)
	}
	if err := svc.Start(); err != nil {
		log.Fatal(err)
	}
	_ = svc.GetNatsService().Flush()
	fmt.Println("READY")
	c := make(chan os.Signal, 1)
	signal.Notify(c, syscall.SIGTERM, os.Interrupt)
	<-c
	_ = svc.Shutdown()
}
