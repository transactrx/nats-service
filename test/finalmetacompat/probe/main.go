// Probe for the final-metadata compatibility matrix: downloads fmc.api's "dl" stream once and prints one JSON line:
// the verified byte count and SHA-256, the MD5 of the bytes received, the accept's application headers, and (new
// library only) whether final metadata was agreed and what it carried.
package main

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/nats-io/nats.go"
	client "github.com/transactrx/nats-service/pkg/nats-service-client"
	common "github.com/transactrx/nats-service/pkg/nats-service-common"
)

func main() {
	url := flag.String("url", "nats://127.0.0.1:14222", "isolated NATS")
	ask := flag.Bool("ask", false, "ask for final metadata (new library only)")
	flag.Parse()
	nc, err := nats.Connect(*url)
	if err != nil {
		fmt.Println(err)
		os.Exit(2)
	}
	defer nc.Close()
	h := md5.New()
	res, se, err := client.NewClientFromConnection(nc).Download(context.Background(), common.StreamOpenSubject("fmc.api", "dl"), nil, h, options(*ask))
	out := map[string]any{"error": fmt.Sprint(err), "serviceError": se}
	if res != nil {
		var hdr []string
		for k, v := range res.Header {
			if !strings.HasPrefix(k, "_") && k != "status" {
				hdr = append(hdr, k+"="+strings.Join(v, ","))
			}
		}
		sort.Strings(hdr)
		out["status"], out["bytes"], out["sha256"], out["acceptHeaders"] = res.Status, res.Bytes, res.SHA256, hdr
		out["receivedMD5"] = hex.EncodeToString(h.Sum(nil))
		final(res, out)
	}
	b, _ := json.Marshal(out)
	fmt.Println(string(b))
}
