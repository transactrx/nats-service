// Compatibility probe: drives the legacy request/reply surface through the
// client library under test and through raw NATS messages, and prints a
// normalized, deterministic JSON report.
package main

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	client "github.com/transactrx/nats-service/pkg/nats-service-client"
)

var (
	uuidRe     = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`)
	inboxRe    = regexp.MustCompile(`_INBOX\.[A-Za-z0-9]+(\.[A-Za-z0-9]+)?`)
	instanceRe = regexp.MustCompile(`"instanceId":"[^"]*"`)
	timeRe     = regexp.MustCompile(`"(startTime|uptime)":"[^"]*"`)
	latencyRe  = regexp.MustCompile(`"latency":\{[^}]*\}`)
)

func norm(s string) string {
	s = uuidRe.ReplaceAllString(s, "<uuid>")
	s = inboxRe.ReplaceAllString(s, "<inbox>")
	s = instanceRe.ReplaceAllString(s, `"instanceId":"<instance>"`)
	s = timeRe.ReplaceAllString(s, `"$1":"<time>"`)
	return latencyRe.ReplaceAllString(s, `"latency":<latency>`)
}

func digest(b []byte) string {
	s := sha256.Sum256(b)
	return fmt.Sprintf("%d:%s", len(b), hex.EncodeToString(s[:8]))
}

func headers(h nats.Header) string {
	keys := make([]string, 0, len(h))
	for k := range h {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		parts = append(parts, k+"="+strings.Join(h[k], ","))
	}
	return norm(strings.Join(parts, "; "))
}

func clientHeaders(h client.Header) string { return headers(nats.Header(h)) }

func main() {
	url := flag.String("url", "nats://127.0.0.1:14222", "isolated local NATS URL")
	flag.Parse()
	nc, err := nats.Connect(*url)
	if err != nil {
		panic(err)
	}
	defer nc.Close()
	cl := client.NewClientFromConnection(nc)
	out := map[string]string{}
	rnd := make([]byte, 100*1024)
	rand.New(rand.NewSource(5)).Read(rnd)

	// 1. Through the client library.
	clientCases := []struct {
		name, subject string
		header        client.Header
		body          []byte
	}{
		{"echo-small", "compat.api.echo", nil, []byte("hello")},
		{"echo-3k-compressed-request", "compat.api.echo", nil, bytes.Repeat([]byte("z"), 3000)},
		{"big-compressed-response", "compat.api.big", client.Header{"X-Api-Key": {"k"}}, nil},
		{"huge-chunked-response", "compat.api.huge", nil, nil},
		{"hugetext-compressed-not-chunked", "compat.api.hugetext", nil, nil},
		{"error-500", "compat.api.err", nil, nil},
		{"error-403", "compat.api.auth", nil, nil},
		{"status-201", "compat.api.status201", nil, nil},
		{"params", "compat.api.users.U42", nil, nil},
		{"wildcard", "compat.api.wild.abc.x", nil, nil},
		{"not-found", "compat.api.nope", nil, nil},
		{"chunked-request-100k", "compat.api.digest", nil, rnd},
		{"stream-subject-from-legacy-client", "compat.api_.stream.v1.open.files.upload", nil, []byte("x")},
	}
	for _, c := range clientCases {
		resp, svcErr, err := cl.DoRequest("11111111-2222-3333-4444-555555555555", c.subject, c.header, c.body, 5*time.Second)
		r := ""
		if err != nil {
			r += "err=" + norm(err.Error()) + " "
		}
		if svcErr != nil {
			b, _ := json.Marshal(svcErr)
			r += "svcErr=" + norm(string(b)) + " "
		}
		if resp != nil {
			r += "data=" + digest(resp.Data) + " header=" + clientHeaders(resp.Header)
			if len(resp.Data) < 200 {
				r += " text=" + norm(string(resp.Data))
			}
		}
		out["client/"+c.name] = r
	}

	// 2. Raw wire replies for identical request messages.
	raw := func(name, subject string, data []byte, extra nats.Header) *nats.Msg {
		m := &nats.Msg{Subject: subject, Header: nats.Header{}, Data: data}
		m.Header.Set("_Message_Id", "99999999-8888-7777-6666-555555555555")
		for k, v := range extra {
			m.Header[k] = v
		}
		reply, err := nc.RequestMsg(m, 5*time.Second)
		if err != nil {
			out["raw/"+name] = "err=" + norm(err.Error())
			return nil
		}
		body := reply.Data
		dec := ""
		if reply.Header.Get("_Compression") == "gzip" && len(body) > 0 {
			zr, err := gzip.NewReader(bytes.NewReader(body))
			if err == nil {
				plain, _ := io.ReadAll(zr)
				dec = " decompressed=" + digest(plain)
			}
		}
		out["raw/"+name] = "header=" + headers(reply.Header) + " data=" + digest(body) + dec
		return reply
	}
	raw("echo", "compat.api.echo", []byte("hello"), nil)
	raw("big", "compat.api.big", nil, nil)
	raw("hugetext", "compat.api.hugetext", nil, nil)
	raw("err", "compat.api.err", nil, nil)
	raw("status201", "compat.api.status201", nil, nil)
	raw("not-found", "compat.api.nope", nil, nil)
	raw("no-headers", "compat.api.echo", []byte("x"), nats.Header{"_Message_Id": {""}})
	if reply := raw("huge", "compat.api.huge", nil, nil); reply != nil {
		n, _ := strconv.Atoi(reply.Header.Get("_Chunked_Length"))
		h := sha256.New()
		for i := 0; i < n; i++ {
			cm := &nats.Msg{Subject: reply.Header.Get("_Chunked_Subject"), Header: nats.Header{}}
			cm.Header.Set("_Chunks_Id", reply.Header.Get("_Chunks_Id"))
			cm.Header.Set("_Chunk_Index", strconv.Itoa(i))
			cr, err := nc.RequestMsg(cm, 5*time.Second)
			if err != nil {
				out["raw/huge-chunks"] = "err=" + err.Error()
				break
			}
			h.Write(cr.Data)
			out[fmt.Sprintf("raw/huge-chunk-%d", i)] = "header=" + headers(cr.Header) + " data=" + digest(cr.Data)
		}
		out["raw/huge-chunks-sha"] = hex.EncodeToString(h.Sum(nil))[:16]
	}
	// Chunk responder validation errors.
	if reply := raw("huge-again", "compat.api.huge", nil, nil); reply != nil {
		cm := &nats.Msg{Subject: reply.Header.Get("_Chunked_Subject"), Header: nats.Header{}}
		cm.Header.Set("_Chunks_Id", "not-a-real-id")
		cm.Header.Set("_Chunk_Index", "0")
		if cr, err := nc.RequestMsg(cm, 5*time.Second); err == nil {
			out["raw/chunk-unknown-id"] = "header=" + headers(cr.Header) + " data=" + norm(string(cr.Data))
		}
	}

	// 3. Discovery, docs and stats, as raw bytes.
	inbox := nats.NewInbox()
	sub, _ := nc.SubscribeSync(inbox)
	_ = nc.PublishRequest("_discovery.all", inbox, nil)
	for {
		m, err := sub.NextMsg(time.Second)
		if err != nil {
			break
		}
		if strings.Contains(string(m.Data), `"compat.api"`) {
			out["discovery/_discovery.all"] = norm(string(m.Data))
		}
	}
	if reply := raw("api-docs", "compat.api._api_docs", nil, nil); reply != nil {
		zr, err := gzip.NewReader(bytes.NewReader(reply.Data))
		if err == nil {
			plain, _ := io.ReadAll(zr)
			out["discovery/_api_docs-json"] = norm(string(plain))
		} else {
			out["discovery/_api_docs-json"] = norm(string(reply.Data))
		}
	}
	sub2, _ := nc.SubscribeSync(nats.NewInbox())
	_ = nc.PublishRequest("compat.api._stats", sub2.Subject, nil)
	var stats []string
	for {
		m, err := sub2.NextMsg(time.Second)
		if err != nil {
			break
		}
		stats = append(stats, "header="+headers(m.Header)+" body="+norm(string(m.Data)))
	}
	sort.Strings(stats)
	for i, s := range stats {
		out[fmt.Sprintf("discovery/_stats-reply-%d", i)] = s
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(out)
}
