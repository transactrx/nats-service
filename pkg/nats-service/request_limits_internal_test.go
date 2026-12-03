package nats_service

import (
	"bytes"
	"compress/gzip"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

func TestSetRequestLimitsValidation(t *testing.T) {
	ns := &NatService{}
	if err := ns.SetRequestLimits(RequestLimits{}); err != nil || ns.requestLimits != nil {
		t.Fatalf("zero value must be a no-op: %v %v", err, ns.requestLimits)
	}
	bad := []RequestLimits{
		{MaxWireBytes: -1}, {MaxBodyBytes: -1}, {MaxChunks: -1}, {MaxInFlight: -1},
		{MaxInFlight: 1, MaxWaiting: -1, AdmissionWait: time.Second},
		{MaxWaiting: 1, AdmissionWait: time.Second},  // waiting without MaxInFlight
		{AdmissionWait: time.Second},                 // wait without MaxInFlight
		{MaxInFlight: 1, MaxWaiting: 1},              // waiting without a wait time
		{MaxInFlight: 1, AdmissionWait: time.Second}, // wait time without waiting room
	}
	for _, l := range bad {
		if err := ns.SetRequestLimits(l); !errors.Is(err, ConfigError) || ns.requestLimits != nil {
			t.Errorf("%+v: err %v, limiter %v", l, err, ns.requestLimits)
		}
	}
	if err := ns.SetRequestLimits(RequestLimits{MaxBodyBytes: 10}); err != nil || ns.requestLimits == nil || ns.requestLimits.slots != nil {
		t.Fatalf("body limit only: %v %+v", err, ns.requestLimits)
	}
	if err := ns.SetRequestLimits(RequestLimits{}); err != nil || ns.requestLimits != nil {
		t.Fatalf("zero value before Start clears earlier limits: %v", err)
	}
	if err := ns.SetRequestLimits(RequestLimits{MaxInFlight: 2, MaxWaiting: 3, AdmissionWait: time.Second}); err != nil || cap(ns.requestLimits.slots) != 2 {
		t.Fatalf("admission: %v", err)
	}
	ns.subscription = &nats.Subscription{} // as after Start
	if err := ns.SetRequestLimits(RequestLimits{MaxBodyBytes: 1}); !errors.Is(err, ConfigError) {
		t.Fatalf("after Start: %v", err)
	}
	if err := ns.SetRequestLimits(RequestLimits{}); !errors.Is(err, ConfigError) {
		t.Fatalf("removing limits after Start: %v", err)
	}
	plain := &NatService{subscription: &nats.Subscription{}}
	if err := plain.SetRequestLimits(RequestLimits{}); err != nil || plain.requestLimits != nil {
		t.Fatalf("zero value after Start on a service without limits must be a no-op: %v", err)
	}
}

func gz(b []byte) []byte {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, _ = w.Write(b)
	_ = w.Close()
	return buf.Bytes()
}

func TestGunzipLimited(t *testing.T) {
	body := bytes.Repeat([]byte("a"), 1000)
	for _, max := range []int64{0, 1000, 5000} {
		if got, err := gunzipLimited(gz(body), max); err != nil || !bytes.Equal(got, body) {
			t.Errorf("max %d: %v", max, err)
		}
	}
	if _, err := gunzipLimited(gz(body), 999); !errors.Is(err, errBodyLimit) {
		t.Errorf("one byte over: %v", err)
	}
	if _, err := gunzipLimited([]byte("not gzip"), 10); err == nil || errors.Is(err, errBodyLimit) {
		t.Errorf("invalid gzip: %v", err)
	}
}

func TestRefusedBeforeHandler(t *testing.T) {
	if r, ok := RefusedBeforeHandler(&NatsServiceError{Status: 413, InternalErr: RefusedInternalPrefix + RefusalBodyTooLarge}); !ok || r != RefusalBodyTooLarge {
		t.Fatalf("refusal: %q %v", r, ok)
	}
	if r, ok := RefusedBeforeHandler(&NatsServiceError{Status: 400, InternalErr: RefusedInternalPrefix + RefusalUnreadable + ": request chunk 2: timeout"}); !ok || r != RefusalUnreadable {
		t.Fatalf("refusal with cause: %q %v", r, ok)
	}
	for _, e := range []*NatsServiceError{nil, {Status: 413, ApiStatusCode: 413, ErrorMessage: "too large"},
		{Status: 503, InternalErr: "service busy"}, {Status: 503, InternalErr: RefusedInternalPrefix + "made-up"}} {
		if _, ok := RefusedBeforeHandler(e); ok {
			t.Errorf("%+v recognised as a library refusal", e)
		}
	}
}
