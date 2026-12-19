package r2

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

func TestConditionalPut(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "PUT" || r.Header.Get("If-Match") != `"old"` || r.Header.Get("Expect") != "" ||
			!strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
			t.Errorf("unexpected signed PUT: %v", r.Header)
		}
		switch attempts.Add(1) {
		case 1:
			w.WriteHeader(412)
		case 2:
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(409)
			w.Write([]byte(`<Error><Code>ConditionalRequestConflict</Code></Error>`))
		case 3:
			w.WriteHeader(409)
		case 4:
			w.WriteHeader(503)
		case 5:
			w.WriteHeader(429)
		default:
			w.Header().Set("ETag", `"new"`)
		}
	}))
	defer server.Close()
	c, err := New(server.URL, "bucket", "v1/", "access", "secret")
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	for _, guard := range []string{"*", `W/"old"`, `"a","old"`, "old"} {
		if _, _, err := c.PutIfMatch(ctx, "test", nil, guard); err == nil {
			t.Fatalf("accepted %s", guard)
		}
	}
	put := func() (string, bool, error) {
		return c.PutIfMatch(ctx, "test.ltx", make([]byte, 3<<20), `"old"`)
	}
	if _, ok, err := put(); ok || err != nil {
		t.Fatal("412", err)
	}
	if _, ok, err := put(); ok || err != nil {
		t.Fatal("409 ConditionalRequestConflict on guarded put must return conflict without hard error", err)
	}
	if _, ok, err := put(); ok || !errors.Is(err, store.ErrOutcomeUnknown) {
		t.Fatal("ambiguous 409 on guarded put must return ErrOutcomeUnknown for settlement", err)
	}
	if _, ok, err := put(); ok || !errors.Is(err, store.ErrOutcomeUnknown) || attempts.Load() != 4 {
		t.Fatal("503 or hidden retry", err)
	}
	if v, ok, err := put(); !ok || v != `"new"` || err != nil || attempts.Load() != 6 {
		t.Fatal("429", err)
	}
}

func TestThrottleBudget(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err := request(ctx, func() (*int, error) {
		cancel()
		return nil, throttled{}
	})
	if !errors.Is(err, store.ErrThrottled) || !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

type throttled struct{}

func (throttled) Error() string       { return "throttled" }
func (throttled) HTTPStatusCode() int { return 429 }
