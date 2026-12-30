package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	godo "github.com/viethoangcr/go-durable-objects"

	"github.com/viethoangcr/go-durable-objects/examples/starter/template/internal/actors/counter"
)

func TestUpstream(t *testing.T) {
	t.Parallel()
	cfg := godo.LocalConfig()
	cfg.Server.HTTPAddr, cfg.Server.GRPCAddr = "127.0.0.1:0", ""
	app, err := godo.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Register(counter.Namespace, counter.Definition()); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := app.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	handler, err := newHandler("http://"+app.HTTPAddr(), `{"a-token":"acme","b-token":"other"}`)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	for _, test := range []struct {
		name, method, path, token, key, body string
		status                               int
		want                                 string
	}{
		{"add", "POST", "/counters/visits/add", "a-token", "op-1", `{"amount":3}`, 200, `{"value":3,"changes":1}`},
		{"replay", "POST", "/counters/visits/add", "a-token", "op-1", `{ "amount": 3 }`, 200, `{"value":3,"changes":1}`},
		{"conflict", "POST", "/counters/visits/add", "a-token", "op-1", `{"amount":4}`, 409, `{"error":"idempotency_conflict"}`},
		{"get", "GET", "/counters/visits", "a-token", "", "", 200, `{"value":3,"changes":1}`},
		{"other tenant", "GET", "/counters/visits", "b-token", "", "", 200, `{"value":0,"changes":0}`},
		{"no token", "GET", "/counters/visits", "", "", "", 401, `{"error":"unauthenticated"}`},
		{"no key", "POST", "/counters/visits/add", "a-token", "", `{"amount":3}`, 400, `{"error":"invalid_idempotency_key"}`},
		{"bad amount", "POST", "/counters/visits/add", "a-token", "op-2", `{"amount":0}`, 400, `{"error":"invalid_amount"}`},
		{"tenant in ID", "GET", "/counters/other:visits", "a-token", "", "", 400, `{"error":"invalid_id"}`},
	} {
		req, err := http.NewRequestWithContext(t.Context(), test.method, server.URL+test.path, strings.NewReader(test.body))
		if err != nil {
			t.Fatal(err)
		}
		if test.token != "" {
			req.Header.Set("Authorization", "Bearer "+test.token)
		}
		req.Header.Set("Idempotency-Key", test.key)
		res, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil || res.StatusCode != test.status || strings.TrimSpace(string(body)) != test.want {
			t.Errorf("%s = %d %s %v, want %d %s", test.name, res.StatusCode, body, err, test.status, test.want)
		}
	}
}

// Without an answer from the server, the caller must learn that the change may
// have been applied.
func TestLostReplyIsUnknown(t *testing.T) {
	t.Parallel()
	backend := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }))
	t.Cleanup(backend.Close)
	handler, err := newHandler(backend.URL, `{"a-token":"acme"}`)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), callBudget/20)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, "POST", "/counters/visits/add", strings.NewReader(`{"amount":1}`))
	req.Header.Set("Authorization", "Bearer a-token")
	req.Header.Set("Idempotency-Key", "op-1")
	res := httptest.NewRecorder()
	handler.ServeHTTP(res, req)
	if res.Code != http.StatusGatewayTimeout {
		t.Fatalf("lost reply = %d %s", res.Code, res.Body)
	}
}
