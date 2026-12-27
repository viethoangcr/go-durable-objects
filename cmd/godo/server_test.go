package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/examples/demo"
)

func TestStandaloneLocalDemoRoutes(t *testing.T) {
	cfg := godo.LocalConfig()
	cfg.Server.HTTPAddr = "127.0.0.1:0"
	cfg.Server.GRPCAddr = ""
	app, err := newStandaloneApp(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := app.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, req := range []struct{ method, path, body string }{
		{http.MethodGet, "/chat/", ""},
		{http.MethodGet, "/editor/", ""},
		{http.MethodPost, "/v1/actors/chatroom/room/send_message", "hello"},
		{http.MethodPost, "/v1/actors/document/example/read", ""},
		{http.MethodPost, "/v1/actors/counter/example/increment", ""},
		{http.MethodPost, "/v1/actors/agent/demo-session-001/new", `{"token":"demo-token-00001","cwd":"/tmp"}`},
		{http.MethodPost, "/v1/actors/agent/demo-session-001/read", ""},
	} {
		request, err := http.NewRequestWithContext(ctx, req.method, "http://"+app.HTTPAddr()+req.path, strings.NewReader(req.body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Idempotency-Key", "demo-test")
		res, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil || res.StatusCode != http.StatusOK {
			t.Fatalf("%s %s: %d %q, %v", req.method, req.path, res.StatusCode, body, err)
		}
	}
}

func TestApplyWriteBehind(t *testing.T) {
	reg := demo.Registry()
	if err := applyWriteBehind(reg, map[string]time.Duration{"counter": 250 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if got := reg["counter"].WriteBehindWindow; got != 250*time.Millisecond {
		t.Fatalf("WriteBehindWindow = %v, want 250ms", got)
	}
	if err := applyWriteBehind(reg, map[string]time.Duration{"missing": time.Second}); err == nil {
		t.Fatal("unknown namespace accepted")
	}
}

func TestRunAppWaitsForDrainPastDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered, release := make(chan struct{}, 2), make(chan struct{})
	cfg := godo.LocalConfig()
	cfg.Server.HTTPAddr, cfg.Server.GRPCAddr = "127.0.0.1:0", ""
	cfg.Server.ShutdownTimeout = 20 * time.Millisecond
	app, err := godo.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Register("slow", actor.Definition{Methods: map[string]actor.Method{
		"wait": {Handle: func(context.Context, *actor.Turn, *actor.Request) (*actor.Response, error) {
			entered <- struct{}{}
			<-release
			return &actor.Response{}, nil
		}},
	}}); err != nil {
		t.Fatal(err)
	}
	runErr := make(chan error, 1)
	go func() { runErr <- runApp(ctx, app) }()
	for !app.Ready() {
		select {
		case err := <-runErr:
			t.Fatal(err)
		case <-time.After(time.Millisecond):
		}
	}
	invokeErr := make(chan error, 1)
	go func() {
		_, err := app.Invoke(t.Context(), &actor.Request{Namespace: "slow", ActorId: "one", Method: "wait", IdempotencyKey: "k"})
		invokeErr <- err
	}()
	select {
	case <-entered:
	case err := <-invokeErr:
		t.Fatal(err)
	}
	cancel()
	select {
	case err := <-runErr:
		t.Fatalf("runApp returned during an admitted turn: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	if err := <-invokeErr; err != nil {
		t.Fatalf("admitted turn: %v", err)
	}
	if err := <-runErr; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("runApp = %v, want deadline exceeded", err)
	}
}

func TestBuildHealthAndPublicMux(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	ready := true
	hmux := buildHealthMux(ctx, func() bool { return ready }, true)

	rec := httptest.NewRecorder()
	hmux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("ready=true status = %d, want 200", rec.Code)
	}

	ready = false
	rec = httptest.NewRecorder()
	hmux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("ready=false status = %d, want 503", rec.Code)
	}

	ready = true
	cancel()
	rec = httptest.NewRecorder()
	hmux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ready", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("canceled ctx status = %d, want 503", rec.Code)
	}

	rec = httptest.NewRecorder()
	hmux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", rec.Code)
	}

	rec = httptest.NewRecorder()
	hmux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/debug/pprof/ status = %d, want 200", rec.Code)
	}

	pmux := buildPublicMux(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))
	rec = httptest.NewRecorder()
	pmux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/actors/counter/a/get", nil))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("public fallback status = %d, want 202", rec.Code)
	}
}
