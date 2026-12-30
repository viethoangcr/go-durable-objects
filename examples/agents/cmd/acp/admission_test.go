package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/acp-go-sdk"
	"github.com/viethoangcr/go-durable-objects/examples/internal/actors/agent"
)

func TestWarmStartLostBeforeOverload(t *testing.T) {
	life, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(life)
	defer cancel()
	dst, err := url.Parse(server(t))
	if err != nil {
		t.Fatal(err)
	}
	upstream := httputil.NewSingleHostReverseProxy(dst)
	var starts atomic.Int32
	warm := make(chan string, 1)
	attempts := make(chan string, 4)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/new") {
			warm <- r.RemoteAddr
		}
		if strings.HasSuffix(r.URL.Path, "/start") {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			attempts <- r.Header.Get("Idempotency-Key") + ":" + string(body)
			switch starts.Add(1) {
			case 1:
				if r.RemoteAddr != <-warm {
					t.Error("start did not reuse the session/new connection")
				}
				rec := httptest.NewRecorder()
				upstream.ServeHTTP(rec, r)
				if rec.Code != 200 {
					t.Errorf("start did not commit: %d", rec.Code)
				}
				panic(http.ErrAbortHandler) // drop the committed response
			case 2:
				cancel()
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
		}
		upstream.ServeHTTP(w, r)
	}))
	defer proxy.Close()
	b := &bridge{life: life, server: proxy.URL, token: rand.Text(), output: make(chan any, 4)}
	s, err := b.NewSession(ctx, acp.NewSessionRequest{Cwd: "/"})
	if err != nil {
		t.Fatal(err)
	}
	reply, err := b.Prompt(ctx, acp.PromptRequest{SessionId: s.SessionId, Prompt: []acp.ContentBlock{acp.TextBlock("/wait")}})
	if err != nil || reply.StopReason != acp.StopReasonCancelled {
		t.Fatal(reply, err)
	}
	state, err := b.read(life, s.SessionId, false)
	if err != nil || starts.Load() != 3 || state.Status != agent.Cancelled || len(state.History) != 3 {
		t.Fatalf("starts=%d status=%s history=%d: %v", starts.Load(), state.Status, len(state.History), err)
	}
	first := <-attempts
	for range 2 {
		if retry := <-attempts; retry != first {
			t.Fatal("start key or payload changed")
		}
	}
}

func TestCancelDuringTLSSetup(t *testing.T) {
	life, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(life)
	defer cancel()
	var starts atomic.Int32
	target := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		starts.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	hello, release := make(chan struct{}), make(chan struct{})
	target.TLS = &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		close(hello)
		<-release
		return nil, nil
	}}
	target.StartTLS()
	defer target.Close()
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	prev := http.DefaultClient
	http.DefaultClient = target.Client()
	defer func() { http.DefaultClient = prev }()
	b := &bridge{life: life, server: target.URL, token: rand.Text(), output: make(chan any, 4)}
	id := acp.SessionId(rand.Text())
	b.servers.Store(id, &servers{})
	result := make(chan error, 1)
	go func() {
		p := acp.PromptRequest{SessionId: id, Prompt: []acp.ContentBlock{acp.TextBlock("/ask " + rand.Text() + " never")}}
		reply, err := b.Prompt(ctx, p)
		if err == nil && reply.StopReason != acp.StopReasonCancelled {
			err = acp.NewInternalError(reply)
		}
		result <- err
	}()
	select {
	case <-hello:
	case <-life.Done():
		t.Fatal("no TLS handshake")
	}
	cancel()
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation waited for the TLS handshake")
	}
	unblock()
	target.Close()
	if n := starts.Load(); n != 0 {
		t.Fatalf("%d starts after pre-dispatch cancellation", n)
	}
}
