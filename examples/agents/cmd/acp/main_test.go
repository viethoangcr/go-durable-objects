package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/coder/acp-go-sdk"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/examples/internal/actors/agent"
)

func server(t *testing.T) string {
	var m *actor.Manager
	d := agent.Definition(func(ctx context.Context, req *actor.Request) (*actor.Response, error) {
		return m.Invoke(ctx, req)
	}, false)
	m, err := actor.NewManager(actor.Registry{agent.Namespace: d}, actor.NewVolatile(32<<20), actor.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	s := httptest.NewServer(actor.Server{Manager: m}.HTTP())
	t.Cleanup(s.Close)
	return s.URL
}

func TestPromptIsolationAndLoad(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	b := &bridge{server: server(t), token: rand.Text()}
	in, write := io.Pipe()
	read, out := io.Pipe()
	defer write.Close()
	defer out.Close()
	go b.serve(ctx, in, out)
	updates := make(chan acp.SessionNotification, 16)
	c := acp.NewConnection(func(_ context.Context, method string, raw jsontext.Value) (any, *acp.RequestError) {
		var n acp.SessionNotification
		if method != "session/update" || json.Unmarshal(raw, &n) != nil {
			return nil, acp.NewInvalidParams(method)
		}
		updates <- n
		return nil, nil
	}, write, read)
	next := func(id acp.SessionId) acp.SessionNotification {
		t.Helper()
		select {
		case n := <-updates:
			if n.SessionId != id {
				t.Fatalf("update for %s while expecting %s", n.SessionId, id)
			}
			return n
		case <-ctx.Done():
			t.Fatal("missing update")
		}
		return acp.SessionNotification{}
	}
	create := func() (acp.SessionId, error) {
		s, err := acp.SendRequest[acp.NewSessionResponse](c, ctx, "session/new", acp.NewSessionRequest{Cwd: "/"})
		return s.SessionId, err
	}
	if _, err := create(); err == nil {
		t.Fatal("new before initialize")
	}
	init, err := acp.SendRequest[acp.InitializeResponse](c, ctx, "initialize", acp.InitializeRequest{ProtocolVersion: 1})
	if err != nil || !init.AgentCapabilities.LoadSession || init.AgentCapabilities.PromptCapabilities.Image {
		t.Fatal(init, err)
	}
	a, err := create()
	if err != nil {
		t.Fatal(err)
	}
	z, err := create()
	if err != nil || a == z {
		t.Fatal(z, err)
	}
	prompt := func(id acp.SessionId, text string) (acp.PromptResponse, error) {
		return acp.SendRequest[acp.PromptResponse](c, ctx, "session/prompt", acp.PromptRequest{SessionId: id, Prompt: []acp.ContentBlock{acp.TextBlock(text)}})
	}
	if _, err := prompt(a, strings.Repeat("x", 4300)); err == nil {
		t.Fatal("accepted oversized prompt")
	}
	stopped := make(chan error, 1)
	go func() {
		result, err := prompt(a, "/wait")
		if err == nil && result.StopReason != acp.StopReasonCancelled {
			err = acp.NewInternalError(result)
		}
		stopped <- err
	}()
	progress := next(a)
	if _, err := prompt(a, "overlap"); err == nil {
		t.Fatal("admitted a second prompt")
	}
	if result, err := prompt(z, "other"); err != nil || result.StopReason != acp.StopReasonEndTurn {
		t.Fatal(result, err)
	}
	next(z)
	if n := next(z); n.Update.AgentMessageChunk.Content.Text.Text != "Echo: other" {
		t.Fatal(n)
	}
	if err := c.SendNotification(ctx, "session/cancel", acp.CancelNotification{SessionId: a}); err != nil {
		t.Fatal(err)
	}
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	stop := next(a)
	if _, err := acp.SendRequest[acp.LoadSessionResponse](c, ctx, "session/load", acp.LoadSessionRequest{SessionId: a, Cwd: "/"}); err != nil {
		t.Fatal(err)
	}
	if next(a).Update.UserMessageChunk.Content.Text.Text != "/wait" || !reflect.DeepEqual(next(a), progress) || !reflect.DeepEqual(next(a), stop) {
		t.Fatal("load did not replay original updates in order")
	}
	if result, err := prompt(a, "/ask "+string(z)+" hello"); err != nil || result.StopReason != acp.StopReasonEndTurn {
		t.Fatal(result, err)
	}
	next(a)
	if n := next(a); n.Update.AgentMessageChunk.Content.Text.Text != "Echo from "+string(z)+": hello" {
		t.Fatal(n)
	}
}

func TestReplyEmptyResultIsOneLine(t *testing.T) {
	b := &bridge{life: t.Context(), output: make(chan any, 1)}
	b.reply(jsontext.Value("1"), acp.LoadSessionResponse{}, nil)
	read, out := io.Pipe()
	go func() {
		_ = json.MarshalEncode(jsontext.NewEncoder(out), <-b.output)
		out.Close()
	}()
	line, err := bufio.NewReader(read).ReadString('\n')
	if err != nil || line != `{"jsonrpc":"2.0","id":1,"result":{}}`+"\n" {
		t.Fatalf("reply = %q, %v", line, err)
	}
}

func TestCancelledStart(t *testing.T) {
	for _, status := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			attempts := make(chan string, 3)
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				attempts <- r.Header.Get("Idempotency-Key") + ":" + string(body)
				if len(attempts) == 1 {
					cancel()
					w.WriteHeader(status)
				}
			}))
			defer s.Close()
			b := &bridge{server: s.URL, token: rand.Text(), life: t.Context()}
			err := b.call(ctx, acp.SessionId(rand.Text()), "start", agent.Command{ID: rand.Text()}, nil)
			if status == http.StatusTooManyRequests {
				if !errors.Is(err, context.Canceled) || len(attempts) != 1 {
					t.Fatalf("rejected start: %v, %d attempts", err, len(attempts))
				}
				return
			}
			if err != nil || len(attempts) != 2 {
				t.Fatalf("ambiguous start: %v, %d attempts", err, len(attempts))
			}
			first, retry := <-attempts, <-attempts
			if first != retry {
				t.Fatal("ambiguous start changed key or bytes on retry")
			}
		})
	}
}

func TestCancelAfterRefusedDial(t *testing.T) {
	// Refuse the first real TCP connection, then bring up the target before
	// the retry interval expires. A cancelled handoff must never reach it.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	dial := make(chan error, 1)
	trace := &httptrace.ClientTrace{ConnectDone: func(_, _ string, err error) {
		select {
		case dial <- err:
		default:
		}
	}}
	life, stop := context.WithTimeout(httptrace.WithClientTrace(t.Context(), trace), 5*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(life)
	defer cancel()
	b := &bridge{life: life, server: "http://" + addr, token: rand.Text()}
	result := make(chan error, 1)
	go func() {
		cmd := agent.Command{ID: rand.Text(), Prompt: []acp.ContentBlock{acp.TextBlock("/ask " + rand.Text() + " hello")}}
		result <- b.call(ctx, acp.SessionId(rand.Text()), "start", cmd, nil)
	}()
	select {
	case err := <-dial:
		if !errors.Is(err, syscall.ECONNREFUSED) {
			t.Fatalf("first dial: %v", err)
		}
	case <-life.Done():
		t.Fatal(life.Err())
	}
	cancel()
	listener, err = net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	var received atomic.Int32
	target := &http.Server{Handler: http.HandlerFunc(func(http.ResponseWriter, *http.Request) { received.Add(1) })}
	go target.Serve(listener)
	defer target.Close()
	if err := <-result; !errors.Is(err, context.Canceled) || received.Load() != 0 {
		t.Fatalf("cancel after refusal: %v, %d requests reached target", err, received.Load())
	}
}

func TestPrebufferedCancel(t *testing.T) {
	const line = `{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"early"}}`
	for range 30 {
		new(bridge).serve(t.Context(), strings.NewReader(line+"\n"), io.Discard)
	}
}

func TestExternalRunner(t *testing.T) {
	if url := os.Getenv("ACP_TEST_CHILD"); url != "" {
		b := &bridge{server: url, token: rand.Text()}
		b.serve(t.Context(), os.Stdin, os.Stdout)
		return
	}
	t.Setenv("ACP_TEST_CHILD", server(t))
	b := &bridge{agent: os.Args[0], args: []string{"-test.run=^TestExternalRunner$"}}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	text, err := b.run(ctx, "/", []acp.ContentBlock{acp.TextBlock("π")}, &servers{})
	if err != nil || text != "Working…\nEcho: π" {
		t.Fatal(text, err)
	}
}
