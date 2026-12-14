package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http/httptest"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/coder/acp-go-sdk"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/examples/agents"
)

func server(t *testing.T) string {
	var m *actor.Manager
	d := agents.Definition(func(ctx context.Context, req *actor.Request) (*actor.Response, error) {
		return m.Invoke(ctx, req)
	}, false)
	m, err := actor.NewManager(actor.Registry{agents.Namespace: d}, actor.NewVolatile(32<<20), actor.Options{Dir: t.TempDir()})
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
	b.serve(in, out)
	updates := make(chan acp.SessionNotification, 16)
	c := acp.NewConnection(func(_ context.Context, method string, raw json.RawMessage) (any, *acp.RequestError) {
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
	stopped := make(chan error, 1)
	go func() {
		result, err := prompt(a, "/wait")
		if err == nil && result.StopReason != acp.StopReasonCancelled {
			err = acp.NewInternalError(result)
		}
		stopped <- err
	}()
	progress := next(a)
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

func TestExternalRunner(t *testing.T) {
	if url := os.Getenv("ACP_TEST_CHILD"); url != "" {
		b := &bridge{server: url, token: rand.Text()}
		<-b.serve(os.Stdin, os.Stdout)
		return
	}
	t.Setenv("ACP_TEST_CHILD", server(t))
	b := &bridge{agent: os.Args[0], args: []string{"-test.run=^TestExternalRunner$"}}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	text, err := b.run(ctx, "/", []acp.ContentBlock{acp.TextBlock("π")})
	if err != nil || text != "Working…\nEcho: π" {
		t.Fatal(text, err)
	}
}
