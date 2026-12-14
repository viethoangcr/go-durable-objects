// Command acp exposes godo session actors to an ACP client over stdio.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/acp-go-sdk"
	"github.com/viethoangcr/go-durable-objects/examples/agents"
)

func main() {
	server := flag.String("server", "http://127.0.0.1:8080", "godo HTTP origin")
	demo := flag.Bool("demo", false, "run a two-session ACP client")
	agent := flag.String("agent", "", "optional stdio ACP executable for ordinary prompts; remaining arguments go to it")
	flag.Parse()
	if *demo {
		if err := runDemo(*server); err != nil {
			log.Fatal(err)
		}
		return
	}
	b := &bridge{server: strings.TrimRight(*server, "/"), token: rand.Text(), agent: *agent, args: flag.Args()}
	<-b.serve(os.Stdin, os.Stdout)
}

type bridge struct {
	unsupported
	server, token, agent string
	args                 []string
	initialized          atomic.Bool
	busy                 sync.Map
	conn                 *acp.AgentSideConnection
	ready                chan struct{}
}

var _ acp.AgentLoader = (*bridge)(nil)

func (b *bridge) serve(in io.Reader, out io.Writer) <-chan struct{} {
	b.ready = make(chan struct{})
	b.conn = acp.NewAgentSideConnection(b, out, in)
	close(b.ready)
	return b.conn.Done()
}

func (b *bridge) Initialize(context.Context, acp.InitializeRequest) (acp.InitializeResponse, error) {
	<-b.ready
	// Return our highest supported version; the client decides whether
	// to continue when it requested another version.
	b.initialized.Store(true)
	return acp.InitializeResponse{
		ProtocolVersion:   acp.ProtocolVersionNumber,
		AgentInfo:         &acp.Implementation{Name: "godo", Version: "1"},
		AgentCapabilities: acp.AgentCapabilities{LoadSession: true},
	}, nil
}

func (b *bridge) NewSession(ctx context.Context, p acp.NewSessionRequest) (acp.NewSessionResponse, error) {
	if !filepath.IsAbs(p.Cwd) || len(p.McpServers)+len(p.AdditionalDirectories)+len(p.ConfigOptions) != 0 || p.SystemPrompt != nil {
		return acp.NewSessionResponse{}, acp.NewInvalidParams("expected an absolute cwd and no extra capabilities")
	}
	id := acp.SessionId(rand.Text())
	err := b.call(ctx, id, "new", agents.Command{Cwd: p.Cwd}, nil)
	return acp.NewSessionResponse{SessionId: id}, err
}

func (b *bridge) LoadSession(ctx context.Context, p acp.LoadSessionRequest) (acp.LoadSessionResponse, error) {
	var result acp.LoadSessionResponse
	if !filepath.IsAbs(p.Cwd) || len(p.McpServers)+len(p.AdditionalDirectories)+len(p.ConfigOptions) != 0 || p.SystemPrompt != nil {
		return result, acp.NewInvalidParams("expected the original cwd and no extra capabilities")
	}
	if _, busy := b.busy.LoadOrStore(p.SessionId, true); busy {
		return result, acp.NewInvalidRequest("session busy")
	}
	defer b.busy.Delete(p.SessionId)
	if err := b.call(ctx, p.SessionId, "load", agents.Command{Cwd: p.Cwd}, nil); err != nil {
		return result, err
	}
	s, err := b.read(ctx, p.SessionId, true)
	if err != nil {
		return result, err
	}
	return result, b.updates(ctx, s, "", 0)
}

// The SDK cancels the matching prompt context even when session/cancel
// arrives before its prompt goroutine starts. The prompt commits the stop.
func (*bridge) Cancel(context.Context, acp.CancelNotification) error { return nil }

func (b *bridge) Prompt(ctx context.Context, p acp.PromptRequest) (acp.PromptResponse, error) {
	var result acp.PromptResponse
	if ctx.Err() != nil {
		return acp.PromptResponse{StopReason: acp.StopReasonCancelled}, nil
	}
	if _, busy := b.busy.LoadOrStore(p.SessionId, true); busy {
		return result, acp.NewInvalidRequest("session busy")
	}
	defer b.busy.Delete(p.SessionId)
	id := rand.Text()
	// Resolve ambiguous starts with the same key, even on cancellation. A
	// runner is invoked only here, never on load or by a retrying alarm.
	commit := context.WithoutCancel(ctx)
	if err := b.call(commit, p.SessionId, "start", agents.Command{ID: id, Prompt: p.Prompt}, nil); err != nil {
		return result, err
	}
	s, err := b.read(commit, p.SessionId, false)
	if err != nil {
		return result, err
	}
	if err := b.updates(commit, s, id, 0); err != nil {
		return result, err
	}
	sent := len(s.History)
	if s.Status == agents.Waiting {
		s, err = b.read(ctx, p.SessionId, true)
		if err != nil && ctx.Err() == nil {
			return result, err
		}
	}
	if s.Status == agents.Running || ctx.Err() != nil {
		finish := agents.Command{ID: id, Status: agents.Done}
		if ctx.Err() == nil {
			finish.Text, err = b.run(ctx, s.Cwd, p.Prompt)
			if err != nil {
				finish.Status, finish.Text = agents.Interrupted, "[Runner interrupted. Submit a new prompt to continue.]"
			}
		}
		if ctx.Err() != nil {
			finish.Status, finish.Text = agents.Cancelled, "[Cancelled.]"
		}
		if err := b.call(commit, p.SessionId, "finish", finish, nil); err != nil && !errors.Is(err, errConflict) {
			return result, err
		}
		s, err = b.read(commit, p.SessionId, false)
		if err != nil {
			return result, err
		}
	}
	if s.PromptID != id {
		return result, errConflict
	}
	if err := b.updates(commit, s, id, sent); err != nil {
		return result, err
	}
	switch s.Status {
	case agents.Done:
		result.StopReason = acp.StopReasonEndTurn
	case agents.Cancelled:
		result.StopReason = acp.StopReasonCancelled
	default:
		return result, errors.New("prompt interrupted; load the session before continuing")
	}
	return result, nil
}

func (b *bridge) updates(ctx context.Context, s agents.Session, prompt string, after int) error {
	for i, entry := range s.History {
		if i < after || prompt != "" && (entry.ID != prompt || entry.Update.UserMessageChunk != nil) {
			continue
		}
		meta, err := acp.NewMeta(map[string]any{"godo.dev/seq": i + 1, "godo.dev/messageId": entry.ID})
		if err != nil {
			return err
		}
		if err := b.conn.SessionUpdate(ctx, acp.SessionNotification{
			SessionId: acp.SessionId(s.ID), Update: entry.Update, Meta: meta,
		}); err != nil {
			return err
		}
	}
	return nil
}

var errConflict = errors.New("session changed; load it again")

func (b *bridge) read(ctx context.Context, id acp.SessionId, wait bool) (agents.Session, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	for {
		var s agents.Session
		if err := b.call(ctx, id, "read", agents.Command{}, &s); err != nil {
			return s, err
		}
		if s.Token != b.token {
			return s, errConflict
		}
		if !wait || s.Status != agents.Waiting {
			return s, nil
		}
		select {
		case <-ctx.Done():
			return s, ctx.Err()
		case <-time.After(350 * time.Millisecond):
		}
	}
}

// Freeze the HTTP key and bytes across ambiguous responses and owner changes.
func (b *bridge) call(parent context.Context, id acp.SessionId, method string, cmd agents.Command, out *agents.Session) error {
	if !b.initialized.Load() {
		return acp.NewInvalidRequest("initialize with ACP v1 first")
	}
	if !agents.ValidID(string(id)) {
		return acp.NewInvalidParams("invalid session ID")
	}
	cmd.Token = b.token
	payload, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, 80*time.Second)
	defer cancel()
	url := b.server + "/v1/actors/" + agents.Namespace + "/" + string(id) + "/" + method
	key := method + ":" + rand.Text()
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		if out == nil {
			req.Header.Set("Idempotency-Key", key)
		}
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			body, e := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
			resp.Body.Close()
			switch {
			case resp.StatusCode == http.StatusOK && e == nil:
				if out == nil {
					return nil
				}
				return json.Unmarshal(body, out)
			case resp.StatusCode == http.StatusConflict:
				return errConflict
			case resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusNotFound:
				return acp.NewInvalidParams(fmt.Sprintf("%s: %s", method, strings.TrimSpace(string(body))))
			case resp.StatusCode < 500 && resp.StatusCode != 429 && resp.StatusCode != 408 && e == nil:
				return errors.New(resp.Status)
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s: %w", method, ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}
