// Command acp exposes godo session actors to an ACP client over stdio.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/coder/acp-go-sdk"
	"github.com/viethoangcr/go-durable-objects/examples/agents"
)

func main() {
	server := flag.String("server", "http://127.0.0.1:8080", "godo HTTP origin")
	demo := flag.Bool("demo", false, "run a two-session ACP client")
	agent := flag.String("agent", "", "optional stdio ACP executable for ordinary prompts; remaining arguments go to it")
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()
	if *showVersion {
		if info, ok := debug.ReadBuildInfo(); ok {
			fmt.Println(info.Main.Version)
		}
		return
	}
	signal.Ignore(syscall.SIGPIPE)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *demo {
		if err := runDemo(ctx, *server); err != nil {
			log.Fatal(err)
		}
		return
	}
	b := &bridge{server: strings.TrimRight(*server, "/"), token: rand.Text(), agent: *agent, args: flag.Args()}
	b.serve(ctx, os.Stdin, os.Stdout)
}

type bridge struct {
	server, token, agent string
	args                 []string
	initialized          bool
	busy                 sync.Map
	servers              sync.Map
	life                 context.Context
	output               chan any
}

func (b *bridge) NewSession(ctx context.Context, p acp.NewSessionRequest) (acp.NewSessionResponse, error) {
	if !filepath.IsAbs(p.Cwd) || len(p.AdditionalDirectories)+len(p.ConfigOptions) != 0 || p.SystemPrompt != nil {
		return acp.NewSessionResponse{}, acp.NewInvalidParams("expected an absolute cwd and no extra capabilities")
	}
	id := acp.SessionId(rand.Text())
	err := b.attach(ctx, id, "new", p.Cwd, p.McpServers)
	return acp.NewSessionResponse{SessionId: id}, err
}

func (b *bridge) LoadSession(ctx context.Context, p acp.LoadSessionRequest) (acp.LoadSessionResponse, error) {
	var result acp.LoadSessionResponse
	if !filepath.IsAbs(p.Cwd) || len(p.AdditionalDirectories)+len(p.ConfigOptions) != 0 || p.SystemPrompt != nil {
		return result, acp.NewInvalidParams("expected the original cwd and no extra capabilities")
	}
	if err := b.attach(ctx, p.SessionId, "load", p.Cwd, p.McpServers); err != nil {
		return result, err
	}
	s, err := b.read(ctx, p.SessionId, true)
	if err != nil {
		return result, err
	}
	return result, b.updates(ctx, s, "", 0)
}

func (b *bridge) Prompt(ctx context.Context, p acp.PromptRequest) (acp.PromptResponse, error) {
	var result acp.PromptResponse
	if ctx.Err() != nil {
		return acp.PromptResponse{StopReason: acp.StopReasonCancelled}, nil
	}
	session, ok := b.servers.Load(p.SessionId)
	if !ok {
		return result, unknownSession(p.SessionId)
	}
	id := rand.Text()
	// Resolve ambiguous starts with the same key, even on cancellation. A
	// runner is invoked only here, never on load or by a retrying alarm.
	commit := b.life
	if err := b.call(ctx, p.SessionId, "start", agents.Command{ID: id, Prompt: p.Prompt}, nil); err != nil {
		if errors.Is(err, context.Canceled) {
			return acp.PromptResponse{StopReason: acp.StopReasonCancelled}, nil
		}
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
			finish.Text, err = b.run(ctx, s.Cwd, p.Prompt, session.(*servers))
			if err != nil {
				finish.Status, finish.Text = agents.Interrupted, "[Runner interrupted. Submit a new prompt to continue.]"
			}
		}
		if ctx.Err() != nil {
			if b.life.Err() != nil {
				return result, b.life.Err()
			}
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
		if err := ctx.Err(); err != nil {
			return err
		}
		n := acp.SessionNotification{
			SessionId: acp.SessionId(s.ID), Update: entry.Update, Meta: meta,
		}
		if err := b.send(map[string]any{"jsonrpc": "2.0", "method": "session/update", "params": n}); err != nil {
			return err
		}
	}
	return nil
}

var errConflict = errors.New("session changed; load it again")

func unknownSession(id acp.SessionId) error {
	return acp.NewRequestError(-32002, "Resource not found", map[string]any{"sessionId": id})
}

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

// A start cannot commit without its body. Cancellation and the transport's
// first read compete for the same gate. Once bytes can escape, wait for the
// HTTP outcome (including a definite 429) under the original bounded deadline.
type startBody struct {
	io.ReadCloser
	prompt context.Context
	once   sync.Once
	sent   bool
}

func (s *startBody) Read(p []byte) (int, error) {
	s.once.Do(func() { s.sent = s.prompt.Err() == nil })
	if !s.sent {
		return 0, context.Canceled
	}
	return s.ReadCloser.Read(p)
}

// post returns status zero for transport failures. The last result says
// whether this attempt could have reached the actor despite that failure.
func post(req *http.Request, prompt context.Context) (int, []byte, bool) {
	var gate *startBody
	if prompt != nil {
		ctx, cancel := context.WithCancel(req.Context())
		defer cancel()
		gate = &startBody{ReadCloser: req.Body, prompt: prompt}
		req = req.WithContext(ctx)
		req.Body = gate
		defer context.AfterFunc(prompt, func() { gate.once.Do(cancel) })()
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		if gate == nil {
			return 0, nil, true
		}
		// RoundTrip may return while a transport goroutine still owns Body.
		// Bar any late first read before classifying the attempt.
		gate.once.Do(func() {})
		return 0, nil, gate.sent
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if resp.StatusCode == http.StatusTooManyRequests {
		return resp.StatusCode, nil, false
	}
	if err != nil {
		return 0, nil, true
	}
	return resp.StatusCode, body, true
}

// Freeze the HTTP key and bytes across ambiguous responses and owner changes.
func (b *bridge) call(parent context.Context, id acp.SessionId, method string, cmd agents.Command, out *agents.Session) error {
	if !agents.ValidID(string(id)) {
		return unknownSession(id)
	}
	cmd.Token = b.token
	payload, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	// Link each fresh start to prompt cancellation until dispatch. After
	// possible delivery, only the bridge lifetime and this deadline apply.
	lifetime := parent
	if method == "start" {
		lifetime = b.life
	}
	ctx, cancel := context.WithTimeout(lifetime, 80*time.Second)
	defer cancel()
	url := b.server + "/v1/actors/" + agents.Namespace + "/" + string(id) + "/" + method
	key := method + ":" + rand.Text()
	ambiguous := false
	for {
		if !ambiguous && parent.Err() != nil {
			return parent.Err()
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		if out == nil {
			req.Header.Set("Idempotency-Key", key)
		}
		var prompt context.Context
		if method == "start" {
			// Disable net/http's invisible replay of keyed POSTs on reused
			// connections. Only this loop may retry a lost start response.
			req.GetBody = nil
			if !ambiguous {
				prompt = parent
			}
		}
		code, body, possible := post(req, prompt)
		switch {
		case code == http.StatusOK:
			if out == nil {
				return nil
			}
			return json.Unmarshal(body, out)
		case code == http.StatusConflict:
			return errConflict
		case code == http.StatusNotFound:
			return unknownSession(id)
		case code == http.StatusBadRequest:
			return acp.NewInvalidParams(fmt.Sprintf("%s: %s", method, strings.TrimSpace(string(body))))
		case code != 0 && code < 500 && code != http.StatusTooManyRequests && code != http.StatusRequestTimeout:
			return fmt.Errorf("actor %s: HTTP %d", method, code)
		}
		ambiguous = ambiguous || possible
		var rejected <-chan struct{}
		if !ambiguous {
			rejected = parent.Done()
		}
		select {
		case <-rejected:
			return parent.Err()
		case <-ctx.Done():
			return fmt.Errorf("%s: %w", method, ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}
