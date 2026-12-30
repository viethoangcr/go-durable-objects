package main

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/coder/acp-go-sdk"
	"github.com/viethoangcr/go-durable-objects/examples/internal/actors/agent"
)

type client struct {
	conn *acp.Connection
	cmd  *exec.Cmd
	stop context.CancelFunc
}

func (c *client) close() {
	c.stop()
	c.cmd.Wait()
}

// Only the trusted local CLI selects the executable. Do not copy child
// diagnostics or raw frames into logs: session setup may contain credentials.
func launch(parent context.Context, program string, args []string, update func(acp.SessionNotification)) (*client, error) {
	ctx, stop := context.WithCancel(parent)
	cmd := exec.CommandContext(ctx, program, args...)
	in, err := cmd.StdinPipe()
	if err != nil {
		stop()
		return nil, err
	}
	// Let a nested agent observe EOF and reap its own children. Bound the
	// grace period even if it ignores the disconnect.
	cmd.Cancel = in.Close
	cmd.WaitDelay = time.Second
	out, err := cmd.StdoutPipe()
	if err != nil {
		stop()
		in.Close()
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		stop()
		return nil, err
	}
	c := acp.NewConnection(func(_ context.Context, method string, params jsontext.Value) (any, *acp.RequestError) {
		if method != "session/update" {
			return nil, acp.NewMethodNotFound(method)
		}
		var n acp.SessionNotification
		if err := json.Unmarshal(params, &n); err != nil {
			return nil, acp.NewInvalidParams(nil)
		}
		update(n)
		return nil, nil
	}, in, out)
	c.SetLogger(slog.New(slog.DiscardHandler))
	return &client{conn: c, cmd: cmd, stop: stop}, nil
}

// This client advertises no file, terminal or other optional capabilities.
func (c *client) initialize(ctx context.Context) (acp.AgentCapabilities, error) {
	init, err := acp.SendRequest[acp.InitializeResponse](c.conn, ctx, "initialize", acp.InitializeRequest{ProtocolVersion: 1})
	if err == nil && init.ProtocolVersion != 1 {
		err = errors.New("agent does not support ACP v1")
	}
	return init.AgentCapabilities, err
}

type runner struct {
	*client
	mu       sync.Mutex
	id       acp.SessionId
	text     strings.Builder
	overflow bool
}

func (r *runner) update(n acp.SessionNotification) {
	r.mu.Lock()
	defer r.mu.Unlock()
	chunk := n.Update.AgentMessageChunk
	if r.id == "" || n.SessionId != r.id || chunk == nil || chunk.Content.Text == nil || r.overflow {
		return
	}
	part := chunk.Content.Text.Text
	if len(part) > agent.MaxText-r.text.Len() {
		r.overflow = true
		return
	}
	r.text.WriteString(part)
}

// A prepared child outlives setup but is consumed by exactly one prompt.
// Use separate contexts for its lifetime and the setup RPC deadline.
func (b *bridge) prepare(ctx, life context.Context, cwd string, configs []acp.McpServer) (*runner, error) {
	r := new(runner)
	child, err := launch(life, b.agent, b.args, r.update)
	if err != nil {
		return nil, err
	}
	r.client = child
	defer context.AfterFunc(ctx, child.stop)()
	if _, err := child.initialize(ctx); err != nil {
		child.close()
		return nil, err
	}
	s, err := acp.SendRequest[acp.NewSessionResponse](child.conn, ctx, "session/new", acp.NewSessionRequest{Cwd: cwd, McpServers: configs})
	if err != nil || s.SessionId == "" {
		child.close()
		return nil, errors.New("runner did not create a session")
	}
	r.mu.Lock()
	r.id = s.SessionId
	r.mu.Unlock()
	return r, nil
}

func (b *bridge) run(ctx context.Context, cwd string, prompt []acp.ContentBlock, local *servers) (string, error) {
	if b.agent == "" {
		if len(prompt) == 1 && prompt[0].Text != nil && prompt[0].Text.Text == "/wait" {
			<-ctx.Done()
			return "", ctx.Err()
		}
		var parts []string
		for _, block := range prompt {
			if block.Text != nil {
				parts = append(parts, block.Text.Text)
			} else {
				parts = append(parts, block.ResourceLink.Uri)
			}
		}
		return "Echo: " + strings.Join(parts, " "), nil
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	r := local.prepared
	local.prepared = nil
	if r == nil {
		var err error
		r, err = b.prepare(ctx, ctx, cwd, local.configs)
		if err != nil {
			return "", err
		}
	}
	defer r.close()
	defer context.AfterFunc(ctx, r.stop)()
	reply, err := acp.SendRequest[acp.PromptResponse](r.conn, ctx, "session/prompt", acp.PromptRequest{SessionId: r.id, Prompt: prompt})
	if err != nil {
		return "", err
	}
	if reply.StopReason != acp.StopReasonEndTurn {
		return "", fmt.Errorf("runner stopped: %s", reply.StopReason)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.text.Len() == 0 || r.overflow {
		return "", errors.New("expected 1–4096 bytes of agent text")
	}
	return r.text.String(), nil
}

func runDemo(ctx context.Context, server string) error {
	ctx, stop := context.WithTimeout(ctx, 4*time.Minute)
	defer stop()
	cwd, err := os.Getwd()
	if err != nil {
		return err
	}
	child, err := launch(ctx, os.Args[0], []string{"-server", server}, func(n acp.SessionNotification) {
		if user := n.Update.UserMessageChunk; user != nil {
			fmt.Printf("%s user: %s\n", n.SessionId, user.Content.Text.Text)
		} else if agent := n.Update.AgentMessageChunk; agent != nil {
			fmt.Printf("%s agent: %s\n", n.SessionId, strings.TrimSpace(agent.Content.Text.Text))
		}
	})
	if err != nil {
		return err
	}
	defer child.close()
	caps, err := child.initialize(ctx)
	if err != nil {
		return err
	}
	if !caps.LoadSession {
		return errors.New("the demo needs loadSession")
	}
	var pair [2]acp.SessionId
	for i := range pair {
		session, err := acp.SendRequest[acp.NewSessionResponse](child.conn, ctx, "session/new", acp.NewSessionRequest{Cwd: cwd})
		if err != nil {
			return err
		}
		pair[i] = session.SessionId
	}
	fmt.Printf("Sender %s → recipient %s\n", pair[0], pair[1])
	_, err = acp.SendRequest[acp.PromptResponse](child.conn, ctx, "session/prompt", acp.PromptRequest{
		SessionId: pair[0], Prompt: []acp.ContentBlock{acp.TextBlock("/ask " + string(pair[1]) + " Hello from the other session!")},
	})
	if err != nil {
		return err
	}
	fmt.Println("Recipient replay:")
	_, err = acp.SendRequest[acp.LoadSessionResponse](child.conn, ctx, "session/load", acp.LoadSessionRequest{Cwd: cwd, SessionId: pair[1]})
	return err
}
