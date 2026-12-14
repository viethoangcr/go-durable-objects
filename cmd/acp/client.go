package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/coder/acp-go-sdk"
	"github.com/viethoangcr/go-durable-objects/examples/agents"
)

// Run the optional child on the client machine, never on an actor owner.
// Each call has a fresh ACP connection; only the explicit prompt is sent.
func (b *bridge) run(ctx context.Context, cwd string, prompt []acp.ContentBlock, servers []acp.McpServer) (string, error) {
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
	var mu sync.Mutex
	var text strings.Builder
	var overflow bool
	var id acp.SessionId
	err := client(ctx, b.agent, b.args, func(n acp.SessionNotification) {
		mu.Lock()
		defer mu.Unlock()
		if chunk := n.Update.AgentMessageChunk; id != "" && n.SessionId == id && chunk != nil && chunk.Content.Text != nil && !overflow {
			part := chunk.Content.Text.Text
			if len(part) > agents.MaxText-text.Len() {
				overflow = true
				return
			}
			text.WriteString(part)
		}
	}, func(ctx context.Context, c *acp.Connection, _ acp.AgentCapabilities) error {
		s, err := acp.SendRequest[acp.NewSessionResponse](c, ctx, "session/new", acp.NewSessionRequest{Cwd: cwd, McpServers: servers})
		if err != nil {
			return err
		}
		mu.Lock()
		id = s.SessionId
		mu.Unlock()
		r, err := acp.SendRequest[acp.PromptResponse](c, ctx, "session/prompt", acp.PromptRequest{SessionId: s.SessionId, Prompt: prompt})
		if err != nil {
			return err
		}
		if r.StopReason != acp.StopReasonEndTurn {
			return fmt.Errorf("runner stopped: %s", r.StopReason)
		}
		return nil
	})
	mu.Lock()
	defer mu.Unlock()
	if err == nil && (text.Len() == 0 || overflow) {
		err = errors.New("expected 1–4096 bytes of agent text")
	}
	return text.String(), err
}

// This client advertises no file, terminal or other optional capabilities.
func client(parent context.Context, program string, args []string, update func(acp.SessionNotification), run func(context.Context, *acp.Connection, acp.AgentCapabilities) error) error {
	ctx, stop := context.WithTimeout(parent, 4*time.Minute)
	defer stop()
	cmd := exec.CommandContext(ctx, program, args...)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	defer in.Close()
	// Let a nested agent observe EOF and reap its own children. Bound the
	// grace period even if it ignores the disconnect.
	cmd.Cancel = in.Close
	cmd.WaitDelay = time.Second
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	defer out.Close()
	if err := cmd.Start(); err != nil {
		return err
	}
	defer func() { stop(); cmd.Wait() }()
	c := acp.NewConnection(func(_ context.Context, method string, params json.RawMessage) (any, *acp.RequestError) {
		if method != "session/update" {
			return nil, acp.NewMethodNotFound(method)
		}
		var n acp.SessionNotification
		if err := json.Unmarshal(params, &n); err != nil {
			return nil, acp.NewInvalidParams(err.Error())
		}
		update(n)
		return nil, nil
	}, in, out)
	init, err := acp.SendRequest[acp.InitializeResponse](c, ctx, "initialize", acp.InitializeRequest{ProtocolVersion: 1})
	if err != nil {
		return err
	}
	if init.ProtocolVersion != 1 {
		return errors.New("agent does not support ACP v1")
	}
	return run(ctx, c, init.AgentCapabilities)
}

func runDemo(ctx context.Context, server string) error {
	cwd, err := os.Getwd()
	if err != nil {
		return err
	}
	return client(ctx, os.Args[0], []string{"-server", server}, func(n acp.SessionNotification) {
		if user := n.Update.UserMessageChunk; user != nil {
			fmt.Printf("%s user: %s\n", n.SessionId, user.Content.Text.Text)
		} else if agent := n.Update.AgentMessageChunk; agent != nil {
			fmt.Printf("%s agent: %s\n", n.SessionId, strings.TrimSpace(agent.Content.Text.Text))
		}
	}, func(ctx context.Context, c *acp.Connection, caps acp.AgentCapabilities) error {
		if !caps.LoadSession {
			return errors.New("the demo needs loadSession")
		}
		var pair [2]acp.SessionId
		for i := range pair {
			session, err := acp.SendRequest[acp.NewSessionResponse](c, ctx, "session/new", acp.NewSessionRequest{Cwd: cwd})
			if err != nil {
				return err
			}
			pair[i] = session.SessionId
		}
		fmt.Printf("Sender %s → recipient %s\n", pair[0], pair[1])
		_, err := acp.SendRequest[acp.PromptResponse](c, ctx, "session/prompt", acp.PromptRequest{
			SessionId: pair[0], Prompt: []acp.ContentBlock{acp.TextBlock("/ask " + string(pair[1]) + " Hello from the other session!")},
		})
		if err != nil {
			return err
		}
		fmt.Println("Recipient replay:")
		_, err = acp.SendRequest[acp.LoadSessionResponse](c, ctx, "session/load", acp.LoadSessionRequest{Cwd: cwd, SessionId: pair[1]})
		return err
	})
}
