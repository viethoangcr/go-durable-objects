package main

import (
	"context"
	"errors"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/coder/acp-go-sdk"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/viethoangcr/go-durable-objects/examples/internal/actors/agent"
)

// MCP credentials belong to this local stdio connection, never the actor.
// The echo agent connects but uses no tools. External agents receive the
// client's stdio configurations when their own session starts instead.
type servers struct {
	configs   []acp.McpServer
	connected []*mcp.ClientSession
	prepared  *runner
}

func (s *servers) close() {
	if s.prepared != nil {
		s.prepared.close()
	}
	for _, cs := range s.connected {
		cs.Close()
	}
}

func (b *bridge) closeServers() {
	b.servers.Range(func(_, v any) bool {
		v.(*servers).close()
		return true
	})
}

func (b *bridge) attach(ctx context.Context, id acp.SessionId, method, cwd string, configs []acp.McpServer) error {
	if !agent.ValidID(string(id)) {
		return unknownSession(id)
	}
	for _, config := range configs {
		s := config.Stdio
		if s == nil || !filepath.IsAbs(s.Command) || s.Name == "" {
			return acp.NewInvalidParams("expected an absolute stdio MCP command and server name")
		}
		for _, v := range s.Env {
			if v.Name == "" || strings.ContainsAny(v.Name, "=\x00") || strings.ContainsRune(v.Value, 0) {
				return acp.NewInvalidParams("invalid MCP environment")
			}
		}
	}
	local := &servers{configs: configs}
	if len(configs) > 0 && method == "load" {
		// Never start a local process for an unknown or mismatched session.
		var current agent.Session
		if err := b.call(ctx, id, "read", agent.Command{}, &current); err != nil {
			return err
		}
		if current.Cwd != cwd {
			return acp.NewInvalidParams("expected the original cwd")
		}
	}
	if b.agent != "" && len(configs) > 0 {
		connect, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		r, err := b.prepare(connect, b.life, cwd, configs)
		if err != nil {
			return errors.New("runner MCP setup failed")
		}
		local.prepared = r
	} else if len(configs) > 0 {
		connect, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		for _, config := range configs {
			s := config.Stdio
			cmd := exec.CommandContext(b.life, s.Command, s.Args...)
			cmd.Dir = cwd
			cmd.Env = []string{}
			for _, v := range s.Env {
				cmd.Env = append(cmd.Env, v.Name+"="+v.Value)
			}
			client := mcp.NewClient(&mcp.Implementation{Name: "godo", Version: "1"}, nil)
			cs, err := client.Connect(connect, &mcp.CommandTransport{Command: cmd, TerminateDuration: time.Second}, &mcp.ClientSessionOptions{ProtocolVersion: "2025-11-25"})
			if err != nil {
				local.close()
				return errors.New("stdio MCP connection failed")
			}
			local.connected = append(local.connected, cs)
		}
	}
	if err := b.call(ctx, id, method, agent.Command{Cwd: cwd}, nil); err != nil {
		local.close()
		return err
	}
	if prev, ok := b.servers.Swap(id, local); ok {
		prev.(*servers).close()
	}
	return nil
}
