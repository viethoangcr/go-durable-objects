package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"sync"

	"github.com/coder/acp-go-sdk"
)

type request struct {
	JSONRPC string         `json:"jsonrpc"`
	ID      jsontext.Value `json:"id"`
	Method  string         `json:"method"`
	Params  jsontext.Value `json:"params"`
}

type response struct {
	JSONRPC string            `json:"jsonrpc"`
	ID      jsontext.Value    `json:"id"`
	Result  any               `json:"result,omitzero"`
	Error   *acp.RequestError `json:"error,omitzero"`
}

// Register requests in wire order. The SDK's agent dispatcher cancels an
// earlier prompt on arrival of a second one, before we can reject it as busy.
// Keep the SDK's typed ACP parameters, validation and outbound client.
func (b *bridge) serve(parent context.Context, in io.Reader, out io.Writer) {
	ctx, stop := context.WithCancel(parent)
	b.life = ctx
	b.output = make(chan any)
	go func() {
		enc := jsontext.NewEncoder(out)
		for {
			select {
			case <-ctx.Done():
				return
			case msg := <-b.output:
				if json.MarshalEncode(enc, msg) != nil {
					stop()
					return
				}
			}
		}
	}()
	lines := make(chan []byte)
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(in)
		scanner.Buffer(nil, 1<<20)
		for scanner.Scan() {
			select {
			case lines <- bytes.Clone(scanner.Bytes()):
			case <-ctx.Done():
				return
			}
		}
	}()
	var workers sync.WaitGroup
	defer func() {
		stop()
		workers.Wait() // includes cmd.Wait for every running agent
		b.closeServers()
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case line, ok := <-lines:
			if !ok {
				return
			}
			var r request
			switch {
			case json.Unmarshal(line, &r) != nil:
				b.reply(nil, nil, acp.NewParseError(nil))
			case r.JSONRPC != "2.0" || r.Method == "":
				b.reply(r.ID, nil, acp.NewInvalidRequest(nil))
			case r.ID == nil:
				var p acp.CancelNotification
				if r.Method == "session/cancel" && json.Unmarshal(r.Params, &p) == nil {
					if cancel, _ := b.busy.Load(p.SessionId); cancel != nil {
						cancel.(context.CancelFunc)()
					}
				}
			default:
				b.dispatch(ctx, &workers, r)
			}
		}
	}
}

func (b *bridge) send(v any) error {
	select {
	case <-b.life.Done():
		return b.life.Err()
	case b.output <- v:
		return nil
	}
}

func (b *bridge) reply(id jsontext.Value, result any, err error) {
	r := response{JSONRPC: "2.0", ID: id, Result: result}
	if err != nil {
		r.Result = nil
		if !errors.As(err, &r.Error) {
			r.Error = acp.NewInternalError(err.Error())
		}
	}
	b.send(r)
}

func (b *bridge) dispatch(ctx context.Context, workers *sync.WaitGroup, r request) {
	if r.Method != "initialize" && !b.initialized {
		b.reply(r.ID, nil, acp.NewInvalidRequest("initialize with ACP v1 first"))
		return
	}
	var id acp.SessionId
	var params interface{ Validate() error }
	var run func(context.Context) (any, error)
	switch r.Method {
	case "initialize":
		var p acp.InitializeRequest
		if json.Unmarshal(r.Params, &p) != nil || p.ProtocolVersion < 1 || b.initialized {
			b.reply(r.ID, nil, acp.NewInvalidParams(nil))
			return
		}
		b.initialized = true
		b.reply(r.ID, acp.InitializeResponse{
			ProtocolVersion:   acp.ProtocolVersionNumber,
			AgentInfo:         &acp.Implementation{Name: "godo", Version: "1"},
			AgentCapabilities: acp.AgentCapabilities{LoadSession: true},
		}, nil)
		return
	case "session/new":
		var p acp.NewSessionRequest
		params = &p
		run = func(ctx context.Context) (any, error) { return b.NewSession(ctx, p) }
	case "session/load":
		var p acp.LoadSessionRequest
		params = &p
		run = func(ctx context.Context) (any, error) { return b.LoadSession(ctx, p) }
	case "session/prompt":
		var p acp.PromptRequest
		params = &p
		run = func(ctx context.Context) (any, error) { return b.Prompt(ctx, p) }
	default:
		b.reply(r.ID, nil, acp.NewMethodNotFound(r.Method))
		return
	}
	if json.Unmarshal(r.Params, params) != nil || params.Validate() != nil {
		b.reply(r.ID, nil, acp.NewInvalidParams(nil))
		return
	}
	req, cancel := context.WithCancel(ctx)
	var interrupt any
	switch p := params.(type) {
	case *acp.LoadSessionRequest:
		id = p.SessionId
	case *acp.PromptRequest:
		id, interrupt = p.SessionId, cancel
	}
	if id != "" {
		if _, busy := b.busy.LoadOrStore(id, interrupt); busy {
			cancel()
			b.reply(r.ID, nil, acp.NewInvalidRequest("session busy"))
			return
		}
	}
	workers.Go(func() {
		defer cancel()
		result, err := run(req)
		if id != "" {
			b.busy.Delete(id)
		}
		b.reply(r.ID, result, err)
	})
}
