// Package typed provides compile-time typed actor method contracts and a
// minimal HTTP client over the core actor runtime.
//
// Declare each actor type's methods once using Query and Mutation specs, bind
// them into an actor.Definition on the server, and invoke them through any
// Invoker (*godo.App, *actor.Manager, or *HTTPClient) with full language-server
// autocomplete and type safety.
package typed

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/viethoangcr/go-durable-objects/actor"
)

// Invoker executes one actor request. *godo.App, *actor.Manager, and
// *HTTPClient all satisfy Invoker.
type Invoker interface {
	Invoke(context.Context, *actor.Request) (*actor.Response, error)
}

// InvokerFunc adapts a function to the Invoker interface.
type InvokerFunc func(context.Context, *actor.Request) (*actor.Response, error)

// Invoke calls f(ctx, req).
func (f InvokerFunc) Invoke(ctx context.Context, req *actor.Request) (*actor.Response, error) {
	return f(ctx, req)
}

// MethodOption configures optional actor.Method flags and input validation on
// a QuerySpec or MutationSpec.
type MethodOption func(*methodConfig)

type methodConfig struct {
	method        actor.Method
	maxInputBytes int
}

// WithRetryable sets actor.Method.Retryable, which lets the cluster router retry
// the method after an ambiguous failure. It does not affect HTTPClient retries.
func WithRetryable() MethodOption {
	return func(c *methodConfig) { c.method.Retryable = true }
}

// WithLeaseBoundedRead permits clean read-only groups to skip Validate GETs
// while the local lease holds.
func WithLeaseBoundedRead() MethodOption {
	return func(c *methodConfig) { c.method.LeaseBoundedRead = true }
}

// WithRequireDurable forces the durable CAS gate even in write-behind
// namespaces.
func WithRequireDurable() MethodOption {
	return func(c *methodConfig) { c.method.RequireDurable = true }
}

// WithMaxInputBytes rejects requests whose payload exceeds n bytes with
// actor.ErrInvalid before JSON decoding.
func WithMaxInputBytes(n int) MethodOption {
	return func(c *methodConfig) { c.maxInputBytes = n }
}

// Binding pairs a method name with its runtime actor.Method handler.
type Binding struct {
	Name   string
	Method actor.Method
}

// Methods assembles bindings into the method map expected by actor.Definition.
// It panics if any binding has an empty name, nil handler, or duplicate name.
func Methods(bindings ...Binding) map[string]actor.Method {
	out := make(map[string]actor.Method, len(bindings))
	for _, b := range bindings {
		if b.Name == "" || b.Method.Handle == nil {
			panic(fmt.Sprintf("typed.Methods: invalid binding %q", b.Name))
		}
		if _, dup := out[b.Name]; dup {
			panic(fmt.Sprintf("typed.Methods: duplicate method %q", b.Name))
		}
		out[b.Name] = b.Method
	}
	return out
}

// QuerySpec describes a read-only actor method with JSON request type In and
// JSON response type Out. Use struct{} for In when the method takes no payload.
type QuerySpec[In, Out any] struct {
	namespace     string
	name          string
	template      actor.Method
	maxInputBytes int
}

// Query declares a typed read-only method contract for namespace and name.
func Query[In, Out any](namespace, name string, opts ...MethodOption) QuerySpec[In, Out] {
	cfg := methodConfig{method: actor.Method{ReadOnly: true}}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	cfg.method.ReadOnly = true
	return QuerySpec[In, Out]{
		namespace:     namespace,
		name:          name,
		template:      cfg.method,
		maxInputBytes: cfg.maxInputBytes,
	}
}

// Namespace returns the actor namespace declared on s.
func (s QuerySpec[In, Out]) Namespace() string { return s.namespace }

// Name returns the method name declared on s.
func (s QuerySpec[In, Out]) Name() string { return s.name }

// Bind attaches a SQL-only handler to s.
func (s QuerySpec[In, Out]) Bind(fn func(context.Context, actor.SQL, In) (Out, error)) Binding {
	if fn == nil {
		return s.BindTurn(nil)
	}
	return s.BindTurn(func(ctx context.Context, turn *actor.Turn, in In) (Out, error) {
		return fn(ctx, turn.SQL, in)
	})
}

// BindTurn attaches a handler that also needs *actor.Turn (for example,
// Turn.GetAlarm or Turn.Abort).
func (s QuerySpec[In, Out]) BindTurn(fn func(context.Context, *actor.Turn, In) (Out, error)) Binding {
	m := s.template
	m.Handle = wrapHandler(fn, s.maxInputBytes)
	return Binding{Name: s.name, Method: m}
}

// Call invokes s on actorID via inv and decodes the typed response.
// It discards Response.Metadata, including the "provisional" marker; use
// WithRequireDurable or Invoker.Invoke when that matters.
func (s QuerySpec[In, Out]) Call(ctx context.Context, inv Invoker, actorID string, in In) (Out, error) {
	return callSpec[In, Out](ctx, inv, s.namespace, actorID, s.name, "", in)
}

// MutationSpec describes a state-changing actor method with JSON request type
// In and JSON response type Out. Callers must provide a non-empty idempotency
// key on every invocation. Use struct{} for In when the method takes no payload.
type MutationSpec[In, Out any] struct {
	namespace     string
	name          string
	template      actor.Method
	maxInputBytes int
}

// Mutation declares a typed mutating method contract for namespace and name.
func Mutation[In, Out any](namespace, name string, opts ...MethodOption) MutationSpec[In, Out] {
	var cfg methodConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	cfg.method.ReadOnly = false
	return MutationSpec[In, Out]{
		namespace:     namespace,
		name:          name,
		template:      cfg.method,
		maxInputBytes: cfg.maxInputBytes,
	}
}

// Namespace returns the actor namespace declared on s.
func (s MutationSpec[In, Out]) Namespace() string { return s.namespace }

// Name returns the method name declared on s.
func (s MutationSpec[In, Out]) Name() string { return s.name }

// Bind attaches a SQL-only handler to s.
func (s MutationSpec[In, Out]) Bind(fn func(context.Context, actor.SQL, In) (Out, error)) Binding {
	if fn == nil {
		return s.BindTurn(nil)
	}
	return s.BindTurn(func(ctx context.Context, turn *actor.Turn, in In) (Out, error) {
		return fn(ctx, turn.SQL, in)
	})
}

// BindTurn attaches a handler that also needs *actor.Turn (for example,
// Turn.EmitBroadcast, Turn.SetAlarm, or Turn.AfterCommit).
func (s MutationSpec[In, Out]) BindTurn(fn func(context.Context, *actor.Turn, In) (Out, error)) Binding {
	m := s.template
	m.Handle = wrapHandler(fn, s.maxInputBytes)
	return Binding{Name: s.name, Method: m}
}

// Call invokes s on actorID via inv with idempotencyKey and decodes the typed
// response. An empty idempotencyKey returns actor.ErrInvalid before sending.
// It discards Response.Metadata, including the "provisional" marker; use
// WithRequireDurable or Invoker.Invoke when that matters.
func (s MutationSpec[In, Out]) Call(ctx context.Context, inv Invoker, actorID, idempotencyKey string, in In) (Out, error) {
	var zero Out
	if idempotencyKey == "" {
		return zero, actor.ErrInvalid
	}
	return callSpec[In, Out](ctx, inv, s.namespace, actorID, s.name, idempotencyKey, in)
}

func wrapHandler[In, Out any](fn func(context.Context, *actor.Turn, In) (Out, error), maxInputBytes int) func(context.Context, *actor.Turn, *actor.Request) (*actor.Response, error) {
	if fn == nil {
		return nil
	}
	return func(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
		var in In
		payload := req.GetPayload()
		if _, emptyInput := any(in).(struct{}); emptyInput {
			if len(payload) > 0 {
				return nil, fmt.Errorf("unexpected payload: %w", actor.ErrInvalid)
			}
		} else {
			if maxInputBytes > 0 && len(payload) > maxInputBytes {
				return nil, fmt.Errorf("payload exceeds %d bytes: %w", maxInputBytes, actor.ErrInvalid)
			}
			if err := json.Unmarshal(payload, &in); err != nil {
				return nil, fmt.Errorf("decode request: %w: %w", actor.ErrInvalid, err)
			}
		}
		out, err := fn(ctx, turn, in)
		if err != nil {
			return nil, err
		}
		data, err := json.Marshal(out)
		if err != nil {
			return nil, fmt.Errorf("encode response: %w", err)
		}
		return &actor.Response{Payload: data}, nil
	}
}

func callSpec[In, Out any](ctx context.Context, inv Invoker, namespace, actorID, method, idempotencyKey string, in In) (Out, error) {
	var zero Out
	if inv == nil || namespace == "" || actorID == "" || method == "" {
		return zero, actor.ErrInvalid
	}
	var payload []byte
	if _, emptyInput := any(in).(struct{}); !emptyInput {
		var err error
		payload, err = json.Marshal(in)
		if err != nil {
			return zero, fmt.Errorf("encode request: %w", err)
		}
	}
	res, err := inv.Invoke(ctx, &actor.Request{
		Namespace:      namespace,
		ActorId:        actorID,
		Method:         method,
		Payload:        payload,
		IdempotencyKey: idempotencyKey,
	})
	if err != nil {
		return zero, err
	}
	var out Out
	if data := res.GetPayload(); len(data) > 0 {
		if err := json.Unmarshal(data, &out); err != nil {
			return zero, fmt.Errorf("decode response: %w", err)
		}
	}
	return out, nil
}
