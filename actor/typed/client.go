package typed

import (
	"context"
	"errors"
	"fmt"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/client"
)

// ClientInvoker is an Invoker that calls a remote actor service over HTTP. The
// client owns retries, deadlines and credentials.
type ClientInvoker struct {
	client *client.Client
}

// NewClientInvoker returns an Invoker backed by c.
func NewClientInvoker(c *client.Client) ClientInvoker {
	return ClientInvoker{client: c}
}

// Invoke sends req with the same key and bytes on every attempt. A request
// without an idempotency key is sent as a read. HTTP cannot carry
// Request.Metadata, so a request that has any fails with actor.ErrInvalid.
//
// Errors match both the actor error and the underlying *client.Error. When a
// mutation may have committed, the error matches actor.ErrUnavailable and
// client.ErrUnknownOutcome whatever the last attempt returned: keep the request
// and invoke it again later.
func (i ClientInvoker) Invoke(ctx context.Context, req *actor.Request) (*actor.Response, error) {
	if i.client == nil || req == nil {
		return nil, actor.ErrInvalid
	}
	if len(req.GetMetadata()) > 0 {
		return nil, fmt.Errorf("HTTP cannot carry request metadata: %w", actor.ErrInvalid)
	}
	res, err := i.client.Call(ctx, client.Operation{
		Namespace: req.GetNamespace(),
		ActorID:   req.GetActorId(),
		Method:    req.GetMethod(),
		Key:       req.GetIdempotencyKey(),
		Payload:   req.GetPayload(),
		ReadOnly:  req.GetIdempotencyKey() == "",
	})
	if err != nil {
		return nil, actorError(err)
	}
	out := &actor.Response{Payload: res.Payload}
	if res.Provisional {
		out.Metadata = map[string]string{"provisional": "true"}
	}
	return out, nil
}

// actorError adds the matching actor error to a client error. Kinds without
// one, and context errors that the client error already matches, are unchanged.
func actorError(err error) error {
	var failure *client.Error
	if !errors.As(err, &failure) {
		return err
	}
	kind := failure.Kind
	if failure.Unknown {
		kind = client.ErrUnavailable // a later refusal does not settle the outcome
	}
	var target error
	switch kind {
	case client.ErrInvalid:
		target = actor.ErrInvalid
	case client.ErrUnauthenticated:
		target = actor.ErrUnauthenticated
	case client.ErrForbidden:
		target = actor.ErrForbidden
	case client.ErrNotFound:
		target = actor.ErrNotFound
	case client.ErrConflict:
		target = actor.ErrConflict
	case client.ErrOverloaded:
		target = actor.ErrOverloaded
	case client.ErrUnavailable:
		target = actor.ErrUnavailable
	default:
		return err
	}
	return fmt.Errorf("%w: %w", target, err)
}
