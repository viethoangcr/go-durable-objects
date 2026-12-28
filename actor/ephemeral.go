package actor

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"
)

// ephemeralPublisher claims cluster ownership without restoring any history.
// Publishers without it, such as NewVolatile, own every actor they serve.
type ephemeralPublisher interface {
	AcquireEphemeral(ctx context.Context, key Key) (Session, error)
}

// validateEphemeral rejects settings that only make sense with, or without,
// durable state.
func (d Definition) validateEphemeral() error {
	if !d.Ephemeral {
		if d.IdleTTL != 0 || d.NewState != nil || d.OnActivate != nil || d.OnDeactivate != nil {
			return errors.New("IdleTTL, NewState, OnActivate and OnDeactivate require Ephemeral")
		}
		return nil
	}
	if len(d.Migrations) != 0 || d.Alarm != nil || d.WriteBehindWindow != 0 || d.IdempotencyWindow != 0 {
		return errors.New("an Ephemeral namespace excludes Migrations, Alarm, WriteBehindWindow and IdempotencyWindow")
	}
	if d.IdleTTL < 0 {
		return errors.New("IdleTTL must not be negative")
	}
	for name, m := range d.Methods {
		if m.RequireDurable || m.LeaseBoundedRead {
			return fmt.Errorf("method %q: Ephemeral excludes RequireDurable and LeaseBoundedRead", name)
		}
	}
	return nil
}

// runEphemeral is the RAM-only counterpart of run and loop. It opens no
// database and publishes nothing; the claim only fences the owner and epoch.
func (a *instance) runEphemeral() {
	failure := ErrUnavailable
	defer func() { a.finish(failure) }()
	var lease localValidator
	if pub, ok := a.m.pub.(ephemeralPublisher); ok {
		ctx, cancel := context.WithTimeout(a.m.loading, a.m.opts.Admission.ActivationTimeout)
		session, err := pub.AcquireEphemeral(ctx, a.key)
		cancel()
		if err != nil {
			if errors.Is(err, ErrOverloaded) {
				failure = ErrOverloaded
			} else if errors.Is(err, ErrMoved) {
				failure = errors.Join(ErrUnavailable, ErrMoved)
			}
			return
		}
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			session.Close(ctx)
		}()
		if owned, ok := session.(interface{ Epoch() uint64 }); ok {
			a.m.mu.Lock()
			a.epoch = owned.Epoch()
			a.m.mu.Unlock()
		}
		lease, _ = session.(localValidator)
	}
	defer a.hub.stop()
	state, err := a.activateEphemeral()
	if err != nil {
		a.m.tel.Log().Error("cannot activate actor", "namespace", a.key.Namespace, "error", err)
		return
	}
	defer a.deactivateEphemeral(state)
	for c := range a.inbox {
		if !c.claimed.CompareAndSwap(false, true) || time.Now().After(c.expires) {
			a.reply(c, result{err: ErrOverloaded})
			continue
		}
		if err := c.ctx.Err(); err != nil {
			a.reply(c, result{err: err})
			continue
		}
		if !a.m.live() {
			return
		}
		r, evict := a.executeEphemeral(c, state)
		// Another node may own the key once the lease lapses, so never
		// release a result that was computed past it.
		if evict || !a.m.live() || lease != nil && lease.ValidateLocal(Head{}) != nil {
			return
		}
		a.replyNow(c, r)
	}
}

func (a *instance) activateEphemeral() (state any, err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("activation panicked with %T", v) // the value may hold secrets
		}
	}()
	if a.def.NewState != nil {
		state = a.def.NewState(a.key)
	}
	if a.def.OnActivate != nil {
		ctx, cancel := context.WithTimeout(a.m.loading, a.m.opts.Admission.MaxPendingAge)
		defer cancel()
		err = a.def.OnActivate(ctx, a.key, state)
	}
	return state, err
}

func (a *instance) deactivateEphemeral(state any) {
	if a.def.OnDeactivate == nil {
		return
	}
	defer func() {
		if v := recover(); v != nil {
			a.m.tel.Log().Error("OnDeactivate panicked", "namespace", a.key.Namespace, "panic_type", fmt.Sprintf("%T", v))
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a.def.OnDeactivate(ctx, a.key, state)
}

// executeEphemeral runs one handler. RAM changes cannot be rolled back, so a
// panic or Abort discards the whole incarnation.
func (a *instance) executeEphemeral(c *call, state any) (r result, evict bool) {
	defer func() {
		if recover() != nil {
			r, evict = result{}, true
		}
	}()
	ctx, cancel := context.WithDeadline(c.ctx, time.Now().Add(a.m.opts.Admission.MaxPendingAge))
	defer cancel()
	turn := Turn{key: a.key, state: state}
	if a.def.Streams != nil {
		turn.reserveEphemeral = func(n int) bool { return a.reserve(c, n) }
	}
	c.ran = true
	a.m.tel.LocalTurns.Inc()
	response, err := c.method.Handle(ctx, &turn, c.req)
	switch {
	case turn.aborted:
		return result{}, true
	case errors.Is(err, ErrMoved):
		return result{err: ErrUnavailable}, false
	case errors.Is(err, ErrUnauthenticated) || errors.Is(err, ErrForbidden):
		return result{err: errHandlerAuth}, false
	case err != nil:
		return result{err: err}, false
	}
	if response == nil {
		response = &Response{}
	}
	if !a.reserve(c, proto.Size(response)) {
		return result{err: ErrOverloaded}, false
	}
	return result{response: proto.CloneOf(response), effects: turn.effects, ephemeral: turn.ephemeral}, false
}
