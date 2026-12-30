package actor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"

	"github.com/viethoangcr/go-durable-objects/internal/sqlite"
)

// errPanicked stands for a panic that is already in the log.
var errPanicked = fmt.Errorf("%w: callback panicked", ErrUnavailable)

// logPanic records a recovered panic. Its value may hold credentials or
// payloads, so only the type is logged. Call it before the deferred function
// that recovered returns, while the stack still shows where the panic started.
func logPanic(log *slog.Logger, msg string, v any, attrs ...any) {
	log.Error(msg, append(attrs, "panic_type", fmt.Sprintf("%T", v), "stack", string(debug.Stack()))...)
}

// logTurnFailure records why a turn failed after its handler started, unless
// the response explains it or the caller gave up. handlerErr is what the handler
// returned, and err is what the turn made of it.
func (a *instance) logTurnFailure(c *call, handlerErr, err error) {
	switch {
	case err == nil,
		errors.Is(err, errCaptureBudget),                                                              // answered as ErrOverloaded
		errors.Is(err, errStaleAlarm), errors.Is(err, errAlarmHandler), errors.Is(err, errAlarmAbort), // logged by the alarm
		c.ctx.Err() != nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)):
		return
	}
	if !errors.Is(err, sqlite.ErrBroken) { // answered as ErrUnavailable
		switch _, status, _ := classify(err); status {
		case http.StatusInternalServerError, http.StatusServiceUnavailable, http.StatusGatewayTimeout, http.StatusRequestTimeout:
		default:
			return
		}
	}
	msg := "turn failed"
	if handlerErr != nil {
		msg, err = "handler failed", handlerErr
	}
	a.m.tel.Log().Error(msg, "namespace", a.key.Namespace, "actor", a.key.ID, "method", c.req.GetMethod(), "error", err)
}

// logAlarmError records why an alarm attempt failed. Its caller only learns that
// a retry was scheduled. Shutdown and lost ownership cancel ctx.
func (m *Manager) logAlarmError(ctx context.Context, msg string, key Key, err error) {
	if err != errPanicked && !errors.Is(ctx.Err(), context.Canceled) {
		m.tel.Log().Error(msg, "namespace", key.Namespace, "actor", key.ID, "error", err)
	}
}

// effectFailed reports a failed AfterCommit callback.
func (m *Manager) effectFailed(key Key, err error) {
	if m.opts.OnEffectError != nil {
		m.opts.OnEffectError(key, err)
	} else if err != errPanicked {
		m.tel.Log().Error("effect failed", "namespace", key.Namespace, "actor", key.ID, "error", err)
	}
}

// runCallback runs application code outside a turn and logs its panic as msg.
func (m *Manager) runCallback(ctx context.Context, key Key, msg string, fn func(context.Context) error) (err error) {
	defer func() {
		if v := recover(); v != nil {
			logPanic(m.tel.Log(), msg, v, "namespace", key.Namespace, "actor", key.ID)
			err = errPanicked
		}
	}()
	return fn(ctx)
}
