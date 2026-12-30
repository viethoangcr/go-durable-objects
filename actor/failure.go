package actor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
)

// errPanicked stands for a panic that is already in the log.
var errPanicked = fmt.Errorf("%w: callback panicked", ErrUnavailable)

// logPanic records a recovered panic. Its value may hold credentials or
// payloads, so only the type is logged. Call it before the deferred function
// that recovered returns, while the stack still shows where the panic started.
func logPanic(log *slog.Logger, msg string, v any, attrs ...any) {
	log.Error(msg, append(attrs, "panic_type", fmt.Sprintf("%T", v), "stack", string(debug.Stack()))...)
}

// logHandlerError records an error that every transport hides from its caller.
// The others have their own status and are not failures of the handler.
func (a *instance) logHandlerError(c *call, err error) {
	if _, status, _ := classify(storageFull(err)); status == http.StatusInternalServerError {
		a.m.tel.Log().Error("handler failed", "namespace", a.key.Namespace, "actor", a.key.ID, "method", c.req.GetMethod(), "error", err)
	}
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
