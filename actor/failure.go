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

// logHandlerError records an error whose cause the caller cannot learn. Other
// errors have a response that explains them, such as ErrInvalid.
func (a *instance) logHandlerError(c *call, err error) {
	switch _, status, _ := classify(storageFull(err)); status {
	case http.StatusInternalServerError, http.StatusServiceUnavailable,
		http.StatusUnauthorized, http.StatusForbidden: // errHandlerAuth hides the last two
		a.logTurn("handler failed", c, err)
	}
}

// logBrokenTurn records why a turn cost the actor its working copy, such as a
// deferred constraint that fails at commit, after the handler succeeded.
func (a *instance) logBrokenTurn(c *call, err error) {
	if errors.Is(err, sqlite.ErrBroken) && !errors.Is(err, errCaptureBudget) {
		a.logTurn("turn failed", c, err)
	}
}

func (a *instance) logTurn(msg string, c *call, err error) {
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
