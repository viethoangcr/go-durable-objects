package actor_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/godotest"
)

func handler(f func(context.Context, *actor.Turn) error) actor.Method {
	return actor.Method{Handle: func(ctx context.Context, t *actor.Turn, _ *actor.Request) (*actor.Response, error) {
		return nil, f(ctx, t)
	}}
}

// Callers get a fixed message, so the log is the only place that explains a
// failure in application code.
func TestHandlerFailuresAreLogged(t *testing.T) {
	cause := errors.New("the cause")
	for _, tc := range []struct {
		name   string
		handle func(context.Context, *actor.Turn) error
		status int
		body   string
		want   []string // empty means nothing is logged
	}{
		{"error", func(context.Context, *actor.Turn) error { return cause }, 500, "handler failed",
			[]string{`msg="handler failed"`, `error="the cause"`, "namespace=test", "actor=a", "method=run"}},
		{"auth error", func(context.Context, *actor.Turn) error { return fmt.Errorf("%w: the cause", actor.ErrForbidden) }, 500, "handler failed",
			[]string{`msg="handler failed"`, "the cause"}},
		{"panic", func(context.Context, *actor.Turn) error { panic("secret value") }, 503, "actor unavailable; outcome may be unknown",
			[]string{`msg="handler panicked"`, "panic_type=string", "failure_test.go", "namespace=test", "actor=a", "method=run"}},
		{"effect error", func(_ context.Context, turn *actor.Turn) error {
			turn.AfterCommit(func(context.Context) error { return cause })
			return nil
		}, 200, "", []string{`msg="effect failed"`, `error="the cause"`, "namespace=test", "actor=a"}},
		{"effect panic", func(_ context.Context, turn *actor.Turn) error {
			turn.AfterCommit(func(context.Context) error { panic("secret value") })
			return nil
		}, 200, "", []string{`msg="effect panicked"`, "panic_type=string", "failure_test.go"}},
		{"moved", func(context.Context, *actor.Turn) error { return errors.Join(cause, actor.ErrMoved) }, 503,
			"actor unavailable; outcome may be unknown", []string{`msg="handler failed"`, "the cause"}},
		{"commit", func(ctx context.Context, turn *actor.Turn) error {
			_, err := turn.SQL.ExecContext(ctx, `CREATE TABLE parent(id INTEGER PRIMARY KEY);
				CREATE TABLE child(id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);
				INSERT INTO child VALUES(1)`)
			return err
		}, 503, "actor unavailable; outcome may be unknown",
			[]string{`msg="turn failed"`, "FOREIGN KEY constraint failed", "namespace=test", "actor=a", "method=run"}},
		{"user_version", func(ctx context.Context, turn *actor.Turn) error {
			_, err := turn.SQL.ExecContext(ctx, "PRAGMA user_version=9")
			return err
		}, 503, "actor unavailable; outcome may be unknown", []string{`msg="turn failed"`, "user_version"}},
		{"ignored rollback", func(ctx context.Context, turn *actor.Turn) error {
			_, _ = turn.SQL.ExecContext(ctx, "CREATE TABLE big(b BLOB); INSERT INTO big VALUES(zeroblob(40<<20))")
			return nil
		}, 500, "handler failed", []string{`msg="turn failed"`, "namespace=test"}},
		{"rejected after rollback", func(ctx context.Context, turn *actor.Turn) error {
			_, err := turn.SQL.ExecContext(ctx, "CREATE TABLE one(id INTEGER PRIMARY KEY); INSERT INTO one VALUES(1); INSERT OR ROLLBACK INTO one VALUES(1)")
			return errors.Join(actor.ErrInvalid, err)
		}, 503, "actor unavailable; outcome may be unknown", []string{`msg="handler failed"`, "UNIQUE constraint failed"}},
		{"too large", func(ctx context.Context, turn *actor.Turn) error {
			_, err := turn.SQL.ExecContext(ctx, "CREATE TABLE big(b BLOB); INSERT INTO big VALUES(randomblob(12<<20))")
			return err
		}, 429, "actor overloaded", nil},
		{"storage full", func(ctx context.Context, turn *actor.Turn) error {
			_, err := turn.SQL.ExecContext(ctx, "CREATE TABLE big(b BLOB); INSERT INTO big VALUES(zeroblob(40<<20))")
			return err
		}, 507, "actor storage is full", nil},
		{"abort", func(_ context.Context, turn *actor.Turn) error { turn.Abort(); return nil }, 503, "actor unavailable; outcome may be unknown", nil},
		{"rejected request", func(context.Context, *actor.Turn) error { return fmt.Errorf("%w: bad field", actor.ErrInvalid) }, 400,
			"invalid request or missing idempotency key", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var log bytes.Buffer
			h := godotest.New(t, actor.Registry{"test": {Methods: map[string]actor.Method{"run": handler(tc.handle)}}}, godotest.Options{
				Actor: actor.Options{Observability: actor.ObservabilityOptions{Logger: slog.New(slog.NewTextHandler(&log, nil))}},
			})
			req := httptest.NewRequest(http.MethodPost, "/v1/actors/test/a/run", nil)
			req.Header.Set("Idempotency-Key", "one")
			res := httptest.NewRecorder()
			actor.Server{Manager: h.Manager}.HTTP().ServeHTTP(res, req)
			h.Close()
			if body := strings.TrimSpace(res.Body.String()); res.Code != tc.status || body != tc.body {
				t.Errorf("response = %d %q, want %d %q", res.Code, body, tc.status, tc.body)
			}
			checkLog(t, log.String(), tc.want)
		})
	}
}

func checkLog(t *testing.T, log string, want []string) {
	t.Helper()
	lines := 1
	if len(want) == 0 {
		lines = 0
	}
	if n := strings.Count(log, "\n"); n != lines {
		t.Errorf("%d log lines, want %d:\n%s", n, lines, log)
	}
	for _, s := range want {
		if !strings.Contains(log, s) {
			t.Errorf("log lacks %q:\n%s", s, log)
		}
	}
	if strings.Contains(log, "secret value") {
		t.Errorf("log holds the panic value:\n%s", log)
	}
}

// OnEffectError replaces the log for returned errors. It cannot see a stack, so
// panics are logged as well.
func TestOnEffectErrorReplacesLog(t *testing.T) {
	var log bytes.Buffer
	var failures []error
	cause := errors.New("the cause")
	h := godotest.New(t, actor.Registry{"test": {Methods: map[string]actor.Method{
		"run": handler(func(_ context.Context, turn *actor.Turn) error {
			turn.AfterCommit(func(context.Context) error { return cause })
			turn.AfterCommit(func(context.Context) error { panic("secret value") })
			return nil
		}),
	}}}, godotest.Options{Actor: actor.Options{
		OnEffectError: func(_ actor.Key, err error) { failures = append(failures, err) },
		Observability: actor.ObservabilityOptions{Logger: slog.New(slog.NewTextHandler(&log, nil))},
	}})
	h.MustInvoke(t.Context(), &actor.Request{Namespace: "test", ActorId: "a", Method: "run", IdempotencyKey: "one"})
	if len(failures) != 2 || failures[0] != cause || !errors.Is(failures[1], actor.ErrUnavailable) {
		t.Errorf("effect errors: %v", failures)
	}
	checkLog(t, log.String(), []string{`msg="effect panicked"`})
}

// A failing alarm only schedules a retry, and the last retry deletes it.
func TestAlarmFailuresAreLogged(t *testing.T) {
	cause := errors.New("the cause")
	apply := func(f func(*actor.Turn) error) actor.AlarmHandler {
		return func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) {
			return func(_ context.Context, turn *actor.Turn) error { return f(turn) }, nil
		}
	}
	for _, tc := range []struct {
		name  string
		alarm actor.AlarmHandler
		want  []string
	}{
		{"handler error", func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) { return nil, cause },
			[]string{`msg="alarm handler failed"`, `error="the cause"`, "namespace=test", "actor=a"}},
		{"handler panic", func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) { panic("secret value") },
			[]string{`msg="alarm handler panicked"`, "panic_type=string", "failure_test.go"}},
		{"handler overrun", func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) {
			time.Sleep(16 * time.Minute)
			return nil, nil
		}, []string{`msg="alarm handler failed"`, `error="context deadline exceeded"`}},
		{"turn error", apply(func(*actor.Turn) error { return cause }), []string{`msg="alarm turn failed"`, `error="the cause"`, "namespace=test", "actor=a"}},
		{"turn overrun", apply(func(*actor.Turn) error { time.Sleep(time.Minute); return nil }),
			[]string{`msg="alarm turn failed"`, `error="context deadline exceeded"`}},
		{"turn panic", apply(func(*actor.Turn) error { panic("secret value") }), []string{`msg="alarm turn panicked"`, "panic_type=string", "failure_test.go"}},
		{"turn too large", func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) {
			return func(ctx context.Context, turn *actor.Turn) error {
				_, err := turn.SQL.ExecContext(ctx, "CREATE TABLE big AS SELECT randomblob(12<<20)")
				return err
			}, nil
		}, []string{`msg="turn failed"`, "the turn is too large", "namespace=test", "actor=a"}},
		{"turn abort", apply(func(turn *actor.Turn) error { turn.Abort(); return nil }), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var log bytes.Buffer
				h := godotest.New(t, actor.Registry{"test": {
					Alarm: tc.alarm,
					Methods: map[string]actor.Method{"set": handler(func(ctx context.Context, turn *actor.Turn) error {
						return turn.SetAlarm(ctx, time.Now().Add(time.Second))
					})},
				}}, godotest.Options{Actor: actor.Options{
					Observability: actor.ObservabilityOptions{Logger: slog.New(slog.NewTextHandler(&log, nil))},
				}})
				h.MustInvoke(t.Context(), &actor.Request{Namespace: "test", ActorId: "a", Method: "set", IdempotencyKey: "one"})
				key := actor.Key{Namespace: "test", ID: "a"}
				if err := h.DeliverAlarm(t.Context(), key); err != nil {
					t.Fatal(err)
				}
				checkLog(t, log.String(), tc.want)
				for range 6 {
					log.Reset()
					if err := h.DeliverAlarm(t.Context(), key); err != nil {
						t.Fatal(err)
					}
				}
				if _, ok := h.NextAlarm(key); ok || strings.Count(log.String(), `msg="alarm dropped after its last retry"`) != 1 {
					t.Errorf("pending %v after the last retry:\n%s", ok, log.String())
				}
			})
		})
	}
}

// Clients of any language can read these messages, so they must not change with
// the text of the Go errors.
func TestResponseMessages(t *testing.T) {
	for want, err := range map[string]error{
		"401 unauthenticated":                            actor.ErrUnauthenticated,
		"403 operation not permitted":                    actor.ErrForbidden,
		"400 invalid request or missing idempotency key": actor.ErrInvalid,
		"404 unknown namespace or method":                actor.ErrNotFound,
		"409 idempotency key used for another request":   actor.ErrConflict,
		"429 actor overloaded":                           actor.ErrOverloaded,
		"500 schema migration failed":                    actor.ErrMigration,
		"507 actor storage is full":                      actor.ErrStorageFull,
		"503 actor unavailable; outcome may be unknown":  actor.ErrUnavailable,
		"500 handler failed":                             errors.New("the cause"),
	} {
		h := godotest.New(t, actor.Registry{}, godotest.Options{})
		srv := actor.Server{Manager: h.Manager, Route: func(context.Context, *actor.Request) (*actor.Response, error) { return nil, err }}
		res := httptest.NewRecorder()
		srv.HTTP().ServeHTTP(res, httptest.NewRequest(http.MethodPost, "/v1/actors/test/a/run", nil))
		if got := fmt.Sprintf("%d %s", res.Code, strings.TrimSpace(res.Body.String())); got != want {
			t.Errorf("response = %q, want %q", got, want)
		}
	}
}

// Shutdown and lost ownership cancel an alarm. The handler did not fail.
func TestCanceledAlarmIsNotLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var log bytes.Buffer
		ctx, cancel := context.WithCancel(t.Context())
		h := godotest.New(t, actor.Registry{"test": {
			Alarm: func(ctx context.Context, _ actor.AlarmInfo) (actor.AlarmTurn, error) {
				cancel()
				<-ctx.Done()
				return nil, ctx.Err()
			},
			Methods: map[string]actor.Method{"set": handler(func(ctx context.Context, turn *actor.Turn) error {
				return turn.SetAlarm(ctx, time.Now().Add(time.Second))
			})},
		}}, godotest.Options{Actor: actor.Options{
			Observability: actor.ObservabilityOptions{Logger: slog.New(slog.NewTextHandler(&log, nil))},
		}})
		h.MustInvoke(t.Context(), &actor.Request{Namespace: "test", ActorId: "a", Method: "set", IdempotencyKey: "one"})
		if err := h.DeliverAlarm(ctx, actor.Key{Namespace: "test", ID: "a"}); !errors.Is(err, context.Canceled) {
			t.Errorf("DeliverAlarm = %v", err)
		}
		checkLog(t, log.String(), nil)
	})
}

// Either the turn's deadline or the call's can end first. The call's is logged
// too: the cluster router sets one, which looks like a caller that gave up. The
// owner of a forwarded call sees it as a cancellation.
func TestOverrunIsLogged(t *testing.T) {
	type handle = func(context.Context, *actor.Turn) error
	returned := func(d time.Duration) handle {
		return func(ctx context.Context, _ *actor.Turn) error { time.Sleep(d); return ctx.Err() }
	}
	ignored := func(d time.Duration) handle {
		return func(context.Context, *actor.Turn) error { time.Sleep(d); return nil }
	}
	for _, tc := range []struct {
		name    string
		handle  handle
		timeout time.Duration // negative cancels the call instead
		want    []string
	}{
		{"returned", returned(time.Minute), time.Hour, []string{`msg="handler failed"`, "context deadline exceeded", "method=run"}},
		{"ignored", ignored(time.Minute), time.Hour, []string{`msg="turn failed"`, "context deadline exceeded", "method=run"}},
		{"call deadline, returned", returned(2 * time.Second), time.Second, []string{`msg="handler failed"`, "context deadline exceeded"}},
		{"call deadline, ignored", ignored(2 * time.Second), time.Second, []string{`msg="turn failed"`, "context deadline exceeded"}},
		{"canceled", returned(2 * time.Second), -time.Second, []string{`msg="handler failed"`, "context canceled"}},
	} {
		for _, readOnly := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/read=%t", tc.name, readOnly), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var log bytes.Buffer
					method := handler(tc.handle)
					method.ReadOnly = readOnly
					h := godotest.New(t, actor.Registry{"test": {Methods: map[string]actor.Method{"run": method}}}, godotest.Options{
						Actor: actor.Options{Observability: actor.ObservabilityOptions{Logger: slog.New(slog.NewTextHandler(&log, nil))}},
					})
					ctx, cancel := context.WithTimeout(t.Context(), tc.timeout.Abs()+time.Millisecond)
					defer cancel()
					if tc.timeout < 0 {
						time.AfterFunc(-tc.timeout, cancel)
					}
					req := &actor.Request{Namespace: "test", ActorId: "a", Method: "run", IdempotencyKey: "one"}
					if _, err := h.Invoke(ctx, req); err == nil {
						t.Error("the overrun succeeded")
					}
					h.Close()
					checkLog(t, log.String(), tc.want)
				})
			})
		}
	}
}

// The alarm's deadline can pass while its turn waits behind another one.
func TestAlarmExpiredBeforeItsTurnIsLogged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var log bytes.Buffer
		var h *godotest.Harness
		h = godotest.New(t, actor.Registry{"test": {
			Alarm: func(ctx context.Context, _ actor.AlarmInfo) (actor.AlarmTurn, error) {
				time.Sleep(15*time.Minute - time.Second)
				go h.Invoke(context.WithoutCancel(ctx), &actor.Request{Namespace: "test", ActorId: "a", Method: "slow", IdempotencyKey: "two"})
				time.Sleep(time.Millisecond)
				return nil, nil
			},
			Methods: map[string]actor.Method{
				"set": handler(func(ctx context.Context, turn *actor.Turn) error {
					return turn.SetAlarm(ctx, time.Now().Add(time.Second))
				}),
				"slow": handler(func(context.Context, *actor.Turn) error { time.Sleep(3 * time.Second); return nil }),
			},
		}}, godotest.Options{Actor: actor.Options{
			Observability: actor.ObservabilityOptions{Logger: slog.New(slog.NewTextHandler(&log, nil))},
		}})
		h.MustInvoke(t.Context(), &actor.Request{Namespace: "test", ActorId: "a", Method: "set", IdempotencyKey: "one"})
		if err := h.DeliverAlarm(t.Context(), actor.Key{Namespace: "test", ID: "a"}); err != nil {
			t.Fatal(err)
		}
		h.Close()
		checkLog(t, log.String(), []string{`msg="alarm turn failed"`, "context deadline exceeded"})
	})
}

// A migration that fails before the handler starts has its own log line.
func TestFailedMigrationIsLoggedOnce(t *testing.T) {
	var log bytes.Buffer
	def := actor.Definition{
		Migrations: []string{"INSERT INTO missing VALUES(1)"},
		Methods:    map[string]actor.Method{"run": handler(func(context.Context, *actor.Turn) error { return nil })},
	}
	h := godotest.New(t, actor.Registry{"test": def}, godotest.Options{Actor: actor.Options{
		Observability: actor.ObservabilityOptions{Logger: slog.New(slog.NewTextHandler(&log, nil))},
	}})
	h.WantError(t.Context(), &actor.Request{Namespace: "test", ActorId: "a", Method: "run", IdempotencyKey: "one"}, actor.ErrMigration)
	checkLog(t, log.String(), []string{`msg="schema migration failed"`})
}
