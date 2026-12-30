package actor_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/godotest"
)

// An alarm turn that returns no error can still fail before publication. It must
// use up a retry, or its external work repeats forever.
func TestUnsavedAlarmTurnUsesRetries(t *testing.T) {
	for name, script := range map[string]string{
		"commit": `CREATE TABLE parent(id INTEGER PRIMARY KEY);
			CREATE TABLE child(id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);
			INSERT INTO child VALUES(1)`,
		"user_version": "PRAGMA user_version=9",
		"rollback": `CREATE TABLE one(id INTEGER PRIMARY KEY); INSERT INTO one VALUES(1);
			INSERT OR ROLLBACK INTO one VALUES(1)`,
		"too large": "CREATE TABLE big(b BLOB); INSERT INTO big VALUES(randomblob(12<<20))",
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var retries []int
				h := godotest.New(t, actor.Registry{"test": {
					Alarm: func(_ context.Context, info actor.AlarmInfo) (actor.AlarmTurn, error) {
						retries = append(retries, info.RetryCount)
						return func(ctx context.Context, turn *actor.Turn) error {
							_, _ = turn.SQL.ExecContext(ctx, script)
							return nil
						}, nil
					},
					Methods: map[string]actor.Method{"set": handler(func(ctx context.Context, turn *actor.Turn) error {
						return turn.SetAlarm(ctx, time.Now().Add(time.Second))
					})},
				}}, godotest.Options{})
				key := actor.Key{Namespace: "test", ID: "a"}
				h.MustInvoke(t.Context(), &actor.Request{Namespace: "test", ActorId: "a", Method: "set", IdempotencyKey: "one"})
				for range 8 {
					if _, ok := h.NextAlarm(key); !ok {
						break
					}
					if err := h.DeliverAlarm(t.Context(), key); err != nil {
						t.Errorf("DeliverAlarm = %v", err)
					}
				}
				if want := []int{0, 1, 2, 3, 4, 5, 6}; !slices.Equal(retries, want) {
					t.Errorf("retry counts = %v, want %v", retries, want)
				}
				if at, ok := h.NextAlarm(key); ok {
					t.Errorf("the alarm is still scheduled at %v", at)
				}
			})
		})
	}
}

// The store may have saved a turn whose publication failed, so it must not use
// up a retry.
func TestUnknownAlarmOutcomeKeepsRetryCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var retries []int
		h := godotest.New(t, actor.Registry{"test": {
			Alarm: func(_ context.Context, info actor.AlarmInfo) (actor.AlarmTurn, error) {
				retries = append(retries, info.RetryCount)
				return nil, nil
			},
			Methods: map[string]actor.Method{"set": handler(func(ctx context.Context, turn *actor.Turn) error {
				return turn.SetAlarm(ctx, time.Now().Add(time.Second))
			})},
		}}, godotest.Options{})
		key := actor.Key{Namespace: "test", ID: "a"}
		h.MustInvoke(t.Context(), &actor.Request{Namespace: "test", ActorId: "a", Method: "set", IdempotencyKey: "one"})
		h.InterceptPublish(t.Context(), key, func(func() error) error { return errors.New("not stored") })
		if err := h.DeliverAlarm(t.Context(), key); !errors.Is(err, actor.ErrUnavailable) {
			t.Errorf("DeliverAlarm = %v, want ErrUnavailable", err)
		}
		if err := h.DeliverAlarm(t.Context(), key); err != nil {
			t.Error(err)
		}
		if want := []int{0, 0}; !slices.Equal(retries, want) {
			t.Errorf("retry counts = %v, want %v", retries, want)
		}
	})
}
