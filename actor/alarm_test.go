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

// Another actor can use up the node's memory while an alarm turn commits. A turn
// that only lacked memory keeps its retries. For one that could not be saved
// anyway, the retry record waits for memory.
func TestAlarmTurnUnderMemoryPressure(t *testing.T) {
	for name, tc := range map[string]struct {
		script string
		err    error
		want   []int
	}{
		"valid turn":  {"CREATE TABLE a(id INTEGER)", actor.ErrOverloaded, []int{0, 0}},
		"broken turn": {"PRAGMA user_version=9", nil, []int{0, 1}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const total = 1 << 20
				var h *godotest.Harness
				var retries []int
				busy := make(chan struct{})
				hog := &actor.Request{Namespace: "test", ActorId: "b", Method: "hog", Payload: make([]byte, total-128)}
				h = godotest.New(t, actor.Registry{"test": {
					Alarm: func(_ context.Context, info actor.AlarmInfo) (actor.AlarmTurn, error) {
						retries = append(retries, info.RetryCount)
						return func(ctx context.Context, turn *actor.Turn) error {
							if len(retries) > 1 {
								return nil
							}
							go func() { _, _ = h.Invoke(t.Context(), hog) }()
							<-busy
							_, err := turn.SQL.ExecContext(ctx, tc.script)
							return err
						}, nil
					},
					Methods: map[string]actor.Method{
						"set": handler(func(ctx context.Context, turn *actor.Turn) error {
							return turn.SetAlarm(ctx, time.Now().Add(time.Second))
						}),
						"hog": {ReadOnly: true, Handle: func(context.Context, *actor.Turn, *actor.Request) (*actor.Response, error) {
							close(busy)
							time.Sleep(10 * time.Second)
							return nil, nil
						}},
					},
				}}, godotest.Options{Actor: actor.Options{Admission: actor.AdmissionOptions{MaxTotalBytes: total}}})
				key := actor.Key{Namespace: "test", ID: "a"}
				h.MustInvoke(t.Context(), &actor.Request{Namespace: "test", ActorId: "a", Method: "set", IdempotencyKey: "one"})
				if err := h.DeliverAlarm(t.Context(), key); !errors.Is(err, tc.err) {
					t.Errorf("DeliverAlarm = %v, want %v", err, tc.err)
				}
				time.Sleep(10 * time.Second)
				if err := h.DeliverAlarm(t.Context(), key); err != nil {
					t.Error(err)
				}
				if !slices.Equal(retries, tc.want) {
					t.Errorf("retry counts = %v, want %v", retries, tc.want)
				}
			})
		})
	}
}

// The retry record also runs pending migrations. If they can never be saved,
// waiting only blocks the scanner's slot.
func TestAlarmRetryDoesNotWaitForOversizedMigration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := godotest.NewStore()
		def := actor.Definition{
			Alarm: func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) { return nil, nil },
			Methods: map[string]actor.Method{"set": handler(func(ctx context.Context, turn *actor.Turn) error {
				return turn.SetAlarm(ctx, time.Now().Add(time.Second))
			})},
		}
		h := godotest.New(t, actor.Registry{"test": def}, godotest.Options{Publisher: store})
		h.MustInvoke(t.Context(), &actor.Request{Namespace: "test", ActorId: "a", Method: "set", IdempotencyKey: "one"})
		h.Close()

		def.Migrations = []string{"CREATE TABLE big AS SELECT randomblob(12<<20)"}
		h = godotest.New(t, actor.Registry{"test": def}, godotest.Options{Publisher: store})
		start := time.Now()
		if err := h.DeliverAlarm(t.Context(), actor.Key{Namespace: "test", ID: "a"}); !errors.Is(err, actor.ErrOverloaded) {
			t.Errorf("DeliverAlarm = %v, want ErrOverloaded", err)
		}
		if took := time.Since(start); took > 10*time.Second {
			t.Errorf("DeliverAlarm took %v", took)
		}
	})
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
