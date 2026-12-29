// These tests use only public packages: scripts/test-consumer.sh also runs them
// from an independent module.
package godotest_test

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/godotest"
)

var errFailed = errors.New("failed after writing")

// notes appends text rows and emits an event for each. "add_later" schedules an
// alarm that sends a reminder outside the turn, then records it.
func notes(send func(context.Context) error) actor.Registry {
	count := func(ctx context.Context, turn *actor.Turn) (*actor.Response, error) {
		var n int
		err := turn.SQL.QueryRowContext(ctx, "SELECT count(*) FROM notes").Scan(&n)
		return &actor.Response{Payload: []byte(strconv.Itoa(n))}, err
	}
	add := func(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
		if _, err := turn.SQL.ExecContext(ctx, "INSERT INTO notes VALUES(?)", string(req.GetPayload())); err != nil {
			return nil, err
		}
		if _, err := turn.EmitBroadcast(ctx, "notes", "note.added", req.GetPayload()); err != nil {
			return nil, err
		}
		return count(ctx, turn)
	}
	return actor.Registry{"notes": {
		Migrations: []string{"CREATE TABLE notes(body TEXT NOT NULL)"},
		Streams:    &actor.StreamConfig{},
		Methods: map[string]actor.Method{
			"add": {Handle: add},
			"add_then_fail": {Handle: func(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
				_, err := add(ctx, turn, req)
				return nil, errors.Join(errFailed, err)
			}},
			"add_later": {Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
				return nil, turn.SetAlarm(ctx, time.Now().Add(time.Hour))
			}},
			"count": {ReadOnly: true, Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
				return count(ctx, turn)
			}},
		},
		Alarm: func(ctx context.Context, _ actor.AlarmInfo) (actor.AlarmTurn, error) {
			if err := send(ctx); err != nil {
				return nil, err
			}
			return func(ctx context.Context, turn *actor.Turn) error {
				_, err := turn.SQL.ExecContext(ctx, "INSERT INTO notes VALUES('reminder sent')")
				return err
			}, nil
		},
	}}
}

var key = actor.Key{Namespace: "notes", ID: "a"}

func request(method, idempotencyKey, payload string) *actor.Request {
	return &actor.Request{Namespace: key.Namespace, ActorId: key.ID, Method: method, IdempotencyKey: idempotencyKey, Payload: []byte(payload)}
}

func want(t *testing.T, h *godotest.Harness, req *actor.Request, payload string) {
	t.Helper()
	if got := string(h.MustInvoke(t.Context(), req).GetPayload()); got != payload {
		t.Fatalf("%s = %q, want %q", req.GetMethod(), got, payload)
	}
}

func TestTurnsRollbackAndReplay(t *testing.T) {
	t.Parallel()
	h := godotest.New(t, notes(nil), godotest.Options{})
	want(t, h, request("add", "1", "one"), "1")
	h.WantError(t.Context(), request("add_then_fail", "2", "two"), errFailed)
	h.WantError(t.Context(), request("add", "1", "changed"), actor.ErrConflict)
	want(t, h, request("count", "", ""), "1")
	h.Reactivate(t.Context(), key)
	want(t, h, request("add", "1", "one"), "1")
	want(t, h, request("add", "2", "two"), "2") // the rolled-back key is unused

	other := request("count", "", "")
	other.ActorId = "b"
	want(t, h, other, "0")
}

func TestAlarmRetriesExternalWork(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		attempts := 0
		h := godotest.New(t, notes(func(context.Context) error {
			if attempts++; attempts == 1 {
				return errors.New("mail server down")
			}
			return nil
		}), godotest.Options{})
		if _, ok := h.NextAlarm(key); ok {
			t.Fatal("new actor has an alarm")
		}
		due := time.Now().Add(time.Hour)
		h.MustInvoke(t.Context(), request("add_later", "1", ""))
		if at, ok := h.NextAlarm(key); !ok || at.Before(due.Truncate(time.Millisecond)) {
			t.Fatalf("alarm at %v, %v; want %v", at, ok, due)
		}
		h.Reactivate(t.Context(), key) // the schedule is part of the actor's state

		if err := h.DeliverAlarm(t.Context(), key); err != nil {
			t.Fatal(err)
		}
		want(t, h, request("count", "", ""), "0")
		if _, ok := h.NextAlarm(key); !ok || attempts != 1 {
			t.Fatalf("no retry after %d attempts", attempts)
		}
		if !h.Manager.Evict(key) { // deliver the retry to a cold actor
			t.Fatal("actor is still busy")
		}
		if err := h.DeliverAlarm(t.Context(), key); err != nil {
			t.Fatal(err)
		}
		want(t, h, request("count", "", ""), "1")
		if _, ok := h.NextAlarm(key); ok || attempts != 2 || time.Now().Before(due) {
			t.Fatalf("alarm still scheduled after %d attempts at %v", attempts, time.Now())
		}
	})
}

// The handler's external work must not repeat while its result cannot commit.
func TestAlarmWaitsForFailingMigration(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		sent := 0
		send := func(context.Context) error { sent++; return nil }
		bucket := godotest.NewStore()
		old := godotest.New(t, notes(send), godotest.Options{Publisher: bucket})
		old.MustInvoke(t.Context(), request("add_later", "1", ""))
		old.Close()
		reg := notes(send)
		def := reg[key.Namespace]
		def.Migrations = append(def.Migrations, "SELECT missing")
		reg[key.Namespace] = def
		broken := godotest.New(t, reg, godotest.Options{Publisher: bucket})
		if err := broken.DeliverAlarm(t.Context(), key); !errors.Is(err, actor.ErrMigration) || sent != 0 {
			t.Fatalf("DeliverAlarm = %v after %d sends", err, sent)
		}
		broken.Close()
		fixed := godotest.New(t, notes(send), godotest.Options{Publisher: bucket})
		if err := fixed.DeliverAlarm(t.Context(), key); err != nil || sent != 1 {
			t.Fatalf("DeliverAlarm = %v after %d sends", err, sent)
		}
	})
}

// Without retries that end, the alarm would repeat its external work forever.
func TestAlarmOutOfSpaceUsesItsRetries(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		reg, sent := notes(nil), 0
		def := reg[key.Namespace]
		def.Alarm = func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) {
			sent++
			return func(ctx context.Context, turn *actor.Turn) error {
				_, err := turn.SQL.ExecContext(ctx, "INSERT INTO notes VALUES(zeroblob(6<<20))")
				return err
			}, nil
		}
		reg[key.Namespace] = def
		var opts godotest.Options
		opts.Actor.Cache.GrowthReserveBytes = 2 << 20
		h := godotest.New(t, reg, opts)
		h.MustInvoke(t.Context(), request("add_later", "1", ""))
		for range 7 {
			if err := h.DeliverAlarm(t.Context(), key); err != nil {
				t.Fatalf("attempt %d: %v", sent, err)
			}
		}
		if _, ok := h.NextAlarm(key); ok || sent != 7 {
			t.Fatalf("alarm still scheduled after %d attempts", sent)
		}
		want(t, h, request("count", "", ""), "0")
	})
}

// A clock jump must not start an eviction that races the next call.
func TestIdleActorStaysResident(t *testing.T) {
	t.Parallel()
	for _, policy := range []string{"", "static"} {
		synctest.Test(t, func(t *testing.T) {
			var opts godotest.Options
			opts.Actor.Eviction.Policy = policy
			h := godotest.New(t, notes(nil), opts)
			want(t, h, request("add", "1", "one"), "1")
			time.Sleep(2 * time.Hour) // past every default idle timer
			synctest.Wait()
			if !h.Manager.Evict(key) {
				t.Fatalf("policy %q evicted an idle actor", policy)
			}
		})
	}
}

func TestStreamEvents(t *testing.T) {
	t.Parallel()
	h := godotest.New(t, notes(nil), godotest.Options{})
	want(t, h, request("add", "1", "one"), "1")
	s := h.Subscribe(t.Context(), key, "notes", 0)
	if s.HeadSeq != 1 {
		t.Fatalf("head = %d, want 1", s.HeadSeq)
	}
	s.WantEvent(1, "note.added", "one")
	want(t, h, request("add", "2", "two"), "2")
	s.WantEvent(2, "note.added", "two")
	want(t, h, request("add", "2", "two"), "2") // a replay emits nothing
	s.Send(&actor.Frame{Type: "ping"})
	if f := s.Next(); f.GetType() != "pong" {
		t.Fatalf("frame = %v, want pong", f)
	}
	s.Close()

	h.Reactivate(t.Context(), key)
	h.Subscribe(t.Context(), key, "notes", 1).WantEvent(2, "note.added", "two")
}

func TestLostResponse(t *testing.T) {
	t.Parallel()
	h := godotest.New(t, notes(nil), godotest.Options{})
	h.LoseNextResponse(t.Context(), key)
	h.WantError(t.Context(), request("add", "1", "one"), actor.ErrUnavailable)
	want(t, h, request("add", "1", "one"), "1")
	want(t, h, request("count", "", ""), "1")

	// A publication that never reached storage looks the same to the caller.
	h.InterceptPublish(t.Context(), key, func(func() error) error { return nil })
	h.WantError(t.Context(), request("add", "2", "two"), actor.ErrUnavailable)
	want(t, h, request("count", "", ""), "1")
	want(t, h, request("add", "2", "two"), "2")
}

func TestCancellation(t *testing.T) {
	t.Parallel()
	t.Run("in the turn rolls back", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(t.Context())
		registry := notes(nil)
		add := registry["notes"].Methods["add"].Handle
		registry["notes"].Methods["add"] = actor.Method{Handle: func(turnCtx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
			res, err := add(turnCtx, turn, req)
			cancel() // only the first call uses ctx
			return res, errors.Join(err, turnCtx.Err())
		}}
		h := godotest.New(t, registry, godotest.Options{})
		h.WantError(ctx, request("add", "1", "one"), context.Canceled)
		want(t, h, request("count", "", ""), "0")
		want(t, h, request("add", "1", "one"), "1")
	})
	t.Run("after the turn may still commit", func(t *testing.T) {
		t.Parallel()
		h := godotest.New(t, notes(nil), godotest.Options{})
		ctx, cancel := context.WithCancel(t.Context())
		returned := make(chan struct{})
		h.InterceptPublish(t.Context(), key, func(commit func() error) error {
			cancel()
			<-returned
			return commit()
		})
		_, err := h.Invoke(ctx, request("add", "1", "one"))
		close(returned)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled call = %v", err)
		}
		want(t, h, request("count", "", ""), "1")
		want(t, h, request("add", "1", "one"), "1")
	})
}

func TestTeardown(t *testing.T) {
	t.Parallel()
	var h *godotest.Harness
	t.Run("test", func(t *testing.T) {
		h = godotest.New(t, notes(nil), godotest.Options{})
		want(t, h, request("add", "1", "one"), "1")
		h.Subscribe(t.Context(), key, "notes", 0) // left open
	})
	h.WantError(t.Context(), request("count", "", ""), actor.ErrUnavailable)
}
