package durable

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

type alarmStore struct {
	*storetest.Memory
	fail    atomic.Bool
	staged  chan string
	proceed chan struct{}
}

func (s *alarmStore) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	if !strings.HasPrefix(key, "meta/alarms/") {
		return s.Memory.PutIfAbsent(ctx, key, body)
	}
	if s.fail.Load() {
		return "", false, errors.New("hint rejected")
	}
	v, ok, err := s.Memory.PutIfAbsent(ctx, key, body)
	if s.staged != nil {
		s.staged <- key
		<-s.proceed
	}
	return v, ok, err
}

type alarmFixture struct {
	t    *testing.T
	data *alarmStore
	p    *Publisher
	m    *actor.Manager
	key  actor.Key
	k    store.ActorKey
}

func newAlarmFixture(t *testing.T, handler actor.AlarmHandler) *alarmFixture {
	t.Helper()
	st := &alarmStore{Memory: storetest.New(time.Now)}
	p, err := start(t.Context(), st, st, "v1/", 15*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	methods := map[string]actor.Method{
		"set": {Handle: func(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
			if _, err := turn.SQL.ExecContext(ctx, "UPDATE state SET n=n+1"); err != nil {
				return nil, err
			}
			return nil, turn.SetAlarm(ctx, time.Now())
		}},
		"cancel": {Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
			return nil, turn.DeleteAlarm(ctx)
		}},
		"get": {ReadOnly: true, Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
			var n int
			err := turn.SQL.QueryRowContext(ctx, "SELECT n FROM state").Scan(&n)
			return &actor.Response{Payload: []byte(strconv.Itoa(n))}, err
		}},
	}
	reg := actor.Registry{"test": {Methods: methods, Alarm: handler, Migrations: []string{"CREATE TABLE state(n); INSERT INTO state VALUES(0)"}}}
	m, err := actor.NewManager(reg, p, actor.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	key := actor.Key{Namespace: "test", ID: "a/α"}
	k, _ := store.NewActorKey("v1/", key.Namespace, key.ID)
	return &alarmFixture{t, st, p, m, key, k}
}

func (f *alarmFixture) call(method, id string) string {
	f.t.Helper()
	res, err := f.m.Invoke(f.t.Context(), &actor.Request{Namespace: f.key.Namespace, ActorId: f.key.ID, Method: method, IdempotencyKey: id})
	if err != nil {
		f.t.Fatal(err)
	}
	return string(res.Payload)
}

func (f *alarmFixture) hint() string {
	f.t.Helper()
	m, _, err := f.p.read(f.t.Context(), f.k)
	if err != nil {
		f.t.Fatal(err)
	}
	return m.Latest.Head.Alarm
}

func (f *alarmFixture) scan() int {
	f.t.Helper()
	n := 0
	for shard := range 16 {
		err := f.p.scanAlarms(f.t.Context(), shard, time.Now(), func(h store.AlarmHint, hint string) error {
			n++
			return f.m.TriggerAlarm(f.t.Context(), f.key, 0, hint)
		})
		if err != nil {
			f.t.Fatal(err)
		}
	}
	return n
}

func TestAlarmRetryBoundAndRollback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		f := newAlarmFixture(t, func(ctx context.Context, info actor.AlarmInfo) (actor.AlarmTurn, error) {
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) > 15*time.Minute || info.RetryCount != calls || info.IsRetry != (calls > 0) {
				t.Errorf("attempt %d deadline %s: %+v", calls, deadline, info)
			}
			calls++
			return func(ctx context.Context, turn *actor.Turn) error {
				if _, err := turn.SQL.ExecContext(ctx, "UPDATE state SET n=99"); err != nil {
					t.Error(err)
				}
				if err := turn.SetAlarm(ctx, time.Now()); err != nil {
					t.Error(err)
				}
				return errors.New("reject")
			}, nil
		})
		f.call("set", "once")
		for _, delay := range []int{2, 4, 8, 16, 32, 64} {
			if f.scan() != 1 || !f.m.Evict(f.key) {
				t.Fatal("expected one due alarm")
			}
			time.Sleep(time.Duration(delay)*time.Second - time.Millisecond)
			if f.scan() != 0 {
				t.Fatal("early retry", delay)
			}
			time.Sleep(time.Millisecond)
		}
		if f.scan() != 1 || f.hint() != "" || calls != 7 || f.call("get", "") != "1" {
			t.Fatal("retry limit or rollback", calls)
		}
	})
}

func TestAlarmSingleFlightAndReplacement(t *testing.T) {
	ctx := t.Context()
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	f := newAlarmFixture(t, func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
		return func(ctx context.Context, turn *actor.Turn) error {
			_, err := turn.SQL.ExecContext(ctx, "UPDATE state SET n=n+10")
			return err
		}, nil
	})
	f.call("set", "a")
	old := f.hint()
	done := make(chan error, 1)
	go func() { done <- f.m.TriggerAlarm(ctx, f.key, 0, old) }()
	<-entered
	if err := f.m.TriggerAlarm(ctx, f.key, 0, old); err != nil || calls.Load() != 1 || f.m.Evict(f.key) {
		t.Fatal("duplicate", err)
	}
	f.call("set", "b")
	close(release)
	if err := <-done; err != nil || f.call("get", "") != "2" || f.hint() == old {
		t.Fatal("superseded alarm", err)
	}
	if f.scan() != 1 || f.call("get", "") != "12" || f.scan() != 0 {
		t.Fatal("replacement lost")
	}
	f.call("set", "c")
	f.call("cancel", "d")
	if f.scan() != 0 || calls.Load() != 2 {
		t.Fatal("cancellation")
	}
}

func TestAlarmTimeoutAndHandlerReschedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		calls := 0
		f := newAlarmFixture(t, func(ctx context.Context, info actor.AlarmInfo) (actor.AlarmTurn, error) {
			calls++
			switch calls {
			case 1:
				<-ctx.Done()
				return nil, ctx.Err()
			case 2:
				if !info.IsRetry || info.RetryCount != 1 {
					t.Error("missing retry")
				}
				return func(ctx context.Context, turn *actor.Turn) error {
					return turn.SetAlarm(ctx, time.Now().Add(time.Second))
				}, nil
			default:
				if info.IsRetry {
					t.Error("new alarm inherited retries")
				}
				return nil, nil
			}
		})
		f.call("set", "initial")
		if f.scan() != 1 || time.Since(start) != 15*time.Minute {
			t.Fatal("wrong timeout", time.Since(start))
		}
		time.Sleep(2 * time.Second)
		if f.scan() != 1 || f.scan() != 0 {
			t.Fatal("reschedule")
		}
		time.Sleep(time.Second)
		if f.scan() != 1 || calls != 3 || f.hint() != "" {
			t.Fatal("follow-up lost")
		}
	})
}

func TestAlarmWriteAheadRepairAndGeneration(t *testing.T) {
	ctx := t.Context()
	calls := 0
	f := newAlarmFixture(t, func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) {
		calls++
		return nil, nil
	})
	f.data.fail.Store(true)
	req := &actor.Request{Namespace: f.key.Namespace, ActorId: f.key.ID, Method: "set", IdempotencyKey: "a"}
	if _, err := f.m.Invoke(ctx, req); err == nil || f.call("get", "") != "0" {
		t.Fatal("published without hint")
	}
	f.data.fail.Store(false)
	f.data.staged, f.data.proceed = make(chan string), make(chan struct{})
	done := make(chan error, 1)
	go func() { _, err := f.m.Invoke(ctx, req); done <- err }()
	hint := <-f.data.staged
	if f.scan() != 0 {
		t.Fatal("uncommitted alarm")
	}
	if _, _, err := f.data.Get(ctx, hint); err != nil {
		t.Fatal("lost in-flight hint", err)
	}
	close(f.data.proceed)
	if err := <-done; err != nil || !f.m.Evict(f.key) {
		t.Fatal(err)
	}
	f.data.staged = nil
	if err := f.data.DeleteImmutable(ctx, hint); err != nil {
		t.Fatal(err)
	}
	if f.scan() != 0 || f.p.RepairAlarms(ctx) != nil || f.scan() != 1 || calls != 1 {
		t.Fatal("idle repair")
	}
	f.call("set", "b")
	stale := f.hint()
	gen, err := f.p.Generation(ctx, f.key)
	if err != nil || !f.m.Evict(f.key) || f.p.DeleteAll(ctx, f.key, gen) != nil {
		t.Fatal("delete")
	}
	if err := f.m.TriggerAlarm(ctx, f.key, 0, stale); err == nil {
		t.Fatal("stale cold trigger")
	}
	m, _, err := f.p.read(ctx, f.k)
	if err != nil || !m.Deleted {
		t.Fatal("trigger resurrected tombstone")
	}
	f.call("set", "b")
	if err := f.m.TriggerAlarm(ctx, f.key, 0, stale); err != nil || calls != 1 || f.scan() != 1 || calls != 2 {
		t.Fatal("generation fence", err)
	}
}
