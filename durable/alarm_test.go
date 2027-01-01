package durable

import (
	"context"
	"errors"
	"io"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/seal"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

type alarmStore struct {
	*storetest.Memory
	fail        atomic.Bool
	loseCommit  atomic.Bool
	leaderReads atomic.Int32
	staged      chan string
	proceed     chan struct{}
}

func (s *alarmStore) PutIfMatch(ctx context.Context, key string, body []byte, version string) (string, bool, error) {
	v, ok, err := s.Memory.PutIfMatch(ctx, key, body, version)
	if ok && strings.HasSuffix(key, "/leader.json") && s.loseCommit.Swap(false) {
		<-ctx.Done()
		return "", false, store.ErrOutcomeUnknown
	}
	return v, ok, err
}

func (s *alarmStore) Get(ctx context.Context, key string) ([]byte, string, error) {
	if strings.HasSuffix(key, "/leader.json") {
		s.leaderReads.Add(1)
	}
	return s.Memory.Get(ctx, key)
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
	return groupedAlarmFixture(t, handler, -1)
}

func groupedAlarmFixture(t *testing.T, handler actor.AlarmHandler, window time.Duration) *alarmFixture {
	return alarmFixtureOn(t, &alarmStore{Memory: storetest.New(time.Now)}, handler, window)
}

func alarmFixtureOn(t *testing.T, st *alarmStore, handler actor.AlarmHandler, window time.Duration) *alarmFixture {
	t.Helper()
	p, err := start(t.Context(), st, st, "v1/", 15*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	methods := map[string]actor.Method{
		"abort": {Handle: func(_ context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
			turn.Abort()
			return nil, nil
		}},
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
	m, err := actor.NewManager(reg, p, actor.Options{Dir: t.TempDir(), GroupWindow: window})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	key := actor.Key{Namespace: "test", ID: "a/α"}
	k, _ := store.NewActorKey("v1/", key.Namespace, key.ID)
	return &alarmFixture{t, st, p, m, key, k}
}

func TestAlarmApplyDoesNotExpireLeadingGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		entered, proceed := make(chan struct{}), make(chan struct{})
		f := groupedAlarmFixture(t, func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) {
			close(entered)
			<-proceed
			return func(ctx context.Context, _ *actor.Turn) error {
				<-ctx.Done()
				return ctx.Err()
			}, nil
		}, 20*time.Millisecond)
		f.call("set", "one")
		initial := f.hint()
		alarm, read := make(chan error, 1), make(chan error, 1)
		go func() { alarm <- f.m.Cluster(seal.Token{}).TriggerAlarm(ctx, f.key, 0, initial) }()
		<-entered
		go func() {
			_, err := f.m.Invoke(ctx, &actor.Request{Namespace: f.key.Namespace, ActorId: f.key.ID, Method: "get"})
			read <- err
		}()
		synctest.Wait() // read waiting for the group timer
		start := time.Now()
		close(proceed)
		if err := <-read; err != nil || time.Since(start) > 20*time.Millisecond {
			t.Fatal("read blocked by alarm", err)
		}
		if err := <-alarm; err != nil || f.hint() == initial || f.hint() == "" {
			t.Fatal("missing retry", err)
		}
	})
}

func TestAlarmReleaseJoinsReentrantHandler(t *testing.T) {
	for _, method := range []string{"abort", "set"} {
		t.Run(method, func(t *testing.T) {
			checkAlarmRelease(t, method)
		})
	}
}

func checkAlarmRelease(t *testing.T, method string) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		var f *alarmFixture
		canceled, exit := make(chan struct{}), make(chan struct{})
		f = newAlarmFixture(t, func(work context.Context, info actor.AlarmInfo) (actor.AlarmTurn, error) {
			// This nested call itself forces teardown. Waiting for the outer
			// handler before returning its result would deadlock.
			f.data.fail.Store(method == "set") // reject a replacement hint before the CAS
			_, err := f.m.Invoke(context.WithoutCancel(work), &actor.Request{Namespace: info.Key.Namespace, ActorId: info.Key.ID, Method: method, IdempotencyKey: "nested"})
			if !errors.Is(err, actor.ErrUnavailable) || work.Err() != context.Canceled {
				t.Errorf("%s: %v, work: %v", method, err, work.Err())
			}
			close(canceled)
			<-exit
			return nil, work.Err()
		})
		f.call("set", "one")
		hint := f.hint()
		peer, err := start(ctx, f.data, f.data, "v1/", 15*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer peer.Close()
		var deliveries atomic.Int32
		reg := actor.Registry{"test": {Migrations: []string{""}, Alarm: func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) {
			deliveries.Add(1)
			return nil, nil
		}}}
		other, err := actor.NewManager(reg, peer, actor.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		defer other.Close()
		done := make(chan error, 1)
		go func() { done <- f.m.Cluster(seal.Token{}).TriggerAlarm(ctx, f.key, 0, hint) }()
		<-canceled
		synctest.Wait()
		owner, _, _, err := f.p.owner(ctx, f.key)
		if err != nil || owner != f.p.Self().Node {
			t.Error("released during handler cleanup", owner, err)
		}
		if err := other.Cluster(seal.Token{}).TriggerAlarm(ctx, f.key, 0, hint); err == nil || deliveries.Load() != 0 {
			t.Error("overlapping delivery", err)
		}
		close(exit)
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		synctest.Wait()
		owner, _, _, err = f.p.owner(ctx, f.key)
		if err != nil || owner != (NodeID{}) || f.hint() != hint {
			t.Fatal("failed to release for redelivery", owner, err)
		}
		if err := other.Cluster(seal.Token{}).TriggerAlarm(ctx, f.key, 0, hint); err != nil || deliveries.Load() != 1 || f.hint() != "" {
			t.Fatal("failed to redeliver", err)
		}
	})
}

func TestAlarmTurnFailureEvictsAfterRetry(t *testing.T) {
	for _, mode := range []string{"abort", "panic"} {
		t.Run(mode, func(t *testing.T) {
			checkAlarmTurnEviction(t, mode)
		})
	}
}

func checkAlarmTurnEviction(t *testing.T, mode string) {
	synctest.Test(t, func(t *testing.T) {
		entered, proceed := make(chan struct{}), make(chan struct{})
		attempts := 0
		f := newAlarmFixture(t, func(_ context.Context, info actor.AlarmInfo) (actor.AlarmTurn, error) {
			if info.RetryCount != attempts || info.IsRetry != (attempts > 0) {
				t.Errorf("attempt %d: %+v", attempts, info)
			}
			attempts++
			return func(ctx context.Context, turn *actor.Turn) error {
				if _, err := turn.SQL.ExecContext(ctx, "UPDATE state SET n=99"); err != nil {
					t.Error(err)
				}
				entered <- struct{}{}
				<-proceed
				if mode == "panic" {
					panic("transaction failed")
				}
				turn.Abort()
				return nil
			}, nil
		})
		f.call("set", "one")
		for i := range 7 {
			start := time.Now()
			hint := f.hint()
			alarm, read := make(chan error, 1), make(chan error, 1)
			go func() { alarm <- f.m.Cluster(seal.Token{}).TriggerAlarm(t.Context(), f.key, 0, hint) }()
			select {
			case <-entered:
			case err := <-alarm:
				t.Fatal("missing attempt", i, err)
			}
			go func() {
				req := &actor.Request{Namespace: f.key.Namespace, ActorId: f.key.ID, Method: "get"}
				_, err := f.m.Cluster(seal.Token{}).InvokeAt(t.Context(), req, uint64(i+1))
				read <- err
			}()
			synctest.Wait() // the old-epoch read is queued behind the failing turn
			proceed <- struct{}{}
			if err := <-alarm; err != nil {
				t.Fatal("retry publication", err)
			}
			if err := <-read; !errors.Is(err, actor.ErrUnavailable) {
				t.Errorf("queued old-epoch read: %v", err)
			}
			synctest.Wait()
			owner, epoch, _, err := f.p.owner(t.Context(), f.key)
			if err != nil || owner != (NodeID{}) || epoch != uint64(i+1) {
				t.Fatal("aborted incarnation not evicted", owner, epoch, err)
			}
			if i < 6 {
				next, ok := store.ParseHint(f.hint())
				delay := 2 * time.Second << i
				if !ok || int64(next.Millis) != start.Add(delay).UnixMilli() {
					t.Fatal("incorrect abort retry", i)
				}
				time.Sleep(delay)
			}
		}
		if attempts != 7 || f.hint() != "" || f.scan() != 0 || f.call("get", "") != "1" {
			t.Fatal("aborted writes or schedule escaped", attempts)
		}
	})
}

func TestAlarmApplyDeadlineAndLostCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		attempts := 0
		f := newAlarmFixture(t, func(_ context.Context, info actor.AlarmInfo) (actor.AlarmTurn, error) {
			if info.RetryCount != attempts%7 {
				t.Errorf("attempt %d, retry %d", attempts, info.RetryCount)
			}
			attempts++
			return func(ctx context.Context, turn *actor.Turn) error {
				if _, err := turn.SQL.ExecContext(ctx, "UPDATE state SET n=n+10"); err != nil {
					t.Error(err)
				}
				if attempts <= 7 {
					<-ctx.Done()
					return ctx.Err()
				}
				return nil
			}, nil
		})
		f.call("set", "timeout")
		for i := range 7 {
			start := time.Now()
			if f.scan() != 1 || time.Since(start) != 30*time.Second {
				t.Fatal("apply deadline", i)
			}
			time.Sleep(2 * time.Second << i)
		}
		if f.hint() != "" || f.call("get", "") != "1" {
			t.Fatal("deadline retry exhaustion or rollback")
		}
		f.call("set", "lost")
		f.data.loseCommit.Store(true)
		err := f.m.Cluster(seal.Token{}).TriggerAlarm(t.Context(), f.key, 0, f.hint())
		if !errors.Is(err, actor.ErrUnavailable) || f.hint() != "" || f.scan() != 0 || f.call("get", "") != "12" {
			t.Fatal("lost CAS reply mistaken for rollback", err)
		}
	})
}

type alarmObserver struct {
	first  *actor.Frame
	frames []*actor.Frame
}

func (w *alarmObserver) Recv() (*actor.Frame, error) {
	if w.first == nil {
		return nil, io.EOF
	}
	first := w.first
	w.first = nil
	return first, nil
}

func (w *alarmObserver) Send(frame *actor.Frame) error {
	w.frames = append(w.frames, frame)
	return nil
}

func TestAlarmRollbackReclaimsBroadcastBudget(t *testing.T) {
	for _, mode := range []string{"error", "abort", "deadline", "default"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				opts := actor.Options{Dir: t.TempDir(), Admission: actor.AdmissionOptions{MaxBytes: 64 << 10, MaxTotalBytes: 64 << 10}}
				frames := 4
				if mode == "default" {
					opts.Admission.MaxBytes, opts.Admission.MaxTotalBytes = 0, 0
					frames = 512
				}
				attempts := 0
				handler := func(_ context.Context, info actor.AlarmInfo) (actor.AlarmTurn, error) {
					if info.RetryCount != attempts {
						t.Errorf("expected retry %d, got %d", attempts, info.RetryCount)
					}
					attempts++
					return func(ctx context.Context, turn *actor.Turn) error {
						// Fill the budget in 16 KiB reservations. Leave only
						// enough for the internal request, not a retry LTX.
						payload := make([]byte, (16<<10)-257)
						for i := range frames {
							if i == frames-1 {
								payload = payload[:len(payload)-28]
							}
							if _, err := turn.EmitBroadcast(ctx, "", "x", payload); err != nil {
								t.Errorf("event %d: %v", i, err)
								return err
							}
						}
						switch mode {
						case "abort":
							turn.Abort()
						case "deadline":
							<-ctx.Done()
							return ctx.Err()
						}
						return errors.New("discard events")
					}, nil
				}
				f := newAlarmFixture(t, handler)
				f.call("set", "one")
				f.m.Close()
				reg := actor.Registry{"test": {Alarm: handler, Streams: &actor.StreamConfig{}, Migrations: []string{""}}}
				m, err := actor.NewManager(reg, f.p, opts)
				if err != nil {
					t.Fatal(err)
				}
				defer m.Close()
				f.m = m
				for i := range 8 {
					// Reconnect after abort eviction and check cold replay
					// once more after the seventh attempt clears the hint.
					ctx, cancel := context.WithCancel(t.Context())
					w := &alarmObserver{first: &actor.Frame{Namespace: f.key.Namespace, ActorId: f.key.ID, Type: "subscribe"}}
					go m.ServeStream(ctx, w, nil)
					synctest.Wait()
					if len(w.frames) != 1 || w.frames[0].Type != "subscribed" || w.frames[0].HeadSeq != 0 {
						cancel()
						t.Fatal("unexpected replay", i, len(w.frames))
					}
					if i < 7 && f.scan() != 1 {
						t.Error("missing alarm", i)
					}
					synctest.Wait()
					cancel()
					synctest.Wait()
					if len(w.frames) != 1 {
						t.Fatal("rolled back broadcast escaped", i)
					}
					if i < 6 {
						time.Sleep(2 * time.Second << i)
					}
					if i == 6 {
						m.Evict(f.key)
					}
				}
				if attempts != 7 || f.hint() != "" {
					t.Fatal("retry budget not exhausted", attempts)
				}
			})
		})
	}
}

type blockedAlarmRouter struct{ started chan struct{} }

func (r blockedAlarmRouter) OwnsAlarmShard(int) bool         { return true }
func (r blockedAlarmRouter) MembersChanged() <-chan struct{} { return nil }
func (r blockedAlarmRouter) OwnsGC() bool                    { return true }
func (r blockedAlarmRouter) DispatchAlarm(ctx context.Context, _ actor.Key, _ string) error {
	close(r.started)
	<-ctx.Done()
	return ctx.Err()
}

// Alarms of a namespace without an alarm handler must not cost a read, or they delay the
// alarms behind them. Another release may still handle them, so they stay.
func TestAlarmsOfRetiredNamespace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		handler := func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) { return nil, nil }
		f := newAlarmFixture(t, handler)
		f.call("set", "one")
		due := f.hint()
		reads := f.data.leaderReads.Load()
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		f.p.runAlarms(ctx, f.m, actor.Registry{"other": {Alarm: handler}}, nil)
		if f.data.leaderReads.Load() != reads {
			t.Fatal("read an actor without an alarm handler")
		}
		if _, _, err := f.data.Get(t.Context(), due); err != nil {
			t.Fatal("due alarm was dropped", err)
		}
	})
}

func TestAlarmFenceCancelsDispatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		handler := func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) { return nil, nil }
		f := newAlarmFixture(t, handler)
		f.call("set", "one")
		router := blockedAlarmRouter{make(chan struct{})}
		done := make(chan struct{})
		go func() {
			defer close(done)
			f.p.runAlarms(t.Context(), f.m, actor.Registry{"test": {Alarm: handler}}, router)
		}()
		<-router.started
		f.p.lease.cancel()
		<-f.p.Done()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("fenced scanner still running")
		}
	})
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

// scan delivers every due alarm once and returns how many the actor wanted.
func (f *alarmFixture) scan() int {
	f.t.Helper()
	var due []string
	err := f.data.Walk(f.t.Context(), "meta/alarms/", func(item store.ObjectMeta) error {
		if h, ok := store.ParseHint(item.Key); ok && !h.Due().After(time.Now()) {
			due = append(due, item.Key)
		}
		return nil
	})
	if err != nil {
		f.t.Fatal(err)
	}
	n := 0
	names := map[string]string{store.NamespaceHash(f.key.Namespace): f.key.Namespace}
	for _, hint := range due {
		err := f.p.deliverAlarm(f.t.Context(), names, hint, func(ctx context.Context, key actor.Key, hint string) error {
			n++
			return f.m.Cluster(seal.Token{}).TriggerAlarm(ctx, key, 0, hint)
		})
		if err != nil && !errors.Is(err, errAlarmUnsettled) {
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
	go func() { done <- f.m.Cluster(seal.Token{}).TriggerAlarm(ctx, f.key, 0, old) }()
	<-entered
	if err := f.m.Cluster(seal.Token{}).TriggerAlarm(ctx, f.key, 0, old); err != nil || calls.Load() != 1 || f.m.Evict(f.key) {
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

func TestAlarmWriteAheadAndGeneration(t *testing.T) {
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
	_, _, err := f.data.Get(ctx, hint)
	close(f.data.proceed)
	if err != nil {
		t.Fatal("lost in-flight hint", err)
	}
	if err := <-done; err != nil || !f.m.Evict(f.key) {
		t.Fatal(err)
	}
	f.data.staged = nil
	if f.scan() != 1 || calls != 1 {
		t.Fatal("idle alarm")
	}
	f.call("set", "b")
	stale := f.hint()
	gen, err := f.p.Generation(ctx, f.key)
	if err != nil || !f.m.Evict(f.key) || f.p.DeleteAll(ctx, f.key, gen) != nil {
		t.Fatal("delete")
	}
	if err := f.m.Cluster(seal.Token{}).TriggerAlarm(ctx, f.key, 0, stale); err == nil {
		t.Fatal("stale cold trigger")
	}
	m, _, err := f.p.read(ctx, f.k)
	if err != nil || !m.Deleted {
		t.Fatal("trigger resurrected tombstone")
	}
	f.call("set", "b")
	if err := f.m.Cluster(seal.Token{}).TriggerAlarm(ctx, f.key, 0, stale); err != nil || calls != 1 || f.scan() != 1 || calls != 2 {
		t.Fatal("generation fence", err)
	}
}

// run delivers alarms until the returned function is called.
func (f *alarmFixture) run(handler actor.AlarmHandler) (stop func()) {
	ctx, cancel := context.WithCancel(f.t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.p.runAlarms(ctx, f.m, actor.Registry{f.key.Namespace: {Alarm: handler}}, nil)
	}()
	return func() { cancel(); <-done }
}

// A session that another node has displaced does not know newer alarms.
func TestAlarmUnknownToOutdatedSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		handler := func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) { return nil, nil }
		old := newAlarmFixture(t, handler)
		old.call("set", "one")
		old.p.lease.cancel()
		successor := alarmFixtureOn(t, old.data, handler, -1)
		_ = successor.p.lease.eligible(t.Context(), old.p.lease.node) // starts the takeover wait
		time.Sleep(16 * time.Second)
		successor.call("set", "two")
		if s, ok := old.p.active.Load(old.k); !ok || s.(*session).closed {
			t.Fatal("expected an outdated session")
		}
		hint, dispatched := successor.hint(), false
		names := map[string]string{old.k.NamespaceHash(): old.key.Namespace}
		err := old.p.deliverAlarm(t.Context(), names, hint, func(context.Context, actor.Key, string) error {
			dispatched = true
			return nil
		})
		if err != nil || !dispatched {
			t.Error("the newer alarm was not wanted", err)
		}
		if _, _, err := old.data.Get(t.Context(), hint); err != nil {
			t.Error("the newer alarm lost its hint", err)
		}
	})
}

// signal is an alarm handler that reports each alarm on the returned channel.
func signal() (actor.AlarmHandler, chan struct{}) {
	delivered := make(chan struct{}, 1)
	return func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) {
		delivered <- struct{}{}
		return nil, nil
	}, delivered
}

// within fails if the alarm had to wait for a list read.
func within(t *testing.T, limit time.Duration, delivered <-chan struct{}) {
	t.Helper()
	select {
	case <-delivered:
	case <-time.After(limit):
		t.Fatal("not delivered within", limit)
	}
}

// A save with a lost reply may have set the alarm.
func TestAlarmOfUnconfirmedSave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		handler, delivered := signal()
		f := newAlarmFixture(t, handler)
		defer f.run(handler)()
		synctest.Wait()
		f.data.loseCommit.Store(true)
		_, _ = f.m.Invoke(t.Context(), &actor.Request{Namespace: f.key.Namespace, ActorId: f.key.ID, Method: "set", IdempotencyKey: "one"})
		within(t, 10*time.Second, delivered)
	})
}

// With too many alarms, the lists are read again soon, not only after five minutes.
func TestAlarmListedWhileTimersAreFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newAlarmFixture(t, nil)
		hint := func(wait time.Duration) string {
			return f.k.Hint(uint64(time.Now().Add(wait).UnixMilli()), store.NewID(), store.NewID())
		}
		listed := hint(20 * time.Second)
		if _, _, err := f.data.PutIfAbsent(t.Context(), listed, []byte("x")); err != nil {
			t.Fatal(err)
		}
		var delivered atomic.Bool
		names := map[string]string{f.k.NamespaceHash(): f.key.Namespace}
		f.p.alarms.start(names, func(h string) error {
			if h == listed {
				delivered.Store(true)
			}
			return nil
		})
		defer f.p.alarms.stop()
		for range maxAlarmTimers {
			f.p.alarms.set(hint(10 * time.Second))
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			f.p.readShards(ctx, nil, func(ctx context.Context, shard int) error { return f.p.scanAlarms(ctx, shard, names) })
		}()
		defer func() { cancel(); <-done }()
		time.Sleep(21 * time.Second)
		if !delivered.Load() {
			t.Fatal("late")
		}
	})
}

// The hint of a save that a crash cut off may still be needed, so it stays. But it must not
// cost requests every few seconds for ever.
func TestAlarmOfCutOffSave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		handler, _ := signal()
		f := newAlarmFixture(t, handler)
		f.call("cancel", "one")
		m, _, err := f.p.read(t.Context(), f.k)
		if err != nil {
			t.Fatal(err)
		}
		hint := f.k.Hint(uint64(time.Now().UnixMilli()), m.Generation, store.NewID())
		if _, _, err := f.data.PutIfAbsent(t.Context(), hint, []byte(m.Transition.String())); err != nil {
			t.Fatal(err)
		}
		defer f.run(handler)()
		time.Sleep(10 * time.Minute)
		reads := f.data.leaderReads.Load()
		time.Sleep(30 * time.Minute)
		if reads = f.data.leaderReads.Load() - reads; reads > 7 {
			t.Fatalf("%d reads in half an hour", reads)
		}
		if _, _, err := f.data.Get(t.Context(), hint); err != nil {
			t.Fatal("hint deleted", err)
		}
	})
}

func TestHintOfReplacedAlarmIsDeleted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newAlarmFixture(t, func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) { return nil, nil })
		f.p.runMaintenance(1) // deletes them
		f.call("set", "one")
		f.call("cancel", "two")
		time.Sleep(time.Second)
		if left := keys(t, f.data, "meta/alarms/"); len(left) != 0 {
			t.Fatal(left)
		}
	})
}

// Another node may have set the alarm after this one read the lists.
func TestAlarmAfterTakeover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		handler, delivered := signal()
		first := newAlarmFixture(t, handler)
		second := alarmFixtureOn(t, first.data, handler, -1)
		defer second.run(handler)()
		synctest.Wait()
		first.call("set", "one")
		if !first.m.Evict(first.key) {
			t.Fatal("not evicted")
		}
		synctest.Wait()
		second.call("get", "")
		within(t, time.Second, delivered)
	})
}

// An alarm can fall due while the previous one of the same actor is still running.
func TestAlarmDueDuringDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var f *alarmFixture
		calls, second := 0, make(chan struct{})
		handler := func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) {
			if calls++; calls == 1 {
				f.call("set", "two")
				time.Sleep(alarmRetryDelay / 10)
			} else {
				close(second)
			}
			return nil, nil
		}
		f = newAlarmFixture(t, handler)
		defer f.run(handler)()
		synctest.Wait()
		f.call("set", "one")
		within(t, time.Second, second)
	})
}

// The clock of the node that calls may be ahead. Without an error, it would forget the
// alarm.
func TestAlarmTriggeredTooEarly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newAlarmFixture(t, func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) {
			return func(ctx context.Context, turn *actor.Turn) error {
				return turn.SetAlarm(ctx, time.Now().Add(time.Second))
			}, nil
		})
		f.call("set", "one")
		f.scan()
		if err := f.m.Cluster(seal.Token{}).TriggerAlarm(t.Context(), f.key, 0, f.hint()); err == nil {
			t.Fatal("accepted an alarm that is not due")
		}
	})
}
