package durable

import (
	"context"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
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
	fail          atomic.Bool
	loseCommit    atomic.Bool
	leaderReads   atomic.Int32
	repairStarted chan struct{}
	staged        chan string
	proceed       chan struct{}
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

func (s *alarmStore) Walk(ctx context.Context, prefix string, visit func(store.ObjectMeta) error) error {
	if s.repairStarted != nil && strings.HasPrefix(prefix, "meta/do/") {
		close(s.repairStarted)
		<-ctx.Done()
		return ctx.Err()
	}
	return s.Memory.Walk(ctx, prefix, visit)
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
	t.Helper()
	st := &alarmStore{Memory: storetest.New(time.Now)}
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

func (r blockedAlarmRouter) OwnsAlarmShard(int) bool { return true }
func (r blockedAlarmRouter) OwnsGC() bool            { return true }
func (r blockedAlarmRouter) DispatchAlarm(ctx context.Context, _ actor.Key, _ string) error {
	close(r.started)
	<-ctx.Done()
	return ctx.Err()
}

func TestLegacyAlarmArrivingAfterEmptyScan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		handler := func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) { return nil, nil }
		old := newAlarmFixture(t, handler)
		old.key.ID = "other"
		old.k, _ = store.NewActorKey("v1/", old.key.Namespace, old.key.ID)
		p := node(t, old.data, 15*time.Second)
		p.alarmShards = 1
		router := blockedAlarmRouter{make(chan struct{})}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go p.runAlarms(ctx, old.m, actor.Registry{"test": {Alarm: handler}}, router)
		synctest.Wait()
		old.call("set", "one")
		if strings.HasPrefix(old.hint(), store.AlarmShardPrefix(0)) {
			t.Fatal("expected a legacy shard")
		}
		select {
		case <-router.started:
		case <-time.After(time.Minute):
			t.Fatal("late legacy alarm was never dispatched")
		}
	})
}

type legacyStore struct {
	*storetest.Memory
	fail  atomic.Bool
	begin time.Time
	mu    sync.Mutex
	scans []time.Duration // distinct times at which shard 15 was listed
}

func (s *legacyStore) Walk(ctx context.Context, prefix string, visit func(store.ObjectMeta) error) error {
	if prefix == store.AlarmShardPrefix(15) {
		s.mu.Lock()
		if at := time.Since(s.begin); len(s.scans) == 0 || s.scans[len(s.scans)-1] != at {
			s.scans = append(s.scans, at)
		}
		s.mu.Unlock()
		if s.fail.Load() {
			return errors.New("list failed")
		}
	}
	return s.Memory.Walk(ctx, prefix, visit)
}

// legacyRouter owns only shard 15, and only while owned is set.
type legacyRouter struct{ owned atomic.Bool }

func (r *legacyRouter) OwnsAlarmShard(shard int) bool { return shard == 15 && r.owned.Load() }
func (*legacyRouter) OwnsGC() bool                    { return false }
func (*legacyRouter) DispatchAlarm(context.Context, actor.Key, string) error {
	return nil
}

func TestLegacyShardScanBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := &legacyStore{Memory: storetest.New(time.Now), begin: time.Now()}
		p := node(t, st, 15*time.Second)
		p.alarmShards = 15
		router := &legacyRouter{}
		router.owned.Store(true)
		handler := func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) { return nil, nil }
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go p.runAlarms(ctx, nil, actor.Registry{"test": {Alarm: handler}}, router)
		// until runs to a time between two ticks and checks the scans so far.
		until := func(at time.Duration, want ...int) {
			t.Helper()
			time.Sleep(at*time.Second + time.Second - time.Since(st.begin))
			synctest.Wait()
			st.mu.Lock()
			defer st.mu.Unlock()
			var got []int
			for _, scan := range st.scans {
				got = append(got, int(scan/time.Second))
			}
			st.scans = nil
			if !slices.Equal(got, want) {
				t.Fatalf("until %ds: scanned at %v, want %v", at, got, want)
			}
		}
		until(2750, 0, 15, 45, 105, 225, 465, 945, 1845, 2745)

		// A hint that is not due yet keeps the shard polled.
		k, err := store.NewActorKey("v1/", "test", "late")
		if err != nil {
			t.Fatal(err)
		}
		hint := k.HintSharded(uint64(time.Now().Add(24*time.Hour).UnixMilli()), store.NewID(), store.NewID(), store.MaxAlarmShards)
		hint = store.AlarmShardPrefix(15) + strings.SplitN(hint, "/", 4)[3]
		if _, _, err := st.PutIfAbsent(t.Context(), hint, []byte("guard")); err != nil {
			t.Fatal(err)
		}
		until(3655, 3645, 3650, 3655)
		if err := st.DeleteImmutable(t.Context(), hint); err != nil {
			t.Fatal(err)
		}
		until(3705, 3660, 3675, 3705)

		st.fail.Store(true)
		until(3775, 3765, 3770, 3775)
		st.fail.Store(false)
		until(3825, 3780, 3795, 3825)

		// Gaining the shard does not wait for the backoff it had when it lost it.
		router.owned.Store(false)
		until(3830)
		router.owned.Store(true)
		until(3880, 3835, 3850, 3880)
	})
}

// Hints of a namespace that no longer handles alarms must not cost the scan a read,
// or they delay the alarms behind them. Repair removes the outdated ones.
func TestAlarmsOfRetiredNamespace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newAlarmFixture(t, func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) { return nil, nil })
		f.call("set", "one")
		outdated := f.hint()
		f.call("set", "two")
		due := f.hint()
		f.p.alarmNamespaces.Store(&map[string]bool{store.NamespaceHash("other"): true})

		reads := f.data.leaderReads.Load()
		if f.scan() != 0 || f.data.leaderReads.Load() != reads {
			t.Fatal("scan read or visited an alarm without a handler")
		}
		if err := f.p.repairAlarms(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, _, err := f.data.Get(t.Context(), outdated); !errors.Is(err, store.ErrNotFound) {
			t.Fatal("outdated hint is left", err)
		}
		if _, _, err := f.data.Get(t.Context(), due); err != nil {
			t.Fatal("due alarm was dropped", err)
		}
	})
}

type repairStore struct {
	*storetest.Memory
	fail   atomic.Bool
	begin  time.Time
	slow   time.Duration
	passes chan time.Duration
}

func (s *repairStore) Walk(ctx context.Context, prefix string, visit func(store.ObjectMeta) error) error {
	if strings.HasPrefix(prefix, "meta/do/") {
		s.passes <- time.Since(s.begin)
		select {
		case <-ctx.Done():
		case <-time.After(s.slow):
		}
		if s.fail.Load() {
			return errors.New("list failed")
		}
	}
	return s.Memory.Walk(ctx, prefix, visit)
}

// repairRouter owns only shard 0, and only while owned is set.
type repairRouter struct{ legacyRouter }

func (r *repairRouter) OwnsAlarmShard(shard int) bool { return shard == 0 && r.owned.Load() }

func TestAlarmRepairSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st := &repairStore{Memory: storetest.New(time.Now), begin: time.Now(), passes: make(chan time.Duration, 100)}
		p := node(t, st, 15*time.Second)
		router := &repairRouter{}
		handler := func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) { return nil, nil }
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go p.runAlarms(ctx, nil, actor.Registry{"test": {Alarm: handler}}, router)
		until := func(hour float64, want ...float64) {
			t.Helper()
			time.Sleep(time.Duration(hour*float64(time.Hour)) - time.Since(st.begin))
			var got []float64
			for len(st.passes) > 0 {
				got = append(got, (<-st.passes).Hours())
			}
			if !slices.Equal(got, want) {
				t.Fatalf("until %vh: passes at %v, want %v", hour, got, want)
			}
		}
		until(1.5)
		router.owned.Store(true) // gained between two checks
		until(25.5, 2)
		st.fail.Store(true)
		until(27.5, 26, 27)
		st.fail.Store(false)
		until(60, 28, 52)
	})
	// Neither an interval that does not divide evenly into checks nor a pass that is
	// longer than some of them delays the next pass.
	synctest.Test(t, func(t *testing.T) {
		st := &repairStore{Memory: storetest.New(time.Now), begin: time.Now(), passes: make(chan time.Duration, 100), slow: 8_000 * time.Second}
		p := node(t, st, 15*time.Second)
		p.alarmRepairInterval = 10_000 * time.Second
		handler := func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) { return nil, nil }
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go p.runAlarms(ctx, nil, actor.Registry{"test": {Alarm: handler}}, nil)
		time.Sleep(10_001 * time.Second)
		if len(st.passes) != 2 {
			t.Fatalf("%d passes, want one at the start and one after the interval", len(st.passes))
		}
	})
}

func TestAlarmFenceCancelsWalkAndDispatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		handler := func(context.Context, actor.AlarmInfo) (actor.AlarmTurn, error) { return nil, nil }
		f := newAlarmFixture(t, handler)
		f.call("set", "one")
		f.data.repairStarted = make(chan struct{})
		router := blockedAlarmRouter{make(chan struct{})}
		done := make(chan struct{})
		go func() {
			defer close(done)
			f.p.runAlarms(t.Context(), f.m, actor.Registry{"test": {Alarm: handler}}, router)
		}()
		<-router.started
		<-f.data.repairStarted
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

func (f *alarmFixture) scan() int {
	f.t.Helper()
	n := 0
	for shard := range 16 {
		err := f.p.scanAlarms(f.t.Context(), shard, time.Now(), true, func(h store.AlarmHint, hint string) error {
			n++
			return f.m.Cluster(seal.Token{}).TriggerAlarm(f.t.Context(), f.key, 0, hint)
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
	if f.scan() != 0 || f.p.repairAlarms(ctx) != nil || f.scan() != 1 || calls != 1 {
		t.Fatal("idle repair")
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
