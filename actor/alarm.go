package actor

import (
	"cmp"
	"context"
	"errors"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/store"
)

// AlarmInfo describes a due alarm and its retry state.
type AlarmInfo struct {
	Key        Key
	At         time.Time
	RetryCount int
	IsRetry    bool
}

// AlarmHandler runs outside SQLite, after a strong read. It may do
// idempotent I/O and return a short transaction to apply its result. Both
// callbacks must honor cancellation; either may run again after a crash.
type AlarmHandler func(context.Context, AlarmInfo) (AlarmTurn, error)

// AlarmTurn is the short transaction returned by an AlarmHandler.
type AlarmTurn func(context.Context, *Turn) error

type alarmState struct {
	actor    *instance
	head     *Head
	readOnly bool
}

type alarmWork struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// Join only the external callback. It may reenter this actor even with
// a detached context, so reject queued calls before waiting for it.
func (a *instance) stopAlarm(failure error) {
	a.m.mu.Lock()
	a.drain()
	work := a.alarmWork
	a.m.mu.Unlock()
	if work != nil {
		work.cancel()
		for c := range a.calls {
			a.reply(c, result{err: failure})
		}
		<-work.done
	}
}

func (a *instance) runAlarm(ctx context.Context, cancel context.CancelFunc, info AlarmInfo) (apply AlarmTurn, err error) {
	a.m.mu.Lock()
	if a.closed || ctx.Err() != nil {
		a.m.mu.Unlock()
		return nil, ErrMoved
	}
	work := &alarmWork{cancel: cancel, done: make(chan struct{})}
	a.alarmWork = work
	a.m.mu.Unlock()
	defer func() {
		a.m.mu.Lock()
		a.alarmWork = nil
		close(work.done)
		a.m.mu.Unlock()
	}()
	a.m.tel.AlarmLag.Observe(time.Since(info.At).Seconds())
	err = a.m.runCallback(ctx, a.key, "alarm handler panicked", func(ctx context.Context) error {
		var e error
		apply, e = a.def.Alarm(ctx, info)
		return cmp.Or(e, ctx.Err())
	})
	if err != nil {
		a.m.logAlarmError(ctx, "alarm handler failed", a.key, err)
	}
	return apply, err
}

// SetAlarm replaces the actor's one alarm and resets the retry counter.
func (t *Turn) SetAlarm(ctx context.Context, at time.Time) error {
	return t.schedule(ctx, at, 0)
}

func (t *Turn) schedule(ctx context.Context, at time.Time, retries int) error {
	if t.alarm == nil || t.alarm.readOnly || at.UnixMilli() < 0 {
		return ErrInvalid
	}
	a := t.alarm.actor
	k, err := store.NewActorKey(a.m.opts.BucketPrefix, a.key.Namespace, a.key.ID)
	if err != nil {
		return err
	}
	hint := k.Hint(uint64(at.UnixMilli()), a.generation, store.NewID())
	if _, err := t.SQL.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS _do_meta (
		id INTEGER PRIMARY KEY CHECK(id=1), alarm_at_ms INTEGER NOT NULL,
		retry_count INTEGER NOT NULL, indexed_hint_key TEXT NOT NULL)`); err != nil {
		return err
	}
	_, err = t.SQL.ExecContext(ctx, "INSERT OR REPLACE INTO _do_meta VALUES (1,?,?,?)", at.UnixMilli(), retries, hint)
	if err == nil {
		t.alarm.head.Alarm = hint
	}
	return err
}

// Alarm returns when the alarm is due, or the zero time when none is scheduled.
func (t *Turn) Alarm(ctx context.Context) (time.Time, error) {
	info, err := t.alarmInfo(ctx)
	return info.At, err
}

func (t *Turn) alarmInfo(ctx context.Context) (AlarmInfo, error) {
	if t.alarm == nil {
		return AlarmInfo{}, ErrInvalid
	}
	if t.alarm.head.Alarm == "" {
		return AlarmInfo{}, nil
	}
	var ms int64
	var retries int
	err := t.SQL.QueryRowContext(ctx, `SELECT alarm_at_ms, retry_count FROM _do_meta
		WHERE id=1 AND indexed_hint_key=?`, t.alarm.head.Alarm).Scan(&ms, &retries)
	if err != nil || retries < 0 || retries > 6 {
		return AlarmInfo{}, ErrUnavailable
	}
	return AlarmInfo{t.alarm.actor.key, time.UnixMilli(ms), retries, retries > 0}, nil
}

// DeleteAlarm removes the actor's pending alarm inside the turn.
func (t *Turn) DeleteAlarm(ctx context.Context) error {
	if t.alarm == nil || t.alarm.readOnly {
		return ErrInvalid
	}
	if t.alarm.head.Alarm == "" {
		return nil
	}
	_, err := t.SQL.ExecContext(ctx, `DELETE FROM _do_meta WHERE id=1`)
	if err == nil {
		t.alarm.head.Alarm = ""
	}
	return err
}

var (
	errStaleAlarm   = errors.New("superseded alarm")
	errAlarmRunning = errors.New("alarm is already being delivered")
	errAlarmHandler = errors.New("alarm handler failed")
	errAlarmAbort   = errors.New("alarm handler aborted")
)

// Recover inside the SQLite transaction so a panic rolls back and takes
// the same retry-then-evict path as Turn.Abort, not an ordinary error.
func (apply AlarmTurn) run(ctx context.Context, t *Turn) (err error) {
	a := t.alarm.actor
	defer func() {
		if v := recover(); v != nil {
			if !t.aborted {
				logPanic(a.m.tel.Log(), "alarm turn panicked", v, "namespace", a.key.Namespace, "actor", a.key.ID)
			}
			err = errAlarmAbort
		}
	}()
	if apply != nil {
		err = apply(ctx, t)
	}
	if err = cmp.Or(err, ctx.Err()); err != nil {
		a.m.logAlarmError(ctx, "alarm turn failed", a.key, err)
		return errAlarmHandler
	}
	return nil
}

// Run only as a separate mutation, fenced by the original hint.
func retryAlarm(ctx context.Context, t *Turn, _ *Request) (*Response, error) {
	info, err := t.alarmInfo(ctx)
	if err != nil {
		return nil, err
	}
	event := "retry"
	if info.RetryCount == 6 {
		event = "exhausted"
		err = t.DeleteAlarm(ctx)
	} else {
		err = t.schedule(ctx, time.Now().Add(2*time.Second<<info.RetryCount), info.RetryCount+1)
	}
	a := t.alarm.actor
	t.AfterCommit(func(context.Context) error {
		a.m.tel.Alarms.WithLabelValues(event).Inc()
		if event == "exhausted" {
			a.m.tel.Log().Error("alarm dropped after its last retry", "namespace", a.key.Namespace, "actor", a.key.ID)
		}
		return nil
	})
	return nil, err
}

// alarmFlight is one delivery. An actor has at most one at a time.
type alarmFlight struct {
	hint string
	done chan struct{}
}

// alarmTurnaround is how long a delivery waits for the previous one of the same actor.
// When a handler sets its next alarm to now, that alarm is due before the handler's
// own delivery has ended.
const alarmTurnaround = time.Second

// startAlarm admits a delivery. The caller must call the returned function at its end.
func (m *Manager) startAlarm(ctx context.Context, key Key, hint string) (func(), error) {
	timeout := time.NewTimer(alarmTurnaround)
	defer timeout.Stop()
	for {
		m.mu.Lock()
		running := m.alarms[key]
		if running == nil {
			defer m.mu.Unlock()
			if m.closed || len(m.alarms) >= m.opts.Cache.MaxActors {
				return nil, ErrOverloaded
			}
			flight := &alarmFlight{hint: hint, done: make(chan struct{})}
			m.alarms[key] = flight
			m.wg.Add(1)
			return func() {
				m.mu.Lock()
				delete(m.alarms, key)
				m.mu.Unlock()
				close(flight.done)
				m.wg.Done()
			}, nil
		}
		m.mu.Unlock()
		if running.hint == hint {
			return nil, errAlarmRunning
		}
		select {
		case <-running.done:
		case <-timeout.C:
			return nil, ErrOverloaded
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// triggerAlarm is a trusted control-plane operation. Admission pins the
// epoch, and the final turn checks the schedule again after external I/O.
func (m *Manager) triggerAlarm(parent context.Context, key Key, epoch uint64, hint string) (err error) {
	handler := m.registry[key.Namespace].Alarm
	h, ok := store.ParseHint(hint)
	if !ok || handler == nil || h.NamespaceHash != store.NamespaceHash(key.Namespace) || h.ID != key.ID {
		return ErrInvalid
	}
	finished, err := m.startAlarm(parent, key, hint)
	if errors.Is(err, errAlarmRunning) {
		return nil
	}
	if err != nil {
		return err
	}
	defer finished()

	parent, finish := m.tel.Start(parent, "alarm")
	defer func() { finish(err) }()
	ctx, cancel := context.WithTimeout(parent, 15*time.Minute)
	defer cancel()
	go func() {
		select {
		case <-m.fenced:
		case <-m.stop:
		case <-ctx.Done():
		}
		cancel()
	}()
	req := &Request{Namespace: key.Namespace, ActorId: key.ID}
	var info AlarmInfo
	var owner *instance
	// This read previews pending migrations: if a script fails, the handler must
	// not repeat external work that cannot commit.
	read := Method{ReadOnly: true, alarmHint: hint, Handle: func(ctx context.Context, t *Turn, _ *Request) (*Response, error) {
		if t.alarm == nil || t.alarm.head.Alarm != hint {
			return nil, errStaleAlarm
		}
		owner = t.alarm.actor
		var e error
		info, e = t.alarmInfo(ctx)
		return nil, e
	}}
	_, err = m.invoke(ctx, key, req, read, epoch, nil)
	if errors.Is(err, errStaleAlarm) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.At.After(time.Now()) {
		return ErrUnavailable // the caller's clock is ahead, so it must try again
	}
	if info.At.UnixMilli() != int64(h.Millis) {
		return ErrUnavailable
	}
	apply, err := owner.runAlarm(ctx, cancel, info)
	if errors.Is(ctx.Err(), context.Canceled) {
		return ctx.Err()
	}
	commit := Method{alarmHint: hint, Handle: retryAlarm}
	if err == nil && ctx.Err() == nil {
		deadline, _ := ctx.Deadline()
		commit.Handle = func(turnCtx context.Context, t *Turn, _ *Request) (*Response, error) {
			ctx, stop := context.WithDeadline(turnCtx, deadline)
			defer stop()
			if err := ctx.Err(); err != nil {
				m.logAlarmError(ctx, "alarm turn failed", key, err)
				return nil, errAlarmHandler
			}
			if e := t.DeleteAlarm(ctx); e != nil {
				return nil, e
			}
			return nil, apply.run(ctx, t)
		}
	}
	// Bound application by the alarm deadline, but wait for publication
	// on the caller's context. Unknown outcomes never consume a retry.
	c := &call{ctx: parent, method: commit}
	_, err = m.runCall(key, req, c, owner.epoch)
	if err != nil && c.unsaved.Load() {
		// Nothing was published. The failure may have evicted the actor, so
		// accept a new epoch: the exact hint still fences the schedule. Without
		// this record the external work repeats, so outwait a slow restore, but
		// not a record that fails by itself, such as on an oversized migration.
		commit.Handle = retryAlarm
		for pause := time.Second; ; pause *= 2 {
			c = &call{ctx: parent, method: commit}
			_, err = m.runCall(key, req, c, 0)
			if !errors.Is(err, ErrOverloaded) || c.unsaved.Load() || ctx.Err() != nil {
				break
			}
			select {
			case <-time.After(pause):
			case <-ctx.Done():
			}
		}
	}
	if errors.Is(err, errStaleAlarm) {
		return nil
	}
	return err
}
