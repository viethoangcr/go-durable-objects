package actor

import (
	"bytes"
	"context"
	"errors"
	"os"
	"slices"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/sqlite"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
)

type delivery struct {
	call *call
	result
}

// Each batch is owned by the turn loop until handed to the one publication
// goroutine. The next batch may speculate against its unacknowledged state.
type batch struct {
	base, next    Head
	deadline      time.Time
	firstDirtyAt  time.Time
	files         [][]byte
	dataBytes     int
	retainedBytes int
	results       []delivery
	leaseBounded  bool
	release       bool
	provisional   bool
}

func (b *batch) publish(ctx context.Context, tel *telemetry.Telemetry, s Session, caps sessionCaps) (err error) {
	name := "publish"
	if len(b.files) == 0 {
		name = "validate"
	}
	if len(b.results) > 0 {
		ctx = trace.ContextWithSpanContext(ctx, trace.SpanContextFromContext(b.results[0].call.ctx))
	}
	ctx, done := tel.Start(ctx, name)
	defer func() { done(err) }()
	ctx, cancel := context.WithDeadline(ctx, b.deadline)
	defer cancel()
	if len(b.files) == 0 {
		if caps.local != nil && b.leaseBounded {
			return caps.local.ValidateLocal(b.base)
		}
		return s.Validate(ctx, b.base)
	}
	var payload []byte
	if len(b.files) == 1 {
		payload = b.files[0]
	} else {
		var data bytes.Buffer
		if err := ltxlog.Compact(ctx, &data, b.files); err != nil {
			return err
		}
		payload = data.Bytes()
	}
	if b.release && caps.final != nil {
		return caps.final.PublishAndRelease(ctx, b.base, b.next, payload)
	}
	return s.Publish(ctx, b.base, b.next, payload)
}

// turnLoop is the state of one activation's loop. Only the loop goroutine reads
// or writes it; a publication goroutine gets the batch it owns.
type turnLoop struct {
	a       *instance
	path    string
	db      *sqlite.DB // nil while closed by reclamation
	session Session
	caps    sessionCaps
	head    Head // last local commit, which may not be published yet

	inbox           <-chan *call // nil once draining
	held            chan *call   // an alarm waiting for earlier groups
	pending, flight *batch
	publishing      chan error // nil unless flight is being published
	flush           <-chan time.Time
	earlyFlush      bool
	barrier         bool
	failure         error // returned after a drain
	wb              wbState
}

func (a *instance) loop(path string, db *sqlite.DB, session Session, caps sessionCaps, head Head) error {
	l := turnLoop{
		a: a, path: path, db: db, session: session, caps: caps, head: head,
		inbox: a.inbox, failure: ErrUnavailable, wb: newWBState(a),
	}
	return l.run()
}

// run returns when a step fails or, after a drain, when no work is left.
func (l *turnLoop) run() error {
	a := l.a
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()
		if l.publishing != nil {
			<-l.publishing
		}
		if l.db != nil {
			l.db.Discard()
		}
	}()
	defer l.wb.clearDirty()
	for l.inbox != nil || l.pending != nil || l.flight != nil {
		admit := l.admission()
		if l.pending != nil && l.publishing == nil && (l.flush == nil || l.inbox == nil) {
			if err := l.startPublish(ctx); err != nil {
				return err
			}
		}
		// Checked after startPublish, which may have put a group in flight.
		if l.barrier && l.publishing != nil {
			admit = nil
		}
		select {
		case <-a.flushWB:
			if a.dirty.Load() && (l.pending != nil || l.flight != nil) {
				l.earlyFlush = true
				l.flush = nil
			}
		case <-a.closeDB:
			if err := l.closeDB(); err != nil {
				return err
			}
		case c, ok := <-admit:
			if !ok {
				l.inbox = nil
				continue
			}
			if err := l.handleCall(ctx, c); err != nil {
				return err
			}
		case <-l.flush:
			l.flush = nil
		case err := <-l.publishing:
			if err := l.finishFlight(ctx, err); err != nil {
				return err
			}
		}
	}
	return l.failure
}

// loopError hides why a step failed, except for errors that tell callers whether
// to retry.
func loopError(err error) error {
	for _, known := range []error{ErrOverloaded, ErrStorageFull} {
		if errors.Is(err, known) {
			return known
		}
	}
	return ErrUnavailable
}

// admission returns the channel to take the next call from, or nil. It runs
// before startPublish because clearing flush here is what releases the group.
func (l *turnLoop) admission() <-chan *call {
	// A continuous backlog can otherwise leave the acknowledged position
	// permanently behind the SQLite WAL, preventing every checkpoint.
	admit := l.inbox
	if l.held != nil {
		admit = nil
		if l.pending == nil && l.flight == nil {
			admit = l.held
		}
	}
	if l.db != nil && l.db.NeedsCheckpoint() {
		admit = nil
		l.flush = nil
	}
	// Near the replay bound, publish leading reads on their own and
	// drain the group that might fill the tail. The next mutation then
	// always gets a preparation window without an existing deadline.
	if l.publishing == nil && l.caps.writes != nil {
		l.barrier = l.caps.writes.WriteBarrier()
		if l.barrier && l.pending != nil && len(l.pending.files) == 0 {
			l.flush = nil
		}
	}
	return admit
}

// vacuumReserve covers one vacuum of a database that does not compress: up to
// 1 MiB of moved pages, and the pages that point to them.
const vacuumReserve = 3 << 20

// vacuum adds one step of returning free pages to the group of writes that is
// about to publish, so it needs no publication of its own. A transaction after
// the writes keeps it out of their capture budgets.
func (l *turnLoop) vacuum(ctx context.Context) error {
	a := l.a
	// While draining, the database may be broken after a write that was too large.
	if l.inbox == nil || l.pending.dataBytes > store.MaxBatchBytes/2 {
		return nil
	}
	if due, err := l.db.VacuumDue(ctx); err != nil {
		return ErrUnavailable
	} else if !due {
		return nil
	}
	if !a.reserve(nil, vacuumReserve) {
		return nil // busy; a later group tries again
	}
	var out bytes.Buffer
	pos, err := l.db.Vacuum(ctx, &out)
	if err != nil {
		return ErrUnavailable
	}
	charged := min(out.Len(), vacuumReserve)
	a.releaseRetained(vacuumReserve - charged)
	l.pending.files = append(l.pending.files, out.Bytes())
	l.pending.dataBytes += out.Len()
	l.pending.retainedBytes += charged
	l.head.Pos = pos
	l.pending.next = l.head
	a.noteSize(l.db.Size())
	return nil
}

// startPublish hands the pending group to the one publication goroutine.
func (l *turnLoop) startPublish(ctx context.Context) error {
	a, session, caps := l.a, l.session, l.caps
	if len(l.pending.files) > 0 {
		a.m.tel.JournalGroupSize.Observe(float64(len(l.pending.files)))
		if err := l.vacuum(ctx); err != nil {
			return err
		}
	}
	l.flight, l.pending = l.pending, nil
	if l.inbox == nil && l.held == nil && a.releasing.Load() && len(l.flight.files) > 0 {
		l.flight.release = true
	}
	l.publishing = make(chan error, 1)
	go func(b *batch, done chan<- error) {
		err := b.publish(ctx, a.m.tel, session, caps)
		if err == nil && !a.m.live() {
			err = ErrUnavailable
		}
		// There is only one publisher per incarnation. Dispatch here,
		// before waking callers or starting the next publication.
		if err == nil {
			for _, d := range b.results {
				for _, event := range slices.Concat(d.events, d.ephemeral) {
					a.hub.broadcast(event)
				}
			}
		}
		done <- err
	}(l.flight, l.publishing)
	return nil
}

// closeDB closes the idle SQLite handle, or declines while work is unpublished
// or a call waits.
func (l *turnLoop) closeDB() error {
	a := l.a
	a.m.mu.Lock()
	if a.dirty.Load() || l.pending != nil || l.flight != nil || len(a.calls) > 0 {
		a.closing = false
		a.m.mu.Unlock()
		return nil
	}
	a.m.mu.Unlock()
	if l.db.Close(l.head.Pos) != nil || a.closedDB(l.path) != nil {
		return ErrUnavailable
	}
	l.db = nil
	return nil
}

// handleCall runs one admitted call and adds it to the pending group. A non-nil
// error ends the loop; a call that is only refused returns nil.
func (l *turnLoop) handleCall(ctx context.Context, c *call) error {
	a := l.a
	// An alarm callback may use its entire turn deadline. Do not
	// let that expire another caller's unpublished group.
	if c.method.alarmHint != "" && !c.method.ReadOnly && (l.pending != nil || l.flight != nil) {
		l.held = make(chan *call, 1)
		l.held <- c
		l.flush = nil
		return nil
	}
	l.held = nil
	if l.db == nil {
		if err := l.reopen(ctx); err != nil {
			return err
		}
	}
	if !c.claimed.CompareAndSwap(false, true) || time.Now().After(c.expires) {
		a.reply(c, result{err: ErrOverloaded})
		return nil
	}
	if err := c.ctx.Err(); err != nil {
		a.reply(c, result{err: err})
		return nil
	}
	// Between groups, perform required maintenance before starting
	// the pending clock or making any speculative SQLite changes.
	if l.caps.writes != nil && l.pending == nil && l.flight == nil && !c.method.ReadOnly {
		if err := l.prepareWrite(); err != nil {
			return err
		}
		if err := c.ctx.Err(); err != nil {
			a.reply(c, result{err: err})
			return nil
		}
	}
	if l.wb.checkDeadline(time.Now()) {
		l.flush = nil
	}
	allowLeaseBounded := c.method.ReadOnly && !c.method.RequireDurable && c.method.alarmHint == "" &&
		!a.m.opts.Durability.DisableLeaseBoundedReads
	// Zero-wait synchronous fast path for clean lease-bounded reads:
	// avoid GroupWindow timer wait and per-read goroutine/channel spawn.
	// Validate may do I/O, so without ValidateLocal the read is grouped.
	if l.caps.local != nil && allowLeaseBounded && l.pending == nil && l.publishing == nil && !a.dirty.Load() {
		return l.fastRead(c)
	}
	if l.pending == nil {
		deadline := l.wb.extendBatchDeadline(time.Now().Add(a.m.opts.Admission.MaxPendingAge), c)
		if (!l.wb.enabled() || l.wb.forceDurable(c)) && a.m.opts.GroupWindow > 0 {
			l.flush = time.After(a.m.opts.GroupWindow)
		}
		l.pending = &batch{base: l.head, deadline: deadline, leaseBounded: allowLeaseBounded}
	} else if !allowLeaseBounded {
		l.pending.leaseBounded = false
	}
	if !a.m.live() {
		return ErrUnavailable
	}
	r, data, next := a.execute(l.db, c, l.head, l.pending.deadline)
	if r.err == errAlarmHandler || r.err == errAlarmAbort {
		// The isolated attempt rolled back cleanly. A fresh transaction
		// consumes the retry under the same epoch and exact hint. An
		// abort publishes only this bookkeeping before releasing.
		a.m.mu.Lock()
		// Discard the failed attempt's event reservations before
		// capturing the retry LTX on this same internal request.
		a.releaseLocked(c, proto.Size(c.req))
		if r.err == errAlarmAbort {
			a.drain()
			l.inbox = nil
		}
		a.m.mu.Unlock()
		l.flush = nil
		l.pending.deadline = time.Now().Add(a.m.opts.Admission.MaxPendingAge)
		c.method.Handle = retryAlarm
		r, data, next = a.execute(l.db, c, l.head, l.pending.deadline)
	} else if c.ran && failedByTurn(r.err) {
		// This working copy may be broken, so triggerAlarm records an alarm's retry.
		c.unsaved.Store(true)
	}
	if errors.Is(r.err, errCaptureBudget) {
		// The new commit has no publishable LTX. Drain both earlier
		// groups before discarding this incarnation. Only unpublished
		// work remaining after that drain can be reported overloaded.
		l.failure = ErrOverloaded
		l.inbox = nil
		if len(l.pending.results) == 0 && len(l.pending.files) == 0 {
			l.pending = nil
		}
		return nil
	}
	if errors.Is(r.err, sqlite.ErrBroken) || errors.Is(r.err, ErrUnavailable) {
		return ErrUnavailable
	}
	if len(data) > 0 {
		l.pending.files = append(l.pending.files, data)
		l.pending.dataBytes += len(data)
		a.noteSize(l.db.Size())
	}
	l.head, l.pending.next = next, next
	l.respond(c, r, data)
	return nil
}

// reopen opens the working copy that closeDB closed.
func (l *turnLoop) reopen(ctx context.Context) error {
	a := l.a
	var err error
	l.db, err = sqlite.Open(ctx, l.path, l.head.Pos)
	if err != nil {
		return ErrUnavailable
	}
	a.m.tel.ActorReopens.WithLabelValues("from_warm").Inc()
	if err := l.db.ReserveGrowthStep(ctx, a.m.opts.Cache.GrowthReserveBytes, a.reserveDisk); err != nil {
		return loopError(err)
	}
	return nil
}

func (l *turnLoop) prepareWrite() error {
	a := l.a
	work, stop := context.WithTimeout(a.m.loading, a.m.opts.Admission.ActivationTimeout)
	err := l.caps.writes.PrepareWrite(work)
	stop()
	if err != nil {
		return loopError(err)
	}
	return nil
}

// fastRead answers a clean lease-bounded read without a group or a goroutine.
func (l *turnLoop) fastRead(c *call) error {
	a := l.a
	if !a.m.live() {
		return ErrUnavailable
	}
	r, _, _ := a.execute(l.db, c, l.head, time.Now().Add(a.m.opts.Admission.MaxPendingAge))
	if errors.Is(r.err, sqlite.ErrBroken) || errors.Is(r.err, ErrUnavailable) {
		return ErrUnavailable
	}
	if err := l.caps.local.ValidateLocal(l.head); err != nil {
		return ErrUnavailable
	}
	if !a.m.live() {
		return ErrUnavailable
	}
	a.replyNow(c, r)
	return nil
}

// respond replies at once when write-behind allows it. Otherwise the reply
// waits in the pending group for its publication. Call it once l.head and
// l.pending include the call.
func (l *turnLoop) respond(c *call, r result, data []byte) {
	a := l.a
	// Opt-in write-behind: reply provisionally with 0 object-store RTTs when
	// safe (no migrations, alarms, stream events, AfterCommit, or RequireDurable).
	canProvisional := l.wb.canProvisional(c, l.pending, l.head, r)
	if canProvisional && !c.method.ReadOnly {
		l.flush = l.wb.recordMutation(l.pending, len(data), l.flush)
		for _, event := range r.ephemeral {
			a.hub.broadcast(event)
		}
		markProvisional(&r)
		a.replyProvisional(c, r, len(data))
		// Do not retain caller delivery after already replying provisionally.
	} else if canProvisional && c.method.ReadOnly && a.dirty.Load() {
		markProvisional(&r)
		a.replyNow(c, r)
	} else {
		if l.wb.enabled() && (!canProvisional || (c.method.ReadOnly && !a.dirty.Load() && len(l.pending.files) == 0)) {
			l.flush = nil
		}
		l.pending.results = append(l.pending.results, delivery{c, r})
	}
}

// finishFlight handles the publication result: checkpoint first, then replies.
func (l *turnLoop) finishFlight(ctx context.Context, err error) error {
	a := l.a
	l.publishing = nil
	a.releaseRetained(l.flight.retainedBytes)
	if err != nil {
		if a.releasing.Load() && a.m.isClosed() {
			a.m.recordDrainError(err)
		}
		return loopError(err)
	}
	// Keep calls pinned through local maintenance. A failed checkpoint
	// invalidates this cache, not the batch already committed remotely.
	if l.failure != ErrOverloaded && l.flight.next.Pos == l.db.Pos() && l.db.NeedsCheckpoint() {
		err = l.db.Checkpoint(ctx, l.flight.next.Pos)
		if err == nil {
			if fi, serr := os.Stat(l.path); serr == nil {
				a.m.mu.Lock()
				a.setActualDiskLocked(a.withImage(fi.Size()))
				a.m.recordKnownSizeLocked(a.key, fi.Size())
				a.m.mu.Unlock()
			}
			err = l.db.ReserveGrowthStep(ctx, a.m.opts.Cache.GrowthReserveBytes, a.reserveDisk)
		}
	}
	for _, d := range l.flight.results {
		a.reply(d.call, d.result)
	}
	if err != nil {
		return ErrUnavailable
	}
	l.flush = l.wb.onFlightDone(l.pending, l.flush)
	if l.earlyFlush {
		if l.pending != nil {
			l.flush = nil
		} else {
			l.earlyFlush = false
		}
	}
	l.flight = nil
	return nil
}
