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

type publishReleaser interface {
	PublishAndRelease(ctx context.Context, base, next Head, data []byte) error
}

// localValidator is an optional Session capability: Validate without a remote
// check. Without it, lease-bounded reads use Validate.
type localValidator interface {
	ValidateLocal(expected Head) error
}

func (b *batch) publish(ctx context.Context, tel *telemetry.Telemetry, s Session) (err error) {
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
		if lv, ok := s.(localValidator); ok && b.leaseBounded {
			return lv.ValidateLocal(b.base)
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
	if b.release {
		if pr, ok := s.(publishReleaser); ok {
			return pr.PublishAndRelease(ctx, b.base, b.next, payload)
		}
	}
	return s.Publish(ctx, b.base, b.next, payload)
}

func (a *instance) loop(path string, db *sqlite.DB, session Session, head Head) error {
	ctx, cancel := context.WithCancel(context.Background())
	var publishing chan error
	defer func() {
		cancel()
		if publishing != nil {
			<-publishing
		}
		if db != nil {
			db.Discard()
		}
	}()
	inbox := a.inbox
	failure := ErrUnavailable
	var pending, flight *batch
	var held chan *call
	var flush <-chan time.Time
	var earlyFlush bool
	wb := newWBState(a)
	defer wb.clearDirty()
	maint, _ := session.(interface {
		WriteBarrier() bool
		PrepareWrite(context.Context) error
	})
	local, _ := session.(localValidator)
	var barrier bool
	for inbox != nil || pending != nil || flight != nil {
		// A continuous backlog can otherwise leave the acknowledged position
		// permanently behind the SQLite WAL, preventing every checkpoint.
		admit := inbox
		if held != nil {
			admit = nil
			if pending == nil && flight == nil {
				admit = held
			}
		}
		if db != nil && db.NeedsCheckpoint() {
			admit = nil
			flush = nil
		}
		// Near the replay bound, publish leading reads on their own and
		// drain the group that might fill the tail. The next mutation then
		// always gets a preparation window without an existing deadline.
		if publishing == nil && maint != nil {
			barrier = maint.WriteBarrier()
			if barrier && pending != nil && len(pending.files) == 0 {
				flush = nil
			}
		}
		if pending != nil && publishing == nil && (flush == nil || inbox == nil) {
			flight, pending = pending, nil
			if inbox == nil && held == nil && a.releasing.Load() && len(flight.files) > 0 {
				flight.release = true
			}
			if len(flight.files) > 0 {
				a.m.tel.JournalGroupSize.Observe(float64(len(flight.files)))
			}
			publishing = make(chan error, 1)
			go func(b *batch, done chan<- error) {
				err := b.publish(ctx, a.m.tel, session)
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
			}(flight, publishing)
		}
		if barrier && publishing != nil {
			admit = nil
		}
		select {
		case <-a.flushWB:
			if a.dirty.Load() && (pending != nil || flight != nil) {
				earlyFlush = true
				flush = nil
			}
		case <-a.closeDB:
			if a.dirty.Load() || pending != nil || flight != nil {
				a.m.mu.Lock()
				a.closing = false
				a.m.mu.Unlock()
				continue
			}
			if db.Close(head.Pos) != nil || a.closedDB(path) != nil {
				return ErrUnavailable
			}
			db = nil
		case c, ok := <-admit:
			if !ok {
				inbox = nil
				continue
			}
			// An alarm callback may use its entire turn deadline. Do not
			// let that expire another caller's unpublished group.
			if c.method.alarmHint != "" && !c.method.ReadOnly && (pending != nil || flight != nil) {
				held = make(chan *call, 1)
				held <- c
				flush = nil
				continue
			}
			held = nil
			if db == nil {
				var err error
				db, err = sqlite.Open(ctx, path, head.Pos)
				if err != nil {
					return ErrUnavailable
				}
				a.m.tel.ActorReopens.WithLabelValues("from_warm").Inc()
				if err := db.ReserveGrowthStep(ctx, a.m.opts.Cache.GrowthReserveBytes, a.reserveDisk); err != nil {
					if errors.Is(err, ErrOverloaded) {
						return ErrOverloaded
					}
					return ErrUnavailable
				}
			}
			if !c.claimed.CompareAndSwap(false, true) || time.Now().After(c.expires) {
				a.reply(c, result{err: ErrOverloaded})
				continue
			}
			if err := c.ctx.Err(); err != nil {
				a.reply(c, result{err: err})
				continue
			}
			// Between groups, perform required maintenance before starting
			// the pending clock or making any speculative SQLite changes.
			if maint != nil && pending == nil && flight == nil && !c.method.ReadOnly {
				work, stop := context.WithTimeout(a.m.loading, a.m.opts.Admission.ActivationTimeout)
				err := maint.PrepareWrite(work)
				stop()
				if errors.Is(err, ErrOverloaded) {
					return ErrOverloaded
				}
				if err != nil {
					return ErrUnavailable
				}
				if err := c.ctx.Err(); err != nil {
					a.reply(c, result{err: err})
					continue
				}
			}
			if wb.checkDeadline(time.Now()) {
				flush = nil
			}
			allowLeaseBounded := c.method.ReadOnly && !c.method.RequireDurable && c.method.alarmHint == "" &&
				(c.method.LeaseBoundedRead || a.m.opts.Durability.LeaseBoundedReads)
			// Zero-wait synchronous fast path for clean lease-bounded reads:
			// avoid GroupWindow timer wait and per-read goroutine/channel spawn.
			// Validate may do I/O, so without ValidateLocal the read is grouped.
			if local != nil && allowLeaseBounded && pending == nil && publishing == nil && !a.dirty.Load() {
				if !a.m.live() {
					return ErrUnavailable
				}
				r, _, _ := a.execute(db, c, head, time.Now().Add(a.m.opts.Admission.MaxPendingAge))
				if errors.Is(r.err, sqlite.ErrBroken) || errors.Is(r.err, ErrUnavailable) {
					return ErrUnavailable
				}
				if err := local.ValidateLocal(head); err != nil {
					return ErrUnavailable
				}
				if !a.m.live() {
					return ErrUnavailable
				}
				a.replyNow(c, r)
				continue
			}
			if pending == nil {
				deadline := wb.extendBatchDeadline(time.Now().Add(a.m.opts.Admission.MaxPendingAge), c)
				if (!wb.enabled() || c.method.RequireDurable || c.method.alarmHint != "") && a.m.opts.GroupWindow > 0 {
					flush = time.After(a.m.opts.GroupWindow)
				}
				pending = &batch{base: head, deadline: deadline, leaseBounded: allowLeaseBounded}
			} else if !allowLeaseBounded {
				pending.leaseBounded = false
			}
			if !a.m.live() {
				return ErrUnavailable
			}
			r, data, next := a.execute(db, c, head, pending.deadline)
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
					inbox = nil
				}
				a.m.mu.Unlock()
				flush = nil
				pending.deadline = time.Now().Add(a.m.opts.Admission.MaxPendingAge)
				c.method.Handle = retryAlarm
				r, data, next = a.execute(db, c, head, pending.deadline)
			}
			if errors.Is(r.err, errCaptureBudget) {
				// The new commit has no publishable LTX. Drain both earlier
				// groups before discarding this incarnation. Only unpublished
				// work remaining after that drain can be reported overloaded.
				failure = ErrOverloaded
				inbox = nil
				if len(pending.results) == 0 && len(pending.files) == 0 {
					pending = nil
				}
				continue
			}
			if errors.Is(r.err, sqlite.ErrBroken) || errors.Is(r.err, ErrUnavailable) {
				return ErrUnavailable
			}
			if len(data) > 0 {
				pending.files = append(pending.files, data)
				pending.dataBytes += len(data)
			}
			head, pending.next = next, next
			// Opt-in write-behind: reply provisionally with 0 object-store RTTs when
			// safe (no migrations, alarms, stream events, AfterCommit, or RequireDurable).
			canProvisional := wb.canProvisional(c, pending, next, r)
			if canProvisional && !c.method.ReadOnly {
				flush = wb.recordMutation(pending, len(data), flush)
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
				if wb.enabled() && (!canProvisional || (c.method.ReadOnly && !a.dirty.Load() && len(pending.files) == 0)) {
					flush = nil
				}
				pending.results = append(pending.results, delivery{c, r})
			}
		case <-flush:
			flush = nil
		case err := <-publishing:
			publishing = nil
			a.releaseRetained(flight.retainedBytes)
			if errors.Is(err, ErrOverloaded) {
				if a.releasing.Load() && a.m.isClosed() {
					a.m.recordDrainErr(err)
				}
				return ErrOverloaded
			}
			if err != nil {
				if a.releasing.Load() && a.m.isClosed() {
					a.m.recordDrainErr(err)
				}
				return ErrUnavailable
			}
			// Keep calls pinned through local maintenance. A failed checkpoint
			// invalidates this cache, not the batch already committed remotely.
			if failure != ErrOverloaded && flight.next.Pos == db.Pos() && db.NeedsCheckpoint() {
				err = db.Checkpoint(ctx, flight.next.Pos)
				if err == nil {
					if fi, serr := os.Stat(path); serr == nil {
						a.m.mu.Lock()
						a.setActualDiskLocked(a.withImage(fi.Size()))
						a.m.recordKnownSizeLocked(a.key, fi.Size())
						a.m.mu.Unlock()
					}
					err = db.ReserveGrowthStep(ctx, a.m.opts.Cache.GrowthReserveBytes, a.reserveDisk)
				}
			}
			for _, d := range flight.results {
				a.reply(d.call, d.result)
			}
			if err != nil {
				return ErrUnavailable
			}
			flush = wb.onFlightDone(pending, flush)
			if earlyFlush {
				if pending != nil {
					flush = nil
				} else {
					earlyFlush = false
				}
			}
			flight = nil
		}
	}
	return failure
}
