package actor

import (
	"bytes"
	"context"
	"errors"
	"io"
	"time"

	"github.com/superfly/ltx"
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

type publishReleaser interface {
	PublishAndRelease(ctx context.Context, base, next Head, data []byte) error
}

type localValidator interface {
	ValidateLocal(expected Head) error
}

func (b *batch) publish(ctx context.Context, s Session) (err error) {
	name := "publish"
	if len(b.files) == 0 {
		name = "validate"
	}
	if len(b.results) > 0 {
		ctx = trace.ContextWithSpanContext(ctx, trace.SpanContextFromContext(b.results[0].call.ctx))
	}
	ctx, done := telemetry.Start(ctx, name)
	defer func() { done(err) }()
	ctx, cancel := context.WithDeadline(ctx, b.deadline)
	defer cancel()
	if len(b.files) == 0 {
		if b.leaseBounded {
			if lv, ok := s.(localValidator); ok {
				return lv.ValidateLocal(b.base)
			}
			return nil
		}
		return s.Validate(ctx, b.base)
	}
	var payload []byte
	if len(b.files) == 1 {
		payload = b.files[0]
	} else {
		readers := make([]io.Reader, len(b.files))
		for i, data := range b.files {
			readers[i] = bytes.NewReader(data)
		}
		var data bytes.Buffer
		compactor, err := ltx.NewCompactor(&data, readers)
		if err != nil {
			return err
		}
		if err := compactor.Compact(ctx); err != nil {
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

func markProvisional(r *result) {
	if r.err != nil {
		return
	}
	if r.response == nil {
		r.response = &Response{}
	}
	if r.response.Metadata == nil {
		r.response.Metadata = map[string]string{"provisional": "true"}
	} else {
		r.response.Metadata["provisional"] = "true"
	}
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
	wbWindow := a.def.WriteBehindWindow
	var wbDeadline time.Time
	var wbMissed bool
	clearDirty := func() {
		if a.dirty.CompareAndSwap(true, false) {
			a.dirtySince.Store(0)
			telemetry.WriteBehindDirty.Dec()
			a.m.dirtyActors.Add(-1)
		}
		wbDeadline = time.Time{}
	}
	defer clearDirty()
	maint, _ := session.(interface {
		WriteBarrier() bool
		PrepareWrite(context.Context) error
	})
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
				telemetry.JournalGroupSize.Observe(float64(len(flight.files)))
			}
			publishing = make(chan error, 1)
			go func(b *batch, done chan<- error) {
				err := b.publish(ctx, session)
				if err == nil && !a.m.live() {
					err = ErrUnavailable
				}
				// There is only one publisher per incarnation. Dispatch here,
				// before waking callers or starting the next publication.
				if err == nil {
					for _, d := range b.results {
						for _, event := range d.events {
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
			if wbMissed && !c.method.ReadOnly {
				a.reply(c, result{err: ErrOverloaded})
				continue
			}
			if db == nil {
				var err error
				db, err = sqlite.Open(ctx, path, head.Pos)
				if err != nil {
					return ErrUnavailable
				}
				if err := db.ReserveGrowthStep(ctx, a.m.opts.GrowthReserveBytes, a.reserveDisk); err != nil {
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
				work, stop := context.WithTimeout(a.m.loading, a.m.opts.ActivationTimeout)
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
			if wbWindow > 0 && !wbDeadline.IsZero() && time.Now().After(wbDeadline) {
				wbMissed = true
				flush = nil
				a.reply(c, result{err: ErrOverloaded})
				continue
			}
			allowLeaseBounded := c.method.ReadOnly && !c.method.RequireDurable && c.method.alarmHint == "" &&
				(c.method.LeaseBoundedRead || a.m.opts.LeaseBoundedReads)
			if pending == nil {
				deadline := time.Now().Add(a.m.opts.MaxPendingAge)
				if wbWindow > 0 && !c.method.RequireDurable && c.method.alarmHint == "" {
					if minWB := time.Now().Add(wbWindow + 10*time.Second); minWB.After(deadline) {
						deadline = minWB
					}
					if !wbDeadline.IsZero() {
						if minWB := wbDeadline.Add(10 * time.Second); minWB.After(deadline) {
							deadline = minWB
						}
					}
				} else if a.m.opts.GroupWindow > 0 {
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
				pending.deadline = time.Now().Add(a.m.opts.MaxPendingAge)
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
			canProvisional := wbWindow > 0 && !c.method.RequireDurable && c.method.alarmHint == "" &&
				next.Schema == pending.base.Schema && next.Alarm == pending.base.Alarm &&
				len(r.events) == 0 && len(r.effects) == 0 && r.err == nil && a.m.live()
			if canProvisional && !a.dirty.Load() && a.m.opts.MaxDirtyActors > 0 && int(a.m.dirtyActors.Load()) >= a.m.opts.MaxDirtyActors {
				canProvisional = false
			}
			if canProvisional && !c.method.ReadOnly {
				now := time.Now()
				if pending.firstDirtyAt.IsZero() {
					pending.firstDirtyAt = now
				}
				if a.dirty.CompareAndSwap(false, true) {
					wbDeadline = now.Add(wbWindow)
					a.dirtySince.Store(now.UnixNano())
					a.m.dirtyActors.Add(1)
					telemetry.WriteBehindDirty.Inc()
					reserve := min(time.Second, wbWindow/5)
					if flushDelay := wbWindow - reserve; flushDelay > 0 {
						flush = time.After(flushDelay)
					} else {
						flush = nil
					}
				}
				if minDL := wbDeadline.Add(10 * time.Second); minDL.After(pending.deadline) {
					pending.deadline = minDL
				}
				pending.provisional = true
				pending.retainedBytes += len(data)
				if pending.dataBytes >= store.MaxBatchBytes/2 || pending.retainedBytes >= a.m.opts.MaxBytes/2 {
					flush = nil
				}
				markProvisional(&r)
				a.replyProvisional(c, r, len(data))
				// Do not retain caller delivery after already replying provisionally.
			} else if canProvisional && c.method.ReadOnly && a.dirty.Load() {
				markProvisional(&r)
				a.reply(c, r)
			} else {
				if wbWindow > 0 && !canProvisional {
					flush = nil
				} else if c.method.ReadOnly && wbWindow > 0 && !a.dirty.Load() && len(pending.files) == 0 {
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
					err = db.ReserveGrowthStep(ctx, a.m.opts.GrowthReserveBytes, a.reserveDisk)
				}
			}
			for _, d := range flight.results {
				a.reply(d.call, d.result)
			}
			if err != nil {
				return ErrUnavailable
			}
			if pending == nil || len(pending.files) == 0 {
				clearDirty()
				wbMissed = false
			} else if wbWindow > 0 && !pending.firstDirtyAt.IsZero() {
				wbDeadline = pending.firstDirtyAt.Add(wbWindow)
				a.dirtySince.Store(pending.firstDirtyAt.UnixNano())
				reserve := min(time.Second, wbWindow/5)
				if rem := time.Until(wbDeadline) - reserve; rem > 0 {
					flush = time.After(rem)
				} else {
					flush = nil
				}
			}
			flight = nil
		}
	}
	return failure
}
