package actor

import (
	"bytes"
	"context"
	"errors"
	"io"
	"time"

	"github.com/superfly/ltx"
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
	base, next Head
	deadline   time.Time
	files      [][]byte
	results    []delivery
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
		return s.Validate(ctx, b.base)
	}
	if len(b.files) == 1 {
		return s.Publish(ctx, b.base, b.next, b.files[0])
	}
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
	return s.Publish(ctx, b.base, b.next, data.Bytes())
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
				if err := db.ReserveGrowth(ctx, a.reserveDisk); err != nil {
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
			if pending == nil {
				pending = &batch{base: head, deadline: time.Now().Add(a.m.opts.MaxPendingAge)}
				if a.m.opts.GroupWindow > 0 {
					flush = time.After(a.m.opts.GroupWindow)
				}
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
				if len(pending.results) == 0 {
					pending = nil
				}
				continue
			}
			if errors.Is(r.err, sqlite.ErrBroken) || errors.Is(r.err, ErrUnavailable) {
				return ErrUnavailable
			}
			if len(data) > 0 {
				pending.files = append(pending.files, data)
			}
			head, pending.next = next, next
			pending.results = append(pending.results, delivery{c, r})
		case <-flush:
			flush = nil
		case err := <-publishing:
			publishing = nil
			if errors.Is(err, ErrOverloaded) {
				return ErrOverloaded
			}
			if err != nil {
				return ErrUnavailable
			}
			// Keep calls pinned through local maintenance. A failed checkpoint
			// invalidates this cache, not the batch already committed remotely.
			if failure != ErrOverloaded && flight.next.Pos == db.Pos() && db.NeedsCheckpoint() {
				err = db.Checkpoint(ctx, flight.next.Pos)
				if err == nil {
					err = db.ReserveGrowth(ctx, a.reserveDisk)
				}
			}
			for _, d := range flight.results {
				a.reply(d.call, d.result)
			}
			if err != nil {
				return ErrUnavailable
			}
			flight = nil
		}
	}
	return failure
}
