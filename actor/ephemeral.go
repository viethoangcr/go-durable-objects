package actor

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/sqlite"
	"google.golang.org/protobuf/proto"
)

var sqliteMagicHeader = []byte("SQLite format 3\x00")

type ephemeralPublisher interface {
	AcquireEphemeral(ctx context.Context, key Key, maxSchema uint32) (Session, error)
}

func (a *instance) signalReady(err error) {
	if a.ready != nil {
		select {
		case a.ready <- err:
		default:
		}
	}
}

func (a *instance) runLifecycleDeactivate() {
	if a.def.OnDeactivate == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	defer func() { _ = recover() }()
	a.def.OnDeactivate(ctx, LifecycleContext{Key: a.key, State: a.state, manager: a.m})
}

func (a *instance) runLifecycleActivate(ctx context.Context) (err error) {
	if a.def.OnActivate == nil {
		return nil
	}
	defer func() {
		if recover() != nil {
			err = ErrUnavailable
		}
	}()
	return a.def.OnActivate(ctx, LifecycleContext{Key: a.key, State: a.state, manager: a.m})
}

func (a *instance) runEphemeral() {
	failure := ErrUnavailable
	aborted := false
	defer func() { a.finish(failure) }()

	// Default ephemeral mode (RendezvousRouting == false) claims a lightweight
	// owner/epoch lease in leader.json when backed by a durable publisher
	// (0 LTX/snapshot restore, 0 per-turn Publish/Validate calls). Opt-in
	// RendezvousRouting skips publisher calls completely.
	var session Session
	if !a.def.RendezvousRouting {
		if ep, ok := a.m.pub.(ephemeralPublisher); ok {
			claimCtx, cancel := context.WithTimeout(a.m.loading, a.m.opts.Admission.ActivationTimeout)
			sess, err := ep.AcquireEphemeral(claimCtx, a.key, uint32(len(a.def.Migrations)))
			cancel()
			if err != nil {
				if errors.Is(err, ErrOverloaded) {
					failure = ErrOverloaded
				} else if errors.Is(err, ErrMoved) {
					failure = errors.Join(ErrUnavailable, ErrMoved)
				}
				a.signalReady(failure)
				return
			}
			session = sess
			if owned, ok := sess.(interface{ Epoch() uint64 }); ok {
				if epoch := owned.Epoch(); epoch != 0 {
					a.m.mu.Lock()
					a.epoch = epoch
					a.m.mu.Unlock()
				}
			}
			defer func() {
				closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = session.Close(closeCtx)
			}()
		}
	}

	usesSQLite := a.def.usesSQLite()
	var dir, path string
	var db *sqlite.DB
	var schema uint32
	var hadWrite bool

	if usesSQLite {
		var err error
		dir, err = os.MkdirTemp(a.m.opts.Dir, "actor-*")
		if err != nil {
			a.signalReady(ErrUnavailable)
			return
		}
		defer func() {
			if os.RemoveAll(dir) != nil {
				a.m.mu.Lock()
				a.disk = 0
				a.actualDisk = 0
				a.m.mu.Unlock()
			}
		}()
		path = filepath.Join(dir, "db.sqlite")
		if len(a.seedData) > 0 {
			if !bytes.HasPrefix(a.seedData, sqliteMagicHeader) {
				a.seedData = nil
				a.signalReady(ErrInvalid)
				return
			}
			if err := os.WriteFile(path, a.seedData, 0600); err != nil {
				a.seedData = nil
				a.signalReady(ErrUnavailable)
				return
			}
			a.seedData = nil
			hadWrite = true
		}
		openCtx, cancel := context.WithTimeout(a.m.loading, a.m.opts.Admission.ActivationTimeout)
		db, err = sqlite.OpenLocal(openCtx, path)
		if err != nil {
			cancel()
			a.signalReady(ErrUnavailable)
			return
		}
		if err := db.ReserveGrowthStep(openCtx, a.m.opts.Cache.GrowthReserveBytes, a.reserveEphemeralDisk); err != nil {
			cancel()
			db.Discard()
			if errors.Is(err, ErrOverloaded) {
				failure = ErrOverloaded
			}
			a.signalReady(failure)
			return
		}
		err = db.Preview(openCtx, func(tx sqlite.Tx) error {
			return tx.QueryRowContext(openCtx, "PRAGMA user_version").Scan(&schema)
		}, func(sqlite.Tx) error { return nil })
		cancel()
		if err != nil || schema > uint32(len(a.def.Migrations)) {
			db.Discard()
			a.signalReady(ErrUnavailable)
			return
		}
		if fi, serr := os.Stat(path); serr == nil && fi.Size() > 0 {
			a.m.mu.Lock()
			a.setActualDiskLocked(fi.Size())
			a.m.recordKnownSizeLocked(a.key, fi.Size())
			a.m.mu.Unlock()
		}
		defer func() {
			if db != nil {
				db.Discard()
			}
		}()
	} else if len(a.seedData) > 0 {
		if a.def.Restore == nil {
			a.seedData = nil
			a.signalReady(ErrInvalid)
			return
		}
		restored, err := a.def.Restore(a.key, a.seedData)
		a.seedData = nil
		if err != nil {
			a.signalReady(err)
			return
		}
		a.state = restored
	}

	if a.state == nil && a.def.NewState != nil {
		a.state = a.def.NewState(a.key)
	}

	actCtx, actCancel := context.WithCancel(context.Background())
	defer actCancel()
	if err := a.runLifecycleActivate(actCtx); err != nil {
		a.signalReady(err)
		return
	}
	a.signalReady(nil)

	defer func() {
		actCancel()
		a.hub.stop()
		if a.captureHandoff.Load() && !aborted {
			if usesSQLite {
				if db != nil {
					if db.CloseLocal() == nil {
						db = nil
						if hadWrite || schema > 0 {
							if data, err := os.ReadFile(path); err == nil && len(data) > 0 {
								a.handoffData = data
								a.handoffSchema = schema
							}
						}
					} else {
						db = nil
					}
				} else if hadWrite || schema > 0 {
					if data, err := os.ReadFile(path); err == nil && len(data) > 0 {
						a.handoffData = data
						a.handoffSchema = schema
					}
				}
			} else if a.def.Snapshot != nil && a.state != nil {
				if data, err := a.def.Snapshot(a.state); err == nil && len(data) > 0 {
					a.handoffData = data
				}
			}
		}
		a.runLifecycleDeactivate()
	}()

	inbox := a.inbox
	for inbox != nil {
		select {
		case <-a.closeDB:
			if !usesSQLite || db == nil {
				a.m.mu.Lock()
				a.closing = false
				a.m.mu.Unlock()
				continue
			}
			if db.CloseLocal() != nil || a.closedEphemeralDB(path) != nil {
				db = nil
				return
			}
			db = nil
		case c, ok := <-inbox:
			if !ok {
				inbox = nil
				continue
			}
			if !c.claimed.CompareAndSwap(false, true) || time.Now().After(c.expires) {
				a.reply(c, result{err: ErrOverloaded})
				continue
			}
			if err := c.ctx.Err(); err != nil {
				a.reply(c, result{err: err})
				continue
			}
			if !a.m.live() {
				a.reply(c, result{err: ErrUnavailable})
				return
			}
			if lv, ok := session.(localValidator); ok {
				if lv.ValidateLocal(Head{}) != nil {
					a.reply(c, result{err: ErrUnavailable})
					return
				}
			}
			if usesSQLite && db == nil {
				var err error
				db, err = sqlite.OpenLocal(actCtx, path)
				if err != nil {
					a.reply(c, result{err: ErrUnavailable})
					return
				}
				a.m.tel.ActorReopens.WithLabelValues("from_warm").Inc()
				if err := db.ReserveGrowthStep(actCtx, a.m.opts.Cache.GrowthReserveBytes, a.reserveEphemeralDisk); err != nil {
					db.Discard()
					db = nil
					if errors.Is(err, ErrOverloaded) {
						failure = ErrOverloaded
						a.reply(c, result{err: ErrOverloaded})
						return
					}
					a.reply(c, result{err: ErrUnavailable})
					return
				}
			}
			r, nextSchema, turnAborted, broken := a.executeEphemeral(db, c, schema)
			if turnAborted {
				aborted = true
			}
			if broken {
				a.reply(c, result{err: ErrUnavailable})
				return
			}
			if r.err == nil {
				if usesSQLite && !c.method.ReadOnly {
					hadWrite = true
					schema = nextSchema
					if fi, serr := os.Stat(path); serr == nil && fi.Size() > 0 {
						a.m.mu.Lock()
						a.setActualDiskLocked(fi.Size())
						a.m.recordKnownSizeLocked(a.key, fi.Size())
						a.m.mu.Unlock()
					}
				}
				for _, ev := range r.ephemeralEvents {
					a.hub.broadcast(ev)
				}
			}
			a.reply(c, r)
			if turnAborted {
				return
			}
		}
	}
}

func (a *instance) executeEphemeral(db *sqlite.DB, c *call, baseSchema uint32) (r result, nextSchema uint32, aborted, broken bool) {
	nextSchema = baseSchema
	defer func() {
		if recover() != nil {
			r = result{err: ErrUnavailable}
			aborted = true
		}
	}()
	ctx, cancel := context.WithDeadline(c.ctx, time.Now().Add(a.m.opts.Admission.MaxPendingAge))
	defer cancel()
	turn := Turn{
		key:       a.key,
		state:     a.state,
		ephemeral: true,
		manager:   a.m,
	}
	if a.def.Streams != nil {
		turn.emitEphemeral = func(n int) bool { return a.reserve(c, n) }
	}
	invoke := func(tx sqlite.Tx) error {
		turn.SQL = tx
		c.ran = true
		a.m.tel.LocalTurns.Inc()
		response, err := c.method.Handle(ctx, &turn, c.req)
		if errors.Is(err, ErrMoved) {
			return ErrUnavailable
		}
		if turn.aborted {
			aborted = true
			return ErrUnavailable
		}
		if errors.Is(err, ErrUnauthenticated) || errors.Is(err, ErrForbidden) {
			return errHandlerAuth
		}
		if err != nil {
			return err
		}
		if response == nil {
			response = &Response{}
		}
		if !a.reserve(c, proto.Size(response)) {
			return ErrOverloaded
		}
		r.response, r.effects, r.ephemeralEvents = proto.CloneOf(response), turn.effects, turn.ephemeralEvents
		return nil
	}
	if db == nil {
		r.err = invoke(sqlite.Tx{})
		if aborted {
			r.response, r.effects, r.ephemeralEvents = nil, nil, nil
		}
		return r, nextSchema, aborted, false
	}
	if c.method.ReadOnly {
		if baseSchema == 0 && len(a.def.Migrations) != 0 {
			r.err = db.Preview(ctx, func(tx sqlite.Tx) error {
				return a.migrate(ctx, tx, 0)
			}, invoke)
		} else {
			_, r.err = db.Read(ctx, invoke)
		}
		if errors.Is(r.err, sqlite.ErrBroken) {
			return result{err: ErrUnavailable}, baseSchema, aborted, true
		}
		return r, baseSchema, aborted, false
	}
	_, err := db.Turn(ctx, io.Discard, func(tx sqlite.Tx) error {
		if baseSchema < uint32(len(a.def.Migrations)) {
			if err := a.migrate(ctx, tx, baseSchema); err != nil {
				return ErrUnavailable
			}
			nextSchema = uint32(len(a.def.Migrations))
		}
		if err := invoke(tx); err != nil {
			return err
		}
		var actual uint32
		if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&actual); err != nil || actual != nextSchema {
			return ErrUnavailable
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, sqlite.ErrBroken) {
			return result{err: ErrUnavailable}, baseSchema, aborted, true
		}
		return result{err: err}, baseSchema, aborted, false
	}
	return r, nextSchema, aborted, false
}
