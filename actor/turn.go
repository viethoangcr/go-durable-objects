package actor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/viethoangcr/go-durable-objects/internal/diskbudget"
	"github.com/viethoangcr/go-durable-objects/internal/sqlite"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"google.golang.org/protobuf/proto"
)

// Once SQLite has committed, exceeding the capture budget
// requires discarding the local copy, never publishing a partial LTX.
var errCaptureBudget = errors.New("LTX exceeds the pending byte budget")

// errHandlerAuth masks auth sentinels returned by handlers as an ordinary
// rolled-back failure. ErrUnavailable would evict the actor instead.
var errHandlerAuth = errors.New("handler returned an auth error")

type capture struct {
	bytes.Buffer
	actor *instance
	call  *call // nil for activation
}

func (w *capture) Write(p []byte) (int, error) {
	if !w.actor.reserve(w.call, len(p)) {
		return 0, errCaptureBudget
	}
	return w.Buffer.Write(p)
}

func (a *instance) releaseWarmSlot() {
	if a.warmSlot {
		a.warmSlot = false
		<-a.m.warming
	}
}

func (a *instance) releaseColdSlot() {
	if a.coldSlot {
		a.coldSlot = false
		<-a.m.coldRestores
	}
}

func (a *instance) run() {
	failure := ErrUnavailable
	defer func() { a.finish(failure) }()
	dir, err := os.MkdirTemp(a.m.opts.Dir, "actor-*")
	if err != nil {
		return
	}
	defer func() {
		if os.RemoveAll(dir) != nil {
			// Leave the leaked bytes charged until process restart.
			a.m.mu.Lock()
			a.disk = 0
			a.actualDisk = 0
			a.m.mu.Unlock()
		}
	}()
	path := filepath.Join(dir, "db.sqlite")
	ctx, cancel := context.WithTimeout(a.m.loading, a.m.opts.Admission.ActivationTimeout)
	defer cancel()
	maxSchema := uint32(len(a.def.Migrations))
	acquireStart := time.Now()
	a.m.mu.Lock()
	a.loggedSize = sizeLevel(a.m.lastKnownSize[a.key])
	a.m.mu.Unlock()
	session, head, err := a.acquire(diskbudget.With(ctx, a.reserveRestore), path, maxSchema)
	if err != nil {
		failure = loopError(err)
		if failure == ErrUnavailable && errors.Is(err, ErrMoved) {
			failure = errors.Join(ErrUnavailable, ErrMoved)
		}
		return
	}
	restoreMS := float64(time.Since(acquireStart)) / float64(time.Millisecond)
	var restoredBytes int64
	if fi, serr := os.Stat(path); serr == nil {
		restoredBytes = fi.Size()
	}
	var epoch uint64
	caps := sessionCapsOf(session)
	if caps.owned != nil {
		epoch = caps.owned.Epoch()
	}
	a.m.mu.Lock()
	a.evictEntry.RestoreMS = restoreMS
	if restoredBytes > 0 {
		a.setActualDiskLocked(a.withImage(restoredBytes))
		a.m.recordKnownSizeLocked(a.key, restoredBytes)
	}
	if epoch != 0 {
		a.epoch = epoch
	}
	a.m.mu.Unlock()
	a.noteSize(restoredBytes)
	if caps.owned != nil {
		a.generation = caps.owned.AlarmGeneration()
	}
	defer func() {
		a.stopAlarm(failure)
		a.hub.stop()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		session.Close(ctx)
	}()
	if head.Schema > maxSchema {
		return
	}
	db, err := sqlite.Open(ctx, path, head.Pos)
	if err != nil {
		return
	}
	defer func() {
		if db != nil {
			db.Discard()
		}
	}()
	if err := db.ReserveGrowthStep(ctx, a.m.opts.Cache.GrowthReserveBytes, a.reserveDisk); err != nil {
		failure = loopError(err)
		return
	}
	a.releaseColdSlot()

	// Only the runtime table belongs in the empty baseline. User migrations
	// commit with the first mutation, even for a brand-new generation.
	// With OpenFresh enabled, defer even _do_requests creation to the first
	// mutation so cold reads on absent actors cost 0 PUTs.
	if head.Pos.IsZero() && a.m.opts.Durability.OpenFresh {
		var version uint32
		if err := db.Preview(ctx, func(tx sqlite.Tx) error {
			return tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version)
		}, func(sqlite.Tx) error { return nil }); err != nil || version != head.Schema {
			return
		}
	} else {
		initial := capture{actor: a}
		pos, err := db.Turn(ctx, &initial, func(tx sqlite.Tx) error {
			var version uint32
			if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil || version != head.Schema {
				return ErrUnavailable
			}
			if !head.Pos.IsZero() {
				return nil
			}
			_, err := tx.ExecContext(ctx, `CREATE TABLE _do_requests (
				key TEXT PRIMARY KEY, fingerprint BLOB NOT NULL, result BLOB NOT NULL
			) WITHOUT ROWID`)
			return err
		})
		if err != nil {
			if errors.Is(err, errCaptureBudget) {
				failure = ErrOverloaded
			}
			return
		}
		if !head.Pos.IsZero() && pos != head.Pos {
			return
		}
		if head.Pos.IsZero() {
			next := Head{Pos: pos}
			if err := session.Publish(ctx, head, next, initial.Bytes()); err != nil {
				if errors.Is(err, ErrOverloaded) {
					failure = ErrOverloaded
				}
				return
			}
			a.reserve(nil, -initial.Len())
			if db.Checkpoint(ctx, pos) != nil {
				return
			}
			head = next
		}
	}
	cancel()
	a.releaseWarmSlot()
	active := db
	db = nil // loop owns this and any reopened handles
	failure = a.loop(path, active, session, caps, head)
}

// migrate runs until the turn's deadline even if the caller gives up, since
// interrupting it would break the database for every caller.
func (a *instance) migrate(ctx context.Context, tx sqlite.Tx, from uint32, deadline time.Time) error {
	ctx, stop := context.WithDeadline(context.WithoutCancel(ctx), deadline)
	defer stop()
	for i, script := range a.def.Migrations[from:] {
		version := int(from) + i + 1
		if _, err := tx.ExecContext(ctx, script); err != nil {
			a.migrationFailed(version, err)
			if ctx.Err() != nil {
				return ErrUnavailable
			}
			if sqlite.IsFull(err) {
				return errors.Join(ErrMigration, err) // DB.Turn must see why SQLite rolled back
			}
			return ErrMigration
		}
		if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version=%d", version)); err != nil {
			return ErrUnavailable
		}
	}
	return nil
}

// migrationFailed counts every failure and logs the first of an activation.
func (a *instance) migrationFailed(version int, err error) {
	a.m.tel.MigrationFailures.Inc()
	if !a.migrationLogged {
		a.migrationLogged = true
		a.m.tel.Log().Error("schema migration failed", "namespace", a.key.Namespace, "actor", a.key.ID, "migration", version, "error", err)
	}
}

func (a *instance) execute(db *sqlite.DB, c *call, base Head, deadline time.Time) (r result, data []byte, next Head) {
	defer func() {
		if recover() != nil {
			r = result{err: ErrUnavailable}
		}
	}()
	ctx, cancel := context.WithDeadline(c.ctx, deadline)
	defer cancel()
	next = base
	out := capture{actor: a, call: c}
	var turn Turn
	if a.def.Alarm != nil && a.generation != (store.ID{}) {
		turn.alarm = &alarmState{actor: a, head: &next, readOnly: c.method.ReadOnly}
	}
	if a.def.Streams != nil {
		turn.hub = &a.hub
		turn.reserveEphemeral = func(n int) bool { return a.reserve(c, n) }
		if !c.method.ReadOnly {
			turn.reserveEvent = turn.reserveEphemeral
		}
	}
	invoke := func(tx sqlite.Tx) error {
		turn.SQL = tx
		c.ran = true
		a.m.tel.LocalTurns.Inc()
		response, err := c.method.Handle(ctx, &turn, c.req)
		if errors.Is(err, ErrMoved) {
			return ErrUnavailable // admission errors must never originate in user code
		}
		if turn.aborted {
			if c.method.alarmHint != "" {
				return errAlarmAbort
			}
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
		// The handler or its effect may retain and mutate the original.
		r.response, r.effects, r.ephemeral = proto.CloneOf(response), turn.effects, turn.ephemeral
		return nil
	}
	if c.method.ReadOnly {
		if base.Schema < uint32(len(a.def.Migrations)) && !c.method.storedSchema {
			r.err = db.Preview(ctx, func(tx sqlite.Tx) error {
				return a.migrate(ctx, tx, base.Schema, deadline)
			}, invoke)
		} else {
			_, r.err = db.Read(ctx, invoke)
		}
		r.err = storageFull(r.err)
		return r, nil, base
	}
	pos, err := db.Turn(ctx, &out, func(tx sqlite.Tx) error {
		if c.method.alarmHint != "" {
			// Completing this exact schedule is its own idempotency check.
			if base.Alarm != c.method.alarmHint {
				return errStaleAlarm
			}
			return a.mutate(ctx, tx, base, &next, deadline, invoke)
		}
		// The handler receives c.req: take the key before it runs.
		key := c.req.IdempotencyKey
		replayed, fingerprint, err := a.replay(ctx, tx, c, base)
		if err != nil {
			return err
		}
		if replayed != nil {
			r.response = replayed
			return nil
		}
		if a.def.IdempotencyWindow > 0 {
			if err := ensureRequestMeta(ctx, tx); err != nil {
				return err
			}
			if err := pruneRequests(ctx, tx, time.Now().Add(-a.def.IdempotencyWindow).UnixNano()); err != nil {
				return err
			}
		}
		if err := a.mutate(ctx, tx, base, &next, deadline, invoke); err != nil {
			return err
		}
		return a.remember(ctx, tx, key, fingerprint, r.response)
	})
	if err != nil {
		return result{err: storageFull(err)}, nil, base
	}
	next.Pos = pos
	r.events = turn.events
	return r, out.Bytes(), next
}

// storageFull names an error that only says SQLite ran out of space. A broken
// database, a failed migration and an alarm attempt keep their own handling.
func storageFull(err error) error {
	switch {
	case !sqlite.IsFull(err), errors.Is(err, sqlite.ErrBroken), errors.Is(err, errAlarmHandler):
		return err
	case errors.Is(err, ErrMigration):
		return ErrMigration
	default:
		return ErrStorageFull
	}
}

// replay returns the response recorded for the request's key, or nil and the
// request's fingerprint when the key is new.
func (a *instance) replay(ctx context.Context, tx sqlite.Tx, c *call, base Head) (*Response, []byte, error) {
	// Include method, payload and canonicalized metadata, not just the key.
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(c.req)
	if err != nil {
		return nil, nil, ErrInvalid
	}
	sum := sha256.Sum256(raw)
	var stored, payload []byte
	if base.Pos.IsZero() && a.m.opts.Durability.OpenFresh {
		err = sql.ErrNoRows
	} else {
		err = tx.QueryRowContext(ctx, "SELECT fingerprint, result FROM _do_requests WHERE key=?", c.req.IdempotencyKey).Scan(&stored, &payload)
	}
	if err == nil {
		if !bytes.Equal(stored, sum[:]) {
			return nil, nil, ErrConflict
		}
		if !a.reserve(c, len(payload)) {
			return nil, nil, ErrOverloaded
		}
		a.m.tel.Replays.Inc()
		response := &Response{}
		if err := proto.Unmarshal(payload, response); err != nil {
			return nil, nil, err
		}
		return response, nil, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, nil, err
	}
	return nil, sum[:], nil
}

// mutate runs invoke as a write: it creates a deferred request table, applies
// pending migrations, recording the new version in next, and checks that the
// handler left the schema version alone.
func (a *instance) mutate(ctx context.Context, tx sqlite.Tx, base Head, next *Head, deadline time.Time, invoke func(sqlite.Tx) error) error {
	if base.Pos.IsZero() && a.m.opts.Durability.OpenFresh {
		if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS _do_requests (
			key TEXT PRIMARY KEY, fingerprint BLOB NOT NULL, result BLOB NOT NULL
		) WITHOUT ROWID`); err != nil {
			return err
		}
	}
	// Upgrade on the first new mutation, never on a read or key replay.
	if base.Schema < uint32(len(a.def.Migrations)) {
		if err := a.migrate(ctx, tx, base.Schema, deadline); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "PRAGMA optimize"); err != nil {
			if ctx.Err() != nil {
				return ctx.Err() // the caller gave up during the migration
			}
			return ErrUnavailable
		}
		next.Schema = uint32(len(a.def.Migrations))
	}
	if err := invoke(tx); err != nil {
		return err
	}
	var actual uint32
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&actual); err != nil || actual != next.Schema {
		return ErrUnavailable
	}
	return nil
}

// remember records the response under the key, in the mutation's transaction.
func (a *instance) remember(ctx context.Context, tx sqlite.Tx, key string, fingerprint []byte, response *Response) error {
	payload, err := proto.Marshal(response)
	if err != nil {
		return err
	}
	if payload == nil {
		payload = []byte{}
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO _do_requests VALUES(?,?,?)", key, fingerprint, payload); err != nil {
		return err
	}
	if a.def.IdempotencyWindow > 0 {
		_, err = tx.ExecContext(ctx, "INSERT OR REPLACE INTO _do_request_meta(key, created_ns) VALUES(?,?)", key, time.Now().UnixNano())
	}
	return err
}

func ensureRequestMeta(ctx context.Context, tx sqlite.Tx) error {
	if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS _do_request_meta (
		key TEXT PRIMARY KEY, created_ns INTEGER NOT NULL
	) WITHOUT ROWID`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS _do_request_meta_created ON _do_request_meta(created_ns)`); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS _do_request_watermark (
		id INTEGER PRIMARY KEY CHECK (id=1), cutoff_ns INTEGER NOT NULL
	)`)
	return err
}

func pruneRequests(ctx context.Context, tx sqlite.Tx, cutoffNS int64) error {
	var prev int64
	if err := tx.QueryRowContext(ctx, "SELECT cutoff_ns FROM _do_request_watermark WHERE id=1").Scan(&prev); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if cutoffNS < prev {
		cutoffNS = prev
	}
	if _, err := tx.ExecContext(ctx, "INSERT OR REPLACE INTO _do_request_watermark(id, cutoff_ns) VALUES(1,?)", cutoffNS); err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, "SELECT key FROM _do_request_meta WHERE created_ns < ? LIMIT 16", cutoffNS)
	if err != nil {
		return err
	}
	var expired []string
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			rows.Close()
			return err
		}
		expired = append(expired, k)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, k := range expired {
		if _, err := tx.ExecContext(ctx, "DELETE FROM _do_requests WHERE key=?", k); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM _do_request_meta WHERE key=?", k); err != nil {
			return err
		}
	}
	return nil
}

func (a *instance) acquire(ctx context.Context, path string, schema uint32) (Session, Head, error) {
	if a.coldHint == "" {
		return a.m.pub.Acquire(ctx, a.key, path, schema)
	}
	p := a.m.caps.alarms
	if p == nil {
		return nil, Head{}, ErrUnavailable
	}
	return p.AcquireAlarm(ctx, a.key, path, schema, a.coldHint)
}
