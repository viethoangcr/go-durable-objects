package actor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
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

// errTurnTooLarge is an errCaptureBudget that no other pending work caused.
var errTurnTooLarge = fmt.Errorf("%w: the turn is too large", errCaptureBudget)

// errHandlerAuth masks auth sentinels returned by handlers as an ordinary
// rolled-back failure. ErrUnavailable would evict the actor instead.
var errHandlerAuth = errors.New("handler returned an auth error")

type capture struct {
	bytes.Buffer
	actor *instance
	call  *call
}

func (w *capture) Write(p []byte) (int, error) {
	if !w.actor.reserve(w.call, len(p)) {
		if w.actor.tooLarge(w.call, len(p)) {
			return 0, errTurnTooLarge
		}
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

func dirSize(dir string) (size int64, err error) {
	err = filepath.WalkDir(dir, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		size += info.Size()
		return nil
	})
	return size, err
}

func (a *instance) run() {
	failure := ErrUnavailable
	defer func() { a.finish(failure) }()
	dir, err := os.MkdirTemp(a.m.opts.Dir, "actor-*")
	if err != nil {
		return
	}
	defer func() {
		if err := os.RemoveAll(dir); err != nil {
			a.m.tel.Log().Error("actor directory not removed", "namespace", a.key.Namespace, "actor", a.key.ID, "error", err)
			// Leave the leaked bytes charged until process restart, or everything
			// that was charged if they cannot be counted.
			left, err := dirSize(dir)
			a.m.mu.Lock()
			if err == nil {
				a.disk -= left
				a.actualDisk -= left
			} else {
				a.disk = 0
				a.actualDisk = 0
			}
			a.m.mu.Unlock()
		}
	}()
	path := filepath.Join(dir, "db.sqlite")
	ctx, cancel := context.WithTimeout(a.m.loading, a.m.opts.Admission.ActivationTimeout)
	defer cancel()
	maxSchema := uint32(len(a.def.Migrations))
	acquireStart := time.Now()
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
	a.loggedSize = sizeLevel(a.m.lastKnownSize[a.key])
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

	// An absent actor publishes nothing here, so cold reads of it cost no PUTs.
	// Its first mutation creates every table.
	var version uint32
	if err := db.Preview(ctx, func(tx sqlite.Tx) error {
		return tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version)
	}, func(sqlite.Tx) error { return nil }); err != nil || version != head.Schema {
		return
	}
	cancel()
	a.releaseWarmSlot()
	active := db
	db = nil // loop owns this and any reopened handles
	failure = a.loop(path, active, session, caps, head)
}

// migrate runs until the turn's deadline even if the caller gives up, since
// every other caller would have to start it again.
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
	var turn Turn
	defer func() {
		if v := recover(); v != nil {
			if !turn.aborted {
				logPanic(a.m.tel.Log(), "handler panicked", v,
					"namespace", a.key.Namespace, "actor", a.key.ID, "method", c.req.GetMethod())
			}
			r = result{err: ErrUnavailable}
		}
	}()
	ctx, cancel := context.WithDeadline(c.ctx, deadline)
	defer cancel()
	next = base
	out := capture{actor: a, call: c}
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
	started := false
	var handlerErr error // before it is masked for the caller
	invoke := func(tx sqlite.Tx) error {
		turn.SQL = SQL{tx}
		started, c.ran = true, true
		a.m.tel.LocalTurns.Inc()
		response, err := c.method.Handle(ctx, &turn, c.req)
		handlerErr = err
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
	defer func() {
		// Before the handler starts, only the runtime or a migration can fail.
		if started && !turn.aborted {
			a.logTurnFailure(c, handlerErr, r.err)
		}
	}()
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
	var checkedPrune, pruned bool
	pos, err := db.Turn(ctx, &out, func(tx sqlite.Tx) error {
		checkedPrune, pruned = false, false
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
			var perr error
			pruned, perr = a.maybePruneRequests(ctx, tx)
			if perr != nil {
				return perr
			}
			checkedPrune = true
		}
		if err := a.mutate(ctx, tx, base, &next, deadline, invoke); err != nil {
			return err
		}
		return a.remember(ctx, tx, key, fingerprint, r.response)
	})
	if err != nil {
		return result{err: storageFull(err)}, nil, base
	}
	a.recordPrune(checkedPrune, pruned)
	next.Pos = pos
	r.events = turn.events
	return r, out.Bytes(), next
}

func (a *instance) maybePruneRequests(ctx context.Context, tx sqlite.Tx) (bool, error) {
	if err := ensureRequestMeta(ctx, tx); err != nil {
		return false, err
	}
	cutoff := time.Now().Add(-a.def.IdempotencyWindow).UnixNano()
	return pruneRequests(ctx, tx, cutoff, a.def.IdempotencyWindow, a.writesSincePrune)
}

func (a *instance) recordPrune(checked, pruned bool) {
	if !checked {
		return
	}
	if pruned {
		a.writesSincePrune = 0
		return
	}
	a.writesSincePrune++
}

// storageFull names an error that only says SQLite ran out of space.
func storageFull(err error) error {
	if sqlite.IsFull(err) && !errors.Is(err, sqlite.ErrBroken) {
		return ErrStorageFull
	}
	return err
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
	if base.Pos.IsZero() {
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
	if base.Pos.IsZero() {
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
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&actual); err != nil {
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	if actual != next.Schema {
		return fmt.Errorf("%w: user_version is %d instead of %d: the handler changed it, or SQLite rolled the turn back",
			ErrUnavailable, actual, next.Schema)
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

const (
	pruneWriteStride = 32
	pruneBatchLimit  = 64
)

func pruneRequests(ctx context.Context, tx sqlite.Tx, cutoffNS int64, window time.Duration, writesSincePrune int) (bool, error) {
	var prev int64
	err := tx.QueryRowContext(ctx, "SELECT cutoff_ns FROM _do_request_watermark WHERE id=1").Scan(&prev)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	stride := max(time.Millisecond, min(time.Minute, window/60))
	if err == nil && cutoffNS < prev+stride.Nanoseconds() && writesSincePrune < pruneWriteStride {
		return false, nil
	}
	if cutoffNS < prev {
		cutoffNS = prev
	}
	if _, err := tx.ExecContext(ctx, "INSERT OR REPLACE INTO _do_request_watermark(id, cutoff_ns) VALUES(1,?)", cutoffNS); err != nil {
		return false, err
	}
	rows, err := tx.QueryContext(ctx, "SELECT key FROM _do_request_meta WHERE created_ns < ? LIMIT ?", cutoffNS, pruneBatchLimit)
	if err != nil {
		return false, err
	}
	var expired []string
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			rows.Close()
			return false, err
		}
		expired = append(expired, k)
	}
	if err := rows.Close(); err != nil {
		return false, err
	}
	for _, k := range expired {
		if _, err := tx.ExecContext(ctx, "DELETE FROM _do_requests WHERE key=?", k); err != nil {
			return false, err
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM _do_request_meta WHERE key=?", k); err != nil {
			return false, err
		}
	}
	return true, nil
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
