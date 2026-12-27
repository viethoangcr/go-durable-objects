// Package sqlite owns one actor's single-writer SQLite working copy. The actor
// serializes all calls; bucket I/O and durability waits belong outside it.
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/mattn/go-sqlite3"
	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
)

const checkpointBytes = 8 << 20

// A checkpointed database, a transaction dirtying every page once, and
// headroom for the previous WAL prefix, frame headers, SHM and bootstrap.
const MaxWorkingSet = 2*ltxlog.MaxPages*ltxlog.PageSize + 32<<20

// ReserveGrowth runs on open and after each truncating checkpoint. Disable
// dirty page spills so repeated updates cannot write unbounded WAL frames
// within a turn. The WAL capture limit alone is a post-commit check.
func (d *DB) ReserveGrowth(ctx context.Context, reserve func(int64) error) error {
	return d.ReserveGrowthStep(ctx, 32<<20, reserve)
}

// ReserveGrowthStep reserves up to step bytes of growth headroom (clamped to
// [2 MiB, 32 MiB]) on open and after each truncating checkpoint.
func (d *DB) ReserveGrowthStep(ctx context.Context, step int64, reserve func(int64) error) error {
	if step <= 0 || step > 32<<20 {
		step = 32 << 20
	}
	if step < 2<<20 {
		step = 2 << 20
	}
	var pages int64
	if err := d.conn.QueryRowContext(ctx, "PRAGMA page_count").Scan(&pages); err != nil {
		return err
	}
	limit := min(ltxlog.MaxPages, pages+step/ltxlog.PageSize)
	if err := reserve(2*limit*ltxlog.PageSize + step); err != nil {
		return err
	}
	if _, err := d.conn.ExecContext(ctx, "PRAGMA temp_store=MEMORY; PRAGMA cache_spill=OFF"); err != nil {
		return err
	}
	var actual int64
	if err := d.conn.QueryRowContext(ctx, fmt.Sprintf("PRAGMA max_page_count=%d", limit)).Scan(&actual); err != nil {
		return err
	}
	if actual != limit {
		return errors.New("failed to set reserved page ceiling")
	}
	// New pages also occupy WAL frames. Renew small reservations while at
	// least half a step of growth is still available for the next turn.
	d.checkpointLimit = min(checkpointBytes, step/2)
	return nil
}

var (
	ErrBroken  = errors.New("SQLite incarnation must be discarded")
	ErrPending = errors.New("durable position does not match captured WAL")
)

type DB struct {
	path            string
	pool            *sql.DB
	conn            *sql.Conn
	wal             *os.File
	shm             *os.File
	tail            tail
	tracker         *ltxlog.Tracker
	inTurn          bool
	readOnly        bool
	broken          bool
	checkpointLimit int64
}

// Open accepts an empty directory's new DB path or a verified restore/idle
// copy. Never recover speculative state from a previous process's WAL.
func Open(ctx context.Context, path string, head ltx.Pos) (_ *DB, err error) {
	path, err = filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	for _, suffix := range []string{"-wal", "-shm", "-journal"} {
		if _, err := os.Lstat(path + suffix); !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("unexpected or inaccessible SQLite sidecar %s", suffix)
		}
	}
	tracker, err := ltxlog.Open(path, head)
	if err != nil {
		return nil, err
	}
	u := url.URL{Scheme: "file", Path: path, RawQuery: "_txlock=immediate&_busy_timeout=0&_foreign_keys=on&_synchronous=NORMAL"}
	pool, err := sql.Open("sqlite3", u.String())
	if err != nil {
		return nil, err
	}
	pool.SetMaxOpenConns(1)
	d := &DB{path: path, pool: pool, tracker: tracker, checkpointLimit: checkpointBytes}
	defer func() {
		if err != nil {
			d.Discard()
		}
	}()
	if d.conn, err = pool.Conn(ctx); err != nil {
		return nil, err
	}
	if head.IsZero() {
		if _, err = d.conn.ExecContext(ctx, "PRAGMA page_size=4096; PRAGMA auto_vacuum=INCREMENTAL"); err != nil {
			return nil, err
		}
	}
	var mode string
	if err = d.conn.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&mode); err != nil {
		return nil, err
	}
	if mode != "wal" {
		return nil, fmt.Errorf("unexpected SQLite journal mode: %s", mode)
	}
	if _, err = d.conn.ExecContext(ctx, "PRAGMA wal_autocheckpoint=0; PRAGMA cache_size=-128; PRAGMA mmap_size=4194304"); err != nil {
		return nil, err
	}
	var pageSize, maxPages int
	if err = d.conn.QueryRowContext(ctx, "PRAGMA page_size").Scan(&pageSize); err != nil {
		return nil, err
	}
	if err = d.conn.QueryRowContext(ctx, fmt.Sprintf("PRAGMA max_page_count=%d", ltxlog.MaxPages)).Scan(&maxPages); err != nil {
		return nil, err
	}
	if pageSize != ltxlog.PageSize || maxPages != ltxlog.MaxPages {
		return nil, errors.New("unsupported SQLite page size or page limit")
	}
	err = d.conn.Raw(func(driverConn any) error {
		c := driverConn.(*sqlite3.SQLiteConn)
		c.RegisterAuthorizer(d.authorize)
		// An implicit rollback (e.g. INSERT OR ROLLBACK) must not let a
		// handler continue with independent autocommit writes.
		c.RegisterCommitHook(func() int {
			if d.inTurn {
				return 1
			}
			return 0
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return d, nil
}

// OpenLocal opens a local-only SQLite working copy without LTX WAL capture,
// used by SQL-backed ephemeral actors. It keeps the same single-writer
// transaction authorizer and commit-hook safety invariants as Open.
func OpenLocal(ctx context.Context, path string) (_ *DB, err error) {
	path, err = filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	u := url.URL{Scheme: "file", Path: path, RawQuery: "_txlock=immediate&_busy_timeout=0&_foreign_keys=on&_synchronous=NORMAL"}
	pool, err := sql.Open("sqlite3", u.String())
	if err != nil {
		return nil, err
	}
	pool.SetMaxOpenConns(1)
	d := &DB{path: path, pool: pool, checkpointLimit: checkpointBytes}
	defer func() {
		if err != nil {
			d.Discard()
		}
	}()
	if d.conn, err = pool.Conn(ctx); err != nil {
		return nil, err
	}
	if _, err = d.conn.ExecContext(ctx, "PRAGMA page_size=4096; PRAGMA auto_vacuum=INCREMENTAL"); err != nil {
		return nil, err
	}
	var mode string
	if err = d.conn.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&mode); err != nil {
		return nil, err
	}
	if mode != "wal" {
		return nil, fmt.Errorf("unexpected SQLite journal mode: %s", mode)
	}
	if _, err = d.conn.ExecContext(ctx, "PRAGMA wal_autocheckpoint=1000; PRAGMA cache_size=-128; PRAGMA mmap_size=4194304"); err != nil {
		return nil, err
	}
	var pageSize, maxPages int
	if err = d.conn.QueryRowContext(ctx, "PRAGMA page_size").Scan(&pageSize); err != nil {
		return nil, err
	}
	if err = d.conn.QueryRowContext(ctx, fmt.Sprintf("PRAGMA max_page_count=%d", ltxlog.MaxPages)).Scan(&maxPages); err != nil {
		return nil, err
	}
	if pageSize != ltxlog.PageSize || maxPages != ltxlog.MaxPages {
		return nil, errors.New("unsupported SQLite page size or page limit")
	}
	err = d.conn.Raw(func(driverConn any) error {
		c := driverConn.(*sqlite3.SQLiteConn)
		c.RegisterAuthorizer(d.authorize)
		c.RegisterCommitHook(func() int {
			if d.inTurn {
				return 1
			}
			return 0
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return d, nil
}

func (d *DB) authorize(op int, name, _, _ string) int {
	if d.inTurn {
		if d.readOnly {
			switch op {
			case sqlite3.SQLITE_READ, sqlite3.SQLITE_SELECT, sqlite3.SQLITE_FUNCTION:
				return sqlite3.SQLITE_OK
			default:
				return sqlite3.SQLITE_DENY
			}
		}
		switch op {
		case sqlite3.SQLITE_TRANSACTION, sqlite3.SQLITE_SAVEPOINT, sqlite3.SQLITE_ATTACH, sqlite3.SQLITE_DETACH:
			return sqlite3.SQLITE_DENY
		case sqlite3.SQLITE_PRAGMA:
			switch strings.ToLower(name) {
			case "user_version", "optimize", "incremental_vacuum", "table_info", "integrity_check", "foreign_key_check":
			default:
				return sqlite3.SQLITE_DENY
			}
		}
	}
	return sqlite3.SQLITE_OK
}

// Tx intentionally does not expose Commit, Rollback or the connection.
type Tx struct{ tx *sql.Tx }

func (tx Tx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return tx.tx.ExecContext(ctx, query, args...)
}

func (tx Tx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return tx.tx.QueryContext(ctx, query, args...)
}

func (tx Tx) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return tx.tx.QueryRowContext(ctx, query, args...)
}

func (d *DB) Pos() ltx.Pos {
	if d.tracker == nil {
		return ltx.Pos{}
	}
	return d.tracker.Pos()
}

// NeedsCheckpoint tells the turn loop to drain speculation before another
// transaction can push the WAL beyond the capture ceiling.
func (d *DB) NeedsCheckpoint() bool { return d.tail.size() > d.checkpointLimit }

// Read uses SQLite's authorizer rather than trusting the method declaration.
func (d *DB) Read(ctx context.Context, fn func(Tx) error) (ltx.Pos, error) {
	d.readOnly = true
	defer func() { d.readOnly = false }()
	return d.Turn(ctx, io.Discard, fn)
}

// Preview lets a first read see initialized tables without committing the
// application schema. Only the setup runs with write permission.
func (d *DB) Preview(ctx context.Context, setup, read func(Tx) error) error {
	rollback := errors.New("discard preview")
	_, err := d.Turn(ctx, io.Discard, func(tx Tx) error {
		if err := setup(tx); err != nil {
			return err
		}
		d.readOnly = true
		defer func() { d.readOnly = false }()
		if err := read(tx); err != nil {
			return err
		}
		return rollback
	})
	if err == rollback {
		return ctx.Err()
	}
	return err
}

// Turn runs one BEGIN IMMEDIATE transaction and writes its LTX to local dst
// before another turn can run. Reads/no-ops emit nothing. The returned position
// is speculative until the caller publishes it by manifest CAS.
func (d *DB) Turn(ctx context.Context, dst io.Writer, fn func(Tx) error) (pos ltx.Pos, err error) {
	if d.broken || d.inTurn {
		return ltx.Pos{}, ErrBroken
	}
	if err := ctx.Err(); err != nil {
		return d.Pos(), err
	}
	// Keep rollback on this goroutine: automatic context rollback could
	// otherwise race the transaction authorizer and post-commit capture.
	tx, err := d.conn.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return d.Pos(), err
	}
	defer func() {
		d.inTurn = false
		if rollbackErr := tx.Rollback(); rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
			d.broken = true
			pos = ltx.Pos{}
			err = errors.Join(ErrBroken, err, rollbackErr)
		}
	}()
	d.inTurn = true
	if err := fn(Tx{tx}); err != nil {
		return d.Pos(), err
	}
	d.inTurn = false
	if err := ctx.Err(); err != nil {
		return d.Pos(), err
	}
	// Any error or panic from here on could leave an uncaptured commit.
	d.broken = true
	if err := tx.Commit(); err != nil {
		return ltx.Pos{}, errors.Join(ErrBroken, err)
	}
	if !d.readOnly && d.tracker != nil {
		if err := d.capture(dst); err != nil {
			return ltx.Pos{}, errors.Join(ErrBroken, err)
		}
	}
	d.broken = false
	return d.Pos(), nil
}

func (d *DB) capture(dst io.Writer) error {
	if d.wal == nil {
		var err error
		if d.wal, err = os.Open(d.path + "-wal"); err != nil {
			return err
		}
		if d.shm, err = os.Open(d.path + "-shm"); err != nil {
			return err
		}
	}
	bp := walBufPool.Get().(*[]byte)
	pages, commit, buf, err := d.tail.captureWithBuf(d.wal, d.shm, *bp)
	defer func() {
		if cap(buf) > 0 && cap(buf) <= 256<<10 {
			*bp = buf[:0]
			walBufPool.Put(bp)
		}
	}()
	if err != nil || commit == 0 {
		return err
	}
	return d.tracker.Encode(dst, commit, pages)
}

// Checkpoint is called with the latest manifest-confirmed position. A partial
// group acknowledgement never permits truncation of later speculative frames.
func (d *DB) Checkpoint(ctx context.Context, durable ltx.Pos) error {
	if d.broken || d.inTurn {
		return ErrBroken
	}
	if durable != d.Pos() {
		return ErrPending
	}
	if !d.NeedsCheckpoint() {
		return nil
	}
	var busy, frames, flushed int
	if err := d.conn.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &frames, &flushed); err != nil {
		d.broken = true
		return errors.Join(ErrBroken, err)
	}
	if busy != 0 || frames != 0 || flushed != 0 {
		d.broken = true
		return fmt.Errorf("%w: incomplete WAL truncation", ErrBroken)
	}
	d.tail = tail{}
	return nil
}

// Close performs a safe idle close. SQLite checkpoints on the last close.
func (d *DB) Close(durable ltx.Pos) error {
	if d.broken || d.inTurn {
		return ErrBroken
	}
	if durable != d.Pos() {
		return ErrPending
	}
	if err := d.Discard(); err != nil {
		return err
	}
	if durable.IsZero() {
		return os.Remove(d.path)
	}
	return nil
}

// CloseLocal checkpoints WAL into the main DB file and closes a local-only
// SQLite handle so the file is self-contained for Tier-1 reopen or handoff.
func (d *DB) CloseLocal() error {
	if d.broken || d.inTurn {
		return ErrBroken
	}
	if d.conn != nil {
		var busy, frames, flushed int
		if err := d.conn.QueryRowContext(context.Background(), "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &frames, &flushed); err != nil {
			d.Discard()
			return errors.Join(ErrBroken, err)
		}
		if busy != 0 {
			d.Discard()
			return fmt.Errorf("%w: local WAL checkpoint busy", ErrBroken)
		}
	}
	return d.Discard()
}

// Discard closes even a broken incarnation. Its caller must discard the
// working directory and restore from the manifest before serving again.
func (d *DB) Discard() error {
	d.broken = true
	var err error
	if d.conn != nil {
		err = d.conn.Close()
		d.conn = nil
	}
	err = errors.Join(err, d.pool.Close())
	if d.wal != nil {
		err = errors.Join(err, d.wal.Close())
		d.wal = nil
	}
	if d.shm != nil {
		err = errors.Join(err, d.shm.Close())
		d.shm = nil
	}
	return err
}
