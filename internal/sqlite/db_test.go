package sqlite

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mattn/go-sqlite3"
	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
)

func openDB(t testing.TB, path string, pos ltx.Pos) *DB {
	t.Helper()
	db, err := Open(t.Context(), path, pos)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Discard() })
	return db
}

func exec(ctx context.Context, query string) func(Tx) error {
	return func(tx Tx) error {
		_, err := tx.ExecContext(ctx, query)
		return err
	}
}

func write(t testing.TB, db *DB, query string) []byte {
	t.Helper()
	pre := db.Pos()
	var out bytes.Buffer
	pos, err := db.Turn(t.Context(), &out, exec(t.Context(), query))
	if err != nil {
		t.Fatal(err)
	}
	dec := ltx.NewDecoder(bytes.NewReader(out.Bytes()))
	if err := dec.Verify(); err != nil {
		t.Fatal(err)
	}
	h := dec.Header()
	if h.PreApplyPos() != pre || pos.TXID != pre.TXID+1 || pos != dec.PostApplyPos() || pos != db.Pos() {
		t.Fatalf("bad LTX progression: %s -> %s (encoded %s)", pre, pos, dec.PostApplyPos())
	}
	return out.Bytes()
}

func checkInt(t testing.TB, db *DB, query string, want int) {
	t.Helper()
	var got int
	ctx := t.Context()
	pre := db.Pos()
	var buf bytes.Buffer
	pos, err := db.Turn(ctx, &buf, func(tx Tx) error {
		return tx.QueryRowContext(ctx, query).Scan(&got)
	})
	if err != nil || pos != pre || buf.Len() != 0 || got != want {
		t.Fatalf("%s: got %d, want %d; pos=%s output=%d err=%v", query, got, want, pos, buf.Len(), err)
	}
}

func restore(t testing.TB, path string, pos ltx.Pos, batches ...[]byte) {
	t.Helper()
	next := func() (io.ReadCloser, error) {
		if len(batches) == 0 {
			return nil, io.EOF
		}
		r := bytes.NewReader(batches[0])
		batches = batches[1:]
		return io.NopCloser(r), nil
	}
	if err := ltxlog.Restore(t.Context(), path, pos, next); err != nil {
		t.Fatal(err)
	}
	checkDB(t, path, pos)
}

func checkDB(t testing.TB, path string, pos ltx.Pos) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sum, err := ltx.ChecksumReader(f, ltxlog.PageSize)
	if err != nil || sum != pos.PostApplyChecksum {
		t.Fatalf("database checksum: %s want %s (%v)", sum, pos.PostApplyChecksum, err)
	}
	db := openDB(t, path, pos)
	var result string
	if err := db.conn.QueryRowContext(t.Context(), "PRAGMA integrity_check").Scan(&result); err != nil || result != "ok" {
		t.Fatalf("integrity_check: %q, %v", result, err)
	}
	if err := db.Close(pos); err != nil {
		t.Fatal(err)
	}
}

func TestTransactionBoundaries(t *testing.T) {
	ctx := t.Context()
	db := openDB(t, filepath.Join(t.TempDir(), "actor.sqlite"), ltx.Pos{})
	for name, want := range map[string]string{
		"journal_mode": "wal", "synchronous": "1", "wal_autocheckpoint": "0",
		"busy_timeout": "0", "cache_size": "-128", "foreign_keys": "1",
	} {
		var got string
		if err := db.conn.QueryRowContext(ctx, "PRAGMA "+name).Scan(&got); err != nil || got != want {
			t.Fatalf("%s=%q, want %q: %v", name, got, want, err)
		}
	}
	checkInt(t, db, "SELECT 1", 1)
	write(t, db, "CREATE TABLE items(id INTEGER PRIMARY KEY, data BLOB); INSERT INTO items VALUES(1, 'one')")
	first := db.Pos()
	for _, query := range []string{
		"/*ok*/ BEGIN", "SELECT 1; COMMIT", "SAVEPOINT actor", "ROLLBACK", "END",
		"PRAGMA wal_checkpoint(TRUNCATE)", "PRAGMA wal_autocheckpoint=1", "ATTACH ':memory:' AS extra",
	} {
		var out bytes.Buffer
		if pos, err := db.Turn(ctx, &out, exec(ctx, query)); err == nil || pos != first || out.Len() != 0 {
			t.Fatalf("%s escaped runtime transaction: %s, %v", query, pos, err)
		}
	}
	var out bytes.Buffer
	failure := errors.New("rollback")
	_, err := db.Turn(ctx, &out, func(tx Tx) error {
		// Spill into the WAL, then roll back. A later short transaction
		// must not consume leftover uncommitted frames past mxFrame.
		if _, err := tx.ExecContext(ctx, "INSERT INTO items VALUES(2, zeroblob(500000))"); err != nil {
			return err
		}
		return failure
	})
	if !errors.Is(err, failure) || out.Len() != 0 {
		t.Fatalf("rollback: %v, output=%d", err, out.Len())
	}
	func() {
		defer func() {
			if recover() != failure {
				t.Fatal("panic not propagated")
			}
		}()
		db.Turn(ctx, &out, func(tx Tx) error {
			if _, err := tx.ExecContext(ctx, "DELETE FROM items"); err != nil {
				t.Fatal(err)
			}
			panic(failure)
		})
	}()
	checkInt(t, db, "SELECT count(*) FROM items", 1)
	if pos, err := db.Turn(ctx, &out, exec(ctx, "UPDATE items SET data='x' WHERE 0")); err != nil || pos != first || out.Len() != 0 {
		t.Fatalf("no-op: %s output=%d err=%v", pos, out.Len(), err)
	}
	write(t, db, "INSERT INTO items VALUES(3,'three')")
	checkInt(t, db, "SELECT sum(id) FROM items", 4)
	if err := db.Close(db.Pos()); err != nil {
		t.Fatal(err)
	}
	checkDB(t, db.path, db.Pos())
}

func TestSmallGrowthReserveRenewsBeforePageCeiling(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "actor.sqlite"), ltx.Pos{})
	reserve := func() {
		if err := db.ReserveGrowthStep(t.Context(), 2<<20, func(int64) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	reserve()
	write(t, db, "CREATE TABLE items(data BLOB)")
	for range 10 {
		write(t, db, "INSERT INTO items VALUES(zeroblob(262144))")
		if db.NeedsCheckpoint() {
			if err := db.Checkpoint(t.Context(), db.Pos()); err != nil {
				t.Fatal(err)
			}
			reserve()
		}
	}
	checkInt(t, db, "SELECT count(*) FROM items", 10)
}

func TestCaptureCheckpointAndIdleReopen(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "actor.sqlite")
	db := openDB(t, path, ltx.Pos{})
	first := write(t, db, "CREATE TABLE items(id INTEGER PRIMARY KEY, data BLOB); PRAGMA user_version=1")
	old := db.Pos()
	if err := db.Checkpoint(ctx, old); err != nil || db.tail.frames == 0 {
		t.Fatalf("small WAL was truncated: %v", err)
	}
	large := write(t, db, "INSERT INTO items VALUES(1, zeroblob(9000000))")
	prev := db.tail
	if prev.size() <= checkpointBytes {
		t.Fatal("large transaction did not exceed threshold")
	}
	wrong := db.Pos()
	wrong.PostApplyChecksum ^= 1
	for _, stale := range []ltx.Pos{old, wrong} {
		if err := db.Checkpoint(ctx, stale); !errors.Is(err, ErrPending) {
			t.Fatalf("premature checkpoint: %v", err)
		}
		if err := db.Close(stale); !errors.Is(err, ErrPending) {
			t.Fatalf("premature close: %v", err)
		}
	}
	if err := db.Checkpoint(ctx, db.Pos()); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(path + "-wal"); err != nil || info.Size() != 0 {
		t.Fatalf("WAL not truncated: %v, %v", info, err)
	}
	checkInt(t, db, "SELECT count(*) FROM items", 1)
	after := write(t, db, "INSERT INTO items VALUES(2, 'new')")
	if db.tail.salt == prev.salt || db.tail.frames >= prev.frames {
		t.Fatal("new WAL generation not detected")
	}
	head := db.Pos()
	if err := db.Close(head); err != nil {
		t.Fatal(err)
	}
	checkDB(t, path, head)
	db = openDB(t, path, head)
	checkInt(t, db, "PRAGMA user_version", 1)
	reopened := write(t, db, "UPDATE items SET data='updated' WHERE id=2")
	if err := db.Close(db.Pos()); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(t.TempDir(), "restored.sqlite")
	restore(t, dst, db.Pos(), first, large, after, reopened)
	got, err := os.ReadFile(dst)
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("replayed database differs from last-close SQLite file: %v", err)
	}
}

// The replayed batches must give the same smaller file, whatever the vacuum moved.
func TestVacuum(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "db"), ltx.Pos{})
	vacuum := func() []byte {
		t.Helper()
		if err := db.Checkpoint(t.Context(), db.Pos()); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		due, err := db.VacuumDue(t.Context())
		if due {
			_, err = db.Vacuum(t.Context(), &out)
		}
		if err != nil {
			t.Fatal(err)
		}
		return out.Bytes()
	}
	batches := [][]byte{
		write(t, db, "CREATE TABLE t(id INTEGER PRIMARY KEY, x)"),
		write(t, db, `WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1600)
			INSERT INTO t SELECT i, randomblob(4000) FROM n`),
		write(t, db, "DELETE FROM t WHERE id%8=0"), // 200 rows
	}
	if vacuum() != nil {
		t.Fatal("vacuumed less than 1 MiB of free pages")
	}
	batches = append(batches, write(t, db, "DELETE FROM t WHERE id%8=1 AND id<1200")) // 150 more
	if vacuum() != nil {
		t.Fatal("vacuumed less than a quarter of the file")
	}
	batches = append(batches, write(t, db, "DELETE FROM t WHERE id%8<4"))
	// After a huge write, another transaction could exceed the capture limit.
	limit := db.checkpointLimit
	db.checkpointLimit = -1
	if vacuum() != nil {
		t.Fatal("vacuumed while the WAL needs a checkpoint")
	}
	db.checkpointLimit = limit
	before := pageCount(t, db)
	batches = append(batches, vacuum())
	if freed := before - pageCount(t, db); freed < vacuumPages {
		t.Fatalf("one vacuum freed %d pages, want %d", freed, vacuumPages)
	}
	if err := db.Close(db.Pos()); err != nil {
		t.Fatal(err)
	}
	checkDB(t, db.path, db.Pos())
	restore(t, filepath.Join(t.TempDir(), "db"), db.Pos(), batches...)
}

func pageCount(t *testing.T, db *DB) int {
	t.Helper()
	var n int
	if err := db.conn.QueryRowContext(t.Context(), "PRAGMA page_count").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

type failedOutput struct{}

func (failedOutput) Write([]byte) (int, error) { return 0, io.ErrShortWrite }

func TestCaptureFailurePoisonsInstance(t *testing.T) {
	ctx := t.Context()
	db := openDB(t, filepath.Join(t.TempDir(), "db"), ltx.Pos{})
	_, err := db.Turn(ctx, failedOutput{}, exec(ctx, "CREATE TABLE t(x)"))
	if !errors.Is(err, ErrBroken) || !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("capture error: %v", err)
	}
	if _, err := db.Turn(ctx, io.Discard, exec(ctx, "SELECT 1")); !errors.Is(err, ErrBroken) {
		t.Fatalf("read after broken commit: %v", err)
	}
}

func TestImplicitRollbackCannotEscapeTurn(t *testing.T) {
	ctx := t.Context()
	db := openDB(t, filepath.Join(t.TempDir(), "db"), ltx.Pos{})
	write(t, db, "CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1)")
	pos := db.Pos()
	var out bytes.Buffer
	_, err := db.Turn(ctx, &out, func(tx Tx) error {
		if _, err := tx.ExecContext(ctx, "INSERT OR ROLLBACK INTO t VALUES(1)"); err == nil {
			t.Fatal("expected constraint failure")
		}
		_, err := tx.ExecContext(ctx, "INSERT INTO t VALUES(2)")
		return err
	})
	if err == nil || out.Len() != 0 || db.Pos() != pos {
		t.Fatalf("implicit rollback escaped capture: %v", err)
	}
	if err := db.Discard(); err != nil {
		t.Fatal(err)
	}
	checkDB(t, db.path, pos)
}

func TestOpenRejectsStaleCache(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "db")
	db := openDB(t, path, ltx.Pos{})
	write(t, db, "CREATE TABLE t(x)")
	head := db.Pos()
	write(t, db, "INSERT INTO t VALUES(1)")
	if err := db.Discard(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(ctx, path, head); !errors.Is(err, ltx.ErrChecksumMismatch) {
		t.Fatalf("accepted speculative data: %v", err)
	}
	if _, err := Open(ctx, path, ltx.Pos{}); err == nil {
		t.Fatal("accepted existing database for a new actor")
	}
	if err := os.WriteFile(path+"-wal", []byte("old process"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(ctx, path, db.Pos()); err == nil {
		t.Fatal("accepted stale sidecar")
	}
}

func BenchmarkHotWrites(b *testing.B) {
	ctx := b.Context()
	db := openDB(b, filepath.Join(b.TempDir(), "db"), ltx.Pos{})
	write(b, db, "CREATE TABLE counter(n); INSERT INTO counter VALUES(0)")
	increment := exec(ctx, "UPDATE counter SET n=n+1")
	b.ReportAllocs()
	for b.Loop() {
		pos, err := db.Turn(ctx, io.Discard, increment)
		if err != nil {
			b.Fatal(err)
		}
		if err := db.Checkpoint(ctx, pos); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "turns/s")
	checkInt(b, db, "SELECT n FROM counter", b.N)
}

// SQLite checks existing rows with a nested PRAGMA quick_check, which the
// authorizer sees like any other statement.
func TestAddCheckedColumn(t *testing.T) {
	db := openDB(t, filepath.Join(t.TempDir(), "actor.sqlite"), ltx.Pos{})
	write(t, db, "CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1)")
	write(t, db, `ALTER TABLE t ADD COLUMN data TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(data));
		ALTER TABLE t ADD COLUMN twice INTEGER NOT NULL GENERATED ALWAYS AS (id*2) VIRTUAL`)
	checkInt(t, db, "SELECT count(*) FROM t WHERE data='{}' AND twice=2", 1)
	_, err := db.Turn(t.Context(), io.Discard, exec(t.Context(), "ALTER TABLE t ADD COLUMN bad INTEGER DEFAULT 0 CHECK(bad>0)"))
	if err == nil || !strings.Contains(err.Error(), "CHECK constraint failed") {
		t.Fatalf("a default that breaks the CHECK: %v", err)
	}
}

// SQLite rolls the whole transaction back when a single-row insert finds no
// space. Later statements in the turn must not escape it, and the database must
// stay usable so that a delete can make room.
func TestFullDatabaseStaysUsable(t *testing.T) {
	ctx := t.Context()
	db := openDB(t, filepath.Join(t.TempDir(), "db"), ltx.Pos{})
	batches := [][]byte{write(t, db, "CREATE TABLE t(id INTEGER PRIMARY KEY, x)")}
	if _, err := db.conn.ExecContext(ctx, "PRAGMA max_page_count=20"); err != nil {
		t.Fatal(err)
	}
	const insert = "INSERT INTO t(x) VALUES(randomblob(3000))"
	var err error
	for err == nil {
		var out bytes.Buffer
		if _, err = db.Turn(ctx, &out, func(tx Tx) error {
			_, err := tx.ExecContext(ctx, insert)
			if err != nil {
				if _, later := tx.ExecContext(ctx, "DELETE FROM t"); later == nil {
					t.Error("a statement ran after the rollback")
				}
			}
			return err
		}); err == nil {
			batches = append(batches, bytes.Clone(out.Bytes()))
		}
	}
	if !IsFull(err) || errors.Is(err, ErrBroken) {
		t.Fatal(err)
	}
	batches = append(batches, write(t, db, "DELETE FROM t WHERE id<3"), write(t, db, insert))
	if err := db.Close(db.Pos()); err != nil {
		t.Fatal(err)
	}
	checkDB(t, db.path, db.Pos())
	restore(t, filepath.Join(t.TempDir(), "db"), db.Pos(), batches...)
}

// SQLite also rolls back by itself on an I/O error, but then the local files
// cannot be trusted, and the actor must restore them.
func TestIOErrorBreaksDatabase(t *testing.T) {
	ctx := t.Context()
	db := openDB(t, filepath.Join(t.TempDir(), "db"), ltx.Pos{})
	write(t, db, "CREATE TABLE t(x)")
	if _, err := db.conn.ExecContext(ctx, "PRAGMA max_page_count=20"); err != nil {
		t.Fatal(err)
	}
	_, err := db.Turn(ctx, io.Discard, func(tx Tx) error {
		// A full disk stands for the I/O error: both end the transaction.
		if _, err := tx.ExecContext(ctx, "INSERT INTO t VALUES(zeroblob(1<<20))"); !IsFull(err) {
			t.Fatal(err)
		}
		return sqlite3.Error{Code: sqlite3.ErrIoErr}
	})
	if !errors.Is(err, ErrBroken) {
		t.Fatalf("I/O error: %v", err)
	}
}
