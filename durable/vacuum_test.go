package durable

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

// Another node must restore what a vacuumed actor published, both from the
// batches that shrank it and from a snapshot taken after them.
func TestRestoreVacuumedActor(t *testing.T) {
	method := func(read bool, query string) actor.Method {
		return actor.Method{ReadOnly: read, Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
			var n int
			err := turn.SQL.QueryRowContext(ctx, query).Scan(&n)
			return &actor.Response{Payload: []byte(strconv.Itoa(n))}, err
		}}
	}
	registry := actor.Registry{testKey.Namespace: {
		// Rows left behind, and their index entries, must move with the vacuum.
		Migrations: []string{`CREATE TABLE t(id INTEGER PRIMARY KEY, x);
			WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1000)
				INSERT INTO t SELECT i, randomblob(4000) FROM n;
			DELETE FROM t WHERE id<950;
			CREATE UNIQUE INDEX tx ON t(x)`},
		Methods: map[string]actor.Method{
			"add": method(false, "INSERT INTO t VALUES(NULL, randomblob(10)) RETURNING id"),
			"get": method(true, "SELECT count(DISTINCT x) FROM t"),
		},
	}}
	start := func(st *storetest.Memory) (*Publisher, *actor.Manager) {
		t.Helper()
		p := node(t, st, 20*time.Second)
		p.ratio = 1 // keep an image to snapshot
		m, err := actor.NewManager(registry, p, actor.Options{Dir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(m.Close)
		return p, m
	}
	st := storetest.New(time.Now)
	p, m := start(st)
	for i := range 4 {
		expect(t, m, strconv.Itoa(i), strconv.Itoa(1001+i))
	}
	if pages := resident(t, p).tracker.Pages(); pages > 300 {
		t.Fatalf("not vacuumed: %d pages", pages)
	}
	m.Close()
	p.Close()

	p, m = start(st)
	expect(t, m, "", "55")
	if err := compact(t.Context(), resident(t, p)); err != nil {
		t.Fatal(err)
	}
	m.Close()
	p.Close()

	_, m = start(st)
	expect(t, m, "", "55")
}
