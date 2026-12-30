package godo

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/viethoangcr/go-durable-objects/actor"
)

func TestAppRefusesBrokenMigrations(t *testing.T) {
	for _, tc := range []struct{ name, sql, want string }{
		{"statement", "ALTER TABLE missing ADD COLUMN n", `namespace "orders": actor: schema migration failed: migration 2: no such table: missing`},
		{"commit", `CREATE TABLE parent(id INTEGER PRIMARY KEY);
			CREATE TABLE late(id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);
			INSERT INTO late VALUES(1)`, "FOREIGN KEY constraint failed"},
		{"page limit", "CREATE TABLE big(b BLOB); INSERT INTO big VALUES(zeroblob(40<<20))", "migration 2: database or disk is full"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := LocalConfig()
			cfg.Actor.Dir = t.TempDir()
			app, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			app.pubFactory = func(context.Context) (actor.Publisher, error) {
				t.Error("storage opened before the migrations were checked")
				return nil, errors.New("unexpected")
			}
			def := testCounterDef()
			def.Migrations = append(def.Migrations, tc.sql)
			if err := app.Register("orders", def); err != nil {
				t.Fatal(err)
			}
			err = app.Start(t.Context())
			if err == nil {
				t.Cleanup(func() { _ = app.Shutdown(context.Background()) })
			}
			if !errors.Is(err, actor.ErrMigration) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Start = %v, want %q", err, tc.want)
			}
			if left, err := os.ReadDir(cfg.Actor.Dir); err != nil || len(left) != 0 {
				t.Fatalf("dry run left %v, %v", left, err)
			}
		})
	}
}
