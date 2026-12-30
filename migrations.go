package godo

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/superfly/ltx"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/sqlite"
)

// checkMigrations runs every namespace's migrations on a temporary empty
// database, as a new actor would. It cannot find failures that depend on an
// actor's data.
func checkMigrations(ctx context.Context, reg actor.Registry, opts actor.Options) error {
	for ns, def := range reg {
		if len(def.Migrations) == 0 {
			continue
		}
		if err := dryRun(ctx, def.Migrations, opts); err != nil {
			return fmt.Errorf("namespace %q: %w", ns, err)
		}
	}
	return nil
}

func dryRun(ctx context.Context, migrations []string, opts actor.Options) error {
	if opts.Dir != "" {
		if err := os.MkdirAll(opts.Dir, 0o700); err != nil {
			return err
		}
	}
	dir, err := os.MkdirTemp(opts.Dir, "migrations-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	db, err := sqlite.Open(ctx, filepath.Join(dir, "db"), ltx.Pos{})
	if err != nil {
		return err
	}
	defer db.Discard()
	// Actors run with the same page limit.
	if err := db.ReserveGrowthStep(ctx, opts.Cache.GrowthReserveBytes, func(int64) error { return nil }); err != nil {
		return err
	}
	// Commit, since deferred foreign keys are checked only then.
	_, err = db.Turn(ctx, io.Discard, func(tx sqlite.Tx) error {
		for i, script := range migrations {
			if _, err := tx.ExecContext(ctx, script); err != nil {
				return fmt.Errorf("migration %d: %w", i+1, err)
			}
		}
		return nil
	})
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return err // too slow or canceled, not broken
	default:
		return fmt.Errorf("%w: %w", actor.ErrMigration, err)
	}
}
