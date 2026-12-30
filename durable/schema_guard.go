package durable

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"

	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

// ErrSchemaConflict reports that a namespace's migrations differ from the
// history recorded in its storage prefix.
var ErrSchemaConflict = errors.New("durable: migrations conflict with the recorded history")

const (
	schemaRecordFormat   = 1
	schemaRecordAttempts = 4
)

// schemaRecord is the append-only migration history of one namespace.
type schemaRecord struct {
	Format    int      `json:"format"`
	Namespace string   `json:"namespace"`
	History   []string `json:"history"`
}

// schemaGuard compares this app's history of one namespace with the record.
// Records only grow, so a confirmed prefix stays confirmed.
type schemaGuard struct {
	p         *Publisher
	namespace string
	key       string
	history   []string
	lock      chan struct{} // serializes record; waiters honor ctx
	confirmed atomic.Int64  // leading entries of history known to be recorded
	conflict  atomic.Bool
}

// CheckSchemas compares schemas with the histories recorded in the bucket and
// fails with ErrSchemaConflict if one diverges. Afterwards the publisher also
// checks claims, and records new history before the first commit that needs it.
// Call it once, before activating actors; godo.App does.
func (p *Publisher) CheckSchemas(ctx context.Context, schemas map[string]NamespaceSchema) error {
	guards := make(map[string]*schemaGuard, len(schemas))
	for ns, s := range schemas {
		if !s.valid() || len(s.Digests) != int(s.MaxSchema) {
			return fmt.Errorf("namespace %q: invalid schema history", ns)
		}
		hash := store.NamespaceHash(ns)
		g := &schemaGuard{p: p, namespace: ns, key: store.SchemaKey(hash), history: slices.Clone(s.Digests), lock: make(chan struct{}, 1)}
		if body, err := g.encode(len(g.history)); err != nil {
			return err
		} else if int64(len(body)) > store.MaxObjectBytes(g.key) {
			return fmt.Errorf("namespace %q: migration history is too long", ns)
		}
		guards[hash] = g
	}
	// Install before checking: a caller that ignores the error stays guarded.
	p.schemas.Store(&guards)
	var errs []error
	for _, g := range guards {
		if len(g.history) == 0 {
			continue
		}
		recorded, _, err := g.load(ctx)
		if recorded > len(g.history) {
			p.tel.Log().Warn("older build: actors that saved newer migrations are unavailable",
				"namespace", g.namespace, "migrations", len(g.history), "recorded", recorded)
		}
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (p *Publisher) schemaGuard(k store.ActorKey) *schemaGuard {
	if guards := p.schemas.Load(); guards != nil {
		return (*guards)[k.NamespaceHash()]
	}
	return nil
}

func (g *schemaGuard) encode(n int) ([]byte, error) {
	return json.Marshal(schemaRecord{schemaRecordFormat, g.namespace, g.history[:n]}, json.Deterministic(true))
}

// settled reports whether the first n entries need no request: they are
// confirmed, or the namespace is refused.
func (g *schemaGuard) settled(n int) (bool, error) {
	if g.conflict.Load() {
		return true, fmt.Errorf("namespace %q: %w", g.namespace, ErrSchemaConflict)
	}
	if n > len(g.history) {
		return true, fmt.Errorf("namespace %q: schema %d is not registered", g.namespace, n)
	}
	return int64(n) <= g.confirmed.Load(), nil
}

// check fails if the record diverges from this app. Missing entries pass: they
// predate the record, or no one has committed them. It reads the record unless
// the first n entries, which the caller needs, are confirmed.
func (g *schemaGuard) check(ctx context.Context, n int) error {
	if g == nil {
		return nil
	}
	if done, err := g.settled(n); done {
		return err
	}
	_, _, err := g.load(ctx)
	return err
}

// record makes the first n entries durable. Call it after the migrations ran
// locally and before the commit that needs them.
func (g *schemaGuard) record(ctx context.Context, n int) error {
	if g == nil {
		return nil
	}
	if done, err := g.settled(n); done {
		return err
	}
	select {
	case g.lock <- struct{}{}:
		defer func() { <-g.lock }()
	case <-ctx.Done():
		return ctx.Err()
	}
	var last error
	for range schemaRecordAttempts {
		// The previous holder of the lock may have recorded them already.
		if done, err := g.settled(n); done {
			return err
		}
		_, version, err := g.load(ctx)
		if err != nil {
			return err
		}
		if done, err := g.settled(n); done {
			return err
		}
		body, err := g.encode(n)
		if err != nil {
			return err
		}
		// Load again after any result: only the stored record settles a lost
		// reply or a race. A late PUT is harmless, since its guard is exact.
		_, applied, err := store.PutIfSettled(telemetry.WithPurpose(ctx, "schema"), g.p.data, g.key, body, version)
		if applied {
			g.confirm(n)
			return nil
		}
		if err != nil && !errors.Is(err, store.ErrOutcomeUnknown) && !errors.Is(err, store.ErrGuardLost) {
			return err
		}
		last = err
	}
	return errors.Join(errors.New("migration history was not recorded"), last)
}

// confirm raises confirmed to n. A slow reader may hold an older record.
func (g *schemaGuard) confirm(n int) {
	for {
		old := g.confirmed.Load()
		if int64(n) <= old || g.confirmed.CompareAndSwap(old, int64(n)) {
			return
		}
	}
}

// load reads the record and updates confirmed. It returns the number of
// recorded entries and the record's version, both zero without a record.
func (g *schemaGuard) load(ctx context.Context) (int, string, error) {
	body, version, err := g.p.data.Get(telemetry.WithPurpose(ctx, "schema"), g.key)
	if errors.Is(err, store.ErrNotFound) {
		return 0, "", nil
	}
	if err != nil {
		return 0, "", fmt.Errorf("namespace %q: read migration history: %w", g.namespace, err)
	}
	var r schemaRecord
	if err := json.Unmarshal(body, &r); err != nil || r.Format != schemaRecordFormat || r.Namespace != g.namespace || len(r.History) == 0 || version == "" {
		return 0, "", fmt.Errorf("namespace %q: invalid migration history record %s", g.namespace, g.key)
	}
	common := min(len(r.History), len(g.history))
	for i := range common {
		if r.History[i] != g.history[i] {
			if !g.conflict.Swap(true) {
				g.p.tel.Log().Error("schema conflict", "namespace", g.namespace, "migration", i+1, "record", g.key)
			}
			return 0, "", fmt.Errorf("namespace %q: migration %d: %w (%s): restore its original text, or check the storage prefix", g.namespace, i+1, ErrSchemaConflict, g.key)
		}
	}
	g.confirm(common)
	return len(r.History), version, nil
}
