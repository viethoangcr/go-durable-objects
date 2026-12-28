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
var ErrSchemaConflict = errors.New("migrations conflict with the recorded history")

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
	lock      chan struct{} // serializes record I/O; waiters honor ctx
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
		if !s.valid() || len(s.Digests) != len(s.History) {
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
		if len(g.history) > 0 {
			errs = append(errs, g.check(ctx, len(g.history)))
		}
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

// check fails if the record diverges from this app within its first n entries.
// Missing entries pass: they predate the record, or no one has committed them.
func (g *schemaGuard) check(ctx context.Context, n int) error {
	return g.sync(ctx, n, false)
}

// record makes the first n entries durable. Call it after the migrations ran
// locally and before the commit that needs them.
func (g *schemaGuard) record(ctx context.Context, n int) error {
	return g.sync(ctx, n, true)
}

func (g *schemaGuard) sync(ctx context.Context, n int, write bool) error {
	if g == nil {
		return nil
	}
	if g.conflict.Load() {
		return fmt.Errorf("namespace %q: %w", g.namespace, ErrSchemaConflict)
	}
	if n > len(g.history) {
		return fmt.Errorf("namespace %q: schema %d is not registered", g.namespace, n)
	}
	if int64(n) <= g.confirmed.Load() {
		return nil
	}
	select {
	case g.lock <- struct{}{}:
		defer func() { <-g.lock }()
	case <-ctx.Done():
		return ctx.Err()
	}
	ctx = telemetry.WithPurpose(ctx, "schema")
	var last error
	for range schemaRecordAttempts {
		version, err := g.load(ctx)
		if err != nil {
			return err
		}
		if !write || int64(n) <= g.confirmed.Load() {
			return nil
		}
		body, err := g.encode(n)
		if err != nil {
			return err
		}
		// Load again after any result: only the stored record settles a lost
		// reply or a race. A late PUT is harmless, since its guard is exact.
		_, applied, err := store.PutIfSettled(ctx, g.p.data, g.key, body, version)
		if applied {
			g.confirmed.Store(int64(n))
			return nil
		}
		if err != nil && !errors.Is(err, store.ErrOutcomeUnknown) && !errors.Is(err, store.ErrGuardLost) {
			return err
		}
		last = err
	}
	return errors.Join(errors.New("migration history was not recorded"), last)
}

// load reads the record, updates confirmed and returns the record's version.
func (g *schemaGuard) load(ctx context.Context) (string, error) {
	body, version, err := g.p.data.Get(ctx, g.key)
	if errors.Is(err, store.ErrNotFound) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("namespace %q: read migration history: %w", g.namespace, err)
	}
	var r schemaRecord
	if err := json.Unmarshal(body, &r); err != nil || r.Format != schemaRecordFormat || r.Namespace != g.namespace || len(r.History) == 0 || version == "" {
		return "", fmt.Errorf("namespace %q: invalid migration history record %s", g.namespace, g.key)
	}
	common := min(len(r.History), len(g.history))
	for i := range common {
		if r.History[i] != g.history[i] {
			g.conflict.Store(true)
			err := fmt.Errorf("namespace %q: migration %d: %w (%s): restore its original text, or check the storage prefix", g.namespace, i+1, ErrSchemaConflict, g.key)
			g.p.tel.Log().Error("schema conflict", "namespace", g.namespace, "migration", i+1, "record", g.key)
			return "", err
		}
	}
	g.confirmed.Store(int64(common))
	return version, nil
}
