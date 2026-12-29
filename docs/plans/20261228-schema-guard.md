# Plan: Guard namespace migrations and make mixed schema versions safe

**Date:** 2026-12-28
**Status:** Approved; built on local branches `fix/pending-migrations`, `feat/schema-guard` and `docs/schema-design`
**Risk Level:** Medium (adds a step before the first commit of a new schema, and a new object in the bucket)
**Base:** `main` at `6ec43ea`
**Issue:** [#152](https://github.com/viethoangcr/go-durable-objects/issues/152)

## Goal

An app whose migrations conflict with a namespace's stored history does not start and cannot change
its actors. Actors at different versions of the *same* history keep working, and a failing migration
is reported as what it is.

| Step | What you get | Size |
| --- | --- | --- |
| PR 1 | Reads see pending migrations; migration failures get their own error, log line and metric | small, `actor/` and the router |
| PR 2 | The schema guard at startup, claim and commit | medium, `durable/` and `godo.go` |
| PR 3 | A guide to designing actor schemas that need few migrations | small, docs only |

PRs 1 and 2 are independent. PR 1 goes first because it is smaller. PR 3 goes last, since its guide
describes the behavior of both.

## Decisions to confirm

1. **A conflict found after startup refuses the namespace; it does not stop the app.** Other
   namespaces keep working, and the next start fails. This can happen only when two conflicting apps
   both start before either has written.
2. **A migration failure answers 500 / `Internal`, not 503 / `Aborted`.** The turn is rolled back, so
   the outcome is known, and 500 already means "rolled back". Callers stop retrying automatically.
3. **Reads of an actor whose pending migration fails now fail too.** Today they run against the old
   schema. Rolling back to the previous build makes the actor usable again.
4. **The migration failure log line includes the actor ID**, once per activation. No log line does so
   today, but an operator cannot repair an actor they cannot find. It is never a metric label.
5. **No setting turns the guard off** (`VISION.md`, principle 6).

## Requirements

- **R1.** `godo.App.Start` fails with `durable.ErrSchemaConflict`, before binding listeners or claiming
  an actor, if a registered namespace's history diverges from its record. Single-node and cluster.
- **R2.** The same history, a longer one (appended migrations) and a shorter one (older build) start.
- **R3.** Claiming an actor at schema *n* > 0 fails, leaving its manifest unchanged, if the record
  diverges within the first *n* migrations.
- **R4.** No commit at schema *n* > 0 is published until the record holds this app's first *n* digests.
- **R5.** A migration that fails locally is never recorded, so it can still be corrected.
- **R6.** A lost reply, race or crash around the record never loses an acknowledged write, and never
  leaves two histories in use. An unreadable or invalid record fails closed.
- **R7.** Cost per namespace: 1 GET at startup, or none without migrations; 1 GET and 1 PUT at the first
  commit of a new version; nothing once confirmed. Claims add 1 GET only while unconfirmed. No LIST.
- **R8.** Prefixes without a record work with no manual step. Volatile mode is unchanged.
- **R12.** Editing only the comments, spacing, line endings or trailing semicolons of a deployed migration is
  not a conflict, unless it contains `SELECT`, `VIRTUAL` or one of `$ @ : #`, or is malformed. Those compare
  exactly, and so does everything inside quotes. SQLite always runs the original text.
- **R9.** A read of an actor at schema *n* below the registered version sees the pending migrations, in
  a transaction that rolls back.
- **R10.** Internal reads (alarm check, stream replay, `Warm`) never run migrations.
- **R11.** A failing migration returns `actor.ErrMigration`, also through a peer. The turn is rolled
  back, the key is not recorded and the actor stays loaded. Cancellation stays `ErrUnavailable`.

### Not included

- Finding actors already changed by a conflicting app. Only a version number is stored for them, and
  the first upgraded app to write defines the history.
- Protection from releases without the guard: they ignore the record.
- Repairing an actor whose data breaks a migration, down migrations, or migrating the whole fleet.
- Squashing old migrations. Idle actors may still need them, and 100 small ones cost a new actor about
  3 ms, once. A baseline script for new actors could be added later without changing stored data.
- Listing actors by schema version; that belongs to #74.
- Apps that use `durable.Open` without `godo.App`, unless they call `CheckSchemas`.

## Current State

```mermaid
flowchart LR
  S[App.Start] -->|"digests go to live peers only"| H[(heartbeat)]
  C[claim] -->|"compares version numbers"| M[(leader.json)]
  R["read at schema 1 of 2"] -->|"no preview"| O[old schema]
  F[migration fails] --> E["503, actor evicted"]
```

- `durable/publisher.go`, `claim`: rejects only `m.Latest.Head.Schema > maxSchema`.
- `durable/schema.go`: `RegistrySchemas` already builds the cumulative digests the guard needs.
- `actor/turn.go`, `execute`: previews only when `base.Schema == 0`.
- `actor/turn.go`, `mutate`: turns every migration error into `ErrUnavailable`, which evicts the actor.
- `internal/cluster`: the router and `ForwardInvoke` turn unknown errors into `ErrUnavailable`.

## Target State

```mermaid
flowchart TD
  S[App.Start] -->|"1. CheckSchemas"| R[("meta/schemas/&lt;ns-hash&gt;.json")]
  S --> L[bind listeners]
  C[claim, schema n above 0] -->|"2. check, until confirmed"| R
  C --> M[(leader.json)]
  W[first write] --> G[migrate locally]
  G -->|"3. record, after success"| R
  R --> P[publish manifest CAS]
  P --> M
```

| Record compared with this app | Startup | Claim | Commit |
| --- | --- | --- | --- |
| None | Start | Allow | Create, then commit |
| Same | Start | Allow | Commit |
| Shorter, same prefix | Start | Allow | Extend, then commit |
| Longer, same prefix | Start | Allow up to this app's version | Commit |
| Diverges | **Fail** | **Refuse** | **Refuse** |
| Unreadable or invalid | **Fail** | **Refuse** | **Refuse** |

Why each check exists:

- **Startup** catches almost every mistake. A Kubernetes rollout stops there, with the old pods serving.
- **Claim** closes a race: A and B start while there is no record, then A writes one. With as many
  migrations as A, B could write to A's actor without changing its version.
- **Commit** decides which of two racing apps owns the namespace, by conditional write.

### Failure scenarios

| Scenario | Handling |
| --- | --- |
| Record PUT fails or its reply is lost | `PutIfSettled` reads it back; otherwise the write is not published and the retry records again |
| Two builds write the record at once | One conditional write wins; the other reads again and either continues or conflicts |
| Crash after the record, before the commit | The history is recorded with no actor using it. Its SQL ran, so it is valid |
| A delayed PUT lands later | Its guard matches only the version it read, so it can only add the same history |
| Lease expires during record I/O | The manifest commit checks the lease again, as today |
| Storage outage at startup | Startup fails, as the storage probe already does |

## Interfaces

### `actor` (PR 1)

```go
// ErrMigration reports that the actor's pending migrations failed. The turn
// was rolled back and the key was not recorded.
var ErrMigration = errors.New("schema migration failed")
```

- `classify` in `actor/server.go`: `codes.Internal`, HTTP 500, message `schema migration failed`.
- Between peers: `status.Error(codes.Internal, "MigrationFailed")`. An older caller maps it to
  `ErrUnavailable`, as today.
- New unexported fields: `Method.storedSchema bool`, `instance.migrationLogged bool`.
- New metric: `godo_migration_failures_total`, no labels.

### `durable` (PR 2)

```go
// ErrSchemaConflict reports that a namespace's migrations differ from the
// history recorded in its storage prefix.
var ErrSchemaConflict error

// CheckSchemas compares schemas with the histories recorded in the bucket and
// fails with ErrSchemaConflict if one diverges. Afterwards the publisher also
// checks claims, and records new history before the first commit that needs it.
// Call it once, before activating actors; godo.App does.
func (p *Publisher) CheckSchemas(ctx context.Context, schemas map[string]NamespaceSchema) error
```

### `internal/store` (PR 2)

```go
func SchemaKey(namespaceHash string) string // "meta/schemas/<hash>.json"
func (k ActorKey) NamespaceHash() string
```

### Stored record (PR 2)

`<prefix>/v1/meta/schemas/<ns-hash>.json`, at most 16 KiB (about 800 migrations):

```json
{"format":1,"namespace":"orders","history":["1f0c…","9ab2…"]}
```

It is append-only. `Deletable` refuses it, so garbage collection cannot remove it, and `doctl export`
does not need it.

## Phase 1: Safe mixed versions (PR 1)

### Phase Goal

Handlers always see the schema they were written for, and a failing migration is easy to recognize.

### Task 1.1: Preview pending migrations on every read

**Description:** Preview from the actor's own version, not only from zero. Skip it for internal reads.
**Files:** `actor/actor.go`, `actor/turn.go`, `actor/alarm.go`, `actor/events.go`, `actor/manager.go`, `actor/manager_test.go`
**References:** `sqlite.DB.Preview`, `instance.migrate`, `instance.mutate`, `Method`; test helpers `fixture`, `manager`, `request`, `expect`, `NewVolatile`
**Risk:** Low. **Reversible:** yes, nothing is stored.
**Test:** `TestReadPreviewsPendingMigrations`: write at schema 1 and close. A build with a second migration
that adds a column reads that column; the schema-1 build can then still write. A stream subscription to
an actor whose pending migration is invalid still replays its events.
**Verify:** `CGO_ENABLED=1 go test -race ./actor -run 'TestReadPreviews|TestMigrationDoesNotFence'`

- [ ] Write the test and see it fail.
- [ ] Add to `Method`: `storedSchema bool // internal reads of _do_ tables: skip pending migrations`.
- [ ] Set it on the three internal `Method{ReadOnly: true, ...}` values: `TriggerAlarm` (`alarm.go`),
      `readPage` (`events.go`) and `WarmIf` (`manager.go`).
- [ ] In `execute`, replace the condition and the starting version:

```go
if base.Schema < uint32(len(a.def.Migrations)) && !c.method.storedSchema {
	r.err = db.Preview(ctx, func(tx sqlite.Tx) error {
		return a.migrate(ctx, tx, base.Schema)
	}, invoke)
} else {
	_, r.err = db.Read(ctx, invoke)
}
```

- [ ] Move `PRAGMA optimize` from the end of `migrate` to `mutate`, after `migrate` succeeds, so that
      previews do not pay for it. Its failure stays `ErrUnavailable`.

### Task 1.2: Report migration failures

**Description:** Return `ErrMigration` instead of evicting the actor, count it, and log its cause.
**Files:** `actor/actor.go`, `actor/turn.go`, `actor/manager.go`, `actor/server.go`, `internal/telemetry/telemetry.go`, `actor/manager_test.go`
**References:** `classify`; `turnLoop.handleCall`, which evicts only on `ErrBroken` or `ErrUnavailable`; `Telemetry.Replays` as the pattern for a counter
**Risk:** Medium: 503 becomes 500 for this case.
**Test:** `TestMigrationFailureKeepsActor`: with a migration that fails on one actor's data, its write and
read return `ErrMigration`, another actor migrates, the publisher sees no second acquisition, and the same
key succeeds with a corrected build. A migration cut off by its context returns `ErrUnavailable`.
**Verify:** `CGO_ENABLED=1 go test -race ./actor ./internal/telemetry`

- [ ] Write the tests and see them fail.
- [ ] Add `ErrMigration`, and its case in `classify` before `ErrUnavailable`.
- [ ] Add and register `MigrationFailures` (`godo_migration_failures_total`).
- [ ] Add `migrationLogged bool // turn loop only` to `instance`.
- [ ] In `mutate`, return the error of `migrate` as it is. Replace `migrate`:

```go
func (a *instance) migrate(ctx context.Context, tx sqlite.Tx, from uint32) error {
	for i, script := range a.def.Migrations[from:] {
		version := int(from) + i + 1
		if _, err := tx.ExecContext(ctx, script); err != nil {
			if ctx.Err() != nil {
				return ErrUnavailable
			}
			a.migrationFailed(version, err)
			return ErrMigration
		}
		if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version=%d", version)); err != nil {
			return err
		}
	}
	return nil
}

// migrationFailed counts every failure and logs the first of an activation.
func (a *instance) migrationFailed(version int, err error) {
	a.m.tel.MigrationFailures.Inc()
	if !a.migrationLogged {
		a.migrationLogged = true
		a.m.tel.Log().Error("schema migration failed", "namespace", a.key.Namespace,
			"actor", a.key.ID, "migration", version, "error", err)
	}
}
```

### Task 1.3: Carry the error between peers

**Description:** Without this, cluster mode answers 503 and callers keep retrying.
**Files:** `internal/cluster/peer.go`, `internal/cluster/router.go`, `internal/cluster/router_test.go`
**References:** `Router.ForwardInvoke`, `Router.forward`, `Router.Invoke`; tests `TestForwardingPolicy`, `TestProxyCommitAndWireLimits`
**Risk:** Low
**Test:** Extend `TestForwardingPolicy`: `Internal` with `MigrationFailed` gives `ErrMigration` and is not
retried; `Internal` with another message stays `ErrUnavailable`; after an earlier unknown attempt the
result stays `ErrUnavailable`.
**Verify:** `CGO_ENABLED=1 go test -race ./internal/cluster`

- [ ] Write the cases and see them fail.
- [ ] `ForwardInvoke`: map `actor.ErrMigration` to `status.Error(codes.Internal, "MigrationFailed")`.
- [ ] `forward`: in `case codes.Internal`, return `actor.ErrMigration` only for that message.
- [ ] `Invoke`: add `actor.ErrMigration` to the errors returned unchanged when no attempt is unknown.

### Task 1.4: Document it

**Files:** `docs/reference/compatibility.md`, `docs/reference/state-machines.md`, `docs/guides/embedding.md`, `docs/guides/operation-contract.md`, `docs/guides/upgrading.md`, `docs/operations/operations.md`
**References:** Decisions 2 to 4 and the table below
**Test:** none; documentation only
**Verify:** `CGO_ENABLED=1 ./scripts/verify.sh`

- [ ] `state-machines.md`: show previewing from any older version, not only `Schema=0`.
- [ ] `embedding.md`: reads rerun pending migrations until the actor is written. Keep migrations cheap, and
      put large backfills in later writes. Give these numbers (prototype, one machine, local reads):

      | Pending migration | Added per read |
      | --- | --- |
      | `ALTER TABLE ... ADD COLUMN`, any size | about 0.05 ms |
      | `CREATE INDEX` on 1,000 rows | about 0.2 ms |
      | `CREATE INDEX` on 100,000 rows | about 18 ms, blocking that actor |

- [ ] `operation-contract.md`: add a migration failure to the outcome table (500, `Internal`, rolled back).
- [ ] `operations.md`: describe the metric and the log line. To repair an actor: roll back to the previous
      build, correct its data through a method, then deploy again.
- [ ] `upgrading.md`: 503 became 500 for migration failures, and reads now see pending migrations.

## Phase 2: The schema guard (PR 2)

### Phase Goal

Two apps with conflicting migrations can never both change one namespace.

### Task 2.0: Ignore formatting in digests

**Files:** `durable/schema.go`, `durable/schema_test.go`
**References:** `RegistrySchemas`; test `TestRegistrySchemasAndCompatibility`
**Risk:** Medium: peers compare digests, and a mismatch makes a new server answer 503 for actors an old one
owns. So the exact-text digests stay in `History` for older peers, and the new ones go in a new field, `Digests`.
Two servers compare `Digests` when both have them. The kind `rolling` suite caught this in the first build.
**Test:** `TestMigrationDigest`, as a table. Same digest: CRLF, indentation, comments, trailing semicolon.
Different: spaces inside quotes, a removed or commented-out `NOT NULL`, keyword case, `SELECT 1+2` against
`SELECT 1 + 2`. Also pin one literal digest, so the rules cannot change by accident.
**Verify:** `CGO_ENABLED=1 go test -race ./durable ./internal/cluster -run 'Migration|Schema'`

- [ ] Write the test and see it fail.
- [ ] Add `Digests []string` to `NamespaceSchema`, from `canonicalMigration(script)` and the seed `godo-schema-v2`.
      Leave `History` unchanged. The guard records `Digests`.
- [ ] Add, importing `strings`:

```go
// canonicalMigration drops comments and redundant whitespace, so formatting does
// not change a digest. It returns sql unchanged when it contains SELECT, since
// SQLite can name columns after an expression's text, or VIRTUAL, since modules
// see their raw arguments, or when it is malformed or has parameters.
//
// Its output is part of the stored history: never change it.
func canonicalMigration(sql string) string {
	up := strings.ToUpper(sql)
	if strings.Contains(up, "SELECT") || strings.Contains(up, "VIRTUAL") || strings.ContainsAny(sql, "$@:#\x00\v") {
		return sql
	}
	s := strings.TrimPrefix(sql, "\ufeff")
	var out []byte
	gap := false
	for i := 0; i < len(s); {
		start, c := i, s[i]
		switch {
		case strings.IndexByte(" \t\n\f\r", c) >= 0:
			i++
			gap = true
			continue
		case strings.HasPrefix(s[i:], "--"):
			if n := strings.IndexByte(s[i:], '\n'); n >= 0 {
				i += n
			} else {
				i = len(s)
			}
			gap = true
			continue
		case strings.HasPrefix(s[i:], "/*"):
			n := strings.Index(s[i+2:], "*/")
			if n < 0 {
				return sql
			}
			i += n + 4
			gap = true
			continue
		case strings.IndexByte("'\"`[", c) >= 0:
			end := c
			if c == '[' {
				end = ']'
			}
			n := strings.IndexByte(s[i+1:], end)
			if n < 0 {
				return sql
			}
			i += n + 2
		default:
			i++
		}
		if gap && len(out) > 0 && strings.IndexByte("(),;", out[len(out)-1]) < 0 && strings.IndexByte("(),;", c) < 0 {
			out = append(out, ' ')
		}
		gap = false
		out = append(out, s[start:i]...)
	}
	return strings.TrimRight(string(out), ";")
}
```

### Task 2.1: Storage key

**Files:** `internal/store/keys.go`, `internal/store/keys_test.go`
**References:** `NamespaceHash`, `ActorKey.path` (`<ns-hash>/<b64-id>`), `Deletable`, `MaxObjectBytes`; test `TestKeyRules`
**Risk:** Low
**Test:** Extend `TestKeyRules`: `SchemaKey` is not `Deletable` and is limited to 16 KiB;
`ActorKey.NamespaceHash()` equals `NamespaceHash(namespace)`.
**Verify:** `CGO_ENABLED=1 go test ./internal/store`

- [ ] Write the cases, then add:

```go
// SchemaKey names the migration history record of the namespace with this hash.
// It is not [Deletable].
func SchemaKey(namespaceHash string) string { return "meta/schemas/" + namespaceHash + ".json" }

// NamespaceHash returns the hash of the actor's namespace.
func (k ActorKey) NamespaceHash() string {
	hash, _, _ := strings.Cut(k.path, "/")
	return hash
}
```

### Task 2.2: The guard

**Description:** Add `durable/schema_guard.go` below. It passed the full short test suite and the race
detector as a prototype.
**Files:** `durable/schema_guard.go` (new), `durable/schema_guard_test.go` (new), `durable/publisher.go`
**References:** `NamespaceSchema.valid`, `RegistrySchemas`, `store.PutIfSettled`, `store.ErrGuardLost`, `telemetry.WithPurpose`; Task 2.1
**Risk:** Medium
**Test:** `TestCheckSchemas`, as a table: no record, same, appended, older, edited, reordered, invalid JSON,
unknown format, wrong namespace, and a failed GET.
**Verify:** `CGO_ENABLED=1 go test -race ./durable -run TestCheckSchemas`

- [ ] Write the test and see it fail.
- [ ] Add to `Publisher`: `schemas atomic.Pointer[map[string]*schemaGuard] // by namespace hash; nil until CheckSchemas`.
- [ ] Add the file:

```go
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
		if !s.valid() {
			return fmt.Errorf("namespace %q: invalid schema history", ns)
		}
		hash := store.NamespaceHash(ns)
		g := &schemaGuard{p: p, namespace: ns, key: store.SchemaKey(hash), history: slices.Clone(s.History), lock: make(chan struct{}, 1)}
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
```

### Task 2.3: Check claims and commits

**Files:** `durable/publisher.go`, `durable/publish.go`, `durable/schema_guard_test.go`
**References:** `Publisher.claim`, `session.publish`, `classify`; `storetest.FaultStore`; test helpers `node`, `invoke`, `expect`, `current`, `counterRegistry`, `manifestsEqual`
**Risk:** High: this is the commit path. **Reversible:** yes; older builds ignore the record.
**Test:** in `schema_guard_test.go`:

| Test | Proves |
| --- | --- |
| `TestSchemaGuardRace` | A and B start without a record and A writes. B cannot write, and A's manifest is unchanged (R3, R4) |
| `TestSchemaGuardKeepsFailedMigrationOut` | A failing migration is not recorded, and a corrected one starts and writes (R5) |
| `TestSchemaGuardFaults` | `FailBefore`, `FailAfter` and `Unknown` on the record PUT: retrying the same key applies it once (R6) |
| `TestSchemaGuardCost` | 1 GET at start, 1 GET and 1 PUT at the first write, 0 for warm calls, 1 GET after a restart (R7) |

**Verify:** `CGO_ENABLED=1 go test -race ./durable -run 'TestSchemaGuard|TestSchemaAndRecreation'`

- [ ] Write the tests and see them fail.
- [ ] `claim`: after the `maxSchema` check and before `p.lease.eligible`:

```go
if err := p.schemaGuard(k).check(ctx, int(m.Latest.Head.Schema)); err != nil {
	return nil, err
}
```

- [ ] `session.publish`: after the second `s.full()` check and before taking an upload slot. The tracker
      is still intact there, and the migrations have already run locally:

```go
if err := s.p.schemaGuard(s.key).record(ctx, int(next.Schema)); err != nil {
	return classify(err)
}
```

- [ ] Do **not** record in `PrepareWrite`. It runs before the migration and would record a failing one (R5).

### Task 2.4: Check at startup

**Files:** `godo.go`, `godo_test.go`, `cluster_test.go`
**References:** `App.buildRuntime`, `durable.RegistrySchemas`, `Config.Server.StartupTimeout`; test helpers `newFakeAzureServer`, `clusterTestConfig`, `customClusterDef`, `generateTestPeerTLS`
**Risk:** Medium: a valid deployment must never be refused.
**Test:** `TestAppRefusesConflictingMigrations`, single-node and clustered: app A writes and stops. An app with
an edited migration fails `Start` with `durable.ErrSchemaConflict`, and its HTTP address was never bound. A's
build and one with an appended migration start.
**Verify:** `CGO_ENABLED=1 go test -race . -run 'TestAppRefuses|TestCluster'`

- [ ] Write the test and see it fail.
- [ ] In `buildRuntime`, inside `if dp != nil`, after adding the closer:

```go
check, cancel := context.WithTimeout(ctx, a.cfg.Server.StartupTimeout)
defer cancel()
if err := dp.CheckSchemas(check, durable.RegistrySchemas(reg)); err != nil {
	return none, fmt.Errorf("schema check: %w", err)
}
```

### Task 2.5: Prove it under faults and rollouts

**Files:** `durable/routed_simulation_test.go`
**References:** `recoverRooms`, which builds one registry per publisher from `migrations[:p.Self().MaxSchema]`
**Risk:** Low
**Test:** The change is the test.
**Verify:** the commands below; the kind suites need Docker

- [ ] In `recoverRooms`, call `p.CheckSchemas(ctx, durable.RegistrySchemas(reg))` before `actor.NewManager`,
      so mixed versions, lost replies and owner deaths run through the guard.
- [ ] Run these in parallel; they do not depend on each other:

```sh
CGO_ENABLED=1 go test -race ./durable -run TestDistributedSimulation
./scripts/test-integration.sh
```

- [ ] Then run the kind suites one after another, since each needs its own cluster:

```sh
./scripts/test-kind.sh mixed
./scripts/test-kind.sh rolling
```

### Task 2.6: Document it

**Files:** `docs/guides/storage.md`, `docs/guides/embedding.md`, `docs/guides/upgrading.md`, `docs/reference/compatibility.md`, `docs/reference/state-machines.md`, `docs/operations/operations.md`, `docs/playbooks/storage-format-changes.md`, `durable/AGENTS.md`, `internal/store/AGENTS.md`
**References:** the comparison table in Target State
**Test:** none; documentation only
**Verify:** `CGO_ENABLED=1 ./scripts/verify.sh`

- [ ] `storage.md`: add `meta/schemas/<ns-hash>.json` to the key layout, and to what a backup must include.
- [ ] `compatibility.md`: a changed migration stops startup, except for the formatting in R12. Warn that
      formatters and CRLF conversion still matter for migrations with `SELECT`: exclude them, or pin line
      endings in `.gitattributes`. Under Rollback, add: to undo a migration, append one that reverses it;
      keep every deployed migration in the list, even when shipping the previous code.
- [ ] `embedding.md`: users of `durable.Open` call `CheckSchemas` themselves.
- [ ] `upgrading.md`: for an existing prefix, make sure the correct app is the first upgraded one to write.
- [ ] `operations.md`, for a wrong record: stop every app on the prefix, delete the object with the storage
      provider's tools, and start the correct app first. Running apps keep the old answer in memory.
- [ ] `AGENTS.md` files: add `schema_guard.go`, the key, and the rule "record after the migration, before the CAS".

## Phase 3: Schema design guide (PR 3)

### Phase Goal

Users know how godo migrations differ from a shared database's, and design schemas that rarely need one.

### Task 3.1: Add the guide

**Files:** `docs/guides/schema-design.md` (new), `docs/README.md`, `README.md`, `docs/guides/embedding.md`, `docs/reference/compatibility.md`
**References:** the text below; Guides list in `docs/README.md`; "Turns, migrations, and side effects" in `embedding.md`; "SQLite migrations" in `compatibility.md`
**Risk:** Low
**Test:** none; documentation only. The JSON patterns were run in real actors through `godotest`.
**Verify:** `CGO_ENABLED=1 ./scripts/verify.sh`

- [ ] Create `docs/guides/schema-design.md` with this text:

~~~~markdown
# Designing an actor's schema

Every actor has its own SQLite database, so migrations work differently from
one shared database:

| | One shared database | godo |
| --- | --- | --- |
| When a migration runs | Once, at deployment | Per actor, in its next committed write |
| Versions in use | One | Many; an idle actor can stay old for years |
| When it fails | The deployment fails | Only the actors whose data breaks it fail |
| Undoing it | Down script | Append a migration that reverses it |
| Old migrations | Can be squashed | Must stay, since idle actors still need them |

So aim for **few, small migrations**.

## Choose what needs a column

Use columns for what the database must search, sort, join or enforce. Put
details that change often in one JSON column:

```sql
CREATE TABLE orders(
  id     TEXT PRIMARY KEY,
  status TEXT NOT NULL,
  data   TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(data))
);
```

| Use a column for | Use JSON for |
| --- | --- |
| Keys, status, amounts, times | Optional or rarely read details |
| Anything in `WHERE`, `ORDER BY` or a join | Settings, labels, provider-specific fields |
| Values that need `NOT NULL`, `UNIQUE` or a foreign key | Fields still changing between releases |

A new JSON field needs no migration, so every actor can use it at once:

```sql
SELECT coalesce(data->>'gift', 0) FROM orders WHERE id = ?;
UPDATE orders SET data = json_set(data, '$.gift', json('true')) WHERE id = ?;
```

If you read and write the whole state together, one JSON or protobuf value in a
single row is enough.

### Rules for JSON fields

JSON moves the schema into your code; it does not remove it.

- **Handle a missing field.** Old rows do not have it. Give it a default.
- **Keep fields you do not know.** Change single fields with `json_set`. Decoding
  into a Go struct and writing it back drops fields added by a newer build, which
  loses data during a rollout or rollback.
- **Never change what a field means.** Add a new name instead.
- **Validate in the handler.** SQLite checks only that the JSON is valid.
- **Keep values small.** Changing one field rewrites the whole value. Use a table
  for lists that grow.

### Move a field into a column later

When you need to search a JSON field, one migration is enough. A `VIRTUAL` column
is computed when read, so no row is rewritten:

```sql
ALTER TABLE orders ADD COLUMN customer TEXT
  GENERATED ALWAYS AS (data->>'customer') VIRTUAL;
CREATE INDEX orders_by_customer ON orders(customer);
```

## Write safe migrations

- **Append only.** Never edit, reorder or remove a deployed migration. Only
  [formatting may change](../reference/compatibility.md#sqlite-migrations).
- **Prefer additions:** a table, an index, or a column that is nullable or has a
  default.
- **Expect any existing data.** These work on an empty table but can fail on an
  actor with rows: `ADD COLUMN ... NOT NULL` without a default, `ADD COLUMN ...
  STORED`, and a `UNIQUE` index over duplicates. Test migrations on filled actors.
- **Keep them cheap.** They run inside a caller's request, and reads repeat them
  until the actor is written. Backfill large tables in later writes.
- **Keep them deterministic.** Do not use the current time or random values.
- **Change the schema only in migrations,** never in a handler. godo cannot see or
  compare those changes.
- **Remove in two releases.** Stop using a column first; drop it once you no longer
  need to roll back.

To undo a migration, see [rollback](../reference/compatibility.md#rollback).

## Long histories

An actor runs only the migrations it is missing, so mainly new actors pay for a
long history, once. In plain in-memory SQLite, 100 small migrations took about
3 ms and 300 took about 16 ms.

godo does not squash migrations: an idle actor may still need the old ones. If the
list gets long, move small changes to JSON and keep the migrations in ordered `.sql`
files.
~~~~

- [ ] Link it from the guide lists in `docs/README.md` (after Embedding) and `README.md`, from the migrations
      section of `embedding.md`, and from "SQLite migrations" in `compatibility.md`.

## Dependencies

| Task | Depends on |
| --- | --- |
| 1.2 | 1.1 |
| 1.3 | 1.2 |
| 1.4 | 1.1 to 1.3 |
| 2.2 | 2.0, 2.1 |
| 2.3, 2.4 | 2.2 |
| 2.5 | 2.3 |
| 2.6 | 2.3, 2.4 |
| 3.1 | 1.4, 2.6 |

## Risks

| Risk | Mitigation |
| --- | --- |
| A valid deployment is refused | Only a different digest within the shared prefix fails; Task 2.4 tests older and appended builds |
| The wrong app defines the history of an existing prefix | Documented in `upgrading.md`; the record can be deleted to start over |
| Slow reads while a heavy migration is pending | Measured and documented; the actor's next write ends it |
| Callers relied on 503 for a failing migration | Upgrade note; retrying with the same key stays safe |

## Evidence

On the local branches: `verify.sh` (lint and test) for PR 1 and PR 2; the S3 and Azure integration suite and the
kind `mixed` and `rolling` suites for PR 2. `rolling` had no failed request in the upgrade or the rollback. The peer
error mapping, stream replay with a failing migration, and the simulation with the guard on are committed tests.
A one-line docs change was added to PR 1 after its run. PR 3 is documentation only: its links and SQL examples were checked.

## Open Questions

None beyond the decisions to confirm.
