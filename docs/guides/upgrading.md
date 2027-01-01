# Upgrading

How to move a service that imports `godo` to a newer release. What may change
between versions is defined in [compatibility](../reference/compatibility.md).

## Steps

1. Read the [release notes](https://github.com/viethoangcr/go-durable-objects/releases)
   and the [migration guide](#migration-guide) for every version you skip.
2. Upgrade the module and run your tests, without changing anything else:

   ```sh
   export GOWORK=off
   go list -m -versions github.com/viethoangcr/go-durable-objects
   go get github.com/viethoangcr/go-durable-objects@<new-version>
   go mod tidy
   CGO_ENABLED=1 go test -race ./...
   ```

3. Export a few important actors with
   [`doctl`](storage.md#offline-export-and-retention) and check them.
4. Deploy the service. Callers can stay on their version: retries keep their keys
   and streams resume from their cursors.
5. Watch `/ready`, then send a keyed write, the same write again, and a read.
6. Upgrade callers that use the [Go client](clients.md).

Ship new migrations, storage formats, write-behind and namespaces in a **later**
deployment so you can [roll back](../reference/compatibility.md#rollback)
cleanly without leaving state the old build cannot read.

For replicas, also follow [rollout](../operations/operations.md#rollout) and
[Kubernetes](kubernetes.md).

## Migration guide

### v0.1.0-rc.2 to v0.1.0

The client protocol does not change. Actors keep their newest version, but not their history.

**Stop every replica before you start v0.1.0, and do not go back.** A rolling upgrade does
not work: release candidates reject the heartbeats of v0.1.0, which carry each migration
digest only once.

- Daily GC now moves the heartbeats of nodes that stopped more than 24 hours ago from
  `meta/nodes/` to `meta/dead/`. Release candidates do not look there, so on them the
  actors that such a node owned are unavailable.
- If your credentials only allow some prefixes, also allow `DELETE` in `meta/nodes/`, and
  `GET` and `PUT` in `meta/dead/`. Otherwise GC logs a warning and `meta/nodes/` keeps
  growing.
- GC now follows reminders in `meta/cleanup/` instead of reading every actor. If your
  credentials only allow some prefixes, allow `GET`, `PUT`, `DELETE` and `LIST` there
  **before the upgrade**. Without `PUT`, no snapshot can be made: an actor refuses writes
  after about 512 of them, and cannot be deleted. Actors from before the upgrade get a reminder
  with their next snapshot. Old objects of actors that are never used again stay.

**History is now off by default.** Before, every actor kept 7 days. Now, only the newest
version stays, unless you set [`PITR_WINDOW_DAYS`](storage.md#history-pitr_window_days)
(`Config.Storage.Retention.PITRDays` in Go). History from before the upgrade can no longer
be exported.

**The Go zero values now mean the server's defaults.** This only affects services that
build `actor.Options` or `durable.Config` themselves, or start from `godo.LocalConfig`:

| Zero value of | Before | Now |
| --- | --- | --- |
| `Cache.MaxActors` / `MaxOpenDBs` | `256` / same as `MaxActors` | `4096` / `1000`, or `MaxActors` if lower |
| `Admission.MaxRequests` / `MaxStreams` | `128` / `256` | `512` / `1024` |
| `GroupWindow` | no group commit | `10ms` |
| `Limits.MaxUploads` / `MaxRestores` | `16` / `4` | `64` / `32` |
| Lease-bounded reads | off | on |

To keep the old values, set them:

```go
actor.Options{
	GroupWindow: -1, // negative disables group commit
	Cache:       actor.CacheOptions{MaxActors: 256},
	Admission:   actor.AdmissionOptions{MaxRequests: 128, MaxStreams: 256},
	Durability:  actor.DurabilityOptions{DisableLeaseBoundedReads: true},
}
durable.Config{Limits: durable.ConcurrencyConfig{MaxUploads: 16, MaxRestores: 4}}
```

1000 open databases use up to 5,400 file descriptors, so check the limit of the process.

| Removed | Use instead |
| --- | --- |
| `DurabilityOptions.LeaseBoundedReads: true` | nothing, it is the default |
| `DurabilityOptions.LeaseBoundedReads: false` | `DisableLeaseBoundedReads: true` |
| `Method.LeaseBoundedRead` | nothing; `Method.RequireDurable` makes one method revalidate |
| `DurabilityOptions.OpenFresh`, `OPEN_FRESH` | nothing, it is always on; the variable is ignored |

- `ACTIVATION_TIMEOUT_S` defaults to 15 minutes instead of 6 hours. Raise it if a cold
  restore from very slow storage needs longer.
- `ALARM_REPAIR_INTERVAL_S` (`Alarms.RepairInterval`) defaults to 24 hours instead of
  one. Only hints deleted by something other than `godo` need repair. Set `3600` to
  restore them within an hour, at one `GET` per actor in alarm namespaces each time.
- A custom `actor.Publisher` whose sessions do not implement `ValidateLocal` answers
  clean reads only after the group commit window. Implement it, or set `GroupWindow: -1`.

**Types from internal packages now have public names.** Handlers that use
`turn.SQL.ExecContext`, `QueryContext` and `QueryRowContext` do not change.

- `actor.SQL` is a struct with those three methods, not an alias of an internal type.
- `durable.Peer.Node` is a `durable.NodeID`. The stored form is the same.

**Some `actor` names changed.**

| Before | Now |
| --- | --- |
| `Manager.DrainErr` | `Manager.Drain`, which now returns the error |
| `Manager.GetStreams` | `Manager.Streams` |
| `Turn.GetAlarm` | `Turn.Alarm` |
| `Manager.PressureBand` | removed; use the `godo_eviction_band` metric |
| `EvictionConfig.SampleMem`, `SampleFD`, `Now` | removed; they were test hooks |

**Methods that only the cluster router used are no longer public.** `godo.App` still
calls them for you.

- `actor.Manager`: `HasEpoch`, `LocalEpoch`, `InvokeAt`, `WarmIf`, `Saturated` and
  `TriggerAlarm`, and the function `actor.StreamStatus`. Use `Invoke`, `Warm` and
  `actor.Server.Stream`, which maps its own errors; in tests, deliver alarms with
  `godotest.Harness.DeliverAlarm`.
- `durable.Publisher`: `Discover`, `Owner`, `Observe`, `AnnounceDrain`, `AnnounceCordon`,
  `SetGCOwner` and `RepairAlarms`. `RunAlarms` still repairs missing hints.
- `durable.AlarmRouter`: custom alarm routers are not supported anymore. Drop the last
  argument of `RunAlarms`:

  ```go
  // Before
  pub.RunAlarms(ctx, manager, registry, nil)
  // After
  pub.RunAlarms(ctx, manager, registry)
  ```

**Only the `adaptive` and `static` eviction policies remain.** `adaptive` is still the
default. A server that sets `EVICTION_POLICY`, or `EvictionConfig.Policy`, to another name
now fails at startup. Replace `cost_wtinylfu`, which is the same policy, and `cost_s3fifo`,
`s3fifo`, `wtinylfu`, `sieve`, `gdsf` and `hyperbolic` with `adaptive`.

**Failures in application code are now logged** at error level; see
[application failures](../operations/operations.md#application-failures). Keep credentials
and user data out of the errors that handlers return.

**Error texts start with their package**, such as `actor: storage is full` or
`durable: ownership lost`. Compare errors with `errors.Is`, not by text. HTTP and gRPC
messages do not change.

### v0.1.0-rc.1 to v0.1.0-rc.2

Services that use `godo.ConfigFromEnv` need no source changes. The protocol is
compatible in both directions, and so is stored data, except in the v1 format.

**The v1 storage format is gone.** Actors that `v0.1.0-rc.1` wrote in v1 are rejected,
and their objects stay unchanged. Requests to them answer 503 / `Aborted`; `doctl` gives
the reason, `unsupported manifest format 0`. There is no conversion.

- You have v1 actors if you built `durable.Config` yourself without
  `EnableJournal: true`, or ran the server with `JOURNAL_ENABLED=0`. An actor keeps the
  format it was created with, so one bucket can hold both. To check an actor, look at
  its [`leader.json`](storage.md#object-storage-key-layout): the current format starts with `{"format":2,`.
- If you have v1 actors, give the new release a new, empty prefix (`BUCKET_URL`, or
  `Prefix` in the store config). Its actors start empty; there is no import.
- Keep the old prefix, and export the actors you need from it with the `doctl` of
  `v0.1.0-rc.1`. No later `doctl` reads them:

  ```sh
  git checkout v0.1.0-rc.1
  CGO_ENABLED=1 go build -o doctl-rc1 ./cmd/doctl
  ./doctl-rc1 export counter demo -o demo.sqlite
  ```

- Remove `PITR_ENABLED`, `JOURNAL_ENABLED` and `COMPACTION_SHARE_CAS` from the
  environment. They are ignored.
- Remove `EnablePITR` and `EnableJournal` from `durable.FormatConfig`, and `ShareCAS`
  from `durable.CompactionConfig`. What they enabled is always on.
- Remove `operation="receipt"` of `godo_operation_seconds` from dashboards and alerts.
  Only v1 writes recorded it.

**Reads see pending migrations, and failing ones answer 500.**

- Reads of an actor written before the newest migration now run it, without saving it,
  until the actor's next write. Before, only actors at schema zero did, so a handler
  could read the old schema. See [the cost](embedding.md#turns-migrations-and-side-effects).
- A migration that fails on an actor's data now answers 500 / `Internal`
  (`actor.ErrMigration`), because nothing was applied. Before, writes answered 503 /
  `Aborted`, and reads used the old schema. Callers no longer retry it automatically.

**A full actor answers 507.** A turn that runs out of space now returns 507 /
`FailedPrecondition` (`actor.ErrStorageFull`, `client.ErrStorageFull`) and the actor stays
open. Before, it answered 500 or 503. Callers must not retry it. See
[the limits](../operations/operations.md#large-databases). During a rollout, a replica
without this change still reports it as 503.

**Broken migrations stop the app.** `Start` now runs every namespace's migrations on a
temporary empty database, and fails with `actor.ErrMigration` if one fails. Before, the
app started and its actors failed. Run your migrations on a new actor in a test before
upgrading: a deployed migration that fails on an empty database also stops the app, and
[correcting it](../operations/operations.md#failing-migrations) needs downtime.

**Conflicting migrations stop the app.** `Start` fails with `durable.ErrSchemaConflict` if
a namespace's migrations differ from the
[history in the bucket](storage.md#migration-history).

- An existing prefix has no history yet: the first upgraded app to write defines it, so
  make sure that is the correct one.
- Servers without this check ignore the history. Upgrade every app on the prefix.
- Do not reformat migrations in the same release. Older servers compare their exact text,
  so old and new servers would refuse each other's actors during the rollout.
- In a cluster, a server now fits about 400 migrations in total across its namespaces,
  down from about 800. Above that it fails to start with `heartbeat metadata exceeds 16
  KiB limit`. Without a cluster, the limit is about 800 per namespace.

**Alarms list storage less often.** A zero `durable.AlarmConfig.RepairInterval` (and
`godo.AlarmOptions.RepairInterval`) now repairs missing alarm hints every hour, like
the server; before, it was every minute. A missing hint, which publishing does not
normally leave, can delay its alarm by about an hour, or longer if the owner of shard 0
changes or a pass fails. Set `RepairInterval: time.Minute` to keep the old interval. Empty legacy shards (with fewer than 16 active shards) are
now rechecked [with backoff](alarms.md#discovery-repair-and-cost),
up to every 15 minutes.

**Library defaults now match the server's.** This changes behavior only if you build
`durable.Config` or `actor.Options` yourself:

- The zero `durable.FormatConfig` keeps small deltas inline in the manifest, as the
  server does. `DisableInline` replaces `EnableInline`.
- An empty `actor.EvictionConfig.Policy` means `adaptive`; it used to mean `static`.
  Without pressure it closes idle databases after 10 minutes and evicts idle actors
  after 60, and `Cache.IdleDBClose` and `Cache.IdleEvict` can only raise those limits.
  Set `Policy: "static"` if you rely on shorter timers. This includes
  `godo.LocalConfig`.

```go
// Before
Format: durable.FormatConfig{EnableJournal: true, EnableInline: true},
// After: leave Format out.
```

**Handoff compares `ClusterOptions.BinaryVersion` as a semantic version** when it is
one, so `v0.10.0` now ranks above `v0.9.0`. Other labels still compare as text, and
rank below semantic versions.

**Optional capabilities are named interfaces.** This matters only if you write your own
`actor.Publisher` or `actor.Session`:

- `actor` looks for `LeaseWatcher` (`Live` and `Done`), `AlarmPublisher` (`AcquireAlarm`
  and `AlarmShards`), `OwnedSession` (`Epoch` and `AlarmGeneration`) and
  `WritePreparer` (`WriteBarrier` and `PrepareWrite`). A type with only one method of a
  pair loses that feature, so implement both. `godo` also watches the lease only of a
  `LeaseWatcher`. See [optional capabilities](embedding.md#optional-capabilities).
- `AlarmGeneration` now returns `[16]byte` instead of an internal type, so your session
  can support alarms.

**`durable.StoreConfig` is now an interface** (#79). Replace the single struct and its
`Scheme` with the type for your backend:

```go
// Before
Store: durable.StoreConfig{Scheme: "s3", Region: region, Bucket: bucket, Prefix: prefix},
// After: durable.R2Config, durable.S3Config or durable.AzureBlobConfig
Store: durable.S3Config{Region: region, Bucket: bucket, Prefix: prefix},
```

**`durable.Config` and `durable.Peer` are no longer comparable.** Replace `==` with
`Config.IsZero`, `Peer.Equal` or `Peer.IsZero`. `durable.AzureBlobConfig` is not
comparable either: `==` between two `durable.StoreConfig` values that hold one, or using
one as a map key, panics at run time.

**`cmd/godo` and `examples/*` left the published module.** The server moved to
`examples/cmd/godo`. Use the published image
(`ghcr.io/viethoangcr/go-durable-objects:<version>`, see
[rollout](../operations/operations.md#rollout)), or build it from a checkout with
`go build ./examples/cmd/godo`. `go install .../cmd/godo@version` no longer works.

**Storage throttling is handled alike on S3, R2 and Azure.** Reads, lists and deletes
that get a 503, or Azure's `500 OperationTimedOut`, are retried for up to about a second.

- A request whose storage read is still throttled now answers overloaded (429 /
  `ResourceExhausted`) instead of unavailable (503 / `Aborted`). Azure reads with a 503
  already did. Lists and deletes run only in the background. A throttled write that may
  have been applied still answers unavailable.
- `godo_store_requests_total` and `godo_store_request_seconds` count all of these as
  `outcome="throttled"`. Before, writes counted as `unknown`. Reads, lists and deletes
  counted as `error`, except Azure reads with a 503. Update alerts that match those values.

**Do not set `GOEXPERIMENT=nojsonv2`.** The module uses `encoding/json/v2`.
`WRITE_BEHIND_WINDOWS` now rejects duplicate namespaces; stored data is unchanged.
Marshaling `durable.Config` with `encoding/json/v2` needs `FormatDurationAsNano(true)`
from `encoding/json`, because v2 has no default for `time.Duration`:

```go
b, err := jsonv2.Marshal(cfg, jsonv1.FormatDurationAsNano(true))
```

New, and optional: the `client` and `godotest` packages, `Config.Cluster`,
`Config.Auth`, client TLS, per-app logging, metrics and tracing,
[Azure login without a key](azure.md), and the [starter application](starter.md) to copy.

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| `undefined: sqlite3...` or a missing compiler | CGO is off | Set `CGO_ENABLED=1` and install a C compiler |
| `go get` picks an old or candidate version | `@latest` skips candidates while a stable version exists | Name the exact version |
| `unknown revision` right after a release | The Go proxy caches a missing version for up to 30 minutes | Wait, then retry |
| `go.mod requires go >= ...` | The [minimum Go version](../reference/compatibility.md#minimum-go-version) rose | Upgrade Go, or stay on the previous minor release |
| Builds use a local checkout | A `go.work` or `replace` | Set `GOWORK=off` and remove the `replace` |
| Some actors return 503 after a rollback | They have a newer migration | Deploy the build that has it |
| Some actors return 500 `schema migration failed` | A migration fails on their data | [Repair them](../operations/operations.md#failing-migrations) |
| `migrations conflict with the recorded history` at startup | A deployed migration was edited, or two apps share a namespace | [Fix the conflict](../operations/operations.md#conflicting-migrations) |
| 404 for a new method or namespace | An older server answered | Finish the rollout |
| 409 on a retry | The bytes changed, or the key was reused | Resend the original request |
| Stream closes with 1008 after `subscribe` | The cursor is above the head, usually a recreated actor | Reset the cursor and reload state |

For load, latency and storage problems, see
[tuning](tuning.md#7-troubleshooting).
