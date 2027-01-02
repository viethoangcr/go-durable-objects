# Compatibility

What a service that imports or calls `godo` can rely on. To move between
versions, follow [upgrading](../guides/upgrading.md). API documentation is on
[pkg.go.dev](https://pkg.go.dev/github.com/viethoangcr/go-durable-objects).

## Supported packages

| Package | Status |
| --- | --- |
| `go-durable-objects` (`godo`), `actor`, `client`, `durable`, `godotest`, `proto/actor/v1` | Public API, covered by the version rules below |
| `cmd/*`, `examples/*`, `integration`, `tools` | Programs, samples and development modules. Copy them, do not import them |
| `internal/*`, `scripts/*` | Private |

The module path `github.com/viethoangcr/go-durable-objects` and the package name `godo`
are final.

### Clients and the starter

- **Go client** (`client`): public API. It speaks the HTTP and WebSocket
  protocol, needs no CGO, and may be newer or older than the server.
- **Other languages**: no supported client. The protocol rules below cover any
  client you write; the samples in [clients](../guides/clients.md) are not an API.
- **[Starter](../guides/starter.md)**: a folder to copy, not an API. Later releases
  never change your copy. Upgrade your service with `go get`, and compare your
  files with the template at the new tag to pick up its fixes.

## Modules

The repository holds several Go modules. Only the root is published. `examples`
and `integration` depend on it and the root never depends on them, so their
requirements stay out of your module graph. `tools` is an independent tooling
module that does not depend on the root.

| Module | Contents |
| --- | --- |
| `/` | The public packages, `internal/*`, `cmd/doctl` and the script helpers |
| `/examples` | Example actors, the bundled server (`examples/cmd/godo`), upstreams, the ACP bridge, and the starter template |
| `/integration` | testcontainers suites |
| `/tools` | Linters, `govulncheck` and protobuf plugins |

`examples` is a separate unpublished module, and its local `replace` for the
root does not apply to `go install ...@version`, so
`go install .../examples/cmd/godo@version` does not work. Use the image or build
from a checkout. To start a service, copy the
[starter application](../guides/starter.md).

## Versions

- **v0 patch** (`v0.1.0` to `v0.1.1`): no breaking Go API changes. The release
  workflow compares the API with the previous version and rejects them.
- **v0 minor** (`v0.1.x` to `v0.2.0`): may break APIs. The release notes say what
  changed.
- **Release candidates** (`v0.2.0-rc.1`): for testing. `go get` skips them
  unless you ask for one or no stable version exists. APIs may still change before
  the final version, without a deprecation period.
- **From v1.0.0**: standard semantic versions. A breaking Go API change needs a new
  major version and import path.
- **Deprecation**: a replaced API gets a `// Deprecated:` comment naming its
  replacement and a release note. On v0 it stays for at least one minor release,
  unless keeping it would be unsafe; from v1 it stays until the next major version.
- **Release notes** list breaking and deprecated APIs, changed defaults and
  environment variables, a raised minimum Go version, and storage, protocol or
  rollback limits. The [migration guide](../guides/upgrading.md#migration-guide)
  says what to change.
- Published versions are never moved or reused. A bad one is retracted in
  `go.mod` and fixed by a new patch.

Pin an exact version and upgrade on purpose. The API check cannot see behavior
changes, so run your own tests too.

## Platform

| | Go | CGO | Tested on |
| --- | --- | --- | --- |
| `godo`, `actor`, `durable`, `godotest` | 1.27 or newer | `CGO_ENABLED=1` and a C compiler | `linux/amd64` |
| `client`, `proto/actor/v1` | 1.27 or newer | Not needed | `linux/amd64` |
| Published image | n/a | n/a | `linux/amd64` only |

Other platforms may work but are untested.

### Supported storage backends

| Backend | Scheme | Notes |
| --- | --- | --- |
| Cloudflare R2 | `r2://` | Signed S3-compatible API (`If-Match` / `If-None-Match`) |
| Amazon S3 | `s3://` | Standard S3 conditional writes (also tested on S3Mock) |
| Azure Blob Storage | `az://` | Standard GPv2 without hierarchical namespace; tested on Azurite ([Azure guide](../guides/azure.md)) |

### Minimum Go version

The `go` directive in the root `go.mod` is `1.(N-1).0`, where N is the latest
stable Go release, matching the two releases
[Go supports](https://go.dev/doc/devel/release#policy). The current `1.27.0`
predates this rule and is not lowered.

| Latest stable Go | Minimum |
| --- | --- |
| 1.27 (today) | `1.27.0` |
| 1.28 | `1.27.0` |
| 1.29 | `1.28.0` |

- The minimum rises only in a minor release, with a release note. Never in a
  patch.
- A dependency that needs a newer Go version is held back or replaced until the
  minimum catches up.
- CI tests the root module on both the minimum and the latest stable Go. CI and
  release builds use the latest stable patch, set by `toolchain` in `go.work`
  and by the Dockerfiles.
- The module uses `encoding/json/v2`, so it does not build with
  `GOEXPERIMENT=nojsonv2`.

## Independent versions

A release number says nothing about the layers below. Each has its own version
and its own rule for mixing old and new:

| Layer | Version | Old and new together |
| --- | --- | --- |
| Go API | Module version | One version per binary |
| HTTP, WebSocket, gRPC | `/v1/` path, `actor.v1` protobuf package | Callers and servers upgrade in either order |
| Your operations and events | Your contract's `version` | [Your contract's rules](../guides/operation-contract.md#changing-the-contract) |
| SQLite schema | Each namespace's `Migrations` list | Newer builds open older actors; older builds answer `503` for actors that use newer migrations |
| Peers in a cluster | `max_schema_version` and per-namespace migration history and digests in heartbeats | A peer gets only actors whose schema and migration history it supports |
| Object storage | Manifest `format`: `2` is the only one | Builds refuse a format they do not know and leave the actor unchanged |

### Protocol

Within `v1`, for HTTP, WebSocket and gRPC:

- Paths, headers, frame types, status codes and their retry meaning do not change.
  Protobuf fields are never renumbered, retyped or reused.
- New optional fields, headers and frame types can appear. Ignore what you do not
  know.
- An idempotency key and its bytes stay valid across a server upgrade, and so does
  a stream cursor. Both are scoped to one actor generation (one lifetime of an
  actor; `DeleteAll` ends it and the next claim starts a fresh generation). A key can
  also expire after its [window](../guides/embedding.md#how-long-to-keep-keys), 24 hours
  by default.
- A breaking change would get a new path and protobuf package, served next to `v1`
  for at least the deprecation window.

`godo` never interprets payloads, so it cannot keep your operations compatible.
Deploy the service before the callers that need a new method; until then they
get 404 / `NotFound`.

**Write-behind changes what a reply means.** Enabling it for a namespace lets a
successful unary reply be provisional, marked by `X-Actor-Provisional: true` or
`metadata["provisional"] == "true"`. Callers written before that ignore the
marker and treat the reply as durable. Stream frames cannot carry the marker, so
stream `invoke` calls always wait for durable publication. Update unary callers
first, or set `RequireDurable` on operations that must not be lost. Replies that
change the schema are always durable. See
[provisional results](../guides/operation-contract.md#provisional-results).

### SQLite migrations

- Append migrations; never edit, reorder or remove a deployed one. The bucket records
  each namespace's [migration history](../guides/storage.md#migration-history), and an
  app that differs from it fails to start with `durable.ErrSchemaConflict`. Appended
  migrations start normally. An older build with fewer migrations also starts, but
  actors that saved the newer schema are unavailable to it.
- At startup, each namespace's migrations run on a temporary empty database. If one
  fails, `Start` returns an error wrapping `actor.ErrMigration` before it opens
  storage. This cannot find failures that depend on an actor's data or the 8 MiB
  pending limit.
- Exclude deployed migrations from SQL formatters, and pin their line endings in
  `.gitattributes`. Only this may change: comments, line endings, a leading UTF-8
  BOM, trailing semicolons, how much space separates words, and space next to
  `(`, `)`, `,` and `;`. Anything else is a conflict, including keyword case and
  space around operators (`n=1` and `n = 1`). A comment counts as a space. A
  migration that contains `SELECT`, `VIRTUAL`, one of `$ @ : #`, NUL (`\x00`),
  or a vertical tab (`\v`) must stay exactly the same, because SQLite can keep
  its text. So must one with a comment that contains `INT`, `CHAR`, `CLOB`,
  `TEXT`, `BLOB`, `REAL`, `FLOA` or `DOUB`, even inside a word: SQLite reads
  comments inside a column type.
- Design schemas that rarely need one: see [schema design](../guides/schema-design.md).
- An actor migrates in its first committed write, not at deployment. Until then,
  reads run its pending migrations without saving them.
- If a migration fails on an actor's data, that actor answers 500 / `Internal` and
  stays unchanged. Other actors keep working.
- After that write, builds without the migration answer 503 / `Aborted` for that
  actor and leave it unchanged. Other actors keep working.
- A new namespace starts at schema zero and does not affect existing ones. Older
  builds answer 404 for it, and its data waits in storage.
- In a cluster, peers exchange per-namespace schema versions and migration-chain
  hashes in heartbeats. Peers from before per-namespace `Namespaces` advertise
  one `max_schema_version` for all namespaces, so finish that rollout before
  adding a migration. Release candidates reject `v0.1.0` heartbeats, so stop
  every replica before moving from a release candidate to `v0.1.0` (see
  [upgrading](../guides/upgrading.md#v010-rc2-to-v010)).

### Storage formats

- There is one format, `"format":2` in each actor's `leader.json`. Builds from
  `v0.1.0-rc.1` onward read a manifest without the `history` field.
- Once an actor keeps history (`PITR_WINDOW_DAYS` > 0), `leader.json` also
  carries the actor's `history` promise. Builds before `v0.1.0` refuse that
  manifest and leave the actor unchanged. Without history, the manifest and
  snapshot index look as before.
- `v0.1.0-rc.1` could also write a format without that field, called v1. Later
  releases reject those actors and leave their objects unchanged. See
  [upgrading](../guides/upgrading.md#v010-rc1-to-v010-rc2).
- Enable a new format only when every server that may open the prefix, including
  a rollback target, can read it.
- [`doctl export`](../guides/storage.md#offline-export-and-retention) reads state
  from older releases without running migrations, so an export has the schema the
  actor had. Use a `doctl` at least as new as the servers, except for v1 actors:
  only the one from `v0.1.0-rc.1` reads them. Exports selected by `--at-time`
  or `--at-txid` need history for the selected actor; the newest state stays
  exportable.

Changes to these formats follow
[storage format changes](../playbooks/storage-format-changes.md).

### Rollback

| Since the upgrade you have | Roll back to the previous release |
| --- | --- |
| Changed only the module version | Yes, unless its release notes say otherwise |
| Added a migration | Only actors not written since; the others return 503 |
| Added a namespace | Yes; it returns 404 until you roll forward |
| Enabled alarms | Only to a build that reads them |
| Enabled history (`PITR_WINDOW_DAYS` > 0) | Only to a build that reads the `history` field; release candidates refuse affected actors' `leader.json` |
| Enabled write-behind | Yes, after a clean shutdown; a crash can lose provisional replies |

To undo a migration, append one that reverses it. Keep every deployed migration in the
list, even when you ship the previous code again.

When you cannot roll back, roll forward with a fix. `doctl export` recovers data
for inspection, but there is no import that turns an export back into an actor.
