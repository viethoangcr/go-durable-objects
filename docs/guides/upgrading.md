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
deployment. Until then you can [roll back](../reference/compatibility.md#rollback).

For replicas, also follow [rollout](../operations/operations.md#rollout) and
[Kubernetes](kubernetes.md).

## Migration guide

### v0.1.0-rc.1 to v0.1.0

Services that use `godo.ConfigFromEnv` need no source changes. Stored data and the
protocol are compatible in both directions.

**Library defaults now match the server's.** This changes behavior only if you build
`durable.Config` or `actor.Options` yourself:

- The zero `durable.FormatConfig` writes the v2 journal with inline deltas; it used to
  write v1. `DisableJournal` and `DisableInline` replace `EnableJournal` and
  `EnableInline`. Only actors created from now on use v2. Existing actors stay in v1,
  and their next write adds point-in-time history, as `EnablePITR` does.
  `v0.1.0-rc.1` reads all of this. Set `DisableJournal: true` while an older build
  shares the prefix, or if you may roll back to one.
- An empty `actor.EvictionConfig.Policy` means `adaptive`; it used to mean `static`.
  Without pressure it closes idle databases after 10 minutes and evicts idle actors
  after 60, and `Cache.IdleDBClose` and `Cache.IdleEvict` can only raise those limits.
  Set `Policy: "static"` if you rely on shorter timers. This includes
  `godo.LocalConfig`.

```go
// Before
Format: durable.FormatConfig{EnableJournal: true, EnableInline: true},
// After: leave Format out. To keep writing v1:
Format: durable.FormatConfig{DisableJournal: true},
```

**Handoff compares `ClusterOptions.BinaryVersion` as a semantic version** when it is
one, so `v0.10.0` now ranks above `v0.9.0`. Other labels still compare as text, and
rank below semantic versions.

**`durable.StoreConfig` is now an interface** (#79). Replace the single struct and its
`Scheme` with the type for your backend:

```go
// Before
Store: durable.StoreConfig{Scheme: "s3", Region: region, Bucket: bucket, Prefix: prefix},
// After: durable.R2Config, durable.S3Config or durable.AzureBlobConfig
Store: durable.S3Config{Region: region, Bucket: bucket, Prefix: prefix},
```

**`durable.Config` and `durable.Peer` are no longer comparable.** Replace `==` with
`Config.IsZero`, `Peer.Equal` or `Peer.IsZero`.

**`cmd/godo` and `examples/*` left the published module.** Use the image, or copy the
source from a checkout. `go install .../cmd/godo@version` no longer works.

**Do not set `GOEXPERIMENT=nojsonv2`.** The module uses `encoding/json/v2`.
`WRITE_BEHIND_WINDOWS` now rejects duplicate namespaces; stored data is unchanged.
Marshaling `durable.Config` with `encoding/json/v2` needs `FormatDurationAsNano(true)`
from `encoding/json`, because v2 has no default for `time.Duration`.

New, and optional: the `client` and `godotest` packages, `Config.Cluster`,
`Config.Auth`, client TLS, per-app logging, metrics and tracing, and the
[starter application](starter.md) to copy.

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| `undefined: sqlite3...` or a missing compiler | CGO is off | Set `CGO_ENABLED=1` and install a C compiler |
| `go get` picks an old or candidate version | `@latest` skips candidates while a stable version exists | Name the exact version |
| `unknown revision` right after a release | The Go proxy caches a missing version for up to 30 minutes | Wait, then retry |
| `go.mod requires go >= ...` | The [minimum Go version](../reference/compatibility.md#minimum-go-version) rose | Upgrade Go, or stay on the previous minor release |
| Builds use a local checkout | A `go.work` or `replace` | Set `GOWORK=off` and remove the `replace` |
| Some actors return 503 after a rollback | They have a newer migration | Deploy the build that has it |
| 404 for a new method or namespace | An older server answered | Finish the rollout |
| 409 on a retry | The bytes changed, or the key was reused | Resend the original request |
| Stream closes with 1008 after `subscribe` | The cursor is above the head, usually a recreated actor | Reset the cursor and reload state |

For load, latency and storage problems, see
[tuning](tuning.md#7-symptom--fix-quick-troubleshooting).
