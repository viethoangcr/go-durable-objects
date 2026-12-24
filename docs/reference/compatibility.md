# Compatibility

What a service that imports `godo` can rely on.

## Supported packages

| Package | Status |
| --- | --- |
| `go-durable-objects` (`godo`), `actor`, `durable`, `proto/actor/v1` | Public API, covered by the version rules below |
| `cmd/*`, `examples/*` | Runnable programs and samples. Copy them, do not import them |
| `internal/*` | Private |

## Versions

- **v0 patch** (`v0.1.0` → `v0.1.1`): no breaking Go API changes. The release
  workflow compares the API with the previous version and rejects them.
- **v0 minor** (`v0.1.x` → `v0.2.0`): may break APIs. The release notes say what
  changed.
- **Release candidates** (`v0.2.0-rc.1`): for testing. `go get` skips them
  unless you ask for one or no stable version exists.
- Published versions are never moved or reused. A bad one is retracted in
  `go.mod` and fixed by a new patch.

Pin an exact version and upgrade on purpose. The API check cannot see behavior
changes, so run your own tests too.

## Platform

Go 1.27 or newer, `CGO_ENABLED=1` and a C compiler. CI and the published image
cover `linux/amd64` only; other platforms are untested.

## Stored data

Storage formats have their own version numbers, separate from the module
version. A newer version may write data an older one cannot open, so test the
upgrade on a copy and read the release notes before relying on a rollback. See
[rollout](../operations/operations.md#rollout) and
[storage format changes](../playbooks/storage-format-changes.md).
