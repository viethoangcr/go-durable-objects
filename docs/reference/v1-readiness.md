# Readiness for v1.0.0

What must be true before v1.0.0 is proposed, with the evidence so far. **This page
does not schedule a release.** Version numbers in issues are planning targets, and
tagging or publishing any version is a separate decision made by running the
[release workflow](../playbooks/release-checklist.md).

Last updated 2026-12-26. The only published version is `v0.1.0-rc.1`.

## Checklist

| Requirement | Status | Evidence |
| --- | --- | --- |
| Supported packages, versions, platforms and deprecation are defined | Done | [Compatibility](compatibility.md) |
| Protocol, schema, peer and storage versions have separate rules | Done | [Independent versions](compatibility.md#independent-versions) |
| A service upgrades from the previous release without losing state, keys or cursors | Done | `./scripts/test-upgrade.sh` |
| An older upstream works with a newer server, and builds refuse schemas they lack | Done | `./scripts/test-upgrade.sh`, `./scripts/test-kind.sh mixed` |
| Rolling upgrade and rollback of replicas | Done | `./scripts/test-kind.sh rolling`, `./scripts/test-rollback.sh` |
| A new team can start from the template | Checkout only | `./scripts/test-starter.sh module`, `compose` and `kind` |
| Tag, image, `-version`, provenance, signature and notes agree | Done for `v0.1.0-rc.1` | `./scripts/verify-release.sh v0.1.0-rc.1` |
| The published starter builds without a `replace` | **Open** | Needs `v0.1.0`; the release workflow then runs `./scripts/test-starter.sh module v0.1.0` |
| The public Go API is reviewed and ready to freeze | **Open** | #84 |
| At least one stable v0 minor release was upgraded to the next | **Open** | No stable release exists |

## Recorded runs

On 2026-12-26, `linux/amd64`, Go 1.27, on the change that added this page:

| Command | Result |
| --- | --- |
| `CGO_ENABLED=1 ./scripts/verify.sh` | Pass, 76.2% coverage |
| `./scripts/test-consumer.sh`, `./scripts/test-starter.sh`, `./scripts/test-rollback.sh` | Pass |
| `./scripts/test-upgrade.sh` | Pass from `v0.1.0-rc.1`, in the legacy and journal formats |
| The consumer, upgrade and starter tests with a commit, and the consumer and starter tests with a `v0.1.0` tag | Pass without a `replace`, against a local Git mirror and a locally built image. This tests the scripts, not a publication |
| `./scripts/verify-release.sh v0.1.0-rc.1` | Pass, digest `sha256:422b6039…c186` |
| `./scripts/test-kind.sh rolling` and `starter` | Pass; the starter upgrade took 738 writes with no retries |

The complete kind matrix last passed on `main` at `4a8ed8d`
([run](https://github.com/viethoangcr/go-durable-objects/actions/runs/51867356936)),
before the module split and the starter.

## Remaining limitations

- **API baseline.** `gorelease` ignores candidates, so it has nothing to compare with
  until `v0.1.0` exists. The [migration guide](../guides/upgrading.md#migration-guide)
  was written from a manual comparison with `v0.1.0-rc.1`.
- **API surface.** `actor.Request` and other public types are generated protobuf types
  (#84).
- **Platforms.** Only `linux/amd64` is tested and published (#85).
- **Upgrade test.** It replaces one server at a time. Replicas of different versions are
  covered by the kind suites, whose old build is a pinned commit, not a release. The
  previous release has no `client` package, so the old upstream uses plain HTTP and gRPC.
- **TypeScript helper.** It is tested against the checkout, not against older servers.
- **Backup.** `doctl export` is one-way, and restoring a whole prefix is not documented
  or tested (#77).
- **Storage providers.** The suites use Miniflare, S3Mock and Azurite. Provider
  behavior under load is not certified (#70).
