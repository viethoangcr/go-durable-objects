# Testing and verification

## Test suites

The Go protobuf plugins and linters are pinned as Go tools in `go.mod`.
Generate with `./scripts/proto.sh` after editing the contract.
`./scripts/verify.sh` checks generated files, formatting, module tidiness,
vet, staticcheck, revive exported-comment rules, race tests with a 60%
statement coverage baseline, and the build.

## Static checks, coverage and fuzzing

CI runs `shellcheck scripts/*.sh`, `actionlint`, and
`go tool govulncheck ./...` in addition to `./scripts/verify.sh`. The script
accepts `lint` or `test` to run one stage for parallel jobs. Pull requests run
lint, test, integration and `kind-single`; pushes to `main`, manual runs and
PRs labeled `full-ci` run the full kind matrix. Run
`./scripts/coverage.sh` directly to create a race coverage report and enforce
the baseline (override with `COVERAGE_MIN=...`). Fuzz targets cover bucket
configuration, actor key parsing, cursor gaps and stream frame JSON:

```sh
go test -fuzz=FuzzParseBucket ./internal/config
go test -fuzz=FuzzParseDataKey ./internal/store
go test -fuzz=FuzzCursorApply ./actor
go test -fuzz=FuzzStreamFrameJSON ./actor
```

* `./scripts/test-r2.sh` requires Node 24 and npm. It exercises the signed
  adapter against a temporary Miniflare bucket on loopback using fixture
  credentials, including invalid signature rejection, startup probe, restart,
  replay, snapshot publication, retention, deletion and offline SQLite export.
* `./scripts/test-integration.sh` requires Docker and runs the testcontainers
  S3Mock suite for both legacy and PITR storage formats: probes, conditional
  writes, recovery, alarms, streams, export and deletion.
* `./scripts/test-rollback.sh` also needs the merged #7 commit in local Git
  history. It builds that version to seed a bucket and reopen it after a
  canary.

## Reproduce the failure test without cloud credentials

Run `./scripts/test-kind.sh single` with Linux, Docker, kind v0.33.0,
kubectl 1.37, Python 3, OpenSSL and GNU coreutils. The PR workflow runs the
same full test. The script builds both images, creates a uniquely named kind
cluster with a dedicated kubeconfig, and binds a random loopback port. An
independent Miniflare pod serves signed HTTPS with fresh fixture credentials
and a per-run certificate. Its lifetime spans both application failures.

The host client records 10,000 acknowledged increments under stable keys.
For each fault the fixture holds a successful hot-actor manifest PUT response
**after** Miniflare commits it. Without a pending mutation the barrier times
out and the driver refuses to inject the fault. The driver observes the
held connection closing independently of replacement readiness. It requires
the matching CAS and the affected key's first request to disconnect within
eight seconds, before the S3 timeout. That request must have completed its
send before the fault; a timeout or failed reconnect cannot count as proof.
It verifies SIGKILL against the exact prior container ID and restart count,
forced pod replacement, volume markers, stale cache removal, pressure
rejection, and disk reclamation across 96 cold actors. After eviction it checks
the counter **before** retrying any acknowledged write, replays all 10,000 keys
against the independent ledger, then checks the counter again. Disconnections
and retryable errors are expected; this tests correctness, not availability
or real R2 performance. The fixture logs diagnostics on failure and removes
the disposable cluster, image tags, keys and ledger on exit.

## Distributed verification

Run `./scripts/test-kind.sh multi`, `./scripts/test-kind.sh mixed` and
`./scripts/test-kind.sh rolling` with the single-suite prerequisites plus
Go and the Git history for merged PR #14. All run in disposable
three-worker kind clusters with signed Miniflare on the control plane.
`rolling` builds #14 (`ffa7edc`) from `git archive` and this checkout
separately. It rolls the Deployment forward and back at counter schema 1.
Every outgoing boot owns a test counter. A fixed-rate host client sends
increments and strong reads through one NodePort Service until the replaced
boots have released their actors and exited. A single transport, status
or deadline failure, a traffic gap or any SQLite receipt mismatch fails
the run. There are no client retries. This tests one compatible pair,
not arbitrary upgrades, persistent client connections or schema downgrades.

The mixed driver creates a separate canary Deployment from the rendered
stable template with a disjoint selector. They share the Service and bucket
but use different migration sets in the same image. This failure suite
allows retries and checks that migrated state requires a capable owner.
The fixture holds two conditional creates until both requests reach storage,
observes successful PUTs for fault targeting, and rejects signed GETs and
PUTs separately on a test actor's manifest. The PUT test requires successful
GETs during interruption and verifies recovery with the same mutation key.
Only the host's successful client responses populate the expected ledger.
The driver checks every key, contiguous results, and the counter before
and after replay. `multi` verifies public DNS, balanced unary calls and
four live room broadcasts across all three pod IPs on one gRPC ClientConn.
It checks five peer sockets per proxy and drives gRPC and WebSocket streams through
targeted owner and proxy failures and drain, checking payloads and sequences
from an independent host ledger. It checks release, epoch, successor and
unchanged head for ten counters before sending traffic after drain.
It also kills a second boot after its takeover CAS, with the signed
snapshot GET held after one byte. A third boot must claim the next epoch,
restore the unchanged head, replay every original result and match the
exported SQLite receipts byte for byte before retrying the interrupted key.
It requires a published replacement snapshot
before killing the owner and compares historical and current `doctl` exports
against the ledger after failover. See the [implementation plan](implementation-plan.md)
for observed counts and scope.

## Distributed simulation

`go test ./durable -run TestDistributedSimulation` runs 50 deterministic
seeds of 1,000 steps across three processes and eight actors per seed.
It uses virtual time, the production lease/claim/publication code, native
SQLite and real LTX restores. Data PUTs inject 8% pre-apply 503, 4% lost
response and 4% post-apply 503; control faults pause renewals separately.
Checks include stale CAS and read rejection, committed checksums, SQLite
history prefixes and version fencing. After a fleet restart, the production
routers must rediscover compatible owners and restore all eight actors
through a simulated unary transport that drops requests and committed replies.
Due alarms are scheduled with ledger writes. The simulation removes a seeded
subset of hints before recovery and checks 400 committed deliveries through
the production scanner and simulated RPC. Kind exercises the actual transport;
a frozen Docker worker is not an AZ outage. No production R2, SLA or failover
bound is implied.
