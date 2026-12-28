# Testing and verification

## Test your own actors

The `godotest` package runs the actor definition you ship: real SQLite turns
over in-memory storage, with no network, cloud account or cleanup code. It adds
no modules to your build.

```go
func TestRestock(t *testing.T) {
	t.Parallel()
	h := godotest.New(t, actor.Registry{"inventory": inventory()}, godotest.Options{})
	res := h.MustInvoke(t.Context(), &actor.Request{
		Namespace: "inventory", ActorId: "widget", Method: "restock",
		IdempotencyKey: "restock-1", Payload: []byte(`{"quantity":10}`),
	})
	if got := string(res.GetPayload()); got != `{"available":10}` {
		t.Fatalf("restock = %s", got)
	}
}
```

Each harness has its own store, directory and metrics registry, so tests can run
in parallel. It drains itself when the test ends. A harness reports failures to
the test that created it, so create one inside each `t.Run`.

| To test | Use |
| --- | --- |
| Errors, rollback, key conflicts | `WantError` |
| Replay | `MustInvoke` twice with the same request |
| A schema upgrade | One `NewStore` passed to two harnesses, closing the first |
| Alarms | `NextAlarm` and `DeliverAlarm`, inside `testing/synctest` to skip the wait |
| Stream events | `Subscribe`, then `WantEvent` |
| A lost storage response | `LoseNextResponse`, then retry the same request |
| Other publication faults, or cancellation mid-commit | `InterceptPublish` |
| State kept outside SQLite by mistake | `Reactivate` |

Handlers must not do external I/O. Pass a fake client to the alarm's prepare
function or your outbox sender, both of which run outside the turn.

The [inventory tests](../../examples/inventory/inventory_test.go) cover the
minimal, table-driven error and upgrade cases. The
[package tests](../../godotest/godotest_test.go) cover the rest.

### Reactivation is not recovery

| | Harness on `NewStore` | `durable.Open` on a `Bucket` |
| --- | --- | --- |
| State lives in | This test process | An S3 endpoint that outlives the publisher |
| `Reactivate`, or a second harness | Reloads from memory | Restores from stored objects |
| Leases, fencing, crash recovery | Not tested | Tested |
| Speed | Milliseconds | Milliseconds, or 15 s when a lease must expire |

`godotest.Store` supports alarms so that you can test them.
`actor.NewVolatile` and `-local` still reject alarms and lose all state on exit.

### Test durable recovery

`godotest.NewBucket` is an in-memory S3 endpoint for the production publisher.
Any credentials work, so tests never need real ones:

```go
server := httptest.NewServer(godotest.NewBucket())
t.Cleanup(server.Close)
pub, err := durable.Open(t.Context(), durable.Config{
	Store: durable.S3Config{
		Endpoint: server.URL, Region: "us-east-1", Bucket: "test", Prefix: "inventory/v1/",
		AccessKeyID: "test", SecretAccessKey: "test",
	},
	LeaseTTL:      15 * time.Second,
	Observability: actor.ObservabilityOptions{MetricsRegisterer: prometheus.NewRegistry()},
})
if err != nil {
	t.Fatal(err)
}
t.Cleanup(pub.Close) // runs after the harness drains
h := godotest.New(t, registry, godotest.Options{Publisher: pub})
```

Copy the cases you need from
[`durable_test.go`](../../godotest/durable_test.go):

- **Drain and migration:** close a harness during a turn, then open the bucket
  with an upgraded definition.
- **Crash recovery:** kill a child process after its commit and recover in the
  parent. The new owner must wait out the 15-second lease, so `-short` skips it.
- **Fencing:** partition an owner, let another take over, then reconnect the
  first. `-short` skips this too.
- **Alarms:** run the production scanner, `Publisher.RunAlarms`.

`Bucket` accepts any signature and has no latency. Run the suites below to check
a real S3 implementation, and the kind suites for multi-replica routing.

## Test suites

The Go protobuf plugins and linters are pinned as Go tools in `tools/go.mod`.
Generate with `./scripts/proto.sh` after editing the contract.
`./scripts/verify.sh` covers every Go module. It checks generated files,
formatting, module tidiness, that the root needs no nested module and examples
import no private package, vet, staticcheck, revive exported-comment rules,
the root module's function complexity limits (`complexity.toml`),
race tests with a 60% statement coverage baseline, the `internal/store` tests on
32-bit x86 (compiled but not run unless the host is linux/amd64), and the build.

## Static checks, coverage and fuzzing

CI runs `shellcheck scripts/*.sh`, `actionlint`, and `./scripts/verify.sh vuln`
(govulncheck) in addition to `./scripts/verify.sh`. The script accepts `lint`
or `test` to run one stage for parallel jobs. The `library` job tests the root
module alone on the minimum and the latest stable Go.

| Job | Workflow | Pull request | Merge to `main` | Nightly and manual |
| --- | --- | --- | --- | --- |
| lint, test, library, integration | `ci.yml` | if the changed paths need it | yes | yes |
| `package`: `test-consumer.sh` and `test-starter.sh module` | `ci.yml` | no | no | yes |
| `kind-smoke`: `./scripts/test-kind.sh single` | `kind.yml` | if the changed paths need it, unless labeled `full-ci` | no | no |
| `kind-failover`: `./scripts/test-kind.sh failover` | `kind.yml` | if the changed paths need it, unless labeled `full-ci` | no | no |
| full kind matrix | `kind.yml` | only if labeled `full-ci` | no | yes |

[`scripts/ci-changes.sh`](../../scripts/ci-changes.sh) maps changed paths to jobs, and
a path it does not name runs them all. A change to documentation alone runs none,
except the starter guide, whose commands a test runs. If a job starts to read files
from another directory, update the script and `scripts/test-ci-changes.sh`. To see
the jobs for your branch, run
`./scripts/ci-changes.sh "$(git merge-base origin/main HEAD)" HEAD`.

`main` requires `ci-ok` and `kind-ok`, not the jobs themselves. They pass once every
selected job has passed.

Label a pull request `full-ci` if it changes stored data, publication, the actor
loop, routing or the kind suites; `kind-ok` then waits for the matrix. Run
`./scripts/test-consumer.sh` or `./scripts/test-starter.sh` yourself if it changes
module dependencies, the public API, `examples/inventory` or the starter.

Dependabot PRs for Go, npm and Docker merge themselves once the checks required
on `main` pass and the branch is up to date with `main`, except major versions.
Major versions and GitHub Actions updates need a manual merge. An auto-merge does
not start a CI run on `main`; the nightly run covers it, including the `package`
job. A release requires green runs of both workflows on the exact commit: start
any that is missing with `gh workflow run ci.yml --ref main` or
`gh workflow run kind.yml --ref main`.

Run `./scripts/coverage.sh`
directly to create a race coverage report and enforce the baseline (override
with `COVERAGE_MIN=...`). The coverage percentage counts only service runtime
packages (root, `actor/`, `client/`, `cmd/`, `durable/`, and `internal/`). Tests in
`examples/` (including the server), `godotest/`, `scripts/`, and generated
`proto/` files still run, but their statements do not affect the coverage score.
Fuzz targets cover bucket configuration, actor key parsing, cursor gaps and stream
frame JSON:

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
  S3Mock (exercising both `durable.R2Config` and `durable.S3Config`) and Azurite
  (`az://`) suites with both inline (`OpenFresh` + `LeaseBoundedReads`)
  and external journal deltas: probes, conditional writes, recovery (including
  ungraceful owner-loss takeover on Azurite), alarms, streams, export and
  deletion.
* `node --test examples/inventory/contract/contract.test.mjs` requires Node 24,
  Go and a C compiler. It runs the [operation contract](operation-contract.md)
  fixtures against the real inventory service.
* `node --test examples/inventory-upstream/server.test.ts` has the same needs. It
  runs [upstream](../../examples/inventory-upstream/README.md) processes against
  the inventory service on an in-memory S3 server: a lost committed reply finished
  by another instance, conflicts, denied tenants, a backend restart and event resume.
* `./scripts/test-inventory-compose.sh` requires Docker. It builds both images
  from a copy outside the repository, starts them with Compose on S3Mock, and
  replaces the backend container to check recovery.
* The [Go client](clients.md) runs against a scripted backend in `client/`, and against
  the real inventory service with the shared fixtures and connection faults in
  `examples/inventory/client_test.go`.
* `./scripts/test-consumer.sh [version]` copies `examples/inventory` into a
  clean module with `GOWORK=off`, then tests, builds and runs it. It also
  checks the Go and CGO requirements, prints the module count, and checks that
  example packages stay out of the build and that example, integration and tool
  modules stay out of the module graph. Without an argument it uses the
  checkout; with a tag or commit it downloads the published module.
* `./scripts/test-starter.sh [module [version]|compose|kind]` copies the starter to a
  temporary directory with the commands in the [guide](starter.md#create-it), sets
  `GOWORK=off`, and tests the result as a downstream team would.
  `module` (default) runs its tests, adds the operation in
  `scripts/starter/add-operation.patch`, restarts the durable server on an in-memory
  S3 server, exports an actor offline, and checks the Compose files and rendered
  manifests; it needs `patch`, Python 3, kubectl and Docker Compose. With a tag or commit
  it downloads the library instead of replacing it. `compose` runs both
  images on S3Mock. `kind` has the same needs as the
  [distributed suites](#distributed-verification): it deploys one server, replaces
  it, moves to a cluster, and upgrades both services while writing through the
  upstream.

## Reproduce the failure test without cloud credentials

Run `./scripts/test-kind.sh single` with Linux, Docker, the kind
release in `scripts/kind/version`, kubectl 1.37, Python 3, OpenSSL and GNU
coreutils. The PR workflow runs the same full test. The script builds both
images, creates a uniquely named kind cluster with a dedicated kubeconfig, and
binds a random loopback port. An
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

Run `./scripts/test-kind.sh multi`, `./scripts/test-kind.sh mixed`,
`./scripts/test-kind.sh rolling` and `./scripts/test-kind.sh failover` with the
single-suite prerequisites plus Go (and local Git history containing commit
`ad720a5` for `rolling`). All run in disposable three-worker `kind`
clusters with signed Miniflare on the control plane:

- **`rolling`:** Builds commit `ad720a5`, the last one before `encoding/json/v2`,
  via `git archive` and the current checkout separately, rolling the Deployment
  forward and back at counter schema 1. Both write the same journal format, so each version
  restores and extends the other's manifests, then replays every recorded key.
  One idle actor per rollout needs both a compacted snapshot and a sealed
  segment written by the outgoing version. A fixed-rate host client sends increments and strong
  reads through one NodePort Service with **no client retries** until replaced
  boots release and exit; any transport error, traffic gap, or SQLite receipt
  mismatch fails the run.
- **`mixed`:** Runs a separate canary Deployment sharing the Service and bucket
  with a different migration set (`COUNTER_SCHEMA`). Holds two conditional
  creates until both reach storage, rejects signed GETs and PUTs separately on
  a test actor's manifest, and verifies that migrated state routes only to a
  capable owner with exact replay and zero lost writes.
- **`multi`:** Verifies public DNS, balanced unary calls, and four live room
  broadcasts across all three pod IPs on one gRPC `ClientConn`. Checks five
  peer sockets per proxy, drives gRPC and WebSocket streams through owner/proxy
  kills and drain, verifies release/epoch/successor across ten counters, kills
  a second boot mid-snapshot-GET after takeover CAS so a third boot must claim
  and restore byte-for-byte, and checks historical and current `doctl` exports
  against the host ledger.
- **`failover`:** Drives concurrent load-balanced and non-owner proxy clients
  against one hot counter actor across three sequential owner faults: clean pod
  deletion (`kubectl delete pod`), full rolling restart (`kubectl rollout
  restart`), and hard container crash (`SIGKILL`). Tune concurrency with
  `FAILOVER_LB_WRITERS` (default `12`), `FAILOVER_LB_READERS` (`12`),
  `FAILOVER_PROXY_WRITERS` (`4`), `FAILOVER_PROXY_READERS` (`4`),
  `FAILOVER_INTERVAL_MS` (`50`), and save the structured JSON report with
  `FAILOVER_RESULTS=/path/to/results.json`. Records raw first-attempt status
  codes, tail latencies, and Prometheus counters, asserting exact-once writes,
  idempotent replays, and per-reader monotonicity across all ownership epochs.

These modes also check client histories for
[linearizability](#linearizability-checks).

See the [architecture overview](../architecture.md) and
[v1–v3 reference](../reference/evolution-v1-to-v3.md) for details.

## Distributed simulation

`go test ./durable -run TestDistributedSimulation` runs 50 deterministic
seeds of 1,000 steps across three processes and eight actors per seed. The steps
drive the publisher directly, with the inline binary journal, 2s idle
confirmation, and both local and strong read validation. Recovery then runs actor
managers with `OpenFresh` and `LeaseBoundedReads`, including a brand-new actor.
Nothing is evicted, so eviction policies are not covered here.
It uses virtual time, the production lease/claim/publication code, native
SQLite and real LTX restores. Data PUTs inject 8% pre-apply 503, 4% lost
response and 4% post-apply 503; control faults pause renewals separately.
Checks include stale CAS and read rejection, committed checksums, SQLite
history prefixes and version fencing. After a fleet restart, the production
routers must rediscover compatible owners and restore all eight actors
through a simulated unary transport that drops requests and committed replies.
Under concurrent traffic one owner then dies or, on odd seeds, stops renewing its
lease but keeps running, and must refuse reads once another process takes over.
Due alarms are scheduled with ledger writes. The simulation removes a seeded
subset of hints before recovery and checks 400 committed deliveries through
the production scanner and simulated RPC. Kind exercises the actual transport;
a frozen Docker worker is not an AZ outage. No production R2, SLA or failover
bound is implied.

## Linearizability checks

`internal/testutil/linearizability` records what every client saw and uses
[Porcupine](https://github.com/anishathalye/porcupine) to look for one order of
operations, consistent with real time, that a sequential counter could have
produced. This catches stale reads, split-brain writes and lost acknowledged
writes that no single client can notice. Only tests import the package.

| Outcome | Results | Meaning in the history |
| --- | --- | --- |
| OK | `200`, nil error | Took effect between call and return |
| Rejected | `400`, `404`, `409`, `413`, `429` and their actor errors | No effect; `Router.Invoke` returns `503` instead if any earlier attempt of the call was ambiguous |
| Unknown | Everything else: `408`, `500`, `503`, `504`, timeout, disconnect | May take effect at any time after the call, or never |

Attempts sharing an actor and idempotency key are one mutation. It takes effect
between the first attempt that was not rejected and the first success, or at any
later time if none succeeded. Every success must return the original value.

- `TestDistributedSimulation` records the seeded schedule, recovery and a final
  phase in which six clients overlap on two actors through all three routers
  during storage and wire faults and one owner takeover. History order comes
  from a counter of calls and returns, not from virtual timestamps, which tie.
  Client choices are seeded, but goroutines runnable at the same virtual instant
  can interleave differently between runs.
- The `failover`, `rolling`, `multi` and `mixed` kind modes record counter
  requests with `scripts/kind/history.py` on one monotonic clock and check them
  with `scripts/kind/checkhistory`, even when the test has already failed.
  `multi` and `mixed` leave out actors that alarms or unrecorded peer calls
  mutate.

A violation fails with the path of an interactive HTML timeline,
`linearizability-*.html` in `$TMPDIR` or `/tmp`. CI uploads it as an artifact.
A search that exceeds one minute fails as undecided, never as a pass.

## Reproducible validation and cost benchmark suite

Use `./scripts/run-validation.sh` to rerun every automated and manual check
(static lint, race coverage, Node upstream tests, starter tests,
S3Mock integration, Miniflare R2, `kind` single/multi/rolling and starter, and the
parameterized cost benchmark)
and compare benchmark metrics against the checked-in baseline in
`scripts/bench/baseline.json`.

```sh
./scripts/run-validation.sh --list                     # show suites, stages, modes, scenarios, params
./scripts/run-validation.sh --suite fast               # ~1 min offline lint + -short -race (5 DST seeds)
./scripts/run-validation.sh --suite quick              # lint, unit, node, starter, integration, r2
./scripts/run-validation.sh --suite bench              # 3-worker kind benchmark + baseline comparison
./scripts/run-validation.sh --suite bench \
  --modes optimized,optimized_batched \
  --param warm_single_ops=100 \
  --fail-on-regression                                 # override parameters & gate on thresholds
./scripts/run-validation.sh --suite bench \
  --net-profile s3_same_region --net-seed 42           # simulate real S3/R2 latency
./scripts/run-validation.sh --suite bench \
  --net-profile r2_typical --modes resilience          # brownout 503/drop + short/long blackouts
./scripts/run-validation.sh --suite bench \
  --replicas 2 --pod-cpu-limit 2 --pod-mem-limit 4Gi --idle-close-s 60 \
  --net-profile s3_same_region \
  --modes stress,stress_warm_reads,stress_write_behind \
  --param stress_rps=1000 --param stress_duration_s=20 --param stress_actors=5000 --param stress_dist=zipf
./scripts/run-validation.sh --compare-only <results.json>
./scripts/run-validation.sh --update-baseline <results.json>
```

### Production latency & outage simulation

The Miniflare proxy (`scripts/r2/netem.mjs`, wired into `scripts/r2/barrier.mjs`)
injects seeded log-normal latency per S3 verb (`GET`, `PUT`, `LIST`, `DELETE`,
`HEAD`), optional tail spikes, random pre-apply `503`s, drop-after-apply lost
PUT responses, and full storage blackouts (`hang`, `503`, `reset`):

| Profile | Description | GET p50/p95 (ms) | PUT p50/p95 (ms) | LIST p50/p95 (ms) | Extra faults |
| --- | --- | --- | --- | --- | --- |
| `local` | Default zero added delay | 0 / 0 | 0 / 0 | 0 / 0 | None |
| `s3_express_one_zone` | AWS S3 Express One Zone (single-AZ) | 3 / 7 | 4 / 8 | 8 / 18 | None |
| `s3_same_region` | AWS S3 Standard same-region VPC | 25 / 45 | 35 / 95 | 55 / 140 | None |
| `r2_typical` | Cloudflare R2 direct S3 API (small objects) | 85 / 240 | 190 / 380 | 120 / 320 | 1% +1.5s tail spike |
| `r2_degraded` | Congested / cross-region R2 | 150 / 500 | 320 / 900 | 220 / 700 | 3% 503, 3% +2.5s spike |

The `resilience` mode adds two correctness scenarios:
- `brownout_chaos` — concurrent mutations with randomized latency, `503`s, and
  drop-after-apply lost responses; checks exact idempotent replay, zero
  duplicates, and offline `doctl` export integrity.
- `outage_blackout` — hangs all object storage traffic for both a short window
  (`< LEASE_TTL_S`, `4s`) and an extended window (`> LEASE_TTL_S`, `18s` triggering
  lease expiry self-fencing and pod restarts); verifies zero lost acks, zero
  duplicates, exact replays, and offline `doctl` export integrity.

### Structure and customization

- `scripts/bench/config.json` — declarative cluster settings, cloud pricing
  rates, regression thresholds, default scenario parameters, and mode
  definitions (each with `env` overrides, `scenarios`, and optional
  `scenario_params`).
- `scripts/bench/baseline.json` — verified baseline metrics captured from the
  real `kind` cluster run in
  [reference/evolution-v1-to-v3.md](../reference/evolution-v1-to-v3.md).
- `scripts/bench/scenarios.py` — `@register("name")` scenario registry. Add a
  new scenario by defining a decorated function returning a JSON-serializable
  dict and listing its name in `scripts/bench/config.json`.
- `scripts/bench/metrics.py` — Prometheus text parser, diffing, percentiles,
  and USD/M cost projection.
- `scripts/bench/compare.py` — baseline comparator emitting terminal and
  Markdown tables with `BETTER` / `SAME` / `WARN` / `REGRESSION` classification
  and correctness proof checks.
- `scripts/bench/runner.py` — CLI driver invoked by
  `./scripts/test-kind-bench.sh`.
- `scripts/bench/test_bench.py` — Python `unittest` suite covering config
  completeness, parameter coercion, metrics parsing/costing, and regression
  detection (`python3 -B -m unittest discover -s scripts/bench -v`).
