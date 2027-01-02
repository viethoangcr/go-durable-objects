# Testing and verification

This guide has two parts:

1. **[Test your own actors](#test-your-own-actors):** For application developers testing custom actors locally with `godotest` (no cloud account required).
2. **[Verifying `godo`](#verifying-godo):** For `godo` contributors running lint, coverage, fuzzing, integration, Kubernetes (`kind`), soak, and benchmark suites.

---

## Test your own actors

The `godotest` package runs your real actor definitions and SQLite transactions over an in-memory store with no network, cloud account, or extra module dependencies. Each test instance gets an isolated store, directory, and metrics registry (safe for `t.Parallel()`), and drains automatically when the test finishes. Create one instance per `t.Run`.

Keep the tests in the [actor's package](embedding.md#lay-out-an-actor-package), in `actor_test.go`:

```go
func TestRestock(t *testing.T) {
	t.Parallel()
	h := godotest.New(t, actor.Registry{Namespace: Definition()}, godotest.Options{})
	res := h.MustInvoke(t.Context(), &actor.Request{
		Namespace: Namespace, ActorId: "widget", Method: "restock",
		IdempotencyKey: "restock-1", Payload: []byte(`{"quantity":10}`),
	})
	if got := string(res.GetPayload()); got != `{"available":10}` {
		t.Fatalf("restock = %s", got)
	}
}
```

| What to test | `godotest` helper |
| --- | --- |
| Errors, rollbacks, and key conflicts | `WantError` |
| Idempotent replay | Call `MustInvoke` twice with the same request |
| Schema migrations on existing data | Pass one `NewStore` to two instances (closing the first) |
| Alarms | `NextAlarm` and `DeliverAlarm` (inside `testing/synctest` to skip wall-clock waits) |
| Stream events | `Subscribe`, then `WantEvent` |
| Lost storage response | `LoseNextResponse`, then retry the same request |
| Custom publish faults or mid-commit cancel | `InterceptPublish` |
| Accidental state stored outside SQLite | `Reactivate` |

Handlers must not do external I/O. Inject fake clients into your alarm callback or outbox sender instead. See [the inventory tests](../../examples/inventory/internal/actors/inventory/actor_test.go) and [`godotest/godotest_test.go`](../../godotest/godotest_test.go).

### In-memory store compared to durable recovery

| | `godotest.NewStore` (default) | `durable.Open` with `godotest.NewBucket` |
| --- | --- | --- |
| Storage | In-process memory | In-memory S3 HTTP endpoint |
| `Reactivate` or second instance | Reloads from memory | Full object-storage restore |
| Leases, fencing, and crash recovery | Not tested | Tested |
| Speed | Milliseconds | Milliseconds (or 15 seconds when waiting out a lease) |

`godotest.Store` supports alarms for testing. Local volatile mode (`-local` and `actor.NewVolatile`) rejects alarms.

### Test durable recovery

`godotest.NewBucket()` provides an in-memory S3 endpoint that accepts any credentials:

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
t.Cleanup(pub.Close) // runs after the test instance drains
h := godotest.New(t, registry, godotest.Options{Publisher: pub})
```

See [`godotest/durable_test.go`](../../godotest/durable_test.go) for copyable drain and migration, crash-recovery, lease-fencing, and `Publisher.RunAlarms` tests.

---

## Verifying `godo`

### Which command should you run?

| Goal | Command | Requirements |
| --- | --- | --- |
| Fast offline inner loop (about 1 minute) | `./scripts/run-validation.sh --suite fast` | Go 1.27 or newer and a C compiler |
| Full Go lint, race coverage (60% minimum), and build | `CGO_ENABLED=1 ./scripts/verify.sh` | Go 1.27 or newer and a C compiler |
| Pre-PR integration (lint, unit, Node, starter, S3, Azure, and R2) | `./scripts/run-validation.sh --suite quick` | Go, Docker, and Node 24 |
| Kubernetes (`kind`) failure and failover suites | `./scripts/test-kind.sh single\|multi\|mixed\|rolling\|failover\|chat\|editor\|agents\|starter\|swarm` | Linux, Docker, pinned `kind`, `kubectl 1.37`, Python 3, and OpenSSL |
| Local soak tests (`soak` or `fleet`) | `./scripts/test-kind.sh soak\|fleet` | Same as `kind` (use a dedicated host for 24-hour runs) |
| File retention rules in [TLA+](../../spec/README.md) | `./scripts/spec.sh` | Docker and 6 GB of free memory |
| Cloud-latency and fault benchmarks | `./scripts/run-validation.sh --suite bench` | Same as `kind` |

Regenerate protobuf code after editing `proto/` with `./scripts/proto.sh`. Go linters are pinned in `tools/go.mod`.

## Static checks, coverage, and fuzzing

`./scripts/verify.sh [all|lint|test|vuln]` checks generated files, formatting, `go mod tidy`, module isolation, `vet`, `staticcheck`, `revive`, root complexity limits (`complexity.toml`), `-race` tests with a 60% runtime-package statement coverage floor (`./scripts/coverage.sh`, counting root, `actor/`, `client/`, `cmd/`, `durable/`, and `internal/`), 32-bit `internal/store` builds and tests, and package builds. CI also runs `shellcheck scripts/*.sh`, `actionlint`, and `./scripts/verify.sh vuln` (`govulncheck`), and tests the root module alone on both the minimum and latest stable Go versions.

### CI workflows and path routing

| Job | Workflow | Pull request | Merge to `main` | Nightly or manual |
| --- | --- | --- | --- | --- |
| `lint`, `test`, `library`, `integration` | `ci.yml` | if changed paths match | yes | yes |
| `package` (`test-consumer.sh`, `test-starter.sh module`) | `ci.yml` | no | no | yes |
| `every-failure` (16 slices of `TestEveryFailure`) | `ci.yml` | no | no | yes |
| `kind-smoke` (`single`) and `kind-failover` (`failover`) | `kind.yml` | if changed paths match (unless `full-ci`) | no | yes |
| Full `kind` matrix (`single`, `multi`, `mixed`, `rolling`, `failover`, `chat`, `editor`, `agents`, `starter`, `swarm`, `soak`, `fleet`) | `kind.yml` | only with `full-ci` label | no | yes |
| `spec` (`spec.sh`, in 5 parts) | `spec.yml` | no | no | manual |

**Run everything on GitHub:** push your branch, then run `./scripts/test-github.sh`. It starts the three workflows in
their full form, waits, and prints the result of each job. Name workflows to run only some: `./scripts/test-github.sh ci.yml`.

[`scripts/ci-changes.sh`](../../scripts/ci-changes.sh) maps changed paths to jobs. Docs-only PRs skip jobs except changes to `docs/guides/starter.md`, whose commands `test-starter.sh` runs. Preview selected jobs with `./scripts/ci-changes.sh "$(git merge-base origin/main HEAD)" HEAD`. Label PRs `full-ci` when changing storage, publication, turns, routing, or `kind` suites. Minor and patch Dependabot PRs auto-merge once `ci-ok` and `kind-ok` pass. Releases require green `ci.yml` and `kind.yml` runs on the exact `main` commit.

### Fuzzing

```sh
go test -fuzz=FuzzParseBucket ./internal/config
go test -fuzz=FuzzParseDataKey ./internal/store
go test -fuzz=FuzzParseHint ./internal/store
go test -fuzz=FuzzCursorApply ./actor
go test -fuzz=FuzzStreamFrameJSON ./actor
```

### Provider, Node, and packaging suites

- `./scripts/test-r2.sh` (Node 24 and npm): Tests the signed R2 adapter against temporary Miniflare (invalid signatures, probe, restart, replay, retention, and export).
- `./scripts/test-integration.sh` (Docker): Runs Testcontainers S3Mock (R2 and S3 configs) and Azurite (`az://`) with inline and external deltas.
- Node tests (Node 24, Go, and a C compiler):
  - `node --test examples/inventory/contract/contract.test.mjs`
  - `node --test examples/inventory-upstream/server.test.ts`
  - `node --test examples/chat-upstream/server.test.ts`
  - `node --test examples/state/cart.test.ts`
  - `node --test scripts/r2/netem.test.mjs`
- `./scripts/test-inventory-compose.sh` (Docker): Builds and tests the inventory server and Node upstream outside the repo using Docker Compose on S3Mock.
- `./scripts/test-consumer.sh [version]`: Builds and tests `examples/inventory` as a standalone module (`GOWORK=off`), verifying module boundaries.
- `./scripts/test-starter.sh [module [version]|compose|kind|swarm]`: Extracts and runs the commands from [`docs/guides/starter.md`](starter.md#create-it), applies `scripts/starter/add-operation.patch`, and tests standalone, Compose, `kind`, or Swarm upgrades.

## Reproduce the failure test without cloud credentials

`./scripts/test-kind.sh single` requires Linux, Docker, the `kind` release in `scripts/kind/version`, `kubectl 1.37`, Python 3, OpenSSL, and GNU coreutils. It builds a disposable `kind` cluster with a signed HTTPS Miniflare pod, records 10,000 keyed increments, holds a committed manifest `PUT` response behind a barrier to inject a hard `SIGKILL` and forced pod replacement, verifies stale cache removal, checks pressure shedding across 96 cold actors, confirms an exact ledger match before and after replaying all 10,000 keys, and tears down cleanly.

## Distributed verification

Run `./scripts/test-kind.sh <mode>` on a disposable 3-worker `kind` cluster with signed Miniflare. All modes require Go; `rolling` also needs local Git history containing commit `d560705`; `chat` and `editor` require Playwright and Chrome:

- **`rolling`:** Rolls forward and back between commit `d560705` and `HEAD` at counter schema 1 with zero client retries, verifying bidirectional manifest compatibility. It covers compacted snapshots and `.seg` seals, and expects zero errors or gaps. `d560705` still writes manifest format `2`, so this mode fails until the pin moves to the first commit on `main` with format `3`.
- **`mixed`:** Runs a canary Deployment with a different `COUNTER_SCHEMA`, injects conditional-create races and signed `GET` and `PUT` faults, and verifies schema-aware routing and zero lost writes.
- **`multi`:** Tests DNS gRPC load balancing, 5 peer sockets per proxy, WebSocket and gRPC stream failover under proxy or owner kills and drain, mid-restore kill, and historical and current `doctl` exports.
- **`failover`:** Drives concurrent load-balancer and proxy clients (`FAILOVER_*` env vars, optional `FAILOVER_RESULTS=<path>`) across pod delete, rolling restart, and `SIGKILL`, asserting exact-once writes and per-reader monotonicity.
- **`chat`, `editor`, `agents`, and `starter`:** End-to-end multi-worker failure tests for the [chat](../../examples/chat/README.md), [editor](../../examples/editor/README.md), [ACP](../../examples/agents/README.md), and [starter](starter.md) applications.

`failover`, `rolling`, `multi`, and `mixed` also run [linearizability checks](#linearizability-checks).

## Distributed simulation and linearizability

- **Deterministic Simulation Testing (`go test ./durable -run TestDistributedSimulation`):** Runs 50 deterministic seeds (5 with `-short`) of 1,000 virtual-time steps across 3 processes and 8 actors with native SQLite, LTX restores, storage faults (8% pre-apply 503, 4% lost response, and 4% post-apply 503), lease pauses, router failover, and 400 alarm deliveries.
- **Every failure (`go test ./durable -run TestEveryFailure`):** Plays ten stories of an actor covering writes, moves, cleanups, and deletion. After every change to the bucket, it restores the newest save, and after a delete or a new snapshot it restores all promised saves. With `EVERY_FAILURE` set, it replays them repeatedly and injects a fault on a different bucket request each time. Each night, CI runs all 16 slices. After changing saving, snapshots, or cleanup, run them on your branch with `./scripts/test-github.sh ci.yml`, or one of them locally with `EVERY_FAILURE=0/16` and `-timeout 2h`.

### Linearizability checks

`internal/testutil/linearizability` uses [Porcupine](https://github.com/anishathalye/porcupine) to verify that all observed client outcomes (`OK`, `Rejected`, and `Unknown`, grouping attempts by actor and idempotency key) fit a single real-time-consistent sequential history. Violations write `linearizability-*.html` in `$TMPDIR` or `/tmp`. Searches exceeding 1 minute fail as undecided.

## Local soak suites

Use the `kind` prerequisites on a dedicated Linux Docker host (no cloud credentials needed). Temporary clusters are deleted on exit.

### Bounded chat soak (`soak`)

```sh
./scripts/test-kind.sh soak                                          # 90s CI smoke
SOAK_SECONDS=86400 SOAK_INTERVAL_MS=5000 ./scripts/test-kind.sh soak # 24h run
```

This test drives 1 room across 3 workers (HTTP writer, direct gRPC reader, and proxied WebSocket reader), alternating proxy and owner `SIGKILL` hourly (or every fifth of the run), and verifying every 64-byte payload, replay, and final offline `doctl` export. Bounds: under 1.5 GiB RSS, under 4,096 file descriptors, under 9 GiB `/data` per container, and at least 40% of nominal throughput (`SOAK_SECONDS` `60` to `86400`, `SOAK_INTERVAL_MS` `50` to `10000`).

### Multi-actor soak (`fleet`)

```sh
./scripts/test-kind.sh fleet                      # 300s CI smoke
SOAK_SECONDS=1800 ./scripts/test-kind.sh fleet    # 30m pilot
SOAK_SECONDS=86400 ./scripts/test-kind.sh fleet   # 24h run (about 26h wall clock)
```

This test runs 3 workers (1 CPU each, alarms enabled, 15-second leases, 5-second idle close, 10-second idle evict) on Miniflare (2 CPUs). It seeds 192 counters, sustains skewed reads and writes across 31 counters (at least 90% lane completion), rotates 5 cohorts of 32 cold actors every 30 minutes (150 seconds in pilot mode, 100 seconds in CI) expecting `429` backpressure and cache shrinkage, runs a 5-second chat lane with hourly proxy or owner `SIGKILL` (recovering within 80 seconds), verifies all 192 counters and the offline chat export against the host ledger, and enforces under 1.5 GiB RSS, under 4,096 file descriptors, under 9 GiB `/data`, and under 32 GiB Miniflare storage. Evidence (`run.log`, `acks.tsv`, and `chat.tsv`) is saved under `SOAK_ARTIFACTS` (default `$TMPDIR` or `/tmp`).

Before signing off on production scale (for example, 100,000 or more actors), run a 24-hour soak matching your actual actor cardinality, database sizes, stream counts, and pod limits.

## Reproducible validation and cost benchmark suite

`./scripts/run-validation.sh` runs lint, tests, `kind` suites, and parameterized cost and latency benchmarks compared against `scripts/bench/baseline.json` (see the [benchmarking playbook](../playbooks/benchmarking.md)):

```sh
./scripts/run-validation.sh --list                     # list suites, modes, scenarios, params
./scripts/run-validation.sh --suite fast               # about 1 min offline inner loop
./scripts/run-validation.sh --suite quick              # lint, unit, node, starter, integration, r2
./scripts/run-validation.sh --suite bench --net-profile s3_same_region --net-seed 42
./scripts/run-validation.sh --suite bench --net-profile r2_typical --modes resilience
./scripts/run-validation.sh --compare-only <results.json>
./scripts/run-validation.sh --update-baseline <results.json>
```

### Simulated cloud latency profiles (`scripts/r2/netem.mjs`)

| Profile | Description | GET p50 and p95 (ms) | PUT p50 and p95 (ms) | LIST p50 and p95 (ms) | Extra faults |
| --- | --- | :---: | :---: | :---: | --- |
| `local` | Zero added delay | 0 / 0 | 0 / 0 | 0 / 0 | None |
| `s3_express_one_zone` | AWS S3 Express One Zone | 3 / 7 | 4 / 8 | 8 / 18 | None |
| `s3_same_region` | AWS S3 Standard same-region | 25 / 45 | 35 / 95 | 55 / 140 | None |
| `r2_typical` | Cloudflare R2 direct S3 API | 85 / 240 | 190 / 380 | 120 / 320 | 1% +1.5s tail spike |
| `r2_degraded` | Congested or cross-region R2 | 150 / 500 | 320 / 900 | 220 / 700 | 3% 503, 3% +2.5s spike |

`--modes resilience` runs `brownout_chaos` (503 responses and lost `PUT` replies) and `outage_blackout` (a 4-second short hang plus a blackout that outlasts the lease by at least 6 seconds). It verifies that faults fired, reads stop once the lease expires, pods fence themselves, zero acknowledged writes are lost, exact replay holds, and offline `doctl` export succeeds. Key files live under `scripts/bench/` (`config.json`, `baseline.json`, `scenarios.py`, `metrics.py`, `compare.py`, `runner.py`, and `test_bench.py`). Run Python unit tests with `python3 -B -m unittest discover -s scripts/bench -v`.
