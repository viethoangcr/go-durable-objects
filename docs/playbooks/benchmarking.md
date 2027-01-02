# Playbook: running benchmarks and comparing against a baseline

The benchmark suites measure object-storage API request cost (`PUT`, `GET`, and `LIST` calls per million operations), tail latency, fault resilience, and pod throughput, CPU, and memory usage. Every suite runs through [`scripts/run-validation.sh`](../../scripts/run-validation.sh), reads its mode definitions from [`scripts/bench/config.json`](../../scripts/bench/config.json), and compares results against [`scripts/bench/baseline.json`](../../scripts/bench/baseline.json).

| Suite | Prerequisites |
| --- | --- |
| `--suite fast` | Go 1.27 or newer and a C compiler for CGO (runs offline) |
| `--suite quick` | Go 1.27 or newer, a C compiler, Docker, and Node 24 |
| `--suite bench` and sizing | Go 1.27 or newer, a C compiler, Docker, Linux, pinned `kind` (`scripts/kind/version`), `kubectl 1.37`, Python 3, and OpenSSL |

## 1. Fast edit-test loop (about 1 minute, offline)

```sh
./scripts/run-validation.sh --suite fast
```

This suite runs static lint, shell and CI checks (`test-ci-changes.sh`), `go test -short -race` in the root and `examples` modules (including 5 Deterministic Simulation Test seeds), Python benchmark unit tests, `netem.test.mjs`, and `kind` unit tests.

## 2. Pre-PR integration suite (no `kind` cluster)

```sh
./scripts/run-validation.sh --suite quick
```

This suite runs full lint and `govulncheck`, full `-race` tests (50 Deterministic Simulation Test seeds) with the 60% coverage gate, Node tests (inventory contract, `inventory-upstream`, `chat-upstream`, `state`, and `netem`), `starter` module and Docker Compose tests, S3Mock and Azurite integration tests, inventory Compose tests, and signed Miniflare R2 tests.

## 3. Loopback cost benchmark and regression gate

```sh
./scripts/run-validation.sh --suite bench --out-dir /tmp/godo-bench --fail-on-regression
```

If you omit `--out-dir`, the runner writes `results.json` to `${TMPDIR:-/tmp}/godo-validation-<timestamp>/results.json`.

The checked-in baseline covers `optimized`, `optimized_batched`, and `write_behind` on the `local` network profile. Other modes print a warning and skip metric gating unless you pass your own `--baseline`. Running with a different `--net-profile` also prints a warning and checks only the correctness proofs, because network latency changes every timing metric.

The checked-in `scripts/bench/config.json` modes set `EVICTION_POLICY=static` and `PITR_WINDOW_DAYS=1` so the point-in-time recovery (PITR) scenarios keep history. Production server defaults are `EVICTION_POLICY=adaptive` and `PITR_WINDOW_DAYS=0`.

## 4. Realistic cloud latency and blackout resilience

```sh
# AWS S3 same-region latency profile (seeded log-normal)
./scripts/run-validation.sh --suite bench --net-profile s3_same_region --net-seed 42

# Cloudflare R2 latency with brownout 503 and drop faults, plus short and lease-expiry blackouts
./scripts/run-validation.sh --suite bench --net-profile r2_typical --modes optimized,resilience
```

## 5. Two-pod stress test and `pprof`

Run a 1,000 requests-per-second stress test across two pods (each limited to 2 CPUs and 4 GiB of memory):

```sh
./scripts/run-validation.sh --suite bench \
  --replicas 2 --pod-cpu-limit 2 --pod-mem-limit 4Gi --idle-close-s 60 \
  --net-profile s3_same_region \
  --modes stress_warm_reads,stress
```

## 6. Comparing or promoting a new baseline

```sh
./scripts/run-validation.sh --compare-only /path/to/results.json --fail-on-regression
./scripts/run-validation.sh --update-baseline /path/to/results.json
```

Promote only a full run of all three baseline modes from an otherwise idle host.

## 7. Multi-pod and pod-sizing matrix

```sh
./scripts/bench/sizing/run.sh --list
./scripts/bench/sizing/run.sh
```

This runner tests 15 Kubernetes deployment topologies (from 250m CPU and 256 MiB RAM up to 4 CPUs and 8 GiB RAM, with 1 to 6 replicas) across 6 workloads using the 64-shard `gos3mock` mock object store (`s3_same_region` profile). See the [sizing runner guide](../../scripts/bench/sizing/README.md) and the [`main @ e51b944` sizing report](../../scripts/bench/sizing/results/2026-12-21-e51b944-report.md).

For historical reference numbers and the 5-layer test taxonomy, see [evolution from v1 to v3](../reference/evolution-v1-to-v3.md#5-benchmark-methodology--measured-results).
