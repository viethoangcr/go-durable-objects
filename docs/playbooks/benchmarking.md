# Playbook: Running Benchmarks & Comparing Against Baseline

`godo`'s benchmarks measure object-storage API request cost (`PUT`/`GET`/`LIST`
per million ops), tail latency, chaos resilience, and pod throughput/CPU/RAM.
All suites run via [`scripts/run-validation.sh`](../../scripts/run-validation.sh),
configured in [`scripts/bench/config.json`](../../scripts/bench/config.json) and
compared against [`scripts/bench/baseline.json`](../../scripts/bench/baseline.json).

| Suite | Prerequisites |
| --- | --- |
| `--suite fast` | Go 1.27+, C compiler (CGO) — offline |
| `--suite quick` | Above + Docker, Node 24 |
| `--suite bench` / sizing | Above + Linux, pinned `kind` (`scripts/kind/version`), `kubectl 1.37`, Python 3, OpenSSL |

## 1. Fast Edit-Test Loop (~1 min, Offline)

```sh
./scripts/run-validation.sh --suite fast
```

Runs static lint, shell & CI-change checks (`test-ci-changes.sh`), `go test -short -race`
in the root and `examples` modules (5 Deterministic Simulation Test seeds),
Python bench tests, `netem.test.mjs`, and `kind` unit tests.

## 2. Pre-PR Integration Suite (No `kind` Cluster)

```sh
./scripts/run-validation.sh --suite quick
```

Runs full lint + `govulncheck`, full `-race` tests (50 DST seeds) + 60%
coverage gate, Node tests (inventory contract, `inventory-upstream`,
`chat-upstream`, `netem`), `starter` module + Compose tests, S3Mock & Azurite
integration + inventory Compose tests, and signed Miniflare R2 tests.

## 3. Loopback Cost Benchmark & Regression Gate

```sh
./scripts/run-validation.sh --suite bench --out-dir /tmp/godo-bench --fail-on-regression
```

*(Without `--out-dir`, `results.json` is written to
`${TMPDIR:-/tmp}/godo-validation-<timestamp>/results.json`.)*

The baseline covers `optimized`, `optimized_batched` and `write_behind` on the
`local` network profile. Other modes print a warning, and their metrics are not
gated unless you compare against your own `--baseline`. A run with another `--net-profile` prints a warning and
checks only the correctness proofs, because latency changes every metric.

## 4. Realistic Cloud Latency & Blackout Resilience

```sh
# AWS S3 same-region latency profile (seeded log-normal)
./scripts/run-validation.sh --suite bench --net-profile s3_same_region --net-seed 42

# Cloudflare R2 latency + brownout 503/drop + short & lease-expiry blackout resilience
./scripts/run-validation.sh --suite bench --net-profile r2_typical --modes optimized,resilience
```

## 5. 2-Pod (`2 CPU / 4 GiB`) 1,000 RPS Stress & `pprof`

```sh
./scripts/run-validation.sh --suite bench \
  --replicas 2 --pod-cpu-limit 2 --pod-mem-limit 4Gi --idle-close-s 60 \
  --net-profile s3_same_region \
  --modes stress_warm_reads,stress
```

## 6. Comparing or Promoting a New Baseline

```sh
./scripts/run-validation.sh --compare-only /path/to/results.json --fail-on-regression
./scripts/run-validation.sh --update-baseline /path/to/results.json
```

Promote only a full run of the three baseline modes on an otherwise idle host.

## 7. Multi-Pod & Pod-Sizing Matrix

```sh
./scripts/bench/sizing/run.sh --list
./scripts/bench/sizing/run.sh
```

Runs 15 Kubernetes deployment topologies (`250m/256Mi` → `4 CPU/8 GiB`, `1–6`
replicas) across 6 workloads on the 64-shard `gos3mock` (`s3_same_region`). See
[`scripts/bench/sizing/README.md`](../../scripts/bench/sizing/README.md) and the
[`main @ e51b944` report](../../scripts/bench/sizing/results/2026-12-21-e51b944-report.md).

See the [Verification & Benchmark Matrix](../reference/verification-matrix.md)
for the complete catalog of every benchmark mode, sizing topology, Go
micro-benchmark, and test suite, and
[reference/evolution-v1-to-v3.md](../reference/evolution-v1-to-v3.md#5-benchmark-methodology--measured-results)
for historical reference numbers and the 5-layer test taxonomy.
