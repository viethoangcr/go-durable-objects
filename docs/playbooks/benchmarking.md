# Playbook: Running Benchmarks & Comparing Against Baseline

All benchmarks are driven declaratively by [`scripts/run-validation.sh`](../../scripts/run-validation.sh),
[`scripts/bench/config.json`](../../scripts/bench/config.json), and compared
against [`scripts/bench/baseline.json`](../../scripts/bench/baseline.json).

## 1. Fast Edit-Test Loop (<15s, Offline)

```sh
./scripts/run-validation.sh --suite fast
```

Runs static lint, shell checks, `go test -short -race` in the root, `cmd/godo`
and `examples` modules (not `integration`; 5 DST seeds), Python bench unit
tests, `netem.test.mjs`, and `kind` unit tests.

## 2. Full Quick Suite (No `kind` Cluster)

```sh
./scripts/run-validation.sh --suite quick
```

Runs full lint + `govulncheck`, full `-race` tests (50 DST seeds) + 60% coverage
gate, rollback, Node upstream tests, S3Mock integration, and signed Miniflare R2.

## 3. Loopback Cost Benchmark & Regression Gate

```sh
./scripts/run-validation.sh --suite bench --fail-on-regression
```

## 4. Realistic Cloud Latency & Blackout Resilience

```sh
# AWS S3 same-region latency profile (seeded log-normal)
./scripts/run-validation.sh --suite bench --net-profile s3_same_region --net-seed 42

# Cloudflare R2 latency + brownout 503/drop + 4s & 18s blackout resilience
./scripts/run-validation.sh --suite bench --net-profile r2_typical --modes baseline,optimized,resilience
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

## 7. Multi-Pod & Pod-Sizing Matrix

```sh
./scripts/bench/sizing/run.sh --list
./scripts/bench/sizing/run.sh
```

Runs 15 Kubernetes deployment topologies (`250m/256Mi` → `4 CPU/8 GiB`, `1–6`
replicas) across 6 workloads on the 64-shard `gos3mock` (`s3_same_region`). See
[`scripts/bench/sizing/README.md`](../../scripts/bench/sizing/README.md) and the
[`main @ e51b944` report](../../scripts/bench/sizing/results/2026-12-21-e51b944-report.md).

See [reference/evolution-v1-to-v3.md](../reference/evolution-v1-to-v3.md#5-benchmark-methodology--measured-results)
for full reference numbers and the 5-layer test taxonomy.
