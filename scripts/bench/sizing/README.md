# Kubernetes Deployment Sizing & Scaling Benchmark Suite

Reproducible matrix benchmark measuring `godo` across 15 Kubernetes deployment
topologies (small → large pods, 1 → 6 replicas, 4 **iso-resource tiers**—same
total cluster vCPU/RAM split across different pod shapes—and vertical-cap tuning
A/B tests) under 6 workloads on simulated AWS S3 same-region latency
(`gos3mock`, 64-shard Go HTTPS/2 mock).

## Prerequisites

Linux with Docker, the pinned `kind` version in `scripts/kind/version`,
`kubectl 1.37`, OpenSSL, Go 1.27+ (with CGO), and Python 3. A full 6-worker
matrix run uses 7 containers and recommends a 16-CPU / 16+ GiB RAM host (use
`--workers <n>` to run with fewer worker nodes on smaller hosts).

## Layout

- [`run.sh`](run.sh) — End-to-end entrypoint: builds `godo`, `gos3mock`, and
  `loadgen`; creates a disposable 1-control-plane + 6-worker `kind` cluster;
  runs `matrix.py`; and tears down the cluster and temporary images on exit.
- [`matrix.py`](matrix.py) — Checkpointed Python orchestrator (clean pod +
  `gos3mock` reset per workload, 1s Prometheus sampling, `pprof`, `docker stats`).
- [`test_sizing.py`](test_sizing.py) — Offline unit tests for `matrix.py`.
- [`../gos3mock/`](../gos3mock/) — 64-shard concurrent Go S3 mock with seeded
  Mulberry32 log-normal latency simulation.
- [`results/`](results/) — Saved raw JSON datasets and full benchmark reports:
  - [`2026-12-21-e51b944-report.md`](results/2026-12-21-e51b944-report.md) — Full
    report and production sizing recommendations for `main @ e51b944`.
  - [`2026-12-21-e51b944.json`](results/2026-12-21-e51b944.json) — Complete
    90-run raw dataset (loadgen stats, Prometheus steady metrics, `pprof` tops).

## Rerunning

```sh
# List all configured topologies and workloads (no cluster needed)
./scripts/bench/sizing/run.sh --list

# Quick 2-workload smoke test on the canonical 3x1 CPU / 2 GiB topology (~1 min)
./scripts/bench/sizing/run.sh \
  --topologies 3x_std \
  --workloads W1_zipf_steady,W3_uniform_mixed \
  --out /tmp/sizing-smoke.json

# Full 15-topology x 6-workload matrix (~40 min on 16-CPU host)
# Useful flags: --resume (continue an interrupted --out JSON), --no-pprof, --workers <n>
./scripts/bench/sizing/run.sh --out /tmp/sizing.json

# Compare vertical-cap changes on a targeted subset (edit TOPOLOGIES/env in matrix.py for DiskHigh)
./scripts/bench/sizing/run.sh \
  --topologies 1x_large,1x_large_tuned,3x_std,3x_med,6x_std \
  --workloads W2_zipf_sat,W3_uniform_mixed,W4_uniform_read,W6_high_card
```

A run is `ok` only if `loadgen` verified its actors and no pod restarted or was
OOM-killed; otherwise it is `failed` with its reasons and full metrics saved.
`matrix.py` lists such runs and exits `1`, and `--resume` runs them again.

`puts_per_op`, `gets_per_op`, `lists_per_op` and `projected_cost` use steady-state
rates. `store_delta` and `whole_wall_projected_cost` cover the whole run,
including warmup and verification. Results saved before this split, such as
`2026-12-21-e51b944`, report whole-run costs, which overstate the steady cost.

## Offline Unit Tests

```sh
go test -race ./scripts/bench/gos3mock
python3 -m unittest scripts.bench.sizing.test_sizing
```
