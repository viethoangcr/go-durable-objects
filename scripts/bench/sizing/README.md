# Kubernetes deployment sizing and scaling benchmark suite

This suite benchmarks `godo` across 15 Kubernetes deployment topologies under 6 workloads. The topologies span small to large pods, 1 to 6 replicas, 4 iso-resource tiers (the same total cluster vCPU and RAM split across different pod shapes), and vertical-cap A/B tests. Storage requests run against `gos3mock`, a 64-shard Go HTTPS/2 mock that simulates AWS S3 same-region latency.

## Prerequisites

You need Linux with Docker, the pinned `kind` version in `scripts/kind/version`, `kubectl 1.37`, OpenSSL, Go 1.27 or newer (with CGO), and Python 3. A full 6-worker matrix run starts 7 `kind` node containers and works best on a host with at least 16 CPUs and 16 GiB of RAM. Pass `--workers <n>` to use fewer worker nodes on a smaller machine.

## Layout

- [`run.sh`](run.sh): End-to-end entrypoint. Builds `godo`, `gos3mock`, and `loadgen`, creates a disposable `kind` cluster (1 control plane and 6 workers), runs `matrix.py`, and deletes the cluster and temporary images on exit.
- [`matrix.py`](matrix.py): Checkpointed Python orchestrator. Resets pods and `gos3mock` cleanly between workloads and records 1-second Prometheus samples, `pprof` profiles, and `docker stats`.
- [`test_sizing.py`](test_sizing.py): Offline unit tests for `matrix.py`.
- [`../gos3mock/`](../gos3mock/): 64-shard concurrent Go S3 mock with seeded Mulberry32 log-normal latency simulation.
- [`results/`](results/): Saved raw JSON datasets and benchmark reports:
  - [`2026-12-21-e51b944-report.md`](results/2026-12-21-e51b944-report.md): Full report and sizing recommendations for `main @ e51b944`.
  - [`2026-12-21-e51b944.json`](results/2026-12-21-e51b944.json): Complete 90-run raw dataset (loadgen stats, steady-state Prometheus metrics, and `pprof` tops).

Both saved files are historical snapshots at commit `e51b944`. The status note at the top of the report lists flags that have since been removed.

## Rerunning

```sh
# List all configured topologies and workloads (no cluster needed)
./scripts/bench/sizing/run.sh --list

# Quick 2-workload smoke test on the canonical 3 x (1 CPU, 2 GiB) topology (about 1 min)
./scripts/bench/sizing/run.sh \
  --topologies 3x_std \
  --workloads W1_zipf_steady,W3_uniform_mixed \
  --out /tmp/sizing-smoke.json

# Full 15-topology x 6-workload matrix (about 40 min on a 16-CPU host)
# Useful flags: --resume (continue an interrupted --out JSON), --no-pprof, --workers <n>
./scripts/bench/sizing/run.sh --out /tmp/sizing.json

# Compare vertical-cap changes on a targeted subset (edit TOPOLOGIES and env in matrix.py for DiskHigh)
./scripts/bench/sizing/run.sh \
  --topologies 1x_large,1x_large_tuned,3x_std,3x_med,6x_std \
  --workloads W2_zipf_sat,W3_uniform_mixed,W4_uniform_read,W6_high_card
```

A run succeeds (`ok`) only if `loadgen` verifies every actor and no pod restarts or gets OOM-killed. Any other run is marked `failed` with its failure reasons and full metrics saved. `matrix.py` prints failed runs and exits with code `1`, and `--resume` retries them.

`puts_per_op`, `gets_per_op`, `lists_per_op`, and `projected_cost` reflect steady-state rates. `store_delta` and `whole_wall_projected_cost` cover the entire run, including warmup and verification. Results saved before that split, including `2026-12-21-e51b944`, store whole-run costs in `projected_cost` and omit `whole_wall_projected_cost`. They still include raw `steady` rates so you can recompute steady-state costs.

## Offline unit tests

```sh
go test -race ./scripts/bench/gos3mock
python3 -m unittest scripts.bench.sizing.test_sizing
```
