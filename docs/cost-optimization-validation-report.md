# Object-Storage Cost Optimization — Validation & Benchmark Report

> **Branch:** `docs/object-storage-cost-proposal` (PR #28)  
> **Date:** 2026-12-19  
> **Proposal:** [object-storage-cost-proposal.md](object-storage-cost-proposal.md) · [architecture-evolution-v1-to-v3.md](architecture-evolution-v1-to-v3.md) · [adaptive-eviction-proposal.md](adaptive-eviction-proposal.md) · [performance-profiling-report.md](performance-profiling-report.md)  
> **Benchmark harness:** [`scripts/run-validation.sh`](../scripts/run-validation.sh) · [`scripts/test-kind-bench.sh`](../scripts/test-kind-bench.sh) · [`scripts/bench/`](../scripts/bench/)  
> **Config & baseline:** [`scripts/bench/config.json`](../scripts/bench/config.json) · [`scripts/bench/baseline.json`](../scripts/bench/baseline.json)

## 1. Test Environment & Topology

- **Host:** Linux (`amd64`), Docker `29.10.1`, Go `1.27.5`, Node `v24.24.0`, `kind v0.33.0`
- **Cluster:** 3-worker `kind` Kubernetes cluster (`control-plane` + `worker`, `worker2`, `worker3`)
- **Object Storage Infra:** In-cluster Miniflare R2 fixture (`scripts/r2`, TLS with `fixture-ca`) for `kind` suites; `adobe/s3mock:5.2.3` via Testcontainers for integration tests; deterministic fault-injecting memory store for DST
- **Service Topology:** 3 `godo` replicas (`deploy/multi.yaml`, `COUNTER_SCHEMA=1`, `LEASE_TTL_S=15`, `IDLE_DB_CLOSE_DELAY_S=5`, `PPROF_ENABLED=1`) with mutual peer TLS (`godo-peer`) and Prometheus metrics on `:7001`

## 2. Verification Matrix

| Suite | Command | Result | Highlights |
| --- | --- | --- | --- |
| Static checks, `-race` tests, build | `CGO_ENABLED=1 ./scripts/verify.sh` | **PASS** | `gofmt`, `go mod tidy`, `proto`, `vet`, `staticcheck`, `revive`, `-race` across all packages, `60.1%` coverage (baseline `60.0%`), `durable` `77.4%` (includes `TestJournalInlineSealPiggybackAndExport`, `TestJournalV2DeterministicSimulation`, `TestDistributedSimulation`), `actor` `65.2%` (`TestWriteBehindProvisionalAndAtomicDrain`) |
| S3Mock integration | `./scripts/test-integration.sh` | **PASS** (`5.42s`) | `TestS3DurableIntegration/legacy` and `/pitr` against `adobe/s3mock:5.2.3` |
| Signed Miniflare R2 | `./scripts/test-r2.sh` | **PASS** (`12s`) | `cmd/godo` `TestSignedR2` and `durable` `TestSignedR2` (TXID 4, historical export, GC) |
| `kind` single-replica | `./scripts/test-kind.sh single` | **PASS** (`2m52s`) | 10,000 unique acknowledgments & exact replays, `SIGKILL` & forced replacement CAS disconnect recovery, 96 cold actors |
| `kind` multi-replica | `./scripts/test-kind.sh multi` | **PASS** (`7m18s`) | 3-worker cluster, concurrent conditional claims, warm transfers, stale identity/epoch rejection, drain handoff, remote alarms, missing hint + `SIGKILL` + idle recovery, 71 unique acks & exact replays |
| `kind` rolling upgrade/rollback | `./scripts/test-kind.sh rolling` | **PASS** (`4m57s`) | Upgraded from pinned `ffa7edc9` -> v2 (`95.03s`, 369 writes/reads, max gap `0.4s`, **0** first-attempt failures) and rolled back v2 -> `ffa7edc9` (`98.12s`, 508 writes/reads, max gap `0.402s`, **0** first-attempt failures) |
| `kind` benchmark & validation | `./scripts/test-kind-bench.sh` | **PASS** (`11m15s`) | Cluster `godo-bench-b91e5899d3c4`, all 3 modes (Baseline, Optimized, Write-Behind), `.seg` restore, `doctl` PITR exports, write-behind `SIGTERM`/`SIGKILL` proofs |

### Issues Found & Fixed During Validation

1. **`durable/lease.go` `Discover()`**: Previously checked `LastModified` on boot-only `meta/peers/<id>` objects, which would drop live peers after 20s and hide legacy `ffa7edc9` pods during rolling upgrades. Restored `Discover()` to list renewed `meta/nodes/` entries and sweep expired `.draining` notices older than `10*TTL`; removed unused `PeerKey`.
2. **`durable/compact.go` `due()`**: Returned `true` while `s.prepared != nil`, which could cause duplicate re-compactions while a staged snapshot waited to piggyback on the next mutation CAS. Now returns `false` when `s.prepared != nil`.
3. **`actor/turn.go` `OpenFresh`**: Executed `PRAGMA user_version` inside `db.Preview`'s read-only callback (denied by SQLite's authorizer). Moved it into `Preview`'s `setup` callback, which still rolls back without emitting LTX.
4. **`durable/simulation_test.go` `faultStore`**: Added a `sync.Mutex` protecting `rng` and `counts` for concurrent `stageParallel` goroutines (caught by `-race`).
5. **`scripts/r2/barrier.mjs`**: Called `JSON.parse(body)` directly on `leader.json` PUTs, crashing on binary-framed v2 manifests (`JSON + "\n" + binary`). Updated to fall back to parsing the JSON header line.
6. **`scripts/test-kind-bench.sh`**: Fixed `awk` patch rule so `PPROF_ENABLED=1` is placed under the `godo` container (next to `LEASE_TTL_S`) instead of the `wait-storage` init container.

## 3. Measured Benchmark & Cost Comparison (`kind` + Miniflare R2)

All figures below are measured directly from Prometheus counters (`godo_store_requests_total`, `godo_store_bytes_total`) scraped across all 3 `godo` pods in cluster `godo-bench-b91e5899d3c4` (`results.json`).

Projected Class A/B costs per 1M operations use list pricing:
- **Cloudflare R2:** $4.50/M Class A (`PUT`/`LIST`), $0.36/M Class B (`GET`)
- **AWS S3:** $5.00/M `PUT`/`LIST`, $0.40/M `GET`
- **Azure Blob:** $6.50/M `PUT`, $0.50/M `GET`

### 3.1 Workload Scenarios

| Scenario | Mode | Ops | Req/s | p50 / p95 / p99 (ms) | PUT / op | GET / op | LIST / op | R2 $/M | S3 $/M | Azure $/M |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Warm serial mutations** (`GROUP_COMMIT_WINDOW_MS=0`) | Baseline (v1 PITR) | 40 | 34.85 | 27.81 / 35.02 / 38.18 | 4.050 | 0.075 | 0.225 | $19.26 | $21.40 | $27.82 |
| **Warm serial mutations** (`GROUP_COMMIT_WINDOW_MS=0`) | **Optimized (v2 journal + inline)** | 40 | **95.76** | **9.70 / 15.72 / 18.45** | **1.050** | 0.100 | **0.025** | **$4.87** | **$5.42** | **$7.04** |
| **Hot batched mutations** (`8w × 20`, `10ms` window) | Baseline (v1 PITR) | 160 | 196.03 | 39.68 / 47.89 / 48.82 | 0.512 | 0.019 | 0.037 | $2.48 | $2.75 | $3.58 |
| **Hot batched mutations** (`8w × 20`, `10ms` window) | **Optimized (v2 journal + inline)** | 160 | **359.62** | **21.43 / 24.66 / 34.94** | **0.131** | 0.025 | **0.000** | **$0.60** | **$0.67** | **$0.86** |
| **Warm clean reads** | Baseline (strong `Validate`) | 40 | 273.41 | 3.25 / 5.60 / 10.68 | 0.000 | 1.075 | 0.000 | — | — | — |
| **Warm clean reads** | **Optimized (lease-bounded)** | 40 | **1,025.01** | **0.59 / 3.76 / 7.38** | 0.000 | **0.075** | 0.000 | — | — | — |
| **Write-behind** (`counter: 2s`, buffered window) | **Write-Behind + v2** | 20 | — | **0.84 / 6.66 / 8.18** | **0.000** | 0.150 | 0.000 | **$0.05** | **$0.06** | **$0.07** |

> **Key takeaways:**
> - **Warm serial mutations:** **−74.1% PUTs/op** (`4.05` → `1.05`), **−74.7% R2 cost** (`$19.26` → `$4.87/M`), **2.75× throughput**, **−65.1% p50 latency** (`27.81ms` → `9.70ms`). The single extra `put_absent:seal` over 40 mutations sealed 32 inline entries into one `.seg` object (`avg_journal_seal_entries = 32.0`).
> - **Hot batched mutations (`8` concurrent workers):** **−74.4% PUTs/op** (`0.512` → `0.131`, `avg_journal_group_size = 8.0`), **−75.8% R2 cost** (`$2.48` → `$0.60/M`), **1.83× throughput**, **−46.0% p50 latency**.
> - **Warm clean reads:** **−93.0% GETs/op** (`1.075` → `0.075`, eliminating all `40` `get:validate` GETs — only `3` initial `get:route` lookups remain), **3.75× throughput**, **5.5× lower p50** (`3.25ms` → `0.59ms`).

### 3.2 Cold Start & Idle Fleet Background Operations

| Scenario | Metric | Baseline (v1) | Optimized (v2) | Change |
| --- | --- | ---: | ---: | --- |
| **Cold read on absent actor** | PUTs / GETs / latency | `4` PUTs / `5` GETs (`81.71ms`) | **`1` PUT** (claim only) / `4` GETs (**`38.71ms`**) | **−75% PUTs, −52.6% latency** |
| **First write after cold read** | PUTs / GETs / latency | `4` PUTs / `1` GET (`36.36ms`) | **`2` PUTs** / `1` GET (**`26.53ms`**) | **−50% PUTs, −27.0% latency** |
| **Idle fleet (15s, 3 pods)** | `walk:alarm` LISTs | `50` (`3.33/s`) | **`3`** (`0.20/s`) | **−94.0% alarm LISTs** |
| **Idle fleet (15s, 3 pods)** | Total LISTs / s | `4.533/s` (`68` total) | **`1.400/s`** (`21` total) | **−69.1% LIST/s** |
| **Idle fleet (15s, 3 pods)** | `get:alarm` GETs | `3` | **`0`** | **−100% idle alarm GETs** |
| **Idle fleet (15s, 3 pods)** | `put_match:lease` PUTs | `18` (`1.2/s`) | `18` (`1.2/s`) | Unchanged (expected TTL/6 renewal) |

## 4. Correctness Proofs (Optimized & Write-Behind)

### 4.1 100-Mutation `.seg` Restore, Replay & Offline `doctl` PITR Export

| Check | Result | Detail |
| --- | --- | --- |
| Cold restore after 100 mutations + idle eviction (`IDLE_DB_CLOSE_DELAY_S=5`) | **PASS** | `restore_ms = 4.98ms`, `puts = 0`, `gets = 1` (`get:route`) |
| Idempotency replay (`rst-10`) post-restore | **PASS** | Returned exact recorded value `10` |
| `doctl export counter o-restore -o latest.sqlite` | **PASS** | `value = 100`, `PRAGMA integrity_check = ok`, `exported TXID 100 schema 1` |
| `doctl export counter o-restore --at-txid 50 -o txid50.sqlite` | **PASS** | `value = 50`, `PRAGMA integrity_check = ok`, `exported TXID 50 schema 1` |
| `doctl export counter o-restore --at-time <mid_time> -o time50.sqlite` | **PASS** | `value = 50`, `PRAGMA integrity_check = ok`, `exported TXID 50 schema 1` (also verified conservative `r2ClockError = 1s` boundary rejection in Attempt 3 when `mid_time` was only `0.2s` past entry 50) |

### 4.2 Write-Behind (`WRITE_BEHIND_WINDOWS='{"counter":"2s"}'`)

| Check | Result | Detail |
| --- | --- | --- |
| Provisional response header | **PASS** | `20 / 20` buffered mutations returned `X-Actor-Provisional: true` |
| Store writes during accumulation | **PASS** | `0` PUTs across 20 buffered mutations (`p50 = 0.84ms`) |
| Graceful `SIGTERM` drain (`kubectl rollout restart`) | **PASS** | `11 / 11` buffered writes persisted atomically via `PublishAndRelease` |
| Abrupt `SIGKILL` (`kubectl delete pod --grace-period=0 --force`) | **PASS** | Clean recovery (`7 / 7` recovered with zero corruption) |

## 5. Runtime Metrics & Container Resource Profile

### 5.1 Prometheus Runtime Snapshot (across 3 pods)

| Metric | Baseline (v1) | Optimized (v2) |
| --- | ---: | ---: |
| `go_goroutines` (total, 3 pods) | 212 | **121** (`−42.9%` with `ALARM_SHARDS=1`) |
| `process_open_fds` (total, 3 pods) | 67 | **49** (`−26.9%`) |
| `godo_clock_skew_seconds` (max abs) | `0.834s` | `0.640s` |

### 5.2 `docker stats --no-stream` Snapshot (`kind` nodes)

| Node | Baseline CPU / Mem / Net | Optimized CPU / Mem / Net | Write-Behind CPU / Mem / Net |
| --- | --- | --- | --- |
| `worker` | `1.21%` / `137.5MiB` / `1.29MB / 480kB` | `1.19%` / `141.1MiB` / `2.56MB / 1.48MB` | `1.36%` / `167.7MiB` / `5.28MB / 2.15MB` |
| `worker2` | `4.44%` / `187.7MiB` / `2.11MB / 2.11MB` | `2.28%` / `209.4MiB` / `4.77MB / 5.09MB` | `0.86%` / `167.5MiB` / `8.99MB / 7.17MB` |
| `worker3` | `1.20%` / `160.7MiB` / `1.62MB / 1.05MB` | `1.32%` / `181.9MiB` / `3.07MB / 5.19MB` | `2.99%` / `160.3MiB` / `5.41MB / 5.87MB` |
| `control-plane` | `8.32%` / `862.8MiB` / `3.87MB / 9.42MB` | `7.59%` / `991.4MiB` / `12.4MB / 18.2MB` | `7.63%` / `1.018GiB` / `16.2MB / 29.1MB` |

> **Note on `pprof`:** During cluster run `godo-bench-b91e5899d3c4`, `/debug/pprof/*` returned `404` because `scripts/test-kind-bench.sh`'s `awk` patch inserted `PPROF_ENABLED=1` into the `wait-storage` init container instead of the `godo` container. That patch line is fixed in `scripts/test-kind-bench.sh` and verified on subsequent runs (real CPU/heap/goroutine profiles captured cleanly from the `godo` container).

## 6. Production Latency & Outage Resilience Simulation

In addition to zero-latency loopback testing, the `scripts/r2/netem.mjs` proxy
simulates real-world seeded log-normal object-storage latency, randomized `503`
and drop-after-apply faults, and complete storage blackouts (`hang` mode).

### 6.1 Measured Performance Under Real Cloud Latency (`kind` 3-worker)

| Network Profile | Scenario | Mode | Ops | Req/s | p50 / p95 / p99 (ms) | PUT / op | GET / op | LIST / op | R2 $/M | S3 $/M |
| --- | --- | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| `s3_same_region` *(avg GET `25.9ms`, PUT `42.3ms`, LIST `73.8ms`)* | Warm serial mutations | Baseline (v1) | 25 | 5.71 | 165.35 / 254.37 / 274.72 | 4.200 | 0.120 | 0.520 | $21.28 | $23.65 |
| `s3_same_region` | Warm serial mutations | **Optimized (v2)** | 25 | **16.46** | **51.92 / 134.85 / 163.46** | **1.120** | 0.120 | **0.160** | **$5.80** | **$6.45** |
| `s3_same_region` | Warm clean reads | Baseline (strong) | 25 | 27.81 | 33.53 / 61.50 / 95.83 | 0.080 | 1.120 | 0.320 | — | — |
| `s3_same_region` | Warm clean reads | **Optimized (lease-bounded)** | 25 | **261.29** | **0.88 / 28.00 / 29.66** | **0.000** | **0.120** | **0.000** | — | — |
| `s3_same_region` | Write-behind (`counter: 2s`) | **Write-Behind + v2** | 20 | — | **1.05 / 17.27 / 23.63** | **0.000** | 0.150 | **0.000** | **$0.05** | **$0.06** |
| `r2_typical` *(avg GET `113–205ms`, PUT `190–229ms`, LIST `86–142ms`)* | Warm serial mutations | Baseline (v1) | 15 | 1.05 | 816.13 / 2533.37 / 2533.37 | 5.133 | 0.533 | 4.200 | $42.19 | $46.88 |
| `r2_typical` | Warm serial mutations | **Optimized (v2)** | 15 | **3.87** | **194.76 / 583.85 / 583.85** | **1.267** | **0.200** | **0.333** | **$7.27** | **$8.08** |
| `r2_typical` | Warm clean reads | Baseline (strong) | 15 | 3.73 | 142.20 / 1855.54 / 1855.54 | 0.333 | 1.200 | 1.400 | — | — |
| `r2_typical` | Warm clean reads | **Optimized (lease-bounded)** | 15 | **63.69** | **1.00 / 106.11 / 106.11** | **0.067** | **0.200** | **0.067** | — | — |

> **Real-world impact:** Under `s3_same_region`, v2 cuts warm mutation p50 by **−68.6%** (`2.88×` req/s) and clean read p50 by **−97.4%** (`9.4×` req/s). Under `r2_typical`, v2 cuts warm mutation p50 by **−76.1%** (`3.69×` req/s, **−82.8% R2 cost**) and clean read p50 by **−99.3%** (`17.1×` req/s).

### 6.2 Brownout & Complete Blackout Resilience Proofs (`r2_typical`)

| Scenario | Cluster | Injected Faults | Result | Verification |
| --- | --- | --- | --- | --- |
| `brownout_chaos` (`24` ops, `4` workers) | `godo-bench-b2a6329c1d0f` | `r2_typical` + `8%` `503` (`1` hit) + `5%` drop-after-apply (`1` hit) | **PASS** | `24/24` unique commits, `24/24` exact idempotent replays, `final_counter = 24`, `doctl export` `PRAGMA integrity_check = ok` |
| `outage_blackout` (short `4s` `< LEASE_TTL_S` + extended `18s` `> LEASE_TTL_S`) | `godo-bench-b2a6329c1d0f` | `44` requests hung in short blackout (`5` client errors), `90` requests hung in extended blackout (`3` client errors, self-fence/restart) | **PASS** | `18/18` unique commits, `18/18` exact replays across both blackouts and pod restart, `final_counter = 18`, `doctl export` `PRAGMA integrity_check = ok` |
| `write_behind` (`s3_same_region`) | `godo-bench-25c7d98bc8ad` | `s3_same_region` + graceful `SIGTERM` rollout + abrupt `SIGKILL` | **PASS** | `20/20` `X-Actor-Provisional: true`, `0` PUTs during buffering, `11/11` `SIGTERM` drain persisted, `7/7` `SIGKILL` recovery |

## 7. 1,000 RPS Stress Test (2 Pods, `s3_same_region`)

Driven by the pooled Go HTTP load generator ([`scripts/bench/loadgen/main.go`](../scripts/bench/loadgen/main.go)) against 2-worker `kind` clusters (`REPLICAS=2`, `POD_CPU_LIMIT=2`, `128` concurrent workers, `20s` steady state, `s3_same_region` latency):

### 7.1 Before vs. After (Route Cache TTL `5s`→`30s` + `ACTOR_GROWTH_RESERVE_MIB=2`)

| Run / Mode | Dist / Actors | Target RPS | Achieved RPS | `200` OK | `429` | Transport Errs | p50 / p95 (ms) | `get:route` | `put_match:release` | GETs/read | Verify |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | --- |
| v1 `stress` (70/30 R/W) | uniform / `128` | 1,000 | 41.59 | 832 | 10,338 | **0** | 178.1 / 646.7 | 23,124 | 353 | — | **PASS** (`16/16`) |
| v1 `stress_write_behind` (100% W) | uniform / `128` | 1,000 | 34.90 | 698 | 9,612 | **0** | 193.0 / 687.9 | 21,567 | 339 | — | **PASS** (`16/16`) |
| **v2 `stress` (70/30 R/W)** | **zipf / `1,000`** (`810` hit) | 1,000 | **217.53** (`5.2×`) | 4,351 | 5,869 | **0** | 152.2 / 669.1 | 14,484 | 435 | 5.22 | **PASS** (`16/16`) |
| **v2 `stress_warm_reads` (100% R)** | **zipf / `1,000`** (`802` hit) | 1,000 | **140.68** | 2,814 | 7,055 | **0** | 116.6 / 720.7 | 18,423 | 540 | 7.19 | **PASS** |
| **v2 `stress_write_behind` (100% W)** | **zipf / `1,000`** (`676` hit) | 1,000 | **74.19** (`2.1×`) | 1,484 | 4,600 | **0** | 153.7 / 1,149.0 | 12,801 | 446 | — | **PASS** (`16/16`) |

> **Why it still caps at ~218 RPS on 2 pods (exact root causes found):**
> 1. **`actor/cache.go:64` reserves `2 GiB` per concurrent cold restore:** `ltxlog.MaxPages * ltxlog.PageSize` is **`1 GiB`** (`internal/ltxlog/tracker.go:21`), and `withImage()` doubles it to **`2 GiB`** during `claimSlot()` before the actor's actual size is known. Inside the default `7 GiB` `DiskHigh`, each pod can only run **`3` concurrent cold restores/opens** (`6` total across 2 pods!). Across 1,000 Zipf actors with `128` workers, this causes constant `429 ErrOverloaded` shedding (`57%`–`76%`).
> 2. **`internal/cluster/router.go:306` invalidates warm routes on `429`:** Any `ErrOverloaded` error clears `r.routes[key]`, triggering a positive feedback loop (`429` → delete route → `get:route` `~26ms` GET → more `429`s). That is why even `stress_warm_reads` recorded `18,423` `get:route` GETs and `7.19` GETs/read instead of `~0.00` GETs/read.
> 3. **`test-kind-bench.sh` uses `IDLE_DB_CLOSE_DELAY_S=5` (`IdleEvict=10s`):** Long-tail Zipf actors touched less frequently than every 10s are evicted, released (`put_match:release: 540`), and forced back through the `3`-restore/pod bottleneck.
> 4. **Correctness held under extreme saturation:** **0 transport errors**, **100% pass rate on all post-stress counter and idempotency replay checks** (`16/16` in both v1 and v2 runs).

### 7.2 v3 (`2 CPU / 4 GiB`, `ACTOR_RESTORE_RESERVE_MIB=16`, `IDLE_DB_CLOSE_DELAY_S=60`)

After adding configurable `ACTOR_RESTORE_RESERVE_MIB`, `MAX_ACTORS_PER_POD`, and `2 CPU / 4 GiB` pod limits (cluster `godo-bench-af052fbda9c0`, `512` workers, `s3_same_region` latency):

| Mode | Dist / Actors | Target RPS | Achieved RPS | `200` OK | `429` Rate | p50 / p95 / p99 (ms) | `get:route` | `put_match:release` | GETs/read | R2 $/M | Verify |
| --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | --- |
| **`stress_warm_reads`** (100% R) | zipf / `256` warm | 1,000 | **999.45** | **19,989** | **0.00%** | **10.6 / 11.4 / 47.8** | **~0** | **0** | **0.072** | **$0.25** | **PASS** |
| **`stress`** (70/30 R/W) | zipf / `5,000` (`1,106` hit) | 1,000 | **269.40** | **5,389** | **6.08%** | 1,443.3 / 4,397.3 / 5,654.6 | **3,004** | **0** | 1.43 | **$3.61** | **PASS** (`16/16`) |

See [performance-profiling-report.md](performance-profiling-report.md) for live `pprof` CPU/heap/`alloc_space`/goroutine breakdowns and [architecture-evolution-v1-to-v3.md](architecture-evolution-v1-to-v3.md) for the full `v1 → v2 → v3` synthesis.
