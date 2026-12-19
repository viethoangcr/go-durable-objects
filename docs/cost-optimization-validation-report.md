# Object-Storage Cost Optimization — Validation & Benchmark Report

> **Branch:** `docs/object-storage-cost-proposal` (PR #28)  
> **Date:** 2026-12-19  
> **Proposal:** [object-storage-cost-proposal.md](object-storage-cost-proposal.md)  
> **Benchmark harness:** [`scripts/test-kind-bench.sh`](../scripts/test-kind-bench.sh) + [`scripts/kind/bench.py`](../scripts/kind/bench.py)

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
- **Cloudflare R2:** \$4.50/M Class A (`PUT`/`LIST`), \$0.36/M Class B (`GET`)
- **AWS S3:** \$5.00/M `PUT`/`LIST`, \$0.40/M `GET`
- **Azure Blob:** \$6.50/M `PUT`, \$0.50/M `GET`

### 3.1 Workload Scenarios

| Scenario | Mode | Ops | Req/s | p50 / p95 / p99 (ms) | PUT / op | GET / op | LIST / op | R2 \$/M | S3 \$/M | Azure \$/M |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Warm serial mutations** (`GROUP_COMMIT_WINDOW_MS=0`) | Baseline (v1 PITR) | 40 | 34.85 | 27.81 / 35.02 / 38.18 | 4.050 | 0.075 | 0.225 | \$19.26 | \$21.40 | \$27.82 |
| **Warm serial mutations** (`GROUP_COMMIT_WINDOW_MS=0`) | **Optimized (v2 journal + inline)** | 40 | **95.76** | **9.70 / 15.72 / 18.45** | **1.050** | 0.100 | **0.025** | **\$4.87** | **\$5.42** | **\$7.04** |
| **Hot batched mutations** (`8w × 20`, `10ms` window) | Baseline (v1 PITR) | 160 | 196.03 | 39.68 / 47.89 / 48.82 | 0.512 | 0.019 | 0.037 | \$2.48 | \$2.75 | \$3.58 |
| **Hot batched mutations** (`8w × 20`, `10ms` window) | **Optimized (v2 journal + inline)** | 160 | **359.62** | **21.43 / 24.66 / 34.94** | **0.131** | 0.025 | **0.000** | **\$0.60** | **\$0.67** | **\$0.86** |
| **Warm clean reads** | Baseline (strong `Validate`) | 40 | 273.41 | 3.25 / 5.60 / 10.68 | 0.000 | 1.075 | 0.000 | — | — | — |
| **Warm clean reads** | **Optimized (lease-bounded)** | 40 | **1,025.01** | **0.59 / 3.76 / 7.38** | 0.000 | **0.075** | 0.000 | — | — | — |
| **Write-behind** (`counter: 2s`, buffered window) | **Write-Behind + v2** | 20 | — | **0.84 / 6.66 / 8.18** | **0.000** | 0.150 | 0.000 | **\$0.05** | **\$0.06** | **\$0.07** |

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

> **Note on `pprof`:** During cluster run `godo-bench-b91e5899d3c4`, `/debug/pprof/*` returned `404` because `scripts/test-kind-bench.sh`'s `awk` patch inserted `PPROF_ENABLED=1` into the `wait-storage` init container instead of the `godo` container. That patch line is fixed in `scripts/test-kind-bench.sh` for future profiling runs; all Prometheus runtime counters and `docker stats` snapshots above were collected successfully.
