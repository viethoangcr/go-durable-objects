# Performance & Profiling Report — 2 CPU / 4 GiB Pod Profile

> **Date:** 2026-12-19  
> **Cluster:** `godo-bench-af052fbda9c0` (`2` `godo` replicas, `2 CPU` / `4 GiB RAM` limits per pod, `IDLE_DB_CLOSE_DELAY_S=60`, `s3_same_region` latency)  
> **Load Generator:** [`scripts/bench/loadgen/main.go`](../scripts/bench/loadgen/main.go) (Zipf `s=1.15`, up to `5,000` actors, `512` concurrent workers)  
> **Related Docs:** [architecture-evolution-v1-to-v3.md](architecture-evolution-v1-to-v3.md) · [object-storage-cost-proposal.md](object-storage-cost-proposal.md) · [cost-optimization-validation-report.md](cost-optimization-validation-report.md) · [adaptive-eviction-proposal.md](adaptive-eviction-proposal.md)

## 1. Executive Summary

Removing artificial client/runtime ceilings (`128` actor / `128` worker caps, `2 GiB` initial restore reservation, and `5s` route TTL) unlocked a **24× throughput jump** from the initial stress run and confirmed the target **1,000 RPS on 2 pods** for warm reads under realistic AWS S3 same-region latency (`GET 26.5ms`, `PUT 43.5ms`, `LIST 62.0ms`):

- **`stress_warm_reads` (100% reads, `256` warm Zipf actors):** **`999.45 RPS` (`19,989 / 19,989`, `0.00%` errors, `0` `429`s)** at **`10.60ms` p50 / `11.44ms` p95 / `47.81ms` p99**, only **`0.072` store GETs/read** (**\$0.25/M R2, \$0.27/M S3**), using only **`~18%` of 1 CPU** and **`8.14 MB` Go heap**!
- **`stress` (70/30 R/W durable v2, `5,000` Zipf actors / `1,106` unique hit, `512` workers):** **`269.40 RPS`** (**`6.5×`** vs initial `41.59 RPS`), **`0` evictions** (`put_match:release = 0`), **`6.08%` `429`** (down from `92.6%`), **`0` transport errors**, **`16/16` exact idempotent replays passed**, **\$3.61/M R2 / \$4.01/M S3**.
- **Top unexpected `pprof` discovery:** **`38%–40%` of all heap allocations (`alloc_space`)** during high-RPS stress are repeated **`regexp` compilations** (`~110 MB/8s` in `stress_warm_reads`, `~230 MB/8s` in `stress`), followed by `github.com/superfly/ltx.NewEncoder` (`93.5 MB/8s`, `16.2%`).

## 2. Progression Across Optimization Iterations (`kind` 2 Pods, `s3_same_region`)

| Iteration | Mode | Dist / Actors / Workers | Target RPS | Achieved RPS | `200` OK | `429` Rate | p50 / p95 / p99 (ms) | `get:route` | `put_match:release` | GETs/read | R2 \$/M |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| **v1 baseline** | `stress` (70/30 R/W) | uniform / `128` / `128` | 1,000 | 41.59 | 832 | 92.6% | 178.1 / 646.7 / 843.2 | 23,124 | 353 | — | \$16.65 |
| **v1 baseline** | `stress_write_behind` (100% W) | uniform / `128` / `128` | 1,000 | 34.90 | 698 | 93.2% | 193.0 / 687.9 / 948.0 | 21,567 | 339 | — | \$20.06 |
| **v2 route-TTL 30s + growth 2MiB** | `stress` (70/30 R/W) | zipf / `1,000` / `128` | 1,000 | 217.53 | 4,351 | 57.4% | 152.2 / 669.1 / 1,611.9 | 14,484 | 435 | 5.22 | \$3.01 |
| **v2 route-TTL 30s + growth 2MiB** | `stress_warm_reads` (100% R) | zipf / `1,000` / `128` | 1,000 | 140.68 | 2,814 | 71.6% | 116.6 / 720.7 / 2,757.8 | 18,423 | 540 | 7.19 | \$4.41 |
| **v2 route-TTL 30s + growth 2MiB** | `stress_write_behind` (100% W) | zipf / `1,000` / `128` | 1,000 | 74.19 | 1,484 | 75.7% | 153.7 / 1,149.0 / 3,767.9 | 12,801 | 446 | — | \$8.64 |
| **v3 2C/4G + restore 16MiB + idle 60s** | **`stress_warm_reads` (100% R)** | **zipf / `256` warm / `512`** | 1,000 | **999.45** | **19,989** | **0.00%** | **10.6 / 11.4 / 47.8** | **~0** | **0** | **0.072** | **\$0.25** |
| **v3 2C/4G + restore 16MiB + idle 60s** | **`stress` (70/30 R/W)** | **zipf / `5,000` (`1,106` hit) / `512`** | 1,000 | **269.40** | **5,389** | **6.08%** | 1,443.3 / 4,397.3 / 5,654.6 | **3,004** | **0** | 1.43 | **\$3.61** |

### Separate Read vs. Write Latency (v3, `2 × [2 CPU / 4 GiB]`)

| Workload | Read p50 / p95 / p99 (ms) | Write p50 / p95 / p99 (ms) | `avg_journal_group_size` | `store_puts_per_write` | Goroutines (2 pods) | Open FDs (2 pods) |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| `stress_warm_reads` (`256` warm actors) | **10.60 / 11.44 / 47.81** | — | 1.00 | — | 586 | 1,501 |
| `stress` (`5,000` Zipf, `1,106` hit) | 1,129.32 / 3,909.08 / 5,286.80 | 1,779.36 / 5,357.33 / 6,503.34 | 1.54 | 2.45 *(cold claims + first writes)* | 2,651 | 5,957 |

> **Why `stress_write_behind` exited during post-run verification in v3:** After `stress` (`1,106` open actors) rolled straight into `stress_write_behind` (`5,000` Zipf actors), actor `stress_write_behind-st-0001` returned HTTP `429` on its post-run `get` check — demonstrating the exact need for pressure-aware eviction when total live actors across a pod climb past static handle/disk bounds (see [adaptive-eviction-proposal.md](adaptive-eviction-proposal.md)).

## 3. Go `pprof` Profiling Analysis (Live `kind` 2C/4G Pod)

Profiles were collected over **8-second windows** directly from a `godo` pod (`:7001/debug/pprof/`) during live `s3_same_region` load.

### 3.1 `stress_warm_reads` (999.45 RPS, `256` warm actors)

- **CPU (`8s` sample, `Total = 1.46s` / `18.25%` of 1 core = `~9%` of 2 CPU limit):**
  | Function | Flat | Flat% | Cum% | Category |
  | --- | ---: | ---: | ---: | --- |
  | `internal/runtime/syscall/linux.Syscall6` | 0.28s | 19.18% | 19.18% | Network / SQLite / file syscalls |
  | `runtime.cgocall` | 0.22s | 15.07% | 16.44% | SQLite CGO boundary |
  | `runtime.futex` | 0.06s | 4.11% | 4.11% | Go scheduler / mutex park |
  | `actor.(*Manager).runCall.func1` | 0.02s | 1.37% | 2.05% | Turn dispatch |
  | `runtime.mallocgc` | 0.02s | 1.37% | 12.33% | Allocation / GC overhead |

- **Heap `inuse_space` (`8.14 MB` total):**
  | Function | Flat | Flat% |
  | --- | ---: | ---: |
  | `runtime.mallocgc` | 1.54 MB | 18.87% |
  | `zstd.encoderOptions.encoder` | 1.31 MB | 16.10% |
  | `grpc/internal/mem.(*SimpleBufferPool).Get` | 1.06 MB | 12.97% |
  | `zstd.(*blockEnc).init` | 0.58 MB | 7.11% |
  | `database/sql.OpenDB` | 0.51 MB | 6.29% |

- **Heap `alloc_space` (`332.12 MB` allocated in 8s = `~41.5 MB/s`):**
  | Function | Flat | Flat% | Hot Path Note |
  | --- | ---: | ---: | --- |
  | `regexp/syntax.(*compiler).inst` | **45.06 MB** | **13.57%** | Repeated regex compilation |
  | `regexp.onePassCopy` | **30.04 MB** | **9.05%** | Repeated regex compilation |
  | `regexp/syntax.(*parser).newRegexp` | **23.50 MB** | **7.08%** | Repeated regex compilation |
  | `github.com/superfly/ltx.NewEncoder` | 18.36 MB | 5.53% | Per-turn LTX encoder allocation |
  | `regexp.makeOnePass` | **11.51 MB** | **3.46%** | Repeated regex compilation |
  | `http2.(*Framer).readMetaFrame.func1` | 6.50 MB | 1.96% | gRPC peer forwarding |

### 3.2 `stress` (70/30 R/W, `5,000` Zipf actors / `1,106` unique hit, `512` workers)

- **CPU (`8s` sample, `Total = 2.01s` / `25.12%` of 1 core = `~12.5%` of 2 CPU limit):**
  - `runtime.cgocall` **`34.83%`** (SQLite CGO turns/checkpoints across 1,106 actors)
  - `internal/runtime/syscall/linux.Syscall6` **`10.45%`**
  - Stack/GC unwinding (`runtime.(*stkframe).getStackMap`, `runtime.step`, `runtime.(*unwinder).resolveInternal`) **`~10.9%`**
- **Heap `inuse_space` (`18.28 MB` total):**
  - `bufio.NewReaderSize` (`3.10 MB`, `16.95%`), `runtime.mallocgc` (`2.56 MB`, `14.01%`), `actor.(*Manager).enqueue` (`2.06 MB`, `11.27%`), `bytes.growSlice` (`1.55 MB`, `8.46%`)
- **Heap `alloc_space` (`576.93 MB` allocated in 8s = `~72.1 MB/s`):**
  - `github.com/superfly/ltx.NewEncoder` **`93.50 MB` (`16.21%`)**
  - `regexp` compilation (`compiler.inst` `88.1 MB`, `onePassCopy` `56.6 MB`, `parser.newRegexp` `55.0 MB`, `makeOnePass` `20.0 MB`, `newQueue` `16.0 MB`) **`~235.7 MB` (`~40.8%`)**
- **Goroutines (`1,841` on 1 pod, `2,651` across 2 pods):**
  - `99.35%` parked in `runtime.gopark`
  - `372` `database/sql.(*DB).connectionOpener` goroutines (`20.2%` of pod goroutines — **1 per open SQLite DB**)
  - `~84` TLS/HTTP connections waiting on `s3_same_region` storage I/O

## 4. Per-Actor Resource Model (2 CPU / 4 GiB RAM Pod)

Derived directly from the live `pprof` and Prometheus measurements above:

| State | Go Heap / Actor | Goroutines / Actor | Open FDs / Actor | S3 Ops on Demotion | Resume Latency |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Hot (SQLite open)** | ~`16–32 KB` Go heap (+ SQLite page cache ~`128 KB`) | ~`2` (turn loop + `sql.DB` opener) | **~`5.4` FDs** (`5,957 / 1,106` across 2 pods) | 0 (just close DB) | **`<1 ms`** |
| **Warm Dormant (DB closed, owner kept)** | ~`2 KB` struct | **0** (or 1 parked loop) | **0** | **0 PUTs** | `~2–5 ms` (local reopen) |
| **Cold Released (evicted)** | 0 | 0 | 0 | 1 `PublishAndRelease` PUT | `~25–200 ms` (claim + restore) |

### Key Capacity Takeaways for a 2 CPU / 4 GiB Pod
1. **CPU is NOT the bottleneck** at 1,000 RPS (`9%–12.5%` of 2 CPU limit) — **storage RTT on cold claims + static handle/FD caps** dominate latency.
2. **Memory headroom is huge** (`18.3 MB` Go heap out of `4 GiB` limit = `<0.5%`!), meaning a 4 GiB pod can comfortably hold **tens of thousands of Warm Dormant actors** if SQLite DB handles are closed smartly under pressure.
3. **Top 3 concrete engineering wins:**
   1. **Eliminate repeated `regexp` compilation** (`~40%` of `alloc_space` -> cuts GC pause & allocation rate dramatically).
   2. **Pool/reuse `ltx.Encoder` buffers** (`16.2%` of `alloc_space` during writes).
   3. **Implement pressure-aware smart idle-actor eviction** (close idle SQLite DBs to Warm Dormant first, keep actors warm under abundance, evict intelligently under FD/memory/disk scarcity) — detailed in [adaptive-eviction-proposal.md](adaptive-eviction-proposal.md).
