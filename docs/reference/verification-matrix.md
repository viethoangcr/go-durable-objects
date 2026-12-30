# Verification & Benchmark Matrix

This reference indexes **every automated test, deterministic simulation, fuzzer,
Kubernetes (`kind`) suite, soak test, and benchmark** in `godo`, mapping each to
the guarantees in [VISION.md](../../VISION.md), the deployment topology and
fault model it runs under, its environment overrides relative to shipping
defaults, and the exact commands to rerun it.

- For writing tests for your own actors with `godotest`, start with
  [Testing & Verification](../guides/testing.md).
- For step-by-step benchmark baseline workflows, see the
  [Benchmarking Playbook](../playbooks/benchmarking.md).
- For historical profiling numbers and sizing reports, see the
  [3-Pod Optimization Report](performance-benchmarks.md) and the
  [Deployment Sizing Report](../../scripts/bench/sizing/results/2026-12-21-e51b944-report.md).

## Index

1. [Quick Rerun Command Reference](#1-quick-rerun-command-reference)
2. [Guarantees & Claims → Verification Matrix](#2-guarantees--claims--verification-matrix)
3. [Go Unit, Simulation, Fuzz, Integration & Packaging Suites](#3-go-unit-simulation-fuzz-integration--packaging-suites)
4. [Kubernetes (`kind`) Distributed, Failure & Soak Suites](#4-kubernetes-kind-distributed-failure--soak-suites)
5. [Benchmarks, Cloud-Latency Chaos & Sizing Matrix](#5-benchmarks-cloud-latency-chaos--sizing-matrix)
6. [CI Execution Matrix & Manual-Only Suites](#6-ci-execution-matrix--manual-only-suites)
7. [Known Verification Boundaries (Pre-v0.1)](#7-known-verification-boundaries-pre-v01)

---

## 1. Quick Rerun Command Reference

Run all commands from the repository root (`CGO_ENABLED=1` requires a C compiler
for SQLite).

| Suite / Target | Exact Command | Prerequisites | Runs in CI? |
| --- | --- | --- | --- |
| Fast offline inner loop (~1 min) | `./scripts/run-validation.sh --suite fast` | Go 1.27+, C compiler, `protoc`, Python 3, Node 24 | Subset per PR (`ci.yml`) |
| Full static checks, race coverage (≥60%), build | `CGO_ENABLED=1 ./scripts/verify.sh` | Go 1.27+, C compiler, `protoc` | Yes (`ci.yml`) |
| Vulnerability scan | `./scripts/verify.sh vuln` | Go 1.27+, network | Yes (`ci.yml`, `release.yml`) |
| Pre-PR integration suite (no `kind`) | `./scripts/run-validation.sh --suite quick` | Go, C compiler, Docker, Node 24, Python 3 | Yes (`ci.yml`) |
| Signed local Miniflare R2 suite | `./scripts/test-r2.sh` | Go, C compiler, Node 24, npm | Yes (`ci.yml` `test`) |
| Testcontainers S3Mock (R2 & S3) + Azurite (Azure) | `./scripts/test-integration.sh` | Go, C compiler, Docker | Yes (`ci.yml` `integration`) |
| Inventory & starter Compose suites | `./scripts/test-inventory-compose.sh && ./scripts/test-starter.sh compose` | Go, Docker Compose | Yes (`ci.yml` `integration`) |
| Standalone consumer & starter module checks | `./scripts/test-consumer.sh && ./scripts/test-starter.sh module` | Go, C compiler, Python 3, Docker, `kubectl` | Nightly / manual / release (`ci.yml` `package`) |
| Node contract, upstream & `netem` tests | `node --test examples/chat-upstream/server.test.ts examples/inventory/contract/contract.test.mjs examples/inventory-upstream/server.test.ts scripts/r2/netem.test.mjs` | Node 24, Go, C compiler | Yes (`ci.yml` `test`) |
| Distributed simulation (50 seeds, Porcupine) | `CGO_ENABLED=1 go test -race -v ./durable -run TestDistributedSimulation` | Go 1.27+, C compiler | Yes (`ci.yml` `test`, 5 seeds in `-short`) |
| Deterministic HPA scaling simulation (`S1–S6`) | `CGO_ENABLED=1 go test -race -v ./durable -run TestHPASimulation` | Go 1.27+, C compiler | Yes (`ci.yml` `test`) |
| Full eviction policy matrix (8×8, 299k reqs) | `EVICTION_SIM_FULL=1 CGO_ENABLED=1 go test -race -v ./internal/eviction -run TestEvictionSimulationMatrix` | Go 1.27+, C compiler | Downsampled in `ci.yml`; full is manual |
| All 5 fuzz targets (example 30s each) | See [Fuzzing](#34-fuzz-targets) | Go 1.27+, C compiler | Seed corpus only in CI |
| Go micro-benchmarks (all 8) | `CGO_ENABLED=1 go test -run=^$ -bench=. -benchmem ./internal/store/s3api ./internal/ltxlog ./internal/sqlite ./actor ./durable` | Go 1.27+, C compiler | Manual only |
| Kubernetes (`kind`) failure & E2E suites (11 modes) | `./scripts/test-kind.sh <single\|multi\|mixed\|rolling\|failover\|chat\|editor\|agents\|starter\|soak\|fleet>` | Linux, Docker, pinned `kind`, `kubectl 1.37`, Python 3, OpenSSL, Go (+ Chrome/Playwright for `chat`/`editor`) | `single` + `failover` on PR; all 11 on `full-ci` / nightly / manual (`kind.yml`) |
| 24h single-room or 192-actor fleet soak | `SOAK_SECONDS=86400 SOAK_INTERVAL_MS=5000 ./scripts/test-kind.sh soak` or `SOAK_SECONDS=86400 ./scripts/test-kind.sh fleet` | Same as `kind`; `fleet` also needs 50 GiB free on Docker root | Manual only (CI runs 90s / 300s) |
| Cost, cloud-latency & blackout chaos benchmarks | `./scripts/run-validation.sh --suite bench --modes <csv> [--net-profile <name>]` | Same as `kind` | Manual only (`test_bench.py` runs in CI) |
| 15-topology × 6-workload K8s sizing matrix | `./scripts/bench/sizing/run.sh [--topologies <csv>] [--workloads <csv>]` | Same as `kind` (16 CPU / 16+ GiB RAM for 6 workers) | Manual only (`test_sizing.py` runs in CI) |
| Enterprise chat capacity simulator | `go -C examples run ./chat/cmd/chatsim -mode matrix` | Go 1.27+, C compiler | Unit/sim tests in `ci.yml`; CLI manual |

List every configured suite, benchmark mode, scenario, network profile, sizing
topology, and workload offline without creating a cluster:

```sh
./scripts/run-validation.sh --list
./scripts/bench/sizing/run.sh --list
```

---

## 2. Guarantees & Claims → Verification Matrix

### 2.1 Data Consistency & Durability

| Guarantee / Claim | What Is Proven | Primary Tests & Suites | Caveats / Unverified Boundaries |
| --- | --- | --- | --- |
| **Single-writer serialization & real-time linearizability** | Serialized SQLite `BEGIN IMMEDIATE` turns; Porcupine linearizability over concurrent overlapping `OK` / `Rejected` / `Unknown` calls across restarts, rollouts, and takeovers. | [`internal/testutil/linearizability`](../../internal/testutil/linearizability/linearizability_test.go), [`durable/routed_simulation_test.go`](../../durable/routed_simulation_test.go) (`TestDistributedSimulation`, 50 seeds), [`scripts/kind/{failover,rolling,multi}.py`](../../scripts/kind/) | `multi`, `mixed`, and `rolling` force `LEASE_BOUNDED_READS=0`. `TestDistributedSimulation` runs without background compaction or GC. |
| **Idempotency & conflict detection** | Generation-scoped keys in `_do_requests`; SHA-256 fingerprint over `(namespace, actor_id, method, payload, key, metadata)`; `409` / `AlreadyExists` on mismatch; exact replay across restarts/failover; optional `IdempotencyWindow` schema index. | [`actor/manager_test.go`](../../actor/manager_test.go), [`actor/review_test.go`](../../actor/review_test.go), [`client/client_test.go`](../../client/client_test.go), [`examples/inventory/contract_test.go`](../../examples/inventory/contract_test.go), [`scripts/kind/{single,multi,rolling,failover,fleet}.py`](../../scripts/kind/) | Time-based key expiration/pruning and the 16-row per-write prune cap in `IdempotencyWindow` are not exercised end-to-end. |
| **Node leases, epoch fencing & takeover** | Monotonic lease measured from renewal start; `TTL/6` renewal with `WithoutThrottleWaits`; full-TTL unchanged-heartbeat observation before takeover; fail-closed on missing heartbeat; `If-Match` CAS fencing; lease watchdog (`SIGSTOP` / stalled renewal / scheduler pause). | [`durable/lease_test.go`](../../durable/lease_test.go), [`durable/claim_test.go`](../../durable/claim_test.go), [`durable/recovery_test.go`](../../durable/recovery_test.go), [`actor/manager_test.go`](../../actor/manager_test.go), [`watchdog_test.go`](../../watchdog_test.go), [`cluster_test.go`](../../cluster_test.go), [`godotest/durable_test.go`](../../godotest/durable_test.go), [`integration/azblob_test.go`](../../integration/azblob_test.go), [`scripts/kind/{multi,failover,fleet}.py`](../../scripts/kind/) | `p.releases` overflow (256 retries → `lease.cancel()`) has no dedicated test. `TestDistributedSimulation` uses one shared virtual clock so paused owners self-fence before peer takeover. |
| **Format v2 manifest CAS, inline deltas & `.seg` seals** | Binary-framed `leader.json` (`Format=2`); inline deltas `<= 24 KiB` compressed; `64 KiB` / `32` entry seal boundary & `< 4` anti-thrash spill; `"GSEG"` `.seg` seals; `ParentHash`/`SourceHash`/`DataHash` verification; v1 rejection leaves objects untouched. | [`durable/journal_test.go`](../../durable/journal_test.go), [`durable/publish_test.go`](../../durable/publish_test.go), [`durable/format_test.go`](../../durable/format_test.go), [`durable/recovery_test.go`](../../durable/recovery_test.go), [`durable/review_test.go`](../../durable/review_test.go), [`integration/{r2,azblob}_test.go`](../../integration/), [`scripts/kind/rolling.py`](../../scripts/kind/rolling.py) | `scanAlarms`/`RepairAlarms` on unreadable v1 manifests and `JOURNAL_INLINE=0` in multi-replica `kind` are untested. |
| **Unknown outcomes & conditional write settlement** | `PutIfSettled` reconciles lost replies and retry conflicts by reading back exact body & new ETag; never guesses success; ambiguity latch (`unknown=true`) persists across later `429`/`409`; client returns `ErrUnknownOutcome`. | [`internal/store/store_test.go`](../../internal/store/store_test.go), [`durable/recovery_test.go`](../../durable/recovery_test.go), [`durable/review_test.go`](../../durable/review_test.go), [`durable/routed_simulation_test.go`](../../durable/routed_simulation_test.go), [`client/client_test.go`](../../client/client_test.go), [`examples/inventory-upstream/server.test.ts`](../../examples/inventory-upstream/server.test.ts), [`scripts/kind/single.py`](../../scripts/kind/single.py) | `scripts/bench` `brownout_chaos` does not run in CI and does not assert `dropped_after_apply > 0`. |
| **7-day PITR, observation receipts & offline `doctl export`** | `--at-txid` & `--at-time` aligned to batch ends; debounced `.ack` receipts + 1s clock skew margin; missing proof fails closed; read-only export with `PRAGMA integrity_check` and `user_version` check without running migrations or claims. | [`durable/export_test.go`](../../durable/export_test.go), [`durable/confirmation_test.go`](../../durable/confirmation_test.go), [`durable/compact_test.go`](../../durable/compact_test.go), [`durable/review_test.go`](../../durable/review_test.go), [`cmd/doctl/main_test.go`](../../cmd/doctl/main_test.go), [`scripts/test-r2.sh`](../../scripts/test-r2.sh), [`integration/{r2,azblob}_test.go`](../../integration/), [`scripts/kind/{multi,rolling,fleet}.py`](../../scripts/kind/) | `cmd/doctl` has no offline unit happy-path test (verified via `test-r2.sh`, `test-starter.sh`, and `kind` suites). `--at-time` is not exercised inside `kind` `multi.py` (only in `test-r2.sh` and `bench`). |
| **Background compaction, hard barrier & retention GC** | Compaction triggers (objects, 1/MiB, ratio, 352 batches, 176 MiB); `s.prepared` piggyback; 512-batch / 240 MiB hard barrier; 7-day retention ledger; `maxDeleteFailures=5` circuit breaker; `DeleteImmutable` allowlist; damaged input rejected before any output in the streaming fallback (`> 64` unique pages). | [`durable/compact_test.go`](../../durable/compact_test.go), [`durable/review_test.go`](../../durable/review_test.go), [`internal/ltxlog/compact_test.go`](../../internal/ltxlog/compact_test.go), [`internal/store/keys_test.go`](../../internal/store/keys_test.go), [`scripts/test-r2.sh`](../../scripts/test-r2.sh), [`scripts/kind/{multi,rolling}.py`](../../scripts/kind/) | `stagingBudget` (32 / 2 GiB cap), `SetGCOwner`, and concurrent `collect` racing live writes/compactions lack dedicated tests. |
| **`DeleteAll` & generation isolation** | 128-bit generation token required; tombstones generation; stale token returns `ErrFenced`; idempotency keys, stream cursors, alarms, and PITR never cross generations. | [`durable/history_test.go`](../../durable/history_test.go), [`durable/alarm_test.go`](../../durable/alarm_test.go), [`client/stream_test.go`](../../client/stream_test.go), [`examples/inventory/client_test.go`](../../examples/inventory/client_test.go), [`integration/{r2,azblob}_test.go`](../../integration/), [`scripts/test-r2.sh`](../../scripts/test-r2.sh) | Not exercised under live multi-replica `kind` proxy route caches / active streams. |
| **Incremental vacuum, large-DB warnings & 507 storage caps** | Reclaims up to 1 MiB/write group when `>= 1 MiB` & `>= 25%` free; LTX restore of vacuumed actor; 10 MiB doubling warnings & gauges; 1 GiB / 32 MiB growth / `DISK_HIGH_MIB` caps return HTTP `507` (`ErrStorageFull`) cleanly with rollback. | [`internal/sqlite/db_test.go`](../../internal/sqlite/db_test.go), [`actor/vacuum_test.go`](../../actor/vacuum_test.go), [`durable/vacuum_test.go`](../../durable/vacuum_test.go), [`actor/size_test.go`](../../actor/size_test.go), [`actor/full_test.go`](../../actor/full_test.go), [`durable/restore_budget_test.go`](../../durable/restore_budget_test.go) | Unit tests only; no `kind` large-DB / 507 / vacuum stress test. |
| **Schema guard & SQLite migrations** | Append-only `meta/schemas/<ns-hash>.json` (16 KiB limit); whitespace/comment canonical digest; startup refusal (`ErrSchemaConflict`); lazy migration on mutation; read preview rolled back; failing migration → HTTP `500` (`ErrMigration`), actor stays usable. | [`durable/schema_guard_test.go`](../../durable/schema_guard_test.go), [`durable/schema_test.go`](../../durable/schema_test.go), [`actor/manager_test.go`](../../actor/manager_test.go), [`cluster_test.go`](../../cluster_test.go), [`internal/sqlite/db_test.go`](../../internal/sqlite/db_test.go), [`godotest/godotest_test.go`](../../godotest/godotest_test.go), [`scripts/kind/multi.py`](../../scripts/kind/multi.py) (`mixed`) | SQLite 3.55 `ADD/DROP CONSTRAINT` and `ALTER COLUMN SET/DROP NOT NULL` migrations lack explicit authorizer/WAL unit tests. |
| **Write-behind (opt-in provisional replies)** | Immediate provisional reply (`X-Actor-Provisional: true` / gRPC `provisional: true`); `RequireDurable` and stream `invoke` flush the prior dirty batch and reply only after publication; graceful `DrainErr` flushes via `PublishAndRelease`; early-flush under FD/open-DB pressure; `App.Shutdown` timeout & lease-loss safety. | [`actor/writebehind_test.go`](../../actor/writebehind_test.go), [`actor/review_test.go`](../../actor/review_test.go), [`actor/eviction_test.go`](../../actor/eviction_test.go), [`godo_test.go`](../../godo_test.go), [`examples/inventory/contract_test.go`](../../examples/inventory/contract_test.go), [`scripts/bench/scenarios.py`](../../scripts/bench/scenarios.py) (`write_behind`) | **Not run in any CI `kind` suite.** Missed deadline fallback, timer flush, `MaxDirtyActors`, byte-cap flush, and publish failure/crash dropping dirty provisional keys are untested. |
| **Resumable streams (WebSocket & gRPC)** | Atomic `_do_events` commit; contiguous `seq >= 1` per `(generation, tag)`; post-publication dispatch; `ephemeral.broadcast` & `attach`; 64-frame / 256 KiB slow-subscriber isolation; hibernation; client reconnect & bounded buffer. | [`actor/stream_test.go`](../../actor/stream_test.go), [`actor/fuzz_test.go`](../../actor/fuzz_test.go), [`client/stream_test.go`](../../client/stream_test.go), [`internal/cluster/stream_test.go`](../../internal/cluster/stream_test.go), [`integration/r2_test.go`](../../integration/r2_test.go), [`scripts/kind/{multi,chat,editor,fleet}.py`](../../scripts/kind/) | Hibernation (Tier-1 close while stream-pinned) is tested only under `static`, not default `adaptive`. |
| **Durable alarms & wake-hint repair** | Single alarm per actor in `_do_meta`; rejected in `-local`/volatile; two-phase (15m external + fenced `AlarmTurn`); 6 retries (`2..64s` → exhausted); 16 shards + legacy backoff; shard-0 `RepairAlarms`; peer dispatch; generation fencing. | [`durable/alarm_test.go`](../../durable/alarm_test.go), [`internal/cluster/alarm_test.go`](../../internal/cluster/alarm_test.go), [`durable/routed_simulation_test.go`](../../durable/routed_simulation_test.go), [`godotest/{godotest,durable}_test.go`](../../godotest/), [`integration/{r2,azblob}_test.go`](../../integration/), [`scripts/kind/{multi,agents}.py`](../../scripts/kind/) | `internal/cluster/alarm.go` (`DispatchAlarm`, `TriggerAlarm`, `OwnsGC`) and `actor/alarm.go` lack direct package unit tests (covered indirectly via `durable/alarm_test.go`, `cluster_test.go`, and `kind`). |
| **Client auth hooks & TLS** | `Authenticate`/`Authorize` before turn admission across HTTP, unary gRPC, WS upgrade + per-frame, gRPC stream; deadline covers auth; panicking hook denies safely; expired identity disconnects; `ClientTLS` mTLS `VerifiedChains`; handler auth errors masked. | [`transport_test.go`](../../transport_test.go), [`actor/auth_test.go`](../../actor/auth_test.go), [`cluster_test.go`](../../cluster_test.go) | In-process tests only (no `kind` auth/TLS test). WebSocket idle/frame token expiry and `ClientTLS` over `wss://`/gRPC stream lack dedicated tests. |

### 2.2 Multi-Replica Deployment Setups

| Deployment Setup | Manifest / Mode | Verified By | Caveats / Gaps |
| --- | --- | --- | --- |
| **Single-replica Kubernetes** | [`deploy/single.yaml`](../../deploy/single.yaml) | `./scripts/test-kind.sh single`, `./scripts/test-starter.sh kind` | `single` pins `EVICTION_POLICY=static`; `starter` runs pure shipping defaults. |
| **Multi-replica Kubernetes (3 pods, mTLS routing)** | [`deploy/multi.yaml`](../../deploy/multi.yaml) | `./scripts/test-kind.sh multi\|mixed\|rolling\|failover\|chat\|editor\|agents\|soak\|fleet`, `./scripts/test-starter.sh kind`, [`cluster_test.go`](../../cluster_test.go), [`internal/cluster/*_test.go`](../../internal/cluster/) | `kindnet` enforces `NetworkPolicy`, but only `starter` probes it, with the starter's own policy; the `deploy/multi.yaml` policy is not asserted. Peer mTLS negative cert/SAN tests exist in `multi.py` (`contention`), not as Go unit tests in `internal/cluster/`. |
| **Actor-sticky routing (`x-actor-key` + `STICKY_LOCAL_PLACEMENT=1`)** | [`deploy/sticky-ingress.yaml`](../../deploy/sticky-ingress.yaml) | Unit tests only: [`internal/cluster/placement_test.go`](../../internal/cluster/placement_test.go) (`TestLocalFirstColdPlacement`), [`client/client_test.go`](../../client/client_test.go) (`TestRoutingKeyEncoding`), [`internal/config/runtime_test.go`](../../internal/config/runtime_test.go) | Not applied in `kind`, not tested with NGINX/Envoy, and not benchmarked end-to-end. |
| **HPA v2 / KEDA autoscaling & pressure spillover** | [`deploy/hpa.yaml`](../../deploy/hpa.yaml) | In-process `synctest`: [`durable/hpa_simulation_test.go`](../../durable/hpa_simulation_test.go) (`S1–S6`), [`internal/cluster/placement_test.go`](../../internal/cluster/placement_test.go) (`TestPressureSpilloverAndFallback`, `TestPlacementSpillover`, `TestCordonRejectsColdButAllowsWarm`) | `deploy/hpa.yaml` is not applied in `kind`; no live K8s scale-out/scale-in under load. `S5a`/`S5b` do not assert final counter exactness. |
| **Rolling upgrades & mixed-schema canaries** | [`deploy/multi.yaml`](../../deploy/multi.yaml) + canary | `./scripts/test-kind.sh rolling` (`ad720a5` ↔ `HEAD`, 0 retries), `./scripts/test-kind.sh mixed` (`COUNTER_SCHEMA` 1↔2), `./scripts/test-starter.sh kind` (v1→v2), [`internal/cluster/{release,schema}_test.go`](../../internal/cluster/) | `rolling` and `mixed` run nightly/`full-ci` only (not default PRs) and pin `OPEN_FRESH=0`, `LEASE_BOUNDED_READS=0`, `EVICTION_POLICY=static`. |
| **Embedded Go library vs. standalone server** | Root module vs. `examples/cmd/godo` | [`godo_test.go`](../../godo_test.go), [`config_test.go`](../../config_test.go), [`scripts/verify.sh`](../../scripts/verify.sh), `ci.yml` `library` job (min + latest Go), `./scripts/test-consumer.sh`, `./scripts/test-starter.sh module` | `package` (`test-consumer.sh`, `test-starter.sh module`) runs nightly/manual/release only, not per-PR. |
| **Object-storage backends (`r2://`, `s3://`, `az://`)** | Emulators (Miniflare, S3Mock, Azurite) | `./scripts/test-r2.sh`, `./scripts/test-integration.sh`, [`internal/store/{r2,s3store,s3api,azblob,factory}/*_test.go`](../../internal/store/), Compose suites | Emulators only in CI (no real R2/S3/Azure/Entra ID). All `kind` multi-replica suites run against Miniflare R2 only (never Azurite or S3Mock). |
| **Volatile local mode (`-local`, `actor.NewVolatile`)** | Local dev only | [`internal/config/runtime_test.go`](../../internal/config/runtime_test.go) (`TestRejectDurableEnv`), [`godo_test.go`](../../godo_test.go), [`examples/cmd/godo/server_test.go`](../../examples/cmd/godo/server_test.go), `./scripts/test-consumer.sh` | Weaker than durable mode by design: no object storage, leases, or failover. |

### 2.3 Distributed Failure Scenarios

| Failure Scenario | What Is Injected & Asserted | Suites & Tests |
| --- | --- | --- |
| **Hard `SIGKILL` / forced pod replacement** | `ctr tasks kill` (exit 137) & `kubectl delete pod --force --grace-period=0`, including mid-committed-CAS barrier; verifies full-TTL quiet window (`>= 15s`), stale cache wipe, epoch advance, zero lost acks, exact replay, and Porcupine linearizability. | `kind`: `single`, `multi`, `failover`, `chat`, `editor`, `agents`, `soak`, `fleet`; Go: `durable/hpa_simulation_test.go` (`S6`), `godotest/durable_test.go` (`TestDurableRecoveryAfterKill`), `integration/azblob_test.go` (`crash_recovery`) |
| **Graceful `SIGTERM`, cordon, drain & handoff** | `kubectl delete pod` / `kubectl rollout restart` / `App.Shutdown`; verifies `/ready` 503, cold-placement cordon while warm serves, staggered stream close (`1012`/`Unavailable`), 2-phase 32-wide parallel `DrainErr` + hottest-first warm `Handoff`, zero client retries on rolling upgrades. | `kind`: `multi` (`drain`, `stream_drain`), `mixed`, `rolling`, `failover` (`S1`, `S2`), `starter`; Go: `durable/hpa_simulation_test.go` (`S4`, `S5`), `cluster_test.go`, `internal/cluster/{handoff,placement,release}_test.go`, `godo_test.go` |
| **Frozen node / scheduler pause / lease loss** | `docker pause` on kind worker node (`multi.py:loss(worker=True)`) verifies peer takeover while victim is frozen and victim self-fence exit `1` on unpause; `SIGSTOP` watchdog tests; virtual-time paused renewal tests. | `kind`: `multi` (`loss(worker=True)`); Go: `watchdog_test.go`, `durable/lease_test.go`, `durable/routed_simulation_test.go`, `godotest/durable_test.go` (`TestDurableFencing`), `cluster_test.go` |
| **Lost storage reply / held committed manifest PUT** | Miniflare `/arm` barrier holds committed `If-Match` `leader.json` 200 until `SIGKILL`; `faultStore` injects 4% lost-reply + 4% post-apply 503; `PutIfSettled` reconciles or reports unknown; retries replay exact response. | `kind`: `single`, `editor`, `agents`; Go: `internal/store/store_test.go`, `durable/recovery_test.go`, `durable/review_test.go`, `durable/routed_simulation_test.go`, `godotest/godotest_test.go`; Node: `examples/inventory-upstream/server.test.ts` |
| **Storage 503 / 429 throttling, brownouts & blackouts** | Signed `/block-GET`, `/block-PUT`, `/block-room` 503s; S3/Azure `429`/`503` backoff tests; `netem.mjs` 8% 503 + 5% drop-after-apply brownout and 4s / 18s full blackouts. | `kind`: `multi` (`bucket`, `stream_drain`); Go: `internal/store/s3api/client_test.go`, `internal/store/azblob/azblob_test.go`, `durable/history_test.go`, `durable/routed_simulation_test.go`; Bench (manual): `--modes resilience` (`brownout_chaos`, `outage_blackout`) |
| **Proxy crash vs. owner crash (with active streams)** | `SIGKILL` non-owner proxy disconnects only proxied streams without changing owner/epoch; `SIGKILL` owner drops all streams, fails over after TTL, clients reconnect & replay from cursor. | `kind`: `multi` (`streams`, `soak`), `failover`, `chat`, `editor`, `fleet`; Go: `internal/cluster/stream_test.go` |
| **Mid-restore crash / cancellation** | `/arm-restore` holds snapshot `.ltx` GET after 1 byte, then `SIGKILL`s claiming pod; successor claims `epoch+1`, restores cleanly, replays keys, and matches `doctl export` byte-for-byte. | `kind`: `multi` (`mid_restore`); Go: `durable/recovery_test.go`, `internal/ltxlog/restore_test.go` |
| **Concurrent conditional-create claim race** | Miniflare barrier holds two pods' `If-None-Match` PUTs on an absent actor so both race CAS; exactly one wins and the other receives `ActorMoved`. | `kind`: `multi` & `mixed` (`contention`); Go: `internal/store/store_test.go`, `durable/claim_test.go` |
| **Slow stream clients & resource exhaustion** | Slow gRPC reader (`65535` window) disconnected `< 32` frames without affecting fast streams; 96-actor / 192-actor cold waves trigger `429` shedding and disk reclamation; 92% RAM / FD / open-DB / `DiskHigh` / 1 GiB 507 tests. | `kind`: `single` (`churn`), `multi` (`streams`), `fleet` (cold waves); Go: `actor/{stream,cache,eviction,pressure,full}_test.go`, `internal/eviction/sim_test.go`, `client/stream_test.go` |
| **Deleted alarm hint & migration failures** | `/drop-hint` deletes R2 hint + kills owner → `RepairAlarms` recovers and fires autonomously; failing migrations return `500` without evicting actor or breaking replay/alarms. | `kind`: `multi` (`alarms`), `agents` (autonomous handoff); Go: `durable/alarm_test.go`, `durable/routed_simulation_test.go`, `actor/manager_test.go`, `godotest/godotest_test.go` |

---

## 3. Go Unit, Simulation, Fuzz, Integration & Packaging Suites

### 3.1 Core Storage, Durability & Linearizability Packages

| Package | Test Files | Scope, Fault Models & Key Conditions | Rerun Command |
| --- | --- | --- | --- |
| **`durable`** (24 test files: 96 tests, 4 benches, 1 example) | [`routed_simulation_test.go`](../../durable/routed_simulation_test.go), [`simulation_test.go`](../../durable/simulation_test.go), [`hpa_simulation_test.go`](../../durable/hpa_simulation_test.go), [`dst_test.go`](../../durable/dst_test.go), [`lease_test.go`](../../durable/lease_test.go), [`claim_test.go`](../../durable/claim_test.go), [`recovery_test.go`](../../durable/recovery_test.go), [`compact_test.go`](../../durable/compact_test.go), [`confirmation_test.go`](../../durable/confirmation_test.go), [`export_test.go`](../../durable/export_test.go), [`history_test.go`](../../durable/history_test.go), [`journal_test.go`](../../durable/journal_test.go), [`publish_test.go`](../../durable/publish_test.go), [`alarm_test.go`](../../durable/alarm_test.go), [`schema_guard_test.go`](../../durable/schema_guard_test.go), [`schema_test.go`](../../durable/schema_test.go), [`format_test.go`](../../durable/format_test.go), [`restore_budget_test.go`](../../durable/restore_budget_test.go), [`vacuum_test.go`](../../durable/vacuum_test.go), [`review_test.go`](../../durable/review_test.go), [`config_test.go`](../../durable/config_test.go), [`store_config_test.go`](../../durable/store_config_test.go) | **`TestDistributedSimulation`**: 50 seeds (5 in `-short`), `synctest`, 3 pods (schemas 2/1/1), 8 actors, 1,000 steps, 16% storage PUT faults (8% fail-before, 4% lost-reply, 4% post-apply 503), `±48h` listing skew, 15% RPC faults (5% drop, 5% late, 5% lost reply), 400 alarms + 50% deleted hints, concurrent failover overlap + Porcupine linearizability.<br>**`TestHPASimulation`**: `synctest`, `S1–S6` (scale-up `2→5`/`3→6`, `static` vs `adaptive` idle evict, staggered/simultaneous `5→3`/`6→3` drain, 48-actor HoL release ordering, abrupt `SIGKILL`).<br>**`TestJournalV2DeterministicSimulation`**: 4 seeds × 60 steps, 25% PUT faults.<br>**Unit suites**: `synctest` exact lease fences (15/18/20/60s), compaction boundaries (512 deltas / 240 MiB), 7-day retention GC & 5-failure circuit breaker, PITR `--at-time` skew proofs, v2 manifest golden/boundaries/anti-thrash, 12 alarm tests (retries/legacy shard backoff/repair), 8 schema-guard tests, vacuum restore. *(Note: `TestSignedR2` skips unless run via `./scripts/test-r2.sh`.)* | `CGO_ENABLED=1 go test -race ./durable`<br>Focused DST: `CGO_ENABLED=1 go test -race -v ./durable -run TestDistributedSimulation`<br>Focused HPA: `CGO_ENABLED=1 go test -race -v ./durable -run TestHPASimulation` |
| **`internal/store/...`** (11 test files: 34 tests, 2 fuzz, 1 bench) | [`store_test.go`](../../internal/store/store_test.go), [`keys_test.go`](../../internal/store/keys_test.go), [`keys_fuzz_test.go`](../../internal/store/keys_fuzz_test.go), [`instrument_test.go`](../../internal/store/instrument_test.go), [`s3api/client_test.go`](../../internal/store/s3api/client_test.go), [`r2/r2_test.go`](../../internal/store/r2/r2_test.go), [`s3store/s3_test.go`](../../internal/store/s3store/s3_test.go), [`azblob/azblob_test.go`](../../internal/store/azblob/azblob_test.go), [`azblob/token_test.go`](../../internal/store/azblob/token_test.go), [`factory/factory_test.go`](../../internal/store/factory/factory_test.go), [`storetest/memory_test.go`](../../internal/store/storetest/memory_test.go) | Conditional CAS semantics, `Probe` steps 1–10 & ABA/ETag rejection, `PutIfSettled` reconciliation & backoff (`synctest`), key ordering/encoding/1024B cap/delete allowlist, S3/R2/Azure error & throttling semantics (`synctest`), Azure SharedKey HMAC-SHA256 & Entra token singleflight/refresh/panic hardening, 32-bit (`GOARCH=386`) atomic alignment check in `verify.sh`. | `CGO_ENABLED=1 go test -race ./internal/store/...`<br>32-bit check: `CGO_ENABLED=0 GOOS=linux GOARCH=386 go test -count=1 ./internal/store` |
| **`internal/ltxlog`** (3 test files: 7 tests, 1 bench) | [`compact_test.go`](../../internal/ltxlog/compact_test.go), [`restore_test.go`](../../internal/ltxlog/restore_test.go), [`tracker_test.go`](../../internal/ltxlog/tracker_test.go) | Byte-for-byte parity of pooled encoder & `Compact` with upstream `superfly/ltx` (including shrink & 512-page streaming fallback), 12 corrupt/divergent history rejections, damaged header/block/page-order rejection, concurrent pool race test. | `CGO_ENABLED=1 go test -race ./internal/ltxlog` |
| **`internal/sqlite`** (2 test files: 12 tests, 1 bench) | [`db_test.go`](../../internal/sqlite/db_test.go), [`wal_test.go`](../../internal/sqlite/wal_test.go) | SQLite WAL PRAGMAs, authorizer & commit-hook boundaries, `ALTER TABLE ADD COLUMN CHECK`, `ErrFull` recovery without poisoning DB, 2 MiB growth reserve renewal, WAL checkpoint & salt rollover, incremental vacuum, stale cache rejection, pure-Go WAL/SHM bit-flip corruption tests. | `CGO_ENABLED=1 go test -race ./internal/sqlite` |
| **`internal/testutil/linearizability`** (1 test file: 5 tests) | [`linearizability_test.go`](../../internal/testutil/linearizability/linearizability_test.go) | 8 valid + 8 violating counter histories (stale reads, split-brain, double-apply, lost acks), Porcupine HTML timeline output on violation, undecided timeout fails closed, logical clock `Recorder`, HTTP/error outcome mapping. | `CGO_ENABLED=1 go test -race ./internal/testutil/linearizability` |
| **`cmd/doctl`** (1 test file: 2 tests) | [`main_test.go`](../../cmd/doctl/main_test.go) | CLI flag validation (`--at-txid`, `--at-time`, `-o`, mutual exclusion) and v1 manifest rejection without creating output files. | `CGO_ENABLED=1 go test -race ./cmd/doctl` |

### 3.2 Actor Runtime, Eviction, Cluster, Root, Client & Harness Packages

| Package | Test Files | Scope, Fault Models & Key Conditions | Rerun Command |
| --- | --- | --- | --- |
| **`actor`** (12 test files: 66 tests, 1 bench, 2 fuzz) | [`manager_test.go`](../../actor/manager_test.go), [`cache_test.go`](../../actor/cache_test.go), [`eviction_test.go`](../../actor/eviction_test.go), [`pressure_test.go`](../../actor/pressure_test.go), [`full_test.go`](../../actor/full_test.go), [`size_test.go`](../../actor/size_test.go), [`vacuum_test.go`](../../actor/vacuum_test.go), [`writebehind_test.go`](../../actor/writebehind_test.go), [`stream_test.go`](../../actor/stream_test.go), [`auth_test.go`](../../actor/auth_test.go), [`review_test.go`](../../actor/review_test.go), [`fuzz_test.go`](../../actor/fuzz_test.go) | Singleflight activation, 24-way concurrent idempotency & conflict, output gate & `MaxPendingAge`, `Turn.Abort`/panic rollback, `AfterCommit` pinning & lease fence, lazy migrations & read preview, `LeaseBoundedReads` (`ValidateLocal` 0-RTT & `RequireDurable` fallback), write-behind provisional + `DrainErr` + early-flush, all eviction policies (`adaptive` default, dimension routing, hysteresis, 2-stage restore reservation), 507 `ErrStorageFull`, large-DB gauges, vacuum piggyback, stream publication gate / slow-client eviction / hibernation / ephemeral broadcasts / auth error masking. | `CGO_ENABLED=1 go test -race ./actor` |
| **`internal/eviction`** (4 test files: 5 tests) | [`sim_test.go`](../../internal/eviction/sim_test.go), [`sim_scenarios_test.go`](../../internal/eviction/sim_scenarios_test.go), [`pressure_test.go`](../../internal/eviction/pressure_test.go), [`static_test.go`](../../internal/eviction/static_test.go) | 8-policy × 8-scenario discrete-event trace simulation (`S1–S8`: Zipf+scan, phase shift, heterogeneous size, timer cliff, 92% RAM spike, cyclic loop, webhook storm, write-heavy dirty+pinned); enforces capacity & dirty/pinned invariants and R2 cost reduction (`cost_wtinylfu` ≥28% & `cost_s3fifo` ≥26% below `static`). Downsampled stride 4 by default (and skips S2/S5/S7 + cost check in `-short`); set `EVICTION_SIM_FULL=1` for full 299,094-req run. | `CGO_ENABLED=1 go test -race ./internal/eviction`<br>Full matrix: `EVICTION_SIM_FULL=1 CGO_ENABLED=1 go test -race -v ./internal/eviction -run TestEvictionSimulationMatrix` |
| **`internal/cluster`** (8 test files: 22 tests) | [`router_test.go`](../../internal/cluster/router_test.go), [`placement_test.go`](../../internal/cluster/placement_test.go), [`handoff_test.go`](../../internal/cluster/handoff_test.go), [`release_test.go`](../../internal/cluster/release_test.go), [`schema_test.go`](../../internal/cluster/schema_test.go), [`stream_test.go`](../../internal/cluster/stream_test.go), [`alarm_test.go`](../../internal/cluster/alarm_test.go), [`review_test.go`](../../internal/cluster/review_test.go) | Rendezvous & `STICKY_LOCAL_PLACEMENT` placement, cordon vs warm routing, saturation spillover (`x-node-saturated`), singleflight owner lookup cancellation/panic isolation, 5 MiB wire limits, departed peer route invalidation, 4-shard stream pools & detached bounds, proxy stream handshake timeout, semver & per-namespace schema routing/rollback handoff, warm restore outliving handoff deadline, alarm shard reassignment. | `CGO_ENABLED=1 go test -race ./internal/cluster` |
| **Root (`godo`)** (7 test files: 39 tests, 2 examples) | [`godo_test.go`](../../godo_test.go), [`cluster_test.go`](../../cluster_test.go), [`config_test.go`](../../config_test.go), [`transport_test.go`](../../transport_test.go), [`watchdog_test.go`](../../watchdog_test.go), [`example_test.go`](../../example_test.go), [`example_transports_test.go`](../../example_transports_test.go) | `godo.App` lifecycle, partial startup cleanup, shutdown timeout & write-behind drain, 3-replica custom-namespace mTLS cluster over fake Azure Blob, graceful drain & survivor takeover, `OnLeaseLoss` without exit, schema conflict startup refusal, 5-mode `SIGSTOP`/stalled lease watchdog, full auth & `ClientTLS` mTLS matrix across HTTP/gRPC/WS, dual-runtime Prometheus/OTel isolation, external Go module consumer test. | `CGO_ENABLED=1 go test -race .` |
| **`client`** (3 test files: 16 tests, 4 examples) | [`client_test.go`](../../client/client_test.go), [`stream_test.go`](../../client/stream_test.go), [`example_test.go`](../../client/example_test.go) | CGO-free HTTP/WS client; retry byte/header/key preservation, unknown-outcome latch across drop→429/409, disabled `net/http` transparent retries, RFC 3986 `x-actor-key` encoding, cursor ack/resume/gap/generation-change, 1024-event / 256 KiB bounded buffer. | `CGO_ENABLED=0 GOWORK=off go test -count=1 ./client/...` |
| **`godotest`** (2 test files: 13 tests) | [`godotest_test.go`](../../godotest/godotest_test.go), [`durable_test.go`](../../godotest/durable_test.go) | In-memory harness (turns, rollback, `synctest` alarms, migration/507 alarm retries, streams, lost reply, cancel) + durable S3 `Bucket` (drain+upgrade, child-process `SIGKILL` crash recovery, network partition fencing, `RunAlarms`; kill/fencing skip in `-short`). | `CGO_ENABLED=1 go test -race ./godotest` |
| **`internal/config` & `internal/telemetry`** (5 test files: 8 tests, 1 fuzz) | [`config_test.go`](../../internal/config/config_test.go), [`runtime_test.go`](../../internal/config/runtime_test.go), [`catalog_test.go`](../../internal/config/catalog_test.go), [`config_fuzz_test.go`](../../internal/config/config_fuzz_test.go), [`telemetry_test.go`](../../internal/telemetry/telemetry_test.go) | Env catalog completeness, bucket URL parsing, all 3 provider configs, `-local` durable-env rejection, OTel gRPC propagation & Prometheus export without leaking error text. | `CGO_ENABLED=1 go test -race ./internal/config ./internal/telemetry` |

### 3.3 Provider Emulators, Examples, Node & Packaging Suites

| Suite | Files / Script | What Is Tested & Conditions | Rerun Command |
| --- | --- | --- | --- |
| **Signed local Miniflare R2** | [`scripts/test-r2.sh`](../../scripts/test-r2.sh), [`examples/cmd/godo/r2_test.go`](../../examples/cmd/godo/r2_test.go), [`durable/compact_test.go`](../../durable/compact_test.go) (`TestSignedR2`) | Temporary Miniflare R2 (`proof-bucket`, SigV4): rejects invalid signature, Unicode/slash actor IDs, restart/replay, `RunAlarms`, WS replay, `DeleteAll` + `ErrFenced`, compaction + PITR `--at-txid`/`--at-time`, retention `collect` physical deletion, `durable.Export`. | `./scripts/test-r2.sh` |
| **Testcontainers S3Mock (R2 & S3)** | [`scripts/test-integration.sh`](../../scripts/test-integration.sh), [`integration/r2_test.go`](../../integration/r2_test.go) | `adobe/s3mock:5.2.3`: tests both `R2Config` and `S3Config` across **both** `journal` (inline, `OpenFresh=true`, `LeaseBoundedReads=true`) and `external-deltas` (`DisableInline=true`) — bucket key layout, cold reopen, alarms, WS replay, `durable.Export`, `DeleteAll`. | `./scripts/test-integration.sh` (or `go -C integration test -tags=integration -v -run TestS3DurableIntegration .`) |
| **Testcontainers Azurite (Azure Blob)** | [`scripts/test-integration.sh`](../../scripts/test-integration.sh), [`integration/azblob_test.go`](../../integration/azblob_test.go) | `azurite:3.35.0`: `azblob` contract (CAS, `List`/`Walk`/`ErrStopWalk`, `DeleteImmutable` allowlist, container==account), full `durable` suite (`journal` + `external-deltas`), and `crash_recovery` (unreleased lease → first observation fails → full 15s TTL takeover → exact replay + export). | `go -C integration test -tags=integration -v -run TestAzureDurableIntegration .` |
| **Examples Go tests** | [`examples/`](../../examples/) (`inventory`, `editor`, `agents`, `chat/sim`, `cmd/godo`, `starter/template`) | Inventory contract + HTTP/gRPC/client fault fixtures + provisional headers; Folio editor UTF-16 merge/conflict; ACP session takeover/stdio process reaping; `TestLiveMultiPodChatCluster` (3-pod in-process mTLS chat under overload & S3 latency); bundled server HTTP/gRPC/OTLP/drain; starter config/upstream tests. | `CGO_ENABLED=1 go -C examples test -race ./...` |
| **Node contract, upstream & `netem` tests** | [`examples/inventory/contract/contract.test.mjs`](../../examples/inventory/contract/contract.test.mjs), [`examples/inventory-upstream/server.test.ts`](../../examples/inventory-upstream/server.test.ts), [`examples/chat-upstream/server.test.ts`](../../examples/chat-upstream/server.test.ts), [`scripts/r2/netem.test.mjs`](../../scripts/r2/netem.test.mjs) | Real Go `inventory` + `testbucket` fault proxy: lost committed reply + upstream SIGKILL recovered by 2nd upstream, backend restart + SSE cursor resume, auth/tenant isolation, contract JSON schema validation, chat WS retry/close codes, `netem` PRNG/log-normal/manifest framing tests. | `node --test examples/chat-upstream/server.test.ts examples/inventory/contract/contract.test.mjs examples/inventory-upstream/server.test.ts scripts/r2/netem.test.mjs` |
| **Standalone consumer & Compose packaging** | [`scripts/test-consumer.sh`](../../scripts/test-consumer.sh), [`scripts/test-inventory-compose.sh`](../../scripts/test-inventory-compose.sh), [`scripts/test-starter.sh`](../../scripts/test-starter.sh) | Builds `examples/inventory` and copied `starter` template outside repo (`GOWORK=off`) against min Go floor; enforces zero leaked dev/nested deps and CGO requirement; applies `add-operation.patch`; tests Compose container recreation on S3Mock + unpublished backend ports + `doctl export`. | `./scripts/test-consumer.sh`<br>`./scripts/test-inventory-compose.sh`<br>`./scripts/test-starter.sh module`<br>`./scripts/test-starter.sh compose` |

### 3.4 Fuzz Targets

CI executes only the checked-in seed corpora during `go test`. Run active
fuzzing locally before storage/protocol/config changes:

```sh
CGO_ENABLED=1 go test -fuzz=FuzzParseBucket -fuzztime=30s ./internal/config
CGO_ENABLED=1 go test -fuzz=FuzzParseDataKey -fuzztime=30s ./internal/store
CGO_ENABLED=1 go test -fuzz=FuzzParseHint -fuzztime=30s ./internal/store
CGO_ENABLED=1 go test -fuzz=FuzzCursorApply -fuzztime=30s ./actor
CGO_ENABLED=1 go test -fuzz=FuzzStreamFrameJSON -fuzztime=30s ./actor
```

---

## 4. Kubernetes (`kind`) Distributed, Failure & Soak Suites

Entrypoint: [`scripts/test-kind.sh`](../../scripts/test-kind.sh). Builds fresh
`godo` and Miniflare R2 (`scripts/r2`) images, boots a disposable `kind` cluster
(`kind v0.33.0`, `kindest/node:v1.37.0`) with signed HTTPS Miniflare R2 +
barrier proxy (`scripts/r2/barrier.mjs`), runs the mode driver, and deletes the
cluster and images on exit.

### 4.1 Shipping Defaults vs. `kind` Mode Environment Overrides

Every `test-kind.sh` mode except `starter` applies
[`scripts/kind/single.yaml`](../../scripts/kind/single.yaml), which overrides
`ALARMS_ENABLED=1` (default `0`), `ALARM_REPAIR_INTERVAL_S=60` (default `3600`),
and `LEASE_TTL_S=15` (default `20`). Mode-specific overrides in
[`scripts/test-kind.sh`](../../scripts/test-kind.sh#L174-L196) further adjust
runtime settings:

| Mode | Topology | `OPEN_FRESH` | `LEASE_BOUNDED_READS` | `EVICTION_POLICY` | `IDLE_DB_CLOSE_DELAY_S` | `COMPACTION_MIN_OBJECTS` | Why Overridden |
| --- | --- | :---: | :---: | :---: | :---: | :---: | --- |
| *(Shipping server default)* | — | `1` | `1` | `adaptive` | `15` | `32` *(unset)* | Production defaults (`internal/config/`) |
| `starter` | 1 then 3 servers + 2 upstreams | `1` | `1` | `adaptive` | `15` | `32` | **Pure shipping defaults** (`LEASE_TTL_S=20`, `ALARMS_ENABLED=0`) |
| `failover`, `chat`, `editor`, `agents` | 3 workers (`deploy/multi.yaml`) | `1` | `1` | `adaptive` | **`120`** | `32` | Shipping actor/read/eviction stack; the `120` has no effect here because `adaptive` closes idle DBs only after 10 minutes or under resource pressure |
| `single` | 1 control-plane (`deploy/single.yaml`) | `1` | `1` | **`static`** | **`5`** | `32` | Deterministic 96-actor `429` backpressure & 25s idle sweep to `0` DBs |
| `multi` | 3 workers (`deploy/multi.yaml`) | **`0`** | **`0`** | **`static`** | **`120`** | **`1`** | `OPEN_FRESH=0` for `TXID = count+1` exports; `LEASE_BOUNDED_READS=0` so `/block-GET` fails warm reads; `COMPACTION_MIN_OBJECTS=1` forces compaction |
| `mixed` | 2 stable + 1 canary (`COUNTER_SCHEMA=2`) | **`0`** | **`0`** | **`static`** | **`120`** | `32` | Shares `multi.py` `/block-GET` & export harness |
| `rolling` | 3 workers (`ad720a5` ↔ `HEAD`) | **`0`** | **`0`** | **`static`** | **`120`** | **`1`** | Forces compacted snapshots + `.seg` tails on both releases |
| `soak` | 3 workers (`deploy/multi.yaml`) | **`0`** | **`0`** | **`static`** | **`120`** | `32` | Uses `multi.py` `export_room` TXID assertions |
| `fleet` | 3 workers (`cpu: 1` limit, `hostPort` 8080/9090) + Miniflare (`cpu: 2`) | **`0`** | **`0`** | **`static`** | **`5`** | `32` | Needs 5s close / 10s evict for rotating 32-actor cold waves & `429` backpressure |

### 4.2 Mode-by-Mode Scenario, Fault & Assertion Catalog

| Mode | Driver | Failure Scenarios & Conditions | Assertions & Verifications | Timeout / Knobs / Command |
| --- | --- | --- | --- | --- |
| **`single`** | [`single.py`](../../scripts/kind/single.py) | 32 HTTP threads × 10,000 keyed increments on `counter/hot`; holds committed manifest PUT behind `/arm` barrier at 2,000 acks → `SIGKILL` (exit 137) and at 6,000 acks → forced pod delete; 96-actor cold `churn()`. | CAS disconnect `< 8s` & matching client disconnect; `/data/godo-cache/stale` wiped; bijective 1..10,000 ledger; cold `get == 10000` **before** replaying all 10,000 keys; `429` backpressure & idle sweep to 0 open DBs. | `720s`<br>`./scripts/test-kind.sh single` |
| **`multi`** | [`multi.py`](../../scripts/kind/multi.py) | Peer mTLS negative check; `WrongNode`/`ActorMoved` direct peer probes; conditional-create race barrier; `/block-GET` & `/block-PUT` 503s; DNS gRPC `round_robin` (`balance`) + exact 5 TCP sockets/proxy; owner `SIGKILL`; **`docker pause`** worker container (freeze/self-fence); **`mid_restore` `SIGKILL`** holding snapshot GET at 1 byte; slow gRPC reader eviction; proxy vs owner `SIGKILL` with 4 WS/gRPC streams + compaction; graceful drain with 10 warm handoffs & staggered stream close + `/block-room` PUT 503; peer alarm retry + `/drop-hint` + owner `SIGKILL` → autonomous `RepairAlarms`. | Exact quiet window `>= 15s` on crash/pause; victim exits `137` (`SIGKILL`) or `1` (`docker pause`); `doctl export` (latest & `--at-txid 3`) byte-verified; exact ledger & key replays; **Porcupine linearizability (`checkhistory`)**. | `720s`<br>`./scripts/test-kind.sh multi` |
| **`mixed`** | [`multi.py`](../../scripts/kind/multi.py) (`KIND_MODE=mixed`) | 2 stable (`COUNTER_SCHEMA=1`) + 1 canary (`COUNTER_SCHEMA=2`); runs `contention`, `bucket`, `drain` (warm handoff to schema-2 canary preserving schema 1 on read), rolling `COUNTER_SCHEMA` `1→2→1` under continuous writes, scaling canary `1→0→1` (v1 rejects released v2 actor with `ActorMoved`). | Schema-aware routing, zero lost writes, exact ledger + replays, **Porcupine linearizability**. | `720s`<br>`./scripts/test-kind.sh mixed` |
| **`rolling`** | [`rolling.py`](../../scripts/kind/rolling.py) | Rolls 3 pods forward `ad720a5` (`v2`) → `HEAD` (`v3`) and back `HEAD` → `ad720a5` at `COUNTER_SCHEMA=1` with **zero client retries** (`once()`), while leaving idle compacted+`.seg` actors behind for the incoming build. | Zero HTTP errors (`latency <= 10s`), traffic gap `< 0.8s`, `>= 60` writes & `>= 60` reads during replacement, **Porcupine linearizability**, `doctl export` byte-exact `_do_requests` verification, full key replay. | `720s` (needs git commit `ad720a5`)<br>`./scripts/test-kind.sh rolling` |
| **`failover`** | [`failover.py`](../../scripts/kind/failover.py) | Concurrent LB + dedicated non-owner proxy traffic (32 threads in S1/S3, 24 in S2, 50ms interval, same-key retry up to 75s) across: `S1` clean pod delete, `S2` `kubectl rollout restart`, `S3` owner `SIGKILL`. Shipping defaults (`adaptive`, `OPEN_FRESH=1`, `LEASE_BOUNDED_READS=1`). | `0` unrecovered writes, exact-once (`final == committed == unique`), `0` per-reader monotonic regressions, sampled key replays, `epoch >= 4`, **Porcupine linearizability** across all attempts. | `720s`; `FAILOVER_*`, `FAILOVER_RESULTS=<json>`<br>`./scripts/test-kind.sh failover` |
| **`chat`** | [`chat.py`](../../scripts/kind/chat.py) | Playwright desktop + mobile browsers on Beacon `/chat/`: WS drop-result retry, room isolation/XSS escaping, `SIGKILL` proxy (rebind without reload, same epoch) & `SIGKILL` owner (both browsers converge on new owner). Shipping defaults. | Exact message order & replay across WS disconnects and reloads. | `720s` (Playwright + `CHROME`)<br>`./scripts/test-kind.sh chat` |
| **`editor`** | [`editor.py`](../../scripts/kind/editor.py) | Playwright on Folio `/editor/`: UTF-16 anchor affinity, aborted `/apply` idempotent retry, stale agent refusal, concurrent human merge, held `/arm` barrier on agent `/apply` + owner `SIGKILL` via 2 non-owner proxies, scale `godo` `3→0→3` cold recovery. Shipping defaults. | Both proxies converge to rev 4; cold read, all 4 exact idempotency receipts, and cold WS replay match. | `720s` (Playwright + `CHROME`)<br>`./scripts/test-kind.sh editor` |
| **`agents`** | [`agents.py`](../../scripts/kind/agents.py) | Two ACP sessions on different workers; holds recipient manifest PUT via `/arm/<b>`, kills sender owner + ACP client → proves autonomous alarm handoff completion; kills client mid-`/wait` + scales `godo` `3→0→3`; stdio child-process reaping & MCP secret isolation. Shipping defaults. | Exact transcripts on both sessions, `[Interrupted.]` on cold replay, all uncooperative children reaped `< 5s`. | `720s`<br>`./scripts/test-kind.sh agents` |
| **`starter`** | [`test-starter.sh`](../../scripts/test-starter.sh) (`kind`) | Copies starter from `docs/guides/starter.md`, deploys `single` (pod delete recovery + `NetworkPolicy` probe), then `multi` (3 servers + 2 upstreams), runs continuous keyed writes across server & upstream `v1→v2` rolling upgrade (`add-operation.patch` + `/reset`). **Pure shipping defaults.** | Exact write count + `/reset` replay across the rolling schema/code upgrade. Failed writes are retried with the same key; the retry count is printed, not asserted, so this does not prove zero downtime. | `./scripts/test-kind.sh starter` |
| **`soak`** | [`multi.py`](../../scripts/kind/multi.py) (`KIND_MODE=soak`) | 1 chatroom across 3 pods (HTTP writer, direct gRPC reader, proxied WS reader), 64B messages every `SOAK_INTERVAL_MS`, alternating proxy/owner `SIGKILL` every `min(seconds/5, 3600)`. | `< 1.5 GiB` RSS, `< 4,096` FDs, `< 9 GiB` `/data`, `>= 40%` nominal throughput, exact `doctl export`. | `SOAK_SECONDS` (`60..86400`, default `90`), `SOAK_INTERVAL_MS` (`50..10000`)<br>`./scripts/test-kind.sh soak` |
| **`fleet`** | [`fleet.py`](../../scripts/kind/fleet.py) | 192 counters + 1 chatroom on 3 `1 CPU` pods (`hostPort`) + `2 CPU` Miniflare: 4 Hz skewed steady lane (31 actors), 5 rotating 32-actor cold waves (24-thread barrier), 5s chat lane + periodic proxy/owner `SIGKILL` with sentinel actor on victim. | `>= 90%` steady lane, `429` backpressure & disk shrink on waves, recovery `<= 80s`, all 192 counters cold-verified + `doctl export`, `< 1.5 GiB` RSS / `< 4,096` FDs / `< 9 GiB` `/data` / `< 32 GiB` Miniflare (24h projection checked at `>= 1800s`). | `SOAK_SECONDS` (`300\|1800\|86400`), `SOAK_ARTIFACTS=<dir>`<br>`./scripts/test-kind.sh fleet` |

**Kind helper unit tests (offline, run in CI `ci.yml` `test`):**

```sh
python3 -I -B scripts/kind/test_soak.py
python3 -I -B scripts/kind/test_rolling.py
python3 -I -B scripts/kind/test_failover.py
CGO_ENABLED=1 go test -race ./scripts/kind/checkhistory
```

---

## 5. Benchmarks, Cloud-Latency Chaos & Sizing Matrix

### 5.1 Parameterized `kind` + Miniflare Cost, Latency & Chaos Suite (`scripts/bench/`)

Orchestrated by [`scripts/run-validation.sh`](../../scripts/run-validation.sh) →
[`scripts/test-kind-bench.sh`](../../scripts/test-kind-bench.sh) →
[`scripts/bench/runner.py`](../../scripts/bench/runner.py), configured in
[`scripts/bench/config.json`](../../scripts/bench/config.json), and compared
against [`scripts/bench/baseline.json`](../../scripts/bench/baseline.json) via
[`scripts/bench/compare.py`](../../scripts/bench/compare.py).

- **Storage backend:** In-cluster signed Miniflare R2 (`~180–220 PUT/s` single-threaded ceiling) + [`scripts/r2/netem.mjs`](../../scripts/r2/netem.mjs) seeded Mulberry32 log-normal delay/fault proxy.
- **Important config notes:** All 8 modes in `config.json` currently pin `EVICTION_POLICY=static`, `ALARM_SHARDS=1`, and inherit `ALARMS_ENABLED=1`, `LEASE_TTL_S=15`, `IDLE_DB_CLOSE_DELAY_S=5` from `scripts/kind/single.yaml` / `test-kind-bench.sh`. The `stress*` modes also set `MAX_ACTORS_PER_POD=16384`, `ACTOR_GROWTH_RESERVE_MIB=2`, `ACTOR_RESTORE_RESERVE_MIB=16`.

| Mode | Key Overrides (beyond `JOURNAL_INLINE=1`, `OPEN_FRESH=1`, `LEASE_BOUNDED_READS=1`, `EVICTION_POLICY=static`) | Scenarios | What It Measures & Verifies |
| --- | --- | --- | --- |
| `optimized` | `GROUP_COMMIT_WINDOW_MS=0` | `warm_single` (40 serial writes), `warm_reads` (40 reads), `cold_open_fresh` (cold read + 1st write), `restore_and_pitr` (100 writes + `doctl export` latest/`--at-txid 50`/`--at-time`), `idle_fleet` (15s), `docker_stats` | Latency `p50/p95/p99`, `PUT/GET/LIST` per op & `by_purpose`, projected R2/S3/Azure `$/1M`, idle goroutines/FDs/clock skew, `PRAGMA integrity_check`. *(Caveat: default `restore_evict_sleep_s=7.0` is `< 10s` static `IdleEvict`, measuring a WarmDormant reopen rather than a cold restore.)* |
| `optimized_batched` | `GROUP_COMMIT_WINDOW_MS=10` | `hot_batch` (8 workers × 20 ops), `pprof` (8s CPU/heap/goroutine on pod 0) | Group-commit batch size (`avg_journal_group_size`), `PUT/op` reduction, live `pprof` top-12. |
| `write_behind` | `WRITE_BEHIND_WINDOWS={"counter":"2s"}`, `GROUP_COMMIT_WINDOW_MS=10` | `write_behind` (20 provisional writes + `rollout restart` on 11 ops + force-delete pod on 7 ops), `docker_stats` | Provisional reply rate/latency, buffered store delta, `SIGTERM` drain persistence. *(Caveat: `SIGKILL` targets `list_pods()[0]` without verifying actor ownership.)* |
| `resilience` | `GROUP_COMMIT_WINDOW_MS=10` | `brownout_chaos` (24 ops × 4 workers, 8% 503 + 5% drop-after-apply), `outage_blackout` (4s short hang + 18s extended blackout `> 15s` TTL) | Zero lost acks, exact key replay, offline `doctl export` + `integrity_check`, cluster recovery after blackout. *(Requires `REPLICAS >= 3` and `LEASE_TTL_S=15`.)* |
| `stress` | `GROUP_COMMIT_WINDOW_MS=10`, `MAX_ACTORS_PER_POD=16384`, `ACTOR_GROWTH_RESERVE_MIB=2`, `ACTOR_RESTORE_RESERVE_MIB=16` | `stress_load` (70/30 R/W, 1,000 RPS, 5,000 Zipf `s=1.15`, `c=512`, `6s` warm + `20s` run, 8s `pprof`), `docker_stats` | Achieved RPS, read/write `p50/p95/p99`, `429/503`/transport errors, store ops, `loadgen` verification (`verify_sample=16`), `pprof`. |
| `stress_warm_reads` | Same as `stress` | `stress_load` (100% reads, 256 pre-warmed actors, 1,000 RPS) + `docker_stats` | Warm-read throughput/latency, near-zero store GETs, `pprof`. *(Caveat: `loadgen` verifies 0 actors when `read_ratio=1.0`.)* |
| `stress_write_behind` | Same as `stress` + `WRITE_BEHIND_WINDOWS={"counter":"2s"}` | `stress_load` (100% writes, 5,000 Zipf, 1,000 RPS) + `docker_stats` | Write-behind provisional write throughput, dirty-actor count, flush latency, `pprof`. |
| `stress_saturation` | Same as `stress` | `stress_load` (`stress_rps=0` unthrottled closed-loop, 70/30 Zipf, 5,000 actors, `c=512`) + `docker_stats` | Peak cluster saturation RPS and tail latency under Miniflare. |

**Simulated cloud network profiles (`--net-profile`, `--net-seed 42`):**
`local` (0 ms), `s3_express_one_zone` (GET `3/7 ms`, PUT `4/8 ms`, LIST `8/18 ms`), `s3_same_region` (GET `25/45 ms`, PUT `35/95 ms`, LIST `55/140 ms`), `r2_typical` (GET `85/240 ms`, PUT `190/380 ms`, LIST `120/320 ms`, 1% `+1.5s` spike), `r2_degraded` (GET `150/500 ms`, PUT `320/900 ms`, LIST `220/700 ms`, 3% 503 + 3% `+2.5s` spike).

**Rerun examples:**

```sh
# Core loopback modes against baseline.json (pass --modes to avoid running all 4 stress modes on Miniflare)
./scripts/run-validation.sh --suite bench --modes optimized,optimized_batched,write_behind --out-dir /tmp/godo-bench --fail-on-regression

# Simulated cloud latency (pass --baseline "" so cloud RTT is not compared against loopback baseline.json)
./scripts/run-validation.sh --suite bench --net-profile s3_same_region --net-seed 42 --modes optimized,optimized_batched --baseline ""

# R2 latency + brownout & blackout resilience
./scripts/run-validation.sh --suite bench --net-profile r2_typical --modes resilience --baseline ""

# Offline comparison or baseline promotion
./scripts/run-validation.sh --compare-only /tmp/godo-bench/results.json --fail-on-regression
./scripts/run-validation.sh --update-baseline /tmp/godo-bench/results.json
```

### 5.2 Kubernetes Deployment Sizing & Scaling Matrix (`scripts/bench/sizing/`)

Entrypoint: [`scripts/bench/sizing/run.sh`](../../scripts/bench/sizing/run.sh) →
[`scripts/bench/sizing/matrix.py`](../../scripts/bench/sizing/matrix.py). Replaces
single-threaded Miniflare with the 64-shard concurrent Go HTTPS/2 S3 mock
([`scripts/bench/gos3mock`](../../scripts/bench/gos3mock/main.go)) running
hardcoded `s3_same_region` latency (seed `42`) so object storage does not
artificially cap multi-pod `godo` throughput.

- **Environment (`BASE_ENV` in `matrix.py`):** Guaranteed QoS pods (`requests == limits`, `10Gi/11Gi` ephemeral-storage), 1 pod/worker, `EVICTION_POLICY=adaptive`, `OPEN_FRESH=1`, `LEASE_BOUNDED_READS=1`, `JOURNAL_INLINE=1`, `GROUP_COMMIT_WINDOW_MS=10`, `LEASE_TTL_S=20`, `ALARMS_ENABLED=0`, `PPROF_ENABLED=1`, plus tuning overrides `ACTOR_GROWTH_RESERVE_MIB=2` (default `32`), `ACTOR_RESTORE_RESERVE_MIB=16`, `IDLE_DB_CLOSE_DELAY_S=5`, `MAX_CONCURRENT_UPLOADS=128` (default `64`).
- **15 Topologies:** `3x_micro` (`3×250m/256Mi`), `1x_tiny` (`1×500m/512Mi`), `3x_tiny`, iso-2vCPU (`1x_med`, `2x_std`, `4x_small`), iso-3vCPU (`3x_std`, `6x_small`), iso-4vCPU (`1x_large`, `2x_med`, `4x_std`), iso-6vCPU (`3x_med`, `6x_std`), plus vertical-cap tuned (`1x_large_tuned`, `3x_med_tuned`).
- **6 Workloads:**
  - `W1_zipf_steady`: 70/30 R/W, Zipf `s=1.15`, 2,000 actors, 1,000 RPS, `c=512`, `4s+10s`
  - `W2_zipf_sat`: 70/30 R/W, Zipf `s=1.15`, 3,000 actors, unthrottled saturation, `c=768`, `5s+12s`
  - `W3_uniform_mixed`: 70/30 R/W, uniform, 1,500 hot actors, saturation, `c=1024`, `10s+12s`
  - `W4_uniform_read`: 90/10 R/W, uniform, 1,500 hot actors, saturation, `c=1024`, `10s+12s`
  - `W5_write_heavy`: 20/80 R/W, Zipf `s=1.15`, 2,000 actors, saturation, `c=512`, `4s+12s`
  - `W6_high_card`: 70/30 R/W, tiered (80/15/5), 5,000 actors, saturation, `c=512`, `5s+15s`
- **Measurements:** 1s Prometheus sampling (CPU, RSS, heap, goroutines, FDs, eviction bands/pressure scores/demotions/reopens, store `PUT/GET/LIST` rates), `gos3mock` op stats, `loadgen` read/write latency & `verify_sample=16`, pod restart/OOMKill counts, `docker stats`, and 8s `pprof` on 9 topologies × `{W2, W3, W4}`.

```sh
# 2-workload smoke on canonical 3x1 CPU / 2 GiB topology
./scripts/bench/sizing/run.sh --topologies 3x_std --workloads W1_zipf_steady,W3_uniform_mixed --out /tmp/sizing-smoke.json

# Full 15-topology x 6-workload matrix (~40 min on 16-CPU host; supports --resume, --no-pprof, --workers <n>)
./scripts/bench/sizing/run.sh --out /tmp/sizing.json
```

### 5.3 Standalone Load Generator & Enterprise Chat Simulator

```sh
# Standalone Go HTTP loadgen against any godo endpoint
CGO_ENABLED=0 go run ./scripts/bench/loadgen \
  --target http://127.0.0.1:8080 --rps 1000 --duration 20s --warmup 6s \
  --actors 5000 --dist zipf --zipf-s 1.15 --read-ratio 0.7 --concurrency 512 --verify-sample 16

# Enterprise chat analytical capacity matrix (small_startup -> mega_enterprise, direct vs gateway)
go -C examples run ./chat/cmd/chatsim -mode matrix

# Live WebSocket + HTTP chat load against a running cluster
go -C examples run ./chat/cmd/chatsim -mode live -preset small_startup -target http://127.0.0.1:8080 -conn-mode gateway
```

### 5.4 Go Micro-Benchmarks & Offline Harness Tests

| Benchmark Function | Location | Measures |
| --- | --- | --- |
| `BenchmarkClientGetAutoRegion` | [`internal/store/s3api/client_test.go`](../../internal/store/s3api/client_test.go#L333) | `s3api.Client.Get` HTTP loopback + SigV4 + allocs (`Region="auto"`) |
| `BenchmarkTrackerEncode` | [`internal/ltxlog/tracker_test.go`](../../internal/ltxlog/tracker_test.go#L161) | Pooled LTX v3 LZ4 encode + rolling XOR checksum (1 dirty 4 KiB page) |
| `BenchmarkHotWrites` | [`internal/sqlite/db_test.go`](../../internal/sqlite/db_test.go#L369) | Serialized SQLite `Turn` + WAL capture + `Checkpoint` (`turns/s`) |
| `BenchmarkBurst` | [`actor/manager_test.go`](../../actor/manager_test.go#L812) | Parallel `Manager.Invoke` group commit on volatile publisher (`turns/s`) |
| `BenchmarkPublish` | [`durable/publish_test.go`](../../durable/publish_test.go#L165) | End-to-end `session.Publish` over memory store (inline, `.seg`, compaction) |
| `BenchmarkEncodeManifestV2` | [`durable/journal_test.go`](../../durable/journal_test.go#L309) | Owned-slice canonical v2 manifest encoder (16 open entries) |
| `BenchmarkValidJournalV2` | [`durable/journal_test.go`](../../durable/journal_test.go#L322) | `validJournal()` validation with cached `refHash` (16 open entries) |
| `BenchmarkEncodeManifestIntoPooledV2` | [`durable/journal_test.go`](../../durable/journal_test.go#L336) | Pooled local-scratch manifest encoder (used by `manifestEncodedSize`) |

```sh
# Run all 8 Go micro-benchmarks
CGO_ENABLED=1 go test -run=^$ -bench=. -benchmem \
  ./internal/store/s3api ./internal/ltxlog ./internal/sqlite ./actor ./durable

# Offline unit tests for the benchmark, sizing, mock, and netem harnesses
python3 -B -m unittest discover -s scripts/bench -v
CGO_ENABLED=1 go test -race ./scripts/bench/gos3mock ./scripts/bench/loadgen
node --test scripts/r2/netem.test.mjs
```

---

## 6. CI Execution Matrix & Manual-Only Suites

Defined in [`.github/workflows/ci.yml`](../../.github/workflows/ci.yml),
[`.github/workflows/kind.yml`](../../.github/workflows/kind.yml),
[`.github/workflows/release.yml`](../../.github/workflows/release.yml), and
[`scripts/ci-changes.sh`](../../scripts/ci-changes.sh).

| Job / Workflow | PR (default) | PR (`full-ci` label) | Push to `main` | Nightly (`02:23 UTC`) / Manual | Release (`release.yml`) |
| --- | :---: | :---: | :---: | :---: | :---: |
| `ci.yml`: `lint` (`shellcheck`, `actionlint`, `verify.sh lint`, `govulncheck`) | Path-filtered | Path-filtered | Yes | Yes | Re-runs `vuln` + requires green `ci.yml` |
| `ci.yml`: `test` (`verify.sh test` w/ ≥60% coverage, Python/Node unit tests, `test-r2.sh`) | Path-filtered | Path-filtered | Yes | Yes | Via green `ci.yml` |
| `ci.yml`: `library` (`GOWORK=off` `-short -race` on floor & latest Go) | Path-filtered | Path-filtered | Yes | Yes | Via green `ci.yml` |
| `ci.yml`: `integration` (`test-integration.sh` S3Mock+Azurite, Compose suites) | Path-filtered | Path-filtered | Yes | Yes | Via green `ci.yml` |
| `ci.yml`: `package` (`test-consumer.sh`, `test-starter.sh module`) | No | No | No | Yes | Yes (pre-tag SHA & post-tag version) |
| `kind.yml`: `kind-smoke` (`single`) & `kind-failover` (`failover`) | Path-filtered | *(in full matrix)* | No | *(in full matrix)* | Via green `kind.yml` |
| `kind.yml`: Full 11-mode `kind` matrix (`single`, `multi`, `mixed`, `rolling`, `failover`, `chat`, `editor`, `agents`, `starter`, `soak` 90s, `fleet` 300s) | No | Yes | No | Yes | Requires green `kind.yml` on exact SHA |
| `release.yml`: `gorelease`, signed `linux/amd64` GHCR image, tag, `verify-release.sh` | No | No | No | No | Yes |

### What Does Not Run in CI

- **Performance, chaos & sizing benchmarks:** `scripts/test-kind-bench.sh` (`--suite bench`, including `--modes resilience` brownout/blackout and `write_behind`) and `scripts/bench/sizing/run.sh`.
- **Real cloud object storage & infrastructure:** Live Cloudflare R2, Amazon S3, Azure Blob Storage, Azure Entra ID (`azidentity`), AKS/EKS/GKE, and `NetworkPolicy` enforcement by CNIs other than `kindnet`.
- **Optional Kubernetes manifests:** [`deploy/hpa.yaml`](../../deploy/hpa.yaml) (HPA v2 / KEDA), [`deploy/sticky-ingress.yaml`](../../deploy/sticky-ingress.yaml) (NGINX / Envoy), and [`deploy/chat-upstream.yaml`](../../deploy/chat-upstream.yaml).
- **Extended soak runs:** 30m pilot and 24h `soak` / `fleet` runs (`SOAK_SECONDS=1800` / `86400`; the 24h Miniflare storage projection check in `fleet.py` runs only at `>= 1800s`).
- **Active fuzzing & full eviction trace:** `go test -fuzz=...` and `EVICTION_SIM_FULL=1`.
- **Non-`linux/amd64` platforms** (other than `GOARCH=386` store unit tests).

---

## 7. Known Verification Boundaries (Pre-v0.1)

These gaps were identified during the pre-v0.1 verification audit and represent
the explicit boundary of what the current suites prove:

1. **Shipping defaults vs. `kind` / `bench` overrides:** `EVICTION_POLICY=adaptive` is not stress-tested under eviction, backpressure, or soak in `kind` (`single`, `multi`, `mixed`, `rolling`, `soak`, `fleet`, and all 8 `scripts/bench/config.json` modes pin `EVICTION_POLICY=static`). Likewise, `OPEN_FRESH=1` and `LEASE_BOUNDED_READS=1` are disabled in `multi`, `mixed`, `rolling`, `soak`, and `fleet`.
2. **Write-behind under multi-replica failures:** `WRITE_BEHIND_WINDOWS` has no CI `kind` suite; its only `kind` test (`scripts/bench/scenarios.py:run_write_behind`) is manual-only and deletes an arbitrary pod rather than the actor's owner.
3. **Cloud-latency & blackout chaos in CI:** All 11 CI `kind` suites run against 0 ms loopback Miniflare; `netem.mjs` latency/brownout/blackout profiles run only in manual `scripts/bench` invocations.
4. **Sticky routing & HPA manifests in Kubernetes:** `STICKY_LOCAL_PLACEMENT=1` + `deploy/sticky-ingress.yaml` and `deploy/hpa.yaml` are validated only via unit tests and in-process `synctest` simulations, not live `kind` clusters.
5. **Multi-replica S3 & Azure Blob:** All multi-replica `kind` suites run against Miniflare R2 (`r2://`); S3Mock (`s3://`) and Azurite (`az://`) are covered only in single-process / Compose integration tests.
6. **Compaction & GC under `TestDistributedSimulation`:** The 50-seed linearizability simulation runs without `runMaintenance`, leaving background compaction and retention GC outside the randomized multi-replica fault loop.
7. **Benchmark baseline & harness hygiene:** `scripts/bench/baseline.json` predates several post-v2 changes (commit `00da22a`, 3 of 8 modes, loopback-only), `restore_and_pitr`'s default `7.0s` sleep does not reach static `10s` `IdleEvict`, `loadgen` verifies 0 actors on 100% read workloads, and `sizing/matrix.py` logs rather than failing on verification errors or pod restarts.
