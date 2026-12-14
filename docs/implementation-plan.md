# Go Durable Objects implementation

Follow the [proposal](go-durable-objects-proposal.md). The R2 contract (§3.1) and safety corrections (§15.2) take precedence. Use native `mattn/go-sqlite3` (CGO), Cloudflare R2 and the latest stable Go and module releases. The 99.99% availability target is out of scope.

## PR acceptance

Update this file in every delivery PR with its real link, status, scope and observed test results. A checked item means the linked PR delivers its scope; GitHub records merge status. Report local Miniflare and production R2 results separately.

Before merging, verify locally, obtain independent verification and require passing CI on the exact PR head. Starting with #6, require an independent Go audit of that head for idiomatic, well-structured code, best practices and appropriate use of modern Go features. Address material findings and repeat the audit and checks after changes.

## Stages

- [x] **1. Foundation, storage contract and PR CI** ([#1](https://github.com/viethoangcr/go-durable-objects/pull/1)). Verified key-length boundaries, conditional PUT probes, stale writes and lost responses. CGO race tests passed.
- [x] **2. Native SQLite WAL capture and LTX v3 recovery** ([#2](https://github.com/viethoangcr/go-durable-objects/pull/2)). An independent ledger checked 25 restore positions. Tests covered rollback, checkpoint rotation, byte-exact restore and corrupt history.
- [x] **3. Go actor registry, runtime, REST and gRPC** ([#3](https://github.com/viethoangcr/go-durable-objects/pull/3)). Verified unary publication gates, overload, idempotent retries and recovery under 81 MiB of sustained writes.
- [x] **4. Cloudflare R2 publication and ownership** ([#4](https://github.com/viethoangcr/go-durable-objects/pull/4)). Verified manifest compare-and-swap, fenced takeover and ambiguous commits. Evidence includes 257 delayed claims and signed requests to local Miniflare.
- [x] **5. Single-replica kind, lifecycle and crash ledger** ([#5](https://github.com/viethoangcr/go-durable-objects/pull/5), [CI](https://github.com/viethoangcr/go-durable-objects/actions/runs/49188583921)). Verified cache eviction and recovery against Miniflare. A barrier held committed responses during `SIGKILL` and forced pod replacement. All 10,000 operations were acknowledged and replayed exactly; the cold counter stayed at 10,000 with zero lost acknowledgments or duplicate effects.
- [x] **6. Distributed unary routing, drain and failure testing** ([#6](https://github.com/viethoangcr/go-durable-objects/pull/6)). Boot leases, schema-aware placement, mTLS forwarding, identity and epoch admission, bounded retry and warm handoff. Local `verify.sh` and signed Miniflare `test-r2.sh` passed.
  - Simulation: 50 seeds × 1,000 steps with crashes, paused renewal, skewed timestamps, mixed schemas, pre-apply failure and ambiguous outcomes. Verified stale reads/CAS fail and SQLite checksums and acknowledged history survive restores. After each fleet restart, production routing rediscovered compatible peers through skewed membership and a simulated link dropped a request and committed reply. All 400 actor recoveries progressed exactly once.
  - Review regressions: a committed mutation followed by a lost reply and then overload stopped at two attempts with HTTP 503/gRPC `Aborted`. Public and peer gRPC carried 5 MiB requests and committed 5 MiB responses without duplicate turns. Cached drains, failed cold placements and still-owned manifests were checked separately.
  - Go audit regressions: a discovery omission removed the live owner from placement without canceling its active unary RPC. The retired connection closed after its last borrower finished. Canceled and invalid warmups made no acquisition attempts.
  - Local kind: `single` replayed 10,000 keys exactly. `multi` (one Deployment, three workers) replayed 58; SIGKILL recovered in 16.40s and a frozen worker failed over in 29.46s before safe return. `mixed` (two Deployments, one Service and bucket) replayed 318, including 135 background writes during upgrade and 126 during rollback. A v1 pod refused migrated data until v2 returned.
  - Both distributed suites forced competing creates with one winner, sent 24 writes through each nonowner, rejected unauthenticated and stale calls, and observed unready → release → warm ownership. Each separately rejected one signed manifest GET and 16 PUT attempts, verified reads reached storage during PUT interruption, then replayed the original key after recovery. Zero acknowledged writes lost or duplicated. Retries were needed. Timings are observations, not guarantees; tests used two migration sets in one image, no live R2 or zone failure. Streams, alarms and their failure tests remain below.
- [ ] **7. Durable streams, WebSocket and gRPC subscriptions and replay.** Persist events before broadcast. Verify ordered, gap-free replay from a contiguous cursor across slow-consumer eviction, drain and leader or proxy loss.
- [ ] **8. Compaction, point-in-time recovery, retention and offline export.** Verify replacement snapshots before collecting unreachable immutable data. Preserve live history and the recovery window’s baseline and deltas. Validate offline SQLite exports at retained batch boundaries, including after deletion and recreation.
- [ ] **9. Distributed alarms, telemetry, operations and soak validation.** Verify single-flight, at-least-once alarms and retry progress across failover. Add OpenTelemetry, Prometheus and operational runbooks. Target a 24-hour soak; record actual duration, load, memory, file descriptors, disk usage and failures.

## Cross-pod examples

- [ ] **Chat:** one actor per room. Reconnect through another pod and replay in order without missing, duplicate or uncommitted messages.
- [ ] **Scholia-inspired collaborative Markdown editor:** verify atomic human and agent edits and comment resolution across handoffs.
- [ ] **Distributed ACP agents:** one durable actor per session. Verify replay, cancellation and cross-pod handoffs.

## Final acceptance

- [ ] **Publish evidence for the full deployment and failure matrix.** Cover one replica, three replicas and two separate Deployments in kind. Record the injected faults, recovery results, simulation seeds, stream and example results, and measured soak outcomes. Reconcile the external 10,000-operation crash ledger against cold restores and exact retries: require zero lost acknowledgments and zero duplicate effects.
