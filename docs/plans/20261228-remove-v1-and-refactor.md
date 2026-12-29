# Plan: Remove the v1 storage format and simplify the runtime

**Date:** 2026-12-28
**Status:** DONE (merged 2026-12-28, last PR #142)
**Risk Level:** High for PR 5 (storage format), Medium or Low for the rest
**Base:** `origin/main` at `d7fef8d` or later (after #115, `encoding/json/v2`). One PR per numbered item, in order unless [Dependencies](#dependencies) says otherwise.

## Goal

Keep one storage format and one publish path, fix two bugs, and make the large or implicit parts of the runtime
small, explicit and checked by the compiler or CI. Durability guarantees do not change.

## Requirements

1. Nothing reads or writes manifest `Format` 0. Such a manifest is **rejected with an error**, never treated as absent:
   absence would let a new actor overwrite its history.
2. Unchanged: manifest CAS, lease fencing, generations, `ParentHash`/`SourceHash`/`DataHash` checks, 7-day PITR,
   idempotency, ambiguous-outcome handling, and the bytes written by format 2.
3. PRs 7–15 are refactors. They change no behavior except where a task says so.
4. Each PR passes `CGO_ENABLED=1 ./scripts/verify.sh`. PRs 4, 5, 9 and 10 also need the `full-ci` label (all kind suites).
   PR 12 runs `./scripts/test-kind.sh multi` and `failover` locally. After PR 15, run the full kind matrix once on `main`.
5. New interfaces are the smallest that remove a hidden assertion ([VISION](../../VISION.md) 3 and 4).

**Assumptions**

- #115 moved the code to `encoding/json/v2` after this plan was written. Line numbers in the files it touched may have shifted.
  Follow its conventions: `omitzero` for numbers, bools and pointers, `omitempty` for strings, slices and maps. Do not add
  `encoding/json` v1 imports. PR 5 deletes the v1 branch it left in `encodeManifestInto` and the v1 cases of its golden test, and keeps the format 2 cases.
- #120 moved the `kind-smoke` and `kind` jobs from `ci.yml` to `.github/workflows/kind.yml`. Where PRs 4 and 15 name `ci.yml` for kind jobs, use `kind.yml`.
- The rolling baseline in PR 4 stays `ad720a5`, the last commit before #115, so the suite also covers that change.
- Nobody runs `godo`, so removed Go fields and environment variables need no deprecation. A removed variable is ignored, like any unknown one.
- `v0.1.0-rc.1` buckets are not converted. The upgrade guide says: use a new prefix, and export old actors with the `rc.1` `doctl`.
  That note is the migration path VISION principle 7 asks for.
- These are **not** the v1 format and stay: bucket prefix `v1/`, HTTP `/v1/`, protobuf `actor.v1`, the `godo-schema-v1` digest seed.
- `scanLegacy` (`durable/scanner.go`) stays: it also finds alarm hints in higher shards after `ALARM_SHARDS` is lowered.
  Fallbacks for peers without `Namespaces` (`durable/schema.go`, `internal/cluster/alarm.go`) stay too; they are peer protocol, not storage.

## Current State

```mermaid
flowchart LR
  gate["actor/gate.go loop<br/>293 lines"] -- "type assertions" --> sess["durable session"]
  sess --> pub["publish_v1.go<br/>shared prologue + v1 tail"]
  pub -- "Format 2" --> pub2["publish_v2.go"]
  sess --> res["restore_v1.go<br/>dispatch + v1 chain"]
  res -- "Format 2" --> res2["restore_v2.go<br/>+ v1 bridge"]
  pub & pub2 & res2 -- "type assertions" --> store["store.Store"]
  inv["Router.Invoke"] -. "copied retry loop" .- str["Router.Stream"]
```

## Target State

```mermaid
flowchart LR
  loop["turnLoop<br/>one method per event"] -- "capabilities resolved once" --> sess["durable session"]
  sess --> pub["publish.go<br/>check, place, stage, commit"]
  sess --> res["restore.go<br/>journal + segments"]
  pub & res --> store["store.Store<br/>all required methods"]
  inv["Router.Invoke"] & str["Router.Stream"] --> own["Router.withOwner"]
```

## Interfaces

```go
// internal/store/store.go (PR 7): Walk, DeleteImmutable and PutSnapshot become required.
type Store interface {
	Get(ctx context.Context, key string) (body []byte, version string, err error)
	PutIfAbsent(ctx context.Context, key string, body []byte) (version string, applied bool, err error)
	PutIfMatch(ctx context.Context, key string, body []byte, version string) (newVersion string, applied bool, err error)
	List(ctx context.Context, prefix string) ([]ObjectMeta, error)
	// Walk visits each object. ErrStopWalk from visit ends the walk without an error.
	Walk(ctx context.Context, prefix string, visit func(ObjectMeta) error) error
	// DeleteImmutable refuses every key that is not Deletable. A missing key is not an error.
	DeleteImmutable(ctx context.Context, key string) error
	// PutSnapshot creates key from body. It returns false if the key exists.
	PutSnapshot(ctx context.Context, key string, body io.ReadSeeker, size int64) (applied bool, err error)
}
// Opener is optional: streaming reads. Without it, callers use Get.
type Opener interface {
	Open(ctx context.Context, key string) (io.ReadCloser, string, error)
}

// internal/store/keys.go (PR 14)
const MaxAlarmShards = 16
func MaxObjectBytes(key string) int64 // replaces limit() in s3api and azblob
func IsSnapshot(key string) bool      // "/snapshot/" and ".ltx"
func Deletable(key string) bool       // data/do/, alarm hints, drain notices

// actor/publisher.go (PR 8): optional capabilities, documented like http.Flusher.
type LeaseWatcher interface { // Publisher
	Live() bool
	Done() <-chan struct{}
}
type AlarmPublisher interface { // Publisher
	AcquireAlarm(ctx context.Context, key Key, path string, maxSchema uint32, hint string) (Session, Head, error)
	AlarmShards() int
}
type ImageCacher interface{ CachesImage() bool } // Publisher
type OwnedSession interface { // Session
	Epoch() uint64
	AlarmGeneration() [16]byte // was internal store.ID, which other modules cannot name
}
type LocalValidator interface{ ValidateLocal(expected Head) error } // Session
type FinalPublisher interface { // Session
	PublishAndRelease(ctx context.Context, base, next Head, data []byte) error
}
type WritePreparer interface { // Session
	WriteBarrier() bool
	PrepareWrite(ctx context.Context) error
}

// durable (PR 5): settings left after v1.
type FormatConfig struct {
	DisableInline    bool          // store small deltas as separate objects
	IdleConfirmDelay time.Duration // default 2s
}
type CompactionConfig struct {
	Ratio      float64 // default 1
	MinBytes   int64   // default 1 MiB
	MinObjects int     // default 32
}
```

---

## Phase 1: Fix the bugs

**Phase goal:** correct behavior that is wrong today, in PRs that can ship alone.

### PR 1: `fix(store): use atomic types for store counters`

**Problem:** `InstrumentedStore` (`internal/store/instrument.go:26`) updates plain `uint64` fields with `atomic.AddUint64`.
On 32-bit platforms it panics with "unaligned 64-bit atomic operation". Reproduced on 386.
**Risk:** Low. **Revert:** easy.

- [ ] Confirm `GOARCH=386 CGO_ENABLED=0 go test ./internal/store` fails.
- [ ] Change `gets, puts, lists, deletes, bytesRead, bytesWritten` to `atomic.Uint64`; use `.Add` and `.Load` in every method and in `countingReader.Read`.
- [ ] Add that command to `scripts/verify.sh` in the `test` stage, next to the `CGO_ENABLED=0` client test.

**Verify:** `GOARCH=386 CGO_ENABLED=0 go test ./internal/store && go test -race ./internal/store`

### PR 2: `fix(actor): validate lease-bounded reads without ValidateLocal`

**Problem (found by reading, not yet reproduced):** when a `Session` has no `ValidateLocal`, a lease-bounded read is never
validated. `batch.publish` (`actor/gate.go:59-64`) returns `nil`, and the fast path (`actor/gate.go:247`) skips the check.
Affected: `actor.NewVolatile`, `godotest`, and any custom `Publisher`. `durable` is not affected.
**Risk:** Low. **Revert:** easy.

- [ ] Test first, in `actor/review_test.go` next to `localCheckSession`: a session without `ValidateLocal` whose `Validate` returns
      `ErrUnavailable`, with `Durability.LeaseBoundedReads: true`. A read must fail, both on an idle actor (fast path) and grouped with a pending write.
- [ ] In `batch.publish`, call `s.Validate(ctx, b.base)` when `localValidator` is missing.
- [ ] Take the fast path only when the session implements `localValidator`. Resolve it once before the loop.

**Verify:** `CGO_ENABLED=1 go test -race ./actor ./godotest`

### PR 2b: `fix(durable): export v2 actors by time as documented`

**Added during PR 3**, whose ported tests exposed it. Both cases work on v1, so removing v1 would lose them.
**Problem:** in `boundary` (`durable/export.go`), the v2 branch (1) applies the TXID-only retention check to `--at-time`, so a value written before
the 7-day window but still current at the requested time is refused; (2) fails when the newest batch has no recorded time yet, even if that
batch started after the requested time, so an actor that keeps writing cannot be exported by time.
**Risk:** Medium: point-in-time recovery. **Revert:** easy.

- [ ] Test first, one test per case, on v2.
- [ ] (1) Apply the retention check only when `at.TXID != 0`, like the v1 branch.
- [ ] (2) Skip a batch whose `Started` is after the requested time. `Started` is a lower bound on publication, so such a batch cannot have been confirmed by then.
      A batch that started at or before the requested time and has no proof still fails closed. Check whether the snapshot-link loop needs the same rule.

**Verify:** `CGO_ENABLED=1 go test -race ./durable`

---

## Phase 2: Remove v1

**Phase goal:** one storage format. Tests and suites move to v2 **before** the code goes, so each PR is green.

### PR 3: `test(durable): run the package tests on the v2 journal`

**Description:** `startPeer` leaves `enableJournal` false, so most `durable` tests exercise v1 today. Test-only, except the `compact` parameter.
**Evidence:** in a scratch copy with v2 defaults, `internal/cluster`, root, `godotest`, `cmd/godo` and `examples` passed and 14 `durable` tests
failed. v2 never reached `confirm`, `observeHead` or `parent` in any of those suites (each was made to panic).
**Files:** `durable/{publisher,compact}.go`, `durable/*_test.go`
**Risk:** Medium: a careless port can hide a lost check. **Revert:** easy.

- [ ] `startPeer`: set `enableJournal`, `enableInline`, `shareCompactionCAS` to true, `minCompactBytes` to `1 << 20`, `minCompactObjects` to 32.
      Leave `idleConfirmDelay` 0 (its timer freezes `synctest`). `Open` still overrides all of them.
- [ ] Change `(*session).compact(ctx)` to `compact(ctx context.Context, install bool) error`. It installs at once when `install || s.full()`,
      otherwise it keeps `s.prepared` for the next write. `makeRoom` passes `true`, `runMaintenance` passes `false`, and the test helper `compact` passes `true`.
- [ ] Test stores call `json.Unmarshal(body, &m) == nil` on `leader.json`, which fails on v2's binary trailer. Use `decodeManifest` instead
      (`compact_test.go`, `confirmation_test.go`, `history_test.go`, `recovery_test.go`). This alone fixes `TestManifestThrottleAfterUpload` and `TestUnknownCommitReleasedWithoutDroppingHead`.
- [ ] `confirmedAt` (`compact_test.go:46`) finds the entry in `p.collectV2Entries` and uses its `Observed`, then falls back to `p.confirmedByLink`.
- [ ] Port or delete the rest:

| Test | Action |
| --- | --- |
| `TestPausedSnapshot`, `TestAmbiguousSnapshotRelease` | Pass once `compact` installs at once |
| `TestRetentionLedger`, `TestTimeProofAcrossDelayedCAS`, `TestFastReaderRetentionBoundary` | v2 records a head's time at the next CAS, at release, or in the idle `.ack`. Write once more, or close the manager, before `--at-time` checks on the newest batch. Keep every retention assertion |
| `TestReceiptFailureDoesNotUndoPublication` | Rewrite for the idle `.ack`: with `idleConfirmDelay` set and `.ack` PUTs rejected, writes and reads succeed, export by time is refused, and the next write makes it work |
| `TestMissingTimeProofFailsClosed` | Rewrite: a head with no `Observed` and no `.ack` refuses export by time and is not collected |
| `TestVerifyBeforePublishAndCollect` | Assert on the external snapshots; the first delta is now inline and has no object |
| `TestOnlyCompleteHistoryIsExposed` | Damage the snapshot, an external delta (`enableInline = false`) and a `.seg`, instead of a `.json` link |
| `TestCommittedThenSuperseded` | Write the simulated release with `putManifest`, not `putJSON`. Replace `missing-link` with a missing `.seg` on the path to the batch |
| `TestGroupedBoundaryAndLongLivedHead` | Build the 65,536-batch state with a matching journal entry, or `PrevSeg` and an empty journal |
| `TestReadLeadingLegacyGroup` | Port as `TestReadLeadingFullTail`: `TestFullTailSurvivesPendingDeadlines` does not notice a missing `WriteBarrier` |

- [ ] Remove lines in `dst_test.go:186-189`, `journal_test.go:31-34,500-502` and `review_test.go:264,325-330` that only set the new defaults.
- [ ] Leave `rollback_test.go` for PR 4. `scripts/test-rollback.sh` still passes after this PR's new defaults (checked in the scratch copy).

**Verify:** `CGO_ENABLED=1 go test -race ./durable ./internal/cluster`

### PR 4: `test(kind): run suites and benchmarks on the v2 journal`

**Description:** remove the scripts that need v1, and give rolling upgrades a v2 baseline.
**Risk:** Medium. Not tried yet; the kind suites are the proof. **Revert:** easy.

- [ ] Delete `scripts/test-rollback.sh`, `durable/rollback_test.go` and the `configureCanary` assignment in `durable/compact_test.go:27`. Remove its step and `fetch-depth: 0` from the `test` job in `.github/workflows/ci.yml`,
      the `rollback` stage in `scripts/run-validation.sh` (lines 38, 93, 96, 122, 125, 167), and mentions in `README.md:193`,
      `docs/guides/testing.md:174`, `docs/playbooks/{storage-format-changes,release-checklist}.md` and `durable/AGENTS.md:32`.
      Rolling and rollback stay covered by `test-kind.sh rolling`.
- [ ] `scripts/kind/single.yaml`: delete `PITR_ENABLED` and `JOURNAL_ENABLED` and fix the comment. Keep the static eviction, `OPEN_FRESH` and `LEASE_BOUNDED_READS` pins.
- [ ] `scripts/r2/barrier.mjs`: move the "whole body, else first line" parsing (lines 169-176) into `parseManifest(raw)`. Use it in the `hot` branch (line 228) and
      the `cmFjZQ` claim branch (line 275), which call `JSON.parse` on the whole body and break on a binary trailer. Export it and test both shapes in `scripts/r2/netem.test.mjs`.
- [ ] `scripts/kind/multi.py:620` waits for a compacted snapshot with no further write; v2 installs it on the next write. In `test-kind.sh`, for mode `multi` only,
      append `COMPACTION_MIN_OBJECTS=1` to `$tmp/patch.yaml`. In `streams()`, sleep 3 s before `direct_grpc.post(5, ...)` (the maintenance tick is 2 s) and keep the wait as the assertion.
- [ ] Rolling: set `previous` in `scripts/test-kind.sh` to `ad720a5` (full hash), which writes v2 and reports `BinaryVersion` `v2`. Change `cmd/godo/main.go:103` to `"v3"`, because
      handoff prefers the higher release. In `rolling.py:188-192`, change `"v1"` to `"v2"` and `"v2"` to `"v3"`. Update `run-validation.sh:45` and `docs/guides/testing.md:209-212`.
- [ ] Benchmarks: delete modes `baseline` and `baseline_batched` from `scripts/bench/config.json` and `scripts/bench/baseline.json`; drop `JOURNAL_ENABLED` and `PITR_ENABLED` from other modes and
      `scripts/bench/sizing/matrix.py:41-49`; use `optimized,write_behind` in `test_select_modes_validation`.

**Verify:** `./scripts/run-validation.sh --suite fast`, then `./scripts/test-kind.sh single`, `multi` and `rolling` (one at a time: each builds a cluster), then the PR with `full-ci`.

### PR 5: `refactor(durable)!: remove the v1 storage format`

**Files:** `durable/`, `internal/config/`, `config.go`, their tests, `integration/{r2,azblob}_test.go`, the docs below
**Risk:** High: storage reads and writes. **Revert:** easy until a release; the bytes of format 2 do not change.

- [ ] Test first, `durable/journal_test.go`: `decodeManifest` rejects a valid v1 document (canonical JSON, no `format`) with `unsupported manifest format 0`.
      Through `Acquire` and `Export`, such an actor fails and its `leader.json` keeps the same bytes.
- [ ] Two gaps found in the review of PR 3, as their own commit before any code is removed. Each new test must fail under its mutation:
      (1) extend `TestCommittedThenSuperseded` with an unapplied CAS whose successor published a *different* batch with the same number, in the open journal and in a `.seg`
      (mutation: `committed` matches by batch number); (2) test when background compaction starts: object limit, byte ratio, `full()` and the 240 MiB limit in `due`,
      and that `runMaintenance` does not install at once (mutation: it passes `true`).
- [ ] `publish_v1.go` → `publish.go`. Keep `Publish`, `PublishAndRelease` and the prologue up to `tracker.Apply`. Delete the `observeHead` block, the `upgradedWrites`/`maxSegment` clause,
      and everything after the `publishV2Locked` call. Rename `publish_v2.go` → `journal_publish.go` and `publishV2Locked` → `publishLocked`.
- [ ] `restore_v1.go` → `restore.go`: keep the restore slot, then the body of `restoreV2`. In the gap loop (`restore_v2.go:78`), keep only item 0, the snapshot; any other gap returns
      `gap in journal recovery chain`. Keep the `ParentHash` pass. Delete `restore_v2.go`.
- [ ] `history.go`: `valid()` accepts only `manifestFormatV2`; delete `parentKey`, `parent` and the tail of `committed`. Keep `maxSegment` (it bounds `validSegment`) and fix its comment.
- [ ] `confirmation.go`: delete `confirm` and `observeHead`. Keep `observation`, `confirmedBy`, `confirmationKey` and `confirmationHash`: `.ack` files, takeover and export use them.
- [ ] `compact.go`: delete `upgradedWrites`, the `observeHead` calls in `PrepareWrite` and `compact`, the `Started == 0` conditions and the 128 KiB fallback.
- [ ] `export.go`: `boundary` ends with the journal branch, without the `Format` check; delete the last loop and the two "legacy batch" errors. Drop the format check in `confirmedByLink`. Rename `collectV2Entries` → `collectEntries`.
- [ ] `retention.go`: delete the `Started == 0` break in `floor`. `reference.valid()` now requires `Started > 0`, so an unproven batch cannot pass. Checked in the scratch copy: this adds no test failure.
- [ ] `journal.go`: delete the v1 branches of `encodeManifestInto` and `decodeManifest`, and `var _ = actor.Head{}`. Keep the `Format` field and the `unsupported manifest format` error.
- [ ] `publisher.go`: delete `EnablePITR`, `DisableJournal`, `ShareCAS`, the fields `legacyWrites`, `enableJournal`, `shareCompactionCAS`, and format checks in `claim` and `release`.
      Put all defaults in `Config.defaults()` (1 MiB, 32 objects, 2 s, 16 uploads, 4 restores), and have `Open` and `startPeer` share one `apply(cfg)`, so tests and production cannot drift again.
- [ ] Config: delete `PITR_ENABLED`, `JOURNAL_ENABLED`, `COMPACTION_SHARE_CAS` and `StorageRuntime.{PITREnabled,JournalEnabled,CompactionShareCAS}` (`internal/config/storage.go`), and their mapping in `config.go:255-262`.
      `JOURNAL_INLINE` defaults to `1`. Remove v1 wording at `internal/config/actor.go:33`.
- [ ] Tests: drop v1 cases from `durable/config_test.go`, `internal/config/runtime_test.go`, `config_test.go`, `cluster_test.go:316`, `godo_test.go:135,176-180` (use `JOURNAL_INLINE`) and `StartTestPeer`'s `enableJournal` argument.
      In `integration/r2_test.go`, run `journal` and `external deltas` (`DisableInline: true`, where `delta` must be true); drop `Format` from `azblob_test.go:231`.
- [ ] Contract docs: `docs/reference/configuration.md`, `docs/reference/compatibility.md` (`Format` row, storage formats, rollback table), `docs/playbooks/storage-format-changes.md` (replace rule 1 with "only format 2 exists; a new format needs a reader release first"),
      `docs/guides/storage.md`, `durable/AGENTS.md` (file map, invariant 3), and `docs/guides/upgrading.md` (replace the v2-default paragraph with the removal note).

**Verify** (independent, run together):
```sh
CGO_ENABLED=1 go test -race ./durable ./internal/cluster ./internal/config .
./scripts/test-integration.sh
./scripts/test-r2.sh
! grep -rnE 'legacyWrites|enableJournal|DisableJournal|EnablePITR|ShareCAS|PITR_ENABLED|JOURNAL_ENABLED|COMPACTION_SHARE_CAS' --include=*.go --include=*.yaml --include=*.json --include=*.py .
```

### PR 6: `docs(repo): describe a single storage format`

**Risk:** Low. **Revert:** easy.

- [ ] Remove v1 instructions from `docs/architecture.md:27`, `docs/guides/{tuning,testing}.md`, `docs/operations/operations.md:28-32`, `docs/reference/state-machines.md` (lines 36, 638, 733, 743), `examples/starter/template/deploy/README.md:151` and `.github/ISSUE_TEMPLATE/bug_report.md:17`.
- [ ] Keep `docs/reference/evolution-v1-to-v3.md` and benchmark reports as history. Add one line at the top: v1 can no longer be read or written, and its flags no longer exist.
- [ ] Fix the missing files in the package guides: `events.go`, `hub.go`, `volatile.go` in `actor/AGENTS.md`; `schema.go`, `store_config.go` in `durable/AGENTS.md`.

**Verify:** `grep -rnE 'PITR_ENABLED|JOURNAL_ENABLED|publish_v[12]|restore_v[12]|test-rollback' --include=*.md .` lists only historical documents.

---

## Phase 3: Make contracts explicit

**Phase goal:** a missing capability is a compile error or a documented choice, not a silent fallback.

### PR 7: `refactor(store): require walk, delete and snapshot support`

**Problem:** `durable` asserts `collector`, `snapshotStore` and an anonymous deleter. `InstrumentedStore` has every method, so in production the assertions always pass and a real gap appears only when called.
**Risk:** Low. **Revert:** easy.

- [ ] Extend `Store` and add `Opener`, as in [Interfaces](#interfaces). Add `var _ store.Store` for `s3api.Client`, `azblob.Client`, `storetest.Memory` and `storetest.FaultStore`.
- [ ] Delete `collector`, `snapshotStore`, `streamingStore` and their error paths in `durable/{retention,alarm,scanner,compact,history,lease}.go` and `simulation_test.go:39-43`.
- [ ] `InstrumentedStore`: call the inner methods directly; drop the `Walk`-over-`List` fallback. `Open` falls back to `Get` when the inner store is not an `Opener`. Test that.
- [ ] Do **not** add `Open` to `*storetest.Memory`: it would bypass `Get` overrides in stores that embed it (`internal/store/AGENTS.md`).

**Verify:** `CGO_ENABLED=1 go test -race ./internal/store/... ./durable && (cd integration && GOWORK=off go vet -tags=integration ./...)`

### PR 8: `refactor(actor): name optional publisher and session capabilities`

**Problem:** the runtime finds 11 methods through anonymous assertions in `alarm.go`, `cache.go`, `gate.go`, `manager.go`, `stream.go`, `turn.go` and `godo.go:381`. A typo or changed signature silently turns a feature off.
**Risk:** Medium: grouped methods mean a type with only one of them stops matching. **Revert:** easy.

- [ ] Move `Publisher` and `Session` to `actor/publisher.go` with the interfaces above. Each comment says what happens without it.
- [ ] Resolve publisher capabilities once in `NewManager`, session capabilities once in `instance.run`, and store them in small unexported structs.
- [ ] Add `var _ actor.X = (*T)(nil)` in `durable` for all seven, and in `godotest` for `AlarmPublisher` and `OwnedSession`.
- [ ] Complete the partial types: `godotest.Store` (add `AlarmShards`, returning 16), `actor/manager_test.go:46,235`, `actor/stream_test.go:66`, `godo_test.go:625`, `internal/cluster/router_test.go:236`.
- [ ] Put `AnnounceCordon` in `cluster.directory` and `OwnsGC` in `durable.AlarmRouter`; delete those assertions (`router.go:634`, `scanner.go:23`) and extend the test routers.
- [ ] Document the interfaces in `docs/guides/embedding.md`.

**Verify:** `CGO_ENABLED=1 go test -race . ./actor ./durable ./godotest ./internal/cluster && ! grep -rnE '\.\(interface' --include=*.go actor durable internal/cluster godo.go`

---

## Phase 4: Split the large functions

**Phase goal:** no function mixes several jobs. Move code; do not rewrite it. Complexity below is cognitive / cyclomatic, from `revive`.

### PR 9: `refactor(durable): split publication into steps` (74 / 50)

**Risk:** High: commit path. **Revert:** easy.

- [ ] First, as its own commit, test the guards in `publish` (`durable/publish.go`). The review of PR 5 found that removing any one of them fails no test in `./durable`:
      base head, live lease, schema bounds, TXID order, tracker position, the second `full()` check, `s.tracker = nil` before `Apply`, and `idleAck.Stop()`.
      Each test must fail when its guard is removed. If a guard is unreachable or redundant, say so in the report instead of inventing a test.
- [ ] Split `publishLocked` in `journal_publish.go`, keeping the order of effects:
  ```go
  func (s *session) nextReference(m *manifest, next actor.Head, data []byte) (reference, error)
  // place chooses inline, external or sealed storage, and may return the encoded CAS body.
  func (s *session) place(ctx context.Context, m *manifest, r reference, data []byte, release bool) (placement, error)
  func (s *session) stageBatch(ctx context.Context, m manifest, p placement, base, next actor.Head, data []byte) error
  func (s *session) recordPublished(m manifest, version string, p placement, observed int64)
  ```
- [ ] Share `func (s *session) snapshotInstalled(size, logs int64)` between `publishLocked` and `compact`; both now repeat the byte and object counters.
- [ ] Keep the single encoding of the manifest on the common path. There is no publish benchmark, so first add `BenchmarkPublish` (one actor, small inline deltas, `storetest.Memory`) and compare allocations before and after.

**Verify:** `CGO_ENABLED=1 go test -race ./durable -run 'Journal|Manifest|DST|Simulation|Fault|Publish'`, then `go test -race ./durable`

### PR 10: `refactor(actor): turn the actor loop into a turnLoop type` (246 / 121)

**Risk:** High: ordering of commits, replies and checkpoints. **Revert:** easy.

- [ ] In `actor/gate.go`, move the locals of `instance.loop` into a struct. It stays one goroutine with one `select`:
  ```go
  type turnLoop struct {
  	a               *instance
  	path            string
  	db              *sqlite.DB
  	session         Session
  	head            Head
  	inbox           <-chan *call
  	held            chan *call
  	pending, flight *batch
  	publishing      chan error
  	flush           <-chan time.Time
  	earlyFlush      bool
  	barrier         bool
  	failure         error
  	wb              *wbState
  }
  func (l *turnLoop) run() error
  func (l *turnLoop) admission() <-chan *call         // checkpoint, held alarm and write barrier rules
  func (l *turnLoop) startPublish(ctx context.Context)
  func (l *turnLoop) closeDB() error
  func (l *turnLoop) handleCall(ctx context.Context, c *call) error
  func (l *turnLoop) fastRead(c *call) error           // clean lease-bounded reads
  func (l *turnLoop) finishFlight(ctx context.Context, err error) error
  ```
  A non-nil error ends the loop. Today's `continue` becomes `return nil`.
- [ ] First add a test, found missing in the review of PR 2: a `RequireDurable` read that joins a group started by a lease-bounded read, behind a write in flight,
      must call `Validate`. It must fail if `pending.leaseBounded = false` is removed.
- [ ] Two commits: first move code into methods in the same order, then simplify. Reviewers use `git diff --color-moved`.

**Verify:** `CGO_ENABLED=1 go test -race -count=3 ./actor` and `CGO_ENABLED=1 go test -race ./durable ./godotest .`

### PR 11: `refactor(actor): separate idempotency from turn execution` (85 / 43)

**Risk:** Medium. **Revert:** easy.

- [ ] In `actor/turn.go`, split `instance.execute` into `replay(ctx, tx, c, base) (found bool, fingerprint []byte, err error)`, `mutate` and `remember(ctx, tx, key, fingerprint, response)`. Same SQL, same order, same errors.
- [ ] Do not change `instance.run`, `Manager.enqueue` or `NewManager`; the ratchet in PR 15 stops them growing.

**Verify:** `CGO_ENABLED=1 go test -race ./actor ./godotest`

### PR 12: `refactor(cluster): share owner routing between calls and streams` (70 / 44)

**Problem:** `Router.Invoke` (`router.go:433`) and `Router.Stream` (`stream.go`) copy the same retry loop and have drifted.
**Risk:** Medium. **Revert:** easy.

- [ ] Tests first, in `placement_test.go`, that pin today's differences after a failed cold placement:

| | `Invoke` | `Stream` |
| --- | --- | --- |
| Skips itself on the next attempt | No | Yes |
| Reads the failed peer's heartbeat and marks it draining | Yes | No |
| Retries `ErrUnavailable` | Only `Retryable` methods | Always |
| Hides a later rejection after an unknown outcome | Yes | Not needed: the handshake is read-only |

- [ ] Extract the loop:
  ```go
  type routePolicy struct {
  	retry       func(error) bool
  	skipSelf    bool
  	coldFailure func(ctx context.Context, peer store.ID) error // nil: only skip the peer
  }
  // withOwner resolves key and calls try until it succeeds, fails for good or uses every attempt.
  func (r *Router) withOwner(ctx context.Context, key actor.Key, p routePolicy, try func(context.Context, route) error) error
  ```
  `Invoke` tracks `unknown` and caches the route inside `try`, and maps the final error. `Stream` keeps its own mapping, where `ErrThrottled` wins over `ErrUnavailable`.
- [ ] Name the constants: `routeTTL = 30 * time.Second` (lines 303, 400), `callTimeout = 30 * time.Second` (445), `routeAttempts = 5`.

**Verify:** `CGO_ENABLED=1 go test -race -count=3 ./internal/cluster`

### PR 13: `refactor(godo): split App.Start into build, bind and serve` (83 / 52)

**Risk:** Low. **Revert:** easy.

- [ ] In `godo.go`, extract from `Start`: `openPublisher`, `buildRuntime`, `bindListeners` and `serveLocked`. Cleanup stays in one reverse-ordered list, and every socket is still bound before any is served.
- [ ] Replace the four `alarm*`/`watch*` fields with two `*worker`:
  ```go
  type worker struct { cancel context.CancelFunc; done chan struct{} }
  func startWorker(run func(context.Context)) *worker
  func (w *worker) stop() // cancels and waits; nil is a no-op
  ```
  `Shutdown` cancels alarms before it waits for them (lines 570-576). Keep that order: expose `cancel` and `done` there instead of `stop`.
- [ ] Give both lease watchers one `leaseLost()` that calls `a.fail(durable.ErrFenced)` and `OnLeaseLoss`.

**Verify:** `CGO_ENABLED=1 go test -race . ./cmd/godo/...`

---

## Phase 5: Remove small duplication and hold the line

**Phase goal:** each rule has one home, and CI stops the large functions coming back.

### PR 14: `refactor(repo): give shared limits and checks one home`

**Risk:** Low. **Revert:** easy. One commit per item.

- [ ] `internal/store/keys.go`: add `MaxObjectBytes`, `IsSnapshot`, `Deletable`, `MaxAlarmShards`, with table tests that include `leader.json` and live heartbeats as **not** deletable. Use them in `s3api/client.go` and `azblob/azblob.go`; delete both `limit` copies.
- [ ] Use `MaxAlarmShards` at `actor/alarm.go:96`, `durable/publisher.go:148,247,545`, `durable/alarm.go`, `config.go:388`, `internal/config/alarms.go` and `keys.go:78,142`.
- [ ] `internal/ltxlog`: extract `checkHeader(ltx.Header) error`, `checkPageBlock(*bufio.Reader) error` and `checkPageOrder(h ltx.Header, prev, pgno uint32) error` from `compact.go:50-84` and `restore.go:80-118`. Keep the allocation guard before `DecodePage`, and test each check with a damaged header, block size and page order through both callers.
- [ ] `actor/actor.go:268-282`: call `eviction.Config.Defaults` instead of repeating it. Export `actor.DefaultDiskHigh = 7 << 30`; `internal/config/actor.go:152` uses the same value through a test, since it must not import `actor`.

**Verify:** `CGO_ENABLED=1 go test -race ./internal/... ./actor ./durable .`

### PR 15: `ci(repo): add a complexity limit and share setup steps`

**Risk:** Low. **Revert:** easy.

- [ ] Add `complexity.toml` with revive's `cognitive-complexity` and `cyclomatic`. Set each to the highest value left after PR 14, and note that it may only go down. Run it in `scripts/verify.sh lint` on `./...` of the root module, without tests.
- [ ] Move the duplicated kind and kubectl install (`ci.yml`, jobs `kind-smoke` and `kind`) to `.github/actions/setup-kind/action.yml`.
- [ ] Put the kind version in `scripts/kind/version`; read it in `test-kind.sh:35`, `test-kind-bench.sh:6`, `scripts/bench/sizing/run.sh:52` and the action.
- [ ] Derive module lists in `verify.sh`, `coverage.sh` and `run-validation.sh` from `go work edit -json`. `tools` is not in `go.work`; keep its explicit tidy check. Update the module rule in `AGENTS.md`.
- [ ] `AGENTS.md` says the fast suite takes under 15 s; it measured 35 s. Correct the number.

**Verify:** `./scripts/verify.sh lint`; raise one function above the limit and check that it fails.

---

## Dependencies

| PR | Needs | Why |
| --- | --- | --- |
| 5 | 3, 4 | Tests and suites must not depend on v1 |
| 6 | 5 | Describes the result |
| 7 | 5 | Fewer callers to change |
| 8 | 2, 7 | Same assertion; `durable` must have no anonymous assertion left |
| 9 | 5 | One publish path left to split |
| 10 | 2, 8 | Uses resolved capabilities |
| 14 | 5, 7, 8 | Same lines |
| 15 | 9–14 | Sets the limit from the result |

PRs 1, 2, 3, 12 and 13 can start at once.

## Not in this plan

Package layout, explicit configuration parsing and the large simulation tests are fine as they are.

## Open Questions

1. **Router drift (PR 12).** Should streams also check the failed peer, and should both skip themselves? *Default: keep today's behavior and name it.*
2. **Eviction policies.** Seven algorithms ship besides `static`. VISION 4 suggests fewer, but choosing needs benchmark evidence. *Default: separate decision.*
3. **`JOURNAL_INLINE`.** Keep it as a setting? It is the only way to test external deltas end to end. *Default: keep.*
