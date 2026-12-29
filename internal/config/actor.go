package config

import (
	"fmt"
	"time"
)

// ActorRuntime holds per-pod actor admission, read/write behavior, and disk
// reservation tuning.
type ActorRuntime struct {
	OpenFresh            bool
	LeaseBoundedReads    bool
	MaxActorsPerPod      int
	MaxDirtyActorsPerPod int
	MaxRequestsPerActor  int
	MaxStreamsPerPod     int
	DiskHighBytes        int64
	DiskLowBytes         int64
	IdleEvictDelay       time.Duration
	MaxTotalPendingBytes int
	MaxWait              time.Duration
	MaxPendingAge        time.Duration
	ActivationTimeout    time.Duration
	GrowthReserveBytes   int64
	RestoreReserveBytes  int64
	WriteBehindWindows   string
}

var (
	actorOpenFresh = boolSpec{
		name: "OPEN_FRESH", def: true, durableOnly: true,
		meaning: "Defer creating _do_requests until an actor's first mutation so cold reads skip a baseline PUT.",
		tuning:  "Leave at 1 in production; 0 writes a baseline when an actor is first opened, even by a read.",
	}
	actorLeaseBoundedReads = boolSpec{
		name: "LEASE_BOUNDED_READS", def: true, durableOnly: true,
		meaning: "Serve clean read-only groups locally while the monotonic lease is valid (0 GETs, bypasses GroupWindow).",
		tuning:  "Leave at 1 for sub-ms warm reads; set 0 only for strict audit workloads requiring live manifest GETs on every read.",
	}
	actorMaxActors = intSpec{
		name: "MAX_ACTORS_PER_POD", def: 4096, min: 256, max: 100000,
		meaning: "Maximum resident actors per pod (actor.Options library zero value remains 256).",
		tuning:  "Raise to 8192-16384 when many idle/pinned actors (e.g. active chatrooms) stay resident; budget RAM for hub + metadata.",
	}
	actorMaxRequests = intSpec{
		name: "MAX_REQUESTS_PER_ACTOR", def: 512, min: 16, max: 4096,
		meaning: "Per-actor mailbox queue depth (actor.Options library zero value remains 128).",
		tuning:  "Use 128-256 to fail fast (HTTP 429) on hot-actor spikes; 512+ to absorb Zipf bursts at higher tail latency.",
	}
	actorMaxStreams = intSpec{
		name: "MAX_STREAMS_PER_POD", def: 1024, min: 16, max: 100000,
		meaning: "Maximum concurrent WebSocket/gRPC streams per pod across both owner and proxy legs (library zero value stays 256).",
		tuning:  "Budget ~32 KiB steady (+ up to 256 KiB queued frames) and 1 FD per stream. On 2 GiB pods keep <=8192; with gateway muxing and sticky routing 16384-32768 fits 4 GiB+ pods. Ensure container nofile covers streams + 6 x MAX_OPEN_DBS_PER_POD.",
	}
	actorDiskHighMiB = intSpec{
		name: "DISK_HIGH_MIB", def: 0, min: 2080, max: 1048576, defText: "unset (auto: 7168 MiB)",
		meaning: "High-water mark for reserved/on-disk actor cache bytes per pod in MiB (unset uses actor.Options default 7 GiB).",
		tuning:  "Size below your emptyDir limit with headroom. When CachesImage is enabled (durable mode), each open writer reserves 4.5 x ACTOR_GROWTH_RESERVE_MIB plus 3 x DB size (e.g. 1000 empty writers reserve ~8.8 GiB at 2 MiB step or ~141 GiB at 32 MiB).",
	}
	actorDiskLowMiB = intSpec{
		name: "DISK_LOW_MIB", def: 0, min: 1, max: 1048575, defText: "unset (auto: 5/7 of high)",
		meaning: "Low-water mark that disk-pressure eviction targets in MiB (unset computes 5/7 of DISK_HIGH_MIB).",
		tuning:  "Must be strictly less than effective DISK_HIGH_MIB (7168 when unset). Keep 15-30% hysteresis gap below DISK_HIGH_MIB to avoid eviction thrash.",
	}
	actorIdleEvictSec = intSpec{
		name: "IDLE_EVICT_DELAY_S", def: 0, min: 10, max: 86400, defText: "unset (auto: 2x idle close)",
		meaning: "Static-mode idle delay before releasing an actor's lease and deleting local files (unset = 2 x IDLE_DB_CLOSE_DELAY_S).",
		tuning:  "Applies primarily to EVICTION_POLICY=static. Must be > IDLE_DB_CLOSE_DELAY_S. Raise to reduce cold restores on bursty polling workloads.",
	}
	actorMaxTotalPendingMiB = intSpec{
		name: "MAX_TOTAL_PENDING_MIB", def: 128, min: 8, max: 4096,
		meaning: "Pod-wide byte budget for queued pending request/response payloads before shedding with HTTP 429.",
		tuning:  "Size to roughly 5-15% of pod RAM limit so burst queues cannot OOM the container alongside SQLite page cache and stream buffers.",
	}
	actorMaxWaitMS = intSpec{
		name: "MAX_WAIT_MS", def: 5000, min: 100, max: 60000,
		meaning: "Maximum time a caller waits for admission/turn slot before failing with overload.",
		tuning:  "Lower (500-2000ms) for interactive APIs behind retryable gateways; keep 5000ms+ for tolerant batch callers.",
	}
	actorMaxPendingAgeSec = intSpec{
		name: "MAX_PENDING_AGE_S", def: 30, min: 1, max: 300,
		meaning: "Maximum age of queued mutations in an actor's commit pipeline before rejecting overload.",
		tuning:  "Must be > GROUP_COMMIT_WINDOW_MS. Keep aligned with client/HTTP WriteTimeout (35s default) so stale writes shed before timeout.",
	}
	actorActivationTimeoutSec = intSpec{
		name: "ACTIVATION_TIMEOUT_S", def: 21600, min: 5, max: 21600,
		meaning: "Timeout for cold actor activation/restore and pre-write maintenance (library zero value stays 900s); does not cap resident actor lifetime.",
		tuning:  "Keep high enough for large cold restores and maintenance; lower if you want stalled restores to fail fast.",
	}
	actorMaxDirty = intSpec{
		name: "MAX_DIRTY_ACTORS_PER_POD", def: 0, min: 1, durableOnly: true, defText: "unset (unlimited)",
		meaning: "Cap on simultaneously dirty write-behind actors per pod.",
		tuning:  "Set (e.g. 1024-2048) whenever WRITE_BEHIND_WINDOWS is enabled so dirty actors do not pin every DB handle.",
	}
	actorGrowthReserveMiB = intSpec{
		name: "ACTOR_GROWTH_RESERVE_MIB", def: 32, min: 2, max: 32,
		meaning: "Per-actor SQLite growth headroom reserved on open and after checkpoint.",
		tuning:  "Small actors (chat/counters) can use 2-4 MiB to fit more open DBs under DISK_HIGH_MIB; larger single-turn writes need 16-32 MiB to avoid extra checkpoints.",
	}
	actorRestoreReserveMiB = intSpec{
		name: "ACTOR_RESTORE_RESERVE_MIB", def: 0, min: 4, max: 1024, defText: "unset (auto)",
		meaning: "Stage-1 disk reservation per cold restore (unset uses 1 GiB in static, 16 MiB in non-static).",
		tuning:  "Leave unset for adaptive policies; set explicitly if your actors are consistently much larger than 16 MiB during restore.",
	}
	actorWriteBehindWindows = SettingDoc{
		Name: "WRITE_BEHIND_WINDOWS", Default: `"" (off)`, Range: `JSON map, e.g. {"counter":"2s"}`, DurableOnly: true,
		Meaning: "Per-namespace opt-in provisional write-behind flush target window.",
		Tuning:  "Leave empty for zero-loss synchronous CAS commits. Enable only when provisional replies (lost on abrupt SIGKILL) are acceptable.",
	}
)

func actorSettingDocs() []SettingDoc {
	return docsFor("Actor",
		actorOpenFresh, actorLeaseBoundedReads, actorMaxActors, actorMaxRequests,
		actorMaxStreams, actorDiskHighMiB, actorDiskLowMiB, actorIdleEvictSec,
		actorMaxTotalPendingMiB, actorMaxWaitMS, actorMaxPendingAgeSec, actorActivationTimeoutSec,
		actorMaxDirty, actorGrowthReserveMiB, actorRestoreReserveMiB, actorWriteBehindWindows,
	)
}

func loadActorRuntime(getenv func(string) string) (ActorRuntime, error) {
	var a ActorRuntime
	var err error
	if a.OpenFresh, err = actorOpenFresh.parse(getenv); err != nil {
		return ActorRuntime{}, err
	}
	if a.LeaseBoundedReads, err = actorLeaseBoundedReads.parse(getenv); err != nil {
		return ActorRuntime{}, err
	}
	if a.MaxDirtyActorsPerPod, err = actorMaxDirty.parse(getenv); err != nil {
		return ActorRuntime{}, err
	}
	if a.MaxActorsPerPod, err = actorMaxActors.parse(getenv); err != nil {
		return ActorRuntime{}, err
	}
	if a.MaxRequestsPerActor, err = actorMaxRequests.parse(getenv); err != nil {
		return ActorRuntime{}, err
	}
	if a.MaxStreamsPerPod, err = actorMaxStreams.parse(getenv); err != nil {
		return ActorRuntime{}, err
	}
	diskHighMiB, err := actorDiskHighMiB.parse(getenv)
	if err != nil {
		return ActorRuntime{}, err
	}
	diskLowMiB, err := actorDiskLowMiB.parse(getenv)
	if err != nil {
		return ActorRuntime{}, err
	}
	effectiveHighMiB := diskHighMiB
	if effectiveHighMiB == 0 {
		effectiveHighMiB = 7 << 10 // actor.DefaultDiskHigh in MiB
	}
	if diskLowMiB > 0 && diskLowMiB >= effectiveHighMiB {
		return ActorRuntime{}, fmt.Errorf("DISK_LOW_MIB (%d) must be less than DISK_HIGH_MIB (%d)", diskLowMiB, effectiveHighMiB)
	}
	a.DiskHighBytes = int64(diskHighMiB) << 20
	a.DiskLowBytes = int64(diskLowMiB) << 20
	idleEvictSec, err := actorIdleEvictSec.parse(getenv)
	if err != nil {
		return ActorRuntime{}, err
	}
	a.IdleEvictDelay = time.Duration(idleEvictSec) * time.Second
	maxTotalPendingMiB, err := actorMaxTotalPendingMiB.parse(getenv)
	if err != nil {
		return ActorRuntime{}, err
	}
	a.MaxTotalPendingBytes = maxTotalPendingMiB << 20
	maxWaitMS, err := actorMaxWaitMS.parse(getenv)
	if err != nil {
		return ActorRuntime{}, err
	}
	a.MaxWait = time.Duration(maxWaitMS) * time.Millisecond
	maxPendingAgeSec, err := actorMaxPendingAgeSec.parse(getenv)
	if err != nil {
		return ActorRuntime{}, err
	}
	a.MaxPendingAge = time.Duration(maxPendingAgeSec) * time.Second
	activationTimeoutSec, err := actorActivationTimeoutSec.parse(getenv)
	if err != nil {
		return ActorRuntime{}, err
	}
	a.ActivationTimeout = time.Duration(activationTimeoutSec) * time.Second
	growthMiB, err := actorGrowthReserveMiB.parse(getenv)
	if err != nil {
		return ActorRuntime{}, err
	}
	a.GrowthReserveBytes = int64(growthMiB) << 20
	restoreMiB, err := actorRestoreReserveMiB.parse(getenv)
	if err != nil {
		return ActorRuntime{}, err
	}
	a.RestoreReserveBytes = int64(restoreMiB) << 20
	a.WriteBehindWindows = getenv(actorWriteBehindWindows.Name)
	return a, nil
}
