package alarmspike

import (
	"errors"
	"math"
	"time"
)

const (
	adaptiveMinHorizonMs int64 = 15_000      // 15 s under extreme burst density
	adaptiveMaxHorizonMs int64 = 60 * 60_000 // 60 min when sparse/idle
	adaptiveMarginMs     int64 = 30_000      // 30 s safety margin between scan & due
	adaptiveLegacyCapMs  int64 = 5 * 60_000  // clamp scan interval to 5m when legacy 5.5m peers exist
	sentinelRetryMs      int64 = 2_000       // overflow notify retry interval
	minRetryBackoffMs    int64 = 1_000       // jittered backoff floor
	maxRetryBackoffMs    int64 = 30_000      // jittered backoff ceiling
	retiredPoolCap             = 65_536      // bounded deduped retired-hint queue
	maxRetiredWorkers          = 16
)

// adaptiveEngine is the shared modular runtime engine configured differently for A1..A6
// so each architectural dimension is cleanly isolated and fairly compared.
type engineOpts struct {
	name                 string
	useAdaptiveHorizon   bool // scale scan interval up to 60m & single-node exact sleep
	useAIMDHeteroHorizon bool // shrink per-shard horizon on multi-page scans / heap pressure
	useStartAfterCursor  bool // use Store.WalkFrom when supported
	useJoinDeltaRescan   bool // on pure join, scan only newly owned shards
	usePushFirstOwner    bool // A2: write-through push to shard owner
	useTimeFirstKeys     bool // A4: time-bucketed sparse single-prefix / dense shard hybrid
	useAdaptiveDelivery  bool // A5: FairEDF + GradientLimiter + JitteredBackoff + auto-scaled cleanup
}

// AdaptiveAlgo implements spikes A1 through A6 behind modular feature switches.
type AdaptiveAlgo struct {
	opts engineOpts
}

// NewA1EDFAdaptiveHorizon returns spike A1 (EDF Min-Max Heap + adaptive scan horizon).
func NewA1EDFAdaptiveHorizon() *AdaptiveAlgo {
	return &AdaptiveAlgo{opts: engineOpts{
		name:               "A1_edf_adaptive_horizon",
		useAdaptiveHorizon: true,
		useJoinDeltaRescan: true,
	}}
}

// NewA2PushFirstOwner returns spike A2 (write-through push to shard owner).
func NewA2PushFirstOwner() *AdaptiveAlgo {
	return &AdaptiveAlgo{opts: engineOpts{
		name:               "A2_push_first_owner",
		useAdaptiveHorizon: true,
		useJoinDeltaRescan: true,
		usePushFirstOwner:  true,
	}}
}

// NewA3CursorAIMDScan returns spike A3 (AIMD horizon + StartAfter cursor).
func NewA3CursorAIMDScan() *AdaptiveAlgo {
	return &AdaptiveAlgo{opts: engineOpts{
		name:                 "A3_cursor_aimd_scan",
		useAdaptiveHorizon:   true,
		useAIMDHeteroHorizon: true,
		useStartAfterCursor:  true,
		useJoinDeltaRescan:   true,
	}}
}

// NewA4TimeFirstHybrid returns spike A4 (time-bucketed sparse/dense hybrid keys).
func NewA4TimeFirstHybrid() *AdaptiveAlgo {
	return &AdaptiveAlgo{opts: engineOpts{
		name:               "A4_time_first_hybrid",
		useAdaptiveHorizon: true,
		useJoinDeltaRescan: true,
		useTimeFirstKeys:   true,
	}}
}

// NewA5AdaptiveDelivery returns spike A5 (fair bulkhead EDF + GradientLimiter + auto-scaled cleanup).
func NewA5AdaptiveDelivery() *AdaptiveAlgo {
	return &AdaptiveAlgo{opts: engineOpts{
		name:                "A5_adaptive_delivery",
		useAdaptiveDelivery: true,
	}}
}

// NewA6UnifiedAdaptive returns spike A6 (unified storage-compatible adaptive algorithm).
func NewA6UnifiedAdaptive(name string, allowStartAfter bool) *AdaptiveAlgo {
	return &AdaptiveAlgo{opts: engineOpts{
		name:                 name,
		useAdaptiveHorizon:   true,
		useAIMDHeteroHorizon: true,
		useStartAfterCursor:  allowStartAfter,
		useJoinDeltaRescan:   true,
		useAdaptiveDelivery:  true,
	}}
}

// Name returns the spike identifier.
func (a *AdaptiveAlgo) Name() string { return a.opts.name }

// UsesTimeFirstKeys reports whether this variant uses time-first hint keys.
func (a *AdaptiveAlgo) UsesTimeFirstKeys() bool { return a.opts.useTimeFirstKeys }

type adaptiveState struct {
	heap        *MinMaxHeap
	timerGen    int64 // single timer token for MinMaxHeap
	inFlight    map[string]TimerEntry
	fifoQueue   RingQueue[TimerEntry]
	fairQueue   *FairEDFQueue
	limiter     *GradientLimiter
	activeDeliv int

	// Per-shard scan & horizon state
	shardGen         [AlarmShards]int64
	shardHorizonMs   [AlarmShards]int64
	shardNextScanMs  [AlarmShards]int64
	shardLastScanMs  [AlarmShards]int64 // rate-limits notify-triggered re-scans when already scanning
	shardNextKnownMs [AlarmShards]int64 // earliest unscheduled hint seen in storage (single-node exact jump)
	shardCapped      [AlarmShards]bool  // true when last scan stopped early due to heap capacity
	localUncachedMs  [AlarmShards]int64 // earliest local uncached alarm written (single-node)
	cursorKey        [AlarmShards]string
	cursorMaxDueMs   [AlarmShards]int64
	cursorResetAtMs  [AlarmShards]int64

	// Distributed Overflow Sentinel (16 shards = 256 bytes):
	// Debounces burst sheds over 250ms so all durable writes complete before 1 coalesced
	// NotifyDue RPC is sent to the shard owner; retries + self-falls-back under partition.
	overflowDueMs  [AlarmShards]int64 // 0 = none; earliest un-notified/un-ACKed shed due time
	sentinelActive [AlarmShards]bool

	// A4 Time-first hybrid coordinator state
	tfDenseUntilMs   int64
	tfDenseStartHour uint64
	tfRootGen        int64

	// Retired hint cleanup
	retiredQueue   RingQueue[string]
	retiredSet     map[string]struct{}
	retiredWorkers int

	peakBytes int64
}

// InitNode initializes per-node timer heap, queues, limiter, and shard loops.
func (a *AdaptiveAlgo) InitNode(n *Node) {
	st := &adaptiveState{
		heap:       NewMinMaxHeap(1024),
		inFlight:   make(map[string]TimerEntry, 64),
		fairQueue:  NewFairEDFQueue(),
		limiter:    NewGradientLimiter(n.Cfg.BaseConcurrency, n.Cfg.MinConcurrency, n.Cfg.MaxConcurrency),
		retiredSet: make(map[string]struct{}, 256),
	}
	initHorizon := baseHorizonMs
	if a.opts.useAdaptiveHorizon {
		initHorizon = adaptiveMaxHorizonMs
	}
	for sh := range AlarmShards {
		st.shardHorizonMs[sh] = initHorizon
		st.shardNextKnownMs[sh] = math.MaxInt64
		st.localUncachedMs[sh] = math.MaxInt64
	}
	n.State = st

	if a.opts.useTimeFirstKeys {
		// Coordinator loop on shard-0 owner for sparse fast-path + per-shard loops for dense mode.
		n.Sim.After(n.Sim.RNG.Int64N(50), func() {
			a.runTimeFirstRootLoop(n, st, st.tfRootGen)
		})
	}
	for sh := range AlarmShards {
		shard := sh
		n.Sim.After(n.Sim.RNG.Int64N(50), func() {
			a.runShardLoop(n, st, shard, st.shardGen[shard])
		})
	}
}

// OnNodeStop stops timers and loops on node shutdown or crash.
func (a *AdaptiveAlgo) OnNodeStop(n *Node) {
	st := n.State.(*adaptiveState)
	st.timerGen++
	st.tfRootGen++
	for sh := range AlarmShards {
		st.shardGen[sh]++
		st.overflowDueMs[sh] = 0
		st.sentinelActive[sh] = false
	}
	st.heap = NewMinMaxHeap(16)
	clear(st.inFlight)
	st.activeDeliv = 0
}

func (a *AdaptiveAlgo) writerHorizonMs(n *Node) int64 {
	if !a.opts.useAdaptiveHorizon {
		return baseHorizonMs
	}
	return adaptiveMaxHorizonMs
}

func (a *AdaptiveAlgo) maxScanIntervalMs(n *Node, st *adaptiveState, shard int) int64 {
	if !a.opts.useAdaptiveHorizon {
		return baseScanIntervalMs
	}
	// Rolling upgrade safety (F7): if any live peer runs legacy 5.5m writer horizon,
	// never sleep longer than 5m!
	if n.HasLegacyPeer() {
		return adaptiveLegacyCapMs
	}
	h := adaptiveMaxHorizonMs
	if a.opts.useAIMDHeteroHorizon {
		h = st.shardHorizonMs[shard]
	}
	return max(h-adaptiveMarginMs, 5_000)
}

func (a *AdaptiveAlgo) scanHorizonMs(n *Node, st *adaptiveState, shard int) int64 {
	if !a.opts.useAdaptiveHorizon {
		return baseHorizonMs
	}
	if n.HasLegacyPeer() {
		return baseHorizonMs
	}
	if a.opts.useAIMDHeteroHorizon {
		return st.shardHorizonMs[shard]
	}
	return adaptiveMaxHorizonMs
}

func (a *AdaptiveAlgo) timerBudgetBytes(n *Node) int64 {
	if n.Cfg.TimerMaxBytes > 0 {
		return n.Cfg.TimerMaxBytes
	}
	return int64(n.Cfg.TimerCap) * 256
}

// setTimer inserts into the single-timer MinMaxHeap with EDF eviction of latest-due
// when saturated. If any alarm due within writerHorizon is shed, activates the
// Distributed Overflow Sentinel.
func (a *AdaptiveAlgo) setTimer(n *Node, st *adaptiveState, hint string, dueMs int64, fromScan bool) bool {
	if !n.Alive {
		return true
	}
	h, ok := ParseHint(hint)
	if !ok || !n.HandledNS[h.NS] {
		return true
	}
	if _, running := st.inFlight[hint]; running {
		return true
	}
	if st.heap.Has(hint) {
		return true
	}
	now := n.NowMs()
	horizon := a.writerHorizonMs(n)
	if fromScan {
		horizon = a.scanHorizonMs(n, st, h.Shard)
	}
	if dueMs-now > horizon {
		if !fromScan && n.IsSingleNode() {
			// Single-node exact jump: remember earliest uncached local alarm.
			if dueMs < st.localUncachedMs[h.Shard] {
				st.localUncachedMs[h.Shard] = dueMs
				a.rescheduleShardEarlier(n, st, h.Shard, dueMs-adaptiveMarginMs)
			}
		}
		return true
	}

	entry := TimerEntry{Hint: hint, Namespace: h.NS, Shard: h.Shard, DueMs: dueMs}
	maxCount := n.Cfg.TimerCap
	maxBytes := a.timerBudgetBytes(n)
	admitted, shed, didEvict := st.heap.PushBounded(entry, maxCount, maxBytes)
	a.trackPeak(st)

	if admitted {
		a.armSingleTimer(n, st)
	}

	if didEvict {
		// An existing later-due timer was evicted to make room for an urgent one!
		a.recordOverflow(n, st, shed.Shard, shed.DueMs)
	} else if !admitted {
		// New entry is >= maxDue in heap and did not fit.
		a.recordOverflow(n, st, entry.Shard, entry.DueMs)
		return false
	}
	return true
}

// recordOverflow guarantees I7 safety when a timer due within writerHorizon cannot stay in RAM.
func (a *AdaptiveAlgo) recordOverflow(n *Node, st *adaptiveState, shard int, shedDueMs int64) {
	if !n.Alive {
		return
	}
	// If single node, just pull this shard's next scan forward.
	if n.IsSingleNode() {
		if shedDueMs < st.localUncachedMs[shard] {
			st.localUncachedMs[shard] = shedDueMs
		}
		a.rescheduleShardEarlier(n, st, shard, shedDueMs-adaptiveMarginMs)
		return
	}
	// Reset cursor if our own shard evicted something before cursorMaxDueMs.
	if n.OwnsShard(shard) && st.cursorKey[shard] != "" && shedDueMs <= st.cursorMaxDueMs[shard] {
		st.cursorKey[shard] = ""
		st.cursorMaxDueMs[shard] = 0
	}
	// Coalesce burst overflows over 250ms (or 10ms if urgent) before sending ONE
	// guaranteed-after-write NotifyDue RPC to the shard owner!
	if st.overflowDueMs[shard] == 0 || shedDueMs < st.overflowDueMs[shard] {
		st.overflowDueMs[shard] = shedDueMs
	}
	if !st.sentinelActive[shard] {
		st.sentinelActive[shard] = true
		delay := int64(250)
		if shedDueMs-n.NowMs() < 5_000 {
			delay = 10
		}
		sh := shard
		n.Sim.After(delay, func() {
			a.runOverflowSentinel(n, st, sh)
		})
	}
}

func (a *AdaptiveAlgo) runOverflowSentinel(n *Node, st *adaptiveState, shard int) {
	if !n.Alive || st.overflowDueMs[shard] == 0 {
		st.sentinelActive[shard] = false
		return
	}
	dueMs := st.overflowDueMs[shard]
	ownerID := n.ShardOwner(shard)
	if a.opts.useTimeFirstKeys && n.NowMs() >= st.tfDenseUntilMs {
		ownerID = n.ShardOwner(0)
	}
	if ownerID != 0 && n.Sim.SendNotify(n, ownerID, shard, dueMs) {
		// Clear only if no earlier shed arrived during SendNotify.
		if st.overflowDueMs[shard] >= dueMs {
			st.overflowDueMs[shard] = 0
			st.sentinelActive[shard] = false
			return
		}
	}
	// Self-fallback under persistent asymmetric peer partition (F6):
	// if shed alarm is approaching due time and shard owner is unreachable, scan locally!
	if n.NowMs() >= dueMs-adaptiveMarginMs {
		st.overflowDueMs[shard] = 0
		_ = a.scanShard(n, st, shard, true)
		if st.overflowDueMs[shard] == 0 {
			st.sentinelActive[shard] = false
			return
		}
	}
	sh := shard
	n.Sim.After(sentinelRetryMs, func() {
		a.runOverflowSentinel(n, st, sh)
	})
}

// OnReceiveNotify handles a coalesced overflow notification from a peer.
func (a *AdaptiveAlgo) OnReceiveNotify(n *Node, shard int, earliestDueMs int64) bool {
	if !n.Alive || n.Draining {
		return false
	}
	st := n.State.(*adaptiveState)
	if !n.OwnsShard(shard) && !a.opts.useTimeFirstKeys {
		return false
	}
	if st.cursorKey[shard] != "" && earliestDueMs <= st.cursorMaxDueMs[shard] {
		st.cursorKey[shard] = ""
		st.cursorMaxDueMs[shard] = 0
	}
	if a.opts.useTimeFirstKeys {
		// Ensure dense shard scan runs if this node was awakened for an overflow!
		if earliestDueMs+60_000 > st.tfDenseUntilMs {
			st.tfDenseUntilMs = earliestDueMs + 60_000
		}
		if n.OwnsShard(0) {
			a.rescheduleTimeFirstRootEarlier(n, st, earliestDueMs-adaptiveMarginMs)
		}
	}
	a.rescheduleShardEarlier(n, st, shard, earliestDueMs-adaptiveMarginMs)
	return true
}

// OnReceivePushHint handles a write-through hint push from a writer node (A2).
func (a *AdaptiveAlgo) OnReceivePushHint(n *Node, hint string, dueMs int64) bool {
	if !n.Alive || n.Draining {
		return false
	}
	st := n.State.(*adaptiveState)
	h, ok := ParseHint(hint)
	if !ok || !n.OwnsShard(h.Shard) {
		return false
	}
	// Admit into shard owner's MinMaxHeap. If full & rejected, caller keeps local fallback.
	return a.setTimer(n, st, hint, dueMs, false)
}

func (a *AdaptiveAlgo) armSingleTimer(n *Node, st *adaptiveState) {
	if !n.Alive {
		return
	}
	top, ok := st.heap.PeekMin()
	if !ok {
		st.timerGen++
		return
	}
	st.timerGen++
	gen := st.timerGen
	wait := max(top.DueMs-n.NowMs(), 0)
	n.Sim.After(wait, func() {
		if !n.Alive || st.timerGen != gen {
			return
		}
		a.fireDueTimers(n, st)
	})
}

func (a *AdaptiveAlgo) fireDueTimers(n *Node, st *adaptiveState) {
	now := n.NowMs()
	for {
		top, ok := st.heap.PeekMin()
		if !ok || top.DueMs > now {
			break
		}
		entry, _ := st.heap.PopMin()
		if _, running := st.inFlight[entry.Hint]; running {
			continue
		}
		st.inFlight[entry.Hint] = entry
		if a.opts.useAdaptiveDelivery {
			st.fairQueue.Push(entry)
		} else {
			st.fifoQueue.Push(entry)
		}
	}
	a.trackPeak(st)
	a.armSingleTimer(n, st)
	a.maybeWakeCappedShards(n, st)
	a.pumpDeliveries(n, st)
}

// maybeWakeCappedShards triggers an immediate batch refill once heap occupancy drops
// below 75% capacity, replacing 1-second polling trickles with large batch refills.
func (a *AdaptiveAlgo) maybeWakeCappedShards(n *Node, st *adaptiveState) {
	if !n.Alive || a.opts.useTimeFirstKeys {
		return
	}
	heapUtil := float64(st.heap.Len()) / float64(max(n.Cfg.TimerCap, 1))
	byteUtil := float64(st.heap.Bytes()) / float64(max(a.timerBudgetBytes(n), 1))
	if max(heapUtil, byteUtil) > 0.75 {
		return
	}
	for sh := range AlarmShards {
		if st.shardCapped[sh] && n.OwnsShard(sh) {
			st.shardCapped[sh] = false
			st.shardGen[sh]++
			gen := st.shardGen[sh]
			shard := sh
			n.Sim.After(1, func() {
				a.runShardLoop(n, st, shard, gen)
			})
		}
	}
}

func (a *AdaptiveAlgo) deliveryConcurrencyLimit(n *Node, st *adaptiveState) int {
	if !a.opts.useAdaptiveDelivery {
		return n.Cfg.BaseConcurrency
	}
	return st.limiter.Limit(n.Cfg.PodMemPressurePct)
}

func (a *AdaptiveAlgo) queueLen(st *adaptiveState) int {
	if a.opts.useAdaptiveDelivery {
		return st.fairQueue.Len()
	}
	return st.fifoQueue.Len()
}

func (a *AdaptiveAlgo) popQueued(n *Node, st *adaptiveState, limit int) (TimerEntry, bool) {
	if a.opts.useAdaptiveDelivery {
		// Multi-tenant bulkhead: when >1 namespace is registered, cap any single
		// namespace at 75% of worker slots so a slow-handler flood never starves
		// fast alarms in other namespaces.
		maxPerNS := 0
		if len(n.HandledNS) > 1 {
			maxPerNS = max(4, (limit*3)/4)
		}
		return st.fairQueue.PopWithCap(maxPerNS)
	}
	return st.fifoQueue.Pop()
}

func (a *AdaptiveAlgo) pumpDeliveries(n *Node, st *adaptiveState) {
	for n.Alive {
		limit := a.deliveryConcurrencyLimit(n, st)
		if st.activeDeliv >= limit || a.queueLen(st) == 0 {
			break
		}
		entry, ok := a.popQueued(n, st, limit)
		if !ok {
			break
		}
		// If dropped while queued, skip cleanly.
		if _, still := st.inFlight[entry.Hint]; !still {
			continue
		}
		st.activeDeliv++
		if a.opts.useAdaptiveDelivery {
			st.fairQueue.OnStart(entry.Namespace)
		}
		curFlight := st.activeDeliv
		n.Sim.DeliverHint(n, entry.Hint, baseScanIntervalMs, func(rttMs float64, err error) {
			if !n.Alive {
				return
			}
			st.activeDeliv--
			if a.opts.useAdaptiveDelivery {
				st.fairQueue.OnComplete(entry.Namespace)
			}
			delete(st.inFlight, entry.Hint)

			if err != nil {
				if a.opts.useAdaptiveDelivery && (errors.Is(err, ErrOverloaded) || errors.Is(err, ErrThrottled)) {
					st.limiter.ObserveOverload()
				}
				var retryDelayMs int64
				if a.opts.useAdaptiveDelivery {
					if errors.Is(err, ErrClockEarly) {
						// Clock skew <= 1s: fast short retry instead of 5s stall!
						retryDelayMs = 200 + n.Sim.RNG.Int64N(300)
					} else {
						d := JitteredBackoff(entry.Retry, time.Duration(minRetryBackoffMs)*time.Millisecond, time.Duration(maxRetryBackoffMs)*time.Millisecond, n.Sim.RNG)
						retryDelayMs = d.Milliseconds()
					}
				} else {
					retryDelayMs = baseRetryMs
				}
				retryEntry := entry
				retryEntry.DueMs = n.NowMs() + retryDelayMs
				retryEntry.Retry++
				admitted, shed, didEvict := st.heap.PushBounded(retryEntry, n.Cfg.TimerCap, a.timerBudgetBytes(n))
				if admitted {
					a.armSingleTimer(n, st)
				}
				if didEvict {
					a.recordOverflow(n, st, shed.Shard, shed.DueMs)
				} else if !admitted {
					a.recordOverflow(n, st, retryEntry.Shard, retryEntry.DueMs)
				}
			} else if a.opts.useAdaptiveDelivery {
				st.limiter.ObserveSuccess(rttMs, curFlight)
			}
			a.trackPeak(st)
			a.pumpDeliveries(n, st)
		})
	}
}

func (a *AdaptiveAlgo) rescheduleShardEarlier(n *Node, st *adaptiveState, shard int, targetMs int64) {
	if !n.Alive || !n.OwnsShard(shard) {
		return
	}
	now := n.NowMs()
	// Cooldown: if this shard JUST scanned and is already capped, don't rescan faster
	// than once every 5s unless an alarm earlier than shardNextKnownMs arrived.
	if st.shardCapped[shard] && targetMs+adaptiveMarginMs >= st.shardNextKnownMs[shard] {
		return
	}
	minTarget := now + 200
	if st.shardLastScanMs[shard] > 0 && st.shardLastScanMs[shard]+2_000 > minTarget {
		minTarget = st.shardLastScanMs[shard] + 2_000
	}
	if targetMs < minTarget {
		targetMs = minTarget
	}
	if st.shardNextScanMs[shard] != 0 && targetMs >= st.shardNextScanMs[shard] {
		return
	}
	st.shardNextScanMs[shard] = targetMs
	st.shardGen[shard]++
	gen := st.shardGen[shard]
	n.Sim.After(max(targetMs-now, 1), func() {
		a.runShardLoop(n, st, shard, gen)
	})
}

func (a *AdaptiveAlgo) rescheduleTimeFirstRootEarlier(n *Node, st *adaptiveState, targetMs int64) {
	if !n.Alive || !n.OwnsShard(0) {
		return
	}
	now := n.NowMs()
	wait := max(targetMs-now, 200)
	st.tfRootGen++
	gen := st.tfRootGen
	n.Sim.After(wait, func() {
		a.runTimeFirstRootLoop(n, st, gen)
	})
}

func (a *AdaptiveAlgo) runShardLoop(n *Node, st *adaptiveState, shard int, gen int64) {
	if !n.Alive || st.shardGen[shard] != gen {
		return
	}
	// In A4 time-first mode, per-shard loops stay dormant while sparse root fast-path handles it.
	if a.opts.useTimeFirstKeys && n.NowMs() >= st.tfDenseUntilMs {
		st.shardNextScanMs[shard] = n.NowMs() + adaptiveMaxHorizonMs
		n.Sim.After(adaptiveMaxHorizonMs, func() {
			a.runShardLoop(n, st, shard, gen)
		})
		return
	}

	if !n.OwnsShard(shard) {
		// Non-owner wakes via OnMembersChanged; fallback check every 5m (not 5s!).
		wait := baseRetryMs
		if a.opts.useAdaptiveHorizon {
			wait = baseScanIntervalMs
		}
		st.shardNextScanMs[shard] = n.NowMs() + wait
		n.Sim.After(wait, func() {
			a.runShardLoop(n, st, shard, gen)
		})
		return
	}

	err := a.scanShard(n, st, shard, false)
	var wait int64
	if err != nil {
		if errors.Is(err, errScanCapped) {
			// Hysteresis refill: mark shard capped so maybeWakeCappedShards triggers a batch
			// refill once heap drops <= 75%; set safety timer right before nextDue so lag stays ~0ms!
			st.shardCapped[shard] = true
			now := n.NowMs()
			nextDue := st.shardNextKnownMs[shard]
			if nextDue < math.MaxInt64 {
				// Safety floor: wake 5s before uncovered alarm is due (min 5s between forced retries).
				wait = max(nextDue-now-5_000, baseRetryMs)
				wait = min(wait, baseScanIntervalMs)
			} else {
				wait = baseRetryMs
			}
		} else {
			// Transient storage failure: jittered retry
			if a.opts.useAdaptiveDelivery {
				wait = JitteredBackoff(1, 2*time.Second, 15*time.Second, n.Sim.RNG).Milliseconds()
			} else {
				wait = baseRetryMs
			}
		}
	} else if a.opts.useAdaptiveHorizon && n.IsSingleNode() {
		// Single-node exact next-due sleep: 0 idle LISTs!
		nextDue := min(st.shardNextKnownMs[shard], st.localUncachedMs[shard])
		if nextDue == math.MaxInt64 {
			// Completely empty & no local uncached alarms: sleep until a write wakes us!
			st.shardNextScanMs[shard] = math.MaxInt64
			return
		}
		wait = max(nextDue-n.NowMs()-adaptiveMarginMs, 1_000)
	} else {
		wait = a.maxScanIntervalMs(n, st, shard)
		// If we saw a known next hint earlier than maxScanInterval (e.g. after cap), honor it.
		if st.shardNextKnownMs[shard] < math.MaxInt64 {
			untilNext := max(st.shardNextKnownMs[shard]-n.NowMs()-adaptiveMarginMs, 1_000)
			if untilNext < wait {
				wait = untilNext
			}
		}
	}
	st.shardNextScanMs[shard] = n.NowMs() + wait
	n.Sim.After(wait, func() {
		a.runShardLoop(n, st, shard, gen)
	})
}

var errScanCapped = errors.New("scan reached timer capacity")

func (a *AdaptiveAlgo) scanShard(n *Node, st *adaptiveState, shard int, forceFull bool) error {
	now := n.NowMs()
	st.shardLastScanMs[shard] = now
	horizon := a.scanHorizonMs(n, st, shard)
	cutoff := now + horizon

	prefix := ShardPrefix(shard)
	if a.opts.useTimeFirstKeys {
		// Scan current and next hour bucket for this shard in dense mode.
		return a.scanTimeFirstShardDense(n, st, shard, now, cutoff)
	}

	startAfter := ""
	useCursor := a.opts.useStartAfterCursor && n.Cfg.SupportsStartAfter && !forceFull && !n.HasLegacyPeer()
	if useCursor {
		if now >= st.cursorResetAtMs[shard] {
			st.cursorKey[shard] = ""
			st.cursorMaxDueMs[shard] = 0
			st.cursorResetAtMs[shard] = now + adaptiveMaxHorizonMs
		}
		startAfter = st.cursorKey[shard]
	}

	var nextKnown int64 = math.MaxInt64
	var lastAdmittedKey string
	var lastAdmittedDue int64
	var hitCap bool
	var sawUnhandled bool

	pages, _, err := n.Sim.Store.WalkFrom(n.ID, n.Sim.NowMs, prefix, startAfter, func(key string) error {
		h, ok := ParseHint(key)
		if !ok {
			return nil
		}
		if h.DueMs > cutoff {
			nextKnown = h.DueMs
			return ErrStopWalk
		}
		if !n.HandledNS[h.NS] {
			sawUnhandled = true
			return nil
		}
		if !a.setTimer(n, st, key, h.DueMs, true) {
			hitCap = true
			nextKnown = h.DueMs
			return errScanCapped
		}
		lastAdmittedKey = key
		lastAdmittedDue = h.DueMs
		return nil
	})

	// Update single-node uncached watermark if we scanned past it.
	if nextKnown != math.MaxInt64 {
		st.shardNextKnownMs[shard] = nextKnown
	} else if !hitCap {
		st.shardNextKnownMs[shard] = math.MaxInt64
	}
	if !hitCap {
		st.shardCapped[shard] = false
	}
	if !hitCap && st.localUncachedMs[shard] <= cutoff {
		st.localUncachedMs[shard] = math.MaxInt64
	}

	// Update cursor if StartAfter enabled and no cap hit.
	if useCursor && err == nil && !hitCap && lastAdmittedKey != "" && !sawUnhandled {
		if lastAdmittedKey > st.cursorKey[shard] {
			st.cursorKey[shard] = lastAdmittedKey
			st.cursorMaxDueMs[shard] = lastAdmittedDue
		}
	} else if hitCap {
		// Keep cursor at lastAdmittedKey so next resumed scan skips already-loaded keys!
		if useCursor && lastAdmittedKey != "" && !sawUnhandled {
			st.cursorKey[shard] = lastAdmittedKey
			st.cursorMaxDueMs[shard] = lastAdmittedDue
		}
	}

	// AIMD horizon adaptation (A3 / A6): shrink horizon when pages > 1 or heap busy,
	// grow additively when sparse!
	if a.opts.useAIMDHeteroHorizon && (err == nil || errors.Is(err, errScanCapped)) {
		heapUtil := float64(st.heap.Len()) / float64(max(n.Cfg.TimerCap, 1))
		byteUtil := float64(st.heap.Bytes()) / float64(max(a.timerBudgetBytes(n), 1))
		util := max(heapUtil, byteUtil)
		cur := st.shardHorizonMs[shard]
		if hitCap || pages > 1 || util > 0.75 {
			st.shardHorizonMs[shard] = max(adaptiveMinHorizonMs, cur/2)
		} else if pages == 1 && util < 0.50 {
			st.shardHorizonMs[shard] = min(adaptiveMaxHorizonMs, cur+5*60_000)
		}
	}

	return err
}

// --- A4 Time-First Hybrid Root & Dense Shard Scanning ---

func (a *AdaptiveAlgo) runTimeFirstRootLoop(n *Node, st *adaptiveState, gen int64) {
	if !n.Alive || st.tfRootGen != gen {
		return
	}
	// Shard 0 owner acts as sparse root coordinator.
	if !n.OwnsShard(0) {
		n.Sim.After(baseScanIntervalMs, func() {
			a.runTimeFirstRootLoop(n, st, gen)
		})
		return
	}
	now := n.NowMs()
	if now < st.tfDenseUntilMs {
		// Currently in dense mode (all nodes scanning shards in parallel). Check back when dense ends.
		n.Sim.After(max(st.tfDenseUntilMs-now, 5_000), func() {
			a.runTimeFirstRootLoop(n, st, gen)
		})
		return
	}
	horizon := a.scanHorizonMs(n, st, 0)
	cutoff := now + horizon
	var nextKnown int64 = math.MaxInt64
	var earliestHour uint64 = uint64(max(now/3600_000, 0))
	sawHour := false
	dense := false

	pages, _, err := n.Sim.Store.Walk(n.ID, n.Sim.NowMs, "meta/alarms_tf/", func(key string) error {
		h, ok := ParseHint(key)
		if !ok {
			return nil
		}
		if !sawHour || h.HourBucket < earliestHour {
			earliestHour = h.HourBucket
			sawHour = true
		}
		// Keys are sorted by hour bucket first, then shard, then ms.
		// If hour bucket starts after cutoff, every remaining key is beyond cutoff!
		if int64(h.HourBucket)*3600_000 > cutoff {
			nextKnown = int64(h.HourBucket) * 3600_000
			return ErrStopWalk
		}
		if h.DueMs > cutoff {
			if h.DueMs < nextKnown {
				nextKnown = h.DueMs
			}
			return nil
		}
		if !n.HandledNS[h.NS] {
			return nil
		}
		if !a.setTimer(n, st, key, h.DueMs, true) {
			dense = true
			return errScanCapped
		}
		return nil
	})
	if pages > 1 || dense {
		a.enterTimeFirstDense(n, st, now, earliestHour, gen)
		return
	}
	if err != nil {
		n.Sim.After(baseRetryMs, func() { a.runTimeFirstRootLoop(n, st, gen) })
		return
	}
	wait, ok := a.nextTimeFirstRootWait(n, st, now, nextKnown)
	if !ok {
		return
	}
	n.Sim.After(wait, func() { a.runTimeFirstRootLoop(n, st, gen) })
}

func (a *AdaptiveAlgo) enterTimeFirstDense(n *Node, st *adaptiveState, now int64, earliestHour uint64, gen int64) {
	until := now + 15*60_000
	for _, peer := range n.Sim.AliveNodes() {
		pst, ok := peer.State.(*adaptiveState)
		if !ok {
			continue
		}
		pst.tfDenseUntilMs = until
		pst.tfDenseStartHour = earliestHour
		for sh := range AlarmShards {
			if peer.OwnsShard(sh) {
				pst.shardGen[sh]++
				g := pst.shardGen[sh]
				s := sh
				p := peer
				n.Sim.After(10, func() { a.runShardLoop(p, pst, s, g) })
			}
		}
	}
	n.Sim.After(15*60_000, func() { a.runTimeFirstRootLoop(n, st, gen) })
}

func (a *AdaptiveAlgo) nextTimeFirstRootWait(n *Node, st *adaptiveState, now, nextKnown int64) (int64, bool) {
	if !n.IsSingleNode() {
		return a.maxScanIntervalMs(n, st, 0), true
	}
	if nextKnown != math.MaxInt64 {
		return max(nextKnown-now-adaptiveMarginMs, 1_000), true
	}
	minLocal := int64(math.MaxInt64)
	for sh := range AlarmShards {
		if st.localUncachedMs[sh] < minLocal {
			minLocal = st.localUncachedMs[sh]
		}
	}
	if minLocal == math.MaxInt64 {
		return 0, false
	}
	return max(minLocal-now-adaptiveMarginMs, 1_000), true
}

func (a *AdaptiveAlgo) scanTimeFirstShardDense(n *Node, st *adaptiveState, shard int, now, cutoff int64) error {
	startHour := uint64(max(now/3600_000, 0))
	if st.tfDenseStartHour > 0 && st.tfDenseStartHour < startHour {
		startHour = st.tfDenseStartHour
	}
	endHour := uint64(cutoff / 3600_000)
	for hb := startHour; hb <= endHour; hb++ {
		prefix := "meta/alarms_tf/" + AscUint64(hb) + "/" + ShardPrefix(shard)[len("meta/alarms/"):]
		_, _, err := n.Sim.Store.Walk(n.ID, n.Sim.NowMs, prefix, func(key string) error {
			h, ok := ParseHint(key)
			if !ok {
				return nil
			}
			if h.DueMs > cutoff {
				return ErrStopWalk
			}
			if !n.HandledNS[h.NS] {
				return nil
			}
			if !a.setTimer(n, st, key, h.DueMs, true) {
				st.shardNextKnownMs[shard] = h.DueMs
				return errScanCapped
			}
			return nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// --- Lifecycle hooks ---

// OnAlarmReplaced schedules the new alarm and drops/retires the replaced hint.
func (a *AdaptiveAlgo) OnAlarmReplaced(n *Node, oldHint, newHint string, newDueMs int64) {
	st := n.State.(*adaptiveState)
	if newHint != "" {
		a.scheduleNewHint(n, st, newHint, newDueMs)
	}
	if oldHint != "" {
		// Drop from heap AND from queued deliveries (prevents wasted settleHint!).
		if _, removed := st.heap.Delete(oldHint); removed {
			a.armSingleTimer(n, st)
		}
		if a.opts.useAdaptiveDelivery {
			if _, ok := st.inFlight[oldHint]; ok {
				st.fairQueue.Drop(oldHint)
				delete(st.inFlight, oldHint)
			}
		}
		a.enqueueRetired(n, st, oldHint)
	}
}

func (a *AdaptiveAlgo) scheduleNewHint(n *Node, st *adaptiveState, hint string, dueMs int64) {
	if a.opts.useTimeFirstKeys && n.IsSingleNode() && dueMs-n.NowMs() > a.writerHorizonMs(n) {
		if h, ok := ParseHint(hint); ok && dueMs < st.localUncachedMs[h.Shard] {
			st.localUncachedMs[h.Shard] = dueMs
			a.rescheduleTimeFirstRootEarlier(n, st, dueMs-adaptiveMarginMs)
		}
		return
	}
	// A2: Push-first to shard owner when due within horizon!
	if a.opts.usePushFirstOwner && !n.IsSingleNode() && dueMs-n.NowMs() <= a.writerHorizonMs(n) {
		if h, ok := ParseHint(hint); ok {
			ownerID := n.ShardOwner(h.Shard)
			if ownerID != 0 && ownerID != n.ID {
				if n.Sim.SendPushHint(n, ownerID, hint, dueMs) {
					return // shard owner holds the single authoritative timer!
				}
			}
		}
	}
	a.setTimer(n, st, hint, dueMs, false)
}

func (a *AdaptiveAlgo) enqueueRetired(n *Node, st *adaptiveState, key string) {
	if a.opts.useAdaptiveDelivery {
		if _, dup := st.retiredSet[key]; dup {
			return
		}
		if st.retiredQueue.Len() >= retiredPoolCap {
			return
		}
		st.retiredSet[key] = struct{}{}
		st.retiredQueue.Push(key)
		// Auto-scale concurrent DELETE workers 1..16 based on queue depth!
		wantWorkers := min(maxRetiredWorkers, 1+st.retiredQueue.Len()/64)
		for st.retiredWorkers < wantWorkers {
			st.retiredWorkers++
			a.runRetiredWorker(n, st)
		}
		return
	}
	// Non-A5 uses baseline 256-slot single worker so gains are cleanly isolated.
	if st.retiredQueue.Len() < baseRetiredBuf {
		st.retiredQueue.Push(key)
		if st.retiredWorkers == 0 {
			st.retiredWorkers = 1
			a.runRetiredWorker(n, st)
		}
	}
}

func (a *AdaptiveAlgo) runRetiredWorker(n *Node, st *adaptiveState) {
	if !n.Alive {
		st.retiredWorkers = 0
		return
	}
	key, ok := st.retiredQueue.Pop()
	if !ok {
		st.retiredWorkers--
		return
	}
	delete(st.retiredSet, key)
	n.Sim.After(10, func() {
		if !n.Alive {
			st.retiredWorkers = 0
			return
		}
		_ = n.Sim.Store.Delete(n.ID, n.Sim.NowMs, key)
		a.runRetiredWorker(n, st)
	})
}

// OnUnconfirmedAlarm arms a timer for an unconfirmed CAS write.
func (a *AdaptiveAlgo) OnUnconfirmedAlarm(n *Node, hint string, dueMs int64) {
	st := n.State.(*adaptiveState)
	a.scheduleNewHint(n, st, hint, dueMs)
}

// OnActorTakeover arms a timer when an actor with a scheduled alarm is claimed.
func (a *AdaptiveAlgo) OnActorTakeover(n *Node, hint string, dueMs int64) {
	st := n.State.(*adaptiveState)
	a.scheduleNewHint(n, st, hint, dueMs)
}

// OnMembersChanged adjusts shard scanning when nodes join, drain, or crash.
func (a *AdaptiveAlgo) OnMembersChanged(n *Node, kind MemberEventKind, _ int, prevOwners, newOwners [AlarmShards]int) {
	st := n.State.(*adaptiveState)

	if a.opts.useTimeFirstKeys && n.OwnsShard(0) {
		if kind != MemberJoined || prevOwners[0] != n.ID {
			st.tfRootGen++
			g := st.tfRootGen
			n.Sim.After(1, func() { a.runTimeFirstRootLoop(n, st, g) })
		}
	}

	for sh := range AlarmShards {
		// On a pure JOIN, no node lost timers: only scan shards that newly moved to us,
		// PLUS wake any shard loop that had parked in single-node exact-sleep mode!
		// On CRASH or DRAIN, dead/draining node may have held local timers for ANY shard -> rescan all owned shards!
		shouldScan := false
		if !a.opts.useJoinDeltaRescan {
			shouldScan = true
		} else if kind == MemberJoined {
			if prevOwners[sh] != n.ID && newOwners[sh] == n.ID {
				shouldScan = true
			}
			// CRITICAL (F13): If this node transitioned from single-node (parked at MaxInt64)
			// to multi-node, restart periodic scanning on all owned shards!
			if newOwners[sh] == n.ID && !n.IsSingleNode() && st.shardNextScanMs[sh] == math.MaxInt64 {
				shouldScan = true
			}
			// If a legacy peer joined, ensure scan interval clamps down immediately!
			if n.HasLegacyPeer() && newOwners[sh] == n.ID && st.shardNextScanMs[sh] > n.NowMs()+adaptiveLegacyCapMs {
				shouldScan = true
			}
		} else {
			// Crash or Drain: reset StartAfter cursor and scan all owned shards!
			if newOwners[sh] == n.ID {
				st.cursorKey[sh] = ""
				st.cursorMaxDueMs[sh] = 0
				shouldScan = true
			}
		}
		if shouldScan {
			st.shardGen[sh]++
			gen := st.shardGen[sh]
			shard := sh
			n.Sim.After(1, func() {
				a.runShardLoop(n, st, shard, gen)
			})
		}
	}
}

func (a *AdaptiveAlgo) trackPeak(st *adaptiveState) {
	// Heap bytes + in-flight map + queue overhead (compact vs time.AfterFunc)
	bytes := st.heap.Bytes() + int64(len(st.inFlight))*128 + int64(a.queueLen(st))*80 + int64(len(st.retiredSet))*96
	if bytes > st.peakBytes {
		st.peakBytes = bytes
	}
}

// PeakTimerBytes returns the peak estimated memory usage of timers and queues on n.
func (a *AdaptiveAlgo) PeakTimerBytes(n *Node) int64 {
	st := n.State.(*adaptiveState)
	return st.peakBytes
}

// ActiveGoroutines returns the modeled goroutine count on n.
func (a *AdaptiveAlgo) ActiveGoroutines(n *Node) int {
	st := n.State.(*adaptiveState)
	// Single-timer wheel (1 goroutine) + owned shard scanners + retired workers + active deliveries
	owned := 0
	for sh := range AlarmShards {
		if n.OwnsShard(sh) {
			owned++
		}
	}
	if a.opts.useTimeFirstKeys && n.NowMs() >= st.tfDenseUntilMs {
		if n.OwnsShard(0) {
			owned = 1
		} else {
			owned = 0
		}
	}
	return 1 + owned + max(st.retiredWorkers, 1) + st.activeDeliv
}
