// Package alarmspike implements runnable spikes, distributed fault-injection tests,
// and workload benchmarks comparing adaptive alarm algorithms for godo.
package alarmspike

import "errors"

// BaselineAlgo (A0) reproduces godo main's exact current alarm implementation:
//   - Fixed 5m scan interval, 5.5m horizon, 5s retry/non-owner poll
//   - Fixed 100k map[string]*time.Timer (reject-on-full, no EDF eviction)
//   - Fixed 64 FIFO delivery workers, fixed 5s retry delay
//   - Broadcast rescan of all 16 shards on ANY membership change (join/drain/crash)
//   - 256-slot retiredHints drop buffer drained by 1 background worker
type BaselineAlgo struct{}

const (
	baseScanIntervalMs int64 = 5 * 60_000
	baseHorizonMs      int64 = 5*60_000 + 30_000
	baseRetryMs        int64 = 5_000
	baseRetiredBuf           = 256
	baseBytesPerTimer  int64 = 352 // Go time.Timer + closure + map[string]*time.Timer + hint key
)

type baselineState struct {
	timers       map[string]int64 // hint -> timer generation token
	timerGen     int64
	due          []string // FIFO slice (models a.due = a.due[1:] behavior)
	inFlight     int
	shardGen     [AlarmShards]int64
	retired      []string
	retiredBusy  bool
	peakBytes    int64
	peakQueueCap int
}

// Name returns the algorithm identifier.
func (a *BaselineAlgo) Name() string { return "A0_baseline" }

// UsesTimeFirstKeys reports whether this algorithm uses time-first hint keys.
func (a *BaselineAlgo) UsesTimeFirstKeys() bool { return false }

// InitNode initializes per-node state and shard scanner loops.
func (a *BaselineAlgo) InitNode(n *Node) {
	st := &baselineState{
		timers: make(map[string]int64),
	}
	n.State = st
	for shard := range AlarmShards {
		sh := shard
		// Stagger initial shard scans slightly like goroutine startup.
		n.Sim.After(n.Sim.RNG.Int64N(50), func() {
			a.runShardLoop(n, st, sh, st.shardGen[sh])
		})
	}
}

// OnNodeStop cancels timers and loops when a node crashes or stops.
func (a *BaselineAlgo) OnNodeStop(n *Node) {
	st := n.State.(*baselineState)
	for sh := range AlarmShards {
		st.shardGen[sh]++
	}
	clear(st.timers)
	st.due = nil
	st.inFlight = 0
}

func (a *BaselineAlgo) setTimer(n *Node, st *baselineState, hint string, dueMs int64) bool {
	if !n.Alive {
		return true
	}
	h, ok := ParseHint(hint)
	if !ok || !n.HandledNS[h.NS] {
		return true
	}
	wait := dueMs - n.NowMs()
	if wait > baseHorizonMs {
		return true
	}
	if _, exists := st.timers[hint]; exists {
		return true
	}
	if len(st.timers) >= n.Cfg.TimerCap {
		return false // reject-on-full (no EDF eviction!)
	}
	st.timerGen++
	tok := st.timerGen
	st.timers[hint] = tok
	a.trackPeak(st)
	n.Sim.After(max(wait, 0), func() {
		if !n.Alive || st.timers[hint] != tok {
			return
		}
		a.fire(n, st, hint)
	})
	return true
}

func (a *BaselineAlgo) dropTimer(st *baselineState, hint string) {
	delete(st.timers, hint)
}

func (a *BaselineAlgo) fire(n *Node, st *baselineState, hint string) {
	if !n.Alive {
		return
	}
	st.due = append(st.due, hint)
	if cap(st.due) > st.peakQueueCap {
		st.peakQueueCap = cap(st.due)
	}
	a.trackPeak(st)
	a.pumpDeliveries(n, st)
}

func (a *BaselineAlgo) pumpDeliveries(n *Node, st *baselineState) {
	for st.inFlight < n.Cfg.BaseConcurrency && len(st.due) > 0 && n.Alive {
		hint := st.due[0]
		st.due = st.due[1:] // exact production slice pop
		st.inFlight++
		n.Sim.DeliverHint(n, hint, baseScanIntervalMs, func(_ float64, err error) {
			if !n.Alive {
				return
			}
			st.inFlight--
			if err != nil {
				// Fixed 5s retry delay.
				st.timerGen++
				tok := st.timerGen
				st.timers[hint] = tok
				n.Sim.After(baseRetryMs, func() {
					if !n.Alive || st.timers[hint] != tok {
						return
					}
					a.fire(n, st, hint)
				})
			} else {
				delete(st.timers, hint)
			}
			a.pumpDeliveries(n, st)
		})
	}
}

func (a *BaselineAlgo) runShardLoop(n *Node, st *baselineState, shard int, gen int64) {
	if !n.Alive || st.shardGen[shard] != gen {
		return
	}
	wait := baseRetryMs
	if n.OwnsShard(shard) {
		if err := a.scanShard(n, st, shard); err == nil {
			wait = baseScanIntervalMs
		}
	}
	n.Sim.After(wait, func() {
		a.runShardLoop(n, st, shard, gen)
	})
}

var errTooMany = errors.New("too many alarms")

func (a *BaselineAlgo) scanShard(n *Node, st *baselineState, shard int) error {
	now := n.NowMs()
	_, _, err := n.Sim.Store.Walk(n.ID, n.Sim.NowMs, ShardPrefix(shard), func(key string) error {
		h, ok := ParseHint(key)
		switch {
		case !ok:
		case h.DueMs > now+baseHorizonMs:
			return ErrStopWalk
		case !n.HandledNS[h.NS]:
		case !a.setTimer(n, st, key, h.DueMs):
			return errTooMany
		}
		return nil
	})
	return err
}

// OnAlarmReplaced arms the new timer and retires the replaced hint.
func (a *BaselineAlgo) OnAlarmReplaced(n *Node, oldHint, newHint string, newDueMs int64) {
	st := n.State.(*baselineState)
	if newHint != "" {
		a.setTimer(n, st, newHint, newDueMs)
	}
	if oldHint != "" {
		a.dropTimer(st, oldHint)
		// 256-slot non-blocking channel, 1 background worker (models 10ms DELETE RTT).
		if len(st.retired) < baseRetiredBuf {
			st.retired = append(st.retired, oldHint)
			if !st.retiredBusy {
				st.retiredBusy = true
				a.drainRetired(n, st)
			}
		}
	}
}

func (a *BaselineAlgo) drainRetired(n *Node, st *baselineState) {
	if !n.Alive || len(st.retired) == 0 {
		st.retiredBusy = false
		return
	}
	key := st.retired[0]
	st.retired = st.retired[1:]
	// Single goroutine DELETE takes ~10ms per object storage round trip.
	n.Sim.After(10, func() {
		if !n.Alive {
			st.retiredBusy = false
			return
		}
		_ = n.Sim.Store.Delete(n.ID, n.Sim.NowMs, key)
		a.drainRetired(n, st)
	})
}

// OnUnconfirmedAlarm arms a timer for an ambiguous CAS outcome.
func (a *BaselineAlgo) OnUnconfirmedAlarm(n *Node, hint string, dueMs int64) {
	st := n.State.(*baselineState)
	a.setTimer(n, st, hint, dueMs)
}

// OnActorTakeover arms a timer when an actor with a scheduled alarm is claimed.
func (a *BaselineAlgo) OnActorTakeover(n *Node, hint string, dueMs int64) {
	st := n.State.(*baselineState)
	a.setTimer(n, st, hint, dueMs)
}

// OnMembersChanged wakes all 16 shard loops on any membership change.
func (a *BaselineAlgo) OnMembersChanged(n *Node, _ MemberEventKind, _ int, _, _ [AlarmShards]int) {
	st := n.State.(*baselineState)
	// Baseline broadcasts wake to ALL 16 shard loops on ANY membership change.
	for sh := range AlarmShards {
		st.shardGen[sh]++
		gen := st.shardGen[sh]
		shard := sh
		n.Sim.After(1, func() {
			a.runShardLoop(n, st, shard, gen)
		})
	}
}

// OnReceiveNotify is unused by the baseline algorithm.
func (a *BaselineAlgo) OnReceiveNotify(_ *Node, _ int, _ int64) bool { return false }

// OnReceivePushHint is unused by the baseline algorithm.
func (a *BaselineAlgo) OnReceivePushHint(_ *Node, _ string, _ int64) bool { return false }

func (a *BaselineAlgo) trackPeak(st *baselineState) {
	bytes := int64(len(st.timers))*baseBytesPerTimer + int64(st.peakQueueCap)*16
	if bytes > st.peakBytes {
		st.peakBytes = bytes
	}
}

// PeakTimerBytes returns the peak estimated timer memory footprint on n.
func (a *BaselineAlgo) PeakTimerBytes(n *Node) int64 {
	st := n.State.(*baselineState)
	return st.peakBytes
}

// ActiveGoroutines returns the active goroutine count modeled on n.
func (a *BaselineAlgo) ActiveGoroutines(n *Node) int {
	st := n.State.(*baselineState)
	// 16 shard loops + 1 retiredHints cleaner + active delivery workers
	return AlarmShards + 1 + st.inFlight
}
