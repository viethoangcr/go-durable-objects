package alarmspike

import (
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func allAlgorithms() []func() Algorithm {
	return []func() Algorithm{
		func() Algorithm { return &BaselineAlgo{} },
		func() Algorithm { return NewA1EDFAdaptiveHorizon() },
		func() Algorithm { return NewA2PushFirstOwner() },
		func() Algorithm { return NewA3CursorAIMDScan() },
		func() Algorithm { return NewA4TimeFirstHybrid() },
		func() Algorithm { return NewA5AdaptiveDelivery() },
		func() Algorithm { return NewA6UnifiedAdaptive("A6a_unified_s3r2", true) },
		func() Algorithm { return NewA6UnifiedAdaptive("A6b_unified_azure", false) },
	}
}

// --- Core data structure invariant tests ---

func TestMinMaxHeapPropertyAndBoundedEviction(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 99))
	h := NewMinMaxHeap(64)
	ref := make(map[string]int64)

	for i := range 2000 {
		due := rng.Int64N(100_000)
		hint := fmt.Sprintf("h-%05d", i)
		h.Push(TimerEntry{Hint: hint, DueMs: due, Shard: i % AlarmShards})
		ref[hint] = due
	}
	if h.Len() != len(ref) {
		t.Fatalf("len=%d want %d", h.Len(), len(ref))
	}
	// Delete 500 random keys
	for i := range 500 {
		hint := fmt.Sprintf("h-%05d", i*3)
		if _, ok := h.Delete(hint); !ok {
			t.Fatalf("missing delete %s", hint)
		}
		delete(ref, hint)
	}
	// Verify alternating PopMin and PopMax match exact min/max in ref
	for len(ref) > 0 {
		if len(ref)%2 == 0 {
			got, ok := h.PopMin()
			if !ok {
				t.Fatal("empty")
			}
			var minDue int64 = 1 << 62
			for _, d := range ref {
				if d < minDue {
					minDue = d
				}
			}
			if got.DueMs != minDue {
				t.Fatalf("PopMin=%d want %d", got.DueMs, minDue)
			}
			delete(ref, got.Hint)
		} else {
			got, ok := h.PopMax()
			if !ok {
				t.Fatal("empty")
			}
			var maxDue int64 = -1
			for _, d := range ref {
				if d > maxDue {
					maxDue = d
				}
			}
			if got.DueMs != maxDue {
				t.Fatalf("PopMax=%d want %d", got.DueMs, maxDue)
			}
			delete(ref, got.Hint)
		}
	}
	if h.Bytes() != 0 {
		t.Fatalf("bytes leaked: %d", h.Bytes())
	}

	// Bounded EDF eviction: fill with 10 entries due at 5000, push urgent due at 100
	for i := range 10 {
		h.PushBounded(TimerEntry{Hint: fmt.Sprintf("late-%d", i), DueMs: 5000 + int64(i)}, 10, 0)
	}
	admitted, evicted, didEvict := h.PushBounded(TimerEntry{Hint: "urgent", DueMs: 100}, 10, 0)
	if !admitted || !didEvict || evicted.DueMs != 5009 {
		t.Fatalf("expected eviction of 5009, got admitted=%v didEvict=%v evicted=%+v", admitted, didEvict, evicted)
	}
	top, _ := h.PeekMin()
	if top.Hint != "urgent" {
		t.Fatalf("expected urgent at min, got %+v", top)
	}
	// Pushing even later entry (due 9000) must be rejected without evicting earlier entries
	admitted, _, didEvict = h.PushBounded(TimerEntry{Hint: "very-late", DueMs: 9000}, 10, 0)
	if admitted || didEvict {
		t.Fatalf("expected reject for very-late, got admitted=%v didEvict=%v", admitted, didEvict)
	}
}

func TestSingleTimerWheelSynctest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var fired atomic.Int64
		var urgentFiredAt atomic.Int64
		base := time.Now()
		w := NewSingleTimerWheel(100, 0, func(e TimerEntry) {
			fired.Add(1)
			if e.Hint == "urgent" {
				urgentFiredAt.Store(time.Since(base).Milliseconds())
			}
		})
		defer w.Stop()
		// Fill 100 slots with alarms due in 10 minutes
		for i := range 100 {
			w.Set(TimerEntry{Hint: fmt.Sprintf("later-%d", i), DueMs: base.Add(10 * time.Minute).UnixMilli()})
		}
		// Inject urgent alarm due in 1 second: must evict one 10m timer and fire at 1s!
		admitted, _, didEvict := w.Set(TimerEntry{Hint: "urgent", DueMs: base.Add(time.Second).UnixMilli()})
		if !admitted || !didEvict {
			t.Fatalf("expected urgent admission via EDF eviction")
		}
		time.Sleep(1500 * time.Millisecond)
		if fired.Load() != 1 || urgentFiredAt.Load() > 1100 {
			t.Fatalf("urgent not fired on time: fired=%d at=%dms", fired.Load(), urgentFiredAt.Load())
		}
		// Cancel a pending timer
		if !w.Drop("later-0") {
			t.Fatal("failed to drop later-0")
		}
		time.Sleep(10 * time.Minute)
		// 100 total: 1 evicted + 1 dropped = 98 remaining + 1 urgent = 99
		if got := fired.Load(); got != 99 {
			t.Fatalf("fired=%d want 99", got)
		}
	})
}

func TestRingQueueNoBackingLeak(t *testing.T) {
	var q RingQueue[string]
	for i := range 5000 {
		q.Push(fmt.Sprintf("k-%d", i))
	}
	peakCap := q.Cap()
	for i := range 100_000 {
		q.Push(fmt.Sprintf("steady-%d", i))
		q.Pop()
	}
	if q.Cap() > peakCap*2 {
		t.Fatalf("ring buffer grew unboundedly: peak=%d now=%d", peakCap, q.Cap())
	}
	for q.Len() > 0 {
		q.Pop()
	}
	if q.Cap() > 256 {
		t.Fatalf("ring buffer failed to shrink after drain: cap=%d", q.Cap())
	}
}

// --- 12 Distributed Correctness & Failure-Injection Scenarios (F1..F12) ---

func TestDistributedFailureMatrix(t *testing.T) {
	for _, makeAlgo := range allAlgorithms() {
		algoName := makeAlgo().Name()
		t.Run(algoName, func(t *testing.T) {
			t.Run("F1_CrashMidTimer", func(t *testing.T) {
				sim := NewSim(101, makeAlgo(), DefaultNodeConfig())
				n1 := sim.AddNode(nil, nil)
				sim.AddNode(nil, nil)
				sim.AddNode(nil, nil)
				sim.RunUntil(sim.NowMs + 5_000)

				// Writer n1 schedules alarm due in 15s (locally timed on n1), then crashes at 3s.
				due := sim.NowMs + 15_000
				if _, err := sim.SetAlarm(n1.ID, "default", "cart-1", due); err != nil {
					t.Fatal(err)
				}
				sim.After(3_000, func() { sim.CrashNode(n1.ID) })
				sim.RunUntil(due + 60_000)

				m := sim.Metrics("F1", 75_000)
				if m.DeliveredAlarms != 1 || m.MissedAlarms != 0 {
					t.Fatalf("delivered=%d missed=%d", m.DeliveredAlarms, m.MissedAlarms)
				}
				if m.LagMaxMs > 45_000 {
					t.Fatalf("crash recovery lag too high: %.0fms", m.LagMaxMs)
				}
			})

			t.Run("F2_CrashMidDelivery", func(t *testing.T) {
				sim := NewSim(102, makeAlgo(), DefaultNodeConfig())
				sim.NSConfig["default"] = NamespaceBehavior{Handled: true, HandlerDurMs: 5_000}
				n1 := sim.AddNode(nil, nil)
				sim.AddNode(nil, nil)
				sim.AddNode(nil, nil)
				sim.RunUntil(sim.NowMs + 5_000)

				due := sim.NowMs + 5_000
				if _, err := sim.SetAlarm(n1.ID, "default", "job-1", due); err != nil {
					t.Fatal(err)
				}
				// Crash n1 halfway through the 5s handler execution.
				sim.At(due+2_000, func() { sim.CrashNode(n1.ID) })
				sim.RunUntil(due + 90_000)

				m := sim.Metrics("F2", 95_000)
				if m.DeliveredAlarms != 1 || m.MissedAlarms != 0 {
					t.Fatalf("expected clean redelivery after crash mid-handler: delivered=%d missed=%d", m.DeliveredAlarms, m.MissedAlarms)
				}
			})

			t.Run("F3_CutOffSaveOrphanHint", func(t *testing.T) {
				sim := NewSim(103, makeAlgo(), DefaultNodeConfig())
				n1 := sim.AddNode(nil, nil)
				sim.RunUntil(sim.NowMs + 2_000)

				// Create actor first so manifest exists with Transition=2.
				if _, err := sim.SetAlarm(n1.ID, "default", "a1", sim.NowMs+3600_000); err != nil {
					t.Fatal(err)
				}
				if err := sim.CancelAlarm(n1.ID, "default", "a1"); err != nil {
					t.Fatal(err)
				}
				// Inject orphan hint matching current Transition (simulating crash between hint PUT and CAS).
				raw, _, _ := sim.Store.Get(n1.ID, sim.NowMs, ActorKey{NS: "default", ID: "a1"}.LeaderKey())
				_ = raw
				mObj, _, _ := sim.loadOrInitManifest(n1.ID, ActorKey{NS: "default", ID: "a1"})
				orphanDue := sim.NowMs + 2_000
				orphanHint := sim.formatHint(n1, ActorShard("default", "a1"), orphanDue, "default", "a1", mObj.Generation)
				_, _, _ = sim.Store.PutIfAbsent(n1.ID, sim.NowMs, orphanHint, fmt.Sprintf("%d", mObj.Transition))
				n1.Algo.OnUnconfirmedAlarm(n1, orphanHint, orphanDue)

				// Advance 10 minutes: orphan must NOT fire, must NOT be deleted while transition unchanged!
				sim.RunUntil(sim.NowMs + 10*60_000)
				if len(sim.Deliveries) != 0 {
					t.Fatalf("orphan hint wrongly executed alarm!")
				}
				if _, _, err := sim.Store.Get(n1.ID, sim.NowMs, orphanHint); err != nil {
					t.Fatalf("unsettled orphan hint was prematurely deleted: %v", err)
				}
				// Measure GETs over next 30 minutes: must NOT spin every 5s!
				getsBefore := sim.Store.Stats().GetOps
				sim.RunUntil(sim.NowMs + 30*60_000)
				getsAfter := sim.Store.Stats().GetOps - getsBefore
				if getsAfter > 20 {
					t.Fatalf("unsettled orphan hint caused poll storm: %d GETs in 30m", getsAfter)
				}
			})

			t.Run("F4_AmbiguousCommitOutcomeUnknown", func(t *testing.T) {
				for _, applied := range []bool{true, false} {
					name := "applied"
					if !applied {
						name = "rejected"
					}
					t.Run(name, func(t *testing.T) {
						sim := NewSim(104, makeAlgo(), DefaultNodeConfig())
						n1 := sim.AddNode(nil, nil)
						sim.AddNode(nil, nil)
						sim.RunUntil(sim.NowMs + 5_000)

						k := ActorKey{NS: "default", ID: "ambig"}
						sim.Store.LoseNextCAS[k.LeaderKey()] = true
						sim.Store.LoseCASApplies = applied
						due := sim.NowMs + 10_000
						_, err := sim.SetAlarm(n1.ID, "default", "ambig", due)
						if err == nil {
							t.Fatal("expected ErrOutcomeUnknown")
						}
						sim.RunUntil(due + 30_000)
						want := int64(0)
						if applied {
							want = 1
						}
						if int64(len(sim.Deliveries)) != want {
							t.Fatalf("applied=%v: delivered=%d want %d", applied, len(sim.Deliveries), want)
						}
					})
				}
			})

			t.Run("F5_TimerBudgetSaturationUrgentAlarm", func(t *testing.T) {
				cfg := DefaultNodeConfig()
				cfg.TimerCap = 200
				cfg.TimerMaxBytes = 0 // enforce count cap cleanly
				sim := NewSim(105, makeAlgo(), cfg)
				n1 := sim.AddNode(nil, nil)
				sim.AddNode(nil, nil)
				sim.RunUntil(sim.NowMs + 5_000)

				// Saturate timer cap with 250 alarms due in 4 minutes!
				lateDue := sim.NowMs + 4*60_000
				for i := range 250 {
					_, _ = sim.SetAlarm(n1.ID, "default", fmt.Sprintf("late-%d", i), lateDue+int64(i))
				}
				// Now schedule 5 urgent alarms due in 2 seconds!
				urgentDue := sim.NowMs + 2_000
				urgentHints := make(map[string]bool)
				for i := range 5 {
					h, _ := sim.SetAlarm(n1.ID, "default", fmt.Sprintf("urgent-%d", i), urgentDue)
					urgentHints[h] = true
				}
				sim.RunUntil(lateDue + 90_000)

				m := sim.Metrics("F5", 6*60_000)
				if m.MissedAlarms != 0 || m.DeliveredAlarms != 255 {
					t.Fatalf("delivered=%d missed=%d", m.DeliveredAlarms, m.MissedAlarms)
				}
				var maxUrgentLag int64
				for _, d := range sim.Deliveries {
					if urgentHints[d.Hint] && d.LagMs > maxUrgentLag {
						maxUrgentLag = d.LagMs
					}
				}
				t.Logf("%s F5: maxUrgentLag=%dms lists=%d", algoName, maxUrgentLag, m.Store.ListOps)
				// Every adaptive approach (A1..A6) MUST deliver urgent alarms with ~0ms lag (zero priority inversion)!
				if algoName != "A0_baseline" && maxUrgentLag > 2_000 {
					t.Fatalf("priority inversion! urgent alarm lagged %dms", maxUrgentLag)
				}
			})

			t.Run("F6_AsymmetricNetworkPartitionOverflow", func(t *testing.T) {
				cfg := DefaultNodeConfig()
				cfg.TimerCap = 50
				cfg.TimerMaxBytes = 0
				sim := NewSim(106, makeAlgo(), cfg)
				n1 := sim.AddNode(nil, nil)
				n2 := sim.AddNode(nil, nil)
				sim.RunUntil(sim.NowMs + 5_000)

				// Partition peer-to-peer RPC between n1 and n2 while BOTH still reach object storage!
				sim.RPCBlocked[[2]int{n1.ID, n2.ID}] = true
				sim.RPCBlocked[[2]int{n2.ID, n1.ID}] = true

				// Saturate n1 with 80 alarms due in 2..3 minutes (forces overflow while partitioned from n2!).
				baseDue := sim.NowMs + 2*60_000
				for i := range 80 {
					_, _ = sim.SetAlarm(n1.ID, "default", fmt.Sprintf("part-%d", i), baseDue+int64(i*500))
				}
				// Also evict actors so n2 can claim/deliver or n1 self-fallback can deliver.
				for i := range 80 {
					sim.EvictActor(n1.ID, "default", fmt.Sprintf("part-%d", i))
				}
				// Run long enough that even baseline's 5m fallback scan completes (testing zero permanent loss).
				sim.RunUntil(baseDue + 6*60_000)

				m := sim.Metrics("F6", 9*60_000)
				if m.MissedAlarms != 0 || m.DeliveredAlarms != 80 {
					t.Fatalf("partition caused missed alarms: delivered=%d missed=%d", m.DeliveredAlarms, m.MissedAlarms)
				}
				t.Logf("%s F6: maxLag=%.0fms p99Lag=%.0fms lists=%d", algoName, m.LagMaxMs, m.LagP99Ms, m.Store.ListOps)
				if algoName != "A0_baseline" && m.LagMaxMs > 30_000 {
					t.Fatalf("partition overflow lag too high: %.0fms", m.LagMaxMs)
				}
			})

			t.Run("F7_RollingUpgradeMixedCluster", func(t *testing.T) {
				algo := makeAlgo()
				if algo.UsesTimeFirstKeys() {
					t.Skip("A4 changes key format (requires dual-read migration; documented in report)")
				}
				sim := NewSim(107, algo, DefaultNodeConfig())
				// Node 1 runs new adaptive algo; Node 2 runs legacy Baseline (5.5m writer horizon)!
				sim.AddNode(nil, algo)
				legacyCfg := DefaultNodeConfig()
				legacyCfg.LegacyMode = true
				nLegacy := sim.AddNode(&legacyCfg, &BaselineAlgo{})
				sim.RunUntil(sim.NowMs + 6_000)

				// Legacy node schedules alarm due in 10 minutes (> legacy 5.5m writer horizon, so legacy sets NO timer!).
				// New node owns shards and MUST detect legacy peer and scan within 5m so alarm is NOT 50m late!
				due := sim.NowMs + 10*60_000
				for i := range 20 {
					if _, err := sim.SetAlarm(nLegacy.ID, "default", fmt.Sprintf("roll-%d", i), due+int64(i*100)); err != nil {
						t.Fatal(err)
					}
				}
				sim.RunUntil(due + 60_000)

				m := sim.Metrics("F7", 12*60_000)
				if m.MissedAlarms != 0 || m.DeliveredAlarms != 20 {
					t.Fatalf("rolling upgrade lost alarms: delivered=%d missed=%d", m.DeliveredAlarms, m.MissedAlarms)
				}
				if m.LagMaxMs > 5_000 {
					t.Fatalf("rolling upgrade alarm was late: maxLag=%.0fms (expected ~0ms)", m.LagMaxMs)
				}
			})

			t.Run("F8_StorageThrottle503Recovery", func(t *testing.T) {
				sim := NewSim(108, makeAlgo(), DefaultNodeConfig())
				n1 := sim.AddNode(nil, nil)
				sim.AddNode(nil, nil)
				sim.RunUntil(sim.NowMs + 5_000)

				due := sim.NowMs + 20_000
				for i := range 30 {
					_, _ = sim.SetAlarm(n1.ID, "default", fmt.Sprintf("thr-%d", i), due+int64(i*50))
				}
				// Inject 15-second storage 503 outage across the due window!
				sim.At(due-2_000, func() {
					sim.Store.ThrottleUntilMs = due + 13_000
					sim.Store.ThrottleList = true
				})
				sim.RunUntil(due + 90_000)

				m := sim.Metrics("F8", 2*60_000)
				if m.MissedAlarms != 0 || m.DeliveredAlarms != 30 {
					t.Fatalf("503 outage lost alarms: delivered=%d missed=%d", m.DeliveredAlarms, m.MissedAlarms)
				}
			})

			t.Run("F9_ScaleJoinAndDrainChurn", func(t *testing.T) {
				sim := NewSim(109, makeAlgo(), DefaultNodeConfig())
				n1 := sim.AddNode(nil, nil)
				n2 := sim.AddNode(nil, nil)
				sim.AddNode(nil, nil)
				sim.RunUntil(sim.NowMs + 5_000)

				// Schedule 60 alarms across next 15 minutes
				for i := range 60 {
					due := sim.NowMs + int64(10_000+i*12_000)
					_, _ = sim.SetAlarm(n1.ID, "default", fmt.Sprintf("churn-%d", i), due)
				}
				// Scale up 3 nodes, drain n1, drain n2, add another node!
				sim.After(30_000, func() { sim.AddNode(nil, nil) })
				sim.After(60_000, func() { sim.AddNode(nil, nil) })
				sim.After(90_000, func() { sim.DrainNode(n1.ID) })
				sim.After(180_000, func() { sim.DrainNode(n2.ID) })
				sim.After(240_000, func() { sim.AddNode(nil, nil) })

				sim.RunUntil(sim.NowMs + 20*60_000)
				m := sim.Metrics("F9", 20*60_000)
				if m.MissedAlarms != 0 || m.DeliveredAlarms != 60 {
					t.Fatalf("churn lost alarms: delivered=%d missed=%d", m.DeliveredAlarms, m.MissedAlarms)
				}
			})

			t.Run("F10_ConcurrentReplaceDebounceStorm", func(t *testing.T) {
				sim := NewSim(110, makeAlgo(), DefaultNodeConfig())
				n1 := sim.AddNode(nil, nil)
				sim.AddNode(nil, nil)
				sim.RunUntil(sim.NowMs + 5_000)

				// Rapidly replace the same actor's alarm 500 times; only the final alarm must execute!
				var finalDue int64
				for i := range 500 {
					finalDue = sim.NowMs + 30_000 + int64(i*10)
					if _, err := sim.SetAlarm(n1.ID, "default", "debounce-1", finalDue); err != nil {
						t.Fatal(err)
					}
				}
				sim.RunUntil(finalDue + 120_000)
				m := sim.Metrics("F10", 3*60_000)
				if m.DeliveredAlarms != 1 || m.MissedAlarms != 0 {
					t.Fatalf("debounce storm wrong delivery count: delivered=%d missed=%d", m.DeliveredAlarms, m.MissedAlarms)
				}
				if sim.Deliveries[0].DueMs != finalDue {
					t.Fatalf("wrong alarm fired: got %d want %d", sim.Deliveries[0].DueMs, finalDue)
				}
			})

			t.Run("F11_ClockSkew1Second", func(t *testing.T) {
				sim := NewSim(111, makeAlgo(), DefaultNodeConfig())
				cFast := DefaultNodeConfig()
				cFast.ClockSkewMs = +1_000 // 1s fast
				cSlow := DefaultNodeConfig()
				cSlow.ClockSkewMs = -1_000 // 1s slow
				nFast := sim.AddNode(&cFast, nil)
				nSlow := sim.AddNode(&cSlow, nil)
				sim.RunUntil(sim.NowMs + 5_000)

				due := sim.NowMs + 15_000
				// Slow node owns actor; fast node scans/triggers 2s early -> owner returns ErrClockEarly -> must retry!
				if _, err := sim.SetAlarm(nSlow.ID, "default", "skew-1", due); err != nil {
					t.Fatal(err)
				}
				_ = nFast
				sim.RunUntil(due + 30_000)
				m := sim.Metrics("F11", 60_000)
				if m.DeliveredAlarms != 1 || m.MissedAlarms != 0 {
					t.Fatalf("clock skew lost alarm: delivered=%d missed=%d", m.DeliveredAlarms, m.MissedAlarms)
				}
			})

			t.Run("F12_UnhandledNamespaceAndRetryExhaustion", func(t *testing.T) {
				sim := NewSim(112, makeAlgo(), DefaultNodeConfig())
				sim.NSConfig["default"] = NamespaceBehavior{Handled: true, HandlerDurMs: 5, FailTimes: 2}
				sim.NSConfig["legacy_unhandled"] = NamespaceBehavior{Handled: false, HandlerDurMs: 5}
				n1 := sim.AddNode(nil, nil)
				sim.AddNode(nil, nil)
				sim.RunUntil(sim.NowMs + 5_000)

				// Insert 50 overdue hints for unhandled namespace; must NOT block handled namespace!
				for i := range 50 {
					_, _ = sim.SetAlarm(n1.ID, "legacy_unhandled", fmt.Sprintf("u-%d", i), sim.NowMs+1_000)
				}
				// Insert handled alarm that fails twice (retries at +2s, +4s) and succeeds on 3rd attempt!
				due := sim.NowMs + 10_000
				if _, err := sim.SetAlarm(n1.ID, "default", "retry-ok", due); err != nil {
					t.Fatal(err)
				}
				sim.RunUntil(due + 120_000)
				m := sim.Metrics("F12", 130_000)
				if m.DeliveredAlarms != 1 || m.MissedAlarms != 0 {
					t.Fatalf("retry/unhandled failed: delivered=%d missed=%d", m.DeliveredAlarms, m.MissedAlarms)
				}
			})

			t.Run("F13_SingleNodeBootstrapScaleOut", func(t *testing.T) {
				// Regression test: Node 1 boots alone (0 alarms -> parks in single-node mode),
				// then Node 2 joins and schedules far-future alarms (> 2h) on shards still owned by Node 1!
				sim := NewSim(113, makeAlgo(), DefaultNodeConfig())
				sim.AddNode(nil, nil)
				sim.RunUntil(sim.NowMs + 10_000) // Node 1 completes idle scan alone

				n2 := sim.AddNode(nil, nil)
				sim.RunUntil(sim.NowMs + 5_000) // Node 1 discovers Node 2

				due := sim.NowMs + 3*3600_000
				for i := range 32 {
					_, _ = sim.SetAlarm(n2.ID, "default", fmt.Sprintf("boot-%d", i), due+int64(i*100))
					sim.EvictActor(n2.ID, "default", fmt.Sprintf("boot-%d", i))
				}
				sim.RunUntil(due + 60_000)
				m := sim.Metrics("F13", 4*3600_000)
				if m.MissedAlarms != 0 || m.DeliveredAlarms != 32 {
					t.Fatalf("bootstrap scale-out lost alarms: delivered=%d missed=%d", m.DeliveredAlarms, m.MissedAlarms)
				}
			})
		})
	}
}
