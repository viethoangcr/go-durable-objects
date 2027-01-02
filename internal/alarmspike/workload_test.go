package alarmspike

import (
	"fmt"
	"strings"
	"testing"
)

type workloadDef struct {
	id   string
	name string
	run  func(algo Algorithm) SimMetrics
}

func workloadMatrix() []workloadDef {
	return []workloadDef{
		{
			id: "W1", name: "idle_single_24h",
			run: func(algo Algorithm) SimMetrics {
				sim := NewSim(1001, algo, DefaultNodeConfig())
				sim.AddNode(nil, nil)
				const dur = 24 * 3600_000
				sim.RunUntil(sim.NowMs + dur)
				return sim.Metrics("W1_idle_single_24h", dur)
			},
		},
		{
			id: "W2", name: "idle_cluster4_24h",
			run: func(algo Algorithm) SimMetrics {
				sim := NewSim(1002, algo, DefaultNodeConfig())
				for range 4 {
					sim.AddNode(nil, nil)
				}
				const dur = 24 * 3600_000
				sim.RunUntil(sim.NowMs + dur)
				return sim.Metrics("W2_idle_cluster4_24h", dur)
			},
		},
		{
			id: "W3", name: "sparse_long_24h",
			run: func(algo Algorithm) SimMetrics {
				sim := NewSim(1003, algo, DefaultNodeConfig())
				nodes := make([]*Node, 4)
				for i := range 4 {
					nodes[i] = sim.AddNode(nil, nil)
				}
				sim.RunUntil(sim.NowMs + 5_000)
				start := sim.NowMs
				const dur = 24 * 3600_000
				// 1,000 actors set 1 alarm spread across 24h (mostly far-future > 1h), then evict.
				for i := range 1000 {
					n := nodes[i%4]
					at := start + int64(i)*int64(dur-120_000)/1000 + 60_000
					id := fmt.Sprintf("sp-%d", i)
					_, _ = sim.SetAlarm(n.ID, "default", id, at)
					sim.EvictActor(n.ID, "default", id)
				}
				sim.RunUntil(start + dur + 60_000)
				return sim.Metrics("W3_sparse_long_24h", dur)
			},
		},
		{
			id: "W4", name: "steady_moderate_1h",
			run: func(algo Algorithm) SimMetrics {
				sim := NewSim(1004, algo, DefaultNodeConfig())
				nodes := make([]*Node, 4)
				for i := range 4 {
					nodes[i] = sim.AddNode(nil, nil)
				}
				sim.RunUntil(sim.NowMs + 5_000)
				start := sim.NowMs
				const dur = 3600_000
				// 3,600 alarms over 1 hour (1/s), due 10s..20m ahead; half evicted after set.
				for i := range 3600 {
					schedAt := start + int64(i)*1_000
					n := nodes[i%4]
					lead := int64(10_000) + sim.RNG.Int64N(20*60_000)
					evict := i%2 == 0
					id := fmt.Sprintf("st-%d", i)
					sim.At(schedAt, func() {
						_, _ = sim.SetAlarm(n.ID, "default", id, schedAt+lead)
						if evict {
							sim.EvictActor(n.ID, "default", id)
						}
					})
				}
				sim.RunUntil(start + dur + 22*60_000)
				return sim.Metrics("W4_steady_moderate_1h", dur+22*60_000)
			},
		},
		{
			id: "W5", name: "burst_saturation_urgent",
			run: func(algo Algorithm) SimMetrics {
				cfg := DefaultNodeConfig()
				// Scale timer cap to 1,000 so a 5,000-alarm burst hits 5x per-node saturation
				// (same ratio as 500k alarms on a 100k cap) while running in milliseconds!
				cfg.TimerCap = 1000
				cfg.TimerMaxBytes = 0
				sim := NewSim(1005, algo, cfg)
				nodes := make([]*Node, 4)
				for i := range 4 {
					nodes[i] = sim.AddNode(nil, nil)
				}
				sim.RunUntil(sim.NowMs + 5_000)
				start := sim.NowMs
				sim.NSConfig["burst"] = NamespaceBehavior{Handled: true, HandlerDurMs: 5}
				sim.NSConfig["urgent"] = NamespaceBehavior{Handled: true, HandlerDurMs: 5}
				for _, n := range nodes {
					n.HandledNS["burst"] = true
					n.HandledNS["urgent"] = true
				}
				// 5,000 alarms due in 4..5m written quickly across 4 nodes -> overflows 1,000 cap!
				burstBase := start + 4*60_000
				for i := range 5000 {
					n := nodes[i%4]
					due := burstBase + int64(i%60_000)
					id := fmt.Sprintf("b-%d", i)
					_, _ = sim.SetAlarm(n.ID, "burst", id, due)
				}
				// Inject 200 urgent alarms due in 2 seconds across the next 3 minutes while saturated!
				for i := range 200 {
					at := start + 5_000 + int64(i)*800
					n := nodes[i%4]
					id := fmt.Sprintf("u-%d", i)
					sim.At(at, func() {
						_, _ = sim.SetAlarm(n.ID, "urgent", id, at+2_000)
					})
				}
				const dur = 12 * 60_000
				sim.RunUntil(start + dur)
				return sim.Metrics("W5_burst_saturation_urgent", dur)
			},
		},
		{
			id: "W6", name: "debounce_sliding_window",
			run: func(algo Algorithm) SimMetrics {
				sim := NewSim(1006, algo, DefaultNodeConfig())
				nodes := make([]*Node, 4)
				for i := range 4 {
					nodes[i] = sim.AddNode(nil, nil)
				}
				sim.RunUntil(sim.NowMs + 5_000)
				start := sim.NowMs
				// 500 actors reset their alarm 20 times in rapid bursts (10,000 updates, 95% superseded).
				for round := range 20 {
					at := start + int64(round)*200 // 2,500 updates/sec across cluster -> overflows 256-slot retiredHints!
					r := round
					sim.At(at, func() {
						for i := range 500 {
							n := nodes[i%4]
							due := at + 2*60_000 + int64(r*1_000) + int64(i*10)
							_, _ = sim.SetAlarm(n.ID, "default", fmt.Sprintf("db-%d", i), due)
						}
					})
				}
				const dur = 10 * 60_000
				sim.RunUntil(start + dur)
				return sim.Metrics("W6_debounce_sliding_window", dur)
			},
		},
		{
			id: "W7", name: "noisy_neighbor_isolation",
			run: func(algo Algorithm) SimMetrics {
				sim := NewSim(1007, algo, DefaultNodeConfig())
				sim.NSConfig["slow"] = NamespaceBehavior{Handled: true, HandlerDurMs: 60_000} // 60s slow external I/O!
				sim.NSConfig["fast"] = NamespaceBehavior{Handled: true, HandlerDurMs: 5}      // 5ms fast actor!
				nodes := make([]*Node, 4)
				for i := range 4 {
					nodes[i] = sim.AddNode(nil, nil)
				}
				sim.RunUntil(sim.NowMs + 5_000)
				start := sim.NowMs
				// Node 1 gets flooded with 200 slow alarms all due at start + 5s (exceeds 64 workers!).
				slowDue := start + 5_000
				for i := range 200 {
					_, _ = sim.SetAlarm(nodes[0].ID, "slow", fmt.Sprintf("slow-%d", i), slowDue)
				}
				// Meanwhile, fast alarms arrive on Node 1 continuously from start+6s to start+60s!
				for i := range 600 {
					at := start + 6_000 + int64(i)*90
					id := fmt.Sprintf("fast-%d", i)
					sim.At(at, func() {
						_, _ = sim.SetAlarm(nodes[0].ID, "fast", id, at+500)
					})
				}
				const dur = 6 * 60_000
				sim.RunUntil(start + dur)
				return sim.Metrics("W7_noisy_neighbor_isolation", dur)
			},
		},
		{
			id: "W8", name: "pod_pressure_overload",
			run: func(algo Algorithm) SimMetrics {
				cfg := DefaultNodeConfig()
				cfg.OverloadThreshold = 24 // node starts returning ErrOverloaded above 24 concurrent deliveries
				cfg.PodMemPressurePct = 82 // elevated pod memory pressure
				sim := NewSim(1008, algo, cfg)
				sim.NSConfig["default"] = NamespaceBehavior{Handled: true, HandlerDurMs: 60}
				nodes := make([]*Node, 4)
				for i := range 4 {
					nodes[i] = sim.AddNode(nil, nil)
				}
				sim.RunUntil(sim.NowMs + 5_000)
				start := sim.NowMs
				// 2,000 alarms burst over 10 seconds across 4 nodes (500 per node -> triggers overload if concurrency stays at 64!).
				for i := range 2000 {
					n := nodes[i%4]
					due := start + 5_000 + int64(i%10_000)
					_, _ = sim.SetAlarm(n.ID, "default", fmt.Sprintf("ov-%d", i), due)
				}
				const dur = 3 * 60_000
				sim.RunUntil(start + dur)
				return sim.Metrics("W8_pod_pressure_overload", dur)
			},
		},
		{
			id: "W9", name: "churn_crash_scale_1h",
			run: func(algo Algorithm) SimMetrics {
				sim := NewSim(1009, algo, DefaultNodeConfig())
				for range 3 {
					sim.AddNode(nil, nil)
				}
				sim.RunUntil(sim.NowMs + 5_000)
				start := sim.NowMs
				const dur = 3600_000
				// 1,800 alarms over 1 hour (0.5/s), due 30s..15m ahead.
				for i := range 1800 {
					at := start + int64(i)*2_000
					lead := int64(30_000) + sim.RNG.Int64N(15*60_000)
					id := fmt.Sprintf("ch-%d", i)
					sim.At(at, func() {
						alive := sim.AliveNodes()
						if len(alive) == 0 {
							return
						}
						n := alive[i%len(alive)]
						_, _ = sim.SetAlarm(n.ID, "default", id, at+lead)
					})
				}
				// 5 scale-ups, 2 abrupt crashes, 1 graceful drain across the hour!
				sim.At(start+5*60_000, func() { sim.AddNode(nil, nil) })
				sim.At(start+10*60_000, func() { sim.AddNode(nil, nil) })
				sim.At(start+15*60_000, func() { sim.AddNode(nil, nil) })
				sim.At(start+20*60_000, func() { sim.AddNode(nil, nil) })
				sim.At(start+25*60_000, func() { sim.AddNode(nil, nil) })
				sim.At(start+30*60_000, func() { sim.CrashNode(1) })
				sim.At(start+40*60_000, func() { sim.DrainNode(2) })
				sim.At(start+50*60_000, func() { sim.CrashNode(3) })

				sim.RunUntil(start + dur + 20*60_000)
				return sim.Metrics("W9_churn_crash_scale_1h", dur+20*60_000)
			},
		},
		{
			id: "W10", name: "large_cluster_32nodes",
			run: func(algo Algorithm) SimMetrics {
				sim := NewSim(1010, algo, DefaultNodeConfig())
				nodes := make([]*Node, 32)
				for i := range 32 {
					nodes[i] = sim.AddNode(nil, nil)
				}
				sim.RunUntil(sim.NowMs + 6_000)
				start := sim.NowMs
				const dur = 30 * 60_000
				// 8,000 alarms across 32 nodes over 30m, due 5s..15m ahead.
				for i := range 8000 {
					at := start + int64(i)*200
					lead := int64(5_000) + sim.RNG.Int64N(15*60_000)
					n := nodes[i%32]
					id := fmt.Sprintf("lg-%d", i)
					sim.At(at, func() {
						_, _ = sim.SetAlarm(n.ID, "default", id, at+lead)
					})
				}
				sim.RunUntil(start + dur + 16*60_000)
				return sim.Metrics("W10_large_cluster_32nodes", dur+16*60_000)
			},
		},
		{
			id: "W11", name: "multipage_32k_burst",
			run: func(algo Algorithm) SimMetrics {
				// 32,000 alarms across 16 shards (~2,000 hints/shard = 3 LIST pages/shard)
				// scheduled in a 10m window on 4 nodes with TimerCap=4,000 (16k cluster cap, 2x oversubscribed)
				// to measure exact multi-page Walk vs StartAfter cursor savings!
				cfg := DefaultNodeConfig()
				cfg.TimerCap = 4_000
				cfg.TimerMaxBytes = 0
				sim := NewSim(1011, algo, cfg)
				nodes := make([]*Node, 4)
				for i := range 4 {
					nodes[i] = sim.AddNode(nil, nil)
				}
				sim.RunUntil(sim.NowMs + 5_000)
				start := sim.NowMs
				for i := range 32_000 {
					n := nodes[i%4]
					due := start + 3*60_000 + int64(i%480_000) // spread across 3m..11m
					_, _ = sim.SetAlarm(n.ID, "default", fmt.Sprintf("mp-%d", i), due)
				}
				const dur = 18 * 60_000
				sim.RunUntil(start + dur)
				return sim.Metrics("W11_multipage_32k_burst", dur)
			},
		},
	}
}

func TestWorkloadSimulationMatrix(t *testing.T) {
	algos := allAlgorithms()
	workloads := workloadMatrix()

	var sb strings.Builder
	for _, w := range workloads {
		fmt.Fprintf(&sb, "\n=== %s (%s) ===\n", w.id, w.name)
		fmt.Fprintf(&sb, "%-24s %7s %7s %7s %8s %8s %8s %8s %8s %6s %6s %7s %7s %7s\n",
			"Algorithm", "LISTs", "PUTs", "GETs", "R2$/mo", "S3$/mo", "p50Lag", "p99Lag", "maxLag", "Miss", "Ovld", "Stale", "RPCs", "PeakKB")
		for _, makeAlgo := range algos {
			algo := makeAlgo()
			m := w.run(algo)
			if m.MissedAlarms != 0 {
				t.Errorf("%s / %s missed %d alarms (delivered %d / %d)", w.id, algo.Name(), m.MissedAlarms, m.DeliveredAlarms, m.ExpectedDeliveries)
			}
			extra := ""
			if w.id == "W5" {
				extra = fmt.Sprintf(" [urgent_p99=%s]", FmtMs(m.NSLagP99Ms["urgent"]))
			} else if w.id == "W7" {
				extra = fmt.Sprintf(" [fast_p99=%s slow_p99=%s]", FmtMs(m.NSLagP99Ms["fast"]), FmtMs(m.NSLagP99Ms["slow"]))
			}
			fmt.Fprintf(&sb, "%-24s %7d %7d %7d %8.2f %8.2f %8s %8s %8s %6d %6d %7d %7d %7d%s\n",
				algo.Name(),
				m.Store.ListOps, m.Store.PutOps, m.Store.GetOps,
				m.R2MonthlyUSD, m.S3MonthlyUSD,
				FmtMs(m.LagP50Ms), FmtMs(m.LagP99Ms), FmtMs(m.LagMaxMs),
				m.MissedAlarms, m.OverloadErrors, m.StaleChecks, m.PeerRPCs,
				m.PeakTimerBytes/1024, extra)
		}
	}
	t.Log(sb.String())
}
