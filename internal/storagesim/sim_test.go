package storagesim

import (
	"math/rand/v2"
	"os"
	"testing"
)

func simDays() int {
	if os.Getenv("STORAGE_SIM_FULL") == "1" {
		return 30
	}
	return 1
}

func TestExperiment3ArchetypeMatrix(t *testing.T) {
	days := simDays()
	cloud := cloudR2()
	archetypes := buildArchetypes()

	// Pre-generate deterministic event streams once per archetype so all policies
	// replay the exact same workload.
	eventMap := make(map[string][]writeEvent, len(archetypes))
	for i, a := range archetypes {
		// In fast mode, cap S7 (queue_churn) & S2 (counter) to 7 days cleanly.
		// In full mode, cap ultra-high-rate S7 at 7 days (projected to 30d) so suite finishes in <10s.
		aDays := days
		if (a.id == "S2" || a.id == "S7") && days > 7 {
			aDays = 7
		}
		rng := rand.New(rand.NewPCG(uint64(1000+i), uint64(2000+i)))
		eventMap[a.id] = a.eventGen(rng, aDays)
	}

	windows := []int{0, 7}
	if days >= 30 {
		windows = append(windows, 30)
	}

	for _, pitrDays := range windows {
		t.Logf("\n=== Experiment 3: 8-Archetype Matrix (R2, %d-day sim, PITR=%dd) ===", days, pitrDays)
		t.Logf("%-20s %-22s %8s %8s %6s %9s %9s %7s %7s %7s %8s %8s",
			"archetype", "policy", "PUTs", "GETs", "snaps", "avg_MiB", "snapUpMiB", "p50ms", "p99ms", "coldMS", "expMS", "$/mo")
		for _, a := range archetypes {
			aDays := days
			if (a.id == "S2" || a.id == "S7") && days > 7 {
				aDays = 7
			}
			ev := eventMap[a.id]
			for _, pol := range allPolicies {
				r := runSimulation(a, pol, cloud, pitrDays, aDays, ev)
				t.Logf("%-20s %-22s %8d %8d %6d %9.2f %9.2f %7.0f %7.0f %7.0f %8.0f %8.4f",
					r.archetype, r.policy, r.puts, r.gets, r.snapshots,
					r.avgBytes/mib, float64(r.snapBytesUp)/mib,
					r.writeP50MS, r.writeP99MS, r.coldStartMS, r.pitrExportMS, r.monthlyUSD)
			}
		}
	}

	// Cross-cloud comparison for adaptive_tiered_mono vs current_static at PITR=7d.
	t.Logf("\n=== Cross-Cloud Monthly Cost (PITR=7d, %d-day sim): current_static vs adaptive_tiered_mono ===", days)
	t.Logf("%-20s %12s %12s %12s %12s %12s %12s",
		"archetype", "R2_cur$", "R2_adp$", "S3_cur$", "S3_adp$", "Az_cur$", "Az_adp$")
	clouds := []cloudProfile{cloudR2(), cloudS3(), cloudAzure()}
	for _, a := range archetypes {
		aDays := days
		if (a.id == "S2" || a.id == "S7") && days > 7 {
			aDays = 7
		}
		ev := eventMap[a.id]
		var costs [6]float64
		for ci, cl := range clouds {
			costs[2*ci] = runSimulation(a, polCurrentStatic, cl, 7, aDays, ev).monthlyUSD
			costs[2*ci+1] = runSimulation(a, polAdaptiveTiered, cl, 7, aDays, ev).monthlyUSD
		}
		t.Logf("%-20s %12.4f %12.4f %12.4f %12.4f %12.4f %12.4f",
			a.id+"_"+a.name, costs[0], costs[1], costs[2], costs[3], costs[4], costs[5])
	}
}

func TestExperiment4RegimeShifts(t *testing.T) {
	cloud := cloudR2()
	compare := []policyID{polCurrentStatic, polLitestreamFixed, polAdaptiveTiered}

	// (a) Quiet cart suddenly bursting 20 writes/s for 10 min then going quiet again for 23h.
	t.Logf("\n=== Experiment 4a: Quiet -> 20w/s Burst (10m) -> Quiet (R2, PITR=7d) ===")
	archA := archetypeCart()
	var evA []writeEvent
	for i := range 30 {
		evA = append(evA, writeEvent{timeSec: float64(i * 1200)})
	}
	base := float64(36000)
	for i := range 12000 { // 20/s * 600s
		evA = append(evA, writeEvent{timeSec: base + float64(i)*0.05})
	}
	for i := range 30 {
		evA = append(evA, writeEvent{timeSec: base + 1200 + float64(i*1200)})
	}
	for _, pol := range compare {
		r := runSimulation(archA, pol, cloud, 7, 1, evA)
		t.Logf("%-22s PUTs=%-6d snaps=%-4d syncSeals=%-4d p50=%.0fms p99=%.0fms avg=%.2fMiB $/mo=%.4f",
			r.policy, r.puts, r.snapshots, r.syncSealCount, r.writeP50MS, r.writeP99MS, r.avgBytes/mib, r.monthlyUSD)
	}

	// (b) Tiny 100 KiB DB bulk-importing 64 MiB then deleting 95% and vacuuming back to 3 MiB.
	t.Logf("\n=== Experiment 4b: 100KiB -> 64MiB Bulk Import -> Shrink to 3MiB (R2, PITR=0d) ===")
	archB := archetypeAIAgent()
	archB.initialDBBytes = 100 * kib
	archB.finalDBBytes = 64 * mib
	var evB []writeEvent
	for i := range 64 {
		evB = append(evB, writeEvent{
			timeSec:    float64(i * 30),
			newDBBytes: int64(i+1) * mib,
			overrideB:  mib,
		})
	}
	for i := range 64 {
		evB = append(evB, writeEvent{
			timeSec:    float64(3600 + i*30),
			newDBBytes: max(3*mib, int64(64-i)*mib),
			overrideB:  16 * kib,
			isShrink:   i >= 20,
		})
	}
	for i := range 50 {
		evB = append(evB, writeEvent{
			timeSec:    float64(7200 + i*60),
			newDBBytes: 3 * mib,
			overrideB:  8 * kib,
		})
	}
	for _, pol := range compare {
		r := runSimulation(archB, pol, cloud, 0, 1, evB)
		t.Logf("%-22s PUTs=%-6d snaps=%-4d snapUp=%.2fMiB final=%.2fMiB avg=%.2fMiB $/mo=%.4f",
			r.policy, r.puts, r.snapshots, float64(r.snapBytesUp)/mib, float64(r.finalBytes)/mib, r.avgBytes/mib, r.monthlyUSD)
	}

	// (c) Network degradation: S3 healthy (60 MiB/s, 25ms) -> degraded (5 MiB/s, 200ms).
	t.Logf("\n=== Experiment 4c: Healthy S3 -> Degraded Link (5MiB/s, 200ms RTT, PITR=7d) ===")
	s3 := cloudS3()
	archC := archetypeChat()
	var evC []writeEvent
	for i := range 500 {
		ev := writeEvent{timeSec: float64(i * 15)}
		if i >= 200 {
			ev.overrideRTT = 200
			ev.overrideBW = 5
		}
		evC = append(evC, ev)
	}
	for _, pol := range compare {
		r := runSimulation(archC, pol, s3, 7, 1, evC)
		t.Logf("%-22s PUTs=%-6d snaps=%-4d syncSeals=%-4d p50=%.0fms p99=%.0fms expMS=%.0fms $/mo=%.4f",
			r.policy, r.puts, r.snapshots, r.syncSealCount, r.writeP50MS, r.writeP99MS, r.pitrExportMS, r.monthlyUSD)
	}
}
