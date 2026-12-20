package eviction

import (
	"math"
	"math/rand/v2"
	"slices"
)

// actorProfile describes the physical size, restore latency, and pin/write behavior of a simulated actor.
type actorProfile struct {
	ID             uint64
	ActualSizeMB   float64
	ColdRestoreMS  float64
	RestoreGETs    int
	Pinned         bool
	WriteBehindSec float64
}

type simEvent struct {
	TimeSec  float64
	ActorID  uint64
	IsWrite  bool
	ExtMemMB float64
}

type simPodSpec struct {
	MaxOpenDBs       int
	MaxActors        int
	MaxDirtyActors   int
	DiskHighMB       float64
	DiskLowMB        float64
	GrowthReserveMB  float64
	MemLimitMB       float64
	FDLimit          int
	StaticIdleCloseS float64
	StaticIdleEvictS float64
}

type simScenario struct {
	ID           string
	Name         string
	UseCase      string
	Distribution string
	Pod          simPodSpec
	DurationSec  float64
	Profiles     map[uint64]actorProfile
	Events       []simEvent
	ExtMemCurve  func(tSec float64) float64
}

func makeZipfCDF(n int, s float64) []float64 {
	cdf := make([]float64, n)
	var sum float64
	for i := range n {
		sum += 1.0 / math.Pow(float64(i+1), s)
		cdf[i] = sum
	}
	for i := range n {
		cdf[i] /= sum
	}
	return cdf
}

func sampleCDF(rng *rand.Rand, cdf []float64) int {
	u := rng.Float64()
	lo, hi := 0, len(cdf)-1
	for lo < hi {
		mid := (lo + hi) / 2
		if cdf[mid] < u {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func defaultSimProfile(id uint64) actorProfile {
	return actorProfile{
		ID:            id,
		ActualSizeMB:  0.125,
		ColdRestoreMS: 35.0,
		RestoreGETs:   2,
	}
}

func defaultSimPod() simPodSpec {
	return simPodSpec{
		MaxOpenDBs:       120,
		MaxActors:        350,
		MaxDirtyActors:   80,
		DiskHighMB:       4096,
		DiskLowMB:        3072,
		GrowthReserveMB:  16,
		MemLimitMB:       4096,
		FDLimit:          8192,
		StaticIdleCloseS: 15,
		StaticIdleEvictS: 30,
	}
}

func buildSimScenarios() []simScenario {
	return []simScenario{
		simS1ZipfPlusScan(),
		simS2CohortPhaseShift(),
		simS3HeterogeneousCostSize(),
		simS4PeriodicTimerCliff(),
		simS5AbundanceSpikeRecovery(),
		simS6LoopingOverCapacity(),
		simS7OneShotWebhookStorm(),
		simS8WriteHeavyDirtyPinned(),
	}
}

func simS1ZipfPlusScan() simScenario {
	rng := rand.New(rand.NewPCG(101, 202))
	const (
		baseActors = 2000
		scanActors = 1500
		duration   = 300.0
		rps        = 150.0
	)
	cdf := makeZipfCDF(baseActors, 1.15)
	profiles := make(map[uint64]actorProfile, baseActors+scanActors)
	for i := range baseActors + scanActors {
		id := uint64(i + 1)
		p := defaultSimProfile(id)
		p.ActualSizeMB = 0.25 + 0.5*rng.Float64()
		p.ColdRestoreMS = 35 + 15*rng.Float64()
		profiles[id] = p
	}
	var events []simEvent
	t := 0.0
	scanIdx := 0
	for t < duration {
		t += rng.ExpFloat64() / rps
		if t >= duration {
			break
		}
		var id uint64
		inScan := (t >= 80 && t <= 130) || (t >= 190 && t <= 240)
		if inScan && rng.Float64() < 0.35 && scanIdx < scanActors {
			id = uint64(baseActors + scanIdx + 1)
			scanIdx++
		} else {
			id = uint64(sampleCDF(rng, cdf) + 1)
		}
		events = append(events, simEvent{TimeSec: t, ActorID: id, IsWrite: rng.Float64() < 0.20})
	}
	pod := defaultSimPod()
	pod.MaxOpenDBs, pod.MaxActors = 120, 350
	return simScenario{
		ID: "S1", Name: "zipf_plus_scan",
		UseCase:      "SaaS Multi-Tenant API + Nightly Analytics Crawler",
		Distribution: "Zipf(s=1.15, N=2000) + 2x sequential one-shot scan waves (1500 actors)",
		Pod:          pod, DurationSec: duration, Profiles: profiles, Events: events,
	}
}

func simS2CohortPhaseShift() simScenario {
	rng := rand.New(rand.NewPCG(303, 404))
	const (
		cohortSize = 260
		cohorts    = 3
		duration   = 360.0
		rps        = 150.0
	)
	cdf := makeZipfCDF(cohortSize, 0.95)
	profiles := make(map[uint64]actorProfile, cohorts*cohortSize)
	for i := range cohorts * cohortSize {
		id := uint64(i + 1)
		p := defaultSimProfile(id)
		p.ActualSizeMB, p.ColdRestoreMS = 0.5, 45
		profiles[id] = p
	}
	var events []simEvent
	t := 0.0
	for t < duration {
		t += rng.ExpFloat64() / rps
		if t >= duration {
			break
		}
		phase := min(int(t/120.0), cohorts-1)
		c := phase
		if phase > 0 && rng.Float64() < 0.10 {
			c = phase - 1
		}
		id := uint64(c*cohortSize + sampleCDF(rng, cdf) + 1)
		events = append(events, simEvent{TimeSec: t, ActorID: id, IsWrite: rng.Float64() < 0.25})
	}
	pod := defaultSimPod()
	pod.MaxOpenDBs, pod.MaxActors = 120, 300
	return simScenario{
		ID: "S2", Name: "cohort_phase_shift",
		UseCase:      "Live Sports / Regional Gaming Lobbies (EU -> US -> APAC)",
		Distribution: "Piecewise Zipf(s=0.95) across 3 disjoint cohorts of 260 actors (120s shifts)",
		Pod:          pod, DurationSec: duration, Profiles: profiles, Events: events,
	}
}

func simS3HeterogeneousCostSize() simScenario {
	rng := rand.New(rand.NewPCG(505, 606))
	const (
		heavyN   = 60
		lightN   = 1500
		duration = 300.0
		rps      = 150.0
	)
	heavyCDF := makeZipfCDF(heavyN, 0.85)
	lightCDF := makeZipfCDF(lightN, 1.05)
	profiles := make(map[uint64]actorProfile, heavyN+lightN)
	for i := range heavyN {
		id := uint64(i + 1)
		sz := 4.0 + 20.0*rng.Float64()
		profiles[id] = actorProfile{ID: id, ActualSizeMB: sz, ColdRestoreMS: 140.0 + 8.0*sz, RestoreGETs: 4 + int(sz/4)}
	}
	for i := range lightN {
		id := uint64(heavyN + i + 1)
		profiles[id] = actorProfile{ID: id, ActualSizeMB: 0.064, ColdRestoreMS: 25.0, RestoreGETs: 2}
	}
	var events []simEvent
	t := 0.0
	for t < duration {
		t += rng.ExpFloat64() / rps
		if t >= duration {
			break
		}
		var id uint64
		if rng.Float64() < 0.25 {
			id = uint64(sampleCDF(rng, heavyCDF) + 1)
		} else {
			id = uint64(heavyN + sampleCDF(rng, lightCDF) + 1)
		}
		events = append(events, simEvent{TimeSec: t, ActorID: id, IsWrite: rng.Float64() < 0.20})
	}
	pod := defaultSimPod()
	pod.MaxOpenDBs, pod.MaxActors = 90, 350
	pod.DiskHighMB, pod.DiskLowMB, pod.GrowthReserveMB = 640, 480, 8
	return simScenario{
		ID: "S3", Name: "heterogeneous_cost_size",
		UseCase:      "AI Agent Sessions (4-24 MiB, 250ms) + Tiny Rate-Limiters (64 KiB, 25ms)",
		Distribution: "Bimodal size/cost (60 heavy + 1500 tiny) with Zipf arrivals under 640 MiB disk cap",
		Pod:          pod, DurationSec: duration, Profiles: profiles, Events: events,
	}
}

func simS4PeriodicTimerCliff() simScenario {
	rng := rand.New(rand.NewPCG(707, 808))
	const (
		nFast    = 200
		nSlow    = 200
		duration = 600.0
	)
	profiles := make(map[uint64]actorProfile, nFast+nSlow)
	var events []simEvent
	for i := range nFast + nSlow {
		id := uint64(i + 1)
		p := defaultSimProfile(id)
		p.ActualSizeMB, p.ColdRestoreMS = 0.25, 40
		profiles[id] = p

		period, jitter := 45.0, 4.0
		if i >= nFast {
			period, jitter = 90.0, 6.0
		}
		t := rng.Float64() * period
		for t < duration {
			events = append(events, simEvent{TimeSec: t, ActorID: id, IsWrite: true})
			t += max(10.0, period+rng.NormFloat64()*jitter)
		}
	}
	slices.SortFunc(events, func(a, b simEvent) int {
		if a.TimeSec < b.TimeSec {
			return -1
		}
		if a.TimeSec > b.TimeSec {
			return 1
		}
		return 0
	})
	pod := defaultSimPod()
	pod.MaxOpenDBs, pod.MaxActors = 120, 500
	return simScenario{
		ID: "S4", Name: "periodic_timer_cliff",
		UseCase:      "IoT Smart-Meter & Cron Billing Fleet (45s & 90s periods)",
		Distribution: "400 periodic devices (200x N(45s,4s) + 200x N(90s,6s)), tight FDs, abundant RAM",
		Pod:          pod, DurationSec: duration, Profiles: profiles, Events: events,
	}
}

func simS5AbundanceSpikeRecovery() simScenario {
	rng := rand.New(rand.NewPCG(909, 1010))
	const (
		coreRooms  = 180
		spikeRooms = 1200
		duration   = 420.0
	)
	coreCDF := makeZipfCDF(coreRooms, 1.0)
	profiles := make(map[uint64]actorProfile, coreRooms+spikeRooms)
	for i := range coreRooms + spikeRooms {
		id := uint64(i + 1)
		p := defaultSimProfile(id)
		p.ActualSizeMB, p.ColdRestoreMS = 0.5, 45
		profiles[id] = p
	}
	memCurve := func(t float64) float64 {
		switch {
		case t < 180:
			return 600
		case t < 210:
			return 600 + (t-180)/30.0*3150
		case t < 270:
			return 3750
		case t < 300:
			return 3750 - (t-270)/30.0*3150
		default:
			return 600
		}
	}
	var events []simEvent
	t := 0.0
	spikeSeq := 0
	for t < duration {
		rate := 100.0
		if t >= 180 && t < 270 {
			rate = 200.0
		}
		t += rng.ExpFloat64() / rate
		if t >= duration {
			break
		}
		var id uint64
		if t >= 180 && t < 270 && rng.Float64() < 0.40 {
			id = uint64(coreRooms + (spikeSeq % spikeRooms) + 1)
			spikeSeq++
		} else {
			id = uint64(sampleCDF(rng, coreCDF) + 1)
		}
		events = append(events, simEvent{TimeSec: t, ActorID: id, IsWrite: rng.Float64() < 0.25, ExtMemMB: memCurve(t)})
	}
	pod := defaultSimPod()
	pod.MaxOpenDBs, pod.MaxActors = 120, 350
	return simScenario{
		ID: "S5", Name: "abundance_spike_recovery",
		UseCase:      "Beacon Chatrooms: Abundant -> Incident Cgroup RAM Spike (92%) -> Recovery",
		Distribution: "180 Zipf rooms + 1200 ephemeral incident rooms + 15%->92%->15% cgroup RAM ramp",
		Pod:          pod, DurationSec: duration, Profiles: profiles, Events: events, ExtMemCurve: memCurve,
	}
}

func simS6LoopingOverCapacity() simScenario {
	rng := rand.New(rand.NewPCG(1111, 1212))
	const (
		loopSize = 320
		rounds   = 60
		rps      = 120.0
	)
	profiles := make(map[uint64]actorProfile, loopSize)
	for i := range loopSize {
		id := uint64(i + 1)
		p := defaultSimProfile(id)
		p.ActualSizeMB, p.ColdRestoreMS = 0.5, 40
		profiles[id] = p
	}
	var events []simEvent
	t := 0.0
	for r := range rounds {
		for i := range loopSize {
			t += 1.0/rps + rng.Float64()*0.001
			events = append(events, simEvent{TimeSec: t, ActorID: uint64(i + 1), IsWrite: r%3 == 0})
		}
	}
	pod := defaultSimPod()
	pod.MaxOpenDBs, pod.MaxActors = 100, 250
	return simScenario{
		ID: "S6", Name: "looping_over_capacity",
		UseCase:      "Batch ETL / Sharded Ledger Cyclic Sweep (1.28x Capacity)",
		Distribution: "Strict cyclic sequential scan over 320 actors with MaxActors=250 (Belady/LRU cliff)",
		Pod:          pod, DurationSec: t + 1, Profiles: profiles, Events: events,
	}
}

func simS7OneShotWebhookStorm() simScenario {
	rng := rand.New(rand.NewPCG(1313, 1414))
	const (
		stickyN  = 150
		duration = 240.0
		rps      = 150.0
	)
	stickyCDF := makeZipfCDF(stickyN, 0.90)
	profiles := make(map[uint64]actorProfile, stickyN+30000)
	for i := range stickyN {
		id := uint64(i + 1)
		p := defaultSimProfile(id)
		p.ActualSizeMB, p.ColdRestoreMS = 1.0, 55
		profiles[id] = p
	}
	var events []simEvent
	t := 0.0
	nextWebhook := uint64(stickyN + 1)
	for t < duration {
		t += rng.ExpFloat64() / rps
		if t >= duration {
			break
		}
		var id uint64
		if rng.Float64() < 0.75 {
			id = nextWebhook
			nextWebhook++
			p := defaultSimProfile(id)
			p.ActualSizeMB, p.ColdRestoreMS = 0.064, 25
			profiles[id] = p
		} else {
			id = uint64(sampleCDF(rng, stickyCDF) + 1)
		}
		events = append(events, simEvent{TimeSec: t, ActorID: id, IsWrite: rng.Float64() < 0.50})
	}
	pod := defaultSimPod()
	pod.MaxOpenDBs, pod.MaxActors = 100, 260
	return simScenario{
		ID: "S7", Name: "oneshot_webhook_storm",
		UseCase:      "Stripe/Payment Webhooks (75% One-Shot) + 150 Sticky User Sessions",
		Distribution: "75% strictly unique 1-hit actors + 25% Zipf(s=0.90) over 150 sticky actors",
		Pod:          pod, DurationSec: duration, Profiles: profiles, Events: events,
	}
}

func simS8WriteHeavyDirtyPinned() simScenario {
	rng := rand.New(rand.NewPCG(1515, 1616))
	const (
		pinnedN  = 20
		totalN   = 900
		duration = 300.0
		rps      = 150.0
	)
	cdf := makeZipfCDF(totalN, 1.05)
	profiles := make(map[uint64]actorProfile, totalN)
	for i := range totalN {
		id := uint64(i + 1)
		p := defaultSimProfile(id)
		p.ActualSizeMB, p.ColdRestoreMS = 0.5, 45
		p.Pinned = i < pinnedN
		p.WriteBehindSec = 5.0
		profiles[id] = p
	}
	var events []simEvent
	t := 0.0
	for t < duration {
		t += rng.ExpFloat64() / rps
		if t >= duration {
			break
		}
		id := uint64(sampleCDF(rng, cdf) + 1)
		events = append(events, simEvent{TimeSec: t, ActorID: id, IsWrite: rng.Float64() < 0.35})
	}
	pod := defaultSimPod()
	pod.MaxOpenDBs, pod.MaxActors, pod.MaxDirtyActors = 80, 250, 60
	return simScenario{
		ID: "S8", Name: "write_heavy_dirty_pinned",
		UseCase:      "Multiplayer Game State: 35% Writes, 20 Pinned Streams, 5s Write-Behind",
		Distribution: "Zipf(s=1.05, N=900), 35% writes with 5s dirty flush window, 20 pinned streams",
		Pod:          pod, DurationSec: duration, Profiles: profiles, Events: events,
	}
}
