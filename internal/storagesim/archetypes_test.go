package storagesim

import (
	"math"
	"math/rand/v2"
)

const (
	kib = 1024
	mib = 1 << 20
)

// cloudProfile captures per-request pricing, storage pricing, and network
// characteristics for a supported object-storage backend.
type cloudProfile struct {
	name          string
	putPerM       float64 // USD per 1M PUT/LIST requests
	getPerM       float64 // USD per 1M GET/HEAD requests
	storagePerGiB float64 // USD per GiB-month
	rttPUTMS      float64
	rttGETMS      float64
	bwMiBs        float64 // per-stream bandwidth in MiB/s
	maxStreams    int
	hasServerHash bool // server-side SHA256/CRC check replaces snapshot read-back
}

func cloudR2() cloudProfile {
	return cloudProfile{
		name: "R2", putPerM: 4.50, getPerM: 0.36, storagePerGiB: 0.015,
		rttPUTMS: 85, rttGETMS: 85, bwMiBs: 40, maxStreams: 8, hasServerHash: true,
	}
}

func cloudS3() cloudProfile {
	return cloudProfile{
		name: "S3", putPerM: 5.00, getPerM: 0.40, storagePerGiB: 0.023,
		rttPUTMS: 25, rttGETMS: 25, bwMiBs: 60, maxStreams: 8, hasServerHash: true,
	}
}

func cloudAzure() cloudProfile {
	return cloudProfile{
		name: "Azure", putPerM: 6.50, getPerM: 0.52, storagePerGiB: 0.018,
		rttPUTMS: 35, rttGETMS: 35, bwMiBs: 50, maxStreams: 8, hasServerHash: true,
	}
}

func (c cloudProfile) transferMS(nBytes int64, streams int) float64 {
	if nBytes <= 0 {
		return c.rttGETMS
	}
	s := min(max(1, streams), c.maxStreams)
	eff := float64(s) / (1.0 + 0.08*float64(s-1))
	return c.rttGETMS + (float64(nBytes)/(c.bwMiBs*mib*eff))*1000.0
}

// archetype describes one class of durable actor across DB size, write rate,
// page locality, compression, idempotency pruning behavior, and residency.
type archetype struct {
	id              string
	name            string
	initialDBBytes  int64
	finalDBBytes    int64
	writeBytesCur   int64   // per-commit delta bytes under current_lz4_zstd (no per-write prune bloat)
	pruneBloatBytes int64   // extra bytes/commit from per-write _do_requests pruning (current_static only)
	zstdGain        float64 // ratio of current_lz4_zstd bytes to single-frame raw_zstd bytes across a segment
	dirtyPagesWrite int64   // dirty 4 KiB pages per write (used for locality/bitset math)
	localityRho     float64 // asymptotic unique-page ratio inside a burst/window
	growthPerWrite  int64   // permanent DB growth per write (append-heavy actors)
	writesPerDay    int
	coldStartsDay   float64
	idleEvictSec    float64 // actor evicted if idle for >= this long
	snapshotComp    float64 // compressed snapshot / logical SQLite DB size
	eventGen        func(rng *rand.Rand, days int) []writeEvent
}

type writeEvent struct {
	timeSec     float64
	isColdStart bool // actor had to be restored before this event
	isEvict     bool // actor released after this event
	isShrink    bool // bulk delete + vacuum lowered live DB size
	newDBBytes  int64
	overrideB   int64 // optional per-event delta size override (regime shifts)
	overrideRTT float64
	overrideBW  float64
}

func buildArchetypes() []archetype {
	return []archetype{
		archetypeCart(),
		archetypeCounter(),
		archetypeChat(),
		archetypeAIAgent(),
		archetypeLargeTenant(),
		archetypeEphemeralJob(),
		archetypeQueueChurn(),
		archetypeLargeHighChurn(),
	}
}

func archetypeCart() archetype {
	return archetype{
		id: "S1", name: "cart",
		initialDBBytes: 50 * kib, finalDBBytes: 60 * kib,
		writeBytesCur: 2200, pruneBloatBytes: 1200, zstdGain: 4.5,
		dirtyPagesWrite: 3, localityRho: 0.40,
		writesPerDay: 30, coldStartsDay: 4, idleEvictSec: 3600, snapshotComp: 0.55,
		eventGen: func(rng *rand.Rand, days int) []writeEvent {
			return genSteadyEvents(rng, days, 30, 3600, 0.0)
		},
	}
}

func archetypeCounter() archetype {
	return archetype{
		id: "S2", name: "counter",
		initialDBBytes: 300 * kib, finalDBBytes: 320 * kib,
		writeBytesCur: 2200, pruneBloatBytes: 19000, zstdGain: 10.0,
		dirtyPagesWrite: 4, localityRho: 0.02,
		writesPerDay: 86400, coldStartsDay: 0.15, idleEvictSec: 3600, snapshotComp: 0.65,
		eventGen: func(rng *rand.Rand, days int) []writeEvent {
			// Step at 1 write/s; simulate in 1-write steps with exact timestamps.
			const perDay = 86400
			ev := make([]writeEvent, 0, days*perDay)
			for i := range days * perDay {
				ev = append(ev, writeEvent{timeSec: float64(i)})
			}
			_ = rng
			return ev
		},
	}
}

func archetypeChat() archetype {
	return archetype{
		id: "S3", name: "chat_room",
		initialDBBytes: 4600 * kib, finalDBBytes: 5200 * kib,
		writeBytesCur: 3200, pruneBloatBytes: 1500, zstdGain: 6.8,
		dirtyPagesWrite: 5, localityRho: 0.12, growthPerWrite: 450,
		writesPerDay: 750, coldStartsDay: 2, idleEvictSec: 3600, snapshotComp: 0.60,
		eventGen: func(rng *rand.Rand, days int) []writeEvent {
			// Bursty evening sessions: 3 bursts/day of ~250 messages spaced 3-15s apart.
			var ev []writeEvent
			for d := range days {
				base := float64(d * 86400)
				for b := range 3 {
					t := base + float64(18000+b*18000)
					for range 250 {
						t += 3 + rng.Float64()*12
						ev = append(ev, writeEvent{timeSec: t, isColdStart: false})
					}
					ev[len(ev)-250].isColdStart = b == 0 || b == 2
					ev[len(ev)-1].isEvict = b == 0 || b == 2
				}
			}
			return ev
		},
	}
}

func archetypeAIAgent() archetype {
	return archetype{
		id: "S4", name: "ai_agent",
		initialDBBytes: 1 * mib, finalDBBytes: 32 * mib,
		writeBytesCur: 28 * kib, pruneBloatBytes: 2500, zstdGain: 1.45,
		dirtyPagesWrite: 12, localityRho: 0.85, growthPerWrite: 24 * kib,
		writesPerDay: 450, coldStartsDay: 2, idleEvictSec: 3600, snapshotComp: 0.55,
		eventGen: func(rng *rand.Rand, days int) []writeEvent {
			var ev []writeEvent
			for d := range days {
				base := float64(d * 86400)
				for s := range 2 {
					t := base + float64(28800+s*21600)
					for i := range 225 {
						t += 8 + rng.Float64()*20
						ev = append(ev, writeEvent{timeSec: t, isColdStart: i == 0})
					}
					ev[len(ev)-1].isEvict = true
				}
			}
			return ev
		},
	}
}

func archetypeLargeTenant() archetype {
	return archetype{
		id: "S5", name: "large_tenant",
		initialDBBytes: 256 * mib, finalDBBytes: 264 * mib,
		writeBytesCur: 12 * kib, pruneBloatBytes: 1800, zstdGain: 1.85,
		dirtyPagesWrite: 5, localityRho: 0.25, growthPerWrite: 1024,
		writesPerDay: 1440, coldStartsDay: 1, idleEvictSec: 3600, snapshotComp: 0.60,
		eventGen: func(rng *rand.Rand, days int) []writeEvent {
			ev := make([]writeEvent, 0, days*1440)
			for i := range days * 1440 {
				t := float64(i * 60)
				ev = append(ev, writeEvent{
					timeSec:     t,
					isColdStart: i%1440 == 0 && i > 0,
				})
			}
			_ = rng
			return ev
		},
	}
}

func archetypeEphemeralJob() archetype {
	return archetype{
		id: "S6", name: "ephemeral_job",
		initialDBBytes: 200 * kib, finalDBBytes: 260 * kib,
		writeBytesCur: 4 * kib, pruneBloatBytes: 1200, zstdGain: 2.5,
		dirtyPagesWrite: 4, localityRho: 0.65, growthPerWrite: 2400,
		writesPerDay: 25, coldStartsDay: 1, idleEvictSec: 3600, snapshotComp: 0.60,
		eventGen: func(rng *rand.Rand, days int) []writeEvent {
			_ = days
			ev := make([]writeEvent, 0, 25)
			t := 0.0
			for i := range 25 {
				t += 5 + rng.Float64()*5
				ev = append(ev, writeEvent{timeSec: t, isColdStart: i == 0})
			}
			ev[len(ev)-1].isEvict = true
			return ev
		},
	}
}

func archetypeQueueChurn() archetype {
	return archetype{
		id: "S7", name: "queue_churn",
		initialDBBytes: 4 * mib, finalDBBytes: 4 * mib,
		writeBytesCur: 5400, pruneBloatBytes: 2200, zstdGain: 8.5,
		dirtyPagesWrite: 7, localityRho: 0.05,
		writesPerDay: 432000, coldStartsDay: 0.25, idleEvictSec: 3600, snapshotComp: 0.62,
		eventGen: func(rng *rand.Rand, days int) []writeEvent {
			// Sample at 1 event/s representing 5 coalesced writes/s (or 5 raw writes/s batched into 1 commit/s for queue).
			// Emit 5 events/s capped at 10s-groupings so 7d/30d finishes in milliseconds while preserving exact totals.
			_ = rng
			const stepSec = 1.0
			n := int(float64(days*86400) / stepSec)
			ev := make([]writeEvent, n)
			for i := range n {
				ev[i] = writeEvent{timeSec: float64(i) * stepSec}
			}
			return ev
		},
	}
}

func archetypeLargeHighChurn() archetype {
	return archetype{
		id: "S8", name: "large_high_churn",
		initialDBBytes: 128 * mib, finalDBBytes: 128 * mib,
		writeBytesCur: 8 * kib, pruneBloatBytes: 1500, zstdGain: 1.65,
		dirtyPagesWrite: 5, localityRho: 0.85, // random page updates across 128 MiB -> ~10%/day unique churn
		writesPerDay: 1500, coldStartsDay: 2, idleEvictSec: 3600, snapshotComp: 0.62,
		eventGen: func(rng *rand.Rand, days int) []writeEvent {
			var ev []writeEvent
			for d := range days {
				base := float64(d * 86400)
				for i := range 1500 {
					t := base + float64(i)*55 + rng.Float64()*5
					ev = append(ev, writeEvent{
						timeSec:     t,
						isColdStart: i == 0 || i == 750,
						isEvict:     i == 749 || i == 1499,
					})
				}
			}
			return ev
		},
	}
}

func genSteadyEvents(rng *rand.Rand, days, perDay int, idleEvictSec, _ float64) []writeEvent {
	var ev []writeEvent
	interval := 86400.0 / float64(perDay)
	for d := range days {
		base := float64(d * 86400)
		prev := -1e9
		for i := range perDay {
			t := base + float64(i)*interval + rng.Float64()*min(60.0, interval*0.25)
			cold := t-prev >= idleEvictSec
			if cold && len(ev) > 0 {
				ev[len(ev)-1].isEvict = true
			}
			ev = append(ev, writeEvent{timeSec: t, isColdStart: cold})
			prev = t
		}
	}
	return ev
}

// uniqueDirtyEstimate models exact dirty-page bitset cardinality for a tail
// containing nWrites mutations of pagesPerWrite each over dbPages pages with
// hot-set locality rho (where 1-rho fraction hits a small hot working set).
func uniqueDirtyEstimate(dbPages, pagesPerWrite, nWrites int64, rho float64) int64 {
	if nWrites <= 0 || dbPages <= 0 {
		return 0
	}
	// Split dirty pages into a hot set and a uniform/append set.
	hotSize := max(int64(4), int64(math.Ceil(float64(dbPages)*min(0.05, rho*0.2+0.005))))
	hotHits := float64(nWrites*pagesPerWrite) * (1.0 - rho)
	coldHits := float64(nWrites*pagesPerWrite) * rho
	hotUniq := float64(hotSize) * (1.0 - math.Exp(-hotHits/float64(hotSize)))
	coldPool := max(float64(hotSize), float64(dbPages))
	coldUniq := coldPool * (1.0 - math.Exp(-coldHits/coldPool))
	return min(dbPages, max(pagesPerWrite, int64(math.Ceil(hotUniq+coldUniq))))
}
