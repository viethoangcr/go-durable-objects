package storagesim

import (
	"math"
	"slices"
)

type policyID string

const (
	polCurrentStatic   policyID = "current_static"
	polLitestreamFixed policyID = "litestream_fixed"
	polAdaptiveTiered  policyID = "adaptive_tiered_mono"
	polAdaptiveLossles policyID = "adaptive_lossless_mono"
	polAdaptiveCoW     policyID = "adaptive_tiered_cow"
)

var allPolicies = []policyID{
	polCurrentStatic,
	polLitestreamFixed,
	polAdaptiveTiered,
	polAdaptiveLossles,
	polAdaptiveCoW,
}

type simResult struct {
	policy        policyID
	archetype     string
	pitrDays      int
	cloud         string
	puts          int64
	gets          int64
	lists         int64
	bytesUp       int64
	bytesDown     int64
	avgBytes      float64
	finalBytes    int64
	snapshots     int
	snapBytesUp   int64
	writeP50MS    float64
	writeP99MS    float64
	coldStartMS   float64
	pitrExportMS  float64
	monthlyUSD    float64
	requestUSD    float64
	storageUSD    float64
	maxTailObjs   int
	maxTailBytes  int64
	syncSealCount int
}

type storedObj struct {
	id         int
	kind       string // "snap", "cow_stripe", "l0", "seg", "l1", "l2", "l3", "ack", "idx"
	size       int64
	trailBytes int64 // Section 2 (PITR raw/zstd trail inside Rollup-First segment)
	createdSec float64
	batchEnd   int
	uniqPages  int64
	isBase     bool // kept sparse history base
	deleted    bool
}

type cowStripeState struct {
	stripeBytes int64
	nStripes    int
	dirtySet    map[int]struct{}
}

func runSimulation(arch archetype, pol policyID, cloud cloudProfile, pitrDays int, days int, events []writeEvent) simResult {
	totalSec := float64(days * 86400)
	windowSec := float64(pitrDays * 86400)
	res := simResult{policy: pol, archetype: arch.id + "_" + arch.name, pitrDays: pitrDays, cloud: cloud.name}

	// State tracking.
	dbBytes := arch.initialDBBytes
	snapSize := max(int64(8*kib), int64(float64(dbBytes)*arch.snapshotComp))
	lastSnapSec := 0.0
	lastSnapBatch := 0
	lastBaseSec := 0.0
	lastBaseSize := snapSize
	bytesSinceBase := int64(0)
	batchesSinceBase := 0
	var tailObjs int
	var tailBytes int64
	var tailBatches int
	var tailWritesDirty int64
	var l1Objs []int
	var l2Objs []int
	var l2LiveID = -1
	var l2LiveBytes int64
	var l2LiveDirty int64
	var externalL0s int
	var externalL0Bytes int64
	var lastPitrHourBucket = -1
	var pitrBucketAccumBytes int64
	var pitrBucketAccumDirty int64
	var l1TotalBytes int64
	var l1DirtyWrites int64
	var l1MinBatch int
	var journalEntries int
	var journalBytes int
	var lastWriteSec = -1.0
	var ewmaGapSec = 60.0
	var ewmaRate = 0.01
	var coldStarts float64
	var activeSec = 0.0
	var pendingAckSec = -1.0
	var lastCleanupDay = -1
	var lastL1Sec, lastL2Sec, lastL3Sec float64
	var snapCount int
	var snapBytesUp int64
	var cow cowStripeState
	if pol == polAdaptiveCoW {
		cow = cowStripeState{stripeBytes: 4 * mib, dirtySet: make(map[int]struct{})}
		cow.nStripes = max(1, int((dbBytes+cow.stripeBytes-1)/cow.stripeBytes))
	}

	// Retained objects ledger for exact GiB-day integration.
	var objs []*storedObj
	var liveBytes int64
	var storageByteSec float64
	var prevClock float64
	var l2DirtyWrites int64
	dropObjPartial := func(o *storedObj, amount int64) {
		if o.deleted || amount <= 0 {
			return
		}
		delta := min(o.size, amount)
		o.size -= delta
		liveBytes -= delta
		if liveBytes < 0 {
			liveBytes = 0
		}
		if o.size == 0 && o.trailBytes == 0 {
			o.deleted = true
		}
	}

	advanceClock := func(now float64) {
		if now > prevClock {
			storageByteSec += float64(liveBytes) * (now - prevClock)
			prevClock = now
		}
	}
	addObj := func(o *storedObj) int {
		o.id = len(objs)
		objs = append(objs, o)
		liveBytes += o.size + o.trailBytes
		return o.id
	}
	dropObj := func(o *storedObj) {
		if o.deleted {
			return
		}
		o.deleted = true
		liveBytes -= o.size + o.trailBytes
		if liveBytes < 0 {
			liveBytes = 0
		}
	}
	dropTrail := func(o *storedObj) {
		if o.deleted || o.trailBytes == 0 {
			return
		}
		liveBytes -= o.trailBytes
		o.trailBytes = 0
	}

	// Initial save 1 snapshot.
	addObj(&storedObj{kind: "snap", size: snapSize, createdSec: 0, isBase: true})
	res.puts++
	res.bytesUp += snapSize

	// Latency sampling reservoir (bounded memory even for 432k events).
	latSamples := make([]float64, 0, 4096)
	sampleStep := max(1, len(events)/4096)
	recordLat := func(idx int, ms float64) {
		if idx%sampleStep == 0 {
			latSamples = append(latSamples, ms)
		}
	}

	// Per-event write size helper calibrated by Experiment 1.
	writeDeltaSize := func(ev writeEvent) (curBytes, trailZstdBytes int64) {
		base := arch.writeBytesCur
		if ev.overrideB > 0 {
			base = ev.overrideB
		}
		if pol == polCurrentStatic {
			cur := base + arch.pruneBloatBytes
			// Apply measured per-entry zstd ratio (~0.75) on LTX LZ4 bytes (Experiment 1).
			z := int64(float64(cur) * 0.75)
			return z, z
		}
		// Amortized pruning removes per-write watermark/delete bloat on small writes.
		// Apply the same per-entry zstd factor before the 24 KiB inline check so
		// policy comparison against current_static is strictly apples-to-apples.
		amortBloat := arch.pruneBloatBytes / 16
		cur := base + amortBloat
		inlineZ := int64(float64(cur) * 0.75)
		zstdBytes := max(int64(80), int64(float64(cur)/arch.zstdGain))
		return inlineZ, zstdBytes
	}

	// Compute current tail unique bytes using exact bitset occupancy model.
	tailUniqBytes := func(dirtyWrites int64) int64 {
		dbPages := max(int64(1), dbBytes/4096)
		uniqPages := uniqueDirtyEstimate(dbPages, arch.dirtyPagesWrite, dirtyWrites, arch.localityRho)
		return int64(float64(uniqPages*4096) * arch.snapshotComp)
	}

	// Estimate snapshot restore time and tail restore time under current cloud profile.
	estSnapRestoreMS := func(c cloudProfile) float64 {
		k := 1
		if pol != polCurrentStatic && pol != polLitestreamFixed {
			k = min(8, max(1, int(math.Ceil(float64(snapSize)/(4*mib)))))
		}
		return c.transferMS(snapSize, k)
	}
	estTailRestoreMS := func(c cloudProfile, nObjs int, nBytes int64) float64 {
		if nObjs <= 0 {
			return 0
		}
		// Parallel read-ahead (up to 64 per restore, post-PR #227) for godo current + adaptive.
		rounds := math.Ceil(float64(nObjs) / 64.0)
		return rounds*c.rttGETMS + (float64(nBytes)/(c.bwMiBs*mib*2))*1000.0
	}

	// Take a full snapshot (or CoW dirty-stripe snapshot for polAdaptiveCoW on DBs >= 16 MiB).
	takeSnapshot := func(now float64, batch int, c cloudProfile) {
		newSnapSize := max(int64(8*kib), int64(float64(dbBytes)*arch.snapshotComp))
		uploadSize := newSnapSize
		kind := "snap"
		if pol == polAdaptiveCoW && dbBytes >= 16*mib {
			nStripes := max(1, int((dbBytes+cow.stripeBytes-1)/cow.stripeBytes))
			dirtyCount := min(nStripes, max(1, len(cow.dirtySet)))
			if nStripes > cow.nStripes {
				dirtyCount = min(nStripes, dirtyCount+(nStripes-cow.nStripes))
			}
			cow.nStripes = nStripes
			clear(cow.dirtySet)
			uploadSize = max(int64(16*kib), int64(float64(int64(dirtyCount)*cow.stripeBytes)*arch.snapshotComp))
			kind = "cow_stripe"
		}
		// Cleanup reminder (at most 1 per UTC day per actor).
		day := int(now / 86400)
		if day != lastCleanupDay {
			lastCleanupDay = day
			res.puts++
		}
		// Upload snapshot + .idx note.
		res.puts += 2
		res.bytesUp += uploadSize + 512
		// Verify: current_static and litestream_fixed read back full snapshot; adaptive uses server-side hash + HEAD.
		if pol == polCurrentStatic || pol == polLitestreamFixed || !c.hasServerHash {
			res.gets += 2
			res.bytesDown += uploadSize + 512
		} else {
			res.gets++ // .idx / HEAD verify only
		}
		snapCount++
		snapBytesUp += uploadSize

		// Decide whether previous snapshot stays as a sparse history base.
		keepPrevAsBase := pitrDays > 0
		if pitrDays > 0 && pol != polLitestreamFixed {
			if pol == polCurrentStatic {
				// Current hardcoded sparse rule: keepRatio=2 && (old>=1d || changes>=16MiB) || >240MiB
				oldEnough := (now - lastBaseSec) >= 86400
				keepPrevAsBase = (bytesSinceBase >= 2*snapSize && (oldEnough || bytesSinceBase >= 16*mib)) ||
					bytesSinceBase > 240*mib || batchesSinceBase > 32768
			} else {
				// Adaptive sparse rule: keep iff C_since >= 2*D AND R_replay >= 2s, OR R_replay >= 30s.
				replayMS := estTailRestoreMS(c, max(1, tailObjs), bytesSinceBase)
				keepPrevAsBase = (bytesSinceBase >= 2*lastBaseSize && replayMS >= 2000) || replayMS >= 30000
			}
		}

		// Update object ledger.
		if pitrDays == 0 {
			for _, o := range objs {
				if !o.deleted && o.kind != "snap" && o.kind != "cow_stripe" {
					dropObj(o)
				} else if !o.deleted && (o.kind == "snap" || o.kind == "cow_stripe") && o.createdSec < now {
					if kind == "snap" {
						dropObj(o)
					} else {
						// CoW shares clean stripes; properly release overwritten stripe bytes from liveBytes.
						dropObjPartial(o, uploadSize)
					}
				}
			}
		} else {
			// With PITR on, if previous snapshot is NOT kept as a base, drop its body (.idx stays!).
			if !keepPrevAsBase && kind == "snap" {
				for i := len(objs) - 1; i >= 0; i-- {
					o := objs[i]
					if !o.deleted && o.kind == "snap" && o.isBase {
						o.isBase = false
						dropObj(o)
						break
					}
				}
			} else {
				lastBaseSec = now
				lastBaseSize = newSnapSize
				bytesSinceBase = 0
				batchesSinceBase = 0
			}
		}

		addObj(&storedObj{kind: kind, size: uploadSize, createdSec: now, batchEnd: batch, isBase: true})
		addObj(&storedObj{kind: "idx", size: 512, createdSec: now, batchEnd: batch})

		// Reset tail counters.
		snapSize = newSnapSize
		lastSnapSec = now
		lastSnapBatch = batch
		tailObjs = 0
		tailBytes = 0
		tailBatches = 0
		tailWritesDirty = 0
		l1Objs = l1Objs[:0]
		l2Objs = l2Objs[:0]
		l1TotalBytes = 0
		l1DirtyWrites = 0
		l2DirtyWrites = 0
		l2LiveID = -1
		l2LiveBytes = 0
		l2LiveDirty = 0
		externalL0s = 0
		externalL0Bytes = 0
		l1MinBatch = batch
	}

	recalcTailBytes := func() {
		tailBytes = externalL0Bytes + l1TotalBytes + l2LiveBytes + int64(journalBytes)
	}
	recalcTailObjs := func() {
		n := externalL0s + len(l1Objs)
		if l2LiveID >= 0 {
			n++
		}
		tailObjs = n
	}

	// Merge pending L1 segments into a single page-deduplicated rolling L2_live delta.
	// For tiered PITR, non-overlapping hourly delta buckets (kind="l2_pitr") are saved
	// separately so cumulative L2_live states never duplicate across hours.
	compactL1ToL2 := func(now float64, batch int) {
		if len(l1Objs) == 0 {
			return
		}
		// 1. Compute incremental merged size of just this batch of L1s.
		incrMerged := max(int64(2*kib), min(l1TotalBytes, tailUniqBytes(l1DirtyWrites)))
		// 2. Compute new rolling L2_live covering old L2_live + new L1s.
		mergedDirty := l1DirtyWrites + l2LiveDirty
		newLiveBytes := max(int64(2*kib), min(l1TotalBytes+l2LiveBytes, tailUniqBytes(mergedDirty)))
		res.puts++
		res.bytesUp += newLiveBytes
		if pol == polLitestreamFixed {
			res.gets += int64(len(l1Objs))
			res.bytesDown += l1TotalBytes
		}

		// Update PITR trail / buckets and drop superseded live state.
		hour := int(now / 3600)
		var trailKeep int64
		if pitrDays > 0 && pol == polAdaptiveLossles {
			for _, id := range l1Objs {
				trailKeep += objs[id].trailBytes
				dropObj(objs[id])
			}
			if l2LiveID >= 0 {
				trailKeep += objs[l2LiveID].trailBytes
				dropObj(objs[l2LiveID])
			}
		} else if pitrDays > 0 {
			// Tiered PITR: keep L1 final state for 1h..24h, per-save trail only for 0..1h,
			// and one non-overlapping incremental delta per hour (l2_pitr) for 24h..window.
			pitrBucketAccumBytes += incrMerged
			pitrBucketAccumDirty += l1DirtyWrites
			if hour != lastPitrHourBucket {
				if lastPitrHourBucket >= 0 {
					bucketSz := max(int64(2*kib), min(pitrBucketAccumBytes, tailUniqBytes(pitrBucketAccumDirty)))
					addObj(&storedObj{kind: "l2_pitr", size: bucketSz, createdSec: now, batchEnd: batch})
				}
				lastPitrHourBucket = hour
				pitrBucketAccumBytes = 0
				pitrBucketAccumDirty = 0
			}
			for _, id := range l1Objs {
				o := objs[id]
				if now-o.createdSec > 3600 {
					dropObj(o)
				} else {
					dropObjPartial(o, o.size) // L2_live supersedes final state; keep fine trail for 1h
				}
			}
			if l2LiveID >= 0 {
				dropObj(objs[l2LiveID])
			}
		} else {
			for _, id := range l1Objs {
				dropObj(objs[id])
			}
			if l2LiveID >= 0 {
				dropObj(objs[l2LiveID])
			}
		}

		// Note: l2LiveID is distinct from historical l2_pitr buckets.
		l2LiveID = addObj(&storedObj{kind: "l2", size: newLiveBytes, trailBytes: trailKeep, createdSec: now, batchEnd: batch, uniqPages: mergedDirty})
		l2LiveBytes = newLiveBytes
		l2LiveDirty = mergedDirty
		l1Objs = l1Objs[:0]
		l1TotalBytes = 0
		l1DirtyWrites = 0
		l1MinBatch = batch
		lastL2Sec = now
		l2Objs = l2Objs[:0]
		l2Objs = append(l2Objs, l2LiveID)
		recalcTailObjs()
		recalcTailBytes()
	}

	// Retention GC pass (called periodically, modeling hourly/daily cleanup reminder).
	runRetention := func(now float64) {
		if pitrDays == 0 {
			return
		}
		cutoff := now - windowSec
		var oldestKeptSnapSec = lastSnapSec
		for i := len(objs) - 1; i >= 0; i-- {
			o := objs[i]
			if !o.deleted && (o.kind == "snap" || o.kind == "cow_stripe") && o.isBase && o.createdSec <= cutoff {
				oldestKeptSnapSec = o.createdSec
				break
			}
		}
		for _, o := range objs {
			if o.deleted {
				continue
			}
			age := now - o.createdSec
			switch pol {
			case polAdaptiveTiered, polAdaptiveCoW:
				// Flexible Time-Tiered PITR:
				//   0..1h  : fine per-save (trailBytes kept)
				//   1h..24h: ~5m L1 granularity (drop Section 2 per-save trail, keep L1 final state)
				//   24h..W : ~1h L2 granularity (l2_pitr buckets + sparse base snapshots)
				if (o.kind == "l1" || o.kind == "seg") && age > 3600 {
					dropTrail(o)
				}
				if (o.kind == "l1" || o.kind == "seg") && age > 86400 {
					dropObj(o)
				}
				if o.kind == "l2_pitr" && age > windowSec && o.createdSec < oldestKeptSnapSec {
					dropObj(o)
				}
			case polLitestreamFixed:
				if o.kind == "l0" && age > 300 {
					dropObj(o)
				} else if o.kind == "l1" && age > 3600 {
					dropObj(o)
				} else if o.kind == "l2" && age > 86400 {
					dropObj(o)
				}
			}
			if o.createdSec < oldestKeptSnapSec && o.createdSec < cutoff {
				dropObj(o)
			}
		}
	}

	// Track cold-start & export latency samples.
	var coldStartSum float64
	var coldStartCount int
	var nextGC = 86400.0
	if pitrDays > 0 && (pol == polAdaptiveTiered || pol == polAdaptiveCoW || pol == polLitestreamFixed) {
		nextGC = 3600.0
	}

	for idx, ev := range events {
		advanceClock(ev.timeSec)
		c := cloud
		if ev.overrideRTT > 0 {
			c.rttPUTMS = ev.overrideRTT
			c.rttGETMS = ev.overrideRTT
		}
		if ev.overrideBW > 0 {
			c.bwMiBs = ev.overrideBW
		}

		// Fire pending debounced .ack if idle timeout passed before this write.
		if pitrDays > 0 && pendingAckSec > 0 && ev.timeSec >= pendingAckSec {
			res.puts++
			res.bytesUp += 128
			pendingAckSec = -1
		}

		// Periodic retention GC.
		if ev.timeSec >= nextGC {
			runRetention(ev.timeSec)
			if pol == polCurrentStatic {
				nextGC = ev.timeSec + 86400
			} else {
				nextGC = ev.timeSec + 3600
			}
		}

		// Handle cold start if actor was evicted.
		if ev.isColdStart {
			coldStarts += 1.0
			res.puts++ // claim CAS
			res.gets++ // read leader.json
			ms := c.rttPUTMS + c.rttGETMS + estSnapRestoreMS(c) + estTailRestoreMS(c, tailObjs, tailBytes)
			if pol == polCurrentStatic || pol == polLitestreamFixed {
				res.gets += int64(1 + tailObjs)
				res.bytesDown += snapSize + tailBytes
			} else {
				k := min(8, max(1, int(math.Ceil(float64(snapSize)/(4*mib)))))
				res.gets += int64(k + tailObjs)
				res.bytesDown += snapSize + tailBytes
			}
			coldStartSum += ms
			coldStartCount++
		}

		// Handle database growth or shrink (bulk delete + vacuum).
		if ev.newDBBytes > 0 {
			dbBytes = ev.newDBBytes
		} else if arch.growthPerWrite > 0 {
			dbBytes = min(arch.finalDBBytes, dbBytes+arch.growthPerWrite)
		}
		if ev.isShrink && pitrDays == 0 && dbBytes <= int64(float64(snapSize)/arch.snapshotComp*0.7) {
			takeSnapshot(ev.timeSec, idx+1, c)
		}

		// Update EWMA inter-commit gap and write rate.
		if lastWriteSec >= 0 {
			gap := max(0.01, ev.timeSec-lastWriteSec)
			ewmaGapSec = 0.7*ewmaGapSec + 0.3*gap
			ewmaRate = 0.7*ewmaRate + 0.3*(1.0/gap)
			if gap < arch.idleEvictSec {
				activeSec += gap
			}
		}
		lastWriteSec = ev.timeSec

		// Mark CoW dirty stripe(s) for S8/CoW policy.
		if pol == polAdaptiveCoW && dbBytes >= 16*mib {
			nStripes := max(1, int((dbBytes+cow.stripeBytes-1)/cow.stripeBytes))
			// Deterministic pseudo-random stripe spread scaled by locality.
			sIdx := (idx * 2654435761) % nStripes
			if arch.localityRho < 0.15 {
				sIdx = idx % max(1, nStripes/16)
			}
			cow.dirtySet[sIdx] = struct{}{}
		}

		// Encode write delta and decide inline vs external.
		curBytes, zstdBytes := writeDeltaSize(ev)
		batch := idx + 1
		writeRTTs := 1.0 // normal inline CAS commit = 1 PUT RTT

		if pol == polLitestreamFixed {
			// Litestream always writes external L0 file (1 PUT) + leader.json CAS (1 PUT).
			res.puts += 2
			res.bytesUp += curBytes + 1024
			writeRTTs = 2.0
			addObj(&storedObj{kind: "l0", size: curBytes, createdSec: ev.timeSec, batchEnd: batch})
			tailObjs++
			tailBytes += curBytes
			tailBatches++
			tailWritesDirty++
			bytesSinceBase += curBytes
			batchesSinceBase++
		} else {
			inline := curBytes <= 24*kib
			if !inline {
				res.puts++
				res.bytesUp += curBytes
				writeRTTs = 2.0
				addObj(&storedObj{kind: "l0", size: curBytes, createdSec: ev.timeSec, batchEnd: batch})
				tailObjs++
				externalL0s++
				externalL0Bytes += curBytes
			}
			// Check if open journal needs sealing (64 KiB or 32 entries).
			if journalEntries >= 32 || journalBytes+int(curBytes) > 64*kib {
				if pol == polCurrentStatic {
					// Synchronous seal + read-back verification on the hot commit path = +2 RTTs!
					res.puts++
					res.gets++
					res.syncSealCount++
					segBytes := int64(max(2*kib, journalBytes))
					res.bytesUp += segBytes
					res.bytesDown += segBytes
					writeRTTs += 2.0
					addObj(&storedObj{kind: "seg", size: segBytes, createdSec: ev.timeSec, batchEnd: batch - 1})
					tailObjs++
				} else {
					// Rollup-First L1 segment sealed asynchronously in background (0 hot-path RTT spike!).
					res.puts++ // PUT L1
					segFinal := max(int64(2*kib), tailUniqBytes(int64(max(1, journalEntries))))
					segFinal = min(segFinal, int64(max(2*kib, journalBytes)))
					var trail int64
					if pitrDays > 0 {
						trail = max(int64(512), int64(journalEntries)*zstdBytes)
					}
					res.bytesUp += segFinal + trail
					id := addObj(&storedObj{kind: "l1", size: segFinal, trailBytes: trail, createdSec: ev.timeSec, batchEnd: batch - 1, uniqPages: int64(journalEntries)})
					l1Objs = append(l1Objs, id)
					l1TotalBytes += segFinal
					l1DirtyWrites += int64(journalEntries)
					tailObjs++
					if l1MinBatch == 0 {
						l1MinBatch = lastSnapBatch + 1
					}
				}
				journalEntries = 0
				journalBytes = 0
			}
			// Leader.json CAS PUT.
			res.puts++
			res.bytesUp += int64(min(64*kib, 1024+journalBytes))
			journalEntries++
			journalBytes += int(curBytes)
			tailBytes += curBytes
			tailBatches++
			tailWritesDirty++
			bytesSinceBase += curBytes
			batchesSinceBase++
		}

		// Record write latency sample.
		recordLat(idx, writeRTTs*c.rttPUTMS)

		// Schedule debounced .ack when PITR is on.
		if pitrDays > 0 && !ev.isEvict {
			if pol == polCurrentStatic {
				pendingAckSec = ev.timeSec + 2.0
			} else if pol == polLitestreamFixed {
				pendingAckSec = -1 // timestamps carried on L0 files
			} else {
				delay := max(2.0, min(60.0, 3.0*ewmaGapSec))
				pendingAckSec = ev.timeSec + delay
			}
		}
		if ev.isEvict {
			pendingAckSec = -1
			res.puts++ // release CAS
		}

		if tailObjs > res.maxTailObjs {
			res.maxTailObjs = tailObjs
		}
		if tailBytes > res.maxTailBytes {
			res.maxTailBytes = tailBytes
		}

		// Policy-specific compaction & snapshot triggers.
		switch pol {
		case polCurrentStatic:
			// Matches post-PR #227 main: maxTailBatches=2048, earlyBatches=512 (trigger at 1536),
			// objectsPerMiB=5.
			hardWall := tailBatches >= 2048 || tailBytes >= 240*mib
			bgDue := tailBatches >= 1536 || tailBytes >= 176*mib ||
				int64(tailObjs) >= max(int64(32), 5*(snapSize/mib)) ||
				float64(tailBytes) >= float64(max(int64(mib), snapSize))
			if hardWall || bgDue || (ev.isEvict && tailBytes >= snapSize) {
				takeSnapshot(ev.timeSec, batch, c)
			}
		case polLitestreamFixed:
			if ev.timeSec-lastL1Sec >= 30 && tailBatches > 0 {
				res.puts++
				l1Sz := max(int64(2*kib), min(tailBytes, tailUniqBytes(tailWritesDirty)))
				res.bytesUp += l1Sz
				addObj(&storedObj{kind: "l1", size: l1Sz, createdSec: ev.timeSec, batchEnd: batch})
				lastL1Sec = ev.timeSec
			}
			if ev.timeSec-lastL2Sec >= 300 && tailBatches > 0 {
				res.puts++
				l2Sz := max(int64(4*kib), min(tailBytes, tailUniqBytes(tailWritesDirty)))
				res.bytesUp += l2Sz
				addObj(&storedObj{kind: "l2", size: l2Sz, createdSec: ev.timeSec, batchEnd: batch})
				lastL2Sec = ev.timeSec
			}
			if ev.timeSec-lastL3Sec >= 3600 && tailBatches > 0 {
				res.puts++
				l3Sz := max(int64(8*kib), min(tailBytes, tailUniqBytes(tailWritesDirty)))
				res.bytesUp += l3Sz
				addObj(&storedObj{kind: "l3", size: l3Sz, createdSec: ev.timeSec, batchEnd: batch})
				lastL3Sec = ev.timeSec
			}
			if ev.timeSec-lastSnapSec >= 86400 && tailBatches > 0 {
				takeSnapshot(ev.timeSec, batch, c)
			}
		case polAdaptiveTiered, polAdaptiveLossles, polAdaptiveCoW:
			// 1. Adaptive L1 -> L2 delta compaction trigger.
			if len(l1Objs) >= 4 {
				uL1 := tailUniqBytes(l1DirtyWrites)
				tailMS := estTailRestoreMS(c, tailObjs, tailBytes)
				snapMS := estSnapRestoreMS(c)
				restoreBound := tailMS > max(2*c.rttGETMS, 0.5*snapMS)
				overwriteBound := l1TotalBytes >= 4*uL1 && (l1TotalBytes-uL1) >= 256*kib
				if restoreBound || overwriteBound || len(l1Objs) >= 64 {
					compactL1ToL2(ev.timeSec, batch)
				}
			}
			// 2. Adaptive L9 snapshot trigger using exact unique dirty bytes U_tail.
			uTail := tailUniqBytes(tailWritesDirty)
			// Cold-start rate scales alpha in [0.5, 2.0]: frequent cold starts tighten alpha.
			coldRatePerDay := coldStarts / max(1.0/24.0, ev.timeSec/86400.0)
			alpha := 2.0 - min(1.5, coldRatePerDay*0.25)
			if pol == polAdaptiveCoW && dbBytes >= 16*mib {
				alpha = min(alpha, 0.75) // CoW only uploads dirty stripes, so snapshots are cheap
			}
			uTrigger := uTail >= int64(alpha*float64(snapSize)) && uTail >= 256*kib
			shrinkTrigger := pitrDays == 0 && dbBytes <= int64(float64(snapSize)/arch.snapshotComp*0.7) && (snapSize-int64(float64(dbBytes)*arch.snapshotComp)) >= mib
			safetyCeiling := tailBytes >= 256*mib && (pol != polAdaptiveTiered || len(l2Objs) >= 4)
			evictTrigger := ev.isEvict && uTail >= int64(0.5*float64(snapSize)) && uTail >= 256*kib
			if uTrigger || shrinkTrigger || safetyCeiling || evictTrigger {
				takeSnapshot(ev.timeSec, batch, c)
			}
		}
		_ = ewmaRate
		_ = activeSec
	}

	// Suppress unused var warnings.
	_ = l2DirtyWrites
	_ = l1MinBatch
	_ = lastL2Sec
	// Finalize remaining duration & final retention pass.
	advanceClock(totalSec)
	runRetention(totalSec)

	res.snapshots = snapCount
	res.snapBytesUp = snapBytesUp
	res.avgBytes = storageByteSec / max(1.0, totalSec)
	res.finalBytes = liveBytes

	// Latency percentiles.
	if len(latSamples) > 0 {
		slices.Sort(latSamples)
		res.writeP50MS = latSamples[len(latSamples)/2]
		p99Idx := min(len(latSamples)-1, int(float64(len(latSamples))*0.99))
		res.writeP99MS = latSamples[p99Idx]
	}

	// Cold-start latency (measured or projected if archetype never evicted).
	if coldStartCount > 0 {
		res.coldStartMS = coldStartSum / float64(coldStartCount)
	} else {
		res.coldStartMS = cloud.rttPUTMS + cloud.rttGETMS + estSnapRestoreMS(cloud) + estTailRestoreMS(cloud, tailObjs, tailBytes)
	}

	// Estimated worst-case PITR export latency (replaying from oldest base to midpoint).
	if pitrDays > 0 {
		var replayObjs int
		var replayBytes int64
		for _, o := range objs {
			if !o.deleted && o.kind != "idx" && o.kind != "snap" && o.kind != "cow_stripe" {
				replayObjs++
				replayBytes += o.size + o.trailBytes
			}
		}
		// Scale to average distance between bases (at most 1 base interval).
		if snapCount > 1 {
			replayObjs = max(1, replayObjs/max(1, min(snapCount, 3)))
			replayBytes /= int64(max(1, min(snapCount, 3)))
		}
		res.pitrExportMS = estSnapRestoreMS(cloud) + estTailRestoreMS(cloud, replayObjs, replayBytes)
	}

	// Monthly cost projection (normalized to 30 days).
	scale30 := 30.0 / float64(days)
	putCost := (float64(res.puts+res.lists) * scale30 / 1e6) * cloud.putPerM
	getCost := (float64(res.gets) * scale30 / 1e6) * cloud.getPerM
	storCost := (res.avgBytes / float64(1<<30)) * cloud.storagePerGiB
	res.requestUSD = putCost + getCost
	res.storageUSD = storCost
	res.monthlyUSD = putCost + getCost + storCost
	return res
}
