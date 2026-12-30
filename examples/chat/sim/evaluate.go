package sim

import (
	"fmt"
	"hash/fnv"
	"math"
	"sort"
)

// ConnModel identifies how client WebSockets connect to godo chatroom actors.
type ConnModel int

const (
	// ConnDirectPerRoom models today's examples/chat and examples/chat-upstream
	// pattern: one godo WebSocket per (online user, open room tab).
	ConnDirectPerRoom ConnModel = iota
	// ConnGatewayMux models the 2-tier architecture from docs/guides/streams.md:
	// stateless WebSocket edge pods hold client sockets and open at most one
	// godo stream per (gateway pod, active room).
	ConnGatewayMux
)

// String returns the canonical connection model label.
func (m ConnModel) String() string {
	switch m {
	case ConnDirectPerRoom:
		return "direct_per_room"
	case ConnGatewayMux:
		return "gateway_mux"
	default:
		return fmt.Sprintf("conn(%d)", int(m))
	}
}

// ClusterSpec describes a candidate godo + optional gateway deployment.
type ClusterSpec struct {
	Name                string    `json:"name"`
	ConnModel           ConnModel `json:"conn_model"`
	GodoPods            int       `json:"godo_pods"`
	GatewayPods         int       `json:"gateway_pods"`
	CPUPerGodoPod       float64   `json:"cpu_per_godo_pod"`
	MemGiBPerGodoPod    float64   `json:"mem_gib_per_godo_pod"`
	MaxStreamsPerPod    int       `json:"max_streams_per_pod"`
	MaxActorsPerPod     int       `json:"max_actors_per_pod"`
	MaxOpenDBsPerPod    int       `json:"max_open_dbs_per_pod"`
	MaxRequestsPerActor int       `json:"max_requests_per_actor"`
	DiskHighGiBPerPod   float64   `json:"disk_high_gib_per_pod"`
	GrowthReserveMiB    float64   `json:"growth_reserve_mib"`
	RestoreReserveMiB   float64   `json:"restore_reserve_mib"`
	CachesImage         bool      `json:"caches_image"`
	GroupCommitWindowMS float64   `json:"group_commit_window_ms"`
	S3PutLatencyMS      float64   `json:"s3_put_latency_ms"`
	S3GetLatencyMS      float64   `json:"s3_get_latency_ms"`
	StickyRouting       bool      `json:"sticky_routing"`
	OpenChannelsPerUser int       `json:"open_channels_per_user"`
}

// Bottleneck captures a single violated capacity or architectural limit.
type Bottleneck struct {
	Severity string  `json:"severity"` // "critical" or "warning"
	Resource string  `json:"resource"`
	PodLimit string  `json:"pod_limit"`
	Observed string  `json:"observed"`
	Ratio    float64 `json:"ratio"`
	Source   string  `json:"source"`
	Detail   string  `json:"detail"`
}

// EvalReport summarizes whether ClusterSpec can sustain a generated Workload.
type EvalReport struct {
	WorkloadName           string       `json:"workload_name"`
	ClusterName            string       `json:"cluster_name"`
	ConnModel              string       `json:"conn_model"`
	GodoPods               int          `json:"godo_pods"`
	GatewayPods            int          `json:"gateway_pods"`
	Pass                   bool         `json:"pass"`
	ClientSocketsTotal     int64        `json:"client_sockets_total"`
	ClientSocketsPerGW     int64        `json:"client_sockets_per_gw"`
	GodoStreamsCluster     int64        `json:"godo_streams_cluster"`
	PeakStreamsPerPod      int64        `json:"peak_streams_per_pod"`
	StreamRejections       int64        `json:"stream_rejections"`
	PinnedActorsCluster    int          `json:"pinned_actors_cluster"`
	PeakPinnedActorsPerPod int          `json:"peak_pinned_actors_per_pod"`
	PeakOpenDBsPerPod      int          `json:"peak_open_dbs_per_pod"`
	PeakReservedDiskGiB    float64      `json:"peak_reserved_disk_gib"`
	PeakHubFanoutPerSec    int64        `json:"peak_hub_fanout_per_sec"`
	PeakGodoFramesPerSec   int64        `json:"peak_godo_frames_per_sec"`
	PeakGWDeliveriesPerSec int64        `json:"peak_gw_deliveries_per_sec"`
	EstMaxFirehoseRate     float64      `json:"est_max_firehose_rate"`
	MaxObservedFirehoseRPS float64      `json:"max_observed_firehose_rps"`
	SaturatedFirehoseChs   int          `json:"saturated_firehose_chs"`
	ReconnectReplayTurnsS  float64      `json:"reconnect_replay_turns_per_sec"`
	EstCPUPerPod           float64      `json:"est_cpu_per_pod"`
	EstMemGiBPerPod        float64      `json:"est_mem_gib_per_pod"`
	EstS3PUTsPerSec        float64      `json:"est_s3_puts_per_sec"`
	EstS3GETsPerSec        float64      `json:"est_s3_gets_per_sec"`
	EstS3CostPerMonthUSD   float64      `json:"est_s3_cost_per_month_usd"`
	EstR2CostPerMonthUSD   float64      `json:"est_r2_cost_per_month_usd"`
	EstCostPerMillionMsgs  float64      `json:"est_cost_per_million_msgs_usd"`
	Bottlenecks            []Bottleneck `json:"bottlenecks"`
}

// CurrentDirectCluster models today's examples/chat + examples/chat-upstream
// deployment on unmodified godo server defaults (1:1 WS proxy, MaxStreams=1024).
func CurrentDirectCluster(godoPods, openChannelsPerUser int) ClusterSpec {
	if godoPods < 1 {
		godoPods = 1
	}
	if openChannelsPerUser < 1 {
		openChannelsPerUser = 1
	}
	return ClusterSpec{
		Name:                fmt.Sprintf("current_direct_%dx", godoPods),
		ConnModel:           ConnDirectPerRoom,
		GodoPods:            godoPods,
		GatewayPods:         0,
		CPUPerGodoPod:       1.0,
		MemGiBPerGodoPod:    2.0,
		MaxStreamsPerPod:    1024,
		MaxActorsPerPod:     4096,
		MaxOpenDBsPerPod:    1000,
		MaxRequestsPerActor: 512,
		DiskHighGiBPerPod:   7.0,
		GrowthReserveMiB:    2.0,
		RestoreReserveMiB:   16.0,
		CachesImage:         true,
		GroupCommitWindowMS: 10.0,
		S3PutLatencyMS:      42.0,
		S3GetLatencyMS:      26.5,
		StickyRouting:       false,
		OpenChannelsPerUser: openChannelsPerUser,
	}
}

// CurrentGatewayCluster models the 2-tier gateway-multiplexing pattern on
// unmodified godo server defaults (MaxStreams=1024, DiskHigh=7 GiB, no sticky routing).
func CurrentGatewayCluster(godoPods, gatewayPods int) ClusterSpec {
	if godoPods < 1 {
		godoPods = 1
	}
	if gatewayPods < 1 {
		gatewayPods = 1
	}
	return ClusterSpec{
		Name:                fmt.Sprintf("current_gw_%dx%d", godoPods, gatewayPods),
		ConnModel:           ConnGatewayMux,
		GodoPods:            godoPods,
		GatewayPods:         gatewayPods,
		CPUPerGodoPod:       1.0,
		MemGiBPerGodoPod:    2.0,
		MaxStreamsPerPod:    1024,
		MaxActorsPerPod:     4096,
		MaxOpenDBsPerPod:    1000,
		MaxRequestsPerActor: 512,
		DiskHighGiBPerPod:   7.0,
		GrowthReserveMiB:    2.0,
		RestoreReserveMiB:   16.0,
		CachesImage:         true,
		GroupCommitWindowMS: 10.0,
		S3PutLatencyMS:      42.0,
		S3GetLatencyMS:      26.5,
		StickyRouting:       false,
	}
}

// EnterpriseTunedCluster models godo with configurable MaxStreams, DiskHigh,
// larger per-pod actor limits, and sticky routing behind multiplexing gateways.
func EnterpriseTunedCluster(godoPods, gatewayPods int) ClusterSpec {
	if godoPods < 1 {
		godoPods = 1
	}
	if gatewayPods < 1 {
		gatewayPods = 1
	}
	return ClusterSpec{
		Name:                fmt.Sprintf("enterprise_tuned_%dx%d", godoPods, gatewayPods),
		ConnModel:           ConnGatewayMux,
		GodoPods:            godoPods,
		GatewayPods:         gatewayPods,
		CPUPerGodoPod:       2.0,
		MemGiBPerGodoPod:    4.0,
		MaxStreamsPerPod:    32768,
		MaxActorsPerPod:     16384,
		MaxOpenDBsPerPod:    2500,
		MaxRequestsPerActor: 512,
		DiskHighGiBPerPod:   32.0,
		GrowthReserveMiB:    2.0,
		RestoreReserveMiB:   16.0,
		CachesImage:         true,
		GroupCommitWindowMS: 10.0,
		S3PutLatencyMS:      42.0,
		S3GetLatencyMS:      26.5,
		StickyRouting:       true,
	}
}

func rendezvousOwner(channelID string, pods int) int {
	if pods <= 1 {
		return 0
	}
	best := 0
	var bestHash uint64
	for p := range pods {
		h := fnv.New64a()
		_, _ = fmt.Fprintf(h, "%d:%s", p, channelID)
		score := h.Sum64()
		if p == 0 || score > bestHash {
			bestHash = score
			best = p
		}
	}
	return best
}

// expectedGateways returns the expected number of gateway pods with >=1 online
// subscriber for a channel with onlineSubs spread uniformly across gwPods.
func expectedGateways(onlineSubs, gwPods int) float64 {
	if onlineSubs <= 0 || gwPods <= 0 {
		return 0
	}
	if gwPods == 1 {
		return 1
	}
	pAbsent := math.Pow(1.0-1.0/float64(gwPods), float64(onlineSubs))
	return float64(gwPods) * (1.0 - pAbsent)
}

// Evaluate checks a generated Workload against ClusterSpec using godo's actual
// runtime bounds and returns ranked bottlenecks and cost estimates.
func Evaluate(w *Workload, spec ClusterSpec) EvalReport {
	pods := max(1, spec.GodoPods)
	gwPods := spec.GatewayPods
	if spec.ConnModel == ConnGatewayMux && gwPods < 1 {
		gwPods = 1
	}
	durSec := math.Max(w.Stats.DurationSec, 1.0)
	secBuckets := max(1, int(math.Ceil(durSec)))

	ownerStreams := make([]float64, pods)
	proxyStreams := make([]float64, pods)
	pinnedActors := make([]int, pods)
	activeWriteActors := make([]int, pods)
	chMsgCount := make([]int64, len(w.Channels))
	chGWSubs := make([]float64, len(w.Channels))

	godoFramesBucket := make([]int64, secBuckets)
	gwDelivBucket := make([]int64, secBuckets)
	hubMaxBucket := make([]int64, secBuckets)

	var totalClientSockets float64
	var megaOnlineSum, nonMegaOnlineSum float64
	for _, ch := range w.Channels {
		if ch.Tier == TierMega {
			megaOnlineSum += float64(ch.OnlineSubscribers)
		} else {
			nonMegaOnlineSum += float64(ch.OnlineSubscribers)
		}
	}
	var remDirectSockets float64
	if spec.ConnModel == ConnDirectPerRoom {
		openTabs := max(1, spec.OpenChannelsPerUser)
		totalClientSockets = float64(w.Stats.OnlineUsers * openTabs)
		// Avoid double-counting mega-channel subscribers in totalClientSockets.
		megaUsed := megaOnlineSum
		if openTabs == 1 && w.Config.MegaChannels > 1 {
			megaUsed = megaOnlineSum / float64(w.Config.MegaChannels)
		}
		if megaUsed > totalClientSockets {
			totalClientSockets = megaUsed
		}
		remDirectSockets = math.Max(0, totalClientSockets-megaUsed)
	} else {
		// One multiplexed client socket per online user to the WS gateway tier.
		totalClientSockets = float64(w.Stats.OnlineUsers)
	}

	var totalGodoStreams float64
	var totalPinned int
	for i, ch := range w.Channels {
		owner := rendezvousOwner(ch.ID, pods)
		var ownerLeg float64
		if spec.ConnModel == ConnDirectPerRoom {
			if ch.Tier == TierMega {
				ownerLeg = float64(ch.OnlineSubscribers)
				if spec.OpenChannelsPerUser == 1 && w.Config.MegaChannels > 1 {
					ownerLeg = float64(ch.OnlineSubscribers) / float64(w.Config.MegaChannels)
				}
			} else if ch.OnlineSubscribers > 0 && nonMegaOnlineSum > 0 && remDirectSockets > 0 {
				share := float64(ch.OnlineSubscribers) / nonMegaOnlineSum
				ownerLeg = share * remDirectSockets
			}
			chGWSubs[i] = ownerLeg
		} else {
			ownerLeg = expectedGateways(ch.OnlineSubscribers, gwPods)
			chGWSubs[i] = ownerLeg
		}
		if ownerLeg > 0 {
			ownerStreams[owner] += ownerLeg
			pinnedActors[owner]++
			totalPinned++
			totalGodoStreams += ownerLeg
			if !spec.StickyRouting && pods > 1 {
				// Without sticky routing, (P-1)/P inbound streams hit a non-owner
				// pod first and consume an extra proxy stream slot on that pod.
				proxyLegTotal := ownerLeg * float64(pods-1) / float64(pods)
				totalGodoStreams += proxyLegTotal
				perOther := proxyLegTotal / float64(pods-1)
				for p := range pods {
					if p != owner {
						proxyStreams[p] += perOther
					}
				}
			}
		}
	}

	var totalReplayTurns float64
	var totalS3PUTs float64
	var totalS3GETs float64
	var totalMsgs int64

	// Estimate durable write batching per channel using 1s buckets.
	chBucketMsgs := make([]map[int]int, len(w.Channels))
	for _, ev := range w.Events {
		ch := w.Channels[ev.ChannelIdx]
		b := min(secBuckets-1, max(0, int(ev.At.Seconds())))
		switch ev.Kind {
		case EventSendMessage:
			totalMsgs++
			chMsgCount[ev.ChannelIdx]++
			if chBucketMsgs[ev.ChannelIdx] == nil {
				chBucketMsgs[ev.ChannelIdx] = make(map[int]int)
			}
			chBucketMsgs[ev.ChannelIdx][b]++
			frames := int64(math.Ceil(chGWSubs[ev.ChannelIdx]))
			godoFramesBucket[b] += frames
			gwDelivBucket[b] += int64(ch.OnlineSubscribers)
			if frames > hubMaxBucket[b] {
				hubMaxBucket[b] = frames
			}
		case EventTyping:
			frames := int64(math.Ceil(chGWSubs[ev.ChannelIdx]))
			godoFramesBucket[b] += frames
			gwDelivBucket[b] += int64(ch.OnlineSubscribers)
			if frames > hubMaxBucket[b] {
				hubMaxBucket[b] = frames
			}
		case EventReconnect:
			// actor/events.go:88 reads 16 rows per replay page turn.
			pages := math.Ceil(float64(max(1, ev.MissedMessages)) / 16.0)
			totalReplayTurns += pages
			totalS3GETs += 1.0 // Initial leader/restore check under reconnect.
		case EventReadHistory:
			totalS3GETs += 0.35 // Mix of warm-reopen (0 GET) and cold quiet restore.
		}
	}

	// Single-actor durable commit ceiling under serialized SQLite turn + S3 PUT RTT.
	commitCycleSec := math.Max(0.005, (spec.S3PutLatencyMS+spec.GroupCommitWindowMS*0.5)/1000.0)
	maxBatchesPerSec := 1.0 / commitCycleSec
	// With GroupCommitWindowMS=10ms, a hot actor can fold multiple queued writes per PUT
	// up to MaxRequestsPerActor in flight, but queueing delay climbs past ~25-40 msg/s.
	estMaxFirehoseRPS := math.Min(float64(spec.MaxRequestsPerActor), maxBatchesPerSec*math.Max(1.0, spec.GroupCommitWindowMS/2.0))
	var maxObservedFirehoseRPS float64
	var saturatedFirehose int

	for i, ch := range w.Channels {
		owner := rendezvousOwner(ch.ID, pods)
		if chMsgCount[i] > 0 {
			activeWriteActors[owner]++
		}
		if ch.Tier == TierFirehose {
			rps := float64(chMsgCount[i]) / durSec
			if rps > maxObservedFirehoseRPS {
				maxObservedFirehoseRPS = rps
			}
			if rps > maxBatchesPerSec*0.85 {
				saturatedFirehose++
			}
		}
		for _, cnt := range chBucketMsgs[i] {
			// Approximate group-commit coalescing within each 1s window.
			effectiveWindows := 1000.0 / math.Max(1.0, spec.GroupCommitWindowMS+spec.S3PutLatencyMS)
			puts := math.Min(float64(cnt), math.Max(1.0, effectiveWindows))
			totalS3PUTs += puts
		}
	}

	var peakStreamsPod int64
	var streamRejections int64
	var peakPinnedPod, peakOpenDBsPod int
	for p := range pods {
		st := int64(math.Ceil(ownerStreams[p] + proxyStreams[p]))
		if st > peakStreamsPod {
			peakStreamsPod = st
		}
		if st > int64(spec.MaxStreamsPerPod) {
			streamRejections += st - int64(spec.MaxStreamsPerPod)
		}
		if pinnedActors[p] > peakPinnedPod {
			peakPinnedPod = pinnedActors[p]
		}
		if activeWriteActors[p] > peakOpenDBsPod {
			peakOpenDBsPod = activeWriteActors[p]
		}
	}

	// Disk reservation accounting (actor/cache.go:92 doubles reserve when CachesImage).
	imgMul := 1.0
	if spec.CachesImage {
		imgMul = 2.0
	}
	perOpenMiB := imgMul * spec.GrowthReserveMiB
	perWarmMiB := imgMul * 0.25 // Small folded SQLite file retained on disk for pinned rooms.
	warmPinned := max(0, peakPinnedPod-min(peakOpenDBsPod, spec.MaxOpenDBsPerPod))
	concurrentRestores := math.Min(32.0, float64(max(1, peakPinnedPod/10)))
	peakDiskMiB := float64(min(peakOpenDBsPod, spec.MaxOpenDBsPerPod))*perOpenMiB +
		float64(warmPinned)*perWarmMiB +
		concurrentRestores*(imgMul*spec.RestoreReserveMiB+1.0)
	peakDiskGiB := peakDiskMiB / 1024.0

	var peakGodoFrames, peakGWDeliv, peakHubFanout int64
	for b := range secBuckets {
		if godoFramesBucket[b] > peakGodoFrames {
			peakGodoFrames = godoFramesBucket[b]
		}
		if gwDelivBucket[b] > peakGWDeliv {
			peakGWDeliv = gwDelivBucket[b]
		}
		if hubMaxBucket[b] > peakHubFanout {
			peakHubFanout = hubMaxBucket[b]
		}
	}

	// CPU & RAM estimate anchored to measured e51b944 benchmark (~2,400 mixed RPS/core, ~4,100 read RPS/core).
	avgMsgPerSec := float64(totalMsgs) / durSec
	avgFramesPerSec := float64(peakGodoFrames) * 0.45
	hopFactor := 1.0
	if !spec.StickyRouting && pods > 1 {
		hopFactor = 1.0 + 0.35*float64(pods-1)/float64(pods)
	}
	replayTurnsPerSec := totalReplayTurns / durSec
	estTotalCPU := (avgMsgPerSec/700.0 + replayTurnsPerSec/1800.0 + avgFramesPerSec/25000.0) * hopFactor
	estCPUPerPod := estTotalCPU / float64(pods)

	// Per-stream RAM (~24 KiB goroutines/buffers + up to 256 KiB slow-subscriber cap) + base runtime + open SQLite.
	streamMemGiB := float64(peakStreamsPod) * 32.0 / (1024.0 * 1024.0)
	dbMemGiB := float64(min(peakOpenDBsPod, spec.MaxOpenDBsPerPod)) * 0.16 / 1024.0
	actorMemGiB := float64(peakPinnedPod) * 0.008 / 1024.0
	estMemPerPod := 0.11 + streamMemGiB + dbMemGiB + actorMemGiB

	// Projected monthly S3 & R2 request costs (constant traffic assumption).
	putsPerSec := totalS3PUTs / durSec
	getsPerSec := totalS3GETs / durSec
	secPerMonth := 30.0 * 24.0 * 3600.0
	s3Monthly := (putsPerSec*5.00 + getsPerSec*0.40) * secPerMonth / 1e6
	r2Monthly := (putsPerSec*4.50 + getsPerSec*0.36) * secPerMonth / 1e6
	costPerMMsgs := 0.0
	if totalMsgs > 0 {
		costPerMMsgs = (totalS3PUTs*5.00 + totalS3GETs*0.40) / float64(totalMsgs)
	}

	var bottlenecks []Bottleneck
	addBN := func(sev, res, limit, obs string, ratio float64, src, detail string) {
		bottlenecks = append(bottlenecks, Bottleneck{
			Severity: sev, Resource: res, PodLimit: limit, Observed: obs,
			Ratio: math.Round(ratio*100) / 100, Source: src, Detail: detail,
		})
	}

	if peakStreamsPod > int64(spec.MaxStreamsPerPod) {
		addBN(
			"critical", "MaxStreamsPerPod",
			fmt.Sprintf("%d", spec.MaxStreamsPerPod),
			fmt.Sprintf("%d", peakStreamsPod),
			float64(peakStreamsPod)/float64(max(1, spec.MaxStreamsPerPod)),
			"actor/actor.go:210",
			fmt.Sprintf("%d stream subscriptions rejected with ErrOverloaded / WS 1013 on peak pod", streamRejections),
		)
	}
	if peakPinnedPod > spec.MaxActorsPerPod {
		addBN(
			"critical", "MaxActorsPerPod (pinned)",
			fmt.Sprintf("%d", spec.MaxActorsPerPod),
			fmt.Sprintf("%d", peakPinnedPod),
			float64(peakPinnedPod)/float64(max(1, spec.MaxActorsPerPod)),
			"actor/cache.go:22",
			"Subscribed channels keep hub non-empty and block Tier-2 eviction, exhausting actor slots",
		)
	}
	if peakDiskGiB > spec.DiskHighGiBPerPod {
		addBN(
			"critical", "DiskHighPerPod",
			fmt.Sprintf("%.1f GiB", spec.DiskHighGiBPerPod),
			fmt.Sprintf("%.1f GiB", peakDiskGiB),
			peakDiskGiB/math.Max(0.1, spec.DiskHighGiBPerPod),
			"actor/actor.go:194 & actor/cache.go:92",
			"Hardcoded 7 GiB DiskHigh (with 2x CachesImage reservation) triggers Tier-1/Tier-2 pressure & 429s",
		)
	}
	if estMemPerPod > spec.MemGiBPerGodoPod*0.90 {
		addBN(
			"critical", "MemPerPod",
			fmt.Sprintf("%.2f GiB", spec.MemGiBPerGodoPod),
			fmt.Sprintf("%.2f GiB", estMemPerPod),
			estMemPerPod/math.Max(0.1, spec.MemGiBPerGodoPod),
			"actor/hub.go:22 & actor/stream.go:148",
			"Goroutines, transport buffers, and per-stream 256 KiB queues threaten pod memory limit",
		)
	}
	if estCPUPerPod > spec.CPUPerGodoPod*0.80 {
		sev := "warning"
		if estCPUPerPod > spec.CPUPerGodoPod {
			sev = "critical"
		}
		addBN(
			sev, "CPUPerPod",
			fmt.Sprintf("%.2f vCPU", spec.CPUPerGodoPod),
			fmt.Sprintf("%.2f vCPU", estCPUPerPod),
			estCPUPerPod/math.Max(0.1, spec.CPUPerGodoPod),
			"actor/turn.go & internal/cluster/stream.go",
			"Projected CPU exceeds healthy headroom (80% target) under sustained writes/fan-out/forwarding",
		)
	}
	if spec.ConnModel == ConnDirectPerRoom && w.Stats.PeakFanoutPerSec > 10000 {
		addBN(
			"critical", "HubBroadcastFanout",
			"~10k direct frames/s/actor",
			fmt.Sprintf("%d frames/s", peakHubFanout),
			float64(peakHubFanout)/10000.0,
			"actor/hub.go:116 & actor/websocket.go:38",
			"Single owner holds hub.mu across all direct subscribers and protojson-marshals per socket",
		)
	}
	if saturatedFirehose > 0 {
		addBN(
			"warning", "SingleActorWriteRate",
			fmt.Sprintf("%.1f batches/s (~42ms PUT)", maxBatchesPerSec),
			fmt.Sprintf("%.1f msg/s peak", maxObservedFirehoseRPS),
			maxObservedFirehoseRPS/math.Max(1.0, maxBatchesPerSec),
			"examples/internal/actors/chatroom/actor.go",
			fmt.Sprintf("%d firehose channel(s) rely on group-commit batching to keep up with S3 PUT RTT", saturatedFirehose),
		)
	}
	if gwPods > 64 {
		addBN(
			"critical", "ClusterMaxStreamPeers",
			"64 stream pools",
			fmt.Sprintf("%d peers", gwPods),
			float64(gwPods)/64.0,
			"internal/cluster/peer.go:65",
			"Router caps pooled stream peers at 64 (godo-to-godo only)",
		)
	}
	if spec.GodoPods > 64 {
		addBN(
			"critical", "ClusterMaxStreamPeers",
			"64 godo stream pools",
			fmt.Sprintf("%d godo pods", spec.GodoPods),
			float64(spec.GodoPods)/64.0,
			"internal/cluster/peer.go:65",
			"Router retires/rejects peer stream pools past maxStreamPeers=64",
		)
	}
	if peakOpenDBsPod > spec.MaxOpenDBsPerPod {
		addBN(
			"warning", "MaxOpenDBsPerPod",
			fmt.Sprintf("%d", spec.MaxOpenDBsPerPod),
			fmt.Sprintf("%d", peakOpenDBsPod),
			float64(peakOpenDBsPod)/float64(max(1, spec.MaxOpenDBsPerPod)),
			"actor/cache.go:56",
			"Open SQLite handles exceed MaxOpenDBs; adaptive Tier-1 closes keep leases intact at 0 PUTs",
		)
	}
	if !spec.StickyRouting && pods > 1 && totalGodoStreams > 1000 {
		addBN(
			"warning", "NonStickyForwardingTax",
			"0% proxy hops",
			fmt.Sprintf("%.1f%% proxy hops", 100.0*float64(pods-1)/float64(pods)),
			float64(pods-1)/float64(pods),
			"internal/cluster/stream.go:144",
			"Round-robin routing nearly doubles godo stream slots and adds mTLS hop CPU/latency",
		)
	}
	sort.Slice(bottlenecks, func(i, j int) bool {
		if bottlenecks[i].Severity != bottlenecks[j].Severity {
			return bottlenecks[i].Severity == "critical"
		}
		return bottlenecks[i].Ratio > bottlenecks[j].Ratio
	})

	pass := true
	for _, b := range bottlenecks {
		if b.Severity == "critical" {
			pass = false
			break
		}
	}

	var socketsPerGW int64
	if gwPods > 0 {
		socketsPerGW = int64(math.Ceil(totalClientSockets / float64(gwPods)))
	}

	return EvalReport{
		WorkloadName:           w.Config.Name,
		ClusterName:            spec.Name,
		ConnModel:              spec.ConnModel.String(),
		GodoPods:               pods,
		GatewayPods:            gwPods,
		Pass:                   pass,
		ClientSocketsTotal:     int64(math.Round(totalClientSockets)),
		ClientSocketsPerGW:     socketsPerGW,
		GodoStreamsCluster:     int64(math.Ceil(totalGodoStreams)),
		PeakStreamsPerPod:      peakStreamsPod,
		StreamRejections:       streamRejections,
		PinnedActorsCluster:    totalPinned,
		PeakPinnedActorsPerPod: peakPinnedPod,
		PeakOpenDBsPerPod:      peakOpenDBsPod,
		PeakReservedDiskGiB:    math.Round(peakDiskGiB*100) / 100,
		PeakHubFanoutPerSec:    peakHubFanout,
		PeakGodoFramesPerSec:   peakGodoFrames,
		PeakGWDeliveriesPerSec: peakGWDeliv,
		EstMaxFirehoseRate:     math.Round(estMaxFirehoseRPS*10) / 10,
		MaxObservedFirehoseRPS: math.Round(maxObservedFirehoseRPS*10) / 10,
		SaturatedFirehoseChs:   saturatedFirehose,
		ReconnectReplayTurnsS:  math.Round(replayTurnsPerSec*10) / 10,
		EstCPUPerPod:           math.Round(estCPUPerPod*100) / 100,
		EstMemGiBPerPod:        math.Round(estMemPerPod*100) / 100,
		EstS3PUTsPerSec:        math.Round(putsPerSec*10) / 10,
		EstS3GETsPerSec:        math.Round(getsPerSec*10) / 10,
		EstS3CostPerMonthUSD:   math.Round(s3Monthly*100) / 100,
		EstR2CostPerMonthUSD:   math.Round(r2Monthly*100) / 100,
		EstCostPerMillionMsgs:  math.Round(costPerMMsgs*100) / 100,
		Bottlenecks:            bottlenecks,
	}
}
