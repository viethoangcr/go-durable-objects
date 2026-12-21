package sim

import (
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"time"
)

// ChannelSpec describes a single simulated Slack-like channel.
type ChannelSpec struct {
	ID                string  `json:"id"`
	Tier              Tier    `json:"tier"`
	Members           int     `json:"members"`
	OnlineSubscribers int     `json:"online_subscribers"`
	BaseMsgPerSec     float64 `json:"base_msg_per_sec"`
}

// Event is a single timestamped client or bot action in the generated workload.
type Event struct {
	At             time.Duration `json:"at_ns"`
	ChannelIdx     int           `json:"channel_idx"`
	Kind           EventKind     `json:"kind"`
	PayloadBytes   int           `json:"payload_bytes,omitempty"`
	MissedMessages int           `json:"missed_messages,omitempty"`
	IsBurst        bool          `json:"is_burst,omitempty"`
}

// TierStats aggregates volume and fan-out metrics for one channel tier.
type TierStats struct {
	Channels          int     `json:"channels"`
	ZeroMsgChannels   int     `json:"zero_msg_channels"`
	TotalMembers      int64   `json:"total_members"`
	OnlineSubs        int64   `json:"online_subs"`
	Messages          int64   `json:"messages"`
	TypingEvents      int64   `json:"typing_events"`
	FanoutDeliveries  int64   `json:"fanout_deliveries"`
	AvgMsgPerSec      float64 `json:"avg_msg_per_sec"`
	AvgFanoutPerSec   float64 `json:"avg_fanout_per_sec"`
	PeakFanoutPerSec  int64   `json:"peak_fanout_per_sec"`
	MaxChannelMsgsSec float64 `json:"max_channel_msgs_sec"`
}

// ChannelRank identifies a top channel by write rate or fan-out deliveries.
type ChannelRank struct {
	ID                string  `json:"id"`
	Tier              string  `json:"tier"`
	Members           int     `json:"members"`
	OnlineSubscribers int     `json:"online_subscribers"`
	Messages          int64   `json:"messages"`
	MsgPerSec         float64 `json:"msg_per_sec"`
	FanoutDeliveries  int64   `json:"fanout_deliveries"`
}

// WorkloadStats summarizes the generated enterprise chat traffic.
type WorkloadStats struct {
	DurationSec             float64              `json:"duration_sec"`
	Users                   int                  `json:"users"`
	OnlineUsers             int                  `json:"online_users"`
	Channels                int                  `json:"channels"`
	ActiveSubChannels       int                  `json:"active_sub_channels"`
	TotalMemberships        int64                `json:"total_memberships"`
	TotalOnlineSubs         int64                `json:"total_online_subs"`
	AvgChannelsPerUser      float64              `json:"avg_channels_per_user"`
	TotalEvents             int64                `json:"total_events"`
	SendMessages            int64                `json:"send_messages"`
	TypingEvents            int64                `json:"typing_events"`
	ReconnectEvents         int64                `json:"reconnect_events"`
	ReadHistoryEvents       int64                `json:"read_history_events"`
	ZeroMsgChannelPct       float64              `json:"zero_msg_channel_pct"`
	QuietZeroMsgPct         float64              `json:"quiet_zero_msg_pct"`
	TotalFanoutDeliveries   int64                `json:"total_fanout_deliveries"`
	AvgMsgPerSec            float64              `json:"avg_msg_per_sec"`
	PeakMsgPerSec           int64                `json:"peak_msg_per_sec"`
	AvgFanoutPerSec         float64              `json:"avg_fanout_per_sec"`
	PeakFanoutPerSec        int64                `json:"peak_fanout_per_sec"`
	ByTier                  map[string]TierStats `json:"by_tier"`
	TopChannelsByWrites     []ChannelRank        `json:"top_channels_by_writes"`
	TopChannelsByFanout     []ChannelRank        `json:"top_channels_by_fanout"`
	MegaShareOfTotalMembers float64              `json:"mega_share_of_total_members"`
}

// Workload is the deterministic output of Generate.
type Workload struct {
	Config   Config        `json:"config"`
	Channels []ChannelSpec `json:"channels"`
	Events   []Event       `json:"events"`
	Stats    WorkloadStats `json:"stats"`
}

var megaNames = []string{
	"general", "announcements", "all-hands", "company-updates", "town-hall",
	"product-launches", "engineering-all", "global-news",
}

func logUniform(rng *rand.Rand, lo, hi float64) float64 {
	if hi <= lo || lo <= 0 {
		return lo
	}
	return math.Exp(math.Log(lo) + rng.Float64()*(math.Log(hi)-math.Log(lo)))
}

func expWait(rng *rand.Rand, ratePerSec float64) time.Duration {
	if ratePerSec <= 0 {
		return time.Duration(math.MaxInt64)
	}
	u := rng.Float64()
	if u < 1e-12 {
		u = 1e-12
	}
	sec := -math.Log(u) / ratePerSec
	return time.Duration(sec * float64(time.Second))
}

func samplePayload(rng *rand.Rand, cfg Config) int {
	if rng.Float64() < cfg.LongPayloadProb {
		return max(64, int(float64(cfg.LongPayloadBytes)*(0.6+0.8*rng.Float64())))
	}
	// Right-skewed chat message size around PayloadBytesMean.
	n := int(float64(cfg.PayloadBytesMean) * math.Exp(0.45*rng.NormFloat64()))
	return max(24, min(cfg.LongPayloadBytes, n))
}

// Generate builds a deterministic, time-sorted enterprise chat workload.
func Generate(cfg Config) (*Workload, error) {
	cfg.Defaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	rng := rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x9e3779b97f4a7c15))
	dur := cfg.Duration
	durSec := dur.Seconds()
	onlineUsers := max(1, int(math.Round(float64(cfg.Users)*cfg.OnlineFraction)))

	// Partition channel counts across tiers.
	rem := cfg.Channels - cfg.MegaChannels - cfg.FirehoseChannels
	activeCount := int(math.Round(float64(rem) * cfg.ActiveChannelFrac))
	if rem > 0 && activeCount == 0 && cfg.ActiveChannelFrac > 0 {
		activeCount = 1
	}
	if activeCount > rem {
		activeCount = rem
	}
	quietCount := rem - activeCount

	channels := make([]ChannelSpec, 0, cfg.Channels)
	// Mega channels: ~50% of the company (+/-10%).
	for i := range cfg.MegaChannels {
		name := fmt.Sprintf("mega-%02d", i+1)
		if i < len(megaNames) {
			name = megaNames[i]
		}
		jitter := 0.90 + 0.20*rng.Float64()
		members := max(1, min(cfg.Users, int(math.Round(float64(cfg.Users)*cfg.MegaSubscriberFrac*jitter))))
		if i == 0 {
			// Anchor #general cleanly at MegaSubscriberFrac.
			members = max(1, min(cfg.Users, int(math.Round(float64(cfg.Users)*cfg.MegaSubscriberFrac))))
		}
		online := max(1, min(members, int(math.Round(float64(members)*cfg.OnlineFraction))))
		channels = append(channels, ChannelSpec{
			ID:                name,
			Tier:              TierMega,
			Members:           members,
			OnlineSubscribers: online,
			BaseMsgPerSec:     cfg.MegaBaseMsgPerSec,
		})
	}

	// Firehose channels: ops/CI/alerts with sustained high write rates.
	firehoseMaxSub := max(cfg.FirehoseSubMin, min(cfg.FirehoseSubMax, max(10, cfg.Users/5)))
	firehoseMinSub := min(cfg.FirehoseSubMin, firehoseMaxSub)
	for i := range cfg.FirehoseChannels {
		members := max(1, min(cfg.Users, int(math.Round(logUniform(rng, float64(max(1, firehoseMinSub)), float64(firehoseMaxSub))))))
		online := max(1, min(members, int(math.Round(float64(members)*cfg.OnlineFraction))))
		rate := logUniform(rng, cfg.FirehoseMsgPerSecMin, cfg.FirehoseMsgPerSecMax)
		channels = append(channels, ChannelSpec{
			ID:                fmt.Sprintf("firehose-%03d", i+1),
			Tier:              TierFirehose,
			Members:           members,
			OnlineSubscribers: online,
			BaseMsgPerSec:     rate,
		})
	}

	// Distribute remaining membership budget across active and quiet channels.
	var usedMembers int64
	for _, ch := range channels {
		usedMembers += int64(ch.Members)
	}
	targetTotal := int64(cfg.Users) * int64(cfg.AvgChannelsPerUser)
	remBudget := max(int64(activeCount+quietCount)*2, targetTotal-usedMembers)

	rawWeights := make([]float64, activeCount+quietCount)
	var sumWeights float64
	for i := range activeCount {
		// Active team channels skew larger (~2.5x weight vs quiet).
		w := 2.5 * math.Exp(0.75*rng.NormFloat64())
		rawWeights[i] = w
		sumWeights += w
	}
	for i := range quietCount {
		w := math.Exp(0.70 * rng.NormFloat64())
		rawWeights[activeCount+i] = w
		sumWeights += w
	}
	scale := float64(remBudget) / math.Max(sumWeights, 1e-9)

	for i := range activeCount {
		members := max(2, min(cfg.Users, int(math.Round(rawWeights[i]*scale))))
		online := max(1, min(members, int(math.Round(float64(members)*cfg.OnlineFraction))))
		rate := logUniform(rng, cfg.ActiveMsgPerSecMin, cfg.ActiveMsgPerSecMax)
		channels = append(channels, ChannelSpec{
			ID:                fmt.Sprintf("team-%04d", i+1),
			Tier:              TierActive,
			Members:           members,
			OnlineSubscribers: online,
			BaseMsgPerSec:     rate,
		})
	}
	for i := range quietCount {
		members := max(2, min(cfg.Users, int(math.Round(rawWeights[activeCount+i]*scale))))
		expectedOnline := float64(members) * cfg.OnlineFraction
		online := min(members, int(math.Round(expectedOnline)))
		if online == 0 && expectedOnline > 0.25 {
			online = 1
		}
		rate := logUniform(rng, cfg.QuietMsgPerSecMin, cfg.QuietMsgPerSecMax)
		channels = append(channels, ChannelSpec{
			ID:                fmt.Sprintf("quiet-%05d", i+1),
			Tier:              TierQuiet,
			Members:           members,
			OnlineSubscribers: online,
			BaseMsgPerSec:     rate,
		})
	}

	events := make([]Event, 0, min(500000, max(256, int(durSec*float64(cfg.FirehoseChannels)*12))))
	var (
		subWeights = make([]float64, len(channels))
		subTotal   float64
		quietIdxs  = make([]int, 0, quietCount)
	)
	for i, ch := range channels {
		subWeights[i] = float64(ch.OnlineSubscribers)
		subTotal += subWeights[i]
		if ch.Tier == TierQuiet {
			quietIdxs = append(quietIdxs, i)
		}
	}

	// Build CDF for subscriber-weighted reconnect selection.
	subCDF := make([]float64, len(channels))
	running := 0.0
	for i, w := range subWeights {
		running += w / math.Max(subTotal, 1e-9)
		subCDF[i] = running
	}

	for idx, ch := range channels {
		switch ch.Tier {
		case TierMega:
			// Low baseline Poisson traffic.
			for t := expWait(rng, ch.BaseMsgPerSec); t < dur; t += expWait(rng, ch.BaseMsgPerSec) {
				if cfg.TypingRatio > 0 && rng.Float64() < cfg.TypingRatio {
					lead := time.Duration(400+rng.IntN(1200)) * time.Millisecond
					if t >= lead {
						events = append(events, Event{At: t - lead, ChannelIdx: idx, Kind: EventTyping})
					}
				}
				events = append(events, Event{At: t, ChannelIdx: idx, Kind: EventSendMessage, PayloadBytes: samplePayload(rng, cfg)})
			}
			// Scheduled town-hall / all-hands burst windows (staggered with slight overlap).
			burstDur := min(cfg.MegaBurstDuration, dur)
			if cfg.MegaBursts > 0 && burstDur > 0 && cfg.MegaBurstMsgPerSec > 0 {
				slack := max(time.Duration(0), dur-burstDur)
				for b := range cfg.MegaBursts {
					var start time.Duration
					if slack > 0 {
						frac := math.Mod(float64(idx)*0.18+float64(b)*0.45+0.15, 0.85)
						start = time.Duration(frac * float64(slack))
					}
					end := min(dur, start+burstDur)
					for t := start + expWait(rng, cfg.MegaBurstMsgPerSec); t < end; t += expWait(rng, cfg.MegaBurstMsgPerSec) {
						events = append(events, Event{
							At: t, ChannelIdx: idx, Kind: EventSendMessage,
							PayloadBytes: samplePayload(rng, cfg), IsBurst: true,
						})
					}
				}
			}

		case TierFirehose:
			// Sustained high-frequency stream with occasional 2x incident spikes.
			hasSpike := rng.Float64() < 0.15
			var spikeStart, spikeEnd time.Duration
			if hasSpike && dur > 10*time.Second {
				spikeLen := min(dur/4, 12*time.Second)
				spikeStart = time.Duration(rng.Float64() * float64(dur-spikeLen))
				spikeEnd = spikeStart + spikeLen
			}
			for t := time.Duration(0); t < dur; {
				rate := ch.BaseMsgPerSec
				burst := false
				if hasSpike && t >= spikeStart && t < spikeEnd {
					rate *= 2.0
					burst = true
				}
				dt := expWait(rng, rate)
				t += dt
				if t >= dur {
					break
				}
				events = append(events, Event{
					At: t, ChannelIdx: idx, Kind: EventSendMessage,
					PayloadBytes: samplePayload(rng, cfg), IsBurst: burst,
				})
			}

		case TierActive:
			// Bursty conversation threads: cluster start events emit 3-10 replies.
			avgCluster := float64(cfg.ActiveClusterMin+cfg.ActiveClusterMax) / 2.0
			clusterRate := ch.BaseMsgPerSec / math.Max(avgCluster, 1.0)
			for t0 := expWait(rng, clusterRate); t0 < dur; t0 += expWait(rng, clusterRate) {
				span := cfg.ActiveClusterMax - cfg.ActiveClusterMin + 1
				n := cfg.ActiveClusterMin + rng.IntN(span)
				window := time.Duration(10+rng.IntN(35)) * time.Second
				for m := range n {
					offset := time.Duration(0)
					if m > 0 {
						offset = time.Duration(rng.Float64() * float64(window))
					}
					t := t0 + offset
					if t >= dur {
						continue
					}
					if cfg.TypingRatio > 0 && rng.Float64() < cfg.TypingRatio {
						lead := time.Duration(500+rng.IntN(1500)) * time.Millisecond
						if t >= lead {
							events = append(events, Event{At: t - lead, ChannelIdx: idx, Kind: EventTyping})
						}
					}
					events = append(events, Event{
						At: t, ChannelIdx: idx, Kind: EventSendMessage,
						PayloadBytes: samplePayload(rng, cfg),
					})
				}
			}

		case TierQuiet:
			for t := expWait(rng, ch.BaseMsgPerSec); t < dur; t += expWait(rng, ch.BaseMsgPerSec) {
				events = append(events, Event{
					At: t, ChannelIdx: idx, Kind: EventSendMessage,
					PayloadBytes: samplePayload(rng, cfg),
				})
			}
		}
	}

	// Reconnect wave across online subscribers (weighted by channel OnlineSubscribers).
	reconnectRate := float64(onlineUsers) * cfg.ReconnectRatePerUserPerMin / 60.0
	if reconnectRate > 0 && len(channels) > 0 {
		for t := expWait(rng, reconnectRate); t < dur; t += expWait(rng, reconnectRate) {
			idx := sort.SearchFloat64s(subCDF, rng.Float64())
			if idx >= len(channels) {
				idx = len(channels) - 1
			}
			missed := 5 + rng.IntN(96)
			events = append(events, Event{
				At: t, ChannelIdx: idx, Kind: EventReconnect, MissedMessages: missed,
			})
		}
	}

	// Quiet-channel history reads (simulates cold restore / warm reopen clicks).
	quietReadRate := cfg.QuietReadRatePerSec
	if quietReadRate == 0 && len(quietIdxs) > 0 {
		quietReadRate = min(200.0, max(0.5, float64(onlineUsers)*0.002))
	}
	if quietReadRate > 0 && len(quietIdxs) > 0 {
		for t := expWait(rng, quietReadRate); t < dur; t += expWait(rng, quietReadRate) {
			idx := quietIdxs[rng.IntN(len(quietIdxs))]
			events = append(events, Event{At: t, ChannelIdx: idx, Kind: EventReadHistory})
		}
	}

	sort.Slice(events, func(i, j int) bool {
		if events[i].At != events[j].At {
			return events[i].At < events[j].At
		}
		return events[i].Kind < events[j].Kind
	})

	stats := computeStats(cfg, onlineUsers, channels, events)
	return &Workload{
		Config:   cfg,
		Channels: channels,
		Events:   events,
		Stats:    stats,
	}, nil
}

func computeStats(cfg Config, onlineUsers int, channels []ChannelSpec, events []Event) WorkloadStats {
	durSec := cfg.Duration.Seconds()
	secBuckets := max(1, int(math.Ceil(durSec)))
	msgPerSecBucket := make([]int64, secBuckets)
	fanoutPerSecBucket := make([]int64, secBuckets)
	tierFanoutBuckets := map[Tier][]int64{
		TierMega:     make([]int64, secBuckets),
		TierFirehose: make([]int64, secBuckets),
		TierActive:   make([]int64, secBuckets),
		TierQuiet:    make([]int64, secBuckets),
	}
	chMsgs := make([]int64, len(channels))
	chTyping := make([]int64, len(channels))

	byTier := map[Tier]*TierStats{
		TierMega:     {},
		TierFirehose: {},
		TierActive:   {},
		TierQuiet:    {},
	}
	var totalMemberships, totalOnlineSubs int64
	var activeSubChannels int
	for _, ch := range channels {
		ts := byTier[ch.Tier]
		ts.Channels++
		ts.TotalMembers += int64(ch.Members)
		ts.OnlineSubs += int64(ch.OnlineSubscribers)
		totalMemberships += int64(ch.Members)
		totalOnlineSubs += int64(ch.OnlineSubscribers)
		if ch.OnlineSubscribers > 0 {
			activeSubChannels++
		}
	}

	var sendCount, typingCount, reconnectCount, readCount, totalFanout int64
	for _, ev := range events {
		ch := channels[ev.ChannelIdx]
		ts := byTier[ch.Tier]
		b := min(secBuckets-1, max(0, int(ev.At/time.Second)))
		switch ev.Kind {
		case EventSendMessage:
			sendCount++
			chMsgs[ev.ChannelIdx]++
			ts.Messages++
			del := int64(ch.OnlineSubscribers)
			ts.FanoutDeliveries += del
			totalFanout += del
			msgPerSecBucket[b]++
			fanoutPerSecBucket[b] += del
			tierFanoutBuckets[ch.Tier][b] += del
		case EventTyping:
			typingCount++
			chTyping[ev.ChannelIdx]++
			ts.TypingEvents++
			del := int64(ch.OnlineSubscribers)
			ts.FanoutDeliveries += del
			totalFanout += del
			fanoutPerSecBucket[b] += del
			tierFanoutBuckets[ch.Tier][b] += del
		case EventReconnect:
			reconnectCount++
		case EventReadHistory:
			readCount++
		}
	}

	ranks := make([]ChannelRank, len(channels))
	var zeroMsgTotal int
	for i, ch := range channels {
		ts := byTier[ch.Tier]
		msgs := chMsgs[i]
		if msgs == 0 {
			ts.ZeroMsgChannels++
			zeroMsgTotal++
		}
		mps := float64(msgs) / math.Max(durSec, 1e-9)
		if mps > ts.MaxChannelMsgsSec {
			ts.MaxChannelMsgsSec = mps
		}
		deliv := (msgs + chTyping[i]) * int64(ch.OnlineSubscribers)
		ranks[i] = ChannelRank{
			ID:                ch.ID,
			Tier:              ch.Tier.String(),
			Members:           ch.Members,
			OnlineSubscribers: ch.OnlineSubscribers,
			Messages:          msgs,
			MsgPerSec:         math.Round(mps*100) / 100,
			FanoutDeliveries:  deliv,
		}
	}

	topWrites := make([]ChannelRank, len(ranks))
	copy(topWrites, ranks)
	sort.Slice(topWrites, func(i, j int) bool {
		if topWrites[i].Messages != topWrites[j].Messages {
			return topWrites[i].Messages > topWrites[j].Messages
		}
		return topWrites[i].ID < topWrites[j].ID
	})
	if len(topWrites) > 5 {
		topWrites = topWrites[:5]
	}

	topFanout := make([]ChannelRank, len(ranks))
	copy(topFanout, ranks)
	sort.Slice(topFanout, func(i, j int) bool {
		if topFanout[i].FanoutDeliveries != topFanout[j].FanoutDeliveries {
			return topFanout[i].FanoutDeliveries > topFanout[j].FanoutDeliveries
		}
		return topFanout[i].ID < topFanout[j].ID
	})
	if len(topFanout) > 5 {
		topFanout = topFanout[:5]
	}

	var peakMsg, peakFanout int64
	for _, v := range msgPerSecBucket {
		if v > peakMsg {
			peakMsg = v
		}
	}
	for _, v := range fanoutPerSecBucket {
		if v > peakFanout {
			peakFanout = v
		}
	}

	tierMap := make(map[string]TierStats, 4)
	for tier, ts := range byTier {
		var p int64
		for _, v := range tierFanoutBuckets[tier] {
			if v > p {
				p = v
			}
		}
		ts.PeakFanoutPerSec = p
		ts.AvgMsgPerSec = math.Round((float64(ts.Messages)/math.Max(durSec, 1e-9))*100) / 100
		ts.AvgFanoutPerSec = math.Round((float64(ts.FanoutDeliveries)/math.Max(durSec, 1e-9))*100) / 100
		ts.MaxChannelMsgsSec = math.Round(ts.MaxChannelMsgsSec*100) / 100
		tierMap[tier.String()] = *ts
	}

	quietZeroPct := 0.0
	if q := byTier[TierQuiet]; q.Channels > 0 {
		quietZeroPct = math.Round(10000.0*float64(q.ZeroMsgChannels)/float64(q.Channels)) / 100.0
	}
	megaShare := 0.0
	if totalMemberships > 0 {
		megaShare = math.Round(10000.0*float64(byTier[TierMega].TotalMembers)/float64(totalMemberships)) / 100.0
	}

	return WorkloadStats{
		DurationSec:             durSec,
		Users:                   cfg.Users,
		OnlineUsers:             onlineUsers,
		Channels:                len(channels),
		ActiveSubChannels:       activeSubChannels,
		TotalMemberships:        totalMemberships,
		TotalOnlineSubs:         totalOnlineSubs,
		AvgChannelsPerUser:      math.Round(100.0*float64(totalMemberships)/float64(max(1, cfg.Users))) / 100.0,
		TotalEvents:             int64(len(events)),
		SendMessages:            sendCount,
		TypingEvents:            typingCount,
		ReconnectEvents:         reconnectCount,
		ReadHistoryEvents:       readCount,
		ZeroMsgChannelPct:       math.Round(10000.0*float64(zeroMsgTotal)/float64(max(1, len(channels)))) / 100.0,
		QuietZeroMsgPct:         quietZeroPct,
		TotalFanoutDeliveries:   totalFanout,
		AvgMsgPerSec:            math.Round((float64(sendCount)/math.Max(durSec, 1e-9))*100) / 100,
		PeakMsgPerSec:           peakMsg,
		AvgFanoutPerSec:         math.Round((float64(totalFanout)/math.Max(durSec, 1e-9))*100) / 100,
		PeakFanoutPerSec:        peakFanout,
		ByTier:                  tierMap,
		TopChannelsByWrites:     topWrites,
		TopChannelsByFanout:     topFanout,
		MegaShareOfTotalMembers: megaShare,
	}
}
