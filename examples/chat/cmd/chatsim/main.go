// Command chatsim generates realistic Slack-like enterprise chat workloads,
// evaluates godo capacity limits across company scales, and drives live tests
// against godo or chat-upstream HTTP/WebSocket endpoints.
package main

import (
	"context"
	jsonv1 "encoding/json"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/viethoangcr/go-durable-objects/examples/chat/sim"
)

type matrixEntry struct {
	Preset string            `json:"preset"`
	Stats  sim.WorkloadStats `json:"stats"`
	Evals  []sim.EvalReport  `json:"evals"`
}

func main() {
	mode := flag.String("mode", "matrix", "execution mode: analyze, matrix, or live")
	preset := flag.String("preset", "mega_enterprise", "preset name for analyze/live: small_startup, mid_company, large_org, mega_enterprise")
	configPath := flag.String("config", "", "optional JSON Config file overriding -preset")
	users := flag.Int("users", 0, "override users count")
	channels := flag.Int("channels", 0, "override channels count")
	duration := flag.Duration("duration", 0, "override simulation duration")
	seed := flag.Uint64("seed", 0, "override PRNG seed")
	jsonOut := flag.String("json-out", "", "optional path to write full JSON output")

	target := flag.String("target", "http://127.0.0.1:8080", "target URL for -mode=live")
	connMode := flag.String("conn-mode", "gateway", "live connection model: direct or gateway")
	gateways := flag.Int("gateways", 2, "number of virtual gateway multiplexers for -conn-mode=gateway")
	maxDirect := flag.Int("max-direct", 350, "max direct WebSockets for -conn-mode=direct")
	maxChannels := flag.Int("max-channels", 0, "optional channel cap for -mode=live (0 = all)")
	timeScale := flag.Float64("time-scale", 10.0, "event replay speedup factor for -mode=live")
	sendConc := flag.Int("send-concurrency", 64, "max concurrent HTTP sends for -mode=live")
	prefix := flag.String("prefix", "", "actor ID prefix for -mode=live")
	flag.Parse()

	cfg, err := loadConfig(*preset, *configPath, *users, *channels, *duration, *seed)
	if err != nil {
		fatalf("config error: %v", err)
	}

	switch *mode {
	case "analyze":
		w, err := sim.Generate(cfg)
		if err != nil {
			fatalf("generate: %v", err)
		}
		evals := evalSetFor(w)
		printWorkload(w)
		printEvals(evals)
		if *jsonOut != "" {
			writeJSON(*jsonOut, matrixEntry{Preset: cfg.Name, Stats: w.Stats, Evals: evals})
		}

	case "matrix":
		var out []matrixEntry
		for _, name := range sim.PresetNames() {
			pcfg, err := sim.Preset(name)
			if err != nil {
				fatalf("preset %s: %v", name, err)
			}
			if *duration > 0 {
				pcfg.Duration = *duration
			}
			if *seed > 0 {
				pcfg.Seed = *seed
			}
			w, err := sim.Generate(pcfg)
			if err != nil {
				fatalf("generate %s: %v", name, err)
			}
			evals := evalSetFor(w)
			fmt.Printf("\n==================== %s ====================\n", strings.ToUpper(name))
			printWorkload(w)
			printEvals(evals)
			out = append(out, matrixEntry{Preset: name, Stats: w.Stats, Evals: evals})
		}
		if *jsonOut != "" {
			writeJSON(*jsonOut, out)
		}

	case "live":
		w, err := sim.Generate(cfg)
		if err != nil {
			fatalf("generate: %v", err)
		}
		cm := sim.ConnGatewayMux
		if *connMode == "direct" {
			cm = sim.ConnDirectPerRoom
		} else if *connMode != "gateway" {
			fatalf("invalid -conn-mode %q (expected direct or gateway)", *connMode)
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		res, err := sim.RunLive(ctx, w, sim.LiveConfig{
			TargetURL:        *target,
			ConnModel:        cm,
			GatewayCount:     *gateways,
			MaxDirectStreams: *maxDirect,
			MaxChannels:      *maxChannels,
			TimeScale:        *timeScale,
			SendConcurrency:  *sendConc,
			Prefix:           *prefix,
		})
		if err != nil {
			fatalf("live run: %v", err)
		}
		printLive(res)
		if *jsonOut != "" {
			writeJSON(*jsonOut, res)
		}

	default:
		fatalf("unknown -mode %q (expected analyze, matrix, or live)", *mode)
	}
}

func loadConfig(presetName, configPath string, users, channels int, dur time.Duration, seed uint64) (sim.Config, error) {
	var cfg sim.Config
	var err error
	if configPath != "" {
		raw, rerr := os.ReadFile(configPath)
		if rerr != nil {
			return cfg, rerr
		}
		if uerr := json.Unmarshal(raw, &cfg, jsonv1.FormatDurationAsNano(true)); uerr != nil {
			return cfg, uerr
		}
		cfg.Defaults()
	} else {
		cfg, err = sim.Preset(presetName)
		if err != nil {
			return cfg, err
		}
	}
	if users > 0 {
		cfg.Users = users
	}
	if channels > 0 {
		cfg.Channels = channels
	}
	if dur > 0 {
		cfg.Duration = dur
	}
	if seed > 0 {
		cfg.Seed = seed
	}
	return cfg, cfg.Validate()
}

func evalSetFor(w *sim.Workload) []sim.EvalReport {
	switch w.Config.Users {
	case 1000:
		return []sim.EvalReport{
			sim.Evaluate(w, sim.CurrentDirectCluster(3, 1)),
			sim.Evaluate(w, sim.CurrentGatewayCluster(3, 2)),
			sim.Evaluate(w, sim.EnterpriseTunedCluster(3, 2)),
		}
	case 10000:
		return []sim.EvalReport{
			sim.Evaluate(w, sim.CurrentDirectCluster(3, 3)),
			sim.Evaluate(w, sim.CurrentGatewayCluster(3, 4)),
			sim.Evaluate(w, sim.EnterpriseTunedCluster(3, 4)),
		}
	case 50000:
		return []sim.EvalReport{
			sim.Evaluate(w, sim.CurrentDirectCluster(6, 3)),
			sim.Evaluate(w, sim.CurrentGatewayCluster(6, 10)),
			sim.Evaluate(w, sim.EnterpriseTunedCluster(6, 10)),
		}
	default:
		return []sim.EvalReport{
			sim.Evaluate(w, sim.CurrentDirectCluster(12, 3)),
			sim.Evaluate(w, sim.CurrentGatewayCluster(12, 20)),
			sim.Evaluate(w, sim.EnterpriseTunedCluster(12, 20)),
		}
	}
}

func printWorkload(w *sim.Workload) {
	s := w.Stats
	fmt.Printf("Users=%d (online=%d)  Channels=%d (active_sub=%d, zero_msg=%.1f%%, quiet_zero=%.1f%%)  AvgCh/User=%.1f\n",
		s.Users, s.OnlineUsers, s.Channels, s.ActiveSubChannels, s.ZeroMsgChannelPct, s.QuietZeroMsgPct, s.AvgChannelsPerUser)
	fmt.Printf("Memberships=%d (online_subs=%d, mega_share=%.1f%%)  Events=%d (send=%d, typing=%d, reconn=%d, read=%d)\n",
		s.TotalMemberships, s.TotalOnlineSubs, s.MegaShareOfTotalMembers, s.TotalEvents, s.SendMessages, s.TypingEvents, s.ReconnectEvents, s.ReadHistoryEvents)
	fmt.Printf("Rates: avg_msg=%.1f/s  peak_msg=%d/s  avg_fanout=%.0f/s  peak_fanout=%d/s\n",
		s.AvgMsgPerSec, s.PeakMsgPerSec, s.AvgFanoutPerSec, s.PeakFanoutPerSec)
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "TIER\tCHS\tZERO_MSG\tONLINE_SUBS\tMSGS\tMSG/S\tFANOUT/S\tPEAK_FANOUT/S\tMAX_CH_RPS")
	for _, tier := range []string{"mega", "firehose", "active", "quiet"} {
		ts := s.ByTier[tier]
		fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t%d\t%.2f\t%.0f\t%d\t%.2f\n",
			tier, ts.Channels, ts.ZeroMsgChannels, ts.OnlineSubs, ts.Messages, ts.AvgMsgPerSec, ts.AvgFanoutPerSec, ts.PeakFanoutPerSec, ts.MaxChannelMsgsSec)
	}
	_ = tw.Flush()
}

func printEvals(evals []sim.EvalReport) {
	fmt.Println()
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "CLUSTER\tMODEL\tPASS\tSTREAMS_PK/POD\tREJ\tPINNED/POD\tDISK_GiB\tCPU/POD\tMEM_GiB\tPUT/S\t$/MO_S3\tTOP_BOTTLENECK")
	for _, e := range evals {
		top := "-"
		if len(e.Bottlenecks) > 0 {
			b := e.Bottlenecks[0]
			top = fmt.Sprintf("%s(%s:%.2fx)", b.Resource, b.Severity, b.Ratio)
		}
		fmt.Fprintf(tw, "%s\t%s\t%v\t%d\t%d\t%d\t%.2f\t%.2f\t%.2f\t%.1f\t$%.0f\t%s\n",
			e.ClusterName, e.ConnModel, e.Pass, e.PeakStreamsPerPod, e.StreamRejections,
			e.PeakPinnedActorsPerPod, e.PeakReservedDiskGiB, e.EstCPUPerPod, e.EstMemGiBPerPod,
			e.EstS3PUTsPerSec, e.EstS3CostPerMonthUSD, top)
	}
	_ = tw.Flush()
}

func printLive(r *sim.LiveResult) {
	fmt.Printf("Live %s (%s) elapsed=%.2fs channels=%d gateways=%d\n",
		r.WorkloadName, r.ConnModel, r.ElapsedSec, r.ChannelsActive, r.Gateways)
	fmt.Printf("Streams: attempted=%d connected=%d rej1013=%d rejOther=%d disconnected=%d\n",
		r.StreamsAttempted, r.StreamsConnected, r.StreamsRejected1013, r.StreamsRejectedOther, r.StreamsDisconnected)
	fmt.Printf("Sends: ok=%d 429=%d 503=%d err=%d typing=%d reconnects=%d(err=%d) history=%d(err=%d)\n",
		r.SendOK, r.Send429, r.Send503, r.SendErrors, r.TypingSent, r.ReconnectsDone, r.ReconnectErrors, r.HistoryReadsOK, r.HistoryReadErrors)
	fmt.Printf("Deliveries: observed=%d expected=%d virtual_user=%d order_violations=%d duplicates=%d\n",
		r.DeliveriesObserved, r.ExpectedDeliveries, r.VirtualUserDeliveries, r.OrderViolations, r.DuplicateEvents)
	fmt.Printf("SendLatency: p50=%.2fms p95=%.2fms p99=%.2fms max=%.2fms\n",
		r.SendLatency.P50MS, r.SendLatency.P95MS, r.SendLatency.P99MS, r.SendLatency.MaxMS)
	fmt.Printf("FanoutLatency: p50=%.2fms p95=%.2fms p99=%.2fms max=%.2fms\n",
		r.FanoutLatency.P50MS, r.FanoutLatency.P95MS, r.FanoutLatency.P99MS, r.FanoutLatency.MaxMS)
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "TIER\tSEND_OK\t429\tDELIV/EXP\tSEND_P50\tSEND_P99\tFANOUT_P50\tFANOUT_P99")
	for _, tier := range []string{"mega", "firehose", "active", "quiet"} {
		ts := r.ByTier[tier]
		fmt.Fprintf(tw, "%s\t%d\t%d\t%d/%d\t%.2fms\t%.2fms\t%.2fms\t%.2fms\n",
			tier, ts.SendOK, ts.Send429, ts.Deliveries, ts.ExpectedDeliveries,
			ts.SendLatency.P50MS, ts.SendLatency.P99MS, ts.FanoutLatency.P50MS, ts.FanoutLatency.P99MS)
	}
	_ = tw.Flush()
}

func writeJSON(path string, v any) {
	data, err := json.Marshal(v, jsontext.WithIndent("  "), json.Deterministic(true), jsonv1.FormatDurationAsNano(true))
	if err != nil {
		fatalf("marshal json: %v", err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		fatalf("write %s: %v", path, err)
	}
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}
