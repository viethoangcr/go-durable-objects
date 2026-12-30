package sim_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	jsonv1 "encoding/json"
	"encoding/json/v2"
	"encoding/pem"
	"encoding/xml"
	"fmt"
	"hash/fnv"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	godo "github.com/viethoangcr/go-durable-objects"
	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/durable"
	"github.com/viethoangcr/go-durable-objects/examples/chat/sim"
	"github.com/viethoangcr/go-durable-objects/examples/internal/actors/chatroom"
)

func TestGeneratorPresetsAndRealism(t *testing.T) {
	for _, name := range sim.PresetNames() {
		t.Run(name, func(t *testing.T) {
			cfg, err := sim.Preset(name)
			if err != nil {
				t.Fatalf("Preset(%q): %v", name, err)
			}
			// JSON round-trip check.
			raw, err := json.Marshal(cfg, jsonv1.FormatDurationAsNano(true))
			if err != nil {
				t.Fatalf("Marshal: %v", err)
			}
			var decoded sim.Config
			if err := json.Unmarshal(raw, &decoded, jsonv1.FormatDurationAsNano(true)); err != nil {
				t.Fatalf("Unmarshal: %v", err)
			}
			if decoded.Users != cfg.Users || decoded.Channels != cfg.Channels || decoded.Duration != cfg.Duration || decoded.MegaBurstDuration != cfg.MegaBurstDuration {
				t.Fatalf("round-trip mismatch: got %+v want %+v", decoded, cfg)
			}

			start := time.Now()
			w1, err := sim.Generate(cfg)
			if err != nil {
				t.Fatalf("Generate: %v", err)
			}
			genElapsed := time.Since(start)
			w2, err := sim.Generate(cfg)
			if err != nil {
				t.Fatalf("Generate 2: %v", err)
			}
			if len(w1.Events) != len(w2.Events) || w1.Stats.TotalFanoutDeliveries != w2.Stats.TotalFanoutDeliveries {
				t.Fatalf("non-deterministic generation: %+v vs %+v", w1.Stats, w2.Stats)
			}
			if genElapsed > 10*time.Second {
				t.Fatalf("generation too slow: %v", genElapsed)
			}
			if w1.Channels[0].Tier != sim.TierMega {
				t.Fatalf("channel 0 tier = %s, want mega", w1.Channels[0].Tier)
			}
			wantMega := float64(cfg.Users) * cfg.MegaSubscriberFrac
			if got := float64(w1.Channels[0].Members); got < wantMega*0.95 || got > wantMega*1.05 {
				t.Fatalf("#general members = %.0f, want ~%.0f", got, wantMega)
			}
			if w1.Stats.QuietZeroMsgPct < 50.0 {
				t.Fatalf("expected majority of quiet channels to be idle, got %.1f%% zero-msg", w1.Stats.QuietZeroMsgPct)
			}
			if w1.Stats.ByTier["firehose"].AvgMsgPerSec <= 0 {
				t.Fatalf("expected positive firehose msg/s")
			}
			if w1.Stats.SendMessages == 0 || w1.Stats.TypingEvents == 0 || w1.Stats.ReconnectEvents == 0 {
				t.Fatalf("missing event kinds: %+v", w1.Stats)
			}
			// Verify sorted order.
			for i := 1; i < len(w1.Events); i++ {
				if w1.Events[i].At < w1.Events[i-1].At {
					t.Fatalf("events out of order at %d: %v < %v", i, w1.Events[i].At, w1.Events[i-1].At)
				}
			}
			t.Logf("%s: gen=%v users=%d chs=%d onlineSubs=%d msgs=%d (peak=%d/s) fanout=%d (peak=%d/s) quietZero=%.1f%%",
				name, genElapsed.Round(time.Millisecond), w1.Stats.Users, w1.Stats.Channels,
				w1.Stats.TotalOnlineSubs, w1.Stats.SendMessages, w1.Stats.PeakMsgPerSec,
				w1.Stats.TotalFanoutDeliveries, w1.Stats.PeakFanoutPerSec, w1.Stats.QuietZeroMsgPct)
		})
	}
}

func TestEvaluateEnterpriseMatrix(t *testing.T) {
	for _, name := range sim.PresetNames() {
		cfg, err := sim.Preset(name)
		if err != nil {
			t.Fatal(err)
		}
		w, err := sim.Generate(cfg)
		if err != nil {
			t.Fatal(err)
		}
		var direct, gwCur, gwTuned sim.ClusterSpec
		switch cfg.Users {
		case 1000:
			direct = sim.CurrentDirectCluster(3, 1)
			gwCur = sim.CurrentGatewayCluster(3, 2)
			gwTuned = sim.EnterpriseTunedCluster(3, 2)
		case 10000:
			direct = sim.CurrentDirectCluster(3, 3)
			gwCur = sim.CurrentGatewayCluster(3, 4)
			gwTuned = sim.EnterpriseTunedCluster(3, 4)
		case 50000:
			direct = sim.CurrentDirectCluster(6, 3)
			gwCur = sim.CurrentGatewayCluster(6, 10)
			gwTuned = sim.EnterpriseTunedCluster(6, 10)
		default:
			direct = sim.CurrentDirectCluster(12, 3)
			gwCur = sim.CurrentGatewayCluster(12, 20)
			gwTuned = sim.EnterpriseTunedCluster(12, 20)
		}

		rDir := sim.Evaluate(w, direct)
		rCur := sim.Evaluate(w, gwCur)
		rTun := sim.Evaluate(w, gwTuned)

		if cfg.Users == 1000 {
			if !rDir.Pass {
				t.Errorf("%s: expected CurrentDirect (default MaxStreams=1024) to pass, got bottlenecks: %+v", name, rDir.Bottlenecks)
			}
			if !rCur.Pass {
				t.Errorf("%s: expected CurrentGatewayMux (default MaxStreams=1024) to pass, got bottlenecks: %+v", name, rCur.Bottlenecks)
			}
		} else {
			if rDir.Pass {
				t.Errorf("%s: expected CurrentDirect to fail MaxStreams/fanout, but it passed", name)
			}
			if rCur.Pass {
				t.Errorf("%s: expected unmodified CurrentGatewayMux to fail MaxStreams=1024, but it passed", name)
			}
		}
		if !rTun.Pass {
			t.Errorf("%s: expected EnterpriseTuned to pass, got bottlenecks: %+v", name, rTun.Bottlenecks)
		}
		t.Logf("%-16s | direct: pass=%v peakSt=%d rej=%d | gwCur: pass=%v peakSt=%d rej=%d | tuned: pass=%v peakSt=%d pin=%d disk=%.2fGiB cpu=%.2f $/mo=$%.0f",
			name, rDir.Pass, rDir.PeakStreamsPerPod, rDir.StreamRejections,
			rCur.Pass, rCur.PeakStreamsPerPod, rCur.StreamRejections,
			rTun.Pass, rTun.PeakStreamsPerPod, rTun.PeakPinnedActorsPerPod, rTun.PeakReservedDiskGiB, rTun.EstCPUPerPod, rTun.EstS3CostPerMonthUSD)
	}
}

// --- In-process conditional S3 server + 3-pod durable godo cluster ---

type s3Obj struct {
	data []byte
	etag string
	mod  time.Time
}

type s3Shard struct {
	mu   sync.RWMutex
	objs map[string]s3Obj
}

type memS3 struct {
	shards   [32]s3Shard
	seq      atomic.Uint64
	getDelay time.Duration
	putDelay time.Duration
	gets     atomic.Int64
	puts     atomic.Int64
	lists    atomic.Int64
	srv      *httptest.Server
}

func newMemS3(getDelay, putDelay time.Duration) *memS3 {
	s := &memS3{getDelay: getDelay, putDelay: putDelay}
	for i := range s.shards {
		s.shards[i].objs = make(map[string]s3Obj)
	}
	s.srv = httptest.NewServer(http.HandlerFunc(s.handle))
	return s
}

func (s *memS3) shard(k string) *s3Shard {
	h := fnv.New64a()
	_, _ = h.Write([]byte(k))
	return &s.shards[h.Sum64()&31]
}

func (s *memS3) sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (s *memS3) handle(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/")
	bucket, key, _ := strings.Cut(rest, "/")
	if r.Method == http.MethodGet && (r.URL.Query().Has("list-type") || r.URL.Query().Has("prefix")) {
		s.lists.Add(1)
		s.handleList(w, r, bucket)
		return
	}
	full := bucket + "/" + key
	switch r.Method {
	case http.MethodGet:
		s.gets.Add(1)
		if !s.sleep(r.Context(), s.getDelay) {
			return
		}
		sh := s.shard(full)
		sh.mu.RLock()
		o, ok := sh.objs[full]
		sh.mu.RUnlock()
		if !ok {
			w.Header().Set("Content-Type", "application/xml")
			w.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code><Message>not found</Message></Error>`)
			return
		}
		w.Header().Set("ETag", o.etag)
		w.Header().Set("Content-Length", strconv.Itoa(len(o.data)))
		w.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(o.data)

	case http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		s.puts.Add(1)
		if !s.sleep(r.Context(), s.putDelay) {
			return
		}
		inm := r.Header.Get("If-None-Match")
		im := r.Header.Get("If-Match")
		now := time.Now().UTC()
		sh := s.shard(full)
		sh.mu.Lock()
		cur, exists := sh.objs[full]
		if inm == "*" && exists {
			sh.mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			w.Header().Set("Date", now.Format(http.TimeFormat))
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = io.WriteString(w, `<Error><Code>PreconditionFailed</Code><Message>exists</Message></Error>`)
			return
		}
		if im != "" && (!exists || cur.etag != im) {
			sh.mu.Unlock()
			w.Header().Set("Content-Type", "application/xml")
			w.Header().Set("Date", now.Format(http.TimeFormat))
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = io.WriteString(w, `<Error><Code>PreconditionFailed</Code><Message>mismatch</Message></Error>`)
			return
		}
		etag := fmt.Sprintf(`"%x"`, s.seq.Add(1))
		sh.objs[full] = s3Obj{data: bytes.Clone(body), etag: etag, mod: now}
		sh.mu.Unlock()
		w.Header().Set("ETag", etag)
		w.Header().Set("Date", now.Format(http.TimeFormat))
		w.WriteHeader(http.StatusOK)

	case http.MethodDelete:
		sh := s.shard(full)
		sh.mu.Lock()
		delete(sh.objs, full)
		sh.mu.Unlock()
		w.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
		w.WriteHeader(http.StatusNoContent)

	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *memS3) handleList(w http.ResponseWriter, r *http.Request, bucket string) {
	prefix := r.URL.Query().Get("prefix")
	cont := r.URL.Query().Get("continuation-token")
	fullPrefix := bucket + "/" + prefix
	bucketSlash := bucket + "/"
	type item struct {
		key string
		obj s3Obj
	}
	var items []item
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.RLock()
		for k, o := range sh.objs {
			if !strings.HasPrefix(k, fullPrefix) {
				continue
			}
			rel := strings.TrimPrefix(k, bucketSlash)
			if cont != "" && rel <= cont {
				continue
			}
			items = append(items, item{rel, o})
		}
		sh.mu.RUnlock()
	}
	sort.Slice(items, func(i, j int) bool { return items[i].key < items[j].key })
	type content struct {
		Key          string `xml:"Key"`
		LastModified string `xml:"LastModified"`
		ETag         string `xml:"ETag"`
		Size         int    `xml:"Size"`
	}
	type result struct {
		XMLName     xml.Name  `xml:"ListBucketResult"`
		Xmlns       string    `xml:"xmlns,attr"`
		Name        string    `xml:"Name"`
		Prefix      string    `xml:"Prefix"`
		KeyCount    int       `xml:"KeyCount"`
		MaxKeys     int       `xml:"MaxKeys"`
		IsTruncated bool      `xml:"IsTruncated"`
		Contents    []content `xml:"Contents"`
	}
	res := result{
		Xmlns:    "http://s3.amazonaws.com/doc/2006-03-01/",
		Name:     bucket,
		Prefix:   prefix,
		KeyCount: len(items),
		MaxKeys:  1000,
	}
	for _, it := range items {
		res.Contents = append(res.Contents, content{
			Key:          it.key,
			LastModified: it.obj.mod.UTC().Format("2006-01-02T15:04:05.000Z"),
			ETag:         it.obj.etag,
			Size:         len(it.obj.data),
		})
	}
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(xml.Header))
	_ = xml.NewEncoder(w).Encode(res)
}

// makePeerTLSDir writes a self-signed certificate that every pod shares.
func makePeerTLSDir(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "godo-peers"},
		DNSNames:              []string{"godo-peers"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	kb, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kb})
	if err := os.WriteFile(filepath.Join(dir, "tls.crt"), certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "ca.crt"), certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "tls.key"), keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

type miniCluster struct {
	lb  *httptest.Server
	s3  *memS3
	end func()
}

func startMiniCluster(t *testing.T, pods int, maxStreams int, getDelay, putDelay time.Duration, prefix string) *miniCluster {
	t.Helper()
	s3 := newMemS3(getDelay, putDelay)
	peerTLS := makePeerTLSDir(t)
	registry := actor.Registry{chatroom.Namespace: chatroom.Definition()}
	ctx, cancel := context.WithCancel(t.Context())

	var closers []func()
	var targets []*url.URL
	for i := range pods {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		storage := durable.Config{
			Store: durable.R2Config{
				Endpoint:        s3.srv.URL,
				Bucket:          "chat-sim",
				Prefix:          prefix + "/",
				AccessKeyID:     "testkey",
				SecretAccessKey: "testsecret",
			},
			LeaseTTL: 20 * time.Second,
			Alarms: durable.AlarmConfig{
				Shards:         1,
				RepairInterval: time.Hour,
			},
			Limits: durable.ConcurrencyConfig{
				MaxUploads: 64,
			},
		}
		opts := actor.Options{
			Dir:          t.TempDir(),
			BucketPrefix: prefix + "/",
			GroupWindow:  10 * time.Millisecond,
			Cache: actor.CacheOptions{
				MaxActors:           4096,
				MaxOpenDBs:          1000,
				IdleDBClose:         5 * time.Second,
				GrowthReserveBytes:  2 << 20,
				RestoreReserveBytes: 16 << 20,
			},
			Admission: actor.AdmissionOptions{
				MaxRequests: 512,
				MaxStreams:  maxStreams,
			},
			Durability: actor.DurabilityOptions{
				OpenFresh:         true,
				LeaseBoundedReads: true,
			},
			Eviction: actor.EvictionConfig{
				Policy: "adaptive",
			},
		}
		app, err := godo.New(godo.Config{
			Storage: storage,
			Actor:   opts,
			Cluster: godo.ClusterOptions{
				Enabled:       true,
				AdvertiseAddr: ln.Addr().String(),
				PeerListener:  ln,
				PeerTLSDir:    peerTLS,
			},
			Server: godo.ServerOptions{
				HTTPAddr:          "127.0.0.1:0",
				StreamDrainWindow: time.Millisecond,
			},
			// Each pod needs its own registry in one process.
			Diagnostics: godo.DiagnosticsOptions{MetricsRegisterer: prometheus.NewRegistry()},
		})
		if err != nil {
			t.Fatalf("pod %d godo.New: %v", i, err)
		}
		if err := app.RegisterAll(registry); err != nil {
			t.Fatalf("pod %d RegisterAll: %v", i, err)
		}
		if err := app.Start(ctx); err != nil {
			t.Fatalf("pod %d Start: %v", i, err)
		}
		targets = append(targets, &url.URL{Scheme: "http", Host: app.HTTPAddr()})
		closers = append(closers, func() {
			stop, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := app.Shutdown(stop); err != nil {
				t.Errorf("shutdown: %v", err)
			}
		})
	}

	// Wait briefly for peer discovery LISTs to converge across all pods.
	time.Sleep(150 * time.Millisecond)

	var rr atomic.Uint64
	proxies := make([]*httputil.ReverseProxy, len(targets))
	for i, u := range targets {
		proxies[i] = httputil.NewSingleHostReverseProxy(u)
	}
	lb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		idx := rr.Add(1) % uint64(len(proxies))
		proxies[idx].ServeHTTP(w, r)
	}))

	return &miniCluster{
		lb: lb,
		s3: s3,
		end: func() {
			cancel()
			lb.Close()
			for i := len(closers) - 1; i >= 0; i-- {
				closers[i]()
			}
			s3.srv.Close()
		},
	}
}

func TestLiveMultiPodChatCluster(t *testing.T) {
	t.Run("CurrentDirect_MegaChannelOverload", func(t *testing.T) {
		mc := startMiniCluster(t, 3, 256, 2*time.Millisecond, 5*time.Millisecond, "v1/direct")
		defer mc.end()

		cfg, err := sim.Preset("small_startup")
		if err != nil {
			t.Fatal(err)
		}
		cfg.Duration = 4 * time.Second
		cfg.MegaBurstDuration = 2 * time.Second
		w, err := sim.Generate(cfg)
		if err != nil {
			t.Fatal(err)
		}
		res, err := sim.RunLive(t.Context(), w, sim.LiveConfig{
			TargetURL:        mc.lb.URL,
			ConnModel:        sim.ConnDirectPerRoom,
			MaxDirectStreams: 350,
			MaxChannels:      1, // Focus directly on #general (50% of company).
			TimeScale:        4.0,
			SendConcurrency:  32,
			Prefix:           "dir",
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("Direct #general: attempted=%d connected=%d rej1013=%d rejOther=%d sendOK=%d deliv=%d/%d",
			res.StreamsAttempted, res.StreamsConnected, res.StreamsRejected1013, res.StreamsRejectedOther,
			res.SendOK, res.DeliveriesObserved, res.ExpectedDeliveries)
		if res.StreamsRejected1013 == 0 {
			t.Fatalf("expected WebSocket 1013 rejections with default MaxStreams=256 and 350 direct subscribers on #general, got 0")
		}
	})

	t.Run("GatewayMux_SmallStartup_Verified", func(t *testing.T) {
		mc := startMiniCluster(t, 3, 1024, 2*time.Millisecond, 5*time.Millisecond, "v1/gwmux")
		defer mc.end()

		cfg, err := sim.Preset("small_startup")
		if err != nil {
			t.Fatal(err)
		}
		cfg.Duration = 6 * time.Second
		cfg.MegaBurstDuration = 2 * time.Second
		w, err := sim.Generate(cfg)
		if err != nil {
			t.Fatal(err)
		}
		g0, p0 := mc.s3.gets.Load(), mc.s3.puts.Load()
		res, err := sim.RunLive(t.Context(), w, sim.LiveConfig{
			TargetURL:       mc.lb.URL,
			ConnModel:       sim.ConnGatewayMux,
			GatewayCount:    2,
			MaxChannels:     40,
			TimeScale:       4.0,
			SendConcurrency: 64,
			Prefix:          "gw",
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("GatewayMux small_startup (40ch, 2gw): connected=%d rej1013=%d sendOK=%d 429=%d 503=%d deliv=%d/%d virtualDeliv=%d reconn=%d(err=%d) orderViol=%d sendP50=%.1fms fanP50=%.1fms fanP99=%.1fms s3GET=%d s3PUT=%d",
			res.StreamsConnected, res.StreamsRejected1013, res.SendOK, res.Send429, res.Send503,
			res.DeliveriesObserved, res.ExpectedDeliveries, res.VirtualUserDeliveries,
			res.ReconnectsDone, res.ReconnectErrors, res.OrderViolations,
			res.SendLatency.P50MS, res.FanoutLatency.P50MS, res.FanoutLatency.P99MS,
			mc.s3.gets.Load()-g0, mc.s3.puts.Load()-p0)
		for _, tier := range []string{"mega", "firehose", "active", "quiet"} {
			ts := res.ByTier[tier]
			t.Logf("  tier %-8s: sendOK=%d 429=%d deliv=%d/%d sendP50=%.1fms sendP99=%.1fms fanP50=%.1fms fanP99=%.1fms",
				tier, ts.SendOK, ts.Send429, ts.Deliveries, ts.ExpectedDeliveries,
				ts.SendLatency.P50MS, ts.SendLatency.P99MS, ts.FanoutLatency.P50MS, ts.FanoutLatency.P99MS)
		}
		if res.StreamsRejected1013 != 0 || res.OrderViolations != 0 {
			t.Fatalf("unexpected rejections (%d) or order violations (%d)", res.StreamsRejected1013, res.OrderViolations)
		}
	})

	t.Run("FirehoseAndMegaBurst_Pressure", func(t *testing.T) {
		if testing.Short() {
			t.Skip("skipping s3_same_region pressure test in -short mode")
		}
		// Realistic s3_same_region avg latency: 26.5ms GET, 42ms PUT.
		mc := startMiniCluster(t, 3, 2048, 26500*time.Microsecond, 42*time.Millisecond, "v1/burst")
		defer mc.end()

		cfg, err := sim.Preset("mid_company")
		if err != nil {
			t.Fatal(err)
		}
		cfg.Duration = 6 * time.Second
		cfg.MegaBurstDuration = 3 * time.Second
		w, err := sim.Generate(cfg)
		if err != nil {
			t.Fatal(err)
		}
		g0, p0 := mc.s3.gets.Load(), mc.s3.puts.Load()
		res, err := sim.RunLive(t.Context(), w, sim.LiveConfig{
			TargetURL:       mc.lb.URL,
			ConnModel:       sim.ConnGatewayMux,
			GatewayCount:    4,
			MaxChannels:     30, // Includes all 3 mega + 15 firehose + 12 active.
			TimeScale:       2.0,
			SendConcurrency: 128,
			Prefix:          "burst",
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("Firehose+MegaBurst (s3_same_region, 30ch, 4gw): connected=%d rej1013=%d sendOK=%d 429=%d 503=%d deliv=%d/%d virtualDeliv=%d orderViol=%d sendP50=%.1fms sendP99=%.1fms fanP50=%.1fms fanP99=%.1fms s3GET=%d s3PUT=%d",
			res.StreamsConnected, res.StreamsRejected1013, res.SendOK, res.Send429, res.Send503,
			res.DeliveriesObserved, res.ExpectedDeliveries, res.VirtualUserDeliveries,
			res.OrderViolations, res.SendLatency.P50MS, res.SendLatency.P99MS,
			res.FanoutLatency.P50MS, res.FanoutLatency.P99MS,
			mc.s3.gets.Load()-g0, mc.s3.puts.Load()-p0)
		for _, tier := range []string{"mega", "firehose", "active", "quiet"} {
			ts := res.ByTier[tier]
			t.Logf("  tier %-8s: sendOK=%d 429=%d deliv=%d/%d sendP50=%.1fms sendP99=%.1fms fanP50=%.1fms fanP99=%.1fms",
				tier, ts.SendOK, ts.Send429, ts.Deliveries, ts.ExpectedDeliveries,
				ts.SendLatency.P50MS, ts.SendLatency.P99MS, ts.FanoutLatency.P50MS, ts.FanoutLatency.P99MS)
		}
	})
}
