// Command loadgen drives high-RPS pooled HTTP traffic against godo counter actors
// using realistic skewed (zipf/tiered/uniform) actor distributions and verifies
// acknowledged writes and idempotent replays after the run.
package main

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type config struct {
	target       string
	rps          float64
	duration     time.Duration
	warmup       time.Duration
	actors       int
	hotActors    int
	dist         string
	zipfS        float64
	seed         uint64
	prefix       string
	readRatio    float64
	concurrency  int
	timeout      time.Duration
	verifySample int
}

type writeSample struct {
	key string
	val int64
}

type actorLedger struct {
	writes      int64 // acknowledged, including warmup
	ambiguous   int64 // failed with an unknown outcome
	first, last writeSample
}

// record adds the outcome of one write. Only 429 rules out that it applied.
func (l *actorLedger) record(key string, code int, val int64, err error) {
	switch {
	case err == nil && code == http.StatusOK:
		l.last = writeSample{key: key, val: val}
		if l.writes == 0 {
			l.first = l.last
		}
		l.writes++
	case err != nil || code != http.StatusTooManyRequests:
		l.ambiguous++
	}
}

type summary struct {
	TargetRPS         float64  `json:"target_rps"`
	AchievedRPS       float64  `json:"achieved_rps"`
	DurationS         float64  `json:"duration_s"`
	WarmupElapsedS    float64  `json:"warmup_elapsed_s"`
	MeasureElapsedS   float64  `json:"measure_elapsed_s"`
	VerifyElapsedS    float64  `json:"verify_elapsed_s"`
	Dist              string   `json:"dist"`
	ZipfS             float64  `json:"zipf_s,omitzero"`
	Actors            int      `json:"actors"`
	UniqueActorsHit   int      `json:"unique_actors_hit"`
	TotalRequests     int64    `json:"total_requests"`
	OK200             int64    `json:"ok_200"`
	Status429         int64    `json:"status_429"`
	Status503         int64    `json:"status_503"`
	StatusOther       int64    `json:"status_other"`
	TransportErrors   int64    `json:"transport_errors"`
	ErrorRatePct      float64  `json:"error_rate_pct"`
	ReadsOK           int64    `json:"reads_ok"`
	WritesOK          int64    `json:"writes_ok"`
	ProvisionalWrites int64    `json:"provisional_writes"`
	P50MS             float64  `json:"p50_ms"`
	P95MS             float64  `json:"p95_ms"`
	P99MS             float64  `json:"p99_ms"`
	ReadP50MS         float64  `json:"read_p50_ms"`
	ReadP95MS         float64  `json:"read_p95_ms"`
	ReadP99MS         float64  `json:"read_p99_ms"`
	WriteP50MS        float64  `json:"write_p50_ms"`
	WriteP95MS        float64  `json:"write_p95_ms"`
	WriteP99MS        float64  `json:"write_p99_ms"`
	MaxMS             float64  `json:"max_ms"`
	VerifiedActors    int      `json:"verified_actors"`
	VerifyOK          bool     `json:"verify_ok"`
	VerifyErrors      []string `json:"verify_errors,omitempty"`
}

func main() {
	var cfg config
	flag.StringVar(&cfg.target, "target", "http://127.0.0.1:8080", "base HTTP URL for godo")
	flag.Float64Var(&cfg.rps, "rps", 1000, "target requests per second (<=0 for unthrottled closed loop)")
	flag.DurationVar(&cfg.duration, "duration", 20*time.Second, "steady-state measurement duration")
	flag.DurationVar(&cfg.warmup, "warmup", 5*time.Second, "warmup duration across hot actors")
	flag.IntVar(&cfg.actors, "actors", 1000, "number of distinct counter actors")
	flag.IntVar(&cfg.hotActors, "hot-actors", 0, "number of hot actors to pre-warm (0 = auto)")
	flag.StringVar(&cfg.dist, "dist", "zipf", "actor selection distribution: zipf, tiered, uniform")
	flag.Float64Var(&cfg.zipfS, "zipf-s", 1.15, "Zipf exponent (>1.0) when --dist=zipf")
	flag.Uint64Var(&cfg.seed, "seed", 42, "deterministic PRNG seed for actor selection")
	flag.StringVar(&cfg.prefix, "prefix", "stress", "actor ID prefix")
	flag.Float64Var(&cfg.readRatio, "read-ratio", 0.7, "fraction of requests that are reads [0,1]")
	flag.IntVar(&cfg.concurrency, "concurrency", 128, "number of concurrent worker goroutines")
	flag.DurationVar(&cfg.timeout, "timeout", 10*time.Second, "per-request HTTP timeout")
	flag.IntVar(&cfg.verifySample, "verify-sample", 16, "number of actors to verify post-run")
	flag.Parse()

	cfg.target = strings.TrimRight(cfg.target, "/")
	if cfg.actors < 1 || cfg.concurrency < 1 || cfg.duration <= 0 || cfg.readRatio < 0 || cfg.readRatio > 1 {
		fmt.Fprintln(os.Stderr, "invalid loadgen arguments")
		os.Exit(2)
	}
	if cfg.dist != "zipf" && cfg.dist != "tiered" && cfg.dist != "uniform" {
		fmt.Fprintf(os.Stderr, "invalid --dist %q (expected zipf, tiered, or uniform)\n", cfg.dist)
		os.Exit(2)
	}
	if cfg.dist == "zipf" && cfg.actors > 1 && cfg.zipfS <= 1.0 {
		fmt.Fprintln(os.Stderr, "--zipf-s must be > 1.0")
		os.Exit(2)
	}
	res := run(context.Background(), cfg)
	enc := jsontext.NewEncoder(os.Stdout)
	if err := json.MarshalEncode(enc, res); err != nil {
		fmt.Fprintf(os.Stderr, "encode summary: %v\n", err)
		os.Exit(1)
	}
}

func makePicker(cfg config) func(uint64) int {
	var mu sync.Mutex
	rng := rand.New(rand.NewPCG(cfg.seed, cfg.seed^0x9e3779b97f4a7c15))
	switch cfg.dist {
	case "zipf":
		if cfg.actors == 1 {
			return func(uint64) int { return 0 }
		}
		z := rand.NewZipf(rng, cfg.zipfS, 1.0, uint64(cfg.actors-1))
		return func(uint64) int {
			mu.Lock()
			idx := int(z.Uint64())
			mu.Unlock()
			return idx
		}
	case "tiered":
		// 80% hot (top 5%), 15% warm (next 20%), 5% cold (remaining 75%).
		hotEnd := max(1, cfg.actors/20)
		warmEnd := max(hotEnd+1, min(cfg.actors, cfg.actors/4))
		return func(uint64) int {
			mu.Lock()
			p := rng.Float64()
			var idx int
			switch {
			case p < 0.80:
				idx = rng.IntN(hotEnd)
			case p < 0.95 && warmEnd > hotEnd:
				idx = hotEnd + rng.IntN(warmEnd-hotEnd)
			case cfg.actors > warmEnd:
				idx = warmEnd + rng.IntN(cfg.actors-warmEnd)
			default:
				idx = rng.IntN(cfg.actors)
			}
			mu.Unlock()
			return idx
		}
	default:
		return func(id uint64) int {
			return int(id % uint64(cfg.actors))
		}
	}
}

func newClient(cfg config) *http.Client {
	conns := max(512, cfg.concurrency*2)
	return &http.Client{
		Timeout: cfg.timeout,
		Transport: &http.Transport{
			MaxIdleConns:        conns,
			MaxIdleConnsPerHost: conns,
			MaxConnsPerHost:     0,
			IdleConnTimeout:     60 * time.Second,
			DisableCompression:  true,
		},
	}
}

func sendOp(ctx context.Context, client *http.Client, target, actor, method, idemKey string) (code int, val int64, provisional bool, err error) {
	url := fmt.Sprintf("%s/v1/actors/counter/%s/%s", target, actor, method)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return 0, 0, false, err
	}
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, 0, false, err
	}
	body, readErr := io.ReadAll(resp.Body)
	resp.Body.Close()
	if readErr != nil {
		return resp.StatusCode, 0, false, readErr
	}
	if resp.StatusCode == http.StatusOK {
		v, parseErr := strconv.ParseInt(string(bytes.TrimSpace(body)), 10, 64)
		if parseErr != nil {
			return resp.StatusCode, 0, false, fmt.Errorf("invalid int body %q: %w", body, parseErr)
		}
		return http.StatusOK, v, resp.Header.Get("X-Actor-Provisional") == "true", nil
	}
	return resp.StatusCode, 0, false, nil
}

//revive:disable-next-line:cognitive-complexity One-off benchmark driver that is not shipped; its score would loosen the limit for the runtime.
func run(ctx context.Context, cfg config) summary {
	runStart := time.Now()
	client := newClient(cfg)
	defer client.CloseIdleConnections()
	pickActor := makePicker(cfg)
	ledgers := make([]actorLedger, cfg.actors)
	var ledMu sync.Mutex

	hotCount := cfg.hotActors
	if hotCount <= 0 {
		hotCount = min(cfg.actors, max(16, cfg.actors/20))
	}
	// Pre-warm the hot working set so steady-state measures warm routing and reads.
	if cfg.warmup > 0 {
		wCtx, cancel := context.WithTimeout(ctx, cfg.warmup)
		var wg sync.WaitGroup
		sem := make(chan struct{}, min(cfg.concurrency, 32))
		for i := range hotCount {
			if wCtx.Err() != nil {
				break
			}
			actor := fmt.Sprintf("%s-%04d", cfg.prefix, i)
			key := fmt.Sprintf("%s-warm-%d", cfg.prefix, i)
			sem <- struct{}{}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				code, val, _, err := sendOp(wCtx, client, cfg.target, actor, "increment", key)
				ledMu.Lock()
				ledgers[i].record(key, code, val, err)
				ledMu.Unlock()
			}()
		}
		wg.Wait()
		cancel()
	}

	var (
		totalReqs   atomic.Int64
		ok200       atomic.Int64
		status429   atomic.Int64
		status503   atomic.Int64
		statusOther atomic.Int64
		transErrs   atomic.Int64
		readsOK     atomic.Int64
		writesOK    atomic.Int64
		provWrites  atomic.Int64
		seq         atomic.Uint64
	)

	capHint := int(max(1024, cfg.rps*cfg.duration.Seconds()))
	var (
		latMu     sync.Mutex
		lats      = make([]float64, 0, capHint)
		readLats  = make([]float64, 0, capHint)
		writeLats = make([]float64, 0, capHint)
		hitActor  = make([]bool, cfg.actors)
	)

	mCtx, cancel := context.WithTimeout(ctx, cfg.duration)
	defer cancel()
	jobs := make(chan uint64, max(256, cfg.concurrency*2))

	doJob := func(id uint64) {
		actorIdx := pickActor(id)
		actor := fmt.Sprintf("%s-%04d", cfg.prefix, actorIdx)
		// Deterministic spread of reads vs writes matching readRatio even on short runs.
		isRead := float64((id*7919)%1000)/1000.0 < cfg.readRatio
		method := "increment"
		idemKey := ""
		if isRead {
			method = "get"
		} else {
			idemKey = fmt.Sprintf("%s-w-%d", cfg.prefix, id)
		}
		t0 := time.Now()
		code, val, prov, err := sendOp(mCtx, client, cfg.target, actor, method, idemKey)
		ms := float64(time.Since(t0).Microseconds()) / 1000.0
		if !isRead {
			ledMu.Lock()
			ledgers[actorIdx].record(idemKey, code, val, err)
			ledMu.Unlock()
		}
		if err != nil && mCtx.Err() != nil {
			return
		}
		totalReqs.Add(1)
		latMu.Lock()
		lats = append(lats, ms)
		if isRead {
			readLats = append(readLats, ms)
		} else {
			writeLats = append(writeLats, ms)
		}
		latMu.Unlock()
		ledMu.Lock()
		hitActor[actorIdx] = true
		ledMu.Unlock()
		if err != nil {
			transErrs.Add(1)
			return
		}
		switch code {
		case http.StatusOK:
			ok200.Add(1)
			if isRead {
				readsOK.Add(1)
			} else {
				writesOK.Add(1)
				if prov {
					provWrites.Add(1)
				}
			}
		case http.StatusTooManyRequests:
			status429.Add(1)
		case http.StatusServiceUnavailable:
			status503.Add(1)
		default:
			statusOther.Add(1)
		}
	}

	var wg sync.WaitGroup
	for range cfg.concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for id := range jobs {
				doJob(id)
			}
		}()
	}

	start := time.Now()
	if cfg.rps <= 0 {
		for mCtx.Err() == nil {
			id := seq.Add(1)
			select {
			case jobs <- id:
			case <-mCtx.Done():
			}
		}
	} else {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		var expected float64
		var emitted uint64
		for {
			select {
			case <-mCtx.Done():
				goto doneEmit
			case now := <-ticker.C:
				expected = now.Sub(start).Seconds() * cfg.rps
				for float64(emitted) < expected {
					id := seq.Add(1)
					emitted++
					select {
					case jobs <- id:
					default:
					}
				}
			}
		}
	}
doneEmit:
	close(jobs)
	wg.Wait()
	verifyStart := time.Now()
	elapsed := verifyStart.Sub(start).Seconds()

	uniqueHit := 0
	for _, hit := range hitActor {
		if hit {
			uniqueHit++
		}
	}
	total := totalReqs.Load()
	okCount := ok200.Load()
	errRate := 0.0
	if total > 0 {
		errRate = math.Round((float64(total-okCount)/float64(total))*10000) / 100
	}
	res := summary{
		TargetRPS:         cfg.rps,
		AchievedRPS:       round2(float64(okCount) / elapsed),
		DurationS:         round2(elapsed),
		WarmupElapsedS:    round2(start.Sub(runStart).Seconds()),
		MeasureElapsedS:   round2(elapsed),
		Dist:              cfg.dist,
		Actors:            cfg.actors,
		UniqueActorsHit:   uniqueHit,
		TotalRequests:     total,
		OK200:             okCount,
		Status429:         status429.Load(),
		Status503:         status503.Load(),
		StatusOther:       statusOther.Load(),
		TransportErrors:   transErrs.Load(),
		ErrorRatePct:      errRate,
		ReadsOK:           readsOK.Load(),
		WritesOK:          writesOK.Load(),
		ProvisionalWrites: provWrites.Load(),
		P50MS:             pct(lats, 0.50),
		P95MS:             pct(lats, 0.95),
		P99MS:             pct(lats, 0.99),
		ReadP50MS:         pct(readLats, 0.50),
		ReadP95MS:         pct(readLats, 0.95),
		ReadP99MS:         pct(readLats, 0.99),
		WriteP50MS:        pct(writeLats, 0.50),
		WriteP95MS:        pct(writeLats, 0.95),
		WriteP99MS:        pct(writeLats, 0.99),
		MaxMS:             pct(lats, 1.00),
	}
	if cfg.dist == "zipf" {
		res.ZipfS = cfg.zipfS
	}

	sampled := sampleActors(ledgers, cfg.verifySample)
	for _, i := range sampled {
		res.VerifyErrors = append(res.VerifyErrors, verifyActor(ctx, client, cfg, i, ledgers[i])...)
	}
	if cfg.verifySample > 0 && len(sampled) == 0 {
		res.VerifyErrors = append(res.VerifyErrors, "no actor has an acknowledged write to verify")
	}
	res.VerifyOK = len(res.VerifyErrors) == 0
	res.VerifiedActors = len(sampled)
	res.VerifyElapsedS = round2(time.Since(verifyStart).Seconds())
	return res
}

// sampleActors picks up to n written actors: half are the lowest, and under
// skewed distributions hottest, indexes. The rest spread to the coldest one.
func sampleActors(ledgers []actorLedger, n int) []int {
	var written []int
	for i, l := range ledgers {
		if l.writes > 0 {
			written = append(written, i)
		}
	}
	if n <= 0 || len(written) <= n {
		return written[:min(len(written), max(n, 0))]
	}
	tail := n / 2
	hot := n - tail
	picked := slices.Clone(written[:hot])
	rest := written[hot:]
	for j := 1; j <= tail; j++ {
		picked = append(picked, rest[j*len(rest)/tail-1])
	}
	return picked
}

// verifyActor checks that every acknowledged write applied exactly once, and
// that the first and last acknowledged keys still replay their results.
func verifyActor(ctx context.Context, client *http.Client, cfg config, i int, l actorLedger) []string {
	actor := fmt.Sprintf("%s-%04d", cfg.prefix, i)
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	got, err := retryGet(ctx, client, cfg.target, actor)
	if err != nil {
		return []string{fmt.Sprintf("%s get: %v", actor, err)}
	}
	var errs []string
	if got < l.writes || got > l.writes+l.ambiguous {
		errs = append(errs, fmt.Sprintf("%s counter=%d, want acked=%d plus at most %d ambiguous", actor, got, l.writes, l.ambiguous))
	}
	samples := []writeSample{l.first}
	if l.last != l.first {
		samples = append(samples, l.last)
	}
	for _, sample := range samples {
		replay, err := retryReplay(ctx, client, cfg.target, actor, sample.key)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s replay %s: %v", actor, sample.key, err))
		} else if replay != sample.val {
			errs = append(errs, fmt.Sprintf("%s replay %s=%d != %d", actor, sample.key, replay, sample.val))
		}
	}
	return errs
}

func retryGet(ctx context.Context, client *http.Client, target, actor string) (int64, error) {
	var lastErr error
	for attempt := range 8 {
		code, v, _, err := sendOp(ctx, client, target, actor, "get", "")
		if err == nil && code == http.StatusOK {
			return v, nil
		}
		if err != nil {
			lastErr = err
		} else {
			lastErr = fmt.Errorf("status %d", code)
		}
		time.Sleep(time.Duration(50*(attempt+1)) * time.Millisecond)
	}
	return 0, lastErr
}

func retryReplay(ctx context.Context, client *http.Client, target, actor, key string) (int64, error) {
	var lastErr error
	for attempt := range 8 {
		code, v, _, err := sendOp(ctx, client, target, actor, "increment", key)
		if err == nil && code == http.StatusOK {
			return v, nil
		}
		if err != nil {
			lastErr = err
		} else {
			lastErr = fmt.Errorf("status %d", code)
		}
		time.Sleep(time.Duration(50*(attempt+1)) * time.Millisecond)
	}
	return 0, lastErr
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

func pct(samples []float64, p float64) float64 {
	if len(samples) == 0 {
		return 0
	}
	sort.Float64s(samples)
	idx := int(math.Ceil(p*float64(len(samples)))) - 1
	idx = max(0, min(len(samples)-1, idx))
	return round2(samples[idx])
}
