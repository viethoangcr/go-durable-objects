// Command gos3mock serves a 64-shard concurrent in-memory S3-compatible HTTPS
// mock with seeded log-normal network latency simulation for kind benchmarks.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	numShards   = 64
	s3Prefix    = "/cdn-cgi/local/r2/s3/"
	z95         = 1.6448536269514722
	defaultSeed = 42
)

type object struct {
	data         []byte
	etag         string
	lastModified time.Time
}

type shard struct {
	mu   sync.RWMutex
	objs map[string]object
}

type opSpec struct {
	P50MS float64 `json:"p50_ms"`
	P95MS float64 `json:"p95_ms"`
	MaxMS float64 `json:"max_ms"`
}

type netemConfig struct {
	Enabled       bool              `json:"enabled"`
	Profile       string            `json:"profile"`
	Seed          uint32            `json:"seed"`
	Ops           map[string]opSpec `json:"ops"`
	TailSpikeProb float64           `json:"tail_spike_prob"`
	TailSpikeMS   float64           `json:"tail_spike_ms"`
	ResetStats    *bool             `json:"reset_stats,omitempty"`
}

type netemStats struct {
	Enabled      bool               `json:"enabled"`
	Profile      string             `json:"profile"`
	Seed         uint32             `json:"seed"`
	RequestsByOp map[string]int64   `json:"requests_by_op"`
	AvgDelayByOp map[string]float64 `json:"avg_delay_ms_by_op"`
	TailSpikes   int64              `json:"tail_spikes"`
}

type mulberry32 struct {
	a uint32
}

func newMulberry32(seed uint32) *mulberry32 {
	return &mulberry32{a: seed}
}

func (m *mulberry32) next() float64 {
	m.a += 0x6d2b79f5
	t := m.a
	t = (t ^ (t >> 15)) * (1 | t)
	t = ((t ^ (t >> 7)) * (61 | t)) ^ t
	return float64(t^(t>>14)) / 4294967296.0
}

func (m *mulberry32) standardNormal() float64 {
	u1 := m.next()
	if u1 < 1e-12 {
		u1 = 1e-12
	}
	u2 := m.next()
	return math.Sqrt(-2.0*math.Log(u1)) * math.Cos(2.0*math.Pi*u2)
}

func (m *mulberry32) sampleLogNormal(p50, p95, maxMS float64) float64 {
	if math.IsNaN(p50) || math.IsInf(p50, 0) || p50 <= 0 {
		return 0
	}
	hi := p50
	if !math.IsNaN(p95) && !math.IsInf(p95, 0) && p95 > p50 {
		hi = p95
	}
	mu := math.Log(p50)
	sigma := 0.0
	if hi > p50 {
		sigma = math.Log(hi/p50) / z95
	}
	raw := math.Exp(mu + sigma*m.standardNormal())
	if !math.IsNaN(maxMS) && !math.IsInf(maxMS, 0) && maxMS > 0 && raw > maxMS {
		raw = maxMS
	}
	if raw < 0 {
		return 0
	}
	return raw
}

type netemController struct {
	mu            sync.Mutex
	enabled       bool
	profile       string
	seed          uint32
	rng           *mulberry32
	ops           map[string]opSpec
	tailSpikeProb float64
	tailSpikeMS   float64
	reqsByOp      map[string]int64
	delaySumByOp  map[string]float64
	tailSpikes    int64
}

func newNetemController() *netemController {
	return &netemController{
		profile:      "local",
		seed:         defaultSeed,
		rng:          newMulberry32(defaultSeed),
		ops:          make(map[string]opSpec),
		reqsByOp:     make(map[string]int64),
		delaySumByOp: make(map[string]float64),
	}
}

func (n *netemController) configure(cfg netemConfig) netemStats {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.enabled = cfg.Enabled
	if cfg.Profile != "" {
		n.profile = cfg.Profile
	} else if cfg.Enabled {
		n.profile = "custom"
	} else {
		n.profile = "local"
	}
	if cfg.Seed != 0 {
		n.seed = cfg.Seed
	} else {
		n.seed = defaultSeed
	}
	n.rng = newMulberry32(n.seed)
	n.ops = make(map[string]opSpec, len(cfg.Ops))
	for k, v := range cfg.Ops {
		n.ops[strings.ToUpper(k)] = v
	}
	n.tailSpikeProb = max(0, min(1, cfg.TailSpikeProb))
	n.tailSpikeMS = max(0, cfg.TailSpikeMS)
	if cfg.ResetStats == nil || *cfg.ResetStats {
		n.reqsByOp = make(map[string]int64)
		n.delaySumByOp = make(map[string]float64)
		n.tailSpikes = 0
	}
	return n.statsLocked()
}

func (n *netemController) reset() netemStats {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.enabled = false
	n.profile = "local"
	n.ops = make(map[string]opSpec)
	n.tailSpikeProb = 0
	n.tailSpikeMS = 0
	n.reqsByOp = make(map[string]int64)
	n.delaySumByOp = make(map[string]float64)
	n.tailSpikes = 0
	return n.statsLocked()
}

func (n *netemController) resetStatsOnly() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.reqsByOp = make(map[string]int64)
	n.delaySumByOp = make(map[string]float64)
	n.tailSpikes = 0
	n.rng = newMulberry32(n.seed)
}

func (n *netemController) sampleDelay(op string) time.Duration {
	key := strings.ToUpper(op)
	if key == "" {
		key = "GET"
	}
	n.mu.Lock()
	n.reqsByOp[key]++
	if !n.enabled {
		n.mu.Unlock()
		return 0
	}
	spec, ok := n.ops[key]
	if !ok {
		spec, ok = n.ops["GET"]
	}
	delayMS := 0.0
	if ok {
		delayMS = n.rng.sampleLogNormal(spec.P50MS, spec.P95MS, spec.MaxMS)
	}
	if n.tailSpikeProb > 0 && n.tailSpikeMS > 0 && n.rng.next() < n.tailSpikeProb {
		delayMS += n.tailSpikeMS
		n.tailSpikes++
	}
	n.delaySumByOp[key] += delayMS
	n.mu.Unlock()
	return time.Duration(math.Round(delayMS)) * time.Millisecond
}

func (n *netemController) stats() netemStats {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.statsLocked()
}

func (n *netemController) statsLocked() netemStats {
	reqs := make(map[string]int64, len(n.reqsByOp))
	avg := make(map[string]float64, len(n.reqsByOp))
	for op, c := range n.reqsByOp {
		reqs[op] = c
		if c > 0 {
			avg[op] = math.Round((n.delaySumByOp[op]/float64(c))*100) / 100
		}
	}
	return netemStats{
		Enabled:      n.enabled,
		Profile:      n.profile,
		Seed:         n.seed,
		RequestsByOp: reqs,
		AvgDelayByOp: avg,
		TailSpikes:   n.tailSpikes,
	}
}

type storeServer struct {
	shards [numShards]shard
	seq    atomic.Uint64
	netem  *netemController
}

func newStoreServer() *storeServer {
	s := &storeServer{netem: newNetemController()}
	for i := range s.shards {
		s.shards[i].objs = make(map[string]object)
	}
	return s
}

func shardFor(key string) int {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum64() & (numShards - 1))
}

func (s *storeServer) resetAll() {
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		clear(sh.objs)
		sh.mu.Unlock()
	}
	s.netem.resetStatsOnly()
	runtime.GC()
}

func (s *storeServer) objectTotals() (count int64, totalBytes int64) {
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.RLock()
		count += int64(len(sh.objs))
		for _, o := range sh.objs {
			totalBytes += int64(len(o.data))
		}
		sh.mu.RUnlock()
	}
	return count, totalBytes
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func writeXMLError(w http.ResponseWriter, code int, errCode, msg string) {
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
	w.WriteHeader(code)
	_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>%s</Message></Error>`, errCode, msg)
}

type listBucketResult struct {
	XMLName               xml.Name      `xml:"ListBucketResult"`
	Xmlns                 string        `xml:"xmlns,attr"`
	Name                  string        `xml:"Name"`
	Prefix                string        `xml:"Prefix"`
	KeyCount              int           `xml:"KeyCount"`
	MaxKeys               int           `xml:"MaxKeys"`
	IsTruncated           bool          `xml:"IsTruncated"`
	NextContinuationToken string        `xml:"NextContinuationToken,omitempty"`
	Contents              []listContent `xml:"Contents"`
}

type listContent struct {
	Key          string `xml:"Key"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int    `xml:"Size"`
}

func parseBucketKey(path string) (bucket, key string, ok bool) {
	if !strings.HasPrefix(path, s3Prefix) {
		return "", "", false
	}
	rest := strings.TrimPrefix(path, s3Prefix)
	if rest == "" {
		return "", "", false
	}
	b, k, hasSlash := strings.Cut(rest, "/")
	if b == "" {
		return "", "", false
	}
	if !hasSlash {
		return b, "", true
	}
	return b, k, true
}

func isListRequest(r *http.Request) bool {
	if r.Method != http.MethodGet {
		return false
	}
	q := r.URL.Query()
	return q.Has("list-type") || q.Has("prefix")
}

func (s *storeServer) handleS3(w http.ResponseWriter, r *http.Request) {
	bucket, key, ok := parseBucketKey(r.URL.Path)
	if !ok {
		w.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if isListRequest(r) {
		delay := s.netem.sampleDelay("LIST")
		if !sleepContext(r.Context(), delay) {
			return
		}
		s.handleList(w, r, bucket)
		return
	}

	fullKey := bucket + "/" + key
	switch r.Method {
	case http.MethodGet:
		delay := s.netem.sampleDelay("GET")
		if !sleepContext(r.Context(), delay) {
			return
		}
		sh := &s.shards[shardFor(fullKey)]
		sh.mu.RLock()
		obj, exists := sh.objs[fullKey]
		sh.mu.RUnlock()
		if !exists {
			writeXMLError(w, http.StatusNotFound, "NoSuchKey", "not found")
			return
		}
		w.Header().Set("ETag", obj.etag)
		w.Header().Set("Last-Modified", obj.lastModified.UTC().Format(http.TimeFormat))
		w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
		w.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(obj.data)

	case http.MethodHead:
		delay := s.netem.sampleDelay("HEAD")
		if !sleepContext(r.Context(), delay) {
			return
		}
		sh := &s.shards[shardFor(fullKey)]
		sh.mu.RLock()
		obj, exists := sh.objs[fullKey]
		sh.mu.RUnlock()
		if !exists {
			w.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("ETag", obj.etag)
		w.Header().Set("Last-Modified", obj.lastModified.UTC().Format(http.TimeFormat))
		w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
		w.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
		w.WriteHeader(http.StatusOK)

	case http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			writeXMLError(w, http.StatusBadRequest, "InvalidRequest", "read body failed")
			return
		}
		delay := s.netem.sampleDelay("PUT")
		if !sleepContext(r.Context(), delay) {
			return
		}
		ifNoneMatch := r.Header.Get("If-None-Match")
		ifMatch := r.Header.Get("If-Match")
		now := time.Now().UTC()
		data := bytes.Clone(body)
		sh := &s.shards[shardFor(fullKey)]
		sh.mu.Lock()
		cur, exists := sh.objs[fullKey]
		if ifNoneMatch == "*" && exists {
			sh.mu.Unlock()
			writeXMLError(w, http.StatusPreconditionFailed, "PreconditionFailed", "object already exists")
			return
		}
		if ifMatch != "" && (!exists || cur.etag != ifMatch) {
			sh.mu.Unlock()
			writeXMLError(w, http.StatusPreconditionFailed, "PreconditionFailed", "etag mismatch")
			return
		}
		etag := fmt.Sprintf("\"%x\"", s.seq.Add(1))
		sh.objs[fullKey] = object{data: data, etag: etag, lastModified: now}
		sh.mu.Unlock()
		w.Header().Set("ETag", etag)
		w.Header().Set("Date", now.Format(http.TimeFormat))
		w.WriteHeader(http.StatusOK)

	case http.MethodDelete:
		delay := s.netem.sampleDelay("DELETE")
		if !sleepContext(r.Context(), delay) {
			return
		}
		sh := &s.shards[shardFor(fullKey)]
		sh.mu.Lock()
		delete(sh.objs, fullKey)
		sh.mu.Unlock()
		w.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
		w.WriteHeader(http.StatusNoContent)

	default:
		w.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *storeServer) handleList(w http.ResponseWriter, r *http.Request, bucket string) {
	q := r.URL.Query()
	prefix := q.Get("prefix")
	cont := q.Get("continuation-token")
	maxKeys := 1000
	if raw := q.Get("max-keys"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 1000 {
			maxKeys = n
		}
	}
	fullPrefix := bucket + "/" + prefix
	bucketSlash := bucket + "/"

	type item struct {
		key string
		obj object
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
			items = append(items, item{key: rel, obj: o})
		}
		sh.mu.RUnlock()
	}
	sort.Slice(items, func(i, j int) bool { return items[i].key < items[j].key })

	truncated := len(items) > maxKeys
	nextToken := ""
	if truncated {
		items = items[:maxKeys]
		nextToken = items[len(items)-1].key
	}
	contents := make([]listContent, len(items))
	for i, it := range items {
		contents[i] = listContent{
			Key:          it.key,
			LastModified: it.obj.lastModified.UTC().Format("2006-01-02T15:04:05.000Z"),
			ETag:         it.obj.etag,
			Size:         len(it.obj.data),
		}
	}
	res := listBucketResult{
		Xmlns:                 "http://s3.amazonaws.com/doc/2006-03-01/",
		Name:                  bucket,
		Prefix:                prefix,
		KeyCount:              len(contents),
		MaxKeys:               maxKeys,
		IsTruncated:           truncated,
		NextContinuationToken: nextToken,
		Contents:              contents,
	}
	w.Header().Set("Content-Type", "application/xml")
	w.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(xml.Header))
	_ = xml.NewEncoder(w).Encode(res)
}

func (s *storeServer) controlHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /netem", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, s.netem.stats())
	})
	mux.HandleFunc("POST /netem", func(w http.ResponseWriter, r *http.Request) {
		var cfg netemConfig
		if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, s.netem.configure(cfg))
	})
	mux.HandleFunc("POST /netem/reset", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, s.netem.reset())
	})
	mux.HandleFunc("POST /admin/reset", func(w http.ResponseWriter, _ *http.Request) {
		s.resetAll()
		count, bytesTotal := s.objectTotals()
		writeJSON(w, http.StatusOK, map[string]any{
			"objects": count,
			"bytes":   bytesTotal,
			"netem":   s.netem.stats(),
		})
	})
	mux.HandleFunc("GET /admin/stats", func(w http.ResponseWriter, _ *http.Request) {
		count, bytesTotal := s.objectTotals()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		writeJSON(w, http.StatusOK, map[string]any{
			"objects":    count,
			"bytes":      bytesTotal,
			"goroutines": runtime.NumGoroutine(),
			"heap_alloc": ms.Alloc,
			"heap_inuse": ms.HeapInuse,
			"sys_bytes":  ms.Sys,
			"netem":      s.netem.stats(),
		})
	})
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func main() {
	s := newStoreServer()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ctrlSrv := &http.Server{
		Addr:    "127.0.0.1:8888",
		Handler: s.controlHandler(),
	}
	dataSrv := &http.Server{
		Addr:    ":8443",
		Handler: http.HandlerFunc(s.handleS3),
		HTTP2: &http.HTTP2Config{
			MaxConcurrentStreams: 1024,
		},
	}

	errCh := make(chan error, 2)
	go func() {
		if err := ctrlSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	go func() {
		if err := dataSrv.ListenAndServeTLS("/tls/tls.crt", "/tls/tls.key"); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
	case err := <-errCh:
		log.Fatalf("gos3mock server error: %v", err)
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = dataSrv.Shutdown(shutdownCtx)
	_ = ctrlSrv.Shutdown(shutdownCtx)
}
