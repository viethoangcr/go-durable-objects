package durable

import (
	"bytes"
	"context"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

// TestPhase1Benchmarks measures all four Phase 1 optimizations against real
// production actor.Manager, Publisher, SQLite, and ltxlog code paths.
// Set PHASE1_BENCH=1 for larger snapshots and realistic R2 latency settings.
func TestPhase1Benchmarks(t *testing.T) {
	full := os.Getenv("PHASE1_BENCH") == "1"
	t.Run("amortized_idempotency_pruning", func(t *testing.T) { benchAmortizedPruning(t) })
	t.Run("adaptive_idle_ack_delay", func(t *testing.T) { benchAdaptiveAckDelay(t) })
	t.Run("async_segment_preseal", func(t *testing.T) { benchAsyncPreSeal(t, full) })
	t.Run("parallel_ranged_restore", func(t *testing.T) { benchParallelRangedRestore(t, full) })
}

func benchAmortizedPruning(t *testing.T) {
	const writes = 128
	st := storetest.New(time.Now)
	p := node(t, st, 20*time.Second)
	p.enableInline = true
	p.ratio = 1
	p.minCompactObjects = 1024 // keep batches in journal for exact per-write inspection
	reg := counterRegistry(1)
	def := reg[testKey.Namespace]
	def.IdempotencyWindow = time.Hour
	reg[testKey.Namespace] = def
	m, err := actor.NewManager(reg, p, actor.Options{
		Dir:         t.TempDir(),
		GroupWindow: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	seed(t, m, testKey.ID)

	var (
		inlineOK    int
		totalRaw    int64
		maxRaw      int64
		totalEnc    int64
		maxEnc      int64
		batchSizes  = make([]int64, 0, writes)
		encodedSize = make([]int64, 0, writes)
	)
	for i := 1; i <= writes; i++ {
		expect(t, m, "k"+strconv.Itoa(i), strconv.Itoa(i))
		man, _ := current(t, p)
		raw := man.Latest.Size
		totalRaw += raw
		maxRaw = max(maxRaw, raw)
		batchSizes = append(batchSizes, raw)
		if len(man.Journal) > 0 {
			last := man.Journal[len(man.Journal)-1]
			if last.Inline {
				inlineOK++
			}
			enc := int64(len(last.rawData))
			totalEnc += enc
			maxEnc = max(maxEnc, enc)
			encodedSize = append(encodedSize, enc)
		}
	}
	slices.Sort(batchSizes)
	slices.Sort(encodedSize)
	avgRaw := totalRaw / writes
	p95Raw := batchSizes[int(float64(len(batchSizes)-1)*0.95)]
	avgEnc := int64(0)
	if len(encodedSize) > 0 {
		avgEnc = totalEnc / int64(len(encodedSize))
	}
	fitPct := float64(inlineOK) * 100 / writes
	t.Logf("writes=%d window=1h raw_ltx(avg=%dB p95=%dB max=%dB) enc(avg=%dB max=%dB) inline_fit=%d/%d (%.1f%%) cap=%dB",
		writes, avgRaw, p95Raw, maxRaw, avgEnc, maxEnc, inlineOK, writes, fitPct, inlineCandidateCap)
	if fitPct < 95 {
		t.Fatalf("expected >=95%% inline fit rate, got %.1f%%", fitPct)
	}
	if maxEnc > inlineCandidateCap {
		t.Fatalf("max encoded batch %d exceeds inlineCandidateCap %d", maxEnc, inlineCandidateCap)
	}
}

func benchAdaptiveAckDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const commits = 60
		st := &rejectedConfirmation{Memory: storetest.New(time.Now), acks: make(chan string, 256)}
		p := node(t, st, 20*time.Second)
		p.idleConfirmDelay = 2 * time.Second
		m := seeded(t, p, 1)
		expect(t, m, "seed", "1")
		for i := 1; i <= commits; i++ {
			time.Sleep(30 * time.Second)
			synctest.Wait()
			expect(t, m, "s"+strconv.Itoa(i), strconv.Itoa(i+1))
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		steadyAcks := len(st.acks)
		fixedBaseline := commits // fixed 2s delay fires once after every 30s-spaced commit
		savedPct := float64(fixedBaseline-steadyAcks) * 100 / float64(fixedBaseline)

		// Drain any warmup ack, then confirm bursty 100ms commits converge back to base=2s.
		for len(st.acks) > 0 {
			<-st.acks
		}
		for i := 1; i <= 15; i++ {
			time.Sleep(100 * time.Millisecond)
			synctest.Wait()
			expect(t, m, "b"+strconv.Itoa(i), strconv.Itoa(commits+1+i))
		}
		// Wait 2.5s (slightly above base 2s) and verify the burst head received its .ack.
		time.Sleep(2500 * time.Millisecond)
		synctest.Wait()
		latest, k := current(t, p)
		wantKey := confirmationKey(latest.Latest.key(k, latest.Generation))
		if _, _, err := st.Get(t.Context(), wantKey); err != nil {
			t.Fatalf("expected bursty head .ack within 2.5s, got err=%v", err)
		}
		t.Logf("steady_30s(commits=%d adaptive_acks=%d fixed_2s_acks=%d saved=%.1f%%) burst_100ms_15commits_confirm=<=2.5s (PITR=7d base=2s)",
			commits, steadyAcks, fixedBaseline, savedPct)
		if steadyAcks > 2 {
			t.Fatalf("expected <=2 steady-state .ack PUTs, got %d", steadyAcks)
		}
		m.Close()
	})
}

type preSealBenchStore struct {
	storetest.Streaming
	putLatency time.Duration
	segPuts    atomic.Int64
	inCommit   atomic.Bool
	syncSeg    atomic.Int64
}

func (s *preSealBenchStore) sleep(d time.Duration) {
	if d > 0 {
		time.Sleep(d)
	}
}

func (s *preSealBenchStore) PutIfAbsent(ctx context.Context, key string, body []byte) (string, bool, error) {
	s.sleep(s.putLatency)
	if strings.HasSuffix(key, ".seg") {
		s.segPuts.Add(1)
		if s.inCommit.Load() {
			s.syncSeg.Add(1)
		}
	}
	return s.Streaming.PutIfAbsent(ctx, key, body)
}

func (s *preSealBenchStore) PutIfMatch(ctx context.Context, key string, body []byte, version string) (string, bool, error) {
	s.sleep(s.putLatency)
	return s.Streaming.PutIfMatch(ctx, key, body, version)
}

func runPreSealSeries(t *testing.T, enablePreSeal bool, putLat, commitGap time.Duration, writes int) (p50, p99, maxLat time.Duration, segPuts, syncSeg int64) {
	t.Helper()
	st := &preSealBenchStore{
		Streaming:  storetest.Streaming{Memory: storetest.New(time.Now)},
		putLatency: putLat,
	}
	p := node(t, st, 20*time.Second)
	p.enableInline = true
	p.ratio = 1
	p.minCompactObjects = 1024
	if enablePreSeal {
		p.maintCtx, p.maintenance = context.WithCancel(context.Background())
	} else {
		p.maintCtx = nil
	}
	defer p.Close()
	m := seeded(t, p, 1)
	defer m.Close()

	// Reset counters after seed.
	st.segPuts.Store(0)
	st.syncSeg.Store(0)
	lats := make([]time.Duration, 0, writes)
	for i := 1; i <= writes; i++ {
		if i > 1 && commitGap > 0 {
			time.Sleep(commitGap)
		}
		st.inCommit.Store(true)
		start := time.Now()
		expect(t, m, "p"+strconv.Itoa(i), strconv.Itoa(i))
		lats = append(lats, time.Since(start))
		st.inCommit.Store(false)
	}
	slices.Sort(lats)
	p50 = lats[len(lats)/2]
	p99 = lats[int(float64(len(lats)-1)*0.99)]
	maxLat = lats[len(lats)-1]
	return p50, p99, maxLat, st.segPuts.Load(), st.syncSeg.Load()
}

func benchAsyncPreSeal(t *testing.T, full bool) {
	const writes = 64
	putLat := 15 * time.Millisecond
	commitGap := 25 * time.Millisecond
	if full {
		putLat = 85 * time.Millisecond
		commitGap = 110 * time.Millisecond
	}
	offP50, offP99, offMax, offSeg, offSync := runPreSealSeries(t, false, putLat, commitGap, writes)
	onP50, onP99, onMax, onSeg, onSync := runPreSealSeries(t, true, putLat, commitGap, writes)
	t.Logf("writes=%d put_lat=%v gap=%v | sync: p50=%v p99=%v max=%v seg_puts=%d sync_seg=%d | preseal: p50=%v p99=%v max=%v seg_puts=%d sync_seg=%d",
		writes, putLat, commitGap,
		offP50.Round(time.Millisecond), offP99.Round(time.Millisecond), offMax.Round(time.Millisecond), offSeg, offSync,
		onP50.Round(time.Millisecond), onP99.Round(time.Millisecond), onMax.Round(time.Millisecond), onSeg, onSync)
	if onSync >= offSync {
		t.Fatalf("expected async pre-seal to reduce sync .seg PUTs: off=%d on=%d", offSync, onSync)
	}
}

type pacedRangeStore struct {
	storetest.Streaming
	ttfb        time.Duration
	bytesPerSec int64
	unsupported atomic.Bool
	rangeCalls  atomic.Int64
	snapOpens   atomic.Int64
	inFlight    atomic.Int64
	maxInFlight atomic.Int64
}

func (s *pacedRangeStore) pace(ctx context.Context, n int64) error {
	dur := s.ttfb
	if s.bytesPerSec > 0 && n > 0 {
		dur += time.Duration(n) * time.Second / time.Duration(s.bytesPerSec)
	}
	select {
	case <-time.After(dur):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *pacedRangeStore) trackEnter() {
	cur := s.inFlight.Add(1)
	for {
		prev := s.maxInFlight.Load()
		if cur <= prev || s.maxInFlight.CompareAndSwap(prev, cur) {
			return
		}
	}
}

func (s *pacedRangeStore) Open(ctx context.Context, key string) (io.ReadCloser, string, error) {
	if !store.IsSnapshot(key) {
		return s.Streaming.Open(ctx, key)
	}
	s.snapOpens.Add(1)
	s.trackEnter()
	body, ver, err := s.Streaming.Get(ctx, key)
	if err != nil {
		s.inFlight.Add(-1)
		return nil, "", err
	}
	if err := s.pace(ctx, int64(len(body))); err != nil {
		s.inFlight.Add(-1)
		return nil, "", err
	}
	return batchReader{bytes.NewReader(body), func() error {
		s.inFlight.Add(-1)
		return nil
	}}, ver, nil
}

func (s *pacedRangeStore) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if s.unsupported.Load() {
		return nil, store.ErrRangeUnsupported
	}
	s.rangeCalls.Add(1)
	s.trackEnter()
	if err := s.pace(ctx, length); err != nil {
		s.inFlight.Add(-1)
		return nil, err
	}
	rc, err := s.Streaming.OpenRange(ctx, key, offset, length)
	if err != nil {
		s.inFlight.Add(-1)
		return nil, err
	}
	return batchReader{rc, func() error {
		err := rc.Close()
		s.inFlight.Add(-1)
		return err
	}}, nil
}

func benchParallelRangedRestore(t *testing.T, full bool) {
	const chunkBytes = 2 << 20
	chunkCount := 9 // 18 MiB (> rangedSnapshotMinBytes = 16 MiB)
	if full {
		chunkCount = 16 // 32 MiB
	}
	totalBytes := int64(chunkBytes * chunkCount)

	st := &pacedRangeStore{
		Streaming:   storetest.Streaming{Memory: storetest.New(time.Now)},
		ttfb:        40 * time.Millisecond,
		bytesPerSec: 50 << 20, // 50 MiB/s per connection
	}
	p := node(t, st, 20*time.Second)
	p.ratio = 1
	registry := counterRegistry(1)
	registry[testKey.Namespace].Methods["blob"] = actor.Method{Handle: func(ctx context.Context, turn *actor.Turn, req *actor.Request) (*actor.Response, error) {
		_, err := turn.SQL.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS blobs (id INTEGER PRIMARY KEY, data BLOB); INSERT INTO blobs(id, data) VALUES (?, randomblob(?))", string(req.Payload), chunkBytes)
		return &actor.Response{}, err
	}}
	registry[testKey.Namespace].Methods["verify"] = actor.Method{Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
		var n int64
		var check string
		if err := turn.SQL.QueryRowContext(ctx, "SELECT coalesce(sum(length(data)), 0) FROM blobs").Scan(&n); err != nil {
			return nil, err
		}
		if err := turn.SQL.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&check); err != nil {
			return nil, err
		}
		return &actor.Response{Payload: []byte(strconv.FormatInt(n, 10) + ":" + check)}, nil
	}}
	m, err := actor.NewManager(registry, p, actor.Options{Dir: t.TempDir(), GroupWindow: -1})
	if err != nil {
		t.Fatal(err)
	}
	seed(t, m, testKey.ID)
	for i := 1; i <= chunkCount; i++ {
		id := strconv.Itoa(i)
		if _, err := m.Invoke(t.Context(), &actor.Request{Namespace: testKey.Namespace, ActorId: testKey.ID, Method: "blob", IdempotencyKey: "blob-" + id, Payload: []byte(id)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := compact(t.Context(), resident(t, p)); err != nil {
		t.Fatal(err)
	}
	expect(t, m, "tail-1", "1")
	expect(t, m, "tail-2", "2")
	snapMeta, _ := current(t, p)
	m.Close()

	want := strconv.FormatInt(totalBytes, 10) + ":ok"

	// Sequential baseline (RangeOpener returns ErrRangeUnsupported).
	st.unsupported.Store(true)
	st.snapOpens.Store(0)
	st.rangeCalls.Store(0)
	st.maxInFlight.Store(0)
	pSeq := node(t, st, 20*time.Second)
	pSeq.ratio = 1
	mSeq, err := actor.NewManager(registry, pSeq, actor.Options{Dir: t.TempDir(), GroupWindow: -1})
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Now()
	resp, err := mSeq.Invoke(t.Context(), &actor.Request{Namespace: testKey.Namespace, ActorId: testKey.ID, Method: "verify", IdempotencyKey: "seq-v"})
	seqDur := time.Since(t0)
	if err != nil || string(resp.Payload) != want {
		t.Fatalf("sequential verify: %q err=%v", resp.Payload, err)
	}
	mSeq.Close()

	// Parallel ranged restore.
	st.unsupported.Store(false)
	st.snapOpens.Store(0)
	st.rangeCalls.Store(0)
	st.maxInFlight.Store(0)
	pPar := node(t, st, 20*time.Second)
	pPar.ratio = 1
	mPar, err := actor.NewManager(registry, pPar, actor.Options{Dir: t.TempDir(), GroupWindow: -1})
	if err != nil {
		t.Fatal(err)
	}
	t1 := time.Now()
	resp, err = mPar.Invoke(t.Context(), &actor.Request{Namespace: testKey.Namespace, ActorId: testKey.ID, Method: "verify", IdempotencyKey: "par-v"})
	parDur := time.Since(t1)
	if err != nil || string(resp.Payload) != want {
		t.Fatalf("parallel verify: %q err=%v", resp.Payload, err)
	}
	parRanges := st.rangeCalls.Load()
	parMaxInFlight := st.maxInFlight.Load()
	aheadLeak := pPar.aheadReads.Load()
	mPar.Close()

	speedup := float64(seqDur) / float64(parDur)
	t.Logf("db=%dMiB snap=%dMiB ttfb=%v bw=50MiB/s | seq=%v | par=%v (%.2fx) ranges=%d max_in_flight=%d ahead_reads_after=%d integrity=ok",
		totalBytes>>20, snapMeta.Snapshot.Size>>20, st.ttfb,
		seqDur.Round(time.Millisecond), parDur.Round(time.Millisecond), speedup,
		parRanges, parMaxInFlight, aheadLeak)
	if parMaxInFlight <= 1 {
		t.Fatalf("expected concurrent range reads, got max_in_flight=%d", parMaxInFlight)
	}
	if aheadLeak != 0 {
		t.Fatalf("aheadReads leaked: %d", aheadLeak)
	}
	if parDur >= seqDur {
		t.Fatalf("expected parallel restore (%v) faster than sequential (%v)", parDur, seqDur)
	}
}
