package durable

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/store/storetest"
)

// slowStore delays every request once delay is set, and counts the data files that
// are requested or not closed yet.
type slowStore struct {
	*storetest.Memory
	mu          sync.Mutex
	delay       time.Duration
	busy, most  int
	opened      int
	large       int           // opened files that are too large to read ahead
	refuseClaim time.Duration // claims fail after this time
	room        int           // more reads at once than this fail halfway, unless it is zero
}

func (s *slowStore) slow(delay time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.delay, s.most, s.opened, s.large = delay, 0, 0, 0
}

func (s *slowStore) wait(ctx context.Context) error {
	s.mu.Lock()
	delay := s.delay
	s.mu.Unlock()
	select {
	case <-time.After(delay):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *slowStore) count(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.busy += n
	s.opened += max(n, 0)
	s.most = max(s.most, s.busy)
}

func (s *slowStore) Get(ctx context.Context, key string) ([]byte, string, error) {
	if err := s.wait(ctx); err != nil {
		return nil, "", err
	}
	return s.Memory.Get(ctx, key)
}

func (s *slowStore) Open(ctx context.Context, key string) (io.ReadCloser, string, error) {
	s.count(1)
	body, version, err := s.Get(ctx, key)
	if err != nil {
		s.count(-1)
		return nil, "", err
	}
	if len(body) > maxReadAheadFile {
		s.mu.Lock()
		s.large++
		s.mu.Unlock()
	}
	return batchReader{&slowBody{s, bytes.NewReader(body), store.IsSnapshot(key)}, func() error { s.count(-1); return nil }}, version, nil
}

type slowBody struct {
	s        *slowStore
	body     *bytes.Reader
	snapshot bool // it has minutes, not seconds
}

// Read takes longer the more files are read at once.
func (b *slowBody) Read(p []byte) (int, error) {
	b.s.mu.Lock()
	busy, room := b.s.busy, b.s.room
	b.s.mu.Unlock()
	if room == 0 || b.snapshot {
		return b.body.Read(p)
	}
	time.Sleep(time.Duration(busy) * time.Millisecond)
	if busy > room {
		return 0, context.DeadlineExceeded
	}
	return b.body.Read(p)
}

func (s *slowStore) PutIfMatch(ctx context.Context, key string, body []byte, version string) (string, bool, error) {
	if m, ok := leaderManifest(key, body); ok && s.refuseClaim != 0 && m.Owner != (store.ID{}) {
		time.Sleep(s.refuseClaim)
		return "", false, nil
	}
	if err := s.wait(ctx); err != nil {
		return "", false, err
	}
	return s.Memory.PutIfMatch(ctx, key, body, version)
}

// history writes count batches, with a new owner halfway, and returns the store.
func history(t *testing.T, count int, inline bool) (*slowStore, *Publisher) {
	t.Helper()
	st := &slowStore{Memory: storetest.New(time.Now)}
	p := node(t, st, 20*time.Second)
	p.enableInline = inline
	m := manager(t, p, 1)
	for i := 1; i <= count; i++ {
		if i == count/2 {
			m.Close()
			m = manager(t, p, 1)
		}
		expect(t, m, strconv.Itoa(i), strconv.Itoa(i))
	}
	m.Close()
	return st, p
}

// coldStart returns how long it takes to acquire the actor.
func coldStart(t *testing.T, p *Publisher) time.Duration {
	t.Helper()
	from := time.Now()
	s, _, err := p.Acquire(t.Context(), testKey, dbPath(t), 1)
	if err != nil {
		t.Fatal(err)
	}
	took := time.Since(from)
	if err := s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	return took
}

// requireIdle fails if a restore kept a slot, memory or an open file.
func requireIdle(t *testing.T, st *slowStore, p *Publisher) {
	t.Helper()
	synctest.Wait()
	if len(p.restores) != 0 || p.readAhead.Load() != 0 || p.aheadReads.Load() != 0 || st.busy != 0 {
		t.Fatalf("left %d slots, %d bytes, %d reads, %d files", len(p.restores), p.readAhead.Load(), p.aheadReads.Load(), st.busy)
	}
}

// newestSegment returns the newest segment of the actor.
func newestSegment(t *testing.T, p *Publisher) segmentIndex {
	t.Helper()
	m, k := current(t, p)
	seg, err := p.readSegment(t.Context(), k, m.Generation, *m.PrevSeg)
	if err != nil {
		t.Fatal(err)
	}
	return seg.Index
}

// A chain that is read one by one makes a cold start slower with each segment.
func TestRestoreWaitsOnceForManySegments(t *testing.T) {
	const delay = 25 * time.Millisecond
	// Besides the snapshot and the file in use.
	const atOnce = maxRestoreReads - 2
	for _, tc := range []struct{ writes, minEarlier int }{{70, 1}, {170, 5}, {1000, atOnce + 1}} {
		synctest.Test(t, func(t *testing.T) {
			st, p := history(t, tc.writes, true)
			earlier := len(newestSegment(t, p).Earlier)
			if earlier < tc.minEarlier {
				t.Fatalf("%d writes: only %d earlier segments", tc.writes, earlier)
			}
			st.slow(delay)
			// Leader, claim with the first files, earlier segments, leader.
			want := time.Duration(3+(earlier+atOnce-1)/atOnce) * delay
			if took := coldStart(t, p); took != want {
				t.Errorf("%d earlier segments: cold start took %v, want %v", earlier, took, want)
			}
			requireIdle(t, st, p)
		})
	}
}

// The list of earlier segments would grow forever without the cut at the snapshot.
func TestSegmentListsOnlyWhatTheSnapshotDoesNotCover(t *testing.T) {
	st := &slowStore{Memory: storetest.New(time.Now)}
	p := node(t, st, 20*time.Second)
	p.ratio = 1 // keep the image that compaction needs
	m := manager(t, p, 1)
	n := 0
	write := func(count int) {
		for range count {
			n++
			expect(t, m, strconv.Itoa(n), strconv.Itoa(n))
		}
	}
	write(70)
	if len(newestSegment(t, p).Earlier) == 0 {
		t.Fatal("expected an earlier segment")
	}
	if err := compact(t.Context(), resident(t, p)); err != nil {
		t.Fatal(err)
	}
	write(1)
	m.Close()
	st.slow(0)
	coldStart(t, p)
	if st.opened != 1 {
		t.Fatalf("read %d files, but the snapshot covers all segments", st.opened)
	}
	m = manager(t, p, 1)
	write(maxJournalEntries)
	if seg := newestSegment(t, p); seg.PrevSeg == nil || seg.MaxBatch <= 70 || len(seg.Earlier) > 1 {
		t.Fatalf("segment up to batch %d lists %d earlier ones", seg.MaxBatch, len(seg.Earlier))
	}
	m.Close()
	expect(t, manager(t, p, 1), "", strconv.Itoa(n))
}

func TestFailedClaimStopsReads(t *testing.T) {
	for name, refuseAfter := range map[string]time.Duration{"during the reads": time.Second, "after the reads": time.Minute} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				st, p := history(t, maxJournalEntries+1, true)
				st.slow(2 * time.Second)
				st.refuseClaim = refuseAfter
				from := time.Now()
				if _, _, err := p.Acquire(t.Context(), testKey, dbPath(t), 1); !errors.Is(err, ErrFenced) {
					t.Fatal(err)
				}
				if st.most != 2 || time.Since(from) != 2*time.Second+refuseAfter {
					t.Fatalf("%d reads, %v", st.most, time.Since(from))
				}
				requireIdle(t, st, p)
				st.refuseClaim = 0
				coldStart(t, p)
			})
		})
	}
}

func TestRestoreReadsAreBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st, p := history(t, 3*maxJournalEntries, false)
		st.slow(time.Millisecond)
		fast := coldStart(t, p)
		if st.most > 64 || st.most <= 32 { // literal, so that a lower limit fails
			t.Fatalf("%d reads at once", st.most)
		}
		requireIdle(t, st, p)

		// Without room on the node, files stream one after another.
		p.readAhead.Add(maxReadAheadBytes)
		st.slow(time.Millisecond)
		slow := coldStart(t, p)
		if st.most != 2 || slow < maxJournalEntries*time.Millisecond || fast > slow/5 {
			t.Fatalf("%d reads at once, %v without room and %v with it", st.most, slow, fast)
		}
		p.readAhead.Add(-maxReadAheadBytes)
		requireIdle(t, st, p)
	})
}

// Large files of one restore must leave memory and bandwidth to the other restores.
func TestRestoreReadAheadBytesAreBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			size   = 7 << 19 // with the pages around it, less than maxReadAheadFile
			writes = 24
			fit    = maxRestoreReadAheadBytes / size
		)
		st := &slowStore{Memory: storetest.New(time.Now)}
		p := node(t, st, 20*time.Second)
		p.minCompactBytes = 1 << 30 // no snapshot of the large changes
		registry := counterRegistry(1)
		registry[testKey.Namespace].Methods["large"] = actor.Method{Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
			_, err := turn.SQL.ExecContext(ctx, "DROP TABLE IF EXISTS large; CREATE TABLE large AS SELECT randomblob(?)", size)
			return &actor.Response{}, err
		}}
		m, err := actor.NewManager(registry, p, actor.Options{Dir: t.TempDir(), GroupWindow: -1})
		if err != nil {
			t.Fatal(err)
		}
		seed(t, m, testKey.ID)
		for i := range writes {
			if _, err := m.Invoke(t.Context(), &actor.Request{Namespace: testKey.Namespace, ActorId: testKey.ID, Method: "large", IdempotencyKey: strconv.Itoa(i)}); err != nil {
				t.Fatal(err)
			}
		}
		m.Close()
		st.slow(time.Millisecond)
		coldStart(t, p)
		// The snapshot and the file in use can stream besides.
		if st.most > fit+2 || st.most < fit-1 || st.large != 0 {
			t.Fatalf("%d reads at once, %d too large to read ahead", st.most, st.large)
		}
		requireIdle(t, st, p)

		// Reads that are stopped or refused give everything back.
		latest, k := current(t, p)
		p.restores <- struct{}{}
		f := p.startFetch(t.Context(), k, latest)
		used := f.readAhead.Load()
		p.readAhead.Add(maxReadAheadBytes)
		if f.ahead("no room", maxReadAheadFile) || f.readAhead.Load() != used {
			t.Fatalf("kept %d bytes without room on the node", f.readAhead.Load()-used)
		}
		seg := decodedSegment{frame: make([]byte, 1<<20)}
		if f.keep(segRef{}, seg).segment != nil || f.readAhead.Load() != used {
			t.Fatal("kept a segment without room on the node")
		}
		p.readAhead.Add(-maxReadAheadBytes)
		if f.keep(segRef{}, seg).segment == nil {
			t.Fatal("did not keep a segment with room for it")
		}
		for i := 0; f.ahead(strconv.Itoa(i), maxReadAheadFile); i++ {
		}
		if got := f.readAhead.Load(); got > 64<<20 || got <= 60<<20 || got != p.readAhead.Load() {
			t.Fatalf("one restore reads %d bytes ahead, the node %d", got, p.readAhead.Load())
		}
		if f.keep(segRef{}, decodedSegment{frame: make([]byte, maxReadAheadFile)}).segment != nil {
			t.Fatal("kept a segment without room in the restore")
		}
		f.stop()
		if got := f.readAhead.Load(); got != 0 {
			t.Fatalf("left %d bytes", got)
		}
		requireIdle(t, st, p)
	})
}

// Restores at the same time share the connections of the node. One that gets none to read
// ahead must still finish.
func TestRestoresShareReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const restores = 8
		st, p := history(t, 6*maxJournalEntries, false)
		m, k := current(t, p)
		restoreAll := func() {
			t.Helper()
			st.slow(time.Millisecond)
			var wg sync.WaitGroup
			for range restores {
				path := dbPath(t)
				wg.Go(func() {
					s := &session{p: p, key: k, m: cloneManifest(m), tracker: new(ltxlog.Tracker)}
					if err := s.restore(t.Context(), path); err != nil {
						t.Error(err)
					}
				})
			}
			wg.Wait()
		}
		restoreAll()
		// Each can also stream the snapshot and the file in use. The literal pins maxAheadReads.
		if st.most > 256+2*restores || st.most < 256 {
			t.Fatalf("%d reads at once", st.most)
		}
		requireIdle(t, st, p)

		p.aheadReads.Add(maxAheadReads)
		restoreAll()
		if st.most > 2*restores {
			t.Fatalf("%d reads at once without room", st.most)
		}
		p.aheadReads.Add(-maxAheadReads)
		requireIdle(t, st, p)
	})
}

// A slow connection can read one file in time, but not many at once. That must not keep an
// actor from starting, even if one file is too large to read ahead.
func TestRestoreOverSlowConnection(t *testing.T) {
	for _, large := range []int{0, maxReadAheadFile + 1} {
		synctest.Test(t, func(t *testing.T) {
			st := &slowStore{Memory: storetest.New(time.Now)}
			p := node(t, st, 20*time.Second)
			p.enableInline = false
			p.minCompactBytes = 1 << 30 // no snapshot of the large change
			registry := counterRegistry(1)
			registry[testKey.Namespace].Methods["large"] = actor.Method{Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
				_, err := turn.SQL.ExecContext(ctx, "CREATE TABLE large AS SELECT randomblob(?)", large)
				return &actor.Response{}, err
			}}
			m, err := actor.NewManager(registry, p, actor.Options{Dir: t.TempDir(), GroupWindow: -1})
			if err != nil {
				t.Fatal(err)
			}
			seed(t, m, testKey.ID) // the first write is the snapshot
			if _, err := m.Invoke(t.Context(), &actor.Request{Namespace: testKey.Namespace, ActorId: testKey.ID, Method: "large", IdempotencyKey: "large"}); err != nil {
				t.Fatal(err)
			}
			const writes = 3 * maxRestoreReads
			for i := 1; i <= writes; i++ {
				expect(t, m, strconv.Itoa(i), strconv.Itoa(i))
			}
			m.Close()
			st.slow(0)
			st.room = 2 // the next file opens before the last one closes
			coldStart(t, p)
			// Only the files that were already read ahead are read twice.
			if st.most <= st.room || st.opened > writes+2+maxRestoreReads {
				t.Fatalf("%d reads, %d at once", st.opened, st.most)
			}
			if st.large > 1 {
				t.Fatalf("read the large file %d times", st.large)
			}
			requireIdle(t, st, p)
		})
	}
}

// Waiting for a restore slot must not delay a claim.
func TestClaimWithoutRestoreSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st, p := history(t, maxJournalEntries+1, true)
		before, _ := current(t, p)
		for range cap(p.restores) {
			p.restores <- struct{}{}
		}
		acquired := make(chan time.Duration)
		go func() { acquired <- coldStart(t, p) }()
		synctest.Wait()
		if m, _ := current(t, p); m.Epoch != before.Epoch+1 {
			t.Errorf("epoch %d after %d", m.Epoch, before.Epoch)
		}
		for range cap(p.restores) {
			<-p.restores
		}
		<-acquired
		requireIdle(t, st, p)
	})
}

var _ store.Opener = (*slowStore)(nil)

type rangedCountingStore struct {
	storetest.Streaming
	onSnapshot  func() // before each read of a snapshot
	rangeDelay  time.Duration
	unsupported atomic.Bool
	rangeCalls  atomic.Int64
	snapOpens   atomic.Int64
	inFlight    atomic.Int64
	maxInFlight atomic.Int64
}

func (r *rangedCountingStore) Open(ctx context.Context, key string) (io.ReadCloser, string, error) {
	if store.IsSnapshot(key) {
		r.snapOpens.Add(1)
		r.hook()
	}
	return r.Streaming.Open(ctx, key)
}

func (r *rangedCountingStore) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if r.unsupported.Load() {
		return nil, store.ErrRangeUnsupported
	}
	r.rangeCalls.Add(1)
	r.hook()
	cur := r.inFlight.Add(1)
	for {
		prev := r.maxInFlight.Load()
		if cur <= prev || r.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	if r.rangeDelay > 0 {
		time.Sleep(r.rangeDelay)
	}
	rc, err := r.Streaming.OpenRange(ctx, key, offset, length)
	if err != nil {
		r.inFlight.Add(-1)
		return nil, err
	}
	return batchReader{rc, func() error {
		err := rc.Close()
		r.inFlight.Add(-1)
		return err
	}}, nil
}

func (r *rangedCountingStore) hook() {
	if r.onSnapshot != nil {
		r.onSnapshot()
	}
}

// The owner packs and deletes files while an export downloads the snapshot.
func TestExportOfBusyActor(t *testing.T) {
	st := &rangedCountingStore{Streaming: storetest.Streaming{Memory: storetest.New(time.Now)}}
	p := node(t, st, 20*time.Second)
	p.runMaintenance(1)
	p.minCompactObjects, p.minCompactBytes, p.enableInline = 1<<20, 1<<40, false
	registry := counterRegistry(1)
	registry[testKey.Namespace].Methods["blob"] = actor.Method{Handle: func(ctx context.Context, turn *actor.Turn, _ *actor.Request) (*actor.Response, error) {
		_, err := turn.SQL.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS blobs (data BLOB); INSERT INTO blobs VALUES (randomblob(?))", 2<<20)
		return &actor.Response{}, err
	}}
	m, err := actor.NewManager(registry, p, actor.Options{Dir: t.TempDir(), GroupWindow: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	seed(t, m, testKey.ID)
	for i := range 9 { // more than rangedSnapshotMinBytes
		if _, err := m.Invoke(t.Context(), &actor.Request{Namespace: testKey.Namespace, ActorId: testKey.ID, Method: "blob", IdempotencyKey: "blob" + strconv.Itoa(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := compact(t.Context(), resident(t, p)); err != nil {
		t.Fatal(err)
	}
	n := 0
	save := func(times int) {
		for range times {
			n++
			expect(t, m, "k"+strconv.Itoa(n), strconv.Itoa(n))
		}
	}
	save(10)
	var during sync.Mutex
	st.onSnapshot = func() {
		during.Lock()
		defer during.Unlock()
		save(5)
	}
	if _, err := node(t, st, 20*time.Second).export(t.Context(), testKey, Point{}, dbPath(t), time.Now()); err != nil {
		t.Fatalf("after %d saves: %v", n, err)
	}
}

func TestParallelRangedSnapshotRestore(t *testing.T) {
	const chunkBytes = 2 << 20
	const chunkCount = 9 // 18 MiB (> rangedSnapshotMinBytes = 16 MiB)
	const totalBytes = chunkBytes * chunkCount
	st := &rangedCountingStore{
		Streaming:  storetest.Streaming{Memory: storetest.New(time.Now)},
		rangeDelay: 10 * time.Millisecond,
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
	// Add tail batches after the snapshot to exercise Tracker.ApplyMore.
	expect(t, m, "tail-1", "1")
	expect(t, m, "tail-2", "2")
	snapMeta, _ := current(t, p)
	if snapMeta.Snapshot.Batch <= 1 || snapMeta.Snapshot.Size < rangedSnapshotMinBytes {
		t.Fatalf("expected a compacted snapshot of at least 16 MiB, got batch=%d size=%d", snapMeta.Snapshot.Batch, snapMeta.Snapshot.Size)
	}
	m.Close()

	// Parallel ranged restore.
	st.rangeCalls.Store(0)
	st.snapOpens.Store(0)
	st.maxInFlight.Store(0)
	p2 := node(t, st, 20*time.Second)
	p2.ratio = 1
	m2, err := actor.NewManager(registry, p2, actor.Options{Dir: t.TempDir(), GroupWindow: -1})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := m2.Invoke(t.Context(), &actor.Request{Namespace: testKey.Namespace, ActorId: testKey.ID, Method: "verify", IdempotencyKey: "verify-1"})
	if err != nil || string(resp.Payload) != strconv.Itoa(totalBytes)+":ok" {
		t.Fatalf("parallel verify: %q err=%v", resp.Payload, err)
	}
	expect(t, m2, "tail-3", "3")
	if got := st.rangeCalls.Load(); got <= 2 {
		t.Fatalf("expected header+trailer+chunks range calls, got %d", got)
	}
	if got := st.maxInFlight.Load(); got <= 1 {
		t.Fatalf("expected concurrent range calls, maxInFlight=%d", got)
	}
	if got := st.snapOpens.Load(); got != 0 {
		t.Fatalf("expected 0 full snapshot opens, got %d", got)
	}
	if got := p2.aheadReads.Load(); got != 0 {
		t.Fatalf("aheadReads leaked: %d", got)
	}
	m2.Close()

	// A busy node reads the snapshot in one piece.
	st.snapOpens.Store(0)
	busy := node(t, st, 20*time.Second)
	busy.aheadReads.Add(maxAheadReads - 2)
	if _, err := busy.export(t.Context(), testKey, Point{}, dbPath(t), time.Now()); err != nil || st.snapOpens.Load() != 1 {
		t.Fatalf("busy node: %d full reads, %v", st.snapOpens.Load(), err)
	}

	// Fallback when server returns ErrRangeUnsupported.
	st.unsupported.Store(true)
	st.snapOpens.Store(0)
	p3 := node(t, st, 20*time.Second)
	p3.ratio = 1
	m3, err := actor.NewManager(registry, p3, actor.Options{Dir: t.TempDir(), GroupWindow: -1})
	if err != nil {
		t.Fatal(err)
	}
	resp, err = m3.Invoke(t.Context(), &actor.Request{Namespace: testKey.Namespace, ActorId: testKey.ID, Method: "verify", IdempotencyKey: "verify-2"})
	if err != nil || string(resp.Payload) != strconv.Itoa(totalBytes)+":ok" {
		t.Fatalf("fallback verify: %q err=%v", resp.Payload, err)
	}
	if got := st.snapOpens.Load(); got == 0 {
		t.Fatalf("expected fallback full snapshot open")
	}
	if got := p3.aheadReads.Load(); got != 0 {
		t.Fatalf("aheadReads leaked after fallback: %d", got)
	}
	m3.Close()
}
