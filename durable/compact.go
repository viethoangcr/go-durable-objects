package durable

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/viethoangcr/go-durable-objects/actor"
	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

// These bound the tail, which is what a cold start replays on top of the snapshot.
// A snapshot starts in the background while there is still room for earlyBatches and
// earlyBytes. At the maximum, writes wait for it.
const (
	maxTailBatches = 2048
	maxTailBytes   = 240 << 20
	earlyBatches   = 512
	earlyBytes     = 64 << 20
	// objectsPerMiB of snapshot can be in the tail before they cause the next one.
	objectsPerMiB = 5
)

// The manager budgets the folded LTX image with the working copy. Bound
// concurrent encoder outputs separately, including ones outliving eviction.
type stagingBudget struct {
	sync.Mutex
	bytes int64
	count int
}

func (b *stagingBudget) reserve(size int64) bool {
	b.Lock()
	defer b.Unlock()
	if b.count >= 32 || b.bytes+size > 2<<30 {
		return false
	}
	b.count++
	b.bytes += size
	return true
}

func (b *stagingBudget) release(size int64) {
	b.Lock()
	defer b.Unlock()
	b.count--
	b.bytes -= size
}

// CachesImage reports whether this publisher keeps folded compaction images.
func (p *Publisher) CachesImage() bool { return p.ratio != 0 }

func scratch(dir string) (*os.File, error) {
	f, err := os.CreateTemp(dir, ".compact-*")
	if err != nil {
		return nil, err
	}
	if err := os.Remove(f.Name()); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func (s *session) cache(ctx context.Context, path string) error {
	image, err := scratch(filepath.Dir(path))
	if err != nil {
		return err
	}
	s.image = image
	if s.m.Latest.Batch == 0 {
		return nil
	}
	// Only the verified restore, before opening SQLite. Subsequent writes
	// fold the exact publication bytes, never SQLite's speculative WAL.
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	for ctx.Err() == nil {
		if _, err := io.CopyN(image, f, 1<<20); err == io.EOF {
			return ctx.Err()
		} else if err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (p *Publisher) runMaintenance(ratio float64) {
	p.ratio = ratio
	ctx, cancel := context.WithCancel(context.Background())
	p.maintCtx = ctx
	p.maintenance = cancel
	p.workers.Go(func() { p.cleanHints(ctx) })
	p.workers.Go(func() {
		tick := time.NewTicker(2 * time.Second)
		defer tick.Stop()
		slots := make(chan struct{}, 32)
		for {
			select {
			case <-p.Done():
				cancel()
				return
			case <-ctx.Done():
				return
			case <-tick.C:
				p.active.Range(func(_, value any) bool {
					s, ok := value.(*session)
					if !ok {
						return true // acquiring
					}
					select {
					case slots <- struct{}{}:
					case <-ctx.Done():
						return false
					}
					p.workers.Go(func() {
						defer func() { <-slots }()
						s.compactIfDue(ctx)
					})
					return ctx.Err() == nil
				})
			}
		}
	})
	p.workers.Go(func() { p.runCleanup(ctx) })
	for range replacedWorkers {
		p.workers.Go(func() { p.deleteReplaced(ctx) })
	}
	p.workers.Go(func() {
		tick := time.NewTicker(time.Hour)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-tick.C:
				// Check the ownership hourly, so that a node that gains it, for example
				// after a restart of the owner, does not wait a day for its first pass.
				tick.Reset(time.Hour)
				if r := p.gcRouter.Load(); r != nil && !(*r).OwnsGC() {
					continue
				}
				tick.Reset(24 * time.Hour)
				p.retain(telemetry.WithPurpose(ctx, "gc"), now)
			}
		}
	})
}

func (s *session) compactIfDue(ctx context.Context) {
	if !s.waiting.CompareAndSwap(false, true) {
		return // the last tick still waits for a save, which can take long
	}
	defer s.waiting.Store(false)
	s.mu.Lock() // not TryLock: a busy actor is nearly always saving
	defer s.mu.Unlock()
	if !s.due() {
		return
	}
	if err := s.compact(ctx, false); err != nil && ctx.Err() == nil && !errors.Is(err, actor.ErrOverloaded) {
		s.p.tel.Log().Warn("snapshot failed", "error", err)
	}
}

// retain runs one GC pass. A failed step does not stop the next one.
func (p *Publisher) retain(ctx context.Context, now time.Time) {
	if err := p.archiveHeartbeats(ctx); err != nil {
		p.tel.Log().Warn("heartbeats of dead nodes not archived", "error", err)
	}
	if err := p.sweepProbes(ctx, now); err != nil {
		p.tel.Log().Warn("startup probes not deleted", "error", err)
	}
}

func (s *session) full() bool {
	return s.atLimit(0, 0)
}

// WriteBarrier asks the turn loop to drain before admitting another group
// if even one in-flight publication could require snapshot work next.
func (s *session) WriteBarrier() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.atLimit(1, store.MaxBatchBytes)
}

func (s *session) atLimit(batches uint64, bytes int64) bool {
	return s.prepared == nil &&
		(s.m.Latest.Batch-s.m.Snapshot.Batch+batches >= maxTailBatches || s.logBytes+bytes >= maxTailBytes)
}

func (s *session) due() bool {
	if s.closed || s.released || s.tracker == nil || s.m.Latest.Batch == 0 || s.compacting != nil {
		return false
	}
	if s.prepared != nil {
		return false
	}
	// Start before the hard bounds, where writes wait for the snapshot. This much
	// room lets an upload finish in the background.
	if s.atLimit(earlyBatches, earlyBytes) {
		return true
	}
	// Each object costs a cold restore one GET, but a snapshot costs its whole
	// size in upload, verification and retention. Allow more objects for a larger
	// snapshot, so that it is not rewritten for a few small batches.
	if s.p.minCompactObjects > 0 && int64(s.objectCount) >= max(int64(s.p.minCompactObjects), objectsPerMiB*(s.snapshotBytes>>20)) {
		return true
	}
	return float64(s.storedBytes) >= max(float64(s.p.minCompactBytes), s.p.ratio*float64(s.snapshotBytes))
}

// PrepareWrite is called only when no speculative group is outstanding.
func (s *session) PrepareWrite(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.makeRoom(ctx)
}

func (s *session) makeRoom(ctx context.Context) error {
	if s.full() && s.compacting != nil {
		done := s.compacting
		s.mu.Unlock()
		select {
		case <-done:
		case <-ctx.Done():
		}
		s.mu.Lock()
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	if s.closed || s.released || s.tracker == nil {
		return ErrFenced
	}
	if s.full() {
		return s.compact(ctx, true)
	}
	return nil
}

// compact enters and leaves with s.mu held. Freeze one confirmed boundary,
// allow new commits during object I/O, then move ONLY the snapshot pointer
// on the current guard. A takeover or a competing replacement wins outright.
// With install, the pointer moves in its own CAS. Without, the verified snapshot
// waits for the next write or release, which saves one PUT.
func (s *session) compact(ctx context.Context, install bool) (err error) {
	ctx, done := s.p.tel.Start(ctx, "compact")
	defer func() { done(err) }()
	if s.compacting != nil || s.image == nil || s.closed || s.released || s.tracker == nil || s.m.Latest.Batch <= s.m.Snapshot.Batch {
		return actor.ErrOverloaded
	}
	info, err := s.image.Stat()
	if err != nil {
		return err
	}
	// LZ4 worst case, page headers, index and fixed framing.
	size := info.Size() + info.Size()/10 + 64<<10
	if !s.p.budget.reserve(size) {
		return actor.ErrOverloaded
	}
	defer s.p.budget.release(size)
	out, err := scratch(filepath.Dir(s.image.Name()))
	if err != nil {
		return err
	}
	defer out.Close()
	h := sha256.New()
	w := &boundedWriter{w: io.MultiWriter(out, h), left: size}
	frozen, logs := cloneManifest(s.m), s.logBytes
	s.frozen, s.frozenBatch = s.tail, frozen.Latest.Batch
	if err := s.tracker.Snapshot(ctx, w, s.image, time.Unix(0, s.confirmed)); err != nil {
		return err
	}
	source, err := json.Marshal(frozen.Latest)
	if err != nil {
		return err
	}
	var observed int64
	if s.confirmed >= frozen.Latest.Started {
		observed = s.confirmed
	}
	r := frozen.Latest
	r.Operation, r.Epoch = store.NewID(), frozen.Epoch
	r.SourceHash = digest(source)
	r.DataHash, r.Size = hex.EncodeToString(h.Sum(nil)), size-w.left
	s.compacting = make(chan struct{})
	s.mu.Unlock()
	link := snapshotLink{Source: frozen.Latest, Previous: frozen.Snapshot, Observed: observed}
	if r.Size >= rangedSnapshotMinBytes {
		if chunks, cerr := ltxlog.IndexSnapshotChunks(out, r.Size, 4<<20); cerr == nil && len(chunks) > 1 {
			link.Chunks = chunks
		}
	}
	link.Base, link.Changes = s.p.historyBase(telemetry.WithPurpose(ctx, "compact"), s.key, frozen, logs, time.Now())
	r, err = s.stage(ctx, frozen.Generation, r, out, link, s.p.keeps(frozen, time.Now()))
	s.mu.Lock()
	close(s.compacting)
	s.compacting = nil
	if err != nil {
		return err
	}
	m := cloneManifest(s.m)
	if s.closed || s.released || s.tracker == nil || m.Generation != frozen.Generation || m.Epoch != frozen.Epoch ||
		m.Snapshot != frozen.Snapshot || m.Latest.Batch < r.Batch {
		return ErrFenced
	}
	s.unneeded = reference{} // an earlier attempt may have failed
	if link.Base != (reference{}) {
		s.unneeded = link.Previous
	}
	if !install && !s.full() {
		cp := r
		s.prepared = &cp
		return nil
	}
	m.Snapshot = r
	v, err := s.p.transition(telemetry.WithPurpose(ctx, "compact"), s.key, &m, s.version)
	if err != nil {
		if errors.Is(err, store.ErrOutcomeUnknown) || errors.Is(err, ErrFenced) {
			s.tracker = nil
			att := cloneManifest(m)
			s.attempted = &att
		}
		return err
	}
	s.m, s.version = m, v
	s.snapshotInstalled(r.Size)
	return nil
}

// snapshotInstalled restarts the compaction counters from a snapshot of size
// bytes that covers the frozen part of the tail.
func (s *session) snapshotInstalled(size int64) {
	s.snapshotBytes, s.logBytes, s.storedBytes = size, max(s.logBytes-s.frozen.logBytes, 0), max(s.storedBytes-s.frozen.storedBytes, 0)
	s.objectCount = 1
	if s.preparedSeg != nil && s.preparedSeg.maxBatch <= s.m.Snapshot.Batch {
		s.discardPreparedSeg()
	}
	// No cold start reads the files that the snapshot covers, so the next segment leaves
	// them out, unless it is already written or being written.
	if s.preparedSeg == nil && !s.sealing {
		for i := range s.m.Journal {
			if e := &s.m.Journal[i]; !e.Inline && e.Ref.Batch <= s.m.Snapshot.Batch {
				e.rawData = nil
			}
		}
		s.countHeld(s.m.Journal)
	}
	s.deleteOlder(s.m)
}

type boundedWriter struct {
	w    io.Writer
	left int64
}

func (w *boundedWriter) Write(b []byte) (int, error) {
	if int64(len(b)) > w.left {
		return 0, errors.New("snapshot exceeded reservation")
	}
	n, err := w.w.Write(b)
	w.left -= int64(n)
	return n, err
}

// stage uploads and verifies a snapshot. What it replaces is kept for the window keeps.
func (s *session) stage(ctx context.Context, generation store.ID, r reference, out *os.File, history snapshotLink, keeps time.Duration) (reference, error) {
	link, err := json.Marshal(history)
	if err != nil {
		return r, err
	}
	r.ParentHash = digest(link)
	ctx, stop := context.WithTimeout(ctx, s.p.pace.margin/2)
	defer stop()
	if due := s.p.cleanupDue(time.Now(), keeps); s.reminded.Before(due) {
		if err := s.p.remind(ctx, s.key, due); err != nil {
			return r, err
		}
		s.reminded = due
	}
	key := r.key(s.key, generation)
	cctx := telemetry.WithPurpose(ctx, "compact")
	applied, err := s.p.data.PutSnapshot(cctx, key, out, r.Size)
	if err != nil && !errors.Is(err, store.ErrOutcomeUnknown) {
		return r, err
	}
	if !applied && err == nil {
		return r, errors.New("snapshot already exists")
	}
	if err := s.create(cctx, indexKey(key), link); err != nil {
		return r, err
	}
	var errPrev, errSnap error
	var wg sync.WaitGroup
	wg.Go(func() {
		_, errPrev = s.p.previous(cctx, s.key, generation, r)
	})
	wg.Go(func() {
		errSnap = s.p.verifySnapshot(cctx, s.key, generation, r)
	})
	wg.Wait()
	return r, errors.Join(errPrev, errSnap)
}

func (p *Publisher) verifySnapshot(ctx context.Context, key store.ActorKey, gen store.ID, r reference) error {
	check := session{p: p, key: key, m: manifest{Generation: gen}, tracker: new(ltxlog.Tracker)}
	body, err := check.reader(ctx, r)
	if err != nil {
		return err
	}
	return errors.Join(check.tracker.Verify(ctx, body, r.Head.Pos), body.Close())
}
