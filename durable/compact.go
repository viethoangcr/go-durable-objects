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
						s.mu.Lock()
						defer s.mu.Unlock()
						if s.due() {
							if err := s.compact(ctx, false); err != nil && ctx.Err() == nil && !errors.Is(err, actor.ErrOverloaded) {
								p.tel.Log().Warn("snapshot failed", "error", err)
							}
						}
					})
					return ctx.Err() == nil
				})
			}
		}
	})
	p.workers.Go(func() {
		tick := time.NewTicker(time.Hour)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-tick.C:
				tick.Reset(24 * time.Hour)
				if fnPtr := p.gcOwner.Load(); fnPtr != nil && !(*fnPtr)() {
					continue
				}
				if err := p.collect(telemetry.WithPurpose(ctx, "gc"), now); err != nil {
					p.tel.Log().Warn("retention failed", "error", err)
				}
			}
		}
	})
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
	return s.prepared == nil && s.upgradedWrites() &&
		(s.m.Latest.Batch-s.m.Snapshot.Batch+batches >= 512 || s.logBytes+bytes >= 240<<20)
}

func (s *session) upgradedWrites() bool {
	return !s.p.legacyWrites || s.m.Latest.Started != 0
}

func (s *session) due() bool {
	if s.closed || s.released || s.tracker == nil || s.m.Latest.Started == 0 || s.compacting != nil {
		return false
	}
	if s.prepared != nil {
		return false
	}
	if s.full() {
		return true
	}
	minBytes := s.p.minCompactBytes
	if minBytes == 0 {
		minBytes = 128 << 10
	}
	if s.p.minCompactObjects > 0 && s.objectCount >= s.p.minCompactObjects {
		return true
	}
	return float64(s.logBytes) >= max(float64(minBytes), s.p.ratio*float64(s.snapshotBytes))
}

// PrepareWrite is called only when no speculative group is outstanding.
func (s *session) PrepareWrite(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.makeRoom(ctx); err != nil {
		return err
	}
	// A retried mutation may turn out to be a replay after takeover.
	// Attempt repair, but only a real head advance requires the receipt.
	if s.m.Latest.Started != 0 && s.confirmed == 0 {
		repair, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		_ = s.observeHead(repair)
	}
	return nil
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
// With install, the pointer moves in its own CAS even when ShareCompactionCAS
// would leave it to the next write.
func (s *session) compact(ctx context.Context, install bool) (err error) {
	ctx, done := s.p.tel.Start(ctx, "compact")
	defer func() { done(err) }()
	if s.compacting != nil || s.image == nil || s.closed || s.released || s.tracker == nil || s.m.Latest.Batch <= s.m.Snapshot.Batch {
		return actor.ErrOverloaded
	}
	if s.m.Format != manifestFormatV2 && s.m.Latest.Started != 0 && s.confirmed == 0 {
		if err := s.observeHead(ctx); err != nil {
			return err
		}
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
	if err := s.tracker.Snapshot(ctx, w, s.image, time.Unix(0, s.confirmed)); err != nil {
		return err
	}
	source, err := json.Marshal(frozen.Latest)
	if err != nil {
		return err
	}
	var observed int64
	if frozen.Format == manifestFormatV2 && s.confirmed >= frozen.Latest.Started {
		observed = s.confirmed
	}
	link, err := json.Marshal(snapshotLink{Source: frozen.Latest, Previous: frozen.Snapshot, Observed: observed})
	if err != nil {
		return err
	}
	r := frozen.Latest
	r.Operation, r.Epoch = store.NewID(), frozen.Epoch
	r.SourceHash, r.ParentHash = digest(source), digest(link)
	r.DataHash, r.Size = hex.EncodeToString(h.Sum(nil)), size-w.left
	s.compacting = make(chan struct{})
	s.mu.Unlock()
	err = s.stage(ctx, frozen.Generation, r, out, link)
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
	if frozen.Latest.Started == 0 || (s.p.shareCompactionCAS && !install && !s.full()) {
		// Do not upgrade on a read, warmup, failed turn or exact retry.
		// When ShareCompactionCAS is active (and no caller needs the snapshot now),
		// hold the verified snapshot candidate for the next mutation CAS (saves 1 PUT).
		cp := r
		s.prepared = &cp
		s.preparedLogs = logs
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
	s.snapshotBytes, s.logBytes = r.Size, s.logBytes-logs
	if s.logBytes < 0 {
		s.logBytes = 0
	}
	s.objectCount = 1
	return nil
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

type snapshotStore interface {
	PutSnapshot(context.Context, string, io.ReadSeeker, int64) (bool, error)
}

func (s *session) stage(ctx context.Context, generation store.ID, r reference, out *os.File, link []byte) error {
	st, ok := s.p.data.(snapshotStore)
	if !ok {
		return errors.New("store lacks streaming snapshot support")
	}
	key := r.key(s.key, generation)
	applied, err := st.PutSnapshot(ctx, key, out, r.Size)
	if err != nil && !errors.Is(err, store.ErrOutcomeUnknown) {
		return err
	}
	if !applied && err == nil {
		return errors.New("snapshot already exists")
	}
	cctx := telemetry.WithPurpose(ctx, "compact")
	if err := s.create(cctx, indexKey(key), link); err != nil {
		return err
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
	return errors.Join(errPrev, errSnap)
}

func (p *Publisher) verifySnapshot(ctx context.Context, key store.ActorKey, gen store.ID, r reference) error {
	check := session{p: p, key: key, m: manifest{Generation: gen}, tracker: new(ltxlog.Tracker)}
	body, err := check.reader(ctx, r)
	if err != nil {
		return err
	}
	return errors.Join(check.tracker.Verify(ctx, body, r.Head.Pos), body.Close())
}
