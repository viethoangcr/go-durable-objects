package durable

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"

	"github.com/viethoangcr/go-durable-objects/internal/store"
	"github.com/viethoangcr/go-durable-objects/internal/telemetry"
)

const (
	maxRestoreReads          = 64        // files of one restore that are read or wait for their use
	maxAheadReads            = 256       // files that all restores of the node read ahead at once: one connection each
	maxReadAheadFile         = 4 << 20   // a larger file streams when its turn comes
	maxRestoreReadAheadBytes = 64 << 20  // part of maxReadAheadBytes that one restore can take
	maxReadAheadBytes        = 256 << 20 // memory of the node for files that wait for their use
	rangedSnapshotMinBytes   = 16 << 20  // snapshots at or above this size use parallel ranged restore
)

var errAheadBusy = errors.New("node read-ahead slots saturated")

// fetcher reads the files of one restore, whose slot it holds. It starts the next
// files before their use, so that a restore waits once for many files. Only one
// goroutine may call its methods.
type fetcher struct {
	p          *Publisher
	key        store.ActorKey
	generation store.ID
	ctx        context.Context
	cancel     context.CancelFunc
	started    map[string]*download // until their use
	readAhead  atomic.Int64         // bytes, see maxRestoreReadAheadBytes
	kept       int64                // part of readAhead for segments that wait for their use
	oneByOne   bool                 // reading ahead failed once
}

type download struct {
	done chan struct{}
	body io.ReadCloser
	err  error
}

// prefetch starts a restore of m that the caller does not own yet. It returns nil
// if there is nothing to restore or if no slot is free.
func (p *Publisher) prefetch(ctx context.Context, k store.ActorKey, m manifest) *fetcher {
	if m.Latest.Batch == 0 {
		return nil
	}
	select {
	case p.restores <- struct{}{}:
		return p.startFetch(ctx, k, m)
	default:
		return nil
	}
}

// supportsRange reports whether p.data supports bounded byte-range reads.
// Unwraps InstrumentedStore via SupportsRange so plain backends keep eager prefetch.
func (p *Publisher) supportsRange() bool {
	if rc, ok := p.data.(interface{ SupportsRange() bool }); ok {
		return rc.SupportsRange()
	}
	_, ok := p.data.(store.RangeOpener)
	return ok
}

// startFetch starts the snapshot and the newest segment of m. The caller has taken
// a restore slot, which stop gives back.
func (p *Publisher) startFetch(ctx context.Context, k store.ActorKey, m manifest) *fetcher {
	ctx, cancel := context.WithCancel(telemetry.WithPurpose(ctx, "restore"))
	f := &fetcher{p: p, key: k, generation: m.Generation, ctx: ctx, cancel: cancel, started: make(map[string]*download)}
	if !(p.supportsRange() && m.Snapshot.Batch > 1 && m.Snapshot.Size >= rangedSnapshotMinBytes) {
		snapshot := m.Snapshot.key(k, m.Generation)
		f.start(snapshot, func() (io.ReadCloser, error) { return p.openBatch(ctx, snapshot) })
	}
	if m.PrevSeg != nil {
		f.segmentsAhead([]segRef{*m.PrevSeg}, m.Snapshot)
	}
	return f
}

// takeFetch returns the fetcher that the claim started. An export has none, and a
// claim has none if no slot was free: these wait for a slot here.
func (s *session) takeFetch(ctx context.Context) (*fetcher, error) {
	if f := s.fetch; f != nil {
		s.fetch = nil
		return f, nil
	}
	select {
	case s.p.restores <- struct{}{}:
		return s.p.startFetch(ctx, s.key, s.m), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (f *fetcher) start(key string, open func() (io.ReadCloser, error)) {
	d := &download{done: make(chan struct{})}
	f.started[key] = d
	go func() {
		defer close(d.done)
		d.body, d.err = open()
	}()
}

// segmentsAhead starts the segments that snapshot does not cover, newest first.
func (f *fetcher) segmentsAhead(segments []segRef, snapshot reference) {
	for _, sr := range segments {
		if sr.MaxBatch <= snapshot.Batch || !f.ahead(sr.key(f.key, f.generation), sr.Size) {
			return
		}
	}
}

// batchesAhead starts the files of the next batches, oldest first.
func (f *fetcher) batchesAhead(batches []resolved) {
	for _, b := range batches {
		if b.raw == nil && b.seg == nil && !f.ahead(b.ref.key(f.key, f.generation), b.ref.Size) {
			return
		}
	}
}

// ahead starts to read a file into memory. Call it in the order of use: it returns
// false if this file and the later ones have to wait for room.
func (f *fetcher) ahead(key string, size int64) bool {
	if f.oneByOne {
		return false
	}
	if f.started[key] != nil || size == 0 {
		return true
	}
	if size > maxReadAheadFile {
		return false // it needs the whole connection when its turn comes
	}
	// The file in use is not in started.
	if len(f.started) >= maxRestoreReads-1 {
		return false
	}
	// Only this goroutine adds to f.readAhead, so the room cannot shrink after this check.
	if f.readAhead.Load()+size > maxRestoreReadAheadBytes {
		return false
	}
	if f.p.aheadReads.Add(1) > maxAheadReads {
		f.p.aheadReads.Add(-1)
		return false
	}
	if f.p.readAhead.Add(size) > maxReadAheadBytes {
		f.p.readAhead.Add(-size)
		f.p.aheadReads.Add(-1)
		return false
	}
	f.readAhead.Add(size)
	f.start(key, func() (io.ReadCloser, error) { return f.buffer(key, size) })
	return true
}

// buffer reads a file whose size is reserved in both readAhead counters until the body closes.
// Its place in p.aheadReads is free as soon as the read ends.
func (f *fetcher) buffer(key string, size int64) (io.ReadCloser, error) {
	defer f.p.aheadReads.Add(-1)
	release := func() error {
		f.readAhead.Add(-size)
		f.p.readAhead.Add(-size)
		return nil
	}
	body, err := f.p.openBatch(f.ctx, key)
	if err != nil {
		return nil, errors.Join(err, release())
	}
	var data bytes.Buffer
	data.Grow(int(size) + 1 + bytes.MinRead)
	// One byte too many is enough to fail the size check of the user.
	_, err = data.ReadFrom(io.LimitReader(body, size+1))
	if err := errors.Join(err, body.Close()); err != nil {
		return nil, errors.Join(err, release())
	}
	return batchReader{&data, release}, nil
}

// open returns a file, which streams from the store if it was not started.
func (f *fetcher) open(key string) (io.ReadCloser, error) {
	d := f.started[key]
	if d == nil {
		return f.p.openBatch(f.ctx, key)
	}
	delete(f.started, key)
	<-d.done
	if d.err == nil || f.ctx.Err() != nil {
		return d.body, d.err
	}
	// Reads at the same time share the connection, and each has a time limit. So read this
	// one alone.
	f.oneByOne = true
	for _, other := range f.started {
		<-other.done
	}
	return f.p.openBatch(f.ctx, key)
}

// openRange opens a byte range under the node-wide maxAheadReads ceiling.
func (f *fetcher) openRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	ro, ok := f.p.data.(store.RangeOpener)
	if !ok {
		return nil, store.ErrRangeUnsupported
	}
	if f.p.aheadReads.Add(1) > maxAheadReads {
		f.p.aheadReads.Add(-1)
		return nil, errAheadBusy
	}
	rc, err := ro.OpenRange(telemetry.WithPurpose(ctx, "restore"), key, offset, length)
	if err != nil {
		f.p.aheadReads.Add(-1)
		return nil, err
	}
	return batchReader{rc, func() error {
		err := rc.Close()
		f.p.aheadReads.Add(-1)
		return err
	}}, nil
}

// segment reads and validates a sealed segment file.
func (f *fetcher) segment(sr segRef) (decodedSegment, error) {
	body, err := f.open(sr.key(f.key, f.generation))
	if err != nil {
		return decodedSegment{}, err
	}
	data, err := io.ReadAll(io.LimitReader(body, sr.Size+1))
	if err := errors.Join(err, body.Close()); err != nil {
		return decodedSegment{}, err
	}
	return sr.decode(data)
}

// keep keeps the packed batches of a segment until their turn, if there is room.
// Otherwise the segment is read again then.
func (f *fetcher) keep(sr segRef, seg decodedSegment) *openSegment {
	o, n := &openSegment{sr: sr}, int64(len(seg.frame))
	if f.readAhead.Load()+n > maxRestoreReadAheadBytes {
		return o
	}
	if f.p.readAhead.Add(n) > maxReadAheadBytes {
		f.p.readAhead.Add(-n)
		return o
	}
	f.readAhead.Add(n)
	f.kept += n
	o.segment = &seg
	return o
}

// openSegment is a segment whose batches a restore needs later.
type openSegment struct {
	sr      segRef
	segment *decodedSegment // nil if there was no room
}

// unpack returns the batches of o, and gives its room back.
func (f *fetcher) unpack(o *openSegment) (map[uint64][]byte, error) {
	seg := o.segment
	if seg == nil {
		again, err := f.segment(o.sr)
		if err != nil {
			return nil, err
		}
		return again.unpack()
	}
	o.segment = nil
	f.release(int64(len(seg.frame)))
	return seg.unpack()
}

func (f *fetcher) release(n int64) {
	f.kept -= n
	f.readAhead.Add(-n)
	f.p.readAhead.Add(-n)
}

// stop throws away what was not used and waits until nothing runs anymore.
func (f *fetcher) stop() {
	if f == nil {
		return
	}
	f.cancel()
	f.release(f.kept)
	for _, d := range f.started {
		<-d.done
		if d.err == nil {
			_ = d.body.Close()
		}
	}
	<-f.p.restores
}
