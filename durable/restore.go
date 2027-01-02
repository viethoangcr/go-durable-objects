package durable

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"os"

	"github.com/viethoangcr/go-durable-objects/internal/ltxlog"
	"github.com/viethoangcr/go-durable-objects/internal/store"
)

// resolved is one batch of a restore.
type resolved struct {
	ref reference
	raw []byte       // non-nil when inline
	seg *openSegment // non-nil when packed
}

func (s *session) restore(ctx context.Context, path string) error {
	f, err := s.takeFetch(ctx)
	if err != nil {
		return err
	}
	defer f.stop()
	m := s.m
	need := m.Latest.Batch - m.Snapshot.Batch + 1
	items := make([]resolved, need)
	seen := make([]bool, need)
	missingTail := int(need) - 1
	if m.Latest.Batch == m.Snapshot.Batch {
		items[0] = resolved{ref: m.Snapshot}
		seen[0] = true
	}
	fill := func(e journalEntry, raw []byte, seg *openSegment) error {
		if e.Ref.Batch < m.Snapshot.Batch || e.Ref.Batch > m.Latest.Batch {
			return nil
		}
		idx := e.Ref.Batch - m.Snapshot.Batch
		if seen[idx] {
			return nil
		}
		if e.Ref.Batch == m.Snapshot.Batch {
			if !m.Snapshot.covers(e.Ref) {
				return errors.New("snapshot reference mismatch")
			}
			items[0] = resolved{ref: m.Snapshot}
			seen[0] = true
			return nil
		}
		items[idx] = resolved{ref: e.Ref, raw: raw, seg: seg}
		seen[idx] = true
		missingTail--
		return nil
	}

	objs := 1 // snapshot
	s.rememberSnapshot(m)
	// What an earlier owner wrote is known only from here.
	external := func(e journalEntry) {
		r := e.Ref
		objs++
		s.countStored(e)
		if r.Batch > m.Snapshot.Batch {
			s.remember(r.Batch, r.key(s.key, m.Generation))
		}
	}
	for _, e := range m.Journal {
		var raw []byte
		if e.Inline {
			var err error
			raw, err = decompressEntry(e.rawData, e.Compressed, e.Ref.Size)
			if err != nil {
				return err
			}
			s.countStored(e)
		} else {
			external(e)
		}
		if err := fill(e, raw, nil); err != nil {
			return err
		}
	}
	segPtr := m.PrevSeg
	for missingTail > 0 && segPtr != nil && segPtr.MaxBatch > m.Snapshot.Batch {
		seg, err := f.segment(*segPtr)
		if err != nil {
			return err
		}
		f.segmentsAhead(seg.Index.Earlier, m.Snapshot)
		s.segments = append(s.segments, *segPtr)
		kept := f.keep(*segPtr, seg)
		objs++
		s.storedBytes += segPtr.Size
		s.remember(segPtr.MaxBatch, segPtr.key(s.key, m.Generation))
		for _, e := range seg.Index.Entries {
			packed := kept
			if !e.Packed {
				packed = nil
				external(e)
			}
			if err := fill(e, nil, packed); err != nil {
				return err
			}
		}
		segPtr = seg.Index.PrevSeg
	}
	// Every batch after the snapshot must be in the journal or a segment. The
	// walk can stop before the snapshot's own batch, so link the snapshot here.
	for i := int(need) - 1; i >= 0; i-- {
		if seen[i] {
			continue
		}
		if i != 0 {
			return errors.New("gap in journal recovery chain")
		}
		if m.Snapshot.Batch == 1 {
			snapJSON, err := json.Marshal(m.Snapshot)
			if err != nil || digest(snapJSON) != items[1].ref.ParentHash {
				return errors.New("snapshot parent hash mismatch")
			}
		} else if items[1].ref.ParentHash != m.Snapshot.SourceHash {
			return errors.New("snapshot source hash mismatch")
		}
		items[0] = resolved{ref: m.Snapshot}
		seen[0] = true
	}
	// Verify ParentHash continuity across the entire resolved chain.
	for i := 1; i < len(items); i++ {
		if i == 1 && m.Snapshot.SourceHash != "" {
			if items[i].ref.ParentHash != m.Snapshot.SourceHash {
				return errors.New("broken journal snapshot hash link")
			}
			continue
		}
		prevJSON, err := json.Marshal(items[i-1].ref)
		if err != nil || digest(prevJSON) != items[i].ref.ParentHash {
			return errors.New("broken journal parent hash chain")
		}
	}
	s.objectCount = objs
	return s.restoreResolved(ctx, f, path, items)
}

func (s *session) restoreResolved(ctx context.Context, f *fetcher, path string, items []resolved) error {
	var (
		current *openSegment
		packed  map[uint64][]byte
	)
	next := func() (io.ReadCloser, error) {
		if len(items) == 0 {
			return nil, io.EOF
		}
		f.batchesAhead(items)
		it := items[0]
		items = items[1:]
		if it.seg == nil {
			return s.entryReader(f, it.ref, it.raw)
		}
		if it.seg != current {
			var err error
			if packed, err = f.unpack(it.seg); err != nil {
				return nil, err
			}
			current = it.seg
		}
		return s.entryReader(f, it.ref, packed[it.ref.Batch])
	}
	if len(items) > 0 {
		// The owner can pack and delete these files while the snapshot downloads.
		f.batchesAhead(items[1:])
	}
	if ok, err := s.restoreSnapshotRanges(ctx, f, path); err != nil {
		return err
	} else if !ok {
		return s.tracker.Restore(ctx, path, s.m.Latest.Head.Pos, next)
	}
	items = items[1:]
	if err := s.tracker.ApplyMore(ctx, path, s.m.Latest.Head.Pos, next); err != nil {
		_ = os.Remove(path)
		return err
	}
	return nil
}

// restoreSnapshotRanges restores a large snapshot from parallel range reads. It returns
// false if the snapshot has to be read in one piece.
func (s *session) restoreSnapshotRanges(ctx context.Context, f *fetcher, path string) (bool, error) {
	r := s.m.Snapshot
	if r.Batch <= 1 || r.Size < rangedSnapshotMinBytes || !s.p.supportsRange() {
		return false, nil
	}
	link, err := s.p.previous(f.ctx, s.key, s.m.Generation, r)
	if err != nil || len(link.Chunks) <= 1 {
		return false, nil
	}
	key := r.key(s.key, s.m.Generation)
	tracker, err := ltxlog.RestoreParallelSnapshot(ctx, path, r.Head.Pos, r.Size, link.Chunks, func(ctx context.Context, off, length int64) (io.ReadCloser, error) {
		return f.openRange(ctx, key, off, length)
	})
	if errors.Is(err, store.ErrRangeUnsupported) || errors.Is(err, errAheadBusy) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	s.tracker, s.snapshotBytes = tracker, r.Size
	return true, nil
}
