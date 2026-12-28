package durable

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
)

func (s *session) restoreV2(ctx context.Context, path string, m manifest) error {
	type resolved struct {
		ref reference
		raw []byte // non-nil when inline or unpacked from .seg
	}
	need := m.Latest.Batch - m.Snapshot.Batch + 1
	items := make([]resolved, need)
	seen := make([]bool, need)
	missingTail := int(need) - 1
	if m.Latest.Batch == m.Snapshot.Batch {
		items[0] = resolved{ref: m.Snapshot}
		seen[0] = true
	}
	fill := func(e journalEntry, raw []byte) error {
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
		items[idx] = resolved{ref: e.Ref, raw: raw}
		seen[idx] = true
		missingTail--
		return nil
	}

	objs := 1 // snapshot
	for _, e := range m.Journal {
		var raw []byte
		if e.Inline {
			var err error
			raw, err = decompressEntry(e.rawData, e.Compressed, e.Ref.Size)
			if err != nil {
				return err
			}
		} else {
			objs++
		}
		if err := fill(e, raw); err != nil {
			return err
		}
	}
	segPtr := m.PrevSeg
	for missingTail > 0 && segPtr != nil && segPtr.MaxBatch > m.Snapshot.Batch {
		seg, err := s.p.readSegment(ctx, s.key, m.Generation, *segPtr)
		if err != nil {
			return err
		}
		objs++
		for _, e := range seg.Index.Entries {
			if err := fill(e, seg.Payloads[e.Ref.Batch]); err != nil {
				return err
			}
			if !e.Packed {
				objs++
			}
		}
		segPtr = seg.Index.PrevSeg
	}
	// If the v2 actor was bridged from a v1 legacy prefix, walk remaining .json links.
	for i := int(need) - 1; i >= 0; i-- {
		if seen[i] {
			continue
		}
		if i == int(need)-1 || !seen[i+1] {
			return errors.New("gap in journal recovery chain")
		}
		if i == 0 {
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
			continue
		}
		prev, err := s.p.parent(ctx, s.key, m.Generation, items[i+1].ref)
		if err != nil {
			return err
		}
		items[i] = resolved{ref: prev}
		seen[i] = true
		objs++
	}
	// Verify ParentHash continuity across the entire resolved v2 chain.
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
	return s.tracker.Restore(ctx, path, m.Latest.Head.Pos, func() (io.ReadCloser, error) {
		if len(items) == 0 {
			return nil, io.EOF
		}
		it := items[0]
		items = items[1:]
		return s.v2EntryReader(ctx, it.ref, it.raw)
	})
}
